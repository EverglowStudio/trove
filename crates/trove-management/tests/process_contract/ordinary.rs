use super::*;
use buffa::{ExtensionSet, UnknownField, UnknownFieldData};
use connectrpc::ErrorCode;
use serde_json::json;
use trove_core::library::{
    ItemQuery, ItemQueryScope, Library,
    catalog::{
        ARTIFACT_FILE_RELATION,
        facts::{SOURCE_PROVIDER, TimeField},
    },
};

fn retired(message: &mut impl ExtensionSet, number: u32, bytes: Vec<u8>) {
    message.unknown_fields_mut().push(UnknownField {
        number,
        data: UnknownFieldData::LengthDelimited(bytes),
    });
}

async fn ordinary_source(database: Option<String>) {
    let h = Harness::database(database).await;
    let client = rpc::connect(&h.socket).await.unwrap();
    let input = source("file", h.platform.identity().await.unwrap());
    let create = mutation(input.clone());
    for (number, name) in [(4, "subscription"), (5, "association")] {
        let mut old = create.clone();
        retired(old.record.as_option_mut().unwrap(), number, Vec::new());
        assert_eq!(
            client.mutate(old).await.unwrap_err().code,
            ErrorCode::InvalidArgument
        );
        let mut json = serde_json::to_value(&create).unwrap();
        json["record"][name] = json!({"id": id()});
        let rejected = h
            .cli(&["mutate"], &serde_json::to_vec(&json).unwrap())
            .await;
        assert!(!rejected.status.success(), "{name}");
    }
    let receipt = client.mutate(create.clone()).await.unwrap().into_owned();
    assert!(!receipt.duplicate);
    assert_eq!(receipt.sequence, 1);
    let replay = client.mutate(create).await.unwrap().into_owned();
    assert!(replay.duplicate);
    assert_eq!(replay.record, receipt.record);

    let page = Page {
        kind: "source".into(),
        limit: 2,
        ..Default::default()
    };
    for (number, field, flag) in [
        (6, "subscriptionId", "--subscription"),
        (7, "sourceId", "--source"),
    ] {
        let mut old = page.clone();
        retired(&mut old, number, id().into_bytes());
        assert_eq!(
            client.list(old).await.unwrap_err().code,
            ErrorCode::InvalidArgument
        );
        let mut json = serde_json::to_value(&page).unwrap();
        json[field] = id().into();
        assert!(serde_json::from_value::<Page>(json).is_err(), "{field}");
        let rejected = h.cli(&["list", "source", flag, &id()], &[]).await;
        assert_eq!(rejected.status.code(), Some(2));
        assert!(String::from_utf8_lossy(&rejected.stderr).contains(flag));
    }
    let records = client.list(page).await.unwrap().into_owned();
    assert_eq!(records.records, [receipt.record.into_option().unwrap()]);

    let submit = submit(&input);
    let mut old = submit.clone();
    retired(&mut old, 3, id().into_bytes());
    assert_eq!(
        client.submit_job(old).await.unwrap_err().code,
        ErrorCode::InvalidArgument
    );
    for field in ["associationId", "association_id"] {
        let mut json = serde_json::to_value(&submit).unwrap();
        json[field] = id().into();
        let rejected = h
            .cli(&["job", "submit"], &serde_json::to_vec(&json).unwrap())
            .await;
        assert!(!rejected.status.success(), "{field}");
    }
    assert!(
        client
            .list_jobs(JobPage {
                limit: 1,
                ..Default::default()
            })
            .await
            .unwrap()
            .into_owned()
            .jobs
            .is_empty()
    );

    assert_eq!(
        client
            .submit_job(submit.clone())
            .await
            .unwrap()
            .into_owned()
            .state,
        "pending"
    );
    let completed = client
        .start_job(start(&submit.command_id))
        .await
        .unwrap()
        .into_owned();
    assert_eq!(completed.state, "completed");
    assert_eq!(
        (completed.published_files, completed.published_bytes),
        (1, CONTENT.len() as u64)
    );
    assert_eq!(
        client
            .submit_job(submit.clone())
            .await
            .unwrap()
            .into_owned(),
        completed
    );
    let mappings = client
        .list_mappings(MappingPage {
            command_id: submit.command_id,
            limit: 2,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert_eq!(mappings.mappings.len(), 1);
    assert_eq!(mappings.mappings[0].source_id, input.id);
    let library = Library::local(h.route_owner.clone(), &input.workspace_id);
    let artifact = library
        .query(
            ItemQuery {
                scope: ItemQueryScope::Parents {
                    child: mappings.mappings[0].item_id.clone(),
                    relation: ARTIFACT_FILE_RELATION.into(),
                },
                predicate: Default::default(),
                order: Vec::new(),
            },
            String::new(),
            2,
        )
        .await
        .unwrap();
    let [artifact] = artifact.entries.as_slice() else {
        panic!("one member after ordinary file publication");
    };
    let properties = library
        .catalog()
        .get(artifact.item.id.clone())
        .await
        .unwrap()
        .properties;
    assert_eq!(properties[SOURCE_PROVIDER], "synthetic");
    assert!(
        properties[TimeField::LatestImport.property()]
            .as_i64()
            .unwrap()
            > 0
    );
    assert!(h.finish().await.is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn source_only_publish_replay_and_rejected_references() {
    ordinary_source(None).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reopening_repairs_unacknowledged_ordinary_catalog_projection() {
    use sea_orm::{
        ConnectionTrait,
        sea_query::{Alias, Expr, ExprTrait, Query},
    };
    let disk = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", disk.path().join("catalog-reopen").display());
    let h = Harness::database(Some(url.clone())).await;
    let input = source("file", h.platform.identity().await.unwrap());
    h.management
        .store
        .mutate(mutation(input.clone()))
        .await
        .unwrap();
    let submission = submit(&input);
    h.management.submit(submission.clone()).await.unwrap();
    let execution = h
        .management
        .start(start(&submission.command_id))
        .await
        .unwrap();
    assert_eq!(execution.wait().await.unwrap().state, "completed");
    let key = weft_ingest::JobKey {
        namespace: "trove".into(),
        command_id: submission.command_id,
    };
    let before = Library::local(h.route_owner.clone(), &input.workspace_id)
        .state()
        .await
        .unwrap();
    // Reproduce a crash after committing Catalog but before acknowledging the
    // File receipt. The durable File and Catalog records remain authentic.
    assert_eq!(
        h.platform
            .connection()
            .execute(
                Query::update()
                    .table(Alias::new("weft_ingest_target"))
                    .value(Alias::new("projected"), false)
                    .and_where(Expr::col(Alias::new("namespace")).eq(&key.namespace))
                    .and_where(Expr::col(Alias::new("command_id")).eq(&key.command_id))
                    .and_where(Expr::col(Alias::new("projected")).eq(true)),
            )
            .await
            .unwrap()
            .rows_affected(),
        1
    );
    assert!(h.finish().await.is_none());
    let h = Harness::database(Some(url)).await;
    assert!(
        h.ingest
            .jobs()
            .pending_projections(&key, "", 2)
            .await
            .unwrap()
            .is_empty()
    );
    let reopened = Library::local(h.route_owner.clone(), &input.workspace_id)
        .state()
        .await
        .unwrap();
    assert_eq!(reopened.applied_version, before.applied_version);
    assert_eq!(reopened.change_head, before.change_head);
    assert_eq!(reopened.item_count, before.item_count);
    assert_eq!(reopened.edge_count, before.edge_count);
    assert!(h.finish().await.is_none());
}

#[cfg(feature = "postgres")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires an isolated PostgreSQL database"]
async fn pg_source_only_publish_replay_and_rejected_references() {
    let url = std::env::var("TROVE_TEST_DATABASE_URL").unwrap();
    weft_core::service::Owner::migrate(&url).await.unwrap();
    ordinary_source(Some(url)).await;
}
