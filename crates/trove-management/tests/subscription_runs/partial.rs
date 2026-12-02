use super::*;
use crate::support::partial::{FIRST, HEAD, LAST, MIDDLE, PREFIX, ROOT};
use trove_core::library::{
    ItemEdge, Library,
    catalog::{
        ARTIFACT_FILE_RELATION, AUTHORED_RELATION, WORK_ARTIFACT_RELATION, WORK_FILE_RELATION,
        facts::{SOURCE_PROVIDER, TimeField},
    },
};
use weft_core::items::{ItemQuery, ItemQueryScope};
use weft_ingest::jobs::{JobKey as DurableKey, JobState};

async fn graph(h: &Harness, file: &str) -> (String, String, String, ItemEdge, i64) {
    let library = Library::local(h.route_owner.clone(), SPACE);
    let parent = async |child: String, relation: &str| {
        let parents = library
            .query(
                ItemQuery {
                    scope: ItemQueryScope::Parents {
                        child,
                        relation: relation.into(),
                    },
                    predicate: Default::default(),
                    order: vec![],
                },
                String::new(),
                2,
            )
            .await
            .unwrap();
        assert_eq!(parents.entries.len(), 1);
        parents.entries.into_iter().next().unwrap()
    };
    let work = parent(file.into(), WORK_FILE_RELATION).await.item.id;
    let author = parent(work.clone(), AUTHORED_RELATION).await.item.id;
    let binding = parent(file.into(), ARTIFACT_FILE_RELATION).await;
    let artifact = binding.item.id;
    let edge = binding.edge.unwrap();
    assert_eq!(
        parent(artifact.clone(), WORK_ARTIFACT_RELATION)
            .await
            .item
            .id,
        work
    );
    let member = library.catalog().get(artifact.clone()).await.unwrap();
    assert_eq!(member.properties[SOURCE_PROVIDER], "synthetic");
    let imported = member.properties[TimeField::FirstImport.property()]
        .as_i64()
        .unwrap();
    assert_eq!(
        member.properties[TimeField::LatestImport.property()],
        imported
    );
    assert_eq!(
        edge.properties[TimeField::BindingImported.property()],
        imported
    );
    (author, work, artifact, edge, imported)
}

async fn read_gate(h: &Harness) -> (u8, tokio::net::UnixStream) {
    let (mut stream, _) = tokio::time::timeout(Duration::from_secs(12), h.events.accept())
        .await
        .unwrap()
        .unwrap();
    (stream.read_u8().await.unwrap(), stream)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn ordinary_partial_batch_projects_before_completion_and_recovers_its_prefix() {
    let disk = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", disk.path().join("library").display());
    ordinary_batch(url, b'?').await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn revoked_post_keeps_its_account_running_and_siblings_projected() {
    let disk = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", disk.path().join("library").display());
    ordinary_batch(url, b'x').await;
}

#[cfg(feature = "postgres")]
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
#[ignore = "requires a fresh isolated PostgreSQL database"]
async fn pg_ordinary_partial_batch() {
    let url = std::env::var("TROVE_TEST_DATABASE_URL").unwrap();
    weft_core::service::Owner::migrate(&url).await.unwrap();
    ordinary_batch(url, b'?').await;
}

async fn start_subscription(h: &Harness) -> (SubscriptionKey, SubscriptionDraft) {
    let mut draft = draft(&h.platform.identity().await.unwrap());
    let (account, _) = fixture_account(h, "valid").await;
    draft.config.account_ref = Some(account);
    draft.external_id.value = ROOT.into();
    let key = h
        .management
        .ensure_subscription(EnsureSubscriptionRequest {
            workspace_id: SPACE.into(),
            command_id: id(),
            draft_json: serde_json::to_vec(&draft).unwrap(),
            ..Default::default()
        })
        .await
        .unwrap()
        .key
        .into_option()
        .unwrap();
    h.management
        .seed_subscription_runtime(SeedSubscriptionRuntimeRequest {
            key: Some(key.clone()).into(),
            checkpoint: b"previous".into(),
            retry_keys: [FIRST, LAST, "unseen"].map(String::from).into(),
            skip_keys: vec!["skipped".into()],
            ..Default::default()
        })
        .await
        .unwrap();
    h.management.start_scheduler(SPACE);
    draft.config.enabled = true;
    h.management
        .update_subscription(update(&key, &draft.config))
        .await
        .unwrap();
    (key, draft)
}

async fn running_job(h: &Harness, key: &SubscriptionKey) -> DurableKey {
    DurableKey {
        namespace: "trove".into(),
        command_id: h
            .management
            .get_subscription(key.clone())
            .await
            .unwrap()
            .runtime
            .active_command_id
            .clone()
            .unwrap(),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn two_members_project_while_a_third_target_is_still_reading() {
    let h = Harness::database(None).await;
    let (key, _) = start_subscription(&h).await;
    let mut gates = std::collections::BTreeMap::new();
    for _ in 0..2 {
        let (marker, stream) = read_gate(&h).await;
        assert!(gates.insert(marker, stream).is_none());
    }
    let job = running_job(&h, &key).await;
    let jobs = h.ingest.jobs();
    let verify = async |source: &str, unpublished: &[&str]| {
        let receipt = until(async || {
            jobs.targets(&job, "", 8)
                .await
                .unwrap()
                .into_iter()
                .find(|t| t.source.id == source && t.projected)
                .and_then(|t| t.publication)
        })
        .await;
        let (_, _, member, edge, imported) = graph(&h, &receipt.object.item_id).await;
        assert_eq!(Some(imported), receipt.first_published_at_ms);
        assert_eq!(edge.name, format!("{source}.bin"));
        let targets = jobs.targets(&job, "", 8).await.unwrap();
        for source in unpublished {
            let target = targets
                .iter()
                .find(|target| target.source.id == *source)
                .unwrap();
            assert!(target.publication.is_none() && !target.projected);
        }
        assert_eq!(jobs.query(&job).await.unwrap().state(), JobState::Running);
        (member, receipt.object.file.unwrap())
    };
    let first = verify(FIRST, &[MIDDLE, LAST]).await;
    gates.remove(&b'm').unwrap().write_u8(b'+').await.unwrap();
    let second = verify(MIDDLE, &[LAST]).await;
    assert_ne!(first.0, second.0);
    assert_eq!(first.1, second.1);
    gates.remove(&b'l').unwrap().write_u8(b'+').await.unwrap();
    until(async || {
        h.management
            .list_subscription_runs(SubscriptionHistoryRequest {
                key: Some(key.clone()).into(),
                ..Default::default()
            })
            .await
            .unwrap()
            .runs
            .into_iter()
            .find(|run| run.state == "completed" && run.published == 3)
    })
    .await;
    assert!(h.finish().await.is_none());
}

async fn ordinary_batch(url: String, middle_reply: u8) {
    let h = Harness::database(Some(url.clone())).await;
    let (key, mut draft) = start_subscription(&h).await;

    let mut last = None;
    for _ in 0..2 {
        let (marker, mut stream) = read_gate(&h).await;
        match marker {
            b'm' => stream.write_u8(middle_reply).await.unwrap(),
            b'l' => {
                assert!(last.replace(stream).is_none());
            }
            _ => panic!("unexpected file"),
        }
    }
    let job = running_job(&h, &key).await;
    let jobs = h.ingest.jobs();
    let first = until(async || {
        let targets = jobs.targets(&job, "", 8).await.unwrap();
        if !targets
            .iter()
            .any(|t| t.source.id == MIDDLE && t.failure.is_some())
        {
            return None;
        }
        targets
            .into_iter()
            .find(|t| t.source.id == FIRST && t.projected)
            .and_then(|t| t.publication)
    })
    .await;
    assert_eq!(jobs.query(&job).await.unwrap().state(), JobState::Running);
    assert_eq!(
        h.management
            .get_subscription(key.clone())
            .await
            .unwrap()
            .runtime
            .checkpoint,
        b"previous"
    );
    let first_graph = graph(&h, &first.object.item_id).await;
    assert_eq!(first_graph.3.name, format!("{FIRST}.bin"));
    assert_eq!(Some(first_graph.4), first.first_published_at_ms);
    last.as_mut().unwrap().write_u8(b'+').await.unwrap();
    let history = || SubscriptionHistoryRequest {
        key: Some(key.clone()).into(),
        ..Default::default()
    };
    let run = until(async || {
        h.management
            .list_subscription_runs(history())
            .await
            .unwrap()
            .runs
            .into_iter()
            .find(|r| r.finished_at_ms.is_some())
    })
    .await;
    assert_eq!(
        (
            run.state.as_str(),
            run.discovered,
            run.skipped,
            run.published,
            run.failed
        ),
        ("failed", 4, 1, 2, 1)
    );
    assert_eq!(run.previous_checkpoint, b"previous");
    assert_eq!(run.committed_checkpoint, PREFIX);
    let targets = jobs.targets(&job, "", 8).await.unwrap();
    let middle = targets.iter().find(|t| t.source.id == MIDDLE).unwrap();
    assert_eq!(
        middle.failure.as_ref().unwrap().kind,
        weft_ingest::jobs::FailureKind::Provider
    );
    assert!(middle.publication.is_none() && !middle.projected);
    let last = targets.iter().find(|t| t.source.id == LAST).unwrap();
    assert!(last.projected);
    let last_id = last.item_id.clone().unwrap();
    let last_graph = graph(&h, &last_id).await;
    assert_eq!(first_graph.0, last_graph.0);
    assert_ne!(first_graph.1, last_graph.1);
    assert!(h.finish().await.is_some());

    let h = Harness::database(Some(url)).await;
    let state = h
        .management
        .get_subscription(key.clone())
        .await
        .unwrap()
        .runtime
        .into_option()
        .unwrap();
    assert_eq!(state.checkpoint, PREFIX);
    assert_eq!(state.retry_keys, [MIDDLE, "unseen"]);
    assert!(state.paused_reason.is_none());
    assert_eq!(state.skip_keys, ["skipped"]);
    assert_eq!(graph(&h, &first.object.item_id).await, first_graph);
    assert_eq!(graph(&h, &last_id).await, last_graph);
    assert!(
        h.ingest
            .jobs()
            .pending_projections(&job, "", 8)
            .await
            .unwrap()
            .is_empty()
    );

    // The reopened harness has a fresh CAS directory. Restore the known fixture bytes.
    let path = h.root.path().join("known-content");
    tokio::fs::write(&path, CONTENT).await.unwrap();
    h.files.import_file(path).await.unwrap();
    h.management.start_scheduler(SPACE);
    for enabled in [false, true] {
        draft.config.enabled = enabled;
        h.management
            .update_subscription(update(&key, &draft.config))
            .await
            .unwrap();
    }
    let (marker, mut middle) = read_gate(&h).await;
    assert_eq!(marker, b'm');
    middle.write_u8(b'+').await.unwrap();
    let completed = until(async || {
        h.management
            .list_subscription_runs(history())
            .await
            .unwrap()
            .runs
            .into_iter()
            .find(|r| r.state == "completed")
    })
    .await;
    assert_eq!(completed.previous_checkpoint, PREFIX);
    assert_eq!(completed.committed_checkpoint, HEAD);
    let recovered = DurableKey {
        namespace: "trove".into(),
        command_id: completed.command_id,
    };
    until(async || {
        matches!(
            h.ingest.jobs().query(&recovered).await.unwrap(),
            JobRecord::Compacted(_)
        )
        .then_some(())
    })
    .await;
    let state = h
        .management
        .get_subscription(key)
        .await
        .unwrap()
        .runtime
        .into_option()
        .unwrap();
    assert_eq!(state.retry_keys, ["unseen"]);
    assert_eq!(state.skip_keys, ["skipped"]);
    assert_eq!(state.checkpoint, HEAD);
    assert_eq!(graph(&h, &last_id).await, last_graph);
    assert!(h.finish().await.is_none());
}
