use super::*;
use crate::mount::{tests as mount_tests, trash::Authority};
use trove_core::library::catalog::projection::{PublicationMetadata, PublishedFile};
use trove_management::{
    api::{RecentlyDeletedPage, RestoreMemberRequest},
    recently_deleted::TrashScope,
};
use weft_mount_bridge::{self as wire, MountService};
use weft_mount_catalog::{CatalogStore, EntryKind};

fn id() -> String {
    uuid::Uuid::now_v7().to_string()
}

async fn lookup_member(
    library: &Library,
    view: &str,
    parent: &DirectoryKey,
    name: &str,
) -> Option<ViewEntry> {
    let saved = library.saved_views();
    let plan = saved.open(view.to_owned()).await.unwrap();
    saved
        .lookup(
            view.to_owned(),
            ViewLookupRequest {
                view: plan.definition.identity,
                generation: plan.generation,
                directory: parent.clone(),
                name: name.to_owned(),
            },
        )
        .await
        .unwrap()
        .entry
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn removing_the_selected_date_occurrence_preserves_the_other_member_and_restores_its_name() {
    Box::pin(selected_occurrence()).await;
}

async fn selected_occurrence() {
    let tmp = tempfile::tempdir().unwrap();
    let host = crate::TroveHost::initialize(mount_tests::library(&tmp.path().join("library")))
        .await
        .unwrap();
    let config = mount_tests::config(&host, tmp.path().join("unused")).await;
    let owner = host.files().owner();
    let library = Library::local(owner.clone(), &config.workspace_id);
    let catalog = library.catalog();
    catalog.initialize().await.unwrap();
    let input = tmp.path().join("body");
    std::fs::write(&input, b"shared body").unwrap();
    let manifest = owner.files().unwrap().import_file(input).await.unwrap();
    let bytes = ItemFile {
        hash: manifest.hash,
        size: manifest.size,
        media_type: "application/octet-stream".into(),
    };
    let created = library
        .apply(
            id(),
            None,
            vec![ItemMutation::Create {
                temp_id: "body".into(),
                kind: ItemContentKind::File,
                types: vec![],
                title: "body".into(),
                properties: Default::default(),
                file: Some(bytes.clone()),
            }],
        )
        .await
        .unwrap();
    let file_id = &created.created_items["body"];
    for name in ["first.bin", "second.bin"] {
        let payload = serde_json::json!({
            "author": {"external_id": {"namespace": "fixture", "value": "test-author"}},
            "work": {"external_id": {"namespace": "fixture", "value": name}, "title": name},
            "media": {"external_id": {"namespace": "fixture", "value": "shared-body"}, "name": name, "kind": "document"}
        });
        let facts = PublicationMetadata::parse(&serde_json::to_vec(&payload).unwrap()).unwrap();
        catalog
            .project_metadata(
                "fixture",
                PublishedFile {
                    item_id: file_id,
                    file: Some(&bytes),
                    first_published_at_ms: Some(1_780_358_400_000),
                    ..Default::default()
                },
                &facts,
            )
            .await
            .unwrap();
    }
    let saved = library.saved_views();
    saved.initialize().await.unwrap();
    let date = presets::date_type();
    let query = presets::registry().unwrap().compile(&date.query).unwrap();
    let view = saved
        .create("date-type".into(), None, date, query, true)
        .await
        .unwrap()
        .created_items[saved::CREATED_VIEW]
        .clone();
    let plan = saved.open(view.clone()).await.unwrap();
    let ns = Arc::new(Namespace::with_authority(
        owner.clone(),
        Some(Authority::Local(host.management())),
    ));
    let mut options = config.options();
    options.derived_namespace = Some(ns.clone());
    let mount = host.files().initialize_mount(options).await.unwrap();
    let store = CatalogStore::open(&host.files().platform())
        .await
        .unwrap()
        .with_derived_namespace(Some(ns));
    let request = DerivedMount {
        boundary_id: id(),
        parent: OccurrenceId::ROOT,
        name: "date-type".into(),
        plan: saved_plan(&plan, &plan.root).unwrap(),
    };
    let root = refresh_scope::install_generation(
        &store,
        mount.prepare_derived(request).await.unwrap(),
        None,
    )
    .await;
    let mount_id = &config.mount_id;
    let day = store
        .lookup(mount_id, root.occurrence_id, "2026-06-02")
        .await
        .unwrap();
    let group = store
        .lookup(mount_id, day.occurrence_id, "other")
        .await
        .unwrap();
    let page = store
        .page(mount_id, group.occurrence_id, "", 32)
        .await
        .unwrap();
    let first = page
        .entries
        .iter()
        .find(|e| e.name.ends_with("first.bin"))
        .expect("first file in date view");
    let second = page
        .entries
        .iter()
        .find(|e| e.name.ends_with("second.bin"))
        .expect("second file in date view");
    assert_eq!(
        (first.kind, first.file_id),
        (EntryKind::File, second.file_id)
    );
    assert_ne!(first.occurrence_id, second.occurrence_id);
    let selection = store
        .selected_derived_file(mount_id, first.stamp())
        .await
        .unwrap()
        .unwrap();
    let parent: DirectoryKey = decode(&selection.directory.key, MAX_DERIVED_KEY_BYTES).unwrap();
    let expected = lookup_member(&library, &view, &parent, &first.name)
        .await
        .unwrap();
    let EntryIdentity::Representation {
        artifact, binding, ..
    } = &expected.identity
    else {
        panic!("managed file")
    };
    let session = mount
        .bootstrap(wire::BootstrapRequest {
            mount_id: mount_id.clone(),
            process: weft_file_host::mount::extension_process_identity(std::process::id(), id())
                .unwrap(),
        })
        .await
        .unwrap()
        .session;
    let operation = id();
    let request = wire::RemoveRequest {
        session: session.clone(),
        operation_id: operation.clone(),
        expected: wire::EntryStamp {
            occurrence_id: first.occurrence_id.0,
            revision: first.revision,
        },
    };
    let stale = wire::RemoveRequest {
        expected: wire::EntryStamp {
            revision: first.revision + 1,
            ..request.expected.clone()
        },
        ..request.clone()
    };
    assert!(matches!(
        mount.remove(stale).await,
        Err(wire::MountError::Failure {
            code: wire::FailureCode::Conflict,
            ..
        })
    ));
    let reply = mount.remove(request).await.unwrap();
    assert_eq!(reply.item.entry.occurrence_id, first.occurrence_id.0);
    mount
        .reclaim(wire::ReclaimRequest {
            target: wire::ItemRequest {
                session: session.clone(),
                item: reply.item.entry.identity(),
                native_incarnation: reply.item.native_incarnation,
            },
            retain_id: reply.item.retain_id.unwrap(),
        })
        .await
        .unwrap();
    let management = host.management();
    let scope = TrashScope::library_owner(&config.workspace_id).unwrap();
    let deleted = management
        .list_recently_deleted(
            &scope,
            RecentlyDeletedPage {
                workspace_id: config.workspace_id.clone(),
                limit: 16,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(deleted.entries.len(), 1);
    let record = &deleted.entries[0];
    let member = record.member.as_option().unwrap();
    assert_eq!(
        (&member.artifact_id, &member.binding_id, &member.file_id),
        (artifact, binding, file_id)
    );
    assert_eq!(record.origin.as_option().unwrap().name, first.name);
    let receipt = record.deletion.as_option().unwrap();
    assert_eq!(receipt.command_id, operation);
    assert!(
        lookup_member(&library, &view, &parent, &first.name)
            .await
            .is_none()
    );
    assert!(
        lookup_member(&library, &view, &parent, &second.name)
            .await
            .is_some()
    );
    management
        .restore_member(
            &scope,
            RestoreMemberRequest {
                key: receipt.key.clone(),
                command_id: id(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(
        lookup_member(&library, &view, &parent, &first.name)
            .await
            .unwrap()
            .identity,
        expected.identity
    );
    mount.detach(session).await.unwrap();
    mount.close().await.unwrap();
    host.close().await.unwrap();
}
