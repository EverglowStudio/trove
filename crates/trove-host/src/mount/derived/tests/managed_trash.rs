use super::*;
use crate::mount::tests as mount_tests;
use std::os::unix::fs::MetadataExt;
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

fn target(session: &wire::MountSession, entry: &wire::Snapshot) -> wire::ItemRequest {
    wire::ItemRequest {
        session: session.clone(),
        item: entry.entry.identity(),
        native_incarnation: entry.native_incarnation,
    }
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
    let manifest = owner.files().unwrap().import_file(&input).await.unwrap();
    let cas_path = owner
        .files()
        .unwrap()
        .ready_path(&manifest.hash)
        .await
        .unwrap();
    let physical_files = || {
        [&input, &cas_path].map(|p| {
            let file = std::fs::metadata(p).unwrap();
            (file.dev(), file.ino(), file.nlink())
        })
    };
    let original_files = physical_files();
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
    let primary_name = "first: (2) 100%.bin";
    let second_name = "First: (2) 100%.bin";
    for name in [primary_name, second_name] {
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
    let mut parent = plan.root.clone();
    for name in ["2026-06-02", "other"] {
        let entry = lookup_member(&library, &view, &parent, name).await.unwrap();
        let ViewTarget::Directory { key } = entry.target else {
            panic!("expected date directory");
        };
        parent = key;
    }
    let before = saved
        .page(
            view.clone(),
            ViewPageRequest {
                view: plan.definition.identity,
                directory: parent,
                generation: Some(plan.generation),
                after: String::new(),
                limit: 16,
            },
        )
        .await
        .unwrap();
    let primary = before
        .entries
        .iter()
        .find(|entry| entry.name.ends_with(primary_name))
        .unwrap();
    let EntryIdentity::Representation { binding, .. } = &primary.identity else {
        panic!("expected managed member");
    };
    let alias_name = "legacy %28alias%29 (2).bin";
    let (_, properties) = trove_core::library::views::date_layout::historical_flat_alias(
        "2026-06-02",
        "other",
        &primary.name,
        alias_name,
    )
    .unwrap();
    library
        .apply(
            id(),
            None,
            vec![ItemMutation::EditEdgeProperties {
                edge_id: binding.clone(),
                mutations: properties
                    .into_iter()
                    .map(
                        |(key, value)| weft_core::items::ItemPropertyMutation::MapSet {
                            path: Vec::new(),
                            key,
                            value: weft_core::items::ItemPropertyValue::Atomic(value),
                        },
                    )
                    .collect(),
            }],
        )
        .await
        .unwrap();
    let plan = saved.open(view.clone()).await.unwrap();
    let ns = Arc::new(Namespace::for_mount(owner.clone(), host.management(), None));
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
    let root =
        generation::install_generation(&store, mount.prepare_derived(request).await.unwrap(), None)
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
        .find(|e| e.name == alias_name)
        .expect("alias in date view");
    let original = page
        .entries
        .iter()
        .find(|e| e.name == primary.name)
        .unwrap();
    assert_ne!(first.occurrence_id, original.occurrence_id);
    assert_ne!(first.file_id, original.file_id);
    assert_ne!(first.native_incarnation, original.native_incarnation);
    let second = page
        .entries
        .iter()
        .find(|e| e.name.ends_with(second_name))
        .expect("second file in date view");
    for entry in [first, original, second] {
        assert_eq!(entry.kind, EntryKind::File);
        assert_eq!(&entry.canonical_item_id, file_id);
        assert_eq!(entry.file.as_ref(), Some(&bytes));
        assert_eq!(
            store
                .lookup(mount_id, group.occurrence_id, &entry.name)
                .await
                .unwrap(),
            *entry
        );
        let native = store
            .attributes_native(mount_id, entry.occurrence_id, entry.native_incarnation)
            .await
            .unwrap();
        assert_eq!(native.attributes.link_count, 1);
    }
    assert_ne!(first.file_id, second.file_id);
    assert_ne!(first.native_incarnation, second.native_incarnation);
    assert_ne!(first.occurrence_id, second.occurrence_id);
    assert_eq!(physical_files(), original_files);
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
    let info = mount
        .bootstrap(wire::BootstrapRequest {
            mount_id: mount_id.clone(),
            process: weft_file_host::mount::extension_process_identity(std::process::id(), id())
                .unwrap(),
        })
        .await
        .unwrap();
    let session = info.session.clone();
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
    let recent = DerivedMount {
        boundary_id: id(),
        parent: OccurrenceId::ROOT,
        name: recent::NAME.into(),
        plan: recent::plan(&config.workspace_id).unwrap(),
    };
    generation::install_generation(&store, mount.prepare_derived(recent).await.unwrap(), None)
        .await;
    let directory = mount
        .lookup(wire::LookupRequest {
            target: target(&session, &info.root),
            name: recent::NAME.into(),
        })
        .await
        .unwrap();
    let listing = wire::PageRequest {
        target: target(&session, &directory),
        through: String::new(),
        limit: 16,
        lease_id: None,
        include_dots: false,
    };
    let page = mount.page(listing.clone()).await.unwrap();
    assert_eq!(page.entries.len(), 1);
    let recovered = mount
        .lookup(wire::LookupRequest {
            target: target(&session, &directory),
            name: first.name.clone(),
        })
        .await
        .unwrap();
    assert_ne!(recovered.entry.file_id, first.file_id.0);
    assert_eq!(physical_files(), original_files);
    let rejected = mount
        .remove(wire::RemoveRequest {
            session: session.clone(),
            operation_id: id(),
            expected: wire::EntryStamp {
                occurrence_id: recovered.entry.occurrence_id,
                revision: recovered.entry.revision,
            },
        })
        .await
        .unwrap_err();
    assert!(
        matches!(
            rejected,
            wire::MountError::Failure {
                code: wire::FailureCode::PermissionDenied,
                ..
            }
        ),
        "{rejected:?}"
    );
    let open = wire::OpenRequest {
        target: target(&session, &recovered),
        mode: wire::OpenMode::Read,
        handle_id: id(),
    };
    assert!(matches!(
        mount
            .open(wire::OpenRequest {
                mode: wire::OpenMode::Write,
                handle_id: id(),
                ..open.clone()
            })
            .await,
        Err(wire::MountError::Failure {
            code: wire::FailureCode::PermissionDenied,
            ..
        })
    ));
    let opened = mount.open(open.clone()).await.unwrap();
    let handle = wire::HandleRequest {
        session: session.clone(),
        handle_id: opened.handle_id,
    };
    // Advance the authority but leave the first recovery directory installed.
    // Its enumeration is stale, while the selected recovery key is still valid.
    let other_operation = id();
    let other = mount
        .remove(wire::RemoveRequest {
            session: session.clone(),
            operation_id: other_operation.clone(),
            expected: wire::EntryStamp {
                occurrence_id: second.occurrence_id.0,
                revision: second.revision,
            },
        })
        .await
        .unwrap()
        .item;
    mount
        .reclaim(wire::ReclaimRequest {
            target: target(&session, &other),
            retain_id: other.retain_id.unwrap(),
        })
        .await
        .unwrap();
    assert!(matches!(
        mount.page(listing.clone()).await,
        Err(wire::MountError::Failure {
            code: wire::FailureCode::InvalidDirectoryCookie,
            ..
        })
    ));
    let recovery_lookup = wire::LookupRequest {
        target: target(&session, &directory),
        name: first.name.clone(),
    };
    let held = mount.lookup(recovery_lookup.clone()).await.unwrap();
    assert_eq!(held.entry.identity(), recovered.entry.identity());
    assert!(matches!(
        mount
            .remove(wire::RemoveRequest {
                session: session.clone(),
                operation_id: id(),
                expected: wire::EntryStamp {
                    occurrence_id: held.entry.occurrence_id,
                    revision: held.entry.revision,
                },
            })
            .await,
        Err(wire::MountError::Failure {
            code: wire::FailureCode::PermissionDenied,
            ..
        })
    ));
    mount
        .reclaim(wire::ReclaimRequest {
            target: target(&session, &held),
            retain_id: held.retain_id.unwrap(),
        })
        .await
        .unwrap();
    let other = management
        .list_recently_deleted(
            &scope,
            RecentlyDeletedPage {
                workspace_id: config.workspace_id.clone(),
                limit: 16,
                ..Default::default()
            },
        )
        .await
        .unwrap()
        .entries
        .into_iter()
        .filter_map(|record| record.deletion.into_option())
        .find(|record| record.command_id == other_operation)
        .unwrap();
    management
        .restore_member(
            &scope,
            RestoreMemberRequest {
                key: other.key,
                command_id: id(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(
        lookup_member(&library, &view, &parent, &first.name)
            .await
            .is_none()
    );
    assert!(
        lookup_member(&library, &view, &parent, &original.name)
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
    assert_eq!(
        lookup_member(&library, &view, &parent, &original.name)
            .await
            .unwrap()
            .identity,
        primary.identity
    );
    // The old directory and file are still natively retained after restoration.
    assert!(mount.page(listing).await.is_err());
    assert!(matches!(
        mount.lookup(recovery_lookup).await,
        Err(wire::MountError::Failure {
            code: wire::FailureCode::NotFound,
            ..
        })
    ));
    assert!(matches!(
        mount
            .open(wire::OpenRequest {
                handle_id: id(),
                ..open
            })
            .await,
        Err(wire::MountError::Failure {
            code: wire::FailureCode::NotFound,
            ..
        })
    ));
    let bytes = mount
        .read(wire::ReadRequest {
            handle: handle.clone(),
            offset: 0,
            length: 64,
        })
        .await
        .unwrap();
    assert_eq!(bytes.data.as_slice(), b"shared body");
    assert_eq!(physical_files(), original_files);
    MountService::close(mount.as_ref(), handle).await.unwrap();
    for entry in [recovered, directory] {
        mount
            .reclaim(wire::ReclaimRequest {
                target: target(&session, &entry),
                retain_id: entry.retain_id.unwrap(),
            })
            .await
            .unwrap();
    }
    mount.detach(session).await.unwrap();
    mount.close().await.unwrap();
    host.close().await.unwrap();
}
