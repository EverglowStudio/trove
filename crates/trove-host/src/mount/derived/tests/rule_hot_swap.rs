//! Atomic rule hot-swap over `GenerationSwitch`: changing a saved view's
//! `ProviderViewSpec` naming rule triggers zero media item CRDT writes, swaps
//! filenames atomically on `lookup`/`page`, and keeps already-open old handles
//! readable until closed.
use super::*;
use crate::mount::tests as mount_tests;
use std::collections::BTreeSet;
use trove_core::library::{
    ItemFilter, ItemQuery,
    catalog::{
        ARTIFACT_TYPE, AUTHOR_TYPE, WORK_TYPE,
        projection::{PublicationMetadata, PublishedFile},
    },
    views::{
        DateSourceLabel, NativeViewLayout, ProviderViewSpec,
        saved::{CREATED_VIEW, SavedView},
    },
};
use weft_mount_bridge::{self as wire, MountService};
use weft_mount_catalog::{CatalogStore, DerivedPhase};
use weft_storage::items::{ItemChangeDelta, ItemReadVersion};

const PROVIDER: &str = "alpha";
const PAYLOAD: &[u8] = b"hot-swap-video-payload-vnext";
const JULY_01: i64 = 1_782_835_200_000;

fn id() -> String {
    uuid::Uuid::now_v7().to_string()
}

fn provider_spec(code: &str) -> ProviderViewSpec {
    ProviderViewSpec {
        id: PROVIDER.into(),
        label: "Alpha".into(),
        short_code: Some(code.into()),
        layout: NativeViewLayout::CreatorWorks,
        creator_role: None,
        group_as_work_in_date_type: false,
        date_keep_videos_flat: false,
        date_source_label: Some(DateSourceLabel {
            code: Some(code.into()),
            max_chars: 48,
            separator: None,
        }),
        date_creator_split_at: None,
    }
}

fn target(session: &wire::MountSession, snapshot: &wire::Snapshot) -> wire::ItemRequest {
    wire::ItemRequest {
        session: session.clone(),
        item: snapshot.entry.identity(),
        native_incarnation: snapshot.native_incarnation,
    }
}

async fn lookup_chain(
    mount: &weft_file_host::mount::MountHost,
    session: &wire::MountSession,
    root: &wire::Snapshot,
    components: &[&str],
) -> Vec<wire::Snapshot> {
    let mut chain = vec![root.clone()];
    for name in components {
        let next = mount
            .lookup(wire::LookupRequest {
                target: target(session, chain.last().unwrap()),
                name: (*name).into(),
            })
            .await
            .unwrap();
        chain.push(next);
    }
    chain
}

async fn reclaim_chain(
    mount: &weft_file_host::mount::MountHost,
    session: &wire::MountSession,
    chain: Vec<wire::Snapshot>,
) {
    for entry in chain.into_iter().skip(1).rev() {
        mount
            .reclaim(wire::ReclaimRequest {
                target: target(session, &entry),
                retain_id: entry.retain_id.unwrap(),
            })
            .await
            .unwrap();
    }
}

async fn list_names(
    mount: &weft_file_host::mount::MountHost,
    session: &wire::MountSession,
    dir: &wire::Snapshot,
) -> Vec<String> {
    let page = mount
        .page(wire::PageRequest {
            target: target(session, dir),
            through: String::new(),
            limit: 32,
            lease_id: None,
            include_dots: false,
        })
        .await
        .unwrap();
    assert!(!page.has_more);
    page.entries.into_iter().map(|row| row.entry.name).collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rule_hot_swap_republishes_naming_rule_with_zero_media_writes_and_open_handle_continuity() {
    Box::pin(exercise_rule_hot_swap()).await;
}

async fn exercise_rule_hot_swap() {
    let tmp = tempfile::tempdir().unwrap();
    let host = crate::TroveHost::initialize(mount_tests::library(&tmp.path().join("library")))
        .await
        .unwrap();
    let config = mount_tests::config(&host, tmp.path().join("unused")).await;
    let owner = host.files().owner();
    let library = Library::local(owner.clone(), &config.workspace_id);
    library.catalog().initialize().await.unwrap();
    library.saved_views().initialize().await.unwrap();

    // Import and project one media item under provider `alpha`.
    let input = tmp.path().join("clip.mp4");
    std::fs::write(&input, PAYLOAD).unwrap();
    let manifest = owner.files().unwrap().import_file(&input).await.unwrap();
    let file_meta = ItemFile {
        hash: manifest.hash,
        size: manifest.size,
        media_type: "video/mp4".into(),
    };
    let file_id = library
        .apply(
            id(),
            None,
            vec![ItemMutation::Create {
                temp_id: "file".into(),
                kind: ItemContentKind::File,
                types: vec![],
                title: "clip.mp4".into(),
                properties: Default::default(),
                file: Some(file_meta.clone()),
            }],
        )
        .await
        .unwrap()
        .created_items["file"]
        .clone();
    let payload = serde_json::json!({
        "author": {
            "external_id": { "namespace": PROVIDER, "value": "creator-1" },
            "title": "Creator One",
            "role": "creator"
        },
        "work": {
            "external_id": { "namespace": PROVIDER, "value": "work-1" },
            "title": "Autumn Walk"
        },
        "media": {
            "external_id": { "namespace": PROVIDER, "value": "media-1" },
            "name": "clip.mp4",
            "kind": "video"
        }
    });
    let facts = PublicationMetadata::parse(&serde_json::to_vec(&payload).unwrap()).unwrap();
    library
        .catalog()
        .project_metadata(
            PROVIDER,
            PublishedFile {
                item_id: &file_id,
                file: Some(&file_meta),
                first_published_at_ms: Some(JULY_01),
                ..Default::default()
            },
            &facts,
        )
        .await
        .unwrap();
    let mut media_item_ids: BTreeSet<String> = BTreeSet::from([file_id.clone()]);
    for kind in [WORK_TYPE, ARTIFACT_TYPE, AUTHOR_TYPE] {
        let page = library
            .query(
                ItemQuery {
                    scope: ItemQueryScope::All,
                    predicate: ItemFilter {
                        types: vec![kind.into()],
                        properties: Vec::new(),
                    }
                    .into(),
                    order: Vec::new(),
                },
                String::new(),
                32,
            )
            .await
            .unwrap();
        media_item_ids.extend(page.entries.into_iter().map(|entry| entry.item.id));
    }
    assert!(media_item_ids.len() >= 4);

    // Create saved view v1 using short code `a1`.
    let saved = library.saved_views();
    let def_v1 = presets::date_type_with_providers(&[provider_spec("a1")]);
    let matching = presets::registry().unwrap().compile(&def_v1.query).unwrap();
    let view_id = saved
        .create(id(), None, def_v1, matching.clone(), true)
        .await
        .unwrap()
        .created_items[CREATED_VIEW]
        .clone();
    let plan_v1 = saved.open(view_id.clone()).await.unwrap();

    // Initialize mount + catalog and install generation v1 on a boundary.
    let namespace = Arc::new(Namespace::for_mount(owner.clone(), host.management(), None));
    let mut options = config.options();
    options.derived_namespace = Some(namespace.clone());
    let mount = host.files().initialize_mount(options).await.unwrap();
    let catalog = CatalogStore::open(&host.files().platform())
        .await
        .unwrap()
        .with_derived_namespace(Some(namespace.clone()));
    let mount_id = &config.mount_id;
    let boundary_id = id();
    let req_v1 = DerivedMount {
        boundary_id: boundary_id.clone(),
        parent: OccurrenceId::ROOT,
        name: "date-type".into(),
        plan: saved_plan(&plan_v1, &plan_v1.root).unwrap(),
    };
    let root_v1 = generation::install_generation(
        &catalog,
        mount.prepare_derived(req_v1.clone()).await.unwrap(),
        None,
    )
    .await;

    let info = mount
        .bootstrap(wire::BootstrapRequest {
            mount_id: mount_id.clone(),
            process: weft_file_host::mount::extension_process_identity(std::process::id(), id())
                .unwrap(),
        })
        .await
        .unwrap();
    let session = info.session.clone();

    let name_v1 = "a1.Creator One Autumn Walk.mp4";
    let name_v2 = "b2.Creator One Autumn Walk.mp4";

    // Verify v1 filename on `page`/`lookup` and keep an open file handle across the swap.
    let v1_dir_chain = lookup_chain(
        &mount,
        &session,
        &info.root,
        &["date-type", "2026-07-01", "video"],
    )
    .await;
    assert_eq!(
        list_names(&mount, &session, v1_dir_chain.last().unwrap()).await,
        vec![name_v1]
    );
    let old_file_snap = mount
        .lookup(wire::LookupRequest {
            target: target(&session, v1_dir_chain.last().unwrap()),
            name: name_v1.into(),
        })
        .await
        .unwrap();
    let opened_old = mount
        .open(wire::OpenRequest {
            target: target(&session, &old_file_snap),
            handle_id: id(),
            mode: wire::OpenMode::Read,
        })
        .await
        .unwrap();
    let old_handle = wire::HandleRequest {
        session: session.clone(),
        handle_id: opened_old.handle_id,
    };
    reclaim_chain(&mount, &session, v1_dir_chain).await;

    // Modify ONLY the saved view's ProviderViewSpec (`a1` -> `b2`).
    let before_rule_edit = ItemReadVersion::from(&library.state().await.unwrap());
    let def_v2 = presets::date_type_with_providers(&[provider_spec("b2")]);
    saved
        .replace(
            id(),
            None,
            SavedView {
                item_id: view_id.clone(),
                definition: def_v2,
                matching: matching.clone(),
                enabled: true,
            },
        )
        .await
        .unwrap();
    let after_rule_edit = ItemReadVersion::from(&library.state().await.unwrap());

    // Prove zero CRDT writes touched any media item (Work, Artifact, File, Author).
    let space = library.space();
    let from = before_rule_edit.clone();
    let to = after_rule_edit.clone();
    let expected_view_id = view_id.clone();
    let media_ids_check = media_item_ids.clone();
    owner
        .storage(move |store| {
            Box::pin(async move {
                let ItemChangeDelta::Summary(summary) =
                    store.item_change_summary(&space, &from, &to).await.unwrap()
                else {
                    panic!("expected bounded ItemChangeSummary after saved view rule edit");
                };
                assert_eq!(summary.touched_item_ids, BTreeSet::from([expected_view_id]));
                assert!(summary.touched_item_ids.is_disjoint(&media_ids_check));
                assert!(summary.added_edges.is_empty());
                assert!(!summary.existing_edges_changed);
                assert!(!summary.files_changed);
                Ok(())
            })
        })
        .await
        .unwrap();

    // Compile v2 plan: digest changed while root key stays identical.
    let plan_v2 = saved.open(view_id.clone()).await.unwrap();
    let encoded_v2 = saved_plan(&plan_v2, &plan_v2.root).unwrap();
    assert_ne!(encoded_v2.digest, req_v1.plan.digest);
    assert_eq!(encoded_v2.root, req_v1.plan.root);

    // Hot-swap the existing boundary using its applied stamp.
    let applied_v1 = catalog
        .applied_lookup(mount_id, OccurrenceId::ROOT, "date-type")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(applied_v1.canonical_item_id, root_v1.canonical_item_id);
    let req_v2 = DerivedMount {
        boundary_id: boundary_id.clone(),
        parent: OccurrenceId::ROOT,
        name: "date-type".into(),
        plan: encoded_v2,
    };
    let root_v2 = generation::install_generation(
        &catalog,
        mount.prepare_derived(req_v2).await.unwrap(),
        Some(applied_v1.stamp()),
    )
    .await;
    assert_ne!(root_v2.canonical_item_id, root_v1.canonical_item_id);

    // Old generation stays `Retiring` while `old_handle` holds it open; new is `Current`.
    let generations = catalog.derived_generations(mount_id).await.unwrap();
    assert!(generations.iter().any(|row| {
        row.binding.generation_id == root_v2.canonical_item_id && row.phase == DerivedPhase::Current
    }));
    assert!(generations.iter().any(|row| {
        row.binding.generation_id == root_v1.canonical_item_id
            && row.phase == DerivedPhase::Retiring
    }));

    // New generation immediately exposes the new filename on `page` and `lookup`,
    // and rejects the old filename with NotFound.
    let v2_dir_chain = lookup_chain(
        &mount,
        &session,
        &info.root,
        &["date-type", "2026-07-01", "video"],
    )
    .await;
    assert_eq!(
        list_names(&mount, &session, v2_dir_chain.last().unwrap()).await,
        vec![name_v2]
    );
    assert!(matches!(
        mount
            .lookup(wire::LookupRequest {
                target: target(&session, v2_dir_chain.last().unwrap()),
                name: name_v1.into(),
            })
            .await,
        Err(wire::MountError::Failure {
            code: wire::FailureCode::NotFound,
            ..
        })
    ));

    // Open and read the new filename.
    let new_file_snap = mount
        .lookup(wire::LookupRequest {
            target: target(&session, v2_dir_chain.last().unwrap()),
            name: name_v2.into(),
        })
        .await
        .unwrap();
    let opened_new = mount
        .open(wire::OpenRequest {
            target: target(&session, &new_file_snap),
            handle_id: id(),
            mode: wire::OpenMode::Read,
        })
        .await
        .unwrap();
    let new_handle = wire::HandleRequest {
        session: session.clone(),
        handle_id: opened_new.handle_id,
    };
    let new_read = mount
        .read(wire::ReadRequest {
            handle: new_handle.clone(),
            offset: 0,
            length: 128,
        })
        .await
        .unwrap();
    assert_eq!(new_read.data.as_slice(), PAYLOAD);
    MountService::close(mount.as_ref(), new_handle)
        .await
        .unwrap();
    mount
        .reclaim(wire::ReclaimRequest {
            target: target(&session, &new_file_snap),
            retain_id: new_file_snap.retain_id.unwrap(),
        })
        .await
        .unwrap();
    reclaim_chain(&mount, &session, v2_dir_chain).await;

    // Already-open handle on the old generation still reads cleanly after the cutover!
    let old_read = mount
        .read(wire::ReadRequest {
            handle: old_handle.clone(),
            offset: 0,
            length: 128,
        })
        .await
        .unwrap();
    assert_eq!(old_read.data.as_slice(), PAYLOAD);

    // Round-trip rule swap back to v1 (`a1`) succeeds cleanly with zero media writes.
    let before_revert = ItemReadVersion::from(&library.state().await.unwrap());
    saved
        .replace(
            id(),
            None,
            SavedView {
                item_id: view_id.clone(),
                definition: presets::date_type_with_providers(&[provider_spec("a1")]),
                matching,
                enabled: true,
            },
        )
        .await
        .unwrap();
    let after_revert = ItemReadVersion::from(&library.state().await.unwrap());
    let space = library.space();
    let expected_view_id = view_id.clone();
    owner
        .storage(move |store| {
            Box::pin(async move {
                let ItemChangeDelta::Summary(summary) = store
                    .item_change_summary(&space, &before_revert, &after_revert)
                    .await
                    .unwrap()
                else {
                    panic!("expected summary on revert");
                };
                assert_eq!(summary.touched_item_ids, BTreeSet::from([expected_view_id]));
                assert!(summary.touched_item_ids.is_disjoint(&media_item_ids));
                Ok(())
            })
        })
        .await
        .unwrap();
    let plan_v3 = saved.open(view_id).await.unwrap();
    let applied_v2 = catalog
        .applied_lookup(mount_id, OccurrenceId::ROOT, "date-type")
        .await
        .unwrap()
        .unwrap();
    let root_v3 = generation::install_generation(
        &catalog,
        mount
            .prepare_derived(DerivedMount {
                boundary_id,
                parent: OccurrenceId::ROOT,
                name: "date-type".into(),
                plan: saved_plan(&plan_v3, &plan_v3.root).unwrap(),
            })
            .await
            .unwrap(),
        Some(applied_v2.stamp()),
    )
    .await;
    assert_ne!(root_v3.canonical_item_id, root_v2.canonical_item_id);
    let v3_dir_chain = lookup_chain(
        &mount,
        &session,
        &info.root,
        &["date-type", "2026-07-01", "video"],
    )
    .await;
    assert_eq!(
        list_names(&mount, &session, v3_dir_chain.last().unwrap()).await,
        vec![name_v1]
    );
    reclaim_chain(&mount, &session, v3_dir_chain).await;

    // Old handle is STILL readable even after a second generation swap!
    let old_read_again = mount
        .read(wire::ReadRequest {
            handle: old_handle.clone(),
            offset: 0,
            length: 128,
        })
        .await
        .unwrap();
    assert_eq!(old_read_again.data.as_slice(), PAYLOAD);

    MountService::close(mount.as_ref(), old_handle)
        .await
        .unwrap();
    mount
        .reclaim(wire::ReclaimRequest {
            target: target(&session, &old_file_snap),
            retain_id: old_file_snap.retain_id.unwrap(),
        })
        .await
        .unwrap();
    mount.detach(session).await.unwrap();
    mount.close().await.unwrap();
    host.close().await.unwrap();
}
