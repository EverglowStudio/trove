//! Atomic rule hot-swap over `GenerationSwitch`: changing a `trove:view`'s
//! `ProviderViewSpec` naming rule triggers zero media item CRDT writes, swaps
//! filenames atomically on `lookup`/`page`, and keeps already-open old handles
//! readable until closed.
use super::*;
use crate::mount::tests as mount_tests;
use std::collections::BTreeSet;
use tokio_util::sync::CancellationToken;
use trove_core::library::{
    ItemFilter, ItemQuery,
    catalog::{
        ARTIFACT_TYPE, AUTHOR_TYPE, WORK_TYPE,
        projection::{PublicationMetadata, PublishedFile},
    },
    views::{
        CREATED_VIEW, DateSourceLabel, MountPresetKind, NativeViewLayout, ProviderViewSpec,
        ScopedOrder, ViewFieldDisplay, ViewLayout, ViewRecord, ViewSpec,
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
    library.view_store().initialize().await.unwrap();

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

    // Create `trove:view` mount v1 using short code `a1`.
    let views = library.view_store();
    let def_v1 = presets::date_type_with_providers(&[provider_spec("a1")]);
    let matching = presets::registry().unwrap().compile(&def_v1.query).unwrap();
    let view_id = views
        .create(
            id(),
            None,
            ViewSpec::for_mount("date-type", def_v1, matching.clone(), Vec::new(), true),
            true,
        )
        .await
        .unwrap()
        .created_items[CREATED_VIEW]
        .clone();
    let plan_v1 = views.open_mount(view_id.clone()).await.unwrap();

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
        plan: mount_plan(&plan_v1, &plan_v1.root).unwrap(),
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
    let v1_dir_chain =
        lookup_chain(&mount, &session, &info.root, &["date-type", "2026-07-01"]).await;
    assert_eq!(
        list_names(&mount, &session, v1_dir_chain.last().unwrap()).await,
        vec!["other", name_v1]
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

    // Modify ONLY the view's ProviderViewSpec (`a1` -> `b2`).
    let before_rule_edit = ItemReadVersion::from(&library.state().await.unwrap());
    let def_v2 = presets::date_type_with_providers(&[provider_spec("b2")]);
    views
        .replace(
            id(),
            None,
            ViewRecord {
                item_id: view_id.clone(),
                spec: ViewSpec::for_mount("date-type", def_v2, matching.clone(), Vec::new(), true),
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
    let plan_v2 = views.open_mount(view_id.clone()).await.unwrap();
    let encoded_v2 = mount_plan(&plan_v2, &plan_v2.root).unwrap();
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
    let v2_dir_chain =
        lookup_chain(&mount, &session, &info.root, &["date-type", "2026-07-01"]).await;
    assert_eq!(
        list_names(&mount, &session, v2_dir_chain.last().unwrap()).await,
        vec!["other", name_v2]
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
    views
        .replace(
            id(),
            None,
            ViewRecord {
                item_id: view_id.clone(),
                spec: ViewSpec::for_mount(
                    "date-type",
                    presets::date_type_with_providers(&[provider_spec("a1")]),
                    matching,
                    Vec::new(),
                    true,
                ),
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
    let plan_v3 = views.open_mount(view_id).await.unwrap();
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
                plan: mount_plan(&plan_v3, &plan_v3.root).unwrap(),
            })
            .await
            .unwrap(),
        Some(applied_v2.stamp()),
    )
    .await;
    assert_ne!(root_v3.canonical_item_id, root_v2.canonical_item_id);
    let v3_dir_chain =
        lookup_chain(&mount, &session, &info.root, &["date-type", "2026-07-01"]).await;
    assert_eq!(
        list_names(&mount, &session, v3_dir_chain.last().unwrap()).await,
        vec!["other", name_v1]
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn runtime_manifest_rule_hot_switch_updates_native_and_date_type_with_zero_crdt_writes_cow_reuse_and_failure_isolation()
 {
    Box::pin(exercise_runtime_manifest_rule_hot_switch()).await;
}

async fn exercise_runtime_manifest_rule_hot_switch() {
    use tokio_util::sync::CancellationToken;

    let tmp = tempfile::tempdir().unwrap();
    let host = crate::TroveHost::initialize(mount_tests::library(&tmp.path().join("library")))
        .await
        .unwrap();
    let config = mount_tests::config(&host, tmp.path().join("unused")).await;
    let owner = host.files().owner();
    let library = Library::local(owner.clone(), &config.workspace_id);
    library.catalog().initialize().await.unwrap();
    library.view_store().initialize().await.unwrap();

    // Seed one media item under provider `alpha` and one under provider `beta`.
    for (prov, creator, work_key, work_title, media_key, fname, bytes) in [
        (
            "alpha",
            "Creator Alpha",
            "alpha-w1",
            "Alpha Work",
            "alpha-m1",
            "alpha.mp4",
            PAYLOAD,
        ),
        (
            "beta",
            "Creator Beta",
            "beta-w1",
            "Beta Work",
            "beta-m1",
            "beta.mp4",
            b"beta-video-payload-v1".as_slice(),
        ),
    ] {
        let input = tmp.path().join(fname);
        std::fs::write(&input, bytes).unwrap();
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
                    title: fname.into(),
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
                "external_id": { "namespace": prov, "value": format!("{prov}-c1") },
                "title": creator,
                "role": "creator"
            },
            "work": {
                "external_id": { "namespace": prov, "value": work_key },
                "title": work_title
            },
            "media": {
                "external_id": { "namespace": prov, "value": media_key },
                "name": fname,
                "kind": "video"
            }
        });
        let facts = PublicationMetadata::parse(&serde_json::to_vec(&payload).unwrap()).unwrap();
        library
            .catalog()
            .project_metadata(
                prov,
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
    }

    let make_spec = |prov: &str, label: &str, code: &str| ProviderViewSpec {
        id: prov.into(),
        label: label.into(),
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
    };

    // `trove:view` items in CRDT carry ZERO provider-specific rules (`providers = []`).
    let views = library.view_store();
    let date_base_def = presets::date_type();
    let native_base_def = presets::native();
    let registry = presets::registry().unwrap();
    let date_view_id = views
        .create(
            id(),
            None,
            ViewSpec::for_mount(
                "date-type",
                date_base_def.clone(),
                registry.compile(&date_base_def.query).unwrap(),
                Vec::new(),
                true,
            ),
            true,
        )
        .await
        .unwrap()
        .created_items[CREATED_VIEW]
        .clone();
    let native_view_id = views
        .create(
            id(),
            None,
            ViewSpec::for_mount(
                "native",
                native_base_def.clone(),
                registry.compile(&native_base_def.query).unwrap(),
                Vec::new(),
                true,
            ),
            true,
        )
        .await
        .unwrap()
        .created_items[CREATED_VIEW]
        .clone();

    let runtime_v1 = vec![
        make_spec("alpha", "Alpha", "a1"),
        make_spec("beta", "Beta", "b1"),
    ];
    let runtime_v1_reordered = vec![
        make_spec("beta", "Beta", "b1"),
        make_spec("alpha", "Alpha", "a1"),
    ];

    let date_plan_v1 = with_runtime_providers(
        &views.open_mount(date_view_id.clone()).await.unwrap(),
        &runtime_v1,
    )
    .unwrap();
    let date_plan_v1_reordered = with_runtime_providers(
        &views.open_mount(date_view_id).await.unwrap(),
        &runtime_v1_reordered,
    )
    .unwrap();
    let native_plan_v1 = with_runtime_providers(
        &views.open_mount(native_view_id).await.unwrap(),
        &runtime_v1,
    )
    .unwrap();

    // Digest determinism: byte-identical between `trove-host` and `trove-core`
    // (`ViewPlan::derived_plan_digest`), peer-identical across provider ordering
    // and change_head advances, and invariant for inline views.
    let digest_a = compute_view_plan_digest(&date_plan_v1, &date_plan_v1.root).unwrap();
    let digest_b =
        compute_view_plan_digest(&date_plan_v1_reordered, &date_plan_v1_reordered.root).unwrap();
    assert_eq!(digest_a, digest_b);
    assert_eq!(
        digest_a,
        date_plan_v1
            .derived_plan_digest(FORMAT, &date_plan_v1.root)
            .unwrap(),
        "trove-host and trove-core must produce byte-identical derived plan digests"
    );
    assert_eq!(
        compute_view_plan_digest(&native_plan_v1, &native_plan_v1.root).unwrap(),
        native_plan_v1
            .derived_plan_digest(FORMAT, &native_plan_v1.root)
            .unwrap(),
    );
    let rebound_higher_head = date_plan_v1
        .with_input_version(
            &date_plan_v1.root.library,
            &ItemReadVersion {
                epoch: date_plan_v1.generation.epoch.clone(),
                change_head: date_plan_v1.generation.change_head + 99,
            },
        )
        .unwrap();
    assert_eq!(
        digest_a,
        compute_view_plan_digest(&rebound_higher_head, &rebound_higher_head.root).unwrap()
    );

    let namespace = Arc::new(Namespace::for_mount(owner.clone(), host.management(), None));
    let mut options = config.options();
    options.derived_namespace = Some(namespace.clone());
    let mount = host.files().initialize_mount(options).await.unwrap();
    let catalog = CatalogStore::open(&host.files().platform())
        .await
        .unwrap()
        .with_derived_namespace(Some(namespace.clone()));
    let mount_id = &config.mount_id;

    let date_boundary_id = id();
    let native_boundary_id = id();
    let date_req_v1 = DerivedMount {
        boundary_id: date_boundary_id.clone(),
        parent: OccurrenceId::ROOT,
        name: "date-type".into(),
        plan: mount_plan(&date_plan_v1, &date_plan_v1.root).unwrap(),
    };
    let native_req_v1 = DerivedMount {
        boundary_id: native_boundary_id.clone(),
        parent: OccurrenceId::ROOT,
        name: "native".into(),
        plan: mount_plan(&native_plan_v1, &native_plan_v1.root).unwrap(),
    };
    let date_root_v1 = generation::install_generation(
        &catalog,
        mount.prepare_derived(date_req_v1.clone()).await.unwrap(),
        None,
    )
    .await;
    let native_root_v1 = generation::install_generation(
        &catalog,
        mount.prepare_derived(native_req_v1.clone()).await.unwrap(),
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

    // Open a file handle on v1 (`a1.*`) BEFORE the runtime rule hot-switch.
    let v1_chain = lookup_chain(&mount, &session, &info.root, &["date-type", "2026-07-01"]).await;
    let old_name = "a1.Creator Alpha Alpha Work.mp4";
    let new_name = "a2.Creator Alpha Alpha Work.mp4";
    assert!(
        list_names(&mount, &session, v1_chain.last().unwrap())
            .await
            .contains(&old_name.to_owned())
    );
    let old_file = mount
        .lookup(wire::LookupRequest {
            target: target(&session, v1_chain.last().unwrap()),
            name: old_name.into(),
        })
        .await
        .unwrap();
    let opened_old = mount
        .open(wire::OpenRequest {
            target: target(&session, &old_file),
            handle_id: id(),
            mode: wire::OpenMode::Read,
        })
        .await
        .unwrap();
    let old_handle = wire::HandleRequest {
        session: session.clone(),
        handle_id: opened_old.handle_id,
    };
    reclaim_chain(&mount, &session, v1_chain).await;

    // Record exact CRDT version BEFORE updating ONLY `alpha` (`a1 -> a2`, `Alpha -> AlphaV2`).
    let version_before = ItemReadVersion::from(&library.state().await.unwrap());
    let runtime_v2 = vec![
        make_spec("alpha", "AlphaV2", "a2"),
        make_spec("beta", "Beta", "b1"),
    ];

    // Switch `date-type` via `prepare_rule_switch_candidate` + `derived_rule_switch_needed`
    // + `complete_derived_rule_switch` with ZERO CRDT writes!
    let date_current = catalog
        .current_derived_generation(mount_id, &date_boundary_id)
        .await
        .unwrap()
        .unwrap();
    let date_plan_v2 = with_runtime_providers(&date_plan_v1, &runtime_v2).unwrap();
    let date_desired_v2 = DerivedMount {
        boundary_id: date_boundary_id.clone(),
        parent: OccurrenceId::ROOT,
        name: "date-type".into(),
        plan: mount_plan(&date_plan_v2, &date_plan_v2.root).unwrap(),
    };
    assert!(
        catalog
            .derived_rule_switch_needed(mount_id, &date_desired_v2)
            .await
            .unwrap()
    );
    let date_ready_v2 = rule_switch::prepare_rule_switch_candidate(
        &catalog,
        &host.files(),
        &namespace,
        mount_id,
        &date_current,
        &date_desired_v2,
        &date_plan_v2,
        &CancellationToken::new(),
    )
    .await
    .unwrap()
    .expect("date-type rule switch must produce Ready candidate");
    let date_root_v2 =
        generation::install_generation(&catalog, date_ready_v2, Some(date_root_v1.stamp())).await;
    assert_ne!(
        date_root_v2.canonical_item_id,
        date_root_v1.canonical_item_id
    );
    assert!(
        !catalog
            .derived_rule_switch_needed(mount_id, &date_desired_v2)
            .await
            .unwrap()
    );

    // Switch `native` via `prepare_rule_switch_candidate`: MUST CoW-reuse untouched `beta`!
    let native_current = catalog
        .current_derived_generation(mount_id, &native_boundary_id)
        .await
        .unwrap()
        .unwrap();
    let native_plan_v2 = with_runtime_providers(&native_plan_v1, &runtime_v2).unwrap();
    let native_desired_v2 = DerivedMount {
        boundary_id: native_boundary_id.clone(),
        parent: OccurrenceId::ROOT,
        name: "native".into(),
        plan: mount_plan(&native_plan_v2, &native_plan_v2.root).unwrap(),
    };
    assert!(
        catalog
            .derived_rule_switch_needed(mount_id, &native_desired_v2)
            .await
            .unwrap()
    );
    let mat_before_native_switch = namespace.materialization_count();
    let native_ready_v2 = rule_switch::prepare_rule_switch_candidate(
        &catalog,
        &host.files(),
        &namespace,
        mount_id,
        &native_current,
        &native_desired_v2,
        &native_plan_v2,
        &CancellationToken::new(),
    )
    .await
    .unwrap()
    .expect("native rule switch must produce Ready candidate");
    let mat_after_native_switch = namespace.materialization_count();
    // Root + AlphaV2 + AlphaV2/Creator Alpha + AlphaV2/Creator Alpha/Alpha Work = 4 directories;
    // untouched `Beta` (3 dirs) and `local` (1 dir) MUST NOT be rematerialized!
    let rematerialized = mat_after_native_switch - mat_before_native_switch;
    assert!(
        rematerialized <= 4,
        "expected CoW reuse of untouched Beta/local branches (<= 4 dir materializations), got {rematerialized}"
    );
    let _native_root_v2 =
        generation::install_generation(&catalog, native_ready_v2, Some(native_root_v1.stamp()))
            .await;

    // Verify ZERO CRDT writes across BOTH hot-switches!
    let version_after = ItemReadVersion::from(&library.state().await.unwrap());
    assert_eq!(
        version_before, version_after,
        "runtime manifest rule hot-switch must perform ZERO CRDT writes"
    );

    // Verify new `date-type` name (`a2.*`) and new `native` directory label (`AlphaV2`, `Beta`).
    let v2_chain = lookup_chain(&mount, &session, &info.root, &["date-type", "2026-07-01"]).await;
    let v2_names = list_names(&mount, &session, v2_chain.last().unwrap()).await;
    assert!(v2_names.contains(&new_name.to_owned()), "got {v2_names:?}");
    assert!(!v2_names.contains(&old_name.to_owned()), "got {v2_names:?}");
    reclaim_chain(&mount, &session, v2_chain).await;

    let native_chain = lookup_chain(&mount, &session, &info.root, &["native"]).await;
    let native_dirs = list_names(&mount, &session, native_chain.last().unwrap()).await;
    assert!(
        native_dirs.contains(&"AlphaV2".to_owned()),
        "got {native_dirs:?}"
    );
    assert!(
        native_dirs.contains(&"Beta".to_owned()),
        "got {native_dirs:?}"
    );
    reclaim_chain(&mount, &session, native_chain).await;

    // Open old file handle from v1 MUST STILL read cleanly after cutover!
    let old_read = mount
        .read(wire::ReadRequest {
            handle: old_handle.clone(),
            offset: 0,
            length: 128,
        })
        .await
        .unwrap();
    assert_eq!(old_read.data.as_slice(), PAYLOAD);

    // Failure isolation: a cancelled candidate during `prepare_rule_switch_candidate`
    // MUST clean up its `phase='preparing'` row immediately and leave `Current` untouched!
    let cancelled = CancellationToken::new();
    cancelled.cancel();
    let runtime_v3 = vec![
        make_spec("alpha", "AlphaV3", "a3"),
        make_spec("beta", "Beta", "b1"),
    ];
    let date_current_v2 = catalog
        .current_derived_generation(mount_id, &date_boundary_id)
        .await
        .unwrap()
        .unwrap();
    let date_plan_v3 = with_runtime_providers(&date_plan_v2, &runtime_v3).unwrap();
    let date_desired_v3 = DerivedMount {
        boundary_id: date_boundary_id.clone(),
        parent: OccurrenceId::ROOT,
        name: "date-type".into(),
        plan: mount_plan(&date_plan_v3, &date_plan_v3.root).unwrap(),
    };
    let failed_res = rule_switch::prepare_rule_switch_candidate(
        &catalog,
        &host.files(),
        &namespace,
        mount_id,
        &date_current_v2,
        &date_desired_v3,
        &date_plan_v3,
        &cancelled,
    )
    .await;
    assert!(matches!(failed_res, Err(CatalogError::Closed)));
    let rows_after_fail = catalog.derived_generations(mount_id).await.unwrap();
    assert!(
        !rows_after_fail
            .iter()
            .any(|row| row.phase == DerivedPhase::Preparing),
        "failed/cancelled rule switch must leave ZERO orphaned preparing rows"
    );
    let still_active = catalog
        .current_derived_generation(mount_id, &date_boundary_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        still_active.binding.generation_id, date_root_v2.canonical_item_id,
        "failed rule switch must keep active generation untouched"
    );

    // Plugin removal (`alpha` removed, only `beta` remains): stateless overlay drops `alpha` cleanly.
    let runtime_beta_only = vec![make_spec("beta", "Beta", "b1")];
    let overlaid_after_remove = overlay_runtime_providers(&[], &runtime_beta_only);
    assert_eq!(overlaid_after_remove.len(), 1);
    assert_eq!(overlaid_after_remove[0].id, "beta");

    MountService::close(mount.as_ref(), old_handle)
        .await
        .unwrap();
    mount
        .reclaim(wire::ReclaimRequest {
            target: target(&session, &old_file),
            retain_id: old_file.retain_id.unwrap(),
        })
        .await
        .unwrap();
    mount.detach(session).await.unwrap();
    mount.close().await.unwrap();
    host.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn removed_runtime_provider_drops_after_host_restart_matching_live_peer() {
    Box::pin(exercise_restart_drops_removed_runtime_provider()).await;
}

async fn exercise_restart_drops_removed_runtime_provider() {
    let make_spec = |prov: &str, label: &str, code: &str| ProviderViewSpec {
        id: prov.into(),
        label: label.into(),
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
    };

    let runtime_v1 = vec![
        make_spec("alpha", "Alpha", "a1"),
        make_spec("beta", "Beta", "b1"),
    ];
    let runtime_v2_alpha_removed = vec![make_spec("beta", "Beta", "b1")];

    struct SeededPeer {
        host: Arc<crate::TroveHost>,
        mount: Arc<weft_file_host::mount::MountHost>,
        namespace: Arc<Namespace>,
        config: crate::mount::Config,
        date_boundary_id: String,
        native_boundary_id: String,
    }

    async fn seed_peer(root_dir: &std::path::Path, runtime_v1: &[ProviderViewSpec]) -> SeededPeer {
        let host = crate::TroveHost::initialize(mount_tests::library(&root_dir.join("library")))
            .await
            .unwrap();
        let config = mount_tests::config(&host, root_dir.join("unused")).await;
        let owner = host.files().owner();
        let library = Library::local(owner.clone(), &config.workspace_id);
        library.catalog().initialize().await.unwrap();
        library.view_store().initialize().await.unwrap();

        for (prov, creator, title, filename) in [
            ("alpha", "Creator Alpha", "Alpha Work", "alpha.mp4"),
            ("beta", "Creator Beta", "Beta Work", "beta.mp4"),
        ] {
            let input = root_dir.join(filename);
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
                        title: filename.into(),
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
                    "external_id": { "namespace": prov, "value": format!("creator-{prov}") },
                    "title": creator,
                    "role": "creator"
                },
                "work": {
                    "external_id": { "namespace": prov, "value": format!("work-{prov}") },
                    "title": title
                },
                "media": {
                    "external_id": { "namespace": prov, "value": format!("media-{prov}") },
                    "name": filename,
                    "kind": "video"
                }
            });
            let facts = PublicationMetadata::parse(&serde_json::to_vec(&payload).unwrap()).unwrap();
            library
                .catalog()
                .project_metadata(
                    prov,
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
        }

        // Preset `trove:view` mounts carry ZERO provider rules in CRDT (`providers = []`).
        let views = library.view_store();
        let registry = presets::registry().unwrap();
        let date_def = presets::date_type();
        let native_def = presets::native();
        let date_view_id = views
            .create(
                id(),
                None,
                ViewSpec::for_mount(
                    "date-type",
                    date_def.clone(),
                    registry.compile(&date_def.query).unwrap(),
                    Vec::new(),
                    true,
                ),
                true,
            )
            .await
            .unwrap()
            .created_items[CREATED_VIEW]
            .clone();
        let native_view_id = views
            .create(
                id(),
                None,
                ViewSpec::for_mount(
                    "native",
                    native_def.clone(),
                    registry.compile(&native_def.query).unwrap(),
                    Vec::new(),
                    true,
                ),
                true,
            )
            .await
            .unwrap()
            .created_items[CREATED_VIEW]
            .clone();

        let date_plan_v1 = views
            .open_mount_with_runtime_providers(date_view_id.clone(), runtime_v1)
            .await
            .unwrap();
        let native_plan_v1 = views
            .open_mount_with_runtime_providers(native_view_id.clone(), runtime_v1)
            .await
            .unwrap();

        let namespace = Arc::new(Namespace::for_mount(owner.clone(), host.management(), None));
        let mut options = config.options();
        options.derived_namespace = Some(namespace.clone());
        let mount = host.files().initialize_mount(options).await.unwrap();
        let catalog = CatalogStore::open(&host.files().platform())
            .await
            .unwrap()
            .with_derived_namespace(Some(namespace.clone()));

        let date_boundary_id = id();
        let native_boundary_id = id();
        let date_req = DerivedMount {
            boundary_id: date_boundary_id.clone(),
            parent: OccurrenceId::ROOT,
            name: "date-type".into(),
            plan: mount_plan(&date_plan_v1, &date_plan_v1.root).unwrap(),
        };
        let native_req = DerivedMount {
            boundary_id: native_boundary_id.clone(),
            parent: OccurrenceId::ROOT,
            name: "native".into(),
            plan: mount_plan(&native_plan_v1, &native_plan_v1.root).unwrap(),
        };
        let _ = generation::install_generation(
            &catalog,
            mount.prepare_derived(date_req).await.unwrap(),
            None,
        )
        .await;
        let _ = generation::install_generation(
            &catalog,
            mount.prepare_derived(native_req).await.unwrap(),
            None,
        )
        .await;

        SeededPeer {
            host,
            mount,
            namespace,
            config,
            date_boundary_id,
            native_boundary_id,
        }
    }

    // Peer 1 (live): mounts with [alpha, beta], stays open, then reconciles when `alpha` is removed.
    let tmp_live = tempfile::tempdir().unwrap();
    let SeededPeer {
        host: live_host,
        mount: live_mount,
        namespace: live_ns,
        config: live_config,
        date_boundary_id: live_date_b,
        native_boundary_id: live_native_b,
    } = Box::pin(seed_peer(tmp_live.path(), &runtime_v1)).await;
    // Reconcile once with v1 while running (no-op), then remove `alpha` while running.
    assert_eq!(
        rule_switch::reconcile_mounted_rules_with_providers(
            &live_host.files(),
            &live_mount,
            &live_ns,
            &live_config.mount_id,
            &runtime_v1,
            &CancellationToken::new(),
        )
        .await
        .unwrap(),
        0
    );
    let live_switched = rule_switch::reconcile_mounted_rules_with_providers(
        &live_host.files(),
        &live_mount,
        &live_ns,
        &live_config.mount_id,
        &runtime_v2_alpha_removed,
        &CancellationToken::new(),
    )
    .await
    .unwrap();
    assert_eq!(live_switched, 2);

    let live_catalog = CatalogStore::open(&live_host.files().platform())
        .await
        .unwrap();
    let live_date_gen = live_catalog
        .current_derived_generation(&live_config.mount_id, &live_date_b)
        .await
        .unwrap()
        .unwrap();
    let live_native_gen = live_catalog
        .current_derived_generation(&live_config.mount_id, &live_native_b)
        .await
        .unwrap()
        .unwrap();

    // Peer 2 (restarted): mounts with [alpha, beta], FULLY STOPS TroveHost + MountHost,
    // then reopens with a brand-new TroveHost + Namespace (ZERO in-memory history!)
    // without plugin `alpha` (`runtime = [beta]`).
    let tmp_restarted = tempfile::tempdir().unwrap();
    let SeededPeer {
        host: host_before,
        mount: mount_before,
        namespace: _ns_before,
        config: restart_config,
        date_boundary_id: restart_date_b,
        native_boundary_id: restart_native_b,
    } = Box::pin(seed_peer(tmp_restarted.path(), &runtime_v1)).await;
    let crdt_before_restart = ItemReadVersion::from(
        &Library::local(host_before.files().owner(), &restart_config.workspace_id)
            .state()
            .await
            .unwrap(),
    );
    mount_before.close().await.unwrap();
    host_before.close().await.unwrap();

    // Fresh process / fresh TroveHost::open + fresh Namespace!
    let reopened =
        crate::TroveHost::open(mount_tests::library(&tmp_restarted.path().join("library")))
            .await
            .unwrap();
    let reopened_ns = Arc::new(Namespace::for_mount(
        reopened.files().owner(),
        reopened.management(),
        None,
    ));
    let mut reopened_opts = restart_config.options();
    reopened_opts.derived_namespace = Some(reopened_ns.clone());
    let reopened_mount = reopened.files().open_mount(reopened_opts).await.unwrap();

    let restarted_switched = rule_switch::reconcile_mounted_rules_with_providers(
        &reopened.files(),
        &reopened_mount,
        &reopened_ns,
        &restart_config.mount_id,
        &runtime_v2_alpha_removed,
        &CancellationToken::new(),
    )
    .await
    .unwrap();
    assert_eq!(
        restarted_switched, 2,
        "restarted host without plugin alpha must drop alpha on both date-type and native"
    );

    // Zero CRDT writes on restart + reconciliation.
    let crdt_after_restart = ItemReadVersion::from(
        &Library::local(reopened.files().owner(), &restart_config.workspace_id)
            .state()
            .await
            .unwrap(),
    );
    assert_eq!(crdt_before_restart, crdt_after_restart);

    let restarted_catalog = CatalogStore::open(&reopened.files().platform())
        .await
        .unwrap();
    let restarted_date_gen = restarted_catalog
        .current_derived_generation(&restart_config.mount_id, &restart_date_b)
        .await
        .unwrap()
        .unwrap();
    let restarted_native_gen = restarted_catalog
        .current_derived_generation(&restart_config.mount_id, &restart_native_b)
        .await
        .unwrap()
        .unwrap();

    // Verify `alpha` did NOT survive restart as an embedded rule!
    let restarted_date_plan = decode_plan(&restarted_date_gen.binding.plan).unwrap();
    let restarted_native_plan = decode_plan(&restarted_native_gen.binding.plan).unwrap();
    assert_eq!(
        restarted_date_plan
            .definition
            .providers
            .iter()
            .map(|p| p.id.as_str())
            .collect::<Vec<_>>(),
        vec!["beta"]
    );
    assert_eq!(
        restarted_native_plan
            .definition
            .providers
            .iter()
            .map(|p| p.id.as_str())
            .collect::<Vec<_>>(),
        vec!["beta"]
    );

    // Verify restarted host and live peer match on exact providers and compiled digests
    // (comparing `ViewPlan::generation.plan` which is workspace-ID-independent!).
    let live_date_plan = decode_plan(&live_date_gen.binding.plan).unwrap();
    let live_native_plan = decode_plan(&live_native_gen.binding.plan).unwrap();
    assert_eq!(
        restarted_date_plan.generation.plan,
        live_date_plan.generation.plan
    );
    assert_eq!(
        restarted_native_plan.generation.plan,
        live_native_plan.generation.plan
    );
    // And verify the mounted digest matches `ViewPlan::derived_plan_digest` byte-for-byte.
    assert_eq!(
        restarted_date_gen.binding.plan.digest,
        restarted_date_plan
            .derived_plan_digest(FORMAT, &restarted_date_plan.root)
            .unwrap()
    );
    assert_eq!(
        restarted_native_gen.binding.plan.digest,
        restarted_native_plan
            .derived_plan_digest(FORMAT, &restarted_native_plan.root)
            .unwrap()
    );

    // Confirm mounted `native` root no longer shows registered `"Alpha"` (now unregistered `"alpha"`).
    let info = reopened_mount
        .bootstrap(wire::BootstrapRequest {
            mount_id: restart_config.mount_id.clone(),
            process: weft_file_host::mount::extension_process_identity(std::process::id(), id())
                .unwrap(),
        })
        .await
        .unwrap();
    let native_chain = lookup_chain(&reopened_mount, &info.session, &info.root, &["native"]).await;
    let native_dirs =
        list_names(&reopened_mount, &info.session, native_chain.last().unwrap()).await;
    assert!(
        native_dirs.contains(&"Beta".to_owned()),
        "got {native_dirs:?}"
    );
    assert!(
        !native_dirs.contains(&"Alpha".to_owned()),
        "removed runtime provider Alpha must not survive host restart: {native_dirs:?}"
    );
    assert!(
        native_dirs.contains(&"alpha".to_owned()),
        "works for removed runtime provider should fall back to unregistered bucket: {native_dirs:?}"
    );
    reclaim_chain(&reopened_mount, &info.session, native_chain).await;
    reopened_mount.detach(info.session).await.unwrap();

    reopened_mount.close().await.unwrap();
    reopened.close().await.unwrap();
    live_mount.close().await.unwrap();
    live_host.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn preset_tree_upgrade_migrates_old_native_generation_with_branch_cow_and_orphan_cleanup() {
    Box::pin(exercise_preset_tree_upgrade_migration()).await;
}

async fn exercise_preset_tree_upgrade_migration() {
    let tmp = tempfile::tempdir().unwrap();
    let host = crate::TroveHost::initialize(mount_tests::library(&tmp.path().join("library")))
        .await
        .unwrap();
    let config = mount_tests::config(&host, tmp.path().join("unused")).await;
    let owner = host.files().owner();
    let library = Library::local(owner.clone(), &config.workspace_id);
    library.catalog().initialize().await.unwrap();
    library.view_store().initialize().await.unwrap();

    for (provider, creator, work, filename) in [
        ("alpha", "Creator Alpha", "Alpha Video", "alpha.mp4"),
        ("beta", "Creator Beta", "Beta Work", "beta.mp4"),
    ] {
        let input = tmp.path().join(filename);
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
                    title: filename.into(),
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
                "external_id": { "namespace": provider, "value": format!("creator-{provider}") },
                "title": creator,
                "role": "creator"
            },
            "work": {
                "external_id": { "namespace": provider, "value": format!("work-{provider}") },
                "title": work
            },
            "media": {
                "external_id": { "namespace": provider, "value": format!("media-{provider}") },
                "name": filename,
                "kind": "video"
            }
        });
        let facts = PublicationMetadata::parse(&serde_json::to_vec(&payload).unwrap()).unwrap();
        library
            .catalog()
            .project_metadata(
                provider,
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
    }

    let make_spec = |prov_id: &str, label: &str, layout: NativeViewLayout| ProviderViewSpec {
        id: prov_id.into(),
        label: label.into(),
        short_code: Some(prov_id[..2].into()),
        layout,
        creator_role: None,
        group_as_work_in_date_type: false,
        date_keep_videos_flat: false,
        date_source_label: None,
        date_creator_split_at: None,
    };
    let runtime_v1 = vec![
        make_spec("alpha", "Alpha", NativeViewLayout::CreatorMediaHybrid),
        make_spec("beta", "Beta", NativeViewLayout::CreatorWorks),
    ];
    let runtime_v2 = vec![
        make_spec("alpha", "Alpha", NativeViewLayout::CreatorMediaHybrid),
        make_spec("beta", "Beta", NativeViewLayout::CreatorWorks),
        make_spec("gamma", "Gamma", NativeViewLayout::FlatWorks),
    ];

    let views = library.view_store();
    let registry = presets::registry().unwrap();
    let native_def = presets::native();
    let native_view_id = views
        .create(
            id(),
            None,
            ViewSpec::for_mount(
                "native",
                native_def.clone(),
                registry.compile(&native_def.query).unwrap(),
                Vec::new(),
                true,
            ),
            true,
        )
        .await
        .unwrap()
        .created_items[CREATED_VIEW]
        .clone();
    let native_plan_v1 = views
        .open_mount_with_runtime_providers(native_view_id.clone(), &runtime_v1)
        .await
        .unwrap();

    // Simulate a persisted `native` plan compiled by an older binary where
    // `alpha`'s compiled `Branch` differed (e.g. pre-upgrade `CreatorMediaHybrid`
    // tree) while its `generation.plan` and `DerivedPlan.digest` carry the REAL
    // pre-upgrade legacy `"preset"` hashes (without `definition.tree`), with
    // UNCHANGED `runtime_v1` providers (`[alpha, beta]`).
    let mut legacy_plan = native_plan_v1.clone();
    if let trove_core::library::views::Operation::Branch { branches, .. } =
        &mut legacy_plan.definition.tree.operation
        && let Some(registered) = branches.iter_mut().find(|b| b.id == "registered")
        && let trove_core::library::views::Operation::Branch {
            branches: providers,
            ..
        } = &mut registered.next.operation
        && let Some(alpha_branch) = providers.iter_mut().find(|b| b.id == "alpha")
    {
        alpha_branch.label = "AlphaLegacyTree".into();
    }
    let legacy_def_bytes = serde_json::to_vec(&(
        "preset",
        MountPresetKind::Native,
        &legacy_plan.definition.identity,
        &legacy_plan.definition.query,
        &legacy_plan.definition.unit,
        &legacy_plan.definition.dates,
        &legacy_plan.definition.minimum_date,
        &legacy_plan.definition.order,
        &legacy_plan.matching,
    ))
    .unwrap();
    let legacy_components: Vec<(String, Vec<u8>)> = {
        let mut sorted = legacy_plan.definition.providers.clone();
        sorted.sort_by(|a, b| a.id.cmp(&b.id));
        sorted
            .iter()
            .map(|spec| {
                (
                    format!("provider:{}", spec.id),
                    serde_json::to_vec(spec).unwrap(),
                )
            })
            .collect()
    };
    let legacy_comp_refs: Vec<(&str, &[u8])> = legacy_components
        .iter()
        .map(|(id, bytes)| (id.as_str(), bytes.as_slice()))
        .collect();
    let renderer_ver = trove_core::library::views::renderer_version_tag();
    let legacy_root_key = encode(&legacy_plan.root, MAX_DERIVED_KEY_BYTES).unwrap();
    legacy_plan.generation.plan = compute_derived_plan_digest(
        1,
        &DerivedDirectory {
            key: b"trove:plan".to_vec(),
        },
        &legacy_def_bytes,
        &renderer_ver,
        &legacy_comp_refs,
    )
    .unwrap();
    let legacy_digest = compute_derived_plan_digest(
        FORMAT,
        &DerivedDirectory {
            key: legacy_root_key.clone(),
        },
        &legacy_def_bytes,
        &renderer_ver,
        &legacy_comp_refs,
    )
    .unwrap();
    let legacy_encoded_plan = DerivedPlan {
        format: FORMAT,
        bytes: encode(&legacy_plan, MAX_DERIVED_PLAN_BYTES).unwrap(),
        digest: legacy_digest,
        root: DerivedDirectory {
            key: legacy_root_key.clone(),
        },
    };
    let new_encoded_v1 = mount_plan(&native_plan_v1, &native_plan_v1.root).unwrap();
    assert_ne!(
        legacy_encoded_plan.digest, new_encoded_v1.digest,
        "built-in preset tree upgrade must produce a distinct DerivedPlan::digest even with unchanged providers"
    );
    assert!(
        decode_plan(&legacy_encoded_plan).is_err(),
        "pre-upgrade preset tree must fail strict decode_plan"
    );
    let (migrated_decoded, migrated_root, migrated_kind) =
        decode_stored_plan_for_migration(&legacy_encoded_plan).unwrap();
    assert_eq!(migrated_root, legacy_plan.root);
    assert_eq!(
        migrated_kind,
        MountPresetKind::Native
    );

    // Tampered digest must be rejected by migration fallback and live_directories.
    let mut tampered_legacy = legacy_encoded_plan.clone();
    tampered_legacy.digest = "a".repeat(64);
    assert!(decode_stored_plan_for_migration(&tampered_legacy).is_err());

    // `can_defer_startup_rule_switch` defers preset-tree/provider switches, but
    // refuses to defer when user overrides (e.g. `minimum_date`) changed.
    assert!(rule_switch::can_defer_startup_rule_switch(
        &legacy_encoded_plan,
        &native_plan_v1
    ));
    let mut override_changed_plan = native_plan_v1.clone();
    override_changed_plan.definition.identity.version += 1;
    assert!(!rule_switch::can_defer_startup_rule_switch(
        &legacy_encoded_plan,
        &override_changed_plan
    ));

    // Even with identical ProviderViewSpecs, branch diff detects `alpha` changed
    // and leaves untouched `beta` eligible for CoW reuse!
    let reuse_same_specs = rule_switch::native_rule_switch_reuse(
        &migrated_decoded,
        &native_plan_v1,
        &native_plan_v1.root,
        &legacy_encoded_plan.root.key,
    )
    .unwrap()
    .expect("branch tree upgrade must produce CoW reuse sets");
    let has_provider = |set: &BTreeSet<Vec<u8>>, name: &str| {
        set.iter()
            .any(|raw| std::str::from_utf8(raw).is_ok_and(|s| s.contains(name)))
    };
    assert!(has_provider(&reuse_same_specs.dirty_subtrees, "alpha"));
    assert!(!has_provider(&reuse_same_specs.dirty_subtrees, "beta"));

    // Install current v1 generation, then patch its persisted `plan` column in
    // SQLite to the legacy pre-upgrade plan AND seed an orphaned `preparing` row!
    let namespace = Arc::new(Namespace::for_mount(owner.clone(), host.management(), None));
    assert!(namespace.live_directories(&legacy_encoded_plan));
    assert!(!namespace.live_directories(&tampered_legacy));
    let mut options = config.options();
    options.derived_namespace = Some(namespace.clone());
    let mount = host.files().initialize_mount(options).await.unwrap();
    let catalog = CatalogStore::open(&host.files().platform())
        .await
        .unwrap()
        .with_derived_namespace(Some(namespace.clone()));
    let mount_id = &config.mount_id;
    let native_boundary_id = id();
    let initial_req = DerivedMount {
        boundary_id: native_boundary_id.clone(),
        parent: OccurrenceId::ROOT,
        name: "native".into(),
        plan: new_encoded_v1.clone(),
    };
    let _ = generation::install_generation(
        &catalog,
        mount.prepare_derived(initial_req).await.unwrap(),
        None,
    )
    .await;

    // Persist the pre-upgrade plan JSON onto the current row (exact on-disk state
    // after upgrading the binary without changing any runtime plugin manifests).
    let legacy_plan_json = serde_json::to_string(&legacy_encoded_plan).unwrap();
    {
        use weft_storage::sea_orm::{ConnectionTrait, Statement};
        let db = host.files().platform().connection().clone();
        db.execute_raw(Statement::from_sql_and_values(
            db.get_database_backend(),
            "UPDATE weft_mount_derived SET plan = ? WHERE mount_id = ? AND boundary_id = ? AND phase = 'current'",
            vec![
                legacy_plan_json.into(),
                mount_id.clone().into(),
                native_boundary_id.clone().into(),
            ],
        ))
        .await
        .unwrap();
    }

    // Seed an orphaned `preparing` row alongside the live `current` row.
    let orphan_req = DerivedMount {
        boundary_id: native_boundary_id.clone(),
        parent: OccurrenceId::ROOT,
        name: "native".into(),
        plan: new_encoded_v1.clone(),
    };
    let orphan = catalog
        .begin_derived_using(mount_id, &orphan_req, None)
        .await
        .unwrap();
    assert_eq!(orphan.phase, DerivedPhase::Preparing);

    // Reconcile with UNCHANGED `runtime_v1` providers!
    let crdt_before = ItemReadVersion::from(&library.state().await.unwrap());
    let mat_before = namespace.materialization_count();
    let switched = rule_switch::reconcile_mounted_rules_with_providers(
        &host.files(),
        &mount,
        &namespace,
        mount_id,
        &runtime_v1,
        &CancellationToken::new(),
    )
    .await
    .unwrap();
    let mat_after = namespace.materialization_count();
    assert_eq!(
        switched, 1,
        "legacy native preset must hot-switch cleanly even with unchanged runtime providers"
    );
    assert_eq!(
        crdt_before,
        ItemReadVersion::from(&library.state().await.unwrap()),
        "preset migration must perform zero CRDT writes"
    );
    // Root + Alpha + Alpha/Creator Alpha — untouched Beta MUST NOT rematerialize!
    let rematerialized = mat_after - mat_before;
    assert!(
        rematerialized <= 4,
        "expected CoW reuse of untouched Beta branch (<= 4 dir materializations), got {rematerialized}"
    );

    let rows = catalog.derived_generations(mount_id).await.unwrap();
    assert!(
        !rows.iter().any(|row| row.phase == DerivedPhase::Preparing),
        "orphaned preparing row must be reclaimed"
    );
    let upgraded = catalog
        .current_derived_generation(mount_id, &native_boundary_id)
        .await
        .unwrap()
        .unwrap();
    let upgraded_plan = decode_plan(&upgraded.binding.plan)
        .expect("upgraded native generation must pass strict decode_plan");
    assert_eq!(upgraded.binding.plan.digest, new_encoded_v1.digest);
    assert_eq!(
        upgraded_plan
            .definition
            .providers
            .iter()
            .map(|p| p.id.as_str())
            .collect::<Vec<_>>(),
        vec!["alpha", "beta"]
    );
    let _ = runtime_v2;

    mount.close().await.unwrap();
    host.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn app_level_edits_and_save_as_never_trigger_mount_rebuild_and_enforce_publish_gate() {
    let tmp = tempfile::tempdir().unwrap();
    let host = crate::TroveHost::initialize(mount_tests::library(&tmp.path().join("library")))
        .await
        .unwrap();
    let config = mount_tests::config(&host, tmp.path().join("unused")).await;
    let owner = host.files().owner();
    let library = Library::local(owner.clone(), &config.workspace_id);
    library.catalog().initialize().await.unwrap();
    let views = library.view_store();
    views.initialize().await.unwrap();

    let def = presets::date_type();
    let matching = presets::registry().unwrap().compile(&def.query).unwrap();
    let mount_id_item = views
        .create(
            id(),
            None,
            ViewSpec::for_mount(
                "Published Date Mount",
                def.clone(),
                matching.clone(),
                Vec::new(),
                true,
            ),
            true,
        )
        .await
        .unwrap()
        .created_items[CREATED_VIEW]
        .clone();
    let unpublished_id = views
        .create(
            id(),
            None,
            ViewSpec::for_mount(
                "Unpublished Mount",
                def.clone(),
                matching.clone(),
                Vec::new(),
                false,
            ),
            true,
        )
        .await
        .unwrap()
        .created_items[CREATED_VIEW]
        .clone();
    let disabled_id = views
        .create(
            id(),
            None,
            ViewSpec::for_mount("Disabled Mount", def, matching, Vec::new(), true),
            false,
        )
        .await
        .unwrap()
        .created_items[CREATED_VIEW]
        .clone();

    let published_rec = views.get(mount_id_item.clone()).await.unwrap();
    let unpublished_rec = views.get(unpublished_id).await.unwrap();
    let disabled_rec = views.get(disabled_id).await.unwrap();
    let save_as_rec = views
        .save_as(mount_id_item.clone(), "Display Copy".into(), None, true)
        .await
        .unwrap()
        .record;

    // §05 publication gate: ONLY enabled views with `mount.publish == true` are publishable.
    assert!(is_publishable_mount(&published_rec));
    assert!(publishable_mount(&published_rec).is_ok());
    assert!(!is_publishable_mount(&unpublished_rec));
    assert!(publishable_mount(&unpublished_rec).is_err());
    assert!(!is_publishable_mount(&disabled_rec));
    assert!(publishable_mount(&disabled_rec).is_err());
    assert!(!is_publishable_mount(&save_as_rec));
    assert!(publishable_mount(&save_as_rec).is_err());

    let initial_digest = published_rec.mount_plan_digest().unwrap().unwrap();
    let plan_v1 = views.open_mount(mount_id_item.clone()).await.unwrap();
    let namespace = Arc::new(Namespace::for_mount(owner.clone(), host.management(), None));
    let mut options = config.options();
    options.derived_namespace = Some(namespace.clone());
    let mount = host.files().initialize_mount(options).await.unwrap();
    let catalog = CatalogStore::open(&host.files().platform())
        .await
        .unwrap()
        .with_derived_namespace(Some(namespace.clone()));
    let boundary_id = id();
    let req = DerivedMount {
        boundary_id: boundary_id.clone(),
        parent: OccurrenceId::ROOT,
        name: "date-type".into(),
        plan: mount_plan(&plan_v1, &plan_v1.root).unwrap(),
    };
    let _ = generation::install_generation(
        &catalog,
        mount.prepare_derived(req).await.unwrap(),
        None,
    )
    .await;

    // Edit app-level `name`, `presentation` (layout/columns/inspector), `actions`, and
    // app `query` (including a random seed) on the published `trove:view`.
    let mut edited = published_rec.clone();
    edited.spec.name = "Renamed App Presentation".into();
    edited.spec.presentation.layout = ViewLayout::Gallery;
    edited.spec.presentation.fields = vec![ViewFieldDisplay::new(
        "dir.name",
        trove_core::library::views::FieldFormat::Text,
    )];
    edited.spec.presentation.inspector = vec!["dir.path".into()];
    edited.spec.actions.clear();
    edited
        .spec
        .query
        .orders
        .push(ScopedOrder::random(Vec::<String>::new(), "seed-never-rebuilds-mount"));
    views.replace(id(), None, edited.clone()).await.unwrap();

    let reloaded = views.get(mount_id_item).await.unwrap();
    assert_eq!(reloaded.mount_plan_digest().unwrap().unwrap(), initial_digest);

    // Rule reconciliation must see ZERO mount change (`Ok(None)` / `0` switches).
    let current = catalog
        .current_derived_generation(&config.mount_id, &boundary_id)
        .await
        .unwrap()
        .unwrap();
    assert!(
        rule_switch::plan_rule_switch(&host.files(), &current, &[])
            .await
            .unwrap()
            .is_none(),
        "app-level presentation/name/query/random-seed edits must NEVER trigger a mount rebuild"
    );
    let switched = rule_switch::reconcile_mounted_rules_with_providers(
        &host.files(),
        &mount,
        &namespace,
        &config.mount_id,
        &[],
        &CancellationToken::new(),
    )
    .await
    .unwrap();
    assert_eq!(switched, 0);

    mount.close().await.unwrap();
    host.close().await.unwrap();
}
