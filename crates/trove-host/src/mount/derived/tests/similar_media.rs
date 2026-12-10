use super::*;
use crate::mount::tests as mount_tests;
use std::os::unix::fs::MetadataExt;
use trove_core::library::{
    ItemFilter, ItemRelationDirection,
    catalog::{
        ARTIFACT_FILE_RELATION, Assertion, ExternalId, FILE_TYPE, Record,
        SIMILARITY_CLUSTER_NAMESPACE, SIMILARITY_CLUSTER_TYPE, SIMILARITY_MEMBER_RELATION,
        WORK_TYPE, assertion_mutation,
        facts::{
            MEDIA_ANALYSIS_VERSION, MEDIA_ANALYZED_HASH, MEDIA_BITRATE_BPS, MEDIA_CLARITY_FLAGS,
            MEDIA_CLARITY_GRADE, MEDIA_CLARITY_SCORE, MEDIA_CODEC, MEDIA_EFFECTIVE_RESOLUTION,
            MEDIA_FP_ALGO, MEDIA_FP_DIGEST, MEDIA_FPS_MILLI, MEDIA_PDQ_HEX, MEDIA_VPDQ_SUMMARY,
            SIM_ALGO_VERSION, SIM_CLARITY_GRADE, SIM_CLARITY_SCORE, SIM_CLUSTER_KEY,
            SIM_EFFECTIVE_RESOLUTION, SIM_MATCH_NOTE, SIM_MEDIA_KIND, SIM_MEMBER_COUNT,
            SIM_OVERLAP_MS, SIM_RANK, SIM_SIMILARITY_BPS, SIM_SORT_ORDINAL, SIM_TIER,
            SIM_TIER_CLIP_OVERLAP, SIM_TIER_EXACT,
        },
        projection::{PublicationMetadata, PublishedFile},
        record_mutation,
    },
};
use trove_management::{
    api::{RecentlyDeletedPage, RestoreMemberRequest},
    recently_deleted::TrashScope,
};
use weft_core::items::{ItemPropertyMutation, ItemPropertyValue};
use weft_mount_bridge::{self as wire, MountService};
use weft_mount_catalog::{CatalogStore, DerivedNamespace, EntryKind};

fn new_id() -> String {
    uuid::Uuid::now_v7().to_string()
}

fn input_version(
    library: &Library,
    state: &trove_core::library::ItemSpaceState,
) -> DerivedInputVersion {
    DerivedInputVersion {
        space: library.space(),
        version: weft_storage::items::ItemReadVersion::from(state),
    }
}

fn binding_for(plan: &ViewPlan, input: DerivedInputVersion) -> DerivedBinding {
    DerivedBinding {
        generation_id: new_id(),
        input,
        plan: saved_plan(plan, &plan.root).unwrap(),
    }
}

async fn seed_projected_video(
    library: &Library,
    bytes: &ItemFile,
    key_suffix: &str,
    title: &str,
    original_name: &str,
) -> String {
    let created = library
        .apply(
            new_id(),
            None,
            vec![ItemMutation::Create {
                temp_id: "file".into(),
                kind: ItemContentKind::File,
                types: vec![FILE_TYPE.into()],
                title: original_name.into(),
                properties: Default::default(),
                file: Some(bytes.clone()),
            }],
        )
        .await
        .unwrap();
    let file_id = created.created_items["file"].clone();
    let payload = serde_json::json!({
        "author": {"external_id": {"namespace": "fixture", "value": "creator-1"}},
        "work": {"external_id": {"namespace": "fixture", "value": format!("work-{key_suffix}")}, "title": title},
        "media": {"external_id": {"namespace": "fixture", "value": format!("media-{key_suffix}")}, "name": original_name, "kind": "video"}
    });
    let facts = PublicationMetadata::parse(&serde_json::to_vec(&payload).unwrap()).unwrap();
    library
        .catalog()
        .project_metadata(
            "fixture",
            PublishedFile {
                item_id: &file_id,
                file: Some(bytes),
                first_published_at_ms: Some(1_780_358_400_000),
                ..Default::default()
            },
            &facts,
        )
        .await
        .unwrap();
    file_id
}

async fn create_pair_cluster(
    library: &Library,
    tier: &str,
    cluster_key: &str,
    file_a: &str,
    file_b: &str,
    base_ordinal: i64,
    match_note: Option<&str>,
) -> String {
    let mut mutations = vec![
        record_mutation(
            "cluster".into(),
            Record {
                type_id: SIMILARITY_CLUSTER_TYPE.into(),
                title: cluster_key.into(),
                external_id: Some(ExternalId {
                    namespace: SIMILARITY_CLUSTER_NAMESPACE.into(),
                    value: format!("{tier}:{cluster_key}"),
                }),
                properties: [
                    (SIM_TIER.into(), tier.into()),
                    (SIM_MEDIA_KIND.into(), "video".into()),
                    (SIM_CLUSTER_KEY.into(), cluster_key.into()),
                    (SIM_MEMBER_COUNT.into(), 2.into()),
                    (SIM_ALGO_VERSION.into(), 1.into()),
                ]
                .into(),
            },
        )
        .unwrap(),
    ];
    for (idx, (file_id, rank, score, grade, eff_res)) in [
        (file_a, 1i64, 9600i64, "S", 2160i64),
        (file_b, 2i64, 8100i64, "A", 1080i64),
    ]
    .into_iter()
    .enumerate()
    {
        let mut props = trove_core::library::ItemProperties::new();
        props.insert(SIM_CLUSTER_KEY.into(), cluster_key.into());
        props.insert(SIM_RANK.into(), rank.into());
        props.insert(SIM_SORT_ORDINAL.into(), (base_ordinal + rank).into());
        props.insert(SIM_CLARITY_SCORE.into(), score.into());
        props.insert(SIM_CLARITY_GRADE.into(), grade.into());
        props.insert(SIM_EFFECTIVE_RESOLUTION.into(), eff_res.into());
        props.insert(SIM_SIMILARITY_BPS.into(), 10_000.into());
        props.insert(SIM_MEDIA_KIND.into(), "video".into());
        if let Some(note) = match_note {
            props.insert(SIM_OVERLAP_MS.into(), 12_000.into());
            props.insert(SIM_MATCH_NOTE.into(), note.into());
        }
        mutations.push(
            assertion_mutation(
                format!("m-{idx}"),
                SIMILARITY_MEMBER_RELATION.into(),
                ItemRef::Temp("cluster".into()),
                ItemRef::Id(file_id.to_owned()),
                Assertion {
                    source: "trove:media-similarity".into(),
                    confirmed: true,
                    role: None,
                    properties: props,
                },
            )
            .unwrap(),
        );
    }
    library
        .apply(new_id(), None, mutations)
        .await
        .unwrap()
        .created_items["cluster"]
        .clone()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cross_view_footprint_isolation_for_media_fingerprints_and_similarity_clusters() {
    let dir = tempfile::tempdir().unwrap();
    let db = format!("sqlite:{}", dir.path().join("iso.db").display());
    let owner = Owner::open(&db).await.unwrap();
    let library = Library::new(Client::direct(owner.clone()), "iso-ws");
    library.catalog().initialize().await.unwrap();

    let bytes_a = ItemFile {
        hash: blake3::hash(b"video-a").to_hex().to_string(),
        size: 1024,
        media_type: "video/mp4".into(),
    };
    let bytes_b = ItemFile {
        hash: blake3::hash(b"video-b").to_hex().to_string(),
        size: 1024,
        media_type: "video/mp4".into(),
    };
    let file_a = seed_projected_video(&library, &bytes_a, "a", "Video A", "a.mp4").await;
    let file_b = seed_projected_video(&library, &bytes_b, "b", "Video B", "b.mp4").await;

    let ns = Namespace::new(owner.clone());
    let views = library.views().unwrap();
    let date_plan = views.open(&presets::date_type().identity).await.unwrap();
    let native_plan = views.open(&presets::native().identity).await.unwrap();
    let sim_plan = views
        .open(&presets::similar_media().identity)
        .await
        .unwrap();

    let rated_def = presets::rated();
    let rated_plan = Views::new(
        &library,
        QueryRegistry::new(vec![presets::rated_query()]).unwrap(),
        vec![rated_def.clone()],
    )
    .unwrap()
    .open(&rated_def.identity)
    .await
    .unwrap();

    let single_view =
        |view_id: &str, query_id: &str, predicate: ItemPredicate, unit: ResultUnit, tree: Node| {
            let qref = QueryRef {
                id: query_id.into(),
                version: 1,
            };
            let registry = QueryRegistry::new(vec![QuerySpec {
                identity: qref.clone(),
                scope: ItemQueryScope::All,
                predicate: predicate.into(),
                result_unit: unit,
            }])
            .unwrap();
            let def = ViewDefinition {
                identity: ViewRef {
                    id: view_id.into(),
                    version: 1,
                },
                query: qref,
                unit: DateUnitSelector::Identity,
                dates: DatePolicy {
                    fields: vec![presets::field(
                        trove_core::library::catalog::facts::TimeField::Published,
                        DateSourceSelector::Unit,
                    )],
                    reduce: DateSourceReduce::Earliest,
                    group_tz: DateTimeZone::Fixed { seconds: 0 },
                },
                minimum_date: None,
                order: Vec::new(),
                providers: Vec::new(),
                tree,
            };
            (registry, def)
        };

    let (imported_reg, imported_def) = single_view(
        "trove:imported_file",
        "trove:imported_file:works",
        ItemFilter {
            types: vec![WORK_TYPE.into()],
            properties: Vec::new(),
        }
        .into(),
        ResultUnit::Work,
        Node {
            id: "imported-file:locations".into(),
            operation: Operation::LocationTree {
                tree: presets::location_tree_spec(),
                name: NameTemplate {
                    tokens: vec![NameToken::OriginalName],
                    separator: " ".into(),
                },
            },
        },
    );
    let imported_plan = Views::new(&library, imported_reg, vec![imported_def.clone()])
        .unwrap()
        .open(&imported_def.identity)
        .await
        .unwrap();

    let (objects_reg, objects_def) = single_view(
        "trove:objects",
        "trove:objects:files",
        ItemPredicate::Or {
            predicates: vec![
                ItemFilter {
                    types: vec![FILE_TYPE.into()],
                    properties: Vec::new(),
                }
                .into(),
                ItemPredicate::Exists {
                    relation: ARTIFACT_FILE_RELATION.into(),
                    direction: ItemRelationDirection::Incoming,
                    edge_predicate: Default::default(),
                    target_predicate: Box::new(ItemPredicate::default()),
                },
            ],
        },
        ResultUnit::Artifact,
        Node {
            id: "objects:files".into(),
            operation: Operation::Members {
                name: NameTemplate {
                    tokens: vec![NameToken::FileHash],
                    separator: " ".into(),
                },
                open: MemberOpen::File,
            },
        },
    );
    let objects_plan = Views::new(&library, objects_reg, vec![objects_def.clone()])
        .unwrap()
        .open(&objects_def.identity)
        .await
        .unwrap();

    let v0 = input_version(&library, &library.state().await.unwrap());
    let mut existing_bindings = vec![
        ("date-type", binding_for(&date_plan, v0.clone())),
        ("native", binding_for(&native_plan, v0.clone())),
        ("rated", binding_for(&rated_plan, v0.clone())),
        ("imported-file", binding_for(&imported_plan, v0.clone())),
        ("_objects", binding_for(&objects_plan, v0.clone())),
    ];
    let mut sim_binding = binding_for(&sim_plan, v0);

    // 1. Writing all `trove:media:*` properties onto `trove:file` yields Unchanged across ALL 6 views!
    library
        .apply(
            new_id(),
            None,
            vec![ItemMutation::EditProperties {
                item: ItemRef::Id(file_a.clone()),
                mutations: vec![
                    ItemPropertyMutation::MapSet {
                        path: Vec::new(),
                        key: MEDIA_ANALYZED_HASH.into(),
                        value: ItemPropertyValue::Atomic(bytes_a.hash.clone().into()),
                    },
                    ItemPropertyMutation::MapSet {
                        path: Vec::new(),
                        key: MEDIA_ANALYSIS_VERSION.into(),
                        value: ItemPropertyValue::Atomic(1.into()),
                    },
                    ItemPropertyMutation::MapSet {
                        path: Vec::new(),
                        key: MEDIA_FP_ALGO.into(),
                        value: ItemPropertyValue::Atomic("vpdq".into()),
                    },
                    ItemPropertyMutation::MapSet {
                        path: Vec::new(),
                        key: MEDIA_FP_DIGEST.into(),
                        value: ItemPropertyValue::Atomic("digest-a".into()),
                    },
                    ItemPropertyMutation::MapSet {
                        path: Vec::new(),
                        key: MEDIA_PDQ_HEX.into(),
                        value: ItemPropertyValue::Atomic("11".repeat(32).into()),
                    },
                    ItemPropertyMutation::MapSet {
                        path: Vec::new(),
                        key: MEDIA_VPDQ_SUMMARY.into(),
                        value: ItemPropertyValue::Atomic(serde_json::json!({"frames": 32})),
                    },
                    ItemPropertyMutation::MapSet {
                        path: Vec::new(),
                        key: MEDIA_CLARITY_SCORE.into(),
                        value: ItemPropertyValue::Atomic(9600.into()),
                    },
                    ItemPropertyMutation::MapSet {
                        path: Vec::new(),
                        key: MEDIA_CLARITY_GRADE.into(),
                        value: ItemPropertyValue::Atomic("S".into()),
                    },
                    ItemPropertyMutation::MapSet {
                        path: Vec::new(),
                        key: MEDIA_CLARITY_FLAGS.into(),
                        value: ItemPropertyValue::Atomic(0.into()),
                    },
                    ItemPropertyMutation::MapSet {
                        path: Vec::new(),
                        key: MEDIA_EFFECTIVE_RESOLUTION.into(),
                        value: ItemPropertyValue::Atomic(2160.into()),
                    },
                    ItemPropertyMutation::MapSet {
                        path: Vec::new(),
                        key: MEDIA_CODEC.into(),
                        value: ItemPropertyValue::Atomic("hevc".into()),
                    },
                    ItemPropertyMutation::MapSet {
                        path: Vec::new(),
                        key: MEDIA_BITRATE_BPS.into(),
                        value: ItemPropertyValue::Atomic(8_000_000.into()),
                    },
                    ItemPropertyMutation::MapSet {
                        path: Vec::new(),
                        key: MEDIA_FPS_MILLI.into(),
                        value: ItemPropertyValue::Atomic(60_000.into()),
                    },
                ],
            }],
        )
        .await
        .unwrap();
    let v1 = input_version(&library, &library.state().await.unwrap());
    for (label, binding) in &mut existing_bindings {
        let refresh = ns.plan_refresh(binding, &v1).await.unwrap();
        let DerivedRefresh::Unchanged(plan) = refresh else {
            panic!("{label} must hit Unchanged on trove:media:* write, got {refresh:?}");
        };
        binding.plan = plan;
        binding.input = v1.clone();
    }
    let sim_refresh = ns.plan_refresh(&sim_binding, &v1).await.unwrap();
    let DerivedRefresh::Unchanged(plan) = sim_refresh else {
        panic!("similar-media must hit Unchanged on trove:media:* write, got {sim_refresh:?}");
    };
    sim_binding.plan = plan;
    sim_binding.input = v1;

    // 2. Writing a `01-exact` cluster + member edges yields Unchanged for all 5 existing views,
    //    and Partial(dirty_subtrees=[01-exact]) for `similar-media`!
    create_pair_cluster(
        &library,
        SIM_TIER_EXACT,
        "G00001",
        &file_a,
        &file_b,
        10_000,
        None,
    )
    .await;
    let v2 = input_version(&library, &library.state().await.unwrap());
    for (label, binding) in &mut existing_bindings {
        let refresh = ns.plan_refresh(binding, &v2).await.unwrap();
        let DerivedRefresh::Unchanged(plan) = refresh else {
            panic!("{label} must hit Unchanged on similarity cluster write, got {refresh:?}");
        };
        binding.plan = plan;
        binding.input = v2.clone();
    }
    let sim_refresh = ns.plan_refresh(&sim_binding, &v2).await.unwrap();
    let DerivedRefresh::Partial {
        plan,
        dirty_subtrees,
        ..
    } = sim_refresh
    else {
        panic!("similar-media must hit tier-scoped Partial, got {sim_refresh:?}");
    };
    assert_eq!(dirty_subtrees.len(), 1);
    let dirty_key: DirectoryKey =
        decode(dirty_subtrees.iter().next().unwrap(), MAX_DERIVED_KEY_BYTES).unwrap();
    assert_eq!(
        dirty_key.groups.last().map(|g| &g.value),
        Some(&GroupValue::Branch {
            id: SIM_TIER_EXACT.into(),
        })
    );
    sim_binding.plan = plan;
    sim_binding.input = v2;

    // 3. Writing a `03-clip-overlap` cluster dirties ONLY `03-clip-overlap` and leaves all 5 existing views Unchanged!
    let clip_cluster = create_pair_cluster(
        &library,
        SIM_TIER_CLIP_OVERLAP,
        "G00002",
        &file_a,
        &file_b,
        20_000,
        Some("CLIP"),
    )
    .await;
    let v3 = input_version(&library, &library.state().await.unwrap());
    for (label, binding) in &mut existing_bindings {
        let refresh = ns.plan_refresh(binding, &v3).await.unwrap();
        let DerivedRefresh::Unchanged(plan) = refresh else {
            panic!("{label} must hit Unchanged on clip-overlap cluster write, got {refresh:?}");
        };
        binding.plan = plan;
        binding.input = v3.clone();
    }
    let sim_refresh = ns.plan_refresh(&sim_binding, &v3).await.unwrap();
    let DerivedRefresh::Partial {
        plan,
        dirty_subtrees,
        ..
    } = sim_refresh
    else {
        panic!("similar-media must hit Partial on 03-clip-overlap write, got {sim_refresh:?}");
    };
    assert_eq!(dirty_subtrees.len(), 1);
    let dirty_key: DirectoryKey =
        decode(dirty_subtrees.iter().next().unwrap(), MAX_DERIVED_KEY_BYTES).unwrap();
    assert_eq!(
        dirty_key.groups.last().map(|g| &g.value),
        Some(&GroupValue::Branch {
            id: SIM_TIER_CLIP_OVERLAP.into(),
        })
    );
    sim_binding.plan = plan;
    sim_binding.input = v3;

    // 4. Deleting the `03-clip-overlap` cluster still leaves all 5 existing views Unchanged
    //    and dirties ONLY `03-clip-overlap` for `similar-media`!
    library
        .apply(
            new_id(),
            None,
            vec![ItemMutation::Delete {
                item: ItemRef::Id(clip_cluster),
            }],
        )
        .await
        .unwrap();
    let v4 = input_version(&library, &library.state().await.unwrap());
    for (label, binding) in &mut existing_bindings {
        let refresh = ns.plan_refresh(binding, &v4).await.unwrap();
        assert!(
            matches!(refresh, DerivedRefresh::Unchanged(_)),
            "{label} must hit Unchanged on cluster delete, got {refresh:?}"
        );
    }
    let sim_refresh = ns.plan_refresh(&sim_binding, &v4).await.unwrap();
    let DerivedRefresh::Partial { dirty_subtrees, .. } = sim_refresh else {
        panic!("similar-media must hit Partial on cluster delete, got {sim_refresh:?}");
    };
    assert_eq!(dirty_subtrees.len(), 1);
    let dirty_key: DirectoryKey =
        decode(dirty_subtrees.iter().next().unwrap(), MAX_DERIVED_KEY_BYTES).unwrap();
    assert_eq!(
        dirty_key.groups.last().map(|g| &g.value),
        Some(&GroupValue::Branch {
            id: SIM_TIER_CLIP_OVERLAP.into(),
        })
    );

    drop(library);
    drop(ns);
    owner.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn similar_media_managed_soft_delete_handles_identical_duplicates_and_restores_cleanly() {
    let tmp = tempfile::tempdir().unwrap();
    let host = crate::TroveHost::initialize(mount_tests::library(&tmp.path().join("library")))
        .await
        .unwrap();
    let config = mount_tests::config(&host, tmp.path().join("unused")).await;
    let owner = host.files().owner();
    let library = Library::local(owner.clone(), &config.workspace_id);
    library.catalog().initialize().await.unwrap();

    // Import ONE physical video file and create TWO byte-identical duplicate `trove:file` items
    // sharing the same CAS hash.
    let input = tmp.path().join("dup.mp4");
    std::fs::write(&input, b"identical-duplicate-video-payload").unwrap();
    let manifest = owner.files().unwrap().import_file(&input).await.unwrap();
    let cas_path = owner
        .files()
        .unwrap()
        .ready_path(&manifest.hash)
        .await
        .unwrap();
    let cas_stat = || {
        let meta = std::fs::metadata(&cas_path).unwrap();
        (meta.dev(), meta.ino(), meta.nlink())
    };
    let original_cas = cas_stat();
    let bytes = ItemFile {
        hash: manifest.hash,
        size: manifest.size,
        media_type: "video/mp4".into(),
    };

    let file_1 = seed_projected_video(&library, &bytes, "dup-1", "Same Video", "dup1.mp4").await;
    let file_2 = seed_projected_video(&library, &bytes, "dup-2", "Same Video", "dup2.mp4").await;
    let first_cluster = create_pair_cluster(
        &library,
        SIM_TIER_EXACT,
        "G00001",
        &file_1,
        &file_2,
        10_000,
        None,
    )
    .await;

    let saved = library.saved_views();
    saved.initialize().await.unwrap();
    let (def, matching) = presets::similar_media_program().unwrap();
    let view_item = saved
        .create("similar-media".into(), None, def, matching, true)
        .await
        .unwrap()
        .created_items["view"]
        .clone();
    let plan = saved.open(view_item.clone()).await.unwrap();

    let ns = Arc::new(Namespace::for_mount(owner.clone(), host.management(), None));
    let mut options = config.options();
    options.derived_namespace = Some(ns.clone());
    let mount = host.files().initialize_mount(options).await.unwrap();
    let store = CatalogStore::open(&host.files().platform())
        .await
        .unwrap()
        .with_derived_namespace(Some(ns.clone()));

    let boundary_id = new_id();
    let root = generation::install_generation(
        &store,
        mount
            .prepare_derived(DerivedMount {
                boundary_id: boundary_id.clone(),
                parent: OccurrenceId::ROOT,
                name: "similar-media".into(),
                plan: saved_plan(&plan, &plan.root).unwrap(),
            })
            .await
            .unwrap(),
        None,
    )
    .await;

    let mount_id = &config.mount_id;
    let exact_dir = store
        .lookup(mount_id, root.occurrence_id, SIM_TIER_EXACT)
        .await
        .unwrap();
    let page = store
        .page(mount_id, exact_dir.occurrence_id, "", 32)
        .await
        .unwrap();
    assert_eq!(page.entries.len(), 2);
    let first = &page.entries[0];
    let second = &page.entries[1];
    assert_eq!(first.name, "G00001 #01 [S 2160p Q96] Same Video.mp4");
    assert_eq!(second.name, "G00001 #02 [A 1080p Q81] Same Video.mp4");
    assert_eq!(first.kind, EntryKind::File);
    assert_eq!(second.kind, EntryKind::File);
    // Byte-identical duplicates MUST get distinct file_id / inode / occurrence_id via MemberFile!
    assert_ne!(first.file_id, second.file_id);
    assert_ne!(first.occurrence_id, second.occurrence_id);
    assert_ne!(first.native_incarnation, second.native_incarnation);

    // Trigger managed soft-delete (`unlink(2)`) on `#02` from `similar-media/01-exact/`.
    let info = mount
        .bootstrap(wire::BootstrapRequest {
            mount_id: mount_id.clone(),
            process: weft_file_host::mount::extension_process_identity(
                std::process::id(),
                new_id(),
            )
            .unwrap(),
        })
        .await
        .unwrap();
    let session = info.session.clone();
    let operation = new_id();
    let reply = mount
        .remove(wire::RemoveRequest {
            session: session.clone(),
            operation_id: operation.clone(),
            expected: wire::EntryStamp {
                occurrence_id: second.occurrence_id.0,
                revision: second.revision,
            },
        })
        .await
        .unwrap();
    assert_eq!(reply.item.entry.occurrence_id, second.occurrence_id.0);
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

    // Verify member landed in `recently-deleted` with `similar-media` origin and exact name.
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
    assert_eq!(record.origin.as_option().unwrap().name, second.name);
    assert_eq!(record.member.as_option().unwrap().file_id, file_2);
    let receipt = record.deletion.as_option().unwrap();
    assert_eq!(receipt.command_id, operation);
    assert_eq!(cas_stat(), original_cas);

    // Verify `plan_refresh` returns tier-scoped Partial for `01-exact`, and refreshed view hides `#02`.
    let after_delete_state = input_version(&library, &library.state().await.unwrap());
    let current_gen = store
        .derived_generations(mount_id)
        .await
        .unwrap()
        .into_iter()
        .find(|row| row.boundary_id == boundary_id)
        .unwrap();
    let refresh = ns
        .plan_refresh(&current_gen.binding, &after_delete_state)
        .await
        .unwrap();
    assert!(
        matches!(refresh, DerivedRefresh::Partial { ref dirty_subtrees, .. } if dirty_subtrees.len() == 1),
        "expected tier-scoped Partial refresh after soft-delete, got {refresh:?}"
    );
    let refreshed_plan = saved.open(view_item.clone()).await.unwrap();
    let exact_after_delete = saved
        .page(
            view_item.clone(),
            ViewPageRequest {
                view: refreshed_plan.definition.identity.clone(),
                directory: DirectoryKey {
                    library: library.space(),
                    view: SIMILAR_MEDIA_VIEW.into(),
                    node: format!("similar_media:{SIM_TIER_EXACT}"),
                    groups: vec![GroupBinding {
                        node: "similar_media:tiers".into(),
                        value: GroupValue::Branch {
                            id: SIM_TIER_EXACT.into(),
                        },
                    }],
                },
                generation: Some(refreshed_plan.generation),
                after: String::new(),
                limit: 16,
            },
        )
        .await
        .unwrap();
    assert_eq!(exact_after_delete.entries.len(), 1);
    assert_eq!(exact_after_delete.entries[0].name, first.name);

    // Simulating a concurrent NAS similarity-analysis run while `file_2` is in Recently
    // Deleted: replace the cluster with a brand-new live cluster/edge pointing to `file_2`
    // (and delete the old cluster). `file_2` MUST NOT resurrect in `similar-media` while
    // in Recently Deleted, and restoring it afterwards MUST yield a single entry with no
    // duplicates (never resurrecting the retired old edge).
    library
        .apply(
            new_id(),
            None,
            vec![ItemMutation::Delete {
                item: ItemRef::Id(first_cluster),
            }],
        )
        .await
        .unwrap();
    create_pair_cluster(
        &library,
        SIM_TIER_EXACT,
        "G00001",
        &file_1,
        &file_2,
        10_000,
        None,
    )
    .await;
    let after_recluster_plan = saved.open(view_item.clone()).await.unwrap();
    let exact_while_deleted = saved
        .page(
            view_item.clone(),
            ViewPageRequest {
                view: after_recluster_plan.definition.identity.clone(),
                directory: DirectoryKey {
                    library: library.space(),
                    view: SIMILAR_MEDIA_VIEW.into(),
                    node: format!("similar_media:{SIM_TIER_EXACT}"),
                    groups: vec![GroupBinding {
                        node: "similar_media:tiers".into(),
                        value: GroupValue::Branch {
                            id: SIM_TIER_EXACT.into(),
                        },
                    }],
                },
                generation: Some(after_recluster_plan.generation),
                after: String::new(),
                limit: 16,
            },
        )
        .await
        .unwrap();
    assert_eq!(
        exact_while_deleted.entries.len(),
        1,
        "brand-new live similarity edge MUST NOT resurrect a soft-deleted file"
    );
    assert_eq!(exact_while_deleted.entries[0].name, first.name);

    // Restore member and confirm `#02` reappears once in `similar-media/01-exact` with no duplicates!
    management
        .restore_member(
            &scope,
            RestoreMemberRequest {
                key: receipt.key.clone(),
                command_id: new_id(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let restored_plan = saved.open(view_item.clone()).await.unwrap();
    let exact_after_restore = saved
        .page(
            view_item,
            ViewPageRequest {
                view: restored_plan.definition.identity.clone(),
                directory: DirectoryKey {
                    library: library.space(),
                    view: SIMILAR_MEDIA_VIEW.into(),
                    node: format!("similar_media:{SIM_TIER_EXACT}"),
                    groups: vec![GroupBinding {
                        node: "similar_media:tiers".into(),
                        value: GroupValue::Branch {
                            id: SIM_TIER_EXACT.into(),
                        },
                    }],
                },
                generation: Some(restored_plan.generation),
                after: String::new(),
                limit: 16,
            },
        )
        .await
        .unwrap();
    assert_eq!(exact_after_restore.entries.len(), 2);
    assert_eq!(exact_after_restore.entries[0].name, first.name);
    assert_eq!(exact_after_restore.entries[1].name, second.name);

    mount.detach(session).await.unwrap();
    mount.close().await.unwrap();
    host.close().await.unwrap();
}
