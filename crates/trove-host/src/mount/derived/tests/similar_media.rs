use super::*;
use crate::mount::tests as mount_tests;
use std::os::unix::fs::MetadataExt;
use trove_core::library::{
    ItemFilter, ItemRelationDirection,
    catalog::{
        ARTIFACT_FILE_RELATION, Assertion, ExternalId, FILE_TYPE, Record,
        SIMILARITY_CANONICALIZE_NAMESPACE, SIMILARITY_CANONICALIZE_TYPE,
        SIMILARITY_CLUSTER_NAMESPACE, SIMILARITY_CLUSTER_TYPE, SIMILARITY_IGNORE_NAMESPACE,
        SIMILARITY_IGNORE_TYPE, SIMILARITY_MEMBER_RELATION, WORK_TYPE, assertion_mutation,
        facts::{
            MEDIA_ANALYSIS_VERSION, MEDIA_ANALYZED_HASH, MEDIA_BITRATE_BPS, MEDIA_CLARITY_FLAGS,
            MEDIA_CLARITY_GRADE, MEDIA_CLARITY_SCORE, MEDIA_CODEC, MEDIA_EFFECTIVE_RESOLUTION,
            MEDIA_FP_ALGO, MEDIA_FP_DIGEST, MEDIA_FPS_MILLI, MEDIA_PDQ_HEX, MEDIA_VPDQ_SUMMARY,
            SIM_ALGO_VERSION, SIM_CANONICALIZE_CREATED_AT_MS, SIM_CANONICALIZE_ID,
            SIM_CANONICALIZE_KEEP_FILE, SIM_CANONICALIZE_RECEIPT, SIM_CANONICALIZE_UNDONE,
            SIM_CLARITY_GRADE, SIM_CLARITY_SCORE, SIM_CLUSTER_KEY, SIM_CLUSTER_NUM,
            SIM_EFFECTIVE_RESOLUTION, SIM_IGNORE_SIGNATURE, SIM_IGNORED_AT_MS, SIM_MATCH_NOTE,
            SIM_MEDIA_KIND, SIM_MEMBER_COUNT, SIM_OVERLAP_MS, SIM_RANK, SIM_RECLAIMABLE_BYTES,
            SIM_SAVINGS_2GB_PLUS, SIM_SAVINGS_500MB_2GB, SIM_SAVINGS_BAND, SIM_SAVINGS_UNDER_50MB,
            SIM_SIMILARITY_BPS, SIM_SORT_ORDINAL, SIM_TIER, SIM_TIER_CLIP_OVERLAP, SIM_TIER_EXACT,
            sim_ignore_signature, sim_savings_band,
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
use weft_mount_catalog::{CatalogStore, DerivedNamespace, DerivedReuse, Entry, EntryKind};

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
        plan: mount_plan(plan, &plan.root).unwrap(),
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

#[allow(clippy::too_many_arguments)]
async fn create_pair_cluster_with_savings(
    library: &Library,
    tier: &str,
    cluster_key: &str,
    file_a: &str,
    file_b: &str,
    base_ordinal: i64,
    reclaimable_bytes: u64,
    match_note: Option<&str>,
) -> String {
    let cluster_num =
        trove_core::library::views::parse_cluster_key_num(cluster_key).unwrap() as i64;
    let savings_band = sim_savings_band(reclaimable_bytes);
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
                    (SIM_CLUSTER_NUM.into(), cluster_num.into()),
                    (SIM_MEMBER_COUNT.into(), 2.into()),
                    (
                        SIM_RECLAIMABLE_BYTES.into(),
                        (reclaimable_bytes as i64).into(),
                    ),
                    (SIM_SAVINGS_BAND.into(), savings_band.into()),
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

pub(super) async fn create_pair_cluster(
    library: &Library,
    tier: &str,
    cluster_key: &str,
    file_a: &str,
    file_b: &str,
    base_ordinal: i64,
    match_note: Option<&str>,
) -> String {
    create_pair_cluster_with_savings(
        library,
        tier,
        cluster_key,
        file_a,
        file_b,
        base_ordinal,
        2048,
        match_note,
    )
    .await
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

    // 1b. Writing `trove:similarity_ignore` and `trove:similarity_canonicalize_receipt` items
    //     also yields Unchanged across ALL 6 views!
    let ignore_sig = sim_ignore_signature(SIM_TIER_EXACT, [&bytes_a.hash, &bytes_b.hash]);
    library
        .apply(
            new_id(),
            None,
            vec![
                record_mutation(
                    "ignore".into(),
                    Record {
                        type_id: SIMILARITY_IGNORE_TYPE.into(),
                        title: format!("ignore:{ignore_sig}"),
                        external_id: Some(ExternalId {
                            namespace: SIMILARITY_IGNORE_NAMESPACE.into(),
                            value: ignore_sig.clone(),
                        }),
                        properties: [
                            (SIM_IGNORE_SIGNATURE.into(), ignore_sig.into()),
                            (SIM_IGNORED_AT_MS.into(), 1_780_000_000_000i64.into()),
                        ]
                        .into(),
                    },
                )
                .unwrap(),
                record_mutation(
                    "receipt".into(),
                    Record {
                        type_id: SIMILARITY_CANONICALIZE_TYPE.into(),
                        title: "canon-iso-1".into(),
                        external_id: Some(ExternalId {
                            namespace: SIMILARITY_CANONICALIZE_NAMESPACE.into(),
                            value: "canon-iso-1".into(),
                        }),
                        properties: [
                            (SIM_CANONICALIZE_ID.into(), "canon-iso-1".into()),
                            (SIM_CANONICALIZE_KEEP_FILE.into(), file_a.clone().into()),
                            (SIM_CANONICALIZE_UNDONE.into(), false.into()),
                            (
                                SIM_CANONICALIZE_CREATED_AT_MS.into(),
                                1_780_000_000_001i64.into(),
                            ),
                            (
                                SIM_CANONICALIZE_RECEIPT.into(),
                                serde_json::json!({"dropped": []}),
                            ),
                        ]
                        .into(),
                    },
                )
                .unwrap(),
            ],
        )
        .await
        .unwrap();
    let v1b = input_version(&library, &library.state().await.unwrap());
    for (label, binding) in &mut existing_bindings {
        let refresh = ns.plan_refresh(binding, &v1b).await.unwrap();
        let DerivedRefresh::Unchanged(plan) = refresh else {
            panic!("{label} must hit Unchanged on ignore/receipt write, got {refresh:?}");
        };
        binding.plan = plan;
        binding.input = v1b.clone();
    }
    let sim_refresh = ns.plan_refresh(&sim_binding, &v1b).await.unwrap();
    let DerivedRefresh::Unchanged(plan) = sim_refresh else {
        panic!("similar-media must hit Unchanged on ignore/receipt write, got {sim_refresh:?}");
    };
    sim_binding.plan = plan;
    sim_binding.input = v1b;

    let assert_band_dirty = |dirty_directories: &std::collections::BTreeSet<Vec<u8>>,
                             dirty_subtrees: &std::collections::BTreeSet<Vec<u8>>,
                             tier: &str,
                             band: &str| {
        assert_eq!(dirty_subtrees.len(), 1);
        let subtree_key: DirectoryKey =
            decode(dirty_subtrees.iter().next().unwrap(), MAX_DERIVED_KEY_BYTES).unwrap();
        assert_eq!(
            subtree_key.node,
            format!("similar_media:{tier}:{band}:members")
        );
        assert_eq!(subtree_key.groups.len(), 2);
        assert_eq!(
            subtree_key.groups[0].value,
            GroupValue::Branch { id: tier.into() }
        );
        assert_eq!(
            subtree_key.groups[1].value,
            GroupValue::Branch { id: band.into() }
        );
        assert_eq!(dirty_directories.len(), 3);
        let decoded_dirs: Vec<DirectoryKey> = dirty_directories
            .iter()
            .map(|raw| decode(raw, MAX_DERIVED_KEY_BYTES).unwrap())
            .collect();
        assert!(decoded_dirs.iter().any(|k| k.node == "similar_media:tiers"));
        assert!(decoded_dirs.iter().any(|k| {
            k.node == format!("similar_media:{tier}:bands")
                && k.groups.len() == 1
                && k.groups[0].value == GroupValue::Branch { id: tier.into() }
        }));
        assert!(decoded_dirs.contains(&subtree_key));
    };

    // 2. Writing a `01-exact` cluster + member edges yields Unchanged for all 5 existing views,
    //    and Partial(dirty_directories=[root, 01-exact, 01-exact/05-under-50MB],
    //    dirty_subtrees=[01-exact/05-under-50MB]) for `similar-media`!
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
        dirty_directories,
        dirty_subtrees,
        ..
    } = sim_refresh
    else {
        panic!("similar-media must hit band-scoped Partial, got {sim_refresh:?}");
    };
    assert_band_dirty(
        &dirty_directories,
        &dirty_subtrees,
        SIM_TIER_EXACT,
        SIM_SAVINGS_UNDER_50MB,
    );
    sim_binding.plan = plan;
    sim_binding.input = v2;

    // 3. Writing a `03-clip-overlap` cluster dirties ONLY `03-clip-overlap/05-under-50MB`
    //    and leaves all 5 existing views Unchanged!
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
        dirty_directories,
        dirty_subtrees,
        ..
    } = sim_refresh
    else {
        panic!("similar-media must hit Partial on 03-clip-overlap write, got {sim_refresh:?}");
    };
    assert_band_dirty(
        &dirty_directories,
        &dirty_subtrees,
        SIM_TIER_CLIP_OVERLAP,
        SIM_SAVINGS_UNDER_50MB,
    );
    sim_binding.plan = plan;
    sim_binding.input = v3;

    // 4. Deleting the `03-clip-overlap` cluster still leaves all 5 existing views Unchanged
    //    and dirties ONLY `03-clip-overlap/05-under-50MB` for `similar-media`!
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
    let DerivedRefresh::Partial {
        dirty_directories,
        dirty_subtrees,
        ..
    } = sim_refresh
    else {
        panic!("similar-media must hit Partial on cluster delete, got {sim_refresh:?}");
    };
    assert_band_dirty(
        &dirty_directories,
        &dirty_subtrees,
        SIM_TIER_CLIP_OVERLAP,
        SIM_SAVINGS_UNDER_50MB,
    );

    drop(library);
    drop(ns);
    owner.close().await.unwrap();
}

async fn lookup_catalog_path(
    store: &CatalogStore,
    mount_id: &str,
    root: &Entry,
    path: &str,
) -> Entry {
    let mut current = root.clone();
    for component in path.split('/') {
        current = store
            .lookup(mount_id, current.occurrence_id, component)
            .await
            .unwrap();
    }
    current
}

async fn run_partial_similar_media(
    store: &CatalogStore,
    ns: &Namespace,
    mount_id: &str,
    request: &DerivedMount,
    space: &trove_core::library::ItemSpaceKey,
    old: Entry,
    expected_band: &str,
) -> Entry {
    let previous = store
        .derived_generations(mount_id)
        .await
        .unwrap()
        .into_iter()
        .find(|row| {
            row.boundary_id == request.boundary_id
                && row.phase == weft_mount_catalog::DerivedPhase::Current
        })
        .unwrap()
        .binding;
    let snapshot = ns.pin(&request.plan, space).await.unwrap().unwrap();
    let DerivedRefresh::Partial {
        plan: next_plan,
        dirty_directories,
        dirty_subtrees,
        root_append,
    } = snapshot
        .reader
        .plan_refresh(&previous, &snapshot.input)
        .await
        .unwrap()
    else {
        panic!("expected band-scoped Partial refresh for {expected_band}");
    };
    assert!(root_append.is_none());
    assert_eq!(dirty_subtrees.len(), 1);
    assert_eq!(dirty_directories.len(), 3);
    let dirty_key: DirectoryKey =
        decode(dirty_subtrees.iter().next().unwrap(), MAX_DERIVED_KEY_BYTES).unwrap();
    assert_eq!(
        dirty_key.groups[1].value,
        GroupValue::Branch {
            id: expected_band.into(),
        }
    );
    let candidate = Box::pin(store.begin_derived_using(mount_id, request, Some(&snapshot)))
        .await
        .unwrap();
    let next_ref = Box::pin(store.complete_derived_using(
        mount_id,
        &candidate.binding,
        &next_plan,
        Some(DerivedReuse {
            previous: &previous,
            dirty_directories: &dirty_directories,
            dirty_subtrees: &dirty_subtrees,
            root_append: None,
        }),
        Some(&snapshot),
    ))
    .await
    .unwrap();
    Box::pin(generation::install_generation(
        store,
        next_ref,
        Some(old.stamp()),
    ))
    .await
}

async fn run_tier_fallback_similar_media(
    store: &CatalogStore,
    ns: &Namespace,
    mount_id: &str,
    request: &DerivedMount,
    space: &trove_core::library::ItemSpaceKey,
    old: Entry,
    expected_tier: &str,
) -> Entry {
    let prev = store
        .derived_generations(mount_id)
        .await
        .unwrap()
        .into_iter()
        .find(|row| {
            row.boundary_id == request.boundary_id
                && row.phase == weft_mount_catalog::DerivedPhase::Current
        })
        .unwrap()
        .binding;
    let snap = ns.pin(&request.plan, space).await.unwrap().unwrap();
    let DerivedRefresh::Partial {
        plan: move_plan,
        dirty_directories: move_dirs,
        dirty_subtrees: move_subs,
        ..
    } = snap.reader.plan_refresh(&prev, &snap.input).await.unwrap()
    else {
        panic!("expected tier-level Partial refresh for {expected_tier}");
    };
    assert_eq!(move_subs.len(), 1);
    assert_eq!(move_dirs.len(), 2); // boundary root + affected tier
    let move_tier_key: DirectoryKey =
        decode(move_subs.iter().next().unwrap(), MAX_DERIVED_KEY_BYTES).unwrap();
    assert_eq!(
        move_tier_key.node,
        format!("similar_media:{expected_tier}:bands")
    );
    let candidate = Box::pin(store.begin_derived_using(mount_id, request, Some(&snap)))
        .await
        .unwrap();
    let next_ref = Box::pin(store.complete_derived_using(
        mount_id,
        &candidate.binding,
        &move_plan,
        Some(DerivedReuse {
            previous: &prev,
            dirty_directories: &move_dirs,
            dirty_subtrees: &move_subs,
            root_append: None,
        }),
        Some(&snap),
    ))
    .await
    .unwrap();
    Box::pin(generation::install_generation(
        store,
        next_ref,
        Some(old.stamp()),
    ))
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn similar_media_bucket_cow_refresh_shares_untouched_sibling_buckets_and_tiers() {
    Box::pin(exercise_similar_media_bucket_cow_refresh()).await;
}

async fn exercise_similar_media_bucket_cow_refresh() {
    let tmp = tempfile::tempdir().unwrap();
    let host = Box::pin(crate::TroveHost::initialize(mount_tests::library(
        &tmp.path().join("library"),
    )))
    .await
    .unwrap();
    let config = mount_tests::config(&host, tmp.path().join("unused")).await;
    let owner = host.files().owner();
    let library = Library::local(owner.clone(), &config.workspace_id);
    library.catalog().initialize().await.unwrap();

    let mk_file = |seed: &[u8]| ItemFile {
        hash: blake3::hash(seed).to_hex().to_string(),
        size: 2048,
        media_type: "video/mp4".into(),
    };
    let f1 = seed_projected_video(&library, &mk_file(b"f1"), "f1", "First A", "f1.mp4").await;
    let f2 = seed_projected_video(&library, &mk_file(b"f2"), "f2", "First B", "f2.mp4").await;
    let f3 = seed_projected_video(&library, &mk_file(b"f3"), "f3", "Boundary A", "f3.mp4").await;
    let f4 = seed_projected_video(&library, &mk_file(b"f4"), "f4", "Boundary B", "f4.mp4").await;
    let f5 = seed_projected_video(&library, &mk_file(b"f5"), "f5", "Second A", "f5.mp4").await;
    let f6 = seed_projected_video(&library, &mk_file(b"f6"), "f6", "Second B", "f6.mp4").await;
    let f7 = seed_projected_video(&library, &mk_file(b"f7"), "f7", "Added A", "f7.mp4").await;
    let f8 = seed_projected_video(&library, &mk_file(b"f8"), "f8", "Added B", "f8.mp4").await;

    const MIB: u64 = 1024 * 1024;
    const GIB: u64 = 1024 * MIB;

    // Seed two savings bands inside `01-exact` (`01-2GB+` + `02-500MB-2GB`) and one sibling tier.
    create_pair_cluster_with_savings(
        &library,
        SIM_TIER_EXACT,
        "G00001",
        &f1,
        &f2,
        1_000,
        3 * GIB,
        None,
    )
    .await;
    create_pair_cluster_with_savings(
        &library,
        SIM_TIER_EXACT,
        "G00100",
        &f3,
        &f4,
        100_000,
        2 * GIB + 512 * MIB,
        None,
    )
    .await;
    let band2_cluster = create_pair_cluster_with_savings(
        &library,
        SIM_TIER_EXACT,
        "G00101",
        &f5,
        &f6,
        101_000,
        800 * MIB,
        None,
    )
    .await;
    create_pair_cluster_with_savings(
        &library,
        SIM_TIER_CLIP_OVERLAP,
        "G00001",
        &f1,
        &f2,
        1_000,
        2048,
        Some("CLIP"),
    )
    .await;

    let views = library.view_store();
    views.initialize().await.unwrap();
    let (def, matching) = presets::similar_media_program().unwrap();
    let view_item = views
        .create(
            "similar-media".into(),
            None,
            ViewSpec::for_mount("similar-media", def, matching, Vec::new(), true),
            true,
        )
        .await
        .unwrap()
        .created_items[CREATED_VIEW]
        .clone();
    let plan = views.open_mount(view_item).await.unwrap();

    let ns = Arc::new(Namespace::for_mount(owner.clone(), host.management(), None));
    let mut options = config.options();
    options.derived_namespace = Some(ns.clone());
    let mount = host.files().initialize_mount(options).await.unwrap();
    let store = CatalogStore::open(&host.files().platform())
        .await
        .unwrap()
        .with_derived_namespace(Some(ns.clone()));

    let mount_id = &config.mount_id;
    let request = DerivedMount {
        boundary_id: new_id(),
        parent: OccurrenceId::ROOT,
        name: "similar-media".into(),
        plan: mount_plan(&plan, &plan.root).unwrap(),
    };
    let initial_ref = Box::pin(mount.prepare_derived(request.clone()))
        .await
        .unwrap();
    let mut root = Box::pin(generation::install_generation(&store, initial_ref, None)).await;

    // Snapshot CoW control identities before mutating `01-exact/01-2GB+`.
    let b2_before = lookup_catalog_path(&store, mount_id, &root, "01-exact/02-500MB-2GB").await;
    let b2_child_before = store
        .page(mount_id, b2_before.occurrence_id, "", 16)
        .await
        .unwrap()
        .entries[0]
        .clone();
    let clip_tier_before =
        lookup_catalog_path(&store, mount_id, &root, SIM_TIER_CLIP_OVERLAP).await;
    let clip_band_before =
        lookup_catalog_path(&store, mount_id, &root, "03-clip-overlap/05-under-50MB").await;
    let clip_child_before = store
        .page(mount_id, clip_band_before.occurrence_id, "", 16)
        .await
        .unwrap()
        .entries[0]
        .clone();

    let space = library.space();

    // 1. Add cluster `G00050` in `01-exact/01-2GB+` -> must dirty ONLY `01-exact/01-2GB+`
    //    and re-list `01-exact`, CoW-sharing `01-exact/02-500MB-2GB` AND `03-clip-overlap`!
    let added_cluster = create_pair_cluster_with_savings(
        &library,
        SIM_TIER_EXACT,
        "G00050",
        &f7,
        &f8,
        50_000,
        2 * GIB + 100 * MIB,
        None,
    )
    .await;
    root = Box::pin(run_partial_similar_media(
        &store,
        &ns,
        mount_id,
        &request,
        &space,
        root,
        SIM_SAVINGS_2GB_PLUS,
    ))
    .await;

    // Verify `01-exact/01-2GB+` now has G00001, G00050, G00100 in exact order.
    let b1_after = lookup_catalog_path(&store, mount_id, &root, "01-exact/01-2GB+").await;
    let b1_entries = store
        .page(mount_id, b1_after.occurrence_id, "", 32)
        .await
        .unwrap()
        .entries;
    let b1_names: Vec<&str> = b1_entries.iter().map(|e| e.name.as_str()).collect();
    assert_eq!(
        b1_names,
        vec![
            "G00001 #01 [S 2160p Q96 2KB] First A.mp4",
            "G00001 #02 [A 1080p Q81 2KB] First B.mp4",
            "G00050 #01 [S 2160p Q96 2KB] Added A.mp4",
            "G00050 #02 [A 1080p Q81 2KB] Added B.mp4",
            "G00100 #01 [S 2160p Q96 2KB] Boundary A.mp4",
            "G00100 #02 [A 1080p Q81 2KB] Boundary B.mp4",
        ]
    );

    // `01-exact` was re-listed, while untouched sibling band `01-exact/02-500MB-2GB`'s
    // entire child slab was CoW-shared in O(1), preserving `file_id` on the band and
    // BOTH `file_id` & `native_incarnation` on every entry inside it!
    let b2_after = lookup_catalog_path(&store, mount_id, &root, "01-exact/02-500MB-2GB").await;
    let b2_child_after = store
        .page(mount_id, b2_after.occurrence_id, "", 16)
        .await
        .unwrap()
        .entries[0]
        .clone();
    assert_eq!(b2_after.file_id, b2_before.file_id);
    assert_eq!(b2_child_after.file_id, b2_child_before.file_id);
    assert_eq!(
        b2_child_after.native_incarnation,
        b2_child_before.native_incarnation
    );

    // Sibling tier `03-clip-overlap` was CoW-shared in O(1) as a whole subtree, preserving
    // `file_id` on `03-clip-overlap` and its band directory (with generation-scoped
    // `native_incarnation` on the shared band directory) and BOTH `file_id` & `native_incarnation`
    // on its child files!
    let clip_tier_after = lookup_catalog_path(&store, mount_id, &root, SIM_TIER_CLIP_OVERLAP).await;
    let clip_band_after =
        lookup_catalog_path(&store, mount_id, &root, "03-clip-overlap/05-under-50MB").await;
    let clip_child_after = store
        .page(mount_id, clip_band_after.occurrence_id, "", 16)
        .await
        .unwrap()
        .entries[0]
        .clone();
    assert_eq!(clip_tier_after.file_id, clip_tier_before.file_id);
    assert_eq!(clip_band_after.file_id, clip_band_before.file_id);
    assert!(weft_mount_catalog::shared_occurrence_ordinal(clip_band_after.occurrence_id).is_some());
    assert_eq!(
        clip_band_after.native_incarnation,
        clip_band_after.occurrence_id.0
    );
    assert_ne!(
        clip_band_after.native_incarnation,
        clip_band_before.native_incarnation
    );
    assert_eq!(clip_child_after.file_id, clip_child_before.file_id);
    assert_eq!(
        clip_child_after.native_incarnation,
        clip_child_before.native_incarnation
    );

    // 2. Deleting the only cluster (`G00101`) in `01-exact/02-500MB-2GB` removes the empty
    //    band from `01-exact` while CoW-sharing `01-exact/01-2GB+`!
    let b1_child_before_del = b1_entries[0].clone();
    library
        .apply(
            new_id(),
            None,
            vec![ItemMutation::Delete {
                item: ItemRef::Id(band2_cluster),
            }],
        )
        .await
        .unwrap();
    root = Box::pin(run_partial_similar_media(
        &store,
        &ns,
        mount_id,
        &request,
        &space,
        root,
        SIM_SAVINGS_500MB_2GB,
    ))
    .await;

    let exact_dir_after_del = lookup_catalog_path(&store, mount_id, &root, SIM_TIER_EXACT).await;
    let exact_bands_after_del = store
        .page(mount_id, exact_dir_after_del.occurrence_id, "", 16)
        .await
        .unwrap()
        .entries;
    assert_eq!(exact_bands_after_del.len(), 1);
    assert_eq!(exact_bands_after_del[0].name, SIM_SAVINGS_2GB_PLUS);
    assert_eq!(exact_bands_after_del[0].file_id, b1_after.file_id);
    let b1_child_after_del = store
        .page(mount_id, exact_bands_after_del[0].occurrence_id, "", 16)
        .await
        .unwrap()
        .entries[0]
        .clone();
    assert_eq!(b1_child_after_del.file_id, b1_child_before_del.file_id);
    assert_eq!(
        b1_child_after_del.native_incarnation,
        b1_child_before_del.native_incarnation
    );

    // 3. Regression: moving `added_cluster` (`01-2GB+` -> `02-500MB-2GB`) AND editing its
    //    member edge in ONE commit while `G00001` keeps `01-2GB+` alive MUST dirty the whole
    //    `01-exact` tier (evicting stale `G00050` from `01-2GB+`) while STILL CoW-sharing
    //    `03-clip-overlap`!
    let moved_edges = library
        .query(
            trove_core::library::ItemQuery {
                scope: trove_core::library::ItemQueryScope::Children {
                    parent: added_cluster.clone(),
                    relation: SIMILARITY_MEMBER_RELATION.into(),
                },
                predicate: Default::default(),
                order: Vec::new(),
            },
            String::new(),
            16,
        )
        .await
        .unwrap();
    let moved_edge_id = moved_edges.entries[0].edge.as_ref().unwrap().id.clone();
    library
        .apply(
            new_id(),
            None,
            vec![
                ItemMutation::EditProperties {
                    item: ItemRef::Id(added_cluster),
                    mutations: vec![
                        ItemPropertyMutation::MapSet {
                            path: Vec::new(),
                            key: SIM_RECLAIMABLE_BYTES.into(),
                            value: ItemPropertyValue::Atomic((700 * MIB as i64).into()),
                        },
                        ItemPropertyMutation::MapSet {
                            path: Vec::new(),
                            key: SIM_SAVINGS_BAND.into(),
                            value: ItemPropertyValue::Atomic(SIM_SAVINGS_500MB_2GB.into()),
                        },
                    ],
                },
                ItemMutation::EditEdgeProperties {
                    edge_id: moved_edge_id,
                    mutations: vec![ItemPropertyMutation::MapSet {
                        path: Vec::new(),
                        key: SIM_CLARITY_SCORE.into(),
                        value: ItemPropertyValue::Atomic(9700.into()),
                    }],
                },
            ],
        )
        .await
        .unwrap();
    root = Box::pin(run_tier_fallback_similar_media(
        &store,
        &ns,
        mount_id,
        &request,
        &space,
        root,
        SIM_TIER_EXACT,
    ))
    .await;

    let b1_after_move = lookup_catalog_path(&store, mount_id, &root, "01-exact/01-2GB+").await;
    let b1_after_move_names: Vec<String> = store
        .page(mount_id, b1_after_move.occurrence_id, "", 32)
        .await
        .unwrap()
        .entries
        .into_iter()
        .map(|e| e.name)
        .collect();
    assert_eq!(
        b1_after_move_names,
        vec![
            "G00001 #01 [S 2160p Q96 2KB] First A.mp4",
            "G00001 #02 [A 1080p Q81 2KB] First B.mp4",
            "G00100 #01 [S 2160p Q96 2KB] Boundary A.mp4",
            "G00100 #02 [A 1080p Q81 2KB] Boundary B.mp4",
        ]
    );
    let b2_after_move = lookup_catalog_path(&store, mount_id, &root, "01-exact/02-500MB-2GB").await;
    let b2_after_move_names: Vec<String> = store
        .page(mount_id, b2_after_move.occurrence_id, "", 32)
        .await
        .unwrap()
        .entries
        .into_iter()
        .map(|e| e.name)
        .collect();
    assert_eq!(b2_after_move_names.len(), 2);
    assert!(
        b2_after_move_names
            .iter()
            .any(|n| n.contains("Added A.mp4"))
            && b2_after_move_names
                .iter()
                .any(|n| n.contains("Added B.mp4")),
        "moved cluster members must land in 02-500MB-2GB: {b2_after_move_names:?}"
    );
    let clip_child_after_move = store
        .page(
            mount_id,
            lookup_catalog_path(&store, mount_id, &root, "03-clip-overlap/05-under-50MB")
                .await
                .occurrence_id,
            "",
            16,
        )
        .await
        .unwrap()
        .entries[0]
        .clone();
    assert_eq!(clip_child_after_move.file_id, clip_child_before.file_id);
    assert_eq!(
        clip_child_after_move.native_incarnation,
        clip_child_before.native_incarnation
    );

    mount.close().await.unwrap();
    host.close().await.unwrap();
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

    let views = library.view_store();
    views.initialize().await.unwrap();
    let (def, matching) = presets::similar_media_program().unwrap();
    let view_item = views
        .create(
            "similar-media".into(),
            None,
            ViewSpec::for_mount("similar-media", def, matching, Vec::new(), true),
            true,
        )
        .await
        .unwrap()
        .created_items[CREATED_VIEW]
        .clone();
    let plan = views.open_mount(view_item.clone()).await.unwrap();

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
                plan: mount_plan(&plan, &plan.root).unwrap(),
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
    let band_dir = store
        .lookup(mount_id, exact_dir.occurrence_id, SIM_SAVINGS_UNDER_50MB)
        .await
        .unwrap();
    let page = store
        .page(mount_id, band_dir.occurrence_id, "", 32)
        .await
        .unwrap();
    assert_eq!(page.entries.len(), 2);
    let first = &page.entries[0];
    let second = &page.entries[1];
    assert_eq!(first.name, "G00001 #01 [S 2160p Q96 33B] Same Video.mp4");
    assert_eq!(second.name, "G00001 #02 [A 1080p Q81 33B] Same Video.mp4");
    assert_eq!(first.kind, EntryKind::File);
    assert_eq!(second.kind, EntryKind::File);
    // Byte-identical duplicates MUST get distinct file_id / inode / occurrence_id via MemberFile!
    assert_ne!(first.file_id, second.file_id);
    assert_ne!(first.occurrence_id, second.occurrence_id);
    assert_ne!(first.native_incarnation, second.native_incarnation);

    // Trigger managed soft-delete (`unlink(2)`) on `#02` from `similar-media/01-exact/05-under-50MB/`.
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
    let band_directory_key = DirectoryKey {
        library: library.space(),
        view: SIMILAR_MEDIA_VIEW.into(),
        node: format!("similar_media:{SIM_TIER_EXACT}:{SIM_SAVINGS_UNDER_50MB}:members"),
        groups: vec![
            GroupBinding {
                node: "similar_media:tiers".into(),
                value: GroupValue::Branch {
                    id: SIM_TIER_EXACT.into(),
                },
            },
            GroupBinding {
                node: format!("similar_media:{SIM_TIER_EXACT}:bands"),
                value: GroupValue::Branch {
                    id: SIM_SAVINGS_UNDER_50MB.into(),
                },
            },
        ],
    };

    assert_eq!(deleted.entries.len(), 1);
    let record = &deleted.entries[0];
    let origin = record.origin.as_option().unwrap();
    assert_eq!(origin.name, second.name);
    assert_eq!(origin.view_version, presets::SIMILAR_MEDIA_VIEW_VERSION);
    assert_eq!(
        serde_json::from_slice::<DirectoryKey>(&origin.parent_json).unwrap(),
        band_directory_key
    );
    assert_eq!(record.member.as_option().unwrap().file_id, file_2);
    let receipt = record.deletion.as_option().unwrap();
    assert_eq!(receipt.command_id, operation);
    assert_eq!(cas_stat(), original_cas);

    // Verify `plan_refresh` returns band-scoped Partial for `01-exact/05-under-50MB`,
    // and refreshed view hides `#02`.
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
    let DerivedRefresh::Partial {
        dirty_directories,
        dirty_subtrees,
        ..
    } = refresh
    else {
        panic!("expected band-scoped Partial refresh after soft-delete, got {refresh:?}");
    };
    assert_eq!(dirty_subtrees.len(), 1);
    assert_eq!(dirty_directories.len(), 3);
    assert_eq!(
        decode::<DirectoryKey>(dirty_subtrees.iter().next().unwrap(), MAX_DERIVED_KEY_BYTES)
            .unwrap(),
        band_directory_key
    );
    let view_store = library.view_store();
    let refreshed_plan = view_store.open_mount(view_item.clone()).await.unwrap();
    let exact_after_delete = view_store
        .page_mount(
            view_item.clone(),
            ViewPageRequest {
                view: refreshed_plan.definition.identity.clone(),
                directory: band_directory_key.clone(),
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
    let after_recluster_plan = view_store.open_mount(view_item.clone()).await.unwrap();
    let exact_while_deleted = view_store
        .page_mount(
            view_item.clone(),
            ViewPageRequest {
                view: after_recluster_plan.definition.identity.clone(),
                directory: band_directory_key.clone(),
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

    // Restore member and confirm `#02` reappears once in `similar-media/01-exact/05-under-50MB` with no duplicates!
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
    let restored_plan = view_store.open_mount(view_item.clone()).await.unwrap();
    let exact_after_restore = view_store
        .page_mount(
            view_item,
            ViewPageRequest {
                view: restored_plan.definition.identity.clone(),
                directory: band_directory_key,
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
