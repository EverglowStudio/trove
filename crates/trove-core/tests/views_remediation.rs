#![cfg(not(target_arch = "wasm32"))]

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use trove_core::library::{
    ItemContentKind, ItemEdgePredicate, ItemFile, ItemFilter, ItemMutation, ItemOrderTarget,
    ItemPredicate, ItemProperties, ItemQueryScope, ItemRef, ItemRelationDirection, Library,
    catalog::{
        ARTIFACT_FILE_RELATION, ARTIFACT_TYPE, AUTHOR_TYPE, AUTHORED_RELATION, COLLECTION_TYPE,
        FILE_TYPE, IN_COLLECTION_RELATION, LOCATED_AT_RELATION, ROLE_PROPERTY,
        SOURCE_LOCATION_TYPE, TAG_TYPE, WORK_ARTIFACT_RELATION, WORK_TYPE,
        facts::{
            EXT_PROPERTY, MEDIA_KIND, MEDIA_MIME, MEDIA_ROLE, SOURCE_PROVIDER, SOURCE_REL_PATH,
            SUMMARY_PROPERTY, TimeField,
        },
    },
    views::{
        CREATED_VIEW, DateGroupKey, DatePolicy, DateSourceReduce, DateSourceSelector,
        DateTimeZone, DateUnitSelector, DirectoryKey, EntryIdentity, GroupValue, MaterializeBudget,
        MemberOpen, MinimumDate, MountPresetKind, NativeRefreshPlan, NativeViewLayout, Node,
        ObjectsChangeCandidates, ObjectsRefreshPlan, Operation, ProviderViewSpec, QueryRef,
        QueryRegistry, QuerySpec, ResultUnit, ViewDefinition, ViewEntry, ViewPageRequest, ViewPlan,
        ViewRef, ViewSpec, ViewTarget, Views, date_layout, localize_native_refresh,
        localize_objects_refresh, localize_objects_refresh_candidates,
        names::{NameTemplate, NameToken},
        presets::{self, DATE_TYPE_VIEW, NATIVE_VIEW},
        read_native_work_ownership, renderer_version_tag,
    },
};
use weft_core::{
    client::Client,
    items::{ItemChangeDelta, ItemChangeSummary, ItemReadVersion, MAX_CHANGE_SUMMARY_IDS},
    service::Owner,
};

fn hex_hash(seed: u64) -> String {
    format!("{seed:064x}")
}

fn file_payload(seed: u64, media_type: &str) -> ItemFile {
    ItemFile {
        hash: hex_hash(seed),
        size: 4096 + seed,
        media_type: media_type.into(),
    }
}

fn link(
    temp_id: impl Into<String>,
    parent: ItemRef,
    child: ItemRef,
    relation: &str,
    properties: ItemProperties,
) -> ItemMutation {
    ItemMutation::Link {
        temp_id: temp_id.into(),
        parent,
        child,
        relation: relation.into(),
        types: Vec::new(),
        name: String::new(),
        order: ItemOrderTarget::End,
        properties,
    }
}

fn provider_spec(
    id: &str,
    label: &str,
    short_code: &str,
    layout: NativeViewLayout,
    group_as_work_in_date_type: bool,
) -> ProviderViewSpec {
    ProviderViewSpec {
        id: id.into(),
        label: label.into(),
        short_code: Some(short_code.into()),
        layout,
        creator_role: None,
        group_as_work_in_date_type,
        date_keep_videos_flat: false,
        date_source_label: None,
        date_creator_split_at: None,
    }
}

/// Build the production `_objects` union File view:
/// `Or([Filter(types=[trove:file]), Exists(Incoming, trove:representation)])`
/// rendered flat by `NameToken::FileHash`.
fn objects_view_fixture() -> (ViewDefinition, QueryRegistry) {
    let query_ref = QueryRef {
        id: "trove:all_objects".into(),
        version: 1,
    };
    let predicate = ItemPredicate::Or {
        predicates: vec![
            ItemFilter {
                types: vec![FILE_TYPE.into()],
                properties: Vec::new(),
            }
            .into(),
            ItemPredicate::Exists {
                relation: ARTIFACT_FILE_RELATION.into(),
                direction: ItemRelationDirection::Incoming,
                edge_predicate: ItemEdgePredicate::default(),
                target_predicate: Box::new(ItemPredicate::default()),
            },
        ],
    };
    let registry = QueryRegistry::new(vec![QuerySpec {
        identity: query_ref.clone(),
        scope: ItemQueryScope::All,
        predicate: predicate.into(),
        result_unit: ResultUnit::Work,
    }])
    .unwrap();
    let definition = ViewDefinition {
        identity: ViewRef {
            id: "trove:objects".into(),
            version: 1,
        },
        query: query_ref,
        unit: DateUnitSelector::Identity,
        dates: DatePolicy {
            fields: vec![presets::field(
                TimeField::FirstImport,
                DateSourceSelector::Unit,
            )],
            reduce: DateSourceReduce::Earliest,
            group_tz: DateTimeZone::Named {
                name: "Asia/Shanghai".into(),
            },
        },
        minimum_date: None,
        order: Vec::new(),
        providers: Vec::new(),
        tree: Node {
            id: "objects:files".into(),
            operation: Operation::Members {
                name: NameTemplate {
                    tokens: vec![NameToken::FileHash],
                    separator: String::new(),
                },
                open: MemberOpen::File,
            },
        },
    };
    (definition, registry)
}

async fn init_library(owner: &Arc<Owner>, workspace: &str) -> Library {
    let library = Library::new(Client::direct(Arc::clone(owner)), workspace);
    library.catalog().initialize().await.unwrap();
    library.view_store().initialize().await.unwrap();
    library
}

async fn change_summary(
    owner: &Arc<Owner>,
    library: &Library,
    from: &ItemReadVersion,
    to: &ItemReadVersion,
) -> ItemChangeSummary {
    let space = library.space();
    let from = from.clone();
    let to = to.clone();
    let delta = owner
        .storage(move |store| {
            Box::pin(async move {
                store
                    .item_change_summary(&space, &from, &to)
                    .await
                    .map_err(|e| weft_core::ConnectError::internal(format!("{e:?}")))
            })
        })
        .await
        .unwrap();
    match delta {
        ItemChangeDelta::Summary(summary) => *summary,
        other => panic!("expected bounded ItemChangeSummary, got {other:?}"),
    }
}

fn entry_item_id(entry: &ViewEntry) -> String {
    match &entry.identity {
        EntryIdentity::Item { id, .. } => id.clone(),
        other => panic!("expected item entry identity, got {other:?}"),
    }
}

fn entries_by_id(entries: Vec<ViewEntry>) -> BTreeMap<String, ViewEntry> {
    entries
        .into_iter()
        .map(|entry| (entry_item_id(&entry), entry))
        .collect()
}

async fn materialize_objects(library: &Library) -> (ViewPlan, BTreeMap<String, ViewEntry>) {
    let (def, reg) = objects_view_fixture();
    let id = def.identity.clone();
    let views = Views::new(library, reg, vec![def]).unwrap();
    let plan = views.open(&id).await.unwrap();
    let raw = views
        .materialize_directory(
            &plan.definition.identity,
            &plan.root,
            &plan.generation,
            10_000,
        )
        .await
        .unwrap();
    (plan, entries_by_id(raw))
}

async fn run_objects_localization(
    owner: &Arc<Owner>,
    library: &Library,
    plan: &ViewPlan,
    from: &ItemReadVersion,
    to: &ItemReadVersion,
) -> ObjectsRefreshPlan {
    let summary = change_summary(owner, library, from, to).await;
    let space = library.space();
    let version = to.clone();
    let plan = plan.clone();
    let root = plan.root.clone();
    owner
        .storage(move |store| {
            Box::pin(async move {
                localize_objects_refresh(store, &space, &version, &plan, &root, &summary)
                    .await
                    .map_err(|e| weft_core::ConnectError::internal(format!("{e:?}")))
            })
        })
        .await
        .unwrap()
}

fn apply_objects_delta(visible: &mut BTreeMap<String, ViewEntry>, delta: &ObjectsRefreshPlan) {
    match delta {
        ObjectsRefreshPlan::Unchanged { .. } => {}
        ObjectsRefreshPlan::LocalTargets {
            present,
            removed_item_ids,
            ..
        } => {
            for removed in removed_item_ids {
                visible.remove(removed);
            }
            for entry in present {
                visible.insert(entry_item_id(entry), entry.clone());
            }
        }
        ObjectsRefreshPlan::Full => panic!("unexpected Scope::Full fallback"),
    }
}

#[tokio::test]
async fn objects_localization_handles_single_dual_and_last_edge_removal_with_exact_parity() {
    let temp = tempfile::tempdir().unwrap();
    let db = format!("sqlite:{}", temp.path().join("objects.db").display());
    let owner = Owner::open(&db).await.unwrap();
    // Install property value indexes for `FirstImport` without restricting
    // `trove:representation` target types so this fixture exercises untyped
    // online `File` items (`types = []`) alongside typed `trove:file` items.
    let library = Library::new(Client::direct(Arc::clone(&owner)), "objects-local");
    let mut open_schema = weft_core::items::schema::SchemaSet::new("fixture:objects:schema:v1");
    for prop in [
        TimeField::FirstImport.property(),
        TimeField::FirstImport.civil_property(),
    ] {
        open_schema.property(
            prop,
            weft_core::items::ItemSchemaValueType::Integer,
            weft_core::items::ItemSchemaCardinality::One,
            true,
        );
    }
    Client::direct(Arc::clone(&owner))
        .item_apply(open_schema.command(library.space()).unwrap())
        .await
        .unwrap();
    library.view_store().initialize().await.unwrap();

    // Seed 10 unrelated baseline files (5 typed `trove:file`, 5 untyped linked files)
    // so local recomputation counts (1 or 2) are provably distinct from a full scan (10+).
    let mut seed_mutations = Vec::new();
    for i in 0..5u64 {
        seed_mutations.push(ItemMutation::Create {
            temp_id: format!("seed-typed-{i}"),
            kind: ItemContentKind::File,
            types: vec![FILE_TYPE.into()],
            title: format!("seed-typed-{i}.jpg"),
            properties: ItemProperties::new(),
            file: Some(file_payload(100 + i, "image/jpeg")),
        });
    }
    for i in 0..5u64 {
        seed_mutations.push(ItemMutation::Create {
            temp_id: format!("seed-art-{i}"),
            kind: ItemContentKind::Metadata,
            types: vec![ARTIFACT_TYPE.into()],
            title: format!("seed-art-{i}"),
            properties: ItemProperties::new(),
            file: None,
        });
        seed_mutations.push(ItemMutation::Create {
            temp_id: format!("seed-untyped-{i}"),
            kind: ItemContentKind::File,
            types: Vec::new(),
            title: format!("seed-untyped-{i}.jpg"),
            properties: ItemProperties::new(),
            file: Some(file_payload(200 + i, "image/jpeg")),
        });
        seed_mutations.push(link(
            format!("seed-edge-{i}"),
            ItemRef::Temp(format!("seed-art-{i}")),
            ItemRef::Temp(format!("seed-untyped-{i}")),
            ARTIFACT_FILE_RELATION,
            [(ROLE_PROPERTY.into(), "primary".into())].into(),
        ));
    }
    library
        .apply("seed".into(), None, seed_mutations)
        .await
        .unwrap();

    let (base_plan, mut tracked) = materialize_objects(&library).await;
    assert_eq!(tracked.len(), 10);
    let mut prev_ver = ItemReadVersion::from(&library.state().await.unwrap());

    // 1. Single incoming `representation` edge add on an untyped `File` (`types = []`).
    let step1 = library
        .apply(
            "single-add".into(),
            None,
            vec![
                ItemMutation::Create {
                    temp_id: "a1".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![ARTIFACT_TYPE.into()],
                    title: "artifact-1".into(),
                    properties: ItemProperties::new(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "f1".into(),
                    kind: ItemContentKind::File,
                    types: Vec::new(),
                    title: "untyped-online.jpg".into(),
                    properties: ItemProperties::new(),
                    file: Some(file_payload(1001, "image/jpeg")),
                },
                link(
                    "e1",
                    ItemRef::Temp("a1".into()),
                    ItemRef::Temp("f1".into()),
                    ARTIFACT_FILE_RELATION,
                    [(ROLE_PROPERTY.into(), "primary".into())].into(),
                ),
            ],
        )
        .await
        .unwrap();
    let a1 = step1.created_items["a1"].clone();
    let f1 = step1.created_items["f1"].clone();
    let e1 = step1.created_edges["e1"].clone();

    let next_ver = ItemReadVersion::from(&library.state().await.unwrap());
    let plan1 = run_objects_localization(&owner, &library, &base_plan, &prev_ver, &next_ver).await;
    match &plan1 {
        ObjectsRefreshPlan::LocalTargets {
            present,
            removed_item_ids,
            recomputed_rows,
        } => {
            assert_eq!(*recomputed_rows, 1, "must evaluate only the 1 target file");
            assert_eq!(present.len(), 1);
            assert_eq!(entry_item_id(&present[0]), f1);
            assert!(removed_item_ids.is_empty());
        }
        other => panic!("expected LocalTargets for single in-edge add, got {other:?}"),
    }
    apply_objects_delta(&mut tracked, &plan1);
    let (_, full1) = materialize_objects(&library).await;
    assert_eq!(tracked, full1);
    prev_ver = next_ver;

    // 2. Dual incoming `representation` edges: add second Artifact `a2 -> f1`.
    let step2 = library
        .apply(
            "dual-add".into(),
            None,
            vec![
                ItemMutation::Create {
                    temp_id: "a2".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![ARTIFACT_TYPE.into()],
                    title: "artifact-2".into(),
                    properties: ItemProperties::new(),
                    file: None,
                },
                link(
                    "e2",
                    ItemRef::Temp("a2".into()),
                    ItemRef::Id(f1.clone()),
                    ARTIFACT_FILE_RELATION,
                    [(ROLE_PROPERTY.into(), "primary".into())].into(),
                ),
            ],
        )
        .await
        .unwrap();
    let e2 = step2.created_edges["e2"].clone();

    let next_ver = ItemReadVersion::from(&library.state().await.unwrap());
    let plan2 = run_objects_localization(&owner, &library, &base_plan, &prev_ver, &next_ver).await;
    assert_eq!(
        plan2,
        ObjectsRefreshPlan::Unchanged { recomputed_rows: 1 },
        "adding a second incoming representation edge to an already-visible file is a local Unchanged"
    );
    let (_, full2) = materialize_objects(&library).await;
    assert_eq!(tracked, full2);
    prev_ver = next_ver;

    // 3. Dual in-edge remove-one-keep-one: unlink `e1` while `e2` stays live.
    library
        .apply(
            "dual-remove-one".into(),
            None,
            vec![ItemMutation::Unlink { edge_id: e1 }],
        )
        .await
        .unwrap();
    let next_ver = ItemReadVersion::from(&library.state().await.unwrap());
    let plan3 = run_objects_localization(&owner, &library, &base_plan, &prev_ver, &next_ver).await;
    assert_eq!(
        plan3,
        ObjectsRefreshPlan::Unchanged { recomputed_rows: 1 },
        "removing one of two incoming edges keeps the untyped File visible locally"
    );
    let (_, full3) = materialize_objects(&library).await;
    assert_eq!(tracked, full3);
    assert!(tracked.contains_key(&f1));
    prev_ver = next_ver;

    // 4. Last-edge removal on untyped File `f1`: must evaluate `trove:file` tag (absent) and remove `f1`.
    library
        .apply(
            "last-edge-remove-untyped".into(),
            None,
            vec![ItemMutation::Unlink { edge_id: e2 }],
        )
        .await
        .unwrap();
    let next_ver = ItemReadVersion::from(&library.state().await.unwrap());
    let plan4 = run_objects_localization(&owner, &library, &base_plan, &prev_ver, &next_ver).await;
    match &plan4 {
        ObjectsRefreshPlan::LocalTargets {
            present,
            removed_item_ids,
            recomputed_rows,
        } => {
            assert_eq!(*recomputed_rows, 1);
            assert!(present.is_empty());
            assert_eq!(removed_item_ids, &BTreeSet::from([f1.clone()]));
        }
        other => panic!("expected LocalTargets removing untyped File, got {other:?}"),
    }
    apply_objects_delta(&mut tracked, &plan4);
    let (_, full4) = materialize_objects(&library).await;
    assert_eq!(tracked, full4);
    assert!(!tracked.contains_key(&f1));
    prev_ver = next_ver;

    // 5. Typed `File` (`types = [trove:file]`) + incoming edge -> unlink LAST edge MUST recheck
    // `trove:file` and keep the file visible locally!
    let step5a = library
        .apply(
            "typed-file-with-edge".into(),
            None,
            vec![
                ItemMutation::Create {
                    temp_id: "f2".into(),
                    kind: ItemContentKind::File,
                    types: vec![FILE_TYPE.into()],
                    title: "typed-local.jpg".into(),
                    properties: ItemProperties::new(),
                    file: Some(file_payload(1002, "image/jpeg")),
                },
                link(
                    "e3",
                    ItemRef::Id(a1.clone()),
                    ItemRef::Temp("f2".into()),
                    ARTIFACT_FILE_RELATION,
                    [(ROLE_PROPERTY.into(), "primary".into())].into(),
                ),
            ],
        )
        .await
        .unwrap();
    let f2 = step5a.created_items["f2"].clone();
    let e3 = step5a.created_edges["e3"].clone();
    let next_ver = ItemReadVersion::from(&library.state().await.unwrap());
    let plan5a = run_objects_localization(&owner, &library, &base_plan, &prev_ver, &next_ver).await;
    apply_objects_delta(&mut tracked, &plan5a);
    assert_eq!(tracked, materialize_objects(&library).await.1);
    prev_ver = next_ver;

    library
        .apply(
            "last-edge-remove-typed".into(),
            None,
            vec![ItemMutation::Unlink { edge_id: e3 }],
        )
        .await
        .unwrap();
    let next_ver = ItemReadVersion::from(&library.state().await.unwrap());
    let plan5b = run_objects_localization(&owner, &library, &base_plan, &prev_ver, &next_ver).await;
    assert_eq!(
        plan5b,
        ObjectsRefreshPlan::Unchanged { recomputed_rows: 1 },
        "last-edge removal on a trove:file-tagged item must recheck type tag and keep it visible"
    );
    assert_eq!(tracked, materialize_objects(&library).await.1);
    assert!(tracked.contains_key(&f2));
    prev_ver = next_ver;

    // 6. Deleting parent `Artifact` hides its outgoing `representation` edge -> untyped File disappears.
    let step6a = library
        .apply(
            "parent-delete-setup".into(),
            None,
            vec![
                ItemMutation::Create {
                    temp_id: "a3".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![ARTIFACT_TYPE.into()],
                    title: "artifact-3".into(),
                    properties: ItemProperties::new(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "f3".into(),
                    kind: ItemContentKind::File,
                    types: Vec::new(),
                    title: "ephemeral-online.jpg".into(),
                    properties: ItemProperties::new(),
                    file: Some(file_payload(1003, "image/jpeg")),
                },
                link(
                    "e4",
                    ItemRef::Temp("a3".into()),
                    ItemRef::Temp("f3".into()),
                    ARTIFACT_FILE_RELATION,
                    [(ROLE_PROPERTY.into(), "primary".into())].into(),
                ),
            ],
        )
        .await
        .unwrap();
    let a3 = step6a.created_items["a3"].clone();
    let f3 = step6a.created_items["f3"].clone();
    let next_ver = ItemReadVersion::from(&library.state().await.unwrap());
    let plan6a = run_objects_localization(&owner, &library, &base_plan, &prev_ver, &next_ver).await;
    apply_objects_delta(&mut tracked, &plan6a);
    assert_eq!(tracked, materialize_objects(&library).await.1);
    prev_ver = next_ver;

    library
        .apply(
            "delete-parent-artifact".into(),
            None,
            vec![ItemMutation::Delete {
                item: ItemRef::Id(a3),
            }],
        )
        .await
        .unwrap();
    let next_ver = ItemReadVersion::from(&library.state().await.unwrap());
    let plan6b = run_objects_localization(&owner, &library, &base_plan, &prev_ver, &next_ver).await;
    match &plan6b {
        ObjectsRefreshPlan::LocalTargets {
            present,
            removed_item_ids,
            recomputed_rows,
        } => {
            assert_eq!(*recomputed_rows, 1);
            assert!(present.is_empty());
            assert_eq!(removed_item_ids, &BTreeSet::from([f3.clone()]));
        }
        other => panic!("expected LocalTargets removing f3 after parent delete, got {other:?}"),
    }
    apply_objects_delta(&mut tracked, &plan6b);
    assert_eq!(tracked, materialize_objects(&library).await.1);
    prev_ver = next_ver;

    // 7. Unrelated Work/Tag mutation triggers zero target evaluations.
    library
        .apply(
            "unrelated-tag".into(),
            None,
            vec![ItemMutation::Create {
                temp_id: "tag1".into(),
                kind: ItemContentKind::Metadata,
                types: vec![TAG_TYPE.into()],
                title: "unrelated-tag".into(),
                properties: ItemProperties::new(),
                file: None,
            }],
        )
        .await
        .unwrap();
    let next_ver = ItemReadVersion::from(&library.state().await.unwrap());
    let plan7 = run_objects_localization(&owner, &library, &base_plan, &prev_ver, &next_ver).await;
    assert_eq!(plan7, ObjectsRefreshPlan::Unchanged { recomputed_rows: 0 });
    prev_ver = next_ver;

    // 8. Duplicate-hash sibling collision renumbering stays strictly local to the hash bucket.
    let dup_hash_seed = 7777u64;
    let step8a = library
        .apply(
            "dup-hash-add".into(),
            None,
            vec![
                ItemMutation::Create {
                    temp_id: "f4".into(),
                    kind: ItemContentKind::File,
                    types: Vec::new(),
                    title: "dup-a.jpg".into(),
                    properties: ItemProperties::new(),
                    file: Some(file_payload(dup_hash_seed, "image/jpeg")),
                },
                ItemMutation::Create {
                    temp_id: "f5".into(),
                    kind: ItemContentKind::File,
                    types: Vec::new(),
                    title: "dup-b.jpg".into(),
                    properties: ItemProperties::new(),
                    file: Some(file_payload(dup_hash_seed, "image/jpeg")),
                },
                link(
                    "e5",
                    ItemRef::Id(a1.clone()),
                    ItemRef::Temp("f4".into()),
                    ARTIFACT_FILE_RELATION,
                    [(ROLE_PROPERTY.into(), "primary".into())].into(),
                ),
                link(
                    "e6",
                    ItemRef::Id(a1),
                    ItemRef::Temp("f5".into()),
                    ARTIFACT_FILE_RELATION,
                    [(ROLE_PROPERTY.into(), "primary".into())].into(),
                ),
            ],
        )
        .await
        .unwrap();
    let f4 = step8a.created_items["f4"].clone();
    let f5 = step8a.created_items["f5"].clone();
    let e5 = step8a.created_edges["e5"].clone();
    let next_ver = ItemReadVersion::from(&library.state().await.unwrap());
    let plan8a = run_objects_localization(&owner, &library, &base_plan, &prev_ver, &next_ver).await;
    match &plan8a {
        ObjectsRefreshPlan::LocalTargets {
            present,
            recomputed_rows,
            ..
        } => {
            assert_eq!(*recomputed_rows, 2);
            assert_eq!(present.len(), 2);
        }
        other => panic!("expected LocalTargets for duplicate hash pair, got {other:?}"),
    }
    apply_objects_delta(&mut tracked, &plan8a);
    assert_eq!(tracked, materialize_objects(&library).await.1);
    prev_ver = next_ver;

    // Unlink f4: f4 is removed AND surviving sibling f5 loses its duplicate suffix!
    library
        .apply(
            "dup-hash-unlink-one".into(),
            None,
            vec![ItemMutation::Unlink { edge_id: e5 }],
        )
        .await
        .unwrap();
    let next_ver = ItemReadVersion::from(&library.state().await.unwrap());
    let plan8b = run_objects_localization(&owner, &library, &base_plan, &prev_ver, &next_ver).await;
    match &plan8b {
        ObjectsRefreshPlan::LocalTargets {
            present,
            removed_item_ids,
            recomputed_rows,
        } => {
            assert_eq!(*recomputed_rows, 1);
            assert_eq!(removed_item_ids, &BTreeSet::from([f4.clone()]));
            assert_eq!(present.len(), 1);
            assert_eq!(entry_item_id(&present[0]), f5);
            assert_eq!(present[0].name, hex_hash(dup_hash_seed));
        }
        other => panic!("expected LocalTargets re-rendering sibling f5, got {other:?}"),
    }
    apply_objects_delta(&mut tracked, &plan8b);
    assert_eq!(tracked, materialize_objects(&library).await.1);

    // 9. Overflowing change summary falls back safely to `ObjectsRefreshPlan::Full`.
    let overflow = ItemChangeSummary {
        edges_overflow: true,
        ..Default::default()
    };
    let space = library.space();
    let root = base_plan.root.clone();
    let version = next_ver.clone();
    let plan_clone = base_plan.clone();
    let overflow_result = owner
        .storage(move |store| {
            Box::pin(async move {
                localize_objects_refresh(store, &space, &version, &plan_clone, &root, &overflow)
                    .await
                    .map_err(|e| weft_core::ConnectError::internal(format!("{e:?}")))
            })
        })
        .await
        .unwrap();
    assert_eq!(overflow_result, ObjectsRefreshPlan::Full);

    drop(library);
    owner.close().await.unwrap();
}

fn native_test_providers() -> Vec<ProviderViewSpec> {
    vec![
        provider_spec(
            "alpha",
            "Alpha",
            "al",
            NativeViewLayout::CreatorWorks,
            false,
        ),
        provider_spec("beta", "Beta", "bt", NativeViewLayout::CreatorWorks, false),
        provider_spec("gamma", "Gamma", "gm", NativeViewLayout::YearFlat, false),
        provider_spec(
            "delta",
            "Delta",
            "dl",
            NativeViewLayout::ChannelDateFlat,
            false,
        ),
        provider_spec(
            "epsilon",
            "Epsilon",
            "ep",
            NativeViewLayout::SourceTree,
            false,
        ),
    ]
}

fn directory_provider_ids(dirs: &[DirectoryKey]) -> BTreeSet<String> {
    dirs.iter()
        .filter_map(|dir| {
            dir.groups.iter().find_map(|g| match &g.value {
                GroupValue::Branch { id } if g.node == "native:providers" => Some(id.clone()),
                _ => None,
            })
        })
        .collect()
}

fn directory_last_values(dirs: &[DirectoryKey]) -> Vec<GroupValue> {
    dirs.iter()
        .filter_map(|dir| dir.groups.last().map(|g| g.value.clone()))
        .collect()
}

#[tokio::test]
async fn native_partitioning_scopes_creator_rename_move_delete_top_groups_and_fallback() {
    let temp = tempfile::tempdir().unwrap();
    let db = format!("sqlite:{}", temp.path().join("native-part.db").display());
    let owner = Owner::open(&db).await.unwrap();
    let library = init_library(&owner, "native-part").await;
    let providers = native_test_providers();

    // Seed baseline creators across providers `"alpha"` and `"beta"`.
    let seed = library
        .apply(
            "seed-native".into(),
            None,
            vec![
                ItemMutation::Create {
                    temp_id: "a1".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![AUTHOR_TYPE.into()],
                    title: "Artist One".into(),
                    properties: ItemProperties::new(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "a2".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![AUTHOR_TYPE.into()],
                    title: "Twin".into(),
                    properties: ItemProperties::new(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "a3".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![AUTHOR_TYPE.into()],
                    title: "Untouched".into(),
                    properties: ItemProperties::new(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "b1".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![AUTHOR_TYPE.into()],
                    title: "Beta Creator".into(),
                    properties: ItemProperties::new(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "w-a2".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![WORK_TYPE.into()],
                    title: "Work A2".into(),
                    properties: [
                        (SOURCE_PROVIDER.into(), "alpha".into()),
                        (
                            TimeField::Published.property().into(),
                            1_700_000_000_000i64.into(),
                        ),
                    ]
                    .into(),
                    file: None,
                },
                link(
                    "e-a2",
                    ItemRef::Temp("a2".into()),
                    ItemRef::Temp("w-a2".into()),
                    AUTHORED_RELATION,
                    [(ROLE_PROPERTY.into(), "creator".into())].into(),
                ),
                ItemMutation::Create {
                    temp_id: "w-a3".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![WORK_TYPE.into()],
                    title: "Work A3".into(),
                    properties: [
                        (SOURCE_PROVIDER.into(), "alpha".into()),
                        (
                            TimeField::Published.property().into(),
                            1_700_000_000_000i64.into(),
                        ),
                    ]
                    .into(),
                    file: None,
                },
                link(
                    "e-a3",
                    ItemRef::Temp("a3".into()),
                    ItemRef::Temp("w-a3".into()),
                    AUTHORED_RELATION,
                    [(ROLE_PROPERTY.into(), "creator".into())].into(),
                ),
                ItemMutation::Create {
                    temp_id: "w-b1".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![WORK_TYPE.into()],
                    title: "Work B1".into(),
                    properties: [
                        (SOURCE_PROVIDER.into(), "beta".into()),
                        (
                            TimeField::Published.property().into(),
                            1_700_000_000_000i64.into(),
                        ),
                    ]
                    .into(),
                    file: None,
                },
                link(
                    "e-b1",
                    ItemRef::Temp("b1".into()),
                    ItemRef::Temp("w-b1".into()),
                    AUTHORED_RELATION,
                    [(ROLE_PROPERTY.into(), "creator".into())].into(),
                ),
            ],
        )
        .await
        .unwrap();
    let a1 = seed.created_items["a1"].clone();
    let a2 = seed.created_items["a2"].clone();
    let w_a2 = seed.created_items["w-a2"].clone();

    let views = library.views_with_providers(&providers).unwrap();
    let native_id = ViewRef {
        id: NATIVE_VIEW.into(),
        version: presets::VIEW_VERSION,
    };
    let base_plan = views.open(&native_id).await.unwrap();
    let mut prev_ver = ItemReadVersion::from(&library.state().await.unwrap());

    let ownership = |ver: ItemReadVersion, work: String| {
        let owner = Arc::clone(&owner);
        let space = library.space();
        let plan = base_plan.clone();
        async move {
            owner
                .storage(move |store| {
                    Box::pin(async move {
                        read_native_work_ownership(store, &space, &ver, &plan, &[work])
                            .await
                            .map_err(|e| weft_core::ConnectError::internal(format!("{e:?}")))
                    })
                })
                .await
                .unwrap()
                .expect("old ownership must be readable before mutation")
        }
    };
    let localize =
        |from: ItemReadVersion,
         to: ItemReadVersion,
         old: Option<Vec<trove_core::library::views::NativeWorkOwnership>>| {
            let owner = Arc::clone(&owner);
            let space = library.space();
            let plan = base_plan.clone();
            let root = base_plan.root.clone();
            async move {
                let delta =
                    owner
                        .storage({
                            let space = space.clone();
                            let from = from.clone();
                            let to = to.clone();
                            move |store| {
                                Box::pin(async move {
                                    store.item_change_summary(&space, &from, &to).await.map_err(
                                        |e| weft_core::ConnectError::internal(format!("{e:?}")),
                                    )
                                })
                            }
                        })
                        .await
                        .unwrap();
                let ItemChangeDelta::Summary(summary) = delta else {
                    panic!("expected bounded summary, got {delta:?}");
                };
                owner
                    .storage(move |store| {
                        Box::pin(async move {
                            localize_native_refresh(
                                store,
                                &space,
                                &to,
                                &plan,
                                &root,
                                &summary,
                                old.as_deref(),
                            )
                            .await
                            .map_err(|e| weft_core::ConnectError::internal(format!("{e:?}")))
                        })
                    })
                    .await
                    .unwrap()
            }
        };

    // Case 1: New Work under Creator A1 in provider `"alpha"`.
    let c1 = library
        .apply(
            "add-w-a1".into(),
            None,
            vec![
                ItemMutation::Create {
                    temp_id: "w-a1".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![WORK_TYPE.into()],
                    title: "Work A1".into(),
                    properties: [
                        (SOURCE_PROVIDER.into(), "alpha".into()),
                        (
                            TimeField::Published.property().into(),
                            1_710_000_000_000i64.into(),
                        ),
                    ]
                    .into(),
                    file: None,
                },
                link(
                    "e-a1",
                    ItemRef::Id(a1.clone()),
                    ItemRef::Temp("w-a1".into()),
                    AUTHORED_RELATION,
                    [(ROLE_PROPERTY.into(), "creator".into())].into(),
                ),
            ],
        )
        .await
        .unwrap();
    let w_a1 = c1.created_items["w-a1"].clone();
    let e_a1 = c1.created_edges["e-a1"].clone();
    let next_ver = ItemReadVersion::from(&library.state().await.unwrap());
    let NativeRefreshPlan::Partial(p1) = localize(prev_ver.clone(), next_ver.clone(), None).await
    else {
        panic!("expected Partial refresh for new work under alpha/a1");
    };
    assert!(p1.dirty_directories.contains(&base_plan.root));
    assert_eq!(
        directory_provider_ids(&p1.dirty_directories),
        BTreeSet::from(["alpha".to_string()])
    );
    assert_eq!(
        directory_last_values(&p1.dirty_subtrees),
        vec![GroupValue::Item { id: a1.clone() }],
        "only creator A1 subtree must recompile; siblings A2/A3 and provider beta stay untouched"
    );
    prev_ver = next_ver;

    // Case 2: Creator A1 rename to `"Twin"` (colliding with same-name sibling A2!).
    // `dirty_directories` refreshes provider `"alpha"` (fixing sibling names + creator real mtime_ns),
    // while `dirty_subtrees` stays scoped to creator A1 ONLY!
    library
        .apply(
            "rename-a1-twin".into(),
            None,
            vec![ItemMutation::SetTitle {
                item: ItemRef::Id(a1.clone()),
                title: "Twin".into(),
            }],
        )
        .await
        .unwrap();
    let next_ver = ItemReadVersion::from(&library.state().await.unwrap());
    let NativeRefreshPlan::Partial(p2) = localize(prev_ver.clone(), next_ver.clone(), None).await
    else {
        panic!("expected Partial refresh for creator rename");
    };
    assert_eq!(
        directory_provider_ids(&p2.dirty_directories),
        BTreeSet::from(["alpha".to_string()])
    );
    assert_eq!(
        directory_last_values(&p2.dirty_subtrees),
        vec![GroupValue::Item { id: a1.clone() }]
    );
    let alpha_dir = p2
        .dirty_directories
        .iter()
        .find(|d| d != &&base_plan.root)
        .unwrap()
        .clone();
    let live_plan = views.open(&native_id).await.unwrap();
    let alpha_entries = views
        .materialize_directory(
            &live_plan.definition.identity,
            &alpha_dir,
            &live_plan.generation,
            128,
        )
        .await
        .unwrap();
    let twin_entries: Vec<&ViewEntry> = alpha_entries
        .iter()
        .filter(|e| e.name.starts_with("Twin"))
        .collect();
    assert_eq!(
        twin_entries.len(),
        2,
        "both colliding Twin creators must appear"
    );
    assert_ne!(
        twin_entries[0].name, twin_entries[1].name,
        "provider directory refresh must disambiguate same-name siblings"
    );
    assert!(
        twin_entries.iter().all(|e| e.mtime_ns.is_some()),
        "creator directories must carry real mtime_ns"
    );
    prev_ver = next_ver;

    // Case 3: Work move (`Unlink(A1 -> W_A1)` + `Link(A2 -> W_A1)`), emptying Creator A1's bucket!
    let old_creator = ownership(prev_ver.clone(), w_a1.clone()).await;
    library
        .apply(
            "move-work-empty-a1".into(),
            None,
            vec![
                ItemMutation::Unlink { edge_id: e_a1 },
                link(
                    "e-a2-moved",
                    ItemRef::Id(a2.clone()),
                    ItemRef::Id(w_a1.clone()),
                    AUTHORED_RELATION,
                    [(ROLE_PROPERTY.into(), "creator".into())].into(),
                ),
            ],
        )
        .await
        .unwrap();
    let next_ver = ItemReadVersion::from(&library.state().await.unwrap());
    // Without prior ownership, the retained edges cannot rule out a former unowned entry.
    let NativeRefreshPlan::Partial(unproven) =
        localize(prev_ver.clone(), next_ver.clone(), None).await
    else {
        panic!("expected scoped refresh even without prior ownership");
    };
    let NativeRefreshPlan::Partial(p3) =
        localize(prev_ver.clone(), next_ver.clone(), Some(old_creator)).await
    else {
        panic!("expected Partial refresh for work move across creators");
    };
    assert_eq!(p3.dirty_subtrees.len(), 2);
    assert_eq!(unproven.dirty_subtrees.len(), 3);
    assert!(
        p3.dirty_subtrees
            .iter()
            .all(|key| unproven.dirty_subtrees.contains(key))
    );
    assert!(unproven.dirty_subtrees.iter().any(|key| matches!(
        key.groups.as_slice(),
        [.., missing, work] if missing.value == GroupValue::Missing
            && matches!(&work.value, GroupValue::Item { id } if id == &w_a1)
    )));
    let moved_subtrees: BTreeSet<String> = directory_last_values(&p3.dirty_subtrees)
        .into_iter()
        .filter_map(|v| match v {
            GroupValue::Item { id } => Some(id),
            _ => None,
        })
        .collect();
    assert_eq!(
        moved_subtrees,
        BTreeSet::from([a1.clone(), a2.clone()]),
        "both emptied old creator A1 and destination creator A2 must be marked; A3/B1 untouched"
    );
    // Re-materializing provider `"alpha"` drops emptied Creator A1 and updates Creator A2's mtime_ns!
    let live_plan = views.open(&native_id).await.unwrap();
    let alpha_after_move = views
        .materialize_directory(
            &live_plan.definition.identity,
            &alpha_dir,
            &live_plan.generation,
            128,
        )
        .await
        .unwrap();
    assert_eq!(
        alpha_after_move
            .iter()
            .filter(|e| e.name.starts_with("Twin"))
            .count(),
        1,
        "emptied creator A1 bucket must disappear after provider_dir refresh"
    );
    let surviving_a2 = alpha_after_move
        .iter()
        .find(|e| e.name == "Twin")
        .expect("sole surviving creator A2 should shed duplicate suffix");
    assert_eq!(
        surviving_a2.mtime_ns,
        Some(1_710_086_399_000_000_000),
        "creator A2 real mtime_ns must advance to reflect moved W_A1's newer day"
    );
    prev_ver = next_ver;

    // Case 4: Work delete emptying Creator A2's bucket (delete both works under A2).
    library
        .apply(
            "delete-works-a2".into(),
            None,
            vec![
                ItemMutation::Delete {
                    item: ItemRef::Id(w_a1),
                },
                ItemMutation::Delete {
                    item: ItemRef::Id(w_a2),
                },
            ],
        )
        .await
        .unwrap();
    let next_ver = ItemReadVersion::from(&library.state().await.unwrap());
    let NativeRefreshPlan::Partial(p4) = localize(prev_ver.clone(), next_ver.clone(), None).await
    else {
        panic!("expected Partial refresh for work delete");
    };
    let deleted_subtrees: BTreeSet<String> = directory_last_values(&p4.dirty_subtrees)
        .into_iter()
        .filter_map(|v| match v {
            GroupValue::Item { id } => Some(id),
            _ => None,
        })
        .collect();
    assert_eq!(
        deleted_subtrees,
        BTreeSet::from([a1, a2]),
        "retained authored edges keep old creators covered without touching A3 or beta"
    );
    prev_ver = next_ver;

    // Case 5: SourceTree top-dir, YearFlat year, and ChannelDateFlat collection partitioning.
    library
        .apply(
            "add-source-tree-work".into(),
            None,
            vec![
                ItemMutation::Create {
                    temp_id: "w-ep".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![WORK_TYPE.into()],
                    title: "Photo".into(),
                    properties: [(SOURCE_PROVIDER.into(), "epsilon".into())].into(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "art-ep".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![ARTIFACT_TYPE.into()],
                    title: "Photo Art".into(),
                    properties: ItemProperties::new(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "loc-ep".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![SOURCE_LOCATION_TYPE.into()],
                    title: "loc".into(),
                    properties: [(SOURCE_REL_PATH.into(), "album-1/shot.jpg".into())].into(),
                    file: None,
                },
                link(
                    "l1",
                    ItemRef::Temp("w-ep".into()),
                    ItemRef::Temp("art-ep".into()),
                    WORK_ARTIFACT_RELATION,
                    ItemProperties::new(),
                ),
                link(
                    "l2",
                    ItemRef::Temp("art-ep".into()),
                    ItemRef::Temp("loc-ep".into()),
                    LOCATED_AT_RELATION,
                    ItemProperties::new(),
                ),
            ],
        )
        .await
        .unwrap();
    let next_ver = ItemReadVersion::from(&library.state().await.unwrap());
    let NativeRefreshPlan::Partial(p5a) = localize(prev_ver.clone(), next_ver.clone(), None).await
    else {
        panic!("expected Partial refresh for SourceTree top-dir");
    };
    assert_eq!(
        directory_provider_ids(&p5a.dirty_directories),
        BTreeSet::from(["epsilon".to_string()])
    );
    assert_eq!(
        directory_last_values(&p5a.dirty_subtrees),
        vec![GroupValue::LocationPath {
            root_id: None,
            components: vec!["album-1".into()],
        }]
    );
    prev_ver = next_ver;

    // YearFlat: published in 2024 -> only `DateGroupKey::Year { year: 2024 }` dirty.
    library
        .apply(
            "add-year-flat-work".into(),
            None,
            vec![ItemMutation::Create {
                temp_id: "w-gm".into(),
                kind: ItemContentKind::Metadata,
                types: vec![WORK_TYPE.into()],
                title: "Year Work".into(),
                properties: [
                    (SOURCE_PROVIDER.into(), "gamma".into()),
                    (
                        TimeField::Published.property().into(),
                        1_715_000_000_000i64.into(),
                    ),
                ]
                .into(),
                file: None,
            }],
        )
        .await
        .unwrap();
    let next_ver = ItemReadVersion::from(&library.state().await.unwrap());
    let NativeRefreshPlan::Partial(p5b) = localize(prev_ver.clone(), next_ver.clone(), None).await
    else {
        panic!("expected Partial refresh for YearFlat work");
    };
    assert_eq!(
        directory_provider_ids(&p5b.dirty_directories),
        BTreeSet::from(["gamma".to_string()])
    );
    assert_eq!(
        directory_last_values(&p5b.dirty_subtrees),
        vec![GroupValue::Date {
            key: DateGroupKey::Year { year: 2024 },
        }]
    );
    prev_ver = next_ver;

    // ChannelDateFlat: work in collection C1 -> only `collection_dir(C1)` dirty.
    let c5c = library
        .apply(
            "add-channel-work".into(),
            None,
            vec![
                ItemMutation::Create {
                    temp_id: "col1".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![COLLECTION_TYPE.into()],
                    title: "Series One".into(),
                    properties: ItemProperties::new(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "w-dl".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![WORK_TYPE.into()],
                    title: "Episode 1".into(),
                    properties: [(SOURCE_PROVIDER.into(), "delta".into())].into(),
                    file: None,
                },
                link(
                    "e-col",
                    ItemRef::Temp("col1".into()),
                    ItemRef::Temp("w-dl".into()),
                    IN_COLLECTION_RELATION,
                    ItemProperties::new(),
                ),
            ],
        )
        .await
        .unwrap();
    let col1 = c5c.created_items["col1"].clone();
    let next_ver = ItemReadVersion::from(&library.state().await.unwrap());
    let NativeRefreshPlan::Partial(p5c) = localize(prev_ver.clone(), next_ver.clone(), None).await
    else {
        panic!("expected Partial refresh for ChannelDateFlat work");
    };
    assert_eq!(
        directory_provider_ids(&p5c.dirty_directories),
        BTreeSet::from(["delta".to_string()])
    );
    assert_eq!(
        directory_last_values(&p5c.dirty_subtrees),
        vec![GroupValue::Item { id: col1 }]
    );
    prev_ver = next_ver;

    // Case 6: Unprovable `SOURCE_PROVIDER` mutation on existing Work -> `Full` when `old_ownership`
    // is absent, vs `Partial` covering BOTH old & new providers when `old_ownership` is supplied!
    let w_a3 = seed.created_items["w-a3"].clone();
    let a3 = seed.created_items["a3"].clone();
    let old_owner = ownership(prev_ver.clone(), w_a3.clone()).await;
    assert_eq!(old_owner[0].provider.as_deref(), Some("alpha"));
    assert_eq!(old_owner[0].creator_ids, BTreeSet::from([a3]));

    library
        .apply(
            "change-provider".into(),
            None,
            vec![ItemMutation::SetProperty {
                item: ItemRef::Id(w_a3),
                key: SOURCE_PROVIDER.into(),
                value: Some("beta".into()),
            }],
        )
        .await
        .unwrap();
    let next_ver = ItemReadVersion::from(&library.state().await.unwrap());
    let unprovable = localize(prev_ver.clone(), next_ver.clone(), None).await;
    assert_eq!(
        unprovable,
        NativeRefreshPlan::Full,
        "mutating SOURCE_PROVIDER without old ownership must fall back safely to Full"
    );
    let mut unrelated = old_owner.clone();
    unrelated[0].work_id = seed.created_items["w-b1"].clone();
    for incomplete in [Vec::new(), unrelated] {
        assert_eq!(
            localize(prev_ver.clone(), next_ver.clone(), Some(incomplete)).await,
            NativeRefreshPlan::Full,
            "proof for another Work cannot authorize an overwritten provider"
        );
    }
    let NativeRefreshPlan::Partial(proven) =
        localize(prev_ver.clone(), next_ver.clone(), Some(old_owner)).await
    else {
        panic!("supplying old_ownership must localize cross-provider move to Partial");
    };
    assert_eq!(
        directory_provider_ids(&proven.dirty_directories),
        BTreeSet::from(["alpha".to_string(), "beta".to_string()]),
        "only old provider alpha and new provider beta are dirty; gamma/delta/epsilon untouched"
    );
    prev_ver = next_ver;

    // Case 7: Unrelated metadata write (`trove:ext` / `trove:summary`) -> `NativeRefreshPlan::Unchanged`.
    library
        .apply(
            "unrelated-ext".into(),
            None,
            vec![
                ItemMutation::SetProperty {
                    item: ItemRef::Id(seed.created_items["w-b1"].clone()),
                    key: EXT_PROPERTY.into(),
                    value: Some(serde_json::json!({ "custom": 42 })),
                },
                ItemMutation::SetProperty {
                    item: ItemRef::Id(seed.created_items["w-b1"].clone()),
                    key: SUMMARY_PROPERTY.into(),
                    value: Some("summary text".into()),
                },
            ],
        )
        .await
        .unwrap();
    let next_ver = ItemReadVersion::from(&library.state().await.unwrap());
    assert_eq!(
        localize(prev_ver, next_ver, None).await,
        NativeRefreshPlan::Unchanged
    );

    drop(library);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn zero_crdt_write_hot_switch_digest_matches_across_peers_and_reopen() {
    let temp = tempfile::tempdir().unwrap();
    let db = format!("sqlite:{}", temp.path().join("hotswitch.db").display());
    let owner = Owner::open(&db).await.unwrap();
    let library = init_library(&owner, "hotswitch").await;

    let alpha_v1 = provider_spec(
        "alpha",
        "Alpha One",
        "a1",
        NativeViewLayout::CreatorWorks,
        false,
    );
    let beta_v1 = provider_spec("beta", "Beta One", "b1", NativeViewLayout::YearFlat, true);

    let registry = presets::registry().unwrap();
    let native_def = presets::native_with_providers(std::slice::from_ref(&alpha_v1));
    let date_def = presets::date_type_with_providers(std::slice::from_ref(&alpha_v1));
    let (objects_def, objects_reg) = objects_view_fixture();

    let store = library.view_store();
    let native_id = store
        .create(
            "save-native".into(),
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
    let date_id = store
        .create(
            "save-date".into(),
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
    let objects_id = store
        .create(
            "save-objects".into(),
            None,
            ViewSpec::for_mount(
                "_objects",
                objects_def.clone(),
                objects_reg.compile(&objects_def.query).unwrap(),
                Vec::new(),
                true,
            ),
            true,
        )
        .await
        .unwrap()
        .created_items[CREATED_VIEW]
        .clone();

    // Save a preset with persisted user overrides (`minimum_date` + `group_tz`).
    let utc = DateTimeZone::Named { name: "UTC".into() };
    let mut custom_date_def = presets::date_type_with_providers(std::slice::from_ref(&alpha_v1));
    custom_date_def.identity.id = "custom-date".into();
    custom_date_def.dates = DatePolicy {
        group_tz: utc.clone(),
        ..custom_date_def.dates
    };
    custom_date_def.minimum_date = Some(MinimumDate {
        field: presets::field(TimeField::FirstImport, DateSourceSelector::Unit),
        day: DateGroupKey::Day {
            year: 2025,
            month: 1,
            day: 1,
        },
        reduce: DateSourceReduce::Earliest,
    });
    let custom_date_id = store
        .create(
            "save-custom-date".into(),
            None,
            ViewSpec::for_mount(
                "custom-date",
                custom_date_def.clone(),
                registry.compile(&custom_date_def.query).unwrap(),
                Vec::new(),
                true,
            ),
            true,
        )
        .await
        .unwrap()
        .created_items[CREATED_VIEW]
        .clone();

    assert_eq!(
        store.get(native_id.clone()).await.unwrap().preset_kind(),
        Some(MountPresetKind::Native)
    );
    assert_eq!(
        store.get(date_id.clone()).await.unwrap().preset_kind(),
        Some(MountPresetKind::DateType)
    );
    assert_eq!(
        store
            .get(custom_date_id.clone())
            .await
            .unwrap()
            .preset_kind(),
        Some(MountPresetKind::DateType)
    );
    assert_eq!(
        store.get(objects_id.clone()).await.unwrap().preset_kind(),
        None
    );

    let before_state = library.state().await.unwrap();

    // Peer A (`[alpha_v1, beta_v1]`) vs Peer B (`[beta_v1, alpha_v1]`) produce identical digests
    // with ZERO CRDT writes!
    let native_peer_a = store
        .open_mount_with_runtime_providers(native_id.clone(), &[alpha_v1.clone(), beta_v1.clone()])
        .await
        .unwrap();
    let native_peer_b = store
        .open_mount_with_runtime_providers(native_id.clone(), &[beta_v1.clone(), alpha_v1.clone()])
        .await
        .unwrap();
    assert_eq!(native_peer_a.generation.plan, native_peer_b.generation.plan);
    assert_eq!(
        native_peer_a
            .derived_plan_digest(1, &native_peer_a.root)
            .unwrap(),
        native_peer_b
            .derived_plan_digest(1, &native_peer_b.root)
            .unwrap()
    );
    assert_eq!(
        native_peer_a.digest_inputs().unwrap().renderer_version,
        renderer_version_tag()
    );

    let date_v1_plan = store
        .open_mount_with_runtime_providers(date_id.clone(), &[alpha_v1.clone(), beta_v1.clone()])
        .await
        .unwrap();
    let objects_v1_plan = store
        .open_mount_with_runtime_providers(objects_id.clone(), &[alpha_v1.clone(), beta_v1.clone()])
        .await
        .unwrap();
    let custom_v1_plan = store
        .open_mount_with_runtime_providers(
            custom_date_id.clone(),
            &[alpha_v1.clone(), beta_v1.clone()],
        )
        .await
        .unwrap();
    assert_eq!(custom_v1_plan.definition.dates.group_tz, utc);
    assert!(custom_v1_plan.definition.minimum_date.is_some());
    assert_ne!(
        custom_v1_plan
            .derived_plan_digest(1, &custom_v1_plan.root)
            .unwrap(),
        date_v1_plan
            .derived_plan_digest(1, &date_v1_plan.root)
            .unwrap(),
        "user overrides must remain frozen into the digest"
    );

    // Runtime manifest upgrade on `"alpha"`: ZERO CRDT writes, preset digests change,
    // inline `_objects` digest stays unchanged!
    let alpha_v2 = ProviderViewSpec {
        label: "Alpha Two".into(),
        short_code: Some("a2".into()),
        layout: NativeViewLayout::CreatorFlat,
        ..alpha_v1
    };
    let native_v2_plan = store
        .open_mount_with_runtime_providers(native_id.clone(), &[beta_v1.clone(), alpha_v2.clone()])
        .await
        .unwrap();
    let date_v2_plan = store
        .open_mount_with_runtime_providers(date_id.clone(), &[beta_v1.clone(), alpha_v2.clone()])
        .await
        .unwrap();
    let objects_v2_plan = store
        .open_mount_with_runtime_providers(objects_id.clone(), &[beta_v1.clone(), alpha_v2.clone()])
        .await
        .unwrap();
    let custom_v2_plan = store
        .open_mount_with_runtime_providers(
            custom_date_id.clone(),
            &[beta_v1.clone(), alpha_v2.clone()],
        )
        .await
        .unwrap();

    assert_ne!(
        native_v2_plan
            .derived_plan_digest(1, &native_v2_plan.root)
            .unwrap(),
        native_peer_a
            .derived_plan_digest(1, &native_peer_a.root)
            .unwrap()
    );
    assert_ne!(
        date_v2_plan
            .derived_plan_digest(1, &date_v2_plan.root)
            .unwrap(),
        date_v1_plan
            .derived_plan_digest(1, &date_v1_plan.root)
            .unwrap()
    );
    assert_ne!(
        custom_v2_plan
            .derived_plan_digest(1, &custom_v2_plan.root)
            .unwrap(),
        custom_v1_plan
            .derived_plan_digest(1, &custom_v1_plan.root)
            .unwrap()
    );
    assert_eq!(
        custom_v2_plan.definition.dates.group_tz, utc,
        "hot-switch must preserve persisted user overrides"
    );
    assert_eq!(
        objects_v2_plan
            .derived_plan_digest(1, &objects_v2_plan.root)
            .unwrap(),
        objects_v1_plan
            .derived_plan_digest(1, &objects_v1_plan.root)
            .unwrap(),
        "inline views must not churn digest on runtime plugin manifest updates"
    );

    let after_state = library.state().await.unwrap();
    assert_eq!(
        after_state.change_head, before_state.change_head,
        "hot-switching runtime providers must perform ZERO CRDT writes"
    );
    assert_eq!(after_state.applied_version, before_state.applied_version);

    drop(library);
    owner.close().await.unwrap();

    // Reopen SQLite and verify exact digest stability on reopen!
    let reopened_owner = Owner::open(&db).await.unwrap();
    let reopened_library = Library::new(Client::direct(Arc::clone(&reopened_owner)), "hotswitch");
    let reopened_native = reopened_library
        .view_store()
        .open_mount_with_runtime_providers(native_id, &[alpha_v2, beta_v1])
        .await
        .unwrap();
    assert_eq!(
        reopened_native
            .derived_plan_digest(1, &reopened_native.root)
            .unwrap(),
        native_v2_plan
            .derived_plan_digest(1, &native_v2_plan.root)
            .unwrap()
    );
    assert_eq!(
        reopened_library.state().await.unwrap().change_head,
        before_state.change_head
    );

    drop(reopened_library);
    reopened_owner.close().await.unwrap();
}

#[tokio::test]
async fn materialize_directory_bounded_end_to_end_date_type_spill_matches_in_memory() {
    let temp = tempfile::tempdir().unwrap();
    let db = format!("sqlite:{}", temp.path().join("spill-e2e.db").display());
    let owner = Owner::open(&db).await.unwrap();
    let library = init_library(&owner, "spill-e2e").await;

    // Day 2026-03-15 in Asia/Shanghai (epoch ms inside that civil day).
    let base_import_ms = 1_773_540_000_000i64;
    let create_dated_file = |idx: u64, title: &str, import_ms: i64| -> Vec<ItemMutation> {
        let w = format!("w-{idx}");
        let a = format!("a-{idx}");
        let f = format!("f-{idx}");
        vec![
            ItemMutation::Create {
                temp_id: w.clone(),
                kind: ItemContentKind::Metadata,
                types: vec![WORK_TYPE.into()],
                title: title.into(),
                properties: [(SOURCE_PROVIDER.into(), "local".into())].into(),
                file: None,
            },
            ItemMutation::Create {
                temp_id: a.clone(),
                kind: ItemContentKind::Metadata,
                types: vec![ARTIFACT_TYPE.into()],
                title: title.into(),
                properties: [
                    (SOURCE_PROVIDER.into(), "local".into()),
                    (MEDIA_KIND.into(), "image".into()),
                    (MEDIA_MIME.into(), "image/jpeg".into()),
                    (MEDIA_ROLE.into(), "primary".into()),
                    (TimeField::FirstImport.property().into(), import_ms.into()),
                ]
                .into(),
                file: None,
            },
            ItemMutation::Create {
                temp_id: f.clone(),
                kind: ItemContentKind::File,
                types: vec![FILE_TYPE.into()],
                title: format!("{title}.jpg"),
                properties: ItemProperties::new(),
                file: Some(file_payload(5000 + idx, "image/jpeg")),
            },
            link(
                format!("wa-{idx}"),
                ItemRef::Temp(w),
                ItemRef::Temp(a.clone()),
                WORK_ARTIFACT_RELATION,
                ItemProperties::new(),
            ),
            link(
                format!("af-{idx}"),
                ItemRef::Temp(a),
                ItemRef::Temp(f),
                ARTIFACT_FILE_RELATION,
                [
                    (MEDIA_ROLE.into(), "primary".into()),
                    (TimeField::FirstImport.property().into(), import_ms.into()),
                ]
                .into(),
            ),
        ]
    };

    // Populate >140 items in one day directory (spanning multiple storage pages >128):
    // early colliding titles + filler items + late literal `a (2)` & earliest `a`!
    let mut batch = Vec::new();
    batch.extend(create_dated_file(1, "a", base_import_ms + 20_000));
    batch.extend(create_dated_file(2, "a", base_import_ms + 30_000));
    for i in 3..145u64 {
        batch.extend(create_dated_file(
            i,
            &format!("entry-{i:04}-padding-title"),
            base_import_ms + 100_000 + (i as i64) * 1_000,
        ));
        if batch.len() >= 100 {
            library
                .apply(format!("seed-spill-{i}"), None, std::mem::take(&mut batch))
                .await
                .unwrap();
        }
    }
    // Late items: literal `a (2)` AND an earlier-timestamp `a`!
    batch.extend(create_dated_file(200, "a (2)", base_import_ms + 900_000));
    batch.extend(create_dated_file(201, "a", base_import_ms + 5_000));
    library
        .apply("seed-spill-tail".into(), None, batch)
        .await
        .unwrap();

    let views = library.views().unwrap();
    let date_id = ViewRef {
        id: DATE_TYPE_VIEW.into(),
        version: presets::DATE_TYPE_VIEW_VERSION,
    };
    let plan = views.open(&date_id).await.unwrap();

    // Navigate root -> day directory -> `other` type-group directory.
    let days = views
        .materialize_directory(&plan.definition.identity, &plan.root, &plan.generation, 128)
        .await
        .unwrap();
    assert_eq!(days.len(), 1);
    let ViewTarget::Directory { key: day_dir } = &days[0].target else {
        panic!("expected day directory");
    };
    let type_dirs = views
        .materialize_directory(&plan.definition.identity, day_dir, &plan.generation, 128)
        .await
        .unwrap();
    let other_dir = type_dirs
        .iter()
        .find_map(|entry| match &entry.target {
            ViewTarget::Directory { key } if entry.name == "other" => Some(key.clone()),
            _ => None,
        })
        .expect("expected `other` directory");

    let full_in_memory = views
        .materialize_directory(
            &plan.definition.identity,
            &other_dir,
            &plan.generation,
            10_000,
        )
        .await
        .unwrap();
    assert_eq!(full_in_memory.len(), 146);

    let bounded = views
        .materialize_directory_bounded(
            &plan.definition.identity,
            &other_dir,
            &plan.generation,
            MaterializeBudget::new(10_000, 4 * 1024),
        )
        .await
        .unwrap();
    assert!(bounded.stats().entries_spilled);
    assert!(bounded.stats().sort_runs_spilled >= 2);
    assert_eq!(bounded.len(), full_in_memory.len());

    // Stream Phase 2 pages and verify exact global naming parity including `lc.a (2).jpg` / `(3)` / `(4)`!
    let mut streamed = Vec::new();
    let mut offset = 0usize;
    while offset < bounded.len() {
        let page = bounded.read_page(offset, 31).unwrap();
        offset += page.len();
        streamed.extend(page);
    }
    assert_eq!(streamed, full_in_memory);

    let a_names: BTreeSet<String> = streamed
        .iter()
        .filter(|e| e.name.starts_with("lc. a"))
        .map(|e| e.name.clone())
        .collect();
    assert_eq!(
        a_names,
        BTreeSet::from([
            "lc. a.jpg".to_string(),
            "lc. a (2).jpg".to_string(),
            "lc. a (3).jpg".to_string(),
            "lc. a (4).jpg".to_string(),
        ]),
        "late literal `a (2)` and earlier sort key `a` must resolve globally across spilled pages"
    );
    for expected_name in &a_names {
        let hit = bounded
            .lookup_name(expected_name)
            .unwrap()
            .expect("indexed lookup must find globally disambiguated name");
        assert_eq!(&hit.name, expected_name);
    }

    drop(library);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn batched_native_group_mtimes_match_historical_shanghai_dst_june_2_identically() {
    let temp = tempfile::tempdir().unwrap();
    let db = format!("sqlite:{}", temp.path().join("shanghai-dst.db").display());
    let owner = Owner::open(&db).await.unwrap();
    let library = init_library(&owner, "shanghai-dst").await;

    // 1988-06-01T15:30:00Z falls during China's 1988 summer DST (UTC+9), so in
    // `Asia/Shanghai` it is 1988-06-02 00:30:00+09:00 (June 2), whereas fixed
    // UTC+8 would wrongly yield 1988-06-01 23:30:00+08:00 (June 1).
    let dst_1988_ms: i64 = 581_182_200_000;
    let june_2_mtime = date_layout::calendar_mtime_ns(DateGroupKey::Day {
        year: 1988,
        month: 6,
        day: 2,
    })
    .unwrap();
    let june_1_mtime = date_layout::calendar_mtime_ns(DateGroupKey::Day {
        year: 1988,
        month: 6,
        day: 1,
    })
    .unwrap();
    assert_ne!(june_1_mtime, june_2_mtime);

    library
        .apply(
            "seed-dst".into(),
            None,
            vec![
                // Creator A (batched Tier 1 path): every Work carries unit Published date.
                ItemMutation::Create {
                    temp_id: "c-batched".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![AUTHOR_TYPE.into()],
                    title: "Batched Creator".into(),
                    properties: ItemProperties::new(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "w-batched".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![WORK_TYPE.into()],
                    title: "DST Work Batched".into(),
                    properties: [
                        (SOURCE_PROVIDER.into(), "alpha".into()),
                        (TimeField::Published.property().into(), dst_1988_ms.into()),
                    ]
                    .into(),
                    file: None,
                },
                link(
                    "e-batched",
                    ItemRef::Temp("c-batched".into()),
                    ItemRef::Temp("w-batched".into()),
                    AUTHORED_RELATION,
                    [(ROLE_PROPERTY.into(), "creator".into())].into(),
                ),
                // Creator B (Tier 2 fallback path): mixes a dated Work with an undated Work so
                // `!all_unit_dates` forces Tier 2 Weft SQL calendar grouping for Creator B!
                ItemMutation::Create {
                    temp_id: "c-fallback".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![AUTHOR_TYPE.into()],
                    title: "Fallback Creator".into(),
                    properties: ItemProperties::new(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "w-fb-dated".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![WORK_TYPE.into()],
                    title: "DST Work Fallback".into(),
                    properties: [
                        (SOURCE_PROVIDER.into(), "alpha".into()),
                        (TimeField::Published.property().into(), dst_1988_ms.into()),
                    ]
                    .into(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "w-fb-undated".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![WORK_TYPE.into()],
                    title: "Undated Work".into(),
                    properties: [(SOURCE_PROVIDER.into(), "alpha".into())].into(),
                    file: None,
                },
                link(
                    "e-fb-1",
                    ItemRef::Temp("c-fallback".into()),
                    ItemRef::Temp("w-fb-dated".into()),
                    AUTHORED_RELATION,
                    [(ROLE_PROPERTY.into(), "creator".into())].into(),
                ),
                link(
                    "e-fb-2",
                    ItemRef::Temp("c-fallback".into()),
                    ItemRef::Temp("w-fb-undated".into()),
                    AUTHORED_RELATION,
                    [(ROLE_PROPERTY.into(), "creator".into())].into(),
                ),
                // Unregistered provider Work (hits `batch_property_group_mtimes`).
                ItemMutation::Create {
                    temp_id: "w-unreg".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![WORK_TYPE.into()],
                    title: "Unreg DST Work".into(),
                    properties: [
                        (SOURCE_PROVIDER.into(), "unreg".into()),
                        (TimeField::Published.property().into(), dst_1988_ms.into()),
                    ]
                    .into(),
                    file: None,
                },
            ],
        )
        .await
        .unwrap();

    let providers = vec![provider_spec(
        "alpha",
        "Alpha",
        "al",
        NativeViewLayout::CreatorWorks,
        false,
    )];
    let views = library.views_with_providers(&providers).unwrap();
    let native_id = ViewRef {
        id: NATIVE_VIEW.into(),
        version: presets::VIEW_VERSION,
    };
    let plan = views.open(&native_id).await.unwrap();
    let root_entries = views
        .materialize_directory(&plan.definition.identity, &plan.root, &plan.generation, 128)
        .await
        .unwrap();

    let alpha_dir = root_entries
        .iter()
        .find_map(|e| match &e.target {
            ViewTarget::Directory { key } if e.name == "Alpha" => Some(key.clone()),
            _ => None,
        })
        .expect("Alpha provider directory must exist");
    let unreg_entry = root_entries
        .iter()
        .find(|e| e.name == "unreg")
        .expect("unreg provider directory must exist");
    assert_eq!(
        unreg_entry.mtime_ns,
        Some(june_2_mtime),
        "property-grouped batched mtime in Asia/Shanghai must resolve 1988-06-01T15:30:00Z to June 2"
    );

    let creators = views
        .materialize_directory(&plan.definition.identity, &alpha_dir, &plan.generation, 128)
        .await
        .unwrap();
    let batched_creator = creators
        .iter()
        .find(|e| e.name == "Batched Creator")
        .unwrap();
    let fallback_creator = creators
        .iter()
        .find(|e| e.name == "Fallback Creator")
        .unwrap();
    assert_eq!(
        batched_creator.mtime_ns,
        Some(june_2_mtime),
        "batched relation group mtime must match historical Asia/Shanghai DST June 2"
    );
    assert_eq!(
        fallback_creator.mtime_ns,
        Some(june_2_mtime),
        "non-batched Tier 2 calendar probe must match June 2"
    );
    assert_eq!(
        batched_creator.mtime_ns, fallback_creator.mtime_ns,
        "batched and non-batched group mtimes must be identical"
    );

    // Explicit fixed UTC+8 policy must preserve fixed-offset semantics (June 1).
    let mut fixed_def = presets::native_with_providers(&providers);
    fixed_def.identity.id = "fixture:native:fixed8".into();
    fixed_def.dates.group_tz = DateTimeZone::Fixed { seconds: 8 * 3600 };
    let fixed_views = Views::new(
        &library,
        presets::registry().unwrap(),
        vec![fixed_def.clone()],
    )
    .unwrap();
    let fixed_plan = fixed_views.open(&fixed_def.identity).await.unwrap();
    let fixed_root = fixed_views
        .materialize_directory(
            &fixed_plan.definition.identity,
            &fixed_plan.root,
            &fixed_plan.generation,
            128,
        )
        .await
        .unwrap();
    let fixed_alpha = fixed_root
        .iter()
        .find_map(|e| match &e.target {
            ViewTarget::Directory { key } if e.name == "Alpha" => Some(key.clone()),
            _ => None,
        })
        .unwrap();
    let fixed_creators = fixed_views
        .materialize_directory(
            &fixed_plan.definition.identity,
            &fixed_alpha,
            &fixed_plan.generation,
            128,
        )
        .await
        .unwrap();
    let fixed_batched = fixed_creators
        .iter()
        .find(|e| e.name == "Batched Creator")
        .unwrap();
    let fixed_fallback = fixed_creators
        .iter()
        .find(|e| e.name == "Fallback Creator")
        .unwrap();
    assert_eq!(fixed_batched.mtime_ns, Some(june_1_mtime));
    assert_eq!(fixed_fallback.mtime_ns, Some(june_1_mtime));

    drop(library);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn objects_multi_page_first_links_merge_prevents_false_unchanged_and_fails_closed_on_overflow()
 {
    let temp = tempfile::tempdir().unwrap();
    let db = format!(
        "sqlite:{}",
        temp.path().join("objects-multipage.db").display()
    );
    let owner = Owner::open(&db).await.unwrap();
    let library = Library::new(Client::direct(Arc::clone(&owner)), "objects-multipage");
    let mut open_schema = weft_core::items::schema::SchemaSet::new("fixture:objects:mp:v1");
    for prop in [
        TimeField::FirstImport.property(),
        TimeField::FirstImport.civil_property(),
    ] {
        open_schema.property(
            prop,
            weft_core::items::ItemSchemaValueType::Integer,
            weft_core::items::ItemSchemaCardinality::One,
            true,
        );
    }
    Client::direct(Arc::clone(&owner))
        .item_apply(open_schema.command(library.space()).unwrap())
        .await
        .unwrap();
    library.view_store().initialize().await.unwrap();

    // Seed:
    // - `f_new`: untyped File with 0 incoming edges (NOT visible at v0).
    // - `f_existing`: untyped File already linked to `a0` (ALREADY visible at v0).
    let seed = library
        .apply(
            "seed-mp".into(),
            None,
            vec![
                ItemMutation::Create {
                    temp_id: "f_new".into(),
                    kind: ItemContentKind::File,
                    types: Vec::new(),
                    title: "new-untyped.jpg".into(),
                    properties: ItemProperties::new(),
                    file: Some(file_payload(9101, "image/jpeg")),
                },
                ItemMutation::Create {
                    temp_id: "a0".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![ARTIFACT_TYPE.into()],
                    title: "a0".into(),
                    properties: ItemProperties::new(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "f_existing".into(),
                    kind: ItemContentKind::File,
                    types: Vec::new(),
                    title: "existing-untyped.jpg".into(),
                    properties: ItemProperties::new(),
                    file: Some(file_payload(9102, "image/jpeg")),
                },
                link(
                    "e0",
                    ItemRef::Temp("a0".into()),
                    ItemRef::Temp("f_existing".into()),
                    ARTIFACT_FILE_RELATION,
                    [(MEDIA_ROLE.into(), "primary".into())].into(),
                ),
            ],
        )
        .await
        .unwrap();
    let f_new = seed.created_items["f_new"].clone();
    let f_existing = seed.created_items["f_existing"].clone();

    let (base_plan, mut tracked) = materialize_objects(&library).await;
    assert!(!tracked.contains_key(&f_new));
    assert!(tracked.contains_key(&f_existing));
    let v0 = ItemReadVersion::from(&library.state().await.unwrap());

    // Summary page 1 (v0 -> v1): Artifact A1 links to `f_new` and `f_existing`.
    library
        .apply(
            "page-1".into(),
            None,
            vec![
                ItemMutation::Create {
                    temp_id: "a1".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![ARTIFACT_TYPE.into()],
                    title: "a1".into(),
                    properties: ItemProperties::new(),
                    file: None,
                },
                link(
                    "e1-new",
                    ItemRef::Temp("a1".into()),
                    ItemRef::Id(f_new.clone()),
                    ARTIFACT_FILE_RELATION,
                    [(MEDIA_ROLE.into(), "primary".into())].into(),
                ),
                link(
                    "e1-ex",
                    ItemRef::Temp("a1".into()),
                    ItemRef::Id(f_existing.clone()),
                    ARTIFACT_FILE_RELATION,
                    [(MEDIA_ROLE.into(), "primary".into())].into(),
                ),
            ],
        )
        .await
        .unwrap();
    let v1 = ItemReadVersion::from(&library.state().await.unwrap());
    let s1 = change_summary(&owner, &library, &v0, &v1).await;

    // Summary page 2 (v1 -> v2): Artifact A2 ALSO links to `f_new` and `f_existing`.
    library
        .apply(
            "page-2".into(),
            None,
            vec![
                ItemMutation::Create {
                    temp_id: "a2".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![ARTIFACT_TYPE.into()],
                    title: "a2".into(),
                    properties: ItemProperties::new(),
                    file: None,
                },
                link(
                    "e2-new",
                    ItemRef::Temp("a2".into()),
                    ItemRef::Id(f_new.clone()),
                    ARTIFACT_FILE_RELATION,
                    [(MEDIA_ROLE.into(), "primary".into())].into(),
                ),
                link(
                    "e2-ex",
                    ItemRef::Temp("a2".into()),
                    ItemRef::Id(f_existing.clone()),
                    ARTIFACT_FILE_RELATION,
                    [(MEDIA_ROLE.into(), "primary".into())].into(),
                ),
            ],
        )
        .await
        .unwrap();
    let v2 = ItemReadVersion::from(&library.state().await.unwrap());
    let s2 = change_summary(&owner, &library, &v1, &v2).await;

    // Looking only at page 1 would mistake the new parent from page 2 for
    // an unaffected live edge and miss `f_new`.
    let page1_only = base_plan
        .objects_change_candidates(&base_plan.root, &s1)
        .expect("page 1 candidates");
    let page1_at_v2 = owner
        .storage({
            let space = library.space();
            let plan_c = base_plan.clone();
            let root_c = base_plan.root.clone();
            let v2_c = v2.clone();
            let p1_c = page1_only.clone();
            move |store| {
                Box::pin(async move {
                    localize_objects_refresh_candidates(
                        store, &space, &v2_c, &plan_c, &root_c, &p1_c,
                    )
                    .await
                    .map_err(|e| weft_core::ConnectError::internal(format!("{e:?}")))
                })
            }
        })
        .await
        .unwrap();
    assert!(
        matches!(page1_at_v2, ObjectsRefreshPlan::Unchanged { .. }),
        "unmerged page 1 at v2 illustrates the bug by returning Unchanged, got {page1_at_v2:?}"
    );

    let mut merged = page1_only;
    let page2 = base_plan
        .objects_change_candidates(&base_plan.root, &s2)
        .expect("page 2 candidates");
    assert!(merged.merge(page2));
    assert_eq!(
        merged.direct_targets,
        BTreeSet::from([f_new.clone(), f_existing.clone()])
    );
    assert_eq!(
        merged.edge_endpoint_ids,
        s1.edge_endpoint_ids
            .union(&s2.edge_endpoint_ids)
            .cloned()
            .collect()
    );

    let space = library.space();
    let plan_c = base_plan.clone();
    let root_c = base_plan.root.clone();
    let v2_c = v2.clone();
    let merged_c = merged.clone();
    let result = owner
        .storage(move |store| {
            Box::pin(async move {
                localize_objects_refresh_candidates(
                    store, &space, &v2_c, &plan_c, &root_c, &merged_c,
                )
                .await
                .map_err(|e| weft_core::ConnectError::internal(format!("{e:?}")))
            })
        })
        .await
        .unwrap();

    // `f_new` MUST appear in `present` (NOT falsely treated as `Unchanged`),
    // while `f_existing` (which had untouched pre-existing `a0`) stays excluded from `present`!
    match &result {
        ObjectsRefreshPlan::LocalTargets {
            present,
            removed_item_ids,
            recomputed_rows,
        } => {
            assert_eq!(*recomputed_rows, 2);
            assert!(removed_item_ids.is_empty());
            assert_eq!(present.len(), 1);
            assert_eq!(entry_item_id(&present[0]), f_new);
        }
        other => panic!("expected LocalTargets with f_new, got {other:?}"),
    }
    apply_objects_delta(&mut tracked, &result);
    assert_eq!(tracked, materialize_objects(&library).await.1);

    // Overflowing merge MUST return false, set `overflowed`, and fail closed to `Full`.
    let mut big = ObjectsChangeCandidates::default();
    let mut extra = ObjectsChangeCandidates::default();
    for i in 0..=MAX_CHANGE_SUMMARY_IDS {
        extra.direct_targets.insert(format!("id-{i}"));
    }
    assert!(!big.merge(extra));
    assert!(big.overflowed);
    let space = library.space();
    let plan_c = base_plan.clone();
    let root_c = base_plan.root.clone();
    let overflow_res = owner
        .storage(move |store| {
            Box::pin(async move {
                localize_objects_refresh_candidates(store, &space, &v2, &plan_c, &root_c, &big)
                    .await
                    .map_err(|e| weft_core::ConnectError::internal(format!("{e:?}")))
            })
        })
        .await
        .unwrap();
    assert_eq!(overflow_res, ObjectsRefreshPlan::Full);

    drop(library);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn native_year_flat_edge_only_shift_invalidates_old_2025_and_new_2024_years() {
    let temp = tempfile::tempdir().unwrap();
    let db = format!("sqlite:{}", temp.path().join("year-shift.db").display());
    let owner = Owner::open(&db).await.unwrap();
    let library = init_library(&owner, "year-shift").await;
    let providers = native_test_providers();

    let ts_2024_ms: i64 = 1_715_000_000_000; // 2024-05-06
    let ts_2025_ms: i64 = 1_746_500_000_000; // 2025-05-06

    // Seed under YearFlat provider `"gamma"`:
    // - `w_sib`: sibling 2025 Work (keeps 2025 directory alive after `w_shift` leaves!)
    // - `w_shift`: Work with NO unit date linked to `a_2025` (currently in 2025!)
    // - `a_2024`: existing unlinked Artifact with FirstImport in 2024
    let seed = library
        .apply(
            "seed-year-shift".into(),
            None,
            vec![
                ItemMutation::Create {
                    temp_id: "w_sib".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![WORK_TYPE.into()],
                    title: "Sibling 2025".into(),
                    properties: [
                        (SOURCE_PROVIDER.into(), "gamma".into()),
                        (TimeField::Published.property().into(), ts_2025_ms.into()),
                    ]
                    .into(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "w_shift".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![WORK_TYPE.into()],
                    title: "Shifting Work".into(),
                    properties: [(SOURCE_PROVIDER.into(), "gamma".into())].into(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "a_2025".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![ARTIFACT_TYPE.into()],
                    title: "Art 2025".into(),
                    properties: [(TimeField::FirstImport.property().into(), ts_2025_ms.into())]
                        .into(),
                    file: None,
                },
                link(
                    "e_2025",
                    ItemRef::Temp("w_shift".into()),
                    ItemRef::Temp("a_2025".into()),
                    WORK_ARTIFACT_RELATION,
                    ItemProperties::new(),
                ),
                ItemMutation::Create {
                    temp_id: "a_2024".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![ARTIFACT_TYPE.into()],
                    title: "Art 2024".into(),
                    properties: [(TimeField::FirstImport.property().into(), ts_2024_ms.into())]
                        .into(),
                    file: None,
                },
            ],
        )
        .await
        .unwrap();
    let w_shift = seed.created_items["w_shift"].clone();
    let a_2024 = seed.created_items["a_2024"].clone();

    let views = library.views_with_providers(&providers).unwrap();
    let native_id = ViewRef {
        id: NATIVE_VIEW.into(),
        version: presets::VIEW_VERSION,
    };
    let base_plan = views.open(&native_id).await.unwrap();
    let v0 = ItemReadVersion::from(&library.state().await.unwrap());

    // Capture prior ownership (`year == 2025`).
    let old_owner = owner
        .storage({
            let space = library.space();
            let ver = v0.clone();
            let plan = base_plan.clone();
            let ids = vec![w_shift.clone()];
            move |store| {
                Box::pin(async move {
                    read_native_work_ownership(store, &space, &ver, &plan, &ids)
                        .await
                        .map_err(|e| weft_core::ConnectError::internal(format!("{e:?}")))
                })
            }
        })
        .await
        .unwrap()
        .expect("prior YearFlat ownership must be readable");
    assert_eq!(old_owner[0].year, Some(DateGroupKey::Year { year: 2025 }));

    // Edge-only change: link existing `a_2024` to `w_shift` (ZERO date properties modified!).
    library
        .apply(
            "link-2024-art".into(),
            None,
            vec![link(
                "e_2024",
                ItemRef::Id(w_shift),
                ItemRef::Id(a_2024),
                WORK_ARTIFACT_RELATION,
                ItemProperties::new(),
            )],
        )
        .await
        .unwrap();
    let v1 = ItemReadVersion::from(&library.state().await.unwrap());
    let summary = change_summary(&owner, &library, &v0, &v1).await;

    // 1. Without prior ownership: must invalidate the entire `gamma` provider subtree
    // (NOT only 2024, which would leave `w_shift`'s stale leaf in reused 2025!),
    // while keeping unrelated providers (`alpha`, `beta`, `delta`, `epsilon`) untouched!
    let without_old = owner
        .storage({
            let space = library.space();
            let ver = v1.clone();
            let plan = base_plan.clone();
            let root = base_plan.root.clone();
            let summary = summary.clone();
            move |store| {
                Box::pin(async move {
                    localize_native_refresh(store, &space, &ver, &plan, &root, &summary, None)
                        .await
                        .map_err(|e| weft_core::ConnectError::internal(format!("{e:?}")))
                })
            }
        })
        .await
        .unwrap();
    let NativeRefreshPlan::Partial(p_no_old) = without_old else {
        panic!("expected provider-scoped Partial refresh, got {without_old:?}");
    };
    assert_eq!(
        directory_provider_ids(&p_no_old.dirty_directories),
        BTreeSet::from(["gamma".to_string()])
    );
    let gamma_provider_dir = p_no_old
        .dirty_directories
        .iter()
        .find(|d| d != &&base_plan.root)
        .unwrap();
    assert!(
        p_no_old.dirty_subtrees.contains(gamma_provider_dir),
        "unknown old year on edge-only shift must invalidate the full gamma provider subtree, got {:?}",
        p_no_old.dirty_subtrees
    );

    // 2. With prior ownership: invalidates BOTH old year (2025) AND new year (2024) precisely!
    let with_old = owner
        .storage({
            let space = library.space();
            let ver = v1;
            let plan = base_plan.clone();
            let root = base_plan.root.clone();
            move |store| {
                Box::pin(async move {
                    localize_native_refresh(
                        store,
                        &space,
                        &ver,
                        &plan,
                        &root,
                        &summary,
                        Some(&old_owner),
                    )
                    .await
                    .map_err(|e| weft_core::ConnectError::internal(format!("{e:?}")))
                })
            }
        })
        .await
        .unwrap();
    let NativeRefreshPlan::Partial(p_with_old) = with_old else {
        panic!("expected year-scoped Partial refresh with old ownership, got {with_old:?}");
    };
    assert_eq!(
        directory_provider_ids(&p_with_old.dirty_directories),
        BTreeSet::from(["gamma".to_string()])
    );
    let years: BTreeSet<i16> = directory_last_values(&p_with_old.dirty_subtrees)
        .into_iter()
        .filter_map(|v| match v {
            GroupValue::Date {
                key: DateGroupKey::Year { year },
            } => Some(year),
            _ => None,
        })
        .collect();
    assert_eq!(
        years,
        BTreeSet::from([2024, 2025]),
        "prior ownership must invalidate BOTH old 2025 and new 2024 year subtrees"
    );

    drop(library);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn native_work_dropping_trove_work_type_invalidates_old_bucket_or_falls_back_to_full() {
    let temp = tempfile::tempdir().unwrap();
    let db = format!("sqlite:{}", temp.path().join("drop-work-type.db").display());
    let owner = Owner::open(&db).await.unwrap();
    let library = init_library(&owner, "drop-work-type").await;
    let providers = native_test_providers();
    let ts_2025_ms: i64 = 1_746_500_000_000; // 2025-05-06

    let seed = library
        .apply(
            "seed-drop-type".into(),
            None,
            vec![
                // Case A: standalone YearFlat Work with ZERO edges (tests pure `RemoveType`).
                ItemMutation::Create {
                    temp_id: "work_gamma".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![WORK_TYPE.into(), TAG_TYPE.into()],
                    title: "Standalone Work Dropping Type".into(),
                    properties: [
                        (SOURCE_PROVIDER.into(), "gamma".into()),
                        (TimeField::Published.property().into(), ts_2025_ms.into()),
                    ]
                    .into(),
                    file: None,
                },
                // Case B: CreatorWorks Work linked to a creator (unlink + `RemoveType`).
                ItemMutation::Create {
                    temp_id: "creator".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![AUTHOR_TYPE.into()],
                    title: "Creator Alpha".into(),
                    properties: ItemProperties::new(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "work_alpha".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![WORK_TYPE.into(), TAG_TYPE.into()],
                    title: "Linked Work Dropping Type".into(),
                    properties: [(SOURCE_PROVIDER.into(), "alpha".into())].into(),
                    file: None,
                },
                link(
                    "edge",
                    ItemRef::Temp("creator".into()),
                    ItemRef::Temp("work_alpha".into()),
                    AUTHORED_RELATION,
                    [(ROLE_PROPERTY.into(), "creator".into())].into(),
                ),
            ],
        )
        .await
        .unwrap();
    let work_gamma = seed.created_items["work_gamma"].clone();
    let creator_id = seed.created_items["creator"].clone();
    let work_alpha = seed.created_items["work_alpha"].clone();
    let alpha_edge = seed.created_edges["edge"].clone();

    let views = library.views_with_providers(&providers).unwrap();
    let native_id = ViewRef {
        id: NATIVE_VIEW.into(),
        version: presets::VIEW_VERSION,
    };
    let base_plan = views.open(&native_id).await.unwrap();
    let v0 = ItemReadVersion::from(&library.state().await.unwrap());

    let old_gamma = owner
        .storage({
            let space = library.space();
            let ver = v0.clone();
            let plan = base_plan.clone();
            let ids = vec![work_gamma.clone()];
            move |store| {
                Box::pin(async move {
                    read_native_work_ownership(store, &space, &ver, &plan, &ids)
                        .await
                        .map_err(|e| weft_core::ConnectError::internal(format!("{e:?}")))
                })
            }
        })
        .await
        .unwrap()
        .expect("old gamma ownership must be readable before dropping trove:work");

    // Case A: pure `RemoveType` with ZERO edge mutations (`summary.edge_endpoint_ids` is empty).
    library
        .apply(
            "remove-work-type-pure".into(),
            None,
            vec![ItemMutation::RemoveType {
                item: ItemRef::Id(work_gamma),
                type_id: WORK_TYPE.into(),
            }],
        )
        .await
        .unwrap();
    let v1 = ItemReadVersion::from(&library.state().await.unwrap());
    let summary_pure = change_summary(&owner, &library, &v0, &v1).await;
    assert!(
        summary_pure.edge_endpoint_ids.is_empty(),
        "Case A must exercise pure RemoveType without edge endpoints"
    );

    // Without prior ownership: MUST fall back to `Full` (NEVER `Unchanged`!).
    let pure_without_old = owner
        .storage({
            let space = library.space();
            let ver = v1.clone();
            let plan = base_plan.clone();
            let root = base_plan.root.clone();
            let summary = summary_pure.clone();
            move |store| {
                Box::pin(async move {
                    localize_native_refresh(store, &space, &ver, &plan, &root, &summary, None)
                        .await
                        .map_err(|e| weft_core::ConnectError::internal(format!("{e:?}")))
                })
            }
        })
        .await
        .unwrap();
    assert_eq!(
        pure_without_old,
        NativeRefreshPlan::Full,
        "pure RemoveType(trove:work) without prior ownership must never return Unchanged"
    );

    // With prior ownership: invalidates old `gamma/2025` bucket cleanly as `Partial`!
    let pure_with_old = owner
        .storage({
            let space = library.space();
            let ver = v1.clone();
            let plan = base_plan.clone();
            let root = base_plan.root.clone();
            move |store| {
                Box::pin(async move {
                    localize_native_refresh(
                        store,
                        &space,
                        &ver,
                        &plan,
                        &root,
                        &summary_pure,
                        Some(&old_gamma),
                    )
                    .await
                    .map_err(|e| weft_core::ConnectError::internal(format!("{e:?}")))
                })
            }
        })
        .await
        .unwrap();
    let NativeRefreshPlan::Partial(p_gamma) = pure_with_old else {
        panic!(
            "expected Partial refresh invalidating old gamma/2025 bucket, got {pure_with_old:?}"
        );
    };
    assert_eq!(
        directory_provider_ids(&p_gamma.dirty_directories),
        BTreeSet::from(["gamma".to_string()])
    );
    assert_eq!(
        directory_last_values(&p_gamma.dirty_subtrees),
        vec![GroupValue::Date {
            key: DateGroupKey::Year { year: 2025 },
        }]
    );

    // Case B: CreatorWorks Work unlinks `authored` edge and drops `trove:work`.
    let old_alpha = owner
        .storage({
            let space = library.space();
            let ver = v1.clone();
            let plan = base_plan.clone();
            let ids = vec![work_alpha.clone()];
            move |store| {
                Box::pin(async move {
                    read_native_work_ownership(store, &space, &ver, &plan, &ids)
                        .await
                        .map_err(|e| weft_core::ConnectError::internal(format!("{e:?}")))
                })
            }
        })
        .await
        .unwrap()
        .expect("old alpha ownership must be readable before dropping trove:work");

    library
        .apply(
            "remove-work-type-linked".into(),
            None,
            vec![
                ItemMutation::Unlink {
                    edge_id: alpha_edge,
                },
                ItemMutation::RemoveType {
                    item: ItemRef::Id(work_alpha),
                    type_id: WORK_TYPE.into(),
                },
            ],
        )
        .await
        .unwrap();
    let v2 = ItemReadVersion::from(&library.state().await.unwrap());
    let summary_linked = change_summary(&owner, &library, &v1, &v2).await;

    let linked_without_old = owner
        .storage({
            let space = library.space();
            let ver = v2.clone();
            let plan = base_plan.clone();
            let root = base_plan.root.clone();
            let summary = summary_linked.clone();
            move |store| {
                Box::pin(async move {
                    localize_native_refresh(store, &space, &ver, &plan, &root, &summary, None)
                        .await
                        .map_err(|e| weft_core::ConnectError::internal(format!("{e:?}")))
                })
            }
        })
        .await
        .unwrap();
    assert_eq!(
        linked_without_old,
        NativeRefreshPlan::Full,
        "dropping trove:work on a linked creator work without prior ownership must fall back to Full"
    );

    let linked_with_old = owner
        .storage({
            let space = library.space();
            let ver = v2;
            let plan = base_plan.clone();
            let root = base_plan.root.clone();
            move |store| {
                Box::pin(async move {
                    localize_native_refresh(
                        store,
                        &space,
                        &ver,
                        &plan,
                        &root,
                        &summary_linked,
                        Some(&old_alpha),
                    )
                    .await
                    .map_err(|e| weft_core::ConnectError::internal(format!("{e:?}")))
                })
            }
        })
        .await
        .unwrap();
    let NativeRefreshPlan::Partial(p_alpha) = linked_with_old else {
        panic!(
            "expected Partial refresh invalidating old alpha/creator bucket, got {linked_with_old:?}"
        );
    };
    assert_eq!(
        directory_provider_ids(&p_alpha.dirty_directories),
        BTreeSet::from(["alpha".to_string()])
    );
    assert_eq!(
        directory_last_values(&p_alpha.dirty_subtrees),
        vec![GroupValue::Item { id: creator_id }]
    );

    drop(library);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn canonical_provider_order_matches_digests_branch_listing_and_cursors_across_ab_and_ba() {
    let temp = tempfile::tempdir().unwrap();
    let db = format!(
        "sqlite:{}",
        temp.path().join("canonical-providers.db").display()
    );
    let owner = Owner::open(&db).await.unwrap();
    let library = init_library(&owner, "canonical-providers").await;

    let alpha = provider_spec("alpha", "Alpha", "al", NativeViewLayout::CreatorWorks, true);
    let beta = provider_spec("beta", "Beta", "bt", NativeViewLayout::YearFlat, true);

    let views_ab = library
        .views_with_providers(&[alpha.clone(), beta.clone()])
        .unwrap();
    let views_ba = library
        .views_with_providers(&[beta.clone(), alpha.clone()])
        .unwrap();

    // Both `native` and `date-type` must produce identical definitions, digests,
    // branch listing orders, and continuation cursors regardless of `[A, B]` vs `[B, A]`!
    let native_id = ViewRef {
        id: NATIVE_VIEW.into(),
        version: presets::VIEW_VERSION,
    };
    let plan_ab = views_ab.open(&native_id).await.unwrap();
    let plan_ba = views_ba.open(&native_id).await.unwrap();
    assert_eq!(plan_ab.definition, plan_ba.definition);
    assert_eq!(plan_ab.generation.plan, plan_ba.generation.plan);
    assert_eq!(
        plan_ab.derived_plan_digest(1, &plan_ab.root).unwrap(),
        plan_ba.derived_plan_digest(1, &plan_ba.root).unwrap()
    );

    let date_id = ViewRef {
        id: DATE_TYPE_VIEW.into(),
        version: presets::DATE_TYPE_VIEW_VERSION,
    };
    let date_ab = views_ab.open(&date_id).await.unwrap();
    let date_ba = views_ba.open(&date_id).await.unwrap();
    assert_eq!(date_ab.definition, date_ba.definition);
    assert_eq!(date_ab.generation.plan, date_ba.generation.plan);
    assert_eq!(
        date_ab.derived_plan_digest(1, &date_ab.root).unwrap(),
        date_ba.derived_plan_digest(1, &date_ba.root).unwrap()
    );

    // Page `native` root with `limit = 1` across both views: assert identical order AND cursors!
    let mut names_ab = Vec::new();
    let mut cursors_ab = Vec::new();
    let mut after = String::new();
    loop {
        let page = views_ab
            .page(ViewPageRequest {
                view: native_id.clone(),
                directory: plan_ab.root.clone(),
                generation: Some(plan_ab.generation.clone()),
                after: after.clone(),
                limit: 1,
            })
            .await
            .unwrap();
        names_ab.extend(page.entries.into_iter().map(|e| e.name));
        cursors_ab.push(page.through.clone());
        if !page.has_more {
            break;
        }
        after = page.through;
    }

    let mut names_ba = Vec::new();
    let mut cursors_ba = Vec::new();
    let mut after = String::new();
    loop {
        let page = views_ba
            .page(ViewPageRequest {
                view: native_id.clone(),
                directory: plan_ba.root.clone(),
                generation: Some(plan_ba.generation.clone()),
                after: after.clone(),
                limit: 1,
            })
            .await
            .unwrap();
        names_ba.extend(page.entries.into_iter().map(|e| e.name));
        cursors_ba.push(page.through.clone());
        if !page.has_more {
            break;
        }
        after = page.through;
    }

    assert_eq!(names_ab, vec!["Alpha", "Beta", "local"]);
    assert_eq!(names_ab, names_ba);
    assert_eq!(cursors_ab, cursors_ba);

    // A manually mutated non-canonical branch tree `[Beta, Alpha, local]` MUST produce a
    // distinct plan digest so one digest can never identify two different branch orders!
    let mut non_canonical_def = plan_ab.definition.clone();
    if let Operation::Branch {
        branches: root_b, ..
    } = &mut non_canonical_def.tree.operation
        && let Operation::Branch {
            branches: prov_b, ..
        } = &mut root_b[0].next.operation
    {
        prov_b.swap(0, 1);
    }
    let state = library.state().await.unwrap();
    let non_canonical_plan =
        ViewPlan::new(non_canonical_def, &presets::registry().unwrap(), &state).unwrap();
    assert_ne!(
        non_canonical_plan.generation.plan, plan_ab.generation.plan,
        "different branch listing order must never share a plan digest"
    );
    assert_ne!(
        non_canonical_plan
            .derived_plan_digest(1, &non_canonical_plan.root)
            .unwrap(),
        plan_ab.derived_plan_digest(1, &plan_ab.root).unwrap()
    );

    drop(library);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn channel_date_flat_created_days_match_browse_and_wider_changes_win() {
    let temp = tempfile::tempdir().unwrap();
    let db = format!("sqlite:{}", temp.path().join("channel-days.db").display());
    let owner = Owner::open(&db).await.unwrap();
    let library = init_library(&owner, "channel-days").await;
    let views = library
        .views_with_providers(&native_test_providers())
        .unwrap();
    let native = ViewRef {
        id: NATIVE_VIEW.into(),
        version: presets::VIEW_VERSION,
    };
    let collection = library
        .apply(
            "channel".into(),
            None,
            vec![ItemMutation::Create {
                temp_id: "channel".into(),
                kind: ItemContentKind::Metadata,
                types: vec![COLLECTION_TYPE.into()],
                title: "Channel".into(),
                properties: ItemProperties::new(),
                file: None,
            }],
        )
        .await
        .unwrap()
        .created_items["channel"]
        .clone();
    let episode = |id: &str, dates: &[(&str, i64)]| {
        let mut properties = ItemProperties::new();
        properties.insert(SOURCE_PROVIDER.into(), "delta".into());
        for &(field, value) in dates {
            properties.insert(field.into(), value.into());
        }
        [
            ItemMutation::Create {
                temp_id: id.into(),
                kind: ItemContentKind::Metadata,
                types: vec![WORK_TYPE.into()],
                title: id.into(),
                properties,
                file: None,
            },
            link(
                format!("edge-{id}"),
                ItemRef::Id(collection.clone()),
                ItemRef::Temp(id.into()),
                IN_COLLECTION_RELATION,
                ItemProperties::new(),
            ),
        ]
    };
    let localize = |from: ItemReadVersion,
                    old: Vec<trove_core::library::views::NativeWorkOwnership>| {
        let owner = owner.clone();
        let library = &library;
        let views = &views;
        let native = &native;
        async move {
            let plan = views.open(native).await.unwrap();
            let space = library.space();
            let to = ItemReadVersion::from(&library.state().await.unwrap());
            let summary = change_summary(&owner, library, &from, &to).await;
            let refresh = owner
                .storage(move |store| {
                    Box::pin(async move {
                        localize_native_refresh(
                            store,
                            &space,
                            &to,
                            &plan,
                            &plan.root,
                            &summary,
                            (!old.is_empty()).then_some(old.as_slice()),
                        )
                        .await
                        .map_err(|e| weft_core::ConnectError::internal(format!("{e:?}")))
                    })
                })
                .await
                .unwrap();
            let NativeRefreshPlan::Partial(partitions) = refresh else {
                panic!("expected a partial channel refresh");
            };
            partitions
        }
    };
    let published = TimeField::Published;
    let created = TimeField::ContentCreated;
    // The instant is June 2 in Shanghai's historical summer time. The civil
    // value outranks a lower-priority instant and stays in its own calendar.
    let before = ItemReadVersion::from(&library.state().await.unwrap());
    let added = library
        .apply(
            "episodes".into(),
            None,
            [
                episode(
                    "summer",
                    &[
                        (published.property(), 581_182_200_000),
                        (published.civil_property(), 0),
                    ],
                ),
                episode(
                    "civil",
                    &[(published.civil_property(), 1), (created.property(), 0)],
                ),
                episode("same", &[(created.civil_property(), 1)]),
                episode("instant", &[(created.property(), 0)]),
                // A live collection excludes the creator arm even when both
                // relationships exist on a newly created Work.
                [
                    ItemMutation::Create {
                        temp_id: "author".into(),
                        kind: ItemContentKind::Metadata,
                        types: vec![AUTHOR_TYPE.into()],
                        title: "Author".into(),
                        properties: ItemProperties::new(),
                        file: None,
                    },
                    link(
                        "author-edge",
                        ItemRef::Temp("author".into()),
                        ItemRef::Temp("same".into()),
                        AUTHORED_RELATION,
                        [(ROLE_PROPERTY.into(), "creator".into())].into(),
                    ),
                ],
            ]
            .into_iter()
            .flatten()
            .collect(),
        )
        .await
        .unwrap();
    let scoped = localize(before, vec![]).await;
    assert_eq!(scoped.dirty_directories.len(), 3);
    let channel = scoped
        .dirty_directories
        .iter()
        .find(|dir| {
            matches!(
                dir.groups.last().map(|g| &g.value),
                Some(GroupValue::Item { id }) if id == &collection
            )
        })
        .unwrap();
    let plan = views.open(&native).await.unwrap();
    let days = views
        .materialize_directory(&native, channel, &plan.generation, 16)
        .await
        .unwrap();
    assert_eq!(
        days.iter().map(|d| d.name.as_str()).collect::<Vec<_>>(),
        ["1988-06-02", "1970-01-02", "1970-01-01"]
    );
    assert_eq!(scoped.dirty_subtrees.len(), days.len());
    for day in &days {
        let ViewTarget::Directory { key } = &day.target else {
            panic!("expected day")
        };
        assert!(scoped.dirty_subtrees.contains(key));
    }

    // An unknown Work in the same summary prevents narrowing the channel.
    let before = ItemReadVersion::from(&library.state().await.unwrap());
    library
        .apply(
            "unknown".into(),
            None,
            [
                episode("dated", &[(published.property(), 0)]),
                episode("undated", &[]),
            ]
            .into_iter()
            .flatten()
            .collect(),
        )
        .await
        .unwrap();
    assert_eq!(
        localize(before, vec![]).await.dirty_subtrees,
        vec![channel.clone()]
    );

    // A pre-existing Work changing dates must also evict the previous day.
    let old_work = &added.created_items["summer"];
    let ViewTarget::Directory { key } = &days[0].target else {
        unreachable!()
    };
    let previous = plan.native_ownership_from_parent(old_work, key).unwrap();
    let before = ItemReadVersion::from(&library.state().await.unwrap());
    let mut changes = Vec::from(episode("new", &[(published.property(), 0)]));
    changes.push(ItemMutation::SetProperty {
        item: ItemRef::Id(old_work.clone()),
        key: published.property().into(),
        value: Some(0.into()),
    });
    library.apply("mixed".into(), None, changes).await.unwrap();
    assert_eq!(
        localize(before, vec![previous]).await.dirty_subtrees,
        vec![channel.clone()]
    );
    drop(library);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn channel_date_flat_unlinking_collection_or_changing_author_role_refreshes_provider_subtree()
{
    let temp = tempfile::tempdir().unwrap();
    let db = format!(
        "sqlite:{}",
        temp.path().join("channel-unowned.db").display()
    );
    let owner = Owner::open(&db).await.unwrap();
    let library = init_library(&owner, "channel-unowned").await;
    let providers = native_test_providers();
    let views = library.views_with_providers(&providers).unwrap();
    let native_id = ViewRef {
        id: NATIVE_VIEW.into(),
        version: presets::VIEW_VERSION,
    };

    let seed = library
        .apply(
            "seed-channel-unowned".into(),
            None,
            vec![
                ItemMutation::Create {
                    temp_id: "col".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![COLLECTION_TYPE.into()],
                    title: "Channel A".into(),
                    properties: [(SOURCE_PROVIDER.into(), serde_json::json!("delta"))].into(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "auth".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![AUTHOR_TYPE.into()],
                    title: "Author A".into(),
                    properties: [(SOURCE_PROVIDER.into(), serde_json::json!("delta"))].into(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "w_col".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![WORK_TYPE.into()],
                    title: "Work In Col".into(),
                    properties: [
                        (SOURCE_PROVIDER.into(), serde_json::json!("delta")),
                        (
                            "trove:published_at_ms".into(),
                            serde_json::json!(1_746_057_600_000i64),
                        ),
                    ]
                    .into(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "w_auth".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![WORK_TYPE.into()],
                    title: "Work By Auth".into(),
                    properties: [
                        (SOURCE_PROVIDER.into(), serde_json::json!("delta")),
                        (
                            "trove:published_at_ms".into(),
                            serde_json::json!(1_746_057_600_000i64),
                        ),
                    ]
                    .into(),
                    file: None,
                },
                link(
                    "e_col",
                    ItemRef::Temp("col".into()),
                    ItemRef::Temp("w_col".into()),
                    IN_COLLECTION_RELATION,
                    ItemProperties::new(),
                ),
                link(
                    "e_auth",
                    ItemRef::Temp("auth".into()),
                    ItemRef::Temp("w_auth".into()),
                    AUTHORED_RELATION,
                    [(ROLE_PROPERTY.into(), serde_json::json!("creator"))].into(),
                ),
            ],
        )
        .await
        .unwrap();
    let e_col = seed.created_edges["e_col"].clone();
    let e_auth = seed.created_edges["e_auth"].clone();
    let base_plan = views.open(&native_id).await.unwrap();
    let v0 = ItemReadVersion::from(&library.state().await.unwrap());

    let localize = |from: ItemReadVersion, to: ItemReadVersion| {
        let owner = Arc::clone(&owner);
        let space = library.space();
        let plan = base_plan.clone();
        let root = base_plan.root.clone();
        async move {
            let delta = owner
                .storage({
                    let space = space.clone();
                    let from = from.clone();
                    let to = to.clone();
                    move |store| {
                        Box::pin(async move {
                            store
                                .item_change_summary(&space, &from, &to)
                                .await
                                .map_err(|e| weft_core::ConnectError::internal(format!("{e:?}")))
                        })
                    }
                })
                .await
                .unwrap();
            let ItemChangeDelta::Summary(summary) = delta else {
                panic!("expected bounded summary, got {delta:?}");
            };
            owner
                .storage(move |store| {
                    Box::pin(async move {
                        localize_native_refresh(store, &space, &to, &plan, &root, &summary, None)
                            .await
                            .map_err(|e| weft_core::ConnectError::internal(format!("{e:?}")))
                    })
                })
                .await
                .unwrap()
        }
    };

    // 1. Unlink last collection edge -> Work moves into provider unowned day bucket.
    library
        .apply(
            "unlink-last-col".into(),
            None,
            vec![ItemMutation::Unlink { edge_id: e_col }],
        )
        .await
        .unwrap();
    let v1 = ItemReadVersion::from(&library.state().await.unwrap());
    let NativeRefreshPlan::Partial(p1) = localize(v0, v1.clone()).await else {
        panic!("expected Partial refresh when unlinking ChannelDateFlat collection");
    };
    assert!(
        p1.dirty_subtrees.iter().any(|d| matches!(
            d.groups.last().map(|g| &g.value),
            Some(GroupValue::Branch { id }) if id == "delta"
        )),
        "unlinking last collection must dirty the provider subtree for unowned day buckets: {:?}",
        p1.dirty_subtrees
    );

    // 2. Edit last authored edge role away from `creator` -> Work moves into unowned day bucket.
    library
        .apply(
            "edit-author-role".into(),
            None,
            vec![ItemMutation::EditEdgeProperties {
                edge_id: e_auth,
                mutations: vec![weft_core::items::ItemPropertyMutation::MapSet {
                    path: vec![],
                    key: ROLE_PROPERTY.into(),
                    value: weft_core::items::ItemPropertyValue::Atomic(serde_json::json!("guest")),
                }],
            }],
        )
        .await
        .unwrap();
    let v2 = ItemReadVersion::from(&library.state().await.unwrap());
    let NativeRefreshPlan::Partial(p2) = localize(v1, v2).await else {
        panic!("expected Partial refresh when editing ChannelDateFlat author role");
    };
    assert!(
        p2.dirty_subtrees.iter().any(|d| matches!(
            d.groups.last().map(|g| &g.value),
            Some(GroupValue::Branch { id }) if id == "delta"
        )),
        "changing last authored role must dirty the provider subtree for unowned day buckets: {:?}",
        p2.dirty_subtrees
    );

    drop(library);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn native_two_phase_file_promotion_stays_partial_while_existing_work_provider_edit_falls_back_to_full()
 {
    let temp = tempfile::tempdir().unwrap();
    let db = format!(
        "sqlite:{}",
        temp.path().join("native-two-phase.db").display()
    );
    let owner = Owner::open(&db).await.unwrap();
    let library = init_library(&owner, "native-two-phase").await;
    let providers = native_test_providers();
    let views = library.views_with_providers(&providers).unwrap();
    let native_id = ViewRef {
        id: NATIVE_VIEW.into(),
        version: presets::VIEW_VERSION,
    };

    // Seed existing creator + Phase 1 staged untyped file item (mirroring live subscription ingest).
    let phase1 = library
        .apply(
            "phase1-staged-file".into(),
            None,
            vec![
                ItemMutation::Create {
                    temp_id: "creator".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![AUTHOR_TYPE.into()],
                    title: "Channel One".into(),
                    properties: ItemProperties::new(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "raw_file".into(),
                    kind: ItemContentKind::File,
                    types: vec![],
                    title: "clip.mp4".into(),
                    properties: ItemProperties::new(),
                    file: Some(file_payload(1, "video/mp4")),
                },
            ],
        )
        .await
        .unwrap();
    let creator_id = phase1.created_items["creator"].clone();
    let raw_file_id = phase1.created_items["raw_file"].clone();
    let base_plan = views.open(&native_id).await.unwrap();
    let v1 = ItemReadVersion::from(&library.state().await.unwrap());

    let localize = |from: ItemReadVersion, to: ItemReadVersion| {
        let owner = Arc::clone(&owner);
        let space = library.space();
        let plan = base_plan.clone();
        let root = base_plan.root.clone();
        async move {
            let delta = owner
                .storage({
                    let space = space.clone();
                    let from = from.clone();
                    let to = to.clone();
                    move |store| {
                        Box::pin(async move {
                            store
                                .item_change_summary(&space, &from, &to)
                                .await
                                .map_err(|e| weft_core::ConnectError::internal(format!("{e:?}")))
                        })
                    }
                })
                .await
                .unwrap();
            let ItemChangeDelta::Summary(summary) = delta else {
                panic!("expected bounded summary, got {delta:?}");
            };
            owner
                .storage(move |store| {
                    Box::pin(async move {
                        localize_native_refresh(store, &space, &to, &plan, &root, &summary, None)
                            .await
                            .map_err(|e| weft_core::ConnectError::internal(format!("{e:?}")))
                    })
                })
                .await
                .unwrap()
        }
    };

    // Phase 2: promote the existing raw file to `trove:file` while creating brand-new Work + Artifact
    // with `trove:source_provider`. Must localize strictly to Partial (provider delta / creator_id).
    let phase2 = library
        .apply(
            "phase2-publish-work".into(),
            None,
            vec![
                ItemMutation::AddType {
                    item: ItemRef::Id(raw_file_id.clone()),
                    type_id: trove_core::library::catalog::FILE_TYPE.into(),
                },
                ItemMutation::EditProperties {
                    item: ItemRef::Id(raw_file_id.clone()),
                    mutations: vec![weft_core::items::ItemPropertyMutation::MapSet {
                        path: vec![],
                        key: SOURCE_PROVIDER.into(),
                        value: weft_core::items::ItemPropertyValue::Atomic(serde_json::json!(
                            "delta"
                        )),
                    }],
                },
                ItemMutation::Create {
                    temp_id: "work".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![WORK_TYPE.into()],
                    title: "New Live Clip".into(),
                    properties: [(SOURCE_PROVIDER.into(), "delta".into())].into(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "artifact".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![ARTIFACT_TYPE.into()],
                    title: "clip.mp4".into(),
                    properties: ItemProperties::new(),
                    file: None,
                },
                link(
                    "e_auth",
                    ItemRef::Id(creator_id.clone()),
                    ItemRef::Temp("work".into()),
                    AUTHORED_RELATION,
                    [(ROLE_PROPERTY.into(), "creator".into())].into(),
                ),
                link(
                    "e_art",
                    ItemRef::Temp("work".into()),
                    ItemRef::Temp("artifact".into()),
                    WORK_ARTIFACT_RELATION,
                    ItemProperties::new(),
                ),
                link(
                    "e_file",
                    ItemRef::Temp("artifact".into()),
                    ItemRef::Id(raw_file_id),
                    ARTIFACT_FILE_RELATION,
                    ItemProperties::new(),
                ),
            ],
        )
        .await
        .unwrap();
    let work_id = phase2.created_items["work"].clone();
    let v2 = ItemReadVersion::from(&library.state().await.unwrap());
    let NativeRefreshPlan::Partial(p2) = localize(v1, v2.clone()).await else {
        panic!(
            "2-phase file promotion with new Work must stay Partial instead of falling back to Full"
        );
    };
    assert_eq!(
        directory_provider_ids(&p2.dirty_directories),
        BTreeSet::from(["delta".to_string()])
    );
    assert!(
        p2.dirty_subtrees.iter().any(|d| matches!(
            d.groups.last().map(|g| &g.value),
            Some(GroupValue::Item { id }) if id == &creator_id
        )),
        "expected creator subtree to be targeted: {:?}",
        p2.dirty_subtrees
    );

    // Editing `trove:source_provider` on an existing `trove:work` without `old_ownership` must still fail closed to Full.
    library
        .apply(
            "edit-existing-work-provider".into(),
            None,
            vec![ItemMutation::EditProperties {
                item: ItemRef::Id(work_id.clone()),
                mutations: vec![weft_core::items::ItemPropertyMutation::MapSet {
                    path: vec![],
                    key: SOURCE_PROVIDER.into(),
                    value: weft_core::items::ItemPropertyValue::Atomic(serde_json::json!(
                        "other-provider"
                    )),
                }],
            }],
        )
        .await
        .unwrap();
    let v3 = ItemReadVersion::from(&library.state().await.unwrap());
    assert!(
        matches!(localize(v2, v3.clone()).await, NativeRefreshPlan::Full),
        "editing source_provider on an existing Work without old_ownership must still fail closed to Full"
    );

    // Coalesced multi-commit transition removing `trove:work` (-> untyped) and then adding another type must still fail closed to Full.
    let e_auth = phase2.created_edges["e_auth"].clone();
    let e_art = phase2.created_edges["e_art"].clone();
    library
        .apply(
            "drop-work-type".into(),
            None,
            vec![
                ItemMutation::Unlink { edge_id: e_auth },
                ItemMutation::Unlink { edge_id: e_art },
                ItemMutation::RemoveType {
                    item: ItemRef::Id(work_id.clone()),
                    type_id: WORK_TYPE.into(),
                },
            ],
        )
        .await
        .unwrap();
    library
        .apply(
            "retype-as-tag".into(),
            None,
            vec![ItemMutation::AddType {
                item: ItemRef::Id(work_id),
                type_id: TAG_TYPE.into(),
            }],
        )
        .await
        .unwrap();
    let v4 = ItemReadVersion::from(&library.state().await.unwrap());
    assert!(
        matches!(localize(v3, v4).await, NativeRefreshPlan::Full),
        "coalesced Work->untyped->Tag transition without old_ownership must fail closed to Full"
    );

    drop(library);
    owner.close().await.unwrap();
}
