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
        DateGroupKey, DatePolicy, DateSourceReduce, DateSourceSelector, DateTimeZone,
        DateUnitSelector, DirectoryKey, EntryIdentity, GroupValue, MaterializeBudget, MemberOpen,
        MinimumDate, NativeRefreshPlan, NativeViewLayout, Node, ObjectsRefreshPlan, Operation,
        ProviderViewSpec, QueryRef, QueryRegistry, QuerySpec, ResultUnit, SavedPresetKind,
        ViewDefinition, ViewEntry, ViewPlan, ViewRef, ViewTarget, Views, localize_native_refresh,
        localize_objects_refresh,
        names::{NameTemplate, NameToken},
        presets::{self, DATE_TYPE_VIEW, NATIVE_VIEW},
        read_native_work_ownership, renderer_version_tag,
    },
};
use weft_core::{
    client::Client,
    items::{ItemChangeDelta, ItemChangeSummary, ItemReadVersion},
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
    library.saved_views().initialize().await.unwrap();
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
    library.saved_views().initialize().await.unwrap();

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
    let NativeRefreshPlan::Partial(p3) = localize(prev_ver.clone(), next_ver.clone(), None).await
    else {
        panic!("expected Partial refresh for work move across creators");
    };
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
    let old_owner = owner
        .storage({
            let space = library.space();
            let ver = prev_ver.clone();
            let plan = base_plan.clone();
            let ids = vec![w_a3.clone()];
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
        .expect("old ownership must be readable before mutation");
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

    let saved = library.saved_views();
    let native_id = saved
        .create(
            "save-native".into(),
            None,
            native_def.clone(),
            registry.compile(&native_def.query).unwrap(),
            true,
        )
        .await
        .unwrap()
        .created_items[trove_core::library::views::saved::CREATED_VIEW]
        .clone();
    let date_id = saved
        .create(
            "save-date".into(),
            None,
            date_def.clone(),
            registry.compile(&date_def.query).unwrap(),
            true,
        )
        .await
        .unwrap()
        .created_items[trove_core::library::views::saved::CREATED_VIEW]
        .clone();
    let objects_id = saved
        .create(
            "save-objects".into(),
            None,
            objects_def.clone(),
            objects_reg.compile(&objects_def.query).unwrap(),
            true,
        )
        .await
        .unwrap()
        .created_items[trove_core::library::views::saved::CREATED_VIEW]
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
    let custom_date_id = saved
        .create(
            "save-custom-date".into(),
            None,
            custom_date_def.clone(),
            registry.compile(&custom_date_def.query).unwrap(),
            true,
        )
        .await
        .unwrap()
        .created_items[trove_core::library::views::saved::CREATED_VIEW]
        .clone();

    assert_eq!(
        saved.get(native_id.clone()).await.unwrap().preset_kind(),
        Some(SavedPresetKind::Native)
    );
    assert_eq!(
        saved.get(date_id.clone()).await.unwrap().preset_kind(),
        Some(SavedPresetKind::DateType)
    );
    assert_eq!(
        saved
            .get(custom_date_id.clone())
            .await
            .unwrap()
            .preset_kind(),
        Some(SavedPresetKind::DateType)
    );
    assert_eq!(
        saved.get(objects_id.clone()).await.unwrap().preset_kind(),
        None
    );

    let before_state = library.state().await.unwrap();

    // Peer A (`[alpha_v1, beta_v1]`) vs Peer B (`[beta_v1, alpha_v1]`) produce identical digests
    // with ZERO CRDT writes!
    let native_peer_a = saved
        .open_with_runtime_providers(native_id.clone(), &[alpha_v1.clone(), beta_v1.clone()])
        .await
        .unwrap();
    let native_peer_b = saved
        .open_with_runtime_providers(native_id.clone(), &[beta_v1.clone(), alpha_v1.clone()])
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

    let date_v1_plan = saved
        .open_with_runtime_providers(date_id.clone(), &[alpha_v1.clone(), beta_v1.clone()])
        .await
        .unwrap();
    let objects_v1_plan = saved
        .open_with_runtime_providers(objects_id.clone(), &[alpha_v1.clone(), beta_v1.clone()])
        .await
        .unwrap();
    let custom_v1_plan = saved
        .open_with_runtime_providers(custom_date_id.clone(), &[alpha_v1.clone(), beta_v1.clone()])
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
    let native_v2_plan = saved
        .open_with_runtime_providers(native_id.clone(), &[beta_v1.clone(), alpha_v2.clone()])
        .await
        .unwrap();
    let date_v2_plan = saved
        .open_with_runtime_providers(date_id.clone(), &[beta_v1.clone(), alpha_v2.clone()])
        .await
        .unwrap();
    let objects_v2_plan = saved
        .open_with_runtime_providers(objects_id.clone(), &[beta_v1.clone(), alpha_v2.clone()])
        .await
        .unwrap();
    let custom_v2_plan = saved
        .open_with_runtime_providers(custom_date_id.clone(), &[beta_v1.clone(), alpha_v2.clone()])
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
        .saved_views()
        .open_with_runtime_providers(native_id, &[alpha_v2, beta_v1])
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
