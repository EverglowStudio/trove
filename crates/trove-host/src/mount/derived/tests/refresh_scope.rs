//! Exercise the product adapter at successive committed library heads.
use super::*;
use serde_json::json;
use std::collections::BTreeMap;
use trove_core::library::{catalog::WORK_TYPE, *};
use weft_core::items::{ItemSchemaCardinality, ItemSchemaValueType, schema::SchemaSet};
use weft_mount_catalog::DerivedRefresh;

fn item(name: &str, types: &[&str]) -> ItemMutation {
    ItemMutation::Create {
        temp_id: name.into(),
        title: name.into(),
        kind: ItemContentKind::Metadata,
        types: types.iter().map(|t| (*t).into()).collect(),
        properties: Default::default(),
        file: None,
    }
}
fn link(a: &str, b: &str, r: &str) -> ItemMutation {
    ItemMutation::Link {
        temp_id: uuid::Uuid::now_v7().to_string(),
        parent: ItemRef::Temp(a.into()),
        child: ItemRef::Temp(b.into()),
        relation: r.into(),
        types: vec![],
        name: String::new(),
        order: ItemOrderTarget::End,
        properties: Default::default(),
    }
}
fn name(token: NameToken) -> NameTemplate {
    NameTemplate {
        tokens: vec![token],
        separator: " ".into(),
    }
}
async fn apply(lib: &Library, changes: Vec<ItemMutation>) -> BTreeMap<String, String> {
    lib.apply(uuid::Uuid::now_v7().to_string(), None, changes)
        .await
        .unwrap()
        .created_items
}
async fn input(lib: &Library) -> DerivedInputVersion {
    DerivedInputVersion {
        space: lib.space(),
        version: (&lib.state().await.unwrap()).into(),
    }
}
async fn bind(lib: &Library, ns: &Namespace, rated: bool) -> DerivedBinding {
    let label = if rated { "rated" } else { "source" };
    let query = QueryRef {
        id: label.into(),
        version: 1,
    };
    let predicate = ItemFilter {
        types: vec![WORK_TYPE.into()],
        properties: if rated {
            vec![ItemPropertyFilter {
                path: vec!["test:rating".into()],
                operator: ItemPropertyOperator::Gte,
                value: ItemScalar::Integer(4),
            }]
        } else {
            vec![]
        },
    };
    let registry = QueryRegistry::new(vec![QuerySpec {
        identity: query.clone(),
        scope: ItemQueryScope::All,
        predicate: ItemPredicate::from(predicate).into(),
        result_unit: ResultUnit::Work,
    }])
    .unwrap();
    let op = if rated {
        Operation::Members {
            name: name(NameToken::Title),
            open: MemberOpen::Directory {
                next: Box::new(Node {
                    id: "leaves".into(),
                    operation: Operation::ExpandWork {
                        policy: presets::representations(),
                        name: name(NameToken::OriginalName),
                    },
                }),
            },
        }
    } else {
        Operation::PreserveSourceTree {
            source: SourceTree {
                source: vec![presets::step(
                    "test:source",
                    ItemRelationDirection::Outgoing,
                    Default::default(),
                )],
                namespace_relation: "test:namespace".into(),
                path_relation: "test:path".into(),
                file_relation: "test:blob".into(),
                path: vec!["trove:source_rel_path".into()],
                component_path: vec!["trove:source_dir_components".into()],
                max_depth: 64,
            },
            name: name(NameToken::OriginalName),
        }
    };
    let def = ViewDefinition {
        identity: ViewRef {
            id: label.into(),
            version: 1,
        },
        query,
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
        order: vec![ItemQueryOrder::Title {
            direction: ItemSortDirection::Asc,
        }],
        providers: vec![],
        tree: Node {
            id: "root".into(),
            operation: op,
        },
    };
    let plan = Views::new(lib, registry, vec![def.clone()])
        .unwrap()
        .open(&def.identity)
        .await
        .unwrap();
    let input = input(lib).await;
    let plan = ns
        .prepare(&saved_plan(&plan, &plan.root).unwrap(), &input)
        .await
        .unwrap();
    DerivedBinding {
        input,
        plan,
        generation_id: uuid::Uuid::now_v7().to_string(),
    }
}
async fn step(ns: &Namespace, lib: &Library, b: &mut DerivedBinding) -> DerivedRefresh {
    let target = input(lib).await;
    let result = ns.plan_refresh(b, &target).await.unwrap();
    b.plan = match &result {
        DerivedRefresh::Full(p)
        | DerivedRefresh::Unchanged(p)
        | DerivedRefresh::Partial { plan: p, .. } => p.clone(),
    };
    b.input = target;
    result
}

#[tokio::test]
async fn rated_and_source_selectors_check_namespace_titles_removal_file_facts_and_schema() {
    let dir = tempfile::tempdir().unwrap();
    let owner = Owner::open(&format!("sqlite:{}", dir.path().join("views.db").display()))
        .await
        .unwrap();
    let lib = Library::local(owner.clone(), "refresh");
    lib.catalog().initialize().await.unwrap();
    let ns = Namespace::new(owner.clone());
    let mut set = SchemaSet::new("test:refresh");
    set.property(
        "test:rating",
        ItemSchemaValueType::Integer,
        ItemSchemaCardinality::One,
        true,
    );
    let schema = apply(&lib, set.mutations().unwrap())
        .await
        .into_values()
        .next()
        .unwrap();
    let file = ItemFile {
        hash: "12".repeat(32),
        size: 37,
        media_type: "application/octet-stream".into(),
    };
    let ids = apply(
        &lib,
        vec![
            item("work", &[WORK_TYPE]),
            item("source", &[]),
            item("ns", &[]),
            item("path", &[]),
            ItemMutation::Create {
                temp_id: "file".into(),
                kind: ItemContentKind::File,
                types: vec![],
                title: "file".into(),
                properties: Default::default(),
                file: Some(file.clone()),
            },
            ItemMutation::SetProperty {
                item: ItemRef::Temp("work".into()),
                key: "test:rating".into(),
                value: Some(json!(5)),
            },
            link("work", "source", "test:source"),
            link("source", "ns", "test:namespace"),
            link("source", "path", "test:path"),
            link("path", "file", "test:blob"),
        ],
    )
    .await;
    let mut rated = bind(&lib, &ns, true).await;
    let mut source = bind(&lib, &ns, false).await;
    apply(
        &lib,
        vec![item("scratch", &[]), item("note", &["notes:memo"])],
    )
    .await;
    assert!(matches!(
        step(&ns, &lib, &mut rated).await,
        DerivedRefresh::Unchanged(_)
    ));
    assert!(matches!(
        step(&ns, &lib, &mut source).await,
        DerivedRefresh::Unchanged(_)
    ));
    apply(
        &lib,
        vec![ItemMutation::SetTitle {
            item: ItemRef::Id(ids["ns"].clone()),
            title: "renamed namespace".into(),
        }],
    )
    .await;
    assert!(matches!(
        step(&ns, &lib, &mut rated).await,
        DerivedRefresh::Unchanged(_)
    ));
    assert!(matches!(
        step(&ns, &lib, &mut source).await,
        DerivedRefresh::Full(_)
    ));
    apply(
        &lib,
        vec![ItemMutation::SetProperty {
            item: ItemRef::Id(ids["work"].clone()),
            key: "test:rating".into(),
            value: None,
        }],
    )
    .await;
    assert!(matches!(
        step(&ns, &lib, &mut rated).await,
        DerivedRefresh::Partial { .. }
    ));
    assert!(
        ns.page(&rated, &rated.plan.root, "", 128)
            .await
            .unwrap()
            .entries
            .is_empty()
    );
    assert!(matches!(
        step(&ns, &lib, &mut source).await,
        DerivedRefresh::Unchanged(_)
    ));
    apply(
        &lib,
        vec![ItemMutation::SetFile {
            item: ItemRef::Id(ids["file"].clone()),
            file: ItemFile {
                hash: "34".repeat(32),
                size: 55,
                ..file
            },
        }],
    )
    .await;
    assert!(matches!(
        step(&ns, &lib, &mut rated).await,
        DerivedRefresh::Unchanged(_)
    ));
    assert!(matches!(
        step(&ns, &lib, &mut source).await,
        DerivedRefresh::Full(_)
    ));
    apply(
        &lib,
        vec![ItemMutation::Delete {
            item: ItemRef::Id(schema.clone()),
        }],
    )
    .await;
    assert!(matches!(
        step(&ns, &lib, &mut rated).await,
        DerivedRefresh::Full(_)
    ));
    assert!(matches!(
        ns.page(&rated, &rated.plan.root, "", 128).await,
        Err(CatalogError::Item(ItemError::PropertyNotIndexed { .. }))
    ));
    apply(
        &lib,
        vec![ItemMutation::Restore {
            item: ItemRef::Id(schema),
        }],
    )
    .await;
    assert!(matches!(
        step(&ns, &lib, &mut rated).await,
        DerivedRefresh::Full(_)
    ));
    assert!(
        ns.page(&rated, &rated.plan.root, "", 128)
            .await
            .unwrap()
            .entries
            .is_empty()
    );
    // This artifact is a child of a Work. Its own UUID cannot name the Work's
    // member directory, even if title is a dependency of the mounted plan.
    let artifact = apply(
        &lib,
        vec![item(
            "artifact",
            &[trove_core::library::catalog::ARTIFACT_TYPE],
        )],
    )
    .await["artifact"]
        .clone();
    apply(
        &lib,
        vec![ItemMutation::Link {
            temp_id: "representation".into(),
            parent: ItemRef::Id(ids["work"].clone()),
            child: ItemRef::Id(artifact.clone()),
            relation: presets::ARTIFACT_RELATION.into(),
            types: vec![],
            name: String::new(),
            order: ItemOrderTarget::End,
            properties: Default::default(),
        }],
    )
    .await;
    assert!(matches!(
        step(&ns, &lib, &mut rated).await,
        DerivedRefresh::Full(_)
    ));
    apply(
        &lib,
        vec![ItemMutation::SetTitle {
            item: ItemRef::Id(artifact),
            title: "new artifact title".into(),
        }],
    )
    .await;
    assert!(matches!(
        step(&ns, &lib, &mut rated).await,
        DerivedRefresh::Full(_)
    ));
    apply(
        &lib,
        (0..257).map(|i| item(&format!("note-{i}"), &[])).collect(),
    )
    .await;
    assert!(matches!(
        step(&ns, &lib, &mut rated).await,
        DerivedRefresh::Unchanged(_)
    ));
    assert!(
        ns.page(&rated, &rated.plan.root, "", 128)
            .await
            .unwrap()
            .entries
            .is_empty()
    );
    drop(lib);
    drop(ns);
    owner.close().await.unwrap();
}

fn source_item(name: &str, types: &[&str], relative_path: &str) -> ItemMutation {
    let components =
        trove_core::library::catalog::normalize::source_directory_components(relative_path);
    let mut properties = ItemProperties::new();
    properties.insert(
        trove_core::library::catalog::facts::SOURCE_REL_PATH.into(),
        json!(relative_path),
    );
    properties.insert(
        trove_core::library::catalog::facts::SOURCE_DIR_COMPONENTS.into(),
        json!(components),
    );
    ItemMutation::Create {
        temp_id: name.into(),
        title: name.into(),
        kind: ItemContentKind::Metadata,
        types: types.iter().map(|t| (*t).into()).collect(),
        properties,
        file: None,
    }
}

fn file_item(name: &str, byte: &str, size: u64) -> ItemMutation {
    ItemMutation::Create {
        temp_id: name.into(),
        title: name.into(),
        kind: ItemContentKind::File,
        types: vec![],
        properties: Default::default(),
        file: Some(ItemFile {
            hash: byte.repeat(32),
            size,
            media_type: "application/octet-stream".into(),
        }),
    }
}

fn source_tree_view(
    label: &str,
    anchor_type: &str,
    step: DateRelationStep,
    template: NameTemplate,
) -> (QueryRegistry, ViewDefinition) {
    let query = QueryRef {
        id: label.into(),
        version: 1,
    };
    let registry = QueryRegistry::new(vec![QuerySpec {
        identity: query.clone(),
        scope: ItemQueryScope::All,
        predicate: ItemPredicate::from(ItemFilter {
            types: vec![anchor_type.into()],
            properties: vec![],
        })
        .into(),
        result_unit: ResultUnit::Work,
    }])
    .unwrap();
    let def = ViewDefinition {
        identity: ViewRef {
            id: label.into(),
            version: 1,
        },
        query,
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
        order: vec![ItemQueryOrder::Title {
            direction: ItemSortDirection::Asc,
        }],
        providers: vec![],
        tree: Node {
            id: "root".into(),
            operation: Operation::PreserveSourceTree {
                source: SourceTree {
                    source: vec![step],
                    namespace_relation: "test:namespace".into(),
                    path_relation: "test:path".into(),
                    file_relation: "test:blob".into(),
                    path: vec![trove_core::library::catalog::facts::SOURCE_REL_PATH.into()],
                    component_path: vec![
                        trove_core::library::catalog::facts::SOURCE_DIR_COMPONENTS.into(),
                    ],
                    max_depth: 64,
                },
                name: template,
            },
        },
    };
    (registry, def)
}

async fn materialized_files(
    catalog: &weft_mount_catalog::CatalogStore,
    mount_id: &str,
    root: OccurrenceId,
) -> Vec<String> {
    let mut files = Vec::new();
    let mut stack = vec![(root, String::new())];
    while let Some((dir, prefix)) = stack.pop() {
        let mut through = String::new();
        loop {
            let page = catalog.page(mount_id, dir, &through, 128).await.unwrap();
            for entry in page.entries {
                let full = if prefix.is_empty() {
                    entry.name
                } else {
                    format!("{prefix}/{}", entry.name)
                };
                match entry.kind {
                    weft_mount_catalog::EntryKind::Directory => {
                        stack.push((entry.occurrence_id, full));
                    }
                    weft_mount_catalog::EntryKind::File => files.push(full),
                    other => panic!("unexpected entry kind {other:?}"),
                }
            }
            if !page.has_more {
                break;
            }
            through = page.through;
        }
    }
    files.sort();
    files
}

async fn fresh_query_files(
    lib: &Library,
    ns: &Namespace,
    registry: QueryRegistry,
    def: ViewDefinition,
) -> Vec<String> {
    let plan = Views::new(lib, registry, vec![def.clone()])
        .unwrap()
        .open(&def.identity)
        .await
        .unwrap();
    let input = input(lib).await;
    let prepared = ns
        .prepare(&saved_plan(&plan, &plan.root).unwrap(), &input)
        .await
        .unwrap();
    let binding = DerivedBinding {
        input,
        plan: prepared,
        generation_id: uuid::Uuid::now_v7().to_string(),
    };
    let mut files = Vec::new();
    let mut stack = vec![(binding.plan.root.clone(), String::new())];
    while let Some((dir, prefix)) = stack.pop() {
        let mut through = String::new();
        loop {
            let page = ns.page(&binding, &dir, &through, 128).await.unwrap();
            for entry in page.entries {
                let full = if prefix.is_empty() {
                    entry.name
                } else {
                    format!("{prefix}/{}", entry.name)
                };
                match entry.target {
                    DerivedTarget::Directory(child) => stack.push((child, full)),
                    DerivedTarget::File { .. }
                    | DerivedTarget::MemberFile { .. }
                    | DerivedTarget::GuardedFile { .. } => files.push(full),
                }
            }
            if !page.has_more {
                break;
            }
            through = page.through;
        }
    }
    files.sort();
    files
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn source_tree_non_local_step_predicate_forces_full_refresh_and_drops_stale_entry() {
    let dir = tempfile::tempdir().unwrap();
    let host = crate::TroveHost::initialize(crate::Config {
        files: weft_file_host::Config {
            data_root: dir.path().join("library"),
            log_filter: "off".into(),
            ingest: weft_ingest::Config {
                provider_capacity: Default::default(),
                lease_ms: 3_000,
                call_timeout: std::time::Duration::from_secs(30),
                max_staging_bytes: 8 * 1024 * 1024,
            },
        },
        routes: None,
    })
    .await
    .unwrap();
    let lib = Library::local(host.files().owner(), "p1-source-tree");
    lib.catalog().initialize().await.unwrap();
    let root_id = apply(
        &lib,
        vec![item("mount-root", &[weft_core::items::DIRECTORY_TYPE])],
    )
    .await["mount-root"]
        .clone();
    let mount_id = uuid::Uuid::now_v7().to_string();
    let mut options = crate::mount::Config {
        workspace_id: "p1-source-tree".into(),
        root_item_id: root_id,
        mount_id: mount_id.clone(),
        path: dir.path().join("unused-mount"),
        volume_name: "Trove P1 refresh".into(),
        uid: nix::unistd::geteuid().as_raw(),
        gid: nix::unistd::getegid().as_raw(),
        max_realized_entries: 10_000,
        cache: crate::mount::CacheLimits::default(),
        writeback: crate::mount::WritebackLimits {
            max_dirty_bytes: 32 * 1024 * 1024,
            max_sessions: 128,
            max_operations_per_session: 1024,
        },
        remote: None,
    }
    .options();
    let ns = Arc::new(Namespace::new(host.files().owner()));
    options.derived_namespace = Some(ns.clone());
    let mount = host.files().initialize_mount(options).await.unwrap();
    let catalog = weft_mount_catalog::CatalogStore::open(&host.files().platform())
        .await
        .unwrap()
        .with_derived_namespace(Some(ns.clone()));

    let initial = apply(
        &lib,
        vec![
            item("work", &[WORK_TYPE]),
            item("N", &[]),
            item("M", &[]),
            source_item("A", &[WORK_TYPE], "old.bin"),
            item("path_a", &[]),
            file_item("file_a", "a1", 11),
            source_item("stay", &[], "stay.bin"),
            item("path_stay", &[]),
            file_item("file_stay", "b2", 22),
            link("work", "A", "test:source"),
            link("A", "N", "test:namespace"),
            link("A", "path_a", "test:path"),
            link("path_a", "file_a", "test:blob"),
            link("work", "stay", "test:source"),
            link("stay", "N", "test:namespace"),
            link("stay", "path_stay", "test:path"),
            link("path_stay", "file_stay", "test:blob"),
        ],
    )
    .await;
    let step = DateRelationStep {
        relation: "test:source".into(),
        direction: ItemRelationDirection::Outgoing,
        edge_predicate: ItemEdgePredicate::default(),
        target_predicate: ItemPredicate::Not {
            predicate: Box::new(ItemPredicate::Exists {
                relation: "test:source".into(),
                direction: ItemRelationDirection::Outgoing,
                edge_predicate: ItemEdgePredicate::default(),
                target_predicate: Box::new(ItemPredicate::default()),
            }),
        },
    };
    let (registry, def) =
        source_tree_view("p1-source", WORK_TYPE, step, name(NameToken::OriginalName));
    let plan = Views::new(&lib, registry.clone(), vec![def.clone()])
        .unwrap()
        .open(&def.identity)
        .await
        .unwrap();
    let request = DerivedMount {
        boundary_id: uuid::Uuid::now_v7().to_string(),
        parent: OccurrenceId::ROOT,
        name: "sources".into(),
        plan: saved_plan(&plan, &plan.root).unwrap(),
    };
    let initial_root = mount.prepare_derived(request.clone()).await.unwrap();
    let published = generation::install_generation(&catalog, initial_root, None).await;
    assert_eq!(
        materialized_files(&catalog, &mount_id, published.occurrence_id).await,
        vec!["N/old.bin", "N/stay.bin"]
    );

    let current = catalog
        .derived_generations(&mount_id)
        .await
        .unwrap()
        .into_iter()
        .find(|row| row.phase == weft_mount_catalog::DerivedPhase::Current)
        .unwrap();

    apply(
        &lib,
        vec![
            source_item("B", &[], "new.bin"),
            item("path_b", &[]),
            file_item("file_b", "c3", 33),
            ItemMutation::Link {
                temp_id: uuid::Uuid::now_v7().to_string(),
                parent: ItemRef::Id(initial["A"].clone()),
                child: ItemRef::Temp("B".into()),
                relation: "test:source".into(),
                types: vec![],
                name: String::new(),
                order: ItemOrderTarget::End,
                properties: Default::default(),
            },
            ItemMutation::Link {
                temp_id: uuid::Uuid::now_v7().to_string(),
                parent: ItemRef::Temp("B".into()),
                child: ItemRef::Id(initial["M"].clone()),
                relation: "test:namespace".into(),
                types: vec![],
                name: String::new(),
                order: ItemOrderTarget::End,
                properties: Default::default(),
            },
            link("B", "path_b", "test:path"),
            link("path_b", "file_b", "test:blob"),
        ],
    )
    .await;

    let target = input(&lib).await;
    let decision = ns.plan_refresh(&current.binding, &target).await.unwrap();
    let refreshed_root = match &decision {
        DerivedRefresh::Unchanged(_) => panic!("expected Full refresh, got Unchanged"),
        DerivedRefresh::Partial {
            plan,
            dirty_directories,
            ..
        } => {
            let candidate = catalog.begin_derived(&mount_id, &request).await.unwrap();
            catalog
                .complete_derived_with_reuse(
                    &mount_id,
                    &candidate.binding,
                    plan,
                    Some((&current.binding, dirty_directories)),
                )
                .await
                .unwrap()
        }
        DerivedRefresh::Full(plan) => {
            let candidate = catalog.begin_derived(&mount_id, &request).await.unwrap();
            catalog
                .complete_derived_with_reuse(&mount_id, &candidate.binding, plan, None)
                .await
                .unwrap()
        }
    };
    let refreshed =
        generation::install_generation(&catalog, refreshed_root, Some(published.stamp())).await;
    let actual = materialized_files(&catalog, &mount_id, refreshed.occurrence_id).await;
    let expected = fresh_query_files(&lib, &ns, registry, def).await;
    assert_eq!(expected, vec!["M/new.bin", "N/stay.bin"]);
    assert_eq!(actual, expected);
    assert!(
        matches!(decision, DerivedRefresh::Full(_)),
        "expected Full refresh for non-local source step predicate, got {decision:?}"
    );

    drop(catalog);
    drop(lib);
    drop(ns);
    drop(mount);
    host.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn source_tree_local_insert_narrows_and_creator_relation_forces_full_refresh() {
    let dir = tempfile::tempdir().unwrap();
    let host = crate::TroveHost::initialize(crate::Config {
        files: weft_file_host::Config {
            data_root: dir.path().join("library"),
            log_filter: "off".into(),
            ingest: weft_ingest::Config {
                provider_capacity: Default::default(),
                lease_ms: 3_000,
                call_timeout: std::time::Duration::from_secs(30),
                max_staging_bytes: 8 * 1024 * 1024,
            },
        },
        routes: None,
    })
    .await
    .unwrap();
    let lib = Library::local(host.files().owner(), "p1-source-local");
    lib.catalog().initialize().await.unwrap();
    let root_id = apply(
        &lib,
        vec![item("mount-root", &[weft_core::items::DIRECTORY_TYPE])],
    )
    .await["mount-root"]
        .clone();
    let mount_id = uuid::Uuid::now_v7().to_string();
    let mut options = crate::mount::Config {
        workspace_id: "p1-source-local".into(),
        root_item_id: root_id,
        mount_id: mount_id.clone(),
        path: dir.path().join("unused-mount"),
        volume_name: "Trove local source refresh".into(),
        uid: nix::unistd::geteuid().as_raw(),
        gid: nix::unistd::getegid().as_raw(),
        max_realized_entries: 10_000,
        cache: crate::mount::CacheLimits::default(),
        writeback: crate::mount::WritebackLimits {
            max_dirty_bytes: 32 * 1024 * 1024,
            max_sessions: 128,
            max_operations_per_session: 1024,
        },
        remote: None,
    }
    .options();
    let ns = Arc::new(Namespace::new(host.files().owner()));
    options.derived_namespace = Some(ns.clone());
    let mount = host.files().initialize_mount(options).await.unwrap();
    let catalog = weft_mount_catalog::CatalogStore::open(&host.files().platform())
        .await
        .unwrap()
        .with_derived_namespace(Some(ns.clone()));

    let initial = apply(
        &lib,
        vec![
            item("work", &[WORK_TYPE]),
            item("author", &[trove_core::library::catalog::AUTHOR_TYPE]),
            item("N", &[]),
            item("M", &[]),
            source_item("A", &[WORK_TYPE], "old.bin"),
            item("path_a", &[]),
            file_item("file_a", "a1", 11),
            source_item("stay", &[], "stay.bin"),
            item("path_stay", &[]),
            file_item("file_stay", "b2", 22),
            link("work", "A", "test:source"),
            link("A", "N", "test:namespace"),
            link("A", "path_a", "test:path"),
            link("path_a", "file_a", "test:blob"),
            link("work", "stay", "test:source"),
            link("stay", "N", "test:namespace"),
            link("stay", "path_stay", "test:path"),
            link("path_stay", "file_stay", "test:blob"),
            link(
                "author",
                "A",
                trove_core::library::catalog::AUTHORED_RELATION,
            ),
        ],
    )
    .await;

    let (local_registry, local_def) = source_tree_view(
        "local-source",
        WORK_TYPE,
        presets::step(
            "test:source",
            ItemRelationDirection::Outgoing,
            Default::default(),
        ),
        name(NameToken::OriginalName),
    );
    let local_plan = Views::new(&lib, local_registry.clone(), vec![local_def.clone()])
        .unwrap()
        .open(&local_def.identity)
        .await
        .unwrap();
    let request = DerivedMount {
        boundary_id: uuid::Uuid::now_v7().to_string(),
        parent: OccurrenceId::ROOT,
        name: "local-sources".into(),
        plan: saved_plan(&local_plan, &local_plan.root).unwrap(),
    };
    let initial_root = mount.prepare_derived(request.clone()).await.unwrap();
    let published = generation::install_generation(&catalog, initial_root, None).await;
    let current = catalog
        .derived_generations(&mount_id)
        .await
        .unwrap()
        .into_iter()
        .find(|row| row.phase == weft_mount_catalog::DerivedPhase::Current)
        .unwrap();

    apply(
        &lib,
        vec![
            source_item("B", &[], "new.bin"),
            item("path_b", &[]),
            file_item("file_b", "c3", 33),
            ItemMutation::Link {
                temp_id: uuid::Uuid::now_v7().to_string(),
                parent: ItemRef::Id(initial["A"].clone()),
                child: ItemRef::Temp("B".into()),
                relation: "test:source".into(),
                types: vec![],
                name: String::new(),
                order: ItemOrderTarget::End,
                properties: Default::default(),
            },
            ItemMutation::Link {
                temp_id: uuid::Uuid::now_v7().to_string(),
                parent: ItemRef::Temp("B".into()),
                child: ItemRef::Id(initial["M"].clone()),
                relation: "test:namespace".into(),
                types: vec![],
                name: String::new(),
                order: ItemOrderTarget::End,
                properties: Default::default(),
            },
            link("B", "path_b", "test:path"),
            link("path_b", "file_b", "test:blob"),
        ],
    )
    .await;

    let target = input(&lib).await;
    let decision = ns.plan_refresh(&current.binding, &target).await.unwrap();
    let DerivedRefresh::Partial {
        plan: next_plan,
        dirty_directories,
        ..
    } = decision
    else {
        panic!("expected Partial refresh for owner-local source insert, got {decision:?}");
    };
    let candidate = catalog.begin_derived(&mount_id, &request).await.unwrap();
    let refreshed_root = catalog
        .complete_derived_with_reuse(
            &mount_id,
            &candidate.binding,
            &next_plan,
            Some((&current.binding, &dirty_directories)),
        )
        .await
        .unwrap();
    let refreshed =
        generation::install_generation(&catalog, refreshed_root, Some(published.stamp())).await;
    let actual = materialized_files(&catalog, &mount_id, refreshed.occurrence_id).await;
    let expected = fresh_query_files(&lib, &ns, local_registry, local_def).await;
    assert_eq!(expected, vec!["M/new.bin", "N/old.bin", "N/stay.bin"]);
    assert_eq!(actual, expected);

    let (creator_registry, creator_def) = source_tree_view(
        "creator-source",
        trove_core::library::catalog::AUTHOR_TYPE,
        presets::step(
            trove_core::library::catalog::AUTHORED_RELATION,
            ItemRelationDirection::Outgoing,
            Default::default(),
        ),
        NameTemplate {
            tokens: vec![NameToken::Creator, NameToken::OriginalName],
            separator: " - ".into(),
        },
    );
    let creator_plan = Views::new(&lib, creator_registry, vec![creator_def.clone()])
        .unwrap()
        .open(&creator_def.identity)
        .await
        .unwrap();
    let creator_input = input(&lib).await;
    let creator_prepared = ns
        .prepare(
            &saved_plan(&creator_plan, &creator_plan.root).unwrap(),
            &creator_input,
        )
        .await
        .unwrap();
    let mut creator_binding = DerivedBinding {
        input: creator_input,
        plan: creator_prepared,
        generation_id: uuid::Uuid::now_v7().to_string(),
    };

    apply(
        &lib,
        vec![
            source_item("C", &[WORK_TYPE], "authored.bin"),
            item("path_c", &[]),
            file_item("file_c", "d4", 44),
            ItemMutation::Link {
                temp_id: uuid::Uuid::now_v7().to_string(),
                parent: ItemRef::Id(initial["author"].clone()),
                child: ItemRef::Temp("C".into()),
                relation: trove_core::library::catalog::AUTHORED_RELATION.into(),
                types: vec![],
                name: String::new(),
                order: ItemOrderTarget::End,
                properties: Default::default(),
            },
            ItemMutation::Link {
                temp_id: uuid::Uuid::now_v7().to_string(),
                parent: ItemRef::Temp("C".into()),
                child: ItemRef::Id(initial["M"].clone()),
                relation: "test:namespace".into(),
                types: vec![],
                name: String::new(),
                order: ItemOrderTarget::End,
                properties: Default::default(),
            },
            link("C", "path_c", "test:path"),
            link("path_c", "file_c", "test:blob"),
        ],
    )
    .await;
    let creator_decision = step(&ns, &lib, &mut creator_binding).await;
    assert!(
        matches!(creator_decision, DerivedRefresh::Full(_)),
        "expected Full refresh when authored relation changes with Creator token, got {creator_decision:?}"
    );

    drop(catalog);
    drop(lib);
    drop(ns);
    drop(mount);
    host.close().await.unwrap();
}

pub(super) async fn imported_file_plan(lib: &Library) -> ViewPlan {
    // Build exact production `imported-file` (`Operation::LocationTree`) plan.
    let query = QueryRef {
        id: "trove:imported_file:works".into(),
        version: 1,
    };
    let registry = QueryRegistry::new(vec![QuerySpec {
        identity: query.clone(),
        scope: ItemQueryScope::All,
        predicate: ItemPredicate::from(ItemFilter {
            types: vec![WORK_TYPE.into()],
            properties: Vec::new(),
        })
        .into(),
        result_unit: ResultUnit::Work,
    }])
    .unwrap();
    let def = ViewDefinition {
        identity: ViewRef {
            id: "trove:imported_file".into(),
            version: 1,
        },
        query,
        unit: DateUnitSelector::Identity,
        dates: DatePolicy {
            fields: vec![presets::field(
                trove_core::library::catalog::facts::TimeField::Published,
                DateSourceSelector::Unit,
            )],
            reduce: DateSourceReduce::Earliest,
            group_tz: DateTimeZone::Named { name: "UTC".into() },
        },
        minimum_date: None,
        order: vec![ItemQueryOrder::Title {
            direction: ItemSortDirection::Asc,
        }],
        providers: Vec::new(),
        tree: Node {
            id: "imported-file:locations".into(),
            operation: Operation::LocationTree {
                tree: presets::location_tree_spec(),
                name: name(NameToken::OriginalName),
            },
        },
    };
    Views::new(lib, registry, vec![def.clone()])
        .unwrap()
        .open(&def.identity)
        .await
        .unwrap()
}

async fn imported_file_binding(lib: &Library, ns: &Namespace) -> DerivedBinding {
    let plan = imported_file_plan(lib).await;
    let input = input(lib).await;
    let plan = ns
        .prepare(&saved_plan(&plan, &plan.root).unwrap(), &input)
        .await
        .unwrap();
    DerivedBinding {
        input,
        plan,
        generation_id: uuid::Uuid::now_v7().to_string(),
    }
}

fn catalog_file(name: &str, hash: &str, size: u64) -> ItemMutation {
    ItemMutation::Create {
        temp_id: name.into(),
        title: name.into(),
        kind: ItemContentKind::File,
        types: vec![catalog::FILE_TYPE.into()],
        properties: Default::default(),
        file: Some(ItemFile {
            hash: format!("{hash:0<64}"),
            size,
            media_type: "application/octet-stream".into(),
        }),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn imported_file_location_tree_keeps_similarity_and_unlocated_import_independent() {
    use trove_core::library::catalog::{
        ARTIFACT_FILE_RELATION, ARTIFACT_TYPE, Assertion, CONFIRMED_PROPERTY, LOCATED_AT_RELATION,
        SIMILARITY_MEMBER_RELATION, SOURCE_PROPERTY, WORK_ARTIFACT_RELATION, assertion_mutation,
        facts::{
            MEDIA_ROLE, SIM_CLUSTER_KEY, SIM_MEDIA_KIND, SIM_MEMBER_COUNT, SIM_RANK,
            SIM_SORT_ORDINAL, SIM_TIER_EXACT,
        },
        source_location_mutation,
    };
    use weft_core::items::ItemChangeDelta;

    let dir = tempfile::tempdir().unwrap();
    let db = format!("sqlite:{}", dir.path().join("location.db").display());
    let owner = Owner::open(&db).await.unwrap();
    let lib = Library::local(owner.clone(), "location-window");
    lib.catalog().initialize().await.unwrap();
    let representation = |file| {
        assertion_mutation(
            "binding".into(),
            ARTIFACT_FILE_RELATION.into(),
            ItemRef::Temp("artifact".into()),
            file,
            Assertion {
                source: "fixture".into(),
                confirmed: true,
                role: None,
                properties: [(MEDIA_ROLE.into(), json!("primary"))].into(),
            },
        )
        .unwrap()
    };
    let seed = lib
        .apply(
            "seed".into(),
            None,
            vec![
                catalog_file("peer-a", "aa", 1024),
                catalog_file("peer-b", "aa", 1024),
                catalog_file("local", "aa", 1024),
                item("work", &[WORK_TYPE]),
                item("artifact", &[ARTIFACT_TYPE]),
                source_location_mutation("location".into(), Some("root"), "local.mp4", None)
                    .unwrap(),
                link("work", "artifact", WORK_ARTIFACT_RELATION),
                link("artifact", "location", LOCATED_AT_RELATION),
                representation(ItemRef::Temp("local".into())),
            ],
        )
        .await
        .unwrap();
    let files = &seed.created_items;
    let cluster = super::similar_media::create_pair_cluster(
        &lib,
        SIM_TIER_EXACT,
        "G00001",
        &files["peer-a"],
        &files["peer-b"],
        10_000,
        None,
    )
    .await;
    let ns = Namespace::new(owner.clone());
    let entries = async |binding: &DerivedBinding| {
        let page = ns.page(binding, &binding.plan.root, "", 128).await.unwrap();
        assert!(!page.has_more);
        page.entries
    };
    let unchanged = async |binding: &mut DerivedBinding| {
        matches!(step(&ns, &lib, binding).await, DerivedRefresh::Unchanged(_))
    };
    let start = imported_file_binding(&lib, &ns).await;
    let original = entries(&start).await;
    assert_eq!(original.len(), 1);
    assert!(matches!(
        &original[0].target,
        DerivedTarget::File { canonical_item_id, .. } if canonical_item_id == &files["local"]
    ));

    // The located file participates only as a similarity endpoint.
    apply(
        &lib,
        vec![
            ItemMutation::SetProperty {
                item: ItemRef::Id(cluster.clone()),
                key: SIM_MEMBER_COUNT.into(),
                value: Some(json!(3)),
            },
            assertion_mutation(
                "third".into(),
                SIMILARITY_MEMBER_RELATION.into(),
                ItemRef::Id(cluster.clone()),
                ItemRef::Id(files["local"].clone()),
                Assertion {
                    source: "nas-media-analysis".into(),
                    confirmed: false,
                    role: None,
                    properties: [
                        (SIM_CLUSTER_KEY.into(), json!("G00001")),
                        (SIM_RANK.into(), json!(3)),
                        (SIM_SORT_ORDINAL.into(), json!(10_003)),
                        (SIM_MEDIA_KIND.into(), json!("video")),
                    ]
                    .into(),
                },
            )
            .unwrap(),
        ],
    )
    .await;
    let mut separate = start.clone();
    assert!(unchanged(&mut separate).await);
    let space = lib.space();
    let from = start.input.version.clone();
    let to = separate.input.version.clone();
    let summary = owner
        .storage(move |store| {
            Box::pin(async move {
                let ItemChangeDelta::Summary(summary) =
                    store.item_change_summary(&space, &from, &to).await.unwrap()
                else {
                    panic!("expected a complete similarity summary")
                };
                Ok(summary)
            })
        })
        .await
        .unwrap();
    assert!(summary.created_item_ids.is_empty());
    assert_eq!(summary.touched_item_ids, BTreeSet::from([cluster.clone()]));
    assert_eq!(summary.added_edges.len(), 1);
    assert!(summary.relations.contains(SIMILARITY_MEMBER_RELATION));
    assert_eq!(
        summary.edge_endpoint_ids,
        BTreeSet::from([cluster, files["local"].clone()])
    );
    assert!(summary.properties.contains(SOURCE_PROPERTY));
    assert!(summary.properties.contains(CONFIRMED_PROPERTY));

    // Publication creates the file first, then connects a new, unlocated Work.
    let online = apply(&lib, vec![catalog_file("online", "bb", 2048)]).await;
    assert!(unchanged(&mut separate).await);
    apply(
        &lib,
        vec![
            item("work", &[WORK_TYPE]),
            item("artifact", &[ARTIFACT_TYPE]),
            link("work", "artifact", WORK_ARTIFACT_RELATION),
            representation(ItemRef::Id(online["online"].clone())),
        ],
    )
    .await;
    assert!(unchanged(&mut separate).await);
    let mut combined = start.clone();
    let combined_unchanged = unchanged(&mut combined).await;
    assert_eq!(
        combined.input.version.change_head,
        start.input.version.change_head + 3
    );
    let full = imported_file_binding(&lib, &ns).await;
    assert_eq!(original, entries(&full).await);
    assert_eq!(entries(&separate).await, original);
    assert_eq!(entries(&combined).await, original);

    // The same file is now also an endpoint of a relation read by this view.
    // A set difference against the similarity endpoints would lose it.
    apply(
        &lib,
        vec![
            item("work", &[WORK_TYPE]),
            item("artifact", &[ARTIFACT_TYPE]),
            link("work", "artifact", WORK_ARTIFACT_RELATION),
            representation(ItemRef::Id(files["local"].clone())),
        ],
    )
    .await;
    let mut shared = start.clone();
    assert!(matches!(
        step(&ns, &lib, &mut shared).await,
        DerivedRefresh::Full(_)
    ));
    assert_eq!(
        entries(&shared).await,
        entries(&imported_file_binding(&lib, &ns).await).await
    );

    // Including an actual removal of the local binding must invalidate that same window.
    apply(
        &lib,
        vec![ItemMutation::Unlink {
            edge_id: seed.created_edges["binding"].clone(),
        }],
    )
    .await;
    let mut removed = start;
    assert!(matches!(
        step(&ns, &lib, &mut removed).await,
        DerivedRefresh::Full(_)
    ));
    assert!(entries(&removed).await.is_empty());
    drop(ns);
    drop(lib);
    owner.close().await.unwrap();
    assert!(
        combined_unchanged,
        "independent similarity and unlocated import commits must remain unchanged together"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn imported_file_location_tree_skips_non_local_batches_including_multi_commit_bursts_and_recompiles_local_changes()
 {
    use trove_core::library::catalog::{
        ARTIFACT_FILE_RELATION, ARTIFACT_TYPE, AUTHOR_TYPE, AUTHORED_RELATION, LOCATED_AT_RELATION,
        SOURCE_LOCATION_TYPE, WORK_ARTIFACT_RELATION,
        facts::{RATING100, SOURCE_PARENT_DIR, SOURCE_PROVIDER, SOURCE_REL_PATH, SOURCE_ROOT_ID},
    };

    let dir = tempfile::tempdir().unwrap();
    let db = format!(
        "sqlite://{}?mode=rwc",
        dir.path().join("library.sqlite").display()
    );
    let owner = Owner::open(&db).await.unwrap();
    let lib = Library::local(owner.clone(), "imported-file-scope");
    lib.catalog().initialize().await.unwrap();

    // Seed one `local` Work with `SourceLocation` (`located_at`) AND one existing
    // online Work without `located_at`.
    let mut loc_props = ItemProperties::default();
    loc_props.insert(SOURCE_ROOT_ID.into(), json!("root-mac"));
    loc_props.insert(SOURCE_PARENT_DIR.into(), json!("photos/2026"));
    loc_props.insert(SOURCE_REL_PATH.into(), json!("photos/2026/local1.jpg"));
    let mut local_work_props = ItemProperties::default();
    local_work_props.insert(SOURCE_PROVIDER.into(), json!("local"));
    let mut online_work_props = ItemProperties::default();
    online_work_props.insert(SOURCE_PROVIDER.into(), json!("alpha"));

    let initial = apply(
        &lib,
        vec![
            ItemMutation::Create {
                temp_id: "local_work".into(),
                title: "Local Album".into(),
                kind: ItemContentKind::Metadata,
                types: vec![WORK_TYPE.into()],
                properties: local_work_props,
                file: None,
            },
            item("local_art", &[ARTIFACT_TYPE]),
            catalog_file("local_file", "a1", 100),
            ItemMutation::Create {
                temp_id: "local_loc".into(),
                title: "local1.jpg".into(),
                kind: ItemContentKind::Metadata,
                types: vec![SOURCE_LOCATION_TYPE.into()],
                properties: loc_props,
                file: None,
            },
            link("local_work", "local_art", WORK_ARTIFACT_RELATION),
            link("local_art", "local_file", ARTIFACT_FILE_RELATION),
            link("local_art", "local_loc", LOCATED_AT_RELATION),
            item("online_author", &[AUTHOR_TYPE]),
            ItemMutation::Create {
                temp_id: "online_work".into(),
                title: "Online Post".into(),
                kind: ItemContentKind::Metadata,
                types: vec![WORK_TYPE.into()],
                properties: online_work_props,
                file: None,
            },
            item("online_art", &[ARTIFACT_TYPE]),
            catalog_file("online_file", "b2", 200),
            link("online_author", "online_work", AUTHORED_RELATION),
            link("online_work", "online_art", WORK_ARTIFACT_RELATION),
            link("online_art", "online_file", ARTIFACT_FILE_RELATION),
        ],
    )
    .await;

    let ns = Namespace::new(owner.clone());
    let mut binding = imported_file_binding(&lib, &ns).await;

    // Case A: Single online subscription batch (new Work + Artifact + File linked
    // to existing online Author, ZERO `located_at`) -> MUST be `Unchanged`.
    apply(
        &lib,
        vec![
            item("sub_work", &[WORK_TYPE]),
            item("sub_art", &[ARTIFACT_TYPE]),
            catalog_file("sub_file", "c3", 300),
            ItemMutation::Link {
                temp_id: uuid::Uuid::now_v7().to_string(),
                parent: ItemRef::Id(initial["online_author"].clone()),
                child: ItemRef::Temp("sub_work".into()),
                relation: AUTHORED_RELATION.into(),
                types: vec![],
                name: String::new(),
                order: ItemOrderTarget::End,
                properties: Default::default(),
            },
            link("sub_work", "sub_art", WORK_ARTIFACT_RELATION),
            link("sub_art", "sub_file", ARTIFACT_FILE_RELATION),
        ],
    )
    .await;
    assert!(
        matches!(
            step(&ns, &lib, &mut binding).await,
            DerivedRefresh::Unchanged(_)
        ),
        "new online subscription batch must keep imported-file Unchanged"
    );

    // Case B: Editing existing online Work (title + rating) and appending another
    // online Artifact + File -> MUST remain `Unchanged`.
    apply(
        &lib,
        vec![
            ItemMutation::SetTitle {
                item: ItemRef::Id(initial["online_work"].clone()),
                title: "Online Post Updated".into(),
            },
            ItemMutation::SetProperty {
                item: ItemRef::Id(initial["online_work"].clone()),
                key: RATING100.into(),
                value: Some(json!(80)),
            },
            item("online_art_2", &[ARTIFACT_TYPE]),
            catalog_file("online_file_2", "d4", 400),
            ItemMutation::Link {
                temp_id: uuid::Uuid::now_v7().to_string(),
                parent: ItemRef::Id(initial["online_work"].clone()),
                child: ItemRef::Temp("online_art_2".into()),
                relation: WORK_ARTIFACT_RELATION.into(),
                types: vec![],
                name: String::new(),
                order: ItemOrderTarget::End,
                properties: Default::default(),
            },
            link("online_art_2", "online_file_2", ARTIFACT_FILE_RELATION),
        ],
    )
    .await;
    assert!(
        matches!(
            step(&ns, &lib, &mut binding).await,
            DerivedRefresh::Unchanged(_)
        ),
        "editing existing online Work must keep imported-file Unchanged"
    );

    // Case C: Coalesced multi-commit burst (> 256 items across 12 commits) of
    // online subscription imports -> paging MUST still prove `Unchanged`.
    for batch in 0..12u32 {
        let mut mutations = Vec::new();
        for idx in 0..10u32 {
            let work = format!("burst_w_{batch}_{idx}");
            let art = format!("burst_a_{batch}_{idx}");
            let file = format!("burst_f_{batch}_{idx}");
            mutations.push(item(&work, &[WORK_TYPE]));
            mutations.push(item(&art, &[ARTIFACT_TYPE]));
            mutations.push(catalog_file(
                &file,
                &format!("{batch:02x}{idx:02x}"),
                u64::from(batch * 100 + idx + 1),
            ));
            mutations.push(link(&work, &art, WORK_ARTIFACT_RELATION));
            mutations.push(link(&art, &file, ARTIFACT_FILE_RELATION));
        }
        apply(&lib, mutations).await;
    }
    assert!(
        matches!(
            step(&ns, &lib, &mut binding).await,
            DerivedRefresh::Unchanged(_)
        ),
        "multi-commit >256-item online burst must page and keep imported-file Unchanged"
    );

    // Case D: Importing a new `local` item with `located_at` + `SourceLocation` -> MUST be `Full`.
    let mut loc2_props = ItemProperties::default();
    loc2_props.insert(SOURCE_ROOT_ID.into(), json!("root-mac"));
    loc2_props.insert(SOURCE_PARENT_DIR.into(), json!("photos/2026"));
    loc2_props.insert(SOURCE_REL_PATH.into(), json!("photos/2026/local2.jpg"));
    apply(
        &lib,
        vec![
            item("local_work_2", &[WORK_TYPE]),
            item("local_art_2", &[ARTIFACT_TYPE]),
            catalog_file("local_file_2", "e5", 500),
            ItemMutation::Create {
                temp_id: "local_loc_2".into(),
                title: "local2.jpg".into(),
                kind: ItemContentKind::Metadata,
                types: vec![SOURCE_LOCATION_TYPE.into()],
                properties: loc2_props,
                file: None,
            },
            link("local_work_2", "local_art_2", WORK_ARTIFACT_RELATION),
            link("local_art_2", "local_file_2", ARTIFACT_FILE_RELATION),
            link("local_art_2", "local_loc_2", LOCATED_AT_RELATION),
        ],
    )
    .await;
    assert!(
        matches!(step(&ns, &lib, &mut binding).await, DerivedRefresh::Full(_)),
        "new local file with located_at must trigger Full refresh"
    );

    // Case E1: Editing the `local` Work (without touching Artifact or located_at) -> MUST be `Full`.
    apply(
        &lib,
        vec![ItemMutation::SetTitle {
            item: ItemRef::Id(initial["local_work"].clone()),
            title: "Local Album Renamed".into(),
        }],
    )
    .await;
    assert!(
        matches!(step(&ns, &lib, &mut binding).await, DerivedRefresh::Full(_)),
        "editing a local Work with located Artifact must trigger Full refresh"
    );

    // Case E2: Editing the `local` File (1-hop incoming representation to located Artifact) -> `Full`.
    apply(
        &lib,
        vec![ItemMutation::SetTitle {
            item: ItemRef::Id(initial["local_file"].clone()),
            title: "local1-renamed.jpg".into(),
        }],
    )
    .await;
    assert!(
        matches!(step(&ns, &lib, &mut binding).await, DerivedRefresh::Full(_)),
        "editing a File attached to a located Artifact must trigger Full refresh"
    );

    // Case E3: Editing a `SourceLocation` relative path -> `Full`.
    apply(
        &lib,
        vec![ItemMutation::SetProperty {
            item: ItemRef::Id(initial["local_loc"].clone()),
            key: SOURCE_REL_PATH.into(),
            value: Some(json!("photos/2026/moved.jpg")),
        }],
    )
    .await;
    assert!(
        matches!(step(&ns, &lib, &mut binding).await, DerivedRefresh::Full(_)),
        "editing SourceLocation path must trigger Full refresh"
    );

    // Case E4: Deleting the `local` Work without deleting `located_at` -> `Full`.
    apply(
        &lib,
        vec![ItemMutation::Delete {
            item: ItemRef::Id(initial["local_work"].clone()),
        }],
    )
    .await;
    assert!(
        matches!(step(&ns, &lib, &mut binding).await, DerivedRefresh::Full(_)),
        "deleting a local Work must trigger Full refresh"
    );

    drop(lib);
    drop(ns);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn objects_view_localizes_representation_edges_and_matches_full_rebuild() {
    use trove_core::library::{
        ItemEdgePredicate,
        catalog::{
            ARTIFACT_FILE_RELATION, ARTIFACT_TYPE, FILE_TYPE, WORK_ARTIFACT_RELATION, WORK_TYPE,
            facts::RATING100,
        },
    };

    let dir = tempfile::tempdir().unwrap();
    let owner = Owner::open(&format!(
        "sqlite:{}",
        dir.path().join("objects-refresh.db").display()
    ))
    .await
    .unwrap();
    let lib = Library::local(owner.clone(), "objects-refresh");
    // Install an open property index without restricting `trove:representation`
    // target types so this test covers both untyped online `File` items (`types = []`)
    // and `trove:file`-typed items.
    let mut open_schema = SchemaSet::new("fixture:objects:refresh:v1");
    open_schema.property(
        trove_core::library::catalog::facts::TimeField::Published.property(),
        ItemSchemaValueType::Integer,
        ItemSchemaCardinality::One,
        true,
    );
    open_schema.property(
        trove_core::library::catalog::facts::TimeField::Published.civil_property(),
        ItemSchemaValueType::Integer,
        ItemSchemaCardinality::One,
        true,
    );
    open_schema.property(
        RATING100,
        ItemSchemaValueType::Integer,
        ItemSchemaCardinality::One,
        true,
    );
    apply(&lib, open_schema.mutations().unwrap()).await;

    let file_item =
        |temp: &str, types: &[&str], hex_prefix: &str, size: u64| ItemMutation::Create {
            temp_id: temp.into(),
            title: format!("{temp}.bin"),
            kind: ItemContentKind::File,
            types: types.iter().map(|t| (*t).into()).collect(),
            properties: Default::default(),
            file: Some(ItemFile {
                hash: format!("{hex_prefix:0<64}"),
                size,
                media_type: "application/octet-stream".into(),
            }),
        };

    // Seed one `trove:file`-typed file linked via representation and one standalone `trove:file`.
    let seeded = apply(
        &lib,
        vec![
            item("seed_work", &[WORK_TYPE]),
            item("seed_art", &[ARTIFACT_TYPE]),
            file_item("typed_linked_file", &[FILE_TYPE], "aa01", 100),
            file_item("typed_only_file", &[FILE_TYPE], "aa02", 200),
            link("seed_work", "seed_art", WORK_ARTIFACT_RELATION),
            ItemMutation::Link {
                temp_id: "typed_rep_edge".into(),
                parent: ItemRef::Temp("seed_art".into()),
                child: ItemRef::Temp("typed_linked_file".into()),
                relation: ARTIFACT_FILE_RELATION.into(),
                types: vec![],
                name: String::new(),
                order: ItemOrderTarget::End,
                properties: Default::default(),
            },
        ],
    )
    .await;
    let typed_rep_edge_id = lib
        .query(
            ItemQuery {
                scope: ItemQueryScope::Children {
                    parent: seeded["seed_art"].clone(),
                    relation: ARTIFACT_FILE_RELATION.into(),
                },
                predicate: ItemPredicate::default(),
                order: Vec::new(),
            },
            String::new(),
            4,
        )
        .await
        .unwrap()
        .entries[0]
        .edge
        .as_ref()
        .unwrap()
        .id
        .clone();

    let query = QueryRef {
        id: "trove:objects:files".into(),
        version: 1,
    };
    let objects_predicate = ItemPredicate::Or {
        predicates: vec![
            ItemPredicate::from(ItemFilter {
                types: vec![FILE_TYPE.into()],
                properties: Vec::new(),
            }),
            ItemPredicate::Exists {
                relation: ARTIFACT_FILE_RELATION.into(),
                direction: ItemRelationDirection::Incoming,
                edge_predicate: ItemEdgePredicate::default(),
                target_predicate: Box::new(ItemPredicate::default()),
            },
        ],
    };
    let registry = QueryRegistry::new(vec![QuerySpec {
        identity: query.clone(),
        scope: ItemQueryScope::All,
        predicate: objects_predicate.into(),
        result_unit: ResultUnit::Work,
    }])
    .unwrap();
    let def = ViewDefinition {
        identity: ViewRef {
            id: "trove:objects".into(),
            version: 1,
        },
        query,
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
        order: vec![],
        providers: vec![],
        tree: Node {
            id: "objects:root".into(),
            operation: Operation::Members {
                name: name(NameToken::FileHash),
                open: MemberOpen::File,
            },
        },
    };
    async fn materialize_expected(
        lib: &Library,
        registry: &QueryRegistry,
        def: &ViewDefinition,
    ) -> Vec<String> {
        let views = Views::new(lib, registry.clone(), vec![def.clone()]).unwrap();
        let plan = views.open(&def.identity).await.unwrap();
        let entries = views
            .materialize_directory(&def.identity, &plan.root, &plan.generation, 1024)
            .await
            .unwrap();
        entries.into_iter().map(|entry| entry.name).collect()
    }
    async fn list_via_namespace(ns: &Namespace, b: &DerivedBinding) -> Vec<String> {
        let mut names = Vec::new();
        let mut after = String::new();
        loop {
            let page = ns.page(b, &b.plan.root, &after, 32).await.unwrap();
            names.extend(page.entries.into_iter().map(|entry| entry.name));
            if !page.has_more {
                break;
            }
            after = page.through;
        }
        names
    }

    let plan = Views::new(&lib, registry.clone(), vec![def.clone()])
        .unwrap()
        .open(&def.identity)
        .await
        .unwrap();
    assert!(plan.objects_view_spec(&plan.root).is_some());
    let ns = Namespace::new(owner.clone());
    let initial_input = input(&lib).await;
    let prepared = ns
        .prepare(&saved_plan(&plan, &plan.root).unwrap(), &initial_input)
        .await
        .unwrap();
    let mut binding = DerivedBinding {
        input: initial_input,
        plan: prepared,
        generation_id: uuid::Uuid::now_v7().to_string(),
    };
    assert_eq!(
        list_via_namespace(&ns, &binding).await,
        materialize_expected(&lib, &registry, &def).await
    );

    // 1. Regular online publish adding `Work -> Artifact -> representation -> untyped File`
    // MUST return Partial (NOT Full!) and match full rebuild 100%.
    let online = apply(
        &lib,
        vec![
            item("online_work", &[WORK_TYPE]),
            item("online_art_1", &[ARTIFACT_TYPE]),
            file_item("online_untyped_file", &[], "bb01", 300),
            link("online_work", "online_art_1", WORK_ARTIFACT_RELATION),
            link(
                "online_art_1",
                "online_untyped_file",
                ARTIFACT_FILE_RELATION,
            ),
        ],
    )
    .await;
    let refresh = step(&ns, &lib, &mut binding).await;
    match refresh {
        DerivedRefresh::Partial {
            dirty_directories,
            dirty_subtrees,
            root_append,
            ..
        } => {
            assert_eq!(
                dirty_directories,
                BTreeSet::from([binding.plan.root.key.clone()])
            );
            assert!(dirty_subtrees.is_empty());
            assert!(root_append.is_none());
        }
        other => panic!("expected Partial for regular online publish on _objects, got {other:?}"),
    }
    binding.generation_id = uuid::Uuid::now_v7().to_string();
    let visible_after_publish = list_via_namespace(&ns, &binding).await;
    assert_eq!(
        visible_after_publish,
        materialize_expected(&lib, &registry, &def).await
    );
    assert_eq!(visible_after_publish.len(), 3);

    // 2. Adding a SECOND `representation` edge to the already-visible untyped File -> Unchanged.
    let second = apply(
        &lib,
        vec![
            item("online_art_2", &[ARTIFACT_TYPE]),
            ItemMutation::Link {
                temp_id: uuid::Uuid::now_v7().to_string(),
                parent: ItemRef::Id(online["online_work"].clone()),
                child: ItemRef::Temp("online_art_2".into()),
                relation: WORK_ARTIFACT_RELATION.into(),
                types: vec![],
                name: String::new(),
                order: ItemOrderTarget::End,
                properties: Default::default(),
            },
            ItemMutation::Link {
                temp_id: uuid::Uuid::now_v7().to_string(),
                parent: ItemRef::Temp("online_art_2".into()),
                child: ItemRef::Id(online["online_untyped_file"].clone()),
                relation: ARTIFACT_FILE_RELATION.into(),
                types: vec![],
                name: String::new(),
                order: ItemOrderTarget::End,
                properties: Default::default(),
            },
        ],
    )
    .await;
    assert!(matches!(
        step(&ns, &lib, &mut binding).await,
        DerivedRefresh::Unchanged(_)
    ));

    // 3. Unrelated Work edit (title + rating) -> Unchanged.
    apply(
        &lib,
        vec![
            ItemMutation::SetTitle {
                item: ItemRef::Id(online["online_work"].clone()),
                title: "Edited Title".into(),
            },
            ItemMutation::SetProperty {
                item: ItemRef::Id(online["online_work"].clone()),
                key: RATING100.into(),
                value: Some(json!(90)),
            },
        ],
    )
    .await;
    assert!(matches!(
        step(&ns, &lib, &mut binding).await,
        DerivedRefresh::Unchanged(_)
    ));

    // 4. Removing ONE of two incoming `representation` edges from untyped File -> Unchanged.
    let art2_edge_id = lib
        .query(
            ItemQuery {
                scope: ItemQueryScope::Children {
                    parent: second["online_art_2"].clone(),
                    relation: ARTIFACT_FILE_RELATION.into(),
                },
                predicate: ItemPredicate::default(),
                order: Vec::new(),
            },
            String::new(),
            4,
        )
        .await
        .unwrap()
        .entries[0]
        .edge
        .as_ref()
        .unwrap()
        .id
        .clone();
    apply(
        &lib,
        vec![ItemMutation::Unlink {
            edge_id: art2_edge_id,
        }],
    )
    .await;
    assert!(matches!(
        step(&ns, &lib, &mut binding).await,
        DerivedRefresh::Unchanged(_)
    ));

    // 5. Removing the LAST incoming `representation` edge from untyped File -> Partial (NOT Full!),
    // removing it from visible entries with exact full-rebuild parity.
    let art1_edge_id = lib
        .query(
            ItemQuery {
                scope: ItemQueryScope::Children {
                    parent: online["online_art_1"].clone(),
                    relation: ARTIFACT_FILE_RELATION.into(),
                },
                predicate: ItemPredicate::default(),
                order: Vec::new(),
            },
            String::new(),
            4,
        )
        .await
        .unwrap()
        .entries[0]
        .edge
        .as_ref()
        .unwrap()
        .id
        .clone();
    apply(
        &lib,
        vec![ItemMutation::Unlink {
            edge_id: art1_edge_id,
        }],
    )
    .await;
    assert!(matches!(
        step(&ns, &lib, &mut binding).await,
        DerivedRefresh::Partial { .. }
    ));
    binding.generation_id = uuid::Uuid::now_v7().to_string();
    let visible_after_unlink = list_via_namespace(&ns, &binding).await;
    assert_eq!(
        visible_after_unlink,
        materialize_expected(&lib, &registry, &def).await
    );
    assert_eq!(visible_after_unlink.len(), 2);

    // 6. Removing the LAST incoming `representation` edge from a `trove:file`-typed File ->
    // rechecks `trove:file` and stays Unchanged!
    apply(
        &lib,
        vec![ItemMutation::Unlink {
            edge_id: typed_rep_edge_id,
        }],
    )
    .await;
    assert!(matches!(
        step(&ns, &lib, &mut binding).await,
        DerivedRefresh::Unchanged(_)
    ));
    assert_eq!(
        list_via_namespace(&ns, &binding).await,
        materialize_expected(&lib, &registry, &def).await
    );

    // 7. A single multi-page commit of unrelated metadata has no File targets.
    apply(
        &lib,
        (0..260).map(|i| item(&format!("note-{i}"), &[])).collect(),
    )
    .await;
    assert!(matches!(
        step(&ns, &lib, &mut binding).await,
        DerivedRefresh::Unchanged(_)
    ));
    assert_eq!(
        list_via_namespace(&ns, &binding).await,
        materialize_expected(&lib, &registry, &def).await
    );

    // 8. Even with a complete summary, 257 distinct File targets exceed
    // the independent visibility probe budget.
    apply(
        &lib,
        (0..257)
            .map(|i| {
                file_item(
                    &format!("target-{i}"),
                    &[FILE_TYPE],
                    &format!("cc{i:04x}"),
                    1,
                )
            })
            .collect(),
    )
    .await;
    assert!(matches!(
        step(&ns, &lib, &mut binding).await,
        DerivedRefresh::Full(_)
    ));

    drop(lib);
    drop(ns);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn location_tree_with_related_author_exists_predicate_invalidates_on_author_property_change()
{
    use trove_core::library::{
        ItemEdgePredicate,
        catalog::{
            ARTIFACT_FILE_RELATION, ARTIFACT_TYPE, AUTHOR_TYPE, AUTHORED_RELATION, FILE_TYPE,
            LOCATED_AT_RELATION, SOURCE_LOCATION_TYPE, WORK_ARTIFACT_RELATION, WORK_TYPE,
            facts::{MEDIA_ROLE, SOURCE_PARENT_DIR, SOURCE_REL_PATH, SOURCE_ROOT_ID},
        },
    };

    let dir = tempfile::tempdir().unwrap();
    let owner = Owner::open(&format!(
        "sqlite:{}",
        dir.path().join("location-tree-related-pred.db").display()
    ))
    .await
    .unwrap();
    let lib = Library::local(owner.clone(), "location-tree-related-pred");
    lib.catalog().initialize().await.unwrap();

    let mut extra_schema = SchemaSet::new("test:location_author_filter");
    extra_schema.property(
        "test:author_approved",
        ItemSchemaValueType::Integer,
        ItemSchemaCardinality::One,
        true,
    );
    apply(&lib, extra_schema.mutations().unwrap()).await;

    let mut author_props = ItemProperties::default();
    author_props.insert("test:author_approved".into(), json!(1));
    let mut loc_props = ItemProperties::default();
    loc_props.insert(SOURCE_ROOT_ID.into(), json!("root-mac"));
    loc_props.insert(SOURCE_PARENT_DIR.into(), json!("photos"));
    loc_props.insert(SOURCE_REL_PATH.into(), json!("photos/approved.jpg"));

    let mut rep_props = ItemProperties::default();
    rep_props.insert(MEDIA_ROLE.into(), json!("primary"));

    let seeded = apply(
        &lib,
        vec![
            ItemMutation::Create {
                temp_id: "author".into(),
                title: "Approved Author".into(),
                kind: ItemContentKind::Metadata,
                types: vec![AUTHOR_TYPE.into()],
                properties: author_props,
                file: None,
            },
            item("work", &[WORK_TYPE]),
            item("art", &[ARTIFACT_TYPE]),
            ItemMutation::Create {
                temp_id: "file".into(),
                title: "approved.jpg".into(),
                kind: ItemContentKind::File,
                types: vec![FILE_TYPE.into()],
                properties: Default::default(),
                file: Some(ItemFile {
                    hash: "cc".repeat(32),
                    size: 128,
                    media_type: "image/jpeg".into(),
                }),
            },
            ItemMutation::Create {
                temp_id: "loc".into(),
                title: "approved.jpg".into(),
                kind: ItemContentKind::Metadata,
                types: vec![SOURCE_LOCATION_TYPE.into()],
                properties: loc_props,
                file: None,
            },
            link("author", "work", AUTHORED_RELATION),
            link("work", "art", WORK_ARTIFACT_RELATION),
            ItemMutation::Link {
                temp_id: uuid::Uuid::now_v7().to_string(),
                parent: ItemRef::Temp("art".into()),
                child: ItemRef::Temp("file".into()),
                relation: ARTIFACT_FILE_RELATION.into(),
                types: vec![],
                name: String::new(),
                order: ItemOrderTarget::End,
                properties: rep_props,
            },
            link("art", "loc", LOCATED_AT_RELATION),
        ],
    )
    .await;

    // Build a LocationTree view whose Work selection requires an incoming
    // `authored` Author with `test:author_approved == 1`.
    let query = QueryRef {
        id: "test:location_approved_author".into(),
        version: 1,
    };
    let selection_predicate = ItemPredicate::And {
        predicates: vec![
            ItemPredicate::from(ItemFilter {
                types: vec![WORK_TYPE.into()],
                properties: Vec::new(),
            }),
            ItemPredicate::Exists {
                relation: AUTHORED_RELATION.into(),
                direction: ItemRelationDirection::Incoming,
                edge_predicate: ItemEdgePredicate::default(),
                target_predicate: Box::new(ItemPredicate::from(ItemFilter {
                    types: vec![AUTHOR_TYPE.into()],
                    properties: vec![ItemPropertyFilter {
                        path: vec!["test:author_approved".into()],
                        operator: ItemPropertyOperator::Eq,
                        value: ItemScalar::Integer(1),
                    }],
                })),
            },
        ],
    };
    let registry = QueryRegistry::new(vec![QuerySpec {
        identity: query.clone(),
        scope: ItemQueryScope::All,
        predicate: selection_predicate.into(),
        result_unit: ResultUnit::Work,
    }])
    .unwrap();
    let def = ViewDefinition {
        identity: ViewRef {
            id: "test:approved_locations".into(),
            version: 1,
        },
        query,
        unit: DateUnitSelector::Identity,
        dates: DatePolicy {
            fields: vec![presets::field(
                trove_core::library::catalog::facts::TimeField::Published,
                DateSourceSelector::Unit,
            )],
            reduce: DateSourceReduce::Earliest,
            group_tz: DateTimeZone::Named { name: "UTC".into() },
        },
        minimum_date: None,
        order: vec![ItemQueryOrder::Title {
            direction: ItemSortDirection::Asc,
        }],
        providers: Vec::new(),
        tree: Node {
            id: "approved:locations".into(),
            operation: Operation::LocationTree {
                tree: presets::location_tree_spec(),
                name: name(NameToken::OriginalName),
            },
        },
    };
    let plan = Views::new(&lib, registry, vec![def.clone()])
        .unwrap()
        .open(&def.identity)
        .await
        .unwrap();
    assert!(
        !plan.has_local_anchors(),
        "Exists selection predicate must disqualify owner-local LocationTree shortcut"
    );

    let ns = Namespace::new(owner.clone());
    let initial_input = input(&lib).await;
    let prepared = ns
        .prepare(&saved_plan(&plan, &plan.root).unwrap(), &initial_input)
        .await
        .unwrap();
    let mut binding = DerivedBinding {
        input: initial_input,
        plan: prepared,
        generation_id: uuid::Uuid::now_v7().to_string(),
    };
    let initial_page = ns.page(&binding, &binding.plan.root, "", 32).await.unwrap();
    assert_eq!(
        initial_page
            .entries
            .iter()
            .map(|e| e.name.as_str())
            .collect::<Vec<_>>(),
        vec!["photos"]
    );

    // Mutate ONLY the Author's `test:author_approved` from 1 -> 0 (touching ZERO
    // Work, Artifact, File, or SourceLocation items). Must NOT return Unchanged!
    apply(
        &lib,
        vec![ItemMutation::SetProperty {
            item: ItemRef::Id(seeded["author"].clone()),
            key: "test:author_approved".into(),
            value: Some(json!(0)),
        }],
    )
    .await;
    let refresh = step(&ns, &lib, &mut binding).await;
    assert!(
        matches!(refresh, DerivedRefresh::Full(_)),
        "LocationTree with Exists(authored) Author predicate must invalidate when Author property changes, got {refresh:?}"
    );
    binding.generation_id = uuid::Uuid::now_v7().to_string();
    let updated_page = ns.page(&binding, &binding.plan.root, "", 32).await.unwrap();
    assert!(
        updated_page.entries.is_empty(),
        "excluding the Author must remove its Work from the LocationTree view"
    );

    drop(lib);
    drop(ns);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn objects_view_multi_page_first_links_merges_candidates_before_visibility_proof() {
    use trove_core::library::{
        ItemEdgePredicate,
        catalog::{ARTIFACT_FILE_RELATION, ARTIFACT_TYPE, FILE_TYPE},
    };
    use weft_core::items::ItemReadVersion;

    let dir = tempfile::tempdir().unwrap();
    let owner = Owner::open(&format!(
        "sqlite:{}",
        dir.path().join("objects-multi-page.db").display()
    ))
    .await
    .unwrap();
    let lib = Library::local(owner.clone(), "objects-multi-page");
    let mut open_schema = SchemaSet::new("fixture:objects:multi-page:v1");
    open_schema.property(
        trove_core::library::catalog::facts::TimeField::Published.property(),
        ItemSchemaValueType::Integer,
        ItemSchemaCardinality::One,
        true,
    );
    open_schema.property(
        trove_core::library::catalog::facts::TimeField::Published.civil_property(),
        ItemSchemaValueType::Integer,
        ItemSchemaCardinality::One,
        true,
    );
    apply(&lib, open_schema.mutations().unwrap()).await;

    let file_item =
        |temp: &str, types: &[&str], hex_prefix: &str, size: u64| ItemMutation::Create {
            temp_id: temp.into(),
            title: format!("{temp}.bin"),
            kind: ItemContentKind::File,
            types: types.iter().map(|t| (*t).into()).collect(),
            properties: Default::default(),
            file: Some(ItemFile {
                hash: format!("{hex_prefix:0<64}"),
                size,
                media_type: "application/octet-stream".into(),
            }),
        };
    let link_id = |parent_temp: &str, child_id: &str| ItemMutation::Link {
        temp_id: uuid::Uuid::now_v7().to_string(),
        parent: ItemRef::Temp(parent_temp.into()),
        child: ItemRef::Id(child_id.into()),
        relation: ARTIFACT_FILE_RELATION.into(),
        types: vec![],
        name: String::new(),
        order: ItemOrderTarget::End,
        properties: Default::default(),
    };

    // Seed:
    // - `typed_seed`: visible via `trove:file`
    // - `prelinked_file`: untyped File already visible via `art_0`
    // - `hidden_file`: untyped File with ZERO incoming `representation` edges (invisible at v0)
    let seeded = apply(
        &lib,
        vec![
            file_item("typed_seed", &[FILE_TYPE], "aa01", 100),
            item("art_0", &[ARTIFACT_TYPE]),
            file_item("prelinked_file", &[], "bb01", 200),
            link("art_0", "prelinked_file", ARTIFACT_FILE_RELATION),
            file_item("hidden_file", &[], "cc01", 300),
            file_item("parallel_file", &[], "cc02", 400),
        ],
    )
    .await;
    let hidden_file_id = seeded["hidden_file"].clone();
    let prelinked_file_id = seeded["prelinked_file"].clone();

    let query = QueryRef {
        id: "trove:objects:files".into(),
        version: 1,
    };
    let objects_predicate = ItemPredicate::Or {
        predicates: vec![
            ItemPredicate::from(ItemFilter {
                types: vec![FILE_TYPE.into()],
                properties: Vec::new(),
            }),
            ItemPredicate::Exists {
                relation: ARTIFACT_FILE_RELATION.into(),
                direction: ItemRelationDirection::Incoming,
                edge_predicate: ItemEdgePredicate::default(),
                target_predicate: Box::new(ItemPredicate::default()),
            },
        ],
    };
    let registry = QueryRegistry::new(vec![QuerySpec {
        identity: query.clone(),
        scope: ItemQueryScope::All,
        predicate: objects_predicate.into(),
        result_unit: ResultUnit::Work,
    }])
    .unwrap();
    let def = ViewDefinition {
        identity: ViewRef {
            id: "trove:objects".into(),
            version: 1,
        },
        query,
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
        order: vec![],
        providers: vec![],
        tree: Node {
            id: "objects:root".into(),
            operation: Operation::Members {
                name: name(NameToken::FileHash),
                open: MemberOpen::File,
            },
        },
    };
    async fn materialize_expected(
        lib: &Library,
        registry: &QueryRegistry,
        def: &ViewDefinition,
    ) -> Vec<String> {
        let views = Views::new(lib, registry.clone(), vec![def.clone()]).unwrap();
        let plan = views.open(&def.identity).await.unwrap();
        let entries = views
            .materialize_directory(&def.identity, &plan.root, &plan.generation, 1024)
            .await
            .unwrap();
        entries.into_iter().map(|entry| entry.name).collect()
    }
    async fn list_via_namespace(ns: &Namespace, b: &DerivedBinding) -> Vec<String> {
        let mut names = Vec::new();
        let mut after = String::new();
        loop {
            let page = ns.page(b, &b.plan.root, &after, 64).await.unwrap();
            names.extend(page.entries.into_iter().map(|entry| entry.name));
            if !page.has_more {
                break;
            }
            after = page.through;
        }
        names
    }
    async fn count_summary_pages(
        owner: &Owner,
        space: weft_core::items::ItemSpaceKey,
        from: ItemReadVersion,
        target: ItemReadVersion,
    ) -> usize {
        owner
            .storage(move |store| {
                Box::pin(async move {
                    let mut cursor = from;
                    let mut pages = 0usize;
                    while cursor != target {
                        let page = store
                            .item_change_summary_page_through(
                                &space,
                                &cursor,
                                &target,
                                target.change_head,
                            )
                            .await
                            .map_err(|e| weft_core::ConnectError::internal(format!("{e:?}")))?
                            .expect("expected summary page");
                        assert_ne!(page.through, cursor);
                        cursor = page.through;
                        pages += 1;
                    }
                    Ok(pages)
                })
            })
            .await
            .unwrap()
    }

    let plan = Views::new(&lib, registry.clone(), vec![def.clone()])
        .unwrap()
        .open(&def.identity)
        .await
        .unwrap();
    let ns = Namespace::new(owner.clone());
    let initial_input = input(&lib).await;
    let prepared = ns
        .prepare(&saved_plan(&plan, &plan.root).unwrap(), &initial_input)
        .await
        .unwrap();
    let mut binding = DerivedBinding {
        input: initial_input.clone(),
        plan: prepared,
        generation_id: uuid::Uuid::now_v7().to_string(),
    };
    let initial_visible = list_via_namespace(&ns, &binding).await;
    assert_eq!(initial_visible.len(), 2);
    assert_eq!(
        initial_visible,
        materialize_expected(&lib, &registry, &def).await
    );

    // 1. Multi-page first-links window:
    // - Commit A (summary page 1): Artifact A links `representation` to `hidden_file`.
    // - 9 small padding commits (32 items each, keeping each commit well below the 16 KiB
    //   single-page byte cap while pushing the window past MAX_CHANGE_SUMMARY_IDS = 256).
    // - Commit B (summary page 2+): Artifact B links `representation` to `hidden_file`.
    // Both parents must be tracked before looking for an unaffected live edge.
    apply(
        &lib,
        vec![
            item("art_a", &[ARTIFACT_TYPE]),
            link_id("art_a", &hidden_file_id),
        ],
    )
    .await;
    for batch in 0..9u32 {
        let mut pad = Vec::with_capacity(32);
        for i in 0..32u32 {
            pad.push(item(&format!("pad_p1_{batch}_{i}"), &[]));
        }
        apply(&lib, pad).await;
    }
    apply(
        &lib,
        vec![
            item("art_b", &[ARTIFACT_TYPE]),
            link_id("art_b", &hidden_file_id),
        ],
    )
    .await;

    let after_first_links = input(&lib).await;
    let pages = count_summary_pages(
        &owner,
        lib.space(),
        binding.input.version.clone(),
        after_first_links.version.clone(),
    )
    .await;
    assert!(
        pages >= 2,
        "window must span >= 2 summary pages to exercise multi-page merging, got {pages}"
    );

    let refresh = step(&ns, &lib, &mut binding).await;
    match refresh {
        DerivedRefresh::Partial {
            dirty_directories,
            dirty_subtrees,
            root_append,
            ..
        } => {
            assert_eq!(
                dirty_directories,
                BTreeSet::from([binding.plan.root.key.clone()])
            );
            assert!(dirty_subtrees.is_empty());
            assert!(root_append.is_none());
        }
        other => panic!(
            "multi-page first links for invisible untyped File must return Partial (not Unchanged/Full), got {other:?}"
        ),
    }
    binding.generation_id = uuid::Uuid::now_v7().to_string();
    let visible_after_first_links = list_via_namespace(&ns, &binding).await;
    assert_eq!(
        visible_after_first_links,
        materialize_expected(&lib, &registry, &def).await
    );
    assert_eq!(visible_after_first_links.len(), 3);
    assert!(
        visible_after_first_links
            .iter()
            .any(|name| name.starts_with("cc01")),
        "hidden_file must become visible after multi-page first links: {visible_after_first_links:?}"
    );

    // 2. Multi-page additional links to an ALREADY-visible untyped File (`prelinked_file`,
    // which already has an unaffected live edge from `art_0`) must stay Unchanged.
    apply(
        &lib,
        vec![
            item("art_c", &[ARTIFACT_TYPE]),
            link_id("art_c", &prelinked_file_id),
        ],
    )
    .await;
    for batch in 0..9u32 {
        let mut pad = Vec::with_capacity(32);
        for i in 0..32u32 {
            pad.push(item(&format!("pad_p2_{batch}_{i}"), &[]));
        }
        apply(&lib, pad).await;
    }
    apply(
        &lib,
        vec![
            item("art_d", &[ARTIFACT_TYPE]),
            link_id("art_d", &prelinked_file_id),
        ],
    )
    .await;

    let after_extra_links = input(&lib).await;
    let extra_pages = count_summary_pages(
        &owner,
        lib.space(),
        binding.input.version.clone(),
        after_extra_links.version.clone(),
    )
    .await;
    assert!(
        extra_pages >= 2,
        "window must span >= 2 summary pages, got {extra_pages}"
    );
    assert!(
        matches!(
            step(&ns, &lib, &mut binding).await,
            DerivedRefresh::Unchanged(_)
        ),
        "already-visible untyped File gaining links across multiple summary pages must stay Unchanged"
    );

    // 3. A single multi-page commit adds two edge IDs with identical endpoints.
    // The summary contains one relation tuple, but neither edge existed before.
    let mut parallel = vec![
        item("parallel_art", &[ARTIFACT_TYPE]),
        link_id("parallel_art", &seeded["parallel_file"]),
        link_id("parallel_art", &seeded["parallel_file"]),
    ];
    parallel.extend((0..260).map(|i| item(&format!("parallel_note_{i}"), &[])));
    let receipt = lib
        .apply(uuid::Uuid::now_v7().to_string(), None, parallel)
        .await
        .unwrap();
    assert_eq!(receipt.created_edges.len(), 2);
    let from = binding.input.version.clone();
    let target = input(&lib).await;
    owner
        .storage(move |store| {
            Box::pin(async move {
                let version = &target.version;
                let summary = store
                    .item_change_summary_window_through_filtered(
                        &target.space,
                        &from,
                        version,
                        version.change_head,
                        |_| true,
                    )
                    .await
                    .unwrap()
                    .unwrap()
                    .summary;
                assert_eq!(summary.created_item_ids.len(), 261);
                assert_eq!(summary.added_edges.len(), 1);
                Ok(())
            })
        })
        .await
        .unwrap();
    assert!(matches!(
        step(&ns, &lib, &mut binding).await,
        DerivedRefresh::Partial { dirty_directories, .. }
            if dirty_directories == BTreeSet::from([binding.plan.root.key.clone()])
    ));
    binding.generation_id = uuid::Uuid::now_v7().to_string();
    let visible = list_via_namespace(&ns, &binding).await;
    assert_eq!(visible, materialize_expected(&lib, &registry, &def).await);
    assert_eq!(
        visible
            .iter()
            .filter(|name| name.starts_with("cc02"))
            .count(),
        1
    );

    // 4. Multi-page merge cardinality overflow (27 small commits of 10 distinct target
    // files each -> every single summary page is well below the 16 KiB byte cap and
    // non-overflowing, while merged 270 > MAX_CHANGE_SUMMARY_IDS) MUST fail closed
    // cleanly to `DerivedRefresh::Full`.
    for batch_idx in 0..27u32 {
        let mut mutations = Vec::new();
        for i in 0..10u32 {
            let f_temp = format!("ov_file_{batch_idx}_{i}");
            let a_temp = format!("ov_art_{batch_idx}_{i}");
            mutations.push(item(&a_temp, &[ARTIFACT_TYPE]));
            mutations.push(file_item(
                &f_temp,
                &[],
                &format!("dd{batch_idx:02x}{i:04x}"),
                u64::from(batch_idx * 1000 + i + 1),
            ));
            mutations.push(link(&a_temp, &f_temp, ARTIFACT_FILE_RELATION));
        }
        apply(&lib, mutations).await;
    }
    let after_overflow = input(&lib).await;
    let overflow_pages = count_summary_pages(
        &owner,
        lib.space(),
        binding.input.version.clone(),
        after_overflow.version.clone(),
    )
    .await;
    assert!(
        overflow_pages >= 2,
        "window of small commits should span >= 2 non-overflowing summary pages, got {overflow_pages}"
    );
    assert!(
        matches!(step(&ns, &lib, &mut binding).await, DerivedRefresh::Full(_)),
        "multi-page candidate merge exceeding MAX_CHANGE_SUMMARY_IDS must fail closed to Full"
    );

    drop(lib);
    drop(ns);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn non_partitioned_rated_view_pages_pure_metadata_commits_as_unchanged() {
    use trove_core::library::catalog::{
        CATALOG_TYPE,
        facts::{BODY_FORMAT_PROPERTY, SUMMARY_PROPERTY, ext_patch_mutations},
    };
    use weft_core::items::ItemChangeDelta;

    let dir = tempfile::tempdir().unwrap();
    let owner = Owner::open(&format!(
        "sqlite:{}",
        dir.path().join("rated-paged-meta.db").display()
    ))
    .await
    .unwrap();
    let lib = Library::local(owner.clone(), "rated-paged-meta");
    lib.catalog().initialize().await.unwrap();
    let ns = Namespace::new(owner.clone());

    let mut rating_schema = SchemaSet::new("test:rated_paged");
    rating_schema.property(
        "test:rating",
        ItemSchemaValueType::Integer,
        ItemSchemaCardinality::One,
        true,
    );
    apply(&lib, rating_schema.mutations().unwrap()).await;

    // Seed 300 rated Works (> MAX_CHANGE_SUMMARY_IDS = 256) in bounded batches.
    let mut work_ids = Vec::with_capacity(300);
    for batch in 0..6u32 {
        let mut mutations = Vec::with_capacity(100);
        for i in 0..50u32 {
            let idx = batch * 50 + i;
            let temp = format!("work-{idx}");
            mutations.push(item(&temp, &[CATALOG_TYPE, WORK_TYPE]));
            mutations.push(ItemMutation::SetProperty {
                item: ItemRef::Temp(temp),
                key: "test:rating".into(),
                value: Some(json!(5)),
            });
        }
        let created = apply(&lib, mutations).await;
        for i in 0..50u32 {
            let idx = batch * 50 + i;
            work_ids.push(created[&format!("work-{idx}")].clone());
        }
    }

    let mut rated = bind(&lib, &ns, true).await;
    let initial_version = rated.input.version.clone();

    // Commit 1 (90 works): pure `trove:ext` patches.
    let mut ext_batch_1 = Vec::new();
    for (idx, work_id) in work_ids[0..90].iter().enumerate() {
        let mut patch = serde_json::Map::new();
        patch.insert("enrichment_batch".into(), json!(1));
        patch.insert("ordinal".into(), json!(idx));
        ext_batch_1
            .extend(ext_patch_mutations(ItemRef::Id(work_id.clone()), None, &patch).unwrap());
    }
    apply(&lib, ext_batch_1).await;

    // Commit 2 (90 works): pure `trove:summary` + `trove:body_format` writes.
    let mut summary_batch = Vec::new();
    for (idx, work_id) in work_ids[90..180].iter().enumerate() {
        summary_batch.push(ItemMutation::SetProperty {
            item: ItemRef::Id(work_id.clone()),
            key: SUMMARY_PROPERTY.into(),
            value: Some(json!(format!("Summary text for work {idx}"))),
        });
        summary_batch.push(ItemMutation::SetProperty {
            item: ItemRef::Id(work_id.clone()),
            key: BODY_FORMAT_PROPERTY.into(),
            value: Some(json!("plain")),
        });
    }
    apply(&lib, summary_batch).await;

    // Commit 3 (90 works): pure `trove:ext` + `trove:summary` writes.
    let mut mixed_meta_batch = Vec::new();
    for (idx, work_id) in work_ids[180..270].iter().enumerate() {
        let mut patch = serde_json::Map::new();
        patch.insert("enrichment_batch".into(), json!(3));
        mixed_meta_batch
            .extend(ext_patch_mutations(ItemRef::Id(work_id.clone()), None, &patch).unwrap());
        mixed_meta_batch.push(ItemMutation::SetProperty {
            item: ItemRef::Id(work_id.clone()),
            key: SUMMARY_PROPERTY.into(),
            value: Some(json!(format!("Mixed metadata summary {idx}"))),
        });
    }
    apply(&lib, mixed_meta_batch).await;

    // Commits 4+: spill long descriptions (> 2 KiB) into real `trove:work_body`
    // items on the remaining 30 distinct Works, pushing total touched items to 300+ (> 256).
    let long_body = "Long metadata description paragraph. ".repeat(80);
    for work_id in &work_ids[270..300] {
        let body_id = lib
            .catalog()
            .upsert_work_body(work_id, &long_body, Some("markdown"))
            .await
            .unwrap();
        assert!(
            body_id.is_some(),
            "body > 2 KiB must create trove:work_body"
        );
    }

    let after_meta = input(&lib).await;
    let space = lib.space();
    let from_check = initial_version.clone();
    let target_check = after_meta.version.clone();
    let (unpaged_overflow, summary_pages) = owner
        .storage(move |store| {
            Box::pin(async move {
                let unpaged = store
                    .item_change_summary(&space, &from_check, &target_check)
                    .await
                    .map_err(|e| weft_core::ConnectError::internal(format!("{e:?}")))?;
                let mut cursor = from_check;
                let mut pages = 0usize;
                while cursor != target_check {
                    let page = store
                        .item_change_summary_page_through(
                            &space,
                            &cursor,
                            &target_check,
                            target_check.change_head,
                        )
                        .await
                        .map_err(|e| weft_core::ConnectError::internal(format!("{e:?}")))?
                        .expect("each bounded pure-meta commit must retain a summary page");
                    assert_ne!(page.through, cursor);
                    cursor = page.through;
                    pages += 1;
                }
                Ok((matches!(unpaged, ItemChangeDelta::Overflow), pages))
            })
        })
        .await
        .unwrap();
    assert!(
        unpaged_overflow,
        "coalesced pure-meta commits spanning 300+ items must overflow unpaged item_change_summary"
    );
    assert!(
        summary_pages >= 2,
        "coalesced window must span >= 2 summary pages, got {summary_pages}"
    );

    // Non-partitioned `rated` view MUST certify `Unchanged` (zero rebuild) via paged summaries.
    let refresh = step(&ns, &lib, &mut rated).await;
    assert!(
        matches!(refresh, DerivedRefresh::Unchanged(_)),
        "coalesced sequential pure-metadata commits against non-partitioned rated view must certify Unchanged, got {refresh:?}"
    );

    // Subsequent multi-page window that ALSO mutates a view-relevant property (`test:rating`)
    // must NOT falsely certify `Unchanged`.
    apply(
        &lib,
        vec![ItemMutation::SetProperty {
            item: ItemRef::Id(work_ids[0].clone()),
            key: "test:rating".into(),
            value: Some(json!(2)),
        }],
    )
    .await;
    for chunk in work_ids[1..281].chunks(70) {
        let mut mutations = Vec::new();
        for work_id in chunk {
            mutations.push(ItemMutation::SetProperty {
                item: ItemRef::Id(work_id.clone()),
                key: SUMMARY_PROPERTY.into(),
                value: Some(json!("post-rating summary update")),
            });
        }
        apply(&lib, mutations).await;
    }
    let after_rating_change = step(&ns, &lib, &mut rated).await;
    assert!(
        matches!(
            after_rating_change,
            DerivedRefresh::Partial { .. } | DerivedRefresh::Full(_)
        ),
        "rating change coalesced with multi-page pure-meta commits must refresh rated view, got {after_rating_change:?}"
    );

    // One atomic commit can also span pages. A relevant owner among otherwise
    // disjoint changes must never be skipped when the commit is certified.
    let metadata = |value: &str| {
        work_ids
            .iter()
            .map(|work| ItemMutation::SetProperty {
                item: ItemRef::Id(work.clone()),
                key: SUMMARY_PROPERTY.into(),
                value: Some(json!(value)),
            })
            .collect::<Vec<_>>()
    };
    let before = rated.input.version.change_head;
    apply(&lib, metadata("all unrelated")).await;
    assert!(matches!(
        step(&ns, &lib, &mut rated).await,
        DerivedRefresh::Unchanged(_)
    ));
    assert_eq!(rated.input.version.change_head, before + 1);
    let mut mixed = metadata("one rating changed");
    mixed.push(ItemMutation::SetProperty {
        item: ItemRef::Id(work_ids.last().unwrap().clone()),
        key: "test:rating".into(),
        value: Some(json!(1)),
    });
    apply(&lib, mixed).await;
    assert!(!matches!(
        step(&ns, &lib, &mut rated).await,
        DerivedRefresh::Unchanged(_)
    ));
    assert_eq!(rated.input.version.change_head, before + 2);

    drop(lib);
    drop(ns);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn additive_unrelated_schema_definitions_certify_unchanged_while_relevant_or_edited_fail_closed()
 {
    let dir = tempfile::tempdir().unwrap();
    let owner = Owner::open(&format!(
        "sqlite:{}",
        dir.path().join("schema_scope.db").display()
    ))
    .await
    .unwrap();
    let lib = Library::local(owner.clone(), "schema-scope");
    lib.catalog().initialize().await.unwrap();
    let ns = Namespace::new(owner.clone());

    let mut base_schema = SchemaSet::new("test:base");
    base_schema.property(
        "test:rating",
        ItemSchemaValueType::Integer,
        ItemSchemaCardinality::One,
        true,
    );
    apply(&lib, base_schema.mutations().unwrap()).await;

    let mut rated = bind(&lib, &ns, true).await;
    let mut source = bind(&lib, &ns, false).await;

    // 1. Adding brand-new schema definitions completely disjoint from both views'
    // footprints (for example a new feature's types/properties) certifies Unchanged.
    let mut unrelated = SchemaSet::new("test:unrelated-v2");
    unrelated.item_type("test:unrelated_entity");
    unrelated.property(
        "test:unrelated_metric",
        ItemSchemaValueType::Integer,
        ItemSchemaCardinality::One,
        true,
    );
    let created_defs = apply(&lib, unrelated.mutations().unwrap()).await;
    let refresh = step(&ns, &lib, &mut rated).await;
    assert!(
        matches!(refresh, DerivedRefresh::Unchanged(_)),
        "additive unrelated schema definitions must certify Unchanged for rated, got {refresh:?}"
    );
    let refresh_source = step(&ns, &lib, &mut source).await;
    assert!(
        matches!(refresh_source, DerivedRefresh::Unchanged(_)),
        "additive unrelated schema definitions must certify Unchanged for source, got {refresh_source:?}"
    );

    // 2. Editing an existing schema definition (`definition` property) must fail closed to Full.
    let prop_def_id = created_defs
        .iter()
        .find_map(|(temp, id)| temp.contains("unrelated_metric").then(|| id.clone()))
        .unwrap_or_else(|| created_defs.values().last().unwrap().clone());
    apply(
        &lib,
        vec![ItemMutation::SetProperty {
            item: ItemRef::Id(prop_def_id),
            key: "definition".into(),
            value: Some(json!({
                "name": "test:unrelated_metric",
                "value_type": "integer",
                "cardinality": "one",
                "value_index": false,
                "ref_types": []
            })),
        }],
    )
    .await;
    let edited = step(&ns, &lib, &mut rated).await;
    assert!(
        matches!(edited, DerivedRefresh::Full(_)),
        "editing an existing schema definition must fail closed to Full, got {edited:?}"
    );
    let edited_source = step(&ns, &lib, &mut source).await;
    assert!(
        matches!(edited_source, DerivedRefresh::Full(_)),
        "editing an existing schema definition must fail closed to Full for source, got {edited_source:?}"
    );

    // 3. Adding a new schema definition whose declared name intersects `source`'s
    // footprint (`test:source` relation) must fail closed to Full for `source` while
    // staying Unchanged for `rated`.
    let mut overlapping = SchemaSet::new("test:overlap");
    overlapping.relation("test:source", &[], &[], ItemSchemaCardinality::Many);
    apply(&lib, overlapping.mutations().unwrap()).await;
    let overlap_source = step(&ns, &lib, &mut source).await;
    assert!(
        matches!(overlap_source, DerivedRefresh::Full(_)),
        "schema definition intersecting source view footprint must fail closed to Full, got {overlap_source:?}"
    );
    let overlap_rated = step(&ns, &lib, &mut rated).await;
    assert!(
        matches!(overlap_rated, DerivedRefresh::Unchanged(_)),
        "schema definition disjoint from rated view footprint must stay Unchanged, got {overlap_rated:?}"
    );

    // 4. Creating an unrelated schema definition and deleting it in a coalesced
    // multi-commit window (so `touched_item_ids == created_item_ids` still holds
    // across the merged summary, while `alive == false` / `active == false`) must
    // still fail closed to Full via `weft_item_definition`.
    let mut temp_schema = SchemaSet::new("test:ephemeral");
    temp_schema.item_type("test:ephemeral_type");
    let ephemeral_ids = apply(&lib, temp_schema.mutations().unwrap()).await;
    let ephemeral_id = ephemeral_ids.values().next().unwrap().clone();
    apply(
        &lib,
        vec![ItemMutation::Delete {
            item: ItemRef::Id(ephemeral_id),
        }],
    )
    .await;
    let deleted_def_source = step(&ns, &lib, &mut source).await;
    assert!(
        matches!(deleted_def_source, DerivedRefresh::Full(_)),
        "coalesced create+delete of schema definition must fail closed to Full, got {deleted_def_source:?}"
    );

    drop(lib);
    drop(ns);
    owner.close().await.unwrap();
}
