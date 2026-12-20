use super::*;
use trove_core::library::{
    ItemContentKind, ItemFile, ItemMutation, ItemPredicate, ItemQueryOrder, ItemQueryScope,
    ItemRef, ItemSortDirection, Library,
    views::{
        names::{NameTemplate, NameToken},
        presets, *,
    },
};
use weft_core::client::Client;

#[tokio::test]
async fn compilation_rejects_stale_input_and_rebinds_the_saved_definition_after_reopen() {
    let temp = tempfile::tempdir().unwrap();
    let db = format!("sqlite:{}", temp.path().join("derived.db").display());
    let owner = Owner::open(&db).await.unwrap();
    let library = Library::new(Client::direct(owner.clone()), "derived");
    library.catalog().initialize().await.unwrap();
    let created = library
        .apply(
            "files".into(),
            None,
            ["alpha", "beta"]
                .into_iter()
                .map(|name| ItemMutation::Create {
                    temp_id: name.into(),
                    kind: ItemContentKind::File,
                    types: Vec::new(),
                    title: name.into(),
                    properties: Default::default(),
                    file: Some(ItemFile {
                        hash: "d1".repeat(32),
                        size: 1,
                        media_type: "application/octet-stream".into(),
                    }),
                })
                .collect(),
        )
        .await
        .unwrap();
    let query = QueryRef {
        id: "files".into(),
        version: 1,
    };
    let registry = QueryRegistry::new(vec![QuerySpec {
        identity: query.clone(),
        scope: ItemQueryScope::All,
        predicate: ItemPredicate::Ids {
            ids: created.created_items.values().cloned().collect(),
        }
        .into(),
        result_unit: ResultUnit::Artifact,
    }])
    .unwrap();
    let definition = ViewDefinition {
        identity: ViewRef {
            id: "saved-files".into(),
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
        providers: Vec::new(),
        tree: Node {
            id: "files".into(),
            operation: Operation::Members {
                name: NameTemplate {
                    tokens: vec![NameToken::Title],
                    separator: " ".into(),
                },
                open: MemberOpen::File,
            },
        },
    };
    let views = Views::new(&library, registry.clone(), vec![definition.clone()]).unwrap();
    let plan = views.open(&definition.identity).await.unwrap();
    let saved = mount_plan(&plan, &plan.root).unwrap();
    let input = DerivedInputVersion {
        space: library.space(),
        version: (&library.state().await.unwrap()).into(),
    };
    let namespace = Namespace::new(owner.clone());
    let prepared = namespace.prepare(&saved, &input).await.unwrap();
    let binding = DerivedBinding {
        generation_id: uuid::Uuid::now_v7().to_string(),
        input: input.clone(),
        plan: prepared,
    };
    let first = namespace
        .page(&binding, &binding.plan.root, "", 1)
        .await
        .unwrap();
    assert!(first.has_more);
    assert_eq!(first.entries[0].name, "alpha");
    assert!(
        matches!(&first.entries[0].target, DerivedTarget::File {canonical_item_id, ..} if canonical_item_id == &created.created_items["alpha"])
    );
    library
        .apply(
            "rename".into(),
            None,
            vec![ItemMutation::SetTitle {
                item: ItemRef::Id(created.created_items["alpha"].clone()),
                title: "changed".into(),
            }],
        )
        .await
        .unwrap();
    assert!(matches!(
        namespace
            .page(&binding, &binding.plan.root, &first.through, 1)
            .await,
        Err(CatalogError::StaleDirectory)
    ));
    let new_input = DerivedInputVersion {
        space: library.space(),
        version: (&library.state().await.unwrap()).into(),
    };
    drop(namespace);
    drop(views);
    drop(library);
    owner.close().await.unwrap();

    let reopened = Owner::open(&db).await.unwrap();
    let namespace = Namespace::new(reopened.clone());
    assert!(matches!(
        namespace.prepare(&saved, &input).await,
        Err(CatalogError::StaleDirectory)
    ));
    let plan = namespace.prepare(&saved, &new_input).await.unwrap();
    assert_eq!(plan.digest, saved.digest);
    assert_eq!(plan.root, saved.root);
    let refreshed = DerivedBinding {
        generation_id: uuid::Uuid::now_v7().to_string(),
        input: new_input,
        plan,
    };
    let page = namespace
        .page(&refreshed, &refreshed.plan.root, "", 2)
        .await
        .unwrap();
    assert!(!page.has_more);
    assert_eq!(
        page.entries
            .iter()
            .map(|e| e.name.as_str())
            .collect::<Vec<_>>(),
        ["beta", "changed"]
    );
    drop(namespace);
    reopened.close().await.unwrap();
}

mod generation;
mod managed_trash;
mod native_refresh;
mod paging;
mod pinned_import_days;
mod refresh_scope;
mod rule_hot_swap;
mod same_day;
mod similar_media;
mod snapshots;
use snapshots::{now_ns, snapshot_tree};

async fn published_names(
    catalog: &weft_mount_catalog::CatalogStore,
    mount: &str,
    root: OccurrenceId,
    expected: &std::collections::BTreeMap<String, String>,
) -> Vec<weft_mount_catalog::Entry> {
    let mut after = String::new();
    let mut seen = Vec::new();
    loop {
        let page = catalog.page(mount, root, &after, 43).await.unwrap();
        for entry in page.entries {
            assert_eq!(
                catalog.lookup(mount, root, &entry.name).await.unwrap(),
                entry
            );
            let file = catalog
                .page(mount, entry.occurrence_id, "", 2)
                .await
                .unwrap();
            assert!(!file.has_more);
            assert_eq!(file.entries.len(), 1);
            assert_eq!(&file.entries[0].canonical_item_id, &expected[&entry.name]);
            seen.push(entry);
        }
        if !page.has_more {
            break;
        }
        after = page.through;
    }
    assert_eq!(seen.len(), expected.len());
    seen
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn complete_directory_names_survive_catalog_publication_paging_and_reopen() {
    for (duplicates, suffix_match) in [(128, true), (150, false)] {
        Box::pin(check_published_directory(duplicates, suffix_match)).await;
    }
}

async fn check_published_directory(duplicates: usize, suffix_match: bool) {
    use std::collections::BTreeMap;
    use trove_core::library::catalog::WORK_TYPE;
    use weft_mount_catalog::{CatalogStore, MountConfig};

    let dir = tempfile::tempdir().unwrap();
    let db = format!("sqlite:{}", dir.path().join("names.db").display());
    let owner = Owner::open(&db).await.unwrap();
    let library = Library::local(owner.clone(), "directory-names");
    library.catalog().initialize().await.unwrap();
    let mut creates = vec![ItemMutation::Create {
        temp_id: "root".into(),
        title: "Root".into(),
        kind: ItemContentKind::Metadata,
        types: vec![weft_core::items::DIRECTORY_TYPE.into()],
        properties: Default::default(),
        file: None,
    }];
    for n in 0..duplicates + usize::from(suffix_match) {
        creates.push(ItemMutation::Create {
            temp_id: n.to_string(),
            title: if n == duplicates { "Alpha Z" } else { "Z" }.into(),
            kind: ItemContentKind::File,
            types: vec![WORK_TYPE.into()],
            properties: Default::default(),
            file: Some(ItemFile {
                hash: "ab".repeat(32),
                size: 1,
                media_type: "application/octet-stream".into(),
            }),
        });
    }
    let mut ids = BTreeMap::new();
    for chunk in creates.chunks(64) {
        ids.extend(
            library
                .apply(uuid::Uuid::now_v7().to_string(), None, chunk.to_vec())
                .await
                .unwrap()
                .created_items,
        );
    }
    let ns = Arc::new(Namespace::new(owner.clone()));
    let catalog = owner
        .storage(|store| Box::pin(async { Ok(CatalogStore::initialize(store).await.unwrap()) }))
        .await
        .unwrap()
        .with_derived_namespace(Some(ns.clone()));
    let mount = uuid::Uuid::now_v7().to_string();
    catalog
        .create_mount(&MountConfig {
            mount_id: mount.clone(),
            space: library.space(),
            root_item_id: ids.remove("root").unwrap(),
            max_realized_entries: 10_000,
        })
        .await
        .unwrap();
    let mut expected = BTreeMap::new();
    let mut definition = presets::native();
    let (tokens, base) = if suffix_match {
        expected.insert(
            "Alpha Z".into(),
            ids.remove(&duplicates.to_string()).unwrap(),
        );
        (vec![NameToken::Creator, NameToken::Title], "Z")
    } else {
        (
            vec![
                NameToken::ProviderCode,
                NameToken::Publication,
                NameToken::Creator,
                NameToken::Title,
            ],
            "unknown-source Z",
        )
    };
    let mut duplicate_ids: Vec<_> = ids.into_values().collect();
    duplicate_ids.sort();
    for (rank, id) in duplicate_ids.into_iter().enumerate() {
        let name = if rank == 0 {
            base.to_owned()
        } else {
            format!("{base} ({})", rank + 1)
        };
        expected.insert(name, id);
    }
    definition.tree = Node {
        id: "members".into(),
        operation: Operation::Members {
            name: NameTemplate {
                tokens,
                separator: " ".into(),
            },
            open: MemberOpen::Directory {
                next: Box::new(Node {
                    id: "file".into(),
                    operation: Operation::Members {
                        name: NameTemplate {
                            tokens: vec![NameToken::Title],
                            separator: " ".into(),
                        },
                        open: MemberOpen::File,
                    },
                }),
            },
        },
    };
    let views = Views::new(
        &library,
        presets::registry().unwrap(),
        vec![definition.clone()],
    )
    .unwrap();
    let plan = views.open(&definition.identity).await.unwrap();
    let candidate = catalog
        .begin_derived(
            &mount,
            &DerivedMount {
                boundary_id: uuid::Uuid::now_v7().to_string(),
                parent: OccurrenceId::ROOT,
                name: "Works".into(),
                plan: mount_plan(&plan, &plan.root).unwrap(),
            },
        )
        .await
        .unwrap();
    let binding = &candidate.binding;
    let root = &binding.plan.root;
    let first = ns.page(binding, root, "", 128).await.unwrap();
    assert!(first.has_more);
    let cached = ns.pending_pages.lock().unwrap().ordinary[0].entries.clone();
    for row in first.entries.iter().take(MAX_CACHED_DIRECTORIES + 1) {
        let DerivedTarget::Directory(child) = &row.target else {
            panic!("expected work directory")
        };
        let child_page = ns.page(binding, child, "", 128).await.unwrap();
        assert!(!child_page.has_more && child_page.entries.len() == 1);
        assert!(matches!(
            ns.page(binding, child, &first.through, 128).await,
            Err(CatalogError::Invalid)
        ));
    }
    {
        let cache = ns.pending_pages.lock().unwrap();
        assert_eq!(cache.iter().count(), 1);
        assert!(cache.ordinary[0].entries.ptr_eq(&cached));
    }
    let mut corrupted: PageCursor = serde_json::from_str(&first.through).unwrap();
    corrupted.offset -= 1;
    assert!(matches!(
        ns.page(
            binding,
            root,
            &serde_json::to_string(&corrupted).unwrap(),
            128
        )
        .await,
        Err(CatalogError::Invalid)
    ));
    corrupted.offset = expected.len() as u32 + 1;
    corrupted.position_digest = PageCursor::position_digest(root, corrupted.offset);
    let beyond_end = serde_json::to_string(&corrupted).unwrap();
    assert!(matches!(
        ns.page(binding, root, &beyond_end, 128).await,
        Err(CatalogError::Invalid)
    ));
    let last = ns.page(binding, root, &first.through, 128).await.unwrap();
    assert!(!last.has_more && last.entries.len() + first.entries.len() == expected.len());
    assert!(ns.pending_pages.lock().unwrap().iter().next().is_none());
    assert_eq!(
        ns.page(binding, root, &first.through, 128).await.unwrap(),
        last
    );
    let ready = catalog
        .complete_derived(&mount, binding, &binding.plan)
        .await
        .unwrap();
    let published = generation::install_generation(&catalog, ready, None).await;
    let entries = published_names(&catalog, &mount, published.occurrence_id, &expected).await;
    let first = ns.page(binding, root, "", 128).await.unwrap();
    library
        .apply(
            "advance".into(),
            None,
            vec![ItemMutation::SetTitle {
                item: ItemRef::Id(expected[base].clone()),
                title: "changed".into(),
            }],
        )
        .await
        .unwrap();
    assert!(matches!(
        ns.page(binding, root, &first.through, 1).await,
        Err(CatalogError::StaleDirectory)
    ));
    assert!(ns.pending_pages.lock().unwrap().iter().next().is_none());
    drop(catalog);
    drop(ns);
    drop(views);
    drop(library);
    owner.close().await.unwrap();
    let reopened = Owner::open_existing(&db).await.unwrap();
    let catalog = reopened
        .storage(|store| Box::pin(async { Ok(CatalogStore::open(store).await.unwrap()) }))
        .await
        .unwrap();
    let visible = catalog
        .lookup(&mount, OccurrenceId::ROOT, "Works")
        .await
        .unwrap();
    assert_eq!(visible, published);
    assert_eq!(
        published_names(&catalog, &mount, visible.occurrence_id, &expected).await,
        entries
    );
    drop(catalog);
    reopened.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn view_priority_classification_and_entry_guardrail_separate_foreground_from_background() {
    use trove_core::library::{
        ItemFilter, ItemPredicate, ItemQueryScope, ItemRelationDirection,
        catalog::{ARTIFACT_FILE_RELATION, FILE_TYPE, WORK_TYPE},
        views::{
            DatePolicy, DateSourceReduce, DateSourceSelector, DateTimeZone, DateUnitSelector,
            MemberOpen, Node, Operation, QueryRef, QueryRegistry, QuerySpec, ResultUnit,
            ViewDefinition, ViewRef,
            names::{NameTemplate, NameToken},
            presets,
        },
    };

    let dir = tempfile::tempdir().unwrap();
    let db = format!(
        "sqlite://{}?mode=rwc",
        dir.path().join("library.sqlite").display()
    );
    let owner = Owner::open(&db).await.unwrap();
    let library = Library::local(owner.clone(), "priority-ws");
    library.catalog().initialize().await.unwrap();
    let ns = Namespace::new(owner.clone());

    let date_def = presets::date_type();
    let native_def = presets::native();
    let builtin_registry = presets::registry().unwrap();
    let date_plan = Views::new(&library, builtin_registry.clone(), vec![date_def.clone()])
        .unwrap()
        .open(&date_def.identity)
        .await
        .unwrap();
    let native_plan = Views::new(&library, builtin_registry, vec![native_def.clone()])
        .unwrap()
        .open(&native_def.identity)
        .await
        .unwrap();

    let single_view =
        |id: &str, query_id: &str, predicate: ItemPredicate, unit: ResultUnit, tree: Node| {
            let query = QueryRef {
                id: query_id.into(),
                version: 1,
            };
            let registry = QueryRegistry::new(vec![QuerySpec {
                identity: query.clone(),
                scope: ItemQueryScope::All,
                predicate: predicate.into(),
                result_unit: unit,
            }])
            .unwrap();
            let def = ViewDefinition {
                identity: ViewRef {
                    id: id.into(),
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
                order: Vec::new(),
                providers: Vec::new(),
                tree,
            };
            (registry, def)
        };

    let (rated_reg, rated_def) = single_view(
        "trove:rated",
        "trove:rated:works",
        ItemFilter {
            types: vec![WORK_TYPE.into()],
            properties: Vec::new(),
        }
        .into(),
        ResultUnit::Work,
        Node {
            id: "rated:root".into(),
            operation: Operation::Members {
                name: NameTemplate {
                    tokens: vec![NameToken::Title],
                    separator: " ".into(),
                },
                open: MemberOpen::File,
            },
        },
    );
    let rated_plan = Views::new(&library, rated_reg, vec![rated_def.clone()])
        .unwrap()
        .open(&rated_def.identity)
        .await
        .unwrap();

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
                    tokens: vec![NameToken::OriginalName],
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

    let enc_date = mount_plan(&date_plan, &date_plan.root).unwrap();
    let enc_native = mount_plan(&native_plan, &native_plan.root).unwrap();
    let enc_rated = mount_plan(&rated_plan, &rated_plan.root).unwrap();
    let enc_imported = mount_plan(&imported_plan, &imported_plan.root).unwrap();
    let enc_objects = mount_plan(&objects_plan, &objects_plan.root).unwrap();
    let sim_plan = library
        .views()
        .unwrap()
        .open(&presets::similar_media().identity)
        .await
        .unwrap();
    let enc_similar = mount_plan(&sim_plan, &sim_plan.root).unwrap();

    // Foreground refresh lane strictly includes rated, date-type, native, and
    // similar-media, keeping heavy imported-file and _objects on background.
    assert!(ns.foreground_refresh(&enc_rated));
    assert!(ns.foreground_refresh(&enc_date));
    assert!(ns.foreground_refresh(&enc_native));
    assert!(ns.foreground_refresh(&enc_similar));
    assert!(!ns.foreground_refresh(&enc_imported));
    assert!(!ns.foreground_refresh(&enc_objects));

    // Only deep partitioned views (`date-type`, `native`) enable per-entry live
    // directories; flat `similar-media` tiers and `rated` use atomic generation
    // switches and keep `discard_equivalent_derived`.
    assert!(!ns.live_directories(&enc_rated));
    assert!(ns.live_directories(&enc_date));
    assert!(ns.live_directories(&enc_native));
    assert!(!ns.live_directories(&enc_similar));
    assert!(!ns.live_directories(&enc_imported));
    assert!(!ns.live_directories(&enc_objects));

    // Config::validate enforces the 8M realized-entry safety guardrail.
    let mut cfg = crate::mount::Config {
        workspace_id: "priority-ws".into(),
        root_item_id: uuid::Uuid::now_v7().to_string(),
        mount_id: uuid::Uuid::now_v7().to_string(),
        path: dir.path().join("mount"),
        volume_name: "Trove".into(),
        uid: nix::unistd::geteuid().as_raw(),
        gid: nix::unistd::getegid().as_raw(),
        max_realized_entries: pacing::MAX_SAFE_REALIZED_ENTRIES,
        cache: crate::mount::CacheLimits::default(),
        writeback: crate::mount::WritebackLimits {
            max_dirty_bytes: 32 * 1024 * 1024,
            max_sessions: 128,
            max_operations_per_session: 1024,
        },
        remote: None,
    };
    assert!(cfg.validate().is_ok());
    cfg.max_realized_entries = pacing::MAX_SAFE_REALIZED_ENTRIES + 1;
    assert!(cfg.validate().is_err());

    drop(library);
    drop(ns);
    owner.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn derived_candidate_failure_logs_structured_context_and_cleans_orphan_preparing_without_touching_active()
 {
    use std::collections::BTreeMap;
    use tracing::field::{Field, Visit};
    use tracing_subscriber::layer::{Context, SubscriberExt};
    use weft_mount_catalog::{CatalogStore, DerivedPhase};

    #[derive(Default)]
    struct FieldRecorder(BTreeMap<String, String>);
    impl Visit for FieldRecorder {
        fn record_str(&mut self, field: &Field, value: &str) {
            self.0.insert(field.name().to_owned(), value.to_owned());
        }
        fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
            self.0.insert(field.name().to_owned(), format!("{value:?}"));
        }
    }

    type CapturedEvents = Vec<(String, BTreeMap<String, String>)>;

    #[derive(Clone, Default)]
    struct CaptureLayer(Arc<Mutex<CapturedEvents>>);
    impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for CaptureLayer {
        fn on_event(&self, event: &tracing::Event<'_>, _ctx: Context<'_, S>) {
            let mut recorder = FieldRecorder::default();
            event.record(&mut recorder);
            self.0
                .lock()
                .unwrap()
                .push((event.metadata().target().to_owned(), recorder.0));
        }
    }

    let tmp = tempfile::tempdir().unwrap();
    let host = crate::TroveHost::initialize(crate::mount::tests::library(&tmp.path().join("lib")))
        .await
        .unwrap();
    let config = crate::mount::tests::config(&host, tmp.path().join("unused")).await;
    let owner = host.files().owner();
    let library = Library::local(owner.clone(), &config.workspace_id);
    library.catalog().initialize().await.unwrap();

    let date_def = presets::date_type();
    let native_def = presets::native();
    let registry = presets::registry().unwrap();
    let date_plan = Views::new(&library, registry.clone(), vec![date_def.clone()])
        .unwrap()
        .open(&date_def.identity)
        .await
        .unwrap();
    let native_plan = Views::new(&library, registry, vec![native_def.clone()])
        .unwrap()
        .open(&native_def.identity)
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
    let mount_id = &config.mount_id;

    let failed_boundary_id = uuid::Uuid::now_v7().to_string();
    let active_boundary_id = uuid::Uuid::now_v7().to_string();
    let req_failed = DerivedMount {
        boundary_id: failed_boundary_id.clone(),
        parent: OccurrenceId::ROOT,
        name: "date-type".into(),
        plan: mount_plan(&date_plan, &date_plan.root).unwrap(),
    };
    let req_active = DerivedMount {
        boundary_id: active_boundary_id.clone(),
        parent: OccurrenceId::ROOT,
        name: "native".into(),
        plan: mount_plan(&native_plan, &native_plan.root).unwrap(),
    };
    let _ = generation::install_generation(
        &catalog,
        mount.prepare_derived(req_failed.clone()).await.unwrap(),
        None,
    )
    .await;
    let _ = generation::install_generation(
        &catalog,
        mount.prepare_derived(req_active.clone()).await.unwrap(),
        None,
    )
    .await;

    // Create one orphaned `preparing` generation on `failed_boundary` (boundary A)
    // and one freshly committed `preparing` generation on `active_boundary` (boundary B)
    // that has NOT entered `directory_page` yet (so it is NOT in `namespace.active_generations`).
    let orphan_prep = catalog.begin_derived(mount_id, &req_failed).await.unwrap();
    let active_prep = catalog.begin_derived(mount_id, &req_active).await.unwrap();
    assert!(
        !namespace.is_generation_active(&active_prep.binding.generation_id),
        "test must exercise the window before boundary B enters its first page callback"
    );
    namespace.record_failure(
        "page",
        Some(orphan_prep.binding.generation_id.clone()),
        Some("date-type".into()),
        Some(&req_failed.plan),
        &CatalogError::Capacity,
    );

    struct WithDispatch<F> {
        dispatch: tracing::Dispatch,
        inner: std::pin::Pin<Box<F>>,
    }
    impl<F: std::future::Future> std::future::Future for WithDispatch<F> {
        type Output = F::Output;
        fn poll(
            mut self: std::pin::Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Self::Output> {
            let dispatch = self.dispatch.clone();
            tracing::dispatcher::with_default(&dispatch, || self.inner.as_mut().poll(cx))
        }
    }

    let capture = CaptureLayer::default();
    let subscriber = tracing_subscriber::registry().with(capture.clone());
    let dispatch = tracing::Dispatch::new(subscriber);
    let err = weft_file_host::Error::Catalog(CatalogError::Capacity);
    let cleaned = {
        let files = host.files();
        let ns = namespace.clone();
        let mid = mount_id.clone();
        WithDispatch {
            dispatch: dispatch.clone(),
            inner: Box::pin(async move {
                crate::mount::report_and_cleanup_derived_failure(&files, &mid, &ns, &err).await
            }),
        }
        .await
    };

    assert_eq!(
        cleaned, 1,
        "only boundary A's orphaned preparing generation must be released"
    );

    // Verify structured tracing event carried view_name, boundary_id, generation, stage, and error.
    {
        let events = capture.0.lock().unwrap();
        let failure_event = events
            .iter()
            .find(|(target, fields)| {
                target == "trove::views"
                    && fields.get("category").map(String::as_str)
                        == Some("derived_candidate_failed")
            })
            .expect("expected structured derived_candidate_failed warning event");
        let fields = &failure_event.1;
        assert_eq!(
            fields.get("view_name").map(String::as_str),
            Some("date-type")
        );
        assert_eq!(
            fields.get("boundary_id").map(String::as_str),
            Some(failed_boundary_id.as_str())
        );
        assert_eq!(
            fields.get("generation").map(String::as_str),
            Some(orphan_prep.binding.generation_id.as_str())
        );
        assert_eq!(fields.get("stage").map(String::as_str), Some("page"));
        assert!(
            fields.get("error").is_some_and(|text| {
                !text.is_empty() && (text.contains("capacity") || text.contains("Capacity"))
            }),
            "error payload must never be silently dropped: {:?}",
            fields.get("error")
        );
    }

    // Boundary A's orphaned preparing row is gone; boundary B's preparing row
    // stays 100% untouched even though B was not yet in `active_generations`!
    let remaining = catalog.derived_generations(mount_id).await.unwrap();
    assert!(
        !remaining
            .iter()
            .any(|row| row.binding.generation_id == orphan_prep.binding.generation_id),
        "failed boundary A's orphaned preparing generation must be released and pruned"
    );
    assert!(
        remaining.iter().any(|row| {
            row.binding.generation_id == active_prep.binding.generation_id
                && row.phase == DerivedPhase::Preparing
        }),
        "boundary B's live preparing generation must never be released by boundary A's failure"
    );

    // An unattributed failure (no failure context) must log and touch ZERO rows.
    let cleaned_unattributed = crate::mount::report_and_cleanup_derived_failure(
        &host.files(),
        mount_id,
        &namespace,
        &weft_file_host::Error::Catalog(CatalogError::Conflict),
    )
    .await;
    assert_eq!(cleaned_unattributed, 0);

    // Holding boundary B's per-boundary lock prevents same-boundary cleanup too.
    let boundary_b_lock = namespace
        .boundary_lock(&active_boundary_id)
        .lock_owned()
        .await;
    let cleaned_while_locked = rule_switch::cleanup_orphan_preparing_for_boundary(
        &host.files(),
        mount_id,
        &active_boundary_id,
        None,
        Some(&namespace),
    )
    .await
    .unwrap();
    assert_eq!(
        cleaned_while_locked, 0,
        "locked boundary B must not have its preparing row released"
    );

    // Once boundary B's lock drops, per-boundary cleanup removes B's orphaned row cleanly.
    drop(boundary_b_lock);
    let cleaned_after = rule_switch::cleanup_orphan_preparing_for_boundary(
        &host.files(),
        mount_id,
        &active_boundary_id,
        None,
        Some(&namespace),
    )
    .await
    .unwrap();
    assert_eq!(cleaned_after, 1);
    let final_rows = catalog.derived_generations(mount_id).await.unwrap();
    assert!(
        !final_rows
            .iter()
            .any(|row| row.phase == DerivedPhase::Preparing),
        "zero preparing generations should remain after cleanup"
    );

    mount.close().await.unwrap();
    host.close().await.unwrap();
}
