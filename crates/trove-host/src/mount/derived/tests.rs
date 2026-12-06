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
    let saved = saved_plan(&plan, &plan.root).unwrap();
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
            "unknown-source unknown-date Z",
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
                plan: saved_plan(&plan, &plan.root).unwrap(),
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
        assert!(Arc::ptr_eq(&cache.ordinary[0].entries, &cached));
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
