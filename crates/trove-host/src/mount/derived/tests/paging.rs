use super::*;
use std::{collections::BTreeMap, ops::Range, sync::Weak};
use trove_core::library::ItemFilter;

#[tokio::test]
async fn oversized_directory_reuses_its_materialization_across_pages() {
    let temp = tempfile::tempdir().unwrap();
    let db = format!("sqlite:{}", temp.path().join("paging.db").display());
    let owner = Owner::open(&db).await.unwrap();
    let library = Library::local(owner.clone(), "directory-paging");
    library.catalog().initialize().await.unwrap();
    let mutations: Vec<_> = (0..=MAX_CACHED_ENTRIES)
        .map(|index| ItemMutation::Create {
            temp_id: title(index),
            title: title(index),
            kind: ItemContentKind::File,
            types: vec![presets::FILE_RELATION.into()],
            properties: Default::default(),
            file: Some(ItemFile {
                hash: format!("{index:064x}"),
                size: 1,
                media_type: "application/octet-stream".into(),
            }),
        })
        .collect();
    let mut ids = BTreeMap::new();
    for chunk in mutations.chunks(64) {
        ids.extend(
            library
                .apply(uuid::Uuid::now_v7().to_string(), None, chunk.to_vec())
                .await
                .unwrap()
                .created_items,
        );
    }
    let namespace = Namespace::new(owner.clone());
    let files = ItemPredicate::from(ItemFilter {
        types: vec![presets::FILE_RELATION.into()],
        properties: Vec::new(),
    });
    let ordinary = binding(
        &library,
        &namespace,
        ItemPredicate::And {
            predicates: vec![
                files.clone(),
                ItemPredicate::Not {
                    predicate: Box::new(ItemPredicate::Title {
                        value: title(MAX_CACHED_ENTRIES),
                        prefix: false,
                    }),
                },
            ],
        },
    )
    .await;
    let oversized = binding(&library, &namespace, files).await;

    let ordinary_first = namespace
        .page(&ordinary, &ordinary.plan.root, "", 128)
        .await
        .unwrap();
    assert_names(&ordinary_first, 0..128);
    let ordinary_entries = cached_entries(&namespace, &ordinary).unwrap();

    let root = &oversized.plan.root;
    let first = namespace.page(&oversized, root, "", 128).await.unwrap();
    assert_names(&first, 0..128);
    assert!(first.has_more && !first.through.is_empty());
    let first_entries = cached_entries(&namespace, &oversized);
    let second = namespace
        .page(&oversized, root, &first.through, 128)
        .await
        .unwrap();
    assert_names(&second, 128..256);
    assert!(second.has_more && !second.through.is_empty());
    let first_entries = first_entries.expect("oversized directory retained for continuation");
    assert!(first_entries.ptr_eq(&cached_entries(&namespace, &oversized).unwrap()));

    assert!(ordinary_entries.ptr_eq(&cached_entries(&namespace, &ordinary).unwrap()));
    let ordinary_last = namespace
        .page(&ordinary, &ordinary.plan.root, &ordinary_first.through, 128)
        .await
        .unwrap();
    assert_names(&ordinary_last, 128..256);
    assert!(!ordinary_last.has_more && ordinary_last.through.is_empty());
    assert!(ordinary_entries.upgrade().is_none());

    let last = namespace
        .page(&oversized, root, &second.through, 128)
        .await
        .unwrap();
    assert_names(&last, 256..257);
    assert!(!last.has_more && last.through.is_empty());
    assert!(first_entries.upgrade().is_none());

    namespace.page(&oversized, root, "", 128).await.unwrap();
    let previous = cached_entries(&namespace, &oversized).unwrap();
    let replacement = DerivedBinding {
        generation_id: uuid::Uuid::now_v7().to_string(),
        ..oversized.clone()
    };
    let replacement_first = namespace.page(&replacement, root, "", 128).await.unwrap();
    let replacement_entries = cached_entries(&namespace, &replacement).unwrap();
    assert!(previous.upgrade().is_none());

    library
        .apply(
            "invalidate-paging".into(),
            None,
            vec![ItemMutation::SetTitle {
                item: ItemRef::Id(ids[&title(0)].clone()),
                title: "changed".into(),
            }],
        )
        .await
        .unwrap();
    assert!(matches!(
        namespace
            .page(&replacement, root, &replacement_first.through, 128)
            .await,
        Err(CatalogError::StaleDirectory)
    ));
    assert!(replacement_entries.upgrade().is_none());
    drop(namespace);
    drop(library);
    owner.close().await.unwrap();
}

async fn binding(
    library: &Library,
    namespace: &Namespace,
    predicate: ItemPredicate,
) -> DerivedBinding {
    let query = QueryRef {
        id: "paging-files".into(),
        version: 1,
    };
    let registry = QueryRegistry::new(vec![QuerySpec {
        identity: query.clone(),
        scope: ItemQueryScope::All,
        predicate: predicate.into(),
        result_unit: ResultUnit::Artifact,
    }])
    .unwrap();
    let mut definition = presets::native();
    definition.query = query;
    definition.unit = DateUnitSelector::Identity;
    definition.order = vec![ItemQueryOrder::Title {
        direction: ItemSortDirection::Asc,
    }];
    definition.tree = Node {
        id: "files".into(),
        operation: Operation::Members {
            name: NameTemplate {
                tokens: vec![NameToken::Title],
                separator: " ".into(),
            },
            open: MemberOpen::File,
        },
    };
    let views = Views::new(library, registry, vec![definition.clone()]).unwrap();
    let plan = views.open(&definition.identity).await.unwrap();
    let saved = saved_plan(&plan, &plan.root).unwrap();
    let input = DerivedInputVersion {
        space: library.space(),
        version: (&library.state().await.unwrap()).into(),
    };
    let plan = namespace.prepare(&saved, &input).await.unwrap();
    DerivedBinding {
        generation_id: uuid::Uuid::now_v7().to_string(),
        input,
        plan,
    }
}

fn cached_entries(
    namespace: &Namespace,
    binding: &DerivedBinding,
) -> Option<Weak<Vec<DerivedEntry>>> {
    namespace
        .pending_pages
        .lock()
        .unwrap()
        .iter()
        .find(|row| {
            row.generation_id == binding.generation_id && row.directory == binding.plan.root
        })
        .map(|row| Arc::downgrade(&row.entries))
}

fn title(index: usize) -> String {
    format!("file {index:03}")
}

fn assert_names(page: &DerivedPage, range: Range<usize>) {
    assert_eq!(
        page.entries
            .iter()
            .map(|row| row.name.as_str())
            .collect::<Vec<_>>(),
        range.map(title).collect::<Vec<_>>(),
    );
}
