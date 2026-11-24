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

mod refresh_scope;
