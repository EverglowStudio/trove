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

async fn retain(
    owner: &Arc<Owner>,
    library: &Library,
    consumer: &'static str,
) -> RetainedItemInput {
    let space = library.space();
    owner
        .storage_write(move |store| {
            Box::pin(async move {
                store
                    .item_retain_current(&space, consumer)
                    .await
                    .map_err(|error| {
                        ConnectError::failed_precondition("fixture retain").with_source(error)
                    })
            })
        })
        .await
        .unwrap()
}

async fn release(owner: &Arc<Owner>, input: RetainedItemInput) {
    owner
        .storage_write(move |store| {
            Box::pin(async move {
                store.item_release_retained(&input).await.map_err(|error| {
                    ConnectError::failed_precondition("fixture release").with_source(error)
                })
            })
        })
        .await
        .unwrap();
}

#[tokio::test]
async fn saved_adapter_keeps_token_and_plan_through_live_mutation_refresh_and_reopen() {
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
    let input = retain(&owner, &library, "old-derived-generation").await;
    let namespace = Namespace::new(owner.clone());
    let prepared = namespace.prepare(&saved, &input).await.unwrap();
    let binding = DerivedBinding {
        generation_id: uuid::Uuid::new_v4().to_string(),
        input: input.clone(),
        plan: prepared,
    };
    let first = namespace
        .page(&binding, &binding.plan.root, "", 1)
        .await
        .unwrap();
    assert!(first.has_more);
    assert!(first.entries[0].name.starts_with("alpha~"));
    // A new definition version has a new digest but the same typed
    // directory identity. Both saved plans remain readable on their own input.
    {
        let mut v2 = definition.clone();
        v2.identity.version += 1;
        let Operation::Members { name, .. } = &mut v2.tree.operation else {
            panic!("fixture member node");
        };
        name.tokens
            .insert(0, NameToken::Literal { value: "v2".into() });
        let views2 = Views::new(&library, registry, vec![v2.clone()]).unwrap();
        let plan2 = views2.open(&v2.identity).await.unwrap();
        assert_eq!(plan.root, plan2.root);
        let saved2 = saved_plan(&plan2, &plan2.root).unwrap();
        assert_ne!(saved.digest, saved2.digest);
        let binding2 = DerivedBinding {
            generation_id: uuid::Uuid::new_v4().to_string(),
            input: input.clone(),
            plan: namespace.prepare(&saved2, &input).await.unwrap(),
        };
        let page2 = namespace
            .page(&binding2, &binding2.plan.root, "", 1)
            .await
            .unwrap();
        assert!(page2.entries[0].name.starts_with("v2 alpha~"));
        assert_eq!(
            namespace
                .page(&binding, &binding.plan.root, "", 1)
                .await
                .unwrap(),
            first
        );
        assert!(
            namespace
                .lookup(&binding, &binding.plan.root, &page2.entries[0].name)
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            namespace
                .lookup(&binding2, &binding2.plan.root, &first.entries[0].name)
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            namespace
                .page(&binding2, &binding2.plan.root, &first.through, 1)
                .await
                .is_err()
        );
    }
    assert!(
        matches!(&first.entries[0].target, DerivedTarget::File { canonical_item_id, .. } if canonical_item_id == &created.created_items["alpha"])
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
    assert_eq!(
        namespace
            .page(&binding, &binding.plan.root, "", 1)
            .await
            .unwrap(),
        first
    );
    assert_eq!(
        namespace
            .lookup(&binding, &binding.plan.root, &first.entries[0].name)
            .await
            .unwrap(),
        Some(first.entries[0].clone())
    );
    assert!(
        namespace
            .lookup(&binding, &binding.plan.root, "absent")
            .await
            .unwrap()
            .is_none()
    );
    let rest = namespace
        .page(&binding, &binding.plan.root, &first.through, 1)
        .await
        .unwrap();
    assert!(rest.entries[0].name.starts_with("beta~"));
    assert!(!rest.has_more);

    let new_input = retain(&owner, &library, "new-derived-generation").await;
    // prepare only changes the bound input version of this saved plan; it does
    // not consult a newer registry or change stable directory identities.
    let refreshed = namespace.prepare(&binding.plan, &new_input).await.unwrap();
    assert_eq!(refreshed.digest, binding.plan.digest);
    assert_eq!(refreshed.root, binding.plan.root);
    assert_ne!(refreshed.bytes, binding.plan.bytes);
    let next = DerivedBinding {
        generation_id: uuid::Uuid::new_v4().to_string(),
        input: new_input.clone(),
        plan: refreshed,
    };
    assert!(
        namespace
            .page(&next, &next.plan.root, &first.through, 1)
            .await
            .is_err()
    );
    assert!(
        namespace
            .lookup(&next, &next.plan.root, &first.entries[0].name)
            .await
            .unwrap()
            .is_none()
    );
    let mut invalid = saved.clone();
    invalid.format += 1;
    assert!(matches!(
        namespace.prepare(&invalid, &input).await,
        Err(CatalogError::Unsupported)
    ));
    let mut invalid = saved.clone();
    invalid.bytes.push(b' ');
    assert!(matches!(
        namespace.prepare(&invalid, &input).await,
        Err(CatalogError::Invalid)
    ));
    assert_eq!(binding.input.retention_id, input.retention_id);
    release(&owner, new_input).await;
    drop(namespace);
    drop(views);
    drop(library);
    owner.close().await.unwrap();

    let reopened = Owner::open(&db).await.unwrap();
    let namespace = Namespace::new(reopened.clone());
    assert_eq!(
        namespace
            .page(&binding, &binding.plan.root, "", 1)
            .await
            .unwrap(),
        first
    );
    release(&reopened, input).await;
    assert!(matches!(
        namespace.page(&binding, &binding.plan.root, "", 1).await,
        Err(CatalogError::Item(ItemError::StaleVersion))
    ));
    drop(namespace);
    reopened.close().await.unwrap();
}
