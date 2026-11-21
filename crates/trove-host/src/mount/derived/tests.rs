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
    let input = retain(&owner, &library, "old-derived-generation").await;
    let namespace = Namespace::new(owner.clone());
    let hits = |namespace: &Namespace| {
        namespace
            .page_hits
            .load(std::sync::atomic::Ordering::Relaxed)
    };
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
    assert_eq!(first.entries[0].name, "alpha");
    let before = hits(&namespace);
    assert_eq!(
        namespace
            .page(&binding, &binding.plan.root, "", 1)
            .await
            .unwrap(),
        first
    );
    assert_eq!(hits(&namespace), before + 1);

    let before = hits(&namespace);
    let both = namespace
        .page(&binding, &binding.plan.root, "", 2)
        .await
        .unwrap();
    assert_eq!(
        both.entries
            .iter()
            .map(|row| row.name.as_str())
            .collect::<Vec<_>>(),
        ["alpha", "beta"]
    );
    assert!(!both.has_more);
    assert_eq!(hits(&namespace), before, "changing only limit must miss");

    // Change one key component at a time, without moving the item version.
    let peer = retain(&owner, &library, "peer-derived-generation").await;
    assert_eq!(peer.version, input.version);
    assert_ne!(peer.retention_id, input.retention_id);
    for distinct in [
        DerivedBinding {
            generation_id: uuid::Uuid::new_v4().to_string(),
            ..binding.clone()
        },
        DerivedBinding {
            input: peer.clone(),
            ..binding.clone()
        },
    ] {
        let page = namespace
            .page(&distinct, &binding.plan.root, "", 1)
            .await
            .unwrap();
        assert_eq!(page.entries, first.entries);
        assert!(page.has_more);
        assert_eq!(
            hits(&namespace),
            before,
            "a different generation or token must miss"
        );
    }
    release(&owner, peer).await;

    // Keep the warm request's generation, token and digest. Neither arbitrary
    // program bytes nor a changed boundary/directory may recover its page.
    let mut altered = binding.clone();
    let mut changed_program = plan.clone();
    changed_program.definition.order.clear();
    altered.plan.bytes = serde_json::to_vec(&changed_program).unwrap();
    let mut wrong_key = plan.root.clone();
    wrong_key.node = "missing-node".into();
    let outside = DerivedDirectory {
        key: serde_json::to_vec(&wrong_key).unwrap(),
    };
    let mut wrong_boundary = binding.clone();
    wrong_boundary.plan.root = outside.clone();
    for (bad_binding, requested) in [
        (&altered, &binding.plan.root),
        (&wrong_boundary, &binding.plan.root),
        (&binding, &outside),
    ] {
        for _ in 0..2 {
            assert!(matches!(
                namespace.page(bad_binding, requested, "", 1).await,
                Err(CatalogError::Invalid)
            ));
        }
    }
    assert_eq!(hits(&namespace), before);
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
        assert_eq!(page2.entries[0].name, "v2 alpha");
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
    let before = hits(&namespace);
    let rest = namespace
        .page(&binding, &binding.plan.root, &first.through, 1)
        .await
        .unwrap();
    assert_eq!(rest.entries[0].name, "beta");
    assert!(!rest.has_more);
    assert_eq!(
        hits(&namespace),
        before,
        "changing only the cursor must miss"
    );
    assert_eq!(
        namespace
            .page(&binding, &binding.plan.root, &first.through, 1)
            .await
            .unwrap(),
        rest
    );
    assert_eq!(hits(&namespace), before + 1);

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
    let empty_query = QueryRegistry::new(vec![QuerySpec {
        identity: definition.query.clone(),
        scope: ItemQueryScope::All,
        predicate: ItemPredicate::Title {
            value: "not in the fixture".into(),
            prefix: false,
        }
        .into(),
        result_unit: ResultUnit::Artifact,
    }])
    .unwrap();
    let empty_views = Views::new(&library, empty_query, vec![definition.clone()]).unwrap();
    let empty_plan = empty_views.open(&definition.identity).await.unwrap();
    let empty = DerivedBinding {
        plan: saved_plan(&empty_plan, &empty_plan.root).unwrap(),
        ..next
    };
    let before = hits(&namespace);
    for _ in 0..2 {
        let page = namespace
            .page(&empty, &empty.plan.root, "", 1)
            .await
            .unwrap();
        assert!(page.entries.is_empty() && !page.has_more);
    }
    assert_eq!(hits(&namespace), before, "empty pages are not cached");
    drop(empty_views);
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
    let before = hits(&namespace);
    assert_eq!(
        namespace
            .page(&binding, &binding.plan.root, "", 1)
            .await
            .unwrap(),
        first
    );
    assert_eq!(
        hits(&namespace),
        before + 1,
        "prove this retained page is hot before release"
    );
    release(&reopened, input).await;
    assert!(matches!(
        namespace.page(&binding, &binding.plan.root, "", 1).await,
        Err(CatalogError::Item(ItemError::StaleVersion))
    ));
    drop(namespace);
    reopened.close().await.unwrap();
}
