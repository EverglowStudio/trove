#![cfg(not(target_arch = "wasm32"))]

use serde_json::json;
use std::collections::BTreeSet;
use trove_core::library::{
    ItemMutation, ItemQuery, ItemQueryScope, ItemRef, Library,
    catalog::{
        facts::{MediaKind, SOURCE_PROVIDER},
        *,
    },
};
use weft_core::{ErrorCode, items::MAX_ITEM_PROPERTIES_BYTES, service::Owner};

fn draft(kind: SubscriptionKind, remote: &str) -> SubscriptionDraft {
    SubscriptionDraft {
        kind,
        title: "Public subject".into(),
        external_id: ExternalId {
            namespace: "fixture:subject".into(),
            value: remote.into(),
        },
        source_provider: "fixture".into(),
        config: SubscriptionConfig {
            enabled: false,
            interval_secs: 3600,
            filters: SubscriptionFilters::default(),
            route_policy: SubscriptionRoute::Direct,
            execution_node_id: "node-a".into(),
            parent_item_id: None,
            account_ref: None,
        },
    }
}

async fn database() -> (tempfile::TempDir, String, std::sync::Arc<Owner>, Library) {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", dir.path().join("catalog.db").display());
    let owner = Owner::open(&url).await.unwrap();
    let library = Library::local(owner.clone(), "subscriptions");
    library.catalog().initialize().await.unwrap();
    (dir, url, owner, library)
}

async fn record(library: &Library, type_id: &str, external_id: ExternalId) -> String {
    let result = library
        .catalog()
        .create(
            uuid::Uuid::now_v7().to_string(),
            Record {
                type_id: type_id.into(),
                title: "Original title".into(),
                external_id: Some(external_id),
                properties: [("fixture:label".into(), json!("keep"))].into(),
            },
        )
        .await
        .unwrap();
    result.created_items["record"].clone()
}

#[tokio::test]
async fn author_binding_preserves_existing_item_edges_and_round_trips_after_reopen() {
    let (_dir, url, owner, library) = database().await;
    let catalog = library.catalog();
    let mut author = draft(SubscriptionKind::PublicIdentity, "channel/42");
    let identity = record(&library, PUBLIC_IDENTITY_TYPE, author.external_id.clone()).await;
    // A source may use the same external scalar for a different business type.
    let work = record(&library, WORK_TYPE, author.external_id.clone()).await;
    let person = record(
        &library,
        PERSON_TYPE,
        ExternalId {
            namespace: "person".into(),
            value: "p".into(),
        },
    )
    .await;
    let assertion = Assertion {
        source: "fixture".into(),
        confirmed: true,
        role: None,
        properties: Default::default(),
    };
    let person_edge = catalog
        .link(
            "person-identity".into(),
            PERSON_IDENTITY_RELATION.into(),
            person.clone(),
            identity.clone(),
            assertion.clone(),
        )
        .await
        .unwrap();
    catalog
        .link(
            "authored".into(),
            AUTHORED_RELATION.into(),
            identity.clone(),
            work.clone(),
            Assertion {
                role: Some("author".into()),
                ..assertion
            },
        )
        .await
        .unwrap();
    author.config.parent_item_id = Some(person.clone());
    author.config.account_ref = Some(uuid::Uuid::now_v7().to_string());
    author.config.filters = serde_json::from_value(json!({
        "include_tags": ["water"], "exclude_tags": ["sand"], "title_include": "new", "title_exclude": "old",
        "include_tag_mode": "all", "tag_match": "contains", "media_kinds": ["image"],
        "r18": "only", "accessible_only": false, "paid": "paid_only", "include_attachments": true,
    })).unwrap();
    let bound = catalog
        .ensure_subscription("subscribe".into(), author.clone())
        .await
        .unwrap();
    assert_eq!(bound.item_id, identity);
    assert_eq!(bound.subscription.title, "Original title");
    assert_eq!(bound.subscription.config, author.config);
    let item = library.get(identity.clone()).await.unwrap();
    assert_eq!(
        item.summary
            .types
            .iter()
            .map(String::as_str)
            .collect::<BTreeSet<_>>(),
        [
            CATALOG_TYPE,
            AUTHOR_TYPE,
            PUBLIC_IDENTITY_TYPE,
            SUBSCRIPTION_TYPE
        ]
        .into()
    );
    assert_eq!(
        item.properties,
        [
            ("fixture:label".into(), json!("keep")),
            (
                EXTERNAL_ID_PROPERTY.into(),
                json!(author.external_id.key().unwrap())
            ),
            (SOURCE_PROVIDER.into(), json!("fixture")),
            (SUBSCRIPTION_CONFIG_PROPERTY.into(), json!(author.config)),
        ]
        .into()
    );
    assert_eq!(
        catalog
            .works_by_author(identity.clone(), Some("author".into()), String::new(), 2)
            .await
            .unwrap()
            .entries[0]
            .item
            .id,
        work
    );
    let edges = library
        .query(
            ItemQuery {
                scope: ItemQueryScope::Children {
                    parent: person,
                    relation: PERSON_IDENTITY_RELATION.into(),
                },
                predicate: Default::default(),
                order: Vec::new(),
            },
            String::new(),
            2,
        )
        .await
        .unwrap();
    assert_eq!(
        edges.entries[0].edge.as_ref().unwrap().id,
        person_edge.created_edges["assertion"]
    );
    let mut updated = author.config.clone();
    updated.enabled = true;
    updated.interval_secs = 420;
    updated.route_policy = SubscriptionRoute::Pool("public:pool".into());
    updated.filters.media_kinds.push(MediaKind::Video);
    let updated_item = catalog
        .update_subscription("update".into(), identity.clone(), updated.clone())
        .await
        .unwrap();
    assert_eq!(updated_item.subscription.config, updated);
    let state = library.state().await.unwrap();
    assert_eq!(
        catalog
            .update_subscription("update".into(), identity.clone(), updated.clone())
            .await
            .unwrap(),
        updated_item
    );
    for cmd in ["subscribe", "another-ensure"] {
        assert_eq!(
            catalog
                .ensure_subscription(cmd.into(), author.clone())
                .await
                .unwrap(),
            updated_item
        );
    }
    let mut changed = updated.clone();
    changed.interval_secs += 1;
    assert_eq!(
        catalog
            .update_subscription("update".into(), identity.clone(), changed)
            .await
            .unwrap_err()
            .code,
        ErrorCode::Aborted
    );
    let mut moved = updated.clone();
    moved.enabled = false;
    moved.execution_node_id = "node-b".into();
    assert_eq!(
        catalog
            .update_subscription("premature-move".into(), identity.clone(), moved.clone())
            .await
            .unwrap_err()
            .code,
        ErrorCode::FailedPrecondition
    );
    assert_eq!(library.state().await.unwrap(), state);
    updated.enabled = false;
    catalog
        .update_subscription("pause".into(), identity.clone(), updated)
        .await
        .unwrap();
    let moved = catalog
        .update_subscription("reassign".into(), identity.clone(), moved)
        .await
        .unwrap();
    drop(library);
    owner.close().await.unwrap();
    let owner = Owner::open(&url).await.unwrap();
    let library = Library::local(owner.clone(), "subscriptions");
    assert_eq!(
        library.catalog().subscription(identity).await.unwrap(),
        moved
    );
    assert!(
        library
            .schema_issues(String::new(), 16)
            .await
            .unwrap()
            .entries
            .is_empty()
    );
    drop(library);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn concurrent_ensure_creates_one_item_and_pages_include_only_subscriptions() {
    let (_dir, _url, owner, library) = database().await;
    let catalog = library.catalog();
    let author = draft(SubscriptionKind::PublicIdentity, "a");
    let before = library.state().await.unwrap();
    let other_library = Library::local(owner.clone(), "subscriptions");
    let other = other_library.catalog();
    let (left, right) = tokio::join!(
        catalog.ensure_subscription("author-left".into(), author.clone()),
        other.ensure_subscription("author-right".into(), author.clone()),
    );
    let author = left.unwrap();
    assert_eq!(author, right.unwrap());
    assert_eq!(
        library.state().await.unwrap().item_count,
        before.item_count + 1
    );
    let item = library.get(author.item_id.clone()).await.unwrap();
    assert_eq!(
        item.summary
            .types
            .iter()
            .map(String::as_str)
            .collect::<BTreeSet<_>>(),
        [
            CATALOG_TYPE,
            PUBLIC_IDENTITY_TYPE,
            AUTHOR_TYPE,
            SUBSCRIPTION_TYPE
        ]
        .into()
    );
    let collection = draft(SubscriptionKind::Collection, "by-tag");
    let collection = catalog
        .ensure_subscription("list".into(), collection)
        .await
        .unwrap();
    let item = library.get(collection.item_id.clone()).await.unwrap();
    assert_eq!(
        item.summary
            .types
            .iter()
            .map(String::as_str)
            .collect::<BTreeSet<_>>(),
        [CATALOG_TYPE, SUBSCRIPTION_TYPE].into()
    );
    assert_eq!(
        item.properties[SUBSCRIPTION_CONFIG_PROPERTY]["filters"],
        json!({})
    );
    assert_eq!(
        catalog
            .lookup(
                Some(PUBLIC_IDENTITY_TYPE.into()),
                author.subscription.external_id.clone(),
                String::new(),
                2
            )
            .await
            .unwrap()
            .entries[0]
            .item
            .id,
        author.item_id
    );
    let first = catalog.subscriptions(String::new(), 1).await.unwrap();
    assert!(first.has_more);
    let second = catalog.subscriptions(first.through, 1).await.unwrap();
    assert!(!second.has_more);
    let ids = first
        .entries
        .into_iter()
        .chain(second.entries)
        .map(|e| {
            assert!(e.edge.is_none());
            e.item.id
        })
        .collect::<BTreeSet<_>>();
    assert_eq!(
        ids,
        [author.item_id.clone(), collection.item_id.clone()].into()
    );
    assert!(catalog.subscriptions(String::new(), 0).await.is_err());
    assert!(catalog.subscriptions(String::new(), 129).await.is_err());
    let mut wrong = author.subscription.clone();
    wrong.source_provider = "other-provider".into();
    assert_eq!(
        catalog
            .ensure_subscription("wrong-provider".into(), wrong)
            .await
            .unwrap_err()
            .code,
        ErrorCode::FailedPrecondition
    );
    let mut wrong = collection.subscription;
    wrong.kind = SubscriptionKind::PublicIdentity;
    assert_eq!(
        catalog
            .ensure_subscription("wrong-kind".into(), wrong)
            .await
            .unwrap_err()
            .code,
        ErrorCode::FailedPrecondition
    );
    record(
        &library,
        PUBLIC_IDENTITY_TYPE,
        author.subscription.external_id.clone(),
    )
    .await;
    let state = library.state().await.unwrap();
    assert_eq!(
        catalog
            .ensure_subscription("ambiguous".into(), author.subscription)
            .await
            .unwrap_err()
            .code,
        ErrorCode::FailedPrecondition
    );
    assert_eq!(library.state().await.unwrap(), state);
    drop(other_library);
    drop(library);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn public_configuration_rejects_unknown_fields_and_invalid_values_before_writing() {
    let (_dir, _url, owner, library) = database().await;
    let catalog = library.catalog();
    let draft = draft(SubscriptionKind::Collection, "tag");
    for field in [
        "context",
        "credentials",
        "cookie",
        "path",
        "checkpoint_bytes",
    ] {
        let mut config = json!(draft.config);
        config[field] = json!("scrubbed");
        assert!(serde_json::from_value::<SubscriptionConfig>(config).is_err());
        let mut filters = json!({});
        filters[field] = json!("scrubbed");
        assert!(serde_json::from_value::<SubscriptionFilters>(filters).is_err());
    }
    for route in [
        json!({"url":"example"}),
        json!({"node":"one", "pool":"two"}),
        json!("unknown"),
    ] {
        assert!(serde_json::from_value::<SubscriptionRoute>(route).is_err());
    }
    let state = library.state().await.unwrap();
    for (key, value) in [
        ("interval_secs", json!(0)),
        ("execution_node_id", json!("/local/dir")),
        ("account_ref", json!("00000000-0000-0000-0000-000000000000")),
        ("account_ref", json!("not-an-account-id")),
        (
            "parent_item_id",
            json!("12345678-0000-0000-0000-ABCDEF000000"),
        ),
        ("route_policy", json!({"node":"https://fixture.invalid"})),
        ("filters", json!({"title_include":"../parent"})),
        ("filters", json!({"title_exclude":"Authorization: fixture"})),
        ("filters", json!({"include_tags":["cookie=fixture"]})),
        ("filters", json!({"include_tags":[r"C:\local\dir"]})),
    ] {
        let mut value_map = json!(draft.config);
        value_map[key] = value;
        let invalid = SubscriptionDraft {
            config: serde_json::from_value(value_map).unwrap(),
            ..draft.clone()
        };
        assert_eq!(
            catalog
                .ensure_subscription("invalid".into(), invalid)
                .await
                .unwrap_err()
                .code,
            ErrorCode::InvalidArgument
        );
    }
    let mut private = draft.clone();
    private.external_id.value = "file:///local/private".into();
    assert!(
        catalog
            .ensure_subscription("local-path".into(), private)
            .await
            .is_err()
    );
    let mut invalid = draft.clone();
    invalid.source_provider = "https://fixture.invalid".into();
    assert!(
        catalog
            .ensure_subscription("provider".into(), invalid)
            .await
            .is_err()
    );
    let mut invalid = draft.clone();
    invalid.title = "/local/private".into();
    assert!(
        catalog
            .ensure_subscription("title".into(), invalid)
            .await
            .is_err()
    );
    assert!(
        catalog
            .create(
                "untyped".into(),
                Record {
                    type_id: SUBSCRIPTION_TYPE.into(),
                    title: "Unbound".into(),
                    external_id: None,
                    properties: Default::default()
                }
            )
            .await
            .is_err()
    );
    assert!(
        catalog
            .create(
                "unvalidated-config".into(),
                Record {
                    type_id: PUBLIC_IDENTITY_TYPE.into(),
                    title: "Public".into(),
                    external_id: None,
                    properties: [(
                        SUBSCRIPTION_CONFIG_PROPERTY.into(),
                        json!({"context":"scrubbed"})
                    )]
                    .into()
                }
            )
            .await
            .is_err()
    );
    assert_eq!(library.state().await.unwrap(), state);
    let actual = catalog
        .ensure_subscription("valid".into(), draft)
        .await
        .unwrap();
    let state = library.state().await.unwrap();
    let mut invalid = actual.subscription.config.clone();
    invalid.account_ref = Some("unmapped-account-name".into());
    assert!(
        catalog
            .update_subscription("invalid-update".into(), actual.item_id.clone(), invalid)
            .await
            .is_err()
    );
    assert_eq!(library.state().await.unwrap(), state);
    let stored = library.get(actual.item_id.clone()).await.unwrap();
    let mut dirty = stored.properties[SUBSCRIPTION_CONFIG_PROPERTY].clone();
    dirty["filters"]["path"] = json!("/local/dir");
    library
        .apply(
            "raw-item-mutation".into(),
            None,
            vec![ItemMutation::SetProperty {
                item: ItemRef::Id(actual.item_id.clone()),
                key: SUBSCRIPTION_CONFIG_PROPERTY.into(),
                value: Some(dirty),
            }],
        )
        .await
        .unwrap();
    assert_eq!(
        catalog
            .subscription(actual.item_id.clone())
            .await
            .unwrap_err()
            .code,
        ErrorCode::FailedPrecondition
    );
    library
        .apply(
            "delete".into(),
            None,
            vec![ItemMutation::Delete {
                item: ItemRef::Id(actual.item_id.clone()),
            }],
        )
        .await
        .unwrap();
    assert_eq!(
        catalog.subscription(actual.item_id).await.unwrap_err().code,
        ErrorCode::NotFound
    );
    assert!(
        catalog
            .subscriptions(String::new(), 1)
            .await
            .unwrap()
            .entries
            .is_empty()
    );
    drop(library);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn checks_the_full_synchronized_property_map_including_existing_identity_properties() {
    let (_dir, _url, owner, library) = database().await;
    let catalog = library.catalog();
    let author = draft(SubscriptionKind::PublicIdentity, "bounded");
    let id = record(&library, PUBLIC_IDENTITY_TYPE, author.external_id.clone()).await;
    let bound = catalog
        .ensure_subscription("bind-limit".into(), author)
        .await
        .unwrap();
    let mut config = bound.subscription.config;
    let mut item = library.get(id.clone()).await.unwrap();
    // Fill the map up to its exact on-wire limit. Existing projection facts count too.
    item.properties.insert("fixture:label".into(), json!(""));
    let padding = MAX_ITEM_PROPERTIES_BYTES - serde_json::to_vec(&item.properties).unwrap().len();
    library
        .apply(
            "fill".into(),
            None,
            vec![ItemMutation::SetProperty {
                item: ItemRef::Id(id.clone()),
                key: "fixture:label".into(),
                value: Some(json!("a".repeat(padding - 1))),
            }],
        )
        .await
        .unwrap();
    config.interval_secs = 10000;
    let at_limit = catalog
        .update_subscription("exact-limit".into(), id.clone(), config.clone())
        .await
        .unwrap();
    assert_eq!(
        serde_json::to_vec(&library.get(id.clone()).await.unwrap().properties)
            .unwrap()
            .len(),
        MAX_ITEM_PROPERTIES_BYTES
    );
    config.interval_secs = 100000;
    assert_eq!(
        catalog
            .update_subscription("over-limit".into(), id.clone(), config)
            .await
            .unwrap_err()
            .code,
        ErrorCode::ResourceExhausted
    );
    assert_eq!(catalog.subscription(id).await.unwrap(), at_limit);
    drop(library);
    owner.close().await.unwrap();
}
