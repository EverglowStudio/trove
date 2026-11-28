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
        .update_subscription("update".into(), identity.clone(), updated.clone(), false)
        .await
        .unwrap();
    assert_eq!(updated_item.subscription.config, updated);
    let state = library.state().await.unwrap();
    assert_eq!(
        catalog
            .update_subscription("update".into(), identity.clone(), updated.clone(), false)
            .await
            .unwrap(),
        updated_item
    );
    for (cmd, expected) in [("subscribe", &bound), ("another-ensure", &updated_item)] {
        assert_eq!(
            &catalog
                .ensure_subscription(cmd.into(), author.clone())
                .await
                .unwrap(),
            expected
        );
    }
    let mut changed = updated.clone();
    changed.interval_secs += 1;
    assert_eq!(
        catalog
            .update_subscription("update".into(), identity.clone(), changed, false)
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
            .update_subscription(
                "premature-move".into(),
                identity.clone(),
                moved.clone(),
                true
            )
            .await
            .unwrap_err()
            .code,
        ErrorCode::FailedPrecondition
    );
    assert_eq!(library.state().await.unwrap(), state);
    updated.enabled = false;
    catalog
        .update_subscription("pause".into(), identity.clone(), updated, false)
        .await
        .unwrap();
    let moved = catalog
        .update_subscription("reassign".into(), identity.clone(), moved, true)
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
            .update_subscription(
                "invalid-update".into(),
                actual.item_id.clone(),
                invalid,
                false
            )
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
    catalog
        .update_subscription("exact-limit".into(), id.clone(), config.clone(), false)
        .await
        .unwrap();
    assert_eq!(
        serde_json::to_vec(&library.get(id.clone()).await.unwrap().properties)
            .unwrap()
            .len(),
        MAX_ITEM_PROPERTIES_BYTES
    );
    // Grow the node by exactly the space released by the interval.
    config.execution_node_id.push_str("-b");
    config.interval_secs = 100;
    let at_limit = catalog
        .update_subscription("swap-at-limit".into(), id.clone(), config.clone(), true)
        .await
        .unwrap();
    config.interval_secs = 1000;
    assert_eq!(
        catalog
            .update_subscription("over-limit".into(), id.clone(), config, false)
            .await
            .unwrap_err()
            .code,
        ErrorCode::ResourceExhausted
    );
    assert_eq!(catalog.subscription(id).await.unwrap(), at_limit);
    drop(library);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn new_and_bound_subscriptions_accept_full_size_field_maps() {
    let (_dir, _url, owner, library) = database().await;
    for (remote, kind) in [
        ("packed-a", SubscriptionKind::PublicIdentity),
        ("packed-b", SubscriptionKind::Collection),
    ] {
        let mut packed = draft(kind, remote);
        packed.config.filters.include_tags = vec!["t".repeat(248); 64];
        packed.validate().unwrap();
        if kind == SubscriptionKind::PublicIdentity {
            record(&library, PUBLIC_IDENTITY_TYPE, packed.external_id.clone()).await;
        }
        let item = library
            .catalog()
            .ensure_subscription(remote.into(), packed.clone())
            .await
            .unwrap();
        let stored = library.get(item.item_id).await.unwrap();
        assert_eq!(
            stored.properties[SUBSCRIPTION_CONFIG_PROPERTY],
            json!(packed.config)
        );
        let bytes = serde_json::to_vec(&stored.properties).unwrap().len();
        assert!((MAX_ITEM_PROPERTIES_BYTES - 100..=MAX_ITEM_PROPERTIES_BYTES).contains(&bytes));
    }
    owner.close().await.unwrap();
}

#[tokio::test]
async fn delayed_noop_replay_preserves_the_new_assignment_and_checks_the_original_intent() {
    let (_dir, url, owner, library) = database().await;
    let catalog = library.catalog();
    let mut initial = draft(SubscriptionKind::Collection, "change");
    initial.config.enabled = true;
    let first = catalog
        .ensure_subscription("first".into(), initial.clone())
        .await
        .unwrap();
    let before = library.state().await.unwrap();
    assert!(
        catalog
            .subscription_update_receipt("enable-a", &first.item_id, &initial.config)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(library.state().await.unwrap(), before);
    // A new command whose result already matches is still a durable command.
    let ack = catalog
        .update_subscription(
            "enable-a".into(),
            first.item_id.clone(),
            initial.config.clone(),
            false,
        )
        .await
        .unwrap();
    let mut paused = initial.config.clone();
    paused.enabled = false;
    catalog
        .update_subscription(
            "pause-a".into(),
            first.item_id.clone(),
            paused.clone(),
            false,
        )
        .await
        .unwrap();
    let state = library.state().await.unwrap();
    assert_eq!(
        catalog
            .update_subscription(
                "enable-a".into(),
                first.item_id.clone(),
                initial.config.clone(),
                false
            )
            .await
            .unwrap(),
        ack
    );
    assert_eq!(library.state().await.unwrap(), state);
    assert_eq!(
        catalog
            .subscription(first.item_id.clone())
            .await
            .unwrap()
            .subscription
            .config,
        paused
    );
    let mut moved = paused.clone();
    moved.execution_node_id = "node-b".into();
    moved.enabled = true;
    catalog
        .update_subscription("move".into(), first.item_id.clone(), moved.clone(), true)
        .await
        .unwrap();
    drop(library);
    owner.close().await.unwrap();
    let owner = Owner::open(&url).await.unwrap();
    let library = Library::local(owner.clone(), "subscriptions");
    let catalog = library.catalog();
    assert_eq!(
        catalog
            .subscription_update_receipt("enable-a", &first.item_id, &initial.config)
            .await
            .unwrap(),
        Some(ack.clone())
    );
    assert_eq!(
        catalog
            .subscription_update_receipt("enable-a", &first.item_id, &paused)
            .await
            .unwrap_err()
            .code,
        ErrorCode::Aborted
    );
    let state = library.state().await.unwrap();
    assert_eq!(
        catalog
            .update_subscription(
                "enable-a".into(),
                first.item_id.clone(),
                initial.config.clone(),
                false
            )
            .await
            .unwrap(),
        ack
    );
    assert_eq!(
        catalog
            .update_subscription(
                "pause-a".into(),
                first.item_id.clone(),
                paused.clone(),
                false
            )
            .await
            .unwrap()
            .subscription
            .config,
        paused
    );
    assert_eq!(
        catalog
            .subscription(first.item_id.clone())
            .await
            .unwrap()
            .subscription
            .config,
        moved
    );
    assert_eq!(
        catalog
            .update_subscription("enable-a".into(), first.item_id.clone(), moved, false)
            .await
            .unwrap_err()
            .code,
        ErrorCode::Aborted
    );
    assert_eq!(library.state().await.unwrap(), state);
    let other = catalog
        .ensure_subscription("other".into(), draft(SubscriptionKind::Collection, "other"))
        .await
        .unwrap();
    assert_eq!(
        catalog
            .update_subscription(
                "enable-a".into(),
                other.item_id.clone(),
                other.subscription.config.clone(),
                false
            )
            .await
            .unwrap_err()
            .code,
        ErrorCode::Aborted
    );
    assert_eq!(
        catalog
            .ensure_subscription("first".into(), other.subscription)
            .await
            .unwrap_err()
            .code,
        ErrorCode::Aborted
    );
    drop(library);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn a_field_edit_on_an_atomic_config_leaves_the_original_item_and_receipt_intact() {
    use weft_core::items::{ItemPropertyMutation, ItemPropertyValue};

    let (_dir, _url, owner, library) = database().await;
    let initial = draft(SubscriptionKind::Collection, "atomic");
    let catalog = library.catalog();
    let bound = catalog
        .ensure_subscription("bind".into(), initial.clone())
        .await
        .unwrap();
    library
        .apply(
            "atomic-storage".into(),
            None,
            vec![ItemMutation::EditProperties {
                item: ItemRef::Id(bound.item_id.clone()),
                mutations: vec![ItemPropertyMutation::MapSet {
                    path: Vec::new(),
                    key: SUBSCRIPTION_CONFIG_PROPERTY.into(),
                    value: ItemPropertyValue::Atomic(json!(initial.config)),
                }],
            }],
        )
        .await
        .unwrap();
    let before = library.state().await.unwrap();
    let mut changed = initial.config.clone();
    changed.interval_secs += 1;
    assert_eq!(
        catalog
            .update_subscription(
                "field-edit".into(),
                bound.item_id.clone(),
                changed.clone(),
                false
            )
            .await
            .unwrap_err()
            .code,
        ErrorCode::InvalidArgument,
    );
    assert_eq!(
        catalog.subscription(bound.item_id.clone()).await.unwrap(),
        bound
    );
    assert_eq!(
        catalog
            .ensure_subscription("bind".into(), initial)
            .await
            .unwrap(),
        bound
    );
    assert!(
        catalog
            .subscription_update_receipt("field-edit", &bound.item_id, &changed)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(library.state().await.unwrap(), before);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn public_external_https_identity_round_trips_and_rejects_private_url_parts() {
    let (_dir, _url, owner, library) = database().await;
    let catalog = library.catalog();
    let public = draft(
        SubscriptionKind::PublicIdentity,
        "https://artist.example/people/42",
    );
    let bound = catalog
        .ensure_subscription("public-url".into(), public.clone())
        .await
        .unwrap();
    assert_eq!(
        catalog
            .lookup(
                Some(PUBLIC_IDENTITY_TYPE.into()),
                public.external_id,
                String::new(),
                2
            )
            .await
            .unwrap()
            .entries[0]
            .item
            .id,
        bound.item_id
    );
    for url in [
        "https://user@artist.example/a",
        "https://user:pass@artist.example/a",
        "https://artist.example/a?value=fixture",
        "https://artist.example/a#fixture",
    ] {
        assert!(
            catalog
                .ensure_subscription(
                    "invalid-url".into(),
                    draft(SubscriptionKind::PublicIdentity, url)
                )
                .await
                .is_err()
        );
    }
    drop(library);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn existing_display_titles_and_literal_filters_are_not_reclassified_as_credentials() {
    let (_dir, _url, owner, library) = database().await;
    let catalog = library.catalog();
    let public = draft(SubscriptionKind::PublicIdentity, "peer/42");
    let id = record(&library, PUBLIC_IDENTITY_TYPE, public.external_id.clone()).await;
    let display = "Bearer of Light\nArt / Music \\ Archive";
    library
        .apply(
            "display".into(),
            None,
            vec![ItemMutation::SetTitle {
                item: ItemRef::Id(id.clone()),
                title: display.into(),
            }],
        )
        .await
        .unwrap();
    let mut public = public;
    public.config.filters.title_include = Some("Bearer of Light".into());
    public.config.enabled = true;
    let bound = catalog
        .ensure_subscription("bind-display".into(), public)
        .await
        .unwrap();
    assert_eq!(bound.subscription.title, display);
    let mut paused = bound.subscription.config;
    paused.enabled = false;
    assert!(
        !catalog
            .update_subscription("pause-display".into(), id.clone(), paused.clone(), false)
            .await
            .unwrap()
            .subscription
            .config
            .enabled
    );
    paused.filters.title_include = Some("dir=/Users/example/private".into());
    assert_eq!(
        catalog
            .update_subscription("embedded-path".into(), id, paused, false)
            .await
            .unwrap_err()
            .code,
        ErrorCode::InvalidArgument
    );
    drop(library);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn racing_commands_bind_one_intent_and_replay_the_original_existing_item() {
    let (_dir, url, owner, library) = database().await;
    let catalog = library.catalog();
    let original = draft(SubscriptionKind::PublicIdentity, "peer/42");
    let id = record(&library, PUBLIC_IDENTITY_TYPE, original.external_id.clone()).await;
    let bound = catalog
        .ensure_subscription("first-bind".into(), original.clone())
        .await
        .unwrap();
    let noop = catalog
        .ensure_subscription("existing-bind".into(), original.clone())
        .await
        .unwrap();
    assert_eq!(noop, bound);
    let other_owner = Owner::open(&url).await.unwrap();
    let other = Library::local(other_owner.clone(), "subscriptions");
    let second = other.catalog();
    let mut changed = original.config.clone();
    changed.interval_secs += 11;
    let (left, right) = tokio::join!(
        catalog.update_subscription("shared".into(), id.clone(), original.config.clone(), false),
        second.update_subscription("shared".into(), id.clone(), changed.clone(), false),
    );
    let (accepted, conflict) = match (left, right) {
        (Ok(ok), Err(error)) | (Err(error), Ok(ok)) => (ok, error),
        result => panic!("expected one accepted intent, got {result:?}"),
    };
    assert_eq!(conflict.code, ErrorCode::Aborted);
    assert_eq!(accepted, catalog.subscription(id.clone()).await.unwrap());
    let second_record = record(&library, PUBLIC_IDENTITY_TYPE, original.external_id.clone()).await;
    assert_ne!(id, second_record);
    library
        .apply(
            "rename".into(),
            None,
            vec![ItemMutation::SetTitle {
                item: ItemRef::Id(id.clone()),
                title: "Renamed".into(),
            }],
        )
        .await
        .unwrap();
    let state = library.state().await.unwrap();
    // Both the original bind and the zero-mutation ensure still identify the same
    // UUID and observed title. They do not try to resolve the now-ambiguous index.
    for command in ["first-bind", "existing-bind"] {
        assert_eq!(
            catalog
                .ensure_subscription(command.into(), original.clone())
                .await
                .unwrap(),
            bound
        );
    }
    assert_eq!(
        catalog
            .update_subscription(
                "shared".into(),
                id,
                accepted.subscription.config.clone(),
                false
            )
            .await
            .unwrap(),
        accepted
    );
    assert_eq!(library.state().await.unwrap(), state);
    drop(other);
    other_owner.close().await.unwrap();
    drop(library);
    owner.close().await.unwrap();
}
