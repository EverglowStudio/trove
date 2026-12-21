#![cfg(not(target_arch = "wasm32"))]

use serde_json::json;
use std::collections::BTreeSet;
use trove_core::library::{
    ItemMutation, ItemQuery, ItemQueryScope, ItemRef, Library,
    catalog::{
        facts::{MediaKind, SOURCE_PROVIDER},
        *,
    },
    views::presets::{
        ProviderManifestMetadata, ProviderSubscriptionCapabilities, SubscriptionTargetCapabilities,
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
            manual_only: false,
            filters: SubscriptionFilters::default(),
            route_policy: SubscriptionRoute::Direct,
            execution_node_id: "node-a".into(),
            parent_item_id: None,
            account_ref: None,
            initial_window: None,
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
            (SUBSCRIPTION_REVISION_PROPERTY.into(), json!(1)),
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
        .update_subscription(
            "update".into(),
            identity.clone(),
            bound.revision,
            updated.clone(),
            false,
        )
        .await
        .unwrap();
    assert_eq!(subscription_revision_counter(updated_item.revision), 2);
    assert_ne!(updated_item.revision, bound.revision);
    assert_eq!(updated_item.subscription.config, updated);
    let state = library.state().await.unwrap();
    assert_eq!(
        catalog
            .update_subscription(
                "update".into(),
                identity.clone(),
                bound.revision,
                updated.clone(),
                false
            )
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
            .update_subscription(
                "update".into(),
                identity.clone(),
                bound.revision,
                changed,
                false
            )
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
                updated_item.revision,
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
    let paused = catalog
        .update_subscription(
            "pause".into(),
            identity.clone(),
            updated_item.revision,
            updated,
            false,
        )
        .await
        .unwrap();
    let moved = catalog
        .update_subscription(
            "reassign".into(),
            identity.clone(),
            paused.revision,
            moved,
            true,
        )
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

#[test]
fn manual_only_subscription_config_and_target_capability_contracts() {
    let mut cfg = draft(SubscriptionKind::Collection, "collection:manual").config;
    assert!(!cfg.manual_only);
    let default_json = serde_json::to_value(&cfg).unwrap();
    assert!(default_json.get("manual_only").is_none());
    let decoded_default: SubscriptionConfig = serde_json::from_value(default_json).unwrap();
    assert!(!decoded_default.manual_only);

    cfg.manual_only = true;
    let manual_json = serde_json::to_value(&cfg).unwrap();
    assert_eq!(manual_json["manual_only"], json!(true));
    let decoded_manual: SubscriptionConfig = serde_json::from_value(manual_json).unwrap();
    assert!(decoded_manual.manual_only);

    let manual_cap = SubscriptionTargetCapabilities {
        kind: SubscriptionKind::Collection,
        target_prefix: Some("manual:".into()),
        initial_windows: vec![],
        default_initial_window: None,
        video_qualities: vec![],
        filter_rebind: false,
        author_username: false,
        retry_scan: false,
        continuous_history: false,
        history_target: false,
        manual_only: true,
    };
    let meta = ProviderManifestMetadata {
        subscriptions: Some(ProviderSubscriptionCapabilities {
            targets: vec![manual_cap.clone()],
        }),
        ..Default::default()
    };
    meta.validate().unwrap();
    let mut periodic_cfg = cfg.clone();
    periodic_cfg.manual_only = false;
    assert!(
        meta.validate_subscription_config(
            SubscriptionKind::Collection,
            "manual:orders",
            &periodic_cfg,
        )
        .is_err()
    );
    meta.validate_subscription_config(SubscriptionKind::Collection, "manual:orders", &cfg)
        .unwrap();

    let mut invalid_cap = manual_cap;
    invalid_cap.continuous_history = true;
    assert!(invalid_cap.validate().is_err());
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
async fn subscription_page_matches_summary_cursors_and_current_subscription_details() {
    let (_dir, _url, owner, library) = database().await;
    let catalog = library.catalog();
    let author = catalog
        .ensure_subscription(
            "author".into(),
            draft(SubscriptionKind::PublicIdentity, "creator/42"),
        )
        .await
        .unwrap();
    record(
        &library,
        PUBLIC_IDENTITY_TYPE,
        draft(SubscriptionKind::PublicIdentity, "unsubscribed").external_id,
    )
    .await;
    let mut collection = draft(SubscriptionKind::Collection, "by-tag");
    collection.title = "Tag collection".into();
    collection.source_provider = "fixture-list".into();
    let collection = catalog
        .ensure_subscription("collection".into(), collection)
        .await
        .unwrap();
    let other = catalog
        .ensure_subscription(
            "other".into(),
            draft(SubscriptionKind::Collection, "recent"),
        )
        .await
        .unwrap();

    let mut config = author.subscription.config.clone();
    config.enabled = true;
    config.interval_secs = 420;
    config.filters.media_kinds = vec![MediaKind::Video];
    config.route_policy = SubscriptionRoute::Pool("public:pool".into());
    let updated = catalog
        .update_subscription(
            "enable".into(),
            author.item_id,
            author.revision,
            config,
            false,
        )
        .await
        .unwrap();
    assert_ne!(updated.revision, author.revision);

    let mut after = String::new();
    let mut seen = BTreeSet::new();
    for (count, has_more) in [(2, true), (1, false)] {
        let summaries = catalog.subscriptions(after.clone(), 2).await.unwrap();
        let page = catalog.subscription_page(after, 2).await.unwrap();
        assert_eq!(page.through, summaries.through);
        assert_eq!(page.has_more, summaries.has_more);
        assert_eq!(page.has_more, has_more);
        assert_eq!(page.entries.len(), count);
        assert_eq!(page.entries.len(), summaries.entries.len());
        for (detail, summary) in page.entries.into_iter().zip(summaries.entries) {
            assert_eq!(detail, catalog.subscription(summary.item.id).await.unwrap());
            assert!(seen.insert(detail.item_id));
        }
        after = page.through;
    }
    assert_eq!(
        seen,
        [updated.item_id, collection.item_id, other.item_id].into()
    );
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
                actual.revision,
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
    assert!(matches!(
        catalog.subscription_page(String::new(), 1).await,
        Err(error) if error.code == ErrorCode::FailedPrecondition
    ));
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
    let exact = catalog
        .update_subscription(
            "exact-limit".into(),
            id.clone(),
            bound.revision,
            config.clone(),
            false,
        )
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
        .update_subscription(
            "swap-at-limit".into(),
            id.clone(),
            exact.revision,
            config.clone(),
            true,
        )
        .await
        .unwrap();
    config.interval_secs = 1000;
    assert_eq!(
        catalog
            .update_subscription(
                "over-limit".into(),
                id.clone(),
                at_limit.revision,
                config,
                false
            )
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
        packed.config.filters.include_tags = vec!["t".repeat(247); 64];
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
            .subscription_update_receipt(
                "enable-a",
                &first.item_id,
                first.revision,
                &initial.config
            )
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
            first.revision,
            initial.config.clone(),
            false,
        )
        .await
        .unwrap();
    let mut paused = initial.config.clone();
    paused.enabled = false;
    let paused_item = catalog
        .update_subscription(
            "pause-a".into(),
            first.item_id.clone(),
            ack.revision,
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
                first.revision,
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
        .update_subscription(
            "move".into(),
            first.item_id.clone(),
            paused_item.revision,
            moved.clone(),
            true,
        )
        .await
        .unwrap();
    drop(library);
    owner.close().await.unwrap();
    let owner = Owner::open(&url).await.unwrap();
    let library = Library::local(owner.clone(), "subscriptions");
    let catalog = library.catalog();
    assert_eq!(
        catalog
            .subscription_update_receipt(
                "enable-a",
                &first.item_id,
                first.revision,
                &initial.config
            )
            .await
            .unwrap(),
        Some(ack.clone())
    );
    assert_eq!(
        catalog
            .subscription_update_receipt("enable-a", &first.item_id, first.revision, &paused)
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
                first.revision,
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
                ack.revision,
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
            .update_subscription(
                "enable-a".into(),
                first.item_id.clone(),
                first.revision,
                moved,
                false
            )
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
                other.revision,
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
                bound.revision,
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
            .subscription_update_receipt("field-edit", &bound.item_id, bound.revision, &changed)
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
    let paused_item = catalog
        .update_subscription(
            "pause-display".into(),
            id.clone(),
            bound.revision,
            paused.clone(),
            false,
        )
        .await
        .unwrap();
    assert!(!paused_item.subscription.config.enabled);
    paused.filters.title_include = Some("dir=/Users/example/private".into());
    assert_eq!(
        catalog
            .update_subscription(
                "embedded-path".into(),
                id,
                paused_item.revision,
                paused,
                false,
            )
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
        catalog.update_subscription(
            "shared".into(),
            id.clone(),
            bound.revision,
            original.config.clone(),
            false
        ),
        second.update_subscription(
            "shared".into(),
            id.clone(),
            bound.revision,
            changed.clone(),
            false
        ),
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
                bound.revision,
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

#[test]
fn initial_window_utc_boundaries_filter_normalization_and_manifest_capabilities() {
    use chrono::DateTime;
    use trove_core::library::views::{
        ProviderManifestMetadata, ProviderSubscriptionCapabilities, SubscriptionTargetCapabilities,
    };

    let ms = |rfc3339: &str| {
        DateTime::parse_from_rfc3339(rfc3339)
            .unwrap()
            .timestamp_millis()
    };

    // UTC month boundary: 2026-12-31T23:59:59.999Z vs 2027-01-01T00:00:00.000Z
    assert_eq!(
        SubscriptionInitialWindow::CurrentMonth
            .resolve_utc(ms("2026-12-31T23:59:59.999Z"))
            .unwrap(),
        ResolvedInitialWindow::After("2026-12-01T00:00:00Z".into())
    );
    assert_eq!(
        SubscriptionInitialWindow::CurrentMonth
            .resolve_utc(ms("2027-01-01T00:00:00.000Z"))
            .unwrap(),
        ResolvedInitialWindow::After("2027-01-01T00:00:00Z".into())
    );
    assert_eq!(
        SubscriptionInitialWindow::CurrentMonth
            .resolve_utc(ms("2028-02-29T18:30:00.123Z"))
            .unwrap(),
        ResolvedInitialWindow::After("2028-02-01T00:00:00Z".into())
    );

    // UTC year boundary
    assert_eq!(
        SubscriptionInitialWindow::CurrentYear
            .resolve_utc(ms("2026-12-31T23:59:59.999Z"))
            .unwrap(),
        ResolvedInitialWindow::After("2026-01-01T00:00:00Z".into())
    );
    assert_eq!(
        SubscriptionInitialWindow::CurrentYear
            .resolve_utc(ms("2027-01-01T00:00:00.000Z"))
            .unwrap(),
        ResolvedInitialWindow::After("2027-01-01T00:00:00Z".into())
    );

    // Since with offset normalizes to canonical UTC; invalid RFC3339 rejected
    assert_eq!(
        SubscriptionInitialWindow::Since("2026-06-01T08:00:00+08:00".into())
            .resolve_utc(ms("2026-12-05T00:00:00Z"))
            .unwrap(),
        ResolvedInitialWindow::After("2026-06-01T00:00:00Z".into())
    );
    assert!(
        SubscriptionInitialWindow::Since("not-a-timestamp".into())
            .validate()
            .is_err()
    );
    assert_eq!(
        SubscriptionInitialWindow::HeadOnly
            .resolve_utc(ms("2026-12-05T00:00:00Z"))
            .unwrap(),
        ResolvedInitialWindow::HeadOnly
    );
    assert_eq!(
        SubscriptionInitialWindow::All
            .resolve_utc(ms("2026-12-05T00:00:00Z"))
            .unwrap(),
        ResolvedInitialWindow::All
    );

    // Filter normalization & dedup
    let a = SubscriptionFilters {
        include_tags: vec![" Beta ".into(), "ALPHA".into(), "alpha".into()],
        exclude_tags: vec!["Z".into(), "a".into(), "z".into()],
        media_kinds: vec![MediaKind::Video, MediaKind::Image, MediaKind::Video],
        video_quality: Some(SubscriptionVideoQuality::Best),
        ..Default::default()
    };
    let b = SubscriptionFilters {
        include_tags: vec!["alpha".into(), "beta".into()],
        exclude_tags: vec!["a".into(), "z".into()],
        media_kinds: vec![MediaKind::Image, MediaKind::Video],
        video_quality: Some(SubscriptionVideoQuality::Best),
        ..Default::default()
    };
    assert_eq!(a.normalized(), b.normalized());
    assert_ne!(
        a.normalized(),
        SubscriptionFilters {
            video_quality: Some(SubscriptionVideoQuality::All),
            ..b
        }
        .normalized()
    );

    // Manifest subscription capabilities validation & longest-prefix matching
    let meta = ProviderManifestMetadata {
        view: None,
        discovery_stats: false,
        quality_upgrade: false,
        quality_views_only_v2: false,
        diagnostics: Vec::new(),
        subscriptions: Some(ProviderSubscriptionCapabilities {
            targets: vec![
                SubscriptionTargetCapabilities {
                    kind: SubscriptionKind::PublicIdentity,
                    target_prefix: Some("creator/".into()),
                    initial_windows: vec![
                        SubscriptionInitialWindowKind::CurrentMonth,
                        SubscriptionInitialWindowKind::CurrentYear,
                        SubscriptionInitialWindowKind::Since,
                        SubscriptionInitialWindowKind::All,
                        SubscriptionInitialWindowKind::HeadOnly,
                    ],
                    default_initial_window: None,
                    video_qualities: vec![
                        SubscriptionVideoQuality::Best,
                        SubscriptionVideoQuality::All,
                    ],
                    filter_rebind: true,
                    author_username: true,
                    retry_scan: false,
                    continuous_history: true,
                    history_target: true,
                    manual_only: false,
                },
                SubscriptionTargetCapabilities {
                    kind: SubscriptionKind::PublicIdentity,
                    target_prefix: Some("creator/special/".into()),
                    initial_windows: vec![SubscriptionInitialWindowKind::HeadOnly],
                    default_initial_window: Some(SubscriptionInitialWindowKind::HeadOnly),
                    video_qualities: Vec::new(),
                    filter_rebind: false,
                    author_username: false,
                    retry_scan: false,
                    continuous_history: false,
                    history_target: false,
                    manual_only: false,
                },
            ],
        }),
    };
    meta.validate().unwrap();
    let serialized = serde_json::to_value(&meta).unwrap();
    let targets = &serialized["subscriptions"]["targets"];
    assert_eq!(targets[0]["continuous_history"], true);
    assert!(targets[1].get("continuous_history").is_none());
    assert_eq!(targets[0]["history_target"], true);
    assert!(targets[1].get("history_target").is_none());
    let mut invalid = serialized.clone();
    invalid["subscriptions"]["targets"][1]["history_target"] = true.into();
    assert!(ProviderManifestMetadata::parse(&serde_json::to_vec(&invalid).unwrap()).is_err());
    let meta = ProviderManifestMetadata::parse(&serde_json::to_vec(&serialized).unwrap()).unwrap();
    let general = meta
        .subscription_capabilities(SubscriptionKind::PublicIdentity, "creator/42")
        .unwrap();
    assert!(general.continuous_history);
    assert_eq!(
        general.effective_default_initial_window(),
        Some(SubscriptionInitialWindow::CurrentMonth)
    );
    let special = meta
        .subscription_capabilities(SubscriptionKind::PublicIdentity, "creator/special/7")
        .unwrap();
    assert!(!special.continuous_history);
    assert_eq!(
        special.effective_default_initial_window(),
        Some(SubscriptionInitialWindow::HeadOnly)
    );
    assert!(
        meta.subscription_capabilities(SubscriptionKind::PublicIdentity, "board/1")
            .is_none()
    );

    // Reject explicit unsupported options on mismatched/restricted target
    let mut cfg = draft(SubscriptionKind::PublicIdentity, "creator/special/7").config;
    cfg.initial_window = Some(SubscriptionInitialWindow::CurrentMonth);
    assert!(
        meta.validate_subscription_config(
            SubscriptionKind::PublicIdentity,
            "creator/special/7",
            &cfg
        )
        .is_err()
    );
    cfg.initial_window = Some(SubscriptionInitialWindow::HeadOnly);
    cfg.filters.video_quality = Some(SubscriptionVideoQuality::Best);
    assert!(
        meta.validate_subscription_config(
            SubscriptionKind::PublicIdentity,
            "creator/special/7",
            &cfg
        )
        .is_err()
    );
    meta.validate_subscription_config(SubscriptionKind::PublicIdentity, "creator/42", &cfg)
        .unwrap();

    // Reject invalid manifest: default_initial_window not in initial_windows, or duplicate target
    let bad_default = ProviderManifestMetadata {
        view: None,
        discovery_stats: false,
        quality_upgrade: false,
        quality_views_only_v2: false,
        diagnostics: Vec::new(),
        subscriptions: Some(ProviderSubscriptionCapabilities {
            targets: vec![SubscriptionTargetCapabilities {
                kind: SubscriptionKind::Collection,
                target_prefix: None,
                initial_windows: vec![SubscriptionInitialWindowKind::All],
                default_initial_window: Some(SubscriptionInitialWindowKind::CurrentMonth),
                video_qualities: Vec::new(),
                filter_rebind: false,
                author_username: false,
                retry_scan: false,
                continuous_history: false,
                history_target: false,
                manual_only: false,
            }],
        }),
    };
    assert!(bad_default.validate().is_err());

    let dup_target = ProviderManifestMetadata {
        view: None,
        discovery_stats: false,
        quality_upgrade: false,
        quality_views_only_v2: false,
        diagnostics: Vec::new(),
        subscriptions: Some(ProviderSubscriptionCapabilities {
            targets: vec![
                SubscriptionTargetCapabilities {
                    kind: SubscriptionKind::Collection,
                    target_prefix: Some("feed/".into()),
                    initial_windows: vec![SubscriptionInitialWindowKind::All],
                    default_initial_window: None,
                    video_qualities: Vec::new(),
                    filter_rebind: false,
                    author_username: false,
                    retry_scan: false,
                    continuous_history: false,
                    history_target: false,
                    manual_only: false,
                },
                SubscriptionTargetCapabilities {
                    kind: SubscriptionKind::Collection,
                    target_prefix: Some("feed/".into()),
                    initial_windows: vec![SubscriptionInitialWindowKind::HeadOnly],
                    default_initial_window: None,
                    video_qualities: Vec::new(),
                    filter_rebind: false,
                    author_username: false,
                    retry_scan: false,
                    continuous_history: false,
                    history_target: false,
                    manual_only: false,
                },
            ],
        }),
    };
    assert!(dup_target.validate().is_err());
}

#[tokio::test]
async fn subscription_revision_cas_concurrent_updates_replay_and_legacy_missing_property() {
    let (_dir, url, owner, library) = database().await;
    let catalog = library.catalog();
    let initial = draft(SubscriptionKind::Collection, "rev-cas");
    let (created, was_created) = catalog
        .ensure_subscription_outcome("ensure-rev".into(), initial.clone())
        .await
        .unwrap();
    assert!(was_created);
    assert_eq!(subscription_revision_counter(created.revision), 1);

    // Ensure on existing item returns created == false
    let (reused, was_created_again) = catalog
        .ensure_subscription_outcome("ensure-rev-2".into(), initial.clone())
        .await
        .unwrap();
    assert!(!was_created_again);
    assert_eq!(reused, created);

    // Simulate pre-W2-S DB item lacking trove:subscription_revision property: decodes with counter 1
    library
        .apply(
            "drop-rev-prop".into(),
            None,
            vec![ItemMutation::SetProperty {
                item: ItemRef::Id(created.item_id.clone()),
                key: SUBSCRIPTION_REVISION_PROPERTY.into(),
                value: None,
            }],
        )
        .await
        .unwrap();
    assert_eq!(
        catalog
            .subscription(created.item_id.clone())
            .await
            .unwrap()
            .revision,
        created.revision
    );

    // Stale expected_revision fails with Aborted
    let mut cfg2 = created.subscription.config.clone();
    cfg2.interval_secs = 1800;
    assert_eq!(
        catalog
            .update_subscription(
                "stale-0".into(),
                created.item_id.clone(),
                0,
                cfg2.clone(),
                false
            )
            .await
            .unwrap_err()
            .code,
        ErrorCode::Aborted
    );
    assert_eq!(
        catalog
            .update_subscription(
                "stale-wrong".into(),
                created.item_id.clone(),
                created.revision ^ 1,
                cfg2.clone(),
                false
            )
            .await
            .unwrap_err()
            .code,
        ErrorCode::Aborted
    );

    // Valid expected_revision bumps counter 1 -> 2 (and writes trove:subscription_revision = 2)
    let updated = catalog
        .update_subscription(
            "edit-1".into(),
            created.item_id.clone(),
            created.revision,
            cfg2.clone(),
            false,
        )
        .await
        .unwrap();
    assert_eq!(subscription_revision_counter(updated.revision), 2);
    assert_ne!(updated.revision, created.revision);

    // Concurrent updates with distinct command_ids and same expected_revision: exactly one wins
    let second_owner = Owner::open(&url).await.unwrap();
    let second_lib = Library::local(second_owner.clone(), "subscriptions");
    let second_catalog = second_lib.catalog();
    let mut cfg_a = cfg2.clone();
    cfg_a.interval_secs = 900;
    let mut cfg_b = cfg2.clone();
    cfg_b.interval_secs = 1200;
    let (res_a, res_b) = tokio::join!(
        catalog.update_subscription(
            "race-a".into(),
            created.item_id.clone(),
            updated.revision,
            cfg_a,
            false
        ),
        second_catalog.update_subscription(
            "race-b".into(),
            created.item_id.clone(),
            updated.revision,
            cfg_b,
            false
        ),
    );
    let (winner, loser) = match (res_a, res_b) {
        (Ok(ok), Err(err)) | (Err(err), Ok(ok)) => (ok, err),
        other => panic!("expected exactly one CAS winner, got {other:?}"),
    };
    assert_eq!(subscription_revision_counter(winner.revision), 3);
    assert_eq!(loser.code, ErrorCode::Aborted);

    // Idempotent replay of "edit-1" returns original revision receipt even though current is counter 3
    let replayed = catalog
        .update_subscription(
            "edit-1".into(),
            created.item_id.clone(),
            created.revision,
            cfg2.clone(),
            false,
        )
        .await
        .unwrap();
    assert_eq!(replayed, updated);
    assert_eq!(
        catalog.subscription(created.item_id.clone()).await.unwrap(),
        winner
    );

    // Reusing command_id "edit-1" with different expected_revision fails with Aborted
    assert_eq!(
        catalog
            .update_subscription(
                "edit-1".into(),
                created.item_id.clone(),
                updated.revision,
                cfg2,
                false
            )
            .await
            .unwrap_err()
            .code,
        ErrorCode::Aborted
    );

    drop(second_lib);
    second_owner.close().await.unwrap();
    drop(library);
    owner.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn disconnected_crdt_merge_changes_cas_revision_and_blocks_pre_merge_writes() {
    use weft_core::{
        CancellationToken, lan,
        proto::weft::items::v1::{ItemSpaceKey, PairRequest},
    };

    let dir = tempfile::tempdir().unwrap();
    let url_a = format!("sqlite:{}", dir.path().join("a.db").display());
    let url_b = format!("sqlite:{}", dir.path().join("b.db").display());
    let owner_a = Owner::open(&url_a).await.unwrap();
    let owner_b = Owner::open(&url_b).await.unwrap();
    let lib_a = Library::local(owner_a.clone(), "subscriptions");
    let lib_b = Library::local(owner_b.clone(), "subscriptions");
    lib_a.catalog().initialize().await.unwrap();

    let created = lib_a
        .catalog()
        .ensure_subscription(
            "create-merge".into(),
            draft(SubscriptionKind::Collection, "crdt-cas"),
        )
        .await
        .unwrap();
    let item_id = created.item_id.clone();

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let token = uuid::Uuid::now_v7().to_string();
    let stop = CancellationToken::new();
    let expected_space = lib_a.space();
    let authorize: weft_core::rpc::ItemSpaceAuthorizer = std::sync::Arc::new(move |_ctx, space| {
        if *space == expected_space {
            Ok(())
        } else {
            Err(weft_core::ConnectError::permission_denied(
                "unauthorized subscription sync space",
            ))
        }
    });
    let server = tokio::spawn(lan::serve_ssh_loopback(
        listener,
        owner_a.clone(),
        authorize,
        stop.clone(),
        lan::AccessConfig::new(&token).unwrap(),
    ));
    let mut pair = PairRequest {
        pairing_id: "cas-merge".into(),
        scope: Some(ItemSpaceKey {
            app_id: lib_a.space().app_id,
            workspace_id: "subscriptions".into(),
            ..Default::default()
        })
        .into(),
        base_url: endpoint,
        bearer_token: token,
        ssh_loopback: true,
        enabled: true,
        ..Default::default()
    };
    owner_b.item_pair(pair.clone()).await.unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        let mut tick = tokio::time::interval(std::time::Duration::from_millis(20));
        loop {
            tick.tick().await;
            let sa = lib_a.state().await.unwrap();
            let sb = lib_b.state().await.unwrap();
            if sa.pending == 0 && sb.pending == 0 && sa.applied_version == sb.applied_version {
                break;
            }
        }
    })
    .await
    .unwrap();
    pair.enabled = false;
    owner_b.item_pair(pair.clone()).await.unwrap();

    // Disconnected edits from counter=1 -> both write counter=2 with different fields.
    let mut cfg_a = created.subscription.config.clone();
    cfg_a.interval_secs = 900;
    let edited_a = lib_a
        .catalog()
        .update_subscription(
            "offline-a".into(),
            item_id.clone(),
            created.revision,
            cfg_a,
            false,
        )
        .await
        .unwrap();
    assert_eq!(subscription_revision_counter(edited_a.revision), 2);

    let mut cfg_b = created.subscription.config.clone();
    cfg_b.filters.title_include = Some("merged-field".into());
    let edited_b = lib_b
        .catalog()
        .update_subscription(
            "offline-b".into(),
            item_id.clone(),
            created.revision,
            cfg_b,
            false,
        )
        .await
        .unwrap();
    assert_eq!(subscription_revision_counter(edited_b.revision), 2);
    assert_ne!(edited_a.revision, edited_b.revision);

    // Reconnect and merge CRDT state.
    pair.enabled = true;
    owner_b.item_pair(pair).await.unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        let mut tick = tokio::time::interval(std::time::Duration::from_millis(20));
        loop {
            tick.tick().await;
            let sa = lib_a.state().await.unwrap();
            let sb = lib_b.state().await.unwrap();
            if sa.pending == 0 && sb.pending == 0 && sa.applied_version == sb.applied_version {
                break;
            }
        }
    })
    .await
    .unwrap();

    let merged_a = lib_a.catalog().subscription(item_id.clone()).await.unwrap();
    let merged_b = lib_b.catalog().subscription(item_id.clone()).await.unwrap();
    assert_eq!(merged_a, merged_b);
    assert_eq!(merged_a.subscription.config.interval_secs, 900);
    assert_eq!(
        merged_a
            .subscription
            .config
            .filters
            .title_include
            .as_deref(),
        Some("merged-field")
    );
    // Merged revision MUST differ from both pre-merge counter=2 revisions!
    assert_eq!(subscription_revision_counter(merged_a.revision), 2);
    assert_ne!(merged_a.revision, edited_a.revision);
    assert_ne!(merged_a.revision, edited_b.revision);

    // Pre-merge revisions MUST be rejected with Aborted, preventing silent overwrite!
    let mut overwrite = edited_a.subscription.config.clone();
    overwrite.interval_secs = 1234;
    for stale_rev in [edited_a.revision, edited_b.revision] {
        assert_eq!(
            lib_a
                .catalog()
                .update_subscription(
                    uuid::Uuid::now_v7().to_string(),
                    item_id.clone(),
                    stale_rev,
                    overwrite.clone(),
                    false
                )
                .await
                .unwrap_err()
                .code,
            ErrorCode::Aborted
        );
    }
    // Using the post-merge revision succeeds and bumps counter to 3.
    let mut next_cfg = merged_a.subscription.config.clone();
    next_cfg.interval_secs = 1234;
    let committed = lib_a
        .catalog()
        .update_subscription(
            "post-merge-edit".into(),
            item_id,
            merged_a.revision,
            next_cfg,
            false,
        )
        .await
        .unwrap();
    assert_eq!(subscription_revision_counter(committed.revision), 3);

    stop.cancel();
    server.await.unwrap().unwrap();
    drop((lib_a, lib_b));
    owner_b.close().await.unwrap();
    owner_a.close().await.unwrap();
}

#[tokio::test]
async fn legacy_v17_item_near_16kib_without_revision_property_remains_readable() {
    let (_dir, _url, owner, library) = database().await;
    let catalog = library.catalog();
    let mut packed = draft(SubscriptionKind::Collection, "legacy-16k");
    packed.config.filters.include_tags = vec!["t".repeat(247); 64];
    let created = catalog
        .ensure_subscription("create-legacy-16k".into(), packed)
        .await
        .unwrap();

    // Remove trove:subscription_revision (simulating pre-W2-S v17 item) and pad
    // stored properties right up to MAX_ITEM_PROPERTIES_BYTES (16 KiB).
    library
        .apply(
            "drop-rev-legacy".into(),
            None,
            vec![ItemMutation::SetProperty {
                item: ItemRef::Id(created.item_id.clone()),
                key: SUBSCRIPTION_REVISION_PROPERTY.into(),
                value: None,
            }],
        )
        .await
        .unwrap();
    let mut raw = library.get(created.item_id.clone()).await.unwrap();
    assert!(!raw.properties.contains_key(SUBSCRIPTION_REVISION_PROPERTY));
    raw.properties.insert("fixture:pad".into(), json!(""));
    let pad = MAX_ITEM_PROPERTIES_BYTES - serde_json::to_vec(&raw.properties).unwrap().len();
    library
        .apply(
            "pad-legacy-to-16k".into(),
            None,
            vec![ItemMutation::SetProperty {
                item: ItemRef::Id(created.item_id.clone()),
                key: "fixture:pad".into(),
                value: Some(json!("p".repeat(pad))),
            }],
        )
        .await
        .unwrap();
    let stored = library.get(created.item_id.clone()).await.unwrap();
    assert_eq!(
        serde_json::to_vec(&stored.properties).unwrap().len(),
        MAX_ITEM_PROPERTIES_BYTES
    );

    // Must decode cleanly against its actual stored property map without synthesizing
    // an extra trove:subscription_revision property that would exceed 16 KiB!
    let decoded = catalog.subscription(created.item_id).await.unwrap();
    assert_eq!(subscription_revision_counter(decoded.revision), 1);

    drop(library);
    owner.close().await.unwrap();
}
