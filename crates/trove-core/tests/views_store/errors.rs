use super::*;

#[tokio::test]
async fn view_properties_check_exact_16kib_including_unrelated_fields_and_enabled() {
    let temp = tempfile::tempdir().unwrap();
    let owner = Owner::open(&format!("sqlite:{}", temp.path().join("size.db").display()))
        .await
        .unwrap();
    let library = Library::new(Client::direct(owner.clone()), "size");
    initialize(&library).await;
    let store = library.view_store();
    let definition = definition("fixture:bounded");
    let matching = compile(&definition);
    let mut oversized = definition.clone();
    if let Operation::Members { name, .. } = &mut oversized.tree.operation {
        name.tokens = (0..15)
            .map(|_| NameToken::Literal {
                value: "\"".repeat(1024),
            })
            .chain(std::iter::once(NameToken::Title))
            .collect();
    }
    let before = library.state().await.unwrap();
    assert_eq!(
        store
            .create(
                "oversize".into(),
                None,
                mount_spec(oversized, matching.clone()),
                true
            )
            .await
            .unwrap_err()
            .code,
        ErrorCode::ResourceExhausted
    );
    assert_eq!(library.state().await.unwrap(), before);
    let item_id = store
        .create(
            "save".into(),
            None,
            mount_spec(definition.clone(), matching.clone()),
            true,
        )
        .await
        .unwrap()
        .created_items[CREATED_VIEW]
        .clone();
    let raw = library.get(item_id.clone()).await.unwrap();
    assert!(serde_json::to_vec(&raw.properties).unwrap().len() < MAX_ITEM_PROPERTIES_BYTES);
    let mut properties = raw.properties;
    let mut note = "界\"\\\n".to_string();
    properties.insert("fixture:note".into(), note.clone().into());
    let overhead = serde_json::to_vec(&properties).unwrap().len();
    note.push_str(&"x".repeat(MAX_ITEM_PROPERTIES_BYTES - overhead));
    properties.insert("fixture:note".into(), note.clone().into());
    assert_eq!(
        serde_json::to_vec(&properties).unwrap().len(),
        MAX_ITEM_PROPERTIES_BYTES
    );
    library
        .apply(
            "full-properties".into(),
            None,
            vec![ItemMutation::SetProperty {
                item: ItemRef::Id(item_id.clone()),
                key: "fixture:note".into(),
                value: Some(note.into()),
            }],
        )
        .await
        .unwrap();
    let full = library.get(item_id.clone()).await.unwrap();
    assert_eq!(full.properties, properties);
    assert!(store.get(item_id.clone()).await.unwrap().enabled);
    let before = library.state().await.unwrap();
    // `false` needs one more encoded byte than `true`; must fail without truncating unrelated data.
    assert_eq!(
        store
            .set_enabled("over-limit-toggle".into(), None, item_id.clone(), false)
            .await
            .unwrap_err()
            .code,
        ErrorCode::ResourceExhausted
    );
    let mut larger = definition.clone();
    larger.identity.id.push('x');
    assert_eq!(
        store
            .replace(
                "over-limit-replace".into(),
                None,
                ViewRecord {
                    item_id: item_id.clone(),
                    spec: mount_spec(larger, matching.clone()),
                    enabled: true,
                }
            )
            .await
            .unwrap_err()
            .code,
        ErrorCode::ResourceExhausted
    );
    assert_eq!(library.state().await.unwrap(), before);
    assert_eq!(library.get(item_id.clone()).await.unwrap(), full);
    assert_eq!(
        store.list(String::new(), 128).await.unwrap().entries.len(),
        1
    );
    library
        .apply(
            "free-note".into(),
            None,
            vec![ItemMutation::SetProperty {
                item: ItemRef::Id(item_id.clone()),
                key: "fixture:note".into(),
                value: None,
            }],
        )
        .await
        .unwrap();
    store
        .set_enabled("disable".into(), None, item_id.clone(), false)
        .await
        .unwrap();
    assert!(!store.get(item_id).await.unwrap().enabled);
    drop(library);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn invalid_matching_scope_and_predicate_fail_before_writes_and_when_reading() {
    let temp = tempfile::tempdir().unwrap();
    let owner = Owner::open(&format!(
        "sqlite:{}",
        temp.path().join("invalid-matching.db").display()
    ))
    .await
    .unwrap();
    let library = Library::new(Client::direct(owner.clone()), "invalid-matching");
    initialize(&library).await;
    let store = library.view_store();
    let definition = definition("fixture:matching");
    let matching = compile(&definition);
    let item_id = store
        .create(
            "save".into(),
            None,
            mount_spec(definition.clone(), matching.clone()),
            true,
        )
        .await
        .unwrap()
        .created_items[CREATED_VIEW]
        .clone();
    let original = store.get(item_id.clone()).await.unwrap();
    let raw = library.get(item_id.clone()).await.unwrap();

    for (index, (scope, predicate)) in [
        (
            ItemQueryScope::All,
            ItemPredicate::Ids {
                ids: vec!["not-a-uuid".into()],
            },
        ),
        (
            ItemQueryScope::Reachable {
                root: "not-a-uuid".into(),
                relation: "fixture:contains".into(),
                direction: ItemRelationDirection::Outgoing,
                depth: ItemQueryDepth::All,
                include_self: true,
            },
            ItemPredicate::default(),
        ),
    ]
    .into_iter()
    .enumerate()
    {
        let invalid = QueryRegistry::new(vec![QuerySpec {
            identity: definition.query.clone(),
            scope,
            predicate: predicate.into(),
            result_unit: ResultUnit::Work,
        }])
        .unwrap()
        .compile(&definition.query)
        .unwrap();
        let before = library.state().await.unwrap();
        assert_eq!(
            store
                .create(
                    format!("invalid-create-{index}"),
                    None,
                    mount_spec(definition.clone(), invalid.clone()),
                    true,
                )
                .await
                .unwrap_err()
                .code,
            ErrorCode::InvalidArgument
        );
        assert_eq!(library.state().await.unwrap(), before);
        assert_eq!(
            store
                .replace(
                    format!("invalid-replace-{index}"),
                    Some(before.applied_version.clone()),
                    ViewRecord {
                        item_id: item_id.clone(),
                        spec: mount_spec(definition.clone(), invalid.clone()),
                        enabled: false,
                    },
                )
                .await
                .unwrap_err()
                .code,
            ErrorCode::InvalidArgument
        );
        assert_eq!(library.state().await.unwrap(), before);
        assert_eq!(library.get(item_id.clone()).await.unwrap(), raw);
        assert_eq!(
            store.list(String::new(), 128).await.unwrap().entries,
            vec![original.clone()]
        );

        let mut payload = raw.properties[VIEW_DEFINITION_PROPERTY].clone();
        payload["mount"]["program"]["matching"] = serde_json::to_value(&invalid).unwrap();
        library
            .apply(
                format!("invalid-payload-{index}"),
                None,
                vec![ItemMutation::EditProperties {
                    item: ItemRef::Id(item_id.clone()),
                    mutations: vec![ItemPropertyMutation::MapSet {
                        path: Vec::new(),
                        key: VIEW_DEFINITION_PROPERTY.into(),
                        value: ItemPropertyValue::Atomic(payload.clone()),
                    }],
                }],
            )
            .await
            .unwrap();
        let before_read = library.state().await.unwrap();
        assert_eq!(
            store.get(item_id.clone()).await.unwrap_err().code,
            ErrorCode::InvalidArgument
        );
        assert_eq!(
            store.list(String::new(), 128).await.unwrap_err().code,
            ErrorCode::InvalidArgument
        );
        assert_eq!(library.state().await.unwrap(), before_read);
        assert_eq!(
            library.get(item_id.clone()).await.unwrap().properties[VIEW_DEFINITION_PROPERTY],
            payload
        );
        store
            .replace(format!("repair-{index}"), None, original.clone())
            .await
            .unwrap();
        assert_eq!(library.get(item_id.clone()).await.unwrap(), raw);
    }
    drop(library);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn invalid_plans_corrupt_payloads_and_reference_cycles_fail_explicitly() {
    let temp = tempfile::tempdir().unwrap();
    let owner = Owner::open(&format!(
        "sqlite:{}",
        temp.path().join("invalid.db").display()
    ))
    .await
    .unwrap();
    let library = Library::new(Client::direct(owner.clone()), "invalid");
    initialize(&library).await;
    let store = library.view_store();
    let definition = definition("fixture:valid");
    let matching = compile(&definition);
    let mut bad_definition = definition.clone();
    bad_definition.identity.version = 0;
    assert_eq!(
        store
            .create(
                "invalid-definition".into(),
                None,
                mount_spec(bad_definition, matching.clone()),
                true
            )
            .await
            .unwrap_err()
            .code,
        ErrorCode::InvalidArgument
    );
    let mut bad_matching = matching.clone();
    bad_matching.query.order = definition.order.clone();
    assert_eq!(
        store
            .create(
                "invalid-matching".into(),
                None,
                mount_spec(definition.clone(), bad_matching),
                true
            )
            .await
            .unwrap_err()
            .code,
        ErrorCode::InvalidArgument
    );
    for limit in [0, 129] {
        assert_eq!(
            store.list(String::new(), limit).await.unwrap_err().code,
            ErrorCode::InvalidArgument
        );
    }
    assert_eq!(
        store.list("x".repeat(4097), 1).await.unwrap_err().code,
        ErrorCode::InvalidArgument
    );

    let id = store
        .create(
            "save".into(),
            None,
            mount_spec(definition.clone(), matching.clone()),
            true,
        )
        .await
        .unwrap()
        .created_items[CREATED_VIEW]
        .clone();
    let second = store
        .create(
            "second".into(),
            None,
            mount_spec(definition.clone(), matching.clone()),
            false,
        )
        .await
        .unwrap()
        .created_items[CREATED_VIEW]
        .clone();

    // Reference validation: dangling UUID, non-mount target, self-cycle, 2-hop cycle.
    let works_view_id = store
        .create(
            "works-view".into(),
            None,
            presets::app_builtin_views()
                .into_iter()
                .find(|p| p.id == "recent_imports")
                .unwrap()
                .spec,
            true,
        )
        .await
        .unwrap()
        .created_items[CREATED_VIEW]
        .clone();
    let mut ref_spec = ViewSpec {
        version: VIEW_SPEC_VERSION,
        name: "Dir Ref".into(),
        source: ViewSource::Directory {
            view_id: Some("00000000-0000-7000-8000-000000000999".into()),
            subroot: Vec::new(),
        },
        query: AppViewQuery::default(),
        presentation: ViewPresentation {
            layout: ViewLayout::Column,
            fields: vec![ViewFieldDisplay::new("dir.name", FieldFormat::Text)],
            inspector: Vec::new(),
        },
        actions: Vec::new(),
        mount: None,
    };
    assert_eq!(
        store
            .create("dangling-ref".into(), None, ref_spec.clone(), true)
            .await
            .unwrap_err()
            .code,
        ErrorCode::NotFound
    );
    ref_spec.source = ViewSource::Directory {
        view_id: Some(works_view_id.clone()),
        subroot: Vec::new(),
    };
    assert_eq!(
        store
            .create("non-dir-ref".into(), None, ref_spec.clone(), true)
            .await
            .unwrap_err()
            .code,
        ErrorCode::InvalidArgument
    );
    // Valid chain: ref_a -> id, then attempting to replace id -> ref_a must fail as cycle!
    ref_spec.source = ViewSource::Directory {
        view_id: Some(id.clone()),
        subroot: Vec::new(),
    };
    let ref_a = store
        .create("ref-a".into(), None, ref_spec.clone(), true)
        .await
        .unwrap()
        .created_items[CREATED_VIEW]
        .clone();
    // Self-cycle on ref_a rejected:
    let mut self_cycle = ref_spec.clone();
    self_cycle.source = ViewSource::Directory {
        view_id: Some(ref_a.clone()),
        subroot: Vec::new(),
    };
    assert_eq!(
        store
            .replace(
                "self-cycle".into(),
                None,
                ViewRecord {
                    item_id: ref_a.clone(),
                    spec: self_cycle,
                    enabled: true,
                }
            )
            .await
            .unwrap_err()
            .code,
        ErrorCode::InvalidArgument
    );
    // 2-hop cycle (id -> ref_a -> id) rejected:
    let mut two_hop = ref_spec;
    two_hop.source = ViewSource::Directory {
        view_id: Some(ref_a.clone()),
        subroot: Vec::new(),
    };
    assert_eq!(
        store
            .replace(
                "two-hop-cycle".into(),
                None,
                ViewRecord {
                    item_id: id.clone(),
                    spec: two_hop,
                    enabled: true,
                }
            )
            .await
            .unwrap_err()
            .code,
        ErrorCode::InvalidArgument
    );
    store.remove("rm-ref-a".into(), None, ref_a).await.unwrap();
    store
        .remove("rm-works".into(), None, works_view_id)
        .await
        .unwrap();

    // Corrupt payload injection + repair + remove malformed without decoding.
    let raw = library.get(id.clone()).await.unwrap();
    let payload = raw.properties[VIEW_DEFINITION_PROPERTY].clone();
    let mut unknown = payload.clone();
    unknown["mount"]["program"]["matching"]["unknown_field"] = true.into();
    let mut bad_unit = payload.clone();
    bad_unit["mount"]["program"]["matching"]["result_unit"] = "artifact".into();
    let mut old_head = payload.clone();
    old_head["generation"] = serde_json::json!({ "epoch": "old", "change_head": 1 });
    for (index, invalid) in [unknown, bad_unit, old_head].into_iter().enumerate() {
        library
            .apply(
                format!("corrupt-{index}"),
                None,
                vec![ItemMutation::EditProperties {
                    item: ItemRef::Id(id.clone()),
                    mutations: vec![ItemPropertyMutation::MapSet {
                        path: Vec::new(),
                        key: VIEW_DEFINITION_PROPERTY.into(),
                        value: ItemPropertyValue::Atomic(invalid),
                    }],
                }],
            )
            .await
            .unwrap();
        assert_eq!(
            store.get(id.clone()).await.unwrap_err().code,
            ErrorCode::InvalidArgument
        );
        assert!(store.open_mount(id.clone()).await.is_err());
        assert!(store.list(String::new(), 128).await.is_err());
        assert!(
            store
                .set_enabled(format!("enable-corrupt-{index}"), None, id.clone(), true)
                .await
                .is_err()
        );
        assert!(!store.get(second.clone()).await.unwrap().enabled);
    }
    store
        .replace(
            "repair".into(),
            None,
            ViewRecord {
                item_id: id.clone(),
                spec: mount_spec(definition, matching),
                enabled: false,
            },
        )
        .await
        .unwrap();
    assert_eq!(
        library.get(id.clone()).await.unwrap().properties[VIEW_DEFINITION_PROPERTY],
        payload
    );
    library
        .apply(
            "missing-enabled".into(),
            None,
            vec![ItemMutation::SetProperty {
                item: ItemRef::Id(id.clone()),
                key: VIEW_ENABLED_PROPERTY.into(),
                value: None,
            }],
        )
        .await
        .unwrap();
    assert!(store.get(id.clone()).await.is_err());
    store
        .remove("remove-malformed".into(), None, id.clone())
        .await
        .unwrap();
    assert_eq!(store.get(id).await.unwrap_err().code, ErrorCode::NotFound);

    let wrong = library
        .apply(
            "wrong-records".into(),
            None,
            vec![
                item("ordinary", "ordinary", ItemProperties::new(), Vec::new()),
                ItemMutation::Create {
                    temp_id: "text".into(),
                    kind: ItemContentKind::Text,
                    types: vec![VIEW_TYPE.into()],
                    title: "not Metadata".into(),
                    properties: ItemProperties::new(),
                    file: None,
                },
            ],
        )
        .await
        .unwrap();
    let ordinary = wrong.created_items["ordinary"].clone();
    assert_eq!(
        store.get(ordinary.clone()).await.unwrap_err().code,
        ErrorCode::NotFound
    );
    assert!(
        store
            .remove("wrong-remove".into(), None, ordinary.clone())
            .await
            .is_err()
    );
    assert!(library.get(ordinary).await.unwrap().summary.alive);
    assert_eq!(
        store
            .get(wrong.created_items["text"].clone())
            .await
            .unwrap_err()
            .code,
        ErrorCode::InvalidArgument
    );
    drop(library);
    owner.close().await.unwrap();
}

#[test]
fn registry_rejects_live_field_sort_group_invalid_scopes_and_unregistered_actions() {
    let sub_spec = presets::app_builtin_views()
        .into_iter()
        .find(|p| p.id == "subscriptions")
        .unwrap()
        .spec;
    sub_spec.validate().unwrap();

    // Live fields (`run.progress`, `run.rate`, `run.eta`) must be rejected in BOTH orders and groups!
    for live_field in ["run.progress", "run.rate", "run.eta"] {
        let mut bad_sort = sub_spec.clone();
        bad_sort.query.orders.push(ScopedOrder::field(
            ["subscription.provider"],
            live_field,
            OrderDirection::Desc,
        ));
        let err = bad_sort.validate().unwrap_err();
        assert_eq!(err.code, ErrorCode::InvalidArgument);
        let msg = err.message.unwrap_or_default();
        assert!(
            msg.contains("query.orders") && msg.contains(live_field),
            "expected exact location in error message, got: {msg}"
        );

        let mut bad_group = sub_spec.clone();
        bad_group.query.groups.push(live_field.into());
        let err = bad_group.validate().unwrap_err();
        assert_eq!(err.code, ErrorCode::InvalidArgument);
        let msg = err.message.unwrap_or_default();
        assert!(
            msg.contains("query.groups") && msg.contains(live_field),
            "expected exact location in error message, got: {msg}"
        );
    }

    // Unregistered action rejected with exact location.
    let mut bad_action = sub_spec.clone();
    bad_action
        .actions
        .push(ViewActionSpec::new("evil.shellExec", ActionScope::Row));
    let err = bad_action.validate().unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidArgument);
    assert!(err.message.unwrap_or_default().contains("actions[3]"));

    // Action on incompatible source rejected (e.g. `work.rate` on Subscriptions).
    let mut wrong_source_action = sub_spec.clone();
    wrong_source_action
        .actions
        .push(ViewActionSpec::new("work.rate", ActionScope::Row));
    assert_eq!(
        wrong_source_action.validate().unwrap_err().code,
        ErrorCode::InvalidArgument
    );

    // Non-prefix scope rejected with exact location.
    let mut bad_scope = sub_spec;
    bad_scope.query.orders.push(ScopedOrder::field(
        ["nonexistent.group"],
        "subscription.name",
        OrderDirection::Asc,
    ));
    let err = bad_scope.validate().unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidArgument);
    assert!(err.message.unwrap_or_default().contains(".scope"));
}
