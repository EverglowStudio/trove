use super::*;

#[tokio::test]
async fn saved_properties_check_exact_16kib_including_unrelated_fields_and_enabled() {
    let temp = tempfile::tempdir().unwrap();
    let owner = Owner::open(&format!("sqlite:{}", temp.path().join("size.db").display()))
        .await
        .unwrap();
    let library = Library::new(Client::direct(owner.clone()), "size");
    initialize(&library).await;
    let saved = library.saved_views();
    let definition = definition("fixture:bounded");
    let matching = compile(&definition);
    let mut oversized = definition.clone();
    if let Operation::Members { name, .. } = &mut oversized.tree.operation {
        // Keep the directory template valid while exceeding the serialized
        // property budget. Quoting expands JSON without exceeding token limits.
        name.tokens = (0..15)
            .map(|_| NameToken::Literal {
                value: "\"".repeat(1024),
            })
            .chain(std::iter::once(NameToken::Title))
            .collect();
    }
    let before = library.state().await.unwrap();
    assert_eq!(
        saved
            .create("oversize".into(), None, oversized, matching.clone(), true)
            .await
            .unwrap_err()
            .code,
        ErrorCode::ResourceExhausted
    );
    assert_eq!(library.state().await.unwrap(), before);
    let item_id = saved
        .create(
            "save".into(),
            None,
            definition.clone(),
            matching.clone(),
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
    assert!(saved.get(item_id.clone()).await.unwrap().enabled);
    let before = library.state().await.unwrap();
    // false needs one more encoded byte than true; no unrelated data may be
    // truncated to accommodate the flag, and the failed write has no receipt.
    assert_eq!(
        saved
            .set_enabled("over-limit-toggle".into(), None, item_id.clone(), false)
            .await
            .unwrap_err()
            .code,
        ErrorCode::ResourceExhausted
    );
    let mut larger = definition.clone();
    larger.identity.id.push('x');
    assert_eq!(
        saved
            .replace(
                "over-limit-replace".into(),
                None,
                SavedView {
                    item_id: item_id.clone(),
                    definition: larger,
                    matching: matching.clone(),
                    enabled: true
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
        saved.list(String::new(), 128).await.unwrap().entries.len(),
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
    saved
        .set_enabled("disable".into(), None, item_id.clone(), false)
        .await
        .unwrap();
    assert!(!saved.get(item_id).await.unwrap().enabled);
    drop(saved);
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
    let saved = library.saved_views();
    let definition = definition("fixture:matching");
    let matching = compile(&definition);
    let item_id = saved
        .create(
            "save".into(),
            None,
            definition.clone(),
            matching.clone(),
            true,
        )
        .await
        .unwrap()
        .created_items[CREATED_VIEW]
        .clone();
    let original = saved.get(item_id.clone()).await.unwrap();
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
        // The public registry still compiles the same matching syntax. Saving
        // and decoding apply the shared static checks to the compiled program.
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
            saved
                .create(
                    format!("invalid-create-{index}"),
                    None,
                    definition.clone(),
                    invalid.clone(),
                    true,
                )
                .await
                .unwrap_err()
                .code,
            ErrorCode::InvalidArgument
        );
        assert_eq!(library.state().await.unwrap(), before);
        assert_eq!(
            saved
                .replace(
                    format!("invalid-replace-{index}"),
                    Some(before.applied_version.clone()),
                    SavedView {
                        item_id: item_id.clone(),
                        definition: definition.clone(),
                        matching: invalid.clone(),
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
            saved.list(String::new(), 128).await.unwrap().entries,
            vec![original.clone()]
        );

        // Use the ordinary Item API to model an invalid synced/stored payload;
        // the Object property schema does not validate nested query semantics.
        let mut program = raw.properties[PROGRAM_PROPERTY].clone();
        program["matching"] = serde_json::to_value(&invalid).unwrap();
        library
            .apply(
                format!("invalid-payload-{index}"),
                None,
                vec![ItemMutation::EditProperties {
                    item: ItemRef::Id(item_id.clone()),
                    mutations: vec![ItemPropertyMutation::MapSet {
                        path: Vec::new(),
                        key: PROGRAM_PROPERTY.into(),
                        value: ItemPropertyValue::Atomic(program.clone()),
                    }],
                }],
            )
            .await
            .unwrap();
        let before_read = library.state().await.unwrap();
        assert_eq!(
            saved.get(item_id.clone()).await.unwrap_err().code,
            ErrorCode::InvalidArgument
        );
        assert_eq!(
            saved.list(String::new(), 128).await.unwrap_err().code,
            ErrorCode::InvalidArgument
        );
        assert_eq!(library.state().await.unwrap(), before_read);
        assert_eq!(
            library.get(item_id.clone()).await.unwrap().properties[PROGRAM_PROPERTY],
            program
        );
        saved
            .replace(format!("repair-{index}"), None, original.clone())
            .await
            .unwrap();
        assert_eq!(library.get(item_id.clone()).await.unwrap(), raw);
    }
    drop(saved);
    drop(library);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn static_matching_validation_preserves_exact_program_without_index_admission() {
    let temp = tempfile::tempdir().unwrap();
    let owner = Owner::open(&format!(
        "sqlite:{}",
        temp.path().join("exact-matching.db").display()
    ))
    .await
    .unwrap();
    let library = Library::new(Client::direct(owner.clone()), "exact-matching");
    initialize(&library).await;
    let definition = definition("fixture:exact-matching");
    let matching = QueryRegistry::new(vec![QuerySpec {
        identity: definition.query.clone(),
        scope: ItemQueryScope::All,
        predicate: ItemPredicate::And {
            predicates: vec![
                ItemPredicate::Ids {
                    ids: vec![
                        "00000000-0000-0000-0000-000000000002".into(),
                        "00000000-0000-0000-0000-000000000001".into(),
                        "00000000-0000-0000-0000-000000000002".into(),
                    ],
                },
                ItemFilter {
                    types: Vec::new(),
                    properties: vec![ItemPropertyFilter {
                        path: vec!["fixture:unindexed".into()],
                        operator: ItemPropertyOperator::Eq,
                        value: ItemScalar::Unsigned(7),
                    }],
                }
                .into(),
            ],
        }
        .into(),
        result_unit: ResultUnit::Work,
    }])
    .unwrap()
    .compile(&definition.query)
    .unwrap();
    assert_ne!(matching.query, matching.query.normalized().unwrap());
    let expected_hash = blake3::hash(&serde_json::to_vec(&(&definition, &matching)).unwrap())
        .to_hex()
        .to_string();
    let saved = library.saved_views();
    let item_id = saved
        .create(
            "exact".into(),
            None,
            definition.clone(),
            matching.clone(),
            true,
        )
        .await
        .unwrap()
        .created_items[CREATED_VIEW]
        .clone();
    assert_eq!(saved.get(item_id.clone()).await.unwrap().matching, matching);
    assert_eq!(
        library.get(item_id.clone()).await.unwrap().properties[PROGRAM_PROPERTY],
        serde_json::json!({ "definition": definition, "matching": matching })
    );
    assert_eq!(
        saved.open(item_id).await.unwrap().generation.plan,
        expected_hash
    );
    drop(saved);
    drop(library);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn invalid_plans_and_corrupt_payloads_fail_explicitly_without_partial_catalog_pages() {
    let temp = tempfile::tempdir().unwrap();
    let owner = Owner::open(&format!(
        "sqlite:{}",
        temp.path().join("invalid.db").display()
    ))
    .await
    .unwrap();
    let library = Library::new(Client::direct(owner.clone()), "invalid");
    initialize(&library).await;
    let saved = library.saved_views();
    let definition = definition("fixture:valid");
    let matching = compile(&definition);
    let mut bad_definition = definition.clone();
    bad_definition.identity.version = 0;
    assert_eq!(
        saved
            .create(
                "invalid-definition".into(),
                None,
                bad_definition,
                matching.clone(),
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
        saved
            .create(
                "invalid-matching".into(),
                None,
                definition.clone(),
                bad_matching,
                true
            )
            .await
            .unwrap_err()
            .code,
        ErrorCode::InvalidArgument
    );
    let mut bad_matching = matching.clone();
    bad_matching.references = vec![QueryRef {
        id: "not-this-query".into(),
        version: 1,
    }];
    assert!(
        saved
            .create(
                "invalid-reference".into(),
                None,
                definition.clone(),
                bad_matching,
                true
            )
            .await
            .is_err()
    );
    assert!(
        saved
            .list(String::new(), 128)
            .await
            .unwrap()
            .entries
            .is_empty()
    );
    for limit in [0, 129] {
        assert_eq!(
            saved.list(String::new(), limit).await.unwrap_err().code,
            ErrorCode::InvalidArgument
        );
    }
    assert_eq!(
        saved.list("x".repeat(4097), 1).await.unwrap_err().code,
        ErrorCode::InvalidArgument
    );
    let id = saved
        .create(
            "save".into(),
            None,
            definition.clone(),
            matching.clone(),
            true,
        )
        .await
        .unwrap()
        .created_items[CREATED_VIEW]
        .clone();
    let second = saved
        .create(
            "second".into(),
            None,
            definition.clone(),
            matching.clone(),
            false,
        )
        .await
        .unwrap()
        .created_items[CREATED_VIEW]
        .clone();
    let raw = library.get(id.clone()).await.unwrap();
    let program = raw.properties[PROGRAM_PROPERTY].clone();
    let mut unknown = program.clone();
    unknown["matching"]["unknown_field"] = true.into();
    let mut bad_unit = program.clone();
    bad_unit["matching"]["result_unit"] = "artifact".into();
    let mut old_head = program.clone();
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
                        key: PROGRAM_PROPERTY.into(),
                        value: ItemPropertyValue::Atomic(invalid),
                    }],
                }],
            )
            .await
            .unwrap();
        assert_eq!(
            saved.get(id.clone()).await.unwrap_err().code,
            ErrorCode::InvalidArgument
        );
        assert!(saved.open(id.clone()).await.is_err());
        assert!(saved.list(String::new(), 128).await.is_err());
        assert!(
            saved
                .set_enabled(format!("enable-corrupt-{index}"), None, id.clone(), true)
                .await
                .is_err()
        );
        assert!(!saved.get(second.clone()).await.unwrap().enabled);
    }
    saved
        .replace(
            "repair".into(),
            None,
            SavedView {
                item_id: id.clone(),
                definition: definition.clone(),
                matching: matching.clone(),
                enabled: false,
            },
        )
        .await
        .unwrap();
    assert_eq!(
        library.get(id.clone()).await.unwrap().properties[PROGRAM_PROPERTY],
        program
    );
    assert_eq!(
        saved.list(String::new(), 128).await.unwrap().entries.len(),
        2
    );
    library
        .apply(
            "missing-enabled".into(),
            None,
            vec![ItemMutation::SetProperty {
                item: ItemRef::Id(id.clone()),
                key: ENABLED_PROPERTY.into(),
                value: None,
            }],
        )
        .await
        .unwrap();
    assert!(saved.get(id.clone()).await.is_err());
    saved
        .remove("remove-malformed".into(), None, id.clone())
        .await
        .unwrap();
    assert_eq!(saved.get(id).await.unwrap_err().code, ErrorCode::NotFound);
    assert_eq!(
        saved.list(String::new(), 128).await.unwrap().entries.len(),
        1
    );

    let wrong = library
        .apply(
            "wrong-records".into(),
            None,
            vec![
                item("ordinary", "ordinary", ItemProperties::new(), Vec::new()),
                ItemMutation::Create {
                    temp_id: "text".into(),
                    kind: ItemContentKind::Text,
                    types: vec![SAVED_VIEW_TYPE.into()],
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
        saved.get(ordinary.clone()).await.unwrap_err().code,
        ErrorCode::NotFound
    );
    assert!(
        saved
            .remove("wrong-remove".into(), None, ordinary.clone())
            .await
            .is_err()
    );
    assert!(library.get(ordinary).await.unwrap().summary.alive);
    assert_eq!(
        saved
            .get(wrong.created_items["text"].clone())
            .await
            .unwrap_err()
            .code,
        ErrorCode::InvalidArgument
    );
    assert!(saved.list(String::new(), 128).await.is_err());
    drop(saved);
    drop(library);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn existing_general_view_definition_can_be_saved_without_changing_builtins() {
    let temp = tempfile::tempdir().unwrap();
    let owner = Owner::open(&format!(
        "sqlite:{}",
        temp.path().join("builtins.db").display()
    ))
    .await
    .unwrap();
    let library = Library::new(Client::direct(owner.clone()), "builtins");
    initialize(&library).await;
    let builtins = presets::builtins();
    for (index, definition) in builtins.iter().enumerate() {
        let matching = compile(definition);
        let made = library
            .saved_views()
            .create(
                format!("save-{index}"),
                None,
                definition.clone(),
                matching.clone(),
                true,
            )
            .await
            .unwrap();
        let read = library
            .saved_views()
            .get(made.created_items[CREATED_VIEW].clone())
            .await
            .unwrap();
        assert_eq!(read.definition, *definition);
        assert_eq!(read.matching, matching);
    }
    assert_eq!(library.views().unwrap().definitions(), builtins.as_slice());
    assert_eq!(
        catalog::schema()
            .mutations()
            .unwrap()
            .iter()
            .filter(|mutation| matches!(mutation, ItemMutation::Create { .. }))
            .count(),
        52
    );
    drop(library);
    owner.close().await.unwrap();
}

// Exercise the existing public syntax with the supplied step in each terminal
// position: a direct Representation binding, then Occurrence path and file.
fn terminal_programs(step: &DateRelationStep) -> Vec<(ViewDefinition, CompiledQuery)> {
    let anchor = ItemQuery {
        scope: ItemQueryScope::All,
        predicate: ItemPredicate::Ids {
            ids: vec!["00000000-0000-0000-0000-000000000001".into()],
        },
        order: Vec::new(),
    };
    let artifacts = QueryRef {
        id: "fixture:artifacts".into(),
        version: 1,
    };
    let mut representation = definition("fixture:representation");
    representation.query = QueryRef {
        id: "fixture:representation".into(),
        version: 1,
    };
    representation.tree = Node {
        id: "bindings".into(),
        operation: Operation::Representations {
            policy: BindingPolicy {
                relation: step.relation.clone(),
                roles: vec![MediaRole::Primary],
                order: presets::representations().order,
            },
            name: NameTemplate {
                tokens: vec![NameToken::WorkLeaf],
                separator: " ".into(),
            },
        },
    };
    let registry = QueryRegistry::new(vec![
        QuerySpec {
            identity: artifacts.clone(),
            scope: anchor.scope.clone(),
            predicate: anchor.predicate.clone().into(),
            result_unit: ResultUnit::Artifact,
        },
        QuerySpec {
            identity: representation.query.clone(),
            scope: ItemQueryScope::All,
            predicate: Match::Representation {
                artifacts,
                binding: step.clone(),
            },
            result_unit: ResultUnit::Representation,
        },
    ])
    .unwrap();
    let matching = registry.compile(&representation.query).unwrap();
    let mut programs = vec![(representation, matching)];
    let plain = |relation| {
        presets::step(
            relation,
            ItemRelationDirection::Outgoing,
            ItemEdgePredicate::default(),
        )
    };
    for (id, path, file) in [
        (
            "fixture:occurrence-path",
            step.clone(),
            plain("file-store:path_blob"),
        ),
        (
            "fixture:occurrence-file",
            plain("file-store:source_path"),
            step.clone(),
        ),
    ] {
        let mut occurrence = definition(id);
        occurrence.query = QueryRef {
            id: id.into(),
            version: 1,
        };
        occurrence.dates.fields = vec![presets::field(
            TimeField::FirstImport,
            DateSourceSelector::AssertionOwner {
                owner: weft_core::items::AssertionOwner::AnchorItem,
            },
        )];
        occurrence.order = Vec::new();
        occurrence.tree = Node {
            id: "occurrences".into(),
            operation: Operation::Occurrences {
                name: NameTemplate {
                    tokens: vec![NameToken::SourceLabel, NameToken::OriginalName],
                    separator: " ".into(),
                },
            },
        };
        let matching = QueryRegistry::new(vec![QuerySpec {
            identity: occurrence.query.clone(),
            scope: ItemQueryScope::All,
            predicate: Match::Occurrence {
                sources: anchor.clone(),
                path,
                file,
            },
            result_unit: ResultUnit::Occurrence,
        }])
        .unwrap()
        .compile(&occurrence.query)
        .unwrap();
        programs.push((occurrence, matching));
    }
    programs
}

#[tokio::test]
async fn invalid_terminal_steps_fail_before_writes_and_when_reading() {
    let temp = tempfile::tempdir().unwrap();
    let owner = Owner::open(&format!(
        "sqlite:{}",
        temp.path().join("invalid-terminal.db").display()
    ))
    .await
    .unwrap();
    let library = Library::new(Client::direct(owner.clone()), "invalid-terminal");
    initialize(&library).await;
    let saved = library.saved_views();
    let definition = definition("fixture:valid-terminal-replacement");
    let matching = compile(&definition);
    let item_id = saved
        .create("save".into(), None, definition, matching, true)
        .await
        .unwrap()
        .created_items[CREATED_VIEW]
        .clone();
    let original = saved.get(item_id.clone()).await.unwrap();
    let raw = library.get(item_id.clone()).await.unwrap();
    let valid_step = presets::step(
        "fixture:terminal",
        ItemRelationDirection::Outgoing,
        ItemEdgePredicate::default(),
    );
    let mut cases = Vec::new();
    let mut step = valid_step.clone();
    step.target_predicate = ItemPredicate::Ids {
        ids: vec!["not-a-uuid".into()],
    };
    cases.push(("target-uuid", step));
    let mut step = valid_step.clone();
    step.relation = "fixture:invalid\0relation".into();
    cases.push(("relation", step));
    for (label, path, operator, value) in [
        (
            "empty-edge-path",
            Vec::new(),
            ItemPropertyOperator::Eq,
            ItemScalar::Integer(1),
        ),
        (
            "long-edge-path",
            vec!["key".into(); 33],
            ItemPropertyOperator::Eq,
            ItemScalar::Integer(1),
        ),
        (
            "edge-bool-order",
            vec!["fixture:flag".into()],
            ItemPropertyOperator::Gt,
            ItemScalar::Bool(true),
        ),
    ] {
        let mut step = valid_step.clone();
        step.edge_predicate = ItemFilter {
            types: Vec::new(),
            properties: vec![ItemPropertyFilter {
                path,
                operator,
                value,
            }],
        }
        .into();
        cases.push((label, step));
    }
    let mut step = valid_step;
    step.edge_predicate = ItemEdgePredicate::Not {
        predicate: Box::new(ItemEdgePredicate::PropertyState {
            property: "fixture:invalid\0property".into(),
            state: ItemPropertyState::Present,
        }),
    };
    cases.push(("nested-edge-property", step));

    for (label, step) in cases {
        for (definition, matching) in terminal_programs(&step) {
            // Registry compilation and the anchor's static validation succeed;
            // the invalid input is confined to the selected terminal step.
            matching.query.normalized().unwrap();
            let command = format!("{label}-{}", definition.identity.id);
            let before = library.state().await.unwrap();
            assert_eq!(
                saved
                    .create(
                        format!("create-{command}"),
                        None,
                        definition.clone(),
                        matching.clone(),
                        true,
                    )
                    .await
                    .unwrap_err()
                    .code,
                ErrorCode::InvalidArgument,
                "{command}"
            );
            assert_eq!(library.state().await.unwrap(), before, "{command}");
            assert_eq!(
                saved
                    .replace(
                        format!("replace-{command}"),
                        Some(before.applied_version.clone()),
                        SavedView {
                            item_id: item_id.clone(),
                            definition: definition.clone(),
                            matching: matching.clone(),
                            enabled: false,
                        },
                    )
                    .await
                    .unwrap_err()
                    .code,
                ErrorCode::InvalidArgument,
                "{command}"
            );
            assert_eq!(library.state().await.unwrap(), before, "{command}");
            assert_eq!(library.get(item_id.clone()).await.unwrap(), raw);
            assert_eq!(
                saved.list(String::new(), 128).await.unwrap().entries,
                vec![original.clone()]
            );

            // Inject the exact program via ordinary Item mutations to cover
            // stored/synced data that bypasses the typed saved-view writer.
            let program = serde_json::json!({ "definition": definition, "matching": matching });
            library
                .apply(
                    format!("payload-{command}"),
                    None,
                    vec![ItemMutation::EditProperties {
                        item: ItemRef::Id(item_id.clone()),
                        mutations: vec![ItemPropertyMutation::MapSet {
                            path: Vec::new(),
                            key: PROGRAM_PROPERTY.into(),
                            value: ItemPropertyValue::Atomic(program.clone()),
                        }],
                    }],
                )
                .await
                .unwrap();
            let before_read = library.state().await.unwrap();
            let stored = library.get(item_id.clone()).await.unwrap();
            assert_eq!(stored.properties[PROGRAM_PROPERTY], program);
            assert_eq!(
                saved.get(item_id.clone()).await.unwrap_err().code,
                ErrorCode::InvalidArgument,
                "{command}"
            );
            assert_eq!(
                saved.list(String::new(), 128).await.unwrap_err().code,
                ErrorCode::InvalidArgument,
                "{command}"
            );
            assert_eq!(library.state().await.unwrap(), before_read, "{command}");
            assert_eq!(library.get(item_id.clone()).await.unwrap(), stored);
            saved
                .replace(format!("repair-{command}"), None, original.clone())
                .await
                .unwrap();
            assert_eq!(library.get(item_id.clone()).await.unwrap(), raw);
        }
    }
    drop(saved);
    drop(library);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn static_terminal_validation_preserves_exact_program_without_index_admission() {
    let temp = tempfile::tempdir().unwrap();
    let owner = Owner::open(&format!(
        "sqlite:{}",
        temp.path().join("exact-terminal.db").display()
    ))
    .await
    .unwrap();
    let library = Library::new(Client::direct(owner.clone()), "exact-terminal");
    initialize(&library).await;
    let saved = library.saved_views();
    let mut step = presets::step(
        "fixture:unregistered-terminal",
        ItemRelationDirection::Outgoing,
        ItemFilter {
            types: Vec::new(),
            properties: vec![ItemPropertyFilter {
                path: vec!["fixture:unindexed-edge".into()],
                operator: ItemPropertyOperator::Eq,
                value: ItemScalar::Unsigned(7),
            }],
        }
        .into(),
    );
    step.target_predicate = ItemPredicate::Ids {
        ids: vec![
            "00000000-0000-0000-0000-000000000002".into(),
            "00000000-0000-0000-0000-000000000001".into(),
            "00000000-0000-0000-0000-000000000002".into(),
        ],
    };
    let query = ItemQuery {
        scope: ItemQueryScope::All,
        predicate: ItemPredicate::Exists {
            relation: step.relation.clone(),
            direction: step.direction,
            edge_predicate: step.edge_predicate.clone(),
            target_predicate: Box::new(step.target_predicate.clone()),
        },
        order: Vec::new(),
    };
    assert_ne!(query, query.normalized().unwrap());
    for (index, (definition, matching)) in terminal_programs(&step).into_iter().enumerate() {
        let expected_hash = blake3::hash(&serde_json::to_vec(&(&definition, &matching)).unwrap())
            .to_hex()
            .to_string();
        let item_id = saved
            .create(
                format!("exact-{index}"),
                None,
                definition.clone(),
                matching.clone(),
                true,
            )
            .await
            .unwrap()
            .created_items[CREATED_VIEW]
            .clone();
        let exact = SavedView {
            item_id: item_id.clone(),
            definition: definition.clone(),
            matching: matching.clone(),
            enabled: true,
        };
        assert_eq!(saved.get(item_id.clone()).await.unwrap(), exact);
        assert!(
            saved
                .list(String::new(), 128)
                .await
                .unwrap()
                .entries
                .contains(&exact)
        );
        assert_eq!(
            library.get(item_id.clone()).await.unwrap().properties[PROGRAM_PROPERTY],
            serde_json::json!({ "definition": definition, "matching": matching })
        );
        let plan = saved.open(item_id).await.unwrap();
        assert_eq!(plan.definition, exact.definition);
        assert_eq!(plan.matching, exact.matching);
        assert_eq!(plan.generation.plan, expected_hash);
    }
    drop(saved);
    drop(library);
    owner.close().await.unwrap();
}
