use super::*;
use weft_core::items::AssertionOwner;

pub(super) fn step(relation: &str) -> DateRelationStep {
    presets::step(
        relation,
        ItemRelationDirection::Outgoing,
        ItemEdgePredicate::default(),
    )
}

pub(super) async fn relations(library: &Library, names: &[&str]) {
    let mutations = names
        .iter()
        .enumerate()
        .map(|(i, name)| {
            item(
                name,
                [(
                    SCHEMA_DEFINITION_PROPERTY.into(),
                    serde_json::to_value(ItemRelationDefinition {
                        name: (*name).into(),
                        source_types: Vec::new(),
                        target_types: Vec::new(),
                        cardinality: ItemSchemaCardinality::Many,
                    })
                    .unwrap(),
                )]
                .into(),
                vec![RELATION_SCHEMA_TYPE.into()],
                &format!("r-{i}"),
            )
        })
        .collect();
    library
        .apply("source-relations".into(), None, mutations)
        .await
        .unwrap();
}

pub(super) fn file() -> ItemMutation {
    ItemMutation::Create {
        temp_id: "file".into(),
        kind: ItemContentKind::File,
        types: Vec::new(),
        title: "one canonical byte object".into(),
        properties: ItemProperties::new(),
        file: Some(ItemFile {
            hash: "c1".repeat(32),
            size: 1,
            media_type: "image/jpeg".into(),
        }),
    }
}

fn times(key: &str, field: TimeField, value: &str) -> Vec<TimeFact> {
    vec![normalize_time(
        field,
        Some(TimeInput::Text(value.into())),
        FactOrigin {
            source_key: key.into(),
            field: "saved_event".into(),
        },
        None,
    )]
}

fn tree(unit: ResultUnit, owner: AssertionOwner, leaf: impl Fn(&str) -> Node) -> Node {
    Node {
        id: "adaptive".into(),
        operation: Operation::Adaptive {
            threshold: 1,
            count_unit: unit,
            flat: Box::new(leaf("flat")),
            split: Box::new(Node {
                id: "provider".into(),
                operation: Operation::Group {
                    key: Grouping::Property {
                        source: DateSourceSelector::AssertionOwner { owner },
                        path: vec![SOURCE_PROVIDER.into()],
                    },
                    direction: ItemSortDirection::Asc,
                    next: Box::new(Node {
                        id: "day".into(),
                        operation: Operation::Group {
                            key: Grouping::Calendar {
                                granularity: DateGranularity::Day,
                            },
                            direction: ItemSortDirection::Asc,
                            next: Box::new(leaf("split")),
                        },
                    }),
                },
            }),
        },
    }
}

fn definition(query: QueryRef, field: DateField, tree: Node) -> ViewDefinition {
    ViewDefinition {
        identity: ViewRef {
            id: "pairs".into(),
            version: 1,
        },
        query,
        unit: DateUnitSelector::Identity,
        dates: DatePolicy {
            fields: vec![field.clone()],
            reduce: DateSourceReduce::Earliest,
            group_tz: DateTimeZone::Named {
                name: "Asia/Shanghai".into(),
            },
        },
        minimum_date: Some(MinimumDate {
            field,
            day: DateGroupKey::Day {
                year: 2026,
                month: 6,
                day: 1,
            },
            reduce: DateSourceReduce::Earliest,
        }),
        order: Vec::new(),
        providers: Vec::new(),
        tree,
    }
}

async fn pair_pages(views: &Views<'_, Library>, plan: &ViewPlan) -> Vec<ViewEntry> {
    // One anchor with two bindings must exceed T=1. An Item-based count would
    // return a File here, whereas the final pair count selects the split tree.
    let root = page(views, plan, plan.root.clone(), String::new(), 128).await;
    assert_eq!(root.entries.len(), 1);
    let provider = &root.entries[0];
    assert_eq!(provider.name, "alpha");
    assert_eq!(
        boxed_fixture(|| views.lookup(ViewLookupRequest {
            view: plan.definition.identity.clone(),
            directory: plan.root.clone(),
            generation: plan.generation.clone(),
            name: provider.name.clone()
        }))
        .await
        .unwrap()
        .entry,
        Some(provider.clone())
    );
    let days = page(views, plan, directory(provider), String::new(), 128).await;
    assert_eq!(days.entries.len(), 1);
    assert_eq!(days.entries[0].name, "2026-06-01");
    let key = directory(&days.entries[0]);
    let first = page(views, plan, key.clone(), String::new(), 1).await;
    assert_eq!(first.entries.len(), 1);
    assert!(first.has_more);
    let second = page(views, plan, key.clone(), first.through.clone(), 1).await;
    assert_eq!(second.entries.len(), 1);
    assert!(!second.has_more);
    let rows = vec![first.entries[0].clone(), second.entries[0].clone()];
    let together = page(views, plan, key.clone(), String::new(), 2).await;
    assert!(!together.has_more);
    assert_eq!(together.entries, rows);
    assert_ne!(rows[0].identity, rows[1].identity);
    assert_ne!(rows[0].name, rows[1].name);
    assert!(
        rows.iter()
            .any(|row| row.date_family == Some(DateFamily::Civil))
    );
    assert!(
        rows.iter()
            .any(|row| row.date_family == Some(DateFamily::Instant))
    );
    for row in &rows {
        assert_eq!(
            boxed_fixture(|| views.lookup(ViewLookupRequest {
                view: plan.definition.identity.clone(),
                directory: key.clone(),
                generation: plan.generation.clone(),
                name: row.name.clone()
            }))
            .await
            .unwrap()
            .entry,
            Some(row.clone())
        );
    }
    rows
}

#[tokio::test]
async fn direct_representation_uses_terminal_edge_dates_groups_count_and_pair_keyset() {
    boxed_fixture(direct_representation_fixture).await;
}

async fn direct_representation_fixture() {
    let temp = tempfile::tempdir().unwrap();
    let owner = Owner::open(&format!(
        "sqlite:{}",
        temp.path().join("pairs.db").display()
    ))
    .await
    .unwrap();
    let library = Library::new(Client::direct(owner.clone()), "pairs");
    initialize(&library).await;
    let created = library
        .apply(
            "records".into(),
            None,
            vec![
                item(
                    "work",
                    ItemProperties::new(),
                    vec![WORK_TYPE.into()],
                    "work",
                ),
                item(
                    "artifact",
                    ItemProperties::new(),
                    vec!["fixture:artifact".into()],
                    "artifact",
                ),
                file(),
            ],
        )
        .await
        .unwrap();
    let ids = created.created_items;
    let bindings = [
        ("civil", "2026-06-01", MediaRole::Primary),
        ("instant", "2026-05-31T16:00:00Z", MediaRole::Primary),
        ("early", "2026-05-31T15:59:59Z", MediaRole::Primary),
        ("cover", "2026-06-01", MediaRole::Cover),
    ]
    .into_iter()
    .enumerate()
    .map(|(i, (key, date, role))| {
        link(
            key,
            &ids["artifact"],
            &ids["file"],
            presets::FILE_RELATION,
            fact_properties(&Facts {
                source: Some(source(key)),
                times: times(key, TimeField::BindingImported, date),
                media: Some(MediaFacts {
                    kind: MediaKind::Image,
                    mime: Some("image/jpeg".into()),
                    role,
                    display_unit_ref: Some(ids["work"].clone()),
                    page_ordinal: Some(i as i64 + 1),
                }),
                ..Default::default()
            })
            .unwrap(),
        )
    })
    .collect();
    library
        .apply("bindings".into(), None, bindings)
        .await
        .unwrap();
    let artifact_query = QueryRef {
        id: "artifact".into(),
        version: 1,
    };
    let query = QueryRef {
        id: "representation".into(),
        version: 1,
    };
    let registry = QueryRegistry::new(vec![
        QuerySpec {
            identity: artifact_query.clone(),
            scope: ItemQueryScope::All,
            predicate: ItemPredicate::Ids {
                ids: vec![ids["artifact"].clone()],
            }
            .into(),
            result_unit: ResultUnit::Artifact,
        },
        QuerySpec {
            identity: query.clone(),
            scope: ItemQueryScope::All,
            predicate: Match::Representation {
                artifacts: artifact_query,
                binding: step(presets::FILE_RELATION),
            },
            result_unit: ResultUnit::Representation,
        },
    ])
    .unwrap();
    let definition = definition(
        query,
        presets::field(
            TimeField::BindingImported,
            DateSourceSelector::AssertionOwner {
                owner: AssertionOwner::TerminalEdge,
            },
        ),
        tree(
            ResultUnit::Representation,
            AssertionOwner::TerminalEdge,
            |id| Node {
                id: id.into(),
                operation: Operation::Representations {
                    policy: BindingPolicy::Roles {
                        relation: presets::FILE_RELATION.into(),
                        roles: vec![MediaRole::Primary],
                        order: presets::representations().order,
                    },
                    name: NameTemplate {
                        // No binding -> Source proof: omit the optional label.
                        tokens: vec![NameToken::SourceLabel, NameToken::WorkLeaf],
                        separator: " ".into(),
                    },
                },
            },
        ),
    );
    let views = Views::new(&library, registry, vec![definition.clone()]).unwrap();
    let plan = views.open(&definition.identity).await.unwrap();
    let rows = pair_pages(&views, &plan).await;
    assert_eq!(rows[0].name, "0001.jpg");
    assert_eq!(rows[1].name, "0002.jpg");
    assert!(
        rows.iter()
            .all(|row| row.field_used.as_deref() == Some("binding_imported"))
    );
    for row in rows {
        assert!(
            matches!(row.identity, EntryIdentity::Representation { artifact, file, .. }
        if artifact == ids["artifact"] && file == ids["file"])
        );
    }
    drop(views);
    drop(library);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn direct_occurrence_keeps_source_anchors_and_real_path_with_shared_file() {
    boxed_fixture(direct_occurrence_fixture).await;
}

async fn direct_occurrence_fixture() {
    let temp = tempfile::tempdir().unwrap();
    let owner = Owner::open(&format!(
        "sqlite:{}",
        temp.path().join("occurrences.db").display()
    ))
    .await
    .unwrap();
    let library = Library::new(Client::direct(owner.clone()), "occurrences");
    initialize(&library).await;
    relations(
        &library,
        &["file-store:source_path", "file-store:path_blob"],
    )
    .await;
    let raw = format!("original/{}/leaf.jpg", "Cafe\u{301}🦋".repeat(50));
    let mut mutations = vec![
        item("path", ItemProperties::new(), Vec::new(), "path"),
        file(),
    ];
    for (key, date) in [
        ("civil", "2026-06-01"),
        ("instant", "2026-05-31T16:00:00Z"),
        ("early", "2026-05-31"),
    ] {
        let mut facts = fact_properties(&Facts {
            source: Some(source(key)),
            times: times(key, TimeField::FirstImport, date),
            ..Default::default()
        })
        .unwrap();
        facts.insert(SOURCE_REL_PATH.into(), serde_json::json!(raw));
        mutations.push(item(key, facts, Vec::new(), key));
    }
    let ids = library
        .apply("records".into(), None, mutations)
        .await
        .unwrap()
        .created_items;
    let mut links = vec![link(
        "file",
        &ids["path"],
        &ids["file"],
        "file-store:path_blob",
        ItemProperties::new(),
    )];
    for key in ["civil", "instant", "early"] {
        links.push(link(
            key,
            &ids[key],
            &ids["path"],
            "file-store:source_path",
            ItemProperties::new(),
        ));
    }
    library.apply("links".into(), None, links).await.unwrap();
    let query = QueryRef {
        id: "occurrences".into(),
        version: 1,
    };
    let registry = QueryRegistry::new(vec![QuerySpec {
        identity: query.clone(),
        scope: ItemQueryScope::All,
        predicate: Match::Occurrence {
            sources: ItemQuery {
                predicate: ItemPredicate::Ids {
                    ids: ["civil", "instant", "early"]
                        .into_iter()
                        .map(|key| ids[key].clone())
                        .collect(),
                },
                scope: ItemQueryScope::All,
                order: vec![],
            },
            path: step("file-store:source_path"),
            file: step("file-store:path_blob"),
        },
        result_unit: ResultUnit::Occurrence,
    }])
    .unwrap();
    let definition = definition(
        query,
        presets::field(
            TimeField::FirstImport,
            DateSourceSelector::AssertionOwner {
                owner: AssertionOwner::AnchorItem,
            },
        ),
        tree(ResultUnit::Occurrence, AssertionOwner::AnchorItem, |id| {
            Node {
                id: id.into(),
                operation: Operation::Occurrences {
                    name: NameTemplate {
                        // No namespace is selected by a direct occurrence query.
                        tokens: vec![NameToken::SourceLabel, NameToken::OriginalName],
                        separator: " ".into(),
                    },
                },
            }
        }),
    );
    let views = Views::new(&library, registry, vec![definition.clone()]).unwrap();
    let plan = views.open(&definition.identity).await.unwrap();
    let rows = pair_pages(&views, &plan).await;
    let mut source_order = [ids["civil"].clone(), ids["instant"].clone()];
    source_order.sort();
    let sources = rows
        .iter()
        .map(|row| {
            assert_eq!(row.field_used.as_deref(), Some("first_import"));
            match &row.identity {
                EntryIdentity::Occurrence {
                    source,
                    path,
                    file,
                    components,
                    ..
                } => {
                    assert_eq!(path, &ids["path"]);
                    assert_eq!(file, &ids["file"]);
                    assert_eq!(components.join("/"), raw);
                    assert_eq!(
                        row.name,
                        if source == &source_order[0] {
                            "leaf.jpg"
                        } else {
                            "leaf (2).jpg"
                        }
                    );
                    source.clone()
                }
                _ => panic!("expected source-owned occurrence"),
            }
        })
        .collect::<BTreeSet<_>>();
    assert_eq!(
        sources,
        [ids["civil"].clone(), ids["instant"].clone()].into()
    );
    drop(views);
    drop(library);
    owner.close().await.unwrap();
}
