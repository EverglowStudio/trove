#![cfg(not(target_arch = "wasm32"))]

#[path = "views/complete_page.rs"]
mod complete_page;
#[path = "views/composite.rs"]
mod composite;
#[path = "views/naming.rs"]
mod naming;
#[path = "views/readable.rs"]
mod readable;
#[path = "views/source_tree.rs"]
mod source_tree;

use std::collections::BTreeSet;
use trove_core::library::{
    catalog::{facts::*, normalize::*, *},
    views::{names::*, presets, *},
    *,
};
use weft_core::{
    client::Client,
    items::{
        ItemRelationDefinition, ItemSchemaCardinality, ItemTypeDefinition, RELATION_SCHEMA_TYPE,
        SCHEMA_DEFINITION_PROPERTY, TYPE_SCHEMA_TYPE,
    },
    service::Owner,
};

// Construct large scenario and view futures in a separate stack frame.
// Return that frame before polling nested view reads on the default test stack.
#[inline(never)]
fn boxed_fixture<F: std::future::Future>(make_future: impl FnOnce() -> F) -> std::pin::Pin<Box<F>> {
    Box::pin(make_future())
}

fn source(key: &str) -> SourceFacts {
    SourceFacts {
        provider: Some("alpha".into()),
        key: key.into(),
    }
}

fn test_providers() -> Vec<ProviderViewSpec> {
    vec![
        ProviderViewSpec {
            id: "alpha".into(),
            label: "alpha".into(),
            short_code: Some("al".into()),
            layout: NativeViewLayout::CreatorWorks,
            creator_role: None,
            group_as_work_in_date_type: true,
        },
        ProviderViewSpec {
            id: "beta".into(),
            label: "beta".into(),
            short_code: Some("bt".into()),
            layout: NativeViewLayout::CreatorWorks,
            creator_role: None,
            group_as_work_in_date_type: true,
        },
        ProviderViewSpec {
            id: "gallery".into(),
            label: "gallery".into(),
            short_code: Some("gl".into()),
            layout: NativeViewLayout::CreatorWorks,
            creator_role: Some("uploader".into()),
            group_as_work_in_date_type: true,
        },
        ProviderViewSpec {
            id: "stream".into(),
            label: "stream".into(),
            short_code: Some("st".into()),
            layout: NativeViewLayout::SourceTree,
            creator_role: None,
            group_as_work_in_date_type: false,
        },
        ProviderViewSpec {
            id: "cloud".into(),
            label: "cloud".into(),
            short_code: Some("cl".into()),
            layout: NativeViewLayout::SourceTree,
            creator_role: None,
            group_as_work_in_date_type: false,
        },
    ]
}
fn publication(value: &str) -> TimeFact {
    normalize_time(
        TimeField::Published,
        Some(TimeInput::Text(value.into())),
        FactOrigin {
            source_key: "fixture-work".into(),
            field: "published_at".into(),
        },
        None,
    )
}
fn item(title: &str, properties: ItemProperties, types: Vec<String>, temp: &str) -> ItemMutation {
    ItemMutation::Create {
        temp_id: temp.into(),
        kind: ItemContentKind::Metadata,
        types,
        title: title.into(),
        properties,
        file: None,
    }
}
fn link(
    temp: &str,
    parent: &str,
    child: &str,
    relation: &str,
    properties: ItemProperties,
) -> ItemMutation {
    ItemMutation::Link {
        temp_id: temp.into(),
        parent: ItemRef::Id(parent.into()),
        child: ItemRef::Id(child.into()),
        relation: relation.into(),
        types: Vec::new(),
        name: String::new(),
        properties,
        order: ItemOrderTarget::End,
    }
}
async fn initialize(library: &Library) {
    library.catalog().initialize().await.unwrap();
    let mut relations: Vec<ItemMutation> = [presets::ARTIFACT_RELATION, presets::FILE_RELATION]
        .into_iter()
        .enumerate()
        .map(|(i, name)| {
            item(
                name,
                [(
                    SCHEMA_DEFINITION_PROPERTY.into(),
                    serde_json::to_value(ItemRelationDefinition {
                        name: name.into(),
                        source_types: Vec::new(),
                        target_types: Vec::new(),
                        cardinality: ItemSchemaCardinality::Many,
                    })
                    .unwrap(),
                )]
                .into(),
                vec![RELATION_SCHEMA_TYPE.into()],
                &format!("relation-{i}"),
            )
        })
        .collect();
    relations.push(item(
        "fixture:artifact",
        [(
            SCHEMA_DEFINITION_PROPERTY.into(),
            serde_json::to_value(ItemTypeDefinition {
                name: "fixture:artifact".into(),
            })
            .unwrap(),
        )]
        .into(),
        vec![TYPE_SCHEMA_TYPE.into()],
        "artifact-type",
    ));
    library
        .apply("fixture-relations".into(), None, relations)
        .await
        .unwrap();
}
async fn page(
    views: &Views<'_, Library>,
    plan: &ViewPlan,
    directory: DirectoryKey,
    after: String,
    limit: u32,
) -> ViewPage {
    boxed_fixture(|| {
        views.page(ViewPageRequest {
            view: plan.definition.identity.clone(),
            directory,
            generation: Some(plan.generation.clone()),
            after,
            limit,
        })
    })
    .await
    .unwrap()
}
fn directory(entry: &ViewEntry) -> DirectoryKey {
    match &entry.target {
        ViewTarget::Directory { key } => key.clone(),
        _ => panic!("expected directory"),
    }
}

#[test]
fn names_preserve_source_local_precision_and_work_leaf_policy() {
    assert_eq!(
        publication_name(Some(&publication("2023-11-26T12:00:00+09:00"))),
        "23-11-26 12:00"
    );
    assert_eq!(
        publication_name(Some(&publication("2024-02-29"))),
        "24-02-29"
    );
    assert_eq!(
        publication_name(Some(&publication("2023-11-26T12:00:00"))),
        "unknown-date"
    );
    assert_eq!(
        publication_name(Some(&publication("invalid"))),
        "unknown-date"
    );
    let mut facts = NameFacts {
        page_ordinal: Some(1),
        role: Some(MediaRole::Primary),
        presentation: PresentationFacts {
            original_name: Some("original.JPG".into()),
            ..Default::default()
        },
        ..Default::default()
    };
    assert_eq!(work_leaf(&facts), "0001.jpg");
    facts.role = Some(MediaRole::Attachment);
    assert_eq!(work_leaf(&facts), "original.JPG");
    facts.role = Some(MediaRole::Ugoira);
    assert_eq!(work_leaf(&facts), "ugoira.zip");
    facts.role = Some(MediaRole::Primary);
    facts.page_ordinal = None;
    assert_eq!(work_leaf(&facts), "original.JPG");
    facts.presentation.original_name = None;
    assert_eq!(work_leaf(&facts), "unknown-file");
}

#[test]
fn immutable_query_references_preserve_scope_and_reject_cycles_versions_and_units() {
    let base = QuerySpec {
        identity: QueryRef {
            id: "base".into(),
            version: 1,
        },
        scope: ItemQueryScope::Roots {
            relation: "parent".into(),
        },
        predicate: ItemPredicate::default().into(),
        result_unit: ResultUnit::Work,
    };
    let root = QuerySpec {
        identity: QueryRef {
            id: "root".into(),
            version: 1,
        },
        scope: ItemQueryScope::All,
        predicate: Match::And {
            predicates: vec![
                Match::Ref {
                    query: base.identity.clone(),
                },
                Match::Not {
                    predicate: Box::new(
                        ItemPredicate::Or {
                            predicates: Vec::new(),
                        }
                        .into(),
                    ),
                },
            ],
        },
        result_unit: ResultUnit::Work,
    };
    let registry = QueryRegistry::new(vec![base.clone(), root.clone()]).unwrap();
    let compiled = registry.compile(&root.identity).unwrap();
    assert!(compiled.query.order.is_empty());
    assert_eq!(
        compiled.references,
        vec![base.identity.clone(), root.identity.clone()]
    );
    assert!(
        serde_json::to_string(&compiled.query.predicate)
            .unwrap()
            .contains("roots")
    );
    assert!(
        registry
            .compile(&QueryRef {
                id: "root".into(),
                version: 2
            })
            .is_err()
    );
    let mut wrong = base.clone();
    wrong.result_unit = ResultUnit::Artifact;
    assert!(
        QueryRegistry::new(vec![wrong, root.clone()])
            .unwrap()
            .compile(&root.identity)
            .is_err()
    );
    let mut cyclic = base;
    cyclic.predicate = Match::Ref {
        query: root.identity.clone(),
    };
    assert!(
        QueryRegistry::new(vec![cyclic, root.clone()])
            .unwrap()
            .compile(&root.identity)
            .is_err()
    );
    let mut too_large = root;
    too_large.predicate = Match::Or {
        predicates: (0..257).map(|_| ItemPredicate::default().into()).collect(),
    };
    assert!(QueryRegistry::new(vec![too_large]).is_err());
}

#[tokio::test]
async fn native_library_pages_complete_work_bindings_and_lookup_without_cas_merging() {
    boxed_fixture(native_library_fixture).await;
}

async fn native_library_fixture() {
    let temp = tempfile::tempdir().unwrap();
    let db = format!("sqlite:{}", temp.path().join("views.db").display());
    let owner = Owner::open(&db).await.unwrap();
    let library = Library::new(Client::direct(owner.clone()), "views");
    boxed_fixture(|| initialize(&library)).await;
    let work_props = fact_properties(&Facts {
        source: Some(source("fixture-work")),
        times: vec![publication("2023-11-26T12:00:00+08:00")],
        ..Default::default()
    })
    .unwrap();
    let mut mutations = vec![
        item(
            "same title",
            work_props.clone(),
            vec![WORK_TYPE.into()],
            "work",
        ),
        item("same title", work_props, vec![WORK_TYPE.into()], "other"),
        item("artifact", ItemProperties::new(), Vec::new(), "artifact"),
        item(
            "other artifact",
            ItemProperties::new(),
            Vec::new(),
            "other-artifact",
        ),
    ];
    mutations.push(ItemMutation::Create {
        temp_id: "file".into(),
        kind: ItemContentKind::File,
        types: Vec::new(),
        title: "byte object".into(),
        properties: ItemProperties::new(),
        file: Some(ItemFile {
            hash: "ab".repeat(32),
            size: 1,
            media_type: "image/jpeg".into(),
        }),
    });
    let result = boxed_fixture(|| library.apply("records".into(), None, mutations))
        .await
        .unwrap();
    let work = result.created_items["work"].clone();
    let other = result.created_items["other"].clone();
    let artifact = result.created_items["artifact"].clone();
    let other_artifact = result.created_items["other-artifact"].clone();
    let file = result.created_items["file"].clone();
    boxed_fixture(|| {
        library.apply(
            "work-artifacts".into(),
            None,
            vec![
                link(
                    "a",
                    &work,
                    &artifact,
                    presets::ARTIFACT_RELATION,
                    ItemProperties::new(),
                ),
                link(
                    "b",
                    &other,
                    &other_artifact,
                    presets::ARTIFACT_RELATION,
                    ItemProperties::new(),
                ),
            ],
        )
    })
    .await
    .unwrap();
    for batch in 0..3 {
        let mut mutations = Vec::new();
        for i in batch * 50..((batch + 1) * 50).min(130) {
            let properties = fact_properties(&Facts {
                source: Some(source(&format!("binding-{i}"))),
                media: Some(MediaFacts {
                    kind: MediaKind::Image,
                    mime: Some("image/jpeg".into()),
                    role: MediaRole::Primary,
                    display_unit_ref: Some(work.clone()),
                    page_ordinal: Some(i + 1),
                }),
                presentation: Some(PresentationFacts {
                    original_name: Some("original.jpg".into()),
                    artifact_ref: Some(artifact.clone()),
                    ..Default::default()
                }),
                ..Default::default()
            })
            .unwrap();
            mutations.push(link(
                &format!("b-{i}"),
                &artifact,
                &file,
                presets::FILE_RELATION,
                properties,
            ));
        }
        boxed_fixture(|| library.apply(format!("bindings-{batch}"), None, mutations))
            .await
            .unwrap();
    }
    let cover = fact_properties(&Facts {
        source: Some(source("cover")),
        media: Some(MediaFacts {
            kind: MediaKind::Image,
            mime: Some("image/jpeg".into()),
            role: MediaRole::Cover,
            display_unit_ref: Some(work.clone()),
            page_ordinal: None,
        }),
        ..Default::default()
    })
    .unwrap();
    boxed_fixture(|| {
        library.apply(
            "cover".into(),
            None,
            vec![link(
                "cover",
                &artifact,
                &file,
                presets::FILE_RELATION,
                cover,
            )],
        )
    })
    .await
    .unwrap();
    let other_properties = fact_properties(&Facts {
        source: Some(source("other-binding")),
        media: Some(MediaFacts {
            kind: MediaKind::Image,
            mime: Some("image/jpeg".into()),
            role: MediaRole::Primary,
            display_unit_ref: Some(other.clone()),
            page_ordinal: Some(1),
        }),
        presentation: Some(PresentationFacts {
            original_name: Some("other.jpg".into()),
            ..Default::default()
        }),
        ..Default::default()
    })
    .unwrap();
    boxed_fixture(|| {
        library.apply(
            "other-binding".into(),
            None,
            vec![link(
                "other-file",
                &other_artifact,
                &file,
                presets::FILE_RELATION,
                other_properties,
            )],
        )
    })
    .await
    .unwrap();
    let providers = test_providers();
    let views = library.views_with_providers(&providers).unwrap();
    let view = ViewRef {
        id: presets::NATIVE_VIEW.into(),
        version: 1,
    };
    let plan = boxed_fixture(|| views.open(&view)).await.unwrap();
    let providers =
        boxed_fixture(|| page(&views, &plan, plan.root.clone(), String::new(), 128)).await;
    let alpha = directory(
        providers
            .entries
            .iter()
            .find(|row| row.name == "alpha")
            .unwrap(),
    );
    let works = boxed_fixture(|| page(&views, &plan, alpha.clone(), String::new(), 128)).await;
    assert_eq!(works.entries.len(), 2);
    assert_ne!(works.entries[0].name, works.entries[1].name);
    let work_entry = works
        .entries
        .iter()
        .find(|row| {
            directory(row)
                .groups
                .iter()
                .any(|group| matches!(&group.value, GroupValue::Item { id } if id == &work))
        })
        .unwrap();
    let found = boxed_fixture(|| {
        views.lookup(ViewLookupRequest {
            view: plan.definition.identity.clone(),
            directory: alpha,
            generation: plan.generation.clone(),
            name: work_entry.name.clone(),
        })
    })
    .await
    .unwrap()
    .entry
    .unwrap();
    assert_eq!(found, *work_entry);
    let files = directory(work_entry);
    let first = boxed_fixture(|| page(&views, &plan, files.clone(), String::new(), 128)).await;
    assert_eq!(first.entries.len(), 128);
    assert!(first.has_more);
    assert_eq!(first.entries[0].name, "0001.jpg");
    let rest =
        boxed_fixture(|| page(&views, &plan, files.clone(), first.through.clone(), 128)).await;
    assert_eq!(rest.entries.len(), 2);
    assert!(!rest.has_more);
    assert_eq!(rest.entries[1].name, "0130.jpg");
    let identities = first
        .entries
        .iter()
        .chain(&rest.entries)
        .map(|entry| match &entry.identity {
            EntryIdentity::Representation {
                work: selected,
                binding,
                file: actual,
                ..
            } => {
                assert_eq!(selected, &work);
                assert_eq!(actual, &file);
                binding.clone()
            }
            _ => panic!("expected binding identity"),
        })
        .collect::<BTreeSet<_>>();
    assert_eq!(identities.len(), 130);
    let leaf = &rest.entries[1];
    assert_eq!(
        boxed_fixture(|| views.lookup(ViewLookupRequest {
            view: plan.definition.identity.clone(),
            directory: files.clone(),
            generation: plan.generation.clone(),
            name: leaf.name.clone()
        }))
        .await
        .unwrap()
        .entry
        .as_ref(),
        Some(leaf)
    );
    for name in [
        ".DS_Store".into(),
        "absent.jpg".into(),
        format!(
            "0001.jpg~{}-00000000000000000000000000000001",
            work.replace('-', "")
        ),
    ] {
        assert!(
            boxed_fixture(|| views.lookup(ViewLookupRequest {
                view: plan.definition.identity.clone(),
                directory: files.clone(),
                generation: plan.generation.clone(),
                name,
            }))
            .await
            .unwrap()
            .entry
            .is_none()
        );
    }
    let other_entry = works
        .entries
        .iter()
        .find(|row| {
            directory(row)
                .groups
                .iter()
                .any(|group| matches!(&group.value, GroupValue::Item { id } if id == &other))
        })
        .unwrap();
    let other_files =
        boxed_fixture(|| page(&views, &plan, directory(other_entry), String::new(), 128)).await;
    assert_eq!(other_files.entries.len(), 1);
    match &other_files.entries[0].identity {
        EntryIdentity::Representation {
            work: selected,
            binding,
            file: actual,
            ..
        } => {
            assert_eq!(selected, &other);
            assert_eq!(actual, &file);
            assert!(!identities.contains(binding));
        }
        _ => panic!("expected independent Work binding"),
    }
    let direct_query = QueryRef {
        id: "selected-artifact".into(),
        version: 1,
    };
    let direct_registry = QueryRegistry::new(vec![QuerySpec {
        identity: direct_query.clone(),
        scope: ItemQueryScope::All,
        predicate: ItemPredicate::Ids {
            ids: vec![artifact.clone()],
        }
        .into(),
        result_unit: ResultUnit::Artifact,
    }])
    .unwrap();
    let mut direct_definition = plan.definition.clone();
    direct_definition.identity.id = "selected-artifact-view".into();
    direct_definition.query = direct_query;
    direct_definition.dates.fields = vec![presets::field(
        TimeField::Published,
        DateSourceSelector::Unit,
    )];
    direct_definition.tree = Node {
        id: "bindings".into(),
        operation: Operation::Representations {
            policy: BindingPolicy {
                relation: presets::FILE_RELATION.into(),
                roles: vec![MediaRole::Primary],
                order: presets::representations().order,
            },
            name: NameTemplate {
                tokens: vec![NameToken::WorkLeaf],
                separator: " ".into(),
            },
        },
    };
    let direct_views =
        Views::new(&library, direct_registry, vec![direct_definition.clone()]).unwrap();
    let direct_plan = boxed_fixture(|| direct_views.open(&direct_definition.identity))
        .await
        .unwrap();
    let direct_first = boxed_fixture(|| {
        page(
            &direct_views,
            &direct_plan,
            direct_plan.root.clone(),
            String::new(),
            128,
        )
    })
    .await;
    let direct_rest = boxed_fixture(|| {
        page(
            &direct_views,
            &direct_plan,
            direct_plan.root.clone(),
            direct_first.through,
            128,
        )
    })
    .await;
    assert_eq!(direct_first.entries.len() + direct_rest.entries.len(), 130);
    assert_eq!(direct_rest.entries[1].name, "0130.jpg");
    assert!(matches!(
        &direct_rest.entries[1].identity,
        EntryIdentity::Representation { artifact: actual, .. } if actual == &artifact
    ));
    assert_eq!(
        boxed_fixture(|| direct_views.lookup(ViewLookupRequest {
            view: direct_definition.identity.clone(),
            directory: direct_plan.root.clone(),
            generation: direct_plan.generation.clone(),
            name: direct_rest.entries[1].name.clone(),
        }))
        .await
        .unwrap()
        .entry,
        Some(direct_rest.entries[1].clone())
    );
    let foreign_binding = match &other_files.entries[0].identity {
        EntryIdentity::Representation { binding, .. } => binding,
        _ => unreachable!(),
    };
    assert!(
        boxed_fixture(|| direct_views.lookup(ViewLookupRequest {
            view: direct_definition.identity.clone(),
            directory: direct_plan.root,
            generation: direct_plan.generation,
            name: format!(
                "0001.jpg~{}-{}",
                other_artifact.replace('-', ""),
                foreign_binding.replace('-', "")
            ),
        }))
        .await
        .unwrap()
        .entry
        .is_none()
    );
    let repr_query = QueryRef {
        id: "direct-representation".into(),
        version: 1,
    };
    let artifact_query = direct_definition.query.clone();
    let mut binding = presets::step(
        presets::FILE_RELATION,
        ItemRelationDirection::Outgoing,
        ItemFilter {
            types: Vec::new(),
            properties: vec![ItemPropertyFilter {
                path: vec![PAGE_ORDINAL.into()],
                operator: ItemPropertyOperator::Eq,
                value: ItemScalar::Integer(130),
            }],
        }
        .into(),
    );
    // Both page ordinal and the policy's role constrain the exact returned Edge.
    binding.target_predicate = ItemPredicate::Ids {
        ids: vec![file.clone()],
    };
    let repr_registry = QueryRegistry::new(vec![
        QuerySpec {
            identity: artifact_query.clone(),
            scope: ItemQueryScope::All,
            predicate: ItemPredicate::Ids {
                ids: vec![artifact.clone()],
            }
            .into(),
            result_unit: ResultUnit::Artifact,
        },
        QuerySpec {
            identity: repr_query.clone(),
            scope: ItemQueryScope::All,
            predicate: Match::Representation {
                artifacts: artifact_query,
                binding,
            },
            result_unit: ResultUnit::Representation,
        },
    ])
    .unwrap();
    let mut repr_definition = direct_definition.clone();
    repr_definition.identity.id = "direct-representation-view".into();
    repr_definition.query = repr_query;
    let repr_views = Views::new(&library, repr_registry, vec![repr_definition.clone()]).unwrap();
    let repr_plan = boxed_fixture(|| repr_views.open(&repr_definition.identity))
        .await
        .unwrap();
    let exact = boxed_fixture(|| {
        page(
            &repr_views,
            &repr_plan,
            repr_plan.root.clone(),
            String::new(),
            1,
        )
    })
    .await;
    assert_eq!(exact.entries.len(), 1);
    assert!(!exact.has_more);
    assert_eq!(exact.entries[0], direct_rest.entries[1]);
    assert_eq!(
        boxed_fixture(|| repr_views.lookup(ViewLookupRequest {
            view: repr_definition.identity,
            directory: repr_plan.root,
            generation: repr_plan.generation,
            name: exact.entries[0].name.clone()
        }))
        .await
        .unwrap()
        .entry,
        Some(exact.entries[0].clone())
    );
    drop(repr_views);
    drop(direct_views);
    let old_key = files;
    boxed_fixture(|| {
        library.apply(
            "rename".into(),
            None,
            vec![ItemMutation::SetTitle {
                item: ItemRef::Id(work.clone()),
                title: "renamed".into(),
            }],
        )
    })
    .await
    .unwrap();
    assert!(
        boxed_fixture(|| views.page(ViewPageRequest {
            view: plan.definition.identity.clone(),
            directory: old_key.clone(),
            generation: Some(plan.generation.clone()),
            after: first.through,
            limit: 128
        }))
        .await
        .is_err()
    );
    assert!(plan.read_only().is_err());
    drop(views);
    drop(library);
    owner.close().await.unwrap();
    let reopened = Owner::open(&db).await.unwrap();
    let library = Library::new(Client::direct(reopened.clone()), "views");
    let views = library.views_with_providers(&test_providers()).unwrap();
    let new_plan = boxed_fixture(|| views.open(&plan.definition.identity))
        .await
        .unwrap();
    assert_eq!(new_plan.root, plan.root);
    assert_eq!(
        boxed_fixture(|| page(&views, &new_plan, old_key, String::new(), 1))
            .await
            .entries[0],
        first.entries[0]
    );
    drop(views);
    drop(library);
    reopened.close().await.unwrap();
}

fn unit_type(unit: ResultUnit) -> &'static str {
    match unit {
        ResultUnit::Artifact => "fixture:artifact",
        _ => WORK_TYPE,
    }
}

fn adaptive_view(threshold: u32, result_unit: ResultUnit) -> (QueryRegistry, ViewDefinition) {
    let query = QueryRef {
        id: "test:units".into(),
        version: 1,
    };
    let registry = QueryRegistry::new(vec![QuerySpec {
        identity: query.clone(),
        scope: ItemQueryScope::All,
        predicate: ItemPredicate::from(ItemFilter {
            types: vec![unit_type(result_unit).into()],
            properties: Vec::new(),
        })
        .into(),
        result_unit,
    }])
    .unwrap();
    let members = |id: &str| Node {
        id: id.into(),
        operation: Operation::Members {
            name: NameTemplate {
                tokens: vec![NameToken::Title],
                separator: " ".into(),
            },
            open: MemberOpen::Directory {
                next: Box::new(Node {
                    id: format!("{id}:files"),
                    operation: if result_unit == ResultUnit::Artifact {
                        Operation::Representations {
                            policy: BindingPolicy {
                                relation: presets::FILE_RELATION.into(),
                                roles: vec![MediaRole::Primary],
                                order: presets::representations().order,
                            },
                            name: NameTemplate {
                                tokens: vec![NameToken::WorkLeaf],
                                separator: " ".into(),
                            },
                        }
                    } else {
                        Operation::ExpandWork {
                            policy: presets::representations(),
                            name: NameTemplate {
                                tokens: vec![NameToken::WorkLeaf],
                                separator: " ".into(),
                            },
                        }
                    },
                }),
            },
        },
    };
    let definition = ViewDefinition {
        identity: ViewRef {
            id: format!("test:adaptive:{threshold}"),
            version: 1,
        },
        query,
        unit: DateUnitSelector::Identity,
        dates: DatePolicy {
            fields: vec![presets::field(
                TimeField::Published,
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
            id: "adaptive".into(),
            operation: Operation::Adaptive {
                threshold,
                count_unit: result_unit,
                flat: Box::new(members("flat")),
                split: Box::new(Node {
                    id: "provider".into(),
                    operation: Operation::Group {
                        key: Grouping::Property {
                            source: DateSourceSelector::Unit,
                            path: vec![SOURCE_PROVIDER.into()],
                        },
                        direction: ItemSortDirection::Asc,
                        next: Box::new(members("split")),
                    },
                }),
            },
        },
    };
    (registry, definition)
}

#[tokio::test]
async fn adaptive_uses_sql_distinct_units_at_799_800_801_and_reverses_after_delete() {
    boxed_fixture(|| adaptive_boundaries(800, ResultUnit::Work)).await;
}

#[tokio::test]
async fn explicit_artifact_provider_threshold_499_500_501_reverses_after_delete() {
    boxed_fixture(|| adaptive_boundaries(500, ResultUnit::Artifact)).await;
}

async fn adaptive_boundaries(threshold: u32, result_unit: ResultUnit) {
    let temp = tempfile::tempdir().unwrap();
    let db = format!("sqlite:{}", temp.path().join("threshold.db").display());
    let owner = Owner::open(&db).await.unwrap();
    let library = Library::new(Client::direct(owner.clone()), "threshold");
    initialize(&library).await;
    let (registry, definition) = adaptive_view(threshold, result_unit);
    let views = Views::new(&library, registry, vec![definition.clone()]).unwrap();
    for batch in 0..threshold.div_ceil(50) {
        let mutations = (batch * 50..((batch + 1) * 50).min(threshold - 1))
            .map(|i| {
                item(
                    &format!("work-{i:04}"),
                    [(SOURCE_PROVIDER.into(), serde_json::json!("fixture"))].into(),
                    vec![unit_type(result_unit).into()],
                    &format!("work-{i}"),
                )
            })
            .collect();
        library
            .apply(format!("works-{batch}"), None, mutations)
            .await
            .unwrap();
    }
    let before = views.open(&definition.identity).await.unwrap();
    let first = page(&views, &before, before.root.clone(), String::new(), 1).await;
    assert!(first.has_more);
    assert!(matches!(
        first.entries[0].identity,
        EntryIdentity::Directory { .. }
    ));
    assert!(first.entries[0].name.starts_with("work-0000"));
    let mut boundary = String::new();
    for count in [threshold, threshold + 1] {
        let result = library
            .apply(
                format!("work-{count}"),
                None,
                vec![item(
                    &format!("work-{count}"),
                    [(SOURCE_PROVIDER.into(), serde_json::json!("fixture"))].into(),
                    vec![unit_type(result_unit).into()],
                    "unit",
                )],
            )
            .await
            .unwrap();
        boundary = result.created_items["unit"].clone();
        let current = views.open(&definition.identity).await.unwrap();
        let current_page = page(&views, &current, current.root.clone(), String::new(), 1).await;
        assert_eq!(current.root, before.root);
        if count == threshold {
            assert!(current_page.entries[0].name.starts_with("work-0000"));
        } else {
            assert!(current_page.entries[0].name.starts_with("fixture"));
        }
    }
    assert!(
        boxed_fixture(|| views.page(ViewPageRequest {
            view: definition.identity.clone(),
            directory: before.root.clone(),
            generation: Some(before.generation),
            after: first.through,
            limit: 1
        }))
        .await
        .is_err()
    );
    library
        .apply(
            "back-to-threshold".into(),
            None,
            vec![ItemMutation::Delete {
                item: ItemRef::Id(boundary),
            }],
        )
        .await
        .unwrap();
    let reverted = views.open(&definition.identity).await.unwrap();
    assert_eq!(reverted.root, before.root);
    assert!(
        page(&views, &reverted, reverted.root.clone(), String::new(), 1)
            .await
            .entries[0]
            .name
            .starts_with("work-0000")
    );
    drop(views);
    drop(library);
    owner.close().await.unwrap();
}

#[test]
fn explicit_thresholds_and_builtin_fixed_lists_are_separate_policies() {
    for threshold in [500, 800] {
        assert!(!split_group(u64::from(threshold - 1), threshold));
        assert!(!split_group(u64::from(threshold), threshold));
        assert!(split_group(u64::from(threshold + 1), threshold));
        assert!(!split_group(u64::from(threshold), threshold));
    }
    let Operation::Group { next, .. } = presets::date_type_with_providers(&test_providers())
        .tree
        .operation
    else {
        panic!()
    };
    let Operation::Branch { branches, .. } = next.operation else {
        panic!()
    };
    assert_eq!(branches[0].id, "video");
    assert!(matches!(
        branches[0].next.operation,
        Operation::ExpandWork { .. }
    ));
    let Operation::Branch {
        branches,
        directories: false,
    } = &branches[1].next.operation
    else {
        panic!()
    };
    assert_eq!(branches[0].id, "provider_work");
    assert!(matches!(
        branches[0].next.operation,
        Operation::Members { .. }
    ));
    assert!(matches!(
        branches[1].next.operation,
        Operation::Members { .. }
    ));
}

#[tokio::test]
async fn builtin_date_type_keeps_video_files_and_other_works_direct_above_800() {
    boxed_fixture(builtin_date_type_fixture).await;
}

async fn builtin_date_type_fixture() {
    let temp = tempfile::tempdir().unwrap();
    let db = format!("sqlite:{}", temp.path().join("builtin-lists.db").display());
    let owner = Owner::open(&db).await.unwrap();
    let library = Library::new(Client::direct(owner.clone()), "builtin-lists");
    initialize(&library).await;
    let file = library
        .apply("file".into(), None, vec![composite::file()])
        .await
        .unwrap()
        .created_items["file"]
        .clone();
    for (branch, kind) in [("video", MediaKind::Video), ("other", MediaKind::Image)] {
        let mut bindings = std::collections::BTreeMap::new();
        for start in (0..801).step_by(50) {
            let end = (start + 50).min(801);
            let mut records = Vec::new();
            for index in start..end {
                let source = SourceFacts {
                    provider: Some("fixture".into()),
                    key: format!("{branch}-{index}"),
                };
                records.push(item(
                    &format!("{branch}-{index:04}"),
                    fact_properties(&Facts {
                        source: Some(source.clone()),
                        media: Some(MediaFacts {
                            kind,
                            mime: None,
                            role: MediaRole::Primary,
                            display_unit_ref: None,
                            page_ordinal: None,
                        }),
                        ..Default::default()
                    })
                    .unwrap(),
                    vec![WORK_TYPE.into()],
                    &format!("w-{index}"),
                ));
                records.push(item(
                    "artifact",
                    fact_properties(&Facts {
                        source: Some(source),
                        times: vec![normalize_time(
                            TimeField::FirstImport,
                            Some(TimeInput::Text("2026-08-31".into())),
                            FactOrigin {
                                source_key: format!("{branch}-{index}"),
                                field: "first_imported_at".into(),
                            },
                            None,
                        )],
                        ..Default::default()
                    })
                    .unwrap(),
                    vec!["fixture:artifact".into()],
                    &format!("a-{index}"),
                ));
            }
            let ids = library
                .apply(format!("{branch}-records-{start}"), None, records)
                .await
                .unwrap()
                .created_items;
            let mut links = Vec::new();
            for index in start..end {
                let work = &ids[&format!("w-{index}")];
                let artifact = &ids[&format!("a-{index}")];
                links.push(link(
                    &format!("wa-{index}"),
                    work,
                    artifact,
                    presets::ARTIFACT_RELATION,
                    ItemProperties::new(),
                ));
                links.push(link(
                    &format!("af-{index}"),
                    artifact,
                    &file,
                    presets::FILE_RELATION,
                    fact_properties(&Facts {
                        media: Some(MediaFacts {
                            kind,
                            mime: None,
                            role: MediaRole::Primary,
                            display_unit_ref: Some(work.clone()),
                            page_ordinal: Some(1),
                        }),
                        presentation: Some(PresentationFacts {
                            original_name: Some(format!("{branch}-{index:04}.bin")),
                            work_ref: Some(work.clone()),
                            artifact_ref: Some(artifact.clone()),
                            ..Default::default()
                        }),
                        ..Default::default()
                    })
                    .unwrap(),
                ));
            }
            let edges = library
                .apply(format!("{branch}-links-{start}"), None, links)
                .await
                .unwrap()
                .created_edges;
            for index in start..end {
                bindings.insert(
                    ids[&format!("w-{index}")].clone(),
                    (
                        edges[&format!("af-{index}")].clone(),
                        format!("{branch}-{index:04}.bin"),
                    ),
                );
            }
        }
        // Exercise the product registry and its complete built-in date/type path.
        let views = library.views().unwrap();
        let plan = views.open(&presets::date_type().identity).await.unwrap();
        let days = page(&views, &plan, plan.root.clone(), String::new(), 128).await;
        assert_eq!(days.entries.len(), 1);
        assert_eq!(days.entries[0].name, "2026-08-31");
        let types = page(
            &views,
            &plan,
            directory(&days.entries[0]),
            String::new(),
            128,
        )
        .await;
        let selected = directory(types.entries.iter().find(|row| row.name == branch).unwrap());
        let mut seen = BTreeSet::new();
        let mut after = String::new();
        for page_index in 0..7 {
            let current = page(&views, &plan, selected.clone(), after.clone(), 128).await;
            assert_eq!(
                current.entries.len(),
                if page_index == 6 { 33 } else { 128 }
            );
            assert_eq!(current.has_more, page_index < 6);
            for entry in &current.entries {
                let work = if branch == "video" {
                    let EntryIdentity::Representation {
                        work,
                        binding,
                        file: actual,
                        ..
                    } = &entry.identity
                    else {
                        panic!("built-in video must list bindings directly");
                    };
                    let (expected_binding, expected_name) = &bindings[work];
                    assert_eq!(binding, expected_binding);
                    assert_eq!(actual, &file);
                    assert_eq!(&entry.name, expected_name);
                    assert!(matches!(entry.target, ViewTarget::File { .. }));
                    work.clone()
                } else {
                    assert!(matches!(entry.target, ViewTarget::Directory { .. }));
                    let work = directory(entry)
                        .groups
                        .iter()
                        .rev()
                        .find_map(|group| match &group.value {
                            GroupValue::Item { id } => Some(id.clone()),
                            _ => None,
                        })
                        .unwrap();
                    assert!(bindings.contains_key(&work));
                    work
                };
                assert!(seen.insert(work));
            }
            let last = current.entries.last().unwrap();
            assert_eq!(
                boxed_fixture(|| views.lookup(ViewLookupRequest {
                    view: plan.definition.identity.clone(),
                    directory: selected.clone(),
                    generation: plan.generation.clone(),
                    name: last.name.clone(),
                }))
                .await
                .unwrap()
                .entry
                .as_ref(),
                Some(last)
            );
            if current.has_more {
                assert_ne!(current.through, after);
                after = current.through;
            }
        }
        assert_eq!(seen, bindings.into_keys().collect::<BTreeSet<_>>());
    }
    drop(library);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn strict_calendar_minimum_admits_civil_and_local_instants_before_display_fallback() {
    boxed_fixture(strict_calendar_fixture).await;
}

#[tokio::test]
async fn daily_unknown_year_skips_month_and_day_but_keeps_live_and_retained_filters() {
    boxed_fixture(daily_unknown_calendar_fixture).await;
}

async fn daily_unknown_calendar_fixture() {
    use read::ViewRead;

    let temp = tempfile::tempdir().unwrap();
    let owner = Owner::open(&format!(
        "sqlite:{}",
        temp.path().join("daily-unknown.db").display()
    ))
    .await
    .unwrap();
    let library = Library::new(Client::direct(owner.clone()), "daily-unknown");
    boxed_fixture(|| initialize(&library)).await;
    let ids = library
        .apply(
            "daily-records".into(),
            None,
            vec![
                item(
                    "undated",
                    ItemProperties::new(),
                    vec![WORK_TYPE.into()],
                    "unknown",
                ),
                item(
                    "dated",
                    fact_properties(&Facts {
                        source: Some(source("fixture-work")),
                        times: vec![publication("2026-06-01")],
                        ..Default::default()
                    })
                    .unwrap(),
                    vec![WORK_TYPE.into()],
                    "known",
                ),
            ],
        )
        .await
        .unwrap()
        .created_items;
    let (registry, mut definition) = adaptive_view(800, ResultUnit::Work);
    definition.identity.id = "test:daily-unknown".into();
    let Operation::Group { next: types, .. } = presets::date_type().tree.operation else {
        unreachable!()
    };
    let types_node = types.id.clone();
    let mut tree = *types;
    for (id, granularity) in [
        ("daily:days", DateGranularity::Day),
        ("daily:months", DateGranularity::Month),
        ("daily:years", DateGranularity::Year),
    ] {
        tree = Node {
            id: id.into(),
            operation: Operation::Group {
                key: Grouping::Calendar { granularity },
                direction: ItemSortDirection::Asc,
                next: Box::new(tree),
            },
        };
    }
    definition.tree = tree;
    let views = Views::new(&library, registry, vec![definition.clone()]).unwrap();
    let plan = views.open(&definition.identity).await.unwrap();
    // Lookup must choose the same routed key as a one-row root listing.
    let unknown = readable::lookup(&views, &plan, plan.root.clone(), "unknown-date").await;
    let unknown_key = directory(&unknown);
    assert_eq!(unknown_key.node, types_node);
    assert_eq!(unknown_key.groups.len(), 1);
    assert!(matches!(
        unknown_key.groups[0].value,
        GroupValue::Date {
            key: DateGroupKey::Unknown
        }
    ));
    let years = readable::entries(&views, &plan, plan.root.clone(), 1).await;
    assert_eq!(years.len(), 2);
    assert_eq!(years["unknown-date"], unknown);
    assert_eq!(directory(&years["2026"]).node, "daily:months");
    let months = page(&views, &plan, directory(&years["2026"]), String::new(), 1).await;
    assert_eq!(months.entries.len(), 1);
    assert_eq!(months.entries[0].name, "2026-06");
    assert_eq!(directory(&months.entries[0]).node, "daily:days");
    let days = page(
        &views,
        &plan,
        directory(&months.entries[0]),
        String::new(),
        1,
    )
    .await;
    assert_eq!(days.entries.len(), 1);
    assert_eq!(days.entries[0].name, "2026-06-01");
    assert_eq!(directory(&days.entries[0]).node, types_node);

    // Unknown opens the product's type branch directly; it never visits the
    // Month/Day nodes or constructs a Month(parent=Unknown) storage request.
    // Type branches are fixed configured directories, including an empty video
    // branch. A one-entry page must continue from video to other.
    let video = readable::lookup(&views, &plan, unknown_key.clone(), "video").await;
    let other = readable::lookup(&views, &plan, unknown_key.clone(), "other").await;
    let types = page(&views, &plan, unknown_key.clone(), String::new(), 1).await;
    assert_eq!(types.entries, vec![video.clone()]);
    assert!(types.has_more);
    let other_type = page(&views, &plan, unknown_key.clone(), types.through.clone(), 1).await;
    assert_eq!(other_type.entries, vec![other.clone()]);
    assert!(!other_type.has_more);
    let empty_video = page(&views, &plan, directory(&video), String::new(), 1).await;
    assert!(empty_video.entries.is_empty());
    assert!(!empty_video.has_more);
    let members = page(&views, &plan, directory(&other), String::new(), 1).await;
    assert_eq!(members.entries.len(), 1);
    assert!(!members.has_more);
    let work = &members.entries[0];
    assert!(
        directory(work).groups.iter().any(|group| {
            matches!(&group.value, GroupValue::Item { id } if id == &ids["unknown"])
        })
    );
    assert_eq!(
        readable::lookup(&views, &plan, directory(&other), &work.name).await,
        *work
    );
    plan.validate_descendant(&unknown_key, &directory(work))
        .unwrap();

    // This remains invalid at the read/storage boundary. Traversal is fixed
    // by skipping the calendar nodes, not by giving Unknown a synthetic month.
    let mut invalid_selection = selection_from_plan(&plan);
    invalid_selection.filter = DateMemberFilter::Group {
        key: DateGroupKey::Unknown,
    };
    let invalid = ViewRead::groups(
        &library,
        invalid_selection,
        Grouping::Calendar {
            granularity: DateGranularity::Month,
        },
        Some(DateGroupKey::Unknown),
        ItemSortDirection::Asc,
        String::new(),
        1,
    )
    .await
    .unwrap_err();
    assert_eq!(invalid.code, weft_core::ErrorCode::InvalidArgument);

    let space = library.space();
    let input = owner
        .storage_write(move |store| {
            Box::pin(async move {
                store
                    .item_retain_current(&space, "daily-unknown-fixture")
                    .await
                    .map_err(|error| {
                        weft_core::ConnectError::failed_precondition("retain daily fixture")
                            .with_source(error)
                    })
            })
        })
        .await
        .unwrap();
    let retained = RetainedView::new(
        owner.clone(),
        RetainedViewPlan::new(plan.clone(), input.clone()).unwrap(),
    )
    .unwrap();
    library
        .apply(
            "date-unknown-work".into(),
            None,
            vec![ItemMutation::SetProperty {
                item: ItemRef::Id(ids["unknown"].clone()),
                key: TimeField::Published.civil_property().into(),
                value: Some(20_000.into()),
            }],
        )
        .await
        .unwrap();
    let current = views.open(&definition.identity).await.unwrap();
    assert!(
        boxed_fixture(|| views.lookup(ViewLookupRequest {
            view: definition.identity.clone(),
            directory: current.root.clone(),
            generation: current.generation.clone(),
            name: "unknown-date".into(),
        }))
        .await
        .unwrap()
        .entry
        .is_none()
    );
    let reader = retained.views().unwrap();
    assert_eq!(
        boxed_fixture(|| reader.lookup(ViewLookupRequest {
            view: definition.identity.clone(),
            directory: plan.root.clone(),
            generation: plan.generation.clone(),
            name: "unknown-date".into(),
        }))
        .await
        .unwrap()
        .entry,
        Some(unknown)
    );
    assert_eq!(
        boxed_fixture(|| reader.lookup(ViewLookupRequest {
            view: definition.identity.clone(),
            directory: unknown_key.clone(),
            generation: plan.generation.clone(),
            name: "other".into(),
        }))
        .await
        .unwrap()
        .entry,
        Some(other.clone())
    );
    assert_eq!(
        boxed_fixture(|| reader.page(ViewPageRequest {
            view: definition.identity.clone(),
            directory: unknown_key.clone(),
            generation: Some(plan.generation.clone()),
            after: types.through.clone(),
            limit: 1,
        }))
        .await
        .unwrap(),
        other_type
    );
    for (key, expected) in [(unknown_key, types), (directory(&other), members)] {
        let retained_page = boxed_fixture(|| {
            reader.page(ViewPageRequest {
                view: definition.identity.clone(),
                directory: key,
                generation: Some(plan.generation.clone()),
                after: String::new(),
                limit: 1,
            })
        })
        .await
        .unwrap();
        assert_eq!(retained_page.entries, expected.entries);
        assert_eq!(retained_page.has_more, expected.has_more);
    }
    drop(reader);
    drop(retained);
    owner
        .storage_write(move |store| {
            Box::pin(async move {
                store.item_release_retained(&input).await.map_err(|error| {
                    weft_core::ConnectError::failed_precondition("release daily fixture")
                        .with_source(error)
                })
            })
        })
        .await
        .unwrap();
    drop(views);
    drop(library);
    owner.close().await.unwrap();
}

async fn strict_calendar_fixture() {
    use trove_core::library::views::read::{Selection, ViewRead};
    use weft_core::items::{DateFamily, ItemGroupConstraint, ItemGroupKey, ItemGroupSelector};
    let temp = tempfile::tempdir().unwrap();
    let db = format!("sqlite:{}", temp.path().join("dates.db").display());
    let owner = Owner::open(&db).await.unwrap();
    let library = Library::new(Client::direct(owner.clone()), "dates");
    initialize(&library).await;
    let mut ids = std::collections::BTreeMap::new();
    for (key, first) in [
        ("civil-start", Some("2026-06-01")),
        ("instant-start", Some("2026-05-31T16:00:00Z")),
        ("civil-before", Some("2026-05-31")),
        ("instant-before", Some("2026-05-31T15:59:59.999Z")),
        ("unknown-first", None),
        ("two-sources", Some("2026-05-31")),
    ] {
        let work = fact_properties(&Facts {
            source: Some(source("fixture-work")),
            times: vec![publication("2026-08-31T12:00:00+09:00")],
            ..Default::default()
        })
        .unwrap();
        let artifact = fact_properties(&Facts {
            source: Some(SourceFacts {
                provider: Some("a".into()),
                key: key.into(),
            }),
            times: vec![normalize_time(
                TimeField::FirstImport,
                first.map(|value| TimeInput::Text(value.into())),
                FactOrigin {
                    source_key: key.into(),
                    field: "saved_first_import".into(),
                },
                None,
            )],
            ..Default::default()
        })
        .unwrap();
        let result = library
            .apply(
                format!("create-{key}"),
                None,
                vec![
                    item(key, work, vec![WORK_TYPE.into()], "work"),
                    item(
                        "source A",
                        artifact,
                        vec!["fixture:artifact".into()],
                        "artifact",
                    ),
                ],
            )
            .await
            .unwrap();
        let work = result.created_items["work"].clone();
        ids.insert(key, work.clone());
        library
            .apply(
                format!("link-{key}"),
                None,
                vec![link(
                    "link",
                    &work,
                    &result.created_items["artifact"],
                    presets::ARTIFACT_RELATION,
                    ItemProperties::new(),
                )],
            )
            .await
            .unwrap();
    }
    let b = fact_properties(&Facts {
        source: Some(SourceFacts {
            provider: Some("b".into()),
            key: "source-b".into(),
        }),
        times: vec![normalize_time(
            TimeField::FirstImport,
            Some(TimeInput::Text("2026-06-02".into())),
            FactOrigin {
                source_key: "source-b".into(),
                field: "saved_first_import".into(),
            },
            None,
        )],
        ..Default::default()
    })
    .unwrap();
    let result = library
        .apply(
            "source-b".into(),
            None,
            vec![item("source B", b, vec!["fixture:artifact".into()], "b")],
        )
        .await
        .unwrap();
    library
        .apply(
            "link-b".into(),
            None,
            vec![link(
                "b",
                &ids["two-sources"],
                &result.created_items["b"],
                presets::ARTIFACT_RELATION,
                ItemProperties::new(),
            )],
        )
        .await
        .unwrap();

    let views = library.views().unwrap();
    let definition = presets::date_type();
    let plan = views.open(&definition.identity).await.unwrap();
    let mut selection = Selection {
        query: plan.matching.query.clone(),
        binding: plan.matching.binding.clone(),
        occurrence: plan.matching.occurrence.clone(),
        unit: definition.unit,
        dates: definition.dates,
        minimum_date: definition.minimum_date,
        filter: DateMemberFilter::All,
        generation: plan.generation.clone(),
        groups: Vec::new(),
        date_sources: Vec::new(),
        unit_predicate: ItemPredicate::default(),
    };
    let members = ViewRead::members(&library, selection.clone(), Vec::new(), String::new(), 128)
        .await
        .unwrap();
    assert_eq!(members.entries.len(), 2);
    for row in &members.entries {
        assert_eq!(row.field_used.as_deref(), Some("first_import"));
        if row.item.id == ids["civil-start"] {
            assert_eq!(row.family, Some(DateFamily::Civil));
        } else {
            assert_eq!(row.item.id, ids["instant-start"]);
            assert_eq!(row.family, Some(DateFamily::Instant));
        }
    }
    // Browse fallback never changes the independent strict first-import filter.
    let mut browse = selection.clone();
    browse.minimum_date = None;
    browse.unit_predicate = ItemPredicate::Ids {
        ids: vec![ids["unknown-first"].clone()],
    };
    let fallback = ViewRead::members(&library, browse, Vec::new(), String::new(), 128)
        .await
        .unwrap();
    assert_eq!(fallback.entries[0].field_used.as_deref(), Some("published"));

    let mut enumerated = selection.clone();
    enumerated.filter = DateMemberFilter::Group {
        key: DateGroupKey::Day {
            year: 2026,
            month: 6,
            day: 2,
        },
    };
    let source_groups = ViewRead::groups(
        &library,
        enumerated,
        Grouping::Property {
            source: presets::artifact_dates(),
            path: vec![SOURCE_PROVIDER.into()],
        },
        None,
        ItemSortDirection::Asc,
        String::new(),
        128,
    )
    .await
    .unwrap();
    assert_eq!(source_groups.entries.len(), 1);
    assert_eq!(
        source_groups.entries[0].key,
        GroupValue::Scalar {
            value: ItemScalar::String("b".into())
        }
    );

    // Source B is reduced before strict filtering and grouping. Source A's
    // earlier date cannot exclude B or supply its displayed date.
    selection.groups.push(ItemGroupConstraint {
        selector: ItemGroupSelector::Property {
            source: presets::artifact_dates(),
            path: vec![SOURCE_PROVIDER.into()],
        },
        key: ItemGroupKey::Scalar {
            value: ItemScalar::String("b".into()),
        },
    });
    selection.filter = DateMemberFilter::Group {
        key: DateGroupKey::Day {
            year: 2026,
            month: 6,
            day: 2,
        },
    };
    let groups = ViewRead::groups(
        &library,
        selection.clone(),
        Grouping::Calendar {
            granularity: DateGranularity::Day,
        },
        Some(DateGroupKey::Month {
            year: 2026,
            month: 6,
        }),
        ItemSortDirection::Asc,
        String::new(),
        128,
    )
    .await
    .unwrap();
    assert_eq!(groups.entries.len(), 1);
    assert_eq!(
        groups.entries[0].key,
        GroupValue::Date {
            key: DateGroupKey::Day {
                year: 2026,
                month: 6,
                day: 2
            }
        }
    );
    let mut projected = selection.clone();
    projected.query = ItemQuery {
        scope: ItemQueryScope::All,
        predicate: ItemPredicate::Ids {
            ids: vec![result.created_items["b"].clone()],
        },
        order: Vec::new(),
    };
    projected.unit = DateUnitSelector::RelationPath {
        steps: vec![presets::step(
            presets::ARTIFACT_RELATION,
            ItemRelationDirection::Incoming,
            ItemEdgePredicate::default(),
        )],
    };
    projected.unit_predicate = ItemPredicate::Ids {
        ids: vec![ids["two-sources"].clone()],
    };
    let projected_groups = ViewRead::groups(
        &library,
        projected,
        Grouping::Calendar {
            granularity: DateGranularity::Day,
        },
        Some(DateGroupKey::Month {
            year: 2026,
            month: 6,
        }),
        ItemSortDirection::Asc,
        String::new(),
        128,
    )
    .await
    .unwrap();
    assert_eq!(projected_groups.entries, groups.entries);
    let selected = ViewRead::members(&library, selection, Vec::new(), String::new(), 128)
        .await
        .unwrap();
    assert_eq!(selected.entries.len(), 1);
    assert_eq!(selected.entries[0].item.id, ids["two-sources"]);
    assert_eq!(selected.entries[0].family, Some(DateFamily::Civil));
    drop(views);
    drop(library);
    owner.close().await.unwrap();
}

#[test]
fn source_positions_share_only_the_same_view_namespace_and_exact_parent() {
    use read::{SourceTreePosition, SourceTreeRow};
    let namespace = "00000000-0000-0000-0000-000000000001";
    let root = SourceTreePosition {
        namespace: namespace.into(),
        components: vec!["same title".into()],
    };
    assert!(root.validate_child(None, 256).is_ok());
    let mut child = SourceTreePosition {
        namespace: namespace.into(),
        components: vec!["same title".into(), "leaf".into()],
    };
    assert!(child.validate_child(Some(&root), 256).is_ok());
    child.namespace = "00000000-0000-0000-0000-000000000002".into();
    assert!(child.validate_child(Some(&root), 256).is_err());
    child.namespace = namespace.into();
    child.components.push("skipped".into());
    assert!(child.validate_child(Some(&root), 256).is_err());
    assert!(
        serde_json::from_value::<SourceTreeRow>(serde_json::json!({
            "kind":"file", "position":root, "file":null
        }))
        .is_err()
    );
}

#[test]
fn scalar_names_use_full_eav_hash_and_do_not_conflate_numeric_or_raw_unicode_domains() {
    for value in [
        ItemScalar::Null,
        ItemScalar::Bool(true),
        ItemScalar::Integer(i64::MIN),
        ItemScalar::Unsigned(u64::MAX),
        ItemScalar::Float(-1.5),
        ItemScalar::String("e\u{301}/~🦋".repeat(90)),
    ] {
        let identity = scalar_identity(&value).unwrap();
        assert_eq!(identity.1.len(), 64);
    }
    assert_eq!(
        scalar_identity(&ItemScalar::Integer(1)).unwrap(),
        scalar_identity(&ItemScalar::Unsigned(1)).unwrap()
    );
    assert_eq!(
        scalar_identity(&ItemScalar::Float(-0.0)).unwrap(),
        scalar_identity(&ItemScalar::Float(0.0)).unwrap()
    );
    assert_ne!(
        scalar_identity(&ItemScalar::Integer(1)).unwrap(),
        scalar_identity(&ItemScalar::Float(1.0)).unwrap()
    );
    assert_ne!(
        scalar_identity(&ItemScalar::String("e\u{301}".into())).unwrap(),
        scalar_identity(&ItemScalar::String("é".into())).unwrap()
    );
    assert!(scalar_identity(&ItemScalar::Float(f64::NAN)).is_err());
}

#[test]
fn readable_directory_names_fit_nested_source_paths() {
    let mut path_bytes = 50 + 1 + directory_component("source_").unwrap().len();
    // Synthetic component lengths from the native path-budget regression;
    // the source has eight directories and a six-byte image filename.
    for length in [4, 10, 6, 32, 18, 36, 161, 166] {
        let component = "x".repeat(length);
        let name = directory_component(&component).unwrap();
        assert_eq!(name, component);
        path_bytes += 1 + name.len();
    }
    path_bytes += 1 + "01.jpg".len();
    assert!(path_bytes < 1024, "native path contains {path_bytes} bytes");
}

fn selection_from_plan(plan: &ViewPlan) -> read::Selection {
    read::Selection {
        query: plan.matching.query.clone(),
        binding: plan.matching.binding.clone(),
        occurrence: plan.matching.occurrence.clone(),
        unit: plan.definition.unit.clone(),
        dates: plan.definition.dates.clone(),
        minimum_date: plan.definition.minimum_date.clone(),
        filter: DateMemberFilter::All,
        generation: plan.generation.clone(),
        groups: Vec::new(),
        date_sources: Vec::new(),
        unit_predicate: ItemPredicate::default(),
    }
}

#[tokio::test]
async fn creator_batches_use_role_and_sql_first_per_unit_and_scalar_names_enforce_component_budget()
{
    boxed_fixture(creator_batches_fixture).await;
}

async fn creator_batches_fixture() {
    use read::ViewRead;
    let temp = tempfile::tempdir().unwrap();
    let owner = Owner::open(&format!(
        "sqlite:{}",
        temp.path().join("support.db").display()
    ))
    .await
    .unwrap();
    let library = Library::new(Client::direct(owner.clone()), "support");
    initialize(&library).await;
    let long = "e\u{301}/~🦋".repeat(90);
    let result = library
        .apply(
            "support-records".into(),
            None,
            vec![
                item(
                    "work",
                    [(SOURCE_KEY.into(), serde_json::json!(long))].into(),
                    vec![WORK_TYPE.into()],
                    "work",
                ),
                item(
                    "gallery work",
                    [(SOURCE_KEY.into(), serde_json::json!("é_~🦋".repeat(90)))].into(),
                    vec![WORK_TYPE.into()],
                    "gallery",
                ),
                item(
                    "no creator",
                    ItemProperties::new(),
                    vec![WORK_TYPE.into()],
                    "missing",
                ),
                item(
                    "Alpha",
                    ItemProperties::new(),
                    vec![AUTHOR_TYPE.into()],
                    "a",
                ),
                item("Beta", ItemProperties::new(), vec![AUTHOR_TYPE.into()], "b"),
                item(
                    "Uploader",
                    ItemProperties::new(),
                    vec![AUTHOR_TYPE.into()],
                    "u",
                ),
            ],
        )
        .await
        .unwrap();
    let ids = result.created_items;
    library
        .apply(
            "support-authored".into(),
            None,
            vec![
                link(
                    "a",
                    &ids["a"],
                    &ids["work"],
                    AUTHORED_RELATION,
                    [(ROLE_PROPERTY.into(), serde_json::json!("creator"))].into(),
                ),
                link(
                    "b",
                    &ids["b"],
                    &ids["work"],
                    AUTHORED_RELATION,
                    [(ROLE_PROPERTY.into(), serde_json::json!("creator"))].into(),
                ),
                link(
                    "artist",
                    &ids["a"],
                    &ids["gallery"],
                    AUTHORED_RELATION,
                    [(ROLE_PROPERTY.into(), serde_json::json!("creator"))].into(),
                ),
                link(
                    "u",
                    &ids["u"],
                    &ids["gallery"],
                    AUTHORED_RELATION,
                    [(ROLE_PROPERTY.into(), serde_json::json!("uploader"))].into(),
                ),
            ],
        )
        .await
        .unwrap();
    let (registry, mut definition) = adaptive_view(800, ResultUnit::Work);
    let Operation::Adaptive { flat, .. } = definition.tree.operation else {
        unreachable!()
    };
    let members = *flat;
    definition.tree = Node {
        id: "source-key".into(),
        operation: Operation::Group {
            key: Grouping::Property {
                source: DateSourceSelector::Unit,
                path: vec![SOURCE_KEY.into()],
            },
            direction: ItemSortDirection::Asc,
            next: Box::new(members),
        },
    };
    let views = Views::new(&library, registry, vec![definition.clone()]).unwrap();
    let plan = views.open(&definition.identity).await.unwrap();
    let mut selection = selection_from_plan(&plan);
    let owners = vec![
        (ids["work"].clone(), "creator".into()),
        (ids["gallery"].clone(), "uploader".into()),
        (ids["missing"].clone(), "creator".into()),
    ];
    let names = ViewRead::creator_names(&library, &selection, &owners)
        .await
        .unwrap();
    assert_eq!(
        names[&ids["work"]].as_deref(),
        Some(if ids["a"] < ids["b"] { "Alpha" } else { "Beta" })
    );
    assert_eq!(names[&ids["gallery"]].as_deref(), Some("Uploader"));
    assert_eq!(names[&ids["missing"]], None);
    let Grouping::Relation { steps } = presets::creator_group("creator") else {
        unreachable!()
    };
    selection
        .groups
        .push(weft_core::items::ItemGroupConstraint {
            selector: weft_core::items::ItemGroupSelector::Target { steps },
            key: weft_core::items::ItemGroupKey::Target {
                id: ids["b"].clone(),
            },
        });
    assert_eq!(
        ViewRead::creator_names(&library, &selection, &owners[..1])
            .await
            .unwrap()[&ids["work"]]
            .as_deref(),
        Some("Beta")
    );
    let error = boxed_fixture(|| {
        views.page(ViewPageRequest {
            view: definition.identity.clone(),
            directory: plan.root.clone(),
            generation: Some(plan.generation.clone()),
            after: String::new(),
            limit: 128,
        })
    })
    .await
    .unwrap_err();
    assert_eq!(error.code, weft_core::ErrorCode::ResourceExhausted);
    let error = boxed_fixture(|| {
        views.lookup(ViewLookupRequest {
            view: definition.identity.clone(),
            directory: plan.root.clone(),
            generation: plan.generation.clone(),
            name: directory_component(&long).unwrap(),
        })
    })
    .await
    .unwrap_err();
    assert_eq!(error.code, weft_core::ErrorCode::ResourceExhausted);
    drop(views);
    drop(library);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn retained_plan_pages_lookup_and_properties_survive_live_changes_and_reopen_until_release() {
    boxed_fixture(retained_plan_fixture).await;
}

async fn retained_plan_fixture() {
    let temp = tempfile::tempdir().unwrap();
    let db = format!("sqlite:{}", temp.path().join("retained.db").display());
    let owner = Owner::open(&db).await.unwrap();
    let library = Library::new(Client::direct(owner.clone()), "retained");
    initialize(&library).await;
    let created = library
        .apply(
            "retained-records".into(),
            None,
            vec![
                item(
                    "alpha",
                    [(SOURCE_PROVIDER.into(), serde_json::json!("fixture"))].into(),
                    vec![WORK_TYPE.into()],
                    "a",
                ),
                item(
                    "beta",
                    [(SOURCE_PROVIDER.into(), serde_json::json!("fixture"))].into(),
                    vec![WORK_TYPE.into()],
                    "b",
                ),
            ],
        )
        .await
        .unwrap();
    let (registry, definition) = adaptive_view(800, ResultUnit::Work);
    let views = Views::new(&library, registry.clone(), vec![definition.clone()]).unwrap();
    let plan = views.open(&definition.identity).await.unwrap();
    let space = library.space();
    let input = owner
        .storage_write(move |store| {
            Box::pin(async move {
                store
                    .item_retain_current(&space, "fixture-view-generation")
                    .await
                    .map_err(|_| weft_core::ConnectError::failed_precondition("retain fixture"))
            })
        })
        .await
        .unwrap();
    let saved = RetainedViewPlan::new(plan.clone(), input.clone()).unwrap();
    let retained = RetainedView::new(owner.clone(), saved.clone()).unwrap();
    let reader = retained.views().unwrap();
    let request = ViewPageRequest {
        view: definition.identity.clone(),
        directory: plan.root.clone(),
        generation: Some(plan.generation.clone()),
        after: String::new(),
        limit: 1,
    };
    let first = boxed_fixture(|| reader.page(request.clone()))
        .await
        .unwrap();
    let mutation = library
        .apply(
            "retained-live-rename".into(),
            None,
            vec![
                ItemMutation::SetTitle {
                    item: ItemRef::Id(created.created_items["a"].clone()),
                    title: "changed".into(),
                },
                ItemMutation::SetProperty {
                    item: ItemRef::Id(created.created_items["a"].clone()),
                    key: SOURCE_PROVIDER.into(),
                    value: Some(serde_json::json!("changed-provider")),
                },
            ],
        )
        .await;
    mutation.unwrap();
    assert!(boxed_fixture(|| views.page(request.clone())).await.is_err());
    let child = directory(&first.entries[0]);
    let empty_child = boxed_fixture(|| {
        reader.page(ViewPageRequest {
            directory: child,
            ..request.clone()
        })
    })
    .await
    .unwrap();
    assert!(empty_child.entries.is_empty());
    assert_eq!(retained.saved().input.retention_id, input.retention_id);
    assert_eq!(
        boxed_fixture(|| reader.page(request.clone()))
            .await
            .unwrap(),
        first
    );
    assert_eq!(
        boxed_fixture(|| reader.lookup(ViewLookupRequest {
            view: definition.identity.clone(),
            directory: plan.root.clone(),
            generation: plan.generation.clone(),
            name: first.entries[0].name.clone()
        }))
        .await
        .unwrap()
        .entry,
        Some(first.entries[0].clone())
    );
    let mut next = request.clone();
    next.after = first.through.clone();
    assert!(
        boxed_fixture(|| reader.page(next.clone()))
            .await
            .unwrap()
            .entries[0]
            .name
            .starts_with("beta")
    );
    let saved = RetainedViewPlan::from_json(&serde_json::to_vec(&saved).unwrap()).unwrap();
    drop(reader);
    drop(retained);
    drop(views);
    drop(library);
    owner.close().await.unwrap();
    let reopened = Owner::open(&db).await.unwrap();
    let retained = RetainedView::new(reopened.clone(), saved).unwrap();
    let reader = retained.views().unwrap();
    assert_eq!(
        boxed_fixture(|| reader.page(request.clone()))
            .await
            .unwrap(),
        first
    );
    assert!(
        boxed_fixture(|| reader.page(next)).await.unwrap().entries[0]
            .name
            .starts_with("beta")
    );
    reopened
        .storage_write(move |store| {
            Box::pin(async move {
                store
                    .item_release_retained(&input)
                    .await
                    .map_err(|_| weft_core::ConnectError::failed_precondition("release fixture"))
            })
        })
        .await
        .unwrap();
    assert!(boxed_fixture(|| reader.page(request)).await.is_err());
    drop(reader);
    drop(retained);
    reopened.close().await.unwrap();
}

#[tokio::test]
async fn date_type_names_work_with_source_publication_creator_and_complete_role_policy() {
    boxed_fixture(date_type_work_names_fixture).await;
}

async fn date_type_work_names_fixture() {
    let temp = tempfile::tempdir().unwrap();
    let owner = Owner::open(&format!(
        "sqlite:{}",
        temp.path().join("work-name.db").display()
    ))
    .await
    .unwrap();
    let library = Library::new(Client::direct(owner.clone()), "work-name");
    initialize(&library).await;
    let work_props = fact_properties(&Facts {
        source: Some(SourceFacts {
            provider: Some("beta".into()),
            key: "work".into(),
        }),
        times: vec![normalize_time(
            TimeField::Published,
            Some(TimeInput::Text("2023-11-26T12:00:00+08:00".into())),
            FactOrigin {
                source_key: "work".into(),
                field: "published_at".into(),
            },
            None,
        )],
        ..Default::default()
    })
    .unwrap();
    let artifact_props = fact_properties(&Facts {
        source: Some(SourceFacts {
            provider: Some("beta".into()),
            key: "artifact".into(),
        }),
        times: vec![normalize_time(
            TimeField::FirstImport,
            Some(TimeInput::Text("2026-08-31".into())),
            FactOrigin {
                source_key: "artifact".into(),
                field: "first_imported_at".into(),
            },
            None,
        )],
        ..Default::default()
    })
    .unwrap();
    let records = library
        .apply(
            "work-name-records".into(),
            None,
            vec![
                item("标题", work_props, vec![WORK_TYPE.into()], "work"),
                item(
                    "作者",
                    ItemProperties::new(),
                    vec![AUTHOR_TYPE.into()],
                    "creator",
                ),
                item(
                    "asset",
                    artifact_props,
                    vec!["fixture:artifact".into()],
                    "artifact",
                ),
                ItemMutation::Create {
                    temp_id: "file".into(),
                    kind: ItemContentKind::File,
                    types: Vec::new(),
                    title: "bytes".into(),
                    properties: ItemProperties::new(),
                    file: Some(ItemFile {
                        hash: "cd".repeat(32),
                        size: 2,
                        media_type: "application/octet-stream".into(),
                    }),
                },
            ],
        )
        .await
        .unwrap();
    let ids = records.created_items;
    let mut relations = vec![
        link(
            "artifact",
            &ids["work"],
            &ids["artifact"],
            presets::ARTIFACT_RELATION,
            ItemProperties::new(),
        ),
        link(
            "creator",
            &ids["creator"],
            &ids["work"],
            AUTHORED_RELATION,
            [(ROLE_PROPERTY.into(), serde_json::json!("creator"))].into(),
        ),
    ];
    for (key, role, ordinal, original) in [
        ("first", MediaRole::Primary, Some(1), "page.jpg"),
        ("second", MediaRole::Primary, Some(2), "page.jpg"),
        ("attachment", MediaRole::Attachment, None, "附件.zip"),
        ("cover", MediaRole::Cover, None, "cover.jpg"),
    ] {
        let props = fact_properties(&Facts {
            source: Some(SourceFacts {
                provider: Some("beta".into()),
                key: key.into(),
            }),
            media: Some(MediaFacts {
                kind: MediaKind::Image,
                mime: Some("image/jpeg".into()),
                role,
                display_unit_ref: Some(ids["work"].clone()),
                page_ordinal: ordinal,
            }),
            presentation: Some(PresentationFacts {
                original_name: Some(original.into()),
                artifact_ref: Some(ids["artifact"].clone()),
                ..Default::default()
            }),
            ..Default::default()
        })
        .unwrap();
        relations.push(link(
            key,
            &ids["artifact"],
            &ids["file"],
            presets::FILE_RELATION,
            props,
        ));
    }
    library
        .apply("work-name-links".into(), None, relations)
        .await
        .unwrap();
    let views = library.views_with_providers(&test_providers()).unwrap();
    let plan = views
        .open(&ViewRef {
            id: presets::DATE_TYPE_VIEW.into(),
            version: presets::VIEW_VERSION,
        })
        .await
        .unwrap();
    let days = page(&views, &plan, plan.root.clone(), String::new(), 128).await;
    assert_eq!(days.entries.len(), 1);
    assert_eq!(days.entries[0].name, "2026-08-31");
    let types = page(
        &views,
        &plan,
        directory(&days.entries[0]),
        String::new(),
        128,
    )
    .await;
    let other = directory(
        types
            .entries
            .iter()
            .find(|entry| entry.name == "other")
            .unwrap(),
    );
    let works = page(&views, &plan, other.clone(), String::new(), 128).await;
    assert_eq!(works.entries.len(), 1);
    assert!(
        works.entries[0]
            .name
            .starts_with("bt 23-11-26 12:00 作者 标题")
    );
    assert_eq!(
        boxed_fixture(|| views.lookup(ViewLookupRequest {
            view: plan.definition.identity.clone(),
            directory: other,
            generation: plan.generation.clone(),
            name: works.entries[0].name.clone()
        }))
        .await
        .unwrap()
        .entry
        .as_ref(),
        Some(&works.entries[0])
    );
    let files = page(
        &views,
        &plan,
        directory(&works.entries[0]),
        String::new(),
        128,
    )
    .await;
    assert_eq!(files.entries.len(), 3);
    assert_eq!(files.entries[0].name, "0001.jpg");
    assert_eq!(files.entries[1].name, "0002.jpg");
    assert_eq!(files.entries[2].name, "附件.zip");
    assert!(files.entries.iter().all(|entry| matches!(&entry.identity, EntryIdentity::Representation { work, file, .. } if work == &ids["work"] && file == &ids["file"])));
    drop(views);
    drop(library);
    owner.close().await.unwrap();
}
