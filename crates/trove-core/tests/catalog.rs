#![cfg(not(target_arch = "wasm32"))]

use trove_core::library::{Library, catalog::*};
use weft_core::{
    ErrorCode,
    client::Client,
    items::{
        DIRECTORY_RELATION, DIRECTORY_TYPE, ItemContentKind, ItemEdgePredicate, ItemFile,
        ItemFilter, ItemMutation, ItemOrderTarget, ItemPredicate, ItemPropertyDefinition,
        ItemPropertyFilter, ItemPropertyMutation, ItemPropertyOperator, ItemPropertyValue,
        ItemQuery, ItemQueryDepth, ItemQueryOrder, ItemQueryScope, ItemRef, ItemRelationDirection,
        ItemRelationFilter, ItemRelationMatch, ItemScalar, ItemSchemaCardinality,
        ItemSchemaValueType, ItemSortDirection, ItemTypeDefinition, PROPERTY_SCHEMA_TYPE,
        SCHEMA_DEFINITION_PROPERTY, TYPE_SCHEMA_TYPE,
    },
    service::Owner,
};

fn record(type_id: &str, title: &str, external: &str) -> Record {
    Record {
        type_id: type_id.into(),
        title: title.into(),
        external_id: Some(ExternalId {
            namespace: "fixture.public".into(),
            value: external.into(),
        }),
        properties: Default::default(),
    }
}

fn assertion(source: &str, confirmed: bool, role: Option<&str>) -> Assertion {
    Assertion {
        source: source.into(),
        confirmed,
        role: role.map(str::to_owned),
        properties: Default::default(),
    }
}

fn query(scope: ItemQueryScope, type_id: &str) -> ItemQuery {
    ItemQuery {
        scope,
        predicate: ItemFilter {
            types: vec![type_id.into()],
            properties: Vec::new(),
        }
        .into(),
        order: Vec::new(),
    }
}

fn property(name: &str, value: ItemScalar) -> ItemPropertyFilter {
    ItemPropertyFilter {
        path: vec![name.into()],
        operator: ItemPropertyOperator::Eq,
        value,
    }
}

async fn work_ids(library: &Library, query: ItemQuery, limit: u32) -> Vec<String> {
    let mut after = String::new();
    let mut ids = Vec::new();
    for _ in 0..32 {
        let page = library
            .catalog()
            .works(query.clone(), after.clone(), limit)
            .await
            .unwrap();
        assert!(page.entries.iter().all(|entry| entry.edge.is_none()));
        ids.extend(page.entries.into_iter().map(|entry| entry.item.id));
        if !page.has_more {
            return ids;
        }
        assert_ne!(page.through, after);
        after = page.through;
    }
    panic!("fixture pagination did not terminate");
}

#[tokio::test]
async fn catalog_round_trip_keeps_sources_roles_and_directory_views_separate() {
    let temp = tempfile::tempdir().unwrap();
    let database = format!("sqlite:{}", temp.path().join("catalog.db").display());
    let owner = Owner::open(&database).await.unwrap();
    let client = Client::direct(owner.clone());
    let library = Library::new(client.clone(), "catalog-test");
    let catalog = library.catalog();
    let initialized = catalog.initialize().await.unwrap();
    // The receipt preserves the 82 base Catalog v4 IDs. The state also includes
    // ten directory, subscription and enrichment declarations, 40 similarity
    // declarations and three work reference properties.
    assert_eq!(initialized.created_items.len(), 82);
    assert_eq!(
        initialized.created_items,
        schema().created_items(library.space()).unwrap()
    );
    assert_eq!(initialized.state.item_count, 135);
    assert!(schema::similarity_schema_installed(&library).await.unwrap());
    let registered_types = library
        .query(
            query(ItemQueryScope::All, TYPE_SCHEMA_TYPE),
            String::new(),
            128,
        )
        .await
        .unwrap();
    assert_eq!(registered_types.entries.len(), 17);
    assert!(!registered_types.has_more);
    let mut type_names = std::collections::BTreeSet::new();
    for entry in registered_types.entries {
        let item = library.get(entry.item.id).await.unwrap();
        let definition: ItemTypeDefinition =
            serde_json::from_value(item.properties[SCHEMA_DEFINITION_PROPERTY].clone()).unwrap();
        type_names.insert(definition.name);
    }
    assert_eq!(
        type_names,
        [
            CATALOG_TYPE,
            PERSON_TYPE,
            PUBLIC_IDENTITY_TYPE,
            AUTHOR_TYPE,
            COLLECTION_TYPE,
            SUBSCRIPTION_TYPE,
            "trove:media_metadata_revision",
            WORK_TYPE,
            WORK_BODY_TYPE,
            ARTIFACT_TYPE,
            FILE_TYPE,
            SOURCE_LOCATION_TYPE,
            TAG_TYPE,
            SIMILARITY_CLUSTER_TYPE,
            SIMILARITY_IGNORE_TYPE,
            SIMILARITY_CANONICALIZE_TYPE,
            DIRECTORY_TYPE
        ]
        .map(str::to_owned)
        .into_iter()
        .collect()
    );
    let registered_properties = library
        .query(
            query(ItemQueryScope::All, PROPERTY_SCHEMA_TYPE),
            String::new(),
            128,
        )
        .await
        .unwrap();
    assert!(!registered_properties.has_more);
    let mut property_names = std::collections::BTreeSet::new();
    for entry in registered_properties.entries {
        let item = library.get(entry.item.id).await.unwrap();
        let definition: ItemPropertyDefinition =
            serde_json::from_value(item.properties[SCHEMA_DEFINITION_PROPERTY].clone()).unwrap();
        assert_eq!(
            definition.value_index,
            !matches!(
                definition.name.as_str(),
                facts::DATE_FACTS
                    | facts::EXT_PROPERTY
                    | facts::SUMMARY_PROPERTY
                    | facts::BODY_FORMAT_PROPERTY
                    | facts::USER_NOTE_PROPERTY
                    | facts::LOCKED_FIELDS_PROPERTY
                    | "trove:media_title_origin"
                    | "trove:media_summary_origin"
                    | "trove:media_metadata_changes"
                    | facts::MOVED_FROM_BINDINGS_PROPERTY
                    | facts::MEDIA_VPDQ_SUMMARY
                    | facts::SIM_OVERLAP_MS
                    | facts::SIM_MATCH_NOTE
                    | facts::SIM_CANONICALIZE_RECEIPT
                    | projection::WORK_REFERENCES_PROPERTY
                    | SUBSCRIPTION_CONFIG_PROPERTY
            )
        );
        if matches!(
            definition.name.as_str(),
            SUBSCRIPTION_CONFIG_PROPERTY
                | projection::WORK_REFERENCES_PROPERTY
                | "trove:media_title_origin"
                | "trove:media_summary_origin"
        ) {
            assert_eq!(definition.value_type, ItemSchemaValueType::Object);
            assert_eq!(definition.cardinality, ItemSchemaCardinality::One);
        }
        if matches!(
            definition.name.as_str(),
            projection::PENDING_REPLY_PROPERTY
                | projection::PENDING_QUOTE_PROPERTY
                | "trove:media_metadata_changes"
                | "trove:media_metadata_command"
        ) {
            assert_eq!(definition.value_type, ItemSchemaValueType::String);
            assert_eq!(definition.cardinality, ItemSchemaCardinality::One);
        }
        if matches!(
            definition.name.as_str(),
            facts::SOURCE_DIR_COMPONENTS
                | facts::ALIASES_PROPERTY
                | facts::LOCKED_FIELDS_PROPERTY
                | facts::MOVED_FROM_BINDINGS_PROPERTY
        ) {
            assert_eq!(definition.value_type, ItemSchemaValueType::String);
            assert_eq!(definition.cardinality, ItemSchemaCardinality::Many);
        }
        property_names.insert(definition.name);
    }
    let similarity_properties = [
        media_similarity(),
        media_similarity_v2(),
        media_similarity_v3(),
    ]
    .into_iter()
    .flat_map(|set| set.mutations().unwrap())
    .filter_map(|mutation| match mutation {
        ItemMutation::Create { types, title, .. } if types == [PROPERTY_SCHEMA_TYPE] => Some(title),
        _ => None,
    });
    assert_eq!(
        property_names,
        [
            EXTERNAL_ID_PROPERTY,
            SUBSCRIPTION_CONFIG_PROPERTY,
            "trove:media_title_origin",
            "trove:media_summary_origin",
            "trove:media_metadata_command",
            "trove:media_metadata_changes",
            SOURCE_PROPERTY,
            CONFIRMED_PROPERTY,
            ROLE_PROPERTY,
            RELATION_KIND_PROPERTY,
            facts::TAG_SCOPE_REF,
            facts::PROVIDER_TAG_REF,
            facts::PROVIDER_TAG_KEY,
            facts::SOURCE_PROVIDER,
            facts::SOURCE_KEY,
            facts::SOURCE_URL,
            facts::SOURCE_HOST,
            facts::SOURCE_ROOT_ID,
            facts::SOURCE_PARENT_DIR,
            facts::SOURCE_REL_PATH,
            facts::SOURCE_DIR_COMPONENTS,
            facts::MEDIA_KIND,
            facts::MEDIA_MIME,
            facts::MEDIA_ROLE,
            facts::DISPLAY_UNIT_REF,
            facts::PAGE_ORDINAL,
            facts::WIDTH,
            facts::HEIGHT,
            facts::DURATION_MS,
            facts::RATING100,
            facts::VARIANT_KEY,
            facts::IS_PREFERRED,
            facts::ALIASES_PROPERTY,
            facts::IS_PAID,
            facts::VISIBILITY,
            facts::EXT_PROPERTY,
            facts::SUMMARY_PROPERTY,
            facts::BODY_FORMAT_PROPERTY,
            facts::USER_NOTE_PROPERTY,
            facts::LOCKED_FIELDS_PROPERTY,
            facts::MOVED_FROM_BINDINGS_PROPERTY,
            facts::DATE_FACTS,
            facts::PRESENTATION_FACTS,
            projection::WORK_REFERENCES_PROPERTY,
            projection::PENDING_REPLY_PROPERTY,
            projection::PENDING_QUOTE_PROPERTY,
        ]
        .into_iter()
        .chain(
            facts::TimeField::ALL
                .into_iter()
                .flat_map(|field| [field.property(), field.civil_property()])
        )
        .map(str::to_owned)
        .chain(similarity_properties)
        .collect()
    );
    let retry = catalog.initialize().await.unwrap();
    assert!(retry.receipt.duplicate);
    assert_eq!(retry.created_items, initialized.created_items);
    assert!(
        library
            .children(None, String::new(), 128)
            .await
            .unwrap()
            .entries
            .is_empty()
    );

    let records = vec![
        ("person", record(PERSON_TYPE, "Person", "person-1")),
        (
            "identity",
            record(PUBLIC_IDENTITY_TYPE, "Public author", "account-1"),
        ),
        ("first", record(WORK_TYPE, "First work", "work-1")),
        (
            "first-artifact",
            record(ARTIFACT_TYPE, "First media", "artifact-1"),
        ),
        ("second", record(WORK_TYPE, "Second work", "work-2")),
        ("unrelated", record(WORK_TYPE, "Different role", "work-3")),
        ("tag", record(TAG_TYPE, "Portrait", "tag-1")),
        ("parent-tag", record(TAG_TYPE, "Art", "tag-2")),
        ("alias", record(TAG_TYPE, "Portrait alias", "tag-3")),
    ];
    let mut mutations = records
        .into_iter()
        .map(|(temp, value)| record_mutation(temp.into(), value).unwrap())
        .collect::<Vec<_>>();
    mutations.extend([
        ItemMutation::Create {
            temp_id: "folder".into(),
            kind: ItemContentKind::Metadata,
            types: vec![DIRECTORY_TYPE.into()],
            title: "Files".into(),
            properties: Default::default(),
            file: None,
        },
        ItemMutation::Create {
            temp_id: "file".into(),
            kind: ItemContentKind::File,
            types: vec![FILE_TYPE.into()],
            title: "work.bin".into(),
            properties: Default::default(),
            file: Some(ItemFile {
                hash: "a".repeat(64),
                size: 0,
                media_type: "application/octet-stream".into(),
            }),
        },
        ItemMutation::Link {
            temp_id: "directory".into(),
            parent: ItemRef::Temp("folder".into()),
            child: ItemRef::Temp("file".into()),
            relation: DIRECTORY_RELATION.into(),
            types: Vec::new(),
            name: "work.bin".into(),
            order: ItemOrderTarget::End,
            properties: Default::default(),
        },
    ]);
    for (temp, relation, source, target, origin, confirmed, role) in [
        (
            "identity-edge",
            PERSON_IDENTITY_RELATION,
            "person",
            "identity",
            "curation",
            true,
            None,
        ),
        (
            "person-work",
            AUTHORED_RELATION,
            "person",
            "first",
            "curation",
            true,
            Some("author"),
        ),
        (
            "different-role",
            AUTHORED_RELATION,
            "identity",
            "unrelated",
            "site-a",
            true,
            Some("translator"),
        ),
        (
            "source-a",
            AUTHORED_RELATION,
            "identity",
            "first",
            "site-a",
            false,
            Some("author"),
        ),
        (
            "source-b",
            AUTHORED_RELATION,
            "identity",
            "first",
            "site-b",
            true,
            Some("author"),
        ),
        (
            "second-work",
            AUTHORED_RELATION,
            "identity",
            "second",
            "site-a",
            true,
            Some("author"),
        ),
        (
            "work-artifact",
            WORK_ARTIFACT_RELATION,
            "first",
            "first-artifact",
            "site-a",
            true,
            None,
        ),
        (
            "artifact-file",
            ARTIFACT_FILE_RELATION,
            "first-artifact",
            "file",
            "site-a",
            true,
            None,
        ),
        (
            "first-tag",
            WORK_TAG_RELATION,
            "first",
            "tag",
            "curation",
            true,
            None,
        ),
        (
            "second-tag",
            WORK_TAG_RELATION,
            "second",
            "tag",
            "curation",
            true,
            None,
        ),
        (
            "first-tag-source-b",
            WORK_TAG_RELATION,
            "first",
            "tag",
            "site-b",
            false,
            None,
        ),
        (
            "tag-parent",
            TAG_PARENT_RELATION,
            "tag",
            "parent-tag",
            "curation",
            true,
            None,
        ),
        (
            "tag-alias",
            TAG_ALIAS_RELATION,
            "alias",
            "tag",
            "curation",
            false,
            None,
        ),
    ] {
        mutations.push(
            assertion_mutation(
                temp.into(),
                relation.into(),
                ItemRef::Temp(source.into()),
                ItemRef::Temp(target.into()),
                assertion(origin, confirmed, role),
            )
            .unwrap(),
        );
    }
    let created = library
        .apply("seed-catalog".into(), None, mutations.clone())
        .await
        .unwrap();
    let retried = library
        .apply("seed-catalog".into(), None, mutations)
        .await
        .unwrap();
    assert!(retried.receipt.duplicate);
    assert_eq!(created.created_items, retried.created_items);
    assert_eq!(created.created_edges, retried.created_edges);
    let id = |key: &str| created.created_items[key].clone();
    let identity = catalog.get(id("identity")).await.unwrap();
    assert_eq!(identity.summary.kind, ItemContentKind::Metadata);
    assert!(identity.summary.types.contains(&AUTHOR_TYPE.into()));
    assert!(identity.body_ref.is_none());

    let found = catalog
        .lookup(
            Some(PUBLIC_IDENTITY_TYPE.into()),
            ExternalId {
                namespace: "fixture.public".into(),
                value: "account-1".into(),
            },
            String::new(),
            1,
        )
        .await
        .unwrap();
    assert_eq!(found.entries.len(), 1);
    assert_eq!(found.entries[0].item.id, id("identity"));
    assert!(
        catalog
            .lookup(
                None,
                ExternalId {
                    namespace: "other-site".into(),
                    value: "account-1".into(),
                },
                String::new(),
                1
            )
            .await
            .unwrap()
            .entries
            .is_empty()
    );

    // Role filtering and deduplication both happen before LIMIT. UUIDs determine default order.
    let mut expected_works = [id("first"), id("second")];
    expected_works.sort();
    let first = catalog
        .works_by_author(id("identity"), Some("author".into()), String::new(), 1)
        .await
        .unwrap();
    assert_eq!(first.entries.len(), 1);
    assert!(first.has_more);
    assert_eq!(first.entries[0].item.id, expected_works[0]);
    assert!(first.entries[0].edge.is_none());
    let second = catalog
        .works_by_author(id("identity"), Some("author".into()), first.through, 128)
        .await
        .unwrap();
    assert_eq!(second.entries.len(), 1);
    assert_eq!(second.entries[0].item.id, expected_works[1]);
    assert!(second.entries[0].edge.is_none());
    assert!(!second.has_more);

    // Explicit Children still exposes every source's assertion and replicated edge order.
    let mut assertions_query = query(
        ItemQueryScope::Children {
            parent: id("identity"),
            relation: AUTHORED_RELATION.into(),
        },
        WORK_TYPE,
    );
    assertions_query.predicate = ItemPredicate::And {
        predicates: vec![
            assertions_query.predicate,
            ItemPredicate::ScopeEdge {
                predicate: ItemFilter {
                    types: Vec::new(),
                    properties: vec![property(ROLE_PROPERTY, ItemScalar::String("author".into()))],
                }
                .into(),
            },
        ],
    };
    let assertions = library
        .query(assertions_query.clone(), String::new(), 128)
        .await
        .unwrap();
    assert_eq!(assertions.entries.len(), 3);
    assert_eq!(assertions.entries[0].item.id, id("first"));
    assert_eq!(
        assertions.entries[0].edge.as_ref().unwrap().id,
        created.created_edges["source-a"]
    );
    assert_eq!(
        assertions.entries[0].edge.as_ref().unwrap().properties[CONFIRMED_PROPERTY],
        false
    );
    assert_eq!(assertions.entries[1].item.id, id("first"));
    assert_eq!(
        assertions.entries[1].edge.as_ref().unwrap().properties[SOURCE_PROPERTY],
        "site-b"
    );
    assert_eq!(
        assertions.entries[1].edge.as_ref().unwrap().properties[CONFIRMED_PROPERTY],
        true
    );
    assert_eq!(assertions.entries[2].item.id, id("second"));
    let authors = library
        .query(
            query(
                ItemQueryScope::Parents {
                    child: id("first"),
                    relation: AUTHORED_RELATION.into(),
                },
                AUTHOR_TYPE,
            ),
            String::new(),
            128,
        )
        .await
        .unwrap();
    assert_eq!(authors.entries.len(), 3);
    assert!(authors.entries.iter().all(|entry| entry.edge.is_some()));
    assert!(
        authors
            .entries
            .iter()
            .any(|entry| entry.item.id == id("person"))
    );

    let tagged = catalog
        .works_by_tag(id("tag"), String::new(), 1)
        .await
        .unwrap();
    assert!(tagged.has_more);
    let next = catalog
        .works_by_tag(id("tag"), tagged.through, 1)
        .await
        .unwrap();
    assert!(!next.has_more);
    assert_ne!(tagged.entries[0].item.id, next.entries[0].item.id);
    assert!(tagged.entries[0].edge.is_none());
    assert!(next.entries[0].edge.is_none());
    let tag_assertions = library
        .query(
            query(
                ItemQueryScope::Parents {
                    child: id("tag"),
                    relation: WORK_TAG_RELATION.into(),
                },
                WORK_TYPE,
            ),
            String::new(),
            128,
        )
        .await
        .unwrap();
    assert_eq!(tag_assertions.entries.len(), 3);
    assert!(
        tag_assertions
            .entries
            .iter()
            .all(|entry| entry.edge.is_some())
    );
    for tag in ["parent-tag", "alias"] {
        assert!(
            catalog
                .works_by_tag(id(tag), String::new(), 128)
                .await
                .unwrap()
                .entries
                .is_empty()
        );
    }
    for (source, relation, target) in [
        ("tag", TAG_PARENT_RELATION, "parent-tag"),
        ("alias", TAG_ALIAS_RELATION, "tag"),
    ] {
        let related = library
            .query(
                query(
                    ItemQueryScope::Children {
                        parent: id(source),
                        relation: relation.into(),
                    },
                    TAG_TYPE,
                ),
                String::new(),
                1,
            )
            .await
            .unwrap();
        assert_eq!(related.entries[0].item.id, id(target));
    }

    let roots = library.children(None, String::new(), 128).await.unwrap();
    assert_eq!(roots.entries.len(), 1);
    assert_eq!(roots.entries[0].item.id, id("folder"));
    let parents = library
        .parents(id("file"), String::new(), 128)
        .await
        .unwrap();
    assert_eq!(parents.entries.len(), 1);
    assert_eq!(parents.entries[0].item.id, id("folder"));
    assert_eq!(
        library
            .children(Some(id("folder")), String::new(), 128)
            .await
            .unwrap()
            .entries
            .len(),
        1
    );

    library
        .apply(
            "confirm-source-a".into(),
            None,
            vec![ItemMutation::EditEdgeProperties {
                edge_id: created.created_edges["source-a"].clone(),
                mutations: vec![ItemPropertyMutation::MapSet {
                    path: Vec::new(),
                    key: CONFIRMED_PROPERTY.into(),
                    value: ItemPropertyValue::Json(true.into()),
                }],
            }],
        )
        .await
        .unwrap();
    let mut filtered = query(
        ItemQueryScope::Children {
            parent: id("identity"),
            relation: AUTHORED_RELATION.into(),
        },
        WORK_TYPE,
    );
    let edge_properties = vec![
        ItemPropertyFilter {
            path: vec![SOURCE_PROPERTY.into()],
            operator: ItemPropertyOperator::Eq,
            value: ItemScalar::String("site-a".into()),
        },
        ItemPropertyFilter {
            path: vec![CONFIRMED_PROPERTY.into()],
            operator: ItemPropertyOperator::Eq,
            value: ItemScalar::Bool(true),
        },
    ];
    filtered.predicate = ItemPredicate::And {
        predicates: vec![
            filtered.predicate,
            ItemPredicate::ScopeEdge {
                predicate: ItemFilter {
                    types: Vec::new(),
                    properties: edge_properties,
                }
                .into(),
            },
        ],
    };
    assert_eq!(
        library
            .query(filtered, String::new(), 128)
            .await
            .unwrap()
            .entries
            .len(),
        3
    );

    library
        .apply(
            "unlink-source-a".into(),
            None,
            vec![ItemMutation::Unlink {
                edge_id: created.created_edges["source-a"].clone(),
            }],
        )
        .await
        .unwrap();
    let remaining = catalog
        .works_by_author(id("identity"), Some("author".into()), String::new(), 128)
        .await
        .unwrap();
    assert_eq!(remaining.entries.len(), 2);
    assert!(remaining.entries.iter().all(|entry| entry.edge.is_none()));
    let remaining_assertions = library
        .query(assertions_query.clone(), String::new(), 128)
        .await
        .unwrap();
    assert_eq!(remaining_assertions.entries.len(), 2);
    assert!(
        remaining_assertions
            .entries
            .iter()
            .any(|entry| entry.edge.as_ref().unwrap().id == created.created_edges["source-b"])
    );
    library
        .apply(
            "restore-source-a".into(),
            None,
            vec![ItemMutation::RestoreEdge {
                edge_id: created.created_edges["source-a"].clone(),
            }],
        )
        .await
        .unwrap();
    library
        .apply(
            "delete-work".into(),
            None,
            vec![ItemMutation::Delete {
                item: ItemRef::Id(id("first")),
            }],
        )
        .await
        .unwrap();
    assert_eq!(
        catalog
            .works_by_author(id("identity"), Some("author".into()), String::new(), 128)
            .await
            .unwrap()
            .entries
            .len(),
        1
    );
    library
        .apply(
            "restore-work".into(),
            None,
            vec![ItemMutation::Restore {
                item: ItemRef::Id(id("first")),
            }],
        )
        .await
        .unwrap();
    assert!(
        library
            .schema_issues(String::new(), 128)
            .await
            .unwrap()
            .entries
            .is_empty()
    );
    client.close().await;
    owner.close().await.unwrap();

    let reopened = Owner::open(&database).await.unwrap();
    let reader = Client::direct(reopened.clone());
    let library = Library::new(reader.clone(), "catalog-test");
    let recovered = library
        .catalog()
        .works_by_author(id("identity"), Some("author".into()), String::new(), 128)
        .await
        .unwrap();
    assert_eq!(recovered.entries.len(), 2);
    assert!(recovered.entries.iter().all(|entry| entry.edge.is_none()));
    let recovered_assertions = library
        .query(assertions_query, String::new(), 128)
        .await
        .unwrap();
    assert_eq!(recovered_assertions.entries.len(), 3);
    assert_eq!(
        recovered_assertions.entries[0].edge.as_ref().unwrap().id,
        created.created_edges["source-a"]
    );
    assert_eq!(
        recovered_assertions.entries[0]
            .edge
            .as_ref()
            .unwrap()
            .properties[CONFIRMED_PROPERTY],
        true
    );
    assert_eq!(
        library
            .catalog()
            .get(id("first"))
            .await
            .unwrap()
            .summary
            .title,
        "First work"
    );
    assert_eq!(
        library
            .children(None, String::new(), 128)
            .await
            .unwrap()
            .entries
            .len(),
        1
    );
    assert!(
        library
            .catalog()
            .initialize()
            .await
            .unwrap()
            .receipt
            .duplicate
    );
    reader.close().await;
    reopened.close().await.unwrap();
}

#[tokio::test]
async fn unique_work_query_combines_scope_relations_properties_and_stable_order() {
    const RATING: &str = "catalog-test:rating";
    const PUBLISHED: &str = "catalog-test:published";
    const LARGE_TIME: i64 = 9_007_199_254_740_995;

    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let client = Client::direct(owner.clone());
    let library = Library::new(client.clone(), "combined-works");
    let catalog = library.catalog();
    catalog.initialize().await.unwrap();
    let mut mutations = Vec::new();
    for (name, cardinality) in [
        (RATING, ItemSchemaCardinality::One),
        (PUBLISHED, ItemSchemaCardinality::Many),
    ] {
        mutations.push(ItemMutation::Create {
            temp_id: name.into(),
            kind: ItemContentKind::Metadata,
            types: vec![PROPERTY_SCHEMA_TYPE.into()],
            title: name.into(),
            properties: [(
                SCHEMA_DEFINITION_PROPERTY.into(),
                serde_json::to_value(ItemPropertyDefinition {
                    name: name.into(),
                    value_type: ItemSchemaValueType::Integer,
                    cardinality,
                    ref_types: Vec::new(),
                    value_index: true,
                })
                .unwrap(),
            )]
            .into(),
            file: None,
        });
    }
    for (name, type_id) in [
        ("author", PUBLIC_IDENTITY_TYPE),
        ("red", TAG_TYPE),
        ("blue", TAG_TYPE),
        ("blocked", TAG_TYPE),
    ] {
        mutations.push(record_mutation(name.into(), record(type_id, name, name)).unwrap());
    }
    for (name, title, rating, published) in [
        ("a", "Zeta", 5, Some(vec![LARGE_TIME + 9, LARGE_TIME + 1])),
        ("b", "Alpha", 5, Some(vec![LARGE_TIME + 20, LARGE_TIME])),
        ("c", "Alpha", 5, None),
        ("one-tag", "00 one tag", 5, None),
        ("low", "01 low rating", 1, None),
        ("excluded", "02 excluded", 5, None),
    ] {
        let mut work = record(WORK_TYPE, title, name);
        work.properties.insert(RATING.into(), rating.into());
        if let Some(times) = published {
            work.properties
                .insert(PUBLISHED.into(), serde_json::json!(times));
        }
        mutations.push(record_mutation(name.into(), work).unwrap());
        for origin in ["site-a", "site-b"] {
            mutations.push(
                assertion_mutation(
                    format!("author-{name}-{origin}"),
                    AUTHORED_RELATION.into(),
                    ItemRef::Temp("author".into()),
                    ItemRef::Temp(name.into()),
                    assertion(origin, name != "a" || origin == "site-b", Some("author")),
                )
                .unwrap(),
            );
        }
        // Two red assertions must not satisfy All([red, blue]) without a blue target.
        for tag in ["red", "blue"] {
            if name == "one-tag" && tag == "blue" {
                continue;
            }
            for origin in ["site-a", "site-b"] {
                mutations.push(
                    assertion_mutation(
                        format!("tag-{name}-{tag}-{origin}"),
                        WORK_TAG_RELATION.into(),
                        ItemRef::Temp(name.into()),
                        ItemRef::Temp(tag.into()),
                        assertion(origin, true, None),
                    )
                    .unwrap(),
                );
            }
        }
        if name == "excluded" {
            mutations.push(
                assertion_mutation(
                    "blocked-work".into(),
                    WORK_TAG_RELATION.into(),
                    ItemRef::Temp(name.into()),
                    ItemRef::Temp("blocked".into()),
                    assertion("site-a", true, None),
                )
                .unwrap(),
            );
        }
    }
    let created = library
        .apply("combined-fixture".into(), None, mutations)
        .await
        .unwrap();
    let id = |name: &str| created.created_items[name].clone();
    let relations = vec![
        ItemRelationFilter {
            relation: AUTHORED_RELATION.into(),
            direction: ItemRelationDirection::Incoming,
            targets: vec![id("author")],
            mode: ItemRelationMatch::Any,
            edge_predicate: ItemFilter {
                types: Vec::new(),
                properties: vec![property(ROLE_PROPERTY, ItemScalar::String("author".into()))],
            }
            .into(),
        },
        ItemRelationFilter {
            relation: WORK_TAG_RELATION.into(),
            direction: ItemRelationDirection::Outgoing,
            targets: vec![id("red"), id("blue"), id("red")],
            mode: ItemRelationMatch::All,
            edge_predicate: Default::default(),
        },
        ItemRelationFilter {
            relation: WORK_TAG_RELATION.into(),
            direction: ItemRelationDirection::Outgoing,
            targets: vec![id("blocked")],
            mode: ItemRelationMatch::None,
            edge_predicate: Default::default(),
        },
    ];
    let matching = |relations: Vec<ItemRelationFilter>| ItemPredicate::And {
        predicates: std::iter::once(ItemPredicate::from(ItemFilter {
            types: vec![CATALOG_TYPE.into()],
            properties: vec![property(RATING, ItemScalar::Integer(5))],
        }))
        .chain(relations.into_iter().map(ItemPredicate::from))
        .collect(),
    };
    let combined = ItemQuery {
        scope: ItemQueryScope::All,
        predicate: matching(relations.clone()),
        order: vec![ItemQueryOrder::Title {
            direction: ItemSortDirection::Asc,
        }],
    };
    let mut alpha = vec![id("b"), id("c")];
    alpha.sort();
    let title_asc = [alpha.clone(), vec![id("a")]].concat();
    assert_eq!(work_ids(&library, combined.clone(), 1).await, title_asc);
    let mut descending = combined.clone();
    descending.order = vec![ItemQueryOrder::Title {
        direction: ItemSortDirection::Desc,
    }];
    assert_eq!(
        work_ids(&library, descending, 1).await,
        [vec![id("a")], alpha.clone()].concat()
    );

    // All evidence properties must be satisfied by one edge, not by separate sources.
    let mut confirmed_source = combined.clone();
    let mut confirmed_relations = relations.clone();
    let ItemEdgePredicate::Filter { filter } = &mut confirmed_relations[0].edge_predicate else {
        unreachable!()
    };
    filter.properties.extend([
        property(SOURCE_PROPERTY, ItemScalar::String("site-a".into())),
        property(CONFIRMED_PROPERTY, ItemScalar::Bool(true)),
    ]);
    confirmed_source.predicate = matching(confirmed_relations);
    assert_eq!(work_ids(&library, confirmed_source, 1).await, alpha);
    let mut any_tag = combined.clone();
    let mut any_relations = relations.clone();
    any_relations[1].mode = ItemRelationMatch::Any;
    any_tag.predicate = matching(any_relations);
    assert_eq!(
        work_ids(&library, any_tag, 1).await,
        [vec![id("one-tag")], title_asc.clone()].concat()
    );
    let mut missing_target = combined.clone();
    let mut missing_relations = relations.clone();
    missing_relations[1]
        .targets
        .push("11111111-1111-4111-8111-111111111111".into());
    missing_target.predicate = matching(missing_relations);
    assert!(work_ids(&library, missing_target, 1).await.is_empty());
    for (mode, matches) in [
        (ItemRelationMatch::Any, false),
        (ItemRelationMatch::All, true),
        (ItemRelationMatch::None, true),
    ] {
        let mut empty = combined.clone();
        let mut empty_relations = relations.clone();
        empty_relations[0].targets.clear();
        empty_relations[0].mode = mode;
        empty.predicate = matching(empty_relations);
        let expected = if matches {
            title_asc.clone()
        } else {
            Vec::new()
        };
        assert_eq!(work_ids(&library, empty, 1).await, expected);
    }

    let mut scoped = combined.clone();
    scoped.scope = ItemQueryScope::Reachable {
        root: id("author"),
        relation: AUTHORED_RELATION.into(),
        direction: ItemRelationDirection::Outgoing,
        depth: ItemQueryDepth::UpTo { hops: 1 },
        include_self: false,
    };
    assert_eq!(work_ids(&library, scoped, 1).await, title_asc);
    let mut roots = combined.clone();
    roots.scope = ItemQueryScope::Roots {
        relation: WORK_TAG_RELATION.into(),
    };
    assert_eq!(work_ids(&library, roots, 1).await, title_asc);
    let mut all_works = query(ItemQueryScope::All, CATALOG_TYPE);
    all_works.predicate = ItemPredicate::default();
    assert_eq!(work_ids(&library, all_works, 128).await.len(), 6);
    let mut incompatible_type = combined.clone();
    incompatible_type.predicate = ItemPredicate::And {
        predicates: vec![
            incompatible_type.predicate,
            ItemFilter {
                types: vec![TAG_TYPE.into()],
                properties: Vec::new(),
            }
            .into(),
        ],
    };
    assert!(work_ids(&library, incompatible_type, 128).await.is_empty());

    // The product Work constraint intersects the whole Boolean predicate. A tag
    // selected by a separate OR branch must not escape into unique-work results.
    let mut boolean = query(ItemQueryScope::All, CATALOG_TYPE);
    boolean.predicate = ItemPredicate::Or {
        predicates: vec![
            ItemPredicate::Ids {
                ids: vec![id("red")],
            },
            ItemPredicate::Ids { ids: vec![id("a")] },
        ],
    };
    assert_eq!(work_ids(&library, boolean.clone(), 1).await, vec![id("a")]);
    boolean.predicate = ItemPredicate::Or {
        predicates: Vec::new(),
    };
    assert!(work_ids(&library, boolean.clone(), 1).await.is_empty());
    boolean.predicate = ItemPredicate::Not {
        predicate: Box::new(boolean.predicate),
    };
    assert_eq!(work_ids(&library, boolean, 1).await.len(), 6);

    // Exact integer time values above 2^53, earliest array value and missing-last order.
    let mut timed = combined.clone();
    timed.order = vec![ItemQueryOrder::Time {
        path: vec![PUBLISHED.into()],
        direction: ItemSortDirection::Asc,
    }];
    assert_eq!(
        work_ids(&library, timed.clone(), 1).await,
        vec![id("b"), id("a"), id("c")]
    );
    timed.order = vec![ItemQueryOrder::Time {
        path: vec![PUBLISHED.into()],
        direction: ItemSortDirection::Desc,
    }];
    assert_eq!(
        work_ids(&library, timed, 1).await,
        vec![id("a"), id("b"), id("c")]
    );
    // Preserve the caller's ordered key list through the product's Work filter.
    let mut multi = combined.clone();
    multi.order.push(ItemQueryOrder::Time {
        path: vec![PUBLISHED.into()],
        direction: ItemSortDirection::Desc,
    });
    assert_eq!(
        work_ids(&library, multi.clone(), 1).await,
        vec![id("b"), id("c"), id("a")]
    );
    let first_multi = catalog
        .works(multi.clone(), String::new(), 1)
        .await
        .unwrap();
    multi.order.reverse();
    assert_eq!(
        work_ids(&library, multi.clone(), 1).await,
        vec![id("a"), id("b"), id("c")]
    );
    assert!(catalog.works(multi, first_multi.through, 1).await.is_err());
    let mut shuffled = combined.clone();
    shuffled.order = vec![ItemQueryOrder::Shuffle { seed: u64::MAX }];
    let shuffled_ids = work_ids(&library, shuffled.clone(), 1).await;
    assert_eq!(
        shuffled_ids,
        work_ids(&library, shuffled.clone(), 128).await
    );
    let mut expected = vec![id("a"), id("b"), id("c")];
    expected.sort();
    let mut actual = shuffled_ids;
    actual.sort();
    assert_eq!(actual, expected);
    let first = catalog
        .works(shuffled.clone(), String::new(), 1)
        .await
        .unwrap();
    assert!(first.has_more);
    shuffled.order = vec![ItemQueryOrder::Shuffle { seed: u64::MAX - 1 }];
    assert!(
        catalog
            .works(shuffled, first.through.clone(), 1)
            .await
            .is_err()
    );
    assert!(
        catalog
            .works(combined.clone(), first.through, 1)
            .await
            .is_err()
    );

    for scope in [
        ItemQueryScope::Children {
            parent: id("author"),
            relation: AUTHORED_RELATION.into(),
        },
        ItemQueryScope::Parents {
            child: id("red"),
            relation: WORK_TAG_RELATION.into(),
        },
    ] {
        let error = catalog
            .works(query(scope, WORK_TYPE), String::new(), 128)
            .await
            .unwrap_err();
        assert_eq!(error.code, ErrorCode::InvalidArgument);
    }
    let mut invalid_scope_edge = combined;
    invalid_scope_edge.predicate = ItemPredicate::And {
        predicates: vec![
            invalid_scope_edge.predicate,
            ItemPredicate::ScopeEdge {
                predicate: ItemFilter {
                    types: Vec::new(),
                    properties: vec![property(CONFIRMED_PROPERTY, ItemScalar::Bool(true))],
                }
                .into(),
            },
        ],
    };
    assert!(
        catalog
            .works(invalid_scope_edge, String::new(), 128)
            .await
            .is_err()
    );
    assert!(
        library
            .schema_issues(String::new(), 128)
            .await
            .unwrap()
            .entries
            .is_empty()
    );
    client.close().await;
    owner.close().await.unwrap();
}

#[tokio::test]
async fn public_identity_is_an_author_without_a_person_and_schema_rejects_wrong_endpoints() {
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let client = Client::direct(owner.clone());
    let library = Library::new(client.clone(), "identity-only");
    let catalog = library.catalog();
    catalog.initialize().await.unwrap();
    let identity = catalog
        .create(
            "identity".into(),
            record(PUBLIC_IDENTITY_TYPE, "Account", "account"),
        )
        .await
        .unwrap();
    let work = catalog
        .create("work".into(), record(WORK_TYPE, "Work", "work"))
        .await
        .unwrap();
    let identity_id = identity.created_items["record"].clone();
    let work_id = work.created_items["record"].clone();
    let link = catalog
        .link(
            "role".into(),
            AUTHORED_RELATION.into(),
            identity_id.clone(),
            work_id.clone(),
            assertion("public-site", false, Some("author")),
        )
        .await
        .unwrap();
    let retry = catalog
        .link(
            "role".into(),
            AUTHORED_RELATION.into(),
            identity_id.clone(),
            work_id.clone(),
            assertion("public-site", false, Some("author")),
        )
        .await
        .unwrap();
    assert!(retry.receipt.duplicate);
    assert_eq!(retry.created_edges, link.created_edges);
    assert_eq!(
        catalog
            .works_by_author(identity_id.clone(), None, String::new(), 1)
            .await
            .unwrap()
            .entries[0]
            .item
            .id,
        work_id
    );
    assert!(
        library
            .query(query(ItemQueryScope::All, PERSON_TYPE), String::new(), 1)
            .await
            .unwrap()
            .entries
            .is_empty()
    );
    let error = catalog
        .link(
            "invalid-direction".into(),
            AUTHORED_RELATION.into(),
            work_id.clone(),
            identity_id,
            assertion("public-site", true, Some("author")),
        )
        .await
        .unwrap_err();
    assert!(matches!(
        error.code,
        ErrorCode::InvalidArgument | ErrorCode::FailedPrecondition
    ));
    assert!(
        catalog
            .link(
                "not-a-file".into(),
                WORK_FILE_RELATION.into(),
                work_id.clone(),
                work_id,
                assertion("public-site", true, None)
            )
            .await
            .is_err()
    );
    for type_id in ["trove:management_account", "trove:management_source"] {
        assert!(record_mutation("private".into(), record(type_id, "Private", "private")).is_err());
    }
    assert!(
        catalog
            .create(
                "private".into(),
                record("trove:management_account", "Private", "private")
            )
            .await
            .is_err()
    );
    client.close().await;
    owner.close().await.unwrap();
}

#[tokio::test]
async fn base_schema_indexes_presentation_names_on_items_and_binding_edges() {
    let temp = tempfile::tempdir().unwrap();
    let database = format!(
        "sqlite:{}",
        temp.path().join("presentation-index.db").display()
    );
    let owner = Owner::open(&database).await.unwrap();
    let library = Library::local(owner.clone(), "presentation-index");
    let installed = library
        .apply(
            "trove:catalog:schema:v4".into(),
            None,
            schema().mutations().unwrap(),
        )
        .await
        .unwrap();
    let presentation = [(
        facts::PRESENTATION_FACTS.into(),
        serde_json::json!({"original_name":"original.mp4"}),
    )]
    .into();
    let created = library
        .apply(
            "existing-presentation".into(),
            None,
            vec![
                ItemMutation::Create {
                    temp_id: "work".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![WORK_TYPE.into()],
                    title: "Work".into(),
                    properties: presentation,
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "artifact".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![ARTIFACT_TYPE.into()],
                    title: "Artifact".into(),
                    properties: Default::default(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "file".into(),
                    kind: ItemContentKind::File,
                    types: vec![FILE_TYPE.into()],
                    title: "canonical".into(),
                    properties: Default::default(),
                    file: Some(ItemFile {
                        hash: "a".repeat(64),
                        size: 0,
                        media_type: "video/mp4".into(),
                    }),
                },
                ItemMutation::Link {
                    temp_id: "work-art".into(),
                    parent: ItemRef::Temp("work".into()),
                    child: ItemRef::Temp("artifact".into()),
                    relation: WORK_ARTIFACT_RELATION.into(),
                    types: Vec::new(),
                    name: String::new(),
                    order: ItemOrderTarget::End,
                    properties: Default::default(),
                },
                ItemMutation::Link {
                    temp_id: "binding".into(),
                    parent: ItemRef::Temp("artifact".into()),
                    child: ItemRef::Temp("file".into()),
                    relation: ARTIFACT_FILE_RELATION.into(),
                    types: Vec::new(),
                    name: String::new(),
                    order: ItemOrderTarget::End,
                    properties: [(
                        facts::PRESENTATION_FACTS.into(),
                        serde_json::json!({"original_name":"binding.mp4"}),
                    )]
                    .into(),
                },
            ],
        )
        .await
        .unwrap();
    let predicate = |name: &str| ItemFilter {
        types: Vec::new(),
        properties: vec![ItemPropertyFilter {
            path: vec![facts::PRESENTATION_FACTS.into(), "original_name".into()],
            operator: ItemPropertyOperator::Eq,
            value: ItemScalar::String(name.into()),
        }],
    };
    let query = ItemQuery {
        scope: ItemQueryScope::All,
        predicate: predicate("original.mp4").into(),
        order: Vec::new(),
    };
    // Both queries must work with only the base SchemaSet installed.
    let matches = library.query(query, String::new(), 2).await.unwrap();
    assert_eq!(matches.entries.len(), 1);
    assert_eq!(matches.entries[0].item.id, created.created_items["work"]);
    let edge_query = ItemQuery {
        scope: ItemQueryScope::All,
        predicate: ItemPredicate::Exists {
            relation: ARTIFACT_FILE_RELATION.into(),
            direction: ItemRelationDirection::Outgoing,
            edge_predicate: ItemEdgePredicate::Filter {
                filter: predicate("binding.mp4"),
            },
            target_predicate: Box::new(ItemPredicate::default()),
        },
        order: Vec::new(),
    };
    let matches = library
        .query(edge_query.clone(), String::new(), 2)
        .await
        .unwrap();
    assert_eq!(matches.entries.len(), 1);
    assert_eq!(
        matches.entries[0].item.id,
        created.created_items["artifact"]
    );
    assert_eq!(installed.created_items.len(), 82);
    let initialized = library.catalog().initialize().await.unwrap();
    assert!(initialized.receipt.applied && initialized.receipt.durable);
    assert!(initialized.receipt.duplicate);
    assert_eq!(initialized.created_items, installed.created_items);
    let version = library.state().await.unwrap();
    let retry = library.catalog().initialize().await.unwrap();
    assert!(retry.receipt.duplicate);
    assert_eq!(retry.created_items, initialized.created_items);
    assert_eq!(library.state().await.unwrap(), version);
    drop(library);
    owner.close().await.unwrap();
    let owner = Owner::open(&database).await.unwrap();
    let library = Library::local(owner.clone(), "presentation-index");
    assert_eq!(
        library
            .query(edge_query, String::new(), 2)
            .await
            .unwrap()
            .entries
            .len(),
        1
    );
    drop(library);
    owner.close().await.unwrap();
}

async fn install_unindexed_base(
    library: &Library,
) -> (
    trove_core::library::ItemMutationResult,
    String,
    serde_json::Value,
) {
    let mut command = schema().command(library.space()).unwrap();
    let (temp_id, indexed, unindexed) = command
        .mutations
        .iter_mut()
        .find_map(|mutation| {
            let ItemMutation::Create {
                temp_id,
                properties,
                ..
            } = mutation
            else {
                return None;
            };
            let definition = properties.get_mut(SCHEMA_DEFINITION_PROPERTY)?;
            if definition["name"] != facts::PRESENTATION_FACTS {
                return None;
            }
            let indexed = definition.clone();
            assert_eq!(indexed["value_index"], true);
            definition["value_index"] = false.into();
            Some((temp_id.clone(), indexed, definition.clone()))
        })
        .unwrap();
    // SchemaSet also writes the atomic definition after creating its Item.
    let atomic = command
        .mutations
        .iter_mut()
        .find_map(|mutation| {
            let ItemMutation::EditProperties {
                item: ItemRef::Temp(id),
                mutations,
            } = mutation
            else {
                return None;
            };
            if id.as_str() != temp_id.as_str() {
                return None;
            }
            mutations.iter_mut().find_map(|edit| match edit {
                ItemPropertyMutation::MapSet {
                    path,
                    key,
                    value: ItemPropertyValue::Atomic(value),
                } if path.is_empty() && key.as_str() == SCHEMA_DEFINITION_PROPERTY => Some(value),
                _ => None,
            })
        })
        .expect("atomic presentation definition");
    assert_eq!(*atomic, indexed);
    *atomic = unindexed.clone();

    let installed = library
        .apply(command.command_id, None, command.mutations)
        .await
        .unwrap();
    let id = installed.created_items[&temp_id].clone();
    assert_eq!(
        library.get(id.clone()).await.unwrap().properties[SCHEMA_DEFINITION_PROPERTY],
        unindexed
    );
    (installed, id, indexed)
}

#[tokio::test]
async fn deleted_base_with_incompatible_seed_receipt_rejects_before_any_write() {
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    for verified in [false, true] {
        let library = Library::local(owner.clone(), format!("deleted-base-{verified}"));
        let (installed, _, _) = install_unindexed_base(&library).await;
        assert_eq!(installed.created_items.len(), 82);
        let deletes = installed
            .created_items
            .into_values()
            .map(|id| ItemMutation::Delete {
                item: ItemRef::Id(id),
            })
            .collect();
        library
            .apply("fixture:delete-base".into(), None, deletes)
            .await
            .unwrap();
        let before = library.state().await.unwrap();
        for kind in [
            TYPE_SCHEMA_TYPE,
            PROPERTY_SCHEMA_TYPE,
            weft_core::items::RELATION_SCHEMA_TYPE,
        ] {
            let page = library
                .query(query(ItemQueryScope::All, kind), String::new(), 1)
                .await
                .unwrap();
            assert!(page.entries.is_empty());
        }
        let catalog = library.catalog();
        let error = if verified {
            catalog.initialize_verified().await.unwrap_err()
        } else {
            catalog.initialize().await.unwrap_err()
        };
        assert_eq!(error.code, ErrorCode::Aborted);
        assert_eq!(library.state().await.unwrap(), before);
    }
    owner.close().await.unwrap();
}

#[tokio::test]
async fn rejects_incompatible_presentation_definition_or_seed_digest_without_writes() {
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let library = Library::local(owner.clone(), "incompatible-presentation");
    let (installed, id, indexed) = install_unindexed_base(&library).await;
    let before = library.state().await.unwrap();
    let catalog = library.catalog();
    assert_eq!(
        catalog.initialize().await.unwrap_err().code,
        ErrorCode::FailedPrecondition
    );
    assert_eq!(
        catalog.initialize_verified().await.unwrap_err().code,
        ErrorCode::FailedPrecondition
    );
    assert_eq!(library.state().await.unwrap(), before);

    // Matching live definitions cannot repair a conflicting durable seed receipt.
    library
        .apply(
            "fixture:edit-index".into(),
            None,
            vec![ItemMutation::EditProperties {
                item: ItemRef::Id(id.clone()),
                mutations: vec![ItemPropertyMutation::MapSet {
                    path: Vec::new(),
                    key: SCHEMA_DEFINITION_PROPERTY.into(),
                    value: ItemPropertyValue::Atomic(indexed.clone()),
                }],
            }],
        )
        .await
        .unwrap();
    assert_eq!(
        library.get(id.clone()).await.unwrap().properties[SCHEMA_DEFINITION_PROPERTY],
        indexed
    );
    // Editing a property cannot turn an unrelated declaration into a fixed
    // seed. Reject its identity before attempting a command replay.
    let expected = schema().created_items(library.space()).unwrap();
    assert_ne!(installed.created_items, expected);
    assert!(!expected.values().any(|expected_id| expected_id == &id));
    let before = library.state().await.unwrap();
    assert_eq!(
        catalog.initialize().await.unwrap_err().code,
        ErrorCode::FailedPrecondition
    );
    assert_eq!(
        catalog.initialize_verified().await.unwrap_err().code,
        ErrorCode::FailedPrecondition
    );
    assert_eq!(library.state().await.unwrap(), before);
    drop(library);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn initialize_verified_proves_version_tracks_definition_changes_and_fails_closed() {
    use trove_core::library::ItemReadVersion;
    use weft_core::items::schema::SchemaSet;

    let temp = tempfile::tempdir().unwrap();
    let database = format!("sqlite:{}", temp.path().join("verified.db").display());
    let owner = Owner::open(&database).await.unwrap();
    let library = Library::local(owner.clone(), "verified-init-ws");
    let catalog = library.catalog();

    // 1. Fresh install writes all schema commands and re-verifies post-apply state.
    let first = catalog.initialize_verified().await.unwrap();
    assert_eq!(first.result.created_items.len(), 82);
    assert!(first.result.receipt.applied && first.result.receipt.durable);
    assert!(!first.result.receipt.duplicate);
    assert!(first.stats.reverified);
    assert!(first.stats.definition_pages >= 6);
    assert!(!first.verified_at.epoch.is_empty());
    let state_after_first = ItemReadVersion::from(&library.state().await.unwrap());
    assert_eq!(first.verified_at, state_after_first);

    // 2. Idempotent repeat with no intervening writes avoids post-apply rescan.
    let second = catalog.initialize_verified().await.unwrap();
    assert!(second.result.receipt.duplicate);
    assert_eq!(second.result.created_items, first.result.created_items);
    assert!(!second.stats.reverified);
    assert_eq!(second.stats.definition_pages, 3);
    assert_eq!(second.stats.summary_pages, 0);
    assert_eq!(second.verified_at, first.verified_at);

    // 3. Non-definition writes keep `definitions_unchanged_since` proving `Unchanged`.
    catalog
        .create(
            "verified-init-work-1".into(),
            record(WORK_TYPE, "Work One", "work-1"),
        )
        .await
        .unwrap();
    let after_work = ItemReadVersion::from(&library.state().await.unwrap());
    assert!(after_work.change_head > first.verified_at.change_head);
    assert!(matches!(
        catalog
            .definitions_unchanged_since(&first.verified_at, &after_work, 32)
            .await
            .unwrap(),
        DefinitionsUnchangedOutcome::Unchanged { pages } if pages >= 1
    ));

    // 4. Compatible definition write sets `DefinitionsChanged`, and verified init advances cleanly.
    let mut custom_schema = SchemaSet::new("fixture:custom-prop:v1");
    custom_schema.property(
        "fixture:extra_note",
        ItemSchemaValueType::String,
        ItemSchemaCardinality::One,
        false,
    );
    library
        .apply(
            "fixture:custom-prop:v1".into(),
            None,
            custom_schema.mutations().unwrap(),
        )
        .await
        .unwrap();
    let after_custom_def = ItemReadVersion::from(&library.state().await.unwrap());
    assert!(matches!(
        catalog
            .definitions_unchanged_since(&after_work, &after_custom_def, 32)
            .await
            .unwrap(),
        DefinitionsUnchangedOutcome::DefinitionsChanged { pages } if pages >= 1
    ));
    let third = catalog.initialize_verified().await.unwrap();
    assert_eq!(third.verified_at, after_custom_def);

    // 5. Injecting a retired relation (`trove:file`) invalidates summary checks and
    //    rejects `initialize_verified` with FailedPrecondition before emitting any write.
    let mut retired = SchemaSet::new("fixture:retired-rel:v1");
    retired.relation(
        WORK_FILE_RELATION,
        &[WORK_TYPE],
        &[FILE_TYPE],
        ItemSchemaCardinality::Many,
    );
    library
        .apply(
            "fixture:retired-rel:v1".into(),
            None,
            retired.mutations().unwrap(),
        )
        .await
        .unwrap();
    let after_retired = ItemReadVersion::from(&library.state().await.unwrap());
    assert!(matches!(
        catalog
            .definitions_unchanged_since(&after_custom_def, &after_retired, 32)
            .await
            .unwrap(),
        DefinitionsUnchangedOutcome::DefinitionsChanged { pages } if pages >= 1
    ));
    let err = catalog.initialize_verified().await.unwrap_err();
    assert_eq!(err.code, ErrorCode::FailedPrecondition);
    assert_eq!(
        ItemReadVersion::from(&library.state().await.unwrap()),
        after_retired,
        "incompatible schema rejection must not emit any write"
    );

    drop(library);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn initialize_verified_fails_closed_when_installed_declaration_group_is_deleted_with_intact_receipts()
 {
    let temp = tempfile::tempdir().unwrap();
    let database = format!(
        "sqlite:{}",
        temp.path().join("verified-incomplete.db").display()
    );
    let owner = Owner::open(&database).await.unwrap();

    // Case 1: Delete the entire `enrichment_properties` group (`LOCKED_FIELDS_PROPERTY`)
    // while its durable command receipt remains intact.
    {
        let library = Library::local(owner.clone(), "missing-enrichment-ws");
        library.catalog().initialize_verified().await.unwrap();

        let props = library
            .query(
                query(ItemQueryScope::All, PROPERTY_SCHEMA_TYPE),
                String::new(),
                128,
            )
            .await
            .unwrap();
        let mut locked_fields_id = None;
        for entry in props.entries {
            let item = library.get(entry.item.id).await.unwrap();
            if item.properties[SCHEMA_DEFINITION_PROPERTY]["name"] == LOCKED_FIELDS_PROPERTY {
                locked_fields_id = Some(item.summary.id);
                break;
            }
        }
        let locked_fields_id = locked_fields_id.expect("enrichment property declaration installed");
        library
            .apply(
                "test:delete-enrichment-group".into(),
                None,
                vec![ItemMutation::Delete {
                    item: ItemRef::Id(locked_fields_id),
                }],
            )
            .await
            .unwrap();

        // Replaying the immutable schema command returns a duplicate receipt without
        // recreating deleted declarations, so `initialize_verified` MUST fail closed.
        let err = library.catalog().initialize_verified().await.unwrap_err();
        assert_eq!(err.code, ErrorCode::FailedPrecondition);
    }

    // Case 2: Delete ALL media similarity v1/v2/v3 declarations while their durable
    // receipts remain intact (`similarity_ready` returns `Ok(false)`).
    {
        let library = Library::local(owner.clone(), "missing-similarity-ws");
        library.catalog().initialize_verified().await.unwrap();

        let similarity_names: std::collections::BTreeSet<String> = [
            media_similarity(),
            media_similarity_v2(),
            media_similarity_v3(),
        ]
        .into_iter()
        .flat_map(|set| set.mutations().unwrap())
        .filter_map(|mutation| match mutation {
            ItemMutation::Create { properties, .. } => properties
                .get(SCHEMA_DEFINITION_PROPERTY)
                .and_then(|v| v.get("name"))
                .and_then(serde_json::Value::as_str)
                .map(str::to_owned),
            _ => None,
        })
        .collect();
        assert!(!similarity_names.is_empty());

        let mut delete_mutations = Vec::new();
        for kind in [
            TYPE_SCHEMA_TYPE,
            weft_core::items::RELATION_SCHEMA_TYPE,
            PROPERTY_SCHEMA_TYPE,
        ] {
            let page = library
                .query(query(ItemQueryScope::All, kind), String::new(), 128)
                .await
                .unwrap();
            for entry in page.entries {
                let item = library.get(entry.item.id).await.unwrap();
                if item
                    .properties
                    .get(SCHEMA_DEFINITION_PROPERTY)
                    .and_then(|v| v.get("name"))
                    .and_then(serde_json::Value::as_str)
                    .is_some_and(|name| similarity_names.contains(name))
                {
                    delete_mutations.push(ItemMutation::Delete {
                        item: ItemRef::Id(item.summary.id),
                    });
                }
            }
        }
        assert_eq!(delete_mutations.len(), similarity_names.len());
        library
            .apply(
                "test:delete-similarity-groups".into(),
                None,
                delete_mutations,
            )
            .await
            .unwrap();

        let err = library.catalog().initialize_verified().await.unwrap_err();
        assert_eq!(err.code, ErrorCode::FailedPrecondition);
    }

    owner.close().await.unwrap();
}

#[tokio::test]
async fn same_declarations_from_an_unrelated_seed_cannot_be_adopted_or_duplicated() {
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let library = Library::local(owner.clone(), "other-seed");
    library
        .apply(
            "independent-test-definition".into(),
            None,
            schema().mutations().unwrap(),
        )
        .await
        .unwrap();
    let before = library.state().await.unwrap();
    assert_eq!(
        library.catalog().initialize().await.unwrap_err().code,
        weft_core::ErrorCode::FailedPrecondition
    );
    assert_eq!(library.state().await.unwrap(), before);
    drop(library);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn deleted_similarity_group_is_not_an_interrupted_install() {
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let library = Library::local(owner.clone(), "deleted-similarity-group");
    for set in [media_similarity(), media_similarity_v2()] {
        let command = set.command(library.space()).unwrap();
        library
            .apply(command.command_id, None, command.mutations)
            .await
            .unwrap();
    }
    let deletes = media_similarity_v2()
        .created_items(library.space())
        .unwrap()
        .into_values()
        .map(|id| ItemMutation::Delete {
            item: ItemRef::Id(id),
        })
        .collect();
    library
        .apply("fixture:delete-similarity-v2".into(), None, deletes)
        .await
        .unwrap();
    let before = library.state().await.unwrap();
    assert_eq!(
        schema::ensure_similarity_schema(&library)
            .await
            .unwrap_err()
            .code,
        ErrorCode::FailedPrecondition
    );
    assert_eq!(
        library.catalog().initialize().await.unwrap_err().code,
        ErrorCode::FailedPrecondition
    );
    assert_eq!(library.state().await.unwrap(), before);
    drop(library);
    owner.close().await.unwrap();
}
