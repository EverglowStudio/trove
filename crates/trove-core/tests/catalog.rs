#![cfg(not(target_arch = "wasm32"))]

use trove_core::library::{Library, catalog::*};
use weft_core::{
    ErrorCode,
    client::Client,
    items::{
        DIRECTORY_RELATION, DIRECTORY_TYPE, ItemContentKind, ItemFile, ItemFilter, ItemMutation,
        ItemOrderTarget, ItemPropertyFilter, ItemPropertyMutation, ItemPropertyOperator,
        ItemPropertyValue, ItemQuery, ItemQueryScope, ItemRef, ItemScalar, ItemTypeDefinition,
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
        filter: ItemFilter {
            types: vec![type_id.into()],
            properties: Vec::new(),
        },
        edge_filter: ItemFilter::default(),
    }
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
    assert_eq!(initialized.created_items.len(), 16);
    assert_eq!(initialized.state.item_count, 16);
    let registered_types = library
        .query(
            query(ItemQueryScope::All, TYPE_SCHEMA_TYPE),
            String::new(),
            128,
        )
        .await
        .unwrap();
    assert_eq!(registered_types.entries.len(), 6);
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
            WORK_TYPE,
            TAG_TYPE
        ]
        .map(str::to_owned)
        .into_iter()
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
            types: Vec::new(),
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
            "work-file",
            WORK_FILE_RELATION,
            "first",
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

    // The earlier translator edge must be filtered before LIMIT, not after a page is fetched.
    let first = catalog
        .works_by_author(id("identity"), Some("author".into()), String::new(), 1)
        .await
        .unwrap();
    assert_eq!(first.entries.len(), 1);
    assert!(first.has_more);
    assert_eq!(first.entries[0].item.id, id("first"));
    assert_eq!(
        first.entries[0].edge.as_ref().unwrap().id,
        created.created_edges["source-a"]
    );
    assert_eq!(
        first.entries[0].edge.as_ref().unwrap().properties[CONFIRMED_PROPERTY],
        false
    );
    let second = catalog
        .works_by_author(id("identity"), Some("author".into()), first.through, 1)
        .await
        .unwrap();
    assert_eq!(second.entries[0].item.id, id("first"));
    assert_eq!(
        second.entries[0].edge.as_ref().unwrap().properties[SOURCE_PROPERTY],
        "site-b"
    );
    assert_eq!(
        second.entries[0].edge.as_ref().unwrap().properties[CONFIRMED_PROPERTY],
        true
    );
    assert!(second.has_more);
    let third = catalog
        .works_by_author(id("identity"), Some("author".into()), second.through, 1)
        .await
        .unwrap();
    assert_eq!(third.entries[0].item.id, id("second"));
    assert!(!third.has_more);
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
    filtered.edge_filter.properties = vec![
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
    assert!(
        remaining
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
    assert_eq!(recovered.entries.len(), 3);
    assert_eq!(
        recovered.entries[0].edge.as_ref().unwrap().id,
        created.created_edges["source-a"]
    );
    assert_eq!(
        recovered.entries[0].edge.as_ref().unwrap().properties[CONFIRMED_PROPERTY],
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
    assert!(
        record_mutation(
            "private".into(),
            record("trove:management_account", "Private", "private")
        )
        .is_err()
    );
    client.close().await;
    owner.close().await.unwrap();
}
