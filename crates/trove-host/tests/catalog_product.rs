#![cfg(unix)]

use std::{path::Path, time::Duration};
use trove_core::library::{Library, catalog::*};
use trove_host::{Config, TroveHost};
use weft_core::{
    client::Client,
    items::{
        ItemFilter, ItemPredicate, ItemPropertyFilter, ItemPropertyOperator, ItemQuery,
        ItemQueryOrder, ItemQueryScope, ItemRelationDirection, ItemRelationFilter,
        ItemRelationMatch, ItemScalar, ItemSortDirection,
    },
};

fn config(root: &Path) -> Config {
    Config {
        files: weft_file_host::Config {
            data_root: root.to_owned(),
            log_filter: "info".into(),
            ingest: weft_ingest::Config {
                provider_capacity: Default::default(),
                lease_ms: 3_000,
                call_timeout: Duration::from_secs(30),
                max_staging_bytes: 1024 * 1024,
            },
        },
        routes: None,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn catalog_uses_the_existing_host_platform_socket_and_survives_reopen() {
    let directory = tempfile::tempdir_in("/tmp").unwrap();
    let root = directory.path().join("library");
    let host = TroveHost::initialize(config(&root)).await.unwrap();
    let endpoints = host.listen().unwrap();
    let client = Client::unix(endpoints.platform.to_str().unwrap()).unwrap();
    let library = Library::new(client.clone(), "catalog-product");
    let catalog = library.catalog();
    catalog.initialize().await.unwrap();
    let mut ids = Vec::new();
    for (type_id, name) in [
        (PUBLIC_IDENTITY_TYPE, "account"),
        (WORK_TYPE, "work"),
        (TAG_TYPE, "tag"),
        (TAG_TYPE, "other-tag"),
    ] {
        let receipt = catalog
            .create(
                name.into(),
                Record {
                    type_id: type_id.into(),
                    title: name.into(),
                    external_id: Some(ExternalId {
                        namespace: "public-site".into(),
                        value: name.into(),
                    }),
                    properties: Default::default(),
                },
            )
            .await
            .unwrap();
        assert!(receipt.receipt.durable);
        ids.push(receipt.created_items["record"].clone());
    }
    for source in ["site-a", "site-b"] {
        catalog
            .link(
                source.into(),
                AUTHORED_RELATION.into(),
                ids[0].clone(),
                ids[1].clone(),
                Assertion {
                    source: source.into(),
                    confirmed: source == "site-b",
                    role: Some("author".into()),
                    properties: Default::default(),
                },
            )
            .await
            .unwrap();
    }
    for (command, tag) in [("tagged-a", 2), ("tagged-b", 2), ("tagged-other", 3)] {
        catalog
            .link(
                command.into(),
                WORK_TAG_RELATION.into(),
                ids[1].clone(),
                ids[tag].clone(),
                Assertion {
                    source: "curation".into(),
                    confirmed: true,
                    role: None,
                    properties: Default::default(),
                },
            )
            .await
            .unwrap();
    }
    let first = catalog
        .works_by_author(ids[0].clone(), Some("author".into()), String::new(), 1)
        .await
        .unwrap();
    assert_eq!(first.entries[0].item.id, ids[1]);
    assert_eq!(first.entries.len(), 1);
    assert!(!first.has_more);
    assert!(first.entries[0].edge.is_none());
    let assertion_query = ItemQuery {
        scope: ItemQueryScope::Children {
            parent: ids[0].clone(),
            relation: AUTHORED_RELATION.into(),
        },
        predicate: ItemFilter {
            types: vec![WORK_TYPE.into()],
            properties: Vec::new(),
        }
        .into(),
        order: Vec::new(),
    };
    let assertions = library
        .query(assertion_query.clone(), String::new(), 128)
        .await
        .unwrap();
    assert_eq!(assertions.entries.len(), 2);
    assert_ne!(
        assertions.entries[0].edge.as_ref().unwrap().id,
        assertions.entries[1].edge.as_ref().unwrap().id
    );
    assert_eq!(
        assertions.entries[1].edge.as_ref().unwrap().properties[CONFIRMED_PROPERTY],
        true
    );
    let tagged = catalog
        .works_by_tag(ids[2].clone(), String::new(), 1)
        .await
        .unwrap();
    assert_eq!(tagged.entries.len(), 1);
    assert_eq!(tagged.entries[0].item.id, ids[1]);
    assert!(tagged.entries[0].edge.is_none());
    assert!(!tagged.has_more);
    let mut reverse = assertion_query.clone();
    reverse.scope = ItemQueryScope::Parents {
        child: ids[2].clone(),
        relation: WORK_TAG_RELATION.into(),
    };
    let tag_assertions = library.query(reverse, String::new(), 128).await.unwrap();
    assert_eq!(tag_assertions.entries.len(), 2);
    assert!(
        tag_assertions
            .entries
            .iter()
            .all(|entry| entry.edge.is_some())
    );
    let combined = ItemQuery {
        scope: ItemQueryScope::All,
        predicate: ItemPredicate::And {
            predicates: vec![
                ItemRelationFilter {
                    relation: AUTHORED_RELATION.into(),
                    direction: ItemRelationDirection::Incoming,
                    targets: vec![ids[0].clone()],
                    mode: ItemRelationMatch::Any,
                    edge_predicate: ItemFilter {
                        types: Vec::new(),
                        properties: vec![ItemPropertyFilter {
                            path: vec![CONFIRMED_PROPERTY.into()],
                            operator: ItemPropertyOperator::Eq,
                            value: ItemScalar::Bool(true),
                        }],
                    }
                    .into(),
                }
                .into(),
                ItemRelationFilter {
                    relation: WORK_TAG_RELATION.into(),
                    direction: ItemRelationDirection::Outgoing,
                    targets: vec![ids[2].clone(), ids[3].clone()],
                    mode: ItemRelationMatch::All,
                    edge_predicate: Default::default(),
                }
                .into(),
            ],
        },
        order: vec![ItemQueryOrder::Title {
            direction: ItemSortDirection::Asc,
        }],
    };
    let combined_page = catalog
        .works(combined.clone(), String::new(), 1)
        .await
        .unwrap();
    assert_eq!(combined_page.entries.len(), 1);
    assert_eq!(combined_page.entries[0].item.id, ids[1]);
    assert!(combined_page.entries[0].edge.is_none());
    assert!(!combined_page.has_more);
    assert!(
        library
            .children(None, String::new(), 128)
            .await
            .unwrap()
            .entries
            .is_empty()
    );
    assert!(
        library
            .schema_issues(String::new(), 128)
            .await
            .unwrap()
            .entries
            .is_empty()
    );
    let direct = Library::local(host.files().owner(), "catalog-product");
    assert_eq!(
        direct.catalog().get(ids[1].clone()).await.unwrap(),
        catalog.get(ids[1].clone()).await.unwrap()
    );
    assert_eq!(
        direct
            .catalog()
            .works(combined.clone(), String::new(), 1)
            .await
            .unwrap(),
        combined_page
    );
    client.close().await;
    host.close().await.unwrap();

    let reopened = TroveHost::open(config(&root)).await.unwrap();
    let library = Library::local(reopened.files().owner(), "catalog-product");
    let page = library
        .catalog()
        .works_by_author(ids[0].clone(), Some("author".into()), String::new(), 128)
        .await
        .unwrap();
    assert_eq!(page.entries.len(), 1);
    assert_eq!(page.entries[0].item.id, ids[1]);
    assert!(page.entries[0].edge.is_none());
    assert_eq!(
        library
            .catalog()
            .works(combined, String::new(), 1)
            .await
            .unwrap(),
        combined_page
    );
    assert_eq!(
        library
            .query(assertion_query, String::new(), 128)
            .await
            .unwrap(),
        assertions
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
    reopened.close().await.unwrap();
}
