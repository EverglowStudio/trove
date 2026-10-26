#![cfg(unix)]

use std::{path::Path, time::Duration};
use trove_core::library::{Library, catalog::*};
use trove_host::{Config, TroveHost};
use weft_core::client::Client;

fn config(root: &Path) -> Config {
    Config {
        files: weft_file_host::Config {
            data_root: root.to_owned(),
            log_filter: "info".into(),
            ingest: weft_ingest::Config {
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
    catalog
        .link(
            "tagged".into(),
            WORK_TAG_RELATION.into(),
            ids[1].clone(),
            ids[2].clone(),
            Assertion {
                source: "curation".into(),
                confirmed: true,
                role: None,
                properties: Default::default(),
            },
        )
        .await
        .unwrap();
    let first = catalog
        .works_by_author(ids[0].clone(), Some("author".into()), String::new(), 1)
        .await
        .unwrap();
    assert_eq!(first.entries[0].item.id, ids[1]);
    assert!(first.has_more);
    let second = catalog
        .works_by_author(ids[0].clone(), Some("author".into()), first.through, 1)
        .await
        .unwrap();
    assert!(!second.has_more);
    assert_ne!(
        first.entries[0].edge.as_ref().unwrap().id,
        second.entries[0].edge.as_ref().unwrap().id
    );
    assert_eq!(
        second.entries[0].edge.as_ref().unwrap().properties[CONFIRMED_PROPERTY],
        true
    );
    assert_eq!(
        catalog
            .works_by_tag(ids[2].clone(), String::new(), 1)
            .await
            .unwrap()
            .entries[0]
            .item
            .id,
        ids[1]
    );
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
    client.close().await;
    host.close().await.unwrap();

    let reopened = TroveHost::open(config(&root)).await.unwrap();
    let library = Library::local(reopened.files().owner(), "catalog-product");
    let page = library
        .catalog()
        .works_by_author(ids[0].clone(), Some("author".into()), String::new(), 128)
        .await
        .unwrap();
    assert_eq!(page.entries.len(), 2);
    assert_eq!(page.entries[0].item.id, ids[1]);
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
