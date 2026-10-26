#![cfg(not(target_arch = "wasm32"))]

use futures::StreamExt;
use std::{collections::BTreeSet, time::Duration};
use trove_core::library::{ItemContentKind, ItemMutation, ItemOrderTarget, ItemRef, Library};
use weft_core::{
    ErrorCode,
    client::Client,
    items::{ApplyItems, EditItemBody, ItemBodyAvailability, ItemBodyKey, ItemSpaceKey},
    service::Owner,
};

const DEADLINE: Duration = Duration::from_secs(10);

fn create(temp: &str, kind: ItemContentKind, title: &str) -> ItemMutation {
    ItemMutation::Create {
        temp_id: temp.into(),
        kind,
        types: match kind {
            ItemContentKind::Metadata => vec![weft_core::items::DIRECTORY_TYPE.into()],
            ItemContentKind::Text => vec!["trove:document".into()],
            ItemContentKind::Structured => vec!["trove:message".into()],
            ItemContentKind::File => Vec::new(),
        },
        title: title.into(),
        properties: Default::default(),
        file: None,
    }
}

#[tokio::test]
async fn fixed_namespace_metadata_watch_and_workspace_isolation() {
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let client = Client::direct(owner.clone());
    let library = Library::new(client.clone(), "one");
    let other = Library::new(client.clone(), "two");
    assert_eq!(library.space().app_id, "trove");
    let mut watch = library.watch();
    assert_eq!(
        tokio::time::timeout(DEADLINE, watch.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
            .item_count,
        0
    );
    let created = library
        .apply(
            "same-command".into(),
            None,
            vec![
                create("root", ItemContentKind::Metadata, "Root"),
                create("doc", ItemContentKind::Text, "Notes"),
                ItemMutation::Link {
                    relation: weft_core::items::DIRECTORY_RELATION.into(),
                    types: Vec::new(),
                    order: weft_core::items::ItemOrderTarget::End,
                    temp_id: "edge".into(),
                    parent: ItemRef::Temp("root".into()),
                    child: ItemRef::Temp("doc".into()),
                    name: "Notes".into(),
                    properties: Default::default(),
                },
            ],
        )
        .await
        .unwrap();
    let root = created.created_items["root"].clone();
    let document = created.created_items["doc"].clone();
    assert_eq!(
        library
            .get(document.clone())
            .await
            .unwrap()
            .body_ref
            .as_ref(),
        Some(&document)
    );
    let body_key = ItemBodyKey {
        space: library.space(),
        item_id: document.clone(),
    };
    let body = client.item_body_get(body_key.clone()).await.unwrap();
    assert_eq!(body.state.availability, ItemBodyAvailability::Ready);
    assert_eq!(body.text.as_deref(), Some(""));
    let edited_body = client
        .item_body_edit(EditItemBody {
            key: body_key.clone(),
            command_id: "body".into(),
            expected_version: Some(body.state.applied_version.clone()),
            text: "document body 🦀".into(),
        })
        .await
        .unwrap();
    assert_ne!(
        edited_body.snapshot.state.applied_version,
        body.state.applied_version
    );
    assert_eq!(
        library.state().await.unwrap().applied_version,
        created.state.applied_version
    );
    let children = library
        .children(Some(root.clone()), String::new(), 1)
        .await
        .unwrap();
    assert_eq!(children.entries[0].item.id, document);
    assert_eq!(children.entries[0].edge.as_ref().unwrap().name, "Notes");
    let parents = library
        .parents(document.clone(), String::new(), 1)
        .await
        .unwrap();
    assert_eq!(parents.entries[0].item.id, root);
    assert_eq!(parents.entries[0].edge.as_ref().unwrap().name, "Notes");
    tokio::time::timeout(DEADLINE, async {
        loop {
            let state = watch.next().await.unwrap().unwrap();
            if state.item_count == 2 {
                assert_eq!(state.edge_count, 1);
                break;
            }
        }
    })
    .await
    .unwrap();

    other
        .apply(
            "same-command".into(),
            None,
            vec![create("doc", ItemContentKind::Text, "Other workspace")],
        )
        .await
        .unwrap();
    owner
        .item_apply(ApplyItems {
            space: ItemSpaceKey {
                app_id: "aster".into(),
                workspace_id: "one".into(),
            },
            command_id: "same-command".into(),
            expected_version: None,
            mutations: vec![create("doc", ItemContentKind::Text, "Other application")],
        })
        .await
        .unwrap();
    assert_eq!(library.state().await.unwrap().item_count, 2);
    assert_eq!(other.state().await.unwrap().item_count, 1);
    let stale = created.state.applied_version;
    library
        .apply(
            "title".into(),
            Some(stale.clone()),
            vec![ItemMutation::SetTitle {
                item: ItemRef::Id(document.clone()),
                title: "Updated title".into(),
            }],
        )
        .await
        .unwrap();
    let error = library
        .apply(
            "stale".into(),
            Some(stale),
            vec![ItemMutation::SetTitle {
                item: ItemRef::Id(document.clone()),
                title: "stale draft".into(),
            }],
        )
        .await
        .unwrap_err();
    assert_eq!(error.code, ErrorCode::Aborted);
    assert_eq!(
        library.get(document).await.unwrap().summary.title,
        "Updated title"
    );
    assert_eq!(
        client.item_body_get(body_key).await.unwrap(),
        edited_body.snapshot
    );
    drop(watch);
    client.close().await;
    owner.close().await.unwrap();
}

#[tokio::test]
async fn local_metadata_preserves_entry_order_and_multiple_parents() {
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let library = Library::local(owner.clone(), "library-space");
    let mut mutations = vec![
        create("root", ItemContentKind::Metadata, "Root"),
        create("first", ItemContentKind::Text, "First"),
        create("last", ItemContentKind::Text, "Last"),
    ];
    for child in ["first", "last"] {
        mutations.push(ItemMutation::Link {
            relation: weft_core::items::DIRECTORY_RELATION.into(),
            types: Vec::new(),
            temp_id: format!("{child}-edge"),
            parent: ItemRef::Temp("root".into()),
            child: ItemRef::Temp(child.into()),
            name: child.into(),
            order: ItemOrderTarget::End,
            properties: Default::default(),
        });
    }
    let created = library
        .apply("graph".into(), None, mutations)
        .await
        .unwrap();
    let root = created.created_items["root"].clone();
    let first = created.created_items["first"].clone();
    let children = library
        .children(Some(root.clone()), String::new(), 128)
        .await
        .unwrap();
    let first_edge = children.entries[0].edge.as_ref().unwrap().clone();
    let last_edge = children.entries[1].edge.as_ref().unwrap();
    assert_eq!(first_edge.name, "first");
    assert_eq!(last_edge.name, "last");
    library
        .apply(
            "reorder".into(),
            None,
            vec![ItemMutation::ReorderEdge {
                edge_id: last_edge.id.clone(),
                order: ItemOrderTarget::Start,
            }],
        )
        .await
        .unwrap();
    let page = library
        .children(Some(root.clone()), String::new(), 1)
        .await
        .unwrap();
    assert_eq!(page.entries[0].edge.as_ref().unwrap().id, last_edge.id);
    assert!(page.has_more);
    let page = library
        .children(Some(root.clone()), page.through, 1)
        .await
        .unwrap();
    assert_eq!(page.entries[0].edge.as_ref().unwrap(), &first_edge);
    assert!(!page.has_more);

    let linked = library
        .apply(
            "another-parent".into(),
            None,
            vec![
                create("folder", ItemContentKind::Metadata, "Favorites"),
                ItemMutation::Link {
                    relation: weft_core::items::DIRECTORY_RELATION.into(),
                    types: Vec::new(),
                    temp_id: "edge".into(),
                    parent: ItemRef::Temp("folder".into()),
                    child: ItemRef::Id(first.clone()),
                    name: "favorite".into(),
                    order: ItemOrderTarget::End,
                    properties: Default::default(),
                },
            ],
        )
        .await
        .unwrap();
    let extra = linked.created_items["folder"].clone();
    let parents = library
        .parents(first.clone(), String::new(), 128)
        .await
        .unwrap();
    assert_eq!(
        parents
            .entries
            .iter()
            .map(|entry| entry.item.id.clone())
            .collect::<BTreeSet<_>>(),
        BTreeSet::from([root, extra.clone()]),
    );
    let children = library
        .children(Some(extra), String::new(), 128)
        .await
        .unwrap();
    assert_eq!(children.entries[0].item.id, first);
    assert_eq!(children.entries[0].edge.as_ref().unwrap().name, "favorite");
    drop(library);
    // The convenience constructor retains no independent owner or shutdown task.
    assert!(!owner.lifetime().is_cancelled());
    owner.close().await.unwrap();
}
