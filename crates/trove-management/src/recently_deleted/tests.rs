use super::*;
use trove_core::library::{
    ItemContentKind, ItemMutation, ItemOrderTarget, ItemRef,
    catalog::{
        ARTIFACT_FILE_RELATION, ARTIFACT_TYPE, EXTERNAL_ID_PROPERTY, WORK_ARTIFACT_RELATION,
        WORK_TYPE, facts::MEDIA_ROLE,
    },
    views::presets::DATE_TYPE_VIEW,
};
use weft_storage::{Store, items::publication::publication_edge};

fn id() -> String {
    uuid::Uuid::now_v7().to_string()
}

fn restore_request(receipt: &MemberTrashReceipt) -> RestoreMemberRequest {
    RestoreMemberRequest {
        key: receipt.key.clone(),
        command_id: id(),
        ..Default::default()
    }
}

#[tokio::test]
async fn deadline_is_inclusive_and_stale_restore_cannot_reactivate_a_member_after_reopen() {
    let root = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", root.path().join("trash.db").display());
    let platform = Store::open(&url).await.unwrap();
    let store = ManagementStore::open(&platform).await.unwrap();
    let scope = TrashScope::library_owner("cutoff").unwrap();
    let space = scope.space();
    let content = PublicationFile {
        hash: blake3::hash(b"shared file").to_hex().to_string(),
        size: 11,
        media_type: "image/jpeg".into(),
        ..Default::default()
    };
    let source_key = "[\"trove:publication-member\",\"fixture\"]";
    let created = platform
        .item_mutate(
            &space,
            &id(),
            None,
            &[
                ItemMutation::Create {
                    temp_id: "work".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![WORK_TYPE.into()],
                    title: "Work".into(),
                    properties: Default::default(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "artifact".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![ARTIFACT_TYPE.into()],
                    title: "Page".into(),
                    properties: [
                        (MEDIA_ROLE.into(), "primary".into()),
                        (EXTERNAL_ID_PROPERTY.into(), source_key.into()),
                    ]
                    .into(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "file".into(),
                    kind: ItemContentKind::File,
                    types: Vec::new(),
                    title: "page.jpg".into(),
                    properties: Default::default(),
                    file: Some(ItemFile {
                        hash: content.hash.clone(),
                        size: content.size,
                        media_type: content.media_type.clone(),
                    }),
                },
                link("member", "work", "artifact", WORK_ARTIFACT_RELATION),
                link("binding", "artifact", "file", ARTIFACT_FILE_RELATION),
            ],
        )
        .await
        .unwrap();
    let mut delete = TrashMemberRequest {
        workspace_id: scope.workspace.clone(),
        command_id: id(),
        member: Some(TrashMember {
            work_id: created.created_items["work"].clone(),
            artifact_id: created.created_items["artifact"].clone(),
            binding_id: created.created_edges["binding"].clone(),
            file_id: created.created_items["file"].clone(),
            file: Some(content.clone()).into(),
            ..Default::default()
        })
        .into(),
        origin: Some(TrashOrigin {
            view_version: 1,
            name: "page.jpg".into(),
            parent_json: serde_json::to_vec(&DirectoryKey {
                library: space.clone(),
                view: DATE_TYPE_VIEW.into(),
                node: "test".into(),
                groups: Vec::new(),
            })
            .unwrap(),
            ..Default::default()
        })
        .into(),
        ..Default::default()
    };
    let first = store
        .delete_member(&platform, &scope, delete.clone(), || Ok(1))
        .await
        .unwrap();
    assert_eq!(first.expires_at_ms - first.trashed_at_ms, RETENTION_MS);
    let tx = store.begin().await.unwrap();
    assert!(
        store
            .recently_deleted_retains_file_in_transaction(&tx, &content.hash)
            .await
            .unwrap()
    );
    assert!(
        ManagementStore::recently_deleted_excludes_publication_in_transaction(
            &tx,
            &scope.workspace,
            source_key
        )
        .await
        .unwrap()
    );
    tx.commit().await.unwrap();
    store
        .restore_member(&platform, &scope, restore_request(&first), || {
            Ok(first.expires_at_ms - 1000)
        })
        .await
        .unwrap();
    let tx = store.begin().await.unwrap();
    assert!(
        !ManagementStore::recently_deleted_excludes_publication_in_transaction(
            &tx,
            &scope.workspace,
            source_key
        )
        .await
        .unwrap()
    );
    tx.commit().await.unwrap();

    delete.command_id = id();
    let second = store
        .delete_member(&platform, &scope, delete.clone(), || {
            Ok(first.expires_at_ms - 999)
        })
        .await
        .unwrap();
    let late = restore_request(&second);
    let (restored, swept) = tokio::join!(
        store.restore_member(&platform, &scope, late.clone(), || Ok(second.expires_at_ms)),
        async {
            let tx = store.begin().await.unwrap();
            let count = expire(&tx, None, second.expires_at_ms).await.unwrap();
            tx.commit().await.unwrap();
            count
        },
    );
    assert!(matches!(restored, Err(Error::TrashExpired)));
    assert!(swept <= 1);
    let expired = store.expired_member_page("", 8).await.unwrap();
    assert_eq!(expired.entries.len(), 1);
    assert_eq!(expired.entries[0].deletion.as_option(), Some(&second));
    assert!(!expired.entries[0].origin.is_set());
    let tx = store.begin().await.unwrap();
    assert!(
        !store
            .recently_deleted_retains_file_in_transaction(&tx, &content.hash)
            .await
            .unwrap()
    );
    assert!(
        ManagementStore::recently_deleted_excludes_publication_in_transaction(
            &tx,
            &scope.workspace,
            source_key
        )
        .await
        .unwrap()
    );
    tx.commit().await.unwrap();

    drop(store);
    platform.close().await.unwrap();
    let platform = Store::open(&url).await.unwrap();
    let store = ManagementStore::open(&platform).await.unwrap();
    assert_eq!(
        second,
        store
            .delete_member(&platform, &scope, delete, || panic!("replay samples clock"))
            .await
            .unwrap()
    );
    assert!(matches!(
        store
            .restore_member(&platform, &scope, late, || Ok(2))
            .await,
        Err(Error::TrashExpired)
    ));
    let edge_id = created.created_edges["binding"].clone();
    platform
        .item_mutate(
            &space,
            &id(),
            None,
            &[
                ItemMutation::Restore {
                    item: ItemRef::Id(created.created_items["work"].clone()),
                },
                ItemMutation::Restore {
                    item: ItemRef::Id(created.created_items["artifact"].clone()),
                },
                ItemMutation::RestoreEdge {
                    edge_id: edge_id.clone(),
                },
            ],
        )
        .await
        .unwrap();
    assert!(matches!(
        platform
            .item_mutate(
                &space,
                &id(),
                None,
                &[ItemMutation::SetManagedEdgeHidden {
                    edge_id: edge_id.clone(),
                    tag: second.key.as_option().unwrap().trash_id.clone(),
                    hidden: false,
                }]
            )
            .await,
        Err(ItemError::InvalidMutation)
    ));
    let tx = store.begin().await.unwrap();
    assert!(
        !publication_edge(&tx, &space, &edge_id)
            .await
            .unwrap()
            .unwrap()
            .alive
    );
    tx.commit().await.unwrap();
    assert!(
        platform
            .item_get(&space, &created.created_items["file"])
            .await
            .unwrap()
            .unwrap()
            .summary
            .alive
    );
    drop(store);
    platform.close().await.unwrap();
    root.close().unwrap();
}

fn link(temp_id: &str, parent: &str, child: &str, relation: &str) -> ItemMutation {
    ItemMutation::Link {
        temp_id: temp_id.into(),
        parent: ItemRef::Temp(parent.into()),
        child: ItemRef::Temp(child.into()),
        relation: relation.into(),
        types: Vec::new(),
        name: String::new(),
        properties: Default::default(),
        order: ItemOrderTarget::End,
    }
}
