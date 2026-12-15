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

pub(super) async fn seed_page(
    platform: &Store,
    scope: &TrashScope,
) -> (TrashMemberRequest, String) {
    let space = scope.space();
    let content = PublicationFile {
        hash: blake3::hash(b"shared file").to_hex().to_string(),
        size: 11,
        media_type: "image/jpeg".into(),
        ..Default::default()
    };
    let source_key = trove_core::library::catalog::identity::MemberIdentity::single_file_target(
        "fixture",
        trove_core::library::catalog::identity::AccountScope::Shared,
        "fixture",
    )
    .key()
    .unwrap();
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
                        (EXTERNAL_ID_PROPERTY.into(), source_key.clone().into()),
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
    let delete = TrashMemberRequest {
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
    (delete, source_key)
}

#[tokio::test]
async fn deadline_is_inclusive_and_stale_restore_cannot_reactivate_a_member_after_reopen() {
    let root = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", root.path().join("trash.db").display());
    let platform = Store::open(&url).await.unwrap();
    let store = ManagementStore::open(&platform).await.unwrap();
    let scope = TrashScope::library_owner("cutoff").unwrap();
    let space = scope.space();
    let (mut delete, source_key) = seed_page(&platform, &scope).await;
    let source_key = source_key.as_str();
    let member = delete.member.as_option().unwrap().clone();
    let content = member.file.as_option().unwrap();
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
    let edge_id = member.binding_id;
    platform
        .item_mutate(
            &space,
            &id(),
            None,
            &[
                ItemMutation::Restore {
                    item: ItemRef::Id(member.work_id),
                },
                ItemMutation::Restore {
                    item: ItemRef::Id(member.artifact_id),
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
            .item_get(&space, &member.file_id)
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

#[tokio::test]
async fn unified_three_class_member_identity_suppression_restore_and_cross_account_isolation() {
    use trove_core::library::{
        ItemQuery, ItemQueryScope, Library,
        catalog::{
            FILE_TYPE,
            identity::{AccountScope, LocalMemberIdentity, LocalPromotionEvidence, MemberIdentity},
            projection::{PublicationMetadata, PublishedFile},
        },
    };
    use weft_core::{files::FileStore, managed_files::ManagedFiles, service::Owner};
    use weft_ingest::jobs::{JobKey, SourceTarget, SubmitJob};

    let dir = tempfile::tempdir().unwrap();
    let url = format!(
        "sqlite:{}",
        dir.path().join("unified-identity.sqlite").display()
    );
    let owner = Owner::open(&url).await.unwrap();
    let platform = std::sync::Arc::new(Store::open(&url).await.unwrap());
    let mut store = ManagementStore::open(&platform).await.unwrap();
    store.attach_owner(&owner);
    let files = ManagedFiles::new(FileStore::open(dir.path().join("cas")).unwrap());
    let workspace = "unified-identity-ws";
    let scope = TrashScope::library_owner(workspace).unwrap();
    let library = Library::local(owner.clone(), workspace);
    library.catalog().initialize().await.unwrap();

    let project_file =
        |name: String, bytes: Vec<u8>, provider: String, meta_obj: PublicationMetadata| {
            let dir_path = dir.path().to_path_buf();
            let files = &files;
            let library = &library;
            async move {
                let path = dir_path.join(format!("{}-{name}", id()));
                std::fs::write(&path, &bytes).unwrap();
                let manifest = files.import_file(&path).await.unwrap();
                let item_file = ItemFile {
                    hash: manifest.hash,
                    size: manifest.size,
                    media_type: "image/jpeg".into(),
                };
                let created = library
                    .apply(
                        id(),
                        None,
                        vec![ItemMutation::Create {
                            temp_id: "file".into(),
                            kind: ItemContentKind::File,
                            types: vec![],
                            title: name.clone(),
                            properties: Default::default(),
                            file: Some(item_file.clone()),
                        }],
                    )
                    .await
                    .unwrap();
                let file_id = created.created_items["file"].clone();
                library
                    .catalog()
                    .project_metadata(
                        &provider,
                        PublishedFile {
                            item_id: &file_id,
                            file: Some(&item_file),
                            first_published_at_ms: Some(1_780_600_000_000),
                            ..Default::default()
                        },
                        &meta_obj,
                    )
                    .await
                    .unwrap();
                let rep = library
                    .query(
                        ItemQuery {
                            scope: ItemQueryScope::Parents {
                                child: file_id.clone(),
                                relation: ARTIFACT_FILE_RELATION.into(),
                            },
                            predicate: Default::default(),
                            order: Vec::new(),
                        },
                        String::new(),
                        4,
                    )
                    .await
                    .unwrap();
                let artifact_id = rep.entries[0].item.id.clone();
                let binding_id = rep.entries[0].edge.as_ref().unwrap().id.clone();
                let works = library.catalog().works_for_file(&file_id).await.unwrap();
                assert_eq!(works.len(), 1);
                let work_id = works[0].summary.id.clone();
                // Verify retired `Work -> File` (`trove:file`) relation is NEVER written.
                let legacy_edges = library
                    .query(
                        ItemQuery {
                            scope: ItemQueryScope::Children {
                                parent: work_id.clone(),
                                relation: FILE_TYPE.into(),
                            },
                            predicate: Default::default(),
                            order: Vec::new(),
                        },
                        String::new(),
                        4,
                    )
                    .await
                    .unwrap();
                assert!(
                    legacy_edges.entries.is_empty(),
                    "retired Work->File relation edge must never be created"
                );
                let work_files = library.catalog().files_for_work(&work_id).await.unwrap();
                assert!(work_files.iter().any(|item| item.summary.id == file_id));
                (work_id, artifact_id, binding_id, file_id, item_file)
            }
        };

    let make_trash = |work_id: String,
                      artifact_id: String,
                      binding_id: String,
                      file_id: String,
                      file: ItemFile,
                      name: &str| {
        TrashMemberRequest {
            workspace_id: workspace.into(),
            command_id: id(),
            member: Some(TrashMember {
                work_id,
                artifact_id,
                binding_id,
                file_id,
                file: Some(PublicationFile {
                    hash: file.hash,
                    size: file.size,
                    media_type: file.media_type,
                    ..Default::default()
                })
                .into(),
                ..Default::default()
            })
            .into(),
            origin: Some(TrashOrigin {
                view_version: 1,
                name: name.into(),
                parent_json: serde_json::to_vec(&DirectoryKey {
                    library: scope.space(),
                    view: DATE_TYPE_VIEW.into(),
                    node: "media".into(),
                    groups: vec![],
                })
                .unwrap(),
                ..Default::default()
            })
            .into(),
            ..Default::default()
        }
    };

    // 1. Class 1 (Platform, account-scoped) cross-account isolation:
    //    Account A and Account B share the exact same work/media IDs on an account-scoped provider.
    let acct_a_bytes = serde_json::to_vec(&serde_json::json!({
        "account_scope": "acct-a",
        "scope_mode": "account_scoped",
        "work": { "external_id": { "namespace": "trove.cloud:acct-a", "value": "item:42" }, "title": "Private A" },
        "media": { "external_id": { "namespace": "trove.cloud:acct-a", "value": "media:42" }, "name": "a.jpg", "kind": "image" }
    }))
    .unwrap();
    let acct_b_bytes = serde_json::to_vec(&serde_json::json!({
        "account_scope": "acct-b",
        "scope_mode": "account_scoped",
        "work": { "external_id": { "namespace": "trove.cloud:acct-b", "value": "item:42" }, "title": "Private B" },
        "media": { "external_id": { "namespace": "trove.cloud:acct-b", "value": "media:42" }, "name": "b.jpg", "kind": "image" }
    }))
    .unwrap();
    let meta_a = PublicationMetadata::parse(&acct_a_bytes).unwrap();
    let meta_b = PublicationMetadata::parse(&acct_b_bytes).unwrap();
    let key_a = meta_a
        .member_external_id("trove.cloud")
        .unwrap()
        .key()
        .unwrap();
    let key_b = meta_b
        .member_external_id("trove.cloud")
        .unwrap()
        .key()
        .unwrap();
    assert_ne!(key_a, key_b);

    let (wa, aa, ba, fa, file_a) = project_file(
        "a.jpg".into(),
        b"acct-a-bytes".to_vec(),
        "trove.cloud".into(),
        meta_a,
    )
    .await;
    let (_wb, _ab, _bb, _fb, _file_b) = project_file(
        "b.jpg".into(),
        b"acct-b-bytes".to_vec(),
        "trove.cloud".into(),
        meta_b,
    )
    .await;

    // Delete Account A's member -> Account A is suppressed, Account B is NOT suppressed!
    let receipt_a = store
        .delete_member(
            &platform,
            &scope,
            make_trash(wa, aa, ba, fa, file_a, "a.jpg"),
            || Ok(1_780_600_100_000),
        )
        .await
        .unwrap();
    let target_node = platform.identity().await.unwrap();
    let tx = store.begin().await.unwrap();
    let sub_req = SubmitJob {
        key: JobKey {
            namespace: "trove".into(),
            command_id: id(),
        },
        publication_scope: "scope-cloud".into(),
        target_node,
        plugin_id: "trove.cloud".into(),
        artifact: "v1".into(),
        space: scope.space(),
        parent_item_id: None,
        source: "cloud-root".into(),
        expected_root: None,
        incremental: Some(weft_ingest::jobs::IncrementalDiscovery::Initial),
        name: "cloud".into(),
        max_file_bytes: 1024 * 1024,
    };
    let target_a = SourceTarget {
        id: "t-a".into(),
        name: "a.jpg".into(),
        version: "v1".into(),
        size: Some(12),
        directory: false,
        public_metadata: acct_a_bytes,
    };
    let target_b = SourceTarget {
        id: "t-b".into(),
        name: "b.jpg".into(),
        version: "v1".into(),
        size: Some(12),
        directory: false,
        public_metadata: acct_b_bytes,
    };
    async fn check_excluded(
        tx: &DatabaseTransaction,
        req: &SubmitJob,
        target: &SourceTarget,
    ) -> bool {
        let key = (SUBSCRIBED_MEMBER_EXCLUSION.identity)(req, target)
            .unwrap()
            .expect("media target must resolve exclusion identity");
        (SUBSCRIBED_MEMBER_EXCLUSION.excluded)(tx, req, &key)
            .await
            .unwrap()
            .is_some()
    }
    assert!(
        check_excluded(&tx, &sub_req, &target_a).await,
        "deleted Account A member must be blocked cleanly on re-ingest"
    );
    assert!(
        !check_excluded(&tx, &sub_req, &target_b).await,
        "Account A deletion must NEVER suppress Account B with identical work/media IDs"
    );
    tx.commit().await.unwrap();

    // Restore Account A -> re-ingest is unblocked cleanly!
    store
        .restore_member(
            &platform,
            &scope,
            RestoreMemberRequest {
                command_id: id(),
                key: receipt_a.key,
                ..Default::default()
            },
            || Ok(1_780_600_200_000),
        )
        .await
        .unwrap();
    let tx = store.begin().await.unwrap();
    assert!(
        !check_excluded(&tx, &sub_req, &target_a).await,
        "restoring Account A member must end suppression"
    );
    tx.commit().await.unwrap();

    // 2. Class 2 (SingleFileTarget) & Class 3 (Local durable UUID):
    //    Import -> delete -> suppressed via unified `recently_deleted_excludes_publication` -> restore -> unblocked.
    let dummy = ItemFile {
        hash: String::new(),
        size: 0,
        media_type: "image/jpeg".into(),
    };
    let single_meta =
        PublicationMetadata::from_file("trove.alpha", "file:sf-9", "sf.jpg", &dummy, None);
    let single_key =
        MemberIdentity::single_file_target("trove.alpha", AccountScope::Shared, "file:sf-9")
            .key()
            .unwrap();
    let (ws, as_, bs, fs, file_s) = project_file(
        "sf.jpg".into(),
        b"single-file-bytes".to_vec(),
        "trove.alpha".into(),
        single_meta,
    )
    .await;
    let receipt_s = store
        .delete_member(
            &platform,
            &scope,
            make_trash(ws, as_, bs, fs, file_s, "sf.jpg"),
            || Ok(1_780_600_300_000),
        )
        .await
        .unwrap();
    assert!(
        ManagementStore::recently_deleted_excludes_publication_in_transaction(
            &store.connection,
            workspace,
            &single_key,
        )
        .await
        .unwrap()
    );
    store
        .restore_member(
            &platform,
            &scope,
            RestoreMemberRequest {
                command_id: id(),
                key: receipt_s.key,
                ..Default::default()
            },
            || Ok(1_780_600_400_000),
        )
        .await
        .unwrap();
    assert!(
        !ManagementStore::recently_deleted_excludes_publication_in_transaction(
            &store.connection,
            workspace,
            &single_key,
        )
        .await
        .unwrap()
    );

    let local_id = LocalMemberIdentity::new_v7(LocalPromotionEvidence::default()).unwrap();
    let local_key = MemberIdentity::local(local_id.clone()).key().unwrap();
    let local_meta =
        PublicationMetadata::from_local_member(local_id, "local-doc.jpg", &dummy, None).unwrap();
    let (wl, al, bl, fl, file_l) = project_file(
        "local-doc.jpg".into(),
        b"local-uuid-bytes".to_vec(),
        "weft.local-import".into(),
        local_meta,
    )
    .await;
    let receipt_l = store
        .delete_member(
            &platform,
            &scope,
            make_trash(wl, al, bl, fl, file_l, "local-doc.jpg"),
            || Ok(1_780_600_500_000),
        )
        .await
        .unwrap();
    assert!(
        ManagementStore::recently_deleted_excludes_publication_in_transaction(
            &store.connection,
            workspace,
            &local_key,
        )
        .await
        .unwrap()
    );
    store
        .restore_member(
            &platform,
            &scope,
            RestoreMemberRequest {
                command_id: id(),
                key: receipt_l.key,
                ..Default::default()
            },
            || Ok(1_780_600_600_000),
        )
        .await
        .unwrap();
    assert!(
        !ManagementStore::recently_deleted_excludes_publication_in_transaction(
            &store.connection,
            workspace,
            &local_key,
        )
        .await
        .unwrap()
    );

    drop((library, store));
    files.close().await.unwrap();
    owner.close().await.unwrap();
    std::sync::Arc::try_unwrap(platform)
        .ok()
        .unwrap()
        .close()
        .await
        .unwrap();
}

#[tokio::test]
async fn similar_media_origin_deletes_restores_and_reclaims_with_live_similarity_edges() {
    use trove_core::library::{
        Library,
        catalog::{
            self, Assertion, ExternalId, FILE_TYPE, Record, SIMILARITY_CLUSTER_NAMESPACE,
            SIMILARITY_CLUSTER_TYPE, SIMILARITY_MEMBER_RELATION, assertion_mutation,
            facts::{
                SIM_ALGO_VERSION, SIM_CLARITY_GRADE, SIM_CLARITY_SCORE, SIM_CLUSTER_KEY,
                SIM_EFFECTIVE_RESOLUTION, SIM_MEDIA_KIND, SIM_MEMBER_COUNT, SIM_RANK,
                SIM_SIMILARITY_BPS, SIM_SORT_ORDINAL, SIM_TIER, SIM_TIER_EXACT,
            },
            record_mutation,
        },
        views::{
            GroupBinding, GroupValue,
            presets::{DATE_TYPE_VIEW, NATIVE_VIEW, SIMILAR_MEDIA_VIEW},
        },
    };
    use weft_core::{files::FileStore, managed_files::ManagedFiles, service::Owner};

    let root = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", root.path().join("sim-trash.db").display());
    let owner = Owner::open(&url).await.unwrap();
    let platform = std::sync::Arc::new(Store::open(&url).await.unwrap());
    let mut store = ManagementStore::open(&platform).await.unwrap();
    store.attach_owner(&owner);
    let raw_files = FileStore::open(root.path().join("cas")).unwrap();
    let files = ManagedFiles::new(raw_files.clone());
    let workspace = "sim-trash";
    let scope = TrashScope::library_owner(workspace).unwrap();
    let space = scope.space();
    let library = Library::local(owner.clone(), workspace);
    library.catalog().initialize().await.unwrap();

    // Import one real CAS file so reclamation can also verify CAS authorization after expiry.
    let src = root.path().join("clip.mp4");
    std::fs::write(&src, b"similar-media-video-bytes").unwrap();
    let manifest = files.import_file(&src).await.unwrap();
    let content = PublicationFile {
        hash: manifest.hash.clone(),
        size: manifest.size,
        media_type: "video/mp4".into(),
        ..Default::default()
    };
    let source_key = trove_core::library::catalog::identity::MemberIdentity::single_file_target(
        "fixture",
        trove_core::library::catalog::identity::AccountScope::Shared,
        "sim-member-1",
    )
    .key()
    .unwrap();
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
                    title: "Dup Clip".into(),
                    properties: Default::default(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "artifact".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![ARTIFACT_TYPE.into()],
                    title: "clip.mp4".into(),
                    properties: [
                        (MEDIA_ROLE.into(), "primary".into()),
                        (EXTERNAL_ID_PROPERTY.into(), source_key.clone().into()),
                    ]
                    .into(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "file".into(),
                    kind: ItemContentKind::File,
                    types: vec![FILE_TYPE.into()],
                    title: "clip.mp4".into(),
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
    let work_id = created.created_items["work"].clone();
    let artifact_id = created.created_items["artifact"].clone();
    let binding_id = created.created_edges["binding"].clone();
    let file_id = created.created_items["file"].clone();

    // Link the file into a `01-exact` similarity cluster.
    let cluster_created = library
        .apply(
            id(),
            None,
            vec![
                record_mutation(
                    "cluster".into(),
                    Record {
                        type_id: SIMILARITY_CLUSTER_TYPE.into(),
                        title: "G00001".into(),
                        external_id: Some(ExternalId {
                            namespace: SIMILARITY_CLUSTER_NAMESPACE.into(),
                            value: "01-exact:G00001".into(),
                        }),
                        properties: [
                            (SIM_TIER.into(), SIM_TIER_EXACT.into()),
                            (SIM_MEDIA_KIND.into(), "video".into()),
                            (SIM_CLUSTER_KEY.into(), "G00001".into()),
                            (SIM_MEMBER_COUNT.into(), 2.into()),
                            (SIM_ALGO_VERSION.into(), 1.into()),
                        ]
                        .into(),
                    },
                )
                .unwrap(),
                assertion_mutation(
                    "sim-edge".into(),
                    SIMILARITY_MEMBER_RELATION.into(),
                    ItemRef::Temp("cluster".into()),
                    ItemRef::Id(file_id.clone()),
                    Assertion {
                        source: "trove:media-similarity".into(),
                        confirmed: true,
                        role: None,
                        properties: [
                            (SIM_CLUSTER_KEY.into(), "G00001".into()),
                            (SIM_RANK.into(), 2.into()),
                            (SIM_SORT_ORDINAL.into(), 10_002.into()),
                            (SIM_CLARITY_SCORE.into(), 8100.into()),
                            (SIM_CLARITY_GRADE.into(), "A".into()),
                            (SIM_EFFECTIVE_RESOLUTION.into(), 1080.into()),
                            (SIM_SIMILARITY_BPS.into(), 10_000.into()),
                            (SIM_MEDIA_KIND.into(), "video".into()),
                        ]
                        .into(),
                    },
                )
                .unwrap(),
            ],
        )
        .await
        .unwrap();
    let cluster_id = cluster_created.created_items["cluster"].clone();
    let sim_edge_id = cluster_created.created_edges["sim-edge"].clone();

    // Non-trash-capable view origins (e.g. `trove:native`) remain rejected.
    let rejected_origin = TrashOrigin {
        view_version: 1,
        name: "clip.mp4".into(),
        parent_json: serde_json::to_vec(&DirectoryKey {
            library: space.clone(),
            view: NATIVE_VIEW.into(),
            node: "native:root".into(),
            groups: Vec::new(),
        })
        .unwrap(),
        ..Default::default()
    };
    assert!(validate_origin(&scope, &rejected_origin).is_err());

    // `SIMILAR_MEDIA_VIEW` origin is accepted alongside `DATE_TYPE_VIEW`.
    let sim_origin = TrashOrigin {
        view_version: 1,
        name: "G00001 #02 [A 1080p Q81] Dup Clip.mp4".into(),
        parent_json: serde_json::to_vec(&DirectoryKey {
            library: space.clone(),
            view: SIMILAR_MEDIA_VIEW.into(),
            node: "similar_media:01-exact".into(),
            groups: vec![GroupBinding {
                node: "similar_media:tiers".into(),
                value: GroupValue::Branch {
                    id: SIM_TIER_EXACT.into(),
                },
            }],
        })
        .unwrap(),
        ..Default::default()
    };
    validate_origin(&scope, &sim_origin).unwrap();
    let _ = DATE_TYPE_VIEW;

    let mut trash_req = TrashMemberRequest {
        workspace_id: workspace.into(),
        command_id: id(),
        member: Some(TrashMember {
            work_id: work_id.clone(),
            artifact_id: artifact_id.clone(),
            binding_id: binding_id.clone(),
            file_id: file_id.clone(),
            file: Some(content.clone()).into(),
            ..Default::default()
        })
        .into(),
        origin: Some(sim_origin.clone()).into(),
        ..Default::default()
    };
    let receipt = store
        .delete_member(&platform, &scope, trash_req.clone(), || {
            Ok(1_780_700_000_000)
        })
        .await
        .unwrap();

    // Soft-delete hides the representation binding while leaving derived
    // `trove:similarity_member` edges untouched (`similar-media` renders strictly
    // through live visible representations).
    {
        let tx = store.begin().await.unwrap();
        let rep = publication_edge(&tx, &space, &binding_id)
            .await
            .unwrap()
            .unwrap();
        let sim = publication_edge(&tx, &space, &sim_edge_id)
            .await
            .unwrap()
            .unwrap();
        assert!(!rep.alive && !rep.visible);
        assert!(sim.alive && sim.visible);
        tx.rollback().await.unwrap();
    }

    // `read_page` (used by `list_recently_deleted`) and `export_active_deletion_suppressions`
    // accept `similar-media` origin cleanly.
    let listed = read_page(
        &store.connection,
        scope_entries(&scope).filter(entry::Column::State.eq(RECOVERABLE)),
        "",
        16,
    )
    .await
    .unwrap();
    assert_eq!(listed.entries.len(), 1);
    assert_eq!(
        listed.entries[0].origin.as_option().unwrap().name,
        sim_origin.name
    );
    let export = store
        .export_active_deletion_suppressions(workspace)
        .await
        .unwrap();
    assert_eq!(export.entries.len(), 1);
    assert!(export.unmapped_entries.is_empty());

    // Restore unhides the representation binding without touching retired/live similarity edges.
    store
        .restore_member(&platform, &scope, restore_request(&receipt), || {
            Ok(1_780_700_002_000)
        })
        .await
        .unwrap();
    {
        let tx = store.begin().await.unwrap();
        let rep = publication_edge(&tx, &space, &binding_id)
            .await
            .unwrap()
            .unwrap();
        let sim = publication_edge(&tx, &space, &sim_edge_id)
            .await
            .unwrap()
            .unwrap();
        assert!(rep.alive && rep.visible);
        assert!(sim.alive && sim.visible);
        tx.rollback().await.unwrap();
    }

    // Re-delete, add a brand-new live `trove:similarity_member` edge AFTER soft-delete,
    // expire, and confirm authority reclamation STILL releases CAS bytes!
    trash_req.command_id = id();
    let second = store
        .delete_member(&platform, &scope, trash_req, || Ok(1_780_700_100_000))
        .await
        .unwrap();
    let mut post_delete_sim_props = trove_core::library::ItemProperties::new();
    post_delete_sim_props.insert(SIM_CLUSTER_KEY.into(), "G00001".into());
    post_delete_sim_props.insert(SIM_RANK.into(), 3.into());
    post_delete_sim_props.insert(SIM_SORT_ORDINAL.into(), 10_003.into());
    post_delete_sim_props.insert(SIM_CLARITY_SCORE.into(), 8000.into());
    post_delete_sim_props.insert(SIM_CLARITY_GRADE.into(), "A".into());
    post_delete_sim_props.insert(SIM_EFFECTIVE_RESOLUTION.into(), 1080.into());
    post_delete_sim_props.insert(SIM_SIMILARITY_BPS.into(), 10_000.into());
    post_delete_sim_props.insert(SIM_MEDIA_KIND.into(), "video".into());
    library
        .apply(
            id(),
            None,
            vec![
                assertion_mutation(
                    "sim-edge-after-delete".into(),
                    SIMILARITY_MEMBER_RELATION.into(),
                    ItemRef::Id(cluster_id),
                    ItemRef::Id(file_id.clone()),
                    Assertion {
                        source: "trove:media-similarity".into(),
                        confirmed: true,
                        role: None,
                        properties: post_delete_sim_props,
                    },
                )
                .unwrap(),
            ],
        )
        .await
        .unwrap();
    let tx = store.begin().await.unwrap();
    assert_eq!(
        expire(&tx, Some(workspace), second.expires_at_ms)
            .await
            .unwrap(),
        1
    );
    tx.commit().await.unwrap();
    let run_id = uuid::Uuid::now_v7();
    let candidate = store
        .next_reclamation(workspace, "", second.expires_at_ms, run_id)
        .await
        .unwrap()
        .expect("expired reclamation candidate");
    let reclaimed = store
        .reclaim_expired(
            &platform,
            raw_files,
            candidate,
            weft_core::CancellationToken::new(),
            run_id,
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        reclaimed.state,
        reclamation::ReclamationState::Released,
        "live similarity_member edges must not block expired CAS reclamation: {reclaimed:?}"
    );
    let _ = catalog::SIMILARITY_CLUSTER_TYPE;

    drop((library, store));
    files.close().await.unwrap();
    owner.close().await.unwrap();
    std::sync::Arc::try_unwrap(platform)
        .ok()
        .unwrap()
        .close()
        .await
        .unwrap();
}
