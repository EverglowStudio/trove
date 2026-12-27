use super::*;
use crate::{
    api::{Mutation, Record, Source, Submit, record},
    store::subscriptions::{FileSettlement, RunOutcome},
    w2s_contracts::base_draft,
};
use trove_core::library::catalog::{
    SubscriptionItem,
    projection::{PublicationMetadata, PublishedFile},
};
use weft_ingest::jobs::{
    DiscoveryPage, JobClaim, JobError, JobKey, JobStore, OfflineVersionPinEntry,
    OfflineVersionPinScope, PublicationObject, SourceTarget, SubmitJob, publish_job_target,
};

fn id() -> String {
    uuid::Uuid::now_v7().to_string()
}

fn target(name: &str, envelope: &Value, file: &ItemFile) -> SourceTarget {
    SourceTarget {
        id: name.into(),
        name: "page.jpg".into(),
        version: "v1".into(),
        size: Some(file.size),
        directory: false,
        public_metadata: serde_json::to_vec(envelope).unwrap(),
    }
}

impl Fixture {
    async fn one_time(&self) -> SubmitJob {
        let source_id = id();
        self.store
            .mutate(Mutation {
                command_id: id(),
                record: Some(Record {
                    value: Some(record::Value::Source(
                        Source {
                            id: source_id.clone(),
                            workspace_id: self.library.space().workspace_id,
                            provider: PROVIDER.into(),
                            execution_node_id: self.store.node_id.clone(),
                            remote_id: id(),
                            label: "Gallery".into(),
                            entry_name: "page.jpg".into(),
                            enabled: true,
                            ..Default::default()
                        }
                        .into(),
                    )),
                    ..Default::default()
                })
                .into(),
                ..Default::default()
            })
            .await
            .unwrap();
        let (binding, _) = self
            .store
            .bind_job(Submit {
                command_id: id(),
                source_id,
                artifact: "v1".into(),
                max_file_bytes: 1024,
                start: Some(false),
                ..Default::default()
            })
            .await
            .unwrap();
        binding.request
    }

    async fn directory(&self, claim: &JobClaim) -> String {
        let jobs = JobStore::new(&self.platform);
        let root = jobs
            .record_root(
                claim,
                SourceTarget {
                    id: claim.snapshot().request.source.clone(),
                    name: "directory".into(),
                    version: "v1".into(),
                    size: None,
                    directory: true,
                    public_metadata: Vec::new(),
                },
            )
            .await
            .unwrap();
        jobs.pin_publication(claim, &root.key).await.unwrap();
        jobs.prepare(claim, &root.key, None).await.unwrap();
        publish_job_target(&self.platform, claim, &root.key)
            .await
            .unwrap();
        root.key
    }

    async fn project_target(
        &self,
        claim: &JobClaim,
        source: &SourceTarget,
        file: &ItemFile,
        register_now: bool,
    ) -> PublicationObject {
        let jobs = JobStore::new(&self.platform);
        let key = source.key();
        let stage = format!("{}.part", id());
        jobs.pin_publication(claim, &key).await.unwrap();
        jobs.start_staging(claim, &key, &stage).await.unwrap();
        jobs.progress(claim, &key, &stage, file.size).await.unwrap();
        jobs.prepare(claim, &key, Some(file.clone())).await.unwrap();
        jobs.sealed(claim, &key, &file.hash, file.size)
            .await
            .unwrap();
        let receipt = publish_job_target(&self.platform, claim, &key)
            .await
            .unwrap();
        let object = receipt.object;
        let public = PublicationMetadata::parse(&source.public_metadata).unwrap();
        self.store
            .project_subscribed_member(
                &self.platform,
                &self.library,
                PROVIDER,
                PublishedFile {
                    item_id: &object.item_id,
                    file: Some(file),
                    ..Default::default()
                },
                &public,
                public.variant_key(),
                Some(&object.reference),
            )
            .await
            .unwrap();
        if register_now {
            register(
                &self.library,
                &self.store,
                PROVIDER,
                &public,
                &object.item_id,
            )
            .await
            .unwrap();
        }
        jobs.mark_projected(&claim.snapshot().request.key, &key)
            .await
            .unwrap();
        object
    }

    pub(super) async fn managed(&self, bytes: &[u8], envelope: Value) -> PublicationObject {
        let jobs = JobStore::new(&self.platform);
        let request = self.one_time().await;
        let claim = jobs
            .claim(&request.key, &request.target_node, "fixture", 60_000)
            .await
            .unwrap();
        let file = self.file(bytes).await;
        let source = target(&request.source, &envelope, &file);
        jobs.record_root(&claim, source.clone()).await.unwrap();
        let object = self.project_target(&claim, &source, &file, false).await;
        jobs.complete(&claim).await.unwrap();
        object
    }

    async fn subscribed(
        &self,
        envelope: Value,
        register_now: bool,
    ) -> (SubscriptionItem, JobKey, PublicationObject) {
        let space = self.library.space();
        let item = self
            .library
            .catalog()
            .ensure_subscription(
                id(),
                base_draft(&self.store.node_id, PROVIDER, "creator", None),
            )
            .await
            .unwrap();
        let now = self.store.now_ms();
        self.store
            .observe_subscription(&space.workspace_id, &item, now)
            .await
            .unwrap();
        let run = self
            .store
            .admit_subscription(&space.workspace_id, &item, "v1", None, None, now)
            .await
            .unwrap()
            .unwrap();
        let jobs = JobStore::new(&self.platform);
        let key = store::job_key(&run.command_id).unwrap();
        let claim = jobs
            .claim(&key, &self.store.node_id, "fixture", 60_000)
            .await
            .unwrap();
        let root = self.directory(&claim).await;
        let file = self.file(b"subscription page").await;
        let child = target("selected-page", &envelope, &file);
        jobs.record_page(
            &claim,
            &root,
            &[],
            DiscoveryPage {
                targets: std::slice::from_ref(&child),
                candidate_checkpoint: b"head",
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let object = self
            .project_target(&claim, &child, &file, register_now)
            .await;
        jobs.complete(&claim).await.unwrap();
        self.store
            .finish_subscription(
                Some(&item),
                &run,
                RunOutcome {
                    state: "completed",
                    discovered: 1,
                    skipped: 0,
                    skip_counts: Default::default(),
                    published: 1,
                    files: FileSettlement {
                        checkpoint: Some(b"head".to_vec()),
                        all_expected_published_and_projected: true,
                        ..Default::default()
                    },
                    error: None,
                    retry_after_ms: 0,
                    diagnostic_label: None,
                    paused_credential_revision: None,
                },
                now,
            )
            .await
            .unwrap();
        (item, key, object)
    }

    async fn set_enabled(&self, item: &SubscriptionItem, enabled: bool) -> SubscriptionItem {
        let mut config = item.subscription.config.clone();
        config.enabled = enabled;
        self.library
            .catalog()
            .update_subscription(id(), item.item_id.clone(), item.revision, config, false)
            .await
            .unwrap()
    }
}

impl Fixture {
    async fn replay_page(
        &self,
        key: &JobKey,
        source: SourceTarget,
    ) -> weft_ingest::jobs::JobResult<bool> {
        self.replay_with_reason(
            key,
            source,
            weft_ingest::jobs::SkipReason::AlreadyDownloaded,
        )
        .await
    }

    async fn replay_with_reason(
        &self,
        key: &JobKey,
        source: SourceTarget,
        expected: weft_ingest::jobs::SkipReason,
    ) -> weft_ingest::jobs::JobResult<bool> {
        let (claim, resolved) = self.resolve_replay(key, source).await;
        self.settle_replay(claim, resolved, expected).await
    }

    async fn resolve_replay(
        &self,
        key: &JobKey,
        source: SourceTarget,
    ) -> (JobClaim, weft_ingest::jobs::TargetSnapshot) {
        let mut request = self.store.binding(&key.command_id).await.unwrap().request;
        request.key.command_id = id();
        request.incremental = Some(weft_ingest::jobs::IncrementalDiscovery::Backfill {
            after: b"start".to_vec(),
            through: b"end".to_vec(),
        });
        let jobs = JobStore::new(&self.platform);
        jobs.submit(request.clone()).await.unwrap();
        let claim = jobs
            .claim(&request.key, &request.target_node, "replay", 60_000)
            .await
            .unwrap()
            .with_target_exclusion(crate::recently_deleted::SUBSCRIBED_MEMBER_EXCLUSION);
        let root = self.directory(&claim).await;
        let unresolved = SourceTarget {
            version: String::new(),
            public_metadata: Vec::new(),
            size: None,
            ..source.clone()
        };
        let page = jobs
            .record_page(
                &claim,
                &root,
                &[],
                DiscoveryPage {
                    targets: &[unresolved],
                    candidate_checkpoint: b"end",
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert!(!jobs.exclude_if_needed(&claim, &page[0]).await.unwrap());
        let resolved = jobs.resolved(&claim, &page[0].key, source).await.unwrap();
        (claim, resolved)
    }

    async fn settle_replay(
        &self,
        claim: JobClaim,
        resolved: weft_ingest::jobs::TargetSnapshot,
        expected: weft_ingest::jobs::SkipReason,
    ) -> weft_ingest::jobs::JobResult<bool> {
        let jobs = JobStore::new(&self.platform);
        let skipped = jobs.exclude_if_needed(&claim, &resolved).await?;
        if skipped {
            use weft_ingest::jobs::SkipUnit;
            let completed = jobs.complete(&claim).await.unwrap();
            assert_eq!(completed.published_files, 0);
            assert_eq!(completed.confirmed_skips, 1);
            assert_eq!(
                completed.skip_counts.iter().collect::<Vec<_>>(),
                [(SkipUnit::Attachment, expected, 1)]
            );
        }
        Ok(skipped)
    }
}

#[tokio::test]
async fn direct_page_replay_skips_only_a_live_same_version_default_publication() {
    let f = Fixture::new().await;
    let jobs = JobStore::new(&f.platform);
    let (_, key, object) = f.subscribed(page(7), false).await;
    let file = object.file.as_ref().unwrap();
    assert!(
        f.platform
            .has_ready_file(&file.hash, file.size)
            .await
            .unwrap()
    );
    let incoming = target("selected-page", &direct(7), file);
    assert!(f.replay_page(&key, incoming.clone()).await.unwrap());
    assert_eq!(
        jobs.publication_object(&object.reference)
            .await
            .unwrap()
            .as_ref(),
        Some(&object)
    );
    let mut changed = incoming.clone();
    changed.version = "v2".into();
    let mut wrong_size = incoming.clone();
    wrong_size.size = Some(file.size + 1);
    let mut unknown_size = incoming.clone();
    unknown_size.size = None;
    let mut unproven = direct(7);
    unproven["media"]["ext"] = json!({"quality":"direct"});
    let mut verified = direct(7);
    verified["media"]["variant_key"] = "source".into();
    verified["media"]["is_preferred"] = true.into();
    verified["media"]["ext"]["quality"] = "verified".into();
    for other in [
        changed,
        wrong_size,
        unknown_size,
        target("selected-page", &direct(8), file),
        target("selected-page", &unproven, file),
        target("selected-page", &verified, file),
    ] {
        assert!(matches!(
            f.replay_page(&key, other).await,
            Err(JobError::Conflict)
        ));
    }
    f.library
        .apply(
            id(),
            None,
            vec![ItemMutation::Delete {
                item: ItemRef::Id(object.item_id),
            }],
        )
        .await
        .unwrap();
    assert!(matches!(
        f.replay_page(&key, incoming).await,
        Err(JobError::Conflict)
    ));
}

async fn deletion_case(f: &Fixture) -> (JobKey, SourceTarget, crate::api::TrashMemberRequest) {
    use crate::api::{PublicationFile, TrashMember, TrashMemberRequest, TrashOrigin};
    use trove_core::library::views::{DirectoryKey, presets::DATE_TYPE_VIEW};
    let (_, key, object) = f.subscribed(page(7), false).await;
    let file = object.file.unwrap();
    let incoming = target("selected-page", &direct(7), &file);
    let parents = f
        .library
        .query(
            ItemQuery {
                scope: ItemQueryScope::Parents {
                    child: object.item_id.clone(),
                    relation: ARTIFACT_FILE_RELATION.into(),
                },
                predicate: Default::default(),
                order: vec![],
            },
            String::new(),
            1,
        )
        .await
        .unwrap();
    let edge = parents.entries[0].edge.as_ref().unwrap();
    let work = f
        .library
        .catalog()
        .works_for_file(&object.item_id)
        .await
        .unwrap();
    let request = TrashMemberRequest {
        workspace_id: "inventory".into(),
        command_id: id(),
        member: Some(TrashMember {
            work_id: work[0].summary.id.clone(),
            artifact_id: edge.parent.clone(),
            binding_id: edge.id.clone(),
            file_id: object.item_id,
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
            name: "page.jpg".into(),
            parent_json: serde_json::to_vec(&DirectoryKey {
                library: f.library.space(),
                view: DATE_TYPE_VIEW.into(),
                node: "media".into(),
                groups: vec![],
            })
            .unwrap(),
            ..Default::default()
        })
        .into(),
        ..Default::default()
    };
    (key, incoming, request)
}

#[tokio::test]
async fn direct_page_replay_respects_deleted_member() {
    use crate::recently_deleted::TrashScope;
    let f = Fixture::new().await;
    let (key, incoming, request) = deletion_case(&f).await;
    f.store
        .delete_member(
            &f.platform,
            &TrashScope::library_owner("inventory").unwrap(),
            request,
            || Ok(f.store.now_ms()),
        )
        .await
        .unwrap();
    assert!(
        f.replay_with_reason(&key, incoming, weft_ingest::jobs::SkipReason::Suppressed)
            .await
            .unwrap()
    );
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires an isolated PostgreSQL database"]
async fn postgres_direct_page_replay_queued_behind_member_deletion() {
    use crate::recently_deleted::TrashScope;
    use sea_orm::{
        ConnectionTrait, TransactionTrait,
        sea_query::{Alias, Expr, ExprTrait, Func, Query},
    };
    use weft_storage::items::publication::lock_existing_publication_space;

    async fn wait_for_locks(f: &Fixture, count: usize) {
        let query = Query::select()
            .column("pid")
            .from("pg_stat_activity")
            .and_where(Expr::col("datname").eq(Func::cust(Alias::new("current_database"))))
            .and_where(Expr::col("wait_event_type").eq("Lock"))
            .to_owned();
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            while f
                .store
                .poll_connection
                .query_all(&query)
                .await
                .unwrap()
                .len()
                != count
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("expected transactions waiting on the publication space");
    }

    let url = std::env::var("TROVE_TEST_DATABASE_URL").unwrap();
    assert!(url.starts_with("postgres:") || url.starts_with("postgresql:"));
    Owner::migrate(&url).await.unwrap();
    let f = Fixture::open(tempfile::tempdir().unwrap(), &url).await;
    let (key, incoming, request) = deletion_case(&f).await;
    assert!(f.replay_page(&key, incoming.clone()).await.unwrap());
    let (claim, resolved) = f.resolve_replay(&key, incoming).await;

    // Both transactions must wait on the same space. The replay must read
    // suppression after the preceding deletion has committed.
    let gate = f.store.connection.begin().await.unwrap();
    lock_existing_publication_space(&gate, &f.library.space())
        .await
        .unwrap()
        .unwrap();
    let scope = TrashScope::library_owner("inventory").unwrap();
    let mut delete = Box::pin(
        f.store
            .delete_member(&f.platform, &scope, request, || Ok(f.store.now_ms())),
    );
    tokio::select! {
        _ = &mut delete => panic!("deletion passed the gate"),
        _ = wait_for_locks(&f, 1) => {}
    }
    let mut replay =
        Box::pin(f.settle_replay(claim, resolved, weft_ingest::jobs::SkipReason::Suppressed));
    tokio::select! {
        _ = &mut delete => panic!("deletion passed the gate"),
        _ = &mut replay => panic!("replay passed the gate"),
        _ = wait_for_locks(&f, 2) => {}
    }
    gate.commit().await.unwrap();
    let (deleted, skipped) = tokio::join!(delete, replay);
    deleted.unwrap();
    assert!(skipped.unwrap());
}

#[tokio::test]
async fn direct_page_replay_accepts_preferred_reading_copy() {
    let f = Fixture::new().await;
    let (_, key, object) = f.subscribed(page(7), false).await;
    let mut preferred = direct(7);
    preferred["media"]["is_preferred"] = true.into();
    let source = target("selected-page", &preferred, object.file.as_ref().unwrap());
    assert!(f.replay_page(&key, source).await.unwrap());
}

#[tokio::test]
async fn direct_page_replay_after_verified_replacement_requires_ready_matching_revision() {
    use weft_storage::items::{LocalFileFact, LocalFileStatus};
    let f = Fixture::new().await;
    let (_, key, object) = f.subscribed(page(7), false).await;
    let old = object.file.as_ref().unwrap();
    let file = f.file(b"full resolution").await;
    let new_id = f
        .library
        .apply(
            id(),
            None,
            vec![ItemMutation::Create {
                temp_id: "new".into(),
                kind: ItemContentKind::File,
                types: vec![],
                title: "source.jpg".into(),
                file: Some(file.clone()),
                properties: Default::default(),
            }],
        )
        .await
        .unwrap()
        .created_items["new"]
        .clone();
    let mut verified = direct(7);
    verified["media"]["variant_key"] = "source".into();
    verified["media"]["is_preferred"] = true.into();
    verified["media"]["ext"]["quality"] = "verified".into();
    Box::pin(f.library.catalog().project_quality_upgrade(
        PROVIDER,
        PublishedFile {
            item_id: &new_id,
            file: Some(&file),
            ..Default::default()
        },
        &PublicationMetadata::parse(&serde_json::to_vec(&verified).unwrap()).unwrap(),
        &object.item_id,
        old,
        "r1",
    ))
    .await
    .unwrap();
    let incoming = target("selected-page", &direct(7), old);
    assert!(matches!(
        f.replay_page(&key, incoming.clone()).await,
        Err(JobError::Conflict)
    ));
    f.platform
        .item_record_file_fact(
            &f.library.space(),
            &new_id,
            &LocalFileFact {
                hash: file.hash.clone(),
                size: file.size,
                status: LocalFileStatus::Ready,
                verified_bytes: file.size,
            },
            false,
        )
        .await
        .unwrap();
    let mut changed = direct(7);
    changed["media"]["ext"]["quality_revision"] = "r2".into();
    assert!(matches!(
        f.replay_page(&key, target("selected-page", &changed, old))
            .await,
        Err(JobError::Conflict)
    ));
    assert!(f.replay_page(&key, incoming.clone()).await.unwrap());
    assert_eq!(
        JobStore::new(&f.platform)
            .publication_object(&object.reference)
            .await
            .unwrap()
            .as_ref(),
        Some(&object)
    );
    f.library
        .apply(
            id(),
            None,
            vec![ItemMutation::Delete {
                item: ItemRef::Id(new_id),
            }],
        )
        .await
        .unwrap();
    assert!(matches!(
        f.replay_page(&key, incoming).await,
        Err(JobError::Conflict)
    ));
}

#[tokio::test]
async fn direct_page_replay_requires_the_same_visible_member_after_byte_deduplication() {
    let f = Fixture::new().await;
    let file = f.file(b"subscription page").await;
    f.library
        .apply(
            id(),
            None,
            (0..store::MAX_PAGE)
                .map(|n| ItemMutation::Create {
                    temp_id: format!("copy{n}"),
                    kind: ItemContentKind::File,
                    types: vec![],
                    title: "copy.jpg".into(),
                    file: Some(file.clone()),
                    properties: Default::default(),
                })
                .collect(),
        )
        .await
        .unwrap();
    let displayed = f.publish(b"subscription page", page(7)).await;
    let (_, key, object) = f.subscribed(page(7), false).await;
    assert_ne!(object.item_id, displayed);
    let source = target("selected-page", &direct(7), object.file.as_ref().unwrap());
    assert!(f.replay_page(&key, source.clone()).await.unwrap());
    f.publish(b"subscription page", page(8)).await;
    f.library
        .apply(
            id(),
            None,
            vec![ItemMutation::Delete {
                item: ItemRef::Id(displayed),
            }],
        )
        .await
        .unwrap();
    assert!(matches!(
        f.replay_page(&key, source).await,
        Err(JobError::Conflict)
    ));
}

#[tokio::test]
async fn missed_registration_recovers_compacted_subscription_and_rejects_disabled_pages() {
    for envelope in [page(7), direct(7)] {
        let f = Fixture::new().await;
        let jobs = JobStore::new(&f.platform);
        let (item, key, object) = f.subscribed(envelope, false).await;
        let empty = Evidence::default();
        assert_eq!(
            f.store
                .quality_stats("inventory", PROVIDER, "source")
                .await
                .unwrap()
                .ready,
            0
        );
        let receipt = jobs.compact_completed(&key).await.unwrap();
        assert_ne!(receipt.root, object.reference);
        assert!(matches!(
            jobs.target(&key, &object.reference.target_key).await,
            Err(JobError::NotFound)
        ));
        let disabled = f.set_enabled(&item, false).await;
        let scan = f.scan(&empty).await;
        assert_eq!(scan.excluded, 1, "{scan:?}");
        assert!(scan.candidates.is_empty());
        let enabled = f.set_enabled(&disabled, true).await;
        let scan = f.scan(&empty).await;
        let [candidate] = scan.candidates.as_slice() else {
            panic!("{scan:?}")
        };
        assert_eq!(candidate.file_id, object.item_id);
        assert_eq!(
            candidate.subscription_id.as_deref(),
            Some(item.item_id.as_str())
        );
        assert!(f.current(candidate, &empty).await);
        f.set_enabled(&enabled, false).await;
        assert!(!f.current(candidate, &empty).await);
    }
}

#[tokio::test]
async fn unrelated_unresolved_targets_do_not_block_registration_or_recheck() {
    let f = Fixture::new().await;
    let jobs = JobStore::new(&f.platform);
    let other = f.one_time().await;
    let claim = jobs
        .claim(&other.key, &other.target_node, "other", 60_000)
        .await
        .unwrap();
    let root = f.directory(&claim).await;
    let backlog: Vec<_> = (0..store::MAX_PAGE)
        .map(|i| SourceTarget {
            id: format!("pending-{i}"),
            name: format!("pending-{i}.jpg"),
            version: "v1".into(),
            size: None,
            directory: false,
            public_metadata: vec![],
        })
        .collect();
    let pending = jobs
        .record_page(
            &claim,
            &root,
            &[],
            DiscoveryPage {
                targets: &backlog,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(pending.len(), 128);
    assert!(pending.iter().all(|entry| entry.intent.is_none()));
    let (item, key, object) = f.subscribed(direct(3), true).await;
    let lease = f
        .store
        .quality_claim("inventory", PROVIDER, "source", 60_000, None)
        .await
        .unwrap()
        .expect("newly projected page must be registered immediately");
    assert_eq!(lease.candidate.subscription_id, Some(item.item_id));
    assert_eq!(lease.candidate.file_id, object.item_id);
    assert!(f.current(&lease.candidate, &Evidence::default()).await);
    jobs.compact_completed(&key).await.unwrap();
    assert_eq!(
        f.scan(&Evidence::default()).await.candidates,
        vec![lease.candidate.clone()]
    );
    assert!(f.current(&lease.candidate, &Evidence::default()).await);
}

#[tokio::test]
async fn orphaned_subscription_never_becomes_a_one_time_import() {
    use crate::store::entities::binding;
    use sea_orm::EntityTrait;
    let f = Fixture::new().await;
    let (_, key, _) = f.subscribed(direct(15), false).await;
    JobStore::new(&f.platform)
        .compact_completed(&key)
        .await
        .unwrap();
    let empty = Evidence::default();
    let scan = f.scan(&empty).await;
    let [candidate] = scan.candidates.as_slice() else {
        panic!("{scan:?}")
    };
    binding::Entity::delete_by_id(key.command_id)
        .exec(&f.store.connection)
        .await
        .unwrap();
    assert!(!f.current(candidate, &empty).await);
    let proof = [row(15, b"subscription page", "direct")]
        .into_iter()
        .collect();
    let scan = f.scan(&proof).await;
    assert!(scan.candidates.is_empty());
    assert_eq!(scan.unknown, 1);
}

#[tokio::test]
async fn offline_version_pin_is_not_a_direct_publication_receipt() {
    use weft_storage::items::{LocalFileFact, LocalFileStatus};
    let f = Fixture::new().await;
    let request = f.one_time().await;
    let item_id = f.publish(b"offline", page(19)).await;
    let file = f
        .library
        .get(item_id.clone())
        .await
        .unwrap()
        .summary
        .file
        .unwrap();
    f.platform
        .item_record_file_fact(
            &request.space,
            &item_id,
            &LocalFileFact {
                hash: file.hash.clone(),
                size: file.size,
                status: LocalFileStatus::Ready,
                verified_bytes: file.size,
            },
            false,
        )
        .await
        .unwrap();
    let pin = OfflineVersionPinEntry {
        scope: OfflineVersionPinScope {
            namespace: request.key.namespace,
            publication_scope: request.publication_scope,
            plugin_id: request.plugin_id,
            target_node: request.target_node,
            space: request.space,
        },
        canonical_id: request.source,
        target_key: None,
        version_pin: "v1".into(),
        item_id,
        file_hash: file.hash,
        file_size: file.size,
    };
    let report = JobStore::new(&f.platform)
        .register_offline_version_pins(&[pin])
        .await
        .unwrap();
    assert_eq!(report.inserted, 1);
    f.publish(b"unscoped", direct(20)).await;
    let scan = f.scan(&Evidence::default()).await;
    assert!(scan.candidates.is_empty());
    assert_eq!(scan.unknown, 2);
    let proof = [row(19, b"offline", "direct")].into_iter().collect();
    assert_eq!(f.scan(&proof).await.candidates.len(), 1);
}

#[tokio::test]
async fn published_slot_after_a_full_page_of_reservations_is_still_found() {
    use crate::recently_deleted::ownership::LogicalFileOwner;
    use weft_ingest::jobs::PublicationRef;
    let f = Fixture::new().await;
    let object = f.managed(b"selected", page(12)).await;
    let owner = LogicalFileOwner {
        source_provider: PROVIDER.into(),
        work_key: external(PROVIDER, WORK).unwrap().key().unwrap(),
        member_key: member_id(PROVIDER, WORK, "book-18:page:12")
            .unwrap()
            .key()
            .unwrap(),
        variant_key: facts::DEFAULT_VARIANT_KEY.into(),
    };
    let tx = f.store.begin().await.unwrap();
    for n in 0..store::MAX_PAGE {
        let reference = PublicationRef {
            namespace: object.reference.namespace.clone(),
            // This scope sorts before every management scope digest.
            publication_scope: "0".into(),
            target_key: format!("{n:064x}"),
        };
        ManagementStore::reserve_publication_owner_in_transaction(
            &tx,
            &reference,
            "inventory",
            &owner,
            None,
        )
        .await
        .unwrap();
    }
    tx.commit().await.unwrap();
    let scan = f.scan(&Evidence::default()).await;
    let [candidate] = scan.candidates.as_slice() else {
        panic!("{scan:?}")
    };
    assert_eq!(candidate.file_id, object.item_id);
    assert_eq!(candidate.subscription_id, None);
}
