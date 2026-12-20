use super::{
    Management, WorkBodyConflictResolution,
    scheduler::{ProjectionFailure, publications, publications::Publications},
};
use crate::{
    Error, ManagementStore,
    api::*,
    recently_deleted::TrashScope,
    store::records::{BodyConflictWriteHooks, TargetProjectionBodyState},
};
use std::{collections::BTreeSet, path::Path, sync::Arc, time::Duration};
use tokio::sync::oneshot;
use tokio_util::sync::CancellationToken;
use trove_core::library::{
    ItemFile, Library,
    catalog::{
        facts::SUMMARY_PROPERTY,
        identity::AccountScope,
        projection::{PublicationMetadata, WorkBodyPatch, WorkMetadataPatch},
    },
};
use weft_core::{files::FileStore, managed_files::ManagedFiles, service::Owner};
use weft_host_logging::Logging;
use weft_ingest::{
    Config, IngestRuntime,
    jobs::{
        DiscoveryPage, IncrementalDiscovery, JobKey, JobRecord, JobStore, SourceTarget, SubmitJob,
        publish_job_target,
    },
};
use weft_plugin_sdk::TargetCheckpoint;

fn new_id() -> String {
    uuid::Uuid::now_v7().to_string()
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ProjectionMode {
    OrdinaryFile,
    SubscriptionFile,
    ZeroMediaOrdinary,
    ZeroMediaSubscription,
}

impl ProjectionMode {
    fn is_subscription(self) -> bool {
        matches!(self, Self::SubscriptionFile | Self::ZeroMediaSubscription)
    }

    fn is_zero_media(self) -> bool {
        matches!(self, Self::ZeroMediaOrdinary | Self::ZeroMediaSubscription)
    }

    fn tag(self) -> &'static str {
        match self {
            Self::OrdinaryFile => "ord-file",
            Self::SubscriptionFile => "sub-file",
            Self::ZeroMediaOrdinary => "ord-zm",
            Self::ZeroMediaSubscription => "sub-zm",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum FaultScenario {
    BeforeWriteInterrupt,
    MidTxInterrupt,
    AfterCommitInterrupt,
    MidTxStorageFailure,
    MissingFenceReplayHeal,
}

impl FaultScenario {
    fn tag(self) -> &'static str {
        match self {
            Self::BeforeWriteInterrupt => "before-write",
            Self::MidTxInterrupt => "mid-tx",
            Self::AfterCommitInterrupt => "after-commit",
            Self::MidTxStorageFailure => "storage-fail",
            Self::MissingFenceReplayHeal => "missing-fence-heal",
        }
    }
}

struct ScenarioFixture {
    workspace: String,
    req: SubmitJob,
    work_id: String,
    work_key: String,
    key_a: String,
    key_b: String,
    key_c: String,
    provider_body: String,
    user_summary: String,
    user_body: String,
}

async fn setup_scenario_fixture(
    db_url: &str,
    cas_dir: &Path,
    mode: ProjectionMode,
    scenario: FaultScenario,
) -> ScenarioFixture {
    let tag = format!("{}-{}-{}", mode.tag(), scenario.tag(), new_id());
    let workspace = format!("p0-ws-{tag}");
    let owner = Owner::open(db_url).await.unwrap();
    let platform = Arc::new(weft_storage::Store::open(db_url).await.unwrap());
    let mut store = ManagementStore::open(&platform).await.unwrap();
    store.attach_owner(&owner);
    let files = ManagedFiles::new(FileStore::open(cas_dir.join(format!("cas-{tag}"))).unwrap());
    let jobs = JobStore::new(&platform);
    let library = Library::local(owner.clone(), &workspace);
    let space = library.space();
    library.catalog().initialize().await.unwrap();

    let provider_body = format!(
        "PROVIDER_BODY_{tag}\n{}\nPROVIDER_BODY_END",
        "Provider long body text that must NOT overwrite user edits. ".repeat(64)
    );
    let user_summary = format!("USER_SUMMARY_{tag}");
    let user_body = format!(
        "USER_BODY_{tag}\n{}\nUSER_BODY_END",
        "User edited unlocked body protected across crash and failover. ".repeat(64)
    );

    let work_ext_value = format!("post:shared-{tag}");
    let other_ext_value = format!("post:healthy-{tag}");
    let seed_work_meta = serde_json::to_vec(&serde_json::json!({
        "work": {
            "external_id": { "namespace": "trove.alpha", "value": work_ext_value },
            "title": format!("Shared Work {tag}"),
            "body": provider_body,
            "body_format": "markdown"
        }
    }))
    .unwrap();
    let (meta_a, meta_b, meta_c) = if mode.is_zero_media() {
        let m_a = serde_json::to_vec(&serde_json::json!({
            "work": {
                "external_id": { "namespace": "trove.alpha", "value": work_ext_value },
                "title": format!("Shared Work {tag}"),
                "body": provider_body,
                "body_format": "markdown"
            }
        }))
        .unwrap();
        let m_b = m_a.clone();
        let m_c = serde_json::to_vec(&serde_json::json!({
            "work": {
                "external_id": { "namespace": "trove.alpha", "value": other_ext_value },
                "title": format!("Healthy Work {tag}"),
                "body": provider_body,
                "body_format": "markdown"
            }
        }))
        .unwrap();
        (m_a, m_b, m_c)
    } else {
        let m_a = serde_json::to_vec(&serde_json::json!({
            "work": {
                "external_id": { "namespace": "trove.alpha", "value": work_ext_value },
                "title": format!("Shared Work {tag}"),
                "body": provider_body,
                "body_format": "markdown"
            },
            "media": {
                "external_id": { "namespace": "trove.alpha", "value": format!("media:a-{tag}") },
                "name": "a.mp4",
                "kind": "video",
                "mime": "video/mp4"
            }
        }))
        .unwrap();
        let m_b = serde_json::to_vec(&serde_json::json!({
            "work": {
                "external_id": { "namespace": "trove.alpha", "value": work_ext_value },
                "title": format!("Shared Work {tag}"),
                "body": provider_body,
                "body_format": "markdown"
            },
            "media": {
                "external_id": { "namespace": "trove.alpha", "value": format!("media:b-{tag}") },
                "name": "b.mp4",
                "kind": "video",
                "mime": "video/mp4"
            }
        }))
        .unwrap();
        let m_c = serde_json::to_vec(&serde_json::json!({
            "work": {
                "external_id": { "namespace": "trove.alpha", "value": other_ext_value },
                "title": format!("Healthy Work {tag}"),
                "body": provider_body,
                "body_format": "markdown"
            },
            "media": {
                "external_id": { "namespace": "trove.alpha", "value": format!("media:c-{tag}") },
                "name": "c.mp4",
                "kind": "video",
                "mime": "video/mp4"
            }
        }))
        .unwrap();
        (m_a, m_b, m_c)
    };

    let seed_parsed = PublicationMetadata::parse(&seed_work_meta).unwrap();
    let parsed_a = PublicationMetadata::parse(&meta_a).unwrap();
    let work_id = Box::pin(library.catalog().project_work_metadata(
        "trove.alpha",
        None,
        None,
        &seed_parsed,
    ))
    .await
    .unwrap();
    let work_key = parsed_a
        .work_external_id_scoped("trove.alpha", &AccountScope::Shared)
        .unwrap()
        .key()
        .unwrap();
    let baseline_a = store
        .capture_target_body_baseline(
            &library,
            "trove.alpha",
            None,
            &parsed_a,
            mode.is_subscription(),
        )
        .await
        .unwrap();

    // Concurrent unlocked user edit to BOTH summary and body.
    library
        .catalog()
        .patch_work_metadata(
            &work_id,
            &WorkMetadataPatch {
                summary: Some(user_summary.clone()),
                body: WorkBodyPatch::Set {
                    text: user_body.clone(),
                },
                ..Default::default()
            },
            None,
            None,
        )
        .await
        .unwrap();

    let req = SubmitJob {
        key: JobKey {
            namespace: "trove".into(),
            command_id: new_id(),
        },
        publication_scope: format!("p0-scope-{tag}"),
        target_node: platform.identity().await.unwrap(),
        plugin_id: "trove.alpha".into(),
        artifact: "v1".into(),
        space: space.clone(),
        parent_item_id: None,
        source: "root".into(),
        incremental: mode
            .is_subscription()
            .then_some(IncrementalDiscovery::Initial),
        expected_root: None,
        name: format!("batch-{tag}"),
        max_file_bytes: 1024 * 1024,
    };
    jobs.submit(req.clone()).await.unwrap();
    let claim = jobs
        .claim(&req.key, &req.target_node, "worker", 60_000)
        .await
        .unwrap();
    let root = jobs
        .record_root(
            &claim,
            SourceTarget {
                id: "root".into(),
                name: format!("batch-{tag}"),
                version: "v1".into(),
                size: None,
                directory: true,
                public_metadata: Vec::new(),
            },
        )
        .await
        .unwrap();
    jobs.pin_publication(&claim, &root.key).await.unwrap();
    jobs.prepare(&claim, &root.key, None).await.unwrap();
    publish_job_target(&platform, &claim, &root.key)
        .await
        .unwrap();

    let mut item_files = Vec::new();
    if !mode.is_zero_media() {
        for (name, bytes) in [
            ("a.mp4", format!("a-{tag}").into_bytes()),
            ("b.mp4", format!("b-{tag}").into_bytes()),
            ("c.mp4", format!("c-{tag}").into_bytes()),
        ] {
            let path = cas_dir.join(format!("{tag}-{name}"));
            std::fs::write(&path, &bytes).unwrap();
            let man = files.import_file(&path).await.unwrap();
            item_files.push(ItemFile {
                hash: man.hash,
                size: man.size,
                media_type: "video/mp4".into(),
            });
        }
    }

    // For MissingFenceReplayHeal, verify even when B sorts before A by key!
    let (id_a, id_b, id_c) = if scenario == FaultScenario::MissingFenceReplayHeal {
        ("zz-a", "00-b", "mm-c")
    } else {
        ("01-a", "02-b", "03-c")
    };

    let targets = [
        SourceTarget {
            id: id_a.into(),
            name: if mode.is_zero_media() {
                "a.json".into()
            } else {
                "a.mp4".into()
            },
            version: "v1".into(),
            size: (!mode.is_zero_media()).then(|| item_files[0].size),
            directory: mode.is_zero_media(),
            public_metadata: meta_a,
        },
        SourceTarget {
            id: id_b.into(),
            name: if mode.is_zero_media() {
                "b.json".into()
            } else {
                "b.mp4".into()
            },
            version: "v1".into(),
            size: (!mode.is_zero_media()).then(|| item_files[1].size),
            directory: mode.is_zero_media(),
            public_metadata: meta_b,
        },
        SourceTarget {
            id: id_c.into(),
            name: if mode.is_zero_media() {
                "c.json".into()
            } else {
                "c.mp4".into()
            },
            version: "v1".into(),
            size: (!mode.is_zero_media()).then(|| item_files[2].size),
            directory: mode.is_zero_media(),
            public_metadata: meta_c,
        },
    ];
    let checkpoints = if mode.is_subscription() {
        vec![
            TargetCheckpoint {
                target_id: id_a.into(),
                position: 1,
                checkpoint: b"cp-before-a".to_vec(),
                ..Default::default()
            },
            TargetCheckpoint {
                target_id: id_b.into(),
                position: 2,
                checkpoint: b"cp-before-b".to_vec(),
                ..Default::default()
            },
            TargetCheckpoint {
                target_id: id_c.into(),
                position: 3,
                checkpoint: b"cp-before-c".to_vec(),
                ..Default::default()
            },
        ]
    } else {
        Vec::new()
    };
    let page = jobs
        .record_page(
            &claim,
            &root.key,
            &[],
            DiscoveryPage {
                targets: &targets,
                checkpoints: &checkpoints,
                candidate_checkpoint: if mode.is_subscription() {
                    b"cp-head-complete"
                } else {
                    &[]
                },
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let (key_a, key_b, key_c) = (
        page[0].key.clone(),
        page[1].key.clone(),
        page[2].key.clone(),
    );

    if mode.is_zero_media() {
        for tkey in [&key_a, &key_b, &key_c] {
            jobs.pin_publication(&claim, tkey).await.unwrap();
            jobs.prepare(&claim, tkey, None).await.unwrap();
            publish_job_target(&platform, &claim, tkey).await.unwrap();
            jobs.record_page(&claim, tkey, &[], DiscoveryPage::default())
                .await
                .unwrap();
        }
    } else {
        for (tkey, file) in [
            (&key_a, &item_files[0]),
            (&key_b, &item_files[1]),
            (&key_c, &item_files[2]),
        ] {
            let stg = format!("{}.part", new_id());
            jobs.pin_publication(&claim, tkey).await.unwrap();
            jobs.start_staging(&claim, tkey, &stg).await.unwrap();
            jobs.progress(&claim, tkey, &stg, file.size).await.unwrap();
            jobs.prepare(&claim, tkey, Some(file.clone()))
                .await
                .unwrap();
            jobs.sealed(&claim, tkey, &file.hash, file.size)
                .await
                .unwrap();
            publish_job_target(&platform, &claim, tkey).await.unwrap();
        }
    }
    jobs.complete(&claim).await.unwrap();

    // Pre-seed A's pre-edit baseline (as captured before the concurrent user edit).
    store
        .save_target_projection_body_state(&TargetProjectionBodyState {
            version: 1,
            workspace_id: workspace.clone(),
            command_id: req.key.command_id.clone(),
            target_key: key_a.clone(),
            work_key: work_key.clone(),
            baseline: baseline_a,
            conflicted: false,
        })
        .await
        .unwrap();

    drop((library, jobs, store));
    files.close().await.unwrap();
    owner.close().await.unwrap();
    Arc::try_unwrap(platform)
        .ok()
        .unwrap()
        .close()
        .await
        .unwrap();

    ScenarioFixture {
        workspace,
        req,
        work_id,
        work_key,
        key_a,
        key_b,
        key_c,
        provider_body,
        user_summary,
        user_body,
    }
}

async fn assert_user_content_intact(library: &Library, fix: &ScenarioFixture) {
    assert_eq!(
        library
            .catalog()
            .read_work_body_text(&fix.work_id)
            .await
            .unwrap()
            .as_deref(),
        Some(fix.user_body.as_str()),
        "user body must remain byte-for-byte intact"
    );
    assert_eq!(
        library.get(fix.work_id.clone()).await.unwrap().properties[SUMMARY_PROPERTY].as_str(),
        Some(fix.user_summary.as_str()),
        "user summary must remain byte-for-byte intact"
    );
}

async fn assert_subscription_page_held(store: &ManagementStore, jobs: &JobStore, req: &SubmitJob) {
    let JobRecord::Full(snapshot) = jobs.query(&req.key).await.unwrap() else {
        panic!("expected full job snapshot");
    };
    let settlement = publications::settle(store, jobs, &snapshot, &BTreeSet::new(), true)
        .await
        .unwrap();
    assert!(
        !settlement.all_expected_published_and_projected,
        "unfinished subscription run with conflicted targets must NOT settle as fully projected"
    );
    assert!(
        !jobs
            .pending_projections(&req.key, "", 1)
            .await
            .unwrap()
            .is_empty(),
        "conflicted subscription targets must remain pending"
    );
}

async fn assert_subscription_page_advanced(
    store: &ManagementStore,
    jobs: &JobStore,
    req: &SubmitJob,
) {
    let JobRecord::Full(snapshot) = jobs.query(&req.key).await.unwrap() else {
        panic!("expected full job snapshot");
    };
    let settlement = publications::settle(store, jobs, &snapshot, &BTreeSet::new(), true)
        .await
        .unwrap();
    assert!(
        settlement.all_expected_published_and_projected,
        "resolved subscription run must settle as fully projected"
    );
    assert_eq!(
        settlement.checkpoint.as_deref(),
        Some(b"cp-head-complete".as_slice()),
        "resolved subscription checkpoint must advance to candidate head"
    );
}

async fn run_one_scenario(
    db_url: &str,
    cas_dir: &Path,
    mode: ProjectionMode,
    scenario: FaultScenario,
) {
    let fix = setup_scenario_fixture(db_url, cas_dir, mode, scenario).await;
    let stop = CancellationToken::new();

    // Phase 1: Host 1 executes up to the fault / interrupt point.
    {
        let owner = Owner::open(db_url).await.unwrap();
        let platform = Arc::new(weft_storage::Store::open(db_url).await.unwrap());
        let mut store = ManagementStore::open(&platform).await.unwrap();
        store.attach_owner(&owner);
        let jobs = JobStore::new(&platform);
        let library = Library::local(owner.clone(), &fix.workspace);

        match scenario {
            FaultScenario::BeforeWriteInterrupt
            | FaultScenario::MidTxInterrupt
            | FaultScenario::AfterCommitInterrupt => {
                let (reached_tx, reached_rx) = oneshot::channel::<()>();
                let (_release_tx, release_rx) = oneshot::channel::<()>();
                let reached_tx = Arc::new(std::sync::Mutex::new(Some(reached_tx)));
                let release_rx = Arc::new(tokio::sync::Mutex::new(Some(release_rx)));
                let hook: crate::store::records::BodyConflictHook = Arc::new(move || {
                    let reached_tx = reached_tx.clone();
                    let release_rx = release_rx.clone();
                    Box::pin(async move {
                        if let Some(tx) = reached_tx.lock().unwrap().take() {
                            let _ = tx.send(());
                        }
                        if let Some(rx) = release_rx.lock().await.take() {
                            let _ = rx.await;
                        }
                        Ok(())
                    })
                });
                {
                    let mut hooks = store.body_conflict_write_hooks.lock().unwrap();
                    *hooks = BodyConflictWriteHooks::default();
                    match scenario {
                        FaultScenario::BeforeWriteInterrupt => hooks.before_write = Some(hook),
                        FaultScenario::MidTxInterrupt => hooks.mid_tx = Some(hook),
                        FaultScenario::AfterCommitInterrupt => hooks.after_commit = Some(hook),
                        _ => unreachable!(),
                    }
                }

                let task_store = store.clone();
                let task_platform = platform.clone();
                let task_library = Library::local(owner.clone(), &fix.workspace);
                let task_jobs = JobStore::new(&platform);
                let task_req = fix.req.clone();
                let handle = tokio::spawn(async move {
                    let _ = Box::pin(Publications::new(&task_store, &task_platform, None).drain(
                        &task_library,
                        &task_jobs,
                        &task_req,
                    ))
                    .await;
                });

                reached_rx
                    .await
                    .expect("deterministic conflict barrier must fire");
                handle.abort();
                let _ = handle.await;

                // Verify exact database atomicity at the interrupt point!
                let state_a = store
                    .target_projection_body_state(
                        &fix.workspace,
                        &fix.req.key.command_id,
                        &fix.key_a,
                    )
                    .await
                    .unwrap()
                    .expect("A baseline state must still exist");
                let fence = store
                    .work_body_conflict_fence(&fix.workspace, &fix.work_key)
                    .await
                    .unwrap();
                match scenario {
                    FaultScenario::BeforeWriteInterrupt | FaultScenario::MidTxInterrupt => {
                        assert!(
                            !state_a.conflicted,
                            "before-write or mid-tx interrupt must roll back cleanly (never conflicted without fence)"
                        );
                        assert!(fence.is_none(), "fence must not exist before commit");
                    }
                    FaultScenario::AfterCommitInterrupt => {
                        assert!(
                            state_a.conflicted,
                            "after-commit must persist conflicted=true"
                        );
                        assert!(
                            fence.is_some(),
                            "after-commit must persist fence atomically"
                        );
                    }
                    _ => unreachable!(),
                }
                assert_user_content_intact(&library, &fix).await;
                ManagementStore::check_offline(platform.connection())
                    .await
                    .expect("check_offline must pass at interrupt point");
                ManagementStore::check_recoverable(platform.connection())
                    .await
                    .expect("check_recoverable must pass at interrupt point");
            }
            FaultScenario::MidTxStorageFailure => {
                {
                    let mut hooks = store.body_conflict_write_hooks.lock().unwrap();
                    hooks.mid_tx = Some(Arc::new(|| {
                        Box::pin(async {
                            Err(Error::Catalog(Arc::new(
                                connectrpc::ConnectError::unavailable(
                                    "injected mid-tx storage error",
                                ),
                            )))
                        })
                    }));
                }
                let err = Box::pin(
                    Publications::new(&store, &platform, None).drain(&library, &jobs, &fix.req),
                )
                .await
                .unwrap_err();
                assert!(
                    matches!(err, ProjectionFailure::Retry(_)),
                    "storage write error must surface as Retry, got: {err:?}"
                );
                // Same-pass guarantee: sibling B MUST NOT overwrite user body, while unrelated C succeeds!
                assert!(
                    !jobs
                        .target(&fix.req.key, &fix.key_a)
                        .await
                        .unwrap()
                        .projected
                );
                assert!(
                    !jobs
                        .target(&fix.req.key, &fix.key_b)
                        .await
                        .unwrap()
                        .projected,
                    "sibling B must stay blocked in the same pass when conflict persistence fails"
                );
                assert!(
                    jobs.target(&fix.req.key, &fix.key_c)
                        .await
                        .unwrap()
                        .projected,
                    "unrelated C must still project in the same pass"
                );
                assert_user_content_intact(&library, &fix).await;
                let state_a = store
                    .target_projection_body_state(
                        &fix.workspace,
                        &fix.req.key.command_id,
                        &fix.key_a,
                    )
                    .await
                    .unwrap()
                    .unwrap();
                assert!(
                    !state_a.conflicted,
                    "rolled-back mid-tx storage failure must keep A unconflicted with pre-edit baseline"
                );
                assert!(
                    store
                        .work_body_conflict_fence(&fix.workspace, &fix.work_key)
                        .await
                        .unwrap()
                        .is_none()
                );
            }
            FaultScenario::MissingFenceReplayHeal => {
                // Directly place the LATER-sorting target into an orphaned `conflicted=true`
                // state WITHOUT its `WorkBodyConflictFence` while the EARLIER-sorting sibling
                // has NO body state at all — proving `reconcile_command_body_conflicts` heals
                // the missing fence BEFORE the earlier-sorting sibling can run!
                let (earlier_key, later_key) = if fix.key_a < fix.key_b {
                    (fix.key_a.clone(), fix.key_b.clone())
                } else {
                    (fix.key_b.clone(), fix.key_a.clone())
                };
                let seeded = store
                    .target_projection_body_state(
                        &fix.workspace,
                        &fix.req.key.command_id,
                        &fix.key_a,
                    )
                    .await
                    .unwrap()
                    .unwrap();
                store
                    .clear_target_projection_body_state(
                        &fix.workspace,
                        &fix.req.key.command_id,
                        &fix.key_a,
                    )
                    .await
                    .unwrap();
                let orphaned_state = TargetProjectionBodyState {
                    version: 1,
                    workspace_id: fix.workspace.clone(),
                    command_id: fix.req.key.command_id.clone(),
                    target_key: later_key.clone(),
                    work_key: fix.work_key.clone(),
                    baseline: seeded.baseline,
                    conflicted: true,
                };
                let temp_fence = crate::store::records::WorkBodyConflictFence {
                    version: 1,
                    conflict_id: new_id(),
                    workspace_id: fix.workspace.clone(),
                    work_key: fix.work_key.clone(),
                    work_item_id: Some(fix.work_id.clone()),
                    command_id: fix.req.key.command_id.clone(),
                    target_key: later_key.clone(),
                    blocked_commands: Vec::new(),
                };
                store
                    .save_target_body_conflict_atomically(&orphaned_state, &temp_fence)
                    .await
                    .unwrap();
                store
                    .test_delete_work_body_conflict_fence_only(&fix.workspace, &fix.work_key)
                    .await
                    .unwrap();
                assert!(
                    store
                        .target_projection_body_state(
                            &fix.workspace,
                            &fix.req.key.command_id,
                            &earlier_key,
                        )
                        .await
                        .unwrap()
                        .is_none(),
                    "earlier-sorting sibling must have no target body state before healing"
                );
                assert!(
                    store
                        .work_body_conflict_fence(&fix.workspace, &fix.work_key)
                        .await
                        .unwrap()
                        .is_none()
                );
                assert!(
                    store
                        .target_projection_body_state(
                            &fix.workspace,
                            &fix.req.key.command_id,
                            &later_key,
                        )
                        .await
                        .unwrap()
                        .unwrap()
                        .conflicted
                );
            }
        }

        drop((library, jobs, store));
        owner.close().await.unwrap();
        Arc::try_unwrap(platform)
            .ok()
            .unwrap()
            .close()
            .await
            .unwrap();
    }

    // Phase 2: Rolling Host Failover / Restart (fresh Owner, Store, ManagementStore, Publications).
    {
        let owner2 = Owner::open(db_url).await.unwrap();
        let platform2 = Arc::new(weft_storage::Store::open(db_url).await.unwrap());
        let mut store2 = ManagementStore::open(&platform2).await.unwrap();
        store2.attach_owner(&owner2);
        let jobs2 = JobStore::new(&platform2);
        let library2 = Library::local(owner2.clone(), &fix.workspace);

        let err = Box::pin(
            Publications::new(&store2, &platform2, None)
                .drain_with_retry(&library2, &jobs2, &fix.req, &stop),
        )
        .await
        .unwrap_err();
        assert!(
            matches!(err, ProjectionFailure::BodyConflict(_)),
            "restarted host must detect/preserve BodyConflict for {mode:?}/{scenario:?}, got: {err:?}"
        );
        assert!(
            !jobs2
                .target(&fix.req.key, &fix.key_a)
                .await
                .unwrap()
                .projected,
            "A must remain unprojected"
        );
        assert!(
            !jobs2
                .target(&fix.req.key, &fix.key_b)
                .await
                .unwrap()
                .projected,
            "B must remain unprojected after failover"
        );
        assert!(
            jobs2
                .target(&fix.req.key, &fix.key_c)
                .await
                .unwrap()
                .projected,
            "unrelated C must complete after failover"
        );
        assert_user_content_intact(&library2, &fix).await;
        let cmd_states = store2
            .list_target_projection_body_states_for_command(&fix.workspace, &fix.req.key.command_id)
            .await
            .unwrap();
        assert!(
            cmd_states.iter().any(|s| s.conflicted),
            "at least one target on W must remain durably conflicted"
        );
        assert!(
            store2
                .work_body_conflict_fence(&fix.workspace, &fix.work_key)
                .await
                .unwrap()
                .is_some(),
            "WorkBodyConflictFence must be durably present (and healed if previously missing)"
        );
        if mode.is_subscription() {
            assert_subscription_page_held(&store2, &jobs2, &fix.req).await;
        }
        ManagementStore::check_offline(platform2.connection())
            .await
            .unwrap();
        ManagementStore::check_recoverable(platform2.connection())
            .await
            .unwrap();

        // Phase 3: Explicit User Conflict Resolution & Recovery Verification!
        match scenario {
            FaultScenario::BeforeWriteInterrupt => {
                // Negative guard: locking ONLY "body" while user's "summary" edit is still
                // unlocked MUST stay blocked and MUST NOT overwrite user's summary!
                library2
                    .catalog()
                    .patch_work_metadata(
                        &fix.work_id,
                        &WorkMetadataPatch {
                            lock_fields: vec!["body".into()],
                            ..Default::default()
                        },
                        None,
                        None,
                    )
                    .await
                    .unwrap();
                let still_err = Box::pin(
                    Publications::new(&store2, &platform2, None)
                        .drain_with_retry(&library2, &jobs2, &fix.req, &stop),
                )
                .await
                .unwrap_err();
                assert!(matches!(still_err, ProjectionFailure::BodyConflict(_)));
                assert_user_content_intact(&library2, &fix).await;

                // Now lock "summary" too -> user has explicitly protected both edited fields!
                library2
                    .catalog()
                    .patch_work_metadata(
                        &fix.work_id,
                        &WorkMetadataPatch {
                            lock_fields: vec!["summary".into()],
                            ..Default::default()
                        },
                        None,
                        None,
                    )
                    .await
                    .unwrap();
                Box::pin(
                    Publications::new(&store2, &platform2, None)
                        .drain_with_retry(&library2, &jobs2, &fix.req, &stop),
                )
                .await
                .expect("locking both body and summary must allow pending attachments to finish");
                assert!(
                    jobs2
                        .target(&fix.req.key, &fix.key_a)
                        .await
                        .unwrap()
                        .projected
                );
                assert!(
                    jobs2
                        .target(&fix.req.key, &fix.key_b)
                        .await
                        .unwrap()
                        .projected
                );
                assert!(
                    store2
                        .work_body_conflict_fence(&fix.workspace, &fix.work_key)
                        .await
                        .unwrap()
                        .is_none(),
                    "fence must be cleared after explicit lock resolution"
                );
                assert_user_content_intact(&library2, &fix).await;
                if mode.is_subscription() {
                    assert_subscription_page_advanced(&store2, &jobs2, &fix.req).await;
                }
            }
            FaultScenario::AfterCommitInterrupt => {
                // Explicit AcceptProvider resolution: clear fence & target states atomically
                // conditioned on the active conflict_id, then replay -> provider text is applied!
                let active_fence = store2
                    .work_body_conflict_fence(&fix.workspace, &fix.work_key)
                    .await
                    .unwrap()
                    .expect("active fence must exist before AcceptProvider");
                let affected = store2
                    .clear_work_body_conflict_atomically(
                        &fix.workspace,
                        &fix.work_key,
                        &active_fence.conflict_id,
                    )
                    .await
                    .unwrap()
                    .expect("matching conflict_id must clear conflict");
                assert!(affected.contains(&fix.req.key.command_id));
                Box::pin(
                    Publications::new(&store2, &platform2, None)
                        .drain_with_retry(&library2, &jobs2, &fix.req, &stop),
                )
                .await
                .expect("accepting provider body must allow pending targets to complete");
                assert!(
                    jobs2
                        .target(&fix.req.key, &fix.key_a)
                        .await
                        .unwrap()
                        .projected
                );
                assert!(
                    jobs2
                        .target(&fix.req.key, &fix.key_b)
                        .await
                        .unwrap()
                        .projected
                );
                assert_eq!(
                    library2
                        .catalog()
                        .read_work_body_text(&fix.work_id)
                        .await
                        .unwrap()
                        .as_deref(),
                    Some(fix.provider_body.as_str()),
                    "AcceptProvider resolution must apply provider body"
                );
                if mode.is_subscription() {
                    assert_subscription_page_advanced(&store2, &jobs2, &fix.req).await;
                }
            }
            _ => {}
        }

        drop((library2, jobs2, store2));
        owner2.close().await.unwrap();
        Arc::try_unwrap(platform2)
            .ok()
            .unwrap()
            .close()
            .await
            .unwrap();
    }
}

async fn exercise_mode_matrix(db_url: &str, mode: ProjectionMode) {
    let cas_root = tempfile::tempdir().unwrap();
    for scenario in [
        FaultScenario::BeforeWriteInterrupt,
        FaultScenario::MidTxInterrupt,
        FaultScenario::AfterCommitInterrupt,
        FaultScenario::MidTxStorageFailure,
        FaultScenario::MissingFenceReplayHeal,
    ] {
        Box::pin(run_one_scenario(db_url, cas_root.path(), mode, scenario)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sqlite_ordinary_file_body_conflict_interrupts_storage_failure_failover_and_resolution() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", dir.path().join("ord-file.db").display());
    Box::pin(exercise_mode_matrix(&url, ProjectionMode::OrdinaryFile)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sqlite_subscription_body_conflict_interrupts_checkpoint_hold_failover_and_resolution() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", dir.path().join("sub-file.db").display());
    Box::pin(exercise_mode_matrix(&url, ProjectionMode::SubscriptionFile)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sqlite_zero_media_body_conflict_interrupts_storage_failure_failover_and_resolution() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", dir.path().join("zm.db").display());
    Box::pin(exercise_mode_matrix(
        &url,
        ProjectionMode::ZeroMediaOrdinary,
    ))
    .await;
    Box::pin(exercise_mode_matrix(
        &url,
        ProjectionMode::ZeroMediaSubscription,
    ))
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sqlite_explicit_conflict_resolution_via_rpc_patch_and_management_api() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", dir.path().join("rpc-resolve.db").display());
    let fix_keep = setup_scenario_fixture(
        &url,
        dir.path(),
        ProjectionMode::OrdinaryFile,
        FaultScenario::AfterCommitInterrupt,
    )
    .await;
    let fix_accept = setup_scenario_fixture(
        &url,
        dir.path(),
        ProjectionMode::OrdinaryFile,
        FaultScenario::AfterCommitInterrupt,
    )
    .await;

    let owner = Owner::open(&url).await.unwrap();
    let platform = Arc::new(weft_storage::Store::open(&url).await.unwrap());
    let mut store = ManagementStore::open(&platform).await.unwrap();
    store.attach_owner(&owner);
    let files = Arc::new(ManagedFiles::new(
        FileStore::open(dir.path().join("cas-mgmt")).unwrap(),
    ));
    let host = Arc::new(weft_plugin_host::Host::new());
    let ingest = Arc::new(
        IngestRuntime::open(
            platform.clone(),
            files.clone(),
            dir.path().join("staging-mgmt"),
            Config {
                provider_capacity: host.capacity(),
                lease_ms: 3000,
                call_timeout: Duration::from_secs(15),
                max_staging_bytes: 4 * 1024 * 1024,
            },
        )
        .await
        .unwrap(),
    );
    let logging = Arc::new(Logging::open(dir.path().join("logs-mgmt"), "info").unwrap());
    let management = Management::new(
        store.clone(),
        platform.clone(),
        ingest.clone(),
        host,
        None,
        logging,
    );
    let jobs = JobStore::new(&platform);
    let stop = CancellationToken::new();

    // Trigger durable body conflict on both fixtures.
    for fix in [&fix_keep, &fix_accept] {
        let library = store.library(&fix.workspace).unwrap();
        let err = Box::pin(
            Publications::new(&store, &platform, None)
                .drain_with_retry(&library, &jobs, &fix.req, &stop),
        )
        .await
        .unwrap_err();
        assert!(matches!(err, ProjectionFailure::BodyConflict(_)));
        assert!(
            store
                .work_body_conflict_fence(&fix.workspace, &fix.work_key)
                .await
                .unwrap()
                .is_some()
        );
    }

    // 1. Unlocked user edit via PatchCatalogMetadata MUST NOT clear the conflict fence!
    let keep_scope = TrashScope::library_owner(&fix_keep.workspace).unwrap();
    let user_body_v2 = format!("{}\nSECOND_UNLOCKED_EDIT", fix_keep.user_body);
    let epoch_before = store
        .body_conflict_resolution_epoch
        .load(std::sync::atomic::Ordering::Acquire);
    management
        .rpc_patch_catalog_metadata(
            Some(&keep_scope),
            PatchCatalogMetadataRequest {
                workspace_id: fix_keep.workspace.clone(),
                item_id: fix_keep.work_id.clone(),
                body_text: Some(user_body_v2.clone()),
                ..Default::default()
            },
            false,
        )
        .await
        .unwrap();
    assert!(
        store
            .work_body_conflict_fence(&fix_keep.workspace, &fix_keep.work_key)
            .await
            .unwrap()
            .is_some(),
        "ordinary unlocked user edit must NOT clear active body conflict fence"
    );
    assert_eq!(
        store
            .body_conflict_resolution_epoch
            .load(std::sync::atomic::Ordering::Acquire),
        epoch_before
    );

    // 2. Explicit KeepUserBody via PatchCatalogMetadata locking ["body", "summary"] clears fence,
    //    bumps resolution epoch, and allows A & B to finish while keeping user_body_v2!
    management
        .rpc_patch_catalog_metadata(
            Some(&keep_scope),
            PatchCatalogMetadataRequest {
                workspace_id: fix_keep.workspace.clone(),
                item_id: fix_keep.work_id.clone(),
                lock_fields: vec!["body".into(), "summary".into()],
                ..Default::default()
            },
            false,
        )
        .await
        .unwrap();
    assert!(
        store
            .work_body_conflict_fence(&fix_keep.workspace, &fix_keep.work_key)
            .await
            .unwrap()
            .is_none(),
        "locking body+summary via PatchCatalogMetadata must clear conflict fence"
    );
    assert!(
        store
            .body_conflict_resolution_epoch
            .load(std::sync::atomic::Ordering::Acquire)
            > epoch_before
    );
    let keep_lib = store.library(&fix_keep.workspace).unwrap();
    Box::pin(Publications::new(&store, &platform, None).drain_with_retry(
        &keep_lib,
        &jobs,
        &fix_keep.req,
        &stop,
    ))
    .await
    .unwrap();
    assert!(
        jobs.target(&fix_keep.req.key, &fix_keep.key_a)
            .await
            .unwrap()
            .projected
    );
    assert!(
        jobs.target(&fix_keep.req.key, &fix_keep.key_b)
            .await
            .unwrap()
            .projected
    );
    assert_eq!(
        keep_lib
            .catalog()
            .read_work_body_text(&fix_keep.work_id)
            .await
            .unwrap()
            .as_deref(),
        Some(user_body_v2.as_str())
    );

    // 3. Unauthorized unlock_fields via PatchCatalogMetadata MUST be denied and keep fence intact!
    let accept_scope = TrashScope::library_owner(&fix_accept.workspace).unwrap();
    let denied = management
        .rpc_patch_catalog_metadata(
            Some(&accept_scope),
            PatchCatalogMetadataRequest {
                workspace_id: fix_accept.workspace.clone(),
                item_id: fix_accept.work_id.clone(),
                unlock_fields: vec!["body".into(), "summary".into()],
                ..Default::default()
            },
            false,
        )
        .await
        .unwrap_err();
    assert_eq!(denied.code(), connectrpc::ErrorCode::PermissionDenied);
    assert!(
        store
            .work_body_conflict_fence(&fix_accept.workspace, &fix_accept.work_key)
            .await
            .unwrap()
            .is_some()
    );

    // 4. Explicit AcceptProviderBody via Management::resolve_work_body_conflict clears fence
    //    and allows A & B to apply provider text!
    let epoch_mid = store
        .body_conflict_resolution_epoch
        .load(std::sync::atomic::Ordering::Acquire);
    let affected = management
        .resolve_work_body_conflict(
            &fix_accept.workspace,
            &fix_accept.work_key,
            None,
            WorkBodyConflictResolution::AcceptProviderBody {
                unlock_locked_fields: false,
            },
        )
        .await
        .unwrap();
    assert!(affected.contains(&fix_accept.req.key.command_id));
    assert!(
        store
            .body_conflict_resolution_epoch
            .load(std::sync::atomic::Ordering::Acquire)
            > epoch_mid
    );
    let accept_lib = store.library(&fix_accept.workspace).unwrap();
    Box::pin(Publications::new(&store, &platform, None).drain_with_retry(
        &accept_lib,
        &jobs,
        &fix_accept.req,
        &stop,
    ))
    .await
    .unwrap();
    assert!(
        jobs.target(&fix_accept.req.key, &fix_accept.key_a)
            .await
            .unwrap()
            .projected
    );
    assert!(
        jobs.target(&fix_accept.req.key, &fix_accept.key_b)
            .await
            .unwrap()
            .projected
    );
    assert_eq!(
        accept_lib
            .catalog()
            .read_work_body_text(&fix_accept.work_id)
            .await
            .unwrap()
            .as_deref(),
        Some(fix_accept.provider_body.as_str())
    );

    // 5. Explicit AcceptProviderBody via authorized operator PatchCatalogMetadata
    //    `unlock_fields: ["body", "summary"]` (allow_lock_override = true) clears fence too!
    let fix_unlock = setup_scenario_fixture(
        &url,
        dir.path(),
        ProjectionMode::OrdinaryFile,
        FaultScenario::AfterCommitInterrupt,
    )
    .await;
    let unlock_lib = store.library(&fix_unlock.workspace).unwrap();
    let err = Box::pin(Publications::new(&store, &platform, None).drain_with_retry(
        &unlock_lib,
        &jobs,
        &fix_unlock.req,
        &stop,
    ))
    .await
    .unwrap_err();
    assert!(matches!(err, ProjectionFailure::BodyConflict(_)));
    let unlock_scope = TrashScope::library_owner(&fix_unlock.workspace).unwrap();
    management
        .rpc_patch_catalog_metadata(
            Some(&unlock_scope),
            PatchCatalogMetadataRequest {
                workspace_id: fix_unlock.workspace.clone(),
                item_id: fix_unlock.work_id.clone(),
                unlock_fields: vec!["body".into(), "summary".into()],
                ..Default::default()
            },
            true,
        )
        .await
        .unwrap();
    assert!(
        store
            .work_body_conflict_fence(&fix_unlock.workspace, &fix_unlock.work_key)
            .await
            .unwrap()
            .is_none()
    );
    Box::pin(Publications::new(&store, &platform, None).drain_with_retry(
        &unlock_lib,
        &jobs,
        &fix_unlock.req,
        &stop,
    ))
    .await
    .unwrap();
    assert!(
        jobs.target(&fix_unlock.req.key, &fix_unlock.key_a)
            .await
            .unwrap()
            .projected
    );
    assert!(
        jobs.target(&fix_unlock.req.key, &fix_unlock.key_b)
            .await
            .unwrap()
            .projected
    );
    assert_eq!(
        unlock_lib
            .catalog()
            .read_work_body_text(&fix_unlock.work_id)
            .await
            .unwrap()
            .as_deref(),
        Some(fix_unlock.provider_body.as_str())
    );

    management.close().await.unwrap();
    drop((management, jobs, store, ingest));
    Arc::try_unwrap(files).ok().unwrap().close().await.unwrap();
    owner.close().await.unwrap();
    Arc::try_unwrap(platform)
        .ok()
        .unwrap()
        .close()
        .await
        .unwrap();
}

#[cfg(feature = "postgres")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires a fresh isolated PostgreSQL database"]
async fn pg_ordinary_file_body_conflict_interrupts_storage_failure_failover_and_resolution() {
    let url =
        std::env::var("TROVE_TEST_DATABASE_URL").expect("isolated PostgreSQL database required");
    assert!(url.starts_with("postgres:") || url.starts_with("postgresql:"));
    Owner::migrate(&url).await.unwrap();
    Box::pin(exercise_mode_matrix(&url, ProjectionMode::OrdinaryFile)).await;
}

#[cfg(feature = "postgres")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires a fresh isolated PostgreSQL database"]
async fn pg_subscription_body_conflict_interrupts_checkpoint_hold_failover_and_resolution() {
    let url =
        std::env::var("TROVE_TEST_DATABASE_URL").expect("isolated PostgreSQL database required");
    assert!(url.starts_with("postgres:") || url.starts_with("postgresql:"));
    Owner::migrate(&url).await.unwrap();
    Box::pin(exercise_mode_matrix(&url, ProjectionMode::SubscriptionFile)).await;
}

#[cfg(feature = "postgres")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires a fresh isolated PostgreSQL database"]
async fn pg_zero_media_body_conflict_interrupts_storage_failure_failover_and_resolution() {
    let url =
        std::env::var("TROVE_TEST_DATABASE_URL").expect("isolated PostgreSQL database required");
    assert!(url.starts_with("postgres:") || url.starts_with("postgresql:"));
    Owner::migrate(&url).await.unwrap();
    Box::pin(exercise_mode_matrix(
        &url,
        ProjectionMode::ZeroMediaOrdinary,
    ))
    .await;
    Box::pin(exercise_mode_matrix(
        &url,
        ProjectionMode::ZeroMediaSubscription,
    ))
    .await;
}

/// Regression for independent review findings #1 (cross-command rolled-back conflict tx
/// protection), #5 (missing-fence backfill failure does not starve unrelated Work C),
/// #7 (sibling targets with differing provider summaries never manufacture false conflicts),
/// and #8 (ordinary command B blocked by command A's fence is returned for wakeup).
async fn exercise_cross_command_backfill_and_sibling_summary_regressions(db_url: &str) {
    let dir = tempfile::tempdir().unwrap();
    let stop = CancellationToken::new();

    // --- Finding #1 + #8: Command A's conflict tx rolls back leaving pre-edit baseline;
    // Command B on the same Work runs BEFORE A retries -> B inherits A's pre-edit baseline,
    // detects user edit, commits fence, and when a 3rd ordinary command C2 hits the fence,
    // resolving returns ALL blocked ordinary commands! ---
    let fix = setup_scenario_fixture(
        db_url,
        dir.path(),
        ProjectionMode::OrdinaryFile,
        FaultScenario::MidTxStorageFailure,
    )
    .await;
    {
        let owner = Owner::open(db_url).await.unwrap();
        let platform = Arc::new(weft_storage::Store::open(db_url).await.unwrap());
        let mut store = ManagementStore::open(&platform).await.unwrap();
        store.attach_owner(&owner);
        let files = ManagedFiles::new(FileStore::open(dir.path().join("cas-f1")).unwrap());
        let jobs = JobStore::new(&platform);
        let library = Library::local(owner.clone(), &fix.workspace);

        // Inject mid-tx storage error on Command A so its conflict tx rolls back!
        {
            let mut hooks = store.body_conflict_write_hooks.lock().unwrap();
            hooks.mid_tx = Some(Arc::new(|| {
                Box::pin(async {
                    Err(Error::Catalog(Arc::new(
                        connectrpc::ConnectError::unavailable("rollback cmd A"),
                    )))
                })
            }));
        }
        let err_a =
            Box::pin(Publications::new(&store, &platform, None).drain(&library, &jobs, &fix.req))
                .await
                .unwrap_err();
        assert!(matches!(err_a, ProjectionFailure::Retry(_)));
        assert!(
            store
                .work_body_conflict_fence(&fix.workspace, &fix.work_key)
                .await
                .unwrap()
                .is_none()
        );

        // Build Command B targeting the SAME Work (same work_key) with a fresh file!
        let work_ext = trove_core::library::catalog::ExternalId::from_key(&fix.work_key).unwrap();
        let meta_cmd_b = serde_json::to_vec(&serde_json::json!({
            "work": {
                "external_id": { "namespace": work_ext.namespace, "value": work_ext.value },
                "title": "Shared Work via Cmd B",
                "body": fix.provider_body,
                "body_format": "markdown"
            },
            "media": {
                "external_id": { "namespace": "trove.alpha", "value": format!("media:cmd-b-{}", new_id()) },
                "name": "cmdb.mp4",
                "kind": "video",
                "mime": "video/mp4"
            }
        }))
        .unwrap();
        let make_single_file_cmd = |label: &str, meta: Vec<u8>| {
            let platform = platform.clone();
            let jobs = JobStore::new(&platform);
            let space = library.space();
            let dir_path = dir.path().to_path_buf();
            let files_ref = &files;
            let label = label.to_owned();
            async move {
                let p = dir_path.join(format!("{label}-{}.mp4", new_id()));
                std::fs::write(&p, format!("bytes-{label}").as_bytes()).unwrap();
                let man = files_ref.import_file(&p).await.unwrap();
                let item_file = ItemFile {
                    hash: man.hash,
                    size: man.size,
                    media_type: "video/mp4".into(),
                };
                let req = SubmitJob {
                    key: JobKey {
                        namespace: "trove".into(),
                        command_id: new_id(),
                    },
                    publication_scope: format!("scope-{label}-{}", new_id()),
                    target_node: platform.identity().await.unwrap(),
                    plugin_id: "trove.alpha".into(),
                    artifact: "v1".into(),
                    space,
                    parent_item_id: None,
                    source: "root".into(),
                    incremental: None,
                    expected_root: None,
                    name: label.clone(),
                    max_file_bytes: 1024 * 1024,
                };
                jobs.submit(req.clone()).await.unwrap();
                let claim = jobs
                    .claim(&req.key, &req.target_node, "worker", 60_000)
                    .await
                    .unwrap();
                let root = jobs
                    .record_root(
                        &claim,
                        SourceTarget {
                            id: "root".into(),
                            name: label.clone(),
                            version: "v1".into(),
                            size: None,
                            directory: true,
                            public_metadata: Vec::new(),
                        },
                    )
                    .await
                    .unwrap();
                jobs.pin_publication(&claim, &root.key).await.unwrap();
                jobs.prepare(&claim, &root.key, None).await.unwrap();
                publish_job_target(&platform, &claim, &root.key)
                    .await
                    .unwrap();
                let page = jobs
                    .record_page(
                        &claim,
                        &root.key,
                        &[],
                        DiscoveryPage {
                            targets: &[SourceTarget {
                                id: format!("t-{label}"),
                                name: format!("{label}.mp4"),
                                version: "v1".into(),
                                size: Some(item_file.size),
                                directory: false,
                                public_metadata: meta,
                            }],
                            ..Default::default()
                        },
                    )
                    .await
                    .unwrap();
                let tk = page[0].key.clone();
                let stg = format!("{}.part", new_id());
                jobs.pin_publication(&claim, &tk).await.unwrap();
                jobs.start_staging(&claim, &tk, &stg).await.unwrap();
                jobs.progress(&claim, &tk, &stg, item_file.size)
                    .await
                    .unwrap();
                jobs.prepare(&claim, &tk, Some(item_file.clone()))
                    .await
                    .unwrap();
                jobs.sealed(&claim, &tk, &item_file.hash, item_file.size)
                    .await
                    .unwrap();
                publish_job_target(&platform, &claim, &tk).await.unwrap();
                jobs.complete(&claim).await.unwrap();
                (req, tk)
            }
        };

        let (req_b, key_cmd_b) = make_single_file_cmd("cmd-b", meta_cmd_b.clone()).await;
        // Command B runs BEFORE Command A retries -> MUST detect conflict via A's surviving
        // pre-edit baseline and NEVER overwrite user's edited body/summary!
        let err_b = Box::pin(
            Publications::new(&store, &platform, None)
                .drain_with_retry(&library, &jobs, &req_b, &stop),
        )
        .await
        .unwrap_err();
        assert!(
            matches!(err_b, ProjectionFailure::BodyConflict(_)),
            "Command B must inherit Command A's surviving pre-edit baseline and conflict, got: {err_b:?}"
        );
        assert!(!jobs.target(&req_b.key, &key_cmd_b).await.unwrap().projected);
        assert_user_content_intact(&library, &fix).await;

        // Finding #8: Ordinary Command C2 now hits Command B's durable Work fence ->
        // fence must record Command C2 in `blocked_commands`, and clearing returns ALL of A, B, C2!
        let meta_cmd_c2 = serde_json::to_vec(&serde_json::json!({
            "work": {
                "external_id": { "namespace": work_ext.namespace, "value": work_ext.value },
                "title": "Shared Work via Cmd C2",
                "body": fix.provider_body,
                "body_format": "markdown"
            },
            "media": {
                "external_id": { "namespace": "trove.alpha", "value": format!("media:cmd-c2-{}", new_id()) },
                "name": "cmdc2.mp4",
                "kind": "video",
                "mime": "video/mp4"
            }
        }))
        .unwrap();
        let (req_c2, key_cmd_c2) = make_single_file_cmd("cmd-c2", meta_cmd_c2).await;
        let err_c2 = Box::pin(
            Publications::new(&store, &platform, None)
                .drain_with_retry(&library, &jobs, &req_c2, &stop),
        )
        .await
        .unwrap_err();
        assert!(matches!(err_c2, ProjectionFailure::BodyConflict(_)));
        assert!(
            !jobs
                .target(&req_c2.key, &key_cmd_c2)
                .await
                .unwrap()
                .projected
        );

        let fence = store
            .work_body_conflict_fence(&fix.workspace, &fix.work_key)
            .await
            .unwrap()
            .expect("fence must exist");
        assert!(
            fence.blocked_commands.contains(&req_c2.key.command_id),
            "blocked ordinary command C2 must be persisted on fence"
        );
        let affected = store
            .clear_work_body_conflict_atomically(&fix.workspace, &fix.work_key, &fence.conflict_id)
            .await
            .unwrap()
            .expect("clearing active fence must succeed");
        assert!(affected.contains(&fix.req.key.command_id));
        assert!(affected.contains(&req_b.key.command_id));
        assert!(affected.contains(&req_c2.key.command_id));

        drop((library, jobs, store));
        files.close().await.unwrap();
        owner.close().await.unwrap();
        Arc::try_unwrap(platform)
            .ok()
            .unwrap()
            .close()
            .await
            .unwrap();
    }

    // --- Finding #5: Missing-fence backfill failure MUST NOT prevent unrelated Work C from completing! ---
    let fix5 = setup_scenario_fixture(
        db_url,
        dir.path(),
        ProjectionMode::OrdinaryFile,
        FaultScenario::MissingFenceReplayHeal,
    )
    .await;
    {
        let owner = Owner::open(db_url).await.unwrap();
        let platform = Arc::new(weft_storage::Store::open(db_url).await.unwrap());
        let mut store = ManagementStore::open(&platform).await.unwrap();
        store.attach_owner(&owner);
        let jobs = JobStore::new(&platform);
        let library = Library::local(owner.clone(), &fix5.workspace);

        // Seed orphaned conflicted target A without its fence.
        let seeded = store
            .target_projection_body_state(&fix5.workspace, &fix5.req.key.command_id, &fix5.key_a)
            .await
            .unwrap()
            .unwrap();
        let state = TargetProjectionBodyState {
            conflicted: true,
            ..seeded
        };
        let temp_fence = crate::store::records::WorkBodyConflictFence {
            version: 1,
            conflict_id: new_id(),
            workspace_id: fix5.workspace.clone(),
            work_key: fix5.work_key.clone(),
            work_item_id: Some(fix5.work_id.clone()),
            command_id: fix5.req.key.command_id.clone(),
            target_key: fix5.key_a.clone(),
            blocked_commands: Vec::new(),
        };
        store
            .save_target_body_conflict_atomically(&state, &temp_fence)
            .await
            .unwrap();
        store
            .test_delete_work_body_conflict_fence_only(&fix5.workspace, &fix5.work_key)
            .await
            .unwrap();

        // Inject mid-tx failure specifically during backfill!
        {
            let mut hooks = store.body_conflict_write_hooks.lock().unwrap();
            hooks.mid_tx = Some(Arc::new(|| {
                Box::pin(async {
                    Err(Error::Catalog(Arc::new(
                        connectrpc::ConnectError::unavailable("backfill write fail"),
                    )))
                })
            }));
        }
        let err =
            Box::pin(Publications::new(&store, &platform, None).drain(&library, &jobs, &fix5.req))
                .await
                .unwrap_err();
        assert!(matches!(err, ProjectionFailure::Retry(_)));
        assert!(
            !jobs
                .target(&fix5.req.key, &fix5.key_a)
                .await
                .unwrap()
                .projected
        );
        assert!(
            !jobs
                .target(&fix5.req.key, &fix5.key_b)
                .await
                .unwrap()
                .projected
        );
        assert!(
            jobs.target(&fix5.req.key, &fix5.key_c)
                .await
                .unwrap()
                .projected,
            "unrelated healthy Work C MUST still complete when missing-fence backfill fails"
        );
        assert_user_content_intact(&library, &fix5).await;

        drop((library, jobs, store));
        owner.close().await.unwrap();
        Arc::try_unwrap(platform)
            .ok()
            .unwrap()
            .close()
            .await
            .unwrap();
    }

    // --- Finding #7: Two healthy targets on the same Work with identical body and DIFFERENT
    // provider summaries MUST BOTH project cleanly with zero false conflict! ---
    {
        let tag = format!("f7-{}", new_id());
        let ws = format!("p0-ws-{tag}");
        let owner = Owner::open(db_url).await.unwrap();
        let platform = Arc::new(weft_storage::Store::open(db_url).await.unwrap());
        let mut store = ManagementStore::open(&platform).await.unwrap();
        store.attach_owner(&owner);
        let files =
            ManagedFiles::new(FileStore::open(dir.path().join(format!("cas-{tag}"))).unwrap());
        let jobs = JobStore::new(&platform);
        let library = Library::local(owner.clone(), &ws);
        library.catalog().initialize().await.unwrap();

        let shared_body = format!(
            "LONG_SHARED_BODY_{tag}\n{}",
            "healthy body text ".repeat(64)
        );
        let meta_1 = serde_json::to_vec(&serde_json::json!({
            "work": {
                "external_id": { "namespace": "trove.alpha", "value": format!("post:{tag}") },
                "title": "Healthy Multi Summary Work",
                "summary": "Provider summary variant one",
                "body": shared_body,
                "body_format": "markdown"
            },
            "media": {
                "external_id": { "namespace": "trove.alpha", "value": format!("media:1-{tag}") },
                "name": "m1.mp4",
                "kind": "video",
                "mime": "video/mp4"
            }
        }))
        .unwrap();
        let meta_2 = serde_json::to_vec(&serde_json::json!({
            "work": {
                "external_id": { "namespace": "trove.alpha", "value": format!("post:{tag}") },
                "title": "Healthy Multi Summary Work",
                "summary": "Provider summary variant two",
                "body": shared_body,
                "body_format": "markdown"
            },
            "media": {
                "external_id": { "namespace": "trove.alpha", "value": format!("media:2-{tag}") },
                "name": "m2.mp4",
                "kind": "video",
                "mime": "video/mp4"
            }
        }))
        .unwrap();
        let mut item_files = Vec::new();
        for name in ["m1.mp4", "m2.mp4"] {
            let p = dir.path().join(format!("{tag}-{name}"));
            std::fs::write(&p, format!("bytes-{tag}-{name}").as_bytes()).unwrap();
            let man = files.import_file(&p).await.unwrap();
            item_files.push(ItemFile {
                hash: man.hash,
                size: man.size,
                media_type: "video/mp4".into(),
            });
        }
        let req = SubmitJob {
            key: JobKey {
                namespace: "trove".into(),
                command_id: new_id(),
            },
            publication_scope: format!("scope-{tag}"),
            target_node: platform.identity().await.unwrap(),
            plugin_id: "trove.alpha".into(),
            artifact: "v1".into(),
            space: library.space(),
            parent_item_id: None,
            source: "root".into(),
            incremental: None,
            expected_root: None,
            name: tag.clone(),
            max_file_bytes: 1024 * 1024,
        };
        jobs.submit(req.clone()).await.unwrap();
        let claim = jobs
            .claim(&req.key, &req.target_node, "worker", 60_000)
            .await
            .unwrap();
        let root = jobs
            .record_root(
                &claim,
                SourceTarget {
                    id: "root".into(),
                    name: tag.clone(),
                    version: "v1".into(),
                    size: None,
                    directory: true,
                    public_metadata: Vec::new(),
                },
            )
            .await
            .unwrap();
        jobs.pin_publication(&claim, &root.key).await.unwrap();
        jobs.prepare(&claim, &root.key, None).await.unwrap();
        publish_job_target(&platform, &claim, &root.key)
            .await
            .unwrap();
        let page = jobs
            .record_page(
                &claim,
                &root.key,
                &[],
                DiscoveryPage {
                    targets: &[
                        SourceTarget {
                            id: "01-m1".into(),
                            name: "m1.mp4".into(),
                            version: "v1".into(),
                            size: Some(item_files[0].size),
                            directory: false,
                            public_metadata: meta_1,
                        },
                        SourceTarget {
                            id: "02-m2".into(),
                            name: "m2.mp4".into(),
                            version: "v1".into(),
                            size: Some(item_files[1].size),
                            directory: false,
                            public_metadata: meta_2,
                        },
                    ],
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        for (idx, t) in page.iter().enumerate() {
            let stg = format!("{}.part", new_id());
            jobs.pin_publication(&claim, &t.key).await.unwrap();
            jobs.start_staging(&claim, &t.key, &stg).await.unwrap();
            jobs.progress(&claim, &t.key, &stg, item_files[idx].size)
                .await
                .unwrap();
            jobs.prepare(&claim, &t.key, Some(item_files[idx].clone()))
                .await
                .unwrap();
            jobs.sealed(&claim, &t.key, &item_files[idx].hash, item_files[idx].size)
                .await
                .unwrap();
            publish_job_target(&platform, &claim, &t.key).await.unwrap();
        }
        jobs.complete(&claim).await.unwrap();

        Box::pin(
            Publications::new(&store, &platform, None)
                .drain_with_retry(&library, &jobs, &req, &stop),
        )
        .await
        .expect("two healthy targets with differing provider summaries must NOT manufacture a false conflict");
        assert!(jobs.target(&req.key, &page[0].key).await.unwrap().projected);
        assert!(jobs.target(&req.key, &page[1].key).await.unwrap().projected);

        drop((library, jobs, store));
        files.close().await.unwrap();
        owner.close().await.unwrap();
        Arc::try_unwrap(platform)
            .ok()
            .unwrap()
            .close()
            .await
            .unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sqlite_review_findings_cross_command_backfill_and_sibling_summary_regressions() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", dir.path().join("f1578.db").display());
    Box::pin(exercise_cross_command_backfill_and_sibling_summary_regressions(&url)).await;
}

/// Regressions for independent review findings #2 (KeepUserBody wrong work_item_id),
/// #3 (stale resolution cannot erase newer unconflicted baseline), #4 (reused Publications
/// instance clears body_conflicts after mid-run resolution so subscription settles & advances),
/// #6 (newly created Work with work_id: None resolved by external identity), and
/// #9 (AcceptProviderBody rejects locked fields unless explicitly unlocked).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sqlite_review_findings_resolution_identity_staleness_reuse_new_work_and_lock_guards() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", dir.path().join("f23469.db").display());
    let fix = setup_scenario_fixture(
        &url,
        dir.path(),
        ProjectionMode::SubscriptionFile,
        FaultScenario::AfterCommitInterrupt,
    )
    .await;
    let fix_other = setup_scenario_fixture(
        &url,
        dir.path(),
        ProjectionMode::OrdinaryFile,
        FaultScenario::AfterCommitInterrupt,
    )
    .await;

    let owner = Owner::open(&url).await.unwrap();
    let platform = Arc::new(weft_storage::Store::open(&url).await.unwrap());
    let mut store = ManagementStore::open(&platform).await.unwrap();
    store.attach_owner(&owner);
    let files = Arc::new(ManagedFiles::new(
        FileStore::open(dir.path().join("cas-f23469")).unwrap(),
    ));
    let host = Arc::new(weft_plugin_host::Host::new());
    let ingest = Arc::new(
        IngestRuntime::open(
            platform.clone(),
            files.clone(),
            dir.path().join("staging-f23469"),
            Config {
                provider_capacity: host.capacity(),
                lease_ms: 3000,
                call_timeout: Duration::from_secs(15),
                max_staging_bytes: 4 * 1024 * 1024,
            },
        )
        .await
        .unwrap(),
    );
    let logging = Arc::new(Logging::open(dir.path().join("logs-f23469"), "info").unwrap());
    let management = Management::new(
        store.clone(),
        platform.clone(),
        ingest.clone(),
        host,
        None,
        logging,
    );
    let jobs = JobStore::new(&platform);
    let stop = CancellationToken::new();

    // --- Finding #4: Reuse the SAME `Publications` consumer across an intermediate `drain()`
    // (simulating `observe()`) -> user resolves mid-run -> final `drain_with_retry()`! ---
    let sub_lib = store.library(&fix.workspace).unwrap();
    let mut reused_publications = Publications::new(&store, &platform, None);
    let mid_err = Box::pin(reused_publications.drain(&sub_lib, &jobs, &fix.req))
        .await
        .unwrap_err();
    assert!(matches!(mid_err, ProjectionFailure::BodyConflict(_)));

    // --- Finding #2: `KeepUserBody` with ANOTHER valid Work's `work_item_id` MUST be rejected
    // without locking the wrong Work and without clearing Work A's fence! ---
    let wrong_work_meta = serde_json::to_vec(&serde_json::json!({
        "work": {
            "external_id": { "namespace": "trove.alpha", "value": format!("post:wrong-{}", new_id()) },
            "title": "Innocent Unrelated Work",
            "body": "unrelated body",
            "body_format": "markdown"
        }
    }))
    .unwrap();
    let wrong_work_id = Box::pin(sub_lib.catalog().project_work_metadata(
        "trove.alpha",
        None,
        None,
        &PublicationMetadata::parse(&wrong_work_meta).unwrap(),
    ))
    .await
    .unwrap();
    let mismatch = management
        .resolve_work_body_conflict(
            &fix.workspace,
            &fix.work_key,
            None,
            WorkBodyConflictResolution::KeepUserBody {
                work_item_id: wrong_work_id.clone(),
            },
        )
        .await
        .unwrap_err();
    assert!(
        matches!(mismatch, Error::Conflict),
        "mismatched work_item_id must be rejected with Conflict, got: {mismatch:?}"
    );
    let wrong_item = sub_lib.get(wrong_work_id.clone()).await.unwrap();
    assert!(
        trove_core::library::catalog::facts::read_locked_fields(&wrong_item).is_empty(),
        "innocent Work B must NOT be locked on mismatch"
    );
    let active_fence = store
        .work_body_conflict_fence(&fix.workspace, &fix.work_key)
        .await
        .unwrap()
        .expect("Work A's fence must remain intact after rejected mismatch");

    // --- Finding #9: Locking ONLY "body" while summary is unlocked & edited keeps conflict active;
    // AcceptProviderBody with unlock_locked_fields=false MUST reject with Conflict! ---
    sub_lib
        .catalog()
        .patch_work_metadata(
            &fix.work_id,
            &WorkMetadataPatch {
                lock_fields: vec!["body".into()],
                ..Default::default()
            },
            None,
            None,
        )
        .await
        .unwrap();
    let accept_rejected = management
        .resolve_work_body_conflict(
            &fix.workspace,
            &fix.work_key,
            Some(&active_fence.conflict_id),
            WorkBodyConflictResolution::AcceptProviderBody {
                unlock_locked_fields: false,
            },
        )
        .await
        .unwrap_err();
    assert!(
        matches!(accept_rejected, Error::Conflict),
        "AcceptProviderBody must reject while body lock prevents applying provider text"
    );
    assert!(
        store
            .work_body_conflict_fence(&fix.workspace, &fix.work_key)
            .await
            .unwrap()
            .is_some()
    );

    // Now resolve via authorized AcceptProviderBody { unlock_locked_fields: true } while
    // `reused_publications` is STILL alive (Finding #4 + #9)!
    let old_conflict_id = active_fence.conflict_id.clone();
    management
        .resolve_work_body_conflict(
            &fix.workspace,
            &fix.work_key,
            Some(&old_conflict_id),
            WorkBodyConflictResolution::AcceptProviderBody {
                unlock_locked_fields: true,
            },
        )
        .await
        .unwrap();
    // Final settlement reuses the SAME `reused_publications` -> MUST succeed (NOT stale BodyConflict!)
    // AND actually apply the provider body (because `body` lock was removed!) AND advance checkpoint!
    Box::pin(reused_publications.drain_with_retry(&sub_lib, &jobs, &fix.req, &stop))
        .await
        .expect("reused Publications must rebuild body_conflicts from DB and finish cleanly");
    assert!(
        jobs.target(&fix.req.key, &fix.key_a)
            .await
            .unwrap()
            .projected
    );
    assert!(
        jobs.target(&fix.req.key, &fix.key_b)
            .await
            .unwrap()
            .projected
    );
    assert_eq!(
        sub_lib
            .catalog()
            .read_work_body_text(&fix.work_id)
            .await
            .unwrap()
            .as_deref(),
        Some(fix.provider_body.as_str()),
        "AcceptProviderBody with unlock_locked_fields=true must actually apply provider body"
    );
    assert_subscription_page_advanced(&store, &jobs, &fix.req).await;

    // --- Finding #3: Stale resolution after conflict was cleared MUST NOT erase a newer
    // unconflicted pre-edit baseline saved for the same Work! ---
    let newer_cmd_id = new_id();
    let newer_baseline = store
        .capture_target_body_baseline(
            &sub_lib,
            "trove.alpha",
            None,
            &PublicationMetadata::parse(
                &serde_json::to_vec(&serde_json::json!({
                    "work": {
                        "external_id": trove_core::library::catalog::ExternalId::from_key(&fix.work_key).unwrap(),
                        "title": "Shared Work",
                        "body": fix.provider_body,
                        "body_format": "markdown"
                    }
                }))
                .unwrap(),
            )
            .unwrap(),
            false,
        )
        .await
        .unwrap();
    let newer_state = TargetProjectionBodyState {
        version: 1,
        workspace_id: fix.workspace.clone(),
        command_id: newer_cmd_id.clone(),
        target_key: "newer-target-key".into(),
        work_key: fix.work_key.clone(),
        baseline: newer_baseline,
        conflicted: false,
    };
    store
        .save_target_projection_body_state(&newer_state)
        .await
        .unwrap();
    // Replay stale resolution for `old_conflict_id` -> must return Ok(None) / Err(NotFound)
    // and MUST NOT delete `newer_state`!
    assert!(
        store
            .clear_work_body_conflict_atomically(&fix.workspace, &fix.work_key, &old_conflict_id)
            .await
            .unwrap()
            .is_none()
    );
    assert!(matches!(
        management
            .resolve_work_body_conflict(
                &fix.workspace,
                &fix.work_key,
                Some(&old_conflict_id),
                WorkBodyConflictResolution::AcceptProviderBody {
                    unlock_locked_fields: false,
                },
            )
            .await,
        Err(Error::NotFound)
    ));
    assert!(
        store
            .target_projection_body_state(&fix.workspace, &newer_cmd_id, "newer-target-key")
            .await
            .unwrap()
            .is_some(),
        "stale resolution must NEVER delete a newer unconflicted pre-edit baseline"
    );

    // --- Finding #6: Newly created Work whose pre-creation baseline had `work_id: None` ->
    // conflict verification discovers and persists `work_id`, AND even if fence had
    // `work_item_id: None`, RPC `PatchCatalogMetadata` still finds and clears it by `work_key`! ---
    let other_lib = store.library(&fix_other.workspace).unwrap();
    let mut pre_creation_state = store
        .target_projection_body_state(
            &fix_other.workspace,
            &fix_other.req.key.command_id,
            &fix_other.key_a,
        )
        .await
        .unwrap()
        .unwrap();
    pre_creation_state.baseline.work_id = None;
    store
        .save_target_projection_body_state(&pre_creation_state)
        .await
        .unwrap();
    let err_new = Box::pin(Publications::new(&store, &platform, None).drain_with_retry(
        &other_lib,
        &jobs,
        &fix_other.req,
        &stop,
    ))
    .await
    .unwrap_err();
    assert!(matches!(err_new, ProjectionFailure::BodyConflict(_)));
    let discovered_fence = store
        .work_body_conflict_fence(&fix_other.workspace, &fix_other.work_key)
        .await
        .unwrap()
        .expect("fence must be persisted for newly-created Work");
    assert_eq!(
        discovered_fence.work_item_id.as_deref(),
        Some(fix_other.work_id.as_str()),
        "verify_work_body_baseline must populate resolved work_id when discovering newly-created Work"
    );

    // Also test legacy/fallback fence with `work_item_id: None` -> RPC PatchCatalogMetadata
    // locking ["body", "summary"] MUST still find and clear it via Work's `trove:external_id`!
    let mut state_no_id = store
        .target_projection_body_state(
            &fix_other.workspace,
            &fix_other.req.key.command_id,
            &fix_other.key_a,
        )
        .await
        .unwrap()
        .unwrap();
    state_no_id.baseline.work_id = None;
    let fence_no_id = crate::store::records::WorkBodyConflictFence {
        work_item_id: None,
        ..discovered_fence
    };
    store
        .test_delete_work_body_conflict_fence_only(&fix_other.workspace, &fix_other.work_key)
        .await
        .unwrap();
    store
        .save_target_body_conflict_atomically(&state_no_id, &fence_no_id)
        .await
        .unwrap();
    let other_scope = TrashScope::library_owner(&fix_other.workspace).unwrap();
    management
        .rpc_patch_catalog_metadata(
            Some(&other_scope),
            PatchCatalogMetadataRequest {
                workspace_id: fix_other.workspace.clone(),
                item_id: fix_other.work_id.clone(),
                lock_fields: vec!["body".into(), "summary".into()],
                ..Default::default()
            },
            false,
        )
        .await
        .unwrap();
    assert!(
        store
            .work_body_conflict_fence(&fix_other.workspace, &fix_other.work_key)
            .await
            .unwrap()
            .is_none(),
        "RPC PatchCatalogMetadata must find and clear fence by work_key even when work_item_id is None"
    );
    Box::pin(Publications::new(&store, &platform, None).drain_with_retry(
        &other_lib,
        &jobs,
        &fix_other.req,
        &stop,
    ))
    .await
    .unwrap();
    assert!(
        jobs.target(&fix_other.req.key, &fix_other.key_a)
            .await
            .unwrap()
            .projected
    );
    assert!(
        jobs.target(&fix_other.req.key, &fix_other.key_b)
            .await
            .unwrap()
            .projected
    );
    assert_user_content_intact(&other_lib, &fix_other).await;

    management.close().await.unwrap();
    drop((reused_publications, management, jobs, store, ingest));
    Arc::try_unwrap(files).ok().unwrap().close().await.unwrap();
    owner.close().await.unwrap();
    Arc::try_unwrap(platform)
        .ok()
        .unwrap()
        .close()
        .await
        .unwrap();
}

#[cfg(feature = "postgres")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires a fresh isolated PostgreSQL database"]
async fn pg_review_findings_cross_command_backfill_and_sibling_summary_regressions() {
    let url =
        std::env::var("TROVE_TEST_DATABASE_URL").expect("isolated PostgreSQL database required");
    assert!(url.starts_with("postgres:") || url.starts_with("postgresql:"));
    Owner::migrate(&url).await.unwrap();
    Box::pin(exercise_cross_command_backfill_and_sibling_summary_regressions(&url)).await;
}

/// Rolling-lifecycle body-conflict & projection-repair fencing contract (runs on
/// BOTH SQLite and real PostgreSQL 18):
/// 1. Standby executes zero projection repairs (`active_projection_repair_loops == 0`)
///    and rejects `repair_pending_projections`, `resolve_work_body_conflict`, and
///    non-dry-run `rpc_patch_catalog_metadata` with `Error::Fenced`.
/// 2. Fenced Host A late writes in `save_target_body_conflict_atomically`,
///    `Publications::drain_with_retry`, `repair_pending_projections`,
///    `resolve_work_body_conflict`, and background `run_projection_repairs` abort
///    with `Error::Fenced` without altering user body, summary, or fence.
/// 3. Host B promotes and repairs only missing targets: unrelated Work C completes,
///    while conflicted Work A/B stays fenced until explicit resolution.
/// 4. `prepare_handoff` -> `resume_from_handoff` spawns EXACTLY ONE
///    `run_projection_repairs` loop and preserves live conflict-resolution wakeup,
///    which advances A & B once while keeping user body/summary intact.
async fn exercise_rolling_lifecycle_body_conflict_fencing(url: &str) {
    use sea_orm::{ActiveValue::Set, EntityTrait};
    use std::sync::atomic::Ordering;
    use weft_storage::WriterFence;

    let dir = tempfile::tempdir().unwrap();
    let fix = setup_scenario_fixture(
        url,
        dir.path(),
        ProjectionMode::OrdinaryFile,
        FaultScenario::AfterCommitInterrupt,
    )
    .await;

    async fn set_owner_fence(owner: &Owner, fence: WriterFence) {
        owner
            .storage(move |store| {
                Box::pin(async move {
                    store.set_writer_fence(fence);
                    Ok(())
                })
            })
            .await
            .unwrap();
    }

    // Open Host A and promote it to epoch 2.
    let platform_a = Arc::new(weft_storage::Store::open(url).await.unwrap());
    let epoch_a = platform_a
        .promote_writer_epoch(None, "host-a-body-fence")
        .await
        .unwrap();
    let owner_a = Owner::open(url).await.unwrap();
    set_owner_fence(
        &owner_a,
        WriterFence::Active {
            epoch: epoch_a,
            holder_id: "host-a-body-fence".into(),
        },
    )
    .await;
    let mut store_a = ManagementStore::open(&platform_a).await.unwrap();
    store_a.attach_owner(&owner_a);
    let files_a = Arc::new(ManagedFiles::new(
        FileStore::open(dir.path().join("cas-a")).unwrap(),
    ));
    let host_a = Arc::new(weft_plugin_host::Host::new());
    let ingest_a = Arc::new(
        IngestRuntime::open(
            platform_a.clone(),
            files_a.clone(),
            dir.path().join("staging-a"),
            Config {
                provider_capacity: host_a.capacity(),
                lease_ms: 3000,
                call_timeout: Duration::from_secs(15),
                max_staging_bytes: 4 * 1024 * 1024,
            },
        )
        .await
        .unwrap(),
    );
    let logging_a = Arc::new(Logging::open(dir.path().join("logs-a"), "info").unwrap());
    let mgmt_a = Management::new(
        store_a.clone(),
        platform_a.clone(),
        ingest_a.clone(),
        host_a.clone(),
        None,
        logging_a.clone(),
    );

    // Insert Source + frozen ManagementStore binding for `fix.req` so
    // `repair_pending_projections` and `wake_after_body_conflict_resolution`
    // drive the real command lifecycle.
    let source_id = new_id();
    let node_id = platform_a.identity().await.unwrap();
    store_a
        .mutate(Mutation {
            command_id: new_id(),
            expected_revision: 0,
            record: Some(Record {
                value: Some(record::Value::Source(
                    Source {
                        id: source_id.clone(),
                        workspace_id: fix.workspace.clone(),
                        provider: fix.req.plugin_id.clone(),
                        remote_id: fix.req.source.clone(),
                        label: "Rolling Body Fence Source".into(),
                        entry_name: fix.req.name.clone(),
                        execution_node_id: node_id,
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
    let binding = crate::store::Binding {
        source_id: source_id.clone(),
        source_revision: 1,
        executor: "test-exec".into(),
        start_on_submit: false,
        recovery_start: None,
        view: None,
        view_frozen: true,
        placement: None,
        capture_writeback: None,
        capture_replay: None,
        replaced_by_command_id: None,
        replaces_command_id: None,
        request: fix.req.clone(),
    };
    let submit_for_digest = Submit {
        command_id: fix.req.key.command_id.clone(),
        source_id: source_id.clone(),
        artifact: fix.req.artifact.clone(),
        max_file_bytes: fix.req.max_file_bytes,
        start: Some(false),
        ..Default::default()
    };
    let submit_digest = blake3::hash(&serde_json::to_vec(&submit_for_digest).unwrap())
        .to_hex()
        .to_string();
    {
        let tx = store_a.begin().await.unwrap();
        ManagementStore::lock(&tx).await.unwrap();
        let mut row = crate::store::entities::binding::ActiveModel {
            command_id: Set(fix.req.key.command_id.clone()),
            digest: Set(submit_digest),
            source_id: Set(source_id),
            ..Default::default()
        };
        crate::store::binding_projection::set(&mut row, &binding).unwrap();
        crate::store::entities::binding::Entity::insert(row)
            .exec_without_returning(&tx)
            .await
            .unwrap();
        tx.commit().await.unwrap();
    }
    store_a
        .binding(&fix.req.key.command_id)
        .await
        .expect("inserted test binding must decode cleanly");

    // Trigger initial body conflict on Host A: A & B stay pending + fenced, C projects.
    // Then reset C back to `projected = false` so Host B has a real missing target C
    // to repair upon promotion!
    let jobs_a = JobStore::new(&platform_a);
    let lib_a = store_a.library(&fix.workspace).unwrap();
    let stop_a = CancellationToken::new();
    let err_a = Box::pin(
        Publications::new(&store_a, &platform_a, None)
            .drain_with_retry(&lib_a, &jobs_a, &fix.req, &stop_a),
    )
    .await
    .unwrap_err();
    assert!(matches!(err_a, ProjectionFailure::BodyConflict(_)));
    let initial_fence = store_a
        .work_body_conflict_fence(&fix.workspace, &fix.work_key)
        .await
        .unwrap()
        .expect("durable WorkBodyConflictFence must exist");
    let state_a = store_a
        .target_projection_body_state(&fix.workspace, &fix.req.key.command_id, &fix.key_a)
        .await
        .unwrap()
        .expect("conflicted state for A must exist");

    // Reset target C back to unprojected so Host B has a missing unrelated target to repair.
    {
        use sea_orm::{
            ConnectionTrait,
            sea_query::{Alias, Expr, ExprTrait, Query},
        };
        let tx = store_a.begin().await.unwrap();
        tx.execute(
            Query::update()
                .table(Alias::new("weft_ingest_target"))
                .value(Alias::new("projected"), false)
                .and_where(Expr::col(Alias::new("command_id")).eq(&fix.req.key.command_id))
                .and_where(Expr::col(Alias::new("target_key")).eq(&fix.key_c)),
        )
        .await
        .unwrap();
        tx.commit().await.unwrap();
    }
    assert!(
        !jobs_a
            .target(&fix.req.key, &fix.key_c)
            .await
            .unwrap()
            .projected
    );

    // 1. Open Host B in Standby: ZERO projection repair loops, and standby MUST reject
    //    `repair_pending_projections`, `resolve_work_body_conflict`, and non-dry-run
    //    `rpc_patch_catalog_metadata` with `Error::Fenced`.
    let platform_b = Arc::new(weft_storage::Store::open(url).await.unwrap());
    platform_b.set_writer_fence(WriterFence::ReadOnly);
    let owner_b = Owner::open(url).await.unwrap();
    set_owner_fence(&owner_b, WriterFence::ReadOnly).await;
    let mut store_b = ManagementStore::open_standby(platform_b.clone(), 64)
        .await
        .unwrap();
    store_b.attach_owner(&owner_b);
    let files_b = Arc::new(ManagedFiles::new(
        FileStore::open(dir.path().join("cas-b")).unwrap(),
    ));
    let host_b = Arc::new(weft_plugin_host::Host::new());
    let ingest_b = Arc::new(
        IngestRuntime::open_standby(
            platform_b.clone(),
            files_b.clone(),
            dir.path().join("staging-b"),
            Config {
                provider_capacity: host_b.capacity(),
                lease_ms: 3000,
                call_timeout: Duration::from_secs(15),
                max_staging_bytes: 4 * 1024 * 1024,
            },
            None,
            None,
        )
        .await
        .unwrap(),
    );
    let logging_b = Arc::new(Logging::open(dir.path().join("logs-b"), "info").unwrap());
    let mgmt_b = Management::new_standby(
        store_b.clone(),
        platform_b.clone(),
        ingest_b.clone(),
        host_b.clone(),
        None,
        logging_b.clone(),
        None,
        None,
    );

    assert_eq!(
        mgmt_b
            .active_projection_repair_loops
            .load(Ordering::SeqCst),
        0,
        "standby must spawn zero run_projection_repairs loops"
    );
    assert!(matches!(
        mgmt_b
            .repair_pending_projections(Some(&fix.req.key.command_id))
            .await,
        Err(Error::Fenced)
    ));
    assert!(matches!(
        mgmt_b
            .resolve_work_body_conflict(
                &fix.workspace,
                &fix.work_key,
                Some(&initial_fence.conflict_id),
                WorkBodyConflictResolution::KeepUserBody {
                    work_item_id: fix.work_id.clone(),
                },
            )
            .await,
        Err(Error::Fenced)
    ));
    let scope = TrashScope::library_owner(&fix.workspace).unwrap();
    assert!(matches!(
        mgmt_b
            .rpc_patch_catalog_metadata(
                Some(&scope),
                PatchCatalogMetadataRequest {
                    workspace_id: fix.workspace.clone(),
                    item_id: fix.work_id.clone(),
                    lock_fields: vec!["body".into(), "summary".into()],
                    dry_run: false,
                    ..Default::default()
                },
                false,
            )
            .await,
        Err(Error::Fenced)
    ));
    // Standby executed ZERO repairs (target C is still unprojected).
    assert!(
        !jobs_a
            .target(&fix.req.key, &fix.key_c)
            .await
            .unwrap()
            .projected
    );

    // 2. Promote Host B to epoch 3, fencing Host A (still holding stale epoch 2 in memory!).
    let epoch_b = platform_b
        .promote_writer_epoch(Some(epoch_a), "host-b-body-fence")
        .await
        .unwrap();
    set_owner_fence(
        &owner_b,
        WriterFence::Active {
            epoch: epoch_b,
            holder_id: "host-b-body-fence".into(),
        },
    )
    .await;
    ingest_b
        .activate_writer(&BTreeSet::new(), &BTreeSet::new())
        .await
        .unwrap();
    mgmt_b
        .activate_owner(
            &fix.workspace,
            u64::try_from(epoch_b).unwrap(),
            &BTreeSet::new(),
        )
        .await
        .unwrap();

    // Wait briefly for Host B's single run_projection_repairs loop to register.
    tokio::time::timeout(Duration::from_secs(5), async {
        while mgmt_b
            .active_projection_repair_loops
            .load(Ordering::SeqCst)
            != 1
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("promoted Host B must run exactly one run_projection_repairs loop");

    // 3. Fenced Host A late writes MUST fail with `Error::Fenced` without altering
    //    user body, summary, or fence!
    let mut forged_fence = initial_fence.clone();
    forged_fence.conflict_id = new_id();
    assert!(
        matches!(
            store_a
                .save_target_body_conflict_atomically(&state_a, &forged_fence)
                .await,
            Err(Error::Fenced)
        ),
        "fenced Host A save_target_body_conflict_atomically must return Error::Fenced"
    );
    let drain_started = std::time::Instant::now();
    let fenced_drain = Box::pin(
        Publications::new(&store_a, &platform_a, None)
            .drain_with_retry(&lib_a, &jobs_a, &fix.req, &stop_a),
    )
    .await;
    assert!(
        matches!(fenced_drain, Err(ProjectionFailure::Retry(ref e)) if e.is_fenced()),
        "fenced Host A Publications::drain_with_retry must abort immediately with Fenced, got {fenced_drain:?}"
    );
    assert!(
        drain_started.elapsed() < Duration::from_secs(2),
        "fenced Host A drain_with_retry must NOT sleep through exponential backoff"
    );
    assert!(matches!(
        mgmt_a
            .repair_pending_projections(Some(&fix.req.key.command_id))
            .await,
        Err(Error::Fenced)
    ));
    assert!(matches!(
        mgmt_a
            .resolve_work_body_conflict(
                &fix.workspace,
                &fix.work_key,
                Some(&initial_fence.conflict_id),
                WorkBodyConflictResolution::KeepUserBody {
                    work_item_id: fix.work_id.clone(),
                },
            )
            .await,
        Err(Error::Fenced)
    ));

    // Trigger Host A's background `run_projection_repairs` loop: it must observe Fenced
    // and exit cleanly WITHOUT recording a failure or mutating SQL!
    super::enqueue_projection_repair_after(
        &mgmt_a.projection_repair_queue,
        &mgmt_a.projection_repair_wake,
        fix.req.key.command_id.clone(),
        Duration::ZERO,
    );
    tokio::time::timeout(Duration::from_secs(5), async {
        while mgmt_a
            .active_projection_repair_loops
            .load(Ordering::SeqCst)
            != 0
        {
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    })
    .await
    .expect("fenced Host A background run_projection_repairs must exit cleanly without requeuing");
    assert!(
        mgmt_a
            .failures
            .lock()
            .expect("failures")
            .first
            .is_none(),
        "fenced background projection repair must not record failure"
    );

    // Verify user body, summary, and original fence are untouched on Host B!
    let lib_b = store_b.library(&fix.workspace).unwrap();
    let jobs_b = JobStore::new(&platform_b);
    assert_user_content_intact(&lib_b, &fix).await;
    assert_eq!(
        store_b
            .work_body_conflict_fence(&fix.workspace, &fix.work_key)
            .await
            .unwrap()
            .expect("original fence intact")
            .conflict_id,
        initial_fence.conflict_id
    );

    // 4. Promoted Host B repairs ONLY missing target C (unrelated Work completes),
    //    while conflicted Work A/B stays fenced!
    let repair_resp = mgmt_b
        .repair_pending_projections(Some(&fix.req.key.command_id))
        .await
        .unwrap();
    assert_eq!(repair_resp.targets_projected, 1);
    assert_eq!(repair_resp.targets_remaining, 2);
    assert!(
        jobs_b
            .target(&fix.req.key, &fix.key_c)
            .await
            .unwrap()
            .projected,
        "Host B must repair missing unrelated Work C"
    );
    assert!(
        !jobs_b
            .target(&fix.req.key, &fix.key_a)
            .await
            .unwrap()
            .projected
    );
    assert!(
        !jobs_b
            .target(&fix.req.key, &fix.key_b)
            .await
            .unwrap()
            .projected
    );
    assert_user_content_intact(&lib_b, &fix).await;

    // 5. `prepare_handoff` -> `resume_from_handoff` on Host B:
    //    - During PreparingHandoff: 0 active repair loops, `resolve_work_body_conflict` fenced.
    //    - After `resume_from_handoff`: EXACTLY ONE `run_projection_repairs` loop active!
    let handoff = mgmt_b.prepare_handoff(5_000).await.unwrap();
    assert!(handoff.drained_cleanly);
    assert_eq!(
        mgmt_b
            .active_projection_repair_loops
            .load(Ordering::SeqCst),
        0,
        "prepare_handoff must stop run_projection_repairs cleanly"
    );
    assert!(matches!(
        mgmt_b
            .resolve_work_body_conflict(
                &fix.workspace,
                &fix.work_key,
                Some(&initial_fence.conflict_id),
                WorkBodyConflictResolution::KeepUserBody {
                    work_item_id: fix.work_id.clone(),
                },
            )
            .await,
        Err(Error::Fenced)
    ));

    mgmt_b.resume_from_handoff(&fix.workspace).await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        while mgmt_b
            .active_projection_repair_loops
            .load(Ordering::SeqCst)
            != 1
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("resume_from_handoff must spawn exactly one run_projection_repairs loop");
    // Give any accidental duplicate spawn a moment to appear and assert strictly == 1.
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(
        mgmt_b
            .active_projection_repair_loops
            .load(Ordering::SeqCst),
        1,
        "resume_from_handoff must never spawn duplicate run_projection_repairs loops"
    );

    // 6. Explicit active resolution on Host B advances A & B automatically via the
    //    resumed single `run_projection_repairs` loop (live wakeup!) and succeeds exactly once!
    let resolved_cmds = mgmt_b
        .resolve_work_body_conflict(
            &fix.workspace,
            &fix.work_key,
            Some(&initial_fence.conflict_id),
            WorkBodyConflictResolution::KeepUserBody {
                work_item_id: fix.work_id.clone(),
            },
        )
        .await
        .unwrap();
    assert!(resolved_cmds.contains(&fix.req.key.command_id));
    // Second resolution of the same conflict must fail (advances exactly once).
    assert!(matches!(
        mgmt_b
            .resolve_work_body_conflict(
                &fix.workspace,
                &fix.work_key,
                Some(&initial_fence.conflict_id),
                WorkBodyConflictResolution::KeepUserBody {
                    work_item_id: fix.work_id.clone(),
                },
            )
            .await,
        Err(Error::NotFound)
    ));

    // Wait for Host B's live background `run_projection_repairs` loop to project A & B!
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let a_done = jobs_b
                .target(&fix.req.key, &fix.key_a)
                .await
                .unwrap()
                .projected;
            let b_done = jobs_b
                .target(&fix.req.key, &fix.key_b)
                .await
                .unwrap()
                .projected;
            if a_done && b_done {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("resumed Host B background run_projection_repairs must project A and B after conflict resolution");
    assert_user_content_intact(&lib_b, &fix).await;
    assert!(
        store_b
            .work_body_conflict_fence(&fix.workspace, &fix.work_key)
            .await
            .unwrap()
            .is_none()
    );

    let _ = mgmt_a.demote_owner().await;
    let _ = mgmt_a.close().await;
    let _ = mgmt_b.close().await;
    drop((mgmt_a, mgmt_b, jobs_a, jobs_b, store_a, store_b, ingest_a, ingest_b));
    let _ = host_a.close().await;
    let _ = host_b.close().await;
    let _ = logging_a.close().await;
    let _ = logging_b.close().await;
    let _ = Arc::try_unwrap(files_a).ok().unwrap().close().await;
    let _ = Arc::try_unwrap(files_b).ok().unwrap().close().await;
    let _ = owner_a.close().await;
    let _ = owner_b.close().await;
    let _ = Arc::try_unwrap(platform_a).ok().unwrap().close().await;
    let _ = Arc::try_unwrap(platform_b).ok().unwrap().close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn sqlite_rolling_lifecycle_body_conflict_fencing() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", dir.path().join("rolling-body-fence.db").display());
    Box::pin(exercise_rolling_lifecycle_body_conflict_fencing(&url)).await;
}

#[cfg(feature = "postgres")]
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
#[ignore = "requires a fresh isolated PostgreSQL database"]
async fn pg_rolling_lifecycle_body_conflict_fencing() {
    use futures::FutureExt as _;
    use sea_orm::{ConnectionTrait as _, Database};

    let base_url =
        std::env::var("TROVE_TEST_DATABASE_URL").expect("isolated PostgreSQL database required");
    assert!(base_url.starts_with("postgres:") || base_url.starts_with("postgresql:"));

    // Create a dedicated ephemeral database on the same server so promoting `weft_metadata`
    // writer epochs during this rolling-lifecycle test never mutates the shared PG database
    // used by sibling `body_conflict_recovery_tests` tests.
    let db_name = format!("trove_rolling_body_{}", uuid::Uuid::now_v7().simple());
    let mut parsed = url::Url::parse(&base_url).expect("valid PostgreSQL URL");
    parsed.set_path(&format!("/{db_name}"));
    let isolated_url = parsed.to_string();

    let admin = Database::connect(&base_url)
        .await
        .expect("connect to PostgreSQL admin database");
    admin
        .execute_unprepared(&format!(r#"CREATE DATABASE "{db_name}""#))
        .await
        .expect("create isolated rolling-lifecycle database");

    let run = std::panic::AssertUnwindSafe(async {
        Owner::migrate(&isolated_url).await.unwrap();
        Box::pin(exercise_rolling_lifecycle_body_conflict_fencing(
            &isolated_url,
        ))
        .await;
    })
    .catch_unwind()
    .await;

    let _ = admin
        .execute_unprepared(&format!(
            r#"DROP DATABASE IF EXISTS "{db_name}" WITH (FORCE)"#
        ))
        .await;
    let _ = admin.close().await;

    if let Err(payload) = run {
        std::panic::resume_unwind(payload);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn p0_2_concurrent_body_conflict_resolutions_serialize_without_unlocking_user_body() {
    use trove_core::library::catalog::facts;

    let dir = tempfile::Builder::new()
        .prefix("p0-2-concurrent-conflict-")
        .tempdir_in("/tmp")
        .unwrap();
    let url = format!("sqlite:{}", dir.path().join("p0-2.db").display());
    let fix = setup_scenario_fixture(
        &url,
        dir.path(),
        ProjectionMode::OrdinaryFile,
        FaultScenario::AfterCommitInterrupt,
    )
    .await;
    let fix_patch_race = setup_scenario_fixture(
        &url,
        dir.path(),
        ProjectionMode::OrdinaryFile,
        FaultScenario::AfterCommitInterrupt,
    )
    .await;

    let owner = Owner::open(&url).await.unwrap();
    let platform = Arc::new(weft_storage::Store::open(&url).await.unwrap());
    let mut store = ManagementStore::open(&platform).await.unwrap();
    store.attach_owner(&owner);
    let files = Arc::new(ManagedFiles::new(
        FileStore::open(dir.path().join("cas-p0-2")).unwrap(),
    ));
    let host = Arc::new(weft_plugin_host::Host::new());
    let ingest = Arc::new(
        IngestRuntime::open(
            platform.clone(),
            files.clone(),
            dir.path().join("staging-p0-2"),
            Config {
                provider_capacity: host.capacity(),
                lease_ms: 3000,
                call_timeout: Duration::from_secs(15),
                max_staging_bytes: 4 * 1024 * 1024,
            },
        )
        .await
        .unwrap(),
    );
    let logging = Arc::new(Logging::open(dir.path().join("logs-p0-2"), "info").unwrap());
    let management = Management::new(
        store.clone(),
        platform.clone(),
        ingest.clone(),
        host.clone(),
        None,
        logging.clone(),
    );
    let jobs = JobStore::new(&platform);
    let stop = CancellationToken::new();

    for f in [&fix, &fix_patch_race] {
        let lib = store.library(&f.workspace).unwrap();
        let err = Box::pin(
            Publications::new(&store, &platform, None)
                .drain_with_retry(&lib, &jobs, &f.req, &stop),
        )
        .await
        .unwrap_err();
        assert!(matches!(err, ProjectionFailure::BodyConflict(_)));
    }
    let fence1 = store
        .work_body_conflict_fence(&fix.workspace, &fix.work_key)
        .await
        .unwrap()
        .expect("active fence C1");

    // 1. Serialize concurrent `KeepUserBody` and `AcceptProviderBody { unlock_locked_fields: true }`
    //    for the same conflict ID using the workspace projection mutex:
    //    `KeepUserBody` acquires the FIFO mutex first, locks `["body", "summary"]`, and clears C1;
    //    `AcceptProviderBody` enters second, observes C1 gone, and fails WITHOUT unlocking user fields!
    let held_lock = management.projection_lock(&fix.workspace).lock_owned().await;
    let keep_task = {
        let mgmt = management.clone();
        let ws = fix.workspace.clone();
        let wk = fix.work_key.clone();
        let cid = fence1.conflict_id.clone();
        let wid = fix.work_id.clone();
        tokio::spawn(async move {
            mgmt.resolve_work_body_conflict(
                &ws,
                &wk,
                Some(&cid),
                WorkBodyConflictResolution::KeepUserBody { work_item_id: wid },
            )
            .await
        })
    };
    tokio::time::sleep(Duration::from_millis(40)).await;
    let accept_task = {
        let mgmt = management.clone();
        let ws = fix.workspace.clone();
        let wk = fix.work_key.clone();
        let cid = fence1.conflict_id.clone();
        tokio::spawn(async move {
            mgmt.resolve_work_body_conflict(
                &ws,
                &wk,
                Some(&cid),
                WorkBodyConflictResolution::AcceptProviderBody {
                    unlock_locked_fields: true,
                },
            )
            .await
        })
    };
    tokio::time::sleep(Duration::from_millis(40)).await;
    drop(held_lock);

    let keep_res = keep_task.await.unwrap();
    let accept_res = accept_task.await.unwrap();
    assert!(keep_res.is_ok(), "KeepUserBody must win cleanly: {keep_res:?}");
    assert!(
        matches!(accept_res, Err(Error::NotFound | Error::Conflict)),
        "losing concurrent AcceptProviderBody must fail cleanly, got {accept_res:?}"
    );

    let lib = store.library(&fix.workspace).unwrap();
    let work_item = lib.catalog().get(fix.work_id.clone()).await.unwrap();
    let locked = facts::read_locked_fields(&work_item);
    assert!(
        facts::is_field_locked(&locked, "body") && facts::is_field_locked(&locked, "summary"),
        "losing AcceptProviderBody must NEVER unlock user-protected body/summary; locked={locked:?}"
    );
    assert_user_content_intact(&lib, &fix).await;

    // 2. Stale `AcceptProviderBody { unlock_locked_fields: true }` targeting an older conflict_id
    //    when a newer conflict generation C2 is active MUST fail with `Error::Conflict`
    //    WITHOUT unlocking user-protected fields!
    let newer_conflict_id = new_id();
    let newer_state = TargetProjectionBodyState {
        version: 1,
        workspace_id: fix.workspace.clone(),
        command_id: fix.req.key.command_id.clone(),
        target_key: fix.key_a.clone(),
        work_key: fix.work_key.clone(),
        baseline: trove_core::library::catalog::projection::ObservedWorkBodyBaseline {
            work_id: Some(fix.work_id.clone()),
            initial_summary_hash: None,
            initial_body_item_id: None,
            initial_body_version: None,
            initial_body_text_hash: None,
            created_body_item_id: None,
            expected_provider_summary_hash: None,
            expected_provider_body_hash: None,
        },
        conflicted: true,
    };
    let newer_fence = crate::store::records::WorkBodyConflictFence {
        version: 1,
        conflict_id: newer_conflict_id.clone(),
        workspace_id: fix.workspace.clone(),
        work_key: fix.work_key.clone(),
        work_item_id: Some(fix.work_id.clone()),
        command_id: fix.req.key.command_id.clone(),
        target_key: fix.key_a.clone(),
        blocked_commands: Vec::new(),
    };
    store
        .save_target_body_conflict_atomically(&newer_state, &newer_fence)
        .await
        .unwrap();
    let stale_err = management
        .resolve_work_body_conflict(
            &fix.workspace,
            &fix.work_key,
            Some(&fence1.conflict_id),
            WorkBodyConflictResolution::AcceptProviderBody {
                unlock_locked_fields: true,
            },
        )
        .await
        .unwrap_err();
    assert!(
        matches!(stale_err, Error::Conflict),
        "stale conflict ID against newer conflict generation must return Error::Conflict, got {stale_err:?}"
    );
    let work_item_after = lib.catalog().get(fix.work_id.clone()).await.unwrap();
    let locked_after = facts::read_locked_fields(&work_item_after);
    assert!(
        facts::is_field_locked(&locked_after, "body")
            && facts::is_field_locked(&locked_after, "summary"),
        "stale resolution returning Conflict must NEVER unlock body/summary; locked={locked_after:?}"
    );

    // 3. Concurrent conflict-affecting `rpc_patch_catalog_metadata(lock_fields)` and
    //    `resolve_work_body_conflict(AcceptProviderBody { unlock_locked_fields: true })`
    //    serialize on the exact same workspace projection mutex so user locks survive intact.
    let fence2 = store
        .work_body_conflict_fence(&fix_patch_race.workspace, &fix_patch_race.work_key)
        .await
        .unwrap()
        .expect("active fence C2");
    let held_lock2 = management
        .projection_lock(&fix_patch_race.workspace)
        .lock_owned()
        .await;
    let patch_task = {
        let mgmt = management.clone();
        let ws = fix_patch_race.workspace.clone();
        let wid = fix_patch_race.work_id.clone();
        tokio::spawn(async move {
            mgmt.rpc_patch_catalog_metadata(
                None,
                PatchCatalogMetadataRequest {
                    workspace_id: ws,
                    item_id: wid,
                    lock_fields: vec!["body".into(), "summary".into()],
                    ..Default::default()
                },
                true,
            )
            .await
        })
    };
    tokio::time::sleep(Duration::from_millis(40)).await;
    let accept_task2 = {
        let mgmt = management.clone();
        let ws = fix_patch_race.workspace.clone();
        let wk = fix_patch_race.work_key.clone();
        let cid = fence2.conflict_id.clone();
        tokio::spawn(async move {
            mgmt.resolve_work_body_conflict(
                &ws,
                &wk,
                Some(&cid),
                WorkBodyConflictResolution::AcceptProviderBody {
                    unlock_locked_fields: true,
                },
            )
            .await
        })
    };
    tokio::time::sleep(Duration::from_millis(40)).await;
    drop(held_lock2);

    patch_task.await.unwrap().unwrap();
    assert!(matches!(
        accept_task2.await.unwrap(),
        Err(Error::NotFound | Error::Conflict)
    ));
    let lib2 = store.library(&fix_patch_race.workspace).unwrap();
    let item2 = lib2
        .catalog()
        .get(fix_patch_race.work_id.clone())
        .await
        .unwrap();
    let locked2 = facts::read_locked_fields(&item2);
    assert!(
        facts::is_field_locked(&locked2, "body") && facts::is_field_locked(&locked2, "summary"),
        "concurrent rpc_patch_catalog_metadata lock must not be undone by stale AcceptProviderBody"
    );

    let _ = management.close().await;
    drop((management, jobs, store, ingest));
    let _ = host.close().await;
    let _ = logging.close().await;
    let _ = Arc::try_unwrap(files).ok().unwrap().close().await;
    let _ = owner.close().await;
    let _ = Arc::try_unwrap(platform).ok().unwrap().close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn p1_5_patch_catalog_metadata_respects_management_drain_admission() {
    use trove_core::library::{ItemContentKind, ItemMutation};

    let dir = tempfile::Builder::new()
        .prefix("p1-5-patch-drain-")
        .tempdir_in("/tmp")
        .unwrap();
    let url = format!("sqlite:{}", dir.path().join("p1-5.db").display());
    let fix = setup_scenario_fixture(
        &url,
        dir.path(),
        ProjectionMode::OrdinaryFile,
        FaultScenario::AfterCommitInterrupt,
    )
    .await;

    let owner = Owner::open(&url).await.unwrap();
    let platform = Arc::new(weft_storage::Store::open(&url).await.unwrap());
    let mut store = ManagementStore::open(&platform).await.unwrap();
    store.attach_owner(&owner);
    let files = Arc::new(ManagedFiles::new(
        FileStore::open(dir.path().join("cas-p1-5")).unwrap(),
    ));
    let host = Arc::new(weft_plugin_host::Host::new());
    let ingest = Arc::new(
        IngestRuntime::open(
            platform.clone(),
            files.clone(),
            dir.path().join("staging-p1-5"),
            Config {
                provider_capacity: host.capacity(),
                lease_ms: 3000,
                call_timeout: Duration::from_secs(15),
                max_staging_bytes: 4 * 1024 * 1024,
            },
        )
        .await
        .unwrap(),
    );
    let logging = Arc::new(Logging::open(dir.path().join("logs-p1-5"), "info").unwrap());
    let management = Management::new(
        store.clone(),
        platform.clone(),
        ingest.clone(),
        host.clone(),
        None,
        logging.clone(),
    );

    // Create a live non-work catalog item (Tag) so the non-work extension-patch branch is covered.
    let lib = store.library(&fix.workspace).unwrap();
    let created = lib
        .apply(
            format!("test:create-tag:{}", new_id()),
            None,
            vec![ItemMutation::Create {
                temp_id: "tag".into(),
                kind: ItemContentKind::Metadata,
                types: vec![
                    trove_core::library::catalog::CATALOG_TYPE.into(),
                    trove_core::library::catalog::TAG_TYPE.into(),
                ],
                title: "test-tag".into(),
                properties: Default::default(),
                file: None,
            }],
        )
        .await
        .unwrap();
    let tag_id = created.created_items["tag"].clone();

    // 1. Start an in-flight mutating work PatchCatalogMetadata blocked on projection_lock.
    let held_lock = management.projection_lock(&fix.workspace).lock_owned().await;
    let in_flight_patch = {
        let mgmt = management.clone();
        let ws = fix.workspace.clone();
        let wid = fix.work_id.clone();
        tokio::spawn(async move {
            mgmt.rpc_patch_catalog_metadata(
                None,
                PatchCatalogMetadataRequest {
                    workspace_id: ws,
                    item_id: wid,
                    summary: Some("In-Flight Drain Summary".into()),
                    ..Default::default()
                },
                false,
            )
            .await
        })
    };

    // Wait until the in-flight patch has acquired its `admit_work()` token.
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if management
                .admission
                .lock()
                .expect("management admission")
                .work
                .len()
                > 0
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("in-flight PatchCatalogMetadata must hold admit_work() token");

    // 2. `begin_drain` must observe active > 0, and `seal_drain` MUST fail while patch is in-flight!
    let drain = management.begin_drain(15_000).await.unwrap();
    assert!(
        drain.active > 0 && !drain.ready,
        "drain must see in-flight PatchCatalogMetadata as active: {drain:?}"
    );
    assert!(
        matches!(
            management.seal_drain(drain.token.clone()).await,
            Err(Error::Conflict)
        ),
        "seal_drain must wait while mutating PatchCatalogMetadata is in-flight"
    );

    // 3. New mutating PatchCatalogMetadata calls (BOTH work AND non-work extension patch)
    //    MUST be rejected with `Error::Conflict` after `begin_drain`!
    let rejected_work = management
        .rpc_patch_catalog_metadata(
            None,
            PatchCatalogMetadataRequest {
                workspace_id: fix.workspace.clone(),
                item_id: fix.work_id.clone(),
                title: Some("Blocked During Drain".into()),
                ..Default::default()
            },
            false,
        )
        .await
        .unwrap_err();
    assert!(
        matches!(rejected_work, Error::Conflict),
        "work PatchCatalogMetadata during drain must fail with Conflict, got {rejected_work:?}"
    );

    let rejected_non_work = management
        .rpc_patch_catalog_metadata(
            None,
            PatchCatalogMetadataRequest {
                workspace_id: fix.workspace.clone(),
                item_id: tag_id.clone(),
                ext_set_json: Some(br#"{"drain_blocked":true}"#.to_vec()),
                ..Default::default()
            },
            false,
        )
        .await
        .unwrap_err();
    assert!(
        matches!(rejected_non_work, Error::Conflict),
        "non-work ext PatchCatalogMetadata during drain must fail with Conflict, got {rejected_non_work:?}"
    );

    // Verify non-work item remained untouched.
    let tag_item = lib.catalog().get(tag_id.clone()).await.unwrap();
    assert!(
        tag_item
            .properties
            .get(trove_core::library::catalog::facts::EXT_PROPERTY)
            .is_none(),
        "rejected non-work ext patch during drain must make zero mutations"
    );

    // 4. Release the in-flight patch: it completes cleanly, and `seal_drain` then succeeds!
    drop(held_lock);
    let completed = in_flight_patch.await.unwrap().unwrap();
    assert!(completed.changed);

    // Confirm queued/active reaches 0 (the scenario fixture had an already-completed job, so
    // `drain_status` must report ready == true now that the in-flight work token dropped).
    let status = management.drain_status(drain.token.clone()).await.unwrap();
    assert_eq!(status.active, 0, "active work must return to 0 after patch finishes");
    assert!(status.ready, "drain must be ready after patch completes: {status:?}");
    let sealed = management.seal_drain(drain.token).await.unwrap();
    assert!(sealed.ready);

    let _ = management.close().await;
    drop((management, store, ingest));
    let _ = host.close().await;
    let _ = logging.close().await;
    let _ = Arc::try_unwrap(files).ok().unwrap().close().await;
    let _ = owner.close().await;
    let _ = Arc::try_unwrap(platform).ok().unwrap().close().await;
}

#[tokio::test]
async fn p1_6_publications_observe_stops_draining_immediately_after_fenced_error() {
    use std::sync::atomic::Ordering;

    let dir = tempfile::Builder::new()
        .prefix("p1-6-observe-fenced-")
        .tempdir_in("/tmp")
        .unwrap();
    let url = format!("sqlite:{}", dir.path().join("p1-6.db").display());
    let owner = Owner::open(&url).await.unwrap();
    let platform = Arc::new(weft_storage::Store::open(&url).await.unwrap());
    let mut store = ManagementStore::open(&platform).await.unwrap();
    store.attach_owner(&owner);
    let library = store.library("ws-p1-6").unwrap();
    library.catalog().initialize().await.unwrap();
    let jobs = JobStore::new(&platform);

    // Fence the ManagementStore so `Publications::drain` immediately returns `Error::Fenced`.
    store.set_writer_fence(weft_storage::WriterFence::ReadOnly);

    let req = SubmitJob {
        key: JobKey {
            namespace: "trove".into(),
            command_id: new_id(),
        },
        publication_scope: "p1-6-scope".into(),
        target_node: platform.identity().await.unwrap(),
        plugin_id: "trove.alpha".into(),
        artifact: "v1".into(),
        space: library.space(),
        parent_item_id: None,
        source: "root".into(),
        incremental: None,
        expected_root: None,
        name: "fenced-observe".into(),
        max_file_bytes: 1024 * 1024,
    };

    let progress = super::progress::ProgressState::new(&req.key, &req.target_node);
    let stream = progress.consumer();
    let (complete_tx, complete_rx) = oneshot::channel::<u32>();

    let mut publications = Publications::new(&store, &platform, None);
    let attempts = publications.drain_attempts_counter();

    tokio::time::pause();

    let req_for_progress = req.clone();
    let observe_task = tokio::spawn(async move {
        publications
            .observe(
                stream,
                async move { complete_rx.await.unwrap() },
                &library,
                &jobs,
                &req,
            )
            .await
    });

    // Helper to push a progress frame with a given `targets_done`.
    let push_targets = |done: u64| {
        let snap = weft_ingest::JobSnapshot {
            request: req_for_progress.clone(),
            request_digest: String::new(),
            state: weft_ingest::JobState::Running,
            paused_by_user: false,
            attempt: 1,
            worker_id: None,
            lease_until_ms: None,
            revision: done + 1,
            root_target: None,
            candidate_checkpoint: None,
            confirmed_skips: 0,
            skip_counts: Default::default(),
            targets: done,
            placements: 0,
            published_files: done,
            published_bytes: done * 10,
            failure: None,
        };
        progress.restore(
            &JobRecord::Full(Box::new(snap)),
            &weft_ingest::jobs::JobTransfer::default(),
        );
    };

    // First progress event triggers drain #1, which immediately hits `Error::Fenced`.
    push_targets(1);
    for _ in 0..32 {
        tokio::task::yield_now().await;
        if attempts.load(Ordering::SeqCst) == 1 {
            break;
        }
    }
    assert_eq!(
        attempts.load(Ordering::SeqCst),
        1,
        "initial progress update must trigger exactly 1 drain attempt"
    );

    // Subsequent progress updates AND >10s of timer ticks MUST trigger ZERO additional drains!
    push_targets(2);
    push_targets(3);
    push_targets(4);
    for _ in 0..6 {
        tokio::time::advance(Duration::from_secs(3)).await;
        for _ in 0..8 {
            tokio::task::yield_now().await;
        }
    }
    assert_eq!(
        attempts.load(Ordering::SeqCst),
        1,
        "observe() must issue ZERO further drain attempts after hitting Error::Fenced"
    );

    // Completing the underlying execution resolves `observe()` immediately.
    complete_tx.send(777).unwrap();
    let result = observe_task.await.unwrap();
    assert_eq!(result, 777);
    assert_eq!(attempts.load(Ordering::SeqCst), 1);

    drop((store,));
    let _ = owner.close().await;
    let _ = Arc::try_unwrap(platform).ok().unwrap().close().await;
}
