//! Test 2 (`rolling_dual_layer_fencing_and_fault_recovery_matrix`):
//! Covers Plan Acceptance Rows 3 and 6 against real PostgreSQL + real CAS:
//! 1. Dual-layer stale-writer rejection (PG Store / Owner / ManagementStore / JobStore + CAS FileStore).
//! 2. Unproven old-writer lock refusal (`host-promote` rejected while Host A holds `host.lock`).
//! 3. Pre-handoff candidate crash/failure (`SIGKILL` standby Host B leaves Host A healthy).
//! 4. Lost worker completion notification (`ReadyToPublish` with no host attached -> Host B
//!    discovers, seals & publishes exactly once; duplicate settlement is a strict idempotent no-op).
//! 5. Rate-limit / 429 / `Retry-After` / `ProviderHold` + open `ProviderWindow` +
//!    `dispatch_fenced` external paid op preservation across A -> B cutover.

use super::{
    IsolatedEnv, WAIT, WORKSPACE_ID,
    http_source::LocalHttpSource,
    is_pid_alive,
    provider::{
        PROVIDER_ARTIFACT_V1, PROVIDER_ID, RATE_LIMIT_SUB_TARGET, external_format,
        write_plugins_manifest_with_dispatch_log,
    },
    space, stream_file_hashes,
    test_continuous_upgrade::{
        build_read_transfer_spec, connect_transfer_with_retry, seed_running_job_for_transfer,
        wait_supervisor_idle,
    },
    uuid,
};
use serde_json::json;
use std::{
    collections::BTreeSet,
    fs,
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use trove_core::library::{
    Library,
    catalog::{
        ExternalId, SubscriptionConfig, SubscriptionDraft, SubscriptionFilters, SubscriptionKind,
        SubscriptionRoute,
    },
};
use trove_host::{
    nas_rollout::Command as RolloutCmd,
    rolling::{TransferPhase, WorkerSupervisorClient},
};
use trove_management::{
    ManagementStore,
    api::{self, record},
    rpc,
};
use weft_core::{
    client::Client,
    files::{FileError, FileStore, FileWriterFence},
    items::{ApplyItems, ItemContentKind, ItemMutation},
    service::Owner,
};
use weft_ingest::jobs::{HandoffClaimExpectation, JobError, JobKey, JobState, JobStore, SubmitJob};
use weft_storage::{
    Store, WriterFence,
    sea_orm::{
        ConnectionTrait, DbBackend, ExprTrait,
        sea_query::{Alias, Expr, PostgresQueryBuilder, Query},
    },
};

pub async fn run() {
    let http_source = LocalHttpSource::start().await;
    let lost_notify_path = "/file/lost-notify";
    let lost_notify_bytes: u64 = 1024 * 1024 + 19;
    let lost_gate = http_source.add_stream(
        lost_notify_path,
        0xDEAD_BEEF,
        lost_notify_bytes,
        lost_notify_bytes,
    );
    let unack_path = "/file/unack-preserve";
    let unack_bytes: u64 = 128 * 1024 + 7;
    let unack_gate = http_source.add_stream(unack_path, 0xBAD0_C0DE, unack_bytes, unack_bytes);

    let plugin_temp = tempfile::tempdir_in("/tmp").expect("plugin staging tempdir");
    let dispatch_log_path = plugin_temp.path().join("paid-dispatch.log");
    let (plugins_file, provider_wrapper) = write_plugins_manifest_with_dispatch_log(
        plugin_temp.path(),
        &http_source.base_url(),
        64 * 1024,
        "normal",
        Some(&dispatch_log_path),
    );
    let env = IsolatedEnv::create(Some(plugins_file), 64 * 1024 * 1024).await;
    let cas_root = env.data_root.join("cas");

    // =========================================================================
    // 1) Dual-layer stale-writer rejection (real PostgreSQL + real CAS)
    // =========================================================================
    let store_a = Arc::new(Store::open_existing(&env.database_url).await.unwrap());
    let owner_a = Owner::open_existing(&env.database_url).await.unwrap();
    let mgmt_store_a = ManagementStore::open_standby(store_a.clone(), 128)
        .await
        .unwrap();
    let job_store_a = JobStore::new(&store_a);
    let file_store_a = FileStore::open(&cas_root).unwrap();

    // Promote Host A to epoch 2 on BOTH PG and CAS.
    let epoch_a = store_a
        .promote_writer_epoch(Some(1), "fencing-host-a")
        .await
        .unwrap();
    assert_eq!(epoch_a, 2);
    owner_a
        .storage(move |s| {
            Box::pin(async move {
                s.set_writer_fence(WriterFence::Active {
                    epoch: 2,
                    holder_id: "fencing-host-a".into(),
                });
                Ok(())
            })
        })
        .await
        .unwrap();
    file_store_a
        .advance_writer_epoch(None, 2, "fencing-host-a")
        .unwrap();
    assert_eq!(
        file_store_a.read_writer_epoch().unwrap(),
        Some((2, "fencing-host-a".into()))
    );

    // Seed baseline PG job + item under valid epoch 2.
    let fenced_job_key = JobKey {
        namespace: "trove".into(),
        command_id: uuid(),
    };
    job_store_a
        .submit(SubmitJob {
            key: fenced_job_key.clone(),
            publication_scope: format!("fence-scope:{}", fenced_job_key.command_id),
            target_node: owner_a.identity().to_owned(),
            plugin_id: PROVIDER_ID.into(),
            artifact: "v1".into(),
            space: space(),
            parent_item_id: None,
            source: "fence-src".into(),
            incremental: None,
            expected_root: None,
            name: "fence-src".into(),
            max_file_bytes: 1024,
        })
        .await
        .unwrap();
    let stale_claim = job_store_a
        .claim(&fenced_job_key, owner_a.identity(), "fencing-host-a", 60_000)
        .await
        .unwrap();

    // Host B promotes PG + CAS to epoch 3, fencing Host A (still holding epoch 2).
    let store_b = Arc::new(Store::open_existing(&env.database_url).await.unwrap());
    let epoch_b = store_b
        .promote_writer_epoch(Some(2), "fencing-host-b")
        .await
        .unwrap();
    assert_eq!(epoch_b, 3);
    let file_store_b = FileStore::open(&cas_root).unwrap();
    file_store_b
        .advance_writer_epoch(Some(2), 3, "fencing-host-b")
        .unwrap();
    assert_eq!(
        file_store_b.read_writer_epoch().unwrap(),
        Some((3, "fencing-host-b".into()))
    );

    // Snapshot PG + CAS state before attempting stale epoch-2 writes.
    let items_before = store_b.item_state(&space()).await.unwrap().head;
    let mgmt_records_before = count_table_rows(store_b.connection(), "trove_management_record").await;
    let cas_files_before = collect_relative_files(&cas_root);

    // (a) Stale Owner item_apply MUST be rejected as fenced.
    let stale_apply_err = owner_a
        .item_apply(ApplyItems {
            space: space(),
            command_id: uuid(),
            expected_version: None,
            mutations: vec![ItemMutation::Create {
                temp_id: "stale-item".into(),
                kind: ItemContentKind::Metadata,
                types: vec![weft_core::items::DIRECTORY_TYPE.into()],
                title: "MUST NOT WRITE".into(),
                properties: Default::default(),
                file: None,
            }],
        })
        .await
        .unwrap_err();
    assert_eq!(
        stale_apply_err.code,
        weft_core::ErrorCode::FailedPrecondition,
        "stale Owner::item_apply must be fenced: {stale_apply_err}"
    );

    // (b) Stale ManagementStore::mutate MUST fail with Error::Fenced.
    let stale_mgmt_err = mgmt_store_a
        .mutate(api::Mutation {
            command_id: uuid(),
            expected_revision: 0,
            record: Some(api::Record {
                value: Some(record::Value::Source(Box::new(api::Source {
                    id: uuid(),
                    workspace_id: WORKSPACE_ID.into(),
                    provider: PROVIDER_ID.into(),
                    remote_id: "stale-source".into(),
                    execution_node_id: owner_a.identity().to_owned(),
                    label: "stale".into(),
                    entry_name: "stale".into(),
                    ..Default::default()
                }))),
                ..Default::default()
            })
            .into(),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert!(
        matches!(stale_mgmt_err, trove_management::Error::Fenced),
        "stale ManagementStore::mutate must fail with Error::Fenced, got {stale_mgmt_err:?}"
    );

    // (c) Stale JobStore heartbeat & fail MUST fail with JobError::Fenced.
    assert!(matches!(
        job_store_a.heartbeat(&stale_claim, 60_000).await,
        Err(JobError::Fenced)
    ));

    // (d) Stale CAS FileStore import_file and create_owned_file MUST fail with FileError::Fenced.
    let stale_blob = env.root.join("stale-cas-write.bin");
    fs::write(&stale_blob, b"must never enter CAS").unwrap();
    assert!(matches!(
        file_store_a.import_file(&stale_blob),
        Err(FileError::Fenced)
    ));
    let stale_owned = env.root.join("stale-cas-owned.bin");
    assert!(matches!(
        file_store_a.create_owned_file(&stale_owned, 32),
        Err(FileError::Fenced)
    ));
    assert_eq!(
        file_store_a.writer_fence(),
        FileWriterFence::Active {
            epoch: 2,
            holder_id: "fencing-host-a".into()
        }
    );

    // Verify ZERO mutation in BOTH PG and CAS!
    assert_eq!(store_b.item_state(&space()).await.unwrap().head, items_before);
    assert_eq!(
        count_table_rows(store_b.connection(), "trove_management_record").await,
        mgmt_records_before
    );
    assert_eq!(
        JobStore::new(&store_b)
            .query(&fenced_job_key)
            .await
            .unwrap()
            .state(),
        JobState::Running
    );
    assert_eq!(collect_relative_files(&cas_root), cas_files_before);

    owner_a.close().await.unwrap();
    drop(mgmt_store_a);
    drop(job_store_a);
    store_a.close_pools().await.unwrap();

    // =========================================================================
    // 2) Unproven old-writer lock refusal & 3) Pre-handoff candidate crash
    // =========================================================================
    let current_exe = std::env::current_exe().unwrap();
    let supervisor = env.spawn_worker_supervisor().await;
    let sup_sock = env.worker_supervisor_socket();

    let (host_a, _) = env
        .spawn_test_rolling_host(
            &current_exe,
            "blue",
            false,
            "sha256:matrix-build-a",
            Some(&sup_sock),
        )
        .await;
    let st_a = env.host_status("blue").await;
    assert_eq!(st_a.role, "active");
    assert!(st_a.holds_root_lock);
    let epoch_live_a = st_a.writer_epoch;
    assert_eq!(epoch_live_a, 4);

    let (host_b_crash, _) = env
        .spawn_test_rolling_host(
            &current_exe,
            "green",
            true,
            "sha256:matrix-build-b",
            Some(&sup_sock),
        )
        .await;
    let st_b_standby = env.host_status("green").await;
    assert_eq!(st_b_standby.role, "standby");
    assert!(st_b_standby.standby_ready);
    assert!(!st_b_standby.holds_root_lock);

    // Attempt host-promote on Standby Host B WHILE Host A still holds `<data_root>/host.lock`!
    let refused = match env
        .host_rpc(
            "green",
            RolloutCmd::HostPromote {
                expected_prev_epoch: epoch_live_a,
                previous_holder_id: st_a.instance_id.clone(),
            },
        )
        .await
    {
        Err(err) => err,
        Ok(_) => panic!("promote MUST be refused while Host A holds host.lock"),
    };
    assert_eq!(
        refused.code,
        weft_core::ErrorCode::FailedPrecondition,
        "lock-held promote refusal must be FailedPrecondition: {refused}"
    );
    // PG writer_epoch MUST stay completely unchanged!
    assert_eq!(store_b.writer_epoch().await.unwrap().0 as u64, epoch_live_a);
    let st_b_after_refusal = env.host_status("green").await;
    assert_eq!(st_b_after_refusal.role, "standby");
    assert!(!st_b_after_refusal.holds_root_lock);

    // Pre-handoff candidate crash: SIGKILL Standby Host B before handoff!
    let crashed_pid = host_b_crash.pid();
    host_b_crash.kill_hard().await;
    assert!(!is_pid_alive(crashed_pid));

    // Host A MUST keep serving both reads and live writes cleanly at epoch_live_a!
    let plat_a = Client::unix(env.slot_platform_socket("blue").to_str().unwrap()).unwrap();
    let lib_a = Library::new(plat_a.clone(), WORKSPACE_ID);
    super::ensure_catalog_initialized(&lib_a).await;
    let node_id = store_b.identity().await.unwrap();
    let alive_write = plat_a
        .item_apply(ApplyItems {
            space: space(),
            command_id: uuid(),
            expected_version: None,
            mutations: vec![ItemMutation::Create {
                temp_id: "after-standby-crash".into(),
                kind: ItemContentKind::Metadata,
                types: vec![weft_core::items::DIRECTORY_TYPE.into()],
                title: "Host A Healthy After Candidate Crash".into(),
                properties: Default::default(),
                file: None,
            }],
        })
        .await
        .expect("Host A must continue serving writes after standby crash");
    assert!(alive_write.created_items.contains_key("after-standby-crash"));

    // =========================================================================
    // 5a) Record 429 / Retry-After ProviderHold + open ProviderWindow + dispatch_fenced on Host A
    // =========================================================================
    let mgmt_a = rpc::connect(&env.slots_dir.join("blue/management.sock"))
        .await
        .unwrap();
    let acct_rl = uuid();
    mgmt_a
        .mutate(api::Mutation {
            command_id: uuid(),
            expected_revision: 0,
            record: Some(api::Record {
                value: Some(record::Value::Account(Box::new(api::Account {
                    id: acct_rl.clone(),
                    provider: PROVIDER_ID.into(),
                    remote_id: "acct-rate-limit".into(),
                    label: "Rate-Limited Account".into(),
                    enabled: true,
                    ..Default::default()
                }))),
                ..Default::default()
            })
            .into(),
            ..Default::default()
        })
        .await
        .unwrap();
    mgmt_a
        .put_credential(api::CredentialWrite {
            account_id: acct_rl.clone(),
            expected_revision: 0,
            context_json: serde_json::to_vec(&json!({
                "version": 1,
                "credentials": { "kind": "session", "cookie": "sid=rl" }
            }))
            .unwrap(),
            command_id: uuid(),
            ..Default::default()
        })
        .await
        .unwrap();

    let rl_draft = SubscriptionDraft {
        kind: SubscriptionKind::PublicIdentity,
        title: "Rate Limited Sub".into(),
        external_id: ExternalId {
            namespace: format!("{PROVIDER_ID}:creator"),
            value: RATE_LIMIT_SUB_TARGET.into(),
        },
        source_provider: PROVIDER_ID.into(),
        config: SubscriptionConfig {
            enabled: true,
            interval_secs: 86_400,
            filters: SubscriptionFilters::default(),
            route_policy: SubscriptionRoute::Direct,
            execution_node_id: node_id.clone(),
            parent_item_id: None,
            account_ref: Some(acct_rl.clone()),
            initial_window: None,
        },
    };
    let rl_sub = mgmt_a
        .ensure_subscription(api::EnsureSubscriptionRequest {
            command_id: uuid(),
            workspace_id: WORKSPACE_ID.into(),
            draft_json: serde_json::to_vec(&rl_draft).unwrap(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    let rl_sub_id = rl_sub.key.item_id.clone();

    // Trigger a real 429 / Retry-After=180s failure on Host A via our SDK provider!
    let _ = mgmt_a
        .run_subscription_now(api::RunSubscriptionNowRequest {
            command_id: uuid(),
            key: Some(api::SubscriptionKey {
                workspace_id: WORKSPACE_ID.into(),
                item_id: rl_sub_id.clone(),
                ..Default::default()
            })
            .into(),
            expected_revision: rl_sub.revision,
            ..Default::default()
        })
        .await
        .unwrap();

    // Wait deterministically until the real 429 run settles and persists `provider-hold` in PG!
    let hold_before_ms = tokio::time::timeout(WAIT, async {
        loop {
            if let Some(until) =
                read_provider_hold_until(store_b.connection(), WORKSPACE_ID, PROVIDER_ID, &acct_rl)
                    .await
            {
                return until;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("timed out waiting for real 429 ProviderHold persistence in PG");
    let now_ms = current_epoch_ms();
    assert!(
        hold_before_ms >= now_ms + 120_000,
        "expected ~180s Retry-After hold, got {}ms ahead",
        hold_before_ms - now_ms
    );

    // Also insert an open `provider-window` (until_ms: null, simulating open window at handoff)
    // and execute a REAL end-to-end paid external operation through Host A's Management RPCs
    // (`select -> quote -> confirm -> dispatch`), capturing it right in `dispatch_fenced`!
    let acct_win = uuid();
    let win_remote_key = provider_hold_remote_key(WORKSPACE_ID, PROVIDER_ID, &acct_win);
    let win_instance_hash = blake3::hash(b"host-a-window-instance").to_hex().to_string();
    insert_open_provider_window(
        store_b.connection(),
        WORKSPACE_ID,
        PROVIDER_ID,
        &win_remote_key,
        &win_instance_hash,
    )
    .await;

    let (ext_op_id, ext_dispatch_id, ext_dispatch_task) =
        start_real_dispatch_fenced_paid_op(&mgmt_a, &node_id, &dispatch_log_path).await;
    let (pre_phase, pre_unc) =
        read_external_dispatch_phase(store_b.connection(), &ext_dispatch_id)
            .await
            .expect("real dispatch_fenced row must exist in PG");
    assert_eq!(pre_phase, "dispatch_fenced");
    assert_eq!(pre_unc, None);

    // =========================================================================
    // 4) Lost worker completion notification, P0 #1 failed-publish preservation,
    //    P1 #10/#11 wrong-holder rejection + PromoteGuard lock release, and idempotency
    // =========================================================================
    let cmd_lost = uuid();
    let (lost_worker_id, lost_claim_token) = seed_running_job_for_transfer(
        &store_b,
        &node_id,
        &st_a.instance_id,
        epoch_live_a as i64,
        &cmd_lost,
        "creator/lost-notify",
        lost_notify_bytes,
    )
    .await;
    let cmd_unack = uuid();
    let (_unack_worker_id, _unack_real_token) = seed_running_job_for_transfer(
        &store_b,
        &node_id,
        &st_a.instance_id,
        epoch_live_a as i64,
        &cmd_unack,
        "creator/unack-preserve",
        unack_bytes,
    )
    .await;

    // Demote Host A (`host-demote`) so it immediately fences ReadOnly and releases `host.lock`
    // while the real paid external op remains in-flight in `dispatch_fenced` AND NO active host
    // is attached when the detached transfers complete!
    drop(mgmt_a);
    plat_a.close().await;
    let demoted_a = env
        .rollout_cli(
            Some(&env.slot_platform_socket("blue")),
            &["host-demote"],
            true,
        )
        .await;
    assert_eq!(demoted_a["role"], "demoted");
    assert_eq!(demoted_a["holds_root_lock"], false);

    // Spawn two detached TransferWorkers via WorkerSupervisor and let BOTH run ALL THE WAY to
    // `ReadyToPublish` while ZERO hosts are running/attached:
    //  (a) `lost_spec`: valid claim expectation -> Host B MUST durably publish & ack once.
    //  (b) `unack_spec`: mismatched claim_token -> Host B MUST NOT ack & MUST preserve staged bytes (P0 #1)!
    let mut sup_client = WorkerSupervisorClient::connect(&sup_sock).await.unwrap();
    let lost_transfer_id = format!("xfer-lost-{}", &uuid()[..8]);
    let lost_spec = build_read_transfer_spec(
        &lost_transfer_id,
        &cmd_lost,
        &lost_worker_id,
        Some(lost_claim_token.clone()),
        &env.data_root,
        &cas_root,
        &provider_wrapper,
        &http_source.base_url(),
        lost_notify_path,
        "lost-notify",
        lost_notify_bytes,
        epoch_live_a,
        None,
        None,
        "file",
    );
    let spawned_lost = sup_client.spawn_transfer(lost_spec).await.unwrap();
    lost_gate.wait_completed().await;

    let unack_transfer_id = format!("xfer-unack-{}", &uuid()[..8]);
    let unack_spec = build_read_transfer_spec(
        &unack_transfer_id,
        &cmd_unack,
        &st_a.instance_id,
        Some("wrong-claim-token-must-fail-adopt".into()),
        &env.data_root,
        &cas_root,
        &provider_wrapper,
        &http_source.base_url(),
        unack_path,
        "unack-preserve",
        unack_bytes,
        epoch_live_a,
        None,
        None,
        "file",
    );
    let spawned_unack = sup_client.spawn_transfer(unack_spec).await.unwrap();
    unack_gate.wait_completed().await;

    let mut lost_client = connect_transfer_with_retry(&spawned_lost.socket_path).await;
    let ready_state = tokio::time::timeout(WAIT, async {
        loop {
            let st = lost_client.status().await.unwrap();
            if st.state == TransferPhase::ReadyToPublish {
                return st;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("TransferWorker must buffer ReadyToPublish with no host attached");
    assert_eq!(ready_state.staged_bytes, lost_notify_bytes);
    let lost_sha256 = ready_state.sha256.clone().expect("ready sha256");
    let lost_blake3 = ready_state.blake3.clone().expect("ready blake3");
    drop(lost_client);

    let mut unack_client = connect_transfer_with_retry(&spawned_unack.socket_path).await;
    let unack_ready = tokio::time::timeout(WAIT, async {
        loop {
            let st = unack_client.status().await.unwrap();
            if st.state == TransferPhase::ReadyToPublish {
                return st;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("unack TransferWorker must buffer ReadyToPublish");
    assert_eq!(unack_ready.staged_bytes, unack_bytes);
    let unack_stage_path = unack_ready.stage_path.clone();
    let unack_sha256 = unack_ready.sha256.clone().expect("unack sha256");
    drop(unack_client);

    // Boot fresh Standby Host B (`green`)!
    let (host_b, _) = env
        .spawn_test_rolling_host(
            &current_exe,
            "green",
            true,
            "sha256:matrix-build-b-recovery",
            Some(&sup_sock),
        )
        .await;

    // P1 #10 & P1 #11: Calling host-promote with WRONG previous_holder_id MUST be atomically
    // rejected in PG, leave PG epoch unchanged, AND PromoteGuard MUST release host.lock so the
    // valid host-promote immediately after succeeds!
    let wrong_holder_err = match env
        .host_rpc(
            "green",
            RolloutCmd::HostPromote {
                expected_prev_epoch: epoch_live_a,
                previous_holder_id: "wrong-predecessor-holder-id".into(),
            },
        )
        .await
    {
        Err(err) => err,
        Ok(_) => panic!("promote MUST reject mismatched previous_holder_id in PG"),
    };
    assert_eq!(
        wrong_holder_err.code,
        weft_core::ErrorCode::FailedPrecondition,
        "wrong previous_holder_id must fail with FailedPrecondition: {wrong_holder_err}"
    );
    assert_eq!(store_b.writer_epoch().await.unwrap().0 as u64, epoch_live_a);
    let st_b_after_wrong = env.host_status("green").await;
    assert_eq!(st_b_after_wrong.role, "standby");
    assert!(
        !st_b_after_wrong.holds_root_lock,
        "PromoteGuard must release host.lock on failed promote"
    );

    // Now perform the valid promote (`epoch_live_a + 1`)!
    // Host B MUST discover BOTH buffered `ReadyToPublish` transfers:
    //  - seal, durably publish (`published_files == 1`), complete & ack `lost_notify` ONCE;
    //  - refuse to ack `unack_preserve` (wrong claim_token) and leave its staged bytes intact;
    //  - recover `provider-window`, transition `dispatch_fenced -> unknown`, preserve `ProviderHold`!
    let epoch_live_a_str = epoch_live_a.to_string();
    let promoted_b = env
        .rollout_cli(
            Some(&env.slot_platform_socket("green")),
            &[
                "host-promote",
                "--expected-prev-epoch",
                &epoch_live_a_str,
                "--previous-holder-id",
                &st_a.instance_id,
            ],
            true,
        )
        .await;
    let epoch_live_b = epoch_live_a + 1;
    assert_eq!(promoted_b["role"], "active");
    assert_eq!(promoted_b["writer_epoch"], epoch_live_b);
    assert!(
        promoted_b["adopted_transfers"].as_u64().unwrap_or(0) >= 2,
        "Host B must adopt both buffered ReadyToPublish transfers: {promoted_b}"
    );

    // Wait for Host B to seal, durably publish, complete, and acknowledge `lost_notify`!
    tokio::time::timeout(WAIT, async {
        while spawned_lost.socket_path.exists() {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("Host B must settle and acknowledge valid lost-notify worker");

    // P0 #1 verification: after giving settlement retry loops time to run, `unack_preserve`
    // MUST STILL be alive in ReadyToPublish with its staged file & bytes 100% intact on disk,
    // and its PG job MUST NOT be Completed!
    tokio::time::sleep(Duration::from_millis(1_200)).await;
    let mut unack_check = connect_transfer_with_retry(&spawned_unack.socket_path).await;
    let unack_after = unack_check.status().await.expect("unack worker still alive");
    assert_eq!(
        unack_after.state,
        TransferPhase::ReadyToPublish,
        "P0 #1: failed-settlement worker MUST NOT be acknowledged or cancelled"
    );
    assert!(
        unack_stage_path.is_file(),
        "P0 #1: failed-settlement staged file MUST be preserved on disk"
    );
    let (preserved_len, preserved_sha, _) = stream_file_hashes(&unack_stage_path);
    assert_eq!(preserved_len, unack_bytes);
    assert_eq!(preserved_sha, unack_sha256);
    let unack_job = JobStore::new(&store_b)
        .query(&JobKey {
            namespace: "trove".into(),
            command_id: cmd_unack,
        })
        .await
        .unwrap();
    assert_eq!(
        unack_job.state(),
        JobState::Running,
        "P0 #1: failed-settlement job must remain Running"
    );
    // Cleanly cancel the negative-test worker so supervisor returns to idle.
    unack_check
        .cancel(epoch_live_b)
        .await
        .expect("cancel negative-test unack worker");
    drop(unack_check);
    wait_supervisor_idle(&mut sup_client).await;

    let lost_cas_path = cas_root
        .join("objects")
        .join(&lost_blake3[..2])
        .join(&lost_blake3[2..4])
        .join(&lost_blake3);
    assert!(lost_cas_path.is_file(), "Host B must seal lost-notify into CAS");
    let (sealed_len, sealed_sha, sealed_b3) = stream_file_hashes(&lost_cas_path);
    assert_eq!(sealed_len, lost_notify_bytes);
    assert_eq!(sealed_sha, lost_sha256);
    assert_eq!(sealed_b3, lost_blake3);

    let lost_job_key = JobKey {
        namespace: "trove".into(),
        command_id: cmd_lost,
    };
    let lost_job_after = JobStore::new(&store_b)
        .query(&lost_job_key)
        .await
        .unwrap()
        .into_full()
        .unwrap();
    assert_eq!(lost_job_after.state, JobState::Completed);
    assert_eq!(
        lost_job_after.published_files, 1,
        "P0 #1: adopted lost-notify job must durably publish its target in PG"
    );
    let rev_after_first = lost_job_after.revision;

    // Duplicate settlement idempotency: worker socket is gone & re-attempting adopt_lease_for_handoff
    // on the completed job is rejected cleanly, leaving PG job revision & CAS object unchanged!
    assert!(!spawned_lost.socket_path.exists());
    store_b.set_writer_fence(WriterFence::Active {
        epoch: epoch_live_b as i64,
        holder_id: promoted_b["instance_id"].as_str().unwrap().to_owned(),
    });
    assert!(
        JobStore::new(&store_b)
            .adopt_lease_for_handoff(
                &lost_job_key,
                &HandoffClaimExpectation {
                    attempt: 1,
                    worker_id: lost_worker_id,
                    claim_token: Some(lost_claim_token),
                },
                "duplicate-settle",
                30_000,
            )
            .await
            .is_err()
    );
    let lost_job_dup = JobStore::new(&store_b)
        .query(&lost_job_key)
        .await
        .unwrap()
        .into_full()
        .unwrap();
    assert_eq!(lost_job_dup.state, JobState::Completed);
    assert_eq!(lost_job_dup.revision, rev_after_first);

    // =========================================================================
    // 5b) Verify ProviderHold, ProviderWindow, and dispatch_fenced on Host B!
    // =========================================================================
    // (1) ProviderHold deadline is NOT shortened!
    let hold_after_ms =
        read_provider_hold_until(store_b.connection(), WORKSPACE_ID, PROVIDER_ID, &acct_rl)
            .await
            .expect("ProviderHold must persist on Host B");
    assert!(
        hold_after_ms >= hold_before_ms,
        "ProviderHold deadline was shortened across cutover: before={hold_before_ms} after={hold_after_ms}"
    );
    // Attempting to trigger the rate-limited subscription on Host B MUST be deferred (not dispatched)!
    let mgmt_b = rpc::connect(&env.slots_dir.join("green/management.sock"))
        .await
        .unwrap();
    let deferred = mgmt_b
        .run_subscription_now(api::RunSubscriptionNowRequest {
            command_id: uuid(),
            key: Some(api::SubscriptionKey {
                workspace_id: WORKSPACE_ID.into(),
                item_id: rl_sub_id,
                ..Default::default()
            })
            .into(),
            expected_revision: rl_sub.revision,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert_eq!(
        deferred.status, "deferred",
        "Host B must defer rate-limited subscription under preserved ProviderHold: {deferred:?}"
    );

    // (2) Open ProviderWindow was recovered with a future cooldown deadline (`until_ms > now`)!
    let recovered_win_until =
        read_provider_window_until(store_b.connection(), WORKSPACE_ID, PROVIDER_ID, &win_remote_key)
            .await
            .expect("ProviderWindow must exist with preserved cooldown deadline on Host B");
    assert!(
        recovered_win_until > now_ms,
        "recovered ProviderWindow cooldown must be in the future: {recovered_win_until} vs {now_ms}"
    );

    // (3) `dispatch_fenced` paid external op transitioned to `unknown` (NEVER blindly replayed)!
    let (phase, uncertainty) =
        read_external_dispatch_phase(store_b.connection(), &ext_dispatch_id)
            .await
            .expect("external dispatch row must exist");
    assert_eq!(
        phase, "unknown",
        "dispatch_fenced paid op must transition to 'unknown' on Host B activation"
    );
    assert_eq!(
        uncertainty.as_deref(),
        Some("recovered_fence"),
        "recovered unknown external dispatch must record recovered_fence"
    );
    let ext_receipt = mgmt_b
        .get_operation(api::ExternalId {
            operation_id: ext_op_id.to_string(),
            ..Default::default()
        })
        .await
        .expect("query recovered external op on Host B")
        .into_owned();
    assert_eq!(
        ext_receipt.state,
        api::ExternalState::EXTERNAL_STATE_UNKNOWN,
        "Host B must report ExternalState::Unknown for recovered paid op: {ext_receipt:?}"
    );
    assert!(ext_receipt.locally_drained);
    let dispatch_lines: Vec<String> = fs::read_to_string(&dispatch_log_path)
        .unwrap_or_default()
        .lines()
        .map(str::to_owned)
        .collect();
    assert_eq!(
        dispatch_lines,
        vec![ext_dispatch_id.clone()],
        "paid external op must NEVER be blindly replayed on Host B: {dispatch_lines:?}"
    );

    ext_dispatch_task.abort();
    // Host A was intentionally force-demoted with a hung `dispatch_fenced` paid external op;
    // Management::close_external() intentionally retains that unconfirmed cancellation fault.
    host_a.stop_graceful_allow_fault(WAIT).await;
    drop(mgmt_b);
    host_b.stop_graceful(WAIT).await;

    // =========================================================================
    // 6) P1 #7 Crash/reboot self-promotion via committed-slot.json + P1 #15 drain CLI
    // =========================================================================
    fs::write(
        env.slots_dir.join("committed-slot.json"),
        serde_json::to_vec_pretty(&json!({
            "active_slot": "green",
            "active_ingress": "blue"
        }))
        .unwrap(),
    )
    .expect("write committed-slot.json for reboot recovery");
    // Boot green with `standby = true` (`--standby`) while host.lock is free:
    // because committed-slot.json names `green`, it MUST auto-promote to Active at epoch_live_b + 1!
    let (host_b_reboot, _) = env
        .spawn_test_rolling_host(
            &current_exe,
            "green",
            true,
            "sha256:matrix-build-b-reboot",
            Some(&sup_sock),
        )
        .await;
    let st_b_reboot = env.host_status("green").await;
    assert_eq!(
        st_b_reboot.role, "active",
        "P1 #7: standby host matching committed-slot.json with free host.lock must auto-promote"
    );
    assert!(st_b_reboot.holds_root_lock);
    assert_eq!(st_b_reboot.writer_epoch, epoch_live_b + 1);
    assert_eq!(st_b_reboot.db_writer_epoch, epoch_live_b + 1);
    host_b_reboot.stop_graceful(WAIT).await;

    // P1 #15: Verify `rollout worker-supervisor-drain` CLI subcommand contract.
    let drain_out = env
        .rollout_cli(None, &["worker-supervisor-drain"], true)
        .await;
    assert_eq!(drain_out["draining"], true);
    assert_eq!(drain_out["active_transfers"], 0);

    supervisor.stop_graceful(WAIT).await;
    store_b.close_pools().await.unwrap();
    http_source.stop().await;

    println!(
        "FENCING_MATRIX_VERIFIED={}",
        json!({
            "dual_layer_fenced": true,
            "lock_refusal_enforced": true,
            "standby_crash_isolated": true,
            "lost_notification_adopted_once": true,
            "provider_hold_preserved_until_ms": hold_after_ms,
            "provider_window_cooldown_until_ms": recovered_win_until,
            "external_dispatch_recovered_phase": phase,
        })
    );
}

fn current_epoch_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
}

fn provider_hold_remote_key(workspace: &str, provider: &str, account: &str) -> String {
    let key = serde_json::to_vec(&("provider-hold.v1", workspace, provider, account)).unwrap();
    blake3::hash(&key).to_hex().to_string()
}

fn collect_relative_files(root: &Path) -> BTreeSet<PathBuf> {
    let mut out = BTreeSet::new();
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        let Ok(entries) = fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let p = entry.path();
            if p.is_dir() {
                stack.push(p);
            } else if let Ok(rel) = p.strip_prefix(root) {
                out.insert(rel.to_path_buf());
            }
        }
    }
    out
}

async fn count_table_rows(db: &impl ConnectionTrait, table: &str) -> i64 {
    let stmt = Query::select()
        .expr_as(
            Expr::col(weft_storage::sea_orm::sea_query::Asterisk).count(),
            Alias::new("cnt"),
        )
        .from(Alias::new(table))
        .to_owned();
    let (sql, values) = stmt.build(PostgresQueryBuilder);
    let row = db
        .query_one_raw(weft_storage::sea_orm::Statement::from_sql_and_values(
            DbBackend::Postgres,
            sql,
            values,
        ))
        .await
        .unwrap()
        .unwrap();
    row.try_get::<i64>("", "cnt").unwrap()
}

async fn read_provider_hold_until(
    db: &impl ConnectionTrait,
    workspace: &str,
    provider: &str,
    account: &str,
) -> Option<i64> {
    let remote_key = provider_hold_remote_key(workspace, provider, account);
    let stmt = Query::select()
        .column(Alias::new("payload"))
        .from(Alias::new("trove_management_record"))
        .and_where(Expr::col(Alias::new("kind")).eq("provider-hold"))
        .and_where(Expr::col(Alias::new("workspace")).eq(workspace))
        .and_where(Expr::col(Alias::new("provider")).eq(provider))
        .and_where(Expr::col(Alias::new("remote_key")).eq(remote_key))
        .to_owned();
    let (sql, values) = stmt.build(PostgresQueryBuilder);
    let row = db
        .query_one_raw(weft_storage::sea_orm::Statement::from_sql_and_values(
            DbBackend::Postgres,
            sql,
            values,
        ))
        .await
        .unwrap()?;
    let payload: Vec<u8> = row.try_get("", "payload").unwrap();
    let parsed: serde_json::Value = serde_json::from_slice(&payload).unwrap();
    parsed.get("until_ms").and_then(|v| v.as_i64())
}

async fn read_provider_window_until(
    db: &impl ConnectionTrait,
    workspace: &str,
    provider: &str,
    remote_key: &str,
) -> Option<i64> {
    let stmt = Query::select()
        .column(Alias::new("payload"))
        .from(Alias::new("trove_management_record"))
        .and_where(Expr::col(Alias::new("kind")).eq("provider-window"))
        .and_where(Expr::col(Alias::new("workspace")).eq(workspace))
        .and_where(Expr::col(Alias::new("provider")).eq(provider))
        .and_where(Expr::col(Alias::new("remote_key")).eq(remote_key))
        .to_owned();
    let (sql, values) = stmt.build(PostgresQueryBuilder);
    let row = db
        .query_one_raw(weft_storage::sea_orm::Statement::from_sql_and_values(
            DbBackend::Postgres,
            sql,
            values,
        ))
        .await
        .unwrap()?;
    let payload: Vec<u8> = row.try_get("", "payload").unwrap();
    let parsed: serde_json::Value = serde_json::from_slice(&payload).unwrap();
    parsed.get("until_ms").and_then(|v| v.as_i64())
}

async fn insert_open_provider_window(
    db: &impl ConnectionTrait,
    workspace: &str,
    provider: &str,
    remote_key: &str,
    instance_hash: &str,
) {
    let id = format!(
        "ext:provider-window:{}",
        blake3::hash(
            &serde_json::to_vec(&("provider-window", workspace, provider, remote_key)).unwrap()
        )
        .to_hex()
    );
    let payload = serde_json::to_vec(&json!({
        "version": 1,
        "instance": instance_hash,
        "until_ms": null
    }))
    .unwrap();
    let stmt = Query::insert()
        .into_table(Alias::new("trove_management_record"))
        .columns([
            Alias::new("id"),
            Alias::new("kind"),
            Alias::new("workspace"),
            Alias::new("provider"),
            Alias::new("remote_key"),
            Alias::new("revision"),
            Alias::new("payload"),
        ])
        .values_panic([
            id.into(),
            "provider-window".into(),
            workspace.into(),
            provider.into(),
            remote_key.into(),
            1i64.into(),
            payload.into(),
        ])
        .to_owned();
    let (sql, values) = stmt.build(PostgresQueryBuilder);
    db.execute_raw(weft_storage::sea_orm::Statement::from_sql_and_values(
        DbBackend::Postgres,
        sql,
        values,
    ))
    .await
    .expect("insert open provider-window");
}

async fn start_real_dispatch_fenced_paid_op(
    mgmt: &rpc::UnixClient,
    node_id: &str,
    dispatch_log_path: &Path,
) -> (uuid::Uuid, String, tokio::task::JoinHandle<()>) {
    use trove_integration_protocol as p;

    let source_id = uuid::Uuid::now_v7();
    let account_id = uuid::Uuid::now_v7();
    let src_rec = mgmt
        .mutate(api::Mutation {
            command_id: uuid(),
            expected_revision: 0,
            record: Some(api::Record {
                value: Some(record::Value::Source(Box::new(api::Source {
                    id: source_id.to_string(),
                    workspace_id: WORKSPACE_ID.into(),
                    provider: PROVIDER_ID.into(),
                    remote_id: "paid-item:1".into(),
                    entry_name: "paid-item".into(),
                    label: "Paid Op Source".into(),
                    execution_node_id: node_id.to_owned(),
                    enabled: true,
                    ..Default::default()
                }))),
                ..Default::default()
            })
            .into(),
            ..Default::default()
        })
        .await
        .expect("create external op source")
        .into_owned();
    let acct_rec = mgmt
        .mutate(api::Mutation {
            command_id: uuid(),
            expected_revision: 0,
            record: Some(api::Record {
                value: Some(record::Value::Account(Box::new(api::Account {
                    id: account_id.to_string(),
                    provider: PROVIDER_ID.into(),
                    remote_id: "paid-remote-acct".into(),
                    label: "Paid Op Account".into(),
                    enabled: true,
                    ..Default::default()
                }))),
                ..Default::default()
            })
            .into(),
            ..Default::default()
        })
        .await
        .expect("create external op account")
        .into_owned();
    let cred_rec = mgmt
        .put_credential(api::CredentialWrite {
            account_id: account_id.to_string(),
            expected_revision: 0,
            context_json: br#"{"version":1,"credentials":{"kind":"session","cookie":"sid=paid"}}"#
                .to_vec(),
            command_id: uuid(),
            ..Default::default()
        })
        .await
        .expect("store external op credential")
        .into_owned();

    let fmt = external_format();
    let provider = p::ProviderIdentity {
        provider_id: PROVIDER_ID.into(),
        artifact: PROVIDER_ARTIFACT_V1.into(),
    };
    let source_ref = p::RecordRef {
        id: source_id,
        revision: src_rec.record.revision,
    };
    let account_ref = p::RecordRef {
        id: account_id,
        revision: acct_rec.record.revision,
    };
    let origin = p::MaterialOrigin {
        provider: provider.clone(),
        source: source_ref.clone(),
        account: account_ref.clone(),
        selection_id: uuid::Uuid::now_v7(),
    };
    let sel_bytes = b"paid-selection-v1".to_vec();
    let selection = p::SelectedMaterial {
        material: p::Material::new(
            fmt.clone(),
            p::material_origin_scope(&origin).unwrap(),
            sel_bytes.clone(),
        )
        .unwrap(),
        origin,
        selected: p::TypedRef {
            format: fmt.clone(),
            key: "paid-item:1".into(),
        },
    };
    let binding = p::FrozenBinding {
        workspace_id: WORKSPACE_ID.into(),
        node_id: node_id.to_owned(),
        provider,
        source: source_ref,
        account: account_ref,
        remote_account: Some(p::RemoteAccount {
            reference: p::TypedRef {
                format: fmt.clone(),
                key: "paid-remote-acct".into(),
            },
            revision: acct_rec.record.revision,
        }),
        credential_revision: cred_rec.revision,
        subscription: None,
        association: None,
        selection_digest: p::digest_bytes(&sel_bytes),
        identity_format: fmt.clone(),
        capability: p::Capability::ExternalOperation,
        capability_version: 1,
        state_format: fmt.clone(),
    };
    let scope = p::binding_digest(&binding).unwrap();
    let op_id = uuid::Uuid::now_v7();
    let operation_ref = p::OperationRef {
        id: op_id,
        key: selection.selected.clone(),
    };
    let execution = p::Execution {
        source: p::StatePart::new(fmt.clone(), scope, b"paid-item:1".to_vec()).unwrap(),
        selection: p::StatePart::new(fmt, scope, sel_bytes).unwrap(),
        binding,
    };

    let selected = mgmt
        .select_operation(api::ExternalSelect {
            command_id: uuid(),
            operation: Some(operation_ref.into()).into(),
            execution: Some(execution.into()).into(),
            selection: Some(selection.into()).into(),
            ..Default::default()
        })
        .await
        .expect("select_operation on Host A")
        .into_owned();

    let direct_call = api::ExternalCallOptions {
        route: Some(api::RouteChoice {
            selection: Some(api::route_choice::Selection::Direct(true)),
            ..Default::default()
        })
        .into(),
        context: Vec::new(),
        ..Default::default()
    };

    let quoted = mgmt
        .quote_operation(api::ExternalQuote {
            command_id: uuid(),
            operation_id: op_id.to_string(),
            expected_revision: selected.revision,
            call: Some(direct_call.clone()).into(),
            ..Default::default()
        })
        .await
        .expect("quote_operation on Host A")
        .into_owned();
    let quote_proto = quoted.quote.into_option().expect("quote proposal in receipt");
    let quote_wire: p::QuoteProposal = quote_proto
        .try_into()
        .expect("decode quote proposal");

    let confirmation_id = uuid::Uuid::now_v7();
    let consent = p::Consent {
        confirmation_id,
        operation_revision: quote_wire.operation_revision,
        quote_digest: p::digest(&quote_wire).unwrap(),
        request_digest: quote_wire.request_digest,
        confirmation_digest: p::digest(&quote_wire.confirmation).unwrap(),
        previous_confirmation: quote_wire.previous_confirmation,
    };
    let confirmed = mgmt
        .confirm_operation(api::ExternalConfirm {
            command_id: confirmation_id.to_string(),
            operation_id: op_id.to_string(),
            expected_revision: quoted.revision,
            accept_exact_request: true,
            consent: Some(consent.into()).into(),
            ..Default::default()
        })
        .await
        .expect("confirm_operation on Host A")
        .into_owned();

    let dispatch_cmd = uuid();
    let mgmt_bg = mgmt.clone();
    let op_id_str = op_id.to_string();
    let conf_id_str = confirmation_id.to_string();
    let confirmed_rev = confirmed.revision;
    let task = tokio::spawn(async move {
        let _ = mgmt_bg
            .dispatch_operation(api::ExternalDispatch {
                command_id: dispatch_cmd,
                operation_id: op_id_str,
                expected_revision: confirmed_rev,
                confirmation_id: conf_id_str,
                call: Some(direct_call).into(),
                ..Default::default()
            })
            .await;
    });

    // Wait deterministically until RollingProvider::dispatch records the fence_id on disk!
    let fence_id = tokio::time::timeout(WAIT, async {
        loop {
            if let Ok(text) = fs::read_to_string(dispatch_log_path)
                && let Some(line) = text.lines().next()
                && !line.trim().is_empty()
            {
                return line.trim().to_owned();
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("timed out waiting for RollingProvider::dispatch to enter dispatch_fenced");

    (op_id, fence_id, task)
}

async fn read_external_dispatch_phase(
    db: &impl ConnectionTrait,
    dispatch_id: &str,
) -> Option<(String, Option<String>)> {
    let stmt = Query::select()
        .columns([Alias::new("phase"), Alias::new("uncertainty")])
        .from(Alias::new("trove_management_external_dispatch"))
        .and_where(Expr::col(Alias::new("id")).eq(dispatch_id))
        .to_owned();
    let (sql, values) = stmt.build(PostgresQueryBuilder);
    let row = db
        .query_one_raw(weft_storage::sea_orm::Statement::from_sql_and_values(
            DbBackend::Postgres,
            sql,
            values,
        ))
        .await
        .unwrap()?;
    let phase: String = row.try_get("", "phase").unwrap();
    let uncertainty: Option<String> = row.try_get("", "uncertainty").unwrap();
    Some((phase, uncertainty))
}
