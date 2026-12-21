//! Test 2 (`rolling_dual_layer_fencing_and_fault_recovery_matrix`):
//! End-to-end Docker PostgreSQL 18 + real CAS + real `trove-nas` + real `Ingress` +
//! real `WorkerSupervisor` fencing and fault-recovery matrix covering:
//! 1. Dual-layer stale-writer rejection (PG Store / Owner / ManagementStore / JobStore + CAS FileStore).
//! 2. Unproven old-writer lock refusal (`host-promote` rejected while Host A holds `host.lock`).
//! 3. Pre-handoff candidate crash/failure (`SIGKILL` standby Host B leaves Host A healthy).
//! 4. Lost worker completion notification (`ReadyToPublish` with no host attached -> Host B
//!    discovers, seals & publishes exactly once; duplicate settlement is a strict idempotent no-op)
//!    + P0 #1 / P1 #7 transient first-publish failure preservation & single valid retry releasing
//!      the worker and capacity slot.
//! 5. Pre-cutover rate-limit / 429 / `Retry-After` / `ProviderHold` + open `ProviderWindow` +
//!    `dispatch_fenced` external paid op preservation across A -> B cutover.
//! 6. P1 #1 Deletion suppression & ownership conflict across cutover (ZERO origin HTTP reads
//!    and ZERO publications on suppressed variant; conflicting-ownership target rejected cleanly).
//! 7. P1 #4 Mid-transfer disconnect & verified block offset resume (`>= 4 MiB` multi-chunk file,
//!    `.part` + `.chunks` preserved on disk, retry sends `Range: bytes=<verified_offset>-...`,
//!    exact full CAS SHA-256).
//! 8. P1 #5 Post-cutover 429 cooldown (`Retry-After: 180` + `REQUEST_CAPACITY_DETAIL` on an
//!    adopted subscription after cutover -> durable PG `ProviderHold >= 120s`, sibling deferred,
//!    persists across Host B restart).
//! 9. P1 #6 Secondary takeover crash between PG lease rotation (`adopt_lease_for_handoff`) and
//!    `TransferWorker::update_lease` -> Host A reclaims via `reclaim_interrupted_handoff_lease`,
//!    updates live worker lease, continues original 1-GET transfer, settles ONCE with exact SHA-256.
//! 10. P1 #8 Private account sync (`weft-account-private` RPCs + `PrivateSyncExtension`) across
//!     2 consecutive writer-epoch promotions (empty and populated bindings; demoted hosts reject).
//! 11. P1 #9 Original Host A re-promotion (same PID!) reloading Host B's `direct_enabled = false`
//!     route config before pool modification and persisting across reopen.
//! 12. P1 Deploy #1 Dual consecutive `Ingress` `SCM_RIGHTS` hot-replacements across distinct
//!     health ports (`H1 -> H2 -> H1`) while continuous management & file probes run nonstop with
//!     zero failures.
//! 13. Crash/reboot self-promotion via `committed-slot.json` + `worker-supervisor-drain` CLI.

use super::{
    IngressEndpoints, IsolatedEnv, ManagedChild, TOKEN, WAIT, WORKSPACE_ID,
    assert_no_spec_json_files, assert_worker_uses_spec_stdin,
    http_source::{LocalHttpSource, RouteGate, fill_deterministic_bytes, hex_lower},
    is_pid_alive,
    probes::{build_tls_connector, connect_tls_h2},
    provider::{
        P1_EXCL_1080_BYTES, P1_EXCL_1080_ID, P1_EXCL_ORIG_BYTES, P1_EXCL_ORIG_ID,
        P1_EXCL_TRIGGER_BYTES, P1_EXCL_TRIGGER_ID, P1_EXCLUSION_SUB_TARGET,
        P1_HELD_READ_FILE_BYTES, P1_HELD_READ_FILE_ID, P1_LOST_NOTIFY_BYTES, P1_LOST_NOTIFY_ID,
        P1_POST_429_FILE_BYTES, P1_POST_429_FILE_ID, P1_POST_429_SIBLING_SUB_TARGET,
        P1_POST_429_SUB_TARGET, P1_RESUME_FILE_BYTES, P1_RESUME_FILE_ID,
        P1_SECONDARY_TAKEOVER_BYTES, P1_SECONDARY_TAKEOVER_ID, P1_UNACK_PRESERVE_BYTES,
        P1_UNACK_PRESERVE_ID, P1_UNWIND_FILE_BYTES, P1_UNWIND_FILE_ID, PROVIDER_ARTIFACT_V1,
        PROVIDER_ID, RATE_LIMIT_SUB_TARGET, external_format, write_plugins_manifest_with_extra_env,
    },
    space, stream_file_hashes,
    test_continuous_upgrade::{
        build_read_transfer_spec, connect_transfer_with_retry, wait_source_completed,
        wait_source_sent, wait_supervisor_idle, wait_supervisor_transfer_for_command,
        wait_transfer_bytes,
    },
    uuid,
};
use serde_json::json;
use sha2::{Digest as _, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::TcpStream,
    process::Command,
};
use trove_core::library::{
    Library,
    catalog::{
        ARTIFACT_FILE_RELATION, ExternalId, SubscriptionConfig, SubscriptionDraft,
        SubscriptionFilters, SubscriptionKind, SubscriptionRoute, WORK_ARTIFACT_RELATION,
        WORK_TYPE,
    },
    views::{DirectoryKey, presets::DATE_TYPE_VIEW},
};
use trove_host::{
    nas_rollout::Command as RolloutCmd,
    rolling::{TransferPhase, TransferPluginEndpoint, TransferState, WorkerSupervisorClient},
};
use trove_management::{
    ManagementStore,
    account_private::{GrantReceipt, GrantRequest, IssuerAck},
    api::{self, record},
    rpc,
};
use weft_account_private::{
    AccountBinding, AccountPrivateScope, AckOutcome, PrivateAck, PrivateAuthorization,
    PrivateClient, PrivateIntent, PrivateKey, PrivatePairBinding, PrivateSyncExtension,
    PrivateSyncStatus, ScopeInitialization, private_ensure_scope_in, private_issue_grant,
    private_pair_put, private_progress, private_read_in, private_write_in,
};
use weft_core::{
    client::Client,
    files::{CHUNK_SIZE, FileClient, FileError, FileStore, FileWriterFence},
    item_sync::{SyncPeerOrigin, SyncRoundExtension},
    items::{ApplyItems, ItemContentKind, ItemMutation, ItemQuery, ItemQueryScope},
    service::Owner,
};
use weft_ingest::jobs::{HandoffClaimExpectation, JobError, JobKey, JobState, JobStore, SubmitJob};
use weft_storage::{
    Store, WriterFence,
    items::ItemSpaceKey,
    sea_orm::{
        ConnectionTrait, DbBackend, ExprTrait, TransactionTrait,
        sea_query::{Alias, Expr, PostgresQueryBuilder, Query},
    },
};

const LOST_NOTIFY_SEED: u64 = 0xDEAD_BEEF;
const UNACK_SEED: u64 = 0xBAD0_C0DE;
const EXCL_ORIG_SEED: u64 = 0xE0C1_0001;
const EXCL_1080_SEED: u64 = 0xE0C1_1080;
const EXCL_TRIGGER_SEED: u64 = 0xE0C1_7777;
const RESUME_SEED: u64 = 0x4E50_1234;
const POST_429_SEED: u64 = 0x4290_5678;
const HELD_READ_SEED: u64 = 0x4E1D_1010;
const UNWIND_SEED: u64 = 0x0505_ACED;
const SECONDARY_TAKEOVER_SEED: u64 = 0x5EC0_9ABC;

struct ActiveHostState {
    child: ManagedChild,
    slot: String,
    epoch: u64,
    instance_id: String,
    /// True only when a test intentionally injected a non-provider management invariant
    /// fault (e.g. P1 #1 conflicting-ownership `JobError::Conflict`) that `Management::close`
    /// legitimately retains on shutdown.
    has_retained_fault: bool,
}

pub async fn run() {
    let http_source = LocalHttpSource::start().await;

    let lost_notify_path = format!("/file/{P1_LOST_NOTIFY_ID}");
    let lost_gate = http_source.add_stream(
        &lost_notify_path,
        LOST_NOTIFY_SEED,
        P1_LOST_NOTIFY_BYTES,
        P1_LOST_NOTIFY_BYTES / 2,
    );
    let unack_path = format!("/file/{P1_UNACK_PRESERVE_ID}");
    let unack_gate = http_source.add_stream(
        &unack_path,
        UNACK_SEED,
        P1_UNACK_PRESERVE_BYTES,
        P1_UNACK_PRESERVE_BYTES / 2,
    );
    let _excl_orig_gate = http_source.add_stream(
        format!("/file/{P1_EXCL_ORIG_ID}"),
        EXCL_ORIG_SEED,
        P1_EXCL_ORIG_BYTES,
        P1_EXCL_ORIG_BYTES,
    );
    let _excl_1080_gate = http_source.add_stream(
        format!("/file/{P1_EXCL_1080_ID}"),
        EXCL_1080_SEED,
        P1_EXCL_1080_BYTES,
        P1_EXCL_1080_BYTES,
    );
    let excl_trigger_gate = http_source.add_stream(
        format!("/file/{P1_EXCL_TRIGGER_ID}"),
        EXCL_TRIGGER_SEED,
        P1_EXCL_TRIGGER_BYTES,
        P1_EXCL_TRIGGER_BYTES / 2,
    );
    let _resume_gate = http_source.add_stream(
        format!("/file/{P1_RESUME_FILE_ID}"),
        RESUME_SEED,
        P1_RESUME_FILE_BYTES,
        P1_RESUME_FILE_BYTES,
    );
    let post_429_gate = http_source.add_stream(
        format!("/file/{P1_POST_429_FILE_ID}"),
        POST_429_SEED,
        P1_POST_429_FILE_BYTES,
        64 * 1024,
    );
    let _held_read_gate = http_source.add_stream(
        format!("/file/{P1_HELD_READ_FILE_ID}"),
        HELD_READ_SEED,
        P1_HELD_READ_FILE_BYTES,
        P1_HELD_READ_FILE_BYTES,
    );
    let unwind_gate = http_source.add_stream(
        format!("/file/{P1_UNWIND_FILE_ID}"),
        UNWIND_SEED,
        P1_UNWIND_FILE_BYTES,
        256 * 1024,
    );
    let secondary_gate = http_source.add_stream(
        format!("/file/{P1_SECONDARY_TAKEOVER_ID}"),
        SECONDARY_TAKEOVER_SEED,
        P1_SECONDARY_TAKEOVER_BYTES,
        256 * 1024,
    );

    let plugin_temp = tempfile::tempdir_in("/tmp").expect("plugin staging tempdir");
    let dispatch_log_path = plugin_temp.path().join("paid-dispatch.log");
    let fail_once_dir = plugin_temp.path().join("fail-once");
    fs::create_dir_all(&fail_once_dir).expect("create fail-once dir");
    let read_log_path = plugin_temp.path().join("provider-reads.log");

    let mut extra_env = BTreeMap::new();
    extra_env.insert(
        "ROLLING_FAIL_ONCE_DIR".into(),
        fail_once_dir.to_string_lossy().into_owned(),
    );
    extra_env.insert(
        "ROLLING_READ_LOG".into(),
        read_log_path.to_string_lossy().into_owned(),
    );
    let (plugins_file, provider_wrapper) = write_plugins_manifest_with_extra_env(
        plugin_temp.path(),
        &http_source.base_url(),
        32 * 1024 * 1024,
        64 * 1024,
        8 * 1024 * 1024,
        "normal",
        Some(&dispatch_log_path),
        &extra_env,
    );
    let env = IsolatedEnv::create(Some(plugins_file), 128 * 1024 * 1024).await;
    let cas_root = env.data_root.join("cas");

    // =========================================================================
    // 1) Dual-layer stale-writer rejection (real PostgreSQL + real CAS)
    // =========================================================================
    let store_a = Arc::new(
        Store::open_existing(&env.database_url)
            .await
            .expect("open store_a"),
    );
    let owner_a = Owner::open_existing(&env.database_url)
        .await
        .expect("open owner_a");
    let mgmt_store_a = ManagementStore::open_standby(store_a.clone(), 128)
        .await
        .expect("open standby mgmt_store_a");
    let job_store_a = JobStore::new(&store_a);
    let file_store_a = FileStore::open(&cas_root).expect("open file_store_a");

    // Promote Host A to epoch 2 on BOTH PG and CAS.
    let epoch_a = store_a
        .promote_writer_epoch(Some(1), "fencing-host-a")
        .await
        .expect("promote store_a to epoch 2");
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
        .expect("set owner_a fence");
    file_store_a
        .advance_writer_epoch(None, 2, "fencing-host-a")
        .expect("advance CAS epoch to 2");
    assert_eq!(
        file_store_a
            .read_writer_epoch()
            .expect("read CAS writer epoch"),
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
        .expect("submit fenced baseline job");
    let stale_claim = job_store_a
        .claim(
            &fenced_job_key,
            owner_a.identity(),
            "fencing-host-a",
            60_000,
        )
        .await
        .expect("claim fenced baseline job");

    // Host B promotes PG + CAS to epoch 3, fencing Host A (still holding epoch 2).
    let store_b = Arc::new(
        Store::open_existing(&env.database_url)
            .await
            .expect("open store_b"),
    );
    let epoch_b = store_b
        .promote_writer_epoch(Some(2), "fencing-host-b")
        .await
        .expect("promote store_b to epoch 3");
    assert_eq!(epoch_b, 3);
    let file_store_b = FileStore::open(&cas_root).expect("open file_store_b");
    file_store_b
        .advance_writer_epoch(Some(2), 3, "fencing-host-b")
        .expect("advance CAS epoch to 3");
    assert_eq!(
        file_store_b
            .read_writer_epoch()
            .expect("read CAS writer epoch"),
        Some((3, "fencing-host-b".into()))
    );

    // Snapshot PG + CAS state before attempting stale epoch-2 writes.
    let items_before = store_b
        .item_state(&space())
        .await
        .expect("snapshot items")
        .head;
    let mgmt_records_before =
        count_table_rows(store_b.connection(), "trove_management_record").await;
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
        .expect_err("stale owner_a item_apply must fail");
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
        .expect_err("stale mgmt_store_a mutate must fail");
    assert!(
        matches!(stale_mgmt_err, trove_management::Error::Fenced),
        "stale ManagementStore::mutate must fail with Error::Fenced, got {stale_mgmt_err:?}"
    );

    // (c) Stale JobStore heartbeat MUST fail with JobError::Fenced.
    assert!(matches!(
        job_store_a.heartbeat(&stale_claim, 60_000).await,
        Err(JobError::Fenced)
    ));

    // (d) Stale CAS FileStore import_file and create_owned_file MUST fail with FileError::Fenced.
    let stale_blob = env.root.join("stale-cas-write.bin");
    fs::write(&stale_blob, b"must never enter CAS").expect("write stale blob");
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
    assert_eq!(
        store_b
            .item_state(&space())
            .await
            .expect("verify items unchanged")
            .head,
        items_before
    );
    assert_eq!(
        count_table_rows(store_b.connection(), "trove_management_record").await,
        mgmt_records_before
    );
    assert_eq!(
        JobStore::new(&store_b)
            .query(&fenced_job_key)
            .await
            .expect("query fenced job")
            .state(),
        JobState::Running
    );
    assert_eq!(collect_relative_files(&cas_root), cas_files_before);

    owner_a.close().await.expect("close owner_a");
    drop(mgmt_store_a);
    drop(job_store_a);
    store_a.close_pools().await.expect("close store_a pools");

    // =========================================================================
    // 2) Unproven old-writer lock refusal & 3) Pre-handoff candidate crash
    // =========================================================================
    let current_exe = std::env::current_exe().expect("current test binary");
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
    assert_eq!(
        store_b.writer_epoch().await.expect("pg epoch").0 as u64,
        epoch_live_a
    );
    let st_b_after_refusal = env.host_status("green").await;
    assert_eq!(st_b_after_refusal.role, "standby");
    assert!(!st_b_after_refusal.holds_root_lock);

    // Pre-handoff candidate crash: SIGKILL Standby Host B before handoff!
    let crashed_pid = host_b_crash.pid();
    host_b_crash.kill_hard().await;
    assert!(!is_pid_alive(crashed_pid));

    // Host A MUST keep serving both reads and live writes cleanly at epoch_live_a!
    let plat_a = Client::unix(
        env.slot_platform_socket("blue")
            .to_str()
            .expect("utf8 blue platform socket"),
    )
    .expect("connect blue platform socket");
    let lib_a = Library::new(plat_a.clone(), WORKSPACE_ID);
    super::ensure_catalog_initialized(&lib_a).await;
    let node_id = store_b.identity().await.expect("PG node identity");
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
    assert!(
        alive_write
            .created_items
            .contains_key("after-standby-crash")
    );

    // =========================================================================
    // 5a) Record 429 / Retry-After ProviderHold + open ProviderWindow + dispatch_fenced on Host A
    // =========================================================================
    let mgmt_a = rpc::connect(&env.slots_dir.join("blue/management.sock"))
        .await
        .expect("connect blue management.sock");
    let acct_rl =
        create_account_with_cred(&mgmt_a, "acct-rate-limit", "Rate-Limited Account", "rl").await;
    let rl_sub = ensure_sub(
        &mgmt_a,
        &node_id,
        Some(&acct_rl),
        RATE_LIMIT_SUB_TARGET,
        "Rate Limited Sub",
        true,
        86_400,
    )
    .await;
    let rl_sub_id = rl_sub.key.item_id.clone();

    // Trigger a real 429 / Retry-After=180s failure on Host A via our SDK provider!
    let _ = mgmt_a
        .run_subscription_now(api::RunSubscriptionNowRequest {
            command_id: uuid(),
            key: Some(sub_key(&rl_sub_id)).into(),
            expected_revision: rl_sub.revision,
            ..Default::default()
        })
        .await
        .expect("trigger pre-cutover 429 subscription");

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
    let (pre_phase, pre_unc) = read_external_dispatch_phase(store_b.connection(), &ext_dispatch_id)
        .await
        .expect("real dispatch_fenced row must exist in PG");
    assert_eq!(pre_phase, "dispatch_fenced");
    assert_eq!(pre_unc, None);

    // =========================================================================
    // 4) Lost worker completion notification, P0 #1 failed-adoption preservation,
    //    P1 #7 transient first-publish failure preservation & single valid retry,
    //    P1 #10/#11 wrong-holder rejection + PromoteGuard lock release, and idempotency
    // =========================================================================
    let mut sup_client = WorkerSupervisorClient::connect(&sup_sock)
        .await
        .expect("connect WorkerSupervisor");

    // Start BOTH `lost_notify` and `unack_preserve` through REAL Management RPCs on Host A!
    let cmd_lost = submit_and_start_anonymous_file_job(
        &mgmt_a,
        &node_id,
        P1_LOST_NOTIFY_ID,
        "p1-lost-notify.bin",
        P1_LOST_NOTIFY_BYTES,
    )
    .await;
    let spawned_lost = wait_supervisor_transfer_for_command(&mut sup_client, &cmd_lost).await;
    wait_source_sent(
        &http_source,
        &lost_notify_path,
        &lost_gate,
        P1_LOST_NOTIFY_BYTES / 2,
        "lost-notify 50%",
    )
    .await;

    let cmd_unack = submit_and_start_anonymous_file_job(
        &mgmt_a,
        &node_id,
        P1_UNACK_PRESERVE_ID,
        "p1-unack-preserve.bin",
        P1_UNACK_PRESERVE_BYTES,
    )
    .await;
    let spawned_unack = wait_supervisor_transfer_for_command(&mut sup_client, &cmd_unack).await;
    let unack_worker_pid = spawned_unack.pid;
    wait_source_sent(
        &http_source,
        &unack_path,
        &unack_gate,
        P1_UNACK_PRESERVE_BYTES / 2,
        "unack-preserve 50%",
    )
    .await;

    // Demote Host A (`host-demote`) so it detaches both live transfers, fences ReadOnly,
    // and releases `host.lock` while the real paid external op remains hung in `dispatch_fenced`
    // AND ZERO active hosts are attached when BOTH detached transfers complete!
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

    // Release both gates with ZERO active hosts attached -> both workers finish and buffer
    // in `TransferPhase::ReadyToPublish`!
    lost_gate.release_all();
    unack_gate.release_all();
    wait_source_completed(
        &http_source,
        &lost_notify_path,
        &lost_gate,
        "lost-notify complete",
    )
    .await;
    wait_source_completed(
        &http_source,
        &unack_path,
        &unack_gate,
        "unack-preserve complete",
    )
    .await;

    let mut lost_client = connect_transfer_with_retry(&spawned_lost.socket_path).await;
    let ready_state = wait_transfer_phase(&mut lost_client, TransferPhase::ReadyToPublish).await;
    assert_eq!(ready_state.staged_bytes, P1_LOST_NOTIFY_BYTES);
    let lost_sha256 = ready_state.sha256.clone().expect("lost ready sha256");
    let lost_blake3 = ready_state.blake3.clone().expect("lost ready blake3");
    let lost_worker_id = ready_state.claim_worker_id.clone();
    let lost_claim_token = ready_state.claim_token.clone().expect("lost claim token");
    drop(lost_client);

    let mut unack_client = connect_transfer_with_retry(&spawned_unack.socket_path).await;
    let unack_ready = wait_transfer_phase(&mut unack_client, TransferPhase::ReadyToPublish).await;
    assert_eq!(unack_ready.staged_bytes, P1_UNACK_PRESERVE_BYTES);
    let unack_stage_path = unack_ready.stage_path.clone();
    let unack_sha256 = unack_ready.sha256.clone().expect("unack ready sha256");
    let unack_blake3 = unack_ready.blake3.clone().expect("unack ready blake3");
    drop(unack_client);

    // P0 #1 / P1 #7 transient precondition fault injection on `cmd_unack`:
    // Mark `cmd_unack` as `failed` in PG right before Host B promotes (simulating a
    // first-publish failure that failed the job while the detached worker stayed alive in
    // `ReadyToPublish`). Host B MUST preserve the unacknowledged worker & staged bytes
    // (never acking or cancelling it) until a valid retry publishes it ONCE!
    set_job_state_raw(store_b.connection(), "trove", &cmd_unack, "failed").await;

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
    assert_eq!(
        store_b.writer_epoch().await.expect("pg epoch").0 as u64,
        epoch_live_a
    );
    let st_b_after_wrong = env.host_status("green").await;
    assert_eq!(st_b_after_wrong.role, "standby");
    assert!(
        !st_b_after_wrong.holds_root_lock,
        "PromoteGuard must release host.lock on failed promote"
    );

    // Now perform the valid promote (`epoch_live_a + 1`)!
    let promoted_b = env
        .rollout_cli(
            Some(&env.slot_platform_socket("green")),
            &[
                "host-promote",
                "--expected-prev-epoch",
                &epoch_live_a.to_string(),
                "--previous-holder-id",
                &st_a.instance_id,
            ],
            true,
        )
        .await;
    let epoch_live_b = epoch_live_a + 1;
    let host_b_instance = promoted_b["instance_id"]
        .as_str()
        .expect("Host B instance_id")
        .to_owned();
    assert_eq!(promoted_b["role"], "active");
    assert_eq!(promoted_b["writer_epoch"], epoch_live_b);
    assert!(
        promoted_b["adopted_transfers"].as_u64().unwrap_or(0) >= 2,
        "Host B must adopt/track both buffered ReadyToPublish transfers: {promoted_b}"
    );

    // Wait for Host B to seal, durably publish, complete, and acknowledge `lost_notify`!
    let lost_job_key = JobKey {
        namespace: "trove".into(),
        command_id: cmd_lost.clone(),
    };
    tokio::time::timeout(WAIT, async {
        while spawned_lost.socket_path.exists() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("Host B must settle and acknowledge valid lost-notify worker");

    let lost_job_after = wait_job_state(&store_b, &lost_job_key, JobState::Completed).await;
    assert_eq!(
        lost_job_after.published_files, 1,
        "P0 #1: adopted lost-notify job must durably publish its target in PG"
    );
    // Wait deterministically for Host B's post-completion projection to release
    // `full_retained` (which bumps `weft_ingest_job.revision` by +1) before
    // capturing the baseline revision for the duplicate-settlement no-op check.
    tokio::time::timeout(WAIT, async {
        loop {
            let row = store_b
                .connection()
                .query_one_raw(weft_storage::sea_orm::Statement::from_sql_and_values(
                    weft_storage::sea_orm::DatabaseBackend::Postgres,
                    "SELECT details FROM weft_ingest_job WHERE namespace = $1 AND command_id = $2",
                    ["trove".into(), cmd_lost.clone().into()],
                ))
                .await
                .expect("query lost job details")
                .expect("lost job row");
            let details: String = row.try_get("", "details").expect("details column");
            if details != "full_retained" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("Host B must finish post-completion projection and release details retention");
    let lost_job_settled = JobStore::new(&store_b)
        .query(&lost_job_key)
        .await
        .expect("query settled lost job")
        .into_full()
        .expect("full settled lost job");
    let rev_after_first = lost_job_settled.revision;

    let lost_cas_path = cas_object_path(&cas_root, &lost_blake3);
    assert!(
        lost_cas_path.is_file(),
        "Host B must seal lost-notify into CAS"
    );
    let (sealed_len, sealed_sha, sealed_b3) = stream_file_hashes(&lost_cas_path);
    assert_eq!(sealed_len, P1_LOST_NOTIFY_BYTES);
    assert_eq!(sealed_sha, lost_sha256);
    assert_eq!(sealed_b3, lost_blake3);

    // Duplicate settlement idempotency: worker socket is gone & re-attempting adopt_lease_for_handoff
    // on the completed job is rejected cleanly, leaving PG job revision & CAS object unchanged!
    assert!(!spawned_lost.socket_path.exists());
    store_b.set_writer_fence(WriterFence::Active {
        epoch: epoch_live_b as i64,
        holder_id: host_b_instance.clone(),
    });
    assert!(matches!(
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
            .await,
        Err(JobError::LeaseLost)
    ));
    store_b.set_writer_fence(WriterFence::ReadOnly);
    let lost_job_dup = JobStore::new(&store_b)
        .query(&lost_job_key)
        .await
        .expect("query lost job dup")
        .into_full()
        .expect("full lost job dup");
    assert_eq!(lost_job_dup.state, JobState::Completed);
    assert_eq!(lost_job_dup.published_files, 1);
    assert_eq!(lost_job_dup.revision, rev_after_first);

    // P0 #1 verification: `unack_preserve` MUST STILL be alive in ReadyToPublish with its
    // staged file & bytes 100% intact on disk, capacity slot still held, and PG job NOT Completed!
    let mut unack_check = connect_transfer_with_retry(&spawned_unack.socket_path).await;
    let unack_after = unack_check
        .status()
        .await
        .expect("unack worker must remain alive in ReadyToPublish");
    assert_eq!(unack_after.worker_pid, unack_worker_pid);
    assert_eq!(
        unack_after.state,
        TransferPhase::ReadyToPublish,
        "P0 #1: failed-publish worker MUST NOT be acknowledged or cancelled"
    );
    assert!(
        unack_stage_path.is_file(),
        "P0 #1: failed-publish staged file MUST be preserved on disk"
    );
    let (preserved_len, preserved_sha, _) = stream_file_hashes(&unack_stage_path);
    assert_eq!(preserved_len, P1_UNACK_PRESERVE_BYTES);
    assert_eq!(preserved_sha, unack_sha256);
    let unack_job_key = JobKey {
        namespace: "trove".into(),
        command_id: cmd_unack.clone(),
    };
    let unack_job_before_retry = JobStore::new(&store_b)
        .query(&unack_job_key)
        .await
        .expect("query unack job")
        .into_full()
        .expect("full unack job");
    assert_eq!(unack_job_before_retry.state, JobState::Failed);
    assert_eq!(unack_job_before_retry.published_files, 0);
    let sup_while_waiting = sup_client.status().await.expect("supervisor status");
    assert_eq!(
        sup_while_waiting.active_transfers, 1,
        "waiting ReadyToPublish worker must retain its capacity slot until acknowledged"
    );
    drop(unack_check);

    // P1 #7 verification: perform a SINGLE valid retry of `cmd_unack` on Host B!
    // Host B MUST reuse the waiting `ReadyToPublish` worker (ZERO second HTTP GET!),
    // publish ONCE, send `ack_published`, let the worker exit cleanly, and release its slot!
    let mgmt_b = rpc::connect(&env.slots_dir.join("green/management.sock"))
        .await
        .expect("connect green management.sock");
    let unack_retried = mgmt_b
        .start_job(api::Start {
            command_id: cmd_unack.clone(),
            anonymous: true,
            return_on_admission: false,
            route: Some(direct_route()).into(),
            ..Default::default()
        })
        .await
        .expect("retry unack_preserve job on Host B")
        .into_owned();
    assert_eq!(
        unack_retried.state, "completed",
        "P1 #7: single valid retry must complete: {unack_retried:?}"
    );
    wait_supervisor_idle(&mut sup_client).await;
    tokio::time::timeout(WAIT, async {
        while is_pid_alive(unack_worker_pid) || spawned_unack.socket_path.exists() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("P1 #7: acknowledged ReadyToPublish worker must exit cleanly");

    let unack_job_after_retry = JobStore::new(&store_b)
        .query(&unack_job_key)
        .await
        .expect("query unack job after retry")
        .into_full()
        .expect("full unack job after retry");
    assert_eq!(unack_job_after_retry.state, JobState::Completed);
    assert_eq!(unack_job_after_retry.published_files, 1);
    assert_eq!(
        unack_job_after_retry.published_bytes,
        P1_UNACK_PRESERVE_BYTES
    );
    assert_eq!(
        http_source
            .log_snapshot()
            .requests_for_path(&unack_path)
            .len(),
        1,
        "P1 #7: retry must reuse preserved ReadyToPublish worker with ZERO re-reads"
    );
    let unack_cas_path = cas_object_path(&cas_root, &unack_blake3);
    assert!(
        unack_cas_path.is_file(),
        "P1 #7: unack CAS object must exist"
    );
    let (u_len, u_sha, u_b3) = stream_file_hashes(&unack_cas_path);
    assert_eq!(u_len, P1_UNACK_PRESERVE_BYTES);
    assert_eq!(u_sha, unack_sha256);
    assert_eq!(u_b3, unack_blake3);
    let unack_target_item_id = read_published_item_id(store_b.connection(), "trove", &cmd_unack)
        .await
        .expect("published unack item_id");

    // =========================================================================
    // 5b) Verify pre-cutover ProviderHold, ProviderWindow, and dispatch_fenced on Host B!
    // =========================================================================
    let hold_after_ms =
        read_provider_hold_until(store_b.connection(), WORKSPACE_ID, PROVIDER_ID, &acct_rl)
            .await
            .expect("ProviderHold must persist on Host B");
    assert!(
        hold_after_ms >= hold_before_ms,
        "ProviderHold deadline was shortened across cutover: before={hold_before_ms} after={hold_after_ms}"
    );
    let deferred = mgmt_b
        .run_subscription_now(api::RunSubscriptionNowRequest {
            command_id: uuid(),
            key: Some(sub_key(&rl_sub_id)).into(),
            expected_revision: rl_sub.revision,
            ..Default::default()
        })
        .await
        .expect("run_subscription_now under pre-cutover hold")
        .into_owned();
    assert_eq!(
        deferred.status, "deferred",
        "Host B must defer rate-limited subscription under preserved ProviderHold: {deferred:?}"
    );

    let recovered_win_until = read_provider_window_until(
        store_b.connection(),
        WORKSPACE_ID,
        PROVIDER_ID,
        &win_remote_key,
    )
    .await
    .expect("ProviderWindow must exist with preserved cooldown deadline on Host B");
    assert!(
        recovered_win_until > now_ms,
        "recovered ProviderWindow cooldown must be in the future: {recovered_win_until} vs {now_ms}"
    );

    let (phase, uncertainty) = read_external_dispatch_phase(store_b.connection(), &ext_dispatch_id)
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
    // Host A was intentionally force-demoted with a hung `dispatch_fenced` paid external op.
    host_a.stop_graceful_allow_fault(WAIT).await;
    drop(mgmt_b);

    let mut active = ActiveHostState {
        child: host_b,
        slot: "green".into(),
        epoch: epoch_live_b,
        instance_id: host_b_instance,
        has_retained_fault: false,
    };

    // =========================================================================
    // 6) P1 #1 — Deletion suppression & ownership conflict across cutover E2E
    // =========================================================================
    active = verify_p1_1_deletion_suppression_and_ownership_conflict(
        &env,
        &current_exe,
        &sup_sock,
        &http_source,
        &fail_once_dir,
        &node_id,
        excl_trigger_gate,
        active,
    )
    .await;

    // =========================================================================
    // 7) P1 #4 — Mid-transfer disconnect & verified block offset resume E2E
    // =========================================================================
    let resume_verified_offset = verify_p1_4_mid_transfer_disconnect_and_verified_offset_resume(
        &env,
        &store_b,
        &cas_root,
        &http_source,
        &fail_once_dir,
        &node_id,
        &mut sup_client,
        &active.slot,
    )
    .await;

    // =========================================================================
    // 8) P1 #5 / P0 #1 / P1 #10 / P1 #11 — Post-cutover multi-value Retry-After
    //    (0 + 180 -> 180s max), zero .spec.json + --spec-stdin, and PolicyBridge
    //    account hold + stale-epoch fencing blocking detached Read before fetch
    // =========================================================================
    let (next_active, post_cutover_hold_ms) = verify_p1_5_post_cutover_429_cooldown_and_restart(
        &env,
        &store_b,
        &cas_root,
        &current_exe,
        &provider_wrapper,
        &sup_sock,
        &http_source,
        &fail_once_dir,
        &read_log_path,
        &node_id,
        &mut sup_client,
        post_429_gate,
        active,
    )
    .await;
    active = next_active;

    // =========================================================================
    // 9) P1 #6 — Secondary takeover crash between PG rotation & update_lease E2E
    // =========================================================================
    active = verify_p1_6_secondary_takeover_crash_between_pg_and_update_lease(
        &env,
        &store_b,
        &cas_root,
        &current_exe,
        &sup_sock,
        &http_source,
        &node_id,
        &mut sup_client,
        secondary_gate,
        active,
    )
    .await;

    // =========================================================================
    // 10) P1 #8 (Part A) — Private account sync RPCs across 2 real host handoffs
    // =========================================================================
    active = verify_p1_8_private_account_rpc_across_two_handoffs(
        &env,
        &current_exe,
        &sup_sock,
        &node_id,
        active,
    )
    .await;

    // =========================================================================
    // 10b) Stage 2 P1 #5 — Failed `handoff_prepare` unwind reconciles & completes
    //      a detached transfer instead of stranding it
    // =========================================================================
    active = verify_stage2_failed_handoff_prepare_unwind_completes_transfer(
        &env,
        &store_b,
        &cas_root,
        &current_exe,
        &sup_sock,
        &http_source,
        &fail_once_dir,
        &node_id,
        &mut sup_client,
        unwind_gate,
        active,
    )
    .await;

    // =========================================================================
    // 11) P1 #9 — Original Host A re-promotion reloading B's disabled-direct route
    // =========================================================================
    active = verify_p1_9_original_host_repromotion_reloads_disabled_direct(
        &env,
        &current_exe,
        &sup_sock,
        active,
    )
    .await;

    // =========================================================================
    // 12) P1 Deploy #1 — Dual consecutive Ingress hot-replacement (H1 -> H2 -> H1)
    // =========================================================================
    let (ingress_h1, ingress_h2, ingress_probe_samples) =
        verify_p1_deploy_1_dual_consecutive_ingress_hot_replacement(
            &env,
            &cas_root,
            &node_id,
            &unack_blake3,
            &unack_target_item_id,
            &active.slot,
        )
        .await;

    // Stop active host cleanly before reboot self-promotion & PG PrivateSyncExtension proof.
    active.child.stop_graceful(WAIT).await;

    // =========================================================================
    // 13) Crash/reboot self-promotion via committed-slot.json + supervisor drain
    // =========================================================================
    let pre_reboot_epoch = store_b.writer_epoch().await.expect("pre-reboot pg epoch").0 as u64;
    fs::write(
        env.slots_dir.join("committed-slot.json"),
        serde_json::to_vec_pretty(&json!({
            "active_slot": "green",
            "active_ingress": "blue"
        }))
        .expect("serialize committed-slot.json"),
    )
    .expect("write committed-slot.json for reboot recovery");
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
        "standby host matching committed-slot.json with free host.lock must auto-promote"
    );
    assert!(st_b_reboot.holds_root_lock);
    assert_eq!(st_b_reboot.writer_epoch, pre_reboot_epoch + 1);
    assert_eq!(st_b_reboot.db_writer_epoch, pre_reboot_epoch + 1);
    host_b_reboot.stop_graceful(WAIT).await;

    // =========================================================================
    // 14) P1 #8 (Part B) — `PrivateSyncExtension` sync-loop empty & populated
    //     bindings across 2 consecutive PG writer-epoch promotions
    // =========================================================================
    verify_p1_8_private_sync_extension_pg_empty_and_populated(
        &env.database_url,
        st_b_reboot.writer_epoch as i64,
        &st_b_reboot.instance_id,
    )
    .await;

    // Verify `rollout worker-supervisor-drain` CLI subcommand contract.
    wait_supervisor_idle(&mut sup_client).await;
    drop(sup_client);
    let drain_out = env
        .rollout_cli(None, &["worker-supervisor-drain"], true)
        .await;
    assert_eq!(drain_out["draining"], true);
    assert_eq!(drain_out["active_transfers"], 0);

    supervisor.stop_graceful(WAIT).await;
    store_b.close_pools().await.expect("close store_b pools");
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
            "deletion_suppression_and_ownership_conflict_verified": true,
            "mid_transfer_disconnect_verified_offset_resume": true,
            "resume_verified_offset_bytes": resume_verified_offset,
            "post_cutover_429_cooldown_persisted_and_deferred": true,
            "post_cutover_hold_until_ms": post_cutover_hold_ms,
            "multi_value_retry_after_max_preserved": true,
            "policy_bridge_account_hold_blocked_detached_read_before_fetch": true,
            "zero_spec_json_and_spec_stdin_verified": true,
            "failed_handoff_prepare_unwind_completed_transfer": true,
            "secondary_takeover_crash_reclaimed_and_settled_once": true,
            "first_publish_failure_preserved_and_retried_once": true,
            "private_account_sync_across_two_handoffs_verified": true,
            "original_host_repromotion_reloaded_disabled_direct": true,
            "dual_consecutive_ingress_hot_replacement_verified": true,
            "ingress_health_ports": [ingress_h1.port(), ingress_h2.port(), ingress_h1.port()],
            "ingress_probe_samples": ingress_probe_samples,
        })
    );
}

#[allow(clippy::too_many_arguments)]
async fn verify_p1_1_deletion_suppression_and_ownership_conflict(
    env: &IsolatedEnv,
    current_exe: &Path,
    sup_sock: &Path,
    http_source: &LocalHttpSource,
    fail_once_dir: &Path,
    node_id: &str,
    excl_trigger_gate: RouteGate,
    active: ActiveHostState,
) -> ActiveHostState {
    let phase_file = fail_once_dir.join("p1-exclusion.phase");
    fs::write(&phase_file, b"seed").expect("write p1-exclusion seed phase");

    let mgmt_1 = rpc::connect(&env.slots_dir.join(&active.slot).join("management.sock"))
        .await
        .expect("connect management.sock for P1 #1");
    let plat_1 = Client::unix(
        env.slot_platform_socket(&active.slot)
            .to_str()
            .expect("utf8 platform socket"),
    )
    .expect("connect platform.sock for P1 #1");
    let library_1 = Library::new(plat_1.clone(), WORKSPACE_ID);

    // 1) Seed two variants ("original" + "1080p") under the same work & media.
    let sub = ensure_sub(
        &mgmt_1,
        node_id,
        None,
        P1_EXCLUSION_SUB_TARGET,
        "P1 Exclusion Sub",
        true,
        86_400,
    )
    .await;
    let sub_id = sub.key.item_id.clone();
    let _ = mgmt_1
        .run_subscription_now(api::RunSubscriptionNowRequest {
            command_id: uuid(),
            key: Some(sub_key(&sub_id)).into(),
            expected_revision: sub.revision,
            ..Default::default()
        })
        .await
        .expect("trigger P1 #1 seed run");

    let seed_run = wait_subscription_run_count(&mgmt_1, &sub_id, 1).await;
    assert_eq!(
        seed_run.state, "completed",
        "P1 #1 seed run must complete: {seed_run:?}"
    );
    assert_eq!(seed_run.published, 2, "P1 #1 seed must publish 2 variants");
    assert_eq!(
        http_source
            .log_snapshot()
            .requests_for_path(&format!("/file/{P1_EXCL_ORIG_ID}"))
            .len(),
        1
    );
    assert_eq!(
        http_source
            .log_snapshot()
            .requests_for_path(&format!("/file/{P1_EXCL_1080_ID}"))
            .len(),
        1
    );

    // 2) Soft-delete ONLY the "1080p" variant via real Management::delete_member RPC!
    let work_id = library_1
        .catalog()
        .lookup(
            Some(WORK_TYPE.into()),
            ExternalId {
                namespace: PROVIDER_ID.into(),
                value: "work-excl".into(),
            },
            String::new(),
            2,
        )
        .await
        .expect("lookup work-excl")
        .entries
        .into_iter()
        .next()
        .expect("work-excl entry")
        .item
        .id;
    let art_id = library_1
        .query(
            ItemQuery {
                scope: ItemQueryScope::Children {
                    parent: work_id.clone(),
                    relation: WORK_ARTIFACT_RELATION.into(),
                },
                predicate: Default::default(),
                order: Vec::new(),
            },
            String::new(),
            4,
        )
        .await
        .expect("query work-excl artifacts")
        .entries
        .into_iter()
        .next()
        .expect("work-excl artifact entry")
        .item
        .id;
    let reps_before = library_1
        .query(
            ItemQuery {
                scope: ItemQueryScope::Children {
                    parent: art_id.clone(),
                    relation: ARTIFACT_FILE_RELATION.into(),
                },
                predicate: Default::default(),
                order: Vec::new(),
            },
            String::new(),
            8,
        )
        .await
        .expect("query artifact file bindings")
        .entries;
    assert_eq!(reps_before.len(), 2, "expected both variants published");
    let rep_1080 = reps_before
        .iter()
        .find(|e| e.item.title == "excl-clip-1080p.mp4")
        .expect("1080p binding");
    let file_1080 = rep_1080.item.file.as_ref().expect("1080p file metadata");
    let binding_1080 = rep_1080.edge.as_ref().expect("1080p edge");

    mgmt_1
        .delete_member(api::TrashMemberRequest {
            workspace_id: WORKSPACE_ID.into(),
            command_id: uuid(),
            member: Some(api::TrashMember {
                work_id: work_id.clone(),
                artifact_id: art_id.clone(),
                binding_id: binding_1080.id.clone(),
                file_id: rep_1080.item.id.clone(),
                file: Some(api::PublicationFile {
                    hash: file_1080.hash.clone(),
                    size: file_1080.size,
                    media_type: file_1080.media_type.clone(),
                    ..Default::default()
                })
                .into(),
                ..Default::default()
            })
            .into(),
            origin: Some(api::TrashOrigin {
                view_version: 1,
                name: "excl-clip-1080p.mp4".into(),
                parent_json: serde_json::to_vec(&DirectoryKey {
                    library: library_1.space(),
                    view: DATE_TYPE_VIEW.into(),
                    node: "fixture".into(),
                    groups: Vec::new(),
                })
                .expect("serialize trash origin parent"),
                ..Default::default()
            })
            .into(),
            ..Default::default()
        })
        .await
        .expect("delete_member 1080p variant via Management RPC");

    // 3) Adopted suppression across cutover:
    //    Page 1 streams `p1-excl-trigger` (gated at 50%), cut over to next slot, then release
    //    trigger so page 2 delivers the deleted `p1-excl-1080` (v2) variant on the new host!
    fs::write(&phase_file, b"adopted_suppress").expect("write adopted_suppress phase");
    let sub_cur = mgmt_1
        .get_subscription(sub_key(&sub_id))
        .await
        .expect("get sub before adopted_suppress")
        .into_owned();
    let _ = mgmt_1
        .run_subscription_now(api::RunSubscriptionNowRequest {
            command_id: uuid(),
            key: Some(sub_key(&sub_id)).into(),
            expected_revision: sub_cur.revision,
            ..Default::default()
        })
        .await
        .expect("trigger P1 #1 adopted_suppress run");

    wait_source_sent(
        http_source,
        &format!("/file/{P1_EXCL_TRIGGER_ID}"),
        &excl_trigger_gate,
        P1_EXCL_TRIGGER_BYTES / 2,
        "p1-excl-trigger 50%",
    )
    .await;

    drop(mgmt_1);
    plat_1.close().await;
    let next_slot = other_slot(&active.slot);
    let mut next_active = cutover_rolling_host(
        env,
        current_exe,
        sup_sock,
        active,
        next_slot,
        "sha256:matrix-p1-1-cutover",
    )
    .await;

    excl_trigger_gate.release_all();
    wait_source_completed(
        http_source,
        &format!("/file/{P1_EXCL_TRIGGER_ID}"),
        &excl_trigger_gate,
        "p1-excl-trigger complete",
    )
    .await;

    let mgmt_2 = rpc::connect(
        &env.slots_dir
            .join(&next_active.slot)
            .join("management.sock"),
    )
    .await
    .expect("connect post-cutover management.sock for P1 #1");
    let suppressed_run = wait_subscription_run_count(&mgmt_2, &sub_id, 2).await;
    assert_eq!(
        suppressed_run.state, "completed",
        "P1 #1 adopted suppressed run must complete cleanly: {suppressed_run:?}"
    );
    assert_eq!(
        suppressed_run.published, 1,
        "P1 #1 must publish ONLY trigger (ZERO publications of suppressed variant): {suppressed_run:?}"
    );
    assert!(
        suppressed_run.skipped >= 1,
        "P1 #1 must record suppressed variant skip: {suppressed_run:?}"
    );
    assert_eq!(suppressed_run.failed, 0);
    assert_eq!(
        http_source
            .log_snapshot()
            .requests_for_path(&format!("/file/{P1_EXCL_1080_ID}"))
            .len(),
        1,
        "P1 #1: suppressed 1080p variant MUST trigger ZERO new media reads on HTTP origin"
    );

    let plat_2 = Client::unix(
        env.slot_platform_socket(&next_active.slot)
            .to_str()
            .expect("utf8 platform socket"),
    )
    .expect("connect post-cutover platform.sock");
    let library_2 = Library::new(plat_2.clone(), WORKSPACE_ID);
    let reps_after_suppress = library_2
        .query(
            ItemQuery {
                scope: ItemQueryScope::Children {
                    parent: art_id.clone(),
                    relation: ARTIFACT_FILE_RELATION.into(),
                },
                predicate: Default::default(),
                order: Vec::new(),
            },
            String::new(),
            8,
        )
        .await
        .expect("query artifact bindings after suppress")
        .entries;
    assert_eq!(reps_after_suppress.len(), 1);
    assert_eq!(reps_after_suppress[0].item.title, "excl-clip.mp4");

    // 4) Conflicting-ownership target (`p1-excl-orig` v3 claiming a DIFFERENT work/media owner)
    //    MUST be rejected cleanly BEFORE media read with ZERO publications!
    fs::write(&phase_file, b"conflict").expect("write conflict phase");
    let sub_before_conflict = mgmt_2
        .get_subscription(sub_key(&sub_id))
        .await
        .expect("get sub before conflict")
        .into_owned();
    let _ = mgmt_2
        .run_subscription_now(api::RunSubscriptionNowRequest {
            command_id: uuid(),
            key: Some(sub_key(&sub_id)).into(),
            expected_revision: sub_before_conflict.revision,
            ..Default::default()
        })
        .await
        .expect("trigger P1 #1 ownership conflict run");

    let conflict_run = wait_subscription_run_count(&mgmt_2, &sub_id, 3).await;
    assert_eq!(
        conflict_run.state, "failed",
        "P1 #1 conflicting-ownership run must fail cleanly: {conflict_run:?}"
    );
    assert_eq!(
        conflict_run.published, 0,
        "P1 #1 conflicting-ownership run must publish ZERO items"
    );
    assert_eq!(
        conflict_run.error.and_then(|e| e.as_known()),
        Some(api::TaskErrorCode::TASK_ERROR_CODE_ABORTED),
        "P1 #1 conflicting-ownership run must report Aborted: {conflict_run:?}"
    );
    assert_eq!(
        http_source
            .log_snapshot()
            .requests_for_path(&format!("/file/{P1_EXCL_ORIG_ID}"))
            .len(),
        1,
        "P1 #1: conflicting-ownership target MUST trigger ZERO new HTTP media reads"
    );
    let reps_after_conflict = library_2
        .query(
            ItemQuery {
                scope: ItemQueryScope::Children {
                    parent: art_id,
                    relation: ARTIFACT_FILE_RELATION.into(),
                },
                predicate: Default::default(),
                order: Vec::new(),
            },
            String::new(),
            8,
        )
        .await
        .expect("query artifact bindings after conflict")
        .entries;
    assert_eq!(reps_after_conflict.len(), 1);
    assert_eq!(reps_after_conflict[0].item.title, "excl-clip.mp4");

    // Disable subscription so background polls never churn later scenarios.
    let _ = mgmt_2
        .set_subscription_enabled(api::SetSubscriptionEnabledRequest {
            command_id: uuid(),
            key: Some(sub_key(&sub_id)).into(),
            enabled: false,
            ..Default::default()
        })
        .await
        .expect("disable P1 #1 subscription");
    let _ = fs::remove_file(&phase_file);
    drop(mgmt_2);
    plat_2.close().await;
    // The conflicting-ownership run intentionally triggered a non-provider `JobError::Conflict`
    // which `Management::close_for_shutdown()` retains as a shutdown fault on this host instance.
    next_active.has_retained_fault = true;
    next_active
}

#[allow(clippy::too_many_arguments)]
async fn verify_p1_4_mid_transfer_disconnect_and_verified_offset_resume(
    env: &IsolatedEnv,
    store: &Arc<Store>,
    cas_root: &Path,
    http_source: &LocalHttpSource,
    fail_once_dir: &Path,
    node_id: &str,
    sup_client: &mut WorkerSupervisorClient,
    active_slot: &str,
) -> u64 {
    let resume_path = format!("/file/{P1_RESUME_FILE_ID}");
    // Interrupt after 4 full 256 KiB weft-ingest blocks + 13,337 unverified tail bytes (>= 2 blocks).
    let expected_verified_blocks: u64 = 4;
    let expected_verified_offset = expected_verified_blocks * (CHUNK_SIZE as u64);
    let cut_at_bytes = expected_verified_offset + 13_337;
    let abort_marker = fail_once_dir.join(format!("{P1_RESUME_FILE_ID}.abort_after"));
    fs::write(&abort_marker, cut_at_bytes.to_string()).expect("write abort_after marker");

    let mgmt = rpc::connect(&env.slots_dir.join(active_slot).join("management.sock"))
        .await
        .expect("connect management.sock for P1 #4");

    // 1) Run attempt 1: detached TransferWorker streams >= 4 blocks + tail, then drops HTTP stream!
    let cmd_resume = submit_and_start_anonymous_file_job(
        &mgmt,
        node_id,
        P1_RESUME_FILE_ID,
        "p1-resume-file.bin",
        P1_RESUME_FILE_BYTES,
    )
    .await;
    let resume_key = JobKey {
        namespace: "trove".into(),
        command_id: cmd_resume.clone(),
    };
    let failed_job = wait_job_state(store, &resume_key, JobState::Failed).await;
    assert_eq!(failed_job.attempt, 1);
    assert_eq!(failed_job.published_files, 0);
    wait_supervisor_idle(sup_client).await;

    // 2) Verify `.part` & `.chunks` are preserved on disk with exact verified block digests!
    let root_target = failed_job
        .root_target
        .clone()
        .expect("resume job root_target");
    let target_snap = JobStore::new(store)
        .target(&resume_key, &root_target)
        .await
        .expect("query failed resume target");
    let stage_name = target_snap
        .stage_name
        .clone()
        .expect("P1 #4: stage_name must be preserved in PG after transient disconnect");
    let stage_part = env.data_root.join("staging").join(&stage_name);
    let stage_chunks = stage_part.with_extension("chunks");
    assert!(
        stage_part.is_file(),
        "P1 #4: .part must be preserved on disk at {}",
        stage_part.display()
    );
    assert!(
        stage_chunks.is_file(),
        "P1 #4: .chunks must be preserved on disk at {}",
        stage_chunks.display()
    );
    let part_len = fs::metadata(&stage_part)
        .expect("stat preserved .part")
        .len();
    let chunks_len = fs::metadata(&stage_chunks)
        .expect("stat preserved .chunks")
        .len();
    assert!(
        part_len >= expected_verified_offset,
        "P1 #4: preserved .part len {part_len} < verified offset {expected_verified_offset}"
    );
    assert_eq!(
        chunks_len,
        (1 + expected_verified_blocks) * 32,
        "P1 #4: preserved .chunks must contain header + {expected_verified_blocks} block hashes"
    );

    let reqs_after_fail = http_source.log_snapshot().requests_for_path(&resume_path);
    assert_eq!(
        reqs_after_fail.len(),
        1,
        "P1 #4: expected 1 initial HTTP request before retry: {reqs_after_fail:?}"
    );
    assert_eq!(reqs_after_fail[0].first_offset, 0);
    assert!(!reqs_after_fail[0].completed);

    // 3) Clear disconnect fault and retry the EXACT SAME command_id!
    fs::remove_file(&abort_marker).expect("remove abort_after marker");
    let retried = mgmt
        .start_job(api::Start {
            command_id: cmd_resume.clone(),
            anonymous: true,
            return_on_admission: false,
            route: Some(direct_route()).into(),
            ..Default::default()
        })
        .await
        .expect("P1 #4: retry same resume command")
        .into_owned();
    assert_eq!(retried.state, "completed", "P1 #4 retry job: {retried:?}");
    wait_supervisor_idle(sup_client).await;

    let completed_job = JobStore::new(store)
        .query(&resume_key)
        .await
        .expect("query completed resume job")
        .into_full()
        .expect("full completed resume job");
    assert_eq!(completed_job.state, JobState::Completed);
    assert_eq!(completed_job.attempt, 2);
    assert_eq!(completed_job.published_files, 1);
    assert_eq!(completed_job.published_bytes, P1_RESUME_FILE_BYTES);

    // 4) Verify second HTTP request carried exact `Range: bytes=<verified_offset>-<end>`
    //    with ZERO bytes re-read before `verified_offset`!
    let reqs_final = http_source.log_snapshot().requests_for_path(&resume_path);
    assert_eq!(
        reqs_final.len(),
        2,
        "P1 #4: expected exact 2 HTTP requests (initial + Range resume): {reqs_final:?}"
    );
    let resume_req = &reqs_final[1];
    let expected_range = format!(
        "bytes={expected_verified_offset}-{}",
        P1_RESUME_FILE_BYTES - 1
    );
    assert_eq!(
        resume_req.range_header.as_deref(),
        Some(expected_range.as_str()),
        "P1 #4: second HTTP request must carry exact verified Range header: {resume_req:?}"
    );
    assert_eq!(resume_req.first_offset, expected_verified_offset);
    assert!(resume_req.first_offset > 0);
    assert_eq!(
        resume_req.bytes_served,
        P1_RESUME_FILE_BYTES - expected_verified_offset
    );
    assert!(resume_req.completed);

    // 5) Verify final sealed CAS object matches EXACT full SHA-256 and BLAKE3!
    let (expected_sha256, expected_blake3) =
        expected_deterministic_hashes(RESUME_SEED, P1_RESUME_FILE_BYTES);
    let resume_cas_path = cas_object_path(cas_root, &expected_blake3);
    assert!(
        resume_cas_path.is_file(),
        "P1 #4: sealed CAS object must exist at {}",
        resume_cas_path.display()
    );
    let (cas_len, cas_sha256, cas_blake3) = stream_file_hashes(&resume_cas_path);
    assert_eq!(cas_len, P1_RESUME_FILE_BYTES);
    assert_eq!(cas_sha256, expected_sha256);
    assert_eq!(cas_blake3, expected_blake3);

    drop(mgmt);
    expected_verified_offset
}

#[allow(clippy::too_many_arguments)]
async fn verify_p1_5_post_cutover_429_cooldown_and_restart(
    env: &IsolatedEnv,
    store: &Arc<Store>,
    cas_root: &Path,
    current_exe: &Path,
    provider_wrapper: &Path,
    sup_sock: &Path,
    http_source: &LocalHttpSource,
    fail_once_dir: &Path,
    read_log_path: &Path,
    node_id: &str,
    sup_client: &mut WorkerSupervisorClient,
    post_429_gate: RouteGate,
    active: ActiveHostState,
) -> (ActiveHostState, i64) {
    let mgmt_a = rpc::connect(&env.slots_dir.join(&active.slot).join("management.sock"))
        .await
        .expect("connect management.sock for P1 #5 setup");

    // Dedicated account + 2 subscriptions on the SAME account.
    let acct_p1_5 = create_account_with_cred(
        &mgmt_a,
        "acct-post-cutover-429",
        "Post-Cutover 429 Account",
        "p15",
    )
    .await;
    let sub_main = ensure_sub(
        &mgmt_a,
        node_id,
        Some(&acct_p1_5),
        P1_POST_429_SUB_TARGET,
        "Post-Cutover 429 Main Sub",
        true,
        86_400,
    )
    .await;
    let sub_sibling = ensure_sub(
        &mgmt_a,
        node_id,
        Some(&acct_p1_5),
        P1_POST_429_SIBLING_SUB_TARGET,
        "Post-Cutover 429 Sibling Sub",
        true,
        86_400,
    )
    .await;

    // Start `sub_main` on Host A and wait deterministically until its detached TransferWorker
    // has streamed 64 KiB and is parked at `post_429_gate`.
    let _ = mgmt_a
        .run_subscription_now(api::RunSubscriptionNowRequest {
            command_id: uuid(),
            key: Some(sub_key(&sub_main.key.item_id)).into(),
            expected_revision: sub_main.revision,
            ..Default::default()
        })
        .await
        .expect("trigger P1 #5 main sub on Host A");
    wait_source_sent(
        http_source,
        &format!("/file/{P1_POST_429_FILE_ID}"),
        &post_429_gate,
        64 * 1024,
        "p1-post-429-file 64 KiB",
    )
    .await;

    // Stage 2 P0 #1: While the detached transfer is live on Host A, verify ZERO `.spec.json`
    // credential files exist anywhere under `data_root` AND worker uses `--spec-stdin`!
    assert_no_spec_json_files(&env.data_root);
    let live_429_workers = sup_client
        .status()
        .await
        .expect("supervisor status")
        .transfers;
    assert_eq!(live_429_workers.len(), 1);
    assert_worker_uses_spec_stdin(live_429_workers[0].pid, &live_429_workers[0].transfer_id);
    drop(mgmt_a);

    // Cut over Host A -> Host B FIRST while `sub_main` is in-flight (ZERO 429 yet)!
    let next_slot = other_slot(&active.slot);
    let host_b = cutover_rolling_host(
        env,
        current_exe,
        sup_sock,
        active,
        next_slot,
        "sha256:matrix-p1-5-host-b",
    )
    .await;
    assert_no_spec_json_files(&env.data_root);

    // Assert NO ProviderHold exists yet for `acct_p1_5` right after cutover!
    assert!(
        read_provider_hold_until(store.connection(), WORKSPACE_ID, PROVIDER_ID, &acct_p1_5)
            .await
            .is_none(),
        "P1 #5: ProviderHold must NOT exist before post-cutover 429 fires"
    );

    // Stage 2 P1 #11: NOW trigger 429 with MULTIPLE `retry-after` trailers (`"0"` FIRST,
    // then `"180"`) + `REQUEST_CAPACITY_DETAIL` on the adopted subscription on Host B!
    // Must preserve the longer `180s` hold instead of truncating to the first `0` value!
    let marker_429 = fail_once_dir.join(format!("{P1_POST_429_FILE_ID}.429"));
    fs::write(&marker_429, b"0,180")
        .expect("plant post-cutover multi-value Retry-After 429 marker");
    post_429_gate.release_all();

    let mgmt_b = rpc::connect(&env.slots_dir.join(&host_b.slot).join("management.sock"))
        .await
        .expect("connect Host B management.sock for P1 #5");
    let settled = wait_subscription_run_count(&mgmt_b, &sub_main.key.item_id, 1).await;
    assert_eq!(
        settled.state, "failed",
        "P1 #5: adopted subscription must settle to failed on 429: {settled:?}"
    );
    assert_eq!(
        settled.error.and_then(|e| e.as_known()),
        Some(api::TaskErrorCode::TASK_ERROR_CODE_RESOURCE_EXHAUSTED),
        "P1 #5: adopted 429 failure must preserve ResourceExhausted: {settled:?}"
    );
    wait_supervisor_idle(sup_client).await;

    // Verify ProviderHold is durably persisted in PG with >= 120s future deadline
    // (proving multi-value `Retry-After: 0` + `180` preserved the longer 180s hold)!
    let now_ms = current_epoch_ms();
    let hold_until_ms =
        read_provider_hold_until(store.connection(), WORKSPACE_ID, PROVIDER_ID, &acct_p1_5)
            .await
            .expect("P1 #5 / P1 #11: post-cutover 429 must persist ProviderHold in PG");
    assert!(
        hold_until_ms >= now_ms + 120_000,
        "P1 #11: multi-value Retry-After (0, 180) must preserve >= 120s ProviderHold, got {}ms",
        hold_until_ms - now_ms
    );

    // Sibling subscription on the SAME account MUST be deferred with 0 runs!
    let deferred_before_restart = mgmt_b
        .run_subscription_now(api::RunSubscriptionNowRequest {
            command_id: uuid(),
            key: Some(sub_key(&sub_sibling.key.item_id)).into(),
            expected_revision: sub_sibling.revision,
            ..Default::default()
        })
        .await
        .expect("trigger sibling under post-cutover 429 hold")
        .into_owned();
    assert_eq!(
        deferred_before_restart.status, "deferred",
        "P1 #5: sibling on same account must be deferred: {deferred_before_restart:?}"
    );
    let sibling_runs_before = mgmt_b
        .list_subscription_runs(api::SubscriptionHistoryRequest {
            key: Some(sub_key(&sub_sibling.key.item_id)).into(),
            limit: 10,
            ..Default::default()
        })
        .await
        .expect("list sibling runs before restart")
        .into_owned();
    assert!(
        sibling_runs_before.runs.is_empty(),
        "P1 #5: deferred sibling must execute 0 runs before restart"
    );

    // Restart Host B cleanly and verify ProviderHold + sibling deferral persist!
    let restarted_slot = host_b.slot.clone();
    drop(mgmt_b);
    let _ = env
        .rollout_cli(
            Some(&env.slot_platform_socket(&restarted_slot)),
            &["host-demote"],
            true,
        )
        .await;
    host_b.child.stop_graceful(WAIT).await;

    let (host_b_restarted, _) = env
        .spawn_test_rolling_host(
            current_exe,
            &restarted_slot,
            false,
            "sha256:matrix-p1-5-host-b-restarted",
            Some(sup_sock),
        )
        .await;
    let st_restarted = env.host_status(&restarted_slot).await;
    assert_eq!(st_restarted.role, "active");
    assert_eq!(st_restarted.writer_epoch, host_b.epoch + 1);

    let hold_after_restart_ms =
        read_provider_hold_until(store.connection(), WORKSPACE_ID, PROVIDER_ID, &acct_p1_5)
            .await
            .expect("P1 #5: ProviderHold must survive Host B restart");
    assert!(
        hold_after_restart_ms >= hold_until_ms,
        "P1 #5: ProviderHold deadline must not shrink across restart"
    );

    let mgmt_restarted = rpc::connect(&env.slots_dir.join(&restarted_slot).join("management.sock"))
        .await
        .expect("connect restarted Host B management.sock");
    let deferred_after_restart = mgmt_restarted
        .run_subscription_now(api::RunSubscriptionNowRequest {
            command_id: uuid(),
            key: Some(sub_key(&sub_sibling.key.item_id)).into(),
            expected_revision: sub_sibling.revision,
            ..Default::default()
        })
        .await
        .expect("trigger sibling after Host B restart")
        .into_owned();
    assert_eq!(
        deferred_after_restart.status, "deferred",
        "P1 #5: sibling must stay deferred after Host B restart: {deferred_after_restart:?}"
    );
    let sibling_runs_after = mgmt_restarted
        .list_subscription_runs(api::SubscriptionHistoryRequest {
            key: Some(sub_key(&sub_sibling.key.item_id)).into(),
            limit: 10,
            ..Default::default()
        })
        .await
        .expect("list sibling runs after restart")
        .into_owned();
    assert!(
        sibling_runs_after.runs.is_empty(),
        "P1 #5: deferred sibling must still have 0 runs after Host B restart"
    );

    // Stage 2 P1 #10: Prove `DataCallPolicy` account hold blocks a detached `TransferWorker`
    // Read via live `PolicyBridge` BEFORE provider fetch (0 provider reads, 0 HTTP requests)!
    let count_provider_reads_for = |target: &str| -> usize {
        fs::read_to_string(read_log_path)
            .unwrap_or_default()
            .lines()
            .filter(|l| l.trim() == target)
            .count()
    };
    let held_http_path = format!("/file/{P1_HELD_READ_FILE_ID}");
    assert_eq!(count_provider_reads_for(P1_HELD_READ_FILE_ID), 0);
    assert_eq!(
        http_source
            .log_snapshot()
            .requests_for_path(&held_http_path)
            .len(),
        0
    );

    let held_xfer_id = format!("xfer-p1-10-held-{}", uuid());
    let mut held_spec = build_read_transfer_spec(
        &held_xfer_id,
        &uuid(),
        "p1-10-held-worker",
        None,
        &env.data_root,
        cas_root,
        provider_wrapper,
        &http_source.base_url(),
        &held_http_path,
        P1_HELD_READ_FILE_ID,
        P1_HELD_READ_FILE_BYTES,
        st_restarted.writer_epoch,
        Some(acct_p1_5.clone()),
        None,
        "file",
    );
    held_spec.policy_bridge_socket = Some(env.data_root.join("policy-bridge.sock"));
    held_spec.policy_slots_dir = Some(env.slots_dir.clone());
    if let TransferPluginEndpoint::Executable {
        env: plugin_env, ..
    } = &mut held_spec.plugin
    {
        plugin_env.insert(
            "ROLLING_READ_LOG".into(),
            read_log_path.to_string_lossy().into_owned(),
        );
    }
    let held_manifest = held_spec.manifest_path();
    let _ = sup_client
        .spawn_transfer(held_spec)
        .await
        .expect("spawn detached TransferWorker against held account");
    wait_supervisor_idle(sup_client).await;
    assert_no_spec_json_files(&env.data_root);

    let held_state: TransferState = serde_json::from_slice(
        &fs::read(&held_manifest).expect("read P1 #10 denied transfer manifest"),
    )
    .expect("parse P1 #10 denied transfer manifest");
    assert_eq!(
        held_state.state,
        TransferPhase::Failed,
        "P1 #10: detached Read under active account hold must fail immediately: {held_state:?}"
    );
    assert_eq!(
        held_state.error_code.as_deref(),
        Some("resource_exhausted"),
        "P1 #10: PolicyBridge account hold denial must surface resource_exhausted: {held_state:?}"
    );
    assert!(
        !held_state.error_retry_after.is_empty(),
        "P1 #10: PolicyBridge account hold denial must propagate retry-after: {held_state:?}"
    );
    assert_eq!(
        count_provider_reads_for(P1_HELD_READ_FILE_ID),
        0,
        "P1 #10: detached Read under active account hold MUST be blocked BEFORE provider fetch!"
    );
    assert_eq!(
        http_source
            .log_snapshot()
            .requests_for_path(&held_http_path)
            .len(),
        0,
        "P1 #10: origin HTTP server MUST receive 0 requests for held detached Read!"
    );
    let _ = fs::remove_file(&held_manifest);

    // Stage 2 P1 #10 (stale-epoch check): A stale-epoch detached worker MUST be fenced by
    // `PolicyBridge` BEFORE provider fetch too!
    let stale_xfer_id = format!("xfer-p1-10-stale-{}", uuid());
    let mut stale_spec = build_read_transfer_spec(
        &stale_xfer_id,
        &uuid(),
        "p1-10-stale-worker",
        None,
        &env.data_root,
        cas_root,
        provider_wrapper,
        &http_source.base_url(),
        &held_http_path,
        P1_HELD_READ_FILE_ID,
        P1_HELD_READ_FILE_BYTES,
        st_restarted.writer_epoch.saturating_sub(1),
        None,
        None,
        "file",
    );
    stale_spec.policy_bridge_socket = Some(env.data_root.join("policy-bridge.sock"));
    stale_spec.policy_slots_dir = Some(env.slots_dir.clone());
    if let TransferPluginEndpoint::Executable {
        env: plugin_env, ..
    } = &mut stale_spec.plugin
    {
        plugin_env.insert(
            "ROLLING_READ_LOG".into(),
            read_log_path.to_string_lossy().into_owned(),
        );
    }
    let stale_manifest = stale_spec.manifest_path();
    let _ = sup_client
        .spawn_transfer(stale_spec)
        .await
        .expect("spawn stale-epoch detached TransferWorker");
    wait_supervisor_idle(sup_client).await;
    let stale_state: TransferState = serde_json::from_slice(
        &fs::read(&stale_manifest).expect("read stale-epoch fenced transfer manifest"),
    )
    .expect("parse stale-epoch fenced transfer manifest");
    assert_eq!(stale_state.state, TransferPhase::Failed);
    assert_eq!(
        stale_state.error_code.as_deref(),
        Some("fenced"),
        "P1 #10: stale-epoch PolicyBridge AdmitRead must fail closed with fenced: {stale_state:?}"
    );
    assert_eq!(count_provider_reads_for(P1_HELD_READ_FILE_ID), 0);
    assert_eq!(
        http_source
            .log_snapshot()
            .requests_for_path(&held_http_path)
            .len(),
        0
    );
    let _ = fs::remove_file(&stale_manifest);

    // Disable both P1 #5 subscriptions so background scheduler remains quiet.
    for id in [&sub_main.key.item_id, &sub_sibling.key.item_id] {
        let _ = mgmt_restarted
            .set_subscription_enabled(api::SetSubscriptionEnabledRequest {
                command_id: uuid(),
                key: Some(sub_key(id)).into(),
                enabled: false,
                ..Default::default()
            })
            .await
            .expect("disable P1 #5 sub");
    }
    let _ = fs::remove_file(&marker_429);
    drop(mgmt_restarted);

    (
        ActiveHostState {
            child: host_b_restarted,
            slot: restarted_slot,
            epoch: st_restarted.writer_epoch,
            instance_id: st_restarted.instance_id,
            has_retained_fault: false,
        },
        hold_after_restart_ms,
    )
}

/// Stage 2 P1 #5: Prove that a non-fenced failure inside `handoff_prepare` (AFTER
/// `management.prepare_handoff_for_host` detached a live `TransferWorker` and storage was
/// temporarily fenced ReadOnly) triggers `unwind_failed_handoff_prepare`, restores Active
/// ownership, re-attaches & adopts the surviving transfer, and completes + publishes it ONCE
/// instead of stranding it!
#[allow(clippy::too_many_arguments)]
async fn verify_stage2_failed_handoff_prepare_unwind_completes_transfer(
    env: &IsolatedEnv,
    store: &Arc<Store>,
    cas_root: &Path,
    current_exe: &Path,
    sup_sock: &Path,
    http_source: &LocalHttpSource,
    fail_once_dir: &Path,
    node_id: &str,
    sup_client: &mut WorkerSupervisorClient,
    unwind_gate: RouteGate,
    active: ActiveHostState,
) -> ActiveHostState {
    let slot = active.slot.clone();
    let _ = env
        .rollout_cli(
            Some(&env.slot_platform_socket(&slot)),
            &["host-demote"],
            true,
        )
        .await;
    active.child.stop_graceful(WAIT).await;

    let fail_marker = fail_once_dir.join("fail-handoff-prepare-once.flag");
    let fail_marker_str = fail_marker.to_string_lossy().into_owned();
    let (host, _) = env
        .spawn_test_rolling_host_with_extra_env(
            current_exe,
            &slot,
            false,
            "sha256:matrix-p1-5-unwind-host",
            Some(sup_sock),
            5,
            &[(
                "TROVE_TEST_FAIL_HANDOFF_PREPARE_ONCE_FILE",
                fail_marker_str.as_str(),
            )],
        )
        .await;
    let st_before = env.host_status(&slot).await;
    assert_eq!(st_before.role, "active");
    assert!(st_before.holds_root_lock);
    let host_epoch = st_before.writer_epoch;

    let mgmt = rpc::connect(&env.slots_dir.join(&slot).join("management.sock"))
        .await
        .expect("connect management.sock for P1 #5 unwind");
    let source_id = uuid();
    mgmt.mutate(api::Mutation {
        command_id: uuid(),
        expected_revision: 0,
        record: Some(api::Record {
            value: Some(record::Value::Source(Box::new(api::Source {
                id: source_id.clone(),
                workspace_id: WORKSPACE_ID.into(),
                provider: PROVIDER_ID.into(),
                remote_id: P1_UNWIND_FILE_ID.into(),
                execution_node_id: node_id.to_owned(),
                label: "P1 #5 Unwind Source".into(),
                entry_name: "p1-unwind-file.bin".into(),
                enabled: true,
                ..Default::default()
            }))),
            ..Default::default()
        })
        .into(),
        ..Default::default()
    })
    .await
    .expect("register P1 #5 unwind source");

    let cmd_unwind = uuid();
    mgmt.submit_job(api::Submit {
        start: Some(false),
        command_id: cmd_unwind.clone(),
        source_id,
        artifact: PROVIDER_ARTIFACT_V1.into(),
        max_file_bytes: P1_UNWIND_FILE_BYTES,
        ..Default::default()
    })
    .await
    .expect("submit P1 #5 unwind job");
    mgmt.start_job(api::Start {
        command_id: cmd_unwind.clone(),
        account_id: None,
        anonymous: true,
        return_on_admission: true,
        route: Some(api::RouteChoice {
            selection: Some(api::route_choice::Selection::Direct(true)),
            ..Default::default()
        })
        .into(),
        ..Default::default()
    })
    .await
    .expect("start P1 #5 unwind job");

    let spawned = wait_supervisor_transfer_for_command(sup_client, &cmd_unwind).await;
    let worker_pid = spawned.pid;
    let mut xfer = connect_transfer_with_retry(&spawned.socket_path).await;
    let unwind_path = format!("/file/{P1_UNWIND_FILE_ID}");
    wait_source_sent(
        http_source,
        &unwind_path,
        &unwind_gate,
        256 * 1024,
        "p1-unwind-file 50%",
    )
    .await;
    let _ = wait_transfer_bytes(&mut xfer, 256 * 1024).await;
    assert_no_spec_json_files(&env.data_root);
    assert_worker_uses_spec_stdin(worker_pid, &spawned.transfer_id);

    // Arm one-shot non-fenced failure inside `handoff_prepare`'s `prepare_tail`
    // (AFTER `management.prepare_handoff_for_host` detaches the running transfer AND
    // `fence_all_readonly()` fences storage!) and invoke `host-handoff-prepare`.
    fs::write(&fail_marker, b"1").expect("arm one-shot handoff_prepare failure marker");
    let _ = env
        .rollout_cli(
            Some(&env.slot_platform_socket(&slot)),
            &["host-handoff-prepare", "30000"],
            false,
        )
        .await;
    assert!(
        !fail_marker.exists(),
        "P1 #5: one-shot handoff_prepare fault marker must have been consumed"
    );

    // Host MUST have unwound cleanly back to Active with root lock held, same writer epoch,
    // and adopted_transfers >= 1 reconciling the live detached worker!
    let st_unwound = env.host_status(&slot).await;
    assert_eq!(
        st_unwound.role, "active",
        "P1 #5: failed handoff_prepare must unwind back to Active role: {st_unwound:?}"
    );
    assert!(
        st_unwound.holds_root_lock,
        "P1 #5: unwound host must still hold exclusive host.lock"
    );
    assert_eq!(
        st_unwound.writer_epoch, host_epoch,
        "P1 #5: unwound host must retain its writer_epoch"
    );
    assert!(
        st_unwound.adopted_transfers >= 1,
        "P1 #5: unwound host must reconcile & adopt the in-flight detached transfer: {st_unwound:?}"
    );
    assert!(
        is_pid_alive(worker_pid),
        "P1 #5: detached TransferWorker must survive failed handoff_prepare unwind"
    );
    let st_xfer = xfer.status().await.expect("unwind transfer status");
    assert_eq!(st_xfer.worker_pid, worker_pid);
    assert_eq!(st_xfer.state, TransferPhase::Running);
    drop(xfer);

    // Release gate -> the unwound host MUST complete & publish the detached transfer ONCE
    // (NOT strand it in PG/staging)!
    unwind_gate.release_all();
    wait_source_completed(
        http_source,
        &unwind_path,
        &unwind_gate,
        "p1-unwind complete",
    )
    .await;
    wait_supervisor_idle(sup_client).await;

    let job_key = JobKey {
        namespace: "trove".into(),
        command_id: cmd_unwind,
    };
    let settled = tokio::time::timeout(WAIT, async {
        loop {
            if let Ok(found) = JobStore::new(store).query(&job_key).await
                && let Ok(full) = found.into_full()
                && matches!(full.state, JobState::Completed | JobState::Failed)
            {
                return full;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("P1 #5: detached transfer must complete after handoff_prepare unwind (not stranded!)");
    assert_eq!(
        settled.state,
        JobState::Completed,
        "P1 #5: unwound detached transfer must complete cleanly: {settled:?}"
    );
    assert_eq!(settled.published_files, 1);
    assert_eq!(settled.published_bytes, P1_UNWIND_FILE_BYTES);

    // Exact 1 HTTP GET (never restarted!) and exact CAS SHA-256 + BLAKE3 match!
    let snap = http_source.log_snapshot();
    let reqs = snap.requests_for_path(&unwind_path);
    assert_eq!(
        reqs.len(),
        1,
        "P1 #5: unwound transfer must finish over its original single HTTP GET: {reqs:?}"
    );
    assert!(reqs[0].completed);
    let expected_sha = reqs[0].sha256.as_ref().expect("unwind sha256");
    let expected_b3 = reqs[0].blake3.as_ref().expect("unwind blake3");
    let cas_path = cas_object_path(cas_root, expected_b3);
    assert!(
        cas_path.is_file(),
        "missing CAS object for unwound transfer"
    );
    let (cas_len, cas_sha, cas_b3) = stream_file_hashes(&cas_path);
    assert_eq!(cas_len, P1_UNWIND_FILE_BYTES);
    assert_eq!(&cas_sha, expected_sha);
    assert_eq!(&cas_b3, expected_b3);
    assert_no_spec_json_files(&env.data_root);
    drop(mgmt);

    ActiveHostState {
        child: host,
        slot,
        epoch: st_unwound.writer_epoch,
        instance_id: st_unwound.instance_id,
        has_retained_fault: false,
    }
}

#[allow(clippy::too_many_arguments)]
async fn verify_p1_6_secondary_takeover_crash_between_pg_and_update_lease(
    env: &IsolatedEnv,
    store: &Arc<Store>,
    cas_root: &Path,
    current_exe: &Path,
    sup_sock: &Path,
    http_source: &LocalHttpSource,
    node_id: &str,
    sup_client: &mut WorkerSupervisorClient,
    secondary_gate: RouteGate,
    active: ActiveHostState,
) -> ActiveHostState {
    let sec_path = format!("/file/{P1_SECONDARY_TAKEOVER_ID}");
    let host_a_slot = active.slot.clone();
    let host_b_slot = other_slot(&host_a_slot);
    let host_a_pid = active.child.pid();

    let mgmt_a = rpc::connect(&env.slots_dir.join(&host_a_slot).join("management.sock"))
        .await
        .expect("connect Host A management.sock for P1 #6");

    // 1) Spawn a live TransferWorker under Host A (`attempt = 1`) and hold at 256 KiB.
    let cmd_sec = submit_and_start_anonymous_file_job(
        &mgmt_a,
        node_id,
        P1_SECONDARY_TAKEOVER_ID,
        "p1-secondary-takeover.bin",
        P1_SECONDARY_TAKEOVER_BYTES,
    )
    .await;
    let spawned_sec = wait_supervisor_transfer_for_command(sup_client, &cmd_sec).await;
    let sec_worker_pid = spawned_sec.pid;
    let mut sec_client = connect_transfer_with_retry(&spawned_sec.socket_path).await;
    wait_source_sent(
        http_source,
        &sec_path,
        &secondary_gate,
        256 * 1024,
        "secondary-takeover 256 KiB",
    )
    .await;
    let state_before = wait_transfer_bytes(&mut sec_client, 256 * 1024).await;
    assert_eq!(state_before.worker_pid, sec_worker_pid);
    assert_eq!(state_before.attempt, 1);
    assert_eq!(state_before.state, TransferPhase::Running);
    let orig_claim_token = state_before
        .claim_token
        .clone()
        .expect("original worker claim_token");
    drop(mgmt_a);

    // 2) Host A prepares for handoff (demotes, releases host.lock, stays alive for rollback!).
    let prep_a = env
        .rollout_cli(
            Some(&env.slot_platform_socket(&host_a_slot)),
            &["host-handoff-prepare", "30000"],
            true,
        )
        .await;
    assert_eq!(prep_a["role"], "demoted");
    assert_eq!(prep_a["holds_root_lock"], false);

    // Boot Standby Host B so we have a real candidate process to SIGKILL on simulated crash.
    let (host_b_crashed, _) = env
        .spawn_test_rolling_host(
            current_exe,
            host_b_slot,
            true,
            "sha256:matrix-p1-6-crashed-host-b",
            Some(sup_sock),
        )
        .await;
    let host_b_crashed_pid = host_b_crashed.pid();
    let crashed_holder = "p1-6-crashed-host-b-mid-adopt";

    // 3) Simulate Host B crashing BETWEEN PG lease rotation (`adopt_lease_for_handoff`) and
    //    `TransferWorker::update_lease`!
    let epoch_crashed_b = store
        .promote_writer_epoch_from(
            Some(active.epoch as i64),
            Some(&active.instance_id),
            crashed_holder,
        )
        .await
        .expect("advance PG epoch to crashed Host B") as u64;
    assert_eq!(epoch_crashed_b, active.epoch + 1);
    FileStore::open(cas_root)
        .expect("open CAS for simulated crash")
        .advance_writer_epoch(Some(active.epoch), epoch_crashed_b, crashed_holder)
        .expect("advance CAS epoch to crashed Host B");

    let sec_job_key = JobKey {
        namespace: "trove".into(),
        command_id: cmd_sec.clone(),
    };
    let rotated_claim_b = JobStore::new(store)
        .adopt_lease_for_handoff(
            &sec_job_key,
            &HandoffClaimExpectation {
                attempt: 1,
                worker_id: state_before.claim_worker_id.clone(),
                claim_token: Some(orig_claim_token.clone()),
            },
            crashed_holder,
            60_000,
        )
        .await
        .expect("PG adopt_lease_for_handoff for crashed Host B");
    let crashed_token_b = rotated_claim_b.lease_proof().token;
    assert_ne!(crashed_token_b, orig_claim_token);

    // Deliberately DO NOT call `sec_client.update_lease(...)`!
    // Verify the live worker still holds the OLD claim_token from Host A.
    let state_unupdated = sec_client.status().await.expect("worker status pre-crash");
    assert_eq!(
        state_unupdated.claim_token.as_deref(),
        Some(orig_claim_token.as_str())
    );

    // Kill/fence Host B!
    store.set_writer_fence(WriterFence::ReadOnly);
    host_b_crashed.kill_hard().await;
    assert!(!is_pid_alive(host_b_crashed_pid));

    // 4) Re-promote Host A! Host A's `adopt_job_leases_for_transfers` MUST hit
    //    `reclaim_interrupted_handoff_lease`, rotate PG + update worker lease, and resume
    //    the original transfer!
    let epoch_crashed_b_str = epoch_crashed_b.to_string();
    let promoted_a = env
        .rollout_cli(
            Some(&env.slot_platform_socket(&host_a_slot)),
            &[
                "host-promote",
                "--expected-prev-epoch",
                &epoch_crashed_b_str,
                "--previous-holder-id",
                crashed_holder,
            ],
            true,
        )
        .await;
    let epoch_reclaimed = epoch_crashed_b + 1;
    assert_eq!(promoted_a["role"], "active");
    assert_eq!(promoted_a["pid"], host_a_pid);
    assert_eq!(promoted_a["writer_epoch"], epoch_reclaimed);
    assert!(
        promoted_a["adopted_transfers"].as_u64().unwrap_or(0) >= 1,
        "P1 #6: Host A must reclaim and adopt the interrupted worker: {promoted_a}"
    );
    let reclaimed_instance = promoted_a["instance_id"]
        .as_str()
        .expect("Host A instance_id")
        .to_owned();

    let state_reclaimed = sec_client
        .status()
        .await
        .expect("worker status after P1 #6 reclaim");
    assert_eq!(state_reclaimed.worker_pid, sec_worker_pid);
    assert_eq!(state_reclaimed.attempt, 1);
    assert_eq!(state_reclaimed.owner_epoch, epoch_reclaimed);
    assert_eq!(state_reclaimed.claim_worker_id, reclaimed_instance);
    assert_ne!(
        state_reclaimed.claim_token.as_deref(),
        Some(orig_claim_token.as_str())
    );
    assert_ne!(
        state_reclaimed.claim_token.as_deref(),
        Some(crashed_token_b.as_str())
    );
    assert_eq!(state_reclaimed.state, TransferPhase::Running);

    // 5) Release gate -> original transfer completes over 1 HTTP GET, settles ONCE with exact SHA-256!
    secondary_gate.release_all();
    wait_source_completed(
        http_source,
        &sec_path,
        &secondary_gate,
        "secondary-takeover complete",
    )
    .await;
    drop(sec_client);
    wait_supervisor_idle(sup_client).await;

    let completed = wait_job_state(store, &sec_job_key, JobState::Completed).await;
    assert_eq!(
        completed.attempt, 1,
        "P1 #6: must settle on original attempt=1"
    );
    assert_eq!(completed.published_files, 1);
    assert_eq!(completed.published_bytes, P1_SECONDARY_TAKEOVER_BYTES);

    let sec_reqs = http_source.log_snapshot().requests_for_path(&sec_path);
    assert_eq!(
        sec_reqs.len(),
        1,
        "P1 #6: original transfer must finish over 1 HTTP GET: {sec_reqs:?}"
    );
    assert!(sec_reqs[0].completed);
    let (expected_sha, expected_b3) =
        expected_deterministic_hashes(SECONDARY_TAKEOVER_SEED, P1_SECONDARY_TAKEOVER_BYTES);
    let sec_cas_path = cas_object_path(cas_root, &expected_b3);
    assert!(
        sec_cas_path.is_file(),
        "P1 #6: sealed CAS object must exist"
    );
    let (cas_len, cas_sha, cas_b3) = stream_file_hashes(&sec_cas_path);
    assert_eq!(cas_len, P1_SECONDARY_TAKEOVER_BYTES);
    assert_eq!(cas_sha, expected_sha);
    assert_eq!(cas_b3, expected_b3);

    ActiveHostState {
        child: active.child,
        slot: host_a_slot,
        epoch: epoch_reclaimed,
        instance_id: reclaimed_instance,
        has_retained_fault: active.has_retained_fault,
    }
}

async fn verify_p1_8_private_account_rpc_across_two_handoffs(
    env: &IsolatedEnv,
    current_exe: &Path,
    sup_sock: &Path,
    node_id: &str,
    host_1: ActiveHostState,
) -> ActiveHostState {
    let slot_1 = host_1.slot.clone();
    let slot_2 = other_slot(&slot_1);

    let mgmt_1 = rpc::connect(&env.slots_dir.join(&slot_1).join("management.sock"))
        .await
        .expect("connect slot_1 management.sock for P1 #8");

    // Start a real Ingress pointing at `slot_1` so `PrivateClient` exercises the full
    // TLS + `PeerService/Identify` + `AccountPrivateService` RPC stack across 2 handoffs.
    let (ingress, ingress_ep) = env.spawn_ingress(&slot_1).await;
    let tls_url = format!("https://{}", ingress_ep.listen);
    let peer = Client::peer(&tls_url, &env.tls_cert_string, TOKEN)
        .expect("connect TLS peer client via Ingress for P1 #8");

    let peer_id = format!("owner-{}", uuid());

    // Create (a) empty-credential account and (b) populated-credential account on Host 1 (`epoch N`).
    let acct_empty = create_account_only(&mgmt_1, "acct-p1-8-empty", "Private Empty Account").await;
    let acct_pop = create_account_only(&mgmt_1, "acct-p1-8-pop", "Private Populated Account").await;
    let cred_v1 =
        mgmt_1
            .put_credential(api::CredentialWrite {
                account_id: acct_pop.clone(),
                expected_revision: 0,
                context_json:
                    br#"{"version":1,"credentials":{"kind":"session","cookie":"sid=epoch-n"}}"#
                        .to_vec(),
                command_id: uuid(),
                ..Default::default()
            })
            .await
            .expect("put credential v1 on Host 1")
            .into_owned();

    let grant_empty = issue_private_grant_rpc(&mgmt_1, &acct_empty, &peer_id).await;
    let grant_pop = issue_private_grant_rpc(&mgmt_1, &acct_pop, &peer_id).await;

    let binding_empty =
        build_private_pair_binding(&acct_empty, "acct-p1-8-empty", node_id, &grant_empty);
    let binding_pop = build_private_pair_binding(&acct_pop, "acct-p1-8-pop", node_id, &grant_pop);

    // Epoch N: BOTH empty and populated AccountPrivateService RPCs succeed on Host 1!
    let priv_empty = PrivateClient::connect(&peer, binding_empty.clone())
        .await
        .expect("PrivateClient empty connect on Host 1");
    let empty_page_n = priv_empty
        .page(None, 16)
        .await
        .expect("empty PrivatePage at epoch N");
    assert!(empty_page_n.entries.is_empty());

    let priv_pop = PrivateClient::connect(&peer, binding_pop.clone())
        .await
        .expect("PrivateClient pop connect on Host 1");
    let pop_page_n = priv_pop
        .page(None, 16)
        .await
        .expect("populated PrivatePage at epoch N");
    assert_eq!(pop_page_n.entries.len(), 1);
    let ack_n = priv_pop
        .acknowledge(vec![PrivateAck {
            key: pop_page_n.entries[0].state.key.clone(),
            cursor: weft_account_private::PrivateCursor {
                epoch: pop_page_n.through.epoch.clone(),
                position: pop_page_n.entries[0].position,
            },
            digest: pop_page_n.entries[0].digest.clone(),
        }])
        .await
        .expect("populated PrivateAck at epoch N");
    assert_eq!(ack_n, vec![AckOutcome::Confirmed]);
    let status_n = private_ack_status_rpc(&mgmt_1, &acct_pop, &peer_id).await;
    assert_eq!(status_n.progress.status, PrivateSyncStatus::Synced);

    // =========================================================================
    // Handoff 1: epoch N -> N+1 (`slot_1` demotes [stays alive], `slot_2` promotes)
    // =========================================================================
    let demoted_1 = env
        .rollout_cli(
            Some(&env.slot_platform_socket(&slot_1)),
            &["host-demote"],
            true,
        )
        .await;
    assert_eq!(demoted_1["role"], "demoted");

    let (host_2_child, _) = env
        .spawn_test_rolling_host(
            current_exe,
            slot_2,
            true,
            "sha256:matrix-p1-8-handoff-1",
            Some(sup_sock),
        )
        .await;
    let epoch_n_str = host_1.epoch.to_string();
    let promoted_2 = env
        .rollout_cli(
            Some(&env.slot_platform_socket(slot_2)),
            &[
                "host-promote",
                "--expected-prev-epoch",
                &epoch_n_str,
                "--previous-holder-id",
                &host_1.instance_id,
            ],
            true,
        )
        .await;
    let epoch_n1 = host_1.epoch + 1;
    let host_2_instance = promoted_2["instance_id"]
        .as_str()
        .expect("host_2 instance_id")
        .to_owned();
    assert_eq!(promoted_2["writer_epoch"], epoch_n1);

    // BEFORE switching Ingress: Ingress still routes to DEMOTED Host 1, which MUST reject
    // BOTH private sync RPCs and credential writes!
    assert_eq!(
        priv_empty
            .page(None, 16)
            .await
            .err()
            .expect("demoted Host 1 empty page must fail")
            .code,
        weft_core::ErrorCode::FailedPrecondition
    );
    assert_eq!(
        priv_pop
            .page(None, 16)
            .await
            .err()
            .expect("demoted Host 1 pop page must fail")
            .code,
        weft_core::ErrorCode::FailedPrecondition
    );
    assert!(
        mgmt_1
            .put_credential(api::CredentialWrite {
                account_id: acct_pop.clone(),
                expected_revision: cred_v1.revision,
                context_json:
                    br#"{"version":1,"credentials":{"kind":"session","cookie":"sid=stale"}}"#
                        .to_vec(),
                command_id: uuid(),
                ..Default::default()
            })
            .await
            .is_err(),
        "demoted Host 1 must reject put_credential"
    );

    // Switch Ingress to active Host 2 (`slot_2`, epoch N+1): BOTH empty and populated
    // AccountPrivateService RPCs MUST advance cleanly!
    let sw_2 = env
        .rollout_cli(None, &["ingress-switch", slot_2, "--hold-ms", "5000"], true)
        .await;
    assert_eq!(sw_2["active_slot"], slot_2);

    let mgmt_2 = rpc::connect(&env.slots_dir.join(slot_2).join("management.sock"))
        .await
        .expect("connect slot_2 management.sock");
    let peer_2 = Client::peer(&tls_url, &env.tls_cert_string, TOKEN)
        .expect("connect TLS peer client to Host 2");
    let priv_2_empty = PrivateClient::connect(&peer_2, binding_empty.clone())
        .await
        .expect("PrivateClient empty connect on Host 2");
    assert!(
        priv_2_empty
            .page(None, 16)
            .await
            .expect("empty PrivatePage at epoch N+1")
            .entries
            .is_empty()
    );

    let cred_v2 = mgmt_2
        .put_credential(api::CredentialWrite {
            account_id: acct_pop.clone(),
            expected_revision: cred_v1.revision,
            context_json:
                br#"{"version":1,"credentials":{"kind":"session","cookie":"sid=epoch-n-plus-1"}}"#
                    .to_vec(),
            command_id: uuid(),
            ..Default::default()
        })
        .await
        .expect("put credential v2 on Host 2")
        .into_owned();
    let priv_2_pop = PrivateClient::connect(&peer_2, binding_pop.clone())
        .await
        .expect("PrivateClient pop connect on Host 2");
    let pop_page_n1 = priv_2_pop
        .page(Some(pop_page_n.through.clone()), 16)
        .await
        .expect("populated PrivatePage at epoch N+1");
    assert_eq!(pop_page_n1.entries.len(), 1);
    assert!(pop_page_n1.through.position > pop_page_n.through.position);
    let ack_n1 = priv_2_pop
        .acknowledge(vec![PrivateAck {
            key: pop_page_n1.entries[0].state.key.clone(),
            cursor: weft_account_private::PrivateCursor {
                epoch: pop_page_n1.through.epoch.clone(),
                position: pop_page_n1.entries[0].position,
            },
            digest: pop_page_n1.entries[0].digest.clone(),
        }])
        .await
        .expect("populated PrivateAck at epoch N+1");
    assert_eq!(ack_n1, vec![AckOutcome::Confirmed]);
    let status_n1 = private_ack_status_rpc(&mgmt_2, &acct_pop, &peer_id).await;
    assert_eq!(status_n1.progress.status, PrivateSyncStatus::Synced);

    // =========================================================================
    // Handoff 2: epoch N+1 -> N+2 (`slot_2` demotes [stays alive], `slot_1` re-promotes!)
    // =========================================================================
    let demoted_2 = env
        .rollout_cli(
            Some(&env.slot_platform_socket(slot_2)),
            &["host-demote"],
            true,
        )
        .await;
    assert_eq!(demoted_2["role"], "demoted");

    let epoch_n1_str = epoch_n1.to_string();
    let promoted_3 = env
        .rollout_cli(
            Some(&env.slot_platform_socket(&slot_1)),
            &[
                "host-promote",
                "--expected-prev-epoch",
                &epoch_n1_str,
                "--previous-holder-id",
                &host_2_instance,
            ],
            true,
        )
        .await;
    let epoch_n2 = epoch_n1 + 1;
    let host_1_re_instance = promoted_3["instance_id"]
        .as_str()
        .expect("host_1 instance_id")
        .to_owned();
    assert_eq!(promoted_3["writer_epoch"], epoch_n2);

    // BEFORE switching Ingress back: Ingress still routes to DEMOTED Host 2, which MUST reject
    // BOTH private sync RPCs and credential writes!
    assert_eq!(
        priv_2_empty
            .page(None, 16)
            .await
            .err()
            .expect("demoted Host 2 empty page must fail")
            .code,
        weft_core::ErrorCode::FailedPrecondition
    );
    assert_eq!(
        priv_2_pop
            .page(None, 16)
            .await
            .err()
            .expect("demoted Host 2 pop page must fail")
            .code,
        weft_core::ErrorCode::FailedPrecondition
    );
    assert!(
        mgmt_2
            .put_credential(api::CredentialWrite {
                account_id: acct_pop.clone(),
                expected_revision: cred_v2.revision,
                context_json:
                    br#"{"version":1,"credentials":{"kind":"session","cookie":"sid=stale-2"}}"#
                        .to_vec(),
                command_id: uuid(),
                ..Default::default()
            })
            .await
            .is_err(),
        "demoted Host 2 must reject put_credential"
    );

    // Switch Ingress back to re-promoted Host 1 (`slot_1`, epoch N+2): BOTH empty and
    // populated AccountPrivateService RPCs MUST advance cleanly!
    let sw_1 = env
        .rollout_cli(
            None,
            &["ingress-switch", &slot_1, "--hold-ms", "5000"],
            true,
        )
        .await;
    assert_eq!(sw_1["active_slot"], slot_1);

    let peer_3 = Client::peer(&tls_url, &env.tls_cert_string, TOKEN)
        .expect("connect TLS peer client to re-promoted Host 1");
    let priv_3_empty = PrivateClient::connect(&peer_3, binding_empty)
        .await
        .expect("PrivateClient empty connect at epoch N+2");
    assert!(
        priv_3_empty
            .page(None, 16)
            .await
            .expect("empty PrivatePage at epoch N+2")
            .entries
            .is_empty()
    );
    let _cred_v3 = mgmt_1
        .put_credential(api::CredentialWrite {
            account_id: acct_pop.clone(),
            expected_revision: cred_v2.revision,
            context_json:
                br#"{"version":1,"credentials":{"kind":"session","cookie":"sid=epoch-n-plus-2"}}"#
                    .to_vec(),
            command_id: uuid(),
            ..Default::default()
        })
        .await
        .expect("put credential v3 at epoch N+2")
        .into_owned();
    let priv_3_pop = PrivateClient::connect(&peer_3, binding_pop)
        .await
        .expect("PrivateClient pop connect at epoch N+2");
    let pop_page_n2 = priv_3_pop
        .page(Some(pop_page_n1.through.clone()), 16)
        .await
        .expect("populated PrivatePage at epoch N+2");
    assert_eq!(pop_page_n2.entries.len(), 1);
    assert!(pop_page_n2.through.position > pop_page_n1.through.position);
    let ack_n2 = priv_3_pop
        .acknowledge(vec![PrivateAck {
            key: pop_page_n2.entries[0].state.key.clone(),
            cursor: weft_account_private::PrivateCursor {
                epoch: pop_page_n2.through.epoch.clone(),
                position: pop_page_n2.entries[0].position,
            },
            digest: pop_page_n2.entries[0].digest.clone(),
        }])
        .await
        .expect("populated PrivateAck at epoch N+2");
    assert_eq!(ack_n2, vec![AckOutcome::Confirmed]);
    let status_n2 = private_ack_status_rpc(&mgmt_1, &acct_pop, &peer_id).await;
    assert_eq!(status_n2.progress.status, PrivateSyncStatus::Synced);

    drop(priv_3_empty);
    drop(priv_3_pop);
    peer_3.close().await;
    drop(priv_2_empty);
    drop(priv_2_pop);
    peer_2.close().await;
    drop(priv_empty);
    drop(priv_pop);
    peer.close().await;
    ingress.stop_graceful(WAIT).await;

    drop(mgmt_2);
    host_2_child.stop_graceful(WAIT).await;
    drop(mgmt_1);

    ActiveHostState {
        child: host_1.child,
        slot: slot_1,
        epoch: epoch_n2,
        instance_id: host_1_re_instance,
        has_retained_fault: host_1.has_retained_fault,
    }
}

async fn verify_p1_9_original_host_repromotion_reloads_disabled_direct(
    env: &IsolatedEnv,
    current_exe: &Path,
    sup_sock: &Path,
    host_a: ActiveHostState,
) -> ActiveHostState {
    let slot_a = host_a.slot.clone();
    let slot_b = other_slot(&slot_a);
    let orig_host_a_pid = host_a.child.pid();

    let mgmt_a = rpc::connect(&env.slots_dir.join(&slot_a).join("management.sock"))
        .await
        .expect("connect Host A management.sock for P1 #9");

    // 1) Host A active: stage synthetic route subscription (becomes active on next host activation)
    //    and confirm `direct_enabled == true` initially.
    mgmt_a
        .import_routes(api::RouteImport {
            subscription_id: "p1-9-sub".into(),
            url: "https://routes.invalid/p1-9-feed".into(),
            content: br#"proxies: [{name: p1-9-exit, type: trojan, server: exit.invalid, port: 443, password: synthetic}]"#
                .to_vec(),
            first_port: 18_101,
            ..Default::default()
        })
        .await
        .expect("import synthetic route node on Host A");
    let routes_a1 = tokio::time::timeout(WAIT, async {
        loop {
            let list = mgmt_a
                .list_routes(api::Empty::default())
                .await
                .expect("list routes on Host A")
                .into_owned();
            if !list.candidate_pending && !list.nodes.is_empty() {
                return list;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("P1 #9: imported route subscription must activate cleanly on Host A");
    assert!(
        routes_a1.direct_enabled,
        "P1 #9: direct_enabled must start true on Host A"
    );

    // 2) Demote Host A while keeping the EXACT SAME Host A OS process alive (`orig_host_a_pid`)!
    let demoted_a = env
        .rollout_cli(
            Some(&env.slot_platform_socket(&slot_a)),
            &["host-demote"],
            true,
        )
        .await;
    assert_eq!(demoted_a["role"], "demoted");
    assert_eq!(demoted_a["holds_root_lock"], false);

    // 3) Host B promotes and disables `direct` (`direct_enabled = false`) via route API!
    let (host_b, _) = env
        .spawn_test_rolling_host(
            current_exe,
            slot_b,
            true,
            "sha256:matrix-p1-9-host-b",
            Some(sup_sock),
        )
        .await;
    let epoch_a_str = host_a.epoch.to_string();
    let promoted_b = env
        .rollout_cli(
            Some(&env.slot_platform_socket(slot_b)),
            &[
                "host-promote",
                "--expected-prev-epoch",
                &epoch_a_str,
                "--previous-holder-id",
                &host_a.instance_id,
            ],
            true,
        )
        .await;
    let epoch_b = host_a.epoch + 1;
    let host_b_instance = promoted_b["instance_id"]
        .as_str()
        .expect("Host B instance_id")
        .to_owned();
    assert_eq!(promoted_b["writer_epoch"], epoch_b);

    let mgmt_b = rpc::connect(&env.slots_dir.join(slot_b).join("management.sock"))
        .await
        .expect("connect Host B management.sock for P1 #9");
    mgmt_b
        .enable_route(api::RouteEnable {
            node_id: "direct".into(),
            enabled: false,
            ..Default::default()
        })
        .await
        .expect("Host B disable direct route");
    let routes_b = mgmt_b
        .list_routes(api::Empty::default())
        .await
        .expect("list routes on Host B")
        .into_owned();
    assert!(
        !routes_b.direct_enabled,
        "P1 #9: Host B must commit direct_enabled = false"
    );
    let route_node_id = routes_b
        .nodes
        .first()
        .expect("P1 #9: Host B activation must promote imported route node into active catalog")
        .id
        .clone();

    // Demote and stop Host B cleanly.
    drop(mgmt_b);
    let _ = env
        .rollout_cli(
            Some(&env.slot_platform_socket(slot_b)),
            &["host-demote"],
            true,
        )
        .await;
    host_b.stop_graceful(WAIT).await;

    // 4) ORIGINAL Host A process re-promotes (EXACT SAME PID `orig_host_a_pid`!)!
    let epoch_b_str = epoch_b.to_string();
    let repromoted_a = env
        .rollout_cli(
            Some(&env.slot_platform_socket(&slot_a)),
            &[
                "host-promote",
                "--expected-prev-epoch",
                &epoch_b_str,
                "--previous-holder-id",
                &host_b_instance,
            ],
            true,
        )
        .await;
    let epoch_a2 = epoch_b + 1;
    assert_eq!(
        repromoted_a["pid"], orig_host_a_pid,
        "P1 #9: must re-promote the EXACT SAME original Host A PID"
    );
    assert_eq!(repromoted_a["role"], "active");
    assert_eq!(repromoted_a["writer_epoch"], epoch_a2);

    // Reloaded route catalog MUST already show `direct_enabled == false`!
    let routes_a2_before_pool = mgmt_a
        .list_routes(api::Empty::default())
        .await
        .expect("list routes on re-promoted Host A")
        .into_owned();
    assert!(
        !routes_a2_before_pool.direct_enabled,
        "P1 #9: re-promoted Host A must reload direct_enabled = false before edits"
    );

    // 5) Modify a route pool on re-promoted ORIGINAL Host A!
    let pool_id = "p1-9-pool-after-repromote";
    mgmt_a
        .put_route_pool(api::RoutePool {
            id: pool_id.into(),
            node_ids: vec![route_node_id.clone()],
            selected_node: route_node_id.clone(),
            ..Default::default()
        })
        .await
        .expect("put_route_pool on re-promoted original Host A");

    let routes_a2_after_pool = tokio::time::timeout(WAIT, async {
        loop {
            let list = mgmt_a
                .list_routes(api::Empty::default())
                .await
                .expect("list routes after pool modification")
                .into_owned();
            if !list.candidate_pending && list.pools.iter().any(|p| p.id == pool_id) {
                return list;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("P1 #9: modified route pool must activate cleanly on re-promoted Host A");
    assert!(
        !routes_a2_after_pool.direct_enabled,
        "P1 #9: modifying a route pool on re-promoted Host A MUST keep direct_enabled = false"
    );
    assert!(
        routes_a2_after_pool.pools.iter().any(|p| p.id == pool_id),
        "P1 #9: modified route pool must be active on re-promoted Host A"
    );

    // 6) Verify directly in PostgreSQL AND after full Host reopen!
    let pg_check_owner = Owner::open_existing(&env.database_url)
        .await
        .expect("open PG Owner to verify route catalog");
    let committed = weft_route::route_catalog(&pg_check_owner)
        .await
        .expect("read route_catalog from PG");
    assert!(
        !committed.active.direct_enabled,
        "P1 #9: PG active route catalog must keep direct_enabled = false"
    );
    assert!(
        committed.candidate.is_none(),
        "P1 #9: PG route catalog should have no stale pending candidate"
    );
    assert!(
        committed.active.pools.iter().any(|p| p.id == pool_id),
        "P1 #9: PG active route catalog must persist modified pool"
    );
    pg_check_owner.close().await.expect("close pg_check_owner");

    // Reopen fresh Host process on `slot_a` and verify `direct_enabled` remains `false`!
    drop(mgmt_a);
    let _ = env
        .rollout_cli(
            Some(&env.slot_platform_socket(&slot_a)),
            &["host-demote"],
            true,
        )
        .await;
    host_a.child.stop_graceful(WAIT).await;

    let (reopened_host, _) = env
        .spawn_test_rolling_host(
            current_exe,
            &slot_a,
            false,
            "sha256:matrix-p1-9-reopened",
            Some(sup_sock),
        )
        .await;
    let st_reopened = env.host_status(&slot_a).await;
    assert_eq!(st_reopened.role, "active");
    let mgmt_reopened = rpc::connect(&env.slots_dir.join(&slot_a).join("management.sock"))
        .await
        .expect("connect reopened management.sock");
    let routes_reopened = mgmt_reopened
        .list_routes(api::Empty::default())
        .await
        .expect("list routes after reopen")
        .into_owned();
    assert!(
        !routes_reopened.direct_enabled,
        "P1 #9: direct_enabled must stay false after full Host reopen"
    );
    assert!(
        routes_reopened.pools.iter().any(|p| p.id == pool_id),
        "P1 #9: pool must persist after full Host reopen"
    );
    drop(mgmt_reopened);

    ActiveHostState {
        child: reopened_host,
        slot: slot_a,
        epoch: st_reopened.writer_epoch,
        instance_id: st_reopened.instance_id,
        has_retained_fault: false,
    }
}

async fn verify_p1_deploy_1_dual_consecutive_ingress_hot_replacement(
    env: &IsolatedEnv,
    cas_root: &Path,
    node_id: &str,
    media_hash: &str,
    media_item_id: &str,
    active_slot: &str,
) -> (SocketAddr, SocketAddr, u64) {
    let media_bytes = fs::read(cas_object_path(cas_root, media_hash))
        .expect("read published CAS media bytes for ingress probes");

    // 1) Start `ingress-1` with ephemeral health port `H1` (`127.0.0.1:0`).
    let (ingress_1, ep_1, h1) =
        spawn_ingress_with_health(env, active_slot, "127.0.0.1:0".parse().expect("loopback")).await;
    let pid_1 = ingress_1.pid();
    assert_healthz_ok(h1).await;

    // Obtain a real FileHttp OpenRead capability ticket via `ingress-1`'s TLS listener!
    let tls_url = format!("https://{}", ep_1.listen);
    let peer_client =
        Client::peer(&tls_url, &env.tls_cert_string, TOKEN).expect("TLS peer client via ingress-1");
    let (transport, cfg) = peer_client.connection().expect("peer connection");
    let ticket = FileClient::new(transport, cfg)
        .open_read(media_hash, 300)
        .await
        .expect("issue FileHttp OpenRead ticket via ingress-1");
    peer_client.close().await;

    // Start ALL 4 continuous probes (Management UDS, Catalog UDS, TLS FileHttp Range, TLS Peer Sync)
    // running uninterrupted across BOTH consecutive Ingress hot-replacements!
    let probes = DualIngressProbes::start(
        ep_1.listen,
        env.tls_cert_pem.clone(),
        env.tls_cert_string.clone(),
        TOKEN.to_owned(),
        node_id.to_owned(),
        ticket.path,
        Arc::new(media_bytes),
        media_hash.to_owned(),
        media_item_id.to_owned(),
        ep_1.platform_socket.clone(),
        ep_1.management_socket.clone(),
    );
    probes.wait_range_samples(4).await;
    probes.wait_catalog_samples(3).await;
    probes.wait_management_samples(3).await;
    probes.wait_peer_sync_samples(3).await;

    // 2) Hot-replacement #1: `ingress-1` (H1) -> `ingress-2` (H2 != H1) via `SCM_RIGHTS`!
    let r1 = probes.range_samples();
    let c1 = probes.catalog_samples();
    let m1 = probes.management_samples();
    let p1 = probes.peer_sync_samples();

    let (mut ingress_2, handoff_sock_2, h2) =
        spawn_ingress_handoff_receive_with_health(env, "127.0.0.1:0".parse().expect("loopback"))
            .await;
    let pid_2 = ingress_2.pid();
    assert_ne!(pid_2, pid_1);
    assert_ne!(
        h2, h1,
        "P1 Deploy #1: ingress-2 must bind a distinct health port while ingress-1 holds H1"
    );
    // Both health endpoints MUST be healthy simultaneously during coexistence!
    assert_healthz_ok(h1).await;
    assert_healthz_ok(h2).await;

    let handoff_sock_2_str = handoff_sock_2.to_string_lossy().into_owned();
    let ho_1 = env
        .rollout_cli(
            None,
            &["ingress-handoff", "--target-socket", &handoff_sock_2_str],
            true,
        )
        .await;
    assert_eq!(ho_1["handed_off"], true);
    assert_eq!(ho_1["fd_transferred"], true);

    let ready_2 = ingress_2.read_json_line(WAIT).await;
    assert_eq!(ready_2["handed_off_ready"], true);
    assert_eq!(
        ready_2["listen"].as_str(),
        Some(ep_1.listen.to_string().as_str())
    );
    assert_eq!(ready_2["health"].as_str(), Some(h2.to_string().as_str()));

    let exit_1 = ingress_1.wait_exit(WAIT).await;
    assert!(
        exit_1.success(),
        "ingress-1 must drain and exit cleanly: {exit_1}"
    );
    assert!(!is_pid_alive(pid_1));

    let st_2 = env.rollout_cli(None, &["ingress-status"], true).await;
    assert_eq!(st_2["healthy"], true);
    assert_eq!(st_2["pid"], pid_2);
    assert_healthz_ok(h2).await;

    probes.wait_range_samples(r1 + 4).await;
    probes.wait_catalog_samples(c1 + 3).await;
    probes.wait_management_samples(m1 + 3).await;
    probes.wait_peer_sync_samples(p1 + 3).await;

    // 3) Hot-replacement #2: `ingress-2` (H2) -> `ingress-3` (reusing H1!) via `SCM_RIGHTS`!
    let r2 = probes.range_samples();
    let c2 = probes.catalog_samples();
    let m2 = probes.management_samples();
    let p2 = probes.peer_sync_samples();

    let (mut ingress_3, handoff_sock_3, h3) =
        spawn_ingress_handoff_receive_with_health(env, h1).await;
    let pid_3 = ingress_3.pid();
    assert_ne!(pid_3, pid_1);
    assert_ne!(pid_3, pid_2);
    assert_eq!(
        h3, h1,
        "P1 Deploy #1: ingress-3 must reuse released health port H1 while ingress-2 holds H2"
    );
    // Both H2 and H1 MUST be healthy simultaneously during coexistence!
    assert_healthz_ok(h2).await;
    assert_healthz_ok(h1).await;

    let handoff_sock_3_str = handoff_sock_3.to_string_lossy().into_owned();
    let ho_2 = env
        .rollout_cli(
            None,
            &["ingress-handoff", "--target-socket", &handoff_sock_3_str],
            true,
        )
        .await;
    assert_eq!(ho_2["handed_off"], true);
    assert_eq!(ho_2["fd_transferred"], true);

    let ready_3 = ingress_3.read_json_line(WAIT).await;
    assert_eq!(ready_3["handed_off_ready"], true);
    assert_eq!(
        ready_3["listen"].as_str(),
        Some(ep_1.listen.to_string().as_str())
    );
    assert_eq!(ready_3["health"].as_str(), Some(h1.to_string().as_str()));

    let exit_2 = ingress_2.wait_exit(WAIT).await;
    assert!(
        exit_2.success(),
        "ingress-2 must drain and exit cleanly: {exit_2}"
    );
    assert!(!is_pid_alive(pid_2));

    let st_3 = env.rollout_cli(None, &["ingress-status"], true).await;
    assert_eq!(st_3["healthy"], true);
    assert_eq!(st_3["pid"], pid_3);
    assert_healthz_ok(h1).await;

    probes.wait_range_samples(r2 + 4).await;
    probes.wait_catalog_samples(c2 + 3).await;
    probes.wait_management_samples(m2 + 3).await;
    probes.wait_peer_sync_samples(p2 + 3).await;

    let report = probes.stop().await;
    ingress_3.stop_graceful(WAIT).await;

    assert_eq!(
        report.failures, 0,
        "P1 Deploy #1: dual Ingress hot-replacement had probe failures: {:?} full={report:?}",
        report.first_failure
    );
    assert_eq!(report.range_mismatches, 0);
    assert!(report.management_samples >= 9);
    assert!(report.catalog_samples >= 9);
    assert!(report.range_samples >= 12);
    assert!(report.peer_sync_samples >= 9);

    (h1, h2, report.total_samples())
}

#[derive(Debug)]
struct DualIngressProbeReport {
    range_samples: u64,
    catalog_samples: u64,
    management_samples: u64,
    peer_sync_samples: u64,
    range_mismatches: u64,
    failures: u64,
    first_failure: Option<String>,
}

impl DualIngressProbeReport {
    fn total_samples(&self) -> u64 {
        self.range_samples + self.catalog_samples + self.management_samples + self.peer_sync_samples
    }
}

struct DualIngressProbes {
    stop: weft_core::CancellationToken,
    range_tx: tokio::sync::watch::Sender<u64>,
    catalog_tx: tokio::sync::watch::Sender<u64>,
    mgmt_tx: tokio::sync::watch::Sender<u64>,
    peer_tx: tokio::sync::watch::Sender<u64>,
    mismatches: Arc<std::sync::atomic::AtomicU64>,
    failures: Arc<std::sync::atomic::AtomicU64>,
    first_failure: Arc<std::sync::Mutex<Option<String>>>,
    tasks: Vec<tokio::task::JoinHandle<()>>,
}

impl DualIngressProbes {
    #[allow(clippy::too_many_arguments)]
    fn start(
        ingress_listen: SocketAddr,
        tls_cert_pem: Vec<u8>,
        tls_cert_string: String,
        token: String,
        expected_node_id: String,
        ticket_path: String,
        media_bytes: Arc<Vec<u8>>,
        media_hash: String,
        media_item_id: String,
        platform_sock: PathBuf,
        management_sock: PathBuf,
    ) -> Self {
        let stop = weft_core::CancellationToken::new();
        let (range_tx, _) = tokio::sync::watch::channel(0u64);
        let (catalog_tx, _) = tokio::sync::watch::channel(0u64);
        let (mgmt_tx, _) = tokio::sync::watch::channel(0u64);
        let (peer_tx, _) = tokio::sync::watch::channel(0u64);
        let mismatches = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let failures = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let first_failure: Arc<std::sync::Mutex<Option<String>>> =
            Arc::new(std::sync::Mutex::new(None));

        let record_failure = |failures: &Arc<std::sync::atomic::AtomicU64>,
                              first: &Arc<std::sync::Mutex<Option<String>>>,
                              msg: String| {
            failures.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
            if let Ok(mut guard) = first.lock()
                && guard.is_none()
            {
                *guard = Some(msg);
            }
        };

        // 1) Continuous TLS FileHttp Range probe (handles RFC 9113 GOAWAY on reused H2 socket).
        let connector = build_tls_connector(&tls_cert_pem);
        let t_range = {
            let stop = stop.clone();
            let tx = range_tx.clone();
            let mismatches = mismatches.clone();
            let failures = failures.clone();
            let first = first_failure.clone();
            tokio::spawn(async move {
                use bytes::Bytes;
                use http::{Request, StatusCode};
                use http_body_util::{BodyExt as _, Full};
                let mut persistent: Option<hyper::client::conn::http2::SendRequest<Full<Bytes>>> =
                    None;
                let total_len = media_bytes.len();
                let mut step = 0usize;
                let mut ticker = tokio::time::interval(Duration::from_millis(25));
                ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                while !stop.is_cancelled() {
                    tokio::select! {
                        biased;
                        _ = stop.cancelled() => break,
                        _ = ticker.tick() => {}
                    }
                    step = step.wrapping_add(1);
                    let span = 4096usize.min(total_len);
                    let max_start = total_len.saturating_sub(span);
                    let start = if max_start == 0 {
                        0
                    } else {
                        step.wrapping_mul(7919) % max_start
                    };
                    let end = start + span - 1;
                    let uri = format!("https://localhost{ticket_path}");
                    let range_hdr = format!("bytes={start}-{end}");
                    let make_req = || {
                        Request::builder()
                            .method("GET")
                            .uri(&uri)
                            .header("range", &range_hdr)
                            .body(Full::new(Bytes::new()))
                            .expect("build dual-ingress range request")
                    };
                    let res = tokio::time::timeout(Duration::from_secs(5), async {
                        let mut reused = true;
                        let need_new = match persistent.as_mut() {
                            Some(existing) if !existing.is_closed() => {
                                existing.ready().await.is_err()
                            }
                            _ => true,
                        };
                        if need_new {
                            reused = false;
                            persistent = Some(connect_tls_h2(ingress_listen, &connector).await?);
                        }
                        let mut sender =
                            persistent.as_ref().expect("dual-ingress h2 sender").clone();
                        let resp = match sender.send_request(make_req()).await {
                            Ok(resp) => resp,
                            Err(err) if reused && is_retryable_h2_goaway(&err) => {
                                let mut fresh = connect_tls_h2(ingress_listen, &connector).await?;
                                persistent = Some(fresh.clone());
                                fresh
                                    .ready()
                                    .await
                                    .map_err(|e| format!("h2 fresh ready: {e}"))?;
                                fresh
                                    .send_request(make_req())
                                    .await
                                    .map_err(|e| format!("h2 range retry send: {e}"))?
                            }
                            Err(err) => return Err(format!("h2 range send: {err}")),
                        };
                        let status = resp.status();
                        let cr = resp
                            .headers()
                            .get("content-range")
                            .and_then(|v| v.to_str().ok())
                            .map(str::to_owned);
                        let body = resp
                            .into_body()
                            .collect()
                            .await
                            .map_err(|e| format!("range body collect: {e}"))?
                            .to_bytes();
                        Ok::<_, String>((status, cr, body))
                    })
                    .await;
                    match res {
                        Ok(Ok((status, cr, body))) => {
                            let expected_cr = format!("bytes {start}-{end}/{total_len}");
                            if status == StatusCode::PARTIAL_CONTENT
                                && cr.as_deref() == Some(expected_cr.as_str())
                                && body.as_ref() == &media_bytes[start..=end]
                            {
                                let next = *tx.borrow() + 1;
                                let _ = tx.send(next);
                            } else {
                                mismatches.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
                                record_failure(
                                    &failures,
                                    &first,
                                    format!("range mismatch status={status} cr={cr:?}"),
                                );
                            }
                        }
                        Ok(Err(e)) => {
                            persistent = None;
                            record_failure(&failures, &first, format!("range probe: {e}"));
                        }
                        Err(_) => {
                            persistent = None;
                            record_failure(&failures, &first, "range probe timeout".into());
                        }
                    }
                }
            })
        };

        // 2) Continuous Management UDS probe.
        let t_mgmt = {
            let stop = stop.clone();
            let tx = mgmt_tx.clone();
            let failures = failures.clone();
            let first = first_failure.clone();
            tokio::spawn(async move {
                let mut ticker = tokio::time::interval(Duration::from_millis(25));
                ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                while !stop.is_cancelled() {
                    tokio::select! {
                        biased;
                        _ = stop.cancelled() => break,
                        _ = ticker.tick() => {}
                    }
                    let res = tokio::time::timeout(Duration::from_secs(5), async {
                        let client = rpc::connect(&management_sock)
                            .await
                            .map_err(|e| format!("mgmt connect: {e}"))?;
                        client
                            .list_routes(api::Empty::default())
                            .await
                            .map_err(|e| format!("list_routes: {e}"))?;
                        Ok::<_, String>(())
                    })
                    .await;
                    match res {
                        Ok(Ok(())) => {
                            let next = *tx.borrow() + 1;
                            let _ = tx.send(next);
                        }
                        Ok(Err(e)) => record_failure(&failures, &first, format!("mgmt probe: {e}")),
                        Err(_) => record_failure(&failures, &first, "mgmt probe timeout".into()),
                    }
                }
            })
        };

        // 3) Continuous Catalog UDS probe.
        let t_cat = {
            let stop = stop.clone();
            let tx = catalog_tx.clone();
            let failures = failures.clone();
            let first = first_failure.clone();
            tokio::spawn(async move {
                let mut ticker = tokio::time::interval(Duration::from_millis(25));
                ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                while !stop.is_cancelled() {
                    tokio::select! {
                        biased;
                        _ = stop.cancelled() => break,
                        _ = ticker.tick() => {}
                    }
                    let res = tokio::time::timeout(Duration::from_secs(5), async {
                        let sock = platform_sock
                            .to_str()
                            .ok_or_else(|| "non-utf8 platform sock".to_owned())?;
                        let client =
                            Client::unix(sock).map_err(|e| format!("catalog connect: {e}"))?;
                        let item = client
                            .item_get(weft_core::items::GetItem {
                                space: space(),
                                item_id: media_item_id.clone(),
                            })
                            .await
                            .map_err(|e| format!("catalog get: {e}"))?;
                        client.close().await;
                        let actual_hash = item
                            .summary
                            .file
                            .as_ref()
                            .map(|f| f.hash.as_str())
                            .unwrap_or_default();
                        if actual_hash != media_hash {
                            return Err(format!(
                                "catalog hash mismatch: expected {media_hash}, got {actual_hash}"
                            ));
                        }
                        Ok::<_, String>(())
                    })
                    .await;
                    match res {
                        Ok(Ok(())) => {
                            let next = *tx.borrow() + 1;
                            let _ = tx.send(next);
                        }
                        Ok(Err(e)) => {
                            record_failure(&failures, &first, format!("catalog probe: {e}"))
                        }
                        Err(_) => record_failure(&failures, &first, "catalog probe timeout".into()),
                    }
                }
            })
        };

        // 4) Continuous TLS Peer Sync probe.
        let t_peer = {
            let stop = stop.clone();
            let tx = peer_tx.clone();
            let failures = failures.clone();
            let first = first_failure.clone();
            let tls_url = format!("https://{ingress_listen}");
            tokio::spawn(async move {
                let mut ticker = tokio::time::interval(Duration::from_millis(25));
                ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                while !stop.is_cancelled() {
                    tokio::select! {
                        biased;
                        _ = stop.cancelled() => break,
                        _ = ticker.tick() => {}
                    }
                    let res = tokio::time::timeout(Duration::from_secs(5), async {
                        let client = Client::peer(&tls_url, &tls_cert_string, &token)
                            .map_err(|e| format!("peer client: {e}"))?;
                        let id = client
                            .peer_identity(weft_core::peer::PeerScope {
                                app_id: space().app_id,
                                workspace_id: space().workspace_id,
                            })
                            .await
                            .map_err(|e| format!("peer_identity: {e}"))?;
                        client.close().await;
                        if id.node_id != expected_node_id {
                            return Err(format!(
                                "peer node_id mismatch: expected {expected_node_id}, got {}",
                                id.node_id
                            ));
                        }
                        Ok::<_, String>(())
                    })
                    .await;
                    match res {
                        Ok(Ok(())) => {
                            let next = *tx.borrow() + 1;
                            let _ = tx.send(next);
                        }
                        Ok(Err(e)) => record_failure(&failures, &first, format!("peer probe: {e}")),
                        Err(_) => record_failure(&failures, &first, "peer probe timeout".into()),
                    }
                }
            })
        };

        Self {
            stop,
            range_tx,
            catalog_tx,
            mgmt_tx,
            peer_tx,
            mismatches,
            failures,
            first_failure,
            tasks: vec![t_range, t_mgmt, t_cat, t_peer],
        }
    }

    fn range_samples(&self) -> u64 {
        *self.range_tx.borrow()
    }

    fn catalog_samples(&self) -> u64 {
        *self.catalog_tx.borrow()
    }

    fn management_samples(&self) -> u64 {
        *self.mgmt_tx.borrow()
    }

    fn peer_sync_samples(&self) -> u64 {
        *self.peer_tx.borrow()
    }

    async fn wait_counter(tx: &tokio::sync::watch::Sender<u64>, target: u64, label: &str) {
        let mut rx = tx.subscribe();
        tokio::time::timeout(WAIT, rx.wait_for(|&n| n >= target))
            .await
            .unwrap_or_else(|_| panic!("timed out waiting for dual-ingress {label} >= {target}"))
            .unwrap_or_else(|_| panic!("dual-ingress {label} watch closed"));
    }

    async fn wait_range_samples(&self, target: u64) {
        Self::wait_counter(&self.range_tx, target, "range").await;
    }

    async fn wait_catalog_samples(&self, target: u64) {
        Self::wait_counter(&self.catalog_tx, target, "catalog").await;
    }

    async fn wait_management_samples(&self, target: u64) {
        Self::wait_counter(&self.mgmt_tx, target, "management").await;
    }

    async fn wait_peer_sync_samples(&self, target: u64) {
        Self::wait_counter(&self.peer_tx, target, "peer_sync").await;
    }

    async fn stop(mut self) -> DualIngressProbeReport {
        self.stop.cancel();
        for task in self.tasks.drain(..) {
            let _ = task.await;
        }
        DualIngressProbeReport {
            range_samples: *self.range_tx.borrow(),
            catalog_samples: *self.catalog_tx.borrow(),
            management_samples: *self.mgmt_tx.borrow(),
            peer_sync_samples: *self.peer_tx.borrow(),
            range_mismatches: self.mismatches.load(std::sync::atomic::Ordering::Acquire),
            failures: self.failures.load(std::sync::atomic::Ordering::Acquire),
            first_failure: self.first_failure.lock().ok().and_then(|g| g.clone()),
        }
    }
}

/// Detect RFC 9113 §6.8 graceful shutdown (`GOAWAY(NO_ERROR)` / `REFUSED_STREAM`) or clean
/// connection closure on a reused HTTP/2 client connection during Ingress `SCM_RIGHTS` handoff.
fn is_retryable_h2_goaway(err: &hyper::Error) -> bool {
    if err.is_closed() || err.is_canceled() {
        return true;
    }
    let mut current: Option<&(dyn std::error::Error + 'static)> = std::error::Error::source(err);
    while let Some(src) = current {
        let dbg = format!("{src:?}");
        if dbg.contains("GoAway")
            || dbg.contains("NO_ERROR")
            || dbg.contains("REFUSED_STREAM")
            || dbg.contains("not a result of an error")
            || dbg.contains("connection closed")
        {
            return true;
        }
        current = src.source();
    }
    false
}

async fn verify_p1_8_private_sync_extension_pg_empty_and_populated(
    database_url: &str,
    start_epoch: i64,
    start_holder: &str,
) {
    // Stand up an isolated in-memory SQLite remote peer serving AccountPrivateService over UDS.
    let remote_dir = tempfile::tempdir_in("/tmp").expect("remote peer tempdir");
    let remote_sock = remote_dir.path().join("remote-peer.sock");
    let remote_owner = Owner::open("sqlite::memory:")
        .await
        .expect("open remote SQLite owner");
    remote_owner
        .storage(|store| {
            Box::pin(async move {
                weft_account_private::ensure_schema(store.connection())
                    .await
                    .map_err(|_| weft_core::ConnectError::unavailable("ensure remote schema"))
            })
        })
        .await
        .expect("ensure remote account_private schema");
    PrivateSyncExtension::attach(&remote_owner).expect("attach remote PrivateSyncExtension");
    let remote_listener =
        tokio::net::UnixListener::bind(&remote_sock).expect("bind remote peer unix socket");
    let remote_stop = weft_core::CancellationToken::new();
    let remote_router = trove_host::platform_router_for_workspace(
        remote_owner.clone(),
        space().workspace_id,
        Arc::new(|_| Ok(())),
    );
    let remote_router = weft_core::peer::PeerService::new(
        remote_owner.clone(),
        weft_core::peer::PeerScope {
            app_id: space().app_id,
            workspace_id: space().workspace_id,
        },
    )
    .expect("build remote PeerService")
    .register(remote_router);
    let remote_server = tokio::spawn(weft_core::server::serve_unix_service(
        remote_listener,
        weft_core::rpc::configured_service(remote_router),
        remote_stop.clone(),
    ));
    let remote_client = Client::unix(remote_sock.to_str().expect("utf8 remote sock"))
        .expect("connect remote peer client");

    let empty_pairing_id = format!("p1-8-empty-pair-{}", &uuid()[..8]);
    let pop_pairing_id = format!("p1-8-pop-pair-{}", &uuid()[..8]);
    let pop_scope = AccountPrivateScope {
        space: ItemSpaceKey {
            app_id: "trove".into(),
            workspace_id: "accounts".into(),
        },
        account_id: uuid(),
    };
    let pop_binding = AccountBinding {
        provider: PROVIDER_ID.into(),
        remote_id: "p1-8-sync-ext-pop".into(),
    };
    let pop_key = PrivateKey {
        scope: pop_scope.clone(),
        resource: "credentials".into(),
    };

    // Epoch N (pg_host_a): promote from `start_epoch` -> `epoch_n`.
    let pg_host_a = Owner::open_existing(database_url)
        .await
        .expect("open pg_host_a");
    PrivateSyncExtension::attach(&pg_host_a).expect("attach pg_host_a sync ext");
    let epoch_n = promote_pg_owner(&pg_host_a, start_epoch, start_holder, "p1-8-sync-a").await;
    assert_eq!(epoch_n, start_epoch + 1);

    // Ensure scope + seed remote value + configure pairing & populated binding.
    ensure_private_scope(
        &pg_host_a,
        &pop_scope,
        &pop_binding,
        ScopeInitialization::Bootstrap,
    )
    .await;
    ensure_private_scope(
        &remote_owner,
        &pop_scope,
        &pop_binding,
        ScopeInitialization::Original,
    )
    .await;
    write_private_payload(
        &remote_owner,
        &pop_key,
        &pop_binding,
        br#"{"cookie":"pg-sync-epoch-n-pull"}"#,
    )
    .await;

    let remote_grant = private_issue_grant(
        &remote_owner,
        weft_account_private::PrivateGrantRequest {
            scope: pop_scope.clone(),
            binding: pop_binding.clone(),
            peer_id: pg_host_a.identity().to_owned(),
            resources: vec!["credentials".into()],
        },
    )
    .await
    .expect("issue grant on remote peer");

    save_test_pairing(&pg_host_a, &empty_pairing_id).await;
    save_test_pairing(&pg_host_a, &pop_pairing_id).await;
    let mut pair_binding = PrivatePairBinding {
        binding_id: uuid(),
        pair_space: space(),
        pairing_id: pop_pairing_id.clone(),
        scope: pop_scope.clone(),
        binding: pop_binding.clone(),
        expected_remote_node: remote_owner.identity().to_owned(),
        authorization: PrivateAuthorization {
            grant_id: remote_grant.grant_id.clone(),
            token: remote_grant.token.clone(),
        },
        resources: vec!["credentials".into()],
        enabled: true,
        revision: 0,
    };
    pair_binding.revision = private_pair_put(&pg_host_a, pair_binding.clone())
        .await
        .expect("persist populated PrivatePairBinding in PG");

    // Step BOTH empty and populated PrivateSyncExtension participants at epoch N.
    let ext_a = PrivateSyncExtension::new(&pg_host_a);
    let mut empty_part_a = ext_a.start(
        &space(),
        &empty_pairing_id,
        None,
        SyncPeerOrigin::StoredPairing,
    );
    assert!(
        !empty_part_a
            .step(&remote_client)
            .await
            .expect("empty step at epoch N")
    );

    let mut pop_part_a = ext_a.start(
        &space(),
        &pop_pairing_id,
        None,
        SyncPeerOrigin::StoredPairing,
    );
    assert!(
        pop_part_a
            .step(&remote_client)
            .await
            .expect("populated pull step at epoch N")
    );
    assert_eq!(
        read_private_payload(&pg_host_a, &pop_key).await.as_deref(),
        Some(br#"{"cookie":"pg-sync-epoch-n-pull"}"#.as_slice())
    );
    write_private_payload(
        &pg_host_a,
        &pop_key,
        &pop_binding,
        br#"{"cookie":"pg-sync-epoch-n-push"}"#,
    )
    .await;
    assert!(
        pop_part_a
            .step(&remote_client)
            .await
            .expect("populated push step at epoch N")
    );
    assert_eq!(
        read_private_payload(&remote_owner, &pop_key)
            .await
            .as_deref(),
        Some(br#"{"cookie":"pg-sync-epoch-n-push"}"#.as_slice())
    );

    // Handoff 1: Epoch N -> N+1 (`pg_host_b`).
    let pg_host_b = Owner::open_existing(database_url)
        .await
        .expect("open pg_host_b");
    PrivateSyncExtension::attach(&pg_host_b).expect("attach pg_host_b sync ext");
    let epoch_n1 = promote_pg_owner(&pg_host_b, epoch_n, "p1-8-sync-a", "p1-8-sync-b").await;
    assert_eq!(epoch_n1, epoch_n + 1);

    // Demoted `pg_host_a` MUST fail closed on BOTH empty & populated steps and binding writes!
    assert_eq!(
        empty_part_a
            .step(&remote_client)
            .await
            .expect_err("fenced empty step on host A")
            .code,
        weft_core::ErrorCode::FailedPrecondition
    );
    assert_eq!(
        pop_part_a
            .step(&remote_client)
            .await
            .expect_err("fenced pop step on host A")
            .code,
        weft_core::ErrorCode::FailedPrecondition
    );
    assert_eq!(
        private_pair_put(&pg_host_a, pair_binding.clone())
            .await
            .expect_err("fenced private_pair_put on host A")
            .code,
        weft_core::ErrorCode::FailedPrecondition
    );
    assert_eq!(
        private_progress(&pg_host_a, pop_key.clone())
            .await
            .expect_err("fenced private_progress on host A")
            .code,
        weft_core::ErrorCode::FailedPrecondition
    );

    // Promoted `pg_host_b` advances cleanly at epoch N+1!
    let ext_b = PrivateSyncExtension::new(&pg_host_b);
    let mut empty_part_b = ext_b.start(
        &space(),
        &empty_pairing_id,
        None,
        SyncPeerOrigin::StoredPairing,
    );
    assert!(
        !empty_part_b
            .step(&remote_client)
            .await
            .expect("empty step at epoch N+1")
    );

    write_private_payload(
        &remote_owner,
        &pop_key,
        &pop_binding,
        br#"{"cookie":"pg-sync-epoch-n1-pull"}"#,
    )
    .await;
    let mut pop_part_b = ext_b.start(
        &space(),
        &pop_pairing_id,
        None,
        SyncPeerOrigin::StoredPairing,
    );
    assert!(
        pop_part_b
            .step(&remote_client)
            .await
            .expect("populated pull step at epoch N+1")
    );
    assert_eq!(
        read_private_payload(&pg_host_b, &pop_key).await.as_deref(),
        Some(br#"{"cookie":"pg-sync-epoch-n1-pull"}"#.as_slice())
    );

    // Handoff 2: Epoch N+1 -> N+2 (`pg_host_c`).
    let pg_host_c = Owner::open_existing(database_url)
        .await
        .expect("open pg_host_c");
    PrivateSyncExtension::attach(&pg_host_c).expect("attach pg_host_c sync ext");
    let epoch_n2 = promote_pg_owner(&pg_host_c, epoch_n1, "p1-8-sync-b", "p1-8-sync-c").await;
    assert_eq!(epoch_n2, epoch_n1 + 1);

    // Demoted `pg_host_b` MUST fail closed on BOTH empty & populated steps and writes!
    assert_eq!(
        empty_part_b
            .step(&remote_client)
            .await
            .expect_err("fenced empty step on host B")
            .code,
        weft_core::ErrorCode::FailedPrecondition
    );
    assert_eq!(
        pop_part_b
            .step(&remote_client)
            .await
            .expect_err("fenced pop step on host B")
            .code,
        weft_core::ErrorCode::FailedPrecondition
    );
    assert_eq!(
        private_pair_put(&pg_host_b, pair_binding)
            .await
            .expect_err("fenced private_pair_put on host B")
            .code,
        weft_core::ErrorCode::FailedPrecondition
    );

    // Promoted `pg_host_c` advances cleanly at epoch N+2!
    let ext_c = PrivateSyncExtension::new(&pg_host_c);
    let mut empty_part_c = ext_c.start(
        &space(),
        &empty_pairing_id,
        None,
        SyncPeerOrigin::StoredPairing,
    );
    assert!(
        !empty_part_c
            .step(&remote_client)
            .await
            .expect("empty step at epoch N+2")
    );

    write_private_payload(
        &pg_host_c,
        &pop_key,
        &pop_binding,
        br#"{"cookie":"pg-sync-epoch-n2-push"}"#,
    )
    .await;
    let mut pop_part_c = ext_c.start(
        &space(),
        &pop_pairing_id,
        None,
        SyncPeerOrigin::StoredPairing,
    );
    assert!(
        pop_part_c
            .step(&remote_client)
            .await
            .expect("populated push step at epoch N+2")
    );
    assert_eq!(
        read_private_payload(&remote_owner, &pop_key)
            .await
            .as_deref(),
        Some(br#"{"cookie":"pg-sync-epoch-n2-push"}"#.as_slice())
    );
    let progress_c = private_progress(&pg_host_c, pop_key)
        .await
        .expect("private_progress on host C");
    assert_eq!(progress_c.len(), 1);
    assert_eq!(progress_c[0].status, PrivateSyncStatus::Synced);

    remote_client.close().await;
    pg_host_a.close().await.expect("close pg_host_a");
    pg_host_b.close().await.expect("close pg_host_b");
    pg_host_c.close().await.expect("close pg_host_c");
    remote_stop.cancel();
    let _ = remote_server.await;
    remote_owner.close().await.expect("close remote_owner");
}

fn other_slot(slot: &str) -> &'static str {
    if slot == "blue" { "green" } else { "blue" }
}

fn sub_key(item_id: &str) -> api::SubscriptionKey {
    api::SubscriptionKey {
        workspace_id: WORKSPACE_ID.into(),
        item_id: item_id.to_owned(),
        ..Default::default()
    }
}

fn direct_route() -> api::RouteChoice {
    api::RouteChoice {
        selection: Some(api::route_choice::Selection::Direct(true)),
        ..Default::default()
    }
}

fn cas_object_path(cas_root: &Path, blake3_hex: &str) -> PathBuf {
    cas_root
        .join("objects")
        .join(&blake3_hex[..2])
        .join(&blake3_hex[2..4])
        .join(blake3_hex)
}

fn expected_deterministic_hashes(seed: u64, total_bytes: u64) -> (String, String) {
    let mut sha = Sha256::new();
    let mut b3 = blake3::Hasher::new();
    let mut buf = vec![0u8; 64 * 1024];
    let mut offset = 0u64;
    while offset < total_bytes {
        let len = ((total_bytes - offset) as usize).min(buf.len());
        fill_deterministic_bytes(seed, offset, &mut buf[..len]);
        sha.update(&buf[..len]);
        b3.update(&buf[..len]);
        offset += len as u64;
    }
    (
        hex_lower(&sha.finalize()),
        b3.finalize().to_hex().to_string(),
    )
}

async fn cutover_rolling_host(
    env: &IsolatedEnv,
    current_exe: &Path,
    sup_sock: &Path,
    outgoing: ActiveHostState,
    incoming_slot: &str,
    build_digest: &str,
) -> ActiveHostState {
    let (incoming_child, _) = env
        .spawn_test_rolling_host(
            current_exe,
            incoming_slot,
            true,
            build_digest,
            Some(sup_sock),
        )
        .await;
    let prep = env
        .rollout_cli(
            Some(&env.slot_platform_socket(&outgoing.slot)),
            &["host-handoff-prepare", "30000"],
            true,
        )
        .await;
    assert_eq!(prep["role"], "demoted");
    assert_eq!(prep["holds_root_lock"], false);

    let prev_epoch_str = outgoing.epoch.to_string();
    let promoted = env
        .rollout_cli(
            Some(&env.slot_platform_socket(incoming_slot)),
            &[
                "host-promote",
                "--expected-prev-epoch",
                &prev_epoch_str,
                "--previous-holder-id",
                &outgoing.instance_id,
            ],
            true,
        )
        .await;
    let next_epoch = outgoing.epoch + 1;
    assert_eq!(promoted["role"], "active");
    assert_eq!(promoted["writer_epoch"], next_epoch);
    let next_instance = promoted["instance_id"]
        .as_str()
        .expect("promoted instance_id")
        .to_owned();

    if outgoing.has_retained_fault {
        outgoing.child.stop_graceful_allow_fault(WAIT).await;
    } else {
        outgoing.child.stop_graceful(WAIT).await;
    }

    ActiveHostState {
        child: incoming_child,
        slot: incoming_slot.to_owned(),
        epoch: next_epoch,
        instance_id: next_instance,
        has_retained_fault: false,
    }
}

async fn submit_and_start_anonymous_file_job(
    mgmt: &rpc::UnixClient,
    node_id: &str,
    remote_id: &str,
    entry_name: &str,
    max_file_bytes: u64,
) -> String {
    let source_id = uuid();
    mgmt.mutate(api::Mutation {
        command_id: uuid(),
        expected_revision: 0,
        record: Some(api::Record {
            value: Some(record::Value::Source(Box::new(api::Source {
                id: source_id.clone(),
                workspace_id: WORKSPACE_ID.into(),
                provider: PROVIDER_ID.into(),
                remote_id: remote_id.to_owned(),
                execution_node_id: node_id.to_owned(),
                label: entry_name.to_owned(),
                entry_name: entry_name.to_owned(),
                enabled: true,
                ..Default::default()
            }))),
            ..Default::default()
        })
        .into(),
        ..Default::default()
    })
    .await
    .expect("create management source for direct file job");

    let command_id = uuid();
    mgmt.submit_job(api::Submit {
        start: Some(false),
        command_id: command_id.clone(),
        source_id,
        artifact: PROVIDER_ARTIFACT_V1.into(),
        max_file_bytes,
        ..Default::default()
    })
    .await
    .expect("submit direct file job");
    mgmt.start_job(api::Start {
        command_id: command_id.clone(),
        anonymous: true,
        return_on_admission: true,
        route: Some(direct_route()).into(),
        ..Default::default()
    })
    .await
    .expect("start direct file job");
    command_id
}

async fn create_account_only(mgmt: &rpc::UnixClient, remote_id: &str, label: &str) -> String {
    let account_id = uuid();
    mgmt.mutate(api::Mutation {
        command_id: uuid(),
        expected_revision: 0,
        record: Some(api::Record {
            value: Some(record::Value::Account(Box::new(api::Account {
                id: account_id.clone(),
                provider: PROVIDER_ID.into(),
                remote_id: remote_id.to_owned(),
                label: label.to_owned(),
                enabled: true,
                ..Default::default()
            }))),
            ..Default::default()
        })
        .into(),
        ..Default::default()
    })
    .await
    .expect("create account");
    account_id
}

async fn create_account_with_cred(
    mgmt: &rpc::UnixClient,
    remote_id: &str,
    label: &str,
    cookie_tag: &str,
) -> String {
    let account_id = create_account_only(mgmt, remote_id, label).await;
    mgmt.put_credential(api::CredentialWrite {
        account_id: account_id.clone(),
        expected_revision: 0,
        context_json: serde_json::to_vec(&json!({
            "version": 1,
            "credentials": { "kind": "session", "cookie": format!("sid={cookie_tag}") }
        }))
        .expect("serialize credential json"),
        command_id: uuid(),
        ..Default::default()
    })
    .await
    .expect("put initial account credential");
    account_id
}

async fn ensure_sub(
    mgmt: &rpc::UnixClient,
    node_id: &str,
    account_id: Option<&str>,
    target: &str,
    title: &str,
    enabled: bool,
    interval_secs: u32,
) -> api::SubscriptionEntry {
    let draft = SubscriptionDraft {
        kind: SubscriptionKind::PublicIdentity,
        title: title.to_owned(),
        external_id: ExternalId {
            namespace: format!("{PROVIDER_ID}:creator"),
            value: target.to_owned(),
        },
        source_provider: PROVIDER_ID.into(),
        config: SubscriptionConfig {
            enabled,
            interval_secs,
            manual_only: false,
            filters: SubscriptionFilters::default(),
            route_policy: SubscriptionRoute::Direct,
            execution_node_id: node_id.to_owned(),
            parent_item_id: None,
            account_ref: account_id.map(str::to_owned),
            initial_window: None,
        },
    };
    mgmt.ensure_subscription(api::EnsureSubscriptionRequest {
        command_id: uuid(),
        workspace_id: WORKSPACE_ID.into(),
        draft_json: serde_json::to_vec(&draft).expect("serialize subscription draft"),
        ..Default::default()
    })
    .await
    .expect("ensure_subscription")
    .into_owned()
}

async fn wait_subscription_run_count(
    mgmt: &rpc::UnixClient,
    sub_id: &str,
    expected_count: usize,
) -> api::SubscriptionRun {
    tokio::time::timeout(WAIT, async {
        loop {
            let hist = mgmt
                .list_subscription_runs(api::SubscriptionHistoryRequest {
                    key: Some(sub_key(sub_id)).into(),
                    limit: 16,
                    newest_first: true,
                    ..Default::default()
                })
                .await
                .expect("list_subscription_runs")
                .into_owned();
            if hist.runs.len() >= expected_count {
                let latest = &hist.runs[0];
                if matches!(latest.state.as_str(), "completed" | "failed" | "cancelled") {
                    return latest.clone();
                }
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!("timed out waiting for subscription {sub_id} run #{expected_count} to settle")
    })
}

async fn wait_transfer_phase(
    client: &mut trove_host::rolling::TransferClient,
    expected: TransferPhase,
) -> trove_host::rolling::TransferState {
    tokio::time::timeout(WAIT, async {
        loop {
            let st = client.status().await.expect("transfer status");
            if st.state == expected {
                return st;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for transfer phase {expected:?}"))
}

async fn wait_job_state(
    store: &Arc<Store>,
    key: &JobKey,
    expected: JobState,
) -> weft_ingest::jobs::JobSnapshot {
    tokio::time::timeout(WAIT, async {
        loop {
            let snap = JobStore::new(store)
                .query(key)
                .await
                .expect("query PG job")
                .into_full()
                .expect("full PG job snapshot");
            if snap.state == expected {
                return snap;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!(
            "timed out waiting for job {} state {expected:?}",
            key.command_id
        )
    })
}

async fn set_job_state_raw(
    db: &impl ConnectionTrait,
    namespace: &str,
    command_id: &str,
    state: &str,
) {
    let mut stmt = Query::update();
    stmt.table(Alias::new("weft_ingest_job"))
        .value(Alias::new("state"), state)
        .value(
            Alias::new("revision"),
            Expr::col(Alias::new("revision")).add(1),
        );
    if state != "running" {
        stmt.value(Alias::new("claim_token"), Option::<String>::None)
            .value(Alias::new("lease_started_ms"), Option::<i64>::None)
            .value(Alias::new("lease_until_ms"), Option::<i64>::None);
    }
    if state != "paused" {
        stmt.value(Alias::new("paused_by_user"), false);
    }
    stmt.and_where(Expr::col(Alias::new("namespace")).eq(namespace))
        .and_where(Expr::col(Alias::new("command_id")).eq(command_id));
    let (sql, values) = stmt.build(PostgresQueryBuilder);
    db.execute_raw(weft_storage::sea_orm::Statement::from_sql_and_values(
        DbBackend::Postgres,
        sql,
        values,
    ))
    .await
    .expect("update weft_ingest_job state");
}

async fn read_published_item_id(
    db: &impl ConnectionTrait,
    namespace: &str,
    command_id: &str,
) -> Option<String> {
    let stmt = Query::select()
        .column(Alias::new("item_id"))
        .from(Alias::new("weft_ingest_target"))
        .and_where(Expr::col(Alias::new("namespace")).eq(namespace))
        .and_where(Expr::col(Alias::new("command_id")).eq(command_id))
        .and_where(Expr::col(Alias::new("item_id")).is_not_null())
        .limit(1)
        .to_owned();
    let (sql, values) = stmt.build(PostgresQueryBuilder);
    let row = db
        .query_one_raw(weft_storage::sea_orm::Statement::from_sql_and_values(
            DbBackend::Postgres,
            sql,
            values,
        ))
        .await
        .expect("query published item_id")?;
    row.try_get::<Option<String>>("", "item_id")
        .expect("decode item_id")
}

async fn issue_private_grant_rpc(
    mgmt: &rpc::UnixClient,
    account_id: &str,
    peer_id: &str,
) -> GrantReceipt {
    let req = GrantRequest {
        account_id: account_id.to_owned(),
        peer_id: peer_id.to_owned(),
    };
    let out = mgmt
        .issue_private_grant(api::PrivateAccountInput {
            private_json: serde_json::to_vec(&req).expect("serialize GrantRequest"),
            ..Default::default()
        })
        .await
        .expect("issue_private_grant RPC")
        .into_owned();
    serde_json::from_slice(&out.private_json).expect("decode GrantReceipt")
}

async fn private_ack_status_rpc(
    mgmt: &rpc::UnixClient,
    account_id: &str,
    peer_id: &str,
) -> IssuerAck {
    let req = GrantRequest {
        account_id: account_id.to_owned(),
        peer_id: peer_id.to_owned(),
    };
    let out = mgmt
        .private_ack_status(api::PrivateAccountInput {
            private_json: serde_json::to_vec(&req).expect("serialize GrantRequest"),
            ..Default::default()
        })
        .await
        .expect("private_ack_status RPC")
        .into_owned();
    serde_json::from_slice(&out.private_json).expect("decode IssuerAck")
}

fn build_private_pair_binding(
    account_id: &str,
    remote_id: &str,
    expected_remote_node: &str,
    grant: &GrantReceipt,
) -> PrivatePairBinding {
    PrivatePairBinding {
        binding_id: uuid(),
        pair_space: space(),
        pairing_id: "local-test-pair".into(),
        scope: AccountPrivateScope {
            space: ItemSpaceKey {
                app_id: "trove".into(),
                workspace_id: "accounts".into(),
            },
            account_id: account_id.to_owned(),
        },
        binding: AccountBinding {
            provider: PROVIDER_ID.into(),
            remote_id: remote_id.to_owned(),
        },
        expected_remote_node: expected_remote_node.to_owned(),
        authorization: PrivateAuthorization {
            grant_id: grant.grant_id.clone(),
            token: grant.token.clone(),
        },
        resources: vec!["credentials".into()],
        enabled: true,
        revision: 0,
    }
}

async fn promote_pg_owner(
    owner: &Owner,
    expected_epoch: i64,
    prev_holder: &str,
    new_holder: &str,
) -> i64 {
    let prev = prev_holder.to_owned();
    let next = new_holder.to_owned();
    owner
        .storage(move |store| {
            Box::pin(async move {
                store
                    .promote_writer_epoch_from(Some(expected_epoch), Some(&prev), &next)
                    .await
                    .map_err(Owner::storage_error)
            })
        })
        .await
        .expect("promote PG Owner writer epoch")
}

async fn ensure_private_scope(
    owner: &Owner,
    scope: &AccountPrivateScope,
    binding: &AccountBinding,
    init: ScopeInitialization,
) {
    let scope = scope.clone();
    let binding = binding.clone();
    owner
        .storage(move |store| {
            Box::pin(async move {
                let tx = store
                    .connection()
                    .begin()
                    .await
                    .map_err(|_| weft_core::ConnectError::unavailable("begin tx"))?;
                weft_storage::file_lifecycle::lock_file_lifecycle_for(store, &tx)
                    .await
                    .map_err(|e| Owner::storage_error(e.into()))?;
                private_ensure_scope_in(&tx, &scope, &binding, init)
                    .await
                    .map_err(|e| weft_core::ConnectError::internal(e.to_string()))?;
                tx.commit()
                    .await
                    .map_err(|_| weft_core::ConnectError::unavailable("commit tx"))?;
                Ok(())
            })
        })
        .await
        .expect("ensure private scope");
}

async fn write_private_payload(
    owner: &Owner,
    key: &PrivateKey,
    _binding: &AccountBinding,
    payload: &[u8],
) {
    let key = key.clone();
    let payload = payload.to_vec();
    let cmd = uuid();
    owner
        .storage(move |store| {
            Box::pin(async move {
                let tx = store
                    .connection()
                    .begin()
                    .await
                    .map_err(|_| weft_core::ConnectError::unavailable("begin tx"))?;
                weft_storage::file_lifecycle::lock_file_lifecycle_for(store, &tx)
                    .await
                    .map_err(|e| Owner::storage_error(e.into()))?;
                let expected_revision = weft_account_private::private_metadata_in(&tx, &key)
                    .await
                    .map_err(|e| weft_core::ConnectError::internal(e.to_string()))?
                    .revision;
                private_write_in(
                    &tx,
                    &weft_account_private::PrivateWrite {
                        key,
                        expected_revision,
                        command_id: cmd,
                        intent: PrivateIntent::Put(payload),
                    },
                )
                .await
                .map_err(|e| weft_core::ConnectError::internal(e.to_string()))?;
                tx.commit()
                    .await
                    .map_err(|_| weft_core::ConnectError::unavailable("commit tx"))?;
                Ok(())
            })
        })
        .await
        .expect("write private payload");
}

async fn read_private_payload(owner: &Owner, key: &PrivateKey) -> Option<Vec<u8>> {
    let key = key.clone();
    owner
        .storage(move |store| {
            Box::pin(async move {
                let view = private_read_in(store.connection(), &key)
                    .await
                    .map_err(|e| weft_core::ConnectError::internal(e.to_string()))?;
                Ok(view.ready_payload().map(|b| b.to_vec()))
            })
        })
        .await
        .expect("read private payload")
}

async fn save_test_pairing(owner: &Owner, pairing_id: &str) {
    let record = weft_storage::pairings::PairingRecord {
        id: pairing_id.to_owned(),
        app_id: space().app_id,
        workspace_id: space().workspace_id,
        base_url: "http://127.0.0.1:1".into(),
        trusted_cert_pem: String::new(),
        bearer_token: TOKEN.into(),
        route: weft_storage::pairings::PairingRoute::SshLoopback,
        enabled: true,
    };
    owner
        .storage(move |store| {
            Box::pin(async move {
                store
                    .pairing_save(record)
                    .await
                    .map(|_| ())
                    .map_err(|_| weft_core::ConnectError::unavailable("save pairing"))
            })
        })
        .await
        .expect("save test pairing");
}

async fn spawn_ingress_with_health(
    env: &IsolatedEnv,
    initial_slot: &str,
    health_listen: SocketAddr,
) -> (ManagedChild, IngressEndpoints, SocketAddr) {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_trove-nas"));
    cmd.arg("--config")
        .arg(&env.config_path)
        .arg("ingress")
        .arg("--slots-dir")
        .arg(&env.slots_dir)
        .arg("--analyzer-sockets-dir")
        .arg(&env.analyzer_sockets_dir)
        .arg("--client-sockets-dir")
        .arg(&env.client_sockets_dir)
        .arg("--initial-slot")
        .arg(initial_slot)
        .arg("--drain-grace-secs")
        .arg("5")
        .arg("--health-listen")
        .arg(health_listen.to_string());
    let mut child = ManagedChild::spawn("trove-nas-ingress-1", cmd);
    let ready = child.read_json_line(WAIT).await;
    assert_eq!(ready["ingress"], json!(true));
    let endpoints = IngressEndpoints {
        listen: ready["listen"]
            .as_str()
            .expect("ingress listen")
            .parse()
            .expect("ingress listen addr"),
        platform_socket: PathBuf::from(
            ready["platform_socket"]
                .as_str()
                .expect("ingress platform_socket"),
        ),
        management_socket: PathBuf::from(
            ready["management_socket"]
                .as_str()
                .expect("ingress management_socket"),
        ),
        control_socket: PathBuf::from(
            ready["control_socket"]
                .as_str()
                .expect("ingress control_socket"),
        ),
    };
    let health_addr: SocketAddr = ready["health"]
        .as_str()
        .expect("ingress health addr")
        .parse()
        .expect("parse ingress health addr");
    (child, endpoints, health_addr)
}

async fn spawn_ingress_handoff_receive_with_health(
    env: &IsolatedEnv,
    health_listen: SocketAddr,
) -> (ManagedChild, PathBuf, SocketAddr) {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_trove-nas"));
    cmd.arg("--config")
        .arg(&env.config_path)
        .arg("ingress")
        .arg("--slots-dir")
        .arg(&env.slots_dir)
        .arg("--analyzer-sockets-dir")
        .arg(&env.analyzer_sockets_dir)
        .arg("--client-sockets-dir")
        .arg(&env.client_sockets_dir)
        .arg("--handoff-receive")
        .arg("--drain-grace-secs")
        .arg("5")
        .arg("--health-listen")
        .arg(health_listen.to_string());
    let mut child = ManagedChild::spawn("trove-nas-ingress-next", cmd);
    let ready = child.read_json_line(WAIT).await;
    assert_eq!(ready["handoff_receive"], json!(true));
    let handoff_sock = PathBuf::from(
        ready["handoff_socket"]
            .as_str()
            .expect("handoff_socket path"),
    );
    let health_addr: SocketAddr = ready["health"]
        .as_str()
        .expect("ingress next health addr")
        .parse()
        .expect("parse ingress next health addr");
    (child, handoff_sock, health_addr)
}

async fn assert_healthz_ok(addr: SocketAddr) {
    tokio::time::timeout(WAIT, async {
        loop {
            if let Ok(mut stream) = TcpStream::connect(addr).await {
                let req =
                    format!("GET /healthz HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n");
                if stream.write_all(req.as_bytes()).await.is_ok() {
                    let mut reader = BufReader::new(stream);
                    let mut status_line = String::new();
                    if reader.read_line(&mut status_line).await.is_ok()
                        && status_line.starts_with("HTTP/1.1 200")
                    {
                        return;
                    }
                }
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for HTTP 200 on http://{addr}/healthz"));
}

fn current_epoch_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock after unix epoch")
        .as_millis() as i64
}

fn provider_hold_remote_key(workspace: &str, provider: &str, account: &str) -> String {
    let key = serde_json::to_vec(&("provider-hold.v1", workspace, provider, account))
        .expect("serialize provider-hold remote key");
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
        .expect("count_table_rows query")
        .expect("count_table_rows row");
    row.try_get::<i64>("", "cnt").expect("count_table_rows cnt")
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
        .expect("read_provider_hold_until query")?;
    let payload: Vec<u8> = row.try_get("", "payload").expect("provider-hold payload");
    let parsed: serde_json::Value =
        serde_json::from_slice(&payload).expect("parse provider-hold payload");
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
        .expect("read_provider_window_until query")?;
    let payload: Vec<u8> = row.try_get("", "payload").expect("provider-window payload");
    let parsed: serde_json::Value =
        serde_json::from_slice(&payload).expect("parse provider-window payload");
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
            &serde_json::to_vec(&("provider-window", workspace, provider, remote_key))
                .expect("serialize provider-window id")
        )
        .to_hex()
    );
    let payload = serde_json::to_vec(&json!({
        "version": 1,
        "instance": instance_hash,
        "until_ms": null
    }))
    .expect("serialize provider-window payload");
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
            p::material_origin_scope(&origin).expect("material origin scope"),
            sel_bytes.clone(),
        )
        .expect("selection material"),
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
    let scope = p::binding_digest(&binding).expect("binding digest");
    let op_id = uuid::Uuid::now_v7();
    let operation_ref = p::OperationRef {
        id: op_id,
        key: selection.selected.clone(),
    };
    let execution = p::Execution {
        source: p::StatePart::new(fmt.clone(), scope, b"paid-item:1".to_vec())
            .expect("source state part"),
        selection: p::StatePart::new(fmt, scope, sel_bytes).expect("selection state part"),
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
        route: Some(direct_route()).into(),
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
    let quote_proto = quoted
        .quote
        .into_option()
        .expect("quote proposal in receipt");
    let quote_wire: p::QuoteProposal = quote_proto.try_into().expect("decode quote proposal");

    let confirmation_id = uuid::Uuid::now_v7();
    let consent = p::Consent {
        confirmation_id,
        operation_revision: quote_wire.operation_revision,
        quote_digest: p::digest(&quote_wire).expect("quote digest"),
        request_digest: quote_wire.request_digest,
        confirmation_digest: p::digest(&quote_wire.confirmation).expect("confirmation digest"),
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
        .expect("read_external_dispatch_phase query")?;
    let phase: String = row.try_get("", "phase").expect("dispatch phase");
    let uncertainty: Option<String> = row
        .try_get("", "uncertainty")
        .expect("dispatch uncertainty");
    Some((phase, uncertainty))
}
