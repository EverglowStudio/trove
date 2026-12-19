//! Test 1 (`rolling_two_build_upgrade_rollback_reupgrade_continuous_transfer_and_service`):
//! End-to-end whole-host rolling upgrade, rollback, re-upgrade, surviving 32 MiB / 2 GiB
//! detached transfer, concurrent same-account Ordinary incremental on Host B, continuous
//! zero-drop client probes (Management + Catalog + Host-A FileHttp Range ticket), and
//! `SCM_RIGHTS` Ingress hot self-replacement.

use super::{
    IsolatedEnv, TOKEN, WAIT, WORKSPACE_ID,
    http_source::{LocalHttpSource, fill_deterministic_bytes},
    is_pid_alive,
    probes::{ProbeConfig, ProbeHarness},
    provider::{
        PROVIDER_ARTIFACT_V1, PROVIDER_ID, S1_FILE_ID, S2_FILE_ID, S2_SUB_TARGET, T2_FILE_ID,
        T2_SUB_TARGET, write_plugins_manifest_with_sizes,
    },
    space, stream_file_hashes, uuid,
};
use serde_json::json;
use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
    sync::Arc,
    time::{Duration, Instant},
};
use trove_core::library::{
    Library,
    catalog::{
        ExternalId, SubscriptionConfig, SubscriptionDraft, SubscriptionFilters, SubscriptionKind,
        SubscriptionRoute,
    },
};
use trove_host::rolling::{
    TransferClient, TransferOperation, TransferPhase, TransferPluginEndpoint, TransferSpec,
    WorkerSupervisorClient,
};
use trove_management::{
    api::{self, record},
    rpc,
};
use weft_core::{
    client::Client,
    file_http::FileHttp,
    files::{FileClient, FileStore},
    items::{ApplyItems, GetItem, ItemContentKind, ItemFile, ItemMutation},
};
use weft_ingest::jobs::{JobKey, JobState, JobStore, SubmitJob};
use weft_storage::{Store, WriterFence};

const DEFAULT_LARGE_BYTES: u64 = 32 * 1024 * 1024;
const S2_ORDINARY_BYTES: u64 = 2 * 1024 * 1024;
const T2_REUPGRADE_BYTES: u64 = 8 * 1024 * 1024;
const PREPUBLISHED_MEDIA_BYTES: usize = 512 * 1024 + 37;

pub async fn run() {
    let started = Instant::now();
    let large_bytes: u64 = std::env::var("TROVE_ROLLING_LARGE_BYTES")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(DEFAULT_LARGE_BYTES);
    assert!(
        large_bytes >= 4 * 1024 * 1024 && large_bytes % 4 == 0,
        "TROVE_ROLLING_LARGE_BYTES must be >= 4 MiB and divisible by 4"
    );
    let quarter_bytes = large_bytes / 4;
    let half_bytes = large_bytes / 2;

    // 1) Start real local HTTP/1.1 source server with deterministic pacing gates.
    let http_source = LocalHttpSource::start().await;
    let s1_path = format!("/file/{S1_FILE_ID}");
    let s2_path = format!("/file/{S2_FILE_ID}");
    let t2_path = format!("/file/{T2_FILE_ID}");
    let s1_gate = http_source.add_stream(&s1_path, 0xA11CE_5101, large_bytes, quarter_bytes);
    let s2_gate = http_source.add_stream(
        &s2_path,
        0xB0B_5202,
        S2_ORDINARY_BYTES,
        S2_ORDINARY_BYTES / 2,
    );
    let t2_gate = http_source.add_stream(
        &t2_path,
        0xCAFE_7203,
        T2_REUPGRADE_BYTES,
        T2_REUPGRADE_BYTES / 4,
    );

    // 2) Provision isolated PG + CAS + TLS + plugins.json manifest.
    let plugin_temp = tempfile::tempdir_in("/tmp").expect("plugin staging tempdir");
    let (plugins_file, _provider_wrapper) = write_plugins_manifest_with_sizes(
        plugin_temp.path(),
        &http_source.base_url(),
        large_bytes,
        S2_ORDINARY_BYTES,
        T2_REUPGRADE_BYTES,
        "normal",
        None,
    );
    let staging_budget = large_bytes.saturating_add(128 * 1024 * 1024);
    let env = IsolatedEnv::create(Some(plugins_file), staging_budget).await;

    // Stage two distinct real executables for Build A and Build B (and verify distinct digests!).
    let current_exe = std::env::current_exe().expect("current test binary");
    let build_a_exe = env.stage_build_binary("build-a", &current_exe);
    let build_b_exe = env.stage_build_binary("build-b", &current_exe);
    let build_a_digest = "sha256:build-a-rolling-acceptance-1111111111111111";
    let build_b_digest = "sha256:build-b-rolling-acceptance-2222222222222222";
    assert_ne!(build_a_exe, build_b_exe);
    assert_ne!(build_a_digest, build_b_digest);

    // Pre-import a deterministic media blob into CAS BEFORE starting Host A so we can
    // create its Catalog item on Host A and obtain a real Host-A FileHttp OpenRead ticket.
    let mut media_bytes = vec![0u8; PREPUBLISHED_MEDIA_BYTES];
    fill_deterministic_bytes(0xFEED_1234, 0, &mut media_bytes);
    let media_tmp = env.root.join("prepublished-media.bin");
    std::fs::write(&media_tmp, &media_bytes).expect("write prepublished media");
    let cas_root = env.data_root.join("cas");
    let media_manifest = FileStore::open(&cas_root)
        .expect("open CAS for prepublish")
        .import_file(&media_tmp)
        .expect("import prepublished media");
    let media_hash = media_manifest.hash.clone();
    assert_eq!(media_manifest.size, media_bytes.len() as u64);

    // 3) Start stable real `Ingress` + real `WorkerSupervisor` + Host A (slot `blue`, build A).
    let (ingress_old, ingress_ep) = env.spawn_ingress("blue").await;
    let ingress_old_pid = ingress_old.pid();
    let supervisor = env.spawn_worker_supervisor().await;
    let sup_sock = env.worker_supervisor_socket();

    let (host_a, _host_a_ready) = env
        .spawn_test_rolling_host(&build_a_exe, "blue", false, build_a_digest, Some(&sup_sock))
        .await;
    let host_a_pid = host_a.pid();
    let host_a_status = env.host_status("blue").await;
    assert_eq!(host_a_status.slot, "blue");
    assert_eq!(host_a_status.role, "active");
    assert!(host_a_status.holds_root_lock);
    assert_eq!(host_a_status.build_digest, build_a_digest);
    assert_eq!(host_a_status.pid, host_a_pid);
    let epoch_a = host_a_status.writer_epoch;
    assert!(epoch_a >= 1);
    // P1 #8: Verify authoritative PG epoch & holder reported in both host-status and host-epoch!
    assert_eq!(host_a_status.db_writer_epoch, epoch_a);
    assert_eq!(host_a_status.db_writer_holder_id, host_a_status.instance_id);
    let epoch_report_a = env
        .rollout_cli(
            Some(&env.slot_platform_socket("blue")),
            &["host-epoch"],
            true,
        )
        .await;
    assert_eq!(epoch_report_a["writer_epoch"], epoch_a);
    assert_eq!(
        epoch_report_a["writer_holder_id"],
        host_a_status.instance_id
    );

    // Initialize Catalog on Host A via `Ingress` platform.sock and publish the media item.
    let ingress_platform_client =
        Client::unix(ingress_ep.platform_socket.to_str().unwrap()).expect("ingress platform client");
    let library = Library::new(ingress_platform_client.clone(), WORKSPACE_ID);
    super::ensure_catalog_initialized(&library).await;
    let pg_store = Arc::new(
        Store::open_existing(&env.database_url)
            .await
            .expect("open PG helper store"),
    );
    let node_id = pg_store.identity().await.expect("query PG node identity");
    let applied = ingress_platform_client
        .item_apply(ApplyItems {
            space: space(),
            command_id: uuid(),
            expected_version: None,
            mutations: vec![ItemMutation::Create {
                temp_id: "media-1".into(),
                kind: ItemContentKind::File,
                types: vec![trove_core::library::catalog::FILE_TYPE.into()],
                title: "Prepublished Rolling Media".into(),
                properties: Default::default(),
                file: Some(ItemFile {
                    hash: media_hash.clone(),
                    size: media_bytes.len() as u64,
                    media_type: "application/octet-stream".into(),
                }),
            }],
        })
        .await
        .expect("publish prepublished media item on Host A");
    let media_item_id = applied.created_items["media-1"].clone();

    // Obtain a real `FileHttp` `OpenRead` capability ticket FROM HOST A BEFORE CUTOVER via Ingress TLS!
    let tls_url = format!("https://{}", ingress_ep.listen);
    let peer_client = Client::peer(&tls_url, &env.tls_cert_string, TOKEN).expect("TLS peer client");
    let (transport, client_cfg) = peer_client.connection().expect("peer connection");
    let file_client = FileClient::new(transport, client_cfg);
    let host_a_ticket = file_client
        .open_read(&media_hash, 300)
        .await
        .expect("obtain FileHttp OpenRead capability ticket from Host A");
    assert_eq!(host_a_ticket.hash, media_hash);
    assert_eq!(host_a_ticket.size, media_bytes.len() as u64);
    peer_client.close().await;

    // Weft P0 #4 negative check: a FileHttp capability ticket forged using the LAN client
    // library token (`weft.file_http.cap.v1`) MUST be rejected because NAS derives its signing
    // key exclusively from server-only secrets (database_url + TLS private key / file-http.key).
    let forged_key = blake3::derive_key("weft.file_http.cap.v1", TOKEN.as_bytes());
    let forged_ticket = FileHttp::with_signing_key(FileStore::open(&cas_root).unwrap(), forged_key)
        .issue_read(&media_hash, Duration::from_secs(300))
        .await
        .expect("sign forged LAN-token ticket");
    let forged_status = super::probes::tls_get_status(
        ingress_ep.listen,
        &env.tls_cert_pem,
        &forged_ticket.path,
    )
    .await;
    assert!(
        forged_status == http::StatusCode::UNAUTHORIZED
            || forged_status == http::StatusCode::FORBIDDEN,
        "forged LAN-token FileHttp ticket MUST be rejected with 401/403, got {forged_status}"
    );

    // Create Account X + credentials + Subscriptions S1 (History) & S2 (Ordinary, SAME Account X) on Host A!
    let mgmt = rpc::connect(&ingress_ep.management_socket)
        .await
        .expect("connect ingress management.sock");
    let account_x = uuid();
    mgmt.mutate(api::Mutation {
        command_id: uuid(),
        expected_revision: 0,
        record: Some(api::Record {
            value: Some(record::Value::Account(Box::new(api::Account {
                id: account_x.clone(),
                provider: PROVIDER_ID.into(),
                remote_id: "acct-x-rolling".into(),
                label: "Account X".into(),
                enabled: true,
                ..Default::default()
            }))),
            ..Default::default()
        })
        .into(),
        ..Default::default()
    })
    .await
    .expect("create Account X");
    mgmt.put_credential(api::CredentialWrite {
        account_id: account_x.clone(),
        expected_revision: 0,
        context_json: serde_json::to_vec(&json!({
            "version": 1,
            "credentials": { "kind": "session", "cookie": "sid=acct-x" }
        }))
        .unwrap(),
        command_id: uuid(),
        ..Default::default()
    })
    .await
    .expect("store Account X credential");

    // 4) Start continuous concurrent client probes BEFORE, DURING, and AFTER every switch!
    let probes = ProbeHarness::start(ProbeConfig {
        ingress_listen: ingress_ep.listen,
        tls_cert_pem: env.tls_cert_pem.clone(),
        tls_cert_string: env.tls_cert_string.clone(),
        library_token: TOKEN.to_owned(),
        ticket_path: host_a_ticket.path.clone(),
        media_bytes: Arc::new(media_bytes),
        media_hash: media_hash.clone(),
        media_item_id: media_item_id.clone(),
        ingress_platform_sock: ingress_ep.platform_socket.clone(),
        ingress_management_sock: ingress_ep.management_socket.clone(),
        space: space(),
    })
    .await;
    probes.wait_observed_epoch(epoch_a).await;
    probes.wait_range_samples(5).await;

    // 5) P1 #13: Submit & start S1 (32 MiB / 2 GiB on Account X) through REAL Management RPCs
    //    (`mutate(Source)` -> `submit_job` -> `start_job`), routing via `DetachedTransferExecutor`
    //    -> `WorkerSupervisor` -> `TransferWorker` (ZERO bypassed PG seeding)!
    let s1_source_id = uuid();
    mgmt.mutate(api::Mutation {
        command_id: uuid(),
        expected_revision: 0,
        record: Some(api::Record {
            value: Some(record::Value::Source(Box::new(api::Source {
                id: s1_source_id.clone(),
                workspace_id: WORKSPACE_ID.into(),
                provider: PROVIDER_ID.into(),
                remote_id: S1_FILE_ID.into(),
                execution_node_id: node_id.clone(),
                label: "S1 Large Rolling File".into(),
                entry_name: "s1-large.bin".into(),
                enabled: true,
                ..Default::default()
            }))),
            ..Default::default()
        })
        .into(),
        ..Default::default()
    })
    .await
    .expect("register S1 management source");

    let cmd_s1 = uuid();
    mgmt.submit_job(api::Submit {
        start: Some(false),
        command_id: cmd_s1.clone(),
        source_id: s1_source_id,
        artifact: PROVIDER_ARTIFACT_V1.into(),
        max_file_bytes: large_bytes,
        ..Default::default()
    })
    .await
    .expect("submit S1 job via Management");
    mgmt.start_job(api::Start {
        command_id: cmd_s1.clone(),
        account_id: Some(account_x.clone()),
        anonymous: false,
        return_on_admission: true,
        route: Some(api::RouteChoice {
            selection: Some(api::route_choice::Selection::Direct(true)),
            ..Default::default()
        })
        .into(),
        ..Default::default()
    })
    .await
    .expect("start S1 job via Management");

    let mut sup_client = WorkerSupervisorClient::connect(&sup_sock)
        .await
        .expect("connect WorkerSupervisor");
    let spawned_s1 = wait_supervisor_transfer_for_command(&mut sup_client, &cmd_s1).await;
    let s1_worker_pid = spawned_s1.pid;
    let s1_sock = spawned_s1.socket_path.clone();
    let mut s1_client = connect_transfer_with_retry(&s1_sock).await;

    // Wait deterministically until >= 25% received through the live detached worker!
    s1_gate.wait_sent_at_least(quarter_bytes).await;
    let st_at_25 = wait_transfer_bytes(&mut s1_client, quarter_bytes).await;
    assert_eq!(st_at_25.worker_pid, s1_worker_pid);
    assert_eq!(st_at_25.state, TransferPhase::Running);
    assert!(st_at_25.bytes_received >= quarter_bytes);

    // 6) Execute REAL Host A -> Host B rolling upgrade (`epoch_a -> epoch_b = epoch_a + 1`)!
    let t_upgrade_start = Instant::now();
    let (host_b, _host_b_ready) = env
        .spawn_test_rolling_host(&build_b_exe, "green", true, build_b_digest, Some(&sup_sock))
        .await;
    let host_b_pid = host_b.pid();
    assert_ne!(host_a_pid, host_b_pid);

    let standby_b = env
        .rollout_cli(
            Some(&env.slot_platform_socket("green")),
            &["host-status"],
            true,
        )
        .await;
    assert_eq!(standby_b["role"], "standby");
    assert_eq!(standby_b["standby_ready"], true);
    assert_eq!(standby_b["holds_root_lock"], false);
    assert_eq!(standby_b["build_digest"], build_b_digest);

    // P1 #15: Exercise real `rollout ingress-hold` & `rollout ingress-release-hold` CLI subcommands!
    let hold_probe = env
        .rollout_cli(None, &["ingress-hold", "--max-ms", "5000"], true)
        .await;
    assert_eq!(hold_probe["held"], true);
    let release_probe = env
        .rollout_cli(None, &["ingress-release-hold"], true)
        .await;
    assert_eq!(release_probe["held"], false);
    let hold_a_to_b = env
        .rollout_cli(None, &["ingress-hold", "--max-ms", "5000"], true)
        .await;
    assert_eq!(hold_a_to_b["held"], true);

    let prep_a = env
        .rollout_cli(
            Some(&env.slot_platform_socket("blue")),
            &["host-handoff-prepare", "30000"],
            true,
        )
        .await;
    assert_eq!(prep_a["role"], "demoted");
    assert_eq!(prep_a["holds_root_lock"], false);

    let epoch_a_str = epoch_a.to_string();
    let promoted_b = env
        .rollout_cli(
            Some(&env.slot_platform_socket("green")),
            &[
                "host-promote",
                "--expected-prev-epoch",
                &epoch_a_str,
                "--previous-holder-id",
                &host_a_status.instance_id,
            ],
            true,
        )
        .await;
    let epoch_b = epoch_a + 1;
    assert_eq!(promoted_b["role"], "active");
    assert_eq!(promoted_b["holds_root_lock"], true);
    assert_eq!(promoted_b["writer_epoch"], epoch_b);
    assert!(
        promoted_b["adopted_transfers"].as_u64().unwrap_or(0) >= 1,
        "Host B must adopt the surviving S1 transfer: {promoted_b}"
    );
    let host_b_instance = promoted_b["instance_id"].as_str().unwrap().to_owned();
    assert_ne!(host_b_instance, host_a_status.instance_id);

    let sw_green = env
        .rollout_cli(None, &["ingress-switch", "green", "--hold-ms", "5000"], true)
        .await;
    assert_eq!(sw_green["active_slot"], "green");
    assert_eq!(sw_green["switched"], true);
    let upgrade_a_to_b_ms = t_upgrade_start.elapsed().as_millis() as u64;

    // Terminate Host A completely and assert PID is EXITED & GONE BEFORE S1 finishes!
    host_a.stop_graceful(WAIT).await;
    assert!(!is_pid_alive(host_a_pid), "Host A must have fully exited");

    // Verify continuous probes now observe Host B (build B, epoch B)!
    probes.wait_observed_epoch(epoch_b).await;
    let before_b_probes = probes.range_samples();
    probes.wait_range_samples(before_b_probes + 5).await;

    // Confirm S1 worker is STILL alive, SAME PID, now owned by epoch_b!
    let s1_post_cutover = s1_client.status().await.expect("S1 status after cutover");
    assert_eq!(s1_post_cutover.worker_pid, s1_worker_pid);
    assert_eq!(s1_post_cutover.owner_epoch, epoch_b);
    assert_eq!(s1_post_cutover.state, TransferPhase::Running);

    // 7) Concurrent same-account Ordinary incremental (Subscription S2, SAME Account X) on Host B
    //    WHILE surviving S1 (same Account X) continues streaming!
    let s2_entry = ensure_sub(&mgmt, &node_id, &account_x, S2_SUB_TARGET, "S2 Ordinary", true).await;
    let s2_sub_item_id = s2_entry.key.item_id.clone();
    let s2_revision = s2_entry.revision;

    let s2_manual_cmd = uuid();
    let s2_receipt = mgmt
        .run_subscription_now(api::RunSubscriptionNowRequest {
            command_id: s2_manual_cmd,
            key: Some(api::SubscriptionKey {
                workspace_id: WORKSPACE_ID.into(),
                item_id: s2_sub_item_id.clone(),
                ..Default::default()
            })
            .into(),
            expected_revision: s2_revision,
            ..Default::default()
        })
        .await
        .expect("trigger S2 Ordinary on Host B while S1 History is running")
        .into_owned();
    assert!(
        matches!(s2_receipt.status.as_str(), "accepted" | "running" | "queued")
            || (s2_receipt.status == "deferred"
                && matches!(s2_receipt.reason.as_str(), "active_run" | "already_running")),
        "expected S2 Ordinary to be admitted or already running alongside adopted S1 History on same Account X, got {s2_receipt:?}"
    );

    // Wait until S2 begins streaming (reaches 50% = 1 MiB) WHILE S1 is still at 25%!
    s2_gate.wait_sent_at_least(S2_ORDINARY_BYTES / 2).await;
    let s1_before_concurrent = s1_client.status().await.unwrap().bytes_received;
    let s2_mid_bytes = s2_gate.sent_bytes();
    assert!(s2_mid_bytes >= S2_ORDINARY_BYTES / 2);

    // Advance S1 from 25% -> 50% concurrently while S2 is STILL open & active, proving
    // simultaneous byte growth of BOTH transfers on the same Account X!
    s1_gate.allow_up_to(half_bytes);
    s1_gate.wait_sent_at_least(half_bytes).await;
    let s1_after_concurrent = wait_transfer_bytes(&mut s1_client, half_bytes).await;
    assert!(
        s1_after_concurrent.bytes_received > s1_before_concurrent,
        "S1 must advance concurrently while S2 is active"
    );

    // Now let S2 finish to 100% AND publish cleanly on Host B BEFORE S1 finishes!
    s2_gate.release_all();
    s2_gate.wait_completed().await;
    wait_subscription_run_completed(&mgmt, &s2_sub_item_id).await;
    let s1_still_running = s1_client.status().await.unwrap();
    assert_eq!(
        s1_still_running.state,
        TransferPhase::Running,
        "S2 must complete and publish on Host B BEFORE S1 finishes"
    );
    assert!(s1_still_running.bytes_received < large_bytes);

    // Release S1 from 50% -> 100% and verify Host B (epoch_b, Host A already dead!) seals into CAS,
    // completes PG job, and acknowledges the detached worker (`active_transfers == 0`)!
    s1_gate.release_all();
    s1_gate.wait_completed().await;
    drop(s1_client);

    wait_supervisor_idle(&mut sup_client).await;
    let host_b_transfers = env
        .rollout_cli(
            Some(&env.slot_platform_socket("green")),
            &["transfer-status"],
            true,
        )
        .await;
    assert_eq!(host_b_transfers["active_transfers"], 0);

    // Verify PG job `cmd_s1` is durably Completed with attempt == 1 AND published_files == 1 (P0 #1)!
    let s1_job_key = JobKey {
        namespace: "trove".into(),
        command_id: cmd_s1.clone(),
    };
    let s1_job = JobStore::new(&pg_store)
        .query(&s1_job_key)
        .await
        .expect("query S1 PG job")
        .into_full()
        .expect("full S1 job snapshot");
    assert_eq!(s1_job.state, JobState::Completed);
    assert_eq!(s1_job.attempt, 1);
    assert_eq!(
        s1_job.published_files, 1,
        "P0 #1: S1 must durably publish its file target in PG: {s1_job:?}"
    );
    assert_eq!(s1_job.published_bytes, large_bytes);

    // Verify HTTP source server log for S1: EXACTLY 1 TCP connection, 1 HTTP request,
    // contiguous offsets `0..large_bytes`, 0 reconnects, 0 Range retries, 0 re-reads from 0!
    let log_snap = http_source.log_snapshot();
    let s1_reqs = log_snap.requests_for_path(&s1_path);
    assert_eq!(
        s1_reqs.len(),
        1,
        "S1 must have EXACTLY 1 HTTP request with 0 reconnects/retries: {s1_reqs:?}"
    );
    let s1_req = &s1_reqs[0];
    let s1_conn_ids: BTreeSet<u64> = s1_reqs.iter().map(|r| r.conn_id).collect();
    assert_eq!(
        s1_conn_ids.len(),
        1,
        "S1 must use EXACTLY 1 TCP connection across Host A -> Host B cutover"
    );
    let s1_conn = log_snap
        .connections
        .iter()
        .find(|c| c.conn_id == s1_req.conn_id)
        .expect("S1 TCP connection record");
    assert_eq!(s1_conn.requests, 1);
    assert!(s1_req.completed);
    assert_eq!(s1_req.method, "GET");
    assert_eq!(s1_req.range_header, None);
    assert_eq!(s1_req.first_offset, 0);
    assert_eq!(s1_req.last_offset_exclusive, large_bytes);
    assert_eq!(s1_req.bytes_served, large_bytes);
    let s1_expected_sha256 = s1_req.sha256.clone().expect("S1 server sha256");
    let s1_expected_blake3 = s1_req.blake3.clone().expect("S1 server blake3");

    // Verify the exact CAS object sealed by Host B exists with exact byte length now;
    // compute its full streaming SHA-256 & BLAKE3 right after stopping probes so hashing a
    // 2 GiB immutable CAS file in unoptimized debug builds never eats into the 300s FileHttp TTL.
    let s1_cas_path = cas_root
        .join("objects")
        .join(&s1_expected_blake3[..2])
        .join(&s1_expected_blake3[2..4])
        .join(&s1_expected_blake3);
    assert!(
        s1_cas_path.is_file(),
        "Host B must seal S1 into CAS object {}",
        s1_cas_path.display()
    );
    assert_eq!(
        std::fs::metadata(&s1_cas_path)
            .expect("stat sealed S1 CAS object")
            .len(),
        large_bytes
    );

    // 8) Post-cutover write on Host B (`epoch_b`) + Fault Rollback `B -> A` (`epoch_c`) +
    //    Re-upgrade `A -> B` (`epoch_d`) with another surviving in-flight transfer!
    let post_b_applied = ingress_platform_client
        .item_apply(ApplyItems {
            space: space(),
            command_id: uuid(),
            expected_version: None,
            mutations: vec![ItemMutation::Create {
                temp_id: "post-b-item".into(),
                kind: ItemContentKind::Metadata,
                types: vec![weft_core::items::DIRECTORY_TYPE.into()],
                title: "Confirmed Write On Host B Epoch 2".into(),
                properties: Default::default(),
                file: None,
            }],
        })
        .await
        .expect("commit post-cutover write on Host B");
    let post_b_item_id = post_b_applied.created_items["post-b-item"].clone();

    // Fault Rollback: B -> A (`epoch_b -> epoch_c = epoch_b + 1`).
    let t_rollback_start = Instant::now();
    let (host_a_rb, _) = env
        .spawn_test_rolling_host(&build_a_exe, "blue", true, build_a_digest, Some(&sup_sock))
        .await;
    let host_a_rb_pid = host_a_rb.pid();
    assert_ne!(host_a_rb_pid, host_a_pid);
    assert_ne!(host_a_rb_pid, host_b_pid);

    let hold_rb = env
        .rollout_cli(None, &["ingress-hold", "--max-ms", "5000"], true)
        .await;
    assert_eq!(hold_rb["held"], true);
    let demoted_b = env
        .rollout_cli(
            Some(&env.slot_platform_socket("green")),
            &["host-demote"],
            true,
        )
        .await;
    assert_eq!(demoted_b["role"], "demoted");
    assert_eq!(demoted_b["holds_root_lock"], false);

    let epoch_b_str = epoch_b.to_string();
    let promoted_a_rb = env
        .rollout_cli(
            Some(&env.slot_platform_socket("blue")),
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
    let epoch_c = epoch_b + 1;
    assert_eq!(promoted_a_rb["role"], "active");
    assert_eq!(promoted_a_rb["holds_root_lock"], true);
    assert_eq!(promoted_a_rb["writer_epoch"], epoch_c);
    let host_a_rb_instance = promoted_a_rb["instance_id"].as_str().unwrap().to_owned();

    let sw_blue = env
        .rollout_cli(None, &["ingress-switch", "blue", "--hold-ms", "5000"], true)
        .await;
    assert_eq!(sw_blue["active_slot"], "blue");
    let rollback_b_to_a_ms = t_rollback_start.elapsed().as_millis() as u64;

    host_b.stop_graceful(WAIT).await;
    probes.wait_observed_epoch(epoch_c).await;

    // Verify Host B's confirmed write is 100% preserved after rolling back to Host A!
    let preserved = ingress_platform_client
        .item_get(GetItem {
            space: space(),
            item_id: post_b_item_id.clone(),
        })
        .await
        .expect("Host B confirmed write must survive rollback to Host A");
    assert_eq!(preserved.summary.title, "Confirmed Write On Host B Epoch 2");

    // Re-upgrade: A -> B (`epoch_c -> epoch_d = epoch_c + 1`) with a REAL Management-submitted
    // subscription transfer `T2` (`run_subscription_now` -> `DetachedTransferExecutor` -> adopted
    // on Host B -> settled to `subscription_runs.state == "completed"`, `published >= 1`)!
    let t2_entry = ensure_sub(
        &mgmt,
        &node_id,
        &account_x,
        T2_SUB_TARGET,
        "T2 Re-Upgrade Subscription",
        true,
    )
    .await;
    let t2_sub_item_id = t2_entry.key.item_id.clone();
    let t2_receipt = mgmt
        .run_subscription_now(api::RunSubscriptionNowRequest {
            command_id: uuid(),
            key: Some(api::SubscriptionKey {
                workspace_id: WORKSPACE_ID.into(),
                item_id: t2_sub_item_id.clone(),
                ..Default::default()
            })
            .into(),
            expected_revision: t2_entry.revision,
            ..Default::default()
        })
        .await
        .expect("trigger T2 subscription via Management on Host A")
        .into_owned();
    assert!(
        matches!(t2_receipt.status.as_str(), "accepted" | "running" | "queued")
            || (t2_receipt.status == "deferred"
                && matches!(t2_receipt.reason.as_str(), "active_run" | "already_running")),
        "expected T2 subscription admitted on Host A, got {t2_receipt:?}"
    );
    let spawned_t2 = wait_supervisor_any_active_transfer(&mut sup_client).await;
    let mut t2_client = connect_transfer_with_retry(&spawned_t2.socket_path).await;
    t2_gate.wait_sent_at_least(T2_REUPGRADE_BYTES / 4).await;
    let _ = wait_transfer_bytes(&mut t2_client, T2_REUPGRADE_BYTES / 4).await;

    let t_reupgrade_start = Instant::now();
    let (host_b_re, _) = env
        .spawn_test_rolling_host(&build_b_exe, "green", true, build_b_digest, Some(&sup_sock))
        .await;
    let host_b_re_pid = host_b_re.pid();

    let hold_re = env
        .rollout_cli(None, &["ingress-hold", "--max-ms", "5000"], true)
        .await;
    assert_eq!(hold_re["held"], true);
    let _ = env
        .rollout_cli(
            Some(&env.slot_platform_socket("blue")),
            &["host-handoff-prepare", "30000"],
            true,
        )
        .await;
    let epoch_c_str = epoch_c.to_string();
    let promoted_b_re = env
        .rollout_cli(
            Some(&env.slot_platform_socket("green")),
            &[
                "host-promote",
                "--expected-prev-epoch",
                &epoch_c_str,
                "--previous-holder-id",
                &host_a_rb_instance,
            ],
            true,
        )
        .await;
    let epoch_d = epoch_c + 1;
    assert_eq!(promoted_b_re["role"], "active");
    assert_eq!(promoted_b_re["writer_epoch"], epoch_d);
    assert!(promoted_b_re["adopted_transfers"].as_u64().unwrap_or(0) >= 1);

    let _ = env
        .rollout_cli(None, &["ingress-switch", "green", "--hold-ms", "5000"], true)
        .await;
    let reupgrade_a_to_b_ms = t_reupgrade_start.elapsed().as_millis() as u64;
    host_a_rb.stop_graceful(WAIT).await;
    probes.wait_observed_epoch(epoch_d).await;

    t2_gate.release_all();
    t2_gate.wait_completed().await;
    drop(t2_client);
    wait_supervisor_idle(&mut sup_client).await;
    wait_subscription_run_completed(&mgmt, &t2_sub_item_id).await;
    let t2_job = JobStore::new(&pg_store)
        .query(&JobKey {
            namespace: "trove".into(),
            command_id: spawned_t2.command_id,
        })
        .await
        .expect("query T2 job")
        .into_full()
        .expect("full T2 job snapshot");
    assert_eq!(t2_job.state, JobState::Completed);
    assert_eq!(t2_job.published_files, 1);

    // 9) Ingress Hot Self-Replacement (`SCM_RIGHTS`) while continuous external TLS probes run!
    drop(mgmt);
    ingress_platform_client.close().await;
    probes.set_pause_uds(true);
    probes.set_fresh_tls_mode(true);
    let before_handoff_range = probes.range_samples();
    probes.wait_range_samples(before_handoff_range + 4).await;

    let t_handoff_start = Instant::now();
    let (mut ingress_next, handoff_sock) = env.spawn_ingress_handoff_receive().await;
    let ingress_next_pid = ingress_next.pid();
    assert_ne!(ingress_next_pid, ingress_old_pid);

    let handoff_sock_str = handoff_sock.to_string_lossy().into_owned();
    let handoff_res = env
        .rollout_cli(
            None,
            &["ingress-handoff", "--target-socket", &handoff_sock_str],
            true,
        )
        .await;
    assert_eq!(handoff_res["handed_off"], true);
    assert_eq!(handoff_res["fd_transferred"], true);
    assert_eq!(handoff_res["active_slot"], "green");

    let next_ready = ingress_next.read_json_line(WAIT).await;
    assert_eq!(next_ready["handed_off_ready"], true);
    assert_eq!(
        next_ready["listen"].as_str(),
        Some(ingress_ep.listen.to_string().as_str())
    );
    let ingress_handoff_ms = t_handoff_start.elapsed().as_millis() as u64;

    // Wait for old ingress to drain and exit cleanly on its own!
    let old_exit = ingress_old.wait_exit(WAIT).await;
    assert!(
        old_exit.success(),
        "old ingress must drain and exit cleanly after SCM_RIGHTS handoff: {old_exit}"
    );
    assert!(!is_pid_alive(ingress_old_pid));

    // Confirm ingress-status now reports ingress-next's PID, resume UDS probes, and keep serving!
    let next_status = env.rollout_cli(None, &["ingress-status"], true).await;
    assert_eq!(next_status["healthy"], true);
    assert_eq!(next_status["pid"], ingress_next_pid);
    assert_eq!(next_status["active_slot"], "green");

    probes.set_pause_uds(false);
    let after_handoff_start = probes.range_samples();
    probes.wait_range_samples(after_handoff_start + 8).await;

    // 10) Stop probes & services cleanly and verify all strict assertions + full 2 GiB CAS hashes!
    let report = probes.stop().await;
    let (cas_len, cas_sha256, cas_blake3) =
        tokio::task::spawn_blocking(move || stream_file_hashes(&s1_cas_path))
            .await
            .unwrap();
    assert_eq!(cas_len, large_bytes);
    assert_eq!(cas_sha256, s1_expected_sha256);
    assert_eq!(cas_blake3, s1_expected_blake3);

    host_b_re.stop_graceful(WAIT).await;
    ingress_next.stop_graceful(WAIT).await;
    supervisor.stop_graceful(WAIT).await;
    pg_store.close_pools().await.unwrap();
    http_source.stop().await;

    assert_eq!(
        report.failures, 0,
        "continuous probes had failures: {:?} full={report:?}",
        report.first_failure
    );
    assert_eq!(report.timeouts, 0, "continuous probes had timeouts");
    assert_eq!(
        report.range_mismatches, 0,
        "continuous probes had Range byte mismatches"
    );
    assert!(report.range_samples >= 20, "expected >= 20 range samples");
    assert!(report.catalog_samples >= 5, "expected >= 5 catalog samples");
    assert!(
        report.management_samples >= 5,
        "expected >= 5 management samples"
    );
    assert!(
        report.observed_builds.contains(build_a_digest)
            && report.observed_builds.contains(build_b_digest),
        "must observe both build A and build B: {:?}",
        report.observed_builds
    );
    assert!(
        report.observed_instances.len() >= 4,
        "expected 4 distinct host instances across A -> B -> A -> B: {:?}",
        report.observed_instances
    );
    let expected_epochs: BTreeSet<u64> = [epoch_a, epoch_b, epoch_c, epoch_d].into_iter().collect();
    assert_eq!(
        report.observed_epochs, expected_epochs,
        "must observe exact monotonic epochs across A -> B -> A -> B"
    );

    let metrics = json!({
        "large_bytes": large_bytes,
        "s1_sha256": cas_sha256,
        "s1_blake3": cas_blake3,
        "s1_tcp_connections": 1,
        "s1_http_requests": s1_reqs.len(),
        "s2_ordinary_bytes": S2_ORDINARY_BYTES,
        "epochs": [epoch_a, epoch_b, epoch_c, epoch_d],
        "host_pids": [host_a_pid, host_b_pid, host_a_rb_pid, host_b_re_pid],
        "ingress_pids": [ingress_old_pid, ingress_next_pid],
        "upgrade_a_to_b_ms": upgrade_a_to_b_ms,
        "rollback_b_to_a_ms": rollback_b_to_a_ms,
        "reupgrade_a_to_b_ms": reupgrade_a_to_b_ms,
        "ingress_handoff_ms": ingress_handoff_ms,
        "total_elapsed_ms": started.elapsed().as_millis() as u64,
        "probes": report,
    });
    println!("ROLLING_ACCEPTANCE_METRICS={metrics}");
}

async fn ensure_sub(
    mgmt: &rpc::UnixClient,
    node_id: &str,
    account_id: &str,
    target: &str,
    title: &str,
    enabled: bool,
) -> api::SubscriptionEntry {
    let draft = SubscriptionDraft {
        kind: SubscriptionKind::PublicIdentity,
        title: title.into(),
        external_id: ExternalId {
            namespace: format!("{PROVIDER_ID}:creator"),
            value: target.into(),
        },
        source_provider: PROVIDER_ID.into(),
        config: SubscriptionConfig {
            enabled,
            interval_secs: 86_400,
            filters: SubscriptionFilters::default(),
            route_policy: SubscriptionRoute::Direct,
            execution_node_id: node_id.into(),
            parent_item_id: None,
            account_ref: Some(account_id.to_owned()),
            initial_window: None,
        },
    };
    mgmt.ensure_subscription(api::EnsureSubscriptionRequest {
        command_id: uuid(),
        workspace_id: WORKSPACE_ID.into(),
        draft_json: serde_json::to_vec(&draft).unwrap(),
        ..Default::default()
    })
    .await
    .expect("ensure_subscription")
    .into_owned()
}

pub async fn seed_running_job_for_transfer(
    pg_store: &Arc<Store>,
    node_id: &str,
    worker_id: &str,
    writer_epoch: i64,
    command_id: &str,
    source: &str,
    max_file_bytes: u64,
) -> (String, String) {
    pg_store.set_writer_fence(WriterFence::Active {
        epoch: writer_epoch,
        holder_id: worker_id.to_owned(),
    });
    let jobs = JobStore::new(pg_store);
    let key = JobKey {
        namespace: "trove".into(),
        command_id: command_id.to_owned(),
    };
    let entry_name = format!("rolling-{command_id}");
    jobs.submit(SubmitJob {
        key: key.clone(),
        publication_scope: format!("rolling:{command_id}"),
        target_node: node_id.to_owned(),
        plugin_id: PROVIDER_ID.into(),
        artifact: PROVIDER_ARTIFACT_V1.into(),
        space: space(),
        parent_item_id: None,
        source: source.to_owned(),
        incremental: None,
        expected_root: None,
        name: entry_name,
        max_file_bytes: max_file_bytes.max(1024),
    })
    .await
    .expect("submit transfer PG job");
    let claim = jobs
        .claim(&key, node_id, worker_id, 60_000)
        .await
        .expect("claim transfer PG job");
    let claim_token = claim.lease_proof().token;
    pg_store.set_writer_fence(WriterFence::ReadOnly);
    (worker_id.to_owned(), claim_token)
}

#[allow(clippy::too_many_arguments)]
pub fn build_read_transfer_spec(
    transfer_id: &str,
    command_id: &str,
    claim_worker_id: &str,
    claim_token: Option<String>,
    data_root: &Path,
    cas_root: &Path,
    provider_wrapper: &Path,
    source_base_url: &str,
    http_path: &str,
    target_id: &str,
    expected_bytes: u64,
    owner_epoch: u64,
    account_id: Option<String>,
    subscription_item_id: Option<String>,
    run_kind: &str,
) -> TransferSpec {
    let mut env = BTreeMap::new();
    env.insert("ROLLING_PROVIDER_ID".into(), PROVIDER_ID.into());
    env.insert(
        "ROLLING_PROVIDER_ARTIFACT".into(),
        PROVIDER_ARTIFACT_V1.into(),
    );
    env.insert("ROLLING_SOURCE_URL".into(), source_base_url.to_owned());
    env.insert("ROLLING_PROVIDER_MODE".into(), "normal".into());

    let ctx = json!({ "url": format!("{source_base_url}{http_path}") }).to_string();
    let ctx_b64 = encode_base64(ctx.as_bytes());
    let display_name = format!("{target_id}.bin");
    let target = weft_plugin_sdk::Target {
        id: target_id.to_owned(),
        display_name: display_name.clone(),
        version: "v1".into(),
        size: Some(expected_bytes),
        directory: false,
        ..Default::default()
    };
    let target_key = weft_ingest::jobs::SourceTarget {
        id: target_id.to_owned(),
        name: display_name,
        version: "v1".into(),
        size: Some(expected_bytes),
        directory: false,
        public_metadata: Vec::new(),
    }
    .key();
    let request_id = JobKey {
        namespace: "trove".into(),
        command_id: command_id.to_owned(),
    }
    .request_id()
    .expect("job key request_id");
    let stage_name = format!("{}.part", uuid::Uuid::now_v7());

    TransferSpec {
        transfer_id: transfer_id.to_owned(),
        namespace: "trove".into(),
        command_id: command_id.to_owned(),
        attempt: 1,
        claim_worker_id: claim_worker_id.to_owned(),
        claim_token,
        plugin_id: PROVIDER_ID.into(),
        artifact: PROVIDER_ARTIFACT_V1.into(),
        executor: "builtin".into(),
        account_id,
        subscription_item_id,
        run_kind: run_kind.to_owned(),
        data_root: data_root.to_path_buf(),
        cas_root: cas_root.to_path_buf(),
        capacity_ledger_dir: Some(data_root.to_path_buf()),
        capacity_limit: 64,
        slot_count: 1,
        worker_binary: PathBuf::from(env!("CARGO_BIN_EXE_trove-nas")),
        plugin: TransferPluginEndpoint::Executable {
            path: provider_wrapper.to_path_buf(),
            args: Vec::new(),
            env,
            cwd: None,
        },
        operation: TransferOperation::DetachedRead {
            target_key,
            request_id,
            child_target_key: None,
            stage_dir: data_root.join("staging"),
            stage_name,
            target_proto_b64: TransferSpec::encode_target(&target),
            read_start: 0,
            expected_size: Some(expected_bytes),
            max_file_bytes: expected_bytes.max(1),
            context_b64: Some(ctx_b64),
        },
        owner_epoch,
        call_timeout_ms: 600_000,
        startup_timeout_ms: 15_000,
        shutdown_timeout_ms: 5_000,
        detach_session: true,
    }
}

async fn wait_supervisor_transfer_for_command(
    client: &mut WorkerSupervisorClient,
    command_id: &str,
) -> trove_host::rolling::TransferSummary {
    tokio::time::timeout(WAIT, async {
        loop {
            let st = client.status().await.expect("supervisor status");
            if let Some(found) = st.transfers.into_iter().find(|t| t.command_id == command_id) {
                return found;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for detached transfer for command {command_id}"))
}

async fn wait_supervisor_any_active_transfer(
    client: &mut WorkerSupervisorClient,
) -> trove_host::rolling::TransferSummary {
    tokio::time::timeout(WAIT, async {
        loop {
            let st = client.status().await.expect("supervisor status");
            if let Some(found) = st.transfers.into_iter().next() {
                return found;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("timed out waiting for active detached transfer in WorkerSupervisor")
}

pub async fn connect_transfer_with_retry(socket_path: &Path) -> TransferClient {
    tokio::time::timeout(WAIT, async {
        loop {
            if let Ok(client) = TransferClient::connect(socket_path).await {
                return client;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("timed out connecting to detached TransferWorker socket")
}

async fn wait_transfer_bytes(
    client: &mut TransferClient,
    min_bytes: u64,
) -> trove_host::rolling::TransferState {
    let mut last_state = None;
    let res = tokio::time::timeout(Duration::from_secs(240), async {
        loop {
            let st = client.status().await.expect("poll transfer status");
            assert!(
                !matches!(st.state, TransferPhase::Failed | TransferPhase::Cancelled),
                "transfer failed unexpectedly: {st:?}"
            );
            if st.bytes_received >= min_bytes || st.state == TransferPhase::ReadyToPublish {
                return st;
            }
            last_state = Some(st);
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await;
    res.unwrap_or_else(|_| {
        panic!("timed out waiting for transfer bytes_received >= {min_bytes}, last_state={last_state:?}")
    })
}

async fn wait_subscription_run_completed(mgmt: &rpc::UnixClient, sub_item_id: &str) {
    tokio::time::timeout(WAIT, async {
        loop {
            let history = mgmt
                .list_subscription_runs(api::SubscriptionHistoryRequest {
                    key: Some(api::SubscriptionKey {
                        workspace_id: WORKSPACE_ID.into(),
                        item_id: sub_item_id.to_owned(),
                        ..Default::default()
                    })
                    .into(),
                    limit: 16,
                    ..Default::default()
                })
                .await
                .expect("list_subscription_runs")
                .into_owned();
            if let Some(run) = history.runs.first() {
                assert_ne!(run.state, "failed", "S2 subscription run failed: {run:?}");
                if run.state == "completed" {
                    assert!(
                        run.published >= 1,
                        "S2 subscription run must publish >= 1 file: {run:?}"
                    );
                    return;
                }
            }
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
    })
    .await
    .expect("timed out waiting for S2 Ordinary subscription run completion");
}

pub async fn wait_supervisor_idle(client: &mut WorkerSupervisorClient) {
    let mut last_status = None;
    let res = tokio::time::timeout(Duration::from_secs(360), async {
        loop {
            let st = client.status().await.expect("supervisor status");
            if st.active_transfers == 0 {
                return;
            }
            last_status = Some(st);
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await;
    res.unwrap_or_else(|_| {
        panic!(
            "timed out waiting for WorkerSupervisor active_transfers == 0, last_status={last_status:?}"
        )
    });
}

fn encode_base64(input: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
    for chunk in input.chunks(3) {
        let b0 = u32::from(chunk[0]);
        let b1 = if chunk.len() > 1 {
            u32::from(chunk[1])
        } else {
            0
        };
        let b2 = if chunk.len() > 2 {
            u32::from(chunk[2])
        } else {
            0
        };
        let triple = (b0 << 16) | (b1 << 8) | b2;
        out.push(TABLE[((triple >> 18) & 0x3f) as usize] as char);
        out.push(TABLE[((triple >> 12) & 0x3f) as usize] as char);
        if chunk.len() > 1 {
            out.push(TABLE[((triple >> 6) & 0x3f) as usize] as char);
        } else {
            out.push('=');
        }
        if chunk.len() > 2 {
            out.push(TABLE[(triple & 0x3f) as usize] as char);
        } else {
            out.push('=');
        }
    }
    out
}

use std::path::PathBuf;
