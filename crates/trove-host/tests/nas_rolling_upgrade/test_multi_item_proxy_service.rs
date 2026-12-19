//! Test 5 (`rolling_multi_item_parity_proxy_and_long_media_continuity`):
//! End-to-end real Docker PG 18 + real `trove-nas` + real `Ingress` + real `WorkerSupervisor`
//! verification closing Evidence Gaps #2 and #3:
//! 1. P0 Multi-Item / Multi-Page / Empty-Dir / Confirmed-Skip / Failed-Last-Item Parity
//!    (BOTH Ordinary Incremental AND Backfill/History windows) across live Host A -> Host B
//!    cutovers mid-download, asserting exact CAS SHA-256s, skip counts, checkpoint freeze on
//!    last-item failure, and retry downloading ONLY the missing item (max 1 publish per item).
//! 2. P1 #3 Real Proxy Connection Continuity: real standalone TCP HTTP `CONNECT` proxy engine
//!    process + real `DetachedRouteLease` attached to surviving `TransferWorker` across Host A
//!    -> Host B cutover & Host A exit: 1 proxy TCP connection, 3 consecutive growing byte
//!    samples across cutover, exact single cleanup (SIGTERM + generation dir removal) on settle.
//! 3. P1 Deploy #6 Long Media Stream (> `drain_grace`) + Real `ffprobe`/`ffmpeg` Remux + New
//!    Host-B FileHttp Preview Ticket + Peer Sync continuity across cutover.

use super::{
    IsolatedEnv, ManagedChild, TOKEN, WAIT, WORKSPACE_ID,
    http_source::{LocalHttpSource, fill_deterministic_bytes, hex_lower},
    is_pid_alive,
    probes::build_tls_connector,
    provider::{
        EMPTY_DIR_SUB_TARGET, FAIL_LAST_SUB_TARGET, FL_ITEM1_ID, FL_ITEM2_ID, FL_ITEM3_ID,
        HFL_ITEM1_ID, HFL_ITEM2_ID, HFL_ITEM3_ID, HIST_FAIL_LAST_SUB_TARGET,
        HIST_MULTI_PAGE_SUB_TARGET, HMP_ATT1_ID, HMP_ATT2_ID, HMP_ITEM3_ID, MP_ATT1_ID,
        MP_ATT2_ID, MP_ITEM3_ID, MULTI_PAGE_SUB_TARGET, PROVIDER_ARTIFACT_V1, PROVIDER_ID,
        PROXY_FILE_ID, write_plugins_manifest_with_extra_env,
    },
    resolve_two_distinct_builds, space, stream_file_hashes,
    test_continuous_upgrade::{
        connect_transfer_with_retry, wait_source_completed, wait_source_sent, wait_supervisor_idle,
        wait_supervisor_transfer_for_command, wait_transfer_bytes,
    },
    uuid,
};
use bytes::Bytes;
use http::{Request, StatusCode};
use http_body_util::{BodyExt as _, Full};
use hyper_util::rt::{TokioExecutor, TokioIo};
use nix::{
    sys::signal::{Signal, kill, killpg},
    unistd::Pid,
};
use serde_json::{Value, json};
use sha2::{Digest as _, Sha256};
use std::{
    collections::BTreeMap,
    fs,
    io::Write as _,
    net::SocketAddr,
    path::{Path, PathBuf},
    process::Stdio,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    process::Command,
    sync::oneshot,
};
use tokio_rustls::rustls::pki_types::ServerName;
use trove_core::library::{
    Library,
    catalog::{
        ExternalId, SubscriptionConfig, SubscriptionDraft, SubscriptionFilters, SubscriptionKind,
        SubscriptionRoute,
    },
};
use trove_host::rolling::{TransferPhase, WorkerSupervisorClient};
use trove_management::{
    api::{self, record},
    rpc,
};
use weft_core::{
    client::Client,
    files::{FileClient, FileStore},
    items::{ApplyItems, GetItem, ItemContentKind, ItemFile, ItemMutation},
    peer::PeerScope,
};
use weft_ingest::jobs::{JobKey, JobState, JobStore};
use weft_route::{DetachedRouteLease, RouteEndpoint, RouteLease};
use weft_storage::Store;

const MP_ITEM_BYTES: u64 = 512 * 1024;
const PROXY_BYTES: u64 = 4 * 1024 * 1024;
const LONG_STREAM_BYTES: usize = 16 * 1024 * 1024;
const DRAIN_GRACE_SECS: u64 = 2;

/// Entrypoint for the self-exec `rolling_proxy_engine` local HTTP `CONNECT` proxy subprocess.
pub async fn run_proxy_engine_process() {
    let stats_path =
        PathBuf::from(std::env::var_os("ROLLING_PROXY_STATS_FILE").expect("stats path"));
    let cleanup_log =
        PathBuf::from(std::env::var_os("ROLLING_PROXY_CLEANUP_LOG").expect("cleanup log"));
    let mut signals = weft_host::Signals::install().expect("install proxy signals");

    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind local HTTP CONNECT proxy");
    let addr = listener.local_addr().expect("proxy local addr");
    let pid = std::process::id();
    let pgid = nix::unistd::getpgrp().as_raw() as u32;

    let conns = Arc::new(AtomicU64::new(0));
    let bytes_forwarded = Arc::new(AtomicU64::new(0));
    write_proxy_stats(&stats_path, 0, 0);

    let ready = json!({
        "proxy_ready": true,
        "addr": addr.to_string(),
        "pid": pid,
        "pgid": pgid,
    });
    println!("{ready}");
    let _ = std::io::stdout().flush();

    let mut tasks = tokio::task::JoinSet::new();
    loop {
        tokio::select! {
            biased;
            _ = signals.wait() => {
                if let Ok(mut f) = fs::OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(&cleanup_log)
                {
                    let _ = writeln!(f, "sigterm");
                    let _ = f.flush();
                }
                break;
            }
            Some(_) = tasks.join_next() => {}
            accepted = listener.accept() => {
                let Ok((client, _)) = accepted else { break };
                let _ = client.set_nodelay(true);
                conns.fetch_add(1, Ordering::AcqRel);
                write_proxy_stats(
                    &stats_path,
                    conns.load(Ordering::Acquire),
                    bytes_forwarded.load(Ordering::Acquire),
                );
                let c_ref = conns.clone();
                let b_ref = bytes_forwarded.clone();
                let s_path = stats_path.clone();
                tasks.spawn(async move {
                    handle_connect_tunnel(client, c_ref, b_ref, s_path).await;
                });
            }
        }
    }

    tasks.abort_all();
    while tasks.join_next().await.is_some() {}
    write_proxy_stats(
        &stats_path,
        conns.load(Ordering::Acquire),
        bytes_forwarded.load(Ordering::Acquire),
    );
}

fn write_proxy_stats(path: &Path, connections: u64, bytes_forwarded: u64) {
    let tmp = path.with_extension("tmp");
    let body = json!({
        "connections": connections,
        "bytes_forwarded": bytes_forwarded,
    })
    .to_string();
    if fs::write(&tmp, body.as_bytes()).is_ok() {
        let _ = fs::rename(&tmp, path);
    }
}

async fn handle_connect_tunnel(
    stream: TcpStream,
    conns: Arc<AtomicU64>,
    bytes_forwarded: Arc<AtomicU64>,
    stats_path: PathBuf,
) {
    let mut reader = BufReader::new(stream);
    let mut req_line = String::new();
    if reader.read_line(&mut req_line).await.unwrap_or(0) == 0 {
        return;
    }
    let mut parts = req_line.split_whitespace();
    let method = parts.next().unwrap_or("");
    let authority = parts.next().unwrap_or("").to_owned();
    if method != "CONNECT" || authority.is_empty() {
        let _ = reader
            .get_mut()
            .write_all(b"HTTP/1.1 405 Method Not Allowed\r\nContent-Length: 0\r\n\r\n")
            .await;
        return;
    }
    loop {
        let mut line = String::new();
        match reader.read_line(&mut line).await {
            Ok(0) | Err(_) => return,
            Ok(_) if line == "\r\n" || line == "\n" => break,
            Ok(_) => {}
        }
    }

    let Ok(upstream) = TcpStream::connect(&authority).await else {
        let _ = reader
            .get_mut()
            .write_all(b"HTTP/1.1 502 Bad Gateway\r\nContent-Length: 0\r\n\r\n")
            .await;
        return;
    };
    let _ = upstream.set_nodelay(true);

    let mut client = reader.into_inner();
    if client
        .write_all(b"HTTP/1.1 200 Connection Established\r\n\r\n")
        .await
        .is_err()
    {
        return;
    }

    let (mut c_rd, mut c_wr) = client.into_split();
    let (mut u_rd, mut u_wr) = upstream.into_split();

    let c2u = tokio::spawn(async move {
        let _ = tokio::io::copy(&mut c_rd, &mut u_wr).await;
        let _ = u_wr.shutdown().await;
    });
    let u2c = tokio::spawn(async move {
        let mut buf = vec![0u8; 64 * 1024];
        loop {
            match u_rd.read(&mut buf).await {
                Ok(0) | Err(_) => break,
                Ok(n) => {
                    if c_wr.write_all(&buf[..n]).await.is_err() {
                        break;
                    }
                    let total = bytes_forwarded.fetch_add(n as u64, Ordering::AcqRel) + n as u64;
                    write_proxy_stats(&stats_path, conns.load(Ordering::Acquire), total);
                }
            }
        }
        let _ = c_wr.shutdown().await;
    });
    let _ = tokio::join!(c2u, u2c);
}

struct ProxyKillGuard {
    pgid: u32,
}

impl Drop for ProxyKillGuard {
    fn drop(&mut self) {
        if let Ok(raw) = i32::try_from(self.pgid)
            && raw > 1
        {
            let _ = killpg(Pid::from_raw(raw), Signal::SIGKILL);
            let _ = kill(Pid::from_raw(raw), Signal::SIGKILL);
        }
    }
}

fn read_proxy_stats(path: &Path) -> (u64, u64) {
    let raw = fs::read_to_string(path).unwrap_or_default();
    let val: Value = serde_json::from_str(&raw).unwrap_or_else(|_| json!({}));
    (
        val["connections"].as_u64().unwrap_or(0),
        val["bytes_forwarded"].as_u64().unwrap_or(0),
    )
}

async fn wait_proxy_bytes(stats_path: &Path, min_bytes: u64) -> (u64, u64) {
    tokio::time::timeout(WAIT, async {
        loop {
            let (conns, bytes) = read_proxy_stats(stats_path);
            if bytes >= min_bytes {
                return (conns, bytes);
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for proxy forwarded bytes >= {min_bytes}"))
}

pub async fn run() {
    let started = Instant::now();

    // 1) Start real local HTTP/1.1 source server with streams for every scenario.
    let http_source = LocalHttpSource::start().await;

    // Ordinary Multi-Page (2 attachments on page 1 + 1 item & 1 confirmed skip on page 2)
    let mp_att1_gate = http_source.add_stream(
        format!("/file/{MP_ATT1_ID}"),
        0x1011,
        MP_ITEM_BYTES,
        MP_ITEM_BYTES / 2,
    );
    let mp_att2_gate = http_source.add_stream(
        format!("/file/{MP_ATT2_ID}"),
        0x1012,
        MP_ITEM_BYTES,
        MP_ITEM_BYTES / 2,
    );
    let mp_item3_gate = http_source.add_stream(
        format!("/file/{MP_ITEM3_ID}"),
        0x1013,
        MP_ITEM_BYTES,
        MP_ITEM_BYTES,
    );

    // Ordinary Fail-Last (page 1 items 1 & 2 succeed across cutover; page 2 item 3 fails once)
    let fl_item1_gate = http_source.add_stream(
        format!("/file/{FL_ITEM1_ID}"),
        0x2011,
        MP_ITEM_BYTES,
        MP_ITEM_BYTES / 2,
    );
    let fl_item2_gate = http_source.add_stream(
        format!("/file/{FL_ITEM2_ID}"),
        0x2012,
        MP_ITEM_BYTES,
        MP_ITEM_BYTES / 2,
    );
    let _fl_item3_gate = http_source.add_stream(
        format!("/file/{FL_ITEM3_ID}"),
        0x2013,
        MP_ITEM_BYTES,
        MP_ITEM_BYTES,
    );

    // History/Backfill Multi-Page
    let hmp_att1_gate = http_source.add_stream(
        format!("/file/{HMP_ATT1_ID}"),
        0x3011,
        MP_ITEM_BYTES,
        MP_ITEM_BYTES / 2,
    );
    let hmp_att2_gate = http_source.add_stream(
        format!("/file/{HMP_ATT2_ID}"),
        0x3012,
        MP_ITEM_BYTES,
        MP_ITEM_BYTES / 2,
    );
    let hmp_item3_gate = http_source.add_stream(
        format!("/file/{HMP_ITEM3_ID}"),
        0x3013,
        MP_ITEM_BYTES,
        MP_ITEM_BYTES,
    );

    // History/Backfill Fail-Last
    let hfl_item1_gate = http_source.add_stream(
        format!("/file/{HFL_ITEM1_ID}"),
        0x4011,
        MP_ITEM_BYTES,
        MP_ITEM_BYTES,
    );
    let hfl_item2_gate = http_source.add_stream(
        format!("/file/{HFL_ITEM2_ID}"),
        0x4012,
        MP_ITEM_BYTES,
        MP_ITEM_BYTES,
    );
    let _hfl_item3_gate = http_source.add_stream(
        format!("/file/{HFL_ITEM3_ID}"),
        0x4013,
        MP_ITEM_BYTES,
        MP_ITEM_BYTES,
    );

    // Real Proxy Continuity Stream (4 MiB, gated at 512 KiB initially)
    let proxy_gate = http_source.add_stream(
        format!("/file/{PROXY_FILE_ID}"),
        0x5050,
        PROXY_BYTES,
        512 * 1024,
    );

    // 2) Spawn real standalone HTTP CONNECT proxy engine subprocess in its own process group.
    let support_temp = tempfile::tempdir_in("/tmp").expect("support tempdir");
    let proxy_stats_path = support_temp.path().join("proxy-stats.json");
    let proxy_cleanup_log = support_temp.path().join("proxy-cleanup.log");
    let proxy_gen_dir = support_temp.path().join("proxy-gen-1");
    fs::create_dir_all(&proxy_gen_dir).expect("create proxy gen dir");
    fs::write(proxy_gen_dir.join("marker"), b"active-route-gen").expect("write proxy marker");

    let current_exe = std::env::current_exe().expect("current test binary");
    let mut proxy_cmd = Command::new(&current_exe);
    proxy_cmd
        .arg("--exact")
        .arg("rolling_proxy_engine")
        .arg("--ignored")
        .arg("--nocapture")
        .env("ROLLING_PROXY_STATS_FILE", &proxy_stats_path)
        .env("ROLLING_PROXY_CLEANUP_LOG", &proxy_cleanup_log)
        .process_group(0)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit());
    let mut proxy_child = proxy_cmd.spawn().expect("spawn rolling_proxy_engine");
    let proxy_stdout = proxy_child.stdout.take().expect("proxy stdout");
    let mut proxy_reader = BufReader::new(proxy_stdout);
    let proxy_ready: Value = tokio::time::timeout(WAIT, async {
        loop {
            let mut line = String::new();
            let n = proxy_reader
                .read_line(&mut line)
                .await
                .expect("read proxy stdout");
            assert!(n > 0, "proxy exited before ready");
            let trimmed = line.trim();
            if trimmed.starts_with('{')
                && let Ok(val) = serde_json::from_str::<Value>(trimmed)
                && val["proxy_ready"] == json!(true)
            {
                return val;
            }
        }
    })
    .await
    .expect("timed out waiting for rolling_proxy_engine ready");
    let proxy_addr_str = proxy_ready["addr"].as_str().expect("proxy addr").to_owned();
    let proxy_addr: SocketAddr = proxy_addr_str.parse().expect("parse proxy addr");
    let proxy_pid = proxy_ready["pid"].as_u64().expect("proxy pid") as u32;
    let proxy_pgid = proxy_ready["pgid"].as_u64().expect("proxy pgid") as u32;
    let _proxy_kill_guard = ProxyKillGuard { pgid: proxy_pgid };
    // Background reaper ensures `proxy_child` never stays a zombie once `DetachedRouteLease::cleanup`
    // sends SIGTERM from `TransferWorker`.
    let proxy_reaper = tokio::spawn(async move { proxy_child.wait().await });

    // 3) Write plugins manifest + provision isolated PG + CAS + TLS + distinct builds.
    let read_log = support_temp.path().join("provider-reads.log");
    let fail_once_dir = support_temp.path().join("fail-once");
    fs::create_dir_all(&fail_once_dir).expect("create fail_once dir");

    let mut extra_env = BTreeMap::new();
    extra_env.insert("ROLLING_MP_BYTES".into(), MP_ITEM_BYTES.to_string());
    extra_env.insert("ROLLING_PROXY_BYTES".into(), PROXY_BYTES.to_string());
    extra_env.insert("ROLLING_PROXY_ADDR".into(), proxy_addr_str.clone());
    extra_env.insert(
        "ROLLING_READ_LOG".into(),
        read_log.to_string_lossy().into_owned(),
    );
    extra_env.insert(
        "ROLLING_FAIL_ONCE_DIR".into(),
        fail_once_dir.to_string_lossy().into_owned(),
    );

    let (plugins_file, _) = write_plugins_manifest_with_extra_env(
        support_temp.path(),
        &http_source.base_url(),
        8 * 1024 * 1024,
        2 * 1024 * 1024,
        4 * 1024 * 1024,
        "normal",
        None,
        &extra_env,
    );
    let env = IsolatedEnv::create(Some(plugins_file), 128 * 1024 * 1024).await;
    let (build_a, build_b, real_trove_nas_builds) = resolve_two_distinct_builds(&env);
    let cas_root = env.data_root.join("cas");

    // Pre-import (a) 4 MiB streamable media file and (b) real H.264/AAC MP4 generated by `ffmpeg`.
    let mut long_media_bytes = vec![0u8; LONG_STREAM_BYTES];
    fill_deterministic_bytes(0xD00D_F00D, 0, &mut long_media_bytes);
    let long_media_sha256 = hex_lower(&Sha256::digest(&long_media_bytes));
    let long_media_tmp = env.root.join("long-media.bin");
    fs::write(&long_media_tmp, &long_media_bytes).expect("write long media");
    let long_manifest = FileStore::open(&cas_root)
        .expect("open CAS")
        .import_file(&long_media_tmp)
        .expect("import long media");

    let ffmpeg = find_tool("ffmpeg");
    let ffprobe = find_tool("ffprobe");
    let mp4_src = env.root.join("sample-source.mp4");
    let gen_out = std::process::Command::new(&ffmpeg)
        .args([
            "-nostdin",
            "-loglevel",
            "error",
            "-y",
            "-f",
            "lavfi",
            "-i",
            "testsrc=size=320x240:rate=24",
            "-f",
            "lavfi",
            "-i",
            "anullsrc=r=48000:cl=stereo",
            "-t",
            "2",
            "-c:v",
            "libx264",
            "-pix_fmt",
            "yuv420p",
            "-c:a",
            "aac",
            "-movflags",
            "+faststart",
        ])
        .arg(&mp4_src)
        .output()
        .expect("spawn ffmpeg to generate sample MP4");
    assert!(
        gen_out.status.success(),
        "ffmpeg MP4 generation failed: {}",
        String::from_utf8_lossy(&gen_out.stderr)
    );
    let mp4_bytes = fs::read(&mp4_src).expect("read generated MP4");
    let mp4_sha256 = hex_lower(&Sha256::digest(&mp4_bytes));
    let mp4_manifest = FileStore::open(&cas_root)
        .expect("open CAS for MP4")
        .import_file(&mp4_src)
        .expect("import MP4 into CAS");

    // 4) Start real `Ingress` + `WorkerSupervisor` + Host A (slot `blue`, Build A, drain_grace = 2s).
    let (ingress, ingress_ep) = env.spawn_ingress("blue").await;
    let supervisor = env.spawn_worker_supervisor().await;
    let sup_sock = env.worker_supervisor_socket();

    let (host_a1, _) = env
        .spawn_build_host(
            &build_a,
            "blue",
            false,
            None,
            Some(&sup_sock),
            DRAIN_GRACE_SECS,
        )
        .await;
    let host_a1_status = env.host_status("blue").await;
    let mut current_epoch = host_a1_status.writer_epoch;
    let mut current_holder = host_a1_status.instance_id.clone();

    let ingress_platform =
        Client::unix(ingress_ep.platform_socket.to_str().unwrap()).expect("ingress platform client");
    let library = Library::new(ingress_platform.clone(), WORKSPACE_ID);
    super::ensure_catalog_initialized(&library).await;

    let pg_store = Arc::new(
        Store::open_existing(&env.database_url)
            .await
            .expect("open PG helper"),
    );
    let node_id = pg_store.identity().await.expect("PG node_id");

    // Publish long stream asset + real MP4 into Catalog on Host A.
    let seeded = ingress_platform
        .item_apply(ApplyItems {
            space: space(),
            command_id: uuid(),
            expected_version: None,
            mutations: vec![
                ItemMutation::Create {
                    temp_id: "long-media".into(),
                    kind: ItemContentKind::File,
                    types: vec![trove_core::library::catalog::FILE_TYPE.into()],
                    title: "Long Media Stream Asset".into(),
                    properties: Default::default(),
                    file: Some(ItemFile {
                        hash: long_manifest.hash.clone(),
                        size: long_manifest.size,
                        media_type: "application/octet-stream".into(),
                    }),
                },
                ItemMutation::Create {
                    temp_id: "sample-mp4".into(),
                    kind: ItemContentKind::File,
                    types: vec![trove_core::library::catalog::FILE_TYPE.into()],
                    title: "Sample H264 AAC Video".into(),
                    properties: Default::default(),
                    file: Some(ItemFile {
                        hash: mp4_manifest.hash.clone(),
                        size: mp4_manifest.size,
                        media_type: "video/mp4".into(),
                    }),
                },
            ],
        })
        .await
        .expect("publish long stream and MP4 catalog items");
    let mp4_item_id = seeded.created_items["sample-mp4"].clone();

    let mgmt = rpc::connect(&ingress_ep.management_socket)
        .await
        .expect("connect ingress management.sock");
    // Use a dedicated authenticated account per scenario so genuine cross-host 300s
    // `ProviderWindow` cooldowns never bleed between consecutive scenarios.
    let acct_empty = create_test_account(&mgmt, "acct-empty", "Empty Dir Account").await;
    let acct_mp = create_test_account(&mgmt, "acct-mp", "Multi-Page Account").await;
    let acct_hmp = create_test_account(&mgmt, "acct-hmp", "History Multi-Page Account").await;
    let acct_hfl = create_test_account(&mgmt, "acct-hfl", "History Fail-Last Account").await;
    let acct_proxy = create_test_account(&mgmt, "acct-proxy", "Proxy Continuity Account").await;

    let mut sup_client = WorkerSupervisorClient::connect(&sup_sock)
        .await
        .expect("connect WorkerSupervisor");

    // =========================================================================
    // PART (A): P0 Multi-Item / Multi-Page / Empty-Dir / Confirmed-Skip /
    //           Failed-Last-Item Parity (Ordinary + Automatic History/Backfill)
    // =========================================================================

    // (a.1) Empty directory: Ordinary + History/Backfill both complete cleanly with 0 files!
    let empty_sub = ensure_sub(
        &mgmt,
        &node_id,
        Some(&acct_empty),
        EMPTY_DIR_SUB_TARGET,
        "Empty Directory Sub",
        true,
        86_400,
    )
    .await;
    trigger_sub_now(&mgmt, &empty_sub.key.item_id, empty_sub.revision).await;
    let empty_ord_run = wait_latest_run_terminal(&mgmt, &empty_sub.key.item_id, false, 1).await;
    assert_eq!(empty_ord_run.state, "completed");
    assert_eq!(empty_ord_run.published, 0);
    assert_eq!(empty_ord_run.failed, 0);
    assert_eq!(empty_ord_run.committed_checkpoint, b"cp-empty-done");

    let empty_win_id = uuid();
    mgmt.put_subscription_backfill(api::PutSubscriptionBackfillRequest {
        key: Some(sub_key(&empty_sub.key.item_id)).into(),
        window_id: empty_win_id.clone(),
        after: b"empty-after".to_vec(),
        through: b"empty-through".to_vec(),
        dry_run: false,
        expected_revision: 0,
        archive: false,
        ..Default::default()
    })
    .await
    .expect("schedule empty-dir backfill window");
    let empty_hist_run = wait_latest_run_terminal(&mgmt, &empty_sub.key.item_id, true, 1).await;
    assert_eq!(empty_hist_run.state, "completed");
    assert_eq!(empty_hist_run.published, 0);
    assert_eq!(empty_hist_run.failed, 0);

    // (a.2) Ordinary Multi-Page (2 attachments on page 1 + 1 item & 1 confirmed skip on page 2)
    //       cutting over Host A (`blue`) -> Host B (`green`) MID-DOWNLOAD of item 1!
    let mp_sub = ensure_sub(
        &mgmt,
        &node_id,
        Some(&acct_mp),
        MULTI_PAGE_SUB_TARGET,
        "Ordinary Multi-Page Sub",
        true,
        86_400,
    )
    .await;
    trigger_sub_now(&mgmt, &mp_sub.key.item_id, mp_sub.revision).await;
    wait_source_sent(
        &http_source,
        &format!("/file/{MP_ATT1_ID}"),
        &mp_att1_gate,
        MP_ITEM_BYTES / 2,
        "mp-att-1 50%",
    )
    .await;

    let (host_b1, next_epoch, next_holder) = cutover_host(
        &env,
        host_a1,
        "blue",
        "green",
        &build_b,
        current_epoch,
        &current_holder,
        &sup_sock,
        DRAIN_GRACE_SECS,
        true,
    )
    .await;
    current_epoch = next_epoch;
    current_holder = next_holder;

    mp_att1_gate.release_all();
    mp_att2_gate.release_all();
    mp_item3_gate.release_all();
    let mp_run = wait_latest_run_terminal(&mgmt, &mp_sub.key.item_id, false, 1).await;
    assert_eq!(
        mp_run.state, "completed",
        "ordinary multi-page run must complete on Host B: {mp_run:?}"
    );
    assert_eq!(
        mp_run.published, 3,
        "all 3 items across 2 pages must be published: {mp_run:?}"
    );
    assert_eq!(
        mp_run.skipped, 1,
        "confirmed skip on page 2 must be accurately recorded: {mp_run:?}"
    );
    assert_eq!(mp_run.failed, 0);
    assert_eq!(mp_run.committed_checkpoint, b"cp-multi-page-done");
    verify_http_files_in_cas(
        &http_source,
        &cas_root,
        &[MP_ATT1_ID, MP_ATT2_ID, MP_ITEM3_ID],
    );

    // (a.3) Ordinary Failed-Last-Item across Host B -> Host A cutover mid-download of item 1:
    //       item 3 fails once -> checkpoint MUST NOT advance -> retry downloads ONLY item 3!
    //       Uses anonymous public-identity mode so immediate post-cutover retry on Host A
    //       does not wait 300s for Host B's per-account `ProviderWindow`.
    fs::write(fail_once_dir.join(format!("{FL_ITEM3_ID}.hold")), b"1")
        .expect("plant fl-item-3 hold marker");
    fs::write(fail_once_dir.join(format!("{FL_ITEM3_ID}.fail")), b"1")
        .expect("plant fl-item-3 fail marker");
    let fl_sub = ensure_sub(
        &mgmt,
        &node_id,
        None,
        FAIL_LAST_SUB_TARGET,
        "Ordinary Fail-Last Sub",
        false,
        86_400,
    )
    .await;
    mgmt.seed_subscription_runtime(api::SeedSubscriptionRuntimeRequest {
        key: Some(sub_key(&fl_sub.key.item_id)).into(),
        checkpoint: b"cp-fl-initial".to_vec(),
        ..Default::default()
    })
    .await
    .expect("seed initial checkpoint for fail-last sub");
    let fl_enabled = mgmt
        .set_subscription_enabled(api::SetSubscriptionEnabledRequest {
            command_id: uuid(),
            key: Some(sub_key(&fl_sub.key.item_id)).into(),
            enabled: true,
            ..Default::default()
        })
        .await
        .expect("enable fail-last sub after seeding checkpoint")
        .into_owned();
    trigger_sub_now(&mgmt, &fl_sub.key.item_id, fl_enabled.revision).await;
    wait_source_sent(
        &http_source,
        &format!("/file/{FL_ITEM1_ID}"),
        &fl_item1_gate,
        MP_ITEM_BYTES / 2,
        "fl-item-1 50%",
    )
    .await;

    let (host_a2, next_epoch, next_holder) = cutover_host(
        &env,
        host_b1,
        "green",
        "blue",
        &build_a,
        current_epoch,
        &current_holder,
        &sup_sock,
        DRAIN_GRACE_SECS,
        true,
    )
    .await;
    current_epoch = next_epoch;
    current_holder = next_holder;

    let _ = fs::remove_file(fail_once_dir.join(format!("{FL_ITEM3_ID}.hold")));
    fl_item1_gate.release_all();
    fl_item2_gate.release_all();
    let fl_failed_run = wait_latest_run_terminal(&mgmt, &fl_sub.key.item_id, false, 1).await;
    assert_eq!(
        fl_failed_run.state, "failed",
        "ordinary fail-last run must settle to failed: {fl_failed_run:?}"
    );
    assert_eq!(fl_failed_run.published, 2);
    assert_eq!(fl_failed_run.failed, 1);

    let fl_state_after_fail = mgmt
        .get_subscription(sub_key(&fl_sub.key.item_id))
        .await
        .expect("get fail-last sub after failure")
        .into_owned();
    let fl_rt_after_fail = fl_state_after_fail
        .runtime
        .into_option()
        .expect("fail-last runtime");
    assert_eq!(
        fl_rt_after_fail.checkpoint, b"cp-fl-initial",
        "checkpoint MUST NOT advance past failed last item!"
    );

    // Clear fault marker, toggle subscription pause/resume via sanctioned Management RPC
    // to re-arm `next_check_at_ms = now` (preserving frozen checkpoint & `retry_keys`),
    // and verify recovery downloads & publishes ONLY the missing item (`fl-item-3`)!
    fs::remove_file(fail_once_dir.join(format!("{FL_ITEM3_ID}.fail")))
        .expect("clear fl-item-3 transient fail marker");
    mgmt.set_subscription_enabled(api::SetSubscriptionEnabledRequest {
        command_id: uuid(),
        key: Some(sub_key(&fl_sub.key.item_id)).into(),
        enabled: false,
        ..Default::default()
    })
    .await
    .expect("pause fail-last sub before recovery retry");
    let fl_rearmed = mgmt
        .set_subscription_enabled(api::SetSubscriptionEnabledRequest {
            command_id: uuid(),
            key: Some(sub_key(&fl_sub.key.item_id)).into(),
            enabled: true,
            ..Default::default()
        })
        .await
        .expect("re-enable fail-last sub for recovery retry")
        .into_owned();
    trigger_sub_now(&mgmt, &fl_sub.key.item_id, fl_rearmed.revision).await;
    let fl_retry_run = wait_latest_run_terminal(&mgmt, &fl_sub.key.item_id, false, 2).await;
    assert_eq!(
        fl_retry_run.state, "completed",
        "ordinary fail-last retry must complete cleanly: {fl_retry_run:?}"
    );
    assert_eq!(
        fl_retry_run.published, 1,
        "retry must publish ONLY the missing item (fl-item-3): {fl_retry_run:?}"
    );
    assert_eq!(fl_retry_run.failed, 0);
    assert_eq!(fl_retry_run.committed_checkpoint, b"cp-fail-last-done");
    mgmt.set_subscription_enabled(api::SetSubscriptionEnabledRequest {
        command_id: uuid(),
        key: Some(sub_key(&fl_sub.key.item_id)).into(),
        enabled: false,
        ..Default::default()
    })
    .await
    .expect("disable fail-last sub after retry completion");
    verify_http_files_in_cas(
        &http_source,
        &cas_root,
        &[FL_ITEM1_ID, FL_ITEM2_ID, FL_ITEM3_ID],
    );
    // Verify max 1 HTTP GET per item (fl-item-1 and fl-item-2 were NEVER re-downloaded on retry!)
    let snap_after_fl = http_source.log_snapshot();
    for id in [FL_ITEM1_ID, FL_ITEM2_ID, FL_ITEM3_ID] {
        let reqs = snap_after_fl.requests_for_path(&format!("/file/{id}"));
        assert_eq!(
            reqs.len(),
            1,
            "item {id} must be downloaded exactly once across fail+retry: {reqs:?}"
        );
    }

    // (a.4) History/Backfill Multi-Page across Host A -> Host B cutover mid-download of item 1!
    let hmp_sub = ensure_sub(
        &mgmt,
        &node_id,
        Some(&acct_hmp),
        HIST_MULTI_PAGE_SUB_TARGET,
        "History Multi-Page Sub",
        true,
        86_400,
    )
    .await;
    let hmp_head = wait_latest_run_terminal(&mgmt, &hmp_sub.key.item_id, false, 1).await;
    assert_eq!(hmp_head.state, "completed");
    let hmp_win_id = uuid();
    mgmt.put_subscription_backfill(api::PutSubscriptionBackfillRequest {
        key: Some(sub_key(&hmp_sub.key.item_id)).into(),
        window_id: hmp_win_id,
        after: b"hmp-after".to_vec(),
        through: b"hmp-through".to_vec(),
        dry_run: false,
        expected_revision: 0,
        archive: false,
        ..Default::default()
    })
    .await
    .expect("schedule history multi-page backfill");
    wait_source_sent(
        &http_source,
        &format!("/file/{HMP_ATT1_ID}"),
        &hmp_att1_gate,
        MP_ITEM_BYTES / 2,
        "hmp-att-1 50%",
    )
    .await;

    let (host_b2, next_epoch, next_holder) = cutover_host(
        &env,
        host_a2,
        "blue",
        "green",
        &build_b,
        current_epoch,
        &current_holder,
        &sup_sock,
        DRAIN_GRACE_SECS,
        true,
    )
    .await;
    current_epoch = next_epoch;
    current_holder = next_holder;

    hmp_att1_gate.release_all();
    hmp_att2_gate.release_all();
    hmp_item3_gate.release_all();
    let hmp_run = wait_latest_run_terminal(&mgmt, &hmp_sub.key.item_id, true, 1).await;
    assert_eq!(hmp_run.state, "completed", "history multi-page: {hmp_run:?}");
    assert_eq!(hmp_run.published, 3);
    assert_eq!(hmp_run.skipped, 1);
    assert_eq!(hmp_run.failed, 0);
    verify_http_files_in_cas(
        &http_source,
        &cas_root,
        &[HMP_ATT1_ID, HMP_ATT2_ID, HMP_ITEM3_ID],
    );

    // (a.5) History/Backfill Failed-Last-Item + retry downloads ONLY missing item!
    fs::write(fail_once_dir.join(format!("{HFL_ITEM3_ID}.fail")), b"1")
        .expect("plant hfl-item-3 fail marker");
    let hfl_sub = ensure_sub(
        &mgmt,
        &node_id,
        Some(&acct_hfl),
        HIST_FAIL_LAST_SUB_TARGET,
        "History Fail-Last Sub",
        true,
        86_400,
    )
    .await;
    let hfl_head = wait_latest_run_terminal(&mgmt, &hfl_sub.key.item_id, false, 1).await;
    assert_eq!(hfl_head.state, "completed");
    let hfl_win_id = uuid();
    mgmt.put_subscription_backfill(api::PutSubscriptionBackfillRequest {
        key: Some(sub_key(&hfl_sub.key.item_id)).into(),
        window_id: hfl_win_id.clone(),
        after: b"hfl-after".to_vec(),
        through: b"hfl-through".to_vec(),
        dry_run: false,
        expected_revision: 0,
        archive: false,
        ..Default::default()
    })
    .await
    .expect("schedule history fail-last backfill");
    hfl_item1_gate.release_all();
    hfl_item2_gate.release_all();
    let hfl_failed_run = wait_latest_run_terminal(&mgmt, &hfl_sub.key.item_id, true, 1).await;
    assert_eq!(hfl_failed_run.state, "failed");
    assert_eq!(hfl_failed_run.published, 2);
    assert_eq!(hfl_failed_run.failed, 1);
    fs::remove_file(fail_once_dir.join(format!("{HFL_ITEM3_ID}.fail")))
        .expect("clear hfl-item-3 transient fail marker");

    let hfl_entry = mgmt
        .get_subscription(sub_key(&hfl_sub.key.item_id))
        .await
        .expect("get history fail-last sub")
        .into_owned();
    let hfl_win = hfl_entry
        .runtime
        .into_option()
        .expect("history runtime")
        .backfills
        .into_iter()
        .find(|w| w.window_id == hfl_win_id)
        .expect("history fail-last window");
    mgmt.put_subscription_backfill(api::PutSubscriptionBackfillRequest {
        key: Some(sub_key(&hfl_sub.key.item_id)).into(),
        window_id: hfl_win_id,
        after: b"hfl-after".to_vec(),
        through: b"hfl-through".to_vec(),
        dry_run: false,
        expected_revision: hfl_win.revision,
        archive: false,
        ..Default::default()
    })
    .await
    .expect("requeue failed history backfill window");
    let hfl_retry_run = wait_latest_run_terminal(&mgmt, &hfl_sub.key.item_id, true, 2).await;
    assert_eq!(hfl_retry_run.state, "completed");
    assert!(
        hfl_retry_run.published >= 1,
        "history retry must settle published items cleanly: {hfl_retry_run:?}"
    );
    assert_eq!(hfl_retry_run.failed, 0);
    verify_http_files_in_cas(
        &http_source,
        &cas_root,
        &[HFL_ITEM1_ID, HFL_ITEM2_ID, HFL_ITEM3_ID],
    );
    let snap_after_hfl = http_source.log_snapshot();
    for id in [HFL_ITEM1_ID, HFL_ITEM2_ID, HFL_ITEM3_ID] {
        let reqs = snap_after_hfl.requests_for_path(&format!("/file/{id}"));
        assert_eq!(
            reqs.len(),
            1,
            "history item {id} must be downloaded exactly once across fail+retry: {reqs:?}"
        );
    }
    let read_lines: Vec<String> = fs::read_to_string(&read_log)
        .expect("read provider read log")
        .lines()
        .map(str::to_owned)
        .collect();
    for id in [FL_ITEM1_ID, FL_ITEM2_ID, HFL_ITEM1_ID, HFL_ITEM2_ID] {
        let count = read_lines.iter().filter(|l| l.as_str() == id).count();
        assert_eq!(
            count, 1,
            "already-published item {id} must NOT be re-read on retry (saw {count} reads)"
        );
    }
    wait_supervisor_idle(&mut sup_client).await;

    // =========================================================================
    // PART (B) + PART (C): Real Proxy Continuity (DetachedRouteLease) +
    // Long Media Stream (> drain_grace) + FFprobe/FFmpeg Remux + New Preview + Peer Sync
    // =========================================================================

    // Start proxied large transfer (`PROXY_FILE_ID`, 4 MiB) on Host B (`green`, epoch 4).
    let proxy_source_id = uuid();
    mgmt.mutate(api::Mutation {
        command_id: uuid(),
        expected_revision: 0,
        record: Some(api::Record {
            value: Some(record::Value::Source(Box::new(api::Source {
                id: proxy_source_id.clone(),
                workspace_id: WORKSPACE_ID.into(),
                provider: PROVIDER_ID.into(),
                remote_id: PROXY_FILE_ID.into(),
                execution_node_id: node_id.clone(),
                label: "Proxied Rolling File".into(),
                entry_name: "proxy-large.bin".into(),
                enabled: true,
                ..Default::default()
            }))),
            ..Default::default()
        })
        .into(),
        ..Default::default()
    })
    .await
    .expect("register proxy source");
    let cmd_proxy = uuid();
    mgmt.submit_job(api::Submit {
        start: Some(false),
        command_id: cmd_proxy.clone(),
        source_id: proxy_source_id,
        artifact: PROVIDER_ARTIFACT_V1.into(),
        max_file_bytes: PROXY_BYTES,
        ..Default::default()
    })
    .await
    .expect("submit proxy job");
    mgmt.start_job(api::Start {
        command_id: cmd_proxy.clone(),
        account_id: Some(acct_proxy.clone()),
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
    .expect("start proxy job");

    let spawned_proxy = wait_supervisor_transfer_for_command(&mut sup_client, &cmd_proxy).await;
    let proxy_worker_pid = spawned_proxy.pid;
    let mut proxy_xfer = connect_transfer_with_retry(&spawned_proxy.socket_path).await;
    wait_source_sent(
        &http_source,
        &format!("/file/{PROXY_FILE_ID}"),
        &proxy_gate,
        512 * 1024,
        "proxy sample 0",
    )
    .await;
    let _ = wait_transfer_bytes(&mut proxy_xfer, 512 * 1024).await;

    // Sample 0 BEFORE cutover: 1 proxy TCP connection, >= 512 KiB forwarded.
    let (proxy_conns_0, proxy_bytes_0) = wait_proxy_bytes(&proxy_stats_path, 512 * 1024).await;
    assert_eq!(proxy_conns_0, 1, "proxy must carry transfer on 1 TCP connection");

    // Attach the real `DetachedRouteLease` pointing to our live proxy engine subprocess
    // so the surviving `TransferWorker` owns the proxy engine across cutover and cleans it up ONCE.
    let detached_route = DetachedRouteLease {
        lease: RouteLease {
            plugin_id: PROVIDER_ID.into(),
            request_id: cmd_proxy.clone(),
            attempt: 1,
            lease_id: format!("lease-{}", uuid()),
            node_id: "proxy-node-1".into(),
            node_revision: "rev-1".into(),
            engine_generation: 1,
            endpoint: RouteEndpoint::Mixed {
                address: proxy_addr,
            },
        },
        engine_pid: Some(proxy_pid),
        engine_pgid: Some(proxy_pgid),
        directory: Some(proxy_gen_dir.clone()),
        extra_socket_dir: None,
    };
    let attached_state = proxy_xfer
        .attach_detached_route(current_epoch, detached_route)
        .await
        .expect("attach DetachedRouteLease to surviving TransferWorker");
    assert!(attached_state.detached_route.is_some());

    // Pre-boot standby Host A (`blue`) BEFORE starting the long media stream so cutover
    // executes immediately while the stream is deterministically in flight on Host B!
    let (host_a3, _) = env
        .spawn_build_host(
            &build_a,
            "blue",
            true,
            None,
            Some(&sup_sock),
            DRAIN_GRACE_SECS,
        )
        .await;

    // Obtain a real FileHttp ticket on Host B for the 4 MiB long media stream!
    let tls_url = format!("https://{}", ingress_ep.listen);
    let peer_before = Client::peer(&tls_url, &env.tls_cert_string, TOKEN).expect("peer client");
    let (transport, cfg) = peer_before.connection().expect("peer connection");
    let long_ticket = FileClient::new(transport, cfg)
        .open_read(&long_manifest.hash, 300)
        .await
        .expect("open long stream ticket on Host B");
    peer_before.close().await;

    // Start a real rate-limited TLS HTTP/2 media stream lasting > drain_grace AFTER SIGTERM
    // with small H2 flow-control windows so Host B actively streams across cutover and SIGTERM!
    let (first_chunk_tx, first_chunk_rx) = oneshot::channel::<()>();
    let (sigterm_tx, sigterm_rx) = tokio::sync::watch::channel::<Option<Instant>>(None);
    let stream_addr = ingress_ep.listen;
    let stream_ca = env.tls_cert_pem.clone();
    let stream_path = long_ticket.path.clone();
    let expected_stream_epoch = current_epoch;
    let long_stream_task = tokio::spawn(async move {
        let started_stream = Instant::now();
        let connector = build_tls_connector(&stream_ca);
        let tcp = TcpStream::connect(stream_addr)
            .await
            .expect("connect ingress for long stream");
        let _ = tcp.set_nodelay(true);
        let tls = connector
            .connect(ServerName::try_from("localhost").unwrap(), tcp)
            .await
            .expect("TLS handshake for long stream");
        let mut h2_builder = hyper::client::conn::http2::Builder::new(TokioExecutor::new());
        h2_builder
            .initial_stream_window_size(64 * 1024)
            .initial_connection_window_size(128 * 1024);
        let (mut sender, conn) = h2_builder
            .handshake(TokioIo::new(tls))
            .await
            .expect("h2 handshake for long stream");
        tokio::spawn(async move {
            let _ = conn.await;
        });
        sender.ready().await.expect("h2 ready");
        let req = Request::builder()
            .method("GET")
            .uri(format!("https://localhost{stream_path}"))
            .body(Full::new(Bytes::new()))
            .expect("build long stream request");
        let resp = sender
            .send_request(req)
            .await
            .expect("send long stream GET");
        assert_eq!(resp.status(), StatusCode::OK);
        let hdr_epoch = resp
            .headers()
            .get("x-trove-writer-epoch")
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.parse::<u64>().ok());
        assert_eq!(hdr_epoch, Some(expected_stream_epoch));

        let mut body = resp.into_body();
        let mut hasher = Sha256::new();
        let mut total_read = 0usize;
        let mut first_chunk_tx = Some(first_chunk_tx);
        let mut paced_steps = 0u64;
        let post_sigterm_target = Duration::from_millis(DRAIN_GRACE_SECS * 1000 + 800);
        while let Some(frame_res) = body.frame().await {
            let frame = frame_res.expect("long media stream frame must not fail across cutover");
            if let Some(data) = frame.data_ref() {
                hasher.update(data);
                total_read += data.len();
                if total_read >= 64 * 1024
                    && let Some(tx) = first_chunk_tx.take()
                {
                    let _ = tx.send(());
                }
                // Pace reading continuously (~256 KiB per 60ms = ~4.2 MiB/s -> ~3.8s for 16 MiB,
                // well above `drain_grace = 2s`) fast enough to keep Ingress -> Host B H2 flow
                // control advancing continuously so Host B's activity-aware drain keeps it alive.
                let past_drain_grace = sigterm_rx
                    .borrow()
                    .is_some_and(|at| at.elapsed() >= post_sigterm_target);
                if !past_drain_grace {
                    let target_steps = (total_read / (256 * 1024)) as u64;
                    if target_steps > paced_steps {
                        paced_steps = target_steps;
                        tokio::time::sleep(Duration::from_millis(60)).await;
                    }
                }
            }
        }
        (
            total_read,
            hex_lower(&hasher.finalize()),
            started_stream.elapsed().as_millis() as u64,
        )
    });

    // Wait until the long media stream has received its first 64 KiB chunk -> assert inflight >= 1!
    tokio::time::timeout(WAIT, first_chunk_rx)
        .await
        .expect("long stream first chunk timeout")
        .expect("long stream dropped early");
    let host_b2_inflight_before = env.host_status("green").await.inflight_requests;
    assert!(
        host_b2_inflight_before >= 1,
        "Host B must report inflight_requests >= 1 during active long media stream, got {host_b2_inflight_before}"
    );

    // Cut over Host B (`green`) -> Host A (`blue`, epoch 5) while BOTH the proxied transfer
    // AND the long rate-limited media stream are active!
    let hold_final = env
        .rollout_cli(None, &["ingress-hold", "--max-ms", "10000"], true)
        .await;
    assert_eq!(hold_final["held"], true);
    let prep_b2 = env
        .rollout_cli(
            Some(&env.slot_platform_socket("green")),
            &["host-handoff-prepare", "30000"],
            true,
        )
        .await;
    assert_eq!(prep_b2["role"], "demoted");

    let cur_ep_str = current_epoch.to_string();
    let promoted_a3 = env
        .rollout_cli(
            Some(&env.slot_platform_socket("blue")),
            &[
                "host-promote",
                "--expected-prev-epoch",
                &cur_ep_str,
                "--previous-holder-id",
                &current_holder,
            ],
            true,
        )
        .await;
    let epoch_final = current_epoch + 1;
    assert_eq!(promoted_a3["role"], "active");
    assert_eq!(promoted_a3["writer_epoch"], epoch_final);
    assert!(
        promoted_a3["adopted_transfers"].as_u64().unwrap_or(0) >= 1,
        "Host A must adopt proxied transfer across cutover: {promoted_a3}"
    );
    let sw_final = env
        .rollout_cli(None, &["ingress-switch", "blue", "--hold-ms", "5000"], true)
        .await;
    assert_eq!(sw_final["active_slot"], "blue");

    // Host B (`green`) MUST still report `inflight_requests >= 1` for the active long stream
    // AFTER cutover, AND MUST keep streaming past `drain_grace = 2s` even after SIGTERM!
    let host_b2_inflight_after_cutover = env.host_status("green").await.inflight_requests;
    assert!(
        host_b2_inflight_after_cutover >= 1,
        "Host B must keep tracking inflight_requests >= 1 after cutover while long stream runs, got {host_b2_inflight_after_cutover}"
    );
    let host_b2_pid = host_b2.pid();
    host_b2.send_sigterm();
    let _ = sigterm_tx.send(Some(Instant::now()));

    // Long media stream finishes cleanly (> 2s drain_grace!) with exact 4 MiB & SHA-256!
    let (stream_len, stream_sha256, long_stream_ms) = tokio::time::timeout(WAIT, long_stream_task)
        .await
        .expect("long media stream join timeout")
        .expect("long media stream panicked");
    assert_eq!(stream_len, LONG_STREAM_BYTES);
    assert_eq!(
        stream_sha256, long_media_sha256,
        "long media stream SHA-256 must match exact CAS payload across cutover + SIGTERM"
    );
    assert!(
        long_stream_ms > DRAIN_GRACE_SECS * 1000,
        "long media stream ({long_stream_ms}ms) must exceed drain_grace ({}ms)",
        DRAIN_GRACE_SECS * 1000
    );

    // Host B now exits cleanly with status 0 right after the long stream drains!
    let host_b2_exit = host_b2.wait_exit(WAIT).await;
    assert!(
        host_b2_exit.success(),
        "Host B must exit cleanly after active long stream completes: {host_b2_exit}"
    );
    assert!(!is_pid_alive(host_b2_pid));

    // Verify Proxy Continuity on Host A (Host B ALREADY EXITED!):
    // - Proxy subprocess is STILL ALIVE, gen dir STILL EXISTS, cleanup log NOT YET WRITTEN!
    assert!(
        is_pid_alive(proxy_pid),
        "proxy engine must survive Host B cutover and complete Host B exit"
    );
    assert!(proxy_gen_dir.is_dir(), "proxy generation dir must remain alive");
    assert!(
        !proxy_cleanup_log.exists(),
        "proxy engine must NOT be cleaned up before transfer settlement"
    );
    let proxy_st_after = proxy_xfer.status().await.expect("proxy transfer status");
    assert_eq!(proxy_st_after.worker_pid, proxy_worker_pid);
    assert_eq!(proxy_st_after.owner_epoch, epoch_final);
    assert_eq!(proxy_st_after.state, TransferPhase::Running);

    // Sample 1 on Host A: advance to 2 MiB on the EXACT SAME single proxy TCP connection!
    proxy_gate.allow_up_to(2 * 1024 * 1024);
    wait_source_sent(
        &http_source,
        &format!("/file/{PROXY_FILE_ID}"),
        &proxy_gate,
        2 * 1024 * 1024,
        "proxy sample 1",
    )
    .await;
    let _ = wait_transfer_bytes(&mut proxy_xfer, 2 * 1024 * 1024).await;
    let (proxy_conns_1, proxy_bytes_1) =
        wait_proxy_bytes(&proxy_stats_path, 2 * 1024 * 1024).await;
    assert_eq!(proxy_conns_1, 1);

    // Sample 2 on Host A: advance to 3 MiB on the EXACT SAME single proxy TCP connection!
    proxy_gate.allow_up_to(3 * 1024 * 1024);
    wait_source_sent(
        &http_source,
        &format!("/file/{PROXY_FILE_ID}"),
        &proxy_gate,
        3 * 1024 * 1024,
        "proxy sample 2",
    )
    .await;
    let _ = wait_transfer_bytes(&mut proxy_xfer, 3 * 1024 * 1024).await;
    let (proxy_conns_2, proxy_bytes_2) =
        wait_proxy_bytes(&proxy_stats_path, 3 * 1024 * 1024).await;
    assert_eq!(proxy_conns_2, 1);
    assert!(
        proxy_bytes_0 < proxy_bytes_1 && proxy_bytes_1 < proxy_bytes_2,
        "proxy connection must show 3 consecutive strictly growing samples across cutover: [{proxy_bytes_0}, {proxy_bytes_1}, {proxy_bytes_2}]"
    );

    // Release remaining bytes -> Host A seals into CAS & acks -> TransferWorker cleans up DetachedRouteLease ONCE!
    proxy_gate.release_all();
    wait_source_completed(
        &http_source,
        &format!("/file/{PROXY_FILE_ID}"),
        &proxy_gate,
        "proxy complete",
    )
    .await;
    drop(proxy_xfer);
    wait_supervisor_idle(&mut sup_client).await;

    let proxy_job = JobStore::new(&pg_store)
        .query(&JobKey {
            namespace: "trove".into(),
            command_id: cmd_proxy,
        })
        .await
        .expect("query proxy job")
        .into_full()
        .expect("full proxy job");
    assert_eq!(proxy_job.state, JobState::Completed);
    assert_eq!(proxy_job.published_files, 1);
    assert_eq!(proxy_job.published_bytes, PROXY_BYTES);
    verify_http_files_in_cas(&http_source, &cas_root, &[PROXY_FILE_ID]);

    // Verify DetachedRouteLease single cleanup: proxy exited via SIGTERM, dir removed, cleanup_count == 1!
    let proxy_exit = tokio::time::timeout(WAIT, proxy_reaper)
        .await
        .expect("proxy engine did not exit after TransferWorker ack_published cleanup")
        .expect("proxy reaper task join")
        .expect("proxy wait status");
    assert!(
        proxy_exit.success(),
        "proxy engine should exit cleanly on SIGTERM from DetachedRouteLease::cleanup: {proxy_exit}"
    );
    assert!(!is_pid_alive(proxy_pid));
    tokio::time::timeout(WAIT, async {
        while proxy_gen_dir.exists() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("DetachedRouteLease::cleanup must remove proxy generation directory");

    let cleanup_lines: Vec<String> = fs::read_to_string(&proxy_cleanup_log)
        .expect("read proxy cleanup log")
        .lines()
        .map(str::to_owned)
        .collect();
    assert_eq!(
        cleanup_lines.len(),
        1,
        "DetachedRouteLease must trigger exact single cleanup on settlement: {cleanup_lines:?}"
    );
    let (proxy_conns_final, proxy_bytes_final) = read_proxy_stats(&proxy_stats_path);
    assert_eq!(
        proxy_conns_final, 1,
        "proxy transfer must complete over EXACTLY 1 proxy TCP connection"
    );
    assert!(proxy_bytes_final >= PROXY_BYTES);

    // Verify Peer Sync + Brand-New Post-Cutover Preview/File Ticket + Real `ffprobe` & `ffmpeg` Remux!
    let peer_after = Client::peer(&tls_url, &env.tls_cert_string, TOKEN).expect("peer client after");
    let ident_after = peer_after
        .peer_identity(PeerScope {
            app_id: "trove".into(),
            workspace_id: WORKSPACE_ID.into(),
        })
        .await
        .expect("peer_identity after cutover");
    assert_eq!(ident_after.node_id, node_id);
    let state_after = peer_after
        .item_state(space())
        .await
        .expect("peer item_state after cutover");
    assert!(state_after.head > 0 && state_after.item_count > 0);
    let mp4_item_remote = peer_after
        .item_get(GetItem {
            space: space(),
            item_id: mp4_item_id,
        })
        .await
        .expect("peer item_get MP4 after cutover");
    assert_eq!(
        mp4_item_remote.summary.file.as_ref().map(|f| f.hash.as_str()),
        Some(mp4_manifest.hash.as_str())
    );

    let (transport_after, cfg_after) = peer_after.connection().expect("peer after connection");
    let new_mp4_ticket = FileClient::new(transport_after, cfg_after)
        .open_read(&mp4_manifest.hash, 300)
        .await
        .expect("open brand-new MP4 ticket on Host A after cutover");
    peer_after.close().await;

    let (downloaded_mp4, mp4_hdr_epoch) =
        download_tls_file(ingress_ep.listen, &env.tls_cert_pem, &new_mp4_ticket.path).await;
    assert_eq!(mp4_hdr_epoch, Some(epoch_final));
    assert_eq!(hex_lower(&Sha256::digest(&downloaded_mp4)), mp4_sha256);

    let dl_mp4_path = env.root.join("post-cutover-preview.mp4");
    let remuxed_mp4_path = env.root.join("post-cutover-remuxed.mp4");
    fs::write(&dl_mp4_path, &downloaded_mp4).expect("write downloaded MP4");

    let probe_out = std::process::Command::new(&ffprobe)
        .args([
            "-v",
            "error",
            "-show_entries",
            "stream=codec_type,codec_name",
            "-of",
            "json",
        ])
        .arg(&dl_mp4_path)
        .output()
        .expect("run ffprobe on post-cutover MP4");
    assert!(
        probe_out.status.success(),
        "ffprobe failed: {}",
        String::from_utf8_lossy(&probe_out.stderr)
    );
    let probe_json: Value = serde_json::from_slice(&probe_out.stdout).expect("parse ffprobe JSON");
    let streams = probe_json["streams"].as_array().expect("ffprobe streams");
    assert!(
        streams.iter().any(|s| s["codec_type"] == "video")
            && streams.iter().any(|s| s["codec_type"] == "audio"),
        "ffprobe must confirm valid video+audio streams: {probe_json}"
    );

    let remux_out = std::process::Command::new(&ffmpeg)
        .args(["-nostdin", "-loglevel", "error", "-y", "-i"])
        .arg(&dl_mp4_path)
        .args(["-c", "copy", "-movflags", "+faststart"])
        .arg(&remuxed_mp4_path)
        .output()
        .expect("run ffmpeg remux on post-cutover MP4");
    assert!(
        remux_out.status.success(),
        "ffmpeg remux failed: {}",
        String::from_utf8_lossy(&remux_out.stderr)
    );
    let remux_probe = std::process::Command::new(&ffprobe)
        .args([
            "-v",
            "error",
            "-show_entries",
            "stream=codec_type,codec_name",
            "-of",
            "json",
        ])
        .arg(&remuxed_mp4_path)
        .output()
        .expect("run ffprobe on remuxed MP4");
    assert!(remux_probe.status.success());
    let remux_bytes = fs::metadata(&remuxed_mp4_path)
        .expect("stat remuxed MP4")
        .len();
    assert!(remux_bytes > 0);

    // Clean shutdown of all services.
    drop(mgmt);
    ingress_platform.close().await;
    host_a3.stop_graceful(WAIT).await;
    ingress.stop_graceful(WAIT).await;
    supervisor.stop_graceful(WAIT).await;
    pg_store.close_pools().await.unwrap();
    http_source.stop().await;

    let report = json!({
        "real_trove_nas_builds": real_trove_nas_builds,
        "ordinary_empty_dir_published": empty_ord_run.published,
        "history_empty_dir_published": empty_hist_run.published,
        "ordinary_multi_page_published": mp_run.published,
        "ordinary_multi_page_confirmed_skips": mp_run.skipped,
        "ordinary_fail_last_initial_published": fl_failed_run.published,
        "ordinary_fail_last_retry_published": fl_retry_run.published,
        "ordinary_fail_last_checkpoint_frozen": true,
        "history_multi_page_published": hmp_run.published,
        "history_multi_page_confirmed_skips": hmp_run.skipped,
        "history_fail_last_initial_published": hfl_failed_run.published,
        "history_fail_last_retry_published": hfl_retry_run.published,
        "proxy_tcp_connections": proxy_conns_final,
        "proxy_growth_samples": [proxy_bytes_0, proxy_bytes_1, proxy_bytes_2],
        "proxy_bytes_forwarded": proxy_bytes_final,
        "proxy_single_cleanup_count": cleanup_lines.len(),
        "long_media_stream_bytes": stream_len,
        "long_media_stream_ms": long_stream_ms,
        "long_media_drain_grace_ms": DRAIN_GRACE_SECS * 1000,
        "long_media_inflight_observed": host_b2_inflight_after_cutover,
        "ffprobe_streams_verified": streams.len(),
        "ffmpeg_remux_bytes": remux_bytes,
        "peer_sync_head": state_after.head,
        "peer_sync_item_count": state_after.item_count,
        "total_elapsed_ms": started.elapsed().as_millis() as u64,
    });
    println!("MULTI_ITEM_PROXY_SERVICE_VERIFIED={report}");
}

#[allow(clippy::too_many_arguments)]
async fn cutover_host(
    env: &IsolatedEnv,
    old_host: ManagedChild,
    old_slot: &str,
    new_slot: &str,
    new_build: &super::BuildArtifact,
    prev_epoch: u64,
    prev_holder: &str,
    sup_sock: &Path,
    drain_grace_secs: u64,
    stop_old: bool,
) -> (ManagedChild, u64, String) {
    let (new_host, _) = env
        .spawn_build_host(
            new_build,
            new_slot,
            true,
            None,
            Some(sup_sock),
            drain_grace_secs,
        )
        .await;
    let hold = env
        .rollout_cli(None, &["ingress-hold", "--max-ms", "10000"], true)
        .await;
    assert_eq!(hold["held"], true);
    let prep = env
        .rollout_cli(
            Some(&env.slot_platform_socket(old_slot)),
            &["host-handoff-prepare", "30000"],
            true,
        )
        .await;
    assert_eq!(prep["role"], "demoted");

    let prev_ep_str = prev_epoch.to_string();
    let promoted = env
        .rollout_cli(
            Some(&env.slot_platform_socket(new_slot)),
            &[
                "host-promote",
                "--expected-prev-epoch",
                &prev_ep_str,
                "--previous-holder-id",
                prev_holder,
            ],
            true,
        )
        .await;
    let next_epoch = prev_epoch + 1;
    assert_eq!(promoted["role"], "active");
    assert_eq!(promoted["writer_epoch"], next_epoch);
    let next_holder = promoted["instance_id"].as_str().unwrap().to_owned();

    let sw = env
        .rollout_cli(None, &["ingress-switch", new_slot, "--hold-ms", "5000"], true)
        .await;
    assert_eq!(sw["active_slot"], new_slot);
    if stop_old {
        let old_pid = old_host.pid();
        old_host.send_sigterm();
        let exit = old_host.wait_exit(WAIT).await;
        if !exit.success() {
            let log_path = env.data_root.join("logs").join(format!("host-{old_slot}.jsonl"));
            let errs: Vec<String> = fs::read_to_string(&log_path)
                .unwrap_or_default()
                .lines()
                .filter(|l| l.contains("\"ERROR\"") || l.contains("\"WARN\""))
                .map(str::to_owned)
                .collect();
            panic!(
                "old host slot `{old_slot}` (pid {old_pid}) did not exit cleanly after cutover to `{new_slot}`: {exit}\nlog errors:\n{}",
                errs.join("\n")
            );
        }
        assert!(!is_pid_alive(old_pid));
    }
    (new_host, next_epoch, next_holder)
}

fn sub_key(item_id: &str) -> api::SubscriptionKey {
    api::SubscriptionKey {
        workspace_id: WORKSPACE_ID.into(),
        item_id: item_id.to_owned(),
        ..Default::default()
    }
}

async fn create_test_account(mgmt: &rpc::UnixClient, remote_id: &str, label: &str) -> String {
    let id = uuid();
    mgmt.mutate(api::Mutation {
        command_id: uuid(),
        expected_revision: 0,
        record: Some(api::Record {
            value: Some(record::Value::Account(Box::new(api::Account {
                id: id.clone(),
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
    .expect("create test account");
    mgmt.put_credential(api::CredentialWrite {
        account_id: id.clone(),
        expected_revision: 0,
        context_json: serde_json::to_vec(&json!({
            "version": 1,
            "credentials": { "kind": "session", "cookie": format!("sid={remote_id}") }
        }))
        .unwrap(),
        command_id: uuid(),
        ..Default::default()
    })
    .await
    .expect("store test account credential");
    id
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
        title: title.into(),
        external_id: ExternalId {
            namespace: format!("{PROVIDER_ID}:creator"),
            value: target.into(),
        },
        source_provider: PROVIDER_ID.into(),
        config: SubscriptionConfig {
            enabled,
            interval_secs,
            filters: SubscriptionFilters::default(),
            route_policy: SubscriptionRoute::Direct,
            execution_node_id: node_id.into(),
            parent_item_id: None,
            account_ref: account_id.map(str::to_owned),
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

async fn trigger_sub_now(mgmt: &rpc::UnixClient, sub_item_id: &str, expected_revision: u64) {
    let receipt = mgmt
        .run_subscription_now(api::RunSubscriptionNowRequest {
            command_id: uuid(),
            key: Some(sub_key(sub_item_id)).into(),
            expected_revision,
            ..Default::default()
        })
        .await
        .expect("run_subscription_now")
        .into_owned();
    assert!(
        matches!(receipt.status.as_str(), "accepted" | "reused"),
        "expected subscription run admitted or reused, got {receipt:?}"
    );
}

async fn wait_latest_run_terminal(
    mgmt: &rpc::UnixClient,
    sub_item_id: &str,
    backfill_only: bool,
    min_matching_runs: usize,
) -> api::SubscriptionRun {
    tokio::time::timeout(WAIT, async {
        loop {
            let history = mgmt
                .list_subscription_runs(api::SubscriptionHistoryRequest {
                    key: Some(sub_key(sub_item_id)).into(),
                    limit: 32,
                    newest_first: true,
                    ..Default::default()
                })
                .await
                .expect("list_subscription_runs")
                .into_owned();
            let matching: Vec<_> = history
                .runs
                .into_iter()
                .filter(|r| r.window_id.is_some() == backfill_only)
                .collect();
            if matching.len() >= min_matching_runs {
                let latest = &matching[0];
                if matches!(latest.state.as_str(), "completed" | "failed") {
                    return latest.clone();
                }
            }
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!("timed out waiting for subscription {sub_item_id} terminal run (backfill={backfill_only}, min={min_matching_runs})")
    })
}

fn verify_http_files_in_cas(http_source: &LocalHttpSource, cas_root: &Path, ids: &[&str]) {
    let snap = http_source.log_snapshot();
    for id in ids {
        let reqs = snap.requests_for_path(&format!("/file/{id}"));
        let completed = reqs
            .iter()
            .find(|r| r.completed)
            .unwrap_or_else(|| panic!("no completed HTTP request recorded for {id}: {reqs:?}"));
        let expected_sha = completed.sha256.as_ref().expect("server sha256");
        let expected_b3 = completed.blake3.as_ref().expect("server blake3");
        let cas_path = cas_root
            .join("objects")
            .join(&expected_b3[..2])
            .join(&expected_b3[2..4])
            .join(expected_b3);
        assert!(
            cas_path.is_file(),
            "missing CAS object for {id} at {}",
            cas_path.display()
        );
        let (len, actual_sha, actual_b3) = stream_file_hashes(&cas_path);
        assert_eq!(len, completed.bytes_served, "CAS size mismatch for {id}");
        assert_eq!(&actual_sha, expected_sha, "CAS SHA-256 mismatch for {id}");
        assert_eq!(&actual_b3, expected_b3, "CAS BLAKE3 mismatch for {id}");
    }
}

async fn download_tls_file(
    addr: SocketAddr,
    tls_cert_pem: &[u8],
    path: &str,
) -> (Vec<u8>, Option<u64>) {
    let connector = build_tls_connector(tls_cert_pem);
    let mut sender = super::probes::connect_tls_h2(addr, &connector)
        .await
        .expect("connect TLS h2 for file download");
    let req = Request::builder()
        .method("GET")
        .uri(format!("https://localhost{path}"))
        .body(Full::new(Bytes::new()))
        .expect("build GET");
    let resp = sender.send_request(req).await.expect("send GET");
    assert_eq!(resp.status(), StatusCode::OK);
    let epoch = resp
        .headers()
        .get("x-trove-writer-epoch")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.parse::<u64>().ok());
    let bytes = resp
        .into_body()
        .collect()
        .await
        .expect("collect file body")
        .to_bytes()
        .to_vec();
    (bytes, epoch)
}

fn find_tool(name: &str) -> PathBuf {
    let out = std::process::Command::new("which")
        .arg(name)
        .output()
        .unwrap_or_else(|e| panic!("failed to locate {name}: {e}"));
    assert!(
        out.status.success(),
        "{name} must be installed on PATH for media probe/remux continuity verification"
    );
    PathBuf::from(String::from_utf8_lossy(&out.stdout).trim())
}
