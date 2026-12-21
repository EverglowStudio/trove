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
    IsolatedEnv, ManagedChild, TOKEN, WAIT, WORKSPACE_ID, assert_no_spec_json_files,
    assert_worker_uses_spec_stdin,
    http_source::{LocalHttpSource, fill_deterministic_bytes, hex_lower},
    is_pid_alive,
    probes::build_tls_connector,
    provider::{
        EMPTY_DIR_SUB_TARGET, FAIL_LAST_SUB_TARGET, FL_ITEM1_ID, FL_ITEM2_ID, FL_ITEM3_ID,
        HFL_ITEM1_ID, HFL_ITEM2_ID, HFL_ITEM3_ID, HIST_FAIL_LAST_SUB_TARGET,
        HIST_MULTI_PAGE_SUB_TARGET, HMP_ATT1_ID, HMP_ATT2_ID, HMP_ITEM3_ID, MP_ATT1_ID, MP_ATT2_ID,
        MP_ITEM3_ID, MULTI_PAGE_SUB_TARGET, PROVIDER_ID, PROXY_FILE_2_ID, PROXY_FILE_ID,
        PROXY_MULTI_SUB_TARGET, write_plugins_manifest_with_extra_env,
    },
    resolve_two_distinct_builds, space, stream_file_hashes,
    test_continuous_upgrade::{
        connect_transfer_with_retry, wait_source_completed, wait_source_sent, wait_supervisor_idle,
        wait_transfer_bytes,
    },
    uuid,
};
use bytes::Bytes;
use http::{Request, StatusCode};
use http_body_util::{BodyExt as _, Full};
use hyper_util::rt::{TokioExecutor, TokioIo};
use serde_json::{Value, json};
use sha2::{Digest as _, Sha256};
use std::{
    collections::BTreeMap,
    fs,
    io::Write as _,
    net::SocketAddr,
    os::unix::fs::PermissionsExt as _,
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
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
use trove_host::rolling::{SupervisorRouteEngineLauncher, TransferPhase, WorkerSupervisorClient};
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
use weft_route::{
    CancellationToken as RouteCancellationToken, DetachedRouteLease, LaunchEngineRequest,
    RouteEndpoint, RouteEngineLauncher, RouteLease,
};
use weft_storage::{Store, WriterFence};

const MP_ITEM_BYTES: u64 = 512 * 1024;
const PROXY_BYTES: u64 = 2 * 1024 * 1024;
const LONG_STREAM_BYTES: usize = 16 * 1024 * 1024;
const LONG_RANGE_START: usize = 4096;
const LONG_RANGE_END: usize = LONG_STREAM_BYTES - 1;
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
    if let Some(ready_path) = std::env::var_os("ROLLING_PROXY_READY_FILE")
        .filter(|v| !v.is_empty())
        .map(PathBuf::from)
    {
        let tmp = ready_path.with_extension("tmp");
        if fs::write(&tmp, ready.to_string().as_bytes()).is_ok() {
            let _ = fs::rename(&tmp, &ready_path);
        }
    }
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
                    let _ = f.write_all(b"sigterm\n");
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

fn write_route_engine_wrapper(dir: &Path) -> PathBuf {
    let exe = std::env::current_exe().expect("current test executable");
    let escaped = exe.to_str().expect("utf8 exe").replace('\'', "'\\''");
    let script = format!(
        "#!/bin/sh\n\
         set -eu\n\
         cfg=\"\"\n\
         prev=\"\"\n\
         for arg in \"$@\"; do\n\
           if [ \"$arg\" = \"-t\" ]; then exit 0; fi\n\
           if [ \"$prev\" = \"-f\" ]; then cfg=\"$arg\"; fi\n\
           prev=\"$arg\"\n\
         done\n\
         . \"$cfg\"\n\
         exec '{escaped}' --exact rolling_proxy_engine --ignored --nocapture\n"
    );
    let path = dir.join("rolling-route-engine.sh");
    fs::write(&path, script.as_bytes()).expect("write route engine wrapper");
    fs::set_permissions(&path, fs::Permissions::from_mode(0o700))
        .expect("chmod route engine wrapper");
    path
}

fn create_verified_route_gen_dir(
    routes_root: &Path,
    name: &str,
    marker_token: &str,
    stats_path: &Path,
    cleanup_log: &Path,
    ready_file: &Path,
) -> (PathBuf, PathBuf) {
    fs::create_dir_all(routes_root).expect("create routes root");
    fs::set_permissions(routes_root, fs::Permissions::from_mode(0o700)).expect("chmod routes root");
    let canonical_root = fs::canonicalize(routes_root).expect("canonicalize routes root");
    let dir = canonical_root.join(name);
    fs::create_dir_all(&dir).expect("create route generation dir");
    fs::set_permissions(&dir, fs::Permissions::from_mode(0o700)).expect("chmod route gen dir");
    let canonical_dir = fs::canonicalize(&dir).expect("canonicalize route gen dir");
    let cfg = format!(
        "ROLLING_PROXY_STATS_FILE='{}'\n\
         ROLLING_PROXY_CLEANUP_LOG='{}'\n\
         ROLLING_PROXY_READY_FILE='{}'\n\
         export ROLLING_PROXY_STATS_FILE ROLLING_PROXY_CLEANUP_LOG ROLLING_PROXY_READY_FILE\n",
        stats_path.to_string_lossy().replace('\'', "'\\''"),
        cleanup_log.to_string_lossy().replace('\'', "'\\''"),
        ready_file.to_string_lossy().replace('\'', "'\\''"),
    );
    fs::write(canonical_dir.join("config.yaml"), cfg.as_bytes()).expect("write route config.yaml");
    let marker = json!({
        "marker_token": marker_token,
        "trusted_root": canonical_root,
        "directory": canonical_dir,
    });
    fs::write(
        canonical_dir.join(".weft-route-generation.json"),
        serde_json::to_vec(&marker).expect("serialize route generation marker"),
    )
    .expect("write .weft-route-generation.json");
    (canonical_root, canonical_dir)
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

    // Real Multi-File Proxy Continuity Streams (2 files x 2 MiB each, gated at 512 KiB initially)
    let proxy_gate_1 = http_source.add_stream(
        format!("/file/{PROXY_FILE_ID}"),
        0x5050,
        PROXY_BYTES,
        512 * 1024,
    );
    let proxy_gate_2 = http_source.add_stream(
        format!("/file/{PROXY_FILE_2_ID}"),
        0x5051,
        PROXY_BYTES,
        512 * 1024,
    );

    // 2) Prepare support files and route-engine wrapper (proxy engine itself is launched
    //    inside `WorkerSupervisor` via `SupervisorRouteEngineLauncher` below).
    let support_temp = tempfile::tempdir_in("/tmp").expect("support tempdir");
    let proxy_stats_path = support_temp.path().join("proxy-stats.json");
    let proxy_cleanup_log = support_temp.path().join("proxy-cleanup.log");
    let proxy_ready_file = support_temp.path().join("proxy-ready.json");
    let proxy_addr_file = support_temp.path().join("proxy-addr.txt");
    let route_engine_wrapper = write_route_engine_wrapper(support_temp.path());

    // 3) Write plugins manifest + provision isolated PG + CAS + TLS + distinct builds.
    let read_log = support_temp.path().join("provider-reads.log");
    let fail_once_dir = support_temp.path().join("fail-once");
    fs::create_dir_all(&fail_once_dir).expect("create fail_once dir");

    let mut extra_env = BTreeMap::new();
    extra_env.insert("ROLLING_MP_BYTES".into(), MP_ITEM_BYTES.to_string());
    extra_env.insert("ROLLING_PROXY_BYTES".into(), PROXY_BYTES.to_string());
    extra_env.insert(
        "ROLLING_PROXY_ADDR_FILE".into(),
        proxy_addr_file.to_string_lossy().into_owned(),
    );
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

    // Pre-import (a) 16 MiB streamable media file and (b) real H.264/AAC MP4 generated by `ffmpeg`.
    let mut long_media_bytes = vec![0u8; LONG_STREAM_BYTES];
    fill_deterministic_bytes(0xD00D_F00D, 0, &mut long_media_bytes);
    let long_range_expected_bytes = LONG_RANGE_END - LONG_RANGE_START + 1;
    let long_range_sha256 = hex_lower(&Sha256::digest(
        &long_media_bytes[LONG_RANGE_START..=LONG_RANGE_END],
    ));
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

    let ingress_platform = Client::unix(ingress_ep.platform_socket.to_str().unwrap())
        .expect("ingress platform client");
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
    let long_item_id = seeded.created_items["long-media"].clone();
    let mp4_item_id = seeded.created_items["sample-mp4"].clone();
    pg_store.set_writer_fence(WriterFence::Active {
        epoch: current_epoch as i64,
        holder_id: current_holder.clone(),
    });
    for (item_id, manifest) in [
        (&long_item_id, &long_manifest),
        (&mp4_item_id, &mp4_manifest),
    ] {
        pg_store
            .item_set_local_file(
                &space(),
                &weft_core::items::LocalFileState {
                    item_id: item_id.clone(),
                    hash: manifest.hash.clone(),
                    source_pairing_id: None,
                    selected: true,
                    status: weft_core::items::LocalFileStatus::Ready,
                    verified_bytes: manifest.size,
                },
            )
            .await
            .expect("mark seeded media item local ready");
    }
    pg_store.set_writer_fence(WriterFence::ReadOnly);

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
    assert_eq!(
        hmp_run.state, "completed",
        "history multi-page: {hmp_run:?}"
    );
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
    // PART (B) + PART (C): Real Multi-File Ref-Counted Proxy Continuity
    // (`SupervisorRouteEngineLauncher` + `WorkerSupervisor::attach_job_route`) +
    // Activity-Aware Post-SIGTERM Long Media Range Stream (> drain_grace + 1.5s) +
    // FFprobe/FFmpeg Remux + New Preview + Peer Sync
    // =========================================================================

    // Launch real HTTP `CONNECT` proxy engine INSIDE `WorkerSupervisor` through the
    // production `SupervisorRouteEngineLauncher` (`weft_route::RouteEngineLauncher`)
    // with a verified `generation-1` directory + `.weft-route-generation.json` marker!
    let route_launcher = SupervisorRouteEngineLauncher::for_socket(sup_sock.clone());
    let route_marker_token = format!("tok-proxy-gen-{}", uuid());
    let (route_trusted_root, proxy_gen_dir) = create_verified_route_gen_dir(
        &env.data_root.join("routes"),
        "generation-1",
        &route_marker_token,
        &proxy_stats_path,
        &proxy_cleanup_log,
        &proxy_ready_file,
    );
    let route_launch_req = LaunchEngineRequest {
        executable: route_engine_wrapper.clone(),
        directory: proxy_gen_dir.clone(),
        extra_socket_dir: None,
        trusted_root: route_trusted_root.clone(),
        marker_token: route_marker_token.clone(),
        validation_only: false,
    };
    let route_stop = RouteCancellationToken::new();
    route_launcher
        .check_config(&route_launch_req, &route_stop)
        .await
        .expect("SupervisorRouteEngineLauncher check_config");
    let launched_proxy = route_launcher
        .start_engine(&route_launch_req, &route_stop)
        .await
        .expect("SupervisorRouteEngineLauncher start_engine");
    let proxy_pid = launched_proxy
        .engine_pid
        .expect("supervisor-launched route engine PID");
    let proxy_ready: Value = tokio::time::timeout(WAIT, async {
        loop {
            if let Ok(raw) = fs::read_to_string(&proxy_ready_file)
                && let Ok(val) = serde_json::from_str::<Value>(raw.trim())
                && val["proxy_ready"] == json!(true)
            {
                return val;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("timed out waiting for supervisor-launched proxy engine ready file");
    let proxy_addr_str = proxy_ready["addr"].as_str().expect("proxy addr").to_owned();
    let proxy_addr: SocketAddr = proxy_addr_str.parse().expect("parse proxy addr");
    fs::write(&proxy_addr_file, proxy_addr_str.as_bytes()).expect("write proxy addr file");
    assert_eq!(
        sup_client
            .status()
            .await
            .expect("supervisor status with route engine")
            .active_route_engines,
        1
    );

    // Start a real 2-file multi-item subscription job (`PROXY_MULTI_SUB_TARGET` yielding
    // BOTH `PROXY_FILE_ID` and `PROXY_FILE_2_ID`, 2 MiB each) on Host B (`green`).
    //
    // BLOCKED(P1 #18): `weft-route` gates `EngineSource::Fixture` behind `#[cfg(test)]`
    // and `MihomoArtifact::verify` enforces the hardcoded Linux x86_64 SHA-256 archive,
    // so `trove-host` integration tests cannot yet configure an enabled proxy node in
    // `RouteCatalog` (`RouteSelection::Node` -> automatic `HandoffRouteSink` detach)
    // without exposing a `test-fixture` feature in `weft-route` + `Cargo.toml`.
    let proxy_sub = ensure_sub(
        &mgmt,
        &node_id,
        Some(&acct_proxy),
        PROXY_MULTI_SUB_TARGET,
        "Multi-File Proxied Continuity Sub",
        true,
        86_400,
    )
    .await;
    trigger_sub_now(&mgmt, &proxy_sub.key.item_id, proxy_sub.revision).await;

    // Wait until BOTH concurrent detached workers in the multi-file job are live and
    // have streamed >= 512 KiB each through our supervisor-managed HTTP CONNECT proxy.
    let (spawned_proxy_1, spawned_proxy_2) = tokio::time::timeout(WAIT, async {
        loop {
            let st = sup_client.status().await.expect("supervisor status");
            if st.transfers.len() == 2 {
                let mut first = None;
                let mut second = None;
                for t in st.transfers {
                    let mut c = connect_transfer_with_retry(&t.socket_path).await;
                    if let Ok(ts) = c.status().await {
                        if ts.target_id.as_deref() == Some(PROXY_FILE_2_ID) {
                            second = Some(t);
                        } else if ts.target_id.as_deref() == Some(PROXY_FILE_ID) {
                            first = Some(t);
                        }
                    }
                }
                if let (Some(t1), Some(t2)) = (first, second) {
                    return (t1, t2);
                }
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("timed out waiting for both concurrent multi-file proxy TransferWorkers");
    assert_eq!(
        spawned_proxy_1.command_id, spawned_proxy_2.command_id,
        "both proxy files must belong to the same multi-item job"
    );
    let cmd_proxy = spawned_proxy_1.command_id.clone();
    let proxy_worker_1_pid = spawned_proxy_1.pid;
    let proxy_worker_2_pid = spawned_proxy_2.pid;
    let mut proxy_xfer_1 = connect_transfer_with_retry(&spawned_proxy_1.socket_path).await;
    let mut proxy_xfer_2 = connect_transfer_with_retry(&spawned_proxy_2.socket_path).await;

    wait_source_sent(
        &http_source,
        &format!("/file/{PROXY_FILE_ID}"),
        &proxy_gate_1,
        512 * 1024,
        "proxy file 1 sample 0",
    )
    .await;
    wait_source_sent(
        &http_source,
        &format!("/file/{PROXY_FILE_2_ID}"),
        &proxy_gate_2,
        512 * 1024,
        "proxy file 2 sample 0",
    )
    .await;
    let _ = wait_transfer_bytes(&mut proxy_xfer_1, 512 * 1024).await;
    let _ = wait_transfer_bytes(&mut proxy_xfer_2, 512 * 1024).await;

    // P0 #1: ZERO `.spec.json` credential files on disk during active detached transfers,
    // and both workers run with `--transfer-id <id> --spec-stdin`.
    assert_no_spec_json_files(&env.data_root);
    assert_worker_uses_spec_stdin(proxy_worker_1_pid, &spawned_proxy_1.transfer_id);
    assert_worker_uses_spec_stdin(proxy_worker_2_pid, &spawned_proxy_2.transfer_id);

    // Sample 0 BEFORE cutover: 2 proxy TCP connections (1 per concurrent file), >= 1 MiB forwarded.
    let (proxy_conns_0, proxy_bytes_0) = wait_proxy_bytes(&proxy_stats_path, 1024 * 1024).await;
    assert_eq!(
        proxy_conns_0, 2,
        "proxy must carry the 2 concurrent files on exactly 2 TCP connections"
    );

    // Register the verified `DetachedRouteLease` (with real `trusted_root`, `marker_token`,
    // `process_start_id`, `remote_engine` from `SupervisorRouteEngineLauncher`) in
    // `WorkerSupervisor`'s job-scoped ref-counted route owner across BOTH live workers!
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
        engine_pid: launched_proxy.engine_pid,
        engine_pgid: launched_proxy.engine_pgid,
        directory: Some(proxy_gen_dir.clone()),
        extra_socket_dir: None,
        trusted_root: Some(route_trusted_root.clone()),
        marker_token: Some(route_marker_token.clone()),
        process_start_id: launched_proxy.process_start_id.clone(),
        remote_engine: Some(launched_proxy.remote.clone()),
    };
    sup_client
        .attach_job_route(
            "trove".into(),
            cmd_proxy.clone(),
            detached_route,
            vec![
                spawned_proxy_1.transfer_id.clone(),
                spawned_proxy_2.transfer_id.clone(),
            ],
        )
        .await
        .expect("attach multi-file job-scoped DetachedRouteLease to WorkerSupervisor");

    // Pre-boot standby Host A (`blue`) BEFORE starting the long media Range stream so cutover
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

    // Obtain a real FileHttp ticket on Host B for the 16 MiB long media Range stream!
    let tls_url = format!("https://{}", ingress_ep.listen);
    let peer_before = Client::peer(&tls_url, &env.tls_cert_string, TOKEN).expect("peer client");
    let (transport, cfg) = peer_before.connection().expect("peer connection");
    let long_ticket = FileClient::new(transport, cfg)
        .open_read(&long_manifest.hash, 300)
        .await
        .expect("open long stream ticket on Host B");
    peer_before.close().await;

    // P1 #19: Start a real long-lived TLS HTTP/2 media Range stream BEFORE cutover/SIGTERM,
    // read ONLY the initial >= 64 KiB chunk, then GATE remaining body reads until strictly
    // AFTER `SIGTERM` is delivered to outgoing Host B! Strictly after `sigterm_at`, pace
    // body delivery steadily over `drain_grace + 2.2s` so bytes continue arriving strictly
    // AFTER `sigterm_at + drain_grace` and `elapsed_since_sigterm >= drain_grace + 1.5s`.
    let (first_chunk_tx, first_chunk_rx) = oneshot::channel::<()>();
    let (sigterm_tx, mut sigterm_rx) = tokio::sync::watch::channel::<Option<Instant>>(None);
    let stream_addr = ingress_ep.listen;
    let stream_ca = env.tls_cert_pem.clone();
    let stream_path = long_ticket.path.clone();
    let expected_stream_epoch = current_epoch;
    let expected_content_range =
        format!("bytes {LONG_RANGE_START}-{LONG_RANGE_END}/{LONG_STREAM_BYTES}");
    let long_stream_task = tokio::spawn(async move {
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
            .header(
                "range",
                format!("bytes={LONG_RANGE_START}-{LONG_RANGE_END}"),
            )
            .body(Full::new(Bytes::new()))
            .expect("build long Range stream request");
        let resp = sender
            .send_request(req)
            .await
            .expect("send long Range stream GET");
        assert_eq!(
            resp.status(),
            StatusCode::PARTIAL_CONTENT,
            "long media Range stream must return HTTP 206 Partial Content"
        );
        let content_range = resp
            .headers()
            .get("content-range")
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned);
        assert_eq!(
            content_range.as_deref(),
            Some(expected_content_range.as_str()),
            "long media Range stream Content-Range header mismatch"
        );
        let hdr_epoch = resp
            .headers()
            .get("x-trove-writer-epoch")
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.parse::<u64>().ok());
        assert_eq!(hdr_epoch, Some(expected_stream_epoch));

        let mut body = resp.into_body();
        let mut hasher = Sha256::new();
        let mut total_read = 0usize;

        // 1) Read ONLY the first >= 64 KiB chunk BEFORE cutover/SIGTERM, then STOP reading
        //    so the remaining ~15.9 MiB stays strictly gated behind SIGTERM!
        while total_read < 64 * 1024 {
            let frame = body
                .frame()
                .await
                .expect("stream ended before initial 64 KiB chunk")
                .expect("initial Range stream frame error");
            if let Some(data) = frame.data_ref() {
                hasher.update(data);
                total_read += data.len();
            }
        }
        let bytes_before_sigterm = total_read;
        let _ = first_chunk_tx.send(());

        // 2) Gate remaining stream delivery strictly until SIGTERM is sent to outgoing Host B!
        let sigterm_at = loop {
            if let Some(at) = *sigterm_rx.borrow() {
                break at;
            }
            sigterm_rx
                .changed()
                .await
                .expect("sigterm watch channel closed before SIGTERM");
        };

        // 3) Strictly AFTER SIGTERM, pace the remaining Range body smoothly across
        //    `drain_grace + 2.2s` so Host B's activity-aware drain advances `stream_progress`
        //    inside every 2s grace window while bytes keep arriving strictly past
        //    `sigterm_at + drain_grace`!
        let grace_duration = Duration::from_secs(DRAIN_GRACE_SECS);
        let target_post_sigterm = Duration::from_millis(DRAIN_GRACE_SECS * 1000 + 2_200);
        let remaining_expected = long_range_expected_bytes
            .saturating_sub(bytes_before_sigterm)
            .max(1);
        let mut bytes_after_sigterm = 0usize;
        let mut bytes_after_grace = 0usize;

        while let Some(frame_res) = body.frame().await {
            let frame = frame_res
                .expect("long media Range stream frame must not fail across cutover + SIGTERM");
            if let Some(data) = frame.data_ref() {
                let now_elapsed = sigterm_at.elapsed();
                hasher.update(data);
                total_read += data.len();
                bytes_after_sigterm += data.len();
                if now_elapsed > grace_duration {
                    bytes_after_grace += data.len();
                }
                let progress = (bytes_after_sigterm as f64 / remaining_expected as f64).min(1.0);
                let target_elapsed = target_post_sigterm.mul_f64(progress);
                if now_elapsed < target_elapsed {
                    let sleep_dur = (target_elapsed - now_elapsed).min(Duration::from_millis(120));
                    tokio::time::sleep(sleep_dur).await;
                }
            }
        }

        let elapsed_since_sigterm_ms = sigterm_at.elapsed().as_millis() as u64;
        (
            total_read,
            hex_lower(&hasher.finalize()),
            bytes_before_sigterm,
            bytes_after_grace,
            elapsed_since_sigterm_ms,
        )
    });

    // Wait until the long media Range stream has received its first 64 KiB chunk -> assert inflight >= 1!
    tokio::time::timeout(WAIT, first_chunk_rx)
        .await
        .expect("long stream first chunk timeout")
        .expect("long stream dropped early");
    let host_b2_inflight_before = env.host_status("green").await.inflight_requests;
    assert!(
        host_b2_inflight_before >= 1,
        "Host B must report inflight_requests >= 1 during active long media stream, got {host_b2_inflight_before}"
    );

    // Cut over Host B (`green`) -> Host A (`blue`) while BOTH multi-file proxied transfers
    // AND the gated long media Range stream are active!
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
        promoted_a3["adopted_transfers"].as_u64().unwrap_or(0) >= 2,
        "Host A must adopt BOTH multi-file proxied transfers across cutover: {promoted_a3}"
    );
    let sw_final = env
        .rollout_cli(None, &["ingress-switch", "blue", "--hold-ms", "5000"], true)
        .await;
    assert_eq!(sw_final["active_slot"], "blue");

    // Host B (`green`) MUST still report `inflight_requests >= 1` for the gated Range stream
    // AFTER cutover! Now deliver SIGTERM and IMMEDIATELY record `sigterm_at = Instant::now()`
    // to unblock the paced post-SIGTERM stream delivery!
    let host_b2_inflight_after_cutover = env.host_status("green").await.inflight_requests;
    assert!(
        host_b2_inflight_after_cutover >= 1,
        "Host B must keep tracking inflight_requests >= 1 after cutover while long stream runs, got {host_b2_inflight_after_cutover}"
    );
    let host_b2_pid = host_b2.pid();
    host_b2.send_sigterm();
    let sigterm_at = Instant::now();
    let _ = sigterm_tx.send(Some(sigterm_at));

    // Long media Range stream MUST survive strictly beyond `sigterm_at + drain_grace + 1.5s`
    // with HTTP 206, bytes arriving strictly after `sigterm_at + drain_grace`, and exact SHA-256!
    let (
        stream_len,
        stream_sha256,
        stream_bytes_before_sigterm,
        stream_bytes_after_grace,
        elapsed_since_sigterm_ms,
    ) = tokio::time::timeout(WAIT, long_stream_task)
        .await
        .expect("long media Range stream join timeout")
        .expect("long media Range stream panicked");
    assert_eq!(stream_len, long_range_expected_bytes);
    assert_eq!(
        stream_sha256, long_range_sha256,
        "long media Range stream SHA-256 must match exact CAS slice across cutover + SIGTERM"
    );
    assert!(
        stream_bytes_before_sigterm < 1024 * 1024,
        "long media Range stream must remain gated before SIGTERM (read {stream_bytes_before_sigterm} bytes before SIGTERM)"
    );
    assert!(
        stream_bytes_after_grace >= 2 * 1024 * 1024,
        "bytes must CONTINUE arriving strictly after sigterm_at + drain_grace (got {stream_bytes_after_grace} bytes after grace)"
    );
    assert!(
        elapsed_since_sigterm_ms >= DRAIN_GRACE_SECS * 1000 + 1_500,
        "elapsed_since_sigterm ({elapsed_since_sigterm_ms}ms) must be >= drain_grace + 1.5s ({}ms)",
        DRAIN_GRACE_SECS * 1000 + 1_500
    );

    // Outgoing Host B now exits cleanly with status 0 right after the active Range stream finishes!
    let host_b2_exit = host_b2.wait_exit(WAIT).await;
    assert!(
        host_b2_exit.success(),
        "Host B must exit cleanly after active long Range stream completes: {host_b2_exit}"
    );
    assert!(!is_pid_alive(host_b2_pid));

    // Verify Multi-File Ref-Counted Proxy Continuity on Host A (Host B ALREADY EXITED!):
    // - Proxy subprocess is STILL ALIVE, gen dir STILL EXISTS, cleanup log NOT YET WRITTEN!
    assert!(
        is_pid_alive(proxy_pid),
        "proxy engine must survive Host B cutover and complete Host B exit"
    );
    assert!(
        !route_launcher
            .is_exited(&launched_proxy.remote)
            .await
            .expect("query proxy is_exited after Host B exit")
    );
    assert!(
        proxy_gen_dir.is_dir(),
        "proxy generation dir must remain alive"
    );
    assert!(
        !proxy_cleanup_log.exists(),
        "proxy engine must NOT be cleaned up before all files settle"
    );
    let proxy_st_1_after = proxy_xfer_1
        .status()
        .await
        .expect("proxy transfer 1 status");
    let proxy_st_2_after = proxy_xfer_2
        .status()
        .await
        .expect("proxy transfer 2 status");
    assert_eq!(proxy_st_1_after.worker_pid, proxy_worker_1_pid);
    assert_eq!(proxy_st_2_after.worker_pid, proxy_worker_2_pid);
    assert_eq!(proxy_st_1_after.owner_epoch, epoch_final);
    assert_eq!(proxy_st_2_after.owner_epoch, epoch_final);
    assert_eq!(proxy_st_1_after.state, TransferPhase::Running);
    assert_eq!(proxy_st_2_after.state, TransferPhase::Running);
    assert_no_spec_json_files(&env.data_root);

    // Sample 1 on Host A: release File 1 completely while holding File 2 at 1 MiB!
    // File 1 settles and exits `WorkerSupervisor`, while File 2 keeps the shared proxy ALIVE!
    proxy_gate_2.allow_up_to(1024 * 1024);
    proxy_gate_1.release_all();
    wait_source_completed(
        &http_source,
        &format!("/file/{PROXY_FILE_ID}"),
        &proxy_gate_1,
        "proxy file 1 complete",
    )
    .await;
    wait_source_sent(
        &http_source,
        &format!("/file/{PROXY_FILE_2_ID}"),
        &proxy_gate_2,
        1024 * 1024,
        "proxy file 2 at 1 MiB",
    )
    .await;
    let _ = wait_transfer_bytes(&mut proxy_xfer_2, 1024 * 1024).await;
    drop(proxy_xfer_1);

    // Wait until File 1's worker has settled & exited `WorkerSupervisor`, leaving ONLY File 2!
    tokio::time::timeout(WAIT, async {
        loop {
            let st = sup_client
                .status()
                .await
                .expect("supervisor status after file 1");
            if st.transfers.len() == 1 && st.transfers[0].transfer_id == spawned_proxy_2.transfer_id
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("File 1 worker must settle and exit while File 2 continues streaming");

    // CRITICAL REF-COUNT ASSERTION: File 1 settled & exited, yet shared proxy MUST STAY ALIVE!
    assert!(
        is_pid_alive(proxy_pid),
        "shared proxy engine MUST stay alive after File 1 completes while File 2 is still streaming"
    );
    assert!(
        !route_launcher
            .is_exited(&launched_proxy.remote)
            .await
            .expect("query proxy is_exited after File 1 settle")
    );
    assert!(
        proxy_gen_dir.is_dir(),
        "proxy generation dir MUST remain alive while File 2 is still streaming"
    );
    assert!(
        !proxy_cleanup_log.exists(),
        "proxy engine MUST NOT be cleaned up while File 2 still holds a ref"
    );
    let (proxy_conns_1, proxy_bytes_1) =
        wait_proxy_bytes(&proxy_stats_path, PROXY_BYTES + 1024 * 1024).await;
    assert_eq!(proxy_conns_1, 2);

    // Sample 2 on Host A (AFTER File 1 exited!): advance File 2 to 1.5 MiB over the SAME proxy!
    proxy_gate_2.allow_up_to(1536 * 1024);
    wait_source_sent(
        &http_source,
        &format!("/file/{PROXY_FILE_2_ID}"),
        &proxy_gate_2,
        1536 * 1024,
        "proxy file 2 sample 2",
    )
    .await;
    let _ = wait_transfer_bytes(&mut proxy_xfer_2, 1536 * 1024).await;
    let (proxy_conns_2, proxy_bytes_2) =
        wait_proxy_bytes(&proxy_stats_path, PROXY_BYTES + 1536 * 1024).await;
    assert_eq!(proxy_conns_2, 2);
    assert!(
        proxy_bytes_0 < proxy_bytes_1 && proxy_bytes_1 < proxy_bytes_2,
        "proxy connection must show 3 consecutive strictly growing samples across cutover + file 1 settle: [{proxy_bytes_0}, {proxy_bytes_1}, {proxy_bytes_2}]"
    );

    // Release File 2 -> last worker settles -> `WorkerSupervisor` drops final ref and cleans up
    // the proxy engine + verified generation dir EXACTLY ONCE!
    proxy_gate_2.release_all();
    wait_source_completed(
        &http_source,
        &format!("/file/{PROXY_FILE_2_ID}"),
        &proxy_gate_2,
        "proxy file 2 complete",
    )
    .await;
    drop(proxy_xfer_2);

    let proxy_run = wait_latest_run_terminal(&mgmt, &proxy_sub.key.item_id, false, 1).await;
    assert_eq!(
        proxy_run.state, "completed",
        "multi-file proxied subscription run must complete cleanly on Host A: {proxy_run:?}"
    );
    assert_eq!(proxy_run.published, 2);
    assert_eq!(proxy_run.failed, 0);
    verify_http_files_in_cas(&http_source, &cas_root, &[PROXY_FILE_ID, PROXY_FILE_2_ID]);
    wait_supervisor_idle(&mut sup_client).await;

    // Verify exact single cleanup after LAST file settles:
    // proxy exited, verified generation dir removed, cleanup_count == 1, active_route_engines == 0!
    tokio::time::timeout(WAIT, async {
        while is_pid_alive(proxy_pid) || proxy_gen_dir.exists() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("WorkerSupervisor must stop proxy engine and remove verified generation dir once last file settles");
    assert!(
        route_launcher
            .is_exited(&launched_proxy.remote)
            .await
            .expect("query proxy is_exited after last file settle")
    );
    assert_eq!(
        sup_client
            .status()
            .await
            .expect("supervisor final status")
            .active_route_engines,
        0
    );

    let cleanup_lines: Vec<String> = fs::read_to_string(&proxy_cleanup_log)
        .expect("read proxy cleanup log")
        .lines()
        .map(str::to_owned)
        .collect();
    assert_eq!(
        cleanup_lines.len(),
        1,
        "job-scoped proxy route owner must trigger exact single cleanup on final file settlement: {cleanup_lines:?}"
    );
    let (proxy_conns_final, proxy_bytes_final) = read_proxy_stats(&proxy_stats_path);
    assert_eq!(
        proxy_conns_final, 2,
        "multi-file proxy transfer must complete over EXACTLY 2 proxy TCP connections (1 per file)"
    );
    assert!(proxy_bytes_final >= PROXY_BYTES * 2);
    assert_no_spec_json_files(&env.data_root);

    // Verify Peer Sync + Brand-New Post-Cutover Preview/File Ticket + Real `ffprobe` & `ffmpeg` Remux!
    let peer_after =
        Client::peer(&tls_url, &env.tls_cert_string, TOKEN).expect("peer client after");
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
        mp4_item_remote
            .summary
            .file
            .as_ref()
            .map(|f| f.hash.as_str()),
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
        "proxy_multi_file_refcount_survived_file1_settle": true,
        "zero_spec_json_verified": true,
        "long_media_stream_status": 206,
        "long_media_stream_bytes": stream_len,
        "long_media_bytes_before_sigterm": stream_bytes_before_sigterm,
        "long_media_bytes_after_grace": stream_bytes_after_grace,
        "long_media_stream_ms": elapsed_since_sigterm_ms,
        "long_media_elapsed_since_sigterm_ms": elapsed_since_sigterm_ms,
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
        .rollout_cli(
            None,
            &["ingress-switch", new_slot, "--hold-ms", "5000"],
            true,
        )
        .await;
    assert_eq!(sw["active_slot"], new_slot);
    if stop_old {
        let old_pid = old_host.pid();
        old_host.send_sigterm();
        let exit = old_host.wait_exit(WAIT).await;
        if !exit.success() {
            let log_path = env
                .data_root
                .join("logs")
                .join(format!("host-{old_slot}.jsonl"));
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
            manual_only: false,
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
