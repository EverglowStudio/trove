#![cfg(all(unix, feature = "nas"))]
//! Source-only direct TLS/isolated PG contract, scheduled centrally.
#[path = "nas_management_auth_support/mod.rs"]
#[allow(dead_code)]
mod auth_support;
#[path = "../src/bin/trove-nas/config.rs"]
mod config;
#[path = "../src/bin/host_support/mod.rs"]
mod host_support;
#[path = "../src/bin/trove-nas/layout.rs"]
mod layout;
#[allow(dead_code)]
#[path = "placement_support/media.rs"]
mod media;
#[path = "../src/bin/trove-nas-mount/pair.rs"]
mod pair;
#[path = "../src/bin/trove-nas/retention.rs"]
mod retention;
#[path = "../src/bin/trove-nas/runtime.rs"]
pub mod runtime;
#[path = "../src/bin/trove-nas/schema.rs"]
mod schema;
#[path = "../src/bin/trove-nas/transport.rs"]
mod transport;
#[path = "../src/bin/writeback/mod.rs"]
pub mod writeback;

use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    io::Write,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::net::TcpListener;
use trove_host::{
    execution_placement::control::{
        ExecutionIdentity, PlacementClient, PlacementScope, RunOptions,
    },
    processing_worker::ProcessingWorker,
    remote_remux::TrustedVideoTools,
};
use trove_management::{api as product, placement::*};
use weft_media_derive::ToolPaths;
use weft_plugin_sdk::*;

fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}
fn id() -> String {
    uuid::Uuid::now_v7().to_string()
}
fn root() -> PathBuf {
    std::env::var_os("BATCH_VIDEO_ROOT").unwrap().into()
}
fn sample(id: &str) -> PathBuf {
    let index: u8 = id.parse().unwrap();
    assert!(index < 10);
    root().join(format!("{index}.mkv"))
}
fn event(what: &str, item: &str) {
    let mut f = fs::OpenOptions::new()
        .append(true)
        .open(root().join("events"))
        .unwrap();
    writeln!(f, "download {what} {item} {}", now()).unwrap();
}

struct Fixture;
impl Plugin for Fixture {
    fn manifest(&self) -> Manifest {
        Manifest {
            protocol_version: PROTOCOL_VERSION,
            plugin_id: "batch".into(),
            artifact: "batch-v1".into(),
            capabilities: vec!["discover".into(), "read".into()],
            ..Default::default()
        }
    }
    async fn discover_stream(
        &self,
        call: Call,
        request: DiscoverRequest,
    ) -> Result<DiscoveryStream, ConnectError> {
        let path = sample(&request.target);
        Ok(Box::pin(futures::stream::iter([Ok(DiscoveryFrame {
            invocation: Some(call.invocation).into(),
            sequence: 1,
            r#final: true,
            entry: Some(Target {
                id: request.target,
                display_name: path.file_name().unwrap().to_str().unwrap().into(),
                version: "v1".into(),
                size: Some(path.metadata().unwrap().len()),
                ..Default::default()
            })
            .into(),
            ..Default::default()
        })])))
    }
    async fn read(&self, call: Call, request: ReadRequest) -> Result<PluginStream, ConnectError> {
        let id = request.target.id.clone();
        let bytes = tokio::fs::read(sample(&id)).await.unwrap();
        Ok(Box::pin(async_stream::try_stream! {
            event("begin",&id);
            let mut offset=0;let mut sequence=0;
            for chunk in bytes.chunks(16 * 1024){
                tokio::time::sleep(Duration::from_millis(45)).await;
                sequence+=1;
                yield ReadFrame{invocation:Some(call.invocation.clone()).into(),sequence,offset,data:chunk.to_vec(),..Default::default()};
                offset+=chunk.len() as u64;
            }
            event("end",&id);
            yield ReadFrame{invocation:Some(call.invocation).into(),sequence:sequence+1,offset,complete:true,..Default::default()};
        }))
    }
}
#[test]
#[ignore = "only the owned provider process for processing_batch"]
fn batch_provider() {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let l = tokio::net::UnixListener::bind(std::env::var_os("WEFT_PLUGIN_SOCKET").unwrap())
                .unwrap();
            Server::new(Fixture)
                .unwrap()
                .serve(l, CancellationToken::new())
                .await
                .unwrap();
        });
}
fn wrapper(root: &Path, role: &str) -> PathBuf {
    let ffmpeg = std::env::var("WEFT_M10_FFMPEG").unwrap();
    let python = std::env::var("WEFT_M10_PYTHON").unwrap();
    let output = root.join(format!("ffmpeg-{role}"));
    let source = format!(
        r#"#!{python}
import hashlib, os, pathlib, socket, subprocess, sys, time
real={ffmpeg:?}
role={role:?}
events=pathlib.Path({events:?})
if '-copyts' not in sys.argv or not pathlib.Path('input').exists():
    os.execv(real, [real]+sys.argv[1:])
identity=hashlib.sha256(pathlib.Path('input').read_bytes()).hexdigest()
def emit(phase):
    with events.open('a') as f: f.write(f'{{role}} {{phase}} {{identity}} {{time.time_ns()//1000000}}\n')
emit('begin')
if role=='mac' and sum(l.startswith(('mac end ', 'nas end ')) for l in events.read_text().splitlines()) >= 5:
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as gate:
        gate.connect(str(events.with_suffix('.disconnect')))
        gate.sendall((identity + '\n').encode())
        gate.recv(1)
rc=subprocess.call([real]+sys.argv[1:])
emit('end')
sys.exit(rc)
"#,
        events = root.join("events").to_str().unwrap()
    );
    fs::write(&output, source).unwrap();
    fs::set_permissions(&output, fs::Permissions::from_mode(0o700)).unwrap();
    output
}
fn make_media(root: &Path) -> Vec<(u64, String)> {
    let ffmpeg = std::env::var_os("WEFT_M10_FFMPEG").unwrap();
    fs::write(root.join("events"), []).unwrap();
    let input = root.join("corpus.mp4");
    fs::write(&input, media::sample()).unwrap();
    // Ten packet-distinct clips from the standard verified video. The provider
    // uses 16 KiB every 45 ms per stream, approximately 356 KiB/s before I/O.
    (0..10)
        .map(|index| {
            let output = root.join(format!("{index}.mkv"));
            let duration = format!("{:.2}", 3.0 + 0.1 * f64::from(index));
            assert!(
                std::process::Command::new(&ffmpeg)
                    .args(["-nostdin", "-loglevel", "error", "-i"])
                    .arg(&input)
                    .args([
                        "-map", "0:v:0", "-map", "0:a:0", "-t", &duration, "-c", "copy", "-f",
                        "matroska"
                    ])
                    .arg(&output)
                    .status()
                    .unwrap()
                    .success()
            );
            let bytes = fs::read(output).unwrap();
            (
                bytes.len() as u64,
                blake3::hash(&bytes).to_hex().to_string(),
            )
        })
        .collect()
}
fn ranges(events: &str, role: &str) -> Vec<(u64, u64)> {
    let mut open = BTreeMap::new();
    let mut ranges = Vec::new();
    for line in events.lines() {
        let p: Vec<_> = line.split_whitespace().collect();
        if p.len() != 4 || p[0] != role {
            continue;
        }
        let t = p[3].parse().unwrap();
        if p[1] == "begin" {
            open.insert(p[2], t);
        } else if let Some(begin) = open.remove(p[2]) {
            ranges.push((begin, t));
        }
    }
    ranges
}
fn union(mut a: Vec<(u64, u64)>) -> Vec<(u64, u64)> {
    a.sort_unstable();
    let mut out: Vec<(u64, u64)> = Vec::new();
    for (b, e) in a {
        if let Some(last) = out.last_mut()
            && b <= last.1
        {
            last.1 = last.1.max(e);
        } else {
            out.push((b, e));
        }
    }
    out
}
fn physical(dir: &Path) -> BTreeSet<String> {
    let mut out = BTreeSet::new();
    for child in fs::read_dir(dir).unwrap().map(Result::unwrap) {
        if child.file_type().unwrap().is_dir() {
            out.extend(physical(&child.path()));
        } else {
            out.insert(child.file_name().into_string().unwrap());
        }
    }
    out
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
#[ignore = "real PostgreSQL, Mac processing service, TLS CAS Range and ten distinct FFmpeg videos"]
async fn ten_videos_offload_overlap_then_disconnect_to_nas() {
    let mut input = auth_support::Input::new();
    input.enable();
    let root = input.root.path();
    let disconnect_gate = tokio::net::UnixListener::bind(root.join("events.disconnect")).unwrap();
    let media = make_media(root);
    let mac_ffmpeg = wrapper(root, "mac");
    let nas_ffmpeg = wrapper(root, "nas");
    let fingerprint = |path: &Path| blake3::hash(&fs::read(path).unwrap()).to_hex().to_string();
    let mac_fingerprint = fingerprint(&mac_ffmpeg);
    let nas_fingerprint = fingerprint(&nas_ffmpeg);
    input.config.database_url_file = std::env::var_os("TROVE_TEST_DATABASE_URL_FILE")
        .unwrap()
        .into();
    input.config.staging_bytes = 32 << 20;
    let initialized = runtime::NasHost::initialize(input.config.clone())
        .await
        .unwrap();
    let node = initialized.owner().identity().to_owned();
    initialized.close().await.unwrap();
    drop(initialized);
    let mac_socket = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mac_address = mac_socket.local_addr().unwrap();
    let proxy = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let proxy_address = proxy.local_addr().unwrap();
    let mac_cert = rcgen::generate_simple_self_signed(vec!["127.0.0.1".into()]).unwrap();
    let mac_token = "mac-processing-case-only-0123456789abcdef";
    auth_support::write(&root.join("mac.cert"), mac_cert.cert.pem().as_bytes());
    auth_support::write(&root.join("mac-token"), mac_token.as_bytes());
    let pair = root.join("processing-pair.json");
    auth_support::write(&pair,&serde_json::to_vec(&serde_json::json!({"workspace_id":auth_support::WORKSPACE,"pairing_id":"mac-compute","base_url":format!("https://{proxy_address}"),"trusted_cert_file":root.join("mac.cert"),"token_file":root.join("mac-token")})).unwrap());
    input.config.execution = Some(config::execution::Config {
        execution_node_id: node.clone(),
        workspace_id: auth_support::WORKSPACE.into(),
        save_targets: vec![config::execution::SaveTarget::Local {}],
        processing_pair_file: Some(pair),
    });
    let ffprobe: PathBuf = std::env::var_os("WEFT_M10_FFPROBE").unwrap().into();
    let nas = runtime::NasHost::open_with_remote_remux(
        input.config.clone(),
        None,
        TrustedVideoTools {
            worker_executable: std::env::var_os("WEFT_M12_DERIVE_EXECUTABLE")
                .unwrap()
                .into(),
            ffmpeg: nas_ffmpeg,
            ffprobe: ffprobe.clone(),
            video_hwaccel: weft_media_derive::VideoHwAccel::None,
        },
    )
    .await
    .unwrap();
    let client = input.client(&nas, auth_support::LIBRARY_TOKEN);
    let mac = ProcessingWorker::open(
        auth_support::WORKSPACE.into(),
        client.clone(),
        root.join("worker-cache"),
        ToolPaths {
            ffmpeg: Some(mac_ffmpeg),
            ffprobe: Some(ffprobe),
            vips: None,
            vipsheader: None,
            ..Default::default()
        },
    )
    .unwrap();
    let mac_tls = weft_core::lan::LanConfig::from_pem(
        mac_cert.cert.pem().as_bytes(),
        mac_cert.signing_key.serialize_pem().as_bytes(),
        mac_token,
    )
    .unwrap();
    let close = weft_core::CancellationToken::new();
    let serving = tokio::spawn(weft_core::lan::serve_lan_service(
        mac_socket,
        weft_core::rpc::configured_service(mac.register(connectrpc::Router::new())),
        close.clone(),
        mac_tls,
    ));
    let disconnect = tokio_util::sync::CancellationToken::new();
    let cut = disconnect.clone();
    let proxy_task = tokio::spawn(async move {
        let mut sockets = tokio::task::JoinSet::new();
        loop {
            tokio::select! {biased;_=cut.cancelled()=>break,accepted=proxy.accept()=>{
                let(mut incoming,_)=accepted.unwrap(); sockets.spawn(async move{let mut dest=tokio::net::TcpStream::connect(mac_address).await.unwrap();let _=tokio::io::copy_bidirectional(&mut incoming,&mut dest).await;});},
                Some(_)=sockets.join_next()=>{},
            }
        }
        sockets.shutdown().await;
    });
    let mut exe = weft_plugin_host::Executable::new(std::env::current_exe().unwrap());
    exe.args = ["--exact", "batch_provider", "--ignored", "--nocapture"]
        .into_iter()
        .map(Into::into)
        .collect();
    exe.env
        .insert("BATCH_VIDEO_ROOT".into(), root.as_os_str().into());
    nas.management()
        .register(
            weft_plugin_host::Registration {
                plugin_id: "batch".into(),
                artifact: "batch-v1".into(),
                endpoint: weft_plugin_host::Endpoint::Executable(exe),
                startup_timeout: Duration::from_secs(30),
                shutdown_timeout: Duration::from_secs(5),
            },
            None,
        )
        .await
        .unwrap();
    nas.management()
        .enable_route(product::RouteEnable {
            node_id: "direct".into(),
            enabled: true,
            ..Default::default()
        })
        .await
        .unwrap();
    let scope = PlacementScope {
        execution_node_id: node.clone(),
        space: auth_support::space(),
    };
    let ctrl = Arc::new(PlacementClient::new(client.clone(), scope).unwrap());
    let mut keys = Vec::new();
    for (i, (size, _)) in media.iter().enumerate() {
        let source_id = id();
        let remote = i.to_string();
        let name = format!("{i}.mkv");
        nas.management()
            .store
            .mutate(product::Mutation {
                command_id: id(),
                record: Some(product::Record {
                    value: Some(product::record::Value::Source(
                        product::Source {
                            id: source_id.clone(),
                            workspace_id: auth_support::WORKSPACE.into(),
                            provider: "batch".into(),
                            execution_node_id: node.clone(),
                            remote_id: remote.clone(),
                            label: name.clone(),
                            entry_name: name.clone(),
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
        let key = PlacementKey {
            execution_node_id: node.clone(),
            job: weft_ingest::JobKey {
                namespace: "trove".into(),
                command_id: id(),
            },
        };
        ctrl.submit(PlacementIntent {
            key: key.clone(),
            source_id,
            expected_source_revision: 1,
            artifact: "batch-v1".into(),
            max_file_bytes: 4 << 20,
            expected_root: weft_ingest::jobs::SourceTarget {
                public_metadata: Vec::new(),
                id: remote,
                name,
                version: "v1".into(),
                directory: false,
                size: Some(*size),
            },
            save_node_ids: vec![node.clone()],
            processing: Processing::Mp4StreamCopy {
                streams: vec![0, 1],
            },
        })
        .await
        .unwrap();
        keys.push(key);
    }
    let mut tasks = tokio::task::JoinSet::new();
    for key in keys.clone() {
        let ctrl = ctrl.clone();
        let management = nas.management();
        let record_events = root.join("events");
        tasks.spawn(async move {
            let finished = ctrl
                .run(
                    &key,
                    RunOptions {
                        identity: ExecutionIdentity::Anonymous,
                        route: product::RouteChoice {
                            selection: Some(product::route_choice::Selection::Direct(true)),
                            ..Default::default()
                        },
                    },
                )
                .await
                .unwrap();
            if let Err(remote) = finished.into_result() {
                let local = management
                    .wait(&key.job.command_id)
                    .await
                    .err()
                    .map(|failure| failure.cause);
                panic!(
                    "placement failed: {remote:?}; local={local:?}; events={}",
                    fs::read_to_string(&record_events).unwrap()
                );
            }
        });
    }
    let events_path = root.join("events");
    let (interrupted, _held_worker) = tokio::time::timeout(Duration::from_secs(100), async {
        use tokio::io::AsyncBufReadExt;
        loop {
            tokio::select! {
                connection = disconnect_gate.accept() => {
                    let (stream, _) = connection.unwrap();
                    let mut stream = tokio::io::BufReader::new(stream);
                    let mut identity = String::new();
                    stream.read_line(&mut identity).await.unwrap();
                    let identity = identity.trim_end().to_owned();
                    assert_eq!(identity.len(), 64);
                    break (identity, stream);
                }
                done = tasks.join_next() => done.expect("ten jobs ended before disconnect").unwrap(),
            }
        }
    })
    .await
    .unwrap();
    let lost = now();
    // Graceful worker shutdown arrives while the stream is open. A TCP reset
    // alone would hide an incorrectly successful end-of-stream response.
    mac.close().await.unwrap();
    close.cancel();
    serving.await.unwrap().unwrap();
    disconnect.cancel();
    proxy_task.await.unwrap();
    while let Some(done) = tasks.join_next().await {
        done.unwrap();
    }
    let mut referenced = BTreeSet::new();
    let mut mac_published = 0;
    let mut nas_published = 0;
    for (key, (size, hash)) in keys.iter().zip(&media) {
        let snapshot = ctrl.get(key).await.unwrap();
        let a = snapshot.placement.artifact().unwrap();
        assert_eq!((&a.original.file.size, &a.original.file.hash), (size, hash));
        referenced.extend([a.original.file.hash.clone(), a.output.file.hash.clone()]);
        assert_ne!(a.original.item_id, a.output.item_id);
        let producer = &a
            .remux
            .as_ref()
            .unwrap()
            .producer
            .tools
            .ffmpeg
            .executable_blake3;
        if producer == &mac_fingerprint {
            mac_published += 1;
        } else {
            assert_eq!(producer, &nas_fingerprint);
            nas_published += 1;
        }
    }
    assert_eq!(referenced.len(), 20);
    let actual = physical(&input.config.data_root.join("cas/objects"));
    assert_eq!(actual, referenced);
    let events = fs::read_to_string(events_path).unwrap();
    let fallback = events
        .lines()
        .find_map(|l| {
            let p: Vec<_> = l.split_whitespace().collect();
            (p[0] == "nas" && p[1] == "begin" && p[2] == interrupted)
                .then(|| p[3].parse::<u64>().unwrap())
        })
        .unwrap()
        - lost;
    let downloads = union(ranges(&events, "download"));
    let mut rendering = ranges(&events, "mac");
    rendering.extend(ranges(&events, "nas"));
    let renders = union(rendering);
    let overlap: u64 = downloads
        .iter()
        .flat_map(|(a, b)| {
            renders
                .iter()
                .map(move |(c, d)| b.min(d).saturating_sub(*a.max(c)))
        })
        .sum();
    let duration = |set: &[(u64, u64)]| set.iter().map(|(a, b)| b - a).sum::<u64>();
    let ratio = overlap as f64 / duration(&renders).min(duration(&downloads)) as f64;
    println!(
        "PROCESSING_BATCH videos=10 original_and_derived_cas={} orphans=0 download_ms={} remux_ms={} overlap_ms={overlap} overlap_ratio={ratio:.4} fallback_ms={fallback} mac_completed={} nas_completed={}",
        actual.len(),
        duration(&downloads),
        duration(&renders),
        ranges(&events, "mac").len(),
        ranges(&events, "nas").len()
    );
    assert!(fallback <= 30_000 && ratio >= 0.5);
    assert!(mac_published > 0 && nas_published > 0);
    assert_eq!(
        (mac_published, nas_published),
        (ranges(&events, "mac").len(), ranges(&events, "nas").len())
    );
    println!("PUBLISHED_PRODUCERS mac={mac_published} nas={nas_published}");
    assert!(
        fs::read_dir(root.join("worker-cache"))
            .unwrap()
            .all(|entry| !entry
                .unwrap()
                .file_name()
                .to_string_lossy()
                .starts_with("render-"))
    );
    let received = input.config.data_root.join("media-derive-scratch.paired");
    assert!(fs::read_dir(received).unwrap().next().is_none());
    client.close().await;
    nas.close().await.unwrap();
}
