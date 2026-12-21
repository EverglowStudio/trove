#![cfg(unix)]
//! Deterministic contracts for host-level shared scratch admission, R7 plugin
//! health & bounded automatic respawn, and O1/O2/O3 management RPC + CLI observability.

use std::{
    collections::{BTreeMap, VecDeque},
    fs, io,
    os::unix::process::ExitStatusExt,
    path::{Path, PathBuf},
    process::{ExitStatus, Output, Stdio},
    sync::{
        Arc, Mutex,
        atomic::{AtomicI64, AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::{io::AsyncWriteExt, sync::Notify};
use tokio_util::sync::CancellationToken;
use trove_management::{
    Management, ManagementStore, PluginCacheSnapshot, PluginHealth, PluginObserver, api, rpc,
    scratch::{ScratchAdmission, ScratchLocation, ScratchPolicy, ScratchVolumeProbe, VolumeSpace},
};
use weft_core::{files::FileStore, managed_files::ManagedFiles, service::Owner};
use weft_host_logging::Logging;
use weft_ingest::{Config as IngestConfig, IngestRuntime};
use weft_plugin_host::{Endpoint, Executable, Host, PluginHandle, Registration};
use weft_plugin_sdk::{
    CacheStats as SdkCacheStats, Call, ConnectError, DiscoverRequest, DiscoveryFrame,
    DiscoveryStream, Manifest, PROTOCOL_VERSION, Plugin as SdkPlugin, PluginStream, Progress,
    ProgressPhase, ProgressStageState, ProgressTotalKind, ProgressUnit, ReadFrame, ReadRequest,
    Server, Target,
};
use weft_route::RouteRuntime;
use weft_storage::Store;

use api::{
    Empty, HostLogFilter, JobPage, JobTargetFilter, ListJobTargetsRequest, LogLevel, Mutation,
    QueryLogsRequest, Record, RouteChoice, RouteEnable, Source, Start, StatusDigestRequest, Submit,
    TaskPhase, TaskStageState, record, route_choice,
};

const CONTENT: &[u8] = b"deterministic observability fixture payload bytes";
const GIB: u64 = 1024 * 1024 * 1024;
const MIB: u64 = 1024 * 1024;
const SECRET_ENV_VALUE: &str = "SYNTHETIC_SECRET_ENV_VALUE_NEVER_LOG";

fn id() -> String {
    uuid::Uuid::now_v7().to_string()
}

struct ObsFixtureProvider;

impl SdkPlugin for ObsFixtureProvider {
    fn manifest(&self) -> Manifest {
        let artifact = if std::env::var_os("OBS_RESPAWN_BAD_ARTIFACT").is_some()
            && std::env::var_os("OBS_RESPAWN_BAD_MARKER").is_some_and(|p| Path::new(&p).exists())
        {
            "mismatched-artifact".into()
        } else {
            "obs-v1".into()
        };
        let plugin_id = std::env::var("OBS_PLUGIN_ID").unwrap_or_else(|_| "obs-fixture".into());
        Manifest {
            protocol_version: PROTOCOL_VERSION,
            incremental_discovery: plugin_id == "obs-backfill",
            plugin_id,
            artifact,
            capabilities: vec!["discover".into(), "read".into()],
            ..Default::default()
        }
    }

    async fn discover_stream(
        &self,
        call: Call,
        req: DiscoverRequest,
    ) -> Result<DiscoveryStream, ConnectError> {
        let entry = match req.target.as_str() {
            "single-file" | "single-file-2" | "crash-once" | "protocol-violation" => Target {
                id: req.target.clone(),
                display_name: format!("private-{}.bin", req.target),
                version: "v1".into(),
                size: Some(CONTENT.len() as u64),
                directory: false,
                ..Default::default()
            },
            "fail-file" => Target {
                id: "fail-file".into(),
                display_name: "private-fail-file.bin".into(),
                version: "v1".into(),
                size: Some(CONTENT.len() as u64),
                directory: false,
                ..Default::default()
            },
            "multi-dir" => Target {
                id: "multi-dir".into(),
                display_name: "private-dir".into(),
                version: "v1".into(),
                directory: true,
                ..Default::default()
            },
            "multi-dir/ok-a" => Target {
                id: "multi-dir/ok-a".into(),
                display_name: "private-ok-a.bin".into(),
                version: "v1".into(),
                size: Some(CONTENT.len() as u64),
                directory: false,
                ..Default::default()
            },
            "multi-dir/ok-b" => Target {
                id: "multi-dir/ok-b".into(),
                display_name: "private-ok-b.bin".into(),
                version: "v1".into(),
                size: Some(CONTENT.len() as u64),
                directory: false,
                ..Default::default()
            },
            "multi-dir/fail-c" => Target {
                id: "multi-dir/fail-c".into(),
                display_name: "private-fail-c.bin".into(),
                version: "v1".into(),
                size: Some(CONTENT.len() as u64),
                directory: false,
                ..Default::default()
            },
            "multi-dir/gated-d" => Target {
                id: "multi-dir/gated-d".into(),
                display_name: "private-gated-d.bin".into(),
                version: "v1".into(),
                size: Some(CONTENT.len() as u64),
                directory: false,
                ..Default::default()
            },
            _ => return Err(ConnectError::not_found("unknown fixture target")),
        };
        let targets = if req.target == "multi-dir" && !req.describe_only {
            let mut items = vec![
                Target {
                    id: "multi-dir/ok-a".into(),
                    display_name: "private-ok-a.bin".into(),
                    version: "v1".into(),
                    size: Some(CONTENT.len() as u64),
                    directory: false,
                    ..Default::default()
                },
                Target {
                    id: "multi-dir/ok-b".into(),
                    display_name: "private-ok-b.bin".into(),
                    version: "v1".into(),
                    size: Some(CONTENT.len() as u64),
                    directory: false,
                    ..Default::default()
                },
                Target {
                    id: "multi-dir/fail-c".into(),
                    display_name: "private-fail-c.bin".into(),
                    version: "v1".into(),
                    size: Some(CONTENT.len() as u64),
                    directory: false,
                    ..Default::default()
                },
            ];
            if std::env::var_os("OBS_GATE_SOCKET").is_some() {
                items.push(Target {
                    id: "multi-dir/gated-d".into(),
                    display_name: "private-gated-d.bin".into(),
                    version: "v1".into(),
                    size: Some(CONTENT.len() as u64),
                    directory: false,
                    ..Default::default()
                });
            }
            items
        } else {
            Vec::new()
        };
        Ok(Box::pin(futures::stream::iter([Ok(DiscoveryFrame {
            invocation: Some(call.invocation).into(),
            sequence: 1,
            r#final: true,
            entry: Some(entry).into(),
            targets,
            ..Default::default()
        })])))
    }

    fn cache_stats(&self) -> Option<SdkCacheStats> {
        std::env::var_os("OBS_REPORT_CACHE_STATS").map(|_| SdkCacheStats {
            cache_hits: 11,
            cache_misses: 3,
            cache_evictions: 1,
            cold_rebuilds: 2,
            cache_entries: 5,
            cache_bytes: 16384,
            ..Default::default()
        })
    }

    async fn read(&self, call: Call, req: ReadRequest) -> Result<PluginStream, ConnectError> {
        if req.target.id == "crash-once"
            && let Some(marker) = std::env::var_os("OBS_CRASH_ONCE_FILE")
            && !Path::new(&marker).exists()
        {
            fs::write(&marker, b"crashed").unwrap();
            std::process::exit(42);
        }
        if req.target.id == "protocol-violation" {
            // Invalid ReadFrame sequence (99 != 1) causes SDK validator to emit an unmarked
            // wire DataLoss error, which weft-plugin-host classifies as a protocol violation.
            return Ok(Box::pin(futures::stream::iter([Ok(ReadFrame {
                invocation: Some(call.invocation).into(),
                sequence: 99,
                offset: 0,
                data: CONTENT.to_vec(),
                complete: true,
                ..Default::default()
            })])));
        }
        if req.target.id == "fail-file" || req.target.id == "multi-dir/fail-c" {
            return Err(ConnectError::not_found("synthetic missing remote media"));
        }
        if req.target.id == "multi-dir/gated-d"
            && let Some(path) = std::env::var_os("OBS_GATE_SOCKET")
        {
            use tokio::io::AsyncReadExt;
            let stage_gate = std::env::var_os("OBS_STAGE_GATE").is_some();
            if stage_gate {
                call.progress.report(Progress {
                    stage_instance: 1,
                    phase: ProgressPhase::SourceDownload.into(),
                    unit: ProgressUnit::Bytes.into(),
                    completed: CONTENT.len() as u64,
                    total: Some(CONTENT.len() as u64),
                    total_kind: ProgressTotalKind::Exact.into(),
                    stage_state: ProgressStageState::Reused.into(),
                    ..Default::default()
                })?;
            }
            let mut stream = tokio::net::UnixStream::connect(path)
                .await
                .map_err(|_| ConnectError::internal("gate connect"))?;
            stream
                .write_all(b"g")
                .await
                .map_err(|_| ConnectError::internal("gate write"))?;
            let mut ack = [0u8; 1];
            tokio::select! {
                _ = call.cancelled.cancelled() => return Err(ConnectError::canceled("cancelled")),
                res = stream.read_exact(&mut ack) => {
                    res.map_err(|_| ConnectError::internal("gate read"))?;
                }
            }
            if stage_gate {
                call.progress.begin(
                    ProgressPhase::Remux,
                    ProgressUnit::Bytes,
                    Some(CONTENT.len() as u64),
                    ProgressTotalKind::Exact,
                )?;
                stream
                    .write_all(b"m")
                    .await
                    .map_err(|_| ConnectError::internal("gate write remux"))?;
                let mut ack2 = [0u8; 1];
                tokio::select! {
                    _ = call.cancelled.cancelled() => return Err(ConnectError::canceled("cancelled")),
                    res = stream.read_exact(&mut ack2) => {
                        res.map_err(|_| ConnectError::internal("gate read remux"))?;
                    }
                }
            }
        }
        let offset = usize::try_from(req.offset).unwrap_or(CONTENT.len());
        let slice = &CONTENT[offset.min(CONTENT.len())..];
        let mut frames = Vec::new();
        let mut seq = 1u64;
        if !slice.is_empty() {
            frames.push(Ok(ReadFrame {
                invocation: Some(call.invocation.clone()).into(),
                sequence: seq,
                offset: req.offset,
                data: slice.to_vec(),
                ..Default::default()
            }));
            seq += 1;
        }
        frames.push(Ok(ReadFrame {
            invocation: Some(call.invocation).into(),
            sequence: seq,
            offset: CONTENT.len() as u64,
            complete: true,
            ..Default::default()
        }));
        Ok(Box::pin(futures::stream::iter(frames)))
    }
}

#[test]
#[ignore = "spawned by observability_and_resilience_contract as a real plugin child process"]
fn obs_fixture_plugin() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        if let (Some(sock), Some(marker)) = (
            std::env::var_os("OBS_STARTUP_GATE_SOCKET"),
            std::env::var_os("OBS_STARTUP_GATE_MARKER"),
        ) && Path::new(&marker).exists()
        {
            use tokio::io::AsyncReadExt;
            let mut stream = tokio::net::UnixStream::connect(sock).await.unwrap();
            stream.write_all(b"s").await.unwrap();
            let mut release = [0u8; 1];
            let _ = stream.read_exact(&mut release).await;
        }
        let listener =
            tokio::net::UnixListener::bind(std::env::var_os("WEFT_PLUGIN_SOCKET").unwrap())
                .unwrap();
        Server::new(ObsFixtureProvider)
            .unwrap()
            .serve(listener, CancellationToken::new())
            .await
            .unwrap();
    });
}

fn fixture_registration(plugin_id: &str) -> Registration {
    let mut executable = Executable::new(std::env::current_exe().unwrap());
    executable.args = vec![
        "--exact".into(),
        "obs_fixture_plugin".into(),
        "--ignored".into(),
        "--nocapture".into(),
    ];
    executable
        .env
        .insert("OBS_PLUGIN_ID".into(), plugin_id.into());
    executable
        .env
        .insert("SYNTHETIC_SECRET_ENV".into(), SECRET_ENV_VALUE.into());
    Registration {
        plugin_id: plugin_id.into(),
        artifact: "obs-v1".into(),
        endpoint: Endpoint::Executable(executable),
        startup_timeout: Duration::from_secs(15),
        shutdown_timeout: Duration::from_secs(3),
    }
}

struct FakeProbe {
    space: Mutex<VolumeSpace>,
    probes: AtomicUsize,
    probed: Notify,
}

impl FakeProbe {
    fn new(available_bytes: u64, total_bytes: u64, used_bytes: Option<u64>) -> Arc<Self> {
        Arc::new(Self {
            space: Mutex::new(VolumeSpace {
                available_bytes,
                total_bytes,
                used_bytes,
            }),
            probes: AtomicUsize::new(0),
            probed: Notify::new(),
        })
    }

    fn set(&self, available_bytes: u64, used_bytes: Option<u64>) {
        let mut guard = self.space.lock().unwrap();
        guard.available_bytes = available_bytes;
        guard.used_bytes = used_bytes;
    }

    fn probe_count(&self) -> usize {
        self.probes.load(Ordering::SeqCst)
    }

    async fn wait_probes(&self, min_count: usize) {
        loop {
            let notified = self.probed.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.probes.load(Ordering::SeqCst) >= min_count {
                return;
            }
            notified.await;
        }
    }
}

impl ScratchVolumeProbe for FakeProbe {
    fn probe(&self) -> io::Result<VolumeSpace> {
        let value = *self.space.lock().unwrap();
        self.probes.fetch_add(1, Ordering::SeqCst);
        self.probed.notify_waiters();
        Ok(value)
    }
}

#[derive(Default)]
struct MockObserver {
    health_by_instance: Mutex<BTreeMap<String, PluginHealth>>,
    health_sequence_by_instance: Mutex<BTreeMap<String, VecDeque<PluginHealth>>>,
    cache_by_instance: Mutex<BTreeMap<String, PluginCacheSnapshot>>,
}

impl MockObserver {
    fn set_health(&self, instance_id: &str, health: PluginHealth) {
        self.health_sequence_by_instance
            .lock()
            .unwrap()
            .remove(instance_id);
        self.health_by_instance
            .lock()
            .unwrap()
            .insert(instance_id.to_owned(), health);
    }

    fn set_health_sequence(&self, instance_id: &str, sequence: Vec<PluginHealth>) {
        self.health_sequence_by_instance
            .lock()
            .unwrap()
            .insert(instance_id.to_owned(), sequence.into());
    }

    fn set_cache(&self, instance_id: &str, stats: Option<PluginCacheSnapshot>) {
        let mut map = self.cache_by_instance.lock().unwrap();
        match stats {
            Some(stats) => {
                map.insert(instance_id.to_owned(), stats);
            }
            None => {
                map.remove(instance_id);
            }
        }
    }
}

impl PluginObserver for MockObserver {
    fn health(&self, handle: &PluginHandle) -> PluginHealth {
        let instance_id = &handle.manifest().instance_id;
        if let Some(seq) = self
            .health_sequence_by_instance
            .lock()
            .unwrap()
            .get_mut(instance_id)
            && let Some(next) = seq.pop_front()
        {
            if seq.is_empty() {
                self.health_by_instance
                    .lock()
                    .unwrap()
                    .insert(instance_id.clone(), next.clone());
            }
            return next;
        }
        self.health_by_instance
            .lock()
            .unwrap()
            .get(instance_id)
            .cloned()
            .unwrap_or_default()
    }

    fn cache_stats(&self, handle: &PluginHandle) -> Option<PluginCacheSnapshot> {
        self.cache_by_instance
            .lock()
            .unwrap()
            .get(&handle.manifest().instance_id)
            .cloned()
    }
}

struct TestHost {
    root: tempfile::TempDir,
    clock: Arc<AtomicI64>,
    platform: Arc<Store>,
    files: Arc<ManagedFiles>,
    host: Arc<Host>,
    owner: Arc<Owner>,
    routes: Arc<RouteRuntime>,
    logging: Arc<Logging>,
    ingest: Arc<IngestRuntime>,
    management: Arc<Management>,
    socket: PathBuf,
    transport_stop: CancellationToken,
    server: tokio::task::JoinHandle<io::Result<()>>,
}

impl TestHost {
    async fn open(
        scratch_admission: Option<Arc<ScratchAdmission>>,
        observer: Option<Arc<dyn PluginObserver>>,
        scratch_location: Option<ScratchLocation>,
        db_shared_path: Option<PathBuf>,
    ) -> Self {
        let root = tempfile::Builder::new()
            .prefix("obs-")
            .tempdir_in("/tmp")
            .unwrap();
        let url = format!("sqlite:{}", root.path().join("state.db").display());
        let clock = Arc::new(AtomicI64::new(1_700_000_000_000));
        let clock_fn = {
            let clock = Arc::clone(&clock);
            Arc::new(move || clock.load(Ordering::SeqCst))
        };
        let platform = Arc::new(Store::open(&url).await.unwrap());
        let mut store = ManagementStore::open(&platform)
            .await
            .unwrap()
            .with_clock(clock_fn);
        let owner = Owner::open(&url).await.unwrap();
        store.attach_owner(&owner);
        let logs = root.path().join("logs");
        let cas = root.path().join("cas");
        store.attach_host_operations_with_volumes(
            logs.clone(),
            cas.clone(),
            scratch_location,
            db_shared_path,
        );
        let host = Arc::new(Host::new());
        let routes = weft_route::attach_routes(&owner, None, host.capacity())
            .await
            .unwrap();
        let files = Arc::new(ManagedFiles::new(FileStore::open(&cas).unwrap()));
        let ingest = Arc::new(
            IngestRuntime::open(
                platform.clone(),
                files.clone(),
                root.path().join("staging"),
                IngestConfig {
                    provider_capacity: host.capacity(),
                    lease_ms: 5_000,
                    call_timeout: Duration::from_secs(15),
                    max_staging_bytes: 4 * 1024 * 1024,
                },
            )
            .await
            .unwrap(),
        );
        let logging = Arc::new(Logging::open(&logs, "info").unwrap());
        let management = match observer {
            Some(observer) => Management::new_with_plugin_observer(
                store,
                platform.clone(),
                ingest.clone(),
                host.clone(),
                Some(routes.clone()),
                logging.clone(),
                None,
                scratch_admission,
                observer,
            ),
            None => Management::new_with_admissions(
                store,
                platform.clone(),
                ingest.clone(),
                host.clone(),
                Some(routes.clone()),
                logging.clone(),
                None,
                scratch_admission,
            ),
        };
        management
            .enable_route(RouteEnable {
                node_id: "direct".into(),
                enabled: true,
                ..Default::default()
            })
            .await
            .unwrap();
        let socket = root.path().join("management.sock");
        let listener = tokio::net::UnixListener::bind(&socket).unwrap();
        let transport_stop = CancellationToken::new();
        let server = tokio::spawn(rpc::serve_local(
            management.clone(),
            listener,
            transport_stop.clone(),
        ));
        Self {
            root,
            clock,
            platform,
            files,
            host,
            owner,
            routes,
            logging,
            ingest,
            management,
            socket,
            transport_stop,
            server,
        }
    }

    async fn create_source(&self, provider: &str, remote_id: &str) -> String {
        let source_id = id();
        self.management
            .store
            .mutate(Mutation {
                command_id: id(),
                record: Some(Record {
                    value: Some(record::Value::Source(
                        Source {
                            id: source_id.clone(),
                            workspace_id: "ws-test".into(),
                            provider: provider.into(),
                            execution_node_id: self.owner.identity().to_owned(),
                            remote_id: remote_id.into(),
                            label: "fixture-source".into(),
                            entry_name: format!("entry-{source_id}"),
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
        source_id
    }

    async fn submit_job(&self, source_id: &str, start: bool) -> String {
        let command_id = id();
        self.management
            .submit(Submit {
                command_id: command_id.clone(),
                source_id: source_id.into(),
                artifact: "obs-v1".into(),
                max_file_bytes: 1024 * 1024,
                start: Some(start),
                ..Default::default()
            })
            .await
            .unwrap();
        command_id
    }

    fn direct_start(command_id: &str) -> Start {
        Start {
            command_id: command_id.into(),
            anonymous: true,
            route: Some(RouteChoice {
                selection: Some(route_choice::Selection::Direct(true)),
                ..Default::default()
            })
            .into(),
            ..Default::default()
        }
    }

    async fn cli(&self, args: &[&str]) -> Output {
        let mut child = tokio::process::Command::new(env!("CARGO_BIN_EXE_trove"))
            .arg("--socket")
            .arg(&self.socket)
            .args(args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        child.stdin.take().unwrap().shutdown().await.unwrap();
        tokio::time::timeout(Duration::from_secs(20), child.wait_with_output())
            .await
            .unwrap()
            .unwrap()
    }

    async fn close(self) {
        self.close_returning_host_result().await.unwrap();
    }

    async fn close_returning_host_result(self) -> Result<(), weft_plugin_host::Error> {
        self.transport_stop.cancel();
        self.server.await.unwrap().unwrap();
        let _ = self.management.close().await;
        let host_result = self.host.close().await;
        self.routes.close().await.unwrap();
        self.owner.close().await.unwrap();
        self.files.close().await.unwrap();
        self.logging.close().await.unwrap();
        drop(self.management);
        drop(self.ingest);
        Arc::try_unwrap(self.platform)
            .ok()
            .unwrap()
            .close()
            .await
            .unwrap();
        self.root.close().unwrap();
        host_result
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn scratch_admission_gate_waits_resumes_pauses_cancels_and_replays_cleanly() {
    // Low scratch headroom (30 GiB < 32 GiB) with long recheck so resume is purely event-driven.
    let probe = FakeProbe::new(30 * GIB, 200 * GIB, Some(0));
    let policy = ScratchPolicy {
        min_headroom_bytes: 32 * GIB,
        max_shared_usage_bytes: 16 * GIB,
        safety_margin_bytes: 256 * MIB,
        default_reservation_bytes: 2 * GIB,
        recheck_interval: Duration::from_secs(60),
    };
    let scratch = ScratchAdmission::with_probe(probe.clone(), policy);
    let h = TestHost::open(Some(scratch.clone()), None, None, None).await;
    let crash_marker = h.root.path().join("scratch-crash-once.marker");
    let mut reg = fixture_registration("obs-fixture");
    if let Endpoint::Executable(exe) = &mut reg.endpoint {
        exe.env
            .insert("WEFT_MEDIA_REMUX_WORKER".into(), "/bin/true".into());
        exe.env.insert(
            "OBS_CRASH_ONCE_FILE".into(),
            crash_marker.clone().into_os_string(),
        );
    }
    h.management.register(reg, None).await.unwrap();

    // Job 1 starts while scratch headroom is below 32 GiB: must wait cleanly, NEVER fail with ResourceExhausted.
    let source = h.create_source("obs-fixture", "single-file").await;
    let cmd1 = h.submit_job(&source, false).await;
    let before1 = probe.probe_count();
    let exec1 = h
        .management
        .start(TestHost::direct_start(&cmd1))
        .await
        .unwrap();
    // Deterministic barrier: wait until scratch probe actually ran and deferred admission.
    tokio::time::timeout(Duration::from_secs(5), probe.wait_probes(before1 + 1))
        .await
        .expect("scratch probe must run and refuse low headroom");
    let waiting_job = h.management.job(&cmd1).await.unwrap();
    assert_eq!(waiting_job.state, "pending");
    assert!(waiting_job.failure.is_unset());

    // Free space above 32 GiB and signal: job immediately resumes and publishes.
    probe.set(64 * GIB, Some(0));
    scratch.notify_space_changed();
    let done1 = tokio::time::timeout(Duration::from_secs(15), exec1.wait())
        .await
        .expect("waiting job must resume immediately")
        .unwrap();
    assert_eq!(done1.state, "completed");
    assert_eq!(done1.published_files, 1);
    assert_eq!(done1.published_bytes, CONTENT.len() as u64);
    assert_eq!(scratch.reserved_bytes(), 0);

    // Job 2 starts while shared usage cap (16 GiB) is exceeded on disk: cancelling withdraws cleanly.
    probe.set(100 * GIB, Some(17 * GIB));
    let source2 = h.create_source("obs-fixture", "single-file-2").await;
    let cmd2 = h.submit_job(&source2, false).await;
    let before2 = probe.probe_count();
    let exec2 = h
        .management
        .start(TestHost::direct_start(&cmd2))
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), probe.wait_probes(before2 + 1))
        .await
        .expect("scratch probe must run and refuse saturated 16 GiB cap");
    assert_eq!(h.management.job(&cmd2).await.unwrap().state, "pending");
    let cancelled = tokio::time::timeout(Duration::from_secs(10), h.management.cancel(&cmd2))
        .await
        .expect("cancellation must unblock wait gate immediately")
        .unwrap();
    assert_eq!(cancelled.state, "cancelled");
    assert!(cancelled.failure.is_unset());
    let exec2_done = exec2.wait().await.unwrap();
    assert_eq!(exec2_done.state, "cancelled");
    assert_eq!(scratch.reserved_bytes(), 0);

    // Job 3 starts while scratch is blocked: manual `PauseJob` MUST wake it cleanly as `Paused`
    // (NOT `Cancelled`), and a subsequent restart must succeed with no conflict!
    let cmd3 = h.submit_job(&source2, false).await;
    let before3 = probe.probe_count();
    let exec3 = h
        .management
        .start(TestHost::direct_start(&cmd3))
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), probe.wait_probes(before3 + 1))
        .await
        .expect("scratch probe must run before pause");
    let paused = tokio::time::timeout(Duration::from_secs(10), h.management.pause(&cmd3))
        .await
        .expect("pause must wake scratch-blocked execution immediately")
        .unwrap();
    assert_eq!(paused.state, "paused");
    assert!(paused.paused_by_user);
    let exec3_done = tokio::time::timeout(Duration::from_secs(5), exec3.wait())
        .await
        .expect("WaitJob on paused scratch-blocked execution must resolve")
        .unwrap();
    assert_eq!(exec3_done.state, "paused");
    assert_eq!(scratch.reserved_bytes(), 0);

    // Restore space and restart the paused job: must not conflict and must complete.
    probe.set(100 * GIB, Some(0));
    scratch.notify_space_changed();
    let resumed3 = tokio::time::timeout(
        Duration::from_secs(15),
        h.management
            .start(TestHost::direct_start(&cmd3))
            .await
            .unwrap()
            .wait(),
    )
    .await
    .expect("restarting paused job must complete")
    .unwrap();
    assert_eq!(resumed3.state, "completed");
    assert_eq!(resumed3.published_files, 1);

    // Job 4 waits on scratch while the plugin crashes and gets respawned in between:
    // Job 4 resolves the LIVE respawned PluginHandle AFTER scratch admission and succeeds!
    probe.set(100 * GIB, Some(17 * GIB));
    let cmd4 = h.submit_job(&source, false).await;
    let before4 = probe.probe_count();
    let exec4 = h
        .management
        .start(TestHost::direct_start(&cmd4))
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), probe.wait_probes(before4 + 1))
        .await
        .expect("job 4 must enter scratch wait gate");

    // Crash the plugin while Job 4 is waiting (mark crash-once triggered -> exit 42).
    let old_inst = h.management.plugins().await.plugins[0].instance_id.clone();
    let crash_src = h.create_source("obs-fixture", "crash-once").await;
    let crash_cmd = h.submit_job(&crash_src, false).await;
    // Submit crash job directly to ingest? Easier: temporarily raise space? No, call plugin directly!
    let live_handle = h
        .management
        .ensure_healthy_plugin("obs-fixture")
        .await
        .unwrap();
    let attempt = weft_plugin_host::Attempt::new(id(), 1).unwrap();
    let mut bad_read = live_handle
        .read(
            &attempt,
            weft_plugin_sdk::ReadRequest {
                target: Some(weft_plugin_sdk::Target {
                    id: "crash-once".into(),
                    display_name: "private-crash.bin".into(),
                    version: "v1".into(),
                    size: Some(CONTENT.len() as u64),
                    ..Default::default()
                })
                .into(),
                ..Default::default()
            },
            Duration::from_secs(5),
        )
        .unwrap();
    let _ = bad_read.message().await;
    let _ = live_handle.wait_exit().await;
    assert!(crash_marker.exists());
    let _ = crash_cmd;

    // Now free scratch space: Job 4 wakes, resolves the live plugin (triggering respawn!), and completes!
    probe.set(100 * GIB, Some(0));
    scratch.notify_space_changed();
    let done4 = tokio::time::timeout(Duration::from_secs(15), exec4.wait())
        .await
        .expect("waiting job must resolve freshly respawned plugin after scratch wait")
        .unwrap();
    assert_eq!(done4.state, "completed");
    assert_eq!(done4.published_files, 1);
    let new_inst = h.management.plugins().await.plugins[0].instance_id.clone();
    assert_ne!(new_inst, old_inst);

    // Terminal receipt replay MUST succeed even after the plugin is removed!
    h.management.remove_plugin("obs-fixture").await.unwrap();
    let replayed = h
        .management
        .start(TestHost::direct_start(&cmd4))
        .await
        .expect("terminal receipt replay must not require a registered or healthy plugin")
        .wait()
        .await
        .unwrap();
    assert_eq!(replayed.state, "completed");
    assert_eq!(replayed.published_files, 1);

    h.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn quarantined_backfill_settles_unclaimed_job() {
    use trove_core::library::catalog::{
        ExternalId, SubscriptionConfig, SubscriptionDraft, SubscriptionKind, SubscriptionRoute,
    };
    use weft_ingest::{JobKey, JobRecord, JobState};

    let observer = Arc::new(MockObserver::default());
    let h = TestHost::open(None, Some(observer.clone()), None, None).await;
    let client = rpc::connect(&h.socket).await.unwrap();
    let registered = h
        .management
        .register(fixture_registration("obs-backfill"), None)
        .await
        .unwrap();
    let mut draft = SubscriptionDraft {
        kind: SubscriptionKind::Collection,
        title: "Backfill fixture".into(),
        external_id: ExternalId {
            namespace: "fixture".into(),
            value: "multi-dir".into(),
        },
        source_provider: "obs-backfill".into(),
        config: SubscriptionConfig {
            enabled: false,
            interval_secs: 3600,
            manual_only: false,
            execution_node_id: h.platform.identity().await.unwrap(),
            parent_item_id: None,
            account_ref: None,
            route_policy: SubscriptionRoute::Direct,
            filters: Default::default(),
            initial_window: None,
        },
    };
    let entry = client
        .ensure_subscription(api::EnsureSubscriptionRequest {
            command_id: id(),
            workspace_id: "ws-test".into(),
            draft_json: serde_json::to_vec(&draft).unwrap(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    let key = entry.key.into_option().unwrap();
    client
        .seed_subscription_runtime(api::SeedSubscriptionRuntimeRequest {
            key: Some(key.clone()).into(),
            checkpoint: b"previous".to_vec(),
            ..Default::default()
        })
        .await
        .unwrap();
    let window_id = id();
    client
        .put_subscription_backfill(api::PutSubscriptionBackfillRequest {
            key: Some(key.clone()).into(),
            window_id: window_id.clone(),
            after: b"lo".to_vec(),
            through: b"hi".to_vec(),
            ..Default::default()
        })
        .await
        .unwrap();
    draft.config.enabled = true;
    client
        .update_subscription(api::UpdateSubscriptionRequest {
            command_id: id(),
            key: Some(key.clone()).into(),
            expected_revision: entry.revision,
            config_json: serde_json::to_vec(&draft.config).unwrap(),
            ..Default::default()
        })
        .await
        .unwrap();

    observer.set_health(
        &registered.instance_id,
        PluginHealth {
            stopped: true,
            failure: Some(weft_plugin_host::Error::Rpc(Arc::new(
                connectrpc::ConnectError::data_loss("synthetic protocol breach"),
            ))),
        },
    );
    h.management.start_scheduler("ws-test");
    let history = tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let history = client
                .list_subscription_runs(api::SubscriptionHistoryRequest {
                    key: Some(key.clone()).into(),
                    ..Default::default()
                })
                .await
                .unwrap()
                .into_owned();
            if history.runs.iter().any(|run| run.finished_at_ms.is_some()) {
                break history;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("backfill settlement");
    let [run] = history.runs.as_slice() else {
        panic!("expected one backfill")
    };
    assert_eq!(run.window_id.as_deref(), Some(window_id.as_str()));
    assert_eq!(run.state, "failed");
    assert_eq!(run.error, Some(api::TaskErrorCode::DataLoss.into()));
    assert_eq!(
        run.diagnostic_label.as_deref(),
        Some("plugin.rpc/data_loss")
    );
    assert_eq!(run.previous_checkpoint, b"previous");
    assert_eq!(run.committed_checkpoint, run.previous_checkpoint);
    let entry = client.get_subscription(key).await.unwrap().into_owned();
    assert!(entry.runtime.active_command_id.is_none());
    assert_eq!(entry.runtime.checkpoint, run.previous_checkpoint);
    assert_eq!(entry.runtime.backfills[0].window_id, window_id);
    assert!(!entry.runtime.backfills[0].completed);

    let job_key = JobKey {
        namespace: "trove".into(),
        command_id: run.command_id.clone(),
    };
    let JobRecord::Full(job) = h.ingest.jobs().query(&job_key).await.unwrap() else {
        panic!("missing backfill evidence")
    };
    assert_eq!(job.state, JobState::Cancelled);
    assert_eq!((job.attempt, job.targets), (0, 0));
    assert!(job.worker_id.is_none() && job.lease_until_ms.is_none());
    let plugins = client
        .list_plugins(Empty::default())
        .await
        .unwrap()
        .into_owned();
    assert!(plugins.plugins[0].quarantined);
    assert_eq!(plugins.plugins[0].restart_count, 0);
    h.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn r7_plugin_health_bounded_auto_respawn_and_protocol_quarantine() {
    let observer = Arc::new(MockObserver::default());
    let h = TestHost::open(None, Some(observer.clone()), None, None).await;
    let client = rpc::connect(&h.socket).await.unwrap();

    let registered = h
        .management
        .register(fixture_registration("obs-fixture"), None)
        .await
        .unwrap();
    assert!(registered.healthy);
    assert!(!registered.quarantined);
    assert_eq!(registered.restart_count, 0);
    assert!(registered.last_failure_label.is_none());
    assert!(registered.cache_stats.is_unset());

    // Unobserved cache_stats stays None; observed stats surface cleanly via ListPlugins.
    let inst1 = registered.instance_id.clone();
    observer.set_cache(
        &inst1,
        Some(PluginCacheSnapshot {
            cache_hits: 7,
            cache_misses: 2,
            cache_evictions: 1,
            cold_rebuilds: 0,
            cache_entries: 3,
            cache_bytes: 4096,
        }),
    );
    let listed = client
        .list_plugins(Empty::default())
        .await
        .unwrap()
        .into_owned();
    assert_eq!(listed.plugins.len(), 1);
    let stats = listed.plugins[0].cache_stats.as_option().unwrap();
    assert_eq!(
        (
            stats.cache_hits,
            stats.cache_misses,
            stats.cache_evictions,
            stats.cold_rebuilds,
            stats.cache_entries,
            stats.cache_bytes,
        ),
        (7, 2, 1, 0, 3, 4096)
    );

    // Simulate process crash on inst1; ListPlugins immediately surfaces quarantined state.
    observer.set_health(
        &inst1,
        PluginHealth {
            stopped: true,
            failure: Some(weft_plugin_host::Error::Crashed(ExitStatus::from_raw(9))),
        },
    );
    let unhealthy = client
        .list_plugins(Empty::default())
        .await
        .unwrap()
        .into_owned();
    assert!(!unhealthy.plugins[0].healthy);
    assert!(unhealthy.plugins[0].quarantined);
    assert_eq!(
        unhealthy.plugins[0].last_failure_label.as_deref(),
        Some("plugin.crashed")
    );

    // Concurrent lookups serialize under the plugins lock: only ONE respawn occurs (no stampede).
    let (h_a, h_b) = tokio::join!(
        h.management.ensure_healthy_plugin("obs-fixture"),
        h.management.ensure_healthy_plugin("obs-fixture"),
    );
    let inst2 = h_a.unwrap().manifest().instance_id.clone();
    assert_eq!(inst2, h_b.unwrap().manifest().instance_id);
    assert_ne!(inst2, inst1);

    let after_1 = client
        .list_plugins(Empty::default())
        .await
        .unwrap()
        .into_owned();
    assert!(after_1.plugins[0].healthy);
    assert!(!after_1.plugins[0].quarantined);
    assert_eq!(after_1.plugins[0].restart_count, 1);
    assert_eq!(after_1.plugins[0].instance_id, inst2);
    assert!(after_1.plugins[0].cache_stats.is_unset());

    // Restart #2: Cleanup(Timeout)
    observer.set_health(
        &inst2,
        PluginHealth {
            stopped: true,
            failure: Some(weft_plugin_host::Error::Cleanup(Arc::new(
                weft_plugin_host::Error::Timeout,
            ))),
        },
    );
    let inst3 = h
        .management
        .ensure_healthy_plugin("obs-fixture")
        .await
        .unwrap()
        .manifest()
        .instance_id
        .clone();
    assert_ne!(inst3, inst2);

    // Restart #3: CallCleanup with non-protocol cause
    observer.set_health(
        &inst3,
        PluginHealth {
            stopped: true,
            failure: Some(weft_plugin_host::Error::CallCleanup {
                cause: Arc::new(weft_plugin_host::Error::Timeout),
                cleanup: Arc::new(weft_plugin_host::Error::Timeout),
            }),
        },
    );
    let inst4 = h
        .management
        .ensure_healthy_plugin("obs-fixture")
        .await
        .unwrap()
        .manifest()
        .instance_id
        .clone();
    assert_ne!(inst4, inst3);

    // 4th crash within the same 5-minute window exhausts the rolling budget (max 3 in 5 min).
    observer.set_health(
        &inst4,
        PluginHealth {
            stopped: true,
            failure: Some(weft_plugin_host::Error::Crashed(ExitStatus::from_raw(9))),
        },
    );
    assert!(
        h.management
            .ensure_healthy_plugin("obs-fixture")
            .await
            .is_err()
    );
    let exhausted = client
        .list_plugins(Empty::default())
        .await
        .unwrap()
        .into_owned();
    assert!(!exhausted.plugins[0].healthy);
    assert!(exhausted.plugins[0].quarantined);
    assert_eq!(exhausted.plugins[0].restart_count, 3);
    assert_eq!(exhausted.plugins[0].instance_id, inst4);

    // Advance clock past 5 minutes: rolling budget refreshes and respawn succeeds again.
    h.clock.fetch_add(5 * 60 * 1000 + 1, Ordering::SeqCst);
    let inst5 = h
        .management
        .ensure_healthy_plugin("obs-fixture")
        .await
        .unwrap()
        .manifest()
        .instance_id
        .clone();
    assert_ne!(inst5, inst4);

    // Error::Protocol MUST NEVER auto-respawn even with budget remaining.
    observer.set_health(
        &inst5,
        PluginHealth {
            stopped: true,
            failure: Some(weft_plugin_host::Error::Protocol(Arc::new(
                connectrpc::ConnectError::internal("synthetic protocol breach"),
            ))),
        },
    );
    assert!(
        h.management
            .ensure_healthy_plugin("obs-fixture")
            .await
            .is_err()
    );
    let proto_quarantined = client
        .list_plugins(Empty::default())
        .await
        .unwrap()
        .into_owned();
    assert!(!proto_quarantined.plugins[0].healthy);
    assert!(proto_quarantined.plugins[0].quarantined);
    assert_eq!(proto_quarantined.plugins[0].restart_count, 4);
    assert_eq!(proto_quarantined.plugins[0].instance_id, inst5);
    assert_eq!(
        proto_quarantined.plugins[0].last_failure_label.as_deref(),
        Some("plugin.protocol/internal")
    );

    // Verify plugin_respawned structured log emitted and NEVER leaks env secrets.
    h.logging.close().await.unwrap();
    let logs = client
        .query_logs(QueryLogsRequest {
            filter: Some(HostLogFilter {
                provider_id: Some("obs-fixture".into()),
                level: Some(LogLevel::Warn.into()),
                ..Default::default()
            })
            .into(),
            limit: 128,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert!(
        logs.entries
            .iter()
            .any(|e| e.diagnostic_label.as_deref() == Some("plugin.respawned"))
    );
    let raw_log = fs::read_to_string(h.root.path().join("logs").join("host.jsonl")).unwrap();
    assert!(!raw_log.contains(SECRET_ENV_VALUE));

    h.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn list_job_targets_binding_validation_pagination_and_filters() {
    use tokio::io::AsyncReadExt;
    let h = TestHost::open(None, None, None, None).await;
    let client = rpc::connect(&h.socket).await.unwrap();
    let gate_path = h.root.path().join("target-gate.sock");
    let gate_listener = tokio::net::UnixListener::bind(&gate_path).unwrap();
    let mut reg = fixture_registration("obs-fixture");
    if let Endpoint::Executable(exe) = &mut reg.endpoint {
        exe.env
            .insert("OBS_GATE_SOCKET".into(), gate_path.clone().into_os_string());
    }
    h.management.register(reg, None).await.unwrap();

    // Run a directory job with 2 succeeding files, 1 failing file, and 1 gated in-flight file.
    let source = h.create_source("obs-fixture", "multi-dir").await;
    let cmd = h.submit_job(&source, false).await;
    let exec = h
        .management
        .start(TestHost::direct_start(&cmd))
        .await
        .unwrap();

    // Wait deterministically until the gated target enters Read (in-flight active target).
    let mut gate_stream = tokio::select! {
        accepted = tokio::time::timeout(Duration::from_secs(15), gate_listener.accept()) => {
            accepted.expect("gated target must reach Read").unwrap().0
        }
        early = exec.wait() => {
            panic!("job finished before reaching gated target: {:?}", early);
        }
    };
    let mut marker = [0u8; 1];
    gate_stream.read_exact(&mut marker).await.unwrap();
    assert_eq!(marker, *b"g");

    // While running: filter = ACTIVE surfaces the in-flight target, and status-digest --active sees it!
    let live_active = client
        .list_job_targets(ListJobTargetsRequest {
            command_id: cmd.clone(),
            filter: JobTargetFilter::Active.into(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert!(
        live_active
            .targets
            .iter()
            .any(|t| t.name == "private-gated-d.bin" && !t.sealed && t.failure.is_unset())
    );

    let live_digest_out = h.cli(&["status-digest", "--active"]).await;
    assert!(
        live_digest_out.status.success(),
        "{}",
        String::from_utf8_lossy(&live_digest_out.stderr)
    );
    let live_digest: serde_json::Value = serde_json::from_slice(&live_digest_out.stdout).unwrap();
    assert_eq!(live_digest["running_jobs"].as_array().unwrap().len(), 1);
    assert_eq!(live_digest["running_jobs"][0]["command_id"], cmd);
    assert_eq!(
        live_digest["workload"]["effective_publish_bytes_per_second"],
        "unobserved"
    );
    // Live download slots stay strictly separate from DB target filenames in status-digest --active.
    assert!(
        !String::from_utf8_lossy(&live_digest_out.stdout).contains("private-gated-d.bin"),
        "status-digest --active must never leak target filenames"
    );
    assert!(
        !live_digest["running_jobs"][0]["active_targets"]
            .as_array()
            .unwrap()
            .is_empty()
    );

    // Release the gated target and wait for the job to finish.
    gate_stream.write_all(b"r").await.unwrap();
    let _ = exec.wait().await;

    // 1. Binding check rejects unknown or non-UUID job IDs.
    let bad_uuid = client
        .list_job_targets(ListJobTargetsRequest {
            command_id: "not-a-uuid".into(),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(bad_uuid.code, connectrpc::ErrorCode::InvalidArgument);

    let missing_job = client
        .list_job_targets(ListJobTargetsRequest {
            command_id: id(),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(missing_job.code, connectrpc::ErrorCode::NotFound);

    // 2. Cursor validation requires exact 64 lowercase hex digits.
    for bad_cursor in ["abc", &"A".repeat(64), &"a".repeat(63), &"a".repeat(65)] {
        let err = client
            .list_job_targets(ListJobTargetsRequest {
                command_id: cmd.clone(),
                after_target_key: bad_cursor.into(),
                limit: 10,
                ..Default::default()
            })
            .await
            .unwrap_err();
        assert_eq!(err.code, connectrpc::ErrorCode::InvalidArgument);
    }

    // 3. Hard limit cap <= 128 rejects 129.
    let too_large = client
        .list_job_targets(ListJobTargetsRequest {
            command_id: cmd.clone(),
            limit: 129,
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(too_large.code, connectrpc::ErrorCode::InvalidArgument);

    // 4. Cursor pagination across pages (limit = 2) covers all 5 targets (1 dir + 4 files).
    let mut collected = Vec::new();
    let mut cursor = String::new();
    loop {
        let page = client
            .list_job_targets(ListJobTargetsRequest {
                command_id: cmd.clone(),
                after_target_key: cursor,
                limit: 2,
                filter: JobTargetFilter::All.into(),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_owned();
        assert!(page.targets.len() <= 2);
        collected.extend(page.targets);
        if page.next_target_key.is_empty() {
            break;
        }
        cursor = page.next_target_key;
    }
    assert_eq!(collected.len(), 5);
    assert!(
        collected
            .iter()
            .any(|t| t.directory && t.name.contains("entry-"))
    );
    assert!(
        collected
            .iter()
            .any(|t| t.name == "private-ok-a.bin" && t.sealed && t.projected)
    );
    assert!(
        collected
            .iter()
            .any(|t| t.name == "private-ok-b.bin" && t.sealed && t.projected)
    );
    assert!(
        collected
            .iter()
            .any(|t| t.name == "private-gated-d.bin" && t.sealed && t.projected)
    );
    assert!(
        collected
            .iter()
            .any(|t| t.name == "private-fail-c.bin" && t.failure.is_set())
    );

    // 5. Filter = FAILED returns only the failed target; filter = ACTIVE returns 0 for finished job.
    let failed = client
        .list_job_targets(ListJobTargetsRequest {
            command_id: cmd.clone(),
            limit: 0, // tests default 50
            filter: JobTargetFilter::Failed.into(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert_eq!(failed.targets.len(), 1);
    assert_eq!(failed.targets[0].name, "private-fail-c.bin");
    assert!(failed.targets[0].failure.is_set());

    let active = client
        .list_job_targets(ListJobTargetsRequest {
            command_id: cmd.clone(),
            filter: JobTargetFilter::Active.into(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert!(active.targets.is_empty());

    // 6. Privacy invariant: target names NEVER appear in host logs or QueryLogs.
    h.logging.close().await.unwrap();
    let raw_log = fs::read_to_string(h.root.path().join("logs").join("host.jsonl")).unwrap();
    for private_name in [
        "private-ok-a.bin",
        "private-ok-b.bin",
        "private-fail-c.bin",
        "private-gated-d.bin",
    ] {
        assert!(!raw_log.contains(private_name));
    }

    drop(gate_listener);
    h.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn r7_per_plugin_locking_owned_respawn_late_protocol_drain_and_failed_replacement_quarantine()
{
    use tokio::io::AsyncReadExt;

    let observer = Arc::new(MockObserver::default());
    let h = TestHost::open(None, Some(observer.clone()), None, None).await;
    let client = rpc::connect(&h.socket).await.unwrap();

    // 1. Per-plugin lock (#11) + owned respawn survives caller cancellation (#10).
    let gate_path = h.root.path().join("respawn-startup-gate.sock");
    let gate_listener = tokio::net::UnixListener::bind(&gate_path).unwrap();
    let gate_marker = h.root.path().join("respawn-startup.marker");
    let mut reg_a = fixture_registration("obs-a");
    if let Endpoint::Executable(exe) = &mut reg_a.endpoint {
        exe.env.insert(
            "OBS_STARTUP_GATE_SOCKET".into(),
            gate_path.clone().into_os_string(),
        );
        exe.env.insert(
            "OBS_STARTUP_GATE_MARKER".into(),
            gate_marker.clone().into_os_string(),
        );
    }
    let reg_a_info = h.management.register(reg_a, None).await.unwrap();
    let inst_a1 = reg_a_info.instance_id.clone();
    let reg_b_info = h
        .management
        .register(fixture_registration("obs-b"), None)
        .await
        .unwrap();
    let inst_b1 = reg_b_info.instance_id.clone();

    // Enable startup gate ONLY for the replacement launch, then mark obs-a crashed.
    fs::write(&gate_marker, b"gate").unwrap();
    observer.set_health(
        &inst_a1,
        PluginHealth {
            stopped: true,
            failure: Some(weft_plugin_host::Error::Crashed(ExitStatus::from_raw(9))),
        },
    );

    // Caller 1 initiates respawn of obs-a and parks inside Host::register on the startup gate.
    let caller1 = {
        let mgmt = h.management.clone();
        tokio::spawn(async move { mgmt.ensure_healthy_plugin("obs-a").await })
    };
    let mut gate_stream = tokio::time::timeout(Duration::from_secs(10), gate_listener.accept())
        .await
        .expect("replacement child must reach startup gate")
        .unwrap()
        .0;
    let mut sig = [0u8; 1];
    gate_stream.read_exact(&mut sig).await.unwrap();
    assert_eq!(sig, *b"s");

    // While obs-a is mid-respawn, ListPlugins and healthy plugin obs-b MUST NOT block!
    let listed = tokio::time::timeout(
        Duration::from_secs(2),
        client.list_plugins(Empty::default()),
    )
    .await
    .expect("ListPlugins must never block on another plugin's respawn")
    .unwrap()
    .into_owned();
    assert_eq!(listed.plugins.len(), 2);

    let handle_b = tokio::time::timeout(
        Duration::from_secs(2),
        h.management.ensure_healthy_plugin("obs-b"),
    )
    .await
    .expect("healthy plugin B must never block on plugin A's respawn")
    .unwrap();
    assert_eq!(handle_b.manifest().instance_id, inst_b1);

    // Cancel/abort caller 1 mid-respawn: owned respawn MUST continue cleanly!
    caller1.abort();
    let _ = caller1.await;

    // Caller 2 joins the same owned respawn; releasing the gate completes it cleanly.
    let caller2 = {
        let mgmt = h.management.clone();
        tokio::spawn(async move { mgmt.ensure_healthy_plugin("obs-a").await })
    };
    gate_stream.write_all(b"g").await.unwrap();
    let handle_a2 = tokio::time::timeout(Duration::from_secs(10), caller2)
        .await
        .expect("caller 2 must receive the owned respawned handle")
        .unwrap()
        .unwrap();
    assert_ne!(handle_a2.manifest().instance_id, inst_a1);
    let after_a = client
        .list_plugins(Empty::default())
        .await
        .unwrap()
        .into_owned();
    let a_wire = after_a
        .plugins
        .iter()
        .find(|p| p.plugin_id == "obs-a")
        .unwrap();
    assert!(a_wire.healthy);
    assert!(!a_wire.quarantined);
    assert_eq!(a_wire.restart_count, 1);

    // 2. Late protocol error observed after Host::remove drain (#7) MUST prevent replacement spawn.
    let late_proto_info = h
        .management
        .register(fixture_registration("obs-late-proto"), None)
        .await
        .unwrap();
    let inst_c1 = late_proto_info.instance_id.clone();
    observer.set_health_sequence(
        &inst_c1,
        vec![
            PluginHealth {
                stopped: true,
                failure: Some(weft_plugin_host::Error::Crashed(ExitStatus::from_raw(9))),
            },
            PluginHealth {
                stopped: true,
                failure: Some(weft_plugin_host::Error::Crashed(ExitStatus::from_raw(9))),
            },
            PluginHealth {
                stopped: true,
                failure: Some(weft_plugin_host::Error::Protocol(Arc::new(
                    connectrpc::ConnectError::internal("late protocol violation during drain"),
                ))),
            },
        ],
    );
    let late_err = h
        .management
        .ensure_healthy_plugin("obs-late-proto")
        .await
        .err()
        .expect("late protocol violation must fail respawn");
    assert!(matches!(
        late_err,
        trove_management::Error::Plugin(weft_plugin_host::Error::Protocol(_))
    ));
    let after_c = client
        .list_plugins(Empty::default())
        .await
        .unwrap()
        .into_owned();
    let c_wire = after_c
        .plugins
        .iter()
        .find(|p| p.plugin_id == "obs-late-proto")
        .unwrap();
    assert!(!c_wire.healthy);
    assert!(c_wire.quarantined);
    assert_eq!(c_wire.restart_count, 0);
    assert_eq!(
        c_wire.last_failure_label.as_deref(),
        Some("plugin.protocol/internal")
    );

    // 3. Failed replacement handshake (#8) MUST stay quarantined with replacement failure label
    // and NEVER retry on the old crash.
    let bad_marker = h.root.path().join("bad-replace.marker");
    let mut reg_d = fixture_registration("obs-bad-replace");
    if let Endpoint::Executable(exe) = &mut reg_d.endpoint {
        exe.env
            .insert("OBS_RESPAWN_BAD_ARTIFACT".into(), "1".into());
        exe.env.insert(
            "OBS_RESPAWN_BAD_MARKER".into(),
            bad_marker.clone().into_os_string(),
        );
    }
    let bad_info = h.management.register(reg_d, None).await.unwrap();
    let inst_d1 = bad_info.instance_id.clone();
    fs::write(&bad_marker, b"bad").unwrap();
    observer.set_health(
        &inst_d1,
        PluginHealth {
            stopped: true,
            failure: Some(weft_plugin_host::Error::Crashed(ExitStatus::from_raw(9))),
        },
    );
    let replace_err = h
        .management
        .ensure_healthy_plugin("obs-bad-replace")
        .await
        .err()
        .expect("mismatched replacement artifact must fail");
    assert!(matches!(
        replace_err,
        trove_management::Error::Plugin(weft_plugin_host::Error::Identity)
    ));
    let after_d1 = client
        .list_plugins(Empty::default())
        .await
        .unwrap()
        .into_owned();
    let d_wire = after_d1
        .plugins
        .iter()
        .find(|p| p.plugin_id == "obs-bad-replace")
        .unwrap();
    assert!(!d_wire.healthy);
    assert!(d_wire.quarantined);
    assert_eq!(d_wire.restart_count, 0);
    assert_eq!(
        d_wire.last_failure_label.as_deref(),
        Some("plugin.identity")
    );

    // Even after removing the bad marker (so a retry would succeed), subsequent lookup
    // MUST honor the authoritative replacement failure and refuse to retry!
    fs::remove_file(&bad_marker).unwrap();
    let second_err = h
        .management
        .ensure_healthy_plugin("obs-bad-replace")
        .await
        .err()
        .expect("quarantined replacement failure must not retry");
    assert!(matches!(
        second_err,
        trove_management::Error::Plugin(weft_plugin_host::Error::Identity)
    ));
    let after_d2 = client
        .list_plugins(Empty::default())
        .await
        .unwrap()
        .into_owned();
    let d_wire2 = after_d2
        .plugins
        .iter()
        .find(|p| p.plugin_id == "obs-bad-replace")
        .unwrap();
    assert!(d_wire2.quarantined);
    assert_eq!(d_wire2.restart_count, 0);

    drop(gate_listener);
    h.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn list_jobs_accepts_colon_provider_identities_like_archive_v2() {
    let h = TestHost::open(None, None, None, None).await;
    let client = rpc::connect(&h.socket).await.unwrap();

    h.management
        .register(fixture_registration("archive:v2"), None)
        .await
        .unwrap();
    let source = h.create_source("archive:v2", "single-file").await;
    let cmd = h.submit_job(&source, false).await;

    let page = client
        .list_jobs(JobPage {
            limit: 32,
            provider_id: Some("archive:v2".into()),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert_eq!(page.jobs.len(), 1);
    assert_eq!(page.jobs[0].command_id, cmd);
    assert_eq!(page.jobs[0].provider_id, "archive:v2");

    h.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn list_jobs_filters_transfer_wire_storage_digest_logs_tail_and_active_cli() {
    let scratch_tmp = tempfile::Builder::new()
        .prefix("obs-scratch-")
        .tempdir_in("/tmp")
        .unwrap();
    fs::write(scratch_tmp.path().join("remux-cache.bin"), vec![0u8; 8192]).unwrap();

    // Case A: DB shared volume path is unset -> database_volume_* MUST be None (never 0).
    let h = TestHost::open(
        None,
        None,
        Some(ScratchLocation::explicit(scratch_tmp.path().to_path_buf())),
        None,
    )
    .await;
    let client = rpc::connect(&h.socket).await.unwrap();
    h.management
        .register(fixture_registration("provider.alpha"), None)
        .await
        .unwrap();
    h.management
        .register(fixture_registration("provider.beta"), None)
        .await
        .unwrap();

    // Job 1 (provider.alpha): completed file transfer.
    let src_a = h.create_source("provider.alpha", "single-file").await;
    let cmd_done = h.submit_job(&src_a, false).await;
    let done = h
        .management
        .start(TestHost::direct_start(&cmd_done))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(done.state, "completed");
    assert_eq!(done.provider_id, "provider.alpha");
    assert_eq!(done.published_bytes, CONTENT.len() as u64);
    assert_eq!(done.bytes_done_total, CONTENT.len() as u64);
    assert_eq!(done.known_bytes, CONTENT.len() as u64);
    assert_eq!(done.files_known, 1);
    assert_eq!(done.files_without_size, 0);
    assert_eq!(done.directories_pending, 0);
    assert_eq!(done.bytes_retried, 0);

    // Job 2 (provider.beta): stays pending/queued.
    let src_b = h.create_source("provider.beta", "single-file").await;
    let cmd_pending = h.submit_job(&src_b, false).await;

    // O1-3 ListJobs server-side filters (--state and --provider).
    let only_completed = client
        .list_jobs(JobPage {
            limit: 64,
            state: Some("completed".into()),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert_eq!(only_completed.jobs.len(), 1);
    assert_eq!(only_completed.jobs[0].command_id, cmd_done);
    assert_eq!(only_completed.jobs[0].provider_id, "provider.alpha");
    assert_eq!(
        only_completed.jobs[0].bytes_done_total,
        CONTENT.len() as u64
    );

    let only_queued = client
        .list_jobs(JobPage {
            limit: 64,
            state: Some("queued".into()),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert_eq!(only_queued.jobs.len(), 1);
    assert_eq!(only_queued.jobs[0].command_id, cmd_pending);
    assert_eq!(only_queued.jobs[0].provider_id, "provider.beta");

    let only_beta = client
        .list_jobs(JobPage {
            limit: 64,
            provider_id: Some("provider.beta".into()),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert_eq!(only_beta.jobs.len(), 1);
    assert_eq!(only_beta.jobs[0].command_id, cmd_pending);

    let bad_state = client
        .list_jobs(JobPage {
            limit: 64,
            state: Some("bogus".into()),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(bad_state.code, connectrpc::ErrorCode::InvalidArgument);

    // O1-2 HostStorageDigest: scratch volume observed (exact 8192 used bytes), DB volume None.
    let digest = client
        .get_status_digest(StatusDigestRequest::default())
        .await
        .unwrap()
        .into_owned();
    assert!(digest.storage.scratch_volume_available_bytes.unwrap() > 0);
    assert!(digest.storage.scratch_volume_total_bytes.unwrap() > 0);
    assert_eq!(digest.storage.scratch_volume_used_bytes, Some(8192));
    assert_eq!(digest.storage.database_volume_available_bytes, None);
    assert_eq!(digest.storage.database_volume_total_bytes, None);

    // O3 CLI `trove status-digest --active` end-to-end contract over UDS.
    let active_out = h.cli(&["status-digest", "--active"]).await;
    assert!(
        active_out.status.success(),
        "{}",
        String::from_utf8_lossy(&active_out.stderr)
    );
    let active_json: serde_json::Value = serde_json::from_slice(&active_out.stdout).unwrap();
    assert_eq!(active_json["workload"]["queued_jobs"], 1);
    assert_eq!(active_json["workload"]["registered_providers"], 2);
    assert_eq!(active_json["volumes"]["cas"]["state"], "observed");
    assert_eq!(active_json["volumes"]["scratch"]["state"], "observed");
    assert_eq!(active_json["volumes"]["scratch"]["used_bytes"], 8192);
    assert_eq!(active_json["volumes"]["scratch"]["named_bytes"], 8192);
    #[cfg(target_os = "linux")]
    assert_eq!(active_json["volumes"]["scratch"]["anonymous_bytes"], 0);
    assert!(active_json["volumes"]["cas"].get("ready_bytes").is_none());
    assert!(
        active_json["volumes"]["database"]
            .get("database_bytes")
            .is_none()
    );
    assert_eq!(active_json["volumes"]["database"]["state"], "unobserved");
    assert!(
        active_json["volumes"]["database"]
            .get("available_bytes")
            .is_none()
    );
    assert_eq!(active_json["queued_jobs"].as_array().unwrap().len(), 1);
    assert_eq!(active_json["queued_jobs"][0]["command_id"], cmd_pending);
    assert_eq!(active_json["plugins"].as_array().unwrap().len(), 2);
    assert_eq!(active_json["plugins"][0]["cache_stats"], "unobserved");
    assert_eq!(active_json["plugins"][0]["healthy"], true);
    assert_eq!(active_json["plugins"][0]["quarantined"], false);

    // CLI `trove job list --state completed --provider provider.alpha` and `trove job targets`.
    let job_list_out = h
        .cli(&[
            "job",
            "list",
            "--state",
            "completed",
            "--provider",
            "provider.alpha",
        ])
        .await;
    assert!(job_list_out.status.success());
    let job_list_json: serde_json::Value = serde_json::from_slice(&job_list_out.stdout).unwrap();
    assert_eq!(job_list_json["jobs"].as_array().unwrap().len(), 1);
    assert_eq!(job_list_json["jobs"][0]["commandId"], cmd_done);

    let targets_out = h
        .cli(&[
            "job", "targets", &cmd_done, "--filter", "all", "--limit", "10",
        ])
        .await;
    assert!(targets_out.status.success());
    let targets_json: serde_json::Value = serde_json::from_slice(&targets_out.stdout).unwrap();
    assert_eq!(targets_json["targets"].as_array().unwrap().len(), 1);

    // O1-4 logs query --tail + target_key/stage_state/duration_ms projection & privacy stripping.
    let valid_key = "a".repeat(64);
    let log_job = id();
    tracing::dispatcher::with_default(&h.logging.dispatch(), || {
        for (seq, state, key) in [
            (1u64, "active", valid_key.as_str()),
            (2u64, "reused", "https://private.invalid/must-strip.mp4"),
            (3u64, "secret_state", valid_key.as_str()),
            (4u64, "completed", valid_key.as_str()),
            (5u64, "failed", valid_key.as_str()),
        ] {
            tracing::info!(
                target: "trove::management",
                job_id = %log_job,
                provider_id = "provider.alpha",
                phase = TaskPhase::Transfer as i32,
                target_key = key,
                stage_state = state,
                received_bytes = seq,
                duration_ms = seq * 100
            );
        }
    });
    h.logging.close().await.unwrap();

    // Rotate the file to host.1.jsonl and add one newer record to host.jsonl so tail spans segments.
    let logs_dir = h.root.path().join("logs");
    fs::rename(logs_dir.join("host.jsonl"), logs_dir.join("host.1.jsonl")).unwrap();
    fs::write(
        logs_dir.join("host.jsonl"),
        format!(
            "{}\n",
            serde_json::json!({
                "timestamp_ms": 1_700_000_000_999i64,
                "level": "INFO",
                "target": "trove::management",
                "fields": {
                    "job_id": log_job,
                    "provider_id": "provider.alpha",
                    "phase": TaskPhase::Done as i32,
                    "target_key": valid_key,
                    "stage_state": "completed",
                    "received_bytes": 6u64,
                    "duration_ms": 600u64
                }
            })
        ),
    )
    .unwrap();

    // Reject tail + after combination.
    let tail_with_after = client
        .query_logs(QueryLogsRequest {
            after: format!("{}.0", "0".repeat(32)),
            limit: 3,
            tail: true,
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(tail_with_after.code, connectrpc::ErrorCode::InvalidArgument);

    // Fetch last 3 matching entries via CLI `--tail --limit 3` across rotated segments.
    let tail_out = h
        .cli(&[
            "logs", "query", "--job-id", &log_job, "--tail", "--limit", "3",
        ])
        .await;
    assert!(
        tail_out.status.success(),
        "{}",
        String::from_utf8_lossy(&tail_out.stderr)
    );
    let tail_json: serde_json::Value = serde_json::from_slice(&tail_out.stdout).unwrap();
    let entries = tail_json["entries"].as_array().unwrap();
    assert_eq!(entries.len(), 3);
    assert_eq!(entries[0]["receivedBytes"], "4");
    assert_eq!(entries[0]["stageState"], "completed");
    assert_eq!(entries[0]["durationMs"], "400");
    assert_eq!(entries[0]["targetKey"], valid_key);
    assert_eq!(entries[1]["receivedBytes"], "5");
    assert_eq!(entries[1]["stageState"], "failed");
    assert_eq!(entries[2]["receivedBytes"], "6");
    assert_eq!(entries[2]["durationMs"], "600");

    // Verify invalid target_key (URL/filename) and invalid stage_state were stripped to None.
    let all_job_logs = client
        .query_logs(QueryLogsRequest {
            filter: Some(HostLogFilter {
                job_id: Some(log_job),
                ..Default::default()
            })
            .into(),
            limit: 16,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    let seq2 = all_job_logs
        .entries
        .iter()
        .find(|e| e.received_bytes == Some(2))
        .unwrap();
    assert_eq!(seq2.target_key, None);
    assert_eq!(seq2.stage_state.as_deref(), Some("reused"));
    let seq3 = all_job_logs
        .entries
        .iter()
        .find(|e| e.received_bytes == Some(3))
        .unwrap();
    assert_eq!(seq3.target_key.as_deref(), Some(valid_key.as_str()));
    assert_eq!(seq3.stage_state, None);

    h.close().await;

    // Case B: Verified database_volume_shared_path explicitly set -> DB volume headroom reported.
    let db_vol_dir = tempfile::Builder::new()
        .prefix("obs-dbvol-")
        .tempdir_in("/tmp")
        .unwrap();
    let h_db = TestHost::open(
        None,
        None,
        Some(ScratchLocation::explicit(scratch_tmp.path().to_path_buf())),
        Some(db_vol_dir.path().to_path_buf()),
    )
    .await;
    let client_db = rpc::connect(&h_db.socket).await.unwrap();
    let digest_db = client_db
        .get_status_digest(StatusDigestRequest::default())
        .await
        .unwrap()
        .into_owned();
    assert!(digest_db.storage.database_volume_available_bytes.unwrap() > 0);
    assert!(
        digest_db.storage.database_volume_total_bytes.unwrap()
            >= digest_db.storage.database_volume_available_bytes.unwrap()
    );
    h_db.close().await;

    // Case C: Missing or symlink DB shared path -> stays strictly None (never 0).
    let missing_path = Path::new("/nonexistent-trove-db-volume-shared-path").to_path_buf();
    let h_missing = TestHost::open(None, None, None, Some(missing_path)).await;
    let client_missing = rpc::connect(&h_missing.socket).await.unwrap();
    let digest_missing = client_missing
        .get_status_digest(StatusDigestRequest::default())
        .await
        .unwrap()
        .into_owned();
    assert_eq!(digest_missing.storage.database_volume_available_bytes, None);
    assert_eq!(digest_missing.storage.database_volume_total_bytes, None);
    assert_eq!(digest_missing.storage.scratch_volume_available_bytes, None);
    h_missing.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn real_weft_plugin_handle_auto_respawn_and_unmarked_protocol_quarantine() {
    // Uses real DefaultPluginObserver wired directly to weft_plugin_host::PluginHandle.
    let h = TestHost::open(None, None, None, None).await;
    let client = rpc::connect(&h.socket).await.unwrap();

    // A confirmed read-only process exit resumes the same job on a new lease.
    let crash_marker = h.root.path().join("crash-once.marker");
    let mut crash_reg = fixture_registration("obs-crash");
    if let Endpoint::Executable(exe) = &mut crash_reg.endpoint {
        exe.env.insert(
            "OBS_CRASH_ONCE_FILE".into(),
            crash_marker.clone().into_os_string(),
        );
    }
    let crash_registered = h.management.register(crash_reg, None).await.unwrap();
    let crash_inst1 = crash_registered.instance_id.clone();
    assert!(crash_registered.healthy);
    assert!(!crash_registered.quarantined);
    assert_eq!(crash_registered.restart_count, 0);

    let crash_src = h.create_source("obs-crash", "crash-once").await;
    let cmd_crash = h.submit_job(&crash_src, false).await;
    let resumed = h
        .management
        .start(TestHost::direct_start(&cmd_crash))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(resumed.state, "completed");
    assert_eq!(resumed.attempt, Some(2));
    assert_eq!(resumed.published_files, 1);
    assert!(
        crash_marker.exists(),
        "fixture child must have crashed once"
    );

    let after_crash = client
        .list_plugins(Empty::default())
        .await
        .unwrap()
        .into_owned();
    let crashed_plugin = after_crash
        .plugins
        .iter()
        .find(|p| p.plugin_id == "obs-crash")
        .unwrap();
    assert!(crashed_plugin.healthy);
    assert!(!crashed_plugin.quarantined);
    assert_eq!(crashed_plugin.restart_count, 1);
    assert_ne!(crashed_plugin.instance_id, crash_inst1);

    // Later work reuses the verified replacement without another respawn.
    let cmd_recover = h.submit_job(&crash_src, false).await;
    let recovered = tokio::time::timeout(
        Duration::from_secs(15),
        h.management
            .start(TestHost::direct_start(&cmd_recover))
            .await
            .unwrap()
            .wait(),
    )
    .await
    .expect("auto-respawned plugin must finish recovery job")
    .unwrap();
    assert_eq!(recovered.state, "completed");
    assert_eq!(recovered.published_files, 1);

    let after_respawn = client
        .list_plugins(Empty::default())
        .await
        .unwrap()
        .into_owned();
    let respawned_plugin = after_respawn
        .plugins
        .iter()
        .find(|p| p.plugin_id == "obs-crash")
        .unwrap();
    assert!(respawned_plugin.healthy);
    assert!(!respawned_plugin.quarantined);
    assert_eq!(respawned_plugin.restart_count, 1);
    assert_eq!(respawned_plugin.instance_id, crashed_plugin.instance_id);

    // 2. Real unmarked wire DataLoss protocol violation -> handle.failure().is_protocol() == true -> NEVER auto-respawns.
    let proto_registered = h
        .management
        .register(fixture_registration("obs-proto"), None)
        .await
        .unwrap();
    let proto_inst1 = proto_registered.instance_id.clone();
    let proto_src = h.create_source("obs-proto", "protocol-violation").await;
    let cmd_proto = h.submit_job(&proto_src, false).await;
    let _ = h
        .management
        .start(TestHost::direct_start(&cmd_proto))
        .await
        .unwrap()
        .wait()
        .await;

    let after_proto = client
        .list_plugins(Empty::default())
        .await
        .unwrap()
        .into_owned();
    let proto_plugin = after_proto
        .plugins
        .iter()
        .find(|p| p.plugin_id == "obs-proto")
        .unwrap();
    assert!(!proto_plugin.healthy);
    assert!(proto_plugin.quarantined);
    assert_eq!(proto_plugin.restart_count, 0);
    assert_eq!(proto_plugin.instance_id, proto_inst1);

    // Subsequent lookup must refuse to respawn protocol-violating plugin.
    assert!(
        h.management
            .ensure_healthy_plugin("obs-proto")
            .await
            .is_err()
    );
    let still_quarantined = client
        .list_plugins(Empty::default())
        .await
        .unwrap()
        .into_owned();
    let proto_after = still_quarantined
        .plugins
        .iter()
        .find(|p| p.plugin_id == "obs-proto")
        .unwrap();
    assert!(!proto_after.healthy);
    assert!(proto_after.quarantined);
    assert_eq!(proto_after.restart_count, 0);
    assert_eq!(proto_after.instance_id, proto_inst1);

    // Host::close surfaces the sticky unmarked wire DataLoss protocol violation from obs-proto.
    let close_err = h.close_returning_host_result().await.unwrap_err();
    assert!(
        close_err.is_protocol(),
        "expected protocol error on host close, got {close_err:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn real_weft_active_targets_cache_stats_and_ingest_stage_logs() {
    use tokio::io::AsyncReadExt;

    // Uses real DefaultPluginObserver + real weft-ingest ProgressSnapshot::active_targets + ingest.stage logs.
    let h = TestHost::open(None, None, None, None).await;
    let client = rpc::connect(&h.socket).await.unwrap();

    let gate_path = h.root.path().join("stage-gate.sock");
    let gate_listener = tokio::net::UnixListener::bind(&gate_path).unwrap();

    let mut cached_reg = fixture_registration("obs-cached");
    if let Endpoint::Executable(exe) = &mut cached_reg.endpoint {
        exe.env.insert("OBS_REPORT_CACHE_STATS".into(), "1".into());
        exe.env
            .insert("OBS_GATE_SOCKET".into(), gate_path.clone().into_os_string());
        exe.env.insert("OBS_STAGE_GATE".into(), "1".into());
    }
    h.management.register(cached_reg, None).await.unwrap();
    h.management
        .register(fixture_registration("obs-uncached"), None)
        .await
        .unwrap();

    // Run a normal job on obs-uncached: cache_stats must remain strictly None (never fake 0).
    let uncached_src = h.create_source("obs-uncached", "single-file").await;
    let uncached_cmd = h.submit_job(&uncached_src, false).await;
    let uncached_done = h
        .management
        .start(TestHost::direct_start(&uncached_cmd))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(uncached_done.state, "completed");

    // Start gated multi-dir job on obs-cached to inspect live active_targets and cache_stats.
    let cached_src = h.create_source("obs-cached", "multi-dir").await;
    let cached_cmd = h.submit_job(&cached_src, false).await;
    let exec = h
        .management
        .start(TestHost::direct_start(&cached_cmd))
        .await
        .unwrap();
    let mut progress_stream = exec.progress();

    let mut gate_stream = tokio::select! {
        accepted = tokio::time::timeout(Duration::from_secs(15), gate_listener.accept()) => {
            accepted.expect("gated target must reach Read").unwrap().0
        }
        early = exec.wait() => {
            panic!("job finished before reaching gated target: {:?}", early);
        }
    };
    let mut marker = [0u8; 1];
    gate_stream.read_exact(&mut marker).await.unwrap();
    assert_eq!(marker, *b"g");

    // Deterministically observe Reused stage in ProgressSnapshot::active_targets.
    let reused_snapshot = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let snap = progress_stream
                .message()
                .await
                .expect("progress stream open");
            if snap.active_targets.iter().any(|target| {
                target.stage.as_option().is_some_and(|stage| {
                    stage.phase.as_known() == Some(TaskPhase::SourceDownload)
                        && stage.stage_state.as_known() == Some(TaskStageState::Reused)
                })
            }) {
                return snap;
            }
        }
    })
    .await
    .expect("must observe active_targets Reused stage");
    assert!(
        reused_snapshot
            .active_targets
            .iter()
            .all(|target| target.target_key.len() == 64)
    );

    // Advance target to Remux stage and observe live Remux active_targets + status-digest --active + cache_stats.
    gate_stream.write_all(b"2").await.unwrap();
    gate_stream.read_exact(&mut marker).await.unwrap();
    assert_eq!(marker, *b"m");

    let remux_snapshot = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let snap = progress_stream
                .message()
                .await
                .expect("progress stream open");
            if snap.active_targets.iter().any(|target| {
                target.stage.as_option().is_some_and(|stage| {
                    stage.phase.as_known() == Some(TaskPhase::Remux)
                        && stage.stage_state.as_known() == Some(TaskStageState::Running)
                })
            }) {
                return snap;
            }
        }
    })
    .await
    .expect("must observe active_targets Remux stage");
    assert!(!remux_snapshot.active_targets.is_empty());

    // Real PluginHandle::cache_stats() surfaces exact counters for obs-cached and None for obs-uncached.
    let listed = client
        .list_plugins(Empty::default())
        .await
        .unwrap()
        .into_owned();
    let cached_plugin = listed
        .plugins
        .iter()
        .find(|p| p.plugin_id == "obs-cached")
        .unwrap();
    let stats = cached_plugin
        .cache_stats
        .as_option()
        .expect("obs-cached must report real cache_stats via PluginHandle");
    assert_eq!(
        (
            stats.cache_hits,
            stats.cache_misses,
            stats.cache_evictions,
            stats.cold_rebuilds,
            stats.cache_entries,
            stats.cache_bytes,
        ),
        (11, 3, 1, 2, 5, 16384)
    );
    let uncached_plugin = listed
        .plugins
        .iter()
        .find(|p| p.plugin_id == "obs-uncached")
        .unwrap();
    assert!(
        uncached_plugin.cache_stats.is_unset(),
        "unobserved cache_stats must remain None, never fake 0"
    );

    // CLI `trove status-digest --active` shows Remux phase, stage_state, duration_ms (by target_key,
    // ZERO filenames), and observed vs unobserved cache_stats.
    let digest_out = h.cli(&["status-digest", "--active"]).await;
    assert!(
        digest_out.status.success(),
        "{}",
        String::from_utf8_lossy(&digest_out.stderr)
    );
    assert!(
        !String::from_utf8_lossy(&digest_out.stdout).contains("private-gated-d.bin"),
        "status-digest --active must never expose filenames"
    );
    let digest_json: serde_json::Value = serde_json::from_slice(&digest_out.stdout).unwrap();
    assert_eq!(
        digest_json["workload"]["effective_publish_bytes_per_second"],
        "unobserved"
    );
    assert_eq!(digest_json["truncated"]["subscriptions"], false);
    let active_targets_json = digest_json["running_jobs"][0]["active_targets"]
        .as_array()
        .unwrap();
    let remux_target_key = remux_snapshot
        .active_targets
        .iter()
        .find(|t| {
            t.stage
                .as_option()
                .is_some_and(|s| s.phase.as_known() == Some(TaskPhase::Remux))
        })
        .unwrap()
        .target_key
        .clone();
    let gated_json = active_targets_json
        .iter()
        .find(|t| t["target_key"] == remux_target_key)
        .expect("live Remux slot must appear by target_key in status-digest --active");
    assert!(gated_json.get("name").is_none());
    assert_eq!(gated_json["phase"], "remux");
    assert_eq!(gated_json["stage_state"], "active");
    assert!(gated_json["duration_ms"].is_u64());

    let plugins_json = digest_json["plugins"].as_array().unwrap();
    let cached_json = plugins_json
        .iter()
        .find(|p| p["plugin_id"] == "obs-cached")
        .unwrap();
    assert_eq!(cached_json["cache_stats"]["cache_hits"], 11);
    assert_eq!(cached_json["cache_stats"]["cache_bytes"], 16384);
    let uncached_json = plugins_json
        .iter()
        .find(|p| p["plugin_id"] == "obs-uncached")
        .unwrap();
    assert_eq!(uncached_json["cache_stats"], "unobserved");

    // Release gate, finish job, flush logs, and verify both weft.ingest and trove::management stage logs.
    gate_stream.write_all(b"r").await.unwrap();
    let _ = exec.wait().await;
    h.logging.close().await.unwrap();

    // Both the full scan and indexed query must expose the same gated target.
    // The producer emits one event per boundary, so a single page need not reach it.
    let mut producer_id = None;
    for job_id in [None, Some(cached_cmd.clone())] {
        let mut after = String::new();
        let mut entries = Vec::new();
        loop {
            let page = client
                .query_logs(QueryLogsRequest {
                    filter: Some(HostLogFilter {
                        job_id: job_id.clone(),
                        ..Default::default()
                    })
                    .into(),
                    after: after.clone(),
                    limit: 32,
                    ..Default::default()
                })
                .await
                .unwrap()
                .into_owned();
            if job_id.is_some() {
                assert!(page.entries.iter().all(|e| e.job_id == job_id));
            }
            entries.extend(page.entries);
            if page.next.is_empty() {
                break;
            }
            assert_ne!(after, page.next);
            after = page.next;
        }
        let reused = |component: &str| {
            entries.iter().find(|e| {
                e.component == component
                    && e.job_id.as_ref() == Some(&cached_cmd)
                    && e.target_key.as_ref() == Some(&remux_target_key)
                    && e.phase == Some(TaskPhase::SourceDownload.into())
                    && e.stage_state.as_deref() == Some("reused")
                    && e.duration_ms.is_some()
            })
        };
        let producer = reused("ingest").expect("gated provider reuse in the producer log");
        assert_eq!(producer.operation.as_deref(), Some("provider"));
        assert_eq!(producer.source_download_bytes, Some(CONTENT.len() as u64));
        assert!(producer.run_id.is_some() && producer.sequence.is_some());
        assert_eq!(producer.host_run_id, Some(h.logging.run_id().to_string()));
        assert!(producer.host_sequence.is_some() && producer.monotonic_us.is_some());
        assert!(producer.stage_id.is_some());
        if job_id.is_none() {
            producer_id.clone_from(&producer.stage_id);
        } else {
            assert_eq!(producer.stage_id, producer_id);
        }
        let management = reused("management").expect("gated reuse in the Management observation");
        assert!(management.observation_id.is_some() && management.stage_id.is_some());
        assert_ne!(producer.stage_id, management.stage_id);
        assert_eq!(management.source_download_bytes, None);
    }

    let raw_log = fs::read_to_string(h.root.path().join("logs").join("host.jsonl")).unwrap();
    for private_name in [
        "private-ok-a.bin",
        "private-ok-b.bin",
        "private-fail-c.bin",
        "private-gated-d.bin",
        "private-single-file.bin",
    ] {
        assert!(!raw_log.contains(private_name));
    }

    drop(gate_listener);
    h.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn r8_non_scratch_provider_bypasses_scratch_cap_and_resident_cache_never_deadlocks() {
    use tokio::io::AsyncReadExt;

    let probe = FakeProbe::new(100 * GIB, 200 * GIB, Some(2 * GIB));
    let policy = ScratchPolicy {
        min_headroom_bytes: 32 * GIB,
        max_shared_usage_bytes: 16 * GIB,
        safety_margin_bytes: 256 * MIB,
        default_reservation_bytes: 2 * GIB,
        recheck_interval: Duration::from_secs(60),
    };
    let scratch = ScratchAdmission::with_probe(probe.clone(), policy);
    let h = TestHost::open(Some(scratch.clone()), None, None, None).await;

    let gate_sock = h.root.path().join("r8-gate.sock");
    let gate_listener = tokio::net::UnixListener::bind(&gate_sock).unwrap();

    // Register a scratch-using executable plugin (WEFT_MEDIA_REMUX_WORKER env set)
    // and a non-scratch executable plugin (no remux/scratch env keys).
    let mut scratch_reg = fixture_registration("scratch-provider");
    if let Endpoint::Executable(exe) = &mut scratch_reg.endpoint {
        exe.env
            .insert("WEFT_MEDIA_REMUX_WORKER".into(), "/bin/true".into());
        exe.env
            .insert("OBS_GATE_SOCKET".into(), gate_sock.clone().into_os_string());
    }
    h.management.register(scratch_reg, None).await.unwrap();

    let plain_reg = fixture_registration("plain-provider");
    h.management.register(plain_reg, None).await.unwrap();

    let submit_large = |source_id: &str| {
        let command_id = id();
        Submit {
            command_id,
            source_id: source_id.into(),
            artifact: "obs-v1".into(),
            max_file_bytes: 4 * GIB,
            start: Some(false),
            ..Default::default()
        }
    };

    // R8a: Saturate 12 GiB of the 16 GiB shared scratch budget (+ 2 GiB on disk = 14 GiB).
    // A non-scratch provider MUST run immediately without probing or waiting on scratch!
    let guard_12 = scratch
        .try_acquire(12 * GIB)
        .unwrap()
        .expect("12 GiB reservation fits in 16 GiB cap with 2 GiB used");
    assert_eq!(scratch.reserved_bytes(), 12 * GIB);

    let plain_src = h.create_source("plain-provider", "single-file").await;
    let plain_req = submit_large(&plain_src);
    let plain_cmd = plain_req.command_id.clone();
    h.management.submit(plain_req).await.unwrap();
    let probes_before_plain = probe.probe_count();
    let plain_done = tokio::time::timeout(
        Duration::from_secs(10),
        h.management
            .start(TestHost::direct_start(&plain_cmd))
            .await
            .unwrap()
            .wait(),
    )
    .await
    .expect("non-scratch provider must never block behind a 12 GiB scratch reservation")
    .unwrap();
    assert_eq!(plain_done.state, "completed");
    assert_eq!(plain_done.published_files, 1);
    assert_eq!(
        probe.probe_count(),
        probes_before_plain,
        "non-scratch provider must skip scratch volume probing entirely"
    );
    assert_eq!(scratch.reserved_bytes(), 12 * GIB);
    drop(guard_12);
    assert_eq!(scratch.reserved_bytes(), 0);

    // R8b: Put 9 GiB of resident LRU cache on disk (`used = 9 GiB`, `reserved = 0`,
    // `available = 100 GiB >= 32 GiB + 8 GiB + 256 MiB`).
    // Job A (multi-target scratch job reserving 8 GiB) MUST start immediately (no self-deadlock!).
    probe.set(100 * GIB, Some(9 * GIB));
    let expected_job_reservation =
        (h.host.capacity().per_provider().max(1) as u64 * 2 * GIB).min(16 * GIB);
    assert_eq!(expected_job_reservation, 8 * GIB);

    let scratch_dir_src = h.create_source("scratch-provider", "multi-dir").await;
    let req_a = submit_large(&scratch_dir_src);
    let cmd_a = req_a.command_id.clone();
    h.management.submit(req_a).await.unwrap();
    let exec_a = h
        .management
        .start(TestHost::direct_start(&cmd_a))
        .await
        .unwrap();

    // Job A enters the gated target immediately, proving it was admitted despite 9 + 8 > 16!
    let (mut gate_stream, _) =
        tokio::time::timeout(Duration::from_secs(10), gate_listener.accept())
            .await
            .expect("first scratch job must not deadlock against 9 GiB resident cache")
            .unwrap();
    let mut byte = [0u8; 1];
    gate_stream.read_exact(&mut byte).await.unwrap();
    assert_eq!(&byte, b"g");
    assert_eq!(scratch.reserved_bytes(), expected_job_reservation);

    // While Job A holds 8 GiB (+ 9 GiB resident cache), a SECOND concurrent 8 GiB scratch job
    // MUST wait cleanly in `pending`, while a non-scratch job still finishes immediately!
    let scratch_file_src = h.create_source("scratch-provider", "single-file").await;
    let req_b = submit_large(&scratch_file_src);
    let cmd_b = req_b.command_id.clone();
    h.management.submit(req_b).await.unwrap();
    let probes_before_b = probe.probe_count();
    let exec_b = h
        .management
        .start(TestHost::direct_start(&cmd_b))
        .await
        .unwrap();
    tokio::time::timeout(
        Duration::from_secs(5),
        probe.wait_probes(probes_before_b + 1),
    )
    .await
    .expect("second concurrent scratch job must probe and defer behind active Job A");
    assert_eq!(h.management.job(&cmd_b).await.unwrap().state, "pending");

    let plain_src2 = h.create_source("plain-provider", "single-file-2").await;
    let plain_req2 = submit_large(&plain_src2);
    let plain_cmd2 = plain_req2.command_id.clone();
    h.management.submit(plain_req2).await.unwrap();
    let plain_done2 = tokio::time::timeout(
        Duration::from_secs(10),
        h.management
            .start(TestHost::direct_start(&plain_cmd2))
            .await
            .unwrap()
            .wait(),
    )
    .await
    .expect("non-scratch provider must still complete while Job A holds scratch and Job B waits")
    .unwrap();
    assert_eq!(plain_done2.state, "completed");

    // Release Job A: its 8 GiB reservation drops, waking Job B immediately (reserved == 0,
    // used = 9 GiB <= 16 GiB) so Job B completes cleanly!
    gate_stream.write_all(b"r").await.unwrap();
    let _ = tokio::time::timeout(Duration::from_secs(15), exec_a.wait())
        .await
        .expect("Job A must finish after gate release");
    let done_b = tokio::time::timeout(Duration::from_secs(15), exec_b.wait())
        .await
        .expect("Job B must wake and complete once Job A releases its reservation")
        .unwrap();
    assert_eq!(done_b.state, "completed");
    assert_eq!(done_b.published_files, 1);
    assert_eq!(scratch.reserved_bytes(), 0);

    drop(gate_listener);
    h.close().await;
}
