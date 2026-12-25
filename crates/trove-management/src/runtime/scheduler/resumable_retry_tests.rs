//! End-to-end contracts for generic resumable `retry_wait` subscription job
//! retention, cross-run chunk-verified recovery, bounded attempt/zero-progress
//! caps, fail-closed abandonment, and drain/restart survival.

use super::*;
use crate::w2s_contracts::base_draft;
use futures::future::BoxFuture;
use std::{
    collections::VecDeque,
    fs,
    io::{Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicI64, Ordering},
    },
    time::Duration,
};
use tokio::net::UnixListener;
use tokio_util::sync::CancellationToken;
use trove_core::library::{ItemQuery, ItemQueryScope, catalog::SubscriptionDraft};
use uuid::Uuid;
use weft_core::{
    files::{CHUNK_SIZE, FileStore},
    managed_files::ManagedFiles,
    service::Owner,
};
use weft_host_logging::Logging;
use weft_ingest::{
    Config as IngestConfig, DetachedFileReader, DetachedProgressSink, DetachedReadRequest,
    DetachedReadResult, DetachedStageWriter, IngestRuntime, JobKey, JobRecord, JobState,
};
use weft_plugin_host::{Endpoint, Host, Registration};
use weft_plugin_sdk::{
    Call, ConnectError, DiscoverRequest, DiscoveryFrame, DiscoveryStream, ErrorCode, Manifest,
    PROTOCOL_VERSION, Plugin, PluginStream, ReadFrame, ReadRequest, Server as PluginServer, Target,
};
use weft_route::RouteRuntime;
use weft_storage::Store;

const SPACE: &str = "demo-resume";
const PROVIDER: &str = "provider.demo";
const START_TIME_MS: i64 = 1_750_000_000_000;
const BLOCK: usize = CHUNK_SIZE;
const SMALL_BYTES: usize = 32 * 1024;
const BIG_BYTES: usize = 8 * BLOCK; // 2 MiB = 8 verified 256 KiB blocks
const HALF_BIG_BYTES: usize = 4 * BLOCK; // 1 MiB = 4 verified 256 KiB blocks

fn id() -> String {
    Uuid::now_v7().to_string()
}

fn deterministic_bytes(seed: u8, len: usize) -> Vec<u8> {
    let mut out = vec![0u8; len];
    for (idx, byte) in out.iter_mut().enumerate() {
        let block = (idx / BLOCK) as u8;
        *byte = seed
            .wrapping_add(block.wrapping_mul(37))
            .wrapping_add((idx % 251) as u8);
    }
    out
}

fn media_metadata(work_key: &str, media_key: &str, name: &str) -> Vec<u8> {
    serde_json::to_vec(&serde_json::json!({
        "author": {
            "external_id": { "namespace": PROVIDER, "value": "author-demo" },
            "title": "Demo Author"
        },
        "work": {
            "external_id": { "namespace": PROVIDER, "value": work_key },
            "title": format!("Work {work_key}")
        },
        "media": {
            "external_id": { "namespace": PROVIDER, "value": media_key },
            "name": name,
            "kind": "file",
            "mime": "application/octet-stream"
        }
    }))
    .unwrap()
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct RecordedRead {
    target_id: String,
    offset: u64,
    length: Option<u64>,
    attempt: u64,
}

#[derive(Clone, Debug)]
enum ReadPlan {
    /// Stream `bytes_to_send` starting from `req.offset`, then terminate the
    /// stream with the given Connect error (optionally with `retry-after`).
    StreamThenError {
        bytes_to_send: usize,
        code: ErrorCode,
        retry_after_secs: Option<u64>,
        message: &'static str,
    },
    /// Stream the full remainder `[req.offset .. payload.len()]` cleanly.
    CompleteFromOffset,
}

#[derive(Clone)]
struct DemoTargetSpec {
    id: String,
    name: String,
    version: String,
    payload: Vec<u8>,
    metadata: Vec<u8>,
}

#[derive(Default)]
struct DemoProviderState {
    batches: BTreeMap<String, (Vec<DemoTargetSpec>, Vec<u8>)>,
    targets: BTreeMap<String, DemoTargetSpec>,
    read_plans: BTreeMap<String, VecDeque<ReadPlan>>,
    recorded_reads: Vec<RecordedRead>,
    recorded_discovers: Vec<String>,
}

impl DemoProviderState {
    fn new_standard_batch() -> Self {
        let mut state = Self::default();
        let small = DemoTargetSpec {
            id: "item/small".into(),
            name: "small.bin".into(),
            version: "v1".into(),
            payload: deterministic_bytes(11, SMALL_BYTES),
            metadata: media_metadata("work-small", "media-small", "small.bin"),
        };
        let big = DemoTargetSpec {
            id: "item/big".into(),
            name: "big.bin".into(),
            version: "v1".into(),
            payload: deterministic_bytes(73, BIG_BYTES),
            metadata: media_metadata("work-big", "media-big", "big.bin"),
        };
        let sibling = DemoTargetSpec {
            id: "item/sibling".into(),
            name: "sibling.bin".into(),
            version: "v1".into(),
            payload: deterministic_bytes(29, 16 * 1024),
            metadata: media_metadata("work-sibling", "media-sibling", "sibling.bin"),
        };
        state.targets.insert(small.id.clone(), small.clone());
        state.targets.insert(big.id.clone(), big.clone());
        state.targets.insert(sibling.id.clone(), sibling.clone());
        state.batches.insert(
            "source/batch".into(),
            (vec![small, big], b"cp-batch-1".to_vec()),
        );
        state.batches.insert(
            "source/sibling".into(),
            (vec![sibling], b"cp-sibling-1".to_vec()),
        );
        state
    }

    fn push_plan(&mut self, target_id: &str, plan: ReadPlan) {
        self.read_plans
            .entry(target_id.to_owned())
            .or_default()
            .push_back(plan);
    }
}

struct DemoPlugin {
    artifact: String,
    metadata: Vec<u8>,
    state: Arc<Mutex<DemoProviderState>>,
}

impl Plugin for DemoPlugin {
    fn manifest(&self) -> Manifest {
        Manifest {
            protocol_version: PROTOCOL_VERSION,
            plugin_id: PROVIDER.into(),
            artifact: self.artifact.clone(),
            capabilities: vec!["discover".into(), "read".into()],
            incremental_discovery: true,
            metadata: self.metadata.clone(),
            ..Default::default()
        }
    }

    async fn discover_stream(
        &self,
        call: Call,
        request: DiscoverRequest,
    ) -> std::result::Result<DiscoveryStream, ConnectError> {
        let (batch, target) = {
            let mut guard = self.state.lock().expect("demo provider state");
            guard.recorded_discovers.push(request.target.clone());
            (
                guard.batches.get(&request.target).cloned(),
                guard.targets.get(&request.target).cloned(),
            )
        };
        if let Some((items, checkpoint)) = batch {
            let entry = Target {
                id: request.target.clone(),
                display_name: "Demo Source".into(),
                directory: true,
                version: "dir-v1".into(),
                ..Default::default()
            };
            let targets = if request.describe_only {
                Vec::new()
            } else {
                items
                    .into_iter()
                    .map(|spec| Target {
                        id: spec.id,
                        display_name: spec.name,
                        directory: false,
                        version: spec.version,
                        size: Some(spec.payload.len() as u64),
                        public_metadata: spec.metadata,
                        ..Default::default()
                    })
                    .collect()
            };
            let candidate_checkpoint = if request.incremental.is_set() && !request.describe_only {
                checkpoint
            } else {
                Vec::new()
            };
            let frame = DiscoveryFrame {
                invocation: Some(call.invocation).into(),
                sequence: 1,
                entry: Some(entry).into(),
                targets,
                r#final: true,
                candidate_checkpoint,
                ..Default::default()
            };
            let (tx, rx) = tokio::sync::mpsc::channel(2);
            tx.send(Ok(frame)).await.unwrap();
            return Ok(Box::pin(futures::stream::unfold(rx, |mut rx| async move {
                rx.recv().await.map(|item| (item, rx))
            })));
        }
        if let Some(spec) = target {
            let entry = Target {
                id: spec.id,
                display_name: spec.name,
                directory: false,
                version: spec.version,
                size: Some(spec.payload.len() as u64),
                public_metadata: spec.metadata,
                ..Default::default()
            };
            let frame = DiscoveryFrame {
                invocation: Some(call.invocation).into(),
                sequence: 1,
                entry: Some(entry).into(),
                r#final: true,
                ..Default::default()
            };
            let (tx, rx) = tokio::sync::mpsc::channel(2);
            tx.send(Ok(frame)).await.unwrap();
            return Ok(Box::pin(futures::stream::unfold(rx, |mut rx| async move {
                rx.recv().await.map(|item| (item, rx))
            })));
        }
        Err(ConnectError::not_found("unknown target"))
    }

    async fn read(
        &self,
        call: Call,
        request: ReadRequest,
    ) -> std::result::Result<PluginStream, ConnectError> {
        let target = request
            .target
            .as_option()
            .ok_or_else(|| ConnectError::invalid_argument("missing target"))?;
        let (spec, plan) = {
            let mut guard = self.state.lock().expect("demo provider state");
            guard.recorded_reads.push(RecordedRead {
                target_id: target.id.clone(),
                offset: request.offset,
                length: request.length,
                attempt: call.invocation.attempt,
            });
            let spec = guard
                .targets
                .get(&target.id)
                .cloned()
                .ok_or_else(|| ConnectError::not_found("missing target"))?;
            let plan = guard
                .read_plans
                .get_mut(&target.id)
                .and_then(VecDeque::pop_front)
                .unwrap_or(ReadPlan::CompleteFromOffset);
            (spec, plan)
        };
        let start = usize::try_from(request.offset).unwrap_or(spec.payload.len());
        if start > spec.payload.len() {
            return Err(ConnectError::out_of_range("offset beyond EOF"));
        }
        let invocation = call.invocation;
        let (tx, rx) = tokio::sync::mpsc::channel(8);
        tokio::spawn(async move {
            const FRAME_SIZE: usize = 64 * 1024;
            let mut sequence = 0u64;
            match plan {
                ReadPlan::CompleteFromOffset => {
                    let mut pos = start;
                    while pos < spec.payload.len() {
                        let end = (pos + FRAME_SIZE).min(spec.payload.len());
                        sequence += 1;
                        if tx
                            .send(Ok(ReadFrame {
                                invocation: Some(invocation.clone()).into(),
                                sequence,
                                offset: pos as u64,
                                data: spec.payload[pos..end].to_vec(),
                                complete: false,
                                ..Default::default()
                            }))
                            .await
                            .is_err()
                        {
                            return;
                        }
                        pos = end;
                    }
                    sequence += 1;
                    let _ = tx
                        .send(Ok(ReadFrame {
                            invocation: Some(invocation).into(),
                            sequence,
                            offset: pos as u64,
                            data: Vec::new(),
                            complete: true,
                            ..Default::default()
                        }))
                        .await;
                }
                ReadPlan::StreamThenError {
                    bytes_to_send,
                    code,
                    retry_after_secs,
                    message,
                } => {
                    let limit = (start + bytes_to_send).min(spec.payload.len());
                    let mut pos = start;
                    while pos < limit {
                        let end = (pos + FRAME_SIZE).min(limit);
                        sequence += 1;
                        if tx
                            .send(Ok(ReadFrame {
                                invocation: Some(invocation.clone()).into(),
                                sequence,
                                offset: pos as u64,
                                data: spec.payload[pos..end].to_vec(),
                                complete: false,
                                ..Default::default()
                            }))
                            .await
                            .is_err()
                        {
                            return;
                        }
                        pos = end;
                    }
                    let mut err = ConnectError::new(code, message);
                    if let Some(secs) = retry_after_secs {
                        err.trailers_mut()
                            .insert("retry-after", secs.to_string().parse().unwrap());
                    }
                    let _ = tx.send(Err(err)).await;
                }
            }
        });
        Ok(Box::pin(futures::stream::unfold(rx, |mut rx| async move {
            rx.recv().await.map(|item| (item, rx))
        })))
    }
}

struct DemoDetachedReader {
    state: Arc<Mutex<DemoProviderState>>,
    recorded_detached: Arc<Mutex<Vec<RecordedRead>>>,
}

impl DemoDetachedReader {
    fn new(state: Arc<Mutex<DemoProviderState>>) -> Arc<Self> {
        Arc::new(Self {
            state,
            recorded_detached: Arc::new(Mutex::new(Vec::new())),
        })
    }
}

impl DetachedFileReader for DemoDetachedReader {
    fn read_file(
        &self,
        req: DetachedReadRequest,
        on_bytes: DetachedProgressSink,
        _handoff_stop: CancellationToken,
        _cancel_stop: CancellationToken,
    ) -> BoxFuture<'_, weft_ingest::Result<DetachedReadResult>> {
        Box::pin(async move {
            let invocation = req.attempt.invocation();
            let (spec, plan) = {
                let mut guard = self.state.lock().expect("demo provider state");
                self.recorded_detached
                    .lock()
                    .expect("recorded detached")
                    .push(RecordedRead {
                        target_id: req.target.id.clone(),
                        offset: req.read_start,
                        length: req
                            .expected_size
                            .map(|sz| sz.saturating_sub(req.read_start)),
                        attempt: invocation.attempt,
                    });
                let spec = guard.targets.get(&req.target.id).cloned().ok_or_else(|| {
                    weft_ingest::Error::Provider(weft_plugin_host::Error::Rpc(
                        ConnectError::not_found("missing target").into(),
                    ))
                })?;
                let plan = guard
                    .read_plans
                    .get_mut(&req.target.id)
                    .and_then(VecDeque::pop_front)
                    .unwrap_or(ReadPlan::CompleteFromOffset);
                (spec, plan)
            };
            let start = usize::try_from(req.read_start).unwrap_or(0);
            let mut writer = DetachedStageWriter::open(
                &req.stage_dir,
                &req.stage_name,
                &req.target_key,
                &req.target.version,
                req.expected_size,
                req.read_start,
            )?;
            match plan {
                ReadPlan::CompleteFromOffset => {
                    if start < spec.payload.len() {
                        writer.write_chunk(&spec.payload[start..])?;
                    }
                    let staged = writer.finish()?;
                    on_bytes(staged.size);
                    Ok(DetachedReadResult {
                        transfer_id: format!("xfer-{}", id()),
                        stage_path: staged.path,
                        size: staged.size,
                        sha256: staged.sha256,
                    })
                }
                ReadPlan::StreamThenError {
                    bytes_to_send,
                    code,
                    retry_after_secs,
                    message,
                } => {
                    let end = (start + bytes_to_send).min(spec.payload.len());
                    if end > start {
                        writer.write_chunk(&spec.payload[start..end])?;
                        writer.sync_checkpoint()?;
                        on_bytes(writer.written());
                    }
                    let mut err = ConnectError::new(code, message);
                    if code == ErrorCode::ResourceExhausted {
                        err.details.push(weft_plugin_sdk::ErrorDetail::from_message(
                            weft_plugin_sdk::REQUEST_CAPACITY_DETAIL,
                            &weft_plugin_sdk::RequestCapacity::default(),
                        ));
                    }
                    if let Some(secs) = retry_after_secs {
                        err.trailers_mut()
                            .insert("retry-after", secs.to_string().parse().unwrap());
                    }
                    Err(weft_ingest::Error::Provider(weft_plugin_host::Error::Rpc(
                        Arc::new(err),
                    )))
                }
            }
        })
    }

    fn ack_published(&self, _transfer_id: &str) -> BoxFuture<'_, weft_ingest::Result<()>> {
        Box::pin(async { Ok(()) })
    }

    fn abort_transfer(&self, _transfer_id: &str) -> BoxFuture<'_, weft_ingest::Result<()>> {
        Box::pin(async { Ok(()) })
    }

    fn has_live_transfer(&self, _job_key: &JobKey) -> BoxFuture<'_, bool> {
        Box::pin(async { false })
    }

    fn active_transfer_id(
        &self,
        _job_key: &JobKey,
        _target_key: &str,
    ) -> BoxFuture<'_, Option<String>> {
        Box::pin(async { None })
    }

    fn can_detach_for_handoff(&self, _job_key: &JobKey) -> BoxFuture<'_, bool> {
        Box::pin(async { false })
    }
}

struct ResumeCluster {
    root: tempfile::TempDir,
    clock: Arc<AtomicI64>,
    owner: Arc<Owner>,
    platform: Arc<Store>,
    files: Arc<ManagedFiles>,
    ingest: Arc<IngestRuntime>,
    host: Arc<Host>,
    _routes: Arc<RouteRuntime>,
    _logging: Arc<Logging>,
    management: Arc<Management>,
    plugin_stop: CancellationToken,
    plugin_tasks: Vec<tokio::task::JoinHandle<std::io::Result<()>>>,
    max_staging_bytes: u64,
}

impl ResumeCluster {
    async fn open(
        root: tempfile::TempDir,
        clock: Arc<AtomicI64>,
        max_staging_bytes: u64,
        detached_reader: Option<Arc<dyn DetachedFileReader>>,
    ) -> Self {
        let url = format!("sqlite:{}", root.path().join("management.db").display());
        let owner = Owner::open(&url).await.unwrap();
        let platform = Arc::new(Store::open(&url).await.unwrap());
        let clock_fn = clock.clone();
        let mut store = ManagementStore::open(&platform)
            .await
            .unwrap()
            .with_clock(Arc::new(move || clock_fn.load(Ordering::SeqCst)));
        store.attach_owner(&owner);
        let logs = root.path().join("logs");
        let cas = root.path().join("cas");
        store.attach_host_operations(logs.clone(), cas.clone());
        let host = Arc::new(Host::with_capacity(Default::default()));
        let routes = weft_route::attach_routes(&owner, None, host.capacity())
            .await
            .unwrap();
        let files = Arc::new(ManagedFiles::new(FileStore::open(&cas).unwrap()));
        let ingest_config = IngestConfig {
            provider_capacity: host.capacity(),
            lease_ms: 5_000,
            call_timeout: Duration::from_secs(15),
            max_staging_bytes,
        };
        let ingest = Arc::new(
            IngestRuntime::open(
                platform.clone(),
                files.clone(),
                root.path().join("staging"),
                ingest_config,
            )
            .await
            .unwrap(),
        );
        if let Some(reader) = detached_reader {
            ingest.set_detached_file_reader(Some(reader));
        }
        let logging = Arc::new(Logging::open(&logs, "info").unwrap());
        let management = Management::new_with_admissions(
            store,
            platform.clone(),
            ingest.clone(),
            host.clone(),
            Some(routes.clone()),
            logging.clone(),
            None,
            None,
        );
        Self {
            root,
            clock,
            owner,
            platform,
            files,
            ingest,
            host,
            _routes: routes,
            _logging: logging,
            management,
            plugin_stop: CancellationToken::new(),
            plugin_tasks: Vec::new(),
            max_staging_bytes,
        }
    }

    fn staging_dir(&self) -> PathBuf {
        self.root.path().join("staging")
    }

    fn db_url(&self) -> String {
        format!(
            "sqlite:{}",
            self.root.path().join("management.db").display()
        )
    }

    fn set_now(&self, ms: i64) {
        self.clock.store(ms, Ordering::SeqCst);
    }

    fn advance_ms(&self, delta: i64) -> i64 {
        self.clock.fetch_add(delta, Ordering::SeqCst) + delta
    }

    async fn attach_demo_plugin(&mut self, artifact: &str, state: Arc<Mutex<DemoProviderState>>) {
        self.attach_demo_plugin_with_metadata(artifact, Vec::new(), state)
            .await;
    }

    async fn attach_demo_plugin_with_metadata(
        &mut self,
        artifact: &str,
        metadata: Vec<u8>,
        state: Arc<Mutex<DemoProviderState>>,
    ) {
        let socket = self
            .root
            .path()
            .join(format!("{PROVIDER}-{}-{}.sock", artifact, id()));
        let listener = UnixListener::bind(&socket).unwrap();
        let server = PluginServer::new(DemoPlugin {
            artifact: artifact.into(),
            metadata,
            state,
        })
        .unwrap();
        let stop = self.plugin_stop.clone();
        self.plugin_tasks.push(tokio::spawn(
            async move { server.serve(listener, stop).await },
        ));
        self.management
            .register(
                Registration {
                    plugin_id: PROVIDER.into(),
                    artifact: artifact.into(),
                    endpoint: Endpoint::DevelopmentSocket(socket),
                    startup_timeout: Duration::from_secs(5),
                    shutdown_timeout: Duration::from_secs(2),
                },
                None,
            )
            .await
            .unwrap();
    }

    async fn create_account_with_credentials(&self, remote_id: &str) -> String {
        let account_id = id();
        self.management
            .store
            .mutate(Mutation {
                command_id: id(),
                record: Some(Record {
                    value: Some(record::Value::Account(
                        Account {
                            id: account_id.clone(),
                            provider: PROVIDER.into(),
                            remote_id: remote_id.into(),
                            label: format!("Demo {remote_id}"),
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
        self.management
            .store
            .put_credential(&account_id, 0, br#"{"token":"demo-ok"}"#.to_vec(), &id())
            .await
            .unwrap();
        account_id
    }

    async fn create_subscription(
        &self,
        source: &str,
        account_ref: Option<String>,
        interval_secs: u32,
    ) -> SubscriptionKey {
        let mut draft = base_draft(
            &self.management.store.node_id,
            PROVIDER,
            source,
            account_ref,
        );
        draft.config.interval_secs = interval_secs;
        let entry = self
            .management
            .ensure_subscription(EnsureSubscriptionRequest {
                workspace_id: SPACE.into(),
                command_id: id(),
                draft_json: serde_json::to_vec(&draft).unwrap(),
                ..Default::default()
            })
            .await
            .unwrap();
        entry.key.into_option().unwrap()
    }

    async fn shutdown_for_restart(
        self,
        detached_reader: Option<Arc<dyn DetachedFileReader>>,
    ) -> Self {
        let clock = self.clock.clone();
        let max_staging = self.max_staging_bytes;
        let root = self.close_gracefully().await;
        Self::open(root, clock, max_staging, detached_reader).await
    }

    async fn close_gracefully(self) -> tempfile::TempDir {
        self.management.close_for_shutdown().await.unwrap();
        let _ = self.host.close().await;
        self.plugin_stop.cancel();
        for task in self.plugin_tasks {
            let _ = task.await;
        }
        drop(self.ingest);
        drop(self.files);
        drop(self._routes);
        drop(self._logging);
        drop(self.management);
        self.owner.close().await.unwrap();
        Arc::try_unwrap(self.platform)
            .unwrap_or_else(|_| panic!("platform Arc still referenced at close"))
            .close()
            .await
            .unwrap();
        self.root
    }
}

fn staging_part_and_chunk_files(dir: &Path) -> Vec<String> {
    let mut names = Vec::new();
    let Ok(entries) = fs::read_dir(dir) else {
        return names;
    };
    for entry in entries.flatten() {
        let name = entry.file_name().to_string_lossy().into_owned();
        if name.ends_with(".part") || name.ends_with(".chunks") {
            names.push(name);
        }
    }
    names.sort();
    names
}

async fn verify_projected_media_exact_once(
    cluster: &ResumeCluster,
    _media_key: &str,
    work_key: &str,
    expected_bytes: &[u8],
) {
    let library = cluster.management.store.library(SPACE).unwrap();
    let catalog = library.catalog();
    let works = catalog
        .works(
            ItemQuery {
                scope: ItemQueryScope::All,
                predicate: Default::default(),
                order: Vec::new(),
            },
            String::new(),
            128,
        )
        .await
        .unwrap();
    let expected_title = format!("Work {work_key}");
    let matching_works: Vec<_> = works
        .entries
        .into_iter()
        .filter(|e| e.item.title == expected_title)
        .collect();
    assert_eq!(
        matching_works.len(),
        1,
        "work {work_key} must be created and projected exactly once"
    );
    let work_id = &matching_works[0].item.id;
    let files = catalog.files_for_work(work_id).await.unwrap();
    assert_eq!(
        files.len(),
        1,
        "work {work_key} must have exactly one projected File item"
    );
    let meta = cluster
        .owner
        .item_get_file_meta(weft_core::items::GetItem {
            space: library.space(),
            item_id: files[0].summary.id.clone(),
        })
        .await
        .unwrap();
    let expected_hash = blake3::hash(expected_bytes).to_hex().to_string();
    assert_eq!(meta.size, expected_bytes.len() as u64);
    assert_eq!(meta.hash, expected_hash);

    // Read the actual CAS blob bytes via ManagedFiles and verify byte-for-byte + exact BLAKE3.
    let mut reader = cluster.files.open_reader(&meta.hash).await.unwrap();
    let total = reader.manifest().size;
    let mut on_disk = Vec::with_capacity(expected_bytes.len());
    let mut pos = 0u64;
    while pos < total {
        let chunk = reader.read_at(pos, total).unwrap();
        assert!(!chunk.is_empty());
        on_disk.extend_from_slice(&chunk);
        pos += chunk.len() as u64;
    }
    assert_eq!(on_disk.len(), expected_bytes.len());
    assert_eq!(blake3::hash(&on_disk).to_hex().to_string(), expected_hash);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn cross_run_resume_batch_with_restart_and_unblocked_sibling_account_lane() {
    let clock = Arc::new(AtomicI64::new(START_TIME_MS));
    let provider_state = Arc::new(Mutex::new(DemoProviderState::new_standard_batch()));
    let expected_small = provider_state.lock().unwrap().targets["item/small"]
        .payload
        .clone();
    let expected_big = provider_state.lock().unwrap().targets["item/big"]
        .payload
        .clone();
    let expected_sibling = provider_state.lock().unwrap().targets["item/sibling"]
        .payload
        .clone();

    // Attempt 1 on `item/big`: stream 1 MiB (4 verified 256 KiB blocks), then rate-limit with retry-after: 5s.
    // Attempt 2 on `item/big`: complete remaining bytes from offset = 1 MiB.
    {
        let mut s = provider_state.lock().unwrap();
        s.push_plan(
            "item/big",
            ReadPlan::StreamThenError {
                bytes_to_send: HALF_BIG_BYTES,
                code: ErrorCode::ResourceExhausted,
                retry_after_secs: Some(5),
                message: "rate limited after 1 MiB",
            },
        );
        s.push_plan("item/big", ReadPlan::CompleteFromOffset);
    }

    let mut cluster = ResumeCluster::open(
        tempfile::tempdir_in("/tmp").unwrap(),
        clock.clone(),
        16 * 1024 * 1024,
        None,
    )
    .await;
    cluster
        .attach_demo_plugin("v1", provider_state.clone())
        .await;
    let account = cluster.create_account_with_credentials("acct-shared").await;
    let sub_main = cluster
        .create_subscription("source/batch", Some(account.clone()), 3600)
        .await;
    let sub_sibling = cluster
        .create_subscription("source/sibling", Some(account.clone()), 3600)
        .await;

    // Attempt 1: small file publishes & projects; large file hits ResourceExhausted + retry-after: 5 after 1 MiB.
    cluster
        .management
        .check_subscription_for_test(SPACE, &sub_main.item_id)
        .await
        .unwrap();

    let after_attempt_1 = cluster
        .management
        .get_subscription(sub_main.clone())
        .await
        .unwrap();
    let cmd_1 = after_attempt_1
        .runtime
        .active_command_id
        .clone()
        .expect("rate-limited resumable job must retain active_command_id");
    assert!(
        after_attempt_1.runtime.checkpoint.is_empty(),
        "watermark must NOT advance past unfinished large file"
    );
    assert!(after_attempt_1.runtime.paused_reason.is_none());
    let expected_due = START_TIME_MS + store::retry::COOLDOWN_MS;
    assert_eq!(after_attempt_1.runtime.next_check_at_ms, Some(expected_due));

    let run_1 = cluster
        .management
        .store
        .subscription_run_by_command(&cmd_1)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(run_1.state, "retry_wait");
    assert_eq!(run_1.finished_at_ms, None);
    assert_eq!(
        run_1.diagnostic_label.as_deref(),
        Some("plugin.rpc/resource_exhausted/retry_after_5")
    );

    let ext_1 = cluster
        .management
        .store
        .read_subscription_ext(SPACE, PROVIDER, &sub_main.item_id)
        .await
        .unwrap()
        .unwrap();
    let retry_meta = ext_1
        .resumable_retry
        .expect("SubscriptionRuntimeExt must persist ResumableRetryState");
    assert_eq!(retry_meta.command_id, cmd_1);
    assert_eq!(retry_meta.attempts, 1);
    assert_eq!(retry_meta.zero_progress_attempts, 0);
    assert_eq!(retry_meta.progress_bytes, HALF_BIG_BYTES as u64);
    assert_eq!(retry_meta.published_files, 1);
    assert_eq!(retry_meta.last_failed_attempt, 1);

    // Small sibling is already projected once with exact BLAKE3; large file's .part/.chunks survive on disk.
    verify_projected_media_exact_once(&cluster, "media-small", "work-small", &expected_small).await;
    let stages_after_1 = staging_part_and_chunk_files(&cluster.staging_dir());
    assert_eq!(
        stages_after_1.len(),
        2,
        "expected .part and .chunks for item/big to survive retry_wait, found {stages_after_1:?}"
    );

    // Before backoff expires (at +10s, after the 5s provider hold has expired so sibling can run):
    // 1) `sub_main` does NOT issue any read requests yet.
    // 2) `sub_sibling` on the SAME account is NOT blocked by `sub_main`'s `retry_wait`!
    cluster.set_now(START_TIME_MS + 10_000);
    let reads_before_early = provider_state.lock().unwrap().recorded_reads.len();
    cluster
        .management
        .check_subscription_for_test(SPACE, &sub_main.item_id)
        .await
        .unwrap();
    assert_eq!(
        provider_state.lock().unwrap().recorded_reads.len(),
        reads_before_early,
        "sub_main must not issue any new provider read before retry_wait cooldown expires"
    );

    let digest = cluster
        .management
        .status_digest(StatusDigestRequest {
            workspace_id: Some(SPACE.into()),
            active: true,
            ..Default::default()
        })
        .await
        .unwrap();
    let sibling_digest = digest
        .subscriptions
        .iter()
        .find(|s| s.subscription_id == sub_sibling.item_id)
        .expect("sibling subscription present in active digest");
    assert!(
        sibling_digest.blocked_by_subscription_id.is_none(),
        "retry_wait must not report sibling as AccountBusy: {sibling_digest:?}"
    );

    cluster
        .management
        .check_subscription_for_test(SPACE, &sub_sibling.item_id)
        .await
        .unwrap();
    let sibling_after = cluster
        .management
        .get_subscription(sub_sibling.clone())
        .await
        .unwrap();
    assert!(sibling_after.runtime.active_command_id.is_none());
    assert_eq!(sibling_after.runtime.checkpoint, b"cp-sibling-1");
    verify_projected_media_exact_once(&cluster, "media-sibling", "work-sibling", &expected_sibling)
        .await;

    // Simulate FULL host/runtime restart while `sub_main` is still in `retry_wait`.
    cluster = cluster.shutdown_for_restart(None).await;
    cluster
        .attach_demo_plugin("v1", provider_state.clone())
        .await;
    let stages_after_restart = staging_part_and_chunk_files(&cluster.staging_dir());
    assert_eq!(
        stages_after_restart, stages_after_1,
        "activate_writer -> stage_recoverable must preserve .part/.chunks across restart"
    );

    // Advance controlled clock past BOTH `next_check_at_ms` (`START + 300s`) AND
    // the restarted plugin's `ProviderWindow` closed by `sub_sibling` at `START + 10s + 300s`.
    cluster.set_now(expected_due + 10_000);
    cluster
        .management
        .check_subscription_for_test(SPACE, &sub_main.item_id)
        .await
        .unwrap();

    // Verify Attempt 2 resumed the EXACT SAME command_id from verified prefix = 1 MiB.
    let history = cluster
        .management
        .list_subscription_runs(SubscriptionHistoryRequest {
            key: Some(sub_main.clone()).into(),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(
        history.runs.len(),
        1,
        "cross-run resume must keep the exact same command_id without minting a second run"
    );
    assert_eq!(history.runs[0].command_id, cmd_1);
    assert_eq!(history.runs[0].state, "completed");
    assert!(history.runs[0].finished_at_ms.is_some());

    let job_after_2 = cluster
        .ingest
        .jobs()
        .query(&store::job_key(&cmd_1).unwrap())
        .await
        .unwrap();
    match job_after_2 {
        JobRecord::Full(snapshot) => {
            assert_eq!(snapshot.state, JobState::Completed);
            assert_eq!(snapshot.attempt, 2);
        }
        other => panic!("expected Full completed job before compaction, got {other:?}"),
    }

    let reads = provider_state.lock().unwrap().recorded_reads.clone();
    let small_reads: Vec<_> = reads
        .iter()
        .filter(|r| r.target_id == "item/small")
        .collect();
    let big_reads: Vec<_> = reads.iter().filter(|r| r.target_id == "item/big").collect();
    assert_eq!(
        small_reads.len(),
        1,
        "already-published small sibling must receive 0 reads on attempt 2: {small_reads:?}"
    );
    assert_eq!(
        big_reads.len(),
        2,
        "expected 2 reads for item/big: {big_reads:?}"
    );
    assert_eq!(big_reads[0].offset, 0);
    assert_eq!(big_reads[0].attempt, 1);
    assert_eq!(
        big_reads[1].offset, HALF_BIG_BYTES as u64,
        "attempt 2 must resume from exact verified prefix (1 MiB), NOT 0"
    );
    assert_eq!(
        big_reads[1].length,
        Some((BIG_BYTES - HALF_BIG_BYTES) as u64)
    );
    assert_eq!(big_reads[1].attempt, 2);

    // Verify final published files, exact BLAKE3, watermark, cleared runtime state, and reclaimed stages.
    verify_projected_media_exact_once(&cluster, "media-small", "work-small", &expected_small).await;
    verify_projected_media_exact_once(&cluster, "media-big", "work-big", &expected_big).await;
    let final_sub = cluster
        .management
        .get_subscription(sub_main.clone())
        .await
        .unwrap();
    assert!(final_sub.runtime.active_command_id.is_none());
    assert_eq!(final_sub.runtime.checkpoint, b"cp-batch-1");
    let final_ext = cluster
        .management
        .store
        .read_subscription_ext(SPACE, PROVIDER, &sub_main.item_id)
        .await
        .unwrap()
        .unwrap();
    assert!(final_ext.resumable_retry.is_none());
    assert!(
        staging_part_and_chunk_files(&cluster.staging_dir()).is_empty(),
        "staging .part/.chunks must be completely cleaned up after completion"
    );

    let db_url = cluster.db_url();
    let root = cluster.close_gracefully().await;
    let offline = Store::open(&db_url).await.unwrap();
    ManagementStore::check_offline(offline.connection())
        .await
        .unwrap();
    offline.close().await.unwrap();
    drop(root);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn detached_reader_cross_run_resume_with_restart() {
    let clock = Arc::new(AtomicI64::new(START_TIME_MS));
    let provider_state = Arc::new(Mutex::new(DemoProviderState::new_standard_batch()));
    let expected_small = provider_state.lock().unwrap().targets["item/small"]
        .payload
        .clone();
    let expected_big = provider_state.lock().unwrap().targets["item/big"]
        .payload
        .clone();
    {
        let mut s = provider_state.lock().unwrap();
        s.push_plan(
            "item/big",
            ReadPlan::StreamThenError {
                bytes_to_send: HALF_BIG_BYTES,
                code: ErrorCode::ResourceExhausted,
                retry_after_secs: Some(7),
                message: "detached rate limit",
            },
        );
        s.push_plan("item/big", ReadPlan::CompleteFromOffset);
    }

    let detached = DemoDetachedReader::new(provider_state.clone());
    let mut cluster = ResumeCluster::open(
        tempfile::tempdir_in("/tmp").unwrap(),
        clock.clone(),
        16 * 1024 * 1024,
        Some(detached.clone()),
    )
    .await;
    cluster
        .attach_demo_plugin("v1", provider_state.clone())
        .await;
    let account = cluster
        .create_account_with_credentials("acct-detached")
        .await;
    let sub = cluster
        .create_subscription("source/batch", Some(account), 3600)
        .await;

    cluster
        .management
        .check_subscription_for_test(SPACE, &sub.item_id)
        .await
        .unwrap();
    let cmd_1 = cluster
        .management
        .get_subscription(sub.clone())
        .await
        .unwrap()
        .runtime
        .active_command_id
        .clone()
        .expect("detached rate-limited job must retain active_command_id");
    let stages_after_1 = staging_part_and_chunk_files(&cluster.staging_dir());
    assert!(
        stages_after_1.iter().any(|n| n.ends_with(".chunks"))
            && stages_after_1.iter().any(|n| n.ends_with(".part")),
        "expected item/big .part and .chunks to survive detached retry_wait, found {stages_after_1:?}"
    );

    // Restart with a fresh DetachedFileReader bound to the same staging directory.
    let detached_after = DemoDetachedReader::new(provider_state.clone());
    cluster = cluster
        .shutdown_for_restart(Some(detached_after.clone()))
        .await;
    cluster
        .attach_demo_plugin("v1", provider_state.clone())
        .await;
    cluster.advance_ms(store::retry::COOLDOWN_MS);

    cluster
        .management
        .check_subscription_for_test(SPACE, &sub.item_id)
        .await
        .unwrap();

    let after_reads = detached_after.recorded_detached.lock().unwrap().clone();
    assert_eq!(
        after_reads.len(),
        1,
        "only item/big should read via detached reader on attempt 2: {after_reads:?}"
    );
    assert_eq!(after_reads[0].target_id, "item/big");
    assert_eq!(after_reads[0].offset, HALF_BIG_BYTES as u64);
    assert_eq!(after_reads[0].attempt, 2);

    let final_sub = cluster.management.get_subscription(sub).await.unwrap();
    assert!(final_sub.runtime.active_command_id.is_none());
    assert_eq!(final_sub.runtime.checkpoint, b"cp-batch-1");
    let run = cluster
        .management
        .store
        .subscription_run_by_command(&cmd_1)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(run.state, "completed");
    verify_projected_media_exact_once(&cluster, "media-small", "work-small", &expected_small).await;
    verify_projected_media_exact_once(&cluster, "media-big", "work-big", &expected_big).await;
    assert!(staging_part_and_chunk_files(&cluster.staging_dir()).is_empty());
    let _ = cluster.close_gracefully().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn zero_progress_cap_and_cumulative_attempt_cap_settle_and_reclaim_quota() {
    // Part A: Zero-progress cap (`MAX_RESUMABLE_ZERO_PROGRESS_ATTEMPTS == 1`) with tight staging quota.
    let clock = Arc::new(AtomicI64::new(START_TIME_MS));
    let mut init = DemoProviderState::default();
    let big = DemoTargetSpec {
        id: "item/big".into(),
        name: "big.bin".into(),
        version: "v1".into(),
        payload: deterministic_bytes(41, BIG_BYTES),
        metadata: media_metadata("work-zero-cap", "media-zero-cap", "big.bin"),
    };
    let fresh = DemoTargetSpec {
        id: "item/fresh".into(),
        name: "fresh.bin".into(),
        version: "v1".into(),
        payload: deterministic_bytes(88, BIG_BYTES),
        metadata: media_metadata("work-fresh", "media-fresh", "fresh.bin"),
    };
    init.targets.insert(big.id.clone(), big.clone());
    init.targets.insert(fresh.id.clone(), fresh.clone());
    init.batches
        .insert("source/zero".into(), (vec![big], b"cp-zero".to_vec()));
    init.batches.insert(
        "source/fresh".into(),
        (vec![fresh.clone()], b"cp-fresh".to_vec()),
    );
    // Attempt 1: 1 MiB progress -> rate limit.
    // Attempt 2: 0 new bytes -> rate limit (1st zero-progress failure -> grants 1 retry).
    // Attempt 3: 0 new bytes -> rate limit (2nd consecutive zero-progress failure -> settles & reclaims!).
    init.push_plan(
        "item/big",
        ReadPlan::StreamThenError {
            bytes_to_send: HALF_BIG_BYTES,
            code: ErrorCode::ResourceExhausted,
            retry_after_secs: Some(5),
            message: "limit 1",
        },
    );
    for msg in ["zero progress 1", "zero progress 2"] {
        init.push_plan(
            "item/big",
            ReadPlan::StreamThenError {
                bytes_to_send: 0,
                code: ErrorCode::ResourceExhausted,
                retry_after_secs: Some(5),
                message: msg,
            },
        );
    }
    let state = Arc::new(Mutex::new(init));
    // Staging budget fits ONE 2 MiB file (2.5 MiB), so a leaked 1 MiB stage would block `item/fresh` (2 MiB)!
    let mut cluster = ResumeCluster::open(
        tempfile::tempdir_in("/tmp").unwrap(),
        clock.clone(),
        BIG_BYTES as u64 + 512 * 1024,
        None,
    )
    .await;
    cluster.attach_demo_plugin("v1", state.clone()).await;
    let sub_zero = cluster.create_subscription("source/zero", None, 3600).await;
    let sub_fresh = cluster
        .create_subscription("source/fresh", None, 3600)
        .await;

    // Attempt 1 -> enters retry_wait (attempts=1, zero_progress=0).
    cluster
        .management
        .check_subscription_for_test(SPACE, &sub_zero.item_id)
        .await
        .unwrap();
    let sub_1 = cluster
        .management
        .get_subscription(sub_zero.clone())
        .await
        .unwrap();
    let cmd = sub_1.runtime.active_command_id.clone().unwrap();
    let due_2 = sub_1.runtime.next_check_at_ms.unwrap();
    assert_eq!(due_2, START_TIME_MS + store::retry::COOLDOWN_MS);
    let stages_after_1 = staging_part_and_chunk_files(&cluster.staging_dir());
    assert!(
        stages_after_1.iter().any(|n| n.ends_with(".chunks"))
            && stages_after_1.iter().any(|n| n.ends_with(".part")),
        "expected item/big .part and .chunks to survive detached retry_wait, found {stages_after_1:?}"
    );

    // Attempt 2 -> 0 new progress -> stays in retry_wait (attempts=2, zero_progress=1, 2x cooldown).
    cluster.set_now(due_2);
    cluster
        .management
        .check_subscription_for_test(SPACE, &sub_zero.item_id)
        .await
        .unwrap();
    let sub_2 = cluster
        .management
        .get_subscription(sub_zero.clone())
        .await
        .unwrap();
    assert_eq!(
        sub_2.runtime.active_command_id.as_deref(),
        Some(cmd.as_str())
    );
    let due_3 = sub_2.runtime.next_check_at_ms.unwrap();
    assert_eq!(due_3, due_2 + 2 * store::retry::COOLDOWN_MS);
    let ext_2 = cluster
        .management
        .store
        .read_subscription_ext(SPACE, PROVIDER, &sub_zero.item_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        ext_2
            .resumable_retry
            .as_ref()
            .unwrap()
            .zero_progress_attempts,
        1
    );

    // Attempt 3 -> 2nd consecutive 0-progress failure -> exceeds cap -> settles & reclaims immediately!
    cluster.set_now(due_3);
    cluster
        .management
        .check_subscription_for_test(SPACE, &sub_zero.item_id)
        .await
        .unwrap();
    let sub_3 = cluster
        .management
        .get_subscription(sub_zero.clone())
        .await
        .unwrap();
    assert!(sub_3.runtime.active_command_id.is_none());
    let run_3 = cluster
        .management
        .store
        .subscription_run_by_command(&cmd)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(run_3.state, "failed");
    assert_eq!(run_3.finished_at_ms, Some(due_3));
    let ext_3 = cluster
        .management
        .store
        .read_subscription_ext(SPACE, PROVIDER, &sub_zero.item_id)
        .await
        .unwrap()
        .unwrap();
    assert!(ext_3.resumable_retry.is_none());
    assert!(
        staging_part_and_chunk_files(&cluster.staging_dir()).is_empty(),
        "zero-progress cap exhaustion must reclaim .part/.chunks immediately"
    );

    // Prove staging quota was genuinely freed: a full 2 MiB sibling file now succeeds cleanly!
    cluster
        .management
        .check_subscription_for_test(SPACE, &sub_fresh.item_id)
        .await
        .unwrap();
    verify_projected_media_exact_once(&cluster, "media-fresh", "work-fresh", &fresh.payload).await;
    let _ = cluster.close_gracefully().await;

    // Part B: Hard cumulative attempt cap (`MAX_RESUMABLE_ATTEMPTS == 12`) even with forward progress.
    let clock = Arc::new(AtomicI64::new(START_TIME_MS));
    let cap = store::retry::MAX_RESUMABLE_ATTEMPTS as usize;
    let cap_payload = deterministic_bytes(55, (cap + 2) * BLOCK);
    let mut cap_state = DemoProviderState::default();
    let cap_spec = DemoTargetSpec {
        id: "item/cap".into(),
        name: "cap.bin".into(),
        version: "v1".into(),
        payload: cap_payload,
        metadata: media_metadata("work-cap", "media-cap", "cap.bin"),
    };
    cap_state
        .targets
        .insert(cap_spec.id.clone(), cap_spec.clone());
    cap_state
        .batches
        .insert("source/cap".into(), (vec![cap_spec], b"cp-cap".to_vec()));
    for _ in 0..cap {
        cap_state.push_plan(
            "item/cap",
            ReadPlan::StreamThenError {
                bytes_to_send: BLOCK,
                code: ErrorCode::ResourceExhausted,
                retry_after_secs: Some(5),
                message: "incremental rate limit",
            },
        );
    }
    let cap_state = Arc::new(Mutex::new(cap_state));
    let mut cluster = ResumeCluster::open(
        tempfile::tempdir_in("/tmp").unwrap(),
        clock.clone(),
        16 * 1024 * 1024,
        None,
    )
    .await;
    cluster.attach_demo_plugin("v1", cap_state.clone()).await;
    let sub_cap = cluster.create_subscription("source/cap", None, 3600).await;

    let mut retained_cmd = None;
    for attempt in 1..=cap {
        cluster
            .management
            .check_subscription_for_test(SPACE, &sub_cap.item_id)
            .await
            .unwrap();
        let entry = cluster
            .management
            .get_subscription(sub_cap.clone())
            .await
            .unwrap();
        if attempt < cap {
            let cmd = entry
                .runtime
                .active_command_id
                .clone()
                .expect("attempts before cap must retain command");
            match &retained_cmd {
                None => retained_cmd = Some(cmd),
                Some(prev) => assert_eq!(*prev, cmd),
            }
            let next_due = entry.runtime.next_check_at_ms.unwrap();
            cluster.set_now(next_due);
        } else {
            assert!(
                entry.runtime.active_command_id.is_none(),
                "attempt {cap} must hit MAX_RESUMABLE_ATTEMPTS and settle permanently"
            );
            assert!(
                staging_part_and_chunk_files(&cluster.staging_dir()).is_empty(),
                "cumulative cap exhaustion must reclaim .part/.chunks immediately"
            );
        }
    }
    let reads = cap_state.lock().unwrap().recorded_reads.clone();
    assert_eq!(reads.len(), cap);
    for (idx, read) in reads.iter().enumerate() {
        assert_eq!(read.offset, (idx * BLOCK) as u64);
        assert_eq!(read.attempt, (idx + 1) as u64);
    }
    let _ = cluster.close_gracefully().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn source_changed_fails_closed_and_corrupted_prefix_truncates_and_recovers() {
    // Part A: Version/size change before attempt 2 fails closed (never splices) and reclaims stages.
    let clock = Arc::new(AtomicI64::new(START_TIME_MS));
    let state = Arc::new(Mutex::new(DemoProviderState::new_standard_batch()));
    state.lock().unwrap().push_plan(
        "item/big",
        ReadPlan::StreamThenError {
            bytes_to_send: HALF_BIG_BYTES,
            code: ErrorCode::ResourceExhausted,
            retry_after_secs: Some(5),
            message: "rate limit before version change",
        },
    );
    let mut cluster = ResumeCluster::open(
        tempfile::tempdir_in("/tmp").unwrap(),
        clock.clone(),
        16 * 1024 * 1024,
        None,
    )
    .await;
    cluster.attach_demo_plugin("v1", state.clone()).await;
    let sub = cluster
        .create_subscription("source/batch", None, 3600)
        .await;

    cluster
        .management
        .check_subscription_for_test(SPACE, &sub.item_id)
        .await
        .unwrap();
    let entry_1 = cluster
        .management
        .get_subscription(sub.clone())
        .await
        .unwrap();
    let cmd_1 = entry_1.runtime.active_command_id.clone().unwrap();
    let stages_after_1 = staging_part_and_chunk_files(&cluster.staging_dir());
    assert!(
        stages_after_1.iter().any(|n| n.ends_with(".chunks"))
            && stages_after_1.iter().any(|n| n.ends_with(".part")),
        "expected item/big .part and .chunks to survive detached retry_wait, found {stages_after_1:?}"
    );

    // Mutate target version & size on the provider before attempt 2.
    {
        let mut guard = state.lock().unwrap();
        let target = guard.targets.get_mut("item/big").unwrap();
        target.version = "v2-mutated".into();
        target.payload = deterministic_bytes(99, BIG_BYTES + BLOCK);
    }
    cluster.set_now(entry_1.runtime.next_check_at_ms.unwrap());
    cluster
        .management
        .check_subscription_for_test(SPACE, &sub.item_id)
        .await
        .unwrap();

    let entry_2 = cluster
        .management
        .get_subscription(sub.clone())
        .await
        .unwrap();
    assert!(
        entry_2.runtime.active_command_id.is_none(),
        "SourceChanged must fail closed and settle permanently"
    );
    let run = cluster
        .management
        .store
        .subscription_run_by_command(&cmd_1)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(run.state, "failed");
    assert!(run.finished_at_ms.is_some());
    assert!(
        staging_part_and_chunk_files(&cluster.staging_dir()).is_empty(),
        "SourceChanged settlement must reclaim .part/.chunks immediately"
    );
    // Provider must NEVER have been asked to Read `item/big` on attempt 2 (Describe failed closed!).
    let big_reads: Vec<_> = state
        .lock()
        .unwrap()
        .recorded_reads
        .iter()
        .filter(|r| r.target_id == "item/big")
        .cloned()
        .collect();
    assert_eq!(
        big_reads.len(),
        1,
        "SourceChanged must abort before Read so bytes are never spliced: {big_reads:?}"
    );
    let _ = cluster.close_gracefully().await;

    // Part B: Corrupted prefix block on disk truncates cleanly to last valid 256 KiB block and completes.
    let clock = Arc::new(AtomicI64::new(START_TIME_MS));
    let state = Arc::new(Mutex::new(DemoProviderState::new_standard_batch()));
    let expected_big = state.lock().unwrap().targets["item/big"].payload.clone();
    {
        let mut guard = state.lock().unwrap();
        guard.push_plan(
            "item/big",
            ReadPlan::StreamThenError {
                bytes_to_send: HALF_BIG_BYTES, // 4 blocks = 1 MiB
                code: ErrorCode::ResourceExhausted,
                retry_after_secs: Some(5),
                message: "rate limit before disk corruption",
            },
        );
        guard.push_plan("item/big", ReadPlan::CompleteFromOffset);
    }
    let mut cluster = ResumeCluster::open(
        tempfile::tempdir_in("/tmp").unwrap(),
        clock.clone(),
        16 * 1024 * 1024,
        None,
    )
    .await;
    cluster.attach_demo_plugin("v1", state.clone()).await;
    let sub = cluster
        .create_subscription("source/batch", None, 3600)
        .await;

    cluster
        .management
        .check_subscription_for_test(SPACE, &sub.item_id)
        .await
        .unwrap();
    let entry_1 = cluster
        .management
        .get_subscription(sub.clone())
        .await
        .unwrap();
    let cmd_1 = entry_1.runtime.active_command_id.clone().unwrap();

    // Corrupt a byte inside block 2 (offset 2 * BLOCK + 42), leaving blocks 0 and 1 (512 KiB) intact.
    let part_file = staging_part_and_chunk_files(&cluster.staging_dir())
        .into_iter()
        .find(|n| n.ends_with(".part"))
        .expect("expected .part stage file");
    let part_path = cluster.staging_dir().join(&part_file);
    {
        let mut f = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&part_path)
            .unwrap();
        f.seek(SeekFrom::Start((2 * BLOCK + 42) as u64)).unwrap();
        f.write_all(&[0xFF]).unwrap();
        f.sync_all().unwrap();
    }

    cluster.set_now(entry_1.runtime.next_check_at_ms.unwrap());
    cluster
        .management
        .check_subscription_for_test(SPACE, &sub.item_id)
        .await
        .unwrap();

    let big_reads: Vec<_> = state
        .lock()
        .unwrap()
        .recorded_reads
        .iter()
        .filter(|r| r.target_id == "item/big")
        .cloned()
        .collect();
    assert_eq!(big_reads.len(), 2);
    assert_eq!(
        big_reads[1].offset,
        (2 * BLOCK) as u64,
        "corrupted block 2 must truncate back to last valid verified 256 KiB boundary (512 KiB)"
    );
    let run = cluster
        .management
        .store
        .subscription_run_by_command(&cmd_1)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(run.state, "completed");
    verify_projected_media_exact_once(&cluster, "media-big", "work-big", &expected_big).await;
    assert!(staging_part_and_chunk_files(&cluster.staging_dir()).is_empty());
    let _ = cluster.close_gracefully().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn true_capacity_failure_without_retry_after_settles_and_reclaims_immediately() {
    let clock = Arc::new(AtomicI64::new(START_TIME_MS));
    let state = Arc::new(Mutex::new(DemoProviderState::new_standard_batch()));
    state.lock().unwrap().push_plan(
        "item/big",
        ReadPlan::StreamThenError {
            bytes_to_send: HALF_BIG_BYTES,
            code: ErrorCode::ResourceExhausted,
            retry_after_secs: None, // True capacity error: NO retry-after!
            message: "storage quota exceeded",
        },
    );
    let mut cluster = ResumeCluster::open(
        tempfile::tempdir_in("/tmp").unwrap(),
        clock.clone(),
        16 * 1024 * 1024,
        None,
    )
    .await;
    cluster.attach_demo_plugin("v1", state.clone()).await;
    let sub = cluster
        .create_subscription("source/batch", None, 3600)
        .await;

    cluster
        .management
        .check_subscription_for_test(SPACE, &sub.item_id)
        .await
        .unwrap();

    let entry = cluster
        .management
        .get_subscription(sub.clone())
        .await
        .unwrap();
    assert!(
        entry.runtime.active_command_id.is_none(),
        "true capacity failure without retry-after must NOT enter retry_wait"
    );
    assert_eq!(
        entry.runtime.next_check_at_ms,
        Some(START_TIME_MS + 3_600_000)
    );
    let history = cluster
        .management
        .list_subscription_runs(SubscriptionHistoryRequest {
            key: Some(sub.clone()).into(),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(history.runs.len(), 1);
    assert_eq!(history.runs[0].state, "failed");
    assert!(history.runs[0].finished_at_ms.is_some());
    assert!(
        staging_part_and_chunk_files(&cluster.staging_dir()).is_empty(),
        "true capacity failure must reclaim .part/.chunks immediately"
    );
    let _ = cluster.close_gracefully().await;
}

async fn enter_retry_wait(
    cluster: &ResumeCluster,
    state: &Arc<Mutex<DemoProviderState>>,
    sub: &SubscriptionKey,
) -> (String, i64) {
    state.lock().unwrap().push_plan(
        "item/big",
        ReadPlan::StreamThenError {
            bytes_to_send: HALF_BIG_BYTES,
            code: ErrorCode::ResourceExhausted,
            retry_after_secs: Some(5),
            message: "rate limit",
        },
    );
    cluster
        .management
        .check_subscription_for_test(SPACE, &sub.item_id)
        .await
        .unwrap();
    let entry = cluster
        .management
        .get_subscription(sub.clone())
        .await
        .unwrap();
    let cmd = entry
        .runtime
        .active_command_id
        .clone()
        .expect("expected active retry_wait command");
    let due = entry.runtime.next_check_at_ms.unwrap();
    let stages_after_1 = staging_part_and_chunk_files(&cluster.staging_dir());
    assert!(
        stages_after_1.iter().any(|n| n.ends_with(".chunks"))
            && stages_after_1.iter().any(|n| n.ends_with(".part")),
        "expected item/big .part and .chunks to survive detached retry_wait, found {stages_after_1:?}"
    );
    (cmd, due)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn disable_cancel_config_edit_plugin_upgrade_and_run_now_while_in_retry_wait() {
    // Subcase A: SetSubscriptionEnabled(false) abandons retry_wait and reclaims immediately.
    {
        let clock = Arc::new(AtomicI64::new(START_TIME_MS));
        let state = Arc::new(Mutex::new(DemoProviderState::new_standard_batch()));
        let mut cluster = ResumeCluster::open(
            tempfile::tempdir_in("/tmp").unwrap(),
            clock,
            16 * 1024 * 1024,
            None,
        )
        .await;
        cluster.attach_demo_plugin("v1", state.clone()).await;
        let sub = cluster
            .create_subscription("source/batch", None, 3600)
            .await;
        let (cmd, _) = enter_retry_wait(&cluster, &state, &sub).await;

        let disabled = cluster
            .management
            .set_subscription_enabled(SetSubscriptionEnabledRequest {
                command_id: id(),
                key: Some(sub.clone()).into(),
                enabled: false,
                ..Default::default()
            })
            .await
            .unwrap();
        assert!(disabled.runtime.active_command_id.is_none());
        assert!(disabled.runtime.checkpoint.is_empty());
        let run = cluster
            .management
            .store
            .subscription_run_by_command(&cmd)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(run.state, "failed");
        assert!(run.finished_at_ms.is_some());
        assert!(staging_part_and_chunk_files(&cluster.staging_dir()).is_empty());
        let _ = cluster.close_gracefully().await;
    }

    // Subcase B: CancelJob while in retry_wait cancels ingest, settles run, and reclaims stages.
    {
        let clock = Arc::new(AtomicI64::new(START_TIME_MS));
        let state = Arc::new(Mutex::new(DemoProviderState::new_standard_batch()));
        let mut cluster = ResumeCluster::open(
            tempfile::tempdir_in("/tmp").unwrap(),
            clock,
            16 * 1024 * 1024,
            None,
        )
        .await;
        cluster.attach_demo_plugin("v1", state.clone()).await;
        let sub = cluster
            .create_subscription("source/batch", None, 3600)
            .await;
        let (cmd, _) = enter_retry_wait(&cluster, &state, &sub).await;

        let cancelled = cluster.management.cancel(&cmd).await.unwrap();
        assert_eq!(cancelled.state, "cancelled");
        let after = cluster
            .management
            .get_subscription(sub.clone())
            .await
            .unwrap();
        assert!(after.runtime.active_command_id.is_none());
        let run = cluster
            .management
            .store
            .subscription_run_by_command(&cmd)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(run.state, "cancelled");
        assert!(run.finished_at_ms.is_some());
        assert!(staging_part_and_chunk_files(&cluster.staging_dir()).is_empty());
        let _ = cluster.close_gracefully().await;
    }

    // Subcase C: Editing security-critical config (account_ref) abandons retry_wait immediately.
    {
        let clock = Arc::new(AtomicI64::new(START_TIME_MS));
        let state = Arc::new(Mutex::new(DemoProviderState::new_standard_batch()));
        let mut cluster = ResumeCluster::open(
            tempfile::tempdir_in("/tmp").unwrap(),
            clock,
            16 * 1024 * 1024,
            None,
        )
        .await;
        cluster.attach_demo_plugin("v1", state.clone()).await;
        let acct_a = cluster.create_account_with_credentials("acct-a").await;
        let acct_b = cluster.create_account_with_credentials("acct-b").await;
        let sub = cluster
            .create_subscription("source/batch", Some(acct_a), 3600)
            .await;
        let (cmd, _) = enter_retry_wait(&cluster, &state, &sub).await;

        let entry = cluster
            .management
            .get_subscription(sub.clone())
            .await
            .unwrap();
        let mut draft: SubscriptionDraft = serde_json::from_slice(&entry.draft_json).unwrap();
        draft.config.account_ref = Some(acct_b);
        let updated = cluster
            .management
            .update_subscription(UpdateSubscriptionRequest {
                command_id: id(),
                key: Some(sub.clone()).into(),
                config_json: serde_json::to_vec(&draft.config).unwrap(),
                expected_revision: entry.revision,
                ..Default::default()
            })
            .await
            .unwrap();
        assert!(updated.runtime.active_command_id.is_none());
        let run = cluster
            .management
            .store
            .subscription_run_by_command(&cmd)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(run.state, "failed");
        assert!(run.finished_at_ms.is_some());
        assert!(staging_part_and_chunk_files(&cluster.staging_dir()).is_empty());
        let _ = cluster.close_gracefully().await;
    }

    // Subcase D: Plugin artifact upgrade (v1 -> v2) abandons retry_wait and reclaims stages.
    {
        let clock = Arc::new(AtomicI64::new(START_TIME_MS));
        let state = Arc::new(Mutex::new(DemoProviderState::new_standard_batch()));
        let mut cluster = ResumeCluster::open(
            tempfile::tempdir_in("/tmp").unwrap(),
            clock,
            16 * 1024 * 1024,
            None,
        )
        .await;
        cluster.attach_demo_plugin("v1", state.clone()).await;
        let sub = cluster
            .create_subscription("source/batch", None, 3600)
            .await;
        let (cmd, _) = enter_retry_wait(&cluster, &state, &sub).await;

        // Replace registered plugin artifact v1 -> v2.
        cluster.management.remove_plugin(PROVIDER).await.unwrap();
        cluster.attach_demo_plugin("v2", state.clone()).await;
        cluster
            .management
            .check_subscription_for_test(SPACE, &sub.item_id)
            .await
            .unwrap();

        let after = cluster
            .management
            .get_subscription(sub.clone())
            .await
            .unwrap();
        assert!(after.runtime.active_command_id.is_none());
        let run = cluster
            .management
            .store
            .subscription_run_by_command(&cmd)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(run.state, "failed");
        assert!(run.finished_at_ms.is_some());
        assert!(staging_part_and_chunk_files(&cluster.staging_dir()).is_empty());
        let _ = cluster.close_gracefully().await;
    }

    // Subcase E: RunSubscriptionNow respects provider hold, then resumes SAME command_id once hold expires.
    {
        let clock = Arc::new(AtomicI64::new(START_TIME_MS));
        let state = Arc::new(Mutex::new(DemoProviderState::new_standard_batch()));
        let expected_big = state.lock().unwrap().targets["item/big"].payload.clone();
        let mut cluster = ResumeCluster::open(
            tempfile::tempdir_in("/tmp").unwrap(),
            clock.clone(),
            16 * 1024 * 1024,
            None,
        )
        .await;
        cluster.attach_demo_plugin("v1", state.clone()).await;
        let account = cluster.create_account_with_credentials("acct-manual").await;
        let sub = cluster
            .create_subscription("source/batch", Some(account), 3600)
            .await;
        let (cmd, _) = enter_retry_wait(&cluster, &state, &sub).await;
        let item = cluster
            .management
            .store
            .library(SPACE)
            .unwrap()
            .catalog()
            .subscription(sub.item_id.clone())
            .await
            .unwrap();

        // At +2s (while 5s server retry-after hold is STILL active): RunSubscriptionNow MUST defer.
        cluster.set_now(START_TIME_MS + 2_000);
        let held = cluster
            .management
            .store
            .manual_attempt(
                &RunSubscriptionNowRequest {
                    key: Some(sub.clone()).into(),
                    command_id: id(),
                    expected_revision: item.revision,
                    ..Default::default()
                },
                &item,
                "v1",
                false,
            )
            .await
            .unwrap();
        assert_eq!(held.status, "deferred");
        assert_eq!(held.reason, "retry_after");
        assert_eq!(held.basis, "provider");
        assert_eq!(held.earliest_at_ms, Some(START_TIME_MS + 5_000));
        assert_eq!(held.blocking_run_command_id.as_deref(), Some(cmd.as_str()));

        // At +6s (after 5s server hold expired, while 5-min automatic cooldown is still pending):
        // RunSubscriptionNow resumes the EXACT SAME retained command_id!
        cluster.set_now(START_TIME_MS + 6_000);
        state
            .lock()
            .unwrap()
            .push_plan("item/big", ReadPlan::CompleteFromOffset);
        let resumed = cluster
            .management
            .store
            .manual_attempt(
                &RunSubscriptionNowRequest {
                    key: Some(sub.clone()).into(),
                    command_id: id(),
                    expected_revision: item.revision,
                    ..Default::default()
                },
                &item,
                "v1",
                false,
            )
            .await
            .unwrap();
        assert_eq!(resumed.status, "reused");
        assert_eq!(resumed.reason, "retry_wait_resumed");
        assert_eq!(resumed.run_command_id, cmd);

        cluster
            .management
            .check_subscription_for_test(SPACE, &sub.item_id)
            .await
            .unwrap();
        let big_reads: Vec<_> = state
            .lock()
            .unwrap()
            .recorded_reads
            .iter()
            .filter(|r| r.target_id == "item/big")
            .cloned()
            .collect();
        assert_eq!(big_reads.len(), 2);
        assert_eq!(big_reads[1].offset, HALF_BIG_BYTES as u64);
        verify_projected_media_exact_once(&cluster, "media-big", "work-big", &expected_big).await;
        let _ = cluster.close_gracefully().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn drain_and_rolling_handoff_while_in_retry_wait_completes_immediately_and_resumes_after_restart()
 {
    let clock = Arc::new(AtomicI64::new(START_TIME_MS));
    let state = Arc::new(Mutex::new(DemoProviderState::new_standard_batch()));
    let expected_big = state.lock().unwrap().targets["item/big"].payload.clone();
    {
        let mut guard = state.lock().unwrap();
        guard.push_plan(
            "item/big",
            ReadPlan::StreamThenError {
                bytes_to_send: HALF_BIG_BYTES,
                code: ErrorCode::ResourceExhausted,
                retry_after_secs: Some(5),
                message: "rate limit before drain",
            },
        );
        guard.push_plan("item/big", ReadPlan::CompleteFromOffset);
    }

    let mut cluster = ResumeCluster::open(
        tempfile::tempdir_in("/tmp").unwrap(),
        clock.clone(),
        16 * 1024 * 1024,
        None,
    )
    .await;
    cluster.attach_demo_plugin("v1", state.clone()).await;
    let sub = cluster
        .create_subscription("source/batch", None, 3600)
        .await;

    // Start the real background scheduler and wait for Attempt 1 to commit `retry_wait`
    // BEFORE reading the subscription entry's `next_check_at_ms` (avoiding cross-snapshot races).
    cluster.management.start_scheduler(SPACE);
    let cmd_1 = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let history = cluster
                .management
                .list_subscription_runs(SubscriptionHistoryRequest {
                    key: Some(sub.clone()).into(),
                    ..Default::default()
                })
                .await
                .unwrap();
            if let Some(run) = history.runs.iter().find(|r| r.state == "retry_wait") {
                return run.command_id.clone();
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("scheduler must move attempt 1 into retry_wait");
    let entry_at_wait = cluster
        .management
        .get_subscription(sub.clone())
        .await
        .unwrap();
    assert_eq!(
        entry_at_wait.runtime.active_command_id.as_deref(),
        Some(cmd_1.as_str())
    );
    let due_2 = entry_at_wait
        .runtime
        .next_check_at_ms
        .expect("committed retry_wait must expose a durable next_check_at_ms");

    // 1. Drain counts must report 0 active transfers while in retry_wait.
    let counts = cluster
        .management
        .store
        .drain_counts_detailed()
        .await
        .unwrap();
    assert_eq!(
        counts.active, 0,
        "retry_wait must not count as active drain work: {counts:?}"
    );
    assert_eq!(counts.queued, 0);
    assert_eq!(counts.running_ingest_jobs, 0);

    // 2. begin_drain must immediately report ready == true (0 active transfers blocked).
    let drain = cluster.management.begin_drain(5_000).await.unwrap();
    assert!(
        drain.ready,
        "begin_drain must be immediately ready while in retry_wait: {drain:?}"
    );
    assert_eq!(drain.active, 0);
    assert_eq!(drain.queued, 0);
    cluster.management.resume_drain(drain.token).await.unwrap();

    // 3. prepare_handoff must quiesce cleanly with 0 active detached transfers.
    let handoff = cluster.management.prepare_handoff(5_000).await.unwrap();
    assert!(
        handoff.drained_cleanly,
        "prepare_handoff must drain cleanly while in retry_wait: {handoff:?}"
    );
    assert_eq!(handoff.active_detached_transfers, 0);

    // 4. Restart onto a brand-new Management + IngestRuntime instance, advance clock,
    //    and verify the background scheduler automatically resumes `cmd_1` from offset 1 MiB.
    cluster = cluster.shutdown_for_restart(None).await;
    cluster.attach_demo_plugin("v1", state.clone()).await;
    cluster.set_now(due_2);
    cluster.management.start_scheduler(SPACE);

    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let entry = cluster
                .management
                .get_subscription(sub.clone())
                .await
                .unwrap();
            if entry.runtime.active_command_id.is_none()
                && entry.runtime.checkpoint == b"cp-batch-1"
            {
                return;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("restarted scheduler must resume retained job to completion");

    let run = cluster
        .management
        .store
        .subscription_run_by_command(&cmd_1)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(run.state, "completed");
    let big_reads: Vec<_> = state
        .lock()
        .unwrap()
        .recorded_reads
        .iter()
        .filter(|r| r.target_id == "item/big")
        .cloned()
        .collect();
    assert_eq!(big_reads.len(), 2);
    assert_eq!(big_reads[1].offset, HALF_BIG_BYTES as u64);
    verify_projected_media_exact_once(&cluster, "media-big", "work-big", &expected_big).await;
    assert!(staging_part_and_chunk_files(&cluster.staging_dir()).is_empty());
    let _ = cluster.close_gracefully().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn p0_1_removed_plugin_while_in_retry_wait_abandons_and_reclaims_stages() {
    let clock = Arc::new(AtomicI64::new(START_TIME_MS));
    let state = Arc::new(Mutex::new(DemoProviderState::new_standard_batch()));
    let mut cluster = ResumeCluster::open(
        tempfile::tempdir_in("/tmp").unwrap(),
        clock.clone(),
        BIG_BYTES as u64 + 512 * 1024,
        None,
    )
    .await;
    cluster.attach_demo_plugin("v1", state.clone()).await;
    let sub = cluster
        .create_subscription("source/batch", None, 3600)
        .await;
    let (cmd, due) = enter_retry_wait(&cluster, &state, &sub).await;

    // Permanently remove the plugin while the job is retained in `retry_wait`.
    cluster.management.remove_plugin(PROVIDER).await.unwrap();

    // Checking the subscription (even while due time is still in the future) must treat
    // the removed plugin as incompatible, abandon cleanly, and reclaim staging immediately.
    cluster
        .management
        .check_subscription_for_test(SPACE, &sub.item_id)
        .await
        .unwrap();

    let after = cluster
        .management
        .get_subscription(sub.clone())
        .await
        .unwrap();
    assert!(
        after.runtime.active_command_id.is_none(),
        "removed plugin must abandon retry_wait rather than holding quota indefinitely"
    );
    let run = cluster
        .management
        .store
        .subscription_run_by_command(&cmd)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(run.state, "failed");
    assert!(run.finished_at_ms.is_some());
    let ext = cluster
        .management
        .store
        .read_subscription_ext(SPACE, PROVIDER, &sub.item_id)
        .await
        .unwrap()
        .unwrap();
    assert!(ext.resumable_retry.is_none());
    assert!(ext.active_run_config.is_none());
    assert!(
        staging_part_and_chunk_files(&cluster.staging_dir()).is_empty(),
        "abandoning removed-plugin retry_wait must reclaim .part/.chunks immediately"
    );

    // Also prove abandonment works when clock is already past `due` at removal time.
    cluster.set_now(due);
    cluster.attach_demo_plugin("v1", state.clone()).await;
    let (cmd_2, due_2) = enter_retry_wait(&cluster, &state, &sub).await;
    cluster.management.remove_plugin(PROVIDER).await.unwrap();
    cluster.set_now(due_2);
    cluster
        .management
        .check_subscription_for_test(SPACE, &sub.item_id)
        .await
        .unwrap();
    let after_2 = cluster.management.get_subscription(sub).await.unwrap();
    assert!(after_2.runtime.active_command_id.is_none());
    let run_2 = cluster
        .management
        .store
        .subscription_run_by_command(&cmd_2)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(run_2.state, "failed");
    assert!(run_2.finished_at_ms.is_some());
    assert!(staging_part_and_chunk_files(&cluster.staging_dir()).is_empty());

    let db_url = cluster.db_url();
    let root = cluster.close_gracefully().await;
    let offline = Store::open(&db_url).await.unwrap();
    ManagementStore::check_offline(offline.connection())
        .await
        .unwrap();
    offline.close().await.unwrap();
    drop(root);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn p1_1_crash_after_retry_attempt_failed_settles_without_redispatching() {
    use sea_orm::{ActiveModelTrait, EntityTrait, IntoActiveModel, Set};

    // Part A: Crash AFTER attempt 2 durably failed with non-retryable true capacity error
    // (no retry-after), BEFORE `finish_subscription` ran. Restart must settle & reclaim
    // without dispatching attempt 3!
    {
        let clock = Arc::new(AtomicI64::new(START_TIME_MS));
        let state = Arc::new(Mutex::new(DemoProviderState::new_standard_batch()));
        let mut cluster = ResumeCluster::open(
            tempfile::tempdir_in("/tmp").unwrap(),
            clock.clone(),
            16 * 1024 * 1024,
            None,
        )
        .await;
        cluster.attach_demo_plugin("v1", state.clone()).await;
        let sub = cluster
            .create_subscription("source/batch", None, 3600)
            .await;
        let (cmd, due_2) = enter_retry_wait(&cluster, &state, &sub).await;

        cluster.set_now(due_2);
        let item = cluster
            .management
            .store
            .library(SPACE)
            .unwrap()
            .catalog()
            .subscription(sub.item_id.clone())
            .await
            .unwrap();
        let run_1 = cluster
            .management
            .store
            .subscription_run_by_command(&cmd)
            .await
            .unwrap()
            .unwrap();
        let retrying = cluster
            .management
            .store
            .resume_resumable_retry(&item, &run_1, due_2, storage::RunKind::Exclusive, None)
            .await
            .unwrap()
            .expect("retry_wait -> retrying transition must succeed");
        assert_eq!(retrying.state, "retrying");

        state.lock().unwrap().push_plan(
            "item/big",
            ReadPlan::StreamThenError {
                bytes_to_send: 0,
                code: ErrorCode::ResourceExhausted,
                retry_after_secs: None,
                message: "quota exhausted on attempt 2",
            },
        );
        let plugin = cluster
            .management
            .ensure_healthy_plugin(PROVIDER)
            .await
            .unwrap();
        let key = store::job_key(&cmd).unwrap();
        let handle = cluster
            .ingest
            .start_resumable(
                &key,
                plugin,
                Arc::new(|_attempt, _stop| Box::pin(async { Ok(b"{}".to_vec()) })),
                crate::recently_deleted::SUBSCRIBED_MEMBER_EXCLUSION,
            )
            .await
            .unwrap();
        let attempt_2_err = handle.wait().await.unwrap_err();
        assert!(attempt_2_err.is_provider_failure());
        cluster
            .management
            .store
            .set_job_diagnostic(&cmd, Some("plugin.rpc/resource_exhausted"))
            .await
            .unwrap();

        match cluster.ingest.jobs().query(&key).await.unwrap() {
            JobRecord::Full(job) => {
                assert_eq!(job.state, JobState::Failed);
                assert_eq!(job.attempt, 2);
            }
            other => panic!("expected failed full job at attempt 2, got {other:?}"),
        }

        cluster = cluster.shutdown_for_restart(None).await;
        cluster.attach_demo_plugin("v1", state.clone()).await;
        let reads_before_recovery = state.lock().unwrap().recorded_reads.len();

        cluster
            .management
            .check_subscription_for_test(SPACE, &sub.item_id)
            .await
            .unwrap();

        assert_eq!(
            state.lock().unwrap().recorded_reads.len(),
            reads_before_recovery,
            "post-crash failed attempt 2 must settle without dispatching attempt 3"
        );
        let after = cluster
            .management
            .get_subscription(sub.clone())
            .await
            .unwrap();
        assert!(
            after.runtime.active_command_id.is_none(),
            "non-retryable crashed attempt 2 must settle permanently"
        );
        let settled_run = cluster
            .management
            .store
            .subscription_run_by_command(&cmd)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(settled_run.state, "failed");
        assert!(settled_run.finished_at_ms.is_some());
        assert!(
            staging_part_and_chunk_files(&cluster.staging_dir()).is_empty(),
            "settled non-retryable crashed attempt 2 must reclaim staging immediately"
        );
        let _ = cluster.close_gracefully().await;
    }

    // Part B: Crash AFTER attempt 2 durably failed with rate limit + retry-after: 15 (0 new bytes)
    // BEFORE `finish_subscription`. Restart must account attempt 2 (attempts=2, zero_progress=1,
    // last_failed_attempt=2, 2x cooldown) WITHOUT dispatching attempt 3!
    {
        let clock = Arc::new(AtomicI64::new(START_TIME_MS));
        let state = Arc::new(Mutex::new(DemoProviderState::new_standard_batch()));
        let mut cluster = ResumeCluster::open(
            tempfile::tempdir_in("/tmp").unwrap(),
            clock.clone(),
            16 * 1024 * 1024,
            None,
        )
        .await;
        cluster.attach_demo_plugin("v1", state.clone()).await;
        let sub = cluster
            .create_subscription("source/batch", None, 3600)
            .await;
        let (cmd, due_2) = enter_retry_wait(&cluster, &state, &sub).await;

        cluster.set_now(due_2);
        let item = cluster
            .management
            .store
            .library(SPACE)
            .unwrap()
            .catalog()
            .subscription(sub.item_id.clone())
            .await
            .unwrap();
        let run_1 = cluster
            .management
            .store
            .subscription_run_by_command(&cmd)
            .await
            .unwrap()
            .unwrap();
        let _ = cluster
            .management
            .store
            .resume_resumable_retry(&item, &run_1, due_2, storage::RunKind::Exclusive, None)
            .await
            .unwrap()
            .unwrap();

        state.lock().unwrap().push_plan(
            "item/big",
            ReadPlan::StreamThenError {
                bytes_to_send: 0,
                code: ErrorCode::ResourceExhausted,
                retry_after_secs: Some(15),
                message: "rate limit on attempt 2 before crash",
            },
        );
        let plugin = cluster
            .management
            .ensure_healthy_plugin(PROVIDER)
            .await
            .unwrap();
        let key = store::job_key(&cmd).unwrap();
        let handle = cluster
            .ingest
            .start_resumable(
                &key,
                plugin,
                Arc::new(|_attempt, _stop| Box::pin(async { Ok(b"{}".to_vec()) })),
                crate::recently_deleted::SUBSCRIBED_MEMBER_EXCLUSION,
            )
            .await
            .unwrap();
        assert!(handle.wait().await.is_err());
        let run_row = runs::Entity::find_by_id(&cmd)
            .one(&cluster.management.store.connection)
            .await
            .unwrap()
            .unwrap();
        let mut active_run = run_row.into_active_model();
        active_run.diagnostic_label =
            Set(Some("plugin.rpc/resource_exhausted/retry_after_15".into()));
        active_run
            .update(&cluster.management.store.connection)
            .await
            .unwrap();
        cluster
            .management
            .store
            .set_job_diagnostic(&cmd, Some("plugin.rpc/resource_exhausted/retry_after_15"))
            .await
            .unwrap();

        cluster = cluster.shutdown_for_restart(None).await;
        cluster.attach_demo_plugin("v1", state.clone()).await;
        let reads_before_recovery = state.lock().unwrap().recorded_reads.len();

        cluster
            .management
            .check_subscription_for_test(SPACE, &sub.item_id)
            .await
            .unwrap();

        assert_eq!(
            state.lock().unwrap().recorded_reads.len(),
            reads_before_recovery,
            "crashed rate-limited attempt 2 must settle into backoff without dispatching attempt 3"
        );
        let after = cluster
            .management
            .get_subscription(sub.clone())
            .await
            .unwrap();
        assert_eq!(
            after.runtime.active_command_id.as_deref(),
            Some(cmd.as_str())
        );
        assert_eq!(
            after.runtime.next_check_at_ms,
            Some(due_2 + 2 * store::retry::COOLDOWN_MS)
        );
        let ext = cluster
            .management
            .store
            .read_subscription_ext(SPACE, PROVIDER, &sub.item_id)
            .await
            .unwrap()
            .unwrap();
        let meta = ext
            .resumable_retry
            .expect("settled rate-limited attempt 2 must update resumable_retry");
        assert_eq!(meta.attempts, 2);
        assert_eq!(meta.zero_progress_attempts, 1);
        assert_eq!(meta.last_failed_attempt, 2);
        assert_eq!(meta.provider_wait_until_ms, Some(due_2 + 15_000));
        let _ = cluster.close_gracefully().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn p1_2_credential_pause_preserves_resumable_retry_caps_across_auth_refresh() {
    let clock = Arc::new(AtomicI64::new(START_TIME_MS));
    let mut init = DemoProviderState::default();
    let big = DemoTargetSpec {
        id: "item/big".into(),
        name: "big.bin".into(),
        version: "v1".into(),
        payload: deterministic_bytes(61, BIG_BYTES),
        metadata: media_metadata("work-auth-cap", "media-auth-cap", "big.bin"),
    };
    init.targets.insert(big.id.clone(), big.clone());
    init.batches
        .insert("source/auth".into(), (vec![big], b"cp-auth".to_vec()));
    init.push_plan(
        "item/big",
        ReadPlan::StreamThenError {
            bytes_to_send: HALF_BIG_BYTES,
            code: ErrorCode::ResourceExhausted,
            retry_after_secs: Some(5),
            message: "limit 1",
        },
    );
    init.push_plan(
        "item/big",
        ReadPlan::StreamThenError {
            bytes_to_send: 0,
            code: ErrorCode::Unauthenticated,
            retry_after_secs: None,
            message: "session expired 1",
        },
    );
    init.push_plan(
        "item/big",
        ReadPlan::StreamThenError {
            bytes_to_send: 0,
            code: ErrorCode::ResourceExhausted,
            retry_after_secs: Some(5),
            message: "zero progress 1",
        },
    );
    init.push_plan(
        "item/big",
        ReadPlan::StreamThenError {
            bytes_to_send: 0,
            code: ErrorCode::Unauthenticated,
            retry_after_secs: None,
            message: "session expired 2",
        },
    );
    init.push_plan(
        "item/big",
        ReadPlan::StreamThenError {
            bytes_to_send: 0,
            code: ErrorCode::ResourceExhausted,
            retry_after_secs: Some(5),
            message: "zero progress 2",
        },
    );

    let state = Arc::new(Mutex::new(init));
    let mut cluster = ResumeCluster::open(
        tempfile::tempdir_in("/tmp").unwrap(),
        clock.clone(),
        16 * 1024 * 1024,
        None,
    )
    .await;
    cluster.attach_demo_plugin("v1", state.clone()).await;
    let account = cluster
        .create_account_with_credentials("acct-auth-cap")
        .await;
    let sub = cluster
        .create_subscription("source/auth", Some(account.clone()), 3600)
        .await;

    // Attempt 1 -> retry_wait (attempts=1, zero_progress=0, last_failed_attempt=1).
    cluster
        .management
        .check_subscription_for_test(SPACE, &sub.item_id)
        .await
        .unwrap();
    let e1 = cluster
        .management
        .get_subscription(sub.clone())
        .await
        .unwrap();
    let cmd = e1.runtime.active_command_id.clone().unwrap();
    let due_2 = e1.runtime.next_check_at_ms.unwrap();

    // Attempt 2 -> Unauthenticated -> credential pause on SAME command_id.
    cluster.set_now(due_2);
    cluster
        .management
        .check_subscription_for_test(SPACE, &sub.item_id)
        .await
        .unwrap();
    let e2 = cluster
        .management
        .get_subscription(sub.clone())
        .await
        .unwrap();
    assert_eq!(e2.runtime.active_command_id.as_deref(), Some(cmd.as_str()));
    assert_eq!(e2.runtime.paused_reason.as_deref(), Some("credentials"));
    let ext_2 = cluster
        .management
        .store
        .read_subscription_ext(SPACE, PROVIDER, &sub.item_id)
        .await
        .unwrap()
        .unwrap();
    let meta_2 = ext_2
        .resumable_retry
        .expect("credential pause must preserve resumable_retry on the retained command");
    assert_eq!(meta_2.command_id, cmd);
    assert_eq!(meta_2.attempts, 1);
    assert_eq!(meta_2.zero_progress_attempts, 0);
    assert_eq!(meta_2.progress_bytes, HALF_BIG_BYTES as u64);
    assert_eq!(meta_2.last_failed_attempt, 2);

    ManagementStore::check_offline(cluster.platform.connection())
        .await
        .unwrap();

    // Refresh credential (rev 1 -> 2) and run Attempt 3 -> rate limit with 0 progress.
    cluster
        .management
        .store
        .put_credential(&account, 1, br#"{"token":"demo-ok-2"}"#.to_vec(), &id())
        .await
        .unwrap();
    cluster.advance_ms(10_000);
    cluster
        .management
        .check_subscription_for_test(SPACE, &sub.item_id)
        .await
        .unwrap();
    let e3 = cluster
        .management
        .get_subscription(sub.clone())
        .await
        .unwrap();
    assert_eq!(e3.runtime.active_command_id.as_deref(), Some(cmd.as_str()));
    assert!(e3.runtime.paused_reason.is_none());
    let ext_3 = cluster
        .management
        .store
        .read_subscription_ext(SPACE, PROVIDER, &sub.item_id)
        .await
        .unwrap()
        .unwrap();
    let meta_3 = ext_3.resumable_retry.unwrap();
    assert_eq!(meta_3.attempts, 2);
    assert_eq!(meta_3.zero_progress_attempts, 1);
    assert_eq!(meta_3.last_failed_attempt, 3);
    let due_4 = e3.runtime.next_check_at_ms.unwrap();

    // Attempt 4 -> Unauthenticated again -> credential pause still preserves zero_progress=1!
    cluster.set_now(due_4);
    cluster
        .management
        .check_subscription_for_test(SPACE, &sub.item_id)
        .await
        .unwrap();
    let ext_4 = cluster
        .management
        .store
        .read_subscription_ext(SPACE, PROVIDER, &sub.item_id)
        .await
        .unwrap()
        .unwrap();
    let meta_4 = ext_4.resumable_retry.unwrap();
    assert_eq!(meta_4.attempts, 2);
    assert_eq!(meta_4.zero_progress_attempts, 1);
    assert_eq!(meta_4.last_failed_attempt, 4);

    // Refresh credential (rev 2 -> 3) and run Attempt 5 -> 2nd zero-progress rate limit settles!
    cluster
        .management
        .store
        .put_credential(&account, 2, br#"{"token":"demo-ok-3"}"#.to_vec(), &id())
        .await
        .unwrap();
    cluster.advance_ms(10_000);
    cluster
        .management
        .check_subscription_for_test(SPACE, &sub.item_id)
        .await
        .unwrap();

    let e5 = cluster.management.get_subscription(sub).await.unwrap();
    assert!(
        e5.runtime.active_command_id.is_none(),
        "alternating auth pauses must not bypass zero_progress cap"
    );
    let ext_5 = cluster
        .management
        .store
        .read_subscription_ext(SPACE, PROVIDER, &e5.key.into_option().unwrap().item_id)
        .await
        .unwrap()
        .unwrap();
    assert!(ext_5.resumable_retry.is_none());
    assert!(ext_5.active_run_config.is_none());
    assert!(staging_part_and_chunk_files(&cluster.staging_dir()).is_empty());
    let _ = cluster.close_gracefully().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn p1_3_sub_chunk_failure_without_published_files_settles_and_reclaims_immediately() {
    let clock = Arc::new(AtomicI64::new(START_TIME_MS));
    let mut init = DemoProviderState::default();
    let sub_chunk_target = DemoTargetSpec {
        id: "item/subchunk".into(),
        name: "subchunk.bin".into(),
        version: "v1".into(),
        payload: deterministic_bytes(19, BIG_BYTES),
        metadata: media_metadata("work-subchunk", "media-subchunk", "subchunk.bin"),
    };
    init.targets
        .insert(sub_chunk_target.id.clone(), sub_chunk_target.clone());
    init.batches.insert(
        "source/subchunk".into(),
        (vec![sub_chunk_target], b"cp-subchunk".to_vec()),
    );
    init.push_plan(
        "item/subchunk",
        ReadPlan::StreamThenError {
            bytes_to_send: BLOCK / 2,
            code: ErrorCode::ResourceExhausted,
            retry_after_secs: Some(5),
            message: "rate limit before first 256 KiB block",
        },
    );

    let state = Arc::new(Mutex::new(init));
    let mut cluster = ResumeCluster::open(
        tempfile::tempdir_in("/tmp").unwrap(),
        clock,
        16 * 1024 * 1024,
        None,
    )
    .await;
    cluster.attach_demo_plugin("v1", state.clone()).await;
    let sub = cluster
        .create_subscription("source/subchunk", None, 3600)
        .await;

    cluster
        .management
        .check_subscription_for_test(SPACE, &sub.item_id)
        .await
        .unwrap();

    let entry = cluster
        .management
        .get_subscription(sub.clone())
        .await
        .unwrap();
    assert!(
        entry.runtime.active_command_id.is_none(),
        "sub-256 KiB failure with 0 published files must NOT enter retry_wait"
    );
    let history = cluster
        .management
        .list_subscription_runs(SubscriptionHistoryRequest {
            key: Some(sub).into(),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(history.runs.len(), 1);
    assert_eq!(history.runs[0].state, "failed");
    assert!(history.runs[0].finished_at_ms.is_some());
    assert!(
        staging_part_and_chunk_files(&cluster.staging_dir()).is_empty(),
        "sub-chunk failure must reclaim partial stage immediately"
    );
    let _ = cluster.close_gracefully().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn p1_4_p1_5_p1_7_initial_window_route_policy_override_and_disable_clear_active_proof() {
    use trove_core::library::{
        catalog::{
            SubscriptionInitialWindow, SubscriptionInitialWindowKind, SubscriptionKind,
            SubscriptionRoute,
        },
        views::{
            ProviderManifestMetadata, ProviderSubscriptionCapabilities,
            SubscriptionTargetCapabilities,
        },
    };

    // Part A (P1-4): Editing `initial_window` (Since -> All) on an uncheckpointed retained run
    // abandons `retry_wait`, reclaims stages, and clears `initial_window_frozen` via reconcile.
    {
        let clock = Arc::new(AtomicI64::new(START_TIME_MS));
        let state = Arc::new(Mutex::new(DemoProviderState::new_standard_batch()));
        let manifest_meta = serde_json::to_vec(&ProviderManifestMetadata {
            view: None,
            discovery_stats: false,
            quality_upgrade: false,
            quality_views_only_v2: false,
            diagnostics: Vec::new(),
            subscriptions: Some(ProviderSubscriptionCapabilities {
                targets: vec![SubscriptionTargetCapabilities {
                    kind: SubscriptionKind::PublicIdentity,
                    target_prefix: Some("source/".into()),
                    initial_windows: vec![
                        SubscriptionInitialWindowKind::Since,
                        SubscriptionInitialWindowKind::All,
                        SubscriptionInitialWindowKind::HeadOnly,
                    ],
                    default_initial_window: None,
                    video_qualities: Vec::new(),
                    filter_rebind: false,
                    author_username: false,
                    retry_scan: false,
                    continuous_history: false,
                    history_target: false,
                    manual_only: false,
                }],
            }),
        })
        .unwrap();

        let mut cluster = ResumeCluster::open(
            tempfile::tempdir_in("/tmp").unwrap(),
            clock,
            16 * 1024 * 1024,
            None,
        )
        .await;
        cluster
            .attach_demo_plugin_with_metadata("v1", manifest_meta, state.clone())
            .await;

        let mut draft = base_draft(
            &cluster.management.store.node_id,
            PROVIDER,
            "source/batch",
            None,
        );
        draft.config.initial_window = Some(SubscriptionInitialWindow::Since(
            "2026-01-01T00:00:00Z".into(),
        ));
        let entry = cluster
            .management
            .ensure_subscription(EnsureSubscriptionRequest {
                workspace_id: SPACE.into(),
                command_id: id(),
                draft_json: serde_json::to_vec(&draft).unwrap(),
                ..Default::default()
            })
            .await
            .unwrap();
        let sub = entry.key.into_option().unwrap();
        let (cmd, _) = enter_retry_wait(&cluster, &state, &sub).await;

        let ext_before = cluster
            .management
            .store
            .read_subscription_ext(SPACE, PROVIDER, &sub.item_id)
            .await
            .unwrap()
            .unwrap();
        assert!(ext_before.initial_window_frozen);

        let current = cluster
            .management
            .get_subscription(sub.clone())
            .await
            .unwrap();
        let mut edited: SubscriptionDraft = serde_json::from_slice(&current.draft_json).unwrap();
        edited.config.initial_window = Some(SubscriptionInitialWindow::All);
        let updated = cluster
            .management
            .update_subscription(UpdateSubscriptionRequest {
                command_id: id(),
                key: Some(sub.clone()).into(),
                config_json: serde_json::to_vec(&edited.config).unwrap(),
                expected_revision: current.revision,
                ..Default::default()
            })
            .await
            .unwrap();
        assert!(
            updated.runtime.active_command_id.is_none(),
            "initial_window edit must abandon uncheckpointed retry_wait"
        );
        let run = cluster
            .management
            .store
            .subscription_run_by_command(&cmd)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(run.state, "failed");
        assert!(run.finished_at_ms.is_some());
        let ext_after = cluster
            .management
            .store
            .read_subscription_ext(SPACE, PROVIDER, &sub.item_id)
            .await
            .unwrap()
            .unwrap();
        assert!(
            !ext_after.initial_window_frozen && ext_after.frozen_initial_window.is_none(),
            "reconcile_initial_window must reset frozen window after abandoning retry_wait: {ext_after:?}"
        );
        assert!(ext_after.resumable_retry.is_none());
        assert!(ext_after.active_run_config.is_none());
        assert!(staging_part_and_chunk_files(&cluster.staging_dir()).is_empty());
        let _ = cluster.close_gracefully().await;
    }

    // Part B (P1-5): Editing `route_policy` (Direct -> Pool) while a provider route override
    // keeps the resolved RouteChoice identical must STILL invalidate & abandon `retry_wait`!
    {
        let clock = Arc::new(AtomicI64::new(START_TIME_MS));
        let state = Arc::new(Mutex::new(DemoProviderState::new_standard_batch()));
        let mut cluster = ResumeCluster::open(
            tempfile::tempdir_in("/tmp").unwrap(),
            clock,
            16 * 1024 * 1024,
            None,
        )
        .await;
        cluster.attach_demo_plugin("v1", state.clone()).await;

        let policy_id = id();
        cluster
            .management
            .store
            .mutate(Mutation {
                command_id: id(),
                record: Some(Record {
                    value: Some(record::Value::SubscriptionProviderRoute(
                        SubscriptionProviderRoute {
                            id: policy_id,
                            workspace_id: SPACE.into(),
                            provider: PROVIDER.into(),
                            route: Some(RouteChoice {
                                selection: Some(route_choice::Selection::Direct(true)),
                                ..Default::default()
                            })
                            .into(),
                            inherit: false,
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

        let sub = cluster
            .create_subscription("source/batch", None, 3600)
            .await;
        let (cmd, _) = enter_retry_wait(&cluster, &state, &sub).await;

        let current = cluster
            .management
            .get_subscription(sub.clone())
            .await
            .unwrap();
        let mut edited: SubscriptionDraft = serde_json::from_slice(&current.draft_json).unwrap();
        assert_eq!(edited.config.route_policy, SubscriptionRoute::Direct);
        edited.config.route_policy = SubscriptionRoute::Pool("pool-alpha".into());
        let updated = cluster
            .management
            .update_subscription(UpdateSubscriptionRequest {
                command_id: id(),
                key: Some(sub.clone()).into(),
                config_json: serde_json::to_vec(&edited.config).unwrap(),
                expected_revision: current.revision,
                ..Default::default()
            })
            .await
            .unwrap();
        assert!(
            updated.runtime.active_command_id.is_none(),
            "route_policy edit under provider override must abandon retry_wait"
        );
        let run = cluster
            .management
            .store
            .subscription_run_by_command(&cmd)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(run.state, "failed");
        assert!(run.finished_at_ms.is_some());
        assert!(staging_part_and_chunk_files(&cluster.staging_dir()).is_empty());
        let _ = cluster.close_gracefully().await;
    }

    // Part C (P1-7): Disabling an account-backed subscription in `retry_wait` clears
    // `ext.active_run_proof` (alongside `resumable_retry` and `active_run_config`).
    {
        let clock = Arc::new(AtomicI64::new(START_TIME_MS));
        let state = Arc::new(Mutex::new(DemoProviderState::new_standard_batch()));
        let mut cluster = ResumeCluster::open(
            tempfile::tempdir_in("/tmp").unwrap(),
            clock,
            16 * 1024 * 1024,
            None,
        )
        .await;
        cluster.attach_demo_plugin("v1", state.clone()).await;
        let account = cluster
            .create_account_with_credentials("acct-disable")
            .await;
        let sub = cluster
            .create_subscription("source/batch", Some(account), 3600)
            .await;
        let (cmd, _) = enter_retry_wait(&cluster, &state, &sub).await;

        let ext_before = cluster
            .management
            .store
            .read_subscription_ext(SPACE, PROVIDER, &sub.item_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            ext_before
                .active_run_proof
                .as_ref()
                .map(|p| p.command_id.as_str()),
            Some(cmd.as_str()),
            "account-backed retry_wait run must have active_run_proof before disable"
        );

        let disabled = cluster
            .management
            .set_subscription_enabled(SetSubscriptionEnabledRequest {
                command_id: id(),
                key: Some(sub.clone()).into(),
                enabled: false,
                ..Default::default()
            })
            .await
            .unwrap();
        assert!(disabled.runtime.active_command_id.is_none());

        let ext_after = cluster
            .management
            .store
            .read_subscription_ext(SPACE, PROVIDER, &sub.item_id)
            .await
            .unwrap()
            .unwrap();
        assert!(
            ext_after.active_run_proof.is_none(),
            "disabling account-backed retry_wait must clear ext.active_run_proof: {ext_after:?}"
        );
        assert!(ext_after.resumable_retry.is_none());
        assert!(ext_after.active_run_config.is_none());
        let protected = cluster
            .management
            .store
            .protected_archived_run_commands_for(&std::collections::BTreeSet::from([cmd.clone()]))
            .await
            .unwrap();
        assert!(
            !protected.contains(&cmd),
            "settled disabled command must no longer be pinned by active_run_proof"
        );
        assert!(staging_part_and_chunk_files(&cluster.staging_dir()).is_empty());

        let db_url = cluster.db_url();
        let root = cluster.close_gracefully().await;
        let offline = Store::open(&db_url).await.unwrap();
        ManagementStore::check_offline(offline.connection())
            .await
            .unwrap();
        offline.close().await.unwrap();
        drop(root);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn p1_6_manual_only_interrupted_retrying_survives_observe_and_drain_rollback() {
    let clock = Arc::new(AtomicI64::new(START_TIME_MS));
    let state = Arc::new(Mutex::new(DemoProviderState::new_standard_batch()));
    let expected_big = state.lock().unwrap().targets["item/big"].payload.clone();
    let mut cluster = ResumeCluster::open(
        tempfile::tempdir_in("/tmp").unwrap(),
        clock.clone(),
        16 * 1024 * 1024,
        None,
    )
    .await;
    cluster.attach_demo_plugin("v1", state.clone()).await;

    let mut draft = base_draft(
        &cluster.management.store.node_id,
        PROVIDER,
        "source/batch",
        None,
    );
    draft.config.manual_only = true;
    let entry = cluster
        .management
        .ensure_subscription(EnsureSubscriptionRequest {
            workspace_id: SPACE.into(),
            command_id: id(),
            draft_json: serde_json::to_vec(&draft).unwrap(),
            ..Default::default()
        })
        .await
        .unwrap();
    let sub = entry.key.into_option().unwrap();

    state.lock().unwrap().push_plan(
        "item/big",
        ReadPlan::StreamThenError {
            bytes_to_send: HALF_BIG_BYTES,
            code: ErrorCode::ResourceExhausted,
            retry_after_secs: Some(5),
            message: "manual_only rate limit",
        },
    );
    let item = cluster
        .management
        .store
        .library(SPACE)
        .unwrap()
        .catalog()
        .subscription(sub.item_id.clone())
        .await
        .unwrap();
    let receipt = cluster
        .management
        .store
        .manual_attempt(
            &RunSubscriptionNowRequest {
                key: Some(sub.clone()).into(),
                command_id: id(),
                expected_revision: item.revision,
                ..Default::default()
            },
            &item,
            "v1",
            false,
        )
        .await
        .unwrap();
    assert_eq!(receipt.status, "accepted");
    cluster
        .management
        .check_subscription_for_test(SPACE, &sub.item_id)
        .await
        .unwrap();

    let after_1 = cluster
        .management
        .get_subscription(sub.clone())
        .await
        .unwrap();
    let cmd = after_1.runtime.active_command_id.clone().unwrap();
    let due_2 = after_1
        .runtime
        .next_check_at_ms
        .expect("manual_only retry_wait must keep next_check_at_ms");

    cluster.set_now(due_2);
    let run_1 = cluster
        .management
        .store
        .subscription_run_by_command(&cmd)
        .await
        .unwrap()
        .unwrap();
    let retrying = cluster
        .management
        .store
        .resume_resumable_retry(&item, &run_1, due_2, storage::RunKind::Exclusive, None)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(retrying.state, "retrying");

    // `observe_subscription` must NOT wipe `next_check_at_ms` for manual_only while `retrying`!
    let observed = cluster
        .management
        .store
        .observe_subscription(SPACE, &item, due_2)
        .await
        .unwrap();
    assert_eq!(
        observed.next_check_at_ms,
        Some(due_2),
        "observe_subscription must preserve manual_only retry deadline in retrying state"
    );

    // Enter drain so `check_subscription_for_test` hits the drain fence and calls
    // `revert_resumable_retry_to_wait(run, None)`. While still in `"retrying"`, drain
    // counts 1 active run; rolling back to `"retry_wait"` immediately drops active to 0.
    let drain = cluster.management.begin_drain(60_000).await.unwrap();
    assert!(!drain.ready);
    assert_eq!(drain.active, 1);
    cluster
        .management
        .check_subscription_for_test(SPACE, &sub.item_id)
        .await
        .unwrap();
    let reverted = cluster
        .management
        .store
        .subscription_run_by_command(&cmd)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(reverted.state, "retry_wait");
    let counts_after_rollback = cluster
        .management
        .store
        .drain_counts_detailed()
        .await
        .unwrap();
    assert_eq!(counts_after_rollback.active, 0);
    let after_rollback = cluster
        .management
        .get_subscription(sub.clone())
        .await
        .unwrap();
    assert!(
        after_rollback.runtime.next_check_at_ms.is_some(),
        "drain rollback must never leave manual_only retry_wait unscheduled (next_check_at_ms=None)"
    );

    // Even if `next_check_at_ms` was explicitly cleared before rollback, `revert_resumable_retry_to_wait`
    // must restore a non-None due timestamp!
    let _ = cluster
        .management
        .store
        .resume_resumable_retry(&item, &reverted, due_2, storage::RunKind::Exclusive, None)
        .await
        .unwrap()
        .unwrap();
    {
        use sea_orm::{ActiveModelTrait, EntityTrait, IntoActiveModel, Set};
        let row = states::Entity::find_by_id(&sub.item_id)
            .one(&cluster.management.store.connection)
            .await
            .unwrap()
            .unwrap();
        let mut active = row.into_active_model();
        active.next_check_at_ms = Set(None);
        active
            .update(&cluster.management.store.connection)
            .await
            .unwrap();
    }
    let reverted_again = cluster
        .management
        .store
        .revert_resumable_retry_to_wait(&retrying, None)
        .await
        .unwrap();
    assert!(reverted_again);
    let restored = cluster
        .management
        .get_subscription(sub.clone())
        .await
        .unwrap();
    assert!(
        restored.runtime.next_check_at_ms.is_some(),
        "revert_resumable_retry_to_wait must guarantee a valid due timestamp when rolling back"
    );

    // Resume drain and prove Attempt 2 completes cleanly from offset 1 MiB.
    cluster.management.resume_drain(drain.token).await.unwrap();
    state
        .lock()
        .unwrap()
        .push_plan("item/big", ReadPlan::CompleteFromOffset);
    cluster
        .management
        .check_subscription_for_test(SPACE, &sub.item_id)
        .await
        .unwrap();
    let big_reads: Vec<_> = state
        .lock()
        .unwrap()
        .recorded_reads
        .iter()
        .filter(|r| r.target_id == "item/big")
        .cloned()
        .collect();
    assert_eq!(big_reads.len(), 2);
    assert_eq!(big_reads[1].offset, HALF_BIG_BYTES as u64);
    verify_projected_media_exact_once(&cluster, "media-big", "work-big", &expected_big).await;
    let _ = cluster.close_gracefully().await;
}

async fn save_ext_for_test(cluster: &ResumeCluster, ext: &store::records::SubscriptionRuntimeExt) {
    let tx = cluster.management.store.begin().await.unwrap();
    store::records::upsert_subscription_ext_in(&tx, ext)
        .await
        .unwrap();
    tx.commit().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn p1_8_offline_validation_and_resume_reject_orphaned_or_mismatched_resumable_retry() {
    use sea_orm::{ActiveModelTrait, EntityTrait, IntoActiveModel, Set};

    // Part A: `ManagementStore::check_offline` rejects mismatched, missing, and orphaned
    // `resumable_retry` rows while accepting a valid `retry_wait` snapshot.
    {
        let clock = Arc::new(AtomicI64::new(START_TIME_MS));
        let state = Arc::new(Mutex::new(DemoProviderState::new_standard_batch()));
        let mut cluster = ResumeCluster::open(
            tempfile::tempdir_in("/tmp").unwrap(),
            clock,
            16 * 1024 * 1024,
            None,
        )
        .await;
        cluster.attach_demo_plugin("v1", state.clone()).await;
        let sub = cluster
            .create_subscription("source/batch", None, 3600)
            .await;
        let (cmd, _) = enter_retry_wait(&cluster, &state, &sub).await;

        ManagementStore::check_offline(cluster.platform.connection())
            .await
            .unwrap();

        let original_ext = cluster
            .management
            .store
            .read_subscription_ext(SPACE, PROVIDER, &sub.item_id)
            .await
            .unwrap()
            .unwrap();

        // Tamper 1: mismatched `resumable_retry.command_id` -> MUST fail `check_offline`!
        let mut mismatched = original_ext.clone();
        mismatched.resumable_retry.as_mut().unwrap().command_id = id();
        save_ext_for_test(&cluster, &mismatched).await;
        assert!(
            matches!(
                ManagementStore::check_offline(cluster.platform.connection()).await,
                Err(Error::Schema)
            ),
            "check_offline must reject mismatched resumable_retry.command_id"
        );

        // Tamper 2: missing `resumable_retry` on a `retry_wait` run -> MUST fail `check_offline`!
        let mut missing = original_ext.clone();
        missing.resumable_retry = None;
        save_ext_for_test(&cluster, &missing).await;
        assert!(
            matches!(
                ManagementStore::check_offline(cluster.platform.connection()).await,
                Err(Error::Schema)
            ),
            "check_offline must reject retry_wait run missing resumable_retry metadata"
        );

        // Tamper 3: orphaned `resumable_retry` when `runtime.active_command_id == None` -> MUST fail!
        save_ext_for_test(&cluster, &original_ext).await;
        let runtime_row = states::Entity::find_by_id(&sub.item_id)
            .one(cluster.platform.connection())
            .await
            .unwrap()
            .unwrap();
        let mut active_rt = runtime_row.into_active_model();
        active_rt.active_command_id = Set(None);
        active_rt
            .update(cluster.platform.connection())
            .await
            .unwrap();
        assert!(
            matches!(
                ManagementStore::check_offline(cluster.platform.connection()).await,
                Err(Error::Schema)
            ),
            "check_offline must reject orphaned resumable_retry when active_command_id is None"
        );

        // Restore valid state before closing gracefully.
        let runtime_row = states::Entity::find_by_id(&sub.item_id)
            .one(cluster.platform.connection())
            .await
            .unwrap()
            .unwrap();
        let mut active_rt = runtime_row.into_active_model();
        active_rt.active_command_id = Set(Some(cmd));
        active_rt
            .update(cluster.platform.connection())
            .await
            .unwrap();
        ManagementStore::check_offline(cluster.platform.connection())
            .await
            .unwrap();
        let _ = cluster.close_gracefully().await;
    }

    // Part B: Live resume path fails closed (abandons & reclaims, NEVER resumes without
    // its persisted provider floor) when `resumable_retry.command_id` is mismatched!
    {
        let clock = Arc::new(AtomicI64::new(START_TIME_MS));
        let state = Arc::new(Mutex::new(DemoProviderState::new_standard_batch()));
        let mut cluster = ResumeCluster::open(
            tempfile::tempdir_in("/tmp").unwrap(),
            clock.clone(),
            16 * 1024 * 1024,
            None,
        )
        .await;
        cluster.attach_demo_plugin("v1", state.clone()).await;
        let sub = cluster
            .create_subscription("source/batch", None, 3600)
            .await;
        let (cmd, due_2) = enter_retry_wait(&cluster, &state, &sub).await;

        let mut ext = cluster
            .management
            .store
            .read_subscription_ext(SPACE, PROVIDER, &sub.item_id)
            .await
            .unwrap()
            .unwrap();
        ext.resumable_retry.as_mut().unwrap().command_id = id();
        save_ext_for_test(&cluster, &ext).await;

        cluster.set_now(due_2);
        let item = cluster
            .management
            .store
            .library(SPACE)
            .unwrap()
            .catalog()
            .subscription(sub.item_id.clone())
            .await
            .unwrap();
        let run = cluster
            .management
            .store
            .subscription_run_by_command(&cmd)
            .await
            .unwrap()
            .unwrap();
        assert!(
            cluster
                .management
                .store
                .resume_resumable_retry(&item, &run, due_2, storage::RunKind::Exclusive, None)
                .await
                .unwrap()
                .is_none(),
            "resume_resumable_retry must refuse to resume when resumable_retry mismatches"
        );

        let reads_before = state.lock().unwrap().recorded_reads.len();
        cluster
            .management
            .check_subscription_for_test(SPACE, &sub.item_id)
            .await
            .unwrap();
        assert_eq!(
            state.lock().unwrap().recorded_reads.len(),
            reads_before,
            "mismatched resumable_retry must abandon instead of dispatching"
        );
        let after = cluster.management.get_subscription(sub).await.unwrap();
        assert!(after.runtime.active_command_id.is_none());
        let settled = cluster
            .management
            .store
            .subscription_run_by_command(&cmd)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(settled.state, "failed");
        assert!(settled.finished_at_ms.is_some());
        assert!(staging_part_and_chunk_files(&cluster.staging_dir()).is_empty());
        let _ = cluster.close_gracefully().await;
    }
}
