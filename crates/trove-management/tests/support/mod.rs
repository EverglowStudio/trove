use std::{
    collections::BTreeMap,
    path::PathBuf,
    process::{Output, Stdio},
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use trove_management::{Management, ManagementStore, api};
use weft_core::{files::FileStore, managed_files::ManagedFiles, service::Owner};
use weft_host_logging::Logging;
use weft_ingest::{Config, IngestRuntime};
use weft_plugin_host::{Endpoint, Executable, Host, Registration};
use weft_plugin_sdk::*;
use weft_route::RouteRuntime;
use weft_storage::Store;
#[cfg(feature = "scheduler-fixture")]
pub mod pair_stream;
pub mod partial;
pub const CONTENT: &[u8] = b"real provider fixture bytes through Connect, disk, CAS and Item";
pub const EMPTY_RANGE_TARGET: &str = "empty-backfill-collection";
pub const QUERY_TARGET: &str = "account-query-gated";
pub const QUERY_CONTEXT: &[u8] =
    br#"{"version":1,"credentials":{"token":"synthetic-account-query-secret"}}"#;

#[derive(serde::Serialize, serde::Deserialize)]
pub struct QueryObservation {
    pub invocation: Invocation,
    pub route: weft_route::RouteLease,
    pub target: String,
}

struct QueryCall {
    invocation: Invocation,
    event: Arc<tokio::sync::Mutex<tokio::net::UnixStream>>,
}

// Each Harness starts its own SDK process. Only the query-specific target
// registers a gate, keyed by the SDK's process-local invocation lease.
static QUERY_CALLS: Mutex<BTreeMap<u64, QueryCall>> = Mutex::new(BTreeMap::new());

pub fn query_target() -> Target {
    Target {
        id: QUERY_TARGET.into(),
        display_name: "Account query result".into(),
        version: "query-v1".into(),
        size: Some(0),
        directory: true,
        metadata: br#"{"kind":"account-query","available":true}"#.to_vec(),
        ..Default::default()
    }
}

async fn query_resolve(
    call: Call,
    request: DiscoverRequest,
) -> Result<DiscoveryStream, ConnectError> {
    assert_eq!(request.invocation.as_option(), Some(&call.invocation));
    let context: serde_json::Value = serde_json::from_slice(&request.context).unwrap();
    let route: weft_route::RouteLease = serde_json::from_value(context["route"].clone()).unwrap();
    route.validate().unwrap();
    assert_eq!(route.plugin_id, "management-fixture");
    assert_eq!(route.request_id, call.invocation.request_id);
    assert_eq!(route.attempt, call.invocation.attempt);
    assert_eq!(route.endpoint, weft_route::RouteEndpoint::Direct);
    let mut expected: serde_json::Value = serde_json::from_slice(QUERY_CONTEXT).unwrap();
    expected["route"] = serde_json::to_value(&route).unwrap();
    assert_eq!(context, expected);

    // Only public call/route identity crosses this observation socket. The
    // synthetic secret is checked in the provider's request.context above.
    let observation = serde_json::to_vec(&QueryObservation {
        invocation: call.invocation.clone(),
        route,
        target: request.target,
    })
    .unwrap();
    assert!(observation.len() <= 4096);
    let event = Arc::new(tokio::sync::Mutex::new(
        tokio::net::UnixStream::connect(std::env::var_os("TROVE_FIXTURE_EVENTS").unwrap())
            .await
            .unwrap(),
    ));
    assert!(
        QUERY_CALLS
            .lock()
            .unwrap()
            .insert(
                call.invocation.lease_id,
                QueryCall {
                    invocation: call.invocation.clone(),
                    event: event.clone(),
                },
            )
            .is_none()
    );
    let mut event = event.lock().await;
    event.write_u32(observation.len() as u32).await.unwrap();
    event.write_all(&observation).await.unwrap();
    assert_eq!(event.read_u8().await.unwrap(), b'r');
    Ok(Box::pin(futures::stream::iter([Ok(DiscoveryFrame {
        invocation: Some(call.invocation).into(),
        sequence: 1,
        r#final: true,
        entry: Some(query_target()).into(),
        ..Default::default()
    })])))
}

#[allow(dead_code)] // Shared by the targeted SQLite/PostgreSQL contracts.
pub async fn lock_metadata(store: &Store) -> sea_orm::DatabaseTransaction {
    use sea_orm::{
        ConnectionTrait, TransactionTrait,
        sea_query::{Alias, Expr, ExprTrait, Query},
    };
    let tx = store.connection().begin().await.unwrap();
    let updated = tx
        .execute(
            Query::update()
                .table(Alias::new("trove_management_metadata"))
                .value(Alias::new("sequence"), Expr::col(Alias::new("sequence")))
                .and_where(Expr::col(Alias::new("id")).eq(1)),
        )
        .await
        .unwrap();
    assert_eq!(updated.rows_affected(), 1);
    tx
}

#[allow(dead_code)]
pub async fn hold_pool(store: &Store) -> Vec<sea_orm::DatabaseTransaction> {
    use sea_orm::{DbBackend, TransactionTrait};
    let connection = store.connection();
    let capacity = match connection.get_database_backend() {
        DbBackend::Sqlite => connection
            .get_sqlite_connection_pool()
            .options()
            .get_max_connections(),
        #[cfg(feature = "postgres")]
        DbBackend::Postgres => connection
            .get_postgres_connection_pool()
            .options()
            .get_max_connections(),
        _ => unreachable!("contract database"),
    };
    let mut transactions = Vec::new();
    for _ in 0..capacity {
        transactions.push(connection.begin().await.unwrap());
    }
    transactions
}

#[allow(dead_code)]
pub async fn route_counts(h: &Harness, active: usize, queued: usize) {
    let mut status = h.routes.status();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let current = status.borrow().clone();
            if current.active_leases == active && current.queued_leases == queued {
                return;
            }
            status.changed().await.unwrap();
        }
    })
    .await
    .unwrap();
}

fn subscription_file() -> Target {
    let metadata = serde_json::json!({"author":{"external_id":{"namespace":"fixture","value":"subscription-source"}},
                        "work":{"external_id":{"namespace":"fixture","value":"work"},"title":"Work"},
                        "media":{"external_id":{"namespace":"fixture","value":"media"},"name":"fixture.bin","kind":"file"}});
    Target {
        id: "subscription-file".into(),
        display_name: "fixture.bin".into(),
        size: Some(CONTENT.len() as u64),
        version: "1".into(),
        public_metadata: serde_json::to_vec(&metadata).unwrap(),
        ..Default::default()
    }
}
fn fixture_target(id: String) -> Target {
    if let Some(file) = partial::file(&id) {
        return file;
    }
    let directory = id == EMPTY_RANGE_TARGET;
    let name = if id == "subscription-attachment" {
        "attachment.bin"
    } else {
        "fixture.bin"
    };
    Target {
        id,
        display_name: name.into(),
        version: "v1".into(),
        directory,
        size: (!directory).then_some(CONTENT.len() as u64),
        ..Default::default()
    }
}
pub struct Fixture;
impl Plugin for Fixture {
    fn manifest(&self) -> Manifest {
        let metadata = br#"{"view":{"id":"synthetic","layout":"flat_works","date_source_label":{"code":"fx","separator":".","max_chars":18}},"diagnostics":[{"code":"failed_precondition","message_exact":"synthetic private detail","label":"plugin.rpc/failed_precondition/synthetic.folder_invalid"}]}"#.to_vec();
        #[cfg(feature = "scheduler-fixture")]
        let metadata = pair_stream::metadata(metadata);
        Manifest {
            protocol_version: PROTOCOL_VERSION,
            plugin_id: "management-fixture".into(),
            artifact: "v1".into(),
            capabilities: vec!["discover".into(), "read".into()],
            metadata,
            incremental_discovery: true,
            ..Default::default()
        }
    }
    async fn discover_stream(
        &self,
        call: Call,
        request: DiscoverRequest,
    ) -> Result<DiscoveryStream, ConnectError> {
        if request.target == QUERY_TARGET {
            return query_resolve(call, request).await;
        }
        let context: serde_json::Value = serde_json::from_slice(&request.context).unwrap();
        let route: weft_route::RouteLease =
            serde_json::from_value(context["route"].clone()).unwrap();
        route.validate().unwrap();
        assert_eq!(route.plugin_id, "management-fixture");
        assert_eq!(route.request_id, call.invocation.request_id);
        assert_eq!(route.attempt, call.invocation.attempt);
        if request.target == partial::ROOT {
            return partial::discover(&call, &request);
        }
        assert_eq!(route.endpoint, weft_route::RouteEndpoint::Direct);
        #[cfg(feature = "scheduler-fixture")]
        if pair_stream::handles(&request.target) {
            return pair_stream::discover(call, request).await;
        }
        if let Some(tag) = request.target.strip_prefix("subscription-gated:") {
            if !request.describe_only {
                tagged_gate(&call, tag).await?;
            }
            let root = Target {
                id: request.target.clone(),
                display_name: format!("gated {tag}"),
                directory: true,
                version: "1".into(),
                ..Default::default()
            };
            let head = if request.describe_only {
                Vec::new()
            } else {
                b"gated-head".to_vec()
            };
            return Ok(Box::pin(futures::stream::iter([Ok(DiscoveryFrame {
                invocation: Some(call.invocation).into(),
                sequence: 1,
                r#final: true,
                entry: Some(root).into(),
                candidate_checkpoint: head,
                ..Default::default()
            })])));
        }
        if request.target == "subscription-partial-preview" {
            let mut first = DiscoveryFrame {
                invocation: Some(call.invocation).into(),
                entry: Some(Target {
                    id: request.target.clone(),
                    display_name: "preview".into(),
                    directory: true,
                    version: "1".into(),
                    ..Default::default()
                })
                .into(),
                sequence: 1,
                ..Default::default()
            };
            if request.describe_only {
                first.r#final = true;
                return Ok(Box::pin(futures::stream::iter([Ok(first)])));
            }
            first.targets.push(subscription_file());
            first.cursor = b"second".to_vec();
            first.confirmed_skips = 2;
            for reason in [SkipReason::PreviewOnly, SkipReason::PermissionDenied] {
                first.skip_counts.push(DiscoverySkip {
                    unit: SkipUnit::Attachment.into(),
                    reason: reason.into(),
                    count: 1,
                    ..Default::default()
                });
            }
            return Ok(Box::pin(futures::stream::iter([
                Ok(first),
                Err(ConnectError::failed_precondition(
                    "fixture second page unavailable",
                )),
            ])));
        }
        if request.target == "subscription-auth" {
            if context["credentials"]["status"] == "expired-gated" {
                progress_gate(&call, b'a').await?;
            }
            if context["credentials"]["status"] != "ready" {
                return Err(ConnectError::unauthenticated("fixture credential rejected"));
            }
            let root = Target {
                id: request.target.clone(),
                display_name: "auth fixture".into(),
                directory: true,
                version: "1".into(),
                ..Default::default()
            };
            let head = if request.describe_only {
                Vec::new()
            } else {
                b"auth-head".to_vec()
            };
            return Ok(Box::pin(futures::stream::iter([Ok(DiscoveryFrame {
                invocation: Some(call.invocation).into(),
                sequence: 1,
                r#final: true,
                entry: Some(root).into(),
                candidate_checkpoint: head,
                ..Default::default()
            })])));
        }
        if request.target == "subscription-file" {
            return Ok(Box::pin(futures::stream::iter([Ok(DiscoveryFrame {
                invocation: Some(call.invocation).into(),
                sequence: 1,
                r#final: true,
                entry: Some(subscription_file()).into(),
                ..Default::default()
            })])));
        }
        if request.target == "subscription-source" {
            let root = Target {
                id: request.target.clone(),
                display_name: "fixture".into(),
                version: "v1".into(),
                directory: true,
                ..Default::default()
            };
            let mut frame = DiscoveryFrame {
                invocation: Some(call.invocation).into(),
                sequence: 1,
                r#final: true,
                entry: Some(root).into(),
                ..Default::default()
            };
            if !request.describe_only {
                let incremental = request.incremental.as_option().ok_or_else(|| {
                    ConnectError::invalid_argument("incremental request required")
                })?;
                let skip = context["skip_keys"]
                    .as_array()
                    .is_some_and(|keys| keys.iter().any(|v| v == "skipped"));
                if !skip {
                    return Err(ConnectError::invalid_argument("missing skip selector"));
                }
                let already = matches!(incremental.start.as_ref(),Some(incremental_discovery::Start::Checkpoint(head)) if head==b"head-2");
                if !already {
                    frame.targets.push(subscription_file());
                    if context["filters"]["include_attachments"] == true {
                        frame
                            .targets
                            .push(fixture_target("subscription-attachment".into()));
                    }
                }
                frame.confirmed_skips = 1;
                frame.candidate_checkpoint = b"head-2".to_vec();
            }
            return Ok(Box::pin(futures::stream::iter([Ok(frame)])));
        }
        if request.target == "progress-gated" {
            progress_stages(&call).await?;
        }
        if request.target == "synthetic.expired" {
            return Err(ConnectError::failed_precondition(
                "synthetic private detail",
            ));
        }
        if request.target == "auth-failure" {
            return Err(ConnectError::unauthenticated(
                "fixture authentication rejected",
            ));
        }
        Ok(Box::pin(futures::stream::iter([Ok(DiscoveryFrame {
            invocation: Some(call.invocation).into(),
            sequence: 1,
            r#final: true,
            entry: Some(fixture_target(request.target)).into(),
            ..Default::default()
        })])))
    }
    async fn read(&self, call: Call, request: ReadRequest) -> Result<PluginStream, ConnectError> {
        assert_ne!(
            request.target.id, QUERY_TARGET,
            "account query must not Read"
        );
        #[cfg(feature = "scheduler-fixture")]
        if pair_stream::handles(&request.target.id) {
            return pair_stream::read(call, request);
        }
        if request.target.id == "subscription-file" {
            progress_gate(&call, b's').await?;
        }
        if request.target.id == partial::MIDDLE {
            progress_gate(&call, b'm').await?;
        }
        if request.target.id == partial::LAST {
            progress_gate(&call, b'l').await?;
        }
        if request.target.id == "blocked" || request.target.id.starts_with("blocked-slot:") {
            let _event =
                tokio::net::UnixStream::connect(std::env::var_os("TROVE_FIXTURE_EVENTS").unwrap())
                    .await
                    .unwrap();
            call.cancelled.cancelled().await;
            return Err(ConnectError::canceled("fixture cancelled"));
        }
        if request.target.id == "progress-gated" {
            let stream = async_stream::try_stream! {
                let half = CONTENT.len() / 2;
                yield ReadFrame { invocation: Some(call.invocation.clone()).into(), sequence: 1,
                    offset: 0, data: CONTENT[..half].to_vec(), ..Default::default() };
                progress_gate(&call, b't').await?;
                yield ReadFrame { invocation: Some(call.invocation.clone()).into(), sequence: 2,
                    offset: half as u64, data: CONTENT[half..].to_vec(), ..Default::default() };
                yield ReadFrame { invocation: Some(call.invocation).into(), sequence: 3,
                    offset: CONTENT.len() as u64, complete: true, ..Default::default() };
            };
            return Ok(Box::pin(stream));
        }
        let body = partial::body(&request.target.id);
        let stream = async_stream::try_stream! {
            yield ReadFrame { invocation:Some(call.invocation.clone()).into(), sequence:1, offset:0,
                data:body.to_vec(), ..Default::default() };
            yield ReadFrame { invocation:Some(call.invocation).into(), sequence:2, offset:body.len() as u64,
                complete:true, ..Default::default() };
        };
        Ok(Box::pin(stream))
    }
    async fn finish_call(&self, call: Call) -> Result<(), ConnectError> {
        let query = QUERY_CALLS
            .lock()
            .unwrap()
            .remove(&call.invocation.lease_id);
        if let Some(query) = query {
            assert_eq!(query.invocation, call.invocation);
            assert!(call.cancelled.is_cancelled());
            // The SDK has dropped Resolve and signalled cancellation. Hold its
            // actual cleanup future until the contract explicitly releases it.
            let mut event = query.event.lock().await;
            event.write_all(b"c").await.unwrap();
            assert_eq!(event.read_u8().await.unwrap(), b'd');
            event.shutdown().await.unwrap();
        }
        Ok(())
    }
}
// A real provider gate, controlled by the contract over its existing private
// event socket. No sleep chooses the ordering or fabricates completion.
async fn progress_gate(call: &Call, marker: u8) -> Result<(), ConnectError> {
    use tokio::io::AsyncReadExt;
    let mut event =
        tokio::net::UnixStream::connect(std::env::var_os("TROVE_FIXTURE_EVENTS").unwrap())
            .await
            .map_err(|_| ConnectError::internal("fixture event connect"))?;
    event
        .write_all(&[marker])
        .await
        .map_err(|_| ConnectError::internal("fixture event write"))?;
    let mut release = [0];
    tokio::select! {
        _ = call.cancelled.cancelled() => Err(ConnectError::canceled("fixture cancelled")),
        result = event.read_exact(&mut release) => match result {
            Ok(_) if release == *b"!" => Err(ConnectError::unavailable("fixture upstream unavailable")),
            Ok(_) if release == *b"?" => Err(ConnectError::not_found("fixture file unavailable")),
            Ok(_) if release == *b"x" => Err(weft_plugin_sdk::target_permission_denied("post access revoked")),
            Ok(_) => Ok(()),
            Err(_) => Err(ConnectError::internal("fixture event read")),
        },
    }
}

async fn tagged_gate(call: &Call, tag: &str) -> Result<(), ConnectError> {
    use tokio::io::AsyncReadExt;
    let mut event =
        tokio::net::UnixStream::connect(std::env::var_os("TROVE_FIXTURE_EVENTS").unwrap())
            .await
            .map_err(|_| ConnectError::internal("fixture event connect"))?;
    let bytes = tag.as_bytes();
    assert!(bytes.len() <= u8::MAX as usize);
    event
        .write_all(&[b'g', bytes.len() as u8])
        .await
        .map_err(|_| ConnectError::internal("fixture event write"))?;
    event
        .write_all(bytes)
        .await
        .map_err(|_| ConnectError::internal("fixture event write"))?;
    let mut release = [0];
    tokio::select! {
        _ = call.cancelled.cancelled() => Err(ConnectError::canceled("fixture cancelled")),
        result = event.read_exact(&mut release) => match result {
            Ok(_) if release == *b"u" => Err(ConnectError::unauthenticated("fixture credential rejected")),
            Ok(_) if release == *b"!" => Err(ConnectError::unavailable("fixture upstream unavailable")),
            Ok(_) => Ok(()),
            Err(_) => Err(ConnectError::internal("fixture event read")),
        },
    }
}

async fn progress_stages(call: &Call) -> Result<(), ConnectError> {
    for (marker, phase, unit, completed, total, kind, reused) in [
        (
            b'u',
            ProgressPhase::SourceDownload,
            ProgressUnit::Bytes,
            11,
            None,
            ProgressTotalKind::Unknown,
            false,
        ),
        (
            b'z',
            ProgressPhase::SourceDownload,
            ProgressUnit::Bytes,
            0,
            Some(0),
            ProgressTotalKind::Exact,
            false,
        ),
        (
            b'd',
            ProgressPhase::SourceDownload,
            ProgressUnit::Bytes,
            11,
            Some(22),
            ProgressTotalKind::Exact,
            false,
        ),
        (
            b'm',
            ProgressPhase::Remux,
            ProgressUnit::MediaMicroseconds,
            500,
            Some(1000),
            ProgressTotalKind::Estimated,
            false,
        ),
        (
            b'r',
            ProgressPhase::Remux,
            ProgressUnit::MediaMicroseconds,
            1000,
            Some(1000),
            ProgressTotalKind::Exact,
            true,
        ),
    ] {
        let stage_instance = call.progress.begin(phase, unit, total, kind)?;
        call.progress.report(Progress {
            stage_instance,
            phase: phase.into(),
            unit: unit.into(),
            completed,
            total,
            total_kind: kind.into(),
            stage_state: if reused {
                ProgressStageState::Reused
            } else {
                ProgressStageState::Running
            }
            .into(),
            ..Default::default()
        })?;
        progress_gate(call, marker).await?;
    }
    Ok(())
}
pub fn id() -> String {
    uuid::Uuid::now_v7().to_string()
}
pub fn mutation(source: api::Source) -> api::Mutation {
    api::Mutation {
        command_id: id(),
        record: Some(api::Record {
            value: Some(api::record::Value::Source(source.into())),
            ..Default::default()
        })
        .into(),
        ..Default::default()
    }
}
pub fn start(command_id: &str) -> api::Start {
    api::Start {
        command_id: command_id.into(),
        anonymous: true,
        route: Some(api::RouteChoice {
            selection: Some(api::route_choice::Selection::Direct(true)),
            ..Default::default()
        })
        .into(),
        ..Default::default()
    }
}

pub fn fixture_registration(events_path: PathBuf) -> Registration {
    let mut executable = Executable::new(std::env::current_exe().unwrap());
    executable.args = vec![
        "--exact".into(),
        "fixture_plugin".into(),
        "--ignored".into(),
        "--nocapture".into(),
    ];
    executable
        .env
        .insert("TROVE_FIXTURE_EVENTS".into(), events_path.into_os_string());
    Registration {
        plugin_id: "management-fixture".into(),
        artifact: "v1".into(),
        endpoint: Endpoint::Executable(executable),
        startup_timeout: Duration::from_secs(15),
        shutdown_timeout: Duration::from_secs(3),
    }
}

pub struct Harness {
    pub root: tempfile::TempDir,
    pub platform: Arc<Store>,
    pub files: Arc<ManagedFiles>,
    pub host: Arc<Host>,
    pub route_owner: Arc<Owner>,
    pub routes: Arc<RouteRuntime>,
    pub logging: Arc<Logging>,
    pub ingest: Arc<IngestRuntime>,
    pub management: Arc<Management>,
    pub socket: PathBuf,
    pub transport_stop: CancellationToken,
    pub server: tokio::task::JoinHandle<std::io::Result<()>>,
    pub events: tokio::net::UnixListener,
}
impl Harness {
    #[allow(dead_code)]
    pub async fn finish(self) -> Option<String> {
        self.finish_with_gate_drain(false).await
    }

    pub async fn finish_with_gate_drain(self, drain: bool) -> Option<String> {
        self.transport_stop.cancel();
        self.server.await.unwrap().unwrap();
        let error = if drain {
            // A failed contract may have left more provider gates queued behind the held one.
            tokio::select! {
                result = self.management.close() => result,
                _ = async {
                    loop {
                        let (mut socket, _) = self.events.accept().await.unwrap();
                        if socket.read_u8().await.is_ok() {
                            let _ = socket.write_u8(b'r').await;
                        }
                    }
                } => unreachable!(),
            }
        } else {
            self.management.close().await
        }
        .err()
        .map(|e| e.id);
        self.host.close().await.unwrap();
        self.routes.close().await.unwrap();
        self.route_owner.close().await.unwrap();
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
        // Close the fixture listener before removing its owning directory;
        // report temporary-resource cleanup errors instead of hiding them in Drop.
        drop(self.events);
        self.root.close().unwrap();
        error
    }
    // Prepare the workspace before holding provider gates or starting concurrent
    // publication. A schema install writes through the independent owner pool.
    #[allow(dead_code)] // Shared by capture and delegated placement contracts.
    pub async fn initialize_catalog(&self, workspace: &str) {
        trove_core::library::Library::local(self.route_owner.clone(), workspace)
            .catalog()
            .initialize()
            .await
            .unwrap();
    }

    pub async fn open() -> Self {
        Self::database(None).await
    }
    pub async fn database(database: Option<String>) -> Self {
        Self::database_with_completion(database, None).await
    }
    pub async fn database_with_completion(
        database: Option<String>,
        completion: Option<weft_ingest::CompletionObserver>,
    ) -> Self {
        Self::database_with_budget(
            database,
            completion,
            weft_ingest::jobs::JobBudget::default(),
        )
        .await
    }
    pub async fn database_with_budget(
        database: Option<String>,
        completion: Option<weft_ingest::CompletionObserver>,
        budget: weft_ingest::jobs::JobBudget,
    ) -> Self {
        Self::database_with_logs(database, completion, budget, None).await
    }

    pub async fn database_with_logs(
        database: Option<String>,
        completion: Option<weft_ingest::CompletionObserver>,
        budget: weft_ingest::jobs::JobBudget,
        logs: Option<PathBuf>,
    ) -> Self {
        Self::database_with_clock(database, completion, budget, logs, None).await
    }

    pub async fn database_with_clock(
        database: Option<String>,
        completion: Option<weft_ingest::CompletionObserver>,
        budget: weft_ingest::jobs::JobBudget,
        logs: Option<PathBuf>,
        clock: Option<Arc<dyn Fn() -> i64 + Send + Sync>>,
    ) -> Self {
        Self::database_with_admissions(database, completion, budget, logs, clock, None).await
    }

    pub async fn database_with_admissions(
        database: Option<String>,
        completion: Option<weft_ingest::CompletionObserver>,
        budget: weft_ingest::jobs::JobBudget,
        logs: Option<PathBuf>,
        clock: Option<Arc<dyn Fn() -> i64 + Send + Sync>>,
        scratch: Option<Arc<trove_management::scratch::ScratchAdmission>>,
    ) -> Self {
        // Keep UDS paths below macOS sockaddr_un's limit.
        let root = tempfile::Builder::new()
            .prefix("p17-")
            .tempdir_in("/tmp")
            .unwrap();
        let url =
            database.unwrap_or_else(|| format!("sqlite:{}", root.path().join("data.db").display()));
        let platform = Arc::new(Store::open(&url).await.unwrap());
        let mut store = ManagementStore::open_with_job_budget(&platform, budget)
            .await
            .unwrap();
        if let Some(clock) = clock {
            store = store.with_clock(clock);
        }
        let route_owner = Owner::open(&url).await.unwrap();
        store.attach_owner(&route_owner);
        let logs = logs.unwrap_or_else(|| root.path().join("logs"));
        store.attach_host_operations(logs.clone(), root.path().join("cas"));
        let host = Arc::new(Host::new());
        let routes = weft_route::attach_routes(&route_owner, None, host.capacity())
            .await
            .unwrap();
        let files = Arc::new(ManagedFiles::new(
            FileStore::open(root.path().join("cas")).unwrap(),
        ));
        let config = Config {
            provider_capacity: host.capacity(),
            lease_ms: 3000,
            call_timeout: Duration::from_secs(15),
            max_staging_bytes: 4 * 1024 * 1024,
        };
        let ingest = Arc::new(match completion {
            Some(completion) => IngestRuntime::open_with_completion(
                platform.clone(),
                files.clone(),
                root.path().join("staging"),
                config,
                completion,
            )
            .await
            .unwrap(),
            None => IngestRuntime::open(
                platform.clone(),
                files.clone(),
                root.path().join("staging"),
                config,
            )
            .await
            .unwrap(),
        });
        ingest.jobs().set_job_budget(budget);
        let logging = Arc::new(Logging::open(logs, "info").unwrap());
        let events_path = root.path().join("events.sock");
        let events = tokio::net::UnixListener::bind(&events_path).unwrap();
        let plugin = host
            .register(fixture_registration(events_path))
            .await
            .unwrap();
        let management = Management::new_with_admissions(
            store,
            platform.clone(),
            ingest.clone(),
            host.clone(),
            Some(routes.clone()),
            logging.clone(),
            None,
            scratch,
        );
        management.attach_plugin(plugin, None).await.unwrap();
        let socket = root.path().join("management.sock");
        let listener = tokio::net::UnixListener::bind(&socket).unwrap();
        let transport_stop = CancellationToken::new();
        let server = tokio::spawn(trove_management::rpc::serve_local(
            management.clone(),
            listener,
            transport_stop.clone(),
        ));
        Self {
            root,
            platform,
            files,
            host,
            route_owner,
            routes,
            logging,
            ingest,
            management,
            socket,
            transport_stop,
            server,
            events,
        }
    }
    pub async fn cli(&self, args: &[&str], bytes: &[u8]) -> Output {
        let mut child = tokio::process::Command::new(env!("CARGO_BIN_EXE_trove"))
            .arg("--socket")
            .arg(&self.socket)
            .args(args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        child.stdin.take().unwrap().write_all(bytes).await.unwrap();
        tokio::time::timeout(Duration::from_secs(20), child.wait_with_output())
            .await
            .unwrap()
            .unwrap()
    }
}
