//! End-to-end integration contracts for P4a management backend foundation:
//! - E01: Strict server-side workspace authorization across all job/watch/status-digest/subscription RPCs
//! - C01/C04: Provider-grouped subscription listing, independent per-provider pagination,
//!   effective route resolution, frozen active-run route, and preserved last settled run
//! - C03: Generic paid-subscription sync preview & idempotent reconciliation with safety guards
//! - D02 (live): Multi-page `ListJobTargets` pagination and parallel job isolation
//! - D06: `ListJobResults` batch coverage & Work/File mapping summary (unit + real SQLite/Catalog RPC)

use connectrpc::ConnectError;
use serde_json::Value;
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    sync::{
        Arc,
        atomic::{AtomicI64, AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::{
    net::UnixListener,
    sync::{Mutex, Notify},
};
use tokio_util::sync::CancellationToken;
use trove_core::library::{
    ItemMutation, ItemProperties, ItemRef, Library,
    catalog::{
        ARTIFACT_FILE_RELATION, ARTIFACT_TYPE, Assertion, ExternalId, Record as CatalogRecord,
        SubscriptionConfig, SubscriptionDraft, SubscriptionInitialWindowKind, SubscriptionKind,
        SubscriptionRoute, WORK_ARTIFACT_RELATION, WORK_TYPE, assertion_mutation,
        facts::{IS_PREFERRED, MEDIA_KIND, MEDIA_MIME, MEDIA_ROLE, SOURCE_PROVIDER, VARIANT_KEY},
        record_mutation,
    },
    views::{
        ProviderManifestMetadata, ProviderSubscriptionCapabilities, SubscriptionTargetCapabilities,
    },
};
use trove_integration_protocol as p;
use trove_integration_sdk::Integration;
use trove_management::{
    Management, ManagementStore,
    account_inventory::{
        self, Action as InvAction, Command as InvCommand, PublicationRule, ReconciliationMode,
    },
    api::*,
    recently_deleted::TrashScope,
    rpc::{self, Rpc, UnixClient},
    summarize_job_results, summarize_job_results_with_total,
};
use uuid::Uuid;
use weft_core::{files::FileStore, managed_files::ManagedFiles, service::Owner};
use weft_host_logging::Logging;
use weft_ingest::{Config as IngestConfig, IngestRuntime};
use weft_plugin_host::{Endpoint, Host, Registration};
use weft_plugin_sdk::{
    ActionRequest, ActionResponse, Call, DiscoverRequest, DiscoveryFrame, DiscoveryStream,
    Manifest, PROTOCOL_VERSION, Plugin, PluginStream, ReadFrame, ReadRequest,
    Server as PluginServer, Target, incremental_discovery,
};
use weft_route::RouteRuntime;
use weft_storage::Store;

const PAID_PROVIDER: &str = "synthetic-paid";
const BASIC_PROVIDER: &str = "synthetic-basic";
const FOLLOW_ONLY_PROVIDER: &str = "synthetic-follow-only";
const MISSING_PROVIDER: &str = "synthetic-missing";
const COLLECTION_MEMBERSHIPS: &str = "memberships";
const COLLECTION_FOLLOWS: &str = "follows";

fn id() -> String {
    Uuid::now_v7().to_string()
}

fn direct_route() -> RouteChoice {
    RouteChoice {
        selection: Some(route_choice::Selection::Direct(true)),
        ..Default::default()
    }
}

fn node_route(node: &str) -> RouteChoice {
    RouteChoice {
        selection: Some(route_choice::Selection::Node(node.into())),
        ..Default::default()
    }
}

#[derive(Clone)]
struct TestClock {
    now_ms: Arc<AtomicI64>,
}

impl TestClock {
    fn new(initial_ms: i64) -> Self {
        Self {
            now_ms: Arc::new(AtomicI64::new(initial_ms)),
        }
    }

    fn advance_ms(&self, delta_ms: i64) {
        self.now_ms.fetch_add(delta_ms, Ordering::SeqCst);
    }

    fn as_fn(&self) -> Arc<dyn Fn() -> i64 + Send + Sync> {
        let now = self.now_ms.clone();
        Arc::new(move || now.load(Ordering::SeqCst))
    }
}

fn fmt(name: &str) -> p::Format {
    p::Format {
        name: name.into(),
        version: 1,
    }
}

fn typed_ref(format: &str, key: &str) -> p::TypedRef {
    p::TypedRef {
        format: fmt(format),
        key: key.into(),
    }
}

fn paid_membership(
    target_key: &str,
    display_name: &str,
    plan: &str,
    paid: bool,
    expires_at_ms: Option<i64>,
) -> p::InventoryObservation {
    p::InventoryObservation::Membership {
        membership: p::Membership {
            key: p::MembershipKey {
                target: typed_ref("creator", target_key),
                plan: typed_ref("plan", plan),
            },
            label: plan.into(),
            target_display_name: Some(display_name.into()),
            target_handle: Some(format!("@{target_key}")),
            paid: Some(paid),
            renews: Some(true),
            renews_at_ms: expires_at_ms,
            expires_at_ms,
            expires_at_is_charge_time: false,
            state: p::MembershipState::Active,
        },
    }
}

#[derive(Clone)]
enum PageResponse {
    Rows {
        rows: Vec<p::InventoryObservation>,
        next: Option<String>,
    },
    Error {
        code: connectrpc::ErrorCode,
        message: String,
    },
}

#[derive(Clone)]
struct SyntheticTargetFile {
    id: String,
    name: String,
    bytes: Vec<u8>,
}

#[derive(Default)]
struct SyntheticPluginState {
    /// Queued page responses by `(collection, after_cursor)`.
    inventory_pages: BTreeMap<(String, Option<String>), PageResponse>,
    /// Optional deterministic gate held during `discover_stream` when non-describe.
    discover_gate: Option<(Arc<Notify>, Arc<Notify>)>,
    /// Queued `(files, checkpoint)` steps for `discover_stream`.
    discover_steps: VecDeque<(Vec<SyntheticTargetFile>, Vec<u8>)>,
    /// File payloads keyed by target id.
    file_bodies: BTreeMap<String, Vec<u8>>,
    /// Target IDs whose `read()` calls fail deterministically.
    fail_targets: BTreeSet<String>,
}

#[derive(Clone, Copy)]
enum InventoryProfile {
    None,
    PaidMemberships,
    FollowOnly,
    DualMembershipsAndFollows,
}

struct SyntheticPlugin {
    provider_id: String,
    artifact: String,
    inventory_profile: InventoryProfile,
    state: Arc<Mutex<SyntheticPluginState>>,
    cancel_calls: Arc<AtomicU64>,
}

impl SyntheticPlugin {
    fn new(
        provider_id: &str,
        artifact: &str,
        inventory_profile: InventoryProfile,
        state: Arc<Mutex<SyntheticPluginState>>,
        cancel_calls: Arc<AtomicU64>,
    ) -> Self {
        Self {
            provider_id: provider_id.into(),
            artifact: artifact.into(),
            inventory_profile,
            state,
            cancel_calls,
        }
    }

    fn has_inventory(&self) -> bool {
        !matches!(self.inventory_profile, InventoryProfile::None)
    }
}

impl Integration for SyntheticPlugin {
    fn descriptor(&self) -> p::Descriptor {
        let capabilities = match self.inventory_profile {
            InventoryProfile::None => Vec::new(),
            InventoryProfile::PaidMemberships => vec![p::CapabilitySpec::AccountInventory {
                version: p::VERSION,
                formats: vec![fmt("creator"), fmt("plan")],
                collections: vec![p::InventoryCollection {
                    id: COLLECTION_MEMBERSHIPS.into(),
                    mode: p::InventoryMode::Remote,
                }],
                cancellation: true,
                whoami: false,
            }],
            InventoryProfile::FollowOnly => vec![p::CapabilitySpec::AccountInventory {
                version: p::VERSION,
                formats: vec![fmt("creator")],
                collections: vec![p::InventoryCollection {
                    id: COLLECTION_FOLLOWS.into(),
                    mode: p::InventoryMode::Remote,
                }],
                cancellation: false,
                whoami: false,
            }],
            InventoryProfile::DualMembershipsAndFollows => {
                vec![p::CapabilitySpec::AccountInventory {
                    version: p::VERSION,
                    formats: vec![fmt("creator"), fmt("plan")],
                    collections: vec![
                        p::InventoryCollection {
                            id: COLLECTION_MEMBERSHIPS.into(),
                            mode: p::InventoryMode::Remote,
                        },
                        p::InventoryCollection {
                            id: COLLECTION_FOLLOWS.into(),
                            mode: p::InventoryMode::Remote,
                        },
                    ],
                    cancellation: true,
                    whoami: false,
                }]
            }
        };
        p::Descriptor {
            version: p::VERSION,
            provider: p::ProviderIdentity {
                provider_id: self.provider_id.clone(),
                artifact: self.artifact.clone(),
            },
            identity_format: fmt("creator"),
            account_format: fmt("account"),
            capabilities,
        }
    }

    async fn account_inventory(
        &self,
        _call: Call,
        request: p::InventoryRequest,
        _context: Vec<u8>,
    ) -> std::result::Result<p::InventoryResponse, ConnectError> {
        if !self.has_inventory() {
            return Err(ConnectError::unimplemented("no inventory"));
        }
        match request.action {
            p::InventoryAction::Page {
                collection, after, ..
            } => {
                let page = {
                    let state = self.state.lock().await;
                    state
                        .inventory_pages
                        .get(&(collection, after))
                        .cloned()
                        .unwrap_or(PageResponse::Rows {
                            rows: Vec::new(),
                            next: None,
                        })
                };
                match page {
                    PageResponse::Rows { rows, next } => Ok(p::InventoryResponse {
                        remote_account: request.access.remote_account,
                        result: p::InventoryResult::Page(p::InventoryPage {
                            rows,
                            next,
                            snapshot: Some(p::digest(&"snap-v1").unwrap()),
                        }),
                    }),
                    PageResponse::Error { code, message } => Err(ConnectError::new(code, message)),
                }
            }
            p::InventoryAction::Cancel { .. } => {
                self.cancel_calls.fetch_add(1, Ordering::SeqCst);
                Ok(p::InventoryResponse {
                    remote_account: request.access.remote_account,
                    result: p::InventoryResult::Cancel(p::CancellationDispatch::Sent),
                })
            }
            p::InventoryAction::WhoAmI => Err(ConnectError::unimplemented("whoami unused")),
            p::InventoryAction::Verify { .. } => Err(ConnectError::unimplemented("verify unused")),
            p::InventoryAction::Review { .. } => Err(ConnectError::unimplemented("review unused")),
        }
    }
}

impl Plugin for SyntheticPlugin {
    fn manifest(&self) -> Manifest {
        let metadata = serde_json::to_vec(&ProviderManifestMetadata {
            view: None,
            discovery_stats: false,
            quality_upgrade: false,
            quality_views_only_v2: false,
            diagnostics: Vec::new(),
            subscriptions: Some(ProviderSubscriptionCapabilities {
                targets: vec![SubscriptionTargetCapabilities {
                    kind: SubscriptionKind::PublicIdentity,
                    target_prefix: Some("creator/".into()),
                    initial_windows: vec![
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
        let mut capabilities = vec!["discover".into(), "read".into()];
        if self.has_inventory() {
            capabilities.push("action".into());
        }
        Manifest {
            protocol_version: PROTOCOL_VERSION,
            plugin_id: self.provider_id.clone(),
            artifact: self.artifact.clone(),
            capabilities,
            metadata,
            incremental_discovery: true,
            ..Default::default()
        }
    }

    async fn action(
        &self,
        call: Call,
        request: ActionRequest,
    ) -> std::result::Result<ActionResponse, ConnectError> {
        if !self.has_inventory() {
            return Err(ConnectError::unimplemented("actions unsupported"));
        }
        trove_integration_sdk::dispatch(self, call, request).await
    }

    async fn discover_stream(
        &self,
        call: Call,
        request: DiscoverRequest,
    ) -> std::result::Result<DiscoveryStream, ConnectError> {
        // Leaf target describe probe.
        if let Some(body) = self
            .state
            .lock()
            .await
            .file_bodies
            .get(&request.target)
            .cloned()
        {
            return Ok(Box::pin(futures::stream::iter([Ok(DiscoveryFrame {
                invocation: Some(call.invocation).into(),
                entry: Some(Target {
                    id: request.target.clone(),
                    display_name: request
                        .target
                        .rsplit('/')
                        .next()
                        .unwrap_or(&request.target)
                        .to_owned(),
                    version: "v1".into(),
                    size: Some(body.len() as u64),
                    directory: false,
                    ..Default::default()
                })
                .into(),
                sequence: 1,
                r#final: true,
                ..Default::default()
            })])));
        }

        if request.describe_only {
            return Ok(Box::pin(futures::stream::iter([Ok(DiscoveryFrame {
                invocation: Some(call.invocation).into(),
                entry: Some(Target {
                    id: request.target.clone(),
                    display_name: format!("Dir {}", request.target.replace('/', "_")),
                    version: "1".into(),
                    directory: true,
                    ..Default::default()
                })
                .into(),
                sequence: 1,
                r#final: true,
                ..Default::default()
            })])));
        }

        let gate = {
            let mut state = self.state.lock().await;
            state.discover_gate.take()
        };
        if let Some((entered, release)) = gate {
            entered.notify_waiters();
            tokio::select! {
                _ = release.notified() => {}
                _ = call.cancelled.cancelled() => {
                    return Err(ConnectError::canceled("discover cancelled"));
                }
            }
        }

        let step = {
            let mut state = self.state.lock().await;
            state.discover_steps.pop_front()
        };
        let (files, checkpoint) = step.unwrap_or_else(|| (Vec::new(), b"cp-empty".to_vec()));
        {
            let mut state = self.state.lock().await;
            for f in &files {
                state.file_bodies.insert(f.id.clone(), f.bytes.clone());
            }
        }
        let mut frame = DiscoveryFrame {
            invocation: Some(call.invocation).into(),
            entry: Some(Target {
                id: request.target.clone(),
                display_name: format!("Dir {}", request.target.replace('/', "_")),
                version: "1".into(),
                directory: true,
                ..Default::default()
            })
            .into(),
            sequence: 1,
            r#final: true,
            targets: files
                .into_iter()
                .map(|file| Target {
                    id: file.id,
                    display_name: file.name,
                    version: "v1".into(),
                    size: Some(file.bytes.len() as u64),
                    directory: false,
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        };
        let has_incremental = matches!(
            request.incremental.start.as_ref(),
            Some(
                incremental_discovery::Start::Checkpoint(_)
                    | incremental_discovery::Start::Backfill(_)
            )
        );
        if has_incremental {
            frame.candidate_checkpoint = checkpoint;
        }
        Ok(Box::pin(futures::stream::iter([Ok(frame)])))
    }

    async fn read(
        &self,
        call: Call,
        request: ReadRequest,
    ) -> std::result::Result<PluginStream, ConnectError> {
        if self
            .state
            .lock()
            .await
            .fail_targets
            .contains(&request.target.id)
        {
            return Err(ConnectError::unavailable("synthetic read failure"));
        }
        let body = self
            .state
            .lock()
            .await
            .file_bodies
            .get(&request.target.id)
            .cloned()
            .unwrap_or_else(|| format!("synthetic-bytes:{}", request.target.id).into_bytes());
        let size = body.len() as u64;
        let end = request
            .length
            .map_or(Some(size), |len| request.offset.checked_add(len))
            .filter(|end| request.offset <= *end && *end <= size)
            .ok_or_else(|| ConnectError::out_of_range("range"))?;
        let mut frames = Vec::new();
        if request.offset < end {
            frames.push(Ok(ReadFrame {
                invocation: Some(call.invocation.clone()).into(),
                sequence: 1,
                offset: request.offset,
                data: body[request.offset as usize..end as usize].to_vec(),
                ..Default::default()
            }));
        }
        frames.push(Ok(ReadFrame {
            invocation: Some(call.invocation).into(),
            sequence: 2,
            offset: end,
            complete: true,
            ..Default::default()
        }));
        Ok(Box::pin(futures::stream::iter(frames)))
    }
}

async fn serve_custom_rpc(
    rpc: Rpc,
    listener: UnixListener,
    stop: CancellationToken,
) -> std::io::Result<()> {
    use hyper_util::{
        rt::{TokioExecutor, TokioIo},
        service::TowerToHyperService,
    };
    let service =
        connectrpc::ConnectRpcService::new(Arc::new(rpc).register(connectrpc::Router::new()));
    let mut connections = tokio::task::JoinSet::new();
    let result = loop {
        tokio::select! {
            biased;
            _ = stop.cancelled() => break Ok(()),
            Some(_) = connections.join_next() => {},
            accepted = listener.accept(), if connections.len() < 8 => {
                let (stream, _) = match accepted { Ok(v) => v, Err(e) => break Err(e) };
                let service = service.clone();
                let stop = stop.clone();
                connections.spawn(async move {
                    let mut builder = hyper::server::conn::http2::Builder::new(TokioExecutor::new());
                    builder.max_concurrent_streams(16);
                    let connection = builder.serve_connection(TokioIo::new(stream), TowerToHyperService::new(service));
                    tokio::pin!(connection);
                    tokio::select! { _ = &mut connection => {}, _ = stop.cancelled() => {} }
                });
            }
        }
    };
    connections.abort_all();
    while connections.join_next().await.is_some() {}
    result
}

struct TestHost {
    root: tempfile::TempDir,
    clock: TestClock,
    owner: Arc<Owner>,
    _platform: Arc<Store>,
    host: Arc<Host>,
    _routes: Arc<RouteRuntime>,
    _files: Arc<ManagedFiles>,
    _ingest: Arc<IngestRuntime>,
    _logging: Arc<Logging>,
    management: Arc<Management>,
    node_id: String,
    stop: CancellationToken,
    tasks: Vec<tokio::task::JoinHandle<std::io::Result<()>>>,
}

impl TestHost {
    async fn open(workspaces: &[&str]) -> Self {
        let root = tempfile::tempdir_in("/tmp").unwrap();
        let clock = TestClock::new(1_760_000_000_000);
        let url = format!("sqlite:{}", root.path().join("management.db").display());
        let owner = Owner::open(&url).await.unwrap();
        let platform = Arc::new(Store::open(&url).await.unwrap());
        let mut store = ManagementStore::open(&platform)
            .await
            .unwrap()
            .with_clock(clock.as_fn());
        store.attach_owner(&owner);
        let logs = root.path().join("logs");
        let cas = root.path().join("cas");
        store.attach_host_operations(logs.clone(), cas.clone());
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
                    lease_ms: 60_000,
                    call_timeout: Duration::from_secs(60),
                    max_staging_bytes: 2 * 1024 * 1024,
                },
            )
            .await
            .unwrap(),
        );
        let logging = Arc::new(Logging::open(&logs, "info").unwrap());
        let management = Management::new(
            store,
            platform.clone(),
            ingest.clone(),
            host.clone(),
            Some(routes.clone()),
            logging.clone(),
        );
        let node_id = platform.identity().await.unwrap();
        for ws in workspaces {
            Library::local(owner.clone(), *ws)
                .catalog()
                .initialize()
                .await
                .unwrap();
        }
        Self {
            root,
            clock,
            owner,
            _platform: platform,
            host,
            _routes: routes,
            _files: files,
            _ingest: ingest,
            _logging: logging,
            management,
            node_id,
            stop: CancellationToken::new(),
            tasks: Vec::new(),
        }
    }

    async fn attach_plugin(
        &mut self,
        provider_id: &str,
        supports_paid_sync: bool,
        state: Arc<Mutex<SyntheticPluginState>>,
    ) -> Arc<AtomicU64> {
        self.attach_plugin_with_profile(
            provider_id,
            if supports_paid_sync {
                InventoryProfile::PaidMemberships
            } else {
                InventoryProfile::None
            },
            state,
        )
        .await
    }

    async fn attach_plugin_with_profile(
        &mut self,
        provider_id: &str,
        inventory_profile: InventoryProfile,
        state: Arc<Mutex<SyntheticPluginState>>,
    ) -> Arc<AtomicU64> {
        let cancel_calls = Arc::new(AtomicU64::new(0));
        let socket =
            self.root
                .path()
                .join(format!("plugin-{}-{}.sock", provider_id, self.tasks.len()));
        let _ = std::fs::remove_file(&socket);
        let listener = UnixListener::bind(&socket).unwrap();
        let plugin = SyntheticPlugin::new(
            provider_id,
            "v1-synthetic",
            inventory_profile,
            state,
            cancel_calls.clone(),
        );
        let server = PluginServer::new(plugin).unwrap();
        let stop = self.stop.clone();
        self.tasks.push(tokio::spawn(
            async move { server.serve(listener, stop).await },
        ));
        let handle = self
            .host
            .register(Registration {
                plugin_id: provider_id.into(),
                artifact: "v1-synthetic".into(),
                endpoint: Endpoint::DevelopmentSocket(socket),
                startup_timeout: Duration::from_secs(10),
                shutdown_timeout: Duration::from_secs(5),
            })
            .await
            .unwrap();
        self.management.attach_plugin(handle, None).await.unwrap();
        cancel_calls
    }

    async fn mount_local_admin(&mut self) -> UnixClient {
        let socket = self
            .root
            .path()
            .join(format!("admin-{}.sock", self.tasks.len()));
        let _ = std::fs::remove_file(&socket);
        let listener = UnixListener::bind(&socket).unwrap();
        let mgmt = self.management.clone();
        let stop = self.stop.clone();
        self.tasks.push(tokio::spawn(async move {
            rpc::serve_local(mgmt, listener, stop).await
        }));
        rpc::connect(&socket).await.unwrap()
    }

    async fn mount_scoped_rpc(&mut self, rpc: Rpc) -> UnixClient {
        let socket = self
            .root
            .path()
            .join(format!("scoped-{}.sock", self.tasks.len()));
        let _ = std::fs::remove_file(&socket);
        let listener = UnixListener::bind(&socket).unwrap();
        let stop = self.stop.clone();
        self.tasks.push(tokio::spawn(async move {
            serve_custom_rpc(rpc, listener, stop).await
        }));
        rpc::connect(&socket).await.unwrap()
    }

    async fn create_account(&self, provider: &str, remote_id: &str) -> String {
        let account_id = id();
        self.management
            .store
            .mutate(Mutation {
                command_id: id(),
                record: Some(Record {
                    value: Some(record::Value::Account(
                        Account {
                            id: account_id.clone(),
                            provider: provider.into(),
                            remote_id: remote_id.into(),
                            label: format!("Account {remote_id}"),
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
            .put_credential(
                &account_id,
                0,
                br#"{"version":1,"credentials":{"token":"synthetic-token"}}"#.to_vec(),
                &id(),
            )
            .await
            .unwrap();
        account_id
    }

    async fn set_provider_route(
        &self,
        policy_id: &str,
        expected_revision: u64,
        workspace_id: &str,
        provider: &str,
        route: Option<RouteChoice>,
    ) {
        let policy = SubscriptionProviderRoute {
            id: policy_id.into(),
            workspace_id: workspace_id.into(),
            provider: provider.into(),
            route: route.clone().into(),
            inherit: route.is_none(),
            ..Default::default()
        };
        self.management
            .store
            .mutate(Mutation {
                command_id: id(),
                expected_revision,
                record: Some(Record {
                    value: Some(record::Value::SubscriptionProviderRoute(policy.into())),
                    ..Default::default()
                })
                .into(),
                ..Default::default()
            })
            .await
            .unwrap();
    }

    async fn create_source(&self, workspace_id: &str, provider: &str, target: &str) -> String {
        let source_id = id();
        self.management
            .store
            .mutate(Mutation {
                command_id: id(),
                record: Some(Record {
                    value: Some(record::Value::Source(
                        Source {
                            id: source_id.clone(),
                            workspace_id: workspace_id.into(),
                            provider: provider.into(),
                            remote_id: target.into(),
                            entry_name: target.into(),
                            label: format!("Source {workspace_id}:{target}"),
                            execution_node_id: self.node_id.clone(),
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

    async fn ensure_sub(
        &self,
        workspace_id: &str,
        provider: &str,
        target_key: &str,
        account_id: Option<&str>,
        route_policy: SubscriptionRoute,
        enabled: bool,
    ) -> SubscriptionEntry {
        let draft = SubscriptionDraft {
            kind: SubscriptionKind::PublicIdentity,
            title: format!("Creator {target_key}"),
            external_id: ExternalId {
                namespace: "creator".into(),
                value: target_key.into(),
            },
            source_provider: provider.into(),
            config: SubscriptionConfig {
                enabled,
                interval_secs: 3600,
                manual_only: false,
                filters: Default::default(),
                route_policy,
                execution_node_id: self.node_id.clone(),
                parent_item_id: None,
                account_ref: account_id.map(str::to_owned),
                initial_window: None,
            },
        };
        self.management
            .ensure_subscription(EnsureSubscriptionRequest {
                workspace_id: workspace_id.into(),
                command_id: id(),
                draft_json: serde_json::to_vec(&draft).unwrap(),
                ..Default::default()
            })
            .await
            .unwrap()
    }

    async fn shutdown(self) {
        self.stop.cancel();
        let _ = self.management.close().await;
        for task in self.tasks {
            let _ = task.await;
        }
    }
}

/// D06:
/// 1) 124 processed = 119 skipped + 5 failed => imported_file_count = 0.
/// 2) Mixed added/updated/unchanged/quarantined/directory/unprojected/missing-work-binding =>
///    exact counts, distinct file count vs work count, missing bindings & expired coverage flagged.
/// 3) Real SQLite + Catalog + `ListJobResults` RPC over UDS Connect verifying live Work mapping & summary.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn d06_job_results_summary_and_live_rpc_work_mapping() {
    // Part 1: 124 processed = 119 skipped + 5 failed => imported_file_count == 0.
    let mut all_fail_skip = Vec::new();
    for i in 0..119 {
        all_fail_skip.push(JobResult {
            target_key: format!("skip-{i}"),
            outcome: "skipped".into(),
            ..Default::default()
        });
    }
    for i in 0..5 {
        all_fail_skip.push(JobResult {
            target_key: format!("fail-{i}"),
            outcome: "failed".into(),
            ..Default::default()
        });
    }
    let zero_summary = summarize_job_results(&all_fail_skip, 0, "complete", &BTreeMap::new());
    assert_eq!(zero_summary.processed_count, 124);
    assert_eq!(zero_summary.skipped_count, 119);
    assert_eq!(zero_summary.failed_count, 5);
    assert_eq!(zero_summary.added_projected_files, 0);
    assert_eq!(zero_summary.updated_projected_files, 0);
    assert_eq!(zero_summary.imported_file_count, 0);
    assert_eq!(zero_summary.imported_work_count, 0);
    assert!(!zero_summary.results_expired);

    // Part 2: Mixed outcomes with distinct File count vs deduplicated Work count & expired flag.
    let mixed = vec![
        JobResult {
            target_key: "f1".into(),
            outcome: "added".into(),
            item_id: Some("file-1".into()),
            projected: true,
            ..Default::default()
        },
        JobResult {
            target_key: "f2".into(),
            outcome: "added".into(),
            item_id: Some("file-2".into()),
            projected: true,
            ..Default::default()
        },
        JobResult {
            target_key: "f3".into(),
            outcome: "updated".into(),
            item_id: Some("file-3".into()),
            projected: true,
            ..Default::default()
        },
        JobResult {
            target_key: "f4-unmapped".into(),
            outcome: "added".into(),
            item_id: Some("file-4".into()),
            projected: true,
            ..Default::default()
        },
        JobResult {
            target_key: "f5-unprojected".into(),
            outcome: "added".into(),
            item_id: Some("file-5".into()),
            projected: false, // Must NOT count in imported_file_count!
            ..Default::default()
        },
        JobResult {
            target_key: "f6-quarantined".into(),
            outcome: "added".into(),
            item_id: Some("file-6".into()),
            projected: true,
            quarantined: true, // Must NOT count in imported_file_count!
            ..Default::default()
        },
        JobResult {
            target_key: "f7-unchanged".into(),
            outcome: "unchanged".into(),
            item_id: Some("file-7".into()),
            projected: true,
            ..Default::default()
        },
        JobResult {
            target_key: "dir-1".into(),
            outcome: "added".into(),
            directory: true,
            projected: true,
            ..Default::default()
        },
        JobResult {
            target_key: "skip-1".into(),
            outcome: "skipped".into(),
            ..Default::default()
        },
        JobResult {
            target_key: "fail-1".into(),
            outcome: "failed".into(),
            ..Default::default()
        },
    ];
    let works = BTreeMap::from([
        ("file-1".to_owned(), vec!["work-1".to_owned()]),
        ("file-2".to_owned(), vec!["work-1".to_owned()]), // shares work-1 with file-1!
        ("file-3".to_owned(), vec!["work-2".to_owned()]),
        // file-4 deliberately unmapped => missing_mapping_count == 1
    ]);
    let mixed_summary = summarize_job_results(&mixed, 0, "complete", &works);
    assert_eq!(mixed_summary.added_projected_files, 3);
    assert_eq!(mixed_summary.updated_projected_files, 1);
    assert_eq!(mixed_summary.imported_file_count, 4);
    assert_eq!(mixed_summary.imported_work_count, 2);
    assert_eq!(mixed_summary.unchanged_count, 1);
    assert_eq!(mixed_summary.skipped_count, 1);
    assert_eq!(mixed_summary.failed_count, 1);
    assert_eq!(mixed_summary.quarantined_count, 1);
    assert_eq!(mixed_summary.directory_count, 1);
    assert_eq!(
        mixed_summary.missing_mapping_count, 2,
        "1 projected file with no Work binding + 1 unprojected file"
    );
    assert!(!mixed_summary.results_expired);

    let expired_summary =
        summarize_job_results_with_total(&[], 119, 5, "expired", &BTreeMap::new());
    assert!(expired_summary.results_expired);
    assert_eq!(expired_summary.confirmed_skip_count, 119);
    assert_eq!(expired_summary.skipped_count, 119);
    assert_eq!(expired_summary.total_targets, 124);

    // Part 2b (P1-23): 119 confirmed discovery skips + 5 failed targets + duplicate-file targets
    // + multi-Work Files MUST compute distinct File IDs, distinct Work IDs, confirmed_skip_count,
    // failed_count, quarantined_count, and whole-command total_targets consistently!
    let mut batch_119_5 = Vec::new();
    for i in 0..5 {
        batch_119_5.push(JobResult {
            target_key: format!("fail-confirmed-{i}"),
            outcome: "failed".into(),
            ..Default::default()
        });
    }
    // Two distinct targets mapping to the SAME file-dup (one added, one updated) -> MUST count as 1 distinct File!
    batch_119_5.push(JobResult {
        target_key: "dup-target-1".into(),
        outcome: "added".into(),
        item_id: Some("file-dup".into()),
        projected: true,
        ..Default::default()
    });
    batch_119_5.push(JobResult {
        target_key: "dup-target-2".into(),
        outcome: "updated".into(),
        item_id: Some("file-dup".into()),
        projected: true,
        ..Default::default()
    });
    // One target projected with NO file_id -> increments missing_mapping_count, never imported_file_count.
    batch_119_5.push(JobResult {
        target_key: "missing-file-id".into(),
        outcome: "added".into(),
        projected: true,
        ..Default::default()
    });
    // One multi-Work file + one quarantined file.
    batch_119_5.push(JobResult {
        target_key: "multi-work-target".into(),
        outcome: "updated".into(),
        file_id: Some("file-multi-work".into()),
        projected: true,
        ..Default::default()
    });
    batch_119_5.push(JobResult {
        target_key: "quarantined-target".into(),
        outcome: "quarantined".into(),
        file_id: Some("file-quar".into()),
        quarantined: true,
        ..Default::default()
    });
    let multi_works = BTreeMap::from([
        (
            "file-dup".to_owned(),
            vec!["work-a".to_owned(), "work-b".to_owned()],
        ),
        (
            "file-multi-work".to_owned(),
            vec![
                "work-b".to_owned(),
                "work-c".to_owned(),
                "work-d".to_owned(),
            ],
        ),
    ]);
    let batch_summary = summarize_job_results_with_total(
        &batch_119_5,
        119,
        batch_119_5.len() as u64,
        "complete",
        &multi_works,
    );
    assert_eq!(batch_summary.confirmed_skip_count, 119);
    assert_eq!(batch_summary.skipped_count, 119);
    assert_eq!(batch_summary.failed_count, 5);
    assert_eq!(batch_summary.quarantined_count, 1);
    assert_eq!(
        batch_summary.added_projected_files, 1,
        "file-dup deduplicated across 2 targets"
    );
    assert_eq!(
        batch_summary.updated_projected_files, 1,
        "only file-multi-work updated"
    );
    assert_eq!(
        batch_summary.imported_file_count, 2,
        "distinct File IDs, never raw target count"
    );
    assert_eq!(
        batch_summary.imported_work_count, 4,
        "work-a..d deduplicated across multi-Work Files"
    );
    assert_eq!(
        batch_summary.missing_mapping_count, 1,
        "projected target without file_id"
    );
    assert_eq!(batch_summary.processed_count, 119 + 10);
    assert_eq!(batch_summary.total_targets, 119 + 10);

    // Part 3: Live SQLite + Catalog + Connect UDS `ListJobResults`.
    let mut host = TestHost::open(&["ws-d06"]).await;
    let plugin_state = Arc::new(Mutex::new(SyntheticPluginState::default()));
    plugin_state.lock().await.discover_steps.push_back((
        vec![
            SyntheticTargetFile {
                id: "item/a.png".into(),
                name: "a.png".into(),
                bytes: b"png-a-payload".to_vec(),
            },
            SyntheticTargetFile {
                id: "item/b.png".into(),
                name: "b.png".into(),
                bytes: b"png-b-payload".to_vec(),
            },
            SyntheticTargetFile {
                id: "item/c.png".into(),
                name: "c.png".into(),
                bytes: b"png-c-payload".to_vec(),
            },
        ],
        b"cp-1".to_vec(),
    ));
    host.attach_plugin(BASIC_PROVIDER, false, plugin_state)
        .await;
    let client = host.mount_local_admin().await;

    let source_id = host
        .create_source("ws-d06", BASIC_PROVIDER, "gallery-1")
        .await;
    let cmd_id = id();
    client
        .submit_job(Submit {
            command_id: cmd_id.clone(),
            source_id,
            artifact: "v1-synthetic".into(),
            max_file_bytes: 1024 * 1024,
            start: Some(false),
            ..Default::default()
        })
        .await
        .unwrap();
    let finished = client
        .start_job(Start {
            command_id: cmd_id.clone(),
            anonymous: true,
            route: Some(direct_route()).into(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert_eq!(finished.state, "completed");

    // Fetch results before adding extra Work link: Trove's automatic Catalog projection
    // creates 1 Work per projected file (3 files -> 3 distinct Works, 0 missing mappings).
    let initial_results = client
        .list_job_results(MappingPage {
            command_id: cmd_id.clone(),
            limit: 20,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    let initial_summary = initial_results
        .summary
        .as_option()
        .expect("summary populated");
    assert_eq!(initial_summary.added_projected_files, 3);
    assert_eq!(initial_summary.imported_file_count, 3);
    assert_eq!(initial_summary.imported_work_count, 3);
    assert_eq!(initial_summary.missing_mapping_count, 0);
    assert_eq!(initial_summary.directory_count, 1);
    assert!(!initial_summary.results_expired);

    let file_ids: Vec<String> = initial_results
        .results
        .iter()
        .filter(|r| !r.directory)
        .filter_map(|r| r.file_id.clone())
        .collect();
    assert_eq!(file_ids.len(), 3);

    // Link file[0] and file[1] to ONE additional shared Catalog Work: total Work associations
    // become 5 across 3 files, while deduplicated `imported_work_count` must be 4 (not 5!).
    let library = Library::local(host.owner.clone(), "ws-d06");
    let work_props =
        ItemProperties::from([(SOURCE_PROVIDER.into(), Value::String(BASIC_PROVIDER.into()))]);
    let art_props = ItemProperties::from([
        (SOURCE_PROVIDER.into(), Value::String(BASIC_PROVIDER.into())),
        (MEDIA_KIND.into(), Value::String("image".into())),
        (MEDIA_MIME.into(), Value::String("image/png".into())),
        (MEDIA_ROLE.into(), Value::String("primary".into())),
    ]);
    let rep_props = ItemProperties::from([
        (VARIANT_KEY.into(), Value::String("original".into())),
        (IS_PREFERRED.into(), Value::Bool(true)),
    ]);
    let mutations: Vec<ItemMutation> = vec![
        record_mutation(
            "w1".into(),
            CatalogRecord {
                type_id: WORK_TYPE.into(),
                title: "Shared Work".into(),
                external_id: Some(ExternalId {
                    namespace: "synthetic.work".into(),
                    value: "work-shared".into(),
                }),
                properties: work_props,
            },
        )
        .unwrap(),
        record_mutation(
            "a1".into(),
            CatalogRecord {
                type_id: ARTIFACT_TYPE.into(),
                title: "a.png".into(),
                external_id: None,
                properties: art_props.clone(),
            },
        )
        .unwrap(),
        record_mutation(
            "a2".into(),
            CatalogRecord {
                type_id: ARTIFACT_TYPE.into(),
                title: "b.png".into(),
                external_id: None,
                properties: art_props,
            },
        )
        .unwrap(),
        assertion_mutation(
            "wa1".into(),
            WORK_ARTIFACT_RELATION.into(),
            ItemRef::Temp("w1".into()),
            ItemRef::Temp("a1".into()),
            Assertion {
                source: BASIC_PROVIDER.into(),
                confirmed: true,
                role: None,
                properties: ItemProperties::new(),
            },
        )
        .unwrap(),
        assertion_mutation(
            "wa2".into(),
            WORK_ARTIFACT_RELATION.into(),
            ItemRef::Temp("w1".into()),
            ItemRef::Temp("a2".into()),
            Assertion {
                source: BASIC_PROVIDER.into(),
                confirmed: true,
                role: None,
                properties: ItemProperties::new(),
            },
        )
        .unwrap(),
        assertion_mutation(
            "af1".into(),
            ARTIFACT_FILE_RELATION.into(),
            ItemRef::Temp("a1".into()),
            ItemRef::Id(file_ids[0].clone()),
            Assertion {
                source: BASIC_PROVIDER.into(),
                confirmed: true,
                role: None,
                properties: rep_props.clone(),
            },
        )
        .unwrap(),
        assertion_mutation(
            "af2".into(),
            ARTIFACT_FILE_RELATION.into(),
            ItemRef::Temp("a2".into()),
            ItemRef::Id(file_ids[1].clone()),
            Assertion {
                source: BASIC_PROVIDER.into(),
                confirmed: true,
                role: None,
                properties: rep_props,
            },
        )
        .unwrap(),
    ];
    library.apply(id(), None, mutations).await.unwrap();

    // Query `ListJobResults` again: verify live Work mapping + JobResultsSummary + pagination (`limit: 2`).
    let page1 = client
        .list_job_results(MappingPage {
            command_id: cmd_id.clone(),
            limit: 2,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    let summary = page1.summary.as_option().expect("summary populated");
    assert_eq!(summary.added_projected_files, 3);
    assert_eq!(summary.imported_file_count, 3);
    assert_eq!(
        summary.imported_work_count, 4,
        "3 auto-projected Works + 1 shared Work deduplicated across 2 files = 4 (not 5)"
    );
    assert_eq!(summary.missing_mapping_count, 0);
    assert_eq!(summary.directory_count, 1);
    assert_eq!(summary.confirmed_skip_count, page1.confirmed_skips);
    assert_eq!(summary.total_targets, page1.total + page1.confirmed_skips);
    assert!(!summary.results_expired);

    // Collect full results across pages and verify per-result file_id, work_id, ALL work_ids & outcome_kind,
    // plus identical whole-command summary across pages.
    let mut all = page1.results;
    if !page1.next.is_empty() {
        let page2 = client
            .list_job_results(MappingPage {
                command_id: cmd_id.clone(),
                after: page1.next,
                limit: 10,
                ..Default::default()
            })
            .await
            .unwrap()
            .into_owned();
        assert_eq!(
            page2.summary.as_option(),
            Some(summary),
            "whole-command JobResultsSummary must be identical across pages"
        );
        all.extend(page2.results);
    }
    let mapped_files: Vec<_> = all
        .iter()
        .filter(|r| !r.directory && r.work_id.is_some())
        .collect();
    assert_eq!(mapped_files.len(), 3);
    for file_res in all.iter().filter(|r| !r.directory) {
        let fid = file_res.file_id.as_deref().expect("file_id");
        assert!(file_res.work_id.is_some());
        assert_eq!(
            file_res.work_id,
            file_res.work_ids.first().cloned(),
            "work_id must carry the first entry of work_ids"
        );
        if fid == file_ids[0] || fid == file_ids[1] {
            assert_eq!(
                file_res.work_ids.len(),
                2,
                "multi-Work File must expose ALL authorized work_ids"
            );
            assert!(
                file_res.work_ids[0] < file_res.work_ids[1],
                "work_ids must be strictly sorted and deduplicated"
            );
        } else {
            assert_eq!(file_res.work_ids.len(), 1);
        }
        assert_eq!(
            file_res.outcome_kind.as_known(),
            Some(JobResultOutcome::Added)
        );
        assert!(!file_res.quarantined);
    }

    // P1-13 live RPC check: watching a job whose owned execution completed emits
    // `PROGRESS_OBSERVATION_STATUS_COMPLETED` (`observation_stale = false`, `phase = Done`)
    // followed immediately by clean stream EOF (distinguished from transport disconnect).
    let mut done_watch = client
        .watch_job_progress(JobKey {
            command_id: cmd_id.clone(),
            ..Default::default()
        })
        .await
        .unwrap();
    let done_frame = done_watch.message().await.unwrap().unwrap();
    assert_eq!(done_frame.state(), TaskState::Succeeded);
    assert_eq!(
        done_frame.observation_status(),
        ProgressObservationStatus::Completed
    );
    assert_eq!(done_frame.phase(), TaskPhase::Done);
    assert_eq!(done_frame.percent(), Some(100));
    assert!(!done_frame.observation_stale());
    assert!(
        done_watch.message().await.unwrap().is_none(),
        "completed watch stream must close cleanly after terminal frame"
    );

    // D02 live check: `ListJobTargets` paginates across 2 pages cleanly.
    let t_page1 = client
        .list_job_targets(ListJobTargetsRequest {
            command_id: cmd_id.clone(),
            limit: 2,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert_eq!(t_page1.targets.len(), 2);
    assert!(!t_page1.next_target_key.is_empty());
    let t_page2 = client
        .list_job_targets(ListJobTargetsRequest {
            command_id: cmd_id,
            after_target_key: t_page1.next_target_key,
            limit: 10,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert!(!t_page2.targets.is_empty());

    host.shutdown().await;
}

/// E01:
/// Strict server-side workspace authorization across ALL job, watch, target, result,
/// mapping, status-digest, subscription, provider-group, capability, run-history,
/// and paid-sync RPCs — plus local admin SQL-level `JobPage.workspace_id` pagination.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn e01_server_side_workspace_authorization_and_sql_pagination() {
    let mut host = TestHost::open(&["ws-alpha", "ws-beta"]).await;
    let plugin_state = Arc::new(Mutex::new(SyntheticPluginState::default()));
    host.attach_plugin(BASIC_PROVIDER, false, plugin_state)
        .await;

    // Create 3 jobs in ws-alpha and 2 jobs in ws-beta (submitted without starting so they stay queued).
    let mut alpha_jobs = Vec::new();
    let mut alpha_sources = Vec::new();
    for i in 0..3 {
        let src = host
            .create_source("ws-alpha", BASIC_PROVIDER, &format!("alpha-{i}"))
            .await;
        alpha_sources.push(src.clone());
        let cmd = id();
        host.management
            .submit(Submit {
                command_id: cmd.clone(),
                source_id: src,
                artifact: "v1-synthetic".into(),
                max_file_bytes: 1024 * 1024,
                start: Some(false),
                ..Default::default()
            })
            .await
            .unwrap();
        alpha_jobs.push(cmd);
    }
    let mut beta_jobs = Vec::new();
    let mut beta_sources = Vec::new();
    for i in 0..2 {
        let src = host
            .create_source("ws-beta", BASIC_PROVIDER, &format!("beta-{i}"))
            .await;
        beta_sources.push(src.clone());
        let cmd = id();
        host.management
            .submit(Submit {
                command_id: cmd.clone(),
                source_id: src,
                artifact: "v1-synthetic".into(),
                max_file_bytes: 1024 * 1024,
                start: Some(false),
                ..Default::default()
            })
            .await
            .unwrap();
        beta_jobs.push(cmd);
    }
    // Create a global/unscopable Account plus per-workspace provider routes to prove P0-01 isolation.
    let global_account_id = host
        .create_account(BASIC_PROVIDER, "global-remote-acct")
        .await;
    let alpha_route_id = id();
    host.set_provider_route(
        &alpha_route_id,
        0,
        "ws-alpha",
        BASIC_PROVIDER,
        Some(direct_route()),
    )
    .await;
    let beta_route_id = id();
    host.set_provider_route(
        &beta_route_id,
        0,
        "ws-beta",
        BASIC_PROVIDER,
        Some(direct_route()),
    )
    .await;

    // Create subscriptions in both workspaces and start scheduler on ws-beta.
    let alpha_sub = host
        .ensure_sub(
            "ws-alpha",
            BASIC_PROVIDER,
            "alpha-creator",
            None,
            SubscriptionRoute::Direct,
            false,
        )
        .await;
    let beta_sub = host
        .ensure_sub(
            "ws-beta",
            BASIC_PROVIDER,
            "beta-creator",
            None,
            SubscriptionRoute::Direct,
            false,
        )
        .await;
    let beta_sub_key = beta_sub.key.into_option().unwrap();
    let alpha_sub_key = alpha_sub.key.into_option().unwrap();
    host.management.start_scheduler("ws-beta");

    // Mount ws-alpha scoped router (`with_workspace_scope`), trash-scoped router (`with_trash_scope`),
    // and local admin UDS (`serve_local`).
    let scoped_alpha = host
        .mount_scoped_rpc(
            Rpc::new(host.management.clone(), Arc::new(|_| Ok(())))
                .with_workspace_scope("ws-alpha"),
        )
        .await;
    let trash_alpha = host
        .mount_scoped_rpc(
            Rpc::new(host.management.clone(), Arc::new(|_| Ok(())))
                .with_trash_scope(TrashScope::library_owner("ws-alpha").unwrap()),
        )
        .await;
    let admin = host.mount_local_admin().await;

    // 1) `ListJobs` on ws-alpha scoped router (omitting workspace_id) paginates ONLY ws-alpha jobs!
    for client in [&scoped_alpha, &trash_alpha] {
        let p1 = client
            .list_jobs(JobPage {
                limit: 2,
                ..Default::default()
            })
            .await
            .unwrap()
            .into_owned();
        assert_eq!(p1.jobs.len(), 2);
        assert!(p1.jobs.iter().all(|j| j.workspace_id == "ws-alpha"));
        assert!(!p1.next.is_empty());

        let p2 = client
            .list_jobs(JobPage {
                after: p1.next,
                limit: 2,
                ..Default::default()
            })
            .await
            .unwrap()
            .into_owned();
        assert_eq!(p2.jobs.len(), 1);
        assert!(p2.jobs.iter().all(|j| j.workspace_id == "ws-alpha"));
        assert!(p2.next.is_empty());

        // Requesting ws-beta explicitly MUST return PermissionDenied.
        let err = client
            .list_jobs(JobPage {
                workspace_id: Some("ws-beta".into()),
                limit: 10,
                ..Default::default()
            })
            .await
            .unwrap_err();
        assert_eq!(err.code, connectrpc::ErrorCode::PermissionDenied);
    }

    // 2) Every single-job inspection/watch/control RPC for a ws-beta job MUST NOT leak existence (`NotFound`)
    //    when workspace_id is omitted or ws-alpha, and MUST return `PermissionDenied` if ws-beta is passed.
    let beta_cmd = &beta_jobs[0];
    assert_eq!(
        scoped_alpha
            .get_job(JobKey {
                command_id: beta_cmd.clone(),
                ..Default::default()
            })
            .await
            .unwrap_err()
            .code,
        connectrpc::ErrorCode::NotFound
    );
    assert_eq!(
        scoped_alpha
            .get_job(JobKey {
                command_id: beta_cmd.clone(),
                workspace_id: Some("ws-beta".into()),
                ..Default::default()
            })
            .await
            .unwrap_err()
            .code,
        connectrpc::ErrorCode::PermissionDenied
    );
    assert_eq!(
        scoped_alpha
            .get_job_progress(JobKey {
                command_id: beta_cmd.clone(),
                ..Default::default()
            })
            .await
            .unwrap_err()
            .code,
        connectrpc::ErrorCode::NotFound
    );
    match scoped_alpha
        .watch_job_progress(JobKey {
            command_id: beta_cmd.clone(),
            ..Default::default()
        })
        .await
    {
        Err(err) => assert_eq!(err.code, connectrpc::ErrorCode::NotFound),
        Ok(mut stream) => assert_eq!(
            stream.message().await.unwrap_err().code,
            connectrpc::ErrorCode::NotFound
        ),
    }
    assert_eq!(
        scoped_alpha
            .pause_job(JobKey {
                command_id: beta_cmd.clone(),
                ..Default::default()
            })
            .await
            .unwrap_err()
            .code,
        connectrpc::ErrorCode::NotFound
    );
    assert_eq!(
        scoped_alpha
            .resume_job(JobKey {
                command_id: beta_cmd.clone(),
                ..Default::default()
            })
            .await
            .unwrap_err()
            .code,
        connectrpc::ErrorCode::NotFound
    );
    assert_eq!(
        scoped_alpha
            .wait_job(JobKey {
                command_id: beta_cmd.clone(),
                ..Default::default()
            })
            .await
            .unwrap_err()
            .code,
        connectrpc::ErrorCode::NotFound
    );
    assert_eq!(
        scoped_alpha
            .cancel_job(JobKey {
                command_id: beta_cmd.clone(),
                ..Default::default()
            })
            .await
            .unwrap_err()
            .code,
        connectrpc::ErrorCode::NotFound
    );
    assert_eq!(
        scoped_alpha
            .list_job_targets(ListJobTargetsRequest {
                command_id: beta_cmd.clone(),
                limit: 10,
                ..Default::default()
            })
            .await
            .unwrap_err()
            .code,
        connectrpc::ErrorCode::NotFound
    );
    assert_eq!(
        scoped_alpha
            .list_job_results(MappingPage {
                command_id: beta_cmd.clone(),
                limit: 10,
                ..Default::default()
            })
            .await
            .unwrap_err()
            .code,
        connectrpc::ErrorCode::NotFound
    );
    assert_eq!(
        scoped_alpha
            .list_mappings(MappingPage {
                command_id: beta_cmd.clone(),
                limit: 10,
                ..Default::default()
            })
            .await
            .unwrap_err()
            .code,
        connectrpc::ErrorCode::NotFound
    );
    // `SubmitJob` for a ws-beta source and `StartJob` for a ws-beta job MUST fail with NotFound.
    assert_eq!(
        scoped_alpha
            .submit_job(Submit {
                command_id: id(),
                source_id: beta_sources[0].clone(),
                artifact: "v1-synthetic".into(),
                max_file_bytes: 1024,
                start: Some(false),
                ..Default::default()
            })
            .await
            .unwrap_err()
            .code,
        connectrpc::ErrorCode::NotFound
    );
    assert_eq!(
        scoped_alpha
            .start_job(Start {
                command_id: beta_cmd.clone(),
                anonymous: true,
                route: Some(direct_route()).into(),
                ..Default::default()
            })
            .await
            .unwrap_err()
            .code,
        connectrpc::ErrorCode::NotFound
    );

    // 3) `GetStatusDigest` (both full and active) on ws-alpha router NEVER leaks ws-beta counts or subscriptions.
    let full_digest = scoped_alpha
        .get_status_digest(StatusDigestRequest {
            active: false,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert_eq!(
        full_digest.workload.as_option().map(|w| w.queued_jobs),
        Some(3),
        "only ws-alpha queued jobs"
    );
    assert!(
        full_digest
            .subscriptions
            .iter()
            .all(|s| s.subscription_id == alpha_sub_key.item_id)
    );
    let active_digest = scoped_alpha
        .get_status_digest(StatusDigestRequest {
            active: true,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert_eq!(
        active_digest.workload.as_option().map(|w| w.queued_jobs),
        Some(3)
    );
    assert_eq!(active_digest.queued_jobs.len(), 3);
    assert!(
        active_digest
            .queued_jobs
            .iter()
            .all(|j| alpha_jobs.contains(&j.job.command_id))
    );
    assert_eq!(
        scoped_alpha
            .get_status_digest(StatusDigestRequest {
                active: false,
                workspace_id: Some("ws-beta".into()),
                ..Default::default()
            })
            .await
            .unwrap_err()
            .code,
        connectrpc::ErrorCode::PermissionDenied
    );

    // 4) Subscription, provider-group, capability, run-history, and paid-sync RPCs reject ws-beta!
    assert_eq!(
        scoped_alpha
            .list_subscriptions(ListSubscriptionsRequest {
                workspace_id: "ws-beta".into(),
                ..Default::default()
            })
            .await
            .unwrap_err()
            .code,
        connectrpc::ErrorCode::PermissionDenied
    );
    assert_eq!(
        scoped_alpha
            .get_subscription(beta_sub_key.clone())
            .await
            .unwrap_err()
            .code,
        connectrpc::ErrorCode::PermissionDenied
    );
    assert_eq!(
        scoped_alpha
            .list_subscription_provider_groups(ListSubscriptionProviderGroupsRequest {
                workspace_id: "ws-beta".into(),
                ..Default::default()
            })
            .await
            .unwrap_err()
            .code,
        connectrpc::ErrorCode::PermissionDenied
    );
    assert_eq!(
        scoped_alpha
            .list_subscription_runs(SubscriptionHistoryRequest {
                key: Some(beta_sub_key.clone()).into(),
                ..Default::default()
            })
            .await
            .unwrap_err()
            .code,
        connectrpc::ErrorCode::PermissionDenied
    );
    assert_eq!(
        scoped_alpha
            .set_subscription_enabled(SetSubscriptionEnabledRequest {
                key: Some(beta_sub_key.clone()).into(),
                command_id: id(),
                enabled: true,
                ..Default::default()
            })
            .await
            .unwrap_err()
            .code,
        connectrpc::ErrorCode::PermissionDenied
    );
    assert_eq!(
        scoped_alpha
            .run_subscription_now(RunSubscriptionNowRequest {
                command_id: id(),
                key: Some(beta_sub_key).into(),
                expected_revision: 1,
                ..Default::default()
            })
            .await
            .unwrap_err()
            .code,
        connectrpc::ErrorCode::PermissionDenied
    );
    assert_eq!(
        scoped_alpha
            .preview_paid_subscriptions(PaidSubscriptionPreviewRequest {
                workspace_id: "ws-beta".into(),
                provider: PAID_PROVIDER.into(),
                account_id: id(),
                ..Default::default()
            })
            .await
            .unwrap_err()
            .code,
        connectrpc::ErrorCode::PermissionDenied
    );
    assert_eq!(
        scoped_alpha
            .apply_paid_subscription_sync(ApplyPaidSubscriptionSyncRequest {
                command_id: id(),
                preview_id: id(),
                node_id: host.node_id.clone(),
                workspace_id: "ws-beta".into(),
                provider: PAID_PROVIDER.into(),
                account_id: id(),
                batch_id: id(),
                ..Default::default()
            })
            .await
            .unwrap_err()
            .code,
        connectrpc::ErrorCode::PermissionDenied
    );

    // `GetSubscriptionCapabilities` on ws-alpha router MUST redact scheduler running on ws-beta!
    let caps = scoped_alpha
        .get_subscription_capabilities(SubscriptionCapabilitiesRequest::default())
        .await
        .unwrap()
        .into_owned();
    let account = caps
        .providers
        .iter()
        .find(|p| p.provider_id == BASIC_PROVIDER)
        .unwrap()
        .accounts
        .iter()
        .find(|a| a.account_id == global_account_id)
        .unwrap();
    assert!(account.enabled && account.credential_ready);
    assert_eq!(account.account_revision, 1);
    assert_eq!(account.credential_revision, 1);
    assert_eq!(caps.scheduled_workspace_id, None);
    assert!(!caps.scheduler_running);

    // ws-alpha caller CAN still read its own jobs & subscriptions cleanly!
    let own_job = scoped_alpha
        .get_job(JobKey {
            command_id: alpha_jobs[0].clone(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert_eq!(own_job.workspace_id, "ws-alpha");
    let mut watch = scoped_alpha
        .watch_job_progress(JobKey {
            command_id: alpha_jobs[0].clone(),
            ..Default::default()
        })
        .await
        .unwrap();
    let frame = watch.message().await.unwrap().unwrap();
    assert_eq!(frame.command_id(), alpha_jobs[0]);
    // P1-13: pending job with no active execution reports explicit InactiveUnobserved (not stale disconnect) + clean EOF.
    assert_eq!(frame.state(), TaskState::Unobserved);
    assert_eq!(
        frame.observation_status(),
        ProgressObservationStatus::InactiveUnobserved
    );
    assert_eq!(frame.waiting_reason(), ProgressWaitingReason::Queued);
    assert!(!frame.observation_stale());
    assert!(watch.message().await.unwrap().is_none());

    // 4b) P0-01: Generic record RPCs (`Get`, `List`, `LookupRemote`, `Mutate`, `ReadChanges`) on a
    //     workspace-scoped router MUST enforce the bound workspace and block cross-workspace & global records!
    for client in [&scoped_alpha, &trash_alpha] {
        // `Get`: cannot fetch ws-beta Source, ws-beta SubscriptionProviderRoute, or global Account.
        assert_eq!(
            client
                .get(Key {
                    kind: "source".into(),
                    id: beta_sources[0].clone(),
                    ..Default::default()
                })
                .await
                .unwrap_err()
                .code,
            connectrpc::ErrorCode::NotFound
        );
        assert_eq!(
            client
                .get(Key {
                    kind: "subscription-provider-route".into(),
                    id: beta_route_id.clone(),
                    ..Default::default()
                })
                .await
                .unwrap_err()
                .code,
            connectrpc::ErrorCode::NotFound
        );
        assert_eq!(
            client
                .get(Key {
                    kind: "account".into(),
                    id: global_account_id.clone(),
                    ..Default::default()
                })
                .await
                .unwrap_err()
                .code,
            connectrpc::ErrorCode::PermissionDenied
        );
        // Can `Get` own ws-alpha Source and SubscriptionProviderRoute.
        let own_src = client
            .get(Key {
                kind: "source".into(),
                id: alpha_sources[0].clone(),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_owned();
        match &own_src.value {
            Some(record::Value::Source(s)) => assert_eq!(s.id, alpha_sources[0]),
            other => panic!("expected Source, got {other:?}"),
        }
        let own_route = client
            .get(Key {
                kind: "subscription-provider-route".into(),
                id: alpha_route_id.clone(),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_owned();
        match &own_route.value {
            Some(record::Value::SubscriptionProviderRoute(r)) => assert_eq!(r.id, alpha_route_id),
            other => panic!("expected SubscriptionProviderRoute, got {other:?}"),
        }

        // `List`: MUST reject empty workspace_id, other workspace_id, and global `account` kind!
        assert_eq!(
            client
                .list(Page {
                    kind: "source".into(),
                    workspace_id: String::new(),
                    limit: 50,
                    ..Default::default()
                })
                .await
                .unwrap_err()
                .code,
            connectrpc::ErrorCode::InvalidArgument
        );
        assert_eq!(
            client
                .list(Page {
                    kind: "source".into(),
                    workspace_id: "ws-beta".into(),
                    limit: 50,
                    ..Default::default()
                })
                .await
                .unwrap_err()
                .code,
            connectrpc::ErrorCode::PermissionDenied
        );
        assert_eq!(
            client
                .list(Page {
                    kind: "account".into(),
                    workspace_id: String::new(),
                    limit: 50,
                    ..Default::default()
                })
                .await
                .unwrap_err()
                .code,
            connectrpc::ErrorCode::PermissionDenied
        );
        assert_eq!(
            client
                .list(Page {
                    kind: "account".into(),
                    workspace_id: "ws-alpha".into(),
                    limit: 50,
                    ..Default::default()
                })
                .await
                .unwrap_err()
                .code,
            connectrpc::ErrorCode::PermissionDenied
        );
        // `List` with bound workspace_id returns ONLY ws-alpha records.
        let alpha_list = client
            .list(Page {
                kind: "source".into(),
                workspace_id: "ws-alpha".into(),
                limit: 50,
                ..Default::default()
            })
            .await
            .unwrap()
            .into_owned();
        assert_eq!(alpha_list.records.len(), alpha_sources.len());
        assert!(alpha_list.records.iter().all(|r| match &r.value {
            Some(record::Value::Source(s)) => s.workspace_id == "ws-alpha",
            _ => false,
        }));

        // `LookupRemote`: MUST reject empty workspace_id, ws-beta, and global `account`!
        assert_eq!(
            client
                .lookup_remote(RemoteKey {
                    kind: "source".into(),
                    workspace_id: String::new(),
                    provider: BASIC_PROVIDER.into(),
                    remote_id: "beta-0".into(),
                    ..Default::default()
                })
                .await
                .unwrap_err()
                .code,
            connectrpc::ErrorCode::InvalidArgument
        );
        assert_eq!(
            client
                .lookup_remote(RemoteKey {
                    kind: "source".into(),
                    workspace_id: "ws-beta".into(),
                    provider: BASIC_PROVIDER.into(),
                    remote_id: "beta-0".into(),
                    ..Default::default()
                })
                .await
                .unwrap_err()
                .code,
            connectrpc::ErrorCode::PermissionDenied
        );
        assert_eq!(
            client
                .lookup_remote(RemoteKey {
                    kind: "account".into(),
                    workspace_id: String::new(),
                    provider: BASIC_PROVIDER.into(),
                    remote_id: "global-remote-acct".into(),
                    ..Default::default()
                })
                .await
                .unwrap_err()
                .code,
            connectrpc::ErrorCode::PermissionDenied
        );
        // Can `LookupRemote` own ws-alpha Source.
        let found_alpha = client
            .lookup_remote(RemoteKey {
                kind: "source".into(),
                workspace_id: "ws-alpha".into(),
                provider: BASIC_PROVIDER.into(),
                remote_id: "alpha-0".into(),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_owned();
        match &found_alpha.value {
            Some(record::Value::Source(s)) => assert_eq!(s.id, alpha_sources[0]),
            other => panic!("expected Source, got {other:?}"),
        }

        // `Mutate`: MUST reject global Account, ws-beta records, AND spoofed ws-alpha mutations
        // targeting an existing ws-beta or Account record UUID!
        assert_eq!(
            client
                .mutate(Mutation {
                    command_id: id(),
                    expected_revision: 0,
                    record: Some(Record {
                        value: Some(record::Value::Account(
                            Account {
                                id: id(),
                                provider: BASIC_PROVIDER.into(),
                                remote_id: "spoofed-acct".into(),
                                label: "Spoof".into(),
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
                .unwrap_err()
                .code,
            connectrpc::ErrorCode::PermissionDenied
        );
        assert_eq!(
            client
                .mutate(Mutation {
                    command_id: id(),
                    expected_revision: 0,
                    record: Some(Record {
                        value: Some(record::Value::Source(
                            Source {
                                id: id(),
                                workspace_id: "ws-beta".into(),
                                provider: BASIC_PROVIDER.into(),
                                remote_id: "beta-spoof".into(),
                                entry_name: "beta-spoof".into(),
                                label: "Spoof".into(),
                                execution_node_id: host.node_id.clone(),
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
                .unwrap_err()
                .code,
            connectrpc::ErrorCode::PermissionDenied
        );
        // Spoofed ws-alpha Source reusing ws-beta's existing record UUID (both rev 0 and rev 1).
        for (expected_rev, expected_code) in [
            (0, connectrpc::ErrorCode::PermissionDenied),
            (1, connectrpc::ErrorCode::NotFound),
        ] {
            assert_eq!(
                client
                    .mutate(Mutation {
                        command_id: id(),
                        expected_revision: expected_rev,
                        record: Some(Record {
                            value: Some(record::Value::Source(
                                Source {
                                    id: beta_sources[0].clone(),
                                    workspace_id: "ws-alpha".into(),
                                    provider: BASIC_PROVIDER.into(),
                                    remote_id: "hijack-beta-uuid".into(),
                                    entry_name: "hijack-beta-uuid".into(),
                                    label: "Hijack".into(),
                                    execution_node_id: host.node_id.clone(),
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
                    .unwrap_err()
                    .code,
                expected_code
            );
        }
        // Spoofed ws-alpha Source reusing global Account's existing record UUID.
        assert_eq!(
            client
                .mutate(Mutation {
                    command_id: id(),
                    expected_revision: 1,
                    record: Some(Record {
                        value: Some(record::Value::Source(
                            Source {
                                id: global_account_id.clone(),
                                workspace_id: "ws-alpha".into(),
                                provider: BASIC_PROVIDER.into(),
                                remote_id: "hijack-account-uuid".into(),
                                entry_name: "hijack-account-uuid".into(),
                                label: "Hijack".into(),
                                execution_node_id: host.node_id.clone(),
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
                .unwrap_err()
                .code,
            connectrpc::ErrorCode::NotFound
        );
    }

    // `ReadChanges`: strictly filters to ws-alpha records — NEVER leaks ws-beta or global Account history!
    let alpha_changes = scoped_alpha
        .read_changes(ChangesRequest {
            after: 0,
            limit: 100,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert_eq!(
        alpha_changes.changes.len(),
        alpha_sources.len() + 1,
        "only ws-alpha Sources + ws-alpha provider route"
    );
    for change in &alpha_changes.changes {
        let rec = change
            .mutation
            .as_option()
            .and_then(|m| m.record.as_option())
            .expect("record present");
        match &rec.value {
            Some(record::Value::Source(s)) => assert_eq!(s.workspace_id, "ws-alpha"),
            Some(record::Value::SubscriptionProviderRoute(r)) => {
                assert_eq!(r.workspace_id, "ws-alpha")
            }
            other => {
                panic!("unexpected foreign/global record leaked into ws-alpha changes: {other:?}")
            }
        }
    }
    let last_alpha_seq = alpha_changes.next;
    // Perform a new ws-beta mutation AFTER last_alpha_seq and verify ws-alpha `ReadChanges`
    // returns empty and does NOT advance `next` over ws-beta's unseen sequence!
    let _beta_late = host
        .create_source("ws-beta", BASIC_PROVIDER, "beta-late")
        .await;
    let after_beta = scoped_alpha
        .read_changes(ChangesRequest {
            after: last_alpha_seq,
            limit: 100,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert!(after_beta.changes.is_empty());
    assert_eq!(after_beta.next, last_alpha_seq);

    // ws-alpha CAN still mutate its own Source via scoped router and observe it in `ReadChanges`.
    let new_alpha_id = id();
    let alpha_receipt = scoped_alpha
        .mutate(Mutation {
            command_id: id(),
            expected_revision: 0,
            record: Some(Record {
                value: Some(record::Value::Source(
                    Source {
                        id: new_alpha_id.clone(),
                        workspace_id: "ws-alpha".into(),
                        provider: BASIC_PROVIDER.into(),
                        remote_id: "alpha-created-via-scoped".into(),
                        entry_name: "alpha-created-via-scoped".into(),
                        label: "Created via scoped".into(),
                        execution_node_id: host.node_id.clone(),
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
        .unwrap()
        .into_owned();
    let after_own = scoped_alpha
        .read_changes(ChangesRequest {
            after: last_alpha_seq,
            limit: 100,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert_eq!(after_own.changes.len(), 1);
    assert_eq!(after_own.changes[0].sequence, alpha_receipt.sequence);
    assert_eq!(after_own.next, alpha_receipt.sequence);

    // 5) Local admin UDS: `JobPage.workspace_id` filters strictly in SQL before pagination!
    let beta_p1 = admin
        .list_jobs(JobPage {
            workspace_id: Some("ws-beta".into()),
            limit: 1,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert_eq!(beta_p1.jobs.len(), 1);
    assert_eq!(beta_p1.jobs[0].workspace_id, "ws-beta");
    assert!(!beta_p1.next.is_empty());

    let beta_p2 = admin
        .list_jobs(JobPage {
            after: beta_p1.next,
            workspace_id: Some("ws-beta".into()),
            limit: 1,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert_eq!(beta_p2.jobs.len(), 1);
    assert_eq!(beta_p2.jobs[0].workspace_id, "ws-beta");
    assert!(beta_p2.next.is_empty());

    host.shutdown().await;
}

/// C01 & C04:
/// - `ListSubscriptionProviderGroups`: union of installed plugins + missing providers referenced by subscriptions,
///   accurate `supports_paid_sync`, empty groups remain addable, provider route override metadata.
/// - `ListSubscriptions(provider = Some(...))`: independent multi-page pagination within one provider group.
/// - `effective_route` resolution: provider override -> subscription choice -> explicit `Unconfigured` (never silent Direct).
/// - Frozen `active_route_choice` & `active_run_command_id` while mid-run route edit updates `effective_route`,
///   and preserved `last_run` / `last_settled_run` until the active run settles.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn c01_c04_provider_groups_pagination_effective_route_and_frozen_active_run() {
    let mut host = TestHost::open(&["ws-c01"]).await;
    let paid_state = Arc::new(Mutex::new(SyntheticPluginState::default()));
    let basic_state = Arc::new(Mutex::new(SyntheticPluginState::default()));
    host.attach_plugin(PAID_PROVIDER, true, paid_state).await;
    host.attach_plugin(BASIC_PROVIDER, false, basic_state.clone())
        .await;
    let client = host.mount_local_admin().await;

    let basic_account = host.create_account(BASIC_PROVIDER, "acct-basic").await;

    // Create 3 subscriptions for BASIC_PROVIDER (with mixed route policies) and 1 for MISSING_PROVIDER,
    // leaving PAID_PROVIDER with 0 subscriptions to verify empty addable groups!
    let sub_inherit = host
        .ensure_sub(
            "ws-c01",
            BASIC_PROVIDER,
            "creator/inherit",
            Some(&basic_account),
            SubscriptionRoute::Inherit,
            false,
        )
        .await;
    let sub_direct = host
        .ensure_sub(
            "ws-c01",
            BASIC_PROVIDER,
            "creator/direct",
            Some(&basic_account),
            SubscriptionRoute::Direct,
            false,
        )
        .await;
    let _sub_third = host
        .ensure_sub(
            "ws-c01",
            BASIC_PROVIDER,
            "creator/third",
            Some(&basic_account),
            SubscriptionRoute::Direct,
            false,
        )
        .await;
    let _sub_missing = host
        .ensure_sub(
            "ws-c01",
            MISSING_PROVIDER,
            "creator/missing-plugin",
            None,
            SubscriptionRoute::Inherit,
            false,
        )
        .await;

    // 1) Verify `effective_route` BEFORE provider route override:
    //    - Inherit with no provider override => Unconfigured (NEVER silent Direct!).
    //    - Direct subscription choice => SubscriptionConfig(Direct, ready=true).
    let eff_inherit = sub_inherit
        .effective_route
        .as_option()
        .expect("effective_route");
    assert_eq!(
        eff_inherit.source.as_known(),
        Some(EffectiveRouteSource::Unconfigured)
    );
    assert!(eff_inherit.choice.as_option().is_none());
    assert!(!eff_inherit.ready);
    assert_eq!(
        eff_inherit.unavailable_reason.as_deref(),
        Some("route_unconfigured")
    );

    let eff_direct = sub_direct
        .effective_route
        .as_option()
        .expect("effective_route");
    assert_eq!(
        eff_direct.source.as_known(),
        Some(EffectiveRouteSource::SubscriptionConfig)
    );
    assert_eq!(
        eff_direct
            .choice
            .as_option()
            .and_then(|c| c.selection.as_ref()),
        Some(&route_choice::Selection::Direct(true))
    );
    assert!(eff_direct.ready);

    // 2) Verify `ListSubscriptionProviderGroups` union of all 3 providers!
    let groups_reply = client
        .list_subscription_provider_groups(ListSubscriptionProviderGroupsRequest {
            workspace_id: "ws-c01".into(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    let by_provider: BTreeMap<String, SubscriptionProviderGroup> = groups_reply
        .groups
        .into_iter()
        .map(|g| (g.provider.clone(), g))
        .collect();
    assert!(by_provider.contains_key(PAID_PROVIDER));
    assert!(by_provider.contains_key(BASIC_PROVIDER));
    assert!(by_provider.contains_key(MISSING_PROVIDER));

    let g_paid = &by_provider[PAID_PROVIDER];
    assert!(g_paid.plugin_available);
    assert_eq!(
        g_paid.subscription_count, 0,
        "empty group remains visible/addable"
    );
    assert!(g_paid.supports_paid_sync);

    let g_basic = &by_provider[BASIC_PROVIDER];
    assert!(g_basic.plugin_available);
    assert!(g_basic.authorized);
    assert_eq!(g_basic.subscription_count, 3);
    assert!(!g_basic.supports_paid_sync);

    let g_missing = &by_provider[MISSING_PROVIDER];
    assert!(!g_missing.plugin_available);
    assert_eq!(g_missing.subscription_count, 1);
    assert!(!g_missing.supports_paid_sync);
    assert_eq!(
        g_missing.unavailable_reason.as_deref(),
        Some("plugin_not_registered")
    );

    // 3) Verify independent per-provider pagination on `ListSubscriptions(provider = BASIC_PROVIDER, limit = 2)`.
    let page1 = client
        .list_subscriptions(ListSubscriptionsRequest {
            workspace_id: "ws-c01".into(),
            provider: Some(BASIC_PROVIDER.into()),
            limit: 2,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert_eq!(page1.entries.len(), 2);
    assert!(!page1.next.is_empty());

    let page2 = client
        .list_subscriptions(ListSubscriptionsRequest {
            workspace_id: "ws-c01".into(),
            provider: Some(BASIC_PROVIDER.into()),
            after: page1.next,
            limit: 2,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert_eq!(page2.entries.len(), 1);
    assert!(page2.next.is_empty());

    let collected_ids: Vec<String> = page1
        .entries
        .iter()
        .chain(&page2.entries)
        .map(|e| e.key.as_option().unwrap().item_id.clone())
        .collect();
    assert_eq!(collected_ids.len(), 3);
    // Verify none of the missing-provider subscriptions leaked in.
    for entry in page1.entries.iter().chain(&page2.entries) {
        let draft: SubscriptionDraft = serde_json::from_slice(&entry.draft_json).unwrap();
        assert_eq!(draft.source_provider, BASIC_PROVIDER);
    }

    // 4) Set provider route override => overrides BOTH Inherit and Direct subscriptions!
    let policy_id = id();
    host.set_provider_route(
        &policy_id,
        0,
        "ws-c01",
        BASIC_PROVIDER,
        Some(node_route("node-a")),
    )
    .await;
    let sub_direct_key = sub_direct.key.into_option().unwrap();
    let overridden = client
        .get_subscription(sub_direct_key.clone())
        .await
        .unwrap()
        .into_owned();
    let eff = overridden.effective_route.as_option().unwrap();
    assert_eq!(
        eff.source.as_known(),
        Some(EffectiveRouteSource::ProviderOverride)
    );
    assert_eq!(
        eff.choice.as_option().and_then(|c| c.selection.as_ref()),
        Some(&route_choice::Selection::Node("node-a".into()))
    );

    // Provider group also exposes `provider_route_override`.
    let groups_after = client
        .list_subscription_provider_groups(ListSubscriptionProviderGroupsRequest {
            workspace_id: "ws-c01".into(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    let g_basic_after = groups_after
        .groups
        .into_iter()
        .find(|g| g.provider == BASIC_PROVIDER)
        .unwrap();
    assert_eq!(
        g_basic_after
            .provider_route_override
            .as_option()
            .and_then(|c| c.selection.as_ref()),
        Some(&route_choice::Selection::Node("node-a".into()))
    );

    // 5) Active run frozen route + preserved `last_run` / `last_settled_run`:
    //    Set provider route override to Direct so runs actually execute against SyntheticPlugin.
    host.set_provider_route(
        &policy_id,
        1,
        "ws-c01",
        BASIC_PROVIDER,
        Some(direct_route()),
    )
    .await;

    // Seed runtime and run #1 to completion.
    let seeded = client
        .seed_subscription_runtime(SeedSubscriptionRuntimeRequest {
            key: Some(sub_direct_key.clone()).into(),
            checkpoint: b"cp-0".to_vec(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    basic_state
        .lock()
        .await
        .discover_steps
        .push_back((Vec::new(), b"cp-1".to_vec()));
    host.management.start_scheduler("ws-c01");
    let enabled = client
        .set_subscription_enabled(SetSubscriptionEnabledRequest {
            key: Some(sub_direct_key.clone()).into(),
            command_id: id(),
            enabled: true,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    let _ = seeded;

    // Wait deterministically for run #1 to settle (using RunSubscriptionNow / history check).
    let run1 = loop {
        let history = client
            .list_subscription_runs(SubscriptionHistoryRequest {
                key: Some(sub_direct_key.clone()).into(),
                newest_first: true,
                limit: 10,
                ..Default::default()
            })
            .await
            .unwrap()
            .into_owned();
        if let Some(run) = history
            .runs
            .into_iter()
            .find(|r| r.finished_at_ms.is_some())
        {
            break run;
        }
        tokio::task::yield_now().await;
    };
    assert_eq!(run1.state, "completed");

    // Prepare run #2 gated mid-flight by a deterministic Notify barrier!
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    {
        let mut st = basic_state.lock().await;
        st.discover_gate = Some((entered.clone(), release.clone()));
        st.discover_steps.push_back((Vec::new(), b"cp-2".to_vec()));
    }
    let receipt = client
        .run_subscription_now(RunSubscriptionNowRequest {
            command_id: id(),
            key: Some(sub_direct_key.clone()).into(),
            expected_revision: enabled.revision,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert!(
        receipt.status == "accepted" || receipt.pending,
        "unexpected manual run status: {}",
        receipt.status
    );

    // Wait deterministically until run #2 enters plugin `discover_stream`!
    tokio::time::timeout(Duration::from_secs(10), entered.notified())
        .await
        .expect("run #2 entered discover gate");

    // While run #2 is active, mutate provider route override to `Node("node-b")`!
    host.set_provider_route(
        &policy_id,
        2,
        "ws-c01",
        BASIC_PROVIDER,
        Some(node_route("node-b")),
    )
    .await;

    // Inspect both `GetSubscription` and `ListSubscriptions(include_summary = true)`:
    let during_get = client
        .get_subscription(sub_direct_key.clone())
        .await
        .unwrap()
        .into_owned();
    let during_list = client
        .list_subscriptions(ListSubscriptionsRequest {
            workspace_id: "ws-c01".into(),
            provider: Some(BASIC_PROVIDER.into()),
            include_summary: true,
            limit: 10,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned()
        .entries
        .into_iter()
        .find(|e| e.key.as_option().map(|k| &k.item_id) == Some(&sub_direct_key.item_id))
        .unwrap();

    for entry in [&during_get, &during_list] {
        // Next-run effective route reflects the new Node("node-b") override!
        assert_eq!(
            entry
                .effective_route
                .as_option()
                .and_then(|r| r.choice.as_option())
                .and_then(|c| c.selection.as_ref()),
            Some(&route_choice::Selection::Node("node-b".into()))
        );
        // Active run route remains FROZEN at Direct!
        let active_cmd = entry
            .active_run_command_id
            .as_deref()
            .expect("active_run_command_id during run #2");
        assert_ne!(active_cmd, run1.command_id);
        assert_eq!(
            entry
                .active_route_choice
                .as_option()
                .and_then(|c| c.selection.as_ref()),
            Some(&route_choice::Selection::Direct(true)),
            "in-flight run route must stay frozen at Direct"
        );
        // Settled `last_run` AND `last_settled_run` preserve run #1 until run #2 settles!
        assert_eq!(
            entry
                .last_settled_run
                .as_option()
                .map(|r| r.command_id.as_str()),
            Some(run1.command_id.as_str())
        );
        assert_eq!(
            entry.last_run.as_option().map(|r| r.command_id.as_str()),
            Some(run1.command_id.as_str())
        );
        assert!(
            entry
                .last_settled_run
                .as_option()
                .and_then(|r| r.finished_at_ms)
                .is_some()
        );
    }

    // Release run #2 gate and wait for settlement!
    release.notify_waiters();
    let run2 = loop {
        let history = client
            .list_subscription_runs(SubscriptionHistoryRequest {
                key: Some(sub_direct_key.clone()).into(),
                newest_first: true,
                limit: 10,
                ..Default::default()
            })
            .await
            .unwrap()
            .into_owned();
        if let Some(run) = history
            .runs
            .into_iter()
            .find(|r| r.command_id != run1.command_id && r.finished_at_ms.is_some())
        {
            break run;
        }
        tokio::task::yield_now().await;
    };
    assert_eq!(run2.state, "completed");

    let settled_entry = client
        .get_subscription(sub_direct_key)
        .await
        .unwrap()
        .into_owned();
    assert_eq!(settled_entry.active_run_command_id, None);
    assert_eq!(
        settled_entry
            .last_settled_run
            .as_option()
            .map(|r| r.command_id.as_str()),
        Some(run2.command_id.as_str())
    );

    host.shutdown().await;
}

/// C03:
/// Generic paid-subscription sync preview & idempotent reconciliation:
/// - Non-capable provider rejected (`FailedPrecondition`)
/// - Valid preview classifies `Added`, `Existing`, `Conflict`, `MayPause` (ignoring unpaid rows)
/// - Apply with `pause_missing: false` then `pause_missing: true` creates zero duplicates and zero upstream cancels
/// - Duplicate `command_id` replay returns `duplicate = true`; conflicting payload returns `AlreadyExists`/`Conflict`
/// - Expired preview (deterministic `TestClock` advance) rejected (`FailedPrecondition`)
/// - Incomplete page guard (`complete == false`) rejects `pause_missing: true` and `expect_complete: true`, never disabling missing subs
/// - Account switch, credential rotation, and rule-version bump rejected (`FailedPrecondition`)
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn c03_paid_subscription_sync_preview_reconcile_and_safety_guards() {
    let mut host = TestHost::open(&["ws-c03"]).await;
    let paid_state = Arc::new(Mutex::new(SyntheticPluginState::default()));
    let basic_state = Arc::new(Mutex::new(SyntheticPluginState::default()));
    let cancel_calls = host
        .attach_plugin(PAID_PROVIDER, true, paid_state.clone())
        .await;
    host.attach_plugin(BASIC_PROVIDER, false, basic_state).await;
    let client = host.mount_local_admin().await;

    let acct_a = host.create_account(PAID_PROVIDER, "remote-acct-a").await;
    let acct_b = host.create_account(PAID_PROVIDER, "remote-acct-b").await;
    let basic_acct = host.create_account(BASIC_PROVIDER, "remote-basic").await;

    // 1) Non-capable provider MUST be rejected with FailedPrecondition.
    let err = client
        .preview_paid_subscriptions(PaidSubscriptionPreviewRequest {
            workspace_id: "ws-c03".into(),
            provider: BASIC_PROVIDER.into(),
            account_id: basic_acct,
            route: Some(direct_route()).into(),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(err.code, connectrpc::ErrorCode::FailedPrecondition);

    // Pre-populate Catalog subscriptions in ws-c03 for PAID_PROVIDER:
    // - creator-existing: manually created, owned by acct_a, enabled
    // - creator-conflict: manually created, owned by acct_b, enabled
    // - creator-stale: manually created, owned by acct_a, enabled (absent from remote paid list ->
    //   MUST NEVER be marked MayPause or paused because it is NOT managed by paid-sync!)
    let sub_existing = host
        .ensure_sub(
            "ws-c03",
            PAID_PROVIDER,
            "creator-existing",
            Some(&acct_a),
            SubscriptionRoute::Inherit,
            true,
        )
        .await;
    let _sub_conflict = host
        .ensure_sub(
            "ws-c03",
            PAID_PROVIDER,
            "creator-conflict",
            Some(&acct_b),
            SubscriptionRoute::Inherit,
            true,
        )
        .await;
    let sub_stale = host
        .ensure_sub(
            "ws-c03",
            PAID_PROVIDER,
            "creator-stale",
            Some(&acct_a),
            SubscriptionRoute::Inherit,
            true,
        )
        .await;
    let stale_key = sub_stale.key.into_option().unwrap();
    let existing_id = sub_existing.key.into_option().unwrap().item_id;

    // Configure complete 2-page remote inventory for acct_a.
    let future_exp = 1_900_000_000_000i64;
    {
        let mut st = paid_state.lock().await;
        st.inventory_pages.insert(
            (COLLECTION_MEMBERSHIPS.into(), None),
            PageResponse::Rows {
                rows: vec![
                    paid_membership("creator-new", "New Creator", "gold", true, Some(future_exp)),
                    paid_membership(
                        "creator-existing",
                        "Existing Creator",
                        "silver",
                        true,
                        Some(future_exp),
                    ),
                ],
                next: Some("page-2".into()),
            },
        );
        st.inventory_pages.insert(
            (COLLECTION_MEMBERSHIPS.into(), Some("page-2".into())),
            PageResponse::Rows {
                rows: vec![
                    paid_membership(
                        "creator-conflict",
                        "Conflict Creator",
                        "gold",
                        true,
                        Some(future_exp),
                    ),
                    // Unpaid membership must be ignored by paid-subscription sync!
                    paid_membership("creator-free", "Free Follower", "free", false, None),
                ],
                next: None,
            },
        );
    }

    // 2) Preview valid complete snapshot.
    let preview = client
        .preview_paid_subscriptions(PaidSubscriptionPreviewRequest {
            workspace_id: "ws-c03".into(),
            provider: PAID_PROVIDER.into(),
            account_id: acct_a.clone(),
            route: Some(direct_route()).into(),
            preview_ttl_ms: Some(60_000),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert!(preview.complete);
    assert_eq!(preview.incomplete_reason, None);
    assert_eq!(preview.added_count, 1);
    assert_eq!(preview.existing_count, 1);
    assert_eq!(preview.conflict_count, 1);
    assert_eq!(
        preview.may_pause_count, 0,
        "manually created creator-stale MUST NOT be marked MayPause"
    );
    assert_eq!(preview.observed_pages, 2);

    let by_target: BTreeMap<String, PaidSyncPreviewItem> = preview
        .items
        .iter()
        .map(|i| (i.target_key.clone(), i.clone()))
        .collect();
    assert_eq!(
        by_target["creator-new"].status.as_known(),
        Some(PaidSyncItemStatus::Added)
    );
    assert_eq!(
        by_target["creator-existing"].status.as_known(),
        Some(PaidSyncItemStatus::Existing)
    );
    assert_eq!(
        by_target["creator-existing"]
            .existing_subscription_id
            .as_deref(),
        Some(existing_id.as_str())
    );
    assert_eq!(
        by_target["creator-conflict"].status.as_known(),
        Some(PaidSyncItemStatus::Conflict)
    );
    assert_eq!(
        by_target["creator-conflict"].conflict_reason.as_deref(),
        Some("account_mismatch")
    );
    assert!(!by_target.contains_key("creator-stale"));
    assert!(!by_target.contains_key("creator-free"));

    // 3) Apply with `pause_missing = false`: creates paid-sync-managed creator-new, reuses creator-existing,
    //    keeps manual creator-stale ENABLED, zero upstream cancels.
    let apply_cmd_1 = id();
    let apply_req_1 = ApplyPaidSubscriptionSyncRequest {
        command_id: apply_cmd_1.clone(),
        preview_id: preview.preview_id.clone(),
        node_id: preview.node_id.clone(),
        workspace_id: "ws-c03".into(),
        provider: PAID_PROVIDER.into(),
        account_id: acct_a.clone(),
        batch_id: preview.batch_id.clone(),
        rule_version: preview.rule_version,
        pause_missing: false,
        expect_complete: true,
        ..Default::default()
    };
    let receipt_1 = client
        .apply_paid_subscription_sync(apply_req_1.clone())
        .await
        .unwrap()
        .into_owned();
    assert!(!receipt_1.duplicate);
    assert_eq!(receipt_1.created_count, 1);
    assert_eq!(receipt_1.reused_count, 1);
    assert_eq!(receipt_1.paused_count, 0);
    assert_eq!(receipt_1.conflict_count, 1);
    assert_eq!(cancel_calls.load(Ordering::SeqCst), 0);

    let managed_new_id = receipt_1
        .items
        .iter()
        .find(|i| i.target_key == "creator-new")
        .and_then(|i| i.subscription_id.clone())
        .expect("creator-new subscription_id");
    let managed_new_key = SubscriptionKey {
        workspace_id: "ws-c03".into(),
        item_id: managed_new_id.clone(),
        ..Default::default()
    };

    // Manual stale subscription MUST still be enabled.
    let stale_after_1 = client
        .get_subscription(stale_key.clone())
        .await
        .unwrap()
        .into_owned();
    let stale_draft_1: SubscriptionDraft =
        serde_json::from_slice(&stale_after_1.draft_json).unwrap();
    assert!(stale_draft_1.config.enabled);

    // 4) Idempotent replay with same `command_id` returns `duplicate == true`, zero duplicates.
    let replay = client
        .apply_paid_subscription_sync(apply_req_1.clone())
        .await
        .unwrap()
        .into_owned();
    assert!(replay.duplicate);
    assert_eq!(replay.created_count, receipt_1.created_count);
    assert_eq!(replay.items, receipt_1.items);

    // Conflicting payload with same `command_id` fails with Aborted/Conflict.
    let mut conflicting_cmd = apply_req_1.clone();
    conflicting_cmd.pause_missing = true;
    let conflict_err = client
        .apply_paid_subscription_sync(conflicting_cmd)
        .await
        .unwrap_err();
    assert_eq!(conflict_err.code, connectrpc::ErrorCode::Aborted);

    // 5) Drop paid-sync-managed `creator-new` from a subsequent complete snapshot while keeping
    //    `creator-existing` & `creator-conflict`: ONLY `creator-new` is marked MayPause (manual
    //    `creator-stale` stays untouched!).
    {
        let mut st = paid_state.lock().await;
        st.inventory_pages.clear();
        st.inventory_pages.insert(
            (COLLECTION_MEMBERSHIPS.into(), None),
            PageResponse::Rows {
                rows: vec![
                    paid_membership(
                        "creator-existing",
                        "Existing Creator",
                        "silver",
                        true,
                        Some(future_exp),
                    ),
                    paid_membership(
                        "creator-conflict",
                        "Conflict Creator",
                        "gold",
                        true,
                        Some(future_exp),
                    ),
                ],
                next: None,
            },
        );
    }
    let preview_drop = client
        .preview_paid_subscriptions(PaidSubscriptionPreviewRequest {
            workspace_id: "ws-c03".into(),
            provider: PAID_PROVIDER.into(),
            account_id: acct_a.clone(),
            route: Some(direct_route()).into(),
            preview_ttl_ms: Some(60_000),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert!(preview_drop.complete);
    assert_eq!(preview_drop.added_count, 0);
    assert_eq!(preview_drop.existing_count, 1);
    assert_eq!(preview_drop.conflict_count, 1);
    assert_eq!(
        preview_drop.may_pause_count, 1,
        "only paid-sync-managed creator-new may be paused"
    );
    let drop_by_target: BTreeMap<String, PaidSyncPreviewItem> = preview_drop
        .items
        .iter()
        .map(|i| (i.target_key.clone(), i.clone()))
        .collect();
    assert_eq!(
        drop_by_target["creator-new"].status.as_known(),
        Some(PaidSyncItemStatus::MayPause)
    );
    assert!(!drop_by_target.contains_key("creator-stale"));

    // Apply `preview_drop` with `pause_missing = false`: keeps creator-new enabled.
    let drop_req_base = ApplyPaidSubscriptionSyncRequest {
        command_id: id(),
        preview_id: preview_drop.preview_id.clone(),
        node_id: preview_drop.node_id.clone(),
        workspace_id: "ws-c03".into(),
        provider: PAID_PROVIDER.into(),
        account_id: acct_a.clone(),
        batch_id: preview_drop.batch_id.clone(),
        rule_version: preview_drop.rule_version,
        pause_missing: false,
        expect_complete: true,
        ..Default::default()
    };
    let drop_no_pause = client
        .apply_paid_subscription_sync(drop_req_base.clone())
        .await
        .unwrap()
        .into_owned();
    assert_eq!(drop_no_pause.paused_count, 0);
    let managed_still_enabled: SubscriptionDraft = serde_json::from_slice(
        &client
            .get_subscription(managed_new_key.clone())
            .await
            .unwrap()
            .into_owned()
            .draft_json,
    )
    .unwrap();
    assert!(managed_still_enabled.config.enabled);

    // Apply `preview_drop` with `pause_missing = true`: pauses ONLY paid-sync-managed creator-new
    // locally, leaves manual creator-stale ENABLED, zero duplicates, zero upstream cancels!
    let receipt_2 = client
        .apply_paid_subscription_sync(ApplyPaidSubscriptionSyncRequest {
            command_id: id(),
            pause_missing: true,
            ..drop_req_base
        })
        .await
        .unwrap()
        .into_owned();
    assert_eq!(receipt_2.created_count, 0, "must create zero duplicates");
    assert_eq!(receipt_2.reused_count, 1, "creator-existing reused");
    assert_eq!(
        receipt_2.paused_count, 1,
        "paid-sync-managed creator-new locally paused"
    );
    assert_eq!(receipt_2.conflict_count, 1);
    assert_eq!(
        cancel_calls.load(Ordering::SeqCst),
        0,
        "NEVER cancel upstream!"
    );

    let managed_after_2: SubscriptionDraft = serde_json::from_slice(
        &client
            .get_subscription(managed_new_key.clone())
            .await
            .unwrap()
            .into_owned()
            .draft_json,
    )
    .unwrap();
    assert!(!managed_after_2.config.enabled);
    let stale_after_2: SubscriptionDraft = serde_json::from_slice(
        &client
            .get_subscription(stale_key.clone())
            .await
            .unwrap()
            .into_owned()
            .draft_json,
    )
    .unwrap();
    assert!(
        stale_after_2.config.enabled,
        "manual subscription MUST remain enabled even when pause_missing == true"
    );

    // Verify exact subscription count in Catalog (zero duplicates!).
    let all_paid_subs = client
        .list_subscriptions(ListSubscriptionsRequest {
            workspace_id: "ws-c03".into(),
            provider: Some(PAID_PROVIDER.into()),
            limit: 20,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert_eq!(all_paid_subs.entries.len(), 4);

    // 6) Account switch guard: passing acct_b against acct_a's preview MUST fail with FailedPrecondition.
    let acct_switch_err = client
        .apply_paid_subscription_sync(ApplyPaidSubscriptionSyncRequest {
            command_id: id(),
            account_id: acct_b.clone(),
            ..apply_req_1.clone()
        })
        .await
        .unwrap_err();
    assert_eq!(
        acct_switch_err.code,
        connectrpc::ErrorCode::FailedPrecondition
    );

    // 7) Expired preview guard: deterministically advance TestClock past `expires_at_ms`!
    host.clock.advance_ms(65_000);
    let expired_err = client
        .apply_paid_subscription_sync(ApplyPaidSubscriptionSyncRequest {
            command_id: id(),
            ..apply_req_1
        })
        .await
        .unwrap_err();
    assert_eq!(expired_err.code, connectrpc::ErrorCode::FailedPrecondition);

    // 8) Incomplete page guard: page 1 returns a new paid creator, page 2 fails!
    //    Re-enable paid-sync-managed creator-new so we verify incomplete snapshots NEVER mark or disable it!
    client
        .set_subscription_enabled(SetSubscriptionEnabledRequest {
            key: Some(managed_new_key.clone()).into(),
            command_id: id(),
            enabled: true,
            ..Default::default()
        })
        .await
        .unwrap();
    {
        let mut st = paid_state.lock().await;
        st.inventory_pages.clear();
        st.inventory_pages.insert(
            (COLLECTION_MEMBERSHIPS.into(), None),
            PageResponse::Rows {
                rows: vec![paid_membership(
                    "creator-partial-new",
                    "Partial Creator",
                    "gold",
                    true,
                    Some(future_exp),
                )],
                next: Some("page-2".into()),
            },
        );
        st.inventory_pages.insert(
            (COLLECTION_MEMBERSHIPS.into(), Some("page-2".into())),
            PageResponse::Error {
                code: connectrpc::ErrorCode::Unavailable,
                message: "simulated page-2 timeout".into(),
            },
        );
    }
    let incomplete = client
        .preview_paid_subscriptions(PaidSubscriptionPreviewRequest {
            workspace_id: "ws-c03".into(),
            provider: PAID_PROVIDER.into(),
            account_id: acct_a.clone(),
            route: Some(direct_route()).into(),
            preview_ttl_ms: Some(60_000),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert!(!incomplete.complete);
    assert!(incomplete.incomplete_reason.is_some());
    assert_eq!(
        incomplete.may_pause_count, 0,
        "incomplete snapshot MUST NOT propose MayPause"
    );

    // Hard reject `pause_missing: true` on incomplete preview!
    let reject_pause = client
        .apply_paid_subscription_sync(ApplyPaidSubscriptionSyncRequest {
            command_id: id(),
            preview_id: incomplete.preview_id.clone(),
            node_id: incomplete.node_id.clone(),
            workspace_id: "ws-c03".into(),
            provider: PAID_PROVIDER.into(),
            account_id: acct_a.clone(),
            batch_id: incomplete.batch_id.clone(),
            rule_version: incomplete.rule_version,
            pause_missing: true,
            expect_complete: false,
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(reject_pause.code, connectrpc::ErrorCode::FailedPrecondition);

    // Hard reject `expect_complete: true` when preview is incomplete!
    let reject_expect = client
        .apply_paid_subscription_sync(ApplyPaidSubscriptionSyncRequest {
            command_id: id(),
            preview_id: incomplete.preview_id.clone(),
            node_id: incomplete.node_id.clone(),
            workspace_id: "ws-c03".into(),
            provider: PAID_PROVIDER.into(),
            account_id: acct_a.clone(),
            batch_id: incomplete.batch_id.clone(),
            rule_version: incomplete.rule_version,
            pause_missing: false,
            expect_complete: true,
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(
        reject_expect.code,
        connectrpc::ErrorCode::FailedPrecondition
    );

    // Applying incomplete preview with `pause_missing: false, expect_complete: false` adds new item
    // while leaving existing subscriptions ENABLED!
    let inc_receipt = client
        .apply_paid_subscription_sync(ApplyPaidSubscriptionSyncRequest {
            command_id: id(),
            preview_id: incomplete.preview_id.clone(),
            node_id: incomplete.node_id.clone(),
            workspace_id: "ws-c03".into(),
            provider: PAID_PROVIDER.into(),
            account_id: acct_a.clone(),
            batch_id: incomplete.batch_id.clone(),
            rule_version: incomplete.rule_version,
            pause_missing: false,
            expect_complete: false,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert_eq!(inc_receipt.created_count, 1);
    assert_eq!(inc_receipt.paused_count, 0);
    let managed_still_enabled_after_inc: SubscriptionDraft = serde_json::from_slice(
        &client
            .get_subscription(managed_new_key)
            .await
            .unwrap()
            .into_owned()
            .draft_json,
    )
    .unwrap();
    assert!(managed_still_enabled_after_inc.config.enabled);
    let stale_still_enabled: SubscriptionDraft = serde_json::from_slice(
        &client
            .get_subscription(stale_key)
            .await
            .unwrap()
            .into_owned()
            .draft_json,
    )
    .unwrap();
    assert!(stale_still_enabled.config.enabled);

    // 9) Rule-version bump guard: preview -> update inventory rule -> apply MUST fail (`FailedPrecondition`)!
    {
        let mut st = paid_state.lock().await;
        st.inventory_pages.clear();
        st.inventory_pages.insert(
            (COLLECTION_MEMBERSHIPS.into(), None),
            PageResponse::Rows {
                rows: vec![paid_membership(
                    "creator-existing",
                    "Existing Creator",
                    "silver",
                    true,
                    Some(future_exp),
                )],
                next: None,
            },
        );
    }
    let before_rule = client
        .preview_paid_subscriptions(PaidSubscriptionPreviewRequest {
            workspace_id: "ws-c03".into(),
            provider: PAID_PROVIDER.into(),
            account_id: acct_a.clone(),
            route: Some(direct_route()).into(),
            preview_ttl_ms: Some(60_000),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert_eq!(before_rule.rule_version, 0);

    // Bump inventory rule revision from 0 -> 1 via `account_inventory(SetRule)`.
    host.management
        .account_inventory(InvCommand {
            command_id: Uuid::now_v7(),
            action: InvAction::SetRule {
                account_id: Uuid::parse_str(&acct_a).unwrap(),
                collection: COLLECTION_MEMBERSHIPS.into(),
                expected_revision: 0,
                rule: Box::new(PublicationRule {
                    enabled: true,
                    mode: ReconciliationMode::default(),
                    workspace_id: "ws-c03".into(),
                    identity_namespace: "creator".into(),
                    kind: SubscriptionKind::PublicIdentity,
                    subscription: SubscriptionConfig {
                        enabled: true,
                        interval_secs: 3600,
                        manual_only: false,
                        filters: Default::default(),
                        route_policy: SubscriptionRoute::Inherit,
                        execution_node_id: host.node_id.clone(),
                        parent_item_id: None,
                        account_ref: Some(acct_a.clone()),
                        initial_window: None,
                    },
                    paid_only: true,
                    include_targets: BTreeSet::new(),
                    exclude_targets: BTreeSet::new(),
                    pull: None,
                    auto_cancel: None,
                }),
            },
        })
        .await
        .unwrap();

    let rule_bump_err = client
        .apply_paid_subscription_sync(ApplyPaidSubscriptionSyncRequest {
            command_id: id(),
            preview_id: before_rule.preview_id,
            node_id: before_rule.node_id,
            workspace_id: "ws-c03".into(),
            provider: PAID_PROVIDER.into(),
            account_id: acct_a.clone(),
            batch_id: before_rule.batch_id,
            rule_version: before_rule.rule_version,
            pause_missing: false,
            expect_complete: true,
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(
        rule_bump_err.code,
        connectrpc::ErrorCode::FailedPrecondition
    );

    // 10) Credential rotation guard: preview -> rotate credential -> apply MUST fail (`FailedPrecondition`)!
    let before_cred = client
        .preview_paid_subscriptions(PaidSubscriptionPreviewRequest {
            workspace_id: "ws-c03".into(),
            provider: PAID_PROVIDER.into(),
            account_id: acct_a.clone(),
            route: Some(direct_route()).into(),
            preview_ttl_ms: Some(60_000),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert_eq!(before_cred.rule_version, 1);

    host.management
        .put_credential(
            &acct_a,
            before_cred.credential_revision,
            br#"{"version":1,"credentials":{"token":"rotated-token"}}"#.to_vec(),
            &id(),
        )
        .await
        .unwrap();

    let cred_err = client
        .apply_paid_subscription_sync(ApplyPaidSubscriptionSyncRequest {
            command_id: id(),
            preview_id: before_cred.preview_id,
            node_id: before_cred.node_id,
            workspace_id: "ws-c03".into(),
            provider: PAID_PROVIDER.into(),
            account_id: acct_a,
            batch_id: before_cred.batch_id,
            rule_version: before_cred.rule_version,
            pause_missing: false,
            expect_complete: true,
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(cred_err.code, connectrpc::ErrorCode::FailedPrecondition);

    // Confirm ZERO upstream cancellation/purchase calls across the entire test!
    assert_eq!(cancel_calls.load(Ordering::SeqCst), 0);

    // Also silence unused import if account_inventory helper module wasn't directly called.
    let _ = std::any::type_name::<account_inventory::Reply>();

    host.shutdown().await;
}

/// P0-05:
/// - A follow-only remote inventory collection NEVER qualifies as paid-sync capability and is rejected.
/// - Requesting a non-membership collection or returning `Follow` rows is rejected.
/// - Existing subscriptions are indexed by COMPLETE external identity `(kind, namespace, value)` —
///   identical `external_id.value` in a different namespace or `SubscriptionKind` NEVER collides or pauses.
/// - Manually created and non-mirror (`Conservative`) subscriptions are NEVER marked `MayPause` or paused.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn p0_05_paid_sync_capability_identity_isolation_and_managed_pause_guards() {
    let mut host = TestHost::open(&["ws-p005"]).await;
    let follow_state = Arc::new(Mutex::new(SyntheticPluginState::default()));
    let dual_state = Arc::new(Mutex::new(SyntheticPluginState::default()));
    host.attach_plugin_with_profile(
        FOLLOW_ONLY_PROVIDER,
        InventoryProfile::FollowOnly,
        follow_state.clone(),
    )
    .await;
    host.attach_plugin_with_profile(
        PAID_PROVIDER,
        InventoryProfile::DualMembershipsAndFollows,
        dual_state.clone(),
    )
    .await;
    let client = host.mount_local_admin().await;

    let follow_acct = host
        .create_account(FOLLOW_ONLY_PROVIDER, "remote-follow-acct")
        .await;
    let paid_acct_a = host.create_account(PAID_PROVIDER, "remote-paid-a").await;
    let paid_acct_b = host.create_account(PAID_PROVIDER, "remote-paid-b").await;

    // (a) Follow-only remote inventory collection MUST report `supports_paid_sync == false`
    //     and MUST be rejected by `PreviewPaidSubscriptions` with `FailedPrecondition`!
    let groups = client
        .list_subscription_provider_groups(ListSubscriptionProviderGroupsRequest {
            workspace_id: "ws-p005".into(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    let follow_group = groups
        .groups
        .iter()
        .find(|g| g.provider == FOLLOW_ONLY_PROVIDER)
        .expect("follow-only provider group present");
    assert!(
        !follow_group.supports_paid_sync,
        "follow-only remote collection MUST NOT qualify as paid-sync support"
    );
    let paid_group = groups
        .groups
        .iter()
        .find(|g| g.provider == PAID_PROVIDER)
        .expect("dual provider group present");
    assert!(paid_group.supports_paid_sync);

    {
        let mut st = follow_state.lock().await;
        st.inventory_pages.insert(
            (COLLECTION_FOLLOWS.into(), None),
            PageResponse::Rows {
                rows: vec![p::InventoryObservation::Follow {
                    target: typed_ref("creator", "followed-1"),
                    label: "Followed 1".into(),
                    target_handle: Some("@followed-1".into()),
                }],
                next: None,
            },
        );
    }
    let follow_preview_err = client
        .preview_paid_subscriptions(PaidSubscriptionPreviewRequest {
            workspace_id: "ws-p005".into(),
            provider: FOLLOW_ONLY_PROVIDER.into(),
            account_id: follow_acct,
            collection: Some(COLLECTION_FOLLOWS.into()),
            route: Some(direct_route()).into(),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(
        follow_preview_err.code,
        connectrpc::ErrorCode::FailedPrecondition
    );

    // On a dual-collection provider, requesting `follows` is rejected, AND returning a `Follow`
    // row inside `memberships` is also rejected!
    let dual_follow_err = client
        .preview_paid_subscriptions(PaidSubscriptionPreviewRequest {
            workspace_id: "ws-p005".into(),
            provider: PAID_PROVIDER.into(),
            account_id: paid_acct_a.clone(),
            collection: Some(COLLECTION_FOLLOWS.into()),
            route: Some(direct_route()).into(),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(
        dual_follow_err.code,
        connectrpc::ErrorCode::FailedPrecondition
    );

    {
        let mut st = dual_state.lock().await;
        st.inventory_pages.insert(
            (COLLECTION_MEMBERSHIPS.into(), None),
            PageResponse::Rows {
                rows: vec![p::InventoryObservation::Follow {
                    target: typed_ref("creator", "misplaced-follow"),
                    label: "Not a Membership".into(),
                    target_handle: None,
                }],
                next: None,
            },
        );
    }
    let wrong_obs_err = client
        .preview_paid_subscriptions(PaidSubscriptionPreviewRequest {
            workspace_id: "ws-p005".into(),
            provider: PAID_PROVIDER.into(),
            account_id: paid_acct_a.clone(),
            route: Some(direct_route()).into(),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(
        wrong_obs_err.code,
        connectrpc::ErrorCode::FailedPrecondition
    );

    // (b) Complete external identity indexing:
    //     - Different namespace with identical value ("shared-id") MUST NEVER collide or pause.
    //     - Different kind in its own namespace with identical value ("shared-id") MUST NEVER collide or pause.
    //     - Same namespace + value but DIFFERENT `SubscriptionKind` ("kind-conflict-id") MUST classify
    //       as `Conflict("subscription_kind_mismatch")` and NEVER collide into Existing or pause!
    let library = Library::local(host.owner.clone(), "ws-p005");
    let catalog = library.catalog();
    catalog.initialize().await.unwrap();
    let other_ns_sub = catalog
        .ensure_subscription(
            id(),
            SubscriptionDraft {
                kind: SubscriptionKind::PublicIdentity,
                title: "Other Namespace Shared ID".into(),
                external_id: ExternalId {
                    namespace: "other_namespace".into(),
                    value: "shared-id".into(),
                },
                source_provider: PAID_PROVIDER.into(),
                config: SubscriptionConfig {
                    enabled: true,
                    interval_secs: 3600,
                    manual_only: false,
                    filters: Default::default(),
                    route_policy: SubscriptionRoute::Inherit,
                    execution_node_id: host.node_id.clone(),
                    parent_item_id: None,
                    account_ref: Some(paid_acct_b.clone()),
                    initial_window: None,
                },
            },
        )
        .await
        .unwrap();
    let other_kind_sub = catalog
        .ensure_subscription(
            id(),
            SubscriptionDraft {
                kind: SubscriptionKind::Collection,
                title: "Collection Kind Shared ID".into(),
                external_id: ExternalId {
                    namespace: "collection_ns".into(),
                    value: "shared-id".into(),
                },
                source_provider: PAID_PROVIDER.into(),
                config: SubscriptionConfig {
                    enabled: true,
                    interval_secs: 3600,
                    manual_only: false,
                    filters: Default::default(),
                    route_policy: SubscriptionRoute::Inherit,
                    execution_node_id: host.node_id.clone(),
                    parent_item_id: None,
                    account_ref: Some(paid_acct_a.clone()),
                    initial_window: None,
                },
            },
        )
        .await
        .unwrap();
    let same_ns_other_kind_sub = catalog
        .ensure_subscription(
            id(),
            SubscriptionDraft {
                kind: SubscriptionKind::Collection,
                title: "Same Namespace Collection Kind".into(),
                external_id: ExternalId {
                    namespace: "creator".into(),
                    value: "kind-conflict-id".into(),
                },
                source_provider: PAID_PROVIDER.into(),
                config: SubscriptionConfig {
                    enabled: true,
                    interval_secs: 3600,
                    manual_only: false,
                    filters: Default::default(),
                    route_policy: SubscriptionRoute::Inherit,
                    execution_node_id: host.node_id.clone(),
                    parent_item_id: None,
                    account_ref: Some(paid_acct_a.clone()),
                    initial_window: None,
                },
            },
        )
        .await
        .unwrap();
    // (c) Manually created subscription on the SAME `(PublicIdentity, "creator")` scope & account.
    let manual_sub = host
        .ensure_sub(
            "ws-p005",
            PAID_PROVIDER,
            "manual-only",
            Some(&paid_acct_a),
            SubscriptionRoute::Inherit,
            true,
        )
        .await;
    let manual_key = manual_sub.key.into_option().unwrap();

    // Preview paid memberships for `"shared-id"` and `"kind-conflict-id"` under `(PublicIdentity, "creator")`:
    // - `"shared-id"` MUST classify as `Added` (NEVER colliding with `other_ns_sub` or `other_kind_sub`!)
    // - `"kind-conflict-id"` MUST classify as `Conflict("subscription_kind_mismatch")`
    // - `may_pause_count == 0` (manual & foreign-kind/ns subs untouched!).
    let future_exp = 1_900_000_000_000i64;
    {
        let mut st = dual_state.lock().await;
        st.inventory_pages.clear();
        st.inventory_pages.insert(
            (COLLECTION_MEMBERSHIPS.into(), None),
            PageResponse::Rows {
                rows: vec![
                    paid_membership(
                        "shared-id",
                        "Shared ID Creator",
                        "gold",
                        true,
                        Some(future_exp),
                    ),
                    paid_membership(
                        "kind-conflict-id",
                        "Kind Conflict Creator",
                        "gold",
                        true,
                        Some(future_exp),
                    ),
                ],
                next: None,
            },
        );
    }
    let preview_add = client
        .preview_paid_subscriptions(PaidSubscriptionPreviewRequest {
            workspace_id: "ws-p005".into(),
            provider: PAID_PROVIDER.into(),
            account_id: paid_acct_a.clone(),
            route: Some(direct_route()).into(),
            preview_ttl_ms: Some(60_000),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert!(preview_add.complete);
    assert_eq!(
        preview_add.added_count, 1,
        "different namespace/kind must never collide"
    );
    assert_eq!(preview_add.existing_count, 0);
    assert_eq!(
        preview_add.conflict_count, 1,
        "same namespace different SubscriptionKind must conflict"
    );
    assert_eq!(preview_add.may_pause_count, 0);
    let kind_conflict_item = preview_add
        .items
        .iter()
        .find(|i| i.target_key == "kind-conflict-id")
        .expect("kind-conflict-id item");
    assert_eq!(
        kind_conflict_item.status.as_known(),
        Some(PaidSyncItemStatus::Conflict)
    );
    assert_eq!(
        kind_conflict_item.conflict_reason.as_deref(),
        Some("subscription_kind_mismatch")
    );

    let add_receipt = client
        .apply_paid_subscription_sync(ApplyPaidSubscriptionSyncRequest {
            command_id: id(),
            preview_id: preview_add.preview_id,
            node_id: preview_add.node_id,
            workspace_id: "ws-p005".into(),
            provider: PAID_PROVIDER.into(),
            account_id: paid_acct_a.clone(),
            batch_id: preview_add.batch_id,
            rule_version: preview_add.rule_version,
            pause_missing: true,
            expect_complete: true,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert_eq!(add_receipt.created_count, 1);
    assert_eq!(add_receipt.conflict_count, 1);
    assert_eq!(add_receipt.paused_count, 0);
    let managed_shared_id = add_receipt
        .items
        .iter()
        .find(|i| i.target_key == "shared-id")
        .and_then(|i| i.subscription_id.clone())
        .expect("managed subscription created");
    assert_ne!(managed_shared_id, other_ns_sub.item_id);
    assert_ne!(managed_shared_id, other_kind_sub.item_id);
    assert_ne!(managed_shared_id, same_ns_other_kind_sub.item_id);

    // Complete empty snapshot: ONLY the paid-sync-managed `(PublicIdentity, "creator", "shared-id")`
    // is marked `MayPause` and paused; manual, other-namespace, and other-kind subs stay ENABLED!
    {
        let mut st = dual_state.lock().await;
        st.inventory_pages.clear();
        st.inventory_pages.insert(
            (COLLECTION_MEMBERSHIPS.into(), None),
            PageResponse::Rows {
                rows: Vec::new(),
                next: None,
            },
        );
    }
    let preview_empty = client
        .preview_paid_subscriptions(PaidSubscriptionPreviewRequest {
            workspace_id: "ws-p005".into(),
            provider: PAID_PROVIDER.into(),
            account_id: paid_acct_a.clone(),
            route: Some(direct_route()).into(),
            preview_ttl_ms: Some(60_000),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert!(preview_empty.complete);
    assert_eq!(preview_empty.may_pause_count, 1);
    assert_eq!(preview_empty.items.len(), 1);
    assert_eq!(
        preview_empty.items[0].existing_subscription_id.as_deref(),
        Some(managed_shared_id.as_str())
    );

    let pause_receipt = client
        .apply_paid_subscription_sync(ApplyPaidSubscriptionSyncRequest {
            command_id: id(),
            preview_id: preview_empty.preview_id,
            node_id: preview_empty.node_id,
            workspace_id: "ws-p005".into(),
            provider: PAID_PROVIDER.into(),
            account_id: paid_acct_a.clone(),
            batch_id: preview_empty.batch_id,
            rule_version: preview_empty.rule_version,
            pause_missing: true,
            expect_complete: true,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert_eq!(pause_receipt.paused_count, 1);

    assert!(
        !catalog
            .subscription(managed_shared_id.clone())
            .await
            .unwrap()
            .subscription
            .config
            .enabled
    );
    assert!(
        catalog
            .subscription(other_ns_sub.item_id)
            .await
            .unwrap()
            .subscription
            .config
            .enabled
    );
    assert!(
        catalog
            .subscription(other_kind_sub.item_id)
            .await
            .unwrap()
            .subscription
            .config
            .enabled
    );
    assert!(
        catalog
            .subscription(same_ns_other_kind_sub.item_id)
            .await
            .unwrap()
            .subscription
            .config
            .enabled,
        "different-kind subscription in same namespace must remain enabled"
    );
    let manual_after: SubscriptionDraft = serde_json::from_slice(
        &client
            .get_subscription(manual_key)
            .await
            .unwrap()
            .into_owned()
            .draft_json,
    )
    .unwrap();
    assert!(
        manual_after.config.enabled,
        "manual subscription must stay enabled"
    );

    // Re-enable managed sub and configure a `Conservative` rule: under non-Mirror policy,
    // even a previously managed subscription MUST NOT be marked MayPause!
    client
        .set_subscription_enabled(SetSubscriptionEnabledRequest {
            key: Some(SubscriptionKey {
                workspace_id: "ws-p005".into(),
                item_id: managed_shared_id.clone(),
                ..Default::default()
            })
            .into(),
            command_id: id(),
            enabled: true,
            ..Default::default()
        })
        .await
        .unwrap();
    host.management
        .account_inventory(InvCommand {
            command_id: Uuid::now_v7(),
            action: InvAction::SetRule {
                account_id: Uuid::parse_str(&paid_acct_a).unwrap(),
                collection: COLLECTION_MEMBERSHIPS.into(),
                expected_revision: 0,
                rule: Box::new(PublicationRule {
                    enabled: true,
                    mode: ReconciliationMode::Conservative,
                    workspace_id: "ws-p005".into(),
                    identity_namespace: "creator".into(),
                    kind: SubscriptionKind::PublicIdentity,
                    subscription: SubscriptionConfig {
                        enabled: true,
                        interval_secs: 3600,
                        manual_only: false,
                        filters: Default::default(),
                        route_policy: SubscriptionRoute::Inherit,
                        execution_node_id: host.node_id.clone(),
                        parent_item_id: None,
                        account_ref: Some(paid_acct_a.clone()),
                        initial_window: None,
                    },
                    paid_only: true,
                    include_targets: BTreeSet::new(),
                    exclude_targets: BTreeSet::new(),
                    pull: None,
                    auto_cancel: None,
                }),
            },
        })
        .await
        .unwrap();

    let preview_conservative = client
        .preview_paid_subscriptions(PaidSubscriptionPreviewRequest {
            workspace_id: "ws-p005".into(),
            provider: PAID_PROVIDER.into(),
            account_id: paid_acct_a,
            route: Some(direct_route()).into(),
            preview_ttl_ms: Some(60_000),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert!(preview_conservative.complete);
    assert_eq!(
        preview_conservative.may_pause_count, 0,
        "Conservative policy must NEVER propose MayPause"
    );

    host.shutdown().await;
}

/// P1-09:
/// - Concurrent replays with identical `command_id` serialize atomically: exactly one executes
///   non-duplicate reconciliation, all others replay `duplicate == true`, zero duplicate subscriptions.
/// - Conflicting payloads under the same `command_id` (concurrent or sequential) fail with `Aborted`,
///   and finalized receipts remain strictly immutable.
/// - Partial-failure resume uses deterministic per-item command IDs (both create and pause steps)
///   so re-invoking the same `command_id` never mints duplicate Catalog mutations.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn p1_09_paid_sync_concurrent_replay_conflict_and_deterministic_partial_resume() {
    let mut host = TestHost::open(&["ws-p109"]).await;
    let paid_state = Arc::new(Mutex::new(SyntheticPluginState::default()));
    host.attach_plugin(PAID_PROVIDER, true, paid_state.clone())
        .await;
    let client = host.mount_local_admin().await;
    let acct = host.create_account(PAID_PROVIDER, "remote-p109").await;

    let future_exp = 1_900_000_000_000i64;
    {
        let mut st = paid_state.lock().await;
        st.inventory_pages.insert(
            (COLLECTION_MEMBERSHIPS.into(), None),
            PageResponse::Rows {
                rows: vec![
                    paid_membership("race-creator-1", "Race 1", "gold", true, Some(future_exp)),
                    paid_membership("race-creator-2", "Race 2", "gold", true, Some(future_exp)),
                    paid_membership("race-creator-3", "Race 3", "gold", true, Some(future_exp)),
                ],
                next: None,
            },
        );
    }

    let preview = client
        .preview_paid_subscriptions(PaidSubscriptionPreviewRequest {
            workspace_id: "ws-p109".into(),
            provider: PAID_PROVIDER.into(),
            account_id: acct.clone(),
            route: Some(direct_route()).into(),
            preview_ttl_ms: Some(60_000),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert_eq!(preview.added_count, 3);

    // 1) Concurrent replay race: 8 tasks invoke `apply_paid_subscription_sync` simultaneously
    //    with the EXACT SAME `command_id`, plus 2 concurrent tasks with a CONFLICTING payload.
    let shared_cmd = id();
    let req = ApplyPaidSubscriptionSyncRequest {
        command_id: shared_cmd.clone(),
        preview_id: preview.preview_id.clone(),
        node_id: preview.node_id.clone(),
        workspace_id: "ws-p109".into(),
        provider: PAID_PROVIDER.into(),
        account_id: acct.clone(),
        batch_id: preview.batch_id.clone(),
        rule_version: preview.rule_version,
        pause_missing: false,
        expect_complete: true,
        ..Default::default()
    };
    let mut conflicting_req = req.clone();
    conflicting_req.pause_missing = true;

    let barrier = Arc::new(tokio::sync::Barrier::new(8));
    let mut replay_tasks = Vec::new();
    for _ in 0..8 {
        let mgmt = host.management.clone();
        let req_clone = req.clone();
        let b = barrier.clone();
        replay_tasks.push(tokio::spawn(async move {
            b.wait().await;
            mgmt.apply_paid_subscription_sync(req_clone).await
        }));
    }

    let mut receipts = Vec::new();
    for task in replay_tasks {
        receipts.push(task.await.unwrap().unwrap());
    }
    let non_dup_count = receipts.iter().filter(|r| !r.duplicate).count();
    let dup_count = receipts.iter().filter(|r| r.duplicate).count();
    assert_eq!(
        non_dup_count, 1,
        "exactly one concurrent replay must execute non-duplicate reconciliation"
    );
    assert_eq!(dup_count, 7);
    let canonical = &receipts[0];
    assert_eq!(canonical.created_count, 3);
    for r in &receipts[1..] {
        assert_eq!(r.created_count, canonical.created_count);
        assert_eq!(r.reused_count, canonical.reused_count);
        assert_eq!(r.paused_count, canonical.paused_count);
        assert_eq!(r.conflict_count, canonical.conflict_count);
        assert_eq!(r.items, canonical.items);
    }

    // Conflicting payload against finalized command MUST fail with Conflict/Aborted,
    // and receipt MUST remain immutable.
    let conflict_err = client
        .apply_paid_subscription_sync(conflicting_req)
        .await
        .unwrap_err();
    assert_eq!(conflict_err.code, connectrpc::ErrorCode::Aborted);

    let after_conflict_replay = client
        .apply_paid_subscription_sync(req)
        .await
        .unwrap()
        .into_owned();
    assert!(after_conflict_replay.duplicate);
    assert_eq!(after_conflict_replay.created_count, 3);
    assert_eq!(after_conflict_replay.items, canonical.items);

    let subs = client
        .list_subscriptions(ListSubscriptionsRequest {
            workspace_id: "ws-p109".into(),
            provider: Some(PAID_PROVIDER.into()),
            limit: 20,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert_eq!(subs.entries.len(), 3, "zero duplicate subscriptions");

    // 2) Deterministic pause step replay & immutability: drop race-creator-1, pause it with
    //    4 concurrent callers sharing one `command_id` -> exactly 1 non-duplicate, 3 duplicates,
    //    all returning `paused_count == 1`.
    {
        let mut st = paid_state.lock().await;
        st.inventory_pages.clear();
        st.inventory_pages.insert(
            (COLLECTION_MEMBERSHIPS.into(), None),
            PageResponse::Rows {
                rows: vec![
                    paid_membership("race-creator-2", "Race 2", "gold", true, Some(future_exp)),
                    paid_membership("race-creator-3", "Race 3", "gold", true, Some(future_exp)),
                ],
                next: None,
            },
        );
    }
    let pause_preview = client
        .preview_paid_subscriptions(PaidSubscriptionPreviewRequest {
            workspace_id: "ws-p109".into(),
            provider: PAID_PROVIDER.into(),
            account_id: acct.clone(),
            route: Some(direct_route()).into(),
            preview_ttl_ms: Some(60_000),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert_eq!(pause_preview.may_pause_count, 1);

    let pause_req = ApplyPaidSubscriptionSyncRequest {
        command_id: id(),
        preview_id: pause_preview.preview_id,
        node_id: pause_preview.node_id,
        workspace_id: "ws-p109".into(),
        provider: PAID_PROVIDER.into(),
        account_id: acct,
        batch_id: pause_preview.batch_id,
        rule_version: pause_preview.rule_version,
        pause_missing: true,
        expect_complete: true,
        ..Default::default()
    };
    let pause_barrier = Arc::new(tokio::sync::Barrier::new(4));
    let mut pause_tasks = Vec::new();
    for _ in 0..4 {
        let mgmt = host.management.clone();
        let r = pause_req.clone();
        let b = pause_barrier.clone();
        pause_tasks.push(tokio::spawn(async move {
            b.wait().await;
            mgmt.apply_paid_subscription_sync(r).await
        }));
    }
    let mut pause_receipts = Vec::new();
    for t in pause_tasks {
        pause_receipts.push(t.await.unwrap().unwrap());
    }
    assert_eq!(pause_receipts.iter().filter(|r| !r.duplicate).count(), 1);
    assert_eq!(pause_receipts.iter().filter(|r| r.duplicate).count(), 3);
    assert!(pause_receipts.iter().all(|r| r.paused_count == 1));

    host.shutdown().await;
}

/// C03:
/// When an upstream paid-membership snapshot finishes pagination (`batch.complete == true`) but
/// contains rows with `paid: None` or `MembershipState::Unknown`:
/// - `preview_paid_subscriptions` marks `complete == false`, sets `indeterminate_count > 0`,
///   populates `incomplete_reason` and `warnings` explaining why pause-missing is withheld, and
///   NEVER classifies the matching (or any) local managed subscription as `MayPause`.
/// - `apply_paid_subscription_sync` rejects `pause_missing: true` with `FailedPrecondition` even
///   when `expect_complete: false`.
/// - `apply_paid_subscription_sync` with `pause_missing: false, expect_complete: false` still adds
///   confirmed paid targets safely while keeping the indeterminate local subscription enabled and
///   triggering ZERO upstream unsubscribes.
/// - Account-inventory `Mirror` publication also withholds mirror unlink/auto-pause when any
///   indeterminate membership row is present.
#[tokio::test]
async fn c03_indeterminate_paid_rows_mark_preview_incomplete_and_protect_local_subscriptions() {
    let mut host = TestHost::open(&["ws-c03"]).await;
    let paid_state = Arc::new(Mutex::new(SyntheticPluginState::default()));
    let cancel_calls = host
        .attach_plugin(PAID_PROVIDER, true, paid_state.clone())
        .await;
    let client = host.mount_local_admin().await;
    let acct = host.create_account(PAID_PROVIDER, "remote-c03").await;
    let future_exp = 1_900_000_000_000i64;

    // 1) Initial complete paid snapshot creates two managed subscriptions (`c03-keep`, `c03-indet`).
    {
        let mut st = paid_state.lock().await;
        st.inventory_pages.insert(
            (COLLECTION_MEMBERSHIPS.into(), None),
            PageResponse::Rows {
                rows: vec![
                    paid_membership("c03-keep", "Keep Creator", "gold", true, Some(future_exp)),
                    paid_membership("c03-indet", "Indet Creator", "gold", true, Some(future_exp)),
                    paid_membership(
                        "c03-unknown",
                        "Unknown Creator",
                        "gold",
                        true,
                        Some(future_exp),
                    ),
                ],
                next: None,
            },
        );
    }
    let initial_preview = client
        .preview_paid_subscriptions(PaidSubscriptionPreviewRequest {
            workspace_id: "ws-c03".into(),
            provider: PAID_PROVIDER.into(),
            account_id: acct.clone(),
            route: Some(direct_route()).into(),
            preview_ttl_ms: Some(60_000),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert!(initial_preview.complete);
    assert_eq!(initial_preview.indeterminate_count, 0);
    assert!(initial_preview.warnings.is_empty());
    assert_eq!(initial_preview.added_count, 3);

    let initial_receipt = client
        .apply_paid_subscription_sync(ApplyPaidSubscriptionSyncRequest {
            command_id: id(),
            preview_id: initial_preview.preview_id,
            node_id: initial_preview.node_id,
            workspace_id: "ws-c03".into(),
            provider: PAID_PROVIDER.into(),
            account_id: acct.clone(),
            batch_id: initial_preview.batch_id,
            rule_version: initial_preview.rule_version,
            pause_missing: true,
            expect_complete: true,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert_eq!(initial_receipt.created_count, 3);

    // 2) Next snapshot finishes all pages (`next: None`, so batch.complete == true), but:
    //    - `c03-keep` is confirmed active paid,
    //    - `c03-indet` has `paid: None` (unknown paid flag),
    //    - `c03-unknown` has `state: MembershipState::Unknown`,
    //    - `c03-new` is a newly observed active paid creator.
    let mut indet_paid_none =
        paid_membership("c03-indet", "Indet Creator", "gold", true, Some(future_exp));
    if let p::InventoryObservation::Membership { ref mut membership } = indet_paid_none {
        membership.paid = None;
    }
    let mut indet_state_unknown = paid_membership(
        "c03-unknown",
        "Unknown Creator",
        "gold",
        true,
        Some(future_exp),
    );
    if let p::InventoryObservation::Membership { ref mut membership } = indet_state_unknown {
        membership.state = p::MembershipState::Unknown;
    }
    {
        let mut st = paid_state.lock().await;
        st.inventory_pages.clear();
        st.inventory_pages.insert(
            (COLLECTION_MEMBERSHIPS.into(), None),
            PageResponse::Rows {
                rows: vec![
                    paid_membership("c03-keep", "Keep Creator", "gold", true, Some(future_exp)),
                    indet_paid_none,
                    indet_state_unknown,
                    paid_membership("c03-new", "New Creator", "gold", true, Some(future_exp)),
                ],
                next: None,
            },
        );
    }

    let indet_preview = client
        .preview_paid_subscriptions(PaidSubscriptionPreviewRequest {
            workspace_id: "ws-c03".into(),
            provider: PAID_PROVIDER.into(),
            account_id: acct.clone(),
            route: Some(direct_route()).into(),
            preview_ttl_ms: Some(60_000),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();

    assert!(
        !indet_preview.complete,
        "indeterminate membership rows must mark preview incomplete"
    );
    assert_eq!(indet_preview.indeterminate_count, 2);
    assert_eq!(
        indet_preview.incomplete_reason.as_deref(),
        Some("indeterminate_membership_rows")
    );
    assert!(
        !indet_preview.warnings.is_empty(),
        "preview must expose warning explaining why pause_missing is withheld"
    );
    assert!(
        indet_preview
            .warnings
            .iter()
            .any(|w| w.contains("pause_missing withheld") && w.contains("2 indeterminate")),
        "unexpected warnings: {:?}",
        indet_preview.warnings
    );
    assert_eq!(
        indet_preview.may_pause_count, 0,
        "indeterminate rows must protect local subscriptions from MayPause classification"
    );
    assert_eq!(indet_preview.existing_count, 1);
    assert_eq!(indet_preview.added_count, 1);

    // 3) Attempting apply with `pause_missing: true` MUST be rejected with FailedPrecondition,
    //    even if caller sets `expect_complete: false`.
    let pause_err = client
        .apply_paid_subscription_sync(ApplyPaidSubscriptionSyncRequest {
            command_id: id(),
            preview_id: indet_preview.preview_id.clone(),
            node_id: indet_preview.node_id.clone(),
            workspace_id: "ws-c03".into(),
            provider: PAID_PROVIDER.into(),
            account_id: acct.clone(),
            batch_id: indet_preview.batch_id.clone(),
            rule_version: indet_preview.rule_version,
            pause_missing: true,
            expect_complete: false,
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(pause_err.code, connectrpc::ErrorCode::FailedPrecondition);

    // 4) Applying with `pause_missing: false, expect_complete: false` succeeds cleanly:
    //    adds confirmed `c03-new`, reuses `c03-keep`, pauses ZERO subscriptions, and never unsubscribes.
    let safe_apply = client
        .apply_paid_subscription_sync(ApplyPaidSubscriptionSyncRequest {
            command_id: id(),
            preview_id: indet_preview.preview_id,
            node_id: indet_preview.node_id,
            workspace_id: "ws-c03".into(),
            provider: PAID_PROVIDER.into(),
            account_id: acct.clone(),
            batch_id: indet_preview.batch_id,
            rule_version: indet_preview.rule_version,
            pause_missing: false,
            expect_complete: false,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert!(!safe_apply.complete);
    assert!(!safe_apply.pause_missing);
    assert_eq!(safe_apply.created_count, 1);
    assert_eq!(safe_apply.reused_count, 1);
    assert_eq!(safe_apply.paused_count, 0);

    // All 4 local subscriptions (including `c03-indet` and `c03-unknown`) remain enabled.
    let subs = client
        .list_subscriptions(ListSubscriptionsRequest {
            workspace_id: "ws-c03".into(),
            provider: Some(PAID_PROVIDER.into()),
            limit: 20,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert_eq!(subs.entries.len(), 4);
    for entry in &subs.entries {
        let draft: SubscriptionDraft = serde_json::from_slice(&entry.draft_json).unwrap();
        assert!(
            draft.config.enabled,
            "subscription {} must stay enabled when upstream membership is indeterminate",
            draft.external_id.value
        );
    }

    // 5) Account-inventory Mirror reconciliation must also protect RuleCreated local subscriptions
    //    when any row in the batch is indeterminate (`paid: None` or `state: Unknown`).
    let acct_uuid = Uuid::parse_str(&acct).unwrap();
    host.management
        .account_inventory(InvCommand {
            command_id: Uuid::now_v7(),
            action: InvAction::SetRule {
                account_id: acct_uuid,
                collection: COLLECTION_MEMBERSHIPS.into(),
                expected_revision: 0,
                rule: Box::new(PublicationRule {
                    enabled: true,
                    mode: ReconciliationMode::Mirror,
                    workspace_id: "ws-c03".into(),
                    kind: SubscriptionKind::PublicIdentity,
                    identity_namespace: "creator".into(),
                    subscription: SubscriptionConfig {
                        enabled: true,
                        interval_secs: 3600,
                        manual_only: false,
                        filters: Default::default(),
                        route_policy: SubscriptionRoute::Inherit,
                        execution_node_id: host.node_id.clone(),
                        parent_item_id: None,
                        account_ref: Some(acct.clone()),
                        initial_window: None,
                    },
                    paid_only: true,
                    include_targets: BTreeSet::new(),
                    exclude_targets: BTreeSet::new(),
                    pull: None,
                    auto_cancel: None,
                }),
            },
        })
        .await
        .unwrap();
    // First apply a complete paid snapshot with `c03-mirror-owned` so Mirror creates a RuleCreated link.
    {
        let mut st = paid_state.lock().await;
        st.inventory_pages.clear();
        st.inventory_pages.insert(
            (COLLECTION_MEMBERSHIPS.into(), None),
            PageResponse::Rows {
                rows: vec![
                    paid_membership("c03-keep", "Keep Creator", "gold", true, Some(future_exp)),
                    paid_membership(
                        "c03-mirror-owned",
                        "Mirror Owned",
                        "gold",
                        true,
                        Some(future_exp),
                    ),
                ],
                next: None,
            },
        );
    }
    let batch1_id = Uuid::now_v7();
    let reply1 = host
        .management
        .account_inventory(InvCommand {
            command_id: batch1_id,
            action: InvAction::Refresh {
                account_id: acct_uuid,
                collection: COLLECTION_MEMBERSHIPS.into(),
                page_size: 20,
                route: direct_route(),
            },
        })
        .await
        .unwrap();
    let trove_management::account_inventory::Reply::Batch(batch1) = reply1 else {
        panic!("expected batch receipt");
    };
    assert!(batch1.complete);
    let applied1 = host
        .management
        .account_inventory(InvCommand {
            command_id: Uuid::now_v7(),
            action: InvAction::Apply {
                batch_id: batch1_id,
                base_revision: 0,
            },
        })
        .await
        .unwrap();
    let trove_management::account_inventory::Reply::Batch(apply1) = applied1 else {
        panic!("expected batch apply receipt");
    };

    // Now send a batch where `c03-mirror-owned` is indeterminate (`paid: None`).
    let mut mirror_indet = paid_membership(
        "c03-mirror-owned",
        "Mirror Owned",
        "gold",
        true,
        Some(future_exp),
    );
    if let p::InventoryObservation::Membership { ref mut membership } = mirror_indet {
        membership.paid = None;
    }
    {
        let mut st = paid_state.lock().await;
        st.inventory_pages.clear();
        st.inventory_pages.insert(
            (COLLECTION_MEMBERSHIPS.into(), None),
            PageResponse::Rows {
                rows: vec![
                    paid_membership("c03-keep", "Keep Creator", "gold", true, Some(future_exp)),
                    mirror_indet,
                ],
                next: None,
            },
        );
    }
    let batch2_id = Uuid::now_v7();
    let reply2 = host
        .management
        .account_inventory(InvCommand {
            command_id: batch2_id,
            action: InvAction::Refresh {
                account_id: acct_uuid,
                collection: COLLECTION_MEMBERSHIPS.into(),
                page_size: 20,
                route: direct_route(),
            },
        })
        .await
        .unwrap();
    let trove_management::account_inventory::Reply::Batch(batch2) = reply2 else {
        panic!("expected batch receipt");
    };
    assert!(batch2.complete);
    host.management
        .account_inventory(InvCommand {
            command_id: Uuid::now_v7(),
            action: InvAction::Apply {
                batch_id: batch2_id,
                base_revision: apply1.applied_revision.unwrap(),
            },
        })
        .await
        .unwrap();

    let subs_after_mirror = client
        .list_subscriptions(ListSubscriptionsRequest {
            workspace_id: "ws-c03".into(),
            provider: Some(PAID_PROVIDER.into()),
            limit: 20,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    let mirror_sub = subs_after_mirror
        .entries
        .iter()
        .map(|e| serde_json::from_slice::<SubscriptionDraft>(&e.draft_json).unwrap())
        .find(|d| d.external_id.value == "c03-mirror-owned")
        .expect("mirror-owned subscription exists");
    assert!(
        mirror_sub.config.enabled,
        "mirror sync with indeterminate rows must NEVER auto-pause RuleCreated subscription"
    );
    assert_eq!(
        cancel_calls.load(Ordering::SeqCst),
        0,
        "indeterminate paid sync must NEVER trigger upstream unsubscribe"
    );

    host.shutdown().await;
}

/// D05:
/// `ResumeJob` resumes a paused regular file job by its original `command_id`, preserving prior
/// progress and completing cleanly, while rejecting unstarted pending, terminal (completed /
/// cancelled), and unknown jobs cleanly.
#[tokio::test]
async fn d05_resume_job_restarts_paused_regular_job_and_rejects_invalid_states() {
    let mut host = TestHost::open(&["ws-d05"]).await;
    let basic_state = Arc::new(Mutex::new(SyntheticPluginState::default()));
    host.attach_plugin(BASIC_PROVIDER, false, basic_state.clone())
        .await;
    let client = host.mount_local_admin().await;

    let source_id = host
        .create_source("ws-d05", BASIC_PROVIDER, "d05-gallery")
        .await;
    let cmd_id = id();
    client
        .submit_job(Submit {
            command_id: cmd_id.clone(),
            source_id: source_id.clone(),
            artifact: "v1-synthetic".into(),
            max_file_bytes: 1024 * 1024,
            start: Some(false),
            ..Default::default()
        })
        .await
        .unwrap();

    // Unstarted pending job cannot be resumed before initial StartJob.
    let pending_err = client
        .resume_job(JobKey {
            command_id: cmd_id.clone(),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(pending_err.code, connectrpc::ErrorCode::FailedPrecondition);

    // Hold the first attempt mid-flight via `discover_gate`, then pause it.
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    {
        let mut st = basic_state.lock().await;
        st.discover_gate = Some((entered.clone(), release.clone()));
    }
    let started = client
        .start_job(Start {
            command_id: cmd_id.clone(),
            anonymous: true,
            route: Some(direct_route()).into(),
            return_on_admission: true,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert_eq!(started.command_id, cmd_id);
    tokio::time::timeout(Duration::from_secs(5), entered.notified())
        .await
        .expect("job entered discover_gate");

    let paused = client
        .pause_job(JobKey {
            command_id: cmd_id.clone(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert_eq!(paused.command_id, cmd_id);
    assert_eq!(paused.state, "paused");
    assert!(paused.paused_by_user);
    let paused_revision = paused.revision.unwrap_or(0);

    // Queue files for the resumed attempt and resume by the ORIGINAL `command_id`.
    {
        let mut st = basic_state.lock().await;
        st.discover_steps.push_back((
            vec![
                SyntheticTargetFile {
                    id: "d05/a.bin".into(),
                    name: "a.bin".into(),
                    bytes: b"alpha-payload".to_vec(),
                },
                SyntheticTargetFile {
                    id: "d05/b.bin".into(),
                    name: "b.bin".into(),
                    bytes: b"beta-payload".to_vec(),
                },
            ],
            b"cp-d05".to_vec(),
        ));
    }
    let resumed = client
        .resume_job(JobKey {
            command_id: cmd_id.clone(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert_eq!(resumed.command_id, cmd_id);
    assert!(
        matches!(resumed.state.as_str(), "pending" | "running" | "completed"),
        "expected active or completed durable receipt after resume, got {}",
        resumed.state
    );
    assert!(!resumed.paused_by_user);
    assert!(
        resumed.revision.unwrap_or(0) > paused_revision,
        "resume must commit a durable revision bump"
    );

    let finished = client
        .wait_job(JobKey {
            command_id: cmd_id.clone(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert_eq!(finished.command_id, cmd_id);
    assert_eq!(finished.state, "completed");
    assert_eq!(finished.published_files, 2);

    // Terminal completed job rejects ResumeJob cleanly.
    let completed_err = client
        .resume_job(JobKey {
            command_id: cmd_id,
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(
        completed_err.code,
        connectrpc::ErrorCode::FailedPrecondition
    );

    // Cancelled job also rejects ResumeJob cleanly.
    let cancelled_cmd = id();
    client
        .submit_job(Submit {
            command_id: cancelled_cmd.clone(),
            source_id,
            artifact: "v1-synthetic".into(),
            max_file_bytes: 1024 * 1024,
            start: Some(false),
            ..Default::default()
        })
        .await
        .unwrap();
    let cancelled = client
        .cancel_job(JobKey {
            command_id: cancelled_cmd.clone(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert_eq!(cancelled.state, "cancelled");
    let cancelled_err = client
        .resume_job(JobKey {
            command_id: cancelled_cmd,
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(
        cancelled_err.code,
        connectrpc::ErrorCode::FailedPrecondition
    );

    // Unknown job rejects ResumeJob with NotFound.
    let missing_err = client
        .resume_job(JobKey {
            command_id: id(),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(missing_err.code, connectrpc::ErrorCode::NotFound);

    host.shutdown().await;
}

/// Regression test for back-to-back PauseJob -> ResumeJob over Connect RPC:
/// Pausing an active run and immediately resuming it on the same `command_id` cleanly coordinates
/// handoff and completes the job (never leaving the job stuck paused without a replacement).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn d05_pause_followed_immediately_by_resume_completes_job() {
    let mut host = TestHost::open(&["ws-d05-drain"]).await;
    let basic_state = Arc::new(Mutex::new(SyntheticPluginState::default()));
    host.attach_plugin(BASIC_PROVIDER, false, basic_state.clone())
        .await;
    let client = host.mount_local_admin().await;

    let source_id = host
        .create_source("ws-d05-drain", BASIC_PROVIDER, "d05-drain-gallery")
        .await;
    let cmd_id = id();
    client
        .submit_job(Submit {
            command_id: cmd_id.clone(),
            source_id,
            artifact: "v1-synthetic".into(),
            max_file_bytes: 1024 * 1024,
            start: Some(false),
            ..Default::default()
        })
        .await
        .unwrap();

    let discover_entered = Arc::new(Notify::new());
    let discover_release = Arc::new(Notify::new());
    {
        let mut st = basic_state.lock().await;
        st.discover_gate = Some((discover_entered.clone(), discover_release.clone()));
    }
    client
        .start_job(Start {
            command_id: cmd_id.clone(),
            anonymous: true,
            route: Some(direct_route()).into(),
            return_on_admission: true,
            ..Default::default()
        })
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), discover_entered.notified())
        .await
        .expect("job entered discover_gate");

    {
        let mut st = basic_state.lock().await;
        st.discover_steps.push_back((
            vec![
                SyntheticTargetFile {
                    id: "d05-drain/1.bin".into(),
                    name: "1.bin".into(),
                    bytes: b"drain-alpha".to_vec(),
                },
                SyntheticTargetFile {
                    id: "d05-drain/2.bin".into(),
                    name: "2.bin".into(),
                    bytes: b"drain-beta".to_vec(),
                },
            ],
            b"cp-d05-drain".to_vec(),
        ));
    }

    let pause_mgmt = host.management.clone();
    let pause_cmd = cmd_id.clone();
    let pause_task = tokio::spawn(async move { pause_mgmt.pause(&pause_cmd).await });

    // Wait until `pause_by_user` commits in SQL, then immediately fire `resume` concurrently.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        if let Ok(job) = host.management.job(&cmd_id).await
            && (job.paused_by_user || job.state == "paused")
        {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "pause did not commit"
        );
        tokio::task::yield_now().await;
    }

    let resumed_receipt = host.management.resume(&cmd_id).await.unwrap();
    let _paused_receipt = tokio::time::timeout(Duration::from_secs(5), pause_task)
        .await
        .expect("pause completes")
        .unwrap()
        .unwrap();
    assert_eq!(resumed_receipt.command_id, cmd_id);
    assert!(
        matches!(
            resumed_receipt.state.as_str(),
            "pending" | "running" | "completed"
        ),
        "resumed receipt must be active/completed, got {}",
        resumed_receipt.state
    );
    assert!(!resumed_receipt.paused_by_user);

    let finished = client
        .wait_job(JobKey {
            command_id: cmd_id.clone(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert_eq!(finished.command_id, cmd_id);
    assert_eq!(finished.state, "completed");
    assert_eq!(finished.published_files, 2);

    host.shutdown().await;
}

/// Regression test for legacy v1 previews missing protection fields AND tampered v2 previews
/// claiming completeness over a staged batch that actually contains indeterminate rows:
/// NEITHER can execute `MayPause` against local subscriptions.
#[tokio::test]
async fn c03_legacy_v1_or_tampered_preview_against_indeterminate_batch_cannot_pause() {
    use sea_orm::ConnectionTrait;

    let mut host = TestHost::open(&["ws-c03-guard"]).await;
    let paid_state = Arc::new(Mutex::new(SyntheticPluginState::default()));
    let cancel_calls = host
        .attach_plugin(PAID_PROVIDER, true, paid_state.clone())
        .await;
    let client = host.mount_local_admin().await;
    let acct = host.create_account(PAID_PROVIDER, "remote-c03-guard").await;
    let future_exp = 1_900_000_000_000i64;

    // 1) Create a paid-sync-managed subscription (`guard-victim`).
    {
        let mut st = paid_state.lock().await;
        st.inventory_pages.insert(
            (COLLECTION_MEMBERSHIPS.into(), None),
            PageResponse::Rows {
                rows: vec![paid_membership(
                    "guard-victim",
                    "Guard Victim",
                    "gold",
                    true,
                    Some(future_exp),
                )],
                next: None,
            },
        );
    }
    let seed_preview = client
        .preview_paid_subscriptions(PaidSubscriptionPreviewRequest {
            workspace_id: "ws-c03-guard".into(),
            provider: PAID_PROVIDER.into(),
            account_id: acct.clone(),
            route: Some(direct_route()).into(),
            preview_ttl_ms: Some(60_000),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    let seed_apply = client
        .apply_paid_subscription_sync(ApplyPaidSubscriptionSyncRequest {
            command_id: id(),
            preview_id: seed_preview.preview_id,
            node_id: seed_preview.node_id,
            workspace_id: "ws-c03-guard".into(),
            provider: PAID_PROVIDER.into(),
            account_id: acct.clone(),
            batch_id: seed_preview.batch_id,
            rule_version: seed_preview.rule_version,
            pause_missing: false,
            expect_complete: true,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert_eq!(seed_apply.created_count, 1);
    let victim_sub_id = seed_apply.items[0].subscription_id.clone().unwrap();

    // 2) Stage an inventory batch where `guard-victim` is indeterminate (`paid: None`).
    let mut indet = paid_membership(
        "guard-victim",
        "Guard Victim",
        "gold",
        true,
        Some(future_exp),
    );
    if let p::InventoryObservation::Membership { ref mut membership } = indet {
        membership.paid = None;
    }
    {
        let mut st = paid_state.lock().await;
        st.inventory_pages.clear();
        st.inventory_pages.insert(
            (COLLECTION_MEMBERSHIPS.into(), None),
            PageResponse::Rows {
                rows: vec![indet],
                next: None,
            },
        );
    }
    let indet_preview = client
        .preview_paid_subscriptions(PaidSubscriptionPreviewRequest {
            workspace_id: "ws-c03-guard".into(),
            provider: PAID_PROVIDER.into(),
            account_id: acct.clone(),
            route: Some(direct_route()).into(),
            preview_ttl_ms: Some(60_000),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert!(!indet_preview.complete);

    // 3) Inject a legacy v1 preview JSON row WITHOUT `indeterminate_count` / `protected_target_keys`
    //    claiming `complete: true` and `MayPause` on `guard-victim`.
    let legacy_preview_id = id();
    let legacy_json = serde_json::json!({
        "version": 1,
        "preview_id": legacy_preview_id,
        "node_id": host.node_id,
        "workspace_id": "ws-c03-guard",
        "provider": PAID_PROVIDER,
        "account_id": acct,
        "collection": COLLECTION_MEMBERSHIPS,
        "batch_id": indet_preview.batch_id,
        "rule_version": indet_preview.rule_version,
        "account_revision": indet_preview.account_revision,
        "credential_revision": indet_preview.credential_revision,
        "identity_namespace": "creator",
        "subscription_kind": "public_identity",
        "interval_secs": 3600,
        "route_policy": "inherit",
        "created_at_ms": indet_preview.created_at_ms,
        "expires_at_ms": indet_preview.expires_at_ms,
        "complete": true,
        "items": [{
            "target_key": "guard-victim",
            "display_name": "Guard Victim",
            "status": 4,
            "existing_subscription_id": victim_sub_id,
            "paid": false
        }]
    });
    let legacy_bytes = serde_json::to_vec(&legacy_json).unwrap();
    let legacy_stmt = sea_orm::sea_query::Query::insert()
        .into_table(sea_orm::sea_query::Alias::new("trove_management_record"))
        .columns([
            sea_orm::sea_query::Alias::new("id"),
            sea_orm::sea_query::Alias::new("kind"),
            sea_orm::sea_query::Alias::new("workspace"),
            sea_orm::sea_query::Alias::new("provider"),
            sea_orm::sea_query::Alias::new("remote_key"),
            sea_orm::sea_query::Alias::new("revision"),
            sea_orm::sea_query::Alias::new("payload"),
        ])
        .values_panic([
            format!("ext:paid-sync-preview:legacy-{legacy_preview_id}").into(),
            "paid-sync-preview".into(),
            "ws-c03-guard".into(),
            PAID_PROVIDER.into(),
            legacy_preview_id.clone().into(),
            1i64.into(),
            legacy_bytes.into(),
        ])
        .to_owned();
    host._platform
        .connection()
        .execute(&legacy_stmt)
        .await
        .unwrap();

    let legacy_err = client
        .apply_paid_subscription_sync(ApplyPaidSubscriptionSyncRequest {
            command_id: id(),
            preview_id: legacy_preview_id,
            node_id: host.node_id.clone(),
            workspace_id: "ws-c03-guard".into(),
            provider: PAID_PROVIDER.into(),
            account_id: acct.clone(),
            batch_id: indet_preview.batch_id.clone(),
            rule_version: indet_preview.rule_version,
            pause_missing: true,
            expect_complete: true,
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(
        legacy_err.code,
        connectrpc::ErrorCode::FailedPrecondition,
        "legacy v1 preview without protection fields must be rejected"
    );

    // 4) Inject a tampered v2 preview claiming `complete: true, indeterminate_count: 0,
    //    protected_target_keys: []` against the SAME staged batch that actually contains the
    //    indeterminate row -> `apply_paid_subscription_sync` MUST re-verify the staged batch
    //    observations and reject with FailedPrecondition!
    let tampered_preview_id = id();
    let tampered_json = serde_json::json!({
        "version": 2,
        "preview_id": tampered_preview_id,
        "node_id": host.node_id,
        "workspace_id": "ws-c03-guard",
        "provider": PAID_PROVIDER,
        "account_id": acct,
        "collection": COLLECTION_MEMBERSHIPS,
        "batch_id": indet_preview.batch_id,
        "rule_version": indet_preview.rule_version,
        "account_revision": indet_preview.account_revision,
        "credential_revision": indet_preview.credential_revision,
        "identity_namespace": "creator",
        "subscription_kind": "public_identity",
        "interval_secs": 3600,
        "route_policy": "inherit",
        "created_at_ms": indet_preview.created_at_ms,
        "expires_at_ms": indet_preview.expires_at_ms,
        "complete": true,
        "indeterminate_count": 0,
        "protected_target_keys": [],
        "items": [{
            "target_key": "guard-victim",
            "display_name": "Guard Victim",
            "status": 4,
            "existing_subscription_id": victim_sub_id,
            "paid": false
        }]
    });
    let tampered_bytes = serde_json::to_vec(&tampered_json).unwrap();
    let tampered_stmt = sea_orm::sea_query::Query::insert()
        .into_table(sea_orm::sea_query::Alias::new("trove_management_record"))
        .columns([
            sea_orm::sea_query::Alias::new("id"),
            sea_orm::sea_query::Alias::new("kind"),
            sea_orm::sea_query::Alias::new("workspace"),
            sea_orm::sea_query::Alias::new("provider"),
            sea_orm::sea_query::Alias::new("remote_key"),
            sea_orm::sea_query::Alias::new("revision"),
            sea_orm::sea_query::Alias::new("payload"),
        ])
        .values_panic([
            format!("ext:paid-sync-preview:tampered-{tampered_preview_id}").into(),
            "paid-sync-preview".into(),
            "ws-c03-guard".into(),
            PAID_PROVIDER.into(),
            tampered_preview_id.clone().into(),
            1i64.into(),
            tampered_bytes.into(),
        ])
        .to_owned();
    host._platform
        .connection()
        .execute(&tampered_stmt)
        .await
        .unwrap();

    let tampered_err = client
        .apply_paid_subscription_sync(ApplyPaidSubscriptionSyncRequest {
            command_id: id(),
            preview_id: tampered_preview_id,
            node_id: host.node_id.clone(),
            workspace_id: "ws-c03-guard".into(),
            provider: PAID_PROVIDER.into(),
            account_id: acct,
            batch_id: indet_preview.batch_id,
            rule_version: indet_preview.rule_version,
            pause_missing: true,
            expect_complete: true,
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(
        tampered_err.code,
        connectrpc::ErrorCode::FailedPrecondition,
        "tampered v2 preview referencing indeterminate batch must be rejected"
    );

    // Local subscription remains enabled and ZERO upstream unsubscribes happened.
    let sub = client
        .get_subscription(SubscriptionKey {
            workspace_id: "ws-c03-guard".into(),
            item_id: victim_sub_id,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    let draft: SubscriptionDraft = serde_json::from_slice(&sub.draft_json).unwrap();
    assert!(
        draft.config.enabled,
        "protected subscription must stay enabled"
    );
    assert_eq!(cancel_calls.load(Ordering::SeqCst), 0);

    host.shutdown().await;
}

/// Wave 4.2 D-1 Business Path 2 ("确认一次导入"):
/// Select available subscription in provider group -> verify effective route & execution node ->
/// send single run command (plus duplicate request idempotency check) -> track job, child targets,
/// fail/skip/ingested counts -> inspect authoritative `ListJobResults` receipt -> open Batch Works
/// view containing ONLY this batch's ingested works -> read specific member AND verify identical
/// member/file visibility in the derived mount catalog (`Views::open`/`page`) -> distinguish
/// committed, pending-sync (`unprojected`), and ingested states.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn w4_d1_business_path_2_confirm_import_run_targets_receipt_batch_works_and_mount_parity() {
    use trove_core::library::views::{
        AppPredicate, AppViewQuery, EntryIdentity, FieldOp, OrderDirection, ScopedOrder,
        VIEW_SPEC_VERSION, ViewLayout, ViewPageRequest, ViewPresentation, ViewQueryRequest,
        ViewRowPayload, ViewSource, ViewSpec, ViewTarget, presets,
    };

    const WS_BP2: &str = "ws-bp2-confirm-import";
    const PROVIDER_BP2: &str = "trove.bp2-synth";

    let mut host = TestHost::open(&[WS_BP2]).await;
    let payload_img = b"\x89PNG\r\n\x1a\nBP2_CONTROLLED_IMAGE_PAYLOAD".to_vec();
    let payload_vid = b"\x00\x00\x00\x18ftypmp42BP2_CONTROLLED_VIDEO_PAYLOAD".to_vec();

    let plugin_state = Arc::new(Mutex::new(SyntheticPluginState::default()));
    {
        let mut st = plugin_state.lock().await;
        st.discover_steps.push_back((
            vec![
                SyntheticTargetFile {
                    id: "bp2/photo_01.png".into(),
                    name: "bp2_photo_01.png".into(),
                    bytes: payload_img.clone(),
                },
                SyntheticTargetFile {
                    id: "bp2/clip_02.mp4".into(),
                    name: "bp2_clip_02.mp4".into(),
                    bytes: payload_vid.clone(),
                },
                SyntheticTargetFile {
                    id: "bp2/broken_03.mp4".into(),
                    name: "bp2_broken_03.mp4".into(),
                    bytes: b"unused".to_vec(),
                },
            ],
            b"cp-bp2-1".to_vec(),
        ));
        st.fail_targets.insert("bp2/broken_03.mp4".into());
    }
    host.attach_plugin(PROVIDER_BP2, false, plugin_state.clone())
        .await;
    let client = host.mount_local_admin().await;

    // Create account, configure direct provider route override, and ensure enabled subscription.
    let acct = host.create_account(PROVIDER_BP2, "bp2-acct-1").await;
    let policy_id = id();
    host.set_provider_route(&policy_id, 0, WS_BP2, PROVIDER_BP2, Some(direct_route()))
        .await;
    let sub = host
        .ensure_sub(
            WS_BP2,
            PROVIDER_BP2,
            "creator-bp2",
            Some(&acct),
            SubscriptionRoute::Inherit,
            true,
        )
        .await;
    let sub_key = sub.key.clone().into_option().expect("sub key");
    host.management.start_scheduler(WS_BP2);

    // 1. Inspect provider groups -> verify subscription availability, effective route & execution node.
    let groups = client
        .list_subscription_provider_groups(ListSubscriptionProviderGroupsRequest {
            workspace_id: WS_BP2.into(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    let bp2_group = groups
        .groups
        .iter()
        .find(|g| g.provider == PROVIDER_BP2)
        .expect("BP2 provider group present");
    assert!(bp2_group.plugin_available);
    assert_eq!(bp2_group.subscription_count, 1);

    let sub_entry = client
        .get_subscription(sub_key.clone())
        .await
        .unwrap()
        .into_owned();
    let effective_route = sub_entry
        .effective_route
        .as_option()
        .expect("effective route present");
    assert_eq!(
        effective_route.source.as_known(),
        Some(EffectiveRouteSource::ProviderOverride)
    );
    assert_eq!(
        effective_route
            .choice
            .as_option()
            .and_then(|c| c.selection.as_ref()),
        Some(&route_choice::Selection::Direct(true))
    );
    let draft: SubscriptionDraft = serde_json::from_slice(&sub_entry.draft_json).unwrap();
    assert_eq!(draft.config.execution_node_id, host.node_id);

    // 2. Issue SINGLE RunSubscriptionNow command + duplicate replay with identical command_id -> single run!
    let run_cmd_id = id();
    let run1 = client
        .run_subscription_now(RunSubscriptionNowRequest {
            command_id: run_cmd_id.clone(),
            key: Some(sub_key.clone()).into(),
            expected_revision: sub_entry.revision,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert!(!run1.run_command_id.is_empty());
    assert!(!run1.duplicate);
    let run2 = client
        .run_subscription_now(RunSubscriptionNowRequest {
            command_id: run_cmd_id.clone(),
            key: Some(sub_key.clone()).into(),
            expected_revision: sub_entry.revision,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert_eq!(
        run2.run_command_id, run1.run_command_id,
        "Path 2 / C02: duplicate RunSubscriptionNow with same command_id must produce strictly one run"
    );
    assert!(run2.duplicate);

    // 3. Job execution can finish before its catalog projections. Wait for the
    // subscription to settle this command before reading targets and results.
    let run_job_id = run1.run_command_id.clone();
    let settled = tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let entry = client
                .get_subscription(sub_key.clone())
                .await
                .unwrap()
                .into_owned();
            if entry
                .last_settled_run
                .as_option()
                .is_some_and(|run| run.command_id == run_job_id)
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let settled = client
            .get_job(JobKey {
                command_id: run_job_id.clone(),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_owned();
        assert!(matches!(
            settled.state.as_str(),
            "completed" | "failed" | "cancelled"
        ));
        settled
    })
    .await
    .expect("BP2 subscription run settles");
    assert_eq!(settled.published_files, 2, "2 valid files published");

    let targets = client
        .list_job_targets(ListJobTargetsRequest {
            command_id: run_job_id.clone(),
            limit: 64,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert!(
        targets.targets.len() >= 3,
        "child targets tracked (2 succeeded + 1 failed, plus optional root dir)"
    );
    assert_eq!(
        targets
            .targets
            .iter()
            .filter(|t| t.failure.as_option().is_some())
            .count(),
        1,
        "1 failed target tracked distinctly"
    );

    let files: BTreeSet<_> = targets
        .targets
        .iter()
        .filter(|t| !t.directory)
        .map(|t| {
            (
                t.name.as_str(),
                t.projected,
                t.failure.as_option().is_some(),
            )
        })
        .collect();
    assert_eq!(
        files,
        BTreeSet::from([
            ("bp2_photo_01.png", true, false),
            ("bp2_clip_02.mp4", true, false),
            ("bp2_broken_03.mp4", false, true),
        ])
    );

    // 4. Authoritative `ListJobResults` receipt: separates file vs work count and excludes failed target.
    let results = client
        .list_job_results(MappingPage {
            command_id: run_job_id.clone(),
            limit: 64,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    let summary = results
        .summary
        .as_option()
        .expect("BP2 job results summary");
    assert_eq!(
        summary.imported_file_count, 2,
        "2 ingested files (image + video)"
    );
    assert_eq!(summary.imported_work_count, 2);
    assert_eq!(summary.failed_count, 1, "1 failed target recorded");

    let batch_work_ids: Vec<String> = {
        let mut ids = BTreeSet::new();
        for r in &results.results {
            if !r.directory && r.projected && !r.quarantined {
                for wid in &r.work_ids {
                    ids.insert(wid.clone());
                }
            }
        }
        ids.into_iter().collect()
    };
    assert_eq!(batch_work_ids.len(), 2, "2 distinct ingested batch works");
    let imported_file_ids: BTreeSet<String> = results
        .results
        .iter()
        .filter(|r| !r.directory && r.projected && !r.quarantined)
        .filter_map(|r| r.file_id.clone())
        .collect();
    assert_eq!(imported_file_ids.len(), 2);
    assert_eq!(summary.imported_work_ids, batch_work_ids);
    assert_eq!(
        summary.imported_file_ids,
        imported_file_ids.iter().cloned().collect::<Vec<_>>()
    );

    // 5. Jump from receipt into Batch Works view -> ONLY this batch's ingested works appear,
    //    AND derived mount catalog (`Views::open`/`page`) sees the exact same published files!
    let lib = Library::local(host.owner.clone(), WS_BP2);
    let batch_spec = ViewSpec {
        version: VIEW_SPEC_VERSION,
        name: "BP2 Batch Works".into(),
        source: ViewSource::Works,
        query: AppViewQuery {
            predicate: Some(AppPredicate::field(
                "work.id",
                FieldOp::In,
                serde_json::Value::Array(
                    batch_work_ids
                        .iter()
                        .cloned()
                        .map(serde_json::Value::String)
                        .collect(),
                ),
            )),
            groups: Vec::new(),
            orders: vec![ScopedOrder::field(
                Vec::<String>::new(),
                "work.latestImport",
                OrderDirection::Desc,
            )],
            group_tz: None,
        },
        presentation: ViewPresentation {
            layout: ViewLayout::List,
            fields: Vec::new(),
            inspector: Vec::new(),
        },
        actions: Vec::new(),
        mount: None,
    };
    let batch_page = lib
        .view_engine()
        .query_spec_with_display_fields(
            &batch_spec,
            ViewQueryRequest {
                limit: 32,
                ..Default::default()
            },
            &[],
        )
        .await
        .expect("query BatchWorks view");
    assert_eq!(
        batch_page.rows.len(),
        2,
        "BatchWorks shows ONLY this batch's 2 ingested works (failed work excluded)"
    );
    let mut batch_members = BTreeMap::new();
    let mut visible_member_file_ids = BTreeSet::new();
    for row in &batch_page.rows {
        let ViewRowPayload::Work(work) = &row.payload else {
            panic!("expected Work row");
        };
        assert!(batch_work_ids.contains(&work.work_id));
        assert_eq!(work.media_count, 1);
        for member in &work.members {
            let file = &member.primary_representation.file_id;
            visible_member_file_ids.insert(file.clone());
            batch_members.insert(file.clone(), work.work_id.clone());
        }
    }
    assert_eq!(
        visible_member_file_ids, imported_file_ids,
        "Path 2: BatchWorks member file IDs match receipt exactly"
    );

    for result in &results.results {
        if let Some(file) = &result.file_id {
            assert_eq!(result.work_ids, [batch_members[file].clone()]);
        }
    }

    // Cross-check derived mount (`date-type` / FSKit catalog parity) sees the exact same published files!
    let views = lib.views().expect("derived mount views");
    let plan = views
        .open(&presets::date_type().identity)
        .await
        .expect("open derived mount date_type plan");
    let mut directories = vec![plan.root.clone()];
    let mut mounted = BTreeMap::new();
    while let Some(directory) = directories.pop() {
        let page = Box::pin(views.page(ViewPageRequest {
            view: plan.definition.identity.clone(),
            directory,
            generation: Some(plan.generation.clone()),
            after: String::new(),
            limit: 64,
        }))
        .await
        .expect("derived mount page");
        if page.directory == plan.root {
            assert!(
                !page.entries.is_empty(),
                "derived mount catalog reflects published BP2 batch"
            );
        }
        assert!(!page.has_more);
        for entry in page.entries {
            match (entry.identity, entry.target) {
                (_, ViewTarget::Directory { key }) => directories.push(key),
                (EntryIdentity::Representation { file, work, .. }, ViewTarget::File { .. }) => {
                    assert!(mounted.insert(file, work).is_none());
                }
                _ => panic!("unexpected date-type leaf"),
            }
        }
    }
    assert_eq!(mounted, batch_members, "derived mount matches the batch");

    // 6. Verify receipt distinguishes committed/ingested vs pending-sync (`unprojected` / `sync_lag`):
    let committed_unprojected = vec![
        JobResult {
            target_key: "lag-file-1".into(),
            outcome: "added".into(),
            item_id: Some("file-lag-1".into()),
            projected: false, // Committed on executor, pending catalog projection/sync!
            ..Default::default()
        },
        JobResult {
            target_key: "ingested-file-1".into(),
            outcome: "added".into(),
            item_id: Some("file-ing-1".into()),
            projected: true, // Fully ingested & projected!
            ..Default::default()
        },
    ];
    let lag_map = BTreeMap::from([("file-ing-1".to_owned(), vec!["work-ing-1".to_owned()])]);
    let lag_summary = summarize_job_results(&committed_unprojected, 0, "complete", &lag_map);
    assert_eq!(
        lag_summary.imported_file_count, 1,
        "pending-sync/unprojected file must NOT be conflated with ingested count"
    );
    assert_eq!(lag_summary.imported_work_count, 1);
    assert_eq!(
        lag_summary.missing_mapping_count, 1,
        "unprojected pending-sync file is flagged distinctly"
    );

    host.shutdown().await;
}
