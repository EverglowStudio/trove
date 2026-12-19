//! Direct NAS consumer. The server's original Management owns publication.
mod dispatch;
mod observation;
mod worker;

use super::*;
use std::{future::Future, time::Duration};
use tokio::sync::mpsc;
use trove_management::{
    api::{self, ManagementServiceClient, Mapping},
    remote::RemoteAuthorization,
};
use weft_core::{client::Client, peer::PeerScope, transport::Transport};

const CALL_TIMEOUT: Duration = Duration::from_secs(30);

/// Host-only, ephemeral authorization. Never put this in an extension/FFI DTO.
/// Intentionally has no Debug/Serialize or secret accessor.
pub struct RemoteConfig {
    capture: Config,
    management: RemoteAuthorization,
}
impl RemoteConfig {
    pub fn new(capture: Config, management_token: &str) -> Result<Self> {
        let management = RemoteAuthorization::new(management_token).map_err(Error::Invalid)?;
        Ok(Self {
            capture,
            management,
        })
    }
}

/// Open scoped observation on an explicitly authorized paired Library connection.
pub fn paired_management_client(
    client: &Client,
    management_token: &str,
) -> Result<ManagementServiceClient<Transport>> {
    RemoteAuthorization::new(management_token)
        .and_then(|authorization| authorization.connect(client))
        .map_err(Error::Invalid)
}

/// One cancellable workspace-scoped subscription shared by capture and native FFI.
pub struct PairedJobWatch {
    stream:
        connectrpc::client::ServerStream<weft_core::transport::Body, api::JobProgressView<'static>>,
    command_id: String,
}

impl PairedJobWatch {
    pub async fn open(
        rpc: &ManagementServiceClient<Transport>,
        key: api::JobKey,
    ) -> std::result::Result<Self, connectrpc::ConnectError> {
        let command_id = key.command_id.clone();
        if key.workspace_id.is_none() {
            return Err(connectrpc::ConnectError::invalid_argument(
                "workspace is required",
            ));
        }
        let stream = rpc.watch_job_progress(key).await?;
        Ok(Self { stream, command_id })
    }

    pub async fn message(
        &mut self,
    ) -> std::result::Result<Option<api::JobProgress>, connectrpc::ConnectError> {
        let Some(message) = self.stream.message().await? else {
            return Ok(None);
        };
        let progress = message.to_owned_message();
        if progress.command_id != self.command_id {
            return Err(connectrpc::ConnectError::data_loss(
                "progress command identity changed",
            ));
        }
        Ok(Some(progress))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RemoteStage {
    Preparing,
    Submitting,
    Starting,
    Observing,
    Unconfirmed,
    Settled,
    Detached,
}

/// A current NAS availability observation, carrying the original Mapping's
/// provider version. That version is not an Item CRDT version or a content hash.
#[derive(Clone)]
pub struct ReadyFile {
    pub mapping: Mapping,
    pub hash: String,
    pub size: u64,
    pub verified_bytes: u64,
    pub media_type: String,
}

#[derive(Clone)]
pub struct RemoteObservation {
    /// Automatic dispatch may overlap an explicit cancellation after job admission.
    pub dispatch_active: bool,
    pub control_active: bool,
    pub stage: RemoteStage,
    pub node_id: String,
    pub service_generation: String,
    pub remote_id: Option<String>,
    pub mapping: Option<Mapping>,
    pub ready: Option<ReadyFile>,
    /// All verified ReadyFile results for single- or multi-file remote captures.
    pub ready_files: Vec<ReadyFile>,
    pub progress: Option<api::JobProgress>,
    /// Retains the first typed failure, including any embedded cleanup branch.
    pub failure: Option<Error>,
}

enum Request {
    Query(String, oneshot::Sender<Result<Transfer>>),
    Cancel(String, oneshot::Sender<Result<Job>>),
}

pub(super) struct Control(mpsc::Sender<Request>);
impl Control {
    pub(super) async fn query(&self, id: &str) -> Result<Transfer> {
        let (send, receive) = oneshot::channel();
        self.0
            .send(Request::Query(id.into(), send))
            .await
            .map_err(|_| Error::Invalid("remote capture is closed"))?;
        receive
            .await
            .map_err(|_| Error::Invalid("capture query owner stopped"))?
    }
    pub(super) async fn cancel(&self, id: &str) -> Result<Job> {
        let (send, receive) = oneshot::channel();
        self.0
            .send(Request::Cancel(id.into(), send))
            .await
            .map_err(|_| Error::Invalid("remote capture is closed"))?;
        receive
            .await
            .map_err(|_| Error::Invalid("capture cancellation owner stopped"))?
    }
}

pub(super) fn start(client: Client, config: RemoteConfig) -> Arc<BrowserCapture> {
    let admission = Arc::new(Mutex::new(Admission::default()));
    let stop = CancellationToken::new();
    let (state, _) = watch::channel(Snapshot::default());
    let (send, receive) = mpsc::channel(MAX_TRANSFERS);
    let (connected, connection) = oneshot::channel();
    let task = tokio::spawn(worker::run(
        client,
        config,
        admission.clone(),
        stop.clone(),
        state.clone(),
        receive,
        connected,
    ));
    Arc::new(BrowserCapture {
        admission,
        stop,
        state,
        owner: CaptureOwner::Remote(Control(send)),
        connection: weft_core::task::Owned::observe(
            async move {
                connection
                    .await
                    .map_err(|_| Error::Invalid("capture startup ended without a connection"))?
            },
            Error::task_lost,
        ),
        done: weft_core::task::Owned::observe(async move { task.await? }, Error::task_lost),
    })
}

struct Remote {
    client: Client,
    rpc: ManagementServiceClient<Transport>,
    destination: Destination,
    node: String,
    generation: String,
    plugins: HashMap<String, String>,
    stop: CancellationToken,
    state: watch::Sender<Snapshot>,
    /// Per-capture cancellation seal preventing queued child admission once cancel begins.
    capture_cancels: Mutex<HashMap<String, CancellationToken>>,
    /// Per-capture admission barrier held as `read` by in-flight child submissions and
    /// awaited as `write` by `cancel` after sealing the token.
    dispatch_barriers: Mutex<HashMap<String, Arc<tokio::sync::RwLock<()>>>>,
}
impl Remote {
    async fn prepare(
        client: Client,
        config: &RemoteConfig,
        stop: CancellationToken,
        state: watch::Sender<Snapshot>,
    ) -> Result<Self> {
        super::dispatch::validate_destination(&config.capture.destination)?;
        let rpc = config.management.connect(&client).map_err(Error::Invalid)?;
        let destination = config.capture.destination.clone();
        let peer = bounded(
            &client,
            &stop,
            client.peer_identity(PeerScope {
                app_id: "trove".into(),
                workspace_id: destination.workspace_id.clone(),
            }),
        )
        .await?;
        if peer.app_id != "trove"
            || peer.workspace_id != destination.workspace_id
            || peer.node_id.is_empty()
            || peer.service_generation.is_empty()
        {
            return Err(Error::Invalid(
                "NAS peer identity does not match capture destination",
            ));
        }
        if let Some(parent) = &destination.parent_item_id {
            let item = bounded(
                &client,
                &stop,
                client.item_get(weft_core::items::GetItem {
                    space: space(&destination),
                    item_id: parent.clone(),
                }),
            )
            .await?;
            if !item.summary.alive
                || item.summary.kind != weft_core::items::ItemContentKind::Metadata
                || !item
                    .summary
                    .types
                    .iter()
                    .any(|t| t == weft_core::items::DIRECTORY_TYPE)
            {
                return Err(Error::Invalid("capture destination must be a live folder"));
            }
        }
        // These two calls also prove explicit node-management authority.
        let plugins = bounded(&client, &stop, rpc.list_plugins(api::Empty::default()))
            .await?
            .into_owned();
        let routes = bounded(&client, &stop, rpc.list_routes(api::Empty::default()))
            .await?
            .into_owned();
        super::dispatch::validate_routes(&destination, &routes)?;
        let registered: HashMap<String, String> = plugins
            .plugins
            .into_iter()
            .filter(|p| {
                !p.artifact.is_empty()
                    && ["discover", "read"]
                        .iter()
                        .all(|capability| p.capabilities.iter().any(|c| c == capability))
            })
            .map(|p| (p.plugin_id, p.artifact))
            .collect();
        if !registered.contains_key("trove.browser") {
            return Err(Error::Invalid(
                "browser provider is not registered with resolve/read",
            ));
        }
        Ok(Self {
            client,
            rpc,
            destination,
            node: peer.node_id,
            generation: peer.service_generation,
            plugins: registered,
            stop,
            state,
            capture_cancels: Mutex::new(HashMap::new()),
            dispatch_barriers: Mutex::new(HashMap::new()),
        })
    }

    fn capture_cancel_token(&self, id: &str) -> CancellationToken {
        self.capture_cancels
            .lock()
            .expect("capture cancel map")
            .entry(id.to_owned())
            .or_default()
            .clone()
    }

    fn seal_capture_cancel(&self, id: &str) {
        self.capture_cancel_token(id).cancel();
    }

    fn dispatch_barrier(&self, id: &str) -> Arc<tokio::sync::RwLock<()>> {
        self.dispatch_barriers
            .lock()
            .expect("capture barrier map")
            .entry(id.to_owned())
            .or_insert_with(|| Arc::new(tokio::sync::RwLock::new(())))
            .clone()
    }

    async fn call<T>(
        &self,
        future: impl Future<Output = std::result::Result<T, connectrpc::ConnectError>>,
    ) -> Result<T> {
        bounded(&self.client, &self.stop, future).await
    }
    fn transfer(&self, id: &str) -> Result<Transfer> {
        self.state
            .borrow()
            .transfers
            .iter()
            .find(|t| t.receipt.capture_id == id)
            .cloned()
            .ok_or(Error::Invalid("capture receipt is outside this session"))
    }
    fn update(&self, id: &str, update: impl FnOnce(&mut Transfer)) {
        self.state.send_modify(|state| {
            if let Some(transfer) = state
                .transfers
                .iter_mut()
                .find(|t| t.receipt.capture_id == id)
            {
                update(transfer);
            }
        });
    }
    fn stage(&self, id: &str, stage: RemoteStage) {
        self.update(id, |t| {
            t.remote.as_mut().expect("remote transfer").stage = stage;
        });
    }
    fn finish_error(&self, id: &str, error: &Error) {
        let detached = (self.stop.is_cancelled() || self.client.lifetime().is_cancelled())
            && matches!(error, Error::Core(e) if e.code == weft_core::ErrorCode::Canceled);
        self.update(id, |transfer| {
            let remote = transfer.remote.as_mut().expect("remote transfer");
            if !detached {
                remote.failure.get_or_insert_with(|| error.clone());
            }
            // A delayed observer error cannot erase a settled CancelJob/WaitJob.
            if remote.stage == RemoteStage::Settled {
                return;
            }
            remote.ready = None;
            remote.ready_files.clear();
            for item in &mut transfer.items {
                item.ready = None;
            }
            if detached {
                remote.stage = RemoteStage::Detached;
                transfer.outcome = Some(Outcome::Detached);
            } else {
                let uncertain = matches!(
                    remote.stage,
                    RemoteStage::Submitting
                        | RemoteStage::Starting
                        | RemoteStage::Observing
                        | RemoteStage::Unconfirmed
                );
                remote.stage = if uncertain {
                    RemoteStage::Unconfirmed
                } else {
                    RemoteStage::Settled
                };
                transfer.outcome = Some(if uncertain {
                    Outcome::Unconfirmed(error.clone())
                } else {
                    Outcome::Failed(error.clone())
                });
            }
        });
    }
}

fn space(destination: &Destination) -> weft_core::items::ItemSpaceKey {
    weft_core::items::ItemSpaceKey {
        app_id: "trove".into(),
        workspace_id: destination.workspace_id.clone(),
    }
}

impl BrowserCapture {
    /// Only the owner's current proof can reveal a file. A recheck invalidates the old proof.
    pub fn ready_file(&self, id: &str) -> Option<ReadyFile> {
        let snapshot = self.state.borrow();
        if self.stop.is_cancelled() || snapshot.closed {
            return None;
        }
        snapshot
            .transfers
            .iter()
            .find(|t| t.receipt.capture_id == id)?
            .remote
            .as_ref()?
            .settled_file()
            .cloned()
    }
}

impl RemoteObservation {
    fn settled_file(&self) -> Option<&ReadyFile> {
        if self.stage != RemoteStage::Settled || self.control_active || self.dispatch_active {
            return None;
        }
        self.ready.as_ref()
    }
}

impl Transfer {
    fn admit_remote_control(&self, query: bool) -> Result<()> {
        let remote = self
            .remote
            .as_ref()
            .ok_or(Error::Invalid("query requires a remote capture owner"))?;
        let has_job = transfer_has_admitted_job(self);
        if !transfer_has_admitted_source(self)
            || (!has_job
                && !matches!(
                    remote.stage,
                    RemoteStage::Submitting | RemoteStage::Unconfirmed
                ))
        {
            return Err(Error::Invalid("capture has no submitted command"));
        }
        if !query && remote.dispatch_active && !has_job {
            return Err(Error::Invalid("capture submission is not yet observed"));
        }
        if remote.control_active || (query && remote.dispatch_active) {
            return Err(Error::Invalid("capture command is already being observed"));
        }
        Ok(())
    }

    pub fn can_query(&self) -> bool {
        self.admit_remote_control(true).is_ok()
    }

    pub fn can_cancel(&self) -> bool {
        if self.remote.is_some() {
            self.admit_remote_control(false).is_ok()
        } else {
            transfer_has_admitted_job(self)
        }
    }
}

pub(super) fn transfer_has_admitted_source(transfer: &Transfer) -> bool {
    transfer.source_id.is_some() || transfer.items.iter().any(|item| item.source_id.is_some())
}

pub(super) fn transfer_has_admitted_job(transfer: &Transfer) -> bool {
    transfer.job.is_some() || transfer.items.iter().any(|item| item.job.is_some())
}

pub(super) fn select_primary_ready(
    indexed_ready: &[(usize, ReadyFile)],
) -> (Option<ReadyFile>, Option<Mapping>, Vec<ReadyFile>) {
    let mut sorted = indexed_ready.to_vec();
    sorted.sort_by_key(|(index, _)| *index);
    let primary_ready = sorted
        .iter()
        .find(|(index, _)| *index == 0)
        .map(|(_, file)| file.clone());
    let primary_mapping = primary_ready.as_ref().map(|file| file.mapping.clone());
    let ready_files = sorted.into_iter().map(|(_, file)| file).collect();
    (primary_ready, primary_mapping, ready_files)
}

pub(super) fn invalidate_ready_proofs(transfer: &mut Transfer) {
    if let Some(remote) = transfer.remote.as_mut() {
        remote.ready = None;
        remote.ready_files.clear();
    }
    for item in &mut transfer.items {
        item.ready = None;
    }
}

async fn bounded<T>(
    client: &Client,
    stop: &CancellationToken,
    future: impl Future<Output = std::result::Result<T, connectrpc::ConnectError>>,
) -> Result<T> {
    let lifetime = client.lifetime();
    tokio::select! { biased;
        _ = stop.cancelled() => Err(connectrpc::ConnectError::canceled("capture observation closed").into()),
        _ = lifetime.cancelled() => Err(connectrpc::ConnectError::canceled("borrowed Library client closed").into()),
        result = tokio::time::timeout(CALL_TIMEOUT, future) => result
            .map_err(|_| Error::from(connectrpc::ConnectError::deadline_exceeded("capture RPC deadline")))?
            .map_err(Error::from),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_mapping(id: &str) -> Mapping {
        Mapping {
            provider: "trove.browser".into(),
            remote_id: id.into(),
            version: "v1".into(),
            item_id: format!("item-{id}"),
            source_id: format!("src-{id}"),
            target_key: format!("key-{id}"),
            ..Default::default()
        }
    }

    fn sample_ready(id: &str) -> ReadyFile {
        ReadyFile {
            mapping: sample_mapping(id),
            hash: "a".repeat(64),
            size: 100,
            verified_bytes: 100,
            media_type: "image/jpeg".into(),
        }
    }

    fn sample_transfer() -> Transfer {
        Transfer {
            receipt: CaptureReceipt {
                version: 1,
                capture_id: "cap-1".into(),
                page_id: "page-1".into(),
                media_ids: vec!["m0".into(), "m1".into()],
                expires_at_ms: 1000,
                state: trove_browser_contract::ReceiptState::Claimed,
            },
            command_id: "cmd-0".into(),
            source_id: None,
            job: None,
            outcome: None,
            remote: Some(RemoteObservation {
                dispatch_active: false,
                control_active: false,
                stage: RemoteStage::Submitting,
                node_id: "nas-1".into(),
                service_generation: "gen-1".into(),
                remote_id: Some("m0".into()),
                mapping: None,
                ready: None,
                ready_files: Vec::new(),
                progress: None,
                failure: None,
            }),
            items: vec![
                TransferItem {
                    plugin_id: "trove.browser".into(),
                    media_id: "m0".into(),
                    command_id: "cmd-0".into(),
                    source_id: None,
                    job: None,
                    outcome: None,
                    mapping: None,
                    ready: None,
                },
                TransferItem {
                    plugin_id: "trove.browser".into(),
                    media_id: "m1".into(),
                    command_id: "cmd-1".into(),
                    source_id: Some("src-m1".into()),
                    job: Some(Job {
                        command_id: "cmd-1".into(),
                        source_id: "src-m1".into(),
                        state: "running".into(),
                        ..Default::default()
                    }),
                    outcome: None,
                    mapping: Some(sample_mapping("m1")),
                    ready: Some(sample_ready("m1")),
                },
            ],
        }
    }

    #[test]
    fn non_primary_child_submission_grants_control_eligibility() {
        let transfer = sample_transfer();
        assert!(transfer.source_id.is_none());
        assert!(transfer.job.is_none());
        assert!(transfer_has_admitted_source(&transfer));
        assert!(transfer_has_admitted_job(&transfer));
    }

    #[test]
    fn control_eligibility_tracks_child_receipts_and_live_observation() {
        let mut transfer = sample_transfer();
        assert!(transfer.can_query() && transfer.can_cancel());
        transfer.remote.as_mut().unwrap().dispatch_active = true;
        assert!(!transfer.can_query() && transfer.can_cancel());
        transfer.remote.as_mut().unwrap().control_active = true;
        assert!(!transfer.can_query() && !transfer.can_cancel());
        transfer.remote.as_mut().unwrap().control_active = false;
        transfer.items[1].job = None;
        assert!(!transfer.can_query() && !transfer.can_cancel());
        let remote = transfer.remote.as_mut().unwrap();
        remote.dispatch_active = false;
        remote.stage = RemoteStage::Unconfirmed;
        assert!(transfer.can_query() && transfer.can_cancel());
        transfer.items[1].source_id = None;
        assert!(!transfer.can_query() && !transfer.can_cancel());
        transfer.remote = None;
        transfer.items[1].job = Some(Job::default());
        assert!(!transfer.can_query() && transfer.can_cancel());
    }

    #[test]
    fn a_live_control_hides_the_old_file_even_before_the_first_recheck_poll() {
        let mut observation = sample_transfer().remote.unwrap();
        observation.ready = Some(sample_ready("m0"));
        assert!(observation.settled_file().is_none());
        observation.stage = RemoteStage::Settled;
        assert!(observation.settled_file().is_some());
        observation.control_active = true;
        assert!(observation.settled_file().is_none());
        observation.control_active = false;
        observation.dispatch_active = true;
        assert!(observation.settled_file().is_none());
        observation.dispatch_active = false;
        observation.ready = None;
        assert!(observation.settled_file().is_none());
    }

    #[test]
    fn primary_ready_binds_strictly_to_index_zero_not_completion_order() {
        // Item 2 completed before item 0.
        let (primary, mapping, files) =
            select_primary_ready(&[(2, sample_ready("m2")), (0, sample_ready("m0"))]);
        assert_eq!(primary.unwrap().mapping.remote_id, "m0");
        assert_eq!(mapping.unwrap().remote_id, "m0");
        assert_eq!(files.len(), 2);
        assert_eq!(files[0].mapping.remote_id, "m0");
        assert_eq!(files[1].mapping.remote_id, "m2");

        // If item 0 is not Ready, item 1 cannot hijack primary Ready/Mapping.
        let (primary_none, mapping_none, only_one) =
            select_primary_ready(&[(1, sample_ready("m1"))]);
        assert!(primary_none.is_none());
        assert!(mapping_none.is_none());
        assert_eq!(only_one.len(), 1);
    }

    #[test]
    fn invalidate_ready_proofs_clears_per_item_ready_while_preserving_mapping_identity() {
        let mut transfer = sample_transfer();
        transfer.remote.as_mut().unwrap().ready = Some(sample_ready("m1"));
        transfer.remote.as_mut().unwrap().ready_files = vec![sample_ready("m1")];
        invalidate_ready_proofs(&mut transfer);
        assert!(transfer.remote.as_ref().unwrap().ready.is_none());
        assert!(transfer.remote.as_ref().unwrap().ready_files.is_empty());
        assert!(transfer.items[1].ready.is_none());
        assert_eq!(transfer.items[1].mapping.as_ref().unwrap().remote_id, "m1");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn remote_directory_capture_settles_without_single_file_proof_and_keeps_single_file_strict()
     {
        use std::collections::HashSet;
        use tokio::net::UnixListener;
        use trove_browser_contract::{
            Capture, CapturedMedia, CapturedPage, ScopedHeaders, VERSION, media_id, unix_ms,
        };
        use trove_management::api::ManagementServiceExt;
        use weft_plugin_host::{Endpoint, Registration};
        use weft_plugin_sdk::{
            Call, ConnectError, DiscoverRequest, DiscoveryFrame, DiscoveryStream, Manifest,
            PROTOCOL_VERSION, Plugin, PluginStream, ReadFrame, ReadRequest, Server, Target,
        };

        const FILE_BODY: &[u8] = b"remote single file proof bytes";
        const CHILD_FILES: &[(&str, &str, &[u8])] = &[
            ("p1", "page-1.png", b"remote dir child 1"),
            ("p2", "page-2.png", b"remote dir child 2"),
            ("p3", "page-3.png", b"remote dir child 3"),
        ];

        struct RemoteCaptureTestPlugin {
            id: String,
            artifact: String,
            directory: bool,
        }

        impl Plugin for RemoteCaptureTestPlugin {
            fn manifest(&self) -> Manifest {
                Manifest {
                    plugin_id: self.id.clone(),
                    artifact: self.artifact.clone(),
                    protocol_version: PROTOCOL_VERSION,
                    capabilities: vec!["discover".into(), "read".into()],
                    ..Default::default()
                }
            }

            async fn discover_stream(
                &self,
                call: Call,
                request: DiscoverRequest,
            ) -> std::result::Result<DiscoveryStream, ConnectError> {
                let context: serde_json::Value = serde_json::from_slice(&request.context)
                    .map_err(|_| ConnectError::invalid_argument("invalid context"))?;
                if !self.directory {
                    return Ok(Box::pin(futures::stream::iter([Ok(DiscoveryFrame {
                        invocation: Some(call.invocation).into(),
                        sequence: 1,
                        r#final: true,
                        entry: Some(Target {
                            id: request.target,
                            display_name: "single.bin".into(),
                            version: "v1".into(),
                            directory: false,
                            size: Some(FILE_BODY.len() as u64),
                            ..Default::default()
                        })
                        .into(),
                        ..Default::default()
                    })])));
                }
                if request.target.starts_with("media:") {
                    let mut frame = DiscoveryFrame {
                        invocation: Some(call.invocation).into(),
                        sequence: 1,
                        r#final: true,
                        entry: Some(Target {
                            id: request.target,
                            display_name: "Remote Work Dir".into(),
                            version: "dir-v1".into(),
                            directory: true,
                            size: None,
                            ..Default::default()
                        })
                        .into(),
                        ..Default::default()
                    };
                    if !request.describe_only {
                        let selected: Option<HashSet<String>> = context["capture"]
                            .get("selected_asset_ids")
                            .and_then(|v| v.as_array())
                            .filter(|arr| !arr.is_empty())
                            .map(|arr| {
                                arr.iter()
                                    .filter_map(|v| v.as_str().map(str::to_owned))
                                    .collect()
                            });
                        for (cid, name, bytes) in CHILD_FILES {
                            if selected
                                .as_ref()
                                .is_some_and(|wanted| !wanted.contains(*cid))
                            {
                                continue;
                            }
                            frame.targets.push(Target {
                                id: format!("child:{cid}"),
                                display_name: (*name).into(),
                                version: "v1".into(),
                                directory: false,
                                size: Some(bytes.len() as u64),
                                ..Default::default()
                            });
                        }
                    }
                    return Ok(Box::pin(futures::stream::iter([Ok(frame)])));
                }
                let cid = request
                    .target
                    .strip_prefix("child:")
                    .ok_or_else(|| ConnectError::not_found("unknown child"))?;
                let (_, name, bytes) = CHILD_FILES
                    .iter()
                    .find(|(id, _, _)| *id == cid)
                    .ok_or_else(|| ConnectError::not_found("unknown child"))?;
                Ok(Box::pin(futures::stream::iter([Ok(DiscoveryFrame {
                    invocation: Some(call.invocation).into(),
                    sequence: 1,
                    r#final: true,
                    entry: Some(Target {
                        id: request.target,
                        display_name: (*name).into(),
                        version: "v1".into(),
                        directory: false,
                        size: Some(bytes.len() as u64),
                        ..Default::default()
                    })
                    .into(),
                    ..Default::default()
                })])))
            }

            async fn read(
                &self,
                call: Call,
                request: ReadRequest,
            ) -> std::result::Result<PluginStream, ConnectError> {
                let data = if !self.directory {
                    FILE_BODY.to_vec()
                } else {
                    let cid = request
                        .target
                        .id
                        .strip_prefix("child:")
                        .ok_or_else(|| ConnectError::not_found("unknown child"))?;
                    CHILD_FILES
                        .iter()
                        .find(|(id, _, _)| *id == cid)
                        .ok_or_else(|| ConnectError::not_found("unknown child"))?
                        .2
                        .to_vec()
                };
                Ok(Box::pin(async_stream::try_stream! {
                    yield ReadFrame {
                        invocation: Some(call.invocation.clone()).into(),
                        sequence: 1,
                        offset: 0,
                        data: data.clone(),
                        ..Default::default()
                    };
                    yield ReadFrame {
                        invocation: Some(call.invocation).into(),
                        sequence: 2,
                        offset: data.len() as u64,
                        complete: true,
                        ..Default::default()
                    };
                }))
            }
        }

        let dir = tempfile::Builder::new()
            .prefix("tr-")
            .tempdir_in("/tmp")
            .unwrap();
        let host = crate::TroveHost::initialize(crate::Config {
            files: weft_file_host::Config {
                data_root: dir.path().join("data"),
                log_filter: "warn".into(),
                ingest: weft_ingest::Config {
                    provider_capacity: Default::default(),
                    lease_ms: 3_000,
                    call_timeout: Duration::from_secs(30),
                    max_staging_bytes: 16 * 1024 * 1024,
                },
            },
            routes: None,
        })
        .await
        .unwrap();
        host.management()
            .enable_route(api::RouteEnable {
                node_id: "direct".into(),
                enabled: true,
                ..Default::default()
            })
            .await
            .unwrap();

        let plugin_stop = CancellationToken::new();
        let mut plugin_tasks = Vec::new();
        let mut plugin_socks = Vec::new();
        for (plugin_id, directory) in [("trove.browser", false), ("trove.provider-dir", true)] {
            let sock = dir.path().join(format!("{plugin_id}.sock"));
            let listener = UnixListener::bind(&sock).unwrap();
            let server = Server::new(RemoteCaptureTestPlugin {
                id: plugin_id.into(),
                artifact: "v1".into(),
                directory,
            })
            .unwrap();
            plugin_tasks.push(tokio::spawn(server.serve(listener, plugin_stop.clone())));
            host.management()
                .register(
                    Registration {
                        plugin_id: plugin_id.into(),
                        artifact: "v1".into(),
                        endpoint: Endpoint::DevelopmentSocket(sock.clone()),
                        startup_timeout: Duration::from_secs(5),
                        shutdown_timeout: Duration::from_secs(2),
                    },
                    None,
                )
                .await
                .unwrap();
            plugin_socks.push(sock);
        }

        // Serve both platform RPC and ManagementService over one loopback TLS HTTP/2 listener.
        let cert = rcgen::generate_simple_self_signed(vec!["127.0.0.1".into()]).unwrap();
        let cert_pem = cert.cert.pem();
        let key_der = tokio_rustls::rustls::pki_types::PrivateKeyDer::Pkcs8(
            cert.signing_key.serialize_der().into(),
        );
        let cert_der = cert.cert.der().clone();
        #[allow(deprecated)]
        let crypto_provider = tokio_rustls::rustls::crypto::ring::default_provider();
        let mut tls_cfg =
            tokio_rustls::rustls::ServerConfig::builder_with_provider(Arc::new(crypto_provider))
                .with_safe_default_protocol_versions()
                .unwrap()
                .with_no_client_auth()
                .with_single_cert(vec![cert_der], key_der)
                .unwrap();
        tls_cfg.alpn_protocols = vec![b"h2".to_vec()];
        let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(tls_cfg));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let router = crate::platform_router_for_workspace(
            host.files.owner().clone(),
            "remote-dir-capture",
            Arc::new(|_| Ok(())),
        );
        let router = weft_core::peer::PeerService::new(
            host.files.owner().clone(),
            PeerScope {
                app_id: "trove".into(),
                workspace_id: "remote-dir-capture".into(),
            },
        )
        .unwrap()
        .register(router);
        let router = Arc::new(trove_management::rpc::Rpc::new(
            host.management().clone(),
            Arc::new(|_| Ok(())),
        ))
        .register(router);
        let service = weft_core::rpc::configured_service(router);
        let server_stop = CancellationToken::new();
        let server_stop_loop = server_stop.clone();
        let server_task = tokio::spawn(async move {
            loop {
                let accepted = tokio::select! {
                    _ = server_stop_loop.cancelled() => break,
                    res = listener.accept() => res,
                };
                let Ok((stream, _)) = accepted else { break };
                let acceptor = acceptor.clone();
                let svc = service.clone();
                tokio::spawn(async move {
                    let Ok(tls) = acceptor.accept(stream).await else {
                        return;
                    };
                    let _ = hyper::server::conn::http2::Builder::new(
                        hyper_util::rt::TokioExecutor::new(),
                    )
                    .serve_connection(
                        hyper_util::rt::TokioIo::new(tls),
                        hyper_util::service::TowerToHyperService::new(svc),
                    )
                    .await;
                });
            }
        });

        let library_token = "synthetic-remote-library-token-at-least-32-bytes";
        let management_token = "synthetic-remote-management-token-at-least-32-bytes";
        let client = Client::peer(&format!("https://{addr}"), &cert_pem, library_token).unwrap();
        let capture_cfg = Config {
            destination: Destination {
                workspace_id: "remote-dir-capture".into(),
                parent_item_id: None,
                route: api::RouteChoice {
                    selection: Some(api::route_choice::Selection::Direct(true)),
                    ..Default::default()
                },
                max_file_bytes: 1024 * 1024,
            },
            extension_origin: "chrome-extension://aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".into(),
            listen: "127.0.0.1:0".parse().unwrap(),
        };
        let remote_cfg = RemoteConfig::new(capture_cfg, management_token).unwrap();
        let (state_tx, _) = watch::channel(Snapshot::default());
        let remote_stop = CancellationToken::new();
        let remote = Arc::new(
            Remote::prepare(
                client.clone(),
                &remote_cfg,
                remote_stop.clone(),
                state_tx.clone(),
            )
            .await
            .unwrap(),
        );

        let seed_transfer = |capture: &Capture| {
            let receipt = capture.receipt().unwrap();
            let id = receipt.capture_id.clone();
            insert(&state_tx, receipt, &uuid::Uuid::now_v7().to_string());
            remote.update(&id, |t| {
                t.remote = Some(RemoteObservation {
                    dispatch_active: false,
                    control_active: false,
                    stage: RemoteStage::Preparing,
                    node_id: remote.node.clone(),
                    service_generation: remote.generation.clone(),
                    remote_id: None,
                    mapping: None,
                    ready: None,
                    ready_files: Vec::new(),
                    progress: None,
                    failure: None,
                });
            });
            id
        };

        // 1. Remote work directory capture (1 directory root + 3 child files) settles cleanly without ReadyFile.
        let now = unix_ms().unwrap();
        let dir_capture = Capture {
            version: VERSION,
            capture_id: uuid::Uuid::now_v7().to_string(),
            provider: "provider-dir".into(),
            captured_at_ms: now,
            expires_at_ms: now + 300_000,
            page: CapturedPage {
                url: "https://origin-a.invalid/works/dir-10".into(),
                title: "Remote Gallery".into(),
                source_key: Some("work-dir-10".into()),
                headers: None,
            },
            media: vec![CapturedMedia {
                url: "https://origin-a.invalid/works/dir-10".into(),
                display_name: "Remote Gallery".into(),
                source_key: Some("work-dir-10".into()),
                headers: ScopedHeaders {
                    origin: "https://origin-a.invalid".into(),
                    values: Vec::new(),
                },
            }],
            page_metadata: None,
            selected_asset_ids: Vec::new(),
            observed_snapshot: None,
        };
        let expected_dir_remote_id = media_id(&dir_capture, &dir_capture.media[0]).unwrap();
        let dir_id = seed_transfer(&dir_capture);
        remote.dispatch(dir_capture, &dir_id).await.unwrap();

        let settled_dir = remote.transfer(&dir_id).unwrap();
        let obs = settled_dir.remote.as_ref().unwrap();
        assert_eq!(obs.stage, RemoteStage::Settled);
        assert!(obs.ready.is_none());
        assert!(obs.ready_files.is_empty());
        let root_mapping = obs
            .mapping
            .as_ref()
            .expect("verified directory root mapping");
        assert!(root_mapping.directory);
        assert_eq!(root_mapping.provider, "trove.provider-dir");
        assert_eq!(root_mapping.remote_id, expected_dir_remote_id);
        let dir_job = settled_dir.job.as_ref().unwrap();
        assert_eq!(
            (
                dir_job.state.as_str(),
                dir_job.targets,
                dir_job.published_files
            ),
            ("completed", 4, 3)
        );
        // Re-observing the settled directory capture succeeds and preserves verified mapping.
        remote.observe(&dir_id).await.unwrap();
        assert_eq!(
            remote
                .transfer(&dir_id)
                .unwrap()
                .remote
                .as_ref()
                .unwrap()
                .stage,
            RemoteStage::Settled
        );

        // 2. Partial-selection directory capture (`selected_asset_ids: ["p2"]`) publishes 1 child inside directory root and settles cleanly.
        let partial_dir = Capture {
            version: VERSION,
            capture_id: uuid::Uuid::now_v7().to_string(),
            provider: "provider-dir".into(),
            captured_at_ms: now,
            expires_at_ms: now + 300_000,
            page: CapturedPage {
                url: "https://origin-a.invalid/works/dir-11".into(),
                title: "Remote Gallery Partial".into(),
                source_key: Some("work-dir-11".into()),
                headers: None,
            },
            media: vec![CapturedMedia {
                url: "https://origin-a.invalid/works/dir-11".into(),
                display_name: "Remote Gallery Partial".into(),
                source_key: Some("work-dir-11".into()),
                headers: ScopedHeaders {
                    origin: "https://origin-a.invalid".into(),
                    values: Vec::new(),
                },
            }],
            page_metadata: None,
            selected_asset_ids: vec!["p2".into()],
            observed_snapshot: None,
        };
        let partial_id = seed_transfer(&partial_dir);
        remote.dispatch(partial_dir, &partial_id).await.unwrap();
        let partial_settled = remote.transfer(&partial_id).unwrap();
        assert_eq!(
            partial_settled.remote.as_ref().unwrap().stage,
            RemoteStage::Settled
        );
        assert!(partial_settled.remote.as_ref().unwrap().ready.is_none());
        assert!(
            partial_settled
                .remote
                .as_ref()
                .unwrap()
                .mapping
                .as_ref()
                .unwrap()
                .directory
        );
        assert_eq!(
            (
                partial_settled.job.as_ref().unwrap().targets,
                partial_settled.job.as_ref().unwrap().published_files
            ),
            (2, 1)
        );

        // 3. Single-file capture still verifies and returns strict `ReadyFile` proof.
        let file_capture = Capture {
            version: VERSION,
            capture_id: uuid::Uuid::now_v7().to_string(),
            provider: "browser".into(),
            captured_at_ms: now,
            expires_at_ms: now + 300_000,
            page: CapturedPage {
                url: "https://origin-a.invalid/page".into(),
                title: "Single File".into(),
                source_key: None,
                headers: None,
            },
            media: vec![CapturedMedia {
                url: "https://origin-a.invalid/single.bin".into(),
                display_name: "single.bin".into(),
                source_key: None,
                headers: ScopedHeaders {
                    origin: "https://origin-a.invalid".into(),
                    values: Vec::new(),
                },
            }],
            page_metadata: None,
            selected_asset_ids: Vec::new(),
            observed_snapshot: None,
        };
        let file_id = seed_transfer(&file_capture);
        remote.dispatch(file_capture, &file_id).await.unwrap();
        let file_settled = remote.transfer(&file_id).unwrap();
        let file_obs = file_settled.remote.as_ref().unwrap();
        assert_eq!(file_obs.stage, RemoteStage::Settled);
        let ready = file_obs
            .ready
            .as_ref()
            .expect("single-file ReadyFile proof");
        assert!(!ready.mapping.directory);
        assert_eq!(ready.verified_bytes, FILE_BODY.len() as u64);

        // 4. Invalid completed job counts (zero published files, or non-directory targets == published_files > 1) fail closed.
        for (targets, published_files) in [(1, 0), (2, 0), (2, 2)] {
            let mut bogus = dir_job.clone();
            bogus.targets = targets;
            bogus.published_files = published_files;
            assert!(
                remote
                    .verify_completed_item(
                        &dir_id,
                        0,
                        &bogus.command_id,
                        "trove.provider-dir",
                        &bogus,
                    )
                    .await
                    .is_err(),
                "must fail closed for targets={targets}, published_files={published_files}"
            );
        }

        remote_stop.cancel();
        server_stop.cancel();
        server_task.await.unwrap();
        host.management()
            .remove_plugin("trove.browser")
            .await
            .unwrap();
        host.management()
            .remove_plugin("trove.provider-dir")
            .await
            .unwrap();
        plugin_stop.cancel();
        for task in plugin_tasks {
            task.await.unwrap().unwrap();
        }
        for sock in plugin_socks {
            let _ = std::fs::remove_file(sock);
        }
        host.close().await.unwrap();
    }
}
