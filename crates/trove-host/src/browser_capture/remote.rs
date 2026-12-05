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
}
