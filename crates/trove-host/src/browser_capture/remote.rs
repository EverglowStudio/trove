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
        })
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
