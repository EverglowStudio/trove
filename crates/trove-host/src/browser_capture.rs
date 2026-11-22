//! A browser inbox for a concrete local or remote product owner. Capture bytes stay in
//! memory; durable identity, execution and publication remain in Management.
mod dispatch;
mod remote;

pub use remote::{ReadyFile, RemoteConfig, RemoteObservation, RemoteStage};

use crate::{Completion, Error, Result, TroveHost};
use futures::{FutureExt, StreamExt, future::BoxFuture, stream::FuturesUnordered};
use std::{
    net::SocketAddr,
    sync::{Arc, Mutex},
};
use tokio::{
    net::TcpListener,
    sync::{oneshot, watch},
};
use tokio_util::sync::CancellationToken;
use trove_browser_contract::{CaptureReceipt, unix_ms};
use trove_browser_helper::Receiver;
use trove_management::{
    Management,
    api::{Job, RouteChoice},
};

const SESSION_MS: u64 = 60 * 60 * 1000;
pub const MAX_TRANSFERS: usize = trove_browser_helper::MAX_CAPTURES;

/// Fixed when the user connects a destination, never taken from webpage input.
#[derive(Clone)]
pub struct Destination {
    pub workspace_id: String,
    pub parent_item_id: Option<String>,
    pub route: RouteChoice,
    pub max_file_bytes: u64,
}

#[derive(Clone)]
pub struct Config {
    pub destination: Destination,
    pub extension_origin: String,
    /// The product uses 127.0.0.1:19281. Port zero supports isolated embedding.
    pub listen: SocketAddr,
}

/// Short-lived connection material. Do not log or persist this value.
#[derive(Clone)]
pub struct Connection {
    pub endpoint: String,
    pub capture_token: String,
    pub expires_at_ms: u64,
}

#[derive(Clone)]
pub enum Outcome {
    /// A settled Execution::wait or remote WaitJob observation.
    Job(Box<Job>),
    Failed(Error),
    CancelledBeforeDispatch,
    /// A remote request may have committed. Only query the same command.
    Unconfirmed(Error),
    /// The local observer stopped; the NAS job was not cancelled.
    Detached,
}

#[derive(Clone)]
pub struct Transfer {
    pub receipt: CaptureReceipt,
    pub command_id: String,
    pub source_id: Option<String>,
    /// Last actual Management observation, not an invented byte-progress model.
    pub job: Option<Job>,
    pub outcome: Option<Outcome>,
    pub remote: Option<RemoteObservation>,
}

#[derive(Clone, Default)]
pub struct Snapshot {
    pub accepting: bool,
    pub closed: bool,
    pub transfers: Vec<Transfer>,
    pub evicted: u64,
    pub cancelled_before_dispatch: u64,
    pub failure: Option<Error>,
}

#[derive(Default)]
struct Admission {
    closed: bool,
    receiver: Option<Arc<Receiver>>,
    failure: Option<Error>,
}

/// The Host retains this owner. Dropping a connection or watch never drops work.
pub struct BrowserCapture {
    admission: Arc<Mutex<Admission>>,
    stop: CancellationToken,
    state: watch::Sender<Snapshot>,
    connection: weft_core::task::Owned<Result<Connection>>,
    done: Completion,
    owner: CaptureOwner,
}

enum CaptureOwner {
    Local(Arc<Management>),
    Remote(remote::Control),
}

impl TroveHost {
    pub async fn enable_browser_capture(&self, config: Config) -> Result<Arc<BrowserCapture>> {
        let capture = {
            let mut admission = self.admission.lock().expect("Trove host admission");
            if admission.close.is_some() || admission.capture.is_some() {
                return Err(Error::Invalid(
                    "browser capture already enabled or host closing",
                ));
            }
            let capture =
                BrowserCapture::start(self.files.clone(), self.management.clone(), config);
            admission.capture = Some(capture.clone());
            capture
        };
        connected_capture(capture).await
    }

    /// Retain remote capture on this same Host while borrowing the Library's
    /// actual NAS Client. Host close drains only local observation resources.
    pub async fn enable_remote_browser_capture(
        &self,
        client: &weft_core::client::Client,
        config: RemoteConfig,
    ) -> Result<Arc<BrowserCapture>> {
        let capture = {
            let mut admission = self.admission.lock().expect("Trove host admission");
            if admission.close.is_some() || admission.capture.is_some() {
                return Err(Error::Invalid(
                    "browser capture already enabled or host closing",
                ));
            }
            let capture = BrowserCapture::remote(client, config);
            admission.capture = Some(capture.clone());
            capture
        };
        connected_capture(capture).await
    }
}

// Failed admission never leaves a borrowed-client user to discover and drain a
// hidden owner. The Host still retains its single slot, including the result.
async fn connected_capture(capture: Arc<BrowserCapture>) -> Result<Arc<BrowserCapture>> {
    match capture.connection().await {
        Ok(_) => Ok(capture),
        Err(cause) => Error::combine(Err(cause), capture.close().await),
    }
}

impl BrowserCapture {
    fn start(
        files: Arc<weft_file_host::FileHost>,
        management: Arc<Management>,
        config: Config,
    ) -> Arc<Self> {
        let admission = Arc::new(Mutex::new(Admission::default()));
        let stop = CancellationToken::new();
        let (state, _) = watch::channel(Snapshot::default());
        let (connected, connection) = oneshot::channel();
        let task_admission = admission.clone();
        let task_stop = stop.clone();
        let task_state = state.clone();
        let task_management = management.clone();
        let task = tokio::spawn(async move {
            let prepared = dispatch::prepare(&files, &task_management, &config).await;
            let result = match prepared {
                Err(error) => {
                    let _ = connected.send(Err(error.clone()));
                    Err(error)
                }
                Ok(artifact) => {
                    Worker {
                        config,
                        node: files.owner().identity().to_owned(),
                        artifact,
                        management: task_management,
                        admission: task_admission.clone(),
                        stop: task_stop,
                        state: task_state.clone(),
                    }
                    .run(connected)
                    .await
                }
            };
            let seal = task_admission
                .lock()
                .expect("capture admission")
                .failure
                .clone();
            let result = Error::combine(result, seal.map_or(Ok(()), Err));
            task_state.send_modify(|state| {
                state.accepting = false;
                state.closed = true;
                state.failure = result.clone().err();
            });
            result
        });
        Arc::new(Self {
            admission,
            stop,
            state,
            owner: CaptureOwner::Local(management),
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

    pub async fn connection(&self) -> Result<Connection> {
        let connection = self.connection.clone().await?;
        if self.admission.lock().expect("capture admission").closed
            || unix_ms().map_err(contract)? >= connection.expires_at_ms
        {
            return Err(Error::Invalid("browser capture connection is closed"));
        }
        Ok(connection)
    }

    pub fn snapshot(&self) -> Snapshot {
        self.state.borrow().clone()
    }
    pub fn states(&self) -> watch::Receiver<Snapshot> {
        self.state.subscribe()
    }

    /// Borrow the actual Library client and its lifetime. Await `connection()`
    /// before presenting the extension connection. Close this owner before the
    /// borrowed Client; neither drop nor close cancels a NAS execution.
    pub fn remote(client: &weft_core::client::Client, config: RemoteConfig) -> Arc<Self> {
        remote::start(client.clone(), config)
    }

    /// Query only the receipt's original command; this never starts work again.
    /// Once queued, the owner completes the query even if its caller disappears.
    pub async fn query(&self, capture_id: &str) -> Result<Transfer> {
        match &self.owner {
            CaptureOwner::Remote(control) => control.query(capture_id).await,
            CaptureOwner::Local(_) => Err(Error::Invalid("query requires a remote capture owner")),
        }
    }

    /// Explicitly cancels the original command, independently of observation.
    pub async fn cancel(&self, capture_id: &str) -> Result<Job> {
        match &self.owner {
            CaptureOwner::Remote(control) => control.cancel(capture_id).await,
            CaptureOwner::Local(management) => {
                let command = self
                    .state
                    .borrow()
                    .transfers
                    .iter()
                    .find(|transfer| {
                        transfer.receipt.capture_id == capture_id && transfer.job.is_some()
                    })
                    .map(|transfer| transfer.command_id.clone())
                    .ok_or(Error::Invalid(
                        "capture has no dispatched job in this window",
                    ))?;
                management.cancel(&command).await.map_err(Error::from)
            }
        }
    }

    pub fn begin_close(&self) {
        let mut admission = self.admission.lock().expect("capture admission");
        admission.closed = true;
        if let Some(receiver) = &admission.receiver
            && let Err(error) = receiver.seal()
        {
            admission.failure.get_or_insert_with(|| helper(error));
        }
        self.stop.cancel();
    }

    pub async fn close(&self) -> Result<()> {
        self.begin_close();
        self.done.clone().await
    }
    pub async fn wait_stopped(&self) -> Result<()> {
        self.done.clone().await
    }
}

impl Drop for BrowserCapture {
    fn drop(&mut self) {
        self.begin_close();
    }
}

type Active = BoxFuture<'static, (String, Result<Job>)>;

struct Worker {
    config: Config,
    node: String,
    artifact: String,
    management: Arc<Management>,
    admission: Arc<Mutex<Admission>>,
    stop: CancellationToken,
    state: watch::Sender<Snapshot>,
}
impl Worker {
    async fn run(self, connected: oneshot::Sender<Result<Connection>>) -> Result<()> {
        let Self {
            config,
            node,
            artifact,
            management,
            admission,
            stop,
            state,
        } = self;
        let opened = open_receiver(&config, &admission).await;
        let (listener, receiver, connection) = match opened {
            Ok(value) => value,
            Err(error) => {
                let _ = connected.send(Err(error.clone()));
                return Err(error);
            }
        };
        let server_stop = CancellationToken::new();
        let server = tokio::spawn(trove_browser_helper::serve(
            listener,
            receiver.clone(),
            server_stop.clone(),
        ));
        let server = weft_core::task::Owned::observe(
            async move { server.await?.map_err(Error::from) },
            Error::task_lost,
        );
        state.send_modify(|state| state.accepting = true);
        let _ = connected.send(Ok(connection));
        let mut active = FuturesUnordered::<Active>::new();
        let result = loop {
            tokio::select! { biased;
                _ = stop.cancelled() => break Ok(()),
                result = server.clone() => break result.and(Err(Error::Invalid("capture listener stopped unexpectedly"))),
                Some((id, result)) = active.next(), if !active.is_empty() => settle(&state, &id, result),
                receipt = receiver.next_pending(&stop), if active.len() < MAX_TRANSFERS => {
                    match receipt {
                        Ok(Some(receipt)) => {
                            let now = match unix_ms().map_err(contract) {
                                Ok(now) => now,
                                Err(error) => break Err(error),
                            };
                            let capture = match receiver.claim(&receipt.capture_id, now) {
                                Ok(capture) => capture,
                                Err(trove_browser_helper::Error::NotFound | trove_browser_helper::Error::Conflict) => continue,
                                Err(error) => break Err(helper(error)),
                            };
                            let id = receipt.capture_id.clone();
                            let command = uuid::Uuid::new_v4().to_string();
                            insert(&state, receipt, &command);
                            let dispatch = dispatch::Dispatch { management: &management, destination: &config.destination,
                                node: &node, artifact: &artifact, stop: &stop, state: &state };
                            match dispatch.start(capture, &command).await {
                                Ok(Some(execution)) => active.push(async move { (id, execution.wait().await.map_err(Error::from)) }.boxed()),
                                Ok(None) => {},
                                Err(error) => settle(&state, &id, Err(error)),
                            }
                        },
                        Ok(None) | Err(trove_browser_helper::Error::Unauthorized) => break Ok(()),
                        Err(error) => break Err(helper(error)),
                    }
                }
            }
        };
        state.send_modify(|state| state.accepting = false);
        let sealed = receiver.seal().map_err(helper);
        // Observe all already accepted, still-live inbox entries before serve clears
        // them. They never become new business work during shutdown.
        let drained = drain_pending(&receiver, &state).await;
        let commands: Vec<_> = state
            .borrow()
            .transfers
            .iter()
            .filter(|transfer| transfer.outcome.is_none() && transfer.job.is_some())
            .map(|transfer| transfer.command_id.clone())
            .collect();
        let cancelled =
            futures::future::join_all(commands.iter().map(|command| management.cancel(command)))
                .await;
        let mut cleanup = Ok(());
        for result in cancelled {
            cleanup = Error::combine(cleanup, result.map(|_| ()).map_err(Error::from));
        }
        while let Some((id, result)) = active.next().await {
            settle(&state, &id, result);
        }
        server_stop.cancel();
        let transport = server.await;
        admission.lock().expect("capture admission").closed = true;
        Error::combine(
            result,
            Error::combine(
                sealed,
                Error::combine(drained, Error::combine(cleanup, transport)),
            ),
        )
    }
}

async fn open_receiver(
    config: &Config,
    admission: &Mutex<Admission>,
) -> Result<(TcpListener, Arc<Receiver>, Connection)> {
    if !config.listen.ip().is_loopback() {
        return Err(Error::Invalid("capture listener must be loopback"));
    }
    let expires_at_ms = unix_ms()
        .map_err(contract)?
        .checked_add(SESSION_MS)
        .ok_or(Error::Invalid("capture authorization clock overflow"))?;
    let capture_token = secret();
    let receiver = Receiver::new(trove_browser_helper::Config {
        capture_token: capture_token.clone(),
        consumer_token: secret(),
        extension_origin: config.extension_origin.clone(),
        authorized_until_ms: expires_at_ms,
    })
    .map_err(helper)?;
    let listener = TcpListener::bind(config.listen).await?;
    let connection = Connection {
        endpoint: format!(
            "http://{}{}",
            listener.local_addr()?,
            trove_browser_helper::CAPTURE_PATH
        ),
        capture_token,
        expires_at_ms,
    };
    {
        let mut admission = admission.lock().expect("capture admission");
        if admission.closed {
            return Err(Error::Invalid("host closed during capture startup"));
        }
        admission.receiver = Some(receiver.clone());
    }
    Ok((listener, receiver, connection))
}

fn insert(state: &watch::Sender<Snapshot>, receipt: CaptureReceipt, command: &str) {
    state.send_modify(|state| {
        if state.transfers.len() == MAX_TRANSFERS {
            let old = state
                .transfers
                .iter()
                .position(|value| value.outcome.is_some())
                .expect("active captures are never evicted");
            state.transfers.remove(old);
            state.evicted = state.evicted.saturating_add(1);
        }
        state.transfers.push(Transfer {
            receipt,
            command_id: command.into(),
            source_id: None,
            job: None,
            outcome: None,
            remote: None,
        });
    });
}

fn settle(state: &watch::Sender<Snapshot>, id: &str, result: Result<Job>) {
    state.send_modify(|state| {
        if let Some(transfer) = state
            .transfers
            .iter_mut()
            .find(|value| value.receipt.capture_id == id)
        {
            transfer.outcome = Some(match result {
                Ok(job) => {
                    transfer.job = Some(job.clone());
                    Outcome::Job(Box::new(job))
                }
                Err(error) => Outcome::Failed(error),
            });
        }
    });
}

async fn drain_pending(receiver: &Receiver, state: &watch::Sender<Snapshot>) -> Result<()> {
    let stop = CancellationToken::new();
    loop {
        let receipt = match receiver.next_pending(&stop).await {
            Ok(Some(receipt)) => receipt,
            Ok(None) | Err(trove_browser_helper::Error::Unauthorized) => return Ok(()),
            Err(error) => return Err(helper(error)),
        };
        match receiver.claim(&receipt.capture_id, unix_ms().map_err(contract)?) {
            Ok(_) => {
                // A full active window is still retained until its original joins
                // finish. A closed inbox need not invent a job for these entries.
                state.send_modify(|state| {
                    state.cancelled_before_dispatch =
                        state.cancelled_before_dispatch.saturating_add(1)
                });
            }
            Err(trove_browser_helper::Error::NotFound | trove_browser_helper::Error::Conflict) => {}
            Err(error) => return Err(helper(error)),
        }
    }
}

fn secret() -> String {
    format!(
        "{}{}",
        uuid::Uuid::new_v4().simple(),
        uuid::Uuid::new_v4().simple()
    )
}
fn helper(error: trove_browser_helper::Error) -> Error {
    Error::BrowserCapture(Arc::new(error))
}
fn contract(error: trove_browser_contract::Error) -> Error {
    helper(trove_browser_helper::Error::Capture(error))
}
