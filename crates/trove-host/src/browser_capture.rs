//! A browser inbox for a concrete local or remote product owner. Capture bytes stay in
//! memory; durable identity, execution and publication remain in Management.
mod dispatch;
mod native_bridge;
mod remote;

pub(crate) use native_bridge::NativeBridgeRegistry;
pub use native_bridge::{NativeBridge, NativeBridgeConfig, RemoteBridgePeer};
pub use remote::{
    PairedJobWatch, ReadyFile, RemoteConfig, RemoteObservation, RemoteStage,
    paired_management_client,
};

use crate::{Completion, Error, Result, TroveHost};
use futures::{FutureExt, StreamExt, future::BoxFuture, stream::FuturesUnordered};
use std::{
    collections::HashMap,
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
/// Maximum concurrent local/remote browser capture sessions hosted by one TroveHost.
pub const MAX_CAPTURE_SLOTS: usize = 8;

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

/// Per-item execution state for single- or multi-media captures.
#[derive(Clone)]
pub struct TransferItem {
    pub plugin_id: String,
    pub media_id: String,
    pub command_id: String,
    pub source_id: Option<String>,
    pub job: Option<Job>,
    pub outcome: Option<Outcome>,
    /// Preserved remote mapping identity across Ready invalidations / query rechecks.
    pub mapping: Option<trove_management::api::Mapping>,
    pub ready: Option<ReadyFile>,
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
    /// Per-media execution entries for multi-file and partial-selection captures.
    pub items: Vec<TransferItem>,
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
    /// Capture IDs sealed against further child admission before/during cancellation.
    cancelled_captures: std::collections::HashSet<String>,
}

#[derive(Default)]
struct SlotPool {
    closing: bool,
    slots: Vec<Arc<BrowserCapture>>,
    retained_failure: Option<Error>,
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
    Coordinator(Arc<Mutex<SlotPool>>),
}

impl TroveHost {
    pub async fn enable_browser_capture(&self, config: Config) -> Result<Arc<BrowserCapture>> {
        let (coordinator, capture) = {
            let mut admission = self.admission.lock().expect("Trove host admission");
            if admission.close.is_some() {
                return Err(Error::Invalid("host closing"));
            }
            let coordinator = admission
                .capture
                .get_or_insert_with(BrowserCapture::coordinator)
                .clone();
            let capture = coordinator.admit_slot(|| {
                BrowserCapture::start(self.files.clone(), self.management.clone(), config)
            })?;
            (coordinator, capture)
        };
        connected_capture(coordinator, capture).await
    }

    /// Retain remote capture on this same Host while borrowing the Library's
    /// actual NAS Client. Host close drains only local observation resources.
    pub async fn enable_remote_browser_capture(
        &self,
        client: &weft_core::client::Client,
        config: RemoteConfig,
    ) -> Result<Arc<BrowserCapture>> {
        let (coordinator, capture) = {
            let mut admission = self.admission.lock().expect("Trove host admission");
            if admission.close.is_some() {
                return Err(Error::Invalid("host closing"));
            }
            let coordinator = admission
                .capture
                .get_or_insert_with(BrowserCapture::coordinator)
                .clone();
            let capture = coordinator.admit_slot(|| BrowserCapture::remote(client, config))?;
            (coordinator, capture)
        };
        connected_capture(coordinator, capture).await
    }

    /// Count currently active (non-closed) browser capture slots on this Host.
    pub fn browser_capture_active_slots(&self) -> usize {
        let admission = self.admission.lock().expect("Trove host admission");
        admission
            .capture
            .as_ref()
            .map_or(0, |coordinator| coordinator.active_slot_count())
    }
}

// Failed admission never leaves a borrowed-client user to discover and drain a
// hidden owner. The coordinator records the failure so host close still surfaces it.
async fn connected_capture(
    coordinator: Arc<BrowserCapture>,
    capture: Arc<BrowserCapture>,
) -> Result<Arc<BrowserCapture>> {
    match capture.connection().await {
        Ok(_) => Ok(capture),
        Err(cause) => {
            let drained = Error::combine(Err(cause), capture.close().await);
            coordinator.record_closed_slot(&capture, drained.as_ref().err().cloned());
            drained.map(|()| capture)
        }
    }
}

impl BrowserCapture {
    fn coordinator() -> Arc<Self> {
        let admission = Arc::new(Mutex::new(Admission::default()));
        let pool = Arc::new(Mutex::new(SlotPool::default()));
        let stop = CancellationToken::new();
        let (state, _) = watch::channel(Snapshot::default());
        let task_pool = pool.clone();
        let task_stop = stop.clone();
        let task_state = state.clone();
        let task = tokio::spawn(async move {
            task_stop.cancelled().await;
            let (slots, retained) = {
                let mut guard = task_pool.lock().expect("capture slot pool");
                guard.closing = true;
                (
                    std::mem::take(&mut guard.slots),
                    guard.retained_failure.take(),
                )
            };
            let results = futures::future::join_all(slots.iter().map(|slot| slot.close())).await;
            let mut combined = retained.map_or(Ok(()), Err);
            for result in results {
                combined = Error::combine(combined, result);
            }
            task_state.send_modify(|snapshot| {
                snapshot.accepting = false;
                snapshot.closed = true;
                snapshot.failure = combined.clone().err();
            });
            combined
        });
        Arc::new(Self {
            admission,
            stop,
            state,
            owner: CaptureOwner::Coordinator(pool),
            connection: weft_core::task::Owned::observe(
                async { Err(Error::Invalid("coordinator does not expose a connection")) },
                Error::task_lost,
            ),
            done: weft_core::task::Owned::observe(async move { task.await? }, Error::task_lost),
        })
    }

    fn admit_slot(
        &self,
        create: impl FnOnce() -> Arc<BrowserCapture>,
    ) -> Result<Arc<BrowserCapture>> {
        let CaptureOwner::Coordinator(pool) = &self.owner else {
            return Err(Error::Invalid("browser capture coordinator unavailable"));
        };
        let mut guard = pool.lock().expect("capture slot pool");
        if guard.closing {
            return Err(Error::Invalid("host closing"));
        }
        Self::prune_closed_slots(&mut guard);
        if guard.slots.len() >= MAX_CAPTURE_SLOTS {
            return Err(Error::Invalid("browser capture slot limit reached"));
        }
        let slot = create();
        guard.slots.push(slot.clone());
        Ok(slot)
    }

    fn record_closed_slot(&self, slot: &Arc<BrowserCapture>, failure: Option<Error>) {
        if let CaptureOwner::Coordinator(pool) = &self.owner {
            let mut guard = pool.lock().expect("capture slot pool");
            guard.slots.retain(|entry| !Arc::ptr_eq(entry, slot));
            if let Some(error) = failure {
                guard.retained_failure.get_or_insert(error);
            }
        }
    }

    fn active_slot_count(&self) -> usize {
        match &self.owner {
            CaptureOwner::Coordinator(pool) => {
                let mut guard = pool.lock().expect("capture slot pool");
                Self::prune_closed_slots(&mut guard);
                guard.slots.len()
            }
            _ => usize::from(!self.snapshot().closed),
        }
    }

    fn prune_closed_slots(guard: &mut SlotPool) {
        let mut retained = guard.retained_failure.take();
        guard.slots.retain(|slot| {
            let snap = slot.snapshot();
            if snap.closed {
                if let Some(error) = snap.failure {
                    retained.get_or_insert(error);
                }
                false
            } else {
                true
            }
        });
        guard.retained_failure = retained;
    }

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
                Ok(plugins) => {
                    Worker {
                        config,
                        node: files.owner().identity().to_owned(),
                        plugins,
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
            CaptureOwner::Local(_) | CaptureOwner::Coordinator(_) => {
                Err(Error::Invalid("query requires a remote capture owner"))
            }
        }
    }

    /// Explicitly cancels the original command(s), independently of observation.
    pub async fn cancel(&self, capture_id: &str) -> Result<Job> {
        match &self.owner {
            CaptureOwner::Remote(control) => control.cancel(capture_id).await,
            CaptureOwner::Local(management) => {
                // Seal this capture against further queued child admission before cancelling.
                self.admission
                    .lock()
                    .expect("capture admission")
                    .cancelled_captures
                    .insert(capture_id.to_owned());
                let commands: Vec<String> = {
                    let snapshot = self.state.borrow();
                    let transfer = snapshot
                        .transfers
                        .iter()
                        .find(|transfer| transfer.receipt.capture_id == capture_id)
                        .ok_or(Error::Invalid(
                            "capture has no dispatched job in this window",
                        ))?;
                    let mut list: Vec<String> = transfer
                        .items
                        .iter()
                        .filter(|item| item.job.is_some())
                        .map(|item| item.command_id.clone())
                        .collect();
                    if list.is_empty() && transfer.job.is_some() {
                        list.push(transfer.command_id.clone());
                    }
                    list
                };
                if commands.is_empty() {
                    return Err(Error::Invalid(
                        "capture has no dispatched job in this window",
                    ));
                }
                let results =
                    futures::future::join_all(commands.iter().map(|cmd| management.cancel(cmd)))
                        .await;
                let mut first_job = None;
                let mut first_err = None;
                for result in results {
                    match result {
                        Ok(job) => {
                            if first_job.is_none() {
                                first_job = Some(job);
                            }
                        }
                        Err(error) => {
                            first_err.get_or_insert_with(|| Error::from(error));
                        }
                    }
                }
                if let Some(err) = first_err {
                    return Err(err);
                }
                first_job.ok_or(Error::Invalid(
                    "capture has no dispatched job in this window",
                ))
            }
            CaptureOwner::Coordinator(_) => Err(Error::Invalid(
                "cancel requires a specific capture slot owner",
            )),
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
        drop(admission);
        if let CaptureOwner::Coordinator(pool) = &self.owner {
            let slots = {
                let mut guard = pool.lock().expect("capture slot pool");
                guard.closing = true;
                guard.slots.clone()
            };
            for slot in slots {
                slot.begin_close();
            }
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
    plugins: HashMap<String, String>,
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
            plugins,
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
                            let command = uuid::Uuid::now_v7().to_string();
                            insert(&state, receipt, &command);
                            let dispatch = dispatch::Dispatch { management: &management, destination: &config.destination,
                                node: &node, plugins: &plugins, admission: &admission, stop: &stop, state: &state };
                            match dispatch.start(capture, &command).await {
                                Ok(Some(executions)) => {
                                    let watch_state = state.clone();
                                    let capture_id = id.clone();
                                    active.push(async move {
                                        let result = wait_executions(&watch_state, &capture_id, executions).await;
                                        (capture_id, result)
                                    }.boxed());
                                }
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
        let commands: Vec<_> = {
            let snapshot = state.borrow();
            let mut list = Vec::new();
            for transfer in &snapshot.transfers {
                if transfer.outcome.is_some() {
                    continue;
                }
                let mut added = false;
                for item in &transfer.items {
                    if item.outcome.is_none() && item.job.is_some() {
                        list.push(item.command_id.clone());
                        added = true;
                    }
                }
                if !added && transfer.job.is_some() {
                    list.push(transfer.command_id.clone());
                }
            }
            list
        };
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

async fn wait_executions(
    state: &watch::Sender<Snapshot>,
    capture_id: &str,
    executions: Vec<(String, trove_management::Execution)>,
) -> Result<Job> {
    let mut waiting = FuturesUnordered::new();
    for (command_id, execution) in executions {
        waiting.push(async move { (command_id, execution.wait().await.map_err(Error::from)) });
    }
    let mut jobs = Vec::new();
    let mut first_error = None;
    while let Some((command_id, result)) = waiting.next().await {
        state.send_modify(|snapshot| {
            if let Some(transfer) = snapshot
                .transfers
                .iter_mut()
                .find(|t| t.receipt.capture_id == capture_id)
                && let Some(item) = transfer
                    .items
                    .iter_mut()
                    .find(|i| i.command_id == command_id)
            {
                item.outcome = Some(match &result {
                    Ok(job) => {
                        item.job = Some(job.clone());
                        Outcome::Job(Box::new(job.clone()))
                    }
                    Err(error) => Outcome::Failed(error.clone()),
                });
            }
        });
        match result {
            Ok(job) => jobs.push(job),
            Err(error) => {
                first_error.get_or_insert(error);
            }
        }
    }
    if let Some(error) = first_error {
        return Err(error);
    }
    aggregate_jobs(jobs)
}

pub(super) fn aggregate_jobs(mut jobs: Vec<Job>) -> Result<Job> {
    if jobs.is_empty() {
        return Err(Error::Invalid("capture produced no job"));
    }
    if jobs.len() == 1 {
        return Ok(jobs.pop().expect("one job"));
    }
    let mut summary = jobs[0].clone();
    summary.targets = 0;
    summary.published_files = 0;
    summary.published_bytes = 0;
    let mut any_failed = false;
    let mut any_cancelled = false;
    let mut any_paused = false;
    for job in &jobs {
        summary.targets = summary.targets.saturating_add(job.targets);
        summary.published_files = summary.published_files.saturating_add(job.published_files);
        summary.published_bytes = summary.published_bytes.saturating_add(job.published_bytes);
        match job.state.as_str() {
            "failed" => any_failed = true,
            "cancelled" => any_cancelled = true,
            "paused" => any_paused = true,
            _ => {}
        }
    }
    summary.state = if any_failed {
        "failed".into()
    } else if any_cancelled {
        "cancelled".into()
    } else if any_paused {
        "paused".into()
    } else {
        "completed".into()
    };
    Ok(summary)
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
    let capture_token = trove_core::capability_token()?;
    let receiver = Receiver::new(trove_browser_helper::Config {
        capture_token: capture_token.clone(),
        consumer_token: trove_core::capability_token()?,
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
            items: Vec::new(),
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

fn helper(error: trove_browser_helper::Error) -> Error {
    Error::BrowserCapture(Arc::new(error))
}
fn contract(error: trove_browser_contract::Error) -> Error {
    helper(trove_browser_helper::Error::Capture(error))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::Path;

    fn host_config(root: &Path) -> crate::Config {
        crate::Config {
            files: weft_file_host::Config {
                data_root: root.to_path_buf(),
                log_filter: "warn".into(),
                ingest: weft_ingest::Config {
                    provider_capacity: Default::default(),
                    lease_ms: 3_000,
                    call_timeout: std::time::Duration::from_secs(30),
                    max_staging_bytes: 16 * 1024 * 1024,
                },
            },
            routes: None,
        }
    }

    fn local_capture_config(workspace_id: &str) -> Config {
        Config {
            destination: Destination {
                workspace_id: workspace_id.into(),
                parent_item_id: None,
                route: RouteChoice {
                    selection: Some(trove_management::api::route_choice::Selection::Direct(true)),
                    ..Default::default()
                },
                max_file_bytes: 1024 * 1024,
            },
            extension_origin: "chrome-extension://aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".into(),
            listen: "127.0.0.1:0".parse().unwrap(),
        }
    }

    fn test_slot(management: Arc<Management>, label: &str) -> Arc<BrowserCapture> {
        let admission = Arc::new(Mutex::new(Admission::default()));
        let stop = CancellationToken::new();
        let (state, _) = watch::channel(Snapshot {
            accepting: true,
            ..Default::default()
        });
        let (connected, connection) = oneshot::channel();
        let task_stop = stop.clone();
        let task_state = state.clone();
        let endpoint = format!("http://127.0.0.1:19281/{label}");
        let token = format!("tok-{label}");
        let task = tokio::spawn(async move {
            let _ = connected.send(Ok(Connection {
                endpoint,
                capture_token: token,
                expires_at_ms: unix_ms().unwrap_or(1) + 60_000,
            }));
            task_stop.cancelled().await;
            task_state.send_modify(|snapshot| {
                snapshot.accepting = false;
                snapshot.closed = true;
            });
            Ok(())
        });
        Arc::new(BrowserCapture {
            admission,
            stop,
            state,
            owner: CaptureOwner::Local(management),
            connection: weft_core::task::Owned::observe(
                async move {
                    connection
                        .await
                        .unwrap_or(Err(Error::Invalid("test capture slot stopped")))
                },
                Error::task_lost,
            ),
            done: weft_core::task::Owned::observe(async move { task.await? }, Error::task_lost),
        })
    }

    #[tokio::test]
    async fn multi_slot_coordinator_bounds_concurrency_isolates_close_and_drains_on_host_close() {
        let dir = tempfile::tempdir_in("/tmp").unwrap();
        let host = TroveHost::initialize(host_config(&dir.path().join("library")))
            .await
            .unwrap();
        let coordinator = {
            let mut admission = host.admission.lock().expect("Trove host admission");
            admission
                .capture
                .get_or_insert_with(BrowserCapture::coordinator)
                .clone()
        };

        let mut slots = Vec::new();
        for idx in 0..MAX_CAPTURE_SLOTS {
            let slot = coordinator
                .admit_slot(|| test_slot(host.management().clone(), &format!("ws-{idx}")))
                .unwrap();
            let slot = connected_capture(coordinator.clone(), slot).await.unwrap();
            assert!(slot.connection().await.is_ok());
            slots.push(slot);
        }
        assert_eq!(host.browser_capture_active_slots(), MAX_CAPTURE_SLOTS);

        // Slot MAX_CAPTURE_SLOTS + 1 hits bounded backpressure cleanly.
        assert!(
            coordinator
                .admit_slot(|| test_slot(host.management().clone(), "ws-overflow"))
                .is_err()
        );

        // Closing one slot frees capacity without closing sibling slots.
        slots.remove(0).close().await.unwrap();
        assert_eq!(host.browser_capture_active_slots(), MAX_CAPTURE_SLOTS - 1);
        assert!(slots[0].connection().await.is_ok());

        // Replacement slot is admitted cleanly.
        let replacement = coordinator
            .admit_slot(|| test_slot(host.management().clone(), "ws-replacement"))
            .unwrap();
        let replacement = connected_capture(coordinator.clone(), replacement)
            .await
            .unwrap();
        assert!(replacement.connection().await.is_ok());
        assert_eq!(host.browser_capture_active_slots(), MAX_CAPTURE_SLOTS);
        slots.push(replacement);

        // Host close drains every remaining active slot.
        host.close().await.unwrap();
        for slot in &slots {
            assert!(slot.snapshot().closed);
            assert!(slot.connection().await.is_err());
        }
    }

    #[tokio::test]
    async fn failed_slot_startup_drains_and_surfaces_failure_on_host_close() {
        let dir = tempfile::tempdir_in("/tmp").unwrap();
        let host = TroveHost::initialize(host_config(&dir.path().join("library")))
            .await
            .unwrap();
        // No trove.browser registered -> startup fails.
        assert!(
            host.enable_browser_capture(local_capture_config("ws-fail"))
                .await
                .is_err()
        );
        assert_eq!(host.browser_capture_active_slots(), 0);
        // Host close preserves the recorded slot admission failure.
        assert!(host.close().await.is_err());
    }
}
