//! One admitted exact receipt and one replaceable in-memory terminal result.
//! The source writeback journal is the durable queue; this receiver owns no SQL tables.
use super::{
    Completion, OBSERVE, POLL, cancelled, completion,
    config::ReceiverConfig,
    integrity, mismatch, peer,
    types::{PeerInstance, Ready, Reply, Request, Stage, covers, version},
};
use crate::host_support::{Error, Result};
use std::sync::{Arc, Mutex};
use tokio::sync::mpsc;
use tokio_util::{sync::CancellationToken, task::task_tracker::TaskTrackerToken};
use trove_management::Management;
use weft_core::{
    ErrorCode,
    client::Client,
    files::{FileError, Manifest, fixed_file_remote},
    items::{GetItem, ItemFile, ItemVersion},
    managed_files::{ManagedFileError, ManagedFiles},
    peer::{PeerScope, PeerService},
    service::Owner,
};

struct Active {
    request: Request,
    stage: Stage,
}

#[derive(Default)]
struct State {
    closing: bool,
    active: Option<Active>,
    terminal: Option<(Request, Result<Ready>)>,
}

pub struct Receiver {
    identity: PeerService,
    management: Arc<Management>,
    config: ReceiverConfig,
    state: Arc<Mutex<State>>,
    tx: mpsc::Sender<(Request, TaskTrackerToken)>,
    stop: CancellationToken,
    done: Completion,
}

struct Worker {
    owner: Arc<Owner>,
    files: Arc<ManagedFiles>,
    config: ReceiverConfig,
    pairing_id: String,
    state: Arc<Mutex<State>>,
    stop: CancellationToken,
}

impl Receiver {
    pub fn start(
        owner: Arc<Owner>,
        management: Arc<Management>,
        config: ReceiverConfig,
        pairing_id: String,
    ) -> Result<Arc<Self>> {
        config.validate()?;
        if owner.identity() != config.expected_nas_node_id || !super::types::component(&pairing_id)
        {
            return Err(mismatch());
        }
        let identity = PeerService::new(
            owner.clone(),
            PeerScope {
                app_id: "trove".into(),
                workspace_id: config.workspace_id.clone(),
            },
        )
        .map_err(|_| mismatch())?;
        let files = owner.files()?;
        let state = Arc::new(Mutex::new(State::default()));
        let stop = CancellationToken::new();
        let (tx, rx) = mpsc::channel(1);
        let worker = Worker {
            owner,
            files,
            config: config.clone(),
            pairing_id,
            state: state.clone(),
            stop: stop.clone(),
        };
        let task = tokio::spawn(worker.run(rx));
        Ok(Arc::new(Self {
            identity,
            management,
            config,
            state,
            tx,
            stop,
            done: completion(task),
        }))
    }

    pub fn identity(&self) -> PeerInstance {
        let value = self.identity.identity();
        PeerInstance {
            node_id: value.node_id,
            service_generation: value.service_generation,
        }
    }

    pub fn register(self: &Arc<Self>, router: connectrpc::Router) -> connectrpc::Router {
        super::rpc::register(self.clone(), self.identity.register(router))
    }

    /// Admission is synchronous. No caller future owns a download or its join.
    pub fn receive(&self, request: Request) -> Result<Reply> {
        request.validate()?;
        if request.target != self.identity()
            || request.source.node_id != self.config.expected_mac_node_id
            || request.space.workspace_id != self.config.workspace_id
            || request.mount_id != self.config.mount_id
        {
            return Err(mismatch());
        }
        let mut state = self.state.lock().expect("receiver admission");
        if state.closing {
            return Err(weft_core::ConnectError::failed_precondition("receiver closed").into());
        }
        if let Some(active) = &state.active {
            return if active.request == request {
                Ok(Reply::Pending(active.stage))
            } else {
                Err(weft_core::ConnectError::resource_exhausted("receiver busy").into())
            };
        }
        if let Some((previous, result)) = &state.terminal
            && previous == &request
        {
            let result = result.clone();
            // A failed attempt is observable once, then eligible for a fresh attempt.
            // Ready is reusable only for the current exact request and incarnation.
            if result.is_err() {
                state.terminal = None;
            }
            return result.map(|ready| Reply::Ready(Box::new(ready)));
        }
        // Polling an existing receipt remains available throughout a drain.
        // Only a new transfer needs admission, before it can replace that receipt.
        let work = self
            .management
            .admit_work()
            .map_err(|_| weft_core::ConnectError::unavailable("writeback admission paused"))?;
        state.terminal = None;
        state.active = Some(Active {
            request: request.clone(),
            stage: Stage::WaitingMetadata,
        });
        if self.tx.try_send((request, work)).is_err() {
            state.active = None;
            return Err(weft_core::ConnectError::unavailable("receiver worker unavailable").into());
        }
        Ok(Reply::Pending(Stage::WaitingMetadata))
    }

    pub fn begin_close(&self) {
        self.state.lock().expect("receiver admission").closing = true;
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

impl Drop for Receiver {
    fn drop(&mut self) {
        self.begin_close();
    }
}

impl Worker {
    async fn run(self, mut rx: mpsc::Receiver<(Request, TaskTrackerToken)>) -> Result<()> {
        let lifetime = self.owner.lifetime();
        loop {
            // Hold admission through transfer join, client close and terminal publication.
            let (request, _work) = tokio::select! { biased;
                _ = self.stop.cancelled() => break,
                _ = lifetime.cancelled() => {
                    self.state.lock().expect("receiver owner closed").closing = true;
                    return Err(mismatch());
                },
                request = rx.recv() => match request { Some(value) => value, None => break },
            };
            let result = self.receive(&request).await;
            let fatal = result.as_ref().err().filter(|error| fatal(error)).cloned();
            {
                let mut state = self.state.lock().expect("receiver outcome");
                state.active = None;
                state.terminal = Some((request, result));
                if fatal.is_some() {
                    state.closing = true;
                }
            }
            if let Some(error) = fatal {
                return Err(error);
            }
            if self.stop.is_cancelled() {
                break;
            }
        }
        let mut state = self.state.lock().expect("receiver stopped");
        state.closing = true;
        state.active = None;
        Ok(())
    }

    fn check_open(&self) -> Result<()> {
        if self.stop.is_cancelled() {
            Err(cancelled())
        } else {
            Ok(())
        }
    }

    fn stage(&self, stage: Stage) {
        if let Some(active) = &mut self.state.lock().expect("receiver progress").active {
            active.stage = stage;
        }
    }

    async fn receive(&self, request: &Request) -> Result<Ready> {
        self.check_open()?;
        let client = Client::direct(self.owner.clone())
            .via_pair("trove", &self.config.workspace_id, &self.pairing_id)
            .await?;
        // The fixed pair client lives until all admitted CAS work is joined.
        let result = self.receive_from(request, &client).await;
        client.close().await;
        result
    }

    async fn receive_from(&self, request: &Request, client: &Client) -> Result<Ready> {
        peer::require(client, &request.space, &request.source).await?;
        let source = tokio::time::timeout(OBSERVE, client.item_state(request.space.clone()))
            .await
            .map_err(|_| weft_core::ConnectError::deadline_exceeded("source fence timed out"))??;
        version(&source.applied_version)?;
        if source.key != request.space
            || source.epoch != request.source_epoch
            || !covers(&source.applied_version, &request.required_applied)
        {
            return Err(mismatch());
        }
        let nas_applied = self.metadata(request).await?;
        self.check_open()?;
        self.stage(Stage::Receiving);
        let item = GetItem {
            space: request.space.clone(),
            item_id: request.receipt.canonical_item_id.clone(),
        };
        let expected = &request.receipt.file;
        let expected_manifest = Manifest {
            hash: expected.hash.clone(),
            size: expected.size,
        };
        // Do not persist SelectFile(true): its automatic worker can resume on
        // reopen before this role's expected-node/generation probe. Fixed CAS
        // receive uses the same ManagedFiles queue for current AND old versions.
        self.stage(Stage::Verifying);
        let local_verified = self.verify(expected).await?;
        // Never blindly trust a local shared-CAS hit from another workspace:
        // unless this exact destination workspace already holds a live authorized
        // Ready File Item for `expected.hash`, verify directly against the source
        // peer's `FileService::Manifest` before reusing local CAS OR downloading.
        let workspace_owns_ready = self
            .owner
            .item_has_ready_file_hash(request.space.clone(), expected.hash.clone())
            .await?;
        let remote = if !workspace_owns_ready || !local_verified {
            Some(fixed_file_remote(
                client.clone(),
                expected_manifest.clone(),
            )?)
        } else {
            None
        };
        if !workspace_owns_ready {
            if !local_verified {
                self.stage(Stage::Receiving);
            }
            let remote = remote.as_ref().expect("remote prepared for auth check");
            let auth = tokio::select! { biased;
                _ = self.stop.cancelled() => return Err(cancelled()),
                result = remote.manifest(&expected.hash) => result,
            };
            match auth {
                Ok(manifest) if manifest == expected_manifest => {}
                Ok(_) => return Err(integrity()),
                Err(FileError::Remote(err))
                    if matches!(
                        err.code,
                        ErrorCode::PermissionDenied | ErrorCode::Unauthenticated
                    ) =>
                {
                    return Err(weft_core::ConnectError::new(
                        err.code,
                        "writeback source file authorization denied",
                    )
                    .into());
                }
                Err(err) => return Err(err.into()),
            }
        }
        if !local_verified {
            self.stage(Stage::Receiving);
            let remote = remote.expect("remote prepared for download");
            let transfer = self.files.download(remote, &expected.hash).await?;
            let cancel = transfer.cancellation_token();
            let wait = transfer.wait();
            tokio::pin!(wait);
            tokio::select! { biased;
                _ = self.stop.cancelled() => {
                    cancel.cancel();
                    match wait.await {
                        Ok(_) | Err(ManagedFileError::File(FileError::Cancelled)) => return Err(cancelled()),
                        Err(error) => return Error::combine(Err(cancelled()), Err(error.into())),
                    }
                },
                result = &mut wait => { result?; },
            }
            self.stage(Stage::Verifying);
            if !self.verify(expected).await? {
                return Err(integrity());
            }
        }
        self.check_open()?;
        if self.current(&item, expected).await? {
            // This records a verified fact only, preserving the existing local
            // selection. A concurrent Item replacement cannot manufacture proof
            // for this receipt: the fixed CAS verification above is mandatory.
            self.owner
                .item_mark_local_ready(item.space, item.item_id)
                .await?;
        }
        // Identity is rechecked after I/O. A reconnect is not the old incarnation.
        peer::require(client, &request.space, &request.source).await?;
        self.check_open()?;
        let ready = Ready {
            request: request.clone(),
            nas_applied,
            verified_hash: expected.hash.clone(),
            verified_size: expected.size,
            verified_bytes: expected.size,
        };
        ready.verify(request)?;
        Ok(ready)
    }

    async fn metadata(&self, request: &Request) -> Result<ItemVersion> {
        self.stage(Stage::WaitingMetadata);
        tokio::time::timeout(OBSERVE, async {
            loop {
                self.check_open()?;
                let state = self.owner.item_state(request.space.clone()).await?;
                version(&state.applied_version)?;
                if state.key != request.space {
                    return Err(mismatch());
                }
                if covers(&state.applied_version, &request.required_applied) {
                    return Ok(state.applied_version);
                }
                tokio::select! { biased;
                    _ = self.stop.cancelled() => return Err(cancelled()),
                    _ = tokio::time::sleep(POLL) => {},
                }
            }
        })
        .await
        .map_err(|_| weft_core::ConnectError::deadline_exceeded("NAS metadata fence pending"))?
    }

    async fn current(&self, request: &GetItem, expected: &ItemFile) -> Result<bool> {
        match self.owner.item_get(request.clone()).await {
            Ok(item) => Ok(item.summary.file.as_ref() == Some(expected)),
            Err(error) if error.code == ErrorCode::NotFound => Ok(false),
            Err(error) => Err(error.into()),
        }
    }

    async fn verify(&self, expected: &ItemFile) -> Result<bool> {
        // Once admitted, scans are awaited even during shutdown. No detached I/O.
        match self.files.ready_path(&expected.hash).await {
            Ok(_) => {}
            Err(ManagedFileError::File(FileError::Io(error)))
                if error.kind() == std::io::ErrorKind::NotFound =>
            {
                return Ok(false);
            }
            Err(error) => return Err(error.into()),
        }
        let reader = self.files.open_reader(&expected.hash).await?;
        if reader.manifest().hash != expected.hash || reader.manifest().size != expected.size {
            return Err(integrity());
        }
        Ok(true)
    }
}

fn fatal(error: &Error) -> bool {
    match error {
        Error::Task(_) | Error::Store(_) | Error::Database(_) | Error::Cleanup { .. } => true,
        Error::ManagedFiles(error) => matches!(
            error.as_ref(),
            ManagedFileError::Worker(_) | ManagedFileError::Closed
        ),
        Error::Connect(error) => error.code == ErrorCode::Internal,
        _ => false,
    }
}
