//! Fixed Thumbnail and oriented Tile over the host's existing Owner, ingest and CAS.
//! This adapter borrows their lifetimes; it never opens or closes those resources.
mod execution;
mod failure;
mod operation;
mod rpc;
mod tools;
mod verify;

pub use execution::run_derivation;
pub use failure::host_error;
pub use operation::PreviewRun;
pub use tools::TrustedImageTools;

use failure::failure;
use operation::State;
use std::{path::PathBuf, sync::Arc, sync::Mutex};
use tools::CheckedTools;
use trove_core::library::preview::{
    PreviewFailure, PreviewFailureCode as Code, PreviewFinished, PreviewOperation, PreviewRequest,
    ThumbnailRequest, TileRequest,
};
use weft_core::{CancellationToken, ConnectError, service::Owner};
use weft_ingest::IngestRuntime;
use weft_media_derive::ReadyDerivation;

type Result<T> = std::result::Result<T, PreviewFailure>;
type Startup = weft_core::task::Owned<Result<CheckedTools>>;
type Close = weft_core::task::Owned<Result<()>>;

/// A single admitted preview, with owned startup and completion barriers.
pub struct ImagePreview {
    owner: Arc<Owner>,
    ingest: Arc<IngestRuntime>,
    cas_root: PathBuf,
    scratch_root: PathBuf,
    startup: Startup,
    state: Arc<Mutex<State>>,
}

impl ImagePreview {
    /// Borrow the existing host's resources and inspect trusted tools before any
    /// preview admission. Keep this adapter until close has joined its work.
    #[cfg(not(target_os = "ios"))]
    pub fn start(
        owner: Arc<Owner>,
        ingest: Arc<IngestRuntime>,
        cas_root: PathBuf,
        scratch_root: PathBuf,
        tools: TrustedImageTools,
    ) -> Result<Arc<Self>> {
        tools.validate()?;
        if !cas_root.is_absolute() || !scratch_root.is_absolute() {
            return Err(failure(Code::InvalidInput));
        }
        let task = tokio::task::spawn_blocking(move || tools.inspect());
        Ok(Arc::new(Self {
            owner,
            ingest,
            cas_root,
            scratch_root,
            startup: weft_core::task::Owned::observe(
                async move { task.await.map_err(|_| failure(Code::Worker))? },
                || Err(failure(Code::Worker)),
            ),
            state: Arc::new(Mutex::new(State::default())),
        }))
    }

    #[cfg(target_os = "ios")]
    pub fn start(
        _owner: Arc<Owner>,
        _ingest: Arc<IngestRuntime>,
        _cas_root: PathBuf,
        _scratch_root: PathBuf,
        _tools: TrustedImageTools,
    ) -> Result<Arc<Self>> {
        Err(failure(Code::Unsupported))
    }

    /// Actual inspection completion, including when its first observer vanished.
    pub async fn initialized(&self) -> Result<()> {
        self.startup.clone().await?;
        if self.state.lock().expect("preview admission").closing {
            return Err(failure(Code::Closed));
        }
        Ok(())
    }

    pub(crate) fn require_initialized(&self) -> Result<()> {
        match self.startup.completed() {
            Some(Ok(_)) => Ok(()),
            Some(Err(error)) => Err(error.clone()),
            None => Err(failure(Code::NotReady)),
        }
    }

    /// Install only behind the caller's existing authenticated LAN or private UDS.
    /// Forwarding headers are rejected without changing any other service's ACL.
    pub fn register(self: &Arc<Self>, router: connectrpc::Router) -> connectrpc::Router {
        rpc::register(self.clone(), router)
    }

    pub async fn thumbnail(&self, request: ThumbnailRequest) -> Result<PreviewRun> {
        self.prepare(PreviewRequest::Thumbnail(request)).await
    }

    pub async fn tile(&self, request: TileRequest) -> Result<PreviewRun> {
        self.prepare(PreviewRequest::Tile(request)).await
    }

    async fn prepare(&self, request: PreviewRequest) -> Result<PreviewRun> {
        request
            .validate()
            .map_err(|_| failure(Code::InvalidInput))?;
        {
            let state = self.state.lock().expect("preview admission");
            state.check_available()?;
        }
        let tools = self.startup.clone().await?;
        // Read metadata before admission, then deliver its business result through
        // the typed terminal. Accepted identifies the owned slot, not media derivation startup.
        // Failed preflight never starts a worker or submits a durable job.
        let preflight = verify::original(&self.owner, &request).await;
        let owner = self.owner.clone();
        let ingest = self.ingest.clone();
        let config = weft_media_derive::WorkerConfig {
            cas_root: self.cas_root.clone(),
            scratch_root: self.scratch_root.clone(),
            tools: tools.paths,
        };
        let operation = PreviewOperation {
            producer_node_id: owner.identity().to_owned(),
            operation_id: uuid::Uuid::new_v4().to_string(),
            request,
        };
        let execution = operation.clone();
        // Acquire from this Owner before the original synchronous slot admission.
        // The owned operation retains it through verification and terminal cleanup.
        let file_use = verify::acquire_use(&self.owner).await?;
        operation::admit(&self.state, operation, file_use, move |stop| async move {
            preflight?;
            verify::execute(
                owner,
                ingest,
                execution.request,
                tools.identity,
                config,
                tools.executable,
                stop,
            )
            .await
        })
    }

    /// Same-instance observer. Dropping it signals cancellation, while the slot
    /// continues to own the actual media derivation join independently of this call.
    pub async fn image_thumbnail(
        &self,
        request: ThumbnailRequest,
        cancel: CancellationToken,
    ) -> Result<ReadyDerivation> {
        self.wait_request(PreviewRequest::Thumbnail(request), cancel)
            .await
    }

    /// Tile shares the exact same slot and cancellation barrier as Thumbnail.
    pub async fn image_tile(
        &self,
        request: TileRequest,
        cancel: CancellationToken,
    ) -> Result<ReadyDerivation> {
        self.wait_request(PreviewRequest::Tile(request), cancel)
            .await
    }

    async fn wait_request(
        &self,
        request: PreviewRequest,
        cancel: CancellationToken,
    ) -> Result<ReadyDerivation> {
        if cancel.is_cancelled() {
            return Err(failure(Code::Cancelled));
        }
        let run = self.prepare(request).await?;
        tokio::select! { biased;
            _ = cancel.cancelled() => match run.cancel_and_wait().await {
                Ok(_) => Err(failure(Code::Cancelled)),
                Err(error) => Err(error),
            },
            result = run.wait() => result,
        }
    }

    /// Unknown/released identities cannot acknowledge remote drainage.
    pub async fn cancel_and_wait(
        &self,
        operation: PreviewOperation,
    ) -> std::result::Result<PreviewFinished, ConnectError> {
        operation.validate()?;
        let run = operation::observe(&self.state, &operation)?;
        run.request_cancel();
        Ok(run.finished().await)
    }

    /// Seal admission and signal only. Explicit close is the completion barrier.
    pub fn begin_close(&self) {
        let mut state = self.state.lock().expect("preview admission");
        state.closing = true;
        if let Some(active) = &state.active {
            active.work.stop.cancel();
        }
    }

    pub async fn close(&self) -> Result<()> {
        self.start_close().await
    }

    fn start_close(&self) -> Close {
        let mut state = self.state.lock().expect("preview admission");
        if let Some(done) = &state.close {
            return done.clone();
        }
        state.closing = true;
        let active = state.active.as_ref().map(|active| {
            active.work.stop.cancel();
            active.work.clone()
        });
        let startup = self.startup.clone();
        let shared = self.state.clone();
        let task = tokio::spawn(async move {
            let startup = startup.await.map(|_| ());
            let terminal = operation::finish_close(&shared, active).await;
            failure::combine(startup, terminal)
        });
        let done = weft_core::task::Owned::observe(
            async move { task.await.map_err(|_| failure(Code::Worker))? },
            || Err(failure(Code::Worker)),
        );
        state.close = Some(done.clone());
        done
    }
}

impl Drop for ImagePreview {
    fn drop(&mut self) {
        self.begin_close();
        if tokio::runtime::Handle::try_current().is_ok() {
            drop(self.start_close());
        }
    }
}

#[cfg(test)]
mod tests;
