//! Explicit remote MP4 stream-copy over the existing Owner, CAS and durable ingest.
//! The adapter borrows these resources and owns every accepted completion.
mod execution;
mod failure;
mod operation;
#[cfg(not(any(target_os = "ios", target_os = "tvos")))]
mod prepared;
mod rpc;
mod tools;
mod verify;
#[cfg(not(any(target_os = "ios", target_os = "tvos")))]
pub(crate) use tools::producer;

pub use failure::host_error;
pub use operation::RemoteRemuxRun;
pub use tools::TrustedVideoTools;

use failure::failure;
use operation::State;
use std::{
    path::PathBuf,
    sync::{Arc, Mutex, Weak},
};
use tokio_util::task::task_tracker::TaskTrackerToken;
use tools::CheckedTools;
use trove_core::library::remux::{
    PreviewFailure, PreviewFailureCode as Code, RemoteRemuxFinished, RemoteRemuxOperation,
    RemoteRemuxRequest, RemuxRequest, VideoSourceRequest,
};
use trove_management::Management;
use weft_core::{ConnectError, service::Owner};
use weft_ingest::IngestRuntime;

type Result<T> = std::result::Result<T, PreviewFailure>;
type Startup = weft_core::task::Owned<Result<CheckedTools>>;
type Close = weft_core::task::Owned<Result<()>>;

/// A single media worker with 32 waiting operations and the latest terminal receipt.
pub struct RemoteRemux {
    owner: Arc<Owner>,
    ingest: Arc<IngestRuntime>,
    lan_management: Option<Weak<Management>>,
    #[cfg(not(any(target_os = "ios", target_os = "tvos")))]
    cas_root: PathBuf,
    #[cfg(not(any(target_os = "ios", target_os = "tvos")))]
    scratch_root: PathBuf,
    startup: Startup,
    state: Arc<Mutex<State>>,
}

impl RemoteRemux {
    /// Start owned inspection of operator-supplied absolute executable paths.
    /// The host must retain this adapter and close it before closing ingest/CAS.
    pub fn start(
        owner: Arc<Owner>,
        ingest: Arc<IngestRuntime>,
        cas_root: PathBuf,
        scratch_root: PathBuf,
        tools: TrustedVideoTools,
    ) -> Result<Arc<Self>> {
        Self::start_with_admission(owner, ingest, cas_root, scratch_root, tools, None)
    }

    /// The NAS host supplies its existing drain gate for new LAN requests.
    #[cfg(not(any(target_os = "ios", target_os = "tvos")))]
    pub fn start_with_admission(
        owner: Arc<Owner>,
        ingest: Arc<IngestRuntime>,
        cas_root: PathBuf,
        scratch_root: PathBuf,
        tools: TrustedVideoTools,
        management: Option<&Arc<Management>>,
    ) -> Result<Arc<Self>> {
        tools.validate()?;
        if !cas_root.is_absolute() || !scratch_root.is_absolute() {
            return Err(failure(Code::InvalidInput));
        }
        let task = tokio::task::spawn_blocking(move || tools.inspect());
        Ok(Arc::new(Self {
            owner,
            ingest,
            lan_management: management.map(Arc::downgrade),
            cas_root,
            scratch_root,
            startup: weft_core::task::Owned::observe(
                async move { task.await.map_err(|_| failure(Code::Worker))? },
                || Err(failure(Code::Worker)),
            ),
            state: Arc::new(Mutex::new(State::default())),
        }))
    }

    #[cfg(any(target_os = "ios", target_os = "tvos"))]
    pub fn start_with_admission(
        _owner: Arc<Owner>,
        _ingest: Arc<IngestRuntime>,
        _cas_root: PathBuf,
        _scratch_root: PathBuf,
        _tools: TrustedVideoTools,
        _management: Option<&Arc<Management>>,
    ) -> Result<Arc<Self>> {
        Err(failure(Code::Unsupported))
    }

    pub async fn initialized(&self) -> Result<()> {
        self.startup.clone().await?;
        if self.state.lock().expect("remux admission").closing {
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

    /// Install behind the existing TLS/Bearer router or private local UDS.
    pub fn register(self: &Arc<Self>, router: connectrpc::Router) -> connectrpc::Router {
        rpc::register(self.clone(), router)
    }

    /// Placement can pin the configured producer before admission. The remux
    /// operation itself probes the exact source and validates every stream.
    pub(crate) async fn local_request(
        &self,
        source: VideoSourceRequest,
        streams: Vec<u32>,
    ) -> Result<RemuxRequest> {
        let request = RemuxRequest {
            source,
            expected_producer: self.startup.clone().await?.producer,
            streams,
        };
        request
            .validate()
            .map_err(|_| failure(Code::InvalidInput))?;
        Ok(request)
    }

    pub async fn probe(&self, request: VideoSourceRequest) -> Result<RemoteRemuxRun> {
        self.prepare_new(RemoteRemuxRequest::Probe(request)).await
    }

    pub async fn remux(&self, request: RemuxRequest) -> Result<RemoteRemuxRun> {
        // A running placement already owns Management admission for this continuation.
        self.prepare(RemoteRemuxRequest::Remux(request), None).await
    }

    async fn prepare_new(&self, request: RemoteRemuxRequest) -> Result<RemoteRemuxRun> {
        let work = crate::image_preview::admit_nas_work(self.lan_management.as_ref())?;
        self.prepare(request, work).await
    }

    async fn prepare(
        &self,
        request: RemoteRemuxRequest,
        work: Option<TaskTrackerToken>,
    ) -> Result<RemoteRemuxRun> {
        request
            .validate()
            .map_err(|_| failure(Code::InvalidInput))?;
        self.state
            .lock()
            .expect("remux admission")
            .check_available()?;
        let tools = self.startup.clone().await?;
        // Acquire before original operation admission, then move the guard into
        // its owned future through all prechecks, workers and postchecks.
        let file_use = verify::acquire_use(&self.owner).await?;
        let operation = RemoteRemuxOperation {
            producer_node_id: self.owner.identity().to_owned(),
            operation_id: uuid::Uuid::now_v7().to_string(),
            request,
        };
        let input = execution::Input {
            owner: self.owner.clone(),
            ingest: self.ingest.clone(),
            #[cfg(not(any(target_os = "ios", target_os = "tvos")))]
            config: weft_media_derive::WorkerConfig {
                cas_root: self.cas_root.clone(),
                scratch_root: self.scratch_root.clone(),
                tools: tools.paths.clone(),
            },
            tools,
            request: operation.request.clone(),
        };
        operation::admit(&self.state, operation, work, move |stop| async move {
            let _file_use = file_use;
            input.execute(stop).await
        })
    }

    /// Exact full identity only. An evicted terminal is NotFound, never an ACK.
    pub async fn cancel_and_wait(
        &self,
        operation: RemoteRemuxOperation,
    ) -> std::result::Result<RemoteRemuxFinished, ConnectError> {
        operation.validate()?;
        let run = operation::observe(&self.state, &operation)?;
        run.request_cancel();
        let finished = run.finished().await;
        failure::wire_bound(&finished)?;
        Ok(finished)
    }

    /// Signal only. close() is the actual startup/worker/weft-ingest completion barrier.
    pub fn begin_close(&self) {
        let mut state = self.state.lock().expect("remux admission");
        state.closing = true;
        for active in &state.active {
            active.stop.cancel();
        }
    }

    pub async fn close(&self) -> Result<()> {
        self.start_close().await
    }

    fn start_close(&self) -> Close {
        let mut state = self.state.lock().expect("remux admission");
        if let Some(done) = &state.close {
            return done.clone();
        }
        state.closing = true;
        let active = state.work_for_close();
        for active in &active {
            active.stop.cancel();
        }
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

impl Drop for RemoteRemux {
    fn drop(&mut self) {
        self.begin_close();
        if tokio::runtime::Handle::try_current().is_ok() {
            drop(self.start_close());
        }
    }
}
