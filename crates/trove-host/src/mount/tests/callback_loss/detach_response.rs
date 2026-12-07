//! Lose only the original authenticated Detach success response at its first
//! HTTP Body poll, after the real B close. C typed completion is not observed.
use super::*;
use futures::FutureExt;
use hyper::{
    body::{Body, Bytes, Frame, Incoming},
    service::{Service as HttpService, service_fn},
};
use hyper_util::{
    rt::{TokioExecutor, TokioIo},
    service::TowerToHyperService,
};
use std::{
    convert::Infallible,
    net::Ipv4Addr,
    os::unix::fs::MetadataExt,
    pin::Pin,
    sync::{
        OnceLock,
        atomic::{AtomicBool, AtomicUsize},
    },
    task::{Context, Poll},
};
use subtle::ConstantTimeEq;
use tokio::{sync::watch, task::JoinSet};
use weft_mount_bridge::{self as wire, MountService};

type DetachWork = weft_core::task::Owned<wire::Result<()>>;
type UnmountWork = weft_core::task::Owned<Result<()>>;

struct DetachGate {
    consumed: watch::Sender<Option<(wire::MountSession, wire::Result<()>)>>,
    release: CancellationToken,
    requests: AtomicUsize,
    request: OnceLock<Arc<RequestMark>>,
    forwarded: AtomicUsize,
    response_released: AtomicBool,
    changed_payload: AtomicBool,
    work: OnceLock<(wire::MountSession, DetachWork)>,
}

impl DetachGate {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            consumed: watch::channel(None).0,
            release: CancellationToken::new(),
            requests: AtomicUsize::new(0),
            request: OnceLock::new(),
            forwarded: AtomicUsize::new(0),
            response_released: AtomicBool::new(false),
            changed_payload: AtomicBool::new(false),
            work: OnceLock::new(),
        })
    }

    async fn hold(
        self: &Arc<Self>,
        inner: Arc<MountHost>,
        session: wire::MountSession,
        request: Option<Arc<RequestMark>>,
    ) -> wire::Result<()> {
        self.requests.fetch_add(1, Ordering::SeqCst);
        let (saved, work) = self.work.get_or_init(|| {
            let gate = self.clone();
            let accepted = session.clone();
            if let Some(request) = request {
                let _ = self.request.set(request);
            }
            // Only a real authenticated RPC reaches this method. Own that
            // request even if its HTTP observer disappears while held.
            let task = tokio::spawn(async move {
                gate.forwarded.fetch_add(1, Ordering::SeqCst);
                let result = inner.detach(accepted.clone()).await;
                gate.consumed.send_replace(Some((accepted, result.clone())));
                if result.is_ok() {
                    gate.release.cancelled().await;
                }
                gate.response_released.store(true, Ordering::SeqCst);
                result
            });
            let work = weft_core::task::Owned::observe(
                async move {
                    task.await.map_err(|_| {
                        wire::MountError::new(
                            wire::FailureCode::Internal,
                            "contract Detach response worker failed",
                        )
                    })?
                },
                || {
                    Err(wire::MountError::new(
                        wire::FailureCode::Internal,
                        "contract worker ended",
                    ))
                },
            );
            (session.clone(), work)
        });
        if saved != &session {
            self.changed_payload.store(true, Ordering::SeqCst);
            return Err(wire::MountError::invalid("contract Detach session changed"));
        }
        work.clone().await
    }

    async fn drain(&self) -> Option<wire::Result<()>> {
        match self.work.get() {
            Some((_, work)) => Some(work.clone().await),
            None => None,
        }
    }

    fn require_held(&self, observed: &Observed, session: &wire::MountSession) -> Result<()> {
        require(
            self.consumed
                .borrow()
                .as_ref()
                .is_some_and(|(actual, result)| actual == session && result.is_ok()),
            "original Detach was not consumed successfully",
        )?;
        require(
            self.requests.load(Ordering::SeqCst) == 1
                && self.forwarded.load(Ordering::SeqCst) == 1
                && !self.release.is_cancelled()
                && !self.response_released.load(Ordering::SeqCst)
                && !self.changed_payload.load(Ordering::SeqCst)
                && !observed.changed_payload.load(Ordering::SeqCst),
            "Detach response escaped its exact original session hold",
        )
    }
}

struct Service {
    observed: Arc<Observed>,
    gate: Arc<DetachGate>,
}

macro_rules! forward {
    ($($name:ident($request:ty) -> $response:ty;)*) => {$(
        fn $name(&self, value: $request) -> wire::MountFuture<'_, $response> {
            MountService::$name(self.observed.as_ref(), value)
        }
    )*};
}

impl MountService for Service {
    forward! {
        get_root(String) -> wire::Snapshot;
        bootstrap(wire::BootstrapRequest) -> wire::MountInfo;
        native_ready(wire::MountSession) -> ();
        attach(wire::AttachRequest) -> wire::MountInfo;
        disconnect(wire::MountSession) -> ();
        synchronize(wire::MountSession) -> ();
        statistics(wire::MountSession) -> wire::VolumeStatistics;
        watch_live_directories(wire::WatchLiveDirectoriesRequest) -> wire::LiveDirectoryChanges;
        lookup(wire::LookupRequest) -> wire::Snapshot;
        get(wire::ItemRequest) -> wire::Snapshot;
        page(wire::PageRequest) -> wire::DirectoryPage;
        begin_directory(wire::BeginDirectoryRequest) -> wire::DirectoryLease;
        end_directory(wire::EndDirectoryRequest) -> ();
        readlink(wire::ItemRequest) -> String;
        set_attributes(wire::SetAttributesRequest) -> wire::Snapshot;
        get_xattr(wire::XattrRequest) -> Vec<u8>;
        list_xattrs(wire::ItemRequest) -> Vec<String>;
        set_xattr(wire::SetXattrRequest) -> wire::Snapshot;
        open(wire::OpenRequest) -> wire::OpenedHandle;
        read(wire::ReadRequest) -> wire::ReadResult;
        write(wire::WriteRequest) -> wire::WriteResult;
        truncate(wire::TruncateRequest) -> wire::Snapshot;
        flush(wire::HandleRequest) -> wire::Snapshot;
        close(wire::HandleRequest) -> ();
        reclaim(wire::ReclaimRequest) -> ();
        create(wire::CreateRequest) -> wire::MutationResult;
        rename(wire::RenameRequest) -> wire::MutationResult;
        remove(wire::RemoveRequest) -> wire::MutationResult;
        capture_callback(wire::CaptureCallbackRequest) -> Option<wire::CallbackTicket>;
        callback_ticket(wire::CallbackTicketRequest) -> wire::CallbackTicket;
        begin_callback(wire::BeginCallbackRequest) -> wire::CallbackDelivery;
        complete_callback(wire::CompleteCallbackRequest) -> ();
    }

    fn detach(&self, session: wire::MountSession) -> wire::MountFuture<'_, ()> {
        async move {
            // Task-local state does not follow the spawned gate worker. Keep
            // the mark here, on the registered handler's original HTTP future.
            let request = REQUEST.try_with(Arc::clone).ok();
            if let Some(request) = &request {
                let _ = request.session.set(session.clone());
            }
            let result = self
                .gate
                .hold(self.observed.inner.clone(), session, request.clone())
                .await;
            if let Some(request) = request {
                // This is the real joined B result, before production RPC pack.
                // HTTP 2xx alone also covers typed business errors.
                let _ = request.result.set(result.clone());
            }
            result
        }
        .boxed()
    }
}

// The registered unary handler runs on this scoped HTTP future. The mark is
// unique per invocation, including two requests on the same owned connection.
tokio::task_local! {
    static REQUEST: Arc<RequestMark>;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct RequestId {
    connection: usize,
    invocation: usize,
}

struct RequestMark {
    id: RequestId,
    version: http::Version,
    detach: bool,
    session: OnceLock<wire::MountSession>,
    result: OnceLock<wire::Result<()>>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ConnectionEnd {
    Clean,
    SelectedBodyError,
    OtherError,
}

#[derive(Clone, Copy)]
struct ConnectionJoined {
    connection: usize,
    end: ConnectionEnd,
    graceful_shutdown: bool,
}

struct BodySent {
    request: RequestId,
    version: http::Version,
    status: http::StatusCode,
}

struct Fault {
    service: Arc<Service>,
    target: OnceLock<Arc<RequestMark>>,
    checked: watch::Sender<Option<Result<()>>>,
    sent: OnceLock<BodySent>,
    connection_joined: watch::Sender<Option<ConnectionJoined>>,
    next_request: AtomicUsize,
    http_detaches: AtomicUsize,
    body_polls: AtomicUsize,
    original_polls: AtomicUsize,
    forwarded_frames: AtomicUsize,
    forwarded_eos: AtomicBool,
    injected: AtomicUsize,
    injection_closed: AtomicBool,
    disabled: AtomicBool,
    stopping: AtomicBool,
    accepted_connections: AtomicUsize,
    joined_connections: AtomicUsize,
}

impl Fault {
    fn new(service: Arc<Service>) -> Arc<Self> {
        Arc::new(Self {
            service,
            target: OnceLock::new(),
            checked: watch::channel(None).0,
            sent: OnceLock::new(),
            connection_joined: watch::channel(None).0,
            next_request: AtomicUsize::new(0),
            http_detaches: AtomicUsize::new(0),
            body_polls: AtomicUsize::new(0),
            original_polls: AtomicUsize::new(0),
            forwarded_frames: AtomicUsize::new(0),
            forwarded_eos: AtomicBool::new(false),
            injected: AtomicUsize::new(0),
            injection_closed: AtomicBool::new(false),
            disabled: AtomicBool::new(false),
            stopping: AtomicBool::new(false),
            accepted_connections: AtomicUsize::new(0),
            joined_connections: AtomicUsize::new(0),
        })
    }

    fn disable(&self) {
        // Linearize cleanup against the Body's one-shot claim. A guard that
        // passed just before cleanup still cannot inject after disable wins.
        self.injection_closed.store(true, Ordering::SeqCst);
        self.disabled.store(true, Ordering::SeqCst);
    }

    fn arm(&self, session: &wire::MountSession) -> Result<()> {
        let gate = &self.service.gate;
        gate.require_held(&self.service.observed, session)?;
        let request = gate
            .request
            .get()
            .ok_or(Error::Invalid("original Detach HTTP scope absent"))?;
        require(
            request.detach
                && request.session.get() == Some(session)
                && request.result.get().is_none()
                && self.http_detaches.load(Ordering::SeqCst) == 1
                && self.body_polls.load(Ordering::SeqCst) == 0
                && self.injected.load(Ordering::SeqCst) == 0
                && !self.disabled.load(Ordering::SeqCst)
                && !self.stopping.load(Ordering::SeqCst),
            "fault is not bound to the sole held original Detach request",
        )?;
        self.target
            .set(request.clone())
            .map_err(|_| Error::Invalid("Detach response fault already armed"))
    }

    fn check_body(&self, request: &Arc<RequestMark>, status: http::StatusCode) -> Result<()> {
        let gate = &self.service.gate;
        require(
            self.target
                .get()
                .is_some_and(|target| Arc::ptr_eq(target, request))
                && gate
                    .request
                    .get()
                    .is_some_and(|original| Arc::ptr_eq(original, request)),
            "Body does not belong to the original armed HTTP invocation",
        )?;
        let session = request
            .session
            .get()
            .ok_or(Error::Invalid("Detach Body lost its typed session"))?;
        require(
            self.service
                .observed
                .process
                .get()
                .is_some_and(|(_, original)| original == session)
                && gate
                    .work
                    .get()
                    .is_some_and(|(original, _)| original == session)
                && gate
                    .consumed
                    .borrow()
                    .as_ref()
                    .is_some_and(|(original, result)| original == session && result.is_ok())
                && request.result.get() == Some(&Ok(())),
            "Body lacks the original authenticated typed Detach Ok",
        )?;
        require(
            request.detach
                && status.is_success()
                // HTTP/1.0 close-delimited empty bodies cannot distinguish an
                // early close from successful EOS. The real client uses 1.1/2.
                && matches!(
                    request.version,
                    http::Version::HTTP_11 | http::Version::HTTP_2
                )
                && self.http_detaches.load(Ordering::SeqCst) == 1
                && gate.requests.load(Ordering::SeqCst) == 1
                && gate.forwarded.load(Ordering::SeqCst) == 1
                && gate.release.is_cancelled()
                && gate.response_released.load(Ordering::SeqCst)
                && !gate.changed_payload.load(Ordering::SeqCst)
                && !self.service.observed.changed_payload.load(Ordering::SeqCst)
                && self.body_polls.load(Ordering::SeqCst) == 1
                && self.original_polls.load(Ordering::SeqCst) == 0
                && self.forwarded_frames.load(Ordering::SeqCst) == 0
                && !self.forwarded_eos.load(Ordering::SeqCst)
                && self.injected.load(Ordering::SeqCst) == 0
                && !self.disabled.load(Ordering::SeqCst)
                && !self.stopping.load(Ordering::SeqCst),
            "Detach Body escaped its single original response delivery boundary",
        )
    }

    fn require_body_loss(&self) -> Result<()> {
        let target = self
            .target
            .get()
            .ok_or(Error::Invalid("Detach response was never armed"))?;
        let sent = self.sent.get().ok_or(Error::Invalid(
            "Detach Body never returned its private error",
        ))?;
        let gate = &self.service.gate;
        require(
            sent.request == target.id
                && sent.version == target.version
                && sent.status.is_success()
                && target.result.get() == Some(&Ok(()))
                && self.checked.borrow().as_ref().is_some_and(Result::is_ok)
                && self.http_detaches.load(Ordering::SeqCst) == 1
                && gate.requests.load(Ordering::SeqCst) == 1
                && gate.forwarded.load(Ordering::SeqCst) == 1
                && gate.response_released.load(Ordering::SeqCst)
                && self.body_polls.load(Ordering::SeqCst) == 1
                && self.original_polls.load(Ordering::SeqCst) == 0
                && self.forwarded_frames.load(Ordering::SeqCst) == 0
                && !self.forwarded_eos.load(Ordering::SeqCst)
                && self.injected.load(Ordering::SeqCst) == 1,
            "original successful Detach Body/EOS was not lost exactly once",
        )
    }

    fn require_transport_loss(&self) -> Result<()> {
        self.require_body_loss()?;
        let sent = self
            .sent
            .get()
            .ok_or(Error::Invalid("Detach response send observation absent"))?;
        let joined = (*self.connection_joined.borrow()).ok_or(Error::Invalid(
            "original response connection has not been joined",
        ))?;
        require(
            joined.connection == sent.request.connection
                && if sent.version == http::Version::HTTP_2 {
                    // Body::poll_frame returned the private error to Hyper's
                    // PipeToSendStream::poll -> on_user_err send_reset path.
                    // A stream reset need not fail the HTTP/2 connection. No
                    // peer receipt or C typed return is inferred from this.
                    matches!(
                        joined.end,
                        ConnectionEnd::Clean | ConnectionEnd::SelectedBodyError
                    )
                } else {
                    joined.end == ConnectionEnd::SelectedBodyError && !joined.graceful_shutdown
                },
            "original response transport did not complete the selected Body-error path",
        )
    }

    fn record(&self) -> serde_json::Value {
        let joined = *self.connection_joined.borrow();
        serde_json::json!({
            "original_request": self.service.gate.request.get().map(|request| serde_json::json!({
                "connection": request.id.connection, "request": request.id.invocation,
            })),
            "consumed_detach_ok": self.service.gate.consumed.borrow().as_ref().is_some_and(|(_, result)| result.is_ok()),
            "typed_handler_ok": self.target.get().is_some_and(|request| request.result.get() == Some(&Ok(()))),
            "body_guard": self.checked.borrow().as_ref().map(result_record),
            "http_detach_requests": self.http_detaches.load(Ordering::SeqCst),
            "typed_detach_requests": self.service.gate.requests.load(Ordering::SeqCst),
            "forwarded": self.service.gate.forwarded.load(Ordering::SeqCst),
            "body_polls": self.body_polls.load(Ordering::SeqCst),
            "original_body_polls": self.original_polls.load(Ordering::SeqCst),
            "success_frames_forwarded": self.forwarded_frames.load(Ordering::SeqCst),
            "success_eos_forwarded": self.forwarded_eos.load(Ordering::SeqCst),
            "body_errors": self.injected.load(Ordering::SeqCst),
            "response_released_to_encoder": self.service.gate.response_released.load(Ordering::SeqCst),
            "send": self.sent.get().map(|sent| serde_json::json!({
                "connection": sent.request.connection, "request": sent.request.invocation,
                "http_version": format!("{:?}", sent.version), "status": sent.status.as_u16(),
                "path": if sent.version == http::Version::HTTP_2 {
                    "Body::poll_frame Err -> Hyper PipeToSendStream::on_user_err"
                } else {
                    "Body::poll_frame Err -> Hyper HTTP/1 new_user_body"
                },
            })),
            "connection_joined": joined.map(|joined| serde_json::json!({
                "connection": joined.connection, "end": format!("{:?}", joined.end),
                "graceful_shutdown": joined.graceful_shutdown,
            })),
            "accepted_connections": self.accepted_connections.load(Ordering::SeqCst),
            "joined_connections": self.joined_connections.load(Ordering::SeqCst),
            "c_typed_result_observed": false,
        })
    }
}

#[derive(Debug, thiserror::Error)]
#[error("mount lifecycle selected Detach response Body failure")]
struct ResponseLost {
    request: RequestId,
}

fn response_lost(mut error: &(dyn std::error::Error + 'static)) -> Option<RequestId> {
    loop {
        if let Some(error) = error.downcast_ref::<ResponseLost>() {
            return Some(error.request);
        }
        error = error.source()?;
    }
}

struct ResponseBody {
    original: Option<Pin<Box<connectrpc::ConnectRpcBody>>>,
    fault: Arc<Fault>,
    request: Arc<RequestMark>,
    status: http::StatusCode,
    selected: bool,
    decision: bool,
}

impl Body for ResponseBody {
    type Data = Bytes;
    type Error = ResponseLost;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<std::result::Result<Frame<Bytes>, ResponseLost>>> {
        let this = self.get_mut();
        if this.selected {
            this.fault.body_polls.fetch_add(1, Ordering::SeqCst);
        }
        if this.decision {
            this.decision = false;
            let result = this
                .fault
                .check_body(&this.request, this.status)
                .and_then(|()| {
                    this.fault
                        .injection_closed
                        .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
                        .map_err(|_| {
                            Error::Invalid("Detach Body fault disabled or already consumed")
                        })?;
                    this.fault.injected.fetch_add(1, Ordering::SeqCst);
                    this.fault
                        .sent
                        .set(BodySent {
                            request: this.request.id,
                            version: this.request.version,
                            status: this.status,
                        })
                        .map_err(|_| Error::Invalid("Detach Body send already recorded"))
                });
            let inject = result.is_ok();
            this.fault.checked.send_replace(Some(result));
            if inject {
                this.original = None;
                eprintln!(
                    "P18_DETACH_RESPONSE {}",
                    serde_json::json!({
                        "stage": "original_success_body_poll_error",
                        "transport": this.fault.record(),
                        "listener_stop_requested": this.fault.stopping.load(Ordering::SeqCst),
                    })
                );
                // No original data or EOS has been polled. Hyper consumes this
                // exact error: HTTP/1 closes the connection; HTTP/2 resets only
                // this stream via on_user_err. Success headers are not an ACK.
                return Poll::Ready(Some(Err(ResponseLost {
                    request: this.request.id,
                })));
            }
            // A missing scope, duplicate request or rejected guard fails the
            // contract; it never authorizes a fault on another response.
        }
        let Some(original) = &mut this.original else {
            return Poll::Ready(None);
        };
        if this.selected {
            this.fault.original_polls.fetch_add(1, Ordering::SeqCst);
        }
        match original.as_mut().poll_frame(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Some(Ok(frame))) => {
                if this.selected {
                    this.fault.forwarded_frames.fetch_add(1, Ordering::SeqCst);
                }
                Poll::Ready(Some(Ok(frame)))
            }
            Poll::Ready(Some(Err(never))) => match never {},
            Poll::Ready(None) => {
                this.original = None;
                if this.selected {
                    this.fault.forwarded_eos.store(true, Ordering::SeqCst);
                }
                Poll::Ready(None)
            }
        }
    }

    fn is_end_stream(&self) -> bool {
        !self.decision && self.original.is_none()
    }
    // The default unknown size hint, removed Content-Length and false initial
    // EOS force Hyper to poll even a zero-byte protobuf success UnitReply.
}

type JoinedHttp = std::result::Result<(ConnectionJoined, Result<()>), tokio::task::JoinError>;

fn joined_connection(fault: &Fault, joined: JoinedHttp) -> Result<()> {
    fault.joined_connections.fetch_add(1, Ordering::SeqCst);
    let (connection, result) = joined?;
    if fault
        .target
        .get()
        .is_some_and(|target| target.id.connection == connection.connection)
    {
        // Publish only after JoinSet actually joins the owned worker, not when
        // the worker merely observes the connection future's result.
        fault.connection_joined.send_replace(Some(connection));
        eprintln!(
            "P18_DETACH_RESPONSE {}",
            serde_json::json!({
                "stage": "original_response_connection_joined", "transport": fault.record(),
            })
        );
    }
    result
}

struct Listener {
    resource: Arc<transport::Resource>,
    fault: Arc<Fault>,
    stop: CancellationToken,
    done: crate::Completion,
}

impl Listener {
    async fn start(probe: Arc<Service>, mount_id: &str) -> Result<Self> {
        let listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
        let address = listener.local_addr()?;
        let token = trove_core::capability_token()?;
        let expected = format!("Bearer {token}");
        let authorize: wire::rpc::Authorizer = Arc::new(move |context| {
            let supplied = context
                .header("authorization")
                .map(|value| value.as_bytes())
                .unwrap_or_default();
            if bool::from(supplied.ct_eq(expected.as_bytes())) {
                Ok(())
            } else {
                Err(connectrpc::ConnectError::unauthenticated(
                    "mount credential required",
                ))
            }
        });
        let fault = Fault::new(probe.clone());
        let router = wire::rpc::register(probe, authorize, connectrpc::Router::new());
        let service = TowerToHyperService::new(weft_core::rpc::configured_service(router));
        let resource = Arc::new(transport::Resource {
            url: format!("weftfs://{address}/?mount={mount_id}&token={token}"),
            address,
            token,
        });
        let faults = fault.clone();
        let stop = CancellationToken::new();
        let stopped = stop.clone();
        let task = tokio::spawn(async move {
            let mut connections = JoinSet::new();
            let mut result = Ok(());
            loop {
                tokio::select! {
                    biased;
                    _ = stopped.cancelled() => break,
                    Some(joined) = connections.join_next() => {
                        result = Error::combine(result, joined_connection(&faults, joined));
                    },
                    accepted = listener.accept() => {
                        let (stream, _) = match accepted {
                            Ok(value) => value,
                            Err(error) => { result = Error::combine(result, Err(error.into())); break; }
                        };
                        let id = faults.accepted_connections.fetch_add(1, Ordering::SeqCst) + 1;
                        let service = service.clone();
                        let fault = faults.clone();
                        let cancelled = stopped.clone();
                        connections.spawn(async move {
                            let scoped_fault = fault.clone();
                            let service = service_fn(move |request: http::Request<Incoming>| {
                                let service = service.clone();
                                let fault = scoped_fault.clone();
                                async move {
                                    let detach = request.uri().path() == "/weft.mount.v1.MountService/Detach";
                                    if detach {
                                        fault.http_detaches.fetch_add(1, Ordering::SeqCst);
                                    }
                                    let mark = Arc::new(RequestMark {
                                        id: RequestId {
                                            connection: id,
                                            invocation: fault.next_request.fetch_add(1, Ordering::SeqCst) + 1,
                                        },
                                        version: request.version(),
                                        detach: detach && request.method() == http::Method::POST,
                                        session: OnceLock::new(),
                                        result: OnceLock::new(),
                                    });
                                    let response = REQUEST.scope(mark.clone(), service.call(request)).await;
                                    let mut response = match response { Ok(value) => value, Err(never) => match never {} };
                                    let selected = fault.service.gate.request.get().is_some_and(|original| Arc::ptr_eq(original, &mark));
                                    if selected {
                                        response.headers_mut().remove(http::header::CONTENT_LENGTH);
                                    }
                                    let status = response.status();
                                    Ok::<_, Infallible>(response.map(|body| ResponseBody {
                                        original: Some(Box::pin(body)), fault, request: mark, status,
                                        selected, decision: selected,
                                    }))
                                }
                            });
                            let builder = hyper_util::server::conn::auto::Builder::new(TokioExecutor::new());
                            let connection = builder.serve_connection(TokioIo::new(stream), service);
                            tokio::pin!(connection);
                            let (result, graceful_shutdown) = tokio::select! {
                                result = &mut connection => (result, false),
                                _ = cancelled.cancelled() => {
                                    connection.as_mut().graceful_shutdown();
                                    (connection.await, true)
                                },
                            };
                            let (end, result) = match result {
                                Ok(()) => (ConnectionEnd::Clean, Ok(())),
                                Err(error) if fault.sent.get().is_some_and(|sent| {
                                    sent.request.connection == id
                                        && response_lost(error.as_ref()) == Some(sent.request)
                                }) => (ConnectionEnd::SelectedBodyError, Ok(())),
                                Err(_) => (
                                    ConnectionEnd::OtherError,
                                    Err(Error::Invalid("unselected private HTTP connection failed")),
                                ),
                            };
                            (ConnectionJoined { connection: id, end, graceful_shutdown }, result)
                        });
                    },
                }
            }
            drop(listener);
            faults.stopping.store(true, Ordering::SeqCst);
            faults.disable();
            // Also release both owners if accept itself failed. Shutdown is
            // never the injection, and no accepted connection is aborted.
            faults.service.observed.release.cancel();
            faults.service.gate.release.cancel();
            stopped.cancel();
            while let Some(joined) = connections.join_next().await {
                result = Error::combine(result, joined_connection(&faults, joined));
            }
            Error::combine(
                result,
                require(
                    faults.accepted_connections.load(Ordering::SeqCst)
                        == faults.joined_connections.load(Ordering::SeqCst),
                    "private listener left an accepted connection unjoined",
                ),
            )
        });
        Ok(Self {
            resource,
            fault,
            stop,
            done: weft_core::task::Owned::observe(async move { task.await? }, Error::task_lost),
        })
    }

    async fn close(self) -> Result<()> {
        self.fault.disable();
        self.fault.stopping.store(true, Ordering::SeqCst);
        self.stop.cancel();
        self.done.await
    }
}

async fn received<T: Clone>(slot: &watch::Sender<Option<T>>, absent: &'static str) -> Result<T> {
    let mut receiver = slot.subscribe();
    tokio::time::timeout(WAIT, receiver.wait_for(Option::is_some))
        .await
        .map_err(|_| Error::Invalid(absent))?
        .map_err(|_| Error::Invalid("Detach response observer closed"))?
        .clone()
        .ok_or(Error::Invalid(absent))
}

struct Settled {
    captured: Arc<Captured>,
    stage: StagedPublication,
    cursor: CatalogCursor,
    process: ExtensionProcess,
}

async fn durable(host: &TroveHost, config: &Config, before: &Settled) -> Result<()> {
    let catalog = CatalogStore::new(&host.files().platform());
    require(
        catalog
            .staging(
                &config.mount_id,
                &before.stage.publication.intent.operation_id,
            )
            .await
            .map_err(weft_file_host::Error::from)?
            .as_ref()
            == Some(&before.stage),
        "Detach changed the original intent or full Applied receipt",
    )?;
    require(
        catalog
            .cursor(&config.mount_id)
            .await
            .map_err(weft_file_host::Error::from)?
            == before.cursor,
        "Detach changed the settled cursor",
    )?;
    let receipt = before
        .stage
        .publication
        .receipt
        .as_ref()
        .ok_or(Error::Invalid("settled Detach fixture has no receipt"))?;
    let entry = catalog
        .get(&config.mount_id, receipt.occurrence_id)
        .await
        .map_err(weft_file_host::Error::from)?;
    require(
        entry.file_id == receipt.file_id
            && entry.native_incarnation == receipt.native_incarnation
            && entry.canonical_item_id == before.stage.temporary.canonical_item_id
            && entry.parent == weft_mount_catalog::OccurrenceId::ROOT
            && entry.name == "callback-loss"
            && entry.present,
        "Detach changed the published directory identity",
    )?;
    require(
        catalog
            .pending(&config.mount_id, "", 1)
            .await
            .map_err(weft_file_host::Error::from)?
            .is_empty(),
        "Detach left pending publication work",
    )
}

async fn settle(host: &TroveHost, config: &Config, observed: &Observed) -> Result<Settled> {
    let mut captured = observed.captured.subscribe();
    let mut completed = observed.completed.subscribe();
    observed.armed.store(true, Ordering::SeqCst);
    apply_directory(host, config).await?;
    let captured = tokio::time::timeout(WAIT, captured.wait_for(Option::is_some))
        .await
        .map_err(|_| Error::Invalid("actual publication Begin did not arrive"))?
        .map_err(|_| Error::Invalid("publication observer closed"))?
        .clone()
        .ok_or(Error::Invalid("publication observation absent"))?;
    let files = host.files();
    let catalog = CatalogStore::new(&files.platform());
    let stage = catalog
        .staging(&config.mount_id, &captured.begin.ticket.operation_id)
        .await
        .map_err(weft_file_host::Error::from)?
        .ok_or(Error::Invalid("publication stage absent"))?;
    let wire::CallbackDelivery::Applied {
        entry: Some(entry),
        receipt: Some(wire),
        mutation,
    } = &captured.delivery
    else {
        return Err(Error::Invalid("publication lacks its real Applied DTO"));
    };
    let receipt = stage
        .publication
        .receipt
        .as_ref()
        .ok_or(Error::Invalid("publication receipt absent"))?;
    let wire::ActualCallback::Rename {
        file_id,
        native_incarnation,
        source_parent,
        source_name,
        destination_parent,
        destination_name,
        over_file_id,
        over_native_incarnation,
    } = &captured.begin.actual
    else {
        return Err(Error::Invalid(
            "publication is not the actual terminal Rename",
        ));
    };
    require(
        captured.begin.ticket.direction == wire::CallbackDirection::Forward
            && stage.phase == PublicationStagePhase::Applied
            && stage.publication.intent.operation_id == captured.begin.ticket.operation_id
            && stage.publication.intent.mount_id == config.mount_id
            && stage.publication.abandonment.is_none()
            && stage.publication.superseded.is_none()
            && stage.temporary.occurrence_id.0 == entry.entry.occurrence_id
            && stage.temporary.file_id.0 == *file_id
            && stage.temporary.native_incarnation == *native_incarnation
            && stage.temporary.parent.0 == *source_parent
            && stage.temporary.name == *source_name
            && *destination_parent == weft_mount_catalog::OccurrenceId::ROOT.0
            && destination_name == "callback-loss"
            && over_file_id.is_none()
            && over_native_incarnation.is_none()
            && receipt.operation_id == wire.operation_id
            && receipt.operation_id == captured.begin.ticket.operation_id
            && receipt.occurrence_id.0 == wire.occurrence_id
            && wire.occurrence_id == entry.entry.occurrence_id
            && receipt.file_id.0 == wire.file_id
            && wire.file_id == *file_id
            && wire.file_id == entry.entry.file_id
            && receipt.native_incarnation == *native_incarnation
            && receipt.native_incarnation == entry.native_incarnation
            && receipt.catalog_revision == wire.catalog_revision
            && mutation.item == **entry,
        "original Begin operands and full publication receipt differ",
    )?;
    observed.armed.store(false, Ordering::SeqCst);
    observed.release.cancel();
    let (complete, ok) = tokio::time::timeout(WAIT, completed.wait_for(Option::is_some))
        .await
        .map_err(|_| Error::Invalid("actual publication Complete did not arrive"))?
        .map_err(|_| Error::Invalid("Complete observer closed"))?
        .clone()
        .ok_or(Error::Invalid("Complete observation absent"))?;
    require(
        complete.begin == captured.begin
            && complete.outcome == wire::NativeReplyOutcome::Replied
            && ok,
        "publication did not receive its original Replied Complete Ok",
    )?;
    let (process, session) = observed
        .process
        .get()
        .ok_or(Error::Invalid("Bootstrap identity absent"))?;
    require(
        *session == captured.begin.session
            && session.mount_id == config.mount_id
            && !observed.changed_payload.load(Ordering::SeqCst),
        "publication changed its Bootstrap identity",
    )?;
    let state = files
        .platform()
        .item_state(&config.options().catalog.space)
        .await
        .map_err(weft_mount_catalog::CatalogError::from)
        .map_err(weft_file_host::Error::from)?;
    let target = CatalogCursor {
        epoch: state.epoch,
        through: state.change_head,
    };
    let cursor = tokio::time::timeout(WAIT, async {
        loop {
            let cursor = catalog
                .cursor(&config.mount_id)
                .await
                .map_err(weft_file_host::Error::from)?;
            if cursor == target {
                return Ok::<_, Error>(cursor);
            }
            tokio::select! {
                failure = files.wait_failure() => return Err(Error::from(failure)),
                _ = tokio::time::sleep(Duration::from_millis(10)) => {},
            }
        }
    })
    .await
    .map_err(|_| Error::Invalid("publication cursor did not settle before unmount"))??;
    require(
        cursor.epoch == stage.publication.intent.cursor.epoch
            && cursor.through >= stage.publication.intent.cursor.through,
        "settled cursor did not reach the original intent",
    )?;
    let inode = *file_id;
    let before = Settled {
        captured,
        stage,
        cursor,
        process: process.clone(),
    };
    durable(host, config, &before).await?;
    let path = config.path.clone();
    let temporary_name = before.stage.temporary.name.clone();
    // Complete all real namespace I/O before prepare/unmount starts. No path
    // probe runs while the Detach response or normal umount is pending.
    tokio::task::spawn_blocking(move || {
        let metadata = std::fs::symlink_metadata(path.join("callback-loss"))?;
        require(
            metadata.is_dir() && metadata.ino() == inode,
            "mounted directory identity differs",
        )?;
        let names = std::fs::read_dir(path)?
            .map(|row| row.map(|row| row.file_name()))
            .collect::<std::io::Result<Vec<_>>>()?;
        require(
            !names.iter().any(|name| name == temporary_name.as_str()),
            "publication temporary name survived",
        )
    })
    .await??;
    eprintln!(
        "P18_DETACH_RESPONSE {}",
        serde_json::json!({
            "stage": "publication_settled_before_unmount",
            "operation": before.stage.publication.intent.operation_id,
            "occurrence_id": before.stage.temporary.occurrence_id.0,
            "file_id": inode, "native_incarnation": before.stage.temporary.native_incarnation,
            "exact_begin_and_full_receipt": true, "actual_replied_complete_ok": true,
            "cursor_epoch": before.cursor.epoch, "cursor_through": before.cursor.through,
            "namespace_verified": true, "no_temporary": true, "pending_empty": true,
        })
    );
    Ok(before)
}

fn owned_unmount(path: PathBuf, resource: &transport::Resource) -> UnmountWork {
    // Resource intentionally has no production Clone/Debug API. Own this
    // private copy without logging its credential or borrowing the listener.
    let resource = transport::Resource {
        url: resource.url.clone(),
        address: resource.address,
        token: resource.token.clone(),
    };
    let task = tokio::spawn(async move { filesystem::unmount_owned(&path, &resource).await });
    weft_core::task::Owned::observe(async move { task.await? }, Error::task_lost)
}

// Keep typed results in the caller. This diagnostic preserves both Cleanup
// branches and actual command codes, never command output or guessed errno.
fn error_record(error: &Error) -> serde_json::Value {
    match error {
        Error::Cleanup { cause, cleanup } => serde_json::json!({
            "variant": "Cleanup", "cause": error_record(cause), "cleanup": error_record(cleanup),
        }),
        Error::MountCommand { operation, code } => serde_json::json!({
            "variant": "MountCommand", "operation": operation, "code": code,
        }),
        Error::Io(error) => serde_json::json!({
            "variant": "Io", "raw_os_error": error.raw_os_error(),
        }),
        Error::Worker(error) => serde_json::json!({
            "variant": "Worker", "cancelled": error.is_cancelled(), "panic": error.is_panic(),
        }),
        Error::Invalid(_) => serde_json::json!({"variant": "Invalid"}),
        Error::MountCancelled => serde_json::json!({"variant": "MountCancelled"}),
        Error::MountMetadataRoute(_) => serde_json::json!({"variant": "MountMetadataRoute"}),
        Error::SyncInit(_) => serde_json::json!({"variant": "SyncInit"}),
        Error::Files(_) => serde_json::json!({"variant": "Files"}),
        Error::Management(_) => serde_json::json!({"variant": "Management"}),
        Error::Automatic(_) => serde_json::json!({"variant": "Automatic"}),
        Error::BrowserCapture(_) => serde_json::json!({"variant": "BrowserCapture"}),
        Error::Execution(_) => serde_json::json!({"variant": "Execution"}),
        Error::Core(_) => serde_json::json!({"variant": "Core"}),
    }
}

// Fixed wire categories only; never format the error or its private message.
fn failure_code_record(code: &wire::FailureCode) -> &'static str {
    match code {
        wire::FailureCode::InvalidArgument => "InvalidArgument",
        wire::FailureCode::NotFound => "NotFound",
        wire::FailureCode::AlreadyExists => "AlreadyExists",
        wire::FailureCode::NotDirectory => "NotDirectory",
        wire::FailureCode::IsDirectory => "IsDirectory",
        wire::FailureCode::NotEmpty => "NotEmpty",
        wire::FailureCode::PermissionDenied => "PermissionDenied",
        wire::FailureCode::NoAttribute => "NoAttribute",
        wire::FailureCode::TooLarge => "TooLarge",
        wire::FailureCode::NoSpace => "NoSpace",
        wire::FailureCode::Capacity => "Capacity",
        wire::FailureCode::Conflict => "Conflict",
        wire::FailureCode::Stale => "Stale",
        wire::FailureCode::Closed => "Closed",
        wire::FailureCode::Unavailable => "Unavailable",
        wire::FailureCode::DeadlineExceeded => "DeadlineExceeded",
        wire::FailureCode::ReplyLost => "ReplyLost",
        wire::FailureCode::Io => "Io",
        wire::FailureCode::Internal => "Internal",
        wire::FailureCode::Unsupported => "Unsupported",
        wire::FailureCode::NameTooLong => "NameTooLong",
        wire::FailureCode::InvalidDirectoryCookie => "InvalidDirectoryCookie",
    }
}

fn result_record(result: &Result<()>) -> serde_json::Value {
    match result {
        Ok(()) => serde_json::json!({"ok": true}),
        Err(error) => serde_json::json!({"ok": false, "error": error_record(error)}),
    }
}

async fn inject(
    host: &TroveHost,
    mounted: &MountHost,
    config: &Config,
    service: &Service,
    listener: &Listener,
    before: &Settled,
) -> Result<()> {
    let gate = &service.gate;
    let observed = &service.observed;
    let (session, result) = received(
        &gate.consumed,
        "normal umount did not produce consumed Detach",
    )
    .await?;
    result.map_err(weft_file_host::Error::Native)?;
    require(
        session == before.captured.begin.session
            && observed.process.get() == Some(&(before.process.clone(), session.clone())),
        "Detach differs from original Bootstrap session",
    )?;
    gate.require_held(observed, &session)?;
    // Actual inner.detach Ok has already stopped and joined ProcessWatch.
    // These are real repeated B close calls while its success response is held.
    let first = mounted.close().await.map_err(Error::from);
    let second = mounted.close().await.map_err(Error::from);
    eprintln!(
        "P18_DETACH_RESPONSE {}",
        serde_json::json!({
            "stage": "detach_consumed_response_held", "actual_detach_ok": true,
            "exact_bootstrap_session": true,
            "original_request": gate.request.get().map(|request| serde_json::json!({
                "connection": request.id.connection, "request": request.id.invocation,
            })),
            "http_detach_requests": listener.fault.http_detaches.load(Ordering::SeqCst),
            "typed_detach_requests": gate.requests.load(Ordering::SeqCst),
            "forwarded": gate.forwarded.load(Ordering::SeqCst),
            "first_close": result_record(&first), "second_close": result_record(&second),
            "original_normal_umount_at_stage": "not_sampled",
            "c_typed_result_observed": false,
        })
    );
    Error::combine(first, second)?;
    gate.require_held(observed, &session)?;
    durable(host, config, before).await?;
    listener.fault.arm(&session)?;
    // This releases the real result to the RPC encoder, not a response to C.
    // Both the handler and this observer join the same original Detach worker.
    gate.release.cancel();
    gate.drain()
        .await
        .ok_or(Error::Invalid("original Detach work disappeared"))?
        .map_err(weft_file_host::Error::Native)?;
    received(
        &listener.fault.checked,
        "selected Detach Body was not polled",
    )
    .await??;
    listener.fault.require_body_loss()?;
    let sent = listener.fault.sent.get().ok_or(Error::Invalid(
        "original Detach Body error was not returned",
    ))?;
    if sent.version != http::Version::HTTP_2 {
        // HTTP/1's exact user-body error must finish this owned connection.
        // Waiting never cancels it; cleanup will still join every owner.
        received(
            &listener.fault.connection_joined,
            "selected HTTP/1 connection did not join after its Body error",
        )
        .await?;
        listener.fault.require_transport_loss()?;
    }
    durable(host, config, before).await
}

async fn mounted_contract(
    host: &TroveHost,
    config: &Config,
    evidence: &mut Option<Settled>,
) -> Result<()> {
    let directory =
        filesystem::Directory::prepare(config.path.clone(), host.files().root().into()).await?;
    let mounted = host.files().initialize_mount(config.options()).await?;
    let observed = Observed::new(mounted.clone(), Boundary::Applied);
    let gate = DetachGate::new();
    let service = Arc::new(Service {
        observed: observed.clone(),
        gate: gate.clone(),
    });
    let listener = match Listener::start(service.clone(), &config.mount_id).await {
        Ok(listener) => listener,
        Err(error) => {
            observed.release.cancel();
            gate.release.cancel();
            let closed = mounted.close().await.map_err(Error::from);
            let repeated = mounted.close().await.map_err(Error::from);
            return Error::combine(Error::combine(Err(error), closed), repeated);
        }
    };
    let fault = listener.fault.clone();
    let mut unmount = None;
    let scenario = async {
        directory.recheck().await?;
        filesystem::require_unmounted(&config.path).await?;
        filesystem::mount(&config.path, &listener.resource, CancellationToken::new()).await?;
        filesystem::require_owned(&config.path, &listener.resource).await?;
        mounted.attach_mounted(config.path.clone()).await?;
        let before = evidence.insert(settle(host, config, &observed).await?);
        exclusive_mount(Some((&config.path, &listener.resource))).await?;
        mounted.prepare_unmount().await?;
        durable(host, config, before).await?;
        unmount = Some(owned_unmount(config.path.clone(), &listener.resource));
        inject(host, &mounted, config, &service, &listener, before).await
    }
    .await;
    // Every scenario failure releases both private barriers. If the normal
    // umount is already accepted, join that owner; never replace or force it.
    fault.disable();
    observed.release.cancel();
    gate.release.cancel();
    let first_drain = gate.drain().await;
    let prepared = mounted.prepare_unmount().await.map_err(Error::from);
    let prepared_again = mounted.prepare_unmount().await.map_err(Error::from);
    let unmount = unmount.unwrap_or_else(|| owned_unmount(config.path.clone(), &listener.resource));
    let unmounted = unmount.await;
    let closed = mounted.close().await.map_err(Error::from);
    let repeated = mounted.close().await.map_err(Error::from);
    let listener_closed = listener.close().await;
    // Detach may first arrive during cleanup after a setup/observation error.
    // The listener is now joined; no subsequently accepted gate can escape.
    let detached = gate.drain().await;
    let gate_state = require(
        (first_drain.is_none() || first_drain == detached)
            && gate.consumed.borrow().as_ref().map(|(_, result)| result) == detached.as_ref()
            && !gate.changed_payload.load(Ordering::SeqCst)
            && !observed.changed_payload.load(Ordering::SeqCst)
            && (detached.is_none()
                || (gate.requests.load(Ordering::SeqCst) == 1
                    && gate.forwarded.load(Ordering::SeqCst) == 1
                    && gate.response_released.load(Ordering::SeqCst))),
        "owned Detach payload/result changed across joins",
    );
    let transport_loss = fault.require_transport_loss();
    let stable = match evidence.as_ref() {
        Some(before) => durable(host, config, before).await,
        None => Ok(()),
    };
    eprintln!(
        "P18_DETACH_RESPONSE {}",
        serde_json::json!({
            "stage": "mount_owners_joined", "scenario": result_record(&scenario),
            "original_normal_umount": result_record(&unmounted), "detach_received": detached.is_some(),
            "detach": detached.as_ref().map(|result| match result {
                Ok(()) => serde_json::json!({"ok": true}),
                Err(wire::MountError::Failure { code, .. }) => serde_json::json!({
                    "ok": false, "code": failure_code_record(code),
                }),
            }),
            "prepared": result_record(&prepared), "prepared_again": result_record(&prepared_again),
            "mount_close": result_record(&closed), "mount_repeated_close": result_record(&repeated),
            "listener_close": result_record(&listener_closed),
            "response_transport_loss": result_record(&transport_loss),
            "transport": fault.record(),
            "c_typed_result_observed": false,
        })
    );
    // Preserve the original typed umount result, including both branches of
    // its command/table Cleanup. B close Ok cannot turn that error into Ok.
    let result = [
        prepared,
        prepared_again,
        unmounted,
        closed,
        repeated,
        listener_closed,
        gate_state,
        transport_loss,
        stable,
    ]
    .into_iter()
    .fold(scenario, Error::combine);
    match detached {
        Some(detached) => Error::combine(
            result,
            detached
                .map_err(weft_file_host::Error::Native)
                .map_err(Error::from),
        ),
        None => result,
    }
}

// Keep setup fallible too, so a root mutation failure still reaches Host close.
// The existing shared config helper unwraps that operation before returning.
async fn fixture_config(host: &TroveHost, path: PathBuf) -> Result<Config> {
    use weft_storage::items::{ItemContentKind, ItemMutation, ItemSpaceKey};
    let space = ItemSpaceKey {
        app_id: "trove".into(),
        workspace_id: "mount-contract".into(),
    };
    let root = host
        .files()
        .platform()
        .item_mutate(
            &space,
            &uuid::Uuid::now_v7().to_string(),
            None,
            &[ItemMutation::Create {
                temp_id: "root".into(),
                kind: ItemContentKind::Metadata,
                types: vec![weft_core::items::DIRECTORY_TYPE.into()],
                title: "Root".into(),
                properties: Default::default(),
                file: None,
            }],
        )
        .await
        .map_err(weft_mount_catalog::CatalogError::from)
        .map_err(weft_file_host::Error::from)?;
    let root_item_id = root
        .created_items
        .get("root")
        .cloned()
        .ok_or(Error::Invalid("fixture root mutation returned no identity"))?;
    Ok(Config {
        workspace_id: space.workspace_id,
        root_item_id,
        mount_id: uuid::Uuid::now_v7().to_string(),
        path,
        volume_name: "Trove contract".into(),
        uid: nix::unistd::geteuid().as_raw(),
        gid: nix::unistd::getegid().as_raw(),
        max_realized_entries: 10_000,
        cache: CacheLimits::default(),
        writeback: WritebackLimits {
            max_dirty_bytes: 32 * 1024 * 1024,
            max_sessions: 128,
            max_operations_per_session: 1024,
        },
        remote: None,
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "central queue only: signed enabled FSKit, sole exact volume, original Detach success Body loss"]
async fn consumed_detach_response_transport_loss_preserves_close_and_umount_result() -> Result<()> {
    require(
        std::env::var("TROVE_P18_DETACH_RESPONSE_TRANSPORT_CONTRACT").as_deref() == Ok("1"),
        "explicit Detach response fault contract authorization required",
    )?;
    exclusive_mount(None).await?;
    let temporary = tempfile::tempdir()?;
    let base = std::fs::canonicalize(temporary.path())?;
    let root = base.join("library");
    let path = base.join("mounted");
    std::fs::create_dir(&path)?;
    let host = TroveHost::initialize(library(&root)).await?;
    let config = fixture_config(&host, path.clone()).await;
    let mut evidence = None;
    let scenario = match &config {
        Ok(config) => mounted_contract(&host, config, &mut evidence).await,
        Err(error) => Err(error.clone()),
    };
    let closed = host.close().await;
    let repeated = host.close().await;
    let gone = filesystem::require_unmounted(&path).await;
    let strict = match TroveHost::open(library(&root)).await {
        Ok(reopened) => {
            let state = match (&config, &evidence) {
                (Ok(config), Some(before)) => durable(&reopened, config, before).await,
                _ => Ok(()),
            };
            let close = reopened.close().await;
            let repeated = reopened.close().await;
            Error::combine(Error::combine(state, close), repeated)
        }
        Err(error) => Err(error),
    };
    eprintln!(
        "P18_DETACH_RESPONSE {}",
        serde_json::json!({
            "stage": "library_owners_joined", "scenario": result_record(&scenario),
            "host_close": result_record(&closed), "host_repeated_close": result_record(&repeated),
            "mount_absent": result_record(&gone), "strict_reopen_and_double_close": result_record(&strict),
        })
    );
    let result = [closed, repeated, gone, strict]
        .into_iter()
        .fold(scenario, Error::combine);
    if result.is_err() {
        // In particular, never traverse/remove an incompletely unmounted test
        // directory. Retain failed evidence without forced cleanup or retry.
        let _retained = temporary.keep();
        eprintln!(
            "P18_DETACH_RESPONSE {}",
            serde_json::json!({"stage": "failure_root_retained", "retained": true})
        );
    }
    result
}
