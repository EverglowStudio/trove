//! Test-only delivery barrier around the actual authenticated MountService.
use super::Boundary;
use futures::FutureExt;
use std::sync::{
    Arc, OnceLock,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;
use weft_file_host::mount::MountHost;
use weft_mount_bridge::*;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Captured {
    pub(super) begin: BeginCallbackRequest,
    pub(super) delivery: CallbackDelivery,
}

pub(super) struct SqlGate {
    pub(super) begin: watch::Sender<Option<BeginCallbackRequest>>,
    pub(super) release: CancellationToken,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct CapturedComplete {
    pub(super) callback: Arc<Captured>,
    pub(super) request: CompleteCallbackRequest,
}

type CompleteWork = weft_core::task::Owned<Result<()>>;

pub(super) struct CompletionGate {
    pub(super) arrived: watch::Sender<Option<Arc<CapturedComplete>>>,
    pub(super) release: CancellationToken,
    pub(super) forwarded: AtomicUsize,
    pub(super) finished: watch::Sender<Option<Result<()>>>,
    work: OnceLock<(Arc<CapturedComplete>, CompleteWork)>,
}

impl CompletionGate {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            arrived: watch::channel(None).0,
            release: CancellationToken::new(),
            forwarded: AtomicUsize::new(0),
            finished: watch::channel(None).0,
            work: OnceLock::new(),
        })
    }

    async fn hold(
        self: &Arc<Self>,
        inner: Arc<MountHost>,
        value: Arc<CapturedComplete>,
        changed: &AtomicBool,
    ) -> Result<()> {
        let (saved, work) = self.work.get_or_init(|| {
            let gate = self.clone();
            let accepted = value.clone();
            // Own only this actually received request. A dead HTTP observer
            // cannot drop the hold, fabricate Complete or skip its drainage.
            let task = tokio::spawn(async move {
                gate.arrived.send_replace(Some(accepted.clone()));
                gate.release.cancelled().await;
                gate.forwarded.fetch_add(1, Ordering::SeqCst);
                let result = inner.complete_callback(accepted.request.clone()).await;
                gate.finished.send_replace(Some(result.clone()));
                result
            });
            let work = weft_core::task::Owned::observe(
                async move {
                    task.await.map_err(|_| {
                        MountError::new(FailureCode::Internal, "contract Complete worker failed")
                    })?
                },
                || {
                    Err(MountError::new(
                        FailureCode::Internal,
                        "contract worker ended",
                    ))
                },
            );
            (value.clone(), work)
        });
        if saved != &value {
            changed.store(true, Ordering::SeqCst);
            return Err(MountError::invalid("contract Complete payload changed"));
        }
        work.clone().await
    }

    pub(super) async fn drain(&self) -> Option<Result<()>> {
        match self.work.get() {
            Some((_, work)) => Some(work.clone().await),
            None => None,
        }
    }
}

// A separate window: B consumes the original Complete before this gate holds
// the service result. The RPC cannot pack its success response until we return.
pub(super) struct ResponseGate {
    pub(super) consumed: watch::Sender<Option<(Arc<CapturedComplete>, Result<()>)>>,
    pub(super) release: CancellationToken,
    pub(super) forwarded: AtomicUsize,
    pub(super) response_released: AtomicBool,
    work: OnceLock<(Arc<CapturedComplete>, CompleteWork)>,
}

impl ResponseGate {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            consumed: watch::channel(None).0,
            release: CancellationToken::new(),
            forwarded: AtomicUsize::new(0),
            response_released: AtomicBool::new(false),
            work: OnceLock::new(),
        })
    }

    async fn hold_response(
        self: &Arc<Self>,
        inner: Arc<MountHost>,
        value: Arc<CapturedComplete>,
        changed: &AtomicBool,
    ) -> Result<()> {
        let (saved, work) = self.work.get_or_init(|| {
            let gate = self.clone();
            let accepted = value.clone();
            let task = tokio::spawn(async move {
                gate.forwarded.fetch_add(1, Ordering::SeqCst);
                let result = inner.complete_callback(accepted.request.clone()).await;
                gate.consumed.send_replace(Some((accepted, result.clone())));
                if result.is_ok() {
                    // Hold the actual success result, never synthesize an ACK
                    // or invoke Complete again when the client process dies.
                    gate.release.cancelled().await;
                }
                gate.response_released.store(true, Ordering::SeqCst);
                result
            });
            let work = weft_core::task::Owned::observe(
                async move {
                    task.await.map_err(|_| {
                        MountError::new(FailureCode::Internal, "contract response worker failed")
                    })?
                },
                || {
                    Err(MountError::new(
                        FailureCode::Internal,
                        "contract worker ended",
                    ))
                },
            );
            (value.clone(), work)
        });
        if saved != &value {
            changed.store(true, Ordering::SeqCst);
            return Err(MountError::invalid("contract response payload changed"));
        }
        work.clone().await
    }

    pub(super) async fn drain(&self) -> Option<Result<()>> {
        match self.work.get() {
            Some((_, work)) => Some(work.clone().await),
            None => None,
        }
    }
}

// Opt-in observations for the Materialized obsolete contract only. Reuse the
// existing owned Complete hold after the real reverse native reply, before B
// consumes it, so the restored namespace can be checked before a successor.
pub(super) struct TerminalObservation {
    destination: String,
    pub(super) reverse: watch::Sender<Option<Arc<Captured>>>,
    pub(super) completion: Arc<CompletionGate>,
}

pub(super) struct Observed {
    pub(super) inner: Arc<MountHost>,
    pub(super) process: OnceLock<(ExtensionProcess, MountSession)>,
    pub(super) armed: AtomicBool,
    pub(super) captured: watch::Sender<Option<Arc<Captured>>>,
    pub(super) release: CancellationToken,
    pub(super) changed_payload: AtomicBool,
    pub(super) completions: AtomicUsize,
    pub(super) completed: watch::Sender<Option<(CompleteCallbackRequest, bool)>>,
    pub(super) sql_gate: Option<SqlGate>,
    pub(super) completion_gate: Option<Arc<CompletionGate>>,
    pub(super) response_gate: Option<Arc<ResponseGate>>,
    pub(super) terminal: Option<TerminalObservation>,
    boundary: Boundary,
}

impl Observed {
    pub(super) fn new(inner: Arc<MountHost>, boundary: Boundary) -> Arc<Self> {
        Self::with_gate(inner, boundary, None, None, None, None)
    }

    pub(super) fn complete_loss(inner: Arc<MountHost>) -> Arc<Self> {
        Self::with_gate(
            inner,
            Boundary::Applied,
            None,
            Some(CompletionGate::new()),
            None,
            None,
        )
    }

    pub(super) fn complete_ack_loss(inner: Arc<MountHost>) -> Arc<Self> {
        Self::with_gate(
            inner,
            Boundary::Applied,
            None,
            None,
            Some(ResponseGate::new()),
            None,
        )
    }

    pub(super) fn sql_failure(inner: Arc<MountHost>) -> Arc<Self> {
        Self::with_gate(
            inner,
            Boundary::Materialized,
            Some(SqlGate {
                begin: watch::channel(None).0,
                release: CancellationToken::new(),
            }),
            None,
            None,
            None,
        )
    }

    pub(super) fn obsolete(inner: Arc<MountHost>) -> Arc<Self> {
        // Select the first real Rename, but hold it before forwarding Begin.
        // The contract independently checks Reserved + ordinary Single File Put.
        Self::with_gate(
            inner,
            Boundary::Applied,
            Some(SqlGate {
                begin: watch::channel(None).0,
                release: CancellationToken::new(),
            }),
            None,
            None,
            None,
        )
    }

    pub(super) fn obsolete_terminal(inner: Arc<MountHost>, destination: &str) -> Arc<Self> {
        Self::with_gate(
            inner,
            Boundary::Applied,
            Some(SqlGate {
                begin: watch::channel(None).0,
                release: CancellationToken::new(),
            }),
            None,
            None,
            Some(TerminalObservation {
                destination: destination.into(),
                reverse: watch::channel(None).0,
                completion: CompletionGate::new(),
            }),
        )
    }

    fn with_gate(
        inner: Arc<MountHost>,
        boundary: Boundary,
        sql_gate: Option<SqlGate>,
        completion_gate: Option<Arc<CompletionGate>>,
        response_gate: Option<Arc<ResponseGate>>,
        terminal: Option<TerminalObservation>,
    ) -> Arc<Self> {
        let release = CancellationToken::new();
        if completion_gate.is_some() || response_gate.is_some() {
            // This window must deliver the original Begin to the real native
            // block. Only Complete consumption or its response is delayed.
            release.cancel();
        }
        Arc::new(Self {
            inner,
            process: OnceLock::new(),
            armed: AtomicBool::new(false),
            captured: watch::channel(None).0,
            release,
            changed_payload: AtomicBool::new(false),
            completions: AtomicUsize::new(0),
            completed: watch::channel(None).0,
            sql_gate,
            completion_gate,
            response_gate,
            terminal,
            boundary,
        })
    }
}

macro_rules! forward {
    ($($name:ident($request:ty) -> $response:ty;)*) => {$(
        fn $name(&self, value: $request) -> MountFuture<'_, $response> {
            MountService::$name(self.inner.as_ref(), value)
        }
    )*};
}

impl MountService for Observed {
    forward! {
        get_root(String) -> Snapshot;
        native_ready(MountSession) -> ();
        attach(AttachRequest) -> MountInfo;
        detach(MountSession) -> ();
        disconnect(MountSession) -> ();
        synchronize(MountSession) -> ();
        statistics(MountSession) -> VolumeStatistics;
        watch_live_directories(WatchLiveDirectoriesRequest) -> LiveDirectoryChanges;
        lookup(LookupRequest) -> Snapshot;
        get(ItemRequest) -> Snapshot;
        page(PageRequest) -> DirectoryPage;
        begin_directory(BeginDirectoryRequest) -> DirectoryLease;
        end_directory(EndDirectoryRequest) -> ();
        readlink(ItemRequest) -> String;
        set_attributes(SetAttributesRequest) -> Snapshot;
        get_xattr(XattrRequest) -> Vec<u8>;
        list_xattrs(ItemRequest) -> Vec<String>;
        set_xattr(SetXattrRequest) -> Snapshot;
        open(OpenRequest) -> OpenedHandle;
        read(ReadRequest) -> ReadResult;
        write(WriteRequest) -> WriteResult;
        truncate(TruncateRequest) -> Snapshot;
        flush(HandleRequest) -> Snapshot;
        close(HandleRequest) -> ();
        reclaim(ReclaimRequest) -> ();
        create(CreateRequest) -> MutationResult;
        rename(RenameRequest) -> MutationResult;
        remove(RemoveRequest) -> MutationResult;
        capture_callback(CaptureCallbackRequest) -> Option<CallbackTicket>;
        callback_ticket(CallbackTicketRequest) -> CallbackTicket;
    }

    fn bootstrap(&self, request: BootstrapRequest) -> MountFuture<'_, MountInfo> {
        async move {
            let identity = request.process.clone();
            let info = self.inner.bootstrap(request).await?;
            let value = (identity, info.session.clone());
            let saved = self.process.get_or_init(|| value.clone());
            if saved != &value {
                self.changed_payload.store(true, Ordering::SeqCst);
            }
            Ok(info)
        }
        .boxed()
    }

    fn begin_callback(&self, request: BeginCallbackRequest) -> MountFuture<'_, CallbackDelivery> {
        async move {
            let hold = self.armed.load(Ordering::SeqCst)
                && match self.boundary {
                    Boundary::Materialized => matches!(
                        request.actual,
                        ActualCallback::Create {
                            kind: EntryKind::Directory,
                            ..
                        }
                    ),
                    Boundary::Parked => matches!(
                        &request.actual,
                        ActualCallback::Rename { source_name, .. } if source_name == super::mixed::OLD_NAME
                    ),
                    Boundary::Installed => matches!(
                        &request.actual,
                        ActualCallback::Rename { destination_name, .. } if destination_name == super::mixed::NEW_NAME
                    ),
                    Boundary::Applied => matches!(request.actual, ActualCallback::Rename { .. }),
                }
                && self.terminal.as_ref().is_none_or(|terminal| {
                    request.ticket.direction == CallbackDirection::Forward
                        && matches!(
                            &request.actual,
                            ActualCallback::Rename { destination_name, .. }
                                if destination_name == &terminal.destination
                        )
                });
            if hold && let Some(gate) = &self.sql_gate {
                gate.begin.send_if_modified(|slot| match slot {
                    None => {
                        *slot = Some(request.clone());
                        true
                    }
                    Some(saved) => {
                        if saved != &request {
                            self.changed_payload.store(true, Ordering::SeqCst);
                        }
                        false
                    }
                });
                gate.release.cancelled().await;
            }
            // This is the original SQL callback, not a fabricated delivery.
            let delivery = self.inner.begin_callback(request.clone()).await?;
            if let Some(terminal) = &self.terminal
                && request.ticket.direction == CallbackDirection::Revert
                && self.sql_gate.as_ref().is_some_and(|gate| {
                    gate.begin.borrow().as_ref().is_some_and(|begin| {
                        begin.ticket.operation_id == request.ticket.operation_id
                    })
                })
            {
                let value = Arc::new(Captured {
                    begin: request.clone(),
                    delivery: delivery.clone(),
                });
                terminal.reverse.send_if_modified(|slot| match slot {
                    None => {
                        *slot = Some(value);
                        true
                    }
                    Some(saved) => {
                        if saved != &value {
                            self.changed_payload.store(true, Ordering::SeqCst);
                        }
                        false
                    }
                });
            }
            if hold {
                let value = Arc::new(Captured {
                    begin: request,
                    delivery: delivery.clone(),
                });
                self.captured.send_if_modified(|slot| match slot {
                    None => {
                        *slot = Some(value);
                        true
                    }
                    Some(saved) => {
                        if saved != &value {
                            self.changed_payload.store(true, Ordering::SeqCst);
                        }
                        false
                    }
                });
                // Retries of this immutable Begin are held too. The test always
                // releases this barrier before closing the listener, even on error.
                self.release.cancelled().await;
            }
            Ok(delivery)
        }
        .boxed()
    }

    fn complete_callback(&self, request: CompleteCallbackRequest) -> MountFuture<'_, ()> {
        async move {
            if let Some(terminal) = &self.terminal {
                let callback = terminal.reverse.borrow().clone();
                if let Some(callback) = callback
                    && callback.begin == request.begin
                {
                    return terminal
                        .completion
                        .hold(
                            self.inner.clone(),
                            Arc::new(CapturedComplete { callback, request }),
                            &self.changed_payload,
                        )
                        .await;
                }
            }
            let callback = self.captured.borrow().clone();
            let captured = callback
                .as_ref()
                .is_some_and(|value| value.begin == request.begin);
            if captured {
                self.completions.fetch_add(1, Ordering::SeqCst);
            }
            if captured
                && let (Some(gate), Some(callback)) = (&self.response_gate, callback.as_ref())
                && request.outcome == NativeReplyOutcome::Replied
                && matches!(
                    callback.delivery,
                    CallbackDelivery::Applied {
                        receipt: Some(_),
                        ..
                    }
                )
            {
                return gate
                    .hold_response(
                        self.inner.clone(),
                        Arc::new(CapturedComplete {
                            callback: callback.clone(),
                            request,
                        }),
                        &self.changed_payload,
                    )
                    .await;
            }
            if captured
                && let (Some(gate), Some(callback)) = (&self.completion_gate, callback)
                && request.outcome == NativeReplyOutcome::Replied
                && matches!(
                    callback.delivery,
                    CallbackDelivery::Applied {
                        receipt: Some(_),
                        ..
                    }
                )
            {
                return gate
                    .hold(
                        self.inner.clone(),
                        Arc::new(CapturedComplete { callback, request }),
                        &self.changed_payload,
                    )
                    .await;
            }
            let result = self.inner.complete_callback(request.clone()).await;
            if captured {
                let value = (request, result.is_ok());
                self.completed.send_if_modified(|slot| match slot {
                    None => {
                        *slot = Some(value);
                        true
                    }
                    Some(saved) => {
                        if saved != &value {
                            self.changed_payload.store(true, Ordering::SeqCst);
                        }
                        false
                    }
                });
            }
            result
        }
        .boxed()
    }
}
