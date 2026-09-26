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
    boundary: Boundary,
}

impl Observed {
    pub(super) fn new(inner: Arc<MountHost>, boundary: Boundary) -> Arc<Self> {
        Self::with_gate(inner, boundary, None)
    }

    pub(super) fn sql_failure(inner: Arc<MountHost>) -> Arc<Self> {
        Self::with_gate(
            inner,
            Boundary::Materialized,
            Some(SqlGate {
                begin: watch::channel(None).0,
                release: CancellationToken::new(),
            }),
        )
    }

    fn with_gate(
        inner: Arc<MountHost>,
        boundary: Boundary,
        sql_gate: Option<SqlGate>,
    ) -> Arc<Self> {
        Arc::new(Self {
            inner,
            process: OnceLock::new(),
            armed: AtomicBool::new(false),
            captured: watch::channel(None).0,
            release: CancellationToken::new(),
            changed_payload: AtomicBool::new(false),
            completions: AtomicUsize::new(0),
            completed: watch::channel(None).0,
            sql_gate,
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
        lookup(LookupRequest) -> Snapshot;
        get(ItemRequest) -> Snapshot;
        page(PageRequest) -> DirectoryPage;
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
                };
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
            let captured = self
                .captured
                .borrow()
                .as_ref()
                .is_some_and(|value| value.begin == request.begin);
            if captured {
                self.completions.fetch_add(1, Ordering::SeqCst);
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
