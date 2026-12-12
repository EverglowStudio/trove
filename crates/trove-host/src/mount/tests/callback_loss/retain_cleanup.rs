//! A real terminal Rename's consumed Reclaim loses only its HTTP response.
//! Reclaim arrival does not locate the foreign reply's return: drainers are shared.
use super::*;
use futures::FutureExt;
use std::sync::{OnceLock, atomic::AtomicUsize};
use tokio::sync::watch;
use weft_mount_bridge as wire;

#[path = "retain_cleanup_http.rs"]
mod http_fault;

#[derive(Clone, Debug, PartialEq, Eq)]
struct Consumed<T> {
    request: T,
    result: wire::Result<()>,
    connection: Option<usize>,
}

struct Probe {
    observed: Arc<Observed>,
    target: OnceLock<wire::ReclaimRequest>,
    reclaims: AtomicUsize,
    reclaim: watch::Sender<Option<Consumed<wire::ReclaimRequest>>>,
    completes: AtomicUsize,
    complete: watch::Sender<Option<Consumed<wire::CompleteCallbackRequest>>>,
    detaches: AtomicUsize,
    detach: watch::Sender<Option<Consumed<wire::MountSession>>>,
}

impl Probe {
    fn new(mounted: Arc<MountHost>) -> Arc<Self> {
        Arc::new(Self {
            observed: Observed::new(mounted, Boundary::Applied),
            target: OnceLock::new(),
            reclaims: AtomicUsize::new(0),
            reclaim: watch::channel(None).0,
            completes: AtomicUsize::new(0),
            complete: watch::channel(None).0,
            detaches: AtomicUsize::new(0),
            detach: watch::channel(None).0,
        })
    }
}

macro_rules! forward {
    ($($name:ident($request:ty) -> $response:ty;)*) => {$(
        fn $name(&self, value: $request) -> wire::MountFuture<'_, $response> {
            wire::MountService::$name(self.observed.as_ref(), value)
        }
    )*};
}

impl wire::MountService for Probe {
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
        create(wire::CreateRequest) -> wire::MutationResult;
        rename(wire::RenameRequest) -> wire::MutationResult;
        remove(wire::RemoveRequest) -> wire::MutationResult;
        capture_callback(wire::CaptureCallbackRequest) -> Option<wire::CallbackTicket>;
        callback_ticket(wire::CallbackTicketRequest) -> wire::CallbackTicket;
        begin_callback(wire::BeginCallbackRequest) -> wire::CallbackDelivery;
    }

    fn reclaim(&self, request: wire::ReclaimRequest) -> wire::MountFuture<'_, ()> {
        async move {
            let selected = self.target.get() == Some(&request);
            let ordinal = selected.then(|| self.reclaims.fetch_add(1, Ordering::SeqCst));
            // Always consume the original request at the real B. Even a failed
            // test predicate must not manufacture a MountService business error.
            let result = self.observed.inner.reclaim(request.clone()).await;
            if selected {
                if ordinal == Some(0) && result.is_ok() {
                    // Scoped to this actual HTTP invocation, not a global flag
                    // which could select another concurrently returning Reclaim.
                    http_fault::select_reclaim_response();
                }
                save(
                    &self.reclaim,
                    Consumed {
                        request,
                        result: result.clone(),
                        connection: http_fault::connection(),
                    },
                    &self.observed,
                );
            }
            result
        }
        .boxed()
    }

    fn complete_callback(
        &self,
        request: wire::CompleteCallbackRequest,
    ) -> wire::MountFuture<'_, ()> {
        async move {
            let selected = self
                .observed
                .captured
                .borrow()
                .as_ref()
                .is_some_and(|value| value.begin == request.begin);
            if selected {
                self.completes.fetch_add(1, Ordering::SeqCst);
            }
            let result = self.observed.complete_callback(request.clone()).await;
            if selected {
                save(
                    &self.complete,
                    Consumed {
                        request,
                        result: result.clone(),
                        connection: http_fault::connection(),
                    },
                    &self.observed,
                );
            }
            result
        }
        .boxed()
    }

    fn detach(&self, request: wire::MountSession) -> wire::MountFuture<'_, ()> {
        async move {
            self.detaches.fetch_add(1, Ordering::SeqCst);
            let result = self.observed.detach(request.clone()).await;
            save(
                &self.detach,
                Consumed {
                    request,
                    result: result.clone(),
                    connection: http_fault::connection(),
                },
                &self.observed,
            );
            result
        }
        .boxed()
    }
}

fn save<T: PartialEq>(slot: &watch::Sender<Option<T>>, value: T, observed: &Observed) {
    slot.send_if_modified(|slot| match slot {
        None => {
            *slot = Some(value);
            true
        }
        Some(saved) => {
            if saved != &value {
                observed.changed_payload.store(true, Ordering::SeqCst);
            }
            false
        }
    });
}

async fn received<T: Clone>(slot: &watch::Sender<Option<T>>, absent: &'static str) -> Result<T> {
    let mut receiver = slot.subscribe();
    let value = tokio::time::timeout(WAIT, receiver.wait_for(Option::is_some))
        .await
        .map_err(|_| Error::Invalid(absent))?
        .map_err(|_| Error::Invalid("retain contract observer closed"))?
        .clone();
    value.ok_or(Error::Invalid(absent))
}

struct FaultGuard {
    probe: Arc<Probe>,
    captured: Arc<Captured>,
    process: ExtensionProcess,
    path: PathBuf,
    resource: Arc<transport::Resource>,
}

impl FaultGuard {
    async fn check(&self) -> Result<()> {
        // This query runs inside the selected response Body immediately before
        // its error, after B consumed Ok. An earlier mount snapshot is no permit.
        exclusive_mount(Some((&self.path, &self.resource))).await?;
        require(
            extension_process_identity(self.process.pid, self.process.launch_nonce.clone())?
                == self.process,
            "retain response fault lost the original PID/start identity",
        )?;
        let probe = &self.probe;
        let target = probe
            .target
            .get()
            .ok_or(Error::Invalid("retain target absent"))?;
        require(
            probe.observed.process.get()
                == Some(&(self.process.clone(), self.captured.begin.session.clone()))
                && target.target.session == self.captured.begin.session
                && probe.observed.captured.borrow().as_ref() == Some(&self.captured)
                && probe.reclaim.borrow().as_ref().is_some_and(|value| {
                    value.request == *target && value.result.is_ok() && value.connection.is_some()
                })
                && probe.reclaims.load(Ordering::SeqCst) == 1
                && probe.completes.load(Ordering::SeqCst) == 0
                && probe.observed.completions.load(Ordering::SeqCst) == 0
                && probe.detaches.load(Ordering::SeqCst) == 0
                && !probe.observed.changed_payload.load(Ordering::SeqCst),
            "retain response fault lost its exact consumed request or original session",
        )
    }
}

struct Evidence {
    captured: Arc<Captured>,
    stage: StagedPublication,
    cursor: CatalogCursor,
    process: ExtensionProcess,
    complete: Consumed<wire::CompleteCallbackRequest>,
    native_error: wire::MountError,
    failure: weft_file_host::Error,
}

fn exact_reclaim(captured: &Captured, stage: &StagedPublication) -> Result<wire::ReclaimRequest> {
    let wire::CallbackDelivery::Applied {
        entry: Some(entry),
        receipt: Some(receipt),
        mutation,
    } = &captured.delivery
    else {
        return Err(Error::Invalid(
            "retain cleanup requires the original Applied DTO",
        ));
    };
    let sql = stage
        .publication
        .receipt
        .as_ref()
        .ok_or(Error::Invalid("retain cleanup lacks its full SQL receipt"))?;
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
            "retain cleanup requires the actual terminal Rename",
        ));
    };
    require(
        captured.begin.ticket.direction == wire::CallbackDirection::Forward
            && stage.phase == PublicationStagePhase::Applied
            && stage.publication.intent.operation_id == captured.begin.ticket.operation_id
            && stage.publication.intent.mount_id == captured.begin.session.mount_id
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
            && receipt.operation_id == sql.operation_id
            && receipt.operation_id == captured.begin.ticket.operation_id
            && receipt.occurrence_id == sql.occurrence_id.0
            && receipt.occurrence_id == entry.entry.occurrence_id
            && receipt.file_id == sql.file_id.0
            && receipt.file_id == entry.entry.file_id
            && receipt.file_id == *file_id
            && receipt.catalog_revision == sql.catalog_revision
            && entry.native_incarnation == sql.native_incarnation
            && sql.native_incarnation == *native_incarnation
            && mutation.item == **entry,
        "terminal Rename, immutable Begin, mutation and full receipt differ",
    )?;
    Ok(wire::ReclaimRequest {
        target: wire::ItemRequest {
            session: captured.begin.session.clone(),
            item: wire::ItemIdentity {
                occurrence_id: mutation.item.entry.occurrence_id,
                file_id: mutation.item.entry.file_id,
            },
            native_incarnation: mutation.item.native_incarnation,
        },
        retain_id: mutation
            .item
            .retain_id
            .clone()
            .ok_or(Error::Invalid("real terminal mutation has no retain token"))?,
    })
}

async fn inject(
    host: &TroveHost,
    mounted: &MountHost,
    probe: &Arc<Probe>,
    config: &Config,
    listener: &http_fault::Listener,
) -> Result<Evidence> {
    probe.observed.armed.store(true, Ordering::SeqCst);
    apply_directory(host, config).await?;
    let captured = received(&probe.observed.captured, "terminal Begin did not arrive").await?;
    let catalog = CatalogStore::new(&host.files().platform());
    let stage = catalog
        .staging(&config.mount_id, &captured.begin.ticket.operation_id)
        .await
        .map_err(weft_file_host::Error::from)?
        .ok_or(Error::Invalid("terminal Begin lost its Applied stage"))?;
    let cursor = catalog
        .cursor(&config.mount_id)
        .await
        .map_err(weft_file_host::Error::from)?;
    let target = exact_reclaim(&captured, &stage)?;
    let (process, session) = probe
        .observed
        .process
        .get()
        .ok_or(Error::Invalid("terminal Rename has no Bootstrap identity"))?;
    require(
        session == &captured.begin.session
            && session.mount_id == config.mount_id
            && cursor.epoch == stage.publication.intent.cursor.epoch
            && cursor.through < stage.publication.intent.cursor.through,
        "terminal Begin session or held cursor differs",
    )?;
    probe
        .target
        .set(target.clone())
        .map_err(|_| Error::Invalid("retain target already set"))?;
    listener
        .fault
        .guard
        .set(FaultGuard {
            probe: probe.clone(),
            captured: captured.clone(),
            process: process.clone(),
            path: config.path.clone(),
            resource: listener.resource.clone(),
        })
        .map_err(|_| Error::Invalid("retain fault guard already set"))?;
    probe.observed.release.cancel();
    let consumed = received(&probe.reclaim, "exact real Reclaim did not arrive").await?;
    require(
        consumed.request == target && consumed.result.is_ok(),
        "B did not consume the original retain successfully",
    )?;
    // A rejected fresh guard forwards the original successful response. It is
    // a failing candidate, never authorization to fail a different connection.
    received(
        &listener.fault.checked,
        "selected response Body was not polled",
    )
    .await??;
    require(
        listener.fault.injected.load(Ordering::SeqCst) == 1,
        "selected response did not yield its Body error",
    )?;
    let complete = received(
        &probe.complete,
        "living C did not send the original Failed Complete",
    )
    .await?;
    let wire::NativeReplyOutcome::Failed {
        error: native_error,
    } = &complete.request.outcome
    else {
        return Err(Error::Invalid(
            "original callback did not report actual cleanup failure",
        ));
    };
    let wire::MountError::Failure { code, message, .. } = native_error;
    require(
        complete.request.begin == captured.begin
            && *code == wire::FailureCode::Unavailable
            && message.starts_with("Connect mount request failed (")
            && message.ends_with(')')
            && complete.connection.is_some()
            && matches!(
                complete.result,
                Err(wire::MountError::Failure {
                    code: wire::FailureCode::ReplyLost,
                    ..
                })
            )
            && probe.reclaims.load(Ordering::SeqCst) == 1
            && probe.completes.load(Ordering::SeqCst) == 1
            && probe.detaches.load(Ordering::SeqCst) == 0
            && !probe.observed.changed_payload.load(Ordering::SeqCst),
        "real Failed Complete, transport code or B completion result differs",
    )?;
    // No process death or synthetic Complete can satisfy these observations.
    require(
        extension_process_identity(process.pid, process.launch_nonce.clone())? == *process,
        "C did not survive the Reclaim response failure and Complete",
    )?;
    let failure = tokio::time::timeout(WAIT, mounted.wait_failure())
        .await
        .map_err(|_| Error::Invalid("Failed Complete did not retain an owned failure"))?;
    require(
        allowed_failure(&failure, native_error),
        "unexpected typed first failure",
    )?;
    require(
        catalog
            .staging(&config.mount_id, &captured.begin.ticket.operation_id)
            .await
            .map_err(weft_file_host::Error::from)?
            .as_ref()
            == Some(&stage)
            && catalog
                .cursor(&config.mount_id)
                .await
                .map_err(weft_file_host::Error::from)?
                == cursor,
        "retain failure changed the original intent, full receipt or observed cursor",
    )?;
    eprintln!(
        "P18_RETAIN_CLEANUP {}",
        serde_json::json!({
            "stage": "consumed_reclaim_body_error_and_actual_failed_complete",
            "reclaim_ok": true, "body_errors": 1, "exact_original_begin": true,
            "c_alive_after_complete": true, "native_code": format!("{code:?}"),
            "complete_result": format!("{:?}", complete.result), "first": format!("{failure:?}"),
            "cursor_before": cursor.through, "cursor_after": cursor.through,
            "native_reply_return_observed": false, "drainer_origin_observed": false,
        })
    );
    Ok(Evidence {
        captured,
        stage,
        cursor,
        process: process.clone(),
        native_error: native_error.clone(),
        complete,
        failure,
    })
}

// signal(Failed) wakes the publisher before fail(Native) stores its cause.
// Preserve whichever real typed cause wins; do not assume cross-task ordering.
fn allowed_failure(error: &weft_file_host::Error, native: &wire::MountError) -> bool {
    match error {
        weft_file_host::Error::Native(value) => value == native,
        weft_file_host::Error::Publisher(value) => reply_lost_primary(value),
        weft_file_host::Error::Cleanup { cause, cleanup } => {
            allowed_failure(cause, native) && allowed_failure(cleanup, native)
        }
        _ => false,
    }
}

fn reply_lost_primary(error: &weft_mount_publisher::Error) -> bool {
    match error {
        weft_mount_publisher::Error::ReplyLost => true,
        // The actual syscall may also fail after C reports cleanup failure.
        // Keep its typed cleanup branch; the primary must still be ReplyLost.
        weft_mount_publisher::Error::Cleanup { cause, .. } => reply_lost_primary(cause),
        _ => false,
    }
}

fn same_failure(a: &weft_file_host::Error, b: &weft_file_host::Error) -> bool {
    use weft_file_host::Error as E;
    match (a, b) {
        (E::Native(a), E::Native(b)) => a == b,
        (
            E::Publisher(weft_mount_publisher::Error::ReplyLost),
            E::Publisher(weft_mount_publisher::Error::ReplyLost),
        ) => true,
        (
            E::Publisher(weft_mount_publisher::Error::Cleanup {
                cause: a,
                cleanup: b,
            }),
            E::Publisher(weft_mount_publisher::Error::Cleanup {
                cause: c,
                cleanup: d,
            }),
        ) => Arc::ptr_eq(a, c) && Arc::ptr_eq(b, d),
        (
            E::Cleanup {
                cause: a,
                cleanup: b,
            },
            E::Cleanup {
                cause: c,
                cleanup: d,
            },
        ) => Arc::ptr_eq(a, c) && Arc::ptr_eq(b, d),
        _ => false,
    }
}

fn first_retained(first: &weft_file_host::Error, closed: &weft_file_host::Error) -> bool {
    same_failure(first, closed)
        || matches!(closed, weft_file_host::Error::Cleanup { cause, .. } if first_retained(first, cause))
}

fn owner_retains(first: &weft_file_host::Error, closed: &Error) -> bool {
    match closed {
        Error::Files(error) => first_retained(first, error),
        Error::Cleanup { cause, .. } => owner_retains(first, cause),
        _ => false,
    }
}

fn same_owner_failure(a: &Error, b: &Error) -> bool {
    match (a, b) {
        (Error::Files(a), Error::Files(b)) => same_failure(a, b),
        (
            Error::Cleanup {
                cause: a,
                cleanup: b,
            },
            Error::Cleanup {
                cause: c,
                cleanup: d,
            },
        ) => Arc::ptr_eq(a, c) && Arc::ptr_eq(b, d),
        _ => false,
    }
}

fn projected_detach(first: &weft_file_host::Error, detached: &wire::MountError) -> bool {
    match first {
        weft_file_host::Error::Native(error) => error == detached,
        weft_file_host::Error::Publisher(error) if reply_lost_primary(error) => matches!(
            detached,
            wire::MountError::Failure { code: wire::FailureCode::ReplyLost, message, .. }
                if message == "mount operation failed"
        ),
        weft_file_host::Error::Cleanup { cause, .. } => projected_detach(cause, detached),
        _ => false,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "central queue only: signed enabled FSKit, sole exact volume, one real Reclaim response Body failure"]
async fn consumed_terminal_reclaim_transport_failure_keeps_c_alive_for_failed_complete() {
    assert_eq!(
        std::env::var("TROVE_P18_RETAIN_CLEANUP_CONTRACT").as_deref(),
        Ok("1")
    );
    exclusive_mount(None).await.unwrap();
    let temporary = tempfile::tempdir().unwrap();
    let base = std::fs::canonicalize(temporary.path()).unwrap();
    let root = base.join("library");
    let path = base.join("mounted");
    std::fs::create_dir(&path).unwrap();
    let host = TroveHost::initialize(library(&root)).await.unwrap();
    let config = config(&host, path.clone()).await;
    let directory = filesystem::Directory::prepare(path.clone(), host.files().root().into())
        .await
        .unwrap();
    let mounted = host
        .files()
        .initialize_mount(config.options())
        .await
        .unwrap();
    let probe = Probe::new(mounted.clone());
    let listener = http_fault::Listener::start(probe.clone(), &config.mount_id)
        .await
        .unwrap();
    let resource = listener.resource.clone();
    let fault = listener.fault.clone();
    let result = async {
        directory.recheck().await?;
        filesystem::require_unmounted(&path).await?;
        filesystem::mount(&path, &resource, CancellationToken::new()).await?;
        filesystem::require_owned(&path, &resource).await?;
        mounted.attach_mounted(path.clone()).await?;
        inject(&host, &mounted, &probe, &config, &listener).await
    }
    .await;
    probe.observed.release.cancel();
    // Disarm only for ordinary cleanup after an observation/setup failure.
    // No timeout, listener shutdown or test-generated Complete discharges C.
    fault.disabled.store(true, Ordering::SeqCst);
    let prepared = mounted.prepare_unmount().await;
    let unmounted = filesystem::unmount_owned(&path, &resource).await;
    let closed = mounted.close().await;
    let repeated = mounted.close().await;
    let listener_closed = listener.close().await;
    let host_closed = host.close().await;
    let host_repeated = host.close().await;
    let gone = filesystem::require_unmounted(&path).await;
    let reopened = TroveHost::open(library(&root)).await;
    let durable = if let Ok(reopened) = &reopened {
        let catalog = CatalogStore::new(&reopened.files().platform());
        let state = if let Ok(evidence) = &result {
            Some((
                catalog
                    .staging(
                        &config.mount_id,
                        &evidence.captured.begin.ticket.operation_id,
                    )
                    .await,
                catalog.cursor(&config.mount_id).await,
            ))
        } else {
            None
        };
        let close = reopened.close().await;
        let repeated = reopened.close().await;
        Some((state, close, repeated))
    } else {
        None
    };
    eprintln!(
        "P18_RETAIN_CLEANUP {}",
        serde_json::json!({
            "stage": "owned_drained_before_assertions", "observation_ok": result.is_ok(),
            "prepare": format!("{prepared:?}"), "close": format!("{closed:?}"),
            "repeat_close": format!("{repeated:?}"), "host_close": format!("{host_closed:?}"),
            "host_repeat_close": format!("{host_repeated:?}"),
            "ordinary_umount_ok": unmounted.is_ok(), "listener_join_ok": listener_closed.is_ok(),
            "mount_absent": gone.is_ok(), "detach_count": probe.detaches.load(Ordering::SeqCst),
            "body_errors": fault.injected.load(Ordering::SeqCst),
            "guard": format!("{:?}", *fault.checked.borrow()),
            "detach_result": probe.detach.borrow().as_ref().map(|value| format!("{:?}", value.result)),
        })
    );
    // All accepted owners and strict-reopen owners have been joined above.
    let evidence = result.unwrap();
    let prepared_error = prepared.as_ref().expect_err("publisher cleanup must fail");
    assert!(
        matches!(prepared_error, weft_file_host::Error::Publisher(error) if reply_lost_primary(error)),
        "{prepared:?}"
    );
    for value in [&closed, &repeated] {
        assert!(
            value.as_ref().is_err_and(
                |error| matches!(error, weft_file_host::Error::Cleanup { cause, cleanup }
                    if same_failure(&evidence.failure, cause)
                        && allowed_failure(cause, &evidence.native_error)
                        // Preserve the entire actual prepare error, including
                        // every syscall/ReplyLost cleanup Arc, in both closes.
                        && same_failure(prepared_error, cleanup))
            ),
            "{value:?}"
        );
    }
    assert!(matches!((&closed, &repeated), (Err(a), Err(b)) if same_failure(a, b)));
    for value in [&host_closed, &host_repeated] {
        assert!(
            value
                .as_ref()
                .is_err_and(|error| owner_retains(&evidence.failure, error)),
            "{value:?}"
        );
    }
    assert!(matches!((&host_closed, &host_repeated), (Err(a), Err(b)) if same_owner_failure(a, b)));
    let detached = probe.detach.borrow().clone().expect("real C Detach absent");
    assert_eq!(detached.request, evidence.captured.begin.session);
    assert!(detached.connection.is_some());
    assert!(
        detached
            .result
            .as_ref()
            .is_err_and(|error| projected_detach(&evidence.failure, error)),
        "{:?}",
        detached.result
    );
    assert_eq!(probe.detaches.load(Ordering::SeqCst), 1);
    assert_eq!(probe.reclaims.load(Ordering::SeqCst), 1);
    assert_eq!(probe.completes.load(Ordering::SeqCst), 1);
    assert_eq!(probe.complete.borrow().as_ref(), Some(&evidence.complete));
    assert_eq!(
        probe.observed.captured.borrow().as_ref(),
        Some(&evidence.captured)
    );
    assert!(!probe.observed.changed_payload.load(Ordering::SeqCst));
    assert_eq!(fault.injected.load(Ordering::SeqCst), 1);
    unmounted.unwrap();
    listener_closed.unwrap();
    gone.unwrap();
    reopened.as_ref().map(|_| ()).unwrap();
    let (state, close, repeated) = durable.unwrap();
    let (stage, cursor) = state.unwrap();
    assert_eq!(stage.unwrap(), Some(evidence.stage));
    assert_eq!(cursor.unwrap(), evidence.cursor);
    close.unwrap();
    repeated.unwrap();
    exclusive_mount(None).await.unwrap();
    eprintln!(
        "P18_RETAIN_CLEANUP {}",
        serde_json::json!({
            "stage": "strict_reopen_verified", "original_begin_and_full_receipt": true,
            "cursor_unchanged": true, "first_and_cleanup_retained": true,
            "repeat_close_same_failure": true, "real_complete_and_detach": true,
            "c_alive_after_failed_complete": true, "process_start_identity_recorded": !evidence.process.start_identity.is_empty(),
            "native_reply_return_observed": false, "drainer_origin_observed": false,
            "normal_umount_and_owned_join": true, "strict_reopen_double_close": true,
        })
    );
}
