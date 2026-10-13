#![cfg(unix)]
//! Source-only admission contracts. Synthetic Original bytes; no media/remote target.
//! The probe locks the existing use.lock only. It never invokes release/remove APIs.
#[allow(dead_code)]
mod placement_support;

use futures::{FutureExt, future::BoxFuture, poll};
use placement_support::{CONTENT, Harness, WAIT, start};
use std::{fs::File, path::PathBuf, sync::Arc};
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;
use trove_host::execution_placement::replication::{
    RetentionAccess, RetentionReceiver, RetentionTarget,
};
use trove_management::{
    Error, ManagementStore, Result,
    placement::{retention::*, *},
};
use weft_core::{files::FileError, managed_files::ManagedFileError};
use weft_storage::sea_orm::TransactionTrait;

fn exclusive(root: PathBuf) -> std::result::Result<File, std::fs::TryLockError> {
    let file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(root.join("use.lock"))
        .unwrap();
    file.try_lock()?;
    Ok(file)
}

// These tests use a current-thread executor. A separate native thread performs
// the real lock syscall without yielding/polling a newly admitted async task.
fn probe(h: &Harness) -> std::result::Result<File, std::fs::TryLockError> {
    let root = h.host.files().cas_root().to_path_buf();
    std::thread::spawn(move || exclusive(root)).join().unwrap()
}
fn busy(h: &Harness) {
    assert!(matches!(probe(h), Err(std::fs::TryLockError::WouldBlock)));
}
fn free(h: &Harness) {
    drop(probe(h).unwrap());
}
fn typed_busy(error: &Error) {
    assert!(
        matches!(error, Error::Ingest(weft_ingest::Error::Cas(error))
        if matches!(error.as_ref(), ManagedFileError::File(FileError::Busy)))
    );
}
fn dual_error() -> Error {
    Error::Cleanup {
        cause: Arc::new(Error::Ingest(weft_ingest::Error::Cancelled)),
        cleanup: Arc::new(Error::Conflict),
    }
}
fn typed_dual(error: &Error) {
    assert!(matches!(error, Error::Cleanup { cause, cleanup }
        if matches!(cause.as_ref(), Error::Ingest(weft_ingest::Error::Cancelled))
        && matches!(cleanup.as_ref(), Error::Conflict)));
}
async fn signal(token: &CancellationToken) {
    tokio::time::timeout(WAIT, token.cancelled()).await.unwrap();
}

async fn fixed() -> (Harness, PlacementSnapshot, RetentionRequest) {
    let h = Harness::open(CONTENT).await;
    let intent = h.intent("file", Processing::Original).await;
    let control = h.host.execution_placement().unwrap();
    control.submit(intent.clone()).await.unwrap();
    control
        .run(&intent.key, start(&intent.key))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    let snapshot = control.snapshot(&intent.key).await.unwrap();
    let artifact = snapshot.artifact().unwrap().clone();
    let request = RetentionRequest {
        space_epoch: h
            .host
            .files()
            .owner()
            .item_state(artifact.output.space().clone())
            .await
            .unwrap()
            .epoch,
        target_node_id: h.host.files().owner().identity().into(),
        save_node_ids: intent.save_node_ids,
        artifact,
    };
    (h, snapshot, request)
}
fn receiver(h: &Harness, request: &RetentionRequest) -> RetentionReceiver {
    RetentionReceiver::new(
        h.host.management(),
        h.host.files().owner(),
        RetentionAccess {
            execution_node_id: request.artifact.key.execution_node_id.clone(),
            space: request.artifact.output.space().clone(),
            reverse_pairing_id: None,
        },
    )
    .unwrap()
}

#[derive(Clone)]
struct ProcessingTail {
    entered: CancellationToken,
    settling: CancellationToken,
    proceed: Arc<Semaphore>,
    fail: bool,
}
impl ProcessingTail {
    fn new(fail: bool) -> Self {
        Self {
            entered: CancellationToken::new(),
            settling: CancellationToken::new(),
            proceed: Arc::new(Semaphore::new(0)),
            fail,
        }
    }
}
impl PlacementProcessor for ProcessingTail {
    fn process(
        &self,
        store: ManagementStore,
        placement: PlacementSnapshot,
        _: CancellationToken,
        _: CancellationToken,
    ) -> BoxFuture<'static, Result<()>> {
        let this = self.clone();
        async move {
            this.entered.cancel();
            this.proceed.acquire().await.unwrap().forget();
            this.settling.cancel();
            // A real final SQL await after synthetic processing has settled.
            store.placement(&placement.intent.key).await?;
            if this.fail { Err(dual_error()) } else { Ok(()) }
        }
        .boxed()
    }
}

#[derive(Clone)]
struct RetentionTail {
    entered: CancellationToken,
    interrupted: CancellationToken,
    settling: CancellationToken,
    proceed: Arc<Semaphore>,
}
impl RetentionTail {
    fn new() -> Self {
        Self {
            entered: CancellationToken::new(),
            interrupted: CancellationToken::new(),
            settling: CancellationToken::new(),
            proceed: Arc::new(Semaphore::new(0)),
        }
    }
}
impl RetentionWorker for RetentionTail {
    fn retain(
        &self,
        _: ManagementStore,
        _: RetentionRecord,
        cancel: CancellationToken,
        shutdown: CancellationToken,
    ) -> BoxFuture<'static, Result<RetentionRecord>> {
        let this = self.clone();
        async move {
            this.entered.cancel();
            tokio::select! { _ = cancel.cancelled() => {}, _ = shutdown.cancelled() => {} }
            this.interrupted.cancel();
            this.proceed.acquire().await.unwrap().forget();
            this.settling.cancel();
            Err(dual_error())
        }
        .boxed()
    }
}

#[derive(Clone)]
struct LocalSaveGate {
    receiver: RetentionReceiver,
    entered: CancellationToken,
    proceed: Arc<Semaphore>,
}
impl RetentionTarget for LocalSaveGate {
    fn node_id(&self) -> &str {
        self.receiver.node_id()
    }
    fn ensure(
        &self,
        request: RetentionRequest,
        cancel: CancellationToken,
        shutdown: CancellationToken,
    ) -> BoxFuture<'static, Result<RetentionRecord>> {
        let this = self.clone();
        async move {
            this.entered.cancel();
            this.proceed.acquire().await.unwrap().forget();
            this.receiver.ensure(request, cancel, shutdown).await
        }
        .boxed()
    }
    fn get(&self, key: RetentionKey) -> BoxFuture<'static, Result<RetentionRecord>> {
        self.receiver.get(key)
    }
}

#[tokio::test]
async fn host_busy_is_pre_admission_and_required_placement_cannot_use_plain_start() {
    let (h, snapshot, request) = fixed().await;
    let control = h.host.execution_placement().unwrap();
    let receiver = receiver(&h, &request);
    let reads = h.count("read");
    let held = probe(&h).unwrap();
    match control
        .run(&snapshot.intent.key, start(&snapshot.intent.key))
        .await
    {
        Err(error) => typed_busy(&error),
        Ok(_) => panic!("Busy must not admit placement"),
    }
    match receiver.start(request.clone()).await {
        Err(error) => typed_busy(&error),
        Ok(_) => panic!("Busy must not admit retention"),
    }
    assert!(matches!(
        h.host.management().store.retention(&request.key()).await,
        Err(Error::NotFound)
    ));
    assert_eq!(
        control.snapshot(&snapshot.intent.key).await.unwrap(),
        snapshot
    );
    assert_eq!(h.count("read"), reads);
    assert!(matches!(
        h.host.management().start(start(&snapshot.intent.key)).await,
        Err(Error::Conflict)
    ));
    drop(held);
    free(&h);
    h.host.close().await.unwrap();
}

#[tokio::test]
async fn placement_owns_use_before_first_poll_and_after_observer_drop_through_sql_and_close() {
    let (h, snapshot, _) = fixed().await;
    let management = h.host.management();
    let tail = ProcessingTail::new(false);
    let file_use = h
        .host
        .files()
        .owner()
        .files()
        .unwrap()
        .acquire_use()
        .await
        .unwrap();
    let run = management
        .start_placement(
            &snapshot.intent.key,
            start(&snapshot.intent.key),
            (Arc::new(tail.clone()), file_use),
        )
        .await
        .unwrap();
    busy(&h); // No executor yield since start_placement returned its observer.
    signal(&tail.entered).await;
    let mut waiting = Box::pin(run.wait());
    assert!(poll!(waiting.as_mut()).is_pending());
    drop(waiting);
    drop(run);
    let platform = h.host.files().platform();
    let held = platform.connection().begin().await.unwrap();
    tail.proceed.add_permits(1);
    signal(&tail.settling).await;
    busy(&h);
    let mut closing = Box::pin(management.close());
    assert!(poll!(closing.as_mut()).is_pending());
    busy(&h);
    held.rollback().await.unwrap();
    tokio::time::timeout(WAIT, closing).await.unwrap().unwrap();
    free(&h);
    h.host.close().await.unwrap();
}

#[tokio::test]
async fn placement_primary_and_cleanup_survive_and_completed_observer_does_not_pin() {
    let (h, snapshot, _) = fixed().await;
    let management = h.host.management();
    let tail = ProcessingTail::new(true);
    let file_use = h
        .host
        .files()
        .owner()
        .files()
        .unwrap()
        .acquire_use()
        .await
        .unwrap();
    let run = management
        .start_placement(
            &snapshot.intent.key,
            start(&snapshot.intent.key),
            (Arc::new(tail.clone()), file_use),
        )
        .await
        .unwrap();
    signal(&tail.entered).await;
    busy(&h);
    tail.proceed.add_permits(1);
    let failure = tokio::time::timeout(WAIT, run.wait())
        .await
        .unwrap()
        .unwrap_err();
    typed_dual(&failure.cause);
    free(&h); // Keep the completed observer alive while testing guard release.
    typed_dual(&management.close().await.unwrap_err().cause);
    assert!(h.host.close().await.is_err());
}

#[tokio::test]
async fn host_replication_tail_inherits_use_through_local_ensure_and_save_checkpoint() {
    let (h, snapshot, request) = fixed().await;
    let gate = LocalSaveGate {
        receiver: receiver(&h, &request),
        entered: CancellationToken::new(),
        proceed: Arc::new(Semaphore::new(0)),
    };
    let control = h
        .host
        .execution_placement()
        .unwrap()
        .with_retention_targets(vec![Arc::new(gate.clone())])
        .unwrap();
    let run = control
        .run(&snapshot.intent.key, start(&snapshot.intent.key))
        .await
        .unwrap();
    busy(&h);
    signal(&gate.entered).await;
    let done = run.clone();
    let progress = run.progress();
    let mut waiting = Box::pin(run.wait());
    assert!(poll!(waiting.as_mut()).is_pending());
    drop(waiting);
    drop(progress);
    drop(run);
    busy(&h);
    gate.proceed.add_permits(1);
    tokio::time::timeout(WAIT, done.wait())
        .await
        .unwrap()
        .unwrap();
    let saved = control.snapshot(&snapshot.intent.key).await.unwrap();
    assert!(
        saved
            .saves
            .iter()
            .all(|save| save.state == SaveState::Retained)
    );
    gate.receiver
        .get_retention(&request.key())
        .await
        .unwrap()
        .current_receipt()
        .unwrap();
    free(&h);
    h.host.close().await.unwrap();
}

#[tokio::test]
async fn receiver_owns_queued_sql_before_first_poll_and_duplicate_observers_share_one_run() {
    let (h, _, request) = fixed().await;
    let receiver = receiver(&h, &request);
    let platform = h.host.files().platform();
    let held = platform.connection().begin().await.unwrap();
    let run = receiver.start(request.clone()).await.unwrap();
    busy(&h); // The original retention future has not had its first poll.
    let duplicate = receiver.start(request.clone()).await.unwrap();
    assert_eq!(run.id(), duplicate.id());
    let id = run.id().to_owned();
    let mut waiting = Box::pin(run.wait());
    assert!(poll!(waiting.as_mut()).is_pending());
    drop(waiting);
    drop(run);
    drop(duplicate);
    busy(&h);
    let retained_observer = receiver.accepted_run(&request, &id).unwrap();
    held.rollback().await.unwrap();
    let retained = tokio::time::timeout(WAIT, retained_observer.wait())
        .await
        .unwrap()
        .unwrap();
    retained.current_receipt().unwrap();
    assert_eq!(
        receiver.get_retention(&request.key()).await.unwrap(),
        retained
    );
    free(&h); // A retained observer and SQL history do not keep the guard.
    h.host.close().await.unwrap();
}

#[tokio::test]
async fn retention_cancel_and_typed_cleanup_keep_use_through_original_failure_recording() {
    let (h, _, request) = fixed().await;
    let management = h.host.management();
    let tail = RetentionTail::new();
    let file_use = h
        .host
        .files()
        .owner()
        .files()
        .unwrap()
        .acquire_use()
        .await
        .unwrap();
    let run = management
        .start_retention(request.clone(), Arc::new(tail.clone()), file_use)
        .unwrap();
    busy(&h);
    signal(&tail.entered).await;
    run.cancel();
    signal(&tail.interrupted).await;
    busy(&h);
    let platform = h.host.files().platform();
    let held = platform.connection().begin().await.unwrap();
    tail.proceed.add_permits(1);
    signal(&tail.settling).await;
    drop(run);
    let mut closing = Box::pin(management.close());
    assert!(poll!(closing.as_mut()).is_pending());
    busy(&h); // Worker has returned, but the original SQL failure tail has not.
    held.rollback().await.unwrap();
    typed_dual(
        &tokio::time::timeout(WAIT, closing)
            .await
            .unwrap()
            .unwrap_err()
            .cause,
    );
    let recorded = management.store.retention(&request.key()).await.unwrap();
    assert_eq!(recorded.phase, RetentionPhase::Cancelled);
    assert_eq!(recorded.first_error, Some(RetentionFailure::Cancelled));
    assert!(recorded.retained.is_none());
    free(&h);
    assert!(h.host.close().await.is_err());
}

#[tokio::test]
async fn closed_admission_drops_both_required_guards_without_starting_new_work() {
    let (h, snapshot, request) = fixed().await;
    let control = h.host.execution_placement().unwrap();
    let receiver = receiver(&h, &request);
    h.host.management().close().await.unwrap();
    assert!(matches!(
        control
            .run(&snapshot.intent.key, start(&snapshot.intent.key))
            .await,
        Err(Error::Closed)
    ));
    assert!(matches!(
        receiver.start(request.clone()).await,
        Err(Error::Closed)
    ));
    assert!(matches!(
        h.host.management().store.retention(&request.key()).await,
        Err(Error::NotFound)
    ));
    free(&h);
    h.host.close().await.unwrap();
}

#[tokio::test]
async fn dropped_pre_admission_acquisitions_do_not_register_management_work() {
    let (h, snapshot, request) = fixed().await;
    let control = h.host.execution_placement().unwrap();
    let receiver = receiver(&h, &request);
    let mut placement = Box::pin(control.run(&snapshot.intent.key, start(&snapshot.intent.key)));
    assert!(poll!(placement.as_mut()).is_pending());
    drop(placement);
    let mut retaining = Box::pin(receiver.start(request.clone()));
    assert!(poll!(retaining.as_mut()).is_pending());
    drop(retaining);
    // A subsequent command on the same original queue follows both abandoned
    // AcquireUse replies. Dropped replies must destroy their undelivered guards.
    let barrier = h
        .host
        .files()
        .owner()
        .files()
        .unwrap()
        .acquire_use()
        .await
        .unwrap();
    drop(barrier);
    assert!(matches!(
        h.host.management().store.retention(&request.key()).await,
        Err(Error::NotFound)
    ));
    assert_eq!(
        control.snapshot(&snapshot.intent.key).await.unwrap(),
        snapshot
    );
    free(&h);
    h.host.close().await.unwrap();
}

#[test]
#[ignore = "SDK fixture child, invoked only by the existing placement Harness"]
fn placement_fixture() {
    placement_support::serve();
}
