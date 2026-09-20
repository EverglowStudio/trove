#![cfg(unix)]

use futures::StreamExt;
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use std::time::Duration;
use tokio::sync::{Notify, Semaphore};
use trove_ffi::*;
use uniffi::async_runtime::BoxFuture;

#[tokio::test]
async fn real_file_buffers_and_host_copies_keep_close_pending_until_disposed() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("source.bin");
    let input: Vec<u8> = (0..300 * 1024).map(|i| (i % 251) as u8).collect();
    std::fs::write(&path, &input).unwrap();
    let session = TroveMediaSession::open_file(path.to_str().unwrap().to_owned())
        .await
        .unwrap();
    let source = session.snapshot().source;
    assert!(matches!(source.identity, SourceIdentity::Versioned { .. }));
    assert_eq!(source.size, input.len() as u64);
    assert_eq!(session.snapshot().phase, MediaPhase::Opening);
    let mut states = session.states();
    let mut independent = session.states();
    assert_eq!(states.next().await.unwrap().unwrap().source, source);
    assert_eq!(independent.next().await.unwrap().unwrap().source, source);
    let task = session
        .read_at(
            session.snapshot().generation,
            0,
            input.len() as u32,
            WorkPriority::Visible,
        )
        .unwrap();
    let buffer = task.wait().await.unwrap();
    assert!(matches!(task.wait().await, Err(MediaError::InvalidInput)));
    let lease = session
        .reserve_resource(
            buffer.generation(),
            ResourceKind::Compressed,
            input.len() as u64,
            WorkPriority::Visible,
        )
        .unwrap();
    let copy = buffer.copy_bytes().unwrap();
    assert_eq!(copy, input);
    lease.finish().unwrap();
    assert_eq!(
        session.snapshot().budget.compressed_bytes,
        2 * input.len() as u64
    );
    assert_eq!(session.snapshot().budget.in_flight, 0);

    session.command(MediaCommand::Close).unwrap();
    assert!(
        tokio::time::timeout(Duration::from_millis(20), session.close())
            .await
            .is_err()
    );
    drop(copy);
    drop(lease);
    assert_eq!(
        session.snapshot().budget.compressed_bytes,
        input.len() as u64
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(20), session.close())
            .await
            .is_err()
    );
    drop(buffer);
    session.close().await.unwrap();
    session.close().await.unwrap();
    assert_eq!(session.snapshot().phase, MediaPhase::Closed);
    assert_eq!(session.snapshot().budget.compressed_bytes, 0);
    assert_eq!(session.snapshot().budget.resources, 0);
    assert!(session.snapshot().close_result.unwrap().error.is_none());
    assert_eq!(
        states.next().await.unwrap().unwrap().phase,
        MediaPhase::Closed
    );
    assert!(states.next().await.is_none());
    assert_eq!(
        independent.next().await.unwrap().unwrap().phase,
        MediaPhase::Closed
    );
    let reopened = TroveMediaSession::open_file(path.to_str().unwrap().to_owned())
        .await
        .unwrap();
    assert_eq!(reopened.snapshot().source, source);
    reopened.close().await.unwrap();
}

struct GatedSource {
    started: Notify,
    cancelled: Notify,
    gate: Semaphore,
    drained: AtomicBool,
    closed: AtomicBool,
}

impl MediaByteSource for GatedSource {
    fn descriptor(&self) -> SourceDescriptor {
        SourceDescriptor {
            identity: SourceIdentity::Versioned {
                source_id: "ffi-fixture".into(),
                version: "1".into(),
            },
            size: 512 * 1024,
            representation: Representation::Original,
            channel: ReadChannel::Pinned,
        }
    }

    fn read_at(
        &self,
        _offset: u64,
        length: u32,
        cancellation: Arc<MediaReadCancellation>,
    ) -> BoxFuture<'_, Result<SourceRead, MediaError>> {
        Box::pin(async move {
            assert!(length <= 256 * 1024);
            self.started.notify_one();
            cancellation.cancelled().await;
            assert!(cancellation.is_cancelled());
            self.cancelled.notify_one();
            // Cancellation does not mean the foreign I/O has finished.
            self.gate.acquire().await.unwrap().forget();
            self.drained.store(true, Ordering::SeqCst);
            Err(MediaError::Cancelled)
        })
    }

    fn renew(
        &self,
        _: Arc<MediaReadCancellation>,
    ) -> BoxFuture<'_, Result<SourceDescriptor, MediaError>> {
        Box::pin(async { Err(MediaError::Unsupported) })
    }

    fn close(&self) -> BoxFuture<'_, Result<(), MediaError>> {
        Box::pin(async move {
            assert!(self.drained.load(Ordering::SeqCst));
            self.closed.store(true, Ordering::SeqCst);
            // Exercise preservation of a real callback cleanup failure.
            Err(MediaError::Io)
        })
    }
}

#[tokio::test]
async fn cancelled_ffi_waiter_detaches_but_foreign_io_and_close_errors_are_preserved() {
    let source = Arc::new(GatedSource {
        started: Notify::new(),
        cancelled: Notify::new(),
        gate: Semaphore::new(0),
        drained: AtomicBool::new(false),
        closed: AtomicBool::new(false),
    });
    let session = TroveMediaSession::open_source(source.clone()).unwrap();
    let task = session
        .read_at(
            session.snapshot().generation,
            0,
            512 * 1024,
            WorkPriority::Visible,
        )
        .unwrap();
    source.started.notified().await;
    let reservation = session.snapshot().budget.compressed_bytes;
    assert!(reservation >= 512 * 1024);
    let waiting = {
        let task = task.clone();
        tokio::spawn(async move { task.wait().await })
    };
    task.cancel();
    assert!(matches!(waiting.await.unwrap(), Err(MediaError::Cancelled)));
    source.cancelled.notified().await;
    assert_eq!(session.snapshot().budget.compressed_bytes, reservation);
    session.command(MediaCommand::Close).unwrap();
    assert!(
        tokio::time::timeout(Duration::from_millis(20), session.close())
            .await
            .is_err()
    );
    assert!(!source.closed.load(Ordering::SeqCst));
    source.gate.add_permits(1);
    assert_eq!(session.close().await, Err(MediaError::Io));
    assert_eq!(session.close().await, Err(MediaError::Io));
    assert!(source.closed.load(Ordering::SeqCst));
    assert_eq!(session.snapshot().budget.compressed_bytes, 0);
    assert_eq!(
        session.snapshot().close_result.unwrap().error,
        Some(MediaError::Io)
    );
}
