use super::ffi_roundtrip;
use rust_runtime::BoxFuture;
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use tokio::sync::{Notify, Semaphore};
use trove_ffi::*;

#[derive(Clone, Copy)]
enum Renewal {
    Restored,
    Changed,
    StillExpired,
}

/// Actual local bytes with deterministic transport expiry and completion gates.
struct Channel {
    file: std::fs::File,
    outcome: Renewal,
    expired: AtomicBool,
    expired_reads: Semaphore,
    renewal_started: Notify,
    renewal_cancelled: Notify,
    release: Semaphore,
    closed: AtomicBool,
}

impl Channel {
    fn open(outcome: Renewal) -> (Arc<Self>, Arc<TroveMediaSession>) {
        use std::io::Write;
        let mut file = tempfile::tempfile().unwrap();
        file.write_all(b"first---second--").unwrap();
        let channel = Arc::new(Self {
            file,
            outcome,
            expired: AtomicBool::new(true),
            expired_reads: Semaphore::new(0),
            renewal_started: Notify::new(),
            renewal_cancelled: Notify::new(),
            release: Semaphore::new(0),
            closed: AtomicBool::new(false),
        });
        let session = TroveMediaSession::open_source(channel.clone()).unwrap();
        (channel, session)
    }
}

impl MediaByteSource for Channel {
    fn descriptor(&self) -> SourceDescriptor {
        SourceDescriptor {
            identity: SourceIdentity::Versioned {
                source_id: "fixture".into(),
                version: "v1".into(),
            },
            size: 16,
            representation: Representation::Original,
            channel: ReadChannel::Renewable {
                channel_id: "local".into(),
            },
        }
    }

    fn read_at(
        &self,
        offset: u64,
        length: u32,
        _: Arc<MediaReadCancellation>,
    ) -> BoxFuture<'_, Result<SourceRead, MediaError>> {
        Box::pin(async move {
            use std::os::unix::fs::FileExt;
            if self.expired.load(Ordering::SeqCst) {
                self.expired_reads.add_permits(1);
                return Ok(ffi_roundtrip(SourceRead::Expired));
            }
            let mut bytes = vec![0; length as usize];
            self.file
                .read_exact_at(&mut bytes, offset)
                .map_err(|_| MediaError::Io)?;
            Ok(ffi_roundtrip(SourceRead::Data {
                source: self.descriptor(),
                bytes,
            }))
        })
    }

    fn renew(
        &self,
        cancellation: Arc<MediaReadCancellation>,
    ) -> BoxFuture<'_, Result<SourceDescriptor, MediaError>> {
        Box::pin(async move {
            self.renewal_started.notify_one();
            tokio::select! {
                permit = self.release.acquire() => permit.unwrap().forget(),
                _ = cancellation.cancelled() => {
                    self.renewal_cancelled.notify_one();
                    self.release.acquire().await.unwrap().forget();
                    return Err(MediaError::Cancelled);
                }
            }
            let mut descriptor = self.descriptor();
            match self.outcome {
                Renewal::Restored => self.expired.store(false, Ordering::SeqCst),
                Renewal::Changed => descriptor.size += 1,
                Renewal::StillExpired => {}
            }
            Ok(descriptor)
        })
    }

    fn close(&self) -> BoxFuture<'_, Result<(), MediaError>> {
        Box::pin(async move {
            self.closed.store(true, Ordering::SeqCst);
            Ok(())
        })
    }
}

#[tokio::test]
async fn expired_ranges_share_one_renewal_and_retry_the_exact_bytes() {
    let (source, session) = Channel::open(Renewal::Restored);
    let before = session.snapshot();
    let first = session
        .read_at(before.generation, 0, 8, WorkPriority::Visible)
        .unwrap();
    let second = session
        .read_at(before.generation, 8, 8, WorkPriority::Visible)
        .unwrap();
    source.expired_reads.acquire_many(2).await.unwrap().forget();
    source.renewal_started.notified().await;
    assert_eq!(session.snapshot().source_renewals, 0);
    // A duplicate renewal must fail the count assertion, never block the test.
    source.release.add_permits(2);
    let mut bytes = [0; 16];
    first
        .wait()
        .await
        .unwrap()
        .copy_into(&mut bytes[..8])
        .unwrap();
    second
        .wait()
        .await
        .unwrap()
        .copy_into(&mut bytes[8..])
        .unwrap();
    assert_eq!(&bytes, b"first---second--");
    let after = session.snapshot();
    assert_eq!(after.source, before.source);
    assert_eq!(after.source_renewals, 1);
    assert_eq!(after.generation, before.generation);
    assert_eq!(session.close().await.unwrap(), MediaCloseResult::default());
    assert!(source.closed.load(Ordering::SeqCst));
}

#[tokio::test]
async fn changed_identity_or_repeat_expiry_never_replays_a_second_renewal() {
    for (outcome, expected, renewals) in [
        (Renewal::Changed, MediaError::SourceChanged, 0),
        (Renewal::StillExpired, MediaError::Io, 1),
    ] {
        let (source, session) = Channel::open(outcome);
        let task = session.read_at(1, 0, 8, WorkPriority::Visible).unwrap();
        source.renewal_started.notified().await;
        source.release.add_permits(2);
        assert_eq!(task.wait().await.err(), Some(expected.clone()));
        let final_state = session.snapshot();
        assert_eq!(final_state.phase, MediaPhase::Failed);
        assert_eq!(final_state.source_renewals, renewals);
        assert_eq!(
            source.expired_reads.available_permits(),
            1 + renewals as usize
        );
        assert_eq!(final_state.source, source.descriptor());
        assert_eq!(
            session.close().await.unwrap(),
            MediaCloseResult {
                first_error: Some(expected),
                ..Default::default()
            }
        );
        assert!(source.closed.load(Ordering::SeqCst));
    }
}

#[tokio::test]
async fn close_cancels_an_expired_range_and_waits_for_the_renewal_to_drain() {
    let (source, session) = Channel::open(Renewal::Restored);
    let task = session.read_at(1, 0, 8, WorkPriority::Visible).unwrap();
    source.renewal_started.notified().await;
    session.command(MediaCommand::Close).unwrap();
    source.renewal_cancelled.notified().await;
    assert!(futures::poll!(Box::pin(session.close())).is_pending());
    assert!(!source.closed.load(Ordering::SeqCst));
    assert!(session.snapshot().budget.in_flight > 0);
    source.release.add_permits(1);
    assert_eq!(task.wait().await.err(), Some(MediaError::Cancelled));
    assert_eq!(session.close().await.unwrap(), MediaCloseResult::default());
    assert!(source.closed.load(Ordering::SeqCst));
    let closed = session.snapshot();
    assert_eq!(closed.source_renewals, 0);
    assert_eq!(closed.budget.resources, 0);
}
