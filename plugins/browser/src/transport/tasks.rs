use std::{
    future::Future,
    panic::AssertUnwindSafe,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
};

use futures_util::FutureExt;
use tokio_util::task::TaskTracker;
use weft_plugin_sdk::{CancellationToken, ConnectError};

use super::Expiry;

/// The executor owns wreq's dial races, protocol drivers and idle reaper alike.
/// The gate serializes close with executor admission, including nested spawns.
#[derive(Clone)]
pub(super) struct Tasks(Arc<Inner>);

struct Inner {
    open: Mutex<bool>,
    tracker: TaskTracker,
    stop: CancellationToken,
    expiry: Expiry,
    failed: AtomicBool,
}

impl Tasks {
    pub(super) fn new(cancelled: &CancellationToken, expiry: Expiry) -> Self {
        Self(Arc::new(Inner {
            open: Mutex::new(true),
            tracker: TaskTracker::new(),
            stop: cancelled.child_token(),
            expiry,
            failed: AtomicBool::new(false),
        }))
    }

    pub(super) fn check_open(&self) -> Result<(), ConnectError> {
        if !*self.0.open.lock().unwrap() {
            return Err(ConnectError::failed_precondition(
                "browser HTTP transport is closed",
            ));
        }
        if self.0.failed.load(Ordering::Acquire) {
            return Err(ConnectError::internal(
                "browser HTTP background task failed",
            ));
        }
        Ok(())
    }

    pub(super) fn stop(&self) {
        // Never drop a dependency future under this gate: its destructor may
        // itself touch the client executor.
        *self.0.open.lock().unwrap() = false;
        self.0.stop.cancel();
        self.0.tracker.close();
    }

    pub(super) async fn close(&self) -> Result<(), ConnectError> {
        self.stop();
        self.0.tracker.wait().await;
        if self.0.failed.load(Ordering::Acquire) {
            Err(ConnectError::internal(
                "browser HTTP background task failed",
            ))
        } else {
            Ok(())
        }
    }

    #[cfg(test)]
    pub(super) fn is_empty(&self) -> bool {
        self.0.tracker.is_empty()
    }
}

impl<F> wreq_proto::rt::Executor<F> for Tasks
where
    F: Future<Output = ()> + Send + 'static,
{
    fn execute(&self, future: F) {
        let open = self.0.open.lock().unwrap();
        if !*open || self.0.stop.is_cancelled() {
            drop(open);
            drop(future);
            return;
        }
        let inner = self.0.clone();
        self.0.tracker.spawn(async move {
            let result = AssertUnwindSafe(async {
                let Ok(remaining) = inner.expiry.remaining() else {
                    return;
                };
                tokio::select! { biased;
                    _ = inner.stop.cancelled() => {},
                    _ = tokio::time::sleep(remaining) => {},
                    _ = future => {},
                }
            })
            .catch_unwind()
            .await;
            if result.is_err() {
                inner.failed.store(true, Ordering::Release);
                inner.stop.cancel();
            }
        });
        drop(open);
    }
}
