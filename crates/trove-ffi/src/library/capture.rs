//! Typed projection of the existing Host Capture owner. No business orchestration lives here.
#[cfg(unix)]
mod convert;
pub mod types;

pub use types::*;

use std::sync::Arc;
use uniffi::async_runtime::BoxStream;

#[derive(uniffi::Object)]
pub struct TroveCaptureSession {
    #[cfg(unix)]
    inner: Arc<trove_host::browser_capture::BrowserCapture>,
}

// The Library and Host retain the owner. Dropping a foreign session or stream only detaches.
#[uniffi::export]
impl TroveCaptureSession {
    pub async fn connection(&self) -> Result<CaptureConnection, CaptureError> {
        #[cfg(unix)]
        {
            self.inner
                .connection()
                .await
                .map(Into::into)
                .map_err(Into::into)
        }
        #[cfg(not(unix))]
        Err(CaptureError::kind(CaptureErrorKind::Unsupported))
    }

    pub fn snapshot(&self) -> CaptureSnapshot {
        #[cfg(unix)]
        {
            self.inner.snapshot().into()
        }
        #[cfg(not(unix))]
        {
            CaptureSnapshot {
                accepting: false,
                closed: true,
                transfers: Vec::new(),
                evicted: 0,
                cancelled_before_dispatch: 0,
                failure: Some(CaptureError::kind(CaptureErrorKind::Unsupported)),
            }
        }
    }

    pub fn states(&self) -> BoxStream<'static, Result<CaptureSnapshot, CaptureError>> {
        #[cfg(unix)]
        {
            Box::pin(futures::stream::unfold(
                (self.inner.states(), true, false),
                |(mut receiver, first, ended)| async move {
                    if ended {
                        return None;
                    }
                    if !first && receiver.changed().await.is_err() {
                        return Some((
                            Err(CaptureError::kind(CaptureErrorKind::Worker)),
                            (receiver, false, true),
                        ));
                    }
                    let snapshot = receiver.borrow_and_update().clone();
                    let ended = snapshot.closed;
                    Some((Ok(snapshot.into()), (receiver, false, ended)))
                },
            ))
        }
        #[cfg(not(unix))]
        Box::pin(futures::stream::once(async {
            Err(CaptureError::kind(CaptureErrorKind::Unsupported))
        }))
    }

    pub async fn query(&self, capture_id: String) -> Result<CaptureTransfer, CaptureError> {
        #[cfg(unix)]
        {
            self.inner
                .query(&capture_id)
                .await
                .map(Into::into)
                .map_err(Into::into)
        }
        #[cfg(not(unix))]
        {
            let _ = capture_id;
            Err(CaptureError::kind(CaptureErrorKind::Unsupported))
        }
    }

    /// The only FFI path requesting business cancellation of this receipt's original command.
    pub async fn cancel(&self, capture_id: String) -> Result<CaptureJob, CaptureError> {
        #[cfg(unix)]
        {
            self.inner
                .cancel(&capture_id)
                .await
                .map(Into::into)
                .map_err(Into::into)
        }
        #[cfg(not(unix))]
        {
            let _ = capture_id;
            Err(CaptureError::kind(CaptureErrorKind::Unsupported))
        }
    }

    pub fn begin_close(&self) {
        #[cfg(unix)]
        self.inner.begin_close();
    }

    /// Observes the Host's retained owned join; never closes the borrowed Library Client.
    pub async fn close(&self) -> CaptureCloseReport {
        #[cfg(unix)]
        {
            let result = self.inner.close().await;
            CaptureCloseReport::settled(result.err().map(Into::into), self.inner.snapshot().closed)
        }
        #[cfg(not(unix))]
        CaptureCloseReport::settled(
            Some(CaptureError::kind(CaptureErrorKind::Unsupported)),
            false,
        )
    }
}

#[cfg(unix)]
impl TroveCaptureSession {
    pub(super) fn new(inner: Arc<trove_host::browser_capture::BrowserCapture>) -> Arc<Self> {
        Arc::new(Self { inner })
    }
}

#[derive(Clone)]
pub(super) enum Slot {
    #[cfg(unix)]
    Starting,
    #[cfg(unix)]
    Active(Arc<TroveCaptureSession>),
    Settled(CaptureCloseReport),
}

#[derive(Default)]
pub(super) struct Registry(std::sync::Mutex<Option<Slot>>);

impl Registry {
    pub(super) fn lock(&self) -> std::sync::MutexGuard<'_, Option<Slot>> {
        self.0.lock().unwrap_or_else(|error| error.into_inner())
    }

    pub(super) async fn close(&self) -> Option<CaptureCloseReport> {
        // Only the Library worker (or its finalizer after join) settles this slot.
        // Keep the session registered during await, including an unexpected worker unwind.
        let slot = self.lock().clone();
        let report = match slot {
            #[cfg(unix)]
            Some(Slot::Active(session)) => Some(session.close().await),
            Some(Slot::Settled(report)) => Some(report),
            #[cfg(unix)]
            Some(Slot::Starting) => Some(CaptureCloseReport::settled(
                Some(CaptureError::kind(CaptureErrorKind::Worker)),
                false,
            )),
            None => None,
        };
        *self.lock() = report.clone().map(Slot::Settled);
        report
    }
}

impl Slot {
    pub(super) fn session(&self) -> Option<Arc<TroveCaptureSession>> {
        match self {
            #[cfg(unix)]
            Self::Active(session) => Some(session.clone()),
            _ => None,
        }
    }
}
