use crate::{MediaError, MediaReadCancellation};
use futures::future::{Either, select};
use rust_runtime::CancellationToken;
use std::sync::{Arc, Mutex};

/// Dropping this object cancels unconsumed work. Actual I/O retains its Rust reservation.
#[derive(uniffi::Object)]
pub struct TroveMediaReadTask {
    task: Mutex<Option<weft_media::ReadTask>>,
    cancel: CancellationToken,
}

impl TroveMediaReadTask {
    pub(crate) fn new(task: weft_media::ReadTask) -> Arc<Self> {
        Arc::new(Self {
            task: Mutex::new(Some(task)),
            cancel: CancellationToken::new(),
        })
    }
}

#[uniffi::export]
impl TroveMediaReadTask {
    pub fn cancel(&self) {
        self.cancel.cancel();
        if let Ok(task) = self.task.lock()
            && let Some(task) = task.as_ref()
        {
            task.cancel();
        }
    }

    /// One-shot. Cancelling this waiter detaches it; close still awaits actual I/O.
    pub async fn wait(&self) -> Result<Arc<TroveMediaBuffer>, MediaError> {
        let task = self
            .task
            .lock()
            .map_err(|_| MediaError::Worker)?
            .take()
            .ok_or(MediaError::InvalidInput)?;
        match select(Box::pin(self.cancel.cancelled()), Box::pin(task.wait())).await {
            Either::Left(_) => Err(MediaError::Cancelled),
            Either::Right((result, _)) => Ok(Arc::new(TroveMediaBuffer { inner: result? })),
        }
    }
}

/// Retains the actual ReadBuffer. Host copies need a separate compressed lease,
/// and neither handle may be released while the corresponding allocation is live.
#[derive(uniffi::Object)]
pub struct TroveMediaBuffer {
    inner: weft_media::ReadBuffer,
}

#[uniffi::export]
impl TroveMediaBuffer {
    pub fn generation(&self) -> u64 {
        self.inner.generation()
    }
    pub fn length(&self) -> u32 {
        self.inner.len() as u32
    }
}

#[cfg_attr(not(feature = "owned-byte-bindings"), uniffi::export)]
impl TroveMediaBuffer {
    /// Copies one current read into an exact-sized caller view. Errors leave the view unchanged.
    pub fn copy_into(&self, destination: &mut [u8]) -> Result<(), MediaError> {
        let bytes = self.inner.bytes()?;
        if destination.len() != bytes.len() {
            return Err(MediaError::InvalidInput);
        }
        destination.copy_from_slice(bytes);
        Ok(())
    }
}

#[cfg(feature = "owned-byte-bindings")]
#[uniffi::export]
impl TroveMediaBuffer {
    /// Bridges without writable views still need a host input lease until decode drains.
    pub fn copy_bytes(&self) -> Result<Vec<u8>, MediaError> {
        Ok(self.inner.bytes()?.to_vec())
    }
}

/// finish() releases only the work slot. Drop/dispose only after the host allocation is gone.
#[derive(uniffi::Object)]
pub struct TroveMediaLease {
    pub(crate) inner: Mutex<weft_media::ResourceLease>,
}

#[uniffi::export]
impl TroveMediaLease {
    pub fn generation(&self) -> Result<u64, MediaError> {
        Ok(self
            .inner
            .lock()
            .map_err(|_| MediaError::Worker)?
            .generation())
    }

    pub fn reserved_bytes(&self) -> Result<u64, MediaError> {
        Ok(self
            .inner
            .lock()
            .map_err(|_| MediaError::Worker)?
            .reserved_bytes())
    }

    pub fn cancellation(&self) -> Result<Arc<MediaReadCancellation>, MediaError> {
        Ok(Arc::new(MediaReadCancellation {
            inner: self
                .inner
                .lock()
                .map_err(|_| MediaError::Worker)?
                .cancellation(),
        }))
    }

    pub fn ensure_current(&self) -> Result<(), MediaError> {
        self.inner
            .lock()
            .map_err(|_| MediaError::Worker)?
            .ensure_current()
            .map_err(Into::into)
    }

    pub fn finish(&self) -> Result<(), MediaError> {
        self.inner
            .lock()
            .map_err(|_| MediaError::Worker)?
            .finish()
            .map_err(Into::into)
    }
}
