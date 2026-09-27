//! Shared Trove product bindings for native and WASM media hosts.

pub mod comics;
mod convert;
pub mod images;
pub mod library;
pub mod resources;
pub mod source;
pub mod types;

pub use comics::*;
pub use images::*;
pub use library::*;
pub use resources::*;
pub use source::{MediaByteSource, MediaReadCancellation};
pub use types::*;

use futures::StreamExt;
use std::sync::{Arc, Mutex};
use uniffi::async_runtime::BoxStream;

uniffi::setup_scaffolding!();

#[derive(uniffi::Object)]
pub struct TroveMediaSession {
    inner: Arc<weft_media::MediaSession>,
}

#[uniffi::export]
impl TroveMediaSession {
    #[uniffi::constructor(callback(path = "argument[0]", retention = retained,
        threading = may_cross_thread, reentrancy = allowed))]
    pub fn open_source(source: Arc<dyn MediaByteSource>) -> Result<Arc<Self>, MediaError> {
        Ok(Arc::new(Self {
            inner: weft_media::MediaSession::open(Arc::new(source::ForeignSource(source)))?,
        }))
    }

    pub fn snapshot(&self) -> MediaState {
        self.inner.snapshot().into()
    }

    pub fn states(&self) -> BoxStream<'static, Result<MediaState, MediaError>> {
        Box::pin(self.inner.states().map(|state| Ok(state.into())))
    }

    /// Exactly one backend owns this stream until its real cleanup is acknowledged.
    pub fn attach_backend(
        &self,
    ) -> Result<BoxStream<'static, Result<BackendRequest, MediaError>>, MediaError> {
        Ok(Box::pin(
            self.inner
                .attach_backend()?
                .map(|request| Ok(request.into())),
        ))
    }

    pub fn command(&self, command: MediaCommand) -> Result<BackendRequest, MediaError> {
        self.inner
            .command(command.into())
            .map(Into::into)
            .map_err(Into::into)
    }

    pub fn report_backend(&self, report: BackendReport) -> Result<(), MediaError> {
        self.inner.report_backend(report.into()).map_err(Into::into)
    }

    pub fn read_at(
        &self,
        generation: u64,
        offset: u64,
        length: u32,
        priority: WorkPriority,
    ) -> Result<Arc<TroveMediaReadTask>, MediaError> {
        Ok(TroveMediaReadTask::new(self.inner.read_at(
            generation,
            offset,
            length as usize,
            priority.into(),
        )?))
    }

    pub fn reserve_resource(
        &self,
        generation: u64,
        kind: ResourceKind,
        bytes: u64,
        priority: WorkPriority,
    ) -> Result<Arc<TroveMediaLease>, MediaError> {
        Ok(Arc::new(TroveMediaLease {
            inner: Mutex::new(self.inner.reserve_resource(
                generation,
                kind.into(),
                bytes,
                priority.into(),
            )?),
        }))
    }

    pub async fn renew_source(&self) -> Result<(), MediaError> {
        self.inner.renew_source().await.map_err(Into::into)
    }

    /// Returns the retained outcome; Ok only means the report was delivered.
    pub async fn close(&self) -> Result<MediaCloseResult, MediaError> {
        self.inner.close().await.map(Into::into).map_err(Into::into)
    }
}

#[cfg(unix)]
#[cfg_attr(feature = "native-file-bindings", uniffi::export)]
impl TroveMediaSession {
    /// Ordinary file identity is a checked local version, never a content hash.
    #[cfg_attr(feature = "native-file-bindings", uniffi::constructor)]
    pub async fn open_file(path: String) -> Result<Arc<Self>, MediaError> {
        let source = tokio::task::spawn_blocking(move || weft_media::LocalFileSource::open(path))
            .await
            .map_err(|_| MediaError::Worker)??;
        Ok(Arc::new(Self {
            inner: weft_media::MediaSession::open(Arc::new(source))?,
        }))
    }
}
