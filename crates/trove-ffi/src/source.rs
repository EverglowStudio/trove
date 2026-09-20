use crate::{MediaError, SourceDescriptor, SourceRead};
use std::sync::Arc;
use uniffi::async_runtime::{BoxFuture, CancellationToken, SendOutsideWasm, SyncOutsideWasm};

/// An observation of the real Rust work cancellation signal. It does not own a second job.
#[derive(uniffi::Object)]
pub struct MediaReadCancellation {
    pub(crate) inner: CancellationToken,
}

#[uniffi::export]
impl MediaReadCancellation {
    pub fn is_cancelled(&self) -> bool {
        self.inner.is_cancelled()
    }

    pub async fn cancelled(&self) {
        self.inner.cancelled().await
    }
}

/// One exclusively owned, immutable or version-checked source. All reads must drain
/// real I/O before resolving, including after cancellation. Each callback is <=256 KiB.
#[uniffi::export(foreign)]
pub trait MediaByteSource: SendOutsideWasm + SyncOutsideWasm {
    fn descriptor(&self) -> SourceDescriptor;
    fn read_at(
        &self,
        offset: u64,
        length: u32,
        cancellation: Arc<MediaReadCancellation>,
    ) -> BoxFuture<'_, Result<SourceRead, MediaError>>;
    fn renew(
        &self,
        cancellation: Arc<MediaReadCancellation>,
    ) -> BoxFuture<'_, Result<SourceDescriptor, MediaError>>;
    fn close(&self) -> BoxFuture<'_, Result<(), MediaError>>;
}

pub(crate) struct ForeignSource(pub Arc<dyn MediaByteSource>);

impl weft_media::MediaSource for ForeignSource {
    fn descriptor(&self) -> weft_media::SourceDescriptor {
        self.0.descriptor().into()
    }

    fn read_at(
        &self,
        offset: u64,
        length: usize,
        cancel: CancellationToken,
    ) -> BoxFuture<'_, weft_media::MediaResult<weft_media::SourceRead>> {
        Box::pin(async move {
            if length > weft_media::READ_BLOCK_BYTES {
                return Err(weft_media::MediaError::InvalidInput);
            }
            let read = self
                .0
                .read_at(
                    offset,
                    length as u32,
                    Arc::new(MediaReadCancellation { inner: cancel }),
                )
                .await
                .map_err(weft_media::MediaError::from)?;
            Ok(weft_media::SourceRead {
                source: read.source.into(),
                bytes: read.bytes.into(),
            })
        })
    }

    fn renew(
        &self,
        cancel: CancellationToken,
    ) -> BoxFuture<'_, weft_media::MediaResult<weft_media::SourceDescriptor>> {
        Box::pin(async move {
            self.0
                .renew(Arc::new(MediaReadCancellation { inner: cancel }))
                .await
                .map(Into::into)
                .map_err(Into::into)
        })
    }

    fn close(&self) -> BoxFuture<'_, weft_media::MediaResult<()>> {
        Box::pin(async move { self.0.close().await.map_err(Into::into) })
    }
}
