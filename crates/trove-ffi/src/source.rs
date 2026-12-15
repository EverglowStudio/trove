use crate::{MediaError, SourceDescriptor, SourceRead};
use rust_runtime::{BoxFuture, CancellationToken, SendOutsideWasm, SyncOutsideWasm};
use std::sync::{Arc, OnceLock, Weak};
use tokio::sync::Mutex;
use weft_media::{MediaResult, MediaSession};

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

pub(crate) struct ForeignSource {
    callback: Arc<dyn MediaByteSource>,
    owner: OnceLock<Weak<MediaSession>>,
    renewal: Mutex<()>,
}

impl ForeignSource {
    pub fn open(callback: Arc<dyn MediaByteSource>) -> MediaResult<Arc<MediaSession>> {
        let adapter = Arc::new(Self {
            callback,
            owner: OnceLock::new(),
            renewal: Mutex::new(()),
        });
        let media = MediaSession::open(adapter.clone())?;
        adapter
            .owner
            .set(Arc::downgrade(&media))
            .map_err(|_| weft_media::MediaError::Worker)?;
        Ok(media)
    }

    fn owner(&self) -> MediaResult<Arc<MediaSession>> {
        self.owner
            .get()
            .and_then(Weak::upgrade)
            .ok_or(weft_media::MediaError::Closed)
    }

    async fn read(
        &self,
        offset: u64,
        length: usize,
        cancel: CancellationToken,
    ) -> MediaResult<weft_media::SourceRead> {
        use weft_media::MediaError;
        if length > weft_media::READ_BLOCK_BYTES {
            return Err(MediaError::InvalidInput);
        }
        let before = self.owner()?.snapshot();
        for attempt in 0..2 {
            if cancel.is_cancelled() {
                return Err(MediaError::Cancelled);
            }
            let token = Arc::new(MediaReadCancellation {
                inner: cancel.clone(),
            });
            match self.callback.read_at(offset, length as u32, token).await? {
                SourceRead::Data { source, bytes } => {
                    return Ok(weft_media::SourceRead {
                        source: source.into(),
                        bytes: bytes.into(),
                    });
                }
                SourceRead::Expired => {}
            }
            if attempt != 0
                || !matches!(
                    before.source.channel,
                    weft_media::ReadChannel::Renewable { .. }
                )
            {
                return Err(MediaError::Io);
            }
            // A late expiry from a sibling range shares the renewal already
            // accepted by this session. The media owner validates the descriptor,
            // retains the renewal lease, and cancels it on seek or close.
            let _guard = self.renewal.lock().await;
            if cancel.is_cancelled() {
                return Err(MediaError::Cancelled);
            }
            let session = self.owner()?;
            let current = session.snapshot();
            if current.generation != before.generation {
                return Err(MediaError::Stale);
            }
            if current.source_renewals == before.source_renewals {
                session.renew_source().await?;
            }
        }
        Err(MediaError::Io)
    }
}

impl weft_media::MediaSource for ForeignSource {
    fn descriptor(&self) -> weft_media::SourceDescriptor {
        self.callback.descriptor().into()
    }

    fn read_at(
        &self,
        offset: u64,
        length: usize,
        cancel: CancellationToken,
    ) -> BoxFuture<'_, weft_media::MediaResult<weft_media::SourceRead>> {
        Box::pin(self.read(offset, length, cancel))
    }

    fn renew(
        &self,
        cancel: CancellationToken,
    ) -> BoxFuture<'_, weft_media::MediaResult<weft_media::SourceDescriptor>> {
        Box::pin(async move {
            self.callback
                .renew(Arc::new(MediaReadCancellation { inner: cancel }))
                .await
                .map(Into::into)
                .map_err(Into::into)
        })
    }

    fn close(&self) -> BoxFuture<'_, weft_media::MediaResult<()>> {
        Box::pin(async move { self.callback.close().await.map_err(Into::into) })
    }
}
