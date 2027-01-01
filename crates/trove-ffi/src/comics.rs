//! Product consumption of archive reader. Navigation, indexing and page leases stay in Rust.
pub mod types;
pub use types::*;

use crate::{BudgetUsage, TroveMediaSession};
use futures::StreamExt;
use rust_runtime::{BoxFuture, BoxStream};
use std::sync::Arc;
use weft_archive as archive;
use weft_media::{CancellationToken, MediaResult, MediaSource};

#[derive(uniffi::Object)]
pub struct TroveComicSession {
    inner: Arc<archive::ArchiveSession>,
}

#[uniffi::export]
impl TroveComicSession {
    /// Takes ownership of the source-only media lifetime after admission.
    #[uniffi::constructor]
    pub async fn open(
        media: Arc<TroveMediaSession>,
        format: ComicFormat,
    ) -> Result<Arc<Self>, ComicError> {
        Ok(Arc::new(Self {
            inner: archive::ArchiveSession::open(media.inner.clone(), format.into())?
                .wait()
                .await?,
        }))
    }

    pub fn info(&self) -> Result<ComicInfo, ComicError> {
        Ok(self.inner.info()?.into())
    }

    pub fn snapshot(&self) -> ComicReaderState {
        self.inner.reader_state().into()
    }

    pub fn states(&self) -> BoxStream<'static, Result<ComicReaderState, ComicError>> {
        Box::pin(self.inner.states().map(|state| Ok(state.into())))
    }

    pub fn index_page(
        &self,
        cursor: Option<ComicCursor>,
        limit: Option<u32>,
    ) -> Result<ComicIndexPage, ComicError> {
        let limit = limit.unwrap_or(8);
        let first = cursor.as_ref().map_or(0, |cursor| cursor.next);
        let previous = cursor
            .as_ref()
            .filter(|_| first != 0)
            .map(|cursor| ComicCursor {
                archive_key: cursor.archive_key.clone(),
                next: first.saturating_sub(limit),
            });
        let page = self
            .inner
            .index_page(cursor.map(Into::into), limit as usize)?;
        Ok(ComicIndexPage {
            first,
            previous,
            pages: page.pages.into_iter().map(Into::into).collect(),
            next: page.next.map(Into::into),
        })
    }

    pub fn page_info(&self, rank: u32) -> Result<ComicPageInfo, ComicError> {
        Ok(self.inner.page_info(rank)?.into())
    }

    pub fn set_layout(
        &self,
        mode: ComicMode,
        direction: ComicDirection,
    ) -> Result<ComicReaderState, ComicError> {
        Ok(self.inner.set_layout(mode.into(), direction.into())?.into())
    }

    pub fn go_to(&self, rank: u32) -> Result<ComicReaderState, ComicError> {
        Ok(self.inner.go_to(rank)?.into())
    }

    pub fn turn(&self, turn: ComicTurn) -> Result<ComicReaderState, ComicError> {
        Ok(self.inner.turn(turn.into())?.into())
    }

    /// Physical measurements can overscroll. Keep at most three visible page
    /// surfaces and let the archive reader invalidate old ranges and plan prefetch.
    pub fn measure_strip(
        &self,
        offset: f64,
        page_height: f64,
        viewport_height: f64,
    ) -> Result<ComicReaderState, ComicError> {
        if !offset.is_finite()
            || !page_height.is_finite()
            || page_height <= 0.0
            || !viewport_height.is_finite()
            || viewport_height <= 0.0
        {
            return Err(ComicError::InvalidInput);
        }
        let pages = self.inner.reader_state().page_count;
        let offset = offset.max(0.0);
        let first = ((offset / page_height).floor() as u32).min(pages.saturating_sub(1));
        let count = ((offset % page_height + viewport_height) / page_height).ceil() as u32;
        let count = count.clamp(1, 3).min(pages - first);
        Ok(self.inner.set_strip_window(first, count as usize)?.into())
    }

    /// No encoded bytes or pixels cross FFI. The page source retains its archive reader lease.
    pub async fn open_page(&self, rank: u32) -> Result<Arc<TroveComicPage>, ComicError> {
        let buffer = self.read_page(rank).await?;
        let info = buffer.info().clone().into();
        let cost = buffer.cost().clone().into();
        let generation = buffer.generation();
        let source = buffer.into_source()?;
        let media = weft_media::MediaSession::open(source).map_err(archive::ArchiveError::from)?;
        Ok(Arc::new(TroveComicPage {
            media: Arc::new(TroveMediaSession { inner: media }),
            info,
            cost,
            generation,
        }))
    }

    pub fn budget(&self) -> BudgetUsage {
        self.inner.budget().into()
    }

    /// Start to cancel archive work, then drain page/image owners before awaiting
    /// completion. archive reader keeps this pending until the actual retained leases drain.
    pub async fn close(&self) -> Result<(), ComicError> {
        self.inner.close().await.map_err(Into::into)
    }
}

#[derive(uniffi::Object)]
pub struct TroveComicPage {
    media: Arc<TroveMediaSession>,
    info: ComicPageInfo,
    cost: ComicReadCost,
    generation: u64,
}

#[uniffi::export]
impl TroveComicPage {
    pub fn media(&self) -> Arc<TroveMediaSession> {
        self.media.clone()
    }
    pub fn info(&self) -> ComicPageInfo {
        self.info.clone()
    }
    pub fn cost(&self) -> ComicReadCost {
        self.cost.clone()
    }
    pub fn generation(&self) -> u64 {
        self.generation
    }
}

impl TroveComicSession {
    async fn read_page(&self, rank: u32) -> archive::ArchiveResult<archive::PageBuffer> {
        let info = self.inner.page_info(rank)?;
        self.inner
            .read_page(info.id, weft_media::WorkPriority::Visible)?
            .wait()
            .await
    }
}

/// Unlike an interactive page, a cover owns the entire archive. Closing the
/// image must release the page lease before waiting for archive drain.
struct CoverSource {
    page: Arc<archive::ArchivePageSource>,
    comic: Arc<TroveComicSession>,
}

impl MediaSource for CoverSource {
    fn descriptor(&self) -> weft_media::SourceDescriptor {
        self.page.descriptor()
    }

    fn read_at(
        &self,
        offset: u64,
        length: usize,
        cancel: CancellationToken,
    ) -> BoxFuture<'_, MediaResult<weft_media::SourceRead>> {
        self.page.read_at(offset, length, cancel)
    }

    fn close(&self) -> BoxFuture<'_, MediaResult<()>> {
        Box::pin(async move {
            let page = self.page.close().await;
            let archive = self.comic.inner.close().await.map_err(|error| match error {
                archive::ArchiveError::Media(error) => error,
                _ => weft_media::MediaError::Worker,
            });
            page.and(archive)
        })
    }
}

#[uniffi::export]
impl TroveMediaSession {
    /// A thumbnail target has no trustworthy filename. Keep plain images on
    /// their original session and give the image decoder only page zero for comics.
    pub async fn open_thumbnail_image(self: Arc<Self>) -> Result<Arc<Self>, ComicError> {
        let result = self.clone().thumbnail_source().await;
        if result.is_err() {
            // Probe and archive admission can fail before an archive owns the source.
            let report = self
                .inner
                .close()
                .await
                .map_err(archive::ArchiveError::from)?;
            if let Some(error) = report.first_error {
                return Err(archive::ArchiveError::from(error).into());
            }
        }
        result
    }
}

impl TroveMediaSession {
    async fn thumbnail_source(self: Arc<Self>) -> Result<Arc<Self>, ComicError> {
        let Some(format) = crate::reader::comic_signature(&self.inner)
            .await
            .map_err(archive::ArchiveError::from)?
        else {
            return Ok(self);
        };
        let comic = TroveComicSession::open(self, format).await?;
        let result = comic.read_page(0).await.and_then(|buffer| {
            let source = CoverSource {
                page: buffer.into_source()?,
                comic: comic.clone(),
            };
            let inner = weft_media::MediaSession::open(Arc::new(source))?;
            Ok(Arc::new(Self { inner }))
        });
        if result.is_err() {
            comic.close().await?;
        }
        result.map_err(Into::into)
    }
}
