//! Product consumption of archive reader. Navigation, indexing and page leases stay in Rust.
pub mod types;
pub use types::*;

use crate::{BudgetUsage, TroveMediaSession};
use futures::StreamExt;
use std::sync::Arc;
use uniffi::async_runtime::BoxStream;
use weft_archive as archive;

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
        limit: u32,
    ) -> Result<ComicIndexPage, ComicError> {
        Ok(self
            .inner
            .index_page(cursor.map(Into::into), limit as usize)?
            .into())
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

    pub fn set_strip_window(&self, first: u32, count: u32) -> Result<ComicReaderState, ComicError> {
        Ok(self.inner.set_strip_window(first, count as usize)?.into())
    }

    /// No encoded bytes or pixels cross FFI. The page source retains its archive reader lease.
    pub async fn open_page(&self, rank: u32) -> Result<Arc<TroveComicPage>, ComicError> {
        let info = self.inner.page_info(rank)?;
        let buffer = self
            .inner
            .read_page(info.id, weft_media::WorkPriority::Visible)?
            .wait()
            .await?;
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
