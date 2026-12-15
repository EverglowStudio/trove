//! Visible directory outputs owned by the existing Library worker.
pub(super) mod control;
mod output;
pub(super) mod reconcile;
mod rows;
#[cfg(test)]
mod tests;
pub(super) mod window;

use super::{LibraryEntry, LibraryError, LibraryMediaInfo, TroveLibrary};
use std::sync::Arc;

// Leave a slot for the foreground viewer.
const MAX_ROWS: usize = super::LIBRARY_MAX_MEDIA - 1;

#[derive(Clone, Copy, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum LibraryThumbnailPhase {
    Pending,
    Preparing,
    Ready,
    Yielded,
    Failed,
}

#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct LibraryThumbnailRow {
    pub source: LibraryEntry,
    pub phase: LibraryThumbnailPhase,
    pub error: Option<LibraryError>,
}

#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct LibraryThumbnailsView {
    /// Number of visible rows admitted, in directory order.
    pub max_rows: u32,
    pub visible_epoch: u64,
    pub page_revision: u64,
    pub validation_pending: bool,
    pub closing: bool,
    pub rows: Vec<LibraryThumbnailRow>,
}

#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct LibraryThumbnailsCloseReport {
    pub first_error: Option<LibraryError>,
    pub cleanup_errors: Vec<LibraryError>,
    pub operation_settled: bool,
    pub media_drained: bool,
}

#[derive(uniffi::Object)]
pub struct TroveLibraryThumbnail {
    pub(super) inner: Arc<output::Output>,
}

#[uniffi::export]
impl TroveLibrary {
    /// Install at most four complete rows from the current settled directory page.
    /// Empty input synchronously seals the old outputs, regardless of page revision.
    pub fn set_visible_thumbnails(
        &self,
        expected_page_revision: u64,
        entries: Vec<LibraryEntry>,
    ) -> std::result::Result<u64, LibraryError> {
        self.inner
            .set_visible_thumbnails(expected_page_revision, entries)
    }

    /// Return the same shared wrapper for an already Ready output; never starts work.
    pub fn thumbnail(
        &self,
        visible_epoch: u64,
        index: u32,
    ) -> std::result::Result<Arc<TroveLibraryThumbnail>, LibraryError> {
        self.inner.thumbnail(visible_epoch, index)
    }

    /// Observe the current owned window shutdown. Observer drop does not cancel it.
    pub async fn close_thumbnails(&self) -> LibraryThumbnailsCloseReport {
        self.inner.close_thumbnails().await
    }
}

#[uniffi::export]
impl TroveLibraryThumbnail {
    pub fn media(&self) -> Arc<crate::TroveMediaSession> {
        self.inner.media.session.clone()
    }
    pub fn info(&self) -> LibraryMediaInfo {
        self.inner.media.info.clone()
    }
    /// Call with the image-work guard immediately before assigning/drawing pixels.
    pub fn ensure_current(&self, visible_epoch: u64) -> std::result::Result<(), LibraryError> {
        self.inner.ensure_current(visible_epoch)
    }
    pub fn begin_close(&self) {
        self.inner.begin_close();
    }
    /// First-error projection; media().close() retains the complete media report.
    pub async fn close(&self) -> std::result::Result<(), LibraryError> {
        self.begin_close();
        super::error::project_media_close(self.inner.media.close().await)
    }
}
