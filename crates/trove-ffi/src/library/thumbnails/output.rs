use super::rows::{Result, same_source};
use crate::library::{
    LibraryEntry, LibraryError, LibraryThumbnailPhase,
    runtime::{Media, Shared},
};
use std::sync::{Arc, Mutex, Weak};
use weft_core::items::ItemFile;

pub(in crate::library) struct Output {
    pub media: Arc<Media>,
    pub parent: Weak<Shared>,
    pub row: u64,
    pub navigation: u64,
    pub source: LibraryEntry,
    pub published_item: String,
    pub published_file: ItemFile,
    pub sealed: Mutex<Option<LibraryError>>,
}

impl Output {
    pub fn seal(&self, reason: LibraryError) {
        self.sealed
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get_or_insert(reason);
        self.media.begin_close();
    }

    pub fn begin_close(&self) {
        self.seal(LibraryError::Closed);
        if let Some(parent) = self.parent.upgrade() {
            parent.wake.notify_one();
        }
    }

    pub fn ensure_current(&self, epoch: u64) -> Result<()> {
        let parent = self.parent.upgrade().ok_or(LibraryError::Closed)?;
        let state = parent.lock();
        state.ensure_open()?;
        if let Some(error) = *self.sealed.lock().unwrap_or_else(|e| e.into_inner()) {
            return Err(error);
        }
        if state.directory().navigation_epoch != self.navigation
            || state.thumbnails.state().epoch != epoch
        {
            return Err(LibraryError::Cancelled);
        }
        let row = state
            .thumbnails
            .state()
            .rows
            .iter()
            .find(|row| row.id == self.row)
            .ok_or(LibraryError::Cancelled)?;
        if !same_source(&row.source, &self.source) {
            return Err(LibraryError::VersionChanged);
        }
        if state.directory().pending || state.directory().page.loading {
            return Err(LibraryError::NotReady);
        }
        if row.phase != LibraryThumbnailPhase::Ready
            || state
                .thumbnails
                .outputs
                .get(&self.row)
                .is_none_or(|output| !std::ptr::eq(output.inner.as_ref(), self))
        {
            return Err(row.error.unwrap_or(LibraryError::Cancelled));
        }
        if matches!(
            self.media.session.inner.snapshot().phase,
            weft_media::MediaPhase::Closing | weft_media::MediaPhase::Closed
        ) {
            return Err(LibraryError::Closed);
        }
        Ok(())
    }
}
