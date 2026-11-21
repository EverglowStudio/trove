//! Local ZIP access for `stash_import::gallery::archive`.
//!
//! The caller owns exact/digest matching, declared and actual member paths,
//! source identity, and selection scope. Indexing does not read every image.
//! Read only selected exact matches or explicitly admitted same-archive,
//! same-size digest candidates. `PageId::entry` is an execution locator only.
//!
use super::super::{Failure, Result};
use std::{path::PathBuf, sync::Arc};
use weft_archive::{ArchiveFormat, ArchiveSession, MAX_INDEX_PAGE, PageInfo};
use weft_media::{LocalFileSource, MediaSession, MediaSource, WorkPriority};

/// Owns one pinned ZIP session and its naturally ordered metadata index.
pub struct Archive {
    // The public Weft open task returns Arc<ArchiveSession>.
    session: Arc<ArchiveSession>,
    pages: Vec<PageInfo>,
}

/// Open an explicitly identified local ZIP and enumerate bounded index pages.
/// Every initialization failure drains the source/session it acquired.
pub async fn open(path: PathBuf) -> Result<Archive> {
    let source = tokio::task::spawn_blocking(move || LocalFileSource::open(path))
        .await
        .map_err(|_| Failure("gallery_archive_source_worker"))?
        .map_err(|_| Failure("gallery_archive_source_open"))?;
    let source = Arc::new(source);
    let media = match MediaSession::open(source.clone()) {
        Ok(media) => media,
        Err(_) => {
            let cleanup = source
                .close()
                .await
                .map_err(|_| Failure("gallery_archive_close"));
            return after_close(Err(Failure("gallery_archive_media_open")), cleanup);
        }
    };
    let opening = match ArchiveSession::open(media.clone(), ArchiveFormat::Zip) {
        Ok(task) => task.wait().await,
        Err(error) => Err(error),
    };
    let session = match opening {
        Ok(session) => session,
        Err(_) => {
            // Includes synchronous admission failures and failed open.wait().
            // Media close is idempotent when the archive worker already closed it.
            let cleanup = match media.close().await {
                Ok(report)
                    if report.first_error.is_none()
                        && report.cleanup_errors.is_empty()
                        && report.omitted_cleanup_errors == 0 =>
                {
                    Ok(())
                }
                _ => Err(Failure("gallery_archive_close")),
            };
            return after_close(Err(Failure("gallery_archive_open")), cleanup);
        }
    };

    let indexed = (|| -> Result<Vec<PageInfo>> {
        let mut pages = Vec::new();
        let mut cursor = None;
        loop {
            let batch = session
                .index_page(cursor, MAX_INDEX_PAGE)
                .map_err(|_| Failure("gallery_archive_index"))?;
            pages.extend(batch.pages);
            cursor = batch.next;
            if cursor.is_none() {
                return Ok(pages);
            }
        }
    })();
    match indexed {
        Ok(pages) => Ok(Archive { session, pages }),
        Err(error) => {
            let cleanup = session
                .close()
                .await
                .map_err(|_| Failure("gallery_archive_close"));
            after_close(Err(error), cleanup)
        }
    }
}

impl Archive {
    /// Original full names, exact sizes and availability, in Weft natural order.
    /// Unselected oversized/unavailable pages do not fail indexing.
    pub fn pages(&self) -> &[PageInfo] {
        &self.pages
    }

    /// Copy one explicitly selected page's encoded bytes, bounded by Weft.
    /// A PageInfo must come from this open session's index. The caller performs
    /// full source MD5 verification and retains both declared and actual paths.
    /// No PageBuffer or page source escapes this method, including on failure.
    pub async fn read(&self, page: &PageInfo) -> Result<Vec<u8>> {
        let result = async {
            if !self.pages.iter().any(|indexed| indexed == page) {
                return Err(Failure("gallery_archive_page_identity"));
            }
            let buffer = self
                .session
                .read_page(page.id.clone(), WorkPriority::Visible)
                .map_err(|_| Failure("gallery_archive_read"))?
                .wait()
                .await
                .map_err(|_| Failure("gallery_archive_read"))?;
            let bytes = buffer
                .bytes()
                .map_err(|_| Failure("gallery_archive_read"))?
                .to_vec();
            // Recheck the generation after copying, as the page source does.
            buffer
                .bytes()
                .map_err(|_| Failure("gallery_archive_read"))?;
            drop(buffer);
            if bytes.len() as u64 != page.encoded_size {
                return Err(Failure("gallery_archive_page_size"));
            }
            Ok(bytes)
        }
        .await;
        match result {
            Ok(bytes) => Ok(bytes),
            Err(error) => {
                // The inner future has already dropped every page handle.
                let cleanup = self
                    .session
                    .close()
                    .await
                    .map_err(|_| Failure("gallery_archive_close"));
                after_close(Err(error), cleanup)
            }
        }
    }

    /// Drain the archive, its cache and the underlying media/file source.
    /// The caller must await this after its own matching/import failures too.
    pub async fn close(self) -> Result<()> {
        self.session
            .close()
            .await
            .map_err(|_| Failure("gallery_archive_close"))
    }
}

fn after_close<T>(result: Result<T>, cleanup: Result<()>) -> Result<T> {
    match (result, cleanup) {
        (result, Ok(())) => result,
        (Ok(_), Err(error)) => Err(error),
        // The surrounding Failure type only carries a fixed category. Keep a
        // distinct combined category rather than masking either failure.
        (Err(_), Err(_)) => Err(Failure("gallery_archive_operation_and_close")),
    }
}
