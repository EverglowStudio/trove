//! A local resume selection pins a verified file revision. The online resolver
//! and its account can both be unavailable.
use super::{Entry, TroveMediaBrowser, TroveOnlinePlayback, tracks::Tracks};
use crate::{LibraryError, LibraryMediaOpenTarget, TroveLibrary};
use std::sync::Arc;
use tokio::sync::Mutex;
use trove_core::library::media::{MediaFile, MediaFileRole, PlaybackStart};
use trove_media_library::timeline::{MAX_OFFLINE_BYTES, Timeline};

async fn read(
    library: &TroveLibrary,
    row: &MediaFile,
    limit: usize,
) -> Result<Vec<u8>, LibraryError> {
    let size = row.file.size;
    if size == 0 || size > limit as u64 {
        return Err(LibraryError::Integrity);
    }
    let host = library
        .native_host()
        .ok_or(LibraryError::Unsupported)?
        .files();
    let mut reader = host
        .files()
        .open_reader(&row.file.hash)
        .await
        .map_err(|_| LibraryError::NotReady)?;
    if reader.manifest().size != size {
        return Err(LibraryError::Integrity);
    }
    tokio::task::spawn_blocking(move || {
        let mut out = Vec::with_capacity(size as usize);
        while out.len() < size as usize {
            let bytes = reader
                .read_at(out.len() as u64, size)
                .map_err(|_| LibraryError::Integrity)?;
            if bytes.is_empty() {
                return Err(LibraryError::Integrity);
            }
            out.extend_from_slice(&bytes);
        }
        Ok(out)
    })
    .await
    .map_err(|_| LibraryError::Worker)?
}

async fn tracks(library: &TroveLibrary, clip: &str) -> Result<Tracks, LibraryError> {
    let files = library.core_library().0.media().clip_files(clip).await?;
    let mut subtitle = None;
    let mut timeline = Timeline::new(clip).map_err(|_| LibraryError::Integrity)?;
    for role in [MediaFileRole::Subtitle, MediaFileRole::Timeline] {
        let mut local = files.iter().filter(|f| f.local_ready && f.role == role);
        let Some(file) = local.next() else {
            continue;
        };
        // Never silently choose between multiple distinct revisions.
        if local.any(|other| other.file.hash != file.file.hash) {
            continue;
        }
        if role == MediaFileRole::Subtitle {
            if let Ok(bytes) = read(library, file, 8 << 20).await {
                subtitle = Some(Arc::new(bytes));
            }
        } else if let Ok(bytes) = read(library, file, MAX_OFFLINE_BYTES).await
            && let Ok(parsed) = Timeline::from_json(clip, &bytes)
        {
            timeline = parsed;
        }
    }
    Ok(Tracks {
        subtitle,
        timeline: Mutex::new(timeline),
    })
}

#[uniffi::export]
impl TroveMediaBrowser {
    pub fn subscriptions(&self) -> Arc<super::TroveSubscriptions> {
        self.subscriptions.clone()
    }

    pub async fn continue_offline(&self) -> Result<(), LibraryError> {
        self.list_saved(String::new(), false).await
    }

    pub async fn downloads(&self) -> Result<(), LibraryError> {
        self.list_saved(String::new(), true).await
    }
}

impl TroveMediaBrowser {
    pub(super) async fn list_saved(&self, after: String, all: bool) -> Result<(), LibraryError> {
        if cfg!(target_os = "tvos") || self.library.is_remote_media() {
            return Err(LibraryError::Unsupported);
        }
        let ticket = self.lock().begin()?;
        let library = self.library.core_library().0;
        let media = library.media();
        media.initialize().await?;
        let (clips, next) = if all {
            media.filed_clips(after).await?
        } else {
            let page = media.continue_page(after).await?;
            (page.rows.into_iter().map(|r| r.clip).collect(), page.next)
        };
        let mut entries = Vec::new();
        for clip in clips {
            self.lock().check(ticket)?;
            for file in media.clip_files(&clip.clip_id).await? {
                if !file.local_ready || file.role != MediaFileRole::Primary {
                    continue;
                }
                let target = LibraryMediaOpenTarget {
                    item_id: file.item_id,
                    entry_id: String::new(),
                    display_name: file.title,
                    expected_hash: file.file.hash,
                    expected_size: file.file.size,
                    media_type: file.file.media_type,
                };
                entries.push(Arc::new(Entry::Saved {
                    clip: clip.clip_id.clone(),
                    target,
                }));
            }
        }
        let mut b = self.lock();
        b.check(ticket)?;
        b.clear();
        b.entries = entries;
        b.cursor = next;
        b.show_all_downloads = all;
        b.publish(&self.tx);
        Ok(())
    }

    pub(super) async fn play_saved(
        &self,
        ticket: u64,
        entry: Arc<Entry>,
        device: &str,
    ) -> Result<Arc<TroveOnlinePlayback>, LibraryError> {
        let Entry::Saved { clip, target } = entry.as_ref() else {
            return Err(LibraryError::InvalidInput);
        };
        let local = self.library.open_media_target(target.clone()).await?;
        let result = async {
            let tracks = tracks(&self.library, clip).await?;
            self.lock().check(ticket)?;
            let _admission = self.authority.enter().await?;
            let progress = self
                .library
                .core_library()
                .0
                .media()
                .start(clip, device, PlaybackStart::Resume)
                .await?;
            self.track(ticket, &local.media().inner)?;
            Ok(Arc::new(TroveOnlinePlayback {
                authority: self.authority.clone(),
                entry: entry.clone(),
                library: self.library.clone(),
                media: local.media(),
                work: None,
                progress,
                tracks: Arc::new(tracks),
                _local: Some(local.clone()),
            }))
        }
        .await;
        if result.is_err() {
            let _ = local.close().await;
        }
        result
    }
}
