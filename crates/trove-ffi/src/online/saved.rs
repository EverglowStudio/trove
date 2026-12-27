//! A filed episode pins a revision on the selected library. A paired file
//! stays on the peer and opens through its existing authenticated reader.
use super::{Entry, TroveMediaBrowser, TroveOnlinePlayback, tracks::Tracks};
use crate::{LibraryError, LibraryMediaOpenTarget, TroveLibrary};
use std::sync::Arc;
use trove_core::library::media::{MediaFile, MediaFileRole, PlaybackStart};
use trove_media_library::timeline::{MAX_OFFLINE_BYTES, Timeline};

fn target(row: &MediaFile) -> LibraryMediaOpenTarget {
    LibraryMediaOpenTarget {
        item_id: row.item_id.clone(),
        entry_id: String::new(),
        display_name: row.title.clone(),
        expected_hash: row.file.hash.clone(),
        expected_size: row.file.size,
        media_type: row.file.media_type.clone(),
    }
}

async fn read(
    library: &TroveLibrary,
    row: &MediaFile,
    limit: usize,
) -> Result<Vec<u8>, LibraryError> {
    let size = row.file.size;
    if size == 0 || size > limit as u64 {
        return Err(LibraryError::Integrity);
    }
    if library.is_remote_media() {
        let opened = library.open_media_target(target(row)).await?;
        let bytes = async {
            let session = opened.media();
            let generation = session.snapshot().generation;
            let mut out = vec![0u8; size as usize];
            let mut offset = 0;
            while offset < size as usize {
                let length = (size as usize - offset).min(256 * 1024);
                let buffer = session
                    .inner
                    .read_at(
                        generation,
                        offset as u64,
                        length,
                        weft_media::WorkPriority::Visible,
                    )?
                    .wait()
                    .await?;
                let bytes = buffer.bytes()?;
                let copied = bytes.len();
                if copied == 0 || copied > length {
                    return Err(LibraryError::Integrity);
                }
                out[offset..offset + copied].copy_from_slice(bytes);
                offset += copied;
            }
            Ok(out)
        }
        .await;
        opened.close().await?;
        return bytes;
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
    let files = library
        .core_library()
        .0
        .media()
        .offline_tracks(clip)
        .await?;
    let mut subtitle = None;
    let mut timeline = Timeline::new(clip).map_err(|_| LibraryError::Integrity)?;
    for role in [MediaFileRole::Subtitle, MediaFileRole::Timeline] {
        let mut local = files
            .iter()
            .filter(|f| (library.is_remote_media() || f.local_ready) && f.role == role);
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
    Ok(Tracks::new(subtitle, timeline))
}

#[cfg_attr(feature = "apple-bindings", uniffi::export)]
impl TroveMediaBrowser {
    pub fn subscriptions(&self) -> Arc<super::TroveSubscriptions> {
        self.subscriptions.clone()
    }

    pub async fn continue_offline(&self) -> Result<(), LibraryError> {
        self.local_page(false).await
    }

    pub async fn downloads(&self) -> Result<(), LibraryError> {
        self.local_page(true).await
    }

    /// Open an existing pairing in this workspace. No account, endpoint or
    /// new trust decision can be supplied by a media source or a script.
    pub async fn paired_files(&self, pairing_id: String, all: bool) -> Result<(), LibraryError> {
        let ticket = self.lock().begin()?;
        let peer = self.paired_library(pairing_id).await?;
        self.list_saved(ticket, peer, String::new(), all).await
    }
}

impl TroveMediaBrowser {
    pub(super) async fn paired_library(
        &self,
        pairing_id: String,
    ) -> Result<Arc<TroveLibrary>, LibraryError> {
        if self.library.is_remote_media() || self.library.is_closed() {
            return Err(LibraryError::Unsupported);
        }
        let peer = {
            let _guard = self.authority.enter().await?;
            let mut peers = self.peers.lock().await;
            if let Some(peer) = peers.get(&pairing_id) {
                peer.clone()
            } else {
                if peers.len() >= 8 {
                    return Err(LibraryError::Busy);
                }
                let host = self
                    .library
                    .native_host()
                    .ok_or(LibraryError::Unsupported)?;
                let peer = TroveLibrary::from_host(
                    host,
                    self.library.workspace_id().into(),
                    crate::LibraryLocation::Pair {
                        pairing_id: pairing_id.clone(),
                    },
                )
                .await?;
                peers.insert(pairing_id, peer.clone());
                peer
            }
        };
        Ok(peer)
    }

    async fn local_page(&self, all: bool) -> Result<(), LibraryError> {
        if cfg!(target_os = "tvos") || self.library.is_remote_media() {
            return Err(LibraryError::Unsupported);
        }
        let ticket = self.lock().begin()?;
        self.list_saved(ticket, self.library.clone(), String::new(), all)
            .await
    }

    pub(super) async fn list_saved(
        &self,
        ticket: u64,
        origin: Arc<TroveLibrary>,
        after: String,
        all: bool,
    ) -> Result<(), LibraryError> {
        let owner = self.clone();
        super::catalog_task(move || async move {
            let _guard = owner.authority.enter().await?;
            owner.lock().check(ticket)?;
            origin.verify_pairing_live().await?;
            let library = origin.core_library().0;
            let media = library.media();
            if !origin.is_remote_media() {
                media.initialize().await?;
            }
            let (clips, next) = if all {
                media.filed_clips(after).await?
            } else {
                let page = media.continue_page(after).await?;
                (page.rows.into_iter().map(|r| r.clip).collect(), page.next)
            };
            let mut entries = Vec::new();
            for clip in clips {
                owner.lock().check(ticket)?;
                origin.verify_pairing_live().await?;
                for file in media.clip_files(&clip.clip_id).await? {
                    if (!origin.is_remote_media() && !file.local_ready)
                        || file.role != MediaFileRole::Primary
                    {
                        continue;
                    }
                    entries.push(Arc::new(Entry::Saved {
                        clip: clip.clip_id.clone(),
                        target: target(&file),
                        origin: origin.clone(),
                    }));
                }
            }
            origin.verify_pairing_live().await?;
            let mut b = owner.lock();
            b.check(ticket)?;
            b.clear();
            b.entries = entries;
            b.cursor = next;
            b.show_all_downloads = all;
            b.saved_origin = Some(origin);
            b.publish(&owner.tx);
            Ok(())
        })
        .await
    }

    pub(super) async fn play_saved(
        &self,
        ticket: u64,
        entry: Arc<Entry>,
        device: &str,
    ) -> Result<Arc<TroveOnlinePlayback>, LibraryError> {
        let Entry::Saved {
            clip,
            target,
            origin,
        } = entry.as_ref()
        else {
            return Err(LibraryError::InvalidInput);
        };
        let _admission = self.authority.enter().await?;
        origin.verify_pairing_live().await?;
        let local = origin.open_media_target(target.clone()).await?;
        let result = async {
            let tracks = tracks(origin, clip).await?;
            self.lock().check(ticket)?;
            origin.verify_pairing_live().await?;
            let progress = origin
                .core_library()
                .0
                .media()
                .start(clip, device, PlaybackStart::Resume)
                .await?;
            let tracks = Arc::new(tracks);
            self.track(ticket, &local.media().inner, &tracks)?;
            Ok(Arc::new(TroveOnlinePlayback {
                authority: self.authority.clone(),
                entry: entry.clone(),
                comment_scope: super::Installations::comment_scope(
                    &progress.clip_id,
                    &local.media().inner.snapshot().source.identity,
                ),
                library: origin.clone(),
                media: local.media(),
                work: None,
                progress,
                tracks,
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
