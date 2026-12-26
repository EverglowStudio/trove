//! Per-playback overlays, shared by rendering, playback controls and offline export.
use super::{Entry, TroveMediaBrowser, TroveOnlinePlayback};
use crate::LibraryError;
use std::{sync::Arc, time::Duration};
use tokio::sync::Mutex;
use trove_media_library::{
    Episode,
    timeline::{Filter, Timeline},
};

pub(super) struct Tracks {
    pub subtitle: Option<Arc<Vec<u8>>>,
    pub timeline: Mutex<Timeline>,
}

impl Tracks {
    pub(super) async fn load(entry: &Entry, clip: &str) -> Result<Self, LibraryError> {
        let episode = match entry {
            Entry::Collection(_) => return Err(LibraryError::InvalidInput),
            Entry::Catalog(episode) => Some(episode),
            Entry::File(file) => file.episode(),
            Entry::Saved { .. } => None,
        };
        let mut timeline = Timeline::new(clip).map_err(|_| LibraryError::InvalidInput)?;
        let mut subtitle = None;
        if let Some(episode) = episode {
            // Missing or slow sidecars must not prevent video playback.
            let limit = Duration::from_millis(500);
            let (text, track) = tokio::join!(
                tokio::time::timeout(limit, episode.subtitle()),
                tokio::time::timeout(limit, episode.sidecar(clip)),
            );
            if let Ok(Ok(Some(body))) = text
                && !body.is_empty()
            {
                subtitle = Some(Arc::new(body.into_bytes()));
            }
            if let Ok(Ok(Some(track))) = track {
                timeline
                    .set_track(track, 0)
                    .map_err(|_| LibraryError::Integrity)?;
            }
        }
        Ok(Self {
            subtitle,
            timeline: Mutex::new(timeline),
        })
    }

    #[cfg(target_vendor = "apple")]
    pub(super) async fn xml(&self) -> Result<Option<String>, LibraryError> {
        let timeline = self.timeline.lock().await;
        if timeline
            .visible(timeline.clip_id(), 0, u64::MAX)
            .map_err(|_| LibraryError::Integrity)?
            .next()
            .is_none()
        {
            return Ok(None);
        }
        timeline
            .to_xml()
            .map(Some)
            .map_err(|_| LibraryError::Integrity)
    }
}

#[cfg_attr(feature = "native-file-bindings", derive(uniffi::Object))]
pub struct TroveCommentMatch {
    clip: String,
    episode: Episode,
}

#[cfg_attr(feature = "native-file-bindings", uniffi::export)]
impl TroveCommentMatch {
    pub fn title(&self) -> String {
        self.episode.title.clone()
    }
}

#[cfg_attr(feature = "native-file-bindings", uniffi::export)]
impl TroveMediaBrowser {
    /// The UI shows the title and destinations before requesting a cross-source match.
    /// A timeout, partial catalog or ambiguous edition leaves that track unselected.
    pub async fn match_comments(
        &self,
        providers: Vec<String>,
        title: String,
        playback: Arc<TroveOnlinePlayback>,
    ) -> Result<u32, LibraryError> {
        use futures::{StreamExt, stream};
        if !Arc::ptr_eq(&self.library, &playback.library)
            || title.trim().is_empty()
            || title.len() > 1024
            || providers.len() > trove_media_library::timeline::MAX_TRACKS
        {
            return Err(LibraryError::InvalidInput);
        }
        let Entry::Catalog(selected) = playback.entry.as_ref() else {
            return Ok(0);
        };
        let sources = {
            let b = self.lock();
            let mut all = std::collections::BTreeMap::new();
            for id in providers {
                let plugin = b.installed.get(&id).ok_or(LibraryError::NotFound)?;
                if !plugin
                    .info
                    .capabilities
                    .iter()
                    .any(|c| c == "lookupDanmaku")
                {
                    return Err(LibraryError::PermissionDenied);
                }
                all.insert(id, plugin.source.clone());
            }
            all
        };
        let lookup = |source: Arc<trove_media_library::Source>| {
            let clip = playback.clip_id();
            let title = &title;
            async move {
                let page = source.catalog(title, None).await.ok()?;
                if page.cursor.is_some() {
                    return None;
                }
                let mut matches = page.items.into_iter().filter(|e| selected.same_timeline(e));
                let one = matches.next()?;
                if matches.next().is_some() {
                    return None;
                }
                let track = one.comments(&clip).await.ok()?;
                Some((source, track))
            }
        };
        let mut jobs = stream::iter(sources.into_values())
            .map(lookup)
            .buffer_unordered(3);
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        let mut added = 0;
        while let Ok(Some(result)) = tokio::time::timeout_at(deadline, jobs.next()).await {
            let Some((source, track)) = result else {
                continue;
            };
            let mut timeline = playback.tracks.timeline.lock().await;
            if source.is_active() && timeline.add_match(track).unwrap_or(false) {
                added += 1;
            }
        }
        Ok(added)
    }

    /// An explicit selection is required across namespaces. Two providers can
    /// legitimately use identical episode numbers for unrelated works.
    pub async fn comment_matches(
        &self,
        id: String,
        title: String,
        playback: Arc<TroveOnlinePlayback>,
    ) -> Result<Vec<Arc<TroveCommentMatch>>, LibraryError> {
        if !Arc::ptr_eq(&self.library, &playback.library) || title.trim().is_empty() {
            return Err(LibraryError::InvalidInput);
        }
        let source = {
            let b = self.lock();
            let plugin = b.installed.get(&id).ok_or(LibraryError::NotFound)?;
            if !plugin
                .info
                .capabilities
                .iter()
                .any(|c| c == "lookupDanmaku")
            {
                return Err(LibraryError::Unsupported);
            }
            plugin.source.clone()
        };
        let page = source.catalog(&title, None).await?;
        Ok(page
            .items
            .into_iter()
            .map(|episode| {
                Arc::new(TroveCommentMatch {
                    clip: playback.clip_id(),
                    episode,
                })
            })
            .collect())
    }
}

#[cfg_attr(feature = "native-file-bindings", uniffi::export)]
impl TroveOnlinePlayback {
    pub async fn merge_comments(
        &self,
        selected: Arc<TroveCommentMatch>,
        offset_ms: i64,
    ) -> Result<(), LibraryError> {
        if selected.clip != self.progress.clip_id {
            return Err(LibraryError::VersionChanged);
        }
        let offset = offset_ms
            .checked_mul(1000)
            .ok_or(LibraryError::InvalidInput)?;
        let track = selected.episode.comments(&selected.clip).await?;
        self.tracks
            .timeline
            .lock()
            .await
            .set_track(track, offset)
            .map_err(|_| LibraryError::InvalidInput)
    }

    pub async fn filter_comments(
        &self,
        blocked_words: Vec<String>,
        hidden: bool,
    ) -> Result<(), LibraryError> {
        let filter = Filter {
            blocked_words,
            hidden_modes: if hidden { (1..=6).collect() } else { vec![] },
            ..Default::default()
        };
        self.tracks
            .timeline
            .lock()
            .await
            .set_filter(filter)
            .map_err(|_| LibraryError::InvalidInput)
    }

    pub async fn offset_sidecar(&self, offset_ms: i64) -> Result<(), LibraryError> {
        let offset = offset_ms
            .checked_mul(1000)
            .ok_or(LibraryError::InvalidInput)?;
        self.tracks
            .timeline
            .lock()
            .await
            .set_offset("sidecar", offset)
            .map_err(|_| LibraryError::InvalidInput)
    }

    pub async fn comment_count(&self) -> Result<u32, LibraryError> {
        let timeline = self.tracks.timeline.lock().await;
        let count = timeline
            .visible(&self.progress.clip_id, 0, u64::MAX)
            .map_err(|_| LibraryError::Integrity)?
            .count();
        Ok(count as u32)
    }

    pub fn has_subtitle(&self) -> bool {
        self.tracks.subtitle.is_some()
    }
}
