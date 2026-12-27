//! Per-playback overlays, shared by rendering, playback controls and offline export.
use super::{Entry, TroveMediaBrowser, TroveOnlinePlayback};
use crate::LibraryError;
use futures::StreamExt;
use std::{
    sync::{Arc, Weak},
    time::Duration,
};
use tokio::sync::Mutex;
use trove_media_library::{
    CancellationToken, Episode,
    timeline::{Filter, Timeline},
};
use weft_media::MediaPhase;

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

#[cfg_attr(feature = "apple-bindings", derive(uniffi::Object))]
pub struct TroveCommentMatch {
    playback: Weak<super::TroveMediaSession>,
    source: Weak<trove_media_library::Source>,
    episode: Episode,
}

#[cfg_attr(feature = "apple-bindings", uniffi::export)]
impl TroveCommentMatch {
    pub fn title(&self) -> String {
        self.episode.title.clone()
    }
}

fn closed(phase: MediaPhase) -> bool {
    matches!(
        phase,
        MediaPhase::Closing | MediaPhase::Closed | MediaPhase::Failed | MediaPhase::Unsupported
    )
}

impl TroveOnlinePlayback {
    fn check_comments(&self) -> Result<(), LibraryError> {
        if closed(self.media.inner.snapshot().phase) {
            return Err(LibraryError::Closed);
        }
        Ok(())
    }

    // A stream can close while the provider remains installed. Cancel its
    // operation, then wait for the interpreter and transport to relinquish
    // their leases before returning to Apple.
    async fn comment_request<T>(
        &self,
        budget: Duration,
        start: impl FnOnce(CancellationToken) -> T,
    ) -> Result<T::Output, LibraryError>
    where
        T: Future,
    {
        self.check_comments()?;
        let mut states = self.media.inner.states();
        let closing = async move {
            while let Some(state) = states.next().await {
                if closed(state.phase) {
                    break;
                }
            }
        };
        let stop = CancellationToken::new();
        let _cancel = stop.clone().drop_guard();
        let work = start(stop.clone());
        tokio::pin!(work);
        let result = tokio::select! {
            biased;
            _ = closing => {
                stop.cancel();
                let _ = work.await;
                return Err(LibraryError::Closed);
            }
            _ = tokio::time::sleep(budget) => {
                stop.cancel();
                work.await
            }
            result = &mut work => result
        };
        self.check_comments()?;
        Ok(result)
    }
}

#[cfg_attr(feature = "apple-bindings", uniffi::export)]
impl TroveMediaBrowser {
    /// The UI shows the title and destinations before requesting a cross-source match.
    /// A timeout, partial catalog or ambiguous edition leaves that track unselected.
    pub async fn match_comments(
        &self,
        providers: Vec<String>,
        title: String,
        playback: Arc<TroveOnlinePlayback>,
    ) -> Result<u32, LibraryError> {
        use futures::stream;
        if !Arc::ptr_eq(&self.authority, &playback.authority)
            || !Arc::ptr_eq(&self.library, &playback.library)
            || title.trim().is_empty()
            || title.len() > 1024
            || providers.len() > trove_media_library::timeline::MAX_TRACKS
        {
            return Err(LibraryError::InvalidInput);
        }
        playback.check_comments()?;
        let Entry::Catalog(selected) = playback.entry.as_ref() else {
            return Ok(0);
        };
        let sources = {
            let b = self.lock();
            if b.closed {
                return Err(LibraryError::Closed);
            }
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
        let clip = playback.clip_id();
        let playback = playback.as_ref();
        playback
            .comment_request(Duration::from_secs(5), |stop| async move {
                let stop = &stop;
                let lookup = |source: Arc<trove_media_library::Source>| {
                    let clip = &clip;
                    let title = &title;
                    async move {
                        if stop.is_cancelled() {
                            return None;
                        }
                        let page = source.browse_until(title, None, None, stop).await.ok()?;
                        if page.cursor.is_some() {
                            return None;
                        }
                        let mut matches =
                            page.items.into_iter().filter(|e| selected.same_timeline(e));
                        let one = matches.next()?;
                        if matches.next().is_some() {
                            return None;
                        }
                        let track = one.comments_until(clip, stop).await.ok()?;
                        Some((source, track))
                    }
                };
                let mut jobs = stream::iter(sources.into_values())
                    .map(lookup)
                    .buffer_unordered(3);
                let mut added = 0;
                while let Some(result) = jobs.next().await {
                    let Some((source, track)) = result else {
                        continue;
                    };
                    let mut timeline = playback.tracks.timeline.lock().await;
                    if !stop.is_cancelled()
                        && playback.check_comments().is_ok()
                        && source.is_active()
                        && timeline.add_match(track).unwrap_or(false)
                    {
                        added += 1;
                    }
                }
                added
            })
            .await
    }

    /// An explicit selection is required across namespaces. Two providers can
    /// legitimately use identical episode numbers for unrelated works.
    pub async fn comment_matches(
        &self,
        id: String,
        title: String,
        playback: Arc<TroveOnlinePlayback>,
    ) -> Result<Vec<Arc<TroveCommentMatch>>, LibraryError> {
        if !Arc::ptr_eq(&self.authority, &playback.authority)
            || !Arc::ptr_eq(&self.library, &playback.library)
            || title.trim().is_empty()
        {
            return Err(LibraryError::InvalidInput);
        }
        let source = {
            let b = self.lock();
            if b.closed {
                return Err(LibraryError::Closed);
            }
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
        let page = playback
            .comment_request(Duration::from_secs(15), |stop| {
                let source = &source;
                async move { source.browse_until(&title, None, None, &stop).await }
            })
            .await??;
        Ok(page
            .items
            .into_iter()
            .map(|episode| {
                Arc::new(TroveCommentMatch {
                    playback: Arc::downgrade(&playback.media),
                    source: Arc::downgrade(&source),
                    episode,
                })
            })
            .collect())
    }
}

#[cfg_attr(feature = "apple-bindings", uniffi::export)]
impl TroveOnlinePlayback {
    pub async fn merge_comments(
        &self,
        selected: Arc<TroveCommentMatch>,
        offset_ms: i64,
    ) -> Result<(), LibraryError> {
        self.check_comments()?;
        if !selected.playback.ptr_eq(&Arc::downgrade(&self.media)) {
            return Err(LibraryError::VersionChanged);
        }
        let offset = offset_ms
            .checked_mul(1000)
            .ok_or(LibraryError::InvalidInput)?;
        let track = self
            .comment_request(Duration::from_secs(15), |stop| {
                let episode = &selected.episode;
                async move { episode.comments_until(&self.progress.clip_id, &stop).await }
            })
            .await??;
        let mut timeline = self.tracks.timeline.lock().await;
        self.check_comments()?;
        if !selected.source.upgrade().is_some_and(|s| s.is_active()) {
            return Err(LibraryError::PermissionDenied);
        }
        timeline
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
