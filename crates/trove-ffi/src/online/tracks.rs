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
    pub overlay: Mutex<Overlay>,
    selection: Mutex<()>,
}

// Keep only weak handles to live sources. An offline copy and a local
// sidecar have no live owner and survive an unrelated grant revocation.
pub(super) struct Overlay {
    pub timeline: Timeline,
    owners: std::collections::BTreeMap<String, Weak<Source>>,
    #[cfg(target_vendor = "apple")]
    pub presenter: Weak<super::TroveMetalPresenter>,
}

impl Overlay {
    fn attach(&mut self, source: &Arc<Source>) {
        self.owners
            .insert(source.instance_key().to_owned(), Arc::downgrade(source));
    }

    fn prune(&mut self) {
        let mut changed = false;
        self.owners.retain(|id, owner| {
            if owner.upgrade().is_some_and(|source| source.is_active()) {
                return true;
            }
            changed |= self.timeline.remove_track(id).is_ok();
            false
        });
        #[cfg(target_vendor = "apple")]
        if changed && let Some(presenter) = self.presenter.upgrade() {
            // An already closed presenter needs no repaint. Never leave the
            // revoked track on screen if the remaining XML cannot be encoded.
            presenter.update_comments(self.xml().unwrap_or(None));
        }
    }
}

impl Tracks {
    pub(super) fn new(subtitle: Option<Arc<Vec<u8>>>, timeline: Timeline) -> Self {
        Self {
            subtitle,
            selection: Mutex::new(()),
            overlay: Mutex::new(Overlay {
                timeline,
                owners: Default::default(),
                #[cfg(target_vendor = "apple")]
                presenter: Weak::new(),
            }),
        }
    }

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
        Ok(Self::new(subtitle, timeline))
    }
}

#[cfg(target_vendor = "apple")]
impl Overlay {
    pub(super) fn xml(&self) -> Result<Option<String>, LibraryError> {
        let timeline = &self.timeline;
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

type Accounts = Mutex<Option<super::Installations>>;
use trove_media_library::Source;

#[derive(Clone)]
struct Selection {
    playback: Weak<TroveOnlinePlayback>,
    source: Weak<Source>,
    accounts: Weak<Accounts>,
}

impl Selection {
    fn active(&self) -> Result<Arc<Source>, LibraryError> {
        self.source
            .upgrade()
            .filter(|s| s.is_active())
            .ok_or(LibraryError::PermissionDenied)
    }

    fn choice(&self, key: String, title: String) -> Arc<TroveCommentMatch> {
        Arc::new(TroveCommentMatch {
            selection: self.clone(),
            key,
            title,
        })
    }

    async fn search(
        &self,
        title: String,
        cursor: Option<&str>,
    ) -> Result<Arc<TroveCommentPage>, LibraryError> {
        let playback = self.playback.upgrade().ok_or(LibraryError::Closed)?;
        let source = self.active()?;
        let query = title.as_str();
        let page = playback
            .comment_request(Duration::from_secs(15), |stop| {
                let source = &source;
                async move { source.browse_until(query, cursor, None, &stop).await }
            })
            .await??;
        self.active()?;
        Ok(Arc::new(TroveCommentPage {
            choices: page
                .items
                .into_iter()
                .map(|row| self.choice(row.key, row.title))
                .collect(),
            next: page.cursor.map(|cursor| (self.clone(), title, cursor)),
        }))
    }
}

#[cfg_attr(feature = "apple-bindings", derive(uniffi::Object))]
pub struct TroveCommentPage {
    choices: Vec<Arc<TroveCommentMatch>>,
    next: Option<(Selection, String, String)>,
}

#[cfg_attr(feature = "apple-bindings", uniffi::export)]
impl TroveCommentPage {
    pub fn items(&self) -> Vec<Arc<TroveCommentMatch>> {
        self.choices.clone()
    }
    pub fn has_more(&self) -> bool {
        self.next.is_some()
    }
    pub async fn next_page(&self) -> Result<Arc<Self>, LibraryError> {
        let (selection, title, cursor) = self.next.as_ref().ok_or(LibraryError::NotFound)?;
        selection.search(title.clone(), Some(cursor)).await
    }
}

#[cfg_attr(feature = "apple-bindings", derive(uniffi::Object))]
pub struct TroveCommentMatch {
    selection: Selection,
    key: String,
    title: String,
}

#[cfg_attr(feature = "apple-bindings", uniffi::export)]
impl TroveCommentMatch {
    pub fn title(&self) -> String {
        self.title.clone()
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

// Reject an ambiguous or incomplete search, including a collision on a later
// page. Manual pagination remains available irrespective of this auto budget.
async fn exact_key(
    source: &Arc<Source>,
    selected: &Episode,
    title: &str,
    stop: &CancellationToken,
) -> Option<String> {
    let mut cursor = None;
    let mut found = None;
    for _ in 0..8 {
        if stop.is_cancelled() {
            return None;
        }
        let page = source
            .browse_until(title, cursor.as_deref(), None, stop)
            .await
            .ok()?;
        for row in page.items {
            if selected.same_timeline(&row) && found.replace(row.key).is_some() {
                return None;
            }
        }
        cursor = page.cursor;
        if cursor.is_none() {
            return found;
        }
    }
    None
}

impl TroveMediaBrowser {
    pub(super) async fn prune_comments(&self) {
        let tracks = self
            .lock()
            .overlays
            .iter()
            .filter_map(Weak::upgrade)
            .collect::<Vec<_>>();
        for tracks in tracks {
            tracks.overlay.lock().await.prune();
        }
    }

    fn check_comment_access(&self, playback: &TroveOnlinePlayback) -> Result<(), LibraryError> {
        if !Arc::ptr_eq(&self.authority, &playback.authority)
            || !Arc::ptr_eq(&self.library, &playback.library)
        {
            return Err(LibraryError::PermissionDenied);
        }
        playback.check_comments()
    }

    async fn apply_matches(
        &self,
        requested: Option<(Vec<String>, String)>,
        playback: Arc<TroveOnlinePlayback>,
    ) -> Result<u32, LibraryError> {
        use futures::stream;
        self.check_comment_access(&playback)?;
        let (sources, title) = {
            let b = self.lock();
            if b.closed {
                return Err(LibraryError::Closed);
            }
            let (ids, title) = match requested {
                Some((ids, title)) => (ids, Some(title)),
                None => (
                    b.installed
                        .iter()
                        .filter(|(_, p)| p.info.supports("lookupDanmaku"))
                        .map(|(id, _)| id.clone())
                        .collect(),
                    None,
                ),
            };
            let mut all = std::collections::BTreeMap::new();
            for id in ids {
                let p = b.installed.get(&id).ok_or(LibraryError::NotFound)?;
                if !p.info.supports("lookupDanmaku") {
                    return Err(LibraryError::PermissionDenied);
                }
                all.insert(id, (p.source.clone(), p.info.supports("catalog")));
            }
            (all, title)
        };
        if sources.is_empty() {
            return Ok(0);
        }
        let scope = playback.comment_scope.clone();
        let clip = playback.clip_id();
        let selected = match playback.entry.as_ref() {
            Entry::Catalog(e) => Some(e),
            Entry::File(file) => file.episode(),
            _ => None,
        }
        .filter(|e| e.has_timeline_key());
        let playback = playback.as_ref();
        let storage = &self.store;
        playback
            .comment_request(Duration::from_secs(5), |stop| async move {
                let stop = &stop;
                let lookup = |(source, catalog): (Arc<Source>, bool)| {
                    let clip = &clip;
                    let scope = &scope;
                    let title = title.as_deref();
                    async move {
                        let previous = tokio::select! {
                            biased;
                            _=stop.cancelled()=>return None,
                            choice=async{
                                let store=storage.lock().await.as_ref()?.clone();
                                store.remembered_comments(&source,scope).await.ok()
                            }=>choice?,
                        };
                        let confirmed = previous.is_some();
                        let (key, offset) = match previous {
                            Some(confirmed) => confirmed,
                            None if catalog => {
                                (exact_key(&source, selected?, title?, stop).await?, 0)
                            }
                            _ => return None,
                        };
                        if stop.is_cancelled() {
                            return None;
                        }
                        let track = source.comments_until(clip, &key, stop).await.ok()?;
                        Some((source, track, offset, confirmed))
                    }
                };
                let mut jobs = stream::iter(sources.into_values())
                    .map(lookup)
                    .buffer_unordered(3);
                let mut added = 0;
                while let Some(result) = jobs.next().await {
                    let Some((source, track, offset, confirmed)) = result else {
                        continue;
                    };
                    let _choice = tokio::select! {
                        biased;
                        _ = stop.cancelled() => continue,
                        choice = playback.tracks.selection.lock() => choice,
                    };
                    let mut overlay = playback.tracks.overlay.lock().await;
                    if stop.is_cancelled()
                        || playback.check_comments().is_err()
                        || !source.is_active()
                    {
                        continue;
                    }
                    // A confirmed choice supersedes the downloaded snapshot,
                    // but never a live edit made while this request was pending.
                    let changed =
                        if confirmed && !overlay.owners.contains_key(source.instance_key()) {
                            overlay.timeline.set_track(track, offset).is_ok()
                        } else {
                            overlay.timeline.add_match(track, offset).unwrap_or(false)
                        };
                    if changed {
                        overlay.attach(&source);
                        added += 1;
                    }
                }
                added
            })
            .await
    }
}

#[cfg_attr(feature = "apple-bindings", uniffi::export)]
impl TroveMediaBrowser {
    pub fn can_match_comments(&self, playback: Arc<TroveOnlinePlayback>) -> bool {
        self.check_comment_access(&playback).is_ok() && !self.lock().closed
    }

    /// Restore confirmed keys after mounting the player. Never disclose a
    /// title, source address or media fingerprint during an automatic resume.
    pub async fn restore_comments(
        &self,
        playback: Arc<TroveOnlinePlayback>,
    ) -> Result<u32, LibraryError> {
        self.apply_matches(None, playback).await
    }

    pub async fn match_comments(
        &self,
        providers: Vec<String>,
        title: String,
        playback: Arc<TroveOnlinePlayback>,
    ) -> Result<u32, LibraryError> {
        if title.trim().is_empty()
            || title.len() > 1024
            || providers.len() > trove_media_library::timeline::MAX_TRACKS
        {
            return Err(LibraryError::InvalidInput);
        }
        self.apply_matches(Some((providers, title)), playback).await
    }

    pub async fn comment_matches(
        &self,
        id: String,
        title: String,
        playback: Arc<TroveOnlinePlayback>,
    ) -> Result<Arc<TroveCommentPage>, LibraryError> {
        self.check_comment_access(&playback)?;
        if title.trim().is_empty() || title.len() > 1024 {
            return Err(LibraryError::InvalidInput);
        }
        let (selection, catalog) = {
            let b = self.lock();
            if b.closed {
                return Err(LibraryError::Closed);
            }
            let p = b.installed.get(&id).ok_or(LibraryError::NotFound)?;
            if !p.info.supports("lookupDanmaku") {
                return Err(LibraryError::Unsupported);
            }
            (
                Selection {
                    playback: Arc::downgrade(&playback),
                    source: Arc::downgrade(&p.source),
                    accounts: Arc::downgrade(&self.store),
                },
                p.info.supports("catalog"),
            )
        };
        if !catalog {
            // An explicit key may be confirmed without exposing a catalog.
            let key = title.trim();
            trove_media_library::Source::check_comment_key(key)?;
            return Ok(Arc::new(TroveCommentPage {
                choices: vec![selection.choice(key.into(), key.into())],
                next: None,
            }));
        }
        selection.search(title, None).await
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
        let origin = selected
            .selection
            .playback
            .upgrade()
            .ok_or(LibraryError::VersionChanged)?;
        if !Arc::ptr_eq(&origin.media, &self.media) {
            return Err(LibraryError::VersionChanged);
        }
        let offset = offset_ms
            .checked_mul(1000)
            .ok_or(LibraryError::InvalidInput)?;
        let source = selected.selection.active()?;
        let track = self
            .comment_request(Duration::from_secs(15), |stop| {
                let source = &source;
                let key = &selected.key;
                async move {
                    source
                        .comments_until(&self.progress.clip_id, key, &stop)
                        .await
                }
            })
            .await??;
        let _admission = self.authority.enter().await?;
        let accounts = selected
            .selection
            .accounts
            .upgrade()
            .ok_or(LibraryError::Closed)?;
        let store = accounts
            .lock()
            .await
            .as_ref()
            .cloned()
            .ok_or(LibraryError::Closed)?;
        // Serialize additions, but never hold the overlay lock across the
        // installation lane. An upgrade may be draining a transfer that must
        // snapshot its sidecars before it can surrender the media lease.
        let _choice = self.tracks.selection.lock().await;
        self.check_comments()?;
        self.tracks
            .overlay
            .lock()
            .await
            .timeline
            .check_replacement(&track)
            .map_err(|_| LibraryError::InvalidInput)?;
        store
            .remember_comments(&source, &self.comment_scope, &selected.key, offset)
            .await?;
        let mut overlay = self.tracks.overlay.lock().await;
        self.check_comments()?;
        selected.selection.active()?;
        overlay
            .timeline
            .set_track(track, offset)
            .map_err(|_| LibraryError::InvalidInput)?;
        overlay.attach(&source);
        Ok(())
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
            .overlay
            .lock()
            .await
            .timeline
            .set_filter(filter)
            .map_err(|_| LibraryError::InvalidInput)
    }

    pub async fn offset_sidecar(&self, offset_ms: i64) -> Result<(), LibraryError> {
        let offset = offset_ms
            .checked_mul(1000)
            .ok_or(LibraryError::InvalidInput)?;
        self.tracks
            .overlay
            .lock()
            .await
            .timeline
            .set_offset("sidecar", offset)
            .map_err(|_| LibraryError::InvalidInput)
    }

    pub async fn comment_count(&self) -> Result<u32, LibraryError> {
        let timeline = &self.tracks.overlay.lock().await.timeline;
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
