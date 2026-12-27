//! Device-local RSS grants. No implicit network access on open or observation.

use crate::{LibraryError, TroveLibrary};
use rust_runtime::BoxStream;
use std::{
    collections::BTreeMap,
    path::PathBuf,
    sync::{Arc, Mutex},
};
use tokio::sync::watch;
use trove_management::{
    Error, ManagementStore,
    media_schedule::{Download, LocalRss, MediaSchedule, RssScope, RssSourceEdit, Scope},
};
use weft_core::{CancellationToken, task::Owned};

#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "apple-bindings", derive(uniffi::Enum))]
pub enum MediaDownloadScope {
    Paused,
    All,
    Season { number: u32 },
    NewEpisodes,
    NewSeason { number: u32 },
    Episodes { season: u32, numbers: Vec<u32> },
}
impl From<MediaDownloadScope> for RssScope {
    fn from(value: MediaDownloadScope) -> Self {
        match value {
            MediaDownloadScope::Paused => Self::Paused,
            MediaDownloadScope::NewEpisodes => Self::NewEpisodes,
            MediaDownloadScope::NewSeason { number } => Self::NewSeason(number),
            MediaDownloadScope::All => Self::All,
            MediaDownloadScope::Season { number } => Self::Season(number),
            MediaDownloadScope::Episodes { season, numbers } => Self::Episodes { season, numbers },
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "apple-bindings", derive(uniffi::Enum))]
pub enum MediaSeasonScope {
    Off,
    All,
    NewEpisodes,
}

impl From<Scope> for MediaSeasonScope {
    fn from(value: Scope) -> Self {
        match value {
            Scope::Off => Self::Off,
            Scope::All => Self::All,
            Scope::New => Self::NewEpisodes,
        }
    }
}

impl From<MediaSeasonScope> for Scope {
    fn from(value: MediaSeasonScope) -> Self {
        match value {
            MediaSeasonScope::Off => Self::Off,
            MediaSeasonScope::All => Self::All,
            MediaSeasonScope::NewEpisodes => Self::New,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "apple-bindings", derive(uniffi::Record))]
pub struct MediaSeasonRule {
    pub season: u32,
    pub scope: MediaSeasonScope,
}

#[derive(Clone)]
#[cfg_attr(feature = "apple-bindings", derive(uniffi::Record))]
pub struct MediaSelectedEpisode {
    pub season: u32,
    pub number: u32,
}

#[derive(Clone)]
#[cfg_attr(feature = "apple-bindings", derive(uniffi::Record))]
pub struct MediaCalendarEpisode {
    pub season: u32,
    pub number: u32,
    pub first_seen_ms: i64,
    pub published_at_ms: Option<i64>,
    pub published: bool,
}

#[derive(Clone)]
#[cfg_attr(feature = "apple-bindings", derive(uniffi::Record))]
pub struct MediaFeedSource {
    pub key: String,
    pub origin: String,
}

#[derive(Clone)]
#[cfg_attr(feature = "apple-bindings", derive(uniffi::Enum))]
pub enum MediaFeedEdit {
    Add { url: String },
    Prefer { key: String },
    Remove { key: String },
}

impl From<MediaFeedEdit> for RssSourceEdit {
    fn from(edit: MediaFeedEdit) -> Self {
        match edit {
            MediaFeedEdit::Add { url } => Self::Add { url },
            MediaFeedEdit::Prefer { key } => Self::Prefer { key },
            MediaFeedEdit::Remove { key } => Self::Remove { key },
        }
    }
}

#[derive(Clone)]
#[cfg_attr(feature = "apple-bindings", derive(uniffi::Record))]
pub struct MediaSubscription {
    pub id: String,
    pub title: String,
    pub feeds: Vec<MediaFeedSource>,
    pub series: MediaSeasonScope,
    pub seasons: Vec<MediaSeasonRule>,
    pub can_check: bool,
    pub next_season: Option<u32>,
    pub automatic: bool,
    pub next_poll_ms: Option<i64>,
    pub height: Option<u16>,
    pub subtitle_group: Option<String>,
    pub simplified_chinese: bool,
    pub calendar: Vec<MediaCalendarEpisode>,
    pub selected: Vec<MediaSelectedEpisode>,
}

#[derive(Clone)]
#[cfg_attr(feature = "apple-bindings", derive(uniffi::Record))]
pub struct MediaRefresh {
    pub id: String,
    pub discovered: u32,
    pub skipped: u32,
    pub unmatched: u32,
    pub failed: u32,
    pub clip_ids: Vec<String>,
}

#[derive(Clone, Default)]
#[cfg_attr(feature = "apple-bindings", derive(uniffi::Record))]
pub struct MediaSubscriptionState {
    pub subscriptions: Vec<MediaSubscription>,
    pub refreshing: Option<String>,
    pub last: Option<MediaRefresh>,
    pub failed_id: Option<String>,
    pub scheduler_running: bool,
}

#[cfg_attr(feature = "apple-bindings", derive(uniffi::Object))]
pub struct TroveSubscriptions {
    session: Arc<Session>,
    job: tokio::sync::Mutex<Option<Owned<Result<(), LibraryError>>>>,
}

struct Session {
    closed: CancellationToken,
    refresh: tokio::sync::Mutex<()>,
    wake: tokio::sync::Notify,
    library: Arc<TroveLibrary>,
    edits: tokio::sync::Mutex<()>,
    tx: watch::Sender<MediaSubscriptionState>,
}

// Multiple native views of the same Host must not run the same transfer twice.
type Key = (PathBuf, String);
struct Active {
    stop: CancellationToken,
    automatic: bool,
}
static ACTIVE: Mutex<BTreeMap<Key, Active>> = Mutex::new(BTreeMap::new());
struct Running<'a> {
    key: Key,
    tx: &'a watch::Sender<MediaSubscriptionState>,
}
impl Drop for Running<'_> {
    fn drop(&mut self) {
        if let Some(active) = ACTIVE.lock().unwrap().remove(&self.key) {
            active.stop.cancel();
        }
        self.tx.send_modify(|s| s.refreshing = None);
    }
}

fn error(e: Error) -> LibraryError {
    match e {
        Error::Invalid(_) => LibraryError::InvalidInput,
        Error::Disabled => LibraryError::PermissionDenied,
        Error::Capacity | Error::Conflict => LibraryError::Busy,
        Error::Closed => LibraryError::Cancelled,
        Error::Evidence(_) => LibraryError::Unavailable,
        _ => LibraryError::Storage,
    }
}

impl Session {
    // All mutations, restores, refreshes and scheduler starts pass this gate
    // before opening a Host, selecting a verifier or spawning a worker.
    fn local(&self) -> Result<(ManagementStore, PathBuf), LibraryError> {
        if cfg!(target_os = "tvos") {
            return Err(LibraryError::Unsupported);
        }
        if self.closed.is_cancelled() || self.library.is_closed() {
            return Err(LibraryError::Closed);
        }
        if self.library.is_remote_media() {
            return Err(LibraryError::Unsupported);
        }
        let host = self
            .library
            .native_host()
            .ok_or(LibraryError::Unsupported)?;
        Ok((
            host.management().store.clone(),
            host.files().root().to_owned(),
        ))
    }
    async fn reload(&self, store: &ManagementStore) -> Result<(), LibraryError> {
        let rows = LocalRss::list(store, self.library.workspace_id())
            .await
            .map_err(error)?;
        let subscriptions = rows
            .into_iter()
            .map(|row| MediaSubscription {
                id: row.id,
                title: row.title,
                feeds: row
                    .feeds
                    .into_iter()
                    .map(|f| MediaFeedSource {
                        key: f.key,
                        origin: f.origin,
                    })
                    .collect(),
                automatic: row.next_poll_ms.is_some(),
                next_poll_ms: row.next_poll_ms,
                height: row.height,
                subtitle_group: row.subtitle_group,
                simplified_chinese: row.simplified_chinese,
                selected: row
                    .selected
                    .into_iter()
                    .map(|e| MediaSelectedEpisode {
                        season: e.season,
                        number: e.number,
                    })
                    .collect(),
                calendar: row
                    .calendar
                    .into_iter()
                    .map(|e| MediaCalendarEpisode {
                        season: e.episode.season,
                        number: e.episode.number,
                        first_seen_ms: e.first_seen_ms,
                        published_at_ms: e.published_at_ms,
                        published: e.published,
                    })
                    .collect(),
                series: row.series.into(),
                seasons: row
                    .seasons
                    .into_iter()
                    .map(|(season, scope)| MediaSeasonRule {
                        season,
                        scope: scope.into(),
                    })
                    .collect(),
                can_check: row.can_check,
                next_season: row.next_season,
            })
            .collect();
        self.tx.send_modify(|s| s.subscriptions = subscriptions);
        Ok(())
    }

    async fn edited(
        &self,
        store: &ManagementStore,
        root: PathBuf,
        id: String,
        automatic_only: bool,
    ) -> Result<(), LibraryError> {
        if let Some(active) = ACTIVE.lock().unwrap().get(&(root, id))
            && (!automatic_only || active.automatic)
        {
            active.stop.cancel();
        }
        self.wake.notify_one();
        self.reload(store).await
    }

    async fn run(
        &self,
        store: ManagementStore,
        stop: CancellationToken,
    ) -> Result<(), LibraryError> {
        let closing = self.library.media_stop();
        let run = LocalRss::run(
            &store,
            self.library.workspace_id(),
            &stop,
            &self.wake,
            |id| {
                let stop = &stop;
                async move {
                    if !stop.is_cancelled() {
                        let _ = self.check(id, true, stop).await;
                    }
                }
            },
        );
        tokio::pin!(run);
        let result = tokio::select! {biased;
            _=self.closed.cancelled()=>{stop.cancel();run.await}
            _=closing.cancelled()=>{stop.cancel();run.await}
            r=&mut run=>r,
        };
        self.tx.send_modify(|s| s.scheduler_running = false);
        result.map_err(error)
    }
    async fn check(
        &self,
        id: String,
        automatic: bool,
        caller: &CancellationToken,
    ) -> Result<MediaRefresh, LibraryError> {
        if self.closed.is_cancelled() {
            return Err(LibraryError::Closed);
        }
        let _permit = self.refresh.try_lock().map_err(|_| LibraryError::Busy)?;
        let (store, root) = self.local()?;
        let key = (root.clone(), id.clone());
        let stop = CancellationToken::new();
        let _running = {
            let mut active = ACTIVE.lock().unwrap();
            if active.contains_key(&key) {
                return Err(LibraryError::Busy);
            }
            active.insert(
                key.clone(),
                Active {
                    stop: stop.clone(),
                    automatic,
                },
            );
            self.tx.send_modify(|s| {
                s.refreshing = Some(id.clone());
                s.failed_id = None;
                s.last = None;
            });
            Running { key, tx: &self.tx }
        };
        let closing = self.library.media_stop();
        let work = async {
            #[cfg(target_os = "ios")]
            let probe = trove_management::media_schedule::VideoProbe::Portable;
            #[cfg(not(target_os = "ios"))]
            let probe = [
                "/opt/homebrew/bin/ffprobe",
                "/usr/local/bin/ffprobe",
                "/usr/bin/ffprobe",
            ]
            .into_iter()
            .map(PathBuf::from)
            .find(|p| p.is_file())
            .ok_or(LibraryError::Unsupported)?;
            #[cfg(target_os = "macos")]
            let probe = trove_management::media_schedule::VideoProbe::MacRss(probe);

            let schedule = MediaSchedule::open(&store, self.library.workspace_id(), &id)
                .await
                .map_err(error)?;
            let report = if automatic {
                schedule.refresh_due_rss(root, probe, &stop).await
            } else {
                schedule.refresh_rss(root, probe, &stop).await
            }
            .map_err(error)?;
            Ok(MediaRefresh {
                id: id.clone(),
                discovered: report.discovered as u32,
                skipped: report.skipped as u32,
                unmatched: report.unmatched as u32,
                failed: report.failed.len() as u32,
                clip_ids: report
                    .published
                    .into_iter()
                    .filter_map(|d| match d {
                        Download::Published { clip_id, .. } => Some(clip_id),
                        Download::Skipped => None,
                    })
                    .collect(),
            })
        };
        tokio::pin!(work);
        let result = tokio::select! {biased;
            _=self.closed.cancelled()=>{stop.cancel();work.await}
            _=closing.cancelled()=>{stop.cancel();work.await}
            _=caller.cancelled()=>{stop.cancel();work.await}
            r=&mut work=>r,
        };
        if !closing.is_cancelled() && !self.closed.is_cancelled() {
            let _edit = self.edits.lock().await;
            self.reload(&store).await?;
        }
        self.tx.send_modify(|s| match &result {
            Ok(report) => s.last = Some(report.clone()),
            Err(LibraryError::Cancelled) => {}
            Err(_) => s.failed_id = Some(id.clone()),
        });
        result
    }
}

impl Drop for TroveSubscriptions {
    fn drop(&mut self) {
        self.session.closed.cancel();
        if let Some(job) = self.job.get_mut() {
            job.shutdown();
        }
    }
}

#[cfg_attr(feature = "apple-bindings", uniffi::export)]
impl TroveSubscriptions {
    #[cfg_attr(feature = "apple-bindings", uniffi::constructor)]
    pub fn new(library: Arc<TroveLibrary>) -> Arc<Self> {
        Arc::new(Self {
            job: Default::default(),
            session: Arc::new(Session {
                closed: CancellationToken::new(),
                refresh: Default::default(),
                wake: Default::default(),
                library,
                edits: Default::default(),
                tx: watch::channel(Default::default()).0,
            }),
        })
    }

    pub fn snapshot(&self) -> MediaSubscriptionState {
        self.session.tx.borrow().clone()
    }

    pub fn states(&self) -> BoxStream<'static, Result<MediaSubscriptionState, LibraryError>> {
        let mut rx = self.session.tx.subscribe();
        rx.mark_changed();
        let closed = self.session.closed.clone();
        Box::pin(futures::stream::unfold(
            (rx, closed),
            |(mut rx, closed)| async move {
                tokio::select! {biased;
                    _=closed.cancelled()=>return None,
                    result=rx.changed()=>result.ok()?,
                }
                let state = rx.borrow_and_update().clone();
                Some((Ok(state), (rx, closed)))
            },
        ))
    }

    pub async fn restore(&self) -> Result<(), LibraryError> {
        let session = self.session.clone();
        super::catalog_task(move || async move {
            let _edit = session.edits.lock().await;
            session.reload(&session.local()?.0).await
        })
        .await
    }

    /// Call only after explicit confirmation of the exact feed and same-origin
    /// MP4 downloads. Never pass a plugin-suggested endpoint without review.
    pub async fn approve_rss(
        &self,
        title: String,
        url: String,
        scope: MediaDownloadScope,
    ) -> Result<String, LibraryError> {
        let session = self.session.clone();
        super::catalog_task(move || async move {
            let _edit = session.edits.lock().await;
            let (store, _) = session.local()?;
            let id = LocalRss::approve(
                &store,
                session.library.workspace_id(),
                title,
                url,
                scope.into(),
            )
            .await
            .map_err(error)?;
            session.reload(&store).await?;
            Ok(id)
        })
        .await
    }

    pub async fn set_scope(
        &self,
        id: String,
        scope: MediaDownloadScope,
    ) -> Result<(), LibraryError> {
        let session = self.session.clone();
        super::catalog_task(move || async move {
            let _edit = session.edits.lock().await;
            let (store, root) = session.local()?;
            let schedule = MediaSchedule::open(&store, session.library.workspace_id(), &id)
                .await
                .map_err(error)?;
            schedule.set_rss_scope(scope.into()).await.map_err(error)?;
            session.edited(&store, root, id, false).await
        })
        .await
    }

    pub async fn set_season_rule(
        &self,
        id: String,
        season: u32,
        scope: Option<MediaSeasonScope>,
    ) -> Result<(), LibraryError> {
        let session = self.session.clone();
        super::catalog_task(move || async move {
            let _edit = session.edits.lock().await;
            let (store, root) = session.local()?;
            let schedule = MediaSchedule::open(&store, session.library.workspace_id(), &id)
                .await
                .map_err(error)?;
            schedule
                .set_rss_season(season, scope.map(Into::into))
                .await
                .map_err(error)?;
            session.edited(&store, root, id, false).await
        })
        .await
    }

    pub async fn reserve_next_season(
        &self,
        id: String,
        season: Option<u32>,
    ) -> Result<(), LibraryError> {
        let session = self.session.clone();
        super::catalog_task(move || async move {
            let _edit = session.edits.lock().await;
            let (store, root) = session.local()?;
            let schedule = MediaSchedule::open(&store, session.library.workspace_id(), &id)
                .await
                .map_err(error)?;
            schedule.reserve_rss_season(season).await.map_err(error)?;
            session.edited(&store, root, id, false).await
        })
        .await
    }

    pub async fn add_episodes(
        &self,
        id: String,
        season: u32,
        numbers: Vec<u32>,
    ) -> Result<(), LibraryError> {
        let session = self.session.clone();
        super::catalog_task(move || async move {
            let _edit = session.edits.lock().await;
            let (store, root) = session.local()?;
            let schedule = MediaSchedule::open(&store, session.library.workspace_id(), &id)
                .await
                .map_err(error)?;
            schedule
                .add_rss_episodes(season, numbers)
                .await
                .map_err(error)?;
            session.edited(&store, root, id, false).await
        })
        .await
    }

    pub async fn set_automatic(&self, id: String, enabled: bool) -> Result<(), LibraryError> {
        let session = self.session.clone();
        super::catalog_task(move || async move {
            let _edit = session.edits.lock().await;
            let (store, root) = session.local()?;
            let schedule = MediaSchedule::open(&store, session.library.workspace_id(), &id)
                .await
                .map_err(error)?;
            schedule.set_rss_automatic(enabled).await.map_err(error)?;
            if enabled {
                session.wake.notify_one();
                session.reload(&store).await
            } else {
                session.edited(&store, root, id, true).await
            }
        })
        .await
    }

    pub async fn edit_rss_source(
        &self,
        id: String,
        expected: Vec<String>,
        change: MediaFeedEdit,
    ) -> Result<(), LibraryError> {
        let session = self.session.clone();
        super::catalog_task(move || async move {
            let _edit = session.edits.lock().await;
            let (store, root) = session.local()?;
            let schedule = MediaSchedule::open(&store, session.library.workspace_id(), &id)
                .await
                .map_err(error)?;
            schedule
                .edit_rss_source(expected, change.into())
                .await
                .map_err(error)?;
            session.edited(&store, root, id, false).await
        })
        .await
    }

    pub async fn set_filters(
        &self,
        id: String,
        height: Option<u16>,
        subtitle_group: Option<String>,
        simplified_chinese: bool,
    ) -> Result<(), LibraryError> {
        let session = self.session.clone();
        super::catalog_task(move || async move {
            let _edit = session.edits.lock().await;
            let (store, root) = session.local()?;
            let schedule = MediaSchedule::open(&store, session.library.workspace_id(), &id)
                .await
                .map_err(error)?;
            schedule
                .set_rss_filters(height, subtitle_group, simplified_chinese)
                .await
                .map_err(error)?;
            session.edited(&store, root, id, false).await
        })
        .await
    }

    /// Start on foreground entry. This never grants consent to a subscription.
    pub async fn start_scheduler(&self) -> Result<(), LibraryError> {
        let mut job = self.job.lock().await;
        let (store, _) = self.session.local()?;
        if job.as_ref().is_some_and(|j| j.completed().is_none()) {
            return Ok(());
        }
        self.restore().await?;
        let session = self.session.clone();
        let stop = CancellationToken::new();
        session.tx.send_modify(|s| s.scheduler_running = true);
        *job = Some(Owned::spawn(
            stop.clone(),
            async move { session.run(store, stop).await },
            || Err(LibraryError::Worker),
        ));
        Ok(())
    }

    /// Cancel and drain only foreground work, preserving per-series consent.
    pub async fn stop_scheduler(&self) -> Result<(), LibraryError> {
        if self.session.closed.is_cancelled() {
            return Err(LibraryError::Closed);
        }
        self.drain_scheduler().await
    }

    /// Permanent host teardown. Close admission before draining both kinds
    /// of work, without holding the edit lock needed by a completing refresh.
    pub async fn shutdown(&self) -> Result<(), LibraryError> {
        self.session.closed.cancel();
        let result = self.drain_scheduler().await;
        let _refresh = self.session.refresh.lock().await;
        let _edit = self.session.edits.lock().await;
        self.session.tx.send_replace(Default::default());
        result
    }

    pub async fn refresh(&self, id: String) -> Result<MediaRefresh, LibraryError> {
        // A detached observer must still let the transfer release its claim.
        let session = self.session.clone();
        let stop = CancellationToken::new();
        let _cancel = stop.clone().drop_guard();
        weft_core::spawn(async move { session.check(id, false, &stop).await })
            .wait()
            .await
            .map_err(|_| LibraryError::Worker)?
    }
}

impl TroveSubscriptions {
    async fn drain_scheduler(&self) -> Result<(), LibraryError> {
        let mut job = self.job.lock().await;
        if let Some(running) = job.as_ref() {
            let result = running.close().await;
            *job = None;
            result?;
        }
        Ok(())
    }
}
