//! Device-local RSS grants. No implicit network access on open or observation.
#![cfg(not(target_os = "tvos"))]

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
    media_schedule::{Download, LocalRss, MediaSchedule, RssScope},
};
use weft_core::CancellationToken;

#[derive(Clone, Copy, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum MediaDownloadScope {
    Paused,
    All,
    Season { number: u32 },
}
impl From<MediaDownloadScope> for RssScope {
    fn from(value: MediaDownloadScope) -> Self {
        match value {
            MediaDownloadScope::Paused => Self::Paused,
            MediaDownloadScope::All => Self::All,
            MediaDownloadScope::Season { number } => Self::Season(number),
        }
    }
}

#[derive(Clone, uniffi::Record)]
pub struct MediaSubscription {
    pub id: String,
    pub title: String,
    pub origin: String,
    pub scope: MediaDownloadScope,
}

#[derive(Clone, uniffi::Record)]
pub struct MediaRefresh {
    pub id: String,
    pub discovered: u32,
    pub skipped: u32,
    pub unmatched: u32,
    pub failed: u32,
    pub clip_ids: Vec<String>,
}

#[derive(Clone, Default, uniffi::Record)]
pub struct MediaSubscriptionState {
    pub subscriptions: Vec<MediaSubscription>,
    pub refreshing: Option<String>,
    pub last: Option<MediaRefresh>,
    pub failed_id: Option<String>,
}

#[derive(uniffi::Object)]
pub struct TroveSubscriptions {
    library: Arc<TroveLibrary>,
    edits: tokio::sync::Mutex<()>,
    tx: watch::Sender<MediaSubscriptionState>,
}

// Multiple native views of the same Host must not run the same transfer twice.
type Key = (PathBuf, String);
static ACTIVE: Mutex<BTreeMap<Key, CancellationToken>> = Mutex::new(BTreeMap::new());
struct Running<'a> {
    key: Key,
    tx: &'a watch::Sender<MediaSubscriptionState>,
}
impl Drop for Running<'_> {
    fn drop(&mut self) {
        if let Some(stop) = ACTIVE.lock().unwrap().remove(&self.key) {
            stop.cancel();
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

impl TroveSubscriptions {
    fn local(&self) -> Result<(ManagementStore, PathBuf), LibraryError> {
        if self.library.is_closed() {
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
                origin: row.origin,
                scope: match row.scope {
                    RssScope::Paused => MediaDownloadScope::Paused,
                    RssScope::All => MediaDownloadScope::All,
                    RssScope::Season(number) => MediaDownloadScope::Season { number },
                },
            })
            .collect();
        self.tx.send_modify(|s| s.subscriptions = subscriptions);
        Ok(())
    }
}

#[uniffi::export]
impl TroveSubscriptions {
    #[uniffi::constructor]
    pub fn new(library: Arc<TroveLibrary>) -> Arc<Self> {
        Arc::new(Self {
            library,
            edits: Default::default(),
            tx: watch::channel(Default::default()).0,
        })
    }

    pub fn snapshot(&self) -> MediaSubscriptionState {
        self.tx.borrow().clone()
    }

    pub fn states(&self) -> BoxStream<'static, Result<MediaSubscriptionState, LibraryError>> {
        let mut rx = self.tx.subscribe();
        rx.mark_changed();
        Box::pin(futures::stream::unfold(rx, |mut rx| async move {
            rx.changed().await.ok()?;
            let state = rx.borrow_and_update().clone();
            Some((Ok(state), rx))
        }))
    }

    pub async fn restore(&self) -> Result<(), LibraryError> {
        let _edit = self.edits.lock().await;
        self.reload(&self.local()?.0).await
    }

    /// Call only after explicit confirmation of the exact feed and same-origin
    /// MP4 downloads. Never pass a plugin-suggested endpoint without review.
    pub async fn approve_rss(
        &self,
        title: String,
        url: String,
        scope: MediaDownloadScope,
    ) -> Result<String, LibraryError> {
        let _edit = self.edits.lock().await;
        let (store, _) = self.local()?;
        let id = LocalRss::approve(
            &store,
            self.library.workspace_id(),
            title,
            url,
            scope.into(),
        )
        .await
        .map_err(error)?;
        self.reload(&store).await?;
        Ok(id)
    }

    pub async fn set_scope(
        &self,
        id: String,
        scope: MediaDownloadScope,
    ) -> Result<(), LibraryError> {
        let _edit = self.edits.lock().await;
        let (store, root) = self.local()?;
        let schedule = MediaSchedule::open(&store, self.library.workspace_id(), &id)
            .await
            .map_err(error)?;
        schedule.set_rss_scope(scope.into()).await.map_err(error)?;
        if let Some(stop) = ACTIVE.lock().unwrap().get(&(root, id)) {
            stop.cancel();
        }
        self.reload(&store).await
    }

    /// The only network action. A missing trusted verifier fails before polling.
    pub async fn refresh(&self, id: String) -> Result<MediaRefresh, LibraryError> {
        let (store, root) = self.local()?;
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
        let key = (root.clone(), id.clone());
        let stop = CancellationToken::new();
        let _running = {
            let mut active = ACTIVE.lock().unwrap();
            if active.contains_key(&key) || self.tx.borrow().refreshing.is_some() {
                return Err(LibraryError::Busy);
            }
            active.insert(key.clone(), stop.clone());
            self.tx.send_modify(|s| {
                s.refreshing = Some(id.clone());
                s.failed_id = None;
                s.last = None;
            });
            Running { key, tx: &self.tx }
        };
        let closing = self.library.media_stop();
        let work = async {
            let schedule = MediaSchedule::open(&store, self.library.workspace_id(), &id)
                .await
                .map_err(error)?;
            let report = schedule
                .refresh_rss(root, probe, &stop)
                .await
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
            _=closing.cancelled()=>{stop.cancel();work.await}
            r=&mut work=>r,
        };
        self.tx.send_modify(|s| match &result {
            Ok(report) => s.last = Some(report.clone()),
            Err(_) => s.failed_id = Some(id.clone()),
        });
        result
    }
}
