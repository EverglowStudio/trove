//! Native browser projections. UI handles contain no media URL, credentials or byte payload.
#[cfg(not(target_os = "tvos"))]
mod offline;
use crate::{LibraryError, TroveLibrary, TroveMediaSession};
use base64::Engine;
use host::installation::{Authentication, Installations, Installed as Active, Receipt};
#[cfg(not(target_os = "tvos"))]
pub use offline::TroveOfflineDownload;
use rust_runtime::BoxStream;
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};
use tokio::sync::watch;
use trove_core::library::media::{MediaMetadata, MetadataPriority, PlaybackSession, PlaybackStart};
use trove_media_library as host;

impl From<host::Error> for LibraryError {
    fn from(error: host::Error) -> Self {
        use host::Error::*;
        match error {
            Denied | Login => Self::PermissionDenied,
            Disabled => Self::Cancelled,
            Unsupported => Self::Unsupported,
            Limited | Budget => Self::Busy,
            Transport => Self::Unavailable,
            Unversioned => Self::VersionChanged,
            Invalid => Self::InvalidInput,
            Script(_) => Self::Worker,
            Library => Self::Storage,
        }
    }
}

#[derive(Clone, uniffi::Record)]
pub struct MediaPluginInfo {
    pub key: String,
    pub id: String,
    pub name: String,
    pub version: String,
    pub digest: String,
    pub base: Option<String>,
    pub domains: Vec<String>,
    pub capabilities: Vec<String>,
}

impl From<&host::Preview> for MediaPluginInfo {
    fn from(p: &host::Preview) -> Self {
        Self {
            key: String::new(),
            id: p.id.clone(),
            name: p.name.clone(),
            version: p.version.clone(),
            digest: p.digest.clone(),
            base: p.base.clone(),
            domains: p.domains.clone(),
            capabilities: p.capabilities.clone(),
        }
    }
}

#[derive(Clone, uniffi::Record)]
pub struct MediaListing {
    pub title: String,
    pub folder: bool,
}

#[derive(Clone, Default, uniffi::Record)]
pub struct MediaBrowserState {
    pub revision: u64,
    pub plugins: Vec<MediaPluginInfo>,
    pub inactive: Vec<MediaPluginInfo>,
    pub selected: Option<String>,
    pub entries: Vec<MediaListing>,
    pub has_next: bool,
}

#[derive(Clone, uniffi::Record)]
pub struct MediaPluginGrant {
    pub digest: String,
    pub instance: String,
    pub base: String,
    pub allow_local: bool,
    pub allow_post: bool,
    pub scraper_id: Option<String>,
    pub access: Option<MediaPluginAccess>,
}

#[derive(Clone, uniffi::Enum)]
pub enum MediaPluginAccess {
    ApiKey { key: String },
    Bearer { token: String },
    Basic { username: String, password: String },
}

impl MediaPluginAccess {
    fn credential(self) -> Result<host::Credential, LibraryError> {
        match self {
            Self::ApiKey { key } if !key.trim().is_empty() => Ok(host::Credential::ApiKey(key)),
            Self::Bearer { token } if !token.trim().is_empty() => {
                Ok(host::Credential::Bearer(token))
            }
            Self::Basic { username, password }
                if !username.is_empty() && !username.contains(':') && !password.is_empty() =>
            {
                Ok(host::Credential::Basic(
                    base64::engine::general_purpose::STANDARD
                        .encode(format!("{username}:{password}")),
                ))
            }
            _ => Err(LibraryError::InvalidInput),
        }
    }
}

#[derive(uniffi::Object)]
pub struct TroveMediaPreview {
    package: Mutex<Option<host::Package>>,
    info: MediaPluginInfo,
}

#[derive(uniffi::Object)]
pub struct TroveMediaIndex {
    repository: host::Repository,
    entries: Vec<host::RepositoryEntry>,
}

#[uniffi::export]
impl TroveMediaIndex {
    #[uniffi::constructor]
    pub async fn fetch(url: String, allow_local: bool) -> Result<Arc<Self>, LibraryError> {
        let repository = host::Repository::new(&url, allow_local)?;
        let entries = repository.index().await?;
        Ok(Arc::new(Self {
            repository,
            entries,
        }))
    }
    pub fn plugins(&self) -> Vec<String> {
        self.entries.iter().map(|e| e.id.clone()).collect()
    }
    pub async fn inspect(&self, index: u32) -> Result<Arc<TroveMediaPreview>, LibraryError> {
        let row = self
            .entries
            .get(index as usize)
            .ok_or(LibraryError::InvalidInput)?;
        Ok(inspect(self.repository.inspect(Some(row)).await?))
    }
}

fn inspect(package: host::Package) -> Arc<TroveMediaPreview> {
    let info = package.preview().into();
    Arc::new(TroveMediaPreview {
        package: Mutex::new(Some(package)),
        info,
    })
}

#[uniffi::export]
impl TroveMediaPreview {
    #[uniffi::constructor]
    pub fn local(manifest: String, script: Option<String>) -> Result<Arc<Self>, LibraryError> {
        Ok(inspect(host::Package::parse(&manifest, script.as_deref())?))
    }

    #[uniffi::constructor]
    pub async fn fetch(url: String, allow_local: bool) -> Result<Arc<Self>, LibraryError> {
        Ok(inspect(
            host::Repository::new(&url, allow_local)?
                .inspect(None)
                .await?,
        ))
    }

    pub fn info(&self) -> MediaPluginInfo {
        self.info.clone()
    }
}

enum Entry {
    Catalog(host::Episode),
    File(host::dav::DavEntry),
}

impl Entry {
    fn listing(&self) -> MediaListing {
        match self {
            Self::Catalog(e) => MediaListing {
                title: e.title.clone(),
                folder: false,
            },
            Self::File(e) => MediaListing {
                title: e.name.clone(),
                folder: e.is_dir,
            },
        }
    }
}

struct Installed {
    info: MediaPluginInfo,
    source: Arc<host::Source>,
}

#[derive(Default)]
struct Browser {
    next: u64,
    installed: BTreeMap<String, Installed>,
    inactive: BTreeMap<String, Receipt>,
    revision: u64,
    selected: Option<String>,
    entries: Vec<Arc<Entry>>,
    cursor: Option<String>,
    title: String,
    directory: String,
    closed: bool,
}

impl Browser {
    fn activate(&mut self, active: Active) {
        let mut info: MediaPluginInfo = (&active.info).into();
        info.key.clone_from(&active.key);
        self.inactive.remove(&active.key);
        if self.selected.as_ref() == Some(&active.key) {
            self.clear();
        }
        self.installed.insert(
            active.key,
            Installed {
                info,
                source: active.source,
            },
        );
    }

    fn begin(&mut self) -> Result<u64, LibraryError> {
        if self.closed {
            return Err(LibraryError::Closed);
        }
        self.next = self.next.checked_add(1).ok_or(LibraryError::Worker)?;
        Ok(self.next)
    }
    fn check(&self, ticket: u64) -> Result<(), LibraryError> {
        if self.closed || self.next != ticket {
            return Err(LibraryError::Cancelled);
        }
        Ok(())
    }
    fn entry(&self, revision: u64, index: u32) -> Result<Arc<Entry>, LibraryError> {
        if self.closed || self.revision != revision {
            return Err(LibraryError::Cancelled);
        }
        self.entries
            .get(index as usize)
            .cloned()
            .ok_or(LibraryError::NotFound)
    }

    fn clear(&mut self) {
        self.selected = None;
        self.cursor = None;
        self.entries.clear();
        self.title.clear();
        self.directory.clear();
    }
    fn publish(&mut self, tx: &watch::Sender<MediaBrowserState>) {
        self.revision = self.next;
        tx.send_replace(MediaBrowserState {
            revision: self.revision,
            selected: self.selected.clone(),
            plugins: self.installed.values().map(|i| i.info.clone()).collect(),
            inactive: self
                .inactive
                .values()
                .map(|r| MediaPluginInfo {
                    key: r.key.clone(),
                    id: r.id.clone(),
                    name: r.id.clone(),
                    version: r.version.clone(),
                    digest: r.digest.clone(),
                    base: Some(r.base.clone()),
                    domains: vec![],
                    capabilities: vec![],
                })
                .collect(),
            entries: self.entries.iter().map(|e| e.listing()).collect(),
            has_next: self.cursor.is_some(),
        });
    }
}

#[derive(uniffi::Object)]
pub struct TroveMediaBrowser {
    store: tokio::sync::Mutex<Option<Installations>>,
    library: Arc<TroveLibrary>,
    inner: Mutex<Browser>,
    tx: watch::Sender<MediaBrowserState>,
}

fn title_key(title: String) -> Result<host::MetadataLookupKey, LibraryError> {
    if title.trim().is_empty() || title.len() > 1024 {
        return Err(LibraryError::InvalidInput);
    }
    Ok(host::MetadataLookupKey::TitleHints {
        hints: host::TitleHints {
            title,
            aliases: vec![],
            authors: vec![],
            published_year: None,
            published_day: None,
            duration_ms: None,
            filename: None,
            language: None,
        },
    })
}

impl TroveMediaBrowser {
    async fn store(
        &self,
    ) -> Result<tokio::sync::MutexGuard<'_, Option<Installations>>, LibraryError> {
        let mut handle = self.store.lock().await;
        if self.lock().closed {
            return Err(LibraryError::Closed);
        }
        if handle.is_none() {
            let root = self
                .library
                .native_host()
                .ok_or(LibraryError::Unsupported)?
                .files()
                .root()
                .to_owned();
            let root = tokio::task::spawn_blocking(move || root.canonicalize())
                .await
                .map_err(|_| LibraryError::Worker)?
                .map_err(|_| LibraryError::Storage)?;
            let path = root.join("media-plugins");
            *handle = Some(Installations::open(path.join("config"), path.join("packages")).await?);
        }
        Ok(handle)
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Browser> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }

    async fn list(
        &self,
        id: String,
        title: String,
        directory: String,
        cursor: Option<String>,
    ) -> Result<(), LibraryError> {
        let (ticket, source, dav) = {
            let mut b = self.lock();
            let ticket = b.begin()?;
            let plugin = b.installed.get(&id).ok_or(LibraryError::NotFound)?;
            (
                ticket,
                plugin.source.clone(),
                plugin.info.capabilities.iter().any(|c| c == "webdav"),
            )
        };
        let (entries, cursor) = if dav {
            let rows = source.dav_list(&directory).await?;
            (
                rows.into_iter().map(|e| Arc::new(Entry::File(e))).collect(),
                None,
            )
        } else {
            let page = source.catalog(&title, cursor.as_deref()).await?;
            (
                page.items
                    .into_iter()
                    .map(|e| Arc::new(Entry::Catalog(e)))
                    .collect(),
                page.cursor,
            )
        };
        let mut b = self.lock();
        b.check(ticket)?;
        b.selected = Some(id);
        b.title = title;
        b.directory = directory;
        b.cursor = cursor;
        b.entries = entries;
        b.publish(&self.tx);
        Ok(())
    }
}

#[uniffi::export]
impl TroveMediaBrowser {
    #[uniffi::constructor]
    pub fn new(library: Arc<TroveLibrary>) -> Arc<Self> {
        Arc::new(Self {
            store: tokio::sync::Mutex::new(None),
            library,
            inner: Mutex::default(),
            tx: watch::channel(MediaBrowserState::default()).0,
        })
    }

    pub fn snapshot(&self) -> MediaBrowserState {
        self.tx.borrow().clone()
    }

    pub fn states(&self) -> BoxStream<'static, Result<MediaBrowserState, LibraryError>> {
        let mut rx = self.tx.subscribe();
        rx.mark_changed();
        Box::pin(futures::stream::unfold(rx, |mut rx| async move {
            rx.changed().await.ok()?;
            let state = rx.borrow_and_update().clone();
            Some((Ok(state), rx))
        }))
    }

    /// Synced preferences never authorize installation. Only this device's local
    /// receipts can restore exact, approved packages. Secrets are not persisted.
    pub async fn restore(&self) -> Result<(), LibraryError> {
        let guard = self.store().await?;
        let store = guard.as_ref().ok_or(LibraryError::Closed)?;
        let mut recovered = vec![];
        let mut inactive = BTreeMap::new();
        for receipt in store.list().await? {
            if self.lock().installed.contains_key(&receipt.key) {
                continue;
            }
            if receipt.authentication == Authentication::None
                && let Ok(active) = store.reopen(&receipt.key, None).await
            {
                recovered.push(active);
                continue;
            }
            inactive.insert(receipt.key.clone(), receipt);
        }
        let mut b = self.lock();
        b.begin()?;
        for active in recovered {
            b.activate(active);
        }
        b.inactive = inactive;
        b.publish(&self.tx);
        Ok(())
    }

    pub async fn unlock(&self, key: String, access: MediaPluginAccess) -> Result<(), LibraryError> {
        let guard = self.store().await?;
        let store = guard.as_ref().ok_or(LibraryError::Closed)?;
        if !self.lock().inactive.contains_key(&key) {
            return Err(LibraryError::NotFound);
        }
        let active = store.reopen(&key, Some(access.credential()?)).await?;
        let mut b = self.lock();
        b.begin()?;
        b.activate(active);
        b.publish(&self.tx);
        Ok(())
    }

    /// Install exactly the inert bytes that were shown, after a successful read-only trial.
    pub async fn install(
        &self,
        preview: Arc<TroveMediaPreview>,
        grant: MediaPluginGrant,
        trial_title: String,
    ) -> Result<String, LibraryError> {
        let guard = self.store().await?;
        let store = guard.as_ref().ok_or(LibraryError::Closed)?;
        let info = preview.info();
        let trial = if info.capabilities.iter().any(|s| s == "catalog") {
            host::Trial::Catalog
        } else if info.capabilities.iter().any(|s| s == "webdav") {
            host::Trial::WebDav
        } else {
            host::Trial::Metadata(Box::new(title_key(trial_title)?))
        };
        let credential = grant
            .access
            .map(MediaPluginAccess::credential)
            .transpose()?;
        let package = preview
            .package
            .lock()
            .map_err(|_| LibraryError::Worker)?
            .take()
            .ok_or(LibraryError::Cancelled)?;
        let approval = host::Approval {
            digest: grant.digest,
            instance: grant.instance,
            base: grant.base,
            allow_local: grant.allow_local,
            allow_post: grant.allow_post,
            scraper_id: grant.scraper_id,
        };
        let active = store.install(package, approval, credential, trial).await?;
        let key = active.key.clone();
        let mut b = self.lock();
        b.begin()?;
        b.activate(active);
        b.publish(&self.tx);
        Ok(key)
    }

    pub async fn disable(&self, id: String) -> Result<(), LibraryError> {
        let guard = self.store().await?;
        let store = guard.as_ref().ok_or(LibraryError::Closed)?;
        store.disable(&id).await?;
        let mut b = self.lock();
        b.begin()?;
        b.installed.remove(&id);
        b.inactive.remove(&id);
        if b.selected.as_ref() == Some(&id) {
            b.clear();
        }
        b.publish(&self.tx);
        Ok(())
    }

    pub async fn browse(&self, id: String, title: String) -> Result<(), LibraryError> {
        self.list(id, title, String::new(), None).await
    }

    pub async fn folder(&self, revision: u64, index: u32) -> Result<(), LibraryError> {
        let (id, path) = {
            let b = self.lock();
            let entry = b.entry(revision, index)?;
            let Entry::File(row) = entry.as_ref() else {
                return Err(LibraryError::InvalidInput);
            };
            if !row.is_dir {
                return Err(LibraryError::InvalidInput);
            }
            (
                b.selected.clone().ok_or(LibraryError::NotFound)?,
                row.path.clone(),
            )
        };
        self.list(id, String::new(), path, None).await
    }

    pub async fn next_page(&self, revision: u64) -> Result<(), LibraryError> {
        let (id, title, cursor) = {
            let b = self.lock();
            if b.revision != revision {
                return Err(LibraryError::Cancelled);
            }
            (
                b.selected.clone().ok_or(LibraryError::NotFound)?,
                b.title.clone(),
                b.cursor.clone().ok_or(LibraryError::NotFound)?,
            )
        };
        self.list(id, title, String::new(), Some(cursor)).await
    }

    pub async fn lookup(
        &self,
        id: String,
        title: String,
    ) -> Result<Vec<Arc<TroveMediaCandidate>>, LibraryError> {
        let (source, version) = {
            let b = self.lock();
            let plugin = b.installed.get(&id).ok_or(LibraryError::NotFound)?;
            (plugin.source.clone(), plugin.info.digest.clone())
        };
        let rows = source.lookup(title_key(title)?).await?;
        Ok(rows
            .into_iter()
            .map(|candidate| {
                Arc::new(TroveMediaCandidate {
                    provider: source.clone(),
                    version: version.clone(),
                    candidate,
                })
            })
            .collect())
    }

    pub async fn play(
        &self,
        revision: u64,
        index: u32,
        device: String,
    ) -> Result<Arc<TroveOnlinePlayback>, LibraryError> {
        let (ticket, entry) = {
            let mut b = self.lock();
            let entry = b.entry(revision, index)?;
            (b.begin()?, entry)
        };
        let opened = match entry.as_ref() {
            Entry::Catalog(e) => e.open().await?,
            Entry::File(e) => e.open().await?,
        };
        let session = opened.session.clone();
        let result = async {
            self.lock().check(ticket)?;
            let library = self.library.core_library().0;
            let binding = opened.register(&library, &entry.listing().title).await?;
            self.lock().check(ticket)?;
            let progress = library
                .media()
                .start(&binding.clip_id, &device, PlaybackStart::Resume)
                .await?;
            self.lock().check(ticket)?;
            Ok(Arc::new(TroveOnlinePlayback {
                library: self.library.clone(),
                media: Arc::new(TroveMediaSession {
                    inner: opened.session,
                }),
                work: binding.work_id,
                entry,
                progress,
            }))
        }
        .await;
        if result.is_err() {
            let _ = session.close().await;
        }
        result
    }

    pub async fn close(&self) {
        let mut store = self.store.lock().await;
        let plugins = {
            let mut b = self.lock();
            b.closed = true;
            b.clear();
            b.inactive.clear();
            let plugins = std::mem::take(&mut b.installed);
            b.publish(&self.tx);
            plugins
        };
        for plugin in plugins.into_values() {
            plugin.source.disable().await;
        }
        store.take();
    }
}

#[derive(uniffi::Object)]
pub struct TroveMediaCandidate {
    provider: Arc<host::Source>,
    version: String,
    candidate: host::Candidate,
}

#[uniffi::export]
impl TroveMediaCandidate {
    pub fn title(&self) -> String {
        self.candidate.title.clone()
    }
    pub fn summary(&self) -> Option<String> {
        self.candidate.summary.clone()
    }
}

#[derive(uniffi::Object)]
pub struct TroveOnlinePlayback {
    entry: Arc<Entry>,
    library: Arc<TroveLibrary>,
    media: Arc<TroveMediaSession>,
    work: String,
    progress: PlaybackSession,
}

#[uniffi::export]
impl TroveOnlinePlayback {
    pub fn title(&self) -> String {
        self.entry.listing().title
    }

    /// Use the native session's observation sequence, never the UI's display clock.
    pub async fn checkpoint(&self) -> Result<bool, LibraryError> {
        let snapshot = self.media.inner.snapshot();
        let Some(position) = snapshot.observed_position_us else {
            return Ok(false);
        };
        if snapshot.phase == weft_media::MediaPhase::Seeking {
            return Ok(false);
        }
        self.save(
            snapshot.sequence,
            position / 1000,
            snapshot.phase == weft_media::MediaPhase::Ended,
        )
        .await
    }
    pub fn media(&self) -> Arc<TroveMediaSession> {
        self.media.clone()
    }
    pub fn position_ms(&self) -> u64 {
        self.progress.position_ms
    }
    pub fn clip_id(&self) -> String {
        self.progress.clip_id.clone()
    }

    pub async fn save(
        &self,
        sequence: u64,
        position_ms: u64,
        completed: bool,
    ) -> Result<bool, LibraryError> {
        Ok(self
            .library
            .core_library()
            .0
            .media()
            .save(&self.progress, sequence, position_ms, completed)
            .await?)
    }

    /// Only an explicit user selection can write a proposed metadata patch.
    pub async fn accept(&self, candidate: Arc<TroveMediaCandidate>) -> Result<(), LibraryError> {
        if !candidate.provider.is_active() {
            return Err(LibraryError::Cancelled);
        }
        let id = candidate.provider.id().to_owned();
        let patch = MediaMetadata {
            provider: id.clone(),
            revision: candidate.version.clone(),
            title: Some(candidate.title()),
            summary: candidate.summary(),
        };
        let library = self.library.core_library().0;
        let media = library.media();
        let mut priority = media.metadata_priority().await?;
        if priority == MetadataPriority::default() {
            priority = MetadataPriority {
                title: vec![id.clone()],
                summary: vec![id],
            };
        }
        media
            .apply_metadata(&self.work, &[patch], &priority)
            .await?;
        Ok(())
    }
}
