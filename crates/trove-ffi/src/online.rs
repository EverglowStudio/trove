//! Native browser projections. UI handles contain no media URL, credentials or byte payload.
mod directory;
pub mod metadata;
pub mod nas;
pub use nas::*;
#[cfg(target_vendor = "apple")]
pub mod metal;
pub use metadata::*;
#[cfg(target_vendor = "apple")]
pub use metal::*;
pub mod offline;
mod pairing;
pub use pairing::TroveMediaPairing;
mod saved;
pub mod scraping;
pub use scraping::*;
pub mod subscriptions;
pub use subscriptions::*;
pub mod tracks;
use crate::{LibraryError, TroveLibrary, TroveMediaSession};
use host::installation::{Authentication, Installations, Installed as Active, Receipt};
pub use offline::TroveOfflineDownload;
use rust_runtime::BoxStream;
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};
use tokio::sync::watch;
use tracks::Tracks;
pub use tracks::{TroveCommentMatch, TroveCommentPage};
use trove_core::library::media::{PlaybackSession, PlaybackStart};
use trove_media_library as host;

// UniFFI can poll on a small Swift cooperative stack. Build and poll the
// catalog future on Rust's executor. Dropping the caller also cancels it.
async fn catalog_task<T, F>(start: impl FnOnce() -> F + Send + 'static) -> Result<T, LibraryError>
where
    T: Send + 'static,
    F: Future<Output = Result<T, LibraryError>> + Send + 'static,
{
    let task = weft_core::spawn(async move { Box::pin(start()).await });
    let _cancel = task.cancellation_token().drop_guard();
    task.wait().await.map_err(|_| LibraryError::Worker)?
}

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

#[derive(Clone)]
#[cfg_attr(feature = "apple-bindings", derive(uniffi::Record))]
pub struct MediaPluginInfo {
    pub key: String,
    pub id: String,
    pub name: String,
    pub version: String,
    pub digest: String,
    pub base: Option<String>,
    pub domains: Vec<String>,
    pub capabilities: Vec<String>,
    pub lookup_keys: Vec<String>,
}

impl MediaPluginInfo {
    fn supports(&self, capability: &str) -> bool {
        self.capabilities.iter().any(|c| c == capability)
    }

    fn supports_lookup(&self, kind: &str) -> bool {
        self.supports("lookupMetadata") && self.lookup_keys.iter().any(|k| k == kind)
    }
}

#[derive(Clone)]
#[cfg_attr(feature = "apple-bindings", derive(uniffi::Enum))]
pub enum MediaTrial {
    Catalog { title: String },
    WebDav,
    Metadata { query: MediaMetadataQuery },
    Danmaku { episode_key: String },
}

impl MediaTrial {
    fn checked(self, info: &MediaPluginInfo) -> Result<host::Trial, LibraryError> {
        match self {
            Self::Catalog { title } if info.supports("catalog") => {
                if title.is_empty() {
                    Ok(host::Trial::Catalog)
                } else {
                    Ok(host::Trial::Search(title))
                }
            }
            Self::WebDav if info.supports("webdav") => Ok(host::Trial::WebDav),
            Self::Metadata { query } => Ok(host::Trial::Metadata(Box::new(query.checked(info)?))),
            Self::Danmaku { episode_key } if info.supports("lookupDanmaku") => {
                Ok(host::Trial::Danmaku(episode_key))
            }
            _ => Err(LibraryError::Unsupported),
        }
    }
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
            lookup_keys: p.lookup_keys.clone(),
        }
    }
}

#[derive(Clone)]
#[cfg_attr(feature = "apple-bindings", derive(uniffi::Record))]
pub struct MediaListing {
    pub title: String,
    pub folder: bool,
}

#[derive(Clone, Default)]
#[cfg_attr(feature = "apple-bindings", derive(uniffi::Record))]
pub struct MediaBrowserState {
    pub closed: bool,
    pub revision: u64,
    pub plugins: Vec<MediaPluginInfo>,
    pub inactive: Vec<MediaPluginInfo>,
    pub selected: Option<String>,
    pub entries: Vec<MediaListing>,
    pub has_next: bool,
    pub has_parent: bool,
    pub can_watch_directory: bool,
}

#[derive(Clone)]
#[cfg_attr(feature = "apple-bindings", derive(uniffi::Record))]
pub struct MediaPluginGrant {
    pub digest: String,
    pub instance: String,
    pub base: String,
    pub allow_local: bool,
    pub allow_post: bool,
    pub scraper_id: Option<String>,
    pub access: Option<MediaPluginAccess>,
}

#[derive(Clone)]
#[cfg_attr(feature = "apple-bindings", derive(uniffi::Enum))]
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
                Ok(host::Credential::Basic { username, password })
            }
            _ => Err(LibraryError::InvalidInput),
        }
    }
}

#[cfg_attr(feature = "apple-bindings", derive(uniffi::Object))]
pub struct TroveMediaPreview {
    package: Mutex<Option<host::Package>>,
    info: MediaPluginInfo,
}

#[cfg_attr(feature = "apple-bindings", derive(uniffi::Object))]
pub struct TroveMediaIndex {
    repository: host::Repository,
    entries: Vec<host::RepositoryEntry>,
}

#[cfg_attr(feature = "apple-bindings", uniffi::export)]
impl TroveMediaIndex {
    #[cfg_attr(feature = "apple-bindings", uniffi::constructor)]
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

#[cfg_attr(feature = "apple-bindings", uniffi::export)]
impl TroveMediaPreview {
    #[cfg_attr(feature = "apple-bindings", uniffi::constructor)]
    pub fn local(manifest: String, script: Option<String>) -> Result<Arc<Self>, LibraryError> {
        Ok(inspect(host::Package::parse(&manifest, script.as_deref())?))
    }

    #[cfg_attr(feature = "apple-bindings", uniffi::constructor)]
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
    Collection(host::Episode),
    Catalog(host::Episode),
    File(host::dav::DavEntry),
    Saved {
        clip: String,
        target: crate::LibraryMediaOpenTarget,
        origin: Arc<TroveLibrary>,
    },
}

impl Entry {
    fn from_page(page: host::Page, collection: bool) -> (Vec<Arc<Entry>>, Option<String>) {
        let entries = page
            .items
            .into_iter()
            .map(|row| {
                Arc::new(if row.folder().unwrap_or(collection) {
                    Self::Collection(row)
                } else {
                    Self::Catalog(row)
                })
            })
            .collect();
        (entries, page.cursor)
    }

    fn listing(&self) -> MediaListing {
        match self {
            Self::Collection(row) => MediaListing {
                title: row.title.clone(),
                folder: true,
            },
            Self::Catalog(e) => MediaListing {
                title: e.title.clone(),
                folder: false,
            },
            Self::File(e) => MediaListing {
                title: e.name.clone(),
                folder: e.is_dir,
            },
            Self::Saved { target, .. } => MediaListing {
                title: target.display_name.clone(),
                folder: false,
            },
        }
    }
}

struct Installed {
    info: MediaPluginInfo,
    source: Arc<host::Source>,
}

struct ParentPage {
    collection: Option<Arc<Entry>>,
    entries: Vec<Arc<Entry>>,
    directory: String,
    cursor: Option<String>,
    title: String,
}

#[derive(Default)]
struct Browser {
    directory_stop: host::CancellationToken,
    directory_reads: Arc<tokio::sync::RwLock<()>>,
    imports: std::sync::Weak<NasImportSession>,
    collection: Option<Arc<Entry>>,
    show_all_downloads: bool,
    saved_origin: Option<Arc<TroveLibrary>>,
    sessions: Vec<std::sync::Weak<weft_media::MediaSession>>,
    overlays: Vec<std::sync::Weak<Tracks>>,
    parents: Vec<ParentPage>,
    next: u64,
    trials: BTreeMap<String, weft_core::CancellationToken>,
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
        info.name = format!("{} · {}", info.name, active.label);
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
        self.parents.clear();
        self.saved_origin = None;
        self.collection = None;
        self.selected = None;
        self.cursor = None;
        self.entries.clear();
        self.title.clear();
        self.directory.clear();
    }
    fn descend(&mut self) -> Result<(), LibraryError> {
        if self.parents.len() >= 32 {
            return Err(LibraryError::Busy);
        }
        self.parents.push(ParentPage {
            collection: self.collection.take(),
            entries: std::mem::take(&mut self.entries),
            directory: std::mem::take(&mut self.directory),
            cursor: self.cursor.take(),
            title: std::mem::take(&mut self.title),
        });
        Ok(())
    }
    fn publish(&mut self, tx: &watch::Sender<MediaBrowserState>) {
        self.revision = self.next;
        tx.send_replace(MediaBrowserState {
            closed: self.closed,
            revision: self.revision,
            selected: self.selected.clone(),
            plugins: self.installed.values().map(|i| i.info.clone()).collect(),
            inactive: self
                .inactive
                .values()
                .map(|r| MediaPluginInfo {
                    key: r.key.clone(),
                    id: r.id.clone(),
                    name: format!("{} · {}", r.id, r.instance),
                    version: r.version.clone(),
                    digest: r.digest.clone(),
                    base: Some(r.base.clone()),
                    domains: vec![],
                    capabilities: vec![],
                    lookup_keys: vec![],
                })
                .collect(),
            entries: self.entries.iter().map(|e| e.listing()).collect(),
            has_next: self.cursor.is_some(),
            has_parent: !self.parents.is_empty(),
            can_watch_directory: self.can_watch_directory(),
        });
    }
}

#[derive(Clone)]
#[cfg_attr(feature = "apple-bindings", derive(uniffi::Object))]
pub struct TroveMediaBrowser {
    pairing_stop: weft_core::CancellationToken,
    management: std::sync::Weak<crate::ui::AppCoordinator>,
    peers: Arc<tokio::sync::Mutex<BTreeMap<String, Arc<TroveLibrary>>>>,
    shutdown: Arc<std::sync::OnceLock<weft_core::task::Owned<bool>>>,
    authority: Arc<MediaAuthority>,
    store: Arc<tokio::sync::Mutex<Option<Installations>>>,
    subscriptions: Arc<TroveSubscriptions>,
    library: Arc<TroveLibrary>,
    inner: Arc<Mutex<Browser>>,
    tx: watch::Sender<MediaBrowserState>,
}

#[derive(Default)]
struct MediaAuthority(tokio::sync::RwLock<bool>);

impl MediaAuthority {
    async fn enter(&self) -> Result<tokio::sync::RwLockReadGuard<'_, bool>, LibraryError> {
        let guard = self.0.read().await;
        if *guard {
            return Err(LibraryError::Closed);
        }
        Ok(guard)
    }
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
    pub(crate) fn with_management(
        library: Arc<TroveLibrary>,
        management: std::sync::Weak<crate::ui::AppCoordinator>,
    ) -> Arc<Self> {
        Arc::new(Self {
            pairing_stop: weft_core::CancellationToken::new(),
            management,
            peers: Arc::default(),
            shutdown: Arc::default(),
            authority: Arc::default(),
            store: Arc::default(),
            subscriptions: TroveSubscriptions::new(library.clone()),
            library,
            inner: Arc::default(),
            tx: watch::channel(MediaBrowserState::default()).0,
        })
    }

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

    async fn open_collection(
        &self,
        ticket: u64,
        entry: Arc<Entry>,
        cursor: Option<String>,
    ) -> Result<(), LibraryError> {
        let Entry::Collection(row) = entry.as_ref() else {
            return Err(LibraryError::InvalidInput);
        };
        let page = row.chapters_page(cursor.as_deref()).await?;
        let mut b = self.lock();
        b.check(ticket)?;
        if cursor.is_none() {
            b.descend()?;
        }
        b.collection = Some(entry);
        let (entries, cursor) = Entry::from_page(page, false);
        b.entries = entries;
        b.cursor = cursor;
        b.publish(&self.tx);
        Ok(())
    }

    async fn list(
        &self,
        id: String,
        title: String,
        directory: String,
        cursor: Option<String>,
    ) -> Result<(), LibraryError> {
        let (ticket, source, dav, detail) = {
            let mut b = self.lock();
            let ticket = b.begin()?;
            let plugin = b.installed.get(&id).ok_or(LibraryError::NotFound)?;
            (
                ticket,
                plugin.source.clone(),
                plugin.info.capabilities.iter().any(|c| c == "webdav"),
                plugin.info.capabilities.iter().any(|c| c == "detail"),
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
            Entry::from_page(page, detail)
        };
        let mut b = self.lock();
        b.check(ticket)?;
        if directory.is_empty() {
            b.parents.clear();
            b.collection = None;
        } else {
            b.descend()?;
        }
        b.selected = Some(id);
        b.title = title;
        b.directory = directory;
        b.cursor = cursor;
        b.entries = entries;
        b.publish(&self.tx);
        Ok(())
    }
}

#[cfg_attr(feature = "apple-bindings", uniffi::export)]
impl TroveMediaBrowser {
    #[cfg_attr(feature = "apple-bindings", uniffi::constructor)]
    pub fn new(library: Arc<TroveLibrary>) -> Arc<Self> {
        Self::with_management(library, std::sync::Weak::new())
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
        trial: MediaTrial,
    ) -> Result<String, LibraryError> {
        let info = preview.info();
        let trial = trial.checked(&info)?;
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
        let key = approval.account_key(&info.id, credential.as_ref())?;
        let stop = weft_core::CancellationToken::new();
        let _cancel = stop.clone().drop_guard();
        {
            let mut state = self.lock();
            if state.closed {
                return Err(LibraryError::Closed);
            }
            if state.trials.contains_key(&key) {
                return Err(LibraryError::Busy);
            }
            state.trials.insert(key.clone(), stop.clone());
        }
        // The owner drains the trial even if the Swift observer disappears.
        // Only opening the local store needs the global lock.
        let owner = self.clone();
        tokio::spawn(async move {
            let result = async {
                let _admission = owner.authority.enter().await?;
                let store = owner.store().await?.clone().ok_or(LibraryError::Closed)?;
                let active = store
                    .install_until(package, approval, credential, trial, stop.cancelled())
                    .await?;
                owner.prune_comments().await;
                let mut b = owner.lock();
                b.begin()?;
                if !active.source.is_active() {
                    return Err(LibraryError::Cancelled);
                }
                b.activate(active);
                b.publish(&owner.tx);
                Ok(key.clone())
            }
            .await;
            owner.lock().trials.remove(&key);
            result
        })
        .await
        .map_err(|_| LibraryError::Worker)?
    }

    pub async fn disable(&self, id: String) -> Result<(), LibraryError> {
        // Revocation owns the entire transition, including live overlays
        // and the browser snapshot, even if the observer goes away.
        let owner = self.clone();
        tokio::spawn(async move { owner.disable_source(id).await })
            .await
            .map_err(|_| LibraryError::Worker)?
    }
}

impl TroveMediaBrowser {
    async fn disable_source(&self, id: String) -> Result<(), LibraryError> {
        let _admission = self.authority.enter().await?;
        if let Some(stop) = self.lock().trials.get(&id) {
            stop.cancel();
        }
        let guard = self.store().await?;
        let store = guard.as_ref().ok_or(LibraryError::Closed)?;
        let result = store.disable(&id).await;
        self.prune_comments().await;
        result?;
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
}

#[cfg_attr(feature = "apple-bindings", uniffi::export)]
impl TroveMediaBrowser {
    pub async fn browse(&self, id: String, title: String) -> Result<(), LibraryError> {
        self.list(id, title, String::new(), None).await
    }

    pub async fn folder(&self, revision: u64, index: u32) -> Result<(), LibraryError> {
        let (selected, ticket) = {
            let mut b = self.lock();
            let entry = b.entry(revision, index)?;
            (entry, b.begin()?)
        };
        if matches!(selected.as_ref(), Entry::Collection(_)) {
            return self.open_collection(ticket, selected, None).await;
        }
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

    pub fn parent(&self, revision: u64) -> Result<(), LibraryError> {
        let mut b = self.lock();
        if b.revision != revision {
            return Err(LibraryError::Cancelled);
        }
        b.begin()?;
        let page = b.parents.pop().ok_or(LibraryError::NotFound)?;
        b.collection = page.collection;
        b.title = page.title;
        b.directory = page.directory;
        b.cursor = page.cursor;
        b.entries = page.entries;
        b.publish(&self.tx);
        Ok(())
    }

    pub async fn next_page(&self, revision: u64) -> Result<(), LibraryError> {
        let (id, title, cursor, collection, all, origin) = {
            let mut b = self.lock();
            if b.revision != revision {
                return Err(LibraryError::Cancelled);
            }
            let collection = if let Some(entry) = b.collection.clone() {
                Some((b.begin()?, entry))
            } else {
                None
            };
            (
                b.selected.clone(),
                b.title.clone(),
                b.cursor.clone().ok_or(LibraryError::NotFound)?,
                collection,
                b.show_all_downloads,
                b.saved_origin.clone(),
            )
        };
        if let Some((ticket, entry)) = collection {
            return self.open_collection(ticket, entry, Some(cursor)).await;
        }
        if id.is_none() {
            let origin = origin.ok_or(LibraryError::NotFound)?;
            let ticket = self.lock().begin()?;
            return self.list_saved(ticket, origin, cursor, all).await;
        }
        self.list(
            id.ok_or(LibraryError::NotFound)?,
            title,
            String::new(),
            Some(cursor),
        )
        .await
    }

    pub async fn adjacent(
        &self,
        current: Arc<TroveOnlinePlayback>,
        forward: bool,
        device: String,
    ) -> Result<Option<Arc<TroveOnlinePlayback>>, LibraryError> {
        let (revision, index) = {
            let b = self.lock();
            let i = b
                .entries
                .iter()
                .position(|e| Arc::ptr_eq(e, &current.entry))
                .ok_or(LibraryError::Cancelled)?;
            let Some(next) = (if forward {
                i.checked_add(1)
            } else {
                i.checked_sub(1)
            }) else {
                return Ok(None);
            };
            let Some(row) = b.entries.get(next) else {
                return Ok(None);
            };
            if row.listing().folder {
                return Ok(None);
            }
            (
                b.revision,
                u32::try_from(next).map_err(|_| LibraryError::Busy)?,
            )
        };
        self.play(revision, index, device).await.map(Some)
    }

    pub async fn play(
        &self,
        revision: u64,
        index: u32,
        device: String,
    ) -> Result<Arc<TroveOnlinePlayback>, LibraryError> {
        let owner = self.clone();
        catalog_task(move || async move {
            let (ticket, entry) = {
                let mut b = owner.lock();
                let entry = b.entry(revision, index)?;
                (b.begin()?, entry)
            };
            let opened = match entry.as_ref() {
                Entry::Collection(_) => return Err(LibraryError::InvalidInput),
                Entry::Catalog(e) => e.open().await?,
                Entry::File(e) => e.open().await?,
                Entry::Saved { .. } => return owner.play_saved(ticket, entry, &device).await,
            };
            let session = opened.session.clone();
            let result = async {
                owner.lock().check(ticket)?;
                let library = owner.library.core_library().0;
                let _admission = owner.authority.enter().await?;
                let binding = opened.register(&library, &entry.listing().title).await?;
                let tracks = Arc::new(Tracks::load(&entry, &binding.clip_id).await?);
                owner.lock().check(ticket)?;
                let progress = library
                    .media()
                    .start(&binding.clip_id, &device, PlaybackStart::Resume)
                    .await?;
                owner.track(ticket, &opened.session, &tracks)?;
                Ok(Arc::new(TroveOnlinePlayback {
                    authority: owner.authority.clone(),
                    library: owner.library.clone(),
                    comment_scope: opened.comment_scope(&binding.clip_id),
                    media: Arc::new(TroveMediaSession {
                        inner: opened.session,
                    }),
                    work: Some(binding.work_id),
                    tracks,
                    _local: None,
                    entry,
                    progress,
                }))
            }
            .await;
            if result.is_err() {
                let _ = session.close().await;
            }
            result
        })
        .await
    }

    pub async fn close(&self) {
        let _ = self.drain().await;
    }
}

impl TroveMediaBrowser {
    fn track(
        &self,
        ticket: u64,
        session: &Arc<weft_media::MediaSession>,
        tracks: &Arc<Tracks>,
    ) -> Result<(), LibraryError> {
        let mut b = self.lock();
        b.check(ticket)?;
        b.sessions.retain(|s| s.strong_count() > 0);
        b.sessions.push(Arc::downgrade(session));
        b.overlays.retain(|o| o.strong_count() > 0);
        b.overlays.push(Arc::downgrade(tracks));
        Ok(())
    }

    pub(crate) async fn drain(&self) -> bool {
        self.shutdown
            .get_or_init(|| {
                {
                    let mut state = self.lock();
                    state.closed = true;
                    self.pairing_stop.cancel();
                    for stop in state.trials.values() {
                        stop.cancel();
                    }
                }
                let owner = self.clone();
                weft_core::task::Owned::observe(async move { owner.finish_close().await }, || false)
            })
            .wait()
            .await
    }

    async fn finish_close(&self) -> bool {
        self.stop_directory_updates().await;
        let imports = self.lock().imports.upgrade();
        if let Some(imports) = imports {
            imports.close().await;
        }
        *self.authority.0.write().await = true;
        let mut store = self.store.lock().await;
        let (plugins, sessions) = {
            let mut b = self.lock();
            b.closed = true;
            b.clear();
            b.inactive.clear();
            let plugins = std::mem::take(&mut b.installed);
            b.publish(&self.tx);
            (plugins, std::mem::take(&mut b.sessions))
        };
        let mut clean = self.subscriptions.shutdown().await.is_ok();
        for plugin in plugins.into_values() {
            plugin.source.disable().await;
        }
        for session in sessions.into_iter().filter_map(|s| s.upgrade()) {
            clean &= session.close().await.is_ok_and(|r| r == Default::default());
        }
        let peers = std::mem::take(&mut *self.peers.lock().await);
        for peer in peers.into_values() {
            let report = peer.close().await;
            clean &= report.media_drained
                && report.first_error.is_none()
                && report.cleanup_errors.is_empty();
        }
        store.take();
        clean
    }
}

#[derive(Clone)]
#[cfg_attr(feature = "apple-bindings", derive(uniffi::Object))]
pub struct TroveOnlinePlayback {
    comment_scope: String,
    authority: Arc<MediaAuthority>,
    entry: Arc<Entry>,
    library: Arc<TroveLibrary>,
    media: Arc<TroveMediaSession>,
    work: Option<String>,
    tracks: Arc<Tracks>,
    _local: Option<Arc<crate::TroveLibraryMedia>>,
    progress: PlaybackSession,
}

#[cfg_attr(feature = "apple-bindings", uniffi::export)]
impl TroveOnlinePlayback {
    pub fn title(&self) -> String {
        self.entry.listing().title
    }

    pub fn is_local(&self) -> bool {
        self.is_filed() && !self.library.is_remote_media()
    }

    pub fn is_filed(&self) -> bool {
        self.work.is_none()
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
        let owner = self.clone();
        catalog_task(move || async move {
            let _admission = owner.authority.enter().await?;
            owner.library.verify_pairing_live().await?;
            Ok(owner
                .library
                .core_library()
                .0
                .media()
                .save(&owner.progress, sequence, position_ms, completed)
                .await?)
        })
        .await
    }
}
