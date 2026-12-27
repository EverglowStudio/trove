//! Native host for individually approved media catalogs and metadata sources.
//! Media addresses and credentials stay inside the Rust host, never in Item IDs.
pub mod dav;
pub mod installation;
mod network;
mod package;
mod registry;
pub mod timeline;

pub use network::Credential;
use network::Transport;
pub use package::{Approval, Package, Preview};
pub use registry::{Repository, RepositoryEntry, Slot, Trial};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    collections::HashSet,
    sync::{Arc, Weak},
};
use tokio::sync::RwLock;
use trove_core::library::media::{
    MediaMetadata,
    metadata::{
        EnrichmentAuthor, EnrichmentCandidatePatch,
        scoring::{DistanceScore, WorkScoringContext, apply_dual_threshold_gate},
    },
};
pub use trove_integration_protocol::{MetadataLookupKey, TitleHints};
pub use trove_media_script::CancellationToken;
use trove_media_script::{Limits, ScriptError};
use url::Url;
use weft_media::{MediaSession, SourceIdentity};

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum Error {
    #[error("invalid media package or result")]
    Invalid,
    #[error("operation not authorized")]
    Denied,
    #[error("plugin no longer active")]
    Disabled,
    #[error("operation not supported by the selected source")]
    Unsupported,
    #[error("authentication required")]
    Login,
    #[error("source rate limited")]
    Limited,
    #[error("bounded response exceeded")]
    Budget,
    #[error("media request failed")]
    Transport,
    #[error("source has no reliable version")]
    Unversioned,
    #[error("script failed: {0}")]
    Script(#[from] ScriptError),
    #[error("media library unavailable")]
    Library,
}

pub type Result<T> = std::result::Result<T, Error>;

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct LookupRow {
    pub id: String,
    pub title: String,
    pub summary: Option<String>,
    pub source_url: Option<String>,
    pub year: Option<u16>,
    pub poster: Option<String>,
    #[serde(default)]
    authors: Vec<EnrichmentAuthor>,
    #[serde(default)]
    confidence_bps: Option<u16>,
    duration_ms: Option<u64>,
}

/// Only the package instance and the actual request supply provenance and match kind.
#[derive(Clone, Debug, PartialEq)]
pub struct Candidate {
    pub id: String,
    pub title: String,
    pub year: Option<u16>,
    pub poster: Option<String>,
    pub patch: EnrichmentCandidatePatch,
    pub score: DistanceScore,
}

impl Candidate {
    pub fn approved(&self, version: &str) -> Result<MediaMetadata> {
        let provider = self.patch.provider_id.clone().ok_or(Error::Invalid)?;
        let evidence = self
            .patch
            .digest("media", &provider, Some(&self.id))
            .map_err(|_| Error::Invalid)?;
        Ok(MediaMetadata {
            provider,
            revision: format!("{version}:{evidence}"),
            title: self.patch.title.clone(),
            summary: self.patch.summary.clone(),
        })
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Entry {
    folder: Option<bool>,
    key: String,
    title: String,
    work: Option<String>,
    season: Option<String>,
    cut: Option<String>,
    episode: Option<String>,
    timeline_key: Option<String>,
    source_url: Option<String>,
    stream: Option<String>,
    subtitle: Option<String>,
    danmaku: Option<String>,
}

#[derive(Clone)]
pub struct Episode {
    pub key: String,
    pub title: String,
    pub source_url: Option<String>,
    work: String,
    season: String,
    cut: String,
    episode: String,
    timeline_key: Option<String>,
    stream: Option<Url>,
    subtitle: Option<Url>,
    danmaku: Option<Url>,
    owner: Arc<Source>,
}

pub struct Page {
    pub items: Vec<Episode>,
    pub cursor: Option<String>,
}

pub struct Opened {
    comment_revision: blake3::Hash,
    pub session: Arc<MediaSession>,
    pub source: trove_core::library::media::MediaSource,
}

impl Opened {
    /// A strong ETag is scoped to its resource. Keep the address and the
    /// playback grant out of item state, receipts and third-party calls.
    pub fn comment_scope(&self, clip: &str) -> String {
        let identity = &self.session.snapshot().source.identity;
        let scope = installation::Installations::comment_scope(clip, identity);
        let mut digest = blake3::Hasher::new();
        digest.update(scope.as_bytes());
        digest.update(self.comment_revision.as_bytes());
        digest.finalize().to_hex().to_string()
    }

    /// Call only on an explicit library action. Merely browsing never writes Items.
    pub async fn register(
        &self,
        library: &trove_core::library::Library,
        title: &str,
    ) -> Result<trove_core::library::media::MediaBinding> {
        let media = library.media();
        media.initialize().await.map_err(|_| Error::Library)?;
        media
            .register(&self.source, title)
            .await
            .map_err(|_| Error::Library)
    }
}

impl Episode {
    pub fn has_timeline_key(&self) -> bool {
        self.timeline_key.is_some()
    }

    /// Both plugins must supply the same namespaced edition and time base.
    /// Provider-local episode numbers and titles do not establish a match.
    pub fn same_timeline(&self, other: &Self) -> bool {
        self.timeline_key.is_some() && self.timeline_key == other.timeline_key
    }

    pub async fn subtitle(&self) -> Result<Option<String>> {
        let Some(url) = self.subtitle.as_ref() else {
            return Ok(None);
        };
        let _lease = self.owner.lease().await?;
        let text = self.owner.http.text(url.as_str(), 8 << 20).await?;
        self.owner.check()?;
        Ok(Some(text))
    }

    pub async fn sidecar(&self, clip_id: &str) -> Result<Option<timeline::Track>> {
        let Some(url) = self.danmaku.as_ref() else {
            return Ok(None);
        };
        let _lease = self.owner.lease().await?;
        let bytes = self.owner.http.sidecar(url.as_str()).await?;
        let track =
            timeline::Track::parse_xml(clip_id, "sidecar", &bytes).map_err(|_| Error::Invalid)?;
        self.owner.check()?;
        Ok(Some(track))
    }

    /// Directory packages distinguish files and folders at every depth.
    pub fn folder(&self) -> Option<bool> {
        self.owner
            .package
            .directory
            .as_ref()
            .map(|_| self.key.starts_with("folder:"))
    }

    pub async fn chapters(&self) -> Result<Page> {
        self.chapters_page(None).await
    }

    pub async fn chapters_page(&self, cursor: Option<&str>) -> Result<Page> {
        self.chapters_until(cursor, &self.owner.cancel).await
    }

    pub async fn chapters_until(
        &self,
        cursor: Option<&str>,
        stop: &CancellationToken,
    ) -> Result<Page> {
        if self.folder() == Some(false) {
            return Err(Error::Unsupported);
        }
        if cursor.is_some_and(|s| s.is_empty() || s.len() > 1024) {
            return Err(Error::Invalid);
        }
        let source = &self.owner;
        let _lease = source.lease().await?;
        let value = source
            .call_until("detail", json!({"key":self.key,"cursor":cursor}), stop)
            .await?;
        if string(&value, "key")? != self.key {
            return Err(Error::Invalid);
        }
        let mut page = source.page(value, cursor)?;
        // A directory entry keeps its identity regardless of the route used to find it.
        if self.folder().is_some() {
            return Ok(page);
        }
        for episode in &mut page.items {
            episode.work = self.work.clone();
        }
        Ok(page)
    }

    pub async fn comments_until(
        &self,
        clip_id: &str,
        stop: &CancellationToken,
    ) -> Result<timeline::Track> {
        self.owner.comments_until(clip_id, &self.key, stop).await
    }

    pub async fn open(&self) -> Result<Opened> {
        let plugin = &self.owner;
        let _lease = plugin.lease().await?;
        if self.folder() == Some(true) {
            return Err(Error::Unsupported);
        }
        let (url, download) = match &self.stream {
            Some(url) => (url.clone(), None),
            None => {
                let stream = plugin
                    .call("resolveStream", json!({"key": self.key}))
                    .await?;
                if let Some(directory) = &plugin.package.directory {
                    directory.resolve(&plugin.http, &self.key, stream).await?
                } else {
                    (plugin.http.media_address(string(&stream, "url")?)?, None)
                }
            }
        };
        let source_id = format!("{}:{}", plugin.instance, self.key);
        let mut evidence = blake3::Hasher::new();
        for field in [
            plugin.approval.as_str(),
            self.timeline_key.as_deref().unwrap_or_default(),
            url.as_str(),
        ] {
            evidence.update(&(field.len() as u64).to_le_bytes());
            evidence.update(field.as_bytes());
        }
        let comment_revision = evidence.finalize();
        let session = plugin.http.media(url, &source_id, download).await?;
        let SourceIdentity::Versioned { version, .. } = session.snapshot().source.identity else {
            return Err(Error::Unversioned);
        };
        if let Err(err) = plugin.check() {
            let _ = session.close().await;
            return Err(err);
        }
        let source = trove_core::library::media::MediaSource {
            instance: plugin.instance.clone(),
            work: self.work.clone(),
            season: self.season.clone(),
            episode: self.episode.clone(),
            cut: self.cut.clone(),
            source: self.key.clone(),
            revision: blake3::hash(version.as_bytes()).to_hex().to_string(),
        };
        let mut live = plugin.sessions.lock().await;
        live.retain(|s| s.strong_count() > 0);
        live.push(Arc::downgrade(&session));
        Ok(Opened {
            session,
            source,
            comment_revision,
        })
    }
}

pub struct Source {
    instance: String,
    approval: String,
    scraper_id: Option<String>,
    package: Package,
    http: Arc<Transport>,
    cancel: CancellationToken,
    calls: RwLock<()>,
    sessions: tokio::sync::Mutex<Vec<Weak<MediaSession>>>,
}

fn string<'a>(value: &'a Value, key: &str) -> Result<&'a str> {
    value
        .get(key)
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .ok_or(Error::Invalid)
}

fn public_id(s: &str) -> bool {
    !s.is_empty() && s.len() <= 192 && s.chars().all(|c| c.is_alphanumeric() || "-_.:".contains(c))
}

fn validate_label(label: &str) -> Result<()> {
    if label.trim().is_empty() || label.len() > 1024 || label.chars().any(char::is_control) {
        return Err(Error::Invalid);
    }
    Ok(())
}

fn public_link(value: Option<String>) -> Result<Option<String>> {
    value
        .map(|s| {
            let url = Url::parse(&s).map_err(|_| Error::Invalid)?;
            if !matches!(url.scheme(), "https" | "http")
                || url.host().is_none()
                || !url.username().is_empty()
                || url.password().is_some()
                || url.query().is_some()
                || url.fragment().is_some()
            {
                return Err(Error::Invalid);
            }
            Ok(s)
        })
        .transpose()
}

impl Source {
    /// Opaque local account identity used by the comment timeline.
    pub fn instance_key(&self) -> &str {
        &self.instance
    }

    pub fn check_comment_key(key: &str) -> Result<()> {
        if public_id(key) {
            Ok(())
        } else {
            Err(Error::Invalid)
        }
    }

    /// A comment identifier is never a stream or a catalog URL.
    pub async fn comments_until(
        &self,
        clip_id: &str,
        episode_key: &str,
        stop: &CancellationToken,
    ) -> Result<timeline::Track> {
        if !self
            .package
            .capabilities
            .iter()
            .any(|c| c == "lookupDanmaku")
        {
            return Err(Error::Unsupported);
        }
        Self::check_comment_key(episode_key)?;
        let _lease = self.lease().await?;
        let key = MetadataLookupKey::CanonicalExternalId {
            provider: self.id().into(),
            key: episode_key.into(),
        };
        let value = self
            .call_until("lookupDanmaku", json!({"key":key}), stop)
            .await?;
        if string(&value, "id")? != episode_key {
            return Err(Error::Invalid);
        }
        let track =
            timeline::Track::parse_xml(clip_id, &self.instance, string(&value, "xml")?.as_bytes())
                .map_err(|_| Error::Invalid)?;
        self.check()?;
        Ok(track)
    }

    pub fn id(&self) -> &str {
        &self.package.id
    }

    /// Only directory packages and native WebDAV mounts allow folder rechecks.
    pub fn is_directory(&self) -> bool {
        self.package.directory.is_some() || self.package.capabilities.iter().any(|c| c == "webdav")
    }

    pub fn is_active(&self) -> bool {
        !self.cancel.is_cancelled()
    }

    async fn lease(&self) -> Result<tokio::sync::RwLockReadGuard<'_, ()>> {
        let guard = self.calls.read().await;
        self.check()?;
        Ok(guard)
    }

    fn check(&self) -> Result<()> {
        if self.is_active() {
            Ok(())
        } else {
            Err(Error::Disabled)
        }
    }

    /// Old handles cannot admit further work after this point.
    pub async fn disable(&self) {
        self.cancel.cancel();
        drop(self.calls.write().await);
        self.http.drain().await;
        let mut sessions = self.sessions.lock().await;
        for session in sessions.iter().filter_map(Weak::upgrade) {
            let _ = session.close().await;
        }
        sessions.clear();
    }

    async fn call(&self, entry: &str, query: Value) -> Result<Value> {
        self.call_until(entry, query, &self.cancel).await
    }

    async fn call_until(
        &self,
        entry: &str,
        query: Value,
        stop: &CancellationToken,
    ) -> Result<Value> {
        if stop.is_cancelled() {
            return Err(Error::Disabled);
        }
        if !self.package.capabilities.iter().any(|c| c == entry) {
            return Err(Error::Unsupported);
        }
        let value = if let Some(script) = &self.package.script {
            let http = self.http.clone();
            let directory = self.package.directory.clone();
            let config =
                json!({"baseUrl":http.base(), "provider": self.id(),"scraperId":self.scraper_id});
            let scope = self.cancel.child_token();
            let script = trove_media_script::run(
                script,
                entry,
                query,
                config,
                Limits::default(),
                scope.clone(),
                move |request| {
                    let http = http.clone();
                    let directory = directory.clone();
                    async move { http.script(request, directory.as_deref()).await }
                },
            );
            tokio::pin!(script);
            // Cancelling a VM is a request. Keep its source lease until the
            // interpreter and any in-flight transport have actually stopped.
            tokio::select! {biased;
                _=stop.cancelled()=>{scope.cancel();let _=script.await;Err(Error::Disabled)}
                value=&mut script=>value.map_err(Error::from),
            }
        } else {
            tokio::select! {biased;
                _=stop.cancelled()=>Err(Error::Disabled),
                value=self.package.evaluate(&self.http, entry, &query)=>value,
            }
        };
        self.check()?;
        value
    }

    pub async fn catalog(self: &Arc<Self>, title: &str, cursor: Option<&str>) -> Result<Page> {
        self.browse(title, cursor, None).await
    }

    pub async fn browse(
        self: &Arc<Self>,
        title: &str,
        cursor: Option<&str>,
        category: Option<&str>,
    ) -> Result<Page> {
        self.browse_until(title, cursor, category, &self.cancel)
            .await
    }

    pub async fn browse_until(
        self: &Arc<Self>,
        title: &str,
        cursor: Option<&str>,
        category: Option<&str>,
        stop: &CancellationToken,
    ) -> Result<Page> {
        let _lease = self.lease().await?;
        if category.is_some_and(|s| !public_id(s))
            || title.len() > 1024
            || cursor.is_some_and(|v| v.len() > 1024)
        {
            return Err(Error::Invalid);
        }
        let page = self
            .call_until(
                "catalog",
                json!({"title":title,"cursor":cursor,"category":category}),
                stop,
            )
            .await?;
        self.page(page, cursor)
    }

    fn page(self: &Arc<Self>, page: Value, previous: Option<&str>) -> Result<Page> {
        let rows = page["items"].as_array().ok_or(Error::Invalid)?;
        if rows.len() > 128 {
            return Err(Error::Budget);
        }
        let mut seen = HashSet::new();
        let mut items = Vec::with_capacity(rows.len());
        for value in rows {
            let row: Entry = serde_json::from_value(value.clone()).map_err(|_| Error::Invalid)?;
            if !public_id(&row.key) || !seen.insert(row.key.clone()) {
                return Err(Error::Invalid);
            }
            if self.package.directory.is_some() {
                let prefix = if row.folder.ok_or(Error::Invalid)? {
                    "folder:"
                } else {
                    "file:"
                };
                if row.key.strip_prefix(prefix).is_none_or(str::is_empty)
                    || row.stream.is_some()
                    || row.subtitle.is_some()
                    || row.danmaku.is_some()
                    || row.source_url.is_some()
                {
                    return Err(Error::Invalid);
                }
            } else if row.folder.is_some() {
                return Err(Error::Invalid);
            }
            validate_label(&row.title)?;
            let stream = row
                .stream
                .as_deref()
                .map(|s| self.http.media_address(s))
                .transpose()?;
            if [&row.work, &row.season, &row.cut, &row.episode]
                .into_iter()
                .flatten()
                .any(|s| !public_id(s))
            {
                return Err(Error::Invalid);
            }
            if row.timeline_key.as_deref().is_some_and(|key| {
                !public_id(key) || key.split(':').count() < 3 || key.split(':').any(str::is_empty)
            }) {
                return Err(Error::Invalid);
            }
            items.push(Episode {
                timeline_key: row.timeline_key,
                work: row.work.unwrap_or_else(|| row.key.clone()),
                season: row.season.unwrap_or_else(|| "default".into()),
                episode: row.episode.unwrap_or_else(|| row.key.clone()),
                cut: row.cut.unwrap_or_else(|| "original".into()),
                key: row.key,
                title: row.title,
                source_url: public_link(row.source_url)?,
                subtitle: row
                    .subtitle
                    .as_deref()
                    .map(|s| self.http.address(s))
                    .transpose()?,
                danmaku: row
                    .danmaku
                    .as_deref()
                    .map(|s| self.http.address(s))
                    .transpose()?,
                stream,
                owner: self.clone(),
            });
        }
        let cursor = match &page["cursor"] {
            Value::Null => None,
            Value::String(s)
                if !s.is_empty() && s.len() <= 1024 && previous != Some(s.as_str()) =>
            {
                Some(s.clone())
            }
            _ => return Err(Error::Invalid),
        };
        self.check()?;
        Ok(Page { items, cursor })
    }

    pub async fn lookup(&self, key: MetadataLookupKey) -> Result<Vec<Candidate>> {
        let _lease = self.lease().await?;
        if let MetadataLookupKey::ContentHash { algorithm, digest } = &key
            && (algorithm.len() > 32
                || !algorithm.is_ascii()
                || !public_id(algorithm)
                || !(16..=128).contains(&digest.len())
                || !digest.len().is_multiple_of(2)
                || !digest.bytes().all(|b| b.is_ascii_hexdigit()))
        {
            return Err(Error::Invalid);
        }
        let context = match &key {
            MetadataLookupKey::TitleHints { hints } => WorkScoringContext {
                title: hints.title.clone(),
                authors: hints.authors.clone(),
                published_year: hints.published_year.map(i32::from),
                duration_ms: hints.duration_ms,
                ..Default::default()
            },
            _ => WorkScoringContext::default(),
        };
        let key = serde_json::to_value(key).map_err(|_| Error::Invalid)?;
        if serde_json::to_vec(&key).map_err(|_| Error::Invalid)?.len() > 8192 {
            return Err(Error::Budget);
        }
        if !self
            .package
            .preview()
            .lookup_keys
            .iter()
            .any(|kind| Some(kind.as_str()) == key["kind"].as_str())
        {
            return Err(Error::Unsupported);
        }
        if let Some(url) = key["url"].as_str() {
            public_link(Some(url.into()))?;
        }
        let result = self
            .call("lookupMetadata", json!({"key":key,"max_candidates":8}))
            .await?;
        let mut rows: Vec<LookupRow> =
            serde_json::from_value(result).map_err(|_| Error::Invalid)?;
        if rows.len() > 8 {
            return Err(Error::Budget);
        }
        let mut seen = HashSet::new();
        let mut scores = Vec::with_capacity(rows.len());
        let mut patches = Vec::with_capacity(rows.len());
        for row in &mut rows {
            if !public_id(&row.id)
                || !seen.insert(row.id.clone())
                || row.summary.as_ref().is_some_and(|s| s.len() > 2048)
            {
                return Err(Error::Invalid);
            }
            validate_label(&row.title)?;
            row.source_url = public_link(row.source_url.take())?;
            row.poster = public_link(row.poster.take())?;
            let confidence = row.confidence_bps.unwrap_or(10_000);
            if confidence > 10_000 || row.authors.len() > 64 {
                return Err(Error::Invalid);
            }
            for author in &mut row.authors {
                validate_label(&author.display_name)?;
                validate_label(&author.role)?;
                if author
                    .external_id
                    .as_deref()
                    .is_some_and(|id| !public_id(id))
                    || author.aliases.len() > 16
                {
                    return Err(Error::Invalid);
                }
                for alias in &author.aliases {
                    validate_label(alias)?;
                }
                author.source_url = public_link(author.source_url.take())?;
            }
            let patch = EnrichmentCandidatePatch {
                provider_id: Some(self.id().into()),
                account_scope: Some(self.instance.clone()),
                duration_ms: row.duration_ms,
                canonical_work_external_id: Some(row.id.clone()),
                title: Some(row.title.clone()),
                summary: row.summary.take(),
                source_url: row.source_url.take(),
                authors: std::mem::take(&mut row.authors),
                ..Default::default()
            };
            scores.push((
                Some(row.id.clone()),
                patch.score(
                    &context,
                    key["kind"].as_str().ok_or(Error::Invalid)?,
                    confidence,
                    row.year.map(i32::from),
                ),
            ));
            patches.push(patch);
        }
        apply_dual_threshold_gate(&mut scores);
        // Lookup results are advisory. Only explicitly selected evidence can be applied.
        self.check()?;
        Ok(rows
            .into_iter()
            .zip(patches)
            .zip(scores)
            .map(|((row, patch), (_, score))| Candidate {
                id: row.id,
                title: row.title,
                year: row.year,
                poster: row.poster,
                patch,
                score,
            })
            .collect())
    }
}
