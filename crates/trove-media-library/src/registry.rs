use super::{Approval, Error, MetadataLookupKey, Package, Result, Source, Transport, public_id};
use serde::Deserialize;
use std::{collections::HashSet, sync::Arc};
use tokio::sync::{Mutex, RwLock};
use trove_media_script::CancellationToken;

/// An index can only point to packages on its own origin. Each package still needs separate approval.
#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RepositoryEntry {
    pub id: String,
    pub manifest: String,
    pub digest: String,
}

pub struct Repository {
    http: Transport,
}

impl Repository {
    pub fn new(url: &str, allow_local: bool) -> Result<Self> {
        let grant = Approval {
            digest: String::new(),
            instance: String::new(),
            base: url.to_owned(),
            allow_local,
            allow_post: false,
            scraper_id: None,
        };
        Ok(Self {
            http: Transport::new(&grant, &[], CancellationToken::new(), None)?,
        })
    }

    pub async fn index(&self) -> Result<Vec<RepositoryEntry>> {
        let entries: Vec<RepositoryEntry> =
            serde_json::from_str(&self.http.text("", 64 << 10).await?)
                .map_err(|_| Error::Invalid)?;
        let mut ids = HashSet::new();
        if entries.len() > 256 {
            return Err(Error::Budget);
        }
        for entry in &entries {
            let url = self.http.address(&entry.manifest)?;
            if url.query().is_some()
                || !public_id(&entry.id)
                || !ids.insert(&entry.id)
                || blake3::Hash::from_hex(&entry.digest).is_err()
            {
                return Err(Error::Invalid);
            }
        }
        Ok(entries)
    }

    /// Download inert text only. No plugin code or capability runs during preview.
    pub async fn inspect(&self, entry: Option<&RepositoryEntry>) -> Result<Package> {
        let path = self
            .http
            .address(entry.map_or("", |e| e.manifest.as_str()))?;
        if path.query().is_some() {
            return Err(Error::Invalid);
        }
        let manifest = self.http.text(path.as_str(), 64 << 10).await?;
        let value: serde_json::Value =
            serde_json::from_str(&manifest).map_err(|_| Error::Invalid)?;
        let script = if value["entry"] == "main.js" {
            let url = path.join("main.js").map_err(|_| Error::Invalid)?;
            Some(self.http.text(url.as_str(), 1 << 20).await?)
        } else {
            None
        };
        let package = Package::parse(&manifest, script.as_deref())?;
        if entry.is_some_and(|e| e.id != package.id || e.digest != package.preview().digest) {
            return Err(Error::Denied);
        }
        Ok(package)
    }
}

pub enum Trial {
    Catalog,
    Search(String),
    WebDav,
    Metadata(Box<MetadataLookupKey>),
    Danmaku(String),
}

/// One logical installation per account. Changes are serialized, reads of the current
/// version remain available throughout a trial. A disabled handle cannot revive itself.
#[derive(Default)]
pub struct Slot {
    change: Mutex<()>,
    active: RwLock<Option<Arc<Source>>>,
}

impl Slot {
    pub async fn current(&self) -> Result<Arc<Source>> {
        self.active
            .read()
            .await
            .clone()
            .filter(|p| p.is_active())
            .ok_or(Error::Disabled)
    }

    pub async fn install(&self, next: Arc<Source>, trial: Trial) -> Result<()> {
        let _exclusive = self.change.lock().await;
        if let Some(old) = self.active.read().await.as_ref()
            && (old.id() != next.id() || old.instance != next.instance || Arc::ptr_eq(old, &next))
        {
            return Err(Error::Denied);
        }
        let result = match trial {
            Trial::Catalog => next.catalog("", None).await.map(drop),
            Trial::Search(title) => next.catalog(&title, None).await.map(drop),
            Trial::WebDav => next.dav_list("").await.map(drop),
            Trial::Metadata(key) => next.lookup(*key).await.map(drop),
            Trial::Danmaku(key) => next
                .comments_until("trial", &key, &next.cancel)
                .await
                .map(drop),
        };
        if let Err(error) = result {
            next.disable().await;
            return Err(error);
        }
        next.check()?;
        let old = self.active.write().await.replace(next);
        if let Some(old) = old {
            old.disable().await;
        }
        Ok(())
    }

    pub async fn disable(&self) {
        let _exclusive = self.change.lock().await;
        if let Some(old) = self.active.write().await.take() {
            old.disable().await;
        }
    }
}
