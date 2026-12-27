//! Device-local approvals. Only the SQLite selection grants authority. Cached
//! packages are inert, replaceable bytes. Synced Item preferences cannot enable
//! code on a device. The package digest identifies the explicitly approved
//! bytes and is not a publisher signature.
use crate::{Approval, Credential, Error, Package, Preview, Result, Slot, Source, Trial};
use rusqlite::{Connection, OpenFlags, params};
use sea_query::{ColumnDef, Expr, ExprTrait, OnConflict, Query, SqliteQueryBuilder, Table};
use serde::{Deserialize, Serialize};
use std::{
    collections::HashMap,
    fs::{self, File, OpenOptions},
    io::{Read, Write},
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
};
use tokio::sync::Mutex as AsyncMutex;

mod comments;

const TABLE: &str = "media_installations";
const MAX_BYTES: usize = 8 + (64 << 10) + (1 << 20);

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Authentication {
    None,
    ApiKey,
    Bearer,
    Basic,
}

impl Authentication {
    fn of(credential: &Option<Credential>) -> Self {
        match credential {
            None => Self::None,
            Some(Credential::ApiKey(_)) => Self::ApiKey,
            Some(Credential::Bearer(_)) => Self::Bearer,
            Some(Credential::Basic { .. }) => Self::Basic,
        }
    }
}

/// All fields are public configuration. The instance is an opaque account
/// alias. Only the credential kind survives a restart.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Receipt {
    pub key: String,
    pub id: String,
    pub version: String,
    pub digest: String,
    pub instance: String,
    pub base: String,
    pub allow_local: bool,
    pub allow_post: bool,
    pub scraper_id: Option<String>,
    pub authentication: Authentication,
}

pub struct Installed {
    pub key: String,
    pub label: String,
    pub info: Preview,
    pub source: Arc<Source>,
}

/// Scope opaque credentials to this origin and alias. A rotated opaque
/// credential needs a fresh approval. A Basic password never affects identity.
pub(super) fn scope_key(
    id: &str,
    url: &str,
    instance: &str,
    credential: Option<&Credential>,
) -> String {
    let mut hash = blake3::Hasher::new();
    hash.update(format!("{id}\0{url}\0{instance}").as_bytes());
    match credential {
        Some(Credential::Basic { username, .. }) => {
            hash.update(b"\0basic\0").update(username.as_bytes());
        }
        Some(Credential::ApiKey(key)) => {
            hash.update(b"\0api\0").update(key.as_bytes());
        }
        Some(Credential::Bearer(token)) => {
            hash.update(b"\0bearer\0").update(token.as_bytes());
        }
        None => {}
    }
    hash.finalize().to_hex().to_string()
}

impl Approval {
    pub(super) fn receipt(
        &self,
        info: &Preview,
        credential: &Option<Credential>,
    ) -> Result<Receipt> {
        Ok(Receipt {
            key: self.account_key(&info.id, credential.as_ref())?,
            id: info.id.clone(),
            version: info.version.clone(),
            digest: self.digest.clone(),
            instance: self.instance.clone(),
            base: self.base.clone(),
            allow_local: self.allow_local,
            allow_post: self.allow_post,
            scraper_id: self.scraper_id.clone(),
            authentication: Authentication::of(credential),
        })
    }

    pub fn account_key(&self, id: &str, credential: Option<&Credential>) -> Result<String> {
        let url = url::Url::parse(&self.base).map_err(|_| Error::Invalid)?;
        Ok(scope_key(id, url.as_str(), &self.instance, credential))
    }
}

impl Receipt {
    fn approval(&self) -> Approval {
        Approval {
            digest: self.digest.clone(),
            instance: self.instance.clone(),
            base: self.base.clone(),
            allow_local: self.allow_local,
            allow_post: self.allow_post,
            scraper_id: self.scraper_id.clone(),
        }
    }

    pub fn approval_digest(&self) -> Result<String> {
        let bytes = serde_json::to_vec(self).map_err(|_| Error::Invalid)?;
        Ok(blake3::hash(&bytes).to_hex().to_string())
    }

    fn validate(&self) -> Result<()> {
        let url = url::Url::parse(&self.base).map_err(|_| Error::Denied)?;
        if blake3::Hash::from_hex(&self.key).is_err()
            || (self.authentication == Authentication::None
                && self.key != scope_key(&self.id, url.as_str(), &self.instance, None))
            || !crate::public_id(&self.instance)
            || !crate::public_id(&self.id)
            || !crate::public_id(&self.version)
            || self
                .scraper_id
                .as_ref()
                .is_some_and(|id| !crate::public_id(id))
            || blake3::Hash::from_hex(&self.digest).is_err()
            || self.base.len() > 8192
            || url.query().is_some()
            || url.fragment().is_some()
            || !url.username().is_empty()
            || url.password().is_some()
            || !url.has_host()
            || !(url.scheme() == "https" || self.allow_local && url.scheme() == "http")
        {
            return Err(Error::Denied);
        }
        Ok(())
    }

    fn bind(&self, package: Package, credential: Option<Credential>) -> Result<Installed> {
        let info = package.preview().clone();
        if info.id != self.id || info.version != self.version || info.digest != self.digest {
            return Err(Error::Denied);
        }
        if Authentication::of(&credential) != self.authentication
            || self.key
                != scope_key(
                    &self.id,
                    url::Url::parse(&self.base)
                        .map_err(|_| Error::Denied)?
                        .as_str(),
                    &self.instance,
                    credential.as_ref(),
                )
        {
            return Err(Error::Login);
        }
        let source = package.with_credential(self.approval(), credential)?;
        if source.instance != self.key {
            return Err(Error::Denied);
        }
        Ok(Installed {
            key: self.key.clone(),
            label: self.instance.clone(),
            info,
            source,
        })
    }
}

// Use exactly the framing hashed by Package::parse. No request headers, URLs
// resolved at runtime or private transport state are serialized.
fn archive(package: &Package) -> Result<Vec<u8>> {
    let mut bytes = (package.manifest.len() as u64).to_le_bytes().to_vec();
    bytes.extend_from_slice(package.manifest.as_bytes());
    bytes.extend_from_slice(package.script.as_deref().unwrap_or_default().as_bytes());
    if blake3::hash(&bytes).to_hex().as_str() != package.preview().digest {
        return Err(Error::Denied);
    }
    Ok(bytes)
}

fn unpack(bytes: &[u8], receipt: &Receipt) -> Result<Package> {
    if bytes.len() < 8 || blake3::hash(bytes).to_hex().as_str() != receipt.digest {
        return Err(Error::Denied);
    }
    let length = u64::from_le_bytes(bytes[..8].try_into().map_err(|_| Error::Invalid)?);
    if length > 64 << 10 {
        return Err(Error::Budget);
    }
    let (manifest, script) = bytes[8..]
        .split_at_checked(length as usize)
        .ok_or(Error::Invalid)?;
    let manifest = std::str::from_utf8(manifest).map_err(|_| Error::Invalid)?;
    let script = std::str::from_utf8(script).map_err(|_| Error::Invalid)?;
    Package::parse(manifest, (!script.is_empty()).then_some(script))
}

fn storage<T>(_: T) -> Error {
    Error::Library
}

// Roots are app-owned directories. Check every component before creating a
// missing one, including on cache recreation after eviction.
fn directory(path: &Path) -> Result<()> {
    if !path.is_absolute() || path.as_os_str().len() > 4096 || path.parent().is_none() {
        return Err(Error::Denied);
    }
    for part in path.ancestors().collect::<Vec<_>>().into_iter().rev() {
        if part.file_name().is_none() && part.parent().is_some() {
            return Err(Error::Denied);
        }
        match fs::symlink_metadata(part) {
            Ok(meta) if meta.is_dir() => (),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                let mut builder = fs::DirBuilder::new();
                #[cfg(unix)]
                {
                    use std::os::unix::fs::DirBuilderExt;
                    builder.mode(0o700);
                }
                if let Err(err) = builder.create(part)
                    && err.kind() != std::io::ErrorKind::AlreadyExists
                {
                    return Err(Error::Library);
                }
                if !fs::symlink_metadata(part).map_err(storage)?.is_dir() {
                    return Err(Error::Denied);
                }
            }
            _ => return Err(Error::Denied),
        }
    }
    if path.canonicalize().map_err(storage)?.as_os_str() != path.as_os_str() {
        return Err(Error::Denied);
    }
    Ok(())
}

fn regular(path: &Path) -> Result<bool> {
    match fs::symlink_metadata(path) {
        Ok(meta) if meta.is_file() => {
            #[cfg(unix)]
            {
                use std::os::unix::fs::MetadataExt;
                if meta.nlink() != 1 {
                    return Err(Error::Denied);
                }
            }
            Ok(true)
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(false),
        _ => Err(Error::Denied),
    }
}

fn load(cache: &Path, receipt: &Receipt) -> Result<Package> {
    directory(cache)?;
    let path = cache.join(receipt.approval_digest()?);
    if !regular(&path)? {
        return Err(Error::Library);
    }
    let mut bytes = Vec::new();
    File::open(path)
        .map_err(storage)?
        .take(MAX_BYTES as u64 + 1)
        .read_to_end(&mut bytes)
        .map_err(storage)?;
    if bytes.len() > MAX_BYTES {
        return Err(Error::Budget);
    }
    unpack(&bytes, receipt)
}

fn publish(cache: &Path, receipt: &Receipt, bytes: &[u8]) -> Result<()> {
    directory(cache)?;
    let path = cache.join(receipt.approval_digest()?);
    if regular(&path)? && load(cache, receipt).is_ok() {
        return Ok(());
    }
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let (temp, mut file) = loop {
        let id = NEXT.fetch_add(1, Ordering::Relaxed);
        let temp = cache.join(format!(".install-{}-{id}", std::process::id()));
        let mut options = OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        match options.open(&temp) {
            Ok(file) => break (temp, file),
            Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(_) => return Err(Error::Library),
        }
    };
    let written = file.write_all(bytes).and_then(|_| file.sync_all());
    drop(file);
    if written.and_then(|_| fs::rename(&temp, &path)).is_err() {
        let _ = fs::remove_file(temp);
        return Err(Error::Library);
    }
    #[cfg(unix)]
    File::open(cache)
        .and_then(|file| file.sync_all())
        .map_err(storage)?;
    load(cache, receipt).map(drop)
}

type Lane = Arc<AsyncMutex<Option<Arc<Source>>>>;

struct Store {
    db: Mutex<Connection>,
    cache: PathBuf,
    lanes: Mutex<HashMap<String, Lane>>,
    _owner: File,
}

impl Store {
    fn open(root: PathBuf, cache: PathBuf) -> Result<Self> {
        if root.starts_with(&cache) {
            return Err(Error::Denied);
        }
        directory(&root)?;
        directory(&cache)?;
        let lock = root.join("media-installations.lock");
        regular(&lock)?;
        let owner = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(lock)
            .map_err(storage)?;
        owner.try_lock().map_err(|_| Error::Denied)?;
        let path = root.join("media-installations.sqlite");
        regular(&path)?;
        let db = Connection::open_with_flags(
            path,
            OpenFlags::SQLITE_OPEN_READ_WRITE
                | OpenFlags::SQLITE_OPEN_CREATE
                | OpenFlags::SQLITE_OPEN_NOFOLLOW,
        )
        .map_err(storage)?;
        let schema = Table::create()
            .table(TABLE)
            .if_not_exists()
            .col(ColumnDef::new("key").text().primary_key())
            .col(ColumnDef::new("receipt").blob().not_null())
            .col(ColumnDef::new("approval").text().not_null())
            .to_string(SqliteQueryBuilder);
        db.execute(&schema, []).map_err(storage)?;
        comments::create_table(&db)?;
        Ok(Self {
            db: Mutex::new(db),
            cache,
            lanes: Mutex::default(),
            _owner: owner,
        })
    }

    fn lane(&self, key: &str) -> Result<Lane> {
        blake3::Hash::from_hex(key).map_err(|_| Error::Invalid)?;
        let mut lanes = self.lanes.lock().map_err(storage)?;
        lanes.retain(|_, lane| {
            Arc::strong_count(lane) > 1 || !lane.try_lock().is_ok_and(|entry| entry.is_none())
        });
        Ok(lanes.entry(key.into()).or_default().clone())
    }

    fn select(&self, key: Option<&str>) -> Result<Vec<Receipt>> {
        let db = self.db.lock().map_err(storage)?;
        let mut query = Query::select();
        query.columns(["key", "receipt", "approval"]).from(TABLE);
        if let Some(key) = key {
            query.and_where(Expr::col("key").eq(key.to_owned()));
        }
        let mut statement = db
            .prepare(&query.to_string(SqliteQueryBuilder))
            .map_err(storage)?;
        let mut rows = statement.query([]).map_err(storage)?;
        let mut receipts = Vec::new();
        while let Some(row) = rows.next().map_err(storage)? {
            let stored_key: String = row.get(0).map_err(storage)?;
            let bytes: Vec<u8> = row.get(1).map_err(storage)?;
            let digest: String = row.get(2).map_err(storage)?;
            let receipt: Receipt = serde_json::from_slice(&bytes).map_err(|_| Error::Denied)?;
            if receipt.key != stored_key || receipt.approval_digest()? != digest {
                return Err(Error::Denied);
            }
            receipt.validate()?;
            receipts.push(receipt);
        }
        Ok(receipts)
    }

    fn save(&self, receipt: &Receipt) -> Result<()> {
        let sql = Query::insert()
            .into_table(TABLE)
            .columns(["key", "receipt", "approval"])
            .values_panic([Expr::cust("?"), Expr::cust("?"), Expr::cust("?")])
            .on_conflict(
                OnConflict::column("key")
                    .update_columns(["receipt", "approval"])
                    .to_owned(),
            )
            .to_string(SqliteQueryBuilder);
        let approval = receipt.approval_digest()?;
        let mut db = self.db.lock().map_err(storage)?;
        let tx = db.transaction().map_err(storage)?;
        comments::forget(&tx, &receipt.key, Some(&approval))?;
        tx.execute(
            &sql,
            params![
                receipt.key,
                serde_json::to_vec(receipt).map_err(storage)?,
                approval
            ],
        )
        .map_err(storage)?;
        tx.commit().map_err(storage)
    }
}

impl Drop for Store {
    fn drop(&mut self) {
        for lane in self
            .lanes
            .get_mut()
            .unwrap_or_else(|e| e.into_inner())
            .values()
        {
            if let Ok(entry) = lane.try_lock()
                && let Some(source) = entry.as_ref()
            {
                source.cancel.cancel();
            }
        }
    }
}

async fn blocking<T: Send + 'static>(f: impl FnOnce() -> Result<T> + Send + 'static) -> Result<T> {
    tokio::task::spawn_blocking(f).await.map_err(storage)?
}

/// One owner per device-local root. Clone this handle for multiple callers.
/// Trial and replacement serialize per account, never across unrelated plugins.
#[derive(Clone)]
pub struct Installations(Arc<Store>);

impl Installations {
    pub async fn open(root: PathBuf, cache: PathBuf) -> Result<Self> {
        Ok(Self(Arc::new(
            blocking(move || Store::open(root, cache)).await?,
        )))
    }

    pub async fn list(&self) -> Result<Vec<Receipt>> {
        let store = self.0.clone();
        blocking(move || store.select(None)).await
    }

    pub async fn install(
        &self,
        package: Package,
        grant: Approval,
        credential: Option<Credential>,
        trial: Trial,
    ) -> Result<Installed> {
        self.install_until(package, grant, credential, trial, std::future::pending())
            .await
    }

    /// A caller can revoke a trial until the local publication begins.
    /// The account lane owns the commit and cleanup once the trial succeeds.
    pub async fn install_until(
        &self,
        package: Package,
        grant: Approval,
        credential: Option<Credential>,
        trial: Trial,
        cancelled: impl Future<Output = ()> + Send,
    ) -> Result<Installed> {
        let info = package.preview();
        let bytes = archive(&package)?;
        let receipt = grant.receipt(info, &credential)?;
        let key = receipt.key.clone();
        receipt.validate()?;
        let installed = receipt.bind(package, credential)?;
        let source = installed.source.clone();
        let ready = async {
            let lane = self.0.lane(&key)?.lock_owned().await;
            Slot::default().install(source.clone(), trial).await?;
            Result::Ok(lane)
        };
        let mut lane = match tokio::select! {
            biased;
            _ = cancelled => None,
            result = ready => Some(result?),
        } {
            Some(lane) => lane,
            None => {
                source.disable().await;
                return Err(Error::Disabled);
            }
        };
        let store = self.0.clone();
        // Once publication begins, abandoning the observer must not strand
        // the previous source or let a later disable race the DB commit.
        tokio::spawn(async move {
            let writer = store.clone();
            if let Err(error) = blocking(move || {
                publish(&writer.cache, &receipt, &bytes)?;
                writer.save(&receipt)
            })
            .await
            {
                source.disable().await;
                drop(lane);
                return Err(error);
            }
            if let Some(old) = lane.replace(source) {
                old.disable().await;
            }
            drop(lane);
            Ok(installed)
        })
        .await
        .map_err(storage)?
    }

    /// Reopening performs no requests and never activates an unselected file.
    pub async fn reopen(&self, key: &str, credential: Option<Credential>) -> Result<Installed> {
        self.activate(key, None, credential).await
    }

    /// Repopulate evicted static bytes from an inspected repository package.
    /// Changing the digest or permissions requires a fresh install and trial.
    pub async fn restore(
        &self,
        key: &str,
        package: Package,
        credential: Option<Credential>,
    ) -> Result<Installed> {
        self.activate(key, Some(package), credential).await
    }

    async fn activate(
        &self,
        key: &str,
        replacement: Option<Package>,
        credential: Option<Credential>,
    ) -> Result<Installed> {
        let mut lane = self.0.lane(key)?.lock_owned().await;
        let store = self.0.clone();
        let key = key.to_owned();
        tokio::spawn(async move {
            let reader = store.clone();
            let result = blocking(move || {
                let receipt = reader.select(Some(&key))?.pop().ok_or(Error::Disabled)?;
                let package = match replacement {
                    Some(package) => {
                        if package.preview().digest != receipt.digest {
                            return Err(Error::Denied);
                        }
                        publish(&reader.cache, &receipt, &archive(&package)?)?;
                        package
                    }
                    None => load(&reader.cache, &receipt)?,
                };
                receipt.bind(package, credential)
            })
            .await;
            if let Some(old) = lane.take() {
                old.disable().await;
            }
            let installed = result?;
            *lane = Some(installed.source.clone());
            drop(lane);
            Ok(installed)
        })
        .await
        .map_err(storage)?
    }

    pub async fn disable(&self, key: &str) -> Result<()> {
        let mut lane = self.0.lane(key)?.lock_owned().await;
        let key = key.to_owned();
        let store = self.0.clone();
        tokio::spawn(async move {
            let writer = store.clone();
            let result = blocking(move || {
                let sql = Query::delete()
                    .from_table(TABLE)
                    .and_where(Expr::col("key").eq(key.clone()))
                    .to_string(SqliteQueryBuilder);
                let mut db = writer.db.lock().map_err(storage)?;
                let tx = db.transaction().map_err(storage)?;
                comments::forget(&tx, &key, None)?;
                tx.execute(&sql, []).map_err(storage)?;
                tx.commit().map_err(storage)
            })
            .await;
            if let Some(old) = lane.take() {
                old.disable().await;
            }
            result
        })
        .await
        .map_err(storage)?
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    fn dirs() -> (TempDir, PathBuf, PathBuf) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().canonicalize().unwrap();
        (dir, path.join("state"), path.join("cache"))
    }

    fn package(version: &str) -> Package {
        let manifest = serde_json::json!({"id":"series","version":version,"apiVersion":1,
            "entry":"main.js","capabilities":["catalog"],"permissions":{"network":[]}});
        let script = if version == "broken" {
            "export function catalog(){throw Error()}"
        } else {
            "export function catalog(){return {items:[{key:'show',title:'Example'}]}}"
        };
        Package::parse(&manifest.to_string(), Some(script)).unwrap()
    }

    fn grant(p: &Package, account: &str, base: &str) -> Approval {
        Approval {
            digest: p.preview().digest.clone(),
            instance: account.into(),
            base: base.into(),
            allow_local: false,
            allow_post: false,
            scraper_id: Some("local".into()),
        }
    }

    const BASE: &str = "https://media.example/";
    async fn install(
        store: &Installations,
        version: &str,
        account: &str,
        base: &str,
    ) -> Result<Installed> {
        let p = package(version);
        let g = grant(&p, account, base);
        store.install(p, g, None, Trial::Catalog).await
    }

    const CLIP: &str = "1111111111111111111111111111111111111111111111111111111111111111";
    const OTHER: &str = "2222222222222222222222222222222222222222222222222222222222222222";

    fn cues(version: &str) -> Package {
        let manifest = serde_json::json!({"id":"series","version":version,"apiVersion":1,
            "entry":"main.js","capabilities":["catalog","lookupDanmaku"],"permissions":{"network":[]}});
        Package::parse(
            &manifest.to_string(),
            Some(
                "export function catalog(){return {items:[{key:'one',title:'Example'}]}}
             export function lookupDanmaku(){return {}}",
            ),
        )
        .unwrap()
    }

    async fn install_cues(
        store: &Installations,
        version: &str,
        account: &str,
        post: bool,
    ) -> Installed {
        let p = cues(version);
        let mut g = grant(&p, account, BASE);
        g.allow_post = post;
        store.install(p, g, None, Trial::Catalog).await.unwrap()
    }

    #[tokio::test]
    async fn comments_require_the_live_account_and_exact_clip_across_restart() {
        let (_dir, root, cache) = dirs();
        let store = Installations::open(root.clone(), cache.clone())
            .await
            .unwrap();
        let a = install_cues(&store, "one", "home", false).await;
        let b = install_cues(&store, "one", "away", false).await;
        store
            .remember_comments(&a.source, CLIP, "one", i64::MAX)
            .await
            .unwrap();
        store
            .remember_comments(&a.source, CLIP, "0023", -150000)
            .await
            .unwrap();
        assert_eq!(
            store.remembered_comments(&a.source, OTHER).await.unwrap(),
            None
        );
        assert_eq!(
            store.remembered_comments(&b.source, CLIP).await.unwrap(),
            None
        );
        let p = cues("one");
        let g = grant(&p, "home", BASE);
        let foreign = p.approve(g).unwrap();
        assert!(foreign.is_active());
        assert_eq!(
            store.remembered_comments(&foreign, CLIP).await,
            Err(Error::Disabled)
        );
        assert_eq!(
            store.remember_comments(&foreign, CLIP, "two", 0).await,
            Err(Error::Disabled)
        );
        drop(store);
        let store = Installations::open(root, cache).await.unwrap();
        let fresh = store.reopen(&a.key, None).await.unwrap();
        assert_eq!(
            store.remembered_comments(&a.source, CLIP).await,
            Err(Error::Disabled)
        );
        assert_eq!(
            store
                .remembered_comments(&fresh.source, CLIP)
                .await
                .unwrap(),
            Some(("0023".into(), -150000))
        );
    }

    #[tokio::test]
    async fn comments_follow_committed_approvals_and_do_not_revive() {
        let (_dir, root, cache) = dirs();
        let store = Installations::open(root, cache).await.unwrap();
        let a = install_cues(&store, "one", "home", false).await;
        store
            .remember_comments(&a.source, CLIP, "ep-1", 0)
            .await
            .unwrap();
        assert!(install(&store, "broken", "home", BASE).await.is_err());
        store
            .0
            .db
            .lock()
            .unwrap()
            .pragma_update(None, "query_only", true)
            .unwrap();
        assert!(matches!(
            install(&store, "two", "home", BASE).await,
            Err(Error::Library)
        ));
        store
            .0
            .db
            .lock()
            .unwrap()
            .pragma_update(None, "query_only", false)
            .unwrap();
        assert_eq!(
            store.remembered_comments(&a.source, CLIP).await.unwrap(),
            Some(("ep-1".into(), 0))
        );
        let mut current = a;
        for (version, post) in [
            ("one", true),
            ("one", false),
            ("two", false),
            ("one", false),
        ] {
            let next = install_cues(&store, version, "home", post).await;
            assert_eq!(next.key, current.key);
            assert_eq!(
                store
                    .remember_comments(&current.source, CLIP, "old", 0)
                    .await,
                Err(Error::Disabled)
            );
            assert_eq!(
                store.remembered_comments(&next.source, CLIP).await.unwrap(),
                None
            );
            store
                .remember_comments(&next.source, CLIP, "ep-2", i64::MIN)
                .await
                .unwrap();
            current = next;
        }
        store.disable(&current.key).await.unwrap();
        let again = install_cues(&store, "one", "home", false).await;
        assert_eq!(
            store
                .remembered_comments(&again.source, CLIP)
                .await
                .unwrap(),
            None
        );
    }

    #[tokio::test]
    async fn comments_reject_non_public_inputs_and_missing_capability() {
        let (_dir, root, cache) = dirs();
        let store = Installations::open(root, cache).await.unwrap();
        let catalog = install(&store, "one", "home", BASE).await.unwrap();
        assert_eq!(
            store
                .remember_comments(&catalog.source, CLIP, "one", 0)
                .await,
            Err(Error::Unsupported)
        );
        assert_eq!(
            store.remembered_comments(&catalog.source, CLIP).await,
            Err(Error::Unsupported)
        );
        let a = install_cues(&store, "one", "home", false).await;
        for key in [
            "",
            "https://example.invalid",
            "Title 1",
            "key=token",
            "contains/slash",
            "{json}",
            &"x".repeat(193),
        ] {
            assert_eq!(
                store.remember_comments(&a.source, CLIP, key, 0).await,
                Err(Error::Invalid)
            );
        }
        assert_eq!(
            store
                .remember_comments(&a.source, "episode", "one", 0)
                .await,
            Err(Error::Invalid)
        );
        assert_eq!(
            store.remembered_comments(&a.source, CLIP).await.unwrap(),
            None
        );
        a.source.disable().await;
        assert_eq!(
            store.remembered_comments(&a.source, CLIP).await,
            Err(Error::Disabled)
        );
    }

    #[tokio::test]
    async fn reopen_without_network_rechecks_approval_and_requires_a_fresh_credential() {
        let (_dir, root, cache) = dirs();
        let store = Installations::open(root.clone(), cache.clone())
            .await
            .unwrap();
        let p = package("one");
        let g = grant(&p, "home", BASE);
        let credential = || Some(Credential::Bearer("fixture-private-auth-value".into()));
        let installed = store
            .install(p, g, credential(), Trial::Catalog)
            .await
            .unwrap();
        let key = installed.key.clone();
        let receipt = store.list().await.unwrap().pop().unwrap();
        assert_eq!(receipt.authentication, Authentication::Bearer);
        assert_eq!(receipt.key, key);
        assert_eq!(receipt.scraper_id.as_deref(), Some("local"));
        assert!(
            Installations::open(root.clone(), cache.clone())
                .await
                .is_err()
        );
        drop(store);
        assert!(!installed.source.is_active());
        for dir in [&root, &cache] {
            for file in fs::read_dir(dir).unwrap() {
                let bytes = fs::read(file.unwrap().path()).unwrap();
                assert!(!String::from_utf8_lossy(&bytes).contains("fixture-private-auth-value"));
            }
        }
        let store = Installations::open(root, cache).await.unwrap();
        assert!(matches!(store.reopen(&key, None).await, Err(Error::Login)));
        assert!(matches!(
            store
                .reopen(
                    &key,
                    Some(Credential::Basic {
                        username: "other".into(),
                        password: "unused".into()
                    })
                )
                .await,
            Err(Error::Login)
        ));
        let active = store.reopen(&key, credential()).await.unwrap();
        assert_eq!(active.info.digest, installed.info.digest);
        let page = active.source.catalog("", None).await.unwrap();
        assert_eq!(page.items[0].title, "Example");
    }

    #[tokio::test]
    async fn account_and_origin_are_independent_and_trial_failure_keeps_the_previous_selection() {
        let (_dir, root, cache) = dirs();
        let store = Installations::open(root.clone(), cache.clone())
            .await
            .unwrap();
        let a = install(&store, "one", "home", BASE).await.unwrap();
        let b = install(&store, "one", "away", BASE).await.unwrap();
        let c = install(&store, "one", "home", "https://other.example/")
            .await
            .unwrap();
        assert_eq!(store.list().await.unwrap().len(), 3);
        assert!(install(&store, "broken", "home", BASE).await.is_err());
        assert!(a.source.is_active());
        let p = package("two");
        let mut g = grant(&p, "home", BASE);
        g.digest = a.info.digest.clone();
        assert!(matches!(
            store.install(p, g, None, Trial::Catalog).await,
            Err(Error::Denied)
        ));
        let next = install(&store, "two", "home", BASE).await.unwrap();
        assert_eq!(next.key, a.key);
        assert!(!a.source.is_active());
        assert!(b.source.is_active() && c.source.is_active());
        store.disable(&b.key).await.unwrap();
        assert!(!b.source.is_active());
        assert!(c.source.is_active());
        drop(store);
        let store = Installations::open(root, cache).await.unwrap();
        assert_eq!(
            store.reopen(&a.key, None).await.unwrap().info.version,
            "two"
        );
        assert_eq!(
            store.reopen(&c.key, None).await.unwrap().info.version,
            "one"
        );
        assert!(matches!(
            store.restore(&b.key, package("one"), None).await,
            Err(Error::Disabled)
        ));
        assert_eq!(store.list().await.unwrap().len(), 2);
    }

    #[tokio::test]
    async fn eviction_can_restore_only_the_selected_bytes_and_tampering_fails_closed() {
        let (_dir, root, cache) = dirs();
        let store = Installations::open(root, cache.clone()).await.unwrap();
        let a = install(&store, "one", "home", BASE).await.unwrap();
        let receipt = store.list().await.unwrap().pop().unwrap();
        let path = cache.join(receipt.approval_digest().unwrap());
        fs::remove_dir_all(&cache).unwrap();
        assert!(store.reopen(&a.key, None).await.is_err());
        assert!(!a.source.is_active());
        assert!(matches!(
            store.restore(&a.key, package("other"), None).await,
            Err(Error::Denied)
        ));
        let b = store.restore(&a.key, package("one"), None).await.unwrap();
        fs::write(&path, archive(&package("two")).unwrap()).unwrap();
        assert!(matches!(
            store.reopen(&a.key, None).await,
            Err(Error::Denied)
        ));
        assert!(!b.source.is_active());
        let repaired = store.restore(&a.key, package("one"), None).await.unwrap();
        assert_eq!(repaired.info.digest, a.info.digest);
        let forged = Receipt {
            allow_post: true,
            ..receipt
        };
        let sql = Query::update()
            .table(TABLE)
            .value("receipt", Expr::cust("?"))
            .to_string(SqliteQueryBuilder);
        store
            .0
            .db
            .lock()
            .unwrap()
            .execute(&sql, [serde_json::to_vec(&forged).unwrap()])
            .unwrap();
        assert!(matches!(
            store.reopen(&a.key, None).await,
            Err(Error::Denied)
        ));
        assert!(!repaired.source.is_active());
        assert!(matches!(store.list().await, Err(Error::Denied)));
    }

    #[test]
    fn static_package_roundtrips_without_inventing_script_bytes() {
        let manifest = serde_json::json!({
            "id":"files", "version":"1", "type":"webdav", "base":BASE,
        })
        .to_string();
        let package = Package::parse(&manifest, None).unwrap();
        let bytes = archive(&package).unwrap();
        let receipt = Receipt {
            key: scope_key(
                "files",
                url::Url::parse(BASE).unwrap().as_str(),
                "home",
                None,
            ),
            id: "files".into(),
            version: "1".into(),
            digest: package.preview().digest.clone(),
            instance: "home".into(),
            base: BASE.into(),
            allow_local: false,
            allow_post: false,
            scraper_id: None,
            authentication: Authentication::None,
        };
        let restored = unpack(&bytes, &receipt).unwrap();
        assert_eq!(restored.manifest, manifest);
        assert!(restored.script.is_none());
        assert!(unpack(&bytes[..bytes.len() - 1], &receipt).is_err());
    }

    #[tokio::test]
    async fn failed_database_switch_keeps_the_previous_package_selected() {
        let (_dir, root, cache) = dirs();
        let store = Installations::open(root.clone(), cache.clone())
            .await
            .unwrap();
        let old = install(&store, "one", "home", BASE).await.unwrap();
        store
            .0
            .db
            .lock()
            .unwrap()
            .pragma_update(None, "query_only", true)
            .unwrap();
        assert!(matches!(
            install(&store, "two", "home", BASE).await,
            Err(Error::Library)
        ));
        assert!(old.source.is_active());
        drop(store);
        let store = Installations::open(root, cache).await.unwrap();
        let active = store.reopen(&old.key, None).await.unwrap();
        assert_eq!(active.info.digest, old.info.digest);
    }

    #[tokio::test]
    async fn concurrent_upgrades_leave_only_the_committed_source_active() {
        let (_dir, root, cache) = dirs();
        let store = Installations::open(root.clone(), cache.clone())
            .await
            .unwrap();
        let (a, b) = tokio::join!(
            install(&store, "one", "home", BASE),
            install(&store, "two", "home", BASE)
        );
        let (a, b) = (a.unwrap(), b.unwrap());
        assert_eq!(a.key, b.key);
        assert_ne!(a.source.is_active(), b.source.is_active());
        let selected = if a.source.is_active() { a } else { b };
        let receipts = store.list().await.unwrap();
        assert_eq!(receipts.len(), 1);
        assert_eq!(receipts[0].digest, selected.info.digest);
        drop(store);
        let store = Installations::open(root, cache).await.unwrap();
        let active = store.reopen(&selected.key, None).await.unwrap();
        assert_eq!(active.info.digest, selected.info.digest);
        store.disable(&selected.key).await.unwrap();
        assert!(!active.source.is_active());
        assert!(store.list().await.unwrap().is_empty());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn refuses_linked_roots_and_linked_package_files() {
        use std::os::unix::fs::symlink;
        let (dir, root, cache) = dirs();
        symlink(dir.path(), &cache).unwrap();
        assert!(matches!(
            Installations::open(root.clone(), cache.clone()).await,
            Err(Error::Denied)
        ));
        fs::remove_file(&cache).unwrap();
        let store = Installations::open(root, cache.clone()).await.unwrap();
        let a = install(&store, "one", "home", BASE).await.unwrap();
        let receipt = store.list().await.unwrap().pop().unwrap();
        let artifact = cache.join(receipt.approval_digest().unwrap());
        let replacement = cache.join("replacement");
        fs::rename(&artifact, &replacement).unwrap();
        symlink(replacement, artifact).unwrap();
        assert!(matches!(
            store.reopen(&a.key, None).await,
            Err(Error::Denied)
        ));
        assert!(!a.source.is_active());
    }
}
