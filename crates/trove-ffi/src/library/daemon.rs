//! Daemon client backing connecting to an already-running local Trove daemon over UDS.
//!
//! Never opens a second `TroveHost`, SQLite database, or shared daemon `media-cache`.
//! Owns an app-private `FileCache` at the caller-provided `media_cache_root` and
//! delegates fixed-version media reads through `FileCache::open_remote` over either:
//! - the local daemon's scoped UDS `FileService` + `FileHttp` (`LibraryLocation::Local`), or
//! - an authenticated paired HTTPS peer (`LibraryLocation::Pair`).

use super::{
    LibraryCloseReport, LibraryEntry, LibraryError, LibraryFile, LibraryLocation, LibraryMediaInfo,
    TroveLibrary,
    runtime::{Backing, Media, Runtime, record},
};
use futures::future::BoxFuture;
use std::{
    path::{Component, Path, PathBuf},
    sync::{
        Arc, Mutex, OnceLock, Weak,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::sync::watch;
use weft_core::{
    CancellationToken, ConnectError, ErrorCode,
    client::Client,
    files::{FileClient, FileError, FileRemote},
    items::{GetItem, ItemFile, ItemSpaceKey},
    transport::Transport,
};
use weft_file_cache::{CacheError, CacheLimits, FileCache, Manifest};
use weft_media::{
    CacheSource, MediaError, MediaResult, MediaSession, MediaSource, Representation,
    SourceDescriptor, SourceRead,
};

type Result<T> = std::result::Result<T, LibraryError>;

const DAEMON_AUTH_TIMEOUT: Duration = Duration::from_secs(15);

#[derive(Clone)]
struct PairingAuthContext {
    management_sock: String,
    workspace: String,
    pairing_id: String,
    expected: trove_host::ResolvedPairedEndpoint,
}

#[derive(Clone, Debug)]
pub(super) struct BoundItemFile {
    pub item: GetItem,
    pub expected_hash: String,
    pub expected_size: u64,
}

#[derive(Clone, Debug)]
pub(super) struct DaemonFileBindings {
    /// Original source File Item (verified for both Original and Derived representations).
    pub source: BoundItemFile,
    /// Derived output File Item (present for Preview/Remux/Proxy representations).
    pub derived_output: Option<BoundItemFile>,
}

pub(super) struct Daemon {
    pub cache: Arc<FileCache>,
    pub location: LibraryLocation,
    pub platform_sock: PathBuf,
    pub management_sock: Option<String>,
    pairing_auth: Option<PairingAuthContext>,
}

impl Daemon {
    pub(super) fn pairing_identity(&self) -> Option<(PathBuf, String, String, String)> {
        self.pairing_auth.as_ref().map(|auth| {
            (
                resolve_comparable_path(Path::new(&auth.management_sock)),
                auth.workspace.clone(),
                auth.pairing_id.clone(),
                auth.expected.base_url.clone(),
            )
        })
    }
}

/// Live-authorized `MediaSource` wrapper around `CacheSource`.
///
/// Even when 100% of blocks are already warm in the app-private `FileCache`,
/// every `read_at` performs a live authorization check against:
/// 1. the local daemon's live pairing record (for `LibraryLocation::Pair`),
/// 2. the scoped `FileService` manifest (for UDS grant / remote bearer token + CAS integrity),
/// 3. the original source File Item binding (for both `Local` and `Pair`), and
/// 4. any derived output File Item binding (for `Preview`, `Remux`, `Proxy`).
///
/// If the local pairing is disabled/revoked/rotated, the workspace file grant is
/// revoked, or either the original or derived File Item binding is deleted/replaced,
/// the wrapper marks itself revoked, closes and recycles the underlying `CacheSource`
/// immediately before returning, initiates `MediaSession` close, and fails closed.
struct AuthorizedDaemonSource {
    inner: Arc<CacheSource>,
    client: Client,
    manifest: Manifest,
    pairing_auth: Option<PairingAuthContext>,
    bindings: DaemonFileBindings,
    session: OnceLock<Weak<MediaSession>>,
    revoked: AtomicBool,
    revoke_close: Mutex<Option<watch::Receiver<Option<MediaResult<()>>>>>,
}

impl AuthorizedDaemonSource {
    fn new(
        inner: Arc<CacheSource>,
        client: Client,
        manifest: Manifest,
        pairing_auth: Option<PairingAuthContext>,
        bindings: DaemonFileBindings,
    ) -> Self {
        Self {
            inner,
            client,
            manifest,
            pairing_auth,
            bindings,
            session: OnceLock::new(),
            revoked: AtomicBool::new(false),
            revoke_close: Mutex::new(None),
        }
    }

    fn attach_session(&self, session: &Arc<MediaSession>) {
        let _ = self.session.set(Arc::downgrade(session));
    }

    fn start_revoke_close(&self) -> watch::Receiver<Option<MediaResult<()>>> {
        self.revoked.store(true, Ordering::Release);
        let rx = {
            let mut slot = self
                .revoke_close
                .lock()
                .expect("AuthorizedDaemonSource revoke_close");
            if let Some(existing) = slot.as_ref() {
                existing.clone()
            } else {
                let (tx, rx) = watch::channel(None);
                let inner = self.inner.clone();
                tokio::spawn(async move {
                    let result = inner.close().await;
                    let _ = tx.send(Some(result));
                });
                *slot = Some(rx.clone());
                rx
            }
        };
        if let Some(session) = self.session.get().and_then(Weak::upgrade) {
            let _ = session.command(weft_media::MediaCommand::Close);
        }
        rx
    }

    async fn revoke_and_close(&self) {
        let mut rx = self.start_revoke_close();
        loop {
            if rx.borrow().is_some() {
                return;
            }
            if rx.changed().await.is_err() {
                return;
            }
        }
    }
}

impl MediaSource for AuthorizedDaemonSource {
    fn descriptor(&self) -> SourceDescriptor {
        self.inner.descriptor()
    }

    fn read_at(
        &self,
        offset: u64,
        length: usize,
        cancel: CancellationToken,
    ) -> BoxFuture<'_, MediaResult<SourceRead>> {
        Box::pin(async move {
            if self.revoked.load(Ordering::Acquire) {
                self.revoke_and_close().await;
                return Err(MediaError::Io);
            }
            if let Err(error) = verify_daemon_file_authorized(
                &self.client,
                &self.manifest,
                self.pairing_auth.as_ref(),
                &self.bindings,
                Some(&cancel),
            )
            .await
            {
                return match error {
                    LibraryError::Cancelled => Err(MediaError::Cancelled),
                    LibraryError::Closed => Err(MediaError::Closed),
                    LibraryError::Integrity => {
                        self.revoke_and_close().await;
                        Err(MediaError::Integrity)
                    }
                    LibraryError::VersionChanged => {
                        self.revoke_and_close().await;
                        Err(MediaError::SourceChanged)
                    }
                    LibraryError::PermissionDenied | LibraryError::NotFound => {
                        self.revoke_and_close().await;
                        Err(MediaError::Io)
                    }
                    _ => Err(MediaError::Io),
                };
            }
            if self.revoked.load(Ordering::Acquire) {
                self.revoke_and_close().await;
                return Err(MediaError::Io);
            }
            let read = self.inner.read_at(offset, length, cancel).await?;
            if self.revoked.load(Ordering::Acquire) {
                self.revoke_and_close().await;
                return Err(MediaError::Io);
            }
            Ok(read)
        })
    }

    fn close(&self) -> BoxFuture<'_, MediaResult<()>> {
        Box::pin(async move {
            let existing = self
                .revoke_close
                .lock()
                .expect("AuthorizedDaemonSource revoke_close")
                .clone();
            let revoke_result = match existing {
                Some(mut rx) => loop {
                    if let Some(res) = rx.borrow().clone() {
                        break res;
                    }
                    if rx.changed().await.is_err() {
                        break Err(MediaError::Worker);
                    }
                },
                None => Ok(()),
            };
            let inner_result = self.inner.close().await;
            revoke_result.and(inner_result)
        })
    }
}

fn map_pairing_error(error: ConnectError) -> LibraryError {
    match error.code {
        ErrorCode::FailedPrecondition
        | ErrorCode::NotFound
        | ErrorCode::PermissionDenied
        | ErrorCode::Unauthenticated => LibraryError::PermissionDenied,
        _ => LibraryError::from(error),
    }
}

async fn verify_local_pairing_active(auth: &PairingAuthContext) -> Result<()> {
    let live = trove_host::resolve_local_paired_endpoint(
        &auth.management_sock,
        &auth.workspace,
        &auth.pairing_id,
    )
    .await
    .map_err(map_pairing_error)?;
    if live != auth.expected {
        return Err(LibraryError::PermissionDenied);
    }
    Ok(())
}

async fn verify_bound_item_file(client: &Client, bound: &BoundItemFile) -> Result<()> {
    let live_meta = client
        .item_get_file_meta(bound.item.clone())
        .await
        .map_err(|err| match err.code {
            ErrorCode::FailedPrecondition => LibraryError::VersionChanged,
            _ => LibraryError::from(err),
        })?;
    if live_meta.hash != bound.expected_hash || live_meta.size != bound.expected_size {
        return Err(LibraryError::VersionChanged);
    }
    Ok(())
}

async fn verify_daemon_file_authorized(
    client: &Client,
    manifest: &Manifest,
    pairing_auth: Option<&PairingAuthContext>,
    bindings: &DaemonFileBindings,
    cancel: Option<&CancellationToken>,
) -> Result<()> {
    if cancel.is_some_and(CancellationToken::is_cancelled) {
        return Err(LibraryError::Cancelled);
    }
    let (transport, config) = client.connection().ok_or(LibraryError::Unsupported)?;
    let file_client = FileClient::new(transport, config);
    let hash = manifest.hash.clone();
    let check = async {
        // 1. Live local pairing re-validation (fail closed immediately if pairing is
        //    disabled/deleted/rotated on the local daemon even while remote token stays valid).
        if let Some(auth) = pairing_auth {
            verify_local_pairing_active(auth).await?;
        }
        // 2. Live FileService manifest check (enforces workspace file grant / remote bearer token).
        let actual = client
            .run(async move {
                file_client.manifest(&hash).await.map_err(|err| match err {
                    FileError::Remote(connect) => connect,
                    FileError::Cancelled => ConnectError::canceled("file authorization cancelled"),
                    FileError::Invalid(msg) => ConnectError::invalid_argument(msg),
                    _ => ConnectError::unavailable("file authorization check failed"),
                })
            })
            .await
            .map_err(LibraryError::from)?;
        if actual.hash != manifest.hash || actual.size != manifest.size {
            return Err(LibraryError::Integrity);
        }
        // 3. Live original source Item binding check (both Local UDS and Pair modes,
        //    for both Original and Derived representations).
        verify_bound_item_file(client, &bindings.source).await?;
        // 4. Live derived output Item binding check (Preview, Remux, Proxy).
        if let Some(derived) = &bindings.derived_output {
            if derived.expected_hash != manifest.hash || derived.expected_size != manifest.size {
                return Err(LibraryError::Integrity);
            }
            verify_bound_item_file(client, derived).await?;
        }
        Ok(())
    };
    let timed = tokio::time::timeout(DAEMON_AUTH_TIMEOUT, check);
    match cancel {
        Some(token) => tokio::select! {
            biased;
            _ = token.cancelled() => Err(LibraryError::Cancelled),
            res = timed => res.map_err(|_| LibraryError::Unavailable)?,
        },
        None => timed.await.map_err(|_| LibraryError::Unavailable)?,
    }
}

pub async fn connect_daemon(
    platform_sock: String,
    management_sock: Option<String>,
    workspace: String,
    file_grant_token: Option<String>,
    media_cache_root: String,
    location: LibraryLocation,
) -> Result<Arc<TroveLibrary>> {
    validate(
        &platform_sock,
        management_sock.as_deref(),
        &workspace,
        file_grant_token.as_deref(),
        &media_cache_root,
        &location,
    )?;

    // The owned opening task retains and cleans up a late client/cache if the FFI observer detaches.
    tokio::spawn(async move {
        let (client, pairing_auth) = match &location {
            LibraryLocation::Local => {
                let token = match file_grant_token {
                    Some(token) => token,
                    None => {
                        let mgmt = management_sock
                            .as_deref()
                            .ok_or(LibraryError::InvalidInput)?;
                        trove_host::issue_local_file_grant(mgmt, &workspace)
                            .await
                            .map_err(LibraryError::from)?
                    }
                };
                let headers = trove_host::file_grant_headers(&workspace, &token)
                    .map_err(|_| LibraryError::InvalidInput)?;
                (Client::unix_with_headers(&platform_sock, headers)?, None)
            }
            LibraryLocation::Pair { pairing_id } => {
                let mgmt = management_sock
                    .as_deref()
                    .ok_or(LibraryError::InvalidInput)?;
                let endpoint =
                    trove_host::resolve_local_paired_endpoint(mgmt, &workspace, pairing_id)
                        .await
                        .map_err(map_pairing_error)?;
                let client = endpoint.connect_client().map_err(LibraryError::from)?;
                let http = client.connection().is_some_and(|(transport, config)| {
                    matches!(transport, Transport::Http(_))
                        && matches!(config.base_uri().scheme_str(), Some("http" | "https"))
                });
                if !http {
                    client.close().await;
                    return Err(LibraryError::Unsupported);
                }
                let auth = PairingAuthContext {
                    management_sock: mgmt.to_owned(),
                    workspace: workspace.clone(),
                    pairing_id: pairing_id.clone(),
                    expected: endpoint,
                };
                (client, Some(auth))
            }
        };

        let cache_root = PathBuf::from(media_cache_root);
        let cache = tokio::task::spawn_blocking(move || {
            FileCache::open(cache_root, CacheLimits::default())
        })
        .await;
        let cache = match cache
            .map_err(|_| LibraryError::Worker)
            .and_then(|value| value.map_err(cache_error))
        {
            Ok(cache) => Arc::new(cache),
            Err(error) => {
                client.close().await;
                return Err(error);
            }
        };

        let canonical_platform_sock = resolve_comparable_path(Path::new(&platform_sock));
        let inner = Runtime::new(
            client,
            workspace,
            Backing::Daemon(Daemon {
                cache,
                location,
                platform_sock: canonical_platform_sock,
                management_sock,
                pairing_auth,
            }),
        );
        let mut refresh_err = None;
        for _ in 0..3 {
            match inner.refresh().await {
                Ok(()) => {
                    refresh_err = None;
                    break;
                }
                Err(error @ (LibraryError::NotReady | LibraryError::Cancelled)) => {
                    refresh_err = Some(error);
                }
                Err(error) => {
                    refresh_err = Some(error);
                    break;
                }
            }
        }
        if let Some(error) = refresh_err {
            let report = inner.close().await;
            return Err(report.first_error.unwrap_or(error));
        }
        Ok(Arc::new(TroveLibrary { inner }))
    })
    .await
    .map_err(|_| LibraryError::Worker)?
}

fn validate(
    platform_sock: &str,
    management_sock: Option<&str>,
    workspace: &str,
    file_grant_token: Option<&str>,
    media_cache_root: &str,
    location: &LibraryLocation,
) -> Result<()> {
    if !super::valid_scope(workspace)
        || matches!(location, LibraryLocation::Pair { pairing_id } if !super::valid_scope(pairing_id))
    {
        return Err(LibraryError::InvalidInput);
    }
    if !valid_path_str(platform_sock) || !valid_path_str(media_cache_root) {
        return Err(LibraryError::InvalidInput);
    }
    if let Some(mgmt) = management_sock
        && !valid_path_str(mgmt)
    {
        return Err(LibraryError::InvalidInput);
    }
    if let Some(token) = file_grant_token {
        trove_host::file_grant_headers(workspace, token).map_err(|_| LibraryError::InvalidInput)?;
    }
    match location {
        LibraryLocation::Local => {
            if file_grant_token.is_none() && management_sock.is_none() {
                return Err(LibraryError::InvalidInput);
            }
        }
        LibraryLocation::Pair { .. } => {
            if management_sock.is_none() {
                return Err(LibraryError::InvalidInput);
            }
        }
    }
    // Enforce that the app-private media cache is strictly disjoint from the daemon's own
    // `media-cache` (and daemon data root).
    let app_cache = resolve_comparable_path(Path::new(media_cache_root));
    for sock in [Some(platform_sock), management_sock].into_iter().flatten() {
        let sock_path = resolve_comparable_path(Path::new(sock));
        if let Some(daemon_root) = sock_path.parent() {
            let daemon_media_cache = daemon_root.join("media-cache");
            if paths_overlap(&app_cache, &daemon_media_cache) || app_cache == daemon_root {
                return Err(LibraryError::InvalidInput);
            }
        }
    }
    Ok(())
}

fn valid_path_str(value: &str) -> bool {
    !value.trim().is_empty() && !value.contains('\0')
}

fn paths_overlap(a: &Path, b: &Path) -> bool {
    a == b || a.starts_with(b) || b.starts_with(a)
}

/// Resolve the deepest existing ancestor canonically and normalize any non-existent tail lexically,
/// so symlinked temp dirs (e.g. `/var` vs `/private/var` on macOS) compare accurately.
fn resolve_comparable_path(path: &Path) -> PathBuf {
    let abs = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()
            .map(|cwd| cwd.join(path))
            .unwrap_or_else(|_| path.to_path_buf())
    };
    let normalized = lexical_normalize(&abs);
    let mut probe = normalized.as_path();
    let mut tail = Vec::new();
    while !probe.exists() {
        let Some(name) = probe.file_name() else {
            return normalized;
        };
        tail.push(name.to_os_string());
        let Some(parent) = probe.parent() else {
            return normalized;
        };
        probe = parent;
    }
    let mut resolved = std::fs::canonicalize(probe).unwrap_or_else(|_| probe.to_path_buf());
    for part in tail.into_iter().rev() {
        resolved.push(part);
    }
    lexical_normalize(&resolved)
}

fn lexical_normalize(path: &Path) -> PathBuf {
    let mut out = PathBuf::new();
    for comp in path.components() {
        match comp {
            Component::CurDir => {}
            Component::ParentDir => {
                out.pop();
            }
            other => out.push(other.as_os_str()),
        }
    }
    out
}

/// Construct a Connect `ManagementServiceClient<Transport>` over a local Unix socket path.
pub(crate) fn unix_management_client(
    management_sock: &str,
) -> std::result::Result<(Client, trove_management::api::ManagementServiceClient<Transport>), LibraryError>
{
    if !valid_path_str(management_sock) {
        return Err(LibraryError::InvalidInput);
    }
    let client = Client::unix(management_sock)?;
    let (transport, config) = client.connection().ok_or(LibraryError::Unsupported)?;
    let config = config
        .with_default_max_message_size(trove_management::rpc::MAX_CONTROL_BYTES * 2)
        .with_default_element_memory_limit(trove_management::rpc::MAX_CONTROL_BYTES * 4);
    Ok((
        client,
        trove_management::api::ManagementServiceClient::new(transport, config),
    ))
}

impl Daemon {
    pub async fn verify_pairing_active(&self) -> Result<()> {
        if let Some(auth) = &self.pairing_auth {
            let timed = tokio::time::timeout(DAEMON_AUTH_TIMEOUT, verify_local_pairing_active(auth));
            timed.await.map_err(|_| LibraryError::Unavailable)??;
        }
        Ok(())
    }

    pub async fn open_item(
        &self,
        client: &Client,
        space: ItemSpaceKey,
        entry: LibraryEntry,
    ) -> Result<Media> {
        self.verify_pairing_active().await?;
        let expected = entry.file.as_ref().ok_or(LibraryError::InvalidInput)?;
        let get = GetItem {
            space,
            item_id: entry.item_id.clone(),
        };
        let actual = client.item_get_file_meta(get.clone()).await?;
        if actual.hash != expected.hash || actual.size != expected.size {
            return Err(LibraryError::VersionChanged);
        }
        let bindings = DaemonFileBindings {
            source: BoundItemFile {
                item: get,
                expected_hash: actual.hash.clone(),
                expected_size: actual.size,
            },
            derived_output: None,
        };
        self.open_fixed(client, actual, entry, Representation::Original, bindings)
            .await
    }

    pub async fn open_fixed(
        &self,
        client: &Client,
        file: ItemFile,
        entry: LibraryEntry,
        representation: Representation,
        bindings: DaemonFileBindings,
    ) -> Result<Media> {
        let manifest = Manifest {
            hash: file.hash.clone(),
            size: file.size,
        };
        // Enforce live pairing, grant/token, source Item, and derived output Item
        // authorization BEFORE opening any warm-cached `FileCache::open_remote` reader (F01 / P0-2).
        verify_daemon_file_authorized(
            client,
            &manifest,
            self.pairing_auth.as_ref(),
            &bindings,
            None,
        )
        .await?;

        let cache = self.cache.clone();
        let cache_client = client.clone();
        let cache_manifest = manifest.clone();
        let reader =
            tokio::task::spawn_blocking(move || cache.open_remote(cache_manifest, cache_client, 60))
                .await
                .map_err(|_| LibraryError::Worker)?
                .map_err(cache_error)?;

        let cache_source = Arc::new(CacheSource::new(reader, representation.clone())?);
        let auth_source = Arc::new(AuthorizedDaemonSource::new(
            cache_source,
            client.clone(),
            manifest,
            self.pairing_auth.clone(),
            bindings,
        ));
        let source: Arc<dyn MediaSource> = auth_source.clone();
        let inner = match MediaSession::open(source.clone()) {
            Ok(session) => {
                auth_source.attach_session(&session);
                session
            }
            Err(error) => {
                let _ = source.close().await;
                return Err(error.into());
            }
        };
        Ok(Media {
            session: Arc::new(crate::TroveMediaSession { inner }),
            info: LibraryMediaInfo {
                item_id: entry.item_id,
                entry_id: entry.entry_id,
                display_name: entry.display_name,
                file: LibraryFile {
                    hash: file.hash,
                    size: file.size,
                    media_type: file.media_type,
                },
                representation: representation.into(),
            },
            owner: Weak::new(),
            revision: 0,
            target_validated: false,
            derivation: None,
        })
    }

    pub async fn close(
        &self,
        client: &Client,
        mut report: LibraryCloseReport,
    ) -> LibraryCloseReport {
        match self.cache.close().await {
            Ok(()) => report.cache_closed = true,
            Err(error) => record(&mut report, cache_error(error)),
        }
        report.client_cleanup_acknowledged = client.close().await;
        report.client_local_drained = client.stats.calls.load(Ordering::Relaxed) == 0
            && client.stats.watches.load(Ordering::Relaxed) == 0
            && client.stats.buffered.load(Ordering::Relaxed) == 0
            && client.stats.closed.load(Ordering::Relaxed);
        if !report.client_local_drained {
            record(&mut report, LibraryError::Worker);
        }
        // Never closes the external daemon (`host_closed` remains `None`).
        report
    }
}

fn cache_error(error: CacheError) -> LibraryError {
    match error {
        CacheError::Closed => LibraryError::Closed,
        CacheError::Busy => LibraryError::Busy,
        CacheError::Cancelled => LibraryError::Cancelled,
        CacheError::Invalid(_) => LibraryError::InvalidInput,
        CacheError::Integrity(_) => LibraryError::Integrity,
        CacheError::Worker => LibraryError::Worker,
        CacheError::Http(401 | 403) => LibraryError::PermissionDenied,
        CacheError::Http(_) => LibraryError::Unavailable,
        CacheError::Source(ref source) => match source.as_ref() {
            FileError::Remote(connect) => LibraryError::from(connect.clone()),
            _ => LibraryError::Storage,
        },
        _ => LibraryError::Storage,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validate_rejects_empty_fields_and_overlapping_daemon_media_cache() {
        let dir = tempfile::tempdir().unwrap();
        let sock = dir.path().join("platform.sock");
        let sock_str = sock.to_str().unwrap();
        let mgmt = dir.path().join("management.sock");
        let mgmt_str = mgmt.to_str().unwrap();
        let valid_grant = "a".repeat(64);
        let disjoint_cache = dir.path().join("app-private-cache");
        let disjoint_str = disjoint_cache.to_str().unwrap();

        // Explicit grant token works without management_sock.
        assert!(
            validate(
                sock_str,
                None,
                "ws-1",
                Some(&valid_grant),
                disjoint_str,
                &LibraryLocation::Local
            )
            .is_ok()
        );
        // Missing explicit grant token is allowed ONLY when management_sock is provided.
        assert!(
            validate(
                sock_str,
                Some(mgmt_str),
                "ws-1",
                None,
                disjoint_str,
                &LibraryLocation::Local
            )
            .is_ok()
        );
        assert_eq!(
            validate(
                sock_str,
                None,
                "ws-1",
                None,
                disjoint_str,
                &LibraryLocation::Local
            ),
            Err(LibraryError::InvalidInput)
        );
        // Paired location requires management_sock (with or without explicit local file grant).
        assert!(
            validate(
                sock_str,
                Some(mgmt_str),
                "ws-1",
                None,
                disjoint_str,
                &LibraryLocation::Pair {
                    pairing_id: "peer-1".into()
                }
            )
            .is_ok()
        );
        assert_eq!(
            validate(
                sock_str,
                None,
                "ws-1",
                Some(&valid_grant),
                disjoint_str,
                &LibraryLocation::Pair {
                    pairing_id: "peer-1".into()
                }
            ),
            Err(LibraryError::InvalidInput)
        );
        assert_eq!(
            validate(
                "",
                None,
                "ws-1",
                Some(&valid_grant),
                disjoint_str,
                &LibraryLocation::Local
            ),
            Err(LibraryError::InvalidInput)
        );
        assert_eq!(
            validate(
                sock_str,
                None,
                "",
                Some(&valid_grant),
                disjoint_str,
                &LibraryLocation::Local
            ),
            Err(LibraryError::InvalidInput)
        );
        assert_eq!(
            validate(
                sock_str,
                Some(mgmt_str),
                "ws-1",
                Some(""),
                disjoint_str,
                &LibraryLocation::Local
            ),
            Err(LibraryError::InvalidInput)
        );
        assert_eq!(
            validate(
                sock_str,
                None,
                "ws-1",
                Some(&valid_grant),
                "",
                &LibraryLocation::Local
            ),
            Err(LibraryError::InvalidInput)
        );
        assert_eq!(
            validate(
                sock_str,
                Some(""),
                "ws-1",
                Some(&valid_grant),
                disjoint_str,
                &LibraryLocation::Local
            ),
            Err(LibraryError::InvalidInput)
        );
        // Overlapping daemon `media-cache` and daemon root MUST be rejected!
        let daemon_cache = dir.path().join("media-cache");
        assert_eq!(
            validate(
                sock_str,
                None,
                "ws-1",
                Some(&valid_grant),
                daemon_cache.to_str().unwrap(),
                &LibraryLocation::Local
            ),
            Err(LibraryError::InvalidInput)
        );
        assert_eq!(
            validate(
                sock_str,
                None,
                "ws-1",
                Some(&valid_grant),
                daemon_cache.join("sub").to_str().unwrap(),
                &LibraryLocation::Local
            ),
            Err(LibraryError::InvalidInput)
        );
        assert_eq!(
            validate(
                sock_str,
                None,
                "ws-1",
                Some(&valid_grant),
                dir.path().to_str().unwrap(),
                &LibraryLocation::Local
            ),
            Err(LibraryError::InvalidInput)
        );
    }
}
