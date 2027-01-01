//! Shared live-authorized remote `MediaSource` wrapper around `CacheSource`.
//!
//! Used by both `Backing::Daemon` (`LibraryLocation::Local` grant-scoped UDS and
//! `LibraryLocation::Pair`) and `Backing::Native` (`LibraryLocation::Pair`) so that
//! even when 100% of blocks are warm in `FileCache`, every read and re-open performs
//! live re-validation of:
//! 1. local pairing status (when paired),
//! 2. `FileService::manifest` authorization + CAS manifest identity,
//! 3. live original source File Item binding (`hash`, `size`), and
//! 4. live derived output File Item binding (for `Preview`, `Remux`, `Proxy`).

use super::{
    LibraryEntry, LibraryError, LibraryFile, LibraryMediaInfo,
    runtime::{Media, OpenOptions, Shared, open_session},
};
use futures::future::BoxFuture;
use std::{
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
};
use weft_file_cache::{CacheError, FileCache, Manifest};
use weft_media::{
    CacheSource, MediaError, MediaResult, MediaSession, MediaSource, Representation,
    SourceDescriptor, SourceRead,
};

type Result<T> = std::result::Result<T, LibraryError>;

pub(super) const LIVE_AUTH_TIMEOUT: Duration = Duration::from_secs(15);

#[derive(Clone, Debug)]
pub(super) struct BoundItemFile {
    pub item: GetItem,
    pub expected_hash: String,
    pub expected_size: u64,
}

#[derive(Clone, Debug)]
pub(super) struct AuthorizedFileBindings {
    /// Original source File Item (verified for both Original and Derived representations).
    pub source: BoundItemFile,
    /// Derived output File Item (present for Preview/Remux/Proxy representations).
    pub derived_output: Option<BoundItemFile>,
}

impl AuthorizedFileBindings {
    pub(super) fn target_item(&self) -> &GetItem {
        self.derived_output
            .as_ref()
            .map_or(&self.source.item, |derived| &derived.item)
    }
}

#[derive(Clone)]
pub(crate) enum LivePairingAuth {
    Daemon {
        management_sock: String,
        workspace: String,
        pairing_id: String,
        expected: trove_host::ResolvedPairedEndpoint,
    },
    Native {
        host: Weak<trove_host::TroveHost>,
        space: ItemSpaceKey,
        pairing_id: String,
        expected_route: &'static str,
        expected_url: String,
        expected_token: String,
        expected_cert: String,
    },
}

impl LivePairingAuth {
    async fn verify_active_raw(&self) -> std::result::Result<(), ConnectError> {
        match self {
            Self::Daemon {
                management_sock,
                workspace,
                pairing_id,
                expected,
            } => {
                let live = trove_host::resolve_local_paired_endpoint(
                    management_sock,
                    workspace,
                    pairing_id,
                )
                .await?;
                if live != *expected {
                    return Err(ConnectError::permission_denied(
                        "local daemon pairing endpoint changed or was rotated",
                    ));
                }
                Ok(())
            }
            Self::Native {
                host,
                space,
                pairing_id,
                expected_route,
                expected_url,
                expected_token,
                expected_cert,
            } => {
                let Some(host) = host.upgrade() else {
                    return Err(ConnectError::aborted("local host is closed"));
                };
                let live = host
                    .files()
                    .owner()
                    .paired_record(&space.app_id, &space.workspace_id, pairing_id)
                    .await?;
                if live.route.as_str() != *expected_route
                    || live.base_url != *expected_url
                    || live.bearer_token != *expected_token
                    || live.trusted_cert_pem != *expected_cert
                {
                    return Err(ConnectError::permission_denied(
                        "local native pairing record changed or was rotated",
                    ));
                }
                Ok(())
            }
        }
    }

    pub(super) async fn verify_active(&self) -> Result<()> {
        match self {
            Self::Native { host, .. } if host.upgrade().is_none() => Err(LibraryError::Closed),
            _ => self.verify_active_raw().await.map_err(map_pairing_error),
        }
    }

    pub(crate) async fn verify_active_timed(&self) -> Result<()> {
        let timed = tokio::time::timeout(LIVE_AUTH_TIMEOUT, self.verify_active());
        timed.await.map_err(|_| LibraryError::Unavailable)?
    }

    pub(super) async fn verify_active_ui_timed(
        &self,
    ) -> std::result::Result<(), trove_ui::UiError> {
        if let Self::Native { host, .. } = self
            && host.upgrade().is_none()
        {
            return Err(trove_ui::UiError::new(
                trove_ui::UiErrorCode::Closed,
                "library session closed",
            ));
        }
        let timed = tokio::time::timeout(LIVE_AUTH_TIMEOUT, self.verify_active_raw());
        match timed.await {
            Ok(Ok(())) => Ok(()),
            Ok(Err(error)) => Err(map_pairing_connect_error_to_ui(error)),
            Err(_) => Err(trove_ui::UiError::new(
                trove_ui::UiErrorCode::DeadlineExceeded,
                "local pairing authorization check timed out",
            )),
        }
    }
}

pub(super) fn map_pairing_error(error: ConnectError) -> LibraryError {
    match error.code {
        ErrorCode::FailedPrecondition
        | ErrorCode::NotFound
        | ErrorCode::PermissionDenied
        | ErrorCode::Unauthenticated => LibraryError::PermissionDenied,
        ErrorCode::Unknown => LibraryError::Unavailable,
        _ => LibraryError::from(error),
    }
}

pub(crate) fn map_pairing_connect_error_to_ui(error: ConnectError) -> trove_ui::UiError {
    use trove_ui::{UiError, UiErrorCode};

    match error.code {
        ErrorCode::FailedPrecondition
        | ErrorCode::NotFound
        | ErrorCode::PermissionDenied
        | ErrorCode::Unauthenticated => {
            UiError::permission_denied("local pairing disabled, revoked, or rotated")
        }
        ErrorCode::Unknown => UiError::new(UiErrorCode::OutcomeUnknown, error.to_string()),
        ErrorCode::Unavailable => UiError::new(UiErrorCode::Unavailable, error.to_string()),
        ErrorCode::DeadlineExceeded => {
            UiError::new(UiErrorCode::DeadlineExceeded, error.to_string())
        }
        ErrorCode::ResourceExhausted => {
            UiError::new(UiErrorCode::ResourceExhausted, error.to_string())
        }
        ErrorCode::Canceled => UiError::new(UiErrorCode::Cancelled, error.to_string()),
        _ => UiError::from(error),
    }
}

pub(super) fn cache_error(error: CacheError) -> LibraryError {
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
            FileError::Integrity(_) => LibraryError::Integrity,
            FileError::Cancelled => LibraryError::Cancelled,
            FileError::Invalid(_) => LibraryError::InvalidInput,
            FileError::Busy => LibraryError::Busy,
            _ => LibraryError::Storage,
        },
        _ => LibraryError::Storage,
    }
}

// Preserve local daemon interruption evidence before the public error mapping loses it.
// Only source reads supply this witness, never preflight or resident-block checks.
fn authorization_error(error: ConnectError, interrupted: Option<&AtomicBool>) -> LibraryError {
    if let Some(interrupted) = interrupted
        && super::runtime::local_daemon_interrupted(&error)
    {
        interrupted.store(true, Ordering::Release);
    }
    LibraryError::from(error)
}

async fn verify_bound_item_file(
    client: &Client,
    bound: &BoundItemFile,
    interrupted: Option<&AtomicBool>,
) -> Result<()> {
    let live_meta = client
        .item_get_file_meta(bound.item.clone())
        .await
        .map_err(|err| match err.code {
            ErrorCode::FailedPrecondition => LibraryError::VersionChanged,
            _ => authorization_error(err, interrupted),
        })?;
    if live_meta.hash != bound.expected_hash || live_meta.size != bound.expected_size {
        return Err(LibraryError::VersionChanged);
    }
    Ok(())
}

async fn verify_file_authorized(
    client: &Client,
    manifest: &Manifest,
    pairing_auth: Option<&LivePairingAuth>,
    bindings: &AuthorizedFileBindings,
    cancel: Option<&CancellationToken>,
    interrupted: Option<&AtomicBool>,
) -> Result<()> {
    if cancel.is_some_and(CancellationToken::is_cancelled) {
        return Err(LibraryError::Cancelled);
    }
    let (transport, config) = client.connection().ok_or(LibraryError::Unsupported)?;
    let interrupted = interrupted.filter(|_| {
        pairing_auth.is_none() && matches!(&transport, weft_core::transport::Transport::Unix(_))
    });
    let file_client = FileClient::new(transport, config);
    let hash = manifest.hash.clone();
    let check = async {
        // 1. Live local pairing re-validation (fail closed immediately if pairing is
        //    disabled/deleted/rotated locally even while remote peer credentials stay valid).
        if let Some(auth) = pairing_auth {
            auth.verify_active().await?;
        }
        // 2. Live FileService manifest check (enforces workspace file grant / remote bearer token).
        let actual = client
            .run(async move {
                file_client.manifest(&hash).await.map_err(|err| match err {
                    FileError::Remote(connect) => connect,
                    FileError::Cancelled => ConnectError::canceled("file authorization cancelled"),
                    FileError::Invalid(msg) => ConnectError::invalid_argument(msg),
                    FileError::Integrity(msg) => ConnectError::new(ErrorCode::DataLoss, msg),
                    FileError::Busy => ConnectError::resource_exhausted("file authorization busy"),
                    _ => ConnectError::unavailable("file authorization check failed"),
                })
            })
            .await
            .map_err(|error| authorization_error(error, interrupted))?;
        if actual.hash != manifest.hash || actual.size != manifest.size {
            return Err(LibraryError::Integrity);
        }
        // 3. Live original source Item binding check (Original and Derived representations).
        verify_bound_item_file(client, &bindings.source, interrupted).await?;
        // 4. Live derived output Item binding check (Preview, Remux, Proxy).
        if let Some(derived) = &bindings.derived_output {
            if derived.expected_hash != manifest.hash || derived.expected_size != manifest.size {
                return Err(LibraryError::Integrity);
            }
            verify_bound_item_file(client, derived, interrupted).await?;
        }
        Ok(())
    };
    let timed = tokio::time::timeout(LIVE_AUTH_TIMEOUT, check);
    match cancel {
        Some(token) => tokio::select! {
            biased;
            _ = token.cancelled() => Err(LibraryError::Cancelled),
            res = timed => res.map_err(|_| LibraryError::Unavailable)?,
        },
        None => timed.await.map_err(|_| LibraryError::Unavailable)?,
    }
}

/// Live-authorized `MediaSource` wrapper around `CacheSource`.
///
/// Even when 100% of blocks are already warm in `FileCache`, every `read_at` performs live
/// re-validation of local pairing, remote `FileService::manifest`, original source Item binding,
/// and any derived output Item binding. On revocation or binding mutation, it marks itself
/// revoked, closes and recycles the underlying `CacheSource` immediately before returning,
/// initiates `MediaSession` close, and fails closed.
pub(super) struct AuthorizedCacheSource {
    inner: Arc<CacheSource>,
    client: Client,
    manifest: Manifest,
    pairing_auth: Option<LivePairingAuth>,
    bindings: AuthorizedFileBindings,
    session: OnceLock<Weak<MediaSession>>,
    owner: OnceLock<Weak<Shared>>,
    revoked: AtomicBool,
    interrupted_read: AtomicBool,
    closed_cleanly: AtomicBool,
    revoke_close: Mutex<Option<watch::Receiver<Option<MediaResult<()>>>>>,
}

impl AuthorizedCacheSource {
    fn new(
        inner: Arc<CacheSource>,
        client: Client,
        manifest: Manifest,
        pairing_auth: Option<LivePairingAuth>,
        bindings: AuthorizedFileBindings,
    ) -> Self {
        Self {
            inner,
            client,
            manifest,
            pairing_auth,
            bindings,
            session: OnceLock::new(),
            owner: OnceLock::new(),
            revoked: AtomicBool::new(false),
            interrupted_read: AtomicBool::new(false),
            closed_cleanly: AtomicBool::new(false),
            revoke_close: Mutex::new(None),
        }
    }

    fn attach_session(&self, session: &Arc<MediaSession>) {
        let _ = self.session.set(Arc::downgrade(session));
    }

    pub(super) fn attach_owner(&self, owner: Weak<Shared>) {
        let _ = self.owner.set(owner);
    }

    fn start_revoke_close(&self) -> watch::Receiver<Option<MediaResult<()>>> {
        self.revoked.store(true, Ordering::Release);
        let rx = {
            let mut slot = self
                .revoke_close
                .lock()
                .expect("AuthorizedCacheSource revoke_close");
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

    pub(super) fn interrupted_read_closed(&self) -> bool {
        self.pairing_auth.is_none()
            && self.bindings.derived_output.is_none()
            && self.closed_cleanly.load(Ordering::Acquire)
            && self.interrupted_read.load(Ordering::Acquire)
            && !self.revoked.load(Ordering::Acquire)
    }

    pub(super) async fn authorize(&self, cancel: &CancellationToken) -> MediaResult<()> {
        self.check_authorization(cancel, None).await
    }

    async fn check_authorization(
        &self,
        cancel: &CancellationToken,
        interrupted: Option<&AtomicBool>,
    ) -> MediaResult<()> {
        if self.revoked.load(Ordering::Acquire) {
            self.revoke_and_close().await;
            return Err(MediaError::Io);
        }
        if let Err(error) = verify_file_authorized(
            &self.client,
            &self.manifest,
            self.pairing_auth.as_ref(),
            &self.bindings,
            Some(cancel),
            interrupted,
        )
        .await
        {
            // Adjacent reads project failures to cancellation. Preserve a real
            // denial before projecting it to the media domain.
            if let Some(owner) = self.owner.get().and_then(Weak::upgrade) {
                owner.observe_access_error(error);
            }
            return match error {
                LibraryError::Cancelled => Err(MediaError::Cancelled),
                LibraryError::Closed => {
                    self.revoke_and_close().await;
                    Err(MediaError::Closed)
                }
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
        Ok(())
    }
}

impl MediaSource for AuthorizedCacheSource {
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
            let interrupted = AtomicBool::new(false);
            if let Err(error) = self.check_authorization(&cancel, Some(&interrupted)).await {
                if error == MediaError::Io && interrupted.into_inner() && !cancel.is_cancelled() {
                    self.interrupted_read.store(true, Ordering::Release);
                }
                return Err(error);
            }
            let read = match self.inner.read_at(offset, length, cancel).await {
                Ok(read) => read,
                Err(err) => {
                    if matches!(
                        err,
                        MediaError::Integrity | MediaError::Closed | MediaError::SourceChanged
                    ) {
                        self.revoke_and_close().await;
                    }
                    return Err(err);
                }
            };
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
                .expect("AuthorizedCacheSource revoke_close")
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
            let result = revoke_result.and(inner_result);
            self.closed_cleanly.store(result.is_ok(), Ordering::Release);
            result
        })
    }
}

pub(super) async fn open_authorized_remote_media(
    (cache, pairing_auth): (&Arc<FileCache>, Option<LivePairingAuth>),
    client: &Client,
    file: ItemFile,
    entry: LibraryEntry,
    representation: Representation,
    bindings: AuthorizedFileBindings,
    options: OpenOptions<'_>,
) -> Result<Media> {
    let manifest = Manifest {
        hash: file.hash.clone(),
        size: file.size,
    };
    // Enforce live pairing, grant/token, source Item, and derived output Item
    // authorization BEFORE opening any warm-cached `FileCache::open_remote` reader.
    verify_file_authorized(
        client,
        &manifest,
        pairing_auth.as_ref(),
        &bindings,
        options.preflight,
        None,
    )
    .await?;

    let cache = cache.clone();
    let cache_client = client.clone();
    let cache_manifest = manifest.clone();
    let reader =
        tokio::task::spawn_blocking(move || cache.open_remote(cache_manifest, cache_client, 60))
            .await
            .map_err(|_| LibraryError::Worker)?
            .map_err(cache_error)?;

    let cache_source = Arc::new(CacheSource::new(reader, representation.clone())?);
    let auth_source = Arc::new(AuthorizedCacheSource::new(
        cache_source,
        client.clone(),
        manifest,
        pairing_auth,
        bindings,
    ));
    let source: Arc<dyn MediaSource> = auth_source.clone();
    let inner = match open_session(source.clone(), options.adjacent) {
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
        image_access: super::runtime::ImageAccess::Remote(Arc::downgrade(&auth_source)),
        owner: Weak::new(),
        revision: 0,
        target_validated: false,
        derivation: None,
    })
}
