use super::{
    LibraryCloseReport, LibraryEntry, LibraryError, LibraryFile, LibraryLocation, LibraryMediaInfo,
    TroveLibrary,
    runtime::{Backing, Media, Runtime, record},
};
use std::{
    path::PathBuf,
    sync::{Arc, Weak, atomic::Ordering},
    time::Duration,
};
use trove_host::TroveHost;
use weft_core::{
    client::Client,
    items::{GetItem, ItemFile, ItemSpaceKey, LocalFileStatus},
    transport::Transport,
};
use weft_file_cache::{CacheError, CacheLimits, FileCache, Manifest};
use weft_media::{CacheSource, MediaSession, MediaSource, Representation};

type Result<T> = std::result::Result<T, LibraryError>;
pub(super) enum Host {
    Owned(Arc<TroveHost>),
    Borrowed(Arc<TroveHost>),
}
impl Host {
    pub fn get(&self) -> &Arc<TroveHost> {
        match self {
            Self::Owned(host) | Self::Borrowed(host) => host,
        }
    }
    async fn close(&self) -> Option<Result<()>> {
        match self {
            Self::Owned(host) => Some(host.close().await.map_err(|_| LibraryError::Host)),
            Self::Borrowed(_) => None,
        }
    }
}

pub(super) struct Native {
    pub host: Host,
    pub cache: Arc<FileCache>,
    pub location: LibraryLocation,
    expected_pairing: Option<(String, String, String, String)>,
}

impl Native {
    pub(super) async fn verify_pairing_active(&self, space: &ItemSpaceKey) -> Result<()> {
        let Some((pairing_id, expected_url, expected_token, expected_cert)) =
            &self.expected_pairing
        else {
            return Ok(());
        };
        let live = self
            .host
            .get()
            .files()
            .owner()
            .paired_record(&space.app_id, &space.workspace_id, pairing_id)
            .await
            .map_err(|err| match err.code {
                weft_core::ErrorCode::FailedPrecondition
                | weft_core::ErrorCode::NotFound
                | weft_core::ErrorCode::PermissionDenied
                | weft_core::ErrorCode::Unauthenticated => LibraryError::PermissionDenied,
                _ => LibraryError::from(err),
            })?;
        if live.base_url != *expected_url
            || live.bearer_token != *expected_token
            || live.trusted_cert_pem != *expected_cert
        {
            return Err(LibraryError::PermissionDenied);
        }
        Ok(())
    }

    pub(super) fn owner_identity(&self) -> String {
        self.host.get().files().owner().identity().to_owned()
    }

    pub(super) fn root_path(&self) -> PathBuf {
        let files = self.host.get().files();
        let root = files.root();
        std::fs::canonicalize(root).unwrap_or_else(|_| root.to_path_buf())
    }
}

/// Private queued input, never a foreign DTO or Debug value.
pub(super) enum PreparedCapture {
    Local(trove_host::browser_capture::Config),
    Remote(trove_host::browser_capture::RemoteConfig),
}

pub(super) fn config(root: String) -> trove_host::Config {
    trove_host::Config {
        files: weft_file_host::Config {
            data_root: PathBuf::from(root),
            log_filter: "warn".into(),
            ingest: weft_ingest::Config {
                provider_capacity: Default::default(),
                lease_ms: 30_000,
                call_timeout: Duration::from_secs(60),
                max_staging_bytes: 256 * 1024 * 1024,
            },
        },
        routes: None,
    }
}

pub async fn open_existing(
    root: String,
    workspace: String,
    location: LibraryLocation,
) -> Result<Arc<TroveLibrary>> {
    validate(&workspace, &location)?;
    // The owned opening task retains a late Host/cache result when an FFI observer detaches.
    tokio::spawn(async move {
        let host = TroveHost::open(config(root))
            .await
            .map_err(|_| LibraryError::Host)?;
        assemble(Host::Owned(host), workspace, location).await
    })
    .await
    .map_err(|_| LibraryError::Worker)?
}

pub async fn initialize_local(root: String, workspace: String) -> Result<Arc<TroveLibrary>> {
    if !std::path::Path::new(&root).is_absolute() {
        return Err(LibraryError::InvalidInput);
    }
    validate(&workspace, &LibraryLocation::Local)?;
    tokio::spawn(async move {
        let host = TroveHost::initialize(config(root))
            .await
            .map_err(|_| LibraryError::Host)?;
        assemble(Host::Owned(host), workspace, LibraryLocation::Local).await
    })
    .await
    .map_err(|_| LibraryError::Worker)?
}

pub async fn from_host(
    host: Arc<TroveHost>,
    workspace: String,
    location: LibraryLocation,
) -> Result<Arc<TroveLibrary>> {
    validate(&workspace, &location)?;
    tokio::spawn(assemble(Host::Borrowed(host), workspace, location))
        .await
        .map_err(|_| LibraryError::Worker)?
}

fn validate(workspace: &str, location: &LibraryLocation) -> Result<()> {
    if !super::valid_scope(workspace)
        || matches!(location, LibraryLocation::Pair { pairing_id } if !super::valid_scope(pairing_id))
    {
        return Err(LibraryError::InvalidInput);
    }
    Ok(())
}

pub(super) async fn assemble(
    host: Host,
    workspace: String,
    location: LibraryLocation,
) -> Result<Arc<TroveLibrary>> {
    let base = Client::direct(host.get().files().owner());
    let expected_pairing = match &location {
        LibraryLocation::Local => None,
        LibraryLocation::Pair { pairing_id } => {
            let record = match host
                .get()
                .files()
                .owner()
                .paired_record("trove", &workspace, pairing_id)
                .await
            {
                Ok(record) => record,
                Err(error) => {
                    base.close().await;
                    host.close().await;
                    return Err(match error.code {
                        weft_core::ErrorCode::FailedPrecondition
                        | weft_core::ErrorCode::NotFound
                        | weft_core::ErrorCode::PermissionDenied
                        | weft_core::ErrorCode::Unauthenticated => LibraryError::PermissionDenied,
                        _ => LibraryError::from(error),
                    });
                }
            };
            Some((
                pairing_id.clone(),
                record.base_url,
                record.bearer_token,
                record.trusted_cert_pem,
            ))
        }
    };
    let client = match &location {
        LibraryLocation::Local => Ok(base.clone()),
        LibraryLocation::Pair { pairing_id } => base
            .via_pair("trove", &workspace, pairing_id)
            .await
            .map_err(Into::into),
    };
    let client = match client {
        Ok(client) => client,
        Err(error) => {
            base.close().await;
            host.close().await;
            return Err(error);
        }
    };
    if matches!(location, LibraryLocation::Pair { .. }) {
        base.close().await;
        let http = client.connection().is_some_and(|(transport, config)| {
            matches!(transport, Transport::Http(_))
                && matches!(config.base_uri().scheme_str(), Some("http" | "https"))
        });
        if !http {
            client.close().await;
            host.close().await;
            return Err(LibraryError::Unsupported);
        }
    }
    // This private media cache is disjoint from CAS, staging, mount-cache and derivation scratch.
    let cache_root = host.get().files().root().join("media-cache");
    let cache =
        tokio::task::spawn_blocking(move || FileCache::open(cache_root, CacheLimits::default()))
            .await;
    let cache = match cache
        .map_err(|_| LibraryError::Worker)
        .and_then(|value| value.map_err(cache_error))
    {
        Ok(cache) => Arc::new(cache),
        Err(error) => {
            client.close().await;
            host.close().await;
            return Err(error);
        }
    };
    let inner = Runtime::new(
        client,
        workspace,
        Backing::Native(Native {
            host,
            cache,
            location,
            expected_pairing,
        }),
    );
    if let Err(error) = inner.refresh().await {
        inner.close().await;
        return Err(error);
    }
    Ok(Arc::new(TroveLibrary { inner }))
}

impl Native {
    pub(super) fn prepare_capture(
        &self,
        workspace_id: String,
        config: super::CaptureConfig,
        management_token: Option<String>,
    ) -> std::result::Result<PreparedCapture, super::CaptureError> {
        use super::{CaptureError, CaptureErrorKind, CaptureRoute};
        use trove_host::browser_capture::{Config, Destination, RemoteConfig};
        use trove_management::api::{RouteChoice, route_choice::Selection};
        let config = Config {
            destination: Destination {
                workspace_id,
                parent_item_id: config.parent_item_id,
                route: RouteChoice {
                    selection: Some(match config.route {
                        CaptureRoute::Direct => Selection::Direct(true),
                        CaptureRoute::Node { node_id } => Selection::Node(node_id),
                        CaptureRoute::Pool { pool_id } => Selection::Pool(pool_id),
                    }),
                    ..Default::default()
                },
                max_file_bytes: config.max_file_bytes,
            },
            extension_origin: config.extension_origin,
            listen: ([127, 0, 0, 1], config.listen_port).into(),
        };
        match (&self.location, management_token) {
            (LibraryLocation::Local, None) => Ok(PreparedCapture::Local(config)),
            (LibraryLocation::Local, Some(_)) => {
                Err(CaptureError::kind(CaptureErrorKind::InvalidInput))
            }
            (LibraryLocation::Pair { .. }, None) => {
                Err(CaptureError::kind(CaptureErrorKind::Unauthenticated))
            }
            (LibraryLocation::Pair { .. }, Some(token)) => {
                // The original input drops here; only the validated sensitive HeaderValue is queued.
                Ok(PreparedCapture::Remote(RemoteConfig::new(config, &token)?))
            }
        }
    }

    pub(super) async fn enable_capture(
        &self,
        client: &Client,
        config: PreparedCapture,
    ) -> std::result::Result<Arc<super::TroveCaptureSession>, super::CaptureError> {
        let capture = match config {
            PreparedCapture::Local(config) => {
                self.host.get().enable_browser_capture(config).await?
            }
            PreparedCapture::Remote(config) => {
                self.host
                    .get()
                    .enable_remote_browser_capture(client, config)
                    .await?
            }
        };
        Ok(super::TroveCaptureSession::new(capture))
    }

    pub async fn open_item(
        &self,
        client: &Client,
        space: ItemSpaceKey,
        entry: LibraryEntry,
    ) -> Result<Media> {
        let expected = entry.file.as_ref().ok_or(LibraryError::InvalidInput)?;
        let get = GetItem {
            space,
            item_id: entry.item_id.clone(),
        };
        let actual = client.item_get_file_meta(get.clone()).await?;
        if actual.hash != expected.hash || actual.size != expected.size {
            return Err(LibraryError::VersionChanged);
        }
        self.open_fixed(client, get, actual, entry, Representation::Original)
            .await
    }

    pub async fn open_fixed(
        &self,
        client: &Client,
        get: GetItem,
        file: ItemFile,
        entry: LibraryEntry,
        representation: Representation,
    ) -> Result<Media> {
        let cache = self.cache.clone();
        let reader = match &self.location {
            LibraryLocation::Local => {
                let ready = client.item_file_state(get).await?;
                if ready.hash != file.hash {
                    return Err(LibraryError::VersionChanged);
                }
                if ready.status != LocalFileStatus::Ready || ready.verified_bytes != file.size {
                    return Err(LibraryError::NotReady);
                }
                let reader = self
                    .host
                    .get()
                    .files()
                    .files()
                    .open_reader(&file.hash)
                    .await
                    .map_err(|_| LibraryError::Storage)?;
                if reader.manifest().hash != file.hash || reader.manifest().size != file.size {
                    return Err(LibraryError::Integrity);
                }
                tokio::task::spawn_blocking(move || cache.open_local(reader))
                    .await
                    .map_err(|_| LibraryError::Worker)?
                    .map_err(cache_error)?
            }
            LibraryLocation::Pair { .. } => {
                let client = client.clone();
                let manifest = Manifest {
                    hash: file.hash.clone(),
                    size: file.size,
                };
                tokio::task::spawn_blocking(move || cache.open_remote(manifest, client, 60))
                    .await
                    .map_err(|_| LibraryError::Worker)?
                    .map_err(cache_error)?
            }
        };
        let source = Arc::new(CacheSource::new(reader, representation.clone())?);
        let inner = match MediaSession::open(source.clone()) {
            Ok(session) => session,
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
        if let Some(result) = self.host.close().await {
            report.host_closed = Some(result.is_ok());
            if let Err(error) = result {
                record(&mut report, error);
            }
        }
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
        _ => LibraryError::Storage,
    }
}
