use super::{
    LibraryCloseReport, LibraryEntry, LibraryError, LibraryFile, LibraryLocation, LibraryMediaInfo,
    TroveLibrary,
    authorized::{
        AuthorizedFileBindings, LivePairingAuth, cache_error, map_pairing_error,
        open_authorized_remote_media,
    },
    runtime::{Backing, Media, OpenOptions, Runtime, record},
};
use std::{
    path::PathBuf,
    sync::{Arc, Weak, atomic::Ordering},
    time::Duration,
};
use trove_host::TroveHost;
use weft_core::{
    client::Client,
    items::{ItemFile, ItemSpaceKey, LocalFileStatus},
    transport::Transport,
};
use weft_file_cache::{CacheLimits, FileCache};
use weft_media::{CacheSource, MediaSource, Representation};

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

struct NativePairingExpectation {
    pairing_id: String,
    route: &'static str,
    base_url: String,
    bearer_token: String,
    trusted_cert_pem: String,
}

pub(super) struct Native {
    pub host: Host,
    pub cache: Arc<FileCache>,
    pub location: LibraryLocation,
    expected_pairing: Option<NativePairingExpectation>,
}

impl NativePairingExpectation {
    fn auth(&self, host: &Arc<TroveHost>, space: &ItemSpaceKey) -> LivePairingAuth {
        LivePairingAuth::Native {
            host: Arc::downgrade(host),
            space: space.clone(),
            pairing_id: self.pairing_id.clone(),
            expected_route: self.route,
            expected_url: self.base_url.clone(),
            expected_token: self.bearer_token.clone(),
            expected_cert: self.trusted_cert_pem.clone(),
        }
    }
}

impl Native {
    fn live_pairing_auth(&self, space: &ItemSpaceKey) -> Option<LivePairingAuth> {
        Some(self.expected_pairing.as_ref()?.auth(self.host.get(), space))
    }

    pub(super) async fn verify_pairing_active(&self, space: &ItemSpaceKey) -> Result<()> {
        if let Some(auth) = self.live_pairing_auth(space) {
            auth.verify_active_timed().await?;
        }
        Ok(())
    }

    pub(super) async fn verify_pairing_active_ui(
        &self,
        space: &ItemSpaceKey,
    ) -> std::result::Result<(), trove_ui::UiError> {
        if let Some(auth) = self.live_pairing_auth(space) {
            auth.verify_active_ui_timed().await?;
        }
        Ok(())
    }

    pub(super) fn pairing_base_url(&self) -> Option<String> {
        self.expected_pairing.as_ref().map(|p| p.base_url.clone())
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
        if let Err(error) = initialize_local_schema(&host, &workspace).await {
            host.close().await.map_err(|_| LibraryError::Host)?;
            return Err(error);
        }
        assemble(Host::Owned(host), workspace, LibraryLocation::Local).await
    })
    .await
    .map_err(|_| LibraryError::Worker)?
}

async fn initialize_local_schema(host: &TroveHost, workspace: &str) -> Result<()> {
    let library = trove_core::library::Library::local(host.files().owner(), workspace);
    if !library.catalog().initialize().await?.receipt.durable
        || !library.view_store().initialize().await?.receipt.durable
    {
        return Err(LibraryError::Storage);
    }
    // Provision media declarations for offline playback on this replica.
    library.media().initialize().await?;
    Ok(())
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

fn paired_client_from_record_fields(
    route: &str,
    base_url: &str,
    trusted_cert_pem: &str,
    bearer_token: &str,
) -> std::result::Result<Client, weft_core::ConnectError> {
    match route {
        "https" => Client::peer(base_url, trusted_cert_pem, bearer_token),
        "ssh_loopback" => Client::authenticated_loopback(base_url, bearer_token),
        _ => Err(weft_core::ConnectError::unimplemented(
            "unsupported pairing route",
        )),
    }
}

// Bind both the transport and the live checks to a single pairing read, even
// if the owner replaces the record twice while the connection is opening.
async fn paired_connection(
    host: &Arc<TroveHost>,
    workspace: &str,
    pairing_id: &str,
) -> Result<(Client, NativePairingExpectation)> {
    let record = host
        .files()
        .owner()
        .paired_record("trove", workspace, pairing_id)
        .await
        .map_err(map_pairing_error)?;
    let route = record.route.as_str();
    let client = paired_client_from_record_fields(
        route,
        &record.base_url,
        &record.trusted_cert_pem,
        &record.bearer_token,
    )?;
    let http = client.connection().is_some_and(|(transport, config)| {
        matches!(transport, Transport::Http(_))
            && matches!(config.base_uri().scheme_str(), Some("http" | "https"))
    });
    if !http {
        client.close().await;
        return Err(LibraryError::Unsupported);
    }
    let expected = NativePairingExpectation {
        pairing_id: pairing_id.to_owned(),
        route,
        base_url: record.base_url,
        bearer_token: record.bearer_token,
        trusted_cert_pem: record.trusted_cert_pem,
    };
    Ok((client, expected))
}

impl TroveLibrary {
    // A Management panel needs only a connection. The browsing shelf can
    // already own the exclusive file cache for this exact workspace and peer.
    pub(crate) async fn paired_control(
        &self,
        pairing_id: &str,
    ) -> Result<(Client, LivePairingAuth)> {
        if self.is_remote_media() || self.is_closed() {
            return Err(LibraryError::Unsupported);
        }
        if !super::valid_scope(pairing_id) {
            return Err(LibraryError::InvalidInput);
        }
        let host = self.native_host().ok_or(LibraryError::Unsupported)?;
        let workspace = self.workspace_id();
        let (client, expected) = paired_connection(&host, workspace, pairing_id).await?;
        let space = trove_core::library::Library::new(client.clone(), workspace).space();
        Ok((client, expected.auth(&host, &space)))
    }
}

pub(super) async fn assemble(
    host: Host,
    workspace: String,
    location: LibraryLocation,
) -> Result<Arc<TroveLibrary>> {
    let (client, expected_pairing) = match &location {
        LibraryLocation::Local => (Client::direct(host.get().files().owner()), None),
        LibraryLocation::Pair { pairing_id } => {
            match paired_connection(host.get(), &workspace, pairing_id).await {
                Ok((client, expected)) => (client, Some(expected)),
                Err(error) => {
                    host.close().await;
                    return Err(error);
                }
            }
        }
    };
    // Each live library closes its own exclusive cache. Bind peer leases to the
    // exact workspace and pairing, even on case-insensitive filesystems.
    let files = host.get().files();
    let root = files.root();
    let cache_root = match &location {
        LibraryLocation::Local => root.join("media-cache"),
        LibraryLocation::Pair { pairing_id } => {
            use sha2::{Digest, Sha256};
            let scope = Sha256::new()
                .chain_update(workspace.as_bytes())
                .chain_update([0])
                .chain_update(pairing_id.as_bytes())
                .finalize();
            root.join(format!("media-cache.peer-{scope:x}"))
        }
    };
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
    if let Err(error) = inner.initial_refresh().await {
        let report = inner.close().await;
        return Err(report.first_error.unwrap_or(error));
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

    pub async fn open_fixed(
        &self,
        client: &Client,
        file: ItemFile,
        entry: LibraryEntry,
        representation: Representation,
        bindings: AuthorizedFileBindings,
    ) -> Result<Media> {
        self.open_source(
            client,
            file,
            entry,
            representation,
            bindings,
            OpenOptions::default(),
        )
        .await
    }

    pub(super) async fn open_source(
        &self,
        client: &Client,
        file: ItemFile,
        entry: LibraryEntry,
        representation: Representation,
        bindings: AuthorizedFileBindings,
        options: OpenOptions<'_>,
    ) -> Result<Media> {
        match &self.location {
            LibraryLocation::Local => {
                let get = bindings.target_item().clone();
                let state = client.item_file_state(get);
                let ready = match options.preflight {
                    Some(cancel) => tokio::select! {
                        biased;
                        _ = cancel.cancelled() => return Err(LibraryError::Cancelled),
                        ready = state => ready?,
                    },
                    None => state.await?,
                };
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
                let cache = self.cache.clone();
                let reader = tokio::task::spawn_blocking(move || cache.open_local(reader))
                    .await
                    .map_err(|_| LibraryError::Worker)?
                    .map_err(cache_error)?;
                let source = Arc::new(CacheSource::new(reader, representation.clone())?);
                let inner = match super::runtime::open_session(source.clone(), options.adjacent) {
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
                    image_access: super::runtime::ImageAccess::Local,
                    owner: Weak::new(),
                    revision: 0,
                    target_validated: false,
                    derivation: None,
                })
            }
            LibraryLocation::Pair { .. } => {
                let pairing_auth = self.live_pairing_auth(&bindings.source.item.space);
                open_authorized_remote_media(
                    (&self.cache, pairing_auth),
                    client,
                    file,
                    entry,
                    representation,
                    bindings,
                    options,
                )
                .await
            }
        }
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

#[cfg(test)]
mod media_replica_init {
    use super::{Arc, Duration, LibraryLocation, TroveHost, TroveLibrary, config};
    use futures::StreamExt;
    use trove_core::library::{
        Library,
        catalog::{Record, WORK_TYPE},
        media::MediaSource,
    };
    use weft_core::{
        CancellationToken, lan,
        proto::weft::items::v1::{ItemSpaceKey, PairRequest, PeerRequest},
    };

    const WORKSPACE: &str = "personal";

    async fn sync(origin: &TroveLibrary, replica: &TroveHost) -> String {
        let owner = origin.native_host().unwrap().files().owner();
        let peer = replica.files().owner();
        let space = Library::local(owner.clone(), WORKSPACE).space();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut pair = PairRequest {
            pairing_id: "media".into(),
            scope: Some(ItemSpaceKey {
                app_id: space.app_id.clone(),
                workspace_id: space.workspace_id.clone(),
                ..Default::default()
            })
            .into(),
            base_url: format!("http://{}", listener.local_addr().unwrap()),
            bearer_token: uuid::Uuid::now_v7().to_string(),
            ssh_loopback: true,
            enabled: true,
            ..Default::default()
        };
        let stop = CancellationToken::new();
        let server = tokio::spawn(lan::serve_ssh_loopback(
            listener,
            owner,
            Arc::new(move |_, requested| {
                assert_eq!(requested, &space);
                Ok(())
            }),
            stop.clone(),
            lan::AccessConfig::new(&pair.bearer_token).unwrap(),
        ));
        peer.item_pair(pair.clone()).await.unwrap();
        let mut states = peer.item_watch_peer(PeerRequest {
            pairing_id: pair.pairing_id.clone(),
            scope: pair.scope.clone(),
            ..Default::default()
        });
        let error = tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let status = states.next().await.unwrap().unwrap();
                if status.phase == "Ready" || !status.error.is_empty() {
                    break status.error;
                }
            }
        })
        .await;
        pair.enabled = false;
        peer.item_pair(pair).await.unwrap();
        stop.cancel();
        server.await.unwrap().unwrap();
        error.unwrap()
    }

    #[tokio::test]
    async fn opening_an_independent_catalog_neither_upgrades_nor_overwrites_it() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("catalog").display().to_string();
        let host = TroveHost::initialize(config(root.clone())).await.unwrap();
        let library = Library::local(host.files().owner(), WORKSPACE);
        library.catalog().initialize().await.unwrap();
        library.view_store().initialize().await.unwrap();
        let before = library.state().await.unwrap();
        drop(library);
        host.close().await.unwrap();

        let existing = TroveLibrary::open_existing(root, WORKSPACE.into(), LibraryLocation::Local)
            .await
            .unwrap();
        existing.refresh().await.unwrap();
        let host = existing.native_host().unwrap();
        let library = Library::local(host.files().owner(), WORKSPACE);
        assert_eq!(library.state().await.unwrap(), before);

        let origin = TroveLibrary::initialize_local(
            dir.path().join("origin").display().to_string(),
            WORKSPACE.into(),
        )
        .await
        .unwrap();
        let source = Library::local(origin.native_host().unwrap().files().owner(), WORKSPACE);
        let provisioned = source.state().await.unwrap();
        assert!(provisioned.item_count > before.item_count);
        assert_eq!(sync(&origin, &host).await, "");
        let synced = library.state().await.unwrap();
        assert_eq!(
            synced.applied_version,
            source.state().await.unwrap().applied_version
        );
        assert_eq!(synced.item_count, provisioned.item_count);
        // Pairing supplied the missing media declarations and their receipts.
        for _ in 0..2 {
            library.media().initialize().await.unwrap();
            assert_eq!(library.state().await.unwrap(), synced);
        }

        // A reused command ID with different content must still fail on every retry.
        for (replica, title) in [(&source, "Origin"), (&library, "Local")] {
            replica
                .catalog()
                .create(
                    "fixture:conflicting-work".into(),
                    Record {
                        type_id: WORK_TYPE.into(),
                        title: title.into(),
                        external_id: None,
                        properties: Default::default(),
                    },
                )
                .await
                .unwrap();
        }
        let local = library.state().await.unwrap();
        let remote = source.state().await.unwrap();
        for _ in 0..2 {
            assert_eq!(sync(&origin, &host).await, "Aborted");
            assert_eq!(library.state().await.unwrap(), local);
            assert_eq!(source.state().await.unwrap(), remote);
        }
        drop((library, source));
        assert!(existing.close().await.first_error.is_none());
        assert!(origin.close().await.first_error.is_none());
    }

    #[tokio::test]
    async fn first_offline_registration_after_native_pairing() {
        let dir = tempfile::tempdir().unwrap();
        let root = |name: &str| dir.path().join(name).display().to_string();
        let origin = TroveLibrary::initialize_local(root("origin"), WORKSPACE.into())
            .await
            .unwrap();
        let replica = TroveHost::initialize(config(root("replica")))
            .await
            .unwrap();
        let a = Library::local(origin.native_host().unwrap().files().owner(), WORKSPACE);
        let b = Library::local(replica.files().owner(), WORKSPACE);
        assert_eq!(sync(&origin, &replica).await, "");
        assert_eq!(
            a.state().await.unwrap().applied_version,
            b.state().await.unwrap().applied_version
        );

        let source = MediaSource {
            instance: "demo.library".into(),
            work: "show".into(),
            season: "s1".into(),
            episode: "e1".into(),
            cut: "full".into(),
            source: "main".into(),
            revision: "v1".into(),
        };
        for library in [&a, &b] {
            let before = library.state().await.unwrap();
            library.media().initialize().await.unwrap();
            assert_eq!(library.state().await.unwrap(), before);
        }
        let left = a.media().register(&source, "Episode").await.unwrap();
        let right = b.media().register(&source, "Episode").await.unwrap();
        assert_ne!(left.clip_id, right.clip_id);
        assert_eq!(sync(&origin, &replica).await, "");
        let merged = b.state().await.unwrap();
        assert_eq!(
            a.state().await.unwrap().applied_version,
            merged.applied_version
        );
        let binding = a.media().register(&source, "Episode").await.unwrap();
        assert!(binding == left || binding == right);
        assert_eq!(
            binding,
            b.media().register(&source, "Episode").await.unwrap()
        );
        drop((a, b));
        assert!(origin.close().await.first_error.is_none());
        replica.close().await.unwrap();

        let reopened =
            TroveLibrary::open_existing(root("replica"), WORKSPACE.into(), LibraryLocation::Local)
                .await
                .unwrap();
        let library = Library::local(reopened.native_host().unwrap().files().owner(), WORKSPACE);
        reopened.refresh().await.unwrap();
        assert_eq!(library.state().await.unwrap(), merged);
        library.media().initialize().await.unwrap();
        assert!(
            library
                .media()
                .sources(&binding.work_id)
                .await
                .unwrap()
                .contains(&(binding, source))
        );
        assert_eq!(library.state().await.unwrap(), merged);
        drop(library);
        assert!(reopened.close().await.first_error.is_none());
    }
}
