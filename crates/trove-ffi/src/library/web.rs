//! Fixed media over an existing authenticated Client and byte-only host I/O.

mod source;

use super::{
    LibraryCloseReport, LibraryEntry, LibraryError, LibraryFile, LibraryMediaInfo, TroveLibrary,
    TroveLibraryMedia,
    runtime::{Backing, Media, Runtime, record},
};
use rust_runtime::{BoxFuture, SendOutsideWasm, SyncOutsideWasm};
use std::sync::{Arc, Mutex, Weak, atomic::Ordering};
use weft_core::{client::Client, items::ItemFile, transport::Transport};
use weft_media::{MediaSource, Representation};

#[cfg(feature = "ui-smoke")]
mod isolated_smoke_media {
    use super::*;
    use std::sync::atomic::AtomicBool;
    use weft_core::CancellationToken;
    use weft_media::{
        MediaError, MediaResult, READ_BLOCK_BYTES, ReadChannel, SourceDescriptor, SourceIdentity,
        SourceRead,
    };

    /// Strictly validate that `(storage_key, workspace_id)` belongs to an isolated `ui-smoke-*`
    /// local fixture scope. Production workspaces, mismatched storage keys, or remote origins
    /// are ALWAYS rejected.
    pub fn is_isolated_smoke_scope(storage_key: &str, workspace_id: &str) -> bool {
        crate::library::valid_scope(storage_key)
            && crate::library::valid_scope(workspace_id)
            && storage_key == workspace_id
            && workspace_id
                .strip_prefix("ui-smoke-")
                .is_some_and(|suffix| !suffix.is_empty())
    }

    struct IsolatedSmokeMediaSource {
        descriptor: SourceDescriptor,
        bytes: Arc<[u8]>,
        closed: AtomicBool,
    }

    impl MediaSource for IsolatedSmokeMediaSource {
        fn descriptor(&self) -> SourceDescriptor {
            self.descriptor.clone()
        }

        fn read_at(
            &self,
            offset: u64,
            length: usize,
            cancel: CancellationToken,
        ) -> BoxFuture<'_, MediaResult<SourceRead>> {
            Box::pin(async move {
                if self.closed.load(Ordering::Acquire) {
                    return Err(MediaError::Closed);
                }
                if cancel.is_cancelled() {
                    return Err(MediaError::Cancelled);
                }
                let end = offset
                    .checked_add(length as u64)
                    .ok_or(MediaError::InvalidInput)?;
                if length > READ_BLOCK_BYTES || end > self.descriptor.size {
                    return Err(MediaError::InvalidInput);
                }
                let start = usize::try_from(offset).map_err(|_| MediaError::InvalidInput)?;
                let stop = usize::try_from(end).map_err(|_| MediaError::InvalidInput)?;
                let slice = self
                    .bytes
                    .get(start..stop)
                    .ok_or(MediaError::Integrity)?;
                Ok(SourceRead {
                    source: self.descriptor.clone(),
                    bytes: slice.to_vec().into(),
                })
            })
        }

        fn close(&self) -> BoxFuture<'_, MediaResult<()>> {
            Box::pin(async move {
                self.closed.store(true, Ordering::Release);
                Ok(())
            })
        }
    }

    /// Resolve a verified real PNG or MP4 `MediaSource` strictly for an isolated `ui-smoke-*`
    /// local fixture library. Rejects production workspaces, mismatched hashes/sizes, or unknown blobs.
    pub fn open_isolated_smoke_media_source(
        storage_key: &str,
        workspace_id: &str,
        file: &ItemFile,
        representation: Representation,
    ) -> Result<Arc<dyn MediaSource>, LibraryError> {
        if !is_isolated_smoke_scope(storage_key, workspace_id) {
            return Err(LibraryError::PermissionDenied);
        }
        let blob = trove_ui::smoke_fixture::resolve_smoke_media_blob(
            &file.hash,
            file.size,
            &file.media_type,
        )
        .ok_or(LibraryError::Unsupported)?;
        if blake3::hash(&blob.bytes).to_hex().as_str() != file.hash
            || blob.bytes.len() as u64 != file.size
        {
            return Err(LibraryError::Integrity);
        }
        Ok(Arc::new(IsolatedSmokeMediaSource {
            descriptor: SourceDescriptor {
                identity: SourceIdentity::Cas {
                    hash: file.hash.clone(),
                },
                size: file.size,
                representation,
                channel: ReadChannel::Pinned,
            },
            bytes: Arc::from(blob.bytes.into_boxed_slice()),
            closed: AtomicBool::new(false),
        }))
    }

    #[cfg(target_arch = "wasm32")]
    mod opfs_registry {
        use super::*;
        use std::{collections::BTreeMap, sync::OnceLock};
        use trove_core::library::{
            ItemFilter, ItemQuery, ItemQueryPageRequest, ItemQueryScope, Library,
            catalog::{WORK_TYPE, facts::SOURCE_PROVIDER},
        };
        use weft_core::service::Owner;

        struct Binding {
            owner: Weak<Owner>,
            storage_key: String,
            workspace_id: String,
        }

        fn table() -> &'static Mutex<BTreeMap<usize, Binding>> {
            static TABLE: OnceLock<Mutex<BTreeMap<usize, Binding>>> = OnceLock::new();
            TABLE.get_or_init(|| Mutex::new(BTreeMap::new()))
        }

        pub(in super::super) fn register(
            owner: &Arc<Owner>,
            storage_key: &str,
            workspace_id: &str,
        ) {
            if !is_isolated_smoke_scope(storage_key, workspace_id) {
                return;
            }
            let key = Arc::as_ptr(owner) as usize;
            let mut guard = table().lock().unwrap_or_else(|e| e.into_inner());
            guard.retain(|_, b| b.owner.strong_count() > 0);
            guard.insert(
                key,
                Binding {
                    owner: Arc::downgrade(owner),
                    storage_key: storage_key.to_owned(),
                    workspace_id: workspace_id.to_owned(),
                },
            );
        }

        pub(in super::super) fn unregister(owner: &Arc<Owner>) {
            let key = Arc::as_ptr(owner) as usize;
            table()
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .remove(&key);
        }

        pub(in super::super) async fn open_if_authorized(
            owner: &Arc<Owner>,
            file: &ItemFile,
            representation: Representation,
        ) -> Result<Option<Arc<dyn MediaSource>>, LibraryError> {
            let bound = {
                let key = Arc::as_ptr(owner) as usize;
                let guard = table().lock().unwrap_or_else(|e| e.into_inner());
                guard.get(&key).and_then(|b| {
                    b.owner
                        .upgrade()
                        .filter(|live| Arc::ptr_eq(live, owner))
                        .map(|_| (b.storage_key.clone(), b.workspace_id.clone()))
                })
            };
            let Some((storage_key, workspace_id)) = bound else {
                return Ok(None);
            };
            // Re-verify live catalog fixture provenance (`source_provider == "fixture"`) before serving.
            let library = Library::local(owner.clone(), workspace_id.clone());
            let page = library
                .query_page(ItemQueryPageRequest {
                    query: ItemQuery {
                        scope: ItemQueryScope::All,
                        predicate: ItemFilter {
                            types: vec![WORK_TYPE.into()],
                            ..Default::default()
                        }
                        .into(),
                        order: Vec::new(),
                    },
                    after: String::new(),
                    limit: 64,
                    paths: vec![vec![SOURCE_PROVIDER.into()]],
                })
                .await
                .map_err(|_| LibraryError::Storage)?;
            if page.total == 0
                || page.properties.len() != page.page.entries.len()
                || page.properties.iter().any(|row| {
                    row.values
                        .first()
                        .and_then(|v| v.value.as_ref())
                        .and_then(serde_json::Value::as_str)
                        != Some("fixture")
                })
            {
                return Err(LibraryError::PermissionDenied);
            }
            open_isolated_smoke_media_source(&storage_key, &workspace_id, file, representation)
                .map(Some)
        }
    }

    #[cfg(target_arch = "wasm32")]
    pub(super) use opfs_registry::{open_if_authorized, register, unregister};
}

#[cfg(feature = "ui-smoke")]
pub use isolated_smoke_media::{is_isolated_smoke_scope, open_isolated_smoke_media_source};

/// Seed any of the 6 isolated smoke scenarios into a fresh OPFS SQLite library on `wasm32`.
#[cfg(feature = "ui-smoke")]
#[uniffi::export]
pub async fn seed_ui_smoke_opfs_scenario(
    storage_key: String,
    workspace_id: String,
    scenario: String,
) -> Result<String, LibraryError> {
    if !is_isolated_smoke_scope(&storage_key, &workspace_id) {
        return Err(LibraryError::InvalidInput);
    }
    let parsed = trove_ui::smoke::SmokeScenario::parse(&scenario)
        .map_err(|_| LibraryError::InvalidInput)?;
    #[cfg(target_arch = "wasm32")]
    {
        let library = open_opfs_store(storage_key, workspace_id, true, true).await?;
        let result = {
            let (core, _) = library.core_library();
            trove_ui::smoke_fixture::seed_scenario(&core, parsed).await
        };
        let report = library.close().await;
        if report.first_error.is_some()
            || !report.cleanup_errors.is_empty()
            || !report.media_drained
            || !report.client_local_drained
            || !report.client_cleanup_acknowledged
        {
            return Err(LibraryError::Worker);
        }
        result.map_err(|_| LibraryError::Storage)
    }
    #[cfg(not(target_arch = "wasm32"))]
    {
        let _ = parsed;
        Err(LibraryError::Unsupported)
    }
}

/// Contains a private capability URL; do not log or persist this request.
#[derive(Clone, uniffi::Record)]
pub struct LibraryRangeRequest {
    pub url: String,
    pub range: String,
    pub if_match: String,
    pub max_bytes: u32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error, uniffi::Error)]
pub enum LibraryRangeIoError {
    #[error("library byte request aborted")]
    Aborted,
    #[error("library byte I/O failed")]
    Io,
    #[error("library byte limit exceeded")]
    ByteLimit,
}

/// After headers arrive, retain the HTTP facts and separate body and cleanup failures.
#[derive(Clone, uniffi::Record)]
pub struct LibraryRangeResponse {
    pub status: u16,
    pub etag: Option<String>,
    pub content_range: Option<String>,
    pub content_length: Option<String>,
    pub content_encoding: Option<String>,
    pub bytes: Vec<u8>,
    pub body_error: Option<LibraryRangeIoError>,
    pub cleanup_error: Option<LibraryRangeIoError>,
}

/// Exclusively owned by one Library. Resolve reads only after real body/cancel drain.
/// The host performs HTTP bytes and cancellation; Rust owns identity, tickets and retries.
#[uniffi::export(foreign)]
pub trait LibraryRangeIo: SendOutsideWasm + SyncOutsideWasm {
    fn read_range(
        &self,
        request: LibraryRangeRequest,
        cancellation: Arc<crate::MediaReadCancellation>,
    ) -> BoxFuture<'_, Result<LibraryRangeResponse, LibraryRangeIoError>>;

    /// Stop admission, drain all I/O, and retain the first independent cleanup error.
    fn close(&self) -> BoxFuture<'_, Result<(), LibraryRangeIoError>>;
}

#[uniffi::export]
impl TroveLibrary {
    /// Open the exact current directory row, including its optional Entry identity.
    pub async fn open_entry(
        &self,
        entry: LibraryEntry,
    ) -> Result<Arc<TroveLibraryMedia>, LibraryError> {
        self.inner
            .open_matching(super::directory::Target::Entry(entry))
            .await
    }
}

pub(super) enum Web {
    Peer {
        origin: String,
        io: Arc<dyn LibraryRangeIo>,
        cleanup: Arc<Mutex<Option<LibraryRangeIoError>>>,
    },
    #[cfg(target_arch = "wasm32")]
    Opfs {
        owner: Arc<weft_core::service::Owner>,
        #[cfg(feature = "library-example")]
        example_handle: Option<web_sys::FileSystemFileHandle>,
    },
}

#[cfg(target_arch = "wasm32")]
pub(super) async fn open_opfs(
    storage_key: String,
    workspace_id: String,
    create: bool,
) -> Result<Arc<TroveLibrary>, LibraryError> {
    open_opfs_store(storage_key, workspace_id, create, false).await
}

#[cfg(target_arch = "wasm32")]
pub(super) async fn open_opfs_store(
    storage_key: String,
    workspace_id: String,
    create: bool,
    require_empty: bool,
) -> Result<Arc<TroveLibrary>, LibraryError> {
    if !super::valid_scope(&storage_key) || !super::valid_scope(&workspace_id) {
        return Err(LibraryError::InvalidInput);
    }
    let owner = weft_core::service::Owner::open(&format!("sqlite:trove-{storage_key}.db")).await?;
    let client = Client::direct(owner.clone());
    let prepared = async {
        let library = trove_core::library::Library::new(client.clone(), workspace_id.clone());
        let state = library.state().await?;
        if require_empty && state.head != 0 {
            return Err(LibraryError::InvalidInput);
        }
        if state.head == 0 {
            if !create {
                return Err(LibraryError::NotFound);
            }
            let cat_res = library.catalog().initialize().await?;
            if !cat_res.receipt.durable {
                return Err(LibraryError::Storage);
            }
            let view_res = library.view_store().initialize().await?;
            if !view_res.receipt.durable {
                return Err(LibraryError::Storage);
            }
        } else {
            // OPFS has no native warmup daemon. Advance one bounded batch before
            // route verification samples the search watermark after a restart.
            trove_core::library::catalog::search::step_search_warmup(&owner, library.space())
                .await?;
        }
        Ok::<(), LibraryError>(())
    }
    .await;
    if let Err(error) = prepared {
        let closed = client.close().await;
        owner.close().await?;
        return Err(if closed { error } else { LibraryError::Worker });
    }
    #[cfg(feature = "ui-smoke")]
    isolated_smoke_media::register(&owner, &storage_key, &workspace_id);
    assemble(
        client,
        workspace_id,
        Web::Opfs {
            owner,
            #[cfg(feature = "library-example")]
            example_handle: None,
        },
    )
    .await
}

pub(super) async fn open_owned(
    client: Client,
    workspace: String,
    io: Arc<dyn LibraryRangeIo>,
) -> Result<Arc<TroveLibrary>, LibraryError> {
    // A dropped constructor observer detaches this owner. A late product result
    // drops its wrapper and starts the same runtime close worker.
    weft_core::spawn(async move {
        let origin = if !super::valid_scope(&workspace) {
            Err(LibraryError::InvalidInput)
        } else {
            origin(&client)
        };
        let origin = match origin {
            Ok(origin) => origin,
            Err(error) => {
                let _ = io.close().await;
                client.close().await;
                return Err(error);
            }
        };
        assemble(
            client,
            workspace,
            Web::Peer {
                origin,
                io,
                cleanup: Arc::new(Mutex::new(None)),
            },
        )
        .await
    })
    .wait()
    .await
    .map_err(|_| LibraryError::Worker)?
}

pub(super) async fn assemble(
    client: Client,
    workspace: String,
    backing: Web,
) -> Result<Arc<TroveLibrary>, LibraryError> {
    let inner = Runtime::new(client, workspace, Backing::Web(backing));
    if let Err(error) = inner.refresh().await {
        let report = inner.close().await;
        return Err(report.first_error.unwrap_or(error));
    }
    Ok(Arc::new(TroveLibrary { inner }))
}

fn origin(client: &Client) -> Result<String, LibraryError> {
    let (transport, config) = client.connection().ok_or(LibraryError::Unsupported)?;
    let supported = match transport {
        #[cfg(target_arch = "wasm32")]
        Transport::Fetch => true,
        #[cfg(not(target_arch = "wasm32"))]
        Transport::Http(_) => true,
        _ => false,
    };
    if !supported
        || config.default_headers().contains_key("x-weft-pair")
        || config.default_headers().contains_key("x-weft-remote")
    {
        return Err(LibraryError::Unsupported);
    }
    let uri = config.base_uri();
    let scheme = uri.scheme_str().ok_or(LibraryError::Unsupported)?;
    let authority = uri.authority().ok_or(LibraryError::Unsupported)?;
    if !matches!(scheme, "http" | "https") || authority.as_str().contains('@') {
        return Err(LibraryError::Unsupported);
    }
    Ok(format!("{scheme}://{authority}"))
}

impl Web {
    pub(super) async fn open_fixed(
        &self,
        client: &Client,
        file: ItemFile,
        entry: LibraryEntry,
        representation: Representation,
    ) -> Result<Media, LibraryError> {
        self.open_source(client, file, entry, representation, false)
            .await
    }

    pub(super) async fn open_source(
        &self,
        client: &Client,
        file: ItemFile,
        entry: LibraryEntry,
        representation: Representation,
        adjacent: bool,
    ) -> Result<Media, LibraryError> {
        let source: Arc<dyn MediaSource> = match self {
            Self::Peer {
                origin,
                io,
                cleanup,
            } => {
                let ticket = client.file_open_read(&file.hash, 60).await?;
                source::validate_ticket(&ticket, &file.hash, file.size)?;
                Arc::new(source::WebSource::new(
                    client.clone(),
                    origin.clone(),
                    io.clone(),
                    cleanup.clone(),
                    ticket,
                    representation.clone(),
                ))
            }
            #[cfg(target_arch = "wasm32")]
            Self::Opfs {
                owner,
                #[cfg(feature = "library-example")]
                example_handle,
                ..
            } => {
                #[cfg(feature = "library-example")]
                if let Some(handle) = example_handle {
                    super::example::source(handle, &file, representation.clone()).await?
                } else {
                    #[cfg(feature = "ui-smoke")]
                    {
                        if let Some(smoke_src) = isolated_smoke_media::open_if_authorized(
                            owner,
                            &file,
                            representation.clone(),
                        )
                        .await?
                        {
                            smoke_src
                        } else {
                            return Err(LibraryError::Unsupported);
                        }
                    }
                    #[cfg(not(feature = "ui-smoke"))]
                    {
                        let _ = owner;
                        return Err(LibraryError::Unsupported);
                    }
                }
                #[cfg(not(feature = "library-example"))]
                {
                    #[cfg(feature = "ui-smoke")]
                    {
                        if let Some(smoke_src) = isolated_smoke_media::open_if_authorized(
                            owner,
                            &file,
                            representation.clone(),
                        )
                        .await?
                        {
                            smoke_src
                        } else {
                            return Err(LibraryError::Unsupported);
                        }
                    }
                    #[cfg(not(feature = "ui-smoke"))]
                    {
                        let _ = owner;
                        return Err(LibraryError::Unsupported);
                    }
                }
            }
        };
        let inner = match super::runtime::open_session(source.clone(), adjacent) {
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
            image_access: super::runtime::ImageAccess::Web,
            owner: Weak::new(),
            revision: 0,
            target_validated: false,
            #[cfg(unix)]
            derivation: None,
        })
    }

    pub(super) async fn close(
        &self,
        client: &Client,
        mut report: LibraryCloseReport,
    ) -> LibraryCloseReport {
        // Runtime has joined every media and source before this unique I/O close.
        match self {
            Self::Peer { io, cleanup, .. } => {
                let closed = io.close().await;
                let cleanup = *cleanup.lock().unwrap_or_else(|error| error.into_inner());
                // Each source cleanup already belongs to its retained media report and
                // was imported by Runtime/Selection. This slot only recognizes the
                // shared I/O callback's existing scalar replay; never import it again.
                if let Err(error) = closed
                    && Some(error) != cleanup
                {
                    record(&mut report, source::io_error(error).into());
                }
            }
            #[cfg(target_arch = "wasm32")]
            Self::Opfs { .. } => {}
        }
        report.client_cleanup_acknowledged = client.close().await;
        report.client_local_drained = client.stats.calls.load(Ordering::Relaxed) == 0
            && client.stats.watches.load(Ordering::Relaxed) == 0
            && client.stats.buffered.load(Ordering::Relaxed) == 0
            && client.stats.closed.load(Ordering::Relaxed);
        if !report.client_local_drained {
            record(&mut report, LibraryError::Worker);
        }
        #[cfg(target_arch = "wasm32")]
        if let Self::Opfs { owner, .. } = self {
            #[cfg(feature = "ui-smoke")]
            isolated_smoke_media::unregister(owner);
            if let Err(error) = owner.close().await {
                record(&mut report, error.into());
            }
        }
        // Neither a native cache nor a TroveHost belongs to this backing.
        report
    }
}
