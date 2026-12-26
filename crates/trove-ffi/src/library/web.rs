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
                #[cfg(feature = "library-example")]
                example_handle,
                ..
            } => {
                #[cfg(feature = "library-example")]
                if let Some(handle) = example_handle {
                    super::example::source(handle, &file, representation.clone()).await?
                } else {
                    return Err(LibraryError::Unsupported);
                }
                #[cfg(not(feature = "library-example"))]
                return Err(LibraryError::Unsupported);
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
        if let Self::Opfs { owner, .. } = self
            && let Err(error) = owner.close().await
        {
            record(&mut report, error.into());
        }
        // Neither a native cache nor a TroveHost belongs to this backing.
        report
    }
}
