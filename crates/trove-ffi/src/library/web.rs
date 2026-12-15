//! Fixed media over an existing authenticated Client and byte-only host I/O.

mod source;

use super::{
    LibraryCloseReport, LibraryEntry, LibraryError, LibraryFile, LibraryMediaInfo, TroveLibrary,
    TroveLibraryMedia,
    runtime::{Backing, Media, Runtime, record},
};
use rust_runtime::{BoxFuture, SendOutsideWasm, SyncOutsideWasm};
use std::sync::{Arc, Mutex, Weak, atomic::Ordering};
use weft_core::{
    client::Client,
    items::{GetItem, ItemFile, ItemSpaceKey},
    transport::Transport,
};
use weft_media::{MediaSession, MediaSource, Representation};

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

pub(super) struct Web {
    origin: String,
    io: Arc<dyn LibraryRangeIo>,
    cleanup: Arc<Mutex<Option<LibraryRangeIoError>>>,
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
        let inner = Runtime::new(
            client,
            workspace,
            Backing::Web(Web {
                origin,
                io,
                cleanup: Arc::new(Mutex::new(None)),
            }),
        );
        if let Err(error) = inner.refresh().await {
            let report = inner.close().await;
            return Err(report.first_error.unwrap_or(error));
        }
        Ok(Arc::new(TroveLibrary { inner }))
    })
    .wait()
    .await
    .map_err(|_| LibraryError::Worker)?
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
    pub(super) async fn open_item(
        &self,
        client: &Client,
        space: ItemSpaceKey,
        entry: LibraryEntry,
    ) -> Result<Media, LibraryError> {
        let expected = entry.file.as_ref().ok_or(LibraryError::InvalidInput)?;
        // Await the actual Client future. Closing the Library does not drop an
        // accepted control operation or close its Client while it is outstanding.
        let file = client
            .item_get_file_meta(GetItem {
                space,
                item_id: entry.item_id.clone(),
            })
            .await?;
        if file.hash != expected.hash || file.size != expected.size {
            return Err(LibraryError::VersionChanged);
        }
        self.open_fixed(client, file, entry, Representation::Original)
            .await
    }

    pub(super) async fn open_fixed(
        &self,
        client: &Client,
        file: ItemFile,
        entry: LibraryEntry,
        representation: Representation,
    ) -> Result<Media, LibraryError> {
        let ticket = client.file_open_read(&file.hash, 60).await?;
        source::validate_ticket(&ticket, &file.hash, file.size)?;
        let source = Arc::new(source::WebSource::new(
            client.clone(),
            self.origin.clone(),
            self.io.clone(),
            self.cleanup.clone(),
            ticket,
            representation.clone(),
        ));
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
        let closed = self.io.close().await;
        let cleanup = *self
            .cleanup
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        // Each source cleanup already belongs to its retained media report and
        // was imported by Runtime/Selection. This slot only recognizes the
        // shared I/O callback's existing scalar replay; never import it again.
        if let Err(error) = closed
            && Some(error) != cleanup
        {
            record(&mut report, source::io_error(error).into());
        }
        report.client_cleanup_acknowledged = client.close().await;
        report.client_local_drained = client.stats.calls.load(Ordering::Relaxed) == 0
            && client.stats.watches.load(Ordering::Relaxed) == 0
            && client.stats.buffered.load(Ordering::Relaxed) == 0
            && client.stats.closed.load(Ordering::Relaxed);
        if !report.client_local_drained {
            record(&mut report, LibraryError::Worker);
        }
        // No cache or Host belongs to this backing; preserve the existing DTO semantics.
        report
    }
}
