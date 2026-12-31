//! Bounded product Library state and fixed-version media selection.

#[cfg(unix)]
pub(crate) mod authorized;
pub mod capture;
#[cfg(unix)]
pub(crate) mod daemon;
mod directory;
pub mod error;
#[cfg(all(feature = "library-example", any(unix, target_arch = "wasm32")))]
mod example;
pub mod image;
#[cfg(unix)]
mod job_progress;
mod metrics;
#[cfg(unix)]
mod native;
mod preview;
#[cfg(unix)]
mod ready;
pub mod remux;
pub(crate) mod runtime;
#[cfg(feature = "ui-smoke")]
pub mod smoke;
pub mod thumbnails;
pub mod types;
pub mod web;

pub use capture::*;
pub use error::LibraryError;
pub use image::*;
pub use metrics::LibraryMetric;
pub use remux::{
    LibraryRemuxDraft, LibraryVideoStream, LibraryVideoStreamKind, TroveLibraryVideoProbe,
};
pub use thumbnails::*;
pub use types::*;
pub use web::{LibraryRangeIo, LibraryRangeIoError, LibraryRangeRequest, LibraryRangeResponse};

use rust_runtime::BoxStream;
use std::sync::Arc;

/// One current directory page, one product Client, and owned media shutdown.
#[derive(uniffi::Object)]
pub struct TroveLibrary {
    inner: Arc<runtime::Runtime>,
}

#[uniffi::export]
impl TroveLibrary {
    /// Open or initialize a production OPFS-backed SQLite Trove library on `wasm32`.
    ///
    /// When `create == false`, refuses to initialize an uninitialized/missing database
    /// (`LibraryError::NotFound`). When `create == true`, initializes an empty valid Trove
    /// catalog & view schema with zero sample fixtures.
    #[uniffi::constructor]
    pub async fn open_opfs(
        storage_key: String,
        workspace_id: String,
        create: bool,
    ) -> Result<Arc<Self>, LibraryError> {
        #[cfg(target_arch = "wasm32")]
        {
            weft_core::spawn(web::open_opfs(storage_key, workspace_id, create))
                .wait()
                .await
                .map_err(|_| LibraryError::Worker)?
        }
        #[cfg(not(target_arch = "wasm32"))]
        {
            let _ = (storage_key, workspace_id, create);
            Err(LibraryError::Unsupported)
        }
    }
}

#[cfg(all(feature = "library-example", any(unix, target_arch = "wasm32")))]
#[uniffi::export]
impl TroveLibrary {
    /// Create a new isolated sample or reopen it without reseeding.
    /// Use a fresh absolute directory on Unix or a storage key in a Web Worker.
    #[uniffi::constructor]
    pub async fn open_example(root: String, create: bool) -> Result<Arc<Self>, LibraryError> {
        // Keep setup and failed-start cleanup owned when the constructor observer leaves.
        weft_core::spawn(example::open(root, create))
            .wait()
            .await
            .map_err(|_| LibraryError::Worker)?
    }
}

#[uniffi::export]
impl TroveLibrary {
    /// Enable Capture on this existing Local or Pair connection. Authorization stays in Rust.
    pub async fn enable_capture(
        &self,
        config: CaptureConfig,
        management_token: Option<String>,
    ) -> Result<Arc<TroveCaptureSession>, CaptureError> {
        self.inner.enable_capture(config, management_token).await
    }

    /// Resolve a receipt against this Library's capture owner and current directory.
    pub fn capture_ready(&self, capture_id: String) -> Option<LibraryCaptureReady> {
        self.inner.capture_ready(&capture_id)
    }

    pub fn snapshot(&self) -> LibraryView {
        self.inner.snapshot()
    }

    pub fn states(&self) -> BoxStream<'static, Result<LibraryView, LibraryError>> {
        self.inner.states()
    }

    pub async fn show_directory(&self, parent_item_id: Option<String>) -> Result<(), LibraryError> {
        self.inner.show_directory(parent_item_id).await
    }

    pub async fn next_page(&self) -> Result<(), LibraryError> {
        self.inner.next_page().await
    }

    pub async fn refresh(&self) -> Result<(), LibraryError> {
        self.inner.refresh().await
    }

    /// The expected immutable version comes from the current Rust directory page.
    pub async fn open_item(
        &self,
        item_id: String,
        expected_hash: String,
        expected_size: u64,
    ) -> Result<Arc<TroveLibraryMedia>, LibraryError> {
        self.inner
            .open_item(item_id, expected_hash, expected_size)
            .await
    }

    /// Open any fixed-version file Item directly (e.g. from Search, Works, Similar, or
    /// Batch Results) without requiring presence on the legacy current directory page.
    pub async fn open_media_target(
        &self,
        target: LibraryMediaOpenTarget,
    ) -> Result<Arc<TroveLibraryMedia>, LibraryError> {
        self.inner
            .open_media_target(target, runtime::TargetUse::Foreground)
            .await
    }

    /// Wait for background capacity without taking the last interactive slot.
    pub async fn open_thumbnail_target(
        &self,
        target: LibraryMediaOpenTarget,
    ) -> Result<Arc<TroveLibraryMedia>, LibraryError> {
        self.inner
            .open_media_target(target, runtime::TargetUse::Cover)
            .await
    }

    /// Request a fixed whole-image preview from this Original's authenticated source host.
    /// Release the old renderer's leases and keep its backend close pump running while waiting.
    pub async fn preview_image(
        &self,
        original: Arc<TroveLibraryMedia>,
    ) -> Result<Arc<TroveLibraryMedia>, LibraryError> {
        self.inner.preview_image(original).await
    }

    /// Capture the live Original once; the selection survives its decoder's close.
    pub fn select_image(
        &self,
        original: Arc<TroveLibraryMedia>,
    ) -> Result<Arc<TroveLibraryImage>, LibraryError> {
        self.inner.select_image(original)
    }

    /// Request shutdown while the platform continues draining images and backend acknowledgements.
    pub fn begin_close(&self) {
        self.inner.begin_close();
    }

    /// Dropping this observer never cancels the owned product shutdown.
    pub async fn close(&self) -> LibraryCloseReport {
        self.inner.close().await
    }
}

#[cfg(unix)]
#[cfg_attr(feature = "native-file-bindings", uniffi::export)]
impl TroveLibrary {
    /// Strictly reopen a provisioned native Host. Never initializes or follows a different route.
    #[cfg_attr(feature = "native-file-bindings", uniffi::constructor)]
    pub async fn open_existing(
        root: String,
        workspace_id: String,
        location: LibraryLocation,
    ) -> Result<Arc<Self>, LibraryError> {
        native::open_existing(root, workspace_id, location).await
    }

    /// Initialize and open a fresh empty local native Host at an unprovisioned absolute root.
    /// Never seeds example fixtures and fails if already initialized.
    #[cfg_attr(feature = "native-file-bindings", uniffi::constructor)]
    pub async fn initialize_local(
        root: String,
        workspace_id: String,
    ) -> Result<Arc<Self>, LibraryError> {
        native::initialize_local(root, workspace_id).await
    }

    /// Connect to an already-running local daemon over UDS without opening a second
    /// `TroveHost`, SQLite database, or shared daemon `media-cache`.
    ///
    /// When `file_grant_token` is `None` for `LibraryLocation::Local`, acquires a
    /// workspace-scoped file grant from the running daemon over `management_sock`.
    /// For `LibraryLocation::Pair`, resolves the authenticated paired peer endpoint
    /// from the running daemon over `management_sock`.
    #[cfg_attr(feature = "native-file-bindings", uniffi::constructor)]
    pub async fn connect_daemon(
        platform_sock: String,
        management_sock: Option<String>,
        workspace_id: String,
        file_grant_token: Option<String>,
        media_cache_root: String,
        location: LibraryLocation,
    ) -> Result<Arc<Self>, LibraryError> {
        daemon::connect_daemon(
            platform_sock,
            management_sock,
            workspace_id,
            file_grant_token,
            media_cache_root,
            location,
        )
        .await
    }
}

impl TroveLibrary {
    #[cfg_attr(not(unix), allow(dead_code))]
    pub(crate) fn client(&self) -> &weft_core::client::Client {
        self.inner.client()
    }

    pub(crate) async fn open_adjacent(
        &self,
        target: LibraryMediaOpenTarget,
        signal: tokio::sync::watch::Sender<runtime::Prefetch>,
    ) -> Result<Arc<TroveLibraryMedia>, LibraryError> {
        self.inner
            .open_media_target(target, runtime::TargetUse::Adjacent(signal))
            .await
    }

    pub(crate) fn media_stop(&self) -> weft_core::CancellationToken {
        self.inner.shared.stop.clone()
    }

    pub(crate) fn workspace_id(&self) -> &str {
        self.inner.workspace_id()
    }

    pub(crate) fn is_closed(&self) -> bool {
        self.inner.is_closed()
    }

    pub(crate) async fn verify_pairing_live(&self) -> Result<(), LibraryError> {
        self.inner.verify_pairing_live().await
    }

    pub(crate) async fn verify_pairing_live_ui(&self) -> Result<(), trove_ui::UiError> {
        self.inner.verify_pairing_live_ui().await
    }

    pub(crate) fn backing_identity(&self) -> runtime::LibraryBackingIdentity {
        self.inner.backing_identity()
    }

    pub(crate) fn same_backing_target(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.inner, &other.inner)
            || self.inner.backing_identity() == other.inner.backing_identity()
    }

    pub(crate) fn core_library(
        &self,
    ) -> (
        trove_core::library::Library,
        Option<weft_core::client::Client>,
    ) {
        self.inner.core_library()
    }

    pub(crate) fn has_management_sock(&self) -> bool {
        self.inner.has_management_sock()
    }

    pub(crate) fn is_remote_media(&self) -> bool {
        self.inner.is_remote_media()
    }
}

impl TroveLibrary {
    /// Borrow an authenticated connection and own one independent product cancellation domain.
    pub async fn from_client(
        client: &weft_core::client::Client,
        workspace_id: String,
        range_io: Arc<dyn LibraryRangeIo>,
    ) -> Result<Arc<Self>, LibraryError> {
        if client.lifetime().is_cancelled() {
            return Err(LibraryError::Closed);
        }
        web::open_owned(client.independent(), workspace_id, range_io).await
    }
}

#[uniffi::export]
impl TroveLibrary {
    /// Browser bootstrap delegates authentication and TLS policy to the existing Client factory.
    #[uniffi::constructor(callback(path = "argument[3]", retention = retained,
        threading = may_cross_thread, reentrancy = allowed))]
    pub async fn open_peer(
        workspace_id: String,
        url: String,
        token: String,
        range_io: Arc<dyn LibraryRangeIo>,
    ) -> Result<Arc<Self>, LibraryError> {
        let client = weft_core::client::Client::peer(&url, "", &token)?;
        web::open_owned(client, workspace_id, range_io).await
    }

    /// Explicit numeric HTTP loopback bootstrap; never falls back from a failed TLS peer.
    #[uniffi::constructor(callback(path = "argument[3]", retention = retained,
        threading = may_cross_thread, reentrancy = allowed))]
    pub async fn open_loopback(
        workspace_id: String,
        url: String,
        token: String,
        range_io: Arc<dyn LibraryRangeIo>,
    ) -> Result<Arc<Self>, LibraryError> {
        let client = weft_core::client::Client::authenticated_loopback(&url, &token)?;
        web::open_owned(client, workspace_id, range_io).await
    }

    /// Return the canonical opaque client-state scope binding this library's backing identity
    /// (local owner/root OR remote pairing/origin) together with `workspace_id`.
    pub fn canonical_client_state_scope(&self) -> String {
        let backing = self.backing_identity();
        crate::ui::storage::canonical_scope_key_for_backing(&backing, self.workspace_id())
    }

    /// Derive the default isolated client-state SQLite DB path under `base_dir` (or OPFS URL
    /// on `wasm32`) from Rust's canonical `(backing_identity, workspace_id)` scope.
    pub fn default_client_state_db_path(&self, base_dir: String) -> Result<String, LibraryError> {
        let scope = self.canonical_client_state_scope();
        crate::ui::storage::default_client_state_db_path_for_scope(&base_dir, &scope)
            .map_err(|_| LibraryError::InvalidInput)
    }

    /// Derive the default isolated workspace-snapshot SQLite DB path under `base_dir` (or OPFS
    /// URL on `wasm32`) from Rust's canonical `(backing_identity, workspace_id)` scope.
    pub fn default_workspace_db_path(&self, base_dir: String) -> Result<String, LibraryError> {
        let scope = self.canonical_client_state_scope();
        crate::ui::storage::default_workspace_db_path_for_scope(&base_dir, &scope)
            .map_err(|_| LibraryError::InvalidInput)
    }
}

pub(crate) fn valid_scope(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 128
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"-_.".contains(&byte))
}

#[cfg(unix)]
pub(crate) fn valid_scope_pub(value: &str) -> bool {
    valid_scope(value)
}

#[cfg(unix)]
impl TroveLibrary {
    /// Embedded ownership: closes product resources but leaves the supplied Host open.
    pub async fn from_host(
        host: Arc<trove_host::TroveHost>,
        workspace_id: String,
        location: LibraryLocation,
    ) -> Result<Arc<Self>, LibraryError> {
        native::from_host(host, workspace_id, location).await
    }

    /// Borrow the underlying native `TroveHost` when backed by `Backing::Native`.
    pub fn native_host(&self) -> Option<Arc<trove_host::TroveHost>> {
        self.inner.native_host()
    }

    /// Rust-only: consume the actual media derivation result; foreign callers cannot manufacture Ready.
    pub async fn open_ready(
        &self,
        original: Arc<TroveLibraryMedia>,
        ready: weft_media_derive::ReadyDerivation,
    ) -> Result<Arc<TroveLibraryMedia>, LibraryError> {
        ready::open(self.inner.clone(), original, ready).await
    }

    /// Rust-only local image pipeline/media derivation composition. Tool identities come from actual executable inspection.
    pub async fn derive_image(
        &self,
        original: Arc<TroveLibraryMedia>,
        demand: weft_media::images::ImageDerivativeRequest,
        tools: weft_media_derive::ToolPaths,
        executable: std::path::PathBuf,
    ) -> Result<Arc<TroveLibraryMedia>, LibraryError> {
        self.inner
            .derive_image(ready::ImageWork {
                original,
                demand,
                tools,
                executable,
            })
            .await
    }
}

impl Drop for TroveLibrary {
    fn drop(&mut self) {
        self.inner.begin_close();
    }
}

/// One selected source. Closing it leaves sibling media and the Library usable.
#[derive(uniffi::Object)]
pub struct TroveLibraryMedia {
    inner: Arc<runtime::Media>,
}

#[uniffi::export]
impl TroveLibraryMedia {
    pub fn media(&self) -> Arc<crate::TroveMediaSession> {
        self.inner.session.clone()
    }
    pub fn info(&self) -> LibraryMediaInfo {
        self.inner.info.clone()
    }
    pub fn begin_close(&self) {
        self.inner.begin_close();
    }
    /// First-error projection; inspect media().close() for the retained media report.
    pub async fn close(&self) -> Result<(), LibraryError> {
        error::project_media_close(self.inner.close().await)
    }
}

impl TroveLibraryMedia {
    /// Use the foreground source's exact live checks for each resident block.
    /// The local CAS reader has no remote grant.
    pub(crate) async fn authorize_image_block(
        &self,
        generation: u64,
        offset: u64,
        cancel: &weft_core::CancellationToken,
    ) -> Result<(), crate::MediaError> {
        match &self.inner.image_access {
            #[cfg(unix)]
            runtime::ImageAccess::Local => {}
            #[cfg(unix)]
            runtime::ImageAccess::Remote(remote) => {
                remote
                    .upgrade()
                    .ok_or(crate::MediaError::Closed)?
                    .authorize(cancel)
                    .await?;
            }
            runtime::ImageAccess::Web => {
                // The ticket is checked by the range endpoint itself.
                self.media()
                    .read_at(generation, offset, 1, crate::WorkPriority::Visible)?
                    .wait()
                    .await?;
            }
        }
        if cancel.is_cancelled() {
            return Err(crate::MediaError::Cancelled);
        }
        Ok(())
    }
}

impl Drop for TroveLibraryMedia {
    fn drop(&mut self) {
        self.inner.begin_close();
    }
}

#[cfg(unix)]
impl TroveLibraryMedia {
    /// The actual media derivation completion retained by this selection, never a foreign Ready flag.
    pub fn derivation(&self) -> Option<weft_media_derive::ReadyDerivation> {
        self.inner.derivation.clone()
    }
}
