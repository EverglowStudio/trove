//! Trove's native lifetime owner. Product policy stays in trove-management.
#![cfg(unix)]
#![forbid(unsafe_code)]
mod error;
pub mod execution_placement;
pub mod image_preview;
#[cfg(target_os = "macos")]
pub mod mount;
pub mod product_runtime;
pub mod remote_remux;
mod transport;
pub use error::{Error, Result};
use futures::{
    FutureExt,
    future::{BoxFuture, Shared},
};
use std::{
    path::PathBuf,
    sync::{Arc, Mutex},
};
pub use transport::Endpoints;
use trove_management::{Management, ManagementStore};
use weft_file_host::FileHost;

#[derive(Clone)]
pub struct Config {
    pub files: weft_file_host::Config,
    /// None enables the existing direct route runtime. Proxy routes require a verified engine.
    pub routes: Option<weft_core::routes::RouteEngineConfig>,
}
type Completion = Shared<BoxFuture<'static, Result<()>>>;
#[derive(Default)]
struct Admission {
    close: Option<Completion>,
    transport: Option<Completion>,
    preview: Option<Arc<image_preview::ImagePreview>>,
    remux: Option<Arc<remote_remux::RemoteRemux>>,
    #[cfg(target_os = "macos")]
    mount: Option<mount::Lifetime>,
}
pub struct TroveHost {
    files: Arc<FileHost>,
    management: Arc<Management>,
    local_stop: tokio_util::sync::CancellationToken,
    platform_stop: weft_core::CancellationToken,
    admission: Mutex<Admission>,
}
impl TroveHost {
    pub async fn initialize(config: Config) -> Result<Arc<Self>> {
        Self::launch(config, true, None).await
    }
    pub async fn open(config: Config) -> Result<Arc<Self>> {
        Self::launch(config, false, None).await
    }
    /// Use the explicitly bound CAS with the same FileHost, ingest and Owner.
    pub async fn initialize_with_cas(config: Config, cas_root: PathBuf) -> Result<Arc<Self>> {
        Self::launch(config, true, Some(cas_root)).await
    }
    /// Strictly reopen a library using its explicitly bound external CAS.
    pub async fn open_with_cas(config: Config, cas_root: PathBuf) -> Result<Arc<Self>> {
        Self::launch(config, false, Some(cas_root)).await
    }
    async fn launch(
        config: Config,
        initialize: bool,
        cas_root: Option<PathBuf>,
    ) -> Result<Arc<Self>> {
        tokio::spawn(async move {
            let files = match (initialize, cas_root) {
                (true, None) => FileHost::initialize(config.files).await?,
                (false, None) => FileHost::open(config.files).await?,
                (true, Some(cas)) => FileHost::initialize_with_cas(config.files, cas).await?,
                (false, Some(cas)) => FileHost::open_with_cas(config.files, cas).await?,
            };
            let opened = async {
                let platform = files.platform();
                if !initialize {
                    existing_management(&platform).await?;
                }
                let store = ManagementStore::open(&platform).await?;
                let routes = files.owner().attach_routes(config.routes).await?;
                Ok::<_, Error>(Arc::new(Management::new(
                    store,
                    platform,
                    files.ingest(),
                    files.plugins(),
                    Some(routes),
                    files.logging(),
                )))
            }
            .await;
            match opened {
                Ok(management) => Ok(Arc::new(Self {
                    files,
                    management,
                    local_stop: tokio_util::sync::CancellationToken::new(),
                    platform_stop: weft_core::CancellationToken::new(),
                    admission: Mutex::new(Admission::default()),
                })),
                Err(error) => Error::combine(Err(error), files.close().await.map_err(Error::from)),
            }
        })
        .await?
    }
    pub fn files(&self) -> Arc<FileHost> {
        self.files.clone()
    }
    pub fn management(&self) -> Arc<Management> {
        self.management.clone()
    }

    /// Same-instance placement entry over this host's existing lifetime owners.
    pub fn execution_placement(&self) -> Result<execution_placement::ExecutionPlacement> {
        let admission = self.admission.lock().expect("Trove host admission");
        if admission.close.is_some() {
            return Err(Error::Invalid("host closing"));
        }
        Ok(execution_placement::ExecutionPlacement::new(
            self.management.clone(),
            self.files.owner(),
            self.files.ingest(),
            admission.remux.clone(),
        ))
    }

    /// Trusted Rust startup input only, before listeners or preview admission.
    /// Startup inspection remains owned even when this observer is dropped.
    pub async fn enable_image_preview(
        &self,
        tools: image_preview::TrustedImageTools,
    ) -> Result<()> {
        let preview = {
            let mut admission = self.admission.lock().expect("Trove host admission");
            if admission.close.is_some()
                || admission.transport.is_some()
                || admission.preview.is_some()
            {
                return Err(Error::Invalid(
                    "image preview must be enabled once before listen",
                ));
            }
            let preview = image_preview::ImagePreview::start(
                self.files.owner(),
                self.files.ingest(),
                self.files.cas_root().to_path_buf(),
                self.files.root().join("media-derive-scratch"),
                tools,
            )
            .map_err(image_preview::host_error)?;
            admission.preview = Some(preview.clone());
            preview
        };
        preview
            .initialized()
            .await
            .map_err(image_preview::host_error)
    }

    /// Register on an existing authenticated router, using this host's same slot.
    pub fn register_image_preview(&self, router: connectrpc::Router) -> Result<connectrpc::Router> {
        let admission = self.admission.lock().expect("Trove host admission");
        if admission.close.is_some() {
            return Err(Error::Invalid("host closing"));
        }
        let preview = admission
            .preview
            .as_ref()
            .ok_or(Error::Invalid("image preview is not enabled"))?;
        preview
            .require_initialized()
            .map_err(image_preview::host_error)?;
        Ok(preview.register(router))
    }

    /// Trusted startup input; completion remains owned before listeners start.
    pub async fn enable_remote_remux(
        &self,
        tools: remote_remux::TrustedVideoTools,
    ) -> Result<Arc<remote_remux::RemoteRemux>> {
        let remux = {
            let mut admission = self.admission.lock().expect("Trove host admission");
            if admission.close.is_some()
                || admission.transport.is_some()
                || admission.remux.is_some()
            {
                return Err(Error::Invalid(
                    "remote remux must be enabled once before listen",
                ));
            }
            let remux = remote_remux::RemoteRemux::start(
                self.files.owner(),
                self.files.ingest(),
                self.files.cas_root().to_path_buf(),
                self.files.root().join("media-derive-scratch"),
                tools,
            )
            .map_err(remote_remux::host_error)?;
            admission.remux = Some(remux.clone());
            remux
        };
        remux
            .initialized()
            .await
            .map_err(remote_remux::host_error)?;
        Ok(remux)
    }

    /// Register on the host's existing authenticated router after startup.
    pub fn register_remote_remux(&self, router: connectrpc::Router) -> Result<connectrpc::Router> {
        let admission = self.admission.lock().expect("Trove host admission");
        if admission.close.is_some() {
            return Err(Error::Invalid("host closing"));
        }
        let remux = admission
            .remux
            .as_ref()
            .ok_or(Error::Invalid("remote remux is not enabled"))?;
        remux
            .require_initialized()
            .map_err(remote_remux::host_error)?;
        Ok(remux.register(router))
    }

    /// Same-instance request; no serialization, second Owner or caller tool paths.
    pub async fn image_thumbnail(
        &self,
        request: trove_core::library::preview::ThumbnailRequest,
        cancel: weft_core::CancellationToken,
    ) -> std::result::Result<
        weft_media_derive::ReadyDerivation,
        trove_core::library::preview::PreviewFailure,
    > {
        use trove_core::library::preview::{PreviewFailure, PreviewFailureCode};
        let preview = {
            let admission = self.admission.lock().expect("Trove host admission");
            if admission.close.is_some() {
                return Err(PreviewFailure {
                    primary: PreviewFailureCode::Closed,
                    cleanup: Vec::new(),
                });
            }
            admission.preview.clone().ok_or(PreviewFailure {
                primary: PreviewFailureCode::Unsupported,
                cleanup: Vec::new(),
            })?
        };
        preview.image_thumbnail(request, cancel).await
    }

    /// One oriented Tile on the same preview capability and owned completion barrier.
    pub async fn image_tile(
        &self,
        request: trove_core::library::preview::TileRequest,
        cancel: weft_core::CancellationToken,
    ) -> std::result::Result<
        weft_media_derive::ReadyDerivation,
        trove_core::library::preview::PreviewFailure,
    > {
        use trove_core::library::preview::{PreviewFailure, PreviewFailureCode};
        let preview = {
            let admission = self.admission.lock().expect("Trove host admission");
            if admission.close.is_some() {
                return Err(PreviewFailure {
                    primary: PreviewFailureCode::Closed,
                    cleanup: Vec::new(),
                });
            }
            admission.preview.clone().ok_or(PreviewFailure {
                primary: PreviewFailureCode::Unsupported,
                cleanup: Vec::new(),
            })?
        };
        preview.image_tile(request, cancel).await
    }

    /// Add retention to a caller-owned, authenticated router. File read access
    /// alone is not control permission. Management owns all accepted work and
    /// its existing close barrier drains it before Owner/CAS shutdown.
    pub fn register_retention_control(
        &self,
        router: connectrpc::Router,
        access: execution_placement::replication::RetentionAccess,
        authorize: trove_management::rpc::Authorizer,
    ) -> Result<connectrpc::Router> {
        use execution_placement::replication::{RetentionReceiver, control::RetentionControl};
        let admission = self.admission.lock().expect("Trove host admission");
        if admission.close.is_some() {
            return Err(Error::Invalid("host closing"));
        }
        let receiver =
            RetentionReceiver::new(self.management(), self.files.owner(), access.clone())?;
        Ok(RetentionControl::new(receiver, access, authorize)?.register(router))
    }

    /// Same-instance reads stay in Rust and enforce Trove's fixed Item namespace.
    pub async fn read_file(
        &self,
        workspace_id: String,
        item_id: String,
        offset: u64,
        length: u32,
    ) -> Result<weft_file_host::ReadChunk> {
        Ok(self
            .files
            .read_item(
                weft_core::items::ItemSpaceKey {
                    app_id: "trove".into(),
                    workspace_id,
                },
                item_id,
                offset,
                length,
            )
            .await?)
    }
    fn start_close(&self) -> Completion {
        let mut admission = self.admission.lock().expect("Trove host admission");
        if let Some(done) = &admission.close {
            return done.clone();
        }
        let preview = admission.preview.clone();
        if let Some(preview) = &preview {
            preview.begin_close();
        }
        let remux = admission.remux.clone();
        if let Some(remux) = &remux {
            remux.begin_close();
        }
        self.local_stop.cancel();
        self.platform_stop.cancel();
        let transport = admission.transport.clone();
        let management = self.management.clone();
        let files = self.files.clone();
        #[cfg(target_os = "macos")]
        let mount = admission.mount.clone();
        #[cfg(target_os = "macos")]
        if let Some(mount) = &mount {
            mount.request_close();
        }
        let task = tokio::spawn(async move {
            // Management.close also closes ingest. M10's withdrawal, provider
            // shutdown and process reap must settle before that boundary.
            let preview = match preview {
                Some(preview) => preview.close().await.map_err(image_preview::host_error),
                None => Ok(()),
            };
            let remux = match remux {
                Some(remux) => remux.close().await.map_err(remote_remux::host_error),
                None => Ok(()),
            };
            let preview = Error::combine(preview, remux);
            // Native Complete/Reclaim transport outlives unmount and every
            // accepted native reply. The shared Owner is still open here.
            #[cfg(target_os = "macos")]
            let mounted = match mount {
                Some(mount) => mount.close().await,
                None => Ok(()),
            };
            files.ingest().begin_close();
            // Stop P17 admission while existing transport requests drain.
            // Both joins complete before the shared Owner/CAS can close.
            let (transport, management) = tokio::join!(
                async move {
                    match transport {
                        Some(done) => done.await,
                        None => Ok(()),
                    }
                },
                management.close(),
            );
            let result = Error::combine(
                preview,
                Error::combine(transport, management.map_err(Error::from)),
            );
            #[cfg(target_os = "macos")]
            let result = Error::combine(mounted, result);
            Error::combine(result, files.close().await.map_err(Error::from))
        });
        let done = async move { task.await? }.boxed().shared();
        admission.close = Some(done.clone());
        done
    }
    /// The owned join survives a dropped observer and preserves the final failure.
    pub async fn close(&self) -> Result<()> {
        self.start_close().await
    }
}
impl Drop for TroveHost {
    fn drop(&mut self) {
        if tokio::runtime::Handle::try_current().is_ok() {
            drop(self.start_close());
        } else {
            if let Some(preview) = &self.admission.lock().expect("Trove host admission").preview {
                preview.begin_close();
            }
            if let Some(remux) = &self.admission.lock().expect("Trove host admission").remux {
                remux.begin_close();
            }
            self.local_stop.cancel();
            self.platform_stop.cancel();
            self.files.ingest().begin_close();
            #[cfg(target_os = "macos")]
            if let Some(mount) = &self.admission.lock().expect("Trove host admission").mount {
                mount.request_close();
            }
        }
    }
}

async fn existing_management(store: &weft_storage::Store) -> Result<()> {
    use weft_storage::sea_orm::{
        ConnectionTrait,
        sea_query::{Alias, Expr, ExprTrait, Query},
    };
    // Only an existence guard: P17 owns and validates the schema. Refuse its
    // initialize-empty branch on a product reopen, even if every product table is absent.
    let query = Query::select()
        .column(Alias::new("name"))
        .from(Alias::new("sqlite_schema"))
        .and_where(Expr::col(Alias::new("type")).eq("table"))
        .and_where(Expr::col(Alias::new("name")).eq("trove_management_metadata"))
        .to_owned();
    if store
        .connection()
        .query_one(&query)
        .await
        .map_err(trove_management::Error::from)?
        .is_none()
    {
        return Err(trove_management::Error::Schema.into());
    }
    Ok(())
}
