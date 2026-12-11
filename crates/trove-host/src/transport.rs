use crate::{Error, Result, TroveHost};
use std::{path::PathBuf, sync::Arc, time::Duration};
use tracing::instrument::WithSubscriber;
use weft_file_host::FileHost;

#[derive(Clone, Debug)]
pub struct Endpoints {
    pub management: PathBuf,
    pub platform: PathBuf,
}

pub(crate) async fn file_services_failure(files: &FileHost) -> Error {
    let owner = files.owner();
    tokio::select! {
        error = weft_route::route_worker_failure(&owner) => error.into(),
        error = files.wait_failure() => error.into(),
    }
}

impl TroveHost {
    /// Local OS access to the private directory authorizes these UDS listeners.
    /// Credentials/account/route choices remain explicit Management requests.
    pub fn listen(&self) -> Result<Endpoints> {
        let mut admission = self.admission.lock().expect("Trove host admission");
        if admission.close.is_some() || admission.transport.is_some() {
            return Err(Error::Invalid("listeners already started or host closing"));
        }
        let native_directory = trove_browser_helper::native::default_directory()
            .map_err(trove_management::browser_credentials::AutomaticError::from)?;
        if let Some(preview) = &admission.preview {
            preview
                .require_initialized()
                .map_err(crate::image_preview::host_error)?;
        }
        if let Some(remux) = &admission.remux {
            remux
                .require_initialized()
                .map_err(crate::remote_remux::host_error)?;
        }
        let management = self.files.bind_local("management.sock")?;
        let platform = self.files.bind_local("platform.sock")?;
        let endpoints = Endpoints {
            management: self.files.root().join("management.sock"),
            platform: self.files.root().join("platform.sock"),
        };
        let local_stop = self.local_stop.clone();
        let platform_stop = self.platform_stop.clone();
        let local = tokio::spawn(
            trove_management::rpc::serve_local(
                self.management.clone(),
                management,
                local_stop.clone(),
            )
            .with_subscriber(self.files.logging().dispatch()),
        );
        let router = platform_router(self.files.owner(), true, Arc::new(|_| Ok(())));
        let router = match &admission.preview {
            Some(preview) => preview.register(router),
            None => router,
        };
        let router = match &admission.remux {
            Some(remux) => remux.register(router),
            None => router,
        };
        let core = tokio::spawn(
            weft_core::server::serve_unix_service(
                platform,
                weft_core::rpc::configured_service(router),
                platform_stop.clone(),
            )
            .with_subscriber(self.files.logging().dispatch()),
        );
        let diagnostics = self.management.clone();
        let task = tokio::spawn(async move {
            let local = weft_core::task::Owned::observe(
                async move { local.await?.map_err(Error::from) },
                Error::task_lost,
            );
            let core = weft_core::task::Owned::observe(
                async move { core.await?.map_err(Error::from) },
                Error::task_lost,
            );
            let period = Duration::from_secs(60);
            let mut interval =
                tokio::time::interval_at(tokio::time::Instant::now() + period, period);
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tokio::select! {
                    _ = local.clone() => break,
                    _ = core.clone() => break,
                    _ = interval.tick() => { diagnostics.log_status(); }
                }
            }
            local_stop.cancel();
            platform_stop.cancel();
            Error::combine(local.await, core.await)
        });
        admission.transport = Some(weft_core::task::Owned::observe(
            async move { task.await? },
            Error::task_lost,
        ));
        admission.automatic = Some(
            trove_management::browser_credentials::AutomaticSession::start(
                self.management.clone(),
                self.files.owner().changes(),
                native_directory,
            ),
        );
        if admission.search_warmup.is_none() {
            admission.search_warmup =
                Some(Arc::new(crate::search_warmup::SearchWarmupWorker::start(
                    self.files.owner(),
                    self.files.logging().dispatch(),
                    Vec::new(),
                    self.derived_activity.clone(),
                    Some(self.files.root().join("library.sqlite-wal")),
                )));
        }
        Ok(endpoints)
    }
    /// Observe route and file failures while mount or initial sync preparation precedes local listeners.
    pub async fn wait_file_services_failure(&self) -> Error {
        file_services_failure(&self.files).await
    }

    /// The daemon selects this result against SIGINT/SIGTERM, then always closes.
    pub async fn wait_stopped(&self) -> Result<()> {
        let capture = self
            .admission
            .lock()
            .expect("Trove host admission")
            .capture
            .clone();
        let automatic = self
            .admission
            .lock()
            .expect("Trove host admission")
            .automatic
            .clone();
        #[cfg(target_os = "macos")]
        let mount = self
            .admission
            .lock()
            .expect("Trove host admission")
            .mount
            .clone();
        let done = self
            .admission
            .lock()
            .expect("Trove host admission")
            .transport
            .clone()
            .ok_or(Error::Invalid("listeners have not started"))?;
        tokio::select! {
            result = done => result,
            result = async move {
                match automatic {
                    Some(automatic) => automatic.wait_stopped().await.map_err(Error::from),
                    None => futures::future::pending::<Result<()>>().await,
                }
            } => result,
            result = async move {
                match capture {
                    Some(capture) => capture.wait_stopped().await,
                    None => futures::future::pending::<Result<()>>().await,
                }
            } => result,
            error = file_services_failure(&self.files) => Err(error),
            result = async move {
                #[cfg(target_os = "macos")]
                if let Some(mount) = mount {
                    return mount.wait_stopped().await;
                }
                futures::future::pending::<Result<()>>().await
            } => result,
        }
    }
}

/// Compose the platform and Trove's optional replication services on one transport.
pub fn platform_router(
    owner: Arc<weft_core::service::Owner>,
    local: bool,
    authorize: weft_account_private::Authorizer,
) -> connectrpc::Router {
    use trove_core::library::catalog::search::SearchService;
    let handler = weft_core::rpc::Handler::Owner {
        owner: owner.clone(),
        allow_proxy: local,
    };
    let router = weft_route::register(handler.clone(), weft_core::rpc::router(handler));
    let router = weft_account_private::PrivateService::register(owner.clone(), authorize, router);
    if local {
        SearchService::local(owner).register(router)
    } else {
        router
    }
}
