#[path = "rolling_host.rs"]
mod rolling_host;

#[allow(unused_imports)]
pub use rolling_host::{HostRole, RollingOptions};

use super::{
    config::Config,
    layout::Layout,
    schema,
    transport::{Endpoints, Transport},
};
use crate::host_support::{Error, Result};
use std::{sync::Arc, time::Duration};
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;
use tracing::instrument::WithSubscriber;
use trove_host::image_preview::{ImagePreview, TrustedImageTools, host_error};
use trove_host::product_runtime::NasMedia;
use trove_host::remote_remux::{RemoteRemux, TrustedVideoTools};
use trove_management::{Management, ManagementStore};
use weft_core::{files::FileStore, managed_files::ManagedFiles, service::Owner};
use weft_host_logging::Logging;
use weft_ingest::IngestRuntime;
use weft_plugin_host::Host;
use weft_storage::Store;

#[cfg(test)]
#[path = "execution_tests.rs"]
mod execution_tests;

pub type Completion = weft_core::task::Owned<Result<()>>;

/// Only the host's fixed categories and bounded diagnostic projection cross
/// the process boundary. Preserve both branches and the original Management ID.
pub(super) fn failure_summary(error: &Error) -> String {
    use std::sync::LazyLock;
    use weft_host_logging::ErrorId;
    static EXIT_ID: LazyLock<ErrorId> = LazyLock::new(ErrorId::new);

    let diagnostic = match error {
        Error::Cleanup { cause, cleanup } => {
            return format!(
                "{} cleanup=[{}]",
                failure_summary(cause),
                failure_summary(cleanup)
            );
        }
        Error::ManagementClose(failure) => {
            let diagnostic = failure.cause.diagnostic();
            return format!(
                "management error_id={} kind={} cleanup=[{}]",
                failure.id, diagnostic.primary, diagnostic.cleanup
            );
        }
        Error::Ingest(error) => {
            trove_management::Error::Ingest(error.as_ref().clone()).diagnostic()
        }
        Error::Management(error) => error.diagnostic(),
        Error::Route(error) => trove_management::Error::Route(error.as_ref().clone()).diagnostic(),
        Error::Plugin(error) => {
            trove_management::Error::Plugin(error.as_ref().clone()).diagnostic()
        }
        Error::Database(error) => trove_management::Error::Database(error.clone()).diagnostic(),
        Error::Store(error) => trove_management::Error::Store(error.as_ref().clone()).diagnostic(),
        Error::Io { kind, .. } => return format!("error_id={} kind=io/{kind:?}", *EXIT_ID),
        Error::Connect(error) => {
            return format!("error_id={} kind=connect/{}", *EXIT_ID, error.code.as_str());
        }
        Error::Invalid(_) => return format!("error_id={} kind=invalid", *EXIT_ID),
        Error::Files(_) => return format!("error_id={} kind=files", *EXIT_ID),
        Error::ManagedFiles(_) => return format!("error_id={} kind=managed_files", *EXIT_ID),
        Error::LoggingInit(_) => return format!("error_id={} kind=logging_init", *EXIT_ID),
        Error::Logging(_) => return format!("error_id={} kind=logging", *EXIT_ID),
        Error::Host(_) => return format!("error_id={} kind=host", *EXIT_ID),
        Error::FileHost(_) => return format!("error_id={} kind=file_host", *EXIT_ID),
        Error::Task(_) => return format!("error_id={} kind=task", *EXIT_ID),
    };
    format!(
        "error_id={} kind={} cleanup=[{}]",
        *EXIT_ID, diagnostic.primary, diagnostic.cleanup
    )
}

/// One PG Owner, platform pool and CAS feed ingest, Management and authenticated bytes.
pub struct NasHost {
    services: Arc<Services>,
    stop: CancellationToken,
    done: Completion,
}

#[derive(Default)]
struct Services {
    layout: Option<Arc<Layout>>,
    logging: Option<Arc<Logging>>,
    platform: Option<Arc<Store>>,
    owner: Option<Arc<Owner>>,
    files: Option<Arc<ManagedFiles>>,
    plugins: Option<Arc<Host>>,
    ingest: Option<Arc<IngestRuntime>>,
    management: Option<Arc<Management>>,
    preview: Option<Arc<ImagePreview>>,
    remux: Option<Arc<RemoteRemux>>,
    media: Option<NasMedia>,
    transport: Option<Transport>,
    receiver: Option<Arc<crate::writeback::receiver::Receiver>>,
    mac_pair: Option<crate::pair::Pair>,
    retention_pair: Option<crate::pair::Pair>,
    execution_pairs: Vec<crate::pair::Pair>,
    execution: Option<Arc<trove_host::execution_placement::ExecutionPlacement>>,
    rolling: Option<Arc<rolling_host::RollingController>>,
    promoted_rx: Option<watch::Receiver<bool>>,
}

impl Services {
    fn current_management(&self) -> Arc<Management> {
        if let Some(rolling) = &self.rolling {
            rolling.current_management()
        } else {
            self.management.as_ref().expect("opened Management").clone()
        }
    }
}

/// Bind LAN admission to the driver itself. A startup error, worker exit or
/// host stop revokes the capability even if the router remains installed.
fn launch_media(
    management: Arc<Management>,
    config: &Config,
    probe: std::path::PathBuf,
    admission: weft_ingest::DownloadAdmission,
    stop: &CancellationToken,
    dispatch: tracing::Dispatch,
) -> Result<(NasMedia, CancellationToken)> {
    if stop.is_cancelled() || management.owner_epoch_token().is_cancelled() {
        return Err(Error::Invalid("NAS media requires active ownership"));
    }
    let lifetime = stop.child_token();
    let guard = lifetime.clone().drop_guard();
    let driver = NasMedia::start(
        management,
        Arc::new(move || {
            let _keep_alive = &guard;
            admission()
        }),
        config.workspace_id.clone(),
        config.data_root.clone(),
        probe,
        dispatch,
    )?;
    Ok((driver, lifetime))
}

impl NasHost {
    /// Create only a new root and empty PG schema; do not listen or load TLS secrets.
    pub async fn initialize(config: Config) -> Result<Arc<Self>> {
        Self::launch(config, true, None, None).await
    }

    /// Validate existing PG/Management and root identity, then bind UDS and TLS listeners.
    pub async fn open(config: Config) -> Result<Arc<Self>> {
        Self::launch(config, false, None, None).await
    }

    /// Explicit trusted startup input, sharing this NAS's PG Owner, CAS and ingest.
    pub async fn open_with_image_preview(
        config: Config,
        tools: TrustedImageTools,
    ) -> Result<Arc<Self>> {
        Self::launch(config, false, Some(tools), None).await
    }

    /// Both optional media capabilities borrow the same PG Owner, CAS and ingest.
    pub async fn open_with_remote_remux(
        config: Config,
        image_tools: Option<TrustedImageTools>,
        video_tools: TrustedVideoTools,
    ) -> Result<Arc<Self>> {
        Self::launch(config, false, image_tools, Some(video_tools)).await
    }

    /// Open a NAS host slot in whole-host rolling upgrade mode (either read-only
    /// standby warmup or direct active self-promotion).
    #[allow(dead_code)]
    pub async fn open_rolling(
        config: Config,
        options: RollingOptions,
        image_tools: Option<TrustedImageTools>,
        video_tools: Option<TrustedVideoTools>,
    ) -> Result<Arc<Self>> {
        tokio::spawn(async move {
            let stop = CancellationToken::new();
            let mut services = Services::default();
            if let Err(error) = services
                .open_rolling(config, options, image_tools, video_tools, stop.clone())
                .await
            {
                stop.cancel();
                return Error::combine(Err(error), services.close().await);
            }
            Ok(Self::finish_spawn(services, stop))
        })
        .await?
    }

    async fn launch(
        config: Config,
        initialize: bool,
        tools: Option<TrustedImageTools>,
        video_tools: Option<TrustedVideoTools>,
    ) -> Result<Arc<Self>> {
        // The task owns partial startup and always drains it on failure. If the
        // caller drops this observer, its returned host drops and requests close.
        tokio::spawn(async move {
            let stop = CancellationToken::new();
            let mut services = Services::default();
            if let Err(error) = services
                .open(config, initialize, tools, video_tools, stop.clone())
                .await
            {
                stop.cancel();
                return Error::combine(Err(error), services.close().await);
            }
            Ok(Self::finish_spawn(services, stop))
        })
        .await?
    }

    fn finish_spawn(services: Services, stop: CancellationToken) -> Arc<Self> {
        let services = Arc::new(services);
        let owned = services.clone();
        let cancelled = stop.clone();
        let task = tokio::spawn(async move {
            let result = {
                let period = Duration::from_secs(60);
                let mut interval =
                    tokio::time::interval_at(tokio::time::Instant::now() + period, period);
                interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                let stopped = owned.wait_stopped();
                tokio::pin!(stopped);
                loop {
                    tokio::select! {
                        // A transport may cancel admission before reporting its
                        // failure. close still joins it and preserves that result.
                        _ = cancelled.cancelled() => break Ok(()),
                        result = &mut stopped => break result,
                        _ = interval.tick() => {
                            owned.current_management().log_status();
                        }
                    }
                }
            };
            cancelled.cancel();
            Error::combine(result, owned.close().await)
        });
        Arc::new(Self {
            services,
            stop,
            done: weft_core::task::Owned::observe(async move { task.await? }, Error::task_lost),
        })
    }

    pub fn owner(&self) -> Arc<Owner> {
        self.services.owner.as_ref().expect("opened Owner").clone()
    }
    pub fn management(&self) -> Arc<Management> {
        self.services.current_management()
    }
    pub fn logging(&self) -> Arc<Logging> {
        self.services.logging.as_ref().expect("opened logs").clone()
    }
    pub fn endpoints(&self) -> Option<Endpoints> {
        self.services
            .transport
            .as_ref()
            .map(|t| t.endpoints.clone())
    }
    pub fn receiver(&self) -> Option<Arc<crate::writeback::receiver::Receiver>> {
        self.services
            .receiver
            .clone()
            .or_else(|| self.services.rolling.as_ref().and_then(|r| r.receiver()))
    }

    pub fn image_preview_enabled(&self) -> bool {
        self.services.preview.is_some()
    }

    pub fn remote_remux_enabled(&self) -> bool {
        self.services.remux.is_some()
    }

    /// Return the live rolling host status snapshot when opened in rolling mode.
    #[allow(dead_code)]
    pub async fn host_status(&self) -> Result<trove_host::nas_rollout::HostStatus> {
        let rolling = self
            .services
            .rolling
            .as_ref()
            .ok_or(Error::Invalid("host status requires rolling mode"))?;
        Ok(rolling.status_snapshot().await)
    }

    /// Resolves only after actual service/resource drainage, including failure.
    pub async fn wait_stopped(&self) -> Result<()> {
        self.done.clone().await
    }
    pub async fn close(&self) -> Result<()> {
        self.stop.cancel();
        self.done.clone().await
    }
}

impl Drop for NasHost {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

impl Services {
    async fn open_rolling(
        &mut self,
        config: Config,
        options: RollingOptions,
        tools: Option<TrustedImageTools>,
        video_tools: Option<TrustedVideoTools>,
        stop: CancellationToken,
    ) -> Result<()> {
        let auto_promote = !options.standby;
        let slot_name = options.slot.clone();
        let slots_dir = options.slots_dir.clone();
        let data_root = config.data_root.clone();
        let opened =
            rolling_host::RollingController::open(config, options, tools, video_tools, stop)
                .await?;
        let controller = opened.controller.clone();
        self.layout = Some(opened.layout);
        self.logging = Some(opened.logging);
        self.platform = Some(opened.platform);
        self.owner = Some(opened.owner);
        self.files = Some(opened.files);
        self.plugins = Some(opened.plugins);
        self.ingest = Some(opened.ingest);
        self.management = Some(
            opened
                .shared_management
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .clone(),
        );
        self.preview = opened.preview;
        self.remux = opened.remux;
        self.transport = Some(opened.transport);
        self.rolling = Some(opened.controller);
        self.promoted_rx = Some(opened.promoted_rx);
        if auto_promote {
            controller
                .promote_internal(None, None)
                .await
                .map_err(Error::from)?;
        } else if rolling_host::should_self_promote_from_committed_slot(
            &slots_dir, &slot_name, &data_root,
        )
        .await?
        {
            // Crash/reboot recovery (P1 #7): this standby-flagged slot IS the committed active
            // owner and no peer holds `host.lock`. Read the authoritative PG `(epoch, holder)`
            // and promote atomically to `epoch + 1`.
            let (pg_epoch, pg_holder) = controller
                .authoritative_pg_epoch()
                .await
                .map_err(Error::from)?;
            controller
                .promote_internal(Some(pg_epoch), Some(pg_holder))
                .await
                .map_err(Error::from)?;
        }
        Ok(())
    }

    async fn open(
        &mut self,
        config: Config,
        initialize: bool,
        tools: Option<TrustedImageTools>,
        video_tools: Option<TrustedVideoTools>,
        stop: CancellationToken,
    ) -> Result<()> {
        config.validate()?;
        let input = config.clone();
        let (url, lan) = tokio::task::spawn_blocking(move || {
            Ok::<_, Error>((
                input.database_url()?,
                if initialize { None } else { Some(input.lan()?) },
            ))
        })
        .await??;
        // Invalid TLS or management secrets cannot create directories or touch PG.
        let root = config.data_root.clone();
        let volume = config.volume.clone();
        let manifest = if !initialize && let Some(path) = config.plugins_file.clone() {
            Some(
                tokio::task::spawn_blocking(move || {
                    let bytes = crate::host_support::private_file::read(
                        &path,
                        trove_management::rpc::MAX_CONTROL_BYTES as u64,
                        true,
                    )?;
                    let manifest =
                        trove_host::startup_plugins::Manifest::from_nas_bytes_at(&path, &bytes)?;
                    Ok::<_, Error>((path, manifest))
                })
                .await??,
            )
        } else {
            None
        };
        self.layout = Some(Arc::new(
            tokio::task::spawn_blocking(move || Layout::open(root, initialize, &volume)).await??,
        ));
        let layout = self.layout.as_ref().expect("opened root");
        let logs = layout.root.join("logs");
        let filter = config.log_filter.clone();
        self.logging = Some(Arc::new(
            tokio::task::spawn_blocking(move || Logging::open(logs, &filter)).await??,
        ));
        if initialize {
            schema::require_empty(&url).await?;
            Owner::migrate(&url).await?;
        }
        self.platform = Some(Arc::new(Store::open_existing(&url).await?));
        let platform = self.platform.as_ref().expect("opened Store");
        let identity = platform.identity().await?;
        if initialize {
            trove_core::library::catalog::search::provision_search_index(platform).await?;
        } else {
            layout.verify_identity(&identity)?;
            schema::require_management(platform).await?;
            trove_core::library::catalog::search::validate_search_index(platform).await?;
        }
        let cas = layout.root.join("cas");
        let file_store = tokio::task::spawn_blocking(move || FileStore::open(cas)).await??;
        let checked = layout.root.clone();
        let volume = config.volume.clone();
        tokio::task::spawn_blocking(move || volume.check_layout(&checked)).await??;
        trove_host::startup::check(platform.clone(), file_store.clone(), initialize).await?;
        self.owner = Some(Owner::open_existing(&url).await?);
        let owner = self.owner.as_ref().expect("opened Owner");
        owner.set_auto_select_bodies(Some(trove_host::work_body_selection_policy()))?;
        weft_account_private::PrivateSyncExtension::attach(owner)?;
        if owner.identity() != identity {
            return Err(Error::Invalid("NAS Owner and ingest identities differ"));
        }
        if !initialize && let Some(execution) = &config.execution {
            execution.validate_owner(&config.workspace_id, owner)?;
        }
        owner.attach_files(file_store.clone())?;
        self.files = Some(owner.files()?);
        self.plugins = Some(Arc::new(Host::with_capacity(config.provider_capacity)));
        let weak = Arc::downgrade(owner);
        let completion: weft_ingest::CompletionObserver = Arc::new(move || {
            let owner = weak.clone();
            Box::pin(async move {
                owner
                    .upgrade()
                    .ok_or_else(|| {
                        weft_core::ConnectError::failed_precondition("NAS Owner closed")
                    })?
                    .storage_write(|_| Box::pin(async { Ok(()) }))
                    .await
            })
        });
        let logging = self.logging.as_ref().expect("opened logs");
        let download_root = layout.root.clone();
        let volume = config.volume.clone();
        let admission: weft_ingest::DownloadAdmission =
            Arc::new(move || volume.admit(&download_root));
        self.ingest = Some(Arc::new(
            IngestRuntime::open_with_hooks(
                platform.clone(),
                self.files.as_ref().expect("attached files").clone(),
                layout.root.join("staging"),
                config.ingest(),
                Some(completion),
                Some(admission.clone()),
            )
            .with_subscriber(logging.dispatch())
            .await?,
        ));
        let engine = if !initialize {
            match &config.routes {
                Some(route) => Some(weft_route::RouteEngineConfig {
                    artifact: weft_route::MihomoArtifact::verify(route.mihomo_archive.clone())
                        .await?,
                    directory: layout.root.join("routes"),
                    controller: route.controller,
                }),
                None => None,
            }
        } else {
            None
        };
        let routes = weft_route::attach_routes(owner, engine, config.provider_capacity).await?;
        let mut store = ManagementStore::open(platform).await?;
        if !initialize {
            store.recover_dispatches_on_owner_start().await?;
        }
        store.attach_owner(owner);
        store.bind_private_pull_workspace(&config.workspace_id)?;
        if !initialize {
            for source in &config.private_pull_sources {
                source.attach(&store)?;
            }
        }
        let volume_root = layout.root.parent().unwrap_or(&layout.root);
        let scratch_location = trove_management::scratch::resolve_scratch_location(volume_root);
        #[cfg(not(test))]
        let scratch_policy = trove_management::scratch::ScratchPolicy::default();
        #[cfg(test)]
        let scratch_policy = {
            let mut policy = trove_management::scratch::ScratchPolicy::default();
            if let Some(reserve) = config.volume.test_reserve {
                policy.min_headroom_bytes = policy.min_headroom_bytes.min(reserve);
                policy.safety_margin_bytes = 0;
            }
            policy
        };
        let scratch_admission = trove_management::scratch::ScratchAdmission::new(
            scratch_location.clone(),
            scratch_policy,
        );
        store.attach_host_operations_with_volumes(
            layout.root.join("logs"),
            layout.root.join("cas"),
            Some(scratch_location),
            trove_management::scratch::resolve_db_volume_shared_path(),
        );
        let promotion_policy = config.promotion_policy()?;
        let management = Management::new_with_admissions(
            store,
            platform.clone(),
            self.ingest.as_ref().expect("opened ingest").clone(),
            self.plugins.as_ref().expect("opened plugins").clone(),
            Some(routes),
            logging.clone(),
            Some(admission.clone()),
            Some(scratch_admission),
        );
        management.set_enrichment_data_root(layout.root.clone());
        management.set_promotion_policy(promotion_policy);
        self.management = Some(management);
        if !initialize {
            let reclaimed = self
                .management
                .as_ref()
                .expect("opened management")
                .reconcile_route_attempts()
                .await?;
            if reclaimed > 0 {
                tracing::info!(
                    target: "trove::nas",
                    reclaimed,
                    "reconciled stale route attempts at startup"
                );
            }
        }
        if !initialize {
            let management = self.management.as_ref().expect("opened management");
            if let Some((plugins_file, manifest)) = manifest {
                manifest
                    .restore_nas_versions(
                        management,
                        layout.root.join("plugin-versions.json"),
                        plugins_file,
                    )
                    .await?;
            }
            management.start_scheduler(&config.workspace_id);
        }
        if initialize {
            let layout = layout.clone();
            tokio::task::spawn_blocking(move || layout.finish_initialize(identity)).await??;
        } else {
            let (lan, control_authorizer) = lan.expect("validated TLS");
            let management = self.management.as_ref().expect("opened Management");
            if let Some(tools) = tools {
                // The adapter borrows the existing attached CAS. No SQLite host,
                // new database, CAS writer or independent ingest is opened.
                self.preview = Some(
                    ImagePreview::start_with_admission(
                        owner.clone(),
                        self.ingest.as_ref().expect("opened ingest").clone(),
                        layout.root.join("cas"),
                        layout.root.join("media-derive-scratch"),
                        tools,
                        Some(management),
                    )
                    .map_err(host_error)?,
                );
                self.preview
                    .as_ref()
                    .expect("preview startup")
                    .initialized()
                    .await
                    .map_err(host_error)?;
            }
            let probe = video_tools.as_ref().map(|tools| tools.ffprobe.clone());
            if let Some(tools) = video_tools {
                self.remux = Some(
                    RemoteRemux::start_with_admission(
                        owner.clone(),
                        self.ingest.as_ref().expect("opened ingest").clone(),
                        layout.root.join("cas"),
                        layout.root.join("media-derive-scratch"),
                        tools,
                        Some(management),
                    )
                    .map_err(trove_host::remote_remux::host_error)?,
                );
                self.remux
                    .as_ref()
                    .expect("remux startup")
                    .initialized()
                    .await
                    .map_err(trove_host::remote_remux::host_error)?;
            }
            if let Some(writeback) = &config.writeback {
                let path = writeback.mac_pair_file.clone();
                let workspace = writeback.workspace_id.clone();
                self.mac_pair = Some(
                    tokio::task::spawn_blocking(move || crate::pair::Pair::read(&path, &workspace))
                        .await??,
                );
                let pair = self.mac_pair.as_ref().expect("configured Mac pair");
                // Original Pair starts bidirectional metadata synchronization and restores on reopen.
                // It is not a pre-sync expected-node identity gate.
                pair.save(owner).await?;
                self.receiver = Some(crate::writeback::receiver::Receiver::start(
                    owner.clone(),
                    management.clone(),
                    writeback.clone(),
                    pair.pairing_id().to_owned(),
                )?);
            }
            let retention = if let Some(retention) = &config.retention {
                retention.validate_target(&config.workspace_id, owner.identity())?;
                let path = retention.source_pair_file.clone();
                let workspace = config.workspace_id.clone();
                // Own the partial Pair before save or any later fallible await.
                self.retention_pair = Some(
                    tokio::task::spawn_blocking(move || crate::pair::Pair::read(&path, &workspace))
                        .await??,
                );
                let pair = self
                    .retention_pair
                    .as_ref()
                    .expect("configured retention Pair");
                if self
                    .mac_pair
                    .as_ref()
                    .is_some_and(|mac| mac.pairing_id() == pair.pairing_id())
                {
                    return Err(Error::Invalid(
                        "retention and writeback Pair IDs must differ",
                    ));
                }
                pair.save(owner).await?;
                Some(retention.control(
                    &config.workspace_id,
                    self.management.as_ref().expect("opened Management").clone(),
                    owner.clone(),
                    pair,
                    control_authorizer.clone(),
                )?)
            } else {
                None
            };
            let execution = if let Some(execution) = &config.execution {
                execution
                    .open_pairs(
                        owner,
                        &mut self.execution_pairs,
                        [self.mac_pair.as_ref(), self.retention_pair.as_ref()],
                    )
                    .await?;
                self.execution = Some(execution.assemble(
                    &config.workspace_id,
                    self.management.as_ref().expect("opened Management").clone(),
                    owner.clone(),
                    self.ingest.as_ref().expect("opened ingest").clone(),
                    self.remux.clone(),
                    &self.execution_pairs,
                )?);
                self.execution
                    .as_ref()
                    .expect("assembled execution")
                    .enable_recovery()
                    .await?;
                Some(
                    execution.controls(
                        self.execution
                            .as_ref()
                            .expect("assembled execution")
                            .clone(),
                        control_authorizer.clone(),
                    )?,
                )
            } else {
                None
            };
            let media_consumer = Arc::new(std::sync::OnceLock::new());
            self.transport = Some(
                Transport::start(
                    layout,
                    owner.clone(),
                    self.management.as_ref().expect("opened Management").clone(),
                    logging,
                    &config,
                    super::transport::Lan {
                        media_consumer: media_consumer.clone(),
                        workspace_id: config.workspace_id.clone(),
                        health_listen: config.health_listen,
                        volume: config.volume.clone(),
                        config: lan.config.with_workspace_files_signing_key(
                            file_store,
                            owner.clone(),
                            "trove",
                            config.workspace_id.clone(),
                            lan.file_http_signing_key,
                        ),
                        account_pull_issuer: lan.account_pull_issuer,
                        management_authorizer: lan.management_authorizer,
                        account_private: control_authorizer,
                        pull: lan
                            .pull
                            .map(|peer| {
                                trove_host::subscription_pull::Receiver::new(
                                    self.management.as_ref().expect("opened Management").clone(),
                                    owner.clone(),
                                    config.workspace_id.clone(),
                                    peer.node,
                                    &peer.token,
                                    peer.client,
                                )
                            })
                            .transpose()?,
                        retention,
                        execution,
                        receiver: self.receiver.clone(),
                        preview: self.preview.clone(),
                        remux: self.remux.clone(),
                    },
                    stop.clone(),
                )
                .await?,
            );
            // Only the exclusive owner reaches this point, after transport and
            // operator-supplied video tools have completed startup.
            if !stop.is_cancelled() {
                self.start_media(&config, probe, admission, &stop, &media_consumer)?;
            }
        }
        Ok(())
    }

    fn start_media(
        &mut self,
        config: &Config,
        probe: Option<std::path::PathBuf>,
        admission: weft_ingest::DownloadAdmission,
        stop: &CancellationToken,
        consumer: &std::sync::OnceLock<CancellationToken>,
    ) -> Result<()> {
        let Some(probe) = probe else {
            return Ok(());
        };
        if self.media.is_some() || self.rolling.is_some() {
            return Err(Error::Invalid("media requires a single exclusive owner"));
        }
        let (driver, lifetime) = launch_media(
            self.current_management(),
            config,
            probe,
            admission,
            stop,
            self.logging.as_ref().expect("opened logs").dispatch(),
        )?;
        self.media = Some(driver);
        consumer
            .set(lifetime)
            .map_err(|_| Error::Invalid("duplicate NAS media consumer"))?;
        Ok(())
    }

    async fn wait_stopped(&self) -> Result<()> {
        let owner = self.owner.as_ref().expect("opened Owner");
        let logging = self.logging.as_ref().expect("opened logs").observer();
        let lifetime = owner.lifetime();
        let mut changes = owner.changes();
        let mut promoted_rx = self.promoted_rx.clone();
        loop {
            let receiver = match &self.receiver {
                Some(r) => Some(r.clone()),
                None => match &self.rolling {
                    Some(rolling) => rolling.receiver_async().await,
                    None => None,
                },
            };
            let watch_promoted = async {
                if let Some(rx) = promoted_rx.as_mut()
                    && !*rx.borrow_and_update()
                {
                    rx.changed().await.is_ok()
                } else {
                    futures::future::pending().await
                }
            };
            tokio::select! {
                changed = watch_promoted => {
                    if changed {
                        // Re-arm select arms now that files, routes, and writeback receiver are attached.
                        continue;
                    }
                    return Ok(());
                }
                error = owner.item_file_worker_failure() => return Err(error.into()),
                error = weft_route::route_worker_failure(owner) => return Err(error.into()),
                result = logging.wait_stopped() => return result.map(|_| ()).map_err(Error::from).and(Err(Error::Invalid("logging stopped unexpectedly"))),
                _ = lifetime.cancelled() => return Err(Error::Invalid("NAS Owner stopped unexpectedly")),
                result = async {
                    loop {
                        changes.borrow_and_update().clone()?;
                        changes.changed().await.map_err(|_| Error::Invalid("PG change stream stopped"))?;
                    }
                } => return result,
                result = async {
                    match &receiver {
                        Some(receiver) => receiver.wait_stopped().await.and(Err(Error::Invalid("writeback receiver stopped unexpectedly"))),
                        None => futures::future::pending().await,
                    }
                } => return result,
                result = async {
                    match &self.transport {
                        Some(transport) => transport.done.clone().await,
                        None => futures::future::pending().await,
                    }
                } => return result,
            }
        }
    }

    async fn close(&self) -> Result<()> {
        if let Some(preview) = &self.preview {
            preview.begin_close();
        }
        if let Some(remux) = &self.remux {
            remux.begin_close();
        }
        if let Some(receiver) = &self.receiver {
            receiver.begin_close();
        }
        let media = match &self.media {
            Some(media) => media.close().await.map_err(Error::from),
            None => match &self.rolling {
                Some(rolling) => rolling.close_media().await,
                None => Ok(()),
            },
        };
        // Transport may already have aborted a LAN handler after its grace period.
        // The adapter owns media derivation independently and must still join
        // its withdrawal/reap before Management.close or ingest.begin_close.
        let preview = match &self.preview {
            Some(preview) => preview
                .close()
                .await
                .map_err(host_error)
                .map_err(Error::from),
            None => Ok(()),
        };
        let remux = match &self.remux {
            Some(remux) => remux
                .close()
                .await
                .map_err(trove_host::remote_remux::host_error)
                .map_err(Error::from),
            None => Ok(()),
        };
        let preview = Error::combine(media, Error::combine(preview, remux));
        if let Some(ingest) = &self.ingest {
            ingest.begin_close();
        }
        let active_management = self
            .rolling
            .as_ref()
            .map(|r| r.current_management())
            .or_else(|| self.management.clone());
        let (receiver, rolling_close, transport, management) = tokio::join!(
            async {
                match &self.receiver {
                    Some(receiver) => receiver.close().await,
                    None => Ok(()),
                }
            },
            async {
                match &self.rolling {
                    Some(rolling) => rolling.close_rolling().await,
                    None => Ok(()),
                }
            },
            async {
                match &self.transport {
                    Some(t) => t.done.clone().await,
                    None => Ok(()),
                }
            },
            async {
                match &active_management {
                    Some(m) => m.close_for_shutdown().await.map_err(Error::from),
                    None => Ok(()),
                }
            },
        );
        let mut result = Error::combine(
            preview,
            Error::combine(
                receiver,
                Error::combine(rolling_close, Error::combine(transport, management)),
            ),
        );
        // A lost LAN response or its grace timeout is not a retention join.
        // Management above owns that completion; keep the source Pair until then.
        for pair in &self.execution_pairs {
            pair.close().await;
        }
        if let Some(pair) = &self.retention_pair {
            pair.close().await;
        }
        if let Some(pair) = &self.mac_pair {
            pair.close().await;
        }
        if let Some(ingest) = &self.ingest {
            result = Error::combine(
                result,
                ingest.close_for_shutdown().await.map_err(Error::from),
            );
        }
        if let Some(plugins) = &self.plugins {
            result = Error::combine(result, plugins.close().await.map_err(Error::from));
        }
        if let Some(owner) = &self.owner {
            result = Error::combine(result, owner.close().await.map_err(Error::from));
        }
        if let Some(files) = &self.files {
            result = Error::combine(result, files.close().await.map_err(Error::from));
        }
        if let Some(platform) = &self.platform {
            result = Error::combine(
                result,
                platform
                    .connection()
                    .close_by_ref()
                    .await
                    .map_err(Error::from),
            );
        }
        if let Some(logging) = &self.logging {
            tracing::dispatcher::with_default(
                &logging.dispatch(),
                weft_core::diagnostics::emit_snapshot,
            );
            if let Err(error) = &result {
                tracing::dispatcher::with_default(&logging.dispatch(), || {
                    tracing::error!(target: "trove::nas", operation = "close", error = %failure_summary(error), "NAS cleanup failed");
                });
            }
            result = Error::combine(
                result,
                logging.close().await.map(|_| ()).map_err(Error::from),
            );
        }
        if let Some(layout) = &self.layout {
            layout.release();
        }
        result
    }
}
