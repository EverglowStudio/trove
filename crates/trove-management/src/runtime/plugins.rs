//! Plugin health visibility, bounded auto-respawn (R7), and `weft-plugin-host`
//! health & cache statistics integration.

use super::*;
use sha2::{Digest, Sha256};
use std::{
    borrow::Cow,
    collections::{BTreeMap, VecDeque},
    ffi::OsString,
    fmt,
    path::PathBuf,
    sync::Arc,
    time::Duration,
};
use weft_plugin_host::{Endpoint, Executable, Host, PluginHandle, Registration};

/// Rolling auto-respawn ceiling per plugin: at most 3 restarts in 5 minutes.
pub(crate) const MAX_RESPAWNS_PER_WINDOW: usize = 3;
pub(crate) const RESPAWN_WINDOW_MS: i64 = 5 * 60 * 1000;

/// Observed liveness and sticky failure reported by the plugin supervisor.
#[derive(Clone, Debug, Default)]
pub struct PluginHealth {
    pub stopped: bool,
    pub failure: Option<weft_plugin_host::Error>,
}

/// Bounded runtime cache statistics reported by a plugin instance.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PluginCacheSnapshot {
    pub cache_hits: u64,
    pub cache_misses: u64,
    pub cache_evictions: u64,
    pub cold_rebuilds: u64,
    pub cache_entries: u64,
    pub cache_bytes: u64,
}

impl From<PluginCacheSnapshot> for CacheStats {
    fn from(value: PluginCacheSnapshot) -> Self {
        Self {
            cache_hits: value.cache_hits,
            cache_misses: value.cache_misses,
            cache_evictions: value.cache_evictions,
            cold_rebuilds: value.cold_rebuilds,
            cache_entries: value.cache_entries,
            cache_bytes: value.cache_bytes,
            ..Default::default()
        }
    }
}

/// Read live liveness and sticky terminal failure from `weft-plugin-host`.
pub(crate) fn plugin_health(handle: &PluginHandle) -> PluginHealth {
    PluginHealth {
        stopped: handle.is_stopped(),
        failure: handle.failure(),
    }
}

/// Read latest validated cache statistics from `weft-plugin-host`.
/// Stays `None` when unobserved; never fakes `0`.
pub(crate) fn plugin_cache_stats(handle: &PluginHandle) -> Option<PluginCacheSnapshot> {
    handle.cache_stats().map(|stats| PluginCacheSnapshot {
        cache_hits: stats.cache_hits,
        cache_misses: stats.cache_misses,
        cache_evictions: stats.cache_evictions,
        cold_rebuilds: stats.cold_rebuilds,
        cache_entries: stats.cache_entries,
        cache_bytes: stats.cache_bytes,
    })
}

/// Sanitize a plugin `instance_id` for structured logs, matching `weft-plugin-host`
/// policy: preserve canonical non-nil lowercase UUIDs and SHA-256 hash anything else
/// so raw handshake strings can never leak into logs.
pub(crate) fn sanitize_instance_id_for_log(instance_id: &str) -> Cow<'_, str> {
    if store::uuid(instance_id).is_ok() {
        Cow::Borrowed(instance_id)
    } else {
        let digest = Sha256::digest(instance_id.as_bytes());
        Cow::Owned(format!("sha256:{digest:x}"))
    }
}

/// Injectable inspector for R7 respawn & O2-2 cache-stats tests.
pub trait PluginObserver: Send + Sync {
    fn health(&self, handle: &PluginHandle) -> PluginHealth;
    fn cache_stats(&self, handle: &PluginHandle) -> Option<PluginCacheSnapshot>;
}

struct DefaultPluginObserver;

impl PluginObserver for DefaultPluginObserver {
    fn health(&self, handle: &PluginHandle) -> PluginHealth {
        plugin_health(handle)
    }

    fn cache_stats(&self, handle: &PluginHandle) -> Option<PluginCacheSnapshot> {
        plugin_cache_stats(handle)
    }
}

/// Cloneable executable restart specification retained only for owned executables
/// without a one-shot inherited descriptor. Never exposes environment values in Debug.
#[derive(Clone)]
pub(crate) struct RestartSpec {
    plugin_id: String,
    artifact: String,
    path: PathBuf,
    args: Vec<OsString>,
    env: BTreeMap<OsString, OsString>,
    cwd: Option<PathBuf>,
    startup_timeout: Duration,
    shutdown_timeout: Duration,
}

impl fmt::Debug for RestartSpec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RestartSpec")
            .field("plugin_id", &self.plugin_id)
            .field("artifact", &self.artifact)
            .field("path", &self.path)
            .field("args_len", &self.args.len())
            .field("env_len", &self.env.len())
            .field("has_cwd", &self.cwd.is_some())
            .finish()
    }
}

impl RestartSpec {
    pub(crate) fn from_registration(registration: &Registration) -> Option<Self> {
        let Endpoint::Executable(executable) = &registration.endpoint else {
            return None;
        };
        if executable.inherited_fd.is_some() {
            return None;
        }
        Some(Self {
            plugin_id: registration.plugin_id.clone(),
            artifact: registration.artifact.clone(),
            path: executable.path.clone(),
            args: executable.args.clone(),
            env: executable.env.clone(),
            cwd: executable.cwd.clone(),
            startup_timeout: registration.startup_timeout,
            shutdown_timeout: registration.shutdown_timeout,
        })
    }

    pub(super) fn in_executor(&self, path: &std::path::Path) -> Registration {
        let mut spec = self.clone();
        spec.args.splice(
            0..0,
            [
                OsString::from("executor"),
                OsString::from(&self.plugin_id),
                OsString::from(&self.artifact),
                self.path.clone().into_os_string(),
            ],
        );
        spec.path = path.to_owned();
        spec.startup_timeout = self.startup_timeout.saturating_add(Duration::from_secs(5));
        spec.shutdown_timeout = self.shutdown_timeout.saturating_add(Duration::from_secs(2));
        spec.to_registration()
    }

    pub(super) fn to_registration(&self) -> Registration {
        let mut executable = Executable::new(&self.path);
        executable.args.clone_from(&self.args);
        executable.env.clone_from(&self.env);
        executable.cwd.clone_from(&self.cwd);
        Registration {
            plugin_id: self.plugin_id.clone(),
            artifact: self.artifact.clone(),
            endpoint: Endpoint::Executable(executable),
            startup_timeout: self.startup_timeout,
            shutdown_timeout: self.shutdown_timeout,
        }
    }
}

pub(crate) type RespawnResult =
    std::result::Result<(PluginHandle, Option<Arc<capture::CaptureAccountPolicy>>), Error>;

/// Inspect an executable registration's environment keys to determine whether
/// the plugin uses the host's shared remux/scratch volume.
/// Never inspects or logs environment values.
pub(crate) fn registration_uses_scratch(registration: &Registration) -> bool {
    let Endpoint::Executable(executable) = &registration.endpoint else {
        return false;
    };
    executable.env.keys().any(|key| {
        let key = key.to_string_lossy();
        key.eq_ignore_ascii_case("WEFT_MEDIA_REMUX_WORKER")
            || key.to_ascii_uppercase().contains("SCRATCH")
            || key.to_ascii_uppercase().contains("REMUX_ROOT")
    })
}

#[derive(Clone)]
pub(crate) struct RegisteredPlugin {
    pub(crate) handle: PluginHandle,
    pub(crate) restart_spec: Option<RestartSpec>,
    pub(crate) uses_scratch: bool,
    pub(crate) restart_count: u32,
    pub(crate) recent_restarts_ms: VecDeque<i64>,
    /// Authoritative sticky failure from reaping or a failed replacement handshake.
    /// Takes precedence over an older handle's failure once set.
    pub(crate) quarantine_failure: Option<weft_plugin_host::Error>,
    pub(crate) last_failure_label: Option<String>,
    pub(crate) detached_from_host: bool,
    /// Per-plugin lock serializing remove/register without blocking other plugins
    /// or `ListPlugins`.
    pub(crate) per_plugin_lock: Arc<tokio::sync::Mutex<()>>,
    /// Owned respawn transition shared across concurrent callers so caller
    /// cancellation never leaves `Host` and `Management` out of sync.
    pub(crate) active_respawn: Option<Owned<RespawnResult>>,
    pub(crate) browser_credentials: Option<ValidatedDeclaration>,
    pub(crate) capture_account_policy: Option<Arc<capture::CaptureAccountPolicy>>,
    pub(crate) metadata: ProviderManifestMetadata,
}

pub(crate) type RegisteredPlugins = Arc<tokio::sync::Mutex<PluginTable>>;

#[derive(Default)]
pub(crate) struct PluginTable {
    // Keep selection evidence under the existing admission fence, even if
    // a release could not be loaded. Scheduler code may hold the SQL gate.
    pub(super) catalogued: std::collections::BTreeSet<(String, String)>,
    pub(super) executors: BTreeMap<String, PluginRegistry>,
    pub(super) current: BTreeMap<String, RegisteredPlugin>,
    pub(super) retained: BTreeMap<(String, String), RegisteredPlugin>,
}

impl PluginTable {
    pub(super) fn view_conflict(&self, id: &str, view: &ProviderViewSpec) -> bool {
        self.current
            .values()
            .chain(self.retained.values())
            .any(|p| {
                p.handle.manifest().plugin_id != id
                    && p.metadata
                        .view
                        .as_ref()
                        .is_some_and(|existing| existing.id == view.id)
            })
    }

    pub(super) fn version(&self, id: &str, artifact: &str) -> Option<&RegisteredPlugin> {
        self.current
            .get(id)
            .filter(|p| p.handle.manifest().artifact == artifact)
            .or_else(|| self.retained.get(&(id.to_owned(), artifact.to_owned())))
    }

    fn version_mut(&mut self, id: &str, artifact: &str) -> Option<&mut RegisteredPlugin> {
        self.current
            .get_mut(id)
            .filter(|p| p.handle.manifest().artifact == artifact)
            .or_else(|| self.retained.get_mut(&(id.to_owned(), artifact.to_owned())))
    }
}

fn is_identity_error(error: &weft_plugin_host::Error) -> bool {
    use weft_plugin_host::Error as E;
    match error {
        E::Identity => true,
        E::Cleanup(inner) => is_identity_error(inner),
        E::CallCleanup { cause, cleanup } => is_identity_error(cause) || is_identity_error(cleanup),
        E::CallObservation { cause, observation } => {
            is_identity_error(cause) || is_identity_error(observation)
        }
        _ => false,
    }
}

fn is_closed_error(error: &weft_plugin_host::Error) -> bool {
    use weft_plugin_host::Error as E;
    match error {
        E::Closed => true,
        E::Cleanup(inner) => is_closed_error(inner),
        E::CallCleanup { cause, cleanup } => is_closed_error(cause) || is_closed_error(cleanup),
        E::CallObservation { cause, observation } => {
            is_closed_error(cause) || is_closed_error(observation)
        }
        _ => false,
    }
}

/// Protocol violations (including unmarked wire `DataLoss`/`ResourceExhausted`,
/// even inside `CallCleanup`) and identity mismatches must never auto-respawn.
pub(crate) fn is_protocol_error(error: &weft_plugin_host::Error) -> bool {
    error.is_protocol() || is_identity_error(error)
}

/// Only non-protocol, non-closed process crashes or cleanup timeouts may auto-respawn.
pub(crate) fn is_respawnable_failure(error: &weft_plugin_host::Error) -> bool {
    use weft_plugin_host::Error as E;
    if is_protocol_error(error) || is_closed_error(error) {
        return false;
    }
    matches!(
        error,
        E::Crashed(_)
            | E::Cleanup(_)
            | E::CallCleanup { .. }
            | E::CallObservation { .. }
            | E::Timeout
            | E::Io(_)
            | E::WorkerStopped
    )
}

type ExecutorLoader = Arc<dyn Fn(&str) -> Result<PathBuf> + Send + Sync>;

#[derive(Clone)]
pub(crate) struct PluginRegistry {
    executor: Option<(String, ExecutorLoader)>,
    pub(crate) plugins: RegisteredPlugins,
    pub(super) host: Arc<Host>,
    observer: Arc<dyn PluginObserver>,
    logging: Arc<Logging>,
    diagnostics: crate::error::ProviderDiagnostics,
    clock: Arc<dyn Fn() -> i64 + Send + Sync>,
    stop: CancellationToken,
}

impl PluginRegistry {
    pub(crate) fn new(
        host: Arc<Host>,
        logging: Arc<Logging>,
        diagnostics: crate::error::ProviderDiagnostics,
        clock: Arc<dyn Fn() -> i64 + Send + Sync>,
        stop: CancellationToken,
    ) -> Self {
        Self::with_observer(
            host,
            Arc::new(DefaultPluginObserver),
            logging,
            diagnostics,
            clock,
            stop,
        )
    }

    pub(crate) fn with_observer(
        host: Arc<Host>,
        observer: Arc<dyn PluginObserver>,
        logging: Arc<Logging>,
        diagnostics: crate::error::ProviderDiagnostics,
        clock: Arc<dyn Fn() -> i64 + Send + Sync>,
        stop: CancellationToken,
    ) -> Self {
        Self {
            executor: None,
            plugins: Default::default(),
            host,
            observer,
            logging,
            diagnostics,
            clock,
            stop,
        }
    }

    pub(super) fn group(&self, version: &str, loader: ExecutorLoader) -> Self {
        Self {
            executor: Some((version.to_owned(), loader)),
            plugins: Default::default(),
            ..self.clone()
        }
    }

    pub(super) async fn for_run(&self, version: &str) -> Result<Self> {
        if version == store::BUILTIN {
            return Ok(self.clone());
        }
        self.plugins
            .lock()
            .await
            .executors
            .get(version)
            .cloned()
            .ok_or(Error::Conflict)
    }

    pub(super) async fn launch_reserved(
        &self,
        reg: Registration,
        reservation: &mut weft_plugin_host::ProcessReservation,
    ) -> std::result::Result<PluginHandle, weft_plugin_host::Error> {
        match &self.executor {
            None => reservation.register_version(reg).await,
            Some((version, _)) => reservation.register_executor(version, reg).await,
        }
    }

    pub(super) async fn launch(
        &self,
        reg: Registration,
    ) -> std::result::Result<PluginHandle, weft_plugin_host::Error> {
        match &self.executor {
            None => self.host.register_version(reg).await,
            Some((version, _)) => self.host.register_executor(version, reg).await,
        }
    }

    pub(super) async fn unload(
        &self,
        id: &str,
        artifact: &str,
    ) -> std::result::Result<weft_plugin_host::ExitReport, weft_plugin_host::Error> {
        match &self.executor {
            None => self.host.remove_version(id, artifact).await,
            Some((version, _)) => self.host.remove_executor(version, id, artifact).await,
        }
    }

    pub(crate) fn wire(&self, plugin: &RegisteredPlugin) -> Plugin {
        let m = plugin.handle.manifest();
        let health = self.observer.health(&plugin.handle);
        let stopped =
            health.stopped || plugin.detached_from_host || plugin.quarantine_failure.is_some();
        let healthy = !stopped;
        let quarantined = stopped;
        let effective_failure = plugin
            .quarantine_failure
            .as_ref()
            .or(health.failure.as_ref());
        let last_failure_label = effective_failure
            .map(|error| crate::error::plugin_failure_label(error, &m.plugin_id, &self.diagnostics))
            .or_else(|| plugin.last_failure_label.clone());
        let cache_stats = self
            .observer
            .cache_stats(&plugin.handle)
            .map(CacheStats::from)
            .into();
        Plugin {
            plugin_id: m.plugin_id.clone(),
            artifact: m.artifact.clone(),
            instance_id: m.instance_id.clone(),
            capabilities: m.capabilities.clone(),
            metadata: m.metadata.clone(),
            healthy,
            quarantined,
            restart_count: plugin.restart_count,
            last_failure_label,
            cache_stats,
            ..Default::default()
        }
    }

    pub(crate) async fn list(&self) -> Plugins {
        let plugins = self.plugins.lock().await;
        Plugins {
            plugins: plugins
                .current
                .values()
                .map(|plugin| self.wire(plugin))
                .collect(),
            ..Default::default()
        }
    }

    /// Wait for any in-flight owned respawn transitions during Management close so
    /// `Host::close` never races a background respawn registration.
    pub(crate) async fn drain_respawns(&self) -> Result<()> {
        let active: Vec<Owned<RespawnResult>> = {
            let plugins = self.plugins.lock().await;
            plugins
                .current
                .values()
                .chain(plugins.retained.values())
                .filter_map(|p| p.active_respawn.clone())
                .collect()
        };
        let mut result = Ok(());
        for respawn in active {
            if let Err(error) = respawn.wait().await
                && !matches!(error, Error::Closed)
            {
                result = Error::combine(result, Err(error));
            }
        }
        result
    }

    /// Remove a plugin safely without racing an in-flight per-plugin respawn.
    pub(crate) async fn remove(&self, id: &str) -> Result<()> {
        let per_plugin_lock = {
            let plugins = self.plugins.lock().await;
            plugins
                .current
                .get(id)
                .map(|p| p.per_plugin_lock.clone())
                .ok_or(Error::NotFound)?
        };
        let _plugin_guard = per_plugin_lock.lock().await;
        let detached = {
            let plugins = self.plugins.lock().await;
            let Some(existing) = plugins.current.get(id) else {
                return Err(Error::NotFound);
            };
            existing.detached_from_host
        };
        let result = if detached {
            Ok(())
        } else {
            self.host.remove(id).await.map(|_| ()).map_err(Error::from)
        };
        self.plugins.lock().await.current.remove(id);
        self.diagnostics.unregister(id);
        result
    }

    pub(crate) async fn plugin_uses_scratch(&self, id: &str, artifact: &str) -> bool {
        self.plugins
            .lock()
            .await
            .version(id, artifact)
            .is_some_and(|registered| registered.uses_scratch)
    }

    pub(crate) async fn ensure_healthy_plugin(&self, id: &str) -> Result<PluginHandle> {
        let (handle, _) = self.resolve(id, None).await?;
        Ok(handle)
    }

    pub(super) async fn pinned(&self, id: &str, artifact: &str) -> Result<PluginHandle> {
        self.resolve(id, Some(artifact))
            .await
            .map(|(handle, _)| handle)
    }

    /// Look up a registered plugin and, if it is stopped with an eligible
    /// non-protocol failure, launch or join a per-plugin owned bounded respawn
    /// without holding the registry-wide mutex across `Host::remove`/`Host::register`.
    pub(super) async fn resolve(&self, id: &str, artifact: Option<&str>) -> RespawnResult {
        let respawn = {
            let mut plugins = self.plugins.lock().await;
            if self.stop.is_cancelled() {
                return Err(Error::Closed);
            }
            let registered = match artifact {
                Some(artifact) => plugins.version_mut(id, artifact),
                None => plugins.current.get_mut(id),
            }
            .ok_or(Error::NotFound)?;
            if let Some(in_flight) = registered.active_respawn.as_ref()
                && in_flight.completed().is_none()
            {
                in_flight.clone()
            } else {
                let health = self.observer.health(&registered.handle);
                let stopped = health.stopped
                    || registered.detached_from_host
                    || registered.quarantine_failure.is_some();
                if !stopped {
                    return Ok((
                        registered.handle.clone(),
                        registered.capture_account_policy.clone(),
                    ));
                }

                let failure = registered
                    .quarantine_failure
                    .clone()
                    .or(health.failure)
                    .unwrap_or(weft_plugin_host::Error::Closed);
                let label = crate::error::plugin_failure_label(&failure, id, &self.diagnostics);
                registered.last_failure_label = Some(label);

                if !is_respawnable_failure(&failure) {
                    registered.quarantine_failure = Some(failure.clone());
                    return Err(Error::Plugin(failure));
                }
                if registered.restart_spec.is_none() {
                    return Err(Error::Plugin(failure));
                }

                // Spawn an owned task so dropping/cancelling the caller future cannot
                // leave `Host` and `Management` out of sync mid-respawn.
                let registry = self.clone();
                let plugin_id = id.to_owned();
                let artifact = registered.handle.manifest().artifact.clone();
                let per_plugin_lock = registered.per_plugin_lock.clone();
                let task = tokio::spawn(async move {
                    registry
                        .respawn_owned(plugin_id, artifact, per_plugin_lock)
                        .await
                });
                let owned = Owned::observe(
                    async move {
                        match task.await {
                            Ok(result) => result,
                            Err(error) => Err(Error::Worker(Arc::new(error))),
                        }
                    },
                    || Err(Error::WorkerLost),
                );
                registered.active_respawn = Some(owned.clone());
                owned
            }
        };
        respawn.wait().await
    }

    async fn respawn_owned(
        self,
        id: String,
        artifact: String,
        per_plugin_lock: Arc<tokio::sync::Mutex<()>>,
    ) -> RespawnResult {
        let _plugin_guard = per_plugin_lock.lock().await;
        let result = self.respawn_locked(&id, &artifact).await;
        if let Some(registered) = self.plugins.lock().await.version_mut(&id, &artifact) {
            registered.active_respawn = None;
        }
        result
    }

    async fn quarantine_identity(&self, id: &str, artifact: &str) -> Error {
        if let Some(registered) = self.plugins.lock().await.version_mut(id, artifact) {
            registered.detached_from_host = true;
            registered.quarantine_failure = Some(weft_plugin_host::Error::Identity);
            registered.last_failure_label = Some("plugin.identity".into());
        }
        Error::Plugin(weft_plugin_host::Error::Identity)
    }

    async fn respawn_locked(&self, id: &str, artifact: &str) -> RespawnResult {
        let (old_handle, detached_from_host, mut spec, mut authoritative_failure) = {
            let mut plugins = self.plugins.lock().await;
            if self.stop.is_cancelled() {
                return Err(Error::Closed);
            }
            let registered = plugins.version_mut(id, artifact).ok_or(Error::NotFound)?;
            let health = self.observer.health(&registered.handle);
            let stopped = health.stopped
                || registered.detached_from_host
                || registered.quarantine_failure.is_some();
            if !stopped {
                return Ok((
                    registered.handle.clone(),
                    registered.capture_account_policy.clone(),
                ));
            }
            let failure = registered
                .quarantine_failure
                .clone()
                .or(health.failure)
                .unwrap_or(weft_plugin_host::Error::Closed);
            registered.last_failure_label = Some(crate::error::plugin_failure_label(
                &failure,
                id,
                &self.diagnostics,
            ));
            if !is_respawnable_failure(&failure) {
                registered.quarantine_failure = Some(failure.clone());
                return Err(Error::Plugin(failure));
            }
            let Some(spec) = registered.restart_spec.clone() else {
                return Err(Error::Plugin(failure));
            };
            (
                registered.handle.clone(),
                registered.detached_from_host,
                spec,
                failure,
            )
        };

        let old_instance_id = old_handle.manifest().instance_id.clone();

        // Step 1: Reap the stopped runtime WITHOUT holding `self.plugins`, then recheck
        // the authoritative drained failure (a late protocol violation can supersede an
        // earlier crash during `Host::remove` drain).
        if !detached_from_host {
            let remove_result = self.unload(id, artifact).await;
            let post_drain_failure = self.observer.health(&old_handle).failure;
            let non_respawnable = match &remove_result {
                Err(error) if !is_respawnable_failure(error) => Some(error.clone()),
                _ => post_drain_failure
                    .as_ref()
                    .filter(|error| !is_respawnable_failure(error))
                    .cloned(),
            };
            if let Some(error) = non_respawnable {
                let mut plugins = self.plugins.lock().await;
                if let Some(registered) = plugins.version_mut(id, artifact) {
                    registered.detached_from_host = true;
                    registered.quarantine_failure = Some(error.clone());
                    registered.last_failure_label = Some(crate::error::plugin_failure_label(
                        &error,
                        id,
                        &self.diagnostics,
                    ));
                }
                return Err(Error::Plugin(error));
            }
            if let Some(post) = post_drain_failure {
                authoritative_failure = post;
            } else if let Err(error) = remove_result {
                authoritative_failure = error;
            }
            let mut plugins = self.plugins.lock().await;
            if let Some(registered) = plugins.version_mut(id, artifact) {
                registered.detached_from_host = true;
                registered.last_failure_label = Some(crate::error::plugin_failure_label(
                    &authoritative_failure,
                    id,
                    &self.diagnostics,
                ));
            } else {
                return Err(Error::NotFound);
            }
        }

        if self.stop.is_cancelled() {
            return Err(Error::Closed);
        }

        // A cached path is not proof that the pinned executor is still sealed.
        if let Some((version, loader)) = self.executor.clone() {
            let Ok(Ok(path)) = tokio::task::spawn_blocking(move || loader(&version)).await else {
                return Err(self.quarantine_identity(id, artifact).await);
            };
            spec.path = path;
            if self.stop.is_cancelled() {
                return Err(Error::Closed);
            }
        }

        // Step 2: Sample `now_ms` right BEFORE launching the replacement so a delayed
        // reap/wait can never record an already-expired timestamp and exceed 3 launches/5m.
        let mut reservation = {
            let mut plugins = self.plugins.lock().await;
            let registered = plugins.version_mut(id, artifact).ok_or(Error::NotFound)?;
            let spawn_now_ms = (self.clock)();
            registered
                .recent_restarts_ms
                .retain(|&ts| spawn_now_ms.saturating_sub(ts) < RESPAWN_WINDOW_MS);
            if registered.recent_restarts_ms.len() >= MAX_RESPAWNS_PER_WINDOW {
                tracing::dispatcher::with_default(&self.logging.dispatch(), || {
                    tracing::warn!(
                        target: "trove::management",
                        provider_id = %id,
                        restart_count = registered.restart_count,
                        diagnostic_label = "plugin.quarantined",
                        "plugin respawn budget exhausted"
                    );
                });
                return Err(Error::Plugin(authoritative_failure));
            }
            // Another update can claim the reaped slot. Leave the detached
            // generation retryable until we can actually start a replacement.
            let reservation = self.host.reserve_processes(1)?;
            registered.recent_restarts_ms.push_back(spawn_now_ms);
            reservation
        };

        // Step 3: Spawn replacement WITHOUT holding `self.plugins`.
        let mut new_handle = match self
            .launch_reserved(spec.to_registration(), &mut reservation)
            .await
        {
            Ok(handle) => handle,
            Err(error) => {
                // Retain the replacement handshake failure as authoritative quarantine state
                // so subsequent lookups do not re-classify the old crash and retry.
                let mut plugins = self.plugins.lock().await;
                if let Some(registered) = plugins.version_mut(id, artifact) {
                    registered.detached_from_host = true;
                    registered.quarantine_failure = Some(error.clone());
                    registered.last_failure_label = Some(crate::error::plugin_failure_label(
                        &error,
                        id,
                        &self.diagnostics,
                    ));
                }
                return Err(Error::Plugin(error));
            }
        };

        // Step 4: Validate manifest, view uniqueness, and shutdown state before committing.
        if let Err(error) = new_handle.inherit_borrows(&old_handle) {
            let _ = self.unload(id, artifact).await;
            return Err(Error::Plugin(error));
        }
        let new_manifest = new_handle.manifest();
        let parsed_metadata = ProviderManifestMetadata::parse(&new_manifest.metadata)
            .ok()
            .filter(|_| new_manifest.plugin_id == id && new_manifest.artifact == spec.artifact);

        let Some(metadata) = parsed_metadata else {
            let _ = self.unload(id, artifact).await;
            return Err(self.quarantine_identity(id, artifact).await);
        };

        if self.stop.is_cancelled() {
            let _ = self.unload(id, artifact).await;
            let mut plugins = self.plugins.lock().await;
            if let Some(registered) = plugins.version_mut(id, artifact) {
                registered.detached_from_host = true;
            }
            return Err(Error::Closed);
        }

        let mut plugins = self.plugins.lock().await;
        if let Some(view) = &metadata.view
            && plugins.view_conflict(id, view)
        {
            drop(plugins);
            let _ = self.unload(id, artifact).await;
            return Err(self.quarantine_identity(id, artifact).await);
        }

        let current = plugins
            .current
            .get(id)
            .is_some_and(|p| p.handle.manifest().artifact == artifact);
        let Some(registered) = plugins.version_mut(id, artifact) else {
            drop(plugins);
            let _ = self.unload(id, artifact).await;
            return Err(Error::NotFound);
        };

        let new_instance_id = new_manifest.instance_id.clone();
        if current {
            self.diagnostics.register(id, metadata.diagnostics.clone());
        }
        registered.handle = new_handle.clone();
        registered.detached_from_host = false;
        registered.quarantine_failure = None;
        registered.metadata = metadata;
        registered.restart_count = registered.restart_count.saturating_add(1);
        let restart_count = registered.restart_count;
        let policy = registered.capture_account_policy.clone();

        let safe_old = sanitize_instance_id_for_log(&old_instance_id);
        let safe_new = sanitize_instance_id_for_log(&new_instance_id);
        tracing::dispatcher::with_default(&self.logging.dispatch(), || {
            tracing::warn!(
                target: "trove::management",
                provider_id = %id,
                restart_count,
                old_instance_id = %safe_old,
                new_instance_id = %safe_new,
                diagnostic_label = "plugin.respawned",
                "plugin_respawned"
            );
        });

        Ok((new_handle, policy))
    }
}

#[cfg(test)]
mod respawn_capacity_tests;
#[cfg(test)]
mod respawn_tests;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sanitize_instance_id_preserves_canonical_uuid_and_hashes_non_uuid() {
        let canonical = uuid::Uuid::now_v7().to_string();
        assert_eq!(sanitize_instance_id_for_log(&canonical), canonical);

        let raw_secret = "custom-instance-token-https://private.invalid/secret";
        let sanitized = sanitize_instance_id_for_log(raw_secret);
        assert!(sanitized.starts_with("sha256:"));
        assert_eq!(sanitized.len(), "sha256:".len() + 64);
        assert!(!sanitized.contains("private.invalid"));
        assert!(!sanitized.contains("custom-instance"));
        // Deterministic hash for identical inputs.
        assert_eq!(sanitized, sanitize_instance_id_for_log(raw_secret));

        // Nil UUID and uppercase UUID are non-canonical and must be hashed too.
        let nil = "00000000-0000-0000-0000-000000000000";
        assert!(sanitize_instance_id_for_log(nil).starts_with("sha256:"));
        let upper = canonical.to_ascii_uppercase();
        assert!(sanitize_instance_id_for_log(&upper).starts_with("sha256:"));
    }

    #[test]
    fn wrapped_closed_and_protocol_errors_are_never_respawnable() {
        use weft_plugin_host::Error as E;

        // Direct and recursively wrapped Closed errors must NEVER auto-respawn.
        let closed_cases = [
            E::Closed,
            E::Cleanup(Arc::new(E::Closed)),
            E::CallCleanup {
                cause: Arc::new(E::Closed),
                cleanup: Arc::new(E::Timeout),
            },
            E::CallCleanup {
                cause: Arc::new(E::Timeout),
                cleanup: Arc::new(E::Closed),
            },
            E::CallObservation {
                cause: Arc::new(E::Closed),
                observation: Arc::new(E::Timeout),
            },
            E::CallObservation {
                cause: Arc::new(E::Timeout),
                observation: Arc::new(E::Cleanup(Arc::new(E::Closed))),
            },
        ];
        for err in &closed_cases {
            assert!(
                !is_respawnable_failure(err),
                "wrapped Closed error must not respawn: {err:?}"
            );
        }

        // Unmarked wire DataLoss / ResourceExhausted (even inside CallCleanup) must NEVER respawn.
        let unmarked_data_loss = E::Rpc(Arc::new(connectrpc::ConnectError::data_loss(
            "malformed frame",
        )));
        assert!(!is_respawnable_failure(&unmarked_data_loss));
        assert!(!is_respawnable_failure(&E::CallCleanup {
            cause: Arc::new(unmarked_data_loss),
            cleanup: Arc::new(E::Timeout),
        }));

        // Non-protocol, non-closed cleanup timeout IS respawnable.
        assert!(is_respawnable_failure(&E::Cleanup(Arc::new(E::Timeout))));
        assert!(is_respawnable_failure(&E::CallCleanup {
            cause: Arc::new(E::Timeout),
            cleanup: Arc::new(E::Timeout),
        }));
    }

    #[test]
    fn registration_uses_scratch_detects_remux_and_scratch_env_keys_case_insensitively() {
        let make_exec = |keys: &[&str]| {
            let mut executable = Executable::new("/bin/true");
            for key in keys {
                executable.env.insert((*key).into(), "opaque-value".into());
            }
            Registration {
                plugin_id: "fixture-provider".into(),
                artifact: "v1".into(),
                endpoint: Endpoint::Executable(executable),
                startup_timeout: Duration::from_secs(5),
                shutdown_timeout: Duration::from_secs(2),
            }
        };

        assert!(!registration_uses_scratch(&make_exec(&[])));
        assert!(!registration_uses_scratch(&make_exec(&[
            "RUST_LOG",
            "HTTP_PROXY",
            "CUSTOM_TOKEN"
        ])));
        assert!(registration_uses_scratch(&make_exec(&[
            "WEFT_MEDIA_REMUX_WORKER"
        ])));
        assert!(registration_uses_scratch(&make_exec(&[
            "weft_media_remux_worker"
        ])));
        assert!(registration_uses_scratch(&make_exec(&[
            "TROVE_NAS_SCRATCH_DIR"
        ])));
        assert!(registration_uses_scratch(&make_exec(&[
            "custom_scratch_path"
        ])));
        assert!(registration_uses_scratch(&make_exec(&[
            "PROVIDER_REMUX_ROOT"
        ])));
        assert!(registration_uses_scratch(&make_exec(&["remux_root_dir"])));

        let dev_sock = Registration {
            plugin_id: "dev-provider".into(),
            artifact: "v1".into(),
            endpoint: Endpoint::DevelopmentSocket(PathBuf::from("/tmp/dev.sock")),
            startup_timeout: Duration::from_secs(5),
            shutdown_timeout: Duration::from_secs(2),
        };
        assert!(!registration_uses_scratch(&dev_sock));
    }
}
