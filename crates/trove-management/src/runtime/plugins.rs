//! Plugin health visibility, bounded auto-respawn (R7), and `weft-plugin-host`
//! health & cache statistics integration.

use super::*;
use std::{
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

/// Injectable inspector so R7 respawn & O2-2 cache-stats plumbing are 100%
/// testable before W2-0 bumps the `weft` pin.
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

    fn to_registration(&self) -> Registration {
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

#[derive(Clone)]
pub(crate) struct RegisteredPlugin {
    pub(crate) handle: PluginHandle,
    pub(crate) restart_spec: Option<RestartSpec>,
    pub(crate) restart_count: u32,
    pub(crate) recent_restarts_ms: VecDeque<i64>,
    pub(crate) last_failure_label: Option<String>,
    pub(crate) detached_from_host: bool,
    pub(crate) browser_credentials: Option<ValidatedDeclaration>,
    pub(crate) capture_account_policy: Option<Arc<capture::CaptureAccountPolicy>>,
    pub(crate) metadata: ProviderManifestMetadata,
}

pub(crate) type RegisteredPlugins = Arc<tokio::sync::Mutex<BTreeMap<String, RegisteredPlugin>>>;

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

/// Protocol violations (including unmarked wire `DataLoss`/`ResourceExhausted`,
/// even inside `CallCleanup`) and identity mismatches must never auto-respawn.
pub(crate) fn is_protocol_error(error: &weft_plugin_host::Error) -> bool {
    error.is_protocol() || is_identity_error(error)
}

/// Only non-protocol process crashes or cleanup timeouts may auto-respawn.
pub(crate) fn is_respawnable_failure(error: &weft_plugin_host::Error) -> bool {
    use weft_plugin_host::Error as E;
    if is_protocol_error(error) {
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

#[derive(Clone)]
pub(crate) struct PluginRegistry {
    pub(crate) plugins: RegisteredPlugins,
    host: Arc<Host>,
    observer: Arc<dyn PluginObserver>,
    logging: Arc<Logging>,
    diagnostics: crate::error::ProviderDiagnostics,
    stop: CancellationToken,
}

impl PluginRegistry {
    pub(crate) fn new(
        host: Arc<Host>,
        logging: Arc<Logging>,
        diagnostics: crate::error::ProviderDiagnostics,
        stop: CancellationToken,
    ) -> Self {
        Self::with_observer(
            host,
            Arc::new(DefaultPluginObserver),
            logging,
            diagnostics,
            stop,
        )
    }

    pub(crate) fn with_observer(
        host: Arc<Host>,
        observer: Arc<dyn PluginObserver>,
        logging: Arc<Logging>,
        diagnostics: crate::error::ProviderDiagnostics,
        stop: CancellationToken,
    ) -> Self {
        Self {
            plugins: Default::default(),
            host,
            observer,
            logging,
            diagnostics,
            stop,
        }
    }

    pub(crate) fn wire(&self, plugin: &RegisteredPlugin) -> Plugin {
        let m = plugin.handle.manifest();
        let health = self.observer.health(&plugin.handle);
        let stopped = health.stopped || plugin.detached_from_host;
        let healthy = !stopped;
        let quarantined = stopped;
        let last_failure_label = health
            .failure
            .as_ref()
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
            plugins: plugins.values().map(|plugin| self.wire(plugin)).collect(),
            ..Default::default()
        }
    }

    pub(crate) async fn ensure_healthy_plugin(
        &self,
        id: &str,
        now_ms: i64,
    ) -> Result<PluginHandle> {
        let (handle, _) = self.ensure_healthy_plugin_with_policy(id, now_ms).await?;
        Ok(handle)
    }

    /// Look up a registered plugin and, if it is stopped with an eligible
    /// non-protocol failure, serialize a bounded automatic respawn under the
    /// plugins lock so concurrent callers never stampede.
    pub(crate) async fn ensure_healthy_plugin_with_policy(
        &self,
        id: &str,
        now_ms: i64,
    ) -> Result<(PluginHandle, Option<Arc<capture::CaptureAccountPolicy>>)> {
        let mut plugins = self.plugins.lock().await;
        if self.stop.is_cancelled() {
            return Err(Error::Closed);
        }
        let registered = plugins.get_mut(id).ok_or(Error::NotFound)?;
        let health = self.observer.health(&registered.handle);
        if !health.stopped {
            return Ok((
                registered.handle.clone(),
                registered.capture_account_policy.clone(),
            ));
        }

        let failure = health.failure.unwrap_or(weft_plugin_host::Error::Closed);
        let label = crate::error::plugin_failure_label(&failure, id, &self.diagnostics);
        registered.last_failure_label = Some(label.clone());

        if !is_respawnable_failure(&failure) {
            return Err(Error::Plugin(failure));
        }
        let Some(spec) = registered.restart_spec.clone() else {
            return Err(Error::Plugin(failure));
        };

        // Prune restart timestamps older than the rolling 5-minute window.
        registered
            .recent_restarts_ms
            .retain(|&ts| now_ms.saturating_sub(ts) < RESPAWN_WINDOW_MS);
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
            return Err(Error::Plugin(failure));
        }

        let old_instance_id = registered.handle.manifest().instance_id.clone();
        // Host::remove tears down and unregisters the stopped runtime; an error
        // from wait() on the already-crashed instance is expected here.
        if !registered.detached_from_host {
            let _ = self.host.remove(id).await;
            registered.detached_from_host = true;
        }
        if self.stop.is_cancelled() {
            return Err(Error::Closed);
        }

        let new_handle = match self.host.register(spec.to_registration()).await {
            Ok(handle) => handle,
            Err(error) => {
                registered.recent_restarts_ms.push_back(now_ms);
                registered.last_failure_label = Some(crate::error::plugin_failure_label(
                    &error,
                    id,
                    &self.diagnostics,
                ));
                return Err(Error::Plugin(error));
            }
        };

        let new_manifest = new_handle.manifest();
        let metadata = match ProviderManifestMetadata::parse(&new_manifest.metadata) {
            Ok(metadata)
                if new_manifest.plugin_id == id && new_manifest.artifact == spec.artifact =>
            {
                metadata
            }
            _ => {
                let _ = self.host.remove(id).await;
                registered.detached_from_host = true;
                registered.recent_restarts_ms.push_back(now_ms);
                registered.last_failure_label = Some("plugin.identity".into());
                return Err(Error::Plugin(weft_plugin_host::Error::Identity));
            }
        };

        let new_instance_id = new_manifest.instance_id.clone();
        self.diagnostics.register(id, metadata.diagnostics.clone());
        registered.handle = new_handle.clone();
        registered.detached_from_host = false;
        registered.metadata = metadata;
        registered.restart_count = registered.restart_count.saturating_add(1);
        registered.recent_restarts_ms.push_back(now_ms);
        let restart_count = registered.restart_count;
        let policy = registered.capture_account_policy.clone();

        tracing::dispatcher::with_default(&self.logging.dispatch(), || {
            tracing::warn!(
                target: "trove::management",
                provider_id = %id,
                restart_count,
                old_instance_id = %old_instance_id,
                new_instance_id = %new_instance_id,
                diagnostic_label = "plugin.respawned",
                "plugin_respawned"
            );
        });

        Ok((new_handle, policy))
    }
}
