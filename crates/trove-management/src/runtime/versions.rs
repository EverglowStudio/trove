//! Release selection is durable before it becomes observable. The registry
//! owns processes and retained handles, the deployment tool owns immutable files.
use super::*;
use futures::StreamExt;
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeSet,
    fs::{self, File, OpenOptions},
    io::Write,
    os::unix::fs::OpenOptionsExt,
    path::{Path, PathBuf},
};

mod discovery_stats;
mod executors;
mod residency;
mod source;
pub use discovery_stats::{DiscoverySourceStats, DiscoveryStats, DiscoveryStatsRow};
pub use executors::{ExecutorVersion, ExecutorVersions};
pub(super) use residency::Residency;
use weft_plugin_host::ProcessReservation;

pub type PluginInput = (Registration, Option<Declaration>);
type Key = (String, String);

#[cfg(test)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum VersionCommitHookPoint {
    BeforeVerify,
    AfterWrite,
}

/// Disaggregated cold-start and activation phase timings emitted by plugin
/// restoration and owner activation.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StartupTimings {
    pub artifact_verify_ms: u64,
    pub binding_recover_ms: u64,
    pub ready_ms: u64,
    pub current_plugins: u64,
    pub stored_versions: u64,
    pub recovery_bindings: u64,
    pub resident_slots: u64,
}

/// Process classes are disjoint. Replicas are a subset, not extra slots.
#[derive(Default, Serialize, Deserialize)]
pub struct PluginCapacity {
    pub limit: u64,
    pub resident: u64,
    pub starting: u64,
    pub exiting: u64,
    pub reserved: u64,
    pub executor_replicas: u64,
    pub stored_only: u64,
    pub reclaimable: u64,
    pub processes_per_update: u64,
}

#[derive(Serialize, Deserialize)]
pub struct PluginVersions {
    pub capacity: PluginCapacity,
    pub versions: Vec<PluginVersion>,
    pub retired: String,
}

#[derive(Serialize, Deserialize)]
pub struct PluginVersion {
    pub plugin_id: String,
    pub artifact: String,
    pub release: String,
    pub current: bool,
    pub healthy: bool,
    pub state: String,
    pub replicas: u64,
    pub active: u64,
    pub pending: u64,
    pub oldest_ms: Option<i64>,
    pub blockers: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PluginVersionIndexEntry {
    pub plugin_id: String,
    pub artifact: String,
    pub release: String,
    pub current: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PluginVersionIndex {
    pub executor: String,
    pub executors: BTreeSet<String>,
    pub entries: Vec<PluginVersionIndexEntry>,
}

impl PluginVersionIndex {
    /// Read and validate `plugin-versions.json` using `trove-management`'s
    /// authoritative index schema.
    pub fn read_file(path: &Path) -> Result<Self> {
        let bytes = fs::read(path)?;
        let index: Index = serde_json::from_slice(&bytes).map_err(|_| invalid())?;
        index.validate()?;
        Ok(Self {
            executor: index.executor,
            executors: index.executors,
            entries: index
                .entries
                .into_iter()
                .map(|entry| PluginVersionIndexEntry {
                    plugin_id: entry.key.0,
                    artifact: entry.key.1,
                    release: entry.release,
                    current: entry.current,
                })
                .collect(),
        })
    }

    /// Look up the sealed release name for `(plugin_id, artifact)`, returning
    /// `None` for base/unversioned entries or missing keys.
    pub fn release_for(&self, plugin_id: &str, artifact: &str) -> Option<&str> {
        self.entries
            .iter()
            .find(|entry| entry.plugin_id == plugin_id && entry.artifact == artifact)
            .map(|entry| entry.release.as_str())
            .filter(|release| !release.is_empty())
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Entry {
    key: Key,
    release: String,
    current: bool,
}

#[derive(Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Index {
    executor: String,
    executors: BTreeSet<String>,
    entries: Vec<Entry>,
    // Never allow a new executable to impersonate an earlier durable binding.
    retired: Vec<Entry>,
}

pub(super) struct Catalog {
    load_executor: executors::Loader,
    executor_paths: Arc<Mutex<BTreeMap<String, executors::CachedExecutorPath>>>,
    sources: source::Sources,
    unavailable: BTreeMap<Key, &'static str>,
    idle: BTreeMap<(String, Key), tokio::time::Instant>,
    exiting: BTreeMap<(String, Key), PluginHandle>,
    path: PathBuf,
    index: Index,
}

fn invalid() -> Error {
    Error::Invalid("invalid plugin deployment")
}

fn key(registration: &Registration) -> Key {
    (
        registration.plugin_id.clone(),
        registration.artifact.clone(),
    )
}

impl Index {
    fn defaults(&self) -> BTreeMap<String, String> {
        self.entries
            .iter()
            .filter(|e| e.current)
            .map(|e| e.key.clone())
            .collect()
    }

    fn selection(&self, table: &plugins::PluginTable) -> store::ExecutionDefaults {
        store::ExecutionDefaults {
            plugins: self.defaults(),
            executor: (self.executor == store::BUILTIN
                || table.executors.contains_key(&self.executor))
            .then(|| self.executor.clone()),
        }
    }

    fn validate(&self) -> Result<()> {
        if !self.executors.contains(store::BUILTIN)
            || !self.executors.contains(&self.executor)
            || self
                .executors
                .iter()
                .any(|v| v != store::BUILTIN && !executors::valid_digest(v))
        {
            return Err(invalid());
        }
        let defaults = self.defaults();
        let mut seen = BTreeSet::new();
        let mut releases = BTreeSet::new();
        if defaults.len() > 64
            || self.entries.iter().any(|e| {
                !seen.insert(&e.key)
                    || self.retired.iter().any(|old| {
                        old.key == e.key || !old.release.is_empty() && old.release == e.release
                    })
                    || !e.release.is_empty() && !releases.insert(&e.release)
                    || defaults
                        .get(&e.key.0)
                        .is_none_or(|a| (a == &e.key.1) != e.current)
            })
        {
            return Err(invalid());
        }
        Ok(())
    }

    fn read(path: &Path, initial: &BTreeMap<Key, source::Base>) -> Result<Self> {
        let value = match fs::read(path) {
            Ok(bytes) => serde_json::from_slice(&bytes).map_err(|_| invalid())?,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Self {
                executor: store::BUILTIN.into(),
                executors: BTreeSet::from([store::BUILTIN.into()]),
                entries: initial
                    .keys()
                    .map(|key| Entry {
                        key: key.clone(),
                        release: String::new(),
                        current: true,
                    })
                    .collect(),
                ..Self::default()
            },
            Err(e) => return Err(e.into()),
        };
        value.validate()?;
        Ok(value)
    }

    fn write(&self, path: &Path) -> Result<()> {
        self.validate()?;
        let root = path.parent().ok_or_else(invalid)?;
        let temp = root.join(format!(".plugins-{}", uuid::Uuid::now_v7()));
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&temp)?;
        let result = (|| -> Result<()> {
            file.write_all(&serde_json::to_vec(self).map_err(|_| invalid())?)?;
            file.sync_all()?;
            fs::rename(&temp, path)?;
            Ok(())
        })();
        if result.is_err() {
            let _ = fs::remove_file(temp);
        }
        result
    }
}

fn validate_view(table: &plugins::PluginTable, candidate: &RegisteredPlugin) -> Result<()> {
    let id = &candidate.handle.manifest().plugin_id;
    if candidate.handle.is_stopped()
        || candidate.quarantine_failure.is_some()
        || candidate.detached_from_host
    {
        return Err(Error::Plugin(weft_plugin_host::Error::Closed));
    }
    if let Some(view) = &candidate.metadata.view
        && table.view_conflict(id, view)
    {
        return Err(Error::Conflict);
    }
    Ok(())
}

impl Management {
    async fn launch_in(
        &self,
        registry: &PluginRegistry,
        (registration, declaration): PluginInput,
        reservation: Option<&mut ProcessReservation>,
    ) -> Result<RegisteredPlugin> {
        let (id, artifact) = key(&registration);
        let (browser_credentials, capture_account_policy) =
            validate_declaration(declaration, &id, &artifact)?;
        let restart_spec = RestartSpec::from_registration(&registration);
        let uses_scratch = plugins::registration_uses_scratch(&registration);
        let handle = match reservation {
            Some(slots) => registry.launch_reserved(registration, slots).await?,
            None => registry.launch(registration).await?,
        };
        let metadata = ProviderManifestMetadata::parse(&handle.manifest().metadata);
        if self.stop.is_cancelled() || metadata.is_err() || handle.is_stopped() {
            let _ = registry.unload(&id, &artifact).await;
            return Err(invalid());
        }
        Ok(RegisteredPlugin {
            handle,
            restart_spec,
            uses_scratch,
            browser_credentials,
            capture_account_policy,
            metadata: metadata.map_err(|_| invalid())?,
            restart_count: 0,
            recent_restarts_ms: Default::default(),
            quarantine_failure: None,
            last_failure_label: None,
            detached_from_host: false,
            per_plugin_lock: Default::default(),
            active_respawn: None,
        })
    }

    /// Restore every pinned generation before dispatching any recovered intent.
    pub async fn restore_plugin_versions(
        &self,
        path: PathBuf,
        base: Vec<PluginInput>,
        load: impl Fn(&str) -> Result<PluginInput> + Send + Sync + 'static,
    ) -> Result<()> {
        self.restore_nas_plugin_versions(path, base, load, |_| Err(invalid()))
            .await
    }

    pub async fn restore_nas_plugin_versions(
        &self,
        path: PathBuf,
        base: Vec<PluginInput>,
        load: impl Fn(&str) -> Result<PluginInput> + Send + Sync + 'static,
        load_executor: impl Fn(&str) -> Result<PathBuf> + Send + Sync + 'static,
    ) -> Result<()> {
        let total_started = std::time::Instant::now();
        let _work = if self.is_owner_active() {
            self.admit_work()?
        } else {
            self.continue_work()?
        };
        let mut guard = self.registration_lock.lock().await;
        if guard.is_some() || !self.plugins.lock().await.current.is_empty() {
            return Err(Error::Conflict);
        }
        let verify_started = std::time::Instant::now();
        let usage = self.plugin_usage().await?;
        let mut catalog = tokio::task::spawn_blocking(move || {
            let sources = source::Sources::new(base, load)?;
            let index = Index::read(&path, &sources.base)?;
            if sources.base.keys().any(|key| {
                !index
                    .entries
                    .iter()
                    .chain(&index.retired)
                    .any(|entry| &entry.key == key && entry.release.is_empty())
            }) {
                return Err(invalid());
            }
            Ok::<_, Error>(Catalog {
                path,
                index,
                sources,
                unavailable: Default::default(),
                idle: Default::default(),
                exiting: Default::default(),
                load_executor: Arc::new(load_executor),
                executor_paths: Arc::new(Mutex::new(BTreeMap::new())),
            })
        })
        .await??;
        let mut table = plugins::PluginTable::default();
        // Pass 1: launch current default plugins in parallel.
        let current_entries = catalog
            .index
            .entries
            .iter()
            .filter(|entry| entry.current)
            .cloned()
            .collect::<Vec<_>>();
        {
            let sources = &catalog.sources;
            let tasks: Vec<_> = current_entries
                .into_iter()
                .map(|entry| async move {
                    let result = async {
                        let input = sources.read(&entry).await?;
                        self.launch_in(&self.registry, input, None).await
                    }
                    .await;
                    (entry, result)
                })
                .collect();
            let mut launches = futures::stream::iter(tasks).buffer_unordered(8);
            while let Some((entry, result)) = launches.next().await {
                let plugin = result?;
                if let Err(error) = validate_view(&table, &plugin) {
                    let _ = self.registry.unload(&entry.key.0, &entry.key.1).await;
                    return Err(error);
                }
                table.current.insert(entry.key.0, plugin);
            }
        }
        self.restore_executors(&catalog, &mut table, &usage).await?;

        // Pass 2: verify pinned historical recovery bindings in parallel without
        // eagerly spawning idle old plugin processes. They remain `"stored"` in
        // `table.catalogued` and load on demand via `ensure_binding_generation`.
        let recovery_entries = catalog
            .index
            .entries
            .iter()
            .filter(|entry| !entry.current && usage.plugins.contains_key(&entry.key))
            .cloned()
            .collect::<Vec<_>>();
        let recovery_bindings = recovery_entries.len() as u64;
        {
            let sources = &catalog.sources;
            let tasks: Vec<_> = recovery_entries
                .into_iter()
                .map(|entry| async move {
                    let result = sources.verify_metadata(&entry).await;
                    (entry, result)
                })
                .collect();
            let mut checks = futures::stream::iter(tasks).buffer_unordered(8);
            while let Some((entry, result)) = checks.next().await {
                if let Err(error) = result {
                    catalog
                        .unavailable
                        .insert(entry.key, source::failure(&error));
                }
            }
        }

        for (id, plugin) in &table.current {
            self.diagnostics
                .register(id, plugin.metadata.diagnostics.clone());
        }
        self.restore_pinned_replicas(&catalog, &mut table, &usage)
            .await;
        let current_plugins = table.current.len() as u64;
        let stored_versions = catalog
            .index
            .entries
            .iter()
            .filter(|entry| !entry.current)
            .count() as u64;
        let mut resident_slots = (table.current.len() + table.retained.len()) as u64;
        for group in table.executors.values() {
            resident_slots += group.plugins.lock().await.retained.len() as u64;
        }
        let defaults = catalog.index.selection(&table);
        let ids: BTreeSet<String> = defaults.plugins.keys().cloned().collect();
        table.catalogued = catalog
            .index
            .entries
            .iter()
            .map(|e| e.key.clone())
            .collect();
        *self.store.plugin_defaults.write().await = Some(defaults);
        *self.plugins.lock().await = table;
        *guard = Some(catalog);
        let artifact_verify_ms = verify_started.elapsed().as_millis() as u64;
        self.residency.start(self);
        drop(guard);

        let mut binding_recover_ms = 0u64;
        if self.is_owner_active() {
            let recover_started = std::time::Instant::now();
            let _ = self
                .dispatch_restored(dispatch::Recovery::Restored(ids))
                .await?;
            binding_recover_ms = recover_started.elapsed().as_millis() as u64;
            self.wake_subscription_scheduler();
            self.store.notify_storage_changed().await?;
        }
        let ready_ms = total_started.elapsed().as_millis() as u64;
        let timings = StartupTimings {
            artifact_verify_ms,
            binding_recover_ms,
            ready_ms,
            current_plugins,
            stored_versions,
            recovery_bindings,
            resident_slots,
        };
        *self
            .startup_timings
            .lock()
            .expect("management startup timings") = Some(timings);
        tracing::info!(
            target: "trove::management",
            artifact_verify_ms = timings.artifact_verify_ms,
            binding_recover_ms = timings.binding_recover_ms,
            ready_ms = timings.ready_ms,
            current_plugins = timings.current_plugins,
            stored_versions = timings.stored_versions,
            recovery_bindings = timings.recovery_bindings,
            resident_slots = timings.resident_slots,
            "management plugin restoration complete"
        );
        Ok(())
    }

    pub async fn plugin_versions(&self) -> Result<PluginVersions> {
        let guard = self.registration_lock.lock().await;
        let catalog = guard.as_ref().ok_or_else(invalid)?;
        self.status_locked(catalog).await
    }

    pub async fn activate_plugin_version(
        self: &Arc<Self>,
        release: String,
        input: PluginInput,
    ) -> Result<PluginVersions> {
        let k = key(&input.0);
        self.change_version(k, Change::Activate(release, Box::new(input)))
            .await
    }

    pub async fn select_plugin_version(
        self: &Arc<Self>,
        id: String,
        artifact: String,
    ) -> Result<PluginVersions> {
        self.change_version((id, artifact), Change::Select).await
    }

    pub async fn retire_plugin_version(
        self: &Arc<Self>,
        id: String,
        artifact: String,
    ) -> Result<PluginVersions> {
        self.change_version((id, artifact), Change::Retire).await
    }

    async fn change_version(self: &Arc<Self>, k: Key, change: Change) -> Result<PluginVersions> {
        // The caller may lose its response. The host must finish commit or cleanup.
        // Acquire the active-generation guard BEFORE spawning so `prepare_handoff()`
        // and `demote_owner()` deterministically drain every admitted mutation.
        let gen_guard = self.acquire_owner_generation_guard()?;
        let work = self.admit_work()?;
        let owner = self.clone();
        tokio::spawn(async move {
            let _work = work;
            let gen_guard = gen_guard;
            let mut guard = owner.registration_lock.lock().await;
            let catalog = guard.as_mut().ok_or_else(invalid)?;
            if owner.stop.is_cancelled() {
                return Err(Error::Closed);
            }
            catalog.forget_reaped();
            if catalog.exiting.keys().any(|(_, key)| key == &k) {
                return Err(Error::Conflict);
            }
            let mut next = catalog.index.clone();
            let mut candidate = None;
            let retire = matches!(change, Change::Retire);
            // A caller may lose the response after the atomic commit but before
            // deleting the sealed directory. Only return its exact original release.
            if retire && let Some(old) = next.retired.iter().find(|old| old.key == k) {
                let mut status = owner.status_locked(catalog).await?;
                status.retired = old.release.clone();
                return Ok(status);
            }
            let mut input = None;
            let entry = match change {
                Change::Activate(release, fresh) => {
                    if release.is_empty()
                        || next
                            .retired
                            .iter()
                            .any(|old| old.key == k || old.release == release)
                        || next
                            .entries
                            .iter()
                            .any(|e| e.key == k || e.release == release)
                    {
                        return Err(Error::Conflict);
                    }
                    let entry = Entry {
                        key: k.clone(),
                        release,
                        current: true,
                    };
                    input = Some(*fresh);
                    entry
                }
                Change::Select | Change::Retire => {
                    let pos = next
                        .entries
                        .iter()
                        .position(|e| e.key == k)
                        .ok_or(Error::NotFound)?;
                    if retire && next.entries[pos].current {
                        return Err(Error::Conflict);
                    }
                    next.entries.remove(pos)
                }
            };
            if retire {
                next.retired.push(entry.clone());
            } else {
                for item in &mut next.entries {
                    if item.key.0 == k.0 {
                        item.current = false;
                    }
                }
                next.entries.push(Entry {
                    current: true,
                    ..entry.clone()
                });
            }
            let mut staged = None;
            let result = async {
                if !retire {
                    let executor = catalog.index.executor.clone();
                    let mut slots = owner.reserve_generation(catalog, &k, &executor).await?;
                    candidate = if let Some(input) = input {
                        Some(
                            owner
                                .launch_in(&owner.registry, input, Some(&mut slots))
                                .await?,
                        )
                    } else {
                        owner.load_generation(catalog, &entry, &mut slots).await?
                    };
                    staged = owner
                        .prepare_plugin_executor(
                            catalog,
                            &k,
                            &executor,
                            candidate.as_ref(),
                            &mut slots,
                        )
                        .await?;
                }
                owner
                    .commit_version(
                        catalog,
                        next,
                        &k,
                        &mut candidate,
                        retire,
                        &mut staged,
                        &gen_guard,
                    )
                    .await
            }
            .await;
            if let Some(unused) = staged {
                unused.discard().await;
            }
            if let Some(unused) = candidate {
                drop(unused);
                let _ = owner.host.remove_version(&k.0, &k.1).await;
            }
            let attached = result?;
            let path = catalog.path.clone();
            let synced = tokio::task::spawn_blocking(move || {
                File::open(path.parent().expect("index directory"))?.sync_all()
            })
            .await;
            if retire {
                let released = executors::release_plugin(&owner.plugins, &k).await;
                if attached {
                    owner.host.remove_version(&k.0, &k.1).await?;
                }
                released?;
            } else {
                owner.wake_subscription_scheduler();
                owner.residency.changed();
            }
            synced??;
            let mut report = owner.status_locked(catalog).await?;
            if retire {
                report.retired = entry.release;
            }
            Ok(report)
        })
        .await?
    }

    #[allow(clippy::too_many_arguments)]
    async fn commit_version(
        &self,
        catalog: &mut Catalog,
        next: Index,
        k: &Key,
        candidate: &mut Option<RegisteredPlugin>,
        retire: bool,
        staged: &mut Option<executors::Staged>,
        gen_guard: &super::lifecycle::OwnerGenerationGuard,
    ) -> Result<bool> {
        // Admission holds a read guard through binding commit, or the subscription
        // gate through selection and creation of a frozen subscription attempt.
        let _subscription = self.store.subscription_gate.lock().await;
        let mut defaults = self.store.plugin_defaults.write().await;
        let mut table = self.plugins.lock().await;
        if self.stop.is_cancelled() {
            return Err(Error::Closed);
        }
        let selected = candidate.as_ref().or_else(|| table.version(&k.0, &k.1));
        let attached = selected.is_some_and(|p| !p.detached_from_host);
        // A final borrowed client can still commit the first durable pin. Observe
        // zero borrowers BEFORE taking the snapshot, excluding new borrows until
        // the generation has been removed.
        if retire && (selected.is_some_and(in_use) || executors::in_use_for(&table, k).await) {
            return Err(Error::Conflict);
        }
        if retire
            && self
                .plugin_usage()
                .await?
                .plugins
                .get(k)
                .is_some_and(|u| u.active != 0 || u.pending != 0)
        {
            return Err(Error::Conflict);
        }
        if !retire {
            let selected = selected.ok_or(Error::NotFound)?;
            if !healthy(selected) {
                return Err(Error::Conflict);
            }
            if let Some(staged) = staged.as_ref() {
                staged.check().await?;
            }
            validate_view(&table, selected)?;
            if let Some(old) = table.current.get(&k.0)
                && !catalog.index.entries.iter().any(|e| e.key == *k)
                && ((old.handle.manifest().incremental_discovery
                    && !selected.handle.manifest().incremental_discovery)
                    || !old
                        .handle
                        .manifest()
                        .capabilities
                        .iter()
                        .all(|cap| selected.handle.manifest().capabilities.contains(cap)))
            {
                return Err(Error::Invalid(
                    "candidate lacks an active plugin capability",
                ));
            }
        }
        #[cfg(test)]
        self.run_version_commit_hook(VersionCommitHookPoint::BeforeVerify)
            .await;
        gen_guard.verify_before_commit(&self.store).await?;
        let path = catalog.path.clone();
        let next = tokio::task::spawn_blocking(move || {
            next.write(&path)?;
            Ok::<_, Error>(next)
        })
        .await??;
        #[cfg(test)]
        self.run_version_commit_hook(VersionCommitHookPoint::AfterWrite)
            .await;
        // The atomic rename is the commit point. Publish the same selection
        // before releasing the registry, including on a directory sync error.
        let prior = table.retained.remove(k);
        if !retire && let Some(plugin) = candidate.take().or(prior) {
            self.diagnostics
                .register(&k.0, plugin.metadata.diagnostics.clone());
            if let Some(old) = table.current.insert(k.0.clone(), plugin) {
                table
                    .retained
                    .insert((k.0.clone(), old.handle.manifest().artifact.clone()), old);
            }
        }
        if let Some(staged) = staged.take() {
            staged.install(&mut table).await;
        }
        *defaults = Some(next.selection(&table));
        if retire {
            table.catalogued.remove(k);
        } else {
            table.catalogued.insert(k.clone());
        }
        catalog.index = next;
        catalog.unavailable.remove(k);
        catalog.idle.retain(|(_, key), _| key != k);
        Ok(attached)
    }
}

enum Change {
    Activate(String, Box<PluginInput>),
    Select,
    Retire,
}

fn healthy(plugin: &RegisteredPlugin) -> bool {
    !plugin.handle.is_stopped() && !plugin.detached_from_host && plugin.quarantine_failure.is_none()
}

fn in_use(plugin: &RegisteredPlugin) -> bool {
    plugin.active_respawn.is_some() || !plugin.handle.is_exclusively_held()
}
