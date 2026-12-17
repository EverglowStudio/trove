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
        let _work = self.admit_work()?;
        let mut guard = self.registration_lock.lock().await;
        if guard.is_some() || !self.plugins.lock().await.current.is_empty() {
            return Err(Error::Conflict);
        }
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
            })
        })
        .await??;
        let mut table = plugins::PluginTable::default();
        // An unselected release is allowed to be broken. Never let it take
        // the last slot needed for an active default, or substitute a default
        // for a missing pin.
        for current in [true, false] {
            let inputs = catalog
                .index
                .entries
                .iter()
                .filter(|entry| {
                    entry.current == current && (current || usage.plugins.contains_key(&entry.key))
                })
                .cloned()
                .collect::<Vec<_>>();
            let sources = &catalog.sources;
            let tasks: Vec<_> = inputs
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
                match result {
                    Ok(plugin) => {
                        if let Err(error) = validate_view(&table, &plugin) {
                            let _ = self.registry.unload(&entry.key.0, &entry.key.1).await;
                            if current {
                                return Err(error);
                            }
                            catalog.unavailable.insert(entry.key, "failed");
                        } else if current {
                            table.current.insert(entry.key.0, plugin);
                        } else {
                            table.retained.insert(entry.key, plugin);
                        }
                    }
                    Err(error) if !current => {
                        catalog
                            .unavailable
                            .insert(entry.key, source::failure(&error));
                    }
                    Err(error) => return Err(error),
                }
            }
            if current {
                self.restore_executors(&catalog, &mut table, &usage).await?;
            }
        }
        for (id, plugin) in &table.current {
            self.diagnostics
                .register(id, plugin.metadata.diagnostics.clone());
        }
        self.restore_pinned_replicas(&catalog, &mut table, &usage)
            .await;
        let defaults = catalog.index.selection(&table);
        let ids = defaults.plugins.keys().cloned().collect();
        table.catalogued = catalog
            .index
            .entries
            .iter()
            .map(|e| e.key.clone())
            .collect();
        *self.store.plugin_defaults.write().await = Some(defaults);
        *self.plugins.lock().await = table;
        *guard = Some(catalog);
        self.residency.start(self);
        drop(guard);
        self.dispatch_restored(dispatch::Recovery::Restored(ids))
            .await?;
        self.wake_subscription_scheduler();
        self.store.notify_storage_changed().await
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
        let owner = self.clone();
        tokio::spawn(async move {
            let _work = owner.admit_work()?;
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
                    .commit_version(catalog, next, &k, &mut candidate, retire, &mut staged)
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

    async fn commit_version(
        &self,
        catalog: &mut Catalog,
        next: Index,
        k: &Key,
        candidate: &mut Option<RegisteredPlugin>,
        retire: bool,
        staged: &mut Option<executors::Staged>,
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
        let path = catalog.path.clone();
        let next = tokio::task::spawn_blocking(move || {
            next.write(&path)?;
            Ok::<_, Error>(next)
        })
        .await??;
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
