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

mod executors;
pub use executors::{ExecutorVersion, ExecutorVersions};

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

    fn read(path: &Path, initial: &BTreeMap<Key, PluginInput>) -> Result<Self> {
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
    ) -> Result<RegisteredPlugin> {
        let (id, artifact) = key(&registration);
        let (browser_credentials, capture_account_policy) =
            validate_declaration(declaration, &id, &artifact)?;
        let restart_spec = RestartSpec::from_registration(&registration);
        let uses_scratch = plugins::registration_uses_scratch(&registration);
        let handle = registry.launch(registration).await?;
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
        load: impl Fn(&str) -> Result<PluginInput> + Send + 'static,
    ) -> Result<()> {
        self.restore_nas_plugin_versions(path, base, load, |_| Err(invalid()))
            .await
    }

    pub async fn restore_nas_plugin_versions(
        &self,
        path: PathBuf,
        base: Vec<PluginInput>,
        load: impl Fn(&str) -> Result<PluginInput> + Send + 'static,
        load_executor: impl Fn(&str) -> Result<PathBuf> + Send + Sync + 'static,
    ) -> Result<()> {
        let _work = self.admit_work()?;
        let mut guard = self.registration_lock.lock().await;
        if guard.is_some() || !self.plugins.lock().await.current.is_empty() {
            return Err(Error::Conflict);
        }
        let (catalog, inputs) = tokio::task::spawn_blocking(move || {
            let mut initial = BTreeMap::new();
            for input in base {
                if initial.insert(key(&input.0), input).is_some() {
                    return Err(invalid());
                }
            }
            let index = Index::read(&path, &initial)?;
            let mut inputs = Vec::new();
            for entry in &index.entries {
                let input = if entry.release.is_empty() {
                    initial.remove(&entry.key).ok_or_else(invalid)
                } else {
                    load(&entry.release)
                };
                match input {
                    Ok(input) if key(&input.0) == entry.key => inputs.push((entry.clone(), input)),
                    _ if !entry.current => continue,
                    _ => return Err(invalid()),
                }
            }
            if initial.keys().any(|key| {
                !index
                    .retired
                    .iter()
                    .any(|entry| &entry.key == key && entry.release.is_empty())
            }) {
                return Err(invalid());
            }
            Ok((
                Catalog {
                    path,
                    index,
                    load_executor: Arc::new(load_executor),
                },
                inputs,
            ))
        })
        .await??;
        let mut launches =
            futures::stream::iter(inputs.into_iter().map(|(entry, input)| async move {
                (entry, self.launch_in(&self.registry, input).await)
            }))
            .buffer_unordered(8);
        let mut table = plugins::PluginTable::default();
        while let Some((entry, result)) = launches.next().await {
            // An inactive build may be the very reason the operator rolled back.
            // Its pins remain durable and unavailable, never rebound to the default.
            let plugin = match result {
                Ok(plugin) => plugin,
                Err(_) if !entry.current => continue,
                Err(error) => return Err(error),
            };
            validate_view(&table, &plugin)?;
            if entry.current {
                table.current.insert(entry.key.0, plugin);
            } else {
                table.retained.insert(entry.key, plugin);
            }
        }
        for (id, plugin) in &table.current {
            self.diagnostics
                .register(id, plugin.metadata.diagnostics.clone());
        }
        self.restore_executors(&catalog, &mut table).await?;
        let defaults = catalog.index.selection(&table);
        let ids = defaults.plugins.keys().cloned().collect::<Vec<_>>();
        *self.store.plugin_defaults.write().await = Some(defaults);
        *self.plugins.lock().await = table;
        *guard = Some(catalog);
        drop(guard);
        for id in ids {
            self.dispatch_recovery(Some(id)).await?;
        }
        self.wake_subscription_scheduler();
        self.store.notify_storage_changed().await
    }

    pub async fn plugin_versions(&self) -> Result<PluginVersions> {
        let guard = self.registration_lock.lock().await;
        let catalog = guard.as_ref().ok_or_else(invalid)?;
        let usage = self.plugin_usage().await?;
        let plugins = self.plugins.lock().await;
        report(&catalog.index, &plugins, &usage.plugins)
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
            let mut next = catalog.index.clone();
            let mut candidate = None;
            let retire = matches!(change, Change::Retire);
            // A caller may lose the response after the atomic commit but before
            // deleting the sealed directory. Only return its exact original release.
            if retire && let Some(old) = next.retired.iter().find(|old| old.key == k) {
                let usage = owner.plugin_usage().await?;
                let table = owner.plugins.lock().await;
                let mut status = report(&catalog.index, &table, &usage.plugins)?;
                status.retired = old.release.clone();
                return Ok(status);
            }
            let entry = match change {
                Change::Activate(release, input) => {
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
                    candidate = Some(owner.launch_in(&owner.registry, *input).await?);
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
                    if !retire {
                        owner.registry.pinned(&k.0, &k.1).await?;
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
                    staged = owner
                        .prepare_plugin_executor(catalog, &k, candidate.as_ref())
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
            let (mut report, attached) = result?;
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
                report.retired = entry.release;
            } else {
                owner.wake_subscription_scheduler();
            }
            synced??;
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
    ) -> Result<(PluginVersions, bool)> {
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
        let usage = self.plugin_usage().await?;
        if retire
            && usage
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
                && candidate.is_some()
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
        catalog.index = next;
        let status = report(&catalog.index, &table, &usage.plugins)?;
        Ok((status, attached))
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

fn report(
    index: &Index,
    table: &plugins::PluginTable,
    usage: &BTreeMap<Key, plugin_usage::Usage>,
) -> Result<PluginVersions> {
    let mut versions = Vec::new();
    for entry in &index.entries {
        let (id, artifact) = &entry.key;
        let plugin = table.version(id, artifact);
        let healthy = plugin.is_some_and(|plugin| {
            !plugin.handle.is_stopped()
                && !plugin.detached_from_host
                && plugin.quarantine_failure.is_none()
        });
        let live = usage.get(&entry.key);
        let active = live.map_or(0, |u| u.active);
        let pending = live.map_or(0, |u| u.pending);
        let mut blockers = Vec::new();
        if entry.current {
            blockers.push("current".into());
        }
        if active != 0 {
            blockers.push("active".into());
        }
        if pending != 0 {
            blockers.push("recovery".into());
        }
        if plugin.is_none() {
            blockers.push("unavailable".into());
        }
        if plugin.is_some_and(in_use) {
            blockers.push("in_use".into());
        }
        versions.push(PluginVersion {
            plugin_id: id.clone(),
            artifact: artifact.clone(),
            release: entry.release.clone(),
            current: entry.current,
            healthy,
            state: if healthy { "resident" } else { "failed" }.into(),
            replicas: 0,
            active,
            pending,
            oldest_ms: live.and_then(|u| u.oldest_ms),
            blockers,
        });
    }
    Ok(PluginVersions {
        capacity: PluginCapacity::default(),
        versions,
        retired: String::new(),
    })
}
