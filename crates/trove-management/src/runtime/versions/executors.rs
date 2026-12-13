//! The exclusive owner keeps SQL, lease renewal, publication, CAS and billing.
//! A released executor can only serve the leased discovery and read streams.
use super::super::plugin_usage::Counts;
use super::*;

pub(super) type Loader = Arc<dyn Fn(&str) -> Result<PathBuf> + Send + Sync>;

#[derive(Serialize, Deserialize)]
pub struct ExecutorVersions {
    pub versions: Vec<ExecutorVersion>,
    pub retired: String,
}

#[derive(Serialize, Deserialize)]
pub struct ExecutorVersion {
    pub version: String,
    pub current: bool,
    pub healthy: bool,
    pub active: u64,
    pub pending: u64,
    pub oldest_ms: Option<i64>,
    pub blockers: Vec<String>,
}

enum Edit {
    Activate,
    Select,
    Retire,
}

pub(super) struct Staged {
    version: String,
    group: PluginRegistry,
    additions: BTreeMap<Key, RegisteredPlugin>,
}

impl Staged {
    async fn prepare(
        &mut self,
        owner: &Management,
        catalog: &Catalog,
        requested: Vec<(Key, RestartSpec, PluginHandle)>,
    ) -> Result<()> {
        let loader = catalog.load_executor.clone();
        let version = self.version.clone();
        let path = tokio::task::spawn_blocking(move || loader(&version)).await??;
        for (key, spec, original) in requested {
            let existing = self.group.plugins.lock().await.retained.contains_key(&key);
            if existing {
                self.group.pinned(&key.0, &key.1).await?;
                continue;
            }
            let input = (spec.in_executor(&path), None);
            let registered = owner.launch_in(&self.group, input).await?;
            let candidate = registered.handle.manifest();
            let provider = original.manifest();
            if candidate.metadata != provider.metadata
                || candidate.incremental_discovery != provider.incremental_discovery
                || candidate.max_concurrent_jobs != provider.max_concurrent_jobs
                || ["discover", "read"].iter().any(|op| {
                    candidate.capabilities.iter().any(|s| s == op)
                        != provider.capabilities.iter().any(|s| s == op)
                })
            {
                self.group.unload(&key.0, &key.1).await?;
                return Err(invalid());
            }
            self.additions.insert(key, registered);
        }
        Ok(())
    }

    pub(super) async fn discard(self) {
        for ((id, artifact), _) in self.additions {
            let _ = self.group.unload(&id, &artifact).await;
        }
    }

    pub(super) async fn install(self, table: &mut plugins::PluginTable) {
        self.group
            .plugins
            .lock()
            .await
            .retained
            .extend(self.additions);
        table.executors.insert(self.version, self.group);
    }
}

fn source(key: &Key, plugin: &RegisteredPlugin) -> Result<(Key, RestartSpec, PluginHandle)> {
    Ok((
        key.clone(),
        plugin.restart_spec.clone().ok_or_else(invalid)?,
        plugin.handle.clone(),
    ))
}

impl Management {
    async fn stage_group(
        &self,
        catalog: &Catalog,
        version: &str,
        group: Option<PluginRegistry>,
        requested: Vec<(Key, RestartSpec, PluginHandle)>,
    ) -> Result<Staged> {
        let mut staged = Staged {
            version: version.into(),
            group: group.unwrap_or_else(|| self.registry.group(version)),
            additions: Default::default(),
        };
        if let Err(error) = staged.prepare(self, catalog, requested).await {
            staged.discard().await;
            return Err(error);
        }
        Ok(staged)
    }

    pub(super) async fn prepare_plugin_executor(
        &self,
        catalog: &Catalog,
        key: &Key,
        candidate: Option<&RegisteredPlugin>,
    ) -> Result<Option<Staged>> {
        let version = &catalog.index.executor;
        if version == store::BUILTIN {
            return Ok(None);
        }
        let table = self.plugins.lock().await;
        let plugin = candidate
            .or_else(|| table.version(&key.0, &key.1))
            .ok_or_else(invalid)?;
        let requested = vec![source(key, plugin)?];
        let group = table.executors.get(version).cloned().ok_or_else(invalid)?;
        drop(table);
        self.stage_group(catalog, version, Some(group), requested)
            .await
            .map(Some)
    }

    pub(super) async fn restore_executors(
        &self,
        catalog: &Catalog,
        table: &mut plugins::PluginTable,
    ) -> Result<()> {
        let usage = self.plugin_usage().await?;
        let index = &catalog.index;
        for (version, id, artifact) in usage.executors.keys() {
            if !index.executors.contains(version)
                || !index
                    .entries
                    .iter()
                    .any(|e| &e.key.0 == id && &e.key.1 == artifact)
            {
                return Err(invalid());
            }
        }
        for version in index.executors.iter().filter(|v| *v != store::BUILTIN) {
            let requested = index
                .entries
                .iter()
                .filter(|entry| table.version(&entry.key.0, &entry.key.1).is_some())
                .filter(|entry| {
                    (entry.current && version == &index.executor)
                        || usage.executors.contains_key(&(
                            version.clone(),
                            entry.key.0.clone(),
                            entry.key.1.clone(),
                        ))
                })
                .map(|entry| {
                    source(
                        &entry.key,
                        table
                            .version(&entry.key.0, &entry.key.1)
                            .ok_or_else(invalid)?,
                    )
                })
                .collect::<Result<Vec<_>>>()?;
            match self.stage_group(catalog, version, None, requested).await {
                Ok(staged) => staged.install(table).await,
                Err(_) if version != &index.executor => continue,
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }

    pub async fn executor_versions(&self) -> Result<ExecutorVersions> {
        let guard = self.registration_lock.lock().await;
        let index = &guard.as_ref().ok_or_else(invalid)?.index;
        let usage = self.plugin_usage().await?;
        let table = self.plugins.lock().await;
        Ok(status(index, &table, &usage).await)
    }

    pub async fn activate_executor_version(
        self: &Arc<Self>,
        version: String,
    ) -> Result<ExecutorVersions> {
        self.edit_executor(version, Edit::Activate).await
    }

    pub async fn select_executor_version(
        self: &Arc<Self>,
        version: String,
    ) -> Result<ExecutorVersions> {
        self.edit_executor(version, Edit::Select).await
    }

    pub async fn retire_executor_version(
        self: &Arc<Self>,
        version: String,
    ) -> Result<ExecutorVersions> {
        self.edit_executor(version, Edit::Retire).await
    }

    async fn edit_executor(
        self: &Arc<Self>,
        version: String,
        edit: Edit,
    ) -> Result<ExecutorVersions> {
        let owner = self.clone();
        tokio::spawn(async move {
            let _work = owner.admit_work()?;
            let mut lock = owner.registration_lock.lock().await;
            let catalog = lock.as_mut().ok_or_else(invalid)?;
            let mut next = catalog.index.clone();
            let retire = matches!(edit, Edit::Retire);
            match edit {
                Edit::Activate if next.executors.insert(version.clone()) => (),
                Edit::Select if next.executors.contains(&version) => (),
                Edit::Retire
                    if version != store::BUILTIN
                        && next.executor != version
                        && next.executors.remove(&version) =>
                {
                    ()
                }
                _ => return Err(Error::Conflict),
            }
            if !retire {
                next.executor.clone_from(&version);
            }
            next.validate()?;
            let mut staged = if !retire && version != store::BUILTIN {
                let table = owner.plugins.lock().await;
                if table.current.is_empty() {
                    return Err(invalid());
                }
                let requested = table
                    .current
                    .iter()
                    .map(|(id, p)| source(&(id.clone(), p.handle.manifest().artifact.clone()), p))
                    .collect::<Result<Vec<_>>>()?;
                let group = table.executors.get(&version).cloned();
                drop(table);
                Some(
                    owner
                        .stage_group(catalog, &version, group, requested)
                        .await?,
                )
            } else {
                None
            };
            let committed = async {
                let _gate = owner.store.subscription_gate.lock().await;
                let mut defaults = owner.store.plugin_defaults.write().await;
                let mut table = owner.plugins.lock().await;
                if owner.stop.is_cancelled() {
                    return Err(Error::Closed);
                }
                if retire {
                    if let Some(group) = table.executors.get(&version)
                        && group.plugins.lock().await.retained.values().any(in_use)
                    {
                        return Err(Error::Conflict);
                    }
                }
                let usage = owner.plugin_usage().await?;
                if retire && usage.executors.keys().any(|key| key.0 == version) {
                    return Err(Error::Conflict);
                }
                if staged
                    .as_ref()
                    .is_some_and(|s| s.additions.values().any(|p| p.handle.is_stopped()))
                {
                    return Err(Error::Conflict);
                }
                let path = catalog.path.clone();
                let next = tokio::task::spawn_blocking(move || {
                    next.write(&path)?;
                    Ok::<_, Error>(next)
                })
                .await??;
                if let Some(staged) = staged.take() {
                    staged.install(&mut table).await;
                }
                let old = if retire {
                    table.executors.remove(&version)
                } else {
                    None
                };
                *defaults = Some(next.selection());
                catalog.index = next;
                let report = status(&catalog.index, &table, &usage).await;
                Ok((report, old))
            }
            .await;
            if let Some(unused) = staged {
                unused.discard().await;
            }
            let (mut report, old) = committed?;
            let path = catalog.path.clone();
            tokio::task::spawn_blocking(move || {
                File::open(path.parent().expect("registry directory"))?.sync_all()
            })
            .await??;
            if let Some(group) = old {
                let removed = std::mem::take(&mut group.plugins.lock().await.retained);
                for ((id, artifact), plugin) in removed {
                    if !plugin.detached_from_host {
                        group.unload(&id, &artifact).await?;
                    }
                }
            }
            if retire {
                report.retired = version;
            }
            Ok(report)
        })
        .await?
    }
}

pub(super) async fn in_use_for(table: &plugins::PluginTable, key: &Key) -> bool {
    for group in table.executors.values() {
        if group
            .plugins
            .lock()
            .await
            .retained
            .get(key)
            .is_some_and(in_use)
        {
            return true;
        }
    }
    false
}

pub(super) async fn release_plugin(table: &RegisteredPlugins, key: &Key) -> Result<()> {
    let groups: Vec<_> = table.lock().await.executors.values().cloned().collect();
    for group in groups {
        let removed = group.plugins.lock().await.retained.remove(key);
        if removed.is_some_and(|p| !p.detached_from_host) {
            group.unload(&key.0, &key.1).await?;
        }
    }
    Ok(())
}

async fn status(index: &Index, table: &plugins::PluginTable, usage: &Counts) -> ExecutorVersions {
    let mut versions = vec![];
    for version in &index.executors {
        let mut active = 0;
        let mut pending = 0;
        let mut oldest_ms = None;
        for ((id, _, _), counts) in &usage.executors {
            if version == id {
                active += counts.active;
                pending += counts.pending;
                oldest_ms = oldest_ms.into_iter().chain(counts.oldest_ms).min();
            }
        }
        let current = version == &index.executor;
        let mut blockers = Vec::new();
        if current {
            blockers.push("current".into());
        }
        if active != 0 {
            blockers.push("active".into());
        }
        if pending != 0 {
            blockers.push("recovery".into());
        }
        let healthy = if let Some(group) = table.executors.get(version) {
            let map = group.plugins.lock().await;
            if map.retained.values().any(in_use) {
                blockers.push("in_use".into());
            }
            map.retained
                .values()
                .all(|p| !p.handle.is_stopped() && p.quarantine_failure.is_none())
        } else if version == store::BUILTIN {
            blockers.push("builtin".into());
            table.current.values().all(|p| !p.handle.is_stopped())
        } else {
            blockers.push("unavailable".into());
            false
        };
        versions.push(ExecutorVersion {
            version: version.clone(),
            current,
            healthy,
            active,
            pending,
            oldest_ms,
            blockers,
        });
    }
    ExecutorVersions {
        versions,
        retired: String::new(),
    }
}
