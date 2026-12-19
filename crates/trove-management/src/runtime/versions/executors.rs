//! The exclusive owner keeps SQL, lease renewal, publication, CAS and billing.
//! A released executor can only serve the leased discovery and read streams.
use super::super::plugin_usage::Counts;
use super::*;
use std::os::unix::fs::MetadataExt;

pub(super) type Loader = Arc<dyn Fn(&str) -> Result<PathBuf> + Send + Sync>;

#[derive(Clone, Copy, PartialEq, Eq)]
struct FileFingerprint {
    len: u64,
    modified_ns: Option<i128>,
    ino: u64,
    dev: u64,
}

impl FileFingerprint {
    fn from_meta(meta: &fs::Metadata) -> Self {
        let modified_ns = meta
            .modified()
            .ok()
            .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
            .map(|d| d.as_nanos() as i128);
        Self {
            len: meta.len(),
            modified_ns,
            ino: meta.ino(),
            dev: meta.dev(),
        }
    }
}

#[derive(Clone)]
pub(super) struct CachedExecutorPath {
    path: PathBuf,
    fingerprint: Option<FileFingerprint>,
}

impl Catalog {
    pub(super) async fn resolve_executor_path(&self, version: &str) -> Result<PathBuf> {
        let cached = self
            .executor_paths
            .lock()
            .expect("executor path cache")
            .get(version)
            .cloned();
        let loader = self.load_executor.clone();
        let cache = self.executor_paths.clone();
        let version = version.to_owned();
        tokio::task::spawn_blocking(move || {
            if let Some(entry) = cached
                && let Some(expected) = entry.fingerprint
                && let Ok(meta) = fs::metadata(&entry.path)
                && FileFingerprint::from_meta(&meta) == expected
            {
                return Ok(entry.path);
            }
            let path = loader(&version)?;
            let fingerprint = fs::metadata(&path)
                .ok()
                .map(|meta| FileFingerprint::from_meta(&meta));
            cache.lock().expect("executor path cache").insert(
                version,
                CachedExecutorPath {
                    path: path.clone(),
                    fingerprint,
                },
            );
            Ok(path)
        })
        .await?
    }
}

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

pub(super) fn valid_digest(version: &str) -> bool {
    version.len() == 64
        && version
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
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
    required: Vec<Key>,
}

impl Staged {
    async fn prepare(
        &mut self,
        owner: &Management,
        catalog: &Catalog,
        requested: Vec<(Key, RestartSpec, PluginHandle)>,
        slots: &mut ProcessReservation,
    ) -> Result<()> {
        let path = catalog.resolve_executor_path(&self.version).await?;
        for (key, spec, original) in requested {
            let existing = self.group.plugins.lock().await.retained.contains_key(&key);
            if existing {
                self.group.pinned(&key.0, &key.1).await?;
                continue;
            }
            let input = (spec.in_executor(&path), None);
            let registered = owner.launch_in(&self.group, input, Some(slots)).await?;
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

    // Recheck previously running processes as well as fresh handshakes.
    pub(super) async fn check(&self) -> Result<()> {
        let group = self.group.plugins.lock().await;
        for key in &self.required {
            if !self
                .additions
                .get(key)
                .or_else(|| group.retained.get(key))
                .is_some_and(healthy)
            {
                return Err(Error::Conflict);
            }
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
    #[cfg(test)]
    pub(crate) async fn resolve_executor_path_for_test(&self, version: &str) -> Result<PathBuf> {
        let guard = self.registration_lock.lock().await;
        let catalog = guard.as_ref().ok_or_else(invalid)?;
        catalog.resolve_executor_path(version).await
    }

    async fn stage_group(
        &self,
        catalog: &Catalog,
        version: &str,
        group: Option<PluginRegistry>,
        requested: Vec<(Key, RestartSpec, PluginHandle)>,
        slots: &mut ProcessReservation,
    ) -> Result<Staged> {
        let mut staged = Staged {
            version: version.into(),
            group: group
                .unwrap_or_else(|| self.registry.group(version, catalog.load_executor.clone())),
            additions: Default::default(),
            required: requested.iter().map(|(key, _, _)| key.clone()).collect(),
        };
        if let Err(error) = staged.prepare(self, catalog, requested, slots).await {
            staged.discard().await;
            return Err(error);
        }
        Ok(staged)
    }

    pub(super) async fn prepare_plugin_executor(
        &self,
        catalog: &Catalog,
        key: &Key,
        version: &str,
        candidate: Option<&RegisteredPlugin>,
        slots: &mut ProcessReservation,
    ) -> Result<Option<Staged>> {
        if version == store::BUILTIN {
            return Ok(None);
        }
        let table = self.plugins.lock().await;
        let plugin = candidate
            .or_else(|| table.version(&key.0, &key.1))
            .ok_or_else(invalid)?;
        let requested = vec![source(key, plugin)?];
        let group = table.executors.get(version).cloned();
        if group.is_none() && catalog.index.executor == version {
            return Err(Error::Conflict);
        }
        drop(table);
        self.stage_group(catalog, version, group, requested, slots)
            .await
            .map(Some)
    }

    pub(super) async fn restore_executors(
        &self,
        catalog: &Catalog,
        table: &mut plugins::PluginTable,
        usage: &Counts,
    ) -> Result<()> {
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
        if index.executor != store::BUILTIN {
            // Current replicas form one activation group. A retained pin
            // cannot consume a slot ahead of them or undo their handshake.
            let mut requested = Vec::new();
            for (id, plugin) in &table.current {
                let key = (id.clone(), plugin.handle.manifest().artifact.clone());
                requested.push(source(&key, plugin)?);
            }
            if let Ok(mut slots) = self.host.reserve_processes(requested.len())
                && let Ok(group) = self
                    .stage_group(catalog, &index.executor, None, requested, &mut slots)
                    .await
            {
                group.install(table).await;
            }
        }
        Ok(())
    }

    pub(super) async fn restore_pinned_replicas(
        &self,
        catalog: &Catalog,
        table: &mut plugins::PluginTable,
        usage: &Counts,
    ) {
        for (version, id, artifact) in usage.executors.keys() {
            let Some(plugin) = table.version(id, artifact) else {
                continue;
            };
            let group = table.executors.get(version).cloned();
            if version == &catalog.index.executor
                && (group.is_none()
                    || table
                        .current
                        .get(id)
                        .is_some_and(|p| p.handle.manifest().artifact == *artifact))
            {
                continue;
            }
            let Ok(request) = source(&(id.clone(), artifact.clone()), plugin) else {
                continue;
            };
            let Ok(mut slots) = self.host.reserve_processes(1) else {
                break;
            };
            // Old replicas are independent. Preserve the healthy group on
            // a missing bundle, failed handshake or unavailable process slot.
            if let Ok(staged) = self
                .stage_group(catalog, version, group, vec![request], &mut slots)
                .await
            {
                staged.install(table).await;
            }
        }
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
        // Acquire the active-generation guard BEFORE spawning so `prepare_handoff()`
        // and `demote_owner()` deterministically drain every admitted mutation.
        let gen_guard = self.acquire_owner_generation_guard()?;
        let work = self.admit_work()?;
        let owner = self.clone();
        tokio::spawn(async move {
            let _work = work;
            let gen_guard = gen_guard;
            let mut lock = owner.registration_lock.lock().await;
            let catalog = lock.as_mut().ok_or_else(invalid)?;
            catalog.forget_reaped();
            if catalog.exiting.keys().any(|(v, _)| v == &version) {
                return Err(Error::Conflict);
            }
            let mut next = catalog.index.clone();
            let retire = matches!(edit, Edit::Retire);
            match edit {
                Edit::Activate if valid_digest(&version) => {
                    next.executors.insert(version.clone());
                }
                Edit::Select if next.executors.contains(&version) => (),
                Edit::Retire if valid_digest(&version) && next.executor != version => {
                    // A content address may be a rejected candidate or a retry
                    // after loss of the retirement reply. Always recheck its pins.
                    next.executors.remove(&version);
                }
                _ => return Err(Error::Conflict),
            }
            if !retire {
                next.executor.clone_from(&version);
            }
            next.validate()?;
            if !retire && version == store::BUILTIN {
                for (id, artifact) in next.defaults() {
                    owner.registry.pinned(&id, &artifact).await?;
                }
            }
            let mut staged = if !retire && version != store::BUILTIN {
                let table = owner.plugins.lock().await;
                if table.current.is_empty() {
                    return Err(invalid());
                }
                let group = table.executors.get(&version).cloned();
                let existing = if let Some(group) = &group {
                    let replicas = group.plugins.lock().await;
                    table
                        .current
                        .iter()
                        .filter(|(id, p)| {
                            replicas.retained.contains_key(&(
                                (*id).clone(),
                                p.handle.manifest().artifact.clone(),
                            ))
                        })
                        .count()
                } else {
                    0
                };
                let count = table.current.len() - existing;
                drop(table);
                let protected = next
                    .defaults()
                    .into_iter()
                    .map(|k| (version.clone(), k))
                    .collect();
                let mut slots = owner.reserve_slots(catalog, count, &protected).await?;
                let table = owner.plugins.lock().await;
                let requested = table
                    .current
                    .iter()
                    .map(|(id, p)| source(&(id.clone(), p.handle.manifest().artifact.clone()), p))
                    .collect::<Result<Vec<_>>>()?;
                drop(table);
                Some(
                    owner
                        .stage_group(catalog, &version, group, requested, &mut slots)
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
                if retire
                    && let Some(group) = table.executors.get(&version)
                    && group.plugins.lock().await.retained.values().any(in_use)
                {
                    return Err(Error::Conflict);
                }
                let usage = owner.plugin_usage().await?;
                if retire && usage.executors.keys().any(|key| key.0 == version) {
                    return Err(Error::Conflict);
                }
                if let Some(staged) = &staged {
                    staged.check().await?;
                } else if !retire && !table.current.values().all(healthy) {
                    return Err(Error::Conflict);
                }
                #[cfg(test)]
                owner
                    .run_version_commit_hook(VersionCommitHookPoint::BeforeVerify)
                    .await;
                gen_guard.verify_before_commit(&owner.store).await?;
                let path = catalog.path.clone();
                let next = tokio::task::spawn_blocking(move || {
                    next.write(&path)?;
                    Ok::<_, Error>(next)
                })
                .await??;
                #[cfg(test)]
                owner
                    .run_version_commit_hook(VersionCommitHookPoint::AfterWrite)
                    .await;
                if let Some(staged) = staged.take() {
                    staged.install(&mut table).await;
                }
                let old = if retire {
                    table.executors.remove(&version)
                } else {
                    None
                };
                *defaults = Some(next.selection(&table));
                catalog.index = next;
                let report = status(&catalog.index, &table, &usage).await;
                Ok((report, old))
            }
            .await;
            if let Some(unused) = staged {
                unused.discard().await;
            }
            let (mut report, old) = committed?;
            owner.residency.changed();
            let path = catalog.path.clone();
            let synced = tokio::task::spawn_blocking(move || {
                File::open(path.parent().expect("registry directory"))?.sync_all()
            })
            .await;
            // A failed exit report still means Weft joined and forgot that
            // process. Reap every sibling before reporting the first error.
            let mut failure = None;
            if let Some(group) = old {
                let removed = std::mem::take(&mut group.plugins.lock().await.retained);
                for ((id, artifact), plugin) in removed {
                    if !plugin.detached_from_host
                        && let Err(error) = group.unload(&id, &artifact).await
                    {
                        failure.get_or_insert(error);
                    }
                }
            }
            synced??;
            if let Some(error) = failure {
                return Err(error.into());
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
    let mut failure = None;
    for group in groups {
        let removed = group.plugins.lock().await.retained.remove(key);
        if removed.is_some_and(|p| !p.detached_from_host)
            && let Err(error) = group.unload(&key.0, &key.1).await
        {
            failure.get_or_insert(error);
        }
    }
    if let Some(error) = failure {
        return Err(error.into());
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
            map.retained.values().all(healthy)
        } else if version == store::BUILTIN {
            blockers.push("builtin".into());
            table.current.values().all(healthy)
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
