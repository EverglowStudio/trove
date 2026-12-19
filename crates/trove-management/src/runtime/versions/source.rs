//! The release loader reopens and verifies the sealed bundle on every cold
//! start. Base registrations have no release directory, so bind their input
//! to the executable opened at startup.
use super::*;
use sha2::{Digest, Sha256};
use std::sync::atomic::{AtomicBool, Ordering};
use weft_plugin_host::Endpoint;

type Loader = Arc<dyn Fn(&str) -> Result<PluginInput> + Send + Sync>;

pub(super) struct Sources {
    pub(super) base: Arc<BTreeMap<Key, Base>>,
    load: Loader,
    prefetched: Arc<Mutex<BTreeMap<Key, PluginInput>>>,
}

pub(super) struct Base {
    registration: Registration,
    declaration: Option<Declaration>,
    digest: Option<[u8; 32]>,
    // Digest is computed once in `Sources::new`; the initial startup launch
    // reuses that verified digest instead of hashing every base plugin twice,
    // while subsequent cold reloads still re-verify on disk.
    initial_verified: AtomicBool,
}

fn digest(registration: &Registration) -> Result<Option<[u8; 32]>> {
    let Endpoint::Executable(exec) = &registration.endpoint else {
        return Ok(None);
    };
    // A single-use descriptor cannot be transferred to a second process.
    if exec.inherited_fd.is_some() {
        return Err(invalid());
    }
    let mut hash = Sha256::new();
    let mut f = File::open(&exec.path).map_err(|e| match e.kind() {
        std::io::ErrorKind::NotFound => Error::NotFound,
        _ => e.into(),
    })?;
    std::io::copy(&mut f, &mut hash)?;
    Ok(Some(hash.finalize().into()))
}

impl Base {
    fn input(&self) -> Result<PluginInput> {
        let r = &self.registration;
        if !self.initial_verified.swap(false, Ordering::AcqRel) && self.digest != digest(r)? {
            return Err(invalid());
        }
        let registration = match &r.endpoint {
            Endpoint::DevelopmentSocket(path) => Registration {
                plugin_id: r.plugin_id.clone(),
                artifact: r.artifact.clone(),
                endpoint: Endpoint::DevelopmentSocket(path.clone()),
                startup_timeout: r.startup_timeout,
                shutdown_timeout: r.shutdown_timeout,
            },
            Endpoint::Executable(_) => RestartSpec::from_registration(r)
                .ok_or_else(invalid)?
                .to_registration(),
        };
        Ok((registration, self.declaration.clone()))
    }
}

impl Sources {
    pub(super) fn new(
        inputs: Vec<PluginInput>,
        load: impl Fn(&str) -> Result<PluginInput> + Send + Sync + 'static,
    ) -> Result<Self> {
        let mut base = BTreeMap::new();
        let mut path_digests = BTreeMap::<PathBuf, [u8; 32]>::new();
        for (registration, declaration) in inputs {
            let k = key(&registration);
            let computed = match &registration.endpoint {
                Endpoint::Executable(exec) => {
                    if exec.inherited_fd.is_some() {
                        return Err(invalid());
                    }
                    if let Some(cached) = path_digests.get(&exec.path) {
                        Some(*cached)
                    } else {
                        let d = digest(&registration)?;
                        if let Some(bytes) = d {
                            path_digests.insert(exec.path.clone(), bytes);
                        }
                        d
                    }
                }
                Endpoint::DevelopmentSocket(_) => None,
            };
            let item = Base {
                digest: computed,
                registration,
                declaration,
                initial_verified: AtomicBool::new(true),
            };
            if base.insert(k, item).is_some() {
                return Err(invalid());
            }
        }
        Ok(Self {
            base: Arc::new(base),
            load: Arc::new(load),
            prefetched: Arc::new(Mutex::new(BTreeMap::new())),
        })
    }

    pub(super) async fn read(&self, entry: &Entry) -> Result<PluginInput> {
        let base = self.base.clone();
        let load = self.load.clone();
        let prefetched = self.prefetched.clone();
        let entry = entry.clone();
        tokio::task::spawn_blocking(move || {
            if let Some(cached) = prefetched
                .lock()
                .expect("prefetched plugin inputs")
                .remove(&entry.key)
            {
                if key(&cached.0) != entry.key {
                    return Err(invalid());
                }
                return Ok(cached);
            }
            let input = if entry.release.is_empty() {
                base.get(&entry.key).ok_or(Error::NotFound)?.input()?
            } else {
                load(&entry.release)?
            };
            if key(&input.0) != entry.key {
                return Err(invalid());
            }
            Ok(input)
        })
        .await?
    }

    /// Verify sealed release/base metadata and declarations without launching
    /// a plugin process. Used during lazy Pass 2 startup restoration.
    pub(super) async fn verify_metadata(&self, entry: &Entry) -> Result<()> {
        let base = self.base.clone();
        let load = self.load.clone();
        let prefetched = self.prefetched.clone();
        let entry = entry.clone();
        tokio::task::spawn_blocking(move || {
            if entry.release.is_empty() {
                let item = base.get(&entry.key).ok_or(Error::NotFound)?;
                let _ = validate_declaration(
                    item.declaration.clone(),
                    &entry.key.0,
                    &entry.key.1,
                )?;
                return Ok(());
            }
            let input = load(&entry.release)?;
            if key(&input.0) != entry.key {
                return Err(invalid());
            }
            let _ = validate_declaration(input.1.clone(), &entry.key.0, &entry.key.1)?;
            if matches!(input.0.endpoint, Endpoint::DevelopmentSocket(_)) {
                prefetched
                    .lock()
                    .expect("prefetched plugin inputs")
                    .insert(entry.key, input);
            }
            Ok(())
        })
        .await?
    }
}

pub(super) fn failure(error: &Error) -> &'static str {
    match error {
        Error::NotFound => "missing",
        _ => "failed",
    }
}

impl Management {
    pub(super) async fn reserve_generation(
        &self,
        catalog: &mut Catalog,
        k: &Key,
        executor: &str,
    ) -> Result<ProcessReservation> {
        let table = self.plugins.lock().await;
        let primary = table.version(&k.0, &k.1).is_none();
        let replica = if executor == store::BUILTIN {
            false
        } else if let Some(group) = table.executors.get(executor) {
            !group.plugins.lock().await.retained.contains_key(k)
        } else {
            true
        };
        drop(table);
        self.reserve_slots(
            catalog,
            usize::from(primary) + usize::from(replica),
            &BTreeSet::from([
                (store::BUILTIN.into(), k.clone()),
                (executor.into(), k.clone()),
            ]),
        )
        .await
    }

    pub(super) async fn load_generation(
        &self,
        catalog: &mut Catalog,
        entry: &Entry,
        slots: &mut ProcessReservation,
    ) -> Result<Option<RegisteredPlugin>> {
        let (id, artifact) = &entry.key;
        if self.plugins.lock().await.version(id, artifact).is_some() {
            self.registry.pinned(id, artifact).await?;
            return Ok(None);
        }
        let loaded = async {
            let input = catalog.sources.read(entry).await?;
            self.launch_in(&self.registry, input, Some(slots)).await
        }
        .await;
        match loaded {
            Ok(plugin) => Ok(Some(plugin)),
            Err(error) => {
                catalog
                    .unavailable
                    .insert(entry.key.clone(), failure(&error));
                Err(error)
            }
        }
    }

    pub(in crate::runtime) async fn plugin_resident(
        &self,
        plugin_id: &str,
        artifact: &str,
        executor: &str,
    ) -> bool {
        let table = self.plugins.lock().await;
        if table.version(plugin_id, artifact).is_none() {
            return false;
        }
        if executor == store::BUILTIN {
            return true;
        }
        let Some(group) = table.executors.get(executor) else {
            return false;
        };
        group
            .plugins
            .lock()
            .await
            .version(plugin_id, artifact)
            .is_some()
    }

    // Only a verified persisted binding can request an executor or an old
    // generation. User-supplied artifact expectations are never selectors.
    pub(crate) async fn ensure_binding_generation(
        &self,
        binding: &Binding,
    ) -> Result<()> {
        self.ensure_plugin_generation(
            &binding.request.plugin_id,
            &binding.request.artifact,
            &binding.executor,
        )
        .await
    }

    pub(in crate::runtime) async fn ensure_plugin_generation(
        &self,
        plugin_id: &str,
        artifact: &str,
        executor: &str,
    ) -> Result<()> {
        let k = (plugin_id.to_owned(), artifact.to_owned());
        let executor = executor.to_owned();
        if self.plugin_resident(&k.0, &k.1, &executor).await {
            return Ok(());
        }
        let table = self.plugins.lock().await;
        let absent = if table.current.contains_key(&k.0) {
            Error::Conflict
        } else {
            Error::NotFound
        };
        drop(table);
        if !self.residency.is_catalog_installed() {
            return Err(absent);
        }
        let owner = self.residency.manager()?;
        tokio::spawn(async move {
            let _work = owner.continue_work()?;
            let mut guard = tokio::select! {
                _ = owner.stop.cancelled() => return Err(Error::Closed),
                guard = owner.registration_lock.lock() => guard,
            };
            let catalog = guard.as_mut().ok_or(absent.clone())?;
            let entry = catalog
                .index
                .entries
                .iter()
                .find(|e| e.key == k)
                .ok_or(absent)?
                .clone();
            if !catalog.index.executors.contains(&executor) {
                return Err(Error::Conflict);
            }
            let mut slots = owner.reserve_generation(catalog, &k, &executor).await?;
            let mut candidate = owner.load_generation(catalog, &entry, &mut slots).await?;
            let mut staged = None;
            let result = async {
                staged = owner
                    .prepare_plugin_executor(catalog, &k, &executor, candidate.as_ref(), &mut slots)
                    .await?;
                let mut table = owner.plugins.lock().await;
                if owner.stop.is_cancelled() {
                    return Err(Error::Closed);
                }
                if let Some(staged) = &staged {
                    staged.check().await?;
                }
                if let Some(plugin) = &candidate {
                    validate_view(&table, plugin)?;
                    if entry.current {
                        return Err(Error::Conflict);
                    }
                }
                if let Some(plugin) = candidate.take() {
                    table.retained.insert(k.clone(), plugin);
                }
                if let Some(staged) = staged.take() {
                    staged.install(&mut table).await;
                }
                catalog.unavailable.remove(&k);
                owner.residency.changed();
                Ok(())
            }
            .await;
            if let Some(staged) = staged {
                staged.discard().await;
            }
            if candidate.is_some() {
                drop(candidate);
                let _ = owner.host.remove_version(&k.0, &k.1).await;
            }
            result
        })
        .await?
    }
}
