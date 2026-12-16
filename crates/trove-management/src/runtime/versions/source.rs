//! The release loader reopens and verifies the sealed bundle on every cold
//! start. Base registrations have no release directory, so bind their input
//! to the executable opened at startup.
use super::*;
use sha2::{Digest, Sha256};
use weft_plugin_host::Endpoint;

type Loader = Arc<dyn Fn(&str) -> Result<PluginInput> + Send + Sync>;

pub(super) struct Sources {
    pub(super) base: Arc<BTreeMap<Key, Base>>,
    load: Loader,
}

pub(super) struct Base {
    registration: Registration,
    declaration: Option<Declaration>,
    digest: Option<[u8; 32]>,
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
        if self.digest != digest(r)? {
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
        for (registration, declaration) in inputs {
            let k = key(&registration);
            let item = Base {
                digest: digest(&registration)?,
                registration,
                declaration,
            };
            if base.insert(k, item).is_some() {
                return Err(invalid());
            }
        }
        Ok(Self {
            base: Arc::new(base),
            load: Arc::new(load),
        })
    }

    pub(super) async fn read(&self, entry: &Entry) -> Result<PluginInput> {
        let base = self.base.clone();
        let load = self.load.clone();
        let entry = entry.clone();
        tokio::task::spawn_blocking(move || {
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

    pub(in crate::runtime) async fn binding_resident(&self, binding: &Binding) -> bool {
        let table = self.plugins.lock().await;
        let request = &binding.request;
        if table
            .version(&request.plugin_id, &request.artifact)
            .is_none()
        {
            return false;
        }
        if binding.executor == store::BUILTIN {
            return true;
        }
        let Some(group) = table.executors.get(&binding.executor) else {
            return false;
        };
        group
            .plugins
            .lock()
            .await
            .version(&request.plugin_id, &request.artifact)
            .is_some()
    }

    // Only a verified persisted binding can request an executor or an old
    // generation. User-supplied artifact expectations are never selectors.
    pub(in crate::runtime) async fn ensure_binding_generation(
        &self,
        binding: &Binding,
    ) -> Result<()> {
        let k = (
            binding.request.plugin_id.clone(),
            binding.request.artifact.clone(),
        );
        let executor = binding.executor.clone();
        if self.binding_resident(binding).await {
            return Ok(());
        }
        let table = self.plugins.lock().await;
        let absent = if table.current.contains_key(&k.0) {
            Error::Conflict
        } else {
            Error::NotFound
        };
        drop(table);
        if self.residency.task.get().is_none() {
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
