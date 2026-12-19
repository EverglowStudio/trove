//! Process eviction is reversible. It never changes the durable selection,
//! authorizes release deletion or fabricates a replacement for a pinned job.
use super::*;
use std::sync::{
    OnceLock, Weak,
    atomic::{AtomicBool, Ordering},
};
use tokio::{
    sync::{Notify, OwnedMutexGuard},
    time::Instant,
};

type Groups = BTreeMap<String, OwnedMutexGuard<plugins::PluginTable>>;
type Slot = (String, Key);
const REUSE: Duration = Duration::from_secs(15);
const SWEEP: Duration = Duration::from_secs(60);

#[derive(Default)]
pub(in crate::runtime) struct Residency {
    owner: OnceLock<Weak<Management>>,
    wake: Arc<Notify>,
    catalog_installed: AtomicBool,
}

/// The job future can finish through any error or cancellation branch.
pub(in crate::runtime) struct Release(Arc<Notify>);
impl Drop for Release {
    fn drop(&mut self) {
        self.0.notify_one();
    }
}

impl Residency {
    pub(in crate::runtime) fn attach(&self, owner: &Arc<Management>) {
        let _ = self.owner.set(Arc::downgrade(owner));
    }

    pub(in crate::runtime) fn mark_catalog_installed(&self) {
        self.catalog_installed.store(true, Ordering::Release);
    }

    pub(in crate::runtime) fn is_catalog_installed(&self) -> bool {
        self.catalog_installed.load(Ordering::Acquire)
    }

    pub(in crate::runtime) fn release(&self) -> Option<Release> {
        self.is_catalog_installed()
            .then(|| Release(self.wake.clone()))
    }

    pub(super) fn manager(&self) -> Result<Arc<Management>> {
        self.owner
            .get()
            .and_then(Weak::upgrade)
            .ok_or(Error::Closed)
    }

    pub(super) fn changed(&self) {
        self.wake.notify_one();
    }

    pub(in crate::runtime) fn spawn_loop(
        &self,
        management: &Management,
        stop: CancellationToken,
    ) -> Completion<()> {
        let manager = self.owner.get().expect("attached management").clone();
        let wake = self.wake.clone();
        owned(
            async move {
                let mut delay = SWEEP;
                loop {
                    tokio::select! {
                        biased;
                        _ = stop.cancelled() => break,
                        _ = wake.notified() => {},
                        _ = tokio::time::sleep(delay) => {}
                    }
                    let Some(manager) = manager.upgrade() else {
                        break;
                    };
                    // Coalesce rapid completions. Continuous traffic must not defer
                    // the first pass forever.
                    tokio::select! {
                        _ = stop.cancelled() => break,
                        _ = tokio::time::sleep(Duration::from_secs(2)) => {}
                    }
                    delay = SWEEP;
                    let Ok(_work) = manager.admit_work() else {
                        continue;
                    };
                    let mut guard = manager.registration_lock.lock().await;
                    if let Some(catalog) = guard.as_mut() {
                        if manager.collect(catalog, Sweep::Idle).await.is_err() {
                            tracing::warn!("idle plugin reclamation deferred");
                        }
                        if !catalog.idle.is_empty() {
                            delay = REUSE;
                        }
                    }
                }
                Ok(())
            },
            "plugin_residency",
            &management.logging,
            management.failures.clone(),
        )
    }

    pub(super) fn start(&self, management: &Management) {
        self.mark_catalog_installed();
        if !management.is_owner_active() {
            return;
        }
        let stop = management.current_active_token();
        let mut loops = management
            .active_loops
            .lock()
            .expect("management active loops");
        if loops.residency.is_none() {
            loops.residency = Some(self.spawn_loop(management, stop));
        }
    }
}

enum Sweep<'a> {
    Idle,
    All,
    Pressure(usize, &'a BTreeSet<Slot>),
}

async fn lock_groups(table: &plugins::PluginTable) -> Groups {
    let mut groups = Groups::new();
    for (version, group) in &table.executors {
        groups.insert(version.clone(), group.plugins.clone().lock_owned().await);
    }
    groups
}

// Fence every registry before looking at SQL. A borrower can commit a pin
// before releasing the last handle, including a handle from an older process.
fn unborrowed(table: &plugins::PluginTable, groups: &Groups, k: &Key) -> bool {
    !table.version(&k.0, &k.1).is_some_and(in_use)
        && !groups
            .values()
            .any(|g| g.retained.get(k).is_some_and(in_use))
}

fn candidates(index: &Index, table: &plugins::PluginTable, groups: &Groups) -> Vec<Slot> {
    let mut out = vec![];
    for e in &index.entries {
        let k = &e.key;
        if !unborrowed(table, groups, k) {
            continue;
        }
        if !e.current && table.retained.contains_key(k) {
            out.push((store::BUILTIN.into(), k.clone()));
        }
        for (executor, group) in groups {
            if (!e.current || executor != &index.executor) && group.retained.contains_key(k) {
                out.push((executor.clone(), k.clone()));
            }
        }
    }
    out
}

// A crashed process can leave a registration but no live process slot.
// Remove it together with the old generation, without counting it as space.
fn reaped(table: &plugins::PluginTable, groups: &Groups, (exec, k): &Slot) -> bool {
    let plugin = if exec == store::BUILTIN {
        &table.retained[k]
    } else {
        &groups[exec].retained[k]
    };
    plugin.detached_from_host || plugin.handle.wait_exit().now_or_never().is_some()
}

fn protect_sources(slots: &mut Vec<Slot>, groups: &Groups) {
    let removed: BTreeSet<_> = slots.iter().cloned().collect();
    slots.retain(|(exec, k)| {
        exec != store::BUILTIN
            || groups.iter().all(|(version, group)| {
                !group.retained.contains_key(k) || removed.contains(&(version.clone(), k.clone()))
            })
    });
}

fn unpinned(usage: &plugin_usage::Counts, (exec, k): &Slot) -> bool {
    if exec == store::BUILTIN {
        !usage.plugins.contains_key(k)
    } else {
        !usage
            .executors
            .contains_key(&(exec.clone(), k.0.clone(), k.1.clone()))
    }
}

impl Catalog {
    pub(super) fn forget_reaped(&mut self) {
        self.exiting
            .retain(|_, handle| handle.wait_exit().now_or_never().is_none());
    }
}

impl Management {
    /// Explicitly recheck idle generations, without retiring their releases.
    pub async fn reclaim_idle_plugins(&self) -> Result<PluginVersions> {
        let owner = self.residency.manager()?;
        tokio::spawn(async move {
            let _work = owner.admit_work()?;
            let mut lock = owner.registration_lock.lock().await;
            let catalog = lock.as_mut().ok_or_else(invalid)?;
            owner.collect(catalog, Sweep::All).await?;
            owner.status_locked(catalog).await
        })
        .await?
    }

    pub(super) async fn reserve_slots(
        &self,
        catalog: &mut Catalog,
        count: usize,
        protect: &BTreeSet<Slot>,
    ) -> Result<ProcessReservation> {
        catalog.forget_reaped();
        if catalog.exiting.keys().any(|slot| protect.contains(slot)) {
            return Err(Error::Conflict);
        }
        match self.host.reserve_processes(count) {
            Err(weft_plugin_host::Error::Capacity) => {
                self.collect(catalog, Sweep::Pressure(count, protect))
                    .await?;
                Ok(self.host.reserve_processes(count)?)
            }
            other => Ok(other?),
        }
    }

    async fn collect(&self, catalog: &mut Catalog, mode: Sweep<'_>) -> Result<()> {
        if self.stop.is_cancelled() {
            return Err(Error::Closed);
        }
        catalog.forget_reaped();
        let slots = {
            // Same lock order as a durable version change. No process I/O
            // is performed while admission or plugin lookup is fenced.
            let _gate = self.store.subscription_gate.lock().await;
            let _defaults = self.store.plugin_defaults.write().await;
            let mut table = self.plugins.lock().await;
            let mut groups = lock_groups(&table).await;
            let mut eligible = candidates(&catalog.index, &table, &groups);
            if eligible.is_empty() {
                catalog.idle.clear();
                return Ok(());
            }
            let usage = self.plugin_usage().await?;
            eligible.retain(|slot| unpinned(&usage, slot));
            protect_sources(&mut eligible, &groups);
            let now = Instant::now();
            catalog.idle.retain(|k, _| eligible.contains(k));
            for slot in &eligible {
                catalog.idle.entry(slot.clone()).or_insert(now);
            }
            match mode {
                Sweep::All => {}
                Sweep::Idle => eligible.retain(|k| now.duration_since(catalog.idle[k]) >= REUSE),
                Sweep::Pressure(needed, protect) => {
                    let c = self.host.process_capacity();
                    let free = c.limit - (c.resident + c.exiting + c.starting + c.reserved);
                    eligible.retain(|slot| !protect.contains(slot));
                    // Release replicas first. A primary is also the verified
                    // source needed to install a replacement executor.
                    eligible.sort_by_key(|slot| (slot.0 == store::BUILTIN, catalog.idle[slot]));
                    let mut deficit = needed.saturating_sub(free);
                    eligible.retain(|slot| {
                        if reaped(&table, &groups, slot) {
                            return true;
                        }
                        if deficit == 0 {
                            return false;
                        }
                        deficit -= 1;
                        true
                    });
                }
            }
            protect_sources(&mut eligible, &groups);
            let mut exits = Vec::new();
            for slot @ (exec, k) in &eligible {
                let map = if exec == store::BUILTIN {
                    &mut table.retained
                } else {
                    &mut groups.get_mut(exec).expect("locked group").retained
                };
                let plugin = map.remove(k).expect("locked candidate");
                if !plugin.detached_from_host {
                    let finished = plugin.handle.wait_exit().now_or_never().is_some();
                    exits.push((slot.clone(), finished));
                    catalog.exiting.insert(slot.clone(), plugin.handle);
                }
                catalog.idle.remove(slot);
            }
            exits
        };
        let mut exits = futures::stream::FuturesUnordered::new();
        for ((executor, (id, artifact)), finished) in slots {
            exits.push(async move {
                let result = if executor == store::BUILTIN {
                    self.host.unload_version(&id, &artifact).await
                } else {
                    self.host.unload_executor(&executor, &id, &artifact).await
                };
                // The host removes even a crashed registration. Its old
                // failure is not a failure of this eviction.
                if finished { Ok(()) } else { result.map(|_| ()) }
            });
        }
        let mut first = None;
        while let Some(result) = exits.next().await {
            if let Err(err) = result {
                first.get_or_insert(err);
            }
        }
        catalog.forget_reaped();
        first.map_or(Ok(()), |err| Err(err.into()))
    }

    pub(super) async fn status_locked(&self, catalog: &Catalog) -> Result<PluginVersions> {
        let table = self.plugins.lock().await;
        let groups = lock_groups(&table).await;
        let mut eligible = candidates(&catalog.index, &table, &groups);
        let usage = self.plugin_usage().await?;
        eligible.retain(|slot| unpinned(&usage, slot));
        protect_sources(&mut eligible, &groups);
        let raw = self.host.process_capacity();
        let mut capacity = PluginCapacity {
            limit: raw.limit as u64,
            resident: raw.resident as u64,
            starting: raw.starting as u64,
            exiting: raw.exiting as u64,
            reserved: raw.reserved as u64,
            executor_replicas: raw.executor_replicas as u64,
            stored_only: 0,
            reclaimable: eligible
                .iter()
                .filter(|slot| !reaped(&table, &groups, slot))
                .count() as u64,
            processes_per_update: 1 + u64::from(catalog.index.executor != store::BUILTIN),
        };
        let mut versions = Vec::new();
        for entry in &catalog.index.entries {
            let (id, artifact) = &entry.key;
            let plugin = table.version(id, artifact);
            let healthy = plugin.is_some_and(healthy);
            let replicas = groups
                .values()
                .filter(|g| g.retained.get(&entry.key).is_some_and(super::healthy))
                .count() as u64;
            let exiting = catalog.exiting.iter().any(|((_, key), handle)| {
                key == &entry.key && handle.wait_exit().now_or_never().is_none()
            });
            let state = match plugin {
                None if exiting => "exiting",
                Some(_) if healthy => "resident",
                Some(_) => "failed",
                None => catalog
                    .unavailable
                    .get(&entry.key)
                    .copied()
                    .unwrap_or("stored"),
            };
            if state == "stored" && replicas == 0 {
                capacity.stored_only += 1;
            }
            let live = usage.plugins.get(&entry.key);
            let active = live.map_or(0, |u| u.active);
            let pending = live.map_or(0, |u| u.pending);
            let mut blockers = Vec::new();
            if exiting {
                blockers.push("exiting".into());
            }
            if entry.current {
                blockers.push("current".into());
            }
            if active != 0 {
                blockers.push("active".into());
            }
            if pending != 0 {
                blockers.push("recovery".into());
            }
            if matches!(state, "missing" | "failed") {
                blockers.push("unavailable".into());
            }
            if !unborrowed(&table, &groups, &entry.key) {
                blockers.push("in_use".into());
            }
            versions.push(PluginVersion {
                plugin_id: id.clone(),
                artifact: artifact.clone(),
                release: entry.release.clone(),
                current: entry.current,
                healthy,
                state: state.into(),
                replicas,
                active,
                pending,
                oldest_ms: live.and_then(|u| u.oldest_ms),
                blockers,
            });
        }
        Ok(PluginVersions {
            capacity,
            versions,
            retired: String::new(),
        })
    }
}
