//! Keep one complete, multi-page calendar day within an incremental compilation.
//! A fresh pin must prove the entire intervening change window before reading it.
use super::*;
use std::sync::OnceLock;
use trove_core::library::views::{DateGroupKey, GroupValue};
use weft_mount_catalog::DerivedRefreshPins;

const MAX_DAY_ENTRIES: usize = 65_536;

struct CompletedDay {
    version: ItemReadVersion,
    directory: DerivedDirectory,
    entries: CachedEntries,
}

struct DatePins<'a> {
    namespace: &'a Namespace,
    plan: &'a DerivedPlan,
    space: &'a ItemSpaceKey,
    completed: Mutex<Option<CompletedDay>>,
}

pub(super) fn pins<'a>(
    namespace: &'a Namespace,
    plan: &'a DerivedPlan,
    space: &'a ItemSpaceKey,
) -> Option<Box<dyn DerivedRefreshPins + 'a>> {
    if !cached_plan_hints(plan)?.retry_days
        || decode::<DirectoryKey>(&plan.root.key, MAX_DERIVED_KEY_BYTES)
            .ok()?
            .library
            != *space
        || namespace.root_access_key(plan).ok()?.is_some()
    {
        return None;
    }
    Some(Box::new(DatePins {
        namespace,
        plan,
        space,
        completed: Mutex::default(),
    }))
}

impl DerivedRefreshPins for DatePins<'_> {
    fn pin(&mut self) -> DerivedFuture<'_, Option<DerivedSnapshot<'_>>> {
        self.namespace.pin_view(
            self.plan,
            self.space,
            Some(Attempt {
                pins: self,
                approved: OnceLock::new(),
                generation: OnceLock::new(),
            }),
        )
    }
}

pub(super) struct Attempt<'a> {
    pins: &'a DatePins<'a>,
    approved: OnceLock<ItemReadVersion>,
    generation: OnceLock<String>,
}

impl Attempt<'_> {
    fn same_plan(&self, plan: &DerivedPlan) -> bool {
        plan.format == self.pins.plan.format
            && plan.digest == self.pins.plan.digest
            && plan.root == self.pins.plan.root
    }

    pub(super) async fn prepare(
        &self,
        refresh: &DerivedRefresh,
        target: &DerivedInputVersion,
        snapshot: &ItemReadSnapshot,
    ) {
        let previous = self
            .pins
            .completed
            .lock()
            .ok()
            .and_then(|mut slot| slot.take());
        let DerivedRefresh::Partial {
            plan,
            dirty_directories,
            ..
        } = refresh
        else {
            return;
        };
        if !self.same_plan(plan)
            || target.space != *self.pins.space
            || target.version != *snapshot.version()
        {
            return;
        }
        if let Some(mut day) = previous
            && day.version.epoch == target.version.epoch
            && day.version.change_head < target.version.change_head
            && dirty_directories.contains(&day.directory.key)
            && let Ok(view) = decode_plan(plan)
            && let Ok(key) = directory_key(&view, &plan.root, &day.directory)
            && self
                .pins
                .namespace
                .retry_day_unchanged(&view, &key, &day.version, target, snapshot)
                .await
                .unwrap_or(false)
            && let Ok(mut slot) = self.pins.completed.lock()
        {
            day.version = target.version.clone();
            *slot = Some(day);
        }
        let _ = self.approved.set(target.version.clone());
    }

    pub(super) fn accepts(&self, binding: &DerivedBinding) -> bool {
        self.same_plan(&binding.plan)
            && binding.input.space == *self.pins.space
            && self.approved.get() == Some(&binding.input.version)
            && self
                .generation
                .get_or_init(|| binding.generation_id.clone())
                == &binding.generation_id
    }

    pub(super) fn entries(&self, directory: &DerivedDirectory) -> Option<CachedEntries> {
        let slot = self.pins.completed.lock().ok()?;
        let day = slot.as_ref()?;
        (day.directory == *directory && Some(&day.version) == self.approved.get())
            .then(|| day.entries.clone())
    }

    pub(super) fn remember(&self, key: &DirectoryKey, row: CachedDirectory) {
        // Only direct day listings of this preset can enter the slot. The
        // transparent video branch produces public members and a fixed folder.
        if key.groups.len() != 1
            || !matches!(
                key.groups[0].value,
                GroupValue::Date {
                    key: DateGroupKey::Day { .. }
                }
            )
            || row.len() > MAX_DAY_ENTRIES
        {
            return;
        }
        let spill_bytes = match &row.entries {
            CachedEntries::Spilled(file) => file.stored_bytes,
            CachedEntries::Memory(_) => 0,
        };
        if spill_bytes.saturating_add(row.bytes as u64) > MAX_PENDING_PAGE_BYTES as u64 {
            return;
        }
        if let Some(version) = self.approved.get()
            && let Ok(mut slot) = self.pins.completed.lock()
            && slot
                .as_ref()
                .is_none_or(|old| old.entries.len() < row.len())
        {
            *slot = Some(CompletedDay {
                version: version.clone(),
                directory: row.directory,
                entries: row.entries,
            });
        }
    }
}

impl Drop for Attempt<'_> {
    fn drop(&mut self) {
        // An interrupted page sequence must not outlive the candidate.
        if let Some(id) = self.generation.get()
            && let Ok(mut pending) = self.pins.namespace.pending_pages.lock()
        {
            pending.retain(|row| &row.generation_id != id);
        }
    }
}

#[cfg(test)]
#[derive(Default)]
pub(super) struct Probe {
    pub(super) arrived: tokio::sync::Notify,
    pub(super) resume: tokio::sync::Notify,
    pub(super) completed: Mutex<Vec<std::sync::Weak<dyn Send + Sync>>>,
    pub(super) builds: Mutex<Vec<weft_mount_catalog::DerivedBuildObservation>>,
    pub(super) spills: AtomicUsize,
    pub(super) day_reads: AtomicUsize,
}

#[cfg(test)]
impl Probe {
    pub(super) async fn last_page(&self, entries: CachedEntries) {
        let weak: std::sync::Weak<dyn Send + Sync> = match &entries {
            CachedEntries::Memory(entries) => Arc::downgrade(entries) as _,
            CachedEntries::Spilled(file) => {
                self.spills.fetch_add(1, Ordering::Relaxed);
                Arc::downgrade(file) as _
            }
        };
        drop(entries);
        let first = {
            let mut completed = self.completed.lock().unwrap();
            completed.push(weak);
            completed.len() == 1
        };
        if first {
            self.arrived.notify_one();
            self.resume.notified().await;
        }
    }
}
