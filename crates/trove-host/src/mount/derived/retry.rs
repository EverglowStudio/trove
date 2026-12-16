//! Keep complete multi-page calendar days within an incremental compilation.
//! Each new pin proves the intervening change window once for the whole set.
use super::*;
use std::sync::OnceLock;
use trove_core::library::views::{DateGroupKey, GroupValue};
use weft_mount_catalog::DerivedRefreshPins;

const MAX_RETRY_ENTRIES: usize = 65_536;

struct CompletedDay {
    directory: DerivedDirectory,
    entries: CachedEntries,
    bytes: u64,
}

pub(super) struct CompletedDays {
    version: ItemReadVersion,
    days: Vec<CompletedDay>,
}

impl CompletedDays {
    pub(super) fn new(version: ItemReadVersion) -> Self {
        Self {
            version,
            days: Vec::new(),
        }
    }

    pub(super) fn insert(&mut self, row: CachedDirectory) {
        let len = row.len();
        let at = self.days.partition_point(|day| day.entries.len() >= len);
        if at == MAX_CACHED_DIRECTORIES
            || self.days.iter().any(|day| day.directory == row.directory)
        {
            return;
        }
        let spill_bytes = match &row.entries {
            CachedEntries::Spilled(file) => file.stored_bytes,
            CachedEntries::Memory(_) => 0,
        };
        let candidate = CompletedDay {
            directory: row.directory,
            entries: row.entries,
            bytes: spill_bytes.saturating_add(row.bytes as u64),
        };
        // Keep the largest days first, preferring existing rows on ties.
        // Charge proven and newly completed days to the same two budgets.
        let mut entries = MAX_RETRY_ENTRIES;
        let mut bytes = MAX_PENDING_PAGE_BYTES as u64;
        let mut reserve = |day: &CompletedDay| {
            if day.entries.len() > entries || day.bytes > bytes {
                return false;
            }
            entries -= day.entries.len();
            bytes -= day.bytes;
            true
        };
        if !self.days[..at].iter().all(&mut reserve) || !reserve(&candidate) {
            return;
        }
        self.days
            .retain(|day| day.entries.len() >= len || reserve(day));
        self.days.truncate(MAX_CACHED_DIRECTORIES - 1);
        self.days.insert(at, candidate);
    }
}

struct DatePins<'a> {
    namespace: &'a Namespace,
    plan: &'a DerivedPlan,
    space: &'a ItemSpaceKey,
    completed: Mutex<Option<CompletedDays>>,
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
        let mut completed = CompletedDays::new(target.version.clone());
        if let Some(mut previous) = previous
            && previous.version.epoch == target.version.epoch
            && previous.version.change_head < target.version.change_head
        {
            // Only the installed generation's plan decides what to rebuild.
            // The shorter retry window can prove some of that work reusable.
            previous
                .days
                .retain(|day| dirty_directories.contains(&day.directory.key));
            if !previous.days.is_empty()
                && let Ok(clean) = self
                    .pins
                    .namespace
                    .retry_unchanged_days(
                        plan,
                        previous.days.iter().map(|day| &day.directory),
                        &previous.version,
                        target,
                        snapshot,
                    )
                    .await
            {
                previous
                    .days
                    .retain(|day| clean.contains(&day.directory.key));
                completed.days = previous.days;
            }
        }
        if let Ok(mut slot) = self.pins.completed.lock() {
            *slot = Some(completed);
            let _ = self.approved.set(target.version.clone());
        }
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
        let completed = slot
            .as_ref()
            .filter(|set| Some(&set.version) == self.approved.get())?;
        completed
            .days
            .iter()
            .find(|day| day.directory == *directory)
            .map(|day| day.entries.clone())
    }

    pub(super) fn remember(&self, key: &DirectoryKey, row: CachedDirectory) {
        // Only direct day listings of this preset can enter the cache. The
        // transparent video branch produces public members and a fixed folder.
        if key.groups.len() != 1
            || !matches!(
                key.groups[0].value,
                GroupValue::Date {
                    key: DateGroupKey::Day { .. }
                }
            )
        {
            return;
        }
        #[cfg(test)]
        if let Some(probe) = self.pins.namespace.retry_probe.get()
            && let GroupValue::Date { key } = key.groups[0].value
        {
            probe.materialized.lock().unwrap().push(key);
        }
        if let Some(version) = self.approved.get()
            && let Ok(mut slot) = self.pins.completed.lock()
            && let Some(set) = slot.as_mut()
            && set.version == *version
        {
            set.insert(row);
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
    pub(super) materialized: Mutex<Vec<DateGroupKey>>,
    pub(super) pause_retries: Mutex<BTreeSet<usize>>,
    pub(super) proofs: Mutex<Vec<(u64, u64)>>,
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
        let retry = self.builds.lock().unwrap().len();
        if first || self.pause_retries.lock().unwrap().remove(&retry) {
            self.arrived.notify_one();
            self.resume.notified().await;
        }
    }
}
