//! Product derived-mount adapter over the mount host's version-checked live input.
//! Acquisition, retirement, native publication and refresh belong to MountHost.
use super::trash::Authority;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
#[cfg(test)]
use std::sync::atomic::{AtomicUsize, Ordering};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    error::Error as _,
    io::{BufReader, BufWriter, Read, Seek, SeekFrom, Write},
    sync::{Arc, Mutex},
};
use trove_core::library::views::{
    DEFAULT_MATERIALIZE_MEMORY_BUDGET_BYTES, DirectoryKey, EntryIdentity, MaterializeBudget,
    MaterializedDirectory, ViewCompilationCache, ViewCompiler, ViewEntry, ViewGeneration, ViewPlan,
    ViewReadSnapshot, ViewTarget,
    presets::{DATE_TYPE_VIEW, SIMILAR_MEDIA_VIEW},
};
use weft_core::{ConnectError, ErrorCode, service::Owner};
use weft_mount_catalog::{
    CatalogError, CatalogResult, DerivedBinding, DerivedDirectory, DerivedEntry, DerivedFuture,
    DerivedInputVersion, DerivedMount, DerivedNamespace, DerivedPage, DerivedPlan, DerivedRefresh,
    DerivedSnapshot, DerivedTarget, EntryStamp, GenerationPublication, MAX_DERIVED_KEY_BYTES,
    MAX_DERIVED_PAGE_BYTES, MAX_DERIVED_PLAN_BYTES, OccurrenceId, compute_derived_plan_digest,
};
use weft_storage::{
    ItemReadSnapshot,
    items::{ItemError, ItemReadVersion, ItemSpaceKey},
};

pub(super) mod observation;
pub use observation::{observation_key, view_category};
pub(super) mod pacing;
pub(super) mod recent;
mod refresh;
mod retry;
pub(super) mod rule_switch;
pub(super) mod startup;
#[cfg(test)]
mod tests;

pub use rule_switch::{
    can_defer_startup_rule_switch, compose_effective_path, is_publishable_mount,
    overlay_runtime_providers, publishable_mount, with_runtime_providers,
};

pub const FORMAT: u32 = 1;
const RATED_VIEW_ID: &str = "trove:rated";
const MAX_DIRECTORY_ENTRIES: u32 = 1_000_000;
const MAX_CACHED_DIRECTORIES: usize = 16;
#[cfg(not(test))]
const MAX_CACHED_ENTRIES: usize = 250_000;
// Two full pages let the paging regression cross the budget in SQLite.
#[cfg(test)]
const MAX_CACHED_ENTRIES: usize = 256;
/// Hard in-memory byte cap for cached pending directory materializations so
/// wide directories across concurrent views cannot blow host RSS.
pub const MAX_PENDING_PAGE_BYTES: usize = DEFAULT_MATERIALIZE_MEMORY_BUDGET_BYTES;
const MAX_CURSOR_BYTES: usize = 4096;
const SPILL_BLOCK_ENTRIES: usize = 128;
const SPILL_IO_BUFFER_BYTES: usize = 16 * 1024;

struct SpillState {
    file: std::fs::File,
    byte_offset: u64,
    next_entry: usize,
}

/// Generation-scoped anonymous spill file holding serialized `DerivedEntry` rows
/// for directories that exceed `MAX_PENDING_PAGE_BYTES`. Unlinked immediately on
/// creation via `tempfile::tempfile()` so disk space is reclaimed on drop or crash.
struct SpilledDirectory {
    len: usize,
    stored_bytes: u64,
    /// Byte offset of every `SPILL_BLOCK_ENTRIES`-th record for O(1) block seeks.
    block_offsets: Vec<u64>,
    state: Mutex<SpillState>,
}

impl SpilledDirectory {
    fn from_entries(entries: &[DerivedEntry]) -> CatalogResult<Self> {
        let mut writer = SpillWriter::new()?;
        for item in entries {
            writer.push(item)?;
        }
        writer.finish()
    }

    fn memory_bytes(&self) -> usize {
        std::mem::size_of::<Self>().saturating_add(
            self.block_offsets
                .len()
                .saturating_mul(std::mem::size_of::<u64>()),
        )
    }

    fn read_range(&self, start: usize, end: usize) -> CatalogResult<Vec<DerivedEntry>> {
        if start > end || end > self.len {
            return Err(CatalogError::Invalid);
        }
        if start == end {
            return Ok(Vec::new());
        }
        let mut state = self.state.lock().map_err(|_| CatalogError::Conflict)?;
        if state.next_entry != start {
            let block = start / SPILL_BLOCK_ENTRIES;
            let block_offset = *self
                .block_offsets
                .get(block)
                .ok_or(CatalogError::Conflict)?;
            state.byte_offset = block_offset;
            state.next_entry = block * SPILL_BLOCK_ENTRIES;
        }
        let mut byte_offset = state.byte_offset;
        let mut next_entry = state.next_entry;
        state
            .file
            .seek(SeekFrom::Start(byte_offset))
            .map_err(|_| CatalogError::Conflict)?;

        let mut reader = BufReader::with_capacity(SPILL_IO_BUFFER_BYTES, &mut state.file);

        while next_entry < start {
            let frame_len = read_spill_frame_len(&mut reader)?;
            reader
                .seek_relative(i64::from(frame_len))
                .map_err(|_| CatalogError::Conflict)?;
            byte_offset = byte_offset
                .checked_add(4 + u64::from(frame_len))
                .ok_or(CatalogError::Capacity)?;
            next_entry += 1;
        }

        let mut out = Vec::with_capacity(end - start);
        let mut buf = Vec::new();
        while next_entry < end {
            let frame_len = read_spill_frame_len(&mut reader)?;
            buf.resize(frame_len as usize, 0);
            reader
                .read_exact(&mut buf)
                .map_err(|_| CatalogError::Conflict)?;
            let item: DerivedEntry =
                serde_json::from_slice(&buf).map_err(|_| CatalogError::Conflict)?;
            out.push(item);
            byte_offset = byte_offset
                .checked_add(4 + u64::from(frame_len))
                .ok_or(CatalogError::Capacity)?;
            next_entry += 1;
        }
        drop(reader);
        state.byte_offset = byte_offset;
        state.next_entry = next_entry;
        Ok(out)
    }
}

fn read_spill_frame_len(reader: &mut impl Read) -> CatalogResult<u32> {
    let mut header = [0u8; 4];
    reader
        .read_exact(&mut header)
        .map_err(|_| CatalogError::Conflict)?;
    let len = u32::from_le_bytes(header);
    if len as usize > MAX_DERIVED_PAGE_BYTES {
        return Err(CatalogError::Conflict);
    }
    Ok(len)
}

struct SpillWriter {
    writer: BufWriter<std::fs::File>,
    bytes_written: u64,
    entries_written: usize,
    block_offsets: Vec<u64>,
    scratch: Vec<u8>,
}

impl SpillWriter {
    fn new() -> CatalogResult<Self> {
        let file = tempfile::tempfile().map_err(|_| CatalogError::Conflict)?;
        Ok(Self {
            writer: BufWriter::with_capacity(SPILL_IO_BUFFER_BYTES, file),
            bytes_written: 0,
            entries_written: 0,
            block_offsets: Vec::new(),
            scratch: Vec::new(),
        })
    }

    fn push(&mut self, item: &DerivedEntry) -> CatalogResult<()> {
        if self.entries_written.is_multiple_of(SPILL_BLOCK_ENTRIES) {
            self.block_offsets.push(self.bytes_written);
        }
        self.scratch.clear();
        serde_json::to_writer(&mut self.scratch, item).map_err(|_| CatalogError::Invalid)?;
        let len = u32::try_from(self.scratch.len()).map_err(|_| CatalogError::Capacity)?;
        if len as usize > MAX_DERIVED_PAGE_BYTES {
            return Err(CatalogError::Capacity);
        }
        self.writer
            .write_all(&len.to_le_bytes())
            .map_err(|_| CatalogError::Conflict)?;
        self.writer
            .write_all(&self.scratch)
            .map_err(|_| CatalogError::Conflict)?;
        self.bytes_written = self
            .bytes_written
            .checked_add(4 + u64::from(len))
            .ok_or(CatalogError::Capacity)?;
        self.entries_written += 1;
        Ok(())
    }

    fn finish(mut self) -> CatalogResult<SpilledDirectory> {
        self.writer.flush().map_err(|_| CatalogError::Conflict)?;
        let mut file = self
            .writer
            .into_inner()
            .map_err(|_| CatalogError::Conflict)?;
        file.seek(SeekFrom::Start(0))
            .map_err(|_| CatalogError::Conflict)?;
        Ok(SpilledDirectory {
            len: self.entries_written,
            stored_bytes: self.bytes_written,
            block_offsets: self.block_offsets,
            state: Mutex::new(SpillState {
                file,
                byte_offset: 0,
                next_entry: 0,
            }),
        })
    }
}

#[derive(Clone)]
enum CachedEntries {
    Memory(Arc<Vec<DerivedEntry>>),
    Spilled(Arc<SpilledDirectory>),
}

impl CachedEntries {
    fn len(&self) -> usize {
        match self {
            Self::Memory(entries) => entries.len(),
            Self::Spilled(spilled) => spilled.len,
        }
    }

    fn is_spilled(&self) -> bool {
        matches!(self, Self::Spilled(_))
    }

    #[cfg(test)]
    fn ptr_eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Memory(a), Self::Memory(b)) => Arc::ptr_eq(a, b),
            (Self::Spilled(a), Self::Spilled(b)) => Arc::ptr_eq(a, b),
            _ => false,
        }
    }
}

struct CachedDirectory {
    generation_id: String,
    version: ViewGeneration,
    directory: DerivedDirectory,
    entries: CachedEntries,
    bytes: usize,
}

impl CachedDirectory {
    fn new(
        generation_id: String,
        version: ViewGeneration,
        directory: DerivedDirectory,
        entries: Arc<Vec<DerivedEntry>>,
    ) -> Self {
        let bytes = cached_directory_bytes(&generation_id, &version, &directory, &entries);
        Self {
            generation_id,
            version,
            directory,
            entries: CachedEntries::Memory(entries),
            bytes,
        }
    }

    fn spilled(
        generation_id: String,
        version: ViewGeneration,
        directory: DerivedDirectory,
        spilled: Arc<SpilledDirectory>,
    ) -> Self {
        let bytes = cached_directory_overhead(&generation_id, &version, &directory)
            .saturating_add(spilled.memory_bytes());
        Self {
            generation_id,
            version,
            directory,
            entries: CachedEntries::Spilled(spilled),
            bytes,
        }
    }

    fn len(&self) -> usize {
        self.entries.len()
    }
}

fn derived_entry_bytes(entry: &DerivedEntry) -> usize {
    let target = match &entry.target {
        DerivedTarget::Directory(dir) => dir.key.len(),
        DerivedTarget::File {
            canonical_item_id,
            file,
        } => canonical_item_id.len() + file.hash.len() + file.media_type.len(),
        DerivedTarget::MemberFile {
            member_id,
            canonical_item_id,
            file,
        } => member_id.len() + canonical_item_id.len() + file.hash.len() + file.media_type.len(),
        DerivedTarget::GuardedFile {
            object_id,
            access_key,
            file,
        } => object_id.len() + access_key.len() + file.hash.len() + file.media_type.len(),
    };
    std::mem::size_of::<DerivedEntry>() + entry.identity.len() + entry.name.len() + target
}

fn cached_directory_overhead(
    generation_id: &str,
    version: &ViewGeneration,
    directory: &DerivedDirectory,
) -> usize {
    std::mem::size_of::<CachedDirectory>()
        + generation_id.len()
        + version.epoch.len()
        + version.plan.len()
        + directory.key.len()
}

fn cached_directory_bytes(
    generation_id: &str,
    version: &ViewGeneration,
    directory: &DerivedDirectory,
    entries: &[DerivedEntry],
) -> usize {
    let overhead = cached_directory_overhead(generation_id, version, directory);
    entries.iter().fold(overhead, |acc, entry| {
        acc.saturating_add(derived_entry_bytes(entry))
    })
}

#[allow(clippy::too_many_arguments)]
fn materialize_for_cache(
    materialized: MaterializedDirectory,
    key: &DirectoryKey,
    offset: usize,
    end: usize,
    generation_id: String,
    version: ViewGeneration,
    directory: DerivedDirectory,
    max_bytes: usize,
) -> CatalogResult<(Vec<DerivedEntry>, CachedDirectory)> {
    let overhead = cached_directory_overhead(&generation_id, &version, &directory);
    let mut in_memory = Vec::new();
    let mut in_memory_bytes = overhead;
    let stats = materialized.stats();
    let mut spill: Option<SpillWriter> = if stats.entries_spilled {
        Some(SpillWriter::new()?)
    } else {
        None
    };
    let mut page_entries = Vec::with_capacity(end.saturating_sub(offset));

    let mut append = |cursor: usize, chunk: Vec<ViewEntry>| -> CatalogResult<()> {
        for (rel, value) in chunk.into_iter().enumerate() {
            let index = cursor + rel;
            let item = entry(value, key)?;
            if index >= offset && index < end {
                page_entries.push(item.clone());
            }
            if let Some(writer) = &mut spill {
                writer.push(&item)?;
            } else {
                let next_bytes = in_memory_bytes.saturating_add(derived_entry_bytes(&item));
                if next_bytes > max_bytes {
                    let mut writer = SpillWriter::new()?;
                    for existing in in_memory.drain(..) {
                        writer.push(&existing)?;
                    }
                    in_memory = Vec::new();
                    writer.push(&item)?;
                    spill = Some(writer);
                } else {
                    in_memory_bytes = next_bytes;
                    in_memory.push(item);
                }
            }
        }
        Ok(())
    };

    if stats.entries_spilled || stats.overrides_spilled {
        let mut cursor = 0;
        while cursor < materialized.len() {
            let chunk = materialized
                .read_page(cursor, SPILL_BLOCK_ENTRIES)
                .map_err(catalog_error)?;
            if chunk.is_empty() {
                return Err(CatalogError::Conflict);
            }
            let len = chunk.len();
            append(cursor, chunk)?;
            cursor += len;
        }
    } else {
        // Both backings are resident. Move their entries into the cache instead
        // of cloning every identity, summary and file before conversion.
        append(0, materialized.into_vec().map_err(catalog_error)?)?;
    }

    let cached = match spill {
        Some(writer) => CachedDirectory::spilled(
            generation_id,
            version,
            directory,
            Arc::new(writer.finish()?),
        ),
        None => CachedDirectory::new(generation_id, version, directory, Arc::new(in_memory)),
    };
    Ok((page_entries, cached))
}

struct PendingPages {
    ordinary: VecDeque<CachedDirectory>,
    // One continuation can retain up to MAX_DIRECTORY_ENTRIES (in memory within
    // `max_bytes`, or spilled to an anonymous tempfile when exceeding `max_bytes`).
    // Ordinary child directories use their own budget during depth-first traversal.
    oversized: Option<CachedDirectory>,
    max_directories: usize,
    max_entries: usize,
    max_bytes: usize,
}

impl Default for PendingPages {
    fn default() -> Self {
        Self::with_limits(
            MAX_CACHED_DIRECTORIES,
            MAX_CACHED_ENTRIES,
            MAX_PENDING_PAGE_BYTES,
        )
    }
}

impl PendingPages {
    fn with_limits(max_directories: usize, max_entries: usize, max_bytes: usize) -> Self {
        Self {
            ordinary: VecDeque::new(),
            oversized: None,
            max_directories,
            max_entries,
            max_bytes,
        }
    }

    fn iter(&self) -> impl Iterator<Item = &CachedDirectory> {
        self.ordinary.iter().chain(self.oversized.iter())
    }

    fn take(&mut self, matches: impl Fn(&CachedDirectory) -> bool) -> Option<CachedDirectory> {
        if self.oversized.as_ref().is_some_and(&matches) {
            return self.oversized.take();
        }
        let index = self.ordinary.iter().position(matches)?;
        self.ordinary.remove(index)
    }

    fn ordinary_bytes(&self) -> usize {
        self.ordinary
            .iter()
            .fold(0usize, |acc, row| acc.saturating_add(row.bytes))
    }

    fn oversized_bytes(&self) -> usize {
        self.oversized.as_ref().map_or(0, |row| row.bytes)
    }

    fn total_bytes(&self) -> usize {
        self.ordinary_bytes().saturating_add(self.oversized_bytes())
    }

    fn retain(&mut self, mut keep: impl FnMut(&CachedDirectory) -> bool) {
        self.ordinary.retain(&mut keep);
        if self.oversized.as_ref().is_some_and(|row| !keep(row)) {
            self.oversized = None;
        }
    }

    fn insert(&mut self, mut directory: CachedDirectory) -> CatalogResult<()> {
        // Spill any single in-memory directory exceeding `max_bytes` so subsequent
        // pages resume sequentially from the anonymous spill file without
        // rematerializing or exceeding host RSS bounds.
        if directory.bytes > self.max_bytes
            && let CachedEntries::Memory(entries) = &directory.entries
        {
            let spilled = Arc::new(SpilledDirectory::from_entries(entries)?);
            directory = CachedDirectory::spilled(
                directory.generation_id,
                directory.version,
                directory.directory,
                spilled,
            );
        }
        let len = directory.len();
        if directory.entries.is_spilled() || len > self.max_entries {
            let mut ordinary_bytes = self.ordinary_bytes();
            while ordinary_bytes.saturating_add(directory.bytes) > self.max_bytes {
                let Some(oldest) = self.ordinary.pop_front() else {
                    break;
                };
                ordinary_bytes = ordinary_bytes.saturating_sub(oldest.bytes);
            }
            self.oversized = Some(directory);
            return Ok(());
        }
        let mut total_entries = len
            + self
                .ordinary
                .iter()
                .map(CachedDirectory::len)
                .sum::<usize>();
        let mut total_bytes = self.total_bytes().saturating_add(directory.bytes);
        while self.ordinary.len() >= self.max_directories
            || total_entries > self.max_entries
            || total_bytes > self.max_bytes
        {
            if let Some(oldest) = self.ordinary.pop_front() {
                total_entries -= oldest.len();
                total_bytes = total_bytes.saturating_sub(oldest.bytes);
            } else if let Some(oversized) = self.oversized.take() {
                total_bytes = total_bytes.saturating_sub(oversized.bytes);
            } else {
                return Err(CatalogError::Conflict);
            }
        }
        self.ordinary.push_back(directory);
        Ok(())
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct PageCursor {
    generation_id: String,
    version: ViewGeneration,
    offset: u32,
    position_digest: String,
}

impl PageCursor {
    fn position_digest(directory: &DerivedDirectory, offset: u32) -> String {
        let mut hash = blake3::Hasher::new();
        hash.update(&offset.to_le_bytes());
        hash.update(&directory.key);
        hash.finalize().to_hex().to_string()
    }

    fn offset(
        after: &str,
        binding: &DerivedBinding,
        plan: &ViewPlan,
        directory: &DerivedDirectory,
    ) -> CatalogResult<usize> {
        if after.is_empty() {
            return Ok(0);
        }
        let cursor: Self = decode(after.as_bytes(), MAX_CURSOR_BYTES)?;
        canonical_uuid(&cursor.generation_id)?;
        weft_storage::items::ItemReadVersion {
            epoch: cursor.version.epoch.clone(),
            change_head: cursor.version.change_head,
        }
        .validate()
        .map_err(|_| CatalogError::Invalid)?;
        if cursor.offset == 0
            || cursor.version.plan.len() != 64
            || !cursor
                .version
                .plan
                .bytes()
                .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
            || cursor.position_digest != Self::position_digest(directory, cursor.offset)
        {
            return Err(CatalogError::Invalid);
        }
        if cursor.generation_id != binding.generation_id || cursor.version != plan.generation {
            return Err(CatalogError::StaleDirectory);
        }
        Ok(cursor.offset as usize)
    }
}

const MAX_PENDING_FAILURES: usize = 64;

/// Structured failure metadata captured when derived planning or materialization
/// fails so `mount.rs` logs the view category, generation, stage, and error class
/// and scopes orphan cleanup strictly to the failed boundary.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct DerivedFailureContext {
    pub stage: &'static str,
    pub generation_id: Option<String>,
    pub view_name: Option<String>,
    pub plan_digest: Option<String>,
    pub root_key: Option<Vec<u8>>,
    pub error: &'static str,
}

pub(super) struct ActiveGenerationGuard<'a> {
    namespace: &'a Namespace,
    generation_id: String,
}

impl Drop for ActiveGenerationGuard<'_> {
    fn drop(&mut self) {
        if let Ok(mut active) = self.namespace.active_generations.lock() {
            active.remove(&self.generation_id);
        }
    }
}

struct UnpinnedCompilationCache {
    generation_id: String,
    space: ItemSpaceKey,
    version: ItemReadVersion,
    cache: Arc<ViewCompilationCache>,
}

/// The caller already owns this Owner. No Store, task, token or registry is opened.
pub struct Namespace {
    owner: Arc<Owner>,
    authority: Option<Authority>,
    pacer: Option<Arc<pacing::RefreshPacer>>,
    derived_activity: Option<Arc<crate::search_warmup::DerivedActivity>>,
    file_http: Option<Arc<Mutex<Option<weft_core::file_http::FileHttp>>>>,
    pub(super) recent_changes: tokio::sync::Notify,
    pub(super) rule_changes: tokio::sync::Notify,
    pending_pages: Mutex<PendingPages>,
    page_progress: observation::PageProgress,
    unpinned_cache: Mutex<Option<UnpinnedCompilationCache>>,
    active_generations: Mutex<BTreeSet<String>>,
    boundary_locks: Mutex<BTreeMap<String, Arc<tokio::sync::Mutex<()>>>>,
    pending_failures: Mutex<VecDeque<DerivedFailureContext>>,
    #[cfg(test)]
    materializations: AtomicUsize,
    #[cfg(test)]
    pinned_page_decodes: AtomicUsize,
    #[cfg(test)]
    retry_probe: std::sync::OnceLock<retry::Probe>,
}

struct PinnedViewReader<'a> {
    namespace: &'a Namespace,
    reads: ViewReadSnapshot,
    page_plan: Mutex<Option<(DerivedBinding, Arc<ViewPlan>)>>,
    retry: Option<retry::Attempt<'a>>,
    native: Mutex<Option<Arc<refresh::native::Ancestors>>>,
    _foreground_guard: Option<pacing::ForegroundRefreshGuard>,
    _activity: Option<crate::search_warmup::OwnedDerivedActivityGuard>,
}

impl Namespace {
    pub fn new(owner: Arc<Owner>) -> Self {
        Self::with_authority(owner, None)
    }

    /// Bind managed operations to the authority of the selected volume.
    pub fn for_mount(
        owner: Arc<Owner>,
        management: Arc<trove_management::Management>,
        remote: Option<&super::RemoteVolume>,
    ) -> Self {
        let authority = match remote {
            Some(volume) => volume.authority(),
            None => Some(Authority::Local(management)),
        };
        Self::with_authority(owner, authority)
    }

    pub(super) fn with_authority(owner: Arc<Owner>, authority: Option<Authority>) -> Self {
        Self {
            owner,
            authority,
            pacer: None,
            derived_activity: None,
            file_http: None,
            recent_changes: tokio::sync::Notify::new(),
            rule_changes: tokio::sync::Notify::new(),
            pending_pages: Mutex::default(),
            page_progress: observation::PageProgress::default(),
            unpinned_cache: Mutex::default(),
            active_generations: Mutex::default(),
            boundary_locks: Mutex::default(),
            pending_failures: Mutex::default(),
            #[cfg(test)]
            materializations: AtomicUsize::new(0),
            #[cfg(test)]
            pinned_page_decodes: AtomicUsize::new(0),
            #[cfg(test)]
            retry_probe: std::sync::OnceLock::new(),
        }
    }

    #[cfg(test)]
    fn materialization_count(&self) -> usize {
        self.materializations.load(Ordering::Relaxed)
    }

    pub(super) fn with_pacer(mut self, pacer: Arc<pacing::RefreshPacer>) -> Self {
        self.pacer = Some(pacer);
        self
    }

    pub(super) fn with_derived_activity(
        mut self,
        activity: Arc<crate::search_warmup::DerivedActivity>,
    ) -> Self {
        self.derived_activity = Some(activity);
        self
    }

    pub(super) fn with_file_http(
        mut self,
        file_http: Arc<Mutex<Option<weft_core::file_http::FileHttp>>>,
    ) -> Self {
        self.file_http = Some(file_http);
        self
    }

    pub(super) fn begin_derived_activity(
        &self,
    ) -> Option<crate::search_warmup::DerivedActivityGuard<'_>> {
        self.derived_activity
            .as_deref()
            .map(crate::search_warmup::DerivedActivity::begin)
    }

    pub(super) fn begin_derived_activity_owned(
        &self,
    ) -> Option<crate::search_warmup::OwnedDerivedActivityGuard> {
        self.derived_activity
            .as_ref()
            .map(crate::search_warmup::DerivedActivity::begin_owned)
    }

    fn unpinned_cache_for(&self, binding: &DerivedBinding) -> Arc<ViewCompilationCache> {
        let mut slot = self
            .unpinned_cache
            .lock()
            .expect("derived unpinned compilation cache");
        if let Some(existing) = slot.as_ref()
            && existing.generation_id == binding.generation_id
            && existing.space == binding.input.space
            && existing.version == binding.input.version
        {
            return existing.cache.clone();
        }
        let cache = Arc::new(ViewCompilationCache::default());
        *slot = Some(UnpinnedCompilationCache {
            generation_id: binding.generation_id.clone(),
            space: binding.input.space.clone(),
            version: binding.input.version.clone(),
            cache: cache.clone(),
        });
        cache
    }

    fn clear_unpinned_cache_for(&self, generation_id: &str) {
        if let Ok(mut slot) = self.unpinned_cache.lock()
            && slot
                .as_ref()
                .is_some_and(|existing| existing.generation_id == generation_id)
        {
            *slot = None;
        }
    }

    pub(super) fn notify_immediate_flush(&self) {
        if let Some(pacer) = &self.pacer {
            pacer.notify_immediate_flush();
        }
    }

    pub(super) fn notify_rule_change(&self) {
        self.rule_changes.notify_one();
    }

    pub(super) fn track_active_generation(
        &self,
        generation_id: String,
    ) -> ActiveGenerationGuard<'_> {
        if let Ok(mut active) = self.active_generations.lock() {
            active.insert(generation_id.clone());
        }
        ActiveGenerationGuard {
            namespace: self,
            generation_id,
        }
    }

    pub(super) fn is_generation_active(&self, generation_id: &str) -> bool {
        self.active_generations
            .lock()
            .is_ok_and(|active| active.contains(generation_id))
    }

    pub(crate) fn boundary_lock(&self, boundary_id: &str) -> Arc<tokio::sync::Mutex<()>> {
        let mut locks = self
            .boundary_locks
            .lock()
            .expect("derived boundary lock table");
        locks
            .entry(boundary_id.to_owned())
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
            .clone()
    }

    pub(super) fn record_failure(
        &self,
        stage: &'static str,
        generation_id: Option<String>,
        view_name: Option<String>,
        plan: Option<&DerivedPlan>,
        error: &CatalogError,
    ) {
        if let Ok(mut queue) = self.pending_failures.lock() {
            while queue.len() >= MAX_PENDING_FAILURES {
                queue.pop_front();
            }
            queue.push_back(DerivedFailureContext {
                stage,
                generation_id,
                view_name,
                plan_digest: plan.map(|p| p.digest.clone()),
                root_key: plan.map(|p| p.root.key.clone()),
                error: super::observation::catalog_error_kind(error),
            });
        }
    }

    pub(crate) fn drain_failures(&self) -> Vec<DerivedFailureContext> {
        self.pending_failures
            .lock()
            .map(|mut queue| queue.drain(..).collect())
            .unwrap_or_default()
    }

    pub(super) fn manages_files(&self) -> bool {
        self.authority.is_some()
    }

    fn compiler<'a>(
        &self,
        input: &DerivedInputVersion,
        snapshot: Option<&'a ItemReadSnapshot>,
    ) -> ViewCompiler<'a> {
        match snapshot {
            Some(reads) => ViewCompiler::pinned(reads, input.space.clone()),
            None => ViewCompiler::new(
                self.owner.clone(),
                input.space.clone(),
                input.version.clone(),
            ),
        }
    }

    fn pin_view<'a>(
        &'a self,
        encoded: &'a DerivedPlan,
        space: &'a ItemSpaceKey,
        retry: Option<retry::Attempt<'a>>,
    ) -> DerivedFuture<'a, Option<DerivedSnapshot<'a>>> {
        Box::pin(async move {
            if encoded.format != FORMAT {
                return Ok(None);
            }
            let activity = self.begin_derived_activity_owned();
            let priority = view_refresh_priority(encoded);
            if let Some(pacer) = &self.pacer {
                pacer
                    .wait_before_pin(&encoded.digest, priority, space)
                    .await;
            }
            if priority != pacing::ViewRefreshPriority::Foreground {
                return Ok(None);
            }
            let foreground_guard = self.pacer.as_ref().map(|pacer| pacer.enter_foreground());
            let key = space.clone();
            let reads = self
                .owner
                .storage(move |store| Box::pin(async move { Ok(store.pin_item_reads(&key).await) }))
                .await
                .map_err(catalog_error)??;
            Ok(Some(DerivedSnapshot {
                input: DerivedInputVersion {
                    space: space.clone(),
                    version: reads.version().clone(),
                },
                reader: Box::new(PinnedViewReader {
                    namespace: self,
                    reads: ViewReadSnapshot::new(reads),
                    page_plan: Mutex::default(),
                    retry,
                    native: Mutex::default(),
                    _foreground_guard: foreground_guard,
                    _activity: activity,
                }),
            }))
        })
    }

    async fn prepare_view(
        &self,
        encoded: &DerivedPlan,
        input: &DerivedInputVersion,
        snapshot: Option<&ItemReadSnapshot>,
    ) -> CatalogResult<DerivedPlan> {
        let _activity = self.begin_derived_activity();
        let result = async {
            let stored = decode_stored_plan(encoded)?;
            let plan = stored
                .plan
                .with_input_version(&input.space, &input.version)
                .map_err(catalog_error)?;
            let root: DirectoryKey = decode(&encoded.root.key, MAX_DERIVED_KEY_BYTES)?;
            self.compiler(input, snapshot)
                .views(&plan)
                .map_err(catalog_error)?
                .validate_directory(&plan.definition.identity, &root)
                .await
                .map_err(catalog_error)?;
            let prepared = encode_stored_plan(
                &plan,
                &root,
                stored.view_item_id.as_deref(),
                &stored.subroot,
                &stored.selection_path,
            )?;
            if prepared.digest != encoded.digest || prepared.root != encoded.root {
                return Err(CatalogError::Conflict);
            }
            Ok(prepared)
        }
        .await;
        if let Err(error) = &result {
            self.record_failure("prepare", None, plan_view_id(encoded), Some(encoded), error);
        }
        result
    }

    async fn directory_page(
        &self,
        binding: &DerivedBinding,
        directory: &DerivedDirectory,
        after: &str,
        limit: u32,
        snapshot: Option<&PinnedViewReader<'_>>,
    ) -> CatalogResult<DerivedPage> {
        let _activity = self.begin_derived_activity();
        let _active = self.track_active_generation(binding.generation_id.clone());
        if after.is_empty() && directory == &binding.plan.root {
            self.page_progress.start(binding);
        }
        let result =
            Box::pin(self.directory_page_inner(binding, directory, after, limit, snapshot)).await;
        if let Err(error) = &result {
            self.page_progress.failed(binding, error);
            self.record_failure(
                "page",
                Some(binding.generation_id.clone()),
                plan_view_id(&binding.plan),
                Some(&binding.plan),
                error,
            );
        }
        result.map(|(page, end, total)| {
            self.page_progress.read(binding, &page, end, total);
            page
        })
    }

    async fn directory_page_inner(
        &self,
        binding: &DerivedBinding,
        directory: &DerivedDirectory,
        after: &str,
        limit: u32,
        snapshot: Option<&PinnedViewReader<'_>>,
    ) -> CatalogResult<(DerivedPage, usize, usize)> {
        if !(1..=128).contains(&limit) || after.len() > MAX_CURSOR_BYTES {
            return Err(CatalogError::Invalid);
        }
        canonical_uuid(&binding.generation_id)?;
        // The digest alone does not identify the serialized plan or its input.
        let cached_plan = snapshot.and_then(|reader| {
            let slot = reader.page_plan.lock().ok()?;
            let (saved, plan) = slot.as_ref()?;
            (saved == binding).then(|| Arc::clone(plan))
        });
        let mut decoded = None;
        let plan = match cached_plan.as_deref() {
            Some(plan) => plan,
            None => {
                #[cfg(test)]
                if snapshot.is_some() {
                    self.pinned_page_decodes.fetch_add(1, Ordering::Relaxed);
                }
                decoded.insert(decode_plan(&binding.plan)?)
            }
        };
        let key = directory_key(plan, &binding.plan.root, directory)?;
        let offset = PageCursor::offset(after, binding, plan, directory)?;
        let unpinned = snapshot.is_none().then(|| self.unpinned_cache_for(binding));
        let compiler = match (snapshot, unpinned.as_deref()) {
            (Some(reads), _) => {
                ViewCompiler::pinned_for_compilation(&reads.reads, binding.input.space.clone())
            }
            (None, Some(cache)) => ViewCompiler::with_cache(
                self.owner.clone(),
                binding.input.space.clone(),
                binding.input.version.clone(),
                cache,
            ),
            (None, None) => self.compiler(&binding.input, None),
        };
        let mut views = compiler.views(plan).map_err(catalog_error)?;
        let native = snapshot.and_then(|pinned| {
            pinned
                .native
                .lock()
                .ok()?
                .as_ref()
                .filter(|cache| {
                    cache.plan == binding.plan
                        && binding.input.version == *pinned.reads.items().version()
                })
                .cloned()
        });
        if let Some(ancestors) = &native {
            views = views.with_retained_group_mtimes(&ancestors.mtimes);
        }
        let cache = || {
            self.pending_pages
                .lock()
                .map_err(|_| CatalogError::Conflict)
        };
        let matches = |row: &CachedDirectory| {
            row.generation_id == binding.generation_id
                && row.directory == *directory
                && row.version == plan.generation
        };
        let retry = snapshot
            .and_then(|pinned| pinned.retry.as_ref())
            .filter(|attempt| attempt.accepts(binding));
        let cached = cache()?
            .iter()
            .find(|row| matches(row))
            .map(|row| row.entries.clone())
            .or_else(|| retry?.entries(directory))
            .or_else(|| native.as_ref()?.directories.get(&directory.key).cloned());
        let was_cached = cached.is_some();
        let (page_entries, total, cache_candidate) = match cached {
            Some(cached_entries) => {
                views.check_read_state(plan).await.map_err(catalog_error)?;
                let total = cached_entries.len();
                if offset > total {
                    return Err(CatalogError::Invalid);
                }
                let end = (offset + limit as usize).min(total);
                let page_entries = match cached_entries {
                    CachedEntries::Memory(entries) => entries[offset..end].to_vec(),
                    CachedEntries::Spilled(spilled) => {
                        tokio::task::spawn_blocking(move || spilled.read_range(offset, end))
                            .await
                            .map_err(|_| CatalogError::Conflict)??
                    }
                };
                (page_entries, total, None)
            }
            None => {
                #[cfg(test)]
                self.materializations.fetch_add(1, Ordering::Relaxed);
                let max_bytes = cache()?.max_bytes;
                let materialized = Box::pin(views.materialize_directory_bounded(
                    &plan.definition.identity,
                    &key,
                    &plan.generation,
                    MaterializeBudget::new(MAX_DIRECTORY_ENTRIES, max_bytes),
                ))
                .await
                .map_err(catalog_error)?;
                let total = materialized.len();
                #[cfg(test)]
                if key.groups.len() == 1
                    && total > limit as usize
                    && let Some(probe) = self.retry_probe.get()
                {
                    probe.day_reads.fetch_add(1, Ordering::Relaxed);
                }
                if offset > total {
                    return Err(CatalogError::Invalid);
                }
                let end = (offset + limit as usize).min(total);
                if end == total {
                    let stats = materialized.stats();
                    let spilled = stats.entries_spilled || stats.overrides_spilled;
                    let key_clone = key.clone();
                    let read_slice = move || -> CatalogResult<Vec<DerivedEntry>> {
                        let raw = if offset == 0 && !spilled {
                            materialized.into_vec()
                        } else {
                            materialized.read_page(offset, end - offset)
                        }
                        .map_err(catalog_error)?;
                        raw.into_iter()
                            .map(|value| entry(value, &key_clone))
                            .collect()
                    };
                    let page_entries = if spilled {
                        tokio::task::spawn_blocking(read_slice)
                            .await
                            .map_err(|_| CatalogError::Conflict)??
                    } else {
                        read_slice()?
                    };
                    (page_entries, total, None)
                } else {
                    let generation_id = binding.generation_id.clone();
                    let version = plan.generation.clone();
                    let directory_clone = directory.clone();
                    let key_clone = key.clone();
                    let (page_entries, cached_dir) = tokio::task::spawn_blocking(move || {
                        materialize_for_cache(
                            materialized,
                            &key_clone,
                            offset,
                            end,
                            generation_id,
                            version,
                            directory_clone,
                            max_bytes,
                        )
                    })
                    .await
                    .map_err(|_| CatalogError::Conflict)??;
                    (page_entries, total, Some(cached_dir))
                }
            }
        };
        let end = (offset + limit as usize).min(total);
        let has_more = end < total;
        let through = if has_more {
            let offset = u32::try_from(end).map_err(|_| CatalogError::Capacity)?;
            serde_json::to_string(&PageCursor {
                generation_id: binding.generation_id.clone(),
                version: plan.generation.clone(),
                offset,
                position_digest: PageCursor::position_digest(directory, offset),
            })
            .map_err(|_| CatalogError::Invalid)?
        } else {
            String::new()
        };
        let result = DerivedPage {
            entries: page_entries,
            through,
            has_more,
        };
        if result.entries.len() > limit as usize
            || (has_more && (result.through.is_empty() || result.through == after))
        {
            return Err(CatalogError::Conflict);
        }
        encode(&result, MAX_DERIVED_PAGE_BYTES)?;

        // DFS visits single-page children between their parent's pages. Only
        // directories with a pending continuation consume a cache slot.
        if !has_more && was_cached {
            let completed = cache()?.take(matches);
            if let (Some(attempt), Some(row)) = (retry, completed) {
                attempt.remember(&key, row);
            }
            #[cfg(test)]
            if offset > 0
                && let Some(probe) = self.retry_probe.get()
                && let Some(entries) = retry.and_then(|attempt| attempt.entries(directory))
            {
                probe.last_page(entries).await;
            }
        } else if let Some(cached_dir) = cache_candidate {
            let mut cache = cache()?;
            if !cache.iter().any(matches) {
                cache.insert(cached_dir)?;
            }
        }
        // A failed page must leave the last successful binding intact.
        if let (Some(reader), Some(plan)) = (snapshot, decoded)
            && let Ok(mut slot) = reader.page_plan.lock()
        {
            *slot = Some((binding.clone(), Arc::new(plan)));
        }
        Ok((result, end, total))
    }
}

/// Compute the peer-identical, input-version-independent `DerivedPlan::digest`
/// directly from `ViewPlan::digest_inputs()` so `trove-core` and `trove-host`
/// produce byte-identical digests across peers.
pub fn compute_view_plan_digest(plan: &ViewPlan, root: &DirectoryKey) -> CatalogResult<String> {
    plan.node(root).map_err(catalog_error)?;
    let root_dir = DerivedDirectory {
        key: encode(root, MAX_DERIVED_KEY_BYTES)?,
    };
    let inputs = plan.digest_inputs().map_err(catalog_error)?;
    let components = inputs.component_refs();
    compute_derived_plan_digest(
        FORMAT,
        &root_dir,
        &inputs.definition_bytes,
        &inputs.renderer_version,
        &components,
    )
}

fn is_rated_view_id(view_id: &str) -> bool {
    view_id == RATED_VIEW_ID || view_id.ends_with(":rated") || view_id.contains(":rated:")
}

#[derive(Clone, Copy, Debug)]
struct CachedPlanHints {
    #[cfg(test)]
    is_partitioned: bool,
    live_directories: bool,
    retry_days: bool,
    priority: pacing::ViewRefreshPriority,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct PlanHintsKey {
    format: u32,
    bytes_hash: [u8; 32],
    root_hash: [u8; 32],
    digest: String,
}

const MAX_CACHED_PLAN_HINTS: usize = 64;

fn cached_plan_hints(encoded: &DerivedPlan) -> Option<CachedPlanHints> {
    if encoded.format != FORMAT {
        return None;
    }
    static CACHE: std::sync::OnceLock<Mutex<VecDeque<(PlanHintsKey, CachedPlanHints)>>> =
        std::sync::OnceLock::new();
    let key = PlanHintsKey {
        format: encoded.format,
        bytes_hash: *blake3::hash(&encoded.bytes).as_bytes(),
        root_hash: *blake3::hash(&encoded.root.key).as_bytes(),
        digest: encoded.digest.clone(),
    };
    let cache = CACHE.get_or_init(|| Mutex::new(VecDeque::with_capacity(MAX_CACHED_PLAN_HINTS)));
    if let Ok(guard) = cache.lock()
        && let Some((_, hints)) = guard.iter().find(|(cached, _)| *cached == key)
    {
        return Some(*hints);
    }
    let plan = decode_plan(encoded).ok()?;
    let root: DirectoryKey = decode(&encoded.root.key, MAX_DERIVED_KEY_BYTES).ok()?;
    let is_partitioned = plan.is_partitioned(&root);
    // Flat similarity tier folders can hold tens of thousands of entries and
    // absorb large analyzer batches; keep CoW tier-scoped partial refreshes
    // and Foreground priority, but use atomic generation switches instead of
    // per-entry live FSKit mutations.
    let import_days = plan.has_partitioned_import_days(&root);
    let live_directories = import_days || plan.has_partitioned_native(&root);
    let priority = if is_partitioned || is_rated_view_id(&plan.definition.identity.id) {
        pacing::ViewRefreshPriority::Foreground
    } else {
        pacing::ViewRefreshPriority::Background
    };
    let hints = CachedPlanHints {
        #[cfg(test)]
        is_partitioned,
        live_directories,
        retry_days: import_days && plan.definition.identity.id == DATE_TYPE_VIEW,
        priority,
    };
    if let Ok(mut guard) = cache.lock()
        && !guard.iter().any(|(cached, _)| *cached == key)
    {
        if guard.len() >= MAX_CACHED_PLAN_HINTS {
            guard.pop_front();
        }
        guard.push_back((key, hints));
    }
    Some(hints)
}

#[cfg(test)]
pub(super) fn is_partitioned_plan(encoded: &DerivedPlan) -> bool {
    cached_plan_hints(encoded).is_some_and(|hints| hints.is_partitioned)
}

/// Strictly prioritize lightweight/high-frequency views (`rated`, `date-type`,
/// `native`) ahead of heavy background views (`imported-file`, `_objects`).
pub(super) fn view_refresh_priority(encoded: &DerivedPlan) -> pacing::ViewRefreshPriority {
    cached_plan_hints(encoded).map_or(pacing::ViewRefreshPriority::Background, |hints| {
        hints.priority
    })
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct StoredMountPlan {
    pub(super) plan: ViewPlan,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) view_item_id: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) subroot: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) selection_path: Vec<String>,
}

pub(super) fn plan_view_id(encoded: &DerivedPlan) -> Option<String> {
    if encoded.format == recent::FORMAT {
        return Some(recent::NAME.to_owned());
    }
    if encoded.format != FORMAT {
        return None;
    }
    serde_json::from_slice::<StoredMountPlan>(&encoded.bytes)
        .ok()
        .map(|stored| stored.plan.definition.identity.id)
}

/// Extract the persisted authoritative `trove:view` Item UUID from a current-format
/// derived mount plan, if present.
pub fn stored_view_item_id(encoded: &DerivedPlan) -> Option<String> {
    if encoded.format != FORMAT {
        return None;
    }
    serde_json::from_slice::<StoredMountPlan>(&encoded.bytes)
        .ok()
        .and_then(|stored| stored.view_item_id)
}

pub(super) fn encode_stored_plan(
    plan: &ViewPlan,
    root: &DirectoryKey,
    view_item_id: Option<&str>,
    subroot: &[String],
    selection_path: &[String],
) -> CatalogResult<DerivedPlan> {
    if let Some(id) = view_item_id {
        canonical_uuid(id)?;
    }
    plan.node(root).map_err(catalog_error)?;
    let root_dir = DerivedDirectory {
        key: encode(root, MAX_DERIVED_KEY_BYTES)?,
    };
    let digest = compute_view_plan_digest(plan, root)?;
    let stored = StoredMountPlan {
        plan: plan.clone(),
        view_item_id: view_item_id.map(str::to_owned),
        subroot: subroot.to_vec(),
        selection_path: selection_path.to_vec(),
    };
    let encoded = DerivedPlan {
        format: FORMAT,
        bytes: encode(&stored, MAX_DERIVED_PLAN_BYTES)?,
        digest,
        root: root_dir,
    };
    decode_stored_plan(&encoded)?;
    Ok(encoded)
}

/// Encode the exact compiled definition, including all QueryRef expansions.
/// `root` may select an affected child group; its key stays stable across inputs.
pub fn mount_plan(plan: &ViewPlan, root: &DirectoryKey) -> CatalogResult<DerivedPlan> {
    encode_stored_plan(plan, root, None, &[], &[])
}

/// Encode a compiled `ViewPlan` bound to its authoritative `trove:view` Item UUID,
/// persisted `mount.subroot`, and any optional CLI selection path suffix.
pub fn mount_plan_for_view(
    plan: &ViewPlan,
    root: &DirectoryKey,
    view_item_id: &str,
    subroot: &[String],
    selection_path: &[String],
) -> CatalogResult<DerivedPlan> {
    encode_stored_plan(plan, root, Some(view_item_id), subroot, selection_path)
}

impl DerivedNamespace for Namespace {
    fn observe_build(&self, observation: weft_mount_catalog::DerivedBuildObservation) {
        #[cfg(test)]
        if let Some(probe) = self.retry_probe.get() {
            probe.builds.lock().unwrap().push(observation.clone());
        }
        observation::build(observation);
    }

    fn live_directories(&self, encoded: &DerivedPlan) -> bool {
        cached_plan_hints(encoded).is_some_and(|hints| hints.live_directories)
    }

    fn foreground_refresh(&self, encoded: &DerivedPlan) -> bool {
        view_refresh_priority(encoded) == pacing::ViewRefreshPriority::Foreground
    }

    fn refresh_pins<'a>(
        &'a self,
        plan: &'a DerivedPlan,
        space: &'a ItemSpaceKey,
    ) -> Option<Box<dyn weft_mount_catalog::DerivedRefreshPins + 'a>> {
        retry::pins(self, plan, space)
    }

    fn pin<'a>(
        &'a self,
        encoded: &'a DerivedPlan,
        space: &'a ItemSpaceKey,
    ) -> DerivedFuture<'a, Option<DerivedSnapshot<'a>>> {
        self.pin_view(encoded, space, None)
    }

    fn root_access_key(&self, plan: &DerivedPlan) -> CatalogResult<Option<Vec<u8>>> {
        if plan.format == recent::FORMAT {
            self.recent_access_key(plan).map(Some)
        } else {
            Ok(None)
        }
    }

    fn authorize_directory<'a>(
        &'a self,
        space: &'a weft_storage::items::ItemSpaceKey,
        key: &'a [u8],
    ) -> DerivedFuture<'a, ()> {
        Box::pin(self.check_recent_directory(space, key))
    }

    fn authorize_open<'a>(
        &'a self,
        space: &'a weft_storage::items::ItemSpaceKey,
        key: &'a [u8],
        file: &'a weft_storage::items::ItemFile,
    ) -> DerivedFuture<'a, ()> {
        Box::pin(self.check_recent_file(space, key, file))
    }

    fn remove_file<'a>(
        &'a self,
        operation: &'a str,
        selection: &'a weft_mount_catalog::DerivedFileSelection,
    ) -> DerivedFuture<'a, String> {
        Box::pin(async move {
            if selection.binding.plan.format == recent::FORMAT {
                return Err(CatalogError::PermissionDenied);
            }
            let authority = self
                .authority
                .as_ref()
                .ok_or(CatalogError::PermissionDenied)?;
            let request = trash_request(operation, selection)?;
            let receipt = authority.delete(request).await?;
            let key = receipt.key.as_option().ok_or(CatalogError::Schema)?;
            canonical_uuid(&key.trash_id)?;
            if receipt.command_id != operation
                || key.workspace_id != selection.binding.input.space.workspace_id
                || key.deletion_revision == 0
                || key.deletion_revision != receipt.change_head
            {
                return Err(CatalogError::Schema);
            }
            if let Some(file) = selection.entry.file.as_ref()
                && let Some(slot) = &self.file_http
                && let Ok(guard) = slot.lock()
                && let Some(file_http) = guard.as_ref()
                && let Err(error) = file_http.revoke_hash(&file.hash)
            {
                tracing::warn!(
                    target: "trove_host::mount",
                    %error,
                    hash = %file.hash,
                    "failed to revoke local FileHttp hash after mount delete"
                );
            }
            self.recent_changes.notify_one();
            Ok(format!("trove:trash:{}:delete", key.trash_id))
        })
    }

    fn plan_refresh<'a>(
        &'a self,
        current: &'a DerivedBinding,
        target: &'a DerivedInputVersion,
    ) -> DerivedFuture<'a, weft_mount_catalog::DerivedRefresh> {
        Box::pin(async move {
            if current.plan.format == recent::FORMAT {
                // Its private directory revision is maintained by the library,
                // independently of the public Item journal.
                return Ok(weft_mount_catalog::DerivedRefresh::Unchanged(
                    current.plan.clone(),
                ));
            }
            self.observed_refresh(current, target, None).await
        })
    }

    fn prepare<'a>(
        &'a self,
        encoded: &'a DerivedPlan,
        input: &'a DerivedInputVersion,
    ) -> DerivedFuture<'a, DerivedPlan> {
        Box::pin(async move {
            if encoded.format == recent::FORMAT {
                return self.prepare_recent(encoded, input).await;
            }
            self.prepare_view(encoded, input, None).await
        })
    }

    fn page<'a>(
        &'a self,
        binding: &'a DerivedBinding,
        directory: &'a DerivedDirectory,
        after: &'a str,
        limit: u32,
    ) -> DerivedFuture<'a, DerivedPage> {
        Box::pin(async move {
            if binding.plan.format == recent::FORMAT {
                return self.recent_page(binding, directory, after, limit).await;
            }
            let result = self
                .directory_page(binding, directory, after, limit, None)
                .await;
            if matches!(result, Err(CatalogError::StaleDirectory)) {
                self.pending_pages
                    .lock()
                    .map_err(|_| CatalogError::Conflict)?
                    .retain(|row| row.generation_id != binding.generation_id);
                self.clear_unpinned_cache_for(&binding.generation_id);
            }
            result
        })
    }
}

impl DerivedNamespace for PinnedViewReader<'_> {
    fn plan_refresh<'a>(
        &'a self,
        current: &'a DerivedBinding,
        target: &'a DerivedInputVersion,
    ) -> DerivedFuture<'a, DerivedRefresh> {
        Box::pin(async move {
            let refresh = self
                .namespace
                .observed_refresh(current, target, Some(self))
                .await?;
            if let Some(attempt) = &self.retry {
                attempt.prepare(&refresh, target, self.reads.items()).await;
            }
            Ok(refresh)
        })
    }

    fn prepare<'a>(
        &'a self,
        encoded: &'a DerivedPlan,
        input: &'a DerivedInputVersion,
    ) -> DerivedFuture<'a, DerivedPlan> {
        Box::pin(async move {
            *self.native.lock().map_err(|_| CatalogError::Conflict)? = None;
            self.namespace
                .prepare_view(encoded, input, Some(self.reads.items()))
                .await
        })
    }

    fn page<'a>(
        &'a self,
        binding: &'a DerivedBinding,
        directory: &'a DerivedDirectory,
        after: &'a str,
        limit: u32,
    ) -> DerivedFuture<'a, DerivedPage> {
        Box::pin(
            self.namespace
                .directory_page(binding, directory, after, limit, Some(self)),
        )
    }
}

fn supports_managed_trash(view_id: &str) -> bool {
    matches!(view_id, DATE_TYPE_VIEW | SIMILAR_MEDIA_VIEW)
}

fn trash_request(
    operation: &str,
    selection: &weft_mount_catalog::DerivedFileSelection,
) -> CatalogResult<trove_management::api::TrashMemberRequest> {
    use trove_management::api::{PublicationFile, TrashMember, TrashMemberRequest, TrashOrigin};
    canonical_uuid(operation)?;
    let binding = &selection.binding;
    let plan = decode_plan(&binding.plan)?;
    let parent = directory_key(&plan, &binding.plan.root, &selection.directory)?;
    if !supports_managed_trash(&plan.definition.identity.id)
        || parent.view != plan.definition.identity.id
        || parent.library != binding.input.space
        || parent.library.app_id != "trove"
    {
        return Err(CatalogError::PermissionDenied);
    }
    let EntryIdentity::Representation {
        work,
        artifact,
        binding,
        file,
        ..
    } = decode(&selection.member_key, MAX_DERIVED_KEY_BYTES)?
    else {
        return Err(CatalogError::PermissionDenied);
    };
    let entry = &selection.entry;
    if !entry.present
        || entry.kind != weft_mount_catalog::EntryKind::File
        || entry.canonical_item_id != file
    {
        return Err(CatalogError::Conflict);
    }
    let bytes = entry.file.as_ref().ok_or(CatalogError::NotFile)?;
    let member = TrashMember {
        work_id: work,
        artifact_id: artifact,
        binding_id: binding,
        file_id: file,
        file: Some(PublicationFile {
            hash: bytes.hash.clone(),
            size: bytes.size,
            media_type: bytes.media_type.clone(),
            ..Default::default()
        })
        .into(),
        ..Default::default()
    };
    let origin = TrashOrigin {
        view_version: plan.definition.identity.version,
        parent_json: selection.directory.key.clone(),
        name: entry.name.clone(),
        ..Default::default()
    };
    Ok(TrashMemberRequest {
        workspace_id: parent.library.workspace_id,
        command_id: operation.to_owned(),
        member: Some(member).into(),
        origin: Some(origin).into(),
        ..Default::default()
    })
}

/// Product publication uses the shared host's acquisition, immutable generation
/// and single-link publisher. This does not implement an alternative OS protocol.
pub async fn publish(
    mount: &weft_file_host::mount::MountHost,
    request: Publication,
) -> weft_file_host::Result<GenerationPublication> {
    observation::publish(
        mount,
        request.operation_id,
        DerivedMount {
            boundary_id: request.boundary_id,
            parent: request.parent,
            name: request.name,
            plan: encode_stored_plan(
                &request.plan,
                &request.directory,
                request.view_item_id.as_deref(),
                &request.subroot,
                &request.selection_path,
            )?,
        },
        request.expected,
    )
    .await
}

pub struct Publication {
    pub operation_id: String,
    pub boundary_id: String,
    pub parent: OccurrenceId,
    pub name: String,
    pub plan: ViewPlan,
    pub directory: DirectoryKey,
    pub expected: Option<EntryStamp>,
    pub view_item_id: Option<String>,
    pub subroot: Vec<String>,
    pub selection_path: Vec<String>,
}

pub(super) fn decode_stored_plan(encoded: &DerivedPlan) -> CatalogResult<StoredMountPlan> {
    encoded.validate()?;
    if encoded.format != FORMAT {
        return Err(CatalogError::Unsupported);
    }
    let stored: StoredMountPlan = decode(&encoded.bytes, MAX_DERIVED_PLAN_BYTES)?;
    if let Some(id) = stored.view_item_id.as_deref() {
        canonical_uuid(id)?;
    }
    // Pure validation; with_input_version never reads the current library.
    stored
        .plan
        .with_input_version(
            &stored.plan.root.library,
            &weft_storage::items::ItemReadVersion {
                epoch: stored.plan.generation.epoch.clone(),
                change_head: stored.plan.generation.change_head,
            },
        )
        .map_err(catalog_error)?;
    let root: DirectoryKey = decode(&encoded.root.key, MAX_DERIVED_KEY_BYTES)?;
    stored.plan.node(&root).map_err(catalog_error)?;
    let expected_digest = compute_view_plan_digest(&stored.plan, &root)?;
    if encoded.digest != expected_digest {
        return Err(CatalogError::Conflict);
    }
    Ok(stored)
}

fn decode_plan(encoded: &DerivedPlan) -> CatalogResult<ViewPlan> {
    decode_stored_plan(encoded).map(|stored| stored.plan)
}

fn directory_key(
    plan: &ViewPlan,
    root: &DerivedDirectory,
    encoded: &DerivedDirectory,
) -> CatalogResult<DirectoryKey> {
    let root: DirectoryKey = decode(&root.key, MAX_DERIVED_KEY_BYTES)?;
    let key: DirectoryKey = decode(&encoded.key, MAX_DERIVED_KEY_BYTES)?;
    plan.validate_descendant(&root, &key)
        .map_err(catalog_error)?;
    Ok(key)
}

fn entry(value: ViewEntry, parent: &DirectoryKey) -> CatalogResult<DerivedEntry> {
    let target = match value.target {
        ViewTarget::Directory { key } => DerivedTarget::Directory(DerivedDirectory {
            key: encode(&key, MAX_DERIVED_KEY_BYTES)?,
        }),
        ViewTarget::File { item } => {
            canonical_uuid(&item.id)?;
            let file = item.file.ok_or(CatalogError::NotFile)?;
            match &value.identity {
                EntryIdentity::Representation {
                    binding,
                    file: target,
                    alias,
                    ..
                } if supports_managed_trash(&parent.view) => {
                    if target != &item.id {
                        return Err(CatalogError::Conflict);
                    }
                    let member_id = if let Some(name) = alias {
                        // Native callbacks must distinguish the two names, while
                        // the entry identity still carries the shared binding.
                        let mut hash = blake3::Hasher::new_derive_key("trove.mount.date.alias.v1");
                        hash.update(binding.as_bytes());
                        hash.update(name.as_bytes());
                        let digest = hash.finalize();
                        uuid::Builder::from_custom_bytes(
                            digest.as_bytes()[..16].try_into().expect("16 bytes"),
                        )
                        .into_uuid()
                        .to_string()
                    } else {
                        binding.clone()
                    };
                    DerivedTarget::MemberFile {
                        member_id,
                        canonical_item_id: item.id,
                        file,
                    }
                }
                _ => DerivedTarget::File {
                    canonical_item_id: item.id,
                    file,
                },
            }
        }
    };
    Ok(DerivedEntry {
        identity: encode(&value.identity, MAX_DERIVED_KEY_BYTES)?,
        name: value.name,
        target,
        mtime_ns: value.mtime_ns.filter(|&ns| ns >= 0),
    })
}

fn encode(value: &impl Serialize, max: usize) -> CatalogResult<Vec<u8>> {
    let bytes = serde_json::to_vec(value).map_err(|_| CatalogError::Invalid)?;
    if bytes.len() > max {
        return Err(CatalogError::Capacity);
    }
    Ok(bytes)
}

fn decode<T: DeserializeOwned + Serialize>(bytes: &[u8], max: usize) -> CatalogResult<T> {
    if bytes.is_empty() {
        return Err(CatalogError::Invalid);
    }
    if bytes.len() > max {
        return Err(CatalogError::Capacity);
    }
    let value: T = serde_json::from_slice(bytes).map_err(|_| CatalogError::Invalid)?;
    if encode(&value, max)? != bytes {
        return Err(CatalogError::Invalid);
    }
    Ok(value)
}

fn canonical_uuid(id: &str) -> CatalogResult<()> {
    if uuid::Uuid::parse_str(id).is_ok_and(|value| value.to_string() == id) {
        Ok(())
    } else {
        Err(CatalogError::Invalid)
    }
}

fn catalog_error(error: ConnectError) -> CatalogError {
    let mut source = error.source();
    while let Some(cause) = source {
        if let Some(item) = cause.downcast_ref::<ItemError>() {
            return if *item == ItemError::StaleVersion {
                CatalogError::StaleDirectory
            } else {
                CatalogError::Item(item.clone())
            };
        }
        source = cause.source();
    }
    match error.code {
        ErrorCode::InvalidArgument => CatalogError::Invalid,
        ErrorCode::NotFound => CatalogError::NotFound,
        ErrorCode::ResourceExhausted => CatalogError::Capacity,
        ErrorCode::Unimplemented => CatalogError::Unsupported,
        ErrorCode::Aborted => CatalogError::StaleDirectory,
        ErrorCode::Unavailable | ErrorCode::Canceled => CatalogError::Closed,
        _ => CatalogError::Conflict,
    }
}
