//! Two-phase bounded-memory directory materialization with anonymous external
//! spill and global naming consistency.
//!
//! Phase 1 streams fixed-generation backend pages into a bounded entry buffer
//! (spilling full `ViewEntry` payloads to an anonymous temp file once memory
//! exceeds budget) while simultaneously building bounded external-sort runs of
//! lightweight `(base, sort_key, slot, is_dir)` naming candidates.
//!
//! Phase 1b merges the sorted candidate runs globally, reserving every literal
//! name across ALL pages (including late-page literal `a (2).jpg` or earlier
//! sort keys appearing on the last page) before assigning collision ordinals
//! using disk-spillable collision sets and slot-sorted override files so wide
//! colliding directories stay strictly within `MaterializeBudget`.
//!
//! Phase 2 streams disambiguated named pages on demand (`read_page`) and serves
//! O(log N) indexed point lookups (`lookup_name`) without retaining all entries
//! or overrides in memory.
use super::{
    date_names::{self, DateCollisionKey, ExecutedEntry},
    *,
};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use weft_core::ConnectError;

#[cfg(not(target_arch = "wasm32"))]
use std::{
    cmp::Reverse,
    collections::BinaryHeap,
    fs::{File, OpenOptions},
    io::{BufReader, BufWriter, Read, Seek, SeekFrom, Write},
    sync::Mutex,
};

/// Default in-memory budget (64 MiB) for pending directory payloads, candidate
/// sort runs, collision state, and name overrides before spilling to anonymous
/// temporary storage.
pub const DEFAULT_MATERIALIZE_MEMORY_BUDGET_BYTES: usize = 64 * 1024 * 1024;

/// Default hard upper bound on total entries in one materialized directory and
/// identical-base collision bucket across `materialize`, `page`, and `lookup`.
pub const DEFAULT_MATERIALIZE_MAX_ENTRIES: u32 = 1_000_000;

#[cfg(not(target_arch = "wasm32"))]
const SPILL_BLOCK_ENTRIES: usize = 128;
#[cfg(not(target_arch = "wasm32"))]
const STRING_RUN_BLOCK_ENTRIES: usize = 64;
#[cfg(not(target_arch = "wasm32"))]
const STRING_RUN_COMPACT_THRESHOLD: usize = 8;
#[cfg(not(target_arch = "wasm32"))]
const SPILL_IO_BUFFER_BYTES: usize = 16 * 1024;
#[cfg(not(target_arch = "wasm32"))]
const MAX_SPILL_RECORD_BYTES: usize = 4 * 1024 * 1024;

/// Bounded memory and cardinality limits for two-phase directory materialization.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MaterializeBudget {
    /// Maximum in-memory bytes retained for pending entry buffers, external
    /// sort runs, collision tracking, and disambiguation overrides before
    /// spilling to anonymous temporary files.
    pub max_memory_bytes: usize,
    /// Hard upper bound on total entries in one materialized directory.
    pub max_entries: u32,
}

impl MaterializeBudget {
    pub const fn new(max_entries: u32, max_memory_bytes: usize) -> Self {
        Self {
            max_memory_bytes,
            max_entries,
        }
    }
}

impl Default for MaterializeBudget {
    fn default() -> Self {
        Self {
            max_memory_bytes: DEFAULT_MATERIALIZE_MEMORY_BUDGET_BYTES,
            max_entries: DEFAULT_MATERIALIZE_MAX_ENTRIES,
        }
    }
}

/// Runtime accounting from two-phase bounded directory materialization.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct MaterializeStats {
    pub total_entries: usize,
    pub colliding_entries: usize,
    pub entries_spilled: bool,
    pub sort_runs_spilled: usize,
    pub collisions_spilled: bool,
    pub overrides_spilled: bool,
    pub peak_buffer_bytes: usize,
}

#[derive(Default)]
struct BudgetTracker {
    live_bytes: usize,
    peak_bytes: usize,
}

impl BudgetTracker {
    fn add(&mut self, bytes: usize) {
        self.live_bytes = self.live_bytes.saturating_add(bytes);
        self.peak_bytes = self.peak_bytes.max(self.live_bytes);
    }

    fn sub(&mut self, bytes: usize) {
        self.live_bytes = self.live_bytes.saturating_sub(bytes);
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum NamingMode {
    Calendar,
    DateNames,
    ReadableNames,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
enum CandidateSortKey {
    Date(DateCollisionKey),
    Identity(String),
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
struct NamingCandidate {
    base: String,
    sort_key: CandidateSortKey,
    slot: u32,
    is_dir: bool,
}

impl NamingCandidate {
    fn approx_bytes(&self) -> usize {
        let key_bytes = match &self.sort_key {
            CandidateSortKey::Date(k) => {
                std::mem::size_of::<DateCollisionKey>()
                    + k.artifact_id.len()
                    + k.variant_key.len()
                    + k.identity.len()
            }
            CandidateSortKey::Identity(id) => id.len(),
        };
        std::mem::size_of::<Self>() + self.base.len() + key_bytes
    }
}

fn estimate_entry_bytes(entry: &ViewEntry) -> usize {
    let target_bytes = match &entry.target {
        ViewTarget::Directory { key } => {
            key.view.len()
                + key.node.len()
                + key.library.app_id.len()
                + key.library.workspace_id.len()
                + key.groups.len() * 64
        }
        ViewTarget::File { item } => {
            item.id.len()
                + item.title.len()
                + item.types.iter().map(String::len).sum::<usize>()
                + item
                    .file
                    .as_ref()
                    .map_or(0, |f| f.hash.len() + f.media_type.len() + 64)
        }
    };
    let identity_bytes = match &entry.identity {
        EntryIdentity::Directory { .. } => 64,
        EntryIdentity::Representation {
            work,
            artifact,
            binding,
            file,
            alias,
        } => {
            work.len()
                + artifact.len()
                + binding.len()
                + file.len()
                + alias.as_ref().map_or(0, String::len)
        }
        EntryIdentity::Item { id, .. } => id.len(),
        EntryIdentity::SourceOccurrence {
            namespace,
            source,
            path,
            binding,
            file,
            components,
        } => {
            namespace.len()
                + source.len()
                + path.len()
                + binding.len()
                + file.len()
                + components.iter().map(String::len).sum::<usize>()
        }
        EntryIdentity::Occurrence {
            source,
            path,
            binding,
            file,
            components,
        } => {
            source.len()
                + path.len()
                + binding.len()
                + file.len()
                + components.iter().map(String::len).sum::<usize>()
        }
        EntryIdentity::LocationOccurrence {
            work,
            artifact,
            location,
            binding,
            file,
            root_id,
            components,
        } => {
            work.len()
                + artifact.len()
                + location.len()
                + binding.len()
                + file.len()
                + root_id.as_ref().map_or(0, String::len)
                + components.iter().map(String::len).sum::<usize>()
        }
    };
    std::mem::size_of::<ViewEntry>() + entry.name.len() + target_bytes + identity_bytes
}

fn estimate_string_set_entry_bytes(s: &str) -> usize {
    std::mem::size_of::<String>() + s.len() + 32
}

fn estimate_override_entry_bytes(s: &str) -> usize {
    std::mem::size_of::<u32>() + std::mem::size_of::<String>() + s.len() + 32
}

fn estimate_collision_item_bytes(base: &str) -> usize {
    std::mem::size_of::<(String, u32, bool)>() + base.len()
}

fn name_hash64(name: &str) -> u64 {
    let hash = blake3::hash(name.as_bytes());
    let mut bytes = [0u8; 8];
    bytes.copy_from_slice(&hash.as_bytes()[..8]);
    u64::from_le_bytes(bytes)
}

#[cfg(not(target_arch = "wasm32"))]
fn spill_io_error() -> ConnectError {
    ConnectError::internal("directory materialization spill I/O failed")
}

#[cfg(not(target_arch = "wasm32"))]
struct AnonymousSpillFile {
    file: File,
    #[cfg(not(unix))]
    path: Option<std::path::PathBuf>,
}

#[cfg(not(target_arch = "wasm32"))]
impl AnonymousSpillFile {
    fn create() -> Result<Self, ConnectError> {
        let dir = std::env::temp_dir();
        for _ in 0..8 {
            let name = format!("trove-view-spill-{}.tmp", uuid::Uuid::now_v7());
            let path = dir.join(name);
            match OpenOptions::new()
                .read(true)
                .write(true)
                .create_new(true)
                .open(&path)
            {
                Ok(file) => {
                    #[cfg(unix)]
                    {
                        let _ = std::fs::remove_file(&path);
                        return Ok(Self { file });
                    }
                    #[cfg(not(unix))]
                    {
                        return Ok(Self {
                            file,
                            path: Some(path),
                        });
                    }
                }
                Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => continue,
                Err(_) => return Err(spill_io_error()),
            }
        }
        Err(spill_io_error())
    }
}

#[cfg(all(not(target_arch = "wasm32"), not(unix)))]
impl Drop for AnonymousSpillFile {
    fn drop(&mut self) {
        if let Some(path) = self.path.take() {
            let _ = std::fs::remove_file(path);
        }
    }
}

#[cfg(not(target_arch = "wasm32"))]
fn write_framed_json<W: Write, T: Serialize>(
    writer: &mut W,
    scratch: &mut Vec<u8>,
    value: &T,
) -> Result<u64, ConnectError> {
    scratch.clear();
    serde_json::to_writer(&mut *scratch, value).map_err(|_| spill_io_error())?;
    if scratch.len() > MAX_SPILL_RECORD_BYTES {
        return Err(ConnectError::resource_exhausted(
            "materialized spill record exceeds limit",
        ));
    }
    let len = u32::try_from(scratch.len()).map_err(|_| spill_io_error())?;
    writer
        .write_all(&len.to_le_bytes())
        .map_err(|_| spill_io_error())?;
    writer.write_all(scratch).map_err(|_| spill_io_error())?;
    Ok(4 + u64::from(len))
}

#[cfg(not(target_arch = "wasm32"))]
fn write_framed_str<W: Write>(writer: &mut W, value: &str) -> Result<u64, ConnectError> {
    let bytes = value.as_bytes();
    if bytes.len() > MAX_SPILL_RECORD_BYTES {
        return Err(ConnectError::resource_exhausted(
            "materialized spill record exceeds limit",
        ));
    }
    let len = u32::try_from(bytes.len()).map_err(|_| spill_io_error())?;
    writer
        .write_all(&len.to_le_bytes())
        .map_err(|_| spill_io_error())?;
    writer.write_all(bytes).map_err(|_| spill_io_error())?;
    Ok(4 + u64::from(len))
}

#[cfg(not(target_arch = "wasm32"))]
fn read_framed_len<R: Read>(reader: &mut R) -> Result<Option<u32>, ConnectError> {
    let mut header = [0u8; 4];
    match reader.read_exact(&mut header) {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(_) => return Err(spill_io_error()),
    }
    let len = u32::from_le_bytes(header);
    if len as usize > MAX_SPILL_RECORD_BYTES {
        return Err(spill_io_error());
    }
    Ok(Some(len))
}

#[cfg(not(target_arch = "wasm32"))]
fn read_framed_str<R: Read>(
    reader: &mut R,
    buf: &mut Vec<u8>,
) -> Result<Option<(String, u64)>, ConnectError> {
    let Some(len) = read_framed_len(reader)? else {
        return Ok(None);
    };
    buf.resize(len as usize, 0);
    reader.read_exact(buf).map_err(|_| spill_io_error())?;
    let s = String::from_utf8(buf.clone()).map_err(|_| spill_io_error())?;
    Ok(Some((s, 4 + u64::from(len))))
}

#[cfg(not(target_arch = "wasm32"))]
struct SpillEntryWriter {
    writer: BufWriter<File>,
    #[cfg(not(unix))]
    path: Option<std::path::PathBuf>,
    bytes_written: u64,
    entries_written: usize,
    block_offsets: Vec<u64>,
    scratch: Vec<u8>,
}

#[cfg(not(target_arch = "wasm32"))]
impl SpillEntryWriter {
    fn new() -> Result<Self, ConnectError> {
        let anon = AnonymousSpillFile::create()?;
        #[cfg(not(unix))]
        let path = anon.path.clone();
        #[cfg(not(unix))]
        let mut anon = anon;
        #[cfg(not(unix))]
        {
            anon.path = None;
        }
        Ok(Self {
            writer: BufWriter::with_capacity(SPILL_IO_BUFFER_BYTES, anon.file),
            #[cfg(not(unix))]
            path,
            bytes_written: 0,
            entries_written: 0,
            block_offsets: Vec::new(),
            scratch: Vec::new(),
        })
    }

    fn push(&mut self, entry: &ViewEntry) -> Result<(), ConnectError> {
        if self.entries_written.is_multiple_of(SPILL_BLOCK_ENTRIES) {
            self.block_offsets.push(self.bytes_written);
        }
        let written = write_framed_json(&mut self.writer, &mut self.scratch, entry)?;
        self.bytes_written = self
            .bytes_written
            .checked_add(written)
            .ok_or_else(spill_io_error)?;
        self.entries_written += 1;
        Ok(())
    }

    fn finish(mut self) -> Result<SpilledEntries, ConnectError> {
        self.writer.flush().map_err(|_| spill_io_error())?;
        let mut file = self.writer.into_inner().map_err(|_| spill_io_error())?;
        file.seek(SeekFrom::Start(0))
            .map_err(|_| spill_io_error())?;
        Ok(SpilledEntries {
            len: self.entries_written,
            block_offsets: self.block_offsets,
            state: Mutex::new(SpillReadState {
                file,
                byte_offset: 0,
                next_entry: 0,
            }),
            #[cfg(not(unix))]
            path: self.path.take(),
        })
    }
}

#[cfg(all(not(target_arch = "wasm32"), not(unix)))]
impl Drop for SpillEntryWriter {
    fn drop(&mut self) {
        if let Some(path) = self.path.take() {
            let _ = std::fs::remove_file(path);
        }
    }
}

#[cfg(not(target_arch = "wasm32"))]
struct SpillReadState {
    file: File,
    byte_offset: u64,
    next_entry: usize,
}

#[cfg(not(target_arch = "wasm32"))]
struct SpilledEntries {
    len: usize,
    block_offsets: Vec<u64>,
    state: Mutex<SpillReadState>,
    #[cfg(not(unix))]
    path: Option<std::path::PathBuf>,
}

#[cfg(all(not(target_arch = "wasm32"), not(unix)))]
impl Drop for SpilledEntries {
    fn drop(&mut self) {
        if let Some(path) = self.path.take() {
            let _ = std::fs::remove_file(path);
        }
    }
}

#[cfg(not(target_arch = "wasm32"))]
impl SpilledEntries {
    fn read_range(&self, start: usize, end: usize) -> Result<Vec<ViewEntry>, ConnectError> {
        if start > end || end > self.len {
            return Err(plan::invalid("materialized page range out of bounds"));
        }
        if start == end {
            return Ok(Vec::new());
        }
        let mut state = self.state.lock().map_err(|_| spill_io_error())?;
        if state.next_entry != start {
            let block = start / SPILL_BLOCK_ENTRIES;
            let block_offset = *self.block_offsets.get(block).ok_or_else(spill_io_error)?;
            state.byte_offset = block_offset;
            state.next_entry = block * SPILL_BLOCK_ENTRIES;
        }
        let mut byte_offset = state.byte_offset;
        let mut next_entry = state.next_entry;
        state
            .file
            .seek(SeekFrom::Start(byte_offset))
            .map_err(|_| spill_io_error())?;
        let mut reader = BufReader::with_capacity(SPILL_IO_BUFFER_BYTES, &mut state.file);

        while next_entry < start {
            let frame_len = read_framed_len(&mut reader)?.ok_or_else(spill_io_error)?;
            reader
                .seek_relative(i64::from(frame_len))
                .map_err(|_| spill_io_error())?;
            byte_offset = byte_offset
                .checked_add(4 + u64::from(frame_len))
                .ok_or_else(spill_io_error)?;
            next_entry += 1;
        }

        let mut out = Vec::with_capacity(end - start);
        let mut buf = Vec::new();
        while next_entry < end {
            let frame_len = read_framed_len(&mut reader)?.ok_or_else(spill_io_error)?;
            buf.resize(frame_len as usize, 0);
            reader.read_exact(&mut buf).map_err(|_| spill_io_error())?;
            let entry: ViewEntry = serde_json::from_slice(&buf).map_err(|_| spill_io_error())?;
            out.push(entry);
            byte_offset = byte_offset
                .checked_add(4 + u64::from(frame_len))
                .ok_or_else(spill_io_error)?;
            next_entry += 1;
        }
        drop(reader);
        state.byte_offset = byte_offset;
        state.next_entry = next_entry;
        Ok(out)
    }
}

enum EntryBacking {
    Memory {
        entries: Vec<ViewEntry>,
        bytes: usize,
    },
    #[cfg(not(target_arch = "wasm32"))]
    Spilled(SpillEntryWriter),
}

impl EntryBacking {
    fn new() -> Self {
        Self::Memory {
            entries: Vec::new(),
            bytes: 0,
        }
    }

    fn push(
        &mut self,
        entry: ViewEntry,
        budget: usize,
        tracker: &mut BudgetTracker,
    ) -> Result<(), ConnectError> {
        match self {
            Self::Memory { entries, bytes } => {
                let entry_bytes = estimate_entry_bytes(&entry);
                let next_bytes = bytes.saturating_add(entry_bytes);
                #[cfg(not(target_arch = "wasm32"))]
                if next_bytes > budget && (!entries.is_empty() || entry_bytes > budget) {
                    let mut writer = SpillEntryWriter::new()?;
                    for existing in entries.drain(..) {
                        writer.push(&existing)?;
                    }
                    tracker.sub(*bytes);
                    writer.push(&entry)?;
                    *self = Self::Spilled(writer);
                    return Ok(());
                }
                #[cfg(target_arch = "wasm32")]
                let _ = budget;
                *bytes = next_bytes;
                tracker.add(entry_bytes);
                entries.push(entry);
                Ok(())
            }
            #[cfg(not(target_arch = "wasm32"))]
            Self::Spilled(writer) => writer.push(&entry),
        }
    }

    fn is_spilled(&self) -> bool {
        #[cfg(not(target_arch = "wasm32"))]
        if matches!(self, Self::Spilled(_)) {
            return true;
        }
        false
    }

    fn finish(self) -> Result<FinishedEntries, ConnectError> {
        match self {
            Self::Memory { entries, .. } => Ok(FinishedEntries::Memory(entries)),
            #[cfg(not(target_arch = "wasm32"))]
            Self::Spilled(writer) => Ok(FinishedEntries::Spilled(writer.finish()?)),
        }
    }
}

enum FinishedEntries {
    Memory(Vec<ViewEntry>),
    #[cfg(not(target_arch = "wasm32"))]
    Spilled(SpilledEntries),
}

impl FinishedEntries {
    fn len(&self) -> usize {
        match self {
            Self::Memory(entries) => entries.len(),
            #[cfg(not(target_arch = "wasm32"))]
            Self::Spilled(spilled) => spilled.len,
        }
    }

    fn read_range(&self, start: usize, end: usize) -> Result<Vec<ViewEntry>, ConnectError> {
        match self {
            Self::Memory(entries) => {
                if start > end || end > entries.len() {
                    return Err(plan::invalid("materialized page range out of bounds"));
                }
                Ok(entries[start..end].to_vec())
            }
            #[cfg(not(target_arch = "wasm32"))]
            Self::Spilled(spilled) => spilled.read_range(start, end),
        }
    }
}

#[cfg(not(target_arch = "wasm32"))]
struct SpillRun {
    anon: AnonymousSpillFile,
}

#[cfg(not(target_arch = "wasm32"))]
impl SpillRun {
    fn from_sorted(items: &[NamingCandidate]) -> Result<Self, ConnectError> {
        let anon = AnonymousSpillFile::create()?;
        let mut writer = BufWriter::with_capacity(SPILL_IO_BUFFER_BYTES, &anon.file);
        let mut scratch = Vec::new();
        for item in items {
            write_framed_json(&mut writer, &mut scratch, item)?;
        }
        writer.flush().map_err(|_| spill_io_error())?;
        drop(writer);
        Ok(Self { anon })
    }

    fn open_reader(&mut self) -> Result<SpillRunReader<'_>, ConnectError> {
        self.anon
            .file
            .seek(SeekFrom::Start(0))
            .map_err(|_| spill_io_error())?;
        Ok(SpillRunReader {
            reader: BufReader::with_capacity(SPILL_IO_BUFFER_BYTES, &mut self.anon.file),
            buf: Vec::new(),
        })
    }
}

#[cfg(not(target_arch = "wasm32"))]
struct SpillRunReader<'a> {
    reader: BufReader<&'a mut File>,
    buf: Vec<u8>,
}

#[cfg(not(target_arch = "wasm32"))]
impl SpillRunReader<'_> {
    fn next_item(&mut self) -> Result<Option<NamingCandidate>, ConnectError> {
        let Some(len) = read_framed_len(&mut self.reader)? else {
            return Ok(None);
        };
        self.buf.resize(len as usize, 0);
        self.reader
            .read_exact(&mut self.buf)
            .map_err(|_| spill_io_error())?;
        let item: NamingCandidate =
            serde_json::from_slice(&self.buf).map_err(|_| spill_io_error())?;
        Ok(Some(item))
    }
}

struct CandidateSorter {
    in_memory: Vec<NamingCandidate>,
    in_memory_bytes: usize,
    #[cfg(not(target_arch = "wasm32"))]
    sort_budget: usize,
    #[cfg(not(target_arch = "wasm32"))]
    runs: Vec<SpillRun>,
}

impl CandidateSorter {
    fn new(sort_budget: usize) -> Self {
        #[cfg(target_arch = "wasm32")]
        let _ = sort_budget;
        Self {
            in_memory: Vec::new(),
            in_memory_bytes: 0,
            #[cfg(not(target_arch = "wasm32"))]
            sort_budget: sort_budget.max(1),
            #[cfg(not(target_arch = "wasm32"))]
            runs: Vec::new(),
        }
    }

    fn push(
        &mut self,
        candidate: NamingCandidate,
        tracker: &mut BudgetTracker,
    ) -> Result<(), ConnectError> {
        let bytes = candidate.approx_bytes();
        #[cfg(not(target_arch = "wasm32"))]
        if !self.in_memory.is_empty()
            && self.in_memory_bytes.saturating_add(bytes) > self.sort_budget
        {
            self.flush_run(tracker)?;
        }
        self.in_memory_bytes = self.in_memory_bytes.saturating_add(bytes);
        tracker.add(bytes);
        self.in_memory.push(candidate);
        #[cfg(not(target_arch = "wasm32"))]
        if self.in_memory_bytes > self.sort_budget {
            self.flush_run(tracker)?;
        }
        Ok(())
    }

    #[cfg(not(target_arch = "wasm32"))]
    fn flush_run(&mut self, tracker: &mut BudgetTracker) -> Result<(), ConnectError> {
        self.in_memory.sort_unstable();
        self.spill_sorted_run(tracker)
    }

    #[cfg(not(target_arch = "wasm32"))]
    fn spill_sorted_run(&mut self, tracker: &mut BudgetTracker) -> Result<(), ConnectError> {
        if self.in_memory.is_empty() {
            return Ok(());
        }
        let run = SpillRun::from_sorted(&self.in_memory)?;
        self.runs.push(run);
        self.in_memory.clear();
        tracker.sub(self.in_memory_bytes);
        self.in_memory_bytes = 0;
        Ok(())
    }

    fn spilled_runs(&self) -> usize {
        #[cfg(not(target_arch = "wasm32"))]
        {
            self.runs.len()
        }
        #[cfg(target_arch = "wasm32")]
        {
            0
        }
    }

    // A complete in-memory run lets us bound the second pass before writing
    // anything. Late literals and duplicate bases both reserve spellings.
    #[cfg(not(target_arch = "wasm32"))]
    fn date_resolution_fits(&self, remaining: usize) -> bool {
        let (occupied_budget, stream_budget, override_budget) = resolution_budgets(remaining);
        let mut occupied = 0usize;
        let mut stream = 0usize;
        let mut overrides = 0usize;
        let max_name = date_layout::DATE_FINAL_NAME_BUDGET_BYTES;
        for siblings in self.in_memory.chunk_by(|a, b| a.base == b.base) {
            let base = &siblings[0].base;
            let duplicates = siblings.len() - 1;
            if duplicates != 0 || reserves_ordinal(base) {
                occupied += estimate_string_set_entry_bytes(base);
            }
            occupied += duplicates * (estimate_string_set_entry_bytes("") + max_name);
            stream += duplicates * estimate_collision_item_bytes(base);
            overrides += duplicates * (estimate_override_entry_bytes("") + max_name);
        }
        occupied <= occupied_budget && stream <= stream_budget && overrides <= override_budget
    }

    fn prepare_for_scan(
        &mut self,
        mode: NamingMode,
        budget: usize,
        tracker: &mut BudgetTracker,
    ) -> Result<(), ConnectError> {
        // The slot breaks all ties. An in-place sort needs no auxiliary run.
        self.in_memory.sort_unstable();
        #[cfg(not(target_arch = "wasm32"))]
        if !self.runs.is_empty()
            || (tracker.live_bytes > budget / 2
                && (mode != NamingMode::DateNames
                    || !self.date_resolution_fits(budget.saturating_sub(tracker.live_bytes))))
        {
            // Entries alone already fit in half the budget. Releasing only
            // the candidate run restores the other half for name resolution.
            self.spill_sorted_run(tracker)?;
            self.in_memory = Vec::new();
        }
        #[cfg(target_arch = "wasm32")]
        let _ = (mode, budget, tracker);
        Ok(())
    }

    fn visit_sorted(
        &mut self,
        mut visit: impl FnMut(NamingCandidate) -> Result<(), ConnectError>,
    ) -> Result<(), ConnectError> {
        #[cfg(not(target_arch = "wasm32"))]
        if !self.runs.is_empty() {
            let mut readers: Vec<SpillRunReader<'_>> = self
                .runs
                .iter_mut()
                .map(SpillRun::open_reader)
                .collect::<Result<_, _>>()?;
            let mut heap = BinaryHeap::<Reverse<(NamingCandidate, usize)>>::new();
            for (idx, reader) in readers.iter_mut().enumerate() {
                if let Some(item) = reader.next_item()? {
                    heap.push(Reverse((item, idx)));
                }
            }
            while let Some(Reverse((item, idx))) = heap.pop() {
                visit(item)?;
                if let Some(next) = readers[idx].next_item()? {
                    heap.push(Reverse((next, idx)));
                }
            }
            return Ok(());
        }
        for item in std::mem::take(&mut self.in_memory) {
            visit(item)?;
        }
        Ok(())
    }
}

/// Disk-backed sorted string run with sparse block offsets (zero strings held
/// in RAM) supporting O(log(N/64) + 64) point lookups.
#[cfg(not(target_arch = "wasm32"))]
struct SpillStringRun {
    anon: AnonymousSpillFile,
    block_offsets: Vec<u64>,
}

#[cfg(not(target_arch = "wasm32"))]
impl SpillStringRun {
    fn from_sorted_iter<'a>(
        items: impl IntoIterator<Item = &'a str>,
    ) -> Result<Self, ConnectError> {
        let anon = AnonymousSpillFile::create()?;
        let mut writer = BufWriter::with_capacity(SPILL_IO_BUFFER_BYTES, &anon.file);
        let mut block_offsets = Vec::new();
        let mut offset = 0u64;
        for (count, s) in items.into_iter().enumerate() {
            if count.is_multiple_of(STRING_RUN_BLOCK_ENTRIES) {
                block_offsets.push(offset);
            }
            let written = write_framed_str(&mut writer, s)?;
            offset = offset.checked_add(written).ok_or_else(spill_io_error)?;
        }
        writer.flush().map_err(|_| spill_io_error())?;
        drop(writer);
        Ok(Self {
            anon,
            block_offsets,
        })
    }

    fn merge_runs(mut runs: Vec<Self>) -> Result<Self, ConnectError> {
        let mut readers: Vec<SpillStringRunReader<'_>> = runs
            .iter_mut()
            .map(Self::open_reader)
            .collect::<Result<_, _>>()?;
        let mut heap = BinaryHeap::<Reverse<(String, usize)>>::new();
        for (idx, reader) in readers.iter_mut().enumerate() {
            if let Some(s) = reader.next_str()? {
                heap.push(Reverse((s, idx)));
            }
        }
        let anon = AnonymousSpillFile::create()?;
        let mut writer = BufWriter::with_capacity(SPILL_IO_BUFFER_BYTES, &anon.file);
        let mut block_offsets = Vec::new();
        let mut offset = 0u64;
        let mut count = 0usize;
        let mut last: Option<String> = None;
        while let Some(Reverse((s, idx))) = heap.pop() {
            if last.as_deref() != Some(s.as_str()) {
                if count.is_multiple_of(STRING_RUN_BLOCK_ENTRIES) {
                    block_offsets.push(offset);
                }
                let written = write_framed_str(&mut writer, &s)?;
                offset = offset.checked_add(written).ok_or_else(spill_io_error)?;
                count += 1;
                last = Some(s);
            }
            if let Some(next) = readers[idx].next_str()? {
                heap.push(Reverse((next, idx)));
            }
        }
        writer.flush().map_err(|_| spill_io_error())?;
        drop(writer);
        Ok(Self {
            anon,
            block_offsets,
        })
    }

    fn open_reader(&mut self) -> Result<SpillStringRunReader<'_>, ConnectError> {
        self.anon
            .file
            .seek(SeekFrom::Start(0))
            .map_err(|_| spill_io_error())?;
        Ok(SpillStringRunReader {
            reader: BufReader::with_capacity(SPILL_IO_BUFFER_BYTES, &mut self.anon.file),
            buf: Vec::new(),
        })
    }

    fn read_key_at(&mut self, offset: u64, buf: &mut Vec<u8>) -> Result<String, ConnectError> {
        self.anon
            .file
            .seek(SeekFrom::Start(offset))
            .map_err(|_| spill_io_error())?;
        let Some((key, _)) = read_framed_str(&mut self.anon.file, buf)? else {
            return Err(spill_io_error());
        };
        Ok(key)
    }

    fn contains(&mut self, needle: &str) -> Result<bool, ConnectError> {
        if self.block_offsets.is_empty() {
            return Ok(false);
        }
        let mut buf = Vec::new();
        let mut lo = 0usize;
        let mut hi = self.block_offsets.len();
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            let first = self.read_key_at(self.block_offsets[mid], &mut buf)?;
            if first.as_str() <= needle {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        if lo == 0 {
            return Ok(false);
        }
        let block_idx = lo - 1;
        let start_offset = self.block_offsets[block_idx];
        let end_offset = self.block_offsets.get(block_idx + 1).copied();
        self.anon
            .file
            .seek(SeekFrom::Start(start_offset))
            .map_err(|_| spill_io_error())?;
        let mut reader = BufReader::with_capacity(SPILL_IO_BUFFER_BYTES, &mut self.anon.file);
        let mut pos = start_offset;
        while end_offset.is_none_or(|end| pos < end) {
            let Some((entry, consumed)) = read_framed_str(&mut reader, &mut buf)? else {
                break;
            };
            pos = pos.checked_add(consumed).ok_or_else(spill_io_error)?;
            match entry.as_str().cmp(needle) {
                std::cmp::Ordering::Equal => return Ok(true),
                std::cmp::Ordering::Greater => return Ok(false),
                std::cmp::Ordering::Less => {}
            }
        }
        Ok(false)
    }
}

#[cfg(not(target_arch = "wasm32"))]
struct SpillStringRunReader<'a> {
    reader: BufReader<&'a mut File>,
    buf: Vec<u8>,
}

#[cfg(not(target_arch = "wasm32"))]
impl SpillStringRunReader<'_> {
    fn next_str(&mut self) -> Result<Option<String>, ConnectError> {
        Ok(read_framed_str(&mut self.reader, &mut self.buf)?.map(|(s, _)| s))
    }
}

/// Bounded-memory string set used for `occupied` (date-names) and `used`
/// (readable-names), spilling sorted runs to anonymous disk files once the
/// in-memory set reaches its budget slice.
struct SpillStringSet {
    mem: BTreeSet<String>,
    mem_bytes: usize,
    total_len: usize,
    #[cfg(not(target_arch = "wasm32"))]
    budget: usize,
    #[cfg(not(target_arch = "wasm32"))]
    runs: Vec<SpillStringRun>,
    #[cfg(not(target_arch = "wasm32"))]
    runs_index_bytes: usize,
}

impl SpillStringSet {
    fn new(budget: usize) -> Self {
        #[cfg(target_arch = "wasm32")]
        let _ = budget;
        Self {
            mem: BTreeSet::new(),
            mem_bytes: 0,
            total_len: 0,
            #[cfg(not(target_arch = "wasm32"))]
            budget: budget.max(1),
            #[cfg(not(target_arch = "wasm32"))]
            runs: Vec::new(),
            #[cfg(not(target_arch = "wasm32"))]
            runs_index_bytes: 0,
        }
    }

    fn len(&self) -> usize {
        self.total_len
    }

    fn is_spilled(&self) -> bool {
        #[cfg(not(target_arch = "wasm32"))]
        if !self.runs.is_empty() {
            return true;
        }
        false
    }

    fn contains(&mut self, needle: &str) -> Result<bool, ConnectError> {
        if self.mem.contains(needle) {
            return Ok(true);
        }
        #[cfg(not(target_arch = "wasm32"))]
        for run in &mut self.runs {
            if run.contains(needle)? {
                return Ok(true);
            }
        }
        Ok(false)
    }

    fn insert(&mut self, value: String, tracker: &mut BudgetTracker) -> Result<bool, ConnectError> {
        if self.contains(&value)? {
            return Ok(false);
        }
        let item_bytes = estimate_string_set_entry_bytes(&value);
        #[cfg(not(target_arch = "wasm32"))]
        if !self.mem.is_empty()
            && self
                .mem_bytes
                .saturating_add(self.runs_index_bytes)
                .saturating_add(item_bytes)
                > self.budget
        {
            self.flush_run(tracker)?;
        }
        self.mem.insert(value);
        self.mem_bytes = self.mem_bytes.saturating_add(item_bytes);
        self.total_len += 1;
        tracker.add(item_bytes);
        #[cfg(not(target_arch = "wasm32"))]
        if self.mem_bytes.saturating_add(self.runs_index_bytes) > self.budget {
            self.flush_run(tracker)?;
        }
        Ok(true)
    }

    #[cfg(not(target_arch = "wasm32"))]
    fn flush_run(&mut self, tracker: &mut BudgetTracker) -> Result<(), ConnectError> {
        if self.mem.is_empty() {
            return Ok(());
        }
        let run = SpillStringRun::from_sorted_iter(self.mem.iter().map(String::as_str))?;
        let run_idx_bytes = run
            .block_offsets
            .len()
            .saturating_mul(std::mem::size_of::<u64>());
        self.runs.push(run);
        self.mem.clear();
        tracker.sub(self.mem_bytes);
        self.mem_bytes = 0;
        self.runs_index_bytes = self.runs_index_bytes.saturating_add(run_idx_bytes);
        tracker.add(run_idx_bytes);

        if self.runs.len() >= STRING_RUN_COMPACT_THRESHOLD {
            let old_idx_bytes = self.runs_index_bytes;
            let runs = std::mem::take(&mut self.runs);
            let merged = SpillStringRun::merge_runs(runs)?;
            let new_idx_bytes = merged
                .block_offsets
                .len()
                .saturating_mul(std::mem::size_of::<u64>());
            self.runs.push(merged);
            tracker.sub(old_idx_bytes);
            self.runs_index_bytes = new_idx_bytes;
            tracker.add(new_idx_bytes);
        }
        Ok(())
    }

    fn release(mut self, tracker: &mut BudgetTracker) {
        self.mem.clear();
        tracker.sub(self.mem_bytes);
        #[cfg(not(target_arch = "wasm32"))]
        tracker.sub(self.runs_index_bytes);
    }
}

/// Bounded-memory queue for colliding `(base, slot, is_dir)` tuples produced by
/// Pass 1 of `resolve_date_names`, spilling sequentially to disk when exceeding
/// its budget slice so even a single wide colliding bucket stays within RAM.
struct SpillCollisionStream {
    mem: Vec<(String, u32, bool)>,
    mem_bytes: usize,
    #[cfg(not(target_arch = "wasm32"))]
    budget: usize,
    #[cfg(not(target_arch = "wasm32"))]
    spilled: Option<BufWriter<File>>,
    #[cfg(all(not(target_arch = "wasm32"), not(unix)))]
    path: Option<std::path::PathBuf>,
}

#[cfg(all(not(target_arch = "wasm32"), not(unix)))]
impl Drop for SpillCollisionStream {
    fn drop(&mut self) {
        if let Some(path) = self.path.take() {
            let _ = std::fs::remove_file(path);
        }
    }
}

#[cfg(not(target_arch = "wasm32"))]
fn write_collision_record<W: Write>(
    writer: &mut W,
    base: &str,
    slot: u32,
    is_dir: bool,
) -> Result<(), ConnectError> {
    writer
        .write_all(&slot.to_le_bytes())
        .map_err(|_| spill_io_error())?;
    writer
        .write_all(&[u8::from(is_dir)])
        .map_err(|_| spill_io_error())?;
    write_framed_str(writer, base)?;
    Ok(())
}

#[cfg(not(target_arch = "wasm32"))]
fn read_collision_record<R: Read>(
    reader: &mut R,
    buf: &mut Vec<u8>,
) -> Result<Option<(String, u32, bool)>, ConnectError> {
    let mut header = [0u8; 5];
    match reader.read_exact(&mut header) {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(_) => return Err(spill_io_error()),
    }
    let slot = u32::from_le_bytes([header[0], header[1], header[2], header[3]]);
    let is_dir = header[4] != 0;
    let Some((base, _)) = read_framed_str(reader, buf)? else {
        return Err(spill_io_error());
    };
    Ok(Some((base, slot, is_dir)))
}

impl SpillCollisionStream {
    fn new(budget: usize) -> Self {
        #[cfg(target_arch = "wasm32")]
        let _ = budget;
        Self {
            mem: Vec::new(),
            mem_bytes: 0,
            #[cfg(not(target_arch = "wasm32"))]
            budget: budget.max(1),
            #[cfg(not(target_arch = "wasm32"))]
            spilled: None,
            #[cfg(all(not(target_arch = "wasm32"), not(unix)))]
            path: None,
        }
    }

    fn is_spilled(&self) -> bool {
        #[cfg(not(target_arch = "wasm32"))]
        if self.spilled.is_some() {
            return true;
        }
        false
    }

    fn push(
        &mut self,
        base: String,
        slot: u32,
        is_dir: bool,
        tracker: &mut BudgetTracker,
    ) -> Result<(), ConnectError> {
        #[cfg(not(target_arch = "wasm32"))]
        if let Some(writer) = &mut self.spilled {
            return write_collision_record(writer, &base, slot, is_dir);
        }
        let item_bytes = estimate_collision_item_bytes(&base);
        #[cfg(not(target_arch = "wasm32"))]
        if self.mem_bytes.saturating_add(item_bytes) > self.budget {
            let anon = AnonymousSpillFile::create()?;
            #[cfg(not(unix))]
            let mut anon = anon;
            #[cfg(not(unix))]
            {
                self.path = anon.path.take();
            }
            let mut writer = BufWriter::with_capacity(SPILL_IO_BUFFER_BYTES, anon.file);
            for (prev_base, prev_slot, prev_dir) in self.mem.drain(..) {
                write_collision_record(&mut writer, &prev_base, prev_slot, prev_dir)?;
            }
            tracker.sub(self.mem_bytes);
            self.mem_bytes = 0;
            write_collision_record(&mut writer, &base, slot, is_dir)?;
            self.spilled = Some(writer);
            return Ok(());
        }
        self.mem_bytes = self.mem_bytes.saturating_add(item_bytes);
        tracker.add(item_bytes);
        self.mem.push((base, slot, is_dir));
        Ok(())
    }

    fn drain_each(
        mut self,
        tracker: &mut BudgetTracker,
        mut visit: impl FnMut(&mut BudgetTracker, String, u32, bool) -> Result<(), ConnectError>,
    ) -> Result<(), ConnectError> {
        #[cfg(not(target_arch = "wasm32"))]
        if let Some(mut writer) = self.spilled.take() {
            writer.flush().map_err(|_| spill_io_error())?;
            let mut file = writer.into_inner().map_err(|_| spill_io_error())?;
            file.seek(SeekFrom::Start(0))
                .map_err(|_| spill_io_error())?;
            let mut reader = BufReader::with_capacity(SPILL_IO_BUFFER_BYTES, file);
            let mut buf = Vec::new();
            while let Some((base, slot, is_dir)) = read_collision_record(&mut reader, &mut buf)? {
                visit(tracker, base, slot, is_dir)?;
            }
            return Ok(());
        }
        let mem = std::mem::take(&mut self.mem);
        let bytes = self.mem_bytes;
        self.mem_bytes = 0;
        for (base, slot, is_dir) in mem {
            visit(tracker, base, slot, is_dir)?;
        }
        tracker.sub(bytes);
        Ok(())
    }
}

#[cfg(not(target_arch = "wasm32"))]
fn write_override_record<W: Write>(
    writer: &mut W,
    slot: u32,
    name: &str,
) -> Result<u64, ConnectError> {
    writer
        .write_all(&slot.to_le_bytes())
        .map_err(|_| spill_io_error())?;
    let written = write_framed_str(writer, name)?;
    Ok(4 + written)
}

#[cfg(not(target_arch = "wasm32"))]
fn read_override_record<R: Read>(
    reader: &mut R,
    buf: &mut Vec<u8>,
) -> Result<Option<(u32, String, u64)>, ConnectError> {
    let mut header = [0u8; 4];
    match reader.read_exact(&mut header) {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(_) => return Err(spill_io_error()),
    }
    let slot = u32::from_le_bytes(header);
    let Some((name, consumed)) = read_framed_str(reader, buf)? else {
        return Err(spill_io_error());
    };
    Ok(Some((slot, name, 4 + consumed)))
}

#[cfg(not(target_arch = "wasm32"))]
struct SpillOverrideRun {
    anon: AnonymousSpillFile,
}

#[cfg(not(target_arch = "wasm32"))]
impl SpillOverrideRun {
    fn from_sorted_map(map: &BTreeMap<u32, String>) -> Result<Self, ConnectError> {
        let anon = AnonymousSpillFile::create()?;
        let mut writer = BufWriter::with_capacity(SPILL_IO_BUFFER_BYTES, &anon.file);
        for (&slot, name) in map {
            write_override_record(&mut writer, slot, name)?;
        }
        writer.flush().map_err(|_| spill_io_error())?;
        drop(writer);
        Ok(Self { anon })
    }

    fn open_reader(&mut self) -> Result<SpillOverrideRunReader<'_>, ConnectError> {
        self.anon
            .file
            .seek(SeekFrom::Start(0))
            .map_err(|_| spill_io_error())?;
        Ok(SpillOverrideRunReader {
            reader: BufReader::with_capacity(SPILL_IO_BUFFER_BYTES, &mut self.anon.file),
            buf: Vec::new(),
        })
    }
}

#[cfg(not(target_arch = "wasm32"))]
struct SpillOverrideRunReader<'a> {
    reader: BufReader<&'a mut File>,
    buf: Vec<u8>,
}

#[cfg(not(target_arch = "wasm32"))]
impl SpillOverrideRunReader<'_> {
    fn next_entry(&mut self) -> Result<Option<(u32, String)>, ConnectError> {
        Ok(read_override_record(&mut self.reader, &mut self.buf)?.map(|(s, n, _)| (s, n)))
    }
}

/// Slot-sorted disk-backed disambiguation override map supporting O(log(M/128))
/// range application during `read_page`.
#[cfg(not(target_arch = "wasm32"))]
struct SpilledOverrides {
    /// `(first_slot_in_block, byte_offset)` every `SPILL_BLOCK_ENTRIES` records.
    block_index: Vec<(u32, u64)>,
    file: Mutex<File>,
    #[cfg(not(unix))]
    path: Option<std::path::PathBuf>,
}

#[cfg(all(not(target_arch = "wasm32"), not(unix)))]
impl Drop for SpilledOverrides {
    fn drop(&mut self) {
        if let Some(path) = self.path.take() {
            let _ = std::fs::remove_file(path);
        }
    }
}

#[cfg(not(target_arch = "wasm32"))]
impl SpilledOverrides {
    fn merge_runs(mut runs: Vec<SpillOverrideRun>) -> Result<Self, ConnectError> {
        let mut readers: Vec<SpillOverrideRunReader<'_>> = runs
            .iter_mut()
            .map(SpillOverrideRun::open_reader)
            .collect::<Result<_, _>>()?;
        let mut heap = BinaryHeap::<Reverse<(u32, String, usize)>>::new();
        for (idx, reader) in readers.iter_mut().enumerate() {
            if let Some((slot, name)) = reader.next_entry()? {
                heap.push(Reverse((slot, name, idx)));
            }
        }
        let anon = AnonymousSpillFile::create()?;
        #[cfg(not(unix))]
        let mut anon = anon;
        #[cfg(not(unix))]
        let path = anon.path.take();
        let mut writer = BufWriter::with_capacity(SPILL_IO_BUFFER_BYTES, anon.file);
        let mut block_index = Vec::new();
        let mut offset = 0u64;
        let mut count = 0usize;
        while let Some(Reverse((slot, name, idx))) = heap.pop() {
            if count.is_multiple_of(SPILL_BLOCK_ENTRIES) {
                block_index.push((slot, offset));
            }
            let written = write_override_record(&mut writer, slot, &name)?;
            offset = offset.checked_add(written).ok_or_else(spill_io_error)?;
            count += 1;
            if let Some((next_slot, next_name)) = readers[idx].next_entry()? {
                heap.push(Reverse((next_slot, next_name, idx)));
            }
        }
        writer.flush().map_err(|_| spill_io_error())?;
        let mut file = writer.into_inner().map_err(|_| spill_io_error())?;
        file.seek(SeekFrom::Start(0))
            .map_err(|_| spill_io_error())?;
        Ok(Self {
            block_index,
            file: Mutex::new(file),
            #[cfg(not(unix))]
            path,
        })
    }

    fn visit_all(
        &self,
        mut visit: impl FnMut(u32, &str) -> Result<(), ConnectError>,
    ) -> Result<(), ConnectError> {
        let mut file = self.file.lock().map_err(|_| spill_io_error())?;
        file.seek(SeekFrom::Start(0))
            .map_err(|_| spill_io_error())?;
        let mut reader = BufReader::with_capacity(SPILL_IO_BUFFER_BYTES, &mut *file);
        let mut buf = Vec::new();
        while let Some((slot, name, _)) = read_override_record(&mut reader, &mut buf)? {
            visit(slot, &name)?;
        }
        Ok(())
    }

    fn apply_range(&self, start_slot: u32, page: &mut [ViewEntry]) -> Result<(), ConnectError> {
        if page.is_empty() || self.block_index.is_empty() {
            return Ok(());
        }
        let end_slot = start_slot.saturating_add(page.len() as u32);
        // Find the last block whose `first_slot <= start_slot` (or block 0 if all > start_slot).
        let pos = self
            .block_index
            .partition_point(|&(first_slot, _)| first_slot <= start_slot);
        let block_idx = pos.saturating_sub(1);
        let seek_offset = self.block_index[block_idx].1;

        let mut file = self.file.lock().map_err(|_| spill_io_error())?;
        file.seek(SeekFrom::Start(seek_offset))
            .map_err(|_| spill_io_error())?;
        let mut reader = BufReader::with_capacity(SPILL_IO_BUFFER_BYTES, &mut *file);
        let mut buf = Vec::new();
        while let Some((slot, name, _)) = read_override_record(&mut reader, &mut buf)? {
            if slot < start_slot {
                continue;
            }
            if slot >= end_slot {
                break;
            }
            page[(slot - start_slot) as usize].name = name;
        }
        Ok(())
    }
}

struct OverrideBacking {
    mem: BTreeMap<u32, String>,
    mem_bytes: usize,
    #[cfg(not(target_arch = "wasm32"))]
    budget: usize,
    #[cfg(not(target_arch = "wasm32"))]
    runs: Vec<SpillOverrideRun>,
}

impl OverrideBacking {
    fn new(budget: usize) -> Self {
        #[cfg(target_arch = "wasm32")]
        let _ = budget;
        Self {
            mem: BTreeMap::new(),
            mem_bytes: 0,
            #[cfg(not(target_arch = "wasm32"))]
            budget: budget.max(1),
            #[cfg(not(target_arch = "wasm32"))]
            runs: Vec::new(),
        }
    }

    fn insert(
        &mut self,
        slot: u32,
        name: String,
        tracker: &mut BudgetTracker,
    ) -> Result<(), ConnectError> {
        let item_bytes = estimate_override_entry_bytes(&name);
        #[cfg(not(target_arch = "wasm32"))]
        if !self.mem.is_empty() && self.mem_bytes.saturating_add(item_bytes) > self.budget {
            self.flush_run(tracker)?;
        }
        self.mem.insert(slot, name);
        self.mem_bytes = self.mem_bytes.saturating_add(item_bytes);
        tracker.add(item_bytes);
        #[cfg(not(target_arch = "wasm32"))]
        if self.mem_bytes > self.budget {
            self.flush_run(tracker)?;
        }
        Ok(())
    }

    #[cfg(not(target_arch = "wasm32"))]
    fn flush_run(&mut self, tracker: &mut BudgetTracker) -> Result<(), ConnectError> {
        if self.mem.is_empty() {
            return Ok(());
        }
        let run = SpillOverrideRun::from_sorted_map(&self.mem)?;
        self.runs.push(run);
        self.mem.clear();
        tracker.sub(self.mem_bytes);
        self.mem_bytes = 0;
        Ok(())
    }

    fn finish(
        self,
        tracker: &mut BudgetTracker,
    ) -> Result<(FinishedOverrides, bool), ConnectError> {
        #[cfg(not(target_arch = "wasm32"))]
        {
            let mut this = self;
            if !this.runs.is_empty() {
                this.flush_run(tracker)?;
                let spilled = SpilledOverrides::merge_runs(this.runs)?;
                return Ok((FinishedOverrides::Spilled(spilled), true));
            }
            Ok((FinishedOverrides::Memory(this.mem), false))
        }
        #[cfg(target_arch = "wasm32")]
        {
            let _ = tracker;
            Ok((FinishedOverrides::Memory(self.mem), false))
        }
    }
}

enum FinishedOverrides {
    Memory(BTreeMap<u32, String>),
    #[cfg(not(target_arch = "wasm32"))]
    Spilled(SpilledOverrides),
}

impl FinishedOverrides {
    fn visit_all(
        &self,
        mut visit: impl FnMut(u32, &str) -> Result<(), ConnectError>,
    ) -> Result<(), ConnectError> {
        match self {
            Self::Memory(map) => {
                for (&slot, name) in map {
                    visit(slot, name)?;
                }
                Ok(())
            }
            #[cfg(not(target_arch = "wasm32"))]
            Self::Spilled(spilled) => spilled.visit_all(visit),
        }
    }

    fn apply_range(&self, start_slot: u32, page: &mut [ViewEntry]) -> Result<(), ConnectError> {
        match self {
            Self::Memory(map) => {
                for (idx, entry) in page.iter_mut().enumerate() {
                    let slot = start_slot + idx as u32;
                    if let Some(renamed) = map.get(&slot) {
                        entry.name.clone_from(renamed);
                    }
                }
                Ok(())
            }
            #[cfg(not(target_arch = "wasm32"))]
            Self::Spilled(spilled) => spilled.apply_range(start_slot, page),
        }
    }
}

/// Two-phase streaming directory materialization builder.
pub(super) struct DirectoryMaterializer {
    mode: NamingMode,
    budget: MaterializeBudget,
    entry_budget: usize,
    entries: EntryBacking,
    sorter: CandidateSorter,
    name_hashes: Vec<u64>,
    total_entries: usize,
    tracker: BudgetTracker,
}

impl DirectoryMaterializer {
    pub(super) fn new(mode: NamingMode, budget: MaterializeBudget) -> Self {
        let entry_budget = (budget.max_memory_bytes / 2).max(1);
        let sort_budget = budget.max_memory_bytes.saturating_sub(entry_budget).max(1);
        Self {
            mode,
            budget,
            entry_budget,
            entries: EntryBacking::new(),
            sorter: CandidateSorter::new(sort_budget),
            name_hashes: Vec::new(),
            total_entries: 0,
            tracker: BudgetTracker::default(),
        }
    }

    pub(super) fn push_page(&mut self, page: Vec<ExecutedEntry>) -> Result<(), ConnectError> {
        if page.len() > self.budget.max_entries as usize - self.total_entries {
            return Err(ConnectError::resource_exhausted(
                "materialized directory entry limit",
            ));
        }
        for mut item in page {
            let slot = u32::try_from(self.total_entries).map_err(|_| name_capacity())?;
            match self.mode {
                NamingMode::Calendar => {
                    self.name_hashes.push(name_hash64(&item.entry.name));
                    self.entries
                        .push(item.entry, self.entry_budget, &mut self.tracker)?;
                }
                NamingMode::DateNames => {
                    item.normalize_literal();
                    let base = item.entry.name.clone();
                    let is_dir = matches!(item.entry.target, ViewTarget::Directory { .. });
                    let collision_key = match item.collision_key {
                        Some(key) => key,
                        None => DateCollisionKey::for_entry(&item.entry)?,
                    };
                    self.name_hashes.push(name_hash64(&base));
                    self.entries
                        .push(item.entry, self.entry_budget, &mut self.tracker)?;
                    self.sorter.push(
                        NamingCandidate {
                            base,
                            sort_key: CandidateSortKey::Date(collision_key),
                            slot,
                            is_dir,
                        },
                        &mut self.tracker,
                    )?;
                }
                NamingMode::ReadableNames => {
                    let (base, _) = readable_names::parse(&item.entry.name)?;
                    let canonical = readable_names::numbered(&base, 0)?;
                    let id_key = identity_key(&item.entry)?;
                    item.entry.name = canonical.clone();
                    self.name_hashes.push(name_hash64(&canonical));
                    self.entries
                        .push(item.entry, self.entry_budget, &mut self.tracker)?;
                    self.sorter.push(
                        NamingCandidate {
                            base: canonical,
                            sort_key: CandidateSortKey::Identity(id_key),
                            slot,
                            is_dir: false,
                        },
                        &mut self.tracker,
                    )?;
                }
            }
            self.total_entries += 1;
        }
        Ok(())
    }

    pub(super) fn finish(
        mut self,
        generation: ViewGeneration,
    ) -> Result<MaterializedDirectory, ConnectError> {
        let mut colliding_entries = 0usize;
        let mut collisions_spilled = false;

        if self.mode != NamingMode::Calendar {
            self.sorter.prepare_for_scan(
                self.mode,
                self.budget.max_memory_bytes,
                &mut self.tracker,
            )?;
        }
        let (occupied_budget, stream_budget, override_budget) = resolution_budgets(
            self.budget
                .max_memory_bytes
                .saturating_sub(self.tracker.live_bytes),
        );
        let mut overrides_backing = OverrideBacking::new(override_budget);

        match self.mode {
            NamingMode::Calendar => {}
            NamingMode::ReadableNames => {
                collisions_spilled = resolve_readable_names(
                    &mut self.sorter,
                    occupied_budget,
                    &mut overrides_backing,
                    &mut self.tracker,
                    &mut colliding_entries,
                )?;
            }
            NamingMode::DateNames => {
                collisions_spilled = resolve_date_names(
                    &mut self.sorter,
                    occupied_budget,
                    stream_budget,
                    &mut overrides_backing,
                    &mut self.tracker,
                    &mut colliding_entries,
                )?;
            }
        }

        let (overrides, overrides_spilled) = overrides_backing.finish(&mut self.tracker)?;
        let name_hashes = &mut self.name_hashes;
        overrides.visit_all(|slot, final_name| {
            name_hashes[slot as usize] = name_hash64(final_name);
            Ok(())
        })?;
        let mut name_index: Vec<(u64, u32)> = self
            .name_hashes
            .into_iter()
            .enumerate()
            .map(|(slot, hash)| (hash, slot as u32))
            .collect();
        name_index.sort_unstable();

        let stats = MaterializeStats {
            total_entries: self.total_entries,
            colliding_entries,
            entries_spilled: self.entries.is_spilled(),
            sort_runs_spilled: self.sorter.spilled_runs(),
            collisions_spilled,
            overrides_spilled,
            peak_buffer_bytes: self.tracker.peak_bytes,
        };
        let entries = self.entries.finish()?;

        Ok(MaterializedDirectory {
            generation,
            mode: self.mode,
            entries,
            overrides,
            name_index,
            stats,
        })
    }
}

fn resolution_budgets(remaining: usize) -> (usize, usize, usize) {
    let occupied = (remaining / 2).max(1);
    let stream = (remaining / 4).max(1);
    let overrides = remaining
        .saturating_sub(occupied)
        .saturating_sub(stream)
        .max(1);
    (occupied, stream, overrides)
}

fn reserves_ordinal(base: &str) -> bool {
    date_names::strip_collision_ordinal(base, false).is_some()
        || date_names::strip_collision_ordinal(base, true).is_some()
}

fn resolve_readable_names(
    sorter: &mut CandidateSorter,
    used_budget: usize,
    overrides: &mut OverrideBacking,
    tracker: &mut BudgetTracker,
    colliding_entries: &mut usize,
) -> Result<bool, ConnectError> {
    let mut used = SpillStringSet::new(used_budget);
    let mut prev_base: Option<String> = None;
    let mut prev_sort_key: Option<CandidateSortKey> = None;
    let mut group_len = 0usize;

    sorter.visit_sorted(|cand| {
        if prev_base.as_deref() == Some(cand.base.as_str()) {
            if prev_sort_key.as_ref() == Some(&cand.sort_key) {
                return Err(plan::invalid("duplicate materialized entry identity"));
            }
            let rank = group_len;
            if group_len == 1 {
                *colliding_entries += 2;
            } else {
                *colliding_entries += 1;
            }
            group_len += 1;
            if group_len > date_names::MAX_IDENTICAL_BASE_COLLISIONS {
                return Err(name_capacity());
            }
            prev_sort_key = Some(cand.sort_key);
            let base = prev_base.as_deref().unwrap_or("");
            let used_len = used.len();
            let name =
                readable_names::numbered_materialized_with(base, rank, used_len, |candidate| {
                    used.contains(candidate)
                })?;
            if rank >= readable_names::BUCKET_LIMIT as usize
                && !used.insert(name.clone(), tracker)?
            {
                return Err(plan::invalid("duplicate materialized directory name"));
            }
            overrides.insert(cand.slot, name, tracker)?;
        } else {
            prev_base = Some(cand.base);
            prev_sort_key = Some(cand.sort_key);
            group_len = 1;
        }
        Ok(())
    })?;

    let spilled = used.is_spilled();
    used.release(tracker);
    Ok(spilled)
}

fn resolve_date_names(
    sorter: &mut CandidateSorter,
    occupied_budget: usize,
    stream_budget: usize,
    overrides: &mut OverrideBacking,
    tracker: &mut BudgetTracker,
    colliding_entries: &mut usize,
) -> Result<bool, ConnectError> {
    let mut occupied = SpillStringSet::new(occupied_budget);
    let mut collisions = SpillCollisionStream::new(stream_budget);

    // Pass 1: single O(1)-state pass over sorted candidates.
    // - Captures only colliding duplicate slots (`rank >= 1`) into a
    //   disk-spillable collision stream.
    // - Reserves every colliding base AND every literal name anywhere in the
    //   directory that carries a ` (N)` suffix (since generated disambiguated
    //   candidates always end with ` (N)` / ` (N).ext`), guaranteeing global
    //   parity even when literal `a (2).jpg` or an earlier sort key sits on
    //   the last page.
    let mut prev_base: Option<String> = None;
    let mut prev_sort_key: Option<CandidateSortKey> = None;
    let mut group_len = 0usize;

    sorter.visit_sorted(|cand| {
        if prev_base.as_deref() == Some(cand.base.as_str()) {
            if prev_sort_key.as_ref() == Some(&cand.sort_key) {
                return Err(plan::invalid("duplicate date directory entry identity"));
            }
            if group_len == 1 {
                *colliding_entries += 2;
                occupied.insert(cand.base.clone(), tracker)?;
            } else {
                *colliding_entries += 1;
            }
            group_len += 1;
            if group_len > date_names::MAX_IDENTICAL_BASE_COLLISIONS {
                return Err(name_capacity());
            }
            prev_sort_key = Some(cand.sort_key);
            collisions.push(cand.base, cand.slot, cand.is_dir, tracker)?;
        } else {
            if let Some(finished_base) = prev_base.take()
                && group_len == 1
                && reserves_ordinal(&finished_base)
            {
                occupied.insert(finished_base, tracker)?;
            }
            prev_base = Some(cand.base);
            prev_sort_key = Some(cand.sort_key);
            group_len = 1;
        }
        Ok(())
    })?;
    if let Some(finished_base) = prev_base.take()
        && group_len == 1
        && reserves_ordinal(&finished_base)
    {
        occupied.insert(finished_base, tracker)?;
    }

    if *colliding_entries == 0 {
        let spilled = occupied.is_spilled() || collisions.is_spilled();
        occupied.release(tracker);
        collisions.drain_each(tracker, |_, _, _, _| Ok(()))?;
        return Ok(spilled);
    }

    // Pass 2: stream colliding duplicate slots in exact `base ASC` +
    // `DateCollisionKey ASC` order, assigning ordinals identically to
    // `date_names::assign_materialized` while spilling both `occupied` and
    // `overrides` under budget.
    let stream_spilled = collisions.is_spilled();
    let mut cur_base = String::new();
    let mut next_number = 2u32;
    collisions.drain_each(tracker, |tracker, base, slot, is_dir| {
        if base != cur_base {
            cur_base = base;
            next_number = 2;
        }
        loop {
            let candidate = date_names::numbered(&cur_base, next_number, is_dir)?;
            next_number = next_number.checked_add(1).ok_or_else(name_capacity)?;
            if occupied.insert(candidate.clone(), tracker)? {
                overrides.insert(slot, candidate, tracker)?;
                break;
            }
        }
        Ok(())
    })?;

    let spilled = stream_spilled || occupied.is_spilled();
    occupied.release(tracker);
    Ok(spilled)
}

/// Fixed-generation materialized directory supporting bounded-memory streaming
/// page reads and O(log N) indexed name lookups over globally disambiguated
/// sibling names.
pub struct MaterializedDirectory {
    generation: ViewGeneration,
    mode: NamingMode,
    entries: FinishedEntries,
    overrides: FinishedOverrides,
    name_index: Vec<(u64, u32)>,
    stats: MaterializeStats,
}

impl MaterializedDirectory {
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn generation(&self) -> &ViewGeneration {
        &self.generation
    }

    pub fn stats(&self) -> MaterializeStats {
        self.stats
    }

    /// Stream one disambiguated page `[offset .. (offset + limit).min(len)]` in
    /// deterministic display order without loading the entire directory into RAM.
    pub fn read_page(&self, offset: usize, limit: usize) -> Result<Vec<ViewEntry>, ConnectError> {
        let total = self.len();
        if offset > total {
            return Err(plan::invalid("materialized page offset out of bounds"));
        }
        let end = offset.saturating_add(limit).min(total);
        let mut page = self.entries.read_range(offset, end)?;
        self.overrides.apply_range(offset as u32, &mut page)?;
        Ok(page)
    }

    /// O(log N) indexed lookup over the final globally disambiguated names,
    /// reading only the matching slot(s) from memory or the spill file.
    ///
    /// For clean-NFC directories (`DateNames` / `Calendar`), normalizes `name`
    /// to NFC before enforcing the 255-byte component limit and probing the
    /// index so validation and lookup match stateless `Views::lookup`.
    pub fn lookup_name(&self, name: &str) -> Result<Option<ViewEntry>, ConnectError> {
        let clean_nfc = matches!(self.mode, NamingMode::DateNames | NamingMode::Calendar);
        let lookup = date_names::normalize_lookup_component(name, clean_nfc)?;
        let target = name_hash64(lookup.as_ref());
        let start = self.name_index.partition_point(|(h, _)| *h < target);
        for &(hash, slot) in &self.name_index[start..] {
            if hash != target {
                break;
            }
            let page = self.read_page(slot as usize, 1)?;
            if let Some(entry) = page.into_iter().next()
                && entry.name == lookup.as_ref()
            {
                return Ok(Some(entry));
            }
        }
        Ok(None)
    }

    /// Materialize all disambiguated entries into a `Vec<ViewEntry>`.
    pub fn into_vec(self) -> Result<Vec<ViewEntry>, ConnectError> {
        match (self.entries, self.overrides) {
            (FinishedEntries::Memory(mut entries), FinishedOverrides::Memory(overrides)) => {
                for (slot, renamed) in overrides {
                    entries[slot as usize].name = renamed;
                }
                Ok(entries)
            }
            #[cfg(not(target_arch = "wasm32"))]
            (entries, overrides) => {
                let total = entries.len();
                let mut out = Vec::with_capacity(total);
                let mut offset = 0usize;
                while offset < total {
                    let end = offset.saturating_add(SPILL_BLOCK_ENTRIES).min(total);
                    let mut page = entries.read_range(offset, end)?;
                    overrides.apply_range(offset as u32, &mut page)?;
                    offset += page.len();
                    out.extend(page);
                }
                Ok(out)
            }
        }
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    use super::*;
    use crate::library::{ItemContentKind, ItemFile, ItemSpaceKey, ItemSummary};

    fn test_generation() -> ViewGeneration {
        ViewGeneration {
            epoch: "00000000-0000-0000-0000-000000000001".into(),
            change_head: 1,
            plan: "test-plan".into(),
        }
    }

    fn file_entry(id: &str, name: &str, mtime_ns: i64) -> ExecutedEntry {
        let entry = ViewEntry {
            identity: EntryIdentity::Item {
                unit: ResultUnit::Work,
                id: id.into(),
            },
            target: ViewTarget::File {
                item: ItemSummary {
                    id: id.into(),
                    kind: ItemContentKind::File,
                    types: vec!["trove:file".into()],
                    title: name.into(),
                    file: Some(ItemFile {
                        hash: format!("{id:0>64}"),
                        size: 128,
                        media_type: "image/jpeg".into(),
                    }),
                    alive: true,
                },
            },
            name: name.into(),
            field_used: None,
            date_family: None,
            mtime_ns: Some(mtime_ns),
        };
        ExecutedEntry::plain(entry, false)
    }

    fn dir_entry(id: &str, name: &str, mtime_ns: i64) -> ExecutedEntry {
        let entry = ViewEntry {
            identity: EntryIdentity::Directory {
                key: DirectoryKey {
                    library: ItemSpaceKey {
                        app_id: "trove".into(),
                        workspace_id: "spill".into(),
                    },
                    view: "date-type".into(),
                    node: "n".into(),
                    groups: vec![GroupBinding {
                        node: "n".into(),
                        value: GroupValue::Item { id: id.into() },
                    }],
                },
            },
            target: ViewTarget::Directory {
                key: DirectoryKey {
                    library: ItemSpaceKey {
                        app_id: "trove".into(),
                        workspace_id: "spill".into(),
                    },
                    view: "date-type".into(),
                    node: "n".into(),
                    groups: vec![GroupBinding {
                        node: "n".into(),
                        value: GroupValue::Item { id: id.into() },
                    }],
                },
            },
            name: name.into(),
            field_used: None,
            date_family: None,
            mtime_ns: Some(mtime_ns),
        };
        ExecutedEntry::plain(entry, false)
    }

    #[test]
    fn only_spill_the_sort_run_when_remaining_space_cannot_cover_collisions() {
        for dense in [false, true] {
            let mut rows = Vec::new();
            for i in 0..256 {
                let name = match i {
                    0 | 1 | 255 => "shared.jpg".to_owned(),
                    254 => "shared (2).jpg".to_owned(),
                    _ if dense => "shared.jpg".to_owned(),
                    _ => format!("video-{i:05}.jpg"),
                };
                rows.push(file_entry(&format!("file-{i}"), &name, 256 - i));
            }
            // Pick a budget independent of the target's enum layout. Both
            // halves fit individually, but their sum crosses the halfway mark.
            let mut probe =
                DirectoryMaterializer::new(NamingMode::DateNames, MaterializeBudget::default());
            probe.push_page(rows.clone()).unwrap();
            let total = probe.tracker.live_bytes;
            let keys = probe.sorter.in_memory_bytes;
            let budget = total + keys.max(total - keys);
            drop(probe);

            let mut builder = DirectoryMaterializer::new(
                NamingMode::DateNames,
                MaterializeBudget::new(256, budget),
            );
            for page in rows.chunks(128) {
                builder.push_page(page.to_vec()).unwrap();
            }
            let result = builder.finish(test_generation()).unwrap();
            let stats = result.stats();
            assert!(stats.peak_buffer_bytes <= budget);
            assert!(!stats.entries_spilled);
            assert_eq!(stats.sort_runs_spilled, usize::from(dense));
            date_names::assign_materialized(&mut rows).unwrap();
            let expected: Vec<_> = rows.into_iter().map(|row| row.entry).collect();
            assert_eq!(result.read_page(0, 128).unwrap(), expected[..128]);
            assert_eq!(result.read_page(128, 128).unwrap(), expected[128..]);
        }
    }

    // Isolate the cost after hydration. The full allocator is independent of
    // the streaming sort, spill files and slot overrides under test.
    #[test]
    #[ignore = "offline same-day sibling naming and paging measurement"]
    fn same_day_materialization_scale() {
        use std::time::Instant;
        for total in [10_000usize, 41_651] {
            let mut source = Vec::with_capacity(total);
            source.push(dir_entry("other", "other", 1_782_835_200_000_000_000));
            for index in 1..total {
                let uuid = |kind: u8| format!("00000000-0000-4000-800{kind}-{index:012}");
                let name = match index {
                    1 | 2 => "fixture. shared.mp4".to_owned(),
                    n if n == total - 2 => "fixture. shared (2).mp4".to_owned(),
                    n if n == total - 1 => "fixture. shared.mp4".to_owned(),
                    _ => format!("fixture. video-{index:05}.mp4"),
                };
                let mut item = file_entry(&uuid(4), &name, 0);
                item.entry.identity = EntryIdentity::Representation {
                    work: uuid(1),
                    artifact: uuid(2),
                    binding: uuid(3),
                    file: uuid(4),
                    alias: None,
                };
                item.entry.mtime_ns = None;
                if let ViewTarget::File { item } = &mut item.entry.target {
                    item.file = Some(ItemFile {
                        hash: format!("{index:064x}"),
                        size: 1024,
                        media_type: "video/mp4".into(),
                    });
                }
                item.collision_key = Some(
                    DateCollisionKey::for_representation(
                        &item.entry,
                        Some(1_782_835_200_000 + (total - index) as i64),
                        uuid(2),
                        None,
                    )
                    .unwrap(),
                );
                source.push(item);
            }
            let mut expected = source.clone();
            date_names::assign_materialized(&mut expected).unwrap();
            let expected: Vec<_> = expected.into_iter().map(|item| item.entry).collect();
            assert_eq!(expected[1].name, "fixture. shared (4).mp4");
            assert_eq!(expected[2].name, "fixture. shared (3).mp4");
            let mut pages = source.into_iter();
            let start = Instant::now();
            let mut builder =
                DirectoryMaterializer::new(NamingMode::DateNames, MaterializeBudget::default());
            for _ in (0..total).step_by(128) {
                builder
                    .push_page(pages.by_ref().take(128).collect())
                    .unwrap();
            }
            let buffered = start.elapsed();
            let directory = builder.finish(test_generation()).unwrap();
            let finished = start.elapsed();
            let first = directory.read_page(0, 128).unwrap();
            let first_elapsed = start.elapsed();
            assert_eq!(first, expected[..128]);
            let warm = Instant::now();
            let replay = directory.read_page(0, 128).unwrap();
            let replay_elapsed = warm.elapsed();
            assert_eq!(replay, first);
            let rest = Instant::now();
            for offset in (128..total).step_by(128) {
                assert_eq!(
                    directory.read_page(offset, 128).unwrap(),
                    expected[offset..(offset + 128).min(total)]
                );
            }
            let continued = rest.elapsed();
            assert_eq!(directory.len(), total);
            assert!(directory.stats().peak_buffer_bytes <= DEFAULT_MATERIALIZE_MEMORY_BUDGET_BYTES);
            for index in [1, 2, 128, total - 2, total - 1] {
                let item = &expected[index];
                assert_eq!(
                    directory.lookup_name(&item.name).unwrap().as_ref(),
                    Some(item)
                );
            }
            eprintln!(
                "date-type hydrated={total} pages={} buffer={buffered:?} finish={:?} first128={first_elapsed:?} replay128={replay_elapsed:?} rest={continued:?} stats={:?}",
                total.div_ceil(128),
                finished - buffered,
                directory.stats()
            );
        }
    }

    #[test]
    fn streaming_spill_date_names_late_page_literal_and_earlier_sort_key_exact_parity() {
        // Page 1: two `a.jpg` entries with middle/late sort keys, a directory
        // collision, and an NFD stem matching a late-page NFC duplicate.
        let mut all_items = vec![
            file_entry("a-mid-1", "a.jpg", 2_000_000_000),
            file_entry("a-mid-2", "a.jpg", 3_000_000_000),
            dir_entry("d-late", "gallery", 5_000_000_000),
            file_entry("nfd-2", "cafe\u{0301}.png", 4_000_000_000),
        ];

        // Middle pages: 350 unique filler items so memory budget is exceeded and
        // multiple external sort runs spill to anonymous files.
        for i in 0..350usize {
            all_items.push(file_entry(
                &format!("filler-{i:04}"),
                &format!("unique-item-{i:04}-payload-padding.jpg"),
                10_000_000_000 + (i as i64) * 1_000_000,
            ));
        }

        // LAST page: literal `a (2).jpg`, an EARLIER sort-key `a.jpg`,
        // literal directory `gallery (2)` + earlier `gallery`, and earlier NFC `café.png`.
        all_items.push(file_entry("a-literal-2", "a (2).jpg", 9_000_000_000));
        all_items.push(file_entry("a-earliest", "a.jpg", 1_000_000_000));
        all_items.push(dir_entry("d-literal-2", "gallery (2)", 9_000_000_000));
        all_items.push(dir_entry("d-earliest", "gallery", 1_000_000_000));
        all_items.push(file_entry("nfc-1", "caf\u{00e9}.png", 1_000_000_000));

        // Reference full in-memory naming.
        let mut expected_items = all_items.clone();
        date_names::assign_materialized(&mut expected_items).unwrap();
        let expected: Vec<ViewEntry> = expected_items.into_iter().map(|i| i.entry).collect();

        // Two-phase bounded streaming with tight 4 KiB memory budget forcing both
        // entry spill and multi-run external sort spill.
        let mut materializer = DirectoryMaterializer::new(
            NamingMode::DateNames,
            MaterializeBudget::new(10_000, 4 * 1024),
        );
        for chunk in all_items.chunks(36) {
            materializer.push_page(chunk.to_vec()).unwrap();
        }
        let materialized = materializer.finish(test_generation()).unwrap();

        assert!(
            materialized.stats().entries_spilled,
            "expected tight 4 KiB budget to spill Phase 1 entries"
        );
        assert!(
            materialized.stats().sort_runs_spilled >= 2,
            "expected tight 4 KiB budget to spill >=2 external sort runs, got {}",
            materialized.stats().sort_runs_spilled
        );
        assert!(
            materialized.stats().peak_buffer_bytes <= 4 * 1024,
            "peak buffer bytes {} exceeded 4 KiB budget",
            materialized.stats().peak_buffer_bytes
        );
        assert_eq!(materialized.len(), expected.len());

        // Page 1 must reflect the LAST page's literal `a (2).jpg` reservation AND
        // the LAST page's earlier sort-key `a.jpg`!
        let page1 = materialized.read_page(0, 36).unwrap();
        assert_eq!(page1[0].name, "a (3).jpg");
        assert_eq!(page1[1].name, "a (4).jpg");
        assert_eq!(page1[2].name, "gallery (3)");
        assert_eq!(page1[3].name, "caf\u{00e9} (2).png");

        // Stream all Phase 2 pages in deterministic order and verify 100% parity.
        let mut streamed = Vec::with_capacity(materialized.len());
        let mut offset = 0usize;
        while offset < materialized.len() {
            let page = materialized.read_page(offset, 37).unwrap();
            assert!(!page.is_empty());
            offset += page.len();
            streamed.extend(page);
        }
        assert_eq!(streamed, expected);

        // Verify last-page entries took the literal `(2)` and earliest base names.
        let tail = &streamed[streamed.len() - 5..];
        assert_eq!(tail[0].name, "a (2).jpg");
        assert_eq!(tail[1].name, "a.jpg");
        assert_eq!(tail[2].name, "gallery (2)");
        assert_eq!(tail[3].name, "gallery");
        assert_eq!(tail[4].name, "caf\u{00e9}.png");

        // O(log N) lookup_name must resolve every disambiguated entry accurately.
        for entry in &expected {
            let found = materialized
                .lookup_name(&entry.name)
                .unwrap()
                .expect("every finalized name must be indexed");
            assert_eq!(found, *entry);
        }
        assert!(
            materialized
                .lookup_name("nonexistent.jpg")
                .unwrap()
                .is_none()
        );
        assert_eq!(materialized.into_vec().unwrap(), expected);
    }

    #[test]
    fn wide_245b_colliding_directory_spills_occupied_and_overrides_within_strict_8kib_budget() {
        let long_base = format!("{}.jpg", "x".repeat(241));
        assert_eq!(long_base.len(), 245);
        let literal_5 = format!("{} (5).jpg", "x".repeat(241));
        let literal_100 = format!("{} (100).jpg", "x".repeat(241));

        // 320 colliding siblings sharing a 245-byte base name (unspilled occupied +
        // overrides alone would exceed 160 KiB!) plus late literal reservations.
        let mut all_items = Vec::with_capacity(322);
        for i in 0..320usize {
            // Scramble mtime order across pages so external sort must globally order them.
            let mtime = if i == 319 {
                1_000_000
            } else {
                10_000_000_000 + ((319 - i) as i64) * 1_000_000
            };
            all_items.push(file_entry(&format!("col-{i:04}"), &long_base, mtime));
        }
        all_items.push(file_entry("lit-5", &literal_5, 90_000_000_000));
        all_items.push(file_entry("lit-100", &literal_100, 91_000_000_000));

        let mut expected_items = all_items.clone();
        date_names::assign_materialized(&mut expected_items).unwrap();
        let expected: Vec<ViewEntry> = expected_items.into_iter().map(|i| i.entry).collect();

        let budget_bytes = 8 * 1024;
        let mut materializer = DirectoryMaterializer::new(
            NamingMode::DateNames,
            MaterializeBudget::new(10_000, budget_bytes),
        );
        for chunk in all_items.chunks(25) {
            materializer.push_page(chunk.to_vec()).unwrap();
        }
        let materialized = materializer.finish(test_generation()).unwrap();
        let stats = materialized.stats();

        assert!(stats.entries_spilled, "entries must spill under 8 KiB");
        assert!(
            stats.sort_runs_spilled >= 2,
            "sort runs must spill under 8 KiB"
        );
        assert!(
            stats.collisions_spilled,
            "collision occupied/stream state must spill under 8 KiB"
        );
        assert!(
            stats.overrides_spilled,
            "disambiguation overrides must spill under 8 KiB"
        );
        assert!(
            stats.peak_buffer_bytes <= budget_bytes,
            "peak_buffer_bytes {} must stay strictly <= budget {}",
            stats.peak_buffer_bytes,
            budget_bytes
        );

        let mut streamed = Vec::with_capacity(materialized.len());
        let mut offset = 0usize;
        while offset < materialized.len() {
            let page = materialized.read_page(offset, 29).unwrap();
            offset += page.len();
            streamed.extend(page);
        }
        assert_eq!(streamed, expected);

        // Verify late literals preserved their exact slots and lookup_name works over spilled overrides.
        assert_eq!(
            materialized
                .lookup_name(&literal_5)
                .unwrap()
                .unwrap()
                .identity,
            expected[320].identity
        );
        assert_eq!(
            materialized
                .lookup_name(&literal_100)
                .unwrap()
                .unwrap()
                .identity,
            expected[321].identity
        );
        assert_eq!(
            materialized
                .lookup_name(&long_base)
                .unwrap()
                .unwrap()
                .identity,
            expected[319].identity
        );
    }

    #[test]
    fn streaming_spill_readable_names_and_calendar_exact_parity() {
        let mut raw_entries = Vec::new();
        raw_entries.push(file_entry("id-z", "shared.txt", 100));
        for i in 0..280usize {
            raw_entries.push(file_entry(
                &format!("u-{i:04}"),
                &format!("readable-padding-entry-{i:04}.txt"),
                200 + i as i64,
            ));
        }
        // Late-page duplicates with lexicographically earlier identities + >128 collisions
        // on a long base to exercise `used` overflow spilling in `ReadableNames` mode.
        raw_entries.push(file_entry("id-a", "shared.txt", 300));
        raw_entries.push(file_entry("id-m", "shared.txt", 400));
        let long_readable = format!("{}.txt", "r".repeat(240));
        for i in 0..140usize {
            raw_entries.push(file_entry(
                &format!("rl-{i:04}"),
                &long_readable,
                500 + i as i64,
            ));
        }

        let mut expected: Vec<ViewEntry> = raw_entries.iter().map(|i| i.entry.clone()).collect();
        executor::assign_materialized_names_pub(&mut expected).unwrap();

        let budget_bytes = 8 * 1024;
        let mut materializer = DirectoryMaterializer::new(
            NamingMode::ReadableNames,
            MaterializeBudget::new(10_000, budget_bytes),
        );
        for chunk in raw_entries.chunks(32) {
            materializer.push_page(chunk.to_vec()).unwrap();
        }
        let materialized = materializer.finish(test_generation()).unwrap();
        let stats = materialized.stats();
        assert!(stats.entries_spilled);
        assert!(stats.sort_runs_spilled >= 2);
        assert!(stats.overrides_spilled);
        assert!(
            stats.peak_buffer_bytes <= budget_bytes,
            "readable_names peak {} must stay <= budget {}",
            stats.peak_buffer_bytes,
            budget_bytes
        );

        let mut streamed = Vec::new();
        let mut offset = 0usize;
        while offset < materialized.len() {
            let page = materialized.read_page(offset, 29).unwrap();
            offset += page.len();
            streamed.extend(page);
        }
        assert_eq!(streamed, expected);
        for entry in &expected {
            assert_eq!(
                materialized.lookup_name(&entry.name).unwrap().as_ref(),
                Some(entry)
            );
        }

        // Calendar mode preserves names verbatim while still spilling and indexing cleanly.
        let mut cal = DirectoryMaterializer::new(
            NamingMode::Calendar,
            MaterializeBudget::new(10_000, 4 * 1024),
        );
        let cal_items: Vec<ExecutedEntry> = (0..260usize)
            .map(|i| {
                dir_entry(
                    &format!("2026-01-{i:03}"),
                    &format!("2026-{i:03}"),
                    i as i64,
                )
            })
            .collect();
        for chunk in cal_items.chunks(40) {
            cal.push_page(chunk.to_vec()).unwrap();
        }
        let cal_done = cal.finish(test_generation()).unwrap();
        assert!(cal_done.stats().entries_spilled);
        assert!(cal_done.stats().peak_buffer_bytes <= 4 * 1024);
        assert_eq!(
            cal_done.lookup_name("2026-259").unwrap().unwrap().name,
            "2026-259"
        );
        let cal_expected: Vec<ViewEntry> = cal_items.into_iter().map(|i| i.entry).collect();
        assert_eq!(cal_done.into_vec().unwrap(), cal_expected);
    }

    #[test]
    fn lookup_name_normalizes_nfd_before_length_check_and_index_probe() {
        let long_nfc = "が".repeat(80); // 240 bytes in NFC (<= 255)
        let long_nfd = "か\u{3099}".repeat(80); // 480 bytes in NFD (> 255 raw, 240 bytes NFC)
        assert_eq!(long_nfc.len(), 240);
        assert_eq!(long_nfd.len(), 480);

        let too_long_nfd = "か\u{3099}".repeat(86); // 516 bytes NFD -> 258 bytes NFC (> 255)
        assert_eq!(too_long_nfd.len(), 516);

        let mut entries = vec![
            file_entry("nfc-short", "caf\u{00e9}.png", 100),
            dir_entry("nfc-long", &long_nfc, 200),
        ];
        // Add extra entries to cover both in-memory and spilled materialization.
        for i in 0..80usize {
            entries.push(file_entry(
                &format!("pad-{i:03}"),
                &format!("pad-{i:03}.jpg"),
                300 + i as i64,
            ));
        }

        for budget_bytes in [64 * 1024, 2 * 1024] {
            let mut mat = DirectoryMaterializer::new(
                NamingMode::DateNames,
                MaterializeBudget::new(10_000, budget_bytes),
            );
            for chunk in entries.chunks(16) {
                mat.push_page(chunk.to_vec()).unwrap();
            }
            let done = mat.finish(test_generation()).unwrap();

            // Decomposed short name resolves the NFC-indexed entry.
            let short_hit = done
                .lookup_name("cafe\u{0301}.png")
                .unwrap()
                .expect("NFD lookup must match NFC entry");
            assert_eq!(short_hit.name, "caf\u{00e9}.png");

            // Decomposed 480B NFD key normalizes to 240B NFC BEFORE the 255B cap.
            let long_hit = done
                .lookup_name(&long_nfd)
                .unwrap()
                .expect("480B NFD lookup with 240B NFC form must succeed");
            assert_eq!(long_hit.name, long_nfc);

            // Key whose NFC form exceeds 255B is still rejected.
            let err = done.lookup_name(&too_long_nfd).unwrap_err();
            assert_eq!(err.code, weft_core::ErrorCode::InvalidArgument);

            // Empty / slash / NUL components are rejected.
            assert_eq!(
                done.lookup_name("").unwrap_err().code,
                weft_core::ErrorCode::InvalidArgument
            );
            assert_eq!(
                done.lookup_name("a/b").unwrap_err().code,
                weft_core::ErrorCode::InvalidArgument
            );
        }
    }
}
