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
//! sort keys appearing on the last page) before assigning collision ordinals.
//!
//! Phase 2 streams disambiguated named pages on demand (`read_page`) and serves
//! O(log N) indexed point lookups (`lookup_name`) without retaining all entries
//! in memory.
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

/// Default in-memory budget (64 MiB) for pending directory payloads and
/// candidate sort runs before spilling to anonymous temporary storage.
pub const DEFAULT_MATERIALIZE_MEMORY_BUDGET_BYTES: usize = 64 * 1024 * 1024;

#[cfg(not(target_arch = "wasm32"))]
const SPILL_BLOCK_ENTRIES: usize = 128;
#[cfg(not(target_arch = "wasm32"))]
const SPILL_IO_BUFFER_BYTES: usize = 16 * 1024;
#[cfg(not(target_arch = "wasm32"))]
const MAX_SPILL_RECORD_BYTES: usize = 4 * 1024 * 1024;

/// Bounded memory and cardinality limits for two-phase directory materialization.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MaterializeBudget {
    /// Maximum in-memory bytes retained for pending entry buffers and external
    /// sort runs before spilling to anonymous temporary files.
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
            max_entries: 1_000_000,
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
    pub peak_buffer_bytes: usize,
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
        peak: &mut usize,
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
                    writer.push(&entry)?;
                    *self = Self::Spilled(writer);
                    return Ok(());
                }
                #[cfg(target_arch = "wasm32")]
                let _ = budget;
                *bytes = next_bytes;
                *peak = (*peak).max(*bytes);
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
    sort_budget: usize,
    #[cfg(not(target_arch = "wasm32"))]
    runs: Vec<SpillRun>,
}

impl CandidateSorter {
    fn new(sort_budget: usize) -> Self {
        Self {
            in_memory: Vec::new(),
            in_memory_bytes: 0,
            sort_budget: sort_budget.max(1),
            #[cfg(not(target_arch = "wasm32"))]
            runs: Vec::new(),
        }
    }

    fn push(&mut self, candidate: NamingCandidate, peak: &mut usize) -> Result<(), ConnectError> {
        let bytes = candidate.approx_bytes();
        self.in_memory_bytes = self.in_memory_bytes.saturating_add(bytes);
        *peak = (*peak).max(self.in_memory_bytes);
        self.in_memory.push(candidate);
        #[cfg(not(target_arch = "wasm32"))]
        if self.in_memory_bytes > self.sort_budget {
            self.flush_run()?;
        }
        Ok(())
    }

    #[cfg(not(target_arch = "wasm32"))]
    fn flush_run(&mut self) -> Result<(), ConnectError> {
        if self.in_memory.is_empty() {
            return Ok(());
        }
        self.in_memory.sort();
        let run = SpillRun::from_sorted(&self.in_memory)?;
        self.runs.push(run);
        self.in_memory.clear();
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

    fn prepare_for_scans(&mut self) -> Result<(), ConnectError> {
        #[cfg(not(target_arch = "wasm32"))]
        if !self.runs.is_empty() {
            self.flush_run()?;
            return Ok(());
        }
        self.in_memory.sort();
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
        for item in self.in_memory.iter().cloned() {
            visit(item)?;
        }
        Ok(())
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
    peak_entry_bytes: usize,
    peak_sort_bytes: usize,
}

impl DirectoryMaterializer {
    pub(super) fn new(mode: NamingMode, budget: MaterializeBudget) -> Self {
        let entry_budget = (budget.max_memory_bytes * 3 / 4).max(1);
        let sort_budget = (budget.max_memory_bytes / 4).max(1);
        Self {
            mode,
            budget,
            entry_budget,
            entries: EntryBacking::new(),
            sorter: CandidateSorter::new(sort_budget),
            name_hashes: Vec::new(),
            total_entries: 0,
            peak_entry_bytes: 0,
            peak_sort_bytes: 0,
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
                        .push(item.entry, self.entry_budget, &mut self.peak_entry_bytes)?;
                }
                NamingMode::DateNames => {
                    let base = date_names::normalized_literal(&item);
                    let is_dir = matches!(item.entry.target, ViewTarget::Directory { .. });
                    let collision_key = match item.collision_key {
                        Some(key) => key,
                        None => DateCollisionKey::for_entry(&item.entry)?,
                    };
                    item.entry.name = base.clone();
                    item.escaped = false;
                    self.name_hashes.push(name_hash64(&base));
                    self.entries
                        .push(item.entry, self.entry_budget, &mut self.peak_entry_bytes)?;
                    self.sorter.push(
                        NamingCandidate {
                            base,
                            sort_key: CandidateSortKey::Date(collision_key),
                            slot,
                            is_dir,
                        },
                        &mut self.peak_sort_bytes,
                    )?;
                }
                NamingMode::ReadableNames => {
                    let (base, _) = readable_names::parse(&item.entry.name)?;
                    let canonical = readable_names::numbered(&base, 0)?;
                    let id_key = identity_key(&item.entry)?;
                    item.entry.name = canonical.clone();
                    self.name_hashes.push(name_hash64(&canonical));
                    self.entries
                        .push(item.entry, self.entry_budget, &mut self.peak_entry_bytes)?;
                    self.sorter.push(
                        NamingCandidate {
                            base: canonical,
                            sort_key: CandidateSortKey::Identity(id_key),
                            slot,
                            is_dir: false,
                        },
                        &mut self.peak_sort_bytes,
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
        let mut overrides = BTreeMap::<u32, String>::new();
        let mut colliding_entries = 0usize;

        match self.mode {
            NamingMode::Calendar => {}
            NamingMode::ReadableNames => {
                self.sorter.prepare_for_scans()?;
                resolve_readable_names(&mut self.sorter, &mut overrides, &mut colliding_entries)?;
            }
            NamingMode::DateNames => {
                self.sorter.prepare_for_scans()?;
                resolve_date_names(&mut self.sorter, &mut overrides, &mut colliding_entries)?;
            }
        }

        for (&slot, final_name) in &overrides {
            self.name_hashes[slot as usize] = name_hash64(final_name);
        }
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
            peak_buffer_bytes: self.peak_entry_bytes.saturating_add(self.peak_sort_bytes),
        };
        let entries = self.entries.finish()?;

        Ok(MaterializedDirectory {
            generation,
            entries,
            overrides,
            name_index,
            stats,
        })
    }
}

fn resolve_readable_names(
    sorter: &mut CandidateSorter,
    overrides: &mut BTreeMap<u32, String>,
    colliding_entries: &mut usize,
) -> Result<(), ConnectError> {
    let mut used = BTreeSet::<String>::new();
    let mut current_base: Option<String> = None;
    let mut current_group: Vec<(CandidateSortKey, u32)> = Vec::new();

    let flush_group = |base: &str,
                       group: &mut Vec<(CandidateSortKey, u32)>,
                       used: &mut BTreeSet<String>,
                       overrides: &mut BTreeMap<u32, String>,
                       colliding_entries: &mut usize|
     -> Result<(), ConnectError> {
        if group.is_empty() {
            return Ok(());
        }
        if group.len() == 1 {
            // Single entry keeps its exact canonical base name; only track `used`
            // if a hashed overflow bucket could ever need it (literal bases escape `~`).
            group.clear();
            return Ok(());
        }
        *colliding_entries += group.len();
        for pair in group.windows(2) {
            if pair[0].0 == pair[1].0 {
                return Err(plan::invalid("duplicate materialized entry identity"));
            }
        }
        for (rank, (_, slot)) in group.drain(..).enumerate() {
            let name = readable_names::numbered_materialized(base, rank, used)?;
            if rank >= readable_names::BUCKET_LIMIT as usize && !used.insert(name.clone()) {
                return Err(plan::invalid("duplicate materialized directory name"));
            }
            if rank > 0 {
                overrides.insert(slot, name);
            }
        }
        Ok(())
    };

    sorter.visit_sorted(|cand| {
        if current_base.as_deref() != Some(cand.base.as_str()) {
            if let Some(prev) = current_base.take() {
                flush_group(
                    &prev,
                    &mut current_group,
                    &mut used,
                    overrides,
                    colliding_entries,
                )?;
            }
            current_base = Some(cand.base);
        }
        current_group.push((cand.sort_key, cand.slot));
        Ok(())
    })?;
    if let Some(prev) = current_base.take() {
        flush_group(
            &prev,
            &mut current_group,
            &mut used,
            overrides,
            colliding_entries,
        )?;
    }
    Ok(())
}

fn resolve_date_names(
    sorter: &mut CandidateSorter,
    overrides: &mut BTreeMap<u32, String>,
    colliding_entries: &mut usize,
) -> Result<(), ConnectError> {
    // Pass 1: stream sorted candidates, validate duplicate identities within
    // identical bases, and capture only colliding buckets (`count >= 2`).
    let mut colliding_buckets = BTreeMap::<String, Vec<(u32, bool)>>::new();
    let mut current_base: Option<String> = None;
    let mut current_group: Vec<(CandidateSortKey, u32, bool)> = Vec::new();

    let flush_date_group = |base: String,
                            group: &mut Vec<(CandidateSortKey, u32, bool)>,
                            colliding_buckets: &mut BTreeMap<String, Vec<(u32, bool)>>,
                            colliding_entries: &mut usize|
     -> Result<(), ConnectError> {
        if group.len() < 2 {
            group.clear();
            return Ok(());
        }
        for pair in group.windows(2) {
            if pair[0].0 == pair[1].0 {
                return Err(plan::invalid("duplicate date directory entry identity"));
            }
        }
        *colliding_entries += group.len();
        let slots = group
            .drain(..)
            .map(|(_, slot, is_dir)| (slot, is_dir))
            .collect();
        colliding_buckets.insert(base, slots);
        Ok(())
    };

    sorter.visit_sorted(|cand| {
        if current_base.as_deref() != Some(cand.base.as_str()) {
            if let Some(prev) = current_base.take() {
                flush_date_group(
                    prev,
                    &mut current_group,
                    &mut colliding_buckets,
                    colliding_entries,
                )?;
            }
            current_base = Some(cand.base);
        }
        current_group.push((cand.sort_key, cand.slot, cand.is_dir));
        Ok(())
    })?;
    if let Some(prev) = current_base.take() {
        flush_date_group(
            prev,
            &mut current_group,
            &mut colliding_buckets,
            colliding_entries,
        )?;
    }

    if colliding_buckets.is_empty() {
        return Ok(());
    }

    // Build an O(log K) stem-prefix index per extension over all colliding
    // buckets so Pass 2 reserves every literal `a (N).ext` anywhere in the
    // directory (including the last page and cross file/dir types).
    let mut stems_by_ext = BTreeMap::<String, Vec<String>>::new();
    let mut occupied = BTreeSet::<String>::new();
    for (base, slots) in &colliding_buckets {
        occupied.insert(base.clone());
        let has_file = slots.iter().any(|(_, is_dir)| !*is_dir);
        let has_dir = slots.iter().any(|(_, is_dir)| *is_dir);
        if has_file {
            let (stem, ext) = date_names::split_date_extension(base, false);
            stems_by_ext
                .entry(ext.to_owned())
                .or_default()
                .push(stem.to_owned());
        }
        if has_dir {
            let (stem, ext) = date_names::split_date_extension(base, true);
            stems_by_ext
                .entry(ext.to_owned())
                .or_default()
                .push(stem.to_owned());
        }
    }
    for stems in stems_by_ext.values_mut() {
        stems.sort();
        stems.dedup();
    }

    // Pass 2: reserve every literal name across ALL pages that could collide
    // with any generated ` (N)` candidate.
    let mut last_seen_base = String::new();
    sorter.visit_sorted(|cand| {
        if cand.base == last_seen_base {
            return Ok(());
        }
        last_seen_base.clone_from(&cand.base);
        for is_dir in [false, true] {
            if let Some((prefix, ext, _)) = date_names::strip_collision_ordinal(&cand.base, is_dir)
                && let Some(stems) = stems_by_ext.get(ext)
            {
                let idx = stems.partition_point(|s| s.as_str() < prefix);
                if stems.get(idx).is_some_and(|s| s.starts_with(prefix)) {
                    occupied.insert(cand.base.clone());
                    break;
                }
            }
        }
        Ok(())
    })?;

    // Assign disambiguated ordinals in exact `base ASC` + `DateCollisionKey ASC`
    // order, identical to `date_names::assign_materialized`.
    for (base, slots) in colliding_buckets {
        let mut number = 2u32;
        for (slot, is_dir) in slots.into_iter().skip(1) {
            loop {
                let candidate = date_names::numbered(&base, number, is_dir)?;
                number = number.checked_add(1).ok_or_else(name_capacity)?;
                if occupied.insert(candidate.clone()) {
                    overrides.insert(slot, candidate);
                    break;
                }
            }
        }
    }
    Ok(())
}

/// Fixed-generation materialized directory supporting bounded-memory streaming
/// page reads and O(log N) indexed name lookups over globally disambiguated
/// sibling names.
pub struct MaterializedDirectory {
    generation: ViewGeneration,
    entries: FinishedEntries,
    overrides: BTreeMap<u32, String>,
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
        for (idx, entry) in page.iter_mut().enumerate() {
            let slot = (offset + idx) as u32;
            if let Some(renamed) = self.overrides.get(&slot) {
                entry.name.clone_from(renamed);
            }
        }
        Ok(page)
    }

    /// O(log N) indexed lookup over the final globally disambiguated names,
    /// reading only the matching slot(s) from memory or the spill file.
    pub fn lookup_name(&self, name: &str) -> Result<Option<ViewEntry>, ConnectError> {
        let target = name_hash64(name);
        let start = self.name_index.partition_point(|(h, _)| *h < target);
        for &(hash, slot) in &self.name_index[start..] {
            if hash != target {
                break;
            }
            let page = self.read_page(slot as usize, 1)?;
            if let Some(entry) = page.into_iter().next()
                && entry.name == name
            {
                return Ok(Some(entry));
            }
        }
        Ok(None)
    }

    /// Materialize all disambiguated entries into a `Vec<ViewEntry>`.
    pub fn into_vec(self) -> Result<Vec<ViewEntry>, ConnectError> {
        match self.entries {
            FinishedEntries::Memory(mut entries) => {
                for (slot, renamed) in self.overrides {
                    entries[slot as usize].name = renamed;
                }
                Ok(entries)
            }
            #[cfg(not(target_arch = "wasm32"))]
            FinishedEntries::Spilled(_) => {
                let total = self.len();
                let mut out = Vec::with_capacity(total);
                let mut offset = 0usize;
                while offset < total {
                    let page = self.read_page(offset, SPILL_BLOCK_ENTRIES)?;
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
        // Late-page duplicate with lexicographically earlier identity `id-a`.
        raw_entries.push(file_entry("id-a", "shared.txt", 300));
        raw_entries.push(file_entry("id-m", "shared.txt", 400));

        let mut expected: Vec<ViewEntry> = raw_entries.iter().map(|i| i.entry.clone()).collect();
        executor::assign_materialized_names_pub(&mut expected).unwrap();

        let mut materializer = DirectoryMaterializer::new(
            NamingMode::ReadableNames,
            MaterializeBudget::new(10_000, 4 * 1024),
        );
        for chunk in raw_entries.chunks(32) {
            materializer.push_page(chunk.to_vec()).unwrap();
        }
        let materialized = materializer.finish(test_generation()).unwrap();
        assert!(materialized.stats().entries_spilled);
        assert!(materialized.stats().sort_runs_spilled >= 2);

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
        assert_eq!(
            cal_done.lookup_name("2026-259").unwrap().unwrap().name,
            "2026-259"
        );
        let cal_expected: Vec<ViewEntry> = cal_items.into_iter().map(|i| i.entry).collect();
        assert_eq!(cal_done.into_vec().unwrap(), cal_expected);
    }
}
