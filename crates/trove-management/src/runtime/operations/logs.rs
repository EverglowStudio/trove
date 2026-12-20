//! Read the host's retained JSONL in append order. File identities survive
//! renames. A cursor names the byte immediately following a complete record.
use super::record;
use crate::{Error, Result, api::*};
use std::{
    fs::{File, Metadata, OpenOptions},
    io::{self, BufRead, BufReader, Read, Seek, SeekFrom},
    os::unix::fs::{MetadataExt, OpenOptionsExt},
    path::Path,
};
use weft_host_logging::{ACTIVE_FILE, HISTORY_FILES, MAX_FILE_BYTES, MAX_RECORD_BYTES};

#[derive(Clone)]
pub(super) struct Cursor {
    file: String,
    offset: u64,
}

impl Cursor {
    pub(super) fn parse(value: &str) -> Result<Option<Self>> {
        if value.is_empty() {
            return Ok(None);
        }
        let invalid = Error::Invalid("invalid log cursor");
        let (file, offset) = value.split_once('.').ok_or(invalid.clone())?;
        if file.len() != 32
            || !file.bytes().all(|b| b.is_ascii_hexdigit())
            || offset.len() > 8
            || offset.is_empty()
            || !offset.bytes().all(|b| b.is_ascii_digit())
        {
            return Err(invalid);
        }
        let offset: u64 = offset.parse().map_err(|_| invalid.clone())?;
        if offset > MAX_FILE_BYTES {
            return Err(invalid);
        }
        Ok(Some(Self {
            file: file.to_owned(),
            offset,
        }))
    }

    fn encode(&self) -> String {
        format!("{}.{}", self.file, self.offset)
    }
}

struct Segment {
    file: File,
    id: String,
    size: u64,
}

fn identity(meta: &Metadata, rolling_prefix: Option<&str>) -> String {
    let mut hash = blake3::Hasher::new();
    // A rotation keeps the same slot. Never accept a cursor from another
    // slot even if the filesystem reuses an inode. Keep ordinary IDs intact.
    if let Some(prefix) = rolling_prefix {
        hash.update(prefix.as_bytes());
    }
    hash.update(&meta.dev().to_le_bytes());
    hash.update(&meta.ino().to_le_bytes());
    if let Ok(birth) = meta.created()
        && let Ok(duration) = birth.duration_since(std::time::UNIX_EPOCH)
    {
        hash.update(&duration.as_nanos().to_le_bytes());
    }
    hash.finalize().to_hex()[..32].to_owned()
}

fn open(path: &Path, rolling_prefix: Option<&str>) -> Result<Option<Segment>> {
    // The writer owns these fixed names. Refuse links and never block on a FIFO.
    let file = match OpenOptions::new()
        .read(true)
        .custom_flags(nix::libc::O_NOFOLLOW | nix::libc::O_NONBLOCK)
        .open(path)
    {
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        result => result?,
    };
    let meta = file.metadata()?;
    // A multiply linked segment cannot be attributed to just this rolling slot.
    if rolling_prefix.is_some() && meta.nlink() != 1 {
        return Ok(None);
    }
    if !meta.is_file() || meta.len() > MAX_FILE_BYTES {
        return Err(Error::LogCorrupt);
    }
    Ok(Some(Segment {
        file,
        id: identity(&meta, rolling_prefix),
        size: meta.len(),
    }))
}

fn retained(dir: &Path, rolling_prefix: Option<&'static str>) -> Result<Vec<Segment>> {
    let active = match rolling_prefix {
        Some(prefix) => dir.join(format!("{prefix}.jsonl")),
        None => dir.join(ACTIVE_FILE),
    };
    let paths: Vec<_> = std::iter::once(active.clone())
        .chain((1..=HISTORY_FILES).map(|index| active.with_extension(format!("{index}.jsonl"))))
        .collect();
    // A writer renames oldest-first. Recheck each opened identity in reverse
    // order, including missing names, so a valid gap and a concurrent rotation
    // both preserve the exact order of the retained records.
    for _ in 0..4 {
        let segments: Vec<_> = paths
            .iter()
            .map(|path| open(path, rolling_prefix))
            .collect::<Result<_>>()?;
        if segments.iter().any(Option::is_some) {
            let mut stable = true;
            for (path, segment) in paths.iter().zip(&segments).rev() {
                let observed = open(path, rolling_prefix)?;
                if observed.as_ref().map(|s| &s.id) != segment.as_ref().map(|s| &s.id) {
                    stable = false;
                    break;
                }
            }
            if stable {
                let mut ids = std::collections::BTreeSet::new();
                if segments.iter().flatten().any(|s| !ids.insert(&s.id)) {
                    return Err(Error::LogCorrupt);
                }
                return Ok(segments.into_iter().rev().flatten().collect());
            }
        }
        std::thread::sleep(std::time::Duration::from_millis(2));
    }
    Err(io::Error::new(io::ErrorKind::WouldBlock, "active host log is rotating").into())
}

fn seek_cursor(segment: &mut Segment, offset: u64) -> Result<()> {
    if offset > segment.size {
        return Err(Error::LogCursorExpired);
    }
    if offset != 0 {
        segment.file.seek(SeekFrom::Start(offset - 1))?;
        let mut previous = [0];
        segment.file.read_exact(&mut previous)?;
        if previous != *b"\n" {
            return Err(Error::Invalid("log cursor is not on a record boundary"));
        }
    }
    Ok(())
}

pub(super) fn tail_start(index: &LogIndex, dir: &Path, after: Option<Cursor>) -> Result<Cursor> {
    let mut segments = index.retained(dir)?;
    if let Some(cursor) = after {
        let file = segments
            .iter_mut()
            .find(|s| s.id == cursor.file)
            .ok_or(Error::LogCursorExpired)?;
        seek_cursor(file, cursor.offset)?;
        return Ok(cursor);
    }
    // The latest retained file is the tail even between the final rename and
    // creation of the new active file.
    let latest = segments.last_mut().expect("nonempty retained log");
    let start = latest.size.saturating_sub(MAX_RECORD_BYTES as u64);
    latest.file.seek(SeekFrom::Start(start))?;
    let mut tail = Vec::new();
    (&mut latest.file)
        .take(latest.size - start)
        .read_to_end(&mut tail)?;
    let offset = match tail.iter().rposition(|b| *b == b'\n') {
        Some(last) => start + last as u64 + 1,
        None if start == 0 => 0,
        None => return Err(Error::LogCorrupt),
    };
    Ok(Cursor {
        file: latest.id.clone(),
        offset,
    })
}

pub(super) struct Batch {
    pub(super) entries: Vec<HostLogEntry>,
    pub(super) position: Cursor,
    pub(super) at_end: bool,
    pub(super) indexed_bytes: u64,
}

mod index;
pub(crate) use index::LogIndex;

struct Query<'a> {
    job: Option<index::JobIdentity>,
    indexed_bytes: std::cell::Cell<u64>,
    filter: &'a HostLogFilter,
    stop: &'a tokio_util::sync::CancellationToken,
    diagnostics: &'a crate::error::ProviderDiagnostics,
}

impl<'a> Query<'a> {
    fn new(
        filter: &'a HostLogFilter,
        stop: &'a tokio_util::sync::CancellationToken,
        diagnostics: &'a crate::error::ProviderDiagnostics,
    ) -> Self {
        Self {
            job: filter.job_id.as_deref().and_then(index::JobIdentity::parse),
            indexed_bytes: std::cell::Cell::new(0),
            filter,
            stop,
            diagnostics,
        }
    }

    fn in_range(&self, ms: i64) -> bool {
        self.filter.since_ms.is_none_or(|since| ms >= since)
            && self.filter.until_ms.is_none_or(|until| ms <= until)
    }

    fn check_cancelled(&self) -> Result<()> {
        if self.stop.is_cancelled() {
            return Err(Error::Closed);
        }
        Ok(())
    }
}

impl LogIndex {
    pub(super) fn read(
        &self,
        dir: &Path,
        filter: &HostLogFilter,
        after: Option<&Cursor>,
        limit: usize,
        stop: &tokio_util::sync::CancellationToken,
        diagnostics: &crate::error::ProviderDiagnostics,
    ) -> Result<Batch> {
        let mut segments = self.retained(dir)?;
        let start = match after {
            None => 0,
            Some(cursor) => segments
                .iter()
                .position(|s| s.id == cursor.file)
                .ok_or(Error::LogCursorExpired)?,
        };
        let query = Query::new(filter, stop, diagnostics);
        let mut position = Cursor {
            file: segments[start].id.clone(),
            offset: 0,
        };
        let mut entries = Vec::with_capacity(limit);
        let last = segments.len() - 1;
        for (index, segment) in segments.iter_mut().enumerate().skip(start) {
            position.file.clone_from(&segment.id);
            position.offset = after
                .filter(|c| c.file == segment.id)
                .map_or(0, |c| c.offset);
            if self.scan(segment, index == last, &mut position, &query, |entry| {
                entries.push(entry);
                entries.len() == limit
            })? {
                record::mark_sequence_gaps(&mut entries);
                return Ok(Batch {
                    entries,
                    position,
                    at_end: false,
                    indexed_bytes: query.indexed_bytes.get(),
                });
            }
        }
        record::mark_sequence_gaps(&mut entries);
        Ok(Batch {
            entries,
            position,
            at_end: true,
            indexed_bytes: query.indexed_bytes.get(),
        })
    }

    /// Visit the newest segments first, then return the matching tail in append order.
    #[cfg(test)]
    pub(super) fn read_tail(
        &self,
        dir: &Path,
        filter: &HostLogFilter,
        limit: usize,
        stop: &tokio_util::sync::CancellationToken,
        diagnostics: &crate::error::ProviderDiagnostics,
    ) -> Result<Vec<HostLogEntry>> {
        self.read_tail_measured(dir, filter, limit, stop, diagnostics)
            .map(|v| v.0)
    }

    pub(super) fn read_tail_measured(
        &self,
        dir: &Path,
        filter: &HostLogFilter,
        limit: usize,
        stop: &tokio_util::sync::CancellationToken,
        diagnostics: &crate::error::ProviderDiagnostics,
    ) -> Result<(Vec<HostLogEntry>, u64)> {
        let mut segments = self.retained(dir)?;
        let query = Query::new(filter, stop, diagnostics);
        let last = segments.len() - 1;
        let mut remaining = limit;
        let mut chunks = Vec::new();
        for (index, segment) in segments.iter_mut().enumerate().rev() {
            if remaining == 0 {
                break;
            }
            let mut position = Cursor {
                file: segment.id.clone(),
                offset: 0,
            };
            let mut tail = std::collections::VecDeque::with_capacity(remaining);
            self.scan(segment, index == last, &mut position, &query, |entry| {
                if tail.len() == remaining {
                    tail.pop_front();
                }
                tail.push_back(entry);
                false
            })?;
            remaining -= tail.len();
            chunks.push(tail);
        }
        let mut entries = chunks.into_iter().rev().flatten().collect::<Vec<_>>();
        record::mark_sequence_gaps(&mut entries);
        Ok((entries, query.indexed_bytes.get()))
    }
}

#[cfg(test)]
mod tests;
