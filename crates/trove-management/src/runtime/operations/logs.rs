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

fn identity(meta: &Metadata) -> String {
    let mut hash = blake3::Hasher::new();
    hash.update(&meta.dev().to_le_bytes());
    hash.update(&meta.ino().to_le_bytes());
    if let Ok(birth) = meta.created()
        && let Ok(duration) = birth.duration_since(std::time::UNIX_EPOCH)
    {
        hash.update(&duration.as_nanos().to_le_bytes());
    }
    hash.finalize().to_hex()[..32].to_owned()
}

fn open(path: &Path) -> Result<Option<Segment>> {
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
    if !meta.is_file() || meta.len() > MAX_FILE_BYTES {
        return Err(Error::LogCorrupt);
    }
    Ok(Some(Segment {
        file,
        id: identity(&meta),
        size: meta.len(),
    }))
}

fn retained(dir: &Path) -> Result<Vec<Segment>> {
    let paths: Vec<_> = std::iter::once(dir.join(ACTIVE_FILE))
        .chain((1..=HISTORY_FILES).map(|index| dir.join(format!("host.{index}.jsonl"))))
        .collect();
    // A writer renames oldest-first. Recheck each opened identity in reverse
    // order, including missing names, so a valid gap and a concurrent rotation
    // both preserve the exact order of the retained records.
    for _ in 0..4 {
        let segments: Vec<_> = paths.iter().map(|path| open(path)).collect::<Result<_>>()?;
        if segments.iter().any(Option::is_some) {
            let mut stable = true;
            for (path, segment) in paths.iter().zip(&segments).rev() {
                let observed = open(path)?;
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

pub(super) fn tail_start(dir: &Path, after: Option<Cursor>) -> Result<Cursor> {
    let mut segments = retained(dir)?;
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
}

pub(super) fn read(
    dir: &Path,
    filter: &HostLogFilter,
    after: Option<&Cursor>,
    limit: usize,
    stop: &tokio_util::sync::CancellationToken,
    diagnostics: &crate::error::ProviderDiagnostics,
) -> Result<Batch> {
    let mut segments = retained(dir)?;
    let start = match after {
        None => 0,
        Some(cursor) => segments
            .iter()
            .position(|s| s.id == cursor.file)
            .ok_or(Error::LogCursorExpired)?,
    };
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
        seek_cursor(segment, position.offset)?;
        let mut reader = BufReader::new((&mut segment.file).take(segment.size - position.offset));
        let mut line = Vec::new();
        loop {
            if stop.is_cancelled() {
                return Err(Error::Closed);
            }
            line.clear();
            let bytes = Read::by_ref(&mut reader)
                .take(MAX_RECORD_BYTES as u64 + 1)
                .read_until(b'\n', &mut line)?;
            if bytes == 0 {
                break;
            }
            if bytes > MAX_RECORD_BYTES {
                return Err(Error::LogCorrupt);
            }
            if !line.ends_with(b"\n") {
                if index != last {
                    return Err(Error::LogCorrupt);
                }
                break; // A concurrent writer has not completed its append.
            }
            position.offset += bytes as u64;
            let mut entry = record::project(&line, Some(diagnostics))?;
            if record::matches(filter, &entry) {
                entry.cursor = position.encode();
                entries.push(entry);
                if entries.len() == limit {
                    return Ok(Batch {
                        entries,
                        position,
                        at_end: false,
                    });
                }
            }
        }
    }
    Ok(Batch {
        entries,
        position,
        at_end: true,
    })
}

/// Read the most recent `limit` matching entries across retained log segments,
/// scanning newest segments first with O(limit) memory and returning results in
/// chronological order (oldest-to-newest within the tail window).
pub(super) fn read_tail(
    dir: &Path,
    filter: &HostLogFilter,
    limit: usize,
    stop: &tokio_util::sync::CancellationToken,
    diagnostics: &crate::error::ProviderDiagnostics,
) -> Result<Vec<HostLogEntry>> {
    let mut segments = retained(dir)?;
    if limit == 0 {
        return Ok(Vec::new());
    }
    let last = segments.len() - 1;
    let mut remaining = limit;
    let mut chunks: Vec<std::collections::VecDeque<HostLogEntry>> = Vec::new();
    for (index, segment) in segments.iter_mut().enumerate().rev() {
        if remaining == 0 {
            break;
        }
        let mut offset = 0u64;
        let mut reader = BufReader::new((&mut segment.file).take(segment.size));
        let mut line = Vec::new();
        let mut seg_tail = std::collections::VecDeque::with_capacity(remaining.min(128));
        loop {
            if stop.is_cancelled() {
                return Err(Error::Closed);
            }
            line.clear();
            let bytes = Read::by_ref(&mut reader)
                .take(MAX_RECORD_BYTES as u64 + 1)
                .read_until(b'\n', &mut line)?;
            if bytes == 0 {
                break;
            }
            if bytes > MAX_RECORD_BYTES {
                return Err(Error::LogCorrupt);
            }
            if !line.ends_with(b"\n") {
                if index != last {
                    return Err(Error::LogCorrupt);
                }
                break;
            }
            offset += bytes as u64;
            let mut entry = record::project(&line, Some(diagnostics))?;
            if record::matches(filter, &entry) {
                entry.cursor = Cursor {
                    file: segment.id.clone(),
                    offset,
                }
                .encode();
                if seg_tail.len() == remaining {
                    seg_tail.pop_front();
                }
                seg_tail.push_back(entry);
            }
        }
        remaining = remaining.saturating_sub(seg_tail.len());
        if !seg_tail.is_empty() {
            chunks.push(seg_tail);
        }
    }
    let mut entries = Vec::with_capacity(limit - remaining);
    for chunk in chunks.into_iter().rev() {
        entries.extend(chunk);
    }
    Ok(entries)
}
