//! One frozen historical inventory, shared with the operator's adopt-next cursor.
use super::{BATCH_BYTES, BATCH_TIME, Finding, Operation, Progress, ReportEntry, hex};
use sha2::{Digest, Sha256};
use std::{
    collections::HashSet,
    fs::{self, File, Metadata, OpenOptions},
    io::{self, BufRead, BufReader, Read, Seek, SeekFrom, Write},
    os::unix::fs::{MetadataExt, OpenOptionsExt},
    path::{Path, PathBuf},
    sync::Arc,
    time::Instant,
};
use weft_core::{
    CancellationToken,
    files::{Adoption, FileError, FileStore, Manifest},
};

const MAX_LINE: usize = 128;
const BATCH_ROWS: usize = 8;
const GATE: &str = ".adoption.lock";
const CURSOR: &str = "cursor";

#[cfg(test)]
mod tests;

pub(super) struct Frozen {
    manifest: PathBuf,
    hash: String,
    version: Version,
    directory: PathBuf,
    dir_id: (u64, u64),
    source: PathBuf,
    source_id: (u64, u64),
    offsets: Vec<u64>,
    bytes: u64,
}

#[derive(Clone, PartialEq, Eq)]
struct Version {
    id: (u64, u64),
    len: u64,
    mtime: (i64, i64),
    ctime: (i64, i64),
}

impl From<Metadata> for Version {
    fn from(metadata: Metadata) -> Self {
        Self {
            id: identity(&metadata),
            len: metadata.len(),
            mtime: (metadata.mtime(), metadata.mtime_nsec()),
            ctime: (metadata.ctime(), metadata.ctime_nsec()),
        }
    }
}

struct Lease {
    directory: File,
    gate: File,
    completed: usize,
}

pub(super) struct HistoryBatch {
    pub progress: Progress,
    pub entries: Vec<ReportEntry>,
    pub checkpoint: Option<Checkpoint>,
}

/// The lease spans the database receipt commit and the external cursor replace.
pub(super) struct Checkpoint {
    inventory: Arc<Frozen>,
    lease: Lease,
    through: usize,
}

impl Checkpoint {
    pub fn publish(self) -> Result<(), FileError> {
        self.inventory.publish(&self.lease, self.through)
    }
}

impl Frozen {
    /// The NAS deployment owns the reserved sibling of its library on its data volume.
    /// All other source directories belong to the operator.
    fn release_staged_link(&self, store: &FileStore, object: &Manifest) -> Result<(), FileError> {
        use nix::{
            errno::Errno,
            fcntl::{AtFlags, OFlag, openat},
            sys::stat::{Mode, SFlag, fstatat},
            unistd::{UnlinkatFlags, unlinkat},
        };

        let name = format!(".history-source-{}", self.hash);
        let Some(volume) = self.source.parent() else {
            return Ok(());
        };
        if self.source.file_name() != Some(name.as_ref())
            || store.root() != volume.join("library/cas")
        {
            return Ok(());
        }
        let dir_flags = OFlag::O_DIRECTORY | OFlag::O_NOFOLLOW | OFlag::O_CLOEXEC;
        let mut dir = File::from(
            openat(File::open(volume)?, name.as_str(), dir_flags, Mode::empty())
                .map_err(io::Error::from)?,
        );
        if identity(&dir.metadata()?) != self.source_id {
            return Err(FileError::Integrity("history staging directory changed"));
        }
        for part in [&object.hash[..2], &object.hash[2..4]] {
            match openat(&dir, part, dir_flags, Mode::empty()) {
                Ok(fd) => dir = fd.into(),
                Err(Errno::ENOENT) => return Ok(()),
                Err(error) => return Err(io::Error::from(error).into()),
            }
        }
        let leaf = object.hash.as_str();
        match fstatat(&dir, leaf, AtFlags::AT_SYMLINK_NOFOLLOW) {
            Ok(stat) => {
                if SFlag::from_bits_truncate(stat.st_mode) & SFlag::S_IFMT != SFlag::S_IFREG
                    || stat.st_nlink < 2
                    || u64::try_from(stat.st_size).ok() != Some(object.size)
                {
                    return Err(FileError::Integrity("history staging link changed"));
                }
                unlinkat(&dir, leaf, UnlinkatFlags::NoRemoveDir).map_err(io::Error::from)?;
            }
            Err(Errno::ENOENT) => {}
            Err(error) => return Err(io::Error::from(error).into()),
        }
        dir.sync_all()?;
        Ok(())
    }

    pub fn verify(input: &Operation, stop: &CancellationToken) -> Result<Self, FileError> {
        let Operation::AdoptHistory {
            manifest,
            sha256,
            source_root,
            source_device,
            source_inode,
        } = input
        else {
            return Err(FileError::Invalid("history operation required"));
        };
        let directory = manifest
            .parent()
            .ok_or(FileError::Invalid("history inventory directory required"))?
            .canonicalize()
            .map_err(input_io)?;
        let name = manifest
            .file_name()
            .ok_or(FileError::Invalid("history inventory name required"))?;
        let manifest = directory.join(name);
        let file = open_regular(&manifest)?;
        let mut frozen = Self {
            manifest,
            hash: sha256.clone(),
            version: file.metadata()?.into(),
            dir_id: identity(&fs::metadata(&directory)?),
            directory,
            source: source_root.canonicalize().map_err(input_io)?,
            source_id: (*source_device, *source_inode),
            offsets: vec![0],
            bytes: 0,
        };
        frozen.check_input(&file)?;
        let mut reader = BufReader::new(file);
        let mut digest = Sha256::new();
        let mut hashes = HashSet::new();
        let mut offset = 0;
        while let Some(line) = read_line(&mut reader, stop)? {
            digest.update(&line);
            let object = record(&line)?;
            if !hashes.insert(object.hash) {
                return Err(FileError::Invalid(
                    "history manifest repeats a content hash",
                ));
            }
            offset += line.len() as u64;
            frozen.offsets.push(offset);
            frozen.bytes = frozen
                .bytes
                .checked_add(object.size)
                .ok_or(FileError::Invalid("history byte total exceeds bounds"))?;
        }
        if format!("{:x}", digest.finalize()) != *sha256 {
            return Err(FileError::Integrity("history manifest version changed"));
        }
        frozen.check_input(reader.get_ref())?;
        Ok(frozen)
    }

    fn count(&self) -> usize {
        self.offsets.len() - 1
    }

    fn check_input(&self, file: &File) -> Result<(), FileError> {
        let source = fs::symlink_metadata(&self.source).map_err(input_io)?;
        if !source.is_dir() || identity(&source) != self.source_id {
            return Err(FileError::Integrity("history source identity changed"));
        }
        let directory = fs::symlink_metadata(&self.directory).map_err(input_io)?;
        if !directory.is_dir() || identity(&directory) != self.dir_id {
            return Err(FileError::Integrity("history inventory directory changed"));
        }
        let named = fs::symlink_metadata(&self.manifest).map_err(input_io)?;
        if !named.is_file()
            || Version::from(named) != self.version
            || Version::from(file.metadata()?) != self.version
        {
            return Err(FileError::Integrity("history manifest version changed"));
        }
        let checksum = small_text(&self.directory.join("inventory.sha256"), 512)?;
        let name = self.manifest.file_name().and_then(|name| name.to_str());
        let entry = checksum.strip_suffix('\n').unwrap_or(&checksum);
        if !entry
            .split_once("  ")
            .is_some_and(|(hash, file)| hash == self.hash && Some(file) == name)
        {
            return Err(FileError::Integrity("history inventory checksum changed"));
        }
        Ok(())
    }

    fn lock(&self) -> Result<Lease, FileError> {
        let directory = File::open(&self.directory).map_err(input_io)?;
        let gate = OpenOptions::new()
            .read(true)
            .append(true)
            .create(true)
            .mode(0o600)
            .custom_flags(nix::libc::O_NOFOLLOW | nix::libc::O_NONBLOCK)
            .open(self.directory.join(GATE))
            .map_err(input_io)?;
        match gate.try_lock() {
            Ok(()) => {}
            Err(fs::TryLockError::WouldBlock) => return Err(FileError::Busy),
            Err(fs::TryLockError::Error(error)) => return Err(error.into()),
        }
        let lease = Lease {
            directory,
            gate,
            completed: self.read_cursor()?,
        };
        self.check_lease(&lease)?;
        Ok(lease)
    }

    fn check_lease(&self, lease: &Lease) -> Result<(), FileError> {
        let gate = fs::symlink_metadata(self.directory.join(GATE)).map_err(input_io)?;
        if !gate.is_file()
            || identity(&gate) != identity(&lease.gate.metadata()?)
            || identity(&lease.directory.metadata()?) != self.dir_id
        {
            return Err(FileError::Integrity("history adoption lock changed"));
        }
        Ok(())
    }

    fn read_cursor(&self) -> Result<usize, FileError> {
        let text = small_text(&self.directory.join(CURSOR), 21)?;
        let line = text.strip_suffix('\n').unwrap_or(&text);
        row_number(line, self.count()).ok_or(FileError::Integrity("history row cursor is invalid"))
    }

    fn records(
        &self,
        first: usize,
        through: usize,
        stop: &CancellationToken,
    ) -> Result<Vec<Manifest>, FileError> {
        let file = open_regular(&self.manifest)?;
        self.check_input(&file)?;
        let mut reader = BufReader::new(file);
        reader.seek(SeekFrom::Start(self.offsets[first]))?;
        let mut records = Vec::new();
        for _ in first..through {
            let line = read_line(&mut reader, stop)?
                .ok_or(FileError::Integrity("history inventory lost a row"))?;
            records.push(record(&line)?);
        }
        self.check_input(reader.get_ref())?;
        Ok(records)
    }

    fn publish(&self, lease: &Lease, through: usize) -> Result<(), FileError> {
        self.check_lease(lease)?;
        self.check_input(&open_regular(&self.manifest)?)?;
        if self.read_cursor()? != lease.completed
            || through <= lease.completed
            || through > self.count()
        {
            return Err(FileError::Integrity(
                "history shared cursor changed under its lock",
            ));
        }
        let cursor = self.directory.join(CURSOR);
        let path = self
            .directory
            .join(format!(".cursor.{}.tmp", uuid::Uuid::now_v7()));
        let file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&path)?;
        let pending = PendingCursor(path);
        writeln!(&file, "{through}")?;
        file.sync_all()?;
        fs::rename(&pending.0, cursor)?;
        lease.directory.sync_all()?;
        Ok(())
    }

    pub fn advance(
        self: Arc<Self>,
        store: &FileStore,
        input: &str,
        mut progress: Progress,
        stop: &CancellationToken,
    ) -> Result<HistoryBatch, FileError> {
        check(stop)?;
        let lease = self.lock()?;
        if fs::metadata(store.root())?.dev() != self.source_id.0 {
            return Err(FileError::Integrity(
                "history source and attached CAS are on different volumes",
            ));
        }
        let completed = if progress.cursor.is_empty() {
            0
        } else {
            row_number(&progress.cursor, self.count())
                .ok_or(FileError::Integrity("history stored cursor is invalid"))?
        };
        if completed as u64 != progress.processed || progress.bytes > self.bytes {
            return Err(FileError::Integrity(
                "history stored cursor differs from its receipt",
            ));
        }
        progress.candidates = self.count() as u64;
        progress.candidate_bytes = self.bytes;
        progress.remaining_bytes = self.bytes - progress.bytes;
        let mut entries = Vec::new();
        if lease.completed < completed {
            let first = lease.completed;
            let end = completed.min(first + BATCH_ROWS);
            let start = Instant::now();
            let mut verified = first;
            let mut attempted: u64 = 0;
            for object in self.records(first, end, stop)? {
                if over_budget(start, attempted, object.size, verified != first) {
                    break;
                }
                verify_committed(store, &object, stop)?;
                self.release_staged_link(store, &object)?;
                verified += 1;
                attempted += object.size;
            }
            self.publish(&lease, verified)?;
            return Ok(HistoryBatch {
                progress,
                entries,
                checkpoint: None,
            });
        }
        let end = self.count().min(completed + BATCH_ROWS);
        let records = self.records(completed, end, stop)?;
        let start = Instant::now();
        let mut attempted: u64 = 0;
        let mut cursor = completed;
        for (index, manifest) in (completed + 1..).zip(records) {
            if stop.is_cancelled()
                || over_budget(start, attempted, manifest.size, !entries.is_empty())
            {
                break;
            }
            let mut missing = false;
            let result = match store.inspect_object(&manifest.hash, Some(manifest.size), stop) {
                Ok(_) => Ok(Adoption::Reused),
                Err(FileError::Io(error)) if error.kind() == io::ErrorKind::NotFound => {
                    missing = true;
                    if index <= lease.completed {
                        Err(FileError::Integrity(
                            "shared cursor covers an unverified object",
                        ))
                    } else {
                        let source = self
                            .source
                            .join(&manifest.hash[..2])
                            .join(&manifest.hash[2..4])
                            .join(&manifest.hash);
                        validate_source_path(&source, self.source_id.0)
                            .and_then(|()| store.adopt_in_maintenance(&source, &manifest, stop))
                    }
                }
                Err(error) => Err(error),
            };
            let result = result.and_then(|adoption| {
                self.release_staged_link(store, &manifest)?;
                Ok(adoption)
            });
            let (finding, reason) = match result {
                Ok(Adoption::Linked) => {
                    progress.adopted += 1;
                    (Finding::Adopted, None)
                }
                Ok(Adoption::Reused) => {
                    progress.reused += 1;
                    (Finding::Reused, None)
                }
                Err(FileError::Cancelled) if entries.is_empty() => {
                    return Err(FileError::Cancelled);
                }
                Err(FileError::Busy) if entries.is_empty() => return Err(FileError::Busy),
                Err(FileError::Cancelled | FileError::Busy) => break,
                Err(error) => {
                    progress.failed += 1;
                    let code = if index <= lease.completed {
                        "shared_cursor_body_unverified"
                    } else {
                        adoption_reason(error)
                    };
                    (Finding::AdoptionFailed, Some(code.into()))
                }
            };
            if missing {
                progress.missing += 1;
            }
            if reason.is_none() {
                cursor = index;
                progress.processed = index as u64;
                progress.bytes += manifest.size;
                progress.remaining_bytes = self.bytes - progress.bytes;
                progress.cursor = cursor.to_string();
            }
            attempted += manifest.size;
            entries.push(ReportEntry {
                key: format!("{}/history/{index:020}", progress.id),
                step: progress.id.clone(),
                hash: manifest.hash,
                size: Some(manifest.size),
                finding,
                input: input.into(),
                reason,
            });
            if progress.failed != 0 {
                break;
            }
        }
        if stop.is_cancelled() && entries.is_empty() && cursor != self.count() {
            return Err(FileError::Cancelled);
        }
        let checkpoint = (cursor > lease.completed).then_some(Checkpoint {
            inventory: self.clone(),
            lease,
            through: cursor,
        });
        // Marking the last row complete in SQL before updating the external cursor
        // would skip reconciliation on restart. Confirm the published frontier in a later tick.
        progress.completed = cursor == self.count() && checkpoint.is_none() && progress.failed == 0;
        Ok(HistoryBatch {
            progress,
            entries,
            checkpoint,
        })
    }
}

struct PendingCursor(PathBuf);

impl Drop for PendingCursor {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.0);
    }
}

fn identity(metadata: &Metadata) -> (u64, u64) {
    (metadata.dev(), metadata.ino())
}

fn read_line(
    file: &mut BufReader<File>,
    stop: &CancellationToken,
) -> Result<Option<Vec<u8>>, FileError> {
    check(stop)?;
    let mut line = Vec::new();
    let bytes = file
        .by_ref()
        .take(MAX_LINE as u64 + 1)
        .read_until(b'\n', &mut line)?;
    if bytes != 0 && (bytes > MAX_LINE || !line.ends_with(b"\n")) {
        return Err(FileError::Invalid("invalid history inventory row length"));
    }
    Ok((bytes != 0).then_some(line))
}

fn record(line: &[u8]) -> Result<Manifest, FileError> {
    let text = std::str::from_utf8(line)
        .map_err(|_| FileError::Invalid("history manifest is not UTF-8"))?;
    let (hash, size) = text
        .trim_end_matches(['\r', '\n'])
        .split_once('\t')
        .filter(|(hash, _)| hex(hash))
        .ok_or(FileError::Invalid("history manifest needs hash and bytes"))?;
    let size = decimal(size).ok_or(FileError::Invalid("history size"))?;
    let object = Manifest {
        hash: hash.into(),
        size,
    };
    object.validate()?;
    Ok(object)
}

fn decimal(value: &str) -> Option<u64> {
    (value == "0" || !value.starts_with('0')).then_some(())?;
    value.bytes().all(|b| b.is_ascii_digit()).then_some(())?;
    value.parse().ok()
}

fn row_number(value: &str, limit: usize) -> Option<usize> {
    usize::try_from(decimal(value)?)
        .ok()
        .filter(|row| *row <= limit)
}

fn open_regular(path: &Path) -> Result<File, FileError> {
    let file = OpenOptions::new()
        .read(true)
        .custom_flags(nix::libc::O_NOFOLLOW | nix::libc::O_NONBLOCK)
        .open(path)
        .map_err(input_io)?;
    if !file.metadata()?.is_file() {
        return Err(FileError::Integrity("history input is not a regular file"));
    }
    Ok(file)
}

fn small_text(path: &Path, limit: u64) -> Result<String, FileError> {
    let mut text = String::new();
    open_regular(path)?
        .take(limit + 1)
        .read_to_string(&mut text)
        .map_err(input_io)?;
    if text.len() as u64 > limit {
        return Err(FileError::Integrity("history control file is too large"));
    }
    Ok(text)
}

fn input_io(error: io::Error) -> FileError {
    match error.kind() {
        io::ErrorKind::NotFound => FileError::Integrity("history input no longer exists"),
        _ if error.raw_os_error() == Some(nix::libc::ELOOP) => {
            FileError::Integrity("history input replaced by an alias")
        }
        _ => error.into(),
    }
}

fn adoption_reason(error: FileError) -> &'static str {
    match error {
        FileError::Io(error) if error.raw_os_error() == Some(nix::libc::EXDEV) => "different_mount",
        FileError::Io(error) if error.kind() == io::ErrorKind::NotFound => "object_missing",
        FileError::Integrity(_) => "integrity",
        FileError::Invalid(_) => "invalid_object",
        _ => "adoption_io",
    }
}

fn verify_committed(
    store: &FileStore,
    object: &Manifest,
    stop: &CancellationToken,
) -> Result<(), FileError> {
    match store.inspect_object(&object.hash, Some(object.size), stop) {
        Ok(_) => Ok(()),
        Err(FileError::Io(error)) if error.kind() == io::ErrorKind::NotFound => Err(
            FileError::Integrity("history committed cursor lost verified bytes"),
        ),
        Err(error) => Err(error),
    }
}

fn validate_source_path(source: &Path, device: u64) -> Result<(), FileError> {
    let parent = source
        .parent()
        .ok_or(FileError::Invalid("missing history parent"))?;
    if parent.canonicalize()? != parent || fs::metadata(parent)?.dev() != device {
        return Err(FileError::Integrity(
            "history object shard moved outside its source volume",
        ));
    }
    Ok(())
}

fn over_budget(start: Instant, attempted: u64, next: u64, progressed: bool) -> bool {
    progressed && (start.elapsed() >= BATCH_TIME || attempted.saturating_add(next) > BATCH_BYTES)
}

fn check(stop: &CancellationToken) -> Result<(), FileError> {
    if stop.is_cancelled() {
        Err(FileError::Cancelled)
    } else {
        Ok(())
    }
}
