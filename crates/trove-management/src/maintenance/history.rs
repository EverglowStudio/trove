//! Read the exact frozen tab-separated list and reuse the native adoption transaction.
use super::{BATCH_BYTES, BATCH_TIME, Finding, Operation, Progress, ReportEntry, hex};
use sha2::{Digest, Sha256};
use std::{
    collections::HashSet,
    fs::{File, Metadata, OpenOptions},
    io::{self, BufRead, BufReader, Read, Seek, SeekFrom},
    os::unix::fs::{MetadataExt, OpenOptionsExt},
    path::{Path, PathBuf},
    time::Instant,
};
use weft_core::{
    CancellationToken,
    files::{Adoption, FileError, FileStore, Manifest},
};

const MAX_LINE: usize = 4096;

pub(super) struct Frozen {
    manifest: PathBuf,
    version: Version,
    source: PathBuf,
    device: u64,
    inode: u64,
    count: u64,
    bytes: u64,
}

#[derive(Clone, PartialEq, Eq)]
struct Version {
    dev: u64,
    inode: u64,
    len: u64,
    mtime: i64,
    mtime_nsec: i64,
    ctime: i64,
    ctime_nsec: i64,
}

impl From<Metadata> for Version {
    fn from(metadata: Metadata) -> Self {
        Self {
            dev: metadata.dev(),
            inode: metadata.ino(),
            len: metadata.len(),
            mtime: metadata.mtime(),
            mtime_nsec: metadata.mtime_nsec(),
            ctime: metadata.ctime(),
            ctime_nsec: metadata.ctime_nsec(),
        }
    }
}

pub(super) struct HistoryBatch {
    pub progress: Progress,
    pub entries: Vec<ReportEntry>,
}

impl Frozen {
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
        let (file, version) = open_manifest(manifest)?;
        let mut file = BufReader::new(file);
        let mut frozen = Self {
            manifest: manifest.clone(),
            version,
            source: source_root.canonicalize()?,
            device: *source_device,
            inode: *source_inode,
            count: 0,
            bytes: 0,
        };
        frozen.check_input(file.get_ref())?;
        let mut digest = Sha256::new();
        let mut hashes = HashSet::new();
        while let Some(line) = read_line(&mut file, stop)? {
            digest.update(&line);
            let (object, _) = frozen.record(line_text(&line)?)?;
            if !hashes.insert(object.hash) {
                return Err(FileError::Invalid(
                    "history manifest repeats a content hash",
                ));
            }
            frozen.count += 1;
            frozen.bytes = frozen
                .bytes
                .checked_add(object.size)
                .ok_or(FileError::Invalid("history byte total exceeds bounds"))?;
        }
        if format!("{:x}", digest.finalize()) != *sha256 {
            return Err(FileError::Integrity("history manifest version changed"));
        }
        frozen.check_input(file.get_ref())?;
        Ok(frozen)
    }

    fn check_input(&self, file: &File) -> Result<(), FileError> {
        let source = std::fs::symlink_metadata(&self.source).map_err(input_io)?;
        if !source.is_dir() || source.dev() != self.device || source.ino() != self.inode {
            return Err(FileError::Integrity("history source identity changed"));
        }
        let named = std::fs::symlink_metadata(&self.manifest).map_err(input_io)?;
        if !named.is_file()
            || Version::from(named) != self.version
            || Version::from(file.metadata()?) != self.version
        {
            return Err(FileError::Integrity("history manifest version changed"));
        }
        Ok(())
    }

    pub fn advance(
        &self,
        store: &FileStore,
        input: &str,
        mut progress: Progress,
        stop: &CancellationToken,
    ) -> Result<HistoryBatch, FileError> {
        check(stop)?;
        let (file, _) = open_manifest(&self.manifest).map_err(|error| match error {
            FileError::Io(error) => input_io(error),
            error => error,
        })?;
        self.check_input(&file)?;
        let mut file = BufReader::new(file);
        progress.candidates = self.count;
        progress.candidate_bytes = self.bytes;
        progress.remaining_bytes = self.bytes.saturating_sub(progress.bytes);
        let offset = if progress.cursor.is_empty() {
            0
        } else {
            progress
                .cursor
                .parse::<u64>()
                .map_err(|_| FileError::Invalid("history cursor malformed"))?
        };
        if offset > self.version.len {
            return Err(FileError::Integrity("history cursor beyond manifest"));
        }
        file.seek(SeekFrom::Start(offset))?;
        let start = Instant::now();
        let mut records = Vec::new();
        let mut end = false;
        for _ in 0..8 {
            let Some(line) = read_line(&mut file, stop)? else {
                end = true;
                break;
            };
            let (manifest, source) = self.record(line_text(&line)?)?;
            records.push((manifest, source, file.stream_position()?));
        }
        self.check_input(file.get_ref())?;
        drop(file);
        let mut entries = Vec::new();
        let count = records.len();
        let mut attempted = 0u64;
        for (manifest, source, end_offset) in records {
            if stop.is_cancelled()
                || (!entries.is_empty()
                    && (start.elapsed() >= BATCH_TIME
                        || attempted.saturating_add(manifest.size) > BATCH_BYTES))
            {
                break;
            }
            let mut missing = false;
            let result = match store.inspect_object(&manifest.hash, Some(manifest.size), stop) {
                Ok(_) => Ok(Adoption::Reused),
                Err(FileError::Io(error)) if error.kind() == io::ErrorKind::NotFound => {
                    missing = true;
                    validate_source_path(&source)
                        .and_then(|()| store.adopt_in_maintenance(&source, &manifest, stop))
                }
                Err(error) => Err(error),
            };
            let (finding, reason) = match result {
                Ok(Adoption::Linked) => {
                    progress.adopted += 1;
                    (Finding::Adopted, None)
                }
                Ok(Adoption::Reused) => {
                    progress.reused += 1;
                    (Finding::Reused, None)
                }
                Err(FileError::Busy) if entries.is_empty() => return Err(FileError::Busy),
                Err(FileError::Cancelled | FileError::Busy) => break,
                Err(error) => {
                    progress.failed += 1;
                    (Finding::AdoptionFailed, Some(adoption_reason(error).into()))
                }
            };
            if missing {
                progress.missing += 1;
            }
            progress.processed += 1;
            if reason.is_none() {
                progress.bytes += manifest.size;
                progress.remaining_bytes = self.bytes - progress.bytes;
            }
            progress.cursor = end_offset.to_string();
            attempted = attempted.saturating_add(manifest.size);
            entries.push(ReportEntry {
                key: format!("{}/history/{:020}", progress.id, progress.processed),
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
        progress.completed = end && entries.len() == count && progress.failed == 0;
        Ok(HistoryBatch { progress, entries })
    }

    fn record(&self, line: &str) -> Result<(Manifest, PathBuf), FileError> {
        let mut fields = line.split('\t');
        let hash = fields
            .next()
            .filter(|hash| hex(hash))
            .ok_or(FileError::Invalid("history hash"))?;
        let size = fields
            .next()
            .and_then(|size| size.parse::<u64>().ok())
            .ok_or(FileError::Invalid("history size"))?;
        let relative = fields
            .next()
            .filter(|path| !path.is_empty() && !path.chars().any(char::is_control))
            .ok_or(FileError::Invalid("history source path"))?;
        if fields.next().is_some() {
            return Err(FileError::Invalid("history manifest columns"));
        }
        let path = Path::new(relative);
        let source = if path.is_absolute() {
            path.to_owned()
        } else {
            self.source.join(path)
        };
        if !source.starts_with(&self.source)
            || source
                .components()
                .any(|c| matches!(c, std::path::Component::ParentDir))
        {
            return Err(FileError::Invalid("source escaped frozen root"));
        }
        let manifest = Manifest {
            hash: hash.to_owned(),
            size,
        };
        manifest.validate()?;
        Ok((manifest, source))
    }
}

fn open_manifest(path: &Path) -> Result<(File, Version), FileError> {
    let file = OpenOptions::new()
        .read(true)
        .custom_flags(nix::libc::O_NOFOLLOW | nix::libc::O_NONBLOCK)
        .open(path)?;
    let metadata = file.metadata()?;
    if !metadata.is_file() {
        return Err(FileError::Integrity(
            "history manifest is not a regular file",
        ));
    }
    Ok((file, Version::from(metadata)))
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
    if bytes > MAX_LINE {
        return Err(FileError::Invalid("history manifest line exceeds bound"));
    }
    Ok((bytes != 0).then_some(line))
}

fn line_text(line: &[u8]) -> Result<&str, FileError> {
    std::str::from_utf8(line)
        .map(|text| text.trim_end_matches(['\r', '\n']))
        .map_err(|_| FileError::Invalid("history manifest is not UTF-8"))
}

fn validate_source_path(source: &Path) -> Result<(), FileError> {
    let parent = source
        .parent()
        .ok_or(FileError::Invalid("missing history parent"))?;
    if parent.canonicalize()? != parent {
        return Err(FileError::Invalid(
            "aliases inside the frozen root are unsupported",
        ));
    }
    Ok(())
}

fn check(stop: &CancellationToken) -> Result<(), FileError> {
    if stop.is_cancelled() {
        Err(FileError::Cancelled)
    } else {
        Ok(())
    }
}
