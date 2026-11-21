//! Verify bytes from the actual source files, not a caller-supplied freeze label.
use super::{Failure, Result, digest, source::hex};
use sha2::{Digest, Sha256};
use std::{
    fs::{self, File, Metadata},
    io::Read,
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
};

#[derive(PartialEq, Eq)]
struct Stamp {
    device: u64,
    inode: u64,
    length: u64,
    modified: (i64, i64),
    changed: (i64, i64),
}

impl Stamp {
    fn of(metadata: &Metadata) -> Self {
        Self {
            device: metadata.dev(),
            inode: metadata.ino(),
            length: metadata.len(),
            modified: (metadata.mtime(), metadata.mtime_nsec()),
            changed: (metadata.ctime(), metadata.ctime_nsec()),
        }
    }
}

pub struct Frozen {
    files: Vec<(PathBuf, Option<(File, Stamp)>)>,
}

impl Frozen {
    pub fn open(path: &Path) -> Result<Self> {
        let mut wal = path.as_os_str().to_owned();
        wal.push("-wal");
        let mut files = Vec::new();
        for path in [path.to_owned(), wal.into()] {
            let file = match fs::symlink_metadata(&path) {
                Ok(metadata) if metadata.is_file() && !metadata.file_type().is_symlink() => {
                    let file = File::open(&path).map_err(|_| Failure("source_evidence"))?;
                    let stamp = Stamp::of(&metadata);
                    if Stamp::of(&file.metadata().map_err(|_| Failure("source_evidence"))?) != stamp
                    {
                        return Err(Failure("source_changed"));
                    }
                    Some((file, stamp))
                }
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
                _ => return Err(Failure("source_evidence")),
            };
            files.push((path, file));
        }
        if files[0].1.is_none() {
            return Err(Failure("source_evidence"));
        }
        Ok(Self { files })
    }

    pub fn check(&self) -> Result<()> {
        for (path, file) in &self.files {
            match (fs::symlink_metadata(path), file) {
                (Ok(metadata), Some((file, stamp)))
                    if metadata.is_file()
                        && !metadata.file_type().is_symlink()
                        && Stamp::of(&metadata) == *stamp
                        && Stamp::of(&file.metadata().map_err(|_| Failure("source_evidence"))?)
                            == *stamp => {}
                (Err(error), None) if error.kind() == std::io::ErrorKind::NotFound => {}
                _ => return Err(Failure("source_changed")),
            }
        }
        Ok(())
    }

    pub fn evidence(&mut self) -> Result<String> {
        self.check()?;
        let mut hashes = Vec::new();
        let mut buffer = vec![0; 1024 * 1024];
        for (_, file) in &mut self.files {
            let value = if let Some((file, stamp)) = file {
                let mut hash = Sha256::new();
                let mut length = 0;
                loop {
                    let count = file
                        .read(&mut buffer)
                        .map_err(|_| Failure("source_evidence"))?;
                    if count == 0 {
                        break;
                    }
                    length += count as u64;
                    hash.update(&buffer[..count]);
                }
                if length != stamp.length {
                    return Err(Failure("source_changed"));
                }
                Some((length, hex(&hash.finalize())))
            } else {
                None
            };
            hashes.push(value);
        }
        self.check()?;
        // Device/inode are checked only during this open. They are not persistent
        // identities and remounting unchanged bytes does not invalidate a receipt.
        digest(&("file-store-frozen-files-v1", hashes))
    }
}
