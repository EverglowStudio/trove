//! The command lock is independent of the data inode. A retained recovery
//! name may already name a published CAS object, even after a failed seal.
use super::{CHUNK, Error, Result, reserve, stopped, stream_error};
use std::{
    fs::{self, File, OpenOptions, Permissions},
    io::{Read, Seek, Write},
    os::unix::fs::{MetadataExt, OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
};
use weft_core::{
    CancellationToken,
    files::{CHUNK_SIZE, FileError, OwnedFile, OwnedFileWriter, open_regular_nofollow},
    managed_files::ManagedFiles,
};

pub(crate) struct Partial {
    hashes: File,
    data: Option<File>,
    previous: Option<File>,
}

fn locked(path: &Path) -> Result<Option<File>> {
    let file = match open_regular_nofollow(path) {
        Ok(file) => file,
        Err(FileError::Io(e)) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(stream_error(e)),
    };
    file.try_lock().map_err(|_| Error::Conflict)?;
    Ok(Some(file))
}

pub(super) fn remove(path: &Path) -> Result<()> {
    match fs::remove_file(path) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        result => Ok(result?),
    }
}

impl Partial {
    pub(super) fn lock(path: &Path) -> Result<Self> {
        let journal = path.with_extension("chunks");
        if let Ok(meta) = journal.symlink_metadata()
            && (!meta.is_file() || meta.nlink() != 1)
        {
            return Err(Error::Conflict);
        }
        let hashes = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .mode(0o600)
            .custom_flags(nix::libc::O_NOFOLLOW)
            .open(&journal)?;
        hashes.try_lock().map_err(|_| Error::Conflict)?;
        let meta = hashes.metadata()?;
        if meta.nlink() != 1 || meta.ino() != journal.symlink_metadata()?.ino() {
            return Err(Error::Conflict);
        }
        Ok(Self {
            hashes,
            data: locked(path)?,
            previous: locked(&path.with_extension("previous"))?,
        })
    }

    pub(super) fn start(
        mut self,
        files: &ManagedFiles,
        path: PathBuf,
        size: u64,
    ) -> Result<Stream> {
        let store = files.store();
        let parent = path.parent().ok_or(Error::Schema)?;
        if let Some(source) = self.previous.as_ref().or(self.data.as_ref())
            && source.metadata()?.len() > size
        {
            return Err(Error::Conflict);
        }
        // The old writer cannot survive a restart. Remove only its private
        // working names, retaining the read-only source until replay finishes.
        files.discard_owned_file(&path).map_err(stream_error)?;
        if self.previous.is_some() {
            // A cancelled replay left a second, superseded copy. Reclaim
            // its allocation before requiring space for the new writer.
            remove(&path)?;
            drop(self.data.take());
        }
        reserve(parent, size)?;
        reserve(store.root(), size)?;
        if let Some(file) = self.data.take() {
            fs::rename(&path, path.with_extension("previous"))?;
            self.previous = Some(file);
        }
        let writer = files.create_owned_file(&path, size).map_err(stream_error)?;
        let data = locked(&path)?.ok_or(Error::Conflict)?;
        // Only the already-open, opaque writer can write. Set this before
        // finish captures identity and before the first possible publication.
        data.set_permissions(Permissions::from_mode(0o400))?;
        self.data = Some(data);
        let mut stream = Stream {
            writer,
            partial: self,
            path,
            cas: store.root().to_owned(),
            offset: 0,
            size,
        };
        if !stream.recovering() {
            stream.begin_network()?;
        }
        Ok(stream)
    }
}

pub(super) struct Stream {
    writer: OwnedFileWriter,
    partial: Partial,
    path: PathBuf,
    cas: PathBuf,
    pub(super) offset: u64,
    size: u64,
}

impl Stream {
    pub(super) fn recovering(&self) -> bool {
        self.partial.previous.is_some()
    }

    fn space(&self, len: u64) -> Result<()> {
        reserve(self.path.parent().ok_or(Error::Schema)?, len)?;
        reserve(&self.cas, len)
    }

    // Replay at most one authorized HTTP range. An incomplete or damaged
    // range is fetched again under If-Match, never adopted by length alone.
    pub(super) fn replay(&mut self, stop: &CancellationToken) -> Result<()> {
        stopped(stop)?;
        let len = (self.size - self.offset).min(CHUNK) as usize;
        let source = self.partial.previous.as_mut().ok_or(Error::Conflict)?;
        let hashes = &mut self.partial.hashes;
        if len > 0
            && source.metadata()?.len() >= self.offset + len as u64
            && hashes.metadata()?.len()
                >= hashes.stream_position()? + 32 * len.div_ceil(CHUNK_SIZE) as u64
        {
            let mut buf = vec![0; len];
            source.read_exact(&mut buf)?;
            let mut expected = vec![0; len.div_ceil(CHUNK_SIZE) * 32];
            hashes.read_exact(&mut expected)?;
            if buf
                .chunks(CHUNK_SIZE)
                .zip(expected.chunks_exact(32))
                .all(|(chunk, digest)| blake3::hash(chunk).as_bytes() == digest)
            {
                self.space(len as u64)?;
                self.writer.write(&buf, stop).map_err(stream_error)?;
                self.offset += len as u64;
                return Ok(());
            }
        }
        remove(&self.path.with_extension("previous"))?;
        self.partial.previous = None;
        self.begin_network()
    }

    fn begin_network(&mut self) -> Result<()> {
        let hashes = &mut self.partial.hashes;
        hashes.set_len(self.offset.div_ceil(CHUNK_SIZE as u64) * 32)?;
        hashes.seek(std::io::SeekFrom::End(0))?;
        Ok(())
    }

    pub(super) fn write(&mut self, bytes: &[u8], stop: &CancellationToken) -> Result<()> {
        if bytes.len() as u64 != (self.size - self.offset).min(CHUNK) {
            return Err(Error::Conflict);
        }
        self.space(bytes.len() as u64)?;
        let mut digests = Vec::with_capacity(bytes.len().div_ceil(CHUNK_SIZE) * 32);
        self.writer
            .write_with_chunk_hashes(bytes, stop, |hash| {
                digests.extend_from_slice(hash);
                Ok(())
            })
            .map_err(stream_error)?;
        // The writer reports only full blocks. Only EOF can be unaligned.
        let tail = bytes.chunks_exact(CHUNK_SIZE).remainder();
        if !tail.is_empty() {
            digests.extend_from_slice(blake3::hash(tail).as_bytes());
        }
        self.partial.hashes.write_all(&digests)?;
        self.offset += bytes.len() as u64;
        Ok(())
    }

    pub(super) fn finish(self, stop: &CancellationToken) -> Result<(OwnedFile, Partial)> {
        stopped(stop)?;
        let owned = self
            .writer
            .finish_with_journal(stop, Some(&self.partial.hashes))
            .map_err(stream_error)?;
        Ok((owned, self.partial))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use weft_core::files::FileStore;

    #[tokio::test]
    #[ignore = "requires 40 GiB of free space"]
    async fn rss_replay_rechecks_chunks_and_never_writes_through_a_sealed_alias() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("command.part");
        let files = ManagedFiles::new(FileStore::open(root.path().join("cas")).unwrap());
        let stop = CancellationToken::new();
        let first = vec![7; CHUNK as usize];
        let last = b"final";
        let size = CHUNK + last.len() as u64;
        let start = || {
            Partial::lock(&path)
                .unwrap()
                .start(&files, path.clone(), size)
                .unwrap()
        };
        let mut stream = start();
        assert!(matches!(Partial::lock(&path), Err(Error::Conflict)));
        stream.write(&first, &stop).unwrap();
        stream.write(last, &stop).unwrap();
        let (owned, lock) = stream.finish(&stop).unwrap();
        let manifest = files
            .seal_owned_stream_cancellable(owned, stop.clone())
            .await
            .unwrap();
        let cas = files.ready_path(&manifest.hash).await.unwrap();
        drop(lock);
        // A crash between seal and the catalog commit leaves a read-only
        // recovery alias. Interrupt its replay and retry the same command.
        let mut replay = start();
        replay.replay(&stop).unwrap();
        assert_eq!(replay.offset, CHUNK);
        let cancelled = CancellationToken::new();
        cancelled.cancel();
        assert!(matches!(replay.replay(&cancelled), Err(Error::Closed)));
        drop(replay);
        // The old replay copy must be released even when a fresh allocation
        // is denied. Preserve the read-only source, journal and CAS alias.
        assert!(path.exists() && path.with_extension("previous").exists());
        assert!(matches!(
            Partial::lock(&path)
                .unwrap()
                .start(&files, path.clone(), u64::MAX),
            Err(Error::Capacity)
        ));
        assert!(!path.exists());
        assert!(path.with_extension("previous").exists());
        assert_eq!(files.ready_path(&manifest.hash).await.unwrap(), cas);
        let mut replay = start();
        while replay.recovering() {
            replay.replay(&stop).unwrap();
        }
        assert_eq!(replay.offset, size);
        let (owned, lock) = replay.finish(&stop).unwrap();
        assert_eq!(owned.manifest(), &manifest);
        drop((owned, lock));
        // Replace only the scratch inode; one damaged tail must not be
        // included in the new manifest or cause a repeat of the first range.
        fs::remove_file(&path).unwrap();
        let mut damaged = first;
        damaged.extend_from_slice(b"wrong");
        fs::write(&path, damaged).unwrap();
        let mut replay = start();
        while replay.recovering() {
            replay.replay(&stop).unwrap();
        }
        assert_eq!(replay.offset, CHUNK);
        replay.write(last, &stop).unwrap();
        let (owned, lock) = replay.finish(&stop).unwrap();
        assert_eq!(owned.manifest(), &manifest);
        drop((owned, lock));
        assert_eq!(files.ready_path(&manifest.hash).await.unwrap(), cas);
        files.close().await.unwrap();
    }
}
