//! Interrupted manual saves have no durable source authority. Only reclaim
//! their private, positively identified work names on the next explicit save.
use super::*;
use std::{
    io::{Read, Write},
    path::PathBuf,
};
use weft_core::files::open_regular_nofollow;

const OWNER: &str = "download.owner";

// The lock outlives the writer, both halves of the transfer and the joined
// seal. Neither the recovery link nor a published CAS blob is ever reopened
// for writing. A missing or incomplete receipt cannot authorize reclamation.
pub(super) struct Scratch {
    pub(super) path: PathBuf,
    _lease: Option<fs::File>,
}

fn receipt(dir: &Path, files: &ManagedFiles) -> io::Result<Vec<u8>> {
    let folder = dir.symlink_metadata()?;
    let part = dir.join("video.part").symlink_metadata()?;
    let store = files.store().root().metadata()?;
    if !folder.is_dir()
        || !part.is_file()
        || !part.permissions().readonly()
        || folder.permissions().mode() & 0o077 != 0
    {
        return Err(io::ErrorKind::InvalidData.into());
    }
    let mut bytes = b"trove-offline\0".to_vec();
    for meta in [folder, part, store] {
        bytes.extend(meta.dev().to_le_bytes());
        bytes.extend(meta.ino().to_le_bytes());
    }
    Ok(bytes)
}

impl Scratch {
    pub(super) fn new(dir: PathBuf) -> Self {
        Self {
            path: dir.join("video.part"),
            _lease: None,
        }
    }

    pub(super) fn record(&mut self, files: &ManagedFiles) -> Result<(), LibraryError> {
        let dir = self.path.parent().unwrap();
        let bytes = receipt(dir, files).map_err(io_error)?;
        let mut owner = fs::File::create_new(dir.join(OWNER)).map_err(io_error)?;
        owner.lock().map_err(io_error)?;
        owner.write_all(&bytes).map_err(io_error)?;
        self._lease = Some(owner);
        Ok(())
    }

    pub(super) fn remove(mut self) -> Result<(), LibraryError> {
        let dir = self.path.parent().unwrap();
        fs::remove_file(&self.path).map_err(io_error)?;
        fs::remove_file(dir.join(OWNER)).map_err(io_error)?;
        fs::remove_dir(dir).map_err(io_error)?;
        self.path.clear();
        Ok(())
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        if let Some(dir) = self.path.parent() {
            let _ = fs::remove_file(&self.path);
            let _ = fs::remove_file(dir.join(OWNER));
            let _ = fs::remove_dir(dir);
        }
    }
}

fn abandoned(dir: &Path, files: &ManagedFiles) -> Option<fs::File> {
    let id = dir.file_name()?.to_str()?.strip_prefix(".offline-")?;
    let uuid = uuid::Uuid::parse_str(id).ok()?;
    if uuid.get_version_num() != 7
        || uuid.to_string() != id
        || !dir.symlink_metadata().ok()?.is_dir()
    {
        return None;
    }
    let owner_path = dir.join(OWNER);
    let mut owner = open_regular_nofollow(&owner_path).ok()?;
    owner.try_lock().ok()?;
    let stamp = receipt(dir, files).ok()?;
    let anchor = owner.metadata().ok()?;
    let current = owner_path.symlink_metadata().ok()?;
    if !current.is_file()
        || anchor.nlink() != 1
        || anchor.dev() != current.dev()
        || anchor.ino() != current.ino()
        || anchor.len() != stamp.len() as u64
    {
        return None;
    }
    let mut stored = vec![0; stamp.len()];
    owner.read_exact(&mut stored).ok()?;
    if stored != stamp || fs::read_dir(dir).ok()?.take(3).count() != 2 {
        return None;
    }
    Some(owner)
}

pub(super) fn recover(root: &Path, files: &ManagedFiles) -> Result<(), LibraryError> {
    for entry in fs::read_dir(root).map_err(io_error)? {
        let entry = entry.map_err(io_error)?;
        if let Some(owner) = abandoned(&entry.path(), files) {
            let path = entry.path().join("video.part");
            files.discard_owned_file(&path).map_err(storage)?;
            Scratch {
                path,
                _lease: Some(owner),
            }
            .remove()?;
        }
    }
    Ok(())
}
