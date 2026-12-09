use std::{
    fs::{self, DirBuilder, File, Metadata, OpenOptions},
    os::unix::fs::{DirBuilderExt, FileTypeExt, MetadataExt, OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
};

use nix::fcntl::{Flock, FlockArg};
use tokio::net::{UnixListener, UnixStream};

use super::{Config, Error, MAX_CONTROL_BYTES, MAX_PROFILES, wire};

const MAX_BRIDGE_META_FILES: usize = 4;
/// Retained empty `.lock` files left behind by closed profiles preserve inode
/// identity across restarts. Bound them separately so closing 8+ historical
/// profiles never blocks a new active profile from binding or being discovered.
const MAX_RETAINED_LOCKS: usize = 256;
const MAX_DIR_ENTRIES: usize = MAX_PROFILES + MAX_RETAINED_LOCKS + MAX_BRIDGE_META_FILES;
const BRIDGE_PREFERENCES_FILE: &str = "bridge-preferences.json";
const BRIDGE_PREFERENCES_TEMP_PREFIX: &str = "bridge-preferences.tmp-";
const BRIDGE_NODES_FILE: &str = "nodes.json";

fn private(meta: &Metadata, mode: u32) -> Result<(), Error> {
    if meta.uid() != nix::unistd::geteuid().as_raw() || meta.mode() & 0o777 != mode {
        return Err(Error::Protocol);
    }
    Ok(())
}

fn owner_only(meta: &Metadata) -> Result<(), Error> {
    if meta.uid() != nix::unistd::geteuid().as_raw() || meta.mode() & 0o077 != 0 {
        return Err(Error::Protocol);
    }
    Ok(())
}

fn validate_socket_meta(meta: &Metadata) -> Result<(), Error> {
    private(meta, 0o600)?;
    if !meta.file_type().is_socket() || meta.nlink() != 1 {
        return Err(Error::Protocol);
    }
    Ok(())
}

pub(super) fn same(left: &Metadata, right: &Metadata) -> bool {
    left.dev() == right.dev() && left.ino() == right.ino()
}

pub(super) fn directory(config: &Config, create: bool) -> Result<(), Error> {
    config.validate()?;
    if create {
        DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(&config.directory)
            .map_err(|_| Error::Protocol)?;
    }
    let meta = fs::symlink_metadata(&config.directory).map_err(|_| Error::Disconnected)?;
    private(&meta, 0o700)?;
    if !meta.is_dir() {
        return Err(Error::Protocol);
    }
    Ok(())
}

pub(super) fn socket(path: &Path) -> Result<Metadata, Error> {
    let meta = fs::symlink_metadata(path).map_err(|_| Error::Disconnected)?;
    validate_socket_meta(&meta)?;
    Ok(meta)
}

pub(super) fn profiles(config: &Config) -> Result<Vec<String>, Error> {
    profiles_in_dir(config, false)
}

pub(super) fn discover_profiles(config: &Config) -> Result<Vec<String>, Error> {
    profiles_in_dir(config, true)
}

fn profiles_in_dir(config: &Config, allow_missing_dir: bool) -> Result<Vec<String>, Error> {
    if allow_missing_dir {
        config.validate()?;
        match fs::symlink_metadata(&config.directory) {
            Ok(meta) => {
                private(&meta, 0o700)?;
                if !meta.is_dir() {
                    return Err(Error::Protocol);
                }
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(_) => return Err(Error::Disconnected),
        }
    } else {
        directory(config, false)?;
    }
    let entries = match fs::read_dir(&config.directory) {
        Ok(entries) => entries,
        Err(error) if allow_missing_dir && error.kind() == std::io::ErrorKind::NotFound => {
            return Ok(Vec::new());
        }
        Err(_) => return Err(Error::Disconnected),
    };
    let mut ids = Vec::new();
    let mut lock_count = 0usize;
    // Active `.sock` profiles are capped at MAX_PROFILES (8), while closed
    // profiles' retained `.lock` inodes and bridge metadata files are validated
    // under separate bounded limits.
    for (count, entry) in entries.enumerate() {
        if count >= MAX_DIR_ENTRIES {
            return Err(Error::Busy);
        }
        let entry = entry.map_err(|_| Error::Protocol)?;
        let name = entry
            .file_name()
            .into_string()
            .map_err(|_| Error::Protocol)?;
        if let Some(id) = name.strip_suffix(".sock") {
            wire::uuid(id).map_err(|_| Error::Protocol)?;
            match fs::symlink_metadata(entry.path()) {
                Ok(meta) => {
                    validate_socket_meta(&meta)?;
                    ids.push(id.to_owned());
                }
                Err(error) if allow_missing_dir && error.kind() == std::io::ErrorKind::NotFound => {
                    continue;
                }
                Err(_) => return Err(Error::Disconnected),
            }
        } else if let Some(id) = name.strip_suffix(".lock") {
            wire::uuid(id).map_err(|_| Error::Protocol)?;
            lock_count += 1;
            if lock_count > MAX_RETAINED_LOCKS {
                return Err(Error::Busy);
            }
            let meta = fs::symlink_metadata(entry.path()).map_err(|_| Error::Protocol)?;
            private(&meta, 0o600)?;
            if !meta.is_file() || meta.nlink() != 1 || meta.len() != 0 {
                return Err(Error::Protocol);
            }
        } else if name == BRIDGE_PREFERENCES_FILE {
            let meta = fs::symlink_metadata(entry.path()).map_err(|_| Error::Protocol)?;
            private(&meta, 0o600)?;
            if !meta.is_file() || meta.nlink() != 1 || meta.len() > MAX_CONTROL_BYTES as u64 {
                return Err(Error::Protocol);
            }
        } else if let Some(temp_id) = name.strip_prefix(BRIDGE_PREFERENCES_TEMP_PREFIX) {
            wire::uuid(temp_id).map_err(|_| Error::Protocol)?;
            match fs::symlink_metadata(entry.path()) {
                Ok(meta) => {
                    private(&meta, 0o600)?;
                    if !meta.is_file() || meta.nlink() != 1 || meta.len() > MAX_CONTROL_BYTES as u64
                    {
                        return Err(Error::Protocol);
                    }
                }
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                Err(_) => return Err(Error::Protocol),
            }
        } else if name == BRIDGE_NODES_FILE {
            let meta = fs::symlink_metadata(entry.path()).map_err(|_| Error::Protocol)?;
            owner_only(&meta)?;
            if !meta.is_file() || meta.nlink() != 1 || meta.len() > MAX_CONTROL_BYTES as u64 {
                return Err(Error::Protocol);
            }
        } else {
            return Err(Error::Protocol);
        }
    }
    if ids.len() > MAX_PROFILES {
        return Err(Error::Busy);
    }
    ids.sort();
    Ok(ids)
}

pub(super) fn peer(stream: &UnixStream) -> Result<(), Error> {
    if stream.peer_cred().map_err(|_| Error::Protocol)?.uid() != nix::unistd::geteuid().as_raw() {
        return Err(Error::Protocol);
    }
    Ok(())
}

pub(super) struct Endpoint {
    pub listener: Option<UnixListener>,
    path: PathBuf,
    socket_identity: Metadata,
    lock_path: PathBuf,
    lock_identity: Metadata,
    _lock: Flock<File>,
}

impl Endpoint {
    pub fn bind(config: &Config, browser_id: &str) -> Result<Self, Error> {
        directory(config, true)?;
        wire::uuid(browser_id)?;
        let existing = profiles(config)?;
        if existing.len() >= MAX_PROFILES && !existing.iter().any(|id| id == browser_id) {
            return Err(Error::Busy);
        }
        let lock_path = config.directory.join(format!("{browser_id}.lock"));
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .custom_flags(nix::libc::O_NOFOLLOW | nix::libc::O_CLOEXEC)
            .open(&lock_path)
            .map_err(|_| Error::Protocol)?;
        let identity = file.metadata().map_err(|_| Error::Protocol)?;
        private(&identity, 0o600)?;
        if !identity.is_file() || identity.nlink() != 1 || identity.len() != 0 {
            return Err(Error::Protocol);
        }
        let lock = Flock::lock(file, FlockArg::LockExclusiveNonblock).map_err(|_| Error::Busy)?;
        if !same(
            &identity,
            &fs::symlink_metadata(&lock_path).map_err(|_| Error::Protocol)?,
        ) {
            return Err(Error::Protocol);
        }
        // Do not replace a socket or unlink a lock. A crashed leftover is explicit.
        let path = config.directory.join(format!("{browser_id}.sock"));
        let listener = UnixListener::bind(&path).map_err(|_| Error::Busy)?;
        fs::set_permissions(&path, fs::Permissions::from_mode(0o600))
            .map_err(|_| Error::Protocol)?;
        let socket_identity = socket(&path)?;
        Ok(Self {
            listener: Some(listener),
            path,
            socket_identity,
            lock_path,
            lock_identity: identity,
            _lock: lock,
        })
    }

    pub fn close(&mut self) -> Result<(), Error> {
        self.listener.take();
        if !same(
            &self.lock_identity,
            &fs::symlink_metadata(&self.lock_path).map_err(|_| Error::Protocol)?,
        ) || !same(&self.socket_identity, &socket(&self.path)?)
        {
            return Err(Error::Protocol);
        }
        fs::remove_file(&self.path).map_err(|_| Error::Protocol)
    }
}
