use crate::host_support::{Error, Result, private_file};
use serde::{Deserialize, Serialize};
use std::{
    fs::{self, DirBuilder, File, OpenOptions},
    io::Write,
    os::unix::fs::{DirBuilderExt, FileTypeExt, OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
    sync::Mutex,
};

/// A new isolated PG/CAS root is explicit. A failed init is never adopted by run.
pub struct Layout {
    pub root: PathBuf,
    lock: Mutex<Option<File>>,
    identity: Option<String>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Marker {
    format: u32,
    identity: String,
}

impl Layout {
    pub fn open(root: PathBuf, initialize: bool) -> Result<Self> {
        if initialize {
            DirBuilder::new()
                .mode(0o700)
                .create(&root)
                .map_err(|e| Error::io("create NAS root", e))?;
        }
        private_directory(&root)?;
        let lock_path = root.join("host.lock");
        if !initialize
            && !fs::symlink_metadata(&lock_path)
                .map_err(|e| Error::io("inspect root lock", e))?
                .is_file()
        {
            return Err(Error::Invalid("existing regular root lock required"));
        }
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(initialize)
            .mode(0o600)
            .open(&lock_path)
            .map_err(|e| Error::io("open root lock", e))?;
        lock.try_lock().map_err(|e| match e {
            fs::TryLockError::WouldBlock => Error::Invalid("NAS data root already owned"),
            fs::TryLockError::Error(e) => Error::io("lock NAS root", e),
        })?;
        for name in ["cas", "staging", "logs", "routes"] {
            let path = root.join(name);
            if initialize {
                DirBuilder::new()
                    .mode(0o700)
                    .create(&path)
                    .map_err(|e| Error::io("create NAS directory", e))?;
            }
            private_directory(&path)?;
        }
        let identity = if initialize {
            None
        } else {
            // FileStore::open creates missing directories. Product reopen must
            // reject their absence before entering that shared API.
            for name in ["objects", "manifests", "progress", "staging"] {
                let metadata = fs::symlink_metadata(root.join("cas").join(name))
                    .map_err(|e| Error::io("inspect existing CAS layout", e))?;
                if !metadata.is_dir() {
                    return Err(Error::Invalid("existing nonsymlink CAS layout required"));
                }
            }
            let marker: Marker = private_file::json(&root.join("nas.json"))?;
            if marker.format != 1 || marker.identity.is_empty() {
                return Err(Error::Invalid("unsupported NAS root identity"));
            }
            Some(marker.identity)
        };
        Ok(Self {
            root,
            lock: Mutex::new(Some(lock)),
            identity,
        })
    }

    pub fn verify_identity(&self, actual: &str) -> Result<()> {
        if self.identity.as_deref() != Some(actual) {
            return Err(Error::Invalid(
                "NAS PG identity does not match this CAS root",
            ));
        }
        Ok(())
    }

    pub fn finish_initialize(&self, identity: String) -> Result<()> {
        let marker = serde_json::to_vec(&Marker {
            format: 1,
            identity,
        })
        .map_err(|_| Error::Invalid("NAS root identity encoding failed"))?;
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(self.root.join("nas.json"))
            .map_err(|e| Error::io("create NAS identity", e))?;
        file.write_all(&marker)
            .map_err(|e| Error::io("write NAS identity", e))?;
        file.sync_all()
            .map_err(|e| Error::io("sync NAS identity", e))?;
        File::open(&self.root)
            .and_then(|root| root.sync_all())
            .map_err(|e| Error::io("sync NAS root", e))?;
        Ok(())
    }

    pub fn bind(&self, name: &'static str) -> Result<tokio::net::UnixListener> {
        let path = self.root.join(name);
        match fs::symlink_metadata(&path) {
            Ok(metadata) if metadata.file_type().is_socket() => {
                fs::remove_file(&path).map_err(|e| Error::io("remove stale NAS socket", e))?
            }
            Ok(_) => return Err(Error::Invalid("NAS socket path contains another file")),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(Error::io("inspect NAS socket", e)),
        }
        tokio::net::UnixListener::bind(path).map_err(|e| Error::io("bind NAS socket", e))
    }

    pub fn release(&self) {
        self.lock.lock().expect("NAS root lock").take();
    }
}

fn private_directory(path: &Path) -> Result<()> {
    let metadata = fs::symlink_metadata(path).map_err(|e| Error::io("inspect NAS directory", e))?;
    if !metadata.is_dir() || metadata.permissions().mode() & 0o077 != 0 {
        return Err(Error::Invalid(
            "private nonsymlink NAS directories required",
        ));
    }
    Ok(())
}
