use super::{JSON_LIMIT, Request, generation::Binding};
use crate::{Error, Result};
use std::{
    fs::{self, File, OpenOptions},
    io::Read,
    os::unix::fs::{MetadataExt, OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
    time::Duration,
};
use weft_storage::sea_orm::{
    ConnectOptions, ConnectionTrait, Database,
    sea_query::{Alias, Func, Query},
};

pub(super) fn private_directory(path: &Path) -> Result<()> {
    let metadata = fs::symlink_metadata(path)?;
    if !metadata.is_dir() || metadata.permissions().mode() & 0o077 != 0 {
        return Err(Error::Invalid(
            "private nonsymlink instance directory required",
        ));
    }
    Ok(())
}

pub(super) fn regular(path: &Path) -> Result<File> {
    let file = OpenOptions::new()
        .read(true)
        .custom_flags(nix::libc::O_NOFOLLOW | nix::libc::O_NONBLOCK)
        .open(path)?;
    if !file.metadata()?.is_file() {
        return Err(Error::Invalid("regular instance file required"));
    }
    Ok(file)
}

pub(super) fn bytes(path: &Path) -> Result<Vec<u8>> {
    let mut data = Vec::new();
    regular(path)?
        .take(JSON_LIMIT as u64 + 1)
        .read_to_end(&mut data)?;
    if data.len() > JSON_LIMIT {
        return Err(Error::Invalid("instance metadata exceeds 64 KiB"));
    }
    Ok(data)
}

pub(super) fn json<T: serde::de::DeserializeOwned>(path: &Path) -> Result<T> {
    serde_json::from_slice(&bytes(path)?).map_err(|_| Error::Invalid("invalid instance metadata"))
}

pub(super) fn writer_lock(request: &Request, writer: &File) -> Result<()> {
    let path = Path::new(&request.instance_root).join("writer.lock");
    let probe = regular(&path)?;
    let expected = probe.metadata()?;
    let actual = writer.metadata()?;
    if !actual.is_file() || (actual.dev(), actual.ino()) != (expected.dev(), expected.ino()) {
        return Err(Error::Invalid(
            "inherited descriptor is not the instance writer lock",
        ));
    }
    // An independent shared probe must be blocked before trying the inherited
    // OFD, so a shared writer cannot be upgraded into exclusive proof.
    match probe.try_lock_shared() {
        Err(fs::TryLockError::WouldBlock) => {}
        Err(fs::TryLockError::Error(error)) => return Err(error.into()),
        Ok(()) => return Err(Error::Invalid("writer lock was not inherited locked")),
    }
    writer
        .try_lock()
        .map_err(|_| Error::Invalid("writer lock belongs to another description"))?;
    Ok(())
}

/// Returns true only for product converter's wholly empty, never-initialized data directory.
pub(super) async fn check(request: &Request, binding: &Binding) -> Result<bool> {
    let Some(library) = LockedLibrary::open(request, binding)? else {
        return Ok(true);
    };
    library.check(false).await?;
    Ok(false)
}

/// One existing host gate spans admission, explicit maintenance and final check.
/// This never starts a Host, Owner, plugin or listener.
pub(super) struct LockedLibrary {
    database: PathBuf,
    cas: PathBuf,
    host_lock: File,
}

impl LockedLibrary {
    pub(super) fn open(request: &Request, binding: &Binding) -> Result<Option<Self>> {
        let root = Path::new(&request.data_root);
        let mut entries = fs::read_dir(root)?;
        let Some(first) = entries.next().transpose()? else {
            return Ok(None);
        };
        if first.file_name() != "library" || entries.next().transpose()?.is_some() {
            return Err(Error::Invalid(
                "unknown or partially initialized product layout",
            ));
        }
        let library = root.join("library");
        private_directory(&library)?;
        for name in ["mount-cache", "mount-dirty"] {
            match fs::symlink_metadata(library.join(name)) {
                Ok(_) => {
                    return Err(Error::Invalid(
                        "mounted-library offline checks are not implemented",
                    ));
                }
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(error.into()),
            }
        }
        for name in ["staging", "logs"] {
            private_directory(&library.join(name))?;
        }
        let cas = binding.cas_root(request);
        if binding.external_cas(request).is_none() {
            private_directory(&cas)?;
        } else {
            match fs::symlink_metadata(library.join("cas")) {
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(error.into()),
                Ok(_) => return Err(Error::Invalid("external generation contains a second CAS")),
            }
        }
        for name in ["objects", "manifests", "progress", "staging"] {
            if !fs::symlink_metadata(cas.join(name))?.is_dir() {
                return Err(Error::Invalid("current CAS directories required"));
            }
        }
        // Also exclude an ordinary TroveHost that does not use product converter's outer lock.
        let host_lock = regular(&library.join("host.lock"))?;
        host_lock
            .try_lock()
            .map_err(|_| Error::Invalid("Trove library is still owned"))?;
        let database = library.join("library.sqlite");
        if regular(&database)?.metadata()?.len() == 0 {
            return Err(Error::Invalid("partially initialized database"));
        }
        Ok(Some(Self {
            database,
            cas,
            host_lock,
        }))
    }

    pub(super) fn url(&self) -> Result<String> {
        let url = url::Url::from_file_path(&self.database)
            .map_err(|_| Error::Invalid("database path"))?;
        Ok(format!("sqlite://{}", url.path()))
    }

    pub(super) fn into_host_lock(self) -> File {
        self.host_lock
    }

    fn check_sidecars(&self) -> Result<()> {
        for suffix in ["-wal", "-journal"] {
            let sidecar = self
                .database
                .with_file_name(format!("library.sqlite{suffix}"));
            match fs::symlink_metadata(&sidecar) {
                Ok(metadata) if !metadata.is_file() || metadata.len() != 0 => {
                    return Err(Error::Invalid(
                        "uncheckpointed database requires explicit recovery",
                    ));
                }
                Ok(_) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(error.into()),
            }
        }
        match fs::symlink_metadata(self.database.with_file_name("library.sqlite-shm")) {
            Ok(metadata) if !metadata.is_file() => {
                return Err(Error::Invalid("regular SQLite SHM file required"));
            }
            Ok(_) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
        Ok(())
    }

    /// Both modes are immutable reads. Recoverable admission differs only in
    /// business state validation, never in schema, references, CAS or WAL rules.
    pub(super) async fn check(&self, recoverable: bool) -> Result<()> {
        self.check_sidecars()?;
        // Immutable prevents SQLite creating/updating WAL/SHM even on writable
        // media. It is only valid after both locks and the no-pending-WAL check.
        let mut options = ConnectOptions::new(format!("{}?mode=ro", self.url()?));
        options
            .max_connections(1)
            .min_connections(1)
            .connect_timeout(Duration::from_secs(5))
            .acquire_timeout(Duration::from_secs(5))
            .sqlx_logging(false)
            .map_sqlx_sqlite_opts(|options| {
                options
                    .read_only(true)
                    .create_if_missing(false)
                    .immutable(true)
                    .pragma("query_only", "ON")
            });
        let connection = Database::connect(options).await.map_err(database_error)?;
        let result = async {
            let query = Query::select()
                .column(Alias::new("integrity_check"))
                .from_function(
                    Func::cust(Alias::new("pragma_integrity_check")),
                    Alias::new("integrity"),
                )
                .limit(1)
                .to_owned();
            let rows = connection.query_all(&query).await.map_err(database_error)?;
            if rows.len() != 1
                || rows[0]
                    .try_get::<String>("", "integrity_check")
                    .map_err(database_error)?
                    != "ok"
            {
                return Err(Error::Invalid("SQLite integrity check failed"));
            }
            if recoverable {
                trove_management::ManagementStore::check_recoverable(&connection).await?;
            } else {
                trove_management::ManagementStore::check_offline(&connection)
                    .await
                    .map_err(|error| match error {
                        trove_management::Error::Store(_) => {
                            Error::Invalid("platform offline validation failed")
                        }
                        error => error.into(),
                    })?;
            }
            let mut after = None;
            loop {
                let page = weft_storage::Store::offline_ready_files(&connection, after, 128)
                    .await
                    .map_err(|_| Error::Invalid("Ready references failed validation"))?;
                let cas = self.cas.clone();
                tokio::task::spawn_blocking(move || {
                    for file in page.files {
                        weft_core::files::check_ready_read_only(&cas, &file.hash, file.size)
                            .map_err(|_| {
                                Error::Invalid("referenced Ready CAS failed validation")
                            })?;
                    }
                    Ok::<_, Error>(())
                })
                .await??;
                after = page.next;
                if after.is_none() {
                    break;
                }
            }
            Ok(())
        }
        .await;
        Error::combine(result, connection.close().await.map_err(database_error))
    }
}

fn database_error(error: weft_storage::sea_orm::DbErr) -> Error {
    trove_management::Error::from(error).into()
}
