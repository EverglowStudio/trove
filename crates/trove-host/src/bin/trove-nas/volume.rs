use crate::host_support::{Error, Result};
use nix::sys::statvfs::statvfs;
use serde::Deserialize;
use std::{
    fs,
    io::{Read, Write},
    os::unix::fs::{MetadataExt, OpenOptionsExt},
    path::Path,
};
use uuid::Uuid;

pub const RESERVE: u64 = 500 * 1024 * 1024 * 1024;

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Volume {
    pub id: Uuid,
    #[cfg(test)]
    #[serde(skip)]
    pub test_reserve: Option<u64>,
}

impl Volume {
    /// The marker belongs to the mounted volume, outside every role root. Open
    /// it before RootLease can create a directory on a missing/replaced mount.
    pub fn device(&self, root: &Path) -> Result<u64> {
        let parent = root
            .parent()
            .ok_or(Error::Invalid("NAS volume parent required"))?;
        let marker = parent.join(".trove-volume-id");
        let file = fs::OpenOptions::new()
            .read(true)
            .custom_flags(nix::libc::O_NOFOLLOW | nix::libc::O_NONBLOCK)
            .open(marker)
            .map_err(|e| Error::io("open NAS volume identity", e))?;
        let metadata = file
            .metadata()
            .map_err(|e| Error::io("inspect NAS volume identity", e))?;
        let dev = metadata.dev();
        if !metadata.is_file() || metadata.len() > 38 || device(parent)? != dev {
            return Err(Error::Invalid("invalid NAS volume marker"));
        }
        let mut text = String::new();
        file.take(39)
            .read_to_string(&mut text)
            .map_err(|e| Error::io("read NAS volume identity", e))?;
        if Uuid::parse_str(text.strip_suffix('\n').unwrap_or(&text)).ok() != Some(self.id) {
            return Err(Error::Invalid("NAS volume identity mismatch"));
        }
        Ok(dev)
    }

    pub fn check_layout(&self, root: &Path) -> Result<()> {
        let expected = self.device(root)?;
        for path in [
            "",
            "staging",
            "cas",
            "cas/staging",
            "cas/objects",
            "cas/manifests",
            "cas/progress",
        ] {
            if device(&root.join(path))? != expected {
                return Err(Error::Invalid(
                    "NAS CAS and staging must share the identified volume",
                ));
            }
        }
        Ok(())
    }

    pub fn admit(&self, root: &Path) -> std::result::Result<(), weft_core::ConnectError> {
        self.check_layout(root).map_err(|_| {
            weft_core::ConnectError::failed_precondition("NAS storage volume mismatch")
        })?;
        let stat = statvfs(root)
            .map_err(|_| weft_core::ConnectError::unavailable("NAS volume capacity unavailable"))?;
        let available = u128::from(stat.blocks_available()) * u128::from(stat.fragment_size());
        let reserve = RESERVE;
        #[cfg(test)]
        let reserve = self.test_reserve.unwrap_or(reserve);
        if available < u128::from(reserve) {
            return Err(weft_core::ConnectError::resource_exhausted(
                "NAS volume is below its free space reserve",
            ));
        }
        Ok(())
    }

    pub fn writable(&self, root: &Path) -> Result<()> {
        self.admit(root)?;
        for path in ["cas/staging", "cas/objects", "cas/manifests", "staging"] {
            let mut probe = tempfile::tempfile_in(root.join(path))
                .map_err(|e| Error::io("open NAS storage write probe", e))?;
            probe
                .write_all(b".")
                .and_then(|()| probe.sync_data())
                .map_err(|e| Error::io("write NAS storage probe", e))?;
        }
        Ok(())
    }
}

fn device(path: &Path) -> Result<u64> {
    let meta =
        fs::symlink_metadata(path).map_err(|e| Error::io("inspect NAS storage directory", e))?;
    if !meta.is_dir() {
        return Err(Error::Invalid(
            "NAS storage requires nonsymlink directories",
        ));
    }
    Ok(meta.dev())
}
