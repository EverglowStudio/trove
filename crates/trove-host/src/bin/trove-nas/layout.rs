use crate::host_support::{Error, Result, private_file};
use serde::{Deserialize, Serialize};
use std::{
    fs::{DirBuilder, File, OpenOptions},
    io::Write,
    os::unix::fs::{DirBuilderExt, OpenOptionsExt},
    path::PathBuf,
};

/// A new isolated PG/CAS root is explicit. A failed init is never adopted by run.
pub struct Layout {
    pub root: PathBuf,
    lease: weft_host::RootLease,
    identity: Option<String>,
    filesystem_id: u64,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Marker {
    format: u32,
    filesystem_id: u64,
    identity: String,
}

impl Layout {
    pub fn open(
        root: PathBuf,
        initialize: bool,
        volume: &super::config::volume::Volume,
    ) -> Result<Self> {
        volume.device(&root)?;
        let filesystem_id =
            nix::sys::statvfs::statvfs(root.parent().expect("validated volume parent"))
                .map_err(|e| Error::io("read NAS filesystem ID", e.into()))?
                .filesystem_id();
        if !initialize {
            volume.check_layout(&root)?;
        }
        let lease = weft_host::RootLease::open(&root, initialize)
            .map_err(|e| Error::io("open NAS root", e))?;
        for name in ["cas", "staging", "logs", "routes"] {
            let path = root.join(name);
            if initialize {
                DirBuilder::new()
                    .mode(0o700)
                    .create(&path)
                    .map_err(|e| Error::io("create NAS directory", e))?;
            }
            weft_host::private_directory(&path)
                .map_err(|e| Error::io("inspect NAS directory", e))?;
        }
        let identity = if initialize {
            None
        } else {
            let marker: Marker = private_file::json(&root.join("nas.json"))?;
            if marker.format != 2
                || marker.filesystem_id != filesystem_id
                || marker.identity.is_empty()
            {
                return Err(Error::Invalid("unsupported NAS root identity"));
            }
            Some(marker.identity)
        };
        Ok(Self {
            root,
            lease,
            identity,
            filesystem_id,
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
            format: 2,
            filesystem_id: self.filesystem_id,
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
        self.lease
            .bind(name)
            .map_err(|e| Error::io("bind NAS socket", e))
    }

    pub fn release(&self) {
        self.lease.release();
    }
}
