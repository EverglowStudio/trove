use super::{command, transport::Resource};
use crate::{Error, Result};
use std::{
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
};
use tokio::process::Command;
use tokio_util::sync::CancellationToken;
use weft_file_host::mount::is_owned_mount;

const FILESYSTEM_TYPE: &str = "weftfs";

pub(super) struct Directory {
    path: PathBuf,
    device: u64,
    inode: u64,
}

impl Directory {
    pub(super) async fn prepare(path: PathBuf, data_root: PathBuf) -> Result<Self> {
        tokio::task::spawn_blocking(move || {
            let metadata = empty_directory(&path)?;
            if path.starts_with(&data_root) || data_root.starts_with(&path) {
                return Err(Error::Invalid("mount directory and library root overlap"));
            }
            Ok(Self {
                path,
                device: metadata.dev(),
                inode: metadata.ino(),
            })
        })
        .await?
    }

    pub(super) async fn recheck(&self) -> Result<()> {
        let path = self.path.clone();
        let device = self.device;
        let inode = self.inode;
        tokio::task::spawn_blocking(move || {
            let metadata = empty_directory(&path)?;
            if metadata.dev() != device || metadata.ino() != inode {
                return Err(Error::Invalid(
                    "mount directory was replaced during startup",
                ));
            }
            Ok(())
        })
        .await?
    }
}

fn empty_directory(path: &Path) -> Result<std::fs::Metadata> {
    let metadata = std::fs::symlink_metadata(path)?;
    if !path.is_absolute()
        || !metadata.is_dir()
        || metadata.file_type().is_symlink()
        || std::fs::canonicalize(path)? != path
        || metadata.uid() != nix::unistd::geteuid().as_raw()
        || std::fs::read_dir(path)?.next().transpose()?.is_some()
    {
        return Err(Error::Invalid(
            "mount requires an empty owned canonical directory",
        ));
    }
    Ok(metadata)
}

pub(super) async fn require_unmounted(path: &Path) -> Result<()> {
    Ok(weft_file_host::mount::require_unmounted(path).await?)
}

pub(super) async fn require_owned(path: &Path, resource: &Resource) -> Result<()> {
    if !is_owned_mount(path, FILESYSTEM_TYPE, &resource.url).await? {
        return Err(Error::Invalid(
            "mount command did not establish the requested OS mount",
        ));
    }
    let path = path.to_owned();
    tokio::task::spawn_blocking(move || {
        if std::fs::symlink_metadata(&path)?.file_type().is_symlink()
            || std::fs::canonicalize(&path)? != path
            || nix::sys::statfs::statfs(&path)
                .map_err(std::io::Error::from)?
                .filesystem_type_name()
                != FILESYSTEM_TYPE
        {
            return Err(Error::Invalid("OS mount identity changed"));
        }
        Ok(())
    })
    .await?
}

pub(super) async fn mount(path: &Path, resource: &Resource, stop: CancellationToken) -> Result<()> {
    let mut command = Command::new("/sbin/mount");
    command
        .args(["-F", "-t", FILESYSTEM_TYPE])
        .arg(&resource.url)
        .arg(path)
        .env("LC_ALL", "C");
    command::run(command, Some(stop)).await?.success("mount")
}

pub(super) async fn unmount_owned(path: &Path, resource: &Resource) -> Result<()> {
    let timeout = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
    let mut delay = std::time::Duration::from_millis(100);
    // FSKit can keep the volume busy briefly after the publisher releases its
    // last vnode. Recheck the exact resource and nested mounts on each attempt.
    while is_owned_mount(path, FILESYSTEM_TYPE, &resource.url).await? {
        let mut command = Command::new("/sbin/umount");
        command.arg(path).env("LC_ALL", "C");
        let output = command::run(command, None).await?;
        let now = tokio::time::Instant::now();
        if output.resource_busy() && now < timeout {
            tokio::time::sleep_until((now + delay).min(timeout)).await;
            delay = (delay * 2).min(std::time::Duration::from_secs(1));
            continue;
        }
        let result = output.success("unmount");
        let gone = match is_owned_mount(path, FILESYSTEM_TYPE, &resource.url).await {
            Ok(false) => Ok(()),
            Ok(true) => Err(Error::Invalid("owned OS mount remains after unmount")),
            Err(error) => Err(error.into()),
        };
        return Error::combine(result, gone);
    }
    // MountHost.close still awaits the native Detach/exit proof.
    Ok(())
}
