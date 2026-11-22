use super::{command, transport::Resource};
use crate::{Error, Result};
use std::{
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
};
use tokio::process::Command;
use tokio_util::sync::CancellationToken;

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

// All strings here are private because an OS mount source can contain secrets.
struct Entry<'a> {
    source: &'a str,
    path: &'a Path,
    kind: &'a str,
}

fn entries(table: &str) -> Result<Vec<Entry<'_>>> {
    table
        .lines()
        .map(|line| {
            let (location, options) = line
                .rsplit_once(" (")
                .ok_or(Error::Invalid("unrecognized OS mount table"))?;
            let options = options
                .strip_suffix(')')
                .ok_or(Error::Invalid("unrecognized OS mount table"))?;
            let (source, path) = location
                .split_once(" on ")
                .ok_or(Error::Invalid("unrecognized OS mount table"))?;
            let kind = options.split(',').next().unwrap_or_default();
            if source.is_empty() || !Path::new(path).is_absolute() || kind.is_empty() {
                return Err(Error::Invalid("unrecognized OS mount table"));
            }
            Ok(Entry {
                source,
                path: Path::new(path),
                kind,
            })
        })
        .collect()
}

async fn table() -> Result<String> {
    let mut command = Command::new("/sbin/mount");
    command.env("LC_ALL", "C");
    let output = command::run(command, None).await?;
    output.success("mount-table")?;
    String::from_utf8(output.stdout).map_err(|_| Error::Invalid("OS mount table is not UTF-8"))
}

pub(super) async fn require_unmounted(path: &Path) -> Result<()> {
    if entries(&table().await?)?
        .iter()
        .any(|entry| entry.path.starts_with(path))
    {
        return Err(Error::Invalid(
            "mount directory already contains an OS mount",
        ));
    }
    Ok(())
}

fn owned(table: &str, path: &Path, resource: &Resource) -> Result<bool> {
    let entries = entries(table)?;
    let mut found = false;
    for entry in entries {
        if entry.path == path {
            if found || entry.source != resource.url || entry.kind != "weftfs" {
                return Err(Error::Invalid(
                    "mount directory belongs to another OS mount",
                ));
            }
            found = true;
        } else if entry.path.starts_with(path) {
            return Err(Error::Invalid("mount directory contains another OS mount"));
        }
    }
    Ok(found)
}

pub(super) async fn require_owned(path: &Path, resource: &Resource) -> Result<()> {
    if !owned(&table().await?, path, resource)? {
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
                != "weftfs"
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
        .args(["-F", "-t", "weftfs"])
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
    while owned(&table().await?, path, resource)? {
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
        let gone = table()
            .await
            .and_then(|table| match owned(&table, path, resource) {
                Ok(false) => Ok(()),
                Ok(true) => Err(Error::Invalid("owned OS mount remains after unmount")),
                Err(error) => Err(error),
            });
        return Error::combine(result, gone);
    }
    // MountHost.close still awaits the native Detach/exit proof.
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn table_identity_requires_exact_resource_path_and_type() {
        let resource = Resource {
            url: "weftfs://127.0.0.1:1234/?mount=domain&token=private".into(),
            address: "127.0.0.1:1234".parse().unwrap(),
            token: "private".into(),
        };
        let path = Path::new("/Volumes/Trove Library");
        let table = format!("{} on {} (weftfs, local)\n", resource.url, path.display());
        assert!(owned(&table, path, &resource).unwrap());
        assert!(!owned("/dev/disk3s1 on / (apfs, local)\n", path, &resource).unwrap());
        assert!(owned(&table.replace("private", "other"), path, &resource).is_err());
        assert!(owned(&table.replace("(weftfs", "(apfs"), path, &resource).is_err());
        assert!(owned(&(table.clone() + &table), path, &resource).is_err());
        assert!(!owned(&table, Path::new("/Volumes/Other Library"), &resource).unwrap());
        assert!(
            !owned(
                &table.replace("/Volumes/Trove Library", "/Volumes/Other Library"),
                path,
                &resource
            )
            .unwrap()
        );
        assert!(
            owned(
                &(table.clone() + "/dev/disk4 on /Volumes/Trove Library sibling (apfs, local)\n"),
                path,
                &resource
            )
            .unwrap()
        );
        assert!(
            owned(
                "/dev/disk4 on /Volumes/Trove Library/nested (apfs, local)\n",
                path,
                &resource
            )
            .is_err()
        );
        assert!(
            owned(
                &(table + "/dev/disk4 on /Volumes/Trove Library/nested (apfs, local)\n"),
                path,
                &resource
            )
            .is_err()
        );
    }
}
