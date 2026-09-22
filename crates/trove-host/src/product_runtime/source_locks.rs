//! The process entry takes inherited descriptors before creating Tokio. Async
//! operations receive owned Files, never raw numbers to reopen or reconstruct.
use super::{Request, generation::Binding, offline};
use crate::{Error, Result};
use filedescriptor::FileDescriptor;
use nix::fcntl::{FcntlArg, FdFlag, OFlag, fcntl};
use std::{
    fs::{self, File},
    os::unix::fs::MetadataExt,
};

/// Called only by the process boundary before Tokio or any threads start.
/// Each source FD is transferred exactly once; the request/writer FD owners
/// remain with the entrypoint. No descriptor is explicitly unlocked.
pub fn inherit(request: &Request, request_fd: i32) -> Result<Vec<File>> {
    request.validate_descriptors()?;
    if request_fd < 3
        || request.writer_lock_fd == Some(request_fd)
        || request
            .source_lock_fds
            .iter()
            .any(|source| source.fd == request_fd)
    {
        return Err(Error::Invalid("request and lock descriptors must differ"));
    }
    // Take the entire distinct set before validation so partial failure closes
    // every transferred source descriptor, without touching the request/writer.
    let inherited: Vec<_> = request
        .source_lock_fds
        .iter()
        .map(|source| FileDescriptor::new(source.fd))
        .collect();
    inherited
        .into_iter()
        .map(|descriptor| {
            let flags = fcntl(&descriptor, FcntlArg::F_GETFD)
                .map_err(|_| Error::Invalid("source descriptor unavailable"))?;
            if FdFlag::from_bits_truncate(flags).contains(FdFlag::FD_CLOEXEC) {
                return Err(Error::Invalid("source descriptor was not inherited"));
            }
            fcntl(&descriptor, FcntlArg::F_SETFD(FdFlag::FD_CLOEXEC))
                .map_err(|_| Error::Invalid("source close-on-exec failed"))?;
            // as_file duplicates the same OFD; dropping the temporary owner closes
            // its original FD exactly once and cannot release this duplicate's flock.
            let file = descriptor
                .as_file()
                .map_err(|_| Error::Invalid("source descriptor duplication failed"))?;
            read_only(&file)?;
            Ok(file)
        })
        .collect()
}

fn read_only(file: &File) -> Result<()> {
    let flags = fcntl(file, FcntlArg::F_GETFL)
        .map_err(|_| Error::Invalid("source descriptor flags unavailable"))?;
    let flags = OFlag::from_bits_truncate(flags);
    if (flags & OFlag::O_ACCMODE) != OFlag::O_RDONLY || !file.metadata()?.is_file() {
        return Err(Error::Invalid(
            "source gate must be an existing read-only regular file",
        ));
    }
    Ok(())
}

pub(super) fn validate(binding: &Binding, files: &[File]) -> Result<()> {
    if binding.source_gates.len() != files.len() {
        return Err(Error::Invalid("owned source descriptors required"));
    }
    for (gate, file) in binding.source_gates.iter().zip(files) {
        read_only(file)?;
        let probe = offline::regular(&gate.path)?;
        let actual = file.metadata()?;
        let expected = probe.metadata()?;
        let path = fs::symlink_metadata(&gate.path)?;
        let identity = (gate.device, gate.inode);
        if !path.is_file()
            || identity != (path.dev(), path.ino())
            || identity != (expected.dev(), expected.ino())
            || identity != (actual.dev(), actual.ino())
        {
            return Err(Error::Invalid("source gate inode changed"));
        }
        // A shared probe must also be blocked: a merely shared source lock
        // is not inherited exclusive authority and must never be upgraded here.
        match probe.try_lock_shared() {
            Err(fs::TryLockError::WouldBlock) => {}
            Err(fs::TryLockError::Error(error)) => return Err(error.into()),
            Ok(()) => return Err(Error::Invalid("source gate was not inherited locked")),
        }
        file.try_lock()
            .map_err(|_| Error::Invalid("source gate belongs to another description"))?;
    }
    Ok(())
}
