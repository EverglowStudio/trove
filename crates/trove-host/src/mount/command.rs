//! Owned, bounded child supervision. Output can contain a resource credential;
//! it stays private and is never used in an error, log or Debug representation.
use crate::{Error, Result};
use std::process::{ExitStatus, Stdio};
use tokio::{
    io::{AsyncRead, AsyncReadExt},
    process::Command,
};
use tokio_util::sync::CancellationToken;

const OUTPUT_LIMIT: usize = 1024 * 1024;

#[derive(Clone)]
pub(super) struct Output {
    pub(super) status: ExitStatus,
    #[cfg(test)]
    pub(super) stdout: Vec<u8>,
    busy: bool,
    overflow: bool,
    cancelled: bool,
}

impl Output {
    #[cfg(test)]
    pub(super) fn ok() -> Self {
        Self::from_code(0, false, false, false)
    }

    #[cfg(test)]
    pub(super) fn busy(code: i32) -> Self {
        Self::from_code(code, true, false, false)
    }

    #[cfg(test)]
    pub(super) fn failed(code: i32) -> Self {
        Self::from_code(code, false, false, false)
    }

    #[cfg(test)]
    pub(super) fn overflow(code: i32, busy: bool) -> Self {
        Self::from_code(code, busy, true, false)
    }

    #[cfg(test)]
    pub(super) fn cancelled() -> Self {
        Self::from_code(1, false, false, true)
    }

    #[cfg(test)]
    fn from_code(code: i32, busy: bool, overflow: bool, cancelled: bool) -> Self {
        use std::os::unix::process::ExitStatusExt;
        debug_assert!((0..=255).contains(&code));
        Self {
            status: ExitStatus::from_raw(code << 8),
            stdout: Vec::new(),
            busy,
            overflow,
            cancelled,
        }
    }

    pub(super) fn resource_busy(&self) -> bool {
        self.busy && !self.status.success() && !self.cancelled && !self.overflow
    }

    pub(super) fn success(&self, operation: &'static str) -> Result<()> {
        if self.cancelled {
            Err(Error::MountCancelled)
        } else if !self.status.success() {
            Err(Error::MountCommand {
                operation,
                code: self.status.code(),
            })
        } else if self.overflow {
            Err(Error::Invalid("mount command output exceeds its bound"))
        } else {
            Ok(())
        }
    }
}

pub(super) fn run(
    mut command: Command,
    stop: Option<CancellationToken>,
) -> weft_core::task::Owned<Result<Output>> {
    let task = tokio::spawn(async move {
        if stop.as_ref().is_some_and(CancellationToken::is_cancelled) {
            return Err(Error::MountCancelled);
        }
        let mut child = command
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(false)
            .spawn()?;
        let stdout = child.stdout.take().expect("piped child stdout");
        let stderr = child.stderr.take().expect("piped child stderr");
        let wait = async {
            let mut cancelled = false;
            let mut kill = Ok(());
            if let Some(stop) = stop {
                tokio::select! {
                    status = child.wait() => return status.map(|status| (status, cancelled)).map_err(Error::from),
                    _ = stop.cancelled() => {
                        cancelled = true;
                        // Only the Child handle we spawned is signalled. No PID
                        // from the extension, mount table or a caller is killed.
                        kill = child.start_kill().map_err(Error::from);
                    },
                }
            }
            let waited = child
                .wait()
                .await
                .map(|status| (status, cancelled))
                .map_err(Error::from);
            Error::combine(waited, kill)
        };
        let (waited, out, err) = tokio::join!(wait, capture(stdout), capture(stderr));
        // Join both pipes and the actual child even after cancellation/read failure.
        let (status, cancelled) = waited?;
        let out = out?;
        let (stderr, err_overflow) = err?;
        // Darwin umount includes the private mount identity in stderr. Keep
        // only the LC_ALL=C errno classification after draining the child.
        let busy = stderr.split(|byte| *byte == b'\n').any(|line| {
            line.strip_suffix(b" -- try 'diskutil unmount'")
                .unwrap_or(line)
                .ends_with(b": Resource busy")
        });
        Ok(Output {
            status,
            #[cfg(test)]
            stdout: out.0,
            busy,
            overflow: out.1 || err_overflow,
            cancelled,
        })
    });
    weft_core::task::Owned::observe(async move { task.await? }, Error::task_lost)
}

async fn capture(mut reader: impl AsyncRead + Unpin) -> Result<(Vec<u8>, bool)> {
    let mut bytes = Vec::new();
    (&mut reader)
        .take(OUTPUT_LIMIT as u64 + 1)
        .read_to_end(&mut bytes)
        .await?;
    let overflow = bytes.len() > OUTPUT_LIMIT;
    if overflow {
        bytes.truncate(OUTPUT_LIMIT);
        // Continue draining so a noisy child cannot block on a full pipe.
        tokio::io::copy(&mut reader, &mut tokio::io::sink()).await?;
    }
    Ok((bytes, overflow))
}
