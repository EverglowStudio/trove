//! Private process/evidence support for the production daemon View contract.
use futures::FutureExt;
use serde_json::{Value, json};
use std::{
    fs::{self, OpenOptions},
    future::Future,
    io::Write,
    os::unix::fs::OpenOptionsExt,
    panic::AssertUnwindSafe,
    path::{Path, PathBuf},
    process::{Child, ExitStatus, Output, Stdio},
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::process::Command;
use trove_host::{Error, Result};

pub const WAIT: Duration = Duration::from_secs(90);

pub fn check(condition: bool, message: &'static str) -> Result<()> {
    if condition {
        Ok(())
    } else {
        Err(Error::Invalid(message))
    }
}

pub async fn guarded<T>(work: impl Future<Output = Result<T>>) -> Result<T> {
    AssertUnwindSafe(work)
        .catch_unwind()
        .await
        .map_err(|_| Error::Invalid("contract phase panicked; normal cleanup still required"))?
}

pub fn record(run: &Path, phase: &str, value: Value) -> Result<()> {
    let bytes = serde_json::to_vec_pretty(&json!({
        "phase": phase,
        "unix_ms": SystemTime::now().duration_since(UNIX_EPOCH)
            .map_err(|_| Error::Invalid("system clock precedes Unix epoch"))?.as_millis(),
        "result": value,
    }))
    .map_err(|_| Error::Invalid("contract evidence encoding failed"))?;
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(run.join(format!("{phase}.json")))?;
    file.write_all(&bytes)?;
    file.sync_all()?;
    Ok(())
}

fn json_record(bytes: &[u8]) -> Result<Value> {
    serde_json::from_slice(bytes).map_err(|_| Error::Invalid("invalid daemon startup JSON"))
}

pub struct Daemon {
    child: Child,
    pid: u32,
    phase: &'static str,
    run: PathBuf,
    stdout: PathBuf,
    stderr: PathBuf,
    exit: Option<ExitStatus>,
}

impl Daemon {
    pub async fn spawn(command: Command, run: &Path, phase: &'static str) -> Result<Self> {
        let stdout = run.join(format!("{phase}.stdout"));
        let stderr = run.join(format!("{phase}.stderr"));
        let output = |path: &Path| {
            OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .open(path)
        };
        // Files avoid pipe backpressure and survive an incomplete normal close.
        let child = command
            .into_std()
            .stdin(Stdio::null())
            .stdout(output(&stdout)?)
            .stderr(output(&stderr)?)
            .spawn()?;
        let pid = child.id();
        let mut daemon = Self {
            child,
            pid,
            phase,
            run: run.into(),
            stdout,
            stderr,
            exit: None,
        };
        eprintln!("[daemon-views] {phase}: pid={pid}, run={}", run.display());
        if let Err(error) = record(run, &format!("{phase}-spawn"), json!({"pid":pid})) {
            let cleanup = daemon.stop("-TERM").await.map(|_| ());
            return Error::combine(Err(error), cleanup);
        }
        Ok(daemon)
    }

    pub async fn ready(&mut self) -> Result<Value> {
        tokio::time::timeout(WAIT, async {
            loop {
                let bytes = fs::read(&self.stdout)?;
                check(
                    bytes.len() <= 16 * 1024,
                    "startup output exceeded its bound",
                )?;
                if let Some(end) = bytes.iter().position(|byte| *byte == b'\n') {
                    check(
                        self.child.try_wait()?.is_none(),
                        "daemon exited immediately after startup",
                    )?;
                    return json_record(&bytes[..end]);
                }
                check(
                    self.child.try_wait()?.is_none(),
                    "daemon exited before startup; private stderr retained in run directory",
                )?;
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .map_err(|_| Error::Invalid("daemon startup deadline; normal close required"))?
    }

    pub async fn wait(&mut self) -> Result<Output> {
        let status = tokio::time::timeout(WAIT, async {
            loop {
                if self.child.try_wait()?.is_some() {
                    // try_wait reaps; wait returns the cached status of this child.
                    return self.child.wait();
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .map_err(|_| {
            Error::Invalid("daemon exit deadline; process and run directory retained")
        })??;
        self.exit = Some(status);
        Ok(Output {
            status,
            stdout: fs::read(&self.stdout)?,
            stderr: fs::read(&self.stderr)?,
        })
    }

    pub async fn stop(&mut self, signal: &'static str) -> Result<Output> {
        let sent = async {
            if self.child.try_wait()?.is_none() {
                let status = Command::new("/bin/kill")
                    .arg(signal)
                    .arg(self.pid.to_string())
                    .stdin(Stdio::null())
                    .stdout(Stdio::null())
                    .stderr(Stdio::null())
                    .status()
                    .await?;
                check(
                    status.success() || self.child.try_wait()?.is_some(),
                    "normal daemon signal failed",
                )?;
            }
            Ok(())
        }
        .await;
        // A signal failure must not bypass the actual wait/reap attempt.
        let waited = self.wait().await;
        let evidence = match self.exit {
            Some(status) => record(
                &self.run,
                &format!("{}-exit", self.phase),
                json!({"pid":self.pid,"signal":signal,"signal_ok":sent.is_ok(),
                    "waited":true,"output_read":waited.is_ok(),"success":status.success(),"code":status.code()}),
            ),
            None => {
                eprintln!(
                    "[daemon-views] HELD: pid={}, run={}; finish normal shutdown before central cleanup",
                    self.pid,
                    self.run.display(),
                );
                record(
                    &self.run,
                    &format!("{}-held", self.phase),
                    json!({"pid":self.pid,"mount_path":self.run.join("mount"),
                        "signal":signal,"signal_ok":sent.is_ok(),"waited":false,
                        "action":"preserve this run and process; finish normal unmount and wait"}),
                )
            }
        };
        Error::combine(Error::combine(waited, sent), evidence)
    }
}

pub fn successful_exit(output: &Output, startup: Option<&Value>) -> Result<()> {
    check(
        output.status.success(),
        "daemon normal close failed; private stderr retained",
    )?;
    if let Some(startup) = startup {
        check(
            json_record(&output.stdout)? == *startup,
            "stdout must contain exactly the original startup record",
        )?;
    }
    Ok(())
}

pub async fn unmounted(run: &Path, path: &Path, phase: &str) -> Result<()> {
    // Reading the mount table does not issue I/O into a potentially stuck mount.
    // Resource URLs can contain credentials; never print or persist this output.
    let result = async {
        let output = Command::new("/sbin/mount")
            .env("LC_ALL", "C")
            .output()
            .await?;
        check(output.status.success(), "mount table inspection failed")?;
        let table = std::str::from_utf8(&output.stdout)
            .map_err(|_| Error::Invalid("mount table is not UTF-8"))?;
        let marker = format!(" on {} (", path.display());
        check(
            !table.lines().any(|line| line.contains(&marker)),
            "owned mount is still active; retain its run directory",
        )?;
        check(
            fs::read_dir(path)?.next().is_none(),
            "unmounted directory is not empty",
        )
    }
    .await;
    let evidence = record(
        run,
        &format!("{phase}-unmount"),
        json!({"mount_path":path,"unmounted":result.is_ok(),
            "action":if result.is_ok() { "retain for central cleanup" } else { "preserve exact mount and run directory" }}),
    );
    Error::combine(result, evidence)
}
