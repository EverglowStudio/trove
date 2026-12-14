use super::{command, transport::Resource};
use crate::{Error, Result};
use std::{
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
    time::Duration,
};
use tokio::process::Command;
use tokio_util::sync::CancellationToken;
use weft_file_host::mount::is_owned_mount;

const FILESYSTEM_TYPE: &str = "weftfs";
const ORDINARY_UNMOUNT_TIMEOUT: Duration = Duration::from_secs(5);
const ORDINARY_UNMOUNT_INITIAL_DELAY: Duration = Duration::from_millis(100);
const ORDINARY_UNMOUNT_MAX_DELAY: Duration = Duration::from_secs(1);
const DRAIN_UNMOUNT_RETRY_INTERVAL: Duration = Duration::from_secs(1);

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

/// Outcome of the initial ordinary owned unmount window.
pub(super) struct UnmountOutcome {
    pub(super) result: Result<()>,
    /// True only when ordinary `/sbin/umount` remained `Resource busy` past its
    /// initial retry window and the exact owned mount is still present.
    pub(super) still_busy_owned: bool,
}

trait UnmountDriver {
    async fn is_owned(&mut self) -> Result<bool>;
    async fn run_ordinary(&mut self, stop: Option<CancellationToken>) -> Result<command::Output>;
    fn now(&mut self) -> Duration;
    async fn sleep_until(&mut self, deadline: Duration);
}

struct SystemUnmount<'a> {
    path: &'a Path,
    resource: &'a Resource,
    started: tokio::time::Instant,
}

impl<'a> SystemUnmount<'a> {
    fn new(path: &'a Path, resource: &'a Resource) -> Self {
        Self {
            path,
            resource,
            started: tokio::time::Instant::now(),
        }
    }
}

impl UnmountDriver for SystemUnmount<'_> {
    async fn is_owned(&mut self) -> Result<bool> {
        Ok(is_owned_mount(self.path, FILESYSTEM_TYPE, &self.resource.url).await?)
    }

    async fn run_ordinary(&mut self, stop: Option<CancellationToken>) -> Result<command::Output> {
        command::run(build_ordinary_unmount_command(self.path), stop).await
    }

    fn now(&mut self) -> Duration {
        self.started.elapsed()
    }

    async fn sleep_until(&mut self, deadline: Duration) {
        tokio::time::sleep_until(self.started + deadline).await;
    }
}

fn build_ordinary_unmount_command(path: &Path) -> Command {
    let mut command = Command::new("/sbin/umount");
    command.arg(path).env("LC_ALL", "C");
    command
}

#[cfg_attr(not(test), allow(dead_code))]
pub(super) async fn unmount_owned(path: &Path, resource: &Resource) -> Result<()> {
    unmount_owned_outcome(path, resource).await.result
}

pub(super) async fn unmount_owned_outcome(path: &Path, resource: &Resource) -> UnmountOutcome {
    let mut driver = SystemUnmount::new(path, resource);
    unmount_with_driver(&mut driver).await
}

/// Continue non-destructive ordinary `/sbin/umount` retries while native close
/// awaits `Detach`, rechecking exact ownership before each attempt.
pub(super) async fn retry_ordinary_unmount_until_stopped(
    path: &Path,
    resource: &Resource,
    stop: CancellationToken,
) {
    let mut driver = SystemUnmount::new(path, resource);
    retry_ordinary_unmount_with_driver(&mut driver, stop).await;
}

async fn check_ownership(
    driver: &mut impl UnmountDriver,
    stage: &'static str,
    attempt: u64,
) -> Result<bool> {
    let started = driver.now();
    let result = driver.is_owned().await;
    let outcome = match &result {
        Ok(true) => "owned",
        Ok(false) => "absent",
        Err(_) => "unknown",
    };
    let now = driver.now();
    tracing::info!(target: "trove::mount", operation = "unmount_ownership", stage, attempt,
        outcome, error = result.as_ref().err().map(super::observation::error_kind),
        elapsed_ms = now.as_millis(), check_ms = now.saturating_sub(started).as_millis());
    result
}

async fn run_ordinary(
    driver: &mut impl UnmountDriver,
    stop: Option<CancellationToken>,
    attempt: u64,
) -> Result<command::Output> {
    let stage = if stop.is_some() { "drain" } else { "initial" };
    let started = driver.now();
    let result = driver.run_ordinary(stop).await;
    let now = driver.now();
    let outcome = match &result {
        Ok(output) if output.resource_busy() => "busy",
        Ok(output) => match output.success("unmount") {
            Ok(()) => "ok",
            Err(Error::MountCancelled) => "cancelled",
            Err(_) => "failed",
        },
        Err(error) => super::observation::error_kind(error),
    };
    tracing::info!(target: "trove::mount", operation = "ordinary_unmount", stage, attempt, outcome,
        exit_code = result.as_ref().ok().and_then(|output| output.status.code()),
        elapsed_ms = now.as_millis(), command_ms = now.saturating_sub(started).as_millis());
    result
}

async fn unmount_with_driver(driver: &mut impl UnmountDriver) -> UnmountOutcome {
    let timeout = driver.now() + ORDINARY_UNMOUNT_TIMEOUT;
    let mut delay = ORDINARY_UNMOUNT_INITIAL_DELAY;
    let mut attempt = 0;
    // FSKit can keep the volume busy briefly after the publisher releases its
    // last vnode. Recheck the exact resource and nested mounts on each attempt.
    loop {
        attempt += 1;
        match check_ownership(driver, "initial", attempt).await {
            Ok(true) => {}
            Ok(false) => {
                // MountHost.close still awaits the native Detach/exit proof.
                return UnmountOutcome {
                    result: Ok(()),
                    still_busy_owned: false,
                };
            }
            Err(error) => {
                return UnmountOutcome {
                    result: Err(error),
                    still_busy_owned: false,
                };
            }
        }
        let output = match run_ordinary(driver, None, attempt).await {
            Ok(output) => output,
            Err(error) => {
                return UnmountOutcome {
                    result: Err(error),
                    still_busy_owned: false,
                };
            }
        };
        let now = driver.now();
        if output.resource_busy() && now < timeout {
            driver.sleep_until((now + delay).min(timeout)).await;
            delay = (delay * 2).min(ORDINARY_UNMOUNT_MAX_DELAY);
            continue;
        }
        let result = output.success("unmount");
        let owned = check_ownership(driver, "verify", attempt).await;
        let still_busy_owned = output.resource_busy() && matches!(owned, Ok(true));
        let gone = match owned {
            Ok(false) => Ok(()),
            Ok(true) => Err(Error::Invalid("owned OS mount remains after unmount")),
            Err(error) => Err(error),
        };
        return UnmountOutcome {
            result: Error::combine(result, gone),
            still_busy_owned,
        };
    }
}

async fn retry_ordinary_unmount_with_driver(
    driver: &mut impl UnmountDriver,
    stop: CancellationToken,
) {
    let mut attempt = 0;
    while !stop.is_cancelled() {
        let deadline = driver.now() + DRAIN_UNMOUNT_RETRY_INTERVAL;
        let stopped = tokio::select! {
            biased;
            _ = stop.cancelled() => true,
            _ = driver.sleep_until(deadline) => false,
        };
        if stopped || stop.is_cancelled() {
            break;
        }
        attempt += 1;
        match check_ownership(driver, "drain", attempt).await {
            Ok(true) => {}
            Ok(false) | Err(_) => break,
        }
        if stop.is_cancelled() {
            break;
        }
        match run_ordinary(driver, Some(stop.clone()), attempt).await {
            Ok(output) if output.resource_busy() => continue,
            Ok(_) | Err(_) => break,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{collections::VecDeque, ffi::OsStr};
    use tokio::sync::oneshot;

    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    enum DriverEvent {
        CheckOwned,
        RunOrdinary { cancellable: bool },
        Sleep(Duration),
    }

    enum SleepBehavior {
        Advance,
        WaitForever { entered: oneshot::Sender<()> },
    }

    enum RunBehavior {
        Immediate(Result<command::Output>),
        WaitForStop { entered: oneshot::Sender<()> },
    }

    struct FakeUnmountDriver {
        owned: VecDeque<Result<bool>>,
        runs: VecDeque<RunBehavior>,
        sleep_behaviors: VecDeque<SleepBehavior>,
        now: Duration,
        sleeps: Vec<Duration>,
        run_count: usize,
        events: Vec<DriverEvent>,
    }

    impl FakeUnmountDriver {
        fn new(
            owned: impl IntoIterator<Item = Result<bool>>,
            outputs: impl IntoIterator<Item = Result<command::Output>>,
        ) -> Self {
            Self {
                owned: owned.into_iter().collect(),
                runs: outputs.into_iter().map(RunBehavior::Immediate).collect(),
                sleep_behaviors: VecDeque::new(),
                now: Duration::ZERO,
                sleeps: Vec::new(),
                run_count: 0,
                events: Vec::new(),
            }
        }

        fn assert_exhausted(&self) {
            assert!(
                self.owned.is_empty(),
                "unconsumed ownership checks: {}",
                self.owned.len()
            );
            assert!(
                self.runs.is_empty(),
                "unconsumed command runs: {}",
                self.runs.len()
            );
            assert!(
                self.sleep_behaviors.is_empty(),
                "unconsumed sleep behaviors: {}",
                self.sleep_behaviors.len()
            );
        }
    }

    impl UnmountDriver for FakeUnmountDriver {
        async fn is_owned(&mut self) -> Result<bool> {
            self.events.push(DriverEvent::CheckOwned);
            self.owned
                .pop_front()
                .expect("scripted is_owned result missing")
        }

        async fn run_ordinary(
            &mut self,
            stop: Option<CancellationToken>,
        ) -> Result<command::Output> {
            self.run_count += 1;
            self.events.push(DriverEvent::RunOrdinary {
                cancellable: stop.is_some(),
            });
            match self.runs.pop_front().expect("scripted command run missing") {
                RunBehavior::Immediate(result) => result,
                RunBehavior::WaitForStop { entered } => {
                    let stop = stop.expect("cancellable stop token required");
                    let _ = entered.send(());
                    stop.cancelled().await;
                    Ok(command::Output::cancelled())
                }
            }
        }

        fn now(&mut self) -> Duration {
            self.now
        }

        async fn sleep_until(&mut self, deadline: Duration) {
            let delta = deadline.saturating_sub(self.now);
            match self
                .sleep_behaviors
                .pop_front()
                .unwrap_or(SleepBehavior::Advance)
            {
                SleepBehavior::Advance => {
                    self.sleeps.push(delta);
                    self.events.push(DriverEvent::Sleep(delta));
                    self.now = self.now.max(deadline);
                }
                SleepBehavior::WaitForever { entered } => {
                    let _ = entered.send(());
                    std::future::pending::<()>().await;
                }
            }
        }
    }

    fn expected_busy_backoff() -> Vec<Duration> {
        vec![
            Duration::from_millis(100),
            Duration::from_millis(200),
            Duration::from_millis(400),
            Duration::from_millis(800),
            Duration::from_secs(1),
            Duration::from_secs(1),
            Duration::from_secs(1),
            Duration::from_millis(500),
        ]
    }

    fn busy_deadline_attempts() -> usize {
        expected_busy_backoff().len() + 1
    }

    #[tokio::test]
    async fn busy_retry_records_ownership_command_and_elapsed_without_output() {
        use tracing::instrument::WithSubscriber;
        use weft_host_logging::{ACTIVE_FILE, Logging};

        let temp = tempfile::tempdir().unwrap();
        let logging = Logging::open(temp.path(), "info").unwrap();
        let mut busy = command::Output::busy(1);
        busy.stdout = b"private-output".to_vec();
        let mut driver = FakeUnmountDriver::new(
            [Ok(true), Ok(true), Ok(false)],
            [Ok(busy), Ok(command::Output::ok())],
        );
        let outcome = unmount_with_driver(&mut driver)
            .with_subscriber(logging.dispatch())
            .await;
        outcome.result.unwrap();
        logging.close().await.unwrap();
        let output = std::fs::read_to_string(temp.path().join(ACTIVE_FILE)).unwrap();
        assert!(!output.contains("private-output"));
        let events: Vec<_> = output
            .lines()
            .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap()["fields"].clone())
            .collect();
        assert_eq!(events[0]["outcome"], "owned");
        assert_eq!(events[1]["outcome"], "busy");
        assert_eq!(events[1]["exit_code"], 1);
        assert_eq!(events[2]["attempt"], 2);
        assert_eq!(events[2]["outcome"], "owned");
        assert_eq!(events[3]["elapsed_ms"], 100);
        assert_eq!(events[3]["outcome"], "ok");
        assert_eq!(events[4]["stage"], "verify");
        assert_eq!(events[4]["outcome"], "absent");
    }

    #[tokio::test]
    async fn ordinary_unmount_succeeds_immediately_without_retries() {
        let mut driver = FakeUnmountDriver::new([Ok(true), Ok(false)], [Ok(command::Output::ok())]);
        let outcome = unmount_with_driver(&mut driver).await;
        outcome.result.unwrap();
        assert!(!outcome.still_busy_owned);
        driver.assert_exhausted();
        assert_eq!(driver.run_count, 1);
        assert!(driver.sleeps.is_empty());
    }

    #[tokio::test]
    async fn ordinary_unmount_busy_then_clears_within_five_seconds() {
        // Case A: busy twice with exponential backoff, then ordinary umount succeeds.
        let mut driver = FakeUnmountDriver::new(
            [Ok(true), Ok(true), Ok(true), Ok(false)],
            [
                Ok(command::Output::busy(1)),
                Ok(command::Output::busy(1)),
                Ok(command::Output::ok()),
            ],
        );
        let outcome = unmount_with_driver(&mut driver).await;
        outcome.result.unwrap();
        assert!(!outcome.still_busy_owned);
        driver.assert_exhausted();
        assert_eq!(driver.run_count, 3);
        assert_eq!(
            driver.sleeps,
            vec![Duration::from_millis(100), Duration::from_millis(200)]
        );

        // Case B: busy once, then ownership clears before the next attempt.
        let mut driver =
            FakeUnmountDriver::new([Ok(true), Ok(false)], [Ok(command::Output::busy(1))]);
        let outcome = unmount_with_driver(&mut driver).await;
        outcome.result.unwrap();
        assert!(!outcome.still_busy_owned);
        driver.assert_exhausted();
        assert_eq!(driver.run_count, 1);
        assert_eq!(driver.sleeps, vec![Duration::from_millis(100)]);
    }

    #[tokio::test]
    async fn ordinary_unmount_non_busy_error_never_retries() {
        // Non-busy failure while mount remains owned does not retry or mark still_busy_owned.
        let mut driver =
            FakeUnmountDriver::new([Ok(true), Ok(true)], [Ok(command::Output::failed(1))]);
        let outcome = unmount_with_driver(&mut driver).await;
        assert!(!outcome.still_busy_owned);
        let error = outcome.result.unwrap_err();
        driver.assert_exhausted();
        assert_eq!(driver.run_count, 1);
        assert!(driver.sleeps.is_empty());
        assert!(matches!(
            error,
            Error::Cleanup { ref cause, ref cleanup }
                if matches!(cause.as_ref(), Error::MountCommand { operation: "unmount", code: Some(1) })
                    && matches!(cleanup.as_ref(), Error::Invalid("owned OS mount remains after unmount"))
        ));

        // Busy stderr paired with output overflow is non-busy and must not retry.
        let mut driver = FakeUnmountDriver::new(
            [Ok(true), Ok(true)],
            [Ok(command::Output::overflow(1, true))],
        );
        let outcome = unmount_with_driver(&mut driver).await;
        assert!(!outcome.still_busy_owned);
        assert!(outcome.result.is_err());
        driver.assert_exhausted();
        assert_eq!(driver.run_count, 1);
        assert!(driver.sleeps.is_empty());

        // Non-busy failure when mount disappears still preserves the command error.
        let mut driver =
            FakeUnmountDriver::new([Ok(true), Ok(false)], [Ok(command::Output::failed(22))]);
        let outcome = unmount_with_driver(&mut driver).await;
        assert!(!outcome.still_busy_owned);
        let error = outcome.result.unwrap_err();
        driver.assert_exhausted();
        assert!(matches!(
            error,
            Error::MountCommand {
                operation: "unmount",
                code: Some(22)
            }
        ));
    }

    #[tokio::test]
    async fn ordinary_unmount_busy_past_deadline_preserves_errors_and_marks_still_busy_owned() {
        let attempts = busy_deadline_attempts();

        // Still owned after 5s busy window: preserves both errors and flags still_busy_owned.
        let mut owned = vec![Ok(true); attempts];
        owned.push(Ok(true));
        let outputs = vec![Ok(command::Output::busy(1)); attempts];
        let mut driver = FakeUnmountDriver::new(owned, outputs);
        let outcome = unmount_with_driver(&mut driver).await;
        assert!(outcome.still_busy_owned);
        let error = outcome.result.unwrap_err();
        driver.assert_exhausted();
        assert_eq!(driver.sleeps, expected_busy_backoff());
        assert_eq!(driver.now, ORDINARY_UNMOUNT_TIMEOUT);
        assert_eq!(driver.run_count, attempts);
        assert!(matches!(
            error,
            Error::Cleanup { ref cause, ref cleanup }
                if matches!(cause.as_ref(), Error::MountCommand { operation: "unmount", code: Some(1) })
                    && matches!(cleanup.as_ref(), Error::Invalid("owned OS mount remains after unmount"))
        ));

        // Mount disappears after final busy attempt: preserves MountCommand, does NOT flag retry.
        let mut owned = vec![Ok(true); attempts];
        owned.push(Ok(false));
        let outputs = vec![Ok(command::Output::busy(1)); attempts];
        let mut driver = FakeUnmountDriver::new(owned, outputs);
        let outcome = unmount_with_driver(&mut driver).await;
        assert!(!outcome.still_busy_owned);
        let error = outcome.result.unwrap_err();
        driver.assert_exhausted();
        assert!(matches!(
            error,
            Error::MountCommand {
                operation: "unmount",
                code: Some(1)
            }
        ));

        // Ownership lookup fails after final busy attempt: preserves both errors, does NOT flag retry.
        let mut owned = vec![Ok(true); attempts];
        owned.push(Err(Error::Invalid("mount table failed")));
        let outputs = vec![Ok(command::Output::busy(1)); attempts];
        let mut driver = FakeUnmountDriver::new(owned, outputs);
        let outcome = unmount_with_driver(&mut driver).await;
        assert!(!outcome.still_busy_owned);
        let error = outcome.result.unwrap_err();
        driver.assert_exhausted();
        assert!(matches!(
            error,
            Error::Cleanup { ref cause, ref cleanup }
                if matches!(cause.as_ref(), Error::MountCommand { operation: "unmount", code: Some(1) })
                    && matches!(cleanup.as_ref(), Error::Invalid("mount table failed"))
        ));
    }

    #[tokio::test]
    async fn retry_ordinary_unmount_retries_while_busy_then_stops_on_success() {
        let mut driver = FakeUnmountDriver::new(
            [Ok(true), Ok(true), Ok(true)],
            [
                Ok(command::Output::busy(1)),
                Ok(command::Output::busy(1)),
                Ok(command::Output::ok()),
            ],
        );
        retry_ordinary_unmount_with_driver(&mut driver, CancellationToken::new()).await;
        driver.assert_exhausted();
        assert_eq!(driver.run_count, 3);
        assert_eq!(
            driver.sleeps,
            vec![
                DRAIN_UNMOUNT_RETRY_INTERVAL,
                DRAIN_UNMOUNT_RETRY_INTERVAL,
                DRAIN_UNMOUNT_RETRY_INTERVAL,
            ]
        );
        assert_eq!(
            driver.events,
            vec![
                DriverEvent::Sleep(DRAIN_UNMOUNT_RETRY_INTERVAL),
                DriverEvent::CheckOwned,
                DriverEvent::RunOrdinary { cancellable: true },
                DriverEvent::Sleep(DRAIN_UNMOUNT_RETRY_INTERVAL),
                DriverEvent::CheckOwned,
                DriverEvent::RunOrdinary { cancellable: true },
                DriverEvent::Sleep(DRAIN_UNMOUNT_RETRY_INTERVAL),
                DriverEvent::CheckOwned,
                DriverEvent::RunOrdinary { cancellable: true },
            ]
        );
    }

    #[tokio::test]
    async fn retry_ordinary_unmount_stops_immediately_when_ownership_clears() {
        let mut driver =
            FakeUnmountDriver::new([Ok(true), Ok(false)], [Ok(command::Output::busy(1))]);
        retry_ordinary_unmount_with_driver(&mut driver, CancellationToken::new()).await;
        driver.assert_exhausted();
        assert_eq!(driver.run_count, 1);
        assert_eq!(
            driver.events,
            vec![
                DriverEvent::Sleep(DRAIN_UNMOUNT_RETRY_INTERVAL),
                DriverEvent::CheckOwned,
                DriverEvent::RunOrdinary { cancellable: true },
                DriverEvent::Sleep(DRAIN_UNMOUNT_RETRY_INTERVAL),
                DriverEvent::CheckOwned,
            ]
        );
    }

    #[tokio::test]
    async fn retry_ordinary_unmount_stops_without_running_command_on_ownership_error() {
        let mut driver =
            FakeUnmountDriver::new([Err(Error::Invalid("mount table unavailable"))], []);
        retry_ordinary_unmount_with_driver(&mut driver, CancellationToken::new()).await;
        driver.assert_exhausted();
        assert_eq!(driver.run_count, 0);
        assert_eq!(
            driver.events,
            vec![
                DriverEvent::Sleep(DRAIN_UNMOUNT_RETRY_INTERVAL),
                DriverEvent::CheckOwned,
            ]
        );
    }

    #[tokio::test]
    async fn retry_ordinary_unmount_stops_immediately_on_non_busy_error_or_cancellation() {
        // Non-busy exit failure stops immediately after the first attempt.
        let mut driver = FakeUnmountDriver::new([Ok(true)], [Ok(command::Output::failed(13))]);
        retry_ordinary_unmount_with_driver(&mut driver, CancellationToken::new()).await;
        driver.assert_exhausted();
        assert_eq!(driver.run_count, 1);

        // Overflow stops immediately even if stderr contained busy text.
        let mut driver =
            FakeUnmountDriver::new([Ok(true)], [Ok(command::Output::overflow(1, true))]);
        retry_ordinary_unmount_with_driver(&mut driver, CancellationToken::new()).await;
        driver.assert_exhausted();
        assert_eq!(driver.run_count, 1);

        // Cancellation while an ordinary unmount child is in flight stops cleanly.
        let stop = CancellationToken::new();
        let (entered_tx, entered_rx) = oneshot::channel();
        let mut driver = FakeUnmountDriver::new([Ok(true)], []);
        driver.runs.push_back(RunBehavior::WaitForStop {
            entered: entered_tx,
        });
        let retry_stop = stop.clone();
        let task = tokio::spawn(async move {
            retry_ordinary_unmount_with_driver(&mut driver, retry_stop).await;
            driver
        });
        entered_rx.await.unwrap();
        stop.cancel();
        let driver = task.await.unwrap();
        driver.assert_exhausted();
        assert_eq!(driver.run_count, 1);
    }

    #[tokio::test]
    async fn retry_ordinary_unmount_cancels_cleanly_during_sleep_without_running_command() {
        let stop = CancellationToken::new();
        let (entered_tx, entered_rx) = oneshot::channel();
        let mut driver = FakeUnmountDriver::new([], []);
        driver
            .sleep_behaviors
            .push_back(SleepBehavior::WaitForever {
                entered: entered_tx,
            });
        let retry_stop = stop.clone();
        let task = tokio::spawn(async move {
            retry_ordinary_unmount_with_driver(&mut driver, retry_stop).await;
            driver
        });
        entered_rx.await.unwrap();
        stop.cancel();
        let driver = task.await.unwrap();
        driver.assert_exhausted();
        assert_eq!(driver.run_count, 0);
        assert!(driver.events.is_empty());

        // Pre-cancelled token exits immediately without sleeping or checking ownership.
        let pre_cancelled = CancellationToken::new();
        pre_cancelled.cancel();
        let mut driver = FakeUnmountDriver::new([], []);
        retry_ordinary_unmount_with_driver(&mut driver, pre_cancelled).await;
        driver.assert_exhausted();
        assert_eq!(driver.run_count, 0);
        assert!(driver.events.is_empty());
    }

    #[test]
    fn ordinary_unmount_command_never_uses_force_flags_or_diskutil() {
        let path = Path::new("/Users/private-mount-path/Trove Mount");
        let command = build_ordinary_unmount_command(path);
        let std_cmd = command.as_std();
        assert_eq!(std_cmd.get_program(), OsStr::new("/sbin/umount"));
        let args: Vec<&OsStr> = std_cmd.get_args().collect();
        assert_eq!(
            args,
            vec![OsStr::new("/Users/private-mount-path/Trove Mount")]
        );
        assert!(!args.contains(&OsStr::new("-f")));
        assert!(!args.contains(&OsStr::new("force")));
        let envs: Vec<(&OsStr, Option<&OsStr>)> = std_cmd.get_envs().collect();
        assert!(
            envs.contains(&(OsStr::new("LC_ALL"), Some(OsStr::new("C")))),
            "missing LC_ALL=C: {envs:?}"
        );
    }
}
