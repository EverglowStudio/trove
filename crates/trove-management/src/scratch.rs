//! Host-level shared scratch admission and volume space probing.
//!
//! Temporary scratch pressure waits inside a cancellable gate instead of
//! failing ingest jobs with `ResourceExhausted`, while keeping cached reads
//! and cleanup paths unblocked.

use std::{
    fs, io,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

/// Environment variable overriding the host scratch directory.
pub const SCRATCH_DIR_ENV: &str = "TROVE_NAS_SCRATCH_DIR";
/// Environment variable pointing to a deploy-verified visible path sharing the DB volume.
pub const DB_VOLUME_SHARED_PATH_ENV: &str = "TROVE_NAS_DB_VOLUME_SHARED_PATH";
/// Default container mount point for dedicated SSD scratch storage.
pub const DEFAULT_CONTAINER_SCRATCH_DIR: &str = "/scratch";

/// Post-write available headroom required on the scratch volume (32 GiB).
pub const DEFAULT_MIN_HEADROOM_BYTES: u64 = 32 * 1024 * 1024 * 1024;
/// Maximum shared active + uncommitted scratch usage across the host (16 GiB).
pub const DEFAULT_MAX_SHARED_USAGE_BYTES: u64 = 16 * 1024 * 1024 * 1024;
/// Safety margin subtracted alongside host-tracked reservations (256 MiB).
pub const DEFAULT_SAFETY_MARGIN_BYTES: u64 = 256 * 1024 * 1024;
/// Default per-job uncommitted scratch commitment when a job's file cap is larger (2 GiB).
pub const DEFAULT_RESERVATION_BYTES: u64 = 2 * 1024 * 1024 * 1024;
/// Periodic recheck interval while waiting for external disk cleanup.
pub const DEFAULT_RECHECK_INTERVAL: Duration = Duration::from_millis(500);

const MAX_WALK_DEPTH: usize = 8;
const MAX_WALK_ENTRIES: usize = 65_536;

/// Resolved scratch directory and whether a missing leaf may fall back to its parent for `statvfs`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScratchLocation {
    path: PathBuf,
    allow_parent_fallback: bool,
}

impl ScratchLocation {
    /// Require the exact directory to exist as a real non-symlink directory.
    pub fn explicit(path: PathBuf) -> Self {
        Self {
            path,
            allow_parent_fallback: false,
        }
    }

    /// Use `path` when present, or fall back to its existing parent volume for `statvfs`
    /// (reporting `used_bytes = 0`) before the first scratch file creates the directory.
    pub fn with_parent_fallback(path: PathBuf) -> Self {
        Self {
            path,
            allow_parent_fallback: true,
        }
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn probe_space(&self) -> io::Result<VolumeSpace> {
        probe_scratch_dir(&self.path, self.allow_parent_fallback)
    }
}

/// Resolve scratch location from `TROVE_NAS_SCRATCH_DIR`, else `/scratch` if it exists,
/// else `<fallback_parent>/remux-scratch`.
pub fn resolve_scratch_location(fallback_parent: &Path) -> ScratchLocation {
    resolve_scratch_location_with(
        std::env::var_os(SCRATCH_DIR_ENV).map(PathBuf::from),
        Path::new(DEFAULT_CONTAINER_SCRATCH_DIR),
        fallback_parent,
    )
}

fn resolve_scratch_location_with(
    env_override: Option<PathBuf>,
    container_default: &Path,
    fallback_parent: &Path,
) -> ScratchLocation {
    if let Some(path) = env_override
        && !path.as_os_str().is_empty()
    {
        return ScratchLocation::explicit(path);
    }
    if is_real_directory(container_default) {
        return ScratchLocation::explicit(container_default.to_path_buf());
    }
    ScratchLocation::with_parent_fallback(fallback_parent.join("remux-scratch"))
}

/// Read `TROVE_NAS_DB_VOLUME_SHARED_PATH` only when explicitly configured to an absolute path.
pub fn resolve_db_volume_shared_path() -> Option<PathBuf> {
    let raw = std::env::var_os(DB_VOLUME_SHARED_PATH_ENV)?;
    if raw.is_empty() {
        return None;
    }
    let path = PathBuf::from(raw);
    path.is_absolute().then_some(path)
}

/// Probe a deploy-verified visible path sharing the database volume.
/// Returns `None` if the path is relative, missing, a symlink, or unreadable.
pub fn probe_verified_volume(path: &Path) -> Option<(u64, u64)> {
    if !path.is_absolute() {
        return None;
    }
    let meta = fs::symlink_metadata(path).ok()?;
    if meta.file_type().is_symlink() {
        return None;
    }
    statvfs_bytes(path).ok()
}

/// Snapshot of scratch volume headroom and current on-disk scratch directory usage.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct VolumeSpace {
    pub available_bytes: u64,
    pub total_bytes: u64,
    pub used_bytes: u64,
}

/// Injectable scratch volume probe so admission invariants are deterministically testable.
pub trait ScratchVolumeProbe: Send + Sync {
    fn probe(&self) -> io::Result<VolumeSpace>;
}

struct FsScratchVolumeProbe {
    location: ScratchLocation,
}

impl ScratchVolumeProbe for FsScratchVolumeProbe {
    fn probe(&self) -> io::Result<VolumeSpace> {
        self.location.probe_space()
    }
}

/// Configurable thresholds for host-level shared scratch admission.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScratchPolicy {
    pub min_headroom_bytes: u64,
    pub max_shared_usage_bytes: u64,
    pub safety_margin_bytes: u64,
    pub default_reservation_bytes: u64,
    pub recheck_interval: Duration,
}

impl Default for ScratchPolicy {
    fn default() -> Self {
        Self {
            min_headroom_bytes: DEFAULT_MIN_HEADROOM_BYTES,
            max_shared_usage_bytes: DEFAULT_MAX_SHARED_USAGE_BYTES,
            safety_margin_bytes: DEFAULT_SAFETY_MARGIN_BYTES,
            default_reservation_bytes: DEFAULT_RESERVATION_BYTES,
            recheck_interval: DEFAULT_RECHECK_INTERVAL,
        }
    }
}

#[derive(Debug)]
pub enum ScratchWaitError {
    Cancelled,
    Closed,
    ExceedsBudget,
    Io(io::Error),
    Worker(tokio::task::JoinError),
}

#[derive(Default)]
struct State {
    reserved_bytes: u64,
    active_reservations: usize,
}

/// Host-wide shared scratch admission controller with RAII reservations and
/// a cancellable wait-and-resume gate.
pub struct ScratchAdmission {
    probe: Arc<dyn ScratchVolumeProbe>,
    policy: ScratchPolicy,
    state: Mutex<State>,
    notify: Notify,
}

impl ScratchAdmission {
    pub fn new(location: ScratchLocation, policy: ScratchPolicy) -> Arc<Self> {
        Self::with_probe(Arc::new(FsScratchVolumeProbe { location }), policy)
    }

    pub fn with_probe(probe: Arc<dyn ScratchVolumeProbe>, policy: ScratchPolicy) -> Arc<Self> {
        Arc::new(Self {
            probe,
            policy,
            state: Mutex::new(State::default()),
            notify: Notify::new(),
        })
    }

    pub fn policy(&self) -> &ScratchPolicy {
        &self.policy
    }

    /// Compute the bounded uncommitted scratch reservation for one ingest submission.
    pub fn reservation_for_request(&self, request: &weft_ingest::jobs::SubmitJob) -> u64 {
        let cap = self
            .policy
            .default_reservation_bytes
            .min(self.policy.max_shared_usage_bytes);
        let hint = request
            .expected_root
            .as_ref()
            .and_then(|root| root.size)
            .unwrap_or(request.max_file_bytes);
        if hint == 0 {
            cap
        } else {
            hint.min(cap)
        }
    }

    /// Current sum of active host-tracked uncommitted scratch reservations.
    pub fn reserved_bytes(&self) -> u64 {
        self.state.lock().expect("scratch admission").reserved_bytes
    }

    /// Current count of active host-tracked scratch reservations.
    pub fn active_reservations(&self) -> usize {
        self.state
            .lock()
            .expect("scratch admission")
            .active_reservations
    }

    /// Probe underlying volume headroom and on-disk scratch usage.
    pub fn probe_space(&self) -> io::Result<VolumeSpace> {
        self.probe.probe()
    }

    /// Wake waiting acquirers after external disk cleanup or cache eviction.
    pub fn notify_space_changed(&self) {
        self.notify.notify_waiters();
    }

    /// Non-blocking check-and-reserve against both host-level scratch invariants.
    /// Returns `Ok(None)` when space is temporarily tight so callers can wait cleanly.
    pub fn try_acquire(
        self: &Arc<Self>,
        requested_bytes: u64,
    ) -> Result<Option<ScratchReservation>, ScratchWaitError> {
        if requested_bytes > self.policy.max_shared_usage_bytes {
            return Err(ScratchWaitError::ExceedsBudget);
        }
        let space = self.probe.probe().map_err(ScratchWaitError::Io)?;
        let mut state = self.state.lock().expect("scratch admission");
        if !self.admits_locked(space, state.reserved_bytes, requested_bytes) {
            return Ok(None);
        }
        state.reserved_bytes = state
            .reserved_bytes
            .checked_add(requested_bytes)
            .ok_or(ScratchWaitError::ExceedsBudget)?;
        state.active_reservations += 1;
        Ok(Some(ScratchReservation {
            admission: Arc::clone(self),
            bytes: requested_bytes,
        }))
    }

    /// Cancellable wait-and-resume gate. Never returns `ResourceExhausted` to
    /// fail ingest files; wakes immediately when active reservations drop,
    /// external cleanup signals, or cancellation/shutdown arrives.
    pub async fn acquire(
        self: &Arc<Self>,
        requested_bytes: u64,
        cancel: &CancellationToken,
        shutdown: &CancellationToken,
    ) -> Result<ScratchReservation, ScratchWaitError> {
        if requested_bytes > self.policy.max_shared_usage_bytes {
            return Err(ScratchWaitError::ExceedsBudget);
        }
        let mut logged_wait = false;
        loop {
            if shutdown.is_cancelled() {
                return Err(ScratchWaitError::Closed);
            }
            if cancel.is_cancelled() {
                return Err(ScratchWaitError::Cancelled);
            }
            // Register notification BEFORE probing so concurrent drops cannot be lost.
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();

            let this = Arc::clone(self);
            let attempt = tokio::task::spawn_blocking(move || this.try_acquire(requested_bytes))
                .await
                .map_err(ScratchWaitError::Worker)??;
            if let Some(reservation) = attempt {
                return Ok(reservation);
            }
            if !logged_wait {
                logged_wait = true;
                tracing::info!(
                    target: "trove::management",
                    requested_bytes,
                    reserved_bytes = self.reserved_bytes(),
                    "scratch admission waiting for headroom"
                );
            }
            tokio::select! {
                biased;
                _ = shutdown.cancelled() => return Err(ScratchWaitError::Closed),
                _ = cancel.cancelled() => return Err(ScratchWaitError::Cancelled),
                _ = &mut notified => {}
                _ = tokio::time::sleep(self.policy.recheck_interval) => {}
            }
        }
    }

    fn admits_locked(&self, space: VolumeSpace, reserved_bytes: u64, requested_bytes: u64) -> bool {
        let available = u128::from(space.available_bytes);
        let used = u128::from(space.used_bytes);
        let reserved = u128::from(reserved_bytes);
        let requested = u128::from(requested_bytes);
        let safety = u128::from(self.policy.safety_margin_bytes);
        let min_headroom = u128::from(self.policy.min_headroom_bytes);
        let max_shared = u128::from(self.policy.max_shared_usage_bytes);

        let headroom_ok = available >= reserved + requested + safety + min_headroom;
        let shared_usage_ok = used + reserved + requested <= max_shared;
        headroom_ok && shared_usage_ok
    }

    fn release(&self, bytes: u64) {
        {
            let mut state = self.state.lock().expect("scratch admission");
            state.reserved_bytes = state.reserved_bytes.saturating_sub(bytes);
            state.active_reservations = state.active_reservations.saturating_sub(1);
        }
        self.notify.notify_waiters();
    }
}

/// RAII reservation held while a download job executes; dropping it releases
/// the uncommitted scratch bytes and immediately wakes waiting jobs.
pub struct ScratchReservation {
    admission: Arc<ScratchAdmission>,
    bytes: u64,
}

impl ScratchReservation {
    pub fn bytes(&self) -> u64 {
        self.bytes
    }
}

impl Drop for ScratchReservation {
    fn drop(&mut self) {
        self.admission.release(self.bytes);
    }
}

fn is_real_directory(path: &Path) -> bool {
    fs::symlink_metadata(path).is_ok_and(|meta| meta.file_type().is_dir())
}

fn statvfs_bytes(path: &Path) -> io::Result<(u64, u64)> {
    let fs = nix::sys::statvfs::statvfs(path).map_err(io::Error::from)?;
    let unit = u128::from(fs.fragment_size());
    let available = u64::try_from(u128::from(fs.blocks_available()) * unit)
        .map_err(|_| io::Error::other("filesystem available byte overflow"))?;
    let total = u64::try_from(u128::from(fs.blocks()) * unit)
        .map_err(|_| io::Error::other("filesystem total byte overflow"))?;
    Ok((available, total))
}

fn probe_scratch_dir(path: &Path, allow_parent_fallback: bool) -> io::Result<VolumeSpace> {
    if !path.is_absolute() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "scratch directory must be absolute",
        ));
    }
    match fs::symlink_metadata(path) {
        Ok(meta) => {
            if !meta.file_type().is_dir() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "scratch path must be a non-symlink directory",
                ));
            }
            let (available_bytes, total_bytes) = statvfs_bytes(path)?;
            let used_bytes = directory_used_bytes(path)?;
            Ok(VolumeSpace {
                available_bytes,
                total_bytes,
                used_bytes,
            })
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound && allow_parent_fallback => {
            let parent = path.parent().ok_or_else(|| {
                io::Error::new(io::ErrorKind::NotFound, "scratch parent missing")
            })?;
            let meta = fs::symlink_metadata(parent)?;
            if !meta.file_type().is_dir() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "scratch parent must be a non-symlink directory",
                ));
            }
            let (available_bytes, total_bytes) = statvfs_bytes(parent)?;
            Ok(VolumeSpace {
                available_bytes,
                total_bytes,
                used_bytes: 0,
            })
        }
        Err(error) => Err(error),
    }
}

fn directory_used_bytes(root: &Path) -> io::Result<u64> {
    let mut stack = vec![(root.to_path_buf(), 0usize)];
    let mut total: u64 = 0;
    let mut visited: usize = 0;
    while let Some((dir, depth)) = stack.pop() {
        let entries = match fs::read_dir(&dir) {
            Ok(entries) => entries,
            Err(error) if error.kind() == io::ErrorKind::NotFound && depth > 0 => continue,
            Err(error) => return Err(error),
        };
        for entry in entries {
            visited += 1;
            if visited > MAX_WALK_ENTRIES {
                return Ok(total);
            }
            let entry = match entry {
                Ok(entry) => entry,
                Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
                Err(error) => return Err(error),
            };
            let path = entry.path();
            let meta = match fs::symlink_metadata(&path) {
                Ok(meta) => meta,
                Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
                Err(error) => return Err(error),
            };
            let file_type = meta.file_type();
            if file_type.is_symlink() {
                continue;
            }
            if file_type.is_file() {
                total = total.saturating_add(meta.len());
            } else if file_type.is_dir() && depth < MAX_WALK_DEPTH {
                stack.push((path, depth + 1));
            }
        }
    }
    Ok(total)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering};

    struct FakeProbe {
        space: Mutex<VolumeSpace>,
    }

    impl FakeProbe {
        fn new(available_bytes: u64, total_bytes: u64, used_bytes: u64) -> Arc<Self> {
            Arc::new(Self {
                space: Mutex::new(VolumeSpace {
                    available_bytes,
                    total_bytes,
                    used_bytes,
                }),
            })
        }

        fn set(&self, available_bytes: u64, used_bytes: u64) {
            let mut guard = self.space.lock().unwrap();
            guard.available_bytes = available_bytes;
            guard.used_bytes = used_bytes;
        }
    }

    impl ScratchVolumeProbe for FakeProbe {
        fn probe(&self) -> io::Result<VolumeSpace> {
            Ok(*self.space.lock().unwrap())
        }
    }

    const GIB: u64 = 1024 * 1024 * 1024;
    const MIB: u64 = 1024 * 1024;

    #[tokio::test]
    async fn low_headroom_waits_and_resumes_immediately_when_space_frees() {
        let probe = FakeProbe::new(33 * GIB, 100 * GIB, 0);
        let policy = ScratchPolicy {
            min_headroom_bytes: 32 * GIB,
            max_shared_usage_bytes: 16 * GIB,
            safety_margin_bytes: 256 * MIB,
            default_reservation_bytes: 2 * GIB,
            // Deliberately long recheck interval to prove wakeup is event-driven, not sleep-driven.
            recheck_interval: Duration::from_secs(60),
        };
        let admission = ScratchAdmission::with_probe(probe.clone(), policy);
        let cancel = CancellationToken::new();
        let shutdown = CancellationToken::new();

        // Requesting 2 GiB with only 33 GiB available leaves 30.75 GiB < 32 GiB headroom.
        assert!(admission.try_acquire(2 * GIB).unwrap().is_none());

        let acquired = Arc::new(AtomicBool::new(false));
        let waiter = {
            let admission = Arc::clone(&admission);
            let cancel = cancel.clone();
            let shutdown = shutdown.clone();
            let acquired = Arc::clone(&acquired);
            tokio::spawn(async move {
                let guard = admission.acquire(2 * GIB, &cancel, &shutdown).await.unwrap();
                acquired.store(true, Ordering::SeqCst);
                guard
            })
        };

        // Yield enough turns to ensure the task is parked on the gate, not yet admitted.
        for _ in 0..8 {
            tokio::task::yield_now().await;
        }
        assert!(!acquired.load(Ordering::SeqCst));

        // Free space externally and notify: waiter must resume immediately.
        probe.set(40 * GIB, 0);
        admission.notify_space_changed();

        let guard = tokio::time::timeout(Duration::from_secs(2), waiter)
            .await
            .expect("waiter must wake immediately")
            .unwrap();
        assert!(acquired.load(Ordering::SeqCst));
        assert_eq!(admission.reserved_bytes(), 2 * GIB);
        drop(guard);
        assert_eq!(admission.reserved_bytes(), 0);
    }

    #[tokio::test]
    async fn shared_usage_cap_16_gib_blocks_until_reservation_releases() {
        let probe = FakeProbe::new(200 * GIB, 500 * GIB, 4 * GIB);
        let policy = ScratchPolicy {
            min_headroom_bytes: 32 * GIB,
            max_shared_usage_bytes: 16 * GIB,
            safety_margin_bytes: 0,
            default_reservation_bytes: 8 * GIB,
            recheck_interval: Duration::from_secs(60),
        };
        let admission = ScratchAdmission::with_probe(probe, policy);
        let cancel = CancellationToken::new();
        let shutdown = CancellationToken::new();

        // 4 GiB on disk + 8 GiB first reservation = 12 GiB <= 16 GiB: admitted.
        let first = admission
            .acquire(8 * GIB, &cancel, &shutdown)
            .await
            .unwrap();
        assert_eq!(admission.reserved_bytes(), 8 * GIB);

        // Second 8 GiB would push shared usage to 4 + 8 + 8 = 20 GiB > 16 GiB: waits.
        assert!(admission.try_acquire(8 * GIB).unwrap().is_none());
        let second_task = {
            let admission = Arc::clone(&admission);
            let cancel = cancel.clone();
            let shutdown = shutdown.clone();
            tokio::spawn(async move { admission.acquire(8 * GIB, &cancel, &shutdown).await })
        };
        for _ in 0..8 {
            tokio::task::yield_now().await;
        }
        assert!(!second_task.is_finished());

        // Dropping the first reservation wakes the second immediately.
        drop(first);
        let second = tokio::time::timeout(Duration::from_secs(2), second_task)
            .await
            .expect("second waiter must resume on drop")
            .unwrap()
            .unwrap();
        assert_eq!(admission.reserved_bytes(), 8 * GIB);
        drop(second);
        assert_eq!(admission.reserved_bytes(), 0);
    }

    #[tokio::test]
    async fn wait_gate_cancels_cleanly_on_cancel_and_shutdown_tokens() {
        let probe = FakeProbe::new(10 * GIB, 100 * GIB, 0);
        let policy = ScratchPolicy {
            min_headroom_bytes: 32 * GIB,
            max_shared_usage_bytes: 16 * GIB,
            safety_margin_bytes: 0,
            default_reservation_bytes: 1 * GIB,
            recheck_interval: Duration::from_secs(60),
        };
        let admission = ScratchAdmission::with_probe(probe, policy);

        let cancel = CancellationToken::new();
        let shutdown = CancellationToken::new();
        let handle = {
            let admission = Arc::clone(&admission);
            let cancel = cancel.clone();
            let shutdown = shutdown.clone();
            tokio::spawn(async move { admission.acquire(1 * GIB, &cancel, &shutdown).await })
        };
        for _ in 0..8 {
            tokio::task::yield_now().await;
        }
        cancel.cancel();
        let outcome = tokio::time::timeout(Duration::from_secs(2), handle)
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(outcome, Err(ScratchWaitError::Cancelled)));

        let cancel2 = CancellationToken::new();
        let shutdown2 = CancellationToken::new();
        let handle2 = {
            let admission = Arc::clone(&admission);
            let cancel = cancel2.clone();
            let shutdown = shutdown2.clone();
            tokio::spawn(async move { admission.acquire(1 * GIB, &cancel, &shutdown).await })
        };
        for _ in 0..8 {
            tokio::task::yield_now().await;
        }
        shutdown2.cancel();
        let outcome2 = tokio::time::timeout(Duration::from_secs(2), handle2)
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(outcome2, Err(ScratchWaitError::Closed)));
    }

    #[test]
    fn scratch_resolution_prefers_env_then_container_then_fallback_and_walks_usage() {
        let root = tempfile::tempdir().unwrap();
        let env_dir = root.path().join("env-scratch");
        let container_dir = root.path().join("container-scratch");
        let fallback_parent = root.path().join("volume");
        fs::create_dir_all(&fallback_parent).unwrap();

        // Missing container default -> falls back to <parent>/remux-scratch with parent statvfs.
        let fallback = resolve_scratch_location_with(None, &container_dir, &fallback_parent);
        assert_eq!(fallback.path(), fallback_parent.join("remux-scratch"));
        let space = fallback.probe_space().unwrap();
        assert!(space.total_bytes > 0);
        assert_eq!(space.used_bytes, 0);

        // Existing container default -> selected explicitly.
        fs::create_dir_all(&container_dir).unwrap();
        let nested = container_dir.join("nested");
        fs::create_dir_all(&nested).unwrap();
        fs::write(nested.join("part.bin"), vec![0u8; 4096]).unwrap();
        let container = resolve_scratch_location_with(None, &container_dir, &fallback_parent);
        assert_eq!(container.path(), container_dir);
        let container_space = container.probe_space().unwrap();
        assert_eq!(container_space.used_bytes, 4096);

        // Explicit env override takes precedence even when container default exists.
        let missing_env = resolve_scratch_location_with(
            Some(env_dir.clone()),
            &container_dir,
            &fallback_parent,
        );
        assert_eq!(missing_env.path(), env_dir);
        assert!(
            missing_env.probe_space().is_err(),
            "missing explicit scratch dir must not silently fall back to parent"
        );
        fs::create_dir_all(&env_dir).unwrap();
        assert_eq!(missing_env.probe_space().unwrap().used_bytes, 0);
    }
}
