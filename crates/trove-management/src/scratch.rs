//! Host-level shared scratch admission and volume space probing.
//!
//! Temporary scratch pressure waits inside a cancellable gate instead of
//! failing ingest jobs with `ResourceExhausted`, while keeping cached reads
//! and cleanup paths unblocked.

use std::{
    collections::HashSet,
    fs, io,
    os::unix::fs::MetadataExt,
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
/// Default per-target uncommitted scratch commitment when a job's file cap is larger (2 GiB).
pub const DEFAULT_RESERVATION_BYTES: u64 = 2 * 1024 * 1024 * 1024;
/// Periodic recheck interval while waiting for external disk cleanup.
pub const DEFAULT_RECHECK_INTERVAL: Duration = Duration::from_millis(500);

#[cfg(any(target_os = "linux", test))]
mod anonymous;

type Inodes = HashSet<(u64, u64)>;

const MAX_WALK_DEPTH: usize = 8;
const MAX_WALK_ENTRIES: usize = 65_536;
const MAX_STALE_SAMPLE_RETRIES: usize = 64;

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
    /// (reporting `used_bytes = Some(0)`) before the first scratch file creates the directory.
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
        probe_scratch_dir(&self.path, self.allow_parent_fallback, &mut Inodes::new())
    }

    /// Only a host digest walks process descriptors. Admission already accounts
    /// for in-flight work via reservations and must not rescan procfs on every wait.
    pub(crate) fn usage(&self) -> io::Result<ScratchUsage> {
        let mut seen = Inodes::new();
        let space = probe_scratch_dir(&self.path, self.allow_parent_fallback, &mut seen)?;
        #[cfg(target_os = "linux")]
        let anonymous = anonymous::used_bytes(&self.path, &mut seen).ok();
        #[cfg(not(target_os = "linux"))]
        let anonymous = None;
        Ok(ScratchUsage { space, anonymous })
    }
}

pub(crate) struct ScratchUsage {
    pub space: VolumeSpace,
    pub anonymous: Option<u64>,
}

impl ScratchUsage {
    pub(crate) fn total(&self) -> Option<u64> {
        #[cfg(target_os = "linux")]
        return self.space.used_bytes?.checked_add(self.anonymous?);
        #[cfg(not(target_os = "linux"))]
        self.space.used_bytes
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
    /// Complete on-disk scratch directory usage, or `None` when the bounded walk
    /// hit its entry or depth ceiling (incomplete scan).
    pub used_bytes: Option<u64>,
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
    Paused,
    Closed,
    ExceedsBudget,
    Io(io::Error),
    Worker(tokio::task::JoinError),
}

// Local subscriptions are bounded by one host file pool even across version
// and executor changes. Match the live pool itself, not a capacity value.
#[derive(Clone)]
struct FilePool {
    channel: tokio::sync::watch::Receiver<weft_plugin_host::FileSlotStatus>,
    scope: String,
    per_file: u64,
    limit: u64,
}

impl PartialEq for FilePool {
    fn eq(&self, other: &Self) -> bool {
        self.channel.same_channel(&other.channel)
            && self.scope == other.scope
            && self.per_file == other.per_file
            && self.limit == other.limit
    }
}

#[derive(Clone, PartialEq)]
pub(crate) struct ScratchDemand {
    bytes: u64,
    pool: Option<FilePool>,
}

impl From<u64> for ScratchDemand {
    fn from(bytes: u64) -> Self {
        Self { bytes, pool: None }
    }
}

#[derive(Default)]
struct State {
    // Uncapped totals retain partial replays when the larger guard leaves first.
    pools: Vec<(FilePool, u64)>,
    reserved_bytes: u64,
    active_reservations: usize,
    waiting_acquires: usize,
    /// Monotonically bumped on every reservation commit or release so a disk
    /// probe taken before a concurrent reservation change is never combined
    /// with the post-change ledger total.
    generation: u64,
}

#[derive(PartialEq)]
enum Priority {
    Normal,
    History,
}

#[derive(PartialEq)]
enum ScratchFit {
    Shared,
    FirstJobOnly,
}

// The future owns the registration across retries, even if a blocking probe outlives it.
struct PendingAcquire<'a>(&'a Mutex<State>);

impl<'a> PendingAcquire<'a> {
    fn register(state: &'a Mutex<State>) -> Self {
        state.lock().expect("scratch admission").waiting_acquires += 1;
        Self(state)
    }
}

impl Drop for PendingAcquire<'_> {
    fn drop(&mut self) {
        self.0.lock().expect("scratch admission").waiting_acquires -= 1;
    }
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

    /// Compute the bounded uncommitted scratch reservation for one single-target submission.
    pub fn reservation_for_request(&self, request: &weft_ingest::jobs::SubmitJob) -> u64 {
        self.reservation_for_job(request, None, None, 1)
    }

    /// Compute the bounded uncommitted scratch reservation for one ingest job,
    /// charging proportionally to the job's worst-case concurrent file slots
    /// (`min(remaining_targets, per_provider)`).
    ///
    /// Already-finished / publish-only / cleanup replays with zero remaining
    /// targets reserve `0` bytes and pass through without waiting on scratch.
    pub fn reservation_for_job(
        &self,
        request: &weft_ingest::jobs::SubmitJob,
        snapshot: Option<&weft_ingest::JobRecord>,
        transfer: Option<&weft_ingest::jobs::JobTransfer>,
        per_provider: usize,
    ) -> u64 {
        if let Some(root) = request.expected_root.as_ref()
            && !root.directory
        {
            return self.reservation_for_target(root.size.unwrap_or(request.max_file_bytes));
        }
        let remaining = match (snapshot, transfer) {
            (Some(weft_ingest::JobRecord::Full(job)), Some(transfer))
                if job.root_target.is_some() && transfer.directories_pending == 0 =>
            {
                Some(transfer.files_known.saturating_sub(job.published_files))
            }
            _ => None,
        };
        self.reservation_for_directory(request.max_file_bytes, per_provider, remaining)
    }

    fn reservation_for_target(&self, hint: u64) -> u64 {
        let cap = self
            .policy
            .default_reservation_bytes
            .min(self.policy.max_shared_usage_bytes);
        if hint == 0 { cap } else { hint.min(cap) }
    }

    pub(crate) fn reservation_for_directory(
        &self,
        max_file_bytes: u64,
        per_provider: usize,
        remaining: Option<u64>,
    ) -> u64 {
        let slots = (per_provider.max(1) as u64).min(remaining.unwrap_or(u64::MAX));
        slots
            .saturating_mul(self.reservation_for_target(max_file_bytes))
            .min(self.policy.max_shared_usage_bytes)
    }

    pub(crate) fn subscription_demand(
        &self,
        bytes: u64,
        max_file_bytes: u64,
        host: &weft_plugin_host::Host,
        workspace: &str,
        provider: &str,
        account: Option<&str>,
    ) -> crate::Result<ScratchDemand> {
        let Some(account) = account else {
            return Ok(bytes.into());
        };
        let limit =
            self.reservation_for_directory(max_file_bytes, host.capacity().per_provider(), None);
        if bytes > limit {
            return Ok(bytes.into());
        }
        Ok(ScratchDemand {
            bytes,
            pool: Some(FilePool {
                channel: host.file_slot_status(),
                scope: crate::store::records::provider_hold_key(workspace, provider, account)?,
                per_file: self.reservation_for_target(max_file_bytes),
                limit,
            }),
        })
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
    /// Returns `Ok(None)` when space is temporarily tight, a scan is incomplete,
    /// or concurrent reservations shifted during probing.
    pub fn try_acquire(
        self: &Arc<Self>,
        requested_bytes: u64,
    ) -> Result<Option<ScratchReservation>, ScratchWaitError> {
        self.try_acquire_with_tokens(requested_bytes.into(), Priority::Normal, None, None, None)
    }

    pub(crate) fn try_acquire_history(
        self: &Arc<Self>,
        demand: impl Into<ScratchDemand>,
        shutdown: &CancellationToken,
    ) -> Result<Option<ScratchReservation>, ScratchWaitError> {
        self.try_acquire_with_tokens(demand.into(), Priority::History, None, None, Some(shutdown))
    }

    fn try_acquire_with_tokens(
        self: &Arc<Self>,
        demand: ScratchDemand,
        priority: Priority,
        cancel: Option<&CancellationToken>,
        pause: Option<&CancellationToken>,
        shutdown: Option<&CancellationToken>,
    ) -> Result<Option<ScratchReservation>, ScratchWaitError> {
        let requested_bytes = demand.bytes;
        check_wait_tokens(cancel, pause, shutdown)?;
        if requested_bytes == 0 {
            return Ok(Some(ScratchReservation {
                admission: Arc::clone(self),
                demand,
                fit: ScratchFit::Shared,
            }));
        }
        if requested_bytes > self.policy.max_shared_usage_bytes {
            return Err(ScratchWaitError::ExceedsBudget);
        }
        for _ in 0..MAX_STALE_SAMPLE_RETRIES {
            check_wait_tokens(cancel, pause, shutdown)?;
            let sampled_generation = {
                let state = self.state.lock().expect("scratch admission");
                if priority == Priority::History && state.waiting_acquires != 0 {
                    return Ok(None);
                }
                state.generation
            };
            let space = self.probe.probe().map_err(ScratchWaitError::Io)?;
            check_wait_tokens(cancel, pause, shutdown)?;
            let mut state = self.state.lock().expect("scratch admission");
            check_wait_tokens(cancel, pause, shutdown)?;
            // A waiter can arrive during the probe without changing the reservation ledger.
            if priority == Priority::History && state.waiting_acquires != 0 {
                return Ok(None);
            }
            if state.generation != sampled_generation {
                // Reservation ledger changed while disk probe ran; re-probe so we
                // never combine a stale disk sample with post-release reservations.
                continue;
            }
            let mut extra = requested_bytes;
            let mut total = 0;
            if let Some(pool) = &demand.pool {
                let prior = state
                    .pools
                    .iter()
                    .find(|(p, _)| p == pool)
                    .map_or(0, |(_, n)| *n);
                total = prior
                    .checked_add(requested_bytes)
                    .ok_or(ScratchWaitError::ExceedsBudget)?;
                extra = total.min(pool.limit) - prior.min(pool.limit);
            }
            // Even when no additional slots are needed, require a fresh,
            // complete sample and enforce both volume limits.
            let Some(fit) = self.reservation_fit(space, state.reserved_bytes, extra) else {
                return Ok(None);
            };
            state.reserved_bytes = state
                .reserved_bytes
                .checked_add(extra)
                .ok_or(ScratchWaitError::ExceedsBudget)?;
            if let Some(pool) = &demand.pool {
                if let Some((_, n)) = state.pools.iter_mut().find(|(p, _)| p == pool) {
                    *n = total;
                } else {
                    state.pools.push((pool.clone(), total));
                }
            }
            state.active_reservations += 1;
            state.generation = state.generation.wrapping_add(1);
            return Ok(Some(ScratchReservation {
                admission: Arc::clone(self),
                demand,
                fit,
            }));
        }
        Ok(None)
    }

    /// Cancellable wait-and-resume gate. Never returns `ResourceExhausted` to
    /// fail ingest files; wakes immediately when active reservations drop,
    /// external cleanup signals, or cancellation/pause/shutdown arrives (even
    /// while a blocking disk probe is in progress).
    pub async fn acquire(
        self: &Arc<Self>,
        requested_bytes: u64,
        cancel: &CancellationToken,
        pause: &CancellationToken,
        shutdown: &CancellationToken,
    ) -> Result<ScratchReservation, ScratchWaitError> {
        self.acquire_demand(requested_bytes.into(), cancel, pause, shutdown)
            .await
    }

    pub(crate) async fn acquire_demand(
        self: &Arc<Self>,
        demand: ScratchDemand,
        cancel: &CancellationToken,
        pause: &CancellationToken,
        shutdown: &CancellationToken,
    ) -> Result<ScratchReservation, ScratchWaitError> {
        let requested_bytes = demand.bytes;
        check_wait_tokens(Some(cancel), Some(pause), Some(shutdown))?;
        if requested_bytes == 0 {
            return Ok(ScratchReservation {
                admission: Arc::clone(self),
                demand,
                fit: ScratchFit::Shared,
            });
        }
        if requested_bytes > self.policy.max_shared_usage_bytes {
            return Err(ScratchWaitError::ExceedsBudget);
        }
        let _pending = PendingAcquire::register(&self.state);
        let mut logged_wait = false;
        loop {
            check_wait_tokens(Some(cancel), Some(pause), Some(shutdown))?;
            // Register notification BEFORE probing so concurrent drops cannot be lost.
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();

            let this = Arc::clone(self);
            let cancel_c = cancel.clone();
            let pause_c = pause.clone();
            let shutdown_c = shutdown.clone();
            let demand = demand.clone();
            let probe_task = tokio::task::spawn_blocking(move || {
                this.try_acquire_with_tokens(
                    demand,
                    Priority::Normal,
                    Some(&cancel_c),
                    Some(&pause_c),
                    Some(&shutdown_c),
                )
            });
            let attempt = tokio::select! {
                biased;
                _ = shutdown.cancelled() => return Err(ScratchWaitError::Closed),
                _ = cancel.cancelled() => return Err(ScratchWaitError::Cancelled),
                _ = pause.cancelled() => return Err(ScratchWaitError::Paused),
                result = probe_task => result.map_err(ScratchWaitError::Worker)??,
            };
            if let Some(reservation) = attempt {
                if let Err(err) = check_wait_tokens(Some(cancel), Some(pause), Some(shutdown)) {
                    drop(reservation);
                    return Err(err);
                }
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
                _ = pause.cancelled() => return Err(ScratchWaitError::Paused),
                _ = &mut notified => {}
                _ = tokio::time::sleep(self.policy.recheck_interval) => {}
            }
        }
    }

    fn reservation_fit(
        &self,
        space: VolumeSpace,
        reserved_bytes: u64,
        requested_bytes: u64,
    ) -> Option<ScratchFit> {
        // Never admit downloads against an incomplete/truncated scratch usage scan.
        let used_bytes = space.used_bytes?;
        let available = u128::from(space.available_bytes);
        let used = u128::from(used_bytes);
        let reserved = u128::from(reserved_bytes);
        let requested = u128::from(requested_bytes);
        let safety = u128::from(self.policy.safety_margin_bytes);
        let min_headroom = u128::from(self.policy.min_headroom_bytes);
        let max_shared = u128::from(self.policy.max_shared_usage_bytes);

        if available < reserved + requested + safety + min_headroom {
            return None;
        }
        if used + reserved + requested <= max_shared {
            Some(ScratchFit::Shared)
        } else if reserved_bytes == 0 && used <= max_shared && requested <= max_shared {
            // When no other scratch job is running, admit the first scratch job as
            // long as on-disk resident cache stays within the shared budget and the
            // volume keeps post-write free headroom above the floor. Otherwise a
            // resident LRU cache >= 8 GiB would permanently prevent the worker from
            // starting to evict older entries.
            Some(ScratchFit::FirstJobOnly)
        } else {
            None
        }
    }

    fn release(&self, demand: &ScratchDemand) {
        {
            let mut state = self.state.lock().expect("scratch admission");
            let mut released = demand.bytes;
            if let Some(pool) = &demand.pool {
                let i = state
                    .pools
                    .iter()
                    .position(|(p, _)| p == pool)
                    .expect("reserved pool");
                let before = state.pools[i].1;
                let after = before - demand.bytes;
                released = before.min(pool.limit) - after.min(pool.limit);
                if after == 0 {
                    state.pools.swap_remove(i);
                } else {
                    state.pools[i].1 = after;
                }
            }
            state.reserved_bytes -= released;
            state.active_reservations = state.active_reservations.saturating_sub(1);
            state.generation = state.generation.wrapping_add(1);
        }
        self.notify.notify_waiters();
    }
}

fn check_wait_tokens(
    cancel: Option<&CancellationToken>,
    pause: Option<&CancellationToken>,
    shutdown: Option<&CancellationToken>,
) -> Result<(), ScratchWaitError> {
    if shutdown.is_some_and(CancellationToken::is_cancelled) {
        return Err(ScratchWaitError::Closed);
    }
    if cancel.is_some_and(CancellationToken::is_cancelled) {
        return Err(ScratchWaitError::Cancelled);
    }
    if pause.is_some_and(CancellationToken::is_cancelled) {
        return Err(ScratchWaitError::Paused);
    }
    Ok(())
}

/// RAII reservation held while a download job executes; dropping it releases
/// the uncommitted scratch bytes and immediately wakes waiting jobs.
pub struct ScratchReservation {
    admission: Arc<ScratchAdmission>,
    demand: ScratchDemand,
    fit: ScratchFit,
}

impl ScratchReservation {
    pub fn bytes(&self) -> u64 {
        self.demand.bytes
    }

    // Even a same-pool peer adding zero bytes would fail the shared usage
    // check against the sample that committed this reservation.
    pub(crate) fn requires_first_job(&self) -> bool {
        self.fit == ScratchFit::FirstJobOnly
    }

    pub(crate) fn matches(&self, demand: &ScratchDemand) -> bool {
        &self.demand == demand
    }
}

impl Drop for ScratchReservation {
    fn drop(&mut self) {
        if self.bytes() != 0 {
            self.admission.release(&self.demand);
        }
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

fn probe_scratch_dir(
    path: &Path,
    allow_parent_fallback: bool,
    seen: &mut Inodes,
) -> io::Result<VolumeSpace> {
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
            let used_bytes =
                directory_used_bytes_bounded(path, MAX_WALK_DEPTH, MAX_WALK_ENTRIES, seen)?;
            Ok(VolumeSpace {
                available_bytes,
                total_bytes,
                used_bytes,
            })
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound && allow_parent_fallback => {
            let parent = path
                .parent()
                .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "scratch parent missing"))?;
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
                used_bytes: Some(0),
            })
        }
        Err(error) => Err(error),
    }
}

/// Walk `root` up to `max_depth` and `max_entries`. Returns `Ok(None)` if either
/// bound truncates the walk so callers never mistake a partial count for complete usage.
fn directory_used_bytes_bounded(
    root: &Path,
    max_depth: usize,
    max_entries: usize,
    seen: &mut Inodes,
) -> io::Result<Option<u64>> {
    let device = fs::symlink_metadata(root)?.dev();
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
            if visited > max_entries {
                return Ok(None);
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
            if file_type.is_symlink() || meta.dev() != device {
                continue;
            }
            if file_type.is_file() && seen.insert((meta.dev(), meta.ino())) {
                total = total
                    .checked_add(meta.len())
                    .ok_or_else(|| io::Error::other("scratch byte overflow"))?;
            } else if file_type.is_dir() {
                if depth >= max_depth {
                    return Ok(None);
                }
                stack.push((path, depth + 1));
            }
        }
    }
    Ok(Some(total))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{
        Condvar,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    };

    struct FakeProbe {
        space: Mutex<VolumeSpace>,
        probes: AtomicUsize,
        probed: Notify,
    }

    impl FakeProbe {
        fn new(available_bytes: u64, total_bytes: u64, used_bytes: Option<u64>) -> Arc<Self> {
            Arc::new(Self {
                space: Mutex::new(VolumeSpace {
                    available_bytes,
                    total_bytes,
                    used_bytes,
                }),
                probes: AtomicUsize::new(0),
                probed: Notify::new(),
            })
        }

        fn set(&self, available_bytes: u64, used_bytes: Option<u64>) {
            let mut guard = self.space.lock().unwrap();
            guard.available_bytes = available_bytes;
            guard.used_bytes = used_bytes;
        }

        async fn wait_probes(&self, min_count: usize) {
            loop {
                let notified = self.probed.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                if self.probes.load(Ordering::SeqCst) >= min_count {
                    return;
                }
                notified.await;
            }
        }
    }

    impl ScratchVolumeProbe for FakeProbe {
        fn probe(&self) -> io::Result<VolumeSpace> {
            let value = *self.space.lock().unwrap();
            self.probes.fetch_add(1, Ordering::SeqCst);
            self.probed.notify_waiters();
            Ok(value)
        }
    }

    const GIB: u64 = 1024 * 1024 * 1024;
    const MIB: u64 = 1024 * 1024;

    #[tokio::test]
    async fn shared_file_pool_rechecks_disk_waiters_and_exact_scope() {
        let probe = FakeProbe::new(128 * GIB, 256 * GIB, Some(1));
        let admission = ScratchAdmission::with_probe(probe.clone(), ScratchPolicy::default());
        let host = weft_plugin_host::Host::new();
        let other = weft_plugin_host::Host::new();
        let account = "00000000-0000-4000-8000-000000000001";
        let second = "00000000-0000-4000-8000-000000000002";
        let stop = CancellationToken::new();
        let demand = |host: &weft_plugin_host::Host, space: &str, provider: &str, account| {
            admission
                .subscription_demand(8 * GIB, 2 * GIB, host, space, provider, account)
                .unwrap()
        };
        let same = || demand(&host, "space", "fixture", Some(account));
        let a = admission
            .acquire_demand(same(), &stop, &stop, &stop)
            .await
            .unwrap();
        let history = |request| admission.try_acquire_history(request, &stop).unwrap();
        for separate in [
            demand(&other, "space", "fixture", Some(account)),
            demand(&host, "other", "fixture", Some(account)),
            demand(&host, "space", "other", Some(account)),
            demand(&host, "space", "fixture", Some(second)),
            demand(&host, "space", "fixture", None),
        ] {
            assert!(!a.matches(&separate));
            assert!(history(separate).is_none());
        }
        assert!(admission.try_acquire(8 * GIB).unwrap().is_none());
        for (space, used) in [
            (128 * GIB, None),
            (40 * GIB, Some(1)),
            (128 * GIB, Some(8 * GIB + 1)),
        ] {
            probe.set(space, used);
            assert!(history(same()).is_none());
        }
        probe.set(128 * GIB, Some(1));
        let waiting = PendingAcquire::register(&admission.state);
        assert!(history(same()).is_none());
        drop(waiting);
        let b = history(same()).unwrap();
        assert!(!b.requires_first_job());
        assert_eq!(admission.active_reservations(), 2);
        assert_eq!(admission.reserved_bytes(), 8 * GIB);
        drop(b);
        assert_eq!(admission.reserved_bytes(), 8 * GIB);
        let closed = CancellationToken::new();
        closed.cancel();
        assert!(matches!(
            admission.try_acquire_history(same(), &closed),
            Err(ScratchWaitError::Closed)
        ));
        assert_eq!(admission.active_reservations(), 1);
        drop(a);

        // When history wins the first slot, even zero additional bytes may
        // exceed the cap. Classify the exact sample used to reserve it.
        for (used, blocks_peer) in [(8 * GIB, false), (8 * GIB + 1, true), (9 * GIB, true)] {
            probe.set(128 * GIB, Some(used));
            let guard = history(same()).unwrap();
            assert_eq!(guard.requires_first_job(), blocks_peer);
            let ordinary = admission
                .try_acquire_with_tokens(same(), Priority::Normal, None, None, None)
                .unwrap();
            assert_eq!(ordinary.is_none(), blocks_peer);
            assert_eq!(admission.reserved_bytes(), 8 * GIB);
            drop((ordinary, guard));
        }
        assert!(admission.state.lock().unwrap().pools.is_empty());
        assert_eq!(admission.reserved_bytes(), 0);
    }

    #[tokio::test]
    async fn partial_replays_charge_the_sum_up_to_the_file_slot_limit() {
        let admission = ScratchAdmission::with_probe(
            FakeProbe::new(128 * GIB, 256 * GIB, Some(1)),
            ScratchPolicy::default(),
        );
        let host = weft_plugin_host::Host::new();
        let stop = CancellationToken::new();
        let acquire = |n, per| {
            let bytes =
                admission.reservation_for_directory(per, host.capacity().per_provider(), Some(n));
            let request = admission
                .subscription_demand(
                    bytes,
                    per,
                    &host,
                    "space",
                    "fixture",
                    Some("00000000-0000-4000-8000-000000000001"),
                )
                .unwrap();
            admission
                .try_acquire_history(request, &stop)
                .unwrap()
                .unwrap()
        };
        let a = acquire(1, 2 * GIB);
        let b = acquire(2, 2 * GIB);
        assert_eq!(admission.reserved_bytes(), 6 * GIB);
        let c = acquire(4, 2 * GIB);
        assert_eq!(admission.reserved_bytes(), 8 * GIB);
        let d = acquire(2, GIB);
        assert_eq!(admission.reserved_bytes(), 10 * GIB);
        drop(c);
        assert_eq!(admission.reserved_bytes(), 8 * GIB);
        drop(a);
        assert_eq!(admission.reserved_bytes(), 6 * GIB);
        drop(d);
        assert_eq!(admission.reserved_bytes(), b.bytes());
        drop(b);
        assert_eq!(admission.active_reservations(), 0);
        assert_eq!(admission.reserved_bytes(), 0);
        assert!(admission.state.lock().unwrap().pools.is_empty());
    }

    #[tokio::test]
    async fn low_headroom_waits_and_resumes_immediately_when_space_frees() {
        let probe = FakeProbe::new(33 * GIB, 100 * GIB, Some(0));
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
        let pause = CancellationToken::new();
        let shutdown = CancellationToken::new();

        // Requesting 2 GiB with only 33 GiB available leaves 30.75 GiB < 32 GiB headroom.
        assert!(admission.try_acquire(2 * GIB).unwrap().is_none());

        let before = probe.probes.load(Ordering::SeqCst);
        let acquired = Arc::new(AtomicBool::new(false));
        let waiter = {
            let admission = Arc::clone(&admission);
            let cancel = cancel.clone();
            let pause = pause.clone();
            let shutdown = shutdown.clone();
            let acquired = Arc::clone(&acquired);
            tokio::spawn(async move {
                let guard = admission
                    .acquire(2 * GIB, &cancel, &pause, &shutdown)
                    .await
                    .unwrap();
                acquired.store(true, Ordering::SeqCst);
                guard
            })
        };

        probe.wait_probes(before + 1).await;
        assert!(!acquired.load(Ordering::SeqCst));

        // Free space externally and notify: waiter must resume immediately.
        probe.set(40 * GIB, Some(0));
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
        let probe = FakeProbe::new(200 * GIB, 500 * GIB, Some(4 * GIB));
        let policy = ScratchPolicy {
            min_headroom_bytes: 32 * GIB,
            max_shared_usage_bytes: 16 * GIB,
            safety_margin_bytes: 0,
            default_reservation_bytes: 8 * GIB,
            recheck_interval: Duration::from_secs(60),
        };
        let admission = ScratchAdmission::with_probe(probe.clone(), policy);
        let cancel = CancellationToken::new();
        let pause = CancellationToken::new();
        let shutdown = CancellationToken::new();

        // 4 GiB on disk + 8 GiB first reservation = 12 GiB <= 16 GiB: admitted.
        let first = admission
            .acquire(8 * GIB, &cancel, &pause, &shutdown)
            .await
            .unwrap();
        assert_eq!(admission.reserved_bytes(), 8 * GIB);

        // Second 8 GiB would push shared usage to 4 + 8 + 8 = 20 GiB > 16 GiB: waits.
        assert!(admission.try_acquire(8 * GIB).unwrap().is_none());
        let before = probe.probes.load(Ordering::SeqCst);
        let second_task = {
            let admission = Arc::clone(&admission);
            let cancel = cancel.clone();
            let pause = pause.clone();
            let shutdown = shutdown.clone();
            tokio::spawn(
                async move { admission.acquire(8 * GIB, &cancel, &pause, &shutdown).await },
            )
        };
        probe.wait_probes(before + 1).await;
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
    async fn only_new_nonzero_history_yields_across_a_reservation_release() {
        let probe = FakeProbe::new(100 * GIB, 200 * GIB, Some(0));
        let admission = ScratchAdmission::with_probe(probe.clone(), ScratchPolicy::default());
        let stop = CancellationToken::new();
        let history = |bytes| admission.try_acquire_history(bytes, &stop).unwrap();
        let acquire = |bytes| admission.acquire(bytes, &stop, &stop, &stop);
        let existing = history(8 * GIB).unwrap();
        let mut large = Box::pin(acquire(12 * GIB));
        assert!(futures::poll!(&mut large).is_pending());
        probe.wait_probes(2).await;
        assert_eq!(admission.reserved_bytes(), existing.bytes());
        assert!(history(1).is_none());
        assert_eq!(history(0).unwrap().bytes(), 0);
        assert_eq!(acquire(0).await.unwrap().bytes(), 0);
        assert_eq!(admission.active_reservations(), 1);
        let small = admission.try_acquire(1).unwrap().unwrap();
        let other = tokio::time::timeout(Duration::from_secs(2), acquire(1))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(admission.reserved_bytes(), existing.bytes() + 2);

        // Do not poll the woken future until a smaller history probe has competed.
        drop(existing);
        assert!(history(1).is_none());
        let large = tokio::time::timeout(Duration::from_secs(2), large)
            .await
            .unwrap()
            .unwrap();
        let resumed = history(1).unwrap();
        assert_eq!(admission.reserved_bytes(), 12 * GIB + 3);
        drop((small, other, large, resumed));
        assert_eq!(admission.active_reservations(), 0);
    }

    #[tokio::test]
    async fn failed_and_over_budget_acquires_do_not_block_history() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("scratch");
        let admission = ScratchAdmission::new(
            ScratchLocation::explicit(path.clone()),
            ScratchPolicy {
                min_headroom_bytes: 0,
                safety_margin_bytes: 0,
                ..Default::default()
            },
        );
        let stop = CancellationToken::new();
        let acquire = |bytes| admission.acquire(bytes, &stop, &stop, &stop);
        assert!(matches!(
            acquire(u64::MAX).await,
            Err(ScratchWaitError::ExceedsBudget)
        ));
        assert!(matches!(acquire(1).await, Err(ScratchWaitError::Io(_))));
        fs::create_dir(path).unwrap();
        assert!(admission.try_acquire_history(1, &stop).unwrap().is_some());
        assert_eq!(admission.reserved_bytes(), 0);
    }

    #[tokio::test]
    async fn wait_gate_exits_cleanly_on_cancel_pause_shutdown_and_abort() {
        let probe = FakeProbe::new(33 * GIB - 1, 100 * GIB, Some(0));
        let policy = ScratchPolicy {
            min_headroom_bytes: 32 * GIB,
            max_shared_usage_bytes: 16 * GIB,
            safety_margin_bytes: 0,
            default_reservation_bytes: GIB,
            recheck_interval: Duration::from_secs(60),
        };
        let admission = ScratchAdmission::with_probe(probe.clone(), policy);

        let stop = CancellationToken::new();
        for kind in ["cancel", "pause", "shutdown", "abort"] {
            let cancel = CancellationToken::new();
            let pause = CancellationToken::new();
            let shutdown = CancellationToken::new();
            let before = probe.probes.load(Ordering::SeqCst);
            let handle = {
                let admission = Arc::clone(&admission);
                let cancel = cancel.clone();
                let pause = pause.clone();
                let shutdown = shutdown.clone();
                tokio::spawn(
                    async move { admission.acquire(GIB, &cancel, &pause, &shutdown).await },
                )
            };
            probe.wait_probes(before + 1).await;
            assert!(admission.try_acquire_history(1, &stop).unwrap().is_none());
            match kind {
                "cancel" => cancel.cancel(),
                "pause" => pause.cancel(),
                "shutdown" => shutdown.cancel(),
                "abort" => handle.abort(),
                _ => unreachable!(),
            }
            let outcome = tokio::time::timeout(Duration::from_secs(2), handle)
                .await
                .unwrap();
            match kind {
                "cancel" => assert!(matches!(outcome, Ok(Err(ScratchWaitError::Cancelled)))),
                "pause" => assert!(matches!(outcome, Ok(Err(ScratchWaitError::Paused)))),
                "shutdown" => assert!(matches!(outcome, Ok(Err(ScratchWaitError::Closed)))),
                "abort" => assert!(matches!(outcome, Err(e) if e.is_cancelled())),
                _ => unreachable!(),
            }
            assert!(admission.try_acquire_history(1, &stop).unwrap().is_some());
            assert_eq!(admission.active_reservations(), 0);
        }
    }

    #[tokio::test]
    async fn cancel_and_shutdown_unblock_while_blocking_probe_is_stalled_without_leaking_bytes() {
        struct StalledProbe {
            entered: (Mutex<usize>, Condvar),
            released: (Mutex<bool>, Condvar),
            entered_notify: Notify,
        }

        impl ScratchVolumeProbe for StalledProbe {
            fn probe(&self) -> io::Result<VolumeSpace> {
                {
                    let mut count = self.entered.0.lock().unwrap();
                    *count += 1;
                    self.entered.1.notify_all();
                }
                self.entered_notify.notify_waiters();
                let mut rel = self.released.0.lock().unwrap();
                while !*rel {
                    rel = self.released.1.wait(rel).unwrap();
                }
                Ok(VolumeSpace {
                    available_bytes: 200 * GIB,
                    total_bytes: 500 * GIB,
                    used_bytes: Some(0),
                })
            }
        }

        let probe = Arc::new(StalledProbe {
            entered: (Mutex::new(0), Condvar::new()),
            released: (Mutex::new(false), Condvar::new()),
            entered_notify: Notify::new(),
        });
        let admission = ScratchAdmission::with_probe(probe.clone(), ScratchPolicy::default());

        let cancel = CancellationToken::new();
        let pause = CancellationToken::new();
        let shutdown = CancellationToken::new();
        let waiter = {
            let admission = Arc::clone(&admission);
            let cancel = cancel.clone();
            let pause = pause.clone();
            let shutdown = shutdown.clone();
            tokio::spawn(
                async move { admission.acquire(2 * GIB, &cancel, &pause, &shutdown).await },
            )
        };

        // Wait until the blocking thread is inside `probe()` and stalled.
        loop {
            let notified = probe.entered_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if *probe.entered.0.lock().unwrap() >= 1 {
                break;
            }
            notified.await;
        }

        // Cancelling while probe is stalled returns immediately.
        cancel.cancel();
        let err = tokio::time::timeout(Duration::from_secs(2), waiter)
            .await
            .expect("cancel must not block on stalled disk probe")
            .unwrap()
            .err()
            .expect("cancelled acquire must fail");
        assert!(matches!(err, ScratchWaitError::Cancelled));

        // Release the stalled probe thread and verify it does NOT commit any leaked bytes.
        {
            let mut rel = probe.released.0.lock().unwrap();
            *rel = true;
            probe.released.1.notify_all();
        }
        // Yield to let the detached blocking task finish and confirm reserved_bytes stays 0.
        let post = admission.try_acquire(GIB).unwrap().unwrap();
        assert_eq!(admission.reserved_bytes(), GIB);
        drop(post);
        assert_eq!(admission.reserved_bytes(), 0);
    }

    #[test]
    fn stale_disk_sample_is_rejected_when_concurrent_reservation_drops_mid_probe() {
        // Scenario:
        // - Job C holds a 4 GiB active reservation and Job A holds a 4 GiB reservation.
        // - Job B starts probing for 6 GiB (sampling generation G).
        // - Inside Job B's first probe, Job A finishes writing 8 GiB to disk and drops
        //   its reservation (bumping generation to G+1, leaving reserved = 4 GiB > 0),
        //   while probe #1 still returns the stale `used = 0` sample.
        // - Without generation checking, Job B would combine stale `used = 0` with new
        //   `reserved = 4 GiB` (`0 + 4 + 6 = 10 <= 16`) and falsely admit 6 GiB when real
        //   usage is `8 + 4 + 6 = 18 GiB > 16 GiB`!
        struct RacingProbe {
            call: AtomicUsize,
            on_first_probe: Mutex<Option<Box<dyn FnOnce() + Send>>>,
        }

        impl ScratchVolumeProbe for RacingProbe {
            fn probe(&self) -> io::Result<VolumeSpace> {
                let n = self.call.fetch_add(1, Ordering::SeqCst);
                if n == 0 {
                    // Snapshot disk before Job A wrote its 8 GiB; then Job A writes & drops guard.
                    if let Some(cb) = self.on_first_probe.lock().unwrap().take() {
                        cb();
                    }
                    Ok(VolumeSpace {
                        available_bytes: 200 * GIB,
                        total_bytes: 500 * GIB,
                        used_bytes: Some(0),
                    })
                } else {
                    // Re-probe observes the real 8 GiB written to disk by Job A.
                    Ok(VolumeSpace {
                        available_bytes: 192 * GIB,
                        total_bytes: 500 * GIB,
                        used_bytes: Some(8 * GIB),
                    })
                }
            }
        }

        let policy = ScratchPolicy {
            min_headroom_bytes: 32 * GIB,
            max_shared_usage_bytes: 16 * GIB,
            safety_margin_bytes: 0,
            default_reservation_bytes: 8 * GIB,
            recheck_interval: Duration::from_secs(60),
        };
        let probe = Arc::new(RacingProbe {
            call: AtomicUsize::new(0),
            on_first_probe: Mutex::new(None),
        });
        let admission = ScratchAdmission::with_probe(probe.clone(), policy);

        let guard_c = admission.try_acquire(4 * GIB).unwrap().unwrap();
        let guard_a = admission.try_acquire(4 * GIB).unwrap().unwrap();
        assert_eq!(admission.reserved_bytes(), 8 * GIB);
        // Reset probe call counter to 0 and install callback that drops guard_a mid-probe.
        probe.call.store(0, Ordering::SeqCst);
        *probe.on_first_probe.lock().unwrap() = Some(Box::new(move || {
            drop(guard_a);
        }));

        // Job B asks for 6 GiB: probe #1 returns stale used=0, sees generation changed,
        // re-probes -> probe #2 returns real used=8 GiB with reserved=4 GiB -> 8 + 4 + 6 = 18 > 16 -> MUST NOT ADMIT!
        let result = admission.try_acquire(6 * GIB).unwrap();
        assert!(
            result.is_none(),
            "stale sample must be rejected and re-probed against real 8 GiB disk usage"
        );
        assert_eq!(probe.call.load(Ordering::SeqCst), 2);
        assert_eq!(admission.reserved_bytes(), 4 * GIB);
        drop(guard_c);
        assert_eq!(admission.reserved_bytes(), 0);
    }

    #[tokio::test]
    async fn resident_cache_above_half_budget_admits_first_job_and_blocks_second_concurrent_job() {
        // R8b: 9 GiB resident LRU cache on disk (`used = 9 GiB`, `reserved = 0`,
        // `available = 100 GiB >= 32 GiB + 8 GiB + safety`):
        // - First 8 GiB scratch job MUST be admitted (no self-deadlock!).
        // - Second concurrent 8 GiB scratch job MUST wait cleanly until the first drops.
        let probe = FakeProbe::new(100 * GIB, 200 * GIB, Some(9 * GIB));
        let policy = ScratchPolicy {
            min_headroom_bytes: 32 * GIB,
            max_shared_usage_bytes: 16 * GIB,
            safety_margin_bytes: 256 * MIB,
            default_reservation_bytes: 2 * GIB,
            recheck_interval: Duration::from_secs(60),
        };
        let admission = ScratchAdmission::with_probe(probe.clone(), policy);
        let cancel = CancellationToken::new();
        let pause = CancellationToken::new();
        let shutdown = CancellationToken::new();

        // First 8 GiB job admitted immediately despite 9 + 8 = 17 > 16 because reserved == 0.
        let first = admission
            .try_acquire(8 * GIB)
            .unwrap()
            .expect("first scratch job must not deadlock against 9 GiB resident cache");
        assert_eq!(admission.reserved_bytes(), 8 * GIB);

        // Second concurrent 8 GiB job sees reserved = 8 GiB > 0 -> 9 + 8 + 8 = 25 > 16 -> waits!
        assert!(admission.try_acquire(8 * GIB).unwrap().is_none());
        let before = probe.probes.load(Ordering::SeqCst);
        let second_task = {
            let admission = Arc::clone(&admission);
            let cancel = cancel.clone();
            let pause = pause.clone();
            let shutdown = shutdown.clone();
            tokio::spawn(
                async move { admission.acquire(8 * GIB, &cancel, &pause, &shutdown).await },
            )
        };
        probe.wait_probes(before + 1).await;
        assert!(!second_task.is_finished());

        // Dropping first wakes second immediately (reserved returns to 0, 9 GiB <= 16 GiB).
        drop(first);
        let second = tokio::time::timeout(Duration::from_secs(2), second_task)
            .await
            .expect("second job must resume after first releases")
            .unwrap()
            .unwrap();
        assert_eq!(admission.reserved_bytes(), 8 * GIB);
        drop(second);
        assert_eq!(admission.reserved_bytes(), 0);

        // Free-floor invariant (32 GiB + requested + safety) is still strictly enforced at reserved == 0.
        probe.set(39 * GIB, Some(9 * GIB));
        assert!(
            admission.try_acquire(8 * GIB).unwrap().is_none(),
            "post-write free headroom floor must still block even when reserved == 0"
        );

        // Resident usage exceeding the 16 GiB shared budget itself also blocks even at reserved == 0.
        probe.set(100 * GIB, Some(17 * GIB));
        assert!(
            admission.try_acquire(8 * GIB).unwrap().is_none(),
            "on-disk usage above max_shared_usage_bytes must block even when reserved == 0"
        );
    }

    #[test]
    fn named_scratch_counts_hard_links_once_and_never_follows_external_links() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("scratch");
        fs::create_dir(&root).unwrap();
        fs::write(root.join("a"), [1; 18]).unwrap();
        fs::hard_link(root.join("a"), root.join("b")).unwrap();
        fs::write(tmp.path().join("outside"), [0; 100]).unwrap();
        std::os::unix::fs::symlink(tmp.path(), root.join("other")).unwrap();
        let usage = ScratchLocation::explicit(root).usage().unwrap();
        assert_eq!(usage.space.used_bytes, Some(18));
        assert_eq!(usage.total(), Some(18));
    }

    #[test]
    fn incomplete_scratch_walk_reports_none_and_refuses_admission() {
        let root = tempfile::tempdir().unwrap();
        for i in 0..5 {
            fs::write(root.path().join(format!("f-{i}.bin")), vec![0u8; 1024]).unwrap();
        }
        // Complete walk sees all 5 KiB.
        assert_eq!(
            directory_used_bytes_bounded(root.path(), 4, 10, &mut Inodes::new()).unwrap(),
            Some(5 * 1024)
        );
        // Entry-capped walk returns None (incomplete), NEVER a partial byte sum.
        assert_eq!(
            directory_used_bytes_bounded(root.path(), 4, 3, &mut Inodes::new()).unwrap(),
            None
        );
        // Depth-capped walk returns None when a nested subdirectory exceeds max_depth.
        let deep = root.path().join("a").join("b");
        fs::create_dir_all(&deep).unwrap();
        fs::write(deep.join("leaf.bin"), vec![0u8; 512]).unwrap();
        assert_eq!(
            directory_used_bytes_bounded(root.path(), 1, 100, &mut Inodes::new()).unwrap(),
            None
        );
        assert_eq!(
            directory_used_bytes_bounded(root.path(), 2, 100, &mut Inodes::new()).unwrap(),
            Some(5 * 1024 + 512)
        );

        // ScratchAdmission never admits new downloads when used_bytes is None.
        let probe = FakeProbe::new(200 * GIB, 500 * GIB, None);
        let admission = ScratchAdmission::with_probe(probe, ScratchPolicy::default());
        assert!(admission.try_acquire(GIB).unwrap().is_none());
    }

    #[test]
    fn reservation_for_job_scales_by_per_provider_concurrency_and_skips_completed_work() {
        let probe = FakeProbe::new(200 * GIB, 500 * GIB, Some(0));
        let admission = ScratchAdmission::with_probe(probe, ScratchPolicy::default());

        let base_request = weft_ingest::jobs::SubmitJob {
            key: weft_ingest::JobKey {
                namespace: "trove".into(),
                command_id: uuid::Uuid::now_v7().to_string(),
            },
            publication_scope: "scope".into(),
            plugin_id: "fixture".into(),
            artifact: "v1".into(),
            target_node: "node-1".into(),
            space: weft_storage::items::ItemSpaceKey {
                app_id: "trove".into(),
                workspace_id: uuid::Uuid::now_v7().to_string(),
            },
            parent_item_id: None,
            name: "entry".into(),
            source: "dir".into(),
            max_file_bytes: 10 * GIB,
            expected_root: None,
            incremental: None,
        };

        // Directory job with per_provider=4 reserves 4 * 2 GiB = 8 GiB.
        assert_eq!(
            admission.reservation_for_job(&base_request, None, None, 4),
            8 * GIB
        );
        // Very high per_provider caps at max_shared_usage_bytes (16 GiB).
        assert_eq!(
            admission.reservation_for_job(&base_request, None, None, 12),
            16 * GIB
        );

        // Known single file reserves only its declared size (never 4 * 2 GiB).
        let mut single = base_request.clone();
        single.expected_root = Some(weft_ingest::jobs::SourceTarget {
            id: "file".into(),
            name: "file.bin".into(),
            version: "v1".into(),
            size: Some(64 * MIB),
            directory: false,
            public_metadata: Vec::new(),
        });
        assert_eq!(
            admission.reservation_for_job(&single, None, None, 4),
            64 * MIB
        );

        // Resumed job with 2 remaining files reserves 2 * 2 GiB = 4 GiB (bounded by remaining, not 4).
        let snap = weft_ingest::JobRecord::Full(Box::new(weft_ingest::JobSnapshot {
            request: base_request.clone(),
            request_digest: "d".repeat(64),
            state: weft_ingest::JobState::Paused,
            revision: 2,
            attempt: 1,
            worker_id: None,
            lease_until_ms: None,
            root_target: Some("r".repeat(64)),
            candidate_checkpoint: None,
            confirmed_skips: 0,
            skip_counts: Default::default(),
            targets: 5,
            published_files: 3,
            published_bytes: 100,
            placements: 0,
            paused_by_user: true,
            failure: None,
        }));
        let transfer_2_left = weft_ingest::jobs::JobTransfer {
            files_known: 5,
            directories_pending: 0,
            ..Default::default()
        };
        assert_eq!(
            admission.reservation_for_job(&base_request, Some(&snap), Some(&transfer_2_left), 4),
            4 * GIB
        );

        // Resumed job with 0 remaining files reserves 0 bytes (publish/cleanup never blocked).
        let transfer_0_left = weft_ingest::jobs::JobTransfer {
            files_known: 3,
            directories_pending: 0,
            ..Default::default()
        };
        assert_eq!(
            admission.reservation_for_job(&base_request, Some(&snap), Some(&transfer_0_left), 4),
            0
        );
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
        assert_eq!(space.used_bytes, Some(0));

        // Existing container default -> selected explicitly.
        fs::create_dir_all(&container_dir).unwrap();
        let nested = container_dir.join("nested");
        fs::create_dir_all(&nested).unwrap();
        fs::write(nested.join("part.bin"), vec![0u8; 4096]).unwrap();
        let container = resolve_scratch_location_with(None, &container_dir, &fallback_parent);
        assert_eq!(container.path(), container_dir);
        let container_space = container.probe_space().unwrap();
        assert_eq!(container_space.used_bytes, Some(4096));

        // Explicit env override takes precedence even when container default exists.
        let missing_env =
            resolve_scratch_location_with(Some(env_dir.clone()), &container_dir, &fallback_parent);
        assert_eq!(missing_env.path(), env_dir);
        assert!(
            missing_env.probe_space().is_err(),
            "missing explicit scratch dir must not silently fall back to parent"
        );
        fs::create_dir_all(&env_dir).unwrap();
        assert_eq!(missing_env.probe_space().unwrap().used_bytes, Some(0));
    }
}
