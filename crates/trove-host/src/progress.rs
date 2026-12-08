//! Atomic low-cardinality progress heartbeat emission for long-running Trove host operations.
use crate::{Error, Result};
use serde::{Deserialize, Serialize};
use std::{
    fs::{self, OpenOptions},
    io::Write,
    os::unix::fs::OpenOptionsExt,
    path::{Component, Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering},
};

const MAX_CURSOR_LEN: usize = 128;
const MAX_LABEL_LEN: usize = 128;

const ALLOWED_CURSOR_KEYS: &[&str] = &[
    "gen",
    "head",
    "chg",
    "miss",
    "writers",
    "views_expected",
    "bodies_ready",
    "view",
    "epoch_checked",
];

const ALLOWED_CURSOR_MARKERS: &[&str] = &[
    "draining_session",
    "sync_failed",
    "root_check_failed",
    "saved_views_check_failed",
    "work_bodies_check_failed",
    "search_check_failed",
    "post_drain_failed",
    "mount_inputs",
    "fskit_mount",
    "ready",
    "done",
];

/// Fixed, non-secret failure cursor tags for progress heartbeats.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FailureCursor {
    SyncFailed,
    RootCheckFailed,
    SavedViewsCheckFailed,
    WorkBodiesCheckFailed,
    SearchCheckFailed,
    PostDrainFailed,
}

impl FailureCursor {
    fn as_str(self) -> &'static str {
        match self {
            Self::SyncFailed => "sync_failed",
            Self::RootCheckFailed => "root_check_failed",
            Self::SavedViewsCheckFailed => "saved_views_check_failed",
            Self::WorkBodiesCheckFailed => "work_bodies_check_failed",
            Self::SearchCheckFailed => "search_check_failed",
            Self::PostDrainFailed => "post_drain_failed",
        }
    }
}

/// Strictly allowlisted low-cardinality cursor tokens emitted to `--progress-file`.
/// Callers can only supply typed counters or fixed lifecycle markers — never raw URLs,
/// credentials, headers, or filesystem paths.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ProgressCursor {
    Connecting {
        route_generation: u64,
    },
    Reconnecting {
        route_generation: u64,
        local_head: u64,
        local_change_head: u64,
    },
    Syncing {
        route_generation: u64,
        local_head: u64,
        local_change_head: u64,
        missing_operations: u64,
        writers: usize,
    },
    VerifyingRoot {
        route_generation: u64,
        local_head: u64,
        local_change_head: u64,
    },
    VerifyingSavedViews {
        route_generation: u64,
        expected: usize,
    },
    SyncingWorkBodies {
        ready: usize,
        total: usize,
    },
    Analyzing {
        route_generation: u64,
        local_head: u64,
        local_change_head: u64,
    },
    WarmingSearch {
        route_generation: u64,
        local_head: u64,
        local_change_head: u64,
    },
    Draining,
    Ready {
        route_generation: u64,
        local_head: u64,
        local_change_head: u64,
        writers: usize,
    },
    Failed(FailureCursor),
    MountInputs,
    FskitMount,
    PublishingView {
        index: usize,
        total: usize,
        done: bool,
    },
    Serving,
}

impl ProgressCursor {
    /// Render this structured cursor into an allowlisted low-cardinality string.
    pub fn render(self) -> String {
        let raw = match self {
            Self::Connecting { route_generation } => format!("gen={route_generation}"),
            Self::Reconnecting {
                route_generation,
                local_head,
                local_change_head,
            } => format!("gen={route_generation}:head={local_head}:chg={local_change_head}"),
            Self::Syncing {
                route_generation,
                local_head,
                local_change_head,
                missing_operations,
                writers,
            } => format!(
                "gen={route_generation}:head={local_head}:chg={local_change_head}:miss={missing_operations}:writers={writers}"
            ),
            Self::VerifyingRoot {
                route_generation,
                local_head,
                local_change_head,
            } => format!("gen={route_generation}:head={local_head}:chg={local_change_head}"),
            Self::VerifyingSavedViews {
                route_generation,
                expected,
            } => format!("gen={route_generation}:views_expected={expected}"),
            Self::SyncingWorkBodies { ready, total } => format!("bodies_ready={ready}/{total}"),
            Self::Analyzing {
                route_generation,
                local_head,
                local_change_head,
            } => format!("gen={route_generation}:head={local_head}:chg={local_change_head}"),
            Self::WarmingSearch {
                route_generation,
                local_head,
                local_change_head,
            } => format!("gen={route_generation}:head={local_head}:chg={local_change_head}"),
            Self::Draining => "draining_session".to_owned(),
            Self::Ready {
                route_generation,
                local_head,
                local_change_head,
                writers,
            } => format!(
                "gen={route_generation}:head={local_head}:chg={local_change_head}:miss=0:writers={writers}"
            ),
            Self::Failed(reason) => reason.as_str().to_owned(),
            Self::MountInputs => "mount_inputs".to_owned(),
            Self::FskitMount => "fskit_mount".to_owned(),
            Self::PublishingView { index, total, done } => {
                if done {
                    format!("view={index}/{total}:done")
                } else {
                    format!("view={index}/{total}")
                }
            }
            Self::Serving => "ready".to_owned(),
        };
        sanitize_cursor(&raw)
    }
}

/// Low-cardinality progress heartbeat written atomically to `--progress-file`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProgressSnapshot {
    pub updated_at_monotonic_ms: u64,
    pub phase: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub view: Option<String>,
    pub items_done: u64,
    pub pages_done: u64,
    pub pending: u32,
    pub wal_bytes: u64,
    pub rss_kib: u64,
    pub cursor: String,
}

/// Business progress fields supplied by a caller when emitting a heartbeat.
#[derive(Clone, Copy, Debug)]
pub struct ProgressUpdate<'a> {
    pub phase: &'a str,
    pub view: Option<&'a str>,
    pub items_done: u64,
    pub pages_done: u64,
    pub pending: u32,
    pub cursor: ProgressCursor,
}

/// Atomic writer for a run-scoped progress heartbeat JSON file.
pub struct ProgressEmitter {
    path: PathBuf,
    parent: PathBuf,
    file_name: String,
    wal_path: PathBuf,
    seq: AtomicU64,
}

impl ProgressEmitter {
    /// Validate the heartbeat destination path and bind it to `data_root`'s SQLite WAL.
    pub fn new(path: PathBuf, data_root: &Path) -> Result<Self> {
        Self::new_validated(path, data_root, None, &[])
    }

    /// Validate `--progress-file` before the first write so it cannot overwrite
    /// `library.sqlite`, its `-wal`/`-shm` sidecars, anything inside `data_root` or
    /// the external CAS root, or any protected input file (such as `--remote-read-config`
    /// or `--target-version`).
    pub fn new_validated(
        path: PathBuf,
        data_root: &Path,
        cas_root: Option<&Path>,
        protected_files: &[&Path],
    ) -> Result<Self> {
        let Some(raw) = path.to_str() else {
            return Err(Error::Invalid("UTF-8 --progress-file path required"));
        };
        if raw.is_empty() || raw.contains(['\0', '\n', '\r']) {
            return Err(Error::Invalid("invalid --progress-file path"));
        }
        let Some(file_name) = path.file_name().and_then(|name| name.to_str()) else {
            return Err(Error::Invalid("--progress-file requires a file name"));
        };
        if file_name.is_empty() || file_name == "." || file_name == ".." {
            return Err(Error::Invalid("--progress-file requires a file name"));
        }
        let parent = match path.parent() {
            Some(parent) if !parent.as_os_str().is_empty() => parent.to_path_buf(),
            _ => PathBuf::from("."),
        };
        let parent_meta = fs::metadata(&parent)?;
        if !parent_meta.is_dir() {
            return Err(Error::Invalid(
                "--progress-file parent must be an existing directory",
            ));
        }
        if let Ok(existing) = fs::symlink_metadata(&path) {
            if existing.file_type().is_symlink() {
                return Err(Error::Invalid("--progress-file must not be a symlink"));
            }
            if existing.is_dir() {
                return Err(Error::Invalid("--progress-file must not be a directory"));
            }
        }

        let canonical_parent = fs::canonicalize(&parent)?;
        let resolved_target = canonical_parent.join(file_name);

        let resolved_data_root = canonicalize_best_effort(data_root)?;
        if path_is_same_or_descendant(&resolved_target, &resolved_data_root) {
            return Err(Error::Invalid(
                "--progress-file must be outside the library data root",
            ));
        }

        let resolved_internal_cas = resolved_data_root.join("cas");
        if path_is_same_or_descendant(&resolved_target, &resolved_internal_cas) {
            return Err(Error::Invalid(
                "--progress-file must be outside the CAS root",
            ));
        }

        if let Some(cas) = cas_root {
            let resolved_cas = canonicalize_best_effort(cas)?;
            if path_is_same_or_descendant(&resolved_target, &resolved_cas) {
                return Err(Error::Invalid(
                    "--progress-file must be outside the CAS root",
                ));
            }
        }

        for protected in protected_files {
            check_not_protected(&resolved_target, protected)?;
        }

        Ok(Self {
            wal_path: data_root.join("library.sqlite-wal"),
            file_name: file_name.to_owned(),
            parent: canonical_parent,
            path: resolved_target,
            seq: AtomicU64::new(0),
        })
    }

    /// Reject any additional protected configuration or credential files discovered
    /// after initial CLI parsing (for example, files referenced inside `--remote-read-config`).
    pub fn ensure_not_protected(&self, protected_files: &[&Path]) -> Result<()> {
        for protected in protected_files {
            check_not_protected(&self.path, protected)?;
        }
        Ok(())
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Sample runtime telemetry and atomically publish a progress snapshot.
    pub fn emit(&self, update: ProgressUpdate<'_>) -> Result<ProgressSnapshot> {
        let snapshot = ProgressSnapshot {
            updated_at_monotonic_ms: monotonic_ms(),
            phase: sanitize_phase(update.phase),
            view: update.view.map(sanitize_view_label),
            items_done: update.items_done,
            pages_done: update.pages_done,
            pending: update.pending,
            wal_bytes: file_len_or_zero(&self.wal_path),
            rss_kib: current_rss_kib(),
            cursor: update.cursor.render(),
        };
        self.write_snapshot(&snapshot)?;
        Ok(snapshot)
    }

    /// Best-effort heartbeat emit used on cleanup/error paths so primary errors stay intact.
    pub fn emit_best_effort(&self, update: ProgressUpdate<'_>) {
        if let Err(error) = self.emit(update) {
            tracing::warn!(
                target: "trove::host",
                operation = "progress_emit",
                error = %error,
                "failed to write progress heartbeat"
            );
        }
    }

    /// Atomically write a snapshot via a sibling temp file and rename.
    /// Always re-applies strict phase, view, and cursor allowlists before serializing.
    pub fn write_snapshot(&self, snapshot: &ProgressSnapshot) -> Result<()> {
        if let Ok(existing) = fs::symlink_metadata(&self.path) {
            if existing.file_type().is_symlink() {
                return Err(Error::Invalid("--progress-file must not be a symlink"));
            }
            if existing.is_dir() {
                return Err(Error::Invalid("--progress-file must not be a directory"));
            }
        }
        let sanitized = ProgressSnapshot {
            updated_at_monotonic_ms: snapshot.updated_at_monotonic_ms,
            phase: sanitize_phase(&snapshot.phase),
            view: snapshot.view.as_deref().map(sanitize_view_label),
            items_done: snapshot.items_done,
            pages_done: snapshot.pages_done,
            pending: snapshot.pending,
            wal_bytes: snapshot.wal_bytes,
            rss_kib: snapshot.rss_kib,
            cursor: sanitize_cursor(&snapshot.cursor),
        };
        let payload = serde_json::to_vec(&sanitized)
            .map_err(|_| Error::Invalid("progress encoding failed"))?;
        let pid = std::process::id();
        let seq = self.seq.fetch_add(1, Ordering::Relaxed);
        let tmp_name = format!(".{}.tmp.{pid}.{seq}", self.file_name);
        let tmp_path = self.parent.join(tmp_name);
        let write_result = (|| -> std::io::Result<()> {
            let mut file = OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .open(&tmp_path)?;
            file.write_all(&payload)?;
            file.write_all(b"\n")?;
            file.sync_all()?;
            drop(file);
            fs::rename(&tmp_path, &self.path)?;
            Ok(())
        })();
        if let Err(error) = write_result {
            let _ = fs::remove_file(&tmp_path);
            return Err(Error::from(error));
        }
        Ok(())
    }
}

fn check_not_protected(resolved_target: &Path, protected: &Path) -> Result<()> {
    let resolved_protected = canonicalize_best_effort(protected)?;
    if resolved_target == resolved_protected
        || path_is_same_or_descendant(resolved_target, &resolved_protected)
    {
        return Err(Error::Invalid(
            "--progress-file must not overwrite configuration or input files",
        ));
    }
    Ok(())
}

fn path_is_same_or_descendant(candidate: &Path, root: &Path) -> bool {
    candidate == root || candidate.starts_with(root)
}

fn canonicalize_best_effort(path: &Path) -> Result<PathBuf> {
    let absolute = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()?.join(path)
    };
    let normalized = lexical_normalize(&absolute);
    if let Ok(canonical) = fs::canonicalize(&normalized) {
        return Ok(canonical);
    }
    let mut suffix = Vec::new();
    let mut current = normalized.as_path();
    loop {
        if let Ok(canonical) = fs::canonicalize(current) {
            let mut out = canonical;
            for part in suffix.into_iter().rev() {
                out.push(part);
            }
            return Ok(out);
        }
        let Some(name) = current.file_name() else {
            return Ok(normalized);
        };
        suffix.push(name.to_os_string());
        let Some(parent) = current.parent() else {
            return Ok(normalized);
        };
        current = parent;
    }
}

fn lexical_normalize(path: &Path) -> PathBuf {
    let mut out = PathBuf::new();
    for component in path.components() {
        match component {
            Component::Prefix(prefix) => out.push(prefix.as_os_str()),
            Component::RootDir => out.push(component.as_os_str()),
            Component::CurDir => {}
            Component::ParentDir => {
                out.pop();
            }
            Component::Normal(part) => out.push(part),
        }
    }
    out
}

/// Strictly allowlist progress cursor tokens so arbitrary strings, Basic auth headers,
/// API keys, nested URIs, credentials, and raw filesystem paths can never be emitted.
///
/// Only `:`-delimited tokens matching either a fixed lifecycle marker or
/// `<allowlisted_key>=<uint>[/<uint>]` are accepted; all other inputs become `"redacted"`.
pub fn sanitize_cursor(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return String::new();
    }
    if trimmed.len() > MAX_CURSOR_LEN || !trimmed.is_ascii() {
        return "redacted".to_owned();
    }
    for segment in trimmed.split(':') {
        if segment.is_empty() {
            return "redacted".to_owned();
        }
        if ALLOWED_CURSOR_MARKERS.contains(&segment) {
            continue;
        }
        let Some((key, value)) = segment.split_once('=') else {
            return "redacted".to_owned();
        };
        if !ALLOWED_CURSOR_KEYS.contains(&key) || !is_allowed_cursor_value(value) {
            return "redacted".to_owned();
        }
    }
    trimmed.to_owned()
}

fn is_allowed_cursor_value(value: &str) -> bool {
    if value.is_empty() {
        return false;
    }
    if let Some((num, den)) = value.split_once('/') {
        !num.is_empty()
            && !den.is_empty()
            && num.bytes().all(|b| b.is_ascii_digit())
            && den.bytes().all(|b| b.is_ascii_digit())
    } else {
        value.bytes().all(|b| b.is_ascii_digit())
    }
}

fn sanitize_phase(raw: &str) -> String {
    const ALLOWED_PHASES: &[&str] = &[
        "connecting",
        "reconnecting",
        "syncing",
        "verifying_root",
        "verifying_saved_views",
        "syncing_work_bodies",
        "draining",
        "analyzing",
        "ready",
        "failed",
        "waiting_inputs",
        "mounting",
        "publishing_views",
        "serving",
    ];
    if ALLOWED_PHASES.contains(&raw) {
        raw.to_owned()
    } else {
        "unknown".to_owned()
    }
}

fn sanitize_view_label(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.is_empty()
        || trimmed.len() > MAX_LABEL_LEN
        || !trimmed
            .chars()
            .all(|ch| ch.is_alphanumeric() || matches!(ch, '_' | '-' | '.'))
    {
        return "redacted".to_owned();
    }
    trimmed.to_owned()
}

/// Return the OS monotonic clock in milliseconds (`CLOCK_MONOTONIC`).
pub fn monotonic_ms() -> u64 {
    match nix::time::clock_gettime(nix::time::ClockId::CLOCK_MONOTONIC) {
        Ok(ts) => {
            let secs = u64::try_from(ts.tv_sec()).unwrap_or(0);
            let nanos = u64::try_from(ts.tv_nsec()).unwrap_or(0);
            secs.saturating_mul(1_000).saturating_add(nanos / 1_000_000)
        }
        Err(_) => 0,
    }
}

/// Return this process's peak resident set size in KiB via `getrusage(RUSAGE_SELF)`.
pub fn current_rss_kib() -> u64 {
    match nix::sys::resource::getrusage(nix::sys::resource::UsageWho::RUSAGE_SELF) {
        Ok(usage) => {
            let raw = u64::try_from(usage.max_rss()).unwrap_or(0);
            #[cfg(target_os = "macos")]
            {
                raw / 1024
            }
            #[cfg(not(target_os = "macos"))]
            {
                raw
            }
        }
        Err(_) => 0,
    }
}

fn file_len_or_zero(path: &Path) -> u64 {
    fs::symlink_metadata(path)
        .map(|meta| meta.len())
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::symlink;

    #[test]
    fn sanitize_cursor_enforces_strict_allowlist_and_blocks_auth_keys_and_nested_uris() {
        assert_eq!(
            sanitize_cursor("gen=2:head=120:chg=120:miss=0:writers=3"),
            "gen=2:head=120:chg=120:miss=0:writers=3"
        );
        assert_eq!(sanitize_cursor("view=1/5:done"), "view=1/5:done");
        assert_eq!(sanitize_cursor("bodies_ready=2/3"), "bodies_ready=2/3");
        assert_eq!(sanitize_cursor("draining_session"), "draining_session");

        for sensitive in [
            "Basic dXNlcjpwYXNz",
            "Authorization: Basic dXNlcjpwYXNz",
            "api_key=sk-live-secret-12345",
            "x-api-key=secret-value",
            "https://u1:p1@a.local/path?next=https://u2:p2@b.local/other",
            "postgres://user:secret-sentinel@db.local:5432/trove",
            "https://nas.local:8443/?token=secret-sentinel",
            "sqlite:///Users/alice/library.sqlite",
            "Bearer secret-sentinel-token",
            "cursor?token=secret-sentinel",
            "password=secret-sentinel",
            "/private/var/trove/data",
            "C:\\Users\\secret",
            "user@host:123",
            "gen=1:api_key=12345",
            "gen=1/2/3",
            "unknown_key=42",
        ] {
            let clean = sanitize_cursor(sensitive);
            assert_eq!(clean, "redacted", "failed to redact: {sensitive}");
            assert!(!clean.contains("secret"));
            assert!(!clean.contains("dXNlcjpwYXNz"));
            assert!(!clean.contains("api_key"));
        }
        let oversized = format!("gen={}", "9".repeat(256));
        assert_eq!(sanitize_cursor(&oversized), "redacted");
    }

    #[test]
    fn write_snapshot_never_emits_basic_auth_api_key_or_nested_uri_credentials_in_json() {
        let temp = tempfile::tempdir().unwrap();
        let data_root = temp.path().join("data");
        fs::create_dir_all(&data_root).unwrap();
        let progress_path = temp.path().join("heartbeat.json");
        let emitter = ProgressEmitter::new(progress_path.clone(), &data_root).unwrap();

        for payload in [
            "Basic dXNlcjpwYXNz",
            "api_key=sk-secret-value-999",
            "https://alice:hunter2@a.local/p?next=https://bob:pw2@b.local/q",
        ] {
            emitter
                .write_snapshot(&ProgressSnapshot {
                    updated_at_monotonic_ms: 42,
                    phase: payload.to_owned(),
                    view: Some(payload.to_owned()),
                    items_done: 1,
                    pages_done: 1,
                    pending: 0,
                    wal_bytes: 0,
                    rss_kib: 100,
                    cursor: payload.to_owned(),
                })
                .unwrap();
            let raw = fs::read_to_string(&progress_path).unwrap();
            assert!(!raw.contains("dXNlcjpwYXNz"), "leaked Basic auth in {raw}");
            assert!(!raw.contains("api_key"), "leaked api_key in {raw}");
            assert!(!raw.contains("hunter2"), "leaked URI password in {raw}");
            assert!(!raw.contains("pw2"), "leaked nested URI password in {raw}");
            let parsed: ProgressSnapshot = serde_json::from_str(&raw).unwrap();
            assert_eq!(parsed.cursor, "redacted");
            assert_eq!(parsed.phase, "unknown");
        }
    }

    #[test]
    fn emitter_rejects_library_sqlite_sidecars_cas_and_config_collisions_before_touching_disk() {
        let temp = tempfile::tempdir().unwrap();
        let data_root = temp.path().join("library");
        let external_cas = temp.path().join("external-cas");
        fs::create_dir_all(data_root.join("cas")).unwrap();
        fs::create_dir_all(&external_cas).unwrap();

        let sqlite = data_root.join("library.sqlite");
        let wal = data_root.join("library.sqlite-wal");
        let shm = data_root.join("library.sqlite-shm");
        let sentinel = b"original-sqlite-sentinel-bytes";
        fs::write(&sqlite, sentinel).unwrap();
        fs::write(&wal, b"wal-sentinel").unwrap();
        fs::write(&shm, b"shm-sentinel").unwrap();

        let remote_cfg = temp.path().join("remote-read.json");
        let target_cfg = temp.path().join("target-version.json");
        fs::write(&remote_cfg, b"{\"sentinel\":1}").unwrap();
        fs::write(&target_cfg, b"{\"sentinel\":2}").unwrap();

        let symlink_to_sqlite = temp.path().join("progress-link.json");
        symlink(&sqlite, &symlink_to_sqlite).unwrap();

        let protected = [remote_cfg.as_path(), target_cfg.as_path()];
        for forbidden in [
            sqlite.clone(),
            wal.clone(),
            shm.clone(),
            data_root.join("cas").join("hb.json"),
            data_root.join("nested-progress.json"),
            external_cas.join("hb.json"),
            remote_cfg.clone(),
            target_cfg.clone(),
            symlink_to_sqlite,
        ] {
            let err = ProgressEmitter::new_validated(
                forbidden.clone(),
                &data_root,
                Some(&external_cas),
                &protected,
            )
            .err()
            .unwrap_or_else(|| panic!("expected collision rejection for {}", forbidden.display()));
            assert!(matches!(err, Error::Invalid(_)));
        }

        // Verify disk bytes of library.sqlite, sidecars, and configs were never touched.
        assert_eq!(fs::read(&sqlite).unwrap(), sentinel);
        assert_eq!(fs::read(&wal).unwrap(), b"wal-sentinel");
        assert_eq!(fs::read(&shm).unwrap(), b"shm-sentinel");
        assert_eq!(fs::read(&remote_cfg).unwrap(), b"{\"sentinel\":1}");
        assert_eq!(fs::read(&target_cfg).unwrap(), b"{\"sentinel\":2}");
    }

    #[test]
    fn emitter_writes_atomically_with_wal_bytes_rss_and_monotonic_ms() {
        let temp = tempfile::tempdir().unwrap();
        let data_root = temp.path().join("data");
        fs::create_dir_all(&data_root).unwrap();
        let wal = data_root.join("library.sqlite-wal");
        fs::write(&wal, vec![0xAB; 4096]).unwrap();

        let progress_path = temp.path().join("heartbeat.json");
        let emitter = ProgressEmitter::new(progress_path.clone(), &data_root).unwrap();

        let first = emitter
            .emit(ProgressUpdate {
                phase: "syncing",
                view: None,
                items_done: 10,
                pages_done: 3,
                pending: 2,
                cursor: ProgressCursor::Syncing {
                    route_generation: 1,
                    local_head: 12,
                    local_change_head: 10,
                    missing_operations: 4,
                    writers: 2,
                },
            })
            .unwrap();
        assert_eq!(first.phase, "syncing");
        assert_eq!(first.view, None);
        assert_eq!(first.items_done, 10);
        assert_eq!(first.pages_done, 3);
        assert_eq!(first.pending, 2);
        assert_eq!(first.wal_bytes, 4096);
        assert!(first.rss_kib > 0);
        assert!(first.updated_at_monotonic_ms > 0);
        assert_eq!(first.cursor, "gen=1:head=12:chg=10:miss=4:writers=2");

        let second = emitter
            .emit(ProgressUpdate {
                phase: "publishing_views",
                view: Some("rated"),
                items_done: 1,
                pages_done: 1,
                pending: 0,
                cursor: ProgressCursor::PublishingView {
                    index: 1,
                    total: 5,
                    done: false,
                },
            })
            .unwrap();
        assert!(second.updated_at_monotonic_ms >= first.updated_at_monotonic_ms);
        assert_eq!(second.view.as_deref(), Some("rated"));
        assert_eq!(second.cursor, "view=1/5");

        let parsed: ProgressSnapshot =
            serde_json::from_slice(&fs::read(&progress_path).unwrap()).unwrap();
        assert_eq!(parsed, second);

        // No leftover temporary sibling files remain after atomic rename.
        let entries: Vec<_> = fs::read_dir(temp.path())
            .unwrap()
            .filter_map(|e| e.ok())
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .collect();
        assert!(!entries.iter().any(|name| name.contains(".tmp.")));
    }

    #[test]
    fn emitter_rejects_missing_parent_or_directory_target() {
        let temp = tempfile::tempdir().unwrap();
        assert!(ProgressEmitter::new(temp.path().to_path_buf(), temp.path()).is_err());
        assert!(
            ProgressEmitter::new(temp.path().join("absent").join("hb.json"), temp.path()).is_err()
        );
    }
}
