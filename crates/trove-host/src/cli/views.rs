//! `trove:view` mount startup selections and isolated M01-M03 migration rehearsal CLI.
use std::{
    fs,
    io::Read,
    path::{Component, Path, PathBuf},
    time::Duration,
};
use trove_core::library::{
    Library,
    views::migration_tool::{
        self, LegacyViewSnapshot, MigrationInventory, MigrationReceipt,
        MigrationReconciliationReport, SubrootDryRunEntry, WorkspaceRecoveryRecord,
    },
};
use trove_host::{Config, Error, Result, TroveHost};

#[cfg(target_os = "macos")]
use sha2::{Digest, Sha256};
#[cfg(target_os = "macos")]
use std::{collections::BTreeSet, future::Future, time::Instant};
#[cfg(target_os = "macos")]
use trove_host::{
    mount::{Mounted, derived},
    progress::{ProgressCursor, ProgressEmitter, ProgressUpdate},
};
#[cfg(target_os = "macos")]
use weft_core::{ConnectError, ErrorCode};
#[cfg(target_os = "macos")]
use weft_mount_catalog::{
    CatalogStore, DerivedGeneration, DerivedPhase, DerivedPlan, OccurrenceId, normalize_name,
};

const MAX_SNAPSHOT_JSON_BYTES: u64 = 16 * 1024 * 1024;
const MAX_RECOVERY_JSON_BYTES: u64 = 1024 * 1024;

#[derive(clap::Subcommand)]
pub(super) enum ViewsCommand {
    /// Rehearse M01-M03 conversion of an exported legacy view snapshot into an isolated empty root.
    MigrateRehearsal(MigrateRehearsalArgs),
    /// Read-only M02 dry-run validating plan, recovery references, and live subroots against an
    /// existing library (`--platform-socket` or `--library-root`) with zero writes or publication.
    MigrateDryRun(MigrateDryRunArgs),
}

#[derive(clap::Args, Clone, Debug)]
pub(super) struct MigrateRehearsalArgs {
    /// Path to an exported `LegacyViewSnapshot` JSON file.
    #[arg(long, value_name = "FILE")]
    pub(super) snapshot: PathBuf,
    /// Optional `WorkspaceRecoveryRecord` JSON file to verify 1:1 ID rewrites.
    #[arg(long, value_name = "FILE")]
    pub(super) recovery: Option<PathBuf>,
    /// Brand-new or completely empty isolated directory for the rehearsal library.
    #[arg(long, value_name = "DIR")]
    pub(super) target_root: PathBuf,
    /// Workspace ID inside the isolated rehearsal library.
    #[arg(long, value_name = "WORKSPACE")]
    pub(super) workspace: String,
    /// Perform read-only dry-run validation (including subroot resolution) without writing or
    /// publishing any `trove:view` items.
    #[arg(long)]
    pub(super) dry_run: bool,
}

#[derive(clap::Args, Clone, Debug)]
pub(super) struct MigrateDryRunArgs {
    /// Path to an exported `LegacyViewSnapshot` JSON file.
    #[arg(long, value_name = "FILE")]
    pub(super) snapshot: PathBuf,
    /// Optional `WorkspaceRecoveryRecord` JSON file to verify 1:1 ID rewrites.
    #[arg(long, value_name = "FILE")]
    pub(super) recovery: Option<PathBuf>,
    /// Running daemon `platform.sock` UDS path (mutually exclusive with `--library-root`).
    #[arg(long, value_name = "SOCK", conflicts_with = "library_root")]
    pub(super) platform_socket: Option<PathBuf>,
    /// Existing offline Trove library directory (mutually exclusive with `--platform-socket`).
    #[arg(long, value_name = "DIR", conflicts_with = "platform_socket")]
    pub(super) library_root: Option<PathBuf>,
    /// Workspace ID inside the target library.
    #[arg(long, value_name = "WORKSPACE")]
    pub(super) workspace: String,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(super) struct DryRunDiagnostic {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) redacted_id: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) subroot: Vec<String>,
    pub(super) code: String,
    pub(super) message: String,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(super) struct DryRunReport {
    pub(super) ok: bool,
    pub(super) workspace: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) snapshot_digest: Option<String>,
    pub(super) inventory: MigrationInventory,
    pub(super) checked_mounts: Vec<SubrootDryRunEntry>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) diagnostics: Vec<DryRunDiagnostic>,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(super) struct RehearsalReport {
    pub(super) workspace: String,
    pub(super) inventory: MigrationInventory,
    pub(super) checked_mounts: Vec<SubrootDryRunEntry>,
    pub(super) receipt: MigrationReceipt,
    pub(super) idempotent_replay_verified: bool,
    pub(super) reconciliation: MigrationReconciliationReport,
}

pub(super) async fn run_command(command: ViewsCommand) -> Result<()> {
    match command {
        ViewsCommand::MigrateRehearsal(args) => {
            if args.dry_run {
                let (report, error) = execute_migrate_rehearsal_dry_run(&args).await?;
                let encoded = serde_json::to_string(&report)
                    .map_err(|_| Error::Invalid("failed to serialize migration dry-run report"))?;
                println!("{encoded}");
                if let Some(error) = error {
                    return Err(error);
                }
                return Ok(());
            }
            let report = execute_migrate_rehearsal(&args).await?;
            let encoded = serde_json::to_string(&report)
                .map_err(|_| Error::Invalid("failed to serialize migration rehearsal report"))?;
            println!("{encoded}");
            Ok(())
        }
        ViewsCommand::MigrateDryRun(args) => {
            let (report, error) = execute_migrate_dry_run(&args).await?;
            let encoded = serde_json::to_string(&report)
                .map_err(|_| Error::Invalid("failed to serialize migration dry-run report"))?;
            println!("{encoded}");
            if let Some(error) = error {
                return Err(error);
            }
            Ok(())
        }
    }
}

fn read_bounded_json_file<T: serde::de::DeserializeOwned>(
    path: &Path,
    max_bytes: u64,
    invalid_msg: &'static str,
) -> Result<T> {
    let meta = fs::metadata(path)?;
    if !meta.is_file() || meta.len() > max_bytes {
        return Err(Error::Invalid(invalid_msg));
    }
    let file = fs::File::open(path)?;
    let mut bytes = Vec::new();
    file.take(max_bytes + 1).read_to_end(&mut bytes)?;
    if bytes.len() as u64 > max_bytes {
        return Err(Error::Invalid(invalid_msg));
    }
    serde_json::from_slice(&bytes).map_err(|_| Error::Invalid(invalid_msg))
}

fn looks_like_live_library_dir(dir: &Path) -> bool {
    const MARKERS: &[&str] = &[
        "library.sqlite",
        "library.sqlite-wal",
        "library.sqlite-shm",
        "platform.sock",
        "management.sock",
        "cas",
    ];
    MARKERS.iter().any(|marker| dir.join(marker).exists())
}

fn canonical_or_lexical(path: &Path) -> PathBuf {
    if let Ok(canon) = fs::canonicalize(path) {
        return canon;
    }
    let mut base = if path.is_absolute() {
        PathBuf::new()
    } else {
        std::env::current_dir().unwrap_or_default()
    };
    for comp in path.components() {
        match comp {
            Component::RootDir => base.push(Component::RootDir),
            Component::CurDir => {}
            Component::ParentDir => {
                base.pop();
            }
            Component::Normal(part) => base.push(part),
            Component::Prefix(prefix) => base.push(prefix.as_os_str()),
        }
    }
    // Canonicalize the deepest existing ancestor to defeat symlinked aliases.
    let mut existing = base.clone();
    let mut suffix = Vec::new();
    while !existing.exists() {
        let Some(name) = existing.file_name().map(std::ffi::OsStr::to_os_string) else {
            break;
        };
        suffix.push(name);
        if !existing.pop() {
            break;
        }
    }
    if let Ok(mut resolved) = fs::canonicalize(&existing) {
        for part in suffix.into_iter().rev() {
            resolved.push(part);
        }
        resolved
    } else {
        base
    }
}

fn is_known_daily_data_root(candidate: &Path) -> bool {
    let resolved = canonical_or_lexical(candidate);
    let mut protected_roots = Vec::new();
    if let Some(home) = std::env::var_os("HOME").filter(|v| !v.is_empty()) {
        let home = PathBuf::from(home);
        protected_roots.push(home.join("Library/Application Support/Trove"));
        protected_roots.push(home.join(".local/share/trove"));
    }
    if let Some(xdg) = std::env::var_os("XDG_DATA_HOME").filter(|v| !v.is_empty()) {
        protected_roots.push(PathBuf::from(xdg).join("trove"));
    }
    protected_roots.into_iter().any(|root| {
        let protected = canonical_or_lexical(&root);
        resolved == protected || resolved.starts_with(&protected)
    })
}

fn validate_rehearsal_target_root(target_root: &Path) -> Result<PathBuf> {
    let raw = target_root
        .to_str()
        .ok_or(Error::Invalid("--target-root must be valid UTF-8"))?;
    if raw.trim().is_empty() || raw.contains('\0') {
        return Err(Error::Invalid("--target-root must not be empty"));
    }
    if is_known_daily_data_root(target_root) {
        return Err(Error::Invalid(
            "migrate-rehearsal refuses default or live daily Trove data roots",
        ));
    }
    // Refuse if target_root or any existing ancestor directory already hosts a Trove library.
    let resolved = canonical_or_lexical(target_root);
    for ancestor in resolved.ancestors() {
        if ancestor.is_dir() && looks_like_live_library_dir(ancestor) {
            return Err(Error::Invalid(
                "migrate-rehearsal refuses existing library or live root",
            ));
        }
    }
    match fs::symlink_metadata(target_root) {
        Ok(meta) => {
            if meta.file_type().is_symlink() || !meta.is_dir() {
                return Err(Error::Invalid(
                    "--target-root must be an empty directory or absent path",
                ));
            }
            let mut entries = fs::read_dir(target_root)?;
            if entries.next().is_some() {
                return Err(Error::Invalid(
                    "migrate-rehearsal requires an empty --target-root; refusing non-empty directory",
                ));
            }
            // FileHost::initialize rejects even an existing empty directory; initialize inside a
            // dedicated child directory within the verified empty target root.
            Ok(target_root.join("rehearsal-library"))
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(target_root.to_path_buf()),
        Err(err) => Err(err.into()),
    }
}

fn connect_error_code_name(code: weft_core::ErrorCode) -> String {
    format!("{code:?}").to_ascii_lowercase()
}

fn validate_workspace_arg(workspace: &str) -> Result<()> {
    if workspace.is_empty() || workspace.len() > 128 || workspace.contains('\0') {
        return Err(Error::Invalid("--workspace must be 1..=128 non-NUL bytes"));
    }
    Ok(())
}

fn load_migration_inputs(
    snapshot_path: &Path,
    recovery_path: Option<&Path>,
) -> Result<(LegacyViewSnapshot, Option<WorkspaceRecoveryRecord>)> {
    let snapshot: LegacyViewSnapshot = read_bounded_json_file(
        snapshot_path,
        MAX_SNAPSHOT_JSON_BYTES,
        "invalid legacy view snapshot JSON",
    )?;
    let recovery: Option<WorkspaceRecoveryRecord> = recovery_path
        .map(|path| {
            read_bounded_json_file(
                path,
                MAX_RECOVERY_JSON_BYTES,
                "invalid workspace recovery JSON",
            )
        })
        .transpose()?;
    Ok((snapshot, recovery))
}

fn rehearsal_host_config(data_root: PathBuf) -> Config {
    Config {
        files: weft_file_host::Config {
            data_root,
            ingest: weft_ingest::Config {
                provider_capacity: Default::default(),
                lease_ms: 30_000,
                call_timeout: Duration::from_secs(60),
                max_staging_bytes: 64 * 1024 * 1024,
            },
            log_filter: "error".into(),
        },
        routes: None,
    }
}

async fn evaluate_dry_run(
    library: &Library,
    workspace: &str,
    snapshot: &LegacyViewSnapshot,
    recovery: Option<&WorkspaceRecoveryRecord>,
) -> (DryRunReport, Option<Error>) {
    match migration_tool::dry_run_migration(library, snapshot, recovery).await {
        Ok(dry_run) => (
            DryRunReport {
                ok: true,
                workspace: workspace.to_owned(),
                snapshot_digest: Some(dry_run.plan.snapshot_digest),
                inventory: dry_run.plan.inventory,
                checked_mounts: dry_run.checked_mounts,
                diagnostics: Vec::new(),
            },
            None,
        ),
        Err(primary_err) => {
            let mut checked_mounts = Vec::new();
            let mut diagnostics = Vec::new();
            let (snapshot_digest, inventory) = match migration_tool::plan_migration(snapshot) {
                Ok(plan) => {
                    let store = library.view_store();
                    for entry in &plan.entries {
                        let Some(mount) = &entry.spec.mount else {
                            continue;
                        };
                        match store.validate_mount_subroot(mount, &mount.subroot).await {
                            Ok(_) => {
                                checked_mounts.push(SubrootDryRunEntry {
                                    redacted_id: entry.redacted_id.clone(),
                                    subroot_depth: mount.subroot.len(),
                                    publish: mount.publish,
                                    resolved: true,
                                });
                            }
                            Err(err) => {
                                checked_mounts.push(SubrootDryRunEntry {
                                    redacted_id: entry.redacted_id.clone(),
                                    subroot_depth: mount.subroot.len(),
                                    publish: mount.publish,
                                    resolved: false,
                                });
                                diagnostics.push(DryRunDiagnostic {
                                    redacted_id: Some(entry.redacted_id.clone()),
                                    subroot: mount.subroot.clone(),
                                    code: connect_error_code_name(err.code),
                                    message: err.message.unwrap_or_else(|| {
                                        "subroot resolution failed".into()
                                    }),
                                });
                            }
                        }
                    }
                    (Some(plan.snapshot_digest), plan.inventory)
                }
                Err(_) => (None, migration_tool::inventory_legacy_snapshot(snapshot)),
            };
            if diagnostics.is_empty() {
                diagnostics.push(DryRunDiagnostic {
                    redacted_id: None,
                    subroot: Vec::new(),
                    code: connect_error_code_name(primary_err.code),
                    message: primary_err
                        .message
                        .clone()
                        .unwrap_or_else(|| "migration dry-run failed".into()),
                });
            }
            (
                DryRunReport {
                    ok: false,
                    workspace: workspace.to_owned(),
                    snapshot_digest,
                    inventory,
                    checked_mounts,
                    diagnostics,
                },
                Some(Error::from(primary_err)),
            )
        }
    }
}

fn offline_library_database_url(root: &Path) -> Result<String> {
    let root_meta = fs::symlink_metadata(root)?;
    if root_meta.file_type().is_symlink() || !root_meta.is_dir() {
        return Err(Error::Invalid(
            "--library-root must be an existing library directory",
        ));
    }
    let db_path = root.join("library.sqlite");
    let db_meta = fs::symlink_metadata(&db_path)?;
    if db_meta.file_type().is_symlink() || !db_meta.is_file() || db_meta.len() == 0 {
        return Err(Error::Invalid(
            "--library-root must contain an existing non-empty library.sqlite",
        ));
    }
    let canonical = fs::canonicalize(&db_path)?;
    let url = url::Url::from_file_path(&canonical)
        .map_err(|_| Error::Invalid("invalid --library-root database path"))?;
    // When no non-empty WAL/journal sidecar is present, `immutable=1` prevents SQLite from
    // creating even empty `-wal`/`-shm` sidecars during offline read-only inspection.
    let has_pending_sidecar = ["-wal", "-journal"].iter().any(|suffix| {
        let sidecar = canonical.with_file_name(format!("library.sqlite{suffix}"));
        fs::symlink_metadata(sidecar).is_ok_and(|meta| !meta.is_file() || meta.len() > 0)
    });
    if has_pending_sidecar {
        Ok(format!("sqlite://{}?mode=ro", url.path()))
    } else {
        Ok(format!("sqlite://{}?mode=ro&immutable=1", url.path()))
    }
}

pub(super) async fn execute_migrate_dry_run(
    args: &MigrateDryRunArgs,
) -> Result<(DryRunReport, Option<Error>)> {
    validate_workspace_arg(&args.workspace)?;
    let (snapshot, recovery) = load_migration_inputs(&args.snapshot, args.recovery.as_deref())?;
    match (&args.platform_socket, &args.library_root) {
        (Some(sock), None) => {
            let sock_str = sock
                .to_str()
                .ok_or(Error::Invalid("--platform-socket must be valid UTF-8"))?;
            let client = weft_core::client::Client::unix(sock_str)?;
            let library = Library::new(client.clone(), &args.workspace);
            let outcome =
                evaluate_dry_run(&library, &args.workspace, &snapshot, recovery.as_ref()).await;
            client.close().await;
            Ok(outcome)
        }
        (None, Some(root)) => {
            // Open SQLite directly in strict read-only owner mode WITHOUT starting TroveHost
            // (no route-attempt pruning, no placement recovery, no search warmup writes).
            let db_url = offline_library_database_url(root)?;
            let owner = weft_core::service::Owner::open_existing(&db_url).await?;
            let library = Library::local(owner.clone(), &args.workspace);
            let outcome =
                evaluate_dry_run(&library, &args.workspace, &snapshot, recovery.as_ref()).await;
            owner.close().await?;
            Ok(outcome)
        }
        _ => Err(Error::Invalid(
            "migrate-dry-run requires exactly one of --platform-socket or --library-root",
        )),
    }
}

pub(super) async fn execute_migrate_rehearsal_dry_run(
    args: &MigrateRehearsalArgs,
) -> Result<(DryRunReport, Option<Error>)> {
    validate_workspace_arg(&args.workspace)?;
    let host_root = validate_rehearsal_target_root(&args.target_root)?;
    let (snapshot, recovery) = load_migration_inputs(&args.snapshot, args.recovery.as_deref())?;

    // Pre-flight plan validation BEFORE creating any database or files on disk.
    let _plan = migration_tool::plan_migration(&snapshot)?;

    let host = TroveHost::initialize(rehearsal_host_config(host_root)).await?;
    let outcome = async {
        let library = Library::local(host.files().owner(), &args.workspace);
        let initial_state = library.state().await?;
        if initial_state.head != 0 || initial_state.change_head != 0 {
            return Err(Error::Invalid(
                "migrate-rehearsal target workspace already contains data",
            ));
        }
        let existing_views = library.view_store().list(String::new(), 1).await?;
        if !existing_views.entries.is_empty() {
            return Err(Error::Invalid(
                "migrate-rehearsal target workspace already contains views",
            ));
        }
        Ok(evaluate_dry_run(&library, &args.workspace, &snapshot, recovery.as_ref()).await)
    }
    .await;
    Error::combine(outcome, host.close().await)
}

pub(super) async fn execute_migrate_rehearsal(args: &MigrateRehearsalArgs) -> Result<RehearsalReport> {
    validate_workspace_arg(&args.workspace)?;
    let host_root = validate_rehearsal_target_root(&args.target_root)?;
    let (snapshot, recovery) = load_migration_inputs(&args.snapshot, args.recovery.as_deref())?;

    // Pre-flight inventory and validation BEFORE creating any database or files on disk.
    let plan = migration_tool::plan_migration(&snapshot)?;
    let inventory = plan.inventory;

    let host = TroveHost::initialize(rehearsal_host_config(host_root)).await?;
    let result = async {
        let library = Library::local(host.files().owner(), &args.workspace);
        let initial_state = library.state().await?;
        if initial_state.head != 0 || initial_state.change_head != 0 {
            return Err(Error::Invalid(
                "migrate-rehearsal target workspace already contains data",
            ));
        }
        let existing_views = library.view_store().list(String::new(), 1).await?;
        if !existing_views.entries.is_empty() {
            return Err(Error::Invalid(
                "migrate-rehearsal target workspace already contains views",
            ));
        }
        // M02 pre-publish dry-run gate: validate recovery refs and live subroot resolution
        // BEFORE writing or publishing any `trove:view` items.
        let (dry_report, dry_error) =
            evaluate_dry_run(&library, &args.workspace, &snapshot, recovery.as_ref()).await;
        if let Some(error) = dry_error {
            if let Ok(encoded) = serde_json::to_string(&dry_report) {
                eprintln!("{encoded}");
            }
            return Err(error);
        }
        let receipt =
            migration_tool::execute_migration(&library, &snapshot, recovery.as_ref()).await?;
        let replay =
            migration_tool::execute_migration(&library, &snapshot, recovery.as_ref()).await?;
        let idempotent_replay_verified = replay.id_map == receipt.id_map
            && (snapshot.entries.is_empty() || replay.idempotent_replay);
        if !idempotent_replay_verified {
            return Err(Error::Invalid(
                "migrate-rehearsal idempotent replay check failed",
            ));
        }
        let reconciliation =
            migration_tool::reconcile_migration(&library, &snapshot, &receipt, &[]).await?;
        if !reconciliation.is_clean() {
            return Err(Error::Invalid(
                "migrate-rehearsal reconciliation reported mismatches",
            ));
        }
        Ok(RehearsalReport {
            workspace: args.workspace.clone(),
            inventory,
            checked_mounts: dry_report.checked_mounts,
            receipt,
            idempotent_replay_verified,
            reconciliation,
        })
    }
    .await;
    Error::combine(result, host.close().await)
}

#[cfg(target_os = "macos")]
const STALE_VIEW_OPEN_MAX_ATTEMPTS: usize = 8;

#[cfg(target_os = "macos")]
async fn retry_stale_view<T, F, Fut>(
    max_attempts: usize,
    base_delay: Duration,
    mut op: F,
) -> Result<T>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = std::result::Result<T, StaleViewError>>,
{
    let attempts = max_attempts.max(1);
    let mut attempt = 0usize;
    loop {
        attempt += 1;
        match op().await {
            Ok(value) => return Ok(value),
            Err(StaleViewError::Connect(err))
                if err.code == ErrorCode::Aborted && attempt < attempts =>
            {
                tokio::time::sleep(base_delay.saturating_mul(attempt as u32)).await;
            }
            Err(StaleViewError::Connect(err)) => return Err(Error::from(err)),
            Err(StaleViewError::Invalid(msg)) => return Err(Error::Invalid(msg)),
        }
    }
}

#[cfg(target_os = "macos")]
enum StaleViewError {
    Connect(ConnectError),
    Invalid(&'static str),
}

#[cfg(target_os = "macos")]
impl From<ConnectError> for StaleViewError {
    fn from(error: ConnectError) -> Self {
        Self::Connect(error)
    }
}

#[cfg(target_os = "macos")]
const RATED_VIEW_ID: &str = "trove:rated";
#[cfg(target_os = "macos")]
const DATE_TYPE_VIEW_ID: &str = "trove:date_type";
#[cfg(target_os = "macos")]
const NATIVE_VIEW_ID: &str = "trove:native";
#[cfg(target_os = "macos")]
const SIMILAR_MEDIA_VIEW_ID: &str = "trove:similar_media";
#[cfg(target_os = "macos")]
const OBJECTS_VIEW_ID: &str = "trove:objects";

#[cfg(target_os = "macos")]
fn is_rated_view(name: &str, view_id: Option<&str>) -> bool {
    name.eq_ignore_ascii_case("rated")
        || view_id.is_some_and(|id| {
            id == RATED_VIEW_ID || id.ends_with(":rated") || id.contains(":rated:")
        })
}

#[cfg(target_os = "macos")]
fn is_foreground_partitioned_view(name: &str, view_id: Option<&str>) -> bool {
    name.eq_ignore_ascii_case("date-type")
        || name.eq_ignore_ascii_case("native")
        || name.eq_ignore_ascii_case("similar-media")
        || matches!(
            view_id,
            Some(DATE_TYPE_VIEW_ID | NATIVE_VIEW_ID | SIMILAR_MEDIA_VIEW_ID)
        )
}

#[cfg(target_os = "macos")]
fn is_objects_view(name: &str, view_id: Option<&str>) -> bool {
    name == "_objects" || view_id == Some(OBJECTS_VIEW_ID)
}

/// Rank views for initial publication and mount startup:
/// 0: lightweight `rated` views publish first,
/// 1: high-frequency partitioned views (`date-type`, `native`) publish ahead of heavy views,
/// 2: `imported-file` and custom background views,
/// 3: heaviest `_objects` view publishes last.
#[cfg(target_os = "macos")]
fn publication_priority(name: &str, view_id: Option<&str>) -> u8 {
    if is_rated_view(name, view_id) {
        0
    } else if is_foreground_partitioned_view(name, view_id) {
        1
    } else if is_objects_view(name, view_id) {
        3
    } else {
        2
    }
}

#[cfg(target_os = "macos")]
fn order_for_publication<'a>(
    selections: &'a [Selection],
    view_ids: &[Option<String>],
) -> Vec<&'a Selection> {
    let mut indexed: Vec<(usize, &'a Selection, Option<&str>)> = selections
        .iter()
        .enumerate()
        .map(|(idx, selection)| {
            let view_id = view_ids.get(idx).and_then(|id| id.as_deref());
            (idx, selection, view_id)
        })
        .collect();
    indexed.sort_by_key(|(idx, selection, view_id)| {
        (publication_priority(&selection.name, *view_id), *idx)
    });
    indexed
        .into_iter()
        .map(|(_, selection, _)| selection)
        .collect()
}

#[cfg(target_os = "macos")]
#[derive(Debug, PartialEq, Eq)]
enum BoundaryAction {
    KeepCurrent,
    HotSwap { current_generation_id: String },
    InitialPublish,
}

#[cfg(target_os = "macos")]
fn classify_boundary(
    generations: &[DerivedGeneration],
    boundary_id: &str,
    parent: OccurrenceId,
    name: &str,
    encoded: &DerivedPlan,
) -> Result<BoundaryAction> {
    if let Some(current) = generations.iter().find(|generation| {
        generation.boundary_id == boundary_id && generation.phase == DerivedPhase::Current
    }) {
        // Parent, directory name, format, and directory root stay pinned to the
        // existing mount boundary. A changed compiled plan digest hot-swaps the
        // boundary atomically to a new generation without mutating media items.
        if current.parent != parent
            || current.name != name
            || current.binding.plan.format != encoded.format
            || current.binding.plan.root != encoded.root
        {
            return Err(Error::Invalid(
                "--view differs from its existing mount boundary",
            ));
        }
        if current.binding.plan.digest == encoded.digest {
            return Ok(BoundaryAction::KeepCurrent);
        }
        return Ok(BoundaryAction::HotSwap {
            current_generation_id: current.binding.generation_id.clone(),
        });
    }
    if generations
        .iter()
        .any(|generation| generation.boundary_id == boundary_id)
    {
        return Err(Error::Invalid("view publication is not settled"));
    }
    Ok(BoundaryAction::InitialPublish)
}

#[cfg(target_os = "macos")]
#[derive(Debug, PartialEq, Eq)]
pub(super) struct Selection {
    pub(super) item_id: String,
    name: String,
    path: Vec<String>,
}

#[cfg(target_os = "macos")]
pub(super) fn parse(values: &[String], manages_files: bool) -> Result<Vec<Selection>> {
    let available = weft_mount_catalog::MAX_DERIVED_BOUNDARIES - usize::from(manages_files);
    if values.len() > available {
        return Err(Error::Invalid(
            "selected views exceed the mount's directory limit",
        ));
    }
    let mut ids = BTreeSet::new();
    let mut names = BTreeSet::new();
    values
        .iter()
        .map(|value| {
            let (id, name) = value
                .split_once('=')
                .ok_or(Error::Invalid("--view requires ID=NAME"))?;
            let mut components = id.split('/');
            let item_id = uuid::Uuid::parse_str(components.next().unwrap_or_default())
                .map_err(|_| Error::Invalid("--view requires a view Item UUID"))?
                .to_string();
            let path = components
                .map(|component| {
                    if component.is_empty()
                        || component.contains('\\')
                        || component.chars().any(char::is_control)
                    {
                        return Err(Error::Invalid("--view path requires directory components"));
                    }
                    normalize_name(component)
                        .map_err(|_| Error::Invalid("--view path requires directory components"))
                })
                .collect::<Result<Vec<_>>>()?;
            if path.len() > 256 {
                return Err(Error::Invalid("--view path exceeds directory depth"));
            }
            if name.trim().is_empty() || name.contains('\\') || name.chars().any(char::is_control) {
                return Err(Error::Invalid("--view requires a directory component"));
            }
            let name = normalize_name(name)
                .map_err(|_| Error::Invalid("--view requires a directory component"))?;
            if manages_files && name == trove_host::mount::RECENTLY_DELETED_NAME {
                return Err(Error::Invalid(
                    "--view name is reserved for recently deleted files",
                ));
            }
            if !ids.insert(item_id.clone()) {
                return Err(Error::Invalid("duplicate --view Item UUID"));
            }
            if !names.insert(name.clone()) {
                return Err(Error::Invalid("duplicate --view directory name"));
            }
            Ok(Selection {
                item_id,
                name,
                path,
            })
        })
        .collect()
}

#[cfg(target_os = "macos")]
pub(super) async fn publish(
    host: &TroveHost,
    mounted: &Mounted,
    workspace_id: &str,
    selections: &[Selection],
    progress: Option<&ProgressEmitter>,
) -> Result<()> {
    if selections.is_empty() {
        // Preserve existing boundaries, but check their renderer digests
        // before handing them back to the incremental refresh worker.
        host.reconcile_view_rules().await?;
        return Ok(());
    }
    let files = host.files();
    let library = Library::local(files.owner(), workspace_id);
    let runtime_providers = host.management().provider_views().await;
    let catalog = CatalogStore::open(&files.platform())
        .await
        .map_err(weft_file_host::Error::from)?;
    let mount_id = &mounted.info.session.mount_id;
    let parent = OccurrenceId(mounted.info.root.entry.occurrence_id);
    let mut generations = catalog
        .derived_generations(mount_id)
        .await
        .map_err(weft_file_host::Error::from)?;

    // Resolve `trove:view` identities and enforce §05 publishability up front so we can
    // unpublish removed views (e.g. `_objects` omitted from `--view`) before
    // publishing foreground views (`rated`, `date-type`, `native`) ahead of
    // heavy views (`imported-file`).
    let mut view_ids = Vec::with_capacity(selections.len());
    let mut selected_boundaries = BTreeSet::new();
    for selection in selections {
        let record = library.view_store().get(selection.item_id.clone()).await?;
        let mount = derived::publishable_mount(&record)?;
        view_ids.push(Some(mount.definition.identity.id.clone()));
        let boundary_id = host
            .management()
            .store
            .reserve_named_uuid(identity_key(
                b"boundary",
                mount_id,
                parent,
                &selection.item_id,
            ))
            .await?;
        selected_boundaries.insert(boundary_id);
    }
    let mut unpublished_any = false;
    for generation in &generations {
        if generation.phase == DerivedPhase::Current
            && generation.parent == parent
            && generation.binding.plan.format == derived::FORMAT
            && !selected_boundaries.contains(&generation.boundary_id)
            && host.unpublish_view(generation.boundary_id.clone()).await?
        {
            tracing::info!(
                target: "trove::views",
                operation = "derived_unpublish",
                view_key = derived::observation_key(&generation.boundary_id),
                generation_key = derived::observation_key(&generation.binding.generation_id),
                "unpublished unselected view boundary"
            );
            unpublished_any = true;
        }
    }
    if unpublished_any {
        generations = catalog
            .derived_generations(mount_id)
            .await
            .map_err(weft_file_host::Error::from)?;
    }
    let ordered = order_for_publication(selections, &view_ids);
    let total = ordered.len();
    let queued = Instant::now();

    for (index, selection) in ordered.into_iter().enumerate() {
        let started = Instant::now();
        if let Some(emitter) = progress {
            emitter.emit(ProgressUpdate {
                phase: "publishing_views",
                view: Some(&selection.name),
                items_done: index as u64,
                pages_done: total as u64,
                pending: u32::try_from(total - index).unwrap_or(u32::MAX),
                cursor: ProgressCursor::PublishingView {
                    index: index + 1,
                    total,
                    done: false,
                },
            })?;
        }
        let record = library.view_store().get(selection.item_id.clone()).await?;
        let mount = derived::publishable_mount(&record)?;
        let mount_digest = mount.mount_plan_digest()?;
        let merged_providers =
            derived::overlay_runtime_providers(&mount.definition.providers, &runtime_providers);
        let effective_path = derived::compose_effective_path(&mount.subroot, &selection.path);
        let (plan, directory) = retry_stale_view(
            STALE_VIEW_OPEN_MAX_ATTEMPTS,
            Duration::from_millis(50),
            || {
                let library = &library;
                let effective_path = &effective_path;
                let mount_subroot = &mount.subroot;
                let merged_providers = &merged_providers;
                async move {
                    let views = library.view_store();
                    let map_subroot_err = |err: ConnectError| {
                        if err.code == ErrorCode::NotFound {
                            StaleViewError::Invalid("--view path does not exist")
                        } else if err.code == ErrorCode::FailedPrecondition {
                            StaleViewError::Invalid("--view path is not a directory")
                        } else {
                            StaleViewError::Connect(err)
                        }
                    };
                    let (plan, mut directory) = views
                        .open_mount_effective_root(
                            selection.item_id.clone(),
                            Some(merged_providers.as_slice()),
                        )
                        .await
                        .map_err(map_subroot_err)?;
                    if effective_path != mount_subroot {
                        directory = views
                            .resolve_subroot(&plan, effective_path)
                            .await
                            .map_err(map_subroot_err)?;
                    }
                    Ok((plan, directory))
                }
            },
        )
        .await?;
        let encoded = derived::mount_plan_for_view(
            &plan,
            &directory,
            &selection.item_id,
            &mount.subroot,
            &selection.path,
        )
        .map_err(weft_file_host::Error::from)?;
        let boundary_id = host
            .management()
            .store
            .reserve_named_uuid(identity_key(
                b"boundary",
                mount_id,
                parent,
                &selection.item_id,
            ))
            .await?;
        // Clean up any orphaned `phase='preparing'` rows strictly scoped to this
        // boundary (safe even when `Current` exists because `MountHost` holds the
        // per-boundary lock non-blockingly and skips active compilations).
        let has_preparing = generations
            .iter()
            .any(|row| row.boundary_id == boundary_id && row.phase == DerivedPhase::Preparing);
        if has_preparing && host.cleanup_orphan_view_preparations(&boundary_id).await? > 0 {
            generations = catalog
                .derived_generations(mount_id)
                .await
                .map_err(weft_file_host::Error::from)?;
        }
        // If this exact persisted `trove:view` boundary changed its effective subroot,
        // withdraw the old root first so a fresh generation with the new root can publish.
        let mut rebind_previous_gen = None;
        if let Some(previous_root_row) = generations.iter().find(|row| {
            row.boundary_id == boundary_id
                && row.phase == DerivedPhase::Current
                && row.parent == parent
                && row.name == selection.name
                && row.binding.plan.format == derived::FORMAT
                && row.binding.plan.root != encoded.root
                && derived::stored_view_item_id(&row.binding.plan).as_deref()
                    == Some(selection.item_id.as_str())
        }) {
            let prev_gen_id = previous_root_row.binding.generation_id.clone();
            if host.unpublish_view(boundary_id.clone()).await? {
                rebind_previous_gen = Some(prev_gen_id);
                generations = catalog
                    .derived_generations(mount_id)
                    .await
                    .map_err(weft_file_host::Error::from)?;
            }
        }
        let desired_mount = weft_mount_catalog::DerivedMount {
            boundary_id: boundary_id.clone(),
            parent,
            name: selection.name.clone(),
            plan: encoded.clone(),
        };
        let view_key = derived::observation_key(&boundary_id);
        let current = generations
            .iter()
            .find(|row| row.boundary_id == boundary_id && row.phase == DerivedPhase::Current);
        let can_defer = current
            .is_some_and(|row| derived::can_defer_startup_rule_switch(&row.binding.plan, &plan));
        let generation_key =
            current.map(|row| derived::observation_key(&row.binding.generation_id));
        let change_head = current.map(|row| row.binding.input.version.change_head);
        let action_label = match classify_boundary(
            &generations,
            &boundary_id,
            parent,
            &selection.name,
            &encoded,
        )? {
            BoundaryAction::KeepCurrent => "keep_current",
            BoundaryAction::HotSwap {
                current_generation_id,
            } => {
                let previous =
                    current.ok_or(Error::Invalid("view has no current generation"))?;
                match host.resume_startup_view(previous, &desired_mount).await? {
                    None => "keep_current",
                    Some(_) if can_defer => {
                        host.notify_view_rule_change();
                        "defer_rule_switch"
                    }
                    Some(stamp) => {
                        let operation_id = host
                            .management()
                            .store
                            .reserve_named_uuid(swap_operation_key(
                                mount_id,
                                parent,
                                &boundary_id,
                                &current_generation_id,
                                &encoded.digest,
                            ))
                            .await?;
                        host.publish_view(derived::Publication {
                            operation_id,
                            boundary_id,
                            parent,
                            name: selection.name.clone(),
                            plan,
                            directory,
                            expected: Some(stamp),
                            view_item_id: Some(selection.item_id.clone()),
                            subroot: mount.subroot.clone(),
                            selection_path: selection.path.clone(),
                        })
                        .await?;
                        "hot_swap"
                    }
                }
            }
            BoundaryAction::InitialPublish => {
                let operation_key = match &rebind_previous_gen {
                    Some(prev_gen_id) => swap_operation_key(
                        mount_id,
                        parent,
                        &boundary_id,
                        prev_gen_id,
                        &encoded.digest,
                    ),
                    None => identity_key(b"publication", mount_id, parent, &selection.item_id),
                };
                host.publish_view(derived::Publication {
                    operation_id: host
                        .management()
                        .store
                        .reserve_named_uuid(operation_key)
                        .await?,
                    boundary_id,
                    parent,
                    name: selection.name.clone(),
                    plan,
                    directory,
                    expected: None,
                    view_item_id: Some(selection.item_id.clone()),
                    subroot: mount.subroot.clone(),
                    selection_path: selection.path.clone(),
                })
                .await?;
                if rebind_previous_gen.is_some() {
                    "rebind_subroot"
                } else {
                    "initial_publish"
                }
            }
        };
        tracing::info!(
            target: "trove::views",
            operation = "derived_startup",
            view = derived::view_category(&mount.definition.identity.id),
            view_key, previous_generation_key = generation_key, previous_change_head = change_head,
            plan_key = derived::observation_key(&encoded.digest),
            mount_plan_key = derived::observation_key(&mount_digest),
            queue_ms = started.duration_since(queued).as_millis(),
            action = action_label,
            elapsed_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
            order_index = index + 1,
            total_views = total,
            "resolved startup view boundary"
        );
        if let Some(emitter) = progress {
            emitter.emit(ProgressUpdate {
                phase: "publishing_views",
                view: Some(&selection.name),
                items_done: (index + 1) as u64,
                pages_done: total as u64,
                pending: u32::try_from(total - index - 1).unwrap_or(u32::MAX),
                cursor: ProgressCursor::PublishingView {
                    index: index + 1,
                    total,
                    done: true,
                },
            })?;
        }
    }
    Ok(())
}

#[cfg(target_os = "macos")]
fn identity_key(domain: &[u8], mount_id: &str, parent: OccurrenceId, item_id: &str) -> [u8; 32] {
    let mut digest = Sha256::new();
    digest.update(b"trove-daemon:view:v1\0");
    for part in [domain, mount_id.as_bytes(), item_id.as_bytes()] {
        digest.update((part.len() as u64).to_be_bytes());
        digest.update(part);
    }
    digest.update(parent.0.to_be_bytes());
    digest.finalize().into()
}

#[cfg(target_os = "macos")]
fn swap_operation_key(
    mount_id: &str,
    parent: OccurrenceId,
    boundary_id: &str,
    current_generation_id: &str,
    target_digest: &str,
) -> [u8; 32] {
    let mut digest = Sha256::new();
    digest.update(b"trove-daemon:view:swap:v1\0");
    for part in [
        mount_id.as_bytes(),
        boundary_id.as_bytes(),
        current_generation_id.as_bytes(),
        target_digest.as_bytes(),
    ] {
        digest.update((part.len() as u64).to_be_bytes());
        digest.update(part);
    }
    digest.update(parent.0.to_be_bytes());
    digest.finalize().into()
}

#[cfg(test)]
#[path = "views/tests.rs"]
mod tests;
