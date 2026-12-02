//! Explicit product adoption of an already closed current FileHost layout.
use super::{Failure, Result, source::Source};
use serde::{Deserialize, Serialize};
use std::{
    fs::{self, File, OpenOptions},
    io::{Read, Write},
    os::unix::fs::OpenOptionsExt,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use trove_host::{Config, JobBudget, TroveHost};
use trove_management::ManagementStore;
use weft_core::items::{ItemSpaceKey, ItemSpaceState};
use weft_file_host::FileHost;
use weft_storage::{
    Store,
    sea_orm::{
        ConnectionTrait, DatabaseTransaction, TransactionTrait,
        sea_query::{Alias, Expr, ExprTrait, LikeExpr, Query, SelectStatement},
    },
};

const MARKER: &str = "stash-import.json";
pub const FORMAT: &str = "stash-schema45-v2";
// Retain every selected source-file representation and its replayable receipt:
// 125 archives + 5077 image files + 553 scenes = 5755 jobs. Do not deduplicate
// distinct image-file identities by their shared Image ID or compact receipts.
pub const JOB_BUDGET: u32 = 8192;

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Marker {
    format: String,
    snapshot_sha256: String,
    pub workspace: String,
    cas_root: PathBuf,
    external_cas: bool,
    node_id: String,
    space_epoch: String,
}

pub fn config(root: &Path) -> Config {
    Config {
        files: weft_file_host::Config {
            data_root: root.to_owned(),
            log_filter: "off".into(),
            ingest: weft_ingest::Config {
                provider_capacity: Default::default(),
                lease_ms: 30_000,
                call_timeout: Duration::from_secs(300),
                max_staging_bytes: 64 * 1024 * 1024 * 1024,
            },
        },
        routes: None,
    }
}

/// Explicit maintenance of physical indexes on the already validated layout.
/// Normal host open remains validation-only, and incompatible layouts are
/// rejected before any index DDL by the storage schema owner.
pub async fn prepare_query_indexes(host: &TroveHost) -> Result<()> {
    let platform = host.files().platform();
    let tx = platform
        .connection()
        .begin()
        .await
        .map_err(|_| Failure("query_indexes_begin"))?;
    match weft_storage::items::create_schema(&tx).await {
        Ok(()) => tx
            .commit()
            .await
            .map_err(|_| Failure("query_indexes_commit")),
        Err(_) => match tx.rollback().await {
            Ok(()) => Err(Failure("query_indexes")),
            Err(_) => Err(Failure("query_indexes_and_rollback")),
        },
    }
}

fn directory(root: &Path) -> Result<bool> {
    if !root.is_absolute() {
        return Err(Failure("absolute_target_required"));
    }
    match fs::symlink_metadata(root) {
        Ok(metadata) if metadata.is_dir() && !metadata.file_type().is_symlink() => Ok(true),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
        _ => Err(Failure("target_directory")),
    }
}

fn canonical_cas(path: &Path) -> Result<PathBuf> {
    if !path.is_absolute() {
        return Err(Failure("absolute_cas_required"));
    }
    let metadata = fs::symlink_metadata(path).map_err(|_| Failure("cas_directory"))?;
    if !metadata.is_dir() || metadata.file_type().is_symlink() {
        return Err(Failure("cas_directory"));
    }
    fs::canonicalize(path).map_err(|_| Failure("cas_directory"))
}

fn read_marker(root: &Path, source: &Source) -> Result<Marker> {
    let path = root.join(MARKER);
    let metadata = super::source::regular(&path).map_err(|_| Failure("target_marker"))?;
    if metadata.len() > 8192 {
        return Err(Failure("target_marker"));
    }
    let mut data = Vec::new();
    File::open(path)
        .and_then(|file| file.take(8193).read_to_end(&mut data))
        .map_err(|_| Failure("target_marker"))?;
    let marker: Marker = serde_json::from_slice(&data).map_err(|_| Failure("target_marker"))?;
    if marker.format != FORMAT || marker.snapshot_sha256 != source.snapshot() {
        return Err(Failure("source_binding_mismatch"));
    }
    if canonical_cas(&marker.cas_root)? != marker.cas_root {
        return Err(Failure("cas_binding_mismatch"));
    }
    Ok(marker)
}

fn write_marker(root: &Path, marker: &Marker) -> Result<()> {
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(root.join(MARKER))
        .map_err(|_| Failure("target_marker"))?;
    let bytes = serde_json::to_vec(marker).map_err(|_| Failure("encode"))?;
    file.write_all(&bytes)
        .and_then(|()| file.sync_all())
        .map_err(|_| Failure("target_marker"))?;
    File::open(root)
        .and_then(|file| file.sync_all())
        .map_err(|_| Failure("target_marker"))
}

// Reading an absent workspace must not create one while checking an adoption.
async fn existing_space_in(tx: &DatabaseTransaction, workspace: &str) -> Result<ItemSpaceState> {
    let state = Store::item_state_in_transaction(
        tx,
        &ItemSpaceKey {
            app_id: "trove".into(),
            workspace_id: workspace.into(),
        },
    )
    .await
    .map_err(|_| Failure("workspace_binding_mismatch"))?;
    if state.pending != 0 {
        return Err(Failure("target_pending"));
    }
    Ok(state)
}

async fn existing_space(platform: &Store, workspace: &str) -> Result<ItemSpaceState> {
    let tx = platform
        .connection()
        .begin()
        .await
        .map_err(|_| Failure("target_state"))?;
    let state = existing_space_in(&tx, workspace).await;
    let closed = tx
        .rollback()
        .await
        .map_err(|_| Failure("target_state_close"));
    match (state, closed) {
        (Ok(state), Ok(())) => Ok(state),
        (Err(error), Ok(())) | (Ok(_), Err(error)) => Err(error),
        (Err(_), Err(_)) => Err(Failure("target_state_and_close")),
    }
}

async fn verify(files: &FileHost, marker: &Marker) -> Result<()> {
    if files
        .platform()
        .identity()
        .await
        .map_err(|_| Failure("target_identity"))?
        != marker.node_id
        || existing_space(&files.platform(), &marker.workspace)
            .await?
            .epoch
            != marker.space_epoch
        || canonical_cas(files.cas_root())? != marker.cas_root
    {
        return Err(Failure("target_binding_mismatch"));
    }
    Ok(())
}

pub async fn open_target(
    root: &Path,
    source: &Source,
    allow_create: bool,
) -> Result<(Arc<TroveHost>, Marker)> {
    source.check()?;
    let job_budget = JobBudget::new(JOB_BUDGET).map_err(|_| Failure("target_job_budget"))?;
    if directory(root)? {
        let marker = read_marker(root, source)?;
        let host = if marker.external_cas {
            TroveHost::open_with_job_budget(config(root), Some(marker.cas_root.clone()), job_budget)
                .await
        } else {
            if canonical_cas(&root.join("cas"))? != marker.cas_root {
                return Err(Failure("cas_binding_mismatch"));
            }
            TroveHost::open_with_job_budget(config(root), None, job_budget).await
        }
        .map_err(|_| Failure("host_open"))?;
        if let Err(error) = verify(&host.files(), &marker).await {
            return match host.close().await {
                Ok(()) => Err(error),
                Err(_) => Err(Failure("target_binding_and_host_close")),
            };
        }
        Ok((host, marker))
    } else {
        if !allow_create {
            return Err(Failure("target_missing"));
        }
        let host = TroveHost::initialize_with_job_budget(config(root), None, job_budget)
            .await
            .map_err(|_| Failure("host_initialize"))?;
        let result = async {
            let workspace = format!("stash-{}", source.snapshot());
            let state = host
                .files()
                .platform()
                .item_state(&ItemSpaceKey {
                    app_id: "trove".into(),
                    workspace_id: workspace.clone(),
                })
                .await
                .map_err(|_| Failure("target_state"))?;
            let marker = Marker {
                format: FORMAT.into(),
                snapshot_sha256: source.snapshot().into(),
                workspace,
                cas_root: canonical_cas(host.files().cas_root())?,
                external_cas: false,
                node_id: host
                    .files()
                    .platform()
                    .identity()
                    .await
                    .map_err(|_| Failure("target_identity"))?,
                space_epoch: state.epoch,
            };
            write_marker(root, &marker)?;
            Ok(marker)
        }
        .await;
        match result {
            Ok(marker) => Ok((host, marker)),
            Err(error) => match host.close().await {
                Ok(()) => Err(error),
                Err(_) => Err(Failure("target_marker_and_host_close")),
            },
        }
    }
}

/// Bind an inspected snapshot to an already current replica without
/// initializing another workspace or rewriting the replica's peer state.
pub async fn bind_replica(
    root: &Path,
    source: &Source,
    workspace: &str,
    expected_owner: &str,
    external_cas: Option<&Path>,
) -> Result<(Arc<TroveHost>, Marker)> {
    source.check()?;
    if !directory(root)? {
        return Err(Failure("target_missing"));
    }
    let local_cas = root.join("cas");
    let cas_root = canonical_cas(external_cas.unwrap_or(&local_cas))?;
    match fs::symlink_metadata(root.join(MARKER)) {
        Ok(_) => {
            let marker = read_marker(root, source)?;
            if marker.workspace != workspace
                || marker.node_id != expected_owner
                || marker.cas_root != cas_root
                || marker.external_cas != external_cas.is_some()
            {
                return Err(Failure("replica_binding_mismatch"));
            }
            return open_target(root, source, false).await;
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(_) => return Err(Failure("target_marker")),
    }

    let database = root.join("library.sqlite");
    super::source::regular(&database).map_err(|_| Failure("replica_missing_database"))?;
    let url = url::Url::from_file_path(&database).map_err(|_| Failure("replica_database_path"))?;
    let store = Store::open_existing(&format!("sqlite:{}?mode=ro", &url.as_str()[5..]))
        .await
        .map_err(|_| Failure("replica_database_open"))?;
    let checked = async {
        verify_replica_identity(&store, expected_owner).await?;
        existing_space(&store, workspace).await
    }
    .await;
    let closed = store
        .close()
        .await
        .map_err(|_| Failure("replica_database_close"));
    let initial = checked?;
    closed?;

    let host = TroveHost::open_with_job_budget(
        config(root),
        external_cas.map(|_| cas_root.clone()),
        JobBudget::new(JOB_BUDGET).map_err(|_| Failure("target_job_budget"))?,
    )
    .await
    .map_err(|_| Failure("host_open"))?;
    let marker = Marker {
        format: FORMAT.into(),
        snapshot_sha256: source.snapshot().into(),
        workspace: workspace.into(),
        cas_root,
        external_cas: external_cas.is_some(),
        node_id: expected_owner.into(),
        space_epoch: initial.epoch,
    };
    let prepared = async {
        verify(&host.files(), &marker).await?;
        source.check()?;
        write_marker(root, &marker)
    }
    .await;
    if let Err(error) = prepared {
        return match host.close().await {
            Ok(()) => Err(error),
            Err(_) => Err(Failure("replica_binding_and_host_close")),
        };
    }
    Ok((host, marker))
}

async fn verify_replica_identity(platform: &Store, expected_owner: &str) -> Result<()> {
    let identity = platform
        .identity()
        .await
        .map_err(|_| Failure("target_identity"))?;
    if identity != expected_owner {
        return Err(Failure("replica_binding_mismatch"));
    }
    Ok(())
}

fn first_table_matching(name: Expr) -> SelectStatement {
    Query::select()
        .column(Alias::new("name"))
        .from(Alias::new("sqlite_schema"))
        .and_where(Expr::col(Alias::new("type")).eq("table"))
        .and_where(name)
        .limit(1)
        .to_owned()
}

async fn require_bare_product(db: &impl ConnectionTrait) -> Result<()> {
    let name =
        Expr::col(Alias::new("name")).like(LikeExpr::new("trove!_management!_%").escape('!'));
    if db
        .query_one(&first_table_matching(name))
        .await
        .map_err(|_| Failure("adopt_product_schema"))?
        .is_some()
    {
        return Err(Failure("adopt_bare_product_required"));
    }
    Ok(())
}

async fn prepare_ingest(store: &Store, workspace: &str) -> Result<()> {
    let tx = store
        .connection()
        .begin()
        .await
        .map_err(|_| Failure("adopt_file_host_open"))?;
    let initialized = async {
        existing_space_in(&tx, workspace).await?;
        require_bare_product(&tx).await?;
        let name = Expr::col(Alias::new("name"));
        let ingest = name
            .clone()
            .like(LikeExpr::new("weft!_ingest!_%").escape('!'));
        let publication = name.like(LikeExpr::new("weft!_publication!_%").escape('!'));
        if tx
            .query_one(&first_table_matching(ingest.or(publication)))
            .await
            .map_err(|_| Failure("adopt_file_host_open"))?
            .is_some()
        {
            // FileHost validates an existing domain, including a partial one.
            return Ok(false);
        }
        weft_ingest::JobStore::ensure_schema(&tx)
            .await
            .map_err(|_| Failure("adopt_file_host_open"))?;
        Ok(true)
    }
    .await;
    match initialized {
        Ok(true) => tx
            .commit()
            .await
            .map_err(|_| Failure("adopt_file_host_open")),
        unchanged => {
            tx.rollback()
                .await
                .map_err(|_| Failure("adopt_file_host_open"))?;
            unchanged.map(|_| ())
        }
    }
}

async fn ensure_bare_ingest_schema(root: &Path, workspace: &str) -> Result<()> {
    let absolute = std::path::absolute(root).map_err(|_| Failure("adopt_file_host_open"))?;
    let lock_path = absolute.join("host.lock");
    super::source::regular(&lock_path).map_err(|_| Failure("adopt_file_host_open"))?;
    let lock = OpenOptions::new()
        .read(true)
        .write(true)
        .open(&lock_path)
        .map_err(|_| Failure("adopt_file_host_open"))?;
    lock.try_lock()
        .map_err(|_| Failure("adopt_file_host_open"))?;
    let database = absolute.join("library.sqlite");
    let metadata =
        super::source::regular(&database).map_err(|_| Failure("adopt_file_host_open"))?;
    if metadata.len() == 0 {
        return Err(Failure("adopt_file_host_open"));
    }
    let url = url::Url::from_file_path(&database).map_err(|_| Failure("adopt_file_host_open"))?;
    let store = Store::open_existing(&format!("sqlite://{}?mode=rw", url.path()))
        .await
        .map_err(|_| Failure("adopt_file_host_open"))?;
    let prepared = prepare_ingest(&store, workspace).await;
    let closed = store
        .close()
        .await
        .map_err(|_| Failure("adopt_file_host_open"));
    drop(lock);
    prepared.and(closed)
}

pub async fn adopt(
    root: &Path,
    source: &Source,
    workspace: &str,
    cas: &Path,
) -> Result<(Arc<TroveHost>, Marker)> {
    source.check()?;
    if !directory(root)? {
        return Err(Failure("target_missing"));
    }
    let cas_root = canonical_cas(cas)?;
    let previous = match fs::symlink_metadata(root.join(MARKER)) {
        Ok(_) => Some(read_marker(root, source)?),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
        Err(_) => return Err(Failure("target_marker")),
    };
    if let Some(marker) = &previous {
        if marker.workspace != workspace || marker.cas_root != cas_root || !marker.external_cas {
            return Err(Failure("adopt_binding_mismatch"));
        }
    } else {
        ensure_bare_ingest_schema(root, workspace).await?;
    }
    let files = FileHost::open_with_cas(config(root).files, cas_root.clone())
        .await
        .map_err(|_| Failure("adopt_file_host_open"))?;
    let initialized = async {
        let state = existing_space(&files.platform(), workspace).await?;
        if let Some(marker) = previous {
            verify(&files, &marker).await?;
        } else {
            // Only a bare product layout can acquire a new adoption marker. A retry
            // with that marker may encounter complete current product tables.
            require_bare_product(files.platform().connection()).await?;
            let marker = Marker {
                format: FORMAT.into(),
                snapshot_sha256: source.snapshot().into(),
                workspace: workspace.into(),
                cas_root,
                external_cas: true,
                node_id: files
                    .platform()
                    .identity()
                    .await
                    .map_err(|_| Failure("target_identity"))?,
                space_epoch: state.epoch,
            };
            // Persist the explicit intent before initializing product tables. Retrying
            // cannot change the selected snapshot, workspace, or external CAS.
            write_marker(root, &marker)?;
        }
        ManagementStore::open(&files.platform())
            .await
            .map_err(|_| Failure("adopt_management_schema"))?;
        source.check()
    }
    .await;
    let closed = files
        .close()
        .await
        .map_err(|_| Failure("adopt_file_host_close"));
    drop(files);
    match (initialized, closed) {
        (Ok(()), Ok(())) => open_target(root, source, false).await,
        (Err(error), Ok(())) | (Ok(()), Err(error)) => Err(error),
        (Err(_), Err(_)) => Err(Failure("adopt_initialization_and_close")),
    }
}
