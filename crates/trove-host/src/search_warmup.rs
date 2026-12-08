//! Automatic `trove:work_body` selection policy, non-blocking background search
//! index warmup, and watermark readiness inspection.
use crate::{Completion, Error, Result};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeSet,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::sync::{Notify, watch};
use tokio_util::sync::CancellationToken;
use tracing::instrument::WithSubscriber;
use trove_core::library::{
    Library,
    catalog::{WORK_BODY_TYPE, search::SearchRequest},
};
use weft_core::{
    ConnectError, ErrorCode,
    items::{
        BodySelectionPolicy, ItemBodyChangeCursor, ItemPredicate, ItemQueryScope, ItemSpaceKey,
    },
    service::Owner,
};
use weft_storage::{
    Store,
    sea_orm::{
        ConnectionTrait, DbBackend,
        sea_query::{Alias, Expr, ExprTrait, Func, Query},
    },
};

/// Fast alphanumeric probe with digits (no fuzzy expansion, no literal prefix scan)
/// used strictly to trigger `trove-core`'s bounded incremental search index catch-up.
const WARMUP_PROBE_TEXT: &str = "zxq9k7m2p4v8";
const SYNC_PENDING_RECHECK: Duration = Duration::from_millis(500);
const ERROR_BACKOFF: Duration = Duration::from_secs(2);
const WATERMARK_TABLE: &str = "trove_search_watermark";

/// Automatic body selection policy for Trove libraries: replicate every alive
/// `trove:work_body` document and unselect deleted/stale tombstones.
pub fn work_body_selection_policy() -> BodySelectionPolicy {
    BodySelectionPolicy::for_types([WORK_BODY_TYPE])
}

/// Snapshot of the resident host's background search warmup worker.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SearchWarmupSnapshot {
    pub running: bool,
    pub warmed_workspaces: BTreeSet<String>,
    pub cycles_completed: u64,
    pub last_error: Option<String>,
}

/// Durable watermark row persisted by `trove-core` in `trove_search_watermark`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SearchWatermarkState {
    pub epoch: String,
    pub change_head: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub body_epoch: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub body_position: Option<u64>,
    pub ready: bool,
}

impl SearchWatermarkState {
    /// True when the search index is complete (`building_after IS NULL`) and has
    /// caught up to both the graph `(epoch, change_head)` and `body_cursor`.
    pub fn covers(
        &self,
        graph_epoch: &str,
        graph_change_head: u64,
        body_cursor: &ItemBodyChangeCursor,
    ) -> bool {
        if !self.ready {
            return false;
        }
        if graph_epoch.is_empty() {
            return true;
        }
        self.epoch == graph_epoch
            && self.change_head == graph_change_head
            && self.body_epoch.as_deref() == Some(body_cursor.epoch.as_str())
            && self
                .body_position
                .is_some_and(|position| position >= body_cursor.position)
    }
}

/// Discover all `"trove"` workspaces present in `weft_item_space` with non-zero journal head.
pub async fn discover_trove_workspaces(owner: &Owner) -> Result<Vec<String>> {
    owner
        .storage(|store| {
            Box::pin(async move {
                let query = Query::select()
                    .column(Alias::new("workspace_id"))
                    .from(Alias::new("weft_item_space"))
                    .and_where(Expr::col(Alias::new("app_id")).eq("trove"))
                    .and_where(Expr::col(Alias::new("head")).gt(0i64))
                    .order_by(
                        Alias::new("workspace_id"),
                        weft_storage::sea_orm::sea_query::Order::Asc,
                    )
                    .to_owned();
                let rows = store
                    .connection()
                    .query_all(&query)
                    .await
                    .map_err(|error| Owner::storage_error(weft_storage::StoreError::from(error)))?;
                let mut workspaces = Vec::with_capacity(rows.len());
                for row in rows {
                    let workspace: String = row.try_get("", "workspace_id").map_err(|error| {
                        Owner::storage_error(weft_storage::StoreError::from(error))
                    })?;
                    workspaces.push(workspace);
                }
                Ok(workspaces)
            })
        })
        .await
        .map_err(Error::from)
}

async fn watermark_table_exists(store: &Store) -> std::result::Result<bool, ConnectError> {
    let conn = store.connection();
    let query = match conn.get_database_backend() {
        DbBackend::Sqlite => Query::select()
            .expr(1)
            .from(Alias::new("sqlite_schema"))
            .and_where(Expr::col(Alias::new("type")).eq("table"))
            .and_where(Expr::col(Alias::new("name")).eq(WATERMARK_TABLE))
            .limit(1)
            .to_owned(),
        DbBackend::Postgres => Query::select()
            .expr(1)
            .from((Alias::new("information_schema"), Alias::new("tables")))
            .and_where(
                Expr::col(Alias::new("table_schema")).eq(Func::cust(Alias::new("current_schema"))),
            )
            .and_where(Expr::col(Alias::new("table_name")).eq(WATERMARK_TABLE))
            .limit(1)
            .to_owned(),
        _ => return Ok(false),
    };
    Ok(conn
        .query_one(&query)
        .await
        .map_err(|error| Owner::storage_error(weft_storage::StoreError::from(error)))?
        .is_some())
}

/// Inspect the persisted `trove_search_watermark` row for one workspace without
/// creating tables or triggering a rebuild.
pub async fn inspect_search_watermark(
    owner: &Owner,
    workspace_id: &str,
) -> Result<Option<SearchWatermarkState>> {
    let workspace = workspace_id.to_owned();
    owner
        .storage(move |store| {
            Box::pin(async move {
                if !watermark_table_exists(store).await? {
                    return Ok(None);
                }
                let query = Query::select()
                    .columns([
                        Alias::new("epoch"),
                        Alias::new("change_head"),
                        Alias::new("body_epoch"),
                        Alias::new("body_position"),
                        Alias::new("building_after"),
                    ])
                    .from(Alias::new(WATERMARK_TABLE))
                    .and_where(Expr::col(Alias::new("workspace")).eq(&workspace))
                    .to_owned();
                let Some(row) = store
                    .connection()
                    .query_one(&query)
                    .await
                    .map_err(|error| Owner::storage_error(weft_storage::StoreError::from(error)))?
                else {
                    return Ok(None);
                };
                let epoch: String = row
                    .try_get("", "epoch")
                    .map_err(|error| Owner::storage_error(weft_storage::StoreError::from(error)))?;
                let change_head: i64 = row
                    .try_get("", "change_head")
                    .map_err(|error| Owner::storage_error(weft_storage::StoreError::from(error)))?;
                let body_epoch: Option<String> = row
                    .try_get("", "body_epoch")
                    .map_err(|error| Owner::storage_error(weft_storage::StoreError::from(error)))?;
                let body_position: Option<i64> = row
                    .try_get("", "body_position")
                    .map_err(|error| Owner::storage_error(weft_storage::StoreError::from(error)))?;
                let building_after: Option<String> = row
                    .try_get("", "building_after")
                    .map_err(|error| Owner::storage_error(weft_storage::StoreError::from(error)))?;
                let change_head = u64::try_from(change_head).map_err(|_| {
                    ConnectError::internal("invalid negative search watermark change_head")
                })?;
                let body_position = body_position
                    .map(|pos| {
                        u64::try_from(pos).map_err(|_| {
                            ConnectError::internal(
                                "invalid negative search watermark body_position",
                            )
                        })
                    })
                    .transpose()?;
                Ok(Some(SearchWatermarkState {
                    epoch,
                    change_head,
                    body_epoch,
                    body_position,
                    ready: building_after.is_none(),
                }))
            })
        })
        .await
        .map_err(Error::from)
}

/// Catch up the local derived search index for one Trove workspace and return its
/// resulting watermark state. Returns immediately if already caught up.
pub async fn catch_up_workspace(
    owner: &Arc<Owner>,
    workspace_id: &str,
) -> Result<SearchWatermarkState> {
    let space = ItemSpaceKey {
        app_id: "trove".into(),
        workspace_id: workspace_id.to_owned(),
    };
    let state = owner.item_state(space.clone()).await?;
    let body_readiness = owner
        .item_body_sync_readiness(space.clone(), Some(vec![WORK_BODY_TYPE.into()]))
        .await?;
    if state.epoch.is_empty() {
        return Ok(SearchWatermarkState {
            epoch: String::new(),
            change_head: 0,
            body_epoch: None,
            body_position: None,
            ready: true,
        });
    }
    if let Some(existing) = inspect_search_watermark(owner, workspace_id).await?
        && existing.covers(
            &state.epoch,
            state.change_head,
            &body_readiness.body_change_cursor,
        )
    {
        return Ok(existing);
    }

    let library = Library::local(owner.clone(), workspace_id);
    let _page = library
        .catalog()
        .search(SearchRequest {
            text: WARMUP_PROBE_TEXT.into(),
            scope: ItemQueryScope::All,
            predicate: ItemPredicate::default(),
            after: String::new(),
            limit: 1,
        })
        .await?;

    inspect_search_watermark(owner, workspace_id)
        .await?
        .ok_or(Error::Invalid("search watermark missing after catch-up"))
}

/// Non-blocking resident background worker that keeps `trove_search_*` warm for all
/// active Trove workspaces so cold foreground searches never block for minutes.
pub(crate) struct SearchWarmupWorker {
    stop: CancellationToken,
    wake: Arc<Notify>,
    extra_workspaces: Arc<Mutex<BTreeSet<String>>>,
    status: watch::Receiver<SearchWarmupSnapshot>,
    done: Completion,
}

impl SearchWarmupWorker {
    pub(crate) fn start(
        owner: Arc<Owner>,
        dispatch: tracing::Dispatch,
        initial_workspaces: Vec<String>,
    ) -> Self {
        let stop = CancellationToken::new();
        let wake = Arc::new(Notify::new());
        let extra_workspaces = Arc::new(Mutex::new(
            initial_workspaces.into_iter().collect::<BTreeSet<_>>(),
        ));
        let (status_tx, status_rx) = watch::channel(SearchWarmupSnapshot {
            running: true,
            ..Default::default()
        });

        let worker_stop = stop.clone();
        let worker_wake = wake.clone();
        let worker_extra = extra_workspaces.clone();
        let task = tokio::spawn(
            async move {
                run_warmup_loop(owner, worker_stop, worker_wake, worker_extra, status_tx).await;
                Ok(())
            }
            .with_subscriber(dispatch),
        );
        let done = weft_core::task::Owned::observe(async move { task.await? }, Error::task_lost);
        Self {
            stop,
            wake,
            extra_workspaces,
            status: status_rx,
            done,
        }
    }

    pub(crate) fn add_workspace(&self, workspace_id: String) {
        if let Ok(mut set) = self.extra_workspaces.lock() {
            set.insert(workspace_id);
        }
        self.wake.notify_one();
    }

    pub(crate) fn status(&self) -> watch::Receiver<SearchWarmupSnapshot> {
        self.status.clone()
    }

    pub(crate) fn begin_close(&self) {
        self.stop.cancel();
        self.wake.notify_waiters();
    }

    pub(crate) async fn close(&self) -> Result<()> {
        self.begin_close();
        self.done.clone().await
    }
}

async fn run_warmup_loop(
    owner: Arc<Owner>,
    stop: CancellationToken,
    wake: Arc<Notify>,
    extra_workspaces: Arc<Mutex<BTreeSet<String>>>,
    status_tx: watch::Sender<SearchWarmupSnapshot>,
) {
    let mut changes = owner.changes();
    let owner_lifetime = owner.lifetime();
    loop {
        if stop.is_cancelled() || owner_lifetime.is_cancelled() {
            break;
        }
        let _ = changes.borrow_and_update();

        let mut workspaces = match tokio::select! {
            biased;
            _ = stop.cancelled() => break,
            _ = owner_lifetime.cancelled() => break,
            res = discover_trove_workspaces(&owner) => res,
        } {
            Ok(list) => list.into_iter().collect::<BTreeSet<_>>(),
            Err(error) => {
                if stop.is_cancelled() || owner_lifetime.is_cancelled() || is_closed_error(&error) {
                    break;
                }
                tracing::debug!(
                    target: "trove::search",
                    operation = "warmup_discover",
                    error = %error,
                    "background search warmup workspace discovery deferred"
                );
                status_tx.send_modify(|snap| {
                    snap.last_error = Some(error.to_string());
                });
                if !wait_next(
                    &stop,
                    &owner_lifetime,
                    &wake,
                    &mut changes,
                    Some(ERROR_BACKOFF),
                )
                .await
                {
                    break;
                }
                continue;
            }
        };
        if let Ok(extra) = extra_workspaces.lock() {
            workspaces.extend(extra.iter().cloned());
        }

        let mut deferred_for_sync = false;
        let mut had_error = false;
        let mut warmed_this_pass = BTreeSet::new();

        for workspace_id in workspaces {
            if stop.is_cancelled() || owner_lifetime.is_cancelled() {
                break;
            }
            let space = ItemSpaceKey {
                app_id: "trove".into(),
                workspace_id: workspace_id.clone(),
            };
            let state = match tokio::select! {
                biased;
                _ = stop.cancelled() => break,
                _ = owner_lifetime.cancelled() => break,
                res = owner.item_state(space.clone()) => res,
            } {
                Ok(state) => state,
                Err(error) => {
                    if stop.is_cancelled()
                        || owner_lifetime.is_cancelled()
                        || error.code == ErrorCode::FailedPrecondition
                        || error.code == ErrorCode::Unavailable
                    {
                        break;
                    }
                    had_error = true;
                    continue;
                }
            };

            // Yield SQLite writer priority while remote sync still has pending batches.
            if state.pending > 0 {
                deferred_for_sync = true;
                continue;
            }
            if state.head == 0 && state.item_count == 0 {
                continue;
            }

            let res = tokio::select! {
                biased;
                _ = stop.cancelled() => break,
                _ = owner_lifetime.cancelled() => break,
                res = catch_up_workspace(&owner, &workspace_id) => res,
            };
            match res {
                Ok(wm) if wm.ready => {
                    warmed_this_pass.insert(workspace_id);
                }
                Ok(_) => {
                    deferred_for_sync = true;
                }
                Err(error) => {
                    if stop.is_cancelled()
                        || owner_lifetime.is_cancelled()
                        || is_closed_error(&error)
                    {
                        break;
                    }
                    had_error = true;
                    tracing::debug!(
                        target: "trove::search",
                        operation = "warmup_catch_up",
                        workspace = %workspace_id,
                        error = %error,
                        "background search warmup step deferred"
                    );
                    status_tx.send_modify(|snap| {
                        snap.last_error = Some(error.to_string());
                    });
                }
            }
        }

        if stop.is_cancelled() || owner_lifetime.is_cancelled() {
            break;
        }
        status_tx.send_modify(|snap| {
            snap.warmed_workspaces.extend(warmed_this_pass);
            if !deferred_for_sync && !had_error {
                snap.cycles_completed = snap.cycles_completed.saturating_add(1);
                snap.last_error = None;
            }
        });

        let timeout = if had_error {
            Some(ERROR_BACKOFF)
        } else if deferred_for_sync {
            Some(SYNC_PENDING_RECHECK)
        } else {
            None
        };
        if !wait_next(&stop, &owner_lifetime, &wake, &mut changes, timeout).await {
            break;
        }
    }
    status_tx.send_modify(|snap| {
        snap.running = false;
    });
}

async fn wait_next(
    stop: &CancellationToken,
    owner_lifetime: &weft_core::CancellationToken,
    wake: &Notify,
    changes: &mut watch::Receiver<std::result::Result<(), ConnectError>>,
    timeout: Option<Duration>,
) -> bool {
    let sleep = async {
        match timeout {
            Some(duration) => tokio::time::sleep(duration).await,
            None => std::future::pending::<()>().await,
        }
    };
    tokio::select! {
        biased;
        _ = stop.cancelled() => false,
        _ = owner_lifetime.cancelled() => false,
        _ = wake.notified() => true,
        changed = changes.changed() => changed.is_ok(),
        _ = sleep => true,
    }
}

fn is_closed_error(error: &Error) -> bool {
    matches!(
        error,
        Error::Core(connect)
            if matches!(
                connect.code,
                ErrorCode::FailedPrecondition | ErrorCode::Unavailable | ErrorCode::Canceled
            )
    )
}
