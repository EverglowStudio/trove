//! Node-local progress and immutable command assignments. Catalog owns configuration.
mod history;
pub(crate) use history::MARKER as HISTORY_MARKER;
pub(crate) mod manual;
mod run_kind;
use super::{
    entities::{binding, subscription_run as runs, subscription_runtime as states},
    records::{self, PendingFilterRebind, SubscriptionRuntimeExt},
    *,
};
pub(crate) use run_kind::{PairProcess, RunKind};
use sea_orm::{ActiveModelTrait, IntoActiveModel};
use std::collections::{BTreeMap, BTreeSet};
use trove_core::library::{
    catalog::{
        ResolvedInitialWindow, SUBSCRIPTION_RUN_CONTEXT_KEY, SubscriptionConfig,
        SubscriptionFilters, SubscriptionInitialWindow, SubscriptionItem, SubscriptionRoute,
        SubscriptionRunContext, canonical_rfc3339_utc, subscription_revision_counter,
    },
    views::SubscriptionTargetCapabilities,
};
use weft_ingest::jobs::{IncrementalDiscovery, JobState, JobStore, SubmitJob};

const MAX_STATE_BYTES: usize = 128 * 1024;
pub(crate) const MAX_FILE_BYTES: u64 = weft_core::files::MAX_FILE_SIZE;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct ResumableJobProgress {
    pub(crate) unfinished_files: u64,
    pub(crate) unfinished_dirs: u64,
    pub(crate) recoverable_staged_bytes: u64,
    pub(crate) published_files: u64,
    pub(crate) staged_names: Vec<String>,
}

impl ResumableJobProgress {
    pub(crate) fn has_recoverable_progress(&self) -> bool {
        let has_unfinished = self.unfinished_files > 0 || self.unfinished_dirs > 0;
        has_unfinished
            && (self.recoverable_staged_bytes >= weft_core::files::CHUNK_SIZE as u64
                || self.published_files > 0)
    }
}

pub(crate) async fn resumable_job_progress_in(
    db: &impl ConnectionTrait,
    command_id: &str,
    job: &weft_ingest::jobs::JobSnapshot,
) -> Result<ResumableJobProgress> {
    use sea_orm::sea_query::{Cond, Order, Query};
    let chunk_size = weft_core::files::CHUNK_SIZE as u64;
    let unfinished = Cond::any()
        .add(
            Cond::all()
                .add(Expr::col("directory").eq(true))
                .add(Expr::col("enumerated").eq(false)),
        )
        .add(
            Cond::all()
                .add(Expr::col("directory").eq(false))
                .add(Expr::col("item_id").is_null()),
        );
    let mut progress = ResumableJobProgress {
        published_files: job.published_files,
        ..Default::default()
    };
    let mut after = String::new();
    loop {
        let query = Query::select()
            .columns([
                "target_key",
                "directory",
                "enumerated",
                "stage_name",
                "staged_bytes",
            ])
            .from("weft_ingest_target")
            .and_where(Expr::col("namespace").eq("trove"))
            .and_where(Expr::col("command_id").eq(command_id))
            .and_where(Expr::col("excluded").eq(false))
            .and_where(Expr::col("failure").is_null())
            .cond_where(unfinished.clone())
            .and_where(Expr::col("target_key").gt(&after))
            .order_by("target_key", Order::Asc)
            .limit(u64::from(MAX_PAGE))
            .to_owned();
        let rows = db.query_all(&query).await?;
        let full = rows.len() == MAX_PAGE as usize;
        for row in rows {
            after = row.try_get_by_index::<String>(0)?;
            let directory: bool = row.try_get_by_index(1)?;
            let enumerated: bool = row.try_get_by_index(2)?;
            let stage_name: Option<String> = row.try_get_by_index(3)?;
            let staged_bytes =
                u64::try_from(row.try_get_by_index::<i64>(4)?).map_err(|_| Error::Schema)?;
            if directory {
                if !enumerated {
                    progress.unfinished_dirs = progress.unfinished_dirs.saturating_add(1);
                }
                continue;
            }
            progress.unfinished_files = progress.unfinished_files.saturating_add(1);
            if let Some(name) = stage_name {
                let recoverable = (staged_bytes / chunk_size) * chunk_size;
                if recoverable >= chunk_size {
                    progress.recoverable_staged_bytes = progress
                        .recoverable_staged_bytes
                        .saturating_add(recoverable);
                    progress.staged_names.push(name);
                }
            }
        }
        if !full {
            break;
        }
    }
    Ok(progress)
}

pub struct SubscriptionDigestRow {
    pub subscription_id: String,
    pub provider_id: String,
    pub last_run_at_ms: Option<i64>,
    pub next_run_at_ms: Option<i64>,
    pub last_error: Option<TaskErrorCode>,
    pub last_diagnostic_label: Option<String>,
    pub paused_for_credentials: bool,
    pub backfill_pending: u64,
    pub backfill_completed: u64,
}

pub struct PullSubscriptionAssignment {
    pub subscription_id: String,
    pub execution_node_id: String,
    pub request: SubmitJob,
    pub start: Start,
}

pub(crate) fn pack<T: serde::Serialize>(value: &T) -> Result<Vec<u8>> {
    let bytes = serde_json::to_vec(value).map_err(|_| Error::Schema)?;
    if bytes.len() > MAX_STATE_BYTES {
        return Err(Error::Capacity);
    }
    Ok(bytes)
}
fn unpack<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> Result<T> {
    if bytes.len() > MAX_STATE_BYTES {
        return Err(Error::Schema);
    }
    serde_json::from_slice(bytes).map_err(|_| Error::Schema)
}
fn windows(state: &states::Model) -> Result<Vec<SubscriptionBackfillWindow>> {
    unpack(&state.backfill_windows)
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum HistoryPriority {
    Ready(i64),
    WaitUntil(i64),
}

pub(crate) fn history_priority(bytes: &[u8], now: i64) -> Result<Option<HistoryPriority>> {
    let queue: Vec<SubscriptionBackfillWindow> = unpack(bytes)?;
    if next_window(&queue, true).is_some() {
        return Ok(None);
    }
    for window in queue {
        if let Some(progress) = window.history.as_option() {
            return Ok((!window.archived).then_some(if progress.next_at_ms > now {
                HistoryPriority::WaitUntil(progress.next_at_ms)
            } else {
                HistoryPriority::Ready(progress.last_finished_at_ms)
            }));
        }
    }
    Ok(Some(HistoryPriority::Ready(0)))
}

fn next_window(
    queue: &[SubscriptionBackfillWindow],
    enabled: bool,
) -> Option<&SubscriptionBackfillWindow> {
    queue.iter().find(|w| {
        w.history.is_unset()
            && !w.archived
            && !w.completed
            && if w.dry_run { !w.previewed } else { enabled }
    })
}
pub(crate) fn has_pending_preview(row: &states::Model) -> Result<bool> {
    Ok(next_window(&windows(row)?, false).is_some())
}
fn has_pending_window(row: &states::Model, enabled: bool) -> Result<bool> {
    Ok(next_window(&windows(row)?, enabled).is_some())
}
fn scheduled(row: &states::Model, config: &SubscriptionConfig) -> Result<bool> {
    Ok(row.paused_reason.is_none()
        && ((config.enabled && !config.manual_only) || has_pending_window(row, config.enabled)?))
}

fn checkpoint_due_ms(
    previous: &[u8],
    candidate: &[u8],
    started_at_ms: i64,
    now: i64,
) -> Option<i64> {
    #[derive(serde::Deserialize)]
    struct Checkpoint {
        #[serde(default)]
        trove_next_check_at_ms: serde_json::Value,
        #[serde(flatten)]
        payload: serde_json::Map<String, serde_json::Value>,
    }

    let checkpoint: Checkpoint = serde_json::from_slice(candidate).ok()?;
    let due = checkpoint.trove_next_check_at_ms.as_i64()?;
    if due < 0 {
        return None;
    }
    if due > now {
        return Some(due);
    }
    // A deadline crossed during this run gets one immediate check. The next
    // run starts at or after that deadline and must show progress to repeat it.
    if due > 0 && due > started_at_ms {
        return Some(now);
    }
    // Compare opaque payloads without counting hint or formatting changes.
    if checkpoint.payload.is_empty() || previous == candidate {
        return None;
    }
    let prior = serde_json::from_slice::<Checkpoint>(previous).ok();
    prior
        .is_none_or(|p| p.payload != checkpoint.payload)
        .then_some(now)
}

struct ManualCheck<'a> {
    due: i64,
    workspace: &'a str,
    item: &'a SubscriptionItem,
    artifact: &'a str,
}

impl ManualCheck<'_> {
    async fn matches_binding(
        &self,
        tx: &DatabaseTransaction,
        command: &str,
        replacement: bool,
    ) -> Result<bool> {
        let Some(row) = binding::Entity::find_by_id(command).one(tx).await? else {
            return Ok(false);
        };
        let Ok(binding) = binding_projection::decode(&row) else {
            return Ok(false);
        };
        let request = binding.request;
        Ok(binding.source_id == self.item.item_id
            && request.space.workspace_id == self.workspace
            && request.plugin_id == self.item.subscription.source_provider
            && request.source == self.item.subscription.external_id.value
            && request.parent_item_id == self.item.subscription.config.parent_item_id
            && matches!(
                request.incremental,
                Some(IncrementalDiscovery::Initial | IncrementalDiscovery::Checkpoint(_))
            )
            && (!replacement || request.artifact != self.artifact))
    }
}

/// Disabling a subscription clears its next check, and backfills can move it
/// forward. Only a settled run proves when the provider will allow another call.
/// A manual admission must also respect the current network retry schedule.
async fn earliest_check(
    tx: &DatabaseTransaction,
    id: &str,
    now: i64,
    manual: Option<ManualCheck<'_>>,
) -> Result<i64> {
    Ok(check_time(tx, id, now, manual).await?.at)
}

struct CheckTime {
    at: i64,
    reason: &'static str,
    basis: &'static str,
    command: Option<String>,
}

// Only the provider floor is shared. A sibling's local interval, retry
// count and command identity never participate in a manual request.
async fn effective_check_time(
    tx: &DatabaseTransaction,
    workspace: &str,
    item: &SubscriptionItem,
    now: i64,
    manual: Option<ManualCheck<'_>>,
) -> Result<CheckTime> {
    let mut check = check_time(tx, &item.item_id, now, manual).await?;
    let draft = &item.subscription;
    if let Some(account) = draft.config.account_ref.as_deref()
        && let Some(until) =
            records::provider_hold_until(tx, workspace, &draft.source_provider, account).await?
        && until > check.at
    {
        check.at = until;
        check.reason = "retry_after";
        check.basis = "provider";
    }
    Ok(check)
}

async fn check_time(
    tx: &DatabaseTransaction,
    id: &str,
    now: i64,
    manual: Option<ManualCheck<'_>>,
) -> Result<CheckTime> {
    use connectrpc::ErrorCode;
    let mut check = CheckTime {
        at: now,
        reason: "local_interval",
        basis: "schedule",
        command: None,
    };
    let Some((error, label, Some(finished), command, ordinary_failure)) = runs::Entity::find()
        .select_only()
        .columns([
            runs::Column::Error,
            runs::Column::DiagnosticLabel,
            runs::Column::FinishedAtMs,
            runs::Column::CommandId,
        ])
        .expr_as(
            runs::Column::State
                .eq("failed")
                .and(runs::Column::WindowId.is_null())
                .and(runs::Column::DryRequest.is_null()),
            "ordinary_failure",
        )
        .filter(runs::Column::SubscriptionItemId.eq(id))
        .filter(runs::Column::FinishedAtMs.is_not_null())
        .order_by_desc(runs::Column::CommandId)
        .limit(1)
        .into_tuple::<(Option<i32>, Option<String>, Option<i64>, String, bool)>()
        .one(tx)
        .await?
    else {
        return Ok(check);
    };
    check.command = Some(command.clone());
    let Some(error) = error else {
        return Ok(check);
    };
    let code = ErrorCode::from_grpc_code(error as u32).ok_or(Error::Schema)?;
    let fault = retry::Fault::classify(code, label.as_deref());
    let floor = label
        .as_deref()
        .and_then(retry::provider_wait_ms)
        .map(|wait| finished.saturating_add(wait))
        .unwrap_or(now);
    if floor > now {
        check.at = floor;
        check.reason = if matches!(fault, retry::Fault::Limited(_)) {
            "rate_limited"
        } else {
            "retry_after"
        };
        check.basis = "provider";
    }
    // Provider holds apply to every run. Only an ordinary failure makes the
    // ordinary due time a local retry deadline for run-now.
    if ordinary_failure
        && let Some(manual) = manual
        && manual.due > now
    {
        let safe = if retry::allows_manual(code, label.as_deref()) {
            Some(if fault == retry::Fault::Capacity {
                "capacity_recheck"
            } else {
                "integrity_recheck"
            })
        } else if manual.item.item_id == id
            && retry::allows_replacement(code, label.as_deref())
            && manual.matches_binding(tx, &command, true).await?
        {
            Some("artifact_replaced")
        } else {
            None
        };
        if let Some(reason) = safe {
            if check.at == now {
                check.reason = reason;
                check.basis = "settled_failure";
            }
        } else if manual.due > check.at {
            check.at = manual.due;
            if check.basis != "provider" {
                check.reason = if fault == retry::Fault::Network {
                    "network_backoff"
                } else {
                    "failure_cooldown"
                };
                check.basis = "settled_failure";
            }
        }
    }
    Ok(check)
}

pub(crate) fn runtime_wire(state: &states::Model) -> Result<SubscriptionRuntimeState> {
    let mut retry_keys = retry_queue(state)?;
    retry_keys.sort_unstable();
    let mut backfills = windows(state)?;
    for window in &mut backfills {
        if let Some(history) = window.history.as_option_mut() {
            history.skip_counts = history.normalized_skip_counts()?;
        }
    }
    Ok(SubscriptionRuntimeState {
        checkpoint: state.checkpoint_bytes.clone(),
        backfills,
        retry_keys,
        skip_keys: unpack(&state.skip_keys)?,
        next_check_at_ms: state.next_check_at_ms,
        paused_reason: state.paused_reason.clone(),
        active_command_id: state.active_command_id.clone(),
        ..Default::default()
    })
}

// This queue is settlement data across any number of discovery frames and runs.
// Its order is the next dispatch order. Wire selectors and user seeds are bounded separately.
pub(crate) fn retry_queue(state: &states::Model) -> Result<Vec<String>> {
    serde_json::from_slice(&state.retry_keys).map_err(|_| Error::Schema)
}

fn pack_queue(keys: &[String]) -> Result<Vec<u8>> {
    serde_json::to_vec(keys).map_err(|_| Error::Schema)
}

fn checked_keys(mut keys: Vec<String>) -> Result<Vec<String>> {
    for key in &keys {
        text(key, 1024)?;
    }
    keys.sort();
    keys.dedup();
    Ok(keys)
}

fn same_initial_window(
    a: Option<&SubscriptionInitialWindow>,
    b: Option<&SubscriptionInitialWindow>,
) -> bool {
    match (a, b) {
        (
            Some(SubscriptionInitialWindow::Since(left)),
            Some(SubscriptionInitialWindow::Since(right)),
        ) => {
            canonical_rfc3339_utc(left).ok().is_some()
                && canonical_rfc3339_utc(left).ok() == canonical_rfc3339_utc(right).ok()
        }
        _ => a == b,
    }
}

fn frozen_window_mismatch(
    ext: &SubscriptionRuntimeExt,
    configured: Option<&SubscriptionInitialWindow>,
) -> bool {
    if !ext.initial_window_frozen {
        return false;
    }
    match &ext.frozen_initial_window {
        Some(frozen) => !same_initial_window(Some(frozen), configured),
        None => {
            ext.head_only != matches!(configured, Some(SubscriptionInitialWindow::HeadOnly))
                || (ext.initial_after.is_some()
                    && matches!(
                        configured,
                        None | Some(
                            SubscriptionInitialWindow::HeadOnly | SubscriptionInitialWindow::All
                        )
                    ))
        }
    }
}

pub(crate) fn validate_key(key: &SubscriptionKey) -> Result<()> {
    text(&key.workspace_id, 256)?;
    uuid(&key.item_id)
}

pub(crate) fn page_limit(limit: u32) -> Result<u32> {
    let limit = if limit == 0 { 32 } else { limit };
    validate::page("", limit)?;
    Ok(limit)
}

pub(crate) async fn state_in(
    db: &impl ConnectionTrait,
    key: &SubscriptionKey,
) -> Result<states::Model> {
    validate_key(key)?;
    states::Entity::find_by_id(&key.item_id)
        .filter(states::Column::WorkspaceId.eq(&key.workspace_id))
        .one(db)
        .await?
        .ok_or(Error::NotFound)
}

// Both digest and summary pages prefer the active command. The history page
// index supplies the newest command for an idle subscription.
fn latest_run_join() -> Expr {
    use sea_orm::sea_query::{Func, Order, Query};
    let last = Query::select()
        .column(("h", "command_id"))
        .from_as(runs::Entity, "h")
        .and_where(Expr::col(("h", "subscription_item_id")).equals(("s", "subscription_item_id")))
        .order_by(("h", "command_id"), Order::Desc)
        .limit(1)
        .to_owned();
    Expr::col(("r", "command_id")).eq(Func::coalesce([
        Expr::col(("s", "active_command_id")),
        Expr::SubQuery(None, Box::new(last.into())),
    ]))
}

fn skip_join() -> sea_orm::sea_query::Cond {
    sea_orm::sea_query::Cond::all()
        .add(Expr::col(("k", "kind")).eq(records::KIND_RUN_SKIPS))
        .add(Expr::col(("k", "workspace")).equals(("s", "workspace_id")))
        .add(Expr::col(("k", "provider")).equals(("s", "provider_id")))
        .add(Expr::col(("k", "remote_key")).equals(("r", "command_id")))
}

impl ManagementStore {
    pub(crate) fn library(&self, workspace: &str) -> Result<trove_core::library::Library> {
        text(workspace, 256)?;
        let owner = self
            .owner
            .as_ref()
            .and_then(|o| o.upgrade())
            .ok_or(Error::Closed)?;
        Ok(trove_core::library::Library::local(owner, workspace))
    }

    pub(crate) async fn observe_subscription(
        &self,
        workspace: &str,
        item: &SubscriptionItem,
        now: i64,
    ) -> Result<states::Model> {
        if let Some(row) = states::Entity::find_by_id(&item.item_id)
            .one(&self.connection)
            .await?
        {
            if row.workspace_id != workspace || row.provider_id != item.subscription.source_provider
            {
                return Err(Error::Conflict);
            }
            if scheduled(&row, &item.subscription.config)? == row.next_check_at_ms.is_some() {
                return Ok(row);
            }
        }
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let draft = &item.subscription;
            if let Some(row) = states::Entity::find_by_id(&item.item_id).one(&tx).await? {
                if row.workspace_id != workspace || row.provider_id != draft.source_provider {
                    return Err(Error::Conflict);
                }
                let scheduled = scheduled(&row, &draft.config)?;
                if scheduled == row.next_check_at_ms.is_some() {
                    return Ok(row);
                }
                if !scheduled
                    && draft.config.enabled
                    && row.next_check_at_ms.is_some()
                    && row.paused_credential_revision.is_none()
                    && let Some(active) = row.active_command_id.as_deref()
                    && matches!(
                        runs::Entity::find_by_id(active)
                            .select_only()
                            .column(runs::Column::State)
                            .into_tuple::<String>()
                            .one(&tx)
                            .await?
                            .as_deref(),
                        Some("retry_wait" | "retrying")
                    )
                    && records::read_subscription_ext_in(
                        &tx,
                        &row.workspace_id,
                        &row.provider_id,
                        &row.subscription_item_id,
                    )
                    .await?
                    .and_then(|ext| ext.resumable_retry)
                    .is_some_and(|meta| meta.command_id == active)
                {
                    return Ok(row);
                }
                let mut model = row.into_active_model();
                model.next_check_at_ms = Set(if scheduled {
                    Some(
                        effective_check_time(&tx, workspace, item, now, None)
                            .await?
                            .at,
                    )
                } else {
                    None
                });
                return Ok(model.update(&tx).await?);
            }
            Ok(states::ActiveModel {
                subscription_item_id: Set(item.item_id.clone()),
                workspace_id: Set(workspace.into()),
                provider_id: Set(draft.source_provider.clone()),
                checkpoint_bytes: Set(Vec::new()),
                backfill_windows: Set(b"[]".to_vec()),
                retry_keys: Set(b"[]".to_vec()),
                skip_keys: Set(b"[]".to_vec()),
                seeded: Set(false),
                next_check_at_ms: Set(
                    (draft.config.enabled && !draft.config.manual_only).then_some(now)
                ),
                active_command_id: Set(None),
                paused_reason: Set(None),
                paused_credential_revision: Set(None),
            }
            .insert(&tx)
            .await?)
        }
        .await;
        finish(tx, result).await
    }

    pub(crate) async fn seed_subscription(
        &self,
        key: &SubscriptionKey,
        filters: &SubscriptionFilters,
        input: SeedSubscriptionRuntimeRequest,
    ) -> Result<()> {
        if input.checkpoint.len() > 16 * 1024 {
            return Err(Error::Capacity);
        }
        let retry_keys = checked_keys(input.retry_keys)?;
        let retry = pack(&retry_keys)?;
        let skip_keys = checked_keys(input.skip_keys)?;
        if retry_keys
            .iter()
            .any(|k| skip_keys.binary_search(k).is_ok())
        {
            return Err(Error::Invalid("overlapping retry and skip keys"));
        }
        let skip = pack(&skip_keys)?;
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let row = state_in(&tx, key).await?;
            if row.seeded {
                let mut seeded_retry = retry_queue(&row)?;
                seeded_retry.sort_unstable();
                return if row.checkpoint_bytes == input.checkpoint
                    && seeded_retry == retry_keys
                    && row.skip_keys == skip
                {
                    Ok(())
                } else {
                    Err(Error::Conflict)
                };
            }
            if row.active_command_id.is_some()
                || runs::Entity::find()
                    .filter(runs::Column::SubscriptionItemId.eq(&key.item_id))
                    .one(&tx)
                    .await?
                    .is_some()
            {
                return Err(Error::Conflict);
            }
            let workspace_id = row.workspace_id.clone();
            let provider_id = row.provider_id.clone();
            let item_id = row.subscription_item_id.clone();
            let mut model = row.into_active_model();
            model.checkpoint_bytes = Set(input.checkpoint.to_vec());
            model.retry_keys = Set(retry);
            model.skip_keys = Set(skip);
            model.seeded = Set(true);
            model.update(&tx).await?;
            if !input.checkpoint.is_empty() {
                let mut ext =
                    records::read_subscription_ext_in(&tx, &workspace_id, &provider_id, &item_id)
                        .await?
                        .unwrap_or_else(|| {
                            SubscriptionRuntimeExt::empty(&workspace_id, &provider_id, &item_id)
                        });
                ext.committed_filters = Some(filters.clone());
                records::upsert_subscription_ext_in(&tx, &ext).await?;
            }
            Ok(())
        }
        .await;
        finish(tx, result).await
    }

    pub async fn read_subscription_ext(
        &self,
        workspace: &str,
        provider: &str,
        item_id: &str,
    ) -> Result<Option<SubscriptionRuntimeExt>> {
        records::read_subscription_ext_in(&self.connection, workspace, provider, item_id).await
    }

    pub(crate) async fn reconcile_filter_rebind(
        &self,
        workspace: &str,
        item: &SubscriptionItem,
    ) -> Result<Option<SubscriptionRuntimeExt>> {
        let provider = &item.subscription.source_provider;
        let Some(current) =
            records::read_subscription_ext_in(&self.connection, workspace, provider, &item.item_id)
                .await?
        else {
            return Ok(None);
        };
        if current
            .pending_filter_rebind
            .as_ref()
            .is_none_or(|pending| pending.catalog_committed)
        {
            return Ok(Some(current));
        }
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let Some(mut ext) =
                records::read_subscription_ext_in(&tx, workspace, provider, &item.item_id).await?
            else {
                return Ok(None);
            };
            let mut dirty = false;
            if let Some(pending) = ext.pending_filter_rebind.as_mut()
                && !pending.catalog_committed
            {
                if subscription_revision_counter(item.revision)
                    >= subscription_revision_counter(pending.target_revision)
                    && item.subscription.config.filters.normalized()
                        == pending.next_filters.normalized()
                {
                    pending.catalog_committed = true;
                    dirty = true;
                } else {
                    ext.pending_filter_rebind = None;
                    dirty = true;
                }
            }
            if dirty {
                records::upsert_subscription_ext_in(&tx, &ext).await?;
            }
            Ok(Some(ext))
        }
        .await;
        finish(tx, result).await
    }

    pub(crate) async fn ensure_initial_filters_drained(
        &self,
        key: &SubscriptionKey,
        provider: &str,
    ) -> Result<()> {
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let state = state_in(&tx, key).await?;
            if state.provider_id != provider || !state.checkpoint_bytes.is_empty() {
                return Err(Error::Conflict);
            }
            let has_open_window = windows(&state)?.iter().any(|window| {
                window.history.is_unset()
                    && !window.archived
                    && !window.completed
                    && (!window.dry_run || !window.previewed)
            });
            if state.active_command_id.is_some()
                || state.paused_reason.is_some()
                || !retry_queue(&state)?.is_empty()
                || has_open_window
            {
                return Err(Error::Conflict);
            }
            Ok(())
        }
        .await;
        finish(tx, result).await
    }

    pub(crate) async fn prepare_filter_rebind(
        &self,
        key: &SubscriptionKey,
        provider: &str,
        command_id: &str,
        target_revision: u64,
        previous_filters: &SubscriptionFilters,
        next_filters: &SubscriptionFilters,
    ) -> Result<()> {
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let state = state_in(&tx, key).await?;
            if state.provider_id != provider || state.checkpoint_bytes.is_empty() {
                return Err(Error::Conflict);
            }
            let has_open_window = windows(&state)?.iter().any(|window| {
                window.history.is_unset()
                    && !window.archived
                    && !window.completed
                    && (!window.dry_run || !window.previewed)
            });
            if state.active_command_id.is_some()
                || state.paused_reason.is_some()
                || !retry_queue(&state)?.is_empty()
                || has_open_window
            {
                return Err(Error::Conflict);
            }
            let mut ext =
                records::read_subscription_ext_in(&tx, &key.workspace_id, provider, &key.item_id)
                    .await?
                    .unwrap_or_else(|| {
                        SubscriptionRuntimeExt::empty(&key.workspace_id, provider, &key.item_id)
                    });
            if let Some(existing) = &ext.pending_filter_rebind {
                if existing.command_id != command_id
                    || existing.target_revision != target_revision
                    || existing.next_filters.normalized() != next_filters.normalized()
                {
                    return Err(Error::Conflict);
                }
                return Ok(());
            }
            let committed = ext
                .committed_filters
                .clone()
                .unwrap_or_else(|| previous_filters.clone());
            ext.committed_filters = Some(committed.clone());
            ext.pending_filter_rebind = Some(PendingFilterRebind {
                command_id: command_id.into(),
                target_revision,
                previous_filters: committed,
                next_filters: next_filters.clone(),
                catalog_committed: false,
            });
            records::upsert_subscription_ext_in(&tx, &ext).await?;
            Ok(())
        }
        .await;
        finish(tx, result).await
    }

    pub(crate) async fn confirm_filter_rebind(
        &self,
        key: &SubscriptionKey,
        provider: &str,
        command_id: &str,
        committed_revision: u64,
    ) -> Result<()> {
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let Some(mut ext) =
                records::read_subscription_ext_in(&tx, &key.workspace_id, provider, &key.item_id)
                    .await?
            else {
                return Ok(());
            };
            if let Some(pending) = ext.pending_filter_rebind.as_mut()
                && pending.command_id == command_id
            {
                pending.catalog_committed = true;
                pending.target_revision = committed_revision;
                ext.completed_targets.clear();
                ext.quarantined_targets.clear();
                records::upsert_subscription_ext_in(&tx, &ext).await?;
            }
            Ok(())
        }
        .await;
        finish(tx, result).await
    }

    pub(crate) async fn abort_filter_rebind(
        &self,
        key: &SubscriptionKey,
        provider: &str,
        command_id: &str,
    ) -> Result<()> {
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let Some(mut ext) =
                records::read_subscription_ext_in(&tx, &key.workspace_id, provider, &key.item_id)
                    .await?
            else {
                return Ok(());
            };
            if ext.pending_filter_rebind.as_ref().is_some_and(|pending| {
                pending.command_id == command_id && !pending.catalog_committed
            }) {
                ext.pending_filter_rebind = None;
                records::upsert_subscription_ext_in(&tx, &ext).await?;
            }
            Ok(())
        }
        .await;
        finish(tx, result).await
    }

    pub(crate) async fn reconcile_initial_window(
        &self,
        key: &SubscriptionKey,
        provider: &str,
        configured_window: Option<&SubscriptionInitialWindow>,
    ) -> Result<()> {
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let state = state_in(&tx, key).await?;
            if !state.checkpoint_bytes.is_empty() || state.active_command_id.is_some() {
                return Ok(());
            }
            let Some(mut ext) =
                records::read_subscription_ext_in(&tx, &key.workspace_id, provider, &key.item_id)
                    .await?
            else {
                return Ok(());
            };
            if frozen_window_mismatch(&ext, configured_window) {
                ext.initial_window_frozen = false;
                ext.frozen_initial_window = None;
                ext.initial_after = None;
                ext.head_only = false;
                records::upsert_subscription_ext_in(&tx, &ext).await?;
            }
            Ok(())
        }
        .await;
        finish(tx, result).await
    }

    #[cfg(test)]
    pub(crate) async fn put_backfill(
        &self,
        key: &SubscriptionKey,
        input: PutSubscriptionBackfillRequest,
        now: i64,
    ) -> Result<()> {
        self.put_backfill_with_schedule(key, input, now, true, false)
            .await
    }

    pub(crate) async fn put_backfill_with_schedule(
        &self,
        key: &SubscriptionKey,
        input: PutSubscriptionBackfillRequest,
        now: i64,
        enabled: bool,
        manual_only: bool,
    ) -> Result<()> {
        uuid(&input.window_id)?;
        if input.after == history::MARKER {
            return Err(Error::Invalid("reserved history range"));
        }
        for bound in [&input.after, &input.through] {
            if bound.is_empty() || bound.len() > 4096 {
                return Err(Error::Invalid("invalid backfill bound"));
            }
        }
        if input.after == input.through {
            return Err(Error::Invalid("empty backfill interval"));
        }
        let revision = input
            .expected_revision
            .checked_add(1)
            .ok_or(Error::Capacity)?;
        let is_preview = input.dry_run;
        let archive = input.archive;
        let next = SubscriptionBackfillWindow {
            window_id: input.window_id,
            after: input.after,
            through: input.through,
            dry_run: input.dry_run,
            archived: archive,
            revision,
            ..Default::default()
        };
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let row = state_in(&tx, key).await?;
            if !archive
                && records::read_subscription_ext_in(
                    &tx,
                    &row.workspace_id,
                    &row.provider_id,
                    &row.subscription_item_id,
                )
                .await?
                .and_then(|ext| ext.pending_filter_rebind)
                .is_some()
            {
                return Err(Error::Conflict);
            }
            let mut queue = windows(&row)?;
            if let Some(window) = queue.iter_mut().find(|w| w.window_id == next.window_id) {
                if window.history.is_set() {
                    return Err(Error::Conflict);
                }
                let same_range = window.after == next.after
                    && window.through == next.through
                    && window.dry_run == next.dry_run;
                if window.revision == revision && same_range && window.archived == archive {
                    return Ok(());
                }
                if window.revision != input.expected_revision || row.active_command_id.is_some() {
                    return Err(Error::Conflict);
                }
                if archive {
                    if !same_range {
                        return Err(Error::Conflict);
                    }
                    window.archived = true;
                    window.revision = revision;
                } else {
                    *window = next;
                }
            } else {
                if archive || input.expected_revision != 0 {
                    return Err(Error::Conflict);
                }
                queue.push(next);
            }
            let credential_paused = row.paused_reason.is_some();
            let in_retry_wait = if let Some(active) = row.active_command_id.as_deref() {
                runs::Entity::find_by_id(active)
                    .select_only()
                    .column(runs::Column::State)
                    .into_tuple::<String>()
                    .one(&tx)
                    .await?
                    .as_deref()
                    == Some("retry_wait")
            } else {
                false
            };
            let mut model = row.into_active_model();
            model.backfill_windows = Set(history::pack_for_admission(&queue)?);
            let has_queued = next_window(&queue, enabled).is_some();
            if !archive
                && !credential_paused
                && !in_retry_wait
                && (is_preview || has_queued || model.next_check_at_ms.as_ref().is_some())
            {
                model.next_check_at_ms =
                    Set(Some(earliest_check(&tx, &key.item_id, now, None).await?));
            } else if archive && manual_only && !credential_paused && !in_retry_wait && !has_queued
            {
                model.next_check_at_ms = Set(None);
            }
            model.update(&tx).await?;
            Ok(())
        }
        .await;
        finish(tx, result).await
    }

    /// Read only current public configuration for due subscriptions, in one
    /// selected-property batch per workspace. Admitted runs use frozen selectors.
    async fn load_due_configs(
        &self,
        workspace: &str,
        indices: &[usize],
        rows: &mut [SubscriptionRunDigest],
    ) -> Result<()> {
        use trove_core::library::{
            ItemPredicate, ItemQuery, ItemQueryPageRequest, ItemQueryScope,
            catalog::{SUBSCRIPTION_CONFIG_PROPERTY, SubscriptionConfig},
        };

        let library = self.library(workspace)?;
        let ids: Vec<_> = indices
            .iter()
            .map(|&i| rows[i].subscription_id.clone())
            .collect();
        let page = library
            .query_page(ItemQueryPageRequest {
                query: ItemQuery {
                    scope: ItemQueryScope::All,
                    predicate: ItemPredicate::Ids { ids },
                    order: Vec::new(),
                },
                paths: vec![vec![SUBSCRIPTION_CONFIG_PROPERTY.into()]],
                after: String::new(),
                limit: indices.len() as u32,
            })
            .await
            .map_err(|e| Error::Catalog(std::sync::Arc::new(e)))?;
        let configs: BTreeMap<_, _> = page
            .page
            .entries
            .into_iter()
            .zip(page.properties)
            .filter_map(|(entry, props)| {
                let config: SubscriptionConfig =
                    serde_json::from_value(props.values.into_iter().next()?.value?).ok()?;
                config.validate().ok()?;
                Some((entry.item.id, config))
            })
            .collect();
        for &idx in indices {
            let sub = &mut rows[idx];
            if let Some(config) = configs.get(&sub.subscription_id) {
                sub.account_id.clone_from(&config.account_ref);
                sub.execution_node_id = Some(config.execution_node_id.clone());
            }
        }
        Ok(())
    }

    pub(crate) async fn populate_active_run_routes(
        &self,
        entries: &mut [SubscriptionEntry],
    ) -> Result<()> {
        let mut active_by_cmd: BTreeMap<String, usize> = BTreeMap::new();
        for (idx, entry) in entries.iter_mut().enumerate() {
            if let Some(cmd) = entry
                .runtime
                .as_option()
                .and_then(|rt| rt.active_command_id.clone())
            {
                entry.active_run_command_id = Some(cmd.clone());
                active_by_cmd.insert(cmd, idx);
            }
        }
        if active_by_cmd.is_empty() {
            return Ok(());
        }
        let rows = runs::Entity::find()
            .select_only()
            .columns([runs::Column::CommandId, runs::Column::StartSelectors])
            .filter(runs::Column::CommandId.is_in(active_by_cmd.keys().cloned()))
            .into_tuple::<(String, Vec<u8>)>()
            .all(&self.connection)
            .await?;
        for (cmd, selector_bytes) in rows {
            if let Some(&idx) = active_by_cmd.get(&cmd)
                && !selector_bytes.is_empty()
                && let Ok(start) = unpack::<Start>(&selector_bytes)
            {
                entries[idx].active_route_choice = start.route;
            }
        }
        Ok(())
    }

    pub(crate) async fn populate_subscription_summaries(
        &self,
        workspace: &str,
        entries: &mut [SubscriptionEntry],
    ) -> Result<()> {
        use sea_orm::sea_query::{Cond, JoinType, Order, Query};
        let mut page = BTreeMap::new();
        for entry in entries {
            entry.settled_quarantine_count = Some(0);
            let id = entry.key.as_option().ok_or(Error::Schema)?.item_id.clone();
            page.insert(id, entry);
        }
        let item_ids: Vec<String> = page.keys().cloned().collect();

        // First load the newest SETTLED run (finished_at_ms IS NOT NULL) per subscription.
        // Starting a new run must preserve the previous settled summary until settlement.
        let latest_settled_subquery = Query::select()
            .column(("h", "command_id"))
            .from_as(runs::Entity, "h")
            .and_where(
                Expr::col(("h", "subscription_item_id")).equals(("s", "subscription_item_id")),
            )
            .and_where(Expr::col(("h", "finished_at_ms")).is_not_null())
            .order_by(("h", "command_id"), Order::Desc)
            .limit(1)
            .to_owned();
        let settled_query = Query::select()
            .column(("s", "subscription_item_id"))
            .column(("s", "provider_id"))
            .column(("e", "payload"))
            .expr_as(Expr::col(("k", "payload")), "skip_payload")
            .expr_as(Expr::col(("r", "dry_request")).is_not_null(), "preview")
            .columns(
                [
                    "command_id",
                    "started_at_ms",
                    "finished_at_ms",
                    "state",
                    "error",
                    "diagnostic_label",
                    "discovered",
                    "skipped",
                    "published",
                    "failed",
                ]
                .map(|name| ("r", name)),
            )
            .from_as(states::Entity, "s")
            .join_as(
                JoinType::InnerJoin,
                runs::Entity,
                "r",
                Expr::col(("r", "command_id")).eq(Expr::SubQuery(
                    None,
                    Box::new(latest_settled_subquery.into()),
                )),
            )
            .join_as(JoinType::LeftJoin, rows::Entity, "k", skip_join())
            .join_as(
                JoinType::LeftJoin,
                rows::Entity,
                "e",
                Cond::all()
                    .add(Expr::col(("e", "kind")).eq(records::KIND_SUBSCRIPTION_RUNTIME_EXT))
                    .add(Expr::col(("e", "workspace")).equals(("s", "workspace_id")))
                    .add(Expr::col(("e", "provider")).equals(("s", "provider_id")))
                    .add(Expr::col(("e", "remote_key")).equals(("s", "subscription_item_id"))),
            )
            .and_where(Expr::col(("s", "workspace_id")).eq(workspace))
            .and_where(Expr::col(("s", "subscription_item_id")).is_in(item_ids.clone()))
            .to_owned();

        let mut settled_runs: BTreeMap<(String, String), (String, SubscriptionLastRun)> =
            BTreeMap::new();
        for row in self.connection.query_all(&settled_query).await? {
            let id: String = row.try_get("", "subscription_item_id")?;
            let provider: String = row.try_get("", "provider_id")?;
            if let Some(entry) = page.get_mut(&id)
                && let Some(payload) = row.try_get::<Option<Vec<u8>>>("", "payload")?
            {
                entry.settled_quarantine_count = Some(records::settled_quarantine_count(&payload)?);
            }
            let command_id: String = row.try_get("", "command_id")?;
            let preview: bool = row.try_get("", "preview")?;
            let skipped =
                u64::try_from(row.try_get::<i64>("", "skipped")?).map_err(|_| Error::Schema)?;
            let skip_payload: Option<Vec<u8>> = row.try_get("", "skip_payload")?;
            let published =
                u64::try_from(row.try_get::<i64>("", "published")?).map_err(|_| Error::Schema)?;
            let skip_counts = records::run_skips(skipped, skip_payload.as_deref())?;
            let preview_candidates = if preview {
                let discovered = u64::try_from(row.try_get::<i64>("", "discovered")?)
                    .map_err(|_| Error::Schema)?;
                Some(discovered.checked_sub(skipped).ok_or(Error::Schema)?)
            } else {
                None
            };
            let settled = SubscriptionLastRun {
                skipped,
                preview_candidates,
                skip_counts,
                command_id: command_id.clone(),
                started_at_ms: row.try_get("", "started_at_ms")?,
                finished_at_ms: row.try_get("", "finished_at_ms")?,
                state: row.try_get("", "state")?,
                error: row.try_get::<Option<i32>>("", "error")?.map(Into::into),
                diagnostic_label: row.try_get("", "diagnostic_label")?,
                published,
                failed: row
                    .try_get::<i64>("", "failed")?
                    .try_into()
                    .map_err(|_| Error::Schema)?,
                ..Default::default()
            };
            settled_runs.insert((provider, command_id), (id, settled));
        }

        let settled_counts = records::projection_quarantine_counts_in(
            &self.connection,
            workspace,
            settled_runs.keys(),
        )
        .await?;
        let mut has_settled = std::collections::BTreeSet::new();
        for (key, (id, mut settled)) in settled_runs {
            settled.projection_quarantined = settled_counts.get(&key).copied().unwrap_or(0);
            if let Some(entry) = page.get_mut(&id) {
                entry.last_settled_run = Some(settled.clone()).into();
                entry.last_run = Some(settled).into();
                has_settled.insert(id);
            }
        }

        // For subscriptions with no settled run yet (e.g., first-ever active or paused run),
        // fall back to the active/latest run in `last_run` while leaving `last_settled_run` empty.
        let remaining_ids: Vec<String> = item_ids
            .into_iter()
            .filter(|id| !has_settled.contains(id))
            .collect();
        if remaining_ids.is_empty() {
            return Ok(());
        }
        let query = Query::select()
            .column(("s", "subscription_item_id"))
            .column(("s", "provider_id"))
            .column(("e", "payload"))
            .expr_as(Expr::col(("k", "payload")), "skip_payload")
            .expr_as(
                Expr::col(("s", "active_command_id")).is_not_null(),
                "active",
            )
            .expr_as(Expr::col(("r", "dry_request")).is_not_null(), "preview")
            .columns(
                [
                    "command_id",
                    "started_at_ms",
                    "finished_at_ms",
                    "state",
                    "error",
                    "diagnostic_label",
                    "discovered",
                    "skipped",
                    "published",
                    "failed",
                ]
                .map(|name| ("r", name)),
            )
            .from_as(states::Entity, "s")
            .join_as(JoinType::InnerJoin, runs::Entity, "r", latest_run_join())
            .join_as(JoinType::LeftJoin, rows::Entity, "k", skip_join())
            .join_as(
                JoinType::LeftJoin,
                rows::Entity,
                "e",
                Cond::all()
                    .add(Expr::col(("e", "kind")).eq(records::KIND_SUBSCRIPTION_RUNTIME_EXT))
                    .add(Expr::col(("e", "workspace")).equals(("s", "workspace_id")))
                    .add(Expr::col(("e", "provider")).equals(("s", "provider_id")))
                    .add(Expr::col(("e", "remote_key")).equals(("s", "subscription_item_id"))),
            )
            .and_where(Expr::col(("s", "workspace_id")).eq(workspace))
            .and_where(Expr::col(("s", "subscription_item_id")).is_in(remaining_ids))
            .to_owned();
        let mut runs = BTreeMap::new();
        for row in self.connection.query_all(&query).await? {
            let id: String = row.try_get("", "subscription_item_id")?;
            let provider: String = row.try_get("", "provider_id")?;
            let entry = page.remove(&id).ok_or(Error::Schema)?;
            if let Some(payload) = row.try_get::<Option<Vec<u8>>>("", "payload")? {
                entry.settled_quarantine_count = Some(records::settled_quarantine_count(&payload)?);
            }
            let command_id: String = row.try_get("", "command_id")?;
            let preview: bool = row.try_get("", "preview")?;
            let (skipped, skip_counts, published) =
                if !preview && row.try_get::<bool>("", "active")? {
                    // Active runs retain their ingest details until settlement. Read both
                    // the total and its attribution from one job revision.
                    let job = JobStore::query_connection(&self.connection, &job_key(&command_id)?)
                        .await?
                        .into_full()?;
                    (
                        job.confirmed_skips,
                        crate::skips::wire(&job.skip_counts),
                        job.published_files,
                    )
                } else {
                    let skipped = u64::try_from(row.try_get::<i64>("", "skipped")?)
                        .map_err(|_| Error::Schema)?;
                    let payload: Option<Vec<u8>> = row.try_get("", "skip_payload")?;
                    let published = u64::try_from(row.try_get::<i64>("", "published")?)
                        .map_err(|_| Error::Schema)?;
                    (
                        skipped,
                        records::run_skips(skipped, payload.as_deref())?,
                        published,
                    )
                };
            let preview_candidates = if preview {
                let discovered = u64::try_from(row.try_get::<i64>("", "discovered")?)
                    .map_err(|_| Error::Schema)?;
                Some(discovered.checked_sub(skipped).ok_or(Error::Schema)?)
            } else {
                None
            };
            let last = SubscriptionLastRun {
                skipped,
                preview_candidates,
                skip_counts,
                command_id,
                started_at_ms: row.try_get("", "started_at_ms")?,
                finished_at_ms: row.try_get("", "finished_at_ms")?,
                state: row.try_get("", "state")?,
                error: row.try_get::<Option<i32>>("", "error")?.map(Into::into),
                diagnostic_label: row.try_get("", "diagnostic_label")?,
                published,
                failed: row
                    .try_get::<i64>("", "failed")?
                    .try_into()
                    .map_err(|_| Error::Schema)?,
                ..Default::default()
            };
            runs.insert((provider, last.command_id.clone()), (entry, last));
        }
        let counts =
            records::projection_quarantine_counts_in(&self.connection, workspace, runs.keys())
                .await?;
        for (key, (entry, mut last)) in runs {
            last.projection_quarantined = counts.get(&key).copied().unwrap_or(0);
            entry.last_run = Some(last).into();
        }
        Ok(())
    }

    /// Bound the scheduler candidates before consulting the indexed latest history
    /// row. Avoid loading retry queues, checkpoints, or unrelated catalog items.
    pub(crate) async fn active_subscriptions(
        &self,
        workspace: Option<&str>,
        limit: u32,
    ) -> Result<(Vec<SubscriptionRunDigest>, bool, BTreeMap<String, RunKind>)> {
        use sea_orm::sea_query::{Cond, JoinType, Order, Query};
        let mut candidates = Query::select();
        candidates
            .columns([
                "subscription_item_id",
                "workspace_id",
                "provider_id",
                "next_check_at_ms",
                "paused_reason",
                "active_command_id",
                "backfill_windows",
            ])
            .from(states::Entity)
            .cond_where(
                Cond::any()
                    .add(states::Column::ActiveCommandId.is_not_null())
                    .add(states::Column::NextCheckAtMs.lte(self.now_ms()))
                    .add(states::Column::PausedReason.is_not_null()),
            )
            .order_by_expr(states::Column::PausedReason.is_not_null(), Order::Asc)
            .order_by_expr(states::Column::ActiveCommandId.is_not_null(), Order::Desc)
            .order_by(states::Column::ActiveCommandId, Order::Asc)
            .order_by(states::Column::NextCheckAtMs, Order::Asc)
            .order_by(states::Column::SubscriptionItemId, Order::Asc)
            .limit(u64::from(limit) + 1);
        if let Some(workspace) = workspace {
            candidates.and_where(states::Column::WorkspaceId.eq(workspace));
        }
        let query = Query::select()
            .column(("s", sea_orm::sea_query::Asterisk))
            .columns(
                [
                    "execution_node_id",
                    "started_at_ms",
                    "error",
                    "diagnostic_label",
                    "state",
                    "start_selectors",
                    "window_id",
                ]
                .map(|name| ("r", name)),
            )
            .from_subquery(candidates, "s")
            .join_as(JoinType::LeftJoin, runs::Entity, "r", latest_run_join())
            .order_by_expr(Expr::col(("s", "paused_reason")).is_not_null(), Order::Asc)
            .order_by_expr(
                Expr::col(("s", "active_command_id")).is_not_null(),
                Order::Desc,
            )
            .order_by(("s", "active_command_id"), Order::Asc)
            .order_by(("s", "next_check_at_ms"), Order::Asc)
            .order_by(("s", "subscription_item_id"), Order::Asc)
            .to_owned();
        let rows = self.connection.query_all(&query).await?;
        let more = rows.len() > limit as usize;
        let mut output = Vec::new();
        let mut kinds = BTreeMap::new();
        let mut due_by_workspace = BTreeMap::<String, Vec<usize>>::new();
        for row in rows.into_iter().take(limit as usize) {
            let windows: Vec<SubscriptionBackfillWindow> =
                unpack(&row.try_get::<Vec<u8>>("", "backfill_windows")?)?;
            let paused: Option<String> = row.try_get("", "paused_reason")?;
            let command: Option<String> = row.try_get("", "active_command_id")?;
            let mut digest = SubscriptionRunDigest {
                subscription_id: row.try_get("", "subscription_item_id")?,
                provider_id: row.try_get("", "provider_id")?,
                last_run_at_ms: row.try_get("", "started_at_ms")?,
                next_run_at_ms: row.try_get("", "next_check_at_ms")?,
                last_error: row
                    .try_get::<Option<i32>>("", "error")?
                    .map(task_code)
                    .transpose()?
                    .map(Into::into),
                last_diagnostic_label: row.try_get("", "diagnostic_label")?,
                paused_for_credentials: paused.as_deref() == Some("credentials"),
                backfill_pending: windows
                    .iter()
                    .filter(|w| !w.completed && !w.archived)
                    .count() as u64,
                backfill_completed: windows.iter().filter(|w| w.completed).count() as u64,
                due: command.is_none() && paused.is_none(),
                active_command_id: command,
                ..Default::default()
            };
            let kind = if digest.active_command_id.is_some() {
                match row.try_get::<Option<String>>("", "window_id")? {
                    None => RunKind::Ordinary,
                    Some(id) => windows
                        .iter()
                        .find(|w| w.window_id == id)
                        .map_or(RunKind::Exclusive, |w| RunKind::selected(Some(w))),
                }
            } else {
                RunKind::selected(next_window(&windows, true))
            };
            kinds.insert(digest.subscription_id.clone(), kind);
            if digest.due {
                due_by_workspace
                    .entry(row.try_get("", "workspace_id")?)
                    .or_default()
                    .push(output.len());
            } else if let Some(bytes) = row.try_get::<Option<Vec<u8>>>("", "start_selectors")? {
                digest.account_id = unpack::<Start>(&bytes)?.account_id;
                digest.execution_node_id = row.try_get("", "execution_node_id")?;
                digest.run_state = row.try_get("", "state")?;
            }
            output.push(digest);
        }
        for (workspace, indices) in due_by_workspace {
            self.load_due_configs(&workspace, &indices, &mut output)
                .await?;
        }
        Ok((output, more, kinds))
    }

    pub async fn subscription_digests(
        &self,
        after: &str,
        limit: u32,
    ) -> Result<(Vec<SubscriptionDigestRow>, String)> {
        self.subscription_digests_scoped(None, after, limit).await
    }

    pub(crate) async fn subscription_digests_scoped(
        &self,
        workspace: Option<&str>,
        after: &str,
        limit: u32,
    ) -> Result<(Vec<SubscriptionDigestRow>, String)> {
        let limit = page_limit(limit)?;
        validate::page(after, limit)?;
        let mut query = states::Entity::find()
            .filter(states::Column::SubscriptionItemId.gt(after))
            .order_by_asc(states::Column::SubscriptionItemId)
            .limit(u64::from(limit) + 1);
        if let Some(workspace) = workspace {
            query = query.filter(states::Column::WorkspaceId.eq(workspace));
        }
        let mut rows = query.all(&self.connection).await?;
        let more = rows.len() > limit as usize;
        rows.truncate(limit as usize);
        let next = if more {
            rows.last().unwrap().subscription_item_id.clone()
        } else {
            String::new()
        };
        let mut output = Vec::with_capacity(rows.len());
        for row in rows {
            let history = runs::Entity::find()
                .filter(runs::Column::SubscriptionItemId.eq(&row.subscription_item_id))
                .order_by_desc(runs::Column::CommandId)
                .one(&self.connection)
                .await?;
            let windows = windows(&row)?;
            let completed = windows.iter().filter(|w| w.completed).count() as u64;
            output.push(SubscriptionDigestRow {
                subscription_id: row.subscription_item_id,
                provider_id: row.provider_id,
                last_run_at_ms: history.as_ref().map(|v| v.started_at_ms),
                next_run_at_ms: row.next_check_at_ms,
                last_diagnostic_label: history.as_ref().and_then(|r| r.diagnostic_label.clone()),
                last_error: history.and_then(|r| r.error).map(task_code).transpose()?,
                paused_for_credentials: row.paused_reason.as_deref() == Some("credentials"),
                backfill_pending: windows
                    .iter()
                    .filter(|w| !w.completed && !w.archived)
                    .count() as u64,
                backfill_completed: completed,
            });
        }
        Ok((output, next))
    }

    pub(crate) async fn subscription_history(
        &self,
        key: &SubscriptionKey,
        after: &str,
        limit: u32,
        newest_first: bool,
    ) -> Result<SubscriptionHistory> {
        let limit = page_limit(limit)?;
        validate::page(after, limit)?;
        state_in(&self.connection, key).await?;
        use sea_orm::{
            FromQueryResult,
            sea_query::{Asterisk, JoinType, Order, Query},
        };
        let mut query = Query::select();
        query
            .column(("r", Asterisk))
            .expr_as(Expr::col(("k", "payload")), "skip_payload")
            .from_as(runs::Entity, "r")
            .join_as(
                JoinType::InnerJoin,
                states::Entity,
                "s",
                Expr::col(("r", "subscription_item_id")).equals(("s", "subscription_item_id")),
            )
            .join_as(JoinType::LeftJoin, rows::Entity, "k", skip_join())
            .and_where(Expr::col(("s", "workspace_id")).eq(&key.workspace_id))
            .and_where(Expr::col(("r", "subscription_item_id")).eq(&key.item_id));
        if !after.is_empty() {
            let id = Expr::col(("r", "command_id"));
            query.and_where(if newest_first {
                id.lt(after)
            } else {
                id.gt(after)
            });
        }
        query
            .order_by(
                ("r", "command_id"),
                if newest_first {
                    Order::Desc
                } else {
                    Order::Asc
                },
            )
            .limit(u64::from(limit) + 1);
        let mut rows = self.connection.query_all(&query).await?;
        let more = rows.len() > limit as usize;
        rows.truncate(limit as usize);
        let next = if more {
            rows.last().unwrap().try_get("", "command_id")?
        } else {
            String::new()
        };
        Ok(SubscriptionHistory {
            runs: rows
                .into_iter()
                .map(|row| {
                    let payload: Option<Vec<u8>> = row.try_get("", "skip_payload")?;
                    run_wire(
                        runs::Model::from_query_result(&row, "")?,
                        payload.as_deref(),
                    )
                })
                .collect::<Result<_>>()?,
            next,
            ..Default::default()
        })
    }

    pub async fn pull_subscription_assignment(
        &self,
        node_id: &str,
        command_id: &str,
    ) -> Result<PullSubscriptionAssignment> {
        validate::node_id(node_id)?;
        uuid(command_id)?;
        if node_id == self.node_id {
            return Err(Error::NotFound);
        }
        let row = runs::Entity::find_by_id(command_id)
            .filter(runs::Column::ExecutionNodeId.eq(node_id))
            .filter(runs::Column::DryRequest.is_null())
            .one(&self.connection)
            .await?
            .ok_or(Error::NotFound)?;
        let binding = self.binding(command_id).await?;
        if binding.source_id != row.subscription_item_id || binding.request.incremental.is_none() {
            return Err(Error::Schema);
        }
        Ok(PullSubscriptionAssignment {
            subscription_id: row.subscription_item_id,
            execution_node_id: row.execution_node_id,
            request: binding.request,
            start: unpack(&row.start_selectors)?,
        })
    }

    pub async fn pull_subscription_assignments(
        &self,
        node_id: &str,
        after: &str,
        limit: u32,
    ) -> Result<Vec<PullSubscriptionAssignment>> {
        validate::node_id(node_id)?;
        let limit = page_limit(limit)?;
        validate::page(after, limit)?;
        if node_id == self.node_id {
            return Ok(Vec::new());
        }
        let commands = runs::Entity::find()
            .select_only()
            .column(runs::Column::CommandId)
            .filter(runs::Column::ExecutionNodeId.eq(node_id))
            .filter(runs::Column::DryRequest.is_null())
            .filter(runs::Column::FinishedAtMs.is_null())
            .filter(runs::Column::CommandId.gt(after))
            .order_by_asc(runs::Column::CommandId)
            .limit(u64::from(limit))
            .into_tuple::<String>()
            .all(&self.connection)
            .await?;
        let mut assignments = Vec::with_capacity(commands.len());
        for command in commands {
            assignments.push(self.pull_subscription_assignment(node_id, &command).await?);
        }
        Ok(assignments)
    }
}

fn task_code(code: i32) -> Result<TaskErrorCode> {
    buffa::EnumValue::<TaskErrorCode>::from(code)
        .as_known()
        .ok_or(Error::Schema)
}

fn run_wire(row: runs::Model, payload: Option<&[u8]>) -> Result<SubscriptionRun> {
    let skipped = u64::try_from(row.skipped).map_err(|_| Error::Schema)?;
    let discovered = u64::try_from(row.discovered).map_err(|_| Error::Schema)?;
    Ok(SubscriptionRun {
        skipped,
        discovered,
        skip_counts: records::run_skips(skipped, payload)?,
        preview_candidates: row
            .dry_request
            .is_some()
            .then(|| discovered.checked_sub(skipped).ok_or(Error::Schema))
            .transpose()?,
        command_id: row.command_id,
        started_at_ms: row.started_at_ms,
        finished_at_ms: row.finished_at_ms,
        window_id: row.window_id,
        state: row.state,
        published: row.published.try_into().map_err(|_| Error::Schema)?,
        failed: row.failed.try_into().map_err(|_| Error::Schema)?,
        diagnostic_label: row.diagnostic_label,
        error: row.error.map(|v| v.into()),
        previous_checkpoint: row.previous_checkpoint,
        committed_checkpoint: row.committed_checkpoint,
        ..Default::default()
    })
}

/// Fit generated retry selectors (and optional completed-target hints) around mandatory
/// fields, including any credentials and lease that only the execution owner can see.
/// A key too large for the remainder yields to later keys; `retry_keys` always takes
/// priority over `completed_target_keys`.
pub(crate) fn encode_retry_context(
    mut context: serde_json::Map<String, serde_json::Value>,
    limit: usize,
) -> Result<Vec<u8>> {
    // A lease and credential material are added after admission. If they crowd
    // out the scan proof, rediscover the original window with normal selectors.
    if context.contains_key("retry_scan") {
        let encoded = serde_json::to_vec(&context).map_err(|_| Error::Schema)?;
        if encoded.len() <= limit {
            return Ok(encoded);
        }
        context.remove("retry_scan");
    }
    let keys = take_string_list(&mut context, "retry_keys")?;
    let completed = take_string_list(&mut context, "completed_target_keys")?;
    context_with_optional_lists(context, &keys, &completed, limit)
}

fn take_string_list(
    context: &mut serde_json::Map<String, serde_json::Value>,
    field: &str,
) -> Result<Vec<String>> {
    Ok(context
        .remove(field)
        .map(serde_json::from_value)
        .transpose()
        .map_err(|_| Error::Schema)?
        .unwrap_or_default())
}

fn take_retry_keys(
    context: &mut serde_json::Map<String, serde_json::Value>,
) -> Result<Vec<String>> {
    take_string_list(context, "retry_keys")
}

fn offered_retries(run: &runs::Model) -> Result<BTreeSet<String>> {
    let bytes = selectors(run)?.context_json;
    if bytes.is_empty() {
        return Ok(BTreeSet::new());
    }
    let mut context = serde_json::from_slice(&bytes).map_err(|_| Error::Schema)?;
    Ok(take_retry_keys(&mut context)?.into_iter().collect())
}

fn offered_head_only(run: &runs::Model) -> Result<bool> {
    let bytes = selectors(run)?.context_json;
    if bytes.is_empty() {
        return Ok(false);
    }
    let context: serde_json::Map<String, serde_json::Value> =
        serde_json::from_slice(&bytes).map_err(|_| Error::Schema)?;
    Ok(context
        .get(SUBSCRIPTION_RUN_CONTEXT_KEY)
        .and_then(|value| value.get("head_only"))
        .and_then(serde_json::Value::as_bool)
        .unwrap_or(false))
}

pub(crate) fn offered_filters(run: &runs::Model) -> Result<SubscriptionFilters> {
    let bytes = selectors(run)?.context_json;
    if bytes.is_empty() {
        return Ok(SubscriptionFilters::default());
    }
    let mut context: serde_json::Map<String, serde_json::Value> =
        serde_json::from_slice(&bytes).map_err(|_| Error::Schema)?;
    Ok(context
        .remove("filters")
        .map(serde_json::from_value)
        .transpose()
        .map_err(|_| Error::Schema)?
        .unwrap_or_default())
}

fn filters_for_plugin(
    filters: &SubscriptionFilters,
    caps: Option<&SubscriptionTargetCapabilities>,
) -> Result<SubscriptionFilters> {
    if let Some(quality) = filters.video_quality
        && !caps.is_some_and(|rule| rule.supports_video_quality(quality))
    {
        return Err(Error::Invalid(
            "provider target does not support video_quality",
        ));
    }
    Ok(filters.clone())
}

fn pack_optional_string_list(
    context: &mut serde_json::Map<String, serde_json::Value>,
    field: &str,
    keys: &[String],
    limit: usize,
) -> Result<()> {
    if keys.is_empty() {
        return Ok(());
    }
    context.insert(field.into(), serde_json::Value::Array(Vec::new()));
    let framing = serde_json::to_vec(context)
        .map_err(|_| Error::Schema)?
        .len();
    let mut available = limit.saturating_sub(framing);
    let mut selected = Vec::new();
    for key in keys {
        if available < 2 {
            break;
        }
        let size = serde_json::to_vec(key).map_err(|_| Error::Schema)?.len()
            + usize::from(!selected.is_empty());
        if size <= available {
            available -= size;
            selected.push(serde_json::Value::String(key.clone()));
        }
    }
    if selected.is_empty() {
        context.remove(field);
    } else {
        context.insert(field.into(), serde_json::Value::Array(selected));
    }
    Ok(())
}

fn context_with_optional_lists(
    mut context: serde_json::Map<String, serde_json::Value>,
    retry_keys: &[String],
    completed_target_keys: &[String],
    limit: usize,
) -> Result<Vec<u8>> {
    pack_optional_string_list(&mut context, "retry_keys", retry_keys, limit)?;
    pack_optional_string_list(
        &mut context,
        "completed_target_keys",
        completed_target_keys,
        limit,
    )?;
    let bytes = serde_json::to_vec(&context).map_err(|_| Error::Schema)?;
    if bytes.len() > limit {
        return Err(Error::Capacity);
    }
    Ok(bytes)
}

fn run_context(
    filters: &SubscriptionFilters,
    state: &states::Model,
    retry: &[String],
    completed_targets: &[String],
    subscription_run: Option<&SubscriptionRunContext>,
) -> Result<Vec<u8>> {
    let mut context = serde_json::Map::new();
    let filters = serde_json::to_value(filters).map_err(|_| Error::Schema)?;
    if filters.as_object().is_some_and(|fields| !fields.is_empty()) {
        context.insert("filters".into(), filters);
    }
    let skip: Vec<String> = unpack(&state.skip_keys)?;
    if !skip.is_empty() {
        context.insert("skip_keys".into(), serde_json::json!(skip));
    }
    if let Some(run_ctx) = subscription_run.filter(|ctx| !ctx.is_empty()) {
        context.insert(
            SUBSCRIPTION_RUN_CONTEXT_KEY.into(),
            serde_json::to_value(run_ctx).map_err(|_| Error::Schema)?,
        );
    }

    if context.is_empty() && retry.is_empty() && completed_targets.is_empty() {
        return Ok(Vec::new());
    }
    context_with_optional_lists(context, retry, completed_targets, MAX_CONTEXT_BYTES)
}

async fn settle_run_details(tx: &DatabaseTransaction, command: &str) -> Result<()> {
    let key = job_key(command)?;
    let state = JobStore::query_connection(tx, &key).await?.state();
    if matches!(state, JobState::Failed | JobState::Cancelled) {
        // A full archive keeps the evidence charged. Both dispositions settle this occurrence.
        JobStore::settle_unsuccessful_in_transaction(tx, &key).await?;
    } else {
        JobStore::release_details_in_transaction(tx, &key).await?;
    }
    Ok(())
}

pub(crate) struct RetryScan {
    pub credential_revision: Option<u64>,
    pub command: String,
    pub checkpoint: Vec<u8>,
    pub retry: Vec<String>,
    pub completed: BTreeMap<String, String>,
    pub skip: Vec<u8>,
}

pub(crate) enum Admission<'a> {
    Scheduled,
    History,
    CheckHistory(&'a mut bool),
    #[cfg(test)]
    Ordinary,
    Manual,
    AutoCancelPull,
}

/// Freeze an occurrence, its source of authority, selectors and platform quota together.
impl ManagementStore {
    #[cfg(test)]
    pub(crate) async fn admit_subscription(
        &self,
        workspace: &str,
        item: &SubscriptionItem,
        artifact: &str,
        view: Option<&trove_core::library::views::ProviderViewSpec>,
        target_caps: Option<&SubscriptionTargetCapabilities>,
        now: i64,
    ) -> Result<Option<runs::Model>> {
        self.admit_subscription_with_options(
            workspace,
            item,
            artifact,
            view,
            target_caps,
            now,
            false,
        )
        .await
    }

    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn admit_subscription_with_options(
        &self,
        workspace: &str,
        item: &SubscriptionItem,
        artifact: &str,
        view: Option<&trove_core::library::views::ProviderViewSpec>,
        target_caps: Option<&SubscriptionTargetCapabilities>,
        now: i64,
        ordinary_only: bool,
    ) -> Result<Option<runs::Model>> {
        self.admit_with_scan(
            workspace,
            item,
            artifact,
            view,
            target_caps,
            now,
            if ordinary_only {
                Admission::Ordinary
            } else {
                Admission::Scheduled
            },
            None,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn admit_with_scan(
        &self,
        workspace: &str,
        item: &SubscriptionItem,
        artifact: &str,
        view: Option<&trove_core::library::views::ProviderViewSpec>,
        target_caps: Option<&SubscriptionTargetCapabilities>,
        now: i64,
        admission: Admission<'_>,
        scan: Option<&RetryScan>,
    ) -> Result<Option<runs::Model>> {
        let key = SubscriptionKey {
            workspace_id: workspace.into(),
            item_id: item.item_id.clone(),
            ..Default::default()
        };
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            self.admit_subscription_in(
                &tx,
                &key,
                workspace,
                item,
                artifact,
                view,
                target_caps,
                now,
                admission,
                scan,
            )
            .await
        }
        .await;
        finish(tx, result).await
    }

    pub(crate) async fn subscription_route_in(
        &self,
        db: &impl ConnectionTrait,
        workspace: &str,
        item: &SubscriptionItem,
    ) -> Result<Option<RouteChoice>> {
        let draft = &item.subscription;
        let config = &draft.config;
        // Resolve network routes at admission on the node owning the route
        // catalog. Recovering an existing command reuses its frozen selectors.
        let provider_route = if config.execution_node_id == self.node_id
            && config.route_policy != SubscriptionRoute::Local
        {
            read_remote(
                db,
                "subscription-provider-route",
                workspace,
                &draft.source_provider,
                &draft.source_provider,
            )
            .await?
            .map(|record| match record.value {
                Some(record::Value::SubscriptionProviderRoute(value)) => {
                    Ok(value.route.into_option())
                }
                _ => Err(Error::Schema),
            })
            .transpose()?
            .flatten()
        } else {
            None
        };
        let route = if let Some(route) = provider_route {
            route
        } else {
            let selection = match &config.route_policy {
                // A draft may be created before its execution node is configured.
                // Wait without opening a job or changing its checkpoint.
                SubscriptionRoute::Inherit => return Ok(None),
                SubscriptionRoute::Local => route_choice::Selection::Local(true),
                SubscriptionRoute::Direct => route_choice::Selection::Direct(true),
                SubscriptionRoute::Node(id) => route_choice::Selection::Node(id.clone()),
                SubscriptionRoute::Pool(id) => route_choice::Selection::Pool(id.clone()),
            };
            RouteChoice {
                selection: Some(selection),
                ..Default::default()
            }
        };
        Ok(Some(route))
    }

    // Look ahead without going through Scheduled, which may advance the schedule
    // or merge a pending manual request. A provider hold can outlive the raw due time.
    pub(crate) async fn upcoming_ordinary(
        &self,
        workspace: &str,
        item: &SubscriptionItem,
        scanned_due: Option<i64>,
        through: i64,
    ) -> Result<Option<(i64, Option<RouteChoice>)>> {
        use sea_orm::TransactionTrait;
        use states::Column as C;
        let draft = &item.subscription;
        let Some(account) = &draft.config.account_ref else {
            return Ok(None);
        };
        let tx = self.connection.begin().await?;
        let result = async {
            let Some((due, bytes)) = states::Entity::find_by_id(&item.item_id)
                .select_only()
                .columns([C::NextCheckAtMs, C::BackfillWindows])
                .filter(C::WorkspaceId.eq(workspace))
                .filter(C::ProviderId.eq(&draft.source_provider))
                .filter(C::NextCheckAtMs.lte(through))
                .filter(C::ActiveCommandId.is_null())
                .filter(C::PausedReason.is_null())
                .into_tuple::<(i64, Vec<u8>)>()
                .one(&tx)
                .await?
            else {
                return Ok(None);
            };
            if scanned_due.is_some_and(|raw| raw != due)
                || next_window(&unpack::<Vec<_>>(&bytes)?, true).is_some()
            {
                return Ok(None);
            }
            let at = effective_check_time(&tx, workspace, item, due, None)
                .await?
                .at;
            if at > through {
                return Ok(None);
            }
            let Some(route) = self.subscription_route_in(&tx, workspace, item).await? else {
                return Ok(None);
            };
            if !self
                .subscription_account_ready(&tx, account, &draft.source_provider)
                .await?
                || !self
                    .inventory_allows_subscription_in(&tx, workspace, draft, at)
                    .await?
            {
                return Ok(None);
            }
            // prepare_scheduled_merge leaves local network intents pending until
            // the manual route check succeeds. Resolve readiness outside this transaction.
            let pending_route = (draft.config.route_policy != SubscriptionRoute::Local
                && manual::has_matching_pending(&tx, workspace, item).await?)
                .then_some(route);
            Ok(Some((at, pending_route)))
        }
        .await;
        finish(tx, result).await
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn admit_subscription_in(
        &self,
        tx: &DatabaseTransaction,
        key: &SubscriptionKey,
        workspace: &str,
        item: &SubscriptionItem,
        artifact: &str,
        view: Option<&trove_core::library::views::ProviderViewSpec>,
        target_caps: Option<&SubscriptionTargetCapabilities>,
        now: i64,
        admission: Admission<'_>,
        scan: Option<&RetryScan>,
    ) -> Result<Option<runs::Model>> {
        let history = matches!(admission, Admission::History | Admission::CheckHistory(_));
        let ordinary_only = !history && !matches!(admission, Admission::Scheduled);
        let requires_full_pull = ordinary_only && !matches!(admission, Admission::Manual);
        let state = state_in(tx, key).await?;
        if let Some(command) = &state.active_command_id {
            if ordinary_only || history {
                return Ok(None);
            }
            return Ok(Some(
                runs::Entity::find_by_id(command)
                    .one(tx)
                    .await?
                    .ok_or(Error::Schema)?,
            ));
        }
        let draft = &item.subscription;
        let config = &draft.config;
        if history {
            if !config.enabled
                || config.execution_node_id != self.node_id
                || state.paused_reason.is_some()
                || state.next_check_at_ms.is_none_or(|due| due <= now)
                || manual::has_pending(tx, key).await?
            {
                return Ok(None);
            }
            // Never use otherwise idle time to jump an ordinary failed check's backoff.
            let latest = runs::Entity::find()
                .select_only()
                .column(runs::Column::State)
                .filter(runs::Column::SubscriptionItemId.eq(&key.item_id))
                .filter(runs::Column::WindowId.is_null())
                .filter(runs::Column::DryRequest.is_null())
                .order_by_desc(runs::Column::CommandId)
                .into_tuple::<String>()
                .one(tx)
                .await?;
            if latest.as_deref() != Some("completed") {
                return Ok(None);
            }
        } else if ordinary_only {
            if !config.enabled || state.paused_reason.is_some() {
                return Ok(None);
            }
        } else if !scheduled(&state, config)? || state.next_check_at_ms.is_none_or(|due| due > now)
        {
            return Ok(None);
        }
        // The independent settlement path validates its reservation and live
        // provider terms before it admits the specifically authorized pull.
        if !matches!(admission, Admission::AutoCancelPull)
            && !Box::pin(self.inventory_allows_subscription_in(tx, workspace, draft, now)).await?
        {
            // Keep excluded subscriptions out of the due queue without pausing
            // them. Recheck even if the next inventory only reuses old links.
            if matches!(admission, Admission::Scheduled) {
                let mut update = state.into_active_model();
                let delay = retry::Fault::Other.plan(config.interval_secs, 0, 0).wait_ms;
                update.next_check_at_ms = Set(Some(now.saturating_add(delay)));
                update.update(tx).await?;
            }
            return Ok(None);
        }
        let manual = if matches!(admission, Admission::Manual) {
            state.next_check_at_ms.map(|due| ManualCheck {
                due,
                workspace,
                item,
                artifact,
            })
        } else {
            None
        };
        let earliest = effective_check_time(tx, workspace, item, now, manual)
            .await?
            .at;
        if earliest > now {
            // Avoid rechecking a prematurely woken schedule on every tick.
            if matches!(admission, Admission::Scheduled) {
                let mut update = state.into_active_model();
                update.next_check_at_ms = Set(Some(earliest));
                update.update(tx).await?;
            }
            return Ok(None);
        }
        let Some(route) = self.subscription_route_in(tx, workspace, item).await? else {
            return Ok(None);
        };
        let mut queue = windows(&state)?;
        let mut history_queue = None;
        let window = if history {
            let Some(next) = history::select(&mut queue, item, target_caps, now)? else {
                return Ok(None);
            };
            history_queue = match history::pack_for_admission(&queue) {
                Ok(bytes) => Some(bytes),
                Err(Error::Capacity) => return Ok(None),
                Err(error) => return Err(error),
            };
            Some(next)
        } else if ordinary_only {
            None
        } else {
            next_window(&queue, config.enabled).cloned()
        };
        if config.manual_only && matches!(admission, Admission::Scheduled) && window.is_none() {
            return Ok(None);
        }
        let dry = window.as_ref().is_some_and(|w| w.dry_run);
        let process = if dry {
            None
        } else {
            Some(PairProcess::selected(self, &draft.source_provider, artifact).await?)
        };
        // The caller holds the management lock. Recheck the actual selection
        // before merging a pending receipt or reserving a job in this transaction.
        if let Some(account) = &config.account_ref {
            let kind = match &admission {
                Admission::Scheduled | Admission::History | Admission::CheckHistory(_) => {
                    RunKind::selected(window.as_ref())
                }
                Admission::AutoCancelPull => RunKind::ReserveAutoCancelPull,
                _ => RunKind::Exclusive,
            };
            if self
                .account_blocker(
                    tx,
                    &config.execution_node_id,
                    account,
                    &key.item_id,
                    kind,
                    process.as_ref(),
                )
                .await?
                .is_some()
            {
                return Ok(None);
            }
        }
        let command = ::uuid::Uuid::now_v7().to_string();
        if window.is_none()
            && matches!(admission, Admission::Scheduled)
            && !self
                .prepare_scheduled_merge(tx, key, item, &command, now)
                .await?
        {
            return Ok(None);
        }
        if dry && config.execution_node_id != self.node_id {
            return Err(Error::Invalid(
                "discovery preview requires the publishing node",
            ));
        }
        let mode = match &window {
            Some(w) => IncrementalDiscovery::Backfill {
                after: w.after.to_vec(),
                through: w.through.to_vec(),
            },
            None if state.checkpoint_bytes.is_empty() => IncrementalDiscovery::Initial,
            None => IncrementalDiscovery::Checkpoint(state.checkpoint_bytes.clone()),
        };
        let mut ext =
            records::read_subscription_ext_in(tx, workspace, &draft.source_provider, &item.item_id)
                .await?;
        if history
            && ext
                .as_ref()
                .is_some_and(|ext| ext.pending_filter_rebind.is_some())
        {
            return Ok(None);
        }
        // Probing is optional. Check the same eligibility rules before disk I/O,
        // then repeat them with the reservation before freezing any state.
        if let Admission::CheckHistory(eligible) = admission {
            *eligible = true;
            return Ok(None);
        }
        let mut ext_dirty = false;
        if let Some(ext_ref) = ext.as_mut()
            && let Some(pending) = ext_ref.pending_filter_rebind.as_mut()
            && !pending.catalog_committed
        {
            if subscription_revision_counter(item.revision)
                >= subscription_revision_counter(pending.target_revision)
                && config.filters.normalized() == pending.next_filters.normalized()
            {
                pending.catalog_committed = true;
                ext_dirty = true;
            } else {
                ext_ref.pending_filter_rebind = None;
                ext_dirty = true;
            }
        }
        let mut run_ctx = SubscriptionRunContext {
            history_target: (history && target_caps.is_some_and(|caps| caps.history_target))
                .then(|| draft.external_id.value.clone()),
            ..Default::default()
        };
        if matches!(mode, IncrementalDiscovery::Initial) {
            match target_caps.filter(|caps| !caps.initial_windows.is_empty()) {
                None => {
                    if config.initial_window.is_some() {
                        return Err(Error::Invalid(
                            "provider target does not support initial_window",
                        ));
                    }
                }
                Some(caps) => {
                    let ext_ref = ext.get_or_insert_with(|| {
                        SubscriptionRuntimeExt::empty(
                            workspace,
                            &draft.source_provider,
                            &item.item_id,
                        )
                    });
                    let effective_window = config
                        .initial_window
                        .clone()
                        .or_else(|| caps.effective_default_initial_window());
                    let window_edited_before_checkpoint =
                        frozen_window_mismatch(ext_ref, effective_window.as_ref());
                    if !ext_ref.initial_window_frozen || window_edited_before_checkpoint {
                        if let Some(selected) = effective_window {
                            if !caps.supports_initial_window(&selected) {
                                return Err(Error::Invalid(
                                    "provider target does not support initial_window",
                                ));
                            }
                            match selected
                                .resolve_utc(now)
                                .map_err(|_| Error::Invalid("invalid initial_window"))?
                            {
                                ResolvedInitialWindow::After(after) => {
                                    ext_ref.initial_after = Some(after);
                                    ext_ref.head_only = false;
                                    ext_ref.frozen_initial_window = Some(selected);
                                    ext_ref.initial_window_frozen = true;
                                    ext_dirty = true;
                                }
                                ResolvedInitialWindow::HeadOnly => {
                                    ext_ref.initial_after = None;
                                    ext_ref.head_only = true;
                                    ext_ref.frozen_initial_window = Some(selected);
                                    ext_ref.initial_window_frozen = true;
                                    ext_dirty = true;
                                }
                                ResolvedInitialWindow::All => {
                                    ext_ref.initial_after = None;
                                    ext_ref.head_only = false;
                                    ext_ref.frozen_initial_window = Some(selected);
                                    ext_ref.initial_window_frozen = true;
                                    ext_dirty = true;
                                }
                            }
                        } else if ext_ref.initial_window_frozen {
                            ext_ref.initial_window_frozen = false;
                            ext_ref.frozen_initial_window = None;
                            ext_ref.initial_after = None;
                            ext_ref.head_only = false;
                            ext_dirty = true;
                        }
                    }
                    if ext_ref.head_only {
                        if requires_full_pull {
                            return Err(Error::Invalid(
                                "head_only initial window cannot prove auto-cancel completion",
                            ));
                        }
                        run_ctx.head_only = true;
                    } else if let Some(after) = &ext_ref.initial_after {
                        run_ctx.initial_after = Some(after.clone());
                    }
                }
            }
        }
        if target_caps.is_some_and(|caps| caps.author_username)
            && let Some(account_id) = &config.account_ref
            && let Some(username) = records::find_verified_author_username_in(
                tx,
                workspace,
                &draft.source_provider,
                &item.item_id,
                account_id,
            )
            .await?
        {
            run_ctx.author_username = Some(username);
        }
        if matches!(mode, IncrementalDiscovery::Checkpoint(_))
            && target_caps.is_some_and(|caps| caps.filter_rebind)
            && let Some(pending) = ext
                .as_ref()
                .and_then(|ext| ext.pending_filter_rebind.as_ref())
                .filter(|pending| pending.catalog_committed)
        {
            run_ctx.previous_filters =
                Some(filters_for_plugin(&pending.previous_filters, target_caps)?);
        }
        let effective_filters = filters_for_plugin(&config.filters, target_caps)?;
        let request = SubmitJob {
            key: job_key(&command)?,
            publication_scope: jobs::publication_scope(
                &item.item_id,
                &draft.source_provider,
                workspace,
                &self.node_id,
            )?,
            target_node: self.node_id.clone(),
            plugin_id: draft.source_provider.clone(),
            artifact: artifact.into(),
            space: weft_storage::items::ItemSpaceKey {
                app_id: "trove".into(),
                workspace_id: workspace.into(),
            },
            parent_item_id: config.parent_item_id.clone(),
            source: draft.external_id.value.clone(),
            expected_root: None,
            incremental: Some(mode),
            name: if draft.title.is_empty() {
                item.item_id.clone()
            } else {
                draft.title.replace('/', "∕")
            },
            max_file_bytes: MAX_FILE_BYTES,
        };
        request.validate()?;
        let mut retry = if history {
            Vec::new()
        } else {
            retry_queue(&state)?
        };
        let completed_targets: Vec<String> = if window.is_none() {
            ext.as_ref()
                .map(|ext| ext.completed_targets.keys().cloned().collect())
                .unwrap_or_default()
        } else {
            Vec::new()
        };
        let mut context = run_context(
            &effective_filters,
            &state,
            &retry,
            &completed_targets,
            (!run_ctx.is_empty()).then_some(&run_ctx),
        )?;
        let mut verified_siblings = 0u32;
        if let (Some(scan), Some(ext)) = (scan, &ext)
            && !requires_full_pull
            && !ext_dirty
            && !run_ctx.head_only
            && window.is_none()
            && state.checkpoint_bytes.is_empty()
            && ext
                .last_run_proof
                .as_ref()
                .is_some_and(|p| p.command_id == scan.command)
            && scan.skip == state.skip_keys
            && scan.retry == retry
            && scan.completed == ext.completed_targets
            && target_caps.is_some_and(|caps| caps.retry_scan)
        {
            use base64::{Engine, engine::general_purpose::STANDARD};
            let mut params: serde_json::Map<_, _> =
                serde_json::from_slice(&context).map_err(|_| Error::Schema)?;
            // Never authorize a repair with a truncated set of holes or completion proofs.
            if params
                .get("retry_keys")
                .and_then(|v| v.as_array())
                .map(Vec::len)
                == Some(retry.len())
                && params
                    .get("completed_target_keys")
                    .and_then(|v| v.as_array())
                    .map(Vec::len)
                    == Some(completed_targets.len())
            {
                params.insert(
                    "retry_scan".into(),
                    serde_json::json!({
                        "checkpoint": STANDARD.encode(&scan.checkpoint),
                        "credential_revision": scan.credential_revision,
                    }),
                );
                let bytes = serde_json::to_vec(&params).map_err(|_| Error::Schema)?;
                if bytes.len() <= MAX_CONTEXT_BYTES {
                    context = bytes;
                    verified_siblings = completed_targets.len() as u32;
                }
            }
        }
        let start = Start {
            command_id: command.clone(),
            account_id: config.account_ref.clone(),
            anonymous: config.account_ref.is_none(),
            route: Some(route).into(),
            context_json: context,
            ..Default::default()
        };
        let dry_request = if dry { Some(pack(&request)?) } else { None };
        if !dry {
            let binding = Binding {
                executor: process.ok_or(Error::Schema)?.executor,
                start_on_submit: true,
                recovery_start: None,
                source_id: item.item_id.clone(),
                source_revision: 0,
                request: request.clone(),
                placement: None,
                capture_writeback: None,
                capture_replay: None,
                view: view.cloned(),
                view_frozen: true,
                replaced_by_command_id: None,
                replaces_command_id: None,
                browser_capture: false,
            };
            let mut row = binding::ActiveModel {
                command_id: Set(command.clone()),
                digest: Set(request.digest()?),
                source_id: Set(item.item_id.clone()),
                ..Default::default()
            };
            binding_projection::set(&mut row, &binding)?;
            binding::Entity::insert(row)
                .exec_without_returning(tx)
                .await?;
            JobStore::submit_in_transaction(tx, &request, self.job_budget).await?;
            // Even the last live projection may be acknowledged before history is settled.
            JobStore::retain_details_in_transaction(tx, &request.key).await?;
            weft_storage::notify_changed(tx).await?;
            let ext_ref = ext.get_or_insert_with(|| {
                SubscriptionRuntimeExt::empty(workspace, &draft.source_provider, &item.item_id)
            });
            ext_ref.active_run_config = Some(records::ActiveRunConfigSnapshot {
                command_id: command.clone(),
                route_policy: config.route_policy.clone(),
                initial_window: config.initial_window.clone(),
            });
            ext_dirty = true;
        }
        if ext_dirty && let Some(ext) = &ext {
            records::upsert_subscription_ext_in(tx, ext).await?;
        }
        let row = runs::ActiveModel {
            command_id: Set(command.clone()),
            subscription_item_id: Set(item.item_id.clone()),
            execution_node_id: Set(config.execution_node_id.clone()),
            window_id: Set(window.map(|w| w.window_id)),
            dry_request: Set(dry_request),
            start_selectors: Set(pack(&start)?),
            started_at_ms: Set(now),
            finished_at_ms: Set(None),
            state: Set("running".into()),
            discovered: Set(0),
            skipped: Set(0),
            published: Set(0),
            failed: Set(0),
            error: Set(None),
            diagnostic_label: Set(None),
            previous_checkpoint: Set(state.checkpoint_bytes.clone()),
            committed_checkpoint: Set(state.checkpoint_bytes.clone()),
            compact_pending: Set(false),
        }
        .insert(tx)
        .await?;
        let mut runtime = state.into_active_model();
        if let Some(bytes) = history_queue {
            runtime.backfill_windows = Set(bytes);
        }
        if !dry && !matches!(admission, Admission::Manual) && retry.len() > 1 {
            // An executor's account and route may leave none of the offered retries visible.
            retry.rotate_left(1);
            runtime.retry_keys = Set(pack_queue(&retry)?);
        }
        runtime.active_command_id = Set(Some(command));
        runtime.update(tx).await?;
        if verified_siblings > 0 {
            tracing::info!(target: "trove::management", event="subscription.admit", job_id=%row.command_id,
                subscription_id=%item.item_id, provider_id=%draft.source_provider, verified_siblings,
                "verified retry discovery boundary selected");
        }
        Ok(Some(row))
    }

    /// Returns true if another subscription already has an active, non-paused,
    /// non-projecting occurrence on the same execution node and account.
    pub(crate) async fn has_active_account_run(
        &self,
        execution_node_id: &str,
        account_id: &str,
        exclude_subscription_id: &str,
    ) -> Result<bool> {
        self.has_conflicting_account_run(
            execution_node_id,
            account_id,
            exclude_subscription_id,
            RunKind::Exclusive,
            None,
        )
        .await
    }

    pub(crate) async fn has_conflicting_account_run(
        &self,
        execution_node_id: &str,
        account_id: &str,
        exclude_subscription_id: &str,
        kind: RunKind,
        process: Option<&PairProcess>,
    ) -> Result<bool> {
        Ok(self
            .account_blocker(
                &self.connection,
                execution_node_id,
                account_id,
                exclude_subscription_id,
                kind,
                process,
            )
            .await?
            .is_some())
    }

    async fn account_blocker(
        &self,
        db: &impl ConnectionTrait,
        execution_node_id: &str,
        account_id: &str,
        exclude_subscription_id: &str,
        kind: RunKind,
        process: Option<&PairProcess>,
    ) -> Result<Option<String>> {
        let active_commands: Vec<String> = states::Entity::find()
            .select_only()
            .column(states::Column::ActiveCommandId)
            .filter(states::Column::ActiveCommandId.is_not_null())
            .filter(states::Column::PausedReason.is_null())
            .filter(states::Column::SubscriptionItemId.ne(exclude_subscription_id))
            .into_tuple::<Option<String>>()
            .all(db)
            .await?
            .into_iter()
            .flatten()
            .collect();
        if active_commands.is_empty() {
            return Ok(None);
        }
        let reservations = if kind == RunKind::ReserveAutoCancelPull {
            records::list_inventory_auto_cancels_in(db, Some(account_id), None).await?
        } else {
            Vec::new()
        };
        for chunk in active_commands.chunks(128) {
            let active_runs = runs::Entity::find()
                .filter(runs::Column::CommandId.is_in(chunk.iter().cloned()))
                .filter(runs::Column::ExecutionNodeId.eq(execution_node_id))
                .filter(runs::Column::FinishedAtMs.is_null())
                .filter(runs::Column::State.ne("projecting"))
                .filter(runs::Column::State.ne("retry_wait"))
                .all(db)
                .await?;
            for run in active_runs {
                if selectors(&run)?.account_id.as_deref() != Some(account_id) {
                    continue;
                }
                if execution_node_id != self.node_id
                    || kind == RunKind::Exclusive
                    || (kind == RunKind::Ordinary && run.window_id.is_none())
                {
                    return Ok(Some(run.command_id));
                }
                let state = states::Entity::find_by_id(&run.subscription_item_id)
                    .one(db)
                    .await?
                    .ok_or(Error::Schema)?;
                if kind == RunKind::ReserveAutoCancelPull {
                    if run_kind::owns_active_pull(self, db, &state, &run, &reservations).await? {
                        continue;
                    }
                    return Ok(Some(run.command_id));
                }
                let frozen = PairProcess::frozen(self, db, &run).await?;
                if kind.conflicts(RunKind::stored(db, &state, &run, account_id).await?)
                    || !PairProcess::matches(process, Some(&frozen))
                {
                    return Ok(Some(run.command_id));
                }
            }
        }
        Ok(None)
    }

    pub(crate) async fn resume_credential_run(
        &self,
        item: &SubscriptionItem,
        run: &runs::Model,
        failed_revision: i64,
        now: i64,
    ) -> Result<bool> {
        self.leave_credential_pause(item, run, failed_revision, now, true)
            .await
    }

    /// An interrupted retry still owns the failed command. Restore its original
    /// pause if the artifact or inventory changed before the job was claimed.
    pub(crate) async fn recheck_credential_retry(
        &self,
        item: &SubscriptionItem,
        run: &runs::Model,
        failed_revision: i64,
        artifact_changed: bool,
        request: &SubmitJob,
    ) -> Result<bool> {
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let Some(row) = states::Entity::find_by_id(&run.subscription_item_id)
                .filter(states::Column::ActiveCommandId.eq(&run.command_id))
                .filter(states::Column::PausedReason.is_null())
                .filter(states::Column::PausedCredentialRevision.eq(failed_revision))
                .one(&tx)
                .await?
            else {
                return Ok(false);
            };
            if !artifact_changed
                && Box::pin(self.inventory_allows_local_command_in(
                    &tx,
                    item,
                    request,
                    &selectors(run)?,
                ))
                .await?
            {
                return Ok(true);
            }
            let changed = runs::Entity::update_many()
                .col_expr(runs::Column::State, Expr::val("failed"))
                .filter(runs::Column::CommandId.eq(&run.command_id))
                .filter(runs::Column::ExecutionNodeId.eq(&self.node_id))
                .filter(runs::Column::State.eq("retrying"))
                .filter(runs::Column::FinishedAtMs.is_null())
                .exec(&tx)
                .await?;
            if changed.rows_affected == 0 {
                return Ok(false);
            }
            let mut runtime = row.into_active_model();
            runtime.paused_reason = Set(Some("credentials".into()));
            runtime.next_check_at_ms = Set(None);
            runtime.update(&tx).await?;
            Ok(false)
        }
        .await;
        finish(tx, result).await
    }

    /// A changed account or plugin artifact needs a fresh occurrence.
    pub(crate) async fn leave_credential_pause(
        &self,
        item: &SubscriptionItem,
        run: &runs::Model,
        failed_revision: i64,
        now: i64,
        reuse: bool,
    ) -> Result<bool> {
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let row = states::Entity::find_by_id(&run.subscription_item_id)
                .one(&tx)
                .await?
                .ok_or(Error::Schema)?;
            if row.paused_reason.as_deref() != Some("credentials")
                || row.paused_credential_revision != Some(failed_revision)
                || row
                    .active_command_id
                    .as_ref()
                    .is_some_and(|id| id != &run.command_id)
            {
                return Ok(false);
            }
            if !Box::pin(self.inventory_allows_subscription_in(
                &tx,
                &row.workspace_id,
                &item.subscription,
                now,
            ))
            .await?
            {
                return Ok(false);
            }
            let current = runs::Entity::find_by_id(&run.command_id)
                .one(&tx)
                .await?
                .ok_or(Error::Schema)?;
            if reuse && let Some(account) = selectors(&current)?.account_id {
                if let Some(until) =
                    records::provider_hold_until(&tx, &row.workspace_id, &row.provider_id, &account)
                        .await?
                    && until > now
                {
                    self.observe_provider_hold(
                        &row.workspace_id,
                        &row.provider_id,
                        &account,
                        until,
                    )?;
                    return Ok(false);
                }
                // A remote pull's binding targets the publisher, not its assignee.
                let kind = RunKind::recovery(
                    &tx,
                    &row,
                    &current,
                    &account,
                    current.execution_node_id == self.node_id,
                )
                .await?;
                let process = if kind == RunKind::Exclusive {
                    None
                } else {
                    Some(PairProcess::frozen(self, &tx, &current).await?)
                };
                if self
                    .account_blocker(
                        &tx,
                        &current.execution_node_id,
                        &account,
                        &current.subscription_item_id,
                        kind,
                        process.as_ref(),
                    )
                    .await?
                    .is_some()
                {
                    return Ok(false);
                }
            }
            let mut history = current.into_active_model();
            let wake = reuse
                || !item.subscription.config.manual_only
                || has_pending_window(&row, item.subscription.config.enabled)?;
            let workspace_id = row.workspace_id.clone();
            let provider_id = row.provider_id.clone();
            let item_id = row.subscription_item_id.clone();
            let mut runtime = row.into_active_model();
            runtime.paused_reason = Set(None);
            runtime.next_check_at_ms = Set(wake.then_some(now));
            if reuse {
                runtime.active_command_id = Set(Some(run.command_id.clone()));
                history.finished_at_ms = Set(None);
                history.state = Set("retrying".into());
            } else {
                runtime.active_command_id = Set(None);
                runtime.paused_credential_revision = Set(None);
                if run.finished_at_ms.is_none() {
                    history.finished_at_ms = Set(Some(now));
                }
            }
            runtime.update(&tx).await?;
            history.update(&tx).await?;
            if !reuse {
                clear_active_run_ext_in(
                    &tx,
                    &workspace_id,
                    &provider_id,
                    &item_id,
                    &run.command_id,
                )
                .await?;
            }
            if !reuse && run.dry_request.is_none() {
                settle_run_details(&tx, &run.command_id).await?;
            }
            Ok(true)
        }
        .await;
        finish(tx, result).await
    }
}

async fn clear_active_run_ext_in(
    tx: &DatabaseTransaction,
    workspace_id: &str,
    provider_id: &str,
    item_id: &str,
    command_id: &str,
) -> Result<()> {
    let Some(mut ext) =
        records::read_subscription_ext_in(tx, workspace_id, provider_id, item_id).await?
    else {
        return Ok(());
    };
    let mut dirty = false;
    if ext.resumable_retry.is_some() {
        ext.resumable_retry = None;
        dirty = true;
    }
    if ext.active_run_config.is_some() {
        ext.active_run_config = None;
        dirty = true;
    }
    if ext
        .active_run_proof
        .as_ref()
        .is_some_and(|p| p.command_id == command_id)
    {
        ext.active_run_proof = None;
        dirty = true;
    }
    if dirty {
        records::upsert_subscription_ext_in(tx, &ext).await?;
    }
    Ok(())
}

async fn credential_pause(
    tx: &DatabaseTransaction,
    key: &SubscriptionKey,
) -> Result<Option<(states::Model, String)>> {
    let Some(row) = states::Entity::find_by_id(&key.item_id)
        .filter(states::Column::WorkspaceId.eq(&key.workspace_id))
        .filter(states::Column::PausedReason.eq("credentials"))
        .one(tx)
        .await?
    else {
        return Ok(None);
    };
    let id =
        records::read_subscription_ext_in(tx, &key.workspace_id, &row.provider_id, &key.item_id)
            .await?
            .and_then(|ext| ext.last_credential_pause_id)
            .ok_or(Error::Schema)?;
    Ok(Some((row, id)))
}

impl ManagementStore {
    /// Persist or validate the per-`command_id` intent for `SetSubscriptionEnabled`.
    /// Rejects conflicting intent (including changing `clear_credential_pause`) with `Error::Conflict`.
    pub(crate) async fn prepare_subscription_enabled_command(
        &self,
        command_id: &str,
        key: &SubscriptionKey,
        enabled: bool,
        clear_credential_pause: bool,
    ) -> Result<records::SubscriptionEnabledCommandReceipt> {
        uuid(command_id)?;
        validate_key(key)?;
        if clear_credential_pause && !enabled {
            return Err(Error::Invalid(
                "clear_credential_pause requires enabled = true",
            ));
        }
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            if let Some(existing) =
                records::read_subscription_enabled_cmd_in(&tx, command_id).await?
            {
                if !existing.matches_intent(
                    &key.workspace_id,
                    &key.item_id,
                    enabled,
                    clear_credential_pause,
                ) {
                    return Err(Error::Conflict);
                }
                return Ok(existing);
            }
            // Freeze the target before the separate Catalog commit, including a no-op.
            let target = if clear_credential_pause {
                credential_pause(&tx, key).await?.map(|(_, id)| id)
            } else {
                None
            };
            let receipt = records::SubscriptionEnabledCommandReceipt::new(
                command_id.to_owned(),
                key.workspace_id.clone(),
                key.item_id.clone(),
                enabled,
                clear_credential_pause,
                target,
            );
            records::upsert_subscription_enabled_cmd_in(&tx, &receipt).await?;
            Ok(receipt)
        }
        .await;
        finish(tx, result).await
    }

    /// Commit the receipt and any matching pause settlement in one transaction.
    pub(crate) async fn complete_subscription_enabled_command(
        &self,
        key: &SubscriptionKey,
        prepared: &records::SubscriptionEnabledCommandReceipt,
        manual_only: bool,
    ) -> Result<Option<String>> {
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let mut receipt = records::read_subscription_enabled_cmd_in(&tx, &prepared.command_id)
                .await?
                .ok_or(Error::Conflict)?;
            if !receipt.matches_intent(
                &key.workspace_id,
                &key.item_id,
                prepared.enabled,
                prepared.clear_credential_pause,
            ) || receipt.target_pause_id != prepared.target_pause_id
            {
                return Err(Error::Conflict);
            }
            if receipt.applied {
                return Ok((false, None));
            }
            receipt.applied = true;
            records::upsert_subscription_enabled_cmd_in(&tx, &receipt).await?;
            if !prepared.enabled {
                if let Some(row) = states::Entity::find_by_id(&key.item_id)
                    .filter(states::Column::WorkspaceId.eq(&key.workspace_id))
                    .one(&tx)
                    .await?
                    && let Some(active_id) = row.active_command_id.clone()
                {
                    let run = runs::Entity::find_by_id(&active_id)
                        .filter(runs::Column::SubscriptionItemId.eq(&key.item_id))
                        .one(&tx)
                        .await?
                        .ok_or(Error::Schema)?;
                    if run.state == "retry_wait" && run.finished_at_ms.is_none() {
                        let now = self.now_ms();
                        let workspace_id = row.workspace_id.clone();
                        let provider_id = row.provider_id.clone();
                        let item_id = row.subscription_item_id.clone();
                        let preview = has_pending_preview(&row)?;
                        let is_local_live =
                            run.dry_request.is_none() && run.execution_node_id == self.node_id;
                        let needs_settle = run.dry_request.is_none();
                        let mut runtime = row.into_active_model();
                        runtime.active_command_id = Set(None);
                        runtime.next_check_at_ms = Set(preview.then_some(now));
                        runtime.update(&tx).await?;
                        let mut history = run.into_active_model();
                        history.state = Set("failed".into());
                        history.finished_at_ms = Set(Some(now));
                        history.update(&tx).await?;
                        clear_active_run_ext_in(
                            &tx,
                            &workspace_id,
                            &provider_id,
                            &item_id,
                            &active_id,
                        )
                        .await?;
                        if needs_settle {
                            settle_run_details(&tx, &active_id).await?;
                        }
                        return Ok((true, is_local_live.then_some(active_id)));
                    }
                }
                return Ok((false, None));
            }
            let Some(target) = receipt.target_pause_id else {
                return Ok((false, None));
            };
            let Some((row, current)) = credential_pause(&tx, key).await? else {
                return Ok((false, None));
            };
            if target != current {
                return Ok((false, None));
            }
            let now = self.now_ms();
            let workspace_id = row.workspace_id.clone();
            let provider_id = row.provider_id.clone();
            let item_id = row.subscription_item_id.clone();
            let active_command_id = row.active_command_id.clone();
            let wake = !manual_only || has_pending_window(&row, prepared.enabled)?;
            let mut runtime = row.into_active_model();
            runtime.paused_reason = Set(None);
            runtime.paused_credential_revision = Set(None);
            runtime.active_command_id = Set(None);
            runtime.next_check_at_ms = Set(wake.then_some(now));
            runtime.update(&tx).await?;
            let mut reclaim = None;
            if let Some(abandoned_id) = active_command_id {
                let run = runs::Entity::find_by_id(&abandoned_id)
                    .filter(runs::Column::SubscriptionItemId.eq(&key.item_id))
                    .one(&tx)
                    .await?
                    .ok_or(Error::Schema)?;
                let is_local_live =
                    run.dry_request.is_none() && run.execution_node_id == self.node_id;
                let needs_settle = run.dry_request.is_none();
                if run.finished_at_ms.is_none() {
                    let mut history = run.into_active_model();
                    history.finished_at_ms = Set(Some(now));
                    history.update(&tx).await?;
                }
                clear_active_run_ext_in(&tx, &workspace_id, &provider_id, &item_id, &abandoned_id)
                    .await?;
                if needs_settle {
                    settle_run_details(&tx, &abandoned_id).await?;
                }
                if is_local_live {
                    reclaim = Some(abandoned_id);
                }
            }
            Ok((true, reclaim))
        }
        .await;
        let (cleared, reclaim) = finish(tx, result).await?;
        if cleared {
            self.inventory_wake.notify_waiters();
            self.inventory_wake.notify_one();
        }
        Ok(reclaim)
    }

    /// Keep history for a removed Item, but stop polling it once its last run drains.
    pub(crate) async fn deleted_subscription_run(
        &self,
        workspace: &str,
        id: &str,
    ) -> Result<Option<(String, runs::Model)>> {
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let Some(row) = states::Entity::find_by_id(id)
                .filter(states::Column::WorkspaceId.eq(workspace))
                .one(&tx)
                .await?
            else {
                return Ok(None);
            };
            if let Some(command) = &row.active_command_id {
                let run = runs::Entity::find_by_id(command)
                    .filter(runs::Column::SubscriptionItemId.eq(id))
                    .one(&tx)
                    .await?
                    .ok_or(Error::Schema)?;
                return Ok(Some((row.provider_id, run)));
            }
            if row.next_check_at_ms.is_some() || row.paused_reason.is_some() {
                let mut runtime = row.into_active_model();
                runtime.next_check_at_ms = Set(None);
                runtime.paused_reason = Set(None);
                runtime.paused_credential_revision = Set(None);
                runtime.update(&tx).await?;
            }
            Ok(None)
        }
        .await;
        finish(tx, result).await
    }

    pub(crate) async fn finish_subscription(
        &self,
        item: Option<&SubscriptionItem>,
        run: &runs::Model,
        mut outcome: RunOutcome,
        now: i64,
    ) -> Result<()> {
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let state = states::Entity::find_by_id(&run.subscription_item_id)
                .one(&tx)
                .await?
                .ok_or(Error::Schema)?;
            let current = runs::Entity::find_by_id(&run.command_id)
                .one(&tx)
                .await?
                .ok_or(Error::NotFound)?;
            if current.finished_at_ms.is_some() {
                return Ok(None);
            }
            if state.active_command_id.as_deref() != Some(&run.command_id)
                || state.checkpoint_bytes != current.committed_checkpoint
            {
                return Err(Error::Conflict);
            }
            // A completed ingest still needs compaction if its history checkpoint is invalid.
            let ingest_completed = outcome.state == "completed";
            let mut queue = windows(&state)?;
            let preview_pending = next_window(&queue, false).is_some();
            let mut automatic = false;
            let mut progress = None;
            let mut checkpoint = state.checkpoint_bytes.clone();
            let mut checkpoint_settled = false;
            if let Some(id) = &current.window_id {
                let window = queue
                    .iter_mut()
                    .find(|v| &v.window_id == id)
                    .ok_or(Error::Schema)?;
                if window.history.is_set() {
                    automatic = true;
                    let paused = state.paused_reason.as_deref() == Some("credentials")
                        && current.state == "failed";
                    let replay = paused
                        && outcome.state == "failed"
                        && outcome.error == Some(connectrpc::ErrorCode::Unauthenticated);
                    if replay && item.is_some() {
                        return Ok(None);
                    }
                    // Cancellation and deletion release a paused command. Its page
                    // failure and retry deadline were already recorded at the pause.
                    if !(replay || paused && outcome.state == "cancelled") {
                        history_settlement::settle(window, &mut outcome, now)?;
                        progress = window.history.as_option_mut();
                    }
                } else if ingest_completed {
                    window.completed = true;
                } else if outcome.state == "previewed" {
                    if !window.dry_run {
                        return Err(Error::Schema);
                    }
                    window.previewed = true;
                }
            } else if let Some(candidate) = outcome.files.checkpoint {
                checkpoint = candidate;
                checkpoint_settled = !checkpoint.is_empty();
            }
            let completed = outcome.state == "completed";
            let ordinary = current.window_id.is_none() && current.dry_request.is_none();
            let pause =
                item.is_some() && outcome.error == Some(connectrpc::ErrorCode::Unauthenticated);
            let mut resumable_wait_state: Option<records::ResumableRetryState> = None;
            let mut resumable_wait_ms: Option<i64> = None;
            let mut resumable_replay = false;
            if let (Some(item), Some(code), "failed") = (item, outcome.error, outcome.state)
                && run.dry_request.is_none()
                && !pause
                && !automatic
                && item.subscription.config.enabled
                && current.execution_node_id == self.node_id
                && item.subscription.config.execution_node_id == self.node_id
            {
                let label = current
                    .diagnostic_label
                    .as_deref()
                    .or(outcome.diagnostic_label.as_deref());
                if let Some(server_wait) =
                    retry::resumable_rate_limit_wait_ms(code, label, outcome.retry_after_ms)
                    && let Ok(weft_ingest::jobs::JobRecord::Full(job)) =
                        JobStore::query_connection(&tx, &job_key(&current.command_id)?).await
                    && job.state == JobState::Failed
                    && !job.paused_by_user
                    && job.attempt > 0
                    && job.failure.as_ref().is_none_or(|f| {
                        !matches!(
                            f.kind,
                            weft_ingest::jobs::FailureKind::SourceChanged
                                | weft_ingest::jobs::FailureKind::Authentication
                                | weft_ingest::jobs::FailureKind::Protocol
                                | weft_ingest::jobs::FailureKind::Capacity
                        )
                    })
                {
                    let existing_ext = records::read_subscription_ext_in(
                        &tx,
                        &state.workspace_id,
                        &state.provider_id,
                        &state.subscription_item_id,
                    )
                    .await?;
                    let prev_retry = existing_ext
                        .as_ref()
                        .and_then(|e| e.resumable_retry.as_ref())
                        .filter(|r| r.command_id == current.command_id);
                    if current.state == "retry_wait"
                        && prev_retry.is_some_and(|r| r.last_failed_attempt == job.attempt)
                    {
                        resumable_replay = true;
                    } else if let Ok(binding) =
                        self.binding_connection(&tx, &current.command_id).await
                        && self
                            .resumable_retry_binding_matches_in(
                                &tx,
                                &state.workspace_id,
                                item,
                                &state,
                                &current,
                                &binding,
                            )
                            .await?
                        && Box::pin(self.inventory_allows_subscription_in(
                            &tx,
                            &state.workspace_id,
                            &item.subscription,
                            now,
                        ))
                        .await?
                    {
                        let progress =
                            resumable_job_progress_in(&tx, &current.command_id, &job).await?;
                        if progress.has_recoverable_progress() {
                            let (prev_attempts, prev_zero, prev_bytes, prev_published) =
                                match prev_retry {
                                    Some(r) => (
                                        r.attempts,
                                        r.zero_progress_attempts,
                                        r.progress_bytes,
                                        r.published_files,
                                    ),
                                    None => (0, 0, 0, 0),
                                };
                            let made_progress = progress.recoverable_staged_bytes > prev_bytes
                                || progress.published_files > prev_published;
                            let next_attempts = prev_attempts.saturating_add(1);
                            let next_zero = if made_progress {
                                0
                            } else {
                                prev_zero.saturating_add(1)
                            };
                            if next_attempts < retry::MAX_RESUMABLE_ATTEMPTS
                                && next_zero <= retry::MAX_RESUMABLE_ZERO_PROGRESS_ATTEMPTS
                            {
                                let base_cooldown = if next_zero > 0 {
                                    2 * retry::COOLDOWN_MS
                                } else {
                                    retry::COOLDOWN_MS
                                };
                                let wait_ms = std::cmp::max(base_cooldown, server_wait);
                                resumable_wait_ms = Some(wait_ms);
                                resumable_wait_state = Some(records::ResumableRetryState {
                                    command_id: current.command_id.clone(),
                                    attempts: next_attempts,
                                    zero_progress_attempts: next_zero,
                                    progress_bytes: std::cmp::max(
                                        progress.recoverable_staged_bytes,
                                        prev_bytes,
                                    ),
                                    published_files: std::cmp::max(
                                        progress.published_files,
                                        prev_published,
                                    ),
                                    last_failed_attempt: job.attempt,
                                    provider_wait_until_ms: Some(now.saturating_add(server_wait)),
                                });
                            }
                        }
                    }
                }
            }
            if resumable_replay {
                return Ok(None);
            }
            let resumable_wait = resumable_wait_state.is_some();
            let retry_job = (pause || resumable_wait) && run.dry_request.is_none();
            let mut decision = if let (Some(item), Some(code), "failed") =
                (item, outcome.error, outcome.state)
                && !pause
                && !resumable_wait
                && (automatic || item.subscription.config.enabled || preview_pending)
            {
                let label = current
                    .diagnostic_label
                    .as_deref()
                    .or(outcome.diagnostic_label.as_deref());
                let interval = item.subscription.config.interval_secs;
                let mut fault = retry::Fault::classify(code, label);
                let mut after = outcome.retry_after_ms;
                if automatic
                    && outcome.published > 0
                    && let Some(wait) = retry::plugin_limit_wait_ms(code, label, after)
                {
                    // A persisted provider floor survives even when the local
                    // interval cannot be shortened.
                    after = wait;
                    if wait <= retry::COOLDOWN_MS
                        && i64::from(interval) * 1000 > retry::COOLDOWN_MS
                        && let Some(id) = &current.window_id
                        && history_settlement::previous_succeeded(
                            &tx,
                            &current.subscription_item_id,
                            id,
                        )
                        .await?
                    {
                        fault = retry::Fault::Limited(wait);
                    }
                }
                let recover = (ordinary || automatic) && item.subscription.config.enabled;
                let previous = if fault == retry::Fault::Network {
                    // Interleaved history pages and ordinary checks have independent backoff.
                    let mut recent = runs::Entity::find();
                    if let Some(id) = &current.window_id {
                        recent = recent.filter(runs::Column::WindowId.eq(id));
                    } else {
                        recent = recent.filter(runs::Column::WindowId.is_null());
                    }
                    recent
                        .select_only()
                        .columns([runs::Column::Error, runs::Column::DiagnosticLabel])
                        .filter(runs::Column::SubscriptionItemId.eq(&run.subscription_item_id))
                        .filter(runs::Column::FinishedAtMs.is_not_null())
                        .order_by_desc(runs::Column::CommandId)
                        .limit(u64::from(if recover {
                            retry::SUBSCRIPTION_STREAK
                        } else {
                            retry::QUICK_RETRIES
                        }))
                        .into_tuple::<(Option<i32>, Option<String>)>()
                        .all(&tx)
                        .await?
                        .into_iter()
                        .take_while(|(code, label)| {
                            code.and_then(|c| connectrpc::ErrorCode::from_grpc_code(c as u32))
                                .is_some_and(|c| {
                                    retry::Fault::classify(c, label.as_deref())
                                        == retry::Fault::Network
                                })
                        })
                        .count() as u32
                } else {
                    0
                };
                let decision = if recover {
                    fault.subscription_plan(interval, previous, after, code, label)
                } else {
                    fault.plan(interval, previous, after)
                };
                Some((decision, code))
            } else {
                None
            };
            if let Some(progress) = progress
                && !completed
            {
                let delay = decision.map_or_else(
                    || item.map_or(0, |i| i64::from(i.subscription.config.interval_secs) * 1000),
                    |(decision, _)| decision.wait_ms,
                );
                progress.next_at_ms = now.saturating_add(delay);
            }
            let quarantined_targets = outcome.files.quarantined;
            let failed = outcome
                .files
                .failed
                .len()
                .saturating_add(quarantined_targets.len())
                .max(usize::from(outcome.error.is_some()));
            let raw_failed = outcome.files.failed;
            let published_targets = outcome.files.published;
            let (retry, had_retries) = if automatic {
                (None, false)
            } else {
                let skip: BTreeSet<String> = unpack(&state.skip_keys)?;
                let mut new_failures = raw_failed.clone();
                new_failures.retain(|key| !skip.contains(key));
                let offered = offered_retries(&current)?;
                let mut retry = Vec::new();
                let mut attempted = Vec::new();
                let previous = retry_queue(&state)?;
                let had_retries = !previous.is_empty();
                for key in previous {
                    let failed = new_failures.remove(&key);
                    // Discovery can fail an unoffered key again. Keep its place until it gets a turn.
                    if failed && offered.contains(&key) {
                        attempted.push(key);
                    } else if failed || !outcome.files.fulfilled.contains(&key) {
                        retry.push(key);
                    }
                }
                retry.extend(new_failures);
                retry.extend(attempted);
                (Some(pack_queue(&retry)?), had_retries)
            };
            let failed_revision = outcome
                .paused_credential_revision
                .or(state.paused_credential_revision)
                .unwrap_or(0);
            let workspace_id = state.workspace_id.clone();
            let provider_id = state.provider_id.clone();
            let item_id = state.subscription_item_id.clone();
            let run_filters = if checkpoint_settled {
                Some(offered_filters(&current)?)
            } else {
                None
            };
            let head_only = offered_head_only(&current)?;
            let run_account_id = selectors(&current)?.account_id;
            let diagnostic_label = outcome
                .error
                .map(|code| {
                    let label = current
                        .diagnostic_label
                        .clone()
                        .or(outcome.diagnostic_label)
                        .unwrap_or_else(|| format!("connect/{}", code.as_str()));
                    retry::history_label(code, label, outcome.retry_after_ms)
                })
                .transpose()?;
            // Use the frozen account even when the subscription was edited or
            // deleted during transfer. Commit its hold with the run receipt.
            if let Some(account) = run_account_id.as_deref()
                && let Some(wait) = diagnostic_label
                    .as_deref()
                    .and_then(retry::provider_wait_ms)
                && wait > 0
            {
                let until = now.saturating_add(wait);
                self.observe_provider_hold(&workspace_id, &provider_id, account, until)?;
                records::extend_provider_hold(&tx, &workspace_id, &provider_id, account, until)
                    .await?;
            }
            let resumable_due = if let (Some(wait_ms), Some(state_retry)) =
                (resumable_wait_ms, resumable_wait_state.as_mut())
            {
                let account_hold = if let Some(account) = run_account_id.as_deref() {
                    records::provider_hold_until(&tx, &workspace_id, &provider_id, account).await?
                } else {
                    None
                };
                if let Some(hold_until) = account_hold {
                    state_retry.provider_wait_until_ms = Some(
                        state_retry
                            .provider_wait_until_ms
                            .map_or(hold_until, |existing| std::cmp::max(existing, hold_until)),
                    );
                }
                let due = std::cmp::max(now.saturating_add(wait_ms), account_hold.unwrap_or(0));
                if let Some(code) = outcome.error {
                    decision = Some((
                        retry::Decision {
                            wait_ms: due.saturating_sub(now),
                            reason: retry::RATE_LIMITED,
                            attempt: state_retry.attempts,
                            provider_delay: true,
                        },
                        code,
                    ));
                }
                Some(due)
            } else {
                None
            };
            let run_succeeded = completed && outcome.error.is_none() && failed == 0;
            let all_expected_published_and_projected =
                outcome.files.all_expected_published_and_projected;
            let next = item.and_then(|item| {
                let config = &item.subscription.config;
                let pending_window = next_window(&queue, config.enabled);
                let pending = pending_window.is_some();
                let independent_pending_window = pending_window.is_some_and(|window| {
                    current.window_id.as_deref() != Some(window.window_id.as_str())
                });
                if let Some(due) = resumable_due {
                    Some(due)
                } else if pause || (!config.enabled && !pending) {
                    None
                } else if automatic {
                    if config.manual_only && !pending {
                        None
                    } else {
                        // A credential pause clears the ordinary due time.
                        Some(state.next_check_at_ms.unwrap_or(now))
                    }
                } else if let Some((decision, _)) = decision {
                    if config.manual_only && !pending {
                        None
                    } else {
                        Some(now.saturating_add(decision.wait_ms))
                    }
                } else if ((completed || outcome.state == "previewed") && pending)
                    || (config.manual_only && independent_pending_window)
                {
                    Some(now)
                } else if config.manual_only {
                    None
                } else {
                    let due = now.saturating_add(i64::from(config.interval_secs) * 1000);
                    if ordinary
                        && run_succeeded
                        && all_expected_published_and_projected
                        && checkpoint_settled
                        && !had_retries
                        && current.state == "running"
                        && current.error.is_none()
                        && let Some(hint) = checkpoint_due_ms(
                            &state.checkpoint_bytes,
                            &checkpoint,
                            current.started_at_ms,
                            now,
                        )
                    {
                        return Some(std::cmp::min(due, hint));
                    }
                    Some(due)
                }
            });
            let committed_checkpoint = if resumable_wait {
                state.checkpoint_bytes.clone()
            } else {
                checkpoint.clone()
            };
            let mut model = state.into_active_model();
            if !resumable_wait && let Some(retry) = retry {
                model.retry_keys = Set(retry);
                model.checkpoint_bytes = Set(checkpoint.clone());
            }
            model.active_command_id = Set(retry_job.then(|| run.command_id.clone()));
            model.backfill_windows = Set(pack(&queue)?);
            model.next_check_at_ms = Set(next);
            model.paused_reason = Set(pause.then(|| "credentials".into()));
            model.paused_credential_revision = Set(pause.then_some(failed_revision));
            model.update(&tx).await?;
            let mut ext =
                records::read_subscription_ext_in(&tx, &workspace_id, &provider_id, &item_id)
                    .await?
                    .unwrap_or_else(|| {
                        SubscriptionRuntimeExt::empty(&workspace_id, &provider_id, &item_id)
                    });
            if pause {
                ext.last_credential_pause_id = Some(::uuid::Uuid::now_v7().to_string());
            }
            if let Some(resumable) = resumable_wait_state {
                ext.resumable_retry = Some(resumable);
            } else if retry_job {
                // Credential pause retains the same command_id: preserve cumulative and
                // zero-progress counters monotonically across auth pauses, syncing
                // `last_failed_attempt` with the paused job's attempt.
                if let Some(resumable) = ext
                    .resumable_retry
                    .as_mut()
                    .filter(|r| r.command_id == current.command_id)
                    && let Ok(weft_ingest::jobs::JobRecord::Full(job)) =
                        JobStore::query_connection(&tx, &job_key(&current.command_id)?).await
                {
                    resumable.last_failed_attempt =
                        std::cmp::max(resumable.last_failed_attempt, job.attempt);
                }
            } else {
                ext.resumable_retry = None;
                ext.active_run_config = None;
            }
            let active_proof = if retry_job {
                None
            } else {
                ext.active_run_proof
                    .take()
                    .filter(|proof| proof.command_id == current.command_id)
            };
            let (proof_account_id, proof_cred_rev, proof_remote_key) = match active_proof {
                Some(proof) if run_account_id.as_deref() == Some(proof.account_id.as_str()) => (
                    Some(proof.account_id),
                    Some(proof.credential_revision),
                    Some(proof.remote_account_key),
                ),
                _ => (run_account_id, None, None),
            };
            if !retry_job && !automatic {
                let proof = records::LastRunExecutionProof {
                    command_id: current.command_id.clone(),
                    account_id: proof_account_id,
                    credential_revision: proof_cred_rev,
                    remote_account_key: proof_remote_key,
                    execution_node_id: current.execution_node_id.clone(),
                    ordinary,
                    head_only,
                    succeeded: run_succeeded,
                    all_expected_published_and_projected,
                    // Strictly require THIS fresh run to settle its own explicit candidate
                    // checkpoint (including an explicitly returned unchanged checkpoint); never
                    // certify completion from stale prior-run checkpoint bytes when absent.
                    checkpoint_settled,
                };
                // Retain proofs referenced by any active auto-cancel reservation on this
                // subscription so intervening previews/backfills cannot overwrite them.
                let active_cmds: BTreeSet<String> =
                    records::list_inventory_auto_cancels_in(&tx, None, None)
                        .await?
                        .into_iter()
                        .filter(|(_, res)| {
                            res.subscription_item_id.as_deref() == Some(item_id.as_str())
                                && !matches!(
                                    res.state,
                                    records::AutoCancelState::Completed
                                        | records::AutoCancelState::Revoked
                                        | records::AutoCancelState::Alerted
                                )
                        })
                        .flat_map(|(_, res)| res.pull_command_ids.into_iter())
                        .collect();
                ext.retained_run_proofs
                    .retain(|cmd, _| active_cmds.contains(cmd));
                if active_cmds.contains(&current.command_id) {
                    if ext.retained_run_proofs.len() >= 16
                        && !ext.retained_run_proofs.contains_key(&current.command_id)
                        && let Some(oldest) = ext.retained_run_proofs.keys().next().cloned()
                    {
                        ext.retained_run_proofs.remove(&oldest);
                    }
                    ext.retained_run_proofs
                        .insert(current.command_id.clone(), proof.clone());
                }
                ext.last_run_proof = Some(proof);
                if ordinary {
                    for published_key in published_targets.keys() {
                        ext.quarantined_targets.remove(published_key);
                    }
                    if !quarantined_targets.is_empty() {
                        for quarantined_key in quarantined_targets.keys() {
                            ext.completed_targets.remove(quarantined_key);
                        }
                        ext.record_quarantined_targets(&quarantined_targets);
                    }
                    if run_succeeded || (completed && raw_failed.is_empty()) {
                        ext.completed_targets.clear();
                    } else {
                        for failed_key in &raw_failed {
                            ext.completed_targets.remove(failed_key);
                            ext.quarantined_targets.remove(failed_key);
                        }
                        ext.record_completed_targets(&published_targets);
                    }
                }
            }
            if !resumable_wait && let Some(run_filters) = run_filters {
                ext.committed_filters = Some(run_filters.clone());
                if ext.pending_filter_rebind.as_ref().is_some_and(|pending| {
                    pending.next_filters.normalized() == run_filters.normalized()
                }) {
                    ext.pending_filter_rebind = None;
                    ext.completed_targets.clear();
                    ext.quarantined_targets.clear();
                }
            }
            records::upsert_subscription_ext_in(&tx, &ext).await?;
            records::save_run_skips(
                &tx,
                &workspace_id,
                &provider_id,
                &current.command_id,
                outcome.skipped,
                &outcome.skip_counts,
            )
            .await?;
            let mut history = current.into_active_model();
            history.state = Set(if resumable_wait {
                "retry_wait".into()
            } else {
                outcome.state.into()
            });
            history.finished_at_ms = Set((!retry_job).then_some(now));
            history.compact_pending = Set(ingest_completed);
            history.discovered =
                Set(i64::try_from(outcome.discovered).map_err(|_| Error::Capacity)?);
            history.skipped = Set(i64::try_from(outcome.skipped).map_err(|_| Error::Capacity)?);
            history.published = Set(i64::try_from(outcome.published).map_err(|_| Error::Capacity)?);
            history.failed = Set(i64::try_from(failed).map_err(|_| Error::Capacity)?);
            history.diagnostic_label = Set(diagnostic_label);
            history.error = Set(outcome.error.map(|e| e.grpc_code() as i32));
            history.committed_checkpoint = Set(committed_checkpoint);
            history.update(&tx).await?;
            if run.dry_request.is_none() && !retry_job {
                settle_run_details(&tx, &run.command_id).await?;
            }
            Ok(decision)
        }
        .await;
        if let Some((decision, code)) = finish(tx, result).await? {
            decision.log(
                &run.command_id,
                Some(&run.subscription_item_id),
                item.map(|i| i.subscription.source_provider.as_str()),
                code,
            );
        }
        self.inventory_wake.notify_waiters();
        self.inventory_wake.notify_one();
        Ok(())
    }

    pub(crate) async fn resumable_retry_binding_matches_in(
        &self,
        db: &impl ConnectionTrait,
        workspace: &str,
        item: &SubscriptionItem,
        state: &states::Model,
        run: &runs::Model,
        binding: &Binding,
    ) -> Result<bool> {
        let draft = &item.subscription;
        let config = &draft.config;
        if run.dry_request.is_some()
            || !config.enabled
            || run.execution_node_id != self.node_id
            || config.execution_node_id != self.node_id
            || run.subscription_item_id != item.item_id
            || state.workspace_id != workspace
            || state.provider_id != draft.source_provider
            || binding.source_id != item.item_id
            || binding.request.space.workspace_id != workspace
            || binding.request.plugin_id != draft.source_provider
            || binding.request.source != draft.external_id.value
            || binding.request.parent_item_id != config.parent_item_id
        {
            return Ok(false);
        }
        let frozen = selectors(run)?;
        if frozen.account_id != config.account_ref {
            return Ok(false);
        }
        if offered_filters(run)?.normalized() != config.filters.normalized() {
            return Ok(false);
        }
        let ext =
            records::read_subscription_ext_in(db, workspace, &draft.source_provider, &item.item_id)
                .await?;
        let Some(active_cfg) = ext
            .as_ref()
            .and_then(|e| e.active_run_config.as_ref())
            .filter(|c| c.command_id == run.command_id)
        else {
            return Ok(false);
        };
        if active_cfg.route_policy != config.route_policy {
            return Ok(false);
        }
        let current_route = self.subscription_route_in(db, workspace, item).await?;
        if current_route.as_ref() != frozen.route.as_option() {
            return Ok(false);
        }
        if let Some(window_id) = &run.window_id {
            let queue = windows(state)?;
            let Some(window) = queue.iter().find(|w| &w.window_id == window_id) else {
                return Ok(false);
            };
            if window.history.is_set() || window.archived || window.completed || window.dry_run {
                return Ok(false);
            }
            let expected = IncrementalDiscovery::Backfill {
                after: window.after.to_vec(),
                through: window.through.to_vec(),
            };
            if binding.request.incremental.as_ref() != Some(&expected) {
                return Ok(false);
            }
        } else {
            if !matches!(
                binding.request.incremental,
                Some(IncrementalDiscovery::Initial | IncrementalDiscovery::Checkpoint(_))
            ) {
                return Ok(false);
            }
            if state.checkpoint_bytes != run.committed_checkpoint {
                return Ok(false);
            }
            if state.checkpoint_bytes.is_empty() {
                if !same_initial_window(
                    active_cfg.initial_window.as_ref(),
                    config.initial_window.as_ref(),
                ) {
                    return Ok(false);
                }
                if let Some(ext) = ext.as_ref()
                    && config.initial_window.is_some()
                    && frozen_window_mismatch(ext, config.initial_window.as_ref())
                {
                    return Ok(false);
                }
            }
        }
        Ok(true)
    }

    pub(crate) async fn resumable_retry_binding_matches(
        &self,
        workspace: &str,
        item: &SubscriptionItem,
        state: &states::Model,
        run: &runs::Model,
        binding: &Binding,
    ) -> Result<bool> {
        self.resumable_retry_binding_matches_in(
            &self.connection,
            workspace,
            item,
            state,
            run,
            binding,
        )
        .await
    }

    pub(crate) async fn subscription_account_ready_read(
        &self,
        account_id: &str,
        provider: &str,
    ) -> Result<bool> {
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            self.subscription_account_ready(&tx, account_id, provider)
                .await
        }
        .await;
        finish(tx, result).await
    }

    pub(crate) async fn inventory_allows_subscription_read(
        &self,
        workspace: &str,
        draft: &trove_core::library::catalog::SubscriptionDraft,
        now: i64,
    ) -> Result<bool> {
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            Box::pin(self.inventory_allows_subscription_in(&tx, workspace, draft, now)).await
        }
        .await;
        finish(tx, result).await
    }

    /// Atomically transition a due `"retry_wait"` subscription run into `"retrying"`
    /// after re-verifying holds, credentials, inventory, and account exclusivity under
    /// the management lock and writer fence.
    pub(crate) async fn resume_resumable_retry(
        &self,
        item: &SubscriptionItem,
        run: &runs::Model,
        now: i64,
        kind: RunKind,
        process: Option<&PairProcess>,
    ) -> Result<Option<runs::Model>> {
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let Some(row) = states::Entity::find_by_id(&run.subscription_item_id)
                .one(&tx)
                .await?
            else {
                return Ok(None);
            };
            if row.active_command_id.as_deref() != Some(run.command_id.as_str())
                || row.paused_reason.is_some()
                || row.next_check_at_ms.is_some_and(|due| due > now)
            {
                return Ok(None);
            }
            let Some(current) = runs::Entity::find_by_id(&run.command_id).one(&tx).await? else {
                return Ok(None);
            };
            if current.state != "retry_wait"
                || current.finished_at_ms.is_some()
                || current.execution_node_id != self.node_id
            {
                return Ok(None);
            }
            let ext = records::read_subscription_ext_in(
                &tx,
                &row.workspace_id,
                &row.provider_id,
                &row.subscription_item_id,
            )
            .await?;
            let Some(retry_meta) = ext
                .as_ref()
                .and_then(|e| e.resumable_retry.as_ref())
                .filter(|r| r.command_id == current.command_id)
            else {
                return Ok(None);
            };
            if retry_meta
                .provider_wait_until_ms
                .is_some_and(|until| until > now)
            {
                return Ok(None);
            }
            let binding = self.binding_connection(&tx, &current.command_id).await?;
            if !self
                .resumable_retry_binding_matches_in(
                    &tx,
                    &row.workspace_id,
                    item,
                    &row,
                    &current,
                    &binding,
                )
                .await?
            {
                return Ok(None);
            }
            if !Box::pin(self.inventory_allows_subscription_in(
                &tx,
                &row.workspace_id,
                &item.subscription,
                now,
            ))
            .await?
            {
                return Ok(None);
            }
            if let Some(account) = selectors(&current)?.account_id {
                if let Some(until) =
                    records::provider_hold_until(&tx, &row.workspace_id, &row.provider_id, &account)
                        .await?
                    && until > now
                {
                    self.observe_provider_hold(
                        &row.workspace_id,
                        &row.provider_id,
                        &account,
                        until,
                    )?;
                    return Ok(None);
                }
                if !self
                    .subscription_account_ready(&tx, &account, &row.provider_id)
                    .await?
                {
                    return Ok(None);
                }
                if self
                    .account_blocker(
                        &tx,
                        &current.execution_node_id,
                        &account,
                        &current.subscription_item_id,
                        kind,
                        process,
                    )
                    .await?
                    .is_some()
                {
                    return Ok(None);
                }
            }
            let mut history = current.into_active_model();
            history.state = Set("retrying".into());
            history.error = Set(None);
            history.diagnostic_label = Set(None);
            let updated = history.update(&tx).await?;
            Ok(Some(updated))
        }
        .await;
        finish(tx, result).await
    }

    /// Return an interrupted pre-claim `"retrying"` run back to `"retry_wait"`
    /// when a provider hold or drain fence defers claiming attempt N+1.
    pub(crate) async fn revert_resumable_retry_to_wait(
        &self,
        run: &runs::Model,
        next_check_at_ms: Option<i64>,
    ) -> Result<bool> {
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let Some(row) = states::Entity::find_by_id(&run.subscription_item_id)
                .filter(states::Column::ActiveCommandId.eq(&run.command_id))
                .filter(states::Column::PausedReason.is_null())
                .filter(states::Column::PausedCredentialRevision.is_null())
                .one(&tx)
                .await?
            else {
                return Ok(false);
            };
            let changed = runs::Entity::update_many()
                .col_expr(runs::Column::State, Expr::val("retry_wait"))
                .filter(runs::Column::CommandId.eq(&run.command_id))
                .filter(runs::Column::ExecutionNodeId.eq(&self.node_id))
                .filter(runs::Column::State.eq("retrying"))
                .filter(runs::Column::FinishedAtMs.is_null())
                .exec(&tx)
                .await?;
            if changed.rows_affected == 0 {
                return Ok(false);
            }
            let ext_wait = records::read_subscription_ext_in(
                &tx,
                &row.workspace_id,
                &row.provider_id,
                &row.subscription_item_id,
            )
            .await?
            .and_then(|e| e.resumable_retry)
            .filter(|r| r.command_id == run.command_id)
            .and_then(|r| r.provider_wait_until_ms);
            let desired = [row.next_check_at_ms, next_check_at_ms, ext_wait]
                .into_iter()
                .flatten()
                .max()
                .unwrap_or_else(|| self.now_ms());
            if row.next_check_at_ms != Some(desired) {
                let mut runtime = row.into_active_model();
                runtime.next_check_at_ms = Set(Some(desired));
                runtime.update(&tx).await?;
            }
            Ok(true)
        }
        .await;
        finish(tx, result).await
    }

    /// Fail-closed abandonment of a retained `"retry_wait"` or interrupted pre-claim
    /// `"retrying"` subscription run. Clears `active_command_id`, preserves the
    /// committed watermark cleanly without advancing past unresolved targets, clears
    /// resumable retry tracking, and settles the underlying `weft-ingest` job so
    /// callers can immediately reclaim `.part`/`.chunks` stages.
    pub(crate) async fn abandon_resumable_retry(
        &self,
        item: Option<&SubscriptionItem>,
        command_id: &str,
        now: i64,
        cancelled: bool,
        delay_interval: bool,
    ) -> Result<bool> {
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let Some(current) = runs::Entity::find_by_id(command_id).one(&tx).await? else {
                return Ok(false);
            };
            if current.finished_at_ms.is_some()
                || !matches!(current.state.as_str(), "retry_wait" | "retrying")
            {
                return Ok(false);
            }
            let Some(row) = states::Entity::find_by_id(&current.subscription_item_id)
                .one(&tx)
                .await?
            else {
                return Ok(false);
            };
            if row.active_command_id.as_deref() != Some(command_id)
                || row.paused_reason.is_some()
                || row.paused_credential_revision.is_some()
            {
                return Ok(false);
            }
            let workspace_id = row.workspace_id.clone();
            let provider_id = row.provider_id.clone();
            let item_id = row.subscription_item_id.clone();
            let next = match item {
                None => None,
                Some(item) => {
                    let config = &item.subscription.config;
                    let pending_window = has_pending_window(&row, config.enabled)?;
                    if (!config.enabled || config.manual_only) && !pending_window {
                        None
                    } else if cancelled {
                        Some(now.saturating_add(i64::from(config.interval_secs) * 1000))
                    } else if delay_interval {
                        let delay = retry::Fault::Other.plan(config.interval_secs, 0, 0).wait_ms;
                        Some(now.saturating_add(delay))
                    } else {
                        let hold = if let Some(account) = config.account_ref.as_deref() {
                            records::provider_hold_until(&tx, &workspace_id, &provider_id, account)
                                .await?
                                .unwrap_or(now)
                        } else {
                            now
                        };
                        Some(std::cmp::max(now, hold))
                    }
                }
            };
            let mut runtime = row.into_active_model();
            runtime.active_command_id = Set(None);
            runtime.next_check_at_ms = Set(next);
            runtime.update(&tx).await?;

            let mut history = current.into_active_model();
            if cancelled {
                history.state = Set("cancelled".into());
                history.error = Set(Some(connectrpc::ErrorCode::Canceled.grpc_code() as i32));
            } else {
                history.state = Set("failed".into());
            }
            history.finished_at_ms = Set(Some(now));
            history.update(&tx).await?;

            clear_active_run_ext_in(&tx, &workspace_id, &provider_id, &item_id, command_id).await?;
            settle_run_details(&tx, command_id).await?;
            Ok(true)
        }
        .await;
        let abandoned = finish(tx, result).await?;
        if abandoned {
            self.inventory_wake.notify_waiters();
            self.inventory_wake.notify_one();
        }
        Ok(abandoned)
    }

    /// Immediately abandon an active `"retry_wait"` run if a committed subscription
    /// config edit invalidated its frozen binding. Returns the abandoned command ID
    /// when local stage files should be reclaimed.
    pub(crate) async fn abandon_mismatched_retry_wait_after_update(
        &self,
        workspace: &str,
        item: &SubscriptionItem,
        now: i64,
    ) -> Result<Option<String>> {
        let key = SubscriptionKey {
            workspace_id: workspace.into(),
            item_id: item.item_id.clone(),
            ..Default::default()
        };
        let state = match state_in(&self.connection, &key).await {
            Ok(state) => state,
            Err(Error::NotFound) => return Ok(None),
            Err(err) => return Err(err),
        };
        let Some(active_id) = state.active_command_id.clone() else {
            return Ok(None);
        };
        let Some(run) = runs::Entity::find_by_id(&active_id)
            .one(&self.connection)
            .await?
        else {
            return Ok(None);
        };
        if run.state != "retry_wait" || run.finished_at_ms.is_some() {
            return Ok(None);
        }
        let binding = self.binding(&active_id).await?;
        if self
            .resumable_retry_binding_matches(workspace, item, &state, &run, &binding)
            .await?
        {
            return Ok(None);
        }
        let is_local_live = run.dry_request.is_none() && run.execution_node_id == self.node_id;
        let abandoned = self
            .abandon_resumable_retry(Some(item), &active_id, now, false, false)
            .await?;
        Ok((abandoned && is_local_live).then_some(active_id))
    }

    /// Settle a `"retry_wait"` run immediately after `CancelJob` withdraws its
    /// `weft-ingest` job to `Cancelled`.
    pub(crate) async fn settle_cancelled_retry_wait(
        &self,
        item: Option<&SubscriptionItem>,
        command_id: &str,
        now: i64,
    ) -> Result<bool> {
        let Some(run) = runs::Entity::find_by_id(command_id)
            .one(&self.connection)
            .await?
        else {
            return Ok(false);
        };
        if run.state != "retry_wait" || run.finished_at_ms.is_some() {
            return Ok(false);
        }
        self.abandon_resumable_retry(item, command_id, now, true, false)
            .await
    }

    pub(crate) async fn subscription_run_by_command(
        &self,
        command_id: &str,
    ) -> Result<Option<runs::Model>> {
        Ok(runs::Entity::find_by_id(command_id.to_owned())
            .one(&self.connection)
            .await?)
    }

    pub(crate) async fn is_active_subscription_run(
        &self,
        subscription_item_id: &str,
        command_id: &str,
    ) -> Result<bool> {
        let Some(state) = states::Entity::find_by_id(subscription_item_id.to_owned())
            .one(&self.connection)
            .await?
        else {
            return Ok(false);
        };
        if state.active_command_id.as_deref() != Some(command_id) {
            return Ok(false);
        }
        let Some(run) = runs::Entity::find_by_id(command_id.to_owned())
            .one(&self.connection)
            .await?
        else {
            return Ok(false);
        };
        Ok(run.finished_at_ms.is_none())
    }

    /// Atomically resume a paused subscription run by its original `command_id`.
    /// Returns `Ok(true)` when the subscription scheduler should be woken to claim/continue it,
    /// `Ok(false)` when it is already actively running.
    /// Read-only check mirroring `resume_paused_subscription_run`'s SQL/runtime invariants.
    /// Returns `Ok(Some((subscription_item_id, requires_enabled)))` when the run is eligible
    /// to pause/resume in SQL, or `Ok(None)` when superseded, dry-run, paused for credentials,
    /// or its checkpoint/backfill window no longer permits resuming.
    pub(crate) async fn subscription_run_resume_eligible(
        &self,
        binding: &Binding,
    ) -> Result<Option<(String, bool)>> {
        let command_id = binding.request.key.command_id.as_str();
        let Some(current) = runs::Entity::find_by_id(command_id.to_owned())
            .one(&self.connection)
            .await?
        else {
            return Ok(None);
        };
        if current.dry_request.is_some() {
            return Ok(None);
        }
        let Some(state) = states::Entity::find_by_id(current.subscription_item_id.clone())
            .one(&self.connection)
            .await?
        else {
            return Ok(None);
        };
        if state.paused_reason.is_some() {
            return Ok(None);
        }
        if state
            .active_command_id
            .as_deref()
            .is_some_and(|active| active != command_id)
        {
            return Ok(None);
        }
        if current.window_id.is_none() && state.checkpoint_bytes != current.committed_checkpoint {
            return Ok(None);
        }
        if let Some(window_id) = &current.window_id {
            let queue = windows(&state)?;
            let Some(window) = queue.iter().find(|w| &w.window_id == window_id) else {
                return Ok(None);
            };
            if window.completed || window.archived {
                return Ok(None);
            }
            let expected_incremental = IncrementalDiscovery::Backfill {
                after: window.after.to_vec(),
                through: window.through.to_vec(),
            };
            if binding.request.incremental.as_ref() != Some(&expected_incremental) {
                return Ok(None);
            }
        }
        Ok(Some((
            current.subscription_item_id,
            current.window_id.is_none(),
        )))
    }

    pub(crate) async fn resume_paused_subscription_run(
        &self,
        key: &weft_ingest::JobKey,
        subscription_item_id: &str,
        now: i64,
    ) -> Result<bool> {
        let command_id = key.command_id.as_str();
        let failed_precondition = |msg: &'static str| {
            Error::Catalog(std::sync::Arc::new(
                weft_core::ConnectError::failed_precondition(msg),
            ))
        };
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let current = runs::Entity::find_by_id(command_id.to_owned())
                .one(&tx)
                .await?
                .ok_or(Error::NotFound)?;
            if current.subscription_item_id != subscription_item_id {
                return Err(Error::NotFound);
            }
            if current.dry_request.is_some() {
                return Err(failed_precondition(
                    "dry-run subscription preview cannot be resumed",
                ));
            }
            let state = states::Entity::find_by_id(subscription_item_id.to_owned())
                .one(&tx)
                .await?
                .ok_or(Error::Schema)?;
            let record = JobStore::query_connection(&tx, key).await?;
            let snapshot = match record {
                weft_ingest::jobs::JobRecord::Compacting(_)
                | weft_ingest::jobs::JobRecord::Compacted(_) => {
                    return Err(failed_precondition("completed job cannot be resumed"));
                }
                weft_ingest::jobs::JobRecord::CompactingUnsuccessful(_)
                | weft_ingest::jobs::JobRecord::CompactedUnsuccessful(_) => {
                    return Err(failed_precondition("terminal job cannot be resumed"));
                }
                weft_ingest::jobs::JobRecord::Full(snapshot) => {
                    match snapshot.state {
                        JobState::Completed | JobState::Cancelled | JobState::Failed => {
                            return Err(failed_precondition("terminal job cannot be resumed"));
                        }
                        JobState::Running => {
                            if state.active_command_id.as_deref() == Some(command_id) {
                                if !snapshot.paused_by_user {
                                    return Ok(false);
                                }
                                // `PauseJob` persisted `paused_by_user = true` while this run is
                                // still draining; fall through to clear `paused_by_user` and wake
                                // the scheduler so `scheduler.rs` re-runs rather than pausing.
                            } else {
                                return Err(Error::Conflict);
                            }
                        }
                        JobState::Pending => {
                            if state.active_command_id.as_deref() == Some(command_id)
                                && current.finished_at_ms.is_none()
                            {
                                return Ok(true);
                            }
                            return Err(failed_precondition("job is not paused"));
                        }
                        JobState::Paused => {
                            if !snapshot.paused_by_user
                                && state.active_command_id.as_deref() == Some(command_id)
                                && current.finished_at_ms.is_none()
                            {
                                return Ok(true);
                            }
                        }
                    }
                    snapshot
                }
            };

            if state.paused_reason.is_some() {
                return Err(failed_precondition(
                    "subscription is paused pending credential update",
                ));
            }
            if state
                .active_command_id
                .as_deref()
                .is_some_and(|active| active != command_id)
            {
                return Err(Error::Conflict);
            }
            if current.window_id.is_none() && state.checkpoint_bytes != current.committed_checkpoint
            {
                return Err(failed_precondition(
                    "subscription checkpoint advanced past paused run",
                ));
            }
            let is_window_run = current.window_id.is_some();
            if let Some(window_id) = &current.window_id {
                let queue = windows(&state)?;
                let Some(window) = queue.iter().find(|w| &w.window_id == window_id) else {
                    return Err(failed_precondition(
                        "backfill window for paused run no longer exists",
                    ));
                };
                if window.completed || window.archived {
                    return Err(failed_precondition(
                        "backfill window for paused run is already completed or archived",
                    ));
                }
                let expected_incremental = IncrementalDiscovery::Backfill {
                    after: window.after.to_vec(),
                    through: window.through.to_vec(),
                };
                if snapshot.request.incremental.as_ref() != Some(&expected_incremental) {
                    return Err(failed_precondition(
                        "backfill window range changed since paused run",
                    ));
                }
            }

            JobStore::retain_details_in_transaction(&tx, key).await?;
            JobStore::resume_by_user_in_transaction(&tx, key).await?;

            let current_head_checkpoint = state.checkpoint_bytes.clone();
            let mut runtime = state.into_active_model();
            runtime.active_command_id = Set(Some(command_id.to_owned()));
            runtime.next_check_at_ms = Set(Some(now));
            runtime.update(&tx).await?;

            let mut history = current.into_active_model();
            history.state = Set("running".into());
            history.finished_at_ms = Set(None);
            history.compact_pending = Set(false);
            history.error = Set(None);
            history.diagnostic_label = Set(None);
            // Backfill windows operate on their fixed `[after, through]` range and never mutate
            // the ordinary subscription head checkpoint; rebase their checkpoint anchor to the
            // current head when re-attaching so `finish_subscription` settles cleanly without
            // conflicting if ordinary head checks advanced while the backfill was paused.
            if is_window_run {
                history.previous_checkpoint = Set(current_head_checkpoint.clone());
                history.committed_checkpoint = Set(current_head_checkpoint);
            }
            history.update(&tx).await?;
            Ok(true)
        }
        .await;
        finish(tx, result).await
    }

    /// Collect candidate command IDs whose `archived_unsuccessful` job details must stay
    /// intact during bounded archive eviction, evaluated against one read-consistent
    /// snapshot of `trove_subscription_runtime` and `KIND_SUBSCRIPTION_RUNTIME_EXT`:
    /// - any candidate referenced directly by a subscription's `active_command_id`
    ///   (regardless of whether `ext.last_run_proof` is present),
    /// - any candidate referenced by a subscription's `retained_run_proofs`
    ///   (or `active_run_proof`), and
    /// - any candidate referenced by `ext.last_run_proof` while that subscription
    ///   is uncheckpointed with pending retries (`verified_retry_scan`).
    ///
    /// Callers must hold `self.subscription_gate` while invoking this helper so the
    /// snapshot serializes with concurrent subscription run starts and settlements,
    /// and release the gate before performing ingest compaction.
    pub(crate) async fn protected_archived_run_commands_for(
        &self,
        candidates: &BTreeSet<String>,
    ) -> Result<BTreeSet<String>> {
        use sea_orm::{AccessMode, DbBackend, IsolationLevel, TransactionTrait};

        if candidates.is_empty() {
            return Ok(BTreeSet::new());
        }
        let tx = if self.connection.get_database_backend() == DbBackend::Postgres {
            self.connection
                .begin_with_config(
                    Some(IsolationLevel::RepeatableRead),
                    Some(AccessMode::ReadOnly),
                )
                .await?
        } else {
            self.connection.begin().await?
        };
        let result = async {
            let mut protected = BTreeSet::new();

            // Protect any candidate referenced as an active subscription command
            // independently of `KIND_SUBSCRIPTION_RUNTIME_EXT` / `last_run_proof`.
            let active_matches: Vec<Option<String>> = states::Entity::find()
                .select_only()
                .column(states::Column::ActiveCommandId)
                .filter(states::Column::ActiveCommandId.is_in(candidates.iter().cloned()))
                .into_tuple::<Option<String>>()
                .all(&tx)
                .await?;
            for cmd in active_matches.into_iter().flatten() {
                protected.insert(cmd);
            }

            let mut after = String::new();
            loop {
                let page = rows::Entity::find()
                    .filter(rows::Column::Kind.eq(records::KIND_SUBSCRIPTION_RUNTIME_EXT))
                    .filter(rows::Column::Id.gt(&after))
                    .order_by_asc(rows::Column::Id)
                    .limit(u64::from(MAX_PAGE))
                    .all(&tx)
                    .await?;
                if page.is_empty() {
                    break;
                }
                let full = page.len() == MAX_PAGE as usize;
                let mut last_proof_candidates = Vec::new();
                for row in page {
                    after = row.id;
                    let ext: SubscriptionRuntimeExt = records::decode_ext(&row.payload)?;
                    ext.validate()?;
                    if let Some(active) = &ext.active_run_proof
                        && candidates.contains(&active.command_id)
                    {
                        protected.insert(active.command_id.clone());
                    }
                    for cmd in ext.retained_run_proofs.keys() {
                        if candidates.contains(cmd) {
                            protected.insert(cmd.clone());
                        }
                    }
                    if let Some(proof) = ext.last_run_proof
                        && candidates.contains(&proof.command_id)
                    {
                        last_proof_candidates.push((ext.subscription_item_id, proof.command_id));
                    }
                }
                if !last_proof_candidates.is_empty() {
                    let ids: Vec<String> = last_proof_candidates
                        .iter()
                        .map(|(item_id, _)| item_id.clone())
                        .collect();
                    let runtimes: BTreeMap<String, states::Model> = states::Entity::find()
                        .filter(states::Column::SubscriptionItemId.is_in(ids))
                        .all(&tx)
                        .await?
                        .into_iter()
                        .map(|model| (model.subscription_item_id.clone(), model))
                        .collect();
                    for (item_id, command_id) in last_proof_candidates {
                        if let Some(state) = runtimes.get(&item_id)
                            && state.checkpoint_bytes.is_empty()
                            && !retry_queue(state)?.is_empty()
                        {
                            protected.insert(command_id);
                        }
                    }
                }
                if !full {
                    break;
                }
            }
            Ok(protected)
        }
        .await;
        finish(tx, result).await
    }
}

mod history_settlement;

pub(crate) struct RunOutcome {
    pub state: &'static str,
    pub discovered: u64,
    pub skipped: u64,
    pub skip_counts: weft_plugin_sdk::SkipCounts,
    pub published: u64,
    pub files: FileSettlement,
    pub error: Option<connectrpc::ErrorCode>,
    pub retry_after_ms: i64,
    pub diagnostic_label: Option<String>,
    pub paused_credential_revision: Option<i64>,
}

#[derive(Default)]
pub(crate) struct FileSettlement {
    pub excluded_targets: u64,
    pub checkpoint: Option<Vec<u8>>,
    pub failed: BTreeSet<String>,
    pub fulfilled: BTreeSet<String>,
    pub published: BTreeMap<String, String>,
    pub quarantined: BTreeMap<String, records::QuarantinedTarget>,
    pub all_expected_published_and_projected: bool,
}

pub(crate) fn selectors(run: &runs::Model) -> Result<Start> {
    unpack(&run.start_selectors)
}
pub(crate) fn preview_request(run: &runs::Model) -> Result<Option<SubmitJob>> {
    run.dry_request.as_deref().map(unpack).transpose()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn checkpoint_due_distinguishes_crossed_and_stale_deadlines() {
        let previous = br#"{"head":{"id":1},"trove_next_check_at_ms":120}"#;
        let unchanged = |start, now| checkpoint_due_ms(previous, previous, start, now);
        assert_eq!(unchanged(100, 119), Some(120));
        assert_eq!(unchanged(119, 120), Some(120));
        assert_eq!(unchanged(119, 121), Some(121));
        assert_eq!(unchanged(120, 121), None);
        assert_eq!(unchanged(121, 121), None);
        for due in [0, 50, 100] {
            let same = format!(r#"{{"trove_next_check_at_ms":{due}, "head": {{"id":1}}}}"#);
            assert_eq!(checkpoint_due_ms(previous, same.as_bytes(), 100, 101), None);
            let advanced = json!({"head":{"id":2},"trove_next_check_at_ms":due});
            assert_eq!(
                checkpoint_due_ms(previous, &serde_json::to_vec(&advanced).unwrap(), 100, 101),
                Some(101)
            );
        }
    }

    #[test]
    fn checkpoint_due_ignores_invalid_or_absent_hints() {
        for input in [
            "",
            "opaque",
            "42",
            r#"[0]"#,
            r#"{"head":2}"#,
            r#"{"head":{"trove_next_check_at_ms":0}}"#,
            r#"{"trove_next_check_at_ms":0}"#,
            r#"{"head":2,"trove_next_check_at_ms":null}"#,
            r#"{"head":2,"trove_next_check_at_ms":true}"#,
            r#"{"head":2,"trove_next_check_at_ms":"0"}"#,
            r#"{"head":2,"trove_next_check_at_ms":-1}"#,
            r#"{"head":2,"trove_next_check_at_ms":1.0}"#,
            r#"{"head":2,"trove_next_check_at_ms":9223372036854775808}"#,
            r#"{"head":2,"trove_next_check_at_ms":1,"trove_next_check_at_ms":2}"#,
        ] {
            assert_eq!(
                checkpoint_due_ms(&[], input.as_bytes(), 99, 100),
                None,
                "{input}"
            );
        }
    }

    #[test]
    fn retry_scan_requires_the_complete_context_after_account_and_route_binding() {
        let mut plan = json!({"retry_keys":["hole"],"completed_target_keys":["done"],"route":{},"credentials":{}});
        let without = serde_json::to_vec(&plan).unwrap();
        plan["retry_scan"] = json!("cmVwYWly");
        let ctx = plan.as_object().unwrap().clone();
        let encoded = encode_retry_context(ctx.clone(), without.len()).unwrap();
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&encoded).unwrap(),
            serde_json::from_slice::<serde_json::Value>(&without).unwrap()
        );
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(
                &encode_retry_context(ctx, MAX_CONTEXT_BYTES).unwrap()
            )
            .unwrap(),
            plan
        );
    }

    #[test]
    fn retry_selectors_fit_the_exact_merged_context() {
        let mut exact = json!({
            "credentials": { "session": "" }, "route": {"id": "fixture"},
            "skip_keys": ["keep"], "retry_keys": ["\""],
        });
        let padding = MAX_CONTEXT_BYTES - serde_json::to_vec(&exact).unwrap().len();
        exact["credentials"]["session"] = json!("s".repeat(padding));
        let mut context = exact.as_object().unwrap().clone();
        context.insert(
            "retry_keys".into(),
            json!(["\u{1}".repeat(4096), "\"", "tail"]),
        );
        let bytes = encode_retry_context(context.clone(), MAX_CONTEXT_BYTES).unwrap();
        assert_eq!(bytes.len(), MAX_CONTEXT_BYTES);
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&bytes).unwrap(),
            exact
        );

        exact.as_object_mut().unwrap().remove("retry_keys");
        let required = serde_json::to_vec(&exact).unwrap();
        assert_eq!(
            encode_retry_context(context.clone(), required.len()).unwrap(),
            required
        );
        assert!(matches!(
            encode_retry_context(context, required.len() - 1),
            Err(Error::Capacity)
        ));
    }

    #[test]
    fn full_size_escaped_selectors_fit_the_frozen_start_envelope() {
        let keys: Vec<_> = (0..16)
            .map(|i| format!("{i:02}{}", "\\".repeat(2044)))
            .collect();
        let mut selectors = json!({"retry_keys": keys, "skip_keys": [""]});
        let padding = MAX_CONTEXT_BYTES - serde_json::to_vec(&selectors).unwrap().len();
        assert!((1..=1024).contains(&padding));
        selectors["skip_keys"][0] = json!("s".repeat(padding));
        let context_json = serde_json::to_vec(&selectors).unwrap();
        assert_eq!(context_json.len(), MAX_CONTEXT_BYTES);
        let start = Start {
            command_id: ::uuid::Uuid::now_v7().to_string(),
            account_id: Some(::uuid::Uuid::now_v7().to_string()),
            route: Some(RouteChoice {
                selection: Some(route_choice::Selection::Pool("r".repeat(128))),
                ..Default::default()
            })
            .into(),
            context_json,
            ..Default::default()
        };
        let packed = pack(&start).unwrap();
        assert!(packed.len() <= MAX_STATE_BYTES);
        assert_eq!(unpack::<Start>(&packed).unwrap(), start);
    }
}
