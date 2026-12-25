//! The publishing node owns each occurrence through projection, history and compaction.
#[cfg(test)]
mod credential_tests;
mod discovery;
mod history;
pub(crate) mod publications;
pub(super) mod quality;
#[cfg(all(test, unix))]
mod resumable_retry_tests;
mod retry_scan;
use super::*;
use crate::scratch::ScratchReservation;
use crate::store::{
    entities::{subscription_run as runs, subscription_runtime as states},
    subscriptions::{self as storage, PairProcess, RunKind, RunOutcome},
};
use publications::Publications;
use sea_orm::{ColumnTrait, EntityTrait, QueryFilter, QueryOrder, QuerySelect, sea_query::Expr};
use std::{
    collections::{BTreeMap, BTreeSet, btree_map::Entry},
    time::{Instant, SystemTime, UNIX_EPOCH},
};
use tokio::task::JoinSet;
use tracing::instrument::WithSubscriber;
use trove_core::library::{Library, catalog::SubscriptionItem};
use weft_ingest::jobs::{FailureKind, JobDetailsState, JobSnapshot, MAX_ARCHIVE_ROWS};

const COMPACTION_BATCH_LIMIT: u32 = store::MAX_PAGE;
const MIN_ADMISSION_HEADROOM: usize = 64;
const ARCHIVE_TARGET_ROWS: usize = (MAX_ARCHIVE_ROWS as usize) / 2;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum CompactionErrorAction {
    /// Skip this command and continue advancing the keyset cursor.
    Skip,
    /// Stop the pass because this owner epoch is stopping or closed.
    StopEpoch,
    /// Defer remaining compaction because ingest or job capacity is saturated.
    DeferCapacity,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CompactionPassOutcome {
    /// No immediate re-schedule needed (drained or stopped).
    Idle,
    /// A bounded batch completed productively and more eligible work remains.
    MoreWork,
    /// Deferred due to capacity saturation; stop remaining passes without self-notifying.
    DeferredCapacity,
}

fn job_error_is_fenced(error: &weft_ingest::jobs::JobError) -> bool {
    use weft_ingest::jobs::JobError;
    match error {
        JobError::Fenced | JobError::Item(weft_storage::items::ItemError::Fenced) => true,
        JobError::Cleanup { primary, cleanup } => {
            job_error_is_fenced(primary) || job_error_is_fenced(cleanup)
        }
        _ => false,
    }
}

fn ingest_error_is_fenced(error: &weft_ingest::Error) -> bool {
    match error {
        weft_ingest::Error::Fenced
        | weft_ingest::Error::Storage(weft_storage::StoreError::Fenced)
        | weft_ingest::Error::Item(weft_storage::items::ItemError::Fenced) => true,
        weft_ingest::Error::Job(job) => job_error_is_fenced(job),
        weft_ingest::Error::Cleanup { cause, cleanup } => {
            ingest_error_is_fenced(cause) || ingest_error_is_fenced(cleanup)
        }
        _ => false,
    }
}

fn compaction_error_is_fenced(error: &Error) -> bool {
    match error {
        Error::Fenced | Error::Store(weft_storage::StoreError::Fenced) => true,
        Error::Job(job) => job_error_is_fenced(job),
        Error::Ingest(ingest) => ingest_error_is_fenced(ingest),
        Error::Cleanup { cause, cleanup } => {
            compaction_error_is_fenced(cause) || compaction_error_is_fenced(cleanup)
        }
        _ => error.is_fenced(),
    }
}

fn compaction_error_has_non_fenced_cleanup_fault(error: &Error) -> bool {
    use weft_ingest::jobs::JobError;
    match error {
        Error::Cleanup { cause, cleanup } => {
            !compaction_error_is_fenced(cause) || !compaction_error_is_fenced(cleanup)
        }
        Error::Job(JobError::Cleanup { primary, cleanup }) => {
            !job_error_is_fenced(primary) || !job_error_is_fenced(cleanup)
        }
        Error::Ingest(weft_ingest::Error::Cleanup { cause, cleanup }) => {
            !ingest_error_is_fenced(cause) || !ingest_error_is_fenced(cleanup)
        }
        Error::Ingest(weft_ingest::Error::Job(JobError::Cleanup { primary, cleanup })) => {
            !job_error_is_fenced(primary) || !job_error_is_fenced(cleanup)
        }
        _ => false,
    }
}

fn compaction_error_is_infra_fault(error: &Error) -> bool {
    use weft_ingest::jobs::JobError;
    use weft_storage::items::ItemError;
    matches!(
        error,
        Error::Database(_)
            | Error::Cleanup { .. }
            | Error::Store(_)
            | Error::Io(_)
            | Error::Schema
            | Error::Worker(_)
            | Error::WorkerLost
            | Error::Job(
                JobError::Database(_)
                    | JobError::Cleanup { .. }
                    | JobError::Schema
                    | JobError::Item(ItemError::Database(_) | ItemError::Schema | ItemError::Crdt),
            )
            | Error::Ingest(
                weft_ingest::Error::Storage(_)
                    | weft_ingest::Error::Cleanup { .. }
                    | weft_ingest::Error::Io(_)
                    | weft_ingest::Error::Cas(_)
                    | weft_ingest::Error::Worker(_)
                    | weft_ingest::Error::Item(
                        ItemError::Database(_) | ItemError::Schema | ItemError::Crdt
                    )
                    | weft_ingest::Error::Job(
                        JobError::Database(_)
                            | JobError::Cleanup { .. }
                            | JobError::Schema
                            | JobError::Item(
                                ItemError::Database(_) | ItemError::Schema | ItemError::Crdt
                            ),
                    ),
            )
    )
}

fn compaction_error_is_capacity(error: &Error) -> bool {
    use weft_ingest::jobs::JobError;
    use weft_storage::items::ItemError;
    matches!(
        error,
        Error::Capacity
            | Error::Job(JobError::Capacity | JobError::Item(ItemError::Capacity))
            | Error::Ingest(
                weft_ingest::Error::Capacity
                    | weft_ingest::Error::Item(ItemError::Capacity)
                    | weft_ingest::Error::Job(
                        JobError::Capacity | JobError::Item(ItemError::Capacity)
                    )
            )
    )
}

pub(crate) fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .min(i64::MAX as u128) as i64
}

enum Activity {
    Checking,
    // The public envelope on a durable publication receipt is immutable.
    InvalidEnvelope(BlockedCommand),
}

enum CheckOutcome {
    Pending,
    InvalidEnvelope(BlockedCommand),
    Settled,
}

/// Kind of live detached transfer adopted from a previous host generation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AdoptedRunKind {
    Ordinary,
    History,
    Exclusive,
}

impl From<AdoptedRunKind> for RunKind {
    fn from(value: AdoptedRunKind) -> Self {
        match value {
            AdoptedRunKind::Ordinary => RunKind::Ordinary,
            AdoptedRunKind::History => RunKind::History,
            AdoptedRunKind::Exclusive => RunKind::Exclusive,
        }
    }
}

/// Holds an account execution lane for a live detached transfer adopted across
/// a rolling host swap. Releasing or dropping frees the lane and wakes waiters.
pub struct AdoptedAccountGuard {
    guard: AccountRunGuard,
    subscription_item_id: String,
    adopted_subscriptions: Arc<Mutex<BTreeSet<String>>>,
}

impl AdoptedAccountGuard {
    pub fn release(mut self) {
        self.release_inner();
    }

    fn release_inner(&mut self) {
        self.adopted_subscriptions
            .lock()
            .expect("adopted subscriptions")
            .remove(&self.subscription_item_id);
        self.guard.release_inner();
    }
}

impl Drop for AdoptedAccountGuard {
    fn drop(&mut self) {
        self.release_inner();
    }
}

/// At most one ordinary and one automatic history run, never on the same subscription.
#[derive(Default)]
pub(crate) struct SubscriptionAccountSlot {
    pub(super) owners: BTreeMap<String, (RunKind, Option<PairProcess>)>,
    waiters: bool,
}

impl SubscriptionAccountSlot {
    fn acquire(&mut self, id: &str, kind: RunKind, process: Option<&PairProcess>) -> bool {
        if self.owners.contains_key(id) {
            return false;
        }
        if self.owners.values().any(|(other_kind, other_process)| {
            kind.conflicts_in(process, *other_kind, other_process.as_ref())
        }) {
            self.waiters = true;
            return false;
        }
        self.owners.insert(id.to_owned(), (kind, process.cloned()));
        true
    }
}

/// Releases an account's local subscription execution slot on drop and wakes the
/// scheduler immediately if another subscription on that account was deferred.
pub(crate) struct AccountRunGuard {
    account_id: String,
    subscription_item_id: String,
    kind: RunKind,
    slots: Arc<Mutex<BTreeMap<String, SubscriptionAccountSlot>>>,
    schedule_changed: Arc<tokio::sync::Notify>,
    wake_on_drop: bool,
    released: bool,
}

impl AccountRunGuard {
    fn suppress_wake(&mut self) {
        self.wake_on_drop = false;
    }

    fn release(mut self) {
        self.release_inner();
    }

    fn release_inner(&mut self) {
        if self.released {
            return;
        }
        self.released = true;
        let notify = {
            let mut slots = self.slots.lock().expect("subscription account slots");
            let Some(slot) = slots.get_mut(&self.account_id) else {
                return;
            };
            let removed = slot.owners.remove(&self.subscription_item_id).is_some();
            let wake = removed && self.wake_on_drop && slot.waiters;
            if slot.owners.is_empty() {
                slots.remove(&self.account_id);
            }
            wake
        };
        if notify {
            self.schedule_changed.notify_one();
        }
    }
}

impl Drop for AccountRunGuard {
    fn drop(&mut self) {
        self.release_inner();
    }
}

#[derive(Debug, PartialEq, Eq)]
struct DueRow {
    item_id: String,
    active_command_id: Option<String>,
    active_run_state: Option<String>,
    next_check_at_ms: Option<i64>,
    paused_reason: Option<String>,
}

/// Deterministic scheduler order:
/// 0. Already-active live non-paused runs (oldest UUIDv7 command first) settle/execute before new admissions.
/// 1. Due non-paused subscriptions and resumable `retry_wait` runs (earliest `next_check_at_ms` first,
///    then active command / `item_id`) prevent starvation without jumping ahead of live runs.
/// 2. Credential-paused subscriptions run last so they never starve active/ready peers on the same account.
fn schedule_order_key(row: &DueRow) -> (u8, i64, Option<&str>, &str) {
    if row.paused_reason.is_some() {
        (2, i64::MAX, row.active_command_id.as_deref(), &row.item_id)
    } else if row.active_command_id.is_some()
        && row.active_run_state.as_deref() != Some("retry_wait")
    {
        (0, i64::MIN, row.active_command_id.as_deref(), &row.item_id)
    } else {
        (
            1,
            row.next_check_at_ms.unwrap_or(i64::MAX),
            row.active_command_id.as_deref(),
            &row.item_id,
        )
    }
}

enum ResumableRetryPrep {
    Ready(Box<PreparedCheck>),
    Waiting,
    Abandoned { command_id: String, wake: bool },
}

// A credential retry keeps the original command open. Only the pause UUID
// is renewed on each rejection, including after a scheduler restart.
fn denied_retry_at_ms(pause_id: Option<&str>, interval_secs: u32) -> Option<i64> {
    let id = uuid::Uuid::parse_str(pause_id?).ok()?;
    if id.get_version_num() != 7 || id.get_variant() != uuid::Variant::RFC4122 {
        return None;
    }
    let (secs, nanos) = id.get_timestamp()?.to_unix();
    let paused_at = i64::try_from(Duration::new(secs, nanos).as_millis()).ok()?;
    let wait = store::retry::Fault::Other.plan(interval_secs, 0, 0).wait_ms;
    Some(paused_at.saturating_add(wait))
}

enum QueueEvent {
    Dispatched,
    AccountBusy,
    Capacity,
    ProviderMissing,
    Storage,
}

impl QueueEvent {
    fn record(&self, run: &runs::Model, provider: &str, now: i64) {
        let reason = match self {
            Self::Dispatched => "scheduler/dispatched",
            Self::AccountBusy => "scheduler/account_busy",
            Self::Capacity => "scheduler/capacity",
            Self::ProviderMissing => "scheduler/provider_missing",
            Self::Storage => "scheduler/storage",
        };
        let state = if matches!(self, Self::Dispatched) {
            "completed"
        } else {
            "queued"
        };
        tracing::info!(target: "trove::management", event="subscription.queue",
            subscription_id=%run.subscription_item_id, job_id=%run.command_id,
            provider_id=provider, phase=TaskPhase::Queued as i32, stage_state=state,
            diagnostic_label=reason, duration_ms=now.saturating_sub(run.started_at_ms).max(0) as u64,
            "subscription queue");
    }
}

struct PreparedCheck {
    recovered: bool,
    work: TaskTrackerToken,
    provider_id: String,
    deleted: bool,
    run: runs::Model,
    account_guard: Option<AccountRunGuard>,
    scratch: Option<ScratchReservation>,
    allow_failed_retry: bool,
}

struct AdmissionScan<'a> {
    probes: &'a mut history::Probes,
    turns: &'a mut history::Turns,
    upcoming: BTreeMap<String, Vec<(i64, String)>>,
    history_providers: BTreeSet<String>,
    deferred_accounts: BTreeMap<String, RunKind>,
}

impl<'a> AdmissionScan<'a> {
    fn new(probes: &'a mut history::Probes, turns: &'a mut history::Turns) -> Self {
        Self {
            probes,
            turns,
            upcoming: BTreeMap::new(),
            history_providers: BTreeSet::new(),
            deferred_accounts: BTreeMap::new(),
        }
    }

    fn deferred(&self, account: &str, kind: RunKind) -> bool {
        self.deferred_accounts
            .get(account)
            .is_some_and(|prior| prior.conflicts(kind))
    }
}

async fn current_subscription(library: &Library, id: &str) -> Result<Option<SubscriptionItem>> {
    match library.catalog().subscription(id.to_owned()).await {
        Ok(item) => Ok(Some(item)),
        Err(error) if error.code == connectrpc::ErrorCode::NotFound => Ok(None),
        Err(error) => Err(super::subscriptions::catalog_error(error)),
    }
}

fn release_replaced_commands(
    active: &mut BTreeMap<String, Activity>,
    due: &BTreeMap<String, Option<String>>,
    scan_complete: bool,
    current_conflict_epoch: u64,
) {
    active.retain(|id, activity| match activity {
        Activity::Checking => true,
        Activity::InvalidEnvelope(blocked) => {
            if blocked
                .body_conflict_epoch
                .is_some_and(|epoch| epoch != current_conflict_epoch)
            {
                return false;
            }
            match due.get(id) {
                Some(current) => current.as_ref() == Some(&blocked.command_id),
                None => !scan_complete, // An incomplete scan cannot evict an unseen command.
            }
        }
    });
}

struct BlockedCommand {
    command_id: String,
    pending_status: Option<(i32, String)>,
    body_conflict_epoch: Option<u64>,
}

impl BlockedCommand {
    async fn record_pending_status(&mut self, store: &ManagementStore) {
        if let Some((code, label)) = self.pending_status.as_ref() {
            match record_projection_error(store, &self.command_id, *code, label).await {
                Ok(()) => self.pending_status = None,
                Err(error) if error.is_fenced() => {}
                Err(error) => {
                    Failure::record(error, "record_projection_error");
                }
            }
        }
    }
}

pub(crate) async fn record_projection_error(
    store: &ManagementStore,
    command: &str,
    code: i32,
    label: &str,
) -> Result<()> {
    let tx = store.begin().await?;
    let result = async {
        ManagementStore::lock(&tx).await?;
        runs::Entity::update_many()
            .col_expr(runs::Column::State, Expr::val("projecting"))
            .col_expr(runs::Column::Error, Expr::val(code))
            .col_expr(
                runs::Column::DiagnosticLabel,
                sea_orm::sea_query::Func::coalesce([
                    Expr::col(runs::Column::DiagnosticLabel),
                    Expr::val(label),
                ])
                .into(),
            )
            .col_expr(runs::Column::Failed, Expr::val(1i64))
            .filter(runs::Column::CommandId.eq(command))
            .filter(runs::Column::FinishedAtMs.is_null())
            .exec(&tx)
            .await?;
        Ok(())
    }
    .await;
    store::finish(tx, result).await?;
    store.inventory_wake.notify_waiters();
    Ok(())
}

#[derive(Debug)]
pub(super) enum ProjectionFailure {
    InvalidEnvelope(Error),
    BodyConflict(Error),
    Retry(Error),
}

impl ProjectionFailure {
    pub(super) fn into_error(self) -> Error {
        match self {
            Self::InvalidEnvelope(error) | Self::BodyConflict(error) | Self::Retry(error) => error,
        }
    }

    pub(super) fn is_fenced(&self) -> bool {
        match self {
            Self::InvalidEnvelope(error) | Self::BodyConflict(error) | Self::Retry(error) => {
                error.is_fenced()
            }
        }
    }
}

impl<E: Into<Error>> From<E> for ProjectionFailure {
    fn from(error: E) -> Self {
        Self::Retry(error.into())
    }
}

impl Management {
    pub fn start_scheduler(self: &Arc<Self>, workspace_id: &str) {
        self.start_scheduler_with_reserve(
            workspace_id,
            history::RESERVE_BYTES,
            #[cfg(any(test, feature = "scheduler-fixture"))]
            None,
        );
    }

    #[cfg(any(test, feature = "scheduler-fixture"))]
    #[doc(hidden)]
    pub fn start_history_scheduler_for_test(
        self: &Arc<Self>,
        workspace_id: &str,
    ) -> tokio::sync::mpsc::UnboundedReceiver<(i64, bool)> {
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        self.start_scheduler_with_reserve(workspace_id, 0, Some(tx));
        rx
    }

    fn start_scheduler_with_reserve(
        self: &Arc<Self>,
        workspace_id: &str,
        reserve: u128,
        #[cfg(any(test, feature = "scheduler-fixture"))] scans: Option<
            tokio::sync::mpsc::UnboundedSender<(i64, bool)>,
        >,
    ) {
        let mut loops = self.active_loops.lock().expect("management active loops");
        if loops.scheduler.is_some() || self.is_epoch_stopped() {
            return;
        }
        *self
            .last_scheduler_workspace
            .lock()
            .expect("management last scheduler workspace") = Some(workspace_id.to_owned());
        let workspace = workspace_id.to_owned();
        let manager = Arc::downgrade(self);
        let stop = self.current_active_token();
        let store = self.store.clone();
        let platform = self.platform.clone();
        // Discovery installs the Catalog indexes concurrently with dispatch.
        // Only the quality lane needs this barrier, once per scheduler epoch.
        let (indexes_installed, mut indexes) = tokio::sync::oneshot::channel();
        // Only this loop dispatches checks and owns account slots and completion observers.
        let dispatch = {
            let workspace = workspace.clone();
            let store = store.clone();
            let stop = stop.clone();
            let failures = self.failures.clone();
            let record_check = move |error: Error, operation| {
                if compaction_error_is_fenced(&error) {
                    if compaction_error_has_non_fenced_cleanup_fault(&error) {
                        retain_shutdown_failure(&failures, error, operation);
                    }
                    tracing::debug!(
                        target: "trove::management",
                        operation,
                        "subscription scheduler yielded to writer fence"
                    );
                    return;
                }
                // A failed settlement can be retried later. A successful retry
                // must not erase a previous infrastructure or drain fault.
                let fault = matches!(
                    &error,
                    Error::Database(_)
                        | Error::Store(_)
                        | Error::Job(_)
                        | Error::Ingest(_)
                        | Error::Worker(_)
                        | Error::WorkerLost
                        | Error::Cleanup { .. }
                        | Error::PrivateWake(_)
                        | Error::Route(_)
                        | Error::Io(_)
                );
                if fault {
                    retain_shutdown_failure(&failures, error, operation);
                } else {
                    Failure::record(error, operation);
                }
            };
            async move {
                let mut pending = JoinSet::new();
                let mut active = BTreeMap::new();
                // Rescan only after the settled task has left the active set.
                // A wake from inside that task can arrive while it still owns the ID.
                let joined_check =
                    |active: &mut BTreeMap<String, Activity>,
                     rounds: &mut history::Rounds,
                     (id, result): (String, Result<CheckOutcome>)| {
                        active.remove(&id);
                        match result {
                            Ok(CheckOutcome::Settled) => {
                                rounds.settled(&id);
                                return true;
                            }
                            Ok(CheckOutcome::Pending) => {}
                            Ok(CheckOutcome::InvalidEnvelope(command)) => {
                                active.insert(id, Activity::InvalidEnvelope(command));
                            }
                            Err(error) => record_check(error, "check_subscription"),
                        }
                        false
                    };
                let mut catalog_ready = false;
                let mut quality = quality::Runner::default();
                let mut rounds = history::Rounds::default();
                let mut alarm = None;
                let mut alarm_due = 0;
                let mut probes = history::Probes::default();
                let mut turns = history::Turns::default();
                let mut timer = tokio::time::interval(Duration::from_secs(2));
                timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                loop {
                    let mut reserved = None;
                    tokio::select! { biased;
                        _=stop.cancelled()=>break,
                        Ok(()) = &mut indexes, if !catalog_ready => catalog_ready = true,
                        Some(joined)=pending.join_next(),if !pending.is_empty()=>{
                            if !joined_check(&mut active, &mut rounds, joined.map_err(Error::from)?) {
                                continue;
                            }
                        }
                        Some(ready)=probes.next()=> reserved = Some(ready),
                        _=async { if let Some(at)=alarm {tokio::time::sleep_until(at).await} }, if alarm.is_some()=>alarm=None,
                        _=timer.tick()=>{},
                        _=store.schedule_changed.notified()=>{},
                    }
                    // Drain any already-completed tasks before scanning due rows so freed
                    // subscription IDs and account slots are visible immediately.
                    while let Some(joined) = pending.try_join_next() {
                        joined_check(&mut active, &mut rounds, joined.map_err(Error::from)?);
                    }
                    let Some(manager) = manager.upgrade() else {
                        break;
                    };
                    // Work outside completion observers: a compactor waits for the complete worker.
                    if let Err(error) = manager.compact_subscriptions().await {
                        record_check(error, "compact_subscription");
                    }
                    let Ok(library) = store.library(&workspace) else {
                        continue;
                    };
                    let library = Arc::new(library);
                    if let Err(error) = manager.resume_manual_checks(&workspace).await {
                        record_check(error, "resume_manual_checks");
                    }
                    let mut due_commands = BTreeMap::new();
                    let mut due_rows = Vec::new();
                    let mut upcoming = Vec::new();
                    let mut min_retry_wait_due: Option<i64> = None;
                    let now = store.now_ms();
                    let scan = now >= rounds.due() && !stop.is_cancelled();
                    let ahead = turns.lookahead(now, scan || reserved.is_some());
                    let refreshed = async {
                        use sea_orm::{
                            ConnectionTrait,
                            sea_query::{Cond, ExprTrait, JoinType, Order, Query},
                        };
                        let mut after = String::new();
                        loop {
                            let now = store.now_ms();
                            let query = Query::select()
                                .column(("s", "subscription_item_id"))
                                .column(("s", "active_command_id"))
                                .column(("r", "state"))
                                .column(("s", "next_check_at_ms"))
                                .column(("s", "paused_reason"))
                                .from_as(states::Entity, "s")
                                .join_as(
                                    JoinType::LeftJoin,
                                    runs::Entity,
                                    "r",
                                    Expr::col(("s", "active_command_id"))
                                        .equals(("r", "command_id")),
                                )
                                .and_where(Expr::col(("s", "workspace_id")).eq(&workspace))
                                .and_where(Expr::col(("s", "subscription_item_id")).gt(&after))
                                .cond_where(
                                    Cond::any()
                                        .add(
                                            Expr::col(("s", "next_check_at_ms"))
                                                .lte(now.saturating_add(ahead)),
                                        )
                                        .add(Expr::col(("s", "active_command_id")).is_not_null())
                                        .add(Expr::col(("s", "paused_reason")).is_not_null()),
                                )
                                .order_by(("s", "subscription_item_id"), Order::Asc)
                                .limit(u64::from(store::MAX_PAGE))
                                .to_owned();
                            let page = store.connection.query_all(&query).await?;
                            if page.is_empty() {
                                break;
                            }
                            let full = page.len() == store::MAX_PAGE as usize;
                            for row in page {
                                let item_id: String = row.try_get_by_index(0)?;
                                let active_command_id: Option<String> = row.try_get_by_index(1)?;
                                let active_run_state: Option<String> = row.try_get_by_index(2)?;
                                let next_check_at_ms: Option<i64> = row.try_get_by_index(3)?;
                                let paused_reason: Option<String> = row.try_get_by_index(4)?;
                                after = item_id.clone();
                                if active_command_id.is_none()
                                    && paused_reason.is_none()
                                    && let Some(due) = next_check_at_ms.filter(|due| *due > now)
                                {
                                    upcoming.push((due, item_id));
                                    continue;
                                }
                                if active_run_state.as_deref() == Some("retry_wait")
                                    && let Some(due) = next_check_at_ms.filter(|due| *due > now)
                                {
                                    min_retry_wait_due = Some(
                                        min_retry_wait_due
                                            .map_or(due, |existing| std::cmp::min(existing, due)),
                                    );
                                }
                                due_commands.insert(item_id.clone(), active_command_id.clone());
                                due_rows.push(DueRow {
                                    item_id,
                                    active_command_id,
                                    active_run_state,
                                    next_check_at_ms,
                                    paused_reason,
                                });
                            }
                            if !full {
                                break;
                            }
                        }
                        Ok::<_, Error>(())
                    }
                    .await;
                    release_replaced_commands(
                        &mut active,
                        &due_commands,
                        refreshed.is_ok(),
                        store
                            .body_conflict_resolution_epoch
                            .load(std::sync::atomic::Ordering::Acquire),
                    );
                    if let Err(error) = refreshed {
                        record_check(error, "load_subscription_schedule");
                    }
                    due_rows.sort_by(|a, b| schedule_order_key(a).cmp(&schedule_order_key(b)));
                    if scan {
                        let started = store.now_ms();
                        let rows = manager
                            .idle_history_candidates(&workspace, reserve)
                            .await
                            .unwrap_or_else(|error| {
                                record_check(error, "history_candidates");
                                history::Candidates::default()
                            });
                        rounds.update(started, rows);
                    }
                    let mut admissions = AdmissionScan::new(&mut probes, &mut turns);
                    #[cfg(any(test, feature = "scheduler-fixture"))]
                    let from_probe = reserved.is_some();
                    let regular = due_rows.into_iter().map(|r| (r.item_id, None, None));
                    let ready = reserved
                        .and_then(|r| history::retain_candidate(r, &rounds.candidates))
                        .map(|r| (r.0.id.clone(), Some(r.0.provider.clone()), Some(r)));
                    let fresh = if scan {
                        rounds.candidates.as_slice()
                    } else {
                        &[]
                    };
                    let background = fresh
                        .iter()
                        .filter(|(_, p)| rounds.fresh_for(p))
                        .cloned()
                        .map(|(id, p)| (id, Some(p), None));
                    for (id, provider, reservation) in regular.chain(ready).chain(background) {
                        if provider
                            .as_ref()
                            .is_some_and(|p| admissions.history_providers.contains(p))
                        {
                            continue;
                        }
                        if stop.is_cancelled() {
                            break;
                        }
                        // Resolve only the short horizon, once, after all due work.
                        // Never hold the subscription gate across the Catalog page.
                        if provider.is_some() && !upcoming.is_empty() {
                            for row in upcoming.drain(..) {
                                if let Err(error) = admissions.index_upcoming(&library, row).await {
                                    record_check(error, "history_lookahead");
                                }
                            }
                        }
                        match active.entry(id.clone()) {
                            Entry::Occupied(mut entry) => {
                                if let Activity::InvalidEnvelope(blocked) = entry.get_mut() {
                                    blocked.record_pending_status(&store).await;
                                }
                            }
                            Entry::Vacant(entry) => {
                                match manager
                                    .prepare_subscription_check(
                                        &workspace,
                                        &library,
                                        &id,
                                        provider.is_some(),
                                        &mut admissions,
                                        reservation,
                                        &stop,
                                    )
                                    .await
                                {
                                    Ok(Some(prepared)) => {
                                        entry.insert(Activity::Checking);
                                        let manager = manager.clone();
                                        let library = library.clone();
                                        let dispatch = manager.dispatch();
                                        let epoch_stop = stop.clone();
                                        if let Some(p) = provider {
                                            admissions.history_providers.insert(p);
                                        }
                                        pending.spawn(
                                            async move {
                                                let result = manager
                                                    .execute_subscription_check(
                                                        &library,
                                                        prepared,
                                                        &epoch_stop,
                                                    )
                                                    .await;
                                                (id, result)
                                            }
                                            .with_subscriber(dispatch),
                                        );
                                    }
                                    Ok(None) => {}
                                    Err(error) => {
                                        record_check(error, "check_subscription");
                                    }
                                }
                            }
                        }
                    }
                    rounds.admitted(admissions.history_providers, now);
                    if catalog_ready
                        && let Err(error) = quality.schedule(&manager, &library, reserve, &stop)
                    {
                        Failure::record(error, "quality_backfill");
                    }
                    // Settlement can expose a nearer deadline even without a full scan.
                    // An early timer alone must not rearm the same deadline in a loop.
                    let due = min_retry_wait_due
                        .map_or(rounds.due(), |retry_due| rounds.due().min(retry_due));
                    if scan || due != alarm_due {
                        alarm_due = due;
                        let wait = due
                            .saturating_sub(store.now_ms())
                            .clamp(0, history::SCAN_MS);
                        alarm =
                            Some(tokio::time::Instant::now() + Duration::from_millis(wait as u64));
                    }
                    #[cfg(any(test, feature = "scheduler-fixture"))]
                    if (scan || from_probe)
                        && let Some(scans) = &scans
                    {
                        let _ = scans.send((now, from_probe));
                    }
                }
                drop(probes);
                if let Err(error) = quality.drain().await {
                    Failure::record(error, "quality_drain");
                }
                while let Some(joined) = pending.join_next().await {
                    let (_, result) = joined.map_err(Error::from)?;
                    if let Err(error) = result
                        && !matches!(error, Error::Closed)
                    {
                        record_check(error, "drain_subscription");
                    }
                }
                Ok::<_, Error>(())
            }
        };
        let task = owned(
            async move {
                tokio::try_join!(
                    dispatch,
                    discovery::watch(&store, &platform, &workspace, &stop, indexes_installed)
                )?;
                Ok(())
            },
            "subscription_scheduler",
            &self.logging,
            self.failures.clone(),
        );
        loops.scheduler = Some((workspace_id.to_owned(), task));
    }

    async fn resume_manual_checks(&self, workspace: &str) -> Result<()> {
        let mut after = String::new();
        loop {
            let page = self.store.manual_page(workspace, &after).await?;
            if page.is_empty() {
                return Ok(());
            }
            for (cursor, request) in page {
                after = cursor;
                let _gate = self.store.subscription_gate.lock().await;
                let Ok(_work) = self.admit_work() else {
                    return Ok(());
                };
                if let Err(error) = self.try_manual_check(&request, true).await {
                    Failure::record(error, "resume_manual_check");
                }
            }
        }
    }

    fn remove_completed_execution(&self, command_id: &str) {
        let mut admission = self.admission.lock().expect("management admission");
        if admission
            .executions
            .get(command_id)
            .is_some_and(|execution| execution.done.completed().is_some())
        {
            admission.executions.remove(command_id);
        }
    }

    #[cfg(test)]
    fn take_compaction_test_error(&self, command_id: &str) -> Option<Error> {
        let mut guard = self
            .store
            .compaction_test_hook
            .lock()
            .expect("compaction test hook");
        guard.as_mut().and_then(|hook| hook(command_id))
    }

    /// Classify a compaction error.
    ///
    /// - Returns `Err(Error::Fenced)` immediately when fenced, first retaining any
    ///   non-fenced cleanup failure attached to the error.
    /// - Retains infrastructure / DB / storage / cleanup failures BEFORE applying the
    ///   `is_epoch_stopped()` check so shutdown races never discard faults.
    /// - Distinguishes capacity deferral (`DeferCapacity`) from productive batch
    ///   exhaustion so callers never self-notify `schedule_changed` into a spin loop.
    pub(crate) fn handle_compaction_error(
        &self,
        command_id: &str,
        error: Error,
        operation: &'static str,
    ) -> Result<CompactionErrorAction> {
        if compaction_error_is_fenced(&error) {
            if compaction_error_has_non_fenced_cleanup_fault(&error) {
                self.retain_fault(error, operation);
            }
            return Err(Error::Fenced);
        }
        if compaction_error_is_infra_fault(&error) {
            self.retain_fault(error, operation);
            return Ok(if self.is_epoch_stopped() {
                CompactionErrorAction::StopEpoch
            } else {
                CompactionErrorAction::Skip
            });
        }
        if self.is_epoch_stopped()
            || matches!(
                error,
                Error::Closed | Error::Ingest(weft_ingest::Error::Closed)
            )
        {
            return Ok(CompactionErrorAction::StopEpoch);
        }
        if compaction_error_is_capacity(&error) {
            return Ok(CompactionErrorAction::DeferCapacity);
        }
        use weft_ingest::jobs::JobError;
        if matches!(
            &error,
            Error::Conflict
                | Error::Job(JobError::Conflict)
                | Error::Ingest(weft_ingest::Error::Job(JobError::Conflict))
        ) {
            tracing::debug!(
                target: "trove::management",
                job_id = %command_id,
                operation,
                "skipping ineligible job during compaction pass"
            );
            return Ok(CompactionErrorAction::Skip);
        }
        Failure::record(error, operation);
        Ok(CompactionErrorAction::Skip)
    }

    pub(crate) async fn compact_subscriptions(&self) -> Result<()> {
        if self.compact_subscriptions_pass().await? {
            self.store.schedule_changed.notify_one();
        }
        Ok(())
    }

    pub(crate) async fn compact_subscriptions_pass(&self) -> Result<bool> {
        if self.is_epoch_stopped() {
            return Ok(false);
        }
        let mut more_work = false;

        // Pass 1: Crash recovery — resume interrupted `compacting`,
        // `compacting_settled_full`, and `compacting_archived` jobs first.
        match self.resume_interrupted_compactions().await? {
            CompactionPassOutcome::Idle => {}
            CompactionPassOutcome::MoreWork => more_work = true,
            CompactionPassOutcome::DeferredCapacity => return Ok(false),
        }
        if self.is_epoch_stopped() {
            return Ok(false);
        }

        // Compact finished completed subscription runs (`compact_pending = true`),
        // indexing retained results before retiring ingest detail rows.
        match self.compact_pending_completed_subscriptions().await? {
            CompactionPassOutcome::Idle => {}
            CompactionPassOutcome::MoreWork => more_work = true,
            CompactionPassOutcome::DeferredCapacity => return Ok(false),
        }
        if self.is_epoch_stopped() {
            return Ok(false);
        }

        // Pass 2: Immediate `accepted` deadlock recovery — drain `settled_full`
        // oldest-first (`command_id ASC`) via `compact_unsuccessful`.
        match self.drain_settled_full_unsuccessful().await? {
            CompactionPassOutcome::Idle => {}
            CompactionPassOutcome::MoreWork => more_work = true,
            CompactionPassOutcome::DeferredCapacity => return Ok(false),
        }
        if self.is_epoch_stopped() {
            return Ok(false);
        }

        // Pass 3: Bounded `archived_rows` eviction — evict oldest eligible
        // `archived_unsuccessful` jobs down to `ARCHIVE_TARGET_ROWS` while keeping
        // any command referenced by active runs, uncheckpointed retry proofs, or
        // `retained_run_proofs`.
        match self.evict_archived_unsuccessful().await? {
            CompactionPassOutcome::Idle => {}
            CompactionPassOutcome::MoreWork => more_work = true,
            CompactionPassOutcome::DeferredCapacity => return Ok(false),
        }
        if self.is_epoch_stopped() {
            return Ok(false);
        }

        Ok(more_work)
    }

    async fn resume_interrupted_compactions(&self) -> Result<CompactionPassOutcome> {
        let jobs = self.ingest.jobs();
        let mut more_work = false;

        {
            let mut after = String::new();
            let mut completed_resumed = 0usize;
            while completed_resumed < COMPACTION_BATCH_LIMIT as usize {
                if self.is_epoch_stopped() {
                    return Ok(CompactionPassOutcome::Idle);
                }
                let batch = jobs
                    .list_jobs_by_details(
                        "trove",
                        JobDetailsState::Compacting,
                        &after,
                        COMPACTION_BATCH_LIMIT,
                    )
                    .await?;
                if batch.is_empty() {
                    break;
                }
                let batch_full = batch.len() == COMPACTION_BATCH_LIMIT as usize;
                for key in batch {
                    if self.is_epoch_stopped() {
                        return Ok(CompactionPassOutcome::Idle);
                    }
                    after.clone_from(&key.command_id);
                    match self.ingest.compact_completed(&key).await {
                        Ok(_) => {
                            completed_resumed += 1;
                            self.remove_completed_execution(&key.command_id);
                            if completed_resumed >= COMPACTION_BATCH_LIMIT as usize {
                                break;
                            }
                        }
                        Err(error) => match self.handle_compaction_error(
                            &key.command_id,
                            error.into(),
                            "resume_compacting",
                        )? {
                            CompactionErrorAction::Skip => {}
                            CompactionErrorAction::StopEpoch => {
                                return Ok(CompactionPassOutcome::Idle);
                            }
                            CompactionErrorAction::DeferCapacity => {
                                return Ok(CompactionPassOutcome::DeferredCapacity);
                            }
                        },
                    }
                }
                if !batch_full {
                    break;
                }
            }
            if completed_resumed >= COMPACTION_BATCH_LIMIT as usize
                && !jobs
                    .list_jobs_by_details("trove", JobDetailsState::Compacting, &after, 1)
                    .await?
                    .is_empty()
            {
                more_work = true;
            }
        }

        for details in [
            JobDetailsState::CompactingSettledFull,
            JobDetailsState::CompactingArchived,
        ] {
            let mut after = String::new();
            let mut resumed = 0usize;
            while resumed < COMPACTION_BATCH_LIMIT as usize {
                if self.is_epoch_stopped() {
                    return Ok(CompactionPassOutcome::Idle);
                }
                let batch = jobs
                    .list_jobs_by_details("trove", details, &after, COMPACTION_BATCH_LIMIT)
                    .await?;
                if batch.is_empty() {
                    break;
                }
                let batch_full = batch.len() == COMPACTION_BATCH_LIMIT as usize;
                for key in batch {
                    if self.is_epoch_stopped() {
                        return Ok(CompactionPassOutcome::Idle);
                    }
                    after.clone_from(&key.command_id);
                    match self.ingest.compact_unsuccessful(&key).await {
                        Ok(_) => {
                            resumed += 1;
                            self.remove_completed_execution(&key.command_id);
                            if resumed >= COMPACTION_BATCH_LIMIT as usize {
                                break;
                            }
                        }
                        Err(error) => match self.handle_compaction_error(
                            &key.command_id,
                            error.into(),
                            "resume_compacting_unsuccessful",
                        )? {
                            CompactionErrorAction::Skip => {}
                            CompactionErrorAction::StopEpoch => {
                                return Ok(CompactionPassOutcome::Idle);
                            }
                            CompactionErrorAction::DeferCapacity => {
                                return Ok(CompactionPassOutcome::DeferredCapacity);
                            }
                        },
                    }
                }
                if !batch_full {
                    break;
                }
            }
            if resumed >= COMPACTION_BATCH_LIMIT as usize
                && !jobs
                    .list_jobs_by_details("trove", details, &after, 1)
                    .await?
                    .is_empty()
            {
                more_work = true;
            }
        }
        Ok(if more_work {
            CompactionPassOutcome::MoreWork
        } else {
            CompactionPassOutcome::Idle
        })
    }

    async fn compact_pending_completed_subscriptions(&self) -> Result<CompactionPassOutcome> {
        let mut after = String::new();
        let mut compacted = 0usize;
        while compacted < COMPACTION_BATCH_LIMIT as usize {
            if self.is_epoch_stopped() {
                return Ok(CompactionPassOutcome::Idle);
            }
            let pending = runs::Entity::find()
                .select_only()
                .column(runs::Column::CommandId)
                .filter(runs::Column::CompactPending.eq(true))
                .filter(runs::Column::FinishedAtMs.is_not_null())
                .filter(runs::Column::CommandId.gt(&after))
                .order_by_asc(runs::Column::CommandId)
                .limit(u64::from(COMPACTION_BATCH_LIMIT))
                .into_tuple::<String>()
                .all(&self.store.connection)
                .await?;
            if pending.is_empty() {
                return Ok(CompactionPassOutcome::Idle);
            }
            let batch_full = pending.len() == COMPACTION_BATCH_LIMIT as usize;
            for id in pending {
                if self.is_epoch_stopped() {
                    return Ok(CompactionPassOutcome::Idle);
                }
                after.clone_from(&id);
                #[cfg(test)]
                let outcome = if let Some(error) = self.take_compaction_test_error(&id) {
                    Err(error)
                } else {
                    self.compact_job_with_results(&store::job_key(&id)?).await
                };
                #[cfg(not(test))]
                let outcome = self.compact_job_with_results(&store::job_key(&id)?).await;
                if let Err(error) = outcome {
                    match self.handle_compaction_error(&id, error, "compact_subscription")? {
                        CompactionErrorAction::Skip => continue,
                        CompactionErrorAction::StopEpoch => {
                            return Ok(CompactionPassOutcome::Idle);
                        }
                        CompactionErrorAction::DeferCapacity => {
                            return Ok(CompactionPassOutcome::DeferredCapacity);
                        }
                    }
                }
                let tx = self.store.begin().await?;
                let result = async {
                    ManagementStore::lock(&tx).await?;
                    runs::Entity::update_many()
                        .col_expr(runs::Column::CompactPending, Expr::val(false))
                        .filter(runs::Column::CommandId.eq(&id))
                        .exec(&tx)
                        .await?;
                    Ok(())
                }
                .await;
                store::finish(tx, result).await?;
                compacted += 1;
                self.remove_completed_execution(&id);
                if compacted >= COMPACTION_BATCH_LIMIT as usize {
                    break;
                }
            }
            if !batch_full {
                return Ok(CompactionPassOutcome::Idle);
            }
        }
        let has_more = !runs::Entity::find()
            .select_only()
            .column(runs::Column::CommandId)
            .filter(runs::Column::CompactPending.eq(true))
            .filter(runs::Column::FinishedAtMs.is_not_null())
            .filter(runs::Column::CommandId.gt(&after))
            .order_by_asc(runs::Column::CommandId)
            .limit(1)
            .into_tuple::<String>()
            .all(&self.store.connection)
            .await?
            .is_empty();
        Ok(if has_more {
            CompactionPassOutcome::MoreWork
        } else {
            CompactionPassOutcome::Idle
        })
    }

    async fn drain_settled_full_unsuccessful(&self) -> Result<CompactionPassOutcome> {
        let jobs = self.ingest.jobs();
        let budget = self.store.job_budget();
        let max_jobs = budget.max_jobs() as usize;
        let headroom_target = max_jobs.saturating_sub(MIN_ADMISSION_HEADROOM);
        let mut after = String::new();
        let mut total_compacted = 0usize;

        loop {
            if self.is_epoch_stopped() {
                return Ok(CompactionPassOutcome::Idle);
            }
            let batch = jobs
                .list_jobs_by_details(
                    "trove",
                    JobDetailsState::SettledFull,
                    &after,
                    COMPACTION_BATCH_LIMIT,
                )
                .await?;
            if batch.is_empty() {
                if total_compacted > 0 {
                    let usage = jobs.quota_usage(budget).await?;
                    tracing::info!(
                        target: "trove::management",
                        compacted = total_compacted,
                        accepted = usage.accepted,
                        max_jobs = usage.max_jobs,
                        "drained settled unsuccessful jobs"
                    );
                }
                return Ok(CompactionPassOutcome::Idle);
            }
            let batch_full = batch.len() == COMPACTION_BATCH_LIMIT as usize;
            let mut stopped_early = false;
            for key in batch {
                if self.is_epoch_stopped() {
                    return Ok(CompactionPassOutcome::Idle);
                }
                after.clone_from(&key.command_id);
                #[cfg(test)]
                let outcome = if let Some(error) = self.take_compaction_test_error(&key.command_id)
                {
                    Err(error)
                } else {
                    self.ingest
                        .compact_unsuccessful(&key)
                        .await
                        .map(|_| ())
                        .map_err(Error::from)
                };
                #[cfg(not(test))]
                let outcome = self
                    .ingest
                    .compact_unsuccessful(&key)
                    .await
                    .map(|_| ())
                    .map_err(Error::from);
                match outcome {
                    Ok(()) => {
                        total_compacted += 1;
                        self.remove_completed_execution(&key.command_id);
                        if total_compacted >= COMPACTION_BATCH_LIMIT as usize {
                            let usage = jobs.quota_usage(budget).await?;
                            if usage.accepted < max_jobs && usage.accepted < headroom_target {
                                stopped_early = true;
                                break;
                            }
                        }
                    }
                    Err(error) => match self.handle_compaction_error(
                        &key.command_id,
                        error,
                        "compact_settled_unsuccessful",
                    )? {
                        CompactionErrorAction::Skip => {}
                        CompactionErrorAction::StopEpoch => {
                            return Ok(CompactionPassOutcome::Idle);
                        }
                        CompactionErrorAction::DeferCapacity => {
                            return Ok(CompactionPassOutcome::DeferredCapacity);
                        }
                    },
                }
            }
            if stopped_early {
                let usage = jobs.quota_usage(budget).await?;
                let more_remaining = !jobs
                    .list_jobs_by_details("trove", JobDetailsState::SettledFull, &after, 1)
                    .await?
                    .is_empty();
                tracing::info!(
                    target: "trove::management",
                    compacted = total_compacted,
                    accepted = usage.accepted,
                    max_jobs = usage.max_jobs,
                    more_remaining,
                    "drained settled unsuccessful job batch"
                );
                return Ok(if more_remaining {
                    CompactionPassOutcome::MoreWork
                } else {
                    CompactionPassOutcome::Idle
                });
            }
            if !batch_full {
                if total_compacted > 0 {
                    let usage = jobs.quota_usage(budget).await?;
                    tracing::info!(
                        target: "trove::management",
                        compacted = total_compacted,
                        accepted = usage.accepted,
                        max_jobs = usage.max_jobs,
                        "drained settled unsuccessful jobs"
                    );
                }
                return Ok(CompactionPassOutcome::Idle);
            }
            // If we have not yet compacted a full bounded batch (for example because
            // ineligible `settled_full` jobs returned `Conflict`) OR admission headroom
            // is still below `MIN_ADMISSION_HEADROOM`, advance past `after` immediately.
        }
    }

    async fn evict_archived_unsuccessful(&self) -> Result<CompactionPassOutcome> {
        let jobs = self.ingest.jobs();
        let budget = self.store.job_budget();
        let mut current_archived = jobs.quota_usage(budget).await?.archived_rows;
        if current_archived <= ARCHIVE_TARGET_ROWS {
            return Ok(CompactionPassOutcome::Idle);
        }
        let mut after = String::new();
        let mut compacted = 0usize;

        while current_archived > ARCHIVE_TARGET_ROWS && compacted < COMPACTION_BATCH_LIMIT as usize
        {
            if self.is_epoch_stopped() {
                return Ok(CompactionPassOutcome::Idle);
            }
            // Enumerate the candidate page FIRST, then validate protection for those
            // candidates against one read-consistent `runtime` + `ext` snapshot under
            // `subscription_gate`, and release the gate BEFORE awaiting ingest compaction.
            let batch = jobs
                .list_jobs_by_details(
                    "trove",
                    JobDetailsState::ArchivedUnsuccessful,
                    &after,
                    COMPACTION_BATCH_LIMIT,
                )
                .await?;
            if batch.is_empty() {
                break;
            }
            let batch_full = batch.len() == COMPACTION_BATCH_LIMIT as usize;
            let candidate_ids: BTreeSet<String> =
                batch.iter().map(|key| key.command_id.clone()).collect();
            let protected = {
                let _gate = self.store.subscription_gate.lock().await;
                self.store
                    .protected_archived_run_commands_for(&candidate_ids)
                    .await?
            };
            for key in batch {
                if self.is_epoch_stopped() {
                    return Ok(CompactionPassOutcome::Idle);
                }
                after.clone_from(&key.command_id);
                if protected.contains(&key.command_id) {
                    continue;
                }
                match self.ingest.compact_unsuccessful(&key).await {
                    Ok(_) => {
                        compacted += 1;
                        self.remove_completed_execution(&key.command_id);
                        current_archived = jobs.quota_usage(budget).await?.archived_rows;
                        if current_archived <= ARCHIVE_TARGET_ROWS
                            || compacted >= COMPACTION_BATCH_LIMIT as usize
                        {
                            break;
                        }
                    }
                    Err(error) => match self.handle_compaction_error(
                        &key.command_id,
                        error.into(),
                        "evict_archived_unsuccessful",
                    )? {
                        CompactionErrorAction::Skip => {}
                        CompactionErrorAction::StopEpoch => {
                            return Ok(CompactionPassOutcome::Idle);
                        }
                        CompactionErrorAction::DeferCapacity => {
                            return Ok(CompactionPassOutcome::DeferredCapacity);
                        }
                    },
                }
            }
            if !batch_full {
                break;
            }
        }

        let more_remaining = current_archived > ARCHIVE_TARGET_ROWS
            && compacted > 0
            && !jobs
                .list_jobs_by_details("trove", JobDetailsState::ArchivedUnsuccessful, &after, 1)
                .await?
                .is_empty();
        if compacted > 0 {
            tracing::info!(
                target: "trove::management",
                compacted,
                archived_rows = current_archived,
                target_rows = ARCHIVE_TARGET_ROWS,
                more_remaining,
                "evicted archived unsuccessful jobs"
            );
        }
        Ok(if more_remaining {
            CompactionPassOutcome::MoreWork
        } else {
            CompactionPassOutcome::Idle
        })
    }

    pub(super) fn supports_pair(&self, plugin: &RegisteredPlugin) -> bool {
        self.host.capacity().per_provider() > 1
            && plugin.handle.manifest().max_concurrent_jobs != Some(1)
    }

    /// Reserve an account execution slot for a live detached transfer adopted
    /// from a previous host generation across a rolling upgrade.
    ///
    /// An adopted `History` backfill permits a different subscription on the same
    /// account to execute concurrently as `Ordinary` (with Ordinary taking priority)
    /// even when the new host's default executor/artifact build changed, while
    /// still enforcing max 1 Ordinary + 1 History per account and respecting
    /// `max_concurrent_jobs != Some(1)` and all `provider-hold`/429/credential pauses.
    pub fn register_adopted_subscription_slot(
        &self,
        account_id: &str,
        subscription_item_id: &str,
        kind: AdoptedRunKind,
        provider: &str,
        artifact: &str,
        executor: &str,
    ) -> AdoptedAccountGuard {
        let run_kind: RunKind = kind.into();
        let process = match run_kind {
            RunKind::Ordinary | RunKind::History => {
                Some(PairProcess::adopted(provider, artifact, executor))
            }
            RunKind::Exclusive | RunKind::ReserveAutoCancelPull => None,
        };
        {
            let mut slots = self
                .subscription_accounts
                .lock()
                .expect("subscription account slots");
            let slot = slots.entry(account_id.to_owned()).or_default();
            slot.owners
                .insert(subscription_item_id.to_owned(), (run_kind, process));
        }
        self.store
            .adopted_subscriptions
            .lock()
            .expect("adopted subscriptions")
            .insert(subscription_item_id.to_owned());
        AdoptedAccountGuard {
            guard: AccountRunGuard {
                account_id: account_id.to_owned(),
                subscription_item_id: subscription_item_id.to_owned(),
                kind: run_kind,
                slots: self.subscription_accounts.clone(),
                schedule_changed: self.store.schedule_changed.clone(),
                wake_on_drop: true,
                released: false,
            },
            subscription_item_id: subscription_item_id.to_owned(),
            adopted_subscriptions: self.store.adopted_subscriptions.clone(),
        }
    }

    pub(crate) fn try_acquire_account_slot(
        &self,
        account_id: &str,
        subscription_item_id: &str,
        kind: RunKind,
        process: Option<&PairProcess>,
    ) -> std::result::Result<AccountRunGuard, RunKind> {
        let mut slots = self
            .subscription_accounts
            .lock()
            .expect("subscription account slots");
        let slot = slots.entry(account_id.to_owned()).or_default();
        if !slot.acquire(subscription_item_id, kind, process) {
            // Snapshot the contested lane before a release can race the next row.
            // An exclusive waiter cannot reserve an idle complementary lane.
            let blocked = match slot.owners.values().next() {
                Some(&(owner, _)) if slot.owners.len() == 1 => owner,
                _ => kind,
            };
            return Err(blocked);
        }
        Ok(AccountRunGuard {
            account_id: account_id.to_owned(),
            subscription_item_id: subscription_item_id.to_owned(),
            kind,
            slots: self.subscription_accounts.clone(),
            schedule_changed: self.store.schedule_changed.clone(),
            wake_on_drop: true,
            released: false,
        })
    }

    pub(super) async fn reclaim_settled_subscription_stages(&self, command_id: &str) {
        let result: Result<()> = async {
            let key = store::job_key(command_id)?;
            if self.ingest.reclaim_settled_stages(&key).await?
                && let Some(routes) = self.routes_runtime()
                && let JobRecord::Full(snapshot) = self.ingest.jobs().query(&key).await?
                && snapshot.attempt > 0
            {
                routes
                    .retire_attempt(
                        snapshot.request.plugin_id,
                        key.request_id()?,
                        snapshot.attempt,
                    )
                    .await?;
            }
            Ok(())
        }
        .await;
        if let Err(error) = result {
            self.retain_fault(error, "reclaim_settled_stages");
        }
    }

    async fn retry_artifact_changed(&self, job: &JobSnapshot) -> bool {
        job.state == JobState::Failed && !job.paused_by_user && {
            let table = self.plugins.lock().await;
            table.current.contains_key(&job.request.plugin_id)
                && !table
                    .catalogued
                    .contains(&(job.request.plugin_id.clone(), job.request.artifact.clone()))
                && table
                    .version(&job.request.plugin_id, &job.request.artifact)
                    .is_none()
        }
    }

    async fn resumable_artifact_changed(&self, job: &JobSnapshot) -> bool {
        if self.retry_artifact_changed(job).await {
            return true;
        }
        let table = self.plugins.lock().await;
        match table.current.get(&job.request.plugin_id) {
            None => true,
            Some(registered) => registered.handle.manifest().artifact != job.request.artifact,
        }
    }

    /// Fail-closed pre-resume validation and atomic `"retry_wait"` -> `"retrying"`
    /// transition for a retained rate-limited resumable job (and for an interrupted
    /// pre-claim `"retrying"` job whose `paused_credential_revision` is absent).
    async fn prepare_resumable_retry_check(
        &self,
        workspace: &str,
        item: &SubscriptionItem,
        state: &states::Model,
        run: &runs::Model,
        now: i64,
        admissions: &mut AdmissionScan<'_>,
    ) -> Result<ResumableRetryPrep> {
        let key = store::job_key(&run.command_id)?;
        let record = self.ingest.jobs().query(&key).await?;
        if record.state() == JobState::Cancelled {
            let abandoned = self
                .store
                .abandon_resumable_retry(Some(item), &run.command_id, now, true, false)
                .await?;
            return Ok(if abandoned {
                ResumableRetryPrep::Abandoned {
                    command_id: run.command_id.clone(),
                    wake: false,
                }
            } else {
                ResumableRetryPrep::Waiting
            });
        }
        let binding = self.store.binding(&run.command_id).await?;
        let binding_ok = self
            .store
            .resumable_retry_binding_matches(workspace, item, state, run, &binding)
            .await?;
        let ext = self
            .store
            .read_subscription_ext(&state.workspace_id, &state.provider_id, &item.item_id)
            .await?;
        let retry_meta = ext
            .as_ref()
            .and_then(|e| e.resumable_retry.as_ref())
            .filter(|r| r.command_id == run.command_id);
        let (job, static_ok) = match &record {
            JobRecord::Full(job) if job.state == JobState::Failed && !job.paused_by_user => {
                let meta_ok = retry_meta.is_some_and(|r| r.last_failed_attempt == job.attempt);
                let artifact_changed = self.resumable_artifact_changed(job).await;
                let progress = storage::resumable_job_progress_in(
                    &self.store.connection,
                    &run.command_id,
                    job,
                )
                .await?;
                let mut stages_ok = progress.has_recoverable_progress();
                if stages_ok && progress.published_files == 0 {
                    let mut any_recoverable = false;
                    for name in &progress.staged_names {
                        if self.ingest.jobs().stage_recoverable(name).await? {
                            any_recoverable = true;
                            break;
                        }
                    }
                    if !any_recoverable {
                        stages_ok = false;
                    }
                }
                (
                    Some(job),
                    meta_ok && binding_ok && !artifact_changed && stages_ok,
                )
            }
            _ => (None, false),
        };
        if !static_ok {
            let abandoned = self
                .store
                .abandon_resumable_retry(Some(item), &run.command_id, now, false, false)
                .await?;
            return Ok(if abandoned {
                ResumableRetryPrep::Abandoned {
                    command_id: run.command_id.clone(),
                    wake: item.subscription.config.enabled,
                }
            } else {
                ResumableRetryPrep::Waiting
            });
        }
        let job = job.expect("validated full failed job");
        let retry_meta = retry_meta.expect("validated resumable retry metadata");

        // Enforce backoff and shared provider holds BEFORE acquiring any AccountRunGuard
        // so sibling subscriptions on the same account run freely while waiting.
        let frozen = storage::selectors(run)?;
        if let Some(account) = frozen.account_id.as_deref()
            && let Some(until) = store::records::provider_hold_until(
                &self.store.connection,
                &state.workspace_id,
                &state.provider_id,
                account,
            )
            .await?
            && until > now
        {
            self.store.observe_provider_hold(
                &state.workspace_id,
                &state.provider_id,
                account,
                until,
            )?;
            if run.state == "retrying" {
                let _ = self
                    .store
                    .revert_resumable_retry_to_wait(run, Some(until))
                    .await?;
            }
            return Ok(ResumableRetryPrep::Waiting);
        }
        if let Some(until) = retry_meta.provider_wait_until_ms
            && until > now
        {
            if run.state == "retrying" {
                let _ = self
                    .store
                    .revert_resumable_retry_to_wait(run, Some(until))
                    .await?;
            }
            return Ok(ResumableRetryPrep::Waiting);
        }
        if run.state == "retry_wait" && state.next_check_at_ms.is_none_or(|due| now < due) {
            return Ok(ResumableRetryPrep::Waiting);
        }

        // Respect drain / rolling-handoff fences: never launch a new attempt while draining.
        let Ok(work) = self.admit_work() else {
            if run.state == "retrying" {
                let _ = self.store.revert_resumable_retry_to_wait(run, None).await?;
            }
            return Ok(ResumableRetryPrep::Waiting);
        };

        // Re-verify live account readiness and inventory entitlement before claiming.
        if let Some(account) = item.subscription.config.account_ref.as_deref()
            && !self
                .store
                .subscription_account_ready_read(account, &state.provider_id)
                .await?
        {
            let abandoned = self
                .store
                .abandon_resumable_retry(Some(item), &run.command_id, now, false, true)
                .await?;
            return Ok(if abandoned {
                ResumableRetryPrep::Abandoned {
                    command_id: run.command_id.clone(),
                    wake: false,
                }
            } else {
                ResumableRetryPrep::Waiting
            });
        }
        if !self
            .store
            .inventory_allows_subscription_read(workspace, &item.subscription, now)
            .await?
        {
            let abandoned = self
                .store
                .abandon_resumable_retry(Some(item), &run.command_id, now, false, true)
                .await?;
            return Ok(if abandoned {
                ResumableRetryPrep::Abandoned {
                    command_id: run.command_id.clone(),
                    wake: false,
                }
            } else {
                ResumableRetryPrep::Waiting
            });
        }
        if !self
            .plugins
            .lock()
            .await
            .current
            .contains_key(&item.subscription.source_provider)
        {
            let abandoned = self
                .store
                .abandon_resumable_retry(Some(item), &run.command_id, now, false, false)
                .await?;
            return Ok(if abandoned {
                ResumableRetryPrep::Abandoned {
                    command_id: run.command_id.clone(),
                    wake: false,
                }
            } else {
                ResumableRetryPrep::Waiting
            });
        }

        let process = self.recovery_process(run, job).await?;
        let kind = if let Some(account_id) = frozen.account_id.as_deref() {
            RunKind::recovery(
                &self.store.connection,
                state,
                run,
                account_id,
                process.is_some(),
            )
            .await?
        } else {
            RunKind::Exclusive
        };
        let account_guard = if let Some(account_id) = frozen.account_id.as_deref() {
            if admissions.deferred(account_id, kind) {
                if run.state == "retrying" {
                    let _ = self.store.revert_resumable_retry_to_wait(run, None).await?;
                }
                return Ok(ResumableRetryPrep::Waiting);
            }
            match self.try_acquire_account_slot(account_id, &item.item_id, kind, process.as_ref()) {
                Ok(guard) => Some(guard),
                Err(blocked) => {
                    admissions
                        .deferred_accounts
                        .insert(account_id.to_owned(), blocked);
                    if run.state == "retrying" {
                        let _ = self.store.revert_resumable_retry_to_wait(run, None).await?;
                    }
                    return Ok(ResumableRetryPrep::Waiting);
                }
            }
        } else {
            None
        };

        let resumed_run = if run.state == "retry_wait" {
            let Some(updated) = self
                .store
                .resume_resumable_retry(item, run, now, kind, process.as_ref())
                .await?
            else {
                if let Some(mut guard) = account_guard {
                    guard.suppress_wake();
                }
                return Ok(ResumableRetryPrep::Waiting);
            };
            updated
        } else {
            run.clone()
        };

        Ok(ResumableRetryPrep::Ready(Box::new(PreparedCheck {
            recovered: true,
            work,
            provider_id: item.subscription.source_provider.clone(),
            deleted: false,
            run: resumed_run,
            account_guard,
            scratch: None,
            allow_failed_retry: true,
        })))
    }

    async fn recovery_process(
        &self,
        run: &runs::Model,
        job: &JobSnapshot,
    ) -> Result<Option<PairProcess>> {
        let frozen = PairProcess::frozen(&self.store, &self.store.connection, run).await?;
        if frozen.provider != job.request.plugin_id || frozen.artifact != job.request.artifact {
            return Err(Error::Conflict);
        }
        // A cold replica can recover exclusively. Never invoke its loader under the gate.
        if let Ok(registry) = self.registry.for_run(&frozen.executor).await
            && registry
                .plugins
                .lock()
                .await
                .version(&frozen.provider, &frozen.artifact)
                .is_some_and(|plugin| self.supports_pair(plugin))
        {
            return Ok(Some(frozen));
        }
        if frozen.adopted
            && self
                .plugins
                .lock()
                .await
                .current
                .get(&frozen.provider)
                .is_some_and(|plugin| self.supports_pair(plugin))
        {
            return Ok(Some(frozen));
        }
        Ok(None)
    }

    async fn check_credential_pause(
        &self,
        item: &trove_core::library::catalog::SubscriptionItem,
        state: &states::Model,
        now: i64,
        admissions: &mut AdmissionScan<'_>,
    ) -> Result<(bool, Option<String>, Option<AccountRunGuard>)> {
        let original = match &state.active_command_id {
            Some(command) => runs::Entity::find_by_id(command),
            None => runs::Entity::find(),
        };
        let run = original
            .filter(runs::Column::SubscriptionItemId.eq(&item.item_id))
            .order_by_desc(runs::Column::CommandId)
            .one(&self.store.connection)
            .await?
            .ok_or(Error::Schema)?;
        let mut artifact_changed = false;
        let mut repeated_failure = false;
        let mut paused_job = None;
        if state.active_command_id.is_some()
            && run.dry_request.is_none()
            && let JobRecord::Full(job) = self
                .ingest
                .jobs()
                .query(&store::job_key(&run.command_id)?)
                .await?
        {
            if job.state == JobState::Cancelled || job.paused_by_user {
                return Ok((true, None, None));
            }
            repeated_failure = job.state == JobState::Failed && job.attempt >= 2;
            artifact_changed = run.execution_node_id == self.store.node_id
                && self.retry_artifact_changed(&job).await;
            paused_job = Some(job);
        }
        let config = &item.subscription.config;
        if !config.enabled && !storage::has_pending_preview(state)? {
            return Ok((false, None, None));
        }
        let failed_revision = state.paused_credential_revision.ok_or(Error::Schema)?;
        let selectors = storage::selectors(&run)?;
        let same_binding = selectors.account_id == config.account_ref
            && run.execution_node_id == config.execution_node_id;
        if config.execution_node_id == self.store.node_id {
            if let Some(account) = &config.account_ref {
                let current = self.store.credential_state(account).await?;
                if !current.present || (same_binding && current.revision <= failed_revision as u64)
                {
                    return Ok((false, None, None));
                }
            } else if same_binding {
                return Ok((false, None, None));
            }
        } else if same_binding {
            // The assignee compares its own private revision during Pull claim.
            return Ok((false, None, None));
        }
        // A repair cursor was produced under the old credential. A new discovery
        // must not resume a partially enumerated page or reuse that boundary.
        let repair = !selectors.context_json.is_empty()
            && store::json_context(&selectors.context_json)?.contains_key("retry_scan");
        if same_binding && run.dry_request.is_none() && !repair && !artifact_changed {
            let guard = if config.execution_node_id == self.store.node_id {
                if repeated_failure
                    && run.window_id.is_none()
                    && run
                        .diagnostic_label
                        .as_deref()
                        .is_some_and(store::retry::has_permission_denial_detail)
                {
                    let pause_id = self
                        .store
                        .read_subscription_ext(
                            &state.workspace_id,
                            &state.provider_id,
                            &item.item_id,
                        )
                        .await?
                        .and_then(|ext| ext.last_credential_pause_id);
                    if denied_retry_at_ms(pause_id.as_deref(), config.interval_secs)
                        .is_none_or(|due| now < due)
                    {
                        return Ok((false, None, None));
                    }
                }
                if let Some(account_id) = config.account_ref.as_deref() {
                    let process = match paused_job.as_ref() {
                        Some(job) => self.recovery_process(&run, job).await?,
                        None => None,
                    };
                    let kind = RunKind::recovery(
                        &self.store.connection,
                        state,
                        &run,
                        account_id,
                        process.is_some(),
                    )
                    .await?;
                    if admissions.deferred(account_id, kind) {
                        return Ok((false, None, None));
                    }
                    let Ok(mut guard) = self.try_acquire_account_slot(
                        account_id,
                        &item.item_id,
                        kind,
                        process.as_ref(),
                    ) else {
                        return Ok((false, None, None));
                    };
                    // The resume transaction checks frozen peers. Only the runtime
                    // knows when a cold or serial process also needs exclusivity.
                    if kind == RunKind::Exclusive
                        && self
                            .store
                            .has_active_account_run(
                                &config.execution_node_id,
                                account_id,
                                &item.item_id,
                            )
                            .await?
                    {
                        guard.suppress_wake();
                        return Ok((false, None, None));
                    }
                    Some(guard)
                } else {
                    None
                }
            } else {
                None
            };
            let resumed = self
                .store
                .resume_credential_run(item, &run, failed_revision, now)
                .await?;
            if !resumed {
                if let Some(mut guard) = guard {
                    guard.suppress_wake();
                }
                return Ok((false, None, None));
            }
            Ok((true, None, guard))
        } else {
            let left = self
                .store
                .leave_credential_pause(item, &run, failed_revision, now, false)
                .await?;
            let abandoned =
                (left && run.dry_request.is_none() && run.execution_node_id == self.store.node_id)
                    .then_some(run.command_id);
            Ok((left, abandoned, None))
        }
    }

    #[cfg(test)]
    pub(crate) fn acquire_account_slot_for_test(
        &self,
        account_id: &str,
        subscription_item_id: &str,
    ) -> Option<AccountRunGuard> {
        self.try_acquire_account_slot(account_id, subscription_item_id, RunKind::Exclusive, None)
            .ok()
    }

    #[cfg(test)]
    pub(crate) fn account_slot_has_waiters_for_test(&self, account_id: &str) -> bool {
        self.subscription_accounts
            .lock()
            .expect("subscription account slots")
            .get(account_id)
            .is_some_and(|slot| slot.waiters)
    }

    #[cfg(test)]
    pub(crate) async fn check_subscription_for_test(
        &self,
        workspace: &str,
        id: &str,
    ) -> Result<()> {
        self.check_subscription_mode_for_test(workspace, id, false)
            .await
    }

    #[cfg(test)]
    pub(crate) async fn check_subscription_mode_for_test(
        &self,
        workspace: &str,
        id: &str,
        history: bool,
    ) -> Result<()> {
        let library = self.store.library(workspace)?;
        let epoch_stop = self.current_active_token();
        let mut probes = history::Probes::default();
        let mut turns = history::Turns::default();
        let mut reservation = None;
        loop {
            if let Some(prepared) = self
                .prepare_subscription_check(
                    workspace,
                    &library,
                    id,
                    history,
                    &mut AdmissionScan::new(&mut probes, &mut turns),
                    reservation,
                    &epoch_stop,
                )
                .await?
            {
                let _ = self
                    .execute_subscription_check(&library, prepared, &epoch_stop)
                    .await?;
                break;
            }
            reservation = tokio::select! {
                _ = epoch_stop.cancelled() => break,
                ready = probes.next() => match ready {
                    Some(ready) => Some(ready),
                    None => break,
                },
            };
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn prepare_subscription_check(
        &self,
        workspace: &str,
        library: &trove_core::library::Library,
        id: &str,
        history: bool,
        admissions: &mut AdmissionScan<'_>,
        reservation: Option<history::Reserved>,
        epoch_stop: &CancellationToken,
    ) -> Result<Option<PreparedCheck>> {
        let (reclaim_abandoned, wake_after_abandon, prepared_result) = {
            let _gate = self.store.subscription_gate.lock().await;
            if self.is_epoch_stopped() {
                return Ok(None);
            }
            let Some(item) = current_subscription(library, id).await? else {
                if history {
                    return Ok(None);
                }
                // Recovery must settle the frozen occurrence even after Catalog deletion.
                let Some((provider_id, run)) =
                    self.store.deleted_subscription_run(workspace, id).await?
                else {
                    return Ok(None);
                };
                return Ok(Some(PreparedCheck {
                    recovered: true,
                    work: self.continue_work()?,
                    provider_id,
                    deleted: true,
                    run,
                    account_guard: None,
                    scratch: None,
                    allow_failed_retry: false,
                }));
            };
            let now = self.store.now_ms();
            let state = self
                .store
                .observe_subscription(workspace, &item, now)
                .await?;
            if history
                && (state.active_command_id.is_some()
                    || state.paused_reason.is_some()
                    || state.next_check_at_ms.is_none_or(|due| due <= now))
            {
                return Ok(None);
            }
            let mut reclaim_abandoned = None;
            let mut wake_after_abandon = false;
            let mut left_pause = false;
            let mut account_guard: Option<AccountRunGuard> = None;
            let mut active_work: Option<TaskTrackerToken> = None;
            if state.paused_reason.as_deref() == Some("credentials") {
                let Ok(work) = self.admit_work() else {
                    return Ok(None);
                };
                active_work = Some(work);
                let (resumed, abandoned, guard) = self
                    .check_credential_pause(&item, &state, now, admissions)
                    .await?;
                reclaim_abandoned = abandoned;
                account_guard = guard;
                if !resumed {
                    return Ok(None);
                }
                left_pause = true;
            }
            let prepared_result: Result<Option<PreparedCheck>> = async {
                let state = if left_pause {
                    states::Entity::find_by_id(id)
                        .one(&self.store.connection)
                        .await?
                        .ok_or(Error::Schema)?
                } else {
                    state
                };
                if let Some(active) = &state.active_command_id {
                    let is_adopted_claim = self.has_adopted_claim(active);
                    if self.store.is_command_adopted(active) && !is_adopted_claim {
                        if let Some(mut guard) = account_guard.take() {
                            guard.suppress_wake();
                        }
                        return Ok(None);
                    }
                    let run = runs::Entity::find_by_id(active)
                        .one(&self.store.connection)
                        .await?
                        .ok_or(Error::Schema)?;
                    if !left_pause
                        && run.dry_request.is_none()
                        && run.execution_node_id == self.store.node_id
                        && run.state == "retry_wait"
                    {
                        match self
                            .prepare_resumable_retry_check(
                                workspace, &item, &state, &run, now, admissions,
                            )
                            .await?
                        {
                            ResumableRetryPrep::Ready(prepared) => return Ok(Some(*prepared)),
                            ResumableRetryPrep::Waiting => return Ok(None),
                            ResumableRetryPrep::Abandoned { command_id, wake } => {
                                reclaim_abandoned = Some(command_id);
                                wake_after_abandon = wake;
                                return Ok(None);
                            }
                        }
                    }
                    // Only a frozen active occurrence may cross the drain fence.
                    let work = match active_work.take() {
                        Some(work) => work,
                        None => self.continue_work()?,
                    };
                    let mut pending = false;
                    let mut process = None;
                    let mut allow_failed_retry = left_pause;
                    let needs_local_slot = if run.dry_request.is_some() {
                        true
                    } else if run.execution_node_id == self.store.node_id
                        && run.state != "projecting"
                    {
                        let key = store::job_key(&run.command_id)?;
                        let record = self.ingest.jobs().query(&key).await?;
                        // A restart can land either (a) after a resume committed to `retrying`
                        // before claiming attempt N+1 (`job.attempt == last_failed_attempt`),
                        // OR (b) after attempt N+1 already ran and durably failed in
                        // `weft-ingest` before `finish_subscription` (`job.attempt > last_failed_attempt`).
                        // Only (a) may re-dispatch; (b) must route straight to failure settlement.
                        if !left_pause
                            && run.state == "retrying"
                            && let JobRecord::Full(job) = &record
                            && job.state == JobState::Failed
                            && !job.paused_by_user
                        {
                            let ext = self
                                .store
                                .read_subscription_ext(
                                    &state.workspace_id,
                                    &state.provider_id,
                                    &item.item_id,
                                )
                                .await?;
                            let resumable_meta = ext
                                .as_ref()
                                .and_then(|e| e.resumable_retry.as_ref())
                                .filter(|r| r.command_id == run.command_id);
                            if let Some(revision) = state.paused_credential_revision {
                                if resumable_meta
                                    .is_some_and(|meta| job.attempt > meta.last_failed_attempt)
                                {
                                    allow_failed_retry = false;
                                } else {
                                    let changed = self.retry_artifact_changed(job).await;
                                    if !self
                                        .store
                                        .recheck_credential_retry(
                                            &item,
                                            &run,
                                            revision,
                                            changed,
                                            &job.request,
                                        )
                                        .await?
                                    {
                                        if changed {
                                            self.wake_subscription_scheduler();
                                        }
                                        return Ok(None);
                                    }
                                    allow_failed_retry = true;
                                }
                            } else {
                                match resumable_meta {
                                    Some(meta) if job.attempt == meta.last_failed_attempt => {
                                        drop(work);
                                        match self
                                            .prepare_resumable_retry_check(
                                                workspace, &item, &state, &run, now, admissions,
                                            )
                                            .await?
                                        {
                                            ResumableRetryPrep::Ready(prepared) => {
                                                return Ok(Some(*prepared));
                                            }
                                            ResumableRetryPrep::Waiting => return Ok(None),
                                            ResumableRetryPrep::Abandoned { command_id, wake } => {
                                                reclaim_abandoned = Some(command_id);
                                                wake_after_abandon = wake;
                                                return Ok(None);
                                            }
                                        }
                                    }
                                    Some(meta) if job.attempt > meta.last_failed_attempt => {
                                        // Attempt N+1 already ran and durably failed before
                                        // `finish_subscription`; settle without re-dispatching.
                                        allow_failed_retry = false;
                                    }
                                    _ => {
                                        // Missing or mismatched resumable metadata on a
                                        // non-credential retrying failure: fail closed.
                                        drop(work);
                                        let abandoned = self
                                            .store
                                            .abandon_resumable_retry(
                                                Some(&item),
                                                &run.command_id,
                                                now,
                                                false,
                                                false,
                                            )
                                            .await?;
                                        if abandoned {
                                            reclaim_abandoned = Some(run.command_id.clone());
                                            wake_after_abandon = item.subscription.config.enabled;
                                        }
                                        return Ok(None);
                                    }
                                }
                            }
                        }
                        pending = record.state() == JobState::Pending;
                        if let JobRecord::Full(job) = &record
                            && should_run_local_job(
                                &run,
                                job,
                                &self.store.node_id,
                                allow_failed_retry,
                            )
                        {
                            if account_guard.is_none() {
                                process = self.recovery_process(&run, job).await?;
                            }
                            true
                        } else {
                            false
                        }
                    } else {
                        false
                    };
                    if needs_local_slot {
                        let frozen = storage::selectors(&run)?;
                        if !is_adopted_claim
                            && let Some(account) = frozen.account_id.as_deref()
                            && let Some(until) = store::records::provider_hold_until(
                                &self.store.connection,
                                &state.workspace_id,
                                &state.provider_id,
                                account,
                            )
                            .await?
                            && until > now
                        {
                            self.store.observe_provider_hold(
                                &state.workspace_id,
                                &state.provider_id,
                                account,
                                until,
                            )?;
                            if let Some(mut guard) = account_guard.take() {
                                guard.suppress_wake();
                            }
                            return Ok(None);
                        }
                        if let Some(account_id) = frozen.account_id
                            && account_guard.is_none()
                        {
                            let kind = RunKind::recovery(
                                &self.store.connection, &state, &run, &account_id, process.is_some(),
                            ).await?;
                            let Ok(guard) = self.try_acquire_account_slot(&account_id, id, kind, process.as_ref()) else {
                                if pending {
                                    QueueEvent::AccountBusy.record(&run, &item.subscription.source_provider, now);
                                }
                                return Ok(None);
                            };
                            account_guard = Some(guard);
                        }
                    } else if let Some(mut guard) = account_guard.take() {
                        guard.suppress_wake();
                    }
                    return Ok(Some(PreparedCheck { recovered: true,
                        work,
                        provider_id: item.subscription.source_provider,
                        deleted: false,
                        run,
                        account_guard,
                        scratch: None,
                        allow_failed_retry,
                    }));
                }
                let work = match active_work.take() {
                    Some(work) => work,
                    None => match self.admit_work() {
                        Ok(work) => work,
                        Err(_) => {
                            if let Some(mut guard) = account_guard.take() {
                                guard.suppress_wake();
                            }
                            return Ok(None);
                        }
                    },
                };
                if !history && state.next_check_at_ms.is_none_or(|due| due > now) {
                    if let Some(mut guard) = account_guard.take() {
                        guard.suppress_wake();
                    }
                    return Ok(None);
                }
                if let Some(account) = item.subscription.config.account_ref.as_deref()
                    && let Some(until) = store::records::provider_hold_until(
                        &self.store.connection,
                        workspace,
                        &item.subscription.source_provider,
                        account,
                    )
                    .await?
                    && until > now
                {
                    self.store.observe_provider_hold(
                        workspace,
                        &item.subscription.source_provider,
                        account,
                        until,
                    )?;
                }
                let Some(plugin) = self
                    .plugins
                    .lock()
                    .await.current
                    .get(&item.subscription.source_provider)
                    .cloned()
                else {
                    if let Some(mut guard) = account_guard.take() {
                        guard.suppress_wake();
                    }
                    return Ok(None);
                };
                let is_local = item.subscription.config.execution_node_id == self.store.node_id;
                let kind = if !is_local || !self.supports_pair(&plugin) {
                    RunKind::Exclusive
                } else if history {
                    RunKind::History
                } else {
                    RunKind::scheduled(&state, item.subscription.config.enabled)?
                };
                let process = if kind == RunKind::Exclusive { None } else {
                    let manifest = plugin.handle.manifest();
                    Some(PairProcess::selected(&self.store, &manifest.plugin_id, &manifest.artifact).await?)
                };
                let target_caps = plugin.metadata.subscription_capabilities(
                    item.subscription.kind,
                    &item.subscription.external_id.value,
                );
                // A probe never owns admission. Re-read the selected generation and
                // recheck normal demand after returning to the subscription gate.
                let from_probe = reservation.is_some();
                let mut scratch = None;
                let mut probe = None;
                let local_history = history && is_local && target_caps.is_some_and(|caps| caps.continuous_history);
                if local_history && let Some(admission) = &self.scratch_admission {
                    let executor = store::executor(self.store.plugin_defaults.read().await.as_ref())?;
                    let manifest = plugin.handle.manifest();
                    if self.registry
                        .for_run(&executor)
                        .await?
                        .plugin_uses_scratch(&manifest.plugin_id, &manifest.artifact)
                        .await
                    {
                        let request = history::Request {
                            id: id.into(),
                            revision: item.revision,
                            provider: manifest.plugin_id.clone(),
                            artifact: manifest.artifact.clone(),
                            executor,
                            demand: admission.subscription_demand(
                                admission.reservation_for_directory(
                                    storage::MAX_FILE_BYTES, self.host.capacity().per_provider(), None,
                                ),
                                storage::MAX_FILE_BYTES, &self.host, workspace, &manifest.plugin_id,
                                item.subscription.config.account_ref.as_deref(),
                            )?,
                        };
                        if let Some((original, guard)) = reservation {
                            if original != request || !guard.matches(&request.demand)
                                || self.ordinary_due(
                                    library, workspace, id, item.subscription.config.account_ref.as_deref(),
                                    process.as_ref().filter(|_| kind == RunKind::History),
                                    Some(&guard),
                                ).await?
                            {
                                return Ok(None);
                            }
                            scratch = Some(guard);
                        } else if admissions.probes.available(&request.provider) {
                            probe = Some((request, admission));
                        } else {
                            return Ok(None);
                        }
                    }
                }
                if from_probe && scratch.is_none() {
                    return Ok(None);
                }
                if local_history {
                    let account = item.subscription.config.account_ref.as_deref();
                    if account.is_some_and(|id| admissions.deferred(id, kind)) {
                        return Ok(None);
                    }
                    // Only an eligible history candidate may spend a turn. A probe
                    // needs the same preflight even when no check is approaching.
                    if probe.is_some() || account.is_some_and(|id| admissions.has_upcoming(id)) {
                        let mut eligible = false;
                        self.store.admit_with_scan(
                            workspace, &item, &plugin.handle.manifest().artifact, plugin.metadata.view.as_ref(),
                            target_caps, self.store.now_ms(), storage::Admission::CheckHistory(&mut eligible), None,
                        ).await?;
                        if !eligible {
                            return Ok(None);
                        }
                    }
                    if let Some(account) = account
                        && admissions.yield_history(self, library, workspace, &item, account).await?
                    {
                        return Ok(None);
                    }
                    if let Some((request, admission)) = probe {
                        admissions
                            .probes
                            .start(request, admission.clone(), epoch_stop.clone());
                        return Ok(None);
                    }
                }
                if let Some(account_id) = item.subscription.config.account_ref.as_deref() {
                    if is_local && account_guard.is_none() {
                        if admissions.deferred(account_id, kind) {
                            return Ok(None);
                        }
                        match self.try_acquire_account_slot(account_id, id, kind, process.as_ref()) {
                            Ok(guard) => account_guard = Some(guard),
                            Err(blocked) => {
                                if !history {
                                    admissions.deferred_accounts.insert(account_id.to_owned(), blocked);
                                }
                                return Ok(None);
                            }
                        }
                    }
                    if self
                        .store
                        .has_conflicting_account_run(
                            &item.subscription.config.execution_node_id,
                            account_id,
                            id,
                            kind,
                            process.as_ref(),
                        )
                        .await?
                    {
                        if let Some(mut guard) = account_guard.take() {
                            guard.suppress_wake();
                        }
                        return Ok(None);
                    }
                }
                let scan = if !history && target_caps.is_some_and(|c| c.retry_scan) {
                    self.verified_retry_scan(&item, &state).await?
                } else {
                    None
                };
                let run = self
                    .store
                    .admit_with_scan(
                        workspace,
                        &item,
                        &plugin.handle.manifest().artifact,
                        plugin.metadata.view.as_ref(),
                        target_caps,
                        if history { self.store.now_ms() } else { now },
                        if history { storage::Admission::History } else { storage::Admission::Scheduled },
                        scan.as_ref(),
                    )
                    .await?;
                if let Some(run) = run {
                    if history && let Some(account) = item.subscription.config.account_ref.as_deref() {
                        admissions.turns.admitted(account, run.started_at_ms);
                    }
                    tracing::info!(target:"trove::management",subscription_id=%id,provider_id=%item.subscription.source_provider,job_id=%run.command_id,phase=TaskPhase::Queued as i32,"subscription admitted");
                    Ok(Some(PreparedCheck { recovered: false,
                        work,
                        provider_id: item.subscription.source_provider,
                        deleted: false,
                        run,
                        account_guard,
                        scratch,
                        allow_failed_retry: false,
                    }))
                } else {
                    if let Some(mut guard) = account_guard.take() {
                        guard.suppress_wake();
                    }
                    Ok(None)
                }
            }
            .await;
            (reclaim_abandoned, wake_after_abandon, prepared_result)
        };
        if let Some(command_id) = reclaim_abandoned {
            self.reclaim_settled_subscription_stages(&command_id).await;
            if wake_after_abandon {
                self.wake_subscription_scheduler();
            }
        }
        prepared_result
    }

    async fn execute_subscription_check(
        &self,
        library: &trove_core::library::Library,
        prepared: PreparedCheck,
        epoch_stop: &CancellationToken,
    ) -> Result<CheckOutcome> {
        let PreparedCheck {
            recovered,
            work: _work,
            provider_id,
            deleted,
            run,
            mut account_guard,
            scratch,
            allow_failed_retry,
        } = prepared;
        let id = run.subscription_item_id.as_str();
        let key = store::job_key(&run.command_id)?;
        let start = storage::selectors(&run)?;
        let mut settlement_started = None;
        let outcome = if deleted && run.dry_request.is_some() {
            failure_outcome(
                connectrpc::ErrorCode::Canceled,
                "subscription_deleted".into(),
            )
        } else if let Some(request) = storage::preview_request(&run)? {
            let mut counts = execution::PreviewCounts::default();
            match self
                .preview_subscription(&request, start, &mut counts)
                .await
            {
                Ok(()) => RunOutcome {
                    state: "previewed",
                    discovered: counts.discovered,
                    skipped: counts.skipped,
                    skip_counts: counts.skip_counts,
                    published: 0,
                    files: Default::default(),
                    diagnostic_label: None,
                    error: None,
                    retry_after_ms: 0,
                    paused_credential_revision: None,
                },
                Err(e) if epoch_stop.is_cancelled() => {
                    if let Some(guard) = account_guard.as_mut() {
                        guard.suppress_wake();
                    }
                    return Err(e);
                }
                Err(e) => {
                    let code = subscription_error_code(&e);
                    let job = operations::JobLog {
                        job_id: run.command_id.clone(),
                        subscription_id: Some(id.into()),
                        provider_id: provider_id.clone(),
                        diagnostics: Some(self.diagnostics.clone()),
                    };
                    let retry_after_ms = store::retry::server_wait_ms(&e, self.store.now_ms());
                    let (_, label) = Failure::record_for(e, "subscription_preview", Some(&job));
                    RunOutcome {
                        discovered: counts.discovered,
                        skipped: counts.skipped,
                        skip_counts: counts.skip_counts,
                        retry_after_ms,
                        ..failure_outcome(code, label)
                    }
                }
            }
        } else {
            let mut record = self.ingest.jobs().query(&key).await?;
            if deleted && !record.state().is_terminal() {
                record = self.ingest.cancel_and_wait(&key).await?;
            }
            let mut failure = None;
            // A saved failure fences redispatch on either side of the ingest cancellation.
            let mut withdrew_unclaimed = !deleted
                && run.execution_node_id == self.store.node_id
                && matches!(&record, JobRecord::Full(job) if recovering_withdrawal(&run, job));
            let mut retry_after_ms = 0;
            let binding = self.store.binding(&run.command_id).await?;
            let automatic_history = matches!(
                &binding.request.incremental,
                Some(weft_ingest::jobs::IncrementalDiscovery::Backfill { after, .. })
                    if after == storage::HISTORY_MARKER
            );
            // Admission may predate today's inventory. A never-claimed local
            // occurrence can be withdrawn and settled through the normal path
            // even if the plugin is unavailable. Running work keeps its lease.
            if !deleted
                && run.execution_node_id == self.store.node_id
                && matches!(&record, JobRecord::Full(job)
                    if job.state == JobState::Pending && job.attempt == 0)
                && (!Box::pin(self.store.inventory_allows_local_claim(&binding, &start)).await?
                    || (recovered
                        && automatic_history
                        && matches!(&record, JobRecord::Full(job) if never_claimed(job))
                        && Box::pin(
                            self.ordinary_due(
                                library,
                                &binding.request.space.workspace_id,
                                id,
                                start.account_id.as_deref(),
                                account_guard
                                    .as_ref()
                                    .filter(|guard| guard.kind == RunKind::History)
                                    .map(|_| PairProcess::from_binding(&binding))
                                    .as_ref(),
                                None,
                            ),
                        )
                        .await?))
            {
                record = self.ingest.cancel_and_wait(&key).await?;
            }
            let mut publications =
                Publications::new(&self.store, &self.platform, binding.view.clone())
                    .with_projection_lock(
                        self.projection_lock(&binding.request.space.workspace_id),
                    );
            let mut ran_local_job = false;
            if let JobRecord::Full(job) = &record
                && !deleted
                && should_run_local_job(&run, job, &self.store.node_id, allow_failed_retry)
            {
                ran_local_job = true;
                if epoch_stop.is_cancelled() {
                    if let Some(guard) = account_guard.as_mut() {
                        guard.suppress_wake();
                    }
                    return Ok(CheckOutcome::Pending);
                }
                // A recovered publication does not depend on the provider being available again.
                // Drain even when `published_files == 0` so zero-media work projections proceed.
                if job.published_files > 0
                    || !self
                        .ingest
                        .jobs()
                        .pending_projections(&key, "", 1)
                        .await?
                        .is_empty()
                {
                    let _ = publications
                        .drain(library, self.ingest.jobs(), &job.request)
                        .await;
                }
                let previous = self.ingest.jobs().query_with_transfer(&key).await?;
                let execution = match self
                    .start_file(
                        start,
                        None,
                        Some(binding),
                        Some(execution::DispatchedJob { previous, scratch }),
                    )
                    .await
                {
                    Ok(execution) => {
                        if job.state == JobState::Pending {
                            QueueEvent::Dispatched.record(&run, &provider_id, self.store.now_ms());
                        }
                        execution
                    }
                    Err(e)
                        if matches!(e, Error::Capacity | Error::NotFound)
                            || storage_exhausted(&e) =>
                    {
                        if job.state == JobState::Pending {
                            let reason = match e {
                                Error::Capacity => QueueEvent::Capacity,
                                Error::NotFound => QueueEvent::ProviderMissing,
                                _ => QueueEvent::Storage,
                            };
                            reason.record(&run, &provider_id, self.store.now_ms());
                        }
                        if let Some(guard) = account_guard.as_mut() {
                            guard.suppress_wake();
                        }
                        return Ok(CheckOutcome::Pending);
                    }
                    Err(e) => {
                        if let Some(guard) = account_guard.as_mut() {
                            guard.suppress_wake();
                        }
                        return Err(e);
                    }
                };
                let result = publications
                    .observe(
                        execution.progress(),
                        execution.wait(),
                        library,
                        self.ingest.jobs(),
                        &job.request,
                    )
                    .await;
                if execution.is_handed_off() {
                    if let Some(guard) = account_guard.as_mut() {
                        guard.suppress_wake();
                    }
                    self.admission
                        .lock()
                        .expect("management admission")
                        .executions
                        .remove(&run.command_id);
                    return Ok(CheckOutcome::Pending);
                }
                settlement_started = Some(Instant::now());
                if let Err(e) = result {
                    if e.cause.is_fenced() {
                        if let Some(guard) = account_guard.as_mut() {
                            guard.suppress_wake();
                        }
                        return Ok(CheckOutcome::Pending);
                    }
                    tracing::warn!(target:"trove::management",subscription_id=%id,provider_id=%provider_id,job_id=%run.command_id,error_id=%e.id,error_code=e.cause.code().grpc_code(),phase=TaskPhase::Failed as i32,"subscription execution failed");
                    failure = Some(subscription_error_code(&e.cause));
                    retry_after_ms = store::retry::server_wait_ms(&e.cause, self.store.now_ms());
                }
                if self.is_epoch_stopped() {
                    if let Some(guard) = account_guard.as_mut() {
                        guard.suppress_wake();
                    }
                    return Ok(CheckOutcome::Pending);
                }
                // Local execution of this adopted claim has finished without handoff;
                // remove it from the adopted-command skip set before projection and
                // settlement so any transient projection retry (e.g. concurrent Catalog
                // CAS conflict) is immediately eligible on the next scheduler tick.
                self.store.unregister_adopted_command(&run.command_id);
                // Only this scheduler can dispatch the local subscription. Its worker
                // has joined, and pull assignments exclude the local node. Recheck
                // after the join because the worker may have acquired a lease.
                let started_unclaimed = job.state == JobState::Pending && never_claimed(job);
                record = self.ingest.jobs().query(&key).await?;
                if automatic_history
                    && failure.is_none()
                    && matches!(&record, JobRecord::Full(current) if current.state == JobState::Completed)
                    && let Some(mut guard) = account_guard.take()
                {
                    // The joined worker has released its route. Keep the command and
                    // publication receipts for settlement, but let due peers run now.
                    let tx = self.store.begin().await?;
                    let result = async {
                        ManagementStore::lock(&tx).await?;
                        let saved = runs::Entity::update_many()
                            .col_expr(runs::Column::State, Expr::val("projecting"))
                            .filter(runs::Column::CommandId.eq(&run.command_id))
                            .filter(runs::Column::State.eq(&run.state))
                            .filter(runs::Column::FinishedAtMs.is_null())
                            .exec(&tx)
                            .await?;
                        if saved.rows_affected != 1 {
                            return Err(Error::Conflict);
                        }
                        Ok(())
                    }
                    .await;
                    store::finish(tx, result).await?;
                    guard.suppress_wake();
                    guard.release();
                    self.wake_subscription_scheduler();
                    // Let the contract stop polling at the wake before the next SQL read.
                    #[cfg(test)]
                    tokio::task::yield_now().await;
                }
                if started_unclaimed
                    && let Some(code) = failure
                    && code != connectrpc::ErrorCode::Unauthenticated
                    && let JobRecord::Full(current) = &record
                    && matches!(current.state, JobState::Pending | JobState::Running)
                {
                    if current.state != JobState::Pending || !never_claimed(current) {
                        return Err(Error::Conflict);
                    }
                    // Persist the primary failure before retiring ingest. A failed
                    // settlement can then resume without changing it to Cancelled.
                    let label = self
                        .store
                        .job_diagnostic(&run.command_id)
                        .await?
                        .unwrap_or_else(|| format!("connect/{}", code.as_str()));
                    let label = store::retry::history_label(code, label, retry_after_ms)?;
                    let tx = self.store.begin().await?;
                    let result = async {
                        ManagementStore::lock(&tx).await?;
                        let saved = runs::Entity::update_many()
                            .col_expr(runs::Column::State, Expr::val("projecting"))
                            .col_expr(runs::Column::Error, Expr::val(code.grpc_code() as i32))
                            .col_expr(runs::Column::DiagnosticLabel, Expr::val(label))
                            .filter(runs::Column::CommandId.eq(&run.command_id))
                            .filter(runs::Column::FinishedAtMs.is_null())
                            .exec(&tx)
                            .await?;
                        if saved.rows_affected != 1 {
                            return Err(Error::Conflict);
                        }
                        Ok(())
                    }
                    .await;
                    store::finish(tx, result).await?;
                    withdrew_unclaimed = true;
                }
            }
            if withdrew_unclaimed && record.state() == JobState::Pending {
                record = self.ingest.cancel_and_wait(&key).await?;
                if !matches!(&record, JobRecord::Full(job)
                    if job.state == JobState::Cancelled && never_claimed(job))
                {
                    return Err(Error::Conflict);
                }
            }
            let JobRecord::Full(job) = record else {
                if let Some(guard) = account_guard.as_mut() {
                    guard.suppress_wake();
                }
                return Err(Error::Schema);
            };
            let skipped = job.confirmed_skips;
            let published = job.published_files;
            let mut failure = match job.state {
                JobState::Failed => Some(failed_run_code(&job, &run, failure)),
                JobState::Cancelled if !withdrew_unclaimed => Some(connectrpc::ErrorCode::Canceled),
                JobState::Completed => None,
                _ => failure.or_else(|| saved_projection_error(&run)),
            };
            let retry_pending = !deleted
                && job.state == JobState::Failed
                && run.state == "retrying"
                && run.execution_node_id != self.store.node_id;
            let settling = !retry_pending
                && (job.state.is_terminal() || job.paused_by_user || failure.is_some());
            let has_pending_projections = published > 0
                || !self
                    .ingest
                    .jobs()
                    .pending_projections(&key, "", 1)
                    .await?
                    .is_empty();
            let conflict_epoch_at_start = self
                .store
                .body_conflict_resolution_epoch
                .load(std::sync::atomic::Ordering::Acquire);
            let projection_result = if !has_pending_projections {
                Ok(())
            } else if settling {
                publications
                    .drain_with_retry(library, self.ingest.jobs(), &job.request, epoch_stop)
                    .await
            } else {
                publications
                    .drain(library, self.ingest.jobs(), &job.request)
                    .await
            };
            if let Err(projection) = projection_result {
                // A remote worker may still publish other files. Its next delivery wakes us.
                if !settling {
                    if let Some(guard) = account_guard.as_mut() {
                        guard.suppress_wake();
                    }
                    return Ok(CheckOutcome::Pending);
                }
                let (error, block_retries, body_conflict_epoch) = match projection {
                    ProjectionFailure::InvalidEnvelope(error) => (error, true, None),
                    ProjectionFailure::BodyConflict(error) => {
                        (error, true, Some(conflict_epoch_at_start))
                    }
                    ProjectionFailure::Retry(error) => (error, false, None),
                };
                if error.is_fenced() || epoch_stop.is_cancelled() {
                    if let Some(guard) = account_guard.as_mut() {
                        guard.suppress_wake();
                    }
                    return Ok(CheckOutcome::Pending);
                }
                let projection_code = error.code();
                let code = failure.unwrap_or(projection_code).grpc_code() as i32;
                let status_changed = run.state != "projecting" || run.error != Some(code);
                let mut blocked = block_retries.then(|| BlockedCommand {
                    command_id: run.command_id.clone(),
                    pending_status: None,
                    body_conflict_epoch,
                });
                if status_changed {
                    let log = operations::JobLog {
                        job_id: run.command_id.clone(),
                        subscription_id: Some(id.into()),
                        provider_id: provider_id.clone(),
                        diagnostics: Some(self.diagnostics.clone()),
                    };
                    let (event, label) =
                        Failure::record_for(error, "subscription_projection", Some(&log));
                    if let Some(blocked) = &mut blocked {
                        blocked.pending_status = Some((code, label.clone()));
                        blocked.record_pending_status(&self.store).await;
                    } else {
                        record_projection_error(&self.store, &run.command_id, code, &label).await?;
                    }
                    tracing::warn!(target:"trove::management",subscription_id=%id,provider_id=%provider_id,job_id=%run.command_id,error_id=%event.id,error_code=projection_code.grpc_code(),diagnostic_label=%label,phase=TaskPhase::Publish as i32,"subscription projection awaits retry");
                }
                return Ok(blocked.map_or(CheckOutcome::Pending, CheckOutcome::InvalidEnvelope));
            }
            if !settling {
                if let Some(guard) = account_guard.as_mut() {
                    guard.suppress_wake();
                }
                return Ok(CheckOutcome::Pending);
            }
            let state = match job.state {
                JobState::Completed => "completed",
                JobState::Cancelled if !withdrew_unclaimed => "cancelled",
                _ if job.paused_by_user => "paused",
                _ if failure == Some(connectrpc::ErrorCode::Canceled) => "cancelled",
                _ => "failed",
            };
            let mut recovered_diagnostic_label = None;
            if state == "failed"
                && !deleted
                && run.execution_node_id == self.store.node_id
                && (saved_projection_error(&run).is_some()
                    || (!ran_local_job && run.state == "retrying"))
            {
                // A frozen projection or post-crash failed retry (whose prior labels were
                // cleared before claiming attempt N+1) preserves attempt N+1's persisted
                // diagnostic label and wait floor.
                let binding_label = self.store.job_diagnostic(&run.command_id).await?;
                retry_after_ms = [run.diagnostic_label.as_deref(), binding_label.as_deref()]
                    .into_iter()
                    .flatten()
                    .filter_map(store::retry::provider_wait_ms)
                    .max()
                    .unwrap_or(0);
                if failure == Some(connectrpc::ErrorCode::Unknown)
                    && let Some(recovered_code) =
                        [run.diagnostic_label.as_deref(), binding_label.as_deref()]
                            .into_iter()
                            .flatten()
                            .find_map(store::retry::diagnostic_label_error_code)
                {
                    failure = Some(recovered_code);
                }
                recovered_diagnostic_label = run.diagnostic_label.clone().or(binding_label);
            }
            let runtime = states::Entity::find_by_id(id)
                .one(&self.store.connection)
                .await?
                .ok_or(Error::Schema)?;
            let retry = storage::retry_queue(&runtime)?.into_iter().collect();
            let files = publications::settle(
                &self.store,
                self.ingest.jobs(),
                &job,
                &retry,
                run.window_id.is_none(),
            )
            .await?;
            // A local exclusion already has a target row. Provider omissions do not.
            let provider_skips = skipped
                .checked_sub(files.excluded_targets)
                .ok_or(Error::Schema)?;
            let discovered = job
                .targets
                .saturating_sub(1)
                .checked_add(provider_skips)
                .ok_or(Error::Capacity)?;
            RunOutcome {
                state,
                discovered,
                skipped,
                skip_counts: job.skip_counts.clone(),
                published,
                files,
                diagnostic_label: recovered_diagnostic_label.or_else(|| {
                    job.failure
                        .as_ref()
                        .map(|f| crate::error::publication_label(&f.kind).to_owned())
                }),
                error: if state == "paused" { None } else { failure },
                retry_after_ms,
                paused_credential_revision: job
                    .failure
                    .as_ref()
                    .filter(|_| run.execution_node_id != self.store.node_id)
                    .and_then(super::subscription_pull::failed_credential_revision),
            }
        };
        let wait_started = Instant::now();
        let _gate = self.store.subscription_gate.lock().await;
        if settlement_started.is_some() {
            tracing::info!(target:"trove::management", subscription_id=%id, job_id=%run.command_id,
                phase=TaskPhase::Publish as i32, stage_state="queued",
                duration_ms=wait_started.elapsed().as_millis() as u64, "subscription settlement gate wait");
        }
        let current = current_subscription(library, id).await?;
        if outcome.state == "paused"
            && run.dry_request.is_none()
            && let Ok(JobRecord::Full(latest)) = self
                .ingest
                .jobs()
                .query(&store::job_key(&run.command_id)?)
                .await
            && !latest.paused_by_user
        {
            drop(_gate);
            self.admission
                .lock()
                .expect("management admission")
                .executions
                .remove(&run.command_id);
            if let Some(mut guard) = account_guard {
                guard.suppress_wake();
                guard.release();
            }
            self.wake_subscription_scheduler();
            return Ok(CheckOutcome::Pending);
        }
        let stage = match outcome.state {
            "failed" => TaskPhase::Failed,
            "cancelled" => TaskPhase::Cancelled,
            "paused" => TaskPhase::Paused,
            _ => TaskPhase::Done,
        };
        if let Err(error) = self
            .store
            .finish_subscription(current.as_ref(), &run, outcome, self.store.now_ms())
            .await
        {
            if error.is_fenced() {
                if let Some(guard) = account_guard.as_mut() {
                    guard.suppress_wake();
                }
                return Ok(CheckOutcome::Pending);
            }
            return Err(error);
        }
        drop(_gate);
        if let Some(started) = settlement_started {
            let state = match stage {
                TaskPhase::Done => "completed",
                TaskPhase::Cancelled => "cancelled",
                TaskPhase::Paused => "paused",
                _ => "failed",
            };
            tracing::info!(target:"trove::management", subscription_id=%id, job_id=%run.command_id,
                phase=TaskPhase::Cleanup as i32, stage_state=state,
                duration_ms=started.elapsed().as_millis() as u64, "subscription settlement");
        }
        if run.dry_request.is_none()
            && run.execution_node_id == self.store.node_id
            && stage != TaskPhase::Done
        {
            self.reclaim_settled_subscription_stages(&run.command_id)
                .await;
        }
        // Only a committed settlement (including a durable credential pause)
        // clears this attempt. Reclamation errors have their own retained fault.
        self.failures
            .lock()
            .expect("management failure")
            .pending_subscriptions
            .remove(&run.command_id);
        self.admission
            .lock()
            .expect("management admission")
            .executions
            .remove(&run.command_id);
        let _ = self.take_adopted_claim(&run.command_id);
        self.store.unregister_adopted_command(&run.command_id);
        if let Some(mut guard) = account_guard {
            guard.suppress_wake();
            guard.release();
        }
        tracing::info!(target:"trove::management",subscription_id=%id,provider_id=%provider_id,job_id=%run.command_id,phase=stage as i32,"subscription finished");
        Ok(CheckOutcome::Settled)
    }
}

fn recovering_withdrawal(run: &runs::Model, job: &JobSnapshot) -> bool {
    matches!(job.state, JobState::Pending | JobState::Cancelled)
        && never_claimed(job)
        && saved_projection_error(run).is_some()
}

fn never_claimed(job: &JobSnapshot) -> bool {
    job.attempt == 0
        && job.targets == 0
        && job.worker_id.is_none()
        && job.lease_until_ms.is_none()
        && !job.paused_by_user
}

fn should_run_local_job(
    run: &runs::Model,
    job: &JobSnapshot,
    local_node_id: &str,
    allow_failed_retry: bool,
) -> bool {
    run.execution_node_id == local_node_id
        && run.state != "projecting"
        && !job.paused_by_user
        && (matches!(
            job.state,
            JobState::Pending | JobState::Paused | JobState::Running
        ) || (allow_failed_retry && job.state == JobState::Failed && run.state == "retrying"))
}

fn saved_projection_error(run: &runs::Model) -> Option<connectrpc::ErrorCode> {
    run.error
        .filter(|_| run.state == "projecting")
        .and_then(|code| connectrpc::ErrorCode::from_grpc_code(code as u32))
}

fn failed_run_code(
    job: &JobSnapshot,
    run: &runs::Model,
    observed: Option<connectrpc::ErrorCode>,
) -> connectrpc::ErrorCode {
    use connectrpc::ErrorCode;
    if job
        .failure
        .as_ref()
        .is_some_and(|f| f.kind == FailureKind::Authentication)
    {
        return ErrorCode::Unauthenticated;
    }
    // The worker may be gone when a projection is retried after restart.
    let saved = saved_projection_error(run);
    observed
        .or(saved)
        .or_else(|| {
            job.failure
                .as_ref()
                .and_then(super::subscription_pull::target_failure_code)
        })
        .unwrap_or_else(|| match job.failure.as_ref().map(|failure| &failure.kind) {
            Some(FailureKind::Route) => ErrorCode::Unavailable,
            Some(FailureKind::Capacity) => ErrorCode::ResourceExhausted,
            _ => ErrorCode::Unknown,
        })
}

pub(super) fn subscription_error_code(error: &Error) -> connectrpc::ErrorCode {
    if matches!(error, Error::CredentialUnavailable(_)) {
        connectrpc::ErrorCode::Unauthenticated
    } else {
        error.code()
    }
}

fn failure_outcome(code: connectrpc::ErrorCode, label: String) -> RunOutcome {
    RunOutcome {
        state: if code == connectrpc::ErrorCode::Canceled {
            "cancelled"
        } else {
            "failed"
        },
        discovered: 0,
        skipped: 0,
        skip_counts: Default::default(),
        published: 0,
        files: Default::default(),
        error: Some(code),
        diagnostic_label: Some(label),
        retry_after_ms: 0,
        paused_credential_revision: None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::w2s_contracts::{TestHost, base_draft};
    use connectrpc::{ConnectError, ErrorCode};

    async fn stage_failed_projection(
        m: &Management,
        target: &str,
        primary: ConnectError,
        wait: Option<&str>,
    ) -> (SubscriptionKey, String, SubscriptionItem) {
        use weft_ingest::{Error as IngestError, JobFailure};

        let now = m.store.now_ms();
        let draft = base_draft(&m.store.node_id, "fixture", target, None);
        let entry = m
            .ensure_subscription(EnsureSubscriptionRequest {
                workspace_id: "space".into(),
                command_id: uuid::Uuid::now_v7().to_string(),
                draft_json: serde_json::to_vec(&draft).unwrap(),
                ..Default::default()
            })
            .await
            .unwrap();
        let key = entry.key.into_option().unwrap();
        let item = m
            .store
            .library("space")
            .unwrap()
            .catalog()
            .subscription(key.item_id.clone())
            .await
            .unwrap();
        let run = m
            .store
            .admit_subscription("space", &item, "v1", None, None, now)
            .await
            .unwrap()
            .unwrap();
        let jobs = m.ingest.jobs();
        let claim = jobs
            .claim(
                &store::job_key(&run.command_id).unwrap(),
                &m.store.node_id,
                "worker",
                60_000,
            )
            .await
            .unwrap();
        jobs.fail(
            &claim,
            JobFailure {
                kind: FailureKind::Provider,
                operation: "discover".into(),
                detail: "fixture".into(),
            },
        )
        .await
        .unwrap();

        let rpc = |mut error: ConnectError, seconds: Option<&str>| {
            if let Some(seconds) = seconds {
                error
                    .trailers_mut()
                    .insert("retry-after", seconds.parse().unwrap());
            }
            Arc::new(IngestError::Provider(weft_plugin_host::Error::Rpc(
                Arc::new(error),
            )))
        };
        let cause = Error::Ingest(IngestError::Cleanup {
            cause: rpc(primary, wait),
            cleanup: rpc(ConnectError::unavailable("cleanup"), Some("3600")),
        });
        let job = JobCompletion {
            log: operations::JobLog {
                job_id: run.command_id.clone(),
                subscription_id: Some(key.item_id.clone()),
                provider_id: "fixture".into(),
                diagnostics: Some(m.diagnostics.clone()),
            },
            store: m.store.clone(),
            previous_attempt: 0,
        };
        let (failure, label) = Failure::record_for(cause, "subscription_execution", Some(&job.log));
        job.persist(&label, &failure).await.unwrap();
        record_projection_error(
            &m.store,
            &run.command_id,
            failure.cause.code().grpc_code() as i32,
            "connect/internal",
        )
        .await
        .unwrap();
        (key, run.command_id, item)
    }

    #[tokio::test]
    async fn schedule_retry_projection_reopens_with_only_the_primary_wait() {
        let now = 1_700_000_000_000;
        let host = TestHost::open_with_time(tempfile::tempdir_in("/tmp").unwrap(), Some(now)).await;
        let m = &host.management;
        let mut cases = Vec::new();
        for (target, wait) in [("creator/primary", Some("900")), ("creator/cleanup", None)] {
            let (key, command, _) = stage_failed_projection(
                m,
                target,
                ConnectError::unavailable("retry-after: 9999"),
                wait,
            )
            .await;
            let expected = if wait.is_some() {
                "plugin.rpc/unavailable/retry_after_900"
            } else {
                "plugin.rpc/unavailable"
            };
            assert_eq!(
                m.store.job_diagnostic(&command).await.unwrap().as_deref(),
                Some(expected)
            );
            cases.push((key, command, expected, wait));
        }

        let settled = now + 10_000;
        let host = TestHost::open_with_time(host.close().await, Some(settled)).await;
        for (key, command, expected, wait) in cases {
            let m = &host.management;
            m.check_subscription_for_test("space", &key.item_id)
                .await
                .unwrap();
            let run = runs::Entity::find_by_id(command)
                .one(&m.store.connection)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(run.state, "failed");
            assert_eq!(run.error, Some(ErrorCode::Unavailable.grpc_code() as i32));
            assert_eq!(run.diagnostic_label.as_deref(), Some(expected));
            assert_eq!(run.finished_at_ms, Some(settled));
            let runtime = m.get_subscription(key).await.unwrap().runtime;
            assert!(runtime.active_command_id.is_none());
            let delay = runtime.next_check_at_ms.unwrap() - settled;
            if wait.is_some() {
                assert_eq!(delay, 900_000);
            } else {
                assert!((2_000..=3_000).contains(&delay));
            }
        }
        host.close().await;
    }

    #[tokio::test]
    async fn schedule_retry_cancelled_projection_keeps_only_the_original_provider_hold() {
        let now = 1_700_000_000_000;
        let host = TestHost::open_with_time(tempfile::tempdir_in("/tmp").unwrap(), Some(now)).await;
        let m = &host.management;
        m.diagnostics.register(
            "fixture",
            vec![trove_core::library::views::ProviderDiagnosticRule {
                code: "resource_exhausted".into(),
                message_exact: None,
                message_prefix: Some("Rate ".into()),
                label: "plugin.rpc/resource_exhausted/fixture.http_429".into(),
                http_status: None,
            }],
        );
        let plain = stage_failed_projection(
            m,
            "creator/cancel",
            ConnectError::unavailable("fixture"),
            Some("7200"),
        )
        .await;
        let limited = stage_failed_projection(
            m,
            "creator/limited",
            ConnectError::resource_exhausted("Rate retry_after=5400"),
            Some("7200"),
        )
        .await;

        let settled = now + 10_000;
        let host = TestHost::open_with_time(host.close().await, Some(settled)).await;
        let m = &host.management;
        for ((key, command, item), hold) in [(plain, None), (limited, Some(5_400_000))] {
            let label = m.store.job_diagnostic(&command).await.unwrap().unwrap();
            assert_eq!(store::retry::provider_wait_ms(&label), Some(7_200_000));
            assert_eq!(m.cancel(&command).await.unwrap().state, "cancelled");
            m.check_subscription_for_test("space", &key.item_id)
                .await
                .unwrap();
            let run = runs::Entity::find_by_id(&command)
                .one(&m.store.connection)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(run.state, "cancelled");
            assert_eq!(run.error, Some(ErrorCode::Canceled.grpc_code() as i32));
            assert_eq!(
                run.diagnostic_label
                    .as_deref()
                    .and_then(store::retry::provider_wait_ms),
                hold
            );
            let runtime = m.get_subscription(key).await.unwrap().runtime;
            assert!(runtime.active_command_id.is_none());
            let due = settled + 3_600_000;
            assert_eq!(runtime.next_check_at_ms, Some(due));
            if hold.is_some() {
                assert!(
                    m.store
                        .admit_subscription("space", &item, "v1", None, None, due)
                        .await
                        .unwrap()
                        .is_none()
                );
            }
            let next = m
                .store
                .admit_subscription(
                    "space",
                    &item,
                    "v1",
                    None,
                    None,
                    hold.map_or(due, |wait| settled + wait),
                )
                .await
                .unwrap()
                .unwrap();
            assert_ne!(next.command_id, command);
        }
        host.close().await;
    }

    #[test]
    fn credential_pause_requires_a_v7_timestamp_and_respects_the_interval_floor() {
        let pause = Some("00000000-04d2-7000-8000-000000000000");
        assert_eq!(denied_retry_at_ms(pause, 1), Some(301_234));
        assert_eq!(denied_retry_at_ms(pause, 3600), Some(3_601_234));
        for missing in [
            None,
            Some("invalid"),
            Some("00000000-04d2-1000-8000-000000000000"),
            Some("00000000-04d2-7000-0000-000000000000"),
        ] {
            assert_eq!(denied_retry_at_ms(missing, 1), None);
        }
    }

    #[test]
    fn releases_replaced_commands_and_keeps_unseen_rows_until_a_complete_scan() {
        let blocked = || {
            Activity::InvalidEnvelope(BlockedCommand {
                command_id: "first".into(),
                pending_status: None,
                body_conflict_epoch: None,
            })
        };
        let conflict_blocked = Activity::InvalidEnvelope(BlockedCommand {
            command_id: "first".into(),
            pending_status: None,
            body_conflict_epoch: Some(1),
        });
        let mut active = BTreeMap::from([
            ("same".into(), blocked()),
            ("conflict".into(), conflict_blocked),
            ("replaced".into(), blocked()),
            ("cleared".into(), blocked()),
            ("unseen".into(), blocked()),
            ("worker".into(), Activity::Checking),
        ]);
        let due = BTreeMap::from([
            ("same".into(), Some("first".into())),
            ("conflict".into(), Some("first".into())),
            ("replaced".into(), Some("second".into())),
            ("cleared".into(), None),
        ]);
        release_replaced_commands(&mut active, &due, false, 1);
        assert_eq!(
            active.keys().map(String::as_str).collect::<Vec<_>>(),
            ["conflict", "same", "unseen", "worker"]
        );
        // Advancing body_conflict_resolution_epoch evicts only body-conflict parked runs.
        release_replaced_commands(&mut active, &due, false, 2);
        assert_eq!(
            active.keys().map(String::as_str).collect::<Vec<_>>(),
            ["same", "unseen", "worker"]
        );
        release_replaced_commands(&mut active, &due, true, 2);
        assert_eq!(
            active.keys().map(String::as_str).collect::<Vec<_>>(),
            ["same", "worker"]
        );
    }

    #[test]
    fn schedule_order_prioritizes_active_then_earliest_due_then_paused() {
        let mut rows = [
            DueRow {
                item_id: "paused-b".into(),
                active_command_id: Some("cmd-1".into()),
                active_run_state: Some("failed".into()),
                next_check_at_ms: None,
                paused_reason: Some("credentials".into()),
            },
            DueRow {
                item_id: "due-late".into(),
                active_command_id: None,
                active_run_state: None,
                next_check_at_ms: Some(200),
                paused_reason: None,
            },
            DueRow {
                item_id: "retry-wait-mid".into(),
                active_command_id: Some("cmd-0".into()),
                active_run_state: Some("retry_wait".into()),
                next_check_at_ms: Some(150),
                paused_reason: None,
            },
            DueRow {
                item_id: "due-tie-b".into(),
                active_command_id: None,
                active_run_state: None,
                next_check_at_ms: Some(100),
                paused_reason: None,
            },
            DueRow {
                item_id: "due-tie-a".into(),
                active_command_id: None,
                active_run_state: None,
                next_check_at_ms: Some(100),
                paused_reason: None,
            },
            DueRow {
                item_id: "active-2".into(),
                active_command_id: Some("cmd-2".into()),
                active_run_state: Some("running".into()),
                next_check_at_ms: Some(300),
                paused_reason: None,
            },
            DueRow {
                item_id: "active-1".into(),
                active_command_id: Some("cmd-1".into()),
                active_run_state: Some("running".into()),
                next_check_at_ms: Some(400),
                paused_reason: None,
            },
        ];
        rows.sort_by(|a, b| schedule_order_key(a).cmp(&schedule_order_key(b)));
        let ordered: Vec<&str> = rows.iter().map(|r| r.item_id.as_str()).collect();
        assert_eq!(
            ordered,
            [
                "active-1",
                "active-2",
                "due-tie-a",
                "due-tie-b",
                "retry-wait-mid",
                "due-late",
                "paused-b",
            ]
        );
    }

    #[test]
    fn projecting_runs_never_reenter_local_job_execution_and_restore_saved_error() {
        let mut run = runs::Model {
            command_id: "cmd-1".into(),
            subscription_item_id: "sub-1".into(),
            execution_node_id: "local-node".into(),
            window_id: None,
            dry_request: None,
            start_selectors: Vec::new(),
            started_at_ms: 1,
            finished_at_ms: None,
            state: "running".into(),
            discovered: 0,
            skipped: 0,
            published: 0,
            failed: 0,
            error: Some(connectrpc::ErrorCode::Unavailable.grpc_code() as i32),
            diagnostic_label: None,
            previous_checkpoint: Vec::new(),
            committed_checkpoint: Vec::new(),
            compact_pending: false,
        };
        let job = JobSnapshot {
            request: weft_ingest::jobs::SubmitJob {
                key: weft_ingest::JobKey {
                    namespace: "trove".into(),
                    command_id: "cmd-1".into(),
                },
                publication_scope: "scope".into(),
                target_node: "local-node".into(),
                plugin_id: "fixture".into(),
                artifact: "v1".into(),
                space: weft_storage::items::ItemSpaceKey {
                    app_id: "trove".into(),
                    workspace_id: "ws".into(),
                },
                parent_item_id: None,
                source: "src".into(),
                expected_root: None,
                incremental: None,
                name: "sub".into(),
                max_file_bytes: 1024,
            },
            request_digest: "digest".into(),
            state: JobState::Paused,
            paused_by_user: false,
            attempt: 1,
            worker_id: None,
            lease_until_ms: None,
            revision: 1,
            root_target: None,
            candidate_checkpoint: None,
            confirmed_skips: 0,
            skip_counts: Default::default(),
            targets: 0,
            placements: 0,
            published_files: 0,
            published_bytes: 0,
            failure: None,
        };

        assert!(should_run_local_job(&run, &job, "local-node", true));
        assert_eq!(saved_projection_error(&run), None);

        run.diagnostic_label = Some("plugin.rpc/unavailable/retry_after_900".into());
        run.state = "retrying".into();
        let mut failed_job = job.clone();
        failed_job.state = JobState::Failed;
        assert!(should_run_local_job(&run, &failed_job, "local-node", true));
        assert!(
            !should_run_local_job(&run, &failed_job, "local-node", false),
            "post-crash failed retry must not re-dispatch when allow_failed_retry is false"
        );
        assert_eq!(saved_projection_error(&run), None);
        run.state = "projecting".into();
        assert!(
            !should_run_local_job(&run, &job, "local-node", true),
            "projecting runs must not re-enter local start_file execution"
        );
        assert_eq!(
            saved_projection_error(&run),
            Some(connectrpc::ErrorCode::Unavailable)
        );
        let mut empty = job;
        empty.state = JobState::Pending;
        assert!(!recovering_withdrawal(&run, &empty));
        empty.attempt = 0;
        run.error = Some(connectrpc::ErrorCode::DataLoss.grpc_code() as i32);
        assert!(recovering_withdrawal(&run, &empty));
        empty.state = JobState::Cancelled;
        assert!(recovering_withdrawal(&run, &empty));
        assert_eq!(
            saved_projection_error(&run),
            Some(connectrpc::ErrorCode::DataLoss)
        );
        run.state = "running".into();
        assert!(!recovering_withdrawal(&run, &empty));
    }

    #[test]
    fn complementary_slots_require_the_same_live_generation_in_either_order() {
        let process = PairProcess::new("builtin", "fixture", "v1");
        for (first, second) in [
            (RunKind::Ordinary, RunKind::History),
            (RunKind::History, RunKind::Ordinary),
        ] {
            let mut slot = SubscriptionAccountSlot::default();
            assert!(slot.acquire("one", first, Some(&process)));
            for different in [
                PairProcess::new("builtin", "fixture", "v2"),
                PairProcess::new("other", "fixture", "v1"),
                PairProcess::new("builtin", "other", "v1"),
            ] {
                assert!(!slot.acquire("two", second, Some(&different)));
                assert!(slot.waiters);
            }
            assert!(!slot.acquire("two", second, None));
            assert!(!slot.acquire("one", second, Some(&process)));
            assert!(slot.acquire("two", second, Some(&process)));
            assert_eq!(slot.owners.len(), 2);
        }
    }

    #[tokio::test]
    async fn account_run_guard_wakes_scheduler_immediately_when_a_waiter_was_deferred() {
        let slots = Arc::new(Mutex::new(BTreeMap::new()));
        let schedule_changed = Arc::new(tokio::sync::Notify::new());
        let notified = schedule_changed.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();

        let guard = {
            let mut map = slots.lock().unwrap();
            map.insert(
                "acct-1".into(),
                SubscriptionAccountSlot {
                    owners: BTreeMap::from([("sub-1".to_owned(), (RunKind::Ordinary, None))]),
                    waiters: false,
                },
            );
            AccountRunGuard {
                account_id: "acct-1".into(),
                subscription_item_id: "sub-1".into(),
                kind: RunKind::Ordinary,
                slots: slots.clone(),
                schedule_changed: schedule_changed.clone(),
                wake_on_drop: true,
                released: false,
            }
        };

        // Simulate a deferred peer hitting the occupied slot.
        {
            let mut map = slots.lock().unwrap();
            map.get_mut("acct-1").unwrap().waiters = true;
        }
        drop(guard);

        assert!(slots.lock().unwrap().is_empty());
        tokio::time::timeout(Duration::from_millis(50), notified)
            .await
            .expect("dropping guard with waiters must notify schedule_changed immediately");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 3)]
    async fn p1_7_epoch_cancel_aborts_settlement_projection_backoff_and_retains_timed_out_loop_handles()
     {
        use trove_core::library::{ItemFile, ItemMutation, ItemRef};
        use weft_ingest::jobs::{DiscoveryPage, SourceTarget, publish_job_target};

        // Part A: Epoch cancellation aborts settlement `drain_with_retry` backoff immediately
        // while process-lifetime `m.stop` remains uncancelled!
        let now = 1_700_000_000_000;
        let host = TestHost::open_with_time(tempfile::tempdir_in("/tmp").unwrap(), Some(now)).await;
        let m = &host.management;
        let draft = base_draft(&m.store.node_id, "fixture", "creator/backoff", None);
        let entry = m
            .ensure_subscription(EnsureSubscriptionRequest {
                workspace_id: "space".into(),
                command_id: uuid::Uuid::now_v7().to_string(),
                draft_json: serde_json::to_vec(&draft).unwrap(),
                ..Default::default()
            })
            .await
            .unwrap();
        let key = entry.key.into_option().unwrap();
        let library = m.store.library("space").unwrap();
        let item = library
            .catalog()
            .subscription(key.item_id.clone())
            .await
            .unwrap();
        let run = m
            .store
            .admit_subscription("space", &item, "v1", None, None, now)
            .await
            .unwrap()
            .unwrap();

        // Publish one target file and complete the ingest job, then tombstone the File item
        // so settlement projection hits a transient retryable error (`publication requires a
        // live File item`), entering `drain_with_retry`'s 200ms..2000ms (~7s total) backoff.
        let jobs = m.ingest.jobs();
        let job_key = store::job_key(&run.command_id).unwrap();
        let claim = jobs
            .claim(&job_key, &m.store.node_id, "worker", 60_000)
            .await
            .unwrap();
        let root_target = jobs
            .record_root(
                &claim,
                SourceTarget {
                    id: "creator/backoff".into(),
                    name: "creator".into(),
                    version: "v1".into(),
                    size: None,
                    directory: true,
                    public_metadata: Vec::new(),
                },
            )
            .await
            .unwrap();
        jobs.pin_publication(&claim, &root_target.key)
            .await
            .unwrap();
        jobs.prepare(&claim, &root_target.key, None).await.unwrap();
        publish_job_target(&m.platform, &claim, &root_target.key)
            .await
            .unwrap();
        let meta = serde_json::to_vec(&serde_json::json!({
            "work": {
                "external_id": { "namespace": "fixture", "value": "work-backoff-1" },
                "title": "Backoff Work"
            },
            "media": {
                "external_id": { "namespace": "fixture", "value": "media-backoff-1" },
                "name": "a.bin",
                "kind": "image",
                "mime": "application/octet-stream"
            }
        }))
        .unwrap();
        let targets = [SourceTarget {
            id: "child-1".into(),
            name: "a.bin".into(),
            version: "v1".into(),
            size: Some(4),
            directory: false,
            public_metadata: meta,
        }];
        let child = jobs
            .record_page(
                &claim,
                &root_target.key,
                &[],
                DiscoveryPage {
                    targets: &targets,
                    ..Default::default()
                },
            )
            .await
            .unwrap()
            .into_iter()
            .next()
            .unwrap();
        let file = ItemFile {
            hash: blake3::hash(b"data").to_hex().to_string(),
            size: 4,
            media_type: "application/octet-stream".into(),
        };
        let stage = format!("{}.part", uuid::Uuid::now_v7());
        jobs.pin_publication(&claim, &child.key).await.unwrap();
        jobs.start_staging(&claim, &child.key, &stage)
            .await
            .unwrap();
        jobs.progress(&claim, &child.key, &stage, file.size)
            .await
            .unwrap();
        jobs.prepare(&claim, &child.key, Some(file.clone()))
            .await
            .unwrap();
        jobs.sealed(&claim, &child.key, &file.hash, file.size)
            .await
            .unwrap();
        let published = publish_job_target(&m.platform, &claim, &child.key)
            .await
            .unwrap();
        let published_file_id = published.object.item_id.clone();
        library
            .apply(
                format!("test:tombstone-file:{}", uuid::Uuid::now_v7()),
                None,
                vec![ItemMutation::Delete {
                    item: ItemRef::Id(published_file_id),
                }],
            )
            .await
            .unwrap();
        jobs.complete(&claim).await.unwrap();

        // Prepare settlement execution under a dedicated `epoch_stop` child token.
        let epoch_stop = m.stop.child_token();
        let mut probes = history::Probes::default();
        let mut turns = history::Turns::default();
        let mut scan = AdmissionScan::new(&mut probes, &mut turns);
        let prepared = m
            .prepare_subscription_check(
                "space",
                &library,
                &key.item_id,
                false,
                &mut scan,
                None,
                &epoch_stop,
            )
            .await
            .unwrap()
            .expect("settling run must prepare");

        let cancel_handle = epoch_stop.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(60)).await;
            cancel_handle.cancel();
        });

        let started = tokio::time::Instant::now();
        let outcome = m
            .execute_subscription_check(&library, prepared, &epoch_stop)
            .await
            .unwrap();
        let elapsed = started.elapsed();

        assert!(
            matches!(outcome, CheckOutcome::Pending),
            "epoch-cancelled settlement backoff must yield CheckOutcome::Pending"
        );
        assert!(
            !m.stop.is_cancelled(),
            "process-lifetime m.stop must remain uncancelled during epoch cancellation"
        );
        assert!(
            elapsed < Duration::from_secs(1),
            "epoch cancellation must abort settlement backoff immediately (took {elapsed:?}, full retry is ~7s)"
        );

        // Part B: Timed-out loop handles in `stop_active_loops` are retained in
        // `active_loops.draining` and joined on subsequent lifecycle drain (`demote_owner`).
        let (finish_slow, slow_loop) =
            Owned::channel(weft_core::CancellationToken::new(), completion_lost);
        m.active_loops
            .lock()
            .expect("management active loops")
            .maintenance = Some(slow_loop);

        let all_joined = m
            .stop_active_loops(Some(
                tokio::time::Instant::now() + Duration::from_millis(30),
            ))
            .await;
        assert!(
            !all_joined,
            "stop_active_loops with short deadline must report timeout while slow loop runs"
        );
        assert_eq!(
            m.active_loops
                .lock()
                .expect("management active loops")
                .draining
                .len(),
            1,
            "timed-out loop handle must be retained in active_loops.draining"
        );

        let mgmt_demote = m.clone();
        let mut demote_task = tokio::spawn(async move { mgmt_demote.demote_owner().await });
        assert!(
            tokio::time::timeout(Duration::from_millis(80), &mut demote_task)
                .await
                .is_err(),
            "subsequent demote_owner must block until retained timed-out loop finishes"
        );

        finish_slow.finish(Ok(()));
        tokio::time::timeout(Duration::from_secs(5), demote_task)
            .await
            .expect("demote_owner finishes once retained loop completes")
            .unwrap()
            .unwrap();
        assert!(
            m.active_loops
                .lock()
                .expect("management active loops")
                .draining
                .is_empty(),
            "draining loop list must be empty after lifecycle drain joins retained handles"
        );

        let _ = host.close().await;
    }
}
