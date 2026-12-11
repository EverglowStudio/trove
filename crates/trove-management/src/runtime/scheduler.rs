//! The publishing node owns each occurrence through projection, history and compaction.
pub(crate) mod publications;
use super::*;
use crate::store::{
    entities::{subscription_run as runs, subscription_runtime as states},
    subscriptions::{self as storage, RunOutcome},
};
use publications::Publications;
use sea_orm::{ColumnTrait, EntityTrait, QueryFilter, QueryOrder, QuerySelect, sea_query::Expr};
use std::{
    collections::{BTreeMap, btree_map::Entry},
    time::{SystemTime, UNIX_EPOCH},
};
use tokio::task::JoinSet;
use tracing::instrument::WithSubscriber;
use weft_ingest::jobs::{FailureKind, JobSnapshot};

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

fn release_replaced_commands(
    active: &mut BTreeMap<String, Activity>,
    due: &BTreeMap<String, Option<String>>,
    scan_complete: bool,
) {
    active.retain(|id, activity| match activity {
        Activity::Checking => true,
        Activity::InvalidEnvelope(blocked) => match due.get(id) {
            Some(current) => current.as_ref() == Some(&blocked.command_id),
            None => !scan_complete, // An incomplete scan cannot evict an unseen command.
        },
    });
}

struct BlockedCommand {
    command_id: String,
    pending_status: Option<(i32, String)>,
}

impl BlockedCommand {
    async fn record_pending_status(&mut self, store: &ManagementStore) {
        if let Some((code, label)) = self.pending_status.as_ref() {
            match record_projection_error(store, &self.command_id, *code, label).await {
                Ok(()) => self.pending_status = None,
                Err(error) => {
                    Failure::record(error, "record_projection_error");
                }
            }
        }
    }
}

async fn record_projection_error(
    store: &ManagementStore,
    command: &str,
    code: i32,
    label: &str,
) -> Result<()> {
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
        .exec(&store.connection)
        .await?;
    store.inventory_wake.notify_waiters();
    Ok(())
}

#[derive(Debug)]
pub(super) enum ProjectionFailure {
    InvalidEnvelope(Error),
    Retry(Error),
}

impl ProjectionFailure {
    pub(super) fn into_error(self) -> Error {
        match self {
            Self::InvalidEnvelope(error) | Self::Retry(error) => error,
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
        let mut slot = self.scheduler.lock().expect("subscription scheduler");
        if slot.is_some() || self.stop.is_cancelled() {
            return;
        }
        let workspace = workspace_id.to_owned();
        let manager = Arc::downgrade(self);
        let stop = self.stop.clone();
        let store = self.store.clone();
        let task = owned(
            async move {
                let mut pending = JoinSet::new();
                let mut active = BTreeMap::new();
                let mut catalog_version = None;
                let mut timer = tokio::time::interval(Duration::from_secs(2));
                timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                loop {
                    tokio::select! { biased;
                        _=stop.cancelled()=>break,
                        Some(joined)=pending.join_next(),if !pending.is_empty()=>{
                            let (id,result) = joined.map_err(Error::from)?;
                            match result {
                                Ok(Some(command)) => { active.insert(id, Activity::InvalidEnvelope(command)); }
                                Ok(None) => { active.remove(&id); }
                                Err(error) => {
                                    active.remove(&id);
                                    Failure::record(error, "check_subscription");
                                }
                            }
                            continue;
                        }
                        _=timer.tick()=>{},
                        _=store.schedule_changed.notified()=>{},
                    }
                    let Some(manager) = manager.upgrade() else {
                        break;
                    };
                    // Work outside completion observers: a compactor waits for the complete worker.
                    if let Err(error) = manager.compact_subscriptions().await {
                        Failure::record(error, "compact_subscription");
                    }
                    let Ok(library) = store.library(&workspace) else {
                        continue;
                    };
                    let mut due = BTreeMap::new();
                    let refreshed = async {
                        if catalog_version.is_none() {
                            library
                                .catalog()
                                .initialize()
                                .await
                                .map_err(super::subscriptions::catalog_error)?;
                        }
                        let version = library
                            .state()
                            .await
                            .map_err(super::subscriptions::catalog_error)?
                            .applied_version;
                        if catalog_version.as_ref() != Some(&version) {
                            let mut after = String::new();
                            loop {
                                let page = library
                                    .catalog()
                                    .subscriptions(after, store::MAX_PAGE)
                                    .await
                                    .map_err(super::subscriptions::catalog_error)?;
                                for entry in page.entries {
                                    let _gate = store.subscription_gate.lock().await;
                                    let item = library
                                        .catalog()
                                        .subscription(entry.item.id)
                                        .await
                                        .map_err(super::subscriptions::catalog_error)?;
                                    store
                                        .observe_subscription(&workspace, &item, store.now_ms())
                                        .await?;
                                }
                                if !page.has_more {
                                    break;
                                }
                                after = page.through;
                            }
                            catalog_version = Some(version);
                        }
                        let mut after = String::new();
                        loop {
                            use sea_orm::Condition;
                            let page = states::Entity::find()
                                .select_only()
                                .column(states::Column::SubscriptionItemId)
                                .column(states::Column::ActiveCommandId)
                                .filter(states::Column::WorkspaceId.eq(&workspace))
                                .filter(states::Column::SubscriptionItemId.gt(&after))
                                .filter(
                                    Condition::any()
                                        .add(states::Column::NextCheckAtMs.lte(store.now_ms()))
                                        .add(states::Column::ActiveCommandId.is_not_null())
                                        .add(states::Column::PausedReason.is_not_null()),
                                )
                                .order_by_asc(states::Column::SubscriptionItemId)
                                .limit(u64::from(store::MAX_PAGE))
                                .into_tuple::<(String, Option<String>)>()
                                .all(&store.connection)
                                .await?;
                            let Some(last) = page.last() else {
                                break;
                            };
                            after = last.0.clone();
                            due.extend(page);
                        }
                        Ok::<_, Error>(())
                    }
                    .await;
                    release_replaced_commands(&mut active, &due, refreshed.is_ok());
                    if let Err(error) = refreshed {
                        Failure::record(error, "load_subscription_schedule");
                    }
                    for id in due.into_keys() {
                        match active.entry(id.clone()) {
                            Entry::Occupied(mut entry) => {
                                if let Activity::InvalidEnvelope(blocked) = entry.get_mut() {
                                    blocked.record_pending_status(&store).await;
                                }
                            }
                            Entry::Vacant(entry) => {
                                entry.insert(Activity::Checking);
                                let workspace = workspace.clone();
                                let manager = manager.clone();
                                let dispatch = manager.dispatch();
                                pending.spawn(
                                    async move {
                                        let result =
                                            manager.check_subscription(&workspace, &id).await;
                                        (id, result)
                                    }
                                    .with_subscriber(dispatch),
                                );
                            }
                        }
                    }
                }
                while let Some(joined) = pending.join_next().await {
                    let (_, result) = joined.map_err(Error::from)?;
                    if let Err(error) = result
                        && !matches!(error, Error::Closed)
                    {
                        Failure::record(error, "drain_subscription");
                    }
                }
                Ok(())
            },
            "subscription_scheduler",
            &self.logging,
            self.first_failure.clone(),
        );
        *slot = Some((workspace_id.to_owned(), task));
    }

    async fn compact_subscriptions(&self) -> Result<()> {
        let pending = runs::Entity::find()
            .select_only()
            .column(runs::Column::CommandId)
            .filter(runs::Column::CompactPending.eq(true))
            .order_by_asc(runs::Column::CommandId)
            .limit(u64::from(store::MAX_PAGE))
            .into_tuple::<String>()
            .all(&self.store.connection)
            .await?;
        for id in pending {
            if let Err(error) = self.ingest.compact_completed(&store::job_key(&id)?).await {
                if self.stop.is_cancelled() {
                    return Ok(());
                }
                Failure::record(error.into(), "compact_subscription");
                continue;
            }
            runs::Entity::update_many()
                .col_expr(runs::Column::CompactPending, Expr::val(false))
                .filter(runs::Column::CommandId.eq(&id))
                .exec(&self.store.connection)
                .await?;
            self.admission
                .lock()
                .expect("management admission")
                .executions
                .remove(&id);
        }
        Ok(())
    }

    async fn reclaim_settled_subscription_stages(&self, command_id: &str) {
        match store::job_key(command_id) {
            Ok(key) => {
                if let Err(error) = self.ingest.reclaim_settled_stages(&key).await
                    && !self.stop.is_cancelled()
                {
                    Failure::record(error.into(), "reclaim_settled_stages");
                }
            }
            Err(error) => {
                Failure::record(error, "reclaim_settled_stages");
            }
        }
    }

    async fn check_credential_pause(
        &self,
        item: &trove_core::library::catalog::SubscriptionItem,
        state: &states::Model,
        now: i64,
    ) -> Result<(bool, Option<String>)> {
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
        if state.active_command_id.is_some() && run.dry_request.is_none() {
            let job = self
                .ingest
                .jobs()
                .query(&store::job_key(&run.command_id)?)
                .await?;
            if matches!(job, JobRecord::Full(ref j) if j.state == JobState::Cancelled || j.paused_by_user)
            {
                return Ok((true, None));
            }
        }
        let config = &item.subscription.config;
        if !config.enabled && !storage::has_pending_preview(state)? {
            return Ok((false, None));
        }
        let failed_revision = state.paused_credential_revision.ok_or(Error::Schema)?;
        let same_binding = storage::selectors(&run)?.account_id == config.account_ref
            && run.execution_node_id == config.execution_node_id;
        if config.execution_node_id == self.store.node_id {
            if let Some(account) = &config.account_ref {
                let current = self.store.credential_state(account).await?;
                if !current.present || (same_binding && current.revision <= failed_revision as u64)
                {
                    return Ok((false, None));
                }
            } else if same_binding {
                return Ok((false, None));
            }
        } else if same_binding {
            // The assignee compares its own private revision during Pull claim.
            return Ok((false, None));
        }
        if same_binding && run.dry_request.is_none() {
            let resumed = self
                .store
                .resume_credential_run(&run, failed_revision, now)
                .await?;
            Ok((resumed, None))
        } else {
            let left = self
                .store
                .leave_credential_pause(&run, failed_revision, now, false)
                .await?;
            let abandoned = (left
                && run.dry_request.is_none()
                && run.execution_node_id == self.store.node_id)
                .then_some(run.command_id);
            Ok((left, abandoned))
        }
    }

    #[cfg(test)]
    pub(crate) async fn check_subscription_for_test(&self, workspace: &str, id: &str) -> Result<()> {
        let _ = self.check_subscription(workspace, id).await?;
        Ok(())
    }

    async fn check_subscription(
        &self,
        workspace: &str,
        id: &str,
    ) -> Result<Option<BlockedCommand>> {
        let library = self.store.library(workspace)?;
        let (reclaim_abandoned, admitted_result) = {
            let _gate = self.store.subscription_gate.lock().await;
            if self.stop.is_cancelled() {
                return Ok(None);
            }
            let item = library
                .catalog()
                .subscription(id.to_owned())
                .await
                .map_err(super::subscriptions::catalog_error)?;
            let now = self.store.now_ms();
            let state = self
                .store
                .observe_subscription(workspace, &item, now)
                .await?;
            let mut reclaim_abandoned = None;
            let mut left_pause = false;
            if state.paused_reason.as_deref() == Some("credentials") {
                let (resumed, abandoned) = self.check_credential_pause(&item, &state, now).await?;
                reclaim_abandoned = abandoned;
                if !resumed {
                    return Ok(None);
                }
                left_pause = true;
            }
            let admitted_result: Result<Option<_>> = async {
                let state = if left_pause {
                    states::Entity::find_by_id(id)
                        .one(&self.store.connection)
                        .await?
                        .ok_or(Error::Schema)?
                } else {
                    state
                };
                if let Some(active) = state.active_command_id {
                    let run = runs::Entity::find_by_id(active)
                        .one(&self.store.connection)
                        .await?
                        .ok_or(Error::Schema)?;
                    return Ok(Some((item, run)));
                }
                if state.next_check_at_ms.is_none_or(|due| due > now) {
                    return Ok(None);
                }
                let Some(plugin) = self
                    .plugins
                    .lock()
                    .await
                    .get(&item.subscription.source_provider)
                    .cloned()
                else {
                    return Ok(None);
                };
                let target_caps = plugin.metadata.subscription_capabilities(
                    item.subscription.kind,
                    &item.subscription.external_id.value,
                );
                let run = self
                    .store
                    .admit_subscription(
                        workspace,
                        &item,
                        &plugin.handle.manifest().artifact,
                        plugin.metadata.view.as_ref(),
                        target_caps,
                        now,
                    )
                    .await?;
                if let Some(run) = run {
                    tracing::info!(target:"trove::management",subscription_id=%id,provider_id=%item.subscription.source_provider,job_id=%run.command_id,phase=TaskPhase::Queued as i32,"subscription admitted");
                    Ok(Some((item, run)))
                } else {
                    Ok(None)
                }
            }
            .await;
            (reclaim_abandoned, admitted_result)
        };
        if let Some(command_id) = reclaim_abandoned {
            self.reclaim_settled_subscription_stages(&command_id).await;
        }
        let Some((item, run)) = admitted_result? else {
            return Ok(None);
        };
        let key = store::job_key(&run.command_id)?;
        let start = storage::selectors(&run)?;
        let outcome = if let Some(request) = storage::preview_request(&run)? {
            match self.preview_subscription(&request, start).await {
                Ok((discovered, skipped)) => RunOutcome {
                    state: "previewed",
                    discovered,
                    skipped,
                    published: 0,
                    files: Default::default(),
                    diagnostic_label: None,
                    error: None,
                    paused_credential_revision: None,
                },
                Err(e) if self.stop.is_cancelled() => return Err(e),
                Err(e) => {
                    let code = subscription_error_code(&e);
                    let job = operations::JobLog {
                        job_id: run.command_id.clone(),
                        subscription_id: Some(id.into()),
                        provider_id: item.subscription.source_provider.clone(),
                        diagnostics: Some(self.diagnostics.clone()),
                    };
                    let (_, label) = Failure::record_for(e, "subscription_preview", Some(&job));
                    failure_outcome(code, label)
                }
            }
        } else {
            let mut record = self.ingest.jobs().query(&key).await?;
            let mut failure = None;
            let binding = self.store.binding(&run.command_id).await?;
            let mut publications =
                Publications::new(&self.store, &self.platform, binding.view.clone());
            if let JobRecord::Full(job) = &record
                && run.execution_node_id == self.store.node_id
                && !job.paused_by_user
                && (matches!(
                    job.state,
                    JobState::Pending | JobState::Paused | JobState::Running
                ) || (job.state == JobState::Failed && run.state == "retrying"))
            {
                if self.stop.is_cancelled() {
                    return Ok(None);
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
                        .drain(&library, self.ingest.jobs(), &job.request)
                        .await;
                }
                let previous = self.ingest.jobs().query_with_transfer(&key).await?;
                let execution = match self
                    .start_file(start, None, Some(binding), Some(previous))
                    .await
                {
                    Ok(execution) => execution,
                    Err(Error::Capacity | Error::NotFound) => return Ok(None),
                    Err(e) if storage_exhausted(&e) => return Ok(None),
                    Err(e) => return Err(e),
                };
                let result = publications
                    .observe(
                        execution.progress(),
                        execution.wait(),
                        &library,
                        self.ingest.jobs(),
                        &job.request,
                    )
                    .await;
                if let Err(e) = result {
                    tracing::warn!(target:"trove::management",subscription_id=%id,provider_id=%item.subscription.source_provider,job_id=%run.command_id,error_id=%e.id,error_code=e.cause.code().grpc_code(),phase=TaskPhase::Failed as i32,"subscription execution failed");
                    failure = Some(subscription_error_code(&e.cause));
                }
                if self.stop.is_cancelled() {
                    return Ok(None);
                }
                record = self.ingest.jobs().query(&key).await?;
            }
            let JobRecord::Full(job) = record else {
                return Err(Error::Schema);
            };
            let skipped = job.confirmed_skips;
            let discovered = job.targets.saturating_sub(1).saturating_add(skipped);
            let published = job.published_files;
            let failure = match job.state {
                JobState::Failed => Some(failed_run_code(&job, &run, failure)),
                JobState::Cancelled => Some(connectrpc::ErrorCode::Canceled),
                JobState::Completed => None,
                _ => failure,
            };
            let retry_pending = job.state == JobState::Failed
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
            if has_pending_projections
                && let Err(projection) = publications
                    .drain(&library, self.ingest.jobs(), &job.request)
                    .await
            {
                // A remote worker may still publish other files. Its next delivery wakes us.
                if !settling {
                    return Ok(None);
                }
                let (error, invalid_envelope) = match projection {
                    ProjectionFailure::InvalidEnvelope(error) => (error, true),
                    ProjectionFailure::Retry(error) => (error, false),
                };
                let projection_code = error.code();
                let code = failure.unwrap_or(projection_code).grpc_code() as i32;
                let status_changed = run.state != "projecting" || run.error != Some(code);
                let mut blocked = invalid_envelope.then(|| BlockedCommand {
                    command_id: run.command_id.clone(),
                    pending_status: None,
                });
                if status_changed {
                    let log = operations::JobLog {
                        job_id: run.command_id.clone(),
                        subscription_id: Some(id.into()),
                        provider_id: item.subscription.source_provider.clone(),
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
                    tracing::warn!(target:"trove::management",subscription_id=%id,provider_id=%item.subscription.source_provider,job_id=%run.command_id,error_id=%event.id,error_code=projection_code.grpc_code(),diagnostic_label=%label,phase=TaskPhase::Publish as i32,"subscription projection awaits retry");
                }
                return Ok(blocked);
            }
            if !settling {
                return Ok(None);
            }
            let state = match job.state {
                JobState::Completed => "completed",
                JobState::Cancelled => "cancelled",
                _ if job.paused_by_user => "paused",
                _ if failure == Some(connectrpc::ErrorCode::Canceled) => "cancelled",
                _ => "failed",
            };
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
            RunOutcome {
                state,
                discovered,
                skipped,
                published,
                files,
                diagnostic_label: job
                    .failure
                    .as_ref()
                    .map(|f| crate::error::publication_label(&f.kind).to_owned()),
                error: if state == "paused" { None } else { failure },
                paused_credential_revision: job
                    .failure
                    .as_ref()
                    .filter(|_| run.execution_node_id != self.store.node_id)
                    .and_then(super::subscription_pull::failed_credential_revision),
            }
        };
        let _gate = self.store.subscription_gate.lock().await;
        let current = library
            .catalog()
            .subscription(id.to_owned())
            .await
            .map_err(super::subscriptions::catalog_error)?;
        let stage = match outcome.state {
            "failed" => TaskPhase::Failed,
            "cancelled" => TaskPhase::Cancelled,
            "paused" => TaskPhase::Paused,
            _ => TaskPhase::Done,
        };
        self.store
            .finish_subscription(&current, &run, outcome, self.store.now_ms())
            .await?;
        drop(_gate);
        if run.dry_request.is_none()
            && run.execution_node_id == self.store.node_id
            && stage != TaskPhase::Done
        {
            self.reclaim_settled_subscription_stages(&run.command_id)
                .await;
        }
        self.admission
            .lock()
            .expect("management admission")
            .executions
            .remove(&run.command_id);
        tracing::info!(target:"trove::management",subscription_id=%id,provider_id=%item.subscription.source_provider,job_id=%run.command_id,phase=stage as i32,"subscription finished");
        self.wake_subscription_scheduler();
        Ok(None)
    }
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
    let saved = run
        .error
        .filter(|_| run.state == "projecting")
        .and_then(|code| ErrorCode::from_grpc_code(code as u32));
    observed
        .or(saved)
        .or_else(|| {
            job.failure
                .as_ref()
                .and_then(super::subscription_pull::target_failure_code)
        })
        .unwrap_or(ErrorCode::Unknown)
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
        published: 0,
        files: Default::default(),
        error: Some(code),
        diagnostic_label: Some(label),
        paused_credential_revision: None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn releases_replaced_commands_and_keeps_unseen_rows_until_a_complete_scan() {
        let blocked = || {
            Activity::InvalidEnvelope(BlockedCommand {
                command_id: "first".into(),
                pending_status: None,
            })
        };
        let mut active = BTreeMap::from([
            ("same".into(), blocked()),
            ("replaced".into(), blocked()),
            ("cleared".into(), blocked()),
            ("unseen".into(), blocked()),
            ("worker".into(), Activity::Checking),
        ]);
        let due = BTreeMap::from([
            ("same".into(), Some("first".into())),
            ("replaced".into(), Some("second".into())),
            ("cleared".into(), None),
        ]);
        release_replaced_commands(&mut active, &due, false);
        assert_eq!(
            active.keys().map(String::as_str).collect::<Vec<_>>(),
            ["same", "unseen", "worker"]
        );
        release_replaced_commands(&mut active, &due, true);
        assert_eq!(
            active.keys().map(String::as_str).collect::<Vec<_>>(),
            ["same", "worker"]
        );
    }
}
