//! The publishing node owns each occurrence through projection, history and compaction.
use super::*;
use crate::store::{
    entities::{subscription_run as runs, subscription_runtime as states},
    subscriptions::{self as storage, RunOutcome},
};
use sea_orm::{ColumnTrait, EntityTrait, QueryFilter, QueryOrder, QuerySelect, sea_query::Expr};
use std::{
    collections::{BTreeMap, BTreeSet, btree_map::Entry},
    time::{SystemTime, UNIX_EPOCH},
};
use tokio::task::JoinSet;
use tracing::instrument::WithSubscriber;
use trove_core::library::catalog::projection::PublicationMetadata;
use weft_ingest::jobs::{FailureKind, JobKey as DurableKey, JobSnapshot};

pub(crate) fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .min(i64::MAX as u128) as i64
}

enum Activity {
    Checking,
    // The first invalid, unacknowledged target of this completed command is immutable.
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
    pending_status: Option<i32>,
}

impl BlockedCommand {
    async fn record_pending_status(&mut self, store: &ManagementStore) {
        if let Some(code) = self.pending_status {
            match record_projection_error(store, &self.command_id, code).await {
                Ok(()) => self.pending_status = None,
                Err(error) => {
                    Failure::record(error, "record_projection_error");
                }
            }
        }
    }
}

async fn record_projection_error(store: &ManagementStore, command: &str, code: i32) -> Result<()> {
    runs::Entity::update_many()
        .col_expr(runs::Column::State, Expr::val("projecting"))
        .col_expr(runs::Column::Error, Expr::val(code))
        .col_expr(runs::Column::Failed, Expr::val(1i64))
        .filter(runs::Column::CommandId.eq(command))
        .filter(runs::Column::FinishedAtMs.is_null())
        .exec(&store.connection)
        .await?;
    Ok(())
}

enum ProjectionFailure {
    InvalidEnvelope(weft_core::ConnectError),
    Retry(Error),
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
                                        .observe_subscription(&workspace, &item, now_ms())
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
                                        .add(states::Column::NextCheckAtMs.lte(now_ms()))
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

    async fn check_credential_pause(
        &self,
        item: &trove_core::library::catalog::SubscriptionItem,
        state: &states::Model,
        now: i64,
    ) -> Result<bool> {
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
                return Ok(true);
            }
        }
        let config = &item.subscription.config;
        if !config.enabled && !storage::has_pending_preview(state)? {
            return Ok(false);
        }
        let failed_revision = state.paused_credential_revision.ok_or(Error::Schema)?;
        let same_binding = storage::selectors(&run)?.account_id == config.account_ref
            && run.execution_node_id == config.execution_node_id;
        if config.execution_node_id == self.store.node_id {
            if let Some(account) = &config.account_ref {
                let current = self.store.credential_state(account).await?;
                if !current.present || (same_binding && current.revision <= failed_revision as u64)
                {
                    return Ok(false);
                }
            } else if same_binding {
                return Ok(false);
            }
        } else if same_binding {
            // The assignee compares its own private revision during Pull claim.
            return Ok(false);
        }
        if same_binding && run.dry_request.is_none() {
            self.store
                .resume_credential_run(&run, failed_revision, now)
                .await
        } else {
            self.store
                .leave_credential_pause(&run, failed_revision, now, false)
                .await
        }
    }

    async fn check_subscription(
        &self,
        workspace: &str,
        id: &str,
    ) -> Result<Option<BlockedCommand>> {
        let library = self.store.library(workspace)?;
        let (item, run) = {
            let _gate = self.store.subscription_gate.lock().await;
            if self.stop.is_cancelled() {
                return Ok(None);
            }
            let item = library
                .catalog()
                .subscription(id.to_owned())
                .await
                .map_err(super::subscriptions::catalog_error)?;
            let now = now_ms();
            let mut state = self
                .store
                .observe_subscription(workspace, &item, now)
                .await?;
            if state.paused_reason.as_deref() == Some("credentials") {
                if !self.check_credential_pause(&item, &state, now).await? {
                    return Ok(None);
                }
                state = states::Entity::find_by_id(id)
                    .one(&self.store.connection)
                    .await?
                    .ok_or(Error::Schema)?;
            }
            let run = if let Some(active) = state.active_command_id {
                runs::Entity::find_by_id(active)
                    .one(&self.store.connection)
                    .await?
                    .ok_or(Error::Schema)?
            } else {
                if state.next_check_at_ms.is_none_or(|due| due > now) {
                    return Ok(None);
                }
                let plugin = match self.plugin(&item.subscription.source_provider).await {
                    Ok(p) => p,
                    Err(Error::NotFound) => return Ok(None),
                    Err(e) => return Err(e),
                };
                let Some(run) = self
                    .store
                    .admit_subscription(workspace, &item, &plugin.manifest().artifact, now)
                    .await?
                else {
                    return Ok(None);
                };
                tracing::info!(target:"trove::management",subscription_id=%id,provider_id=%item.subscription.source_provider,job_id=%run.command_id,phase=TaskPhase::Queued as i32,"subscription admitted");
                run
            };
            (item, run)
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
                    candidate: None,
                    error: None,
                    paused_credential_revision: None,
                    fulfilled: Default::default(),
                },
                Err(e) if self.stop.is_cancelled() => return Err(e),
                Err(e) => failure_outcome(subscription_error_code(&e), None),
            }
        } else {
            let mut record = self.ingest.jobs().query(&key).await?;
            let mut failure = None;
            if let JobRecord::Full(job) = &record
                && !job.paused_by_user
                && (matches!(
                    job.state,
                    JobState::Pending | JobState::Paused | JobState::Running
                ) || (job.state == JobState::Failed && run.state == "retrying"))
            {
                if run.execution_node_id != self.store.node_id {
                    return Ok(None);
                }
                if self.stop.is_cancelled() {
                    return Ok(None);
                }
                let binding = self.store.binding(&run.command_id).await?;
                let previous = self.ingest.jobs().query_with_transfer(&key).await?;
                let execution = match self
                    .start_file(start, None, Some(binding), Some(previous))
                    .await
                {
                    Ok(execution) => execution,
                    Err(Error::Capacity | Error::NotFound) => return Ok(None),
                    Err(e) => return Err(e),
                };
                if let Err(e) = execution.wait().await {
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
            if job.state == JobState::Completed {
                if let Err(failure) = self.project_subscription(&library, &key, &job).await {
                    let (error, invalid_envelope) = match failure {
                        ProjectionFailure::InvalidEnvelope(error) => {
                            (super::subscriptions::catalog_error(error), true)
                        }
                        ProjectionFailure::Retry(error) => (error, false),
                    };
                    let code = error.code().grpc_code() as i32;
                    let status_changed = run.state != "projecting" || run.error != Some(code);
                    let mut blocked = invalid_envelope.then(|| BlockedCommand {
                        command_id: run.command_id.clone(),
                        pending_status: status_changed.then_some(code),
                    });
                    if status_changed {
                        if let Some(blocked) = &mut blocked {
                            blocked.record_pending_status(&self.store).await;
                        } else {
                            record_projection_error(&self.store, &run.command_id, code).await?;
                        }
                        let failure = Failure::record(error, "subscription_projection");
                        tracing::warn!(target:"trove::management",subscription_id=%id,provider_id=%item.subscription.source_provider,job_id=%run.command_id,error_id=%failure.id,error_code=code,phase=TaskPhase::Publish as i32,"subscription projection awaits retry");
                    }
                    return Ok(blocked);
                }
                let retry = storage::runtime_wire(
                    &states::Entity::find_by_id(id)
                        .one(&self.store.connection)
                        .await?
                        .ok_or(Error::Schema)?,
                )?
                .retry_keys;
                let mut fulfilled = BTreeSet::new();
                if !retry.is_empty() {
                    let wanted: BTreeSet<_> = retry.into_iter().collect();
                    let mut after = String::new();
                    loop {
                        let page = self
                            .ingest
                            .jobs()
                            .targets(&key, &after, store::MAX_PAGE)
                            .await?;
                        if page.is_empty() {
                            break;
                        }
                        for target in page {
                            after = target.key;
                            if !target.source.directory
                                && target.projected
                                && target.publication.is_some()
                                && wanted.contains(&target.source.id)
                            {
                                fulfilled.insert(target.source.id);
                            }
                        }
                    }
                }
                RunOutcome {
                    state: "completed",
                    discovered,
                    skipped,
                    published,
                    candidate: job.candidate_checkpoint,
                    error: None,
                    paused_credential_revision: None,
                    fulfilled,
                }
            } else if job.state == JobState::Cancelled {
                RunOutcome {
                    discovered,
                    skipped,
                    published,
                    ..failure_outcome(connectrpc::ErrorCode::Canceled, None)
                }
            } else if job.paused_by_user {
                RunOutcome {
                    state: "paused",
                    discovered,
                    skipped,
                    published,
                    candidate: None,
                    error: None,
                    paused_credential_revision: None,
                    fulfilled: Default::default(),
                }
            } else if job.state == JobState::Failed || failure.is_some() {
                let auth = job
                    .failure
                    .as_ref()
                    .is_some_and(|f| f.kind == FailureKind::Authentication);
                let mut out = failure_outcome(
                    if auth {
                        connectrpc::ErrorCode::Unauthenticated
                    } else {
                        failure.unwrap_or(connectrpc::ErrorCode::Unknown)
                    },
                    if run.execution_node_id != self.store.node_id {
                        job.failure
                            .as_ref()
                            .and_then(super::subscription_pull::failed_credential_revision)
                    } else {
                        None
                    },
                );
                out.discovered = discovered;
                out.skipped = skipped;
                out.published = published;
                out
            } else {
                return Ok(None);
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
            .finish_subscription(&current, &run, outcome, now_ms())
            .await?;
        self.admission
            .lock()
            .expect("management admission")
            .executions
            .remove(&run.command_id);
        tracing::info!(target:"trove::management",subscription_id=%id,provider_id=%item.subscription.source_provider,job_id=%run.command_id,phase=stage as i32,"subscription finished");
        self.wake_subscription_scheduler();
        Ok(None)
    }

    async fn project_subscription(
        &self,
        library: &trove_core::library::Library,
        key: &DurableKey,
        job: &JobSnapshot,
    ) -> std::result::Result<(), ProjectionFailure> {
        loop {
            let files = self
                .ingest
                .jobs()
                .pending_projections(key, "", store::MAX_PAGE)
                .await?;
            if files.is_empty() {
                return Ok(());
            }
            for file in files {
                let receipt = file.publication.ok_or(Error::Schema)?;
                if !file.source.public_metadata.is_empty() {
                    tracing::trace!(job_id=%key.command_id,target_key=%file.key,"checking pending publication");
                    let public = PublicationMetadata::parse(&file.source.public_metadata)
                        .map_err(ProjectionFailure::InvalidEnvelope)?;
                    library
                        .catalog()
                        .project_metadata(&job.request.plugin_id, &receipt.object.item_id, &public)
                        .await
                        .map_err(super::subscriptions::catalog_error)?;
                }
                self.ingest.jobs().mark_projected(key, &file.key).await?;
            }
        }
    }
}

pub(super) fn subscription_error_code(error: &Error) -> connectrpc::ErrorCode {
    if matches!(error, Error::CredentialUnavailable(_)) {
        connectrpc::ErrorCode::Unauthenticated
    } else {
        error.code()
    }
}

fn failure_outcome(code: connectrpc::ErrorCode, credentials: Option<i64>) -> RunOutcome {
    RunOutcome {
        state: if code == connectrpc::ErrorCode::Canceled {
            "cancelled"
        } else {
            "failed"
        },
        discovered: 0,
        skipped: 0,
        published: 0,
        candidate: None,
        error: Some(code),
        paused_credential_revision: credentials,
        fulfilled: Default::default(),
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
