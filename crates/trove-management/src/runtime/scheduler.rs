//! The publishing node owns each occurrence through projection, history and compaction.
use super::*;
use crate::store::{
    entities::{subscription_run as runs, subscription_runtime as states},
    subscriptions::{self as storage, RunOutcome},
};
use sea_orm::{ColumnTrait, EntityTrait, QueryFilter, QueryOrder, QuerySelect, sea_query::Expr};
use std::{
    collections::BTreeSet,
    time::{SystemTime, UNIX_EPOCH},
};
use tokio::task::JoinSet;
use tracing::instrument::WithSubscriber;
use weft_ingest::jobs::{FailureKind, JobKey as DurableKey, JobSnapshot};

pub(crate) fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .min(i64::MAX as u128) as i64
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
                let mut active = BTreeSet::new();
                let mut catalog_version = None;
                let mut timer = tokio::time::interval(Duration::from_secs(2));
                timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                loop {
                    tokio::select! { biased;
                        _=stop.cancelled()=>break,
                        Some(joined)=pending.join_next(),if !pending.is_empty()=>{
                            let (id,result) = joined.map_err(Error::from)?;
                            active.remove(&id);
                            if let Err(error)=result {Failure::record(error,"check_subscription");}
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
                    let mut due = Vec::new();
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
                                .into_tuple::<String>()
                                .all(&store.connection)
                                .await?;
                            let Some(last) = page.last() else {
                                break;
                            };
                            after = last.clone();
                            due.extend(page);
                        }
                        Ok::<_, Error>(())
                    }
                    .await;
                    if let Err(error) = refreshed {
                        Failure::record(error, "load_subscription_schedule");
                    }
                    for id in due {
                        if active.insert(id.clone()) {
                            let workspace = workspace.clone();
                            let manager = manager.clone();
                            let dispatch = manager.dispatch();
                            pending.spawn(
                                async move {
                                    let result = manager.check_subscription(&workspace, &id).await;
                                    (id, result)
                                }
                                .with_subscriber(dispatch),
                            );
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

    async fn check_subscription(&self, workspace: &str, id: &str) -> Result<()> {
        let library = self.store.library(workspace)?;
        let (item, run) = {
            let _gate = self.store.subscription_gate.lock().await;
            if self.stop.is_cancelled() {
                return Ok(());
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
                    return Ok(());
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
                    return Ok(());
                }
                let plugin = match self.plugin(&item.subscription.source_provider).await {
                    Ok(p) => p,
                    Err(Error::NotFound) => return Ok(()),
                    Err(e) => return Err(e),
                };
                let Some(run) = self
                    .store
                    .admit_subscription(workspace, &item, &plugin.manifest().artifact, now)
                    .await?
                else {
                    return Ok(());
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
                    return Ok(());
                }
                if self.stop.is_cancelled() {
                    return Ok(());
                }
                let binding = self.store.binding(&run.command_id).await?;
                let previous = self.ingest.jobs().query_with_transfer(&key).await?;
                let execution = match self
                    .start_file(start, None, Some(binding), Some(previous))
                    .await
                {
                    Ok(execution) => execution,
                    Err(Error::Capacity | Error::NotFound) => return Ok(()),
                    Err(e) => return Err(e),
                };
                if let Err(e) = execution.wait().await {
                    tracing::warn!(target:"trove::management",subscription_id=%id,provider_id=%item.subscription.source_provider,job_id=%run.command_id,error_id=%e.id,error_code=e.cause.code().grpc_code(),phase=TaskPhase::Failed as i32,"subscription execution failed");
                    failure = Some(subscription_error_code(&e.cause));
                }
                if self.stop.is_cancelled() {
                    return Ok(());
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
                if let Err(error) = self.project_subscription(&library, &key, &job).await {
                    let code = error.code().grpc_code() as i32;
                    if run.state != "projecting" || run.error != Some(code) {
                        runs::Entity::update_many()
                            .col_expr(runs::Column::State, Expr::val("projecting"))
                            .col_expr(runs::Column::Error, Expr::val(code))
                            .col_expr(runs::Column::Failed, Expr::val(1i64))
                            .filter(runs::Column::CommandId.eq(&run.command_id))
                            .filter(runs::Column::FinishedAtMs.is_null())
                            .exec(&self.store.connection)
                            .await?;
                        let failure = Failure::record(error, "subscription_projection");
                        tracing::warn!(target:"trove::management",subscription_id=%id,provider_id=%item.subscription.source_provider,job_id=%run.command_id,error_id=%failure.id,error_code=code,phase=TaskPhase::Publish as i32,"subscription projection awaits retry");
                    }
                    return Ok(());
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
                return Ok(());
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
        Ok(())
    }

    async fn project_subscription(
        &self,
        library: &trove_core::library::Library,
        key: &DurableKey,
        job: &JobSnapshot,
    ) -> Result<()> {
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
                    library
                        .catalog()
                        .project_publication(
                            &job.request.plugin_id,
                            &receipt.object.item_id,
                            &file.source.public_metadata,
                        )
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
