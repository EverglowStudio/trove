//! Node-local progress and immutable command assignments. Catalog owns configuration.
use super::{
    entities::{binding, subscription_run as runs, subscription_runtime as states},
    *,
};
use sea_orm::{ActiveModelTrait, IntoActiveModel};
use std::collections::BTreeSet;
use trove_core::library::catalog::{SubscriptionItem, SubscriptionRoute};
use weft_ingest::jobs::{IncrementalDiscovery, JobStore, SubmitJob};

const MAX_STATE_BYTES: usize = 128 * 1024;

pub struct SubscriptionDigestRow {
    pub subscription_id: String,
    pub provider_id: String,
    pub last_run_at_ms: Option<i64>,
    pub next_run_at_ms: Option<i64>,
    pub last_error: Option<TaskErrorCode>,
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
fn next_window(
    queue: &[SubscriptionBackfillWindow],
    enabled: bool,
) -> Option<&SubscriptionBackfillWindow> {
    queue
        .iter()
        .find(|w| !w.completed && if w.dry_run { !w.previewed } else { enabled })
}
pub(crate) fn has_pending_preview(row: &states::Model) -> Result<bool> {
    Ok(next_window(&windows(row)?, false).is_some())
}
fn scheduled(row: &states::Model, enabled: bool) -> Result<bool> {
    Ok(row.paused_reason.is_none() && (enabled || has_pending_preview(row)?))
}
pub(crate) fn runtime_wire(state: &states::Model) -> Result<SubscriptionRuntimeState> {
    Ok(SubscriptionRuntimeState {
        checkpoint: state.checkpoint_bytes.clone(),
        backfills: windows(state)?,
        retry_keys: unpack(&state.retry_keys)?,
        skip_keys: unpack(&state.skip_keys)?,
        next_check_at_ms: state.next_check_at_ms,
        paused_reason: state.paused_reason.clone(),
        active_command_id: state.active_command_id.clone(),
        ..Default::default()
    })
}

fn checked_keys(mut keys: Vec<String>) -> Result<Vec<String>> {
    for key in &keys {
        text(key, 1024)?;
    }
    keys.sort();
    keys.dedup();
    Ok(keys)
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
            if scheduled(&row, item.subscription.config.enabled)? == row.next_check_at_ms.is_some()
            {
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
                let scheduled = scheduled(&row, draft.config.enabled)?;
                if scheduled == row.next_check_at_ms.is_some() {
                    return Ok(row);
                }
                let mut model = row.into_active_model();
                model.next_check_at_ms = Set(scheduled.then_some(now));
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
                next_check_at_ms: Set(draft.config.enabled.then_some(now)),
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
        input: SeedSubscriptionRuntimeRequest,
    ) -> Result<()> {
        if input.checkpoint.len() > 16 * 1024 {
            return Err(Error::Capacity);
        }
        let retry = pack(&checked_keys(input.retry_keys)?)?;
        let retry_keys: Vec<String> = unpack(&retry)?;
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
                return if row.checkpoint_bytes == input.checkpoint
                    && row.retry_keys == retry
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
            let mut model = row.into_active_model();
            model.checkpoint_bytes = Set(input.checkpoint.to_vec());
            model.retry_keys = Set(retry);
            model.skip_keys = Set(skip);
            model.seeded = Set(true);
            model.update(&tx).await?;
            Ok(())
        }
        .await;
        finish(tx, result).await
    }

    pub(crate) async fn put_backfill(
        &self,
        key: &SubscriptionKey,
        input: PutSubscriptionBackfillRequest,
        now: i64,
    ) -> Result<()> {
        uuid(&input.window_id)?;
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
        let next = SubscriptionBackfillWindow {
            window_id: input.window_id,
            after: input.after,
            through: input.through,
            dry_run: input.dry_run,
            revision,
            ..Default::default()
        };
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let row = state_in(&tx, key).await?;
            let mut queue = windows(&row)?;
            if let Some(window) = queue.iter_mut().find(|w| w.window_id == next.window_id) {
                if window.revision == revision
                    && window.after == next.after
                    && window.through == next.through
                    && window.dry_run == next.dry_run
                {
                    return Ok(());
                }
                if window.revision != input.expected_revision || row.active_command_id.is_some() {
                    return Err(Error::Conflict);
                }
                *window = next;
            } else {
                if input.expected_revision != 0 {
                    return Err(Error::Conflict);
                }
                queue.push(next);
            }
            let credential_paused = row.paused_reason.is_some();
            let mut model = row.into_active_model();
            model.backfill_windows = Set(pack(&queue)?);
            if !credential_paused && (is_preview || model.next_check_at_ms.as_ref().is_some()) {
                model.next_check_at_ms = Set(Some(now));
            }
            model.update(&tx).await?;
            Ok(())
        }
        .await;
        finish(tx, result).await
    }

    pub async fn subscription_digests(
        &self,
        after: &str,
        limit: u32,
    ) -> Result<(Vec<SubscriptionDigestRow>, String)> {
        let limit = page_limit(limit)?;
        validate::page(after, limit)?;
        let mut rows = states::Entity::find()
            .filter(states::Column::SubscriptionItemId.gt(after))
            .order_by_asc(states::Column::SubscriptionItemId)
            .limit(u64::from(limit) + 1)
            .all(&self.connection)
            .await?;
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
                last_error: history.and_then(|r| r.error).map(task_code).transpose()?,
                paused_for_credentials: row.paused_reason.as_deref() == Some("credentials"),
                backfill_pending: windows.len() as u64 - completed,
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
    ) -> Result<SubscriptionHistory> {
        let limit = page_limit(limit)?;
        validate::page(after, limit)?;
        state_in(&self.connection, key).await?;
        let mut rows = runs::Entity::find()
            .filter(runs::Column::SubscriptionItemId.eq(&key.item_id))
            .filter(runs::Column::CommandId.gt(after))
            .order_by_asc(runs::Column::CommandId)
            .limit(u64::from(limit) + 1)
            .all(&self.connection)
            .await?;
        let more = rows.len() > limit as usize;
        rows.truncate(limit as usize);
        let next = if more {
            rows.last().unwrap().command_id.clone()
        } else {
            String::new()
        };
        Ok(SubscriptionHistory {
            runs: rows.into_iter().map(run_wire).collect::<Result<_>>()?,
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

fn run_wire(row: runs::Model) -> Result<SubscriptionRun> {
    Ok(SubscriptionRun {
        command_id: row.command_id,
        started_at_ms: row.started_at_ms,
        finished_at_ms: row.finished_at_ms,
        window_id: row.window_id,
        state: row.state,
        discovered: row.discovered.try_into().map_err(|_| Error::Schema)?,
        published: row.published.try_into().map_err(|_| Error::Schema)?,
        skipped: row.skipped.try_into().map_err(|_| Error::Schema)?,
        failed: row.failed.try_into().map_err(|_| Error::Schema)?,
        error: row.error.map(|v| v.into()),
        previous_checkpoint: row.previous_checkpoint,
        committed_checkpoint: row.committed_checkpoint,
        ..Default::default()
    })
}

/// Freeze an occurrence, its source of authority, selectors and platform quota together.
impl ManagementStore {
    pub(crate) async fn admit_subscription(
        &self,
        workspace: &str,
        item: &SubscriptionItem,
        artifact: &str,
        now: i64,
    ) -> Result<Option<runs::Model>> {
        let key = SubscriptionKey {
            workspace_id: workspace.into(),
            item_id: item.item_id.clone(),
            ..Default::default()
        };
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let state = state_in(&tx, &key).await?;
            if let Some(command) = &state.active_command_id {
                return Ok(Some(
                    runs::Entity::find_by_id(command)
                        .one(&tx)
                        .await?
                        .ok_or(Error::Schema)?,
                ));
            }
            let draft = &item.subscription;
            let config = &draft.config;
            if !scheduled(&state, config.enabled)?
                || state.next_check_at_ms.is_none_or(|due| due > now)
            {
                return Ok(None);
            }
            let queue = windows(&state)?;
            let window = next_window(&queue, config.enabled).cloned();
            let dry = window.as_ref().is_some_and(|w| w.dry_run);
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
            let command = ::uuid::Uuid::now_v7().to_string();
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
                max_file_bytes: weft_core::files::MAX_FILE_SIZE,
            };
            request.validate()?;
            let selection = match &config.route_policy {
                SubscriptionRoute::Local => route_choice::Selection::Local(true),
                SubscriptionRoute::Direct => route_choice::Selection::Direct(true),
                SubscriptionRoute::Node(id) => route_choice::Selection::Node(id.clone()),
                SubscriptionRoute::Pool(id) => route_choice::Selection::Pool(id.clone()),
            };
            let mut context = serde_json::Map::new();
            let filters = serde_json::to_value(&config.filters).map_err(|_| Error::Schema)?;
            if filters.as_object().is_some_and(|v| !v.is_empty()) {
                context.insert("filters".into(), filters);
            }
            for (name, keys) in [
                ("retry_keys", &state.retry_keys),
                ("skip_keys", &state.skip_keys),
            ] {
                let values: Vec<String> = unpack(keys)?;
                if !values.is_empty() {
                    context.insert(name.into(), serde_json::json!(values));
                }
            }
            let start = Start {
                command_id: command.clone(),
                account_id: config.account_ref.clone(),
                anonymous: config.account_ref.is_none(),
                route: Some(RouteChoice {
                    selection: Some(selection),
                    ..Default::default()
                })
                .into(),
                context_json: if context.is_empty() {
                    Vec::new()
                } else {
                    pack(&context)?
                },
                ..Default::default()
            };
            let dry_request = if dry { Some(pack(&request)?) } else { None };
            if !dry {
                let binding = Binding {
                    start_on_submit: true,
                    recovery_start: None,
                    source_id: item.item_id.clone(),
                    source_revision: 0,
                    request: request.clone(),
                    placement: None,
                    capture_writeback: None,
                };
                let mut row = binding::ActiveModel {
                    command_id: Set(command.clone()),
                    digest: Set(request.digest()?),
                    source_id: Set(item.item_id.clone()),
                    ..Default::default()
                };
                binding_projection::set(&mut row, &binding)?;
                binding::Entity::insert(row)
                    .exec_without_returning(&tx)
                    .await?;
                JobStore::submit_in_transaction(&tx, &request, self.job_budget).await?;
                // Even the last live projection may be acknowledged before history is settled.
                JobStore::retain_details_in_transaction(&tx, &request.key).await?;
                weft_storage::notify_changed(&tx).await?;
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
                previous_checkpoint: Set(state.checkpoint_bytes.clone()),
                committed_checkpoint: Set(state.checkpoint_bytes.clone()),
                compact_pending: Set(false),
            }
            .insert(&tx)
            .await?;
            let mut runtime = state.into_active_model();
            runtime.active_command_id = Set(Some(command));
            runtime.update(&tx).await?;
            Ok(Some(row))
        }
        .await;
        finish(tx, result).await
    }

    pub(crate) async fn resume_credential_run(
        &self,
        run: &runs::Model,
        failed_revision: i64,
        now: i64,
    ) -> Result<bool> {
        self.leave_credential_pause(run, failed_revision, now, true)
            .await
    }

    /// A refresh retries the frozen occurrence. A changed account needs a new binding.
    pub(crate) async fn leave_credential_pause(
        &self,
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
            let mut history = runs::Entity::find_by_id(&run.command_id)
                .one(&tx)
                .await?
                .ok_or(Error::Schema)?
                .into_active_model();
            let mut runtime = row.into_active_model();
            runtime.paused_reason = Set(None);
            runtime.next_check_at_ms = Set(Some(now));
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
                if run.dry_request.is_none() {
                    JobStore::release_details_in_transaction(&tx, &job_key(&run.command_id)?)
                        .await?;
                }
            }
            runtime.update(&tx).await?;
            history.update(&tx).await?;
            Ok(true)
        }
        .await;
        finish(tx, result).await
    }

    pub(crate) async fn finish_subscription(
        &self,
        item: &SubscriptionItem,
        run: &runs::Model,
        outcome: RunOutcome,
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
                return Ok(());
            }
            if state.active_command_id.as_deref() != Some(&run.command_id)
                || state.checkpoint_bytes != current.committed_checkpoint
            {
                return Err(Error::Conflict);
            }
            let completed = outcome.state == "completed";
            let mut queue = windows(&state)?;
            let mut checkpoint = state.checkpoint_bytes.clone();
            if let Some(window) = &run.window_id {
                if completed {
                    queue
                        .iter_mut()
                        .find(|v| &v.window_id == window)
                        .ok_or(Error::Schema)?
                        .completed = true;
                } else if outcome.state == "previewed" {
                    queue
                        .iter_mut()
                        .find(|v| &v.window_id == window && v.dry_run)
                        .ok_or(Error::Schema)?
                        .previewed = true;
                }
            } else if let Some(candidate) = outcome.files.checkpoint {
                checkpoint = candidate;
            }
            let auth_failed = outcome.error == Some(connectrpc::ErrorCode::Unauthenticated);
            let retry_job = auth_failed && run.dry_request.is_none();
            let next = if auth_failed
                || (!item.subscription.config.enabled && next_window(&queue, false).is_none())
            {
                None
            } else if (completed || outcome.state == "previewed")
                && next_window(&queue, item.subscription.config.enabled).is_some()
            {
                Some(now)
            } else {
                Some(now.saturating_add(i64::from(item.subscription.config.interval_secs) * 1000))
            };
            let mut retry: BTreeSet<String> = unpack(&state.retry_keys)?;
            let skip: BTreeSet<String> = unpack(&state.skip_keys)?;
            retry.retain(|key| !outcome.files.fulfilled.contains(key));
            let failed = outcome
                .files
                .failed
                .len()
                .max(usize::from(outcome.error.is_some()));
            retry.extend(outcome.files.failed.difference(&skip).cloned());
            let failed_revision = outcome
                .paused_credential_revision
                .or(state.paused_credential_revision)
                .unwrap_or(0);
            let mut model = state.into_active_model();
            model.retry_keys = Set(pack(&retry)?);
            model.checkpoint_bytes = Set(checkpoint.clone());
            model.active_command_id = Set(retry_job.then(|| run.command_id.clone()));
            model.backfill_windows = Set(pack(&queue)?);
            model.next_check_at_ms = Set(next);
            model.paused_reason = Set(auth_failed.then(|| "credentials".into()));
            model.paused_credential_revision = Set(auth_failed.then_some(failed_revision));
            model.update(&tx).await?;
            let mut history = current.into_active_model();
            history.state = Set(outcome.state.into());
            history.finished_at_ms = Set((!retry_job).then_some(now));
            history.compact_pending = Set(completed);
            history.discovered =
                Set(i64::try_from(outcome.discovered).map_err(|_| Error::Capacity)?);
            history.skipped = Set(i64::try_from(outcome.skipped).map_err(|_| Error::Capacity)?);
            history.published = Set(i64::try_from(outcome.published).map_err(|_| Error::Capacity)?);
            history.failed = Set(i64::try_from(failed).map_err(|_| Error::Capacity)?);
            history.error = Set(outcome.error.map(|e| e.grpc_code() as i32));
            history.committed_checkpoint = Set(checkpoint);
            history.update(&tx).await?;
            if run.dry_request.is_none() && !retry_job {
                JobStore::release_details_in_transaction(&tx, &job_key(&run.command_id)?).await?;
            }
            Ok(())
        }
        .await;
        finish(tx, result).await
    }
}

pub(crate) struct RunOutcome {
    pub state: &'static str,
    pub discovered: u64,
    pub skipped: u64,
    pub published: u64,
    pub files: FileSettlement,
    pub error: Option<connectrpc::ErrorCode>,
    pub paused_credential_revision: Option<i64>,
}

#[derive(Default)]
pub(crate) struct FileSettlement {
    pub checkpoint: Option<Vec<u8>>,
    pub failed: BTreeSet<String>,
    pub fulfilled: BTreeSet<String>,
}

pub(crate) fn selectors(run: &runs::Model) -> Result<Start> {
    unpack(&run.start_selectors)
}
pub(crate) fn preview_request(run: &runs::Model) -> Result<Option<SubmitJob>> {
    run.dry_request.as_deref().map(unpack).transpose()
}
