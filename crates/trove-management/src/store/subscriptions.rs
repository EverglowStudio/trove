//! Node-local progress and immutable command assignments. Catalog owns configuration.
use super::{
    entities::{binding, subscription_run as runs, subscription_runtime as states},
    *,
};
use sea_orm::{ActiveModelTrait, IntoActiveModel};
use std::collections::BTreeSet;
use trove_core::library::catalog::{SubscriptionItem, SubscriptionRoute};
use weft_ingest::jobs::{IncrementalDiscovery, JobState, JobStore, SubmitJob};

const MAX_STATE_BYTES: usize = 128 * 1024;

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
fn next_window(
    queue: &[SubscriptionBackfillWindow],
    enabled: bool,
) -> Option<&SubscriptionBackfillWindow> {
    queue
        .iter()
        .find(|w| !w.archived && !w.completed && if w.dry_run { !w.previewed } else { enabled })
}
pub(crate) fn has_pending_preview(row: &states::Model) -> Result<bool> {
    Ok(next_window(&windows(row)?, false).is_some())
}
fn scheduled(row: &states::Model, enabled: bool) -> Result<bool> {
    Ok(row.paused_reason.is_none() && (enabled || has_pending_preview(row)?))
}
pub(crate) fn runtime_wire(state: &states::Model) -> Result<SubscriptionRuntimeState> {
    let mut retry_keys = retry_queue(state)?;
    retry_keys.sort_unstable();
    Ok(SubscriptionRuntimeState {
        checkpoint: state.checkpoint_bytes.clone(),
        backfills: windows(state)?,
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
            let mut queue = windows(&row)?;
            if let Some(window) = queue.iter_mut().find(|w| w.window_id == next.window_id) {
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
            let mut model = row.into_active_model();
            model.backfill_windows = Set(pack(&queue)?);
            if !archive
                && !credential_paused
                && (is_preview || model.next_check_at_ms.as_ref().is_some())
            {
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
        let query = runs::Entity::find().filter(runs::Column::SubscriptionItemId.eq(&key.item_id));
        let query = if newest_first {
            let query = if after.is_empty() {
                query
            } else {
                query.filter(runs::Column::CommandId.lt(after))
            };
            query.order_by_desc(runs::Column::CommandId)
        } else {
            query
                .filter(runs::Column::CommandId.gt(after))
                .order_by_asc(runs::Column::CommandId)
        };
        let mut rows = query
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
        diagnostic_label: row.diagnostic_label,
        error: row.error.map(|v| v.into()),
        previous_checkpoint: row.previous_checkpoint,
        committed_checkpoint: row.committed_checkpoint,
        ..Default::default()
    })
}

/// Fit generated retry selectors around mandatory fields, including any credentials and lease
/// that only the execution owner can see. A key too large for the remainder yields to later keys.
pub(crate) fn encode_retry_context(
    mut context: serde_json::Map<String, serde_json::Value>,
    limit: usize,
) -> Result<Vec<u8>> {
    let keys = take_retry_keys(&mut context)?;
    context_with_retries(context, &keys, limit)
}

fn take_retry_keys(
    context: &mut serde_json::Map<String, serde_json::Value>,
) -> Result<Vec<String>> {
    Ok(context
        .remove("retry_keys")
        .map(serde_json::from_value)
        .transpose()
        .map_err(|_| Error::Schema)?
        .unwrap_or_default())
}

fn offered_retries(run: &runs::Model) -> Result<BTreeSet<String>> {
    let bytes = selectors(run)?.context_json;
    if bytes.is_empty() {
        return Ok(BTreeSet::new());
    }
    let mut context = serde_json::from_slice(&bytes).map_err(|_| Error::Schema)?;
    Ok(take_retry_keys(&mut context)?.into_iter().collect())
}

fn context_with_retries(
    mut context: serde_json::Map<String, serde_json::Value>,
    keys: &[String],
    limit: usize,
) -> Result<Vec<u8>> {
    if !keys.is_empty() {
        context.insert("retry_keys".into(), serde_json::Value::Array(Vec::new()));
        let framing = serde_json::to_vec(&context)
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
            context.remove("retry_keys");
        } else {
            context.insert("retry_keys".into(), serde_json::Value::Array(selected));
        }
    }
    let bytes = serde_json::to_vec(&context).map_err(|_| Error::Schema)?;
    if bytes.len() > limit {
        return Err(Error::Capacity);
    }
    Ok(bytes)
}

fn run_context(
    filters: &trove_core::library::catalog::SubscriptionFilters,
    state: &states::Model,
    retry: &[String],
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

    if context.is_empty() && retry.is_empty() {
        return Ok(Vec::new());
    }
    context_with_retries(context, retry, MAX_CONTEXT_BYTES)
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

/// Freeze an occurrence, its source of authority, selectors and platform quota together.
impl ManagementStore {
    pub(crate) async fn admit_subscription(
        &self,
        workspace: &str,
        item: &SubscriptionItem,
        artifact: &str,
        view: Option<&trove_core::library::views::ProviderViewSpec>,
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
            // Resolve network routes at admission on the node owning the route
            // catalog. Recovering an existing command reuses its frozen selectors.
            let provider_route = if config.execution_node_id == self.node_id
                && config.route_policy != SubscriptionRoute::Local
            {
                read_remote(
                    &tx,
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
            let mut retry = retry_queue(&state)?;
            let context = run_context(&config.filters, &state, &retry)?;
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
                    start_on_submit: true,
                    recovery_start: None,
                    source_id: item.item_id.clone(),
                    source_revision: 0,
                    request: request.clone(),
                    placement: None,
                    capture_writeback: None,
                    view: view.cloned(),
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
                diagnostic_label: Set(None),
                previous_checkpoint: Set(state.checkpoint_bytes.clone()),
                committed_checkpoint: Set(state.checkpoint_bytes.clone()),
                compact_pending: Set(false),
            }
            .insert(&tx)
            .await?;
            let mut runtime = state.into_active_model();
            if !dry && retry.len() > 1 {
                // An executor's account and route may leave none of the offered retries visible.
                retry.rotate_left(1);
                runtime.retry_keys = Set(pack_queue(&retry)?);
            }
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
            }
            runtime.update(&tx).await?;
            history.update(&tx).await?;
            if !reuse && run.dry_request.is_none() {
                settle_run_details(&tx, &run.command_id).await?;
            }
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
            let skip: BTreeSet<String> = unpack(&state.skip_keys)?;
            let failed = outcome
                .files
                .failed
                .len()
                .max(usize::from(outcome.error.is_some()));
            let mut new_failures = outcome.files.failed;
            new_failures.retain(|key| !skip.contains(key));
            let offered = offered_retries(&current)?;
            let mut retry = Vec::new();
            let mut attempted = Vec::new();
            for key in retry_queue(&state)? {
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
            let failed_revision = outcome
                .paused_credential_revision
                .or(state.paused_credential_revision)
                .unwrap_or(0);
            let mut model = state.into_active_model();
            model.retry_keys = Set(pack_queue(&retry)?);
            model.checkpoint_bytes = Set(checkpoint.clone());
            model.active_command_id = Set(retry_job.then(|| run.command_id.clone()));
            model.backfill_windows = Set(pack(&queue)?);
            model.next_check_at_ms = Set(next);
            model.paused_reason = Set(auth_failed.then(|| "credentials".into()));
            model.paused_credential_revision = Set(auth_failed.then_some(failed_revision));
            model.update(&tx).await?;
            let previous_label = current.diagnostic_label.clone();
            let mut history = current.into_active_model();
            history.state = Set(outcome.state.into());
            history.finished_at_ms = Set((!retry_job).then_some(now));
            history.compact_pending = Set(completed);
            history.discovered =
                Set(i64::try_from(outcome.discovered).map_err(|_| Error::Capacity)?);
            history.skipped = Set(i64::try_from(outcome.skipped).map_err(|_| Error::Capacity)?);
            history.published = Set(i64::try_from(outcome.published).map_err(|_| Error::Capacity)?);
            history.failed = Set(i64::try_from(failed).map_err(|_| Error::Capacity)?);
            history.diagnostic_label = Set(outcome.error.map(|code| {
                previous_label
                    .or(outcome.diagnostic_label)
                    .unwrap_or_else(|| format!("connect/{}", code.as_str()))
            }));
            history.error = Set(outcome.error.map(|e| e.grpc_code() as i32));
            history.committed_checkpoint = Set(checkpoint);
            history.update(&tx).await?;
            if run.dry_request.is_none() && !retry_job {
                settle_run_details(&tx, &run.command_id).await?;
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
    pub diagnostic_label: Option<String>,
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

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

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
