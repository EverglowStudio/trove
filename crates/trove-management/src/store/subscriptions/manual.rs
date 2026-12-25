//! One durable command receipt and, while deferred, one indexed wakeup per subscription.
use super::*;
use serde::{Deserialize, Serialize};

pub(crate) const RECEIPT: &str = "subscription-run-now";
pub(crate) const PENDING: &str = "subscription-run-now-pending";

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Order {
    request: RunSubscriptionNowRequest,
    receipt: RunSubscriptionNowReceipt,
    previous: Option<String>,
}

impl Order {
    fn new(request: &RunSubscriptionNowRequest, now: i64, due: Option<i64>) -> Self {
        Self {
            request: request.clone(),
            receipt: RunSubscriptionNowReceipt {
                command_id: request.command_id.clone(),
                key: request.key.clone(),
                revision: request.expected_revision,
                requested_at_ms: now,
                updated_at_ms: now,
                original_next_check_at_ms: due,
                ..Default::default()
            },
            previous: None,
        }
    }

    fn decide(
        &mut self,
        status: &str,
        reason: &str,
        basis: &str,
        at: Option<i64>,
        blocker: Option<String>,
    ) {
        let receipt = &mut self.receipt;
        receipt.status = status.into();
        receipt.reason = reason.into();
        receipt.basis = basis.into();
        receipt.earliest_at_ms = at;
        receipt.blocking_run_command_id = blocker;
        receipt.pending =
            status == "deferred" && self.request.defer && receipt.pending_command_id.is_none();
        if receipt.pending && receipt.deferred_reason.is_none() {
            receipt.deferred_reason = Some(reason.into());
            receipt.deferred_until_ms = at;
        }
    }

    fn reject(&mut self, reason: &str) {
        self.decide("rejected", reason, "eligibility", None, None);
    }

    fn defer(&mut self, reason: &str, basis: &str, blocker: Option<String>) {
        self.decide("deferred", reason, basis, None, blocker);
    }

    fn reuse(&mut self, command: &str, reason: &str, now: i64) {
        self.decide("reused", reason, "ordinary_run", Some(now), None);
        self.receipt.run_command_id = command.into();
    }

    fn matches(&self, request: &RunSubscriptionNowRequest) -> Result<()> {
        if self.request.key != request.key
            || self.request.expected_revision != request.expected_revision
            || self.request.command_id != request.command_id
            || (!request.query && !request.cancel && self.request.defer != request.defer)
        {
            return Err(Error::Conflict);
        }
        Ok(())
    }

    async fn save(&mut self, tx: &DatabaseTransaction, was_pending: bool, now: i64) -> Result<()> {
        self.receipt.updated_at_ms = now;
        let key = &*self.request.key;
        write(tx, RECEIPT, "", &self.request.command_id, self).await?;
        if self.receipt.pending {
            write(tx, PENDING, &key.workspace_id, &key.item_id, self).await?;
        } else if was_pending {
            rows::Entity::delete_by_id(row_key(PENDING, &key.workspace_id, &key.item_id)?)
                .exec(tx)
                .await?;
        }
        Ok(())
    }
}

fn row_key(kind: &str, workspace: &str, remote: &str) -> Result<String> {
    let key = encode(&(kind, workspace, "", remote))?;
    Ok(format!("ext:{kind}:{}", blake3::hash(&key).to_hex()))
}

fn checked(row: &rows::Model) -> Result<Order> {
    let order: Order = decode(&row.payload)?;
    let req = &order.request;
    let receipt = &order.receipt;
    let key = req.key.as_option().ok_or(Error::Schema)?;
    validate_key(key)?;
    uuid(&req.command_id)?;
    if req.expected_revision == 0
        || req.query
        || req.cancel
        || receipt.key != req.key
        || receipt.command_id != req.command_id
        || receipt.revision != req.expected_revision
        || receipt.duplicate
        || row.revision <= 0
        || !row.provider.is_empty()
        || row.id != row_key(&row.kind, &row.workspace, &row.remote_key)?
        || !match row.kind.as_str() {
            RECEIPT => row.workspace.is_empty() && row.remote_key == req.command_id,
            PENDING => {
                receipt.pending
                    && key.workspace_id == row.workspace
                    && key.item_id == row.remote_key
            }
            _ => false,
        }
    {
        return Err(Error::Schema);
    }
    if receipt.pending && (!req.defer || receipt.status != "deferred") {
        return Err(Error::Schema);
    }
    match receipt.status.as_str() {
        "accepted" | "reused" => uuid(&receipt.run_command_id)?,
        "deferred" | "rejected" | "cancelled" if receipt.run_command_id.is_empty() => {}
        _ => return Err(Error::Schema),
    }
    Ok(order)
}

pub(crate) fn validate_row(row: &rows::Model) -> Result<()> {
    checked(row).map(|_| ())
}

async fn read_order(
    db: &impl ConnectionTrait,
    kind: &str,
    workspace: &str,
    remote: &str,
) -> Result<Option<Order>> {
    rows::Entity::find_by_id(row_key(kind, workspace, remote)?)
        .one(db)
        .await?
        .as_ref()
        .map(checked)
        .transpose()
}

async fn write(
    tx: &DatabaseTransaction,
    kind: &str,
    workspace: &str,
    remote: &str,
    order: &Order,
) -> Result<()> {
    let id = row_key(kind, workspace, remote)?;
    let row = rows::Model {
        revision: rows::Entity::find_by_id(&id)
            .one(tx)
            .await?
            .map_or(0, |row| row.revision)
            .checked_add(1)
            .ok_or(Error::Capacity)?,
        id,
        kind: kind.into(),
        workspace: workspace.into(),
        provider: String::new(),
        remote_key: remote.into(),
        payload: encode(order)?,
    };
    validate_row(&row)?;
    rows::Entity::insert(row.into_active_model().reset_all())
        .on_conflict(
            OnConflict::column(rows::Column::Id)
                .update_columns([rows::Column::Revision, rows::Column::Payload])
                .to_owned(),
        )
        .exec_without_returning(tx)
        .await?;
    Ok(())
}

pub(super) async fn has_pending(db: &impl ConnectionTrait, key: &SubscriptionKey) -> Result<bool> {
    Ok(pending(db, key).await?.is_some())
}

// A stale intent is rejected by prepare_scheduled_merge and cannot gate its replacement.
pub(super) async fn has_matching_pending(
    db: &impl ConnectionTrait,
    workspace: &str,
    item: &SubscriptionItem,
) -> Result<bool> {
    Ok(read_order(db, PENDING, workspace, &item.item_id)
        .await?
        .is_some_and(|order| order.request.expected_revision == item.revision))
}

async fn pending(db: &impl ConnectionTrait, key: &SubscriptionKey) -> Result<Option<Order>> {
    read_order(db, PENDING, &key.workspace_id, &key.item_id).await
}

pub(crate) struct ManualProvider<'a> {
    pub artifact: &'a str,
    pub route_ready: bool,
    pub view: Option<&'a trove_core::library::views::ProviderViewSpec>,
    pub caps: Option<&'a SubscriptionTargetCapabilities>,
    pub scan: Option<&'a RetryScan>,
}

impl ManagementStore {
    // Reserve the receipt in the same transaction as the automatic occurrence.
    // Returning false leaves both the pending intent and the due time untouched.
    pub(super) async fn prepare_scheduled_merge(
        &self,
        tx: &DatabaseTransaction,
        key: &SubscriptionKey,
        item: &SubscriptionItem,
        command: &str,
        now: i64,
    ) -> Result<bool> {
        let Some(mut order) = pending(tx, key).await? else {
            return Ok(true);
        };
        let config = &item.subscription.config;
        if order.request.expected_revision != item.revision {
            order.reject("revision_changed");
        } else if config.execution_node_id == self.node_id
            && config.route_policy != SubscriptionRoute::Local
        {
            // Each scheduler pass runs try_manual_check before scanning due rows.
            // Only that path has checked the live route runtime and catalog. If
            // the intent is still pending, a selector alone cannot release it.
            return Ok(false);
        } else {
            order.reuse(command, "automatic_run", now);
        }
        order.save(tx, true, now).await?;
        Ok(true)
    }

    pub(super) async fn subscription_account_ready(
        &self,
        tx: &DatabaseTransaction,
        id: &str,
        provider: &str,
    ) -> Result<bool> {
        let account = match read(tx, "account", id).await {
            Ok(record) => record,
            Err(Error::NotFound) => return Ok(false),
            Err(err) => return Err(err),
        };
        let Some(record::Value::Account(account)) = account.value else {
            return Err(Error::Schema);
        };
        Ok(account.enabled
            && account.provider == provider
            && self.credential_state_in(tx, id).await?.present)
    }

    pub(crate) async fn manual_page(
        &self,
        workspace: &str,
        after: &str,
    ) -> Result<Vec<(String, RunSubscriptionNowRequest)>> {
        let rows = rows::Entity::find()
            .filter(rows::Column::Kind.eq(PENDING))
            .filter(rows::Column::Workspace.eq(workspace))
            .filter(rows::Column::Id.gt(after))
            .order_by_asc(rows::Column::Id)
            .limit(u64::from(MAX_PAGE))
            .all(&self.connection)
            .await?;
        rows.into_iter()
            .map(|row| Ok((row.id.clone(), checked(&row)?.request)))
            .collect()
    }

    pub(crate) async fn existing_manual(
        &self,
        request: &RunSubscriptionNowRequest,
    ) -> Result<Option<RunSubscriptionNowReceipt>> {
        let Some(mut order) =
            read_order(&self.connection, RECEIPT, "", &request.command_id).await?
        else {
            return Ok(None);
        };
        order.matches(request)?;
        order.receipt.duplicate = true;
        Ok(Some(order.receipt))
    }

    pub(crate) async fn manual_check(
        &self,
        request: &RunSubscriptionNowRequest,
        item: Option<&SubscriptionItem>,
        provider: Option<ManualProvider<'_>>,
        retry: bool,
    ) -> Result<RunSubscriptionNowReceipt> {
        let key = &*request.key;
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let now = self.now_ms();
            let old = read_order(&tx, RECEIPT, "", &request.command_id).await?;
            if let Some(mut order) = old.clone() {
                order.matches(request)?;
                if !order.receipt.pending || !retry {
                    if request.cancel && order.receipt.pending {
                        order.decide("cancelled", "operator_cancelled", "command", None, None);
                        order.save(&tx, true, now).await?;
                    } else {
                        order.receipt.duplicate = true;
                    }
                    return Ok(order.receipt);
                }
            } else if request.query || request.cancel || retry {
                return Err(Error::NotFound);
            }
            let state = match state_in(&tx, key).await {
                Ok(row) => Some(row),
                Err(Error::NotFound) => None,
                Err(err) => return Err(err),
            };
            let mut order = old.clone().unwrap_or_else(|| {
                Order::new(
                    request,
                    now,
                    state.as_ref().and_then(|row| row.next_check_at_ms),
                )
            });
            if let (Some(item), Some(state)) = (item, state.as_ref()) {
                self.decide_manual(&tx, &mut order, item, state, provider, now, retry)
                    .await?;
            } else {
                order.reject("subscription_missing");
            }
            if old
                .as_ref()
                .is_none_or(|prior| prior.receipt != order.receipt)
            {
                order.save(&tx, old.is_some(), now).await?;
            }
            Ok(order.receipt)
        }
        .await;
        finish(tx, result).await
    }

    #[allow(clippy::too_many_arguments)]
    async fn decide_manual(
        &self,
        tx: &DatabaseTransaction,
        order: &mut Order,
        item: &SubscriptionItem,
        state: &states::Model,
        provider: Option<ManualProvider<'_>>,
        now: i64,
        retry: bool,
    ) -> Result<()> {
        let key = (*order.request.key).clone();
        let config = &item.subscription.config;
        if item.revision != order.request.expected_revision
            || item.item_id != key.item_id
            || state.provider_id != item.subscription.source_provider
        {
            order.reject("revision_changed");
        } else if !config.enabled {
            order.reject("disabled");
        } else if state.paused_reason.is_some() {
            order.reject("paused");
        } else if !Box::pin(self.inventory_allows_subscription_in(
            tx,
            &key.workspace_id,
            &item.subscription,
            now,
        ))
        .await?
        {
            order.reject("inventory_ineligible");
        } else if let Some(other) = pending(tx, &key).await?
            && other.request.command_id != order.request.command_id
        {
            order.receipt.pending_command_id = Some(other.request.command_id);
            order.decide(
                "deferred",
                "pending_check",
                "command",
                other.receipt.earliest_at_ms,
                other.receipt.blocking_run_command_id,
            );
        } else if let Some(command) = state.active_command_id.as_deref() {
            let run = runs::Entity::find_by_id(command)
                .one(tx)
                .await?
                .ok_or(Error::Schema)?;
            let check = ManualCheck {
                due: now,
                workspace: &key.workspace_id,
                item,
                artifact: "",
            };
            let paused_by_user = run.dry_request.is_none()
                && matches!(
                    JobStore::query_connection(tx, &job_key(command)?).await,
                    Ok(weft_ingest::jobs::JobRecord::Full(job)) if job.paused_by_user
                );
            if run.subscription_item_id == key.item_id
                && run.window_id.is_none()
                && run.dry_request.is_none()
                && run.finished_at_ms.is_none()
                && !paused_by_user
                && run.execution_node_id == config.execution_node_id
                && selectors(&run)?.account_id == config.account_ref
                && offered_filters(&run)?.normalized() == config.filters.normalized()
                && check.matches_binding(tx, command, false).await?
            {
                if run.state == "retry_wait" {
                    let Some(provider) = provider else {
                        order.defer("provider_missing", "provider", None);
                        return Ok(());
                    };
                    if !provider.route_ready {
                        order.defer("route_unavailable", "route", None);
                        return Ok(());
                    }
                    let binding = self.binding_connection(tx, command).await?;
                    if binding.request.artifact != provider.artifact
                        || !self
                            .resumable_retry_binding_matches_in(
                                tx,
                                &key.workspace_id,
                                item,
                                state,
                                &run,
                                &binding,
                            )
                            .await?
                    {
                        order.defer("conflicting_run", "active_run", Some(command.into()));
                        return Ok(());
                    }
                    let Some(retry_meta) = records::read_subscription_ext_in(
                        tx,
                        &key.workspace_id,
                        &state.provider_id,
                        &key.item_id,
                    )
                    .await?
                    .and_then(|ext| ext.resumable_retry)
                    .filter(|r| r.command_id == command) else {
                        order.defer("conflicting_run", "active_run", Some(command.into()));
                        return Ok(());
                    };
                    let mut hold_until = retry_meta.provider_wait_until_ms.unwrap_or(0);
                    if let Some(account) = config.account_ref.as_deref()
                        && let Some(until) = records::provider_hold_until(
                            tx,
                            &key.workspace_id,
                            &state.provider_id,
                            account,
                        )
                        .await?
                    {
                        hold_until = std::cmp::max(hold_until, until);
                    }
                    if hold_until > now {
                        let reason = if run
                            .error
                            .and_then(|c| connectrpc::ErrorCode::from_grpc_code(c as u32))
                            .is_some_and(|code| {
                                matches!(
                                    retry::Fault::classify(code, run.diagnostic_label.as_deref()),
                                    retry::Fault::Limited(_)
                                )
                            }) {
                            "rate_limited"
                        } else {
                            "retry_after"
                        };
                        order.decide(
                            "deferred",
                            reason,
                            "provider",
                            Some(hold_until),
                            Some(command.into()),
                        );
                    } else if let Some(account) = &config.account_ref
                        && config.execution_node_id == self.node_id
                        && !self
                            .subscription_account_ready(tx, account, &state.provider_id)
                            .await?
                    {
                        order.reject("account_unavailable");
                    } else if let Some(account) = &config.account_ref
                        && let Some(blocker) = self
                            .account_blocker(
                                tx,
                                &config.execution_node_id,
                                account,
                                &key.item_id,
                                RunKind::Exclusive,
                                None,
                            )
                            .await?
                    {
                        order.defer("account_busy", "account", Some(blocker));
                    } else {
                        let mut runtime = state.clone().into_active_model();
                        runtime.next_check_at_ms = Set(Some(now));
                        runtime.update(tx).await?;
                        order.reuse(command, "retry_wait_resumed", now);
                    }
                } else if retry && provider.is_none() {
                    order.defer("provider_missing", "provider", None);
                } else if retry && provider.as_ref().is_some_and(|p| !p.route_ready) {
                    order.defer("route_unavailable", "route", None);
                } else {
                    order.reuse(command, "in_flight", now);
                }
            } else {
                order.defer("conflicting_run", "active_run", Some(command.into()));
            }
        } else if let Some(provider) = provider {
            let time = effective_check_time(
                tx,
                &key.workspace_id,
                item,
                now,
                Some(ManualCheck {
                    due: state.next_check_at_ms.unwrap_or(now),
                    workspace: &key.workspace_id,
                    item,
                    artifact: provider.artifact,
                }),
            )
            .await?;
            if retry
                && order.previous.is_some()
                && order.previous != time.command
                && let Some(command) = &time.command
            {
                let run = runs::Entity::find_by_id(command)
                    .one(tx)
                    .await?
                    .ok_or(Error::Schema)?;
                if run.window_id.is_none() && run.dry_request.is_none() {
                    order.reject("superseded");
                    return Ok(());
                }
            }
            order.previous = time.command.clone();
            if time.at > now {
                order.decide(
                    "deferred",
                    time.reason,
                    time.basis,
                    Some(time.at),
                    time.command,
                );
            } else if !provider.route_ready {
                order.defer("route_unavailable", "route", None);
            } else if let Some(account) = &config.account_ref
                && config.execution_node_id == self.node_id
                && !self
                    .subscription_account_ready(tx, account, &state.provider_id)
                    .await?
            {
                order.reject("account_unavailable");
            } else if let Some(account) = &config.account_ref
                && let Some(command) = self
                    .account_blocker(
                        tx,
                        &config.execution_node_id,
                        account,
                        &key.item_id,
                        RunKind::Exclusive,
                        None,
                    )
                    .await?
            {
                order.defer("account_busy", "account", Some(command));
            } else if let Some(run) = self
                .admit_subscription_in(
                    tx,
                    &key,
                    &key.workspace_id,
                    item,
                    provider.artifact,
                    provider.view,
                    provider.caps,
                    now,
                    Admission::Manual,
                    provider.scan,
                )
                .await?
            {
                order.decide("accepted", time.reason, time.basis, Some(now), None);
                order.receipt.run_command_id = run.command_id;
            } else {
                order.defer("route_unavailable", "route", None);
            }
        } else {
            order.defer("provider_missing", "provider", None);
        }
        Ok(())
    }
}

#[cfg(test)]
impl ManagementStore {
    pub(crate) async fn manual_attempt(
        &self,
        request: &RunSubscriptionNowRequest,
        item: &SubscriptionItem,
        artifact: &str,
        retry: bool,
    ) -> Result<RunSubscriptionNowReceipt> {
        self.manual_check(
            request,
            Some(item),
            Some(ManualProvider {
                artifact,
                view: None,
                caps: None,
                scan: None,
                route_ready: true,
            }),
            retry,
        )
        .await
    }
}
