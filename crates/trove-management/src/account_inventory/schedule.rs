use super::{schema::rule, *};
use crate::{
    ManagementStore,
    store::{
        finish,
        retry::{Decision, Fault, QUICK_RETRIES, RATE_LIMITED},
    },
};
use sea_orm::{
    ActiveModelTrait, ColumnTrait, EntityTrait, IntoActiveModel, QueryFilter, QueryOrder, Set,
};

pub(crate) struct PullClaim {
    pub account_id: Uuid,
    pub collection: String,
    pub command_id: Uuid,
    pub pull: ScheduledPull,
    credential_revision: u64,
    pub provider_id: Option<String>,
    rule_revision: i64,
    previous_failure: bool,
}

/// The rule stores its next due time durably. Only the short retry streak
/// belongs to the scheduler, scoped to the exact rule and credential revision.
#[derive(Default)]
pub(crate) struct PullFailures(std::collections::BTreeMap<(Uuid, String), (i64, u64, u32)>);

impl PullFailures {
    pub(crate) fn record(
        &mut self,
        claim: &PullClaim,
        fault: Option<Fault>,
        after_ms: i64,
    ) -> Option<Decision> {
        let key = (claim.account_id, claim.collection.clone());
        let prior = self.0.remove(&key);
        let fault = fault?;
        let mut count = 0;
        if fault == Fault::Network {
            // A Retry-After can accompany a network error. Its durable status
            // then describes the hold, while the live streak remains intact.
            count = match prior {
                Some((rule, cred, count))
                    if rule == claim.rule_revision && cred == claim.credential_revision =>
                {
                    count
                }
                None if claim.previous_failure => 1,
                _ => 0,
            };
            self.0.insert(
                key,
                (
                    claim.rule_revision,
                    claim.credential_revision,
                    (count + 1).min(QUICK_RETRIES),
                ),
            );
        }
        Some(fault.plan(claim.pull.interval_secs, count, after_ms))
    }
}

pub(super) fn validate(rule: &PublicationRule) -> Result<()> {
    if let Some(pull) = &rule.pull
        && (pull.interval_secs == 0 || !(1..=p::MAX_PAGE_ROWS as u32).contains(&pull.page_size))
    {
        return Err(Error::Invalid("inventory pull interval or page size"));
    }
    Ok(())
}

impl ManagementStore {
    pub(crate) async fn is_scheduled_inventory_pull(
        &self,
        id: Uuid,
        account: Uuid,
        collection: &str,
    ) -> Result<bool> {
        Ok(
            rule::Entity::find_by_id((account.to_string(), collection.to_owned()))
                .filter(rule::Column::PullCommand.eq(id.to_string()))
                .one(&self.connection)
                .await?
                .is_some(),
        )
    }

    pub(crate) async fn claim_inventory_pull(&self, now: i64) -> Result<Option<PullClaim>> {
        let candidate = rule::Entity::find()
            .filter(rule::Column::NextPullAtMs.lte(now))
            .order_by_asc(rule::Column::NextPullAtMs)
            .order_by_asc(rule::Column::AccountId)
            .order_by_asc(rule::Column::Collection)
            .one(&self.poll_connection)
            .await?;
        let Some(candidate) = candidate else {
            return Ok(None);
        };
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let Some(row) = rule::Entity::find_by_id((candidate.account_id, candidate.collection))
                .one(&tx)
                .await?
                .filter(|row| row.next_pull_at_ms.is_some_and(|due| due <= now))
            else {
                return Ok(None);
            };
            let rule: PublicationRule = decode(&row.payload)?;
            let pull = rule.pull.filter(|_| rule.enabled).ok_or(Error::Schema)?;
            let account_id = Uuid::parse_str(&row.account_id).map_err(|_| Error::Schema)?;
            let collection = row.collection.clone();
            if crate::store::records::has_association_conflict_for_rule_in(
                &tx,
                &row.account_id,
                &collection,
            )
            .await?
            {
                let mut update = row.into_active_model();
                update.next_pull_at_ms = Set(None);
                update.pull_command = Set(None);
                update.last_pull = Set(Some("association_conflict".into()));
                update.update(&tx).await?;
                return Ok(None);
            }
            let rule_revision = row.revision;
            let previous_failure = row
                .last_pull
                .as_deref()
                .and_then(|code| code.parse().ok())
                .is_some_and(|code| Fault::classify(code, None) == Fault::Network);
            // Compare wake revisions at claim and completion. A previously
            // queued wake must not loop if credentials are no longer available.
            let credential_revision =
                crate::store::records::read_account_identity_state_in(&tx, &row.account_id)
                    .await?
                    .map_or(0, |s| s.wake_credential_revision);
            let provider_id = super::store::account(&tx, account_id)
                .await
                .ok()
                .map(|(account, _)| account.provider);
            let command_id = if let Some(id) = &row.pull_command {
                Uuid::parse_str(id).map_err(|_| Error::Schema)?
            } else {
                let id = Uuid::now_v7();
                let mut update = row.into_active_model();
                update.pull_command = Set(Some(id.to_string()));
                update.update(&tx).await?;
                id
            };
            Ok(Some(PullClaim {
                account_id,
                collection,
                command_id,
                pull,
                credential_revision,
                provider_id,
                rule_revision,
                previous_failure,
            }))
        }
        .await;
        finish(tx, result).await
    }

    /// Keep the interrupted batch and claim intact while its plugin is restoring.
    pub(crate) async fn defer_inventory_pull(&self, claim: &PullClaim, now: i64) -> Result<()> {
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let id = claim.command_id.to_string();
            let Some(row) =
                rule::Entity::find_by_id((claim.account_id.to_string(), claim.collection.clone()))
                    .one(&tx)
                    .await?
                    .filter(|row| row.pull_command.as_deref() == Some(&id))
            else {
                return Ok(());
            };
            let current_rule: PublicationRule = decode(&row.payload)?;
            if !current_rule.enabled || current_rule.pull.is_none() {
                super::reconcile::discard_unfinished_pull(&tx, claim).await?;
                let mut update = row.into_active_model();
                update.next_pull_at_ms = Set(None);
                update.pull_command = Set(None);
                update.update(&tx).await?;
            } else {
                let mut update = row.into_active_model();
                update.next_pull_at_ms = Set(Some(now.saturating_add(2_000)));
                update.update(&tx).await?;
            }
            Ok(())
        }
        .await;
        finish(tx, result).await
    }

    pub(crate) async fn record_inventory_rule_collection_mismatch(
        &self,
        account_id: Uuid,
        collection: &str,
        require_scheduled_pull: bool,
    ) -> Result<()> {
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            if let Some(row) =
                rule::Entity::find_by_id((account_id.to_string(), collection.to_owned()))
                    .one(&tx)
                    .await?
                && row.pull_command.is_none()
            {
                let current_rule: PublicationRule = decode(&row.payload)?;
                if !require_scheduled_pull || current_rule.pull.is_some() {
                    let mut update = row.into_active_model();
                    update.last_pull = Set(Some(COLLECTION_MISMATCH_STATUS.into()));
                    update.update(&tx).await?;
                }
            }
            Ok(())
        }
        .await;
        finish(tx, result).await
    }

    #[cfg(test)]
    pub(crate) async fn complete_inventory_pull(
        &self,
        claim: PullClaim,
        now: i64,
        failure: Option<(connectrpc::ErrorCode, Decision)>,
    ) -> Result<()> {
        self.complete_inventory_pull_with_status(claim, now, failure, None)
            .await
    }

    pub(crate) async fn complete_inventory_pull_with_status(
        &self,
        claim: PullClaim,
        now: i64,
        failure: Option<(connectrpc::ErrorCode, Decision)>,
        status_override: Option<&'static str>,
    ) -> Result<()> {
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let id = claim.command_id.to_string();
            let account_str = claim.account_id.to_string();
            let Some(row) =
                rule::Entity::find_by_id((account_str.clone(), claim.collection.clone()))
                    .one(&tx)
                    .await?
                    .filter(|row| row.pull_command.as_deref() == Some(&id))
            else {
                return Ok(None);
            };
            if failure.is_some() {
                super::reconcile::discard_unfinished_pull(&tx, &claim).await?;
            }
            let current_rule: PublicationRule = decode(&row.payload)?;
            let still_scheduled = current_rule.enabled && current_rule.pull.is_some();
            // If a newer credential revision arrived while this pull was in flight, keep the
            // rule immediately due so the new credential revision gets its own fresh pull.
            let pending_wake_rev =
                crate::store::records::read_account_identity_state_in(&tx, &account_str)
                    .await?
                    .map_or(0, |s| s.wake_credential_revision);
            let needs_immediate_repull = still_scheduled
                && pending_wake_rev > claim.credential_revision
                && failure.is_none_or(|(_, decision)| !decision.provider_delay);
            let next_pull_at_ms = if !still_scheduled {
                None
            } else if needs_immediate_repull {
                Some(now)
            } else {
                let interval_secs = current_rule
                    .pull
                    .as_ref()
                    .map_or(claim.pull.interval_secs, |p| p.interval_secs);
                Some(now.saturating_add(
                    failure.map_or(i64::from(interval_secs) * 1000, |(_, decision)| {
                        decision.wait_ms
                    }),
                ))
            };
            let mut update = row.into_active_model();
            update.next_pull_at_ms = Set(next_pull_at_ms);
            update.pull_command = Set(None);
            // Keep the provider hold distinguishable from an ordinary interval
            // when a later credential update wakes this rule, even after restart.
            let status = match failure {
                Some((_, decision)) if decision.provider_delay => RATE_LIMITED,
                Some((code, _)) => status_override.unwrap_or(code.as_str()),
                None => "ok",
            };
            update.last_pull = Set(Some(status.into()));
            update.update(&tx).await?;
            Ok(Some(needs_immediate_repull))
        }
        .await;
        let repull = finish(tx, result).await?;
        if repull == Some(true) {
            self.inventory_wake.notify_one();
        } else if repull == Some(false)
            && let Some((code, decision)) = failure
        {
            decision.log(
                &claim.command_id.to_string(),
                None,
                claim.provider_id.as_deref(),
                code,
            );
        }
        Ok(())
    }
}
