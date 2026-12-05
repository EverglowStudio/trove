use super::{schema::rule, *};
use crate::{ManagementStore, store::finish};
use sea_orm::{
    ActiveModelTrait, ColumnTrait, EntityTrait, IntoActiveModel, QueryFilter, QueryOrder, Set,
};

pub(crate) struct PullClaim {
    pub account_id: Uuid,
    pub collection: String,
    pub command_id: Uuid,
    pub pull: ScheduledPull,
    pub credential_revision: u64,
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
    pub(crate) async fn claim_inventory_pull(&self, now: i64) -> Result<Option<PullClaim>> {
        let candidate = rule::Entity::find()
            .filter(rule::Column::NextPullAtMs.lte(now))
            .order_by_asc(rule::Column::NextPullAtMs)
            .order_by_asc(rule::Column::AccountId)
            .order_by_asc(rule::Column::Collection)
            .one(&self.connection)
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
            let credential_revision = match super::store::account(&tx, account_id).await {
                Ok((account, _)) => self
                    .credential_snapshot_in(&tx, &account.id, &account.provider)
                    .await
                    .map(|snap| snap.credential_revision)
                    .unwrap_or(0),
                Err(_) => 0,
            };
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
            }))
        }
        .await;
        finish(tx, result).await
    }

    pub(crate) async fn complete_inventory_pull(
        &self,
        claim: PullClaim,
        now: i64,
        code: String,
    ) -> Result<()> {
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let id = claim.command_id.to_string();
            let account_str = claim.account_id.to_string();
            let Some(row) = rule::Entity::find_by_id((account_str.clone(), claim.collection))
                .one(&tx)
                .await?
                .filter(|row| row.pull_command.as_deref() == Some(&id))
            else {
                return Ok(false);
            };
            // If a newer credential revision arrived while this pull was in flight, keep the
            // rule immediately due so the new credential revision gets its own fresh pull.
            let pending_wake_rev =
                crate::store::records::read_account_identity_state_in(&tx, &account_str)
                    .await?
                    .map_or(0, |s| s.wake_credential_revision);
            let needs_immediate_repull = pending_wake_rev > claim.credential_revision;
            let due = if needs_immediate_repull {
                now
            } else {
                let interval = if code == "ok" {
                    claim.pull.interval_secs
                } else {
                    claim.pull.interval_secs.min(60)
                };
                now.checked_add(i64::from(interval) * 1000)
                    .ok_or(Error::Capacity)?
            };
            let mut update = row.into_active_model();
            update.next_pull_at_ms = Set(Some(due));
            update.pull_command = Set(None);
            update.last_pull = Set(Some(code));
            update.update(&tx).await?;
            Ok(needs_immediate_repull)
        }
        .await;
        let repull = finish(tx, result).await?;
        if repull {
            self.inventory_wake.notify_one();
        }
        Ok(())
    }
}
