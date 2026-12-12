use super::{schema::cancellation, *};
use crate::{
    ManagementStore, api,
    store::{CredentialSnapshot, finish, read},
};
use sea_orm::{
    ActiveModelTrait, ColumnTrait, DatabaseTransaction, EntityTrait, IntoActiveModel,
    PaginatorTrait, QueryFilter, Set,
};
use std::collections::BTreeMap;

pub(super) async fn registered_account(
    tx: &DatabaseTransaction,
    account_id: Uuid,
) -> Result<(api::Account, u64)> {
    if account_id.is_nil() {
        return Err(Error::Invalid("account identity"));
    }
    let record = read(tx, "account", &account_id.to_string()).await?;
    let Some(api::record::Value::Account(value)) = record.value else {
        return Err(Error::Schema);
    };
    if !value.enabled {
        return Err(Error::Disabled);
    }
    Ok((*value, record.revision))
}

pub(super) async fn account(
    tx: &DatabaseTransaction,
    account_id: Uuid,
) -> Result<(api::Account, u64)> {
    let (mut account, revision) = registered_account(tx, account_id).await?;
    // Paired credentials keep their original binding. Only inventory requests
    // and receipts refer to the separately confirmed provider login.
    if let Some(state) =
        crate::store::records::read_account_identity_state_in(tx, &account.id).await?
    {
        if state.provider_id != account.provider || state.account_id != account.id {
            return Err(Error::Conflict);
        }
        if let Some(verified) = state.bound_remote_id {
            account.remote_id = verified;
        }
    }
    Ok((account, revision))
}

impl ManagementStore {
    /// First-use confirmation for an account with a stable local replication key.
    /// The caller has just verified the login on this exact credential revision.
    pub(crate) async fn confirm_inventory_identity(
        &self,
        access: &p::AccountAccess,
        login: &str,
    ) -> Result<bool> {
        use super::schema::{association, batch, observation, publication};
        use crate::store::records;
        use sea_orm::{
            ConnectionTrait, QuerySelect,
            sea_query::{Alias, Expr, ExprTrait, Query},
        };
        let id = access.account.id.to_string();
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            verify_access(self, &tx, access).await?;
            let provider = &access.provider.provider_id;
            let mut state = records::read_account_identity_state_in(&tx, &id)
                .await?
                .unwrap_or_else(|| records::AccountIdentityState::empty(&id, provider));
            if let Some(prior) = state.bound_remote_id.as_deref() {
                return if prior == login {
                    Ok(false)
                } else {
                    Err(Error::Conflict)
                };
            }
            records::check_login_owner_in(&tx, &id, provider, login).await?;
            // A failed empty pull provides no identity evidence. A successful
            // or in-flight pull, shared reader, or billing history does.
            if observation::Entity::find()
                .filter(observation::Column::AccountId.eq(&id))
                .one(&tx)
                .await?
                .is_some()
                || association::Entity::find()
                    .filter(association::Column::AccountId.eq(&id))
                    .one(&tx)
                    .await?
                    .is_some()
                || publication::Entity::find()
                    .filter(publication::Column::AccountId.eq(&id))
                    .one(&tx)
                    .await?
                    .is_some()
                || records::has_any_auto_cancel_for_account_in(&tx, &id).await?
                || records::has_any_pending_effect_for_account_in(&tx, &id).await?
                || tx
                    .query_one(
                        Query::select()
                            .expr(Expr::value(1))
                            .from(Alias::new("weft_private_scope"))
                            .and_where(
                                Expr::col(Alias::new("app_id")).eq(crate::account_private::APP_ID),
                            )
                            .and_where(
                                Expr::col(Alias::new("workspace_id")).eq("inventory-readers"),
                            )
                            .and_where(Expr::col(Alias::new("account_id")).eq(id.as_str()))
                            .limit(1),
                    )
                    .await?
                    .is_some()
            {
                return Err(Error::Conflict);
            }
            for row in cancellation::Entity::find().all(&tx).await? {
                if billing_model(&row)?.access.account.id == access.account.id {
                    return Err(Error::Conflict);
                }
            }
            for bytes in batch::Entity::find()
                .filter(batch::Column::ProviderId.eq(provider))
                .select_only()
                .column(batch::Column::Receipt)
                .into_tuple::<Vec<u8>>()
                .all(&tx)
                .await?
            {
                let receipt: BatchReceipt = decode(&bytes)?;
                if receipt.account_id == access.account.id
                    && (!receipt.finished || receipt.failure.is_none() || receipt.observed != 0)
                {
                    return Err(Error::Conflict);
                }
            }
            state.bound_remote_id = Some(login.to_owned());
            records::upsert_account_identity_state_in(&tx, &state).await?;
            Ok(true)
        }
        .await;
        finish(tx, result).await
    }

    pub(crate) async fn inventory_account(
        &self,
        account_id: Uuid,
    ) -> Result<(api::Account, CredentialSnapshot)> {
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let (account, _) = account(&tx, account_id).await?;
            let snapshot = self
                .credential_snapshot_in(&tx, &account.id, &account.provider)
                .await?;
            Ok((account, snapshot))
        }
        .await;
        finish(tx, result).await
    }

    pub(crate) async fn billing_review(&self, id: Uuid) -> Result<BillingReview> {
        let row = cancellation::Entity::find_by_id(id.to_string())
            .one(&self.connection)
            .await?
            .ok_or(Error::NotFound)?;
        billing_model(&row)
    }

    pub(crate) async fn save_billing_review(
        &self,
        review: BillingReview,
    ) -> Result<CancellationReceipt> {
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let id = review.receipt.preview_id.to_string();
            if let Some(row) = cancellation::Entity::find_by_id(&id).one(&tx).await? {
                let old = billing_model(&row)?;
                if old.access.account.id != review.access.account.id
                    || old.receipt.terms.membership.key != review.receipt.terms.membership.key
                    || old.route != review.route
                {
                    return Err(Error::Conflict);
                }
                return Ok(old.receipt);
            }
            let member = membership_id(&review)?;
            if active_fence(&tx, &member).await? {
                return Err(Error::Conflict);
            }
            if cancellation::Entity::find().count(&tx).await? >= MAX_BATCHES {
                return Err(Error::Capacity);
            }
            verify_access(self, &tx, &review.access).await?;
            if crate::store::records::has_association_conflict_for_target_in(
                &tx,
                &review.access.account.id.to_string(),
                &review.access.provider.provider_id,
                &review.receipt.terms.membership.key.target.key,
            )
            .await?
            {
                return Err(Error::Conflict);
            }
            cancellation::Entity::insert(cancellation::ActiveModel {
                id: Set(id),
                member: Set(member),
                fenced: Set(false),
                preview_digest: Set(review.receipt.digest.clone()),
                confirm_command: Set(None),
                payload: Set(encode(&review)?),
            })
            .exec_without_returning(&tx)
            .await?;
            Ok(review.receipt)
        }
        .await;
        finish(tx, result).await
    }

    /// Only the fresh SQL result grants one call. A lost response after commit
    /// retains the original membership fence and can only be verified.
    pub(crate) async fn fence_billing(
        &self,
        preview_id: Uuid,
        command_id: Uuid,
        fingerprint: p::Digest,
        terms_digest: &str,
        reason: Option<&str>,
    ) -> Result<(BillingReview, bool)> {
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let row = cancellation::Entity::find_by_id(preview_id.to_string())
                .one(&tx)
                .await?
                .ok_or(Error::NotFound)?;
            let mut review = billing_model(&row)?;
            if review.receipt.digest != terms_digest || !review.receipt.terms.accepts_reason(reason)
            {
                return Err(Error::Conflict);
            }
            if let Some((original, saved)) = review.confirm {
                if original == command_id && saved != fingerprint {
                    return Err(Error::Conflict);
                }
                return Ok((review, false));
            }
            if review.receipt.state != CancellationState::Reviewed {
                return Ok((review, false));
            }
            if cancellation::Entity::find()
                .filter(cancellation::Column::ConfirmCommand.eq(command_id.to_string()))
                .one(&tx)
                .await?
                .is_some()
            {
                return Err(Error::Conflict);
            }
            if active_fence(&tx, &row.member).await? {
                return Err(Error::Conflict);
            }
            verify_access(self, &tx, &review.access).await?;
            if crate::store::records::has_association_conflict_for_target_in(
                &tx,
                &review.access.account.id.to_string(),
                &review.access.provider.provider_id,
                &review.receipt.terms.membership.key.target.key,
            )
            .await?
            {
                return Err(Error::Conflict);
            }
            review.confirm = Some((command_id, fingerprint));
            review.receipt.state = CancellationState::PendingVerification;
            review.receipt.confirmed_at_ms = Some(self.now_ms());
            save_review(&tx, row, &review, true).await?;
            Ok((review, true))
        }
        .await;
        finish(tx, result).await
    }

    pub(crate) async fn update_billing(
        &self,
        preview_id: Uuid,
        access: &p::AccountAccess,
        update: BillingUpdate,
    ) -> Result<CancellationReceipt> {
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let row = cancellation::Entity::find_by_id(preview_id.to_string())
                .one(&tx)
                .await?
                .ok_or(Error::NotFound)?;
            let mut review = billing_model(&row)?;
            if review.receipt.state != CancellationState::PendingVerification {
                return Ok(review.receipt);
            }
            let fenced = match update {
                BillingUpdate::ChangedBeforeSend => {
                    review.receipt.state = CancellationState::TermsChanged;
                    false
                }
                BillingUpdate::Verified(outcome) => {
                    verify_access(self, &tx, access).await?;
                    if access.account.id != review.access.account.id
                        || access.remote_account != review.access.remote_account
                        || access.provider != review.access.provider
                    {
                        return Err(Error::Conflict);
                    }
                    match outcome {
                        p::CancellationVerification::RenewalOff { membership } => {
                            review.receipt.state = CancellationState::RenewalOff;
                            review.receipt.verified = Some(membership);
                        }
                        p::CancellationVerification::Ended { membership } => {
                            review.receipt.state = CancellationState::Ended;
                            review.receipt.verified = Some(membership);
                        }
                        p::CancellationVerification::Pending => return Ok(review.receipt),
                    }
                    Box::pin(super::reconcile::update_verified_membership(
                        &tx,
                        &review,
                        self.now_ms(),
                    ))
                    .await?;
                    true
                }
            };
            save_review(&tx, row, &review, fenced).await?;
            Ok(review.receipt)
        }
        .await;
        finish(tx, result).await
    }
}

#[allow(clippy::large_enum_variant)]
pub(crate) enum BillingUpdate {
    ChangedBeforeSend,
    Verified(p::CancellationVerification),
}

pub(super) async fn verify_access(
    store: &ManagementStore,
    tx: &DatabaseTransaction,
    access: &p::AccountAccess,
) -> Result<()> {
    let (account, revision) = account(tx, access.account.id).await?;
    let credential = store
        .credential_snapshot_in(tx, &account.id, &account.provider)
        .await?;
    if revision != access.account.revision
        || credential.credential_revision != access.credential_revision
        || account.remote_id != access.remote_account.key
        || account.provider != access.provider.provider_id
    {
        return Err(Error::Conflict);
    }
    Ok(())
}

pub(super) fn membership_id(review: &BillingReview) -> Result<String> {
    Ok(p::digest(&(
        "trove.account-membership.v1",
        review.access.account.id,
        &review.access.provider.provider_id,
        &review.access.remote_account,
        &review.receipt.terms.membership.key,
    ))?
    .to_hex())
}

pub(super) fn billing_model(row: &cancellation::Model) -> Result<BillingReview> {
    let review: BillingReview = decode(&row.payload)?;
    let state_valid = match review.receipt.state {
        CancellationState::Reviewed => !row.fenced && review.confirm.is_none(),
        CancellationState::TermsChanged => !row.fenced,
        CancellationState::PendingVerification => row.fenced && review.confirm.is_some(),
        CancellationState::RenewalOff | CancellationState::Ended => review.confirm.is_some(),
    };
    if row.id != review.receipt.preview_id.to_string()
        || row.member != membership_id(&review)?
        || row.preview_digest != review.receipt.digest
        || review.terms_digest()? != review.receipt.digest
        || row.confirm_command != review.confirm.map(|(id, _)| id.to_string())
        || !state_valid
        || review.receipt.account_id != review.access.account.id
        || review.confirm.is_some() != review.receipt.confirmed_at_ms.is_some()
    {
        return Err(Error::Schema);
    }
    Ok(review)
}

async fn retire_open_reviews(tx: &DatabaseTransaction, member: &str) -> Result<()> {
    let rows = cancellation::Entity::find()
        .filter(cancellation::Column::Member.eq(member))
        .filter(cancellation::Column::ConfirmCommand.is_null())
        .all(tx)
        .await?;
    for row in rows {
        let mut review = billing_model(&row)?;
        if review.receipt.state == CancellationState::Reviewed {
            review.receipt.state = CancellationState::TermsChanged;
            save_review(tx, row, &review, false).await?;
        }
    }
    Ok(())
}

/// A complete snapshot at the current revision can start another billing cycle.
/// Retire earlier open reviews even when the provider restores the same terms.
pub(super) async fn release_renewed_memberships(
    tx: &DatabaseTransaction,
    account: &api::Account,
    observations: &BTreeMap<String, p::InventoryObservation>,
) -> Result<()> {
    let renews = |value: &p::InventoryObservation| {
        matches!(value, p::InventoryObservation::Membership { membership }
            if membership.state == p::MembershipState::Active && membership.renews == Some(true))
    };
    if !observations.values().any(renews) {
        return Ok(());
    }
    let rows = cancellation::Entity::find()
        .filter(cancellation::Column::Fenced.eq(true))
        .all(tx)
        .await?;
    for row in rows {
        let review = billing_model(&row)?;
        if !matches!(
            review.receipt.state,
            CancellationState::RenewalOff | CancellationState::Ended
        ) || review.receipt.account_id.to_string() != account.id
            || review.access.provider.provider_id != account.provider
            || review.access.remote_account.key != account.remote_id
        {
            continue;
        }
        let prior_cycle = review.receipt.terms.membership.billing_charge_at_ms();
        let identity = p::InventoryObservation::Membership {
            membership: review.receipt.terms.membership,
        }
        .identity()?
        .to_hex();
        // Both RenewalOff (KeepAccessUntilExpiry) and Ended (EndAccessImmediately) fences
        // remain closed for the SAME billing cycle; release ONLY on evidence of a strictly
        // later billing cycle (or when prior review carried no charge timestamp).
        let release = match observations.get(&identity) {
            Some(p::InventoryObservation::Membership { membership })
                if membership.state == p::MembershipState::Active
                    && membership.renews == Some(true) =>
            {
                match (prior_cycle, membership.billing_charge_at_ms()) {
                    (Some(old_cycle), Some(new_cycle)) => new_cycle > old_cycle,
                    (None, Some(_)) => true,
                    _ => false,
                }
            }
            _ => false,
        };
        if release {
            retire_open_reviews(tx, &row.member).await?;
            let mut update = row.into_active_model();
            update.fenced = Set(false);
            update.update(tx).await?;
        }
    }
    Ok(())
}

pub(super) async fn save_review(
    tx: &DatabaseTransaction,
    row: cancellation::Model,
    review: &BillingReview,
    fenced: bool,
) -> Result<()> {
    let mut update = row.into_active_model();
    update.fenced = Set(fenced);
    update.confirm_command = Set(review.confirm.map(|(id, _)| id.to_string()));
    update.payload = Set(encode(review)?);
    update.update(tx).await?;
    Ok(())
}

pub(super) async fn active_fence(tx: &DatabaseTransaction, member: &str) -> Result<bool> {
    Ok(cancellation::Entity::find()
        .filter(cancellation::Column::Member.eq(member))
        .filter(cancellation::Column::Fenced.eq(true))
        .one(tx)
        .await?
        .is_some())
}
