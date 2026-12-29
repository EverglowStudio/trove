//! Credentials have one authority: the same-database Weft private projection.
use super::*;
use crate::account_private::{identity, key, require_ready, status};

impl ManagementStore {
    pub async fn put_credential(
        &self,
        account_id: &str,
        expected_revision: u64,
        bytes: Vec<u8>,
        command_id: &str,
    ) -> Result<CredentialStatus> {
        self.write_credential(
            account_id,
            expected_revision,
            PrivateIntent::Put(bytes),
            command_id,
            true,
        )
        .await
    }

    pub(crate) async fn put_credential_without_inventory_wake(
        &self,
        account_id: &str,
        expected_revision: u64,
        bytes: Vec<u8>,
        command_id: &str,
    ) -> Result<CredentialStatus> {
        self.write_credential(
            account_id,
            expected_revision,
            PrivateIntent::Put(bytes),
            command_id,
            false,
        )
        .await
    }

    pub async fn resolve_credential(
        &self,
        account_id: &str,
        expected_revision: u64,
        bytes: Vec<u8>,
        command_id: &str,
    ) -> Result<CredentialStatus> {
        self.write_credential(
            account_id,
            expected_revision,
            PrivateIntent::Resolve(bytes),
            command_id,
            true,
        )
        .await
    }

    pub(crate) async fn resolve_credential_without_inventory_wake(
        &self,
        account_id: &str,
        expected_revision: u64,
        bytes: Vec<u8>,
        command_id: &str,
    ) -> Result<CredentialStatus> {
        self.write_credential(
            account_id,
            expected_revision,
            PrivateIntent::Resolve(bytes),
            command_id,
            false,
        )
        .await
    }

    pub async fn restore_credential(
        &self,
        account_id: &str,
        expected_revision: u64,
        bytes: Vec<u8>,
        command_id: &str,
    ) -> Result<CredentialStatus> {
        self.write_credential(
            account_id,
            expected_revision,
            PrivateIntent::Restore(bytes),
            command_id,
            true,
        )
        .await
    }

    pub(crate) async fn restore_credential_without_inventory_wake(
        &self,
        account_id: &str,
        expected_revision: u64,
        bytes: Vec<u8>,
        command_id: &str,
    ) -> Result<CredentialStatus> {
        self.write_credential(
            account_id,
            expected_revision,
            PrivateIntent::Restore(bytes),
            command_id,
            false,
        )
        .await
    }

    pub async fn delete_credential(
        &self,
        account_id: &str,
        expected_revision: u64,
        command_id: &str,
    ) -> Result<CredentialStatus> {
        self.write_credential(
            account_id,
            expected_revision,
            PrivateIntent::Delete,
            command_id,
            false,
        )
        .await
    }

    async fn write_credential(
        &self,
        account_id: &str,
        expected_revision: u64,
        intent: PrivateIntent,
        command_id: &str,
        wake_inventory: bool,
    ) -> Result<CredentialStatus> {
        uuid(account_id)?;
        uuid(command_id)?;
        if let PrivateIntent::Put(bytes)
        | PrivateIntent::Resolve(bytes)
        | PrivateIntent::Restore(bytes) = &intent
        {
            credential_context(bytes)?;
        }
        let now = self.now_ms();
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            self.private_metadata_in(&tx, account_id).await?;
            let receipt = private_write_in(
                &tx,
                &PrivateWrite {
                    key: key(account_id),
                    command_id: command_id.into(),
                    expected_revision,
                    intent,
                },
            )
            .await?;
            let mut woke = false;
            if wake_inventory && receipt.changed && receipt.phase == PrivatePhase::Ready {
                woke = self
                    .wake_account_inventory_rules_in(&tx, account_id, now)
                    .await?;
            }
            let mut result = self.credential_state_in(&tx, account_id).await?;
            // The command's original receipt survives later edits. Sync status
            // always describes the currently committed projection.
            result.revision = receipt.revision;
            result.phase = match receipt.phase {
                PrivatePhase::Missing => CredentialPhase::Missing,
                PrivatePhase::Ready => CredentialPhase::Ready,
                PrivatePhase::Conflict => CredentialPhase::Conflict,
                PrivatePhase::Deleted => CredentialPhase::Deleted,
                PrivatePhase::Bootstrapping => CredentialPhase::Bootstrapping,
            }
            .into();
            result.present = receipt.phase == PrivatePhase::Ready;
            Ok(((result, woke), receipt.changed))
        }
        .await;
        let (status, woke) = self.finish_private(tx, result).await?;
        if woke {
            self.inventory_wake.notify_one();
        }
        Ok(status)
    }

    pub(crate) async fn wake_account_inventory_rules_in(
        &self,
        tx: &DatabaseTransaction,
        account_id: &str,
        now: i64,
    ) -> Result<bool> {
        use crate::account_inventory::{PublicationRule, schema::rule};
        use sea_orm::{ActiveModelTrait, IntoActiveModel};
        // Persist the credential revision that triggered this wake so an in-flight pull using
        // an older credential revision cannot clear the wake on completion.
        let record = read(tx, "account", account_id).await?;
        let Some(record::Value::Account(account)) = record.value else {
            return Err(Error::Schema);
        };
        let view = private_read_in(tx, &key(account_id)).await?;
        if view.phase == PrivatePhase::Ready && view.revision > 0 {
            let mut id_state = records::read_account_identity_state_in(tx, account_id)
                .await?
                .unwrap_or_else(|| {
                    records::AccountIdentityState::empty(account_id, &account.provider)
                });
            if id_state.mismatched_credential_revision == Some(view.revision) {
                return Ok(false);
            }
            if view.revision > id_state.wake_credential_revision {
                id_state.wake_credential_revision = view.revision;
                records::upsert_account_identity_state_in(tx, &id_state).await?;
            }
        }
        let rows = rule::Entity::find()
            .filter(rule::Column::AccountId.eq(account_id))
            .all(tx)
            .await?;
        let mut woke = false;
        for row in rows {
            let parsed: PublicationRule =
                serde_json::from_slice(&row.payload).map_err(|_| Error::Schema)?;
            if !parsed.enabled || parsed.pull.is_none() {
                continue;
            }
            // Refreshing credentials cannot release a provider-imposed hold.
            // The wake revision remains visible to the next due claim.
            if row.last_pull.as_deref() == Some(retry::RATE_LIMITED)
                && row.next_pull_at_ms.is_some_and(|due| due > now)
            {
                continue;
            }
            if records::has_association_conflict_for_rule_in(tx, account_id, &row.collection)
                .await?
            {
                continue;
            }
            if row.next_pull_at_ms.is_none_or(|due| due > now) {
                let mut update = row.into_active_model();
                update.next_pull_at_ms = Set(Some(now));
                update.update(tx).await?;
                woke = true;
            } else if row.pull_command.is_some() {
                // In-flight pull is active; persisted `wake_credential_revision` ensures
                // `complete_inventory_pull` schedules an immediate follow-up pull.
                woke = true;
            }
        }
        Ok(woke)
    }

    pub(crate) async fn wake_account_inventory(&self, account_id: &str) -> Result<bool> {
        uuid(account_id)?;
        let now = self.now_ms();
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            self.wake_account_inventory_rules_in(&tx, account_id, now)
                .await
        }
        .await;
        let woke = finish(tx, result).await?;
        if woke {
            self.inventory_wake.notify_one();
        }
        Ok(woke)
    }

    /// Resolve a route candidate for best-effort `whoami` auto-bind after credential save/refresh.
    pub(crate) async fn default_whoami_route(
        &self,
        account_id: &str,
        provider_id: &str,
    ) -> Result<Option<RouteChoice>> {
        use crate::account_inventory::{PublicationRule, schema::rule};
        let rules = rule::Entity::find()
            .filter(rule::Column::AccountId.eq(account_id))
            .order_by_asc(rule::Column::Collection)
            .all(&self.connection)
            .await?;
        for row in rules {
            if let Ok(parsed) = serde_json::from_slice::<PublicationRule>(&row.payload) {
                if let Some(auto) = parsed.auto_cancel
                    && auto.route.selection.is_some()
                {
                    return Ok(Some(auto.route));
                }
                if let Some(pull) = parsed.pull
                    && pull.route.selection.is_some()
                {
                    return Ok(Some(pull.route));
                }
            }
        }
        let route_rows = rows::Entity::find()
            .filter(rows::Column::Kind.eq("subscription-provider-route"))
            .filter(rows::Column::Provider.eq(provider_id))
            .order_by_asc(rows::Column::Id)
            .all(&self.connection)
            .await?;
        for row in route_rows {
            if let Ok(record) = from_row(row)
                && let Some(record::Value::SubscriptionProviderRoute(value)) = record.value
                && let Some(route) = value.route.into_option()
                && route.selection.is_some()
            {
                return Ok(Some(route));
            }
        }
        Ok(None)
    }

    /// Record that `whoami` confirmed the account's currently bound `remote_id` and clear any
    /// prior credential identity-mismatch marker.
    pub(crate) async fn record_whoami_verified(
        &self,
        account_id: ::uuid::Uuid,
        expected_account_revision: u64,
        expected_credential_revision: u64,
        remote_id: &str,
    ) -> Result<()> {
        text(remote_id, 1024)?;
        let account_id_str = account_id.to_string();
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let record = read(&tx, "account", &account_id_str).await?;
            if record.revision != expected_account_revision {
                return Err(Error::Conflict);
            }
            let Some(record::Value::Account(account)) = record.value else {
                return Err(Error::Schema);
            };
            if !account.enabled {
                return Err(Error::Conflict);
            }
            let view = private_read_in(&tx, &key(&account_id_str)).await?;
            if view.revision != expected_credential_revision || view.phase != PrivatePhase::Ready {
                return Err(Error::Conflict);
            }
            let mut id_state = records::read_account_identity_state_in(&tx, &account_id_str)
                .await?
                .unwrap_or_else(|| {
                    records::AccountIdentityState::empty(&account_id_str, &account.provider)
                });
            if id_state
                .bound_remote_id
                .as_deref()
                .unwrap_or(&account.remote_id)
                != remote_id
            {
                return Err(Error::Conflict);
            }
            if id_state.bound_remote_id.is_none() {
                records::check_login_owner_in(&tx, &account_id_str, &account.provider, remote_id)
                    .await?;
            }
            id_state.bound_remote_id = Some(remote_id.to_owned());
            if id_state
                .mismatched_credential_revision
                .is_some_and(|r| r <= view.revision)
            {
                id_state.mismatched_credential_revision = None;
            }
            records::upsert_account_identity_state_in(&tx, &id_state).await?;
            Ok(())
        }
        .await;
        finish(tx, result).await
    }

    /// Block execution for a credential revision whose live `whoami` remote identity does not
    /// match an already-bound account.
    pub(crate) async fn record_whoami_identity_mismatch(
        &self,
        account_id: ::uuid::Uuid,
        credential_revision: u64,
    ) -> Result<()> {
        if credential_revision == 0 {
            return Err(Error::Invalid("credential revision"));
        }
        let account_id_str = account_id.to_string();
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let record = read(&tx, "account", &account_id_str).await?;
            let Some(record::Value::Account(account)) = record.value else {
                return Err(Error::Schema);
            };
            let mut id_state = records::read_account_identity_state_in(&tx, &account_id_str)
                .await?
                .unwrap_or_else(|| {
                    records::AccountIdentityState::empty(&account_id_str, &account.provider)
                });
            id_state.mismatched_credential_revision = Some(credential_revision);
            records::upsert_account_identity_state_in(&tx, &id_state).await?;
            Ok(())
        }
        .await;
        finish(tx, result).await
    }

    /// Atomically bind `Account.remote_id` to a `whoami`-verified remote identity.
    /// Refuses with `Error::Conflict` if the account already has ANY prior verified identity
    /// binding, inventory observations/scopes/batches/rules/associations/readers, subscription
    /// runs or execution proofs, cancellations, auto-cancel reservations, pending effects,
    /// external operations, or private peer bindings (preventing silent account swap).
    pub(crate) async fn bind_account_remote_id(
        &self,
        account_id: ::uuid::Uuid,
        expected_account_revision: u64,
        expected_credential_revision: u64,
        new_remote_id: &str,
    ) -> Result<(u64, Option<String>)> {
        use crate::account_inventory::schema::{
            association, batch, cancellation, observation, rule, scope,
        };
        use sea_orm::{
            ActiveModelTrait, IntoActiveModel,
            sea_query::{Alias, Func, Query},
        };
        text(new_remote_id, 1024)?;
        let account_id_str = account_id.to_string();
        let tx = self.begin().await?;
        let result = async {
            let state = Self::lock(&tx).await?;
            let record = read(&tx, "account", &account_id_str).await?;
            if record.revision != expected_account_revision {
                return Err(Error::Conflict);
            }
            let Some(record::Value::Account(mut account)) = record.value else {
                return Err(Error::Schema);
            };
            if !account.enabled {
                return Err(Error::Disabled);
            }
            let view = private_read_in(&tx, &key(&account_id_str)).await?;
            if view.revision != expected_credential_revision
                || view.phase != PrivatePhase::Ready
                || view.state.binding != identity(&account)
            {
                return Err(Error::Conflict);
            }
            let existing_identity =
                records::read_account_identity_state_in(&tx, &account_id_str).await?;
            // The private registration key may differ from a previously verified
            // login. Matching that key must never replace the verified owner.
            if existing_identity
                .as_ref()
                .and_then(|state| state.bound_remote_id.as_deref())
                .is_some_and(|prior| prior != new_remote_id)
            {
                return Err(Error::Conflict);
            }
            if account.remote_id == new_remote_id {
                let mut id_state = existing_identity.unwrap_or_else(|| {
                    records::AccountIdentityState::empty(&account_id_str, &account.provider)
                });
                id_state.bound_remote_id = Some(new_remote_id.to_owned());
                if id_state.mismatched_credential_revision == Some(view.revision) {
                    id_state.mismatched_credential_revision = None;
                }
                records::upsert_account_identity_state_in(&tx, &id_state).await?;
                return Ok(((record.revision, None), false));
            }
            if existing_identity
                .as_ref()
                .and_then(|s| s.bound_remote_id.as_ref())
                .is_some()
            {
                return Err(Error::Conflict);
            }
            records::check_login_owner_in(&tx, &account_id_str, &account.provider, new_remote_id)
                .await?;
            // Fail closed if account already has ANY inventory, subscription, billing, or peer history.
            if observation::Entity::find()
                .filter(observation::Column::AccountId.eq(&account_id_str))
                .one(&tx)
                .await?
                .is_some()
                || association::Entity::find()
                    .filter(association::Column::AccountId.eq(&account_id_str))
                    .one(&tx)
                    .await?
                    .is_some()
                || scope::Entity::find()
                    .filter(scope::Column::AccountId.eq(&account_id_str))
                    .one(&tx)
                    .await?
                    .is_some()
                || rule::Entity::find()
                    .filter(rule::Column::AccountId.eq(&account_id_str))
                    .one(&tx)
                    .await?
                    .is_some()
                || crate::external::entities::operation::Entity::find()
                    .filter(
                        crate::external::entities::operation::Column::AccountId.eq(&account_id_str),
                    )
                    .one(&tx)
                    .await?
                    .is_some()
                || records::has_any_auto_cancel_for_account_in(&tx, &account_id_str).await?
                || records::has_any_pending_effect_for_account_in(&tx, &account_id_str).await?
                || records::has_any_subscription_ext_proof_for_account_in(&tx, &account_id_str)
                    .await?
                || !records::list_inventory_association_meta_for_account_in(
                    &tx,
                    &account_id_str,
                    None,
                )
                .await?
                .is_empty()
            {
                return Err(Error::Conflict);
            }
            let batches = batch::Entity::find().all(&tx).await?;
            for b in batches {
                if let Ok(receipt) =
                    serde_json::from_slice::<crate::account_inventory::BatchReceipt>(&b.receipt)
                    && receipt.account_id == account_id
                {
                    return Err(Error::Conflict);
                }
            }
            let sub_runs = entities::subscription_run::Entity::find().all(&tx).await?;
            for run_row in sub_runs {
                if let Ok(sel) = subscriptions::selectors(&run_row)
                    && sel.account_id.as_deref() == Some(account_id_str.as_str())
                {
                    return Err(Error::Conflict);
                }
            }
            let cancel_rows = cancellation::Entity::find().all(&tx).await?;
            for row in cancel_rows {
                if let Ok(review) =
                    serde_json::from_slice::<crate::account_inventory::BillingReview>(&row.payload)
                    && review.access.account.id == account_id
                {
                    return Err(Error::Conflict);
                }
            }
            // Refuse rebind if any additional private scope exists (e.g. `inventory-readers` grant).
            let extra_scope = tx
                .query_one(
                    Query::select()
                        .expr(Expr::value(1))
                        .from(Alias::new("weft_private_scope"))
                        .and_where(
                            Expr::col(Alias::new("app_id")).eq(crate::account_private::APP_ID),
                        )
                        .and_where(Expr::col(Alias::new("account_id")).eq(account_id_str.as_str()))
                        .and_where(
                            Expr::col(Alias::new("workspace_id"))
                                .ne(crate::account_private::WORKSPACE_ID),
                        )
                        .limit(1),
                )
                .await?;
            if extra_scope.is_some() {
                return Err(Error::Conflict);
            }
            let scope_query = Query::select()
                .column(Alias::new("id"))
                .from(Alias::new("weft_private_scope"))
                .and_where(Expr::col(Alias::new("app_id")).eq(crate::account_private::APP_ID))
                .and_where(
                    Expr::col(Alias::new("workspace_id")).eq(crate::account_private::WORKSPACE_ID),
                )
                .and_where(Expr::col(Alias::new("account_id")).eq(account_id_str.as_str()))
                .to_owned();
            let scope_row = tx.query_one(&scope_query).await?.ok_or(Error::Schema)?;
            let scope_id: String = scope_row.try_get("", "id")?;
            for table in ["weft_private_grant", "weft_private_pair_binding"] {
                let exists = tx
                    .query_one(
                        Query::select()
                            .expr(Expr::value(1))
                            .from(Alias::new(table))
                            .and_where(Expr::col(Alias::new("scope_id")).eq(scope_id.as_str()))
                            .limit(1),
                    )
                    .await?;
                if exists.is_some() {
                    return Err(Error::Conflict);
                }
            }
            let pull_exists_query = if tx.get_database_backend() == DbBackend::Sqlite {
                Query::select()
                    .expr(Expr::value(1))
                    .from(Alias::new("sqlite_schema"))
                    .and_where(Expr::col(Alias::new("name")).eq("weft_private_pull_binding"))
                    .to_owned()
            } else {
                Query::select()
                    .expr(Expr::value(1))
                    .from((Alias::new("information_schema"), Alias::new("tables")))
                    .and_where(
                        Expr::col(Alias::new("table_schema"))
                            .eq(Func::cust(Alias::new("current_schema"))),
                    )
                    .and_where(Expr::col(Alias::new("table_name")).eq("weft_private_pull_binding"))
                    .to_owned()
            };
            if tx.query_one(&pull_exists_query).await?.is_some() {
                let pull_bound = tx
                    .query_one(
                        Query::select()
                            .expr(Expr::value(1))
                            .from(Alias::new("weft_private_pull_binding"))
                            .and_where(Expr::col(Alias::new("scope_id")).eq(scope_id.as_str()))
                            .limit(1),
                    )
                    .await?;
                if pull_bound.is_some() {
                    return Err(Error::Conflict);
                }
            }

            let previous_remote_id = account.remote_id.clone();
            account.remote_id = new_remote_id.to_owned();
            let command_id = ::uuid::Uuid::now_v7().to_string();
            let mut next_record = Record {
                revision: 0,
                value: Some(record::Value::Account(account.clone())),
                ..Default::default()
            };
            let record_identity = validate::record(&mut next_record)?;
            let mutation = Mutation {
                command_id: command_id.clone(),
                expected_revision: record.revision,
                record: Some(next_record.clone()).into(),
                ..Default::default()
            };
            let mutation_bytes = encode(&mutation)?;
            let mutation_digest = blake3::hash(&mutation_bytes).to_hex().to_string();
            let next_sequence = state.sequence.checked_add(1).ok_or(Error::Capacity)?;
            let next_revision = record.revision.checked_add(1).ok_or(Error::Capacity)?;
            next_record.revision = next_revision;
            let row = rows::Entity::find_by_id(&account_id_str)
                .one(&tx)
                .await?
                .ok_or(Error::Schema)?;
            let mut update = row.into_active_model();
            update.remote_key = Set(record_identity.remote_key);
            update.revision = Set(i64::try_from(next_revision).map_err(|_| Error::Capacity)?);
            update.payload = Set(encode(&next_record)?);
            update.update(&tx).await?;
            let receipt_value = Receipt {
                command_id: command_id.clone(),
                sequence: next_sequence as u64,
                record: Some(next_record).into(),
                ..Default::default()
            };
            receipt::Entity::insert(receipt::ActiveModel {
                command_id: Set(command_id),
                digest: Set(mutation_digest),
                sequence: Set(next_sequence),
                mutation: Set(mutation_bytes),
                result: Set(encode(&receipt_value)?),
            })
            .exec_without_returning(&tx)
            .await?;
            metadata::Entity::update_many()
                .col_expr(metadata::Column::Sequence, Expr::val(next_sequence))
                .filter(metadata::Column::Id.eq(1))
                .exec(&tx)
                .await?;

            // Keep weft_private_scope and weft_private_value bindings consistent.
            tx.execute(
                Query::update()
                    .table(Alias::new("weft_private_scope"))
                    .value(Alias::new("remote_id"), new_remote_id)
                    .and_where(Expr::col(Alias::new("id")).eq(scope_id.as_str())),
            )
            .await?;
            let mut next_state = view.state;
            next_state.binding.remote_id = new_remote_id.to_owned();
            let next_digest = weft_account_private::state_digest(&next_state)?;
            let next_state_bytes = serde_json::to_vec(&next_state).map_err(|_| Error::Schema)?;
            tx.execute(
                Query::update()
                    .table(Alias::new("weft_private_value"))
                    .value(Alias::new("digest"), next_digest)
                    .value(Alias::new("state"), next_state_bytes)
                    .and_where(Expr::col(Alias::new("scope_id")).eq(scope_id.as_str()))
                    .and_where(
                        Expr::col(Alias::new("resource"))
                            .eq(crate::account_private::CREDENTIAL_RESOURCE),
                    ),
            )
            .await?;

            let verified = private_read_in(&tx, &key(&account_id_str)).await?;
            if verified.state.binding != identity(&account) {
                return Err(Error::Schema);
            }
            let _ = read(&tx, "account", &account_id_str).await?;
            let mut id_state = existing_identity.unwrap_or_else(|| {
                records::AccountIdentityState::empty(&account_id_str, &account.provider)
            });
            id_state.bound_remote_id = Some(new_remote_id.to_owned());
            if id_state.mismatched_credential_revision == Some(view.revision) {
                id_state.mismatched_credential_revision = None;
            }
            records::upsert_account_identity_state_in(&tx, &id_state).await?;
            Ok(((next_revision, Some(previous_remote_id)), true))
        }
        .await;
        self.finish_private(tx, result).await
    }

    pub async fn credential_state(&self, account_id: &str) -> Result<CredentialStatus> {
        uuid(account_id)?;
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            self.credential_state_in(&tx, account_id).await
        }
        .await;
        finish(tx, result).await
    }

    pub(crate) async fn private_metadata_in(
        &self,
        tx: &DatabaseTransaction,
        account_id: &str,
    ) -> Result<PrivateMetadata> {
        let account = read(tx, "account", account_id).await?;
        let Some(record::Value::Account(account)) = account.value else {
            return Err(Error::Schema);
        };
        let metadata = private_metadata_in(tx, &key(account_id)).await?;
        if metadata.binding != identity(&account) {
            return Err(PrivateError::BindingMismatch.into());
        }
        Ok(metadata)
    }

    pub(super) async fn credential_state_in(
        &self,
        tx: &DatabaseTransaction,
        account_id: &str,
    ) -> Result<CredentialStatus> {
        let metadata = self.private_metadata_in(tx, account_id).await?;
        let progress = private_progress_in(tx, &key(account_id)).await?;
        let mut out = status(&metadata, &progress);
        if out.present
            && records::read_account_identity_state_in(tx, account_id)
                .await?
                .and_then(|s| s.mismatched_credential_revision)
                == Some(out.revision)
        {
            out.present = false;
            out.phase = CredentialPhase::Conflict.into();
        }
        Ok(out)
    }

    /// Caller retains the original metadata lock through revision admission.
    pub(crate) async fn credential_snapshot_in(
        &self,
        tx: &DatabaseTransaction,
        account_id: &str,
        provider: &str,
    ) -> Result<CredentialSnapshot> {
        let (account_revision, _account, view) =
            self.credential_view_in(tx, account_id, provider).await?;
        Ok(CredentialSnapshot {
            account_revision,
            credential_revision: view.revision,
            payload: credential_payload(&view)?,
        })
    }

    async fn credential_view_in(
        &self,
        tx: &DatabaseTransaction,
        account_id: &str,
        provider: &str,
    ) -> Result<(u64, Account, LocalPrivateView)> {
        uuid(account_id)?;
        let record = read(tx, "account", account_id).await?;
        let account_revision = record.revision;
        let Some(record::Value::Account(account)) = record.value else {
            return Err(Error::Schema);
        };
        if account.provider != provider {
            return Err(Error::Conflict);
        }
        if !account.enabled {
            return Err(Error::Disabled);
        }
        let view = private_read_in(tx, &key(account_id)).await?;
        if view.state.binding != identity(&account) {
            return Err(PrivateError::BindingMismatch.into());
        }
        if view.phase == PrivatePhase::Ready
            && records::read_account_identity_state_in(tx, account_id)
                .await?
                .and_then(|s| s.mismatched_credential_revision)
                == Some(view.revision)
        {
            return Err(Error::Conflict);
        }
        Ok((account_revision, *account, view))
    }

    /// Inventory requests and execution proofs share the confirmed login.
    /// Private credential binding still uses the registered account unchanged.
    pub(crate) async fn inventory_remote_id_in(
        tx: &DatabaseTransaction,
        account: &Account,
    ) -> Result<String> {
        if let Some(state) = records::read_account_identity_state_in(tx, &account.id).await? {
            if state.provider_id != account.provider || state.account_id != account.id {
                return Err(Error::Conflict);
            }
            if let Some(verified) = state.bound_remote_id {
                return Ok(verified);
            }
        }
        Ok(account.remote_id.clone())
    }

    /// Bind a local subscription's revision to the exact private view used by its attempt.
    /// Missing/deleted/conflicting views also have a revision, captured before checking readiness.
    pub(crate) async fn attempt_credentials(
        &self,
        account: &str,
        provider: &str,
        local_subscription_command: Option<&str>,
        observed: &std::sync::OnceLock<u64>,
    ) -> Result<Vec<u8>> {
        use entities::subscription_runtime as runtime;
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let (_, account_record, view) = self.credential_view_in(&tx, account, provider).await?;
            if let Some(command) = local_subscription_command {
                let revision = i64::try_from(view.revision).map_err(|_| Error::Schema)?;
                let Some(state) = runtime::Entity::find()
                    .filter(runtime::Column::ActiveCommandId.eq(command))
                    .one(&tx)
                    .await?
                else {
                    return Err(Error::Conflict);
                };
                let updated = runtime::Entity::update_many()
                    .col_expr(
                        runtime::Column::PausedCredentialRevision,
                        Expr::val(revision),
                    )
                    .filter(runtime::Column::ActiveCommandId.eq(command))
                    .exec(&tx)
                    .await?;
                if updated.rows_affected != 1 {
                    return Err(Error::Conflict);
                }
                if view.revision > 0 && view.phase == PrivatePhase::Ready {
                    let mut ext = records::read_subscription_ext_in(
                        &tx,
                        &state.workspace_id,
                        &state.provider_id,
                        &state.subscription_item_id,
                    )
                    .await?
                    .unwrap_or_else(|| {
                        records::SubscriptionRuntimeExt::empty(
                            &state.workspace_id,
                            &state.provider_id,
                            &state.subscription_item_id,
                        )
                    });
                    ext.active_run_proof = Some(records::ActiveRunCredentialProof {
                        command_id: command.to_owned(),
                        account_id: account_record.id.clone(),
                        credential_revision: view.revision,
                        remote_account_key: Self::inventory_remote_id_in(&tx, &account_record)
                            .await?,
                    });
                    records::upsert_subscription_ext_in(&tx, &ext).await?;
                }
            }
            Ok(view)
        }
        .await;
        let view = finish(tx, result).await?;
        observed.set(view.revision).map_err(|_| Error::Conflict)?;
        credential_payload(&view)
    }

    /// Read a validated, ready account record + credential snapshot + revision for
    /// host-bound authenticated `LookupMetadata` execution.
    pub(crate) async fn account_lookup_snapshot(
        &self,
        account_id: &str,
        provider: &str,
    ) -> Result<(u64, Account, u64, Vec<u8>)> {
        let tx = self.begin().await?;
        let res = async {
            Self::lock(&tx).await?;
            let (account_revision, account, view) =
                self.credential_view_in(&tx, account_id, provider).await?;
            let payload = credential_payload(&view)?;
            Ok((account_revision, account, view.revision, payload))
        }
        .await;
        finish(tx, res).await
    }

    #[cfg(test)]
    pub(crate) async fn credentials(&self, account_id: &str, provider: &str) -> Result<Vec<u8>> {
        Ok(self
            .credential_snapshot(account_id, provider)
            .await?
            .payload)
    }

    pub(crate) async fn credential_snapshot(
        &self,
        account_id: &str,
        provider: &str,
    ) -> Result<CredentialSnapshot> {
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            self.credential_snapshot_in(&tx, account_id, provider).await
        }
        .await;
        finish(tx, result).await
    }
}

fn credential_payload(view: &LocalPrivateView) -> Result<Vec<u8>> {
    require_ready(view.phase)?;
    let payload = view.ready_payload().ok_or(Error::Schema)?;
    credential_context(payload)?;
    Ok(payload.to_vec())
}
