//! Schema v17 zero-DDL extension records persisted in `trove_management_record`.
//!
//! All internal record kinds reuse the existing `trove_management_identity`
//! unique index `(kind, workspace, provider, remote_key)` and commit in the
//! same SQL transaction as their primary subscription/inventory tables.
use super::{
    entities::{record as rows, subscription_runtime as states},
    *,
};
use serde::{Deserialize, Serialize};
use trove_core::library::catalog::{
    SubscriptionFilters, SubscriptionInitialWindow, canonical_rfc3339_utc,
};

pub const KIND_SUBSCRIPTION_RUNTIME_EXT: &str = "subscription-runtime-ext";
pub const KIND_INVENTORY_ASSOCIATION_META: &str = "inventory-association-meta";
pub const KIND_INVENTORY_AUTO_CANCEL: &str = "inventory-auto-cancel";

const MAX_EXT_RECORD_BYTES: usize = 64 * 1024;
const EXT_VERSION: u32 = 1;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PendingFilterRebind {
    pub command_id: String,
    pub target_revision: u64,
    pub previous_filters: SubscriptionFilters,
    pub next_filters: SubscriptionFilters,
    #[serde(default)]
    pub catalog_committed: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SubscriptionRuntimeExt {
    pub version: u32,
    pub subscription_item_id: String,
    pub workspace_id: String,
    pub provider_id: String,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub initial_window_frozen: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub frozen_initial_window: Option<SubscriptionInitialWindow>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub initial_after: Option<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub head_only: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub committed_filters: Option<SubscriptionFilters>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending_filter_rebind: Option<PendingFilterRebind>,
}

impl SubscriptionRuntimeExt {
    pub(crate) fn empty(workspace_id: &str, provider_id: &str, subscription_item_id: &str) -> Self {
        Self {
            version: EXT_VERSION,
            subscription_item_id: subscription_item_id.into(),
            workspace_id: workspace_id.into(),
            provider_id: provider_id.into(),
            initial_window_frozen: false,
            frozen_initial_window: None,
            initial_after: None,
            head_only: false,
            committed_filters: None,
            pending_filter_rebind: None,
        }
    }

    pub(crate) fn validate(&self) -> Result<()> {
        if self.version != EXT_VERSION {
            return Err(Error::Schema);
        }
        uuid(&self.subscription_item_id)?;
        text(&self.workspace_id, 256)?;
        text(&self.provider_id, 128)?;
        if self.head_only && self.initial_after.is_some() {
            return Err(Error::Schema);
        }
        if (self.head_only || self.initial_after.is_some() || self.frozen_initial_window.is_some())
            && !self.initial_window_frozen
        {
            return Err(Error::Schema);
        }
        if let Some(window) = &self.frozen_initial_window {
            window.validate().map_err(|_| Error::Schema)?;
        }
        if let Some(after) = &self.initial_after {
            let canonical = canonical_rfc3339_utc(after).map_err(|_| Error::Schema)?;
            if canonical != *after {
                return Err(Error::Schema);
            }
        }
        if let Some(rebind) = &self.pending_filter_rebind {
            uuid(&rebind.command_id)?;
            if rebind.target_revision == 0 {
                return Err(Error::Schema);
            }
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum InventoryAssociationOwnership {
    RuleCreated,
    Reused,
    AccountConflict,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InventoryAssociationMeta {
    pub version: u32,
    pub workspace_id: String,
    pub provider_id: String,
    pub account_id: String,
    pub collection: String,
    pub rule_revision: u64,
    pub target: String,
    pub target_key: String,
    pub item_id: String,
    pub created_config_revision: u64,
    pub ownership: InventoryAssociationOwnership,
    pub conflict: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub conflicting_account_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub display_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub author_username: Option<String>,
}

impl InventoryAssociationMeta {
    pub fn validate(&self) -> Result<()> {
        if self.version != EXT_VERSION {
            return Err(Error::Schema);
        }
        text(&self.workspace_id, 256)?;
        text(&self.provider_id, 128)?;
        uuid(&self.account_id)?;
        crate::account_inventory::collection_id(&self.collection)?;
        text(&self.target, 128)?;
        text(&self.target_key, 2048)?;
        uuid(&self.item_id)?;
        if self.created_config_revision == 0 {
            return Err(Error::Schema);
        }
        if self.ownership == InventoryAssociationOwnership::AccountConflict && !self.conflict {
            return Err(Error::Schema);
        }
        if let Some(conflict_account) = &self.conflicting_account_id {
            uuid(conflict_account)?;
        }
        if let Some(name) = &self.display_name {
            text(name, 512)?;
        }
        if let Some(username) = &self.author_username {
            text(username, 256)?;
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AutoCancelState {
    Scheduled,
    Pulling,
    Reviewing,
    PendingVerification,
    Completed,
    Revoked,
    Alerted,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InventoryAutoCancelReservation {
    pub version: u32,
    pub account_id: String,
    pub provider_id: String,
    pub remote_account_key: String,
    pub target_key: String,
    pub plan_key: String,
    pub billing_cycle_at_ms: i64,
    pub credential_revision: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subscription_item_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_config_revision: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cancellation_effect: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub confirm_command_id: Option<String>,
    pub state: AutoCancelState,
}

impl InventoryAutoCancelReservation {
    pub fn validate(&self) -> Result<()> {
        if self.version != EXT_VERSION {
            return Err(Error::Schema);
        }
        uuid(&self.account_id)?;
        text(&self.provider_id, 128)?;
        text(&self.remote_account_key, 1024)?;
        text(&self.target_key, 2048)?;
        text(&self.plan_key, 2048)?;
        if self.billing_cycle_at_ms <= 0 || self.credential_revision == 0 {
            return Err(Error::Schema);
        }
        if let Some(item_id) = &self.subscription_item_id {
            uuid(item_id)?;
        }
        if self.expected_config_revision == Some(0) {
            return Err(Error::Schema);
        }
        if let Some(effect) = &self.cancellation_effect {
            text(effect, 64)?;
        }
        if let Some(reason) = &self.reason_id {
            text(reason, 128)?;
        }
        if let Some(command_id) = &self.confirm_command_id {
            uuid(command_id)?;
        }
        Ok(())
    }
}

pub(crate) fn is_internal_kind(kind: &str) -> bool {
    matches!(
        kind,
        KIND_SUBSCRIPTION_RUNTIME_EXT
            | KIND_INVENTORY_ASSOCIATION_META
            | KIND_INVENTORY_AUTO_CANCEL
    )
}

fn row_id(kind: &str, workspace: &str, provider: &str, remote_key: &str) -> String {
    let encoded =
        serde_json::to_vec(&(kind, workspace, provider, remote_key)).expect("ext row key");
    format!("ext:{kind}:{}", blake3::hash(&encoded).to_hex())
}

fn encode_ext<T: Serialize>(value: &T) -> Result<Vec<u8>> {
    let bytes = serde_json::to_vec(value).map_err(|_| Error::Schema)?;
    if bytes.len() > MAX_EXT_RECORD_BYTES {
        return Err(Error::Capacity);
    }
    Ok(bytes)
}

fn decode_ext<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> Result<T> {
    if bytes.len() > MAX_EXT_RECORD_BYTES {
        return Err(Error::Schema);
    }
    serde_json::from_slice(bytes).map_err(|_| Error::Schema)
}

async fn upsert_ext_in<T: Serialize>(
    tx: &DatabaseTransaction,
    kind: &str,
    workspace: &str,
    provider: &str,
    remote_key: &str,
    value: &T,
) -> Result<()> {
    let id = row_id(kind, workspace, provider, remote_key);
    let existing = rows::Entity::find_by_id(&id).one(tx).await?;
    let next_revision = existing
        .as_ref()
        .map_or(0i64, |row| row.revision)
        .checked_add(1)
        .ok_or(Error::Capacity)?;
    let model = rows::ActiveModel {
        id: Set(id),
        kind: Set(kind.into()),
        workspace: Set(workspace.into()),
        provider: Set(provider.into()),
        remote_key: Set(remote_key.into()),
        revision: Set(next_revision),
        payload: Set(encode_ext(value)?),
    };
    rows::Entity::insert(model)
        .on_conflict(
            OnConflict::column(rows::Column::Id)
                .update_columns([rows::Column::Revision, rows::Column::Payload])
                .to_owned(),
        )
        .exec_without_returning(tx)
        .await?;
    Ok(())
}

async fn read_ext_in<T: serde::de::DeserializeOwned>(
    db: &impl ConnectionTrait,
    kind: &str,
    workspace: &str,
    provider: &str,
    remote_key: &str,
) -> Result<Option<T>> {
    let id = row_id(kind, workspace, provider, remote_key);
    let Some(row) = rows::Entity::find_by_id(&id).one(db).await? else {
        return Ok(None);
    };
    if row.kind != kind
        || row.workspace != workspace
        || row.provider != provider
        || row.remote_key != remote_key
        || row.revision <= 0
    {
        return Err(Error::Schema);
    }
    Ok(Some(decode_ext(&row.payload)?))
}

async fn delete_ext_in(
    tx: &DatabaseTransaction,
    kind: &str,
    workspace: &str,
    provider: &str,
    remote_key: &str,
) -> Result<()> {
    let id = row_id(kind, workspace, provider, remote_key);
    rows::Entity::delete_by_id(id).exec(tx).await?;
    Ok(())
}

pub(crate) async fn read_subscription_ext_in(
    db: &impl ConnectionTrait,
    workspace: &str,
    provider: &str,
    subscription_item_id: &str,
) -> Result<Option<SubscriptionRuntimeExt>> {
    let value: Option<SubscriptionRuntimeExt> = read_ext_in(
        db,
        KIND_SUBSCRIPTION_RUNTIME_EXT,
        workspace,
        provider,
        subscription_item_id,
    )
    .await?;
    if let Some(ext) = &value {
        ext.validate()?;
    }
    Ok(value)
}

pub(crate) async fn upsert_subscription_ext_in(
    tx: &DatabaseTransaction,
    ext: &SubscriptionRuntimeExt,
) -> Result<()> {
    ext.validate()?;
    upsert_ext_in(
        tx,
        KIND_SUBSCRIPTION_RUNTIME_EXT,
        &ext.workspace_id,
        &ext.provider_id,
        &ext.subscription_item_id,
        ext,
    )
    .await
}

pub(crate) fn inventory_association_remote_key(
    account_id: &str,
    collection: &str,
    target: &str,
) -> String {
    let encoded = serde_json::to_vec(&(
        "inventory-association-meta.v1",
        account_id,
        collection,
        target,
    ))
    .expect("association remote key");
    blake3::hash(&encoded).to_hex().to_string()
}

pub(crate) async fn read_inventory_association_meta_in(
    db: &impl ConnectionTrait,
    workspace: &str,
    provider: &str,
    account_id: &str,
    collection: &str,
    target: &str,
) -> Result<Option<InventoryAssociationMeta>> {
    let remote_key = inventory_association_remote_key(account_id, collection, target);
    let value: Option<InventoryAssociationMeta> = read_ext_in(
        db,
        KIND_INVENTORY_ASSOCIATION_META,
        workspace,
        provider,
        &remote_key,
    )
    .await?;
    if let Some(meta) = &value {
        meta.validate()?;
    }
    Ok(value)
}

pub(crate) async fn upsert_inventory_association_meta_in(
    tx: &DatabaseTransaction,
    meta: &InventoryAssociationMeta,
) -> Result<()> {
    meta.validate()?;
    let remote_key =
        inventory_association_remote_key(&meta.account_id, &meta.collection, &meta.target);
    upsert_ext_in(
        tx,
        KIND_INVENTORY_ASSOCIATION_META,
        &meta.workspace_id,
        &meta.provider_id,
        &remote_key,
        meta,
    )
    .await
}

pub(crate) async fn delete_inventory_association_meta_in(
    tx: &DatabaseTransaction,
    workspace: &str,
    provider: &str,
    account_id: &str,
    collection: &str,
    target: &str,
) -> Result<()> {
    let remote_key = inventory_association_remote_key(account_id, collection, target);
    delete_ext_in(
        tx,
        KIND_INVENTORY_ASSOCIATION_META,
        workspace,
        provider,
        &remote_key,
    )
    .await
}

pub(crate) async fn list_inventory_association_meta_for_account_in(
    db: &impl ConnectionTrait,
    account_id: &str,
    collection: Option<&str>,
) -> Result<Vec<InventoryAssociationMeta>> {
    let rows = rows::Entity::find()
        .filter(rows::Column::Kind.eq(KIND_INVENTORY_ASSOCIATION_META))
        .order_by_asc(rows::Column::Id)
        .all(db)
        .await?;
    let mut output = Vec::new();
    for row in rows {
        let meta: InventoryAssociationMeta = decode_ext(&row.payload)?;
        meta.validate()?;
        if meta.account_id == account_id
            && collection.is_none_or(|expected| meta.collection == expected)
        {
            output.push(meta);
        }
    }
    Ok(output)
}

pub(crate) async fn has_association_conflict_for_rule_in(
    db: &impl ConnectionTrait,
    account_id: &str,
    collection: &str,
) -> Result<bool> {
    Ok(
        list_inventory_association_meta_for_account_in(db, account_id, Some(collection))
            .await?
            .into_iter()
            .any(|meta| meta.conflict),
    )
}

pub(crate) async fn has_association_conflict_for_target_in(
    db: &impl ConnectionTrait,
    account_id: &str,
    provider_id: &str,
    target_key: &str,
) -> Result<bool> {
    let rows = rows::Entity::find()
        .filter(rows::Column::Kind.eq(KIND_INVENTORY_ASSOCIATION_META))
        .filter(rows::Column::Provider.eq(provider_id))
        .order_by_asc(rows::Column::Id)
        .all(db)
        .await?;
    for row in rows {
        let meta: InventoryAssociationMeta = decode_ext(&row.payload)?;
        meta.validate()?;
        if meta.account_id == account_id && meta.target_key == target_key && meta.conflict {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Look up a verified `author_username` for a subscription from non-conflicting
/// inventory association metadata owned by the subscription's exact account.
pub(crate) async fn find_verified_author_username_in(
    db: &impl ConnectionTrait,
    workspace_id: &str,
    provider_id: &str,
    item_id: &str,
    account_id: &str,
) -> Result<Option<String>> {
    let rows = rows::Entity::find()
        .filter(rows::Column::Kind.eq(KIND_INVENTORY_ASSOCIATION_META))
        .filter(rows::Column::Workspace.eq(workspace_id))
        .filter(rows::Column::Provider.eq(provider_id))
        .order_by_asc(rows::Column::Id)
        .all(db)
        .await?;
    for row in rows {
        let meta: InventoryAssociationMeta = decode_ext(&row.payload)?;
        meta.validate()?;
        if meta.item_id == item_id
            && meta.account_id == account_id
            && !meta.conflict
            && let Some(username) = meta.author_username
        {
            return Ok(Some(username));
        }
    }
    Ok(None)
}

pub(crate) fn inventory_auto_cancel_remote_key(
    account_id: &str,
    target_key: &str,
    plan_key: &str,
    billing_cycle_at_ms: i64,
) -> String {
    let encoded = serde_json::to_vec(&(
        "inventory-auto-cancel.v1",
        account_id,
        target_key,
        plan_key,
        billing_cycle_at_ms,
    ))
    .expect("auto-cancel remote key");
    blake3::hash(&encoded).to_hex().to_string()
}

pub(crate) async fn read_inventory_auto_cancel_in(
    db: &impl ConnectionTrait,
    workspace: &str,
    provider: &str,
    account_id: &str,
    target_key: &str,
    plan_key: &str,
    billing_cycle_at_ms: i64,
) -> Result<Option<InventoryAutoCancelReservation>> {
    let remote_key =
        inventory_auto_cancel_remote_key(account_id, target_key, plan_key, billing_cycle_at_ms);
    let value: Option<InventoryAutoCancelReservation> = read_ext_in(
        db,
        KIND_INVENTORY_AUTO_CANCEL,
        workspace,
        provider,
        &remote_key,
    )
    .await?;
    if let Some(reservation) = &value {
        reservation.validate()?;
    }
    Ok(value)
}

pub(crate) async fn upsert_inventory_auto_cancel_in(
    tx: &DatabaseTransaction,
    workspace: &str,
    reservation: &InventoryAutoCancelReservation,
) -> Result<()> {
    reservation.validate()?;
    let remote_key = inventory_auto_cancel_remote_key(
        &reservation.account_id,
        &reservation.target_key,
        &reservation.plan_key,
        reservation.billing_cycle_at_ms,
    );
    upsert_ext_in(
        tx,
        KIND_INVENTORY_AUTO_CANCEL,
        workspace,
        &reservation.provider_id,
        &remote_key,
        reservation,
    )
    .await
}

pub(crate) async fn delete_inventory_auto_cancel_in(
    tx: &DatabaseTransaction,
    workspace: &str,
    provider: &str,
    account_id: &str,
    target_key: &str,
    plan_key: &str,
    billing_cycle_at_ms: i64,
) -> Result<()> {
    let remote_key =
        inventory_auto_cancel_remote_key(account_id, target_key, plan_key, billing_cycle_at_ms);
    delete_ext_in(
        tx,
        KIND_INVENTORY_AUTO_CANCEL,
        workspace,
        provider,
        &remote_key,
    )
    .await
}

impl ManagementStore {
    /// Persist a reserved auto-cancel schedule entry (Schema v17 zero-DDL helper for W3-A).
    pub async fn upsert_inventory_auto_cancel(
        &self,
        workspace: &str,
        reservation: &InventoryAutoCancelReservation,
    ) -> Result<()> {
        if !workspace.is_empty() {
            text(workspace, 256)?;
        }
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            upsert_inventory_auto_cancel_in(&tx, workspace, reservation).await
        }
        .await;
        finish(tx, result).await
    }

    pub async fn read_inventory_auto_cancel(
        &self,
        workspace: &str,
        provider: &str,
        account_id: &str,
        target_key: &str,
        plan_key: &str,
        billing_cycle_at_ms: i64,
    ) -> Result<Option<InventoryAutoCancelReservation>> {
        read_inventory_auto_cancel_in(
            &self.connection,
            workspace,
            provider,
            account_id,
            target_key,
            plan_key,
            billing_cycle_at_ms,
        )
        .await
    }

    pub async fn delete_inventory_auto_cancel(
        &self,
        workspace: &str,
        provider: &str,
        account_id: &str,
        target_key: &str,
        plan_key: &str,
        billing_cycle_at_ms: i64,
    ) -> Result<()> {
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            delete_inventory_auto_cancel_in(
                &tx,
                workspace,
                provider,
                account_id,
                target_key,
                plan_key,
                billing_cycle_at_ms,
            )
            .await
        }
        .await;
        finish(tx, result).await
    }

    pub async fn list_inventory_association_meta(
        &self,
        account_id: &str,
        collection: Option<&str>,
    ) -> Result<Vec<InventoryAssociationMeta>> {
        uuid(account_id)?;
        if let Some(collection) = collection {
            crate::account_inventory::collection_id(collection)?;
        }
        list_inventory_association_meta_for_account_in(&self.connection, account_id, collection)
            .await
    }
}

pub(super) async fn validate_offline_row(
    connection: &impl ConnectionTrait,
    row: &rows::Model,
) -> Result<()> {
    if row.revision <= 0 {
        return Err(Error::Schema);
    }
    let expected_id = row_id(&row.kind, &row.workspace, &row.provider, &row.remote_key);
    if row.id != expected_id {
        return Err(Error::Schema);
    }
    match row.kind.as_str() {
        KIND_SUBSCRIPTION_RUNTIME_EXT => {
            let ext: SubscriptionRuntimeExt = decode_ext(&row.payload)?;
            ext.validate()?;
            if ext.workspace_id != row.workspace
                || ext.provider_id != row.provider
                || ext.subscription_item_id != row.remote_key
            {
                return Err(Error::Schema);
            }
            let runtime = states::Entity::find_by_id(&ext.subscription_item_id)
                .one(connection)
                .await?
                .ok_or(Error::Schema)?;
            if runtime.workspace_id != ext.workspace_id || runtime.provider_id != ext.provider_id {
                return Err(Error::Schema);
            }
            Ok(())
        }
        KIND_INVENTORY_ASSOCIATION_META => {
            let meta: InventoryAssociationMeta = decode_ext(&row.payload)?;
            meta.validate()?;
            let expected_remote =
                inventory_association_remote_key(&meta.account_id, &meta.collection, &meta.target);
            if meta.workspace_id != row.workspace
                || meta.provider_id != row.provider
                || expected_remote != row.remote_key
            {
                return Err(Error::Schema);
            }
            let assoc = crate::account_inventory::schema::association::Entity::find_by_id((
                meta.account_id.clone(),
                meta.collection.clone(),
                meta.target.clone(),
            ))
            .one(connection)
            .await?
            .ok_or(Error::Schema)?;
            if assoc.workspace_id != meta.workspace_id || assoc.item_id != meta.item_id {
                return Err(Error::Schema);
            }
            Ok(())
        }
        KIND_INVENTORY_AUTO_CANCEL => {
            let reservation: InventoryAutoCancelReservation = decode_ext(&row.payload)?;
            reservation.validate()?;
            let expected_remote = inventory_auto_cancel_remote_key(
                &reservation.account_id,
                &reservation.target_key,
                &reservation.plan_key,
                reservation.billing_cycle_at_ms,
            );
            if reservation.provider_id != row.provider || expected_remote != row.remote_key {
                return Err(Error::Schema);
            }
            Ok(())
        }
        _ => Err(Error::Schema),
    }
}
