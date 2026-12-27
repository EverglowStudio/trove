pub(crate) mod binding_projection;
mod browser_credential;
#[cfg(test)]
mod browser_credential_contract;
mod browser_watch;
pub(crate) mod catalog_init;
mod credential;
#[cfg(test)]
mod credential_contract;
pub(crate) mod entities;
pub(crate) mod jobs;
mod named_uuid;
mod operations;
mod private_admin;
mod private_pull;
pub(crate) mod provider_calls;
pub(crate) mod quality;
pub(crate) mod records;
pub(crate) mod retry;
mod schema;
mod session;
pub(crate) mod subscriptions;
mod validate;
pub(crate) use jobs::{
    Binding, CaptureReplaySpec, CaptureWriteback, ReplayRouteSelection, decode_binding,
    encode_binding, job_key,
};

use crate::{Error, Result, api::*};
use entities::{metadata, receipt, record as rows};
use sea_orm::{
    ColumnTrait, ConnectionTrait, DatabaseConnection, DatabaseTransaction, DbBackend, EntityTrait,
    QueryFilter, QueryOrder, QuerySelect, Set,
    sea_query::{Expr, ExprTrait, OnConflict},
};
pub(crate) use validate::{
    credential_context, decode, encode, json_context, known_fields, node_id, text, uuid,
};
use weft_account_private::*;
use weft_ingest::jobs::JobBudget;
use weft_storage::ledger;

pub const MAX_PAGE: u32 = 128;
pub const MAX_RECORD_BYTES: usize = 8 * 1024;
pub const MAX_CONTEXT_BYTES: usize = 64 * 1024;

/// Private execution material. Only revisions and a digest may be persisted.
#[derive(PartialEq, Eq)]
pub(crate) struct CredentialSnapshot {
    pub(crate) account_revision: u64,
    pub(crate) credential_revision: u64,
    pub(crate) payload: Vec<u8>,
}

#[derive(Clone)]
pub(crate) struct HostPaths {
    pub(crate) logs: std::path::PathBuf,
    pub(crate) rolling_log_prefix: Option<&'static str>,
    pub(crate) cas: std::path::PathBuf,
    pub(crate) scratch: Option<crate::scratch::ScratchLocation>,
    pub(crate) database_volume_shared_path: Option<std::path::PathBuf>,
}

pub(crate) const BUILTIN: &str = "builtin";

pub(crate) struct ExecutionDefaults {
    pub plugins: std::collections::BTreeMap<String, String>,
    // A missing selected executor keeps management available for repair. Reject
    // new bindings until an operator explicitly selects a healthy generation.
    pub executor: Option<String>,
}

pub(crate) fn executor(defaults: Option<&ExecutionDefaults>) -> Result<String> {
    match defaults {
        None => Ok(BUILTIN.to_owned()),
        Some(selection) => selection.executor.clone().ok_or(Error::Conflict),
    }
}

/// Borrows the platform pools. It does not close the database or start workers.
#[cfg(test)]
pub(crate) type CompactionTestHook = Box<dyn FnMut(&str) -> Option<Error> + Send>;

#[derive(Clone)]
pub struct ManagementStore {
    pub(crate) connection: DatabaseConnection,
    // Only for unlocked scheduler candidates. Rechecks and writes use the primary.
    pub(crate) poll_connection: DatabaseConnection,
    pub(crate) publication_jobs: Option<weft_ingest::jobs::JobStore>,
    pub(crate) platform: Option<std::sync::Arc<weft_storage::Store>>,
    pub(crate) writer_fence: std::sync::Arc<std::sync::RwLock<weft_storage::WriterFence>>,
    pub(crate) node_id: String,
    owner: Option<std::sync::Weak<weft_core::service::Owner>>,
    fixed_routes: std::sync::Arc<std::sync::Mutex<Vec<TrustedFixedRoute>>>,
    pull_receiver: std::sync::Arc<private_pull::Receiver>,
    pub(crate) operations: Option<HostPaths>,
    job_budget: JobBudget,
    // The NAS selector is held through commit of a new binding. Command replays
    // compare their original input before consulting today's deployment.
    pub(crate) plugin_defaults: std::sync::Arc<tokio::sync::RwLock<Option<ExecutionDefaults>>>,
    pub(crate) active_holds: provider_calls::ActiveHolds,
    pub(crate) directory_reads: crate::media_schedule::DirectoryReads,
    pub(crate) subscription_gate: std::sync::Arc<tokio::sync::Mutex<()>>,
    pub(crate) paid_sync_commands: std::sync::Arc<
        std::sync::Mutex<
            std::collections::BTreeMap<String, std::sync::Weak<tokio::sync::Mutex<()>>>,
        >,
    >,
    pub(crate) schedule_changed: std::sync::Arc<tokio::sync::Notify>,
    pub(crate) paid_inventory: std::sync::Arc<crate::account_inventory::PaidInventory>,
    pub(crate) inventory_wake: std::sync::Arc<tokio::sync::Notify>,
    pub(crate) adopted_commands:
        std::sync::Arc<std::sync::Mutex<std::collections::BTreeSet<String>>>,
    pub(crate) adopted_subscriptions:
        std::sync::Arc<std::sync::Mutex<std::collections::BTreeSet<String>>>,
    pub(crate) body_conflict_resolution_epoch: std::sync::Arc<std::sync::atomic::AtomicU64>,
    pub(crate) catalog_init: std::sync::Arc<catalog_init::CatalogInitCoordinator>,
    clock: std::sync::Arc<dyn Fn() -> i64 + Send + Sync>,
    #[cfg(test)]
    pub(crate) background_auto_cancel_paused: std::sync::Arc<std::sync::atomic::AtomicBool>,
    #[cfg(test)]
    pub(crate) body_conflict_write_hooks:
        std::sync::Arc<std::sync::Mutex<crate::store::records::BodyConflictWriteHooks>>,
    #[cfg(test)]
    pub(crate) compaction_test_hook: std::sync::Arc<std::sync::Mutex<Option<CompactionTestHook>>>,
}

fn system_clock() -> std::sync::Arc<dyn Fn() -> i64 + Send + Sync> {
    std::sync::Arc::new(|| {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis()
            .min(i64::MAX as u128) as i64
    })
}

impl ManagementStore {
    pub(crate) fn now_ms(&self) -> i64 {
        (self.clock)()
    }

    pub(crate) fn clock(&self) -> std::sync::Arc<dyn Fn() -> i64 + Send + Sync> {
        self.clock.clone()
    }

    /// Return a per-`command_id` async mutex so concurrent in-process replays of
    /// the same paid-sync command serialize cleanly without cross-command contention.
    pub(crate) fn paid_sync_command_lock(
        &self,
        command_id: &str,
    ) -> std::sync::Arc<tokio::sync::Mutex<()>> {
        let mut map = self
            .paid_sync_commands
            .lock()
            .expect("paid sync command locks");
        map.retain(|_, weak| weak.strong_count() > 0);
        if let Some(existing) = map.get(command_id).and_then(std::sync::Weak::upgrade) {
            return existing;
        }
        let lock = std::sync::Arc::new(tokio::sync::Mutex::new(()));
        map.insert(command_id.to_owned(), std::sync::Arc::downgrade(&lock));
        lock
    }

    #[doc(hidden)]
    pub fn with_clock(mut self, clock: std::sync::Arc<dyn Fn() -> i64 + Send + Sync>) -> Self {
        self.clock = clock;
        self
    }

    pub(crate) fn maintenance_owner(&self) -> Result<std::sync::Arc<weft_core::service::Owner>> {
        self.owner
            .as_ref()
            .and_then(std::sync::Weak::upgrade)
            .ok_or(Error::Closed)
    }

    /// Registers a host-verified fixed mount route eligible for bidirectional private sync
    /// without a stored `weft_pairing` row. Only trusted host startup code may call this.
    pub fn attach_fixed_route(&self, route: TrustedFixedRoute) {
        let mut routes = self.fixed_routes.lock().expect("fixed routes");
        if !routes.contains(&route) {
            routes.push(route);
        }
    }

    pub(crate) fn lookup_fixed_route(
        &self,
        pair_space: &weft_storage::items::ItemSpaceKey,
        pairing_id: &str,
    ) -> Option<TrustedFixedRoute> {
        self.fixed_routes
            .lock()
            .expect("fixed routes")
            .iter()
            .find(|route| route.pair_space == *pair_space && route.pairing_id == pairing_id)
            .cloned()
    }

    /// Check the current product schema, record/intent envelopes and SQL
    /// references on a caller-owned, already offline read-only connection.
    /// No pool, transaction, worker, repair or initialization is started here.
    /// Unclaimed job intents remain valid explicit work.
    pub async fn check_offline(connection: &impl ConnectionTrait) -> Result<()> {
        weft_storage::Store::check_offline(connection).await?;
        weft_ingest::offline::check(connection, None).await?;
        weft_route::offline::check(connection).await?;
        schema::validate_connection(connection).await?;
        schema::check_offline(connection).await?;
        crate::external::check_offline(connection).await?;
        crate::placement::retention::schema::check(connection, None).await
    }

    /// Read-only recovery admission under caller-owned writer/source/host gates.
    /// The persistent node comes from the platform's checked metadata, never the caller.
    pub async fn check_recoverable(connection: &impl ConnectionTrait) -> Result<()> {
        Self::recovery_node(connection).await.map(|_| ())
    }

    async fn recovery_node(connection: &impl ConnectionTrait) -> Result<String> {
        let checked = weft_storage::Store::check_offline(connection).await?;
        weft_ingest::offline::check(connection, Some(&checked.node_id)).await?;
        weft_route::offline::check(connection).await?;
        schema::validate_connection(connection).await?;
        schema::check_offline(connection).await?;
        crate::external::check_recoverable(connection, &checked.node_id).await?;
        crate::placement::retention::schema::check(connection, Some(&checked.node_id)).await?;
        Ok(checked.node_id)
    }

    /// Recover external dispatch fences and provider windows in one transaction.
    /// Borrow the caller's pool without initialization, plugins, network or workers.
    /// Caller retains all offline gates through pool close and final Check.
    pub async fn recover_offline(connection: &DatabaseConnection) -> Result<()> {
        let store = Self {
            owner: None,
            fixed_routes: Default::default(),
            pull_receiver: Default::default(),
            plugin_defaults: Default::default(),
            active_holds: Default::default(),
            directory_reads: Default::default(),
            subscription_gate: Default::default(),
            paid_sync_commands: Default::default(),
            operations: None,
            schedule_changed: Default::default(),
            paid_inventory: Default::default(),
            inventory_wake: Default::default(),
            body_conflict_resolution_epoch: Default::default(),
            catalog_init: Default::default(),
            clock: system_clock(),
            #[cfg(test)]
            background_auto_cancel_paused: Default::default(),
            #[cfg(test)]
            body_conflict_write_hooks: Default::default(),
            #[cfg(test)]
            compaction_test_hook: Default::default(),
            job_budget: JobBudget::default(),
            node_id: Self::recovery_node(connection).await?,
            connection: connection.clone(),
            poll_connection: connection.clone(),
            publication_jobs: None,
            platform: None,
            writer_fence: std::sync::Arc::new(std::sync::RwLock::new(
                weft_storage::WriterFence::Unfenced,
            )),
            adopted_commands: Default::default(),
            adopted_subscriptions: Default::default(),
        };
        let tx = store.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let node_id = Self::recovery_node(&tx).await?;
            if node_id != store.node_id {
                return Err(Error::Conflict);
            }
            crate::external::recover_in_transaction(&tx, &node_id).await?;
            store.recover_provider_windows(&tx).await
        }
        .await;
        finish(tx, result).await
    }

    /// Before starting any NAS workers, the exclusive owner resolves uncertain
    /// dispatches to Unknown and starts the wait for abandoned provider windows.
    pub async fn recover_dispatches_on_owner_start(&self) -> Result<u64> {
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            self.recover_provider_windows(&tx).await?;
            crate::external::recover_in_transaction(&tx, &self.node_id).await
        }
        .await;
        finish(tx, result).await
    }

    pub async fn open(store: &weft_storage::Store) -> Result<Self> {
        Self::open_with_job_budget(store, JobBudget::default()).await
    }

    /// Bound full and compacting jobs. Compacted command receipts remain replayable.
    /// The host must give its ingest JobStore the same admission budget.
    /// Existing bindings remain replayable even when a smaller budget is selected.
    pub async fn open_with_job_budget(
        store: &weft_storage::Store,
        job_budget: JobBudget,
    ) -> Result<Self> {
        let this = Self {
            owner: None,
            fixed_routes: Default::default(),
            pull_receiver: Default::default(),
            plugin_defaults: Default::default(),
            active_holds: Default::default(),
            directory_reads: Default::default(),
            subscription_gate: Default::default(),
            paid_sync_commands: Default::default(),
            operations: None,
            schedule_changed: Default::default(),
            paid_inventory: Default::default(),
            inventory_wake: Default::default(),
            body_conflict_resolution_epoch: Default::default(),
            catalog_init: Default::default(),
            clock: system_clock(),
            #[cfg(test)]
            background_auto_cancel_paused: Default::default(),
            #[cfg(test)]
            body_conflict_write_hooks: Default::default(),
            #[cfg(test)]
            compaction_test_hook: Default::default(),
            job_budget,
            connection: store.connection().clone(),
            poll_connection: store.read_connection().clone(),
            publication_jobs: Some(weft_ingest::jobs::JobStore::new(store)),
            platform: None,
            writer_fence: store.writer_fence_handle(),
            adopted_commands: Default::default(),
            adopted_subscriptions: Default::default(),
            node_id: store.identity().await?,
        };
        schema::open(&this).await?;
        this.expire_recently_deleted().await?;
        Ok(this)
    }

    /// Open a strictly read-only standby store without executing any schema DDL,
    /// recently-deleted expiration, dispatch recovery, or provider-window recovery.
    pub async fn open_standby(
        platform: std::sync::Arc<weft_storage::Store>,
        job_budget: usize,
    ) -> Result<Self> {
        let budget = u32::try_from(job_budget).map_err(|_| Error::Invalid("invalid job budget"))?;
        let job_budget = JobBudget::new(budget)?;
        if matches!(platform.writer_fence(), weft_storage::WriterFence::Unfenced) {
            platform.set_writer_fence(weft_storage::WriterFence::ReadOnly);
        }
        let node_id = platform.identity().await?;
        schema::validate_standby(platform.connection(), &node_id).await?;
        Ok(Self {
            owner: None,
            fixed_routes: Default::default(),
            pull_receiver: Default::default(),
            plugin_defaults: Default::default(),
            active_holds: Default::default(),
            directory_reads: Default::default(),
            subscription_gate: Default::default(),
            operations: None,
            schedule_changed: Default::default(),
            paid_inventory: Default::default(),
            paid_sync_commands: Default::default(),
            inventory_wake: Default::default(),
            adopted_commands: Default::default(),
            adopted_subscriptions: Default::default(),
            body_conflict_resolution_epoch: Default::default(),
            clock: system_clock(),
            #[cfg(test)]
            background_auto_cancel_paused: Default::default(),
            #[cfg(test)]
            body_conflict_write_hooks: Default::default(),
            #[cfg(test)]
            compaction_test_hook: Default::default(),
            job_budget,
            connection: platform.connection().clone(),
            poll_connection: platform.read_connection().clone(),
            writer_fence: platform.writer_fence_handle(),
            publication_jobs: Some(weft_ingest::jobs::JobStore::new(&platform)),
            catalog_init: catalog_init::CatalogInitCoordinator::with_platform(&platform),
            platform: Some(platform),
            node_id,
        })
    }

    /// Execute deferred recently-deleted expiration after promoting to active ownership.
    pub async fn expire_recently_deleted_now(&self) -> Result<()> {
        self.expire_recently_deleted().await?;
        Ok(())
    }

    pub fn writer_fence(&self) -> weft_storage::WriterFence {
        self.writer_fence
            .read()
            .expect("management writer fence")
            .clone()
    }

    pub fn set_writer_fence(&self, fence: weft_storage::WriterFence) {
        if let Some(platform) = &self.platform {
            platform.set_writer_fence(fence);
        } else {
            *self.writer_fence.write().expect("management writer fence") = fence;
        }
    }

    pub async fn verify_writer_fence(&self, tx: &DatabaseTransaction) -> Result<()> {
        if let Some(platform) = &self.platform {
            return platform
                .verify_writer_fence(tx)
                .await
                .map_err(|error| match error {
                    weft_storage::StoreError::Fenced => Error::Fenced,
                    other => other.into(),
                });
        }
        let fence = self.writer_fence();
        match fence {
            weft_storage::WriterFence::ReadOnly => Err(Error::Fenced),
            weft_storage::WriterFence::Unfenced | weft_storage::WriterFence::Active { .. } => {
                weft_storage::file_lifecycle::lock_metadata_shared_fenced(tx, &fence)
                    .await
                    .map_err(|error| match error {
                        weft_storage::file_lifecycle::LockError::MetadataRowCount => Error::Schema,
                        weft_storage::file_lifecycle::LockError::Fenced => Error::Fenced,
                        weft_storage::file_lifecycle::LockError::Database(db) => db.into(),
                    })
            }
        }
    }

    /// Verify this handle is allowed to mutate external/sidecar local state such as
    /// `enrichment.sqlite`. Rejects `ReadOnly` immediately and checks the persisted
    /// `(writer_epoch, writer_holder_id)` row in `weft_metadata` when `Active`.
    pub(crate) async fn verify_sidecar_writable(&self) -> Result<()> {
        let fence = self.writer_fence();
        verify_sidecar_fence_on(&self.connection, &fence).await
    }

    pub(crate) fn is_command_adopted(&self, command_id: &str) -> bool {
        self.adopted_commands
            .lock()
            .expect("adopted commands")
            .contains(command_id)
    }

    pub(crate) fn set_adopted_commands(&self, commands: &std::collections::BTreeSet<String>) {
        *self.adopted_commands.lock().expect("adopted commands") = commands.clone();
    }

    pub(crate) fn unregister_adopted_command(&self, command_id: &str) {
        self.adopted_commands
            .lock()
            .expect("adopted commands")
            .remove(command_id);
    }

    pub(crate) fn is_subscription_adopted(&self, subscription_item_id: &str) -> bool {
        self.adopted_subscriptions
            .lock()
            .expect("adopted subscriptions")
            .contains(subscription_item_id)
    }

    pub(crate) fn clear_adopted_state(&self) {
        self.adopted_commands
            .lock()
            .expect("adopted commands")
            .clear();
        self.adopted_subscriptions
            .lock()
            .expect("adopted subscriptions")
            .clear();
    }
    /// Bind the same native directories the logging owner and FileStore opened.
    pub fn attach_host_operations(&mut self, logs: std::path::PathBuf, cas: std::path::PathBuf) {
        let scratch = cas.parent().map(crate::scratch::resolve_scratch_location);
        let database_volume_shared_path = crate::scratch::resolve_db_volume_shared_path();
        self.attach_host_operations_with_volumes(logs, cas, scratch, database_volume_shared_path);
    }

    /// Bind native operational directories along with explicit scratch and
    /// deploy-verified shared database volume paths.
    pub fn attach_host_operations_with_volumes(
        &mut self,
        logs: std::path::PathBuf,
        cas: std::path::PathBuf,
        scratch: Option<crate::scratch::ScratchLocation>,
        database_volume_shared_path: Option<std::path::PathBuf>,
    ) {
        self.operations = Some(HostPaths {
            logs,
            rolling_log_prefix: None,
            cas,
            scratch,
            database_volume_shared_path,
        });
    }

    /// Fixed names shared by the rolling writer and its management reader.
    pub fn rolling_log_prefix(slot: &str) -> Result<&'static str> {
        match slot {
            "blue" => Ok("host-blue"),
            "green" => Ok("host-green"),
            "primary" => Ok("host-primary"),
            _ => Err(Error::Invalid("invalid rolling log slot")),
        }
    }

    /// Bind the host's own slot before cloning the store into Management.
    pub fn bind_rolling_logs(&mut self, slot: &str) -> Result<()> {
        let prefix = Self::rolling_log_prefix(slot)?;
        let paths = self
            .operations
            .as_mut()
            .ok_or(Error::Invalid("host operations not configured"))?;
        paths.rolling_log_prefix = Some(prefix);
        Ok(())
    }

    pub fn job_budget(&self) -> JobBudget {
        self.job_budget
    }
    /// Install the existing host owner before cloning this store into Management.
    /// This handle never owns a worker or extends the owner's lifetime.
    pub fn attach_owner(&mut self, owner: &std::sync::Arc<weft_core::service::Owner>) {
        self.owner = Some(std::sync::Arc::downgrade(owner));
    }

    pub(crate) fn has_catalog(&self) -> bool {
        self.owner.is_some()
    }

    async fn finish_private<T>(
        &self,
        tx: DatabaseTransaction,
        result: Result<(T, bool)>,
    ) -> Result<T> {
        let (value, changed) = finish(tx, result).await?;
        if changed {
            self.notify_storage_changed().await?;
        }
        Ok(value)
    }

    /// Wake the existing host owner after a committed product or registry change.
    /// Callers must release database transactions and registration locks first.
    pub(crate) async fn notify_storage_changed(&self) -> Result<()> {
        if let Some(owner) = &self.owner {
            owner
                .upgrade()
                .ok_or_else(|| {
                    Error::PrivateWake(std::sync::Arc::new(connectrpc::ConnectError::unavailable(
                        "owner unavailable after management change",
                    )))
                })?
                .notify_storage_changed()
                .await
                .map_err(|error| Error::PrivateWake(std::sync::Arc::new(error)))?;
        }
        Ok(())
    }
    pub(crate) async fn begin(&self) -> Result<DatabaseTransaction> {
        if matches!(self.writer_fence(), weft_storage::WriterFence::ReadOnly) {
            return Err(Error::Fenced);
        }
        let tx = ledger::begin(&self.connection).await?;
        // Acquire the shared platform fence before the management metadata row,
        // enforcing the monotonic writer epoch atomically under lock.
        let lock_result = if let Some(platform) = &self.platform {
            weft_storage::file_lifecycle::lock_file_lifecycle_for(platform, &tx).await
        } else {
            let fence = self.writer_fence();
            weft_storage::file_lifecycle::lock_file_lifecycle_raw_fenced(&tx, &fence).await
        };
        if let Err(error) = lock_result {
            let mapped = match error {
                weft_storage::file_lifecycle::LockError::MetadataRowCount => Error::Schema,
                weft_storage::file_lifecycle::LockError::Fenced => Error::Fenced,
                weft_storage::file_lifecycle::LockError::Database(db) => db.into(),
            };
            return finish(tx, Err(mapped)).await;
        }
        Ok(tx)
    }
    pub(crate) async fn lock(tx: &DatabaseTransaction) -> Result<metadata::Model> {
        Ok(ledger::lock(tx, metadata::Entity, metadata::Column::Id, 1).await?)
    }
    /// Replaying a command returns its original receipt, even after later edits.
    pub async fn mutate(&self, command: Mutation) -> Result<Receipt> {
        self.mutate_in_workspace(command, None).await
    }

    /// Replaying a command returns its original receipt, even after later edits.
    /// When `bound_workspace` is `Some`, rejects global/unscopable record kinds,
    /// cross-workspace targets, and mutations against stored records owned by
    /// another workspace or global scope.
    pub async fn mutate_in_workspace(
        &self,
        command: Mutation,
        bound_workspace: Option<&str>,
    ) -> Result<Receipt> {
        let tx = self.begin().await?;
        let result = self
            .mutate_in_scoped(&tx, command, ScopeInitialization::Original, bound_workspace)
            .await;
        let receipt = finish(tx, result).await?;
        if !receipt.duplicate {
            match receipt
                .record
                .as_option()
                .and_then(|record| record.value.as_ref())
            {
                Some(record::Value::Account(_)) => self.notify_storage_changed().await?,
                Some(record::Value::SubscriptionProviderRoute(_)) => {
                    self.schedule_changed.notify_one()
                }
                _ => {}
            }
        }
        Ok(receipt)
    }

    async fn mutate_in(
        &self,
        tx: &DatabaseTransaction,
        command: Mutation,
        initialization: ScopeInitialization,
    ) -> Result<Receipt> {
        self.mutate_in_scoped(tx, command, initialization, None)
            .await
    }

    async fn mutate_in_scoped(
        &self,
        tx: &DatabaseTransaction,
        mut command: Mutation,
        initialization: ScopeInitialization,
        bound_workspace: Option<&str>,
    ) -> Result<Receipt> {
        uuid(&command.command_id)?;
        if command.expected_revision >= i64::MAX as u64 {
            return Err(Error::Capacity);
        }
        let mut value = command
            .record
            .clone()
            .into_option()
            .ok_or(Error::Invalid("record required"))?;
        value.revision = 0;
        let identity = validate::record(&mut value)?;
        if let Some(bound) = bound_workspace {
            if bound.is_empty() {
                return Err(permission_denied("workspace scope required"));
            }
            if !is_workspace_scoped_kind(identity.kind) {
                return Err(permission_denied(
                    "global record kind cannot be mutated on a workspace-scoped router",
                ));
            }
            if identity.workspace != bound {
                return Err(permission_denied("workspace scope mismatch"));
            }
        }
        command.record = Some(value.clone()).into();
        let bytes = encode(&command)?;
        let digest = blake3::hash(&bytes).to_hex().to_string();
        let state = Self::lock(tx).await?;
        if let Some(old) = ledger::replay(
            tx,
            receipt::Entity::find_by_id(&command.command_id),
            digest.as_str(),
            |receipt| receipt.digest.as_str(),
        )
        .await?
        {
            let mut result: Receipt = decode(&old.result)?;
            if let Some(bound) = bound_workspace
                && result.record.as_option().and_then(record_workspace) != Some(bound)
            {
                return Err(permission_denied("workspace scope mismatch"));
            }
            result.duplicate = true;
            return Ok(result);
        }
        let old = rows::Entity::find_by_id(identity.id.clone())
            .one(tx)
            .await?;
        if let Some(bound) = bound_workspace
            && let Some(old) = &old
            && (!is_workspace_scoped_kind(&old.kind) || old.workspace != bound)
        {
            return Err(if command.expected_revision > 0 {
                Error::NotFound
            } else {
                permission_denied("record belongs to another workspace")
            });
        }
        if old.as_ref().map_or(0, |r| r.revision as u64) != command.expected_revision {
            return Err(Error::Conflict);
        }
        if let Some(old) = &old
            && (old.kind != identity.kind
                || old.workspace != identity.workspace
                || old.provider != identity.provider
                || old.remote_key != identity.remote_key)
        {
            return Err(Error::Conflict);
        }
        if let (Some(old), Some(record::Value::Source(source))) = (&old, &value.value) {
            let previous = from_row(old.clone())?;
            let Some(record::Value::Source(previous)) = previous.value else {
                return Err(Error::Schema);
            };
            if previous.execution_node_id != source.execution_node_id {
                return Err(Error::Conflict);
            }
        }
        let other = rows::Entity::find()
            .filter(rows::Column::Kind.eq(identity.kind))
            .filter(rows::Column::Workspace.eq(&identity.workspace))
            .filter(rows::Column::Provider.eq(&identity.provider))
            .filter(rows::Column::RemoteKey.eq(&identity.remote_key))
            .one(tx)
            .await?;
        if other.is_some_and(|r| r.id != identity.id) {
            return Err(Error::Conflict);
        }
        if old.is_none()
            && let Some(record::Value::Account(account)) = &value.value
        {
            records::check_login_owner_in(tx, &account.id, &account.provider, &account.remote_id)
                .await?;
        }
        let sequence = state.sequence.checked_add(1).ok_or(Error::Capacity)?;
        value.revision = command.expected_revision + 1;
        let model = rows::ActiveModel {
            id: Set(identity.id),
            kind: Set(identity.kind.into()),
            workspace: Set(identity.workspace),
            provider: Set(identity.provider),
            remote_key: Set(identity.remote_key),
            revision: Set(value.revision as i64),
            payload: Set(encode(&value)?),
        };
        rows::Entity::insert(model)
            .on_conflict(
                OnConflict::column(rows::Column::Id)
                    .update_columns([rows::Column::Revision, rows::Column::Payload])
                    .to_owned(),
            )
            .exec_without_returning(tx)
            .await?;
        if let Some(record::Value::Account(account)) = &value.value {
            private_ensure_scope_in(
                tx,
                &crate::account_private::key(&account.id).scope,
                &crate::account_private::identity(account),
                initialization,
            )
            .await?;
        }
        let result = Receipt {
            command_id: command.command_id.clone(),
            sequence: sequence as u64,
            record: Some(value).into(),
            ..Default::default()
        };
        receipt::Entity::insert(receipt::ActiveModel {
            command_id: Set(command.command_id),
            digest: Set(digest),
            sequence: Set(sequence),
            mutation: Set(bytes),
            result: Set(encode(&result)?),
        })
        .exec_without_returning(tx)
        .await?;
        metadata::Entity::update_many()
            .col_expr(metadata::Column::Sequence, Expr::val(sequence))
            .filter(metadata::Column::Id.eq(1))
            .exec(tx)
            .await?;
        Ok(result)
    }
    pub async fn get(&self, key: Key) -> Result<Record> {
        self.get_in_workspace(key, None).await
    }

    pub async fn get_in_workspace(
        &self,
        key: Key,
        bound_workspace: Option<&str>,
    ) -> Result<Record> {
        validate::kind(&key.kind)?;
        uuid(&key.id)?;
        if let Some(bound) = bound_workspace {
            if bound.is_empty() {
                return Err(permission_denied("workspace scope required"));
            }
            if !is_workspace_scoped_kind(&key.kind) {
                return Err(permission_denied(
                    "global record kind is not accessible on a workspace-scoped router",
                ));
            }
        }
        let record = read(&self.connection, &key.kind, &key.id).await?;
        if let Some(bound) = bound_workspace
            && record_workspace(&record) != Some(bound)
        {
            return Err(Error::NotFound);
        }
        Ok(record)
    }

    pub async fn lookup_remote(&self, key: RemoteKey) -> Result<Record> {
        self.lookup_remote_in_workspace(key, None).await
    }

    pub async fn lookup_remote_in_workspace(
        &self,
        key: RemoteKey,
        bound_workspace: Option<&str>,
    ) -> Result<Record> {
        validate::kind(&key.kind)?;
        if let Some(bound) = bound_workspace {
            if bound.is_empty() {
                return Err(permission_denied("workspace scope required"));
            }
            if !is_workspace_scoped_kind(&key.kind) {
                return Err(permission_denied(
                    "global record kind is not accessible on a workspace-scoped router",
                ));
            }
            if key.workspace_id.is_empty() {
                return Err(Error::Invalid("workspace_id required"));
            }
            if key.workspace_id != bound {
                return Err(permission_denied("workspace scope mismatch"));
            }
        }
        if key.kind == "subscription-provider-route" && key.remote_id != key.provider {
            return Err(Error::Invalid(
                "subscription route lookup requires the provider identity",
            ));
        }
        text(&key.provider, 128)?;
        text(&key.remote_id, 4096)?;
        if key.kind == "account" && !key.workspace_id.is_empty() {
            return Err(Error::Invalid("accounts have no workspace scope"));
        }
        if key.kind != "account" {
            text(&key.workspace_id, 256)?;
        }
        let record = read_remote(
            &self.connection,
            &key.kind,
            &key.workspace_id,
            &key.provider,
            &key.remote_id,
        )
        .await?
        .ok_or(Error::NotFound)?;
        if let Some(bound) = bound_workspace
            && record_workspace(&record) != Some(bound)
        {
            return Err(Error::NotFound);
        }
        Ok(record)
    }

    /// Live UUID keysets. Reuse the original filters for every continuation.
    pub async fn list(&self, page: Page) -> Result<Records> {
        self.list_in_workspace(page, None).await
    }

    /// Live UUID keysets scoped to `bound_workspace` when present.
    /// Rejects empty or mismatching workspace filters and global/unscopable record kinds.
    pub async fn list_in_workspace(
        &self,
        page: Page,
        bound_workspace: Option<&str>,
    ) -> Result<Records> {
        validate::known_fields(&page)?;
        validate::kind(&page.kind)?;
        validate::page(&page.after, page.limit)?;
        if let Some(bound) = bound_workspace {
            if bound.is_empty() {
                return Err(permission_denied("workspace scope required"));
            }
            if !is_workspace_scoped_kind(&page.kind) {
                return Err(permission_denied(
                    "global record kind is not accessible on a workspace-scoped router",
                ));
            }
            if page.workspace_id.is_empty() {
                return Err(Error::Invalid("workspace_id required"));
            }
            if page.workspace_id != bound {
                return Err(permission_denied("workspace scope mismatch"));
            }
        }
        for value in [&page.workspace_id, &page.provider] {
            if !value.is_empty() {
                text(value, 256)?;
            }
        }
        let mut query = rows::Entity::find()
            .filter(rows::Column::Kind.eq(&page.kind))
            .filter(rows::Column::Id.gt(&page.after))
            .order_by_asc(rows::Column::Id)
            .limit(u64::from(page.limit));
        for (column, value) in [
            (rows::Column::Workspace, &page.workspace_id),
            (rows::Column::Provider, &page.provider),
        ] {
            if !value.is_empty() {
                query = query.filter(column.eq(value));
            }
        }
        let rows = query.all(&self.connection).await?;
        let next = if rows.len() == page.limit as usize {
            rows.last().map(|r| r.id.clone()).unwrap_or_default()
        } else {
            String::new()
        };
        let records = rows.into_iter().map(from_row).collect::<Result<Vec<_>>>()?;
        if let Some(bound) = bound_workspace
            && records
                .iter()
                .any(|record| record_workspace(record) != Some(bound))
        {
            return Err(Error::Schema);
        }
        Ok(Records {
            records,
            next,
            ..Default::default()
        })
    }

    /// Business commands only; replay through `mutate`, advancing the consumer
    /// cursor only after its receipt. Concurrent revision conflicts stay visible.
    pub async fn changes(&self, page: ChangesRequest) -> Result<Changes> {
        self.changes_in_workspace(page, None).await
    }

    /// Workspace-scoped change stream; when `bound_workspace` is `Some`, strictly
    /// emits only mutations owned by that workspace and never advances `next` over
    /// unseen foreign sequences.
    pub async fn changes_in_workspace(
        &self,
        page: ChangesRequest,
        bound_workspace: Option<&str>,
    ) -> Result<Changes> {
        validate::page("", page.limit)?;
        let after = i64::try_from(page.after).map_err(|_| Error::Invalid("change cursor"))?;
        let Some(bound) = bound_workspace else {
            let rows = receipt::Entity::find()
                .filter(receipt::Column::Sequence.gt(after))
                .order_by_asc(receipt::Column::Sequence)
                .limit(u64::from(page.limit))
                .all(&self.connection)
                .await?;
            let next = rows.last().map_or(page.after, |r| r.sequence as u64);
            let changes = rows
                .into_iter()
                .map(|row| {
                    Ok(Change {
                        sequence: row.sequence as u64,
                        mutation: Some(decode::<Mutation>(&row.mutation)?).into(),
                        ..Default::default()
                    })
                })
                .collect::<Result<_>>()?;
            return Ok(Changes {
                changes,
                next,
                ..Default::default()
            });
        };
        if bound.is_empty() {
            return Err(permission_denied("workspace scope required"));
        }
        let target_limit = page.limit as usize;
        let mut cursor = after;
        let mut changes = Vec::with_capacity(target_limit);
        loop {
            let batch = receipt::Entity::find()
                .filter(receipt::Column::Sequence.gt(cursor))
                .order_by_asc(receipt::Column::Sequence)
                .limit(u64::from(MAX_PAGE))
                .all(&self.connection)
                .await?;
            if batch.is_empty() {
                break;
            }
            let full_batch = batch.len() == MAX_PAGE as usize;
            for row in batch {
                cursor = row.sequence;
                let mutation: Mutation = decode(&row.mutation)?;
                if mutation.record.as_option().and_then(record_workspace) == Some(bound) {
                    changes.push(Change {
                        sequence: row.sequence as u64,
                        mutation: Some(mutation).into(),
                        ..Default::default()
                    });
                    if changes.len() >= target_limit {
                        break;
                    }
                }
            }
            if changes.len() >= target_limit || !full_batch {
                break;
            }
        }
        let next = changes.last().map_or(page.after, |c| c.sequence);
        Ok(Changes {
            changes,
            next,
            ..Default::default()
        })
    }
}

fn is_workspace_scoped_kind(kind: &str) -> bool {
    matches!(kind, "source" | "subscription-provider-route")
}

fn record_workspace(record: &Record) -> Option<&str> {
    match record.value.as_ref()? {
        record::Value::Account(_) => None,
        record::Value::Source(v) => Some(v.workspace_id.as_str()),
        record::Value::SubscriptionProviderRoute(v) => Some(v.workspace_id.as_str()),
    }
}

fn permission_denied(message: &'static str) -> Error {
    Error::Catalog(std::sync::Arc::new(
        weft_core::ConnectError::permission_denied(message),
    ))
}
pub(crate) async fn read(db: &impl ConnectionTrait, kind: &str, id: &str) -> Result<Record> {
    let row = rows::Entity::find_by_id(id.to_owned())
        .one(db)
        .await?
        .ok_or(Error::NotFound)?;
    if row.kind != kind {
        return Err(Error::NotFound);
    }
    from_row(row)
}
async fn read_remote(
    db: &impl ConnectionTrait,
    kind: &str,
    workspace: &str,
    provider: &str,
    remote_id: &str,
) -> Result<Option<Record>> {
    let remote = blake3::hash(remote_id.as_bytes()).to_hex().to_string();
    rows::Entity::find()
        .filter(rows::Column::Kind.eq(kind))
        .filter(rows::Column::Provider.eq(provider))
        .filter(rows::Column::Workspace.eq(workspace))
        .filter(rows::Column::RemoteKey.eq(remote))
        .one(db)
        .await?
        .map(from_row)
        .transpose()
}

fn from_row(row: rows::Model) -> Result<Record> {
    let mut value: Record = decode(&row.payload)?;
    let identity = validate::record(&mut value)?;
    if row.revision <= 0
        || value.revision != row.revision as u64
        || identity.id != row.id
        || identity.kind != row.kind
        || identity.workspace != row.workspace
        || identity.provider != row.provider
        || identity.remote_key != row.remote_key
        || encode(&value)? != row.payload
    {
        return Err(Error::Schema);
    }
    Ok(value)
}
pub(crate) fn finish<T>(
    tx: DatabaseTransaction,
    result: Result<T>,
) -> impl Future<Output = Result<T>> {
    ledger::finish(tx, result, Error::from, Error::from)
}

pub(crate) async fn verify_sidecar_fence_on(
    connection: &DatabaseConnection,
    fence: &weft_storage::WriterFence,
) -> Result<()> {
    let (expected_epoch, expected_holder) = match fence {
        weft_storage::WriterFence::ReadOnly => return Err(Error::Fenced),
        weft_storage::WriterFence::Unfenced => (1_i64, ""),
        weft_storage::WriterFence::Active { epoch, holder_id } => (*epoch, holder_id.as_str()),
    };
    use sea_orm::sea_query::{Alias, Query};
    let mut query = Query::select();
    query
        .column(Alias::new("writer_epoch"))
        .column(Alias::new("writer_holder_id"))
        .from(Alias::new("weft_metadata"))
        .and_where(Expr::col(Alias::new("id")).eq(1));
    let row = connection.query_one(&query).await?.ok_or(Error::Schema)?;
    let current_epoch: i64 = row.try_get("", "writer_epoch")?;
    let current_holder: String = row.try_get("", "writer_holder_id")?;
    if current_epoch != expected_epoch || current_holder != expected_holder {
        return Err(Error::Fenced);
    }
    Ok(())
}
