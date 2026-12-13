//! Durable plugin pins. The caller also fences new admissions and holds live
//! handles through cancellation cleanup before removing an artifact.
use super::Management;
use crate::{
    AutoCancelState, Error, Result,
    account_inventory::{
        self, BatchReceipt, BillingReview, CancellationState,
        schema::{batch, cancellation},
    },
    external::{
        OperationPublication, codec,
        entities::{command, operation},
        phase::{Phase, PhaseExt},
    },
    store::{
        self, binding_projection,
        entities::{binding, subscription_run as runs, subscription_runtime as states},
        records::{self, PendingInventoryEffectPayload},
        subscriptions,
    },
};
use sea_orm::{
    AccessMode, ConnectionTrait, DatabaseTransaction, DbBackend, FromQueryResult, IsolationLevel,
    QueryResult, TransactionTrait,
    sea_query::{Asterisk, Cond, Expr, ExprTrait, JoinType, Order, Query, SelectStatement},
};
use std::collections::{BTreeMap, BTreeSet};
use trove_integration_protocol as wire;
use weft_ingest::jobs::SubmitJob;
use weft_storage::Store;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct Usage {
    pub(super) active: u64,
    pub(super) pending: u64,
    /// Earliest database claim time. A waiting intent has no lease.
    pub(super) oldest_ms: Option<i64>,
}

#[derive(Debug, Default)]
pub(super) struct Counts {
    pub plugins: BTreeMap<(String, String), Usage>,
    pub executors: BTreeMap<(String, String, String), Usage>,
}

impl Management {
    pub(super) async fn plugin_usage(&self) -> Result<Counts> {
        snapshot(&self.platform, &self.store.node_id).await
    }
}

// A single snapshot also covers ownership transfers such as batch -> effect
// -> reservation -> billing review. Never return partial counts on failure.
async fn snapshot(platform: &Store, node: &str) -> Result<Counts> {
    let db = platform.read_connection();
    let tx = if db.get_database_backend() == DbBackend::Postgres {
        db.begin_with_config(
            Some(IsolationLevel::RepeatableRead),
            Some(AccessMode::ReadOnly),
        )
        .await?
    } else {
        db.begin().await?
    };
    let result = async {
        let mut counts = Counts::default();
        files(&tx, node, &mut counts).await?;
        active_subscriptions(&tx, node, &mut counts).await?;
        external(&tx, node, &mut counts).await?;
        inventory(&tx, &mut counts).await?;
        Ok(counts)
    }
    .await;
    store::finish(tx, result).await
}

fn pin(
    counts: &mut Counts,
    provider: String,
    artifact: String,
    active: bool,
    started: Option<i64>,
) -> Result<()> {
    store::text(&provider, 256)?;
    store::text(&artifact, 256)?;
    observe(
        counts.plugins.entry((provider, artifact)).or_default(),
        active,
        started,
    );
    Ok(())
}

fn observe(usage: &mut Usage, active: bool, started: Option<i64>) {
    if active {
        usage.active += 1;
        if let Some(ms) = started {
            usage.oldest_ms = Some(usage.oldest_ms.map_or(ms, |old| std::cmp::min(old, ms)));
        }
    } else {
        usage.pending += 1;
    }
}

// Bound decoded payloads independently of the number of retained receipts.
// Each query has exactly one row per key. No per-command point reads.
const PAGE: u64 = 32;
type Column = (&'static str, &'static str);

async fn scan(
    tx: &DatabaseTransaction,
    mut query: SelectStatement,
    key: Column,
    mut visit: impl FnMut(&QueryResult) -> Result<()>,
) -> Result<()> {
    query
        .expr_as(Expr::col(key), "scan_key")
        .order_by(key, Order::Asc)
        .limit(PAGE);
    let mut after: Option<String> = None;
    loop {
        let mut page = query.clone();
        if let Some(id) = after {
            page.and_where(Expr::col(key).gt(id));
        }
        let rows = tx.query_all(&page).await?;
        for row in &rows {
            visit(row)?;
        }
        if rows.len() < PAGE as usize {
            return Ok(());
        }
        after = Some(rows.last().ok_or(Error::Schema)?.try_get("", "scan_key")?);
    }
}

fn join_job(query: &mut SelectStatement, command: Column) {
    query
        .expr_as(Expr::col(("j", "state")), "job_state")
        .column(("j", "request_digest"))
        .column(("j", "lease_started_ms"))
        .join_as(
            JoinType::LeftJoin,
            "weft_ingest_job",
            "j",
            Cond::all()
                .add(Expr::col(("j", "namespace")).eq("trove"))
                .add(Expr::col(("j", "command_id")).equals(command)),
        );
}

fn job(
    counts: &mut Counts,
    row: &QueryResult,
    request: SubmitJob,
    node: &str,
    executor: Option<String>,
) -> Result<()> {
    let state: Option<String> = row.try_get("", "job_state")?;
    let digest: Option<String> = row.try_get("", "request_digest")?;
    let started: Option<i64> = row.try_get("", "lease_started_ms")?;
    if request.target_node != node
        || request.key.namespace != "trove"
        || (state.as_deref() == Some("running")) != started.is_some()
        || started.is_some_and(|ms| ms < 0)
        || digest != state.as_ref().map(|_| request.digest()).transpose()?
    {
        return Err(Error::Schema);
    }
    let active = match state.as_deref() {
        Some("running") => true,
        None | Some("pending" | "paused") => false,
        // Explicit Start can reclaim a full file job. A failed publication
        // command, in contrast, only replays its saved receipt.
        Some("failed") if executor.is_some() => false,
        Some("completed" | "cancelled" | "failed") => return Ok(()),
        Some(_) => return Err(Error::Schema),
    };
    if let Some(executor) = executor {
        store::text(&executor, 256)?;
        let key = (
            executor,
            request.plugin_id.clone(),
            request.artifact.clone(),
        );
        observe(counts.executors.entry(key).or_default(), active, started);
    }
    pin(counts, request.plugin_id, request.artifact, active, started)
}

async fn files(tx: &DatabaseTransaction, node: &str, counts: &mut Counts) -> Result<()> {
    // An intent may precede ingest submission. Exclude subscription history:
    // a settled subscription can leave a paused ingest row behind.
    let key = ("b", "command_id");
    let mut query = Query::select();
    query.column(("b", Asterisk)).from_as(binding::Entity, "b");
    join_job(&mut query, key);
    query
        .join_as(
            JoinType::LeftJoin,
            runs::Entity,
            "r",
            Expr::col(key).equals(("r", "command_id")),
        )
        .and_where(Expr::col(("r", "command_id")).is_null())
        .cond_where(
            Cond::any()
                .add(Expr::col(("j", "command_id")).is_null())
                .add(Expr::col(("j", "state")).is_not_in(["completed", "cancelled", "failed"]))
                .add(
                    Cond::all()
                        .add(Expr::col(("j", "state")).eq("failed"))
                        .add(Expr::col(("j", "details")).is_in(["full", "full_retained"])),
                ),
        );
    scan(tx, query, key, |row| {
        let binding = binding_projection::decode(&binding::Model::from_query_result(row, "")?)?;
        if binding.request.incremental.is_some() {
            return Err(Error::Schema);
        }
        // Captures admit only their initial, unclaimed attempt.
        if binding.capture_writeback.is_some()
            && matches!(
                row.try_get::<Option<String>>("", "job_state")?.as_deref(),
                Some("failed" | "paused")
            )
        {
            return Ok(());
        }
        job(counts, row, binding.request, node, Some(binding.executor))
    })
    .await
}

async fn active_subscriptions(
    tx: &DatabaseTransaction,
    node: &str,
    counts: &mut Counts,
) -> Result<()> {
    // The runtime pointer, not the current catalog config, owns the occurrence.
    // In particular, a disabled subscription can still own a discovery preview.
    let command = ("s", "active_command_id");
    let mut query = Query::select();
    query
        .column(("r", Asterisk))
        .column(("s", "provider_id"))
        .column(("s", "paused_reason"))
        .column(("b", "payload"))
        .from_as(states::Entity, "s")
        .join_as(
            JoinType::LeftJoin,
            runs::Entity,
            "r",
            Expr::col(command).equals(("r", "command_id")),
        )
        .join_as(
            JoinType::LeftJoin,
            binding::Entity,
            "b",
            Expr::col(command).equals(("b", "command_id")),
        )
        .and_where(Expr::col(command).is_not_null());
    join_job(&mut query, command);
    scan(tx, query, ("s", "subscription_item_id"), |row| {
        let run = runs::Model::from_query_result(row, "")?;
        let (request, executor) = match subscriptions::preview_request(&run)? {
            Some(request) => (request, None),
            None => {
                let binding = store::decode_binding(&row.try_get::<Vec<u8>>("", "payload")?)?;
                if binding.source_id != run.subscription_item_id {
                    return Err(Error::Schema);
                }
                (binding.request, Some(binding.executor))
            }
        };
        request.validate()?;
        if run.subscription_item_id != row.try_get::<String>("", "scan_key")?
            || request.key != store::job_key(&run.command_id)?
            || request.plugin_id != row.try_get::<String>("", "provider_id")?
            || request.target_node != node
            || request.incremental.is_none()
        {
            return Err(Error::Schema);
        }
        if executor.is_none() {
            let active = run.state == "running"
                && row
                    .try_get::<Option<String>>("", "paused_reason")?
                    .is_none();
            pin(counts, request.plugin_id, request.artifact, active, None)
        } else {
            job(counts, row, request, node, executor)
        }
    })
    .await
}

async fn external(tx: &DatabaseTransaction, node: &str, counts: &mut Counts) -> Result<()> {
    // Once publication is planned, each unfinished command owns its own job.
    // The latest plan on the operation is a projection, not another pin.
    let mut operations = Query::select();
    operations
        .column(("o", Asterisk))
        .from_as(operation::Entity, "o")
        .and_where(Expr::col(("o", "node_id")).eq(node))
        .and_where(Expr::col(("o", "publication")).is_null())
        // A dispatch with Unknown outcome has no accepted reference and
        // cannot be inspected. An Unknown inspection stays Accepted below.
        .and_where(Expr::col(("o", "phase")).is_not_in(["withdrawn", "rejected", "unknown"]))
        .cond_where(
            Cond::any()
                .add(Expr::col(("o", "cancel_requested")).eq(false))
                .add(Expr::col(("o", "locally_drained")).eq(false)),
        );
    scan(tx, operations, ("o", "id"), |row| {
        let op = operation::Model::from_query_result(row, "")?;
        codec::validate_row(&op)?;
        let phase = Phase::parse(&op.phase)?;
        if let Some(observation) = &op.observation
            && matches!(
                codec::decode::<wire::InspectExternalResponse>(observation)?.outcome,
                wire::InspectExternalOutcome::Rejected { .. }
            )
        {
            return Ok(());
        }
        let selection: wire::SelectedMaterial = codec::decode(&op.selection)?;
        if let Some(owner) = codec::selection_delegated_owner(&selection, &op.provider)?
            && owner.provider != op.provider
        {
            pin(
                counts,
                owner.provider,
                selection.origin.provider.artifact,
                false,
                None,
            )?;
        }
        pin(
            counts,
            op.provider,
            op.artifact,
            phase == Phase::DispatchFenced,
            None,
        )
    })
    .await?;

    let mut publishing = BTreeSet::new();
    let mut commands = Query::select();
    commands
        .columns([("c", "operation_id"), ("c", "publication")])
        .columns(["provider", "artifact", "cancel_requested"].map(|col| ("o", col)))
        .from_as(command::Entity, "c")
        .join_as(
            JoinType::LeftJoin,
            operation::Entity,
            "o",
            Expr::col(("c", "operation_id")).equals(("o", "id")),
        )
        .and_where(Expr::col(("c", "node_id")).eq(node))
        .and_where(Expr::col(("c", "kind")).eq("publish"))
        .and_where(Expr::col(("c", "result")).is_null());
    join_job(&mut commands, ("c", "id"));
    scan(tx, commands, ("c", "id"), |row| {
        let plan: OperationPublication =
            codec::decode(&row.try_get::<Vec<u8>>("", "publication")?)?;
        if plan.request.key.command_id != row.try_get::<String>("", "scan_key")?
            || plan.request.plugin_id != row.try_get::<String>("", "provider")?
            || plan.request.artifact != row.try_get::<String>("", "artifact")?
            || plan.request.incremental.is_some()
        {
            return Err(Error::Schema);
        }
        let state: Option<String> = row.try_get("", "job_state")?;
        if row.try_get::<bool>("", "cancel_requested")? && state.as_deref() != Some("running") {
            return Ok(());
        }
        if !matches!(state.as_deref(), Some("completed" | "cancelled" | "failed")) {
            publishing.insert(row.try_get::<String>("", "operation_id")?);
        }
        job(counts, row, plan.request, node, None)
    })
    .await?;

    // A new inspection can supersede Ready without clearing the old publication.
    // Read only the latest observation, never the inspection command history.
    // Even local cancellation cannot revoke an accepted remote reference.
    let mut observations = Query::select();
    observations
        .columns(["provider", "artifact", "observation"].map(|col| ("o", col)))
        .from_as(operation::Entity, "o")
        .and_where(Expr::col(("o", "node_id")).eq(node))
        .and_where(Expr::col(("o", "phase")).eq("accepted"))
        .and_where(Expr::col(("o", "observation")).is_not_null())
        .cond_where(
            Cond::any()
                .add(Expr::col(("o", "publication")).is_not_null())
                .add(Expr::col(("o", "cancel_requested")).eq(true)),
        );
    scan(tx, observations, ("o", "id"), |row| {
        if publishing.contains(&row.try_get::<String>("", "scan_key")?) {
            return Ok(());
        }
        let response: wire::InspectExternalResponse =
            codec::decode(&row.try_get::<Vec<u8>>("", "observation")?)?;
        if matches!(
            response.outcome,
            wire::InspectExternalOutcome::Pending { .. }
                | wire::InspectExternalOutcome::Unknown { .. }
        ) {
            pin(
                counts,
                row.try_get("", "provider")?,
                row.try_get("", "artifact")?,
                false,
                None,
            )?;
        }
        Ok(())
    })
    .await
}

fn decode_inventory<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> Result<T> {
    if bytes.len() > account_inventory::MAX_COMMAND_BYTES {
        return Err(Error::Schema);
    }
    serde_json::from_slice(bytes).map_err(|_| Error::Schema)
}

async fn inventory(tx: &DatabaseTransaction, counts: &mut Counts) -> Result<()> {
    let mut batches = Query::select();
    batches
        .columns([("b", "provider_id"), ("b", "receipt")])
        .from_as(batch::Entity, "b")
        .and_where(Expr::col(("b", "applied")).eq(false));
    scan(tx, batches, ("b", "id"), |row| {
        let receipt: BatchReceipt = decode_inventory(&row.try_get::<Vec<u8>>("", "receipt")?)?;
        if receipt.batch_id.to_string() != row.try_get::<String>("", "scan_key")?
            || receipt.applied_revision.is_some()
        {
            return Err(Error::Schema);
        }
        pin(
            counts,
            row.try_get("", "provider_id")?,
            receipt.artifact,
            false,
            None,
        )
    })
    .await?;
    for effect in records::list_pending_effects_in(tx, None).await? {
        if let PendingInventoryEffectPayload::AutoCancelCandidate {
            provider_id,
            artifact,
            ..
        } = effect.payload
        {
            pin(counts, provider_id, artifact, false, None)?;
        }
    }
    for (_, reservation) in records::list_inventory_auto_cancels_in(tx, None, None).await? {
        if matches!(
            reservation.state,
            AutoCancelState::Scheduled | AutoCancelState::Pulling | AutoCancelState::Reviewing
        ) {
            pin(
                counts,
                reservation.provider_id,
                reservation.artifact,
                false,
                None,
            )?;
        }
    }
    // Pending verification always uses the original review, even if an
    // automatic reservation adopted a manual fence from another version.
    // Verified receipts can still be fenced for deduplication.
    let mut reviews = Query::select();
    reviews
        .column(("c", Asterisk))
        .from_as(cancellation::Entity, "c")
        .cond_where(
            Cond::any()
                .add(Expr::col(("c", "confirm_command")).is_null())
                .add(Expr::col(("c", "fenced")).eq(true)),
        );
    scan(tx, reviews, ("c", "id"), |row| {
        let row = cancellation::Model::from_query_result(row, "")?;
        let review: BillingReview = decode_inventory(&row.payload)?;
        if review.receipt.preview_id.to_string() != row.id
            || review.receipt.digest != row.preview_digest
            || review.terms_digest()? != row.preview_digest
        {
            return Err(Error::Schema);
        }
        if matches!(
            review.receipt.state,
            CancellationState::Reviewed | CancellationState::PendingVerification
        ) {
            let provider = review.access.provider;
            pin(counts, provider.provider_id, provider.artifact, false, None)?;
        }
        Ok(())
    })
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        ManagementStore,
        account_inventory::{BillingUpdate, CancellationReceipt},
        api::{
            PutSubscriptionBackfillRequest, RouteChoice, Start, Submit, SubscriptionKey,
            route_choice,
        },
        external::{
            CancelOperation, InspectOperation, PublishOperation,
            tests::{ready_publication, selected},
        },
        store::subscriptions::RunOutcome,
    };
    use sea_orm::{ColumnTrait, EntityTrait, QueryFilter};
    use trove_core::library::catalog::{
        ExternalId, SubscriptionConfig, SubscriptionDraft, SubscriptionItem, SubscriptionKind,
        SubscriptionRoute,
    };
    use uuid::Uuid;
    use weft_ingest::jobs::{FailureKind, JobFailure, JobKey, JobStore};

    struct Fixture {
        platform: Store,
        store: ManagementStore,
        jobs: JobStore,
    }

    impl Fixture {
        async fn open(url: &str) -> Self {
            let platform = Store::open(url).await.unwrap();
            let store = ManagementStore::open(&platform).await.unwrap();
            let jobs = JobStore::new(&platform);
            Self {
                platform,
                store,
                jobs,
            }
        }

        async fn close(self) {
            drop((self.store, self.jobs));
            self.platform.close().await.unwrap();
        }

        async fn check(&self, expected: &[(&str, u64, u64)]) -> Option<i64> {
            let counts = snapshot(&self.platform, &self.store.node_id)
                .await
                .unwrap()
                .plugins;
            assert_eq!(counts.len(), expected.len(), "{counts:?}");
            let mut started = None;
            for &(artifact, active, pending) in expected {
                let usage = counts[&("fixture".into(), artifact.to_owned())];
                assert_eq!(
                    (usage.active, usage.pending),
                    (active, pending),
                    "{counts:?}"
                );
                if active == 0 {
                    assert_eq!(usage.oldest_ms, None);
                } else {
                    started = usage.oldest_ms;
                }
            }
            started
        }

        // Reuse the real external fixture's source and synthetic account without
        // retaining the selection itself as a second dependency.
        async fn source(&self) -> wire::FrozenBinding {
            let input = selected(&self.store).await;
            self.check(&[("fixture-artifact", 0, 1)]).await;
            self.store
                .external_cancel(&CancelOperation {
                    command_id: Uuid::now_v7(),
                    operation_id: input.operation.id,
                    expected_revision: 1,
                })
                .await
                .unwrap();
            self.check(&[]).await;
            input.execution.binding
        }

        async fn bind(&self, source: &str, artifact: &str) -> JobKey {
            self.store
                .bind_job(Submit {
                    source_id: source.into(),
                    command_id: Uuid::now_v7().to_string(),
                    artifact: artifact.into(),
                    max_file_bytes: 1024,
                    start: Some(false),
                    ..Default::default()
                })
                .await
                .unwrap()
                .0
                .request
                .key
        }

        async fn started(&self, key: &JobKey) -> i64 {
            self.store
                .connection
                .query_one(
                    Query::select()
                        .column("lease_started_ms")
                        .from("weft_ingest_job")
                        .and_where(Expr::col("namespace").eq(&key.namespace))
                        .and_where(Expr::col("command_id").eq(&key.command_id)),
                )
                .await
                .unwrap()
                .unwrap()
                .try_get_by_index(0)
                .unwrap()
        }

        async fn inspect(
            &self,
            publish: &mut PublishOperation,
            outcome: wire::InspectExternalOutcome,
        ) {
            let input = InspectOperation {
                command_id: Uuid::now_v7(),
                operation_id: publish.operation_id,
                expected_revision: self
                    .store
                    .get_operation(publish.operation_id)
                    .await
                    .unwrap()
                    .revision,
                route: publish.route.clone(),
                context: Vec::new(),
            };
            self.store
                .external_claim(
                    input.command_id,
                    input.operation_id,
                    "inspect",
                    wire::digest(&input.command_id).unwrap(),
                )
                .await
                .unwrap();
            let plan = self.store.external_inspect_plan(&input).await.unwrap();
            let receipt = self
                .store
                .external_inspected(
                    &input,
                    wire::InspectExternalResponse {
                        accepted: plan.accepted,
                        outcome,
                    },
                )
                .await
                .unwrap();
            publish.expected_revision = receipt.revision;
        }
    }

    fn auth_failure() -> JobFailure {
        JobFailure {
            kind: FailureKind::Authentication,
            operation: "discover".into(),
            detail: "1".into(),
        }
    }

    #[tokio::test]
    async fn claims_across_pages_recover_and_keep_explicit_retries_until_cancel() {
        let root = tempfile::tempdir().unwrap();
        let url = format!("sqlite:{}", root.path().join("usage.db").display());
        let f = Fixture::open(&url).await;
        let source = f.source().await.source.id.to_string();
        let keys = [f.bind(&source, "v1").await, f.bind(&source, "v1").await];
        for _ in 0..PAGE {
            f.bind(&source, "v2").await;
        }
        f.check(&[("v1", 0, 2), ("v2", 0, PAGE)]).await;
        let worker = Uuid::now_v7().to_string();
        let first = f
            .jobs
            .claim(&keys[1], &f.store.node_id, &worker, 60_000)
            .await
            .unwrap();
        let oldest = f.started(&keys[1]).await;
        let second = f
            .jobs
            .claim(&keys[0], &f.store.node_id, &worker, 60_000)
            .await
            .unwrap();
        f.jobs.heartbeat(&first, 60_000).await.unwrap();
        assert_eq!(
            f.check(&[("v1", 2, 0), ("v2", 0, PAGE)]).await,
            Some(oldest)
        );
        f.jobs.fail(&second, auth_failure()).await.unwrap();
        f.close().await;

        let f = Fixture::open(&url).await;
        assert_eq!(
            f.check(&[("v1", 1, 1), ("v2", 0, PAGE)]).await,
            Some(oldest)
        );
        f.jobs
            .recover_worker(&f.store.node_id, &worker)
            .await
            .unwrap();
        f.jobs.pause_by_user(&keys[1]).await.unwrap();
        f.check(&[("v1", 0, 2), ("v2", 0, PAGE)]).await;
        f.store
            .remember_start(
                &Start {
                    command_id: keys[0].command_id.clone(),
                    anonymous: true,
                    route: Some(RouteChoice {
                        selection: Some(route_choice::Selection::Direct(true)),
                        ..Default::default()
                    })
                    .into(),
                    ..Default::default()
                },
                false,
            )
            .await
            .unwrap();
        let retry = f
            .jobs
            .claim(&keys[0], &f.store.node_id, &worker, 60_000)
            .await
            .unwrap();
        assert_eq!(retry.snapshot().attempt, 2);
        assert_eq!(
            f.check(&[("v1", 1, 1), ("v2", 0, PAGE)]).await,
            Some(f.started(&keys[0]).await)
        );
        for key in keys {
            f.jobs.cancel(&key).await.unwrap();
        }
        f.check(&[("v2", 0, PAGE)]).await;
        f.close().await;
    }

    #[tokio::test]
    async fn retained_failure_stops_blocking_only_after_durable_settlement() {
        let f = Fixture::open("sqlite::memory:").await;
        let source = f.source().await.source.id.to_string();
        let key = f.bind(&source, "v1").await;
        let tx = f.store.begin().await.unwrap();
        JobStore::retain_details_in_transaction(&tx, &key)
            .await
            .unwrap();
        tx.commit().await.unwrap();
        let claim = f
            .jobs
            .claim(&key, &f.store.node_id, "worker", 60_000)
            .await
            .unwrap();
        f.jobs.fail(&claim, auth_failure()).await.unwrap();
        f.check(&[("v1", 0, 1)]).await;
        let tx = f.store.begin().await.unwrap();
        JobStore::settle_unsuccessful_in_transaction(&tx, &key)
            .await
            .unwrap();
        tx.commit().await.unwrap();
        f.check(&[]).await;
        assert!(
            f.jobs
                .claim(&key, &f.store.node_id, "worker", 60_000)
                .await
                .is_err()
        );
        f.close().await;
    }

    #[tokio::test]
    async fn corrupt_live_binding_fails_closed_without_decoding_cancelled_history() {
        let f = Fixture::open("sqlite::memory:").await;
        let source = f.source().await.source.id.to_string();
        let key = f.bind(&source, "v1").await;
        binding::Entity::update_many()
            .col_expr(binding::Column::Payload, Expr::val(vec![0_u8]))
            .filter(binding::Column::CommandId.eq(&key.command_id))
            .exec(&f.store.connection)
            .await
            .unwrap();
        assert!(matches!(
            snapshot(&f.platform, &f.store.node_id).await,
            Err(Error::Schema)
        ));
        f.jobs.cancel(&key).await.unwrap();
        f.check(&[]).await;
        f.close().await;
    }

    fn subscription(node: &str, enabled: bool) -> SubscriptionItem {
        SubscriptionItem {
            item_id: Uuid::now_v7().to_string(),
            revision: 1,
            subscription: SubscriptionDraft {
                kind: SubscriptionKind::PublicIdentity,
                title: "Creator".into(),
                external_id: ExternalId {
                    namespace: "fixture:creator".into(),
                    value: "creator".into(),
                },
                source_provider: "fixture".into(),
                config: SubscriptionConfig {
                    enabled,
                    interval_secs: 3600,
                    filters: Default::default(),
                    route_policy: SubscriptionRoute::Direct,
                    execution_node_id: node.into(),
                    parent_item_id: None,
                    account_ref: None,
                    initial_window: None,
                },
            },
        }
    }

    fn outcome(state: &'static str, error: Option<connectrpc::ErrorCode>) -> RunOutcome {
        RunOutcome {
            state,
            discovered: 0,
            skipped: 0,
            published: 0,
            files: Default::default(),
            error,
            retry_after_ms: 0,
            diagnostic_label: None,
            paused_credential_revision: error.map(|_| 1),
        }
    }

    #[tokio::test]
    async fn subscription_claim_credential_pause_retry_and_preview_each_count_once() {
        let f = Fixture::open("sqlite::memory:").await;
        let store = &f.store;
        let item = subscription(&store.node_id, true);
        let preview = subscription(&store.node_id, false);
        for sub in [&item, &preview] {
            store.observe_subscription("space", sub, 10).await.unwrap();
        }
        let key = SubscriptionKey {
            item_id: preview.item_id.clone(),
            workspace_id: "space".into(),
            ..Default::default()
        };
        store
            .put_backfill(
                &key,
                PutSubscriptionBackfillRequest {
                    window_id: Uuid::now_v7().to_string(),
                    after: b"lo".to_vec(),
                    through: b"hi".to_vec(),
                    dry_run: true,
                    ..Default::default()
                },
                10,
            )
            .await
            .unwrap();
        let dry = store
            .admit_subscription("space", &preview, "v2", None, None, 10)
            .await
            .unwrap()
            .unwrap();
        let run = store
            .admit_subscription("space", &item, "v1", None, None, 10)
            .await
            .unwrap()
            .unwrap();
        f.check(&[("v1", 0, 1), ("v2", 1, 0)]).await;
        store
            .finish_subscription(Some(&preview), &dry, outcome("previewed", None), 11)
            .await
            .unwrap();
        let key = store::job_key(&run.command_id).unwrap();
        let claim = f
            .jobs
            .claim(&key, &store.node_id, "worker", 60_000)
            .await
            .unwrap();
        assert_eq!(f.check(&[("v1", 1, 0)]).await, Some(f.started(&key).await));
        f.jobs.fail(&claim, auth_failure()).await.unwrap();
        store
            .finish_subscription(
                Some(&item),
                &run,
                outcome("failed", Some(connectrpc::ErrorCode::Unauthenticated)),
                12,
            )
            .await
            .unwrap();
        f.check(&[("v1", 0, 1)]).await;
        assert!(store.resume_credential_run(&run, 1, 13).await.unwrap());
        f.check(&[("v1", 0, 1)]).await;
        assert!(store.restore_credential_pause(&run, 1).await.unwrap());
        assert!(
            store
                .leave_credential_pause(&run, 1, 14, false)
                .await
                .unwrap()
        );
        f.check(&[]).await;
        f.close().await;
    }

    #[tokio::test]
    async fn accepted_inspection_and_publication_keep_one_pin_through_ingest() {
        let f = Fixture::open("sqlite::memory:").await;
        let (mut publish, ready) = Box::pin(ready_publication(&f.store)).await;
        let pending = [("fixture-artifact", 0, 1)];
        f.check(&pending).await;
        for outcome in [
            wire::InspectExternalOutcome::Unknown { observation: None },
            wire::InspectExternalOutcome::Ready {
                version: ready.clone(),
            },
        ] {
            f.inspect(&mut publish, outcome).await;
            f.check(&pending).await;
        }
        let mut plan = f
            .store
            .external_publication_plan(&publish, wire::digest_bytes(b"publish"), None)
            .await
            .unwrap();
        f.check(&pending).await;
        f.jobs.submit(plan.request.clone()).await.unwrap();
        f.check(&pending).await;
        let key = &plan.request.key;
        f.jobs
            .claim(key, &f.store.node_id, "worker", 60_000)
            .await
            .unwrap();
        f.inspect(
            &mut publish,
            wire::InspectExternalOutcome::Unknown { observation: None },
        )
        .await;
        assert_eq!(
            f.check(&[("fixture-artifact", 1, 0)]).await,
            Some(f.started(key).await)
        );
        plan.job = Some(f.jobs.cancel(key).await.unwrap());
        f.store
            .external_publication_saved(publish.operation_id, &plan, true)
            .await
            .unwrap();
        f.check(&pending).await;
        f.inspect(
            &mut publish,
            wire::InspectExternalOutcome::Rejected {
                observation: ready.observation,
            },
        )
        .await;
        f.check(&[]).await;
        f.close().await;
    }

    #[tokio::test]
    async fn inventory_handoff_and_adopted_review_pin_only_the_owning_version() {
        let f = Fixture::open("sqlite::memory:").await;
        let source = f.source().await;
        let store = &f.store;
        let access = wire::AccountAccess {
            provider: source.provider,
            account: source.account,
            credential_revision: source.credential_revision,
            remote_account: source.remote_account.unwrap().reference,
        };
        let batch = Uuid::now_v7();
        let pending = [("fixture-artifact", 0, 1)];
        store
            .begin_inventory(batch, wire::digest(&batch).unwrap(), &access, "members")
            .await
            .unwrap();
        f.check(&pending).await;
        let receipt = store.seal_inventory(batch, false, None).await.unwrap();
        f.check(&pending).await;
        store
            .apply_inventory(batch, receipt.base_revision)
            .await
            .unwrap();
        f.check(&[]).await;

        let reference = |key: &str| wire::TypedRef {
            format: access.remote_account.format.clone(),
            key: key.into(),
        };
        let cycle = 2_100_000_000_000;
        let membership = wire::Membership {
            key: wire::MembershipKey {
                target: reference("target"),
                plan: reference("plan"),
            },
            label: "Plan".into(),
            target_display_name: None,
            target_handle: None,
            paid: Some(true),
            renews: Some(true),
            renews_at_ms: Some(cycle),
            expires_at_ms: None,
            expires_at_is_charge_time: false,
            state: wire::MembershipState::Active,
        };
        let route = RouteChoice {
            selection: Some(route_choice::Selection::Direct(true)),
            ..Default::default()
        };
        let account = access.account.id.to_string();
        let effect = records::PendingInventoryEffect {
            version: 1,
            effect_key: records::pending_auto_cancel_candidate_key(
                &account, "target", "plan", cycle,
            ),
            payload: PendingInventoryEffectPayload::AutoCancelCandidate {
                workspace_id: "space".into(),
                provider_id: "fixture".into(),
                artifact: "v2".into(),
                account_id: account.clone(),
                collection: "members".into(),
                membership: membership.clone(),
                billing_cycle_at_ms: cycle,
                route: route.clone(),
                reason_id: None,
            },
        };
        let tx = store.begin().await.unwrap();
        records::upsert_pending_effect_in(&tx, &effect)
            .await
            .unwrap();
        tx.commit().await.unwrap();
        f.check(&[("v2", 0, 1)]).await;

        let mut reservation = crate::InventoryAutoCancelReservation {
            account_id: account,
            provider_id: "fixture".into(),
            artifact: "v2".into(),
            remote_account_key: access.remote_account.key.clone(),
            target_key: "target".into(),
            plan_key: "plan".into(),
            billing_cycle_at_ms: cycle,
            credential_revision: 1,
            workspace_id: "space".into(),
            ..Default::default()
        };
        let tx = store.begin().await.unwrap();
        records::delete_pending_effect_in(&tx, "fixture", &effect.effect_key)
            .await
            .unwrap();
        records::upsert_inventory_auto_cancel_in(&tx, "space", &reservation)
            .await
            .unwrap();
        tx.commit().await.unwrap();
        f.check(&[("v2", 0, 1)]).await;

        let preview = Uuid::now_v7();
        let mut review = BillingReview {
            access: access.clone(),
            route,
            confirm: None,
            receipt: CancellationReceipt {
                preview_id: preview,
                account_id: access.account.id,
                digest: String::new(),
                terms: wire::CancellationTerms {
                    membership: membership.clone(),
                    effect: wire::CancellationEffect::KeepAccessUntilExpiry,
                    reasons: Vec::new(),
                    provider_revision: wire::digest(&membership).unwrap(),
                },
                confirmed_at_ms: None,
                state: CancellationState::Reviewed,
                verified: None,
            },
        };
        review.receipt.digest = review.terms_digest().unwrap();
        let receipt = store.save_billing_review(review).await.unwrap();
        f.check(&[("v2", 0, 1), ("fixture-artifact", 0, 1)]).await;
        let command = Uuid::now_v7();
        let confirm = || {
            store.fence_billing(
                preview,
                command,
                wire::digest(&command).unwrap(),
                &receipt.digest,
                None,
            )
        };
        assert!(confirm().await.unwrap().1);
        reservation.state = AutoCancelState::PendingVerification;
        reservation.review_preview_id = Some(preview.to_string());
        reservation.confirm_command_id = Some(command.to_string());
        let tx = store.begin().await.unwrap();
        records::upsert_inventory_auto_cancel_in(&tx, "space", &reservation)
            .await
            .unwrap();
        tx.commit().await.unwrap();
        f.check(&pending).await;
        assert!(!confirm().await.unwrap().1);
        store
            .update_billing(
                preview,
                &access,
                BillingUpdate::Verified(wire::CancellationVerification::RenewalOff {
                    membership: wire::Membership {
                        renews: Some(false),
                        ..membership
                    },
                }),
            )
            .await
            .unwrap();
        f.check(&[]).await;
        assert!(!confirm().await.unwrap().1);
        f.close().await;
    }
}
