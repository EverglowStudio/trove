//! Deterministic rolling-upgrade contract tests for Stream 2A:
//! 1. Monotonic write-epoch fencing across every ManagementStore write path and `enrichment.sqlite`.
//! 2. Reversible `Standby -> Active(E) -> PrepareHandoff/Demote -> Active(E+1) -> Rollback(E+2)`
//!    preserving 429 `ProviderHold`, `ProviderWindow`, credential pauses, retry deadlines, and
//!    billing fences without shortening cooldowns or duplicating settlement.
//! 3. Adopted `History` slot on Account X allowing concurrent `Ordinary` on another subscription
//!    of Account X across executor/artifact change while enforcing max 1 Ordinary + 1 History
//!    and respecting `max_concurrent_jobs == Some(1)` and provider/credential pauses.
//! 4. Cold-start scale test with 80 stored versions, 19 current plugins, 11 old recovery bindings,
//!    and 150+ completed historical bindings proving `<= 19/64` resident slots at boot, 0 missed
//!    recovery bindings, on-demand old-version loading, disaggregated `StartupTimings`, and 100%
//!    exact equivalence between batched SQL recovery and full-scan semantics.

use crate::{
    AdoptedRunKind, DetachedTransferExecutor, DetachedTransferOutcome, DetachedTransferRequest,
    Error, Management, ManagementStore, OwnerLifecycle,
    account_inventory::{
        AutoCancelPolicy, BillingReview, CancellationReceipt, CancellationState, PublicationRule,
        ReconciliationMode, ScheduledPull,
    },
    api::*,
    enrichment::{
        DerivedLookupKey, EnrichmentStore, MetadataLookupBackend, MetadataLookupInvocation,
        MetadataLookupProviderInfo, MetadataLookupResult, RunStatsDelta,
    },
    runtime::{scheduler::record_projection_error, versions::VersionCommitHookPoint},
    store::{
        self,
        entities::{binding, subscription_run as runs, subscription_runtime as states},
        jobs::RecoverySqlFilter,
        provider_calls::ProviderCalls,
        records,
        subscriptions::{PairProcess, RunKind, RunOutcome},
    },
};
use connectrpc::ConnectError;
use futures::future::BoxFuture;
use sea_orm::{ColumnTrait, EntityTrait, QueryFilter, Set};
use std::{
    collections::{BTreeMap, BTreeSet},
    future::Future,
    path::Path,
    pin::Pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicI64, AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::net::UnixListener;
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;
use trove_core::library::{
    Library,
    catalog::{
        ExternalId, SubscriptionConfig, SubscriptionDraft, SubscriptionFilters, SubscriptionKind,
        SubscriptionRoute,
    },
    views::ProviderManifestMetadata,
};
use trove_integration_protocol::{
    MetadataLookupAuthMode, MetadataLookupKey, MetadataLookupKeyKind,
};
use trove_integration_sdk::protocol as p;
use uuid::Uuid;
use weft_core::{files::FileStore, managed_files::ManagedFiles, service::Owner};
use weft_host_logging::Logging;
use weft_ingest::{
    Config as IngestConfig, IngestRuntime, JobRecord, JobState,
    jobs::{HandoffClaimExpectation, JobBudget},
};
use weft_plugin_host::{DataCallPolicy, Endpoint, Host, Registration};
use weft_plugin_sdk::{
    ActionRequest, ActionResponse, Call, DiscoverRequest, DiscoveryStream, Manifest,
    PROTOCOL_VERSION, Plugin, PluginStream, ReadRequest, Server as PluginServer,
};
use weft_storage::{Store, WriterFence};

const SPACE: &str = "rolling-contract";
const PROVIDER: &str = "fixture.rolling";

fn uuid() -> String {
    Uuid::now_v7().to_string()
}

fn direct_route() -> RouteChoice {
    RouteChoice {
        selection: Some(route_choice::Selection::Direct(true)),
        ..Default::default()
    }
}

fn sqlite_url(path: &Path) -> String {
    format!("sqlite:{}?mode=rwc", path.display())
}

async fn sync_owner_fence(owner: &Owner, fence: WriterFence) {
    owner
        .storage(move |store| {
            Box::pin(async move {
                store.set_writer_fence(fence);
                Ok(())
            })
        })
        .await
        .unwrap();
}

fn atomic_clock(now: &Arc<AtomicI64>) -> Arc<dyn Fn() -> i64 + Send + Sync> {
    let now = now.clone();
    Arc::new(move || now.load(Ordering::Acquire))
}

fn ingest_config(host: &Host) -> IngestConfig {
    IngestConfig {
        provider_capacity: host.capacity(),
        lease_ms: 60_000,
        call_timeout: Duration::from_secs(300),
        max_staging_bytes: 2 * 1024 * 1024,
    }
}

fn retry_after_error(seconds: &str) -> ConnectError {
    let mut rpc = ConnectError::resource_exhausted("provider rate limited");
    rpc.trailers_mut()
        .append("retry-after", seconds.parse().unwrap());
    rpc
}

fn sample_terms(target: &str, plan: &str, cycle_ms: i64) -> p::CancellationTerms {
    let membership = p::Membership {
        key: p::MembershipKey {
            target: p::TypedRef {
                format: p::Format {
                    name: "creator".into(),
                    version: 1,
                },
                key: target.into(),
            },
            plan: p::TypedRef {
                format: p::Format {
                    name: "plan".into(),
                    version: 1,
                },
                key: plan.into(),
            },
        },
        label: "Monthly".into(),
        target_display_name: Some("Creator".into()),
        target_handle: Some("creator_handle".into()),
        paid: Some(true),
        renews: Some(true),
        renews_at_ms: Some(cycle_ms),
        expires_at_ms: None,
        expires_at_is_charge_time: false,
        state: p::MembershipState::Active,
    };
    let effect = p::CancellationEffect::KeepAccessUntilExpiry;
    let reasons = Vec::new();
    let provider_revision = p::digest(&(&membership, effect, &reasons, "$10")).unwrap();
    p::CancellationTerms {
        membership,
        effect,
        reasons,
        provider_revision,
    }
}

fn sample_access(
    account_id: Uuid,
    revision: u64,
    credential_revision: u64,
    remote_id: &str,
    artifact: &str,
) -> p::AccountAccess {
    p::AccountAccess {
        provider: p::ProviderIdentity {
            provider_id: PROVIDER.into(),
            artifact: artifact.into(),
        },
        account: p::RecordRef {
            id: account_id,
            revision,
        },
        credential_revision,
        remote_account: p::TypedRef {
            format: p::Format {
                name: "account".into(),
                version: 1,
            },
            key: remote_id.into(),
        },
    }
}

fn sample_rule(
    store: &ManagementStore,
    account_id: Uuid,
    auto_cancel: Option<AutoCancelPolicy>,
    pull: Option<ScheduledPull>,
) -> PublicationRule {
    PublicationRule {
        enabled: true,
        workspace_id: SPACE.into(),
        identity_namespace: format!("{PROVIDER}:creator"),
        kind: SubscriptionKind::PublicIdentity,
        mode: ReconciliationMode::Conservative,
        paid_only: false,
        subscription: SubscriptionConfig {
            enabled: true,
            interval_secs: 86_400,
            account_ref: Some(account_id.to_string()),
            execution_node_id: store.node_id.clone(),
            route_policy: SubscriptionRoute::Direct,
            parent_item_id: None,
            initial_window: None,
            filters: SubscriptionFilters::default(),
        },
        include_targets: BTreeSet::new(),
        exclude_targets: BTreeSet::new(),
        pull,
        auto_cancel,
    }
}

struct MinimalPlugin {
    manifest: Manifest,
}

impl MinimalPlugin {
    fn new(plugin_id: &str, artifact: &str, max_concurrent_jobs: Option<u32>) -> Self {
        Self {
            manifest: Manifest {
                protocol_version: PROTOCOL_VERSION,
                plugin_id: plugin_id.into(),
                artifact: artifact.into(),
                instance_id: uuid(),
                capabilities: vec!["discover".into(), "read".into()],
                metadata: serde_json::to_vec(&ProviderManifestMetadata::default()).unwrap(),
                incremental_discovery: true,
                max_concurrent_jobs,
                ..Default::default()
            },
        }
    }
}

impl Plugin for MinimalPlugin {
    fn manifest(&self) -> Manifest {
        self.manifest.clone()
    }

    async fn discover_stream(
        &self,
        _call: Call,
        _request: DiscoverRequest,
    ) -> std::result::Result<DiscoveryStream, ConnectError> {
        Err(ConnectError::unimplemented("fixture discover"))
    }

    async fn read(
        &self,
        _call: Call,
        _request: ReadRequest,
    ) -> std::result::Result<PluginStream, ConnectError> {
        Err(ConnectError::unimplemented("fixture read"))
    }

    async fn action(
        &self,
        _call: Call,
        _request: ActionRequest,
    ) -> std::result::Result<ActionResponse, ConnectError> {
        Err(ConnectError::unimplemented("fixture action"))
    }
}

async fn spawn_socket_plugin(
    dir: &Path,
    socket_name: &str,
    plugin_id: &str,
    artifact: &str,
    max_concurrent_jobs: Option<u32>,
    stop: CancellationToken,
    tasks: &mut Vec<tokio::task::JoinHandle<()>>,
) -> Registration {
    let socket = dir.join(socket_name);
    let _ = std::fs::remove_file(&socket);
    let listener = UnixListener::bind(&socket).unwrap();
    let server =
        PluginServer::new(MinimalPlugin::new(plugin_id, artifact, max_concurrent_jobs)).unwrap();
    tasks.push(tokio::spawn(async move {
        let _ = server.serve(listener, stop).await;
    }));
    Registration {
        plugin_id: plugin_id.into(),
        artifact: artifact.into(),
        endpoint: Endpoint::DevelopmentSocket(socket),
        startup_timeout: Duration::from_secs(10),
        shutdown_timeout: Duration::from_secs(5),
    }
}

async fn create_account(store: &ManagementStore, provider: &str, remote_id: &str) -> Uuid {
    let account_id = Uuid::now_v7();
    store
        .mutate(Mutation {
            command_id: uuid(),
            expected_revision: 0,
            record: Some(Record {
                value: Some(record::Value::Account(Box::new(Account {
                    id: account_id.to_string(),
                    provider: provider.into(),
                    remote_id: remote_id.into(),
                    label: "Fixture Account".into(),
                    enabled: true,
                    ..Default::default()
                }))),
                ..Default::default()
            })
            .into(),
            ..Default::default()
        })
        .await
        .unwrap();
    store
        .put_credential(
            &account_id.to_string(),
            0,
            serde_json::to_vec(&serde_json::json!({
                "version": 1,
                "credentials": { "kind": "session", "cookie": "sid=fixture" }
            }))
            .unwrap(),
            &uuid(),
        )
        .await
        .unwrap();
    account_id
}

async fn create_source(store: &ManagementStore, provider: &str, remote_id: &str) -> String {
    let source_id = uuid();
    store
        .mutate(Mutation {
            command_id: uuid(),
            expected_revision: 0,
            record: Some(Record {
                value: Some(record::Value::Source(Box::new(Source {
                    id: source_id.clone(),
                    workspace_id: SPACE.into(),
                    provider: provider.into(),
                    remote_id: remote_id.into(),
                    execution_node_id: store.node_id.clone(),
                    label: format!("label-{remote_id}"),
                    entry_name: format!("entry-{remote_id}"),
                    enabled: true,
                    ..Default::default()
                }))),
                ..Default::default()
            })
            .into(),
            ..Default::default()
        })
        .await
        .unwrap();
    source_id
}

async fn create_subscription(
    library: &Library,
    store: &ManagementStore,
    provider: &str,
    account_id: Uuid,
    external_value: &str,
    now_ms: i64,
) -> trove_core::library::catalog::SubscriptionItem {
    let draft = SubscriptionDraft {
        source_provider: provider.into(),
        kind: SubscriptionKind::PublicIdentity,
        external_id: ExternalId {
            namespace: format!("{provider}:creator"),
            value: external_value.into(),
        },
        title: format!("Sub {external_value}"),
        config: SubscriptionConfig {
            enabled: true,
            interval_secs: 3600,
            account_ref: Some(account_id.to_string()),
            execution_node_id: store.node_id.clone(),
            route_policy: SubscriptionRoute::Direct,
            parent_item_id: None,
            initial_window: None,
            filters: SubscriptionFilters::default(),
        },
    };
    let item = library
        .catalog()
        .ensure_subscription(uuid(), draft)
        .await
        .unwrap();
    store
        .observe_subscription(SPACE, &item, now_ms)
        .await
        .unwrap();
    item
}

/// Requirement Test 1:
/// Stale `writer_epoch` rejects ALL fenced `ManagementStore` writes (subscription settlement,
/// `record_projection_error`, `compact_subscriptions`, `provider-hold` extension,
/// `defer_inventory_pull`, `named_uuid`, `enrichment.sqlite`, billing fence, and core record
/// mutation) with `Error::Fenced` and ZERO DB mutation.
async fn complete_empty_directory_job(
    platform: &Store,
    jobs: &weft_ingest::jobs::JobStore,
    node_id: &str,
    key: &weft_ingest::jobs::JobKey,
) {
    let claim = jobs.claim(key, node_id, "test-worker", 60_000).await.unwrap();
    let root = weft_ingest::jobs::SourceTarget {
        id: format!("root-{}", key.command_id),
        name: "root".into(),
        directory: true,
        size: None,
        version: String::new(),
        public_metadata: Vec::new(),
    };
    let target = jobs.record_root(&claim, root).await.unwrap();
    jobs.pin_publication(&claim, &target.key).await.unwrap();
    jobs.prepare(&claim, &target.key, None).await.unwrap();
    weft_ingest::jobs::publish_job_target(platform, &claim, &target.key)
        .await
        .unwrap();
    jobs.record_page(
        &claim,
        &target.key,
        &[],
        weft_ingest::jobs::DiscoveryPage::default(),
    )
    .await
    .unwrap();
    jobs.complete(&claim).await.unwrap();
}

#[tokio::test]
async fn stale_writer_epoch_rejects_all_fenced_management_writes_with_zero_mutation() {
    let temp = tempfile::tempdir_in("/tmp").unwrap();
    let db_path = temp.path().join("state.sqlite");
    let url = sqlite_url(&db_path);
    let now = Arc::new(AtomicI64::new(1_700_000_000_000));
    let clock = atomic_clock(&now);

    let owner_a = Owner::open(&url).await.unwrap();
    let platform_a = Arc::new(Store::open(&url).await.unwrap());
    let mut store_a =
        ManagementStore::open_with_job_budget(&platform_a, JobBudget::new(128).unwrap())
            .await
            .unwrap()
            .with_clock(clock.clone());
    store_a.attach_owner(&owner_a);
    let files_a = Arc::new(ManagedFiles::new(
        FileStore::open(temp.path().join("cas")).unwrap(),
    ));
    let host_a = Arc::new(Host::new());
    let ingest_a = Arc::new(
        IngestRuntime::open(
            platform_a.clone(),
            files_a.clone(),
            temp.path().join("staging-a"),
            ingest_config(&host_a),
        )
        .await
        .unwrap(),
    );
    let logging_a = Arc::new(Logging::open(temp.path().join("logs-a"), "info").unwrap());
    let data_root_a = temp.path().join("data-a");
    std::fs::create_dir_all(&data_root_a).unwrap();
    let mgmt_a = Management::new(
        store_a.clone(),
        platform_a.clone(),
        ingest_a.clone(),
        host_a.clone(),
        None,
        logging_a.clone(),
    )
    .with_enrichment_data_root(data_root_a.clone());

    let library_a = Library::local(owner_a.clone(), SPACE);
    library_a.catalog().initialize().await.unwrap();

    // Promote host-a to epoch 2 so all setup runs under a real active epoch.
    let epoch_a = platform_a
        .promote_writer_epoch(None, "host-a")
        .await
        .unwrap();
    assert_eq!(epoch_a, 2);
    sync_owner_fence(
        &owner_a,
        WriterFence::Active {
            epoch: epoch_a,
            holder_id: "host-a".into(),
        },
    )
    .await;

    // 1) Prepare subscription runs (active run for settlement & record_projection_error,
    //    plus finished compact_pending run for compact_subscriptions).
    let account_id = create_account(&store_a, PROVIDER, "remote-acct-1").await;
    let sub_item = create_subscription(
        &library_a,
        &store_a,
        PROVIDER,
        account_id,
        "creator-fenced-1",
        now.load(Ordering::Acquire),
    )
    .await;
    let active_cmd_id = uuid();
    let finished_cmd_id = uuid();
    // Submit a real ingest job for `finished_cmd_id`, mark it completed, and compact
    // it while host-a is still active so `compact_subscriptions` reaches the fenced
    // `runs::Entity` `compact_pending = false` write after host-a becomes stale.
    let finished_job_req = weft_ingest::jobs::SubmitJob {
        key: store::job_key(&finished_cmd_id).unwrap(),
        incremental: Some(weft_ingest::jobs::IncrementalDiscovery::Initial),
        publication_scope: format!("sub:{}:{}", sub_item.item_id, store_a.node_id),
        expected_root: None,
        target_node: store_a.node_id.clone(),
        plugin_id: PROVIDER.into(),
        artifact: "v1".into(),
        space: weft_storage::items::ItemSpaceKey {
            app_id: "trove".into(),
            workspace_id: SPACE.into(),
        },
        parent_item_id: None,
        source: "creator-fenced-1".into(),
        name: "creator-fenced-1".into(),
        max_file_bytes: 1024 * 1024,
    };
    {
        let tx = store_a.begin().await.unwrap();
        ManagementStore::lock(&tx).await.unwrap();
        weft_ingest::jobs::JobStore::submit_in_transaction(
            &tx,
            &finished_job_req,
            JobBudget::new(128).unwrap(),
        )
        .await
        .unwrap();
        runs::Entity::insert(runs::ActiveModel {
            command_id: Set(active_cmd_id.clone()),
            subscription_item_id: Set(sub_item.item_id.clone()),
            execution_node_id: Set(store_a.node_id.clone()),
            state: Set("running".into()),
            started_at_ms: Set(now.load(Ordering::Acquire)),
            finished_at_ms: Set(None),
            discovered: Set(0),
            skipped: Set(0),
            published: Set(0),
            error: Set(None),
            diagnostic_label: Set(None),
            failed: Set(0),
            compact_pending: Set(false),
            start_selectors: Set(serde_json::to_vec(&Start {
                command_id: active_cmd_id.clone(),
                account_id: Some(account_id.to_string()),
                route: Some(direct_route()).into(),
                ..Default::default()
            })
            .unwrap()),
            previous_checkpoint: Set(Vec::new()),
            committed_checkpoint: Set(Vec::new()),
            dry_request: Set(None),
            window_id: Set(None),
        })
        .exec_without_returning(&tx)
        .await
        .unwrap();
        states::Entity::update_many()
            .col_expr(
                states::Column::ActiveCommandId,
                sea_orm::sea_query::Expr::val(Some(active_cmd_id.clone())),
            )
            .filter(states::Column::SubscriptionItemId.eq(&sub_item.item_id))
            .exec(&tx)
            .await
            .unwrap();
        runs::Entity::insert(runs::ActiveModel {
            command_id: Set(finished_cmd_id.clone()),
            subscription_item_id: Set(sub_item.item_id.clone()),
            execution_node_id: Set(store_a.node_id.clone()),
            state: Set("completed".into()),
            started_at_ms: Set(now.load(Ordering::Acquire) - 10_000),
            finished_at_ms: Set(Some(now.load(Ordering::Acquire) - 5_000)),
            discovered: Set(1),
            skipped: Set(0),
            published: Set(0),
            error: Set(None),
            diagnostic_label: Set(None),
            failed: Set(0),
            compact_pending: Set(true),
            start_selectors: Set(Vec::new()),
            previous_checkpoint: Set(Vec::new()),
            committed_checkpoint: Set(Vec::new()),
            dry_request: Set(None),
            window_id: Set(None),
        })
        .exec_without_returning(&tx)
        .await
        .unwrap();
        store::finish(tx, Ok(())).await.unwrap();
    }
    complete_empty_directory_job(
        &platform_a,
        ingest_a.jobs(),
        &store_a.node_id,
        &finished_job_req.key,
    )
    .await;
    let active_run = runs::Entity::find_by_id(&active_cmd_id)
        .one(&store_a.connection)
        .await
        .unwrap()
        .unwrap();

    // 2) Prepare active inventory pull claim for defer_inventory_pull.
    let access = sample_access(account_id, 1, 1, "remote-acct-1", "v1");
    store_a
        .set_inventory_rule(
            &access,
            "memberships",
            0,
            sample_rule(
                &store_a,
                account_id,
                None,
                Some(ScheduledPull {
                    interval_secs: 60,
                    page_size: 50,
                    route: direct_route(),
                }),
            ),
        )
        .await
        .unwrap();
    let claim = store_a
        .claim_inventory_pull(now.load(Ordering::Acquire) + 120_000)
        .await
        .unwrap()
        .expect("due inventory pull claim");

    // 3) Prepare auto-cancel reservation for fence_auto_cancel_for_send.
    let cycle_ms = now.load(Ordering::Acquire) + 3_600_000;
    let terms = sample_terms("creator-fenced-1", "monthly", cycle_ms);
    let reservation = store_a
        .save_auto_cancel_reservation(
            None,
            None,
            &access,
            SPACE,
            Some("memberships"),
            &terms,
            direct_route(),
            None,
            false,
        )
        .await
        .unwrap();

    // 4) Prepare ProviderCalls with an open window before host-a becomes stale.
    let calls = ProviderCalls::attach(
        &store_a,
        SPACE,
        PROVIDER,
        &account_id.to_string(),
        Default::default(),
    )
    .await
    .unwrap();
    assert!(
        calls
            .enter_window("builtin", "v1", "host-a-proc")
            .await
            .unwrap()
            .is_none()
    );
    calls.admit().unwrap();
    calls.dispatched();

    // 5) Open enrichment.sqlite while host-a is active, and create a standby host pointing
    //    to an isolated standby data root to verify standby never creates enrichment.sqlite.
    let enrich_a = mgmt_a.enrichment_store().await.unwrap();
    assert!(data_root_a.join("enrichment.sqlite").exists());
    assert_eq!(enrich_a.list_runs(SPACE, 100).await.unwrap().len(), 0);

    let platform_standby = Arc::new(Store::open(&url).await.unwrap());
    let store_standby = ManagementStore::open_standby(platform_standby.clone(), 128)
        .await
        .unwrap();
    let ingest_standby = Arc::new(
        IngestRuntime::open_standby(
            platform_standby.clone(),
            files_a.clone(),
            temp.path().join("staging-standby"),
            ingest_config(&Host::new()),
            None,
            None,
        )
        .await
        .unwrap(),
    );
    let standby_data_root = temp.path().join("standby-data");
    let mgmt_standby = Management::new_standby(
        store_standby.clone(),
        platform_standby.clone(),
        ingest_standby.clone(),
        Arc::new(Host::new()),
        None,
        Arc::new(Logging::open(temp.path().join("logs-standby"), "info").unwrap()),
        None,
        None,
    )
    .with_enrichment_data_root(standby_data_root.clone());
    assert!(matches!(
        mgmt_standby.enrichment_store().await,
        Err(Error::Fenced)
    ));
    assert!(
        !standby_data_root.join("enrichment.sqlite").exists(),
        "standby must never create or open enrichment.sqlite"
    );

    // Promote host-b to epoch 3, fencing host-a (still holding epoch 2).
    let platform_b = Arc::new(Store::open(&url).await.unwrap());
    let epoch_b = platform_b
        .promote_writer_epoch(Some(epoch_a), "host-b")
        .await
        .unwrap();
    assert_eq!(epoch_b, 3);

    // Snapshot pre-attempt state on host-b.
    let active_before = runs::Entity::find_by_id(&active_cmd_id)
        .one(platform_b.connection())
        .await
        .unwrap()
        .unwrap();
    let finished_before = runs::Entity::find_by_id(&finished_cmd_id)
        .one(platform_b.connection())
        .await
        .unwrap()
        .unwrap();
    let rule_before = crate::account_inventory::schema::rule::Entity::find_by_id((
        account_id.to_string(),
        "memberships".to_owned(),
    ))
    .one(platform_b.connection())
    .await
    .unwrap()
    .unwrap();
    let cancels_before = crate::account_inventory::schema::cancellation::Entity::find()
        .all(platform_b.connection())
        .await
        .unwrap()
        .len();
    let named_key = *blake3::hash(b"fenced-named-uuid-key").as_bytes();

    // Every single write path on stale host-a MUST fail with Error::Fenced.
    // (1) Subscription settlement (`finish_subscription`)
    assert!(matches!(
        store_a
            .finish_subscription(
                Some(&sub_item),
                &active_run,
                RunOutcome {
                    state: "completed",
                    discovered: 1,
                    skipped: 0,
                    skip_counts: Default::default(),
                    published: 0,
                    files: Default::default(),
                    diagnostic_label: None,
                    error: None,
                    retry_after_ms: 0,
                    paused_credential_revision: None,
                },
                now.load(Ordering::Acquire) + 1_000,
            )
            .await,
        Err(Error::Fenced)
    ));

    // (2) `record_projection_error`
    assert!(matches!(
        record_projection_error(&store_a, &active_cmd_id, 13, "connect/internal").await,
        Err(Error::Fenced)
    ));

    // (3) `compact_subscriptions`
    assert!(matches!(
        mgmt_a.compact_subscriptions().await,
        Err(Error::Fenced)
    ));

    // (4) `provider-hold` extension (both direct and via `ProviderCalls::failed` + `drain`)
    assert!(matches!(
        store_a
            .extend_provider_hold(
                SPACE,
                PROVIDER,
                &account_id.to_string(),
                now.load(Ordering::Acquire) + 60_000,
            )
            .await,
        Err(Error::Fenced)
    ));
    calls.failed(&retry_after_error("45"));
    assert!(matches!(calls.drain().await, Err(Error::Fenced)));
    // `release_window()` on a fenced host treats handoff loss cleanly (`Ok(())`).
    assert!(calls.release_window().await.is_ok());

    // (5) `defer_inventory_pull`
    assert!(matches!(
        store_a
            .defer_inventory_pull(&claim, now.load(Ordering::Acquire) + 500_000)
            .await,
        Err(Error::Fenced)
    ));

    // (6) `named_uuid` reservation
    assert!(matches!(
        store_a.reserve_named_uuid(named_key).await,
        Err(Error::Fenced)
    ));

    // (7) `enrichment.sqlite` (both cached EnrichmentStore handle and Management::enrichment_store)
    assert!(matches!(
        enrich_a.create_run(SPACE, "scan", "{}", "{}").await,
        Err(Error::Fenced)
    ));
    assert!(matches!(mgmt_a.enrichment_store().await, Err(Error::Fenced)));

    // (8) Billing fence (`fence_auto_cancel_for_send`)
    assert!(matches!(
        store_a
            .fence_auto_cancel_for_send(
                SPACE,
                &reservation,
                &access,
                &terms,
                &direct_route(),
                true,
                Vec::new(),
            )
            .await,
        Err(Error::Fenced)
    ));

    // (9) Core record mutation (`mutate`)
    assert!(matches!(
        store_a
            .mutate(Mutation {
                command_id: uuid(),
                expected_revision: 0,
                record: Some(Record {
                    value: Some(record::Value::Source(Box::new(Source {
                        id: uuid(),
                        workspace_id: SPACE.into(),
                        provider: PROVIDER.into(),
                        remote_id: "should-not-write".into(),
                        execution_node_id: store_a.node_id.clone(),
                        label: "blocked".into(),
                        entry_name: "blocked".into(),
                        ..Default::default()
                    }))),
                    ..Default::default()
                })
                .into(),
                ..Default::default()
            })
            .await,
        Err(Error::Fenced)
    ));

    // Verify ZERO DB mutation across all affected tables on host-b's view!
    let active_after = runs::Entity::find_by_id(&active_cmd_id)
        .one(platform_b.connection())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(active_after, active_before);

    let finished_after = runs::Entity::find_by_id(&finished_cmd_id)
        .one(platform_b.connection())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(finished_after, finished_before);
    assert!(finished_after.compact_pending);

    let hold_after = records::provider_hold_until(
        platform_b.connection(),
        SPACE,
        PROVIDER,
        &account_id.to_string(),
    )
    .await
    .unwrap();
    assert_eq!(hold_after, None);

    let rule_after = crate::account_inventory::schema::rule::Entity::find_by_id((
        account_id.to_string(),
        "memberships".to_owned(),
    ))
    .one(platform_b.connection())
    .await
    .unwrap()
    .unwrap();
    assert_eq!(rule_after.next_pull_at_ms, rule_before.next_pull_at_ms);

    assert!(matches!(
        store_standby.lookup_named_uuid(named_key).await,
        Err(Error::NotFound)
    ));

    let cancels_after = crate::account_inventory::schema::cancellation::Entity::find()
        .all(platform_b.connection())
        .await
        .unwrap()
        .len();
    assert_eq!(cancels_after, cancels_before);

    assert_eq!(enrich_a.list_runs(SPACE, 100).await.unwrap().len(), 0);

    mgmt_standby.close().await.unwrap();
    mgmt_a.close().await.unwrap();
    ingest_standby.close().await.unwrap();
    ingest_a.close().await.unwrap();
}

/// Requirement Test 2:
/// `Standby -> Activate(epoch 2) -> PrepareHandoff/Resume -> PrepareHandoff/Demote ->
///  Host B Activate(epoch 3) -> Demote -> Rollback Host A Re-Activate(epoch 4)`
/// preserves 429 `ProviderHold`, `ProviderWindow`, credential pauses, retry deadlines,
/// and billing fences without shortening cooldowns or duplicating settlement; also
/// verifies extended `drain_counts()` reporting.
#[tokio::test]
async fn standby_activate_handoff_demote_reactivate_preserves_holds_windows_pauses_and_fences() {
    let temp = tempfile::tempdir_in("/tmp").unwrap();
    let db_path = temp.path().join("rolling.sqlite");
    let url = sqlite_url(&db_path);
    let now = Arc::new(AtomicI64::new(1_700_000_100_000));
    let clock = atomic_clock(&now);

    // Bootstrap schema v19 once and close bootstrap handles.
    {
        let boot_owner = Owner::open(&url).await.unwrap();
        let boot_platform = Arc::new(Store::open(&url).await.unwrap());
        let mut boot_store = ManagementStore::open(&boot_platform).await.unwrap();
        boot_store.attach_owner(&boot_owner);
        let lib = Library::local(boot_owner.clone(), SPACE);
        lib.catalog().initialize().await.unwrap();
        boot_platform.close_pools().await.unwrap();
    }

    let files = Arc::new(ManagedFiles::new(
        FileStore::open(temp.path().join("cas")).unwrap(),
    ));

    // Open Host A strictly in Standby mode.
    let owner_a = Owner::open(&url).await.unwrap();
    let platform_a = Arc::new(Store::open(&url).await.unwrap());
    let mut store_a = ManagementStore::open_standby(platform_a.clone(), 128)
        .await
        .unwrap()
        .with_clock(clock.clone());
    store_a.attach_owner(&owner_a);
    assert_eq!(store_a.writer_fence(), WriterFence::ReadOnly);

    let host_a = Arc::new(Host::new());
    let ingest_a = Arc::new(
        IngestRuntime::open_standby(
            platform_a.clone(),
            files.clone(),
            temp.path().join("staging-a"),
            ingest_config(&host_a),
            None,
            None,
        )
        .await
        .unwrap(),
    );
    let mgmt_a = Management::new_standby(
        store_a.clone(),
        platform_a.clone(),
        ingest_a.clone(),
        host_a.clone(),
        None,
        Arc::new(Logging::open(temp.path().join("logs-a"), "info").unwrap()),
        None,
        None,
    );
    assert!(!mgmt_a.is_owner_active());
    assert!(!mgmt_a.scheduler_running());
    assert!(matches!(mgmt_a.admit_work(), Err(Error::Conflict)));
    // Standby activate_owner before promoting epoch MUST fail with Error::Fenced.
    assert!(matches!(
        mgmt_a.activate_owner(SPACE, 2, &BTreeSet::new()).await,
        Err(Error::Fenced)
    ));

    // Promote Host A to epoch 2 and activate owner.
    let epoch_2 = platform_a
        .promote_writer_epoch(None, "host-a")
        .await
        .unwrap();
    assert_eq!(epoch_2, 2);
    sync_owner_fence(
        &owner_a,
        WriterFence::Active {
            epoch: epoch_2,
            holder_id: "host-a".into(),
        },
    )
    .await;
    ingest_a
        .activate_writer(&BTreeSet::new(), &BTreeSet::new())
        .await
        .unwrap();
    let report_a = mgmt_a
        .activate_owner(SPACE, epoch_2 as u64, &BTreeSet::new())
        .await
        .unwrap();
    assert_eq!(report_a.epoch, 2);
    assert!(mgmt_a.is_owner_active());
    assert!(mgmt_a.scheduler_running());
    assert!(mgmt_a.admit_work().is_ok());

    // Populate durable state under Host A (epoch 2):
    let account_id = create_account(&store_a, PROVIDER, "remote-acct-roll").await;
    let t0 = now.load(Ordering::Acquire);

    // 1) 429 ProviderHold (120s) + open ProviderWindow (dispatched)
    let calls_a = ProviderCalls::attach(
        &store_a,
        SPACE,
        PROVIDER,
        &account_id.to_string(),
        Default::default(),
    )
    .await
    .unwrap();
    assert!(
        calls_a
            .enter_window("builtin", "v1", "host-a-inst")
            .await
            .unwrap()
            .is_none()
    );
    calls_a.admit().unwrap();
    calls_a.dispatched();
    calls_a.failed(&retry_after_error("120"));
    let expected_hold_until = t0 + 120_000;

    // 2) Credential-paused subscription + retry-deadline subscription
    let lib_a = Library::local(owner_a.clone(), SPACE);
    let sub_cred = create_subscription(&lib_a, &store_a, PROVIDER, account_id, "sub-cred", t0).await;
    let sub_retry =
        create_subscription(&lib_a, &store_a, PROVIDER, account_id, "sub-retry", t0).await;
    let expected_retry_deadline = t0 + 90_000;
    {
        let tx = store_a.begin().await.unwrap();
        ManagementStore::lock(&tx).await.unwrap();
        states::Entity::update_many()
            .col_expr(
                states::Column::PausedReason,
                sea_orm::sea_query::Expr::val(Some("credentials".to_owned())),
            )
            .col_expr(
                states::Column::PausedCredentialRevision,
                sea_orm::sea_query::Expr::val(Some(1i64)),
            )
            .filter(states::Column::SubscriptionItemId.eq(&sub_cred.item_id))
            .exec(&tx)
            .await
            .unwrap();
        states::Entity::update_many()
            .col_expr(
                states::Column::NextCheckAtMs,
                sea_orm::sea_query::Expr::val(Some(expected_retry_deadline)),
            )
            .filter(states::Column::SubscriptionItemId.eq(&sub_retry.item_id))
            .exec(&tx)
            .await
            .unwrap();
        store::finish(tx, Ok(())).await.unwrap();
    }

    // 3) Extended drain_counts() coverage:
    //    - 1 dispatch_fenced row in trove_management_external_dispatch
    //    - 1 active pull_command row in trove_management_inventory_rule
    //    - 1 active PendingVerification fenced row + 1 verified RenewalOff dedup row in trove_management_inventory_cancel
    let access_a = sample_access(account_id, 1, 1, "remote-acct-roll", "v1");
    store_a
        .set_inventory_rule(
            &access_a,
            "memberships",
            0,
            sample_rule(
                &store_a,
                account_id,
                Some(AutoCancelPolicy {
                    enabled: true,
                    target_overrides: BTreeMap::new(),
                    route: direct_route(),
                    reason_id: None,
                    anti_renewal_priority: false,
                }),
                Some(ScheduledPull {
                    interval_secs: 60,
                    page_size: 50,
                    route: direct_route(),
                }),
            ),
        )
        .await
        .unwrap();
    let _pull_claim = store_a
        .claim_inventory_pull(t0 + 120_000)
        .await
        .unwrap()
        .expect("inventory pull claim");

    let ext_dispatch_id = uuid();
    let pending_cancel_id = Uuid::now_v7();
    let verified_cancel_id = Uuid::now_v7();
    {
        use crate::account_inventory::schema::cancellation;
        use crate::external::entities::dispatch as ext_dispatch;
        let tx = store_a.begin().await.unwrap();
        ManagementStore::lock(&tx).await.unwrap();
        ext_dispatch::Entity::insert(ext_dispatch::ActiveModel {
            id: Set(ext_dispatch_id.clone()),
            node_id: Set(store_a.node_id.clone()),
            operation_id: Set(uuid()),
            parent_id: Set(None),
            operation_revision: Set(1),
            confirmation_id: Set(uuid()),
            quote_digest: Set("0".repeat(64)),
            request_digest: Set("1".repeat(64)),
            quote: Set(b"{}".to_vec()),
            request: Set(b"{}".to_vec()),
            consent_source: Set("user".into()),
            confirmed_at_ms: Set(t0),
            phase: Set("dispatch_fenced".into()),
            outcome: Set(None),
            uncertainty: Set(None),
        })
        .exec_without_returning(&tx)
        .await
        .unwrap();

        let mk_review = |preview_id: Uuid, target: &str, state: CancellationState| {
            let terms = sample_terms(target, "monthly", t0 + 3_600_000);
            let digest = p::digest(&terms).unwrap().to_hex();
            let review = BillingReview {
                access: sample_access(account_id, 1, 1, "remote-acct-roll", "v1"),
                route: direct_route(),
                receipt: CancellationReceipt {
                    preview_id,
                    account_id,
                    digest: digest.clone(),
                    terms,
                    confirmed_at_ms: Some(t0),
                    state,
                    verified: None,
                },
                confirm: None,
            };
            (digest, serde_json::to_vec(&review).unwrap())
        };
        let (d1, p1) = mk_review(
            pending_cancel_id,
            "creator-billing-pending",
            CancellationState::PendingVerification,
        );
        cancellation::Entity::insert(cancellation::ActiveModel {
            id: Set(pending_cancel_id.to_string()),
            member: Set("member-pending".into()),
            fenced: Set(true),
            preview_digest: Set(d1),
            confirm_command: Set(Some(uuid())),
            payload: Set(p1),
        })
        .exec_without_returning(&tx)
        .await
        .unwrap();
        let (d2, p2) = mk_review(
            verified_cancel_id,
            "creator-billing-done",
            CancellationState::RenewalOff,
        );
        cancellation::Entity::insert(cancellation::ActiveModel {
            id: Set(verified_cancel_id.to_string()),
            member: Set("member-done".into()),
            fenced: Set(true),
            preview_digest: Set(d2),
            confirm_command: Set(Some(uuid())),
            payload: Set(p2),
        })
        .exec_without_returning(&tx)
        .await
        .unwrap();
        store::finish(tx, Ok(())).await.unwrap();
    }

    let detailed = store_a.drain_counts_detailed().await.unwrap();
    assert_eq!(detailed.external_dispatch_fenced, 1);
    assert_eq!(detailed.inventory_pull_active, 1);
    assert_eq!(
        detailed.billing_cancel_fenced, 1,
        "only PendingVerification fenced cancel counts as active billing, not verified RenewalOff dedup"
    );

    // Prepare handoff while dispatch_fenced + billing fence are active:
    // pauses admission, stops all 5 loops, flushes pending 429 hold, and closes ProviderWindow.
    let summary_busy = mgmt_a.prepare_handoff(1).await.unwrap();
    assert!(!summary_busy.drained_cleanly);
    assert_eq!(summary_busy.active_external, 1);
    assert_eq!(summary_busy.active_billing, 1);
    assert!(!mgmt_a.scheduler_running());
    assert!(!mgmt_a.stop.is_cancelled());
    assert!(matches!(mgmt_a.admit_work(), Err(Error::Conflict)));

    // Verify prepare_handoff flushed the 429 ProviderHold AND closed the open ProviderWindow!
    let saved_hold = records::provider_hold_until(
        &store_a.connection,
        SPACE,
        PROVIDER,
        &account_id.to_string(),
    )
    .await
    .unwrap();
    assert_eq!(saved_hold, Some(expected_hold_until));
    let saved_window = records::provider_window(
        &store_a.connection,
        SPACE,
        PROVIDER,
        &account_id.to_string(),
    )
    .await
    .unwrap()
    .expect("closed provider window must persist");
    assert_eq!(saved_window.until_ms, Some(t0 + 300_000));

    // Abort handoff before candidate promotion -> resume_from_handoff restarts all 5 loops!
    mgmt_a.resume_from_handoff(SPACE).await.unwrap();
    assert!(mgmt_a.is_owner_active());
    assert!(mgmt_a.scheduler_running());
    assert!(mgmt_a.admit_work().is_ok());

    // Clear the synthetic external dispatch row so handoff can quiesce external critical sections
    // (leaving the PendingVerification billing fence persisted to prove it survives handoff intact).
    {
        use crate::external::entities::dispatch as ext_dispatch;
        let tx = store_a.begin().await.unwrap();
        ManagementStore::lock(&tx).await.unwrap();
        ext_dispatch::Entity::delete_by_id(&ext_dispatch_id)
            .exec(&tx)
            .await
            .unwrap();
        store::finish(tx, Ok(())).await.unwrap();
    }

    // Demote Host A cleanly without killing process_stop.
    let _ = mgmt_a.prepare_handoff(1).await.unwrap();
    mgmt_a.demote_owner().await.unwrap();
    ingest_a.deactivate_writer().await.unwrap();
    assert_eq!(store_a.writer_fence(), WriterFence::ReadOnly);
    assert!(!mgmt_a.is_owner_active());
    assert!(!mgmt_a.scheduler_running());
    assert!(!mgmt_a.stop.is_cancelled());

    // Host B starts in Standby, promotes to epoch 3, and activates!
    let owner_b = Owner::open(&url).await.unwrap();
    let platform_b = Arc::new(Store::open(&url).await.unwrap());
    let mut store_b = ManagementStore::open_standby(platform_b.clone(), 128)
        .await
        .unwrap()
        .with_clock(clock.clone());
    store_b.attach_owner(&owner_b);
    let host_b = Arc::new(Host::new());
    let ingest_b = Arc::new(
        IngestRuntime::open_standby(
            platform_b.clone(),
            files.clone(),
            temp.path().join("staging-b"),
            ingest_config(&host_b),
            None,
            None,
        )
        .await
        .unwrap(),
    );
    let mgmt_b = Management::new_standby(
        store_b.clone(),
        platform_b.clone(),
        ingest_b.clone(),
        host_b.clone(),
        None,
        Arc::new(Logging::open(temp.path().join("logs-b"), "info").unwrap()),
        None,
        None,
    );

    let epoch_3 = platform_b
        .promote_writer_epoch(Some(epoch_2), "host-b")
        .await
        .unwrap();
    assert_eq!(epoch_3, 3);
    sync_owner_fence(
        &owner_b,
        WriterFence::Active {
            epoch: epoch_3,
            holder_id: "host-b".into(),
        },
    )
    .await;
    ingest_b
        .activate_writer(&BTreeSet::new(), &BTreeSet::new())
        .await
        .unwrap();
    let report_b = mgmt_b
        .activate_owner(SPACE, epoch_3 as u64, &BTreeSet::new())
        .await
        .unwrap();
    assert_eq!(report_b.epoch, 3);
    assert!(mgmt_b.scheduler_running());

    // Advance virtual clock by 10s (still well inside both 120s 429 hold and 300s window!).
    now.store(t0 + 10_000, Ordering::Release);
    let hold_key = records::provider_hold_key(SPACE, PROVIDER, &account_id.to_string()).unwrap();
    assert_eq!(
        store_b.active_holds.deadline_for_test(&hold_key),
        Some(expected_hold_until),
        "activate_owner must immediately hydrate active_holds from SQL without shortening cooldown"
    );
    let calls_b = ProviderCalls::attach(
        &store_b,
        SPACE,
        PROVIDER,
        &account_id.to_string(),
        Default::default(),
    )
    .await
    .unwrap();
    // Different process instance on Host B MUST wait out the preserved 300s ProviderWindow!
    let wait = calls_b
        .enter_window("builtin", "v1", "host-b-inst")
        .await
        .unwrap();
    assert!(
        wait.is_some(),
        "Host B replacement process must respect preserved ProviderWindow cooldown"
    );
    // And 429 ProviderHold denies admission with full remaining 110s!
    let denied = calls_b.admit().unwrap_err();
    assert_eq!(
        store::retry::rpc_wait_ms(&denied, now.load(Ordering::Acquire)),
        110_000
    );

    // Verify credential pause, retry deadline, and billing fence survived intact on Host B.
    let cred_row = states::Entity::find_by_id(&sub_cred.item_id)
        .one(&store_b.connection)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(cred_row.paused_reason.as_deref(), Some("credentials"));
    assert_eq!(cred_row.paused_credential_revision, Some(1));
    let retry_row = states::Entity::find_by_id(&sub_retry.item_id)
        .one(&store_b.connection)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(retry_row.next_check_at_ms, Some(expected_retry_deadline));
    let b_counts = store_b.drain_counts_detailed().await.unwrap();
    assert_eq!(b_counts.billing_cancel_fenced, 1);

    // Rollback to the SAME Host A instance at epoch 4!
    mgmt_b.demote_owner().await.unwrap();
    ingest_b.deactivate_writer().await.unwrap();
    let epoch_4 = platform_a
        .promote_writer_epoch(Some(epoch_3), "host-a-rollback")
        .await
        .unwrap();
    assert_eq!(epoch_4, 4);
    sync_owner_fence(
        &owner_a,
        WriterFence::Active {
            epoch: epoch_4,
            holder_id: "host-a-rollback".into(),
        },
    )
    .await;
    ingest_a
        .activate_writer(&BTreeSet::new(), &BTreeSet::new())
        .await
        .unwrap();
    let report_rollback = mgmt_a
        .activate_owner(SPACE, epoch_4 as u64, &BTreeSet::new())
        .await
        .unwrap();
    assert_eq!(report_rollback.epoch, 4);
    assert!(mgmt_a.is_owner_active());
    assert!(mgmt_a.scheduler_running());
    assert_eq!(
        store_a.active_holds.deadline_for_test(&hold_key),
        Some(expected_hold_until)
    );
    let rollback_hold = records::provider_hold_until(
        &store_a.connection,
        SPACE,
        PROVIDER,
        &account_id.to_string(),
    )
    .await
    .unwrap();
    assert_eq!(rollback_hold, Some(expected_hold_until));
    let rollback_window = records::provider_window(
        &store_a.connection,
        SPACE,
        PROVIDER,
        &account_id.to_string(),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(rollback_window.until_ms, Some(t0 + 300_000));
    assert_eq!(
        store_a
            .drain_counts_detailed()
            .await
            .unwrap()
            .billing_cancel_fenced,
        1
    );

    drop(calls_a);
    drop(calls_b);
    mgmt_b.close().await.unwrap();
    mgmt_a.close().await.unwrap();
    ingest_b.close().await.unwrap();
    ingest_a.close().await.unwrap();
}

/// Requirement Test 3:
/// Adopted `History` slot on Account X allows concurrent `Ordinary` on another subscription
/// of Account X (even across executor/artifact change) while blocking a second `History`,
/// second `Ordinary`, same-subscription, `Exclusive` (`max_concurrent_jobs == Some(1)`),
/// different provider, and preserving `provider-hold` / 429 / credential pauses.
#[tokio::test]
async fn adopted_history_slot_allows_concurrent_ordinary_across_executor_change_and_enforces_limits()
{
    let temp = tempfile::tempdir_in("/tmp").unwrap();
    let db_path = temp.path().join("adopted.sqlite");
    let url = sqlite_url(&db_path);
    let now = Arc::new(AtomicI64::new(1_700_000_200_000));
    let clock = atomic_clock(&now);

    let owner = Owner::open(&url).await.unwrap();
    let platform = Arc::new(Store::open(&url).await.unwrap());
    let mut store = ManagementStore::open(&platform)
        .await
        .unwrap()
        .with_clock(clock.clone());
    store.attach_owner(&owner);
    let files = Arc::new(ManagedFiles::new(
        FileStore::open(temp.path().join("cas")).unwrap(),
    ));
    let host = Arc::new(Host::new());
    let ingest = Arc::new(
        IngestRuntime::open(
            platform.clone(),
            files.clone(),
            temp.path().join("staging"),
            ingest_config(&host),
        )
        .await
        .unwrap(),
    );
    let mgmt = Management::new(
        store.clone(),
        platform.clone(),
        ingest.clone(),
        host.clone(),
        None,
        Arc::new(Logging::open(temp.path().join("logs"), "info").unwrap()),
    );
    let library = Library::local(owner.clone(), SPACE);
    library.catalog().initialize().await.unwrap();

    let account_x = create_account(&store, PROVIDER, "acct-x").await;
    let account_str = account_x.to_string();
    let sub_hist = create_subscription(
        &library,
        &store,
        PROVIDER,
        account_x,
        "creator-hist",
        now.load(Ordering::Acquire),
    )
    .await;
    let sub_ord_1 = create_subscription(
        &library,
        &store,
        PROVIDER,
        account_x,
        "creator-ord-1",
        now.load(Ordering::Acquire),
    )
    .await;
    let sub_ord_2 = create_subscription(
        &library,
        &store,
        PROVIDER,
        account_x,
        "creator-ord-2",
        now.load(Ordering::Acquire),
    )
    .await;
    let sub_hist_2 = create_subscription(
        &library,
        &store,
        PROVIDER,
        account_x,
        "creator-hist-2",
        now.load(Ordering::Acquire),
    )
    .await;

    // Register Host A's live detached History transfer on Account X (old artifact + old executor).
    let adopted_guard = mgmt.register_adopted_subscription_slot(
        &account_str,
        &sub_hist.item_id,
        AdoptedRunKind::History,
        PROVIDER,
        "artifact-old-host-a",
        "executor-old-host-a",
    );

    // Host B uses a NEW artifact and NEW executor build after rolling upgrade.
    let new_host_b = PairProcess::new("executor-new-host-b", PROVIDER, "artifact-new-host-b");

    // 1) Concurrent Ordinary on a DIFFERENT subscription of Account X MUST succeed!
    let ord_guard = mgmt
        .try_acquire_account_slot(
            &account_str,
            &sub_ord_1.item_id,
            RunKind::Ordinary,
            Some(&new_host_b),
        )
        .expect("Ordinary must pair with adopted History across executor/host change");

    // 2) While History + Ordinary are active: second Ordinary, second History, and same-sub MUST block!
    assert!(
        mgmt.try_acquire_account_slot(
            &account_str,
            &sub_ord_2.item_id,
            RunKind::Ordinary,
            Some(&new_host_b),
        )
        .is_err()
    );
    assert!(
        mgmt.try_acquire_account_slot(
            &account_str,
            &sub_hist_2.item_id,
            RunKind::History,
            Some(&new_host_b),
        )
        .is_err()
    );
    assert!(
        mgmt.try_acquire_account_slot(
            &account_str,
            &sub_hist.item_id,
            RunKind::Ordinary,
            Some(&new_host_b),
        )
        .is_err()
    );

    // Drop Ordinary; adopted History remains active.
    drop(ord_guard);

    // 3) Second History MUST STILL block!
    assert!(
        mgmt.try_acquire_account_slot(
            &account_str,
            &sub_hist_2.item_id,
            RunKind::History,
            Some(&new_host_b),
        )
        .is_err()
    );

    // 4) Exclusive (e.g. provider with max_concurrent_jobs == Some(1)) MUST block!
    assert!(
        mgmt.try_acquire_account_slot(&account_str, &sub_ord_1.item_id, RunKind::Exclusive, None)
            .is_err()
    );

    // 5) Different provider on same account MUST block!
    let other_provider = PairProcess::new("executor-new-host-b", "other.provider", "v1");
    assert!(
        mgmt.try_acquire_account_slot(
            &account_str,
            &sub_ord_1.item_id,
            RunKind::Ordinary,
            Some(&other_provider),
        )
        .is_err()
    );

    // 6) Verify SQL-level `has_conflicting_account_run` / `account_blocker` consistency:
    //    Insert an active History run + binding on `sub_hist` with Host A's old executor/artifact.
    let hist_cmd_id = uuid();
    let window_id = uuid();
    let binding_req = weft_ingest::jobs::SubmitJob {
        key: store::job_key(&hist_cmd_id).unwrap(),
        incremental: Some(weft_ingest::jobs::IncrementalDiscovery::Backfill {
            after: b"history".to_vec(),
            through: b"cursor-1".to_vec(),
        }),
        publication_scope: format!("sub:{}:{}", sub_hist.item_id, store.node_id),
        expected_root: None,
        target_node: store.node_id.clone(),
        plugin_id: PROVIDER.into(),
        artifact: "artifact-old-host-a".into(),
        space: weft_storage::items::ItemSpaceKey {
            app_id: "trove".into(),
            workspace_id: SPACE.into(),
        },
        parent_item_id: None,
        source: "creator-hist".into(),
        name: "creator-hist".into(),
        max_file_bytes: 1024 * 1024,
    };
    let hist_binding = store::Binding {
        source_id: sub_hist.item_id.clone(),
        source_revision: 0,
        executor: "executor-old-host-a".into(),
        start_on_submit: true,
        recovery_start: None,
        view: None,
        placement: None,
        capture_writeback: None,
        request: binding_req,
    };
    {
        let tx = store.begin().await.unwrap();
        ManagementStore::lock(&tx).await.unwrap();
        let mut row = binding::ActiveModel {
            command_id: Set(hist_cmd_id.clone()),
            digest: Set(hist_binding.request.digest().unwrap()),
            source_id: Set(sub_hist.item_id.clone()),
            ..Default::default()
        };
        store::binding_projection::set(&mut row, &hist_binding).unwrap();
        binding::Entity::insert(row)
            .exec_without_returning(&tx)
            .await
            .unwrap();
        runs::Entity::insert(runs::ActiveModel {
            command_id: Set(hist_cmd_id.clone()),
            subscription_item_id: Set(sub_hist.item_id.clone()),
            execution_node_id: Set(store.node_id.clone()),
            state: Set("running".into()),
            started_at_ms: Set(now.load(Ordering::Acquire)),
            finished_at_ms: Set(None),
            discovered: Set(0),
            skipped: Set(0),
            published: Set(0),
            error: Set(None),
            diagnostic_label: Set(None),
            failed: Set(0),
            compact_pending: Set(false),
            start_selectors: Set(serde_json::to_vec(&Start {
                command_id: hist_cmd_id.clone(),
                account_id: Some(account_str.clone()),
                route: Some(direct_route()).into(),
                ..Default::default()
            })
            .unwrap()),
            previous_checkpoint: Set(Vec::new()),
            committed_checkpoint: Set(Vec::new()),
            dry_request: Set(None),
            window_id: Set(Some(window_id.clone())),
        })
        .exec_without_returning(&tx)
        .await
        .unwrap();
        let backfill_queue = vec![SubscriptionBackfillWindow {
            window_id: window_id.clone(),
            after: b"trove.history.v1".to_vec(),
            history: Some(SubscriptionHistoryProgress::default()).into(),
            ..Default::default()
        }];
        states::Entity::update_many()
            .col_expr(
                states::Column::ActiveCommandId,
                sea_orm::sea_query::Expr::val(Some(hist_cmd_id.clone())),
            )
            .col_expr(
                states::Column::BackfillWindows,
                sea_orm::sea_query::Expr::val(serde_json::to_vec(&backfill_queue).unwrap()),
            )
            .filter(states::Column::SubscriptionItemId.eq(&sub_hist.item_id))
            .exec(&tx)
            .await
            .unwrap();
        store::finish(tx, Ok(())).await.unwrap();
    }
    store.set_adopted_commands(&BTreeSet::from([hist_cmd_id.clone()]));
    // SQL account_blocker allows Ordinary on sub_ord_1 across executor/artifact change!
    assert!(
        !store
            .has_conflicting_account_run(
                &store.node_id,
                &account_str,
                &sub_ord_1.item_id,
                RunKind::Ordinary,
                Some(&new_host_b),
            )
            .await
            .unwrap()
    );
    // SQL account_blocker STILL blocks second History on sub_hist_2!
    assert!(
        store
            .has_conflicting_account_run(
                &store.node_id,
                &account_str,
                &sub_hist_2.item_id,
                RunKind::History,
                Some(&new_host_b),
            )
            .await
            .unwrap()
    );

    // 7) Verify provider-hold (429) on Account X is still strictly enforced!
    store
        .extend_provider_hold(
            SPACE,
            PROVIDER,
            &account_str,
            now.load(Ordering::Acquire) + 60_000,
        )
        .await
        .unwrap();
    let calls = ProviderCalls::attach(&store, SPACE, PROVIDER, &account_str, Default::default())
        .await
        .unwrap();
    assert!(calls.admit().is_err());

    // 8) Dropping AdoptedAccountGuard releases Account X and wakes deferred waiters!
    let notified = store.schedule_changed.notified();
    tokio::pin!(notified);
    notified.as_mut().enable();
    adopted_guard.release();
    notified.await;

    // After release, a fresh History run on sub_hist_2 can now acquire Account X.
    let fresh_hist = mgmt
        .try_acquire_account_slot(
            &account_str,
            &sub_hist_2.item_id,
            RunKind::History,
            Some(&new_host_b),
        )
        .expect("releasing adopted History must free lane for next History run");
    drop(fresh_hist);

    // Non-adopted runs with mismatched executor/artifact STILL strictly block in SQL!
    mgmt.unregister_adopted_command(&hist_cmd_id);
    assert!(
        store
            .has_conflicting_account_run(
                &store.node_id,
                &account_str,
                &sub_ord_1.item_id,
                RunKind::Ordinary,
                Some(&new_host_b),
            )
            .await
            .unwrap(),
        "non-adopted runs must keep strict (executor, provider, artifact) equality"
    );

    mgmt.close().await.unwrap();
    ingest.close().await.unwrap();
}

/// Requirement Test 4:
/// Cold-start scale test with **80 stored versions, 19 current plugins, 11 old recovery bindings**
/// plus 150+ completed & already-projected historical bindings:
/// - Proves `<= 19/64` resident slots at boot (down from 30/64!)
/// - Proves 0 missed recovery bindings and on-demand loading of `"stored"` old bindings
/// - Proves disaggregated `StartupTimings` are populated
/// - Proves batched SQL binding recovery matches full-scan semantics 100%
/// - Proves executor binary path caching avoids repeated re-hashing
#[tokio::test]
async fn cold_start_scale_80_stored_19_current_11_recovery_keeps_19_resident_and_batched_matches_full_scan()
{
    let temp = tempfile::tempdir_in("/tmp").unwrap();
    let db_path = temp.path().join("scale.sqlite");
    let url = sqlite_url(&db_path);
    let plugin_stop = CancellationToken::new();
    let mut plugin_tasks = Vec::new();

    let owner = Owner::open(&url).await.unwrap();
    let platform = Arc::new(Store::open(&url).await.unwrap());
    let mut store = ManagementStore::open_with_job_budget(&platform, JobBudget::new(4096).unwrap())
        .await
        .unwrap();
    store.attach_owner(&owner);
    let files = Arc::new(ManagedFiles::new(
        FileStore::open(temp.path().join("cas")).unwrap(),
    ));
    let host = Arc::new(Host::new());
    let ingest = Arc::new(
        IngestRuntime::open(
            platform.clone(),
            files.clone(),
            temp.path().join("staging"),
            ingest_config(&host),
        )
        .await
        .unwrap(),
    );
    let library = Library::local(owner.clone(), SPACE);
    library.catalog().initialize().await.unwrap();

    // Create 19 current plugins (p00..p18) and 80 stored historical versions (11 pinned
    // by old recovery bindings + 69 unpinned historical versions).
    let mut base_inputs = Vec::new();
    let mut index_entries = Vec::new();
    let mut release_sockets: BTreeMap<String, (String, String, std::path::PathBuf)> =
        BTreeMap::new();

    for i in 0..19usize {
        let plugin_id = format!("fixture.p{i:02}");
        let artifact = "v-current".to_owned();
        let reg = spawn_socket_plugin(
            temp.path(),
            &format!("cur-{i:02}.sock"),
            &plugin_id,
            &artifact,
            None,
            plugin_stop.clone(),
            &mut plugin_tasks,
        )
        .await;
        base_inputs.push((reg, None));
        index_entries.push(serde_json::json!({
            "key": [plugin_id, artifact],
            "release": "",
            "current": true,
        }));
    }

    let mut old_recovery_keys = Vec::new();
    for j in 0..80usize {
        let plugin_id = format!("fixture.p{:02}", j % 19);
        let artifact = format!("v-old-{j:03}");
        let release = format!("rel-{j:03}");
        let sock_path = temp.path().join(format!("old-{j:03}.sock"));
        if j < 11 {
            // Spawn live socket servers for the 11 old recovery bindings so on-demand
            // loading can actually perform a full SDK handshake when invoked!
            let _ = spawn_socket_plugin(
                temp.path(),
                &format!("old-{j:03}.sock"),
                &plugin_id,
                &artifact,
                None,
                plugin_stop.clone(),
                &mut plugin_tasks,
            )
            .await;
            old_recovery_keys.push((plugin_id.clone(), artifact.clone()));
        }
        release_sockets.insert(
            release.clone(),
            (plugin_id.clone(), artifact.clone(), sock_path),
        );
        index_entries.push(serde_json::json!({
            "key": [plugin_id, artifact],
            "release": release,
            "current": false,
        }));
    }

    let index_path = temp.path().join("plugins.json");
    std::fs::write(
        &index_path,
        serde_json::to_vec(&serde_json::json!({
            "executor": "builtin",
            "executors": ["builtin"],
            "entries": index_entries,
            "retired": [],
        }))
        .unwrap(),
    )
    .unwrap();

    // Seed SQL bindings:
    // - 11 old recovery bindings (paused-by-user jobs pinning those 11 old versions in
    //   `plugin_usage`, plus 1 that we will load on demand!)
    // - 150 completed & already-projected historical bindings (across >1 page of 128)
    // - 3 active recoverable bindings (pending, NOT paused_by_user) on current plugins
    //   to verify batched recovery vs full-scan semantics!
    let mut old_recovery_command_ids = Vec::new();
    for (idx, (plugin_id, artifact)) in old_recovery_keys.iter().enumerate() {
        let source_id = create_source(&store, plugin_id, &format!("old-src-{idx}")).await;
        let cmd_id = uuid();
        let (binding, _) = store
            .bind_job(Submit {
                command_id: cmd_id.clone(),
                source_id,
                artifact: artifact.clone(),
                start: Some(false),
                max_file_bytes: 1024 * 1024,
                ..Default::default()
            })
            .await
            .unwrap();
        // Mark as paused_by_user so they remain durable recovery pins at boot without
        // auto-starting during `dispatch_restored`, keeping boot resident slots <= 19!
        ingest.pause_by_user(&binding.request.key).await.unwrap();
        old_recovery_command_ids.push(cmd_id);
    }

    // Seed 150 completed historical bindings (all projected = 0 pending targets -> skipped in SQL!)
    let mut completed_ids = Vec::new();
    for k in 0..150usize {
        let plugin_id = format!("fixture.p{:02}", k % 19);
        let source_id = create_source(&store, &plugin_id, &format!("done-src-{k}")).await;
        let cmd_id = uuid();
        let (binding, _) = store
            .bind_job(Submit {
                command_id: cmd_id.clone(),
                source_id,
                artifact: "v-current".into(),
                start: Some(false),
                max_file_bytes: 1024 * 1024,
                ..Default::default()
            })
            .await
            .unwrap();
        complete_empty_directory_job(&platform, ingest.jobs(), &store.node_id, &binding.request.key)
            .await;
        completed_ids.push(cmd_id);
    }

    // Seed 3 actionable pending bindings (NOT paused_by_user) to compare batched SQL vs full scan!
    let mut actionable_ids = BTreeSet::new();
    for k in 0..3usize {
        let plugin_id = format!("fixture.p{:02}", k);
        let source_id = create_source(&store, &plugin_id, &format!("active-src-{k}")).await;
        let cmd_id = uuid();
        let _ = store
            .bind_job(Submit {
                command_id: cmd_id.clone(),
                source_id,
                artifact: "v-current".into(),
                start: Some(false),
                max_file_bytes: 1024 * 1024,
                ..Default::default()
            })
            .await
            .unwrap();
        actionable_ids.insert(cmd_id);
    }

    // Verify batched SQL recovery matches reference full-scan semantics 100%!
    let all_plugin_ids: BTreeSet<String> = (0..19).map(|i| format!("fixture.p{i:02}")).collect();
    let mut batched_ids = BTreeSet::new();
    let mut cursor = String::new();
    let mut pages_fetched = 0usize;
    loop {
        let (page, next) = store
            .recoverable_bindings_page(
                &cursor,
                store::MAX_PAGE,
                RecoverySqlFilter::Restored(&all_plugin_ids),
                store.has_catalog(),
            )
            .await
            .unwrap();
        pages_fetched += 1;
        for item in page {
            let rec = item.unwrap();
            batched_ids.insert(rec.binding.request.key.command_id);
        }
        let Some(next_cursor) = next else { break };
        cursor = next_cursor;
    }
    // Reference full scan across ALL bindings (164 rows across 2 pages of 128).
    let mut reference_ids = BTreeSet::new();
    let mut full_cursor = String::new();
    loop {
        let page = store
            .binding_ids(&full_cursor, store::MAX_PAGE)
            .await
            .unwrap();
        let Some(last) = page.last() else { break };
        full_cursor.clone_from(last);
        for id in page {
            let binding = store.binding(&id).await.unwrap();
            if binding.request.incremental.is_some()
                || !all_plugin_ids.contains(&binding.request.plugin_id)
            {
                continue;
            }
            let JobRecord::Full(snapshot) =
                ingest.jobs().query(&binding.request.key).await.unwrap()
            else {
                continue;
            };
            let needs_proj = store.has_catalog()
                && (snapshot.state.is_terminal() || snapshot.state == JobState::Paused)
                && !ingest
                    .jobs()
                    .pending_projections(&binding.request.key, "", 1)
                    .await
                    .unwrap()
                    .is_empty();
            let needs_download = !snapshot.paused_by_user
                && matches!(snapshot.state, JobState::Pending | JobState::Paused);
            let needs_tail = !snapshot.paused_by_user
                && snapshot.state == JobState::Completed
                && binding
                    .placement
                    .as_ref()
                    .is_some_and(|p| p.artifact().is_none());
            if needs_proj || needs_download || needs_tail {
                reference_ids.insert(id);
            }
        }
    }
    assert_eq!(batched_ids, reference_ids);
    assert_eq!(batched_ids, actionable_ids);
    assert_eq!(
        pages_fetched, 1,
        "batched SQL skips all 150 completed historical + 11 paused-by-user rows in 1 page"
    );

    // Boot Management via restore_nas_plugin_versions with 19 current + 80 stored (11 pinned)!
    let mgmt = Management::new(
        store.clone(),
        platform.clone(),
        ingest.clone(),
        host.clone(),
        None,
        Arc::new(Logging::open(temp.path().join("logs"), "info").unwrap()),
    );
    let release_map = Arc::new(release_sockets);
    let exec_loader_calls = Arc::new(AtomicUsize::new(0));
    let exec_loader_calls_clone = exec_loader_calls.clone();
    let dummy_exec_path = temp.path().join("executor-bin-v1");
    let dummy_exec_path_v2 = temp.path().join("executor-bin-v2");
    std::fs::write(&dummy_exec_path, b"executor-bytes-v1").unwrap();
    std::fs::write(&dummy_exec_path_v2, b"executor-bytes-v2-reloaded").unwrap();
    let dummy_exec_clone = dummy_exec_path.clone();
    let dummy_exec_v2_clone = dummy_exec_path_v2.clone();

    mgmt.restore_nas_plugin_versions(
        index_path,
        base_inputs,
        move |release| {
            let (plugin_id, artifact, socket) =
                release_map.get(release).cloned().ok_or(Error::NotFound)?;
            Ok((
                Registration {
                    plugin_id,
                    artifact,
                    endpoint: Endpoint::DevelopmentSocket(socket),
                    startup_timeout: Duration::from_secs(10),
                    shutdown_timeout: Duration::from_secs(5),
                },
                None,
            ))
        },
        move |_version| {
            let call = exec_loader_calls_clone.fetch_add(1, Ordering::SeqCst);
            if call == 0 {
                Ok(dummy_exec_clone.clone())
            } else {
                Ok(dummy_exec_v2_clone.clone())
            }
        },
    )
    .await
    .unwrap();

    // Assert `<= 19/64` resident slots at boot and all 80 historical versions stored!
    let report = mgmt.plugin_versions().await.unwrap();
    assert_eq!(report.capacity.limit, 64);
    assert_eq!(
        report.capacity.resident, 19,
        "80 stored + 19 current + 11 old recovery bindings must consume <= 19/64 resident slots at boot"
    );
    assert_eq!(report.capacity.stored_only, 80);
    assert_eq!(report.versions.len(), 99);

    // Assert all 11 old recovery bindings show up as "stored" with pending == 1 (0 missed!).
    for (plugin_id, artifact) in &old_recovery_keys {
        let entry = report
            .versions
            .iter()
            .find(|v| &v.plugin_id == plugin_id && &v.artifact == artifact)
            .expect("pinned old recovery version must be catalogued");
        assert_eq!(entry.state, "stored");
        assert_eq!(entry.pending, 1);
    }

    // Assert disaggregated StartupTimings are populated accurately!
    let timings = mgmt
        .startup_timings()
        .expect("startup_timings must be populated after restore_nas_plugin_versions");
    assert_eq!(timings.current_plugins, 19);
    assert_eq!(timings.stored_versions, 80);
    assert_eq!(timings.recovery_bindings, 11);
    assert_eq!(timings.resident_slots, 19);
    assert!(timings.ready_ms >= timings.artifact_verify_ms);

    // Prove on-demand loading of a `"stored"` old recovery binding works seamlessly!
    let old_binding = store.binding(&old_recovery_command_ids[0]).await.unwrap();
    mgmt.ensure_binding_generation(&old_binding).await.unwrap();
    let after_load = mgmt.plugin_versions().await.unwrap();
    assert_eq!(after_load.capacity.resident, 20);
    let loaded = after_load
        .versions
        .iter()
        .find(|v| {
            v.plugin_id == old_binding.request.plugin_id
                && v.artifact == old_binding.request.artifact
        })
        .unwrap();
    assert_eq!(loaded.state, "resident");

    // Prove executor path caching invokes loader ONCE for an unchanged file and reloads if changed.
    let p1 = mgmt
        .resolve_executor_path_for_test("exec-v1")
        .await
        .unwrap();
    let p2 = mgmt
        .resolve_executor_path_for_test("exec-v1")
        .await
        .unwrap();
    let p3 = mgmt
        .resolve_executor_path_for_test("exec-v1")
        .await
        .unwrap();
    assert_eq!(p1, dummy_exec_path);
    assert_eq!(p2, dummy_exec_path);
    assert_eq!(p3, dummy_exec_path);
    assert_eq!(
        exec_loader_calls.load(Ordering::SeqCst),
        1,
        "unchanged executor binary must not be re-hashed across repeated lookups"
    );
    std::fs::write(&dummy_exec_path, b"executor-bytes-updated-longer").unwrap();
    let p4 = mgmt
        .resolve_executor_path_for_test("exec-v1")
        .await
        .unwrap();
    assert_eq!(
        p4, dummy_exec_path_v2,
        "modified executor binary must invalidate path cache and resolve the refreshed binary"
    );
    assert_eq!(
        exec_loader_calls.load(Ordering::SeqCst),
        2,
        "modified executor binary must invalidate path cache and re-verify"
    );

    mgmt.close().await.unwrap();
    ingest.close().await.unwrap();
    plugin_stop.cancel();
    for task in plugin_tasks {
        let _ = task.await;
    }
}

/// P0 #4 Contract Test:
/// 1. An in-flight plugin selection commit is joined before `prepare_handoff()` completes.
/// 2. A stale-epoch plugin/executor version commit (both DB epoch advance and local
///    handoff/demotion) is hard-rejected with `Error::Fenced` without touching `plugin-versions.json`.
#[tokio::test]
async fn plugin_and_executor_version_commits_join_before_prepare_handoff_and_reject_stale_epoch_without_writing_disk()
{
    let temp = tempfile::tempdir_in("/tmp").unwrap();
    let db_path = temp.path().join("versions-fence.sqlite");
    let url = sqlite_url(&db_path);
    let plugin_stop = CancellationToken::new();
    let mut plugin_tasks = Vec::new();

    {
        let boot_owner = Owner::open(&url).await.unwrap();
        let boot_platform = Arc::new(Store::open(&url).await.unwrap());
        let mut boot_store = ManagementStore::open(&boot_platform).await.unwrap();
        boot_store.attach_owner(&boot_owner);
        let lib = Library::local(boot_owner.clone(), SPACE);
        lib.catalog().initialize().await.unwrap();
        boot_platform.close_pools().await.unwrap();
    }

    let files = Arc::new(ManagedFiles::new(
        FileStore::open(temp.path().join("cas")).unwrap(),
    ));
    let owner_a = Owner::open(&url).await.unwrap();
    let platform_a = Arc::new(Store::open(&url).await.unwrap());
    let mut store_a = ManagementStore::open_standby(platform_a.clone(), 128)
        .await
        .unwrap();
    store_a.attach_owner(&owner_a);
    let host_a = Arc::new(Host::new());
    let ingest_a = Arc::new(
        IngestRuntime::open_standby(
            platform_a.clone(),
            files.clone(),
            temp.path().join("staging-a"),
            ingest_config(&host_a),
            None,
            None,
        )
        .await
        .unwrap(),
    );
    let mgmt_a = Management::new_standby(
        store_a.clone(),
        platform_a.clone(),
        ingest_a.clone(),
        host_a.clone(),
        None,
        Arc::new(Logging::open(temp.path().join("logs-a"), "info").unwrap()),
        None,
        None,
    );

    let reg_v1 = spawn_socket_plugin(
        temp.path(),
        "p-v1.sock",
        PROVIDER,
        "v1",
        None,
        plugin_stop.clone(),
        &mut plugin_tasks,
    )
    .await;
    let reg_v2_sock = temp.path().join("p-v2.sock");
    let _ = spawn_socket_plugin(
        temp.path(),
        "p-v2.sock",
        PROVIDER,
        "v2",
        None,
        plugin_stop.clone(),
        &mut plugin_tasks,
    )
    .await;

    let index_path = temp.path().join("plugin-versions.json");
    let initial_json = serde_json::to_vec(&serde_json::json!({
        "executor": "builtin",
        "executors": ["builtin"],
        "entries": [
            { "key": [PROVIDER, "v1"], "release": "", "current": true },
            { "key": [PROVIDER, "v2"], "release": "rel-v2", "current": false },
        ],
        "retired": [],
    }))
    .unwrap();
    std::fs::write(&index_path, &initial_json).unwrap();

    // Restore plugin catalog while Standby (read-only restore is allowed on standby).
    let sock_v2_for_loader = reg_v2_sock.clone();
    mgmt_a
        .restore_plugin_versions(
            index_path.clone(),
            vec![(reg_v1, None)],
            move |release| {
                if release == "rel-v2" {
                    Ok((
                        Registration {
                            plugin_id: PROVIDER.into(),
                            artifact: "v2".into(),
                            endpoint: Endpoint::DevelopmentSocket(sock_v2_for_loader.clone()),
                            startup_timeout: Duration::from_secs(10),
                            shutdown_timeout: Duration::from_secs(5),
                        },
                        None,
                    ))
                } else {
                    Err(Error::NotFound)
                }
            },
        )
        .await
        .unwrap();

    // While Standby, version mutations MUST immediately fail with Error::Fenced without touching disk.
    assert!(matches!(
        mgmt_a
            .select_plugin_version(PROVIDER.into(), "v2".into())
            .await,
        Err(Error::Fenced)
    ));
    assert!(matches!(
        mgmt_a.select_executor_version("builtin".into()).await,
        Err(Error::Fenced)
    ));
    assert_eq!(std::fs::read(&index_path).unwrap(), initial_json);

    // Promote Host A to epoch 2 and activate owner.
    let epoch_2 = platform_a
        .promote_writer_epoch(None, "host-a")
        .await
        .unwrap();
    assert_eq!(epoch_2, 2);
    sync_owner_fence(
        &owner_a,
        WriterFence::Active {
            epoch: epoch_2,
            holder_id: "host-a".into(),
        },
    )
    .await;
    ingest_a
        .activate_writer(&BTreeSet::new(), &BTreeSet::new())
        .await
        .unwrap();
    mgmt_a
        .activate_owner(SPACE, epoch_2 as u64, &BTreeSet::new())
        .await
        .unwrap();

    // (a) In-flight plugin selection commit is joined BEFORE prepare_handoff() completes.
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    {
        let entered = entered.clone();
        let release = release.clone();
        mgmt_a.set_version_commit_hook(Some(Arc::new(move |point| {
            let entered = entered.clone();
            let release = release.clone();
            Box::pin(async move {
                if point == VersionCommitHookPoint::AfterWrite {
                    entered.notify_one();
                    release.notified().await;
                }
            })
        })));
    }
    let select_v2 = tokio::spawn({
        let mgmt = mgmt_a.clone();
        async move {
            mgmt.select_plugin_version(PROVIDER.into(), "v2".into())
                .await
        }
    });
    entered.notified().await;

    let mut handoff = Box::pin(mgmt_a.prepare_handoff(5_000));
    assert!(
        futures::poll!(handoff.as_mut()).is_pending(),
        "prepare_handoff MUST wait for in-flight plugin version commit guard to drop"
    );
    // Any new mutation admitted after prepare_handoff began is immediately fenced.
    assert!(matches!(
        mgmt_a
            .select_plugin_version(PROVIDER.into(), "v1".into())
            .await,
        Err(Error::Fenced)
    ));
    // Release the in-flight commit; both the commit and prepare_handoff finish cleanly.
    release.notify_one();
    let v2_report = select_v2.await.unwrap().unwrap();
    assert!(
        v2_report
            .versions
            .iter()
            .any(|v| v.plugin_id == PROVIDER && v.artifact == "v2" && v.current)
    );
    let summary = handoff.await.unwrap();
    assert!(summary.drained_cleanly);
    assert_eq!(
        mgmt_a.owner_lifecycle(),
        OwnerLifecycle::PreparingHandoff { epoch: 2 }
    );

    // Resume Host A on epoch 2 to test stale-epoch rejection before disk write.
    mgmt_a.set_version_commit_hook(None);
    mgmt_a.resume_from_handoff(SPACE).await.unwrap();

    // (b1) In-flight commit paused BEFORE verify_before_commit when prepare_handoff starts:
    //      prepare_handoff joins it, and the commit fails with Error::Fenced without touching disk!
    let pre_entered = Arc::new(Notify::new());
    let pre_release = Arc::new(Notify::new());
    {
        let pre_entered = pre_entered.clone();
        let pre_release = pre_release.clone();
        mgmt_a.set_version_commit_hook(Some(Arc::new(move |point| {
            let pre_entered = pre_entered.clone();
            let pre_release = pre_release.clone();
            Box::pin(async move {
                if point == VersionCommitHookPoint::BeforeVerify {
                    pre_entered.notify_one();
                    pre_release.notified().await;
                }
            })
        })));
    }
    let bytes_before_handoff_race = std::fs::read(&index_path).unwrap();
    let racing_select = tokio::spawn({
        let mgmt = mgmt_a.clone();
        async move {
            mgmt.select_plugin_version(PROVIDER.into(), "v1".into())
                .await
        }
    });
    pre_entered.notified().await;
    let mut handoff2 = Box::pin(mgmt_a.prepare_handoff(5_000));
    assert!(futures::poll!(handoff2.as_mut()).is_pending());
    pre_release.notify_one();
    assert!(matches!(
        racing_select.await.unwrap(),
        Err(Error::Fenced)
    ));
    assert!(handoff2.await.unwrap().drained_cleanly);
    assert_eq!(
        std::fs::read(&index_path).unwrap(),
        bytes_before_handoff_race,
        "commit paused before verify during prepare_handoff must NOT overwrite plugin-versions.json"
    );

    // (b2) Split-brain stale-epoch commit: Host A holds registration_lock under epoch 2,
    //      Host B promotes DB to epoch 3 and writes its own selection to plugin-versions.json;
    //      Host A MUST hard-reject with Error::Fenced without touching Host B's file!
    mgmt_a.set_version_commit_hook(None);
    mgmt_a.resume_from_handoff(SPACE).await.unwrap();
    let split_entered = Arc::new(Notify::new());
    let split_release = Arc::new(Notify::new());
    {
        let split_entered = split_entered.clone();
        let split_release = split_release.clone();
        mgmt_a.set_version_commit_hook(Some(Arc::new(move |point| {
            let split_entered = split_entered.clone();
            let split_release = split_release.clone();
            Box::pin(async move {
                if point == VersionCommitHookPoint::BeforeVerify {
                    split_entered.notify_one();
                    split_release.notified().await;
                }
            })
        })));
    }
    let stale_select = tokio::spawn({
        let mgmt = mgmt_a.clone();
        async move {
            mgmt.select_plugin_version(PROVIDER.into(), "v1".into())
                .await
        }
    });
    split_entered.notified().await;

    // Host B promotes to epoch 3 and writes its authoritative selection to plugin-versions.json.
    let platform_b = Arc::new(Store::open(&url).await.unwrap());
    let epoch_3 = platform_b
        .promote_writer_epoch(Some(epoch_2), "host-b")
        .await
        .unwrap();
    assert_eq!(epoch_3, 3);
    let host_b_selection = serde_json::to_vec(&serde_json::json!({
        "executor": "builtin",
        "executors": ["builtin"],
        "entries": [
            { "key": [PROVIDER, "v1"], "release": "", "current": false },
            { "key": [PROVIDER, "v2"], "release": "rel-v2", "current": true },
        ],
        "retired": [],
    }))
    .unwrap();
    std::fs::write(&index_path, &host_b_selection).unwrap();

    // Release stale Host A commit -> hard-rejected with Error::Fenced, Host B's file untouched!
    split_release.notify_one();
    assert!(matches!(stale_select.await.unwrap(), Err(Error::Fenced)));
    assert_eq!(
        std::fs::read(&index_path).unwrap(),
        host_b_selection,
        "stale-epoch writer must NEVER overwrite new writer's plugin-versions.json"
    );

    // Same for executor version mutations on stale/demoted writer!
    mgmt_a.set_version_commit_hook(None);
    assert!(matches!(
        mgmt_a.select_executor_version("builtin".into()).await,
        Err(Error::Fenced)
    ));
    mgmt_a.demote_owner().await.unwrap();
    assert!(matches!(
        mgmt_a
            .select_plugin_version(PROVIDER.into(), "v1".into())
            .await,
        Err(Error::Fenced)
    ));
    assert!(matches!(
        mgmt_a.select_executor_version("builtin".into()).await,
        Err(Error::Fenced)
    ));
    assert_eq!(std::fs::read(&index_path).unwrap(), host_b_selection);

    mgmt_a.close().await.unwrap();
    ingest_a.close().await.unwrap();
    plugin_stop.cancel();
    for task in plugin_tasks {
        let _ = task.await;
    }
}

struct BlockingLookupBackend {
    entered: Arc<Notify>,
    observed_cancel: Arc<Notify>,
}

impl MetadataLookupBackend for BlockingLookupBackend {
    fn list_providers(
        &self,
    ) -> Pin<Box<dyn Future<Output = crate::Result<Vec<MetadataLookupProviderInfo>>> + Send + '_>>
    {
        Box::pin(async {
            Ok(vec![MetadataLookupProviderInfo {
                provider_id: PROVIDER.into(),
                capability_version: 1,
                rule_version: "r1".into(),
                auth_mode: MetadataLookupAuthMode::Anonymous,
                key_kinds: vec![MetadataLookupKeyKind::TitleHints],
                max_batch_size: 4,
                url_patterns: Vec::new(),
            }])
        })
    }

    fn lookup_metadata(
        &self,
        invocation: MetadataLookupInvocation,
    ) -> Pin<Box<dyn Future<Output = crate::Result<MetadataLookupResult>> + Send + '_>> {
        let entered = self.entered.clone();
        let observed_cancel = self.observed_cancel.clone();
        Box::pin(async move {
            entered.notify_one();
            invocation.cancel.cancelled().await;
            observed_cancel.notify_one();
            Err(Error::Ingest(weft_ingest::Error::Cancelled))
        })
    }
}

/// P0 #5 Contract Test:
/// 1. `prepare_handoff()` drains an in-flight `enrichment.sqlite` write transaction
///    AND cancels/drains active enrichment workers BEFORE returning.
/// 2. Any post-handoff enrichment write fails with `Error::Fenced` leaving
///    `enrichment.sqlite` completely untouched.
#[tokio::test]
async fn enrichment_writes_and_workers_drain_before_prepare_handoff_and_post_handoff_writes_are_fenced()
{
    let temp = tempfile::tempdir_in("/tmp").unwrap();
    let db_path = temp.path().join("enrichment-fence.sqlite");
    let url = sqlite_url(&db_path);

    {
        let boot_owner = Owner::open(&url).await.unwrap();
        let boot_platform = Arc::new(Store::open(&url).await.unwrap());
        let mut boot_store = ManagementStore::open(&boot_platform).await.unwrap();
        boot_store.attach_owner(&boot_owner);
        let lib = Library::local(boot_owner.clone(), SPACE);
        lib.catalog().initialize().await.unwrap();
        boot_platform.close_pools().await.unwrap();
    }

    let files = Arc::new(ManagedFiles::new(
        FileStore::open(temp.path().join("cas")).unwrap(),
    ));
    let owner_a = Owner::open(&url).await.unwrap();
    let platform_a = Arc::new(Store::open(&url).await.unwrap());
    let mut store_a = ManagementStore::open_standby(platform_a.clone(), 128)
        .await
        .unwrap();
    store_a.attach_owner(&owner_a);
    let host_a = Arc::new(Host::new());
    let ingest_a = Arc::new(
        IngestRuntime::open_standby(
            platform_a.clone(),
            files.clone(),
            temp.path().join("staging-a"),
            ingest_config(&host_a),
            None,
            None,
        )
        .await
        .unwrap(),
    );
    let data_root = temp.path().join("data-root");
    let mgmt_a = Management::new_standby(
        store_a.clone(),
        platform_a.clone(),
        ingest_a.clone(),
        host_a.clone(),
        None,
        Arc::new(Logging::open(temp.path().join("logs-a"), "info").unwrap()),
        None,
        None,
    )
    .with_enrichment_data_root(data_root.clone());

    let epoch_2 = platform_a
        .promote_writer_epoch(None, "host-a")
        .await
        .unwrap();
    sync_owner_fence(
        &owner_a,
        WriterFence::Active {
            epoch: epoch_2,
            holder_id: "host-a".into(),
        },
    )
    .await;
    ingest_a
        .activate_writer(&BTreeSet::new(), &BTreeSet::new())
        .await
        .unwrap();
    mgmt_a
        .activate_owner(SPACE, epoch_2 as u64, &BTreeSet::new())
        .await
        .unwrap();

    // (a) In-flight SQLite write transaction on `enrichment.sqlite` is joined by `prepare_handoff()`.
    let enrich_a = mgmt_a.enrichment_store().await.unwrap();
    let seed_run = enrich_a
        .create_run(SPACE, "full", "{}", "{}")
        .await
        .unwrap();

    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let enrich_hooked = enrich_a.clone().with_write_hook(Arc::new({
        let entered = entered.clone();
        let release = release.clone();
        move || {
            let entered = entered.clone();
            let release = release.clone();
            Box::pin(async move {
                entered.notify_one();
                release.notified().await;
            })
        }
    }));

    let run_id = seed_run.run_id.clone();
    let write_task = tokio::spawn(async move {
        enrich_hooked
            .update_run_state(
                &run_id,
                "scanned",
                None,
                None,
                &RunStatsDelta {
                    scanned_count: 7,
                    ..Default::default()
                },
            )
            .await
    });
    entered.notified().await;

    let mut handoff = Box::pin(mgmt_a.prepare_handoff(5_000));
    assert!(
        futures::poll!(handoff.as_mut()).is_pending(),
        "prepare_handoff MUST wait for in-flight enrichment.sqlite write guard to drop"
    );
    // Any new write attempted while handoff is draining fails immediately with Error::Fenced.
    assert!(matches!(
        enrich_a.create_run(SPACE, "full", "{}", "{}").await,
        Err(Error::Fenced)
    ));

    release.notify_one();
    let updated = write_task.await.unwrap().unwrap();
    assert_eq!(updated.state, "scanned");
    assert_eq!(updated.scanned_count, 7);
    assert!(handoff.await.unwrap().drained_cleanly);

    // (b) Post-handoff enrichment writes (via both cached EnrichmentStore and Management RPCs)
    //     fail with Error::Fenced leaving enrichment.sqlite completely untouched.
    assert!(matches!(
        enrich_a.create_run(SPACE, "full", "{}", "{}").await,
        Err(Error::Fenced)
    ));
    assert!(matches!(
        enrich_a
            .update_run_state(
                &seed_run.run_id,
                "failed",
                None,
                None,
                &RunStatsDelta::default(),
            )
            .await,
        Err(Error::Fenced)
    ));
    assert!(matches!(
        mgmt_a.enrichment_store().await,
        Err(Error::Fenced)
    ));
    assert!(matches!(
        mgmt_a
            .rpc_enrich_scan(
                None,
                EnrichScanRequest {
                    workspace_id: SPACE.into(),
                    ..Default::default()
                },
            )
            .await,
        Err(Error::Fenced)
    ));

    // Verify enrichment.sqlite contents are untouched.
    let inspect = EnrichmentStore::open_in_data_root(&data_root)
        .await
        .unwrap();
    let runs = inspect.list_runs(SPACE, 100).await.unwrap();
    assert_eq!(runs.len(), 1);
    assert_eq!(runs[0].run_id, seed_run.run_id);
    assert_eq!(runs[0].state, "scanned");
    assert_eq!(runs[0].scanned_count, 7);
    inspect.close().await.unwrap();

    // (c) Active enrichment worker (`rpc_enrich_fetch`) is cancelled AND drained by `prepare_handoff()`.
    mgmt_a.resume_from_handoff(SPACE).await.unwrap();
    let enrich_resumed = mgmt_a.enrichment_store().await.unwrap();
    let keys_json = serde_json::to_string(&vec![DerivedLookupKey {
        target_provider: Some(PROVIDER.into()),
        required_account_scope: None,
        origin: "title".into(),
        key: MetadataLookupKey::TitleHints {
            hints: trove_integration_protocol::TitleHints {
                title: "Fixture Title".into(),
                aliases: Vec::new(),
                authors: Vec::new(),
                published_year: None,
                published_day: None,
                duration_ms: None,
                filename: None,
                language: None,
            },
        },
    }])
    .unwrap();
    enrich_resumed
        .upsert_target(
            &seed_run.run_id,
            &uuid(),
            "{}",
            "{}",
            "fp-1",
            "pending",
            &keys_json,
        )
        .await
        .unwrap();

    let worker_entered = Arc::new(Notify::new());
    let worker_cancelled = Arc::new(Notify::new());
    mgmt_a.set_metadata_lookup_backend(Arc::new(BlockingLookupBackend {
        entered: worker_entered.clone(),
        observed_cancel: worker_cancelled.clone(),
    }));

    let fetch_task = tokio::spawn({
        let mgmt = mgmt_a.clone();
        let run_id = seed_run.run_id.clone();
        async move {
            mgmt.rpc_enrich_fetch(
                None,
                EnrichFetchRequest {
                    run_id,
                    providers: vec![PROVIDER.into()],
                    route: Some(direct_route()).into(),
                    ..Default::default()
                },
            )
            .await
        }
    });
    worker_entered.notified().await;

    let handoff_res = mgmt_a.prepare_handoff(5_000).await.unwrap();
    assert!(handoff_res.drained_cleanly);
    // Worker observed cancellation and exited before prepare_handoff returned.
    worker_cancelled.notified().await;
    let fetch_outcome = fetch_task.await.unwrap();
    assert!(
        matches!(fetch_outcome, Err(Error::Fenced)),
        "active enrichment worker must be fenced without post-handoff SQLite writes, got: {fetch_outcome:?}"
    );
    // Verify enrichment.sqlite was NOT mutated to `cancelled` during handoff!
    let inspect_after_worker = EnrichmentStore::open_in_data_root(&data_root)
        .await
        .unwrap();
    let run_after_worker = inspect_after_worker
        .require_run(&seed_run.run_id)
        .await
        .unwrap();
    assert_eq!(run_after_worker.state, "scanned");
    inspect_after_worker.close().await.unwrap();

    mgmt_a.close().await.unwrap();
    ingest_a.close().await.unwrap();
}

/// P1 #12 Contract Test:
/// Simulates a failure inside `prepare_handoff()` after admission is paused and
/// active loops are stopped, proving:
/// 1. Transient (non-fenced) failure auto-unwinds cleanly: `OwnerLifecycle::Active`,
///    admission reopened, and all background loops restarted (never stranded).
/// 2. `resume_from_handoff()` cleanly restores admission and all background loops
///    from BOTH `PreparingHandoff` and `Demoted`.
/// 3. Fenced failure does NOT unwind back to `Active`.
#[tokio::test]
async fn failed_prepare_handoff_auto_unwinds_and_resume_from_handoff_restores_all_loops_and_admission()
{
    let temp = tempfile::tempdir_in("/tmp").unwrap();
    let db_path = temp.path().join("unwind.sqlite");
    let url = sqlite_url(&db_path);

    {
        let boot_owner = Owner::open(&url).await.unwrap();
        let boot_platform = Arc::new(Store::open(&url).await.unwrap());
        let mut boot_store = ManagementStore::open(&boot_platform).await.unwrap();
        boot_store.attach_owner(&boot_owner);
        let lib = Library::local(boot_owner.clone(), SPACE);
        lib.catalog().initialize().await.unwrap();
        boot_platform.close_pools().await.unwrap();
    }

    let files = Arc::new(ManagedFiles::new(
        FileStore::open(temp.path().join("cas")).unwrap(),
    ));
    let owner_a = Owner::open(&url).await.unwrap();
    let platform_a = Arc::new(Store::open(&url).await.unwrap());
    let mut store_a = ManagementStore::open_standby(platform_a.clone(), 128)
        .await
        .unwrap();
    store_a.attach_owner(&owner_a);
    let host_a = Arc::new(Host::new());
    let ingest_a = Arc::new(
        IngestRuntime::open_standby(
            platform_a.clone(),
            files.clone(),
            temp.path().join("staging-a"),
            ingest_config(&host_a),
            None,
            None,
        )
        .await
        .unwrap(),
    );
    let data_root = temp.path().join("data-unwind");
    let mgmt_a = Management::new_standby(
        store_a.clone(),
        platform_a.clone(),
        ingest_a.clone(),
        host_a.clone(),
        None,
        Arc::new(Logging::open(temp.path().join("logs-a"), "info").unwrap()),
        None,
        None,
    )
    .with_enrichment_data_root(data_root);

    assert_eq!(mgmt_a.owner_lifecycle(), OwnerLifecycle::Standby);
    // Standby host cannot call resume_from_handoff or prepare_handoff.
    assert!(matches!(
        mgmt_a.resume_from_handoff(SPACE).await,
        Err(Error::Fenced)
    ));
    assert!(matches!(mgmt_a.prepare_handoff(100).await, Err(Error::Fenced)));

    let epoch_2 = platform_a
        .promote_writer_epoch(None, "host-a")
        .await
        .unwrap();
    sync_owner_fence(
        &owner_a,
        WriterFence::Active {
            epoch: epoch_2,
            holder_id: "host-a".into(),
        },
    )
    .await;
    ingest_a
        .activate_writer(&BTreeSet::new(), &BTreeSet::new())
        .await
        .unwrap();
    mgmt_a
        .activate_owner(SPACE, epoch_2 as u64, &BTreeSet::new())
        .await
        .unwrap();

    let assert_all_loops_live = |m: &Management| {
        assert_eq!(m.owner_lifecycle(), OwnerLifecycle::Active { epoch: 2 });
        assert!(m.is_owner_active());
        assert!(m.scheduler_running());
        assert!(m.admit_work().is_ok());
        let loops = m.active_loops.lock().expect("active loops");
        assert!(
            loops
                .dispatcher
                .as_ref()
                .is_some_and(|t| t.completed().is_none())
        );
        assert!(
            loops
                .inventory
                .as_ref()
                .is_some_and(|t| t.completed().is_none())
        );
        assert!(
            loops
                .maintenance
                .as_ref()
                .is_some_and(|t| t.completed().is_none())
        );
        assert!(
            loops
                .scheduler
                .as_ref()
                .is_some_and(|(ws, t)| ws == SPACE && t.completed().is_none())
        );
    };
    assert_all_loops_live(&mgmt_a);

    // 1) Transient failure inside prepare_handoff() auto-unwinds cleanly!
    mgmt_a.inject_prepare_handoff_failure_for_test(Error::Io(Arc::new(
        std::io::Error::other("simulated drain_counts transient failure"),
    )));
    let err = mgmt_a.prepare_handoff(5_000).await.unwrap_err();
    assert!(matches!(err, Error::Io(_)));
    assert_all_loops_live(&mgmt_a);
    assert!(
        mgmt_a.enrichment_store().await.is_ok(),
        "auto-unwound owner must have a live open OwnerGeneration"
    );

    // 2) Clean prepare_handoff -> PreparingHandoff -> resume_from_handoff restores Active + all loops!
    assert!(mgmt_a.prepare_handoff(5_000).await.unwrap().drained_cleanly);
    assert_eq!(
        mgmt_a.owner_lifecycle(),
        OwnerLifecycle::PreparingHandoff { epoch: 2 }
    );
    assert!(!mgmt_a.is_owner_active());
    assert!(!mgmt_a.scheduler_running());
    assert!(matches!(mgmt_a.admit_work(), Err(Error::Conflict)));

    mgmt_a.resume_from_handoff(SPACE).await.unwrap();
    assert_all_loops_live(&mgmt_a);

    // 3) demote_owner -> Demoted -> re-arm fence -> resume_from_handoff restores Active + all loops!
    mgmt_a.demote_owner().await.unwrap();
    assert_eq!(mgmt_a.owner_lifecycle(), OwnerLifecycle::Demoted);
    assert!(!mgmt_a.is_owner_active());
    assert!(!mgmt_a.scheduler_running());
    platform_a.set_writer_fence(WriterFence::Active {
        epoch: epoch_2,
        holder_id: "host-a".into(),
    });
    mgmt_a.resume_from_handoff(SPACE).await.unwrap();
    assert_all_loops_live(&mgmt_a);

    // 4) Fenced failure inside prepare_handoff() MUST NOT unwind back to Active!
    mgmt_a.inject_prepare_handoff_failure_for_test(Error::Fenced);
    assert!(matches!(
        mgmt_a.prepare_handoff(5_000).await,
        Err(Error::Fenced)
    ));
    assert_eq!(mgmt_a.owner_lifecycle(), OwnerLifecycle::Demoted);
    assert!(!mgmt_a.is_owner_active());
    assert!(!mgmt_a.scheduler_running());
    assert!(matches!(mgmt_a.admit_work(), Err(Error::Conflict)));

    mgmt_a.close().await.unwrap();
    ingest_a.close().await.unwrap();
}

enum FixtureDetachedBehavior {
    HandOff,
    CompleteEmptyDirectory {
        platform: Arc<Store>,
        ingest: Arc<IngestRuntime>,
    },
}

struct FixtureDetachedExecutor {
    captured: Arc<Mutex<Vec<DetachedTransferRequest>>>,
    behaviors: Mutex<BTreeMap<String, FixtureDetachedBehavior>>,
}

impl DetachedTransferExecutor for FixtureDetachedExecutor {
    fn run_detached(
        &self,
        req: DetachedTransferRequest,
    ) -> BoxFuture<'_, crate::Result<DetachedTransferOutcome>> {
        let source = req.source.clone();
        self.captured
            .lock()
            .expect("captured detached requests")
            .push(req.clone());
        let behavior = self
            .behaviors
            .lock()
            .expect("detached behaviors")
            .remove(&source)
            .expect("configured behavior for source");
        Box::pin(async move {
            match behavior {
                FixtureDetachedBehavior::HandOff => Ok(DetachedTransferOutcome::HandedOff),
                FixtureDetachedBehavior::CompleteEmptyDirectory { platform, ingest } => {
                    let key = weft_ingest::jobs::JobKey {
                        namespace: req.namespace.clone(),
                        command_id: req.command_id.clone(),
                    };
                    // Prove the claim handed to the detached executor is live and
                    // adoptable with the exact (attempt, worker_id, claim_token) proof!
                    let adopted = ingest
                        .jobs()
                        .adopt_lease_for_handoff(
                            &key,
                            &HandoffClaimExpectation {
                                attempt: req.attempt,
                                worker_id: req.worker_id.clone(),
                                claim_token: Some(req.claim_token.clone()),
                            },
                            "detached-watcher-worker",
                            60_000,
                        )
                        .await
                        .map_err(Error::from)?;
                    let root = weft_ingest::jobs::SourceTarget {
                        id: format!("root-{}", req.command_id),
                        name: "root".into(),
                        directory: true,
                        size: None,
                        version: String::new(),
                        public_metadata: Vec::new(),
                    };
                    let target = ingest
                        .jobs()
                        .record_root(&adopted, root)
                        .await
                        .map_err(Error::from)?;
                    ingest
                        .jobs()
                        .pin_publication(&adopted, &target.key)
                        .await
                        .map_err(Error::from)?;
                    ingest
                        .jobs()
                        .prepare(&adopted, &target.key, None)
                        .await
                        .map_err(Error::from)?;
                    weft_ingest::jobs::publish_job_target(&platform, &adopted, &target.key)
                        .await
                        .map_err(Error::from)?;
                    ingest
                        .jobs()
                        .record_page(
                            &adopted,
                            &target.key,
                            &[],
                            weft_ingest::jobs::DiscoveryPage::default(),
                        )
                        .await
                        .map_err(Error::from)?;
                    ingest
                        .jobs()
                        .complete(&adopted)
                        .await
                        .map_err(Error::from)?;
                    Ok(DetachedTransferOutcome::Completed)
                }
            }
        })
    }
}

/// P1 #13 Contract Test:
/// Installing a `DetachedTransferExecutor` routes real management-submitted jobs
/// (`start_file` and `execute_subscription_check`) through the detached hook while
/// preserving admission, `AccountRunGuard`, `ProviderCalls`, credentials, route
/// acquisition, and live `weft_ingest` job claims:
/// 1. `DetachedTransferOutcome::HandedOff` exits cleanly WITHOUT failing, cancelling,
///    or settling the job/subscription and leaves the live claim adoptable by Host B.
/// 2. `DetachedTransferOutcome::Completed` proceeds cleanly to post-completion
///    projection and subscription/job settlement.
#[tokio::test]
async fn detached_transfer_executor_routes_local_jobs_and_handles_handed_off_and_completed_cleanly()
{
    let temp = tempfile::tempdir_in("/tmp").unwrap();
    let db_path = temp.path().join("detached-hook.sqlite");
    let url = sqlite_url(&db_path);
    let now = Arc::new(AtomicI64::new(1_700_000_500_000));
    let clock = atomic_clock(&now);
    let plugin_stop = CancellationToken::new();
    let mut plugin_tasks = Vec::new();

    let owner = Owner::open(&url).await.unwrap();
    let platform = Arc::new(Store::open(&url).await.unwrap());
    let mut store = ManagementStore::open_with_job_budget(&platform, JobBudget::new(128).unwrap())
        .await
        .unwrap()
        .with_clock(clock.clone());
    store.attach_owner(&owner);
    let files = Arc::new(ManagedFiles::new(
        FileStore::open(temp.path().join("cas")).unwrap(),
    ));
    let host = Arc::new(Host::new());
    let routes = weft_route::attach_routes(&owner, None, host.capacity())
        .await
        .unwrap();
    let ingest = Arc::new(
        IngestRuntime::open(
            platform.clone(),
            files.clone(),
            temp.path().join("staging"),
            ingest_config(&host),
        )
        .await
        .unwrap(),
    );
    let mgmt = Management::new(
        store.clone(),
        platform.clone(),
        ingest.clone(),
        host.clone(),
        Some(routes.clone()),
        Arc::new(Logging::open(temp.path().join("logs"), "info").unwrap()),
    );
    let library = Library::local(owner.clone(), SPACE);
    library.catalog().initialize().await.unwrap();

    let reg = spawn_socket_plugin(
        temp.path(),
        "detached-plugin.sock",
        PROVIDER,
        "v1",
        None,
        plugin_stop.clone(),
        &mut plugin_tasks,
    )
    .await;
    mgmt.register(reg, None).await.unwrap();

    let account_id = create_account(&store, PROVIDER, "acct-detached").await;
    let t0 = now.load(Ordering::Acquire);
    let sub_handoff =
        create_subscription(&library, &store, PROVIDER, account_id, "creator-handoff", t0).await;
    let sub_complete = create_subscription(
        &library,
        &store,
        PROVIDER,
        account_id,
        "creator-complete",
        t0,
    )
    .await;
    let file_source_id = create_source(&store, PROVIDER, "direct-file-target").await;

    let captured = Arc::new(Mutex::new(Vec::new()));
    let mut behaviors = BTreeMap::new();
    behaviors.insert("creator-handoff".into(), FixtureDetachedBehavior::HandOff);
    behaviors.insert(
        "creator-complete".into(),
        FixtureDetachedBehavior::CompleteEmptyDirectory {
            platform: platform.clone(),
            ingest: ingest.clone(),
        },
    );
    behaviors.insert(
        "direct-file-target".into(),
        FixtureDetachedBehavior::CompleteEmptyDirectory {
            platform: platform.clone(),
            ingest: ingest.clone(),
        },
    );
    mgmt.set_detached_transfer_executor(Arc::new(FixtureDetachedExecutor {
        captured: captured.clone(),
        behaviors: Mutex::new(behaviors),
    }));

    // 1) Subscription check returning `DetachedTransferOutcome::HandedOff`:
    mgmt.check_subscription_for_test(SPACE, &sub_handoff.item_id)
        .await
        .unwrap();

    let handoff_req = {
        let guard = captured.lock().unwrap();
        assert_eq!(guard.len(), 1);
        guard[0].clone()
    };
    assert_eq!(handoff_req.namespace, "trove");
    assert_eq!(handoff_req.attempt, 1);
    assert!(!handoff_req.claim_token.is_empty());
    assert!(handoff_req.worker_id.starts_with("detached:"));
    assert_eq!(handoff_req.plugin_id, PROVIDER);
    assert_eq!(handoff_req.artifact, "v1");
    assert_eq!(handoff_req.executor, "builtin");
    assert_eq!(handoff_req.source, "creator-handoff");
    assert_eq!(
        handoff_req.account_id.as_deref(),
        Some(account_id.to_string().as_str())
    );
    assert_eq!(
        handoff_req.subscription_item_id.as_deref(),
        Some(sub_handoff.item_id.as_str())
    );
    assert_eq!(handoff_req.run_kind, "ordinary");
    let ctx: serde_json::Value = serde_json::from_str(&handoff_req.context_json).unwrap();
    assert!(ctx.get("credentials").is_some(), "credentials must be prepared");
    assert!(ctx.get("route").is_some(), "route lease must be acquired");
    // Ensure Debug redacts secret claim_token and credentials.
    let dbg_str = format!("{handoff_req:?}");
    assert!(!dbg_str.contains(&handoff_req.claim_token));
    assert!(!dbg_str.contains("sid=fixture"));

    // Job stays Running (NOT failed/cancelled/paused), subscription stays unsettled,
    // and AccountRunGuard was released cleanly!
    let handoff_key = store::job_key(&handoff_req.command_id).unwrap();
    let handoff_job = ingest.jobs().query(&handoff_key).await.unwrap();
    assert_eq!(handoff_job.state(), JobState::Running);
    let handoff_state = states::Entity::find_by_id(&sub_handoff.item_id)
        .one(&store.connection)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        handoff_state.active_command_id.as_deref(),
        Some(handoff_req.command_id.as_str())
    );
    let handoff_run = runs::Entity::find_by_id(&handoff_req.command_id)
        .one(&store.connection)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(handoff_run.finished_at_ms, None);
    assert!(
        mgmt.acquire_account_slot_for_test(&account_id.to_string(), "probe-sub")
            .is_some(),
        "AccountRunGuard must be released cleanly on HandedOff"
    );

    // Adopting host can atomically adopt the live job lease using the exact proof!
    let adopted = ingest
        .jobs()
        .adopt_lease_for_handoff(
            &handoff_key,
            &HandoffClaimExpectation {
                attempt: handoff_req.attempt,
                worker_id: handoff_req.worker_id.clone(),
                claim_token: Some(handoff_req.claim_token.clone()),
            },
            "host-b-adopted-watcher",
            60_000,
        )
        .await
        .unwrap();
    assert_eq!(adopted.snapshot().state, JobState::Running);
    assert_eq!(
        adopted.snapshot().worker_id.as_deref(),
        Some("host-b-adopted-watcher")
    );
    // Cleanly settle the adopted job so sub_complete can acquire the same account in SQL.
    let root = weft_ingest::jobs::SourceTarget {
        id: format!("root-{}", handoff_req.command_id),
        name: "root".into(),
        directory: true,
        size: None,
        version: String::new(),
        public_metadata: Vec::new(),
    };
    let root_target = ingest.jobs().record_root(&adopted, root).await.unwrap();
    ingest
        .jobs()
        .pin_publication(&adopted, &root_target.key)
        .await
        .unwrap();
    ingest
        .jobs()
        .prepare(&adopted, &root_target.key, None)
        .await
        .unwrap();
    weft_ingest::jobs::publish_job_target(&platform, &adopted, &root_target.key)
        .await
        .unwrap();
    ingest
        .jobs()
        .record_page(
            &adopted,
            &root_target.key,
            &[],
            weft_ingest::jobs::DiscoveryPage::default(),
        )
        .await
        .unwrap();
    ingest.jobs().complete(&adopted).await.unwrap();
    mgmt.check_subscription_for_test(SPACE, &sub_handoff.item_id)
        .await
        .unwrap();

    // 2) Subscription check returning `DetachedTransferOutcome::Completed`:
    mgmt.check_subscription_for_test(SPACE, &sub_complete.item_id)
        .await
        .unwrap();
    let complete_req = {
        let guard = captured.lock().unwrap();
        assert_eq!(guard.len(), 2);
        guard[1].clone()
    };
    assert_eq!(complete_req.run_kind, "ordinary");
    let complete_run = runs::Entity::find_by_id(&complete_req.command_id)
        .one(&store.connection)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(complete_run.state, "completed");
    assert!(complete_run.finished_at_ms.is_some());
    let complete_state = states::Entity::find_by_id(&sub_complete.item_id)
        .one(&store.connection)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(complete_state.active_command_id, None);
    assert!(complete_state.next_check_at_ms.is_some());

    // 3) Direct file job via `submit` + `start` returning `DetachedTransferOutcome::Completed`:
    let file_cmd_id = uuid();
    let submitted = mgmt
        .submit(Submit {
            command_id: file_cmd_id.clone(),
            source_id: file_source_id,
            artifact: "v1".into(),
            start: Some(false),
            max_file_bytes: 1024 * 1024,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(submitted.state, "pending");
    let exec = mgmt
        .start(Start {
            command_id: file_cmd_id.clone(),
            anonymous: true,
            route: Some(direct_route()).into(),
            ..Default::default()
        })
        .await
        .unwrap();
    let done_job = exec.wait().await.unwrap();
    assert_eq!(done_job.state, "completed");
    let file_req = {
        let guard = captured.lock().unwrap();
        assert_eq!(guard.len(), 3);
        guard[2].clone()
    };
    assert_eq!(file_req.run_kind, "file");
    assert_eq!(file_req.subscription_item_id, None);
    assert_eq!(file_req.account_id, None);

    mgmt.close().await.unwrap();
    ingest.close().await.unwrap();
    plugin_stop.cancel();
    for task in plugin_tasks {
        let _ = task.await;
    }
}
