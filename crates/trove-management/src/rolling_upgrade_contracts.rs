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
    AdoptedRunKind, Error, HandoffRouteSink, Management, ManagementStore, OwnerLifecycle,
    account_inventory::{
        AutoCancelPolicy, BillingReview, CancellationReceipt, CancellationState, PublicationRule,
        ReconciliationMode, ScheduledPull,
    },
    api::*,
    enrichment::{
        DerivedLookupKey, EnrichmentStore, MetadataLookupBackend, MetadataLookupInvocation,
        MetadataLookupProviderInfo, MetadataLookupResult, RunStatsDelta,
    },
    recently_deleted::TrashScope,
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
use sea_orm::{ColumnTrait, ConnectionTrait, EntityTrait, QueryFilter, Set};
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
    ItemQuery, ItemQueryScope, Library,
    catalog::{
        ARTIFACT_FILE_RELATION, ExternalId, SubscriptionConfig, SubscriptionDraft,
        SubscriptionFilters, SubscriptionInitialWindow, SubscriptionInitialWindowKind,
        SubscriptionKind, SubscriptionRoute, SubscriptionVideoQuality, WORK_ARTIFACT_RELATION,
        WORK_TYPE,
    },
    views::{
        DirectoryKey, ProviderManifestMetadata, ProviderSubscriptionCapabilities,
        SubscriptionTargetCapabilities, presets::DATE_TYPE_VIEW,
    },
};
use trove_integration_protocol::{
    MetadataLookupAuthMode, MetadataLookupKey, MetadataLookupKeyKind,
};
use trove_integration_sdk::protocol as p;
use uuid::Uuid;
use weft_core::{files::FileStore, items::GetItem, managed_files::ManagedFiles, service::Owner};
use weft_host_logging::Logging;
use weft_ingest::{
    Config as IngestConfig, DetachedFileReader, DetachedProgressSink, DetachedReadRequest,
    DetachedReadResult, DetachedStageWriter, IngestRuntime, JobKey, JobRecord, JobState,
    jobs::{HandoffClaimExpectation, JobBudget},
};
use weft_plugin_host::{DataCallPolicy, Endpoint, Host, Registration};
use weft_plugin_sdk::{
    ActionRequest, ActionResponse, Call, DiscoverRequest, DiscoveryFrame, DiscoverySkip,
    DiscoveryStream, ErrorDetail, Manifest, PROTOCOL_VERSION, Plugin, PluginStream,
    REQUEST_CAPACITY_DETAIL, ReadFrame, ReadRequest, RequestCapacity, Server as PluginServer,
    SkipReason, SkipUnit, Target, incremental_discovery::Start as Boundary,
};
use weft_route::DetachedRouteLease;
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
            manual_only: false,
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
            manual_only: false,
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
    let claim = jobs
        .claim(key, node_id, "test-worker", 60_000)
        .await
        .unwrap();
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
    assert!(matches!(
        mgmt_a.enrichment_store().await,
        Err(Error::Fenced)
    ));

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
    let sub_cred =
        create_subscription(&lib_a, &store_a, PROVIDER, account_id, "sub-cred", t0).await;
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

    // Direct demotion must leave hung paid calls for the next writer. Its
    // file deadline must not become a wait for external or billing completion.
    tokio::time::timeout(
        Duration::from_secs(2),
        mgmt_a.drain_files_for_demotion(tokio::time::Instant::now() + Duration::from_secs(30)),
    )
    .await
    .expect("direct demotion waited for a hung paid operation")
    .unwrap();
    assert!(matches!(
        ingest_a.jobs().writer_fence(),
        WriterFence::ReadOnly
    ));
    assert!(matches!(mgmt_a.admit_work(), Err(Error::Conflict)));
    let retained = store_a.drain_counts_detailed().await.unwrap();
    assert_eq!(retained.external_dispatch_fenced, 1);
    assert_eq!(retained.billing_cancel_fenced, 1);

    // Remove the synthetic dispatch (it has no backing operation) before
    // activating Host B. The real PG matrix verifies recovered_fence.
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
        capture_replay: None,
        view_frozen: true,
        replaced_by_command_id: None,
        replaces_command_id: None,
        browser_capture: false,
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
        complete_empty_directory_job(
            &platform,
            ingest.jobs(),
            &store.node_id,
            &binding.request.key,
        )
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
        .restore_plugin_versions(index_path.clone(), vec![(reg_v1, None)], move |release| {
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
        })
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
    assert!(matches!(racing_select.await.unwrap(), Err(Error::Fenced)));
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
    assert!(matches!(
        mgmt_a.prepare_handoff(100).await,
        Err(Error::Fenced)
    ));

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
    mgmt_a.inject_prepare_handoff_failure_for_test(Error::Io(Arc::new(std::io::Error::other(
        "simulated drain_counts transient failure",
    ))));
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

// ---------------------------------------------------------------------------
// Wave F2-A: File-level `DetachedFileReader` seam, `start_adopted_resumable`,
// `DetachedRouteLease` handoff, and maintenance `is_referenced` contracts.
// ---------------------------------------------------------------------------

#[derive(Clone, Debug)]
struct RecordedInvocation {
    kind: &'static str,
    target: String,
    cursor: String,
    request_id: String,
    attempt: u64,
}

#[derive(Clone, Debug)]
struct RecordedReadCall {
    job_key: JobKey,
    target_id: String,
    request_id: String,
    attempt: u64,
}

#[derive(Clone, Debug)]
struct CapturedDetachedHandoff {
    job_key: JobKey,
    target_id: String,
    stage_name: String,
    attempt: u64,
    claim_worker_id: String,
    claim_token: String,
    route_lease_id: Option<String>,
}

#[derive(Clone, Default)]
struct FixturePage {
    targets: Vec<Target>,
    next_cursor: String,
    candidate_checkpoint: Vec<u8>,
    confirmed_skips: u64,
    skip_counts: Vec<DiscoverySkip>,
}

#[derive(Default)]
struct FixtureWorld {
    pages: Mutex<BTreeMap<(String, String), FixturePage>>,
    direct_targets: Mutex<BTreeMap<String, Target>>,
    payloads: Mutex<BTreeMap<String, Vec<u8>>>,
    plugin_read_failures: Mutex<BTreeMap<String, Vec<ConnectError>>>,
    invocations: Mutex<Vec<RecordedInvocation>>,
    plugin_read_targets: Mutex<Vec<String>>,
}

impl FixtureWorld {
    fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    fn set_page(&self, key: impl Into<String>, cursor: impl Into<String>, page: FixturePage) {
        self.pages
            .lock()
            .expect("fixture pages")
            .insert((key.into(), cursor.into()), page);
    }

    fn set_direct_target(&self, target: Target, payload: Vec<u8>) {
        self.payloads
            .lock()
            .expect("fixture payloads")
            .insert(target.id.clone(), payload);
        self.direct_targets
            .lock()
            .expect("fixture direct targets")
            .insert(target.id.clone(), target);
    }

    fn set_payload(&self, target_id: impl Into<String>, payload: Vec<u8>) {
        self.payloads
            .lock()
            .expect("fixture payloads")
            .insert(target_id.into(), payload);
    }

    fn queue_plugin_read_failure(&self, target_id: impl Into<String>, error: ConnectError) {
        self.plugin_read_failures
            .lock()
            .expect("fixture plugin read failures")
            .entry(target_id.into())
            .or_default()
            .push(error);
    }

    fn find_target(&self, target_id: &str) -> Option<Target> {
        if let Some(target) = self
            .direct_targets
            .lock()
            .expect("fixture direct targets")
            .get(target_id)
            .cloned()
        {
            return Some(target);
        }
        let pages = self.pages.lock().expect("fixture pages");
        for page in pages.values() {
            if let Some(target) = page.targets.iter().find(|t| t.id == target_id) {
                return Some(target.clone());
            }
        }
        None
    }

    fn take_invocations(&self) -> Vec<RecordedInvocation> {
        std::mem::take(&mut *self.invocations.lock().expect("fixture invocations"))
    }

    fn take_plugin_read_targets(&self) -> Vec<String> {
        std::mem::take(
            &mut *self
                .plugin_read_targets
                .lock()
                .expect("fixture plugin reads"),
        )
    }
}

fn rolling_plugin_metadata() -> ProviderManifestMetadata {
    ProviderManifestMetadata {
        view: None,
        discovery_stats: false,
        quality_upgrade: false,
        quality_views_only_v2: false,
        diagnostics: Vec::new(),
        subscriptions: Some(ProviderSubscriptionCapabilities {
            targets: vec![SubscriptionTargetCapabilities {
                kind: SubscriptionKind::PublicIdentity,
                target_prefix: Some("creator/".into()),
                initial_windows: vec![
                    SubscriptionInitialWindowKind::CurrentMonth,
                    SubscriptionInitialWindowKind::CurrentYear,
                    SubscriptionInitialWindowKind::Since,
                    SubscriptionInitialWindowKind::All,
                    SubscriptionInitialWindowKind::HeadOnly,
                ],
                default_initial_window: None,
                video_qualities: vec![
                    SubscriptionVideoQuality::Best,
                    SubscriptionVideoQuality::All,
                ],
                filter_rebind: true,
                author_username: true,
                retry_scan: false,
                continuous_history: true,
                history_target: true,
                manual_only: false,
            }],
        }),
    }
}

#[allow(clippy::too_many_arguments)]
fn media_target(
    provider: &str,
    author: &str,
    work_value: &str,
    work_title: &str,
    media_value: &str,
    target_id: &str,
    version: &str,
    file_name: &str,
    variant_key: Option<&str>,
    payload: &[u8],
) -> Target {
    let mut media = serde_json::json!({
        "external_id": { "namespace": provider, "value": media_value },
        "name": file_name,
        "kind": "video",
        "mime": "video/mp4",
    });
    if let Some(variant) = variant_key {
        media["variant_key"] = serde_json::Value::String(variant.to_owned());
        media["is_preferred"] = serde_json::Value::Bool(variant == "original");
    }
    let metadata = serde_json::json!({
        "author": { "external_id": { "namespace": provider, "value": author } },
        "work": { "external_id": { "namespace": provider, "value": work_value }, "title": work_title },
        "media": media,
    });
    Target {
        id: target_id.to_owned(),
        display_name: file_name.to_owned(),
        directory: false,
        size: Some(payload.len() as u64),
        version: version.to_owned(),
        public_metadata: serde_json::to_vec(&metadata).unwrap(),
        ..Default::default()
    }
}

#[derive(Clone)]
struct RollingFixturePlugin {
    manifest: Manifest,
    world: Arc<FixtureWorld>,
}

impl RollingFixturePlugin {
    fn new(plugin_id: &str, artifact: &str, world: Arc<FixtureWorld>) -> Self {
        Self {
            manifest: Manifest {
                protocol_version: PROTOCOL_VERSION,
                plugin_id: plugin_id.into(),
                artifact: artifact.into(),
                instance_id: uuid(),
                capabilities: vec!["discover".into(), "read".into()],
                metadata: serde_json::to_vec(&rolling_plugin_metadata()).unwrap(),
                incremental_discovery: true,
                ..Default::default()
            },
            world,
        }
    }
}

impl Plugin for RollingFixturePlugin {
    fn manifest(&self) -> Manifest {
        self.manifest.clone()
    }

    async fn discover_stream(
        &self,
        call: Call,
        request: DiscoverRequest,
    ) -> std::result::Result<DiscoveryStream, ConnectError> {
        let inv = call.invocation.clone();
        if request.describe_only {
            self.world
                .invocations
                .lock()
                .expect("fixture invocations")
                .push(RecordedInvocation {
                    kind: "describe",
                    target: request.target.clone(),
                    cursor: String::new(),
                    request_id: inv.request_id.clone(),
                    attempt: inv.attempt,
                });
            let entry = self
                .world
                .find_target(&request.target)
                .unwrap_or_else(|| Target {
                    id: request.target.clone(),
                    display_name: "Creator".into(),
                    directory: true,
                    version: "v1".into(),
                    ..Default::default()
                });
            let frame = DiscoveryFrame {
                invocation: Some(inv).into(),
                sequence: 1,
                r#final: true,
                entry: Some(entry).into(),
                ..Default::default()
            };
            return Ok(Box::pin(futures::stream::iter([Ok(frame)])));
        }

        let cursor_str = String::from_utf8_lossy(&request.cursor).into_owned();
        self.world
            .invocations
            .lock()
            .expect("fixture invocations")
            .push(RecordedInvocation {
                kind: "discover",
                target: request.target.clone(),
                cursor: cursor_str.clone(),
                request_id: inv.request_id.clone(),
                attempt: inv.attempt,
            });

        let is_history = matches!(
            request
                .incremental
                .as_option()
                .and_then(|inc| inc.start.as_ref()),
            Some(Boundary::Backfill(_))
        );
        let entry = Target {
            id: request.target.clone(),
            display_name: "Creator".into(),
            directory: true,
            version: "v1".into(),
            ..Default::default()
        };
        let world = self.world.clone();
        let target = request.target.clone();
        Ok(Box::pin(async_stream::stream! {
            let mut next_cursor = cursor_str;
            let mut sequence = 0u64;
            loop {
                let page = {
                    let pages = world.pages.lock().expect("fixture pages");
                    if is_history {
                        pages
                            .get(&(format!("history:{target}"), next_cursor.clone()))
                            .or_else(|| pages.get(&(target.clone(), next_cursor.clone())))
                            .cloned()
                    } else {
                        pages
                            .get(&(target.clone(), next_cursor.clone()))
                            .cloned()
                    }
                }
                .unwrap_or_default();

                sequence += 1;
                let is_final = page.next_cursor.is_empty();
                let cursor_bytes = page.next_cursor.as_bytes().to_vec();
                let frame = DiscoveryFrame {
                    invocation: Some(inv.clone()).into(),
                    sequence,
                    r#final: is_final,
                    entry: Some(entry.clone()).into(),
                    targets: page.targets,
                    cursor: cursor_bytes,
                    candidate_checkpoint: page.candidate_checkpoint,
                    confirmed_skips: page.confirmed_skips,
                    skip_counts: page.skip_counts,
                    ..Default::default()
                };
                yield Ok(frame);
                if is_final {
                    return;
                }
                next_cursor = page.next_cursor;
            }
        }))
    }

    async fn read(
        &self,
        call: Call,
        request: ReadRequest,
    ) -> std::result::Result<PluginStream, ConnectError> {
        let inv = call.invocation.clone();
        let target_id = request
            .target
            .as_option()
            .map(|t| t.id.clone())
            .unwrap_or_default();
        self.world
            .invocations
            .lock()
            .expect("fixture invocations")
            .push(RecordedInvocation {
                kind: "plugin_read",
                target: target_id.clone(),
                cursor: String::new(),
                request_id: inv.request_id.clone(),
                attempt: inv.attempt,
            });
        self.world
            .plugin_read_targets
            .lock()
            .expect("fixture plugin reads")
            .push(target_id.clone());

        if let Some(err) = self
            .world
            .plugin_read_failures
            .lock()
            .expect("fixture plugin read failures")
            .get_mut(&target_id)
            .and_then(|q| (!q.is_empty()).then(|| q.remove(0)))
        {
            return Err(err);
        }

        let payload = self
            .world
            .payloads
            .lock()
            .expect("fixture payloads")
            .get(&target_id)
            .cloned()
            .ok_or_else(|| ConnectError::not_found(format!("missing payload for {target_id}")))?;
        let start = request.offset as usize;
        let slice = payload.get(start..).unwrap_or_default().to_vec();
        let end = start as u64 + slice.len() as u64;
        Ok(Box::pin(futures::stream::iter([
            Ok(ReadFrame {
                invocation: Some(inv.clone()).into(),
                sequence: 1,
                offset: request.offset,
                data: slice,
                ..Default::default()
            }),
            Ok(ReadFrame {
                invocation: Some(inv).into(),
                sequence: 2,
                offset: end,
                complete: true,
                ..Default::default()
            }),
        ])))
    }

    async fn action(
        &self,
        _call: Call,
        _request: ActionRequest,
    ) -> std::result::Result<ActionResponse, ConnectError> {
        Err(ConnectError::unimplemented("fixture action"))
    }
}

async fn spawn_rolling_plugin(
    dir: &Path,
    socket_name: &str,
    plugin_id: &str,
    artifact: &str,
    world: Arc<FixtureWorld>,
    stop: CancellationToken,
    tasks: &mut Vec<tokio::task::JoinHandle<()>>,
) -> Registration {
    let socket = dir.join(socket_name);
    let _ = std::fs::remove_file(&socket);
    let listener = UnixListener::bind(&socket).unwrap();
    let server = PluginServer::new(RollingFixturePlugin::new(plugin_id, artifact, world)).unwrap();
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

struct FixtureDetachedFileReader {
    world: Arc<FixtureWorld>,
    handoff_targets: Mutex<BTreeSet<String>>,
    handoff_entered: Arc<Notify>,
    captured_handoffs: Mutex<Vec<CapturedDetachedHandoff>>,
    read_failures: Mutex<BTreeMap<String, Vec<weft_ingest::Error>>>,
    active_transfers: Mutex<BTreeMap<(JobKey, String), String>>,
    read_calls: Mutex<Vec<RecordedReadCall>>,
    acked_transfers: Mutex<Vec<String>>,
    aborted_transfers: Mutex<Vec<String>>,
}

impl FixtureDetachedFileReader {
    fn new(world: Arc<FixtureWorld>) -> Arc<Self> {
        Arc::new(Self {
            world,
            handoff_targets: Mutex::new(BTreeSet::new()),
            handoff_entered: Arc::new(Notify::new()),
            captured_handoffs: Mutex::new(Vec::new()),
            read_failures: Mutex::new(BTreeMap::new()),
            active_transfers: Mutex::new(BTreeMap::new()),
            read_calls: Mutex::new(Vec::new()),
            acked_transfers: Mutex::new(Vec::new()),
            aborted_transfers: Mutex::new(Vec::new()),
        })
    }

    fn pause_target_for_handoff(&self, target_id: impl Into<String>) {
        self.handoff_targets
            .lock()
            .expect("handoff targets")
            .insert(target_id.into());
    }

    fn queue_read_failure(&self, target_id: impl Into<String>, error: weft_ingest::Error) {
        self.read_failures
            .lock()
            .expect("detached read failures")
            .entry(target_id.into())
            .or_default()
            .push(error);
    }

    async fn wait_for_handoff_target(&self, target_id: &str) -> CapturedDetachedHandoff {
        loop {
            let notified = self.handoff_entered.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if let Some(found) = self
                .captured_handoffs
                .lock()
                .expect("captured handoffs")
                .iter()
                .find(|entry| entry.target_id == target_id)
                .cloned()
            {
                return found;
            }
            notified.await;
        }
    }

    fn take_read_calls(&self) -> Vec<RecordedReadCall> {
        std::mem::take(&mut *self.read_calls.lock().expect("detached read calls"))
    }

    fn acked_transfers(&self) -> Vec<String> {
        self.acked_transfers
            .lock()
            .expect("acked transfers")
            .clone()
    }

    fn aborted_transfers(&self) -> Vec<String> {
        self.aborted_transfers
            .lock()
            .expect("aborted transfers")
            .clone()
    }
}

impl DetachedFileReader for FixtureDetachedFileReader {
    fn read_file(
        &self,
        req: DetachedReadRequest,
        on_bytes: DetachedProgressSink,
        handoff_stop: CancellationToken,
        cancel_stop: CancellationToken,
    ) -> BoxFuture<'_, weft_ingest::Result<DetachedReadResult>> {
        Box::pin(async move {
            let invocation = req.attempt.invocation();
            self.read_calls
                .lock()
                .expect("detached read calls")
                .push(RecordedReadCall {
                    job_key: req.job_key.clone(),
                    target_id: req.target.id.clone(),
                    request_id: invocation.request_id.clone(),
                    attempt: invocation.attempt,
                });

            let transfer_id = {
                let mut active = self.active_transfers.lock().expect("active transfers");
                active
                    .entry((req.job_key.clone(), req.target_key.clone()))
                    .or_insert_with(|| format!("xfer-{}", uuid()))
                    .clone()
            };

            let should_handoff = self
                .handoff_targets
                .lock()
                .expect("handoff targets")
                .remove(&req.target.id);
            if should_handoff {
                let route_lease_id = serde_json::from_slice::<serde_json::Value>(&req.context)
                    .ok()
                    .and_then(|v| {
                        v.get("route")
                            .and_then(|r| r.get("lease_id"))
                            .and_then(|id| id.as_str())
                            .map(ToOwned::to_owned)
                    });
                self.captured_handoffs
                    .lock()
                    .expect("captured handoffs")
                    .push(CapturedDetachedHandoff {
                        job_key: req.job_key.clone(),
                        target_id: req.target.id.clone(),
                        stage_name: req.stage_name.clone(),
                        attempt: invocation.attempt,
                        claim_worker_id: req.claim_worker_id.clone(),
                        claim_token: req.claim_token.clone(),
                        route_lease_id,
                    });
                self.handoff_entered.notify_waiters();
                tokio::select! {
                    _ = handoff_stop.cancelled() => {
                        return Err(weft_ingest::Error::HandedOff);
                    }
                    _ = cancel_stop.cancelled() => {
                        self.active_transfers
                            .lock()
                            .expect("active transfers")
                            .remove(&(req.job_key.clone(), req.target_key.clone()));
                        return Err(weft_ingest::Error::Cancelled);
                    }
                }
            }

            if let Some(error) = self
                .read_failures
                .lock()
                .expect("detached read failures")
                .get_mut(&req.target.id)
                .and_then(|q| (!q.is_empty()).then(|| q.remove(0)))
            {
                self.active_transfers
                    .lock()
                    .expect("active transfers")
                    .remove(&(req.job_key.clone(), req.target_key.clone()));
                return Err(error);
            }

            let payload = self
                .world
                .payloads
                .lock()
                .expect("fixture payloads")
                .get(&req.target.id)
                .cloned()
                .ok_or_else(|| {
                    weft_ingest::Error::Provider(weft_plugin_host::Error::Rpc(
                        ConnectError::not_found(format!("missing payload for {}", req.target.id))
                            .into(),
                    ))
                })?;
            let start = usize::try_from(req.read_start).unwrap_or(0);
            let mut writer = DetachedStageWriter::open(
                &req.stage_dir,
                &req.stage_name,
                &req.target_key,
                &req.target.version,
                req.expected_size,
                req.read_start,
            )?;
            if start < payload.len() {
                writer.write_chunk(&payload[start..])?;
            }
            let staged = writer.finish()?;
            on_bytes(staged.size);
            Ok(DetachedReadResult {
                transfer_id,
                stage_path: staged.path,
                size: staged.size,
                sha256: staged.sha256,
            })
        })
    }

    fn ack_published(&self, transfer_id: &str) -> BoxFuture<'_, weft_ingest::Result<()>> {
        let transfer_id = transfer_id.to_owned();
        Box::pin(async move {
            self.active_transfers
                .lock()
                .expect("active transfers")
                .retain(|_, id| id != &transfer_id);
            self.acked_transfers
                .lock()
                .expect("acked transfers")
                .push(transfer_id);
            Ok(())
        })
    }

    fn abort_transfer(&self, transfer_id: &str) -> BoxFuture<'_, weft_ingest::Result<()>> {
        let transfer_id = transfer_id.to_owned();
        Box::pin(async move {
            self.active_transfers
                .lock()
                .expect("active transfers")
                .retain(|_, id| id != &transfer_id);
            self.aborted_transfers
                .lock()
                .expect("aborted transfers")
                .push(transfer_id);
            Ok(())
        })
    }

    fn has_live_transfer(&self, job_key: &JobKey) -> BoxFuture<'_, bool> {
        let job_key = job_key.clone();
        Box::pin(async move {
            self.active_transfers
                .lock()
                .expect("active transfers")
                .keys()
                .any(|(key, _)| key == &job_key)
        })
    }

    fn active_transfer_id(
        &self,
        job_key: &JobKey,
        target_key: &str,
    ) -> BoxFuture<'_, Option<String>> {
        let job_key = job_key.clone();
        let target_key = target_key.to_owned();
        Box::pin(async move {
            self.active_transfers
                .lock()
                .expect("active transfers")
                .get(&(job_key, target_key))
                .cloned()
        })
    }
}

fn capacity_429_error(seconds: &str) -> weft_ingest::Error {
    let mut rpc = ConnectError::resource_exhausted("provider capacity exhausted").with_detail(
        ErrorDetail::from_message(REQUEST_CAPACITY_DETAIL, &RequestCapacity::default()),
    );
    rpc.trailers_mut()
        .append("retry-after", seconds.parse().unwrap());
    weft_ingest::Error::Provider(weft_plugin_host::Error::Rpc(rpc.into()))
}

async fn create_history_capable_subscription(
    mgmt: &Management,
    provider: &str,
    account_id: Uuid,
    target: &str,
    initial_window: Option<SubscriptionInitialWindow>,
    enabled: bool,
) -> SubscriptionKey {
    let draft = SubscriptionDraft {
        source_provider: provider.into(),
        kind: SubscriptionKind::PublicIdentity,
        external_id: ExternalId {
            namespace: format!("{provider}:creator"),
            value: target.into(),
        },
        title: format!("Sub {target}"),
        config: SubscriptionConfig {
            enabled,
            interval_secs: 3600,
            manual_only: false,
            account_ref: Some(account_id.to_string()),
            execution_node_id: mgmt.store.node_id.clone(),
            route_policy: SubscriptionRoute::Direct,
            parent_item_id: None,
            initial_window,
            filters: SubscriptionFilters {
                include_attachments: Some(true),
                ..Default::default()
            },
        },
    };
    mgmt.ensure_subscription(EnsureSubscriptionRequest {
        workspace_id: SPACE.into(),
        command_id: uuid(),
        draft_json: serde_json::to_vec(&draft).unwrap(),
        ..Default::default()
    })
    .await
    .unwrap()
    .key
    .into_option()
    .unwrap()
}

async fn collect_published_work_files(
    owner: &Owner,
    library: &Library,
) -> BTreeMap<String, Vec<(String, String)>> {
    let catalog = library.catalog();
    let works = catalog
        .works(
            ItemQuery {
                scope: ItemQueryScope::All,
                predicate: Default::default(),
                order: Vec::new(),
            },
            String::new(),
            128,
        )
        .await
        .unwrap();
    let mut out = BTreeMap::new();
    for entry in works.entries {
        let work = entry.item;
        let files = catalog.files_for_work(&work.id).await.unwrap();
        let mut items = Vec::new();
        for file_entry in files {
            let meta = owner
                .item_get_file_meta(GetItem {
                    space: library.space(),
                    item_id: file_entry.summary.id.clone(),
                })
                .await
                .unwrap();
            items.push((file_entry.summary.title, meta.hash));
        }
        items.sort();
        out.insert(work.title, items);
    }
    out
}

async fn wait_for_subscription_settled(
    store: &ManagementStore,
    subscription_item_id: &str,
    command_id: &str,
) -> runs::Model {
    loop {
        // `finish_subscription` calls `inventory_wake.notify_waiters()` after commit;
        // never wait on `schedule_changed` (which uses `notify_one` for the scheduler).
        let notified = store.inventory_wake.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if let Some(run) = runs::Entity::find_by_id(command_id)
            .one(&store.connection)
            .await
            .unwrap()
            && run.finished_at_ms.is_some()
        {
            let state = states::Entity::find_by_id(subscription_item_id)
                .one(&store.connection)
                .await
                .unwrap()
                .unwrap();
            if state.active_command_id.is_none() {
                return run;
            }
        }
        notified.await;
    }
}

async fn wait_for_job_terminal(
    ingest: &IngestRuntime,
    job_completed: &Notify,
    key: &JobKey,
) -> JobRecord {
    loop {
        let notified = job_completed.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        let record = ingest.jobs().query(key).await.unwrap();
        if record.state().is_terminal() {
            return record;
        }
        notified.await;
    }
}

struct HostNode {
    owner: Arc<Owner>,
    platform: Arc<Store>,
    store: ManagementStore,
    files: Arc<ManagedFiles>,
    _host: Arc<Host>,
    routes: Option<Arc<weft_route::RouteRuntime>>,
    standby_routes: Option<weft_route::StandbyRoutes>,
    ingest: Arc<IngestRuntime>,
    job_completed: Arc<Notify>,
    mgmt: Arc<Management>,
    library: Library,
}

impl HostNode {
    async fn open(
        url: &str,
        cas_dir: &Path,
        staging_dir: &Path,
        logs_dir: &Path,
        clock: Arc<dyn Fn() -> i64 + Send + Sync>,
        standby: bool,
    ) -> Self {
        Self::open_with_capacity(
            url,
            cas_dir,
            staging_dir,
            logs_dir,
            clock,
            standby,
            weft_plugin_sdk::ProviderCapacity::DEFAULT,
        )
        .await
    }

    async fn open_with_capacity(
        url: &str,
        cas_dir: &Path,
        staging_dir: &Path,
        logs_dir: &Path,
        clock: Arc<dyn Fn() -> i64 + Send + Sync>,
        standby: bool,
        capacity: weft_plugin_sdk::ProviderCapacity,
    ) -> Self {
        let owner = Owner::open(url).await.unwrap();
        let platform = Arc::new(Store::open(url).await.unwrap());
        let mut store = if standby {
            ManagementStore::open_standby(platform.clone(), 128)
                .await
                .unwrap()
                .with_clock(clock)
        } else {
            ManagementStore::open_with_job_budget(&platform, JobBudget::new(128).unwrap())
                .await
                .unwrap()
                .with_clock(clock)
        };
        store.attach_owner(&owner);
        let files = Arc::new(ManagedFiles::new(FileStore::open(cas_dir).unwrap()));
        let host = Arc::new(Host::with_capacity(capacity));
        let (routes, standby_routes) = if standby {
            (
                None,
                Some(
                    weft_route::attach_routes_standby(&owner, None, host.capacity())
                        .await
                        .unwrap(),
                ),
            )
        } else {
            (
                Some(
                    weft_route::attach_routes(&owner, None, host.capacity())
                        .await
                        .unwrap(),
                ),
                None,
            )
        };
        let job_completed = Arc::new(Notify::new());
        let completion_notify = job_completed.clone();
        let completion: weft_ingest::CompletionObserver = Arc::new(move || {
            let completion_notify = completion_notify.clone();
            Box::pin(async move {
                completion_notify.notify_waiters();
                Ok(())
            })
        });
        let ingest = Arc::new(if standby {
            IngestRuntime::open_standby(
                platform.clone(),
                files.clone(),
                staging_dir.to_path_buf(),
                ingest_config(&host),
                Some(completion),
                None,
            )
            .await
            .unwrap()
        } else {
            IngestRuntime::open_with_hooks(
                platform.clone(),
                files.clone(),
                staging_dir.to_path_buf(),
                ingest_config(&host),
                Some(completion),
                None,
            )
            .await
            .unwrap()
        });
        let logging = Arc::new(Logging::open(logs_dir, "info").unwrap());
        let mgmt = if standby {
            Management::new_standby(
                store.clone(),
                platform.clone(),
                ingest.clone(),
                host.clone(),
                None,
                logging,
                None,
                None,
            )
        } else {
            Management::new(
                store.clone(),
                platform.clone(),
                ingest.clone(),
                host.clone(),
                routes.clone(),
                logging,
            )
        };
        let library = Library::local(owner.clone(), SPACE);
        if !standby {
            library.catalog().initialize().await.unwrap();
        }
        Self {
            owner,
            platform,
            store,
            files,
            _host: host,
            routes,
            standby_routes,
            ingest,
            job_completed,
            mgmt,
            library,
        }
    }

    fn routes(&self) -> &Arc<weft_route::RouteRuntime> {
        self.routes.as_ref().expect("routes must be active")
    }

    async fn promote_fence(&mut self, expected_prior: Option<i64>, holder_id: &str) -> i64 {
        let epoch = self
            .platform
            .promote_writer_epoch(expected_prior, holder_id)
            .await
            .unwrap();
        let fence = WriterFence::Active {
            epoch,
            holder_id: holder_id.to_owned(),
        };
        self.platform.set_writer_fence(fence.clone());
        sync_owner_fence(&self.owner, fence).await;
        if let Some(standby_routes) = self.standby_routes.take() {
            let routes = standby_routes.activate().await.unwrap();
            self.mgmt.attach_routes(routes.clone()).unwrap();
            self.routes = Some(routes);
        }
        epoch
    }

    async fn close(self) {
        self.mgmt.close().await.unwrap();
        self.ingest.close().await.unwrap();
        self.files.close().await.unwrap();
        self.platform.close_pools().await.unwrap();
    }

    async fn close_for_shutdown(self) {
        self.mgmt.close_for_shutdown().await.unwrap();
        self.ingest.close_for_shutdown().await.unwrap();
        self.files.close().await.unwrap();
        self.platform.close_pools().await.unwrap();
    }
}

/// Requirement 1 Contract Test:
/// `ManagementStore::is_referenced` uses the fenced `self.begin()` transaction without
/// calling unfenced `weft_storage::lock_file_lifecycle`, so it succeeds after writer-epoch
/// promotion (`writer_epoch >= 2`) and rejects stale epochs with `Error::Fenced`.
#[tokio::test]
async fn maintenance_is_referenced_succeeds_after_writer_epoch_promotion_and_fences_stale_epoch() {
    let temp = tempfile::tempdir_in("/tmp").unwrap();
    let url = sqlite_url(&temp.path().join("inspect-fence.sqlite"));
    let now = Arc::new(AtomicI64::new(1_700_000_600_000));
    let clock = atomic_clock(&now);

    let owner_a = Owner::open(&url).await.unwrap();
    let platform_a = Arc::new(Store::open(&url).await.unwrap());
    let mut store_a =
        ManagementStore::open_with_job_budget(&platform_a, JobBudget::new(128).unwrap())
            .await
            .unwrap()
            .with_clock(clock.clone());
    store_a.attach_owner(&owner_a);
    let library_a = Library::local(owner_a.clone(), SPACE);
    library_a.catalog().initialize().await.unwrap();

    // Promote to writer_epoch = 2.
    let epoch_2 = platform_a
        .promote_writer_epoch(None, "host-a")
        .await
        .unwrap();
    assert_eq!(epoch_2, 2);
    let fence_2 = WriterFence::Active {
        epoch: epoch_2,
        holder_id: "host-a".into(),
    };
    platform_a.set_writer_fence(fence_2.clone());
    sync_owner_fence(&owner_a, fence_2).await;

    let referenced_hash = blake3::hash(b"referenced-blob").to_hex().to_string();
    let unreferenced_hash = blake3::hash(b"unreferenced-blob").to_hex().to_string();
    platform_a
        .item_mutate(
            &library_a.space(),
            &uuid(),
            None,
            &[trove_core::library::ItemMutation::Create {
                temp_id: "file".into(),
                kind: trove_core::library::ItemContentKind::File,
                types: Vec::new(),
                title: "kept.bin".into(),
                properties: Default::default(),
                file: Some(trove_core::library::ItemFile {
                    hash: referenced_hash.clone(),
                    size: 15,
                    media_type: "application/octet-stream".into(),
                }),
            }],
        )
        .await
        .unwrap();

    // At writer_epoch == 2, `is_referenced` must succeed for both referenced and unreferenced hashes.
    assert!(store_a.is_referenced(&referenced_hash).await.unwrap());
    assert!(!store_a.is_referenced(&unreferenced_hash).await.unwrap());

    // Promote another handle to writer_epoch = 3; Host A's stale epoch 2 must now fail with Fenced!
    let platform_b = Arc::new(Store::open(&url).await.unwrap());
    let store_b = ManagementStore::open_standby(platform_b.clone(), 128)
        .await
        .unwrap()
        .with_clock(clock);
    let epoch_3 = platform_b
        .promote_writer_epoch(Some(epoch_2), "host-b")
        .await
        .unwrap();
    assert_eq!(epoch_3, 3);
    platform_b.set_writer_fence(WriterFence::Active {
        epoch: epoch_3,
        holder_id: "host-b".into(),
    });

    assert!(matches!(
        store_a.is_referenced(&referenced_hash).await,
        Err(Error::Fenced)
    ));
    assert!(store_b.is_referenced(&referenced_hash).await.unwrap());
    assert!(!store_b.is_referenced(&unreferenced_hash).await.unwrap());

    platform_a.close_pools().await.unwrap();
    platform_b.close_pools().await.unwrap();
}

#[derive(Debug, PartialEq, Eq)]
struct ParitySnapshot {
    empty_dir_checkpoint: Vec<u8>,
    empty_dir_published: i64,
    two_att_works: BTreeMap<String, Vec<(String, String)>>,
    two_att_skipped: i64,
    two_att_skip_counts: weft_plugin_sdk::SkipCounts,
    multipage_works_after_failure: BTreeMap<String, Vec<(String, String)>>,
    multipage_checkpoint_after_failure: Vec<u8>,
    multipage_works_after_retry: BTreeMap<String, Vec<(String, String)>>,
    multipage_checkpoint_after_retry: Vec<u8>,
    multipage_retry_reads: Vec<String>,
}

async fn run_parity_matrix(detached_with_handoff: bool, history_mode: bool) -> ParitySnapshot {
    let temp = tempfile::tempdir_in("/tmp").unwrap();
    let url = sqlite_url(&temp.path().join("parity.sqlite"));
    let cas_dir = temp.path().join("cas");
    let staging_dir = temp.path().join("staging");
    let now = Arc::new(AtomicI64::new(1_765_756_800_000)); // 2025-12-15T00:00:00Z
    let clock = atomic_clock(&now);
    let plugin_stop = CancellationToken::new();
    let mut plugin_tasks = Vec::new();
    let world = FixtureWorld::new();

    // Use per_provider = 1 so multi-page files execute deterministically in page order
    // (mp-1 and mp-2 commit before mp-3 fails), eliminating concurrent cancellation races.
    let serial_cap = weft_plugin_sdk::ProviderCapacity::new(12, 1).unwrap();
    let mut node_a = HostNode::open_with_capacity(
        &url,
        &cas_dir,
        &staging_dir,
        &temp.path().join("logs-a"),
        clock.clone(),
        false,
        serial_cap,
    )
    .await;
    let epoch_a = node_a.promote_fence(None, "host-a").await;
    let reg_a = spawn_rolling_plugin(
        temp.path(),
        "parity-a.sock",
        PROVIDER,
        "v1",
        world.clone(),
        plugin_stop.clone(),
        &mut plugin_tasks,
    )
    .await;
    node_a.mgmt.register(reg_a, None).await.unwrap();

    let detached_reader =
        detached_with_handoff.then(|| FixtureDetachedFileReader::new(world.clone()));
    if let Some(reader) = &detached_reader {
        node_a.ingest.set_detached_file_reader(Some(reader.clone()));
    }

    let account_id = create_account(&node_a.store, PROVIDER, "acct-parity").await;
    let initial_window =
        history_mode.then(|| SubscriptionInitialWindow::Since("2025-01-01 08:00:00+08:00".into()));

    let history_cp = |cursor: Option<&str>, scanned: u64| {
        serde_json::to_vec(&serde_json::json!({
            "cursor": cursor,
            "scanned": scanned,
        }))
        .unwrap()
    };
    let prepare_sub = |mgmt: Arc<Management>,
                       world: Arc<FixtureWorld>,
                       key: SubscriptionKey,
                       target: &'static str,
                       head_cp: Vec<u8>| async move {
        if history_mode {
            world.set_page(
                target,
                "",
                FixturePage {
                    candidate_checkpoint: head_cp,
                    ..Default::default()
                },
            );
            mgmt.set_subscription_enabled(SetSubscriptionEnabledRequest {
                command_id: uuid(),
                key: Some(key.clone()).into(),
                enabled: true,
                ..Default::default()
            })
            .await
            .unwrap();
            // Establish the ordinary head check first so `next_check_at_ms > now`
            // and automatic history becomes eligible, matching production scheduling.
            Box::pin(mgmt.check_subscription_mode_for_test(SPACE, &key.item_id, false))
                .await
                .unwrap();
        } else {
            if !head_cp.is_empty() {
                mgmt.seed_subscription_runtime(SeedSubscriptionRuntimeRequest {
                    key: Some(key.clone()).into(),
                    checkpoint: head_cp,
                    ..Default::default()
                })
                .await
                .unwrap();
            }
            mgmt.set_subscription_enabled(SetSubscriptionEnabledRequest {
                command_id: uuid(),
                key: Some(key).into(),
                enabled: true,
                ..Default::default()
            })
            .await
            .unwrap();
        }
    };

    // Case A: Directory with zero media (empty dir)
    let empty_target = "creator/empty-dir";
    let empty_key = create_history_capable_subscription(
        &node_a.mgmt,
        PROVIDER,
        account_id,
        empty_target,
        initial_window.clone(),
        false,
    )
    .await;
    prepare_sub(
        node_a.mgmt.clone(),
        world.clone(),
        empty_key.clone(),
        empty_target,
        if history_mode {
            b"head-empty".to_vec()
        } else {
            Vec::new()
        },
    )
    .await;
    let empty_cp = if history_mode {
        history_cp(None, 0)
    } else {
        b"cp-empty-done".to_vec()
    };
    world.set_page(
        if history_mode {
            format!("history:{empty_target}")
        } else {
            empty_target.into()
        },
        "",
        FixturePage {
            candidate_checkpoint: empty_cp.clone(),
            ..Default::default()
        },
    );
    Box::pin(
        node_a
            .mgmt
            .check_subscription_mode_for_test(SPACE, &empty_key.item_id, history_mode),
    )
    .await
    .unwrap();
    let empty_state = states::Entity::find_by_id(&empty_key.item_id)
        .one(&node_a.store.connection)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(empty_state.active_command_id, None);
    let empty_run = {
        let mut q =
            runs::Entity::find().filter(runs::Column::SubscriptionItemId.eq(&empty_key.item_id));
        if history_mode {
            q = q.filter(runs::Column::WindowId.is_not_null());
        }
        q.one(&node_a.store.connection).await.unwrap().unwrap()
    };
    assert_eq!(empty_run.state, "completed");
    let empty_dir_checkpoint = if history_mode {
        node_a
            .mgmt
            .get_subscription(empty_key.clone())
            .await
            .unwrap()
            .runtime
            .into_option()
            .unwrap()
            .backfills[0]
            .through
            .clone()
    } else {
        empty_state.checkpoint_bytes.clone()
    };
    let empty_dir_published = empty_run.published;

    // Case B: Same-page 2 attachments + confirmed skip + skip_counts
    let att_target = "creator/two-attachments";
    let att_key = create_history_capable_subscription(
        &node_a.mgmt,
        PROVIDER,
        account_id,
        att_target,
        initial_window.clone(),
        false,
    )
    .await;
    prepare_sub(
        node_a.mgmt.clone(),
        world.clone(),
        att_key.clone(),
        att_target,
        if history_mode {
            b"head-att".to_vec()
        } else {
            Vec::new()
        },
    )
    .await;
    let att1_bytes = b"attachment-one-payload".to_vec();
    let att2_bytes = b"attachment-two-payload".to_vec();
    let att1 = media_target(
        PROVIDER,
        att_target,
        "work-two-att",
        "Work Two Attachments",
        "media-att-1",
        "att-1",
        "v1",
        "att1.mp4",
        Some("original"),
        &att1_bytes,
    );
    let att2 = media_target(
        PROVIDER,
        att_target,
        "work-two-att",
        "Work Two Attachments",
        "media-att-2",
        "att-2",
        "v1",
        "att2.mp4",
        Some("original"),
        &att2_bytes,
    );
    world.set_payload("att-1", att1_bytes);
    world.set_payload("att-2", att2_bytes);
    let skip_entries = vec![
        DiscoverySkip {
            unit: SkipUnit::Record.into(),
            reason: SkipReason::NoMedia.into(),
            count: 1,
            ..Default::default()
        },
        DiscoverySkip {
            unit: SkipUnit::Attachment.into(),
            reason: SkipReason::FilteredOut.into(),
            count: 1,
            ..Default::default()
        },
    ];
    let att_cp = if history_mode {
        history_cp(Some("hist-att-1"), 4)
    } else {
        b"cp-att-done".to_vec()
    };
    world.set_page(
        if history_mode {
            format!("history:{att_target}")
        } else {
            att_target.into()
        },
        "",
        FixturePage {
            targets: vec![att1, att2],
            candidate_checkpoint: att_cp,
            confirmed_skips: 2,
            skip_counts: skip_entries,
            ..Default::default()
        },
    );
    Box::pin(
        node_a
            .mgmt
            .check_subscription_mode_for_test(SPACE, &att_key.item_id, history_mode),
    )
    .await
    .unwrap();
    let att_run = {
        let mut q =
            runs::Entity::find().filter(runs::Column::SubscriptionItemId.eq(&att_key.item_id));
        if history_mode {
            q = q.filter(runs::Column::WindowId.is_not_null());
        }
        q.one(&node_a.store.connection).await.unwrap().unwrap()
    };
    assert_eq!(att_run.state, "completed");
    assert_eq!(att_run.published, 2);
    assert_eq!(att_run.skipped, 2);
    let att_job = node_a
        .ingest
        .jobs()
        .query(&store::job_key(&att_run.command_id).unwrap())
        .await
        .unwrap();
    let two_att_skip_counts = match att_job {
        JobRecord::Full(job) => job.skip_counts,
        other => panic!("expected full job snapshot, got {other:?}"),
    };
    let two_att_works = collect_published_work_files(&node_a.owner, &node_a.library).await;

    // Case C + D: Multi-page 3 items across 2 pages + failed last item + checkpoint freeze + retry
    // In detached mode, Host A hands off mid-read of page 1 item 1 BEFORE page 2 is discovered,
    // and Host B adopts via `activate_owner_with_adopted` -> `start_adopted_resumable`, finishes
    // page 1 items 1 & 2, discovers page 2, fails item 3 (preserving checkpoint freeze), then
    // retries and downloads ONLY item 3!
    let mp_account_id = create_account(&node_a.store, PROVIDER, "acct-parity-mp").await;
    let mp_target = "creator/multi-page";
    let mp_key = create_history_capable_subscription(
        &node_a.mgmt,
        PROVIDER,
        mp_account_id,
        mp_target,
        initial_window,
        false,
    )
    .await;
    let initial_mp_cp = b"cp-mp-initial".to_vec();
    prepare_sub(
        node_a.mgmt.clone(),
        world.clone(),
        mp_key.clone(),
        mp_target,
        initial_mp_cp.clone(),
    )
    .await;

    let mp1_bytes = b"multipage-item-one".to_vec();
    let mp2_bytes = b"multipage-item-two".to_vec();
    let mp3_bytes = b"multipage-item-three".to_vec();
    let mp1 = media_target(
        PROVIDER,
        mp_target,
        "work-mp-1",
        "Work MP 1",
        "media-mp-1",
        "mp-1",
        "v1",
        "mp1.mp4",
        Some("original"),
        &mp1_bytes,
    );
    let mp2 = media_target(
        PROVIDER,
        mp_target,
        "work-mp-2",
        "Work MP 2",
        "media-mp-2",
        "mp-2",
        "v1",
        "mp2.mp4",
        Some("original"),
        &mp2_bytes,
    );
    let mp3 = media_target(
        PROVIDER,
        mp_target,
        "work-mp-3",
        "Work MP 3",
        "media-mp-3",
        "mp-3",
        "v1",
        "mp3.mp4",
        Some("original"),
        &mp3_bytes,
    );
    world.set_payload("mp-1", mp1_bytes);
    world.set_payload("mp-2", mp2_bytes);
    world.set_payload("mp-3", mp3_bytes);

    let mp_page_key = if history_mode {
        format!("history:{mp_target}")
    } else {
        mp_target.into()
    };
    let final_mp_cp = if history_mode {
        history_cp(Some("hist-mp-2"), 3)
    } else {
        b"cp-mp-final".to_vec()
    };
    world.set_page(
        mp_page_key.clone(),
        "",
        FixturePage {
            targets: vec![mp1, mp2],
            next_cursor: "page-2".into(),
            ..Default::default()
        },
    );
    world.set_page(
        mp_page_key.clone(),
        "page-2",
        FixturePage {
            targets: vec![mp3.clone()],
            candidate_checkpoint: final_mp_cp.clone(),
            ..Default::default()
        },
    );

    // Queue a single-attempt provider target failure on the last item (mp-3).
    if let Some(reader) = &detached_reader {
        reader.pause_target_for_handoff("mp-1");
        reader.queue_read_failure(
            "mp-3",
            weft_ingest::Error::Provider(weft_plugin_host::Error::Rpc(
                ConnectError::not_found("transient last-item failure").into(),
            )),
        );
    } else {
        world.queue_plugin_read_failure(
            "mp-3",
            ConnectError::not_found("transient last-item failure"),
        );
    }

    let (active_node, failed_run_id) = if detached_with_handoff {
        let reader = detached_reader.as_ref().unwrap().clone();
        // Start Host A check concurrently so we can trigger `prepare_handoff` deterministically
        // once `mp-1` enters `DetachedFileReader::read_file`.
        let mgmt_a = node_a.mgmt.clone();
        let mp_item_id = mp_key.item_id.clone();
        let host_a_check = tokio::spawn(async move {
            mgmt_a
                .check_subscription_mode_for_test(SPACE, &mp_item_id, history_mode)
                .await
        });
        let captured = reader.wait_for_handoff_target("mp-1").await;
        let summary = node_a.mgmt.prepare_handoff(10_000).await.unwrap();
        assert!(summary.drained_cleanly, "{summary:?}");
        host_a_check.await.unwrap().unwrap();
        node_a.mgmt.demote_owner().await.unwrap();

        // Job stayed Running on Host A and subscription was NOT settled.
        let state_after_handoff = states::Entity::find_by_id(&mp_key.item_id)
            .one(&node_a.store.connection)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            state_after_handoff.active_command_id.as_deref(),
            Some(captured.job_key.command_id.as_str())
        );

        // Allow page 2 discovery to complete on Host B.
        world.set_page(
            mp_page_key.clone(),
            "page-2",
            FixturePage {
                targets: vec![mp3.clone()],
                candidate_checkpoint: final_mp_cp.clone(),
                ..Default::default()
            },
        );

        // Open Host B in Standby, promote writer epoch, activate IngestRuntime protecting
        // the live stage file, adopt the live claim, and activate Management with adopted claim!
        let mut node_b = HostNode::open_with_capacity(
            &url,
            &cas_dir,
            &staging_dir,
            &temp.path().join("logs-b"),
            clock.clone(),
            true,
            serial_cap,
        )
        .await;
        let epoch_b = node_b.promote_fence(Some(epoch_a), "host-b").await;
        node_b.ingest.set_detached_file_reader(Some(reader.clone()));
        let protected = BTreeSet::from([captured.stage_name.clone()]);
        let skip_keys = BTreeSet::from([captured.job_key.clone()]);
        node_b
            .ingest
            .activate_writer(&protected, &skip_keys)
            .await
            .unwrap();
        let adopted_claim = node_b
            .ingest
            .jobs()
            .adopt_lease_for_handoff(
                &captured.job_key,
                &HandoffClaimExpectation {
                    attempt: captured.attempt as i64,
                    worker_id: captured.claim_worker_id.clone(),
                    claim_token: Some(captured.claim_token.clone()),
                },
                "host-b-worker",
                60_000,
            )
            .await
            .unwrap();
        let reg_b = spawn_rolling_plugin(
            temp.path(),
            "parity-b.sock",
            PROVIDER,
            "v1",
            world.clone(),
            plugin_stop.clone(),
            &mut plugin_tasks,
        )
        .await;
        Box::pin(node_b.mgmt.activate_owner_with_adopted(
            SPACE,
            epoch_b as u64,
            vec![adopted_claim],
        ))
        .await
        .unwrap();
        node_b.mgmt.register(reg_b, None).await.unwrap();

        let settled = wait_for_subscription_settled(
            &node_b.store,
            &mp_key.item_id,
            &captured.job_key.command_id,
        )
        .await;
        assert_eq!(settled.state, "failed");
        node_a.close().await;
        (node_b, captured.job_key.command_id)
    } else {
        Box::pin(node_a.mgmt.check_subscription_mode_for_test(
            SPACE,
            &mp_key.item_id,
            history_mode,
        ))
        .await
        .unwrap();
        let run = {
            let mut q =
                runs::Entity::find().filter(runs::Column::SubscriptionItemId.eq(&mp_key.item_id));
            if history_mode {
                q = q.filter(runs::Column::WindowId.is_not_null());
            }
            q.one(&node_a.store.connection).await.unwrap().unwrap()
        };
        assert_eq!(run.state, "failed");
        (node_a, run.command_id)
    };

    let failed_run = runs::Entity::find_by_id(&failed_run_id)
        .one(&active_node.store.connection)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(failed_run.state, "failed");
    assert_eq!(failed_run.published, 2);
    assert_eq!(failed_run.failed, 1);

    // Checkpoint MUST NOT advance past the failed page!
    let state_after_fail = states::Entity::find_by_id(&mp_key.item_id)
        .one(&active_node.store.connection)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(state_after_fail.checkpoint_bytes, initial_mp_cp);
    let multipage_checkpoint_after_failure = if history_mode {
        let rt = active_node
            .mgmt
            .get_subscription(mp_key.clone())
            .await
            .unwrap()
            .runtime
            .into_option()
            .unwrap();
        let through: serde_json::Value = serde_json::from_slice(&rt.backfills[0].through).unwrap();
        assert!(
            through["cursor"].is_null(),
            "failed history page must not advance backfill cursor: {through}"
        );
        rt.backfills[0].through.clone()
    } else {
        state_after_fail.checkpoint_bytes.clone()
    };
    let multipage_works_after_failure =
        collect_published_work_files(&active_node.owner, &active_node.library).await;
    assert!(!multipage_works_after_failure.contains_key("Work MP 3"));

    // Clear recorded read calls before retry so we verify ONLY mp-3 is downloaded on retry!
    let _ = world.take_plugin_read_targets();
    if let Some(reader) = &detached_reader {
        let _ = reader.take_read_calls();
    }

    // Advance clock past retry backoff (and Host A's closed ProviderWindow) and run the retry check!
    now.fetch_add(3_600_000, Ordering::AcqRel);
    if history_mode {
        // Complete the due ordinary head check first so `next_check_at_ms > now`
        // and the failed automatic history window becomes eligible for retry.
        Box::pin(
            active_node
                .mgmt
                .check_subscription_mode_for_test(SPACE, &mp_key.item_id, false),
        )
        .await
        .unwrap();
    }
    Box::pin(active_node.mgmt.check_subscription_mode_for_test(
        SPACE,
        &mp_key.item_id,
        history_mode,
    ))
    .await
    .unwrap();

    let multipage_retry_reads = if let Some(reader) = &detached_reader {
        assert!(
            world.take_plugin_read_targets().is_empty(),
            "plugin local read must never run when DetachedFileReader is installed"
        );
        reader
            .take_read_calls()
            .into_iter()
            .map(|c| c.target_id)
            .collect::<Vec<_>>()
    } else {
        world.take_plugin_read_targets()
    };
    assert_eq!(
        multipage_retry_reads,
        vec!["mp-3".to_owned()],
        "retry must download ONLY the missing failed item and reuse Ready CAS for items 1 & 2"
    );

    let all_mp_runs = {
        let mut q =
            runs::Entity::find().filter(runs::Column::SubscriptionItemId.eq(&mp_key.item_id));
        if history_mode {
            q = q.filter(runs::Column::WindowId.is_not_null());
        }
        q.all(&active_node.store.connection).await.unwrap()
    };
    let retry_run = all_mp_runs
        .iter()
        .find(|r| r.command_id != failed_run_id)
        .expect("retry run");
    assert_eq!(retry_run.state, "completed");
    assert_eq!(retry_run.failed, 0);

    let state_after_retry = states::Entity::find_by_id(&mp_key.item_id)
        .one(&active_node.store.connection)
        .await
        .unwrap()
        .unwrap();
    let multipage_checkpoint_after_retry = if history_mode {
        assert_eq!(
            state_after_retry.checkpoint_bytes, initial_mp_cp,
            "automatic history must preserve ordinary head checkpoint"
        );
        let rt = active_node
            .mgmt
            .get_subscription(mp_key.clone())
            .await
            .unwrap()
            .runtime
            .into_option()
            .unwrap();
        let through: serde_json::Value = serde_json::from_slice(&rt.backfills[0].through).unwrap();
        assert_eq!(through["cursor"], "hist-mp-2");
        rt.backfills[0].through.clone()
    } else {
        assert_eq!(state_after_retry.checkpoint_bytes, final_mp_cp);
        state_after_retry.checkpoint_bytes.clone()
    };

    let multipage_works_after_retry =
        collect_published_work_files(&active_node.owner, &active_node.library).await;
    assert_eq!(multipage_works_after_retry["Work MP 1"].len(), 1);
    assert_eq!(multipage_works_after_retry["Work MP 2"].len(), 1);
    assert_eq!(multipage_works_after_retry["Work MP 3"].len(), 1);

    active_node.close_for_shutdown().await;
    plugin_stop.cancel();
    for task in plugin_tasks {
        let _ = task.await;
    }

    ParitySnapshot {
        empty_dir_checkpoint,
        empty_dir_published,
        two_att_works,
        two_att_skipped: att_run.skipped,
        two_att_skip_counts,
        multipage_works_after_failure,
        multipage_checkpoint_after_failure,
        multipage_works_after_retry,
        multipage_checkpoint_after_retry,
        multipage_retry_reads,
    }
}

/// P0 Parity Matrix Contract Test:
/// Verifies 100% exact parity between non-detached `weft-ingest` baseline and
/// `DetachedFileReader` + rolling handoff (`start_adopted_resumable`) for BOTH
/// Ordinary Incremental AND Automatic History across:
/// - empty directory (zero media)
/// - same-page 2 attachments + confirmed skips + skip_counts
/// - multi-page 3 items across 2 pages with mid-transfer handoff
/// - failed last item (checkpoint freeze, retry downloads ONLY missing item, max 1 pub/item).
#[tokio::test]
async fn p0_detached_file_reader_exact_parity_matrix_ordinary_and_automatic_history() {
    let ordinary_baseline = Box::pin(run_parity_matrix(false, false)).await;
    let ordinary_detached = Box::pin(run_parity_matrix(true, false)).await;
    assert_eq!(
        ordinary_detached, ordinary_baseline,
        "Ordinary incremental detached+handoff must have exact parity with non-detached baseline"
    );

    let history_baseline = Box::pin(run_parity_matrix(false, true)).await;
    let history_detached = Box::pin(run_parity_matrix(true, true)).await;
    assert_eq!(
        history_detached, history_baseline,
        "Automatic history detached+handoff must have exact parity with non-detached baseline"
    );
}

/// P1 #1 Contract Test:
/// 1. Deleted variant is excluded via `SUBSCRIBED_MEMBER_EXCLUSION` on BOTH new and adopted
///    detached runs (`DetachedFileReader::read_file` is NEVER called and target is NEVER published).
/// 2. Reusing an already-reserved publication slot with a different logical owner is rejected
///    cleanly with conflict BEFORE `DetachedFileReader::read_file` on BOTH new and adopted runs.
#[tokio::test]
async fn p1_deletion_suppression_and_ownership_conflict_enforced_on_new_and_adopted_detached_runs()
{
    let temp = tempfile::tempdir_in("/tmp").unwrap();
    let url = sqlite_url(&temp.path().join("p1-exclusion.sqlite"));
    let cas_dir = temp.path().join("cas");
    let staging_dir = temp.path().join("staging");
    let now = Arc::new(AtomicI64::new(1_765_756_800_000));
    let clock = atomic_clock(&now);
    let plugin_stop = CancellationToken::new();
    let mut plugin_tasks = Vec::new();
    let world = FixtureWorld::new();
    let reader = FixtureDetachedFileReader::new(world.clone());

    // Use per_provider = 1 so multi-page files execute deterministically in page order
    // (mp-1 and mp-2 commit before mp-3 fails), eliminating concurrent cancellation races.
    let serial_cap = weft_plugin_sdk::ProviderCapacity::new(12, 1).unwrap();
    let mut node_a = HostNode::open_with_capacity(
        &url,
        &cas_dir,
        &staging_dir,
        &temp.path().join("logs-a"),
        clock.clone(),
        false,
        serial_cap,
    )
    .await;
    let epoch_a = node_a.promote_fence(None, "host-a").await;
    node_a.ingest.set_detached_file_reader(Some(reader.clone()));
    let reg_a = spawn_rolling_plugin(
        temp.path(),
        "excl-a.sock",
        PROVIDER,
        "v1",
        world.clone(),
        plugin_stop.clone(),
        &mut plugin_tasks,
    )
    .await;
    node_a.mgmt.register(reg_a, None).await.unwrap();

    let account_id = create_account(&node_a.store, PROVIDER, "acct-excl").await;
    let target = "creator/deletion-test";
    let sub_key =
        create_history_capable_subscription(&node_a.mgmt, PROVIDER, account_id, target, None, true)
            .await;

    // 1) Publish two variants ("original" and "1080p") of the same member.
    let orig_v1 = b"orig-variant-v1".to_vec();
    let var1080_v1 = b"1080p-variant-v1".to_vec();
    let t_orig_v1 = media_target(
        PROVIDER,
        target,
        "work-del",
        "Deletion Work",
        "media-del",
        "t-orig",
        "v1",
        "clip.mp4",
        Some("original"),
        &orig_v1,
    );
    let t_1080_v1 = media_target(
        PROVIDER,
        target,
        "work-del",
        "Deletion Work",
        "media-del",
        "t-1080",
        "v1",
        "clip-1080p.mp4",
        Some("1080p"),
        &var1080_v1,
    );
    world.set_payload("t-orig", orig_v1);
    world.set_payload("t-1080", var1080_v1);
    world.set_page(
        target,
        "",
        FixturePage {
            targets: vec![t_orig_v1, t_1080_v1],
            candidate_checkpoint: b"cp-1".to_vec(),
            ..Default::default()
        },
    );
    node_a
        .mgmt
        .check_subscription_for_test(SPACE, &sub_key.item_id)
        .await
        .unwrap();
    let _ = reader.take_read_calls();

    // Trash ONLY the "1080p" variant via Management::delete_member.
    let work_id = node_a
        .library
        .catalog()
        .lookup(
            Some(WORK_TYPE.into()),
            ExternalId {
                namespace: PROVIDER.into(),
                value: "work-del".into(),
            },
            String::new(),
            2,
        )
        .await
        .unwrap()
        .entries[0]
        .item
        .id
        .clone();
    let art_id = node_a
        .library
        .query(
            ItemQuery {
                scope: ItemQueryScope::Children {
                    parent: work_id.clone(),
                    relation: WORK_ARTIFACT_RELATION.into(),
                },
                predicate: Default::default(),
                order: Vec::new(),
            },
            String::new(),
            4,
        )
        .await
        .unwrap()
        .entries[0]
        .item
        .id
        .clone();
    let reps = node_a
        .library
        .query(
            ItemQuery {
                scope: ItemQueryScope::Children {
                    parent: art_id.clone(),
                    relation: ARTIFACT_FILE_RELATION.into(),
                },
                predicate: Default::default(),
                order: Vec::new(),
            },
            String::new(),
            8,
        )
        .await
        .unwrap()
        .entries;
    assert_eq!(reps.len(), 2);
    let rep_1080 = reps
        .iter()
        .find(|e| e.item.title == "clip-1080p.mp4")
        .expect("1080p binding");
    let file_1080 = rep_1080.item.file.as_ref().unwrap();
    let scope = TrashScope::library_owner(SPACE).unwrap();
    node_a
        .mgmt
        .delete_member(
            &scope,
            TrashMemberRequest {
                workspace_id: SPACE.into(),
                command_id: uuid(),
                member: Some(TrashMember {
                    work_id: work_id.clone(),
                    artifact_id: art_id.clone(),
                    binding_id: rep_1080.edge.as_ref().unwrap().id.clone(),
                    file_id: rep_1080.item.id.clone(),
                    file: Some(PublicationFile {
                        hash: file_1080.hash.clone(),
                        size: file_1080.size,
                        media_type: file_1080.media_type.clone(),
                        ..Default::default()
                    })
                    .into(),
                    ..Default::default()
                })
                .into(),
                origin: Some(TrashOrigin {
                    view_version: 1,
                    name: "clip-1080p.mp4".into(),
                    parent_json: serde_json::to_vec(&DirectoryKey {
                        library: node_a.library.space(),
                        view: DATE_TYPE_VIEW.into(),
                        node: "fixture".into(),
                        groups: Vec::new(),
                    })
                    .unwrap(),
                    ..Default::default()
                })
                .into(),
                ..Default::default()
            },
        )
        .await
        .unwrap();

    // 2) NEW detached run: `t-1080` (v2) MUST be excluded before `read_file`, while `t-orig` (v2) IS read.
    let orig_v2 = b"orig-variant-v2-updated".to_vec();
    let var1080_v2 = b"1080p-variant-v2-must-not-read".to_vec();
    let t_orig_v2 = media_target(
        PROVIDER,
        target,
        "work-del",
        "Deletion Work",
        "media-del",
        "t-orig",
        "v2",
        "clip.mp4",
        Some("original"),
        &orig_v2,
    );
    let t_1080_v2 = media_target(
        PROVIDER,
        target,
        "work-del",
        "Deletion Work",
        "media-del",
        "t-1080",
        "v2",
        "clip-1080p.mp4",
        Some("1080p"),
        &var1080_v2,
    );
    world.set_payload("t-orig", orig_v2);
    world.set_payload("t-1080", var1080_v2);
    world.set_page(
        target,
        "",
        FixturePage {
            targets: vec![t_1080_v2, t_orig_v2],
            candidate_checkpoint: b"cp-2".to_vec(),
            ..Default::default()
        },
    );
    now.fetch_add(3_600_000, Ordering::AcqRel);
    node_a
        .mgmt
        .check_subscription_for_test(SPACE, &sub_key.item_id)
        .await
        .unwrap();
    let new_run_reads: Vec<String> = reader
        .take_read_calls()
        .into_iter()
        .map(|c| c.target_id)
        .collect();
    assert_eq!(new_run_reads, vec!["t-orig".to_owned()]);
    let reps_after_new = node_a
        .library
        .query(
            ItemQuery {
                scope: ItemQueryScope::Children {
                    parent: art_id.clone(),
                    relation: ARTIFACT_FILE_RELATION.into(),
                },
                predicate: Default::default(),
                order: Vec::new(),
            },
            String::new(),
            8,
        )
        .await
        .unwrap()
        .entries;
    assert_eq!(reps_after_new.len(), 1);
    assert_eq!(reps_after_new[0].item.title, "clip.mp4");

    // 3) NEW run ownership conflict: reusing `t-orig` with a DIFFERENT logical owner must fail
    //    closed BEFORE `read_file`.
    let spoof_bytes = b"spoofed-owner-payload".to_vec();
    let t_spoof = media_target(
        PROVIDER,
        target,
        "work-different-owner",
        "Spoof Work",
        "media-different-owner",
        "t-orig",
        "v3",
        "spoof.mp4",
        Some("original"),
        &spoof_bytes,
    );
    world.set_payload("t-orig", spoof_bytes.clone());
    world.set_page(
        target,
        "",
        FixturePage {
            targets: vec![t_spoof.clone()],
            candidate_checkpoint: b"cp-spoof".to_vec(),
            ..Default::default()
        },
    );
    now.fetch_add(3_600_000, Ordering::AcqRel);
    node_a
        .mgmt
        .check_subscription_for_test(SPACE, &sub_key.item_id)
        .await
        .unwrap();
    assert!(
        reader.take_read_calls().is_empty(),
        "ownership conflict on new run must reject BEFORE DetachedFileReader::read_file"
    );
    let conflict_run = runs::Entity::find()
        .filter(runs::Column::SubscriptionItemId.eq(&sub_key.item_id))
        .all(&node_a.store.connection)
        .await
        .unwrap()
        .into_iter()
        .max_by(|a, b| a.command_id.cmp(&b.command_id))
        .unwrap();
    assert_eq!(conflict_run.state, "failed");
    assert_eq!(
        conflict_run.error,
        Some(connectrpc::ErrorCode::Aborted.grpc_code() as i32)
    );

    // 4) ADOPTED detached run: handoff on page 1 (`t-handoff-trigger`), then Host B discovers
    //    page 2 containing BOTH the deleted `t-1080` variant AND an ownership-conflicting target.
    //    Verify `read_file` is NEVER called for either on Host B!
    let trigger_bytes = b"adopted-trigger-payload".to_vec();
    let t_trigger = media_target(
        PROVIDER,
        target,
        "work-trigger",
        "Trigger Work",
        "media-trigger",
        "t-handoff-trigger",
        "v1",
        "trigger.mp4",
        Some("original"),
        &trigger_bytes,
    );
    let var1080_v3 = b"1080p-variant-v3-must-not-read-adopted".to_vec();
    let t_1080_v3 = media_target(
        PROVIDER,
        target,
        "work-del",
        "Deletion Work",
        "media-del",
        "t-1080",
        "v3",
        "clip-1080p.mp4",
        Some("1080p"),
        &var1080_v3,
    );
    world.set_payload("t-handoff-trigger", trigger_bytes);
    world.set_payload("t-1080", var1080_v3);
    world.set_page(
        target,
        "",
        FixturePage {
            targets: vec![t_trigger],
            next_cursor: "adopted-page-2".into(),
            ..Default::default()
        },
    );
    world.set_page(
        target,
        "adopted-page-2",
        FixturePage {
            targets: vec![t_1080_v3],
            candidate_checkpoint: b"cp-adopted-excl".to_vec(),
            ..Default::default()
        },
    );
    reader.pause_target_for_handoff("t-handoff-trigger");
    now.fetch_add(3_600_000, Ordering::AcqRel);

    let mgmt_a = node_a.mgmt.clone();
    let sub_id = sub_key.item_id.clone();
    let check_a =
        tokio::spawn(async move { mgmt_a.check_subscription_for_test(SPACE, &sub_id).await });
    let captured = reader.wait_for_handoff_target("t-handoff-trigger").await;
    let summary = node_a.mgmt.prepare_handoff(10_000).await.unwrap();
    assert!(summary.drained_cleanly, "{summary:?}");
    check_a.await.unwrap().unwrap();
    node_a.mgmt.demote_owner().await.unwrap();
    let _ = reader.take_read_calls();

    let mut node_b = HostNode::open_with_capacity(
        &url,
        &cas_dir,
        &staging_dir,
        &temp.path().join("logs-b"),
        clock.clone(),
        true,
        serial_cap,
    )
    .await;
    let epoch_b = node_b.promote_fence(Some(epoch_a), "host-b").await;
    node_b.ingest.set_detached_file_reader(Some(reader.clone()));
    node_b
        .ingest
        .activate_writer(
            &BTreeSet::from([captured.stage_name.clone()]),
            &BTreeSet::from([captured.job_key.clone()]),
        )
        .await
        .unwrap();
    let adopted_claim = node_b
        .ingest
        .jobs()
        .adopt_lease_for_handoff(
            &captured.job_key,
            &HandoffClaimExpectation {
                attempt: captured.attempt as i64,
                worker_id: captured.claim_worker_id.clone(),
                claim_token: Some(captured.claim_token.clone()),
            },
            "host-b-worker",
            60_000,
        )
        .await
        .unwrap();
    let reg_b = spawn_rolling_plugin(
        temp.path(),
        "excl-b.sock",
        PROVIDER,
        "v1",
        world.clone(),
        plugin_stop.clone(),
        &mut plugin_tasks,
    )
    .await;
    node_b
        .mgmt
        .activate_owner_with_adopted(SPACE, epoch_b as u64, vec![adopted_claim])
        .await
        .unwrap();
    node_b.mgmt.register(reg_b, None).await.unwrap();

    let settled = wait_for_subscription_settled(
        &node_b.store,
        &sub_key.item_id,
        &captured.job_key.command_id,
    )
    .await;
    assert_eq!(settled.state, "completed");
    let adopted_reads: Vec<String> = reader
        .take_read_calls()
        .into_iter()
        .map(|c| c.target_id)
        .collect();
    assert_eq!(
        adopted_reads,
        vec!["t-handoff-trigger".to_owned()],
        "adopted run must NEVER call read_file for deleted variant t-1080"
    );
    let reps_after_adopted = node_b
        .library
        .query(
            ItemQuery {
                scope: ItemQueryScope::Children {
                    parent: art_id.clone(),
                    relation: ARTIFACT_FILE_RELATION.into(),
                },
                predicate: Default::default(),
                order: Vec::new(),
            },
            String::new(),
            8,
        )
        .await
        .unwrap()
        .entries;
    assert_eq!(reps_after_adopted.len(), 1);

    // 5) Adopted ownership conflict: handoff Host B -> Host C, where page 2 has conflicting owner.
    let trigger2_bytes = b"adopted-trigger-2".to_vec();
    let t_trigger2 = media_target(
        PROVIDER,
        target,
        "work-trigger-2",
        "Trigger Work 2",
        "media-trigger-2",
        "t-handoff-trigger-2",
        "v1",
        "trigger2.mp4",
        Some("original"),
        &trigger2_bytes,
    );
    world.set_payload("t-handoff-trigger-2", trigger2_bytes);
    world.set_page(
        target,
        "",
        FixturePage {
            targets: vec![t_trigger2],
            next_cursor: "adopted-conflict-page-2".into(),
            ..Default::default()
        },
    );
    world.set_page(
        target,
        "adopted-conflict-page-2",
        FixturePage {
            targets: vec![t_spoof],
            candidate_checkpoint: b"cp-adopted-conflict".to_vec(),
            ..Default::default()
        },
    );
    reader.pause_target_for_handoff("t-handoff-trigger-2");
    now.fetch_add(3_600_000, Ordering::AcqRel);
    let mgmt_b = node_b.mgmt.clone();
    let sub_id2 = sub_key.item_id.clone();
    let check_b =
        tokio::spawn(async move { mgmt_b.check_subscription_for_test(SPACE, &sub_id2).await });
    let captured2 = reader.wait_for_handoff_target("t-handoff-trigger-2").await;
    let summary_b = node_b.mgmt.prepare_handoff(10_000).await.unwrap();
    assert!(summary_b.drained_cleanly, "{summary_b:?}");
    check_b.await.unwrap().unwrap();
    node_b.mgmt.demote_owner().await.unwrap();
    let _ = reader.take_read_calls();

    let mut node_c = HostNode::open_with_capacity(
        &url,
        &cas_dir,
        &staging_dir,
        &temp.path().join("logs-c"),
        clock.clone(),
        true,
        serial_cap,
    )
    .await;
    let epoch_c = node_c.promote_fence(Some(epoch_b), "host-c").await;
    node_c.ingest.set_detached_file_reader(Some(reader.clone()));
    node_c
        .ingest
        .activate_writer(
            &BTreeSet::from([captured2.stage_name.clone()]),
            &BTreeSet::from([captured2.job_key.clone()]),
        )
        .await
        .unwrap();
    let adopted_claim2 = node_c
        .ingest
        .jobs()
        .adopt_lease_for_handoff(
            &captured2.job_key,
            &HandoffClaimExpectation {
                attempt: captured2.attempt as i64,
                worker_id: captured2.claim_worker_id.clone(),
                claim_token: Some(captured2.claim_token.clone()),
            },
            "host-c-worker",
            60_000,
        )
        .await
        .unwrap();
    let reg_c = spawn_rolling_plugin(
        temp.path(),
        "excl-c.sock",
        PROVIDER,
        "v1",
        world.clone(),
        plugin_stop.clone(),
        &mut plugin_tasks,
    )
    .await;
    node_c
        .mgmt
        .activate_owner_with_adopted(SPACE, epoch_c as u64, vec![adopted_claim2])
        .await
        .unwrap();
    node_c.mgmt.register(reg_c, None).await.unwrap();

    let settled2 = wait_for_subscription_settled(
        &node_c.store,
        &sub_key.item_id,
        &captured2.job_key.command_id,
    )
    .await;
    assert_eq!(settled2.state, "failed");
    assert_eq!(
        settled2.error,
        Some(connectrpc::ErrorCode::Aborted.grpc_code() as i32)
    );
    let adopted_conflict_reads: Vec<String> = reader
        .take_read_calls()
        .into_iter()
        .map(|c| c.target_id)
        .collect();
    assert!(
        !adopted_conflict_reads.iter().any(|id| id == "t-orig"),
        "adopted run must reject conflicting owner BEFORE DetachedFileReader::read_file: {adopted_conflict_reads:?}"
    );
    assert!(
        adopted_conflict_reads
            .iter()
            .all(|id| id == "t-handoff-trigger-2"),
        "only the non-conflicting page-1 target may be read before conflict abort: {adopted_conflict_reads:?}"
    );
    let reps_after_conflict = node_c
        .library
        .query(
            ItemQuery {
                scope: ItemQueryScope::Children {
                    parent: art_id.clone(),
                    relation: ARTIFACT_FILE_RELATION.into(),
                },
                predicate: Default::default(),
                order: Vec::new(),
            },
            String::new(),
            8,
        )
        .await
        .unwrap()
        .entries;
    assert_eq!(reps_after_conflict.len(), 1);
    assert_eq!(reps_after_conflict[0].item.title, "clip.mp4");

    // Host A and Host C saw intentional ownership-conflict rejections (Aborted/Conflict),
    // while Host B had zero faults. Verify close reports only expected conflict or Ok.
    let close_a = node_a.mgmt.close_for_shutdown().await;
    assert!(matches!(
        close_a,
        Err(crate::Failure {
            cause: Error::Ingest(weft_ingest::Error::Job(
                weft_ingest::jobs::JobError::Conflict
            )),
            ..
        })
    ));
    assert!(matches!(
        node_a.ingest.close_for_shutdown().await,
        Err(weft_ingest::Error::Job(
            weft_ingest::jobs::JobError::Conflict
        ))
    ));
    node_a.files.close().await.unwrap();
    node_a.platform.close_pools().await.unwrap();

    node_b.close_for_shutdown().await;

    let close_c = node_c.mgmt.close_for_shutdown().await;
    assert!(matches!(
        close_c,
        Err(crate::Failure {
            cause: Error::Ingest(weft_ingest::Error::Job(
                weft_ingest::jobs::JobError::Conflict
            )),
            ..
        })
    ));
    assert!(matches!(
        node_c.ingest.close_for_shutdown().await,
        Err(weft_ingest::Error::Job(
            weft_ingest::jobs::JobError::Conflict
        ))
    ));
    node_c.files.close().await.unwrap();
    node_c.platform.close_pools().await.unwrap();
    plugin_stop.cancel();
    for task in plugin_tasks {
        let _ = task.await;
    }
}

/// P1 #2 Contract Test:
/// Strict mock plugin & `DetachedFileReader` assert that `Discover`, `Describe`, and detached
/// `Read` ALL receive the exact authorized `request_id == key.request_id()` and `attempt ==
/// claim.attempt` on both Host A and Host B (including adopted resumption for BOTH subscription
/// runs AND direct non-subscription file jobs).
#[tokio::test]
async fn p1_exact_attempt_identity_preserved_across_discover_describe_and_detached_read_including_adoption()
 {
    let temp = tempfile::tempdir_in("/tmp").unwrap();
    let url = sqlite_url(&temp.path().join("p1-attempt-id.sqlite"));
    let cas_dir = temp.path().join("cas");
    let staging_dir = temp.path().join("staging");
    let now = Arc::new(AtomicI64::new(1_765_756_800_000));
    let clock = atomic_clock(&now);
    let plugin_stop = CancellationToken::new();
    let mut plugin_tasks = Vec::new();
    let world = FixtureWorld::new();
    let reader = FixtureDetachedFileReader::new(world.clone());

    let mut node_a = HostNode::open(
        &url,
        &cas_dir,
        &staging_dir,
        &temp.path().join("logs-a"),
        clock.clone(),
        false,
    )
    .await;
    let epoch_a = node_a.promote_fence(None, "host-a").await;
    node_a.ingest.set_detached_file_reader(Some(reader.clone()));
    let reg_a = spawn_rolling_plugin(
        temp.path(),
        "id-a.sock",
        PROVIDER,
        "v1",
        world.clone(),
        plugin_stop.clone(),
        &mut plugin_tasks,
    )
    .await;
    node_a.mgmt.register(reg_a, None).await.unwrap();

    // 1) Subscription job spanning Host A -> Host B across 2 pages.
    let account_id = create_account(&node_a.store, PROVIDER, "acct-identity").await;
    let sub_target = "creator/identity-sub";
    let sub_key = create_history_capable_subscription(
        &node_a.mgmt,
        PROVIDER,
        account_id,
        sub_target,
        None,
        true,
    )
    .await;
    let s1_bytes = b"sub-id-item-1".to_vec();
    let s2_bytes = b"sub-id-item-2".to_vec();
    let s1 = media_target(
        PROVIDER,
        sub_target,
        "work-id-1",
        "Work ID 1",
        "media-id-1",
        "id-item-1",
        "v1",
        "id1.mp4",
        Some("original"),
        &s1_bytes,
    );
    let s2 = media_target(
        PROVIDER,
        sub_target,
        "work-id-2",
        "Work ID 2",
        "media-id-2",
        "id-item-2",
        "v1",
        "id2.mp4",
        Some("original"),
        &s2_bytes,
    );
    world.set_payload("id-item-1", s1_bytes);
    world.set_payload("id-item-2", s2_bytes);
    world.set_page(
        sub_target,
        "",
        FixturePage {
            targets: vec![s1],
            next_cursor: "id-page-2".into(),
            ..Default::default()
        },
    );
    world.set_page(
        sub_target,
        "id-page-2",
        FixturePage {
            targets: vec![s2],
            candidate_checkpoint: b"cp-id-done".to_vec(),
            ..Default::default()
        },
    );
    reader.pause_target_for_handoff("id-item-1");

    // 2) Direct (non-subscription) file job spanning Host A -> Host B concurrently!
    let direct_source_id = create_source(&node_a.store, PROVIDER, "direct-identity-file").await;
    let direct_bytes = b"direct-file-identity-payload".to_vec();
    let direct_target = Target {
        id: "direct-identity-file".into(),
        display_name: "direct.bin".into(),
        directory: false,
        size: Some(direct_bytes.len() as u64),
        version: "v1".into(),
        ..Default::default()
    };
    world.set_direct_target(direct_target, direct_bytes.clone());
    reader.pause_target_for_handoff("direct-identity-file");

    let direct_cmd_id = uuid();
    node_a
        .mgmt
        .submit(Submit {
            command_id: direct_cmd_id.clone(),
            source_id: direct_source_id,
            artifact: "v1".into(),
            start: Some(false),
            max_file_bytes: 1024 * 1024,
            ..Default::default()
        })
        .await
        .unwrap();
    let direct_exec = node_a
        .mgmt
        .start(Start {
            command_id: direct_cmd_id.clone(),
            anonymous: true,
            route: Some(direct_route()).into(),
            ..Default::default()
        })
        .await
        .unwrap();

    let mgmt_a = node_a.mgmt.clone();
    let sub_item_id = sub_key.item_id.clone();
    let sub_check_a = tokio::spawn(async move {
        mgmt_a
            .check_subscription_for_test(SPACE, &sub_item_id)
            .await
    });

    let cap_sub = reader.wait_for_handoff_target("id-item-1").await;
    let cap_direct = reader.wait_for_handoff_target("direct-identity-file").await;
    assert_eq!(cap_sub.attempt, 1);
    assert_eq!(cap_direct.attempt, 1);

    let summary = node_a.mgmt.prepare_handoff(10_000).await.unwrap();
    assert!(summary.drained_cleanly, "{summary:?}");
    sub_check_a.await.unwrap().unwrap();
    let _ = direct_exec.wait().await.unwrap();
    assert!(direct_exec.is_handed_off());
    node_a.mgmt.demote_owner().await.unwrap();

    let mut node_b = HostNode::open(
        &url,
        &cas_dir,
        &staging_dir,
        &temp.path().join("logs-b"),
        clock.clone(),
        true,
    )
    .await;
    let epoch_b = node_b.promote_fence(Some(epoch_a), "host-b").await;
    node_b.ingest.set_detached_file_reader(Some(reader.clone()));
    node_b
        .ingest
        .activate_writer(
            &BTreeSet::from([cap_sub.stage_name.clone(), cap_direct.stage_name.clone()]),
            &BTreeSet::from([cap_sub.job_key.clone(), cap_direct.job_key.clone()]),
        )
        .await
        .unwrap();

    let adopted_sub = node_b
        .ingest
        .jobs()
        .adopt_lease_for_handoff(
            &cap_sub.job_key,
            &HandoffClaimExpectation {
                attempt: cap_sub.attempt as i64,
                worker_id: cap_sub.claim_worker_id.clone(),
                claim_token: Some(cap_sub.claim_token.clone()),
            },
            "host-b-worker",
            60_000,
        )
        .await
        .unwrap();
    let adopted_direct = node_b
        .ingest
        .jobs()
        .adopt_lease_for_handoff(
            &cap_direct.job_key,
            &HandoffClaimExpectation {
                attempt: cap_direct.attempt as i64,
                worker_id: cap_direct.claim_worker_id.clone(),
                claim_token: Some(cap_direct.claim_token.clone()),
            },
            "host-b-worker",
            60_000,
        )
        .await
        .unwrap();

    // 3) Also prepare a third live Running subscription claim whose root directory has an
    //    undrained continuation cursor (`adopted-cursor-2`) so Host B proves `Discover`,
    //    `Describe`, and `Read` all preserve exact `(key.request_id(), attempt = 1)` on adoption!
    let disc_account = create_account(&node_b.store, PROVIDER, "acct-identity-disc").await;
    let disc_target = "creator/identity-adopted-discover";
    let disc_item = create_subscription(
        &node_b.library,
        &node_b.store,
        PROVIDER,
        disc_account,
        disc_target,
        now.load(Ordering::Acquire),
    )
    .await;
    let disc_run = node_b
        .store
        .admit_subscription(
            SPACE,
            &disc_item,
            "v1",
            None,
            None,
            now.load(Ordering::Acquire),
        )
        .await
        .unwrap()
        .unwrap();
    let disc_job_key = store::job_key(&disc_run.command_id).unwrap();
    let disc_claim = node_b
        .ingest
        .jobs()
        .claim(
            &disc_job_key,
            &node_b.store.node_id,
            "host-a-worker",
            60_000,
        )
        .await
        .unwrap();
    let root_dir = node_b
        .ingest
        .jobs()
        .record_root(
            &disc_claim,
            weft_ingest::jobs::SourceTarget {
                id: disc_target.into(),
                name: "Creator".into(),
                directory: true,
                size: None,
                version: "v1".into(),
                public_metadata: Vec::new(),
            },
        )
        .await
        .unwrap();
    node_b
        .ingest
        .jobs()
        .pin_publication(&disc_claim, &root_dir.key)
        .await
        .unwrap();
    node_b
        .ingest
        .jobs()
        .prepare(&disc_claim, &root_dir.key, None)
        .await
        .unwrap();
    weft_ingest::jobs::publish_job_target(&node_b.platform, &disc_claim, &root_dir.key)
        .await
        .unwrap();
    node_b
        .ingest
        .jobs()
        .record_page(
            &disc_claim,
            &root_dir.key,
            b"",
            weft_ingest::jobs::DiscoveryPage {
                next_cursor: b"adopted-cursor-2",
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let disc_proof = disc_claim.lease_proof();
    let adopted_disc = node_b
        .ingest
        .jobs()
        .adopt_lease_for_handoff(
            &disc_job_key,
            &HandoffClaimExpectation {
                attempt: disc_proof.attempt as i64,
                worker_id: disc_claim.snapshot().worker_id.clone().unwrap(),
                claim_token: Some(disc_proof.token),
            },
            "host-b-worker",
            60_000,
        )
        .await
        .unwrap();
    let d2_bytes = b"adopted-discover-page2-item".to_vec();
    let d2 = media_target(
        PROVIDER,
        disc_target,
        "work-disc-2",
        "Work Disc 2",
        "media-disc-2",
        "disc-item-2",
        "v1",
        "d2.mp4",
        Some("original"),
        &d2_bytes,
    );
    world.set_payload("disc-item-2", d2_bytes);
    world.set_page(
        disc_target,
        "adopted-cursor-2",
        FixturePage {
            targets: vec![d2],
            candidate_checkpoint: b"cp-disc-done".to_vec(),
            ..Default::default()
        },
    );

    let reg_b = spawn_rolling_plugin(
        temp.path(),
        "id-b.sock",
        PROVIDER,
        "v1",
        world.clone(),
        plugin_stop.clone(),
        &mut plugin_tasks,
    )
    .await;
    node_b
        .mgmt
        .activate_owner_with_adopted(
            SPACE,
            epoch_b as u64,
            vec![adopted_sub, adopted_direct, adopted_disc],
        )
        .await
        .unwrap();
    node_b.mgmt.register(reg_b, None).await.unwrap();

    let settled_sub =
        wait_for_subscription_settled(&node_b.store, &sub_key.item_id, &cap_sub.job_key.command_id)
            .await;
    assert_eq!(settled_sub.state, "completed");
    assert_eq!(settled_sub.published, 2);

    let settled_disc =
        wait_for_subscription_settled(&node_b.store, &disc_item.item_id, &disc_run.command_id)
            .await;
    assert_eq!(settled_disc.state, "completed");
    assert_eq!(settled_disc.published, 1);

    let direct_done =
        wait_for_job_terminal(&node_b.ingest, &node_b.job_completed, &cap_direct.job_key).await;
    assert_eq!(direct_done.state(), JobState::Completed);
    if let JobRecord::Full(job) = direct_done {
        assert_eq!(job.attempt, 1, "adopted direct job must not bump attempt");
        assert_eq!(job.published_files, 1);
    }

    // Verify EVERY Discover, Describe, and DetachedRead invocation across all 3 jobs
    // carried the exact authorized (request_id == key.request_id(), attempt == 1)!
    let expected_sub_req_id = cap_sub.job_key.request_id().unwrap();
    let expected_direct_req_id = cap_direct.job_key.request_id().unwrap();
    let expected_disc_req_id = disc_job_key.request_id().unwrap();
    let invocations = world.take_invocations();
    assert!(
        invocations.iter().any(|i| i.kind == "discover"
            && i.target == sub_target
            && i.request_id == expected_sub_req_id
            && i.attempt == 1),
        "Subscription Discover must carry exact (request_id, attempt=1): {invocations:?}"
    );
    assert!(
        invocations.iter().any(|i| i.kind == "describe"
            && i.target == "id-item-2"
            && i.request_id == expected_sub_req_id
            && i.attempt == 1),
        "Host B must describe item 2 with exact (request_id, attempt=1): {invocations:?}"
    );
    assert!(
        invocations.iter().any(|i| i.kind == "discover"
            && i.cursor == "adopted-cursor-2"
            && i.request_id == expected_disc_req_id
            && i.attempt == 1),
        "Host B adopted Discover must carry exact (request_id, attempt=1): {invocations:?}"
    );
    assert!(
        invocations.iter().any(|i| i.kind == "describe"
            && i.target == "disc-item-2"
            && i.request_id == expected_disc_req_id
            && i.attempt == 1),
        "Host B adopted Describe must carry exact (request_id, attempt=1): {invocations:?}"
    );
    for inv in &invocations {
        assert_eq!(inv.attempt, 1, "no call may bump attempt: {inv:?}");
        if inv.target == "direct-identity-file" {
            assert_eq!(inv.request_id, expected_direct_req_id);
        } else if inv.target == disc_target || inv.target == "disc-item-2" {
            assert_eq!(inv.request_id, expected_disc_req_id);
        } else {
            assert_eq!(inv.request_id, expected_sub_req_id);
        }
    }

    let reads = reader.take_read_calls();
    assert!(reads.iter().any(|r| r.target_id == "id-item-1"
        && r.request_id == expected_sub_req_id
        && r.attempt == 1));
    assert!(reads.iter().any(|r| r.target_id == "id-item-2"
        && r.request_id == expected_sub_req_id
        && r.attempt == 1));
    assert!(reads.iter().any(|r| r.target_id == "direct-identity-file"
        && r.request_id == expected_direct_req_id
        && r.attempt == 1));
    assert!(reads.iter().any(|r| r.target_id == "disc-item-2"
        && r.request_id == expected_disc_req_id
        && r.attempt == 1));
    for read in &reads {
        assert_eq!(read.attempt, 1);
        assert_eq!(read.request_id, read.job_key.request_id().unwrap());
    }

    node_a.close().await;
    node_b.close().await;
    plugin_stop.cancel();
    for task in plugin_tasks {
        let _ = task.await;
    }
}

/// P1 #3 Contract Test:
/// On `Error::HandedOff`, `Management` detaches the active route permit via
/// `Preparation::detach_for_handoff` WITHOUT calling `permit.release()` or cancelling
/// the lease token on Host A, delivers `DetachedRouteLease` to `HandoffRouteSink`,
/// avoids poisoning `close()`, and Host B releases its replacement route cleanly ONCE.
#[tokio::test]
async fn p1_proxy_route_lease_detached_on_handoff_without_release_and_released_once_on_host_b() {
    let temp = tempfile::tempdir_in("/tmp").unwrap();
    let url = sqlite_url(&temp.path().join("p1-route-handoff.sqlite"));
    let cas_dir = temp.path().join("cas");
    let staging_dir = temp.path().join("staging");
    let now = Arc::new(AtomicI64::new(1_765_756_800_000));
    let clock = atomic_clock(&now);
    let plugin_stop = CancellationToken::new();
    let mut plugin_tasks = Vec::new();
    let world = FixtureWorld::new();
    let reader = FixtureDetachedFileReader::new(world.clone());

    // Use per_provider = 1 so multi-page files execute deterministically in page order
    // (mp-1 and mp-2 commit before mp-3 fails), eliminating concurrent cancellation races.
    let serial_cap = weft_plugin_sdk::ProviderCapacity::new(12, 1).unwrap();
    let mut node_a = HostNode::open_with_capacity(
        &url,
        &cas_dir,
        &staging_dir,
        &temp.path().join("logs-a"),
        clock.clone(),
        false,
        serial_cap,
    )
    .await;
    let epoch_a = node_a.promote_fence(None, "host-a").await;
    node_a.ingest.set_detached_file_reader(Some(reader.clone()));
    let reg_a = spawn_rolling_plugin(
        temp.path(),
        "route-a.sock",
        PROVIDER,
        "v1",
        world.clone(),
        plugin_stop.clone(),
        &mut plugin_tasks,
    )
    .await;
    node_a.mgmt.register(reg_a, None).await.unwrap();

    let received_routes: Arc<Mutex<Vec<(JobKey, DetachedRouteLease)>>> =
        Arc::new(Mutex::new(Vec::new()));
    let sink_captured = received_routes.clone();
    let sink: HandoffRouteSink = Arc::new(move |key, lease| {
        let sink_captured = sink_captured.clone();
        Box::pin(async move {
            sink_captured
                .lock()
                .expect("handoff route sink")
                .push((key, lease));
        })
    });
    node_a.mgmt.set_handoff_route_sink(Some(sink));

    let account_id = create_account(&node_a.store, PROVIDER, "acct-route").await;
    let target = "creator/route-handoff";
    let sub_key =
        create_history_capable_subscription(&node_a.mgmt, PROVIDER, account_id, target, None, true)
            .await;
    let payload = b"route-handoff-file-bytes".to_vec();
    let media = media_target(
        PROVIDER,
        target,
        "work-route",
        "Route Work",
        "media-route",
        "route-file-1",
        "v1",
        "route.mp4",
        Some("original"),
        &payload,
    );
    world.set_payload("route-file-1", payload);
    world.set_page(
        target,
        "",
        FixturePage {
            targets: vec![media],
            candidate_checkpoint: b"cp-route-done".to_vec(),
            ..Default::default()
        },
    );
    reader.pause_target_for_handoff("route-file-1");

    let mgmt_a = node_a.mgmt.clone();
    let sub_id = sub_key.item_id.clone();
    let check_a =
        tokio::spawn(async move { mgmt_a.check_subscription_for_test(SPACE, &sub_id).await });
    let captured = reader.wait_for_handoff_target("route-file-1").await;

    // Watch Host A's live route lease token BEFORE handoff so we prove `detach_for_handoff`
    // does NOT cancel the lease or invoke `permit.release()`!
    assert_eq!(node_a.routes().status().borrow().active_leases, 1);
    let lease_id_a = captured
        .route_lease_id
        .clone()
        .expect("route lease_id must be present in prepared job context");
    let lease_cancel_a = node_a
        .routes()
        .watch_lease(lease_id_a.clone())
        .await
        .unwrap();
    assert!(!lease_cancel_a.is_cancelled());

    let summary = node_a.mgmt.prepare_handoff(10_000).await.unwrap();
    assert!(summary.drained_cleanly, "{summary:?}");
    check_a.await.unwrap().unwrap();
    node_a.mgmt.demote_owner().await.unwrap();

    // HandoffRouteSink MUST have received the exact DetachedRouteLease for this job,
    // and Host A's lease cancellation token MUST remain uncancelled!
    assert!(
        !lease_cancel_a.is_cancelled(),
        "detach_for_handoff must NOT call permit.release() or cancel Host A's live route lease"
    );
    let detached = {
        let guard = received_routes.lock().expect("handoff route sink");
        assert_eq!(guard.len(), 1);
        guard[0].clone()
    };
    assert_eq!(detached.0, captured.job_key);
    assert_eq!(detached.1.lease.lease_id, lease_id_a);
    assert_eq!(
        detached.1.lease.request_id,
        captured.job_key.request_id().unwrap()
    );
    assert_eq!(detached.1.lease.attempt, captured.attempt);
    assert_eq!(node_a.routes().status().borrow().active_leases, 0);

    // Host A closes cleanly with zero shutdown-failure poisoning from HandedOff.
    node_a.close().await;

    // Host B opens its own RouteRuntime, adopts the claim, retires Host A's attempt fence in
    // Preparation::prepare, acquires Host B's route for the same (request_id, attempt=1),
    // completes the job, and releases Host B's route cleanly ONCE.
    let mut node_b = HostNode::open(
        &url,
        &cas_dir,
        &staging_dir,
        &temp.path().join("logs-b"),
        clock.clone(),
        true,
    )
    .await;
    let epoch_b = node_b.promote_fence(Some(epoch_a), "host-b").await;
    node_b.ingest.set_detached_file_reader(Some(reader.clone()));
    node_b
        .ingest
        .activate_writer(
            &BTreeSet::from([captured.stage_name.clone()]),
            &BTreeSet::from([captured.job_key.clone()]),
        )
        .await
        .unwrap();
    let adopted_claim = node_b
        .ingest
        .jobs()
        .adopt_lease_for_handoff(
            &captured.job_key,
            &HandoffClaimExpectation {
                attempt: captured.attempt as i64,
                worker_id: captured.claim_worker_id.clone(),
                claim_token: Some(captured.claim_token.clone()),
            },
            "host-b-worker",
            60_000,
        )
        .await
        .unwrap();
    let reg_b = spawn_rolling_plugin(
        temp.path(),
        "route-b.sock",
        PROVIDER,
        "v1",
        world.clone(),
        plugin_stop.clone(),
        &mut plugin_tasks,
    )
    .await;
    node_b
        .mgmt
        .activate_owner_with_adopted(SPACE, epoch_b as u64, vec![adopted_claim])
        .await
        .unwrap();
    node_b.mgmt.register(reg_b, None).await.unwrap();

    let settled = wait_for_subscription_settled(
        &node_b.store,
        &sub_key.item_id,
        &captured.job_key.command_id,
    )
    .await;
    assert_eq!(settled.state, "completed");
    assert_eq!(settled.published, 1);
    assert_eq!(
        node_b.routes().status().borrow().active_leases,
        0,
        "Host B must release its route permit once on settlement"
    );
    // Clean up Host A's detached route lease once the transferred work settles.
    detached.1.cleanup().await;

    node_b.close().await;
    plugin_stop.cancel();
    for task in plugin_tasks {
        let _ = task.await;
    }
}

/// P1 #5 Contract Test:
/// An adopted job failing on Host B with `Error::Provider(Rpc(ResourceExhausted +
/// Retry-After: 180 + REQUEST_CAPACITY_DETAIL))` persists `ProviderHold` for that
/// account/scope, defers a sibling subscription on the same account, survives restart,
/// and does not poison shutdown.
#[tokio::test]
async fn p1_post_cutover_429_on_adopted_job_persists_provider_hold_defers_sibling_and_survives_restart()
 {
    let temp = tempfile::tempdir_in("/tmp").unwrap();
    let url = sqlite_url(&temp.path().join("p1-post-cutover-429.sqlite"));
    let cas_dir = temp.path().join("cas");
    let staging_dir = temp.path().join("staging");
    let t0 = 1_765_756_800_000_i64;
    let now = Arc::new(AtomicI64::new(t0));
    let clock = atomic_clock(&now);
    let plugin_stop = CancellationToken::new();
    let mut plugin_tasks = Vec::new();
    let world = FixtureWorld::new();
    let reader = FixtureDetachedFileReader::new(world.clone());

    // Use per_provider = 1 so multi-page files execute deterministically in page order
    // (mp-1 and mp-2 commit before mp-3 fails), eliminating concurrent cancellation races.
    let serial_cap = weft_plugin_sdk::ProviderCapacity::new(12, 1).unwrap();
    let mut node_a = HostNode::open_with_capacity(
        &url,
        &cas_dir,
        &staging_dir,
        &temp.path().join("logs-a"),
        clock.clone(),
        false,
        serial_cap,
    )
    .await;
    let epoch_a = node_a.promote_fence(None, "host-a").await;
    node_a.ingest.set_detached_file_reader(Some(reader.clone()));
    let reg_a = spawn_rolling_plugin(
        temp.path(),
        "429-a.sock",
        PROVIDER,
        "v1",
        world.clone(),
        plugin_stop.clone(),
        &mut plugin_tasks,
    )
    .await;
    node_a.mgmt.register(reg_a, None).await.unwrap();

    let account_id = create_account(&node_a.store, PROVIDER, "acct-429").await;
    let sub_a_target = "creator/sub-429-a";
    let sub_b_target = "creator/sub-429-b";
    let sub_a = create_history_capable_subscription(
        &node_a.mgmt,
        PROVIDER,
        account_id,
        sub_a_target,
        None,
        true,
    )
    .await;
    let sub_b = create_history_capable_subscription(
        &node_a.mgmt,
        PROVIDER,
        account_id,
        sub_b_target,
        None,
        true,
    )
    .await;

    let payload_a = b"sub-a-429-payload".to_vec();
    let media_a = media_target(
        PROVIDER,
        sub_a_target,
        "work-429-a",
        "Work 429 A",
        "media-429-a",
        "file-429-a",
        "v1",
        "a.mp4",
        Some("original"),
        &payload_a,
    );
    world.set_payload("file-429-a", payload_a);
    world.set_page(
        sub_a_target,
        "",
        FixturePage {
            targets: vec![media_a],
            candidate_checkpoint: b"cp-429-a".to_vec(),
            ..Default::default()
        },
    );
    world.set_page(
        sub_b_target,
        "",
        FixturePage {
            candidate_checkpoint: b"cp-429-b".to_vec(),
            ..Default::default()
        },
    );

    // Pause sub_a on Host A for handoff, then inject 429 + Retry-After: 180 on Host B!
    reader.pause_target_for_handoff("file-429-a");
    reader.queue_read_failure("file-429-a", capacity_429_error("180"));

    let mgmt_a = node_a.mgmt.clone();
    let sub_a_id = sub_a.item_id.clone();
    let check_a =
        tokio::spawn(async move { mgmt_a.check_subscription_for_test(SPACE, &sub_a_id).await });
    let captured = reader.wait_for_handoff_target("file-429-a").await;
    let summary = node_a.mgmt.prepare_handoff(10_000).await.unwrap();
    assert!(summary.drained_cleanly, "{summary:?}");
    check_a.await.unwrap().unwrap();
    node_a.mgmt.demote_owner().await.unwrap();
    node_a.close().await;

    // Host B promotes, adopts sub_a, and resumes it via `start_adopted_resumable`.
    let mut node_b = HostNode::open(
        &url,
        &cas_dir,
        &staging_dir,
        &temp.path().join("logs-b"),
        clock.clone(),
        true,
    )
    .await;
    let epoch_b = node_b.promote_fence(Some(epoch_a), "host-b").await;
    node_b.ingest.set_detached_file_reader(Some(reader.clone()));
    node_b
        .ingest
        .activate_writer(
            &BTreeSet::from([captured.stage_name.clone()]),
            &BTreeSet::from([captured.job_key.clone()]),
        )
        .await
        .unwrap();
    let adopted_claim = node_b
        .ingest
        .jobs()
        .adopt_lease_for_handoff(
            &captured.job_key,
            &HandoffClaimExpectation {
                attempt: captured.attempt as i64,
                worker_id: captured.claim_worker_id.clone(),
                claim_token: Some(captured.claim_token.clone()),
            },
            "host-b-worker",
            60_000,
        )
        .await
        .unwrap();
    let reg_b = spawn_rolling_plugin(
        temp.path(),
        "429-b.sock",
        PROVIDER,
        "v1",
        world.clone(),
        plugin_stop.clone(),
        &mut plugin_tasks,
    )
    .await;
    node_b
        .mgmt
        .activate_owner_with_adopted(SPACE, epoch_b as u64, vec![adopted_claim])
        .await
        .unwrap();
    node_b.mgmt.register(reg_b, None).await.unwrap();

    let settled_a =
        wait_for_subscription_settled(&node_b.store, &sub_a.item_id, &captured.job_key.command_id)
            .await;
    assert_eq!(settled_a.state, "failed");
    assert_eq!(
        settled_a.error,
        Some(connectrpc::ErrorCode::ResourceExhausted.grpc_code() as i32)
    );

    // 1) ProviderHold MUST be persisted in SQL for >= t0 + 180_000!
    let expected_hold_until = t0 + 180_000;
    let persisted_hold = records::provider_hold_until(
        &node_b.store.connection,
        SPACE,
        PROVIDER,
        &account_id.to_string(),
    )
    .await
    .unwrap();
    assert!(
        persisted_hold.is_some_and(|until| until >= expected_hold_until),
        "expected durable ProviderHold >= {expected_hold_until}, got {persisted_hold:?}"
    );

    // 2) Sibling subscription B on the same account MUST be deferred while hold is active!
    let _ = world.take_invocations();
    node_b
        .mgmt
        .check_subscription_for_test(SPACE, &sub_b.item_id)
        .await
        .unwrap();
    let sub_b_runs_before = runs::Entity::find()
        .filter(runs::Column::SubscriptionItemId.eq(&sub_b.item_id))
        .all(&node_b.store.connection)
        .await
        .unwrap();
    assert!(
        sub_b_runs_before.is_empty(),
        "sibling subscription B must be deferred during 429 ProviderHold"
    );
    assert!(world.take_invocations().is_empty());

    // Host B shuts down cleanly (no shutdown failure from 429 on adopted attempt!).
    node_b.close_for_shutdown().await;

    // 3) Restart on Host C: ProviderHold MUST survive restart and continue deferring sibling B!
    let mut node_c = HostNode::open(
        &url,
        &cas_dir,
        &staging_dir,
        &temp.path().join("logs-c"),
        clock.clone(),
        true,
    )
    .await;
    let epoch_c = node_c.promote_fence(Some(epoch_b), "host-c").await;
    node_c.ingest.set_detached_file_reader(Some(reader.clone()));
    node_c
        .ingest
        .activate_writer(&BTreeSet::new(), &BTreeSet::new())
        .await
        .unwrap();
    let reg_c = spawn_rolling_plugin(
        temp.path(),
        "429-c.sock",
        PROVIDER,
        "v1",
        world.clone(),
        plugin_stop.clone(),
        &mut plugin_tasks,
    )
    .await;
    node_c
        .mgmt
        .activate_owner(SPACE, epoch_c as u64, &BTreeSet::new())
        .await
        .unwrap();
    node_c.mgmt.register(reg_c, None).await.unwrap();

    // Still at t0 + 60s and t0 + 179s (< 180s): sibling B remains deferred by persisted 429 hold!
    for offset in [60_000_i64, 179_000_i64] {
        now.store(t0 + offset, Ordering::Release);
        node_c
            .mgmt
            .check_subscription_for_test(SPACE, &sub_b.item_id)
            .await
            .unwrap();
        assert!(
            runs::Entity::find()
                .filter(runs::Column::SubscriptionItemId.eq(&sub_b.item_id))
                .all(&node_c.store.connection)
                .await
                .unwrap()
                .is_empty(),
            "ProviderHold must persist across restart and still defer sibling B at t0+{offset}ms"
        );
    }

    // Advance past both the 180s 429 cooldown and Host A's 300s closed ProviderWindow:
    // sibling B now runs and completes cleanly!
    now.store(t0 + 301_000, Ordering::Release);
    node_c
        .mgmt
        .check_subscription_for_test(SPACE, &sub_b.item_id)
        .await
        .unwrap();
    let sub_b_runs_after = runs::Entity::find()
        .filter(runs::Column::SubscriptionItemId.eq(&sub_b.item_id))
        .all(&node_c.store.connection)
        .await
        .unwrap();
    assert_eq!(sub_b_runs_after.len(), 1);
    assert_eq!(sub_b_runs_after[0].state, "completed");

    node_c.close().await;
    plugin_stop.cancel();
    for task in plugin_tasks {
        let _ = task.await;
    }
}

/// P1 #7 Contract Test:
/// Injecting a transient failure right before `publish_sealed_job_targets` commits leaves
/// `ack_published` UNCALLED; subsequent retry reuses the sealed intent without re-calling
/// `read_file`, publishes ONCE, and invokes `ack_published` ONCE strictly after commit.
#[tokio::test]
async fn p1_transient_first_publish_failure_skips_ack_and_retry_publishes_once_then_acks() {
    let temp = tempfile::tempdir_in("/tmp").unwrap();
    let url = sqlite_url(&temp.path().join("p1-transient-publish.sqlite"));
    let cas_dir = temp.path().join("cas");
    let staging_dir = temp.path().join("staging");
    let now = Arc::new(AtomicI64::new(1_765_756_800_000));
    let clock = atomic_clock(&now);
    let plugin_stop = CancellationToken::new();
    let mut plugin_tasks = Vec::new();
    let world = FixtureWorld::new();
    let reader = FixtureDetachedFileReader::new(world.clone());

    let mut node = HostNode::open(
        &url,
        &cas_dir,
        &staging_dir,
        &temp.path().join("logs"),
        clock,
        false,
    )
    .await;
    let _epoch = node.promote_fence(None, "host-a").await;
    node.ingest.set_detached_file_reader(Some(reader.clone()));
    let reg = spawn_rolling_plugin(
        temp.path(),
        "pub-fault.sock",
        PROVIDER,
        "v1",
        world.clone(),
        plugin_stop.clone(),
        &mut plugin_tasks,
    )
    .await;
    node.mgmt.register(reg, None).await.unwrap();

    // Install deterministic SQLite fault-injection trigger that aborts ONLY the final
    // `publish_sealed_job_targets` UPDATE (`item_id` transition from NULL to NOT NULL)
    // while `armed == 1`, leaving `prepare` + `sealed` committed cleanly!
    node.store
        .connection
        .execute_unprepared(
            "CREATE TABLE test_publish_fault (armed INTEGER NOT NULL);
             INSERT INTO test_publish_fault (armed) VALUES (1);
             CREATE TRIGGER test_fail_first_publish
             BEFORE UPDATE ON weft_ingest_target
             WHEN NEW.directory = 0
               AND NEW.item_id IS NOT NULL
               AND OLD.item_id IS NULL
               AND (SELECT armed FROM test_publish_fault) = 1
             BEGIN
               SELECT RAISE(ABORT, 'injected transient publish failure');
             END;",
        )
        .await
        .unwrap();

    let source_id = create_source(&node.store, PROVIDER, "transient-pub-file").await;
    let payload = b"publish-once-ack-after-commit-payload".to_vec();
    let target = Target {
        id: "transient-pub-file".into(),
        display_name: "pub.bin".into(),
        directory: false,
        size: Some(payload.len() as u64),
        version: "v1".into(),
        ..Default::default()
    };
    world.set_direct_target(target, payload.clone());

    let cmd_id = uuid();
    node.mgmt
        .submit(Submit {
            command_id: cmd_id.clone(),
            source_id,
            artifact: "v1".into(),
            start: Some(false),
            max_file_bytes: 1024 * 1024,
            ..Default::default()
        })
        .await
        .unwrap();

    // 1) First run: `read_file` succeeds, CAS seals, then publish commit fails via trigger.
    let first_exec = node
        .mgmt
        .start(Start {
            command_id: cmd_id.clone(),
            anonymous: true,
            route: Some(direct_route()).into(),
            ..Default::default()
        })
        .await
        .unwrap();
    let first_result = first_exec.wait().await;
    assert!(
        first_result.is_err(),
        "first publish attempt must fail under armed trigger: {first_result:?}"
    );

    // `read_file` was called ONCE, `ack_published` was NOT called, `abort_transfer` NOT called!
    assert_eq!(reader.take_read_calls().len(), 1);
    assert!(
        reader.acked_transfers().is_empty(),
        "ack_published MUST NOT be called when publish_sealed_job_targets fails"
    );
    assert!(reader.aborted_transfers().is_empty());

    let key = store::job_key(&cmd_id).unwrap();
    let after_first = node.ingest.jobs().query(&key).await.unwrap();
    if let JobRecord::Full(job) = after_first {
        assert_eq!(job.state, JobState::Failed);
        assert_eq!(job.published_files, 0);
    } else {
        panic!("expected Full job record after first publish failure");
    }

    // 2) Disarm trigger and retry the same job.
    node.store
        .connection
        .execute_unprepared("UPDATE test_publish_fault SET armed = 0;")
        .await
        .unwrap();

    let retry_exec = node
        .mgmt
        .start(Start {
            command_id: cmd_id.clone(),
            anonymous: true,
            route: Some(direct_route()).into(),
            ..Default::default()
        })
        .await
        .unwrap();
    let done = retry_exec.wait().await.unwrap();
    assert_eq!(done.state, "completed");

    // Sealed intent was reused directly without re-calling `read_file`!
    assert!(
        reader.take_read_calls().is_empty(),
        "retry after sealed publish failure must reuse sealed intent without re-calling read_file"
    );
    assert_eq!(
        reader.acked_transfers().len(),
        1,
        "ack_published MUST be called exactly ONCE after durable publication commits"
    );
    assert!(reader.aborted_transfers().is_empty());

    let after_retry = node.ingest.jobs().query(&key).await.unwrap();
    if let JobRecord::Full(job) = after_retry {
        assert_eq!(job.state, JobState::Completed);
        assert_eq!(job.published_files, 1);
        assert_eq!(job.published_bytes, payload.len() as u64);
    } else {
        panic!("expected Full job record after retry");
    }

    // `Management::close` retains the injected SQLite trigger Database error from the
    // first failed publish attempt as a storage fault, while closing cleanly.
    let close_result = node.mgmt.close().await;
    assert!(
        matches!(
            close_result,
            Err(crate::Failure {
                cause: Error::Ingest(weft_ingest::Error::Job(
                    weft_ingest::jobs::JobError::Database(_)
                )),
                ..
            })
        ),
        "expected retained injected SQLite trigger fault on close, got {close_result:?}"
    );
    let ingest_close = node.ingest.close().await;
    assert!(
        matches!(
            ingest_close,
            Err(weft_ingest::Error::Job(
                weft_ingest::jobs::JobError::Database(_)
            ))
        ),
        "expected retained injected SQLite trigger fault on ingest close, got {ingest_close:?}"
    );
    node.files.close().await.unwrap();
    node.platform.close_pools().await.unwrap();
    plugin_stop.cancel();
    for task in plugin_tasks {
        let _ = task.await;
    }
}

#[test]
fn p1_2_plugin_version_index_decodes_tuple_key_schema() {
    let temp = tempfile::tempdir_in("/tmp").unwrap();
    let path = temp.path().join("plugin-versions.json");
    let raw = serde_json::json!({
        "executor": "builtin",
        "executors": ["builtin"],
        "entries": [
            {
                "key": ["trove.fixture.alpha", "artifact-2"],
                "release": "rel-alpha-2",
                "current": true
            }
        ],
        "retired": []
    });
    std::fs::write(&path, serde_json::to_vec(&raw).unwrap()).unwrap();
    let decoded = crate::PluginVersionIndex::read_file(&path).unwrap();
    assert_eq!(decoded.executor, "builtin");
    assert_eq!(
        decoded.release_for("trove.fixture.alpha", "artifact-2"),
        Some("rel-alpha-2")
    );
    assert_eq!(
        decoded.release_for("trove.fixture.alpha", "artifact-1"),
        None
    );
}

#[tokio::test]
async fn p1_5_failed_prepare_handoff_reclaims_and_redispatches_detached_job() {
    let temp = tempfile::tempdir_in("/tmp").unwrap();
    let url = sqlite_url(&temp.path().join("p1-5-unwind.sqlite"));
    let cas_dir = temp.path().join("cas");
    let staging_dir = temp.path().join("staging");
    let now = Arc::new(AtomicI64::new(1_765_756_800_000));
    let clock = atomic_clock(&now);
    let plugin_stop = CancellationToken::new();
    let mut plugin_tasks = Vec::new();
    let world = FixtureWorld::new();
    let reader = FixtureDetachedFileReader::new(world.clone());

    let mut node = HostNode::open(
        &url,
        &cas_dir,
        &staging_dir,
        &temp.path().join("logs"),
        clock,
        false,
    )
    .await;
    let _epoch = node.promote_fence(None, "host-a").await;
    node.ingest.set_detached_file_reader(Some(reader.clone()));
    let reg = spawn_rolling_plugin(
        temp.path(),
        "unwind.sock",
        PROVIDER,
        "v1",
        world.clone(),
        plugin_stop.clone(),
        &mut plugin_tasks,
    )
    .await;
    node.mgmt.register(reg, None).await.unwrap();

    let source_id = create_source(&node.store, PROVIDER, "unwind-file").await;
    let payload = b"unwind-detached-job-completes-after-failed-prepare".to_vec();
    let target = Target {
        id: "unwind-file".into(),
        display_name: "unwind.bin".into(),
        directory: false,
        size: Some(payload.len() as u64),
        version: "v1".into(),
        ..Default::default()
    };
    world.set_direct_target(
        Target {
            id: "ordinary-file".into(),
            display_name: "ordinary.bin".into(),
            ..target.clone()
        },
        payload.clone(),
    );
    world.set_direct_target(target, payload.clone());
    reader.pause_target_for_handoff("unwind-file");

    let cmd_id = uuid();
    node.mgmt
        .submit(Submit {
            command_id: cmd_id.clone(),
            source_id,
            artifact: "v1".into(),
            start: Some(false),
            max_file_bytes: 1024 * 1024,
            ..Default::default()
        })
        .await
        .unwrap();

    let _exec = node
        .mgmt
        .start(Start {
            command_id: cmd_id.clone(),
            anonymous: true,
            route: Some(direct_route()).into(),
            ..Default::default()
        })
        .await
        .unwrap();
    let _ = reader.wait_for_handoff_target("unwind-file").await;

    let projection = node.mgmt.projection_lock(SPACE).lock_owned().await;
    // Inject a non-fenced failure into `prepare_handoff` AFTER detaching the running job.
    node.mgmt
        .inject_prepare_handoff_failure_for_test(Error::Invalid("injected prepare fault"));
    let err = node.mgmt.prepare_handoff(5_000).await.unwrap_err();
    assert!(!err.is_fenced());

    // The NAS can observe the durable file before the execution projects it.
    // Start the next handoff in this window, then let the admitted tail finish.
    let key = store::job_key(&cmd_id).unwrap();
    let terminal = tokio::time::timeout(
        Duration::from_secs(10),
        wait_for_job_terminal(&node.ingest, &node.job_completed, &key),
    )
    .await
    .unwrap();
    assert_eq!(terminal.state(), JobState::Completed);
    let jobs = node.ingest.jobs();
    assert_eq!(
        jobs.pending_projections(&key, "", 1).await.unwrap().len(),
        1
    );
    // Recreate a non-detachable transfer that the host must redispatch on
    // rollback. No adopted claim exists for this command.
    let ordinary_id = uuid();
    let (ordinary, _) = node
        .store
        .bind_job(Submit {
            command_id: ordinary_id.clone(),
            source_id: create_source(&node.store, PROVIDER, "ordinary-file").await,
            artifact: "v1".into(),
            start: Some(false),
            max_file_bytes: 1024 * 1024,
            ..Default::default()
        })
        .await
        .unwrap();
    node.store
        .remember_start(
            &Start {
                command_id: ordinary_id.clone(),
                anonymous: true,
                route: Some(direct_route()).into(),
                ..Default::default()
            },
            false,
            false,
            None,
            None,
        )
        .await
        .unwrap();
    let claim = jobs
        .claim(
            &ordinary.request.key,
            &node.store.node_id,
            "ordinary",
            60_000,
        )
        .await
        .unwrap();
    assert!(!jobs.pause(&claim).await.unwrap().paused_by_user);
    node.mgmt
        .inject_prepare_handoff_failure_for_test(Error::Conflict);
    let epoch = node.mgmt.owner_epoch_token();
    let mut handoff = Box::pin(node.mgmt.prepare_handoff_for_host(5_000));
    assert!(futures::poll!(&mut handoff).is_pending());
    // Refuse new work and detach transfers before waiting for this blocked tail.
    assert!(epoch.is_cancelled());
    assert!(matches!(
        jobs.writer_fence(),
        weft_storage::WriterFence::ReadOnly
    ));
    assert_eq!(
        jobs.pending_projections(&key, "", 1).await.unwrap().len(),
        1
    );
    drop(projection);
    assert!(matches!(handoff.await, Err(Error::Conflict)));
    assert!(matches!(
        node.mgmt.owner_lifecycle(),
        OwnerLifecycle::PreparingHandoff { .. }
    ));
    use crate::store::entities::record as rows;
    assert!(
        rows::Entity::find()
            .filter(rows::Column::Kind.eq(records::KIND_JOB_RESULTS))
            .filter(rows::Column::Provider.eq(&cmd_id))
            .one(&node.store.connection)
            .await
            .unwrap()
            .is_some()
    );
    let projection = node.mgmt.projection_lock(SPACE).lock_owned().await;
    node.mgmt.resume_from_handoff(SPACE).await.unwrap();
    assert_eq!(
        tokio::time::timeout(
            Duration::from_secs(10),
            wait_for_job_terminal(&node.ingest, &node.job_completed, &ordinary.request.key)
        )
        .await
        .expect("rollback must redispatch ordinary paused jobs")
        .state(),
        JobState::Completed
    );
    // Direct demotion must still join the restored file's blocked projection.
    assert_eq!(
        jobs.pending_projections(&ordinary.request.key, "", 1)
            .await
            .unwrap()
            .len(),
        1
    );
    let mut direct = Box::pin(
        node.mgmt
            .drain_files_for_demotion(tokio::time::Instant::now() + Duration::from_secs(5)),
    );
    assert!(futures::poll!(&mut direct).is_pending());
    assert!(matches!(jobs.writer_fence(), WriterFence::ReadOnly));
    drop(projection);
    direct.await.unwrap();
    assert!(
        jobs.pending_projections(&ordinary.request.key, "", 1)
            .await
            .unwrap()
            .is_empty()
    );
    node.mgmt.wait(&ordinary_id).await.unwrap();
    node.mgmt.demote_owner().await.unwrap();

    // Unwind MUST reclaim and redispatch the detached job so it completes cleanly instead
    // of remaining stranded in `Running`.
    let finished = tokio::time::timeout(Duration::from_secs(10), node.mgmt.wait(&cmd_id))
        .await
        .expect("detached job must not be stranded after failed prepare_handoff")
        .unwrap();
    assert_eq!(finished.state, "completed");
    assert_eq!(finished.published_files, 1);

    assert!(
        jobs.pending_projections(&key, "", 1)
            .await
            .unwrap()
            .is_empty()
    );
    node.close().await;
    plugin_stop.cancel();
    for task in plugin_tasks {
        let _ = task.await;
    }
}

#[tokio::test]
async fn p1_6_job_binding_info_distinguishes_adoptable_and_non_restartable_jobs() {
    let temp = tempfile::tempdir_in("/tmp").unwrap();
    let url = sqlite_url(&temp.path().join("p1-6-adoptable.sqlite"));
    let cas_dir = temp.path().join("cas");
    let staging_dir = temp.path().join("staging");
    let now = Arc::new(AtomicI64::new(1_765_756_800_000));
    let clock = atomic_clock(&now);
    let plugin_stop = CancellationToken::new();
    let mut plugin_tasks = Vec::new();
    let world = FixtureWorld::new();

    let mut node = HostNode::open(
        &url,
        &cas_dir,
        &staging_dir,
        &temp.path().join("logs"),
        clock,
        false,
    )
    .await;
    let _epoch = node.promote_fence(None, "host-a").await;
    let reg = spawn_rolling_plugin(
        temp.path(),
        "adoptable.sock",
        PROVIDER,
        "v1",
        world.clone(),
        plugin_stop.clone(),
        &mut plugin_tasks,
    )
    .await;
    node.mgmt.register(reg, None).await.unwrap();

    let source_a = create_source(&node.store, PROVIDER, "adoptable-file").await;
    let source_b = create_source(&node.store, PROVIDER, "ephemeral-context-file").await;
    world.set_direct_target(
        Target {
            id: "adoptable-file".into(),
            display_name: "a.bin".into(),
            directory: false,
            size: Some(4),
            version: "v1".into(),
            ..Default::default()
        },
        b"aaaa".to_vec(),
    );
    world.set_direct_target(
        Target {
            id: "ephemeral-context-file".into(),
            display_name: "b.bin".into(),
            directory: false,
            size: Some(4),
            version: "v1".into(),
            ..Default::default()
        },
        b"bbbb".to_vec(),
    );

    // Job A: ordinary restartable start (empty context_json -> recovery_start persisted).
    let cmd_a = uuid();
    node.mgmt
        .submit(Submit {
            command_id: cmd_a.clone(),
            source_id: source_a,
            artifact: "v1".into(),
            start: Some(false),
            max_file_bytes: 1024 * 1024,
            ..Default::default()
        })
        .await
        .unwrap();
    let exec_a = node
        .mgmt
        .start(Start {
            command_id: cmd_a.clone(),
            anonymous: true,
            route: Some(direct_route()).into(),
            ..Default::default()
        })
        .await
        .unwrap();
    let _ = exec_a.wait().await.unwrap();
    let info_a = node.store.job_binding_info(&cmd_a).await.unwrap().unwrap();
    assert!(info_a.has_recovery_start);
    assert!(info_a.is_handoff_adoptable());

    // Job B: explicit start with nonempty context_json (non-restartable -> recovery_start is None).
    let cmd_b = uuid();
    node.mgmt
        .submit(Submit {
            command_id: cmd_b.clone(),
            source_id: source_b,
            artifact: "v1".into(),
            start: Some(false),
            max_file_bytes: 1024 * 1024,
            ..Default::default()
        })
        .await
        .unwrap();
    let exec_b = node
        .mgmt
        .start(Start {
            command_id: cmd_b.clone(),
            anonymous: true,
            context_json: br#"{"ephemeral_token":"secret"}"#.to_vec(),
            route: Some(direct_route()).into(),
            ..Default::default()
        })
        .await
        .unwrap();
    let _ = exec_b.wait().await.unwrap();
    let info_b = node.store.job_binding_info(&cmd_b).await.unwrap().unwrap();
    assert!(!info_b.has_recovery_start);
    assert!(!info_b.is_subscription);
    assert!(!info_b.is_handoff_adoptable());

    node.close().await;
    plugin_stop.cancel();
    for task in plugin_tasks {
        let _ = task.await;
    }
}

#[tokio::test]
async fn p1_10_detached_read_policy_observes_429_and_denies_subsequent_reads() {
    let temp = tempfile::tempdir_in("/tmp").unwrap();
    let url = sqlite_url(&temp.path().join("p1-10-policy.sqlite"));
    let cas_dir = temp.path().join("cas");
    let staging_dir = temp.path().join("staging");
    let now = Arc::new(AtomicI64::new(1_765_756_800_000));
    let clock = atomic_clock(&now);

    let mut node = HostNode::open(
        &url,
        &cas_dir,
        &staging_dir,
        &temp.path().join("logs"),
        clock,
        false,
    )
    .await;
    let _epoch = node.promote_fence(None, "host-a").await;
    let acct = uuid();

    // Initially admitted.
    node.mgmt
        .admit_detached_read(SPACE, PROVIDER, Some(&acct), Some("xfer-1"))
        .await
        .unwrap();

    // Observe a 429 with TWO Retry-After values (30 and 240); the longest (240s) MUST win.
    let mut rpc = ConnectError::resource_exhausted("rate limited").with_detail(
        ErrorDetail::from_message(REQUEST_CAPACITY_DETAIL, &RequestCapacity::default()),
    );
    rpc.trailers_mut()
        .append("retry-after", "30".parse().unwrap());
    rpc.trailers_mut()
        .append("retry-after", "240".parse().unwrap());
    node.mgmt
        .observe_detached_read_failure(SPACE, PROVIDER, Some(&acct), &rpc)
        .await
        .unwrap();

    // Advance 60s (past the shorter 30s value, still inside 240s): MUST STILL be denied!
    now.fetch_add(60_000, Ordering::AcqRel);
    let err = node
        .mgmt
        .admit_detached_read(SPACE, PROVIDER, Some(&acct), Some("xfer-2"))
        .await
        .unwrap_err();
    assert_eq!(err.code, connectrpc::ErrorCode::ResourceExhausted);
    let retry_after: u64 = err
        .response_headers()
        .get("retry-after")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse().ok())
        .unwrap_or(0);
    assert!(
        retry_after >= 175,
        "expected remaining retry-after >= 175s, got {retry_after}s"
    );

    // Advance past 240s: admitted again!
    now.fetch_add(200_000, Ordering::AcqRel);
    node.mgmt
        .admit_detached_read(SPACE, PROVIDER, Some(&acct), Some("xfer-3"))
        .await
        .unwrap();

    node.close().await;
}
