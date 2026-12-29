//! Deterministic W2-S contracts: Schema v17 zero-DDL extensions, reserved
//! `subscription_run` namespace, frozen initial windows, undeclared plugin
//! isolation, inventory display names & cross-account conflicts, revisioned
//! updates, controlled filter rebind, and remote scheduling capabilities.

use crate::{
    AutoCancelState, Error, InventoryAssociationOwnership, InventoryAutoCancelReservation,
    KIND_INVENTORY_ASSOCIATION_META, KIND_INVENTORY_AUTO_CANCEL, KIND_SUBSCRIPTION_RUNTIME_EXT,
    Management, ManagementStore,
    account_inventory::{
        BillingReview, CancellationReceipt, CancellationState, PublicationRule, ReconciliationMode,
        ScheduledPull,
    },
    api::*,
    rpc,
    store::{
        entities::record as record_rows,
        subscriptions::{FileSettlement, RunOutcome},
    },
};
use sea_orm::{ColumnTrait, ConnectionTrait, EntityTrait, QueryFilter, Set, Statement};
use serde::Deserialize;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
    time::Duration,
};
use tokio::net::UnixListener;
use tokio_util::sync::CancellationToken;
use trove_core::library::{
    ItemMutation, ItemRef, Library,
    catalog::{
        ExternalId, SUBSCRIPTION_REVISION_PROPERTY, SUBSCRIPTION_RUN_CONTEXT_KEY,
        SubscriptionConfig, SubscriptionDraft, SubscriptionFilters, SubscriptionInitialWindow,
        SubscriptionInitialWindowKind, SubscriptionKind, SubscriptionPrice, SubscriptionRating,
        SubscriptionRoute, SubscriptionVideoQuality, facts::MediaKind,
        subscription_revision_counter,
    },
    views::{
        ProviderManifestMetadata, ProviderSubscriptionCapabilities, SubscriptionTargetCapabilities,
    },
};
use trove_integration_protocol as p;
use uuid::Uuid;
use weft_core::{files::FileStore, managed_files::ManagedFiles, service::Owner};
use weft_host_logging::Logging;
use weft_ingest::{Config as IngestConfig, IngestRuntime};
use weft_plugin_host::{Attempt, Endpoint, Host, Registration};
use weft_plugin_sdk::{
    Call, ConnectError, DiscoverRequest, DiscoveryStream, Manifest, PROTOCOL_VERSION, Plugin,
    PluginStream, ReadRequest, Server as PluginServer,
};
use weft_route::RouteRuntime;
use weft_storage::Store;

const SPACE: &str = "w2s-contract";
const CAPABLE_PROVIDER: &str = "fixture.capable";
const LEGACY_PROVIDER: &str = "fixture.legacy";

fn id() -> String {
    Uuid::now_v7().to_string()
}

/// Deterministic UTC calendar timestamp helper (`YYYY-MM-DDTHH:MM:SS[.mmm]Z` -> epoch ms).
fn utc_ms(rfc3339: &str) -> i64 {
    let s = rfc3339.strip_suffix('Z').expect("UTC RFC3339 ending in Z");
    let (date, time) = s.split_once('T').expect("dateTtime");
    let mut d = date.split('-');
    let year: i64 = d.next().unwrap().parse().unwrap();
    let month: i64 = d.next().unwrap().parse().unwrap();
    let day: i64 = d.next().unwrap().parse().unwrap();
    let (hms, ms_str) = match time.split_once('.') {
        Some((hms, frac)) => (hms, frac),
        None => (time, "0"),
    };
    let mut t = hms.split(':');
    let hour: i64 = t.next().unwrap().parse().unwrap();
    let min: i64 = t.next().unwrap().parse().unwrap();
    let sec: i64 = t.next().unwrap().parse().unwrap();
    let ms: i64 = ms_str.parse().unwrap();
    // Howard Hinnant's civil-from-days inverse algorithm.
    let y = year - i64::from(month <= 2);
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let doy = (153 * (month + if month > 2 { -3 } else { 9 }) + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146_097 + doe - 719_468;
    (((days * 24 + hour) * 60 + min) * 60 + sec) * 1000 + ms
}

struct StubPlugin {
    plugin_id: String,
    artifact: String,
    metadata: Vec<u8>,
}

impl Plugin for StubPlugin {
    fn manifest(&self) -> Manifest {
        Manifest {
            protocol_version: PROTOCOL_VERSION,
            plugin_id: self.plugin_id.clone(),
            artifact: self.artifact.clone(),
            capabilities: vec!["discover".into(), "read".into()],
            metadata: self.metadata.clone(),
            incremental_discovery: true,
            ..Default::default()
        }
    }

    async fn discover_stream(
        &self,
        _call: Call,
        _request: DiscoverRequest,
    ) -> std::result::Result<DiscoveryStream, ConnectError> {
        Err(ConnectError::unimplemented("stub plugin"))
    }

    async fn read(
        &self,
        _call: Call,
        _request: ReadRequest,
    ) -> std::result::Result<PluginStream, ConnectError> {
        Err(ConnectError::unimplemented("stub plugin"))
    }
}

pub(crate) struct TestHost {
    _root: tempfile::TempDir,
    url: String,
    owner: Arc<Owner>,
    platform: Arc<Store>,
    _files: Arc<ManagedFiles>,
    _ingest: Arc<IngestRuntime>,
    host: Arc<Host>,
    _routes: Arc<RouteRuntime>,
    _logging: Arc<Logging>,
    pub(crate) management: Arc<Management>,
    plugin_stop: CancellationToken,
    plugin_tasks: Vec<tokio::task::JoinHandle<std::io::Result<()>>>,
}

impl TestHost {
    async fn open_in(root: tempfile::TempDir) -> Self {
        Self::open_with_time(root, None).await
    }
    pub(crate) async fn open_with_time(root: tempfile::TempDir, clock: Option<i64>) -> Self {
        Self::open_with_scratch(root, clock, None).await
    }
    async fn open_with_scratch(
        root: tempfile::TempDir,
        clock: Option<i64>,
        scratch: Option<Arc<crate::scratch::ScratchAdmission>>,
    ) -> Self {
        let clock = clock.map(|now| Arc::new(move || now) as Arc<dyn Fn() -> i64 + Send + Sync>);
        Self::open_with_clock(root, clock, scratch).await
    }
    async fn open_with_clock(
        root: tempfile::TempDir,
        clock: Option<Arc<dyn Fn() -> i64 + Send + Sync>>,
        scratch: Option<Arc<crate::scratch::ScratchAdmission>>,
    ) -> Self {
        Self::open_with_capacity(root, clock, scratch, Default::default()).await
    }
    async fn serial_provider(root: tempfile::TempDir, now: i64) -> Self {
        Self::open_with_capacity(
            root,
            Some(Arc::new(move || now)),
            None,
            weft_plugin_sdk::ProviderCapacity::new(12, 1).unwrap(),
        )
        .await
    }
    async fn open_with_capacity(
        root: tempfile::TempDir,
        clock: Option<Arc<dyn Fn() -> i64 + Send + Sync>>,
        scratch: Option<Arc<crate::scratch::ScratchAdmission>>,
        capacity: weft_plugin_sdk::ProviderCapacity,
    ) -> Self {
        let url = format!("sqlite:{}", root.path().join("management.db").display());
        let owner = Owner::open(&url).await.unwrap();
        let platform = Arc::new(Store::open_existing(&url).await.unwrap());
        let mut store = ManagementStore::open(&platform).await.unwrap();
        if let Some(clock) = clock {
            store = store.with_clock(clock);
        }
        store.attach_owner(&owner);
        let logs = root.path().join("logs");
        let cas = root.path().join("cas");
        store.attach_host_operations(logs.clone(), cas.clone());
        let host = Arc::new(Host::with_capacity(capacity));
        let routes = weft_route::attach_routes(&owner, None, host.capacity())
            .await
            .unwrap();
        let files = Arc::new(ManagedFiles::new(FileStore::open(&cas).unwrap()));
        let ingest = Arc::new(
            IngestRuntime::open(
                platform.clone(),
                files.clone(),
                root.path().join("staging"),
                IngestConfig {
                    provider_capacity: host.capacity(),
                    lease_ms: 3_000,
                    call_timeout: Duration::from_secs(15),
                    max_staging_bytes: 1024 * 1024,
                },
            )
            .await
            .unwrap(),
        );
        let logging = Arc::new(Logging::open(&logs, "info").unwrap());
        let management = Management::new_with_admissions(
            store,
            platform.clone(),
            ingest.clone(),
            host.clone(),
            Some(routes.clone()),
            logging.clone(),
            None,
            scratch,
        );
        Self {
            _root: root,
            url,
            owner,
            platform,
            _files: files,
            _ingest: ingest,
            host,
            _routes: routes,
            _logging: logging,
            management,
            plugin_stop: CancellationToken::new(),
            plugin_tasks: Vec::new(),
        }
    }

    async fn open() -> Self {
        Self::open_in(tempfile::tempdir_in("/tmp").unwrap()).await
    }

    async fn attach_stub(
        &mut self,
        plugin_id: &str,
        artifact: &str,
        metadata: Option<&ProviderManifestMetadata>,
    ) {
        self.attach_plugin(StubPlugin {
            plugin_id: plugin_id.into(),
            artifact: artifact.into(),
            metadata: metadata
                .map(|value| serde_json::to_vec(value).unwrap())
                .unwrap_or_default(),
        })
        .await;
    }

    fn serve_plugin(&mut self, plugin: impl Plugin) -> Registration {
        let manifest = plugin.manifest();
        let socket = self
            ._root
            .path()
            .join(format!("p{}.sock", self.plugin_tasks.len()));
        let _ = std::fs::remove_file(&socket);
        let listener = UnixListener::bind(&socket).unwrap();
        let server = PluginServer::new(plugin).unwrap();
        let stop = self.plugin_stop.clone();
        self.plugin_tasks.push(tokio::spawn(
            async move { server.serve(listener, stop).await },
        ));
        Registration {
            plugin_id: manifest.plugin_id,
            artifact: manifest.artifact,
            endpoint: Endpoint::DevelopmentSocket(socket),
            startup_timeout: Duration::from_secs(5),
            shutdown_timeout: Duration::from_secs(2),
        }
    }

    async fn attach_plugin(&mut self, plugin: impl Plugin) {
        let registration = self.serve_plugin(plugin);
        let handle = self.host.register(registration).await.unwrap();
        assert_eq!(handle.manifest().protocol_version, PROTOCOL_VERSION);
        assert_eq!(PROTOCOL_VERSION, 4);
        self.management.attach_plugin(handle, None).await.unwrap();
    }

    pub(crate) async fn close(self) -> tempfile::TempDir {
        let _ = self.management.close().await;
        self.plugin_stop.cancel();
        for task in self.plugin_tasks {
            let _ = task.await;
        }
        self.host.close().await.unwrap();
        self._routes.close().await.unwrap();
        self._files.close().await.unwrap();
        self._logging.close().await.unwrap();
        drop(self.management);
        drop(self._ingest);
        self.owner.close().await.unwrap();
        Arc::try_unwrap(self.platform)
            .ok()
            .unwrap()
            .close()
            .await
            .unwrap();
        self._root
    }
}

/// Pure persistence fixture without live `Management` background schedulers.
///
/// Used for deterministic store-level key/isolation tests that must not race
/// the startup account-inventory / auto-cancel background tick.
struct TestStore {
    _root: tempfile::TempDir,
    url: String,
    owner: Arc<Owner>,
    platform: Arc<Store>,
    store: ManagementStore,
}

impl TestStore {
    async fn open_in(root: tempfile::TempDir) -> Self {
        let url = format!("sqlite:{}", root.path().join("management.db").display());
        let owner = Owner::open(&url).await.unwrap();
        let platform = Arc::new(Store::open_existing(&url).await.unwrap());
        let mut store = ManagementStore::open(&platform).await.unwrap();
        store.attach_owner(&owner);
        Self {
            _root: root,
            url,
            owner,
            platform,
            store,
        }
    }

    async fn open() -> Self {
        Self::open_in(tempfile::tempdir_in("/tmp").unwrap()).await
    }

    async fn close(self) -> tempfile::TempDir {
        drop(self.store);
        self.owner.close().await.unwrap();
        Arc::try_unwrap(self.platform)
            .ok()
            .unwrap()
            .close()
            .await
            .unwrap();
        self._root
    }
}

fn capable_metadata() -> ProviderManifestMetadata {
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
                continuous_history: false,
                history_target: false,
                manual_only: false,
            }],
        }),
    }
}

pub(crate) fn base_draft(
    node_id: &str,
    provider: &str,
    target: &str,
    account_ref: Option<String>,
) -> SubscriptionDraft {
    SubscriptionDraft {
        kind: SubscriptionKind::PublicIdentity,
        title: "Creator".into(),
        external_id: ExternalId {
            namespace: format!("{provider}:creator"),
            value: target.into(),
        },
        source_provider: provider.into(),
        config: SubscriptionConfig {
            enabled: true,
            interval_secs: 3600,
            manual_only: false,
            filters: SubscriptionFilters::default(),
            route_policy: SubscriptionRoute::Direct,
            execution_node_id: node_id.into(),
            parent_item_id: None,
            account_ref,
            initial_window: None,
        },
    }
}

async fn create_account(store: &ManagementStore, provider: &str, remote: &str) -> p::AccountAccess {
    let account_id = Uuid::now_v7();
    store
        .mutate(Mutation {
            command_id: id(),
            record: Some(Record {
                value: Some(record::Value::Account(
                    Account {
                        id: account_id.to_string(),
                        provider: provider.into(),
                        remote_id: remote.into(),
                        label: format!("Account {remote}"),
                        enabled: true,
                        ..Default::default()
                    }
                    .into(),
                )),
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
            br#"{"version":1,"cookie":"session=fixture"}"#.to_vec(),
            &id(),
        )
        .await
        .unwrap();
    p::AccountAccess {
        account: p::RecordRef {
            id: account_id,
            revision: 1,
        },
        remote_account: p::TypedRef {
            format: p::Format {
                name: "fixture.account".into(),
                version: 1,
            },
            key: remote.into(),
        },
        provider: p::ProviderIdentity {
            provider_id: provider.into(),
            artifact: "v1".into(),
        },
        credential_revision: 1,
    }
}

fn run_start_context(run: &crate::store::entities::subscription_run::Model) -> serde_json::Value {
    let start: Start = serde_json::from_slice(&run.start_selectors).unwrap();
    if start.context_json.is_empty() {
        serde_json::json!({})
    } else {
        serde_json::from_slice(&start.context_json).unwrap()
    }
}

fn empty_outcome(
    state: &'static str,
    error: Option<connectrpc::ErrorCode>,
    checkpoint: Option<Vec<u8>>,
) -> RunOutcome {
    RunOutcome {
        state,
        discovered: 0,
        skip_counts: Default::default(),
        skipped: 0,
        published: 0,
        error,
        diagnostic_label: None,
        retry_after_ms: 0,
        paused_credential_revision: None,
        files: FileSettlement {
            checkpoint,
            ..Default::default()
        },
    }
}

fn scheduled_inventory_rule(store: &ManagementStore) -> PublicationRule {
    let config = base_draft(&store.node_id, CAPABLE_PROVIDER, "creator/one", None).config;
    PublicationRule {
        workspace_id: SPACE.into(),
        identity_namespace: format!("{CAPABLE_PROVIDER}:creator"),
        kind: SubscriptionKind::PublicIdentity,
        mode: ReconciliationMode::Conservative,
        enabled: true,
        paid_only: false,
        include_targets: BTreeSet::new(),
        exclude_targets: BTreeSet::new(),
        subscription: config,
        pull: Some(ScheduledPull {
            interval_secs: 3600,
            page_size: 8,
            route: RouteChoice {
                selection: Some(route_choice::Selection::Direct(true)),
                ..Default::default()
            },
        }),
        auto_cancel: None,
    }
}

#[tokio::test]
async fn inventory_claim_rechecks_the_due_time_after_the_candidate_read() {
    use crate::account_inventory::schema::rule;
    use sea_orm::ActiveModelTrait;
    use tokio::sync::Notify;

    let mut fixture = TestStore::open().await;
    let store = &mut fixture.store;
    let access = create_account(store, CAPABLE_PROVIDER, "poll-account").await;
    let collection = "memberships";
    let due = store
        .set_inventory_rule(&access, collection, 0, scheduled_inventory_rule(store))
        .await
        .unwrap()
        .next_pull_at_ms
        .unwrap();
    let writer = store.begin().await.unwrap();
    ManagementStore::lock(&writer).await.unwrap();
    rule::ActiveModel {
        account_id: Set(access.account.id.to_string()),
        collection: Set(collection.into()),
        next_pull_at_ms: Set(Some(due + 1)),
        ..Default::default()
    }
    .update(&writer)
    .await
    .unwrap();
    let selected = Arc::new(Notify::new());
    let signal = selected.clone();
    store
        .poll_connection
        .set_metric_callback(move |_| signal.notify_one());
    let (claim, ()) = tokio::time::timeout(Duration::from_secs(2), async {
        tokio::join!(store.claim_inventory_pull(due), async {
            selected.notified().await;
            writer.commit().await.unwrap();
        })
    })
    .await
    .expect("the candidate read must precede the primary lock");
    assert!(claim.unwrap().is_none());
    let claim = store.claim_inventory_pull(due + 1).await.unwrap().unwrap();
    assert_eq!(claim.account_id, access.account.id);
    assert_eq!(claim.collection, collection);
    fixture.close().await;
}

#[tokio::test]
async fn schedule_retry_inventory_keeps_failed_pages_out_of_the_committed_snapshot() {
    use crate::{
        account_inventory::PullFailures,
        store::{records, retry::Fault},
    };
    let fixture = TestStore::open().await;
    let store = &fixture.store;
    let access = create_account(store, CAPABLE_PROVIDER, "retry-account").await;
    let account = access.account.id;
    let collection = "memberships";
    let rule = scheduled_inventory_rule(store);
    let mut due = store
        .set_inventory_rule(&access, collection, 0, rule)
        .await
        .unwrap()
        .next_pull_at_ms
        .unwrap();
    let mut streak = PullFailures::default();
    for prior in 0..3 {
        let claim = store.claim_inventory_pull(due).await.unwrap().unwrap();
        let id = claim.command_id;
        assert!(
            store
                .is_scheduled_inventory_pull(id, account, collection)
                .await
                .unwrap()
        );
        store
            .begin_inventory(id, p::digest(&id).unwrap(), &access, collection)
            .await
            .unwrap();
        store
            .stage_inventory_page(id, &access, vec![])
            .await
            .unwrap();
        if prior == 0 {
            // Waiting for the retained artifact at startup must preserve both
            // the original scheduler command and its interrupted batch.
            store.defer_inventory_pull(&claim, due).await.unwrap();
            assert!(store.claim_inventory_pull(due).await.unwrap().is_none());
            due = store
                .inventory_rule(account, collection)
                .await
                .unwrap()
                .next_pull_at_ms
                .unwrap();
            let resumed = store.claim_inventory_pull(due).await.unwrap().unwrap();
            assert_eq!(resumed.command_id, id);
            let batch = store.inventory_batch(id).await.unwrap();
            assert_eq!(batch.artifact, access.provider.artifact);
            assert_eq!(batch.pages, 1);
        }
        let after = if prior == 1 { 5_000 } else { 0 };
        let decision = streak.record(&claim, Some(Fault::Network), after).unwrap();
        assert!(decision.wait_ms >= after);
        assert!(((2000 << prior)..=(3000 << prior)).contains(&decision.wait_ms));
        store
            .complete_inventory_pull(
                claim,
                due,
                Some((connectrpc::ErrorCode::Unavailable, decision)),
            )
            .await
            .unwrap();
        due += decision.wait_ms;
        assert!(store.claim_inventory_pull(due - 1).await.unwrap().is_none());
        let receipt = store.inventory_rule(account, collection).await.unwrap();
        assert_eq!(receipt.next_pull_at_ms, Some(due));
        let expected = if after > 0 {
            "rate_limited"
        } else {
            "unavailable"
        };
        assert_eq!(receipt.last_pull.as_deref(), Some(expected));
        assert!(matches!(
            store.inventory_batch(id).await,
            Err(Error::NotFound)
        ));
        assert_eq!(
            store
                .list_inventory(account, collection, None, 8)
                .await
                .unwrap()
                .revision,
            0
        );
    }
    // A wake received during a throttled request cannot shorten Retry-After.
    // The next claim must consume that wake exactly once.
    let claim = store.claim_inventory_pull(due).await.unwrap().unwrap();
    let tx = store.begin().await.unwrap();
    let mut wake = records::AccountIdentityState::empty(&account.to_string(), CAPABLE_PROVIDER);
    wake.wake_credential_revision = 9;
    records::upsert_account_identity_state_in(&tx, &wake)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    let limited = streak
        .record(&claim, Some(Fault::Limited(900_000)), 0)
        .unwrap();
    store
        .complete_inventory_pull(
            claim,
            due,
            Some((connectrpc::ErrorCode::ResourceExhausted, limited)),
        )
        .await
        .unwrap();
    due += 900_000;
    // A credential notification after settlement must also respect the hold,
    // including when no in-memory retry state survived a restart.
    let fixture = TestStore::open_in(fixture.close().await).await;
    let store = &fixture.store;
    let before = store.clone().with_clock(Arc::new(move || due - 1));
    assert!(
        !before
            .wake_account_inventory(&account.to_string())
            .await
            .unwrap()
    );
    drop(before);
    let receipt = store.inventory_rule(account, collection).await.unwrap();
    assert_eq!(receipt.last_pull.as_deref(), Some("rate_limited"));
    assert_eq!(receipt.next_pull_at_ms, Some(due));
    assert!(store.claim_inventory_pull(due - 1).await.unwrap().is_none());
    let claim = store.claim_inventory_pull(due).await.unwrap().unwrap();
    streak.record(&claim, None, 0);
    store
        .complete_inventory_pull(claim, due, None)
        .await
        .unwrap();
    let receipt = store.inventory_rule(account, collection).await.unwrap();
    assert_eq!(receipt.next_pull_at_ms, Some(due + 3_600_000));
    assert_eq!(receipt.last_pull.as_deref(), Some("ok"));
    let after = store.clone().with_clock(Arc::new(move || due + 1));
    assert!(
        after
            .wake_account_inventory(&account.to_string())
            .await
            .unwrap()
    );
    drop(after);
    assert_eq!(
        store
            .inventory_rule(account, collection)
            .await
            .unwrap()
            .next_pull_at_ms,
        Some(due + 1)
    );
    fixture.close().await;
}

#[tokio::test]
async fn schedule_retry_provider_hold_survives_backfill_resume_and_early_admission() {
    use crate::store::entities::subscription_runtime as states;
    use sea_orm::{ActiveModelTrait, IntoActiveModel};
    let host = TestHost::open().await;
    let draft = base_draft("fixture-peer", CAPABLE_PROVIDER, "creator/limited", None);
    let entry = host
        .management
        .ensure_subscription(EnsureSubscriptionRequest {
            command_id: id(),
            workspace_id: SPACE.into(),
            draft_json: serde_json::to_vec(&draft).unwrap(),
            ..Default::default()
        })
        .await
        .unwrap();
    let key = entry.key.into_option().unwrap();
    let store = &host.management.store;
    let item = store
        .library(SPACE)
        .unwrap()
        .catalog()
        .subscription(key.item_id.clone())
        .await
        .unwrap();
    let now = entry.runtime.next_check_at_ms.unwrap();
    let run = store
        .admit_subscription(SPACE, &item, "v1", None, None, now)
        .await
        .unwrap()
        .unwrap();
    let mut outcome = empty_outcome("failed", Some(connectrpc::ErrorCode::Unavailable), None);
    outcome.diagnostic_label = Some("fixture.http_429/retry_after_900".into());
    store
        .finish_subscription(Some(&item), &run, outcome, now)
        .await
        .unwrap();
    let deadline = now + 900_000;
    let backfill = id();
    let queued = host
        .management
        .put_subscription_backfill(PutSubscriptionBackfillRequest {
            key: Some(key.clone()).into(),
            window_id: backfill.clone(),
            after: b"lo".to_vec(),
            through: b"hi".to_vec(),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(queued.runtime.next_check_at_ms, Some(deadline));
    let toggle = |enabled| SetSubscriptionEnabledRequest {
        command_id: id(),
        key: Some(key.clone()).into(),
        enabled,
        ..Default::default()
    };
    let paused = host
        .management
        .set_subscription_enabled(toggle(false))
        .await
        .unwrap();
    assert_eq!(paused.runtime.next_check_at_ms, None);
    let host = TestHost::open_in(host.close().await).await;
    let resumed = host
        .management
        .set_subscription_enabled(toggle(true))
        .await
        .unwrap();
    assert_eq!(resumed.runtime.next_check_at_ms, Some(deadline));
    let store = &host.management.store;
    let item = store
        .library(SPACE)
        .unwrap()
        .catalog()
        .subscription(key.item_id.clone())
        .await
        .unwrap();
    // Simulate a scheduler wake writing an early due time. Neither admission
    // path may trust the mutable timestamp alone.
    let mut runtime = states::Entity::find_by_id(&key.item_id)
        .one(&store.connection)
        .await
        .unwrap()
        .unwrap()
        .into_active_model();
    runtime.next_check_at_ms = Set(Some(now));
    runtime.update(&store.connection).await.unwrap();
    let manual = RunSubscriptionNowRequest {
        command_id: id(),
        key: Some(key.clone()).into(),
        expected_revision: resumed.revision,
        ..Default::default()
    };
    let before = store.clone().with_clock(Arc::new(move || deadline - 1));
    assert_eq!(
        before
            .manual_attempt(&manual, &item, "v1", false)
            .await
            .unwrap()
            .status,
        "deferred"
    );
    assert!(
        !store
            .existing_manual(&manual)
            .await
            .unwrap()
            .unwrap()
            .pending
    );
    drop(before);
    assert!(
        store
            .admit_subscription(SPACE, &item, "v1", None, None, deadline - 1)
            .await
            .unwrap()
            .is_none()
    );
    let restored = host.management.get_subscription(key.clone()).await.unwrap();
    assert_eq!(restored.runtime.next_check_at_ms, Some(deadline));
    assert!(restored.runtime.active_command_id.is_none());
    let admitted = store
        .admit_subscription(SPACE, &item, "v1", None, None, deadline)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(admitted.window_id, Some(backfill));
    host.close().await;
}

#[tokio::test]
async fn schedule_retry_subscription_uses_history_and_the_persisted_diagnostic() {
    use connectrpc::ErrorCode;
    let mut host = TestHost::open().await;
    host.attach_stub(CAPABLE_PROVIDER, "v1", None).await;
    let store = &host.management.store;
    let mut draft = base_draft("fixture-peer", CAPABLE_PROVIDER, "creator/retry", None);
    draft.config.interval_secs = 14_400;
    let entry = host
        .management
        .ensure_subscription(EnsureSubscriptionRequest {
            command_id: id(),
            workspace_id: SPACE.into(),
            draft_json: serde_json::to_vec(&draft).unwrap(),
            ..Default::default()
        })
        .await
        .unwrap();
    let key = entry.key.into_option().unwrap();
    let item = store
        .library(SPACE)
        .unwrap()
        .catalog()
        .subscription(key.item_id.clone())
        .await
        .unwrap();
    let mut due = entry.runtime.next_check_at_ms.unwrap();
    let manual = RunSubscriptionNowRequest {
        command_id: id(),
        key: Some(key.clone()).into(),
        expected_revision: item.revision,
        ..Default::default()
    };
    for (label, min, max) in [
        (None, 2000, 3000),
        (None, 4000, 6000),
        (Some("fixture.http_429/retry_after_900"), 900_000, 900_000),
        (None, 2000, 3000),
        (
            Some("fixture.budget/used_99/limit_10"),
            14_400_000,
            14_400_000,
        ),
    ] {
        assert!(
            store
                .admit_subscription(SPACE, &item, "v1", None, None, due - 1)
                .await
                .unwrap()
                .is_none()
        );
        let run = store
            .admit_subscription(SPACE, &item, "v1", None, None, due)
            .await
            .unwrap()
            .unwrap();
        store
            .set_job_diagnostic(&run.command_id, label)
            .await
            .unwrap();
        store
            .finish_subscription(
                Some(&item),
                &run,
                empty_outcome("failed", Some(ErrorCode::Unavailable), None),
                due,
            )
            .await
            .unwrap();
        let runtime = host
            .management
            .get_subscription(key.clone())
            .await
            .unwrap()
            .runtime;
        let next = runtime.next_check_at_ms.unwrap();
        assert!((min..=max).contains(&(next - due)));
        assert!(runtime.checkpoint.is_empty() && runtime.active_command_id.is_none());
        if min < 14_400_000 {
            let manual = RunSubscriptionNowRequest {
                command_id: id(),
                ..manual.clone()
            };
            assert_eq!(
                store
                    .manual_attempt(&manual, &item, "v1", false)
                    .await
                    .unwrap()
                    .status,
                "deferred"
            );
            assert!(
                !store
                    .existing_manual(&manual)
                    .await
                    .unwrap()
                    .unwrap()
                    .pending
            );
        }
        due = next;
    }
    // A fresh command can verify each stable failure before its four-hour
    // interval elapses. The explicit Retry-After on the last one still wins.
    host.management.start_scheduler(SPACE);
    for (code, label, after) in [
        (ErrorCode::ResourceExhausted, "publication/capacity", 0),
        (ErrorCode::DataLoss, "connect/data_loss", 0),
        (
            ErrorCode::ResourceExhausted,
            "connect/resource_exhausted",
            900_000,
        ),
    ] {
        let request = RunSubscriptionNowRequest {
            command_id: id(),
            ..manual.clone()
        };
        let receipt = host.management.run_subscription_now(request).await.unwrap();
        assert!(!receipt.duplicate);
        let run =
            crate::store::entities::subscription_run::Entity::find_by_id(receipt.run_command_id)
                .one(&store.connection)
                .await
                .unwrap()
                .unwrap();
        let mut outcome = empty_outcome("failed", Some(code), None);
        outcome.diagnostic_label = Some(label.to_owned());
        outcome.retry_after_ms = after;
        store
            .finish_subscription(Some(&item), &run, outcome, store.now_ms())
            .await
            .unwrap();
    }
    let result = host
        .management
        .run_subscription_now(RunSubscriptionNowRequest {
            command_id: id(),
            ..manual
        })
        .await
        .unwrap();
    assert_eq!(result.status, "deferred");
    assert_eq!(result.reason, "retry_after");
    assert!(!result.pending);
    host.close().await;
}

async fn manual_retry_fixture(
    host: &TestHost,
) -> (
    trove_core::library::catalog::SubscriptionItem,
    RunSubscriptionNowRequest,
    i64,
) {
    let draft = base_draft("fixture-peer", CAPABLE_PROVIDER, "creator/recheck", None);
    let entry = host
        .management
        .ensure_subscription(EnsureSubscriptionRequest {
            command_id: id(),
            workspace_id: SPACE.into(),
            draft_json: serde_json::to_vec(&draft).unwrap(),
            ..Default::default()
        })
        .await
        .unwrap();
    let key = entry.key.into_option().unwrap();
    let store = &host.management.store;
    let item = store
        .library(SPACE)
        .unwrap()
        .catalog()
        .subscription(key.item_id.clone())
        .await
        .unwrap();
    let manual = RunSubscriptionNowRequest {
        command_id: id(),
        key: Some(key).into(),
        expected_revision: item.revision,
        ..Default::default()
    };
    (item, manual, entry.runtime.next_check_at_ms.unwrap())
}

#[tokio::test]
async fn run_now_scheduler_restores_pending_request_without_a_second_submission() {
    let host = TestHost::open().await;
    let (item, mut request, now) = manual_retry_fixture(&host).await;
    let store = &host.management.store;
    let first = store
        .admit_subscription(SPACE, &item, "v1", None, None, now)
        .await
        .unwrap()
        .unwrap();
    store
        .finish_subscription(
            Some(&item),
            &first,
            empty_outcome("failed", Some(connectrpc::ErrorCode::Unimplemented), None),
            now,
        )
        .await
        .unwrap();
    request.defer = true;
    host.management.start_scheduler(SPACE);
    let waiting = host
        .management
        .run_subscription_now(request.clone())
        .await
        .unwrap();
    assert_eq!(waiting.reason, "provider_missing");
    assert!(waiting.pending && waiting.earliest_at_ms.is_none());
    let mut host = TestHost::open_in(host.close().await).await;
    host.attach_stub(CAPABLE_PROVIDER, "v2", None).await;
    host.management.start_scheduler(SPACE);
    let query = RunSubscriptionNowRequest {
        defer: false,
        query: true,
        ..request.clone()
    };
    let accepted = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let receipt = host
                .management
                .run_subscription_now(query.clone())
                .await
                .unwrap();
            if !receipt.pending {
                break receipt;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(accepted.status, "accepted");
    assert_eq!(
        accepted.deferred_reason.as_deref(),
        Some("provider_missing")
    );
    let replay = host
        .management
        .run_subscription_now(request.clone())
        .await
        .unwrap();
    assert!(replay.duplicate);
    assert_eq!(replay.run_command_id, accepted.run_command_id);
    let runs = host
        .management
        .list_subscription_runs(SubscriptionHistoryRequest {
            key: request.key,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(runs.runs.len(), 2);
    assert_eq!(runs.runs[1].command_id, accepted.run_command_id);
    host.close().await;
}

#[tokio::test]
async fn run_now_wait_survives_restart_and_coalesces_with_the_due_occurrence() {
    let host = TestHost::open().await;
    let (item, mut request, now) = manual_retry_fixture(&host).await;
    request.defer = true;
    let store = &host.management.store;
    let run = store
        .admit_subscription(SPACE, &item, "v1", None, None, now)
        .await
        .unwrap()
        .unwrap();
    let mut failure = empty_outcome("failed", Some(connectrpc::ErrorCode::InvalidArgument), None);
    failure.diagnostic_label = Some("fixture.http_429/retry_after_900".into());
    store
        .finish_subscription(Some(&item), &run, failure, now)
        .await
        .unwrap();
    let deadline = now + 900_000;
    let early = store.clone().with_clock(Arc::new(move || deadline - 1));
    let held = early
        .manual_attempt(&request, &item, "v2", false)
        .await
        .unwrap();
    assert!(held.pending && held.run_command_id.is_empty());
    assert_eq!(held.status, "deferred");
    assert_eq!(held.basis, "provider");
    assert_eq!(held.reason, "rate_limited");
    assert_eq!(held.earliest_at_ms, Some(deadline));
    assert_eq!(held.original_next_check_at_ms, Some(deadline));
    assert_eq!(held.blocking_run_command_id, Some(run.command_id));
    let second = RunSubscriptionNowRequest {
        command_id: id(),
        ..request.clone()
    };
    let other = early
        .manual_attempt(&second, &item, "v2", false)
        .await
        .unwrap();
    assert_eq!(other.pending_command_id.as_ref(), Some(&request.command_id));
    assert!(!other.pending);
    drop(early);
    let host = TestHost::open_in(host.close().await).await;
    let store = &host.management.store;
    let page = store.manual_page(SPACE, "").await.unwrap();
    assert_eq!(page.len(), 1);
    assert_eq!(page[0].1, request);
    let replay = store
        .manual_attempt(&request, &item, "v2", false)
        .await
        .unwrap();
    assert!(replay.duplicate && replay.pending);
    let run = store
        .admit_subscription(SPACE, &item, "v2", None, None, deadline)
        .await
        .unwrap()
        .unwrap();
    let receipt = store
        .manual_attempt(&request, &item, "v2", true)
        .await
        .unwrap();
    assert_eq!(receipt.run_command_id, run.command_id);
    assert_eq!(receipt.status, "reused");
    assert_eq!(receipt.deferred_reason.as_deref(), Some("rate_limited"));
    assert_eq!(receipt.deferred_until_ms, Some(deadline));
    assert!(!receipt.pending);
    assert!(store.manual_page(SPACE, "").await.unwrap().is_empty());
    let cancel = RunSubscriptionNowRequest {
        cancel: true,
        defer: false,
        ..request
    };
    let raced = store
        .manual_check(&cancel, None, None, false)
        .await
        .unwrap();
    assert_eq!(raced.run_command_id, run.command_id);
    assert_eq!(raced.status, "reused");
    host.close().await;
}

#[tokio::test]
async fn run_now_cancel_fences_a_stale_scheduler_page_and_rechecks_revisions() {
    let host = TestHost::open().await;
    let (item, mut request, now) = manual_retry_fixture(&host).await;
    request.defer = true;
    let store = &host.management.store;
    let run = store
        .admit_subscription(SPACE, &item, "v1", None, None, now)
        .await
        .unwrap()
        .unwrap();
    let mut failure = empty_outcome("failed", Some(connectrpc::ErrorCode::InvalidArgument), None);
    failure.retry_after_ms = 600_000;
    store
        .finish_subscription(Some(&item), &run, failure, now)
        .await
        .unwrap();
    let early = store.clone().with_clock(Arc::new(move || now + 1));
    let due = store.clone().with_clock(Arc::new(move || now + 600_000));
    let held = early
        .manual_attempt(&request, &item, "v2", false)
        .await
        .unwrap();
    assert_eq!(held.reason, "retry_after");
    assert_eq!(held.earliest_at_ms, Some(now + 600_000));
    assert_eq!(held.original_next_check_at_ms, Some(now + 3_600_000));
    let cancel = RunSubscriptionNowRequest {
        cancel: true,
        defer: false,
        ..request.clone()
    };
    let cancelled = early
        .manual_check(&cancel, None, None, false)
        .await
        .unwrap();
    assert_eq!(cancelled.status, "cancelled");
    assert!(
        early
            .manual_check(&cancel, None, None, false)
            .await
            .unwrap()
            .duplicate
    );
    let stale = due
        .manual_attempt(&request, &item, "v2", true)
        .await
        .unwrap();
    assert_eq!(stale.status, "cancelled");
    assert!(stale.run_command_id.is_empty());
    request.command_id = id();
    assert!(
        early
            .manual_attempt(&request, &item, "v2", false)
            .await
            .unwrap()
            .pending
    );
    let mut changed = item.clone();
    changed.revision = changed.revision.wrapping_add(1);
    let rejected = due
        .manual_attempt(&request, &changed, "v2", true)
        .await
        .unwrap();
    assert_eq!(rejected.reason, "revision_changed");
    assert!(store.manual_page(SPACE, "").await.unwrap().is_empty());
    request.command_id = id();
    let held = early
        .manual_attempt(&request, &item, "v2", false)
        .await
        .unwrap();
    assert!(held.pending);
    let accepted = due
        .manual_attempt(&request, &item, "v2", true)
        .await
        .unwrap();
    assert_eq!(accepted.status, "accepted");
    assert_eq!(accepted.reason, "artifact_replaced");
    let replay = due
        .manual_attempt(&request, &item, "v2", true)
        .await
        .unwrap();
    assert_eq!(replay.run_command_id, accepted.run_command_id);
    assert!(replay.duplicate && !replay.pending);
    drop((due, early));
    host.close().await;
}

#[tokio::test]
async fn schedule_retry_changed_artifact_preserves_holds_and_requires_valid_binding() {
    use crate::store::entities::binding;
    use connectrpc::ErrorCode;
    use sea_orm::sea_query::Expr;
    let host = TestHost::open().await;
    let (item, mut manual, mut now) = manual_retry_fixture(&host).await;
    let store = &host.management.store;
    for (code, label, after) in [
        (ErrorCode::Unimplemented, Some("fixture.http_429"), 0),
        (ErrorCode::Unimplemented, None, 900_000),
        (ErrorCode::Unavailable, None, 0),
    ] {
        let run = store
            .admit_subscription(SPACE, &item, "v1", None, None, now)
            .await
            .unwrap()
            .unwrap();
        let mut outcome = empty_outcome("failed", Some(code), None);
        outcome.diagnostic_label = label.map(str::to_owned);
        outcome.retry_after_ms = after;
        store
            .finish_subscription(Some(&item), &run, outcome, now)
            .await
            .unwrap();
        let early = store.clone().with_clock(Arc::new(move || now + 1));
        manual.command_id = id();
        assert_eq!(
            early
                .manual_attempt(&manual, &item, "v2", false)
                .await
                .unwrap()
                .status,
            "deferred"
        );
        assert!(
            !store
                .existing_manual(&manual)
                .await
                .unwrap()
                .unwrap()
                .pending
        );
        now = host
            .management
            .get_subscription((*manual.key).clone())
            .await
            .unwrap()
            .runtime
            .next_check_at_ms
            .unwrap();
    }
    let run = store
        .admit_subscription(SPACE, &item, "v1", None, None, now)
        .await
        .unwrap()
        .unwrap();
    let failure = empty_outcome("failed", Some(ErrorCode::Unimplemented), None);
    store
        .finish_subscription(Some(&item), &run, failure, now)
        .await
        .unwrap();
    let early = store.clone().with_clock(Arc::new(move || now + 1));
    let mut other = item.clone();
    other.subscription.external_id.value = "creator/other".into();
    manual.command_id = id();
    assert_eq!(
        early
            .manual_attempt(&manual, &other, "v2", false)
            .await
            .unwrap()
            .status,
        "deferred"
    );
    binding::Entity::update_many()
        .col_expr(binding::Column::Digest, Expr::val("invalid"))
        .filter(binding::Column::CommandId.eq(&run.command_id))
        .exec(&store.connection)
        .await
        .unwrap();
    manual.command_id = id();
    assert_eq!(
        early
            .manual_attempt(&manual, &item, "v2", false)
            .await
            .unwrap()
            .status,
        "deferred"
    );
    binding::Entity::delete_by_id(&run.command_id)
        .exec(&store.connection)
        .await
        .unwrap();
    manual.command_id = id();
    assert_eq!(
        early
            .manual_attempt(&manual, &item, "v2", false)
            .await
            .unwrap()
            .status,
        "deferred"
    );
    assert!(
        !store
            .existing_manual(&manual)
            .await
            .unwrap()
            .unwrap()
            .pending
    );
    drop(early);
    host.close().await;
}

#[tokio::test]
async fn schedule_retry_manual_rechecks_changed_artifact_after_unimplemented() {
    use weft_ingest::jobs::IncrementalDiscovery;
    let host = TestHost::open().await;
    let (item, manual, now) = manual_retry_fixture(&host).await;
    let key = &*manual.key;
    let store = &host.management.store;
    store
        .seed_subscription(
            key,
            &item.subscription.config.filters,
            SeedSubscriptionRuntimeRequest {
                key: manual.key.clone(),
                checkpoint: b"head".to_vec(),
                retry_keys: vec!["pending".into()],
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let run = store
        .admit_subscription(SPACE, &item, "v1", None, None, now)
        .await
        .unwrap()
        .unwrap();
    let failure = empty_outcome("failed", Some(connectrpc::ErrorCode::Unimplemented), None);
    store
        .finish_subscription(Some(&item), &run, failure, now)
        .await
        .unwrap();
    assert_eq!(
        store
            .manual_attempt(&manual, &item, "v1", false)
            .await
            .unwrap()
            .status,
        "deferred"
    );
    assert!(
        !store
            .existing_manual(&manual)
            .await
            .unwrap()
            .unwrap()
            .pending
    );
    assert!(
        store
            .admit_subscription(SPACE, &item, "v2", None, None, now + 3_600_000 - 1)
            .await
            .unwrap()
            .is_none()
    );

    let manual = RunSubscriptionNowRequest {
        command_id: id(),
        ..manual.clone()
    };
    let mut host = TestHost::open_in(host.close().await).await;
    host.attach_stub(CAPABLE_PROVIDER, "v2", None).await;
    host.management.start_scheduler(SPACE);
    let receipt = host
        .management
        .run_subscription_now(manual.clone())
        .await
        .unwrap();
    assert!(!receipt.duplicate);
    let binding = host
        .management
        .store
        .binding(&receipt.run_command_id)
        .await
        .unwrap();
    assert_eq!(binding.request.artifact, "v2");
    assert_eq!(binding.source_id, key.item_id);
    assert_eq!(
        binding.request.incremental,
        Some(IncrementalDiscovery::Checkpoint(b"head".to_vec()))
    );
    let entry = host.management.get_subscription(key.clone()).await.unwrap();
    assert_eq!(entry.revision, item.revision);
    assert_eq!(entry.runtime.checkpoint, b"head");
    assert_eq!(entry.runtime.retry_keys, ["pending"]);
    assert_eq!(entry.runtime.next_check_at_ms, Some(now + 3_600_000));
    let replay = host.management.run_subscription_now(manual).await.unwrap();
    assert!(replay.duplicate);
    assert_eq!(replay.run_command_id, receipt.run_command_id);
    host.close().await;
}

async fn sqlite_tables_and_columns(
    conn: &sea_orm::DatabaseConnection,
) -> BTreeMap<String, Vec<String>> {
    let rows = conn
        .query_all_raw(Statement::from_string(
            sea_orm::DatabaseBackend::Sqlite,
            "SELECT name FROM sqlite_master WHERE type = 'table' AND name LIKE 'trove_management%' ORDER BY name",
        ))
        .await
        .unwrap();
    let mut map = BTreeMap::new();
    for row in rows {
        let name: String = row.try_get("", "name").unwrap();
        let cols = conn
            .query_all_raw(Statement::from_string(
                sea_orm::DatabaseBackend::Sqlite,
                format!("PRAGMA table_info(\"{name}\")"),
            ))
            .await
            .unwrap();
        let col_names = cols
            .into_iter()
            .map(|c| c.try_get::<String>("", "name").unwrap())
            .collect();
        map.insert(name, col_names);
    }
    map
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn schema_v17_zero_ddl_check_offline_and_legacy_v17_db_compatibility() {
    let now = utc_ms("2026-12-15T10:00:00Z");
    let mut host = TestHost::open_with_time(tempfile::tempdir_in("/tmp").unwrap(), Some(now)).await;
    let meta = capable_metadata();
    host.attach_stub(CAPABLE_PROVIDER, "v1", Some(&meta)).await;

    // 1. Verify schema version is strictly 17 and capture baseline table/column set.
    let version_row = host
        .platform
        .connection()
        .query_one_raw(Statement::from_string(
            sea_orm::DatabaseBackend::Sqlite,
            "SELECT schema_version FROM trove_management_metadata WHERE id = 1",
        ))
        .await
        .unwrap()
        .unwrap();
    let schema_version: i64 = version_row.try_get("", "schema_version").unwrap();
    assert_eq!(schema_version, 19);
    let schema_before = sqlite_tables_and_columns(host.platform.connection()).await;
    assert!(schema_before.contains_key("trove_management_record"));

    // 2. Persist all 3 zero-DDL extension record kinds into trove_management_record.
    let node = host.management.store.node_id.clone();
    let account = create_account(&host.management.store, CAPABLE_PROVIDER, "acct-v17").await;
    let entry = host
        .management
        .ensure_subscription(EnsureSubscriptionRequest {
            workspace_id: SPACE.into(),
            command_id: id(),
            draft_json: serde_json::to_vec(&base_draft(
                &node,
                CAPABLE_PROVIDER,
                "creator/10",
                Some(account.account.id.to_string()),
            ))
            .unwrap(),
            ..Default::default()
        })
        .await
        .unwrap();
    let key = entry.key.into_option().unwrap();
    let library = Library::local(host.owner.clone(), SPACE);
    let item = library
        .catalog()
        .subscription(key.item_id.clone())
        .await
        .unwrap();
    let caps = meta
        .subscription_capabilities(item.subscription.kind, &item.subscription.external_id.value);
    let _run = host
        .management
        .store
        .admit_subscription(SPACE, &item, "v1", None, caps, now)
        .await
        .unwrap()
        .unwrap();

    // Persist inventory-auto-cancel reservation (W3-A ready)
    let reservation = InventoryAutoCancelReservation {
        version: 1,
        account_id: account.account.id.to_string(),
        provider_id: CAPABLE_PROVIDER.into(),
        artifact: account.provider.artifact.clone(),
        remote_account_key: "acct-v17".into(),
        target_key: "creator/10".into(),
        plan_key: "monthly".into(),
        billing_cycle_at_ms: utc_ms("2027-01-01T00:00:00Z"),
        credential_revision: 1,
        subscription_item_id: Some(key.item_id.clone()),
        expected_config_fingerprint: Some(item.subscription.security_config_fingerprint().unwrap()),
        cancellation_effect: Some("keep_access_until_expiry".into()),
        reason_id: Some("completed".into()),
        confirm_command_id: None,
        state: AutoCancelState::Scheduled,
        ..Default::default()
    };
    host.management
        .store
        .upsert_inventory_auto_cancel(SPACE, &reservation)
        .await
        .unwrap();
    assert_eq!(
        host.management
            .store
            .read_inventory_auto_cancel(
                SPACE,
                &reservation.provider_id,
                &reservation.account_id,
                &reservation.target_key,
                &reservation.plan_key,
                reservation.billing_cycle_at_ms,
            )
            .await
            .unwrap(),
        Some(reservation.clone())
    );

    // Persist inventory-association-meta via publish_inventory
    let rule = PublicationRule {
        workspace_id: SPACE.into(),
        identity_namespace: format!("{CAPABLE_PROVIDER}:creator"),
        kind: SubscriptionKind::PublicIdentity,
        mode: ReconciliationMode::Conservative,
        enabled: true,
        paid_only: false,
        include_targets: BTreeSet::new(),
        exclude_targets: BTreeSet::new(),
        subscription: base_draft(
            &node,
            CAPABLE_PROVIDER,
            "creator/11",
            Some(account.account.id.to_string()),
        )
        .config,
        pull: None,
        auto_cancel: None,
    };
    host.management
        .store
        .set_inventory_rule(&account, "memberships", 0, rule)
        .await
        .unwrap();
    let batch_id = Uuid::now_v7();
    host.management
        .store
        .begin_inventory(
            batch_id,
            p::digest(&batch_id).unwrap(),
            &account,
            "memberships",
        )
        .await
        .unwrap();
    host.management
        .store
        .stage_inventory_page(
            batch_id,
            &account,
            vec![p::InventoryObservation::Follow {
                target: p::TypedRef {
                    format: p::Format {
                        name: "fixture.creator".into(),
                        version: 1,
                    },
                    key: "creator/11".into(),
                },
                label: "Creator Eleven".into(),
                target_handle: Some("eleven_handle".into()),
            }],
        )
        .await
        .unwrap();
    host.management
        .store
        .seal_inventory(batch_id, true, None)
        .await
        .unwrap();
    host.management
        .store
        .apply_inventory(batch_id, 0)
        .await
        .unwrap();
    host.management
        .store
        .publish_inventory(batch_id, &CancellationToken::new())
        .await
        .unwrap();

    // Verify all 3 extension kinds exist in trove_management_record and DDL is 100% untouched.
    for kind in [
        KIND_SUBSCRIPTION_RUNTIME_EXT,
        KIND_INVENTORY_ASSOCIATION_META,
        KIND_INVENTORY_AUTO_CANCEL,
    ] {
        let count = record_rows::Entity::find()
            .filter(record_rows::Column::Kind.eq(kind))
            .all(host.platform.connection())
            .await
            .unwrap()
            .len();
        assert!(count >= 1, "expected at least 1 row for kind {kind}");
    }
    assert_eq!(
        sqlite_tables_and_columns(host.platform.connection()).await,
        schema_before
    );

    // 3. Simulate a pre-W2-S subscription (no trove:subscription_revision prop, seeded checkpoint,
    // no subscription-runtime-ext row) and reopen the DB without migration!
    let mut legacy_draft = base_draft(&node, CAPABLE_PROVIDER, "creator/legacy-99", None);
    legacy_draft.config.enabled = false;
    let legacy_entry = host
        .management
        .ensure_subscription(EnsureSubscriptionRequest {
            workspace_id: SPACE.into(),
            command_id: id(),
            draft_json: serde_json::to_vec(&legacy_draft).unwrap(),
            ..Default::default()
        })
        .await
        .unwrap();
    let legacy_key = legacy_entry.key.into_option().unwrap();
    host.management
        .seed_subscription_runtime(SeedSubscriptionRuntimeRequest {
            key: Some(legacy_key.clone()).into(),
            checkpoint: b"cp-old".to_vec(),
            ..Default::default()
        })
        .await
        .unwrap();
    host.management
        .set_subscription_enabled(SetSubscriptionEnabledRequest {
            command_id: id(),
            key: Some(legacy_key.clone()).into(),
            enabled: true,
            ..Default::default()
        })
        .await
        .unwrap();
    library
        .apply(
            "simulate-pre-w2s".into(),
            None,
            vec![ItemMutation::SetProperty {
                item: ItemRef::Id(legacy_key.item_id.clone()),
                key: SUBSCRIPTION_REVISION_PROPERTY.into(),
                value: None,
            }],
        )
        .await
        .unwrap();
    record_rows::Entity::delete_many()
        .filter(record_rows::Column::Kind.eq(KIND_SUBSCRIPTION_RUNTIME_EXT))
        .filter(record_rows::Column::RemoteKey.eq(legacy_key.item_id.clone()))
        .exec(host.platform.connection())
        .await
        .unwrap();

    // Check offline BEFORE reopening
    let url = host.url.clone();
    let root = host.close().await;
    let offline_store = Store::open(&url).await.unwrap();
    ManagementStore::check_offline(offline_store.connection())
        .await
        .unwrap();
    offline_store.close().await.unwrap();

    // Reopen cleanly without migration and verify pre-W2-S subscription resumes from checkpoint at revision 1.
    let resumed_at = utc_ms("2027-02-10T00:00:00Z");
    let reopened = TestHost::open_with_time(root, Some(resumed_at)).await;
    let fetched = reopened
        .management
        .get_subscription(legacy_key.clone())
        .await
        .unwrap();
    assert_eq!(subscription_revision_counter(fetched.revision), 1);
    let reopened_lib = Library::local(reopened.owner.clone(), SPACE);
    let legacy_item = reopened_lib
        .catalog()
        .subscription(legacy_key.item_id.clone())
        .await
        .unwrap();
    let legacy_run = reopened
        .management
        .store
        .admit_subscription(SPACE, &legacy_item, "v1", None, caps, resumed_at)
        .await
        .unwrap()
        .unwrap();
    let legacy_ctx = run_start_context(&legacy_run);
    assert!(
        legacy_ctx.get(SUBSCRIPTION_RUN_CONTEXT_KEY).is_none(),
        "checkpoint resume on pre-W2-S subscription must not inject initial_after/head_only"
    );

    // 4. Tamper a subscription-runtime-ext row and verify check_offline rejects it!
    let ext_row = record_rows::Entity::find()
        .filter(record_rows::Column::Kind.eq(KIND_SUBSCRIPTION_RUNTIME_EXT))
        .one(reopened.platform.connection())
        .await
        .unwrap()
        .unwrap();
    let mut bad = sea_orm::IntoActiveModel::into_active_model(ext_row);
    bad.payload = Set(serde_json::to_vec(&serde_json::json!({
        "version": 1,
        "subscription_item_id": key.item_id,
        "workspace_id": SPACE,
        "provider_id": CAPABLE_PROVIDER,
        "initial_window_frozen": true,
        "initial_after": "2026-12-01T00:00:00Z",
        "head_only": true
    }))
    .unwrap());
    sea_orm::ActiveModelTrait::update(bad, reopened.platform.connection())
        .await
        .unwrap();
    let _root = reopened.close().await;
    let tampered = Store::open(&url).await.unwrap();
    assert!(matches!(
        ManagementStore::check_offline(tampered.connection()).await,
        Err(Error::Schema)
    ));
    tampered.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn subscription_run_namespace_isolation_and_credential_keys_have_zero_collision() {
    let mut host = TestHost::open().await;
    host.attach_stub(CAPABLE_PROVIDER, "v1", Some(&capable_metadata()))
        .await;

    // 1. All standard browser-credential top-level keys must never collide with subscription_run.
    let standard_credential_keys = [
        "version",
        "credentials",
        "cookie",
        "user_agent",
        "site",
        "api_origin",
        "api_base",
        "auth_base",
        "rule_source",
        "rules",
        "browser",
        "secret",
    ];
    for key in standard_credential_keys {
        assert_ne!(key, SUBSCRIPTION_RUN_CONTEXT_KEY);
    }

    // 2. put_credential must reject top-level "subscription_run".
    let acct_id = id();
    host.management
        .store
        .mutate(Mutation {
            command_id: id(),
            record: Some(Record {
                value: Some(record::Value::Account(
                    Account {
                        id: acct_id.clone(),
                        provider: CAPABLE_PROVIDER.into(),
                        remote_id: "ns-acct".into(),
                        label: "NS Account".into(),
                        enabled: true,
                        ..Default::default()
                    }
                    .into(),
                )),
                ..Default::default()
            })
            .into(),
            ..Default::default()
        })
        .await
        .unwrap();
    let bad_cred = br#"{"cookie":"a=1","subscription_run":{"head_only":true}}"#.to_vec();
    assert!(matches!(
        host.management
            .store
            .put_credential(&acct_id, 0, bad_cred, &id())
            .await,
        Err(Error::Invalid(_))
    ));

    let injected = br#"{"cookie":"a=1","retry_scan":"YWJj"}"#.to_vec();
    assert!(matches!(
        host.management
            .store
            .put_credential(&acct_id, 0, injected, &id())
            .await,
        Err(Error::Invalid(_))
    ));

    // Storing a valid credential with all standard keys succeeds.
    let mut all_cred = serde_json::Map::new();
    for key in standard_credential_keys {
        all_cred.insert(key.into(), serde_json::json!("fixture-val"));
    }
    let cred_bytes = serde_json::to_vec(&all_cred).unwrap();
    host.management
        .store
        .put_credential(&acct_id, 0, cred_bytes, &id())
        .await
        .unwrap();

    // 3. Non-subscription StartJob must reject top-level "subscription_run" in context_json.
    let source_id = id();
    host.management
        .store
        .mutate(Mutation {
            command_id: id(),
            record: Some(Record {
                value: Some(record::Value::Source(
                    Source {
                        id: source_id.clone(),
                        workspace_id: SPACE.into(),
                        provider: CAPABLE_PROVIDER.into(),
                        execution_node_id: host.management.store.node_id.clone(),
                        remote_id: "creator/1".into(),
                        label: "One".into(),
                        entry_name: "one".into(),
                        enabled: true,
                        ..Default::default()
                    }
                    .into(),
                )),
                ..Default::default()
            })
            .into(),
            ..Default::default()
        })
        .await
        .unwrap();
    let cmd = id();
    host.management
        .submit(Submit {
            command_id: cmd.clone(),
            source_id,
            artifact: "v1".into(),
            max_file_bytes: 1024 * 1024,
            ..Default::default()
        })
        .await
        .unwrap();
    let bad_start = Start {
        command_id: cmd,
        account_id: Some(acct_id.clone()),
        route: Some(RouteChoice {
            selection: Some(route_choice::Selection::Direct(true)),
            ..Default::default()
        })
        .into(),
        context_json: br#"{"subscription_run":{"initial_after":"2026-12-01T00:00:00Z"}}"#.to_vec(),
        ..Default::default()
    };
    assert!(matches!(
        host.management.start(bad_start).await,
        Err(Error::Invalid(_))
    ));

    // 4. Subscription execution merges credential keys + subscription_run + route cleanly without collision!
    let prep = crate::runtime::execution::context::Preparation::new(
        host.management.store.clone(),
        Some(host._routes.clone()),
        CAPABLE_PROVIDER.into(),
        Start {
            command_id: id(),
            account_id: Some(acct_id.clone()),
            route: Some(RouteChoice {
                selection: Some(route_choice::Selection::Direct(true)),
                ..Default::default()
            })
            .into(),
            context_json: br#"{"filters":{"video_quality":"best"},"subscription_run":{"initial_after":"2026-12-01T00:00:00Z"}}"#.to_vec(),
            ..Default::default()
        },
        Some(crate::runtime::execution::context::SubscriptionExecution::Pull),
        false,
    );
    let attempt = Attempt::new(id(), 1).unwrap();
    let merged = prep
        .prepare(&attempt, &CancellationToken::new())
        .await
        .unwrap();
    let parsed: serde_json::Value = serde_json::from_slice(&merged).unwrap();
    for key in standard_credential_keys {
        assert_eq!(parsed[key], serde_json::json!("fixture-val"));
    }
    assert_eq!(
        parsed[SUBSCRIPTION_RUN_CONTEXT_KEY]["initial_after"],
        serde_json::json!("2026-12-01T00:00:00Z")
    );
    assert_eq!(
        parsed["filters"]["video_quality"],
        serde_json::json!("best")
    );
    assert!(parsed.get("route").is_some());
    assert!(parsed.get("initial_after").is_none());
    assert!(parsed.get("head_only").is_none());
    prep.release().await.unwrap();

    host.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn initial_window_five_modes_utc_freezing_cross_month_retry_and_backfill_isolation() {
    let fixed = utc_ms("2026-12-01T00:00:00Z");
    let mut host =
        TestHost::open_with_time(tempfile::tempdir_in("/tmp").unwrap(), Some(fixed)).await;
    let meta = capable_metadata();
    host.attach_stub(CAPABLE_PROVIDER, "v1", Some(&meta)).await;
    let node = host.management.store.node_id.clone();

    // 1. Default initial_window = CurrentMonth applied on new subscription (including when video_quality is set).
    let mut default_draft = base_draft(&node, CAPABLE_PROVIDER, "creator/default", None);
    default_draft.config.filters.video_quality = Some(SubscriptionVideoQuality::Best);
    let default_entry = host
        .management
        .ensure_subscription(EnsureSubscriptionRequest {
            workspace_id: SPACE.into(),
            command_id: id(),
            draft_json: serde_json::to_vec(&default_draft).unwrap(),
            ..Default::default()
        })
        .await
        .unwrap();
    let saved_default: SubscriptionDraft =
        serde_json::from_slice(&default_entry.draft_json).unwrap();
    assert_eq!(
        saved_default.config.initial_window,
        Some(SubscriptionInitialWindow::CurrentMonth)
    );
    let default_key = default_entry.key.into_option().unwrap();
    let library = Library::local(host.owner.clone(), SPACE);
    let default_item = library
        .catalog()
        .subscription(default_key.item_id.clone())
        .await
        .unwrap();
    let caps = meta.subscription_capabilities(SubscriptionKind::PublicIdentity, "creator/default");

    // Admit on 2026-12-31T23:59:59.999Z -> freezes 2026-12-01T00:00:00Z!
    let run_dec = host
        .management
        .store
        .admit_subscription(
            SPACE,
            &default_item,
            "v1",
            None,
            caps,
            utc_ms("2026-12-31T23:59:59.999Z"),
        )
        .await
        .unwrap()
        .unwrap();
    let ctx_dec = run_start_context(&run_dec);
    assert_eq!(
        ctx_dec[SUBSCRIPTION_RUN_CONTEXT_KEY],
        serde_json::json!({ "initial_after": "2026-12-01T00:00:00Z" })
    );
    assert_eq!(
        ctx_dec["filters"]["video_quality"],
        serde_json::json!("best")
    );

    // Fail the run before checkpoint, reopen DB in NEXT month (2027-01-15), and retry!
    host.management
        .store
        .finish_subscription(
            Some(&default_item),
            &run_dec,
            empty_outcome("failed", Some(connectrpc::ErrorCode::Unavailable), None),
            utc_ms("2027-01-01T00:00:01Z"),
        )
        .await
        .unwrap();

    let root = host.close().await;
    let mut host = TestHost::open_with_time(root, Some(fixed)).await;
    let library = Library::local(host.owner.clone(), SPACE);
    let default_item = library
        .catalog()
        .subscription(default_key.item_id.clone())
        .await
        .unwrap();
    let run_jan_retry = host
        .management
        .store
        .admit_subscription(
            SPACE,
            &default_item,
            "v1",
            None,
            caps,
            utc_ms("2027-01-15T12:00:00Z"),
        )
        .await
        .unwrap()
        .unwrap();
    let ctx_jan_retry = run_start_context(&run_jan_retry);
    assert_eq!(
        ctx_jan_retry[SUBSCRIPTION_RUN_CONTEXT_KEY],
        serde_json::json!({ "initial_after": "2026-12-01T00:00:00Z" }),
        "cross-month retry after restart MUST reuse frozen initial_after"
    );

    // Complete initial run and commit checkpoint -> next run is Checkpoint and omits initial_after!
    host.management
        .store
        .finish_subscription(
            Some(&default_item),
            &run_jan_retry,
            empty_outcome("completed", None, Some(b"cp-head-1".to_vec())),
            utc_ms("2027-01-15T12:01:00Z"),
        )
        .await
        .unwrap();

    // Schedule a backfill window -> omits initial_after/head_only and NEVER advances head checkpoint!
    let backfill_id = id();
    host.management
        .put_subscription_backfill(PutSubscriptionBackfillRequest {
            key: Some(default_key.clone()).into(),
            window_id: backfill_id.clone(),
            after: b"old-lo".to_vec(),
            through: b"old-hi".to_vec(),
            ..Default::default()
        })
        .await
        .unwrap();
    let backfill_run = host
        .management
        .store
        .admit_subscription(
            SPACE,
            &default_item,
            "v1",
            None,
            caps,
            utc_ms("2027-01-15T12:02:00Z"),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        backfill_run.window_id.as_deref(),
        Some(backfill_id.as_str())
    );
    assert!(
        run_start_context(&backfill_run)
            .get(SUBSCRIPTION_RUN_CONTEXT_KEY)
            .is_none()
    );
    host.management
        .store
        .finish_subscription(
            Some(&default_item),
            &backfill_run,
            empty_outcome(
                "completed",
                None,
                Some(b"backfill-must-not-replace-head".to_vec()),
            ),
            utc_ms("2027-01-15T12:03:00Z"),
        )
        .await
        .unwrap();
    let after_backfill = host
        .management
        .get_subscription(default_key.clone())
        .await
        .unwrap();
    let rt = after_backfill.runtime.into_option().unwrap();
    assert_eq!(rt.checkpoint, b"cp-head-1");
    assert!(rt.backfills.iter().all(|w| w.completed));

    // Next normal run resumes from checkpoint without initial_after/head_only
    let next_cp_run = host
        .management
        .store
        .admit_subscription(
            SPACE,
            &default_item,
            "v1",
            None,
            caps,
            utc_ms("2027-01-15T14:00:00Z"),
        )
        .await
        .unwrap()
        .unwrap();
    assert!(next_cp_run.window_id.is_none());
    assert!(
        run_start_context(&next_cp_run)
            .get(SUBSCRIPTION_RUN_CONTEXT_KEY)
            .is_none()
    );

    // 2. Test remaining 4 explicit modes + Jan 1 UTC boundary
    host.attach_stub(CAPABLE_PROVIDER, "v1", Some(&meta)).await;
    let cases = [
        (
            "creator/m-jan",
            SubscriptionInitialWindow::CurrentMonth,
            utc_ms("2027-01-01T00:00:00.000Z"),
            Some(serde_json::json!({ "initial_after": "2027-01-01T00:00:00Z" })),
        ),
        (
            "creator/y-dec",
            SubscriptionInitialWindow::CurrentYear,
            utc_ms("2026-12-31T23:59:59.999Z"),
            Some(serde_json::json!({ "initial_after": "2026-01-01T00:00:00Z" })),
        ),
        (
            "creator/since",
            SubscriptionInitialWindow::Since("2026-05-01T08:00:00+08:00".into()),
            utc_ms("2026-12-15T00:00:00Z"),
            Some(serde_json::json!({ "initial_after": "2026-05-01T00:00:00Z" })),
        ),
        (
            "creator/head",
            SubscriptionInitialWindow::HeadOnly,
            utc_ms("2026-12-15T00:00:00Z"),
            Some(serde_json::json!({ "head_only": true })),
        ),
        (
            "creator/all",
            SubscriptionInitialWindow::All,
            utc_ms("2026-12-15T00:00:00Z"),
            None,
        ),
    ];
    for (target, window, now_ms, expected_run_ctx) in cases {
        let mut draft = base_draft(&node, CAPABLE_PROVIDER, target, None);
        draft.config.initial_window = Some(window);
        let entry = host
            .management
            .ensure_subscription(EnsureSubscriptionRequest {
                workspace_id: SPACE.into(),
                command_id: id(),
                draft_json: serde_json::to_vec(&draft).unwrap(),
                ..Default::default()
            })
            .await
            .unwrap();
        let item = library
            .catalog()
            .subscription(entry.key.into_option().unwrap().item_id)
            .await
            .unwrap();
        let run = host
            .management
            .store
            .admit_subscription(SPACE, &item, "v1", None, caps, now_ms)
            .await
            .unwrap()
            .unwrap();
        let ctx = run_start_context(&run);
        assert_eq!(
            ctx.get(SUBSCRIPTION_RUN_CONTEXT_KEY).cloned(),
            expected_run_ctx,
            "mismatch for target {target}"
        );
    }

    host.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn undeclared_plugin_omits_new_fields_and_rejects_explicit_options() {
    #[derive(Debug, Deserialize)]
    #[serde(deny_unknown_fields)]
    struct StrictLegacyContext {
        #[serde(default)]
        filters: Option<StrictLegacyFilters>,
        #[serde(default)]
        skip_keys: Vec<String>,
        #[serde(default)]
        retry_keys: Vec<String>,
    }

    #[derive(Debug, Deserialize)]
    #[serde(deny_unknown_fields)]
    struct StrictLegacyFilters {
        #[serde(default)]
        include_tags: Vec<String>,
    }

    let fixed = utc_ms("2026-12-15T00:00:00Z");
    let mut host =
        TestHost::open_with_time(tempfile::tempdir_in("/tmp").unwrap(), Some(fixed)).await;
    host.attach_stub(LEGACY_PROVIDER, "v1", None).await;
    host.attach_stub(CAPABLE_PROVIDER, "v1", Some(&capable_metadata()))
        .await;
    let node = host.management.store.node_id.clone();

    // 1. Undeclared plugin accepts default draft (initial_window: None, video_quality: None)
    //    and leaves initial_window == None + omits subscription_run & video_quality from context_json.
    let mut legacy = base_draft(&node, LEGACY_PROVIDER, "creator/strict", None);
    legacy.config.filters.include_tags = vec!["art".into()];
    let entry = host
        .management
        .ensure_subscription(EnsureSubscriptionRequest {
            workspace_id: SPACE.into(),
            command_id: id(),
            draft_json: serde_json::to_vec(&legacy).unwrap(),
            ..Default::default()
        })
        .await
        .unwrap();
    let stored: SubscriptionDraft = serde_json::from_slice(&entry.draft_json).unwrap();
    assert!(stored.config.initial_window.is_none());
    let key = entry.key.into_option().unwrap();
    let library = Library::local(host.owner.clone(), SPACE);
    let item = library
        .catalog()
        .subscription(key.item_id.clone())
        .await
        .unwrap();
    let run = host
        .management
        .store
        .admit_subscription(SPACE, &item, "v1", None, None, fixed)
        .await
        .unwrap()
        .unwrap();
    let start: Start = serde_json::from_slice(&run.start_selectors).unwrap();
    let strict: StrictLegacyContext = serde_json::from_slice(&start.context_json)
        .expect("legacy strict #[serde(deny_unknown_fields)] context must deserialize cleanly");
    assert_eq!(strict.filters.unwrap().include_tags, vec!["art"]);
    assert!(strict.skip_keys.is_empty() && strict.retry_keys.is_empty());

    // 2. Explicit initial_window or video_quality rejected on undeclared plugin (create & update)
    let mut with_window = base_draft(&node, LEGACY_PROVIDER, "creator/w", None);
    with_window.config.initial_window = Some(SubscriptionInitialWindow::CurrentMonth);
    assert!(matches!(
        host.management
            .ensure_subscription(EnsureSubscriptionRequest {
                workspace_id: SPACE.into(),
                command_id: id(),
                draft_json: serde_json::to_vec(&with_window).unwrap(),
                ..Default::default()
            })
            .await,
        Err(Error::Catalog(_) | Error::Invalid(_))
    ));

    let mut with_quality = base_draft(&node, LEGACY_PROVIDER, "creator/q", None);
    with_quality.config.filters.video_quality = Some(SubscriptionVideoQuality::Best);
    assert!(matches!(
        host.management
            .ensure_subscription(EnsureSubscriptionRequest {
                workspace_id: SPACE.into(),
                command_id: id(),
                draft_json: serde_json::to_vec(&with_quality).unwrap(),
                ..Default::default()
            })
            .await,
        Err(Error::Catalog(_) | Error::Invalid(_))
    ));

    let mut bad_update = stored.config.clone();
    bad_update.initial_window = Some(SubscriptionInitialWindow::HeadOnly);
    assert!(matches!(
        host.management
            .update_subscription(UpdateSubscriptionRequest {
                command_id: id(),
                key: Some(key.clone()).into(),
                config_json: serde_json::to_vec(&bad_update).unwrap(),
                expected_revision: entry.revision,
                ..Default::default()
            })
            .await,
        Err(Error::Invalid(_))
    ));

    let mut bad_quality_update = stored.config.clone();
    bad_quality_update.filters.video_quality = Some(SubscriptionVideoQuality::Best);
    assert!(matches!(
        host.management
            .update_subscription(UpdateSubscriptionRequest {
                command_id: id(),
                key: Some(key).into(),
                config_json: serde_json::to_vec(&bad_quality_update).unwrap(),
                expected_revision: entry.revision,
                ..Default::default()
            })
            .await,
        Err(Error::Invalid(_))
    ));

    // 3. Target-prefix mismatch on capable plugin ("board/1" != "creator/") rejects explicit options
    //    and does not apply default initial_window.
    let mut non_matching = base_draft(&node, CAPABLE_PROVIDER, "board/1", None);
    let non_matching_entry = host
        .management
        .ensure_subscription(EnsureSubscriptionRequest {
            workspace_id: SPACE.into(),
            command_id: id(),
            draft_json: serde_json::to_vec(&non_matching).unwrap(),
            ..Default::default()
        })
        .await
        .unwrap();
    let non_matching_draft: SubscriptionDraft =
        serde_json::from_slice(&non_matching_entry.draft_json).unwrap();
    assert!(non_matching_draft.config.initial_window.is_none());

    non_matching.external_id.value = "board/2".into();
    non_matching.config.initial_window = Some(SubscriptionInitialWindow::CurrentMonth);
    assert!(matches!(
        host.management
            .ensure_subscription(EnsureSubscriptionRequest {
                workspace_id: SPACE.into(),
                command_id: id(),
                draft_json: serde_json::to_vec(&non_matching).unwrap(),
                ..Default::default()
            })
            .await,
        Err(Error::Catalog(_) | Error::Invalid(_))
    ));

    host.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn inventory_display_name_author_username_ownership_and_cross_account_conflict_isolation() {
    let mut host = TestHost::open().await;
    let meta = capable_metadata();
    host.attach_stub(CAPABLE_PROVIDER, "v1", Some(&meta)).await;
    let node = host.management.store.node_id.clone();

    let alice = create_account(&host.management.store, CAPABLE_PROVIDER, "alice-remote").await;
    let bob = create_account(&host.management.store, CAPABLE_PROVIDER, "bob-remote").await;

    let make_membership = |target: &str, display_name: Option<&str>, handle: Option<&str>| {
        p::InventoryObservation::Membership {
            membership: p::Membership {
                key: p::MembershipKey {
                    target: p::TypedRef {
                        format: p::Format {
                            name: "fixture.creator".into(),
                            version: 1,
                        },
                        key: target.into(),
                    },
                    plan: p::TypedRef {
                        format: p::Format {
                            name: "fixture.plan".into(),
                            version: 1,
                        },
                        key: "vip".into(),
                    },
                },
                label: "VIP Plan".into(),
                target_display_name: display_name.map(str::to_owned),
                target_handle: handle.map(str::to_owned),
                paid: Some(true),
                renews: Some(true),
                renews_at_ms: Some(utc_ms("2027-02-01T00:00:00Z")),
                expires_at_ms: None,
                expires_at_is_charge_time: false,
                state: p::MembershipState::Active,
            },
        }
    };

    // 1. Alice configures rule and publishes creator/101 (display name + handle) and creator/102 (handle only).
    let mut alice_cfg = base_draft(
        &node,
        CAPABLE_PROVIDER,
        "creator/101",
        Some(alice.account.id.to_string()),
    )
    .config;
    alice_cfg.interval_secs = 1800;
    alice_cfg.initial_window = Some(SubscriptionInitialWindow::CurrentMonth);
    host.management
        .store
        .set_inventory_rule(
            &alice,
            "memberships",
            0,
            PublicationRule {
                workspace_id: SPACE.into(),
                identity_namespace: format!("{CAPABLE_PROVIDER}:creator"),
                kind: SubscriptionKind::PublicIdentity,
                mode: ReconciliationMode::Conservative,
                enabled: true,
                paid_only: false,
                include_targets: BTreeSet::new(),
                exclude_targets: BTreeSet::new(),
                subscription: alice_cfg.clone(),
                pull: None,
                auto_cancel: None,
            },
        )
        .await
        .unwrap();
    let batch_a = Uuid::now_v7();
    host.management
        .store
        .begin_inventory(batch_a, p::digest(&batch_a).unwrap(), &alice, "memberships")
        .await
        .unwrap();
    host.management
        .store
        .stage_inventory_page(
            batch_a,
            &alice,
            vec![
                make_membership("creator/101", Some("Studio Aurora"), Some("aurora_art")),
                make_membership("creator/102", None, Some("only_handle_name")),
            ],
        )
        .await
        .unwrap();
    host.management
        .store
        .seal_inventory(batch_a, true, None)
        .await
        .unwrap();
    host.management
        .store
        .apply_inventory_with_metadata(batch_a, 0, Some(&meta))
        .await
        .unwrap();
    host.management
        .store
        .publish_inventory(batch_a, &CancellationToken::new())
        .await
        .unwrap();

    // Verify display_name & handle survive DB reopen in trove_management_inventory_attribute!
    let root = host.close().await;
    let host = TestHost::open_in(root).await;
    let listed_a = host
        .management
        .store
        .list_inventory(alice.account.id, "memberships", None, 10)
        .await
        .unwrap();
    assert_eq!(listed_a.rows.len(), 2);
    let row101 = listed_a
        .rows
        .iter()
        .find(|row| row.value.target().key == "creator/101")
        .unwrap();
    let row102 = listed_a
        .rows
        .iter()
        .find(|row| row.value.target().key == "creator/102")
        .unwrap();
    assert_eq!(row101.value.display_name(), Some("Studio Aurora"));
    assert_eq!(row101.value.target_handle(), Some("aurora_art"));
    assert_eq!(row102.value.target_handle(), Some("only_handle_name"));

    // Verify Catalog titles and InventoryAssociationMeta ownership for Alice
    let alice_meta = host
        .management
        .store
        .list_inventory_association_meta(&alice.account.id.to_string(), Some("memberships"))
        .await
        .unwrap();
    assert_eq!(alice_meta.len(), 2);
    let m101 = alice_meta
        .iter()
        .find(|m| m.target_key == "creator/101")
        .unwrap();
    assert_eq!(m101.ownership, InventoryAssociationOwnership::RuleCreated);
    assert!(!m101.conflict);
    assert_eq!(
        subscription_revision_counter(m101.created_config_revision),
        1
    );
    assert_eq!(m101.display_name.as_deref(), Some("Studio Aurora"));
    assert_eq!(m101.author_username.as_deref(), Some("aurora_art"));

    let library = Library::local(host.owner.clone(), SPACE);
    let item101 = library
        .catalog()
        .subscription(m101.item_id.clone())
        .await
        .unwrap();
    assert_eq!(item101.subscription.title, "Studio Aurora");
    let m102 = alice_meta
        .iter()
        .find(|m| m.target_key == "creator/102")
        .unwrap();
    let item102 = library
        .catalog()
        .subscription(m102.item_id.clone())
        .await
        .unwrap();
    assert_eq!(item102.subscription.title, "only_handle_name");

    // 2. Bob configures a DIFFERENT rule with scheduled pull and observes the SAME canonical creator/101!
    let mut bob_cfg = base_draft(
        &node,
        CAPABLE_PROVIDER,
        "creator/101",
        Some(bob.account.id.to_string()),
    )
    .config;
    bob_cfg.interval_secs = 7200;
    host.management
        .store
        .set_inventory_rule(
            &bob,
            "memberships",
            0,
            PublicationRule {
                workspace_id: SPACE.into(),
                identity_namespace: format!("{CAPABLE_PROVIDER}:creator"),
                kind: SubscriptionKind::PublicIdentity,
                mode: ReconciliationMode::Mirror,
                enabled: true,
                paid_only: false,
                include_targets: BTreeSet::new(),
                exclude_targets: BTreeSet::new(),
                subscription: bob_cfg,
                pull: Some(ScheduledPull {
                    interval_secs: 600,
                    page_size: 50,
                    route: RouteChoice {
                        selection: Some(route_choice::Selection::Direct(true)),
                        ..Default::default()
                    },
                }),
                auto_cancel: None,
            },
        )
        .await
        .unwrap();
    let batch_b = Uuid::now_v7();
    host.management
        .store
        .begin_inventory(batch_b, p::digest(&batch_b).unwrap(), &bob, "memberships")
        .await
        .unwrap();
    host.management
        .store
        .stage_inventory_page(
            batch_b,
            &bob,
            vec![make_membership(
                "creator/101",
                Some("Impostor Name"),
                Some("impostor_handle"),
            )],
        )
        .await
        .unwrap();
    host.management
        .store
        .seal_inventory(batch_b, true, None)
        .await
        .unwrap();
    host.management
        .store
        .apply_inventory(batch_b, 0)
        .await
        .unwrap();
    host.management
        .store
        .publish_inventory(batch_b, &CancellationToken::new())
        .await
        .unwrap();

    // Alice's Catalog config MUST remain completely untouched!
    let item101_after = library
        .catalog()
        .subscription(m101.item_id.clone())
        .await
        .unwrap();
    assert_eq!(item101_after.subscription.config, alice_cfg);
    assert_eq!(item101_after.subscription.title, "Studio Aurora");

    // Bob's InventoryAssociationMeta records AccountConflict with conflicting_account_id == Alice!
    let bob_meta = host
        .management
        .store
        .list_inventory_association_meta(&bob.account.id.to_string(), Some("memberships"))
        .await
        .unwrap();
    assert_eq!(bob_meta.len(), 1);
    assert_eq!(
        bob_meta[0].ownership,
        InventoryAssociationOwnership::AccountConflict
    );
    assert!(bob_meta[0].conflict);
    assert_eq!(
        bob_meta[0].conflicting_account_id.as_deref(),
        Some(alice.account.id.to_string().as_str())
    );

    // Bob's scheduled auto-pull MUST be blocked!
    let claimed = host
        .management
        .store
        .claim_inventory_pull(utc_ms("2030-01-01T00:00:00Z"))
        .await
        .unwrap();
    assert!(claimed.is_none());
    let bob_rule = host
        .management
        .store
        .inventory_rule(bob.account.id, "memberships")
        .await
        .unwrap();
    assert_eq!(bob_rule.last_pull.as_deref(), Some("association_conflict"));
    assert!(bob_rule.next_pull_at_ms.is_none());

    // Bob's billing review/cancellation on conflicting target MUST be rejected with Conflict!
    let bob_terms = p::CancellationTerms {
        membership: match make_membership("creator/101", Some("Impostor Name"), None) {
            p::InventoryObservation::Membership { membership } => membership,
            _ => unreachable!(),
        },
        effect: p::CancellationEffect::KeepAccessUntilExpiry,
        reasons: Vec::new(),
        provider_revision: p::digest(&"rev-1").unwrap(),
    };
    let preview_id = Uuid::now_v7();
    let bob_route = RouteChoice {
        selection: Some(route_choice::Selection::Direct(true)),
        ..Default::default()
    };
    let mut bob_review = BillingReview {
        access: bob.clone(),
        route: bob_route,
        receipt: CancellationReceipt {
            preview_id,
            account_id: bob.account.id,
            digest: String::new(),
            terms: bob_terms,
            confirmed_at_ms: None,
            state: CancellationState::Reviewed,
            verified: None,
        },
        confirm: None,
    };
    bob_review.receipt.digest = bob_review.terms_digest().unwrap();
    assert!(matches!(
        host.management.store.save_billing_review(bob_review).await,
        Err(Error::Conflict)
    ));

    // Alice's admission gets ONLY Alice's verified author_username ("aurora_art"), NEVER Bob's!
    let caps = meta.subscription_capabilities(SubscriptionKind::PublicIdentity, "creator/101");
    host.management
        .store
        .observe_subscription(SPACE, &item101_after, utc_ms("2026-12-15T00:00:00Z"))
        .await
        .unwrap();
    let run_a = host
        .management
        .store
        .admit_subscription(
            SPACE,
            &item101_after,
            "v1",
            None,
            caps,
            utc_ms("2026-12-15T00:00:00Z"),
        )
        .await
        .unwrap()
        .unwrap();
    let ctx_a = run_start_context(&run_a);
    assert_eq!(
        ctx_a[SUBSCRIPTION_RUN_CONTEXT_KEY]["author_username"],
        serde_json::json!("aurora_art")
    );
    assert_eq!(
        ctx_a[SUBSCRIPTION_RUN_CONTEXT_KEY]["initial_after"],
        serde_json::json!("2026-12-01T00:00:00Z")
    );

    // Bob removes creator/101 in Mirror mode (authoritative empty page): Bob's meta is deleted,
    // Alice's subscription stays enabled!
    let batch_b2 = Uuid::now_v7();
    host.management
        .store
        .begin_inventory(batch_b2, p::digest(&batch_b2).unwrap(), &bob, "memberships")
        .await
        .unwrap();
    host.management
        .store
        .stage_inventory_page(batch_b2, &bob, Vec::new())
        .await
        .unwrap();
    host.management
        .store
        .seal_inventory(batch_b2, true, None)
        .await
        .unwrap();
    host.management
        .store
        .apply_inventory(batch_b2, 1)
        .await
        .unwrap();
    host.management
        .store
        .publish_inventory(batch_b2, &CancellationToken::new())
        .await
        .unwrap();
    assert!(
        host.management
            .store
            .list_inventory_association_meta(&bob.account.id.to_string(), Some("memberships"))
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        library
            .catalog()
            .subscription(m101.item_id.clone())
            .await
            .unwrap()
            .subscription
            .config
            .enabled
    );

    host.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn versioned_updates_cas_replay_and_controlled_filter_rebind() {
    let now = utc_ms("2026-12-15T10:00:00Z");
    let mut host = TestHost::open_with_time(tempfile::tempdir_in("/tmp").unwrap(), Some(now)).await;
    let meta = capable_metadata();
    host.attach_stub(CAPABLE_PROVIDER, "v1", Some(&meta)).await;
    host.attach_stub(LEGACY_PROVIDER, "v1", None).await;
    host.management.start_scheduler(SPACE);
    let node = host.management.store.node_id.clone();

    // Create subscription (paused for seeding) with initial tags & media_kinds and seed checkpoint "cp-1"
    let mut draft = base_draft(&node, CAPABLE_PROVIDER, "creator/rebind", None);
    draft.config.enabled = false;
    draft.config.filters.include_tags = vec!["Alpha".into(), "beta".into()];
    draft.config.filters.media_kinds = vec![MediaKind::Video, MediaKind::Image];
    let created = host
        .management
        .ensure_subscription(EnsureSubscriptionRequest {
            workspace_id: SPACE.into(),
            command_id: id(),
            draft_json: serde_json::to_vec(&draft).unwrap(),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(subscription_revision_counter(created.revision), 1);
    let key = created.key.into_option().unwrap();
    host.management
        .seed_subscription_runtime(SeedSubscriptionRuntimeRequest {
            key: Some(key.clone()).into(),
            checkpoint: b"cp-1".to_vec(),
            ..Default::default()
        })
        .await
        .unwrap();

    // 1. Stale expected_revision fails with Conflict
    let mut cfg = serde_json::from_slice::<SubscriptionDraft>(&created.draft_json)
        .unwrap()
        .config;
    cfg.interval_secs = 1800;
    assert!(matches!(
        host.management
            .update_subscription(UpdateSubscriptionRequest {
                command_id: id(),
                key: Some(key.clone()).into(),
                config_json: serde_json::to_vec(&cfg).unwrap(),
                expected_revision: created.revision.wrapping_add(99),
                ..Default::default()
            })
            .await,
        Err(Error::Conflict)
    ));

    // 2. Normalized-equivalent filters (["beta", "alpha", "ALPHA"], [Image, Video, Video]) is NOT
    //    a filter change -> no rebind AND Catalog preserves the committed selector representation!
    cfg.filters.include_tags = vec!["beta".into(), "alpha".into(), "ALPHA".into()];
    cfg.filters.media_kinds = vec![MediaKind::Image, MediaKind::Video, MediaKind::Video];
    let eq_cmd = id();
    let rev2 = host
        .management
        .update_subscription(UpdateSubscriptionRequest {
            command_id: eq_cmd.clone(),
            key: Some(key.clone()).into(),
            config_json: serde_json::to_vec(&cfg).unwrap(),
            expected_revision: created.revision,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(subscription_revision_counter(rev2.revision), 2);
    let rev2_draft: SubscriptionDraft = serde_json::from_slice(&rev2.draft_json).unwrap();
    assert_eq!(rev2_draft.config.interval_secs, 1800);
    assert_eq!(
        rev2_draft.config.filters.include_tags,
        vec!["Alpha".to_string(), "beta".to_string()],
        "normalized no-op filter edit must preserve exact committed tag representation"
    );
    assert_eq!(
        rev2_draft.config.filters.media_kinds,
        vec![MediaKind::Video, MediaKind::Image],
        "normalized no-op filter edit must preserve exact committed media_kinds order"
    );
    assert!(
        host.management
            .store
            .read_subscription_ext(SPACE, CAPABLE_PROVIDER, &key.item_id)
            .await
            .unwrap()
            .and_then(|ext| ext.pending_filter_rebind)
            .is_none()
    );

    // 3. Reject filter change on plugin without filter_rebind: true
    let mut legacy_draft = base_draft(&node, LEGACY_PROVIDER, "creator/no-rebind", None);
    legacy_draft.config.enabled = false;
    let legacy_created = host
        .management
        .ensure_subscription(EnsureSubscriptionRequest {
            workspace_id: SPACE.into(),
            command_id: id(),
            draft_json: serde_json::to_vec(&legacy_draft).unwrap(),
            ..Default::default()
        })
        .await
        .unwrap();
    let legacy_key = legacy_created.key.into_option().unwrap();
    host.management
        .seed_subscription_runtime(SeedSubscriptionRuntimeRequest {
            key: Some(legacy_key.clone()).into(),
            checkpoint: b"cp-legacy".to_vec(),
            ..Default::default()
        })
        .await
        .unwrap();
    let mut legacy_changed =
        serde_json::from_slice::<SubscriptionDraft>(&legacy_created.draft_json)
            .unwrap()
            .config;
    legacy_changed.filters.include_tags = vec!["new-tag".into()];
    assert!(matches!(
        host.management
            .update_subscription(UpdateSubscriptionRequest {
                command_id: id(),
                key: Some(legacy_key).into(),
                config_json: serde_json::to_vec(&legacy_changed).unwrap(),
                expected_revision: legacy_created.revision,
                ..Default::default()
            })
            .await,
        Err(Error::Invalid(_))
    ));

    // 4. Reject filter change when subscription is NOT drained (retry_keys or open backfill window)
    let mut retry_draft = base_draft(&node, CAPABLE_PROVIDER, "creator/rebind-retry", None);
    retry_draft.config.enabled = false;
    retry_draft.config.filters.include_tags = vec!["alpha".into()];
    let retry_created = host
        .management
        .ensure_subscription(EnsureSubscriptionRequest {
            workspace_id: SPACE.into(),
            command_id: id(),
            draft_json: serde_json::to_vec(&retry_draft).unwrap(),
            ..Default::default()
        })
        .await
        .unwrap();
    let retry_key = retry_created.key.into_option().unwrap();
    host.management
        .seed_subscription_runtime(SeedSubscriptionRuntimeRequest {
            key: Some(retry_key.clone()).into(),
            checkpoint: b"cp-r".to_vec(),
            retry_keys: vec!["pending-item".into()],
            ..Default::default()
        })
        .await
        .unwrap();
    let mut retry_changed = serde_json::from_slice::<SubscriptionDraft>(&retry_created.draft_json)
        .unwrap()
        .config;
    retry_changed.filters.include_tags = vec!["gamma".into()];
    assert!(matches!(
        host.management
            .update_subscription(UpdateSubscriptionRequest {
                command_id: id(),
                key: Some(retry_key).into(),
                config_json: serde_json::to_vec(&retry_changed).unwrap(),
                expected_revision: retry_created.revision,
                ..Default::default()
            })
            .await,
        Err(Error::Conflict)
    ));

    // Open backfill window blocks filter rebind until archived!
    let mut rebind_cfg = rev2_draft.config.clone();
    rebind_cfg.enabled = false;
    rebind_cfg.filters.include_tags = vec!["alpha".into(), "gamma".into()];
    let open_win = id();
    host.management
        .put_subscription_backfill(PutSubscriptionBackfillRequest {
            key: Some(key.clone()).into(),
            window_id: open_win.clone(),
            after: b"a".to_vec(),
            through: b"b".to_vec(),
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(matches!(
        host.management
            .update_subscription(UpdateSubscriptionRequest {
                command_id: id(),
                key: Some(key.clone()).into(),
                config_json: serde_json::to_vec(&rebind_cfg).unwrap(),
                expected_revision: rev2.revision,
                ..Default::default()
            })
            .await,
        Err(Error::Conflict)
    ));
    // Archive the open backfill window -> now drained!
    host.management
        .put_subscription_backfill(PutSubscriptionBackfillRequest {
            key: Some(key.clone()).into(),
            window_id: open_win,
            after: b"a".to_vec(),
            through: b"b".to_vec(),
            archive: true,
            expected_revision: 1,
            ..Default::default()
        })
        .await
        .unwrap();

    // 5. Drained filter rebind succeeds, persists intent, serializes edits, blocks non-archive backfill!
    let rebind_cmd = id();
    let rev3 = host
        .management
        .update_subscription(UpdateSubscriptionRequest {
            command_id: rebind_cmd.clone(),
            key: Some(key.clone()).into(),
            config_json: serde_json::to_vec(&rebind_cfg).unwrap(),
            expected_revision: rev2.revision,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(subscription_revision_counter(rev3.revision), 3);

    // Idempotent replay of earlier command `eq_cmd` (with caller's original reordered `cfg`)
    // returns original rev2 receipt even after rev3!
    let replayed_rev2 = host
        .management
        .update_subscription(UpdateSubscriptionRequest {
            command_id: eq_cmd.clone(),
            key: Some(key.clone()).into(),
            config_json: serde_json::to_vec(&cfg).unwrap(),
            expected_revision: created.revision,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(replayed_rev2.revision, rev2.revision);
    // Same command_id with different expected_revision fails with Aborted!
    assert_eq!(
        host.management
            .update_subscription(UpdateSubscriptionRequest {
                command_id: eq_cmd,
                key: Some(key.clone()).into(),
                config_json: serde_json::to_vec(&cfg).unwrap(),
                expected_revision: rev2.revision,
                ..Default::default()
            })
            .await
            .unwrap_err()
            .code(),
        connectrpc::ErrorCode::Aborted
    );

    let ext = host
        .management
        .store
        .read_subscription_ext(SPACE, CAPABLE_PROVIDER, &key.item_id)
        .await
        .unwrap()
        .unwrap();
    let pending = ext.pending_filter_rebind.as_ref().unwrap();
    assert!(pending.catalog_committed);
    assert_eq!(pending.command_id, rebind_cmd);
    assert_eq!(
        pending.previous_filters.normalized(),
        cfg.filters.normalized()
    );
    assert_eq!(
        pending.next_filters.normalized(),
        rebind_cfg.filters.normalized()
    );

    // Subsequent edits & non-archive backfills blocked until rebind settles!
    let mut blocked_edit = rebind_cfg.clone();
    blocked_edit.interval_secs = 900;
    assert!(matches!(
        host.management
            .update_subscription(UpdateSubscriptionRequest {
                command_id: id(),
                key: Some(key.clone()).into(),
                config_json: serde_json::to_vec(&blocked_edit).unwrap(),
                expected_revision: rev3.revision,
                ..Default::default()
            })
            .await,
        Err(Error::Conflict)
    ));
    assert!(matches!(
        host.management
            .put_subscription_backfill(PutSubscriptionBackfillRequest {
                key: Some(key.clone()).into(),
                window_id: id(),
                after: b"x".to_vec(),
                through: b"y".to_vec(),
                ..Default::default()
            })
            .await,
        Err(Error::Conflict)
    ));

    // Reopen without background scheduler so manual admit_subscription runs deterministically,
    // and enable the subscription via set_subscription_enabled (preserving pending_filter_rebind).
    let root = host.close().await;
    let mut host = TestHost::open_with_time(root, Some(now)).await;
    host.attach_stub(CAPABLE_PROVIDER, "v1", Some(&meta)).await;
    let enabled_entry = host
        .management
        .set_subscription_enabled(SetSubscriptionEnabledRequest {
            command_id: id(),
            key: Some(key.clone()).into(),
            enabled: true,
            ..Default::default()
        })
        .await
        .unwrap();
    blocked_edit.enabled = true;

    // 6. Next Checkpoint discovery run injects previous_filters in subscription_run!
    let library = Library::local(host.owner.clone(), SPACE);
    let item = library
        .catalog()
        .subscription(key.item_id.clone())
        .await
        .unwrap();
    let caps = meta.subscription_capabilities(SubscriptionKind::PublicIdentity, "creator/rebind");
    let run1 = host
        .management
        .store
        .admit_subscription(SPACE, &item, "v1", None, caps, now)
        .await
        .unwrap()
        .unwrap();
    let ctx1 = run_start_context(&run1);
    assert_eq!(
        ctx1[SUBSCRIPTION_RUN_CONTEXT_KEY]["previous_filters"]["include_tags"],
        serde_json::json!(["Alpha", "beta"])
    );
    assert_eq!(
        ctx1["filters"]["include_tags"],
        serde_json::json!(["alpha", "gamma"])
    );

    // If run1 FAILS without settling a new checkpoint, rebind intent survives failure & DB reopen!
    host.management
        .store
        .finish_subscription(
            Some(&item),
            &run1,
            empty_outcome("failed", Some(connectrpc::ErrorCode::Unavailable), None),
            utc_ms("2026-12-15T10:01:00Z"),
        )
        .await
        .unwrap();
    let root = host.close().await;
    let retry_at = utc_ms("2026-12-15T12:00:00Z");
    let mut host = TestHost::open_with_time(root, Some(retry_at)).await;
    host.attach_stub(CAPABLE_PROVIDER, "v1", Some(&meta)).await;
    let library = Library::local(host.owner.clone(), SPACE);
    let item = library
        .catalog()
        .subscription(key.item_id.clone())
        .await
        .unwrap();

    let run2 = host
        .management
        .store
        .admit_subscription(SPACE, &item, "v1", None, caps, retry_at)
        .await
        .unwrap()
        .unwrap();
    assert!(
        run_start_context(&run2)[SUBSCRIPTION_RUN_CONTEXT_KEY]
            .get("previous_filters")
            .is_some()
    );

    // 7. When run2 settles new checkpoint "cp-2", pending_filter_rebind clears and edits unblock!
    host.management
        .store
        .finish_subscription(
            Some(&item),
            &run2,
            empty_outcome("completed", None, Some(b"cp-2".to_vec())),
            utc_ms("2026-12-15T12:01:00Z"),
        )
        .await
        .unwrap();
    let settled_ext = host
        .management
        .store
        .read_subscription_ext(SPACE, CAPABLE_PROVIDER, &key.item_id)
        .await
        .unwrap()
        .unwrap();
    assert!(settled_ext.pending_filter_rebind.is_none());
    assert_eq!(
        settled_ext.committed_filters.as_ref().unwrap().normalized(),
        rebind_cfg.filters.normalized()
    );

    // Subsequent edit succeeds now and next Checkpoint run omits previous_filters!
    let rev_next = host
        .management
        .update_subscription(UpdateSubscriptionRequest {
            command_id: id(),
            key: Some(key.clone()).into(),
            config_json: serde_json::to_vec(&blocked_edit).unwrap(),
            expected_revision: enabled_entry.revision,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(
        subscription_revision_counter(rev_next.revision),
        subscription_revision_counter(enabled_entry.revision) + 1
    );
    let item = library
        .catalog()
        .subscription(key.item_id.clone())
        .await
        .unwrap();
    let run3 = host
        .management
        .store
        .admit_subscription(
            SPACE,
            &item,
            "v1",
            None,
            caps,
            utc_ms("2026-12-15T14:00:00Z"),
        )
        .await
        .unwrap()
        .unwrap();
    assert!(
        run_start_context(&run3)
            .get(SUBSCRIPTION_RUN_CONTEXT_KEY)
            .is_none()
    );

    host.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn remote_scheduling_capabilities_rpc_tracks_scheduler_route_and_ready_accounts() {
    let mut host = TestHost::open().await;
    let meta = capable_metadata();
    host.attach_stub(CAPABLE_PROVIDER, "v1", Some(&meta)).await;

    let socket = host._root.path().join("mgmt.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    let rpc_stop = CancellationToken::new();
    let server = tokio::spawn(rpc::serve_local(
        host.management.clone(),
        listener,
        rpc_stop.clone(),
    ));
    let client = rpc::connect(&socket).await.unwrap();

    // 1. Scheduler off -> scheduler_running == false, can_schedule == false
    let cap0 = client
        .get_subscription_capabilities(SubscriptionCapabilitiesRequest {
            workspace_id: SPACE.into(),
            provider_id: CAPABLE_PROVIDER.into(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert!(!cap0.scheduler_running);
    assert!(cap0.scheduled_workspace_id.is_none());
    let [p0] = cap0.providers.as_slice() else {
        panic!("expected 1 provider")
    };
    assert!(p0.plugin_registered);
    assert!(!p0.provider_route_configured);
    assert!(!p0.route_ready);
    assert_eq!(
        p0.route_unavailable_reason.as_deref(),
        Some("provider_route_not_configured")
    );
    assert_eq!(p0.ready_account_count, 0);
    assert!(!p0.can_schedule);
    let parsed_meta = ProviderManifestMetadata::parse(&p0.manifest_metadata).unwrap();
    assert_eq!(parsed_meta, meta);

    // 2. Start scheduler on SPACE + configure Direct provider route + add account without credential
    host.management.start_scheduler(SPACE);
    host.management
        .store
        .mutate(Mutation {
            command_id: id(),
            record: Some(Record {
                value: Some(record::Value::SubscriptionProviderRoute(
                    SubscriptionProviderRoute {
                        id: id(),
                        workspace_id: SPACE.into(),
                        provider: CAPABLE_PROVIDER.into(),
                        route: Some(RouteChoice {
                            selection: Some(route_choice::Selection::Direct(true)),
                            ..Default::default()
                        })
                        .into(),
                        inherit: false,
                        ..Default::default()
                    }
                    .into(),
                )),
                ..Default::default()
            })
            .into(),
            ..Default::default()
        })
        .await
        .unwrap();
    let acct_id = id();
    host.management
        .store
        .mutate(Mutation {
            command_id: id(),
            record: Some(Record {
                value: Some(record::Value::Account(
                    Account {
                        id: acct_id.clone(),
                        provider: CAPABLE_PROVIDER.into(),
                        remote_id: "sched-user".into(),
                        label: "Sched User".into(),
                        enabled: true,
                        ..Default::default()
                    }
                    .into(),
                )),
                ..Default::default()
            })
            .into(),
            ..Default::default()
        })
        .await
        .unwrap();

    let cap1 = client
        .get_subscription_capabilities(SubscriptionCapabilitiesRequest {
            workspace_id: SPACE.into(),
            provider_id: CAPABLE_PROVIDER.into(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert!(cap1.scheduler_running);
    assert_eq!(cap1.scheduled_workspace_id.as_deref(), Some(SPACE));
    let [p1] = cap1.providers.as_slice() else {
        panic!("expected 1 provider")
    };
    assert!(p1.provider_route_configured && p1.route_ready);
    assert!(p1.route_unavailable_reason.is_none());
    assert_eq!(p1.accounts.len(), 1);
    assert!(!p1.accounts[0].credential_ready);
    assert_eq!(p1.ready_account_count, 0);
    assert!(!p1.can_schedule);

    // 3. Add credential -> ready_account_count == 1, can_schedule == true!
    host.management
        .store
        .put_credential(&acct_id, 0, br#"{"version":1}"#.to_vec(), &id())
        .await
        .unwrap();
    let cap2 = client
        .get_subscription_capabilities(SubscriptionCapabilitiesRequest {
            workspace_id: SPACE.into(),
            provider_id: CAPABLE_PROVIDER.into(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    let [p2] = cap2.providers.as_slice() else {
        panic!("expected 1 provider")
    };
    assert!(p2.accounts[0].credential_ready);
    assert_eq!(
        p2.accounts[0].credential_phase.as_known(),
        Some(CredentialPhase::Ready)
    );
    assert_eq!(p2.ready_account_count, 1);
    assert!(p2.can_schedule);

    // 4. Querying another workspace sees scheduler_running == true for SPACE, can_schedule == false!
    let cap_other = client
        .get_subscription_capabilities(SubscriptionCapabilitiesRequest {
            workspace_id: "other-workspace".into(),
            provider_id: CAPABLE_PROVIDER.into(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert!(cap_other.scheduler_running);
    assert_eq!(cap_other.scheduled_workspace_id.as_deref(), Some(SPACE));
    assert!(!cap_other.providers[0].can_schedule);

    drop(client);
    rpc_stop.cancel();
    server.await.unwrap().unwrap();
    host.close().await;
}

fn make_membership_obs(
    target: &str,
    display_name: Option<&str>,
    handle: Option<&str>,
) -> p::InventoryObservation {
    p::InventoryObservation::Membership {
        membership: p::Membership {
            key: p::MembershipKey {
                target: p::TypedRef {
                    format: p::Format {
                        name: "fixture.creator".into(),
                        version: 1,
                    },
                    key: target.into(),
                },
                plan: p::TypedRef {
                    format: p::Format {
                        name: "fixture.plan".into(),
                        version: 1,
                    },
                    key: "vip".into(),
                },
            },
            label: "VIP Plan".into(),
            target_display_name: display_name.map(str::to_owned),
            target_handle: handle.map(str::to_owned),
            paid: Some(true),
            renews: Some(true),
            renews_at_ms: Some(utc_ms("2027-02-01T00:00:00Z")),
            expires_at_ms: None,
            expires_at_is_charge_time: false,
            state: p::MembershipState::Active,
        },
    }
}

fn make_billing_review(access: &p::AccountAccess, target: &str) -> BillingReview {
    let terms = p::CancellationTerms {
        membership: match make_membership_obs(target, Some("Name"), None) {
            p::InventoryObservation::Membership { membership } => membership,
            _ => unreachable!(),
        },
        effect: p::CancellationEffect::KeepAccessUntilExpiry,
        reasons: Vec::new(),
        provider_revision: p::digest(&("rev", target)).unwrap(),
    };
    let mut review = BillingReview {
        access: access.clone(),
        route: RouteChoice {
            selection: Some(route_choice::Selection::Direct(true)),
            ..Default::default()
        },
        receipt: CancellationReceipt {
            preview_id: Uuid::now_v7(),
            account_id: access.account.id,
            digest: String::new(),
            terms,
            confirmed_at_ms: None,
            state: CancellationState::Reviewed,
            verified: None,
        },
        confirm: None,
    };
    review.receipt.digest = review.terms_digest().unwrap();
    review
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn inventory_refresh_rechecks_existing_associations_and_fails_closed_without_meta() {
    let mut host = TestHost::open().await;
    let meta = capable_metadata();
    host.attach_stub(CAPABLE_PROVIDER, "v1", Some(&meta)).await;
    let node = host.management.store.node_id.clone();

    let alice = create_account(&host.management.store, CAPABLE_PROVIDER, "alice-move").await;
    let bob = create_account(&host.management.store, CAPABLE_PROVIDER, "bob-move").await;

    let alice_cfg = base_draft(
        &node,
        CAPABLE_PROVIDER,
        "creator/201",
        Some(alice.account.id.to_string()),
    )
    .config;
    host.management
        .store
        .set_inventory_rule(
            &alice,
            "memberships",
            0,
            PublicationRule {
                workspace_id: SPACE.into(),
                identity_namespace: format!("{CAPABLE_PROVIDER}:creator"),
                kind: SubscriptionKind::PublicIdentity,
                mode: ReconciliationMode::Conservative,
                enabled: true,
                paid_only: false,
                include_targets: BTreeSet::new(),
                exclude_targets: BTreeSet::new(),
                subscription: alice_cfg,
                pull: Some(ScheduledPull {
                    interval_secs: 600,
                    page_size: 50,
                    route: RouteChoice {
                        selection: Some(route_choice::Selection::Direct(true)),
                        ..Default::default()
                    },
                }),
                auto_cancel: None,
            },
        )
        .await
        .unwrap();

    // Publish 8 targets in a single batch (also verifying single-pass observed_target_identities).
    let batch1 = Uuid::now_v7();
    host.management
        .store
        .begin_inventory(batch1, p::digest(&batch1).unwrap(), &alice, "memberships")
        .await
        .unwrap();
    let observations: Vec<_> = (201..=208)
        .map(|n| {
            make_membership_obs(
                &format!("creator/{n}"),
                Some(&format!("Creator {n}")),
                Some(&format!("handle_{n}")),
            )
        })
        .collect();
    host.management
        .store
        .stage_inventory_page(batch1, &alice, observations.clone())
        .await
        .unwrap();
    host.management
        .store
        .seal_inventory(batch1, true, None)
        .await
        .unwrap();
    host.management
        .store
        .apply_inventory_with_metadata(batch1, 0, Some(&meta))
        .await
        .unwrap();
    host.management
        .store
        .publish_inventory(batch1, &CancellationToken::new())
        .await
        .unwrap();

    let metas1 = host
        .management
        .store
        .list_inventory_association_meta(&alice.account.id.to_string(), Some("memberships"))
        .await
        .unwrap();
    assert_eq!(metas1.len(), 8);
    assert!(metas1.iter().all(|m| !m.conflict));
    let m201 = metas1
        .iter()
        .find(|m| m.target_key == "creator/201")
        .unwrap();
    assert_eq!(m201.display_name.as_deref(), Some("Creator 201"));
    assert_eq!(m201.author_username.as_deref(), Some("handle_201"));

    // Live Catalog moves creator/201 from Alice to Bob!
    let library = Library::local(host.owner.clone(), SPACE);
    let live201 = library
        .catalog()
        .subscription(m201.item_id.clone())
        .await
        .unwrap();
    let mut moved_cfg = live201.subscription.config.clone();
    moved_cfg.account_ref = Some(bob.account.id.to_string());
    host.management
        .update_subscription(UpdateSubscriptionRequest {
            command_id: id(),
            key: Some(SubscriptionKey {
                workspace_id: SPACE.into(),
                item_id: m201.item_id.clone(),
                ..Default::default()
            })
            .into(),
            config_json: serde_json::to_vec(&moved_cfg).unwrap(),
            expected_revision: live201.revision,
            ..Default::default()
        })
        .await
        .unwrap();

    // Alice refreshes inventory (same 8 targets -> zero new pending publication rows!).
    let batch2 = Uuid::now_v7();
    host.management
        .store
        .begin_inventory(batch2, p::digest(&batch2).unwrap(), &alice, "memberships")
        .await
        .unwrap();
    host.management
        .store
        .stage_inventory_page(batch2, &alice, observations.clone())
        .await
        .unwrap();
    host.management
        .store
        .seal_inventory(batch2, true, None)
        .await
        .unwrap();
    host.management
        .store
        .apply_inventory_with_metadata(batch2, 1, Some(&meta))
        .await
        .unwrap();
    host.management
        .store
        .publish_inventory(batch2, &CancellationToken::new())
        .await
        .unwrap();

    // Existing association MUST be rechecked and marked AccountConflict with Bob!
    let metas2 = host
        .management
        .store
        .list_inventory_association_meta(&alice.account.id.to_string(), Some("memberships"))
        .await
        .unwrap();
    let m201_after = metas2
        .iter()
        .find(|m| m.target_key == "creator/201")
        .unwrap();
    assert_eq!(
        m201_after.ownership,
        InventoryAssociationOwnership::AccountConflict
    );
    assert!(m201_after.conflict);
    assert_eq!(
        m201_after.conflicting_account_id.as_deref(),
        Some(bob.account.id.to_string().as_str())
    );
    let alice_rule = host
        .management
        .store
        .inventory_rule(alice.account.id, "memberships")
        .await
        .unwrap();
    assert_eq!(
        alice_rule.last_pull.as_deref(),
        Some("association_conflict")
    );
    assert!(alice_rule.next_pull_at_ms.is_none());
    assert!(matches!(
        host.management
            .store
            .save_billing_review(make_billing_review(&alice, "creator/201"))
            .await,
        Err(Error::Conflict)
    ));

    // Missing inventory-association-meta on an existing association MUST fail closed with
    // Error::Schema instead of silently fabricating a security baseline from live Catalog config.
    record_rows::Entity::delete_many()
        .filter(record_rows::Column::Kind.eq(KIND_INVENTORY_ASSOCIATION_META))
        .exec(host.platform.connection())
        .await
        .unwrap();
    assert!(
        host.management
            .store
            .list_inventory_association_meta(&alice.account.id.to_string(), Some("memberships"))
            .await
            .unwrap()
            .is_empty()
    );
    let batch3 = Uuid::now_v7();
    host.management
        .store
        .begin_inventory(batch3, p::digest(&batch3).unwrap(), &alice, "memberships")
        .await
        .unwrap();
    host.management
        .store
        .stage_inventory_page(batch3, &alice, observations)
        .await
        .unwrap();
    host.management
        .store
        .seal_inventory(batch3, true, None)
        .await
        .unwrap();
    host.management
        .store
        .apply_inventory_with_metadata(batch3, 2, Some(&meta))
        .await
        .unwrap();
    let publish_err = host
        .management
        .store
        .publish_inventory(batch3, &CancellationToken::new())
        .await
        .unwrap_err();
    assert!(
        matches!(publish_err, Error::Schema),
        "expected Error::Schema when association metadata is missing, got {publish_err:?}"
    );
    assert!(
        host.management
            .store
            .list_inventory_association_meta(&alice.account.id.to_string(), Some("memberships"))
            .await
            .unwrap()
            .is_empty(),
        "missing association metadata must not be synthesized from live config"
    );

    host.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn inventory_anonymous_existing_subscription_triggers_account_conflict() {
    let mut host = TestHost::open().await;
    let meta = capable_metadata();
    host.attach_stub(CAPABLE_PROVIDER, "v1", Some(&meta)).await;
    let node = host.management.store.node_id.clone();

    // Pre-existing anonymous Catalog subscription (account_ref = None)
    let anon_draft = base_draft(&node, CAPABLE_PROVIDER, "creator/anon", None);
    host.management
        .ensure_subscription(EnsureSubscriptionRequest {
            workspace_id: SPACE.into(),
            command_id: id(),
            draft_json: serde_json::to_vec(&anon_draft).unwrap(),
            ..Default::default()
        })
        .await
        .unwrap();

    let alice = create_account(&host.management.store, CAPABLE_PROVIDER, "alice-anon").await;
    let alice_cfg = base_draft(
        &node,
        CAPABLE_PROVIDER,
        "creator/anon",
        Some(alice.account.id.to_string()),
    )
    .config;
    host.management
        .store
        .set_inventory_rule(
            &alice,
            "memberships",
            0,
            PublicationRule {
                workspace_id: SPACE.into(),
                identity_namespace: format!("{CAPABLE_PROVIDER}:creator"),
                kind: SubscriptionKind::PublicIdentity,
                mode: ReconciliationMode::Conservative,
                enabled: true,
                paid_only: false,
                include_targets: BTreeSet::new(),
                exclude_targets: BTreeSet::new(),
                subscription: alice_cfg,
                pull: Some(ScheduledPull {
                    interval_secs: 600,
                    page_size: 50,
                    route: RouteChoice {
                        selection: Some(route_choice::Selection::Direct(true)),
                        ..Default::default()
                    },
                }),
                auto_cancel: None,
            },
        )
        .await
        .unwrap();
    let batch = Uuid::now_v7();
    host.management
        .store
        .begin_inventory(batch, p::digest(&batch).unwrap(), &alice, "memberships")
        .await
        .unwrap();
    host.management
        .store
        .stage_inventory_page(
            batch,
            &alice,
            vec![make_membership_obs("creator/anon", Some("Anon"), None)],
        )
        .await
        .unwrap();
    host.management
        .store
        .seal_inventory(batch, true, None)
        .await
        .unwrap();
    host.management
        .store
        .apply_inventory_with_metadata(batch, 0, Some(&meta))
        .await
        .unwrap();
    host.management
        .store
        .publish_inventory(batch, &CancellationToken::new())
        .await
        .unwrap();

    let metas = host
        .management
        .store
        .list_inventory_association_meta(&alice.account.id.to_string(), Some("memberships"))
        .await
        .unwrap();
    assert_eq!(metas.len(), 1);
    assert_eq!(
        metas[0].ownership,
        InventoryAssociationOwnership::AccountConflict
    );
    assert!(metas[0].conflict);
    assert!(metas[0].conflicting_account_id.is_none());
    let rule = host
        .management
        .store
        .inventory_rule(alice.account.id, "memberships")
        .await
        .unwrap();
    assert_eq!(rule.last_pull.as_deref(), Some("association_conflict"));
    assert!(rule.next_pull_at_ms.is_none());
    assert!(matches!(
        host.management
            .store
            .save_billing_review(make_billing_review(&alice, "creator/anon"))
            .await,
        Err(Error::Conflict)
    ));

    host.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn first_run_filter_edits_require_scheduler_ownership_and_drained_runtime() {
    let now = utc_ms("2026-12-15T10:00:00Z");
    let mut host = TestHost::open_with_time(tempfile::tempdir_in("/tmp").unwrap(), Some(now)).await;
    let meta = capable_metadata();
    host.attach_stub(CAPABLE_PROVIDER, "v1", Some(&meta)).await;
    let node = host.management.store.node_id.clone();

    let mut draft = base_draft(&node, CAPABLE_PROVIDER, "creator/first-run", None);
    draft.config.enabled = false;
    draft.config.filters.include_tags = vec!["alpha".into()];
    let created = host
        .management
        .ensure_subscription(EnsureSubscriptionRequest {
            workspace_id: SPACE.into(),
            command_id: id(),
            draft_json: serde_json::to_vec(&draft).unwrap(),
            ..Default::default()
        })
        .await
        .unwrap();
    let key = created.key.into_option().unwrap();
    let mut edited = serde_json::from_slice::<SubscriptionDraft>(&created.draft_json)
        .unwrap()
        .config;
    edited.filters.include_tags = vec!["beta".into()];

    // 1. Non-scheduler node (scheduled_workspace == None) rejects even empty-checkpoint filter edits!
    assert!(matches!(
        host.management
            .update_subscription(UpdateSubscriptionRequest {
                command_id: id(),
                key: Some(key.clone()).into(),
                config_json: serde_json::to_vec(&edited).unwrap(),
                expected_revision: created.revision,
                ..Default::default()
            })
            .await,
        Err(Error::Conflict)
    ));

    // 2. Active in-flight first run on empty checkpoint rejects filter edits!
    let mut inflight_draft = base_draft(&node, CAPABLE_PROVIDER, "creator/inflight", None);
    inflight_draft.config.enabled = true;
    inflight_draft.config.filters.include_tags = vec!["alpha".into()];
    let inflight = host
        .management
        .ensure_subscription(EnsureSubscriptionRequest {
            workspace_id: SPACE.into(),
            command_id: id(),
            draft_json: serde_json::to_vec(&inflight_draft).unwrap(),
            ..Default::default()
        })
        .await
        .unwrap();
    let inflight_key = inflight.key.into_option().unwrap();
    let library = Library::local(host.owner.clone(), SPACE);
    let inflight_item = library
        .catalog()
        .subscription(inflight_key.item_id.clone())
        .await
        .unwrap();
    let caps = meta.subscription_capabilities(SubscriptionKind::PublicIdentity, "creator/inflight");
    let _active_run = host
        .management
        .store
        .admit_subscription(SPACE, &inflight_item, "v1", None, caps, now)
        .await
        .unwrap()
        .unwrap();

    // Start scheduler on SPACE: active run prevents re-admission while we test drain checks!
    host.management.start_scheduler(SPACE);
    let mut inflight_edit = serde_json::from_slice::<SubscriptionDraft>(&inflight.draft_json)
        .unwrap()
        .config;
    inflight_edit.filters.include_tags = vec!["beta".into()];
    assert!(matches!(
        host.management
            .update_subscription(UpdateSubscriptionRequest {
                command_id: id(),
                key: Some(inflight_key).into(),
                config_json: serde_json::to_vec(&inflight_edit).unwrap(),
                expected_revision: inflight.revision,
                ..Default::default()
            })
            .await,
        Err(Error::Conflict)
    ));

    // 3. Pending retry_keys on empty checkpoint rejects filter edits!
    let mut retry_draft = base_draft(&node, CAPABLE_PROVIDER, "creator/init-retry", None);
    retry_draft.config.enabled = false;
    retry_draft.config.filters.include_tags = vec!["alpha".into()];
    let retry_entry = host
        .management
        .ensure_subscription(EnsureSubscriptionRequest {
            workspace_id: SPACE.into(),
            command_id: id(),
            draft_json: serde_json::to_vec(&retry_draft).unwrap(),
            ..Default::default()
        })
        .await
        .unwrap();
    let retry_key = retry_entry.key.into_option().unwrap();
    host.management
        .seed_subscription_runtime(SeedSubscriptionRuntimeRequest {
            key: Some(retry_key.clone()).into(),
            retry_keys: vec!["k-1".into()],
            ..Default::default()
        })
        .await
        .unwrap();
    let mut retry_edit = serde_json::from_slice::<SubscriptionDraft>(&retry_entry.draft_json)
        .unwrap()
        .config;
    retry_edit.filters.include_tags = vec!["beta".into()];
    assert!(matches!(
        host.management
            .update_subscription(UpdateSubscriptionRequest {
                command_id: id(),
                key: Some(retry_key).into(),
                config_json: serde_json::to_vec(&retry_edit).unwrap(),
                expected_revision: retry_entry.revision,
                ..Default::default()
            })
            .await,
        Err(Error::Conflict)
    ));

    // 4. Open backfill window on empty checkpoint rejects filter edits until archived!
    let win_id = id();
    host.management
        .put_subscription_backfill(PutSubscriptionBackfillRequest {
            key: Some(key.clone()).into(),
            window_id: win_id.clone(),
            after: b"a".to_vec(),
            through: b"b".to_vec(),
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(matches!(
        host.management
            .update_subscription(UpdateSubscriptionRequest {
                command_id: id(),
                key: Some(key.clone()).into(),
                config_json: serde_json::to_vec(&edited).unwrap(),
                expected_revision: created.revision,
                ..Default::default()
            })
            .await,
        Err(Error::Conflict)
    ));
    host.management
        .put_subscription_backfill(PutSubscriptionBackfillRequest {
            key: Some(key.clone()).into(),
            window_id: win_id,
            after: b"a".to_vec(),
            through: b"b".to_vec(),
            archive: true,
            expected_revision: 1,
            ..Default::default()
        })
        .await
        .unwrap();

    // 5. Drained empty-checkpoint subscription on authoritative scheduler node succeeds!
    let updated = host
        .management
        .update_subscription(UpdateSubscriptionRequest {
            command_id: id(),
            key: Some(key.clone()).into(),
            config_json: serde_json::to_vec(&edited).unwrap(),
            expected_revision: created.revision,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(subscription_revision_counter(updated.revision), 2);
    assert!(
        host.management
            .store
            .read_subscription_ext(SPACE, CAPABLE_PROVIDER, &key.item_id)
            .await
            .unwrap()
            .and_then(|ext| ext.pending_filter_rebind)
            .is_none()
    );

    host.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn checkpoint_filter_rebind_rejects_account_node_parent_and_non_tag_edits() {
    let mut host = TestHost::open().await;
    let meta = capable_metadata();
    host.attach_stub(CAPABLE_PROVIDER, "v1", Some(&meta)).await;
    // Install the empty fixture's schema before the scheduler and the first
    // catalog command race to initialize the same multi-command declaration.
    host.management
        .store
        .library(SPACE)
        .unwrap()
        .catalog()
        .initialize()
        .await
        .unwrap();
    host.management.start_scheduler(SPACE);
    let node = host.management.store.node_id.clone();

    let alice = create_account(&host.management.store, CAPABLE_PROVIDER, "rebind-a").await;
    let bob = create_account(&host.management.store, CAPABLE_PROVIDER, "rebind-b").await;

    let mut draft = base_draft(
        &node,
        CAPABLE_PROVIDER,
        "creator/scope-guard",
        Some(alice.account.id.to_string()),
    );
    draft.config.enabled = false;
    draft.config.filters.include_tags = vec!["alpha".into()];
    let created = host
        .management
        .ensure_subscription(EnsureSubscriptionRequest {
            workspace_id: SPACE.into(),
            command_id: id(),
            draft_json: serde_json::to_vec(&draft).unwrap(),
            ..Default::default()
        })
        .await
        .unwrap();
    let key = created.key.into_option().unwrap();
    host.management
        .seed_subscription_runtime(SeedSubscriptionRuntimeRequest {
            key: Some(key.clone()).into(),
            checkpoint: b"cp-guard".to_vec(),
            ..Default::default()
        })
        .await
        .unwrap();
    let base_cfg = serde_json::from_slice::<SubscriptionDraft>(&created.draft_json)
        .unwrap()
        .config;

    let mut rejected_cases: Vec<(&str, SubscriptionConfig)> = Vec::new();
    let mut change_account = base_cfg.clone();
    change_account.account_ref = Some(bob.account.id.to_string());
    change_account.filters.include_tags = vec!["beta".into()];
    rejected_cases.push(("account_ref+tag", change_account));

    let mut change_node = base_cfg.clone();
    change_node.execution_node_id = "other-node".into();
    change_node.filters.include_tags = vec!["beta".into()];
    rejected_cases.push(("execution_node_id+tag", change_node));

    let mut change_parent = base_cfg.clone();
    change_parent.parent_item_id = Some(id());
    change_parent.filters.include_tags = vec!["beta".into()];
    rejected_cases.push(("parent_item_id+tag", change_parent));

    let mut change_media = base_cfg.clone();
    change_media.filters.media_kinds = vec![MediaKind::Video];
    rejected_cases.push(("media_kinds", change_media));

    let mut change_quality = base_cfg.clone();
    change_quality.filters.video_quality = Some(SubscriptionVideoQuality::Best);
    rejected_cases.push(("video_quality", change_quality));

    let mut change_title = base_cfg.clone();
    change_title.filters.title_include = Some("sketch".into());
    rejected_cases.push(("title_include", change_title));

    let mut change_r18 = base_cfg.clone();
    change_r18.filters.r18 = Some(SubscriptionRating::Only);
    rejected_cases.push(("r18", change_r18));

    let mut change_paid = base_cfg.clone();
    change_paid.filters.paid = Some(SubscriptionPrice::PaidOnly);
    rejected_cases.push(("paid", change_paid));

    for (label, cfg) in rejected_cases {
        let res = host
            .management
            .update_subscription(UpdateSubscriptionRequest {
                command_id: id(),
                key: Some(key.clone()).into(),
                config_json: serde_json::to_vec(&cfg).unwrap(),
                expected_revision: created.revision,
                ..Default::default()
            })
            .await;
        assert!(
            matches!(res, Err(Error::Invalid(_))),
            "expected Error::Invalid for disallowed filter_rebind case {label}, got {res:?}"
        );
        assert!(
            host.management
                .store
                .read_subscription_ext(SPACE, CAPABLE_PROVIDER, &key.item_id)
                .await
                .unwrap()
                .and_then(|ext| ext.pending_filter_rebind)
                .is_none(),
            "rejected case {label} must not persist pending_filter_rebind"
        );
    }

    // Same-account, same-target tag-only edit succeeds!
    let mut tag_only = base_cfg;
    tag_only.filters.include_tags = vec!["alpha".into(), "gamma".into()];
    tag_only.filters.exclude_tags = vec!["wip".into()];
    let ok = host
        .management
        .update_subscription(UpdateSubscriptionRequest {
            command_id: id(),
            key: Some(key.clone()).into(),
            config_json: serde_json::to_vec(&tag_only).unwrap(),
            expected_revision: created.revision,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(subscription_revision_counter(ok.revision), 2);
    assert!(
        host.management
            .store
            .read_subscription_ext(SPACE, CAPABLE_PROVIDER, &key.item_id)
            .await
            .unwrap()
            .and_then(|ext| ext.pending_filter_rebind)
            .is_some()
    );

    host.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn initial_window_edit_recovery_on_replay_and_direct_admission() {
    let now = utc_ms("2026-12-15T10:00:00Z");
    let mut host = TestHost::open_with_time(tempfile::tempdir_in("/tmp").unwrap(), Some(now)).await;
    let meta = capable_metadata();
    host.attach_stub(CAPABLE_PROVIDER, "v1", Some(&meta)).await;
    let node = host.management.store.node_id.clone();

    // 1. Create with HeadOnly, admit (freezing head_only = true), fail before checkpoint.
    let mut draft = base_draft(&node, CAPABLE_PROVIDER, "creator/window-recover", None);
    draft.config.initial_window = Some(SubscriptionInitialWindow::HeadOnly);
    let created = host
        .management
        .ensure_subscription(EnsureSubscriptionRequest {
            workspace_id: SPACE.into(),
            command_id: id(),
            draft_json: serde_json::to_vec(&draft).unwrap(),
            ..Default::default()
        })
        .await
        .unwrap();
    let key = created.key.into_option().unwrap();
    let library = Library::local(host.owner.clone(), SPACE);
    let item = library
        .catalog()
        .subscription(key.item_id.clone())
        .await
        .unwrap();
    let caps =
        meta.subscription_capabilities(SubscriptionKind::PublicIdentity, "creator/window-recover");
    let run1 = host
        .management
        .store
        .admit_subscription(SPACE, &item, "v1", None, caps, now)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        run_start_context(&run1)[SUBSCRIPTION_RUN_CONTEXT_KEY],
        serde_json::json!({ "head_only": true })
    );
    host.management
        .store
        .finish_subscription(
            Some(&item),
            &run1,
            empty_outcome("failed", Some(connectrpc::ErrorCode::Unavailable), None),
            utc_ms("2026-12-15T10:01:00Z"),
        )
        .await
        .unwrap();

    // 2. Edit initial_window from HeadOnly -> CurrentMonth.
    let mut next_cfg = item.subscription.config.clone();
    next_cfg.initial_window = Some(SubscriptionInitialWindow::CurrentMonth);
    let edit_cmd = id();
    let updated = host
        .management
        .update_subscription(UpdateSubscriptionRequest {
            command_id: edit_cmd.clone(),
            key: Some(key.clone()).into(),
            config_json: serde_json::to_vec(&next_cfg).unwrap(),
            expected_revision: created.revision,
            ..Default::default()
        })
        .await
        .unwrap();
    let cleared = host
        .management
        .store
        .read_subscription_ext(SPACE, CAPABLE_PROVIDER, &key.item_id)
        .await
        .unwrap()
        .unwrap();
    assert!(!cleared.initial_window_frozen && !cleared.head_only);

    // Helper to simulate a crash between Catalog commit and subscription-runtime-ext update.
    let stale_head_only = crate::store::records::SubscriptionRuntimeExt {
        version: 1,
        subscription_item_id: key.item_id.clone(),
        workspace_id: SPACE.into(),
        provider_id: CAPABLE_PROVIDER.into(),
        initial_window_frozen: true,
        frozen_initial_window: Some(SubscriptionInitialWindow::HeadOnly),
        initial_after: None,
        head_only: true,
        committed_filters: None,
        pending_filter_rebind: None,
        active_run_proof: None,
        last_credential_pause_id: None,
        last_run_proof: None,
        retained_run_proofs: BTreeMap::new(),
        completed_targets: BTreeMap::new(),
        quarantined_targets: BTreeMap::new(),
        resumable_retry: None,
        active_run_config: None,
    };

    // 3a. Replaying the exact update_subscription command clears the stale head_only ext!
    let tx = host.management.store.begin().await.unwrap();
    crate::store::records::upsert_subscription_ext_in(&tx, &stale_head_only)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    let replayed = host
        .management
        .update_subscription(UpdateSubscriptionRequest {
            command_id: edit_cmd,
            key: Some(key.clone()).into(),
            config_json: serde_json::to_vec(&next_cfg).unwrap(),
            expected_revision: created.revision,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(replayed.revision, updated.revision);
    let healed_replay = host
        .management
        .store
        .read_subscription_ext(SPACE, CAPABLE_PROVIDER, &key.item_id)
        .await
        .unwrap()
        .unwrap();
    assert!(!healed_replay.initial_window_frozen && !healed_replay.head_only);

    // 3b. Even WITHOUT replay, admit_subscription detects stale head_only vs CurrentMonth and re-resolves!
    let tx = host.management.store.begin().await.unwrap();
    crate::store::records::upsert_subscription_ext_in(&tx, &stale_head_only)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    let item_after = library
        .catalog()
        .subscription(key.item_id.clone())
        .await
        .unwrap();
    let run2 = host
        .management
        .store
        .admit_subscription(
            SPACE,
            &item_after,
            "v1",
            None,
            caps,
            utc_ms("2026-12-20T12:00:00Z"),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        run_start_context(&run2)[SUBSCRIPTION_RUN_CONTEXT_KEY],
        serde_json::json!({ "initial_after": "2026-12-01T00:00:00Z" })
    );
    host.management
        .store
        .finish_subscription(
            Some(&item_after),
            &run2,
            empty_outcome("failed", Some(connectrpc::ErrorCode::Unavailable), None),
            utc_ms("2026-12-20T12:01:00Z"),
        )
        .await
        .unwrap();

    // 4. Unrelated interval_secs edit must NOT clear the frozen 2026-12-01 timestamp!
    let mut interval_cfg = item_after.subscription.config.clone();
    interval_cfg.interval_secs = 7200;
    host.management
        .update_subscription(UpdateSubscriptionRequest {
            command_id: id(),
            key: Some(key.clone()).into(),
            config_json: serde_json::to_vec(&interval_cfg).unwrap(),
            expected_revision: item_after.revision,
            ..Default::default()
        })
        .await
        .unwrap();
    let item_jan = library
        .catalog()
        .subscription(key.item_id.clone())
        .await
        .unwrap();
    let run3 = host
        .management
        .store
        .admit_subscription(
            SPACE,
            &item_jan,
            "v1",
            None,
            caps,
            utc_ms("2027-01-10T00:00:00Z"),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        run_start_context(&run3)[SUBSCRIPTION_RUN_CONTEXT_KEY],
        serde_json::json!({ "initial_after": "2026-12-01T00:00:00Z" }),
        "unrelated edit must preserve frozen initial_after across months"
    );

    host.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn inventory_options_and_defaults_resolve_per_concrete_target_prefix() {
    let mut host = TestHost::open().await;
    let multi_meta = ProviderManifestMetadata {
        view: None,
        discovery_stats: false,
        quality_upgrade: false,
        quality_views_only_v2: false,
        diagnostics: Vec::new(),
        subscriptions: Some(ProviderSubscriptionCapabilities {
            targets: vec![
                SubscriptionTargetCapabilities {
                    kind: SubscriptionKind::PublicIdentity,
                    target_prefix: Some("creator/".into()),
                    initial_windows: vec![
                        SubscriptionInitialWindowKind::CurrentMonth,
                        SubscriptionInitialWindowKind::All,
                    ],
                    default_initial_window: Some(SubscriptionInitialWindowKind::CurrentMonth),
                    video_qualities: vec![SubscriptionVideoQuality::Best],
                    filter_rebind: false,
                    author_username: true,
                    retry_scan: false,
                    continuous_history: false,
                    history_target: false,
                    manual_only: false,
                },
                SubscriptionTargetCapabilities {
                    kind: SubscriptionKind::PublicIdentity,
                    target_prefix: Some("creator/live/".into()),
                    initial_windows: vec![SubscriptionInitialWindowKind::HeadOnly],
                    default_initial_window: Some(SubscriptionInitialWindowKind::HeadOnly),
                    video_qualities: Vec::new(),
                    filter_rebind: false,
                    author_username: false,
                    retry_scan: false,
                    continuous_history: false,
                    history_target: false,
                    manual_only: false,
                },
            ],
        }),
    };
    host.attach_stub(CAPABLE_PROVIDER, "v1", Some(&multi_meta))
        .await;
    let node = host.management.store.node_id.clone();

    let alice = create_account(&host.management.store, CAPABLE_PROVIDER, "prefix-a").await;
    let alice_cfg = base_draft(
        &node,
        CAPABLE_PROVIDER,
        "creator/42",
        Some(alice.account.id.to_string()),
    )
    .config;
    host.management
        .store
        .set_inventory_rule(
            &alice,
            "memberships",
            0,
            PublicationRule {
                workspace_id: SPACE.into(),
                identity_namespace: format!("{CAPABLE_PROVIDER}:creator"),
                kind: SubscriptionKind::PublicIdentity,
                mode: ReconciliationMode::Conservative,
                enabled: true,
                paid_only: false,
                include_targets: BTreeSet::new(),
                exclude_targets: BTreeSet::new(),
                subscription: alice_cfg.clone(),
                pull: None,
                auto_cancel: None,
            },
        )
        .await
        .unwrap();

    // 1. Default window resolves per concrete target prefix: creator/42 -> CurrentMonth,
    //    creator/live/7 -> HeadOnly, board/9 -> None!
    let batch = Uuid::now_v7();
    host.management
        .store
        .begin_inventory(batch, p::digest(&batch).unwrap(), &alice, "memberships")
        .await
        .unwrap();
    host.management
        .store
        .stage_inventory_page(
            batch,
            &alice,
            vec![
                make_membership_obs("creator/42", Some("Creator 42"), None),
                make_membership_obs("creator/live/7", Some("Live 7"), None),
                make_membership_obs("board/9", Some("Board 9"), None),
            ],
        )
        .await
        .unwrap();
    host.management
        .store
        .seal_inventory(batch, true, None)
        .await
        .unwrap();
    host.management
        .store
        .apply_inventory_with_metadata(batch, 0, Some(&multi_meta))
        .await
        .unwrap();
    host.management
        .store
        .publish_inventory(batch, &CancellationToken::new())
        .await
        .unwrap();

    let metas = host
        .management
        .store
        .list_inventory_association_meta(&alice.account.id.to_string(), Some("memberships"))
        .await
        .unwrap();
    let window_for = |target: &str| {
        let id = metas
            .iter()
            .find(|m| m.target_key == target)
            .unwrap()
            .item_id
            .clone();
        let owner = host.owner.clone();
        async move {
            Library::local(owner, SPACE)
                .catalog()
                .subscription(id)
                .await
                .unwrap()
                .subscription
                .config
                .initial_window
        }
    };
    assert_eq!(
        window_for("creator/42").await,
        Some(SubscriptionInitialWindow::CurrentMonth)
    );
    assert_eq!(
        window_for("creator/live/7").await,
        Some(SubscriptionInitialWindow::HeadOnly)
    );
    assert_eq!(window_for("board/9").await, None);

    // 2. Explicit initial_window = CurrentMonth is rejected when a concrete target matches
    //    creator/live/ (which only supports HeadOnly)!
    let bob = create_account(&host.management.store, CAPABLE_PROVIDER, "prefix-b").await;
    let mut bob_cfg = base_draft(
        &node,
        CAPABLE_PROVIDER,
        "creator/live/99",
        Some(bob.account.id.to_string()),
    )
    .config;
    bob_cfg.initial_window = Some(SubscriptionInitialWindow::CurrentMonth);
    host.management
        .store
        .set_inventory_rule(
            &bob,
            "memberships",
            0,
            PublicationRule {
                workspace_id: SPACE.into(),
                identity_namespace: format!("{CAPABLE_PROVIDER}:creator"),
                kind: SubscriptionKind::PublicIdentity,
                mode: ReconciliationMode::Conservative,
                enabled: true,
                paid_only: false,
                include_targets: BTreeSet::new(),
                exclude_targets: BTreeSet::new(),
                subscription: bob_cfg,
                pull: None,
                auto_cancel: None,
            },
        )
        .await
        .unwrap();
    let batch_b = Uuid::now_v7();
    host.management
        .store
        .begin_inventory(batch_b, p::digest(&batch_b).unwrap(), &bob, "memberships")
        .await
        .unwrap();
    host.management
        .store
        .stage_inventory_page(
            batch_b,
            &bob,
            vec![make_membership_obs(
                "creator/live/99",
                Some("Live 99"),
                None,
            )],
        )
        .await
        .unwrap();
    host.management
        .store
        .seal_inventory(batch_b, true, None)
        .await
        .unwrap();
    assert!(matches!(
        host.management
            .store
            .apply_inventory_with_metadata(batch_b, 0, Some(&multi_meta))
            .await,
        Err(Error::Catalog(_) | Error::Invalid(_))
    ));

    host.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn browser_credential_refresh_rejects_reserved_subscription_run_before_commit() {
    use serde_json::json;
    use trove_browser_contract::{CredentialRefresh, rules::Declaration};

    let host = TestHost::open().await;
    let provider = "trove.reserved-fixture";
    let account_id = id();
    host.management
        .store
        .mutate(Mutation {
            command_id: id(),
            record: Some(Record {
                value: Some(record::Value::Account(
                    Account {
                        id: account_id.clone(),
                        provider: provider.into(),
                        remote_id: "browser-reserved".into(),
                        label: "Browser Reserved".into(),
                        enabled: true,
                        ..Default::default()
                    }
                    .into(),
                )),
                ..Default::default()
            })
            .into(),
            ..Default::default()
        })
        .await
        .unwrap();

    let declaration: Declaration = serde_json::from_value(json!({
        "version": 1,
        "provider": provider,
        "collection": {
            "page_scopes": [
                {"origin": "https://reserved.example", "include_subdomains": false}
            ],
            "collector": {
                "capability": "cookies_v1",
                "parameters": {"root": "reserved.example", "names": ["session"]}
            },
            "fields": [
                {
                    "id": "cookie",
                    "source": {"kind": "cookie_header"},
                    "required": true,
                    "validation": {
                        "kind": "cookie",
                        "required": ["session"],
                        "allowed": ["session"],
                        "token_values": true
                    }
                }
            ]
        },
        "context": {
            "initial": {"version": 1},
            "guards": [
                {"kind": "equals", "path": ["version"], "value": 1}
            ],
            "replace": [
                {
                    "path": [SUBSCRIPTION_RUN_CONTEXT_KEY],
                    "value": {
                        "kind": "object",
                        "fields": {
                            "cookie": {"kind": "field", "id": "cookie"}
                        }
                    },
                    "if_absent": false
                }
            ]
        }
    }))
    .unwrap();
    let rule_ref = declaration.rule_ref("fixture-v1").unwrap();
    let validated = declaration.validate().unwrap();
    let now = trove_browser_contract::unix_ms().unwrap();
    let envelope = json!({
        "version": 1,
        "request_id": id(),
        "session_id": id(),
        "provider": provider,
        "origin": "https://reserved.example",
        "captured_at_ms": now,
        "expires_at_ms": now + 60_000,
        "rule_ref": rule_ref,
        "materials": [
            {"id": "cookie", "value": {"kind": "text", "value": "session=fixture-token"}}
        ]
    });
    let refresh_bytes = serde_json::to_vec(&envelope).unwrap();
    let refresh = CredentialRefresh::parse(&refresh_bytes, now).unwrap();
    let req = RefreshBrowserCredentialRequest {
        account_id: account_id.clone(),
        expected_node_id: host.management.store.node_id.clone(),
        expected_account_revision: 1,
        expected_credential_revision: 0,
        refresh_json: refresh_bytes,
        ..Default::default()
    };

    assert!(matches!(
        host.management
            .store
            .refresh_browser_credential(&req, &validated, &refresh)
            .await,
        Err(Error::Invalid(_))
    ));
    let binding = host
        .management
        .store
        .prepare_browser_credential(&account_id)
        .await
        .unwrap();
    assert_eq!(
        binding.credential.into_option().unwrap().phase.as_known(),
        Some(CredentialPhase::Missing),
        "rejected browser credential must never commit to account_private"
    );

    host.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ensure_subscription_idempotent_replay_independent_of_plugin_registration() {
    let mut host = TestHost::open().await;
    let meta = capable_metadata();
    let node = host.management.store.node_id.clone();

    // Case A: Created WITH capable plugin attached (applies default CurrentMonth),
    //         replayed AFTER plugin is absent (reopen without attach_stub).
    host.attach_stub(CAPABLE_PROVIDER, "v1", Some(&meta)).await;
    let draft_a = base_draft(&node, CAPABLE_PROVIDER, "creator/replay-a", None);
    let cmd_a = id();
    let created_a = host
        .management
        .ensure_subscription(EnsureSubscriptionRequest {
            workspace_id: SPACE.into(),
            command_id: cmd_a.clone(),
            draft_json: serde_json::to_vec(&draft_a).unwrap(),
            ..Default::default()
        })
        .await
        .unwrap();
    let saved_a: SubscriptionDraft = serde_json::from_slice(&created_a.draft_json).unwrap();
    assert_eq!(
        saved_a.config.initial_window,
        Some(SubscriptionInitialWindow::CurrentMonth)
    );

    // Reopen WITHOUT attaching CAPABLE_PROVIDER!
    let root = host.close().await;
    let mut host = TestHost::open_in(root).await;
    let replayed_a = host
        .management
        .ensure_subscription(EnsureSubscriptionRequest {
            workspace_id: SPACE.into(),
            command_id: cmd_a,
            draft_json: serde_json::to_vec(&draft_a).unwrap(),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(replayed_a.revision, created_a.revision);
    assert_eq!(replayed_a.draft_json, created_a.draft_json);

    // Case B: Created WITHOUT plugin attached (initial_window remains None),
    //         replayed AFTER capable plugin declaring CurrentMonth default is attached!
    let draft_b = base_draft(&node, CAPABLE_PROVIDER, "creator/replay-b", None);
    let cmd_b = id();
    let created_b = host
        .management
        .ensure_subscription(EnsureSubscriptionRequest {
            workspace_id: SPACE.into(),
            command_id: cmd_b.clone(),
            draft_json: serde_json::to_vec(&draft_b).unwrap(),
            ..Default::default()
        })
        .await
        .unwrap();
    let saved_b: SubscriptionDraft = serde_json::from_slice(&created_b.draft_json).unwrap();
    assert_eq!(saved_b.config.initial_window, None);

    host.attach_stub(CAPABLE_PROVIDER, "v1", Some(&meta)).await;
    let replayed_b = host
        .management
        .ensure_subscription(EnsureSubscriptionRequest {
            workspace_id: SPACE.into(),
            command_id: cmd_b,
            draft_json: serde_json::to_vec(&draft_b).unwrap(),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(replayed_b.revision, created_b.revision);
    assert_eq!(replayed_b.draft_json, created_b.draft_json);

    host.close().await;
}

#[tokio::test]
async fn inventory_poll_drains_a_superseded_mirror_pause_without_changing_the_subscription() {
    use crate::store::records::{self, PendingInventoryEffect, PendingInventoryEffectPayload};

    let host = TestHost::open().await;
    let store = &host.management.store;
    store
        .background_auto_cancel_paused
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let library = store.library(SPACE).unwrap();
    let catalog = library.catalog();
    catalog.initialize().await.unwrap();
    let account_id = id();
    let draft = base_draft(
        &store.node_id,
        CAPABLE_PROVIDER,
        "creator/one",
        Some(account_id.clone()),
    );
    let item = catalog.ensure_subscription(id(), draft).await.unwrap();
    let effect = PendingInventoryEffect {
        version: 1,
        effect_key: records::pending_mirror_pause_key(SPACE, &item.item_id, item.revision),
        payload: PendingInventoryEffectPayload::MirrorPause {
            workspace_id: SPACE.into(),
            provider_id: CAPABLE_PROVIDER.into(),
            account_id,
            item_id: item.item_id.clone(),
            expected_config_revision: item.revision,
        },
    };
    let writer = store.begin().await.unwrap();
    ManagementStore::lock(&writer).await.unwrap();
    records::upsert_pending_effect_in(&writer, &effect)
        .await
        .unwrap();
    writer.commit().await.unwrap();
    let mut config = item.subscription.config;
    config.interval_secs += 1;
    let edited = catalog
        .update_subscription(id(), item.item_id.clone(), item.revision, config, false)
        .await
        .unwrap();

    host.management.poll_auto_cancel_tick().await.unwrap();
    assert!(
        store
            .list_pending_inventory_effects(None)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(catalog.subscription(item.item_id).await.unwrap(), edited);
    host.close().await;
}

#[tokio::test]
async fn idle_polls_auto_cancel_while_the_sqlite_writer_is_busy() {
    use crate::{account_inventory::auto_cancel::AUTO_CANCEL_LEAD_MS, store::records};

    let now = 100_000_000;
    let host = TestHost::open_with_time(tempfile::tempdir_in("/tmp").unwrap(), Some(now)).await;
    let store = &host.management.store;
    store
        .background_auto_cancel_paused
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let mut reservation = InventoryAutoCancelReservation {
        workspace_id: SPACE.into(),
        account_id: id(),
        provider_id: CAPABLE_PROVIDER.into(),
        artifact: "v1".into(),
        remote_account_key: "fixture".into(),
        target_key: "creator/one".into(),
        plan_key: "monthly".into(),
        billing_cycle_at_ms: now + AUTO_CANCEL_LEAD_MS + 1,
        credential_revision: 1,
        ..Default::default()
    };
    store
        .upsert_inventory_auto_cancel(SPACE, &reservation)
        .await
        .unwrap();
    let writer = store.begin().await.unwrap();
    ManagementStore::lock(&writer).await.unwrap();
    reservation.billing_cycle_at_ms = now;
    records::upsert_inventory_auto_cancel_in(&writer, SPACE, &reservation)
        .await
        .unwrap();
    let result = tokio::time::timeout(
        Duration::from_secs(2),
        host.management.poll_auto_cancel_tick(),
    )
    .await;
    writer.commit().await.unwrap();
    assert_eq!(result.expect("idle auto-cancel poll").unwrap().checked, 0);
    let report = host.management.poll_auto_cancel_tick().await.unwrap();
    assert_eq!(
        (report.checked, report.revoked, report.cancels_sent),
        (1, 1, 0)
    );
    host.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn inventory_auto_cancel_keys_distinct_targets_sharing_plan_and_cycle() {
    let fixture = TestStore::open().await;
    let account = create_account(&fixture.store, CAPABLE_PROVIDER, "acct-cancel").await;
    let cycle = utc_ms("2027-03-01T00:00:00Z");

    let r1 = InventoryAutoCancelReservation {
        version: 1,
        account_id: account.account.id.to_string(),
        provider_id: CAPABLE_PROVIDER.into(),
        artifact: account.provider.artifact.clone(),
        remote_account_key: "acct-cancel".into(),
        target_key: "creator/10".into(),
        plan_key: "monthly".into(),
        billing_cycle_at_ms: cycle,
        credential_revision: 1,
        subscription_item_id: None,
        expected_config_fingerprint: None,
        cancellation_effect: Some("keep_access_until_expiry".into()),
        reason_id: Some("completed".into()),
        confirm_command_id: None,
        state: AutoCancelState::Scheduled,
        ..Default::default()
    };
    let mut r2 = r1.clone();
    r2.target_key = "creator/11".into();
    r2.state = AutoCancelState::PendingVerification;

    fixture
        .store
        .upsert_inventory_auto_cancel(SPACE, &r1)
        .await
        .unwrap();
    fixture
        .store
        .upsert_inventory_auto_cancel(SPACE, &r2)
        .await
        .unwrap();

    assert_eq!(
        fixture
            .store
            .read_inventory_auto_cancel(
                SPACE,
                CAPABLE_PROVIDER,
                &r1.account_id,
                "creator/10",
                "monthly",
                cycle,
            )
            .await
            .unwrap(),
        Some(r1.clone())
    );
    assert_eq!(
        fixture
            .store
            .read_inventory_auto_cancel(
                SPACE,
                CAPABLE_PROVIDER,
                &r2.account_id,
                "creator/11",
                "monthly",
                cycle,
            )
            .await
            .unwrap(),
        Some(r2.clone())
    );

    // Offline schema validator accepts both target-scoped keys.
    let url = fixture.url.clone();
    let root = fixture.close().await;
    let offline = Store::open(&url).await.unwrap();
    ManagementStore::check_offline(offline.connection())
        .await
        .unwrap();
    offline.close().await.unwrap();

    // Deleting creator/10 leaves creator/11 intact.
    let reopened = TestStore::open_in(root).await;
    reopened
        .store
        .delete_inventory_auto_cancel(
            SPACE,
            CAPABLE_PROVIDER,
            &r1.account_id,
            "creator/10",
            "monthly",
            cycle,
        )
        .await
        .unwrap();
    assert!(
        reopened
            .store
            .read_inventory_auto_cancel(
                SPACE,
                CAPABLE_PROVIDER,
                &r1.account_id,
                "creator/10",
                "monthly",
                cycle,
            )
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        reopened
            .store
            .read_inventory_auto_cancel(
                SPACE,
                CAPABLE_PROVIDER,
                &r2.account_id,
                "creator/11",
                "monthly",
                cycle,
            )
            .await
            .unwrap(),
        Some(r2)
    );
    reopened.close().await;
}

#[tokio::test]
async fn credential_pause_replaces_changed_artifacts_including_interrupted_retries() {
    use crate::store::entities::subscription_run as runs;
    use weft_ingest::jobs::{FailureKind, IncrementalDiscovery, JobFailure};

    for (interrupted, artifact) in [(false, "v2"), (true, "v2"), (false, "v1")] {
        let mut host = TestHost::open().await;
        host.attach_stub(CAPABLE_PROVIDER, "v1", None).await;
        let store = &host.management.store;
        let account = create_account(store, CAPABLE_PROVIDER, "retry")
            .await
            .account
            .id
            .to_string();
        let draft = base_draft(
            &store.node_id,
            CAPABLE_PROVIDER,
            "creator/retry",
            Some(account.clone()),
        );
        let entry = host
            .management
            .ensure_subscription(EnsureSubscriptionRequest {
                workspace_id: SPACE.into(),
                command_id: id(),
                draft_json: serde_json::to_vec(&draft).unwrap(),
                ..Default::default()
            })
            .await
            .unwrap();
        let key = entry.key.into_option().unwrap();
        let item = store
            .library(SPACE)
            .unwrap()
            .catalog()
            .subscription(key.item_id.clone())
            .await
            .unwrap();
        let now = store.now_ms();
        let run = store
            .admit_subscription(SPACE, &item, "v1", None, None, now)
            .await
            .unwrap()
            .unwrap();
        let jobs = host._ingest.jobs();
        let job_key = crate::store::job_key(&run.command_id).unwrap();
        let claim = jobs
            .claim(&job_key, &store.node_id, "fixture", 60_000)
            .await
            .unwrap();
        jobs.fail(
            &claim,
            JobFailure {
                kind: FailureKind::Authentication,
                operation: "discover".into(),
                detail: "1".into(),
            },
        )
        .await
        .unwrap();
        let mut outcome = empty_outcome(
            "failed",
            Some(connectrpc::ErrorCode::Unauthenticated),
            Some(b"head".to_vec()),
        );
        outcome.paused_credential_revision = Some(1);
        outcome.files.failed.insert("hole".into());
        if !interrupted && artifact == "v2" {
            outcome.retry_after_ms = 900_000;
        }
        store
            .finish_subscription(Some(&item), &run, outcome, now)
            .await
            .unwrap();

        let mut host = TestHost::open_in(host.close().await).await;
        if !interrupted {
            host.attach_stub(CAPABLE_PROVIDER, artifact, None).await;
        }
        let management = &host.management;
        management
            .check_subscription_for_test(SPACE, &key.item_id)
            .await
            .unwrap();
        let paused = management.get_subscription(key.clone()).await.unwrap();
        assert_eq!(paused.runtime.paused_reason.as_deref(), Some("credentials"));
        assert_eq!(
            paused.runtime.active_command_id.as_ref(),
            Some(&run.command_id)
        );

        management
            .store
            .put_credential(&account, 1, br#"{"version":2}"#.to_vec(), &id())
            .await
            .unwrap();
        if interrupted {
            // Resume while the plugin is absent, then restart before the claim.
            management
                .check_subscription_for_test(SPACE, &key.item_id)
                .await
                .unwrap();
            let retry = runs::Entity::find_by_id(&run.command_id)
                .one(&management.store.connection)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(retry.state, "retrying");
            assert!(retry.finished_at_ms.is_none());
            let deleted = management
                .store
                .delete_credential(&account, 2, &id())
                .await
                .unwrap();
            host = TestHost::open_in(host.close().await).await;
            host.attach_stub(CAPABLE_PROVIDER, artifact, None).await;
            let management = &host.management;
            for _ in 0..2 {
                management
                    .check_subscription_for_test(SPACE, &key.item_id)
                    .await
                    .unwrap();
                let blocked = management.get_subscription(key.clone()).await.unwrap();
                assert_eq!(blocked.runtime, paused.runtime);
                let history = runs::Entity::find()
                    .all(&management.store.connection)
                    .await
                    .unwrap();
                assert_eq!(history.len(), 1);
                assert_eq!(history[0].state, "failed");
                assert!(history[0].finished_at_ms.is_none());
            }
            management
                .store
                .restore_credential(
                    &account,
                    deleted.revision,
                    br#"{"version":4}"#.to_vec(),
                    &id(),
                )
                .await
                .unwrap();
        }
        let management = &host.management;
        let store = &management.store;
        management
            .check_subscription_for_test(SPACE, &key.item_id)
            .await
            .unwrap();
        let old = runs::Entity::find_by_id(&run.command_id)
            .one(&store.connection)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(old.state, "failed");
        let finished = old.finished_at_ms.unwrap();
        if artifact == "v1" {
            // The stub fails discovery on the original command after a successful claim.
            assert_ne!(
                old.error,
                Some(connectrpc::ErrorCode::Unauthenticated.grpc_code() as i32)
            );
            assert_eq!(
                runs::Entity::find().all(&store.connection).await.unwrap(),
                [old]
            );
            host.close().await;
            continue;
        }
        assert_eq!(
            old.error,
            Some(connectrpc::ErrorCode::Unauthenticated.grpc_code() as i32)
        );
        let after = management.get_subscription(key.clone()).await.unwrap();
        assert_eq!(after.draft_json, paused.draft_json);
        assert_eq!(after.runtime.checkpoint, b"head");
        assert_eq!(after.runtime.retry_keys, ["hole"]);
        assert!(after.runtime.active_command_id.is_none());
        assert!(after.runtime.paused_reason.is_none());
        let fresh = if interrupted {
            management
                .check_subscription_for_test(SPACE, &key.item_id)
                .await
                .unwrap();
            runs::Entity::find()
                .filter(runs::Column::CommandId.ne(&run.command_id))
                .one(&store.connection)
                .await
                .unwrap()
                .unwrap()
        } else {
            let due = finished + 900_000;
            assert_eq!(after.runtime.next_check_at_ms, Some(due));
            assert!(
                store
                    .admit_subscription(SPACE, &item, "v2", None, None, due - 1)
                    .await
                    .unwrap()
                    .is_none()
            );
            store
                .admit_subscription(SPACE, &item, "v2", None, None, due)
                .await
                .unwrap()
                .unwrap()
        };
        assert_ne!(fresh.command_id, run.command_id);
        let request = store.binding(&fresh.command_id).await.unwrap().request;
        assert_eq!(request.artifact, "v2");
        assert_eq!(
            request.incremental,
            Some(IncrementalDiscovery::Checkpoint(b"head".to_vec()))
        );
        assert_eq!(
            run_start_context(&fresh)["retry_keys"],
            serde_json::json!(["hole"])
        );
        host.close().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn scheduler_reclaims_settled_subscription_stages_and_preserves_credential_pause() {
    use weft_ingest::jobs::{
        DiscoveryPage, FailureKind, JobFailure, SourceTarget, publish_job_target,
    };

    let mut host = TestHost::open().await;
    let meta = capable_metadata();
    host.attach_stub(CAPABLE_PROVIDER, "v1", Some(&meta)).await;
    let node = host.management.store.node_id.clone();

    let create_account = |store: &ManagementStore, remote: &str| {
        let store = store.clone();
        let remote = remote.to_owned();
        async move {
            let acct_id = id();
            store
                .mutate(Mutation {
                    command_id: id(),
                    record: Some(Record {
                        value: Some(record::Value::Account(
                            Account {
                                id: acct_id.clone(),
                                provider: CAPABLE_PROVIDER.into(),
                                remote_id: remote,
                                label: "Stage Reclaim Account".into(),
                                enabled: true,
                                ..Default::default()
                            }
                            .into(),
                        )),
                        ..Default::default()
                    })
                    .into(),
                    ..Default::default()
                })
                .await
                .unwrap();
            store
                .put_credential(
                    &acct_id,
                    0,
                    br#"{"version":1,"cookie":"session=stage-reclaim"}"#.to_vec(),
                    &id(),
                )
                .await
                .unwrap();
            acct_id
        }
    };

    let acct_a = create_account(&host.management.store, "acct-a").await;
    let acct_b = create_account(&host.management.store, "acct-b").await;

    let stage_failed_run = |host: &TestHost,
                            command_id: &str,
                            stage_name: &str,
                            stage_bytes: usize,
                            failure: JobFailure| {
        let jobs = host._ingest.jobs().clone();
        let platform = host.platform.clone();
        let node = host.management.store.node_id.clone();
        let staging_root = host._root.path().join("staging");
        let command_id = command_id.to_owned();
        let stage_name = stage_name.to_owned();
        async move {
            let key = crate::store::job_key(&command_id).unwrap();
            let claim = jobs
                .claim(&key, &node, "test-worker", 60_000)
                .await
                .unwrap();
            let root = jobs
                .record_root(
                    &claim,
                    SourceTarget {
                        id: "creator/stage".into(),
                        name: "creator".into(),
                        directory: true,
                        version: "v1".into(),
                        size: None,
                        public_metadata: vec![],
                    },
                )
                .await
                .unwrap();
            jobs.pin_publication(&claim, &root.key).await.unwrap();
            jobs.prepare(&claim, &root.key, None).await.unwrap();
            publish_job_target(&platform, &claim, &root.key)
                .await
                .unwrap();
            let file = jobs
                .record_page(
                    &claim,
                    &root.key,
                    &[],
                    DiscoveryPage {
                        targets: &[SourceTarget {
                            id: format!("file-{stage_name}"),
                            name: "video.mp4".into(),
                            directory: false,
                            version: "v1".into(),
                            size: Some(stage_bytes as u64),
                            public_metadata: vec![],
                        }],
                        ..Default::default()
                    },
                )
                .await
                .unwrap()
                .pop()
                .unwrap();
            jobs.pin_publication(&claim, &file.key).await.unwrap();
            jobs.start_staging(&claim, &file.key, &stage_name)
                .await
                .unwrap();
            jobs.progress(&claim, &file.key, &stage_name, stage_bytes as u64)
                .await
                .unwrap();
            let part = staging_root.join(&stage_name);
            std::fs::write(&part, vec![0xCD; stage_bytes]).unwrap();
            std::fs::write(part.with_extension("chunks"), b"chunks").unwrap();
            jobs.fail(&claim, failure).await.unwrap();
        }
    };

    // --- Part 1: Terminal provider failure settles and reclaims staging immediately ---
    let draft_fail = base_draft(&node, CAPABLE_PROVIDER, "creator/terminal-fail", None);
    let entry_fail = host
        .management
        .ensure_subscription(EnsureSubscriptionRequest {
            workspace_id: SPACE.into(),
            command_id: id(),
            draft_json: serde_json::to_vec(&draft_fail).unwrap(),
            ..Default::default()
        })
        .await
        .unwrap();
    let fail_sub_id = entry_fail.key.into_option().unwrap().item_id;
    let library = Library::local(host.owner.clone(), SPACE);
    let fail_item = library
        .catalog()
        .subscription(fail_sub_id.clone())
        .await
        .unwrap();
    let caps =
        meta.subscription_capabilities(SubscriptionKind::PublicIdentity, "creator/terminal-fail");
    let run_fail = host
        .management
        .store
        .admit_subscription(
            SPACE,
            &fail_item,
            "v1",
            None,
            caps,
            host.management.store.now_ms(),
        )
        .await
        .unwrap()
        .unwrap();
    let fail_stage = format!("{}.part", Uuid::now_v7());
    stage_failed_run(
        &host,
        &run_fail.command_id,
        &fail_stage,
        2048,
        JobFailure {
            kind: FailureKind::Provider,
            operation: "download".into(),
            detail: "permanent error".into(),
        },
    )
    .await;

    // Reopen so IngestRuntime loads the unsealed stage into Staging::reservations.
    let root = host.close().await;
    let mut host = TestHost::open_in(root).await;
    host.attach_stub(CAPABLE_PROVIDER, "v1", Some(&meta)).await;
    let staging_root = host._root.path().join("staging");
    assert_eq!(host._ingest.reserved_staging_bytes(), 2048);
    assert!(staging_root.join(&fail_stage).exists());

    // check_subscription settles the terminal failure and reclaims the stage file live.
    host.management
        .check_subscription_for_test(SPACE, &fail_sub_id)
        .await
        .unwrap();
    assert_eq!(host._ingest.reserved_staging_bytes(), 0);
    assert!(!staging_root.join(&fail_stage).exists());
    assert!(
        !staging_root
            .join(&fail_stage)
            .with_extension("chunks")
            .exists()
    );

    // --- Part 2: Credential pause keeps stage; account rebind settles & reclaims ---
    let mut draft_auth = base_draft(&node, CAPABLE_PROVIDER, "creator/auth-pause", None);
    draft_auth.config.account_ref = Some(acct_a.clone());
    let entry_auth = host
        .management
        .ensure_subscription(EnsureSubscriptionRequest {
            workspace_id: SPACE.into(),
            command_id: id(),
            draft_json: serde_json::to_vec(&draft_auth).unwrap(),
            ..Default::default()
        })
        .await
        .unwrap();
    let auth_sub_id = entry_auth.key.into_option().unwrap().item_id;
    let library = Library::local(host.owner.clone(), SPACE);
    let auth_item = library
        .catalog()
        .subscription(auth_sub_id.clone())
        .await
        .unwrap();
    let run_auth = host
        .management
        .store
        .admit_subscription(
            SPACE,
            &auth_item,
            "v1",
            None,
            caps,
            host.management.store.now_ms(),
        )
        .await
        .unwrap()
        .unwrap();
    let auth_stage = format!("{}.part", Uuid::now_v7());
    stage_failed_run(
        &host,
        &run_auth.command_id,
        &auth_stage,
        1536,
        JobFailure {
            kind: FailureKind::Authentication,
            operation: "pull".into(),
            detail: "1".into(),
        },
    )
    .await;

    // Reopen so IngestRuntime loads the unsealed stage into Staging::reservations.
    let root = host.close().await;
    let mut host = TestHost::open_in(root).await;
    host.attach_stub(CAPABLE_PROVIDER, "v1", Some(&meta)).await;
    let staging_root = host._root.path().join("staging");
    assert_eq!(host._ingest.reserved_staging_bytes(), 1536);

    // First check_subscription pauses for credentials: stage MUST be preserved for retry!
    host.management
        .check_subscription_for_test(SPACE, &auth_sub_id)
        .await
        .unwrap();
    assert_eq!(host._ingest.reserved_staging_bytes(), 1536);
    assert!(staging_root.join(&auth_stage).exists());
    assert!(
        staging_root
            .join(&auth_stage)
            .with_extension("chunks")
            .exists()
    );

    // Rebind the subscription to acct_b with a filter that the re-attached legacy plugin
    // rejects during admit_subscription, proving leave_credential_pause(..., false) STILL
    // reclaims the abandoned stage even when post-pause admission returns Err!
    let root = host.close().await;
    let mut host = TestHost::open_in(root).await;
    host.attach_stub(CAPABLE_PROVIDER, "v1", None).await;
    let staging_root = host._root.path().join("staging");
    assert_eq!(host._ingest.reserved_staging_bytes(), 1536);
    let library = Library::local(host.owner.clone(), SPACE);
    let auth_item = library
        .catalog()
        .subscription(auth_sub_id.clone())
        .await
        .unwrap();
    let mut next_cfg = auth_item.subscription.config.clone();
    next_cfg.account_ref = Some(acct_b.clone());
    next_cfg.filters.video_quality = Some(SubscriptionVideoQuality::Best);
    library
        .catalog()
        .update_subscription(
            id(),
            auth_sub_id.clone(),
            auth_item.revision,
            next_cfg,
            false,
        )
        .await
        .unwrap();

    assert!(
        host.management
            .check_subscription_for_test(SPACE, &auth_sub_id)
            .await
            .is_err(),
        "admit_subscription should fail against legacy plugin without filter capabilities"
    );
    assert_eq!(host._ingest.reserved_staging_bytes(), 0);
    assert!(!staging_root.join(&auth_stage).exists());
    assert!(
        !staging_root
            .join(&auth_stage)
            .with_extension("chunks")
            .exists()
    );

    // --- Part 3: Explicit clear_credential_pause settles & reclaims local stage without revision bump ---
    let mut draft_unlock = base_draft(&node, CAPABLE_PROVIDER, "creator/unlock-reclaim", None);
    draft_unlock.config.account_ref = Some(acct_a.clone());
    let entry_unlock = host
        .management
        .ensure_subscription(EnsureSubscriptionRequest {
            workspace_id: SPACE.into(),
            command_id: id(),
            draft_json: serde_json::to_vec(&draft_unlock).unwrap(),
            ..Default::default()
        })
        .await
        .unwrap();
    let unlock_key = entry_unlock.key.into_option().unwrap();
    let unlock_item = library
        .catalog()
        .subscription(unlock_key.item_id.clone())
        .await
        .unwrap();
    let run_unlock = host
        .management
        .store
        .admit_subscription(
            SPACE,
            &unlock_item,
            "v1",
            None,
            None,
            host.management.store.now_ms(),
        )
        .await
        .unwrap()
        .unwrap();
    let unlock_stage = format!("{}.part", Uuid::now_v7());
    stage_failed_run(
        &host,
        &run_unlock.command_id,
        &unlock_stage,
        2048,
        JobFailure {
            kind: FailureKind::Authentication,
            operation: "pull".into(),
            detail: "1".into(),
        },
    )
    .await;

    let root = host.close().await;
    let mut host = TestHost::open_in(root).await;
    host.attach_stub(CAPABLE_PROVIDER, "v1", Some(&meta)).await;
    let staging_root = host._root.path().join("staging");
    assert_eq!(host._ingest.reserved_staging_bytes(), 2048);

    // Pause for credentials -> stage preserved while paused.
    host.management
        .check_subscription_for_test(SPACE, &unlock_key.item_id)
        .await
        .unwrap();
    assert_eq!(host._ingest.reserved_staging_bytes(), 2048);
    assert!(staging_root.join(&unlock_stage).exists());

    // Explicit clear_credential_pause settles the failed run, reclaims the stage,
    // and schedules a fresh check without needing a credential revision bump.
    let cleared = host
        .management
        .set_subscription_enabled(SetSubscriptionEnabledRequest {
            command_id: id(),
            key: Some(unlock_key.clone()).into(),
            enabled: true,
            clear_credential_pause: true,
            ..Default::default()
        })
        .await
        .unwrap();
    let cleared_rt = cleared.runtime.into_option().unwrap();
    assert!(cleared_rt.paused_reason.is_none());
    assert!(cleared_rt.active_command_id.is_none());
    assert!(cleared_rt.next_check_at_ms.is_some());
    assert_eq!(host._ingest.reserved_staging_bytes(), 0);
    assert!(!staging_root.join(&unlock_stage).exists());
    assert!(
        !staging_root
            .join(&unlock_stage)
            .with_extension("chunks")
            .exists()
    );

    host.close().await;
}

async fn record_pull_root(manager: &Management, claim: &weft_ingest::jobs::JobClaim) {
    let root = weft_ingest::jobs::SourceTarget {
        id: claim.snapshot().request.source.clone(),
        name: "root".into(),
        version: "1".into(),
        directory: true,
        size: None,
        public_metadata: Vec::new(),
    };
    manager
        .record_subscription_pull(
            &claim.lease_proof(),
            crate::subscription_pull::PullUpdate::Root(root),
        )
        .await
        .unwrap();
}

async fn finish_empty_pull(manager: &Management, claim: &weft_ingest::jobs::JobClaim) {
    use crate::subscription_pull::{PullUpdate, PullWork};
    let proof = claim.lease_proof();
    let PullWork::Directory {
        target, root: true, ..
    } = manager.next_subscription_pull_work(&proof).await.unwrap()
    else {
        panic!("expected discovery to continue from the recorded root");
    };
    manager
        .record_subscription_pull(
            &proof,
            PullUpdate::Page {
                directory: target.key(),
                cursor: Vec::new(),
                next_cursor: Vec::new(),
                targets: Vec::new(),
                candidate_checkpoint: b"pull-head".to_vec(),
                confirmed_skips: 0,
                skip_counts: Default::default(),
                checkpoints: Vec::new(),
            },
        )
        .await
        .unwrap();
    manager.complete_subscription_pull(&proof).await.unwrap();
}

#[tokio::test]
async fn pull_retry_after_fences_reclaim_across_restart_and_preserves_the_frontier() {
    use crate::subscription_pull::{PullClaim, PullUpdate};
    use connectrpc::ErrorCode;
    use weft_ingest::jobs::{FailureKind, JobError};

    let node = "remote-pull-worker";
    let now = utc_ms("2026-05-01T00:00:00Z");
    let wait = |wait_ms| PullUpdate::RetryAfter {
        wait_ms,
        code: ErrorCode::Unavailable.grpc_code() as i32,
        credential_revision: None,
    };
    for anonymous in [false, true] {
        let root = tempfile::tempdir_in("/tmp").unwrap();
        let host = TestHost::open_with_time(root, Some(now)).await;
        let m = &host.management;
        let account = if anonymous {
            None
        } else {
            Some(
                create_account(&m.store, CAPABLE_PROVIDER, "held")
                    .await
                    .account
                    .id
                    .to_string(),
            )
        };
        let draft = base_draft(node, CAPABLE_PROVIDER, "creator/held", account.clone());
        let entry = m
            .ensure_subscription(EnsureSubscriptionRequest {
                command_id: id(),
                workspace_id: SPACE.into(),
                draft_json: serde_json::to_vec(&draft).unwrap(),
                ..Default::default()
            })
            .await
            .unwrap();
        let item = m
            .store
            .library(SPACE)
            .unwrap()
            .catalog()
            .subscription(entry.key.into_option().unwrap().item_id)
            .await
            .unwrap();
        m.store
            .admit_subscription(
                SPACE,
                &item,
                "v1",
                None,
                None,
                entry.runtime.next_check_at_ms.unwrap(),
            )
            .await
            .unwrap()
            .unwrap();
        let PullClaim::Assigned((_, _, claim)) = m
            .claim_subscription_pull(node, SPACE, "", None)
            .await
            .unwrap()
        else {
            panic!("missing initial assignment");
        };
        record_pull_root(m, &claim).await;
        let proof = claim.lease_proof();
        for delay in [0, -1, 86_400_001] {
            assert!(matches!(
                m.record_subscription_pull(&proof, wait(delay)).await,
                Err(Error::Invalid(_))
            ));
        }
        let mut wrong = proof.clone();
        wrong.attempt += 1;
        assert!(matches!(
            m.record_subscription_pull(&wrong, wait(600_000)).await,
            Err(Error::Job(JobError::LeaseLost))
        ));
        // A valid bearer proof cannot substitute for the active frozen binding.
        use crate::store::entities::subscription_runtime as states;
        use sea_orm::sea_query::Expr;
        let bind = async |command: Option<String>| {
            states::Entity::update_many()
                .col_expr(states::Column::ActiveCommandId, Expr::val(command))
                .filter(states::Column::SubscriptionItemId.eq(&item.item_id))
                .exec(&m.store.connection)
                .await
                .unwrap();
        };
        bind(None).await;
        assert!(matches!(
            m.record_subscription_pull(&proof, wait(600_000)).await,
            Err(Error::Conflict)
        ));
        bind(Some(proof.key.command_id.clone())).await;
        m.record_subscription_pull(&proof, wait(90_000))
            .await
            .unwrap();
        assert!(matches!(
            m.record_subscription_pull(&proof, wait(600_000)).await,
            Err(Error::Job(JobError::LeaseLost))
        ));
        if let Some(account) = account.as_deref() {
            assert_eq!(
                crate::store::records::provider_hold_until(
                    &m.store.connection,
                    SPACE,
                    CAPABLE_PROVIDER,
                    account
                )
                .await
                .unwrap(),
                Some(now + 90_000)
            );
        }
        let root = host.close().await;
        let host = TestHost::open_with_time(root, Some(now + 89_999)).await;
        assert!(matches!(
            host.management
                .claim_subscription_pull(node, SPACE, "", None)
                .await
                .unwrap(),
            PullClaim::Idle
        ));
        let root = host.close().await;
        let host = TestHost::open_with_time(root, Some(now + 90_000)).await;
        let m = &host.management;
        let PullClaim::Assigned((_, _, recovered)) = m
            .claim_subscription_pull(node, SPACE, "", None)
            .await
            .unwrap()
        else {
            panic!("original command must resume at the deadline");
        };
        assert_eq!(recovered.snapshot().request, claim.snapshot().request);
        assert_eq!(recovered.snapshot().attempt, proof.attempt + 1);
        if anonymous {
            finish_empty_pull(m, &recovered).await;
        } else {
            m.record_subscription_pull(
                &recovered.lease_proof(),
                PullUpdate::RetryAfter {
                    wait_ms: 60_000,
                    code: ErrorCode::Unauthenticated.grpc_code() as i32,
                    credential_revision: Some(7),
                },
            )
            .await
            .unwrap();
            let job = host
                ._ingest
                .jobs()
                .query(&proof.key)
                .await
                .unwrap()
                .into_full()
                .unwrap();
            let failure = job.failure.unwrap();
            assert_eq!(failure.kind, FailureKind::Authentication);
            assert_eq!(failure.detail, "7");
        }
        host.close().await;
    }
}

#[tokio::test]
async fn drain_claims_and_recovers_only_frozen_remote_subscriptions() {
    use crate::subscription_pull::{CredentialReady, PullClaim, PullUpdate};
    use sea_orm::sea_query::{Expr, ExprTrait, Query};
    use weft_ingest::jobs::{FailureKind, JobError};

    let mut host = TestHost::open().await;
    host.attach_stub(CAPABLE_PROVIDER, "v1", None).await;
    let m = &host.management;
    let node = "remote-pull-worker";
    let create = async |target: &str, account: Option<String>| {
        let draft = base_draft(node, CAPABLE_PROVIDER, target, account);
        m.ensure_subscription(EnsureSubscriptionRequest {
            workspace_id: SPACE.into(),
            command_id: id(),
            draft_json: serde_json::to_vec(&draft).unwrap(),
            ..Default::default()
        })
        .await
        .unwrap()
        .key
        .into_option()
        .unwrap()
    };
    let check = async |key: &SubscriptionKey| {
        m.check_subscription_for_test(SPACE, &key.item_id)
            .await
            .unwrap();
        m.get_subscription(key.clone())
            .await
            .unwrap()
            .runtime
            .into_option()
            .unwrap()
    };
    let claim = async || {
        let PullClaim::Assigned(assignment) = m
            .claim_subscription_pull(node, SPACE, "", None)
            .await
            .unwrap()
        else {
            panic!("expected a frozen remote assignment");
        };
        assignment
    };

    // A credential wait can precede a claimable assignment in the same scan.
    let account = create_account(&m.store, CAPABLE_PROVIDER, "paused").await;
    let paused = create("creator/paused", Some(account.account.id.to_string())).await;
    check(&paused).await;
    let (_, _, failed) = claim().await;
    m.record_subscription_pull(
        &failed.lease_proof(),
        PullUpdate::Failed {
            kind: FailureKind::Authentication,
            credential_revision: Some(1),
        },
    )
    .await
    .unwrap();
    let pause = check(&paused).await;
    assert_eq!(pause.paused_reason.as_deref(), Some("credentials"));
    let PullClaim::Waiting(wait) = m
        .claim_subscription_pull(node, SPACE, "", None)
        .await
        .unwrap()
    else {
        panic!("expected a credential wait");
    };
    let ready = CredentialReady {
        command_id: wait.command_id,
        failed_attempt: wait.failed_attempt,
        revision: wait.failed_revision + 1,
    };
    let pending = create("creator/pending", None).await;
    let fresh = create("creator/fresh", None).await;
    let command = check(&pending).await.active_command_id.unwrap();

    // Start the credential retry first, but fence admissions before it can
    // inspect the paused command under the subscription gate.
    let gate = m.store.subscription_gate.lock().await;
    let (resume, drain) = tokio::join!(
        biased;
        m.claim_subscription_pull(node, SPACE, "", Some(&ready)),
        async {
            let drain = m.begin_drain(30_000).await.unwrap();
            drop(gate);
            drain
        },
    );
    assert_eq!(drain.queued, 1);
    assert!(matches!(resume, Err(Error::Conflict)));
    assert_eq!(check(&paused).await, pause);
    assert!(check(&fresh).await.active_command_id.is_none());
    let (item, _, first) = claim().await;
    let stale = first.lease_proof();
    assert_eq!(item, pending.item_id);
    assert_eq!(stale.key.command_id, command);
    assert_eq!(stale.attempt, 1);
    assert!(matches!(
        m.claim_subscription_pull(node, SPACE, "", None).await,
        Err(Error::Conflict)
    ));
    record_pull_root(m, &first).await;
    m.resume_drain(drain.token).await.unwrap();

    // The worker disappears after recording the root. Expire its database
    // lease deterministically before the next drain starts.
    host.platform
        .connection()
        .execute(
            Query::update()
                .table("weft_ingest_job")
                .value("lease_until_ms", 0_i64)
                .and_where(Expr::col("namespace").eq(&stale.key.namespace))
                .and_where(Expr::col("command_id").eq(&command)),
        )
        .await
        .unwrap();
    let drain = m.begin_drain(30_000).await.unwrap();
    assert!(drain.active > 0 && !drain.ready);
    let (_, _, recovered) = claim().await;
    let proof = recovered.lease_proof();
    assert_eq!(proof.key, stale.key);
    assert_eq!(proof.attempt, stale.attempt + 1);
    assert!(matches!(
        m.heartbeat_subscription_pull(&stale).await,
        Err(Error::Job(JobError::LeaseLost))
    ));
    finish_empty_pull(m, &recovered).await;
    assert!(matches!(
        m.seal_drain(drain.token.clone()).await,
        Err(Error::Conflict)
    ));
    let settled = check(&pending).await;
    assert_eq!(settled.checkpoint, b"pull-head");
    assert!(settled.active_command_id.is_none());
    assert!(m.seal_drain(drain.token).await.unwrap().ready);
    host.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pull_claims_serialize_pre_admitted_same_account_runs_per_node() {
    use crate::subscription_pull::PullClaim;

    let mut host = TestHost::open().await;
    host.attach_stub(CAPABLE_PROVIDER, "v1", None).await;
    let remote_node = "remote-pull-worker";
    let acct_a = id();
    let acct_b = id();
    for (acct_id, remote) in [(&acct_a, "pull-a"), (&acct_b, "pull-b")] {
        host.management
            .store
            .mutate(Mutation {
                command_id: id(),
                record: Some(Record {
                    value: Some(record::Value::Account(
                        Account {
                            id: acct_id.clone(),
                            provider: CAPABLE_PROVIDER.into(),
                            remote_id: remote.into(),
                            label: remote.into(),
                            enabled: true,
                            ..Default::default()
                        }
                        .into(),
                    )),
                    ..Default::default()
                })
                .into(),
                ..Default::default()
            })
            .await
            .unwrap();
    }
    let library = Library::local(host.owner.clone(), SPACE);

    // Build two already frozen commands for the same account without
    // relaxing admission. Temporarily detach only the first command in this
    // offline fixture, then restore its original binding before any claim.
    use crate::store::entities::subscription_runtime as states;
    use sea_orm::sea_query::Expr;
    let bind = async |item: &str, command: Option<String>| {
        let changed = states::Entity::update_many()
            .col_expr(states::Column::ActiveCommandId, Expr::val(command))
            .filter(states::Column::SubscriptionItemId.eq(item))
            .exec(&host.management.store.connection)
            .await
            .unwrap();
        assert_eq!(changed.rows_affected, 1);
    };
    let mut detached = None;
    let mut item_ids = Vec::<String>::new();
    for (target, acct) in [
        ("creator/pull-a1", &acct_a),
        ("creator/pull-a2", &acct_a),
        ("creator/pull-b1", &acct_b),
    ] {
        let mut draft = base_draft(remote_node, CAPABLE_PROVIDER, target, None);
        draft.config.account_ref = Some(acct.clone());
        let entry = host
            .management
            .ensure_subscription(EnsureSubscriptionRequest {
                workspace_id: SPACE.into(),
                command_id: id(),
                draft_json: serde_json::to_vec(&draft).unwrap(),
                ..Default::default()
            })
            .await
            .unwrap();
        let item_id = entry.key.into_option().unwrap().item_id;
        let item = library
            .catalog()
            .subscription(item_id.clone())
            .await
            .unwrap();
        let run = host
            .management
            .store
            .admit_subscription(
                SPACE,
                &item,
                "v1",
                None,
                None,
                host.management.store.now_ms(),
            )
            .await
            .unwrap()
            .expect("pre-admitted remote run");
        if item_ids.is_empty() {
            bind(&item_id, None).await;
            detached = Some(run.command_id);
        } else if let Some(command) = detached.take() {
            bind(&item_ids[0], Some(command)).await;
        }
        item_ids.push(item_id);
    }

    // First two claims MUST lease one acct_a run and one acct_b run concurrently.
    let PullClaim::Assigned((sub1, start1, claim1)) = host
        .management
        .claim_subscription_pull(remote_node, SPACE, "", None)
        .await
        .unwrap()
    else {
        panic!("expected first pull claim");
    };
    let PullClaim::Assigned((sub2, start2, claim2)) = host
        .management
        .claim_subscription_pull(remote_node, SPACE, "", None)
        .await
        .unwrap()
    else {
        panic!("expected second pull claim for different account");
    };
    assert_ne!(sub1, sub2);
    assert_ne!(
        start1.account_id, start2.account_id,
        "must not lease two concurrent pulls for the same account on the same execution node"
    );

    // Third claim MUST return Idle while the active acct_a lease is unexpired.
    assert!(matches!(
        host.management
            .claim_subscription_pull(remote_node, SPACE, "", None)
            .await
            .unwrap(),
        PullClaim::Idle
    ));

    // Completing the active acct_a pull unblocks the remaining acct_a pull immediately.
    let acct_a_claim = if start1.account_id.as_deref() == Some(acct_a.as_str()) {
        &claim1
    } else {
        &claim2
    };
    record_pull_root(&host.management, acct_a_claim).await;
    finish_empty_pull(&host.management, acct_a_claim).await;

    let PullClaim::Assigned((sub3, start3, _claim3)) = host
        .management
        .claim_subscription_pull(remote_node, SPACE, "", None)
        .await
        .unwrap()
    else {
        panic!("expected second acct_a run to become claimable once first completed");
    };
    assert_eq!(start3.account_id.as_deref(), Some(acct_a.as_str()));
    assert_ne!(sub3, sub1);
    assert_ne!(sub3, sub2);

    host.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn deleted_subscriptions_settle_after_reopen_without_dispatching_a_provider() {
    use crate::store::subscriptions::state_in;
    use weft_ingest::jobs::{FailureKind, JobFailure};

    for failed in [false, true] {
        let host = TestHost::open().await;
        let store = &host.management.store;
        let node = store.node_id.clone();
        let account = id();
        let draft = base_draft(
            &node,
            CAPABLE_PROVIDER,
            "creator/removed",
            Some(account.clone()),
        );
        let key = host
            .management
            .ensure_subscription(EnsureSubscriptionRequest {
                command_id: id(),
                workspace_id: SPACE.into(),
                draft_json: serde_json::to_vec(&draft).unwrap(),
                ..Default::default()
            })
            .await
            .unwrap()
            .key
            .into_option()
            .unwrap();
        let library = Library::local(host.owner.clone(), SPACE);
        let item = library
            .catalog()
            .subscription(key.item_id.clone())
            .await
            .unwrap();
        let run = store
            .admit_subscription(SPACE, &item, "v1", None, None, store.now_ms())
            .await
            .unwrap()
            .unwrap();
        if failed {
            let jobs = host._ingest.jobs();
            let job = crate::store::job_key(&run.command_id).unwrap();
            let claim = jobs
                .claim(&job, &node, "test-worker", 60_000)
                .await
                .unwrap();
            jobs.fail(
                &claim,
                JobFailure {
                    kind: FailureKind::Authentication,
                    operation: "pull".into(),
                    detail: "1".into(),
                },
            )
            .await
            .unwrap();
        }
        library
            .apply(
                id(),
                None,
                vec![ItemMutation::Delete {
                    item: ItemRef::Id(key.item_id.clone()),
                }],
            )
            .await
            .unwrap();
        drop(library);
        let host = TestHost::open_in(host.close().await).await;
        let store = &host.management.store;
        let peer = id();
        assert!(
            store
                .has_active_account_run(&node, &account, &peer)
                .await
                .unwrap()
        );
        for _ in 0..2 {
            host.management
                .check_subscription_for_test(SPACE, &key.item_id)
                .await
                .unwrap();
        }
        assert!(
            !store
                .has_active_account_run(&node, &account, &peer)
                .await
                .unwrap()
        );
        let runtime = state_in(&store.connection, &key).await.unwrap();
        assert!(runtime.active_command_id.is_none());
        assert!(runtime.paused_reason.is_none() && runtime.next_check_at_ms.is_none());
        let history = store
            .subscription_history(&key, "", 4, false)
            .await
            .unwrap();
        assert_eq!(history.runs.len(), 1);
        let settled = &history.runs[0];
        assert_eq!(settled.command_id, run.command_id);
        assert!(settled.finished_at_ms.is_some());
        assert_eq!(settled.state, if failed { "failed" } else { "cancelled" });
        assert_eq!(
            host.management.job(&run.command_id).await.unwrap().state,
            settled.state
        );
        host.close().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wait_returns_persisted_failure_after_reopen_with_recovery_selectors() {
    use weft_ingest::jobs::{FailureKind, JobFailure};

    let host = TestHost::open().await;
    let store = &host.management.store;
    let source_id = id();
    store
        .mutate(Mutation {
            command_id: id(),
            record: Some(Record {
                value: Some(record::Value::Source(
                    Source {
                        id: source_id.clone(),
                        workspace_id: SPACE.into(),
                        provider: CAPABLE_PROVIDER.into(),
                        execution_node_id: store.node_id.clone(),
                        remote_id: "wait-failure".into(),
                        label: "Wait".into(),
                        entry_name: "wait.bin".into(),
                        enabled: true,
                        ..Default::default()
                    }
                    .into(),
                )),
                ..Default::default()
            })
            .into(),
            ..Default::default()
        })
        .await
        .unwrap();
    let command_id = id();
    let (binding, _) = store
        .bind_job(Submit {
            source_id,
            command_id: command_id.clone(),
            artifact: "v1".into(),
            max_file_bytes: 1024,
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(binding.recovery_start.is_some());
    let jobs = host._ingest.jobs();
    let claim = jobs
        .claim(&binding.request.key, &store.node_id, "test-worker", 60_000)
        .await
        .unwrap();
    jobs.fail(
        &claim,
        JobFailure {
            kind: FailureKind::Provider,
            operation: "discover".into(),
            detail: "failed".into(),
        },
    )
    .await
    .unwrap();
    let expected = host.management.job(&command_id).await.unwrap();
    assert_eq!(expected.state, "failed");

    let mut host = TestHost::open_in(host.close().await).await;
    host.attach_stub(CAPABLE_PROVIDER, "v1", None).await;
    let result = tokio::time::timeout(Duration::from_secs(5), host.management.wait(&command_id))
        .await
        .expect("failed jobs have no pending admission")
        .unwrap();
    assert_eq!(result, expected);
    let cancelled = host.management.cancel(&command_id).await.unwrap();
    assert_eq!(cancelled.state, "cancelled");
    assert_eq!(host.management.wait(&command_id).await.unwrap(), cancelled);
    host.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn clear_credential_pause_command_id_replay_and_conflict_safety() {
    use weft_ingest::jobs::{FailureKind, JobFailure, SourceTarget};

    // Stop at the durable boundary between the Catalog and local receipt commits.
    async fn interrupted_clear(host: &TestHost, key: &SubscriptionKey) -> String {
        let command = id();
        host.management
            .store
            .prepare_subscription_enabled_command(&command, key, true, true)
            .await
            .unwrap();
        Library::local(host.owner.clone(), SPACE)
            .catalog()
            .set_subscription_enabled(command.clone(), key.item_id.clone(), true)
            .await
            .unwrap();
        command
    }

    let mut host = TestHost::open().await;
    host.attach_stub(CAPABLE_PROVIDER, "v1", None).await;
    let node = host.management.store.node_id.clone();

    let acct_a = id();
    host.management
        .store
        .mutate(Mutation {
            command_id: id(),
            record: Some(Record {
                value: Some(record::Value::Account(
                    Account {
                        id: acct_a.clone(),
                        provider: CAPABLE_PROVIDER.into(),
                        remote_id: "replay-acct".into(),
                        label: "Replay".into(),
                        enabled: true,
                        ..Default::default()
                    }
                    .into(),
                )),
                ..Default::default()
            })
            .into(),
            ..Default::default()
        })
        .await
        .unwrap();
    host.management
        .store
        .put_credential(
            &acct_a,
            0,
            br#"{"version":1,"cookie":"session=replay"}"#.to_vec(),
            &id(),
        )
        .await
        .unwrap();

    let pause_with_stage = |host: &TestHost, command_id: &str, stage_name: &str, bytes: usize| {
        let jobs = host._ingest.jobs().clone();
        let platform = host.platform.clone();
        let node = host.management.store.node_id.clone();
        let staging_root = host._root.path().join("staging");
        let command_id = command_id.to_owned();
        let stage_name = stage_name.to_owned();
        async move {
            let key = crate::store::job_key(&command_id).unwrap();
            let claim = jobs
                .claim(&key, &node, "test-worker", 60_000)
                .await
                .unwrap();
            let root = jobs
                .record_root(
                    &claim,
                    SourceTarget {
                        id: "creator/replay".into(),
                        name: "creator".into(),
                        directory: true,
                        version: "v1".into(),
                        size: None,
                        public_metadata: vec![],
                    },
                )
                .await
                .unwrap();
            jobs.pin_publication(&claim, &root.key).await.unwrap();
            jobs.prepare(&claim, &root.key, None).await.unwrap();
            weft_ingest::jobs::publish_job_target(&platform, &claim, &root.key)
                .await
                .unwrap();
            let file = jobs
                .record_page(
                    &claim,
                    &root.key,
                    &[],
                    weft_ingest::jobs::DiscoveryPage {
                        targets: &[SourceTarget {
                            id: format!("file-{stage_name}"),
                            name: "media.bin".into(),
                            directory: false,
                            version: "v1".into(),
                            size: Some(bytes as u64),
                            public_metadata: vec![],
                        }],
                        next_cursor: &[],
                        candidate_checkpoint: b"cp-1",
                        confirmed_skips: 0,
                        skip_counts: Default::default(),
                        checkpoints: &[],
                    },
                )
                .await
                .unwrap()
                .pop()
                .unwrap();
            jobs.pin_publication(&claim, &file.key).await.unwrap();
            jobs.start_staging(&claim, &file.key, &stage_name)
                .await
                .unwrap();
            jobs.progress(&claim, &file.key, &stage_name, bytes as u64)
                .await
                .unwrap();
            let part = staging_root.join(&stage_name);
            std::fs::write(&part, vec![0xAB; bytes]).unwrap();
            std::fs::write(part.with_extension("chunks"), b"chunks").unwrap();
            jobs.fail(
                &claim,
                JobFailure {
                    kind: FailureKind::Authentication,
                    operation: "pull".into(),
                    detail: "1".into(),
                },
            )
            .await
            .unwrap();
        }
    };

    let mut draft1 = base_draft(&node, CAPABLE_PROVIDER, "creator/replay-1", None);
    draft1.config.account_ref = Some(acct_a.clone());
    let entry1 = host
        .management
        .ensure_subscription(EnsureSubscriptionRequest {
            workspace_id: SPACE.into(),
            command_id: id(),
            draft_json: serde_json::to_vec(&draft1).unwrap(),
            ..Default::default()
        })
        .await
        .unwrap();
    let key1 = entry1.key.into_option().unwrap();
    let library = Library::local(host.owner.clone(), SPACE);
    let item1 = library
        .catalog()
        .subscription(key1.item_id.clone())
        .await
        .unwrap();
    let run1 = host
        .management
        .store
        .admit_subscription(
            SPACE,
            &item1,
            "v1",
            None,
            None,
            host.management.store.now_ms(),
        )
        .await
        .unwrap()
        .unwrap();
    let stage1 = format!("{}.part", Uuid::now_v7());
    pause_with_stage(&host, &run1.command_id, &stage1, 1024).await;

    let root = host.close().await;
    let mut host = TestHost::open_in(root).await;
    host.attach_stub(CAPABLE_PROVIDER, "v1", None).await;
    let staging_root = host._root.path().join("staging");
    host.management
        .check_subscription_for_test(SPACE, &key1.item_id)
        .await
        .unwrap();
    assert_eq!(host._ingest.reserved_staging_bytes(), 1024);

    // 1. Plain toggle (clear_credential_pause = false) records intent; reusing the same
    // command_id with clear_credential_pause = true MUST fail with Conflict and keep R1 paused.
    let plain_cmd = id();
    let kept = host
        .management
        .set_subscription_enabled(SetSubscriptionEnabledRequest {
            command_id: plain_cmd.clone(),
            key: Some(key1.clone()).into(),
            enabled: true,
            clear_credential_pause: false,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(kept.runtime.paused_reason.as_deref(), Some("credentials"));
    assert!(matches!(
        host.management
            .set_subscription_enabled(SetSubscriptionEnabledRequest {
                command_id: plain_cmd,
                key: Some(key1.clone()).into(),
                enabled: true,
                clear_credential_pause: true,
                ..Default::default()
            })
            .await,
        Err(Error::Conflict)
    ));
    assert_eq!(host._ingest.reserved_staging_bytes(), 1024);
    assert!(staging_root.join(&stage1).exists());

    // 2. First clear_credential_pause = true clears R1 and reclaims stage1.
    let stale_clear = interrupted_clear(&host, &key1).await;
    let clear_cmd = interrupted_clear(&host, &key1).await;
    let cleared = host
        .management
        .set_subscription_enabled(SetSubscriptionEnabledRequest {
            command_id: clear_cmd.clone(),
            key: Some(key1.clone()).into(),
            enabled: true,
            clear_credential_pause: true,
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(cleared.runtime.paused_reason.is_none());
    assert!(cleared.runtime.active_command_id.is_none());
    assert_eq!(host._ingest.reserved_staging_bytes(), 0);
    assert!(!staging_root.join(&stage1).exists());

    // 3. A subsequent run R2 enters credential pause with stage2. Replaying `clear_cmd`
    // MUST NOT clear R2's pause or delete stage2, even after a subsequent `enabled = false`.
    let library = Library::local(host.owner.clone(), SPACE);
    let item1 = library
        .catalog()
        .subscription(key1.item_id.clone())
        .await
        .unwrap();
    let run2 = host
        .management
        .store
        .admit_subscription(
            SPACE,
            &item1,
            "v1",
            None,
            None,
            host.management.store.now_ms(),
        )
        .await
        .unwrap()
        .unwrap();
    let stage2 = format!("{}.part", Uuid::now_v7());
    pause_with_stage(&host, &run2.command_id, &stage2, 1536).await;

    let root = host.close().await;
    let mut host = TestHost::open_in(root).await;
    host.attach_stub(CAPABLE_PROVIDER, "v1", None).await;
    let staging_root = host._root.path().join("staging");
    host.management
        .check_subscription_for_test(SPACE, &key1.item_id)
        .await
        .unwrap();
    assert_eq!(host._ingest.reserved_staging_bytes(), 1536);

    for command_id in [stale_clear, clear_cmd.clone()] {
        let replayed = host
            .management
            .set_subscription_enabled(SetSubscriptionEnabledRequest {
                command_id,
                key: Some(key1.clone()).into(),
                enabled: true,
                clear_credential_pause: true,
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(
            replayed.runtime.paused_reason.as_deref(),
            Some("credentials"),
            "replaying a clear command for R1 must not clobber R2"
        );
        assert_eq!(
            replayed.runtime.active_command_id.as_deref(),
            Some(run2.command_id.as_str())
        );
        assert_eq!(host._ingest.reserved_staging_bytes(), 1536);
        assert!(staging_root.join(&stage2).exists());
    }

    // Disable subscription, then replay `clear_cmd` again: must preserve disabled state AND R2!
    host.management
        .set_subscription_enabled(SetSubscriptionEnabledRequest {
            command_id: id(),
            key: Some(key1.clone()).into(),
            enabled: false,
            clear_credential_pause: false,
            ..Default::default()
        })
        .await
        .unwrap();
    let replayed_disabled = host
        .management
        .set_subscription_enabled(SetSubscriptionEnabledRequest {
            command_id: clear_cmd,
            key: Some(key1.clone()).into(),
            enabled: true,
            clear_credential_pause: true,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(
        replayed_disabled.runtime.paused_reason.as_deref(),
        Some("credentials")
    );
    assert_eq!(
        replayed_disabled.runtime.active_command_id.as_deref(),
        Some(run2.command_id.as_str())
    );
    assert_eq!(host._ingest.reserved_staging_bytes(), 1536);
    let live_after = host
        .management
        .get_subscription(key1.clone())
        .await
        .unwrap();
    let live_draft: SubscriptionDraft = serde_json::from_slice(&live_after.draft_json).unwrap();
    assert!(!live_draft.config.enabled);

    // 4. Calling clear_credential_pause = true on a non-paused subscription MUST still mark
    // the receipt applied so replaying that command_id after a future pause does NOT clear it.
    let mut draft2 = base_draft(&node, CAPABLE_PROVIDER, "creator/replay-2", None);
    draft2.config.account_ref = Some(acct_a.clone());
    let entry2 = host
        .management
        .ensure_subscription(EnsureSubscriptionRequest {
            workspace_id: SPACE.into(),
            command_id: id(),
            draft_json: serde_json::to_vec(&draft2).unwrap(),
            ..Default::default()
        })
        .await
        .unwrap();
    let key2 = entry2.key.into_option().unwrap();
    let pending_noop = interrupted_clear(&host, &key2).await;
    let noop_clear_cmd = id();
    host.management
        .set_subscription_enabled(SetSubscriptionEnabledRequest {
            command_id: noop_clear_cmd.clone(),
            key: Some(key2.clone()).into(),
            enabled: true,
            clear_credential_pause: true,
            ..Default::default()
        })
        .await
        .unwrap();
    let library = Library::local(host.owner.clone(), SPACE);
    let item2 = library
        .catalog()
        .subscription(key2.item_id.clone())
        .await
        .unwrap();
    let run3 = host
        .management
        .store
        .admit_subscription(
            SPACE,
            &item2,
            "v1",
            None,
            None,
            host.management.store.now_ms(),
        )
        .await
        .unwrap()
        .unwrap();
    let stage3 = format!("{}.part", Uuid::now_v7());
    pause_with_stage(&host, &run3.command_id, &stage3, 512).await;

    let root = host.close().await;
    let mut host = TestHost::open_in(root).await;
    host.attach_stub(CAPABLE_PROVIDER, "v1", None).await;
    host.management
        .check_subscription_for_test(SPACE, &key2.item_id)
        .await
        .unwrap();
    assert_eq!(host._ingest.reserved_staging_bytes(), 1536 + 512);

    for command_id in [pending_noop, noop_clear_cmd] {
        let replayed_noop = host
            .management
            .set_subscription_enabled(SetSubscriptionEnabledRequest {
                command_id,
                key: Some(key2.clone()).into(),
                enabled: true,
                clear_credential_pause: true,
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(
            replayed_noop.runtime.paused_reason.as_deref(),
            Some("credentials"),
            "replaying a no-op clear command must not clear a later credential pause"
        );
        assert_eq!(host._ingest.reserved_staging_bytes(), 1536 + 512);
    }

    // Verify check_offline accepts all persisted subscription-enabled-cmd receipts.
    let url = host.url.clone();
    let _root = host.close().await;
    let offline = Store::open(&url).await.unwrap();
    ManagementStore::check_offline(offline.connection())
        .await
        .unwrap();
    offline.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn projecting_paused_local_run_does_not_restart_and_settles_with_saved_error() {
    use crate::store::entities::subscription_run as runs;
    use sea_orm::{ColumnTrait, EntityTrait, QueryFilter, sea_query::Expr};

    let mut host = TestHost::open().await;
    host.attach_stub(CAPABLE_PROVIDER, "v1", None).await;
    let node = host.management.store.node_id.clone();

    let draft = base_draft(&node, CAPABLE_PROVIDER, "creator/proj-paused", None);
    let entry = host
        .management
        .ensure_subscription(EnsureSubscriptionRequest {
            workspace_id: SPACE.into(),
            command_id: id(),
            draft_json: serde_json::to_vec(&draft).unwrap(),
            ..Default::default()
        })
        .await
        .unwrap();
    let key = entry.key.into_option().unwrap();
    let library = Library::local(host.owner.clone(), SPACE);
    let item = library
        .catalog()
        .subscription(key.item_id.clone())
        .await
        .unwrap();
    let run = host
        .management
        .store
        .admit_subscription(
            SPACE,
            &item,
            "v1",
            None,
            None,
            host.management.store.now_ms(),
        )
        .await
        .unwrap()
        .unwrap();

    // Put the job into Paused (paused_by_user = false) and mark the run `projecting` with a
    // persisted Unavailable error, simulating a run whose local execution ended and only
    // projection retry remained.
    let job_key = crate::store::job_key(&run.command_id).unwrap();
    let claim = host
        ._ingest
        .jobs()
        .claim(&job_key, &node, "test-worker", 60_000)
        .await
        .unwrap();
    host._ingest.jobs().pause(&claim).await.unwrap();
    runs::Entity::update_many()
        .col_expr(runs::Column::State, Expr::val("projecting"))
        .col_expr(
            runs::Column::Error,
            Expr::val(connectrpc::ErrorCode::Unavailable.grpc_code() as i32),
        )
        .filter(runs::Column::CommandId.eq(&run.command_id))
        .exec(&host.management.store.connection)
        .await
        .unwrap();

    // Remove the plugin: if execute_subscription_check mistakenly tried to call start_file,
    // it would hit Error::NotFound and return early without settling!
    host.management
        .remove_plugin(CAPABLE_PROVIDER)
        .await
        .unwrap();

    host.management
        .check_subscription_for_test(SPACE, &key.item_id)
        .await
        .unwrap();

    let after = host.management.get_subscription(key.clone()).await.unwrap();
    assert!(
        after.runtime.active_command_id.is_none(),
        "projecting paused run must settle without re-invoking start_file"
    );
    let history = host
        .management
        .list_subscription_runs(SubscriptionHistoryRequest {
            key: Some(key).into(),
            ..Default::default()
        })
        .await
        .unwrap();
    let settled = history
        .runs
        .iter()
        .find(|r| r.command_id == run.command_id)
        .unwrap();
    assert_eq!(settled.state, "failed");
    assert_eq!(
        settled.error.and_then(|e| e.as_known()),
        Some(TaskErrorCode::Unavailable)
    );
    assert!(settled.finished_at_ms.is_some());

    host.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn deferred_local_peer_records_account_waiter_and_wakes_immediately_on_guard_drop() {
    let mut host = TestHost::open().await;
    host.attach_stub(CAPABLE_PROVIDER, "v1", None).await;
    let node = host.management.store.node_id.clone();

    let acct_a = id();
    host.management
        .store
        .mutate(Mutation {
            command_id: id(),
            record: Some(Record {
                value: Some(record::Value::Account(
                    Account {
                        id: acct_a.clone(),
                        provider: CAPABLE_PROVIDER.into(),
                        remote_id: "waiter-acct".into(),
                        label: "Waiter".into(),
                        enabled: true,
                        ..Default::default()
                    }
                    .into(),
                )),
                ..Default::default()
            })
            .into(),
            ..Default::default()
        })
        .await
        .unwrap();

    let mut draft_a = base_draft(&node, CAPABLE_PROVIDER, "creator/waiter-a", None);
    draft_a.config.account_ref = Some(acct_a.clone());
    let key_a = host
        .management
        .ensure_subscription(EnsureSubscriptionRequest {
            workspace_id: SPACE.into(),
            command_id: id(),
            draft_json: serde_json::to_vec(&draft_a).unwrap(),
            ..Default::default()
        })
        .await
        .unwrap()
        .key
        .into_option()
        .unwrap();

    let mut draft_b = base_draft(&node, CAPABLE_PROVIDER, "creator/waiter-b", None);
    draft_b.config.account_ref = Some(acct_a.clone());
    let key_b = host
        .management
        .ensure_subscription(EnsureSubscriptionRequest {
            workspace_id: SPACE.into(),
            command_id: id(),
            draft_json: serde_json::to_vec(&draft_b).unwrap(),
            ..Default::default()
        })
        .await
        .unwrap()
        .key
        .into_option()
        .unwrap();

    // Admit sub_a in DB AND hold its local AccountRunGuard (the exact live runtime state
    // when sub_a is executing locally).
    let library = Library::local(host.owner.clone(), SPACE);
    let item_a = library
        .catalog()
        .subscription(key_a.item_id.clone())
        .await
        .unwrap();
    host.management
        .store
        .admit_subscription(
            SPACE,
            &item_a,
            "v1",
            None,
            None,
            host.management.store.now_ms(),
        )
        .await
        .unwrap()
        .expect("admitted sub_a");
    let guard_a = host
        .management
        .acquire_account_slot_for_test(&acct_a, &key_a.item_id)
        .expect("sub_a acquires account slot");
    assert!(!host.management.account_slot_has_waiters_for_test(&acct_a));

    // Checking sub_b while sub_a is active MUST defer without admitting AND MUST record
    // waiters = true on sub_a's slot (not short-circuit in has_active_account_run first).
    host.management
        .check_subscription_for_test(SPACE, &key_b.item_id)
        .await
        .unwrap();
    assert!(
        host.management
            .get_subscription(key_b.clone())
            .await
            .unwrap()
            .runtime
            .active_command_id
            .is_none()
    );
    assert!(
        host.management.account_slot_has_waiters_for_test(&acct_a),
        "deferred peer must mark waiters = true on the active local account slot"
    );

    // Dropping guard_a (as happens when a run exits via ProjectionFailure::InvalidEnvelope /
    // ProjectionFailure::Retry without finish_subscription) MUST wake schedule_changed immediately.
    {
        let notified = host.management.store.schedule_changed.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        drop(guard_a);
        tokio::time::timeout(std::time::Duration::from_millis(50), notified)
            .await
            .expect("dropping active guard with deferred peer must wake scheduler immediately");
    }

    host.close().await;
}

mod continuous_history;
mod quality;
