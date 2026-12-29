//! Production-exact quota deadlock recovery, bounded archive eviction,
//! protected proof retention, crash recovery, and writer-epoch fencing tests.

use super::*;
use crate::{
    account_inventory::{AutoCancelPolicy, PublicationRule, ReconciliationMode, ScheduledPull},
    store::{
        binding_projection,
        entities::{binding, subscription_run as runs, subscription_runtime as states},
        jobs::RecoverySqlFilter,
        records::{self, LastRunExecutionProof, SubscriptionRuntimeExt},
        subscriptions::{retry_queue, runtime_wire},
    },
};
use connectrpc::ConnectError;
use sea_orm::{
    ColumnTrait, ConnectionTrait, EntityTrait, QueryFilter, Set,
    sea_query::{Alias, Expr, ExprTrait, Query},
};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
    sync::{
        Arc, Mutex,
        atomic::{AtomicI64, AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::net::UnixListener;
use tokio_util::sync::CancellationToken;
use trove_core::library::{
    Library,
    catalog::{
        ExternalId, SubscriptionConfig, SubscriptionDraft, SubscriptionFilters,
        SubscriptionInitialWindow, SubscriptionInitialWindowKind, SubscriptionKind,
        SubscriptionRoute,
    },
    views::{
        ProviderManifestMetadata, ProviderSubscriptionCapabilities, SubscriptionTargetCapabilities,
    },
};
use trove_integration_sdk::protocol as p;
use uuid::Uuid;
use weft_core::{files::FileStore, items::GetItem, managed_files::ManagedFiles, service::Owner};
use weft_host_logging::Logging;
use weft_ingest::{
    Config as IngestConfig, IngestRuntime, JobBudget, JobDetailsState, JobFailure, JobKey,
    JobRecord, JobState,
    jobs::{
        DiscoveryPage, FailureKind, IncrementalDiscovery, JobStore, MAX_ARCHIVE_ROWS, SourceTarget,
        SubmitJob, publish_job_target,
    },
};
use weft_plugin_host::{Endpoint, Host, Registration};
use weft_plugin_sdk::{
    Call, DiscoverRequest, DiscoveryFrame, DiscoveryStream, Manifest, PROTOCOL_VERSION, Plugin,
    PluginStream, ReadFrame, ReadRequest, Server as PluginServer, Target,
    incremental_discovery::Start as Boundary,
};
use weft_storage::{
    Store, WriterFence,
    items::{ItemFile, ItemSpaceKey},
};

const SPACE: &str = "quota-recovery";
const PROVIDER: &str = "fixture.quota-recovery";
const ORDINARY_TARGET: &str = "creator/ordinary";
const HISTORY_TARGET: &str = "creator/history";
const FAIL_LOOP_TARGET: &str = "creator/fail-loop";
const ORDINARY_FILE_ID: &str = "ordinary-file-1";
const HISTORY_FILE_ID: &str = "history-file-1";
const ORDINARY_BYTES: &[u8] = b"ordinary-subscription-file-bytes";
const HISTORY_BYTES: &[u8] = b"history-backfill-file-bytes";
const ARCHIVE_TARGET_ROWS: usize = (MAX_ARCHIVE_ROWS as usize) / 2;

struct IdGen {
    seq: AtomicU64,
}

impl IdGen {
    fn new() -> Self {
        Self {
            seq: AtomicU64::new(1),
        }
    }

    /// Generate strictly monotonically increasing UUIDv7 strings so `command_id ASC`
    /// ordering is deterministic regardless of wall-clock granularity.
    fn next_v7(&self) -> String {
        let n = self.seq.fetch_add(1, Ordering::AcqRel);
        let secs = 1_700_000_000 + n / 1_000;
        let nanos = ((n % 1_000) * 1_000_000) as u32;
        let ts = uuid::Timestamp::from_unix(uuid::NoContext, secs, nanos);
        Uuid::new_v7(ts).to_string()
    }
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

fn ingest_config(host: &Host) -> IngestConfig {
    IngestConfig {
        provider_capacity: host.capacity(),
        lease_ms: 60_000,
        call_timeout: Duration::from_secs(60),
        max_staging_bytes: 2 * 1024 * 1024,
    }
}

fn provider_failure(detail: &str) -> JobFailure {
    JobFailure {
        kind: FailureKind::Provider,
        operation: "ingest".into(),
        detail: detail.into(),
    }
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

#[derive(Clone, Default)]
struct PluginBehavior {
    ordinary_fail: bool,
    history_page2_fail: bool,
    fail_loop_targets: usize,
    fail_loop_calls: usize,
}

#[derive(Clone)]
struct RecoveryPlugin {
    behavior: Arc<Mutex<PluginBehavior>>,
}

fn media_target(target_id: &str, work_id: &str, file_id: &str, name: &str, bytes: &[u8]) -> Target {
    let metadata = json!({
        "author": { "external_id": { "namespace": PROVIDER, "value": target_id } },
        "work": { "external_id": { "namespace": PROVIDER, "value": work_id }, "title": work_id },
        "media": { "external_id": { "namespace": PROVIDER, "value": file_id }, "name": name, "kind": "file" }
    });
    Target {
        id: file_id.into(),
        display_name: name.into(),
        size: Some(bytes.len() as u64),
        version: "v1".into(),
        public_metadata: serde_json::to_vec(&metadata).unwrap(),
        ..Default::default()
    }
}

impl Plugin for RecoveryPlugin {
    fn manifest(&self) -> Manifest {
        let target = SubscriptionTargetCapabilities {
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
            video_qualities: Vec::new(),
            filter_rebind: true,
            author_username: true,
            retry_scan: false,
            continuous_history: true,
            history_target: true,
            manual_only: false,
        };
        let meta = ProviderManifestMetadata {
            subscriptions: Some(ProviderSubscriptionCapabilities {
                targets: vec![target],
            }),
            ..Default::default()
        };
        Manifest {
            protocol_version: PROTOCOL_VERSION,
            plugin_id: PROVIDER.into(),
            artifact: "v1".into(),
            instance_id: Uuid::now_v7().to_string(),
            capabilities: vec!["discover".into(), "read".into()],
            metadata: serde_json::to_vec(&meta).unwrap(),
            incremental_discovery: true,
            ..Default::default()
        }
    }

    async fn discover_stream(
        &self,
        call: Call,
        request: DiscoverRequest,
    ) -> std::result::Result<DiscoveryStream, ConnectError> {
        let mut behavior = self.behavior.lock().expect("plugin behavior").clone();
        match request.target.as_str() {
            ORDINARY_TARGET => {
                if !request.describe_only && behavior.ordinary_fail {
                    return Err(ConnectError::unavailable("ordinary upstream failure"));
                }
                let entry = Target {
                    id: ORDINARY_TARGET.into(),
                    display_name: "Ordinary Creator".into(),
                    directory: true,
                    version: "v1".into(),
                    ..Default::default()
                };
                let mut frame = DiscoveryFrame {
                    invocation: Some(call.invocation).into(),
                    sequence: 1,
                    r#final: true,
                    entry: Some(entry).into(),
                    ..Default::default()
                };
                if !request.describe_only {
                    frame.targets.push(media_target(
                        ORDINARY_TARGET,
                        "ordinary-work-1",
                        ORDINARY_FILE_ID,
                        "ordinary.bin",
                        ORDINARY_BYTES,
                    ));
                    frame.candidate_checkpoint = b"cp-1".to_vec();
                }
                Ok(Box::pin(futures::stream::iter([Ok(frame)])))
            }
            HISTORY_TARGET => {
                let entry = Target {
                    id: HISTORY_TARGET.into(),
                    display_name: "History Creator".into(),
                    directory: true,
                    version: "v1".into(),
                    ..Default::default()
                };
                let mut frame = DiscoveryFrame {
                    invocation: Some(call.invocation).into(),
                    sequence: 1,
                    r#final: true,
                    entry: Some(entry).into(),
                    ..Default::default()
                };
                if !request.describe_only {
                    match &request.incremental.start {
                        Some(Boundary::Backfill(range)) => {
                            let through: Value = serde_json::from_slice(&range.through)
                                .map_err(|_| ConnectError::invalid_argument("history range"))?;
                            if through["cursor"].is_null() {
                                frame.targets.push(media_target(
                                    HISTORY_TARGET,
                                    "history-work-1",
                                    HISTORY_FILE_ID,
                                    "history.bin",
                                    HISTORY_BYTES,
                                ));
                                frame.candidate_checkpoint =
                                    serde_json::to_vec(&json!({"cursor": "page-2", "scanned": 1}))
                                        .unwrap();
                            } else if behavior.history_page2_fail {
                                return Err(ConnectError::unavailable(
                                    "history page 2 upstream failure",
                                ));
                            } else {
                                frame.candidate_checkpoint =
                                    br#"{"cursor":null,"scanned":0}"#.to_vec();
                            }
                        }
                        _ => {
                            frame.candidate_checkpoint = b"head-1".to_vec();
                        }
                    }
                }
                Ok(Box::pin(futures::stream::iter([Ok(frame)])))
            }
            FAIL_LOOP_TARGET => {
                if request.describe_only {
                    let entry = Target {
                        id: FAIL_LOOP_TARGET.into(),
                        display_name: "Failing Creator".into(),
                        directory: true,
                        version: "v1".into(),
                        ..Default::default()
                    };
                    let frame = DiscoveryFrame {
                        invocation: Some(call.invocation).into(),
                        sequence: 1,
                        r#final: true,
                        entry: Some(entry).into(),
                        ..Default::default()
                    };
                    return Ok(Box::pin(futures::stream::iter([Ok(frame)])));
                }
                let call_idx = {
                    let mut guard = self.behavior.lock().expect("plugin behavior");
                    guard.fail_loop_calls += 1;
                    behavior = guard.clone();
                    guard.fail_loop_calls
                };
                if behavior.fail_loop_targets == 0 {
                    return Err(ConnectError::unavailable("repeated subscription failure"));
                }
                let entry = Target {
                    id: FAIL_LOOP_TARGET.into(),
                    display_name: "Failing Creator".into(),
                    directory: true,
                    version: "v1".into(),
                    ..Default::default()
                };
                let mut targets = Vec::with_capacity(behavior.fail_loop_targets);
                for idx in 0..behavior.fail_loop_targets {
                    targets.push(Target {
                        id: format!("fail-item-{call_idx}-{idx}"),
                        display_name: format!("fail-{idx}.bin"),
                        size: Some(16),
                        version: "v1".into(),
                        ..Default::default()
                    });
                }
                let frame = DiscoveryFrame {
                    invocation: Some(call.invocation).into(),
                    sequence: 1,
                    r#final: false,
                    cursor: b"page-next".to_vec(),
                    entry: Some(entry).into(),
                    targets,
                    ..Default::default()
                };
                Ok(Box::pin(futures::stream::iter([
                    Ok(frame),
                    Err(ConnectError::unavailable("mid-page failure")),
                ])))
            }
            ORDINARY_FILE_ID if request.describe_only => {
                Ok(Box::pin(futures::stream::iter([Ok(DiscoveryFrame {
                    invocation: Some(call.invocation).into(),
                    sequence: 1,
                    r#final: true,
                    entry: Some(media_target(
                        ORDINARY_TARGET,
                        "ordinary-work-1",
                        ORDINARY_FILE_ID,
                        "ordinary.bin",
                        ORDINARY_BYTES,
                    ))
                    .into(),
                    ..Default::default()
                })])))
            }
            HISTORY_FILE_ID if request.describe_only => {
                Ok(Box::pin(futures::stream::iter([Ok(DiscoveryFrame {
                    invocation: Some(call.invocation).into(),
                    sequence: 1,
                    r#final: true,
                    entry: Some(media_target(
                        HISTORY_TARGET,
                        "history-work-1",
                        HISTORY_FILE_ID,
                        "history.bin",
                        HISTORY_BYTES,
                    ))
                    .into(),
                    ..Default::default()
                })])))
            }
            _ => Err(ConnectError::invalid_argument(
                "unexpected discovery target",
            )),
        }
    }

    async fn read(
        &self,
        call: Call,
        request: ReadRequest,
    ) -> std::result::Result<PluginStream, ConnectError> {
        let data = match request.target.id.as_str() {
            ORDINARY_FILE_ID => ORDINARY_BYTES,
            HISTORY_FILE_ID => HISTORY_BYTES,
            _ => return Err(ConnectError::unavailable("read failure")),
        };
        Ok(Box::pin(futures::stream::iter([
            Ok(ReadFrame {
                invocation: Some(call.invocation.clone()).into(),
                sequence: 1,
                data: data.to_vec(),
                ..Default::default()
            }),
            Ok(ReadFrame {
                invocation: Some(call.invocation).into(),
                sequence: 2,
                offset: data.len() as u64,
                complete: true,
                ..Default::default()
            }),
        ])))
    }
}

async fn start_plugin(
    root: &Path,
    plugin: RecoveryPlugin,
) -> (Registration, CancellationToken, tokio::task::JoinHandle<()>) {
    let path = root.join(format!("plugin-{}.sock", Uuid::now_v7()));
    let listener = UnixListener::bind(&path).unwrap();
    let stop = CancellationToken::new();
    let server_stop = stop.clone();
    let server = PluginServer::new(plugin).unwrap();
    let handle = tokio::spawn(async move {
        let _ = server.serve(listener, server_stop).await;
    });
    let registration = Registration {
        plugin_id: PROVIDER.into(),
        artifact: "v1".into(),
        endpoint: Endpoint::DevelopmentSocket(path),
        startup_timeout: Duration::from_secs(10),
        shutdown_timeout: Duration::from_secs(5),
    };
    (registration, stop, handle)
}

async fn create_account(store: &ManagementStore, remote_id: &str) -> Uuid {
    let account_id = Uuid::now_v7();
    store
        .mutate(Mutation {
            command_id: Uuid::now_v7().to_string(),
            expected_revision: 0,
            record: Some(Record {
                value: Some(record::Value::Account(Box::new(Account {
                    id: account_id.to_string(),
                    provider: PROVIDER.into(),
                    label: format!("account-{remote_id}"),
                    remote_id: remote_id.into(),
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
            b"{\"token\":\"secret\"}".to_vec(),
            &Uuid::now_v7().to_string(),
        )
        .await
        .unwrap();
    account_id
}

async fn create_source(store: &ManagementStore, remote_id: &str) -> String {
    let source_id = Uuid::now_v7().to_string();
    store
        .mutate(Mutation {
            command_id: Uuid::now_v7().to_string(),
            expected_revision: 0,
            record: Some(Record {
                value: Some(record::Value::Source(Box::new(Source {
                    id: source_id.clone(),
                    workspace_id: SPACE.into(),
                    provider: PROVIDER.into(),
                    remote_id: remote_id.into(),
                    execution_node_id: store.node_id.clone(),
                    label: remote_id.into(),
                    entry_name: remote_id.replace('/', "-"),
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
    management: &Management,
    account_id: Option<Uuid>,
    target: &str,
    enabled: bool,
    initial_window: Option<SubscriptionInitialWindow>,
) -> trove_core::library::catalog::SubscriptionItem {
    let draft = SubscriptionDraft {
        title: target.replace('/', "-"),
        source_provider: PROVIDER.into(),
        external_id: ExternalId {
            namespace: format!("{PROVIDER}:creator"),
            value: target.into(),
        },
        kind: SubscriptionKind::PublicIdentity,
        config: SubscriptionConfig {
            enabled,
            interval_secs: 3600,
            manual_only: false,
            account_ref: account_id.map(|id| id.to_string()),
            execution_node_id: management.store.node_id.clone(),
            route_policy: SubscriptionRoute::Direct,
            parent_item_id: None,
            initial_window,
            filters: SubscriptionFilters::default(),
        },
    };
    let ensured = management
        .ensure_subscription(EnsureSubscriptionRequest {
            workspace_id: SPACE.into(),
            command_id: Uuid::now_v7().to_string(),
            draft_json: serde_json::to_vec(&draft).unwrap(),
            ..Default::default()
        })
        .await
        .unwrap();
    let key = ensured.key.into_option().unwrap();
    let library = management.store.library(SPACE).unwrap();
    library.catalog().subscription(key.item_id).await.unwrap()
}

fn sub_submit_request(
    store: &ManagementStore,
    sub: &trove_core::library::catalog::SubscriptionItem,
    command_id: &str,
) -> SubmitJob {
    SubmitJob {
        key: store::job_key(command_id).unwrap(),
        incremental: Some(IncrementalDiscovery::Initial),
        publication_scope: store::jobs::publication_scope(
            &sub.item_id,
            PROVIDER,
            SPACE,
            &store.node_id,
        )
        .unwrap(),
        expected_root: None,
        target_node: store.node_id.clone(),
        plugin_id: PROVIDER.into(),
        artifact: "v1".into(),
        space: ItemSpaceKey {
            app_id: "trove".into(),
            workspace_id: SPACE.into(),
        },
        parent_item_id: None,
        source: sub.subscription.external_id.value.clone(),
        name: sub.subscription.title.clone(),
        max_file_bytes: 1024 * 1024,
    }
}

fn sub_binding_row(request: &SubmitJob, sub_item_id: &str) -> binding::ActiveModel {
    let binding_val = Binding {
        executor: "builtin".into(),
        start_on_submit: false,
        recovery_start: None,
        source_id: sub_item_id.to_owned(),
        source_revision: 0,
        placement: None,
        capture_writeback: None,
        capture_replay: None,
        view: None,
        view_frozen: false,
        replaced_by_command_id: None,
        replaces_command_id: None,
        browser_capture: false,
        request: request.clone(),
    };
    let digest = request.digest().unwrap();
    let mut row = binding::ActiveModel {
        command_id: Set(request.key.command_id.clone()),
        digest: Set(digest),
        source_id: Set(sub_item_id.to_owned()),
        ..Default::default()
    };
    binding_projection::set(&mut row, &binding_val).unwrap();
    row
}

#[allow(clippy::too_many_arguments)]
fn sub_run_row(
    command_id: &str,
    sub_item_id: &str,
    node_id: &str,
    state: &str,
    started_at_ms: i64,
    finished_at_ms: Option<i64>,
    compact_pending: bool,
    account_id: Option<Uuid>,
) -> runs::ActiveModel {
    runs::ActiveModel {
        command_id: Set(command_id.to_owned()),
        subscription_item_id: Set(sub_item_id.to_owned()),
        execution_node_id: Set(node_id.to_owned()),
        state: Set(state.to_owned()),
        started_at_ms: Set(started_at_ms),
        finished_at_ms: Set(finished_at_ms),
        discovered: Set(0),
        skipped: Set(0),
        published: Set(0),
        error: Set((state == "failed").then_some(14)),
        diagnostic_label: Set((state == "failed").then_some("connect/unavailable".into())),
        failed: Set(i64::from(state == "failed")),
        compact_pending: Set(compact_pending),
        start_selectors: Set(serde_json::to_vec(&Start {
            command_id: command_id.to_owned(),
            account_id: account_id.map(|id| id.to_string()),
            route: Some(direct_route()).into(),
            ..Default::default()
        })
        .unwrap()),
        previous_checkpoint: Set(Vec::new()),
        committed_checkpoint: Set(Vec::new()),
        dry_request: Set(None),
        window_id: Set(None),
    }
}

/// Create one `archived_unsuccessful` or `settled_full` subscription job with `total_targets`
/// targets (1 published unprojectable root directory + `total_targets - 1` unsealed file targets),
/// fail it, and settle it via `JobStore::settle_unsuccessful_in_transaction`.
async fn create_settled_sub_job_with_targets(
    platform: &Store,
    store: &ManagementStore,
    jobs: &JobStore,
    sub: &trove_core::library::catalog::SubscriptionItem,
    command_id: &str,
    total_targets: usize,
    now_ms: i64,
) -> (JobKey, bool) {
    assert!(total_targets >= 1);
    let req = sub_submit_request(store, sub, command_id);
    let key = req.key.clone();
    {
        let tx = store.begin().await.unwrap();
        ManagementStore::lock(&tx).await.unwrap();
        binding::Entity::insert(sub_binding_row(&req, &sub.item_id))
            .exec_without_returning(&tx)
            .await
            .unwrap();
        runs::Entity::insert(sub_run_row(
            command_id,
            &sub.item_id,
            &store.node_id,
            "failed",
            now_ms - 2_000,
            Some(now_ms - 1_000),
            false,
            None,
        ))
        .exec_without_returning(&tx)
        .await
        .unwrap();
        JobStore::submit_in_transaction(&tx, &req, store.job_budget())
            .await
            .unwrap();
        JobStore::retain_details_in_transaction(&tx, &key)
            .await
            .unwrap();
        store::finish(tx, Ok(())).await.unwrap();
    }
    let claim = jobs
        .claim(&key, &store.node_id, "test-worker", 60_000)
        .await
        .unwrap();
    let root = SourceTarget {
        id: format!("root-{command_id}"),
        name: "root".into(),
        directory: true,
        size: None,
        version: "v1".into(),
        public_metadata: Vec::new(),
    };
    let root_target = jobs.record_root(&claim, root).await.unwrap();
    jobs.pin_publication(&claim, &root_target.key)
        .await
        .unwrap();
    jobs.prepare(&claim, &root_target.key, None).await.unwrap();
    publish_job_target(platform, &claim, &root_target.key)
        .await
        .unwrap();
    let child_count = total_targets - 1;
    if child_count > 0 {
        let files: Vec<SourceTarget> = (0..child_count)
            .map(|idx| SourceTarget {
                id: format!("child-{command_id}-{idx}"),
                name: format!("file-{idx}.bin"),
                directory: false,
                size: Some(64),
                version: "v1".into(),
                public_metadata: Vec::new(),
            })
            .collect();
        jobs.record_page(
            &claim,
            &root_target.key,
            &[],
            DiscoveryPage {
                targets: &files,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    }
    jobs.fail(
        &claim,
        provider_failure("provider Connect code: Unavailable"),
    )
    .await
    .unwrap();
    let tx = store.begin().await.unwrap();
    ManagementStore::lock(&tx).await.unwrap();
    let archived = JobStore::settle_unsuccessful_in_transaction(&tx, &key)
        .await
        .unwrap();
    store::finish(tx, Ok(())).await.unwrap();
    (key, archived)
}

async fn complete_empty_directory_job(
    platform: &Store,
    jobs: &JobStore,
    node_id: &str,
    key: &JobKey,
) {
    let claim = jobs
        .claim(key, node_id, "test-worker", 60_000)
        .await
        .unwrap();
    let root = SourceTarget {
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
    publish_job_target(platform, &claim, &target.key)
        .await
        .unwrap();
    jobs.record_page(&claim, &target.key, &[], DiscoveryPage::default())
        .await
        .unwrap();
    jobs.complete(&claim).await.unwrap();
}

async fn complete_file_job_with_cas(
    root_dir: &Path,
    platform: &Store,
    files: &ManagedFiles,
    jobs: &JobStore,
    node_id: &str,
    key: &JobKey,
    payload: &[u8],
) -> (String, String) {
    let claim = jobs
        .claim(key, node_id, "test-worker", 60_000)
        .await
        .unwrap();
    let root = SourceTarget {
        id: format!("file-{}", key.command_id),
        name: "published.bin".into(),
        directory: false,
        size: Some(payload.len() as u64),
        version: "v1".into(),
        public_metadata: Vec::new(),
    };
    let target = jobs.record_root(&claim, root).await.unwrap();
    jobs.pin_publication(&claim, &target.key).await.unwrap();
    let temp_file = root_dir.join(format!("payload-{}.bin", key.command_id));
    std::fs::write(&temp_file, payload).unwrap();
    let manifest = files.import_file(&temp_file).await.unwrap();
    let item_file = ItemFile {
        hash: manifest.hash.clone(),
        size: manifest.size,
        media_type: "application/octet-stream".into(),
    };
    let stage = format!("{}.part", Uuid::now_v7());
    jobs.start_staging(&claim, &target.key, &stage)
        .await
        .unwrap();
    jobs.progress(&claim, &target.key, &stage, item_file.size)
        .await
        .unwrap();
    jobs.prepare(&claim, &target.key, Some(item_file.clone()))
        .await
        .unwrap();
    jobs.sealed(&claim, &target.key, &item_file.hash, item_file.size)
        .await
        .unwrap();
    let receipt = publish_job_target(platform, &claim, &target.key)
        .await
        .unwrap();
    jobs.mark_projected(key, &target.key).await.unwrap();
    jobs.complete(&claim).await.unwrap();
    (receipt.object.item_id, item_file.hash)
}

async fn count_jobs_by_details(jobs: &JobStore, details: JobDetailsState) -> usize {
    let mut after = String::new();
    let mut total = 0usize;
    loop {
        let page = jobs
            .list_jobs_by_details("trove", details, &after, store::MAX_PAGE)
            .await
            .unwrap();
        if page.is_empty() {
            break;
        }
        let full = page.len() == store::MAX_PAGE as usize;
        after = page.last().unwrap().command_id.clone();
        total += page.len();
        if !full {
            break;
        }
    }
    total
}

async fn exercise_production_deadlock_recovery(url: &str, root: &Path) {
    let ids = IdGen::new();
    let now = Arc::new(AtomicI64::new(1_700_000_000_000));
    let clock: Arc<dyn Fn() -> i64 + Send + Sync> = {
        let now = now.clone();
        Arc::new(move || now.load(Ordering::Acquire))
    };

    let owner = Owner::open(url).await.unwrap();
    let platform = Arc::new(Store::open(url).await.unwrap());
    let mut store = ManagementStore::open_with_job_budget(&platform, JobBudget::default())
        .await
        .unwrap()
        .with_clock(clock.clone());
    store.attach_owner(&owner);
    let files = Arc::new(ManagedFiles::new(
        FileStore::open(root.join("cas")).unwrap(),
    ));
    let host = Arc::new(Host::new());
    let routes = weft_route::attach_routes(&owner, None, host.capacity())
        .await
        .unwrap();
    let ingest = Arc::new(
        IngestRuntime::open(
            platform.clone(),
            files.clone(),
            root.join("staging"),
            ingest_config(&host),
        )
        .await
        .unwrap(),
    );
    let logging = Arc::new(Logging::open(root.join("logs"), "info").unwrap());
    let management = Management::new(
        store.clone(),
        platform.clone(),
        ingest.clone(),
        host.clone(),
        Some(routes.clone()),
        logging.clone(),
    );

    let library = Library::local(owner.clone(), SPACE);
    library.catalog().initialize().await.unwrap();

    let behavior = Arc::new(Mutex::new(PluginBehavior::default()));
    let (registration, plugin_stop, plugin_task) = start_plugin(
        root,
        RecoveryPlugin {
            behavior: behavior.clone(),
        },
    )
    .await;
    management.register(registration, None).await.unwrap();

    let account_id = create_account(&store, "remote-acct-prod").await;
    let file_source_id = create_source(&store, "source/file-jobs").await;

    // Persist a real billing/auto-cancel reservation so we prove recovery never disturbs billing records.
    let billing_cycle_ms = now.load(Ordering::Acquire) + 3_600_000;
    let membership = p::Membership {
        key: p::MembershipKey {
            target: p::TypedRef {
                format: p::Format {
                    name: "creator".into(),
                    version: 1,
                },
                key: "billing-creator".into(),
            },
            plan: p::TypedRef {
                format: p::Format {
                    name: "plan".into(),
                    version: 1,
                },
                key: "monthly".into(),
            },
        },
        label: "Monthly".into(),
        target_display_name: Some("Billing Creator".into()),
        target_handle: Some("billing_creator".into()),
        paid: Some(true),
        renews: Some(true),
        renews_at_ms: Some(billing_cycle_ms),
        expires_at_ms: None,
        expires_at_is_charge_time: false,
        state: p::MembershipState::Active,
    };
    let terms = p::CancellationTerms {
        provider_revision: p::digest(&(
            &membership,
            p::CancellationEffect::KeepAccessUntilExpiry,
            &Vec::<p::CancellationReason>::new(),
            "$10",
        ))
        .unwrap(),
        membership,
        effect: p::CancellationEffect::KeepAccessUntilExpiry,
        reasons: Vec::new(),
    };
    let access = p::AccountAccess {
        provider: p::ProviderIdentity {
            provider_id: PROVIDER.into(),
            artifact: "v1".into(),
        },
        account: p::RecordRef {
            id: account_id,
            revision: 1,
        },
        credential_revision: 1,
        remote_account: p::TypedRef {
            format: p::Format {
                name: "account".into(),
                version: 1,
            },
            key: "remote-acct-prod".into(),
        },
    };
    store
        .set_inventory_rule(
            &access,
            "memberships",
            0,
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
                pull: Some(ScheduledPull {
                    interval_secs: 60,
                    page_size: 50,
                    route: direct_route(),
                }),
                auto_cancel: Some(AutoCancelPolicy {
                    enabled: true,
                    route: direct_route(),
                    reason_id: None,
                    anti_renewal_priority: false,
                    target_overrides: BTreeMap::new(),
                }),
            },
        )
        .await
        .unwrap();
    let billing_reservation = store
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

    // Subscriptions used for historical failed rows and post-recovery live checks.
    let sub_archive_owner = create_subscription(
        &management,
        Some(account_id),
        "creator/archive-owner",
        false,
        None,
    )
    .await;
    let sub_pre_recovery = create_subscription(
        &management,
        Some(account_id),
        "creator/pre-recovery-blocked",
        true,
        None,
    )
    .await;

    let jobs = ingest.jobs();

    // 1. Populate 339 `archived_unsuccessful` jobs summing to exactly 8,192 archived rows:
    //    56 jobs * (1 + 24 targets = 25 rows) = 1,400 rows
    //    283 jobs * (1 + 23 targets = 24 rows) = 6,792 rows
    //    Total = 339 jobs, 8,192 archived rows.
    let mut archived_keys = Vec::with_capacity(339);
    for idx in 0..339usize {
        let targets = if idx < 56 { 24 } else { 23 };
        let cmd_id = ids.next_v7();
        let (key, archived) = create_settled_sub_job_with_targets(
            &platform,
            &store,
            jobs,
            &sub_archive_owner,
            &cmd_id,
            targets,
            now.load(Ordering::Acquire),
        )
        .await;
        assert!(archived, "archived job #{idx} must land in archive");
        archived_keys.push(key);
    }
    let usage = jobs.quota_usage(JobBudget::default()).await.unwrap();
    assert_eq!(usage.accepted, 0);
    assert_eq!(usage.archived_rows, 8192);

    // 2. Populate 3,910 failed `settled_full` + 1 cancelled `settled_full` = 3,911 `settled_full` jobs.
    //    Because archived_rows == 8,192, `settle_unsuccessful_in_transaction` transitions each
    //    into `settled_full` (consuming 1 `accepted` slot each).
    let mut settled_failed_keys = Vec::with_capacity(3910);
    for chunk_start in (0..3910usize).step_by(128) {
        let chunk_end = (chunk_start + 128).min(3910);
        let mut batch_keys = Vec::with_capacity(chunk_end - chunk_start);
        {
            let tx = store.begin().await.unwrap();
            ManagementStore::lock(&tx).await.unwrap();
            for _ in chunk_start..chunk_end {
                let cmd_id = ids.next_v7();
                let req = sub_submit_request(&store, &sub_archive_owner, &cmd_id);
                binding::Entity::insert(sub_binding_row(&req, &sub_archive_owner.item_id))
                    .exec_without_returning(&tx)
                    .await
                    .unwrap();
                runs::Entity::insert(sub_run_row(
                    &cmd_id,
                    &sub_archive_owner.item_id,
                    &store.node_id,
                    "failed",
                    now.load(Ordering::Acquire) - 2_000,
                    Some(now.load(Ordering::Acquire) - 1_000),
                    false,
                    None,
                ))
                .exec_without_returning(&tx)
                .await
                .unwrap();
                JobStore::submit_in_transaction(&tx, &req, store.job_budget())
                    .await
                    .unwrap();
                JobStore::retain_details_in_transaction(&tx, &req.key)
                    .await
                    .unwrap();
                batch_keys.push(req.key);
            }
            store::finish(tx, Ok(())).await.unwrap();
        }
        for key in &batch_keys {
            let claim = jobs
                .claim(key, &store.node_id, "test-worker", 60_000)
                .await
                .unwrap();
            jobs.fail(
                &claim,
                provider_failure("provider Connect code: Unavailable"),
            )
            .await
            .unwrap();
        }
        {
            let tx = store.begin().await.unwrap();
            ManagementStore::lock(&tx).await.unwrap();
            for key in &batch_keys {
                let archived = JobStore::settle_unsuccessful_in_transaction(&tx, key)
                    .await
                    .unwrap();
                assert!(!archived, "full archive must freeze into settled_full");
            }
            store::finish(tx, Ok(())).await.unwrap();
        }
        settled_failed_keys.extend(batch_keys);
    }

    // 1 cancelled `settled_full` job.
    let settled_cancelled_key = {
        let cmd_id = ids.next_v7();
        let req = sub_submit_request(&store, &sub_archive_owner, &cmd_id);
        let key = req.key.clone();
        {
            let tx = store.begin().await.unwrap();
            ManagementStore::lock(&tx).await.unwrap();
            binding::Entity::insert(sub_binding_row(&req, &sub_archive_owner.item_id))
                .exec_without_returning(&tx)
                .await
                .unwrap();
            runs::Entity::insert(sub_run_row(
                &cmd_id,
                &sub_archive_owner.item_id,
                &store.node_id,
                "cancelled",
                now.load(Ordering::Acquire) - 2_000,
                Some(now.load(Ordering::Acquire) - 1_000),
                false,
                None,
            ))
            .exec_without_returning(&tx)
            .await
            .unwrap();
            JobStore::submit_in_transaction(&tx, &req, store.job_budget())
                .await
                .unwrap();
            JobStore::retain_details_in_transaction(&tx, &key)
                .await
                .unwrap();
            store::finish(tx, Ok(())).await.unwrap();
        }
        jobs.cancel(&key).await.unwrap();
        let tx = store.begin().await.unwrap();
        ManagementStore::lock(&tx).await.unwrap();
        let archived = JobStore::settle_unsuccessful_in_transaction(&tx, &key)
            .await
            .unwrap();
        assert!(!archived);
        store::finish(tx, Ok(())).await.unwrap();
        key
    };

    // 3. Populate 99 full completed file jobs (first one publishes a real CAS file + Item).
    let mut full_completed_keys = Vec::with_capacity(99);
    let mut preserved_file_item = None;
    let published_payload = b"preserved-completed-publication-bytes";
    for idx in 0..99usize {
        let cmd_id = ids.next_v7();
        let (b, _) = store
            .bind_job(Submit {
                command_id: cmd_id,
                source_id: file_source_id.clone(),
                artifact: "v1".into(),
                max_file_bytes: 1024 * 1024,
                start: Some(false),
                ..Default::default()
            })
            .await
            .unwrap();
        if idx == 0 {
            let (item_id, hash) = complete_file_job_with_cas(
                root,
                &platform,
                &files,
                jobs,
                &store.node_id,
                &b.request.key,
                published_payload,
            )
            .await;
            preserved_file_item = Some((item_id, hash));
        } else {
            complete_empty_directory_job(&platform, jobs, &store.node_id, &b.request.key).await;
        }
        full_completed_keys.push(b.request.key);
    }
    let (preserved_item_id, preserved_hash) = preserved_file_item.unwrap();

    // 4. Populate 78 full failed retryable file jobs (`start: Some(true)` -> has `recovery_start`).
    let mut full_failed_keys = Vec::with_capacity(78);
    for _ in 0..78usize {
        let cmd_id = ids.next_v7();
        let (b, _) = store
            .bind_job(Submit {
                command_id: cmd_id,
                source_id: file_source_id.clone(),
                artifact: "v1".into(),
                max_file_bytes: 1024 * 1024,
                start: Some(true),
                ..Default::default()
            })
            .await
            .unwrap();
        let claim = jobs
            .claim(&b.request.key, &store.node_id, "test-worker", 60_000)
            .await
            .unwrap();
        jobs.fail(
            &claim,
            provider_failure("provider Connect code: Unavailable"),
        )
        .await
        .unwrap();
        full_failed_keys.push(b.request.key);
    }

    // 5. Populate 5 `full_retained` failed credential-paused subscriptions with active `active_command_id`.
    let mut cred_paused_keys = Vec::with_capacity(5);
    for idx in 0..5usize {
        let sub = create_subscription(
            &management,
            Some(account_id),
            &format!("creator/cred-paused-{idx}"),
            true,
            None,
        )
        .await;
        let cmd_id = ids.next_v7();
        let req = sub_submit_request(&store, &sub, &cmd_id);
        let key = req.key.clone();
        {
            let tx = store.begin().await.unwrap();
            ManagementStore::lock(&tx).await.unwrap();
            binding::Entity::insert(sub_binding_row(&req, &sub.item_id))
                .exec_without_returning(&tx)
                .await
                .unwrap();
            runs::Entity::insert(sub_run_row(
                &cmd_id,
                &sub.item_id,
                &store.node_id,
                "failed",
                now.load(Ordering::Acquire) - 2_000,
                None,
                false,
                Some(account_id),
            ))
            .exec_without_returning(&tx)
            .await
            .unwrap();
            states::Entity::update_many()
                .col_expr(
                    states::Column::ActiveCommandId,
                    Expr::val(Some(cmd_id.clone())),
                )
                .col_expr(
                    states::Column::PausedReason,
                    Expr::val(Some("credentials".to_owned())),
                )
                .col_expr(
                    states::Column::PausedCredentialRevision,
                    Expr::val(Some(1i64)),
                )
                .col_expr(
                    states::Column::NextCheckAtMs,
                    Expr::val(Option::<i64>::None),
                )
                .filter(states::Column::SubscriptionItemId.eq(&sub.item_id))
                .exec(&tx)
                .await
                .unwrap();
            JobStore::submit_in_transaction(&tx, &req, store.job_budget())
                .await
                .unwrap();
            JobStore::retain_details_in_transaction(&tx, &key)
                .await
                .unwrap();
            store::finish(tx, Ok(())).await.unwrap();
        }
        let claim = jobs
            .claim(&key, &store.node_id, "test-worker", 60_000)
            .await
            .unwrap();
        jobs.fail(
            &claim,
            JobFailure {
                kind: FailureKind::Authentication,
                operation: "ingest".into(),
                detail: "provider Connect code: Unauthenticated".into(),
            },
        )
        .await
        .unwrap();
        cred_paused_keys.push((sub.item_id, key));
    }

    // 6. Populate 3 user-paused file jobs (`details = "full"`, `state = "paused"`, `paused_by_user = true`).
    let mut user_paused_keys = Vec::with_capacity(3);
    for _ in 0..3usize {
        let cmd_id = ids.next_v7();
        let (b, _) = store
            .bind_job(Submit {
                command_id: cmd_id,
                source_id: file_source_id.clone(),
                artifact: "v1".into(),
                max_file_bytes: 1024 * 1024,
                start: Some(true),
                ..Default::default()
            })
            .await
            .unwrap();
        jobs.pause_by_user(&b.request.key).await.unwrap();
        user_paused_keys.push(b.request.key);
    }

    // Verify exact production deadlock quota state BEFORE recovery.
    let before_usage = jobs.quota_usage(JobBudget::default()).await.unwrap();
    assert_eq!(before_usage.accepted, 4096);
    assert_eq!(before_usage.max_jobs, 4096);
    assert_eq!(before_usage.archived_rows, 8192);
    assert_eq!(before_usage.max_archive_rows, 8192);

    // Offline checks pass cleanly even on the saturated pre-recovery DB.
    weft_ingest::offline::check(platform.connection(), None)
        .await
        .unwrap();
    ManagementStore::check_offline(platform.connection())
        .await
        .unwrap();

    // BEFORE recovery: both file job submit AND subscription admission MUST fail with Capacity / ResourceExhausted!
    let blocked_file = store
        .bind_job(Submit {
            command_id: ids.next_v7(),
            source_id: file_source_id.clone(),
            artifact: "v1".into(),
            max_file_bytes: 1024 * 1024,
            start: Some(false),
            ..Default::default()
        })
        .await;
    let err = blocked_file
        .err()
        .expect("submit must fail at 4096 accepted");
    assert!(
        matches!(
            err,
            Error::Capacity | Error::Job(weft_ingest::jobs::JobError::Capacity)
        ),
        "expected Capacity, got {err:?}"
    );
    assert_eq!(err.code(), connectrpc::ErrorCode::ResourceExhausted);

    let blocked_sub = management
        .check_subscription_for_test(SPACE, &sub_pre_recovery.item_id)
        .await;
    let err = blocked_sub.expect_err("check_subscription must fail at 4096 accepted");
    assert!(
        matches!(
            err,
            Error::Capacity | Error::Job(weft_ingest::jobs::JobError::Capacity)
        ),
        "expected Capacity, got {err:?}"
    );
    assert_eq!(err.code(), connectrpc::ErrorCode::ResourceExhausted);

    // Push `sub_pre_recovery` next_check_at_ms into the future while we measure exact
    // steady-state recovery (`accepted == 185`), before enabling live post-recovery subscriptions.
    states::Entity::update_many()
        .col_expr(
            states::Column::NextCheckAtMs,
            Expr::val(Some(now.load(Ordering::Acquire) + 3_600_000_000)),
        )
        .filter(states::Column::SubscriptionItemId.eq(&sub_pre_recovery.item_id))
        .exec(&store.connection)
        .await
        .unwrap();

    // Tick 1: single `compact_subscriptions` call immediately recovers admission headroom (< 4032)
    // and begins archive eviction, notifying `schedule_changed` to continue draining.
    let _ = store.schedule_changed.notified().now_or_never();
    management.compact_subscriptions().await.unwrap();
    let after_tick1 = jobs.quota_usage(JobBudget::default()).await.unwrap();
    assert!(
        after_tick1.accepted < 4096 - 64,
        "first tick must immediately recover >= 64 admission slots, got accepted={}",
        after_tick1.accepted
    );
    assert!(
        after_tick1.archived_rows < 8192,
        "first tick must begin evicting archived_rows, got {}",
        after_tick1.archived_rows
    );
    assert!(
        store.schedule_changed.notified().now_or_never().is_some(),
        "remaining settled_full / archive work must re-notify schedule_changed"
    );

    // Start the real scheduler loop and let automatic startup recovery drain to steady state!
    management.start_scheduler(SPACE);
    store.schedule_changed.notify_one();
    tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            let usage = jobs.quota_usage(JobBudget::default()).await.unwrap();
            // Poll only for existence. Walking thousands of rows on the single
            // writer connection competes with the scheduler we are observing.
            if usage.archived_rows <= ARCHIVE_TARGET_ROWS
                && jobs
                    .list_jobs_by_details("trove", JobDetailsState::SettledFull, "", 1)
                    .await
                    .unwrap()
                    .is_empty()
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("scheduler must drain all settled_full and evict archive_rows <= 4096");

    let recovered = jobs.quota_usage(JobBudget::default()).await.unwrap();
    assert_eq!(
        recovered.accepted, 185,
        "accepted must drop from 4096 to 185 (99 completed + 78 failed + 5 cred-paused + 3 user-paused)"
    );
    assert!(
        recovered.archived_rows <= ARCHIVE_TARGET_ROWS && recovered.archived_rows > 0,
        "archived_rows must be evicted to <= 4096 while keeping newest entries, got {}",
        recovered.archived_rows
    );
    assert_eq!(
        count_jobs_by_details(jobs, JobDetailsState::SettledFull).await,
        0
    );
    assert_eq!(
        count_jobs_by_details(jobs, JobDetailsState::CompactingSettledFull).await,
        0
    );
    assert_eq!(
        count_jobs_by_details(jobs, JobDetailsState::CompactingArchived).await,
        0
    );

    // Verify compacted unsuccessful jobs expose clean wire & results views (`can_retry = false`,
    // `compacted_result = None`, `job_results` succeeds with `coverage = "unavailable"`).
    for (sample_key, expected_state) in [
        (&settled_failed_keys[0], "failed"),
        (&settled_cancelled_key, "cancelled"),
    ] {
        let rec = jobs.query(sample_key).await.unwrap();
        assert!(
            matches!(rec, JobRecord::CompactedUnsuccessful(_)),
            "settled job must be CompactedUnsuccessful, got {rec:?}"
        );
        let wire = management.job(&sample_key.command_id).await.unwrap();
        assert_eq!(wire.state, expected_state);
        assert!(!wire.can_retry);
        assert!(wire.compacted_result.is_none());
        assert!(wire.attempt.is_some());
        assert!(wire.revision.is_some());
        if expected_state == "failed" {
            assert_eq!(wire.failure_kind.as_deref(), Some("Provider"));
            assert!(wire.failure.is_set());
        }
        let results = management
            .job_results(MappingPage {
                command_id: sample_key.command_id.clone(),
                workspace_id: Some(SPACE.into()),
                limit: 32,
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(results.coverage, "unavailable");
        assert!(results.gap);
        assert!(results.summary.as_option().unwrap().results_expired);
    }

    // Verify recoverable_bindings_page_with_adopted never returns compacted unsuccessful jobs.
    let (recoverable, _) = store
        .recoverable_bindings_page_with_adopted(
            "",
            store::MAX_PAGE,
            RecoverySqlFilter::Plugin(PROVIDER),
            true,
            &BTreeSet::new(),
        )
        .await
        .unwrap();
    for item in recoverable {
        let item = item.unwrap();
        let rec = jobs.query(&item.binding.request.key).await.unwrap();
        assert!(
            !matches!(
                rec,
                JobRecord::CompactingUnsuccessful(_) | JobRecord::CompactedUnsuccessful(_)
            ),
            "recoverable bindings SQL filter must exclude compacted unsuccessful jobs"
        );
    }

    // Verify ALL 185 protected accepted jobs + publication & billing records remain 100% untouched!
    for (sub_id, key) in &cred_paused_keys {
        let rec = jobs.query(key).await.unwrap();
        let JobRecord::Full(snap) = rec else {
            panic!("credential-paused full_retained job must remain Full");
        };
        assert_eq!(snap.state, JobState::Failed);
        let rt = states::Entity::find_by_id(sub_id)
            .one(&store.connection)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            rt.active_command_id.as_deref(),
            Some(key.command_id.as_str())
        );
        assert_eq!(rt.paused_reason.as_deref(), Some("credentials"));
    }
    assert_eq!(
        count_jobs_by_details(jobs, JobDetailsState::FullRetained).await,
        5
    );
    for key in &user_paused_keys {
        let JobRecord::Full(snap) = jobs.query(key).await.unwrap() else {
            panic!("user-paused job must remain Full");
        };
        assert_eq!(snap.state, JobState::Paused);
        assert!(snap.paused_by_user);
    }
    for key in &full_failed_keys {
        let JobRecord::Full(snap) = jobs.query(key).await.unwrap() else {
            panic!("retryable full failed job must remain Full");
        };
        assert_eq!(snap.state, JobState::Failed);
    }
    let sample_retryable = management
        .job(&full_failed_keys[0].command_id)
        .await
        .unwrap();
    assert!(sample_retryable.can_retry);
    for key in &full_completed_keys {
        let JobRecord::Full(snap) = jobs.query(key).await.unwrap() else {
            panic!("full completed job must remain Full");
        };
        assert_eq!(snap.state, JobState::Completed);
    }

    // Publication evidence (Item + CAS bytes) untouched.
    let meta = owner
        .item_get_file_meta(GetItem {
            space: library.space(),
            item_id: preserved_item_id,
        })
        .await
        .unwrap();
    assert_eq!(meta.hash, preserved_hash);
    let ready_path = files.ready_path(&preserved_hash).await.unwrap();
    assert_eq!(
        tokio::fs::read(ready_path).await.unwrap(),
        published_payload
    );

    // Billing reservation untouched.
    let reservations = records::list_inventory_auto_cancels_in(
        &store.connection,
        Some(&account_id.to_string()),
        Some(SPACE),
    )
    .await
    .unwrap();
    assert_eq!(reservations.len(), 1);
    assert_eq!(reservations[0].1.target_key, billing_reservation.target_key);
    assert_eq!(
        reservations[0].1.billing_cycle_at_ms,
        billing_reservation.billing_cycle_at_ms
    );

    // Offline checks pass 100% after recovery!
    weft_ingest::offline::check(platform.connection(), None)
        .await
        .unwrap();
    ManagementStore::check_offline(platform.connection())
        .await
        .unwrap();

    // Post-recovery live subscription checks:
    // 1) Ordinary incremental subscription admits via the running scheduler, completes,
    //    compacts its completed job, and advances checkpoint to b"cp-1".
    let sub_ordinary =
        create_subscription(&management, Some(account_id), ORDINARY_TARGET, true, None).await;
    store.schedule_changed.notify_one();
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let rt = states::Entity::find_by_id(&sub_ordinary.item_id)
                .one(&store.connection)
                .await
                .unwrap()
                .unwrap();
            if rt.checkpoint_bytes == b"cp-1" && rt.active_command_id.is_none() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("ordinary incremental subscription must admit, complete, and advance checkpoint");

    // 2) Automatic continuous-history backfill: complete its initial ordinary head check first,
    //    then run automatic history page 1 (advances history cursor to "page-2").
    let sub_history = create_subscription(
        &management,
        None,
        HISTORY_TARGET,
        true,
        Some(SubscriptionInitialWindow::Since(
            "2026-01-01T00:00:00Z".into(),
        )),
    )
    .await;
    store.schedule_changed.notify_one();
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let rt = states::Entity::find_by_id(&sub_history.item_id)
                .one(&store.connection)
                .await
                .unwrap()
                .unwrap();
            if rt.checkpoint_bytes == b"head-1" && rt.active_command_id.is_none() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("sub_history initial head check must complete");
    // Now `latest ordinary run == "completed"` and `next_check_at_ms > now`, so automatic
    // history backfill is eligible!
    management
        .check_subscription_mode_for_test(SPACE, &sub_history.item_id, true)
        .await
        .unwrap();
    let history_after_page1 = states::Entity::find_by_id(&sub_history.item_id)
        .one(&store.connection)
        .await
        .unwrap()
        .unwrap();
    let history_wire1 = runtime_wire(&history_after_page1).unwrap();
    assert_eq!(history_wire1.backfills.len(), 1);
    let cursor1: Value = serde_json::from_slice(&history_wire1.backfills[0].through).unwrap();
    assert_eq!(cursor1["cursor"], "page-2");

    // 3) Failed history page 2 MUST NOT advance history cursor (stays "page-2").
    //    Run while `sub_history.next_check_at_ms > now` and `history.next_at_ms <= now`.
    behavior.lock().unwrap().history_page2_fail = true;
    management
        .check_subscription_mode_for_test(SPACE, &sub_history.item_id, true)
        .await
        .unwrap();
    let history_failed_runs = runs::Entity::find()
        .filter(runs::Column::SubscriptionItemId.eq(&sub_history.item_id))
        .filter(runs::Column::State.eq("failed"))
        .filter(runs::Column::FinishedAtMs.is_not_null())
        .all(&store.connection)
        .await
        .unwrap();
    assert!(
        !history_failed_runs.is_empty(),
        "history page 2 failure must settle as failed"
    );
    let history_after_fail = states::Entity::find_by_id(&sub_history.item_id)
        .one(&store.connection)
        .await
        .unwrap()
        .unwrap();
    let history_wire_fail = runtime_wire(&history_after_fail).unwrap();
    let cursor_after_fail: Value =
        serde_json::from_slice(&history_wire_fail.backfills[0].through).unwrap();
    assert_eq!(
        cursor_after_fail["cursor"], "page-2",
        "failed history page must NEVER advance history cursor"
    );

    // 4) Failed ordinary run MUST NOT advance checkpoint (stays b"cp-1").
    behavior.lock().unwrap().ordinary_fail = true;
    now.fetch_add(7_200_000, Ordering::AcqRel);
    store.schedule_changed.notify_one();
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let failed_runs = runs::Entity::find()
                .filter(runs::Column::SubscriptionItemId.eq(&sub_ordinary.item_id))
                .filter(runs::Column::State.eq("failed"))
                .filter(runs::Column::FinishedAtMs.is_not_null())
                .all(&store.connection)
                .await
                .unwrap();
            if !failed_runs.is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("failed ordinary run must settle");
    let ordinary_after_fail = states::Entity::find_by_id(&sub_ordinary.item_id)
        .one(&store.connection)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(ordinary_after_fail.checkpoint_bytes, b"cp-1");
    assert!(ordinary_after_fail.active_command_id.is_none());

    // 5) Repeated failures stay strictly bounded: neither `accepted` nor `archived_rows` re-exhausts.
    // Disable `sub_ordinary` and `sub_history` so only `sub_fail_loop` runs while we advance the clock.
    for item_id in [&sub_ordinary.item_id, &sub_history.item_id] {
        management
            .set_subscription_enabled(SetSubscriptionEnabledRequest {
                command_id: Uuid::now_v7().to_string(),
                key: Some(SubscriptionKey {
                    workspace_id: SPACE.into(),
                    item_id: item_id.clone(),
                    ..Default::default()
                })
                .into(),
                enabled: false,
                ..Default::default()
            })
            .await
            .unwrap();
    }
    behavior.lock().unwrap().fail_loop_targets = 40;
    let sub_fail_loop = create_subscription(&management, None, FAIL_LOOP_TARGET, true, None).await;
    for expected in 1..=8usize {
        states::Entity::update_many()
            .col_expr(
                states::Column::NextCheckAtMs,
                Expr::val(Some(now.load(Ordering::Acquire))),
            )
            .filter(states::Column::SubscriptionItemId.eq(&sub_fail_loop.item_id))
            .exec(&store.connection)
            .await
            .unwrap();
        store.schedule_changed.notify_one();
        tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                let count = runs::Entity::find()
                    .filter(runs::Column::SubscriptionItemId.eq(&sub_fail_loop.item_id))
                    .filter(runs::Column::State.eq("failed"))
                    .filter(runs::Column::FinishedAtMs.is_not_null())
                    .all(&store.connection)
                    .await
                    .unwrap()
                    .len();
                if count >= expected {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .expect("repeated failure run must settle");
        now.fetch_add(86_400_000, Ordering::AcqRel);
    }
    management
        .set_subscription_enabled(SetSubscriptionEnabledRequest {
            command_id: Uuid::now_v7().to_string(),
            key: Some(SubscriptionKey {
                workspace_id: SPACE.into(),
                item_id: sub_fail_loop.item_id.clone(),
                ..Default::default()
            })
            .into(),
            enabled: false,
            ..Default::default()
        })
        .await
        .unwrap();
    store.schedule_changed.notify_one();
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            management.compact_subscriptions().await.unwrap();
            let usage = jobs.quota_usage(JobBudget::default()).await.unwrap();
            if usage.accepted == 185 && usage.archived_rows <= ARCHIVE_TARGET_ROWS {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("repeated failures must stay strictly bounded in accepted and archived_rows");

    let final_usage = jobs.quota_usage(JobBudget::default()).await.unwrap();
    assert_eq!(final_usage.accepted, 185);
    assert!(final_usage.archived_rows <= ARCHIVE_TARGET_ROWS);

    if let Err(failure) = management.close().await {
        assert!(
            matches!(failure.cause, Error::Ingest(_)),
            "only intentionally induced provider ingest failures may appear on close, got {failure:?}"
        );
    }
    plugin_stop.cancel();
    plugin_task.await.unwrap();
    host.close().await.unwrap();
    routes.close().await.unwrap();
    files.close().await.unwrap();
    logging.close().await.unwrap();

    // Final offline integrity checks pass 100%!
    weft_ingest::offline::check(platform.connection(), None)
        .await
        .unwrap();
    ManagementStore::check_offline(platform.connection())
        .await
        .unwrap();

    drop(management);
    drop(routes);
    drop(ingest);
    drop(store);
    Arc::try_unwrap(platform)
        .ok()
        .expect("sole platform reference")
        .close()
        .await
        .unwrap();
    owner.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn quota_recovery_production_deadlock_sqlite() {
    let temp = tempfile::tempdir_in("/tmp").unwrap();
    let url = sqlite_url(&temp.path().join("quota-deadlock.sqlite"));
    exercise_production_deadlock_recovery(&url, temp.path()).await;
}

#[cfg(feature = "postgres")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires a fresh isolated PostgreSQL database"]
async fn quota_recovery_production_deadlock_postgres() {
    let url =
        std::env::var("TROVE_TEST_DATABASE_URL").expect("isolated PostgreSQL database required");
    assert!(url.starts_with("postgres:") || url.starts_with("postgresql:"));
    Owner::migrate(&url).await.unwrap();
    let temp = tempfile::tempdir_in("/tmp").unwrap();
    exercise_production_deadlock_recovery(&url, temp.path()).await;
}

#[tokio::test]
async fn quota_recovery_skips_protected_last_run_proof_and_retained_run_proofs() {
    let ids = IdGen::new();
    let temp = tempfile::tempdir_in("/tmp").unwrap();
    let url = sqlite_url(&temp.path().join("protected-proofs.sqlite"));
    let now_ms = 1_700_000_000_000i64;

    let owner = Owner::open(&url).await.unwrap();
    let platform = Arc::new(Store::open(&url).await.unwrap());
    let mut store = ManagementStore::open_with_job_budget(&platform, JobBudget::default())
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
    let logging = Arc::new(Logging::open(temp.path().join("logs"), "info").unwrap());
    let management = Management::new(
        store.clone(),
        platform.clone(),
        ingest.clone(),
        host.clone(),
        None,
        logging,
    );
    let library = Library::local(owner.clone(), SPACE);
    library.catalog().initialize().await.unwrap();

    let sub_unreferenced =
        create_subscription(&management, None, "creator/unreferenced", false, None).await;
    let sub_uncheckpointed_retry = create_subscription(
        &management,
        None,
        "creator/uncheckpointed-retry",
        false,
        None,
    )
    .await;
    let sub_checkpointed =
        create_subscription(&management, None, "creator/checkpointed", false, None).await;
    let sub_retained_proof =
        create_subscription(&management, None, "creator/retained-proof", false, None).await;

    let jobs = ingest.jobs();

    // Populate 200 archived_unsuccessful jobs * 25 rows (1 + 24 targets) = 5,000 archived rows > 4,096.
    // Index 0: oldest unreferenced (MUST be evicted)
    // Index 1: referenced by uncheckpointed subscription's `ext.last_run_proof` with pending retry (MUST be skipped!)
    // Index 2: referenced by checkpointed subscription's `ext.last_run_proof` (NOT protected -> MUST be evicted!)
    // Index 3: referenced by subscription's `ext.retained_run_proofs` (MUST be skipped!)
    // Indices 4..199: unreferenced (oldest ones evicted until archived_rows <= 4,096).
    let mut keys = Vec::with_capacity(200);
    for idx in 0..200usize {
        let owner_sub = match idx {
            1 => &sub_uncheckpointed_retry,
            2 => &sub_checkpointed,
            3 => &sub_retained_proof,
            _ => &sub_unreferenced,
        };
        let cmd_id = ids.next_v7();
        let (key, archived) = create_settled_sub_job_with_targets(
            &platform, &store, jobs, owner_sub, &cmd_id, 24, now_ms,
        )
        .await;
        assert!(archived);
        keys.push(key);
    }

    let make_proof = |command_id: &str| LastRunExecutionProof {
        command_id: command_id.to_owned(),
        account_id: None,
        credential_revision: None,
        remote_account_key: None,
        execution_node_id: store.node_id.clone(),
        ordinary: true,
        head_only: false,
        succeeded: false,
        all_expected_published_and_projected: false,
        checkpoint_settled: false,
    };

    // Wire `ext.last_run_proof` + pending retries on `sub_uncheckpointed_retry` (keys[1]).
    {
        let tx = store.begin().await.unwrap();
        ManagementStore::lock(&tx).await.unwrap();
        states::Entity::update_many()
            .col_expr(states::Column::CheckpointBytes, Expr::val(Vec::<u8>::new()))
            .col_expr(
                states::Column::RetryKeys,
                Expr::val(serde_json::to_vec(&vec!["hole-1"]).unwrap()),
            )
            .filter(states::Column::SubscriptionItemId.eq(&sub_uncheckpointed_retry.item_id))
            .exec(&tx)
            .await
            .unwrap();
        let mut ext =
            SubscriptionRuntimeExt::empty(SPACE, PROVIDER, &sub_uncheckpointed_retry.item_id);
        ext.last_run_proof = Some(make_proof(&keys[1].command_id));
        records::upsert_subscription_ext_in(&tx, &ext)
            .await
            .unwrap();

        // Wire `ext.last_run_proof` on CHECKPOINTED `sub_checkpointed` (keys[2]).
        states::Entity::update_many()
            .col_expr(
                states::Column::CheckpointBytes,
                Expr::val(b"committed-cp".to_vec()),
            )
            .col_expr(
                states::Column::RetryKeys,
                Expr::val(serde_json::to_vec(&vec!["hole-2"]).unwrap()),
            )
            .filter(states::Column::SubscriptionItemId.eq(&sub_checkpointed.item_id))
            .exec(&tx)
            .await
            .unwrap();
        let mut ext_cp = SubscriptionRuntimeExt::empty(SPACE, PROVIDER, &sub_checkpointed.item_id);
        ext_cp.last_run_proof = Some(make_proof(&keys[2].command_id));
        records::upsert_subscription_ext_in(&tx, &ext_cp)
            .await
            .unwrap();

        // Wire `ext.retained_run_proofs` on `sub_retained_proof` (keys[3]).
        let mut ext_ret =
            SubscriptionRuntimeExt::empty(SPACE, PROVIDER, &sub_retained_proof.item_id);
        ext_ret
            .retained_run_proofs
            .insert(keys[3].command_id.clone(), make_proof(&keys[3].command_id));
        records::upsert_subscription_ext_in(&tx, &ext_ret)
            .await
            .unwrap();

        store::finish(tx, Ok(())).await.unwrap();
    }

    assert_eq!(
        jobs.quota_usage(JobBudget::default())
            .await
            .unwrap()
            .archived_rows,
        5000
    );

    // Run compaction; 1 pass suffices (evicts ~37 jobs * 25 = 925 rows -> 4075 <= 4096).
    management.compact_subscriptions().await.unwrap();

    let after = jobs.quota_usage(JobBudget::default()).await.unwrap();
    assert!(
        after.archived_rows <= ARCHIVE_TARGET_ROWS,
        "archived_rows must drop to <= 4096, got {}",
        after.archived_rows
    );

    // Protected uncheckpointed `last_run_proof` job (keys[1]) MUST still be Full with all 24 targets!
    assert!(
        matches!(jobs.query(&keys[1]).await.unwrap(), JobRecord::Full(_)),
        "protected uncheckpointed last_run_proof archived job must be skipped"
    );
    assert_eq!(jobs.targets(&keys[1], "", 128).await.unwrap().len(), 24);

    // Protected `retained_run_proofs` job (keys[3]) MUST still be Full with all 24 targets!
    assert!(
        matches!(jobs.query(&keys[3]).await.unwrap(), JobRecord::Full(_)),
        "protected retained_run_proofs archived job must be skipped"
    );
    assert_eq!(jobs.targets(&keys[3], "", 128).await.unwrap().len(), 24);

    // Older unreferenced job (keys[0]) AND checkpointed subscription's `last_run_proof` (keys[2])
    // AND adjacent unreferenced jobs (keys[4]) MUST have been evicted cleanly!
    for evicted_idx in [0usize, 2, 4] {
        assert!(
            matches!(
                jobs.query(&keys[evicted_idx]).await.unwrap(),
                JobRecord::CompactedUnsuccessful(_)
            ),
            "unprotected older archived job #{evicted_idx} must be compacted"
        );
    }

    // Verify retry_keys on sub_uncheckpointed_retry remained intact.
    let rt = states::Entity::find_by_id(&sub_uncheckpointed_retry.item_id)
        .one(&store.connection)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(retry_queue(&rt).unwrap(), vec!["hole-1"]);

    management.close().await.unwrap();
    weft_ingest::offline::check(platform.connection(), None)
        .await
        .unwrap();
    ManagementStore::check_offline(platform.connection())
        .await
        .unwrap();
    drop(management);
    drop(ingest);
    drop(store);
    Arc::try_unwrap(platform)
        .ok()
        .expect("sole platform reference")
        .close()
        .await
        .unwrap();
    owner.close().await.unwrap();
}

#[tokio::test]
async fn quota_recovery_protects_active_command_without_last_proof_and_newly_settled_under_gate() {
    let ids = IdGen::new();
    let temp = tempfile::tempdir_in("/tmp").unwrap();
    let url = sqlite_url(&temp.path().join("protected-gate.sqlite"));
    let now_ms = 1_700_000_000_000i64;

    let owner = Owner::open(&url).await.unwrap();
    let platform = Arc::new(Store::open(&url).await.unwrap());
    let mut store = ManagementStore::open_with_job_budget(&platform, JobBudget::default())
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
    let logging = Arc::new(Logging::open(temp.path().join("logs"), "info").unwrap());
    let management = Arc::new(Management::new(
        store.clone(),
        platform.clone(),
        ingest.clone(),
        host,
        None,
        logging,
    ));
    let library = Library::local(owner.clone(), SPACE);
    library.catalog().initialize().await.unwrap();

    let sub_unreferenced =
        create_subscription(&management, None, "creator/unreferenced-gate", false, None).await;
    let sub_active_only =
        create_subscription(&management, None, "creator/active-only", false, None).await;
    let sub_newly_settled =
        create_subscription(&management, None, "creator/newly-settled", false, None).await;

    let jobs = ingest.jobs();

    // Populate 200 archived_unsuccessful jobs (200 * 25 = 5,000 archived rows > 4,096).
    // - keys[1]: referenced ONLY by `sub_active_only.active_command_id` with NO
    //   `KIND_SUBSCRIPTION_RUNTIME_EXT` row and NO `last_run_proof`.
    // - keys[2]: initially unprotected when eviction begins, then protected under
    //   `subscription_gate` right after candidate enumeration before eviction inspects
    //   protection under the gate.
    let mut keys = Vec::with_capacity(200);
    for idx in 0..200usize {
        let owner_sub = match idx {
            1 => &sub_active_only,
            2 => &sub_newly_settled,
            _ => &sub_unreferenced,
        };
        let cmd_id = ids.next_v7();
        let (key, archived) = create_settled_sub_job_with_targets(
            &platform, &store, jobs, owner_sub, &cmd_id, 24, now_ms,
        )
        .await;
        assert!(archived);
        keys.push(key);
    }

    // Wire ONLY `active_command_id` on `sub_active_only` (zero `KIND_SUBSCRIPTION_RUNTIME_EXT` row).
    {
        let tx = store.begin().await.unwrap();
        ManagementStore::lock(&tx).await.unwrap();
        states::Entity::update_many()
            .col_expr(
                states::Column::ActiveCommandId,
                Expr::val(Some(keys[1].command_id.clone())),
            )
            .filter(states::Column::SubscriptionItemId.eq(&sub_active_only.item_id))
            .exec(&tx)
            .await
            .unwrap();
        store::finish(tx, Ok(())).await.unwrap();
    }
    assert!(
        records::read_subscription_ext_in(
            &store.connection,
            SPACE,
            PROVIDER,
            &sub_active_only.item_id
        )
        .await
        .unwrap()
        .is_none(),
        "sub_active_only must have no runtime ext or last_run_proof"
    );

    // Hold `subscription_gate` while launching compaction so `evict_archived_unsuccessful`
    // enumerates page 1 (`keys[0..128]`, including `keys[2]`) FIRST and then waits on
    // `subscription_gate`. While holding the gate, commit `sub_newly_settled`'s uncheckpointed
    // retry state + `ext.last_run_proof = keys[2]` in one transaction, then release the gate.
    let gate = store.subscription_gate.lock().await;
    let task = tokio::spawn({
        let mgmt = management.clone();
        async move { mgmt.compact_subscriptions().await }
    });
    tokio::time::sleep(Duration::from_millis(50)).await;
    {
        let tx = store.begin().await.unwrap();
        ManagementStore::lock(&tx).await.unwrap();
        states::Entity::update_many()
            .col_expr(states::Column::CheckpointBytes, Expr::val(Vec::<u8>::new()))
            .col_expr(
                states::Column::RetryKeys,
                Expr::val(serde_json::to_vec(&vec!["hole-newly-settled"]).unwrap()),
            )
            .filter(states::Column::SubscriptionItemId.eq(&sub_newly_settled.item_id))
            .exec(&tx)
            .await
            .unwrap();
        let mut ext = SubscriptionRuntimeExt::empty(SPACE, PROVIDER, &sub_newly_settled.item_id);
        ext.last_run_proof = Some(LastRunExecutionProof {
            command_id: keys[2].command_id.clone(),
            account_id: None,
            credential_revision: None,
            remote_account_key: None,
            execution_node_id: store.node_id.clone(),
            ordinary: true,
            head_only: false,
            succeeded: false,
            all_expected_published_and_projected: false,
            checkpoint_settled: false,
        });
        records::upsert_subscription_ext_in(&tx, &ext)
            .await
            .unwrap();
        store::finish(tx, Ok(())).await.unwrap();
    }
    drop(gate);
    task.await.unwrap().unwrap();

    let after = jobs.quota_usage(JobBudget::default()).await.unwrap();
    assert!(
        after.archived_rows <= ARCHIVE_TARGET_ROWS,
        "archived_rows must drop to <= 4096, got {}",
        after.archived_rows
    );
    assert!(
        matches!(jobs.query(&keys[1]).await.unwrap(), JobRecord::Full(_)),
        "active_command_id without last_run_proof must remain protected"
    );
    assert_eq!(jobs.targets(&keys[1], "", 128).await.unwrap().len(), 24);
    assert!(
        matches!(jobs.query(&keys[2]).await.unwrap(), JobRecord::Full(_)),
        "candidate newly protected under subscription_gate must not be evicted"
    );
    assert_eq!(jobs.targets(&keys[2], "", 128).await.unwrap().len(), 24);
    for evicted_idx in [0usize, 3, 4] {
        assert!(
            matches!(
                jobs.query(&keys[evicted_idx]).await.unwrap(),
                JobRecord::CompactedUnsuccessful(_)
            ),
            "unprotected older archived job #{evicted_idx} must be compacted"
        );
    }

    // Clear the synthetic active_command_id pointing at a finished archived job before offline check.
    {
        let tx = store.begin().await.unwrap();
        ManagementStore::lock(&tx).await.unwrap();
        states::Entity::update_many()
            .col_expr(
                states::Column::ActiveCommandId,
                Expr::val(Option::<String>::None),
            )
            .filter(states::Column::SubscriptionItemId.eq(&sub_active_only.item_id))
            .exec(&tx)
            .await
            .unwrap();
        store::finish(tx, Ok(())).await.unwrap();
    }

    management.close().await.unwrap();
    weft_ingest::offline::check(platform.connection(), None)
        .await
        .unwrap();
    ManagementStore::check_offline(platform.connection())
        .await
        .unwrap();

    drop(management);
    drop(ingest);
    drop(store);
    Arc::try_unwrap(platform)
        .ok()
        .expect("sole platform reference")
        .close()
        .await
        .unwrap();
    owner.close().await.unwrap();
}

#[tokio::test]
async fn quota_recovery_capacity_deferral_returns_idle_without_self_notifying() {
    use super::scheduler::CompactionErrorAction;
    use futures::FutureExt as _;
    use weft_ingest::jobs::JobError;

    let ids = IdGen::new();
    let temp = tempfile::tempdir_in("/tmp").unwrap();
    let url = sqlite_url(&temp.path().join("capacity-deferral.sqlite"));
    let now_ms = 1_700_000_000_000i64;

    let owner = Owner::open(&url).await.unwrap();
    let platform = Arc::new(Store::open(&url).await.unwrap());
    let mut store = ManagementStore::open_with_job_budget(&platform, JobBudget::default())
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
    let logging = Arc::new(Logging::open(temp.path().join("logs"), "info").unwrap());
    let management = Management::new(
        store.clone(),
        platform.clone(),
        ingest.clone(),
        host,
        None,
        logging,
    );
    let library = Library::local(owner.clone(), SPACE);
    library.catalog().initialize().await.unwrap();

    // Direct classification of every capacity error shape must return `DeferCapacity`.
    for cap_err in [
        Error::Capacity,
        Error::Job(JobError::Capacity),
        Error::Ingest(weft_ingest::Error::Capacity),
        Error::Ingest(weft_ingest::Error::Job(JobError::Capacity)),
    ] {
        assert_eq!(
            management
                .handle_compaction_error("cmd-cap", cap_err, "compact_settled_unsuccessful")
                .unwrap(),
            CompactionErrorAction::DeferCapacity
        );
    }

    // Seed 135 settled_full jobs (> 1 batch) so a non-deferred pass would report more_work=true.
    let sub = create_subscription(&management, None, "creator/cap-defer", false, None).await;
    let jobs = ingest.jobs();
    for _ in 0..135usize {
        let cmd_id = ids.next_v7();
        let req = sub_submit_request(&store, &sub, &cmd_id);
        let key = req.key.clone();
        let tx = store.begin().await.unwrap();
        ManagementStore::lock(&tx).await.unwrap();
        binding::Entity::insert(sub_binding_row(&req, &sub.item_id))
            .exec_without_returning(&tx)
            .await
            .unwrap();
        runs::Entity::insert(sub_run_row(
            &cmd_id,
            &sub.item_id,
            &store.node_id,
            "failed",
            now_ms - 2_000,
            Some(now_ms - 1_000),
            false,
            None,
        ))
        .exec_without_returning(&tx)
        .await
        .unwrap();
        JobStore::submit_in_transaction(&tx, &req, store.job_budget())
            .await
            .unwrap();
        JobStore::retain_details_in_transaction(&tx, &key)
            .await
            .unwrap();
        store::finish(tx, Ok(())).await.unwrap();

        let claim = jobs
            .claim(&key, &store.node_id, "test-worker", 60_000)
            .await
            .unwrap();
        jobs.fail(
            &claim,
            provider_failure("provider Connect code: Unavailable"),
        )
        .await
        .unwrap();
        let tx = store.begin().await.unwrap();
        let update = Query::update()
            .table(Alias::new("weft_ingest_job"))
            .value(Alias::new("details"), JobDetailsState::SettledFull.as_str())
            .and_where(Expr::col(Alias::new("namespace")).eq("trove"))
            .and_where(Expr::col(Alias::new("command_id")).eq(key.command_id.as_str()))
            .to_owned();
        tx.execute(&update).await.unwrap();
        store::finish(tx, Ok(())).await.unwrap();
    }

    // Inject ingest capacity saturation during compaction.
    *store.compaction_test_hook.lock().unwrap() = Some(Box::new(|_| {
        Some(Error::Ingest(weft_ingest::Error::Capacity))
    }));
    let _ = store.schedule_changed.notified().now_or_never();
    let more_work = management.compact_subscriptions_pass().await.unwrap();
    assert!(
        !more_work,
        "capacity deferral must return more_work = false"
    );
    management.compact_subscriptions().await.unwrap();
    assert!(
        store.schedule_changed.notified().now_or_never().is_none(),
        "capacity deferral must not self-notify schedule_changed into a spin loop"
    );
    assert_eq!(
        jobs.quota_usage(store.job_budget()).await.unwrap().accepted,
        135
    );

    // Clear capacity saturation -> normal bounded batch compaction resumes and re-notifies for remainder.
    *store.compaction_test_hook.lock().unwrap() = None;
    management.compact_subscriptions().await.unwrap();
    assert_eq!(
        jobs.quota_usage(store.job_budget()).await.unwrap().accepted,
        135 - 128
    );
    assert!(
        store.schedule_changed.notified().now_or_never().is_some(),
        "productive bounded batch with remaining work must notify schedule_changed"
    );
    management.compact_subscriptions().await.unwrap();
    assert_eq!(
        jobs.quota_usage(store.job_budget()).await.unwrap().accepted,
        0
    );

    management.close().await.unwrap();
    drop(management);
    drop(ingest);
    drop(store);
    Arc::try_unwrap(platform)
        .ok()
        .expect("sole platform reference")
        .close()
        .await
        .unwrap();
    owner.close().await.unwrap();
}

#[tokio::test]
async fn quota_recovery_retains_infra_and_fenced_cleanup_faults_across_shutdown() {
    use super::scheduler::CompactionErrorAction;

    // Case 1: An infrastructure / result-index failure occurring right as `is_epoch_stopped()`
    // turns true MUST still be retained for `close_for_shutdown()` rather than silently dropped.
    {
        let ids = IdGen::new();
        let temp = tempfile::tempdir_in("/tmp").unwrap();
        let url = sqlite_url(&temp.path().join("shutdown-fault.sqlite"));
        let now_ms = 1_700_000_000_000i64;

        let owner = Owner::open(&url).await.unwrap();
        let platform = Arc::new(Store::open(&url).await.unwrap());
        let mut store = ManagementStore::open_with_job_budget(&platform, JobBudget::default())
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
        let logging = Arc::new(Logging::open(temp.path().join("logs"), "info").unwrap());
        let management = Arc::new(Management::new(
            store.clone(),
            platform.clone(),
            ingest.clone(),
            host,
            None,
            logging,
        ));
        let library = Library::local(owner.clone(), SPACE);
        library.catalog().initialize().await.unwrap();

        let sub =
            create_subscription(&management, None, "creator/shutdown-fault", false, None).await;
        let cmd_id = ids.next_v7();
        let req = sub_submit_request(&store, &sub, &cmd_id);
        let key = req.key.clone();
        {
            let tx = store.begin().await.unwrap();
            ManagementStore::lock(&tx).await.unwrap();
            binding::Entity::insert(sub_binding_row(&req, &sub.item_id))
                .exec_without_returning(&tx)
                .await
                .unwrap();
            runs::Entity::insert(sub_run_row(
                &cmd_id,
                &sub.item_id,
                &store.node_id,
                "completed",
                now_ms - 2_000,
                Some(now_ms - 1_000),
                true,
                None,
            ))
            .exec_without_returning(&tx)
            .await
            .unwrap();
            JobStore::submit_in_transaction(&tx, &req, store.job_budget())
                .await
                .unwrap();
            store::finish(tx, Ok(())).await.unwrap();
        }
        complete_empty_directory_job(&platform, ingest.jobs(), &store.node_id, &key).await;

        // Simulate the exact shutdown race: `compact_job_with_results` fails with an infra DB
        // error right as the owner epoch transitions to demoted (`is_epoch_stopped() == true`).
        let mgmt_for_hook = Arc::downgrade(&management);
        *store.compaction_test_hook.lock().unwrap() = Some(Box::new(move |_| {
            if let Some(m) = mgmt_for_hook.upgrade() {
                let _ = m.owner_gate.transition_to_demoted();
            }
            Some(Error::Database(
                sea_orm::DbErr::Custom("simulated result-index write failure".into()).into(),
            ))
        }));

        let more_work = management.compact_subscriptions_pass().await.unwrap();
        assert!(!more_work);
        assert!(management.is_epoch_stopped());

        let shutdown_err = management
            .close_for_shutdown()
            .await
            .expect_err("infrastructure failure during shutdown race must be retained");
        assert!(
            matches!(shutdown_err.cause, Error::Database(_)),
            "expected retained Database fault, got {:?}",
            shutdown_err.cause
        );

        drop(management);
        drop(ingest);
        drop(store);
        Arc::try_unwrap(platform)
            .ok()
            .expect("sole platform reference")
            .close()
            .await
            .unwrap();
        owner.close().await.unwrap();
    }

    // Case 2: A `Cleanup` failure accompanied by a writer fence MUST preserve the cleanup fault
    // for `close_for_shutdown()` while still propagating `Err(Error::Fenced)`.
    {
        let temp = tempfile::tempdir_in("/tmp").unwrap();
        let url = sqlite_url(&temp.path().join("fenced-cleanup.sqlite"));
        let owner = Owner::open(&url).await.unwrap();
        let platform = Arc::new(Store::open(&url).await.unwrap());
        let mut store = ManagementStore::open_with_job_budget(&platform, JobBudget::default())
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
        let logging = Arc::new(Logging::open(temp.path().join("logs"), "info").unwrap());
        let management = Management::new(
            store.clone(),
            platform.clone(),
            ingest.clone(),
            host,
            None,
            logging,
        );

        let fenced_cleanup = Error::Cleanup {
            cause: Arc::new(Error::Fenced),
            cleanup: Arc::new(Error::Database(
                sea_orm::DbErr::Custom("rollback failure accompanying fence".into()).into(),
            )),
        };
        let res = management.handle_compaction_error(
            "cmd-fenced-cleanup",
            fenced_cleanup,
            "compact_settled_unsuccessful",
        );
        assert!(
            matches!(res, Err(Error::Fenced)),
            "fenced cleanup must still propagate Error::Fenced, got {res:?}"
        );
        let shutdown_err = management
            .close_for_shutdown()
            .await
            .expect_err("cleanup fault accompanying fence must be retained");
        assert!(
            matches!(shutdown_err.cause, Error::Cleanup { .. }),
            "expected retained Cleanup fault, got {:?}",
            shutdown_err.cause
        );

        drop(management);
        drop(ingest);
        drop(store);
        Arc::try_unwrap(platform)
            .ok()
            .expect("sole platform reference")
            .close()
            .await
            .unwrap();
        owner.close().await.unwrap();
    }

    // Case 3: Pure fence (no non-fenced cleanup fault) must propagate `Error::Fenced`
    // without polluting shutdown faults; direct infra error when already stopped is retained.
    {
        let temp = tempfile::tempdir_in("/tmp").unwrap();
        let url = sqlite_url(&temp.path().join("pure-fence.sqlite"));
        let owner = Owner::open(&url).await.unwrap();
        let platform = Arc::new(Store::open(&url).await.unwrap());
        let mut store = ManagementStore::open_with_job_budget(&platform, JobBudget::default())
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
        let logging = Arc::new(Logging::open(temp.path().join("logs"), "info").unwrap());
        let management = Management::new(
            store.clone(),
            platform.clone(),
            ingest.clone(),
            host,
            None,
            logging,
        );

        assert!(matches!(
            management.handle_compaction_error("cmd-fence", Error::Fenced, "compact"),
            Err(Error::Fenced)
        ));
        assert_eq!(
            management
                .handle_compaction_error("cmd-closed", Error::Closed, "compact")
                .unwrap(),
            CompactionErrorAction::StopEpoch
        );
        management.close_for_shutdown().await.unwrap();

        drop(management);
        drop(ingest);
        drop(store);
        Arc::try_unwrap(platform)
            .ok()
            .expect("sole platform reference")
            .close()
            .await
            .unwrap();
        owner.close().await.unwrap();
    }
}

#[tokio::test]
async fn quota_recovery_completed_compaction_paginates_past_ineligible_rows_without_starving() {
    use futures::FutureExt as _;

    let ids = IdGen::new();
    let temp = tempfile::tempdir_in("/tmp").unwrap();
    let url = sqlite_url(&temp.path().join("completed-pagination.sqlite"));
    let now_ms = 1_700_000_000_000i64;

    let owner = Owner::open(&url).await.unwrap();
    let platform = Arc::new(Store::open(&url).await.unwrap());
    let mut store = ManagementStore::open_with_job_budget(&platform, JobBudget::default())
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
    let logging = Arc::new(Logging::open(temp.path().join("logs"), "info").unwrap());
    let management = Management::new(
        store.clone(),
        platform.clone(),
        ingest.clone(),
        host,
        None,
        logging,
    );
    let library = Library::local(owner.clone(), SPACE);
    library.catalog().initialize().await.unwrap();

    let sub = create_subscription(&management, None, "creator/completed-queue", false, None).await;
    let jobs = ingest.jobs();

    // Seed 135 (> 128) ineligible `compact_pending = true` rows ahead of 1 eligible completed row.
    // The 135 rows point to `Full` failed jobs so `index_job_results` rejects them with `Error::Conflict`.
    let mut ineligible_ids = Vec::with_capacity(135);
    for _ in 0..135usize {
        let cmd_id = ids.next_v7();
        let req = sub_submit_request(&store, &sub, &cmd_id);
        let key = req.key.clone();
        let tx = store.begin().await.unwrap();
        ManagementStore::lock(&tx).await.unwrap();
        binding::Entity::insert(sub_binding_row(&req, &sub.item_id))
            .exec_without_returning(&tx)
            .await
            .unwrap();
        runs::Entity::insert(sub_run_row(
            &cmd_id,
            &sub.item_id,
            &store.node_id,
            "completed",
            now_ms - 2_000,
            Some(now_ms - 1_000),
            true,
            None,
        ))
        .exec_without_returning(&tx)
        .await
        .unwrap();
        JobStore::submit_in_transaction(&tx, &req, store.job_budget())
            .await
            .unwrap();
        store::finish(tx, Ok(())).await.unwrap();

        let claim = jobs
            .claim(&key, &store.node_id, "test-worker", 60_000)
            .await
            .unwrap();
        jobs.fail(
            &claim,
            provider_failure("provider Connect code: Unavailable"),
        )
        .await
        .unwrap();
        ineligible_ids.push(cmd_id);
    }

    // Seed 1 eligible completed subscription run beyond the first 128-row page (position 136).
    let eligible_cmd_id = ids.next_v7();
    let eligible_req = sub_submit_request(&store, &sub, &eligible_cmd_id);
    let eligible_key = eligible_req.key.clone();
    {
        let tx = store.begin().await.unwrap();
        ManagementStore::lock(&tx).await.unwrap();
        binding::Entity::insert(sub_binding_row(&eligible_req, &sub.item_id))
            .exec_without_returning(&tx)
            .await
            .unwrap();
        runs::Entity::insert(sub_run_row(
            &eligible_cmd_id,
            &sub.item_id,
            &store.node_id,
            "completed",
            now_ms - 2_000,
            Some(now_ms - 1_000),
            true,
            None,
        ))
        .exec_without_returning(&tx)
        .await
        .unwrap();
        JobStore::submit_in_transaction(&tx, &eligible_req, store.job_budget())
            .await
            .unwrap();
        store::finish(tx, Ok(())).await.unwrap();
    }
    complete_empty_directory_job(&platform, jobs, &store.node_id, &eligible_key).await;

    // A single pass must paginate past all 135 ineligible rows, compact the eligible row at
    // position 136, clear its `compact_pending` flag, and NOT spin-notify `schedule_changed`.
    let _ = store.schedule_changed.notified().now_or_never();
    management.compact_subscriptions().await.unwrap();
    assert!(
        store.schedule_changed.notified().now_or_never().is_none(),
        "exhausting completed queue after compacting the sole eligible row must not spin-notify"
    );
    assert!(
        matches!(
            jobs.query(&eligible_key).await.unwrap(),
            JobRecord::Compacted(_)
        ),
        "eligible completed row beyond page 1 must not be starved by >128 ineligible rows"
    );
    let eligible_run = runs::Entity::find_by_id(&eligible_cmd_id)
        .one(&store.connection)
        .await
        .unwrap()
        .unwrap();
    assert!(!eligible_run.compact_pending);

    // Every ineligible row remains pending and untouched.
    for cmd_id in &ineligible_ids {
        let run = runs::Entity::find_by_id(cmd_id)
            .one(&store.connection)
            .await
            .unwrap()
            .unwrap();
        assert!(run.compact_pending);
    }

    // A second pass with ONLY the 135 ineligible rows remaining must skip all of them
    // with zero spin-notification and zero retained shutdown faults.
    management.compact_subscriptions().await.unwrap();
    assert!(
        store.schedule_changed.notified().now_or_never().is_none(),
        "only-ineligible pending completed rows must not spin-notify schedule_changed"
    );

    management.close().await.unwrap();
    weft_ingest::offline::check(platform.connection(), None)
        .await
        .unwrap();

    drop(management);
    drop(ingest);
    drop(store);
    Arc::try_unwrap(platform)
        .ok()
        .expect("sole platform reference")
        .close()
        .await
        .unwrap();
    owner.close().await.unwrap();
}

#[tokio::test]
async fn quota_recovery_resumes_interrupted_compactions_and_aborts_on_fenced_epoch() {
    let ids = IdGen::new();
    let temp = tempfile::tempdir_in("/tmp").unwrap();
    let url = sqlite_url(&temp.path().join("crash-and-fence.sqlite"));
    let now_ms = 1_700_000_000_000i64;

    let owner_a = Owner::open(&url).await.unwrap();
    let platform_a = Arc::new(Store::open(&url).await.unwrap());
    let mut store_a =
        ManagementStore::open_with_job_budget(&platform_a, JobBudget::new(128).unwrap())
            .await
            .unwrap();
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
    let mgmt_a = Management::new(
        store_a.clone(),
        platform_a.clone(),
        ingest_a.clone(),
        host_a.clone(),
        None,
        logging_a,
    );
    let library_a = Library::local(owner_a.clone(), SPACE);
    library_a.catalog().initialize().await.unwrap();

    // Promote host-a to epoch 2 so setup runs under a real active epoch.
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

    let sub = create_subscription(&mgmt_a, None, "creator/crash", false, None).await;
    let source_id = create_source(&store_a, "source/crash-completed").await;
    let jobs_a = ingest_a.jobs();

    // 1) Create an archived_unsuccessful job (1 + 4 targets = 5 archived rows) and simulate crash
    //    mid-compaction (`details = "compacting_archived"`, `request = NULL`).
    let (compacting_archived_key, archived) = create_settled_sub_job_with_targets(
        &platform_a,
        &store_a,
        jobs_a,
        &sub,
        &ids.next_v7(),
        4,
        now_ms,
    )
    .await;
    assert!(archived);

    // 2) Create a settled_full job (fill archive first or create via direct settled_full?
    //    Create a second failed job, force its details to `compacting_settled_full` while
    //    keeping `accepted` charged — matching the exact SQL transition of `compact_unsuccessful`!).
    let compacting_settled_cmd = ids.next_v7();
    let settled_req = sub_submit_request(&store_a, &sub, &compacting_settled_cmd);
    let compacting_settled_key = settled_req.key.clone();
    {
        let tx = store_a.begin().await.unwrap();
        ManagementStore::lock(&tx).await.unwrap();
        binding::Entity::insert(sub_binding_row(&settled_req, &sub.item_id))
            .exec_without_returning(&tx)
            .await
            .unwrap();
        runs::Entity::insert(sub_run_row(
            &compacting_settled_cmd,
            &sub.item_id,
            &store_a.node_id,
            "failed",
            now_ms - 2_000,
            Some(now_ms - 1_000),
            false,
            None,
        ))
        .exec_without_returning(&tx)
        .await
        .unwrap();
        JobStore::submit_in_transaction(&tx, &settled_req, store_a.job_budget())
            .await
            .unwrap();
        JobStore::retain_details_in_transaction(&tx, &compacting_settled_key)
            .await
            .unwrap();
        store::finish(tx, Ok(())).await.unwrap();
    }
    let claim = jobs_a
        .claim(
            &compacting_settled_key,
            &store_a.node_id,
            "test-worker",
            60_000,
        )
        .await
        .unwrap();
    let root = SourceTarget {
        id: format!("root-{compacting_settled_cmd}"),
        name: "root".into(),
        directory: true,
        size: None,
        version: "v1".into(),
        public_metadata: Vec::new(),
    };
    let root_target = jobs_a.record_root(&claim, root).await.unwrap();
    jobs_a
        .pin_publication(&claim, &root_target.key)
        .await
        .unwrap();
    jobs_a
        .prepare(&claim, &root_target.key, None)
        .await
        .unwrap();
    publish_job_target(&platform_a, &claim, &root_target.key)
        .await
        .unwrap();
    jobs_a
        .fail(
            &claim,
            provider_failure("provider Connect code: Unavailable"),
        )
        .await
        .unwrap();

    // 3) Create a completed job and simulate crash mid-compaction (`details = "compacting"`).
    let (completed_binding, _) = store_a
        .bind_job(Submit {
            command_id: ids.next_v7(),
            source_id,
            artifact: "v1".into(),
            max_file_bytes: 1024 * 1024,
            start: Some(false),
            ..Default::default()
        })
        .await
        .unwrap();
    let compacting_completed_key = completed_binding.request.key.clone();
    complete_empty_directory_job(
        &platform_a,
        jobs_a,
        &store_a.node_id,
        &compacting_completed_key,
    )
    .await;

    // Transition all 3 rows into their exact crash-interrupted `compacting*` SQL states
    // (`request = NULL`, targets still present, quota still charged).
    {
        let tx = store_a.begin().await.unwrap();
        for (cmd_id, details) in [
            (
                &compacting_archived_key.command_id,
                JobDetailsState::CompactingArchived.as_str(),
            ),
            (
                &compacting_settled_key.command_id,
                JobDetailsState::CompactingSettledFull.as_str(),
            ),
            (
                &compacting_completed_key.command_id,
                JobDetailsState::Compacting.as_str(),
            ),
        ] {
            let update = Query::update()
                .table(Alias::new("weft_ingest_job"))
                .value(Alias::new("details"), details)
                .value(Alias::new("request"), Option::<Vec<u8>>::None)
                .and_where(Expr::col(Alias::new("namespace")).eq("trove"))
                .and_where(Expr::col(Alias::new("command_id")).eq(cmd_id.as_str()))
                .to_owned();
            tx.execute(&update).await.unwrap();
        }
        store::finish(tx, Ok(())).await.unwrap();
    }

    let before_usage = jobs_a.quota_usage(store_a.job_budget()).await.unwrap();
    assert_eq!(before_usage.accepted, 2); // compacting_settled_full + compacting completed
    assert_eq!(before_usage.archived_rows, 5); // compacting_archived (1 + 4 targets)

    // Verify recovery-mode offline check accepts all 3 interrupted rows cleanly.
    weft_ingest::offline::check(platform_a.connection(), Some(&store_a.node_id))
        .await
        .unwrap();

    // Fence host-a by promoting host-b to epoch 3!
    let platform_b = Arc::new(Store::open(&url).await.unwrap());
    let epoch_b = platform_b
        .promote_writer_epoch(Some(epoch_a), "host-b")
        .await
        .unwrap();
    assert_eq!(epoch_b, 3);

    // Stale host-a MUST abort immediately with Error::Fenced and zero DB mutation!
    let fenced_err = mgmt_a.compact_subscriptions().await;
    assert!(
        matches!(fenced_err, Err(Error::Fenced)),
        "fenced compact_subscriptions must return Err(Error::Fenced), got {fenced_err:?}"
    );
    let after_fenced = jobs_a.quota_usage(store_a.job_budget()).await.unwrap();
    assert_eq!(after_fenced, before_usage);
    assert!(matches!(
        jobs_a.query(&compacting_archived_key).await.unwrap(),
        JobRecord::CompactingUnsuccessful(_)
    ));
    assert!(matches!(
        jobs_a.query(&compacting_settled_key).await.unwrap(),
        JobRecord::CompactingUnsuccessful(_)
    ));
    assert!(matches!(
        jobs_a.query(&compacting_completed_key).await.unwrap(),
        JobRecord::Compacting(_)
    ));
    weft_ingest::offline::check(platform_b.connection(), Some(&store_a.node_id))
        .await
        .unwrap();

    // Close stale host-a cleanly.
    mgmt_a.close().await.unwrap();
    drop(mgmt_a);
    drop(ingest_a);
    drop(store_a);
    Arc::try_unwrap(platform_a)
        .ok()
        .expect("sole platform_a reference")
        .close()
        .await
        .unwrap();
    owner_a.close().await.unwrap();

    // Reopen as active owner host-b (epoch 3) and run `compact_subscriptions()`.
    let owner_b = Owner::open(&url).await.unwrap();
    sync_owner_fence(
        &owner_b,
        WriterFence::Active {
            epoch: epoch_b,
            holder_id: "host-b".into(),
        },
    )
    .await;
    let mut store_b =
        ManagementStore::open_with_job_budget(&platform_b, JobBudget::new(128).unwrap())
            .await
            .unwrap();
    store_b.attach_owner(&owner_b);
    let host_b = Arc::new(Host::new());
    let ingest_b = Arc::new(
        IngestRuntime::open(
            platform_b.clone(),
            files_a.clone(),
            temp.path().join("staging-b"),
            ingest_config(&host_b),
        )
        .await
        .unwrap(),
    );
    let logging_b = Arc::new(Logging::open(temp.path().join("logs-b"), "info").unwrap());
    let mgmt_b = Management::new(
        store_b.clone(),
        platform_b.clone(),
        ingest_b.clone(),
        host_b,
        None,
        logging_b,
    );

    mgmt_b.compact_subscriptions().await.unwrap();

    let jobs_b = ingest_b.jobs();
    let resumed_usage = jobs_b.quota_usage(store_b.job_budget()).await.unwrap();
    assert_eq!(resumed_usage.accepted, 0);
    assert_eq!(resumed_usage.archived_rows, 0);
    assert!(matches!(
        jobs_b.query(&compacting_archived_key).await.unwrap(),
        JobRecord::CompactedUnsuccessful(_)
    ));
    assert!(matches!(
        jobs_b.query(&compacting_settled_key).await.unwrap(),
        JobRecord::CompactedUnsuccessful(_)
    ));
    assert!(matches!(
        jobs_b.query(&compacting_completed_key).await.unwrap(),
        JobRecord::Compacted(_)
    ));

    mgmt_b.close().await.unwrap();
    // Strict non-recovery offline checks pass 100%!
    weft_ingest::offline::check(platform_b.connection(), None)
        .await
        .unwrap();
    ManagementStore::check_offline(platform_b.connection())
        .await
        .unwrap();

    drop(mgmt_b);
    drop(ingest_b);
    drop(store_b);
    Arc::try_unwrap(platform_b)
        .ok()
        .expect("sole platform_b reference")
        .close()
        .await
        .unwrap();
    owner_b.close().await.unwrap();
}

#[tokio::test]
async fn quota_recovery_skips_ineligible_conflict_jobs_and_advances_cursor() {
    let ids = IdGen::new();
    let temp = tempfile::tempdir_in("/tmp").unwrap();
    let url = sqlite_url(&temp.path().join("conflict-skip.sqlite"));
    let now_ms = 1_700_000_000_000i64;

    let owner = Owner::open(&url).await.unwrap();
    let platform = Arc::new(Store::open(&url).await.unwrap());
    let mut store = ManagementStore::open_with_job_budget(&platform, JobBudget::default())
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
    let logging = Arc::new(Logging::open(temp.path().join("logs"), "info").unwrap());
    let management = Management::new(
        store.clone(),
        platform.clone(),
        ingest.clone(),
        host,
        None,
        logging,
    );
    let library = Library::local(owner.clone(), SPACE);
    library.catalog().initialize().await.unwrap();

    let sub = create_subscription(&management, None, "creator/conflict-skip", false, None).await;
    let jobs = ingest.jobs();

    // Create 153 `settled_full` jobs where indices 0, 1, and 128 are ineligible (they have an
    // unprojected published target so `compact_unsuccessful` rejects them with `JobError::Conflict`),
    // and the other 150 jobs are eligible and span across the 128-row page boundary.
    let ineligible_indices = BTreeSet::from([0usize, 1, 128]);
    let mut ineligible_entries: Vec<(JobKey, String)> = Vec::new();
    let mut eligible_keys: Vec<JobKey> = Vec::new();

    for idx in 0..153usize {
        let cmd_id = ids.next_v7();
        let req = sub_submit_request(&store, &sub, &cmd_id);
        let key = req.key.clone();
        {
            let tx = store.begin().await.unwrap();
            ManagementStore::lock(&tx).await.unwrap();
            binding::Entity::insert(sub_binding_row(&req, &sub.item_id))
                .exec_without_returning(&tx)
                .await
                .unwrap();
            runs::Entity::insert(sub_run_row(
                &cmd_id,
                &sub.item_id,
                &store.node_id,
                "failed",
                now_ms - 2_000,
                Some(now_ms - 1_000),
                false,
                None,
            ))
            .exec_without_returning(&tx)
            .await
            .unwrap();
            JobStore::submit_in_transaction(&tx, &req, store.job_budget())
                .await
                .unwrap();
            JobStore::retain_details_in_transaction(&tx, &key)
                .await
                .unwrap();
            store::finish(tx, Ok(())).await.unwrap();
        }
        let claim = jobs
            .claim(&key, &store.node_id, "test-worker", 60_000)
            .await
            .unwrap();
        if ineligible_indices.contains(&idx) {
            let root = SourceTarget {
                id: format!("ineligible-root-{cmd_id}"),
                name: "root".into(),
                directory: true,
                size: None,
                version: "v1".into(),
                public_metadata: Vec::new(),
            };
            let root_target = jobs.record_root(&claim, root).await.unwrap();
            jobs.pin_publication(&claim, &root_target.key)
                .await
                .unwrap();
            jobs.prepare(&claim, &root_target.key, None).await.unwrap();
            publish_job_target(&platform, &claim, &root_target.key)
                .await
                .unwrap();
            let child = SourceTarget {
                id: format!("ineligible-file-{cmd_id}"),
                name: format!("ineligible-{idx}.bin"),
                directory: false,
                size: Some(8),
                version: "v1".into(),
                public_metadata: Vec::new(),
            };
            let page = jobs
                .record_page(
                    &claim,
                    &root_target.key,
                    &[],
                    DiscoveryPage {
                        targets: &[child],
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
            let target = &page[0];
            jobs.pin_publication(&claim, &target.key).await.unwrap();
            let temp_file = temp.path().join(format!("ineligible-{idx}.bin"));
            std::fs::write(&temp_file, b"12345678").unwrap();
            let manifest = files.import_file(&temp_file).await.unwrap();
            let item_file = ItemFile {
                hash: manifest.hash.clone(),
                size: manifest.size,
                media_type: "application/octet-stream".into(),
            };
            let stage = format!("{}.part", Uuid::now_v7());
            jobs.start_staging(&claim, &target.key, &stage)
                .await
                .unwrap();
            jobs.progress(&claim, &target.key, &stage, item_file.size)
                .await
                .unwrap();
            jobs.prepare(&claim, &target.key, Some(item_file.clone()))
                .await
                .unwrap();
            jobs.sealed(&claim, &target.key, &item_file.hash, item_file.size)
                .await
                .unwrap();
            publish_job_target(&platform, &claim, &target.key)
                .await
                .unwrap();
            jobs.fail(
                &claim,
                provider_failure("provider Connect code: Unavailable"),
            )
            .await
            .unwrap();
            ineligible_entries.push((key.clone(), target.key.clone()));
        } else {
            jobs.fail(
                &claim,
                provider_failure("provider Connect code: Unavailable"),
            )
            .await
            .unwrap();
            eligible_keys.push(key.clone());
        }
        let tx = store.begin().await.unwrap();
        let update = Query::update()
            .table(Alias::new("weft_ingest_job"))
            .value(Alias::new("details"), JobDetailsState::SettledFull.as_str())
            .and_where(Expr::col(Alias::new("namespace")).eq("trove"))
            .and_where(Expr::col(Alias::new("command_id")).eq(key.command_id.as_str()))
            .to_owned();
        tx.execute(&update).await.unwrap();
        store::finish(tx, Ok(())).await.unwrap();
    }

    assert_eq!(
        jobs.quota_usage(store.job_budget()).await.unwrap().accepted,
        153
    );
    // Confirm the ineligible job explicitly triggers `JobError::Conflict` in `compact_unsuccessful`.
    assert!(matches!(
        ingest.compact_unsuccessful(&ineligible_entries[0].0).await,
        Err(weft_ingest::Error::Job(
            weft_ingest::jobs::JobError::Conflict
        ))
    ));

    // Pass 1 of `compact_subscriptions` must skip indices 0 and 1, compact 128 eligible jobs
    // (advancing past the 128-row page boundary and skipping index 128 as well!), and notify
    // `schedule_changed` because 22 eligible jobs still remain.
    let _ = store.schedule_changed.notified().now_or_never();
    management.compact_subscriptions().await.unwrap();
    assert_eq!(
        jobs.quota_usage(store.job_budget()).await.unwrap().accepted,
        153 - 128
    );
    assert!(
        store.schedule_changed.notified().now_or_never().is_some(),
        "remaining eligible settled_full jobs must re-notify schedule_changed"
    );

    // Pass 2 drains the remaining 22 eligible jobs while still skipping all 3 ineligible jobs.
    management.compact_subscriptions().await.unwrap();
    assert_eq!(
        jobs.quota_usage(store.job_budget()).await.unwrap().accepted,
        3
    );
    assert!(
        store.schedule_changed.notified().now_or_never().is_none(),
        "exhausting settled_full with only ineligible Conflict rows must not spin-notify"
    );
    for key in &eligible_keys {
        assert!(
            matches!(
                jobs.query(key).await.unwrap(),
                JobRecord::CompactedUnsuccessful(_)
            ),
            "every subsequent eligible settled_full job must be compacted"
        );
    }
    for (key, _) in &ineligible_entries {
        assert!(
            matches!(jobs.query(key).await.unwrap(), JobRecord::Full(_)),
            "ineligible Conflict job must remain untouched"
        );
    }

    // A subsequent tick when ONLY the 3 ineligible jobs remain must cleanly skip all 3 with
    // zero spin-notification and zero retained faults.
    management.compact_subscriptions().await.unwrap();
    assert_eq!(
        jobs.quota_usage(store.job_budget()).await.unwrap().accepted,
        3
    );
    assert!(store.schedule_changed.notified().now_or_never().is_none());

    // Once the 3 jobs become eligible (targets marked projected), compaction finishes them cleanly.
    for (key, target_key) in &ineligible_entries {
        jobs.mark_projected(key, target_key).await.unwrap();
    }
    management.compact_subscriptions().await.unwrap();
    assert_eq!(
        jobs.quota_usage(store.job_budget()).await.unwrap().accepted,
        0
    );

    // Zero retained shutdown faults!
    management.close().await.unwrap();
    weft_ingest::offline::check(platform.connection(), None)
        .await
        .unwrap();
    ManagementStore::check_offline(platform.connection())
        .await
        .unwrap();

    drop(management);
    drop(ingest);
    drop(store);
    Arc::try_unwrap(platform)
        .ok()
        .expect("sole platform reference")
        .close()
        .await
        .unwrap();
    owner.close().await.unwrap();
}
