//! Deterministic W3-A contracts (§3.1 Wave 3A, §3.4 T-2h Auto-Import & Auto-Cancel, §5.5 V-W3A).
//!
//! Uses virtual clocks (`#[tokio::test(start_paused = true)]`), real SQLite persistence,
//! real `weft-ingest` + Catalog projection, and an observable in-process `Plugin + Integration`
//! double — ZERO real `sleep`, ZERO private site names, UUIDv7 only.

use crate::{
    AutoCancelState, InventoryAssociationOwnership, InventoryAutoCancelReservation, Management,
    ManagementStore,
    account_inventory::{
        self as inventory, Action, AutoCancelPolicy, Command, PublicationRule, ReconciliationMode,
        Reply, ScheduledPull,
        auto_cancel::{AUTO_CANCEL_LEAD_MS, AUTO_CANCEL_TIMEOUT_MARGIN_MS},
    },
    api::*,
};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicI64, Ordering},
    },
    time::Duration,
};
use tokio::{
    net::UnixListener,
    sync::{Mutex, Notify},
};
use tokio_util::sync::CancellationToken;
use trove_browser_contract::rules::Declaration;
use trove_core::library::{
    Library,
    catalog::{
        ExternalId, SubscriptionConfig, SubscriptionDraft, SubscriptionFilters,
        SubscriptionInitialWindow, SubscriptionInitialWindowKind, SubscriptionKind,
        SubscriptionRoute,
    },
    views::{
        ProviderDiagnosticRule, ProviderManifestMetadata, ProviderSubscriptionCapabilities,
        SubscriptionTargetCapabilities,
    },
};
use trove_integration_sdk::{Integration, protocol as p};
use uuid::Uuid;
use weft_core::{files::FileStore, managed_files::ManagedFiles, service::Owner};
use weft_host_logging::Logging;
use weft_ingest::{Config as IngestConfig, IngestRuntime};
use weft_plugin_host::{Endpoint, Host, Registration};
use weft_plugin_sdk::{
    ActionRequest, ActionResponse, Call, ConnectError, DiscoverRequest, DiscoveryFrame,
    DiscoveryStream, Manifest, PROTOCOL_VERSION, Plugin, PluginStream, ReadFrame, ReadRequest,
    Server as PluginServer, Target, TargetCheckpoint, incremental_discovery,
};
use weft_route::RouteRuntime;
use weft_storage::Store;

const SPACE: &str = "w3a-contract";
const PROVIDER: &str = "fixture.w3a";
const ARTIFACT: &str = "fixture-w3a-v1";
const WHOAMI_PRIVATE_ERROR: &str = "synthetic private identity detail";
const WHOAMI_DIAGNOSTIC: &str = "plugin.rpc/invalid_argument/fixture.identity";
const DENIED_DIAGNOSTIC: &str = "plugin.rpc/permission_denied/fixture.access";
const LEGACY_PROVIDER: &str = "fixture.w3a-legacy";
const LEGACY_ARTIFACT: &str = "fixture-w3a-legacy-v1";
const COLLECTION_MEMBERSHIPS: &str = "memberships";
const COLLECTION_FOLLOWING: &str = "following";
const ORIGIN: &str = "https://w3a-fixture.example";

fn id() -> String {
    Uuid::now_v7().to_string()
}

fn direct_route() -> RouteChoice {
    RouteChoice {
        selection: Some(route_choice::Selection::Direct(true)),
        ..Default::default()
    }
}

fn fmt(name: &str) -> p::Format {
    p::Format {
        name: name.into(),
        version: 1,
    }
}

fn typed_ref(format_name: &str, key: &str) -> p::TypedRef {
    p::TypedRef {
        format: fmt(format_name),
        key: key.into(),
    }
}

fn membership_key(target: &str, plan: &str) -> p::MembershipKey {
    p::MembershipKey {
        target: typed_ref("creator", target),
        plan: typed_ref("plan", plan),
    }
}

fn active_membership(
    target: &str,
    plan: &str,
    label: &str,
    renews_at_ms: Option<i64>,
    expires_at_ms: Option<i64>,
    expires_at_is_charge_time: bool,
) -> p::Membership {
    p::Membership {
        key: membership_key(target, plan),
        label: label.into(),
        target_display_name: Some(format!("Creator {target}")),
        target_handle: Some(target.replace('/', "_")),
        paid: Some(true),
        renews: Some(true),
        renews_at_ms,
        expires_at_ms,
        expires_at_is_charge_time,
        state: p::MembershipState::Active,
    }
}

fn make_terms(
    membership: p::Membership,
    effect: p::CancellationEffect,
    reasons: Vec<p::CancellationReason>,
    price_tag: &str,
) -> p::CancellationTerms {
    let provider_revision = p::digest(&(&membership, effect, &reasons, price_tag)).unwrap();
    p::CancellationTerms {
        membership,
        effect,
        reasons,
        provider_revision,
    }
}

fn reason(id: &str, label: &str) -> p::CancellationReason {
    p::CancellationReason {
        id: id.into(),
        label: label.into(),
    }
}

fn base_time_ms() -> i64 {
    // 2026-12-10T00:00:00Z
    1_796_860_800_000
}

#[derive(Clone)]
struct VirtualClock {
    now_ms: Arc<AtomicI64>,
    tokio_resumed: Arc<AtomicBool>,
}

impl VirtualClock {
    fn new(start_ms: i64) -> Self {
        Self {
            now_ms: Arc::new(AtomicI64::new(start_ms)),
            tokio_resumed: Arc::new(AtomicBool::new(false)),
        }
    }

    /// `sqlx-sqlite` runs queries on OS worker threads outside Tokio's I/O reactor; under
    /// `start_paused = true`, Tokio auto-advances past `sqlx`'s 30s acquire timeout in 0ms.
    /// Resuming Tokio's wall timer once avoids false `PoolTimeout` while `VirtualClock` keeps
    /// all ManagementStore / billing timestamps 100% deterministic with zero real sleeps.
    fn ensure_sqlite_io_ready(&self) {
        if !self.tokio_resumed.swap(true, Ordering::SeqCst) {
            tokio::time::resume();
        }
    }

    fn now_ms(&self) -> i64 {
        self.now_ms.load(Ordering::SeqCst)
    }

    fn reset(&self, start_ms: i64) {
        self.now_ms.store(start_ms, Ordering::SeqCst);
    }

    fn as_fn(&self) -> Arc<dyn Fn() -> i64 + Send + Sync> {
        let now = self.now_ms.clone();
        Arc::new(move || now.load(Ordering::SeqCst))
    }

    async fn advance_ms(&self, delta_ms: i64) {
        assert!(delta_ms >= 0);
        self.now_ms.fetch_add(delta_ms, Ordering::SeqCst);
        if !self.tokio_resumed.load(Ordering::SeqCst) {
            tokio::time::advance(Duration::from_millis(delta_ms as u64)).await;
        } else {
            tokio::task::yield_now().await;
        }
    }

    async fn advance_to(&self, target_ms: i64) {
        let cur = self.now_ms();
        if target_ms > cur {
            self.advance_ms(target_ms - cur).await;
        }
    }
}

#[derive(Clone, Debug)]
struct MockMedia {
    id: String,
    target: String,
    body: Vec<u8>,
    invalid_metadata: bool,
}

impl MockMedia {
    fn new(target: &str, id: &str) -> Self {
        Self {
            id: id.into(),
            target: target.into(),
            body: format!("media-body:{target}:{id}\n").into_bytes(),
            invalid_metadata: false,
        }
    }

    fn invalid(target: &str, id: &str) -> Self {
        Self {
            id: id.into(),
            target: target.into(),
            body: format!("invalid-body:{target}:{id}\n").into_bytes(),
            invalid_metadata: true,
        }
    }

    fn to_target(&self) -> Target {
        let short_name: String = self.id.chars().take(48).collect();
        let file_name = format!("{short_name}.bin");
        let public = if self.invalid_metadata {
            b"not-valid-json{".to_vec()
        } else {
            serde_json::to_vec(&json!({
                "author": {
                    "external_id": { "namespace": "w3a:creator", "value": self.target },
                    "title": format!("Author {}", self.target)
                },
                "work": {
                    "external_id": { "namespace": "w3a:work", "value": self.id },
                    "title": format!("Work {short_name}")
                },
                "media": {
                    "external_id": { "namespace": "w3a:media", "value": self.id },
                    "name": file_name,
                    "kind": "file",
                    "collection": self.target.replace('/', "_")
                }
            }))
            .unwrap()
        };
        Target {
            id: self.id.clone(),
            display_name: format!("{short_name}.bin"),
            version: "1".into(),
            size: Some(self.body.len() as u64),
            public_metadata: public,
            ..Default::default()
        }
    }
}

#[derive(Clone)]
enum DiscoverStep {
    Publish {
        items: Vec<MockMedia>,
        checkpoint: Vec<u8>,
    },
    /// Fulfills every offered retry key NOT in `drop_unseen`, plus any `extra_items`.
    FulfillOfferedRetries {
        checkpoint: Vec<u8>,
        extra_items: Vec<MockMedia>,
        drop_unseen: BTreeSet<String>,
    },
    Error {
        code: connectrpc::ErrorCode,
        message: String,
    },
    Block {
        entered: Arc<Notify>,
        release: Arc<Notify>,
        then: Box<DiscoverStep>,
    },
}

#[allow(dead_code)]
#[derive(Clone, Debug)]
struct DiscoverCallLog {
    cookie: String,
    target: String,
    is_backfill: bool,
    is_head_only: bool,
    offered_retries: Vec<String>,
}

#[allow(dead_code)]
#[derive(Clone)]
enum CancelMode {
    Normal,
    TermsChangedBeforeSend,
    LostResponseAfterEffect,
    Block {
        entered: Arc<Notify>,
        release: Arc<Notify>,
        lost_after_release: bool,
    },
}

struct MockState {
    provider_id: String,
    artifact: String,
    supports_whoami: bool,
    whoami_by_cookie: BTreeMap<String, p::AccountIdentity>,
    whoami_error: Option<(connectrpc::ErrorCode, String)>,
    describe_denial: Option<String>,
    page_error: Option<String>,
    pages: BTreeMap<(String, String), (Vec<p::InventoryObservation>, bool)>,
    reviews: BTreeMap<(String, String, String), Option<p::CancellationTerms>>,
    cancel_mode: CancelMode,
    cancel_mode_by_target: BTreeMap<String, CancelMode>,
    cancelled_effects: BTreeMap<(String, String, String), p::CancellationTerms>,
    #[allow(clippy::type_complexity)]
    verify_queue: BTreeMap<
        (String, String, String),
        VecDeque<std::result::Result<p::CancellationVerification, (connectrpc::ErrorCode, String)>>,
    >,
    discover_steps: BTreeMap<String, VecDeque<DiscoverStep>>,
    default_discover: BTreeMap<String, DiscoverStep>,
    media_targets: BTreeMap<String, MockMedia>,
    media_bodies: BTreeMap<String, Vec<u8>>,
    read_block: Option<(Arc<Notify>, Arc<Notify>)>,
    page_block_once: Option<(Arc<Notify>, Arc<Notify>)>,
    // Observable counters & logs.
    whoami_calls: usize,
    page_calls: Vec<(String, String)>,
    page_notify: Arc<Notify>,
    review_calls: usize,
    cancel_calls: Vec<(String, String, String, Option<String>)>,
    verify_calls: Vec<(String, String, String)>,
    discover_calls: Vec<DiscoverCallLog>,
}

impl MockState {
    fn new(provider_id: &str, artifact: &str, supports_whoami: bool) -> Self {
        Self {
            provider_id: provider_id.into(),
            artifact: artifact.into(),
            supports_whoami,
            whoami_by_cookie: BTreeMap::new(),
            whoami_error: None,
            describe_denial: None,
            page_error: None,
            pages: BTreeMap::new(),
            reviews: BTreeMap::new(),
            cancel_mode: CancelMode::Normal,
            cancel_mode_by_target: BTreeMap::new(),
            cancelled_effects: BTreeMap::new(),
            verify_queue: BTreeMap::new(),
            discover_steps: BTreeMap::new(),
            default_discover: BTreeMap::new(),
            media_targets: BTreeMap::new(),
            media_bodies: BTreeMap::new(),
            read_block: None,
            page_block_once: None,
            whoami_calls: 0,
            page_calls: Vec::new(),
            page_notify: Arc::new(Notify::new()),
            review_calls: 0,
            cancel_calls: Vec::new(),
            verify_calls: Vec::new(),
            discover_calls: Vec::new(),
        }
    }

    fn set_page(
        &mut self,
        remote_account: &str,
        collection: &str,
        rows: Vec<p::InventoryObservation>,
        complete: bool,
    ) {
        self.pages
            .insert((remote_account.into(), collection.into()), (rows, complete));
    }

    fn set_review(
        &mut self,
        remote_account: &str,
        target: &str,
        plan: &str,
        terms: Option<p::CancellationTerms>,
    ) {
        self.reviews
            .insert((remote_account.into(), target.into(), plan.into()), terms);
    }

    fn push_discover(&mut self, target: &str, step: DiscoverStep) {
        self.discover_steps
            .entry(target.into())
            .or_default()
            .push_back(step);
    }
}

#[derive(Clone)]
struct MockProvider {
    state: Arc<Mutex<MockState>>,
    provider_id: String,
    artifact: String,
    supports_whoami: bool,
    supports_cancellation: bool,
    collections: Vec<p::InventoryCollection>,
    metadata: Vec<u8>,
}

fn mock_target_caps() -> SubscriptionTargetCapabilities {
    SubscriptionTargetCapabilities {
        kind: SubscriptionKind::PublicIdentity,
        target_prefix: Some("creator/".into()),
        initial_windows: vec![
            SubscriptionInitialWindowKind::CurrentMonth,
            SubscriptionInitialWindowKind::All,
            SubscriptionInitialWindowKind::HeadOnly,
        ],
        default_initial_window: None,
        video_qualities: Vec::new(),
        filter_rebind: true,
        author_username: true,
        retry_scan: false,
        continuous_history: false,
        history_target: false,
        manual_only: false,
    }
}

impl MockProvider {
    fn new(state: Arc<Mutex<MockState>>, provider_id: &str, artifact: &str, whoami: bool) -> Self {
        Self::with_collections(
            state,
            provider_id,
            artifact,
            whoami,
            vec![
                p::InventoryCollection {
                    id: COLLECTION_MEMBERSHIPS.into(),
                    mode: p::InventoryMode::Remote,
                },
                p::InventoryCollection {
                    id: COLLECTION_FOLLOWING.into(),
                    mode: p::InventoryMode::Remote,
                },
            ],
        )
    }

    fn with_collections(
        state: Arc<Mutex<MockState>>,
        provider_id: &str,
        artifact: &str,
        whoami: bool,
        collections: Vec<p::InventoryCollection>,
    ) -> Self {
        let metadata = serde_json::to_vec(&ProviderManifestMetadata {
            view: None,
            discovery_stats: false,
            quality_upgrade: false,
            quality_views_only_v2: false,
            diagnostics: vec![
                ProviderDiagnosticRule {
                    code: "invalid_argument".into(),
                    message_exact: Some(WHOAMI_PRIVATE_ERROR.into()),
                    message_prefix: None,
                    label: WHOAMI_DIAGNOSTIC.into(),
                    http_status: None,
                },
                ProviderDiagnosticRule {
                    code: "permission_denied".into(),
                    message_exact: Some("fixture access denied".into()),
                    message_prefix: None,
                    label: DENIED_DIAGNOSTIC.into(),
                    http_status: None,
                },
            ],
            subscriptions: Some(ProviderSubscriptionCapabilities {
                targets: vec![mock_target_caps()],
            }),
        })
        .unwrap();
        Self {
            state,
            provider_id: provider_id.into(),
            artifact: artifact.into(),
            supports_whoami: whoami,
            supports_cancellation: true,
            collections,
            metadata,
        }
    }
}

fn cookie_from_context(bytes: &[u8]) -> Result<String, ConnectError> {
    let value: Value =
        serde_json::from_slice(bytes).map_err(|_| ConnectError::unauthenticated("invalid ctx"))?;
    value["credentials"]["cookie"]
        .as_str()
        .map(str::to_owned)
        .ok_or_else(|| ConnectError::unauthenticated("missing cookie"))
}

impl Integration for MockProvider {
    fn descriptor(&self) -> p::Descriptor {
        p::Descriptor {
            version: p::VERSION,
            provider: p::ProviderIdentity {
                provider_id: self.provider_id.clone(),
                artifact: self.artifact.clone(),
            },
            identity_format: fmt("creator"),
            account_format: fmt("account"),
            capabilities: vec![p::CapabilitySpec::AccountInventory {
                version: p::VERSION,
                formats: vec![fmt("creator"), fmt("plan")],
                collections: self.collections.clone(),
                cancellation: self.supports_cancellation,
                whoami: self.supports_whoami,
            }],
        }
    }

    async fn account_inventory(
        &self,
        _call: Call,
        request: p::InventoryRequest,
        context: Vec<u8>,
    ) -> std::result::Result<p::InventoryResponse, ConnectError> {
        let cookie = cookie_from_context(&context)?;
        match request.action {
            p::InventoryAction::WhoAmI => {
                let mut state = self.state.lock().await;
                state.whoami_calls += 1;
                if let Some((code, msg)) = &state.whoami_error {
                    return Err(ConnectError::new(*code, msg.clone()));
                }
                let identity = state
                    .whoami_by_cookie
                    .get(&cookie)
                    .cloned()
                    .unwrap_or_else(|| p::AccountIdentity {
                        remote_account: request.access.remote_account.clone(),
                        display_name: Some(format!("User {}", request.access.remote_account.key)),
                        handle: Some(format!("@{}", request.access.remote_account.key)),
                    });
                Ok(p::InventoryResponse {
                    remote_account: identity.remote_account.clone(),
                    result: p::InventoryResult::WhoAmI(identity),
                })
            }
            p::InventoryAction::Page {
                collection, after, ..
            } => {
                if after.is_some() {
                    return Err(ConnectError::invalid_argument("unexpected cursor"));
                }
                let maybe_block = self.state.lock().await.page_block_once.take();
                if let Some((entered, release)) = maybe_block {
                    entered.notify_waiters();
                    release.notified().await;
                }
                let mut state = self.state.lock().await;
                let remote_key = request.access.remote_account.key.clone();
                state
                    .page_calls
                    .push((remote_key.clone(), collection.clone()));
                state.page_notify.notify_waiters();
                if let Some(detail) = &state.page_error {
                    return Err(ConnectError::invalid_argument(detail.clone()));
                }
                let (rows, complete) = state
                    .pages
                    .get(&(remote_key.clone(), collection.clone()))
                    .cloned()
                    .unwrap_or_else(|| (Vec::new(), true));
                let snapshot =
                    complete.then(|| p::digest(&(&remote_key, &collection, &rows)).unwrap());
                Ok(p::InventoryResponse {
                    remote_account: request.access.remote_account,
                    result: p::InventoryResult::Page(p::InventoryPage {
                        rows,
                        next: None,
                        snapshot,
                    }),
                })
            }
            p::InventoryAction::Review { key } => {
                let mut state = self.state.lock().await;
                state.review_calls += 1;
                let remote_key = request.access.remote_account.key.clone();
                let terms = state
                    .reviews
                    .get(&(remote_key, key.target.key.clone(), key.plan.key.clone()))
                    .cloned()
                    .flatten();
                Ok(p::InventoryResponse {
                    remote_account: request.access.remote_account,
                    result: p::InventoryResult::Review(terms),
                })
            }
            p::InventoryAction::Cancel { terms, reason } => {
                let remote_key = request.access.remote_account.key.clone();
                let target_key = terms.membership.key.target.key.clone();
                let plan_key = terms.membership.key.plan.key.clone();
                let mode = {
                    let mut state = self.state.lock().await;
                    let mode = state
                        .cancel_mode_by_target
                        .get(&target_key)
                        .cloned()
                        .unwrap_or_else(|| state.cancel_mode.clone());
                    match &mode {
                        CancelMode::TermsChangedBeforeSend => {}
                        _ => {
                            state.cancel_calls.push((
                                remote_key.clone(),
                                target_key.clone(),
                                plan_key.clone(),
                                reason.clone(),
                            ));
                            state.cancelled_effects.insert(
                                (remote_key.clone(), target_key.clone(), plan_key.clone()),
                                terms.clone(),
                            );
                        }
                    }
                    mode
                };
                match mode {
                    CancelMode::Normal => Ok(p::InventoryResponse {
                        remote_account: request.access.remote_account,
                        result: p::InventoryResult::Cancel(p::CancellationDispatch::Sent),
                    }),
                    CancelMode::TermsChangedBeforeSend => Ok(p::InventoryResponse {
                        remote_account: request.access.remote_account,
                        result: p::InventoryResult::Cancel(
                            p::CancellationDispatch::TermsChangedBeforeSend,
                        ),
                    }),
                    CancelMode::LostResponseAfterEffect => Err(ConnectError::unavailable(
                        "lost response after external cancel",
                    )),
                    CancelMode::Block {
                        entered,
                        release,
                        lost_after_release,
                    } => {
                        entered.notify_waiters();
                        release.notified().await;
                        if lost_after_release {
                            Err(ConnectError::unavailable("lost response after release"))
                        } else {
                            Ok(p::InventoryResponse {
                                remote_account: request.access.remote_account,
                                result: p::InventoryResult::Cancel(p::CancellationDispatch::Sent),
                            })
                        }
                    }
                }
            }
            p::InventoryAction::Verify { key } => {
                let mut state = self.state.lock().await;
                let remote_key = request.access.remote_account.key.clone();
                let tuple = (
                    remote_key.clone(),
                    key.target.key.clone(),
                    key.plan.key.clone(),
                );
                state.verify_calls.push(tuple.clone());
                if let Some(queue) = state.verify_queue.get_mut(&tuple)
                    && let Some(next) = queue.pop_front()
                {
                    return match next {
                        Ok(outcome) => Ok(p::InventoryResponse {
                            remote_account: request.access.remote_account,
                            result: p::InventoryResult::Verify(outcome),
                        }),
                        Err((code, msg)) => Err(ConnectError::new(code, msg)),
                    };
                }
                let outcome = match state.cancelled_effects.get(&tuple) {
                    Some(terms) => {
                        let mut m = terms.membership.clone();
                        match terms.effect {
                            p::CancellationEffect::KeepAccessUntilExpiry => {
                                m.renews = Some(false);
                                m.renews_at_ms = None;
                                p::CancellationVerification::RenewalOff { membership: m }
                            }
                            p::CancellationEffect::EndAccessImmediately => {
                                m.state = p::MembershipState::Ended;
                                m.renews = Some(false);
                                m.renews_at_ms = None;
                                p::CancellationVerification::Ended { membership: m }
                            }
                        }
                    }
                    None => p::CancellationVerification::Pending,
                };
                Ok(p::InventoryResponse {
                    remote_account: request.access.remote_account,
                    result: p::InventoryResult::Verify(outcome),
                })
            }
        }
    }
}

impl Plugin for MockProvider {
    fn manifest(&self) -> Manifest {
        Manifest {
            protocol_version: PROTOCOL_VERSION,
            plugin_id: self.provider_id.clone(),
            artifact: self.artifact.clone(),
            capabilities: vec!["discover".into(), "read".into(), "action".into()],
            metadata: self.metadata.clone(),
            incremental_discovery: true,
            ..Default::default()
        }
    }

    async fn action(
        &self,
        call: Call,
        request: ActionRequest,
    ) -> std::result::Result<ActionResponse, ConnectError> {
        trove_integration_sdk::dispatch(self, call, request).await
    }

    async fn discover_stream(
        &self,
        call: Call,
        request: DiscoverRequest,
    ) -> std::result::Result<DiscoveryStream, ConnectError> {
        let cookie = cookie_from_context(&request.context)?;
        // Describe an already-discovered leaf file target without consuming directory steps.
        if let Some(media) = self
            .state
            .lock()
            .await
            .media_targets
            .get(&request.target)
            .cloned()
        {
            return Ok(Box::pin(futures::stream::iter([Ok(DiscoveryFrame {
                invocation: Some(call.invocation).into(),
                entry: Some(media.to_target()).into(),
                sequence: 1,
                r#final: true,
                ..Default::default()
            })])));
        }
        // Pure root describe_only probe: do NOT consume queued incremental steps!
        if request.describe_only {
            if let Some(message) = self.state.lock().await.describe_denial.clone() {
                return Err(ConnectError::permission_denied(message));
            }
            return Ok(Box::pin(futures::stream::iter([Ok(DiscoveryFrame {
                invocation: Some(call.invocation).into(),
                entry: Some(Target {
                    id: request.target.clone(),
                    display_name: format!("Feed {}", request.target.replace('/', "_")),
                    version: "1".into(),
                    directory: true,
                    ..Default::default()
                })
                .into(),
                sequence: 1,
                r#final: true,
                ..Default::default()
            })])));
        }

        let ctx_val: Value = serde_json::from_slice(&request.context).unwrap_or(Value::Null);
        let offered_retries: Vec<String> = ctx_val
            .get("retry_keys")
            .and_then(|v| serde_json::from_value(v.clone()).ok())
            .unwrap_or_default();
        let is_head_only = ctx_val
            .get("subscription_run")
            .and_then(|v| v.get("head_only"))
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let is_backfill = matches!(
            request.incremental.start.as_ref(),
            Some(incremental_discovery::Start::Backfill(_))
        );

        let mut step = {
            let mut state = self.state.lock().await;
            state.discover_calls.push(DiscoverCallLog {
                cookie,
                target: request.target.clone(),
                is_backfill,
                is_head_only,
                offered_retries: offered_retries.clone(),
            });
            state
                .discover_steps
                .get_mut(&request.target)
                .and_then(VecDeque::pop_front)
                .or_else(|| state.default_discover.get(&request.target).cloned())
                .unwrap_or_else(|| DiscoverStep::Publish {
                    items: Vec::new(),
                    checkpoint: b"cp-default".to_vec(),
                })
        };

        while let DiscoverStep::Block {
            entered,
            release,
            then,
        } = step
        {
            entered.notify_one();
            tokio::select! {
                _ = release.notified() => {}
                _ = call.cancelled.cancelled() => {
                    return Err(ConnectError::canceled("discover cancelled"));
                }
            }
            step = *then;
        }

        let (items, checkpoint) = match step {
            DiscoverStep::Error { code, message } => {
                return Err(ConnectError::new(code, message));
            }
            DiscoverStep::Publish { items, checkpoint } => (items, checkpoint),
            DiscoverStep::FulfillOfferedRetries {
                checkpoint,
                mut extra_items,
                drop_unseen,
            } => {
                for key in &offered_retries {
                    if !drop_unseen.contains(key) {
                        extra_items.push(MockMedia::new(&request.target, key));
                    }
                }
                (extra_items, checkpoint)
            }
            DiscoverStep::Block { .. } => unreachable!(),
        };

        {
            let mut state = self.state.lock().await;
            for item in &items {
                state.media_targets.insert(item.id.clone(), item.clone());
                state
                    .media_bodies
                    .insert(item.id.clone(), item.body.clone());
            }
        }

        let mut frame = DiscoveryFrame {
            invocation: Some(call.invocation).into(),
            entry: Some(Target {
                id: request.target.clone(),
                display_name: format!("Feed {}", request.target.replace('/', "_")),
                version: "1".into(),
                directory: true,
                ..Default::default()
            })
            .into(),
            sequence: 1,
            r#final: true,
            ..Default::default()
        };
        if !request.describe_only {
            frame.targets = items.iter().map(MockMedia::to_target).collect();
            frame.checkpoints = items
                .iter()
                .enumerate()
                .map(|(i, item)| TargetCheckpoint {
                    target_id: item.id.clone(),
                    position: (i + 1) as u64,
                    checkpoint: checkpoint.clone(),
                    ..Default::default()
                })
                .collect();
            frame.candidate_checkpoint = checkpoint;
        }
        Ok(Box::pin(futures::stream::iter([Ok(frame)])))
    }

    async fn read(
        &self,
        call: Call,
        request: ReadRequest,
    ) -> std::result::Result<PluginStream, ConnectError> {
        let _ = cookie_from_context(&request.context)?;
        let read_block = self.state.lock().await.read_block.clone();
        if let Some((entered, release)) = read_block {
            entered.notify_waiters();
            tokio::select! {
                _ = release.notified() => {}
                _ = call.cancelled.cancelled() => {
                    return Err(ConnectError::canceled("read cancelled"));
                }
            }
        }
        let body = self
            .state
            .lock()
            .await
            .media_bodies
            .get(&request.target.id)
            .cloned()
            .unwrap_or_else(|| format!("body:{}", request.target.id).into_bytes());
        let size = body.len() as u64;
        let end = request
            .length
            .map_or(Some(size), |len| request.offset.checked_add(len))
            .filter(|end| request.offset <= *end && *end <= size)
            .ok_or_else(|| ConnectError::out_of_range("range"))?;
        let mut frames = Vec::new();
        if request.offset < end {
            frames.push(Ok(ReadFrame {
                invocation: Some(call.invocation.clone()).into(),
                sequence: 1,
                offset: request.offset,
                data: body[request.offset as usize..end as usize].to_vec(),
                ..Default::default()
            }));
        }
        frames.push(Ok(ReadFrame {
            invocation: Some(call.invocation).into(),
            sequence: frames.len() as u64 + 1,
            offset: end,
            complete: true,
            ..Default::default()
        }));
        Ok(Box::pin(futures::stream::iter(frames)))
    }
}

fn browser_declaration(provider: &str) -> Declaration {
    Declaration::parse(
        &serde_json::to_vec(&json!({
            "version": 1,
            "provider": provider,
            "collection": {
                "page_scopes": [{ "origin": ORIGIN, "include_subdomains": false }],
                "collector": {
                    "capability": "cookies_v1",
                    "parameters": { "root": "w3a-fixture.example", "names": ["sid"] }
                },
                "fields": [
                    {
                        "id": "cookie",
                        "source": { "kind": "cookie_header" },
                        "required": true,
                        "validation": {
                            "kind": "cookie",
                            "required": ["sid"],
                            "allowed": ["sid"],
                            "token_values": false
                        }
                    }
                ]
            },
            "context": {
                "initial": { "version": 1 },
                "guards": [{ "kind": "equals", "path": ["version"], "value": 1 }],
                "replace": [{
                    "path": ["credentials"],
                    "if_absent": false,
                    "value": {
                        "kind": "object",
                        "fields": {
                            "kind": { "kind": "constant", "value": "session" },
                            "cookie": { "kind": "field", "id": "cookie" }
                        }
                    }
                }]
            }
        }))
        .unwrap(),
    )
    .unwrap()
}

struct VirtualHost {
    root: tempfile::TempDir,
    url: String,
    _clock: VirtualClock,
    owner: Arc<Owner>,
    platform: Arc<Store>,
    _files: Arc<ManagedFiles>,
    ingest: Arc<IngestRuntime>,
    host: Arc<Host>,
    _routes: Arc<RouteRuntime>,
    _logging: Arc<Logging>,
    management: Arc<Management>,
    plugin_stop: CancellationToken,
    plugin_tasks: Vec<tokio::task::JoinHandle<std::io::Result<()>>>,
}

impl VirtualHost {
    async fn open_in(root: tempfile::TempDir, clock: VirtualClock) -> Self {
        clock.ensure_sqlite_io_ready();
        let url = format!("sqlite:{}", root.path().join("management.db").display());
        let owner = Owner::open(&url).await.unwrap();
        let platform = Arc::new(Store::open(&url).await.unwrap());
        let mut store = ManagementStore::open(&platform)
            .await
            .unwrap()
            .with_clock(clock.as_fn());
        // Deterministic tests step auto-cancel ticks explicitly unless opted into background ticks.
        store
            .background_auto_cancel_paused
            .store(true, Ordering::SeqCst);
        store.attach_owner(&owner);
        let logs = root.path().join("logs");
        let cas = root.path().join("cas");
        store.attach_host_operations(logs.clone(), cas.clone());
        let host = Arc::new(Host::new());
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
                    lease_ms: 60_000,
                    call_timeout: Duration::from_secs(300),
                    max_staging_bytes: 2 * 1024 * 1024,
                },
            )
            .await
            .unwrap(),
        );
        let logging = Arc::new(Logging::open(&logs, "info").unwrap());
        let management = Management::new(
            store,
            platform.clone(),
            ingest.clone(),
            host.clone(),
            Some(routes.clone()),
            logging.clone(),
        );
        // Initialize the catalog space once.
        let lib = Library::local(owner.clone(), SPACE);
        lib.catalog().initialize().await.unwrap();
        Self {
            root,
            url,
            _clock: clock,
            owner,
            platform,
            _files: files,
            ingest,
            host,
            _routes: routes,
            _logging: logging,
            management,
            plugin_stop: CancellationToken::new(),
            plugin_tasks: Vec::new(),
        }
    }

    async fn open(clock: VirtualClock) -> Self {
        Self::open_in(tempfile::tempdir_in("/tmp").unwrap(), clock).await
    }

    async fn attach_provider(
        &mut self,
        state: Arc<Mutex<MockState>>,
        declaration: Option<Declaration>,
    ) {
        let registration = self.start_provider(state).await;
        let handle = self.host.register(registration).await.unwrap();
        self.management
            .attach_plugin(handle, declaration)
            .await
            .unwrap();
    }

    async fn start_provider(&mut self, state: Arc<Mutex<MockState>>) -> Registration {
        let (provider_id, artifact, whoami) = {
            let s = state.lock().await;
            (s.provider_id.clone(), s.artifact.clone(), s.supports_whoami)
        };
        let socket = self
            .root
            .path()
            .join(format!("p{}.sock", self.plugin_tasks.len()));
        let _ = std::fs::remove_file(&socket);
        let listener = UnixListener::bind(&socket).unwrap();
        let provider = MockProvider::new(state, &provider_id, &artifact, whoami);
        let server = PluginServer::new(provider).unwrap();
        let stop = self.plugin_stop.clone();
        self.plugin_tasks.push(tokio::spawn(
            async move { server.serve(listener, stop).await },
        ));
        Registration {
            plugin_id: provider_id,
            artifact,
            endpoint: Endpoint::DevelopmentSocket(socket),
            startup_timeout: Duration::from_secs(10),
            shutdown_timeout: Duration::from_secs(5),
        }
    }

    async fn attach_provider_with_collections(
        &mut self,
        state: Arc<Mutex<MockState>>,
        collections: Vec<p::InventoryCollection>,
        browser_credentials: Option<Declaration>,
    ) {
        let reg = self
            .spawn_provider_with_collections(state, collections)
            .await;
        let handle = self.host.register(reg).await.unwrap();
        self.management
            .attach_plugin(handle, browser_credentials)
            .await
            .unwrap();
    }

    async fn spawn_provider_with_collections(
        &mut self,
        state: Arc<Mutex<MockState>>,
        collections: Vec<p::InventoryCollection>,
    ) -> Registration {
        let (provider_id, artifact, whoami) = {
            let s = state.lock().await;
            (s.provider_id.clone(), s.artifact.clone(), s.supports_whoami)
        };
        let socket = self
            .root
            .path()
            .join(format!("p{}.sock", self.plugin_tasks.len()));
        let _ = std::fs::remove_file(&socket);
        let listener = UnixListener::bind(&socket).unwrap();
        let provider =
            MockProvider::with_collections(state, &provider_id, &artifact, whoami, collections);
        let server = PluginServer::new(provider).unwrap();
        let stop = self.plugin_stop.clone();
        self.plugin_tasks.push(tokio::spawn(
            async move { server.serve(listener, stop).await },
        ));
        Registration {
            plugin_id: provider_id,
            artifact,
            endpoint: Endpoint::DevelopmentSocket(socket),
            startup_timeout: Duration::from_secs(10),
            shutdown_timeout: Duration::from_secs(5),
        }
    }

    async fn create_account(&self, provider: &str, remote_id: &str, label: &str) -> Uuid {
        let account_id = Uuid::now_v7();
        let account = Account {
            id: account_id.to_string(),
            provider: provider.into(),
            remote_id: remote_id.into(),
            label: label.into(),
            enabled: true,
            ..Default::default()
        };
        self.management
            .store
            .mutate(Mutation {
                command_id: id(),
                record: Some(Record {
                    value: Some(record::Value::Account(account.into())),
                    ..Default::default()
                })
                .into(),
                ..Default::default()
            })
            .await
            .unwrap();
        account_id
    }

    async fn try_save_credential(
        &self,
        account_id: Uuid,
        expected_rev: u64,
        cookie: &str,
    ) -> crate::Result<u64> {
        let status = self
            .management
            .put_credential(
                &account_id.to_string(),
                expected_rev,
                serde_json::to_vec(&json!({
                    "version": 1,
                    "credentials": { "kind": "session", "cookie": cookie }
                }))
                .unwrap(),
                &id(),
            )
            .await?;
        Ok(status.revision)
    }

    async fn save_credential(&self, account_id: Uuid, expected_rev: u64, cookie: &str) -> u64 {
        self.try_save_credential(account_id, expected_rev, cookie)
            .await
            .unwrap()
    }

    async fn get_account(&self, account_id: Uuid) -> (Account, u64) {
        let record = self
            .management
            .store
            .get(Key {
                kind: "account".into(),
                id: account_id.to_string(),
                ..Default::default()
            })
            .await
            .unwrap();
        let Some(record::Value::Account(acc)) = record.value else {
            panic!("expected account record");
        };
        (*acc, record.revision)
    }

    fn library(&self) -> Library {
        Library::local(self.owner.clone(), SPACE)
    }

    async fn inventory(&self, action: Action) -> std::result::Result<Reply, crate::Failure> {
        self.management
            .account_inventory(Command {
                command_id: Uuid::now_v7(),
                action,
            })
            .await
    }

    async fn refresh_and_apply(
        &self,
        account_id: Uuid,
        collection: &str,
    ) -> inventory::BatchReceipt {
        let Reply::Batch(batch) = self
            .inventory(Action::Refresh {
                account_id,
                collection: collection.into(),
                page_size: 50,
                route: direct_route(),
            })
            .await
            .unwrap()
        else {
            panic!("expected batch");
        };
        let Reply::Batch(applied) = self
            .inventory(Action::Apply {
                batch_id: batch.batch_id,
                base_revision: batch.base_revision,
            })
            .await
            .unwrap()
        else {
            panic!("expected applied batch");
        };
        applied
    }

    fn build_rule(
        &self,
        account_id: Uuid,
        mode: ReconciliationMode,
        auto_cancel: Option<AutoCancelPolicy>,
        pull: Option<ScheduledPull>,
    ) -> PublicationRule {
        PublicationRule {
            enabled: true,
            workspace_id: SPACE.into(),
            identity_namespace: format!("{PROVIDER}:creator"),
            kind: SubscriptionKind::PublicIdentity,
            mode,
            paid_only: false,
            subscription: SubscriptionConfig {
                enabled: true,
                interval_secs: 86_400,
                manual_only: false,
                account_ref: Some(account_id.to_string()),
                execution_node_id: self.management.store.node_id.clone(),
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

    async fn set_rule(
        &self,
        account_id: Uuid,
        collection: &str,
        expected_revision: u64,
        mode: ReconciliationMode,
        auto_cancel: Option<AutoCancelPolicy>,
        pull: Option<ScheduledPull>,
    ) -> u64 {
        let Reply::Rule(receipt) = self
            .inventory(Action::SetRule {
                account_id,
                collection: collection.into(),
                expected_revision,
                rule: Box::new(self.build_rule(account_id, mode, auto_cancel, pull)),
            })
            .await
            .unwrap()
        else {
            panic!("expected rule");
        };
        receipt.revision
    }

    async fn defer_periodic_checks(&self, account_id: Uuid, collection: &str, future_ms: i64) {
        let lib = self.library();
        let Reply::Associations(assocs) = self
            .inventory(Action::ListAssociations {
                account_id,
                collection: collection.into(),
            })
            .await
            .unwrap()
        else {
            return;
        };
        use crate::store::entities::subscription_runtime as rt;
        use sea_orm::{ActiveModelTrait, EntityTrait, IntoActiveModel, Set};
        for assoc in assocs {
            let item = lib
                .catalog()
                .subscription(assoc.item_id.clone())
                .await
                .unwrap();
            self.management
                .store
                .observe_subscription(SPACE, &item, self.management.store.now_ms())
                .await
                .unwrap();
            let tx = self.management.store.begin().await.unwrap();
            if let Some(row) = rt::Entity::find_by_id(&assoc.item_id)
                .one(&tx)
                .await
                .unwrap()
            {
                let mut m = row.into_active_model();
                m.next_check_at_ms = Set(Some(future_ms));
                m.update(&tx).await.unwrap();
            }
            tx.commit().await.unwrap();
        }
    }

    async fn wait_for_run_finished(&self, item_id: &str, command_id: &str) -> SubscriptionRun {
        let wake = self.management.store.inventory_wake.clone();
        loop {
            let notified = wake.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            let hist = self
                .management
                .list_subscription_runs(SubscriptionHistoryRequest {
                    key: Some(SubscriptionKey {
                        workspace_id: SPACE.into(),
                        item_id: item_id.into(),
                        ..Default::default()
                    })
                    .into(),
                    limit: 20,
                    ..Default::default()
                })
                .await
                .unwrap();
            if let Some(run) = hist.runs.into_iter().find(|r| r.command_id == command_id)
                && run.finished_at_ms.is_some()
            {
                return run;
            }
            notified.await;
        }
    }

    async fn list_auto_cancels(&self, account_id: Uuid) -> Vec<InventoryAutoCancelReservation> {
        let Reply::AutoCancels(list) = self
            .inventory(Action::ListAutoCancels {
                account_id: Some(account_id),
                workspace_id: Some(SPACE.into()),
            })
            .await
            .unwrap()
        else {
            panic!("expected auto cancels");
        };
        list
    }

    async fn close(self) -> (tempfile::TempDir, String) {
        let url = self.url.clone();
        let _ = self.management.close().await;
        self.plugin_stop.cancel();
        for task in self.plugin_tasks {
            let _ = task.await;
        }
        let _ = self.host.close().await;
        drop(self.management);
        drop(self.ingest);
        drop(self._routes);
        if let Ok(platform) = Arc::try_unwrap(self.platform) {
            let _ = platform.close().await;
        }
        let _ = self.owner.close().await;
        (self.root, url)
    }
}

async fn check_offline_url(url: &str) {
    let db = sea_orm::Database::connect(url).await.unwrap();
    ManagementStore::check_offline(&db).await.unwrap();
    db.close().await.unwrap();
}

async fn pause_after_credential_retry(
    host: &mut VirtualHost,
    second_error: connectrpc::ErrorCode,
) -> (Uuid, SubscriptionKey, Arc<Mutex<MockState>>) {
    let state = Arc::new(Mutex::new(MockState::new(PROVIDER, ARTIFACT, false)));
    host.attach_provider(state.clone(), None).await;
    let account = host
        .create_account(PROVIDER, "subscriber", "Subscriber")
        .await;
    host.save_credential(account, 0, "sid=one").await;
    let target = "creator/denied";
    for code in [connectrpc::ErrorCode::PermissionDenied, second_error] {
        state.lock().await.push_discover(
            target,
            DiscoverStep::Error {
                code,
                message: "fixture access denied".into(),
            },
        );
    }
    let config = host
        .build_rule(account, ReconciliationMode::Conservative, None, None)
        .subscription;
    let item = host
        .library()
        .catalog()
        .ensure_subscription(
            id(),
            SubscriptionDraft {
                source_provider: PROVIDER.into(),
                kind: SubscriptionKind::PublicIdentity,
                external_id: ExternalId {
                    namespace: format!("{PROVIDER}:creator"),
                    value: target.into(),
                },
                title: "Denied".into(),
                config,
            },
        )
        .await
        .unwrap();
    let key = SubscriptionKey {
        workspace_id: SPACE.into(),
        item_id: item.item_id.clone(),
        ..Default::default()
    };
    let management = &host.management;
    let store = &management.store;
    store
        .observe_subscription(SPACE, &item, store.now_ms())
        .await
        .unwrap();
    store
        .seed_subscription(
            &key,
            &item.subscription.config.filters,
            SeedSubscriptionRuntimeRequest {
                key: Some(key.clone()).into(),
                checkpoint: b"prior-head".to_vec(),
                retry_keys: vec!["pending".into()],
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let check = || management.check_subscription_for_test(SPACE, &item.item_id);
    check().await.unwrap();
    let first = management
        .get_subscription(key.clone())
        .await
        .unwrap()
        .runtime;
    assert_eq!(first.paused_reason.as_deref(), Some("credentials"));
    let command = first.active_command_id.as_deref().unwrap();
    assert_eq!(management.job(command).await.unwrap().attempt, Some(1));
    host.save_credential(account, 1, "sid=two").await;
    check().await.unwrap();
    let paused = management
        .get_subscription(key.clone())
        .await
        .unwrap()
        .runtime;
    assert_eq!(paused.active_command_id.as_deref(), Some(command));
    assert_eq!(paused.paused_reason.as_deref(), Some("credentials"));
    assert_eq!(paused.checkpoint, b"prior-head");
    assert_eq!(paused.retry_keys, ["pending"]);
    let job = management.job(command).await.unwrap();
    assert_eq!(job.attempt, Some(2));
    if second_error == connectrpc::ErrorCode::PermissionDenied {
        assert_eq!(
            job.failure.diagnostic_label.as_deref(),
            Some(DENIED_DIAGNOSTIC)
        );
    }
    (account, key, state)
}

#[tokio::test(start_paused = true)]
async fn credential_pause_repeated_denial_requires_new_credentials_and_latest_pause_interval() {
    let clock = VirtualClock::new(base_time_ms());
    let mut host = VirtualHost::open(clock.clone()).await;
    let (account, key, state) =
        pause_after_credential_retry(&mut host, connectrpc::ErrorCode::PermissionDenied).await;
    let (root, _) = host.close().await;
    let mut host = VirtualHost::open_in(root, clock.clone()).await;
    host.attach_provider(state.clone(), None).await;
    let management = &host.management;
    let check = || management.check_subscription_for_test(SPACE, &key.item_id);
    let paused = management
        .get_subscription(key.clone())
        .await
        .unwrap()
        .runtime;
    let command = paused.active_command_id.as_deref().unwrap();
    let ext = management
        .store
        .read_subscription_ext(SPACE, PROVIDER, &key.item_id)
        .await
        .unwrap()
        .unwrap();
    let pause = Uuid::parse_str(ext.last_credential_pause_id.as_deref().unwrap()).unwrap();
    // RFC 9562 stores Unix milliseconds in the first 48 bits.
    let due = (pause.as_u128() >> 80) as i64 + 86_400_000;
    clock.reset(due);
    check().await.unwrap();
    assert_eq!(
        management
            .get_subscription(key.clone())
            .await
            .unwrap()
            .runtime,
        paused
    );
    clock.reset(due - 1);
    for (revision, cookie) in [(2, "sid=three"), (3, "sid=four")] {
        host.save_credential(account, revision, cookie).await;
        check().await.unwrap();
        assert_eq!(
            management
                .get_subscription(key.clone())
                .await
                .unwrap()
                .runtime,
            paused
        );
        assert_eq!(management.job(command).await.unwrap().attempt, Some(2));
    }
    clock.reset(due);
    check().await.unwrap();
    let settled = management.get_subscription(key).await.unwrap().runtime;
    assert!(settled.paused_reason.is_none());
    assert!(settled.active_command_id.is_none());
    assert_eq!(settled.checkpoint, b"cp-default");
    assert_eq!(settled.retry_keys, ["pending"]);
    assert_eq!(management.job(command).await.unwrap().attempt, Some(3));
    assert_eq!(
        state.lock().await.discover_calls.last().unwrap().cookie,
        "sid=four"
    );
    host.close().await;
}

#[tokio::test(start_paused = true)]
async fn credential_pause_retry_after_is_not_a_permission_denial_detail() {
    let clock = VirtualClock::new(base_time_ms());
    let mut host = VirtualHost::open(clock.clone()).await;
    let (account, key, _) =
        pause_after_credential_retry(&mut host, connectrpc::ErrorCode::PermissionDenied).await;
    let m = &host.management;
    let paused = m.get_subscription(key.clone()).await.unwrap().runtime;
    let command = paused.active_command_id.as_deref().unwrap();
    let ext = m
        .store
        .read_subscription_ext(SPACE, PROVIDER, &key.item_id)
        .await
        .unwrap()
        .unwrap();
    let pause = Uuid::parse_str(ext.last_credential_pause_id.as_deref().unwrap()).unwrap();
    clock.reset((pause.as_u128() >> 80) as i64 + 2_000);
    host.save_credential(account, 2, "sid=three").await;

    // Keep the same pause, credential revision and expired one-second wait.
    // Only the registered diagnostic should require the additional interval.
    for (base, attempt) in [(DENIED_DIAGNOSTIC, 2), ("plugin.rpc/permission_denied", 3)] {
        let label = crate::store::retry::history_label(
            connectrpc::ErrorCode::PermissionDenied,
            base.into(),
            1_000,
        )
        .unwrap();
        m.store
            .set_job_diagnostic(command, Some(&label))
            .await
            .unwrap();
        m.check_subscription_for_test(SPACE, &key.item_id)
            .await
            .unwrap();
        assert_eq!(m.job(command).await.unwrap().attempt, Some(attempt));
        let runtime = m.get_subscription(key.clone()).await.unwrap().runtime;
        if attempt == 2 {
            assert_eq!(runtime, paused);
        } else {
            assert!(runtime.paused_reason.is_none());
            assert!(runtime.active_command_id.is_none());
            assert_eq!(runtime.checkpoint, b"cp-default");
        }
    }
    host.close().await;
}

#[tokio::test(start_paused = true)]
async fn credential_pause_previous_denial_does_not_delay_a_sign_in_refresh() {
    let mut host = VirtualHost::open(VirtualClock::new(base_time_ms())).await;
    let (account, key, _) =
        pause_after_credential_retry(&mut host, connectrpc::ErrorCode::Unauthenticated).await;
    host.save_credential(account, 2, "sid=three").await;
    host.management
        .check_subscription_for_test(SPACE, &key.item_id)
        .await
        .unwrap();
    let settled = host.management.get_subscription(key).await.unwrap().runtime;
    assert_eq!(settled.checkpoint, b"cp-default");
    host.close().await;
}

#[tokio::test(start_paused = true)]
async fn credential_pause_repeated_denial_allows_explicit_clear_and_replacement_artifact() {
    let clock = VirtualClock::new(base_time_ms());
    for manual in [false, true] {
        let mut host = VirtualHost::open(clock.clone()).await;
        let (account, key, state) =
            pause_after_credential_retry(&mut host, connectrpc::ErrorCode::PermissionDenied).await;
        let paused = host
            .management
            .get_subscription(key.clone())
            .await
            .unwrap()
            .runtime;
        let old = paused.active_command_id.as_deref().unwrap();
        if manual {
            let cleared = host
                .management
                .set_subscription_enabled(SetSubscriptionEnabledRequest {
                    command_id: id(),
                    key: Some(key.clone()).into(),
                    enabled: true,
                    clear_credential_pause: true,
                    ..Default::default()
                })
                .await
                .unwrap();
            assert!(cleared.runtime.paused_reason.is_none());
            assert!(cleared.runtime.active_command_id.is_none());
        } else {
            let (root, _) = host.close().await;
            host = VirtualHost::open_in(root, clock.clone()).await;
            state.lock().await.artifact = "fixture-w3a-v2".into();
            host.attach_provider(state, None).await;
            host.save_credential(account, 2, "sid=three").await;
            // The account's five-minute cooldown survives provider replacement.
            clock.advance_ms(300_000).await;
        }
        host.management
            .check_subscription_for_test(SPACE, &key.item_id)
            .await
            .unwrap();
        let settled = host.management.get_subscription(key).await.unwrap().runtime;
        assert_eq!(settled.checkpoint, b"cp-default");
        assert_eq!(host.management.job(old).await.unwrap().attempt, Some(2));
        host.close().await;
    }
}

#[tokio::test(start_paused = true)]
async fn resolve_account_rpc_logs_only_registered_diagnostics_once() {
    let mut host = VirtualHost::open(VirtualClock::new(base_time_ms())).await;
    let state = Arc::new(Mutex::new(MockState::new(PROVIDER, ARTIFACT, true)));
    host.attach_provider(state.clone(), None).await;
    let socket = host.root.path().join("management.sock");
    let stop = CancellationToken::new();
    let server = tokio::spawn(crate::rpc::serve_local(
        host.management.clone(),
        UnixListener::bind(&socket).unwrap(),
        stop.clone(),
    ));
    let client = crate::rpc::connect(&socket).await.unwrap();
    let mut expected = Vec::new();
    for (detail, label) in [
        ("fixture access denied", DENIED_DIAGNOSTIC),
        (
            "fixture access denied extra",
            "plugin.rpc/permission_denied",
        ),
    ] {
        let account = host.create_account(PROVIDER, &id(), "Fixture").await;
        host.save_credential(account, 0, "sid=private-query-marker")
            .await;
        state.lock().await.describe_denial = Some(detail.into());
        let request = AccountResolve {
            command_id: id(),
            account_id: account.to_string(),
            provider_id: PROVIDER.into(),
            expected_artifact: ARTIFACT.into(),
            target: "creator/private-query-target".into(),
            route: Some(direct_route()).into(),
            ..Default::default()
        };
        let error = client.resolve_account(request.clone()).await.unwrap_err();
        assert_eq!(error.code, connectrpc::ErrorCode::PermissionDenied);
        let replay = client.resolve_account(request).await.unwrap_err();
        assert_eq!(replay.code, error.code);
        assert_eq!(replay.message, error.message);
        expected.push((error.message.unwrap(), label, account));
    }
    drop(client);
    stop.cancel();
    server.await.unwrap().unwrap();
    let logging = host._logging.clone();
    let (root, _) = host.close().await;
    logging.close().await.unwrap();

    let raw = std::fs::read_to_string(
        root.path()
            .join("logs")
            .join(weft_host_logging::ACTIVE_FILE),
    )
    .unwrap();
    assert!(!raw.contains("fixture access denied"));
    assert!(!raw.contains("private-query-marker"));
    assert!(!raw.contains("private-query-target"));
    let mut failures = raw
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap()["fields"].take())
        .filter(|fields| fields["error_id"].is_string());
    for (message, label, account) in expected {
        assert!(!raw.contains(&account.to_string()));
        let fields = failures.next().unwrap();
        assert_eq!(fields["operation"], "external_operation");
        assert_eq!(fields["provider_id"], PROVIDER);
        assert_eq!(fields["error"], label);
        assert_eq!(fields["diagnostic_label"], label);
        let id = fields["error_id"].as_str().unwrap();
        assert_eq!(message, format!("operation failed; error_id={id}"));
    }
    assert!(failures.next().is_none());
}

#[tokio::test(start_paused = true)]
async fn account_inventory_rpc_logs_only_registered_diagnostics_once() {
    let mut host = VirtualHost::open(VirtualClock::new(base_time_ms())).await;
    let state = Arc::new(Mutex::new(MockState::new(PROVIDER, ARTIFACT, true)));
    host.attach_provider(state.clone(), None).await;
    let account_id = host
        .create_account(PROVIDER, "subscriber", "Subscriber")
        .await;
    host.save_credential(account_id, 0, "sid=private-inventory-cookie")
        .await;

    let socket = host.root.path().join("management.sock");
    let stop = CancellationToken::new();
    let server = tokio::spawn(crate::rpc::serve_local(
        host.management.clone(),
        UnixListener::bind(&socket).unwrap(),
        stop.clone(),
    ));
    let client = crate::rpc::connect(&socket).await.unwrap();
    let mut expected = Vec::new();
    for (detail, label) in [
        (WHOAMI_PRIVATE_ERROR.to_owned(), WHOAMI_DIAGNOSTIC),
        (
            format!("{WHOAMI_PRIVATE_ERROR} extra"),
            "plugin.rpc/invalid_argument",
        ),
    ] {
        state.lock().await.whoami_error = Some((connectrpc::ErrorCode::InvalidArgument, detail));
        let error = client
            .account_inventory(PrivateAccountInput {
                private_json: inventory::encode(&Command {
                    command_id: Uuid::now_v7(),
                    action: Action::WhoAmI {
                        account_id,
                        route: direct_route(),
                        auto_bind: false,
                    },
                })
                .unwrap(),
                ..Default::default()
            })
            .await
            .unwrap_err();
        assert_eq!(error.code, connectrpc::ErrorCode::InvalidArgument);
        expected.push((error.message.unwrap(), label));
    }
    state.lock().await.page_error = Some(WHOAMI_PRIVATE_ERROR.into());
    let command_id = Uuid::now_v7();
    let refresh = PrivateAccountInput {
        private_json: inventory::encode(&Command {
            command_id,
            action: Action::Refresh {
                account_id,
                collection: COLLECTION_MEMBERSHIPS.into(),
                page_size: 50,
                route: direct_route(),
            },
        })
        .unwrap(),
        ..Default::default()
    };
    for request in [refresh.clone(), refresh] {
        let output = client
            .account_inventory(request)
            .await
            .unwrap()
            .into_owned();
        let Reply::Batch(batch) = serde_json::from_slice(&output.private_json).unwrap() else {
            panic!("manual failure must return a batch");
        };
        assert_eq!(batch.batch_id, command_id);
        assert!(batch.finished && !batch.complete);
        assert_eq!(batch.failure.as_deref(), Some("invalid_argument"));
        assert_eq!(
            batch,
            host.management
                .store
                .inventory_batch(command_id)
                .await
                .unwrap()
        );
    }
    host.set_rule(
        account_id,
        COLLECTION_MEMBERSHIPS,
        0,
        ReconciliationMode::Conservative,
        None,
        Some(ScheduledPull {
            interval_secs: 3600,
            page_size: 50,
            route: direct_route(),
        }),
    )
    .await;
    host.management.start_scheduler(SPACE);
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let rule = host
                .management
                .store
                .inventory_rule(account_id, COLLECTION_MEMBERSHIPS)
                .await
                .unwrap();
            if let Some(code) = rule.last_pull {
                assert_eq!(code, "invalid_argument");
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    drop(client);
    stop.cancel();
    server.await.unwrap().unwrap();
    let logging = host._logging.clone();
    let (root, _) = host.close().await;
    logging.close().await.unwrap();

    let raw = std::fs::read_to_string(
        root.path()
            .join("logs")
            .join(weft_host_logging::ACTIVE_FILE),
    )
    .unwrap();
    assert!(!raw.contains(WHOAMI_PRIVATE_ERROR));
    assert!(!raw.contains("private-inventory-cookie"));
    let failures: Vec<_> = raw
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap()["fields"].take())
        .filter(|fields| fields["error_id"].is_string())
        .collect();
    assert_eq!(failures.len(), expected.len() + 2);
    let (whoami, refresh) = failures.split_at(expected.len());
    for (fields, (message, label)) in whoami.iter().zip(expected) {
        assert_eq!(fields["operation"], "account_inventory");
        assert_eq!(fields["provider_id"], PROVIDER);
        assert_eq!(fields["error"], label);
        assert_eq!(fields["diagnostic_label"], label);
        let id = fields["error_id"].as_str().unwrap();
        assert_eq!(message, format!("operation failed; error_id={id}"));
    }
    for (fields, operation) in refresh.iter().zip(["account_inventory", "inventory_pull"]) {
        assert_eq!(fields["operation"], operation);
        assert_eq!(fields["provider_id"], PROVIDER);
        assert_eq!(fields["error"], WHOAMI_DIAGNOSTIC);
        assert_eq!(fields["diagnostic_label"], WHOAMI_DIAGNOSTIC);
    }
}

mod paid_inventory_guard;

#[tokio::test(start_paused = true)]
async fn paid_inventory_publishes_only_confirmed_current_memberships() {
    let now = base_time_ms();
    let mut host = VirtualHost::open(VirtualClock::new(now)).await;
    let state = Arc::new(Mutex::new(MockState::new(PROVIDER, ARTIFACT, false)));
    let mut observations = Vec::new();
    for (name, status, expiry, paid) in [
        (
            "live",
            p::MembershipState::Active,
            Some(now + 100_000),
            Some(true),
        ),
        ("expired", p::MembershipState::Active, Some(now), Some(true)),
        ("unknown", p::MembershipState::Unknown, None, Some(true)),
        ("ended", p::MembershipState::Ended, None, Some(true)),
        ("free", p::MembershipState::Active, None, Some(false)),
    ] {
        let mut membership =
            active_membership(&format!("creator/{name}"), name, name, None, expiry, false);
        membership.state = status;
        membership.paid = paid;
        membership.renews = Some(false);
        observations.push(p::InventoryObservation::Membership { membership });
    }
    state
        .lock()
        .await
        .set_page("subscriber", COLLECTION_MEMBERSHIPS, observations, true);
    host.attach_provider(state, None).await;
    let account = host
        .create_account(PROVIDER, "subscriber", "Subscriber")
        .await;
    host.save_credential(account, 0, "sid=live").await;
    let mut rule = host.build_rule(account, ReconciliationMode::Conservative, None, None);
    rule.paid_only = true;
    host.inventory(Action::SetRule {
        account_id: account,
        collection: COLLECTION_MEMBERSHIPS.into(),
        expected_revision: 0,
        rule: Box::new(rule),
    })
    .await
    .unwrap();
    let batch = host
        .refresh_and_apply(account, COLLECTION_MEMBERSHIPS)
        .await;
    assert_eq!(batch.observed, 5);
    let Reply::Associations(rows) = host
        .inventory(Action::ListAssociations {
            account_id: account,
            collection: COLLECTION_MEMBERSHIPS.into(),
        })
        .await
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].target_key, "creator/live");
    let (_root, url) = host.close().await;
    check_offline_url(&url).await;
}

#[tokio::test(start_paused = true)]
async fn confirmed_inventory_login_keeps_private_binding_and_checks_revision_and_owner() {
    let mut host = VirtualHost::open(VirtualClock::new(base_time_ms())).await;
    let account = host.create_account(PROVIDER, "local-login", "First").await;
    let other = host.create_account(PROVIDER, "other-login", "Second").await;
    let cookie = "sid=confirmed";
    for owner in [account, other] {
        host.management
            .store
            .put_credential(
                &owner.to_string(),
                0,
                serde_json::to_vec(
                    &json!({"version":1, "credentials":{"kind":"session","cookie":cookie}}),
                )
                .unwrap(),
                &id(),
            )
            .await
            .unwrap();
    }
    let state = Arc::new(Mutex::new(MockState::new(PROVIDER, ARTIFACT, true)));
    {
        let mut s = state.lock().await;
        for key in [cookie, "sid=refreshed"] {
            s.whoami_by_cookie.insert(
                key.into(),
                p::AccountIdentity {
                    remote_account: typed_ref("account", "actual-login"),
                    display_name: None,
                    handle: None,
                },
            );
        }
        s.set_page("actual-login", COLLECTION_MEMBERSHIPS, Vec::new(), true);
    }
    host.attach_provider(state.clone(), None).await;
    host.set_rule(
        account,
        COLLECTION_MEMBERSHIPS,
        0,
        ReconciliationMode::Conservative,
        None,
        None,
    )
    .await;
    let revision = host.get_account(account).await.1;
    let confirm = |owner, rev, name: &str| Action::ConfirmInventoryIdentity {
        account_id: owner,
        route: direct_route(),
        expected_account_revision: revision,
        expected_credential_revision: rev,
        expected_remote_id: name.into(),
    };
    for bad in [
        confirm(account, 9, "actual-login"),
        confirm(account, 1, "wrong-login"),
    ] {
        assert_eq!(
            host.inventory(bad).await.unwrap_err().cause.code(),
            connectrpc::ErrorCode::Aborted
        );
    }
    for expected in [true, false] {
        let Reply::WhoAmI(receipt) = host
            .inventory(confirm(account, 1, "actual-login"))
            .await
            .unwrap()
        else {
            panic!()
        };
        assert_eq!(receipt.bound, expected);
    }
    let mut duplicate = confirm(other, 1, "actual-login");
    if let Action::ConfirmInventoryIdentity {
        expected_account_revision,
        ..
    } = &mut duplicate
    {
        *expected_account_revision = host.get_account(other).await.1;
    }
    assert_eq!(
        host.inventory(duplicate).await.unwrap_err().cause.code(),
        connectrpc::ErrorCode::Aborted
    );
    assert_eq!(host.get_account(account).await.0.remote_id, "local-login");
    assert_eq!(host.save_credential(account, 1, "sid=refreshed").await, 2);
    let batch = host
        .refresh_and_apply(account, COLLECTION_MEMBERSHIPS)
        .await;
    assert!(batch.complete && batch.failure.is_none() && batch.applied_revision.is_some());
    assert_eq!(host.get_account(account).await.1, revision);
    let mut duplicate_account = host.get_account(account).await.0;
    duplicate_account.id = Uuid::now_v7().to_string();
    duplicate_account.remote_id = "actual-login".into();
    assert!(matches!(
        host.management
            .store
            .mutate(Mutation {
                command_id: id(),
                record: Some(Record {
                    value: Some(record::Value::Account(duplicate_account.into())),
                    ..Default::default()
                })
                .into(),
                ..Default::default()
            })
            .await,
        Err(crate::Error::Conflict)
    ));
    state.lock().await.whoami_by_cookie.insert(
        "sid=changed".into(),
        p::AccountIdentity {
            remote_account: typed_ref("account", "local-login"),
            display_name: None,
            handle: None,
        },
    );
    assert!(matches!(
        host.try_save_credential(account, 2, "sid=changed").await,
        Err(crate::Error::Conflict)
    ));
    assert!(
        host.management
            .store
            .inventory_account(account)
            .await
            .is_err()
    );
    assert_eq!(host.save_credential(account, 3, "sid=refreshed").await, 4);
    assert_eq!(
        host.management
            .store
            .inventory_account(account)
            .await
            .unwrap()
            .0
            .remote_id,
        "actual-login"
    );
    let (_root, url) = host.close().await;
    check_offline_url(&url).await;
}

/// 1. §3.1 Wave 3A: `whoami` auto-bind + credential-refresh inventory wake + legacy compatibility.
#[tokio::test(start_paused = true)]
async fn w3a_whoami_auto_bind_and_credential_refresh_wakes_inventory() {
    let clock = VirtualClock::new(base_time_ms());
    let mut host = VirtualHost::open(clock.clone()).await;

    let state = Arc::new(Mutex::new(MockState::new(PROVIDER, ARTIFACT, true)));
    {
        let mut s = state.lock().await;
        s.whoami_by_cookie.insert(
            "sid=alice-v1".into(),
            p::AccountIdentity {
                remote_account: typed_ref("account", "remote-alice-real"),
                display_name: Some("Alice Real".into()),
                handle: Some("@alice_real".into()),
            },
        );
        s.whoami_by_cookie.insert(
            "sid=alice-v2".into(),
            p::AccountIdentity {
                remote_account: typed_ref("account", "remote-alice-real"),
                display_name: Some("Alice Real".into()),
                handle: Some("@alice_real".into()),
            },
        );
        s.whoami_by_cookie.insert(
            "sid=bob-browser".into(),
            p::AccountIdentity {
                remote_account: typed_ref("account", "remote-bob-real"),
                display_name: Some("Bob Browser".into()),
                handle: Some("@bob_browser".into()),
            },
        );
        s.whoami_by_cookie.insert(
            "sid=bob-browser-v2".into(),
            p::AccountIdentity {
                remote_account: typed_ref("account", "remote-bob-real"),
                display_name: Some("Bob Browser".into()),
                handle: Some("@bob_browser".into()),
            },
        );
        s.whoami_by_cookie.insert(
            "sid=impostor".into(),
            p::AccountIdentity {
                remote_account: typed_ref("account", "remote-impostor"),
                display_name: Some("Impostor".into()),
                handle: Some("@impostor".into()),
            },
        );
        s.set_page(
            "remote-alice-real",
            COLLECTION_MEMBERSHIPS,
            Vec::new(),
            true,
        );
        s.set_page("remote-bob-real", COLLECTION_MEMBERSHIPS, Vec::new(), true);
    }
    let decl = browser_declaration(PROVIDER);
    host.attach_provider(state.clone(), Some(decl.clone()))
        .await;

    let legacy_state = Arc::new(Mutex::new(MockState::new(
        LEGACY_PROVIDER,
        LEGACY_ARTIFACT,
        false,
    )));
    host.attach_provider(legacy_state.clone(), None).await;

    // Start the background inventory scheduler.
    host.management.start_scheduler(SPACE);

    // 1a. Manual put_credential auto-binds Account.remote_id via WhoAmI AND wakes inventory.
    let alice = host
        .create_account(PROVIDER, "placeholder-alice", "Alice")
        .await;
    let cred_rev = host.save_credential(alice, 0, "sid=alice-v1").await;
    assert_eq!(cred_rev, 1);
    let (alice_acc, alice_rev) = host.get_account(alice).await;
    assert_eq!(alice_acc.remote_id, "remote-alice-real");
    assert!(
        alice_rev >= 2,
        "auto-bind should increment account revision"
    );

    // Read-only Action::WhoAmI (auto_bind = false) returns identity without mutating revision.
    let Reply::WhoAmI(whoami) = host
        .inventory(Action::WhoAmI {
            account_id: alice,
            route: direct_route(),
            auto_bind: false,
        })
        .await
        .unwrap()
    else {
        panic!("expected whoami receipt");
    };
    assert_eq!(whoami.remote_account.key, "remote-alice-real");
    assert_eq!(whoami.display_name.as_deref(), Some("Alice Real"));
    assert_eq!(whoami.handle.as_deref(), Some("@alice_real"));
    assert!(!whoami.bound);
    assert_eq!(host.get_account(alice).await.1, alice_rev);

    // Install a ScheduledPull rule with a 1-hour interval; manual credential update must wake it
    // immediately without waiting 3600s!
    host.set_rule(
        alice,
        COLLECTION_MEMBERSHIPS,
        0,
        ReconciliationMode::Conservative,
        None,
        Some(ScheduledPull {
            interval_secs: 3600,
            page_size: 50,
            route: direct_route(),
        }),
    )
    .await;
    // Wait for initial scheduled pull (next_pull_at_ms = now) to complete.
    let page_notify = state.lock().await.page_notify.clone();
    loop {
        let notified = page_notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if !state.lock().await.page_calls.is_empty() {
            break;
        }
        notified.await;
    }
    // Wait until the rule's next_pull_at_ms is pushed out to now + 3600s.
    loop {
        let Reply::Rule(r) = host
            .inventory(Action::GetRule {
                account_id: alice,
                collection: COLLECTION_MEMBERSHIPS.into(),
            })
            .await
            .unwrap()
        else {
            panic!("expected rule");
        };
        if r.next_pull_at_ms
            .is_some_and(|next| next > clock.now_ms() + 1_000_000)
        {
            break;
        }
        tokio::task::yield_now().await;
    }
    let pages_before_manual_update = state.lock().await.page_calls.len();
    // Advance only 5s (far short of 3600s interval) and manually update credentials.
    clock.advance_ms(5_000).await;
    let manual_wake = page_notify.notified();
    tokio::pin!(manual_wake);
    manual_wake.as_mut().enable();
    let cred_rev = host.save_credential(alice, cred_rev, "sid=alice-v2").await;
    assert_eq!(cred_rev, 2);
    // Inventory pull MUST wake immediately without advancing 3600s!
    if state.lock().await.page_calls.len() <= pages_before_manual_update {
        manual_wake.await;
    }
    assert!(
        state.lock().await.page_calls.len() > pages_before_manual_update,
        "manual put_credential must wake account_inventory pull immediately"
    );
    // Wait for the woken background Refresh+Apply cycle to finish before calling manual refresh.
    loop {
        let Reply::Rule(r) = host
            .inventory(Action::GetRule {
                account_id: alice,
                collection: COLLECTION_MEMBERSHIPS.into(),
            })
            .await
            .unwrap()
        else {
            panic!("expected rule");
        };
        if r.next_pull_at_ms
            .is_some_and(|next| next > clock.now_ms() + 1_000_000)
        {
            break;
        }
        tokio::task::yield_now().await;
    }

    // 1b. Silent rebind is REFUSED once account has inventory observations!
    {
        let mut s = state.lock().await;
        s.set_page(
            "remote-alice-real",
            COLLECTION_MEMBERSHIPS,
            vec![p::InventoryObservation::Follow {
                target: typed_ref("creator", "creator/alice-obs"),
                label: "Alice Obs".into(),
                target_handle: Some("alice_obs".into()),
            }],
            true,
        );
    }
    host.refresh_and_apply(alice, COLLECTION_MEMBERSHIPS).await;
    let pages_before_impostor = state.lock().await.page_calls.len();
    // Save impostor cookie (whose WhoAmI reports a DIFFERENT remote_id):
    // MUST fail closed with Conflict, refuse to rebind, mark that credential revision mismatched
    // (blocking execution and NOT waking schedulers), and recover when valid cookies are saved!
    let impostor_err = host
        .try_save_credential(alice, cred_rev, "sid=impostor")
        .await
        .unwrap_err();
    assert_eq!(impostor_err.code(), connectrpc::ErrorCode::Aborted);
    assert_eq!(
        host.get_account(alice).await.0.remote_id,
        "remote-alice-real",
        "account with observations must never be silently rebound"
    );
    let mismatched_status = host
        .management
        .store
        .credential_state(&alice.to_string())
        .await
        .unwrap();
    assert!(!mismatched_status.present);
    assert_eq!(mismatched_status.revision, cred_rev + 1);
    assert_eq!(
        mismatched_status.phase,
        CredentialPhase::Conflict,
        "mismatched credential revision must be marked Conflict/unready"
    );
    let err = host
        .inventory(Action::WhoAmI {
            account_id: alice,
            route: direct_route(),
            auto_bind: true,
        })
        .await
        .unwrap_err();
    assert_eq!(err.cause.code(), connectrpc::ErrorCode::Aborted);
    tokio::task::yield_now().await;
    assert_eq!(
        state.lock().await.page_calls.len(),
        pages_before_impostor,
        "mismatched credential must NOT wake scheduled inventory pull"
    );
    // Recover by saving valid Alice credentials at the next revision.
    let recovered_rev = host
        .save_credential(alice, mismatched_status.revision, "sid=alice-v2")
        .await;
    assert_eq!(recovered_rev, mismatched_status.revision + 1);
    let recovered_status = host
        .management
        .store
        .credential_state(&alice.to_string())
        .await
        .unwrap();
    assert!(recovered_status.present);
    assert_eq!(recovered_status.phase, CredentialPhase::Ready);

    // 1c. refresh_browser_credential auto-binds fresh account AND wakes inventory pull!
    let bob = host
        .create_account(PROVIDER, "placeholder-bob", "Bob")
        .await;
    let binding = host
        .management
        .prepare_browser_credential(&bob.to_string())
        .await
        .unwrap();
    let real_now = trove_browser_contract::unix_ms().unwrap();
    let req = RefreshBrowserCredentialRequest {
        account_id: bob.to_string(),
        expected_node_id: binding.node_id.clone(),
        expected_account_revision: binding.account_revision,
        expected_credential_revision: binding.credential.revision,
        refresh_json: serde_json::to_vec(&json!({
            "version": 1,
            "request_id": id(),
            "session_id": id(),
            "provider": PROVIDER,
            "rule_ref": decl.rule_ref(ARTIFACT).unwrap(),
            "origin": ORIGIN,
            "captured_at_ms": real_now,
            "expires_at_ms": real_now + 60_000,
            "materials": [
                { "id": "cookie", "value": { "kind": "text", "value": "sid=bob-browser" } }
            ]
        }))
        .unwrap(),
        ..Default::default()
    };
    let refreshed = host
        .management
        .refresh_browser_credential(req)
        .await
        .unwrap();
    assert_eq!(refreshed.revision, 1);
    assert_eq!(
        host.get_account(bob).await.0.remote_id,
        "remote-bob-real",
        "refresh_browser_credential must auto-bind remote_id via WhoAmI"
    );

    // Install a 1-hour ScheduledPull rule on Bob, wait for its initial pull to complete,
    // then advance only 5s and call refresh_browser_credential again -> MUST wake pull immediately!
    host.set_rule(
        bob,
        COLLECTION_MEMBERSHIPS,
        0,
        ReconciliationMode::Conservative,
        None,
        Some(ScheduledPull {
            interval_secs: 3600,
            page_size: 50,
            route: direct_route(),
        }),
    )
    .await;
    loop {
        let Reply::Rule(r) = host
            .inventory(Action::GetRule {
                account_id: bob,
                collection: COLLECTION_MEMBERSHIPS.into(),
            })
            .await
            .unwrap()
        else {
            panic!("expected rule");
        };
        if r.next_pull_at_ms
            .is_some_and(|next| next > clock.now_ms() + 1_000_000)
        {
            break;
        }
        tokio::task::yield_now().await;
    }
    let pages_before_browser = state
        .lock()
        .await
        .page_calls
        .iter()
        .filter(|(acc, _)| acc == "remote-bob-real")
        .count();
    clock.advance_ms(5_000).await;
    let binding2 = host
        .management
        .prepare_browser_credential(&bob.to_string())
        .await
        .unwrap();
    let real_now2 = trove_browser_contract::unix_ms().unwrap();
    let req2 = RefreshBrowserCredentialRequest {
        account_id: bob.to_string(),
        expected_node_id: binding2.node_id.clone(),
        expected_account_revision: binding2.account_revision,
        expected_credential_revision: binding2.credential.revision,
        refresh_json: serde_json::to_vec(&json!({
            "version": 1,
            "request_id": id(),
            "session_id": id(),
            "provider": PROVIDER,
            "rule_ref": decl.rule_ref(ARTIFACT).unwrap(),
            "origin": ORIGIN,
            "captured_at_ms": real_now2,
            "expires_at_ms": real_now2 + 60_000,
            "materials": [
                { "id": "cookie", "value": { "kind": "text", "value": "sid=bob-browser-v2" } }
            ]
        }))
        .unwrap(),
        ..Default::default()
    };
    let browser_wake = page_notify.notified();
    tokio::pin!(browser_wake);
    browser_wake.as_mut().enable();
    let refreshed2 = host
        .management
        .refresh_browser_credential(req2)
        .await
        .unwrap();
    assert_eq!(refreshed2.revision, 2);
    if state
        .lock()
        .await
        .page_calls
        .iter()
        .filter(|(acc, _)| acc == "remote-bob-real")
        .count()
        <= pages_before_browser
    {
        browser_wake.await;
    }
    assert!(
        state
            .lock()
            .await
            .page_calls
            .iter()
            .filter(|(acc, _)| acc == "remote-bob-real")
            .count()
            > pages_before_browser,
        "refresh_browser_credential must wake account_inventory pull immediately"
    );

    // 1d. Legacy plugin (`whoami: false`): put_credential succeeds without calling WhoAmI;
    // explicit Action::WhoAmI fails cleanly with InvalidArgument.
    let legacy = host
        .create_account(LEGACY_PROVIDER, "legacy-remote", "Legacy")
        .await;
    host.save_credential(legacy, 0, "sid=legacy").await;
    assert_eq!(legacy_state.lock().await.whoami_calls, 0);
    let err = host
        .inventory(Action::WhoAmI {
            account_id: legacy,
            route: direct_route(),
            auto_bind: true,
        })
        .await
        .unwrap_err();
    assert_eq!(err.cause.code(), connectrpc::ErrorCode::InvalidArgument);

    let (_root, url) = host.close().await;
    check_offline_url(&url).await;
}

/// 2. §5.5 Row 1 + §3.1 Mirror cascade pause + cross-account shared Catalog Item isolation.
#[tokio::test(start_paused = true)]
async fn w3a_mirror_cascade_pause_and_cross_account_shared_catalog() {
    let clock = VirtualClock::new(base_time_ms());
    let mut host = VirtualHost::open(clock.clone()).await;
    let state = Arc::new(Mutex::new(MockState::new(PROVIDER, ARTIFACT, true)));
    host.attach_provider(state.clone(), None).await;

    let acc_a = host.create_account(PROVIDER, "remote-a", "Account A").await;
    let acc_b = host.create_account(PROVIDER, "remote-b", "Account B").await;
    host.save_credential(acc_a, 0, "sid=a").await;
    host.save_credential(acc_b, 0, "sid=b").await;
    {
        let mut s = state.lock().await;
        s.whoami_by_cookie.insert(
            "sid=a".into(),
            p::AccountIdentity {
                remote_account: typed_ref("account", "remote-a"),
                display_name: None,
                handle: None,
            },
        );
        s.whoami_by_cookie.insert(
            "sid=b".into(),
            p::AccountIdentity {
                remote_account: typed_ref("account", "remote-b"),
                display_name: None,
                handle: None,
            },
        );
    }

    let cycle = clock.now_ms() + 4 * 60 * 60 * 1000;
    let shared_target = "creator/shared";

    // A creates the Catalog subscription for creator/shared via Mirror rule.
    host.set_rule(
        acc_a,
        COLLECTION_MEMBERSHIPS,
        0,
        ReconciliationMode::Mirror,
        None,
        None,
    )
    .await;
    host.set_rule(
        acc_b,
        COLLECTION_MEMBERSHIPS,
        0,
        ReconciliationMode::Mirror,
        Some(AutoCancelPolicy {
            enabled: true,
            target_overrides: BTreeMap::new(),
            route: direct_route(),
            reason_id: None,
            anti_renewal_priority: false,
        }),
        None,
    )
    .await;

    let mem_a = active_membership(shared_target, "p-a", "Plan A", Some(cycle), None, false);
    let mem_b_end = active_membership(
        shared_target,
        "p-end",
        "Plan B End",
        Some(cycle),
        None,
        false,
    );
    let mem_b_keep = active_membership(
        shared_target,
        "p-keep",
        "Plan B Keep",
        Some(cycle),
        None,
        false,
    );
    {
        let mut s = state.lock().await;
        s.set_page(
            "remote-a",
            COLLECTION_MEMBERSHIPS,
            vec![p::InventoryObservation::Membership {
                membership: mem_a.clone(),
            }],
            true,
        );
        s.set_page(
            "remote-b",
            COLLECTION_MEMBERSHIPS,
            vec![
                p::InventoryObservation::Membership {
                    membership: mem_b_end.clone(),
                },
                p::InventoryObservation::Membership {
                    membership: mem_b_keep.clone(),
                },
            ],
            true,
        );
        s.set_review(
            "remote-b",
            shared_target,
            "p-end",
            Some(make_terms(
                mem_b_end.clone(),
                p::CancellationEffect::EndAccessImmediately,
                vec![],
                "$10",
            )),
        );
        s.set_review(
            "remote-b",
            shared_target,
            "p-keep",
            Some(make_terms(
                mem_b_keep.clone(),
                p::CancellationEffect::KeepAccessUntilExpiry,
                vec![],
                "$10",
            )),
        );
        s.push_discover(
            shared_target,
            DiscoverStep::Publish {
                items: vec![MockMedia::new(shared_target, "post-a-1")],
                checkpoint: b"cp-a-1".to_vec(),
            },
        );
    }

    host.refresh_and_apply(acc_a, COLLECTION_MEMBERSHIPS).await;
    let Reply::Associations(a_assocs) = host
        .inventory(Action::ListAssociations {
            account_id: acc_a,
            collection: COLLECTION_MEMBERSHIPS.into(),
        })
        .await
        .unwrap()
    else {
        panic!("expected associations");
    };
    assert_eq!(a_assocs.len(), 1);
    assert_eq!(
        a_assocs[0].ownership,
        InventoryAssociationOwnership::RuleCreated
    );
    assert!(!a_assocs[0].conflict);
    let shared_item_id = a_assocs[0].item_id.clone();

    // Let Account A run a real pull and get durable receipts on shared_item_id.
    host.defer_periodic_checks(acc_a, COLLECTION_MEMBERSHIPS, cycle + 86_400_000)
        .await;
    host.management.start_scheduler(SPACE);
    let lib = host.library();
    let item_a = lib
        .catalog()
        .subscription(shared_item_id.clone())
        .await
        .unwrap();
    let caps = mock_target_caps();
    let run_a = host
        .management
        .store
        .admit_subscription_with_options(
            SPACE,
            &item_a,
            ARTIFACT,
            None,
            Some(&caps),
            clock.now_ms(),
            true,
        )
        .await
        .unwrap()
        .unwrap();
    host.management.store.schedule_changed.notify_one();
    host.wait_for_run_finished(&shared_item_id, &run_a.command_id)
        .await;

    // Now B applies inventory referencing the SAME creator -> conflict flagged on B!
    host.refresh_and_apply(acc_b, COLLECTION_MEMBERSHIPS).await;
    let Reply::Associations(b_assocs) = host
        .inventory(Action::ListAssociations {
            account_id: acc_b,
            collection: COLLECTION_MEMBERSHIPS.into(),
        })
        .await
        .unwrap()
    else {
        panic!("expected b associations");
    };
    assert_eq!(b_assocs.len(), 1);
    assert!(
        b_assocs[0].conflict,
        "B sharing A's Catalog item must be marked conflict"
    );
    // B's conflict prevents automatic auto-cancel reservation AND explicit ReserveAutoCancel!
    assert!(host.list_auto_cancels(acc_b).await.is_empty());
    for (plan_key, _effect) in [
        ("p-end", p::CancellationEffect::EndAccessImmediately),
        ("p-keep", p::CancellationEffect::KeepAccessUntilExpiry),
    ] {
        let err = host
            .inventory(Action::ReserveAutoCancel {
                account_id: acc_b,
                workspace_id: SPACE.into(),
                collection: Some(COLLECTION_MEMBERSHIPS.into()),
                key: membership_key(shared_target, plan_key),
                route: direct_route(),
                reason_id: None,
                anti_renewal_priority: false,
            })
            .await
            .unwrap_err();
        assert_eq!(err.cause.code(), connectrpc::ErrorCode::Aborted);
    }

    // Even if a pre-existing reservation for B tried to settle using A's Catalog item / receipts,
    // B CANNOT use A's receipts -> external cancel == 0!
    for effect in [
        p::CancellationEffect::EndAccessImmediately,
        p::CancellationEffect::KeepAccessUntilExpiry,
    ] {
        let plan_key = match effect {
            p::CancellationEffect::EndAccessImmediately => "p-end",
            p::CancellationEffect::KeepAccessUntilExpiry => "p-keep",
        };
        let terms = state
            .lock()
            .await
            .reviews
            .get(&("remote-b".into(), shared_target.into(), plan_key.into()))
            .cloned()
            .flatten()
            .unwrap();
        let synthetic_res = InventoryAutoCancelReservation {
            version: 1,
            workspace_id: SPACE.into(),
            account_id: acc_b.to_string(),
            provider_id: PROVIDER.into(),
            artifact: ARTIFACT.into(),
            remote_account_key: "remote-b".into(),
            target_key: shared_target.into(),
            plan_key: plan_key.into(),
            billing_cycle_at_ms: cycle,
            credential_revision: 1,
            account_revision: Some(1),
            collection: Some(COLLECTION_MEMBERSHIPS.into()),
            membership_key: Some(membership_key(shared_target, plan_key)),
            route: Some(direct_route()),
            subscription_item_id: Some(shared_item_id.clone()),
            expected_config_fingerprint: Some(
                item_a.subscription.security_config_fingerprint().unwrap(),
            ),
            frozen_execution_node_id: Some(host.management.store.node_id.clone()),
            cancellation_effect: Some(
                crate::account_inventory::auto_cancel::effect_name(effect).into(),
            ),
            terms_summary: Some(crate::account_inventory::auto_cancel::terms_summary(&terms)),
            pull_command_ids: vec![run_a.command_id.clone()],
            state: AutoCancelState::Pulling,
            ..Default::default()
        };
        let tx = host.management.store.begin().await.unwrap();
        crate::store::records::upsert_inventory_auto_cancel_in(&tx, SPACE, &synthetic_res)
            .await
            .unwrap();
        tx.commit().await.unwrap();
    }
    clock.advance_to(cycle - AUTO_CANCEL_LEAD_MS).await;
    host.management
        .run_auto_cancel_tick(Some(acc_b))
        .await
        .unwrap();
    assert_eq!(
        state.lock().await.cancel_calls.len(),
        0,
        "B must NEVER cancel using A's Catalog item or receipts"
    );
    for res in host.list_auto_cancels(acc_b).await {
        assert_eq!(res.state, AutoCancelState::Alerted);
    }

    // B unlinks under Mirror (complete inventory removes creator/shared) -> A's subscription MUST stay enabled!
    state
        .lock()
        .await
        .set_page("remote-b", COLLECTION_MEMBERSHIPS, Vec::new(), true);
    host.refresh_and_apply(acc_b, COLLECTION_MEMBERSHIPS).await;
    let item_a_after_b_unlink = lib
        .catalog()
        .subscription(shared_item_id.clone())
        .await
        .unwrap();
    assert!(
        item_a_after_b_unlink.subscription.config.enabled,
        "B unlinking Mirror must leave A's subscription intact and enabled"
    );

    // Mirror Case (a): Manual (`Reused`) subscription -> complete removal unlinks ONLY, stays enabled!
    let manual_target = "creator/manual";
    let manual_item = lib
        .catalog()
        .ensure_subscription(
            id(),
            SubscriptionDraft {
                kind: SubscriptionKind::PublicIdentity,
                title: "Manual Creator".into(),
                external_id: ExternalId {
                    namespace: format!("{PROVIDER}:creator"),
                    value: manual_target.into(),
                },
                source_provider: PROVIDER.into(),
                config: SubscriptionConfig {
                    enabled: true,
                    interval_secs: 3600,
                    manual_only: false,
                    account_ref: Some(acc_a.to_string()),
                    execution_node_id: host.management.store.node_id.clone(),
                    route_policy: SubscriptionRoute::Direct,
                    parent_item_id: None,
                    initial_window: None,
                    filters: SubscriptionFilters::default(),
                },
            },
        )
        .await
        .unwrap();
    state.lock().await.set_page(
        "remote-a",
        COLLECTION_MEMBERSHIPS,
        vec![
            p::InventoryObservation::Membership {
                membership: mem_a.clone(),
            },
            p::InventoryObservation::Follow {
                target: typed_ref("creator", manual_target),
                label: "Manual".into(),
                target_handle: None,
            },
        ],
        true,
    );
    host.refresh_and_apply(acc_a, COLLECTION_MEMBERSHIPS).await;
    state.lock().await.set_page(
        "remote-a",
        COLLECTION_MEMBERSHIPS,
        vec![p::InventoryObservation::Membership {
            membership: mem_a.clone(),
        }],
        true,
    );
    host.refresh_and_apply(acc_a, COLLECTION_MEMBERSHIPS).await;
    assert!(
        lib.catalog()
            .subscription(manual_item.item_id.clone())
            .await
            .unwrap()
            .subscription
            .config
            .enabled,
        "manual (Reused) subscription must only unlink, never pause"
    );

    // Mirror Case (b): Two valid associations (`memberships` + `following`) on acc_a pointing to
    // creator/two-bind -> removing from `following` keeps it enabled; removing last binding pauses & drains!
    let two_target = "creator/two-bind";
    // Queue the pre-barrier BEFORE exposing `two_target` to the live background scheduler so
    // an early background admission blocks deterministically instead of completing with the mock
    // default checkpoint or advancing `next_check_at_ms` past Case (e).
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let entered_wait = entered.notified();
    tokio::pin!(entered_wait);
    entered_wait.as_mut().enable();
    state.lock().await.push_discover(
        two_target,
        DiscoverStep::Block {
            entered: entered.clone(),
            release: release.clone(),
            then: Box::new(DiscoverStep::Publish {
                items: Vec::new(),
                checkpoint: b"cp-two".to_vec(),
            }),
        },
    );
    host.set_rule(
        acc_a,
        COLLECTION_FOLLOWING,
        0,
        ReconciliationMode::Mirror,
        None,
        None,
    )
    .await;
    state.lock().await.set_page(
        "remote-a",
        COLLECTION_MEMBERSHIPS,
        vec![
            p::InventoryObservation::Membership {
                membership: mem_a.clone(),
            },
            p::InventoryObservation::Follow {
                target: typed_ref("creator", two_target),
                label: "Two Bind".into(),
                target_handle: None,
            },
        ],
        true,
    );
    state.lock().await.set_page(
        "remote-a",
        COLLECTION_FOLLOWING,
        vec![p::InventoryObservation::Follow {
            target: typed_ref("creator", two_target),
            label: "Two Bind".into(),
            target_handle: None,
        }],
        true,
    );
    host.refresh_and_apply(acc_a, COLLECTION_MEMBERSHIPS).await;
    host.refresh_and_apply(acc_a, COLLECTION_FOLLOWING).await;
    let Reply::Associations(m_assocs) = host
        .inventory(Action::ListAssociations {
            account_id: acc_a,
            collection: COLLECTION_MEMBERSHIPS.into(),
        })
        .await
        .unwrap()
    else {
        panic!("expected associations");
    };
    let two_item_id = m_assocs
        .iter()
        .find(|a| a.target_key == two_target)
        .unwrap()
        .item_id
        .clone();

    // Remove from `following` only -> still bound by `memberships` -> stays enabled!
    state
        .lock()
        .await
        .set_page("remote-a", COLLECTION_FOLLOWING, Vec::new(), true);
    host.refresh_and_apply(acc_a, COLLECTION_FOLLOWING).await;
    assert!(
        lib.catalog()
            .subscription(two_item_id.clone())
            .await
            .unwrap()
            .subscription
            .config
            .enabled,
        "other valid association must prevent Mirror pause"
    );

    // Mirror Case (d): Incomplete inventory omits creator/two-bind -> retains association & stays enabled!
    state.lock().await.set_page(
        "remote-a",
        COLLECTION_MEMBERSHIPS,
        vec![p::InventoryObservation::Membership {
            membership: mem_a.clone(),
        }],
        false, // INCOMPLETE!
    );
    host.refresh_and_apply(acc_a, COLLECTION_MEMBERSHIPS).await;
    let Reply::Associations(still_bound) = host
        .inventory(Action::ListAssociations {
            account_id: acc_a,
            collection: COLLECTION_MEMBERSHIPS.into(),
        })
        .await
        .unwrap()
    else {
        panic!("expected associations");
    };
    assert!(
        still_bound.iter().any(|a| a.target_key == two_target),
        "incomplete inventory must retain existing associations"
    );
    assert!(
        lib.catalog()
            .subscription(two_item_id.clone())
            .await
            .unwrap()
            .subscription
            .config
            .enabled
    );

    // Mirror Case (e): Ensure `creator/two-bind` is actively blocked in-flight (whether
    // admitted by the background scheduler or explicitly below), then remove the LAST valid
    // `RuleCreated` binding in a complete snapshot -> MUST pause by revision AND drain active job!
    let two_item = lib
        .catalog()
        .subscription(two_item_id.clone())
        .await
        .unwrap();
    host.management
        .store
        .observe_subscription(SPACE, &two_item, clock.now_ms())
        .await
        .unwrap();
    let admitted = host
        .management
        .store
        .admit_subscription_with_options(
            SPACE,
            &two_item,
            ARTIFACT,
            None,
            Some(&caps),
            clock.now_ms(),
            true,
        )
        .await
        .unwrap();
    host.management.store.schedule_changed.notify_one();
    // Wait for the pre-barrier before querying active runs so an `account_blocker` contention
    // with `manual_item` or a scheduler race can never observe an empty/finished run list.
    entered_wait.await;
    let active_cmd_id = if let Some(run) = admitted {
        run.command_id
    } else {
        let hist = host
            .management
            .list_subscription_runs(SubscriptionHistoryRequest {
                key: Some(SubscriptionKey {
                    workspace_id: SPACE.into(),
                    item_id: two_item_id.clone(),
                    ..Default::default()
                })
                .into(),
                limit: 10,
                ..Default::default()
            })
            .await
            .unwrap();
        hist.runs
            .into_iter()
            .find(|r| r.finished_at_ms.is_none())
            .expect("expected active subscription run")
            .command_id
    };

    state.lock().await.set_page(
        "remote-a",
        COLLECTION_MEMBERSHIPS,
        vec![p::InventoryObservation::Membership {
            membership: mem_a.clone(),
        }],
        true, // COMPLETE!
    );
    host.refresh_and_apply(acc_a, COLLECTION_MEMBERSHIPS).await;
    let paused = lib
        .catalog()
        .subscription(two_item_id.clone())
        .await
        .unwrap();
    assert!(
        !paused.subscription.config.enabled,
        "removing last valid RuleCreated binding must cascade pause subscription"
    );
    let finished = host
        .wait_for_run_finished(&two_item_id, &active_cmd_id)
        .await;
    assert_ne!(
        finished.state, "running",
        "active job must be drained on Mirror pause"
    );

    // Mirror Case (c): User-modified subscription (`revision` bumped) -> complete removal unlinks ONLY!
    let user_mod_target = "creator/user-mod";
    state.lock().await.set_page(
        "remote-a",
        COLLECTION_MEMBERSHIPS,
        vec![
            p::InventoryObservation::Membership {
                membership: mem_a.clone(),
            },
            p::InventoryObservation::Follow {
                target: typed_ref("creator", user_mod_target),
                label: "User Mod".into(),
                target_handle: None,
            },
        ],
        true,
    );
    host.refresh_and_apply(acc_a, COLLECTION_MEMBERSHIPS).await;
    let Reply::Associations(assocs) = host
        .inventory(Action::ListAssociations {
            account_id: acc_a,
            collection: COLLECTION_MEMBERSHIPS.into(),
        })
        .await
        .unwrap()
    else {
        panic!("expected associations");
    };
    let user_mod_id = assocs
        .iter()
        .find(|a| a.target_key == user_mod_target)
        .unwrap()
        .item_id
        .clone();
    let user_mod_item = lib
        .catalog()
        .subscription(user_mod_id.clone())
        .await
        .unwrap();
    let mut edited_cfg = user_mod_item.subscription.config.clone();
    edited_cfg.interval_secs = 7200;
    lib.catalog()
        .update_subscription(
            id(),
            user_mod_id.clone(),
            user_mod_item.revision,
            edited_cfg,
            false,
        )
        .await
        .unwrap();

    state.lock().await.set_page(
        "remote-a",
        COLLECTION_MEMBERSHIPS,
        vec![p::InventoryObservation::Membership { membership: mem_a }],
        true,
    );
    host.refresh_and_apply(acc_a, COLLECTION_MEMBERSHIPS).await;
    assert!(
        lib.catalog()
            .subscription(user_mod_id)
            .await
            .unwrap()
            .subscription
            .config
            .enabled,
        "user-modified subscription (revision changed) must only unlink, never pause"
    );

    let (_root, url) = host.close().await;
    check_offline_url(&url).await;
}

/// 3. §3.4 item 1: Auto-cancel reservation eligibility, charge-time selection, and deduplication.
#[tokio::test(start_paused = true)]
async fn w3a_auto_cancel_reservation_eligibility_and_charge_time() {
    let clock = VirtualClock::new(base_time_ms());
    let mut host = VirtualHost::open(clock.clone()).await;
    let state = Arc::new(Mutex::new(MockState::new(PROVIDER, ARTIFACT, true)));
    host.attach_provider(state.clone(), None).await;

    let acc = host.create_account(PROVIDER, "remote-elig", "Elig").await;
    host.save_credential(acc, 0, "sid=elig").await;
    host.set_rule(
        acc,
        COLLECTION_MEMBERSHIPS,
        0,
        ReconciliationMode::Conservative,
        Some(AutoCancelPolicy {
            enabled: true,
            target_overrides: BTreeMap::new(),
            route: direct_route(),
            reason_id: Some("too_expensive".into()),
            anti_renewal_priority: false,
        }),
        None,
    )
    .await;

    let now = clock.now_ms();
    let t_renew = now + 5 * 60 * 60 * 1000;
    let t_exp = now + 6 * 60 * 60 * 1000;

    // 1. Eligible: prefers renews_at_ms over expires_at_ms.
    let m_prefer = active_membership(
        "creator/prefer",
        "plan-1",
        "Prefer Renews",
        Some(t_renew),
        Some(t_exp),
        true,
    );
    // 2. Eligible: renews_at_ms == None, expires_at_ms == Some(t_exp), expires_at_is_charge_time == true.
    let m_exp_ok = active_membership(
        "creator/exp-ok",
        "plan-2",
        "Expiry Is Charge",
        None,
        Some(t_exp),
        true,
    );
    // 3. Ineligible: expires_at_is_charge_time == false and no renews_at_ms.
    let m_exp_no = active_membership(
        "creator/exp-no",
        "plan-3",
        "Expiry Not Charge",
        None,
        Some(t_exp),
        false,
    );
    // 4. Ineligible: unpaid.
    let mut m_unpaid = active_membership(
        "creator/unpaid",
        "plan-4",
        "Unpaid",
        Some(t_renew),
        None,
        false,
    );
    m_unpaid.paid = Some(false);
    // 5. Ineligible: renews == Some(false).
    let mut m_no_renew = active_membership(
        "creator/norenew",
        "plan-5",
        "NoRenew",
        Some(t_renew),
        None,
        false,
    );
    m_no_renew.renews = Some(false);
    // 6. Ineligible: past timestamp.
    let m_past = active_membership(
        "creator/past",
        "plan-6",
        "Past",
        Some(now - 1000),
        None,
        false,
    );

    {
        let mut s = state.lock().await;
        s.set_page(
            "remote-elig",
            COLLECTION_MEMBERSHIPS,
            vec![
                p::InventoryObservation::Membership {
                    membership: m_prefer.clone(),
                },
                p::InventoryObservation::Membership {
                    membership: m_exp_ok.clone(),
                },
                p::InventoryObservation::Membership {
                    membership: m_exp_no.clone(),
                },
                p::InventoryObservation::Membership {
                    membership: m_unpaid.clone(),
                },
                p::InventoryObservation::Membership {
                    membership: m_no_renew.clone(),
                },
                p::InventoryObservation::Membership {
                    membership: m_past.clone(),
                },
            ],
            true,
        );
        let reasons = vec![reason("too_expensive", "Too expensive")];
        s.set_review(
            "remote-elig",
            "creator/prefer",
            "plan-1",
            Some(make_terms(
                m_prefer.clone(),
                p::CancellationEffect::KeepAccessUntilExpiry,
                reasons.clone(),
                "$15",
            )),
        );
        s.set_review(
            "remote-elig",
            "creator/exp-ok",
            "plan-2",
            Some(make_terms(
                m_exp_ok.clone(),
                p::CancellationEffect::EndAccessImmediately,
                reasons,
                "$20",
            )),
        );
    }

    host.refresh_and_apply(acc, COLLECTION_MEMBERSHIPS).await;
    let list = host.list_auto_cancels(acc).await;
    assert_eq!(
        list.len(),
        2,
        "only the 2 eligible memberships may create reservations"
    );

    let r_prefer = list
        .iter()
        .find(|r| r.target_key == "creator/prefer")
        .unwrap();
    assert_eq!(
        r_prefer.billing_cycle_at_ms, t_renew,
        "must prefer renews_at_ms"
    );
    assert_eq!(r_prefer.reason_id.as_deref(), Some("too_expensive"));
    assert_eq!(
        r_prefer.cancellation_effect.as_deref(),
        Some("keep_access_until_expiry")
    );
    assert!(!r_prefer.anti_renewal_priority);
    assert_eq!(r_prefer.state, AutoCancelState::Scheduled);
    assert!(r_prefer.terms_summary.is_some());

    let r_exp = list
        .iter()
        .find(|r| r.target_key == "creator/exp-ok")
        .unwrap();
    assert_eq!(
        r_exp.billing_cycle_at_ms, t_exp,
        "must use expires_at_ms when confirmed as charge time"
    );
    assert_eq!(
        r_exp.cancellation_effect.as_deref(),
        Some("end_access_immediately")
    );

    // Re-applying identical inventory must NOT create duplicate reservations or re-call Review.
    let reviews_before = state.lock().await.review_calls;
    host.refresh_and_apply(acc, COLLECTION_MEMBERSHIPS).await;
    assert_eq!(state.lock().await.review_calls, reviews_before);
    assert_eq!(host.list_auto_cancels(acc).await.len(), 2);

    let (_root, url) = host.close().await;
    check_offline_url(&url).await;
}

#[tokio::test(start_paused = true)]
async fn w3a_auto_cancel_blocked_retry_keeps_the_admitted_batch_baseline() {
    use crate::account_inventory::auto_cancel::progress_signature;
    use weft_ingest::jobs::SkipReason;

    let clock = VirtualClock::new(base_time_ms());
    let cycle = clock.now_ms() + 2 * AUTO_CANCEL_LEAD_MS;
    let mut host = VirtualHost::open(clock.clone()).await;
    let target = "creator/settlement";
    let peer = "creator/ordinary";
    let deleted = MockMedia::new(target, "deleted");
    let checkpoint = b"unchanged".to_vec();
    let mut provider = MockState::new(PROVIDER, ARTIFACT, true);
    let membership = active_membership(target, "plan", "Monthly", Some(cycle), None, false);
    provider.set_review(
        "remote",
        target,
        "plan",
        Some(make_terms(
            membership.clone(),
            p::CancellationEffect::KeepAccessUntilExpiry,
            vec![],
            "$12",
        )),
    );
    provider.set_page(
        "remote",
        COLLECTION_MEMBERSHIPS,
        vec![
            p::InventoryObservation::Membership { membership },
            p::InventoryObservation::Membership {
                membership: active_membership(peer, "other", "Monthly", None, None, false),
            },
        ],
        true,
    );
    provider.push_discover(
        target,
        DiscoverStep::Publish {
            items: vec![deleted.clone()],
            checkpoint: checkpoint.clone(),
        },
    );
    provider.push_discover(
        target,
        DiscoverStep::FulfillOfferedRetries {
            checkpoint: checkpoint.clone(),
            extra_items: Vec::new(),
            drop_unseen: BTreeSet::new(),
        },
    );
    let state = Arc::new(Mutex::new(provider));
    host.attach_provider(state.clone(), None).await;
    let account = host.create_account(PROVIDER, "remote", "Settlement").await;
    host.save_credential(account, 0, "sid=settlement").await;
    host.set_rule(
        account,
        COLLECTION_MEMBERSHIPS,
        0,
        ReconciliationMode::Conservative,
        Some(AutoCancelPolicy {
            enabled: true,
            target_overrides: BTreeMap::new(),
            route: direct_route(),
            reason_id: None,
            anti_renewal_priority: false,
        }),
        None,
    )
    .await;
    host.refresh_and_apply(account, COLLECTION_MEMBERSHIPS)
        .await;
    host.defer_periodic_checks(account, COLLECTION_MEMBERSHIPS, cycle)
        .await;
    let m = &host.management;
    let store = &m.store;
    let subscription = async |name: &str| {
        let association = store
            .find_valid_auto_cancel_association(
                SPACE,
                PROVIDER,
                &account.to_string(),
                Some(COLLECTION_MEMBERSHIPS),
                name,
            )
            .await
            .unwrap()
            .unwrap();
        host.library()
            .catalog()
            .subscription(association.item_id)
            .await
            .unwrap()
    };
    let item = subscription(target).await;
    let other = subscription(peer).await;
    let key = SubscriptionKey {
        workspace_id: SPACE.into(),
        item_id: item.item_id.clone(),
        ..Default::default()
    };
    let retries = vec![deleted.id.clone(), "pending".to_owned()];
    store
        .seed_subscription(
            &key,
            &item.subscription.config.filters,
            SeedSubscriptionRuntimeRequest {
                checkpoint: checkpoint.clone(),
                retry_keys: retries.clone(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    suppress_expired_member(m, &deleted, clock.now_ms()).await;

    // Drive the scheduler explicitly so the peer owns the account across two billing ticks.
    // Run the nested subscription check in a spawned task to keep its debug polling stack
    // off this test function's frame on default 2 MiB Rust test threads.
    let tick = async || {
        Box::pin(m.run_auto_cancel_tick(Some(account)))
            .await
            .unwrap()
    };
    let check = async |id: &str| {
        let m = m.clone();
        let id = id.to_owned();
        tokio::spawn(async move { m.check_subscription_for_test(SPACE, &id).await })
            .await
            .unwrap()
            .unwrap()
    };
    let runtime = async || m.get_subscription(key.clone()).await.unwrap().runtime;
    let reservation = async || host.list_auto_cancels(account).await.remove(0);
    clock.advance_to(cycle - AUTO_CANCEL_LEAD_MS).await;
    assert_eq!(tick().await.pulls_triggered, 1);
    let first = reservation().await;
    assert_eq!(first.state, AutoCancelState::Pulling);
    assert_eq!(first.pull_last_progress_at_ms, Some(clock.now_ms()));
    assert_eq!(
        first.pull_last_progress_signature,
        Some(progress_signature(&checkpoint, &retries))
    );
    check(&item.item_id).await;
    let history = store.subscription_history(&key, "", 1, true).await.unwrap();
    let run = &history.runs[0];
    assert_eq!(run.command_id, first.pull_command_ids[0]);
    assert_eq!(run.state, "completed");
    assert_eq!((run.published, run.skipped), (0, 1));
    assert_eq!(run.previous_checkpoint, checkpoint);
    assert_eq!(run.committed_checkpoint, checkpoint);
    let skips = crate::skips::from_wire(run.skipped, &run.skip_counts).unwrap();
    assert!(
        skips
            .iter()
            .any(|(_, reason, count)| reason == SkipReason::Suppressed && count == 1)
    );
    let remaining = runtime().await.retry_keys.clone();
    assert_eq!(remaining, ["pending"]);

    store
        .admit_subscription_with_options(
            SPACE,
            &other,
            ARTIFACT,
            None,
            Some(&mock_target_caps()),
            clock.now_ms(),
            true,
        )
        .await
        .unwrap()
        .unwrap();
    for _ in 0..2 {
        clock.advance_ms(1_000).await;
        let report = tick().await;
        assert_eq!(report.checked, 1);
        assert_eq!((report.pulls_triggered, report.alerted), (0, 0));
        assert_eq!(reservation().await, first);
        assert!(state.lock().await.cancel_calls.is_empty());
    }
    check(&other.item_id).await;
    clock.advance_ms(1_000).await;
    assert_eq!(tick().await.pulls_triggered, 1);
    let next = reservation().await;
    assert_eq!(next.pull_command_ids.len(), 2);
    assert_eq!(next.pull_command_ids[0], first.pull_command_ids[0]);
    assert_ne!(next.pull_command_ids[0], next.pull_command_ids[1]);
    assert_eq!(
        next.pull_last_progress_signature,
        Some(progress_signature(&checkpoint, &remaining))
    );
    assert_eq!(next.pull_last_progress_at_ms, Some(clock.now_ms()));
    check(&item.item_id).await;
    assert!(runtime().await.retry_keys.is_empty());
    assert_eq!(tick().await.cancels_sent, 1);
    assert_eq!(reservation().await.state, AutoCancelState::Completed);
    assert_eq!(state.lock().await.cancel_calls.len(), 1);
    let (_root, url) = host.close().await;
    check_offline_url(&url).await;
}

async fn suppress_expired_member(m: &Management, deleted: &MockMedia, expires_at_ms: i64) {
    use trove_core::library::catalog::projection::PublicationMetadata;

    let metadata = PublicationMetadata::parse(&deleted.to_target().public_metadata).unwrap();
    let mut export = m
        .store
        .export_active_deletion_suppressions(SPACE)
        .await
        .unwrap();
    export.entries.push(crate::ActiveDeletionSuppression {
        trash_id: id(),
        workspace_id: SPACE.into(),
        operator: "library-owner".into(),
        command_id: id(),
        deletion_revision: 1,
        trashed_at_ms: expires_at_ms - crate::recently_deleted::RETENTION_MS,
        expires_at_ms,
        state: crate::DeletionSuppressionState::Expired,
        member_class: crate::ExportedMemberClass::Platform,
        source_member_key: metadata
            .member_external_id(PROVIDER)
            .unwrap()
            .key()
            .unwrap(),
        scope: crate::SuppressionScope::WholeMember,
        deleted_variant_key: metadata.variant_key().into(),
        source_work_key: None,
        member: crate::ExportedTrashMember {
            work_id: id(),
            artifact_id: id(),
            binding_id: id(),
            file_id: id(),
            file_hash: blake3::hash(&deleted.body).to_hex().to_string(),
            file_size: deleted.body.len() as u64,
            file_media_type: "application/octet-stream".into(),
        },
        origin: None,
    });
    export.content_digest = export.compute_digest().unwrap();
    m.replay_deletion_suppressions(&export).await.unwrap();
}

/// 4. §5.5 Row 2: Settlement gates across BOTH `EndAccessImmediately` and `KeepAccessUntilExpiry`.
/// Covers: completed with `unseen` retry key, retry queue exceeding single context budget
/// (batched drain re-verifying identity), pending Catalog projection / invalid projection,
/// old pre-T-2h job receipt, backfill/preview runs, and `head_only`.
#[tokio::test(start_paused = true)]
async fn w3a_auto_cancel_settlement_gates_both_effects() {
    let clock = VirtualClock::new(base_time_ms());
    for effect in [
        p::CancellationEffect::EndAccessImmediately,
        p::CancellationEffect::KeepAccessUntilExpiry,
    ] {
        clock.reset(base_time_ms());
        run_settlement_gates_for_effect(effect, clock.clone()).await;
    }
}

async fn run_settlement_gates_for_effect(effect: p::CancellationEffect, clock: VirtualClock) {
    let mut host = VirtualHost::open(clock.clone()).await;
    let state = Arc::new(Mutex::new(MockState::new(PROVIDER, ARTIFACT, true)));
    host.attach_provider(state.clone(), None).await;

    let acc = host
        .create_account(PROVIDER, "remote-settle", "Settle")
        .await;
    host.save_credential(acc, 0, "sid=settle").await;
    host.set_rule(
        acc,
        COLLECTION_MEMBERSHIPS,
        0,
        ReconciliationMode::Conservative,
        Some(AutoCancelPolicy {
            enabled: true,
            target_overrides: BTreeMap::new(),
            route: direct_route(),
            reason_id: None,
            anti_renewal_priority: false,
        }),
        None,
    )
    .await;

    let now = clock.now_ms();
    let cycle = now + 4 * 60 * 60 * 1000;
    let lib = host.library();

    // Helper: set up a target with membership & subscription.
    let setup_target = |s: &mut MockState, target: &str, plan: &str| {
        let m = active_membership(target, plan, "Monthly", Some(cycle), None, false);
        let terms = make_terms(m.clone(), effect, vec![], "$12");
        s.set_review("remote-settle", target, plan, Some(terms));
        p::InventoryObservation::Membership { membership: m }
    };

    {
        let mut s = state.lock().await;
        let o1 = setup_target(&mut s, "creator/unseen", "p-unseen");
        let o2 = setup_target(&mut s, "creator/batch-retry", "p-batch");
        let o3 = setup_target(&mut s, "creator/pending-proj", "p-proj");
        let o4 = setup_target(&mut s, "creator/old-and-backfill", "p-old");
        let o5 = setup_target(&mut s, "creator/head-only", "p-head");
        s.set_page(
            "remote-settle",
            COLLECTION_MEMBERSHIPS,
            vec![o1, o2, o3, o4, o5],
            true,
        );
    }
    host.refresh_and_apply(acc, COLLECTION_MEMBERSHIPS).await;
    host.defer_periodic_checks(acc, COLLECTION_MEMBERSHIPS, cycle + 86_400_000)
        .await;
    let Reply::Associations(assocs) = host
        .inventory(Action::ListAssociations {
            account_id: acc,
            collection: COLLECTION_MEMBERSHIPS.into(),
        })
        .await
        .unwrap()
    else {
        panic!("expected associations");
    };
    let item_for = |target: &str| -> String {
        assocs
            .iter()
            .find(|a| a.target_key == target)
            .unwrap()
            .item_id
            .clone()
    };

    let unseen_item = item_for("creator/unseen");
    let batch_item = item_for("creator/batch-retry");
    let proj_item = item_for("creator/pending-proj");
    let old_item = item_for("creator/old-and-backfill");
    let head_item = item_for("creator/head-only");

    // 4a. Seed `unseen` retry key on creator/unseen; discover completes WITHOUT fulfilling it!
    {
        let item = lib
            .catalog()
            .subscription(unseen_item.clone())
            .await
            .unwrap();
        host.management
            .store
            .observe_subscription(SPACE, &item, clock.now_ms())
            .await
            .unwrap();
        let tx = host.management.store.begin().await.unwrap();
        use crate::store::entities::subscription_runtime as rt;
        use sea_orm::{ActiveModelTrait, EntityTrait, IntoActiveModel, Set};
        let row = rt::Entity::find_by_id(&unseen_item)
            .one(&tx)
            .await
            .unwrap()
            .unwrap();
        let mut m = row.into_active_model();
        m.checkpoint_bytes = Set(b"cp-u0".to_vec());
        m.retry_keys = Set(serde_json::to_vec(&vec!["unseen-key-1"]).unwrap());
        m.update(&tx).await.unwrap();
        tx.commit().await.unwrap();

        let mut s = state.lock().await;
        s.default_discover.insert(
            "creator/unseen".into(),
            DiscoverStep::FulfillOfferedRetries {
                checkpoint: b"cp-u0".to_vec(),
                extra_items: Vec::new(),
                drop_unseen: BTreeSet::from(["unseen-key-1".to_owned()]),
            },
        );
    }

    // 4b. Seed > 64 KiB (`MAX_CONTEXT_BYTES`) of retry keys on creator/batch-retry so single
    // context budget MUST split them across multiple batches!
    {
        let item = lib
            .catalog()
            .subscription(batch_item.clone())
            .await
            .unwrap();
        host.management
            .store
            .observe_subscription(SPACE, &item, clock.now_ms())
            .await
            .unwrap();
        let big_keys: Vec<String> = (0..80)
            .map(|i| format!("retry-batch-key-{i:03}-{}", "x".repeat(900)))
            .collect();
        let tx = host.management.store.begin().await.unwrap();
        use crate::store::entities::subscription_runtime as rt;
        use sea_orm::{ActiveModelTrait, EntityTrait, IntoActiveModel, Set};
        let row = rt::Entity::find_by_id(&batch_item)
            .one(&tx)
            .await
            .unwrap()
            .unwrap();
        let mut m = row.into_active_model();
        m.checkpoint_bytes = Set(b"cp-b0".to_vec());
        m.retry_keys = Set(serde_json::to_vec(&big_keys).unwrap());
        m.update(&tx).await.unwrap();
        tx.commit().await.unwrap();

        let mut s = state.lock().await;
        s.default_discover.insert(
            "creator/batch-retry".into(),
            DiscoverStep::FulfillOfferedRetries {
                checkpoint: b"cp-b1".to_vec(),
                extra_items: Vec::new(),
                drop_unseen: BTreeSet::new(),
            },
        );
    }

    // 4c. creator/pending-proj: first returns invalid metadata (unprojected target -> fails
    // all_expected_published_and_projected / run error), proving pending/broken projection blocks cancel!
    {
        let mut s = state.lock().await;
        s.push_discover(
            "creator/pending-proj",
            DiscoverStep::Publish {
                items: vec![MockMedia::invalid("creator/pending-proj", "bad-proj-1")],
                checkpoint: b"cp-proj-bad".to_vec(),
            },
        );
    }

    // 4d. creator/old-and-backfill: run an OLD completed normal job + a completed BACKFILL window
    // BEFORE T-2h! Neither may be accepted as T-2h completion proof!
    {
        let mut s = state.lock().await;
        s.push_discover(
            "creator/old-and-backfill",
            DiscoverStep::Publish {
                items: vec![MockMedia::new("creator/old-and-backfill", "old-post")],
                checkpoint: b"cp-old".to_vec(),
            },
        );
        s.push_discover(
            "creator/old-and-backfill",
            DiscoverStep::Publish {
                items: vec![MockMedia::new("creator/old-and-backfill", "backfill-post")],
                checkpoint: b"cp-bf".to_vec(),
            },
        );
        // Preview (dry_run) step before T-2h:
        s.push_discover(
            "creator/old-and-backfill",
            DiscoverStep::Publish {
                items: vec![MockMedia::new("creator/old-and-backfill", "preview-post")],
                checkpoint: b"cp-prev".to_vec(),
            },
        );
        // Fresh T-2h normal pull step:
        s.push_discover(
            "creator/old-and-backfill",
            DiscoverStep::Publish {
                items: vec![MockMedia::new("creator/old-and-backfill", "fresh-t2h-post")],
                checkpoint: b"cp-t2h".to_vec(),
            },
        );
    }
    host.management.start_scheduler(SPACE);
    let caps = mock_target_caps();
    let old_sub = lib.catalog().subscription(old_item.clone()).await.unwrap();
    let old_key = SubscriptionKey {
        workspace_id: SPACE.into(),
        item_id: old_item.clone(),
        ..Default::default()
    };
    let old_run = host
        .management
        .store
        .admit_subscription_with_options(
            SPACE,
            &old_sub,
            ARTIFACT,
            None,
            Some(&caps),
            clock.now_ms(),
            true,
        )
        .await
        .unwrap()
        .unwrap();
    host.management.store.schedule_changed.notify_one();
    host.wait_for_run_finished(&old_item, &old_run.command_id)
        .await;
    // Queue & complete a Backfill window too!
    host.management
        .store
        .put_backfill(
            &old_key,
            PutSubscriptionBackfillRequest {
                key: Some(old_key.clone()).into(),
                window_id: id(),
                after: b"a".to_vec(),
                through: b"z".to_vec(),
                dry_run: false,
                archive: false,
                expected_revision: 0,
                ..Default::default()
            },
            clock.now_ms(),
        )
        .await
        .unwrap();
    let bf_run = host
        .management
        .store
        .admit_subscription(SPACE, &old_sub, ARTIFACT, None, Some(&caps), clock.now_ms())
        .await
        .unwrap()
        .unwrap();
    host.management.store.schedule_changed.notify_one();
    assert!(bf_run.window_id.is_some());
    host.wait_for_run_finished(&old_item, &bf_run.command_id)
        .await;
    // Queue & complete a Preview (`dry_run: true`) window too!
    host.management
        .store
        .put_backfill(
            &old_key,
            PutSubscriptionBackfillRequest {
                key: Some(old_key.clone()).into(),
                window_id: id(),
                after: b"p0".to_vec(),
                through: b"p9".to_vec(),
                dry_run: true,
                archive: false,
                expected_revision: 0,
                ..Default::default()
            },
            clock.now_ms(),
        )
        .await
        .unwrap();
    let prev_run = host
        .management
        .store
        .admit_subscription(SPACE, &old_sub, ARTIFACT, None, Some(&caps), clock.now_ms())
        .await
        .unwrap()
        .unwrap();
    host.management.store.schedule_changed.notify_one();
    assert!(prev_run.dry_request.is_some());
    host.wait_for_run_finished(&old_item, &prev_run.command_id)
        .await;
    host.defer_periodic_checks(acc, COLLECTION_MEMBERSHIPS, cycle + 86_400_000)
        .await;

    // 4e. Dedicated head-only account whose rule creates the subscription with
    // `SubscriptionInitialWindow::HeadOnly` directly (matching `created_config_revision`) so
    // the HeadOnly settlement rejection is tested independently of config-revision drift!
    let acc_head = host
        .create_account(PROVIDER, "remote-head", "HeadOnly")
        .await;
    host.save_credential(acc_head, 0, "sid=head").await;
    {
        let mut head_rule = host.build_rule(
            acc_head,
            ReconciliationMode::Conservative,
            Some(AutoCancelPolicy {
                enabled: true,
                target_overrides: BTreeMap::new(),
                route: direct_route(),
                reason_id: None,
                anti_renewal_priority: false,
            }),
            None,
        );
        head_rule.subscription.initial_window = Some(SubscriptionInitialWindow::HeadOnly);
        host.inventory(Action::SetRule {
            account_id: acc_head,
            collection: COLLECTION_MEMBERSHIPS.into(),
            expected_revision: 0,
            rule: Box::new(head_rule),
        })
        .await
        .unwrap();
    }
    {
        let mut s = state.lock().await;
        s.whoami_by_cookie.insert(
            "sid=head".into(),
            p::AccountIdentity {
                remote_account: typed_ref("account", "remote-head"),
                display_name: None,
                handle: None,
            },
        );
        let m_head = active_membership(
            "creator/head-only-dedicated",
            "p-head-ded",
            "Monthly",
            Some(cycle),
            None,
            false,
        );
        let terms_head = make_terms(m_head.clone(), effect, vec![], "$12");
        s.set_review(
            "remote-head",
            "creator/head-only-dedicated",
            "p-head-ded",
            Some(terms_head),
        );
        s.set_page(
            "remote-head",
            COLLECTION_MEMBERSHIPS,
            vec![p::InventoryObservation::Membership { membership: m_head }],
            true,
        );
    }
    host.refresh_and_apply(acc_head, COLLECTION_MEMBERSHIPS)
        .await;
    host.defer_periodic_checks(acc_head, COLLECTION_MEMBERSHIPS, cycle + 86_400_000)
        .await;

    // Also mutate `head_item` on `acc` to verify config-revision drift rejects cleanly!
    {
        let head_sub = lib.catalog().subscription(head_item.clone()).await.unwrap();
        let mut cfg = head_sub.subscription.config.clone();
        cfg.initial_window = Some(SubscriptionInitialWindow::HeadOnly);
        lib.catalog()
            .update_subscription(id(), head_item.clone(), head_sub.revision, cfg, false)
            .await
            .unwrap();
    }

    // Advance virtual clock to T - 2h!
    clock.advance_to(cycle - AUTO_CANCEL_LEAD_MS).await;

    // Tick 1: triggers fresh pulls for unseen, batch-retry, pending-proj, old-and-backfill;
    // rejects config-revision-changed on `acc` AND rejects head-only on `acc_head`!
    let tick1 = host
        .management
        .run_auto_cancel_tick(Some(acc))
        .await
        .unwrap();
    let tick1_head = host
        .management
        .run_auto_cancel_tick(Some(acc_head))
        .await
        .unwrap();
    assert_eq!(
        tick1.cancels_sent + tick1_head.cancels_sent,
        0,
        "must NOT cancel before fresh T-2h pulls settle"
    );
    assert_eq!(state.lock().await.cancel_calls.len(), 0);

    // Wait for the batch-1 runs to finish.
    let res_after_t1 = host.list_auto_cancels(acc).await;
    let drift_res = res_after_t1
        .iter()
        .find(|r| r.target_key == "creator/head-only")
        .unwrap();
    assert_eq!(drift_res.state, AutoCancelState::Alerted);
    assert_eq!(
        drift_res.alert.as_deref(),
        Some("subscription_config_fingerprint_changed")
    );
    let head_res = &host.list_auto_cancels(acc_head).await[0];
    assert_eq!(head_res.state, AutoCancelState::Alerted);
    assert_eq!(
        head_res.alert.as_deref(),
        Some("head_only_cannot_prove_completion")
    );

    for (target, item_id) in [
        ("creator/unseen", &unseen_item),
        ("creator/batch-retry", &batch_item),
        ("creator/old-and-backfill", &old_item),
    ] {
        let r = res_after_t1
            .iter()
            .find(|r| r.target_key == target)
            .unwrap();
        assert_eq!(r.state, AutoCancelState::Pulling);
        let cmd = r.pull_command_ids.last().unwrap().clone();
        assert_ne!(
            cmd, old_run.command_id,
            "must not reuse old pre-T-2h command"
        );
        assert_ne!(cmd, bf_run.command_id, "must not reuse backfill command");
        host.wait_for_run_finished(item_id, &cmd).await;
    }
    // creator/pending-proj quarantines its terminal invalid-metadata failure so the
    // subscription run settles with failed=1 and all_expected_published_and_projected=false,
    // which MUST still block auto-cancel (Alerted, 0 external cancels).
    let proj_cmd = res_after_t1
        .iter()
        .find(|r| r.target_key == "creator/pending-proj")
        .unwrap()
        .pull_command_ids
        .last()
        .unwrap()
        .clone();
    let proj_run = host.wait_for_run_finished(&proj_item, &proj_cmd).await;
    assert_eq!(proj_run.state, "completed", "proj_run={proj_run:?}");
    assert_eq!(proj_run.failed, 1, "proj_run={proj_run:?}");
    let proj_ext = host
        .management
        .store
        .read_subscription_ext(SPACE, PROVIDER, &proj_item)
        .await
        .unwrap()
        .expect("proj_item subscription ext");
    let proj_proof = proj_ext.last_run_proof.expect("proj_item last_run_proof");
    assert!(!proj_proof.succeeded);
    assert!(!proj_proof.all_expected_published_and_projected);

    // Tick 2:
    // - creator/unseen: retry_keys still has "unseen-key-1" with no progress -> Alerted("no_progress"), 0 cancels!
    // - creator/pending-proj: quarantined terminal projection failure -> Alerted, 0 cancels!
    // - creator/old-and-backfill: fresh normal T-2h pull settled -> cancels ONCE -> Completed!
    // - creator/batch-retry: batch 1 fulfilled subset of >16 KiB retry queue -> NeedsNextRetryBatch ->
    //   triggers batch 2 (still 0 cancels for batch-retry yet!)
    let _tick2 = host
        .management
        .run_auto_cancel_tick(Some(acc))
        .await
        .unwrap();
    let res_after_t2 = host.list_auto_cancels(acc).await;

    let unseen_res = res_after_t2
        .iter()
        .find(|r| r.target_key == "creator/unseen")
        .unwrap();
    assert_eq!(unseen_res.state, AutoCancelState::Alerted);
    assert_eq!(unseen_res.alert.as_deref(), Some("no_progress"));

    let proj_res = res_after_t2
        .iter()
        .find(|r| r.target_key == "creator/pending-proj")
        .unwrap();
    assert_eq!(
        proj_res.state,
        AutoCancelState::Alerted,
        "quarantined terminal projection failure must alert reservation with 0 cancels"
    );

    let old_res = res_after_t2
        .iter()
        .find(|r| r.target_key == "creator/old-and-backfill")
        .unwrap();
    assert_eq!(old_res.state, AutoCancelState::Completed);

    let batch_res = res_after_t2
        .iter()
        .find(|r| r.target_key == "creator/batch-retry")
        .unwrap();
    assert_eq!(
        batch_res.state,
        AutoCancelState::Pulling,
        "batch-retry must NOT cancel until all batches drain retry_keys to 0"
    );
    assert_eq!(
        batch_res.pull_command_ids.len(),
        2,
        "must have launched batch 2"
    );
    assert!(
        !state
            .lock()
            .await
            .cancel_calls
            .iter()
            .any(|(_, t, _, _)| t == "creator/batch-retry"),
        "zero external cancel for batch-retry while retries remain"
    );

    // Drain remaining retry batches on creator/batch-retry until Settled -> 1 cancel!
    for _ in 0..8 {
        let cur = host
            .list_auto_cancels(acc)
            .await
            .into_iter()
            .find(|r| r.target_key == "creator/batch-retry")
            .unwrap();
        if cur.state == AutoCancelState::Completed {
            break;
        }
        assert_eq!(cur.state, AutoCancelState::Pulling);
        let cmd = cur.pull_command_ids.last().unwrap().clone();
        host.wait_for_run_finished(&batch_item, &cmd).await;
        host.management
            .run_auto_cancel_tick(Some(acc))
            .await
            .unwrap();
    }

    let final_list = host.list_auto_cancels(acc).await;
    let final_batch = final_list
        .iter()
        .find(|r| r.target_key == "creator/batch-retry")
        .unwrap();
    assert_eq!(final_batch.state, AutoCancelState::Completed);
    assert!(
        final_batch.pull_command_ids.len() >= 2,
        "retry queue exceeding single context must drain across multiple batches"
    );
    let expected_outcome = match effect {
        p::CancellationEffect::EndAccessImmediately => "ended",
        p::CancellationEffect::KeepAccessUntilExpiry => "renewal_off",
    };
    assert_eq!(
        final_batch.verified_outcome.as_deref(),
        Some(expected_outcome)
    );

    // Verify exact external cancel counts per target:
    let cancels = state.lock().await.cancel_calls.clone();
    assert_eq!(
        cancels
            .iter()
            .filter(|(_, t, _, _)| t == "creator/unseen")
            .count(),
        0
    );
    assert_eq!(
        cancels
            .iter()
            .filter(|(_, t, _, _)| t == "creator/pending-proj")
            .count(),
        0
    );
    assert_eq!(
        cancels
            .iter()
            .filter(|(_, t, _, _)| t == "creator/head-only")
            .count(),
        0
    );
    assert_eq!(
        cancels
            .iter()
            .filter(|(_, t, _, _)| t == "creator/old-and-backfill")
            .count(),
        1
    );
    assert_eq!(
        cancels
            .iter()
            .filter(|(_, t, _, _)| t == "creator/batch-retry")
            .count(),
        1
    );

    let (_root, url) = host.close().await;
    check_offline_url(&url).await;
}

/// 5. §5.5 Row 3: Failures, rate-limit, timeout, credential change, account swap, terms/price
/// change, renewal disabled, cycle rollover, AND `anti_renewal_priority` override boundaries
/// across BOTH `EndAccessImmediately` and `KeepAccessUntilExpiry`.
#[tokio::test(start_paused = true)]
async fn w3a_auto_cancel_failure_invalidation_and_priority_override_both_effects() {
    let clock = VirtualClock::new(base_time_ms());
    for effect in [
        p::CancellationEffect::EndAccessImmediately,
        p::CancellationEffect::KeepAccessUntilExpiry,
    ] {
        clock.reset(base_time_ms());
        run_failure_and_override_for_effect(effect, clock.clone()).await;
    }
}

async fn run_failure_and_override_for_effect(effect: p::CancellationEffect, clock: VirtualClock) {
    let mut host = VirtualHost::open(clock.clone()).await;
    let state = Arc::new(Mutex::new(MockState::new(PROVIDER, ARTIFACT, true)));
    host.attach_provider(state.clone(), None).await;

    let now = clock.now_ms();
    let cycle1 = now + 4 * 60 * 60 * 1000;
    let cycle2 = cycle1 + 30 * 24 * 60 * 60 * 1000;

    // Main account for sync fail, rate-limit, timeout (default + priority), terms change,
    // renewal off, cycle rollover.
    let acc = host.create_account(PROVIDER, "remote-f", "Failure").await;
    let cred_rev = host.save_credential(acc, 0, "sid=f1").await;
    host.set_rule(
        acc,
        COLLECTION_MEMBERSHIPS,
        0,
        ReconciliationMode::Conservative,
        Some(AutoCancelPolicy {
            enabled: true,
            target_overrides: BTreeMap::new(),
            route: direct_route(),
            reason_id: Some("reason-a".into()),
            anti_renewal_priority: false,
        }),
        None,
    )
    .await;

    // Dedicated accounts for credential change and account swap.
    // Rule-level `anti_renewal_priority: true` MUST be rejected; consent is strictly per-contract!
    let acc_cred = host
        .create_account(PROVIDER, "remote-cred", "CredChange")
        .await;
    let cred_change_rev = host.save_credential(acc_cred, 0, "sid=c1").await;
    let rejected_rule = host
        .inventory(Action::SetRule {
            account_id: acc_cred,
            collection: COLLECTION_MEMBERSHIPS.into(),
            expected_revision: 0,
            rule: Box::new(host.build_rule(
                acc_cred,
                ReconciliationMode::Conservative,
                Some(AutoCancelPolicy {
                    enabled: true,
                    target_overrides: BTreeMap::new(),
                    route: direct_route(),
                    reason_id: None,
                    anti_renewal_priority: true,
                }),
                None,
            )),
        })
        .await
        .unwrap_err();
    assert_eq!(
        rejected_rule.cause.code(),
        connectrpc::ErrorCode::InvalidArgument
    );
    host.set_rule(
        acc_cred,
        COLLECTION_MEMBERSHIPS,
        0,
        ReconciliationMode::Conservative,
        Some(AutoCancelPolicy {
            enabled: true,
            target_overrides: BTreeMap::new(),
            route: direct_route(),
            reason_id: None,
            anti_renewal_priority: false,
        }),
        None,
    )
    .await;

    let acc_swap = host.create_account(PROVIDER, "remote-swap", "Swap").await;
    host.save_credential(acc_swap, 0, "sid=swap").await;
    host.set_rule(
        acc_swap,
        COLLECTION_MEMBERSHIPS,
        0,
        ReconciliationMode::Conservative,
        Some(AutoCancelPolicy {
            enabled: true,
            target_overrides: BTreeMap::new(),
            route: direct_route(),
            reason_id: None,
            anti_renewal_priority: false,
        }),
        None,
    )
    .await;

    // Dedicated accounts for the two intentionally blocked timeout pulls so per-account
    // subscription serialization does not block each other or the non-blocked targets on `acc`.
    let acc_tdef = host
        .create_account(PROVIDER, "remote-tdef", "TimeoutDef")
        .await;
    host.save_credential(acc_tdef, 0, "sid=tdef").await;
    host.set_rule(
        acc_tdef,
        COLLECTION_MEMBERSHIPS,
        0,
        ReconciliationMode::Conservative,
        Some(AutoCancelPolicy {
            enabled: true,
            target_overrides: BTreeMap::new(),
            route: direct_route(),
            reason_id: Some("reason-a".into()),
            anti_renewal_priority: false,
        }),
        None,
    )
    .await;

    let acc_tprio = host
        .create_account(PROVIDER, "remote-tprio", "TimeoutPrio")
        .await;
    host.save_credential(acc_tprio, 0, "sid=tprio").await;
    host.set_rule(
        acc_tprio,
        COLLECTION_MEMBERSHIPS,
        0,
        ReconciliationMode::Conservative,
        Some(AutoCancelPolicy {
            enabled: true,
            target_overrides: BTreeMap::new(),
            route: direct_route(),
            reason_id: Some("reason-a".into()),
            anti_renewal_priority: false,
        }),
        None,
    )
    .await;

    let reasons = vec![
        reason("reason-a", "Reason A"),
        reason("reason-b", "Reason B"),
    ];
    let blocked_entered_def = Arc::new(Notify::new());
    let blocked_release_def = Arc::new(Notify::new());
    let blocked_entered_prio = Arc::new(Notify::new());
    let blocked_release_prio = Arc::new(Notify::new());

    {
        let mut s = state.lock().await;
        for (cookie, remote) in [
            ("sid=f1", "remote-f"),
            ("sid=c1", "remote-cred"),
            ("sid=c2", "remote-cred"),
            ("sid=swap", "remote-swap"),
            ("sid=tdef", "remote-tdef"),
            ("sid=tprio", "remote-tprio"),
        ] {
            s.whoami_by_cookie.insert(
                cookie.into(),
                p::AccountIdentity {
                    remote_account: typed_ref("account", remote),
                    display_name: None,
                    handle: None,
                },
            );
        }

        let mut rows_f = Vec::new();
        for (target, plan) in [
            ("creator/fail", "p-fail"),
            ("creator/ratelimit", "p-rl"),
            ("creator/terms-change", "p-terms"),
            ("creator/renew-off", "p-roff"),
            ("creator/rollover", "p-roll"),
        ] {
            let m = active_membership(target, plan, "Monthly $10", Some(cycle1), None, false);
            s.set_review(
                "remote-f",
                target,
                plan,
                Some(make_terms(m.clone(), effect, reasons.clone(), "$10")),
            );
            rows_f.push(p::InventoryObservation::Membership { membership: m });
        }
        s.set_page("remote-f", COLLECTION_MEMBERSHIPS, rows_f, true);

        for (remote, target, plan) in [
            ("remote-tdef", "creator/timeout-def", "p-tdef"),
            ("remote-tprio", "creator/timeout-prio", "p-tprio"),
        ] {
            let m = active_membership(target, plan, "Monthly $10", Some(cycle1), None, false);
            s.set_review(
                remote,
                target,
                plan,
                Some(make_terms(m.clone(), effect, reasons.clone(), "$10")),
            );
            s.set_page(
                remote,
                COLLECTION_MEMBERSHIPS,
                vec![p::InventoryObservation::Membership { membership: m }],
                true,
            );
        }

        let m_cred = active_membership(
            "creator/cred",
            "p-cred",
            "Monthly",
            Some(cycle1),
            None,
            false,
        );
        s.set_review(
            "remote-cred",
            "creator/cred",
            "p-cred",
            Some(make_terms(m_cred.clone(), effect, vec![], "$10")),
        );
        s.set_page(
            "remote-cred",
            COLLECTION_MEMBERSHIPS,
            vec![p::InventoryObservation::Membership { membership: m_cred }],
            true,
        );

        let m_swap = active_membership(
            "creator/swap",
            "p-swap",
            "Monthly",
            Some(cycle1),
            None,
            false,
        );
        s.set_review(
            "remote-swap",
            "creator/swap",
            "p-swap",
            Some(make_terms(m_swap.clone(), effect, vec![], "$10")),
        );
        s.set_page(
            "remote-swap",
            COLLECTION_MEMBERSHIPS,
            vec![p::InventoryObservation::Membership { membership: m_swap }],
            true,
        );

        // Configure discover scripts:
        s.push_discover(
            "creator/fail",
            DiscoverStep::Error {
                code: connectrpc::ErrorCode::Internal,
                message: "upstream 500".into(),
            },
        );
        s.push_discover(
            "creator/ratelimit",
            DiscoverStep::Error {
                code: connectrpc::ErrorCode::ResourceExhausted,
                message: "429 too many requests".into(),
            },
        );
        s.push_discover(
            "creator/timeout-def",
            DiscoverStep::Block {
                entered: blocked_entered_def.clone(),
                release: blocked_release_def.clone(),
                then: Box::new(DiscoverStep::Publish {
                    items: vec![],
                    checkpoint: b"cp-tdef".to_vec(),
                }),
            },
        );
        s.push_discover(
            "creator/timeout-prio",
            DiscoverStep::Block {
                entered: blocked_entered_prio.clone(),
                release: blocked_release_prio.clone(),
                then: Box::new(DiscoverStep::Publish {
                    items: vec![],
                    checkpoint: b"cp-tprio".to_vec(),
                }),
            },
        );
        s.push_discover(
            "creator/terms-change",
            DiscoverStep::Publish {
                items: vec![MockMedia::new("creator/terms-change", "ok-post")],
                checkpoint: b"cp-terms".to_vec(),
            },
        );
    }

    host.refresh_and_apply(acc, COLLECTION_MEMBERSHIPS).await;
    host.refresh_and_apply(acc_cred, COLLECTION_MEMBERSHIPS)
        .await;
    host.refresh_and_apply(acc_swap, COLLECTION_MEMBERSHIPS)
        .await;
    host.refresh_and_apply(acc_tdef, COLLECTION_MEMBERSHIPS)
        .await;
    host.refresh_and_apply(acc_tprio, COLLECTION_MEMBERSHIPS)
        .await;
    host.defer_periodic_checks(acc, COLLECTION_MEMBERSHIPS, cycle2 + 86_400_000)
        .await;
    host.defer_periodic_checks(acc_cred, COLLECTION_MEMBERSHIPS, cycle2 + 86_400_000)
        .await;
    host.defer_periodic_checks(acc_swap, COLLECTION_MEMBERSHIPS, cycle2 + 86_400_000)
        .await;
    host.defer_periodic_checks(acc_tdef, COLLECTION_MEMBERSHIPS, cycle2 + 86_400_000)
        .await;
    host.defer_periodic_checks(acc_tprio, COLLECTION_MEMBERSHIPS, cycle2 + 86_400_000)
        .await;
    host.management.start_scheduler(SPACE);

    // Rule-created reservations MUST default to `anti_renewal_priority == false`.
    for account in [acc, acc_cred, acc_swap, acc_tdef, acc_tprio] {
        for r in host.list_auto_cancels(account).await {
            assert!(
                !r.anti_renewal_priority,
                "rule-created reservation must default to anti_renewal_priority = false"
            );
        }
    }

    // Explicitly opt in per-contract `anti_renewal_priority = true` on `creator/timeout-prio`,
    // `creator/terms-change`, `acc_cred`, and `acc_swap` (to verify priority overrides timeout
    // ONLY, NEVER credential/identity/terms checks!).
    for (account, target, plan) in [
        (acc_tprio, "creator/timeout-prio", "p-tprio"),
        (acc, "creator/terms-change", "p-terms"),
        (acc_cred, "creator/cred", "p-cred"),
        (acc_swap, "creator/swap", "p-swap"),
    ] {
        host.inventory(Action::ConfigureAutoCancel {
            account_id: account,
            workspace_id: SPACE.into(),
            provider_id: PROVIDER.into(),
            target_key: target.into(),
            plan_key: plan.into(),
            billing_cycle_at_ms: cycle1,
            route: None,
            reason_id: None,
            anti_renewal_priority: true,
        })
        .await
        .unwrap();
    }

    // Mutate conditions BEFORE T-2h:
    // 1. Credential revision changed on acc_cred (anti_renewal_priority == true must STILL reject!).
    let _ = host
        .save_credential(acc_cred, cred_change_rev, "sid=c2")
        .await;
    // 2. Account swapped on acc_swap (WhoAmI returns DIFFERENT remote_account!).
    state.lock().await.whoami_by_cookie.insert(
        "sid=swap".into(),
        p::AccountIdentity {
            remote_account: typed_ref("account", "remote-other-user"),
            display_name: None,
            handle: None,
        },
    );
    // 3. Renewal disabled on creator/renew-off & billing cycle rolled over on creator/rollover!
    {
        let mut s = state.lock().await;
        let mut m_roff = active_membership(
            "creator/renew-off",
            "p-roff",
            "Monthly $10",
            Some(cycle1),
            None,
            false,
        );
        m_roff.renews = Some(false);
        m_roff.renews_at_ms = None;
        s.set_review("remote-f", "creator/renew-off", "p-roff", None);

        let m_roll2 = active_membership(
            "creator/rollover",
            "p-roll",
            "Monthly $10",
            Some(cycle2),
            None,
            false,
        );
        s.set_review(
            "remote-f",
            "creator/rollover",
            "p-roll",
            Some(make_terms(m_roll2.clone(), effect, reasons.clone(), "$10")),
        );

        let mut rows = s
            .pages
            .get(&("remote-f".into(), COLLECTION_MEMBERSHIPS.into()))
            .unwrap()
            .0
            .clone();
        rows.retain(|o| {
            !matches!(
                o,
                p::InventoryObservation::Membership { membership }
                    if membership.key.target.key == "creator/renew-off"
                        || membership.key.target.key == "creator/rollover"
            )
        });
        rows.push(p::InventoryObservation::Membership { membership: m_roff });
        rows.push(p::InventoryObservation::Membership {
            membership: m_roll2,
        });
        s.set_page("remote-f", COLLECTION_MEMBERSHIPS, rows, true);
    }
    host.refresh_and_apply(acc, COLLECTION_MEMBERSHIPS).await;

    // Verify renew-off & cycle1 rollover were REVOKED immediately, and cycle2 got a fresh reservation!
    let list_pre = host.list_auto_cancels(acc).await;
    assert_eq!(
        list_pre
            .iter()
            .find(|r| r.target_key == "creator/renew-off")
            .unwrap()
            .state,
        AutoCancelState::Revoked
    );
    assert_eq!(
        list_pre
            .iter()
            .find(|r| r.target_key == "creator/rollover" && r.billing_cycle_at_ms == cycle1)
            .unwrap()
            .state,
        AutoCancelState::Revoked
    );
    assert_eq!(
        list_pre
            .iter()
            .find(|r| r.target_key == "creator/rollover" && r.billing_cycle_at_ms == cycle2)
            .unwrap()
            .state,
        AutoCancelState::Scheduled
    );

    // Advance to T - 2h!
    clock.advance_to(cycle1 - AUTO_CANCEL_LEAD_MS).await;

    // Run ticks on acc_cred and acc_swap -> BOTH alerted, 0 cancels (even with anti_renewal_priority!).
    host.management
        .run_auto_cancel_tick(Some(acc_cred))
        .await
        .unwrap();
    host.management
        .run_auto_cancel_tick(Some(acc_swap))
        .await
        .unwrap();
    let r_cred = &host.list_auto_cancels(acc_cred).await[0];
    assert_eq!(r_cred.state, AutoCancelState::Alerted);
    assert_eq!(
        r_cred.alert.as_deref(),
        Some("account_or_credential_revision_changed")
    );
    let r_swap = &host.list_auto_cancels(acc_swap).await[0];
    assert_eq!(r_swap.state, AutoCancelState::Alerted);
    assert_eq!(r_swap.alert.as_deref(), Some("remote_account_swapped"));
    assert_eq!(state.lock().await.cancel_calls.len(), 0);

    // Run tick 1 on acc, acc_tdef, acc_tprio -> launches pulls for fail, ratelimit, timeout-def, timeout-prio, terms-change.
    for account in [acc, acc_tdef, acc_tprio] {
        host.management
            .run_auto_cancel_tick(Some(account))
            .await
            .unwrap();
    }
    blocked_entered_def.notified().await;
    blocked_entered_prio.notified().await;

    let Reply::Associations(assocs) = host
        .inventory(Action::ListAssociations {
            account_id: acc,
            collection: COLLECTION_MEMBERSHIPS.into(),
        })
        .await
        .unwrap()
    else {
        panic!("expected associations");
    };
    let item_for = |target: &str| -> String {
        assocs
            .iter()
            .find(|a| a.target_key == target)
            .unwrap()
            .item_id
            .clone()
    };
    let list_t1 = host.list_auto_cancels(acc).await;
    for target in ["creator/fail", "creator/ratelimit", "creator/terms-change"] {
        let r = list_t1.iter().find(|r| r.target_key == target).unwrap();
        let cmd = r.pull_command_ids.last().unwrap().clone();
        host.wait_for_run_finished(&item_for(target), &cmd).await;
    }

    // Mutate price / terms on creator/terms-change BEFORE re-review!
    {
        let mut s = state.lock().await;
        let m_price = active_membership(
            "creator/terms-change",
            "p-terms",
            "Monthly $25",
            Some(cycle1),
            None,
            false,
        );
        s.set_review(
            "remote-f",
            "creator/terms-change",
            "p-terms",
            Some(make_terms(m_price, effect, reasons.clone(), "$25")),
        );
    }

    // Tick 2 (still before T - 15min):
    // - creator/fail -> Alerted("sync_failed:..."), 0 cancels
    // - creator/ratelimit -> Alerted("rate_limited"), 0 cancels
    // - creator/terms-change -> Alerted("terms_or_price_or_reason_changed"), 0 cancels (even with anti_renewal_priority!)
    // - timeout-def & timeout-prio -> still Pulling (in-flight), 0 cancels!
    host.management
        .run_auto_cancel_tick(Some(acc))
        .await
        .unwrap();
    let list_t2 = host.list_auto_cancels(acc).await;
    assert_eq!(
        list_t2
            .iter()
            .find(|r| r.target_key == "creator/fail")
            .unwrap()
            .state,
        AutoCancelState::Alerted
    );
    assert_eq!(
        list_t2
            .iter()
            .find(|r| r.target_key == "creator/ratelimit")
            .unwrap()
            .alert
            .as_deref(),
        Some("rate_limited")
    );
    assert_eq!(
        list_t2
            .iter()
            .find(|r| r.target_key == "creator/terms-change")
            .unwrap()
            .alert
            .as_deref(),
        Some("terms_or_price_or_reason_changed")
    );
    assert_eq!(state.lock().await.cancel_calls.len(), 0);

    // Now advance virtual clock to T - 15min (timeout boundary)!
    clock
        .advance_to(cycle1 - AUTO_CANCEL_TIMEOUT_MARGIN_MS)
        .await;
    for account in [acc_tdef, acc_tprio] {
        host.management
            .run_auto_cancel_tick(Some(account))
            .await
            .unwrap();
    }

    let list_tdef = host.list_auto_cancels(acc_tdef).await;
    // Default (`anti_renewal_priority == false`): MUST stop & alert, 0 external cancels!
    let t_def = list_tdef
        .iter()
        .find(|r| r.target_key == "creator/timeout-def")
        .unwrap();
    assert_eq!(t_def.state, AutoCancelState::Alerted);
    assert_eq!(t_def.alert.as_deref(), Some("timeout_before_settlement"));

    // Explicit `anti_renewal_priority == true`: overrides timeout ONLY, records incomplete_items,
    // sends exactly 1 cancel, and verifies!
    let list_tprio = host.list_auto_cancels(acc_tprio).await;
    let t_prio = list_tprio
        .iter()
        .find(|r| r.target_key == "creator/timeout-prio")
        .unwrap();
    assert_eq!(t_prio.state, AutoCancelState::Completed);
    assert!(
        !t_prio.incomplete_items.is_empty(),
        "anti_renewal_priority override must record incomplete_items"
    );

    let cancels = state.lock().await.cancel_calls.clone();
    assert_eq!(
        cancels.len(),
        1,
        "ONLY timeout-prio may have sent external Cancel"
    );
    assert_eq!(cancels[0].1, "creator/timeout-prio");
    assert_eq!(cancels[0].3.as_deref(), Some("reason-a"));
    let _ = cred_rev;

    // Release blocked jobs cleanly before shutdown.
    blocked_release_def.notify_waiters();
    blocked_release_prio.notify_waiters();
    let (_root, url) = host.close().await;
    check_offline_url(&url).await;
}

/// 6. §5.5 Row 4: Normal drain, concurrent manual confirm, duplicate trigger, lost response after
/// send, unverifiable Pending -> alert, process restart (VerifyCancellation ONLY), and new cycle
/// independent evaluation across BOTH `EndAccessImmediately` and `KeepAccessUntilExpiry`.
#[tokio::test(start_paused = true)]
async fn w3a_auto_cancel_single_send_races_recovery_and_restart_both_effects() {
    let clock = VirtualClock::new(base_time_ms());
    for effect in [
        p::CancellationEffect::EndAccessImmediately,
        p::CancellationEffect::KeepAccessUntilExpiry,
    ] {
        clock.reset(base_time_ms());
        run_single_send_and_restart_for_effect(effect, clock.clone()).await;
    }
}

async fn run_single_send_and_restart_for_effect(
    effect: p::CancellationEffect,
    clock: VirtualClock,
) {
    let mut host = VirtualHost::open(clock.clone()).await;
    let state = Arc::new(Mutex::new(MockState::new(PROVIDER, ARTIFACT, true)));
    host.attach_provider(state.clone(), None).await;

    let acc = host.create_account(PROVIDER, "remote-race", "Race").await;
    host.save_credential(acc, 0, "sid=race").await;
    host.set_rule(
        acc,
        COLLECTION_MEMBERSHIPS,
        0,
        ReconciliationMode::Conservative,
        Some(AutoCancelPolicy {
            enabled: true,
            target_overrides: BTreeMap::new(),
            route: direct_route(),
            reason_id: Some("done".into()),
            anti_renewal_priority: false,
        }),
        None,
    )
    .await;

    let now = clock.now_ms();
    let cycle1 = now + 4 * 60 * 60 * 1000;
    let cycle2 = cycle1 + 30 * 24 * 60 * 60 * 1000;
    let reasons = vec![reason("done", "Finished")];
    let expected_outcome = match effect {
        p::CancellationEffect::EndAccessImmediately => "ended",
        p::CancellationEffect::KeepAccessUntilExpiry => "renewal_off",
    };

    {
        let mut s = state.lock().await;
        s.whoami_by_cookie.insert(
            "sid=race".into(),
            p::AccountIdentity {
                remote_account: typed_ref("account", "remote-race"),
                display_name: None,
                handle: None,
            },
        );
        let mut rows = Vec::new();
        for (target, plan) in [
            ("creator/normal", "p-norm"),
            ("creator/race-manual", "p-man"),
            ("creator/dup-trigger", "p-dup"),
            ("creator/crash-rec", "p-crash"),
        ] {
            let m = active_membership(target, plan, "Monthly", Some(cycle1), None, false);
            s.set_review(
                "remote-race",
                target,
                plan,
                Some(make_terms(m.clone(), effect, reasons.clone(), "$10")),
            );
            rows.push(p::InventoryObservation::Membership { membership: m });
            s.default_discover.insert(
                target.into(),
                DiscoverStep::Publish {
                    items: vec![MockMedia::new(target, &format!("p-{plan}"))],
                    checkpoint: format!("cp-{plan}").into_bytes(),
                },
            );
        }
        s.set_page("remote-race", COLLECTION_MEMBERSHIPS, rows, true);
        // `creator/crash-rec` loses its Cancel response after applying the external effect,
        // then Verify #1 -> Pending, Verify #2 -> Unavailable, Verify #3 (post-restart) -> settled!
        s.cancel_mode_by_target.insert(
            "creator/crash-rec".into(),
            CancelMode::LostResponseAfterEffect,
        );
        s.verify_queue.insert(
            (
                "remote-race".into(),
                "creator/crash-rec".into(),
                "p-crash".into(),
            ),
            VecDeque::from([
                Ok(p::CancellationVerification::Pending),
                Err((connectrpc::ErrorCode::Unavailable, "verify timeout".into())),
            ]),
        );
    }

    host.refresh_and_apply(acc, COLLECTION_MEMBERSHIPS).await;
    host.defer_periodic_checks(acc, COLLECTION_MEMBERSHIPS, cycle2 + 86_400_000)
        .await;
    host.management.start_scheduler(SPACE);
    let Reply::Associations(assocs) = host
        .inventory(Action::ListAssociations {
            account_id: acc,
            collection: COLLECTION_MEMBERSHIPS.into(),
        })
        .await
        .unwrap()
    else {
        panic!("expected associations");
    };
    let item_for = |target: &str| -> String {
        assocs
            .iter()
            .find(|a| a.target_key == target)
            .unwrap()
            .item_id
            .clone()
    };

    // Prepare manual review for `creator/race-manual` BEFORE T-2h so we can race manual
    // ConfirmCancellation against AutoCancel!
    let Reply::Cancellation(manual_review) = host
        .inventory(Action::ReviewCancellation {
            account_id: acc,
            key: membership_key("creator/race-manual", "p-man"),
            route: direct_route(),
        })
        .await
        .unwrap()
    else {
        panic!("expected review receipt");
    };

    // Advance to T - 2h and trigger pulls for all 4 targets.
    clock.advance_to(cycle1 - AUTO_CANCEL_LEAD_MS).await;
    host.management
        .run_auto_cancel_tick(Some(acc))
        .await
        .unwrap();
    let list_t1 = host.list_auto_cancels(acc).await;
    for target in [
        "creator/normal",
        "creator/race-manual",
        "creator/dup-trigger",
        "creator/crash-rec",
    ] {
        let r = list_t1.iter().find(|r| r.target_key == target).unwrap();
        let cmd = r.pull_command_ids.last().unwrap().clone();
        let finished_run = host.wait_for_run_finished(&item_for(target), &cmd).await;
        assert_eq!(
            finished_run.state,
            "completed",
            "target={target} run={finished_run:?} discover_calls={:?}",
            state.lock().await.discover_calls
        );
    }

    // 6a. Race manual ConfirmCancellation vs duplicate AutoCancel triggers concurrently!
    // Simultaneously, `creator/crash-rec` sends Cancel and loses the response!
    let (r_manual, r_tick_a, r_tick_b) = tokio::join!(
        host.inventory(Action::ConfirmCancellation {
            preview_id: manual_review.preview_id,
            digest: manual_review.digest.clone(),
            reason: Some("done".into()),
        }),
        host.management.run_auto_cancel_tick(Some(acc)),
        host.management.run_auto_cancel_tick(Some(acc)),
    );
    let _ = r_manual; // Either manual or auto won the fence; the loser gets Conflict or VerifyOnly!
    r_tick_a.unwrap();
    r_tick_b.unwrap();

    // Verify normal, race-manual, and dup-trigger each sent EXACTLY 1 external Cancel.
    // Note: if the second concurrent tick saw `creator/race-manual` or `creator/crash-rec`
    // already fenced, it ran Verify ONLY — never a second Cancel!
    let crash_target = "creator/crash-rec";
    // Drain any VerifyOnly follower on the first 3 targets (avoiding consuming crash-rec's
    // post-restart Verify slot by temporarily pushing another Pending if needed).
    for target in [
        "creator/normal",
        "creator/race-manual",
        "creator/dup-trigger",
    ] {
        let count = state
            .lock()
            .await
            .cancel_calls
            .iter()
            .filter(|(_, t, _, _)| t == target)
            .count();
        assert_eq!(
            count,
            1,
            "cumulative external Cancel for {target} must be EXACTLY 1; reservations={:?}",
            host.list_auto_cancels(acc).await
        );
    }
    assert_eq!(
        state
            .lock()
            .await
            .cancel_calls
            .iter()
            .filter(|(_, t, _, _)| t == crash_target)
            .count(),
        1,
        "lost-response + concurrent duplicate trigger must send AT MOST 1 external Cancel"
    );

    // 6b. Lost response after send + unverifiable Pending + error + PROCESS RESTART (Verify ONLY!).
    // Verify crash-rec is still PendingVerification with alert set!
    let r_lost = host
        .list_auto_cancels(acc)
        .await
        .into_iter()
        .find(|r| r.target_key == crash_target)
        .unwrap();
    assert_eq!(r_lost.state, AutoCancelState::PendingVerification);
    assert!(r_lost.alert.is_some());

    // Ensure the remaining unverifiable Pending + Unavailable responses keep PendingVerification + alert
    // and NEVER re-send Cancel.
    loop {
        let q_len = state
            .lock()
            .await
            .verify_queue
            .get(&("remote-race".into(), crash_target.into(), "p-crash".into()))
            .map(VecDeque::len)
            .unwrap_or(0);
        if q_len == 0 {
            break;
        }
        host.management
            .run_auto_cancel_tick(Some(acc))
            .await
            .unwrap();
        let r_mid = host
            .list_auto_cancels(acc)
            .await
            .into_iter()
            .find(|r| r.target_key == crash_target)
            .unwrap();
        assert_eq!(r_mid.state, AutoCancelState::PendingVerification);
        assert!(r_mid.alert.is_some());
        assert_eq!(
            state
                .lock()
                .await
                .cancel_calls
                .iter()
                .filter(|(_, t, _, _)| t == crash_target)
                .count(),
            1,
            "recovery MUST NEVER re-send Cancel"
        );
    }

    // Check normal, race-manual, dup-trigger are all Completed with expected outcome!
    for target in [
        "creator/normal",
        "creator/race-manual",
        "creator/dup-trigger",
    ] {
        let res = host
            .list_auto_cancels(acc)
            .await
            .into_iter()
            .find(|r| r.target_key == target)
            .unwrap();
        assert_eq!(res.state, AutoCancelState::Completed);
        assert_eq!(res.verified_outcome.as_deref(), Some(expected_outcome));
    }

    // SIMULATE REAL PROCESS RESTART while crash-rec is STILL PendingVerification!
    let (root, url) = host.close().await;
    check_offline_url(&url).await;
    let mut host = VirtualHost::open_in(root, clock.clone()).await;
    state.lock().await.cancel_mode_by_target.clear();
    host.attach_provider(state.clone(), None).await;
    host.management.start_scheduler(SPACE);

    let verifies_before_restart = state
        .lock()
        .await
        .verify_calls
        .iter()
        .filter(|(_, t, _)| t == crash_target)
        .count();
    host.management
        .run_auto_cancel_tick(Some(acc))
        .await
        .unwrap();
    assert_eq!(
        state
            .lock()
            .await
            .cancel_calls
            .iter()
            .filter(|(_, t, _, _)| t == crash_target)
            .count(),
        1,
        "after restart, MUST run VerifyCancellation ONLY and NEVER re-send Cancel"
    );
    assert!(
        state
            .lock()
            .await
            .verify_calls
            .iter()
            .filter(|(_, t, _)| t == crash_target)
            .count()
            > verifies_before_restart
    );
    let r_done = host
        .list_auto_cancels(acc)
        .await
        .into_iter()
        .find(|r| r.target_key == crash_target)
        .unwrap();
    assert_eq!(r_done.state, AutoCancelState::Completed);
    assert_eq!(r_done.verified_outcome.as_deref(), Some(expected_outcome));
    assert_eq!(r_done.alert, None);

    // 6c. New billing cycle after verified cancellation (cycle2 > cycle1):
    // Complete snapshot shows membership re-subscribed on cycle2 -> old fence releases,
    // cycle2 gets independent reservation, pulls & cancels once at cycle2 T-2h!
    let m_norm_c2 = active_membership(
        "creator/normal",
        "p-norm",
        "Monthly",
        Some(cycle2),
        None,
        false,
    );
    {
        let mut s = state.lock().await;
        s.cancelled_effects.remove(&(
            "remote-race".into(),
            "creator/normal".into(),
            "p-norm".into(),
        ));
        s.set_review(
            "remote-race",
            "creator/normal",
            "p-norm",
            Some(make_terms(m_norm_c2.clone(), effect, reasons, "$10")),
        );
        s.set_page(
            "remote-race",
            COLLECTION_MEMBERSHIPS,
            vec![p::InventoryObservation::Membership {
                membership: m_norm_c2,
            }],
            true,
        );
        s.default_discover.insert(
            "creator/normal".into(),
            DiscoverStep::Publish {
                items: vec![MockMedia::new("creator/normal", "post-c2")],
                checkpoint: b"cp-norm-c2".to_vec(),
            },
        );
    }
    host.refresh_and_apply(acc, COLLECTION_MEMBERSHIPS).await;
    let c2_res = host
        .list_auto_cancels(acc)
        .await
        .into_iter()
        .find(|r| r.target_key == "creator/normal" && r.billing_cycle_at_ms == cycle2)
        .expect("new billing cycle must receive an independent reservation");
    assert_eq!(c2_res.state, AutoCancelState::Scheduled);

    host.defer_periodic_checks(acc, COLLECTION_MEMBERSHIPS, cycle2 + 86_400_000)
        .await;
    clock.advance_to(cycle2 - AUTO_CANCEL_LEAD_MS).await;
    host.management
        .run_auto_cancel_tick(Some(acc))
        .await
        .unwrap();
    let c2_cmd = host
        .list_auto_cancels(acc)
        .await
        .into_iter()
        .find(|r| r.target_key == "creator/normal" && r.billing_cycle_at_ms == cycle2)
        .unwrap()
        .pull_command_ids
        .last()
        .unwrap()
        .clone();
    host.wait_for_run_finished(&item_for("creator/normal"), &c2_cmd)
        .await;
    host.management
        .run_auto_cancel_tick(Some(acc))
        .await
        .unwrap();
    let c2_done = host
        .list_auto_cancels(acc)
        .await
        .into_iter()
        .find(|r| r.target_key == "creator/normal" && r.billing_cycle_at_ms == cycle2)
        .unwrap();
    assert_eq!(c2_done.state, AutoCancelState::Completed);
    assert_eq!(c2_done.verified_outcome.as_deref(), Some(expected_outcome));
    assert_eq!(
        state
            .lock()
            .await
            .cancel_calls
            .iter()
            .filter(|(_, t, _, _)| t == "creator/normal")
            .count(),
        2,
        "cycle 1 + cycle 2 must each send exactly 1 cancel"
    );

    let (_root, url) = host.close().await;
    check_offline_url(&url).await;
}

/// 7. P1 Regressions (Items 1, 3, 4):
/// - Item 1: Auth, config revision, and paused checks stay strictly OUTSIDE `anti_renewal_priority`
///   timeout override even when the first tick arrives after T-15min.
/// - Item 3: Account disable+re-enable (bumping `account_revision`) invalidates reservations at
///   both T-2h pull AND send.
/// - Item 4: Pull & send bind to the originating association's `collection` + `created_config_revision`.
#[tokio::test(start_paused = true)]
async fn w3a_p1_auth_revision_paused_and_collection_gates() {
    let clock = VirtualClock::new(base_time_ms());
    let mut host = VirtualHost::open(clock.clone()).await;
    let state = Arc::new(Mutex::new(MockState::new(PROVIDER, ARTIFACT, true)));
    host.attach_provider(state.clone(), None).await;

    let now = clock.now_ms();
    let cycle = now + 4 * 60 * 60 * 1000;
    let lib = host.library();

    // Account A: Items 1 & 4 (first tick after T-15min on paused/drifted/ok, plus collection binding).
    let acc = host.create_account(PROVIDER, "remote-p1a", "P1A").await;
    host.save_credential(acc, 0, "sid=p1a").await;
    host.set_rule(
        acc,
        COLLECTION_MEMBERSHIPS,
        0,
        ReconciliationMode::Conservative,
        Some(AutoCancelPolicy {
            enabled: true,
            target_overrides: BTreeMap::new(),
            route: direct_route(),
            reason_id: None,
            anti_renewal_priority: false,
        }),
        None,
    )
    .await;
    // Also set a rule on COLLECTION_FOLLOWING so we can verify Item 4's collection pinning.
    host.set_rule(
        acc,
        COLLECTION_FOLLOWING,
        0,
        ReconciliationMode::Conservative,
        None,
        None,
    )
    .await;

    // Account B & C: Item 3 (disable+re-enable before T-2h pull, and after pull settles before send).
    let acc_pull_rev = host.create_account(PROVIDER, "remote-p1b", "P1B").await;
    host.save_credential(acc_pull_rev, 0, "sid=p1b").await;
    host.set_rule(
        acc_pull_rev,
        COLLECTION_MEMBERSHIPS,
        0,
        ReconciliationMode::Conservative,
        Some(AutoCancelPolicy {
            enabled: true,
            target_overrides: BTreeMap::new(),
            route: direct_route(),
            reason_id: None,
            anti_renewal_priority: false,
        }),
        None,
    )
    .await;

    let acc_send_rev = host.create_account(PROVIDER, "remote-p1c", "P1C").await;
    host.save_credential(acc_send_rev, 0, "sid=p1c").await;
    host.set_rule(
        acc_send_rev,
        COLLECTION_MEMBERSHIPS,
        0,
        ReconciliationMode::Conservative,
        Some(AutoCancelPolicy {
            enabled: true,
            target_overrides: BTreeMap::new(),
            route: direct_route(),
            reason_id: None,
            anti_renewal_priority: false,
        }),
        None,
    )
    .await;

    {
        let mut s = state.lock().await;
        for (cookie, remote) in [
            ("sid=p1a", "remote-p1a"),
            ("sid=p1b", "remote-p1b"),
            ("sid=p1c", "remote-p1c"),
        ] {
            s.whoami_by_cookie.insert(
                cookie.into(),
                p::AccountIdentity {
                    remote_account: typed_ref("account", remote),
                    display_name: None,
                    handle: None,
                },
            );
        }
        let mut rows_a = Vec::new();
        for (target, plan) in [
            ("creator/late-paused", "p-lp"),
            ("creator/late-drifted", "p-ld"),
            ("creator/late-valid", "p-lv"),
            ("creator/wrong-coll", "p-wc"),
        ] {
            let m = active_membership(target, plan, "Monthly", Some(cycle), None, false);
            s.set_review(
                "remote-p1a",
                target,
                plan,
                Some(make_terms(
                    m.clone(),
                    p::CancellationEffect::KeepAccessUntilExpiry,
                    vec![],
                    "$10",
                )),
            );
            rows_a.push(p::InventoryObservation::Membership { membership: m });
        }
        s.set_page("remote-p1a", COLLECTION_MEMBERSHIPS, rows_a, true);
        s.set_page(
            "remote-p1a",
            COLLECTION_FOLLOWING,
            vec![p::InventoryObservation::Follow {
                target: typed_ref("creator", "creator/wrong-coll"),
                label: "Wrong Coll Follow".into(),
                target_handle: None,
            }],
            true,
        );

        let mb = active_membership(
            "creator/rev-pull",
            "p-rb",
            "Monthly",
            Some(cycle),
            None,
            false,
        );
        s.set_review(
            "remote-p1b",
            "creator/rev-pull",
            "p-rb",
            Some(make_terms(
                mb.clone(),
                p::CancellationEffect::KeepAccessUntilExpiry,
                vec![],
                "$10",
            )),
        );
        s.set_page(
            "remote-p1b",
            COLLECTION_MEMBERSHIPS,
            vec![p::InventoryObservation::Membership { membership: mb }],
            true,
        );

        let mc = active_membership(
            "creator/rev-send",
            "p-rc",
            "Monthly",
            Some(cycle),
            None,
            false,
        );
        s.set_review(
            "remote-p1c",
            "creator/rev-send",
            "p-rc",
            Some(make_terms(
                mc.clone(),
                p::CancellationEffect::KeepAccessUntilExpiry,
                vec![],
                "$10",
            )),
        );
        s.set_page(
            "remote-p1c",
            COLLECTION_MEMBERSHIPS,
            vec![p::InventoryObservation::Membership { membership: mc }],
            true,
        );
        s.push_discover(
            "creator/rev-send",
            DiscoverStep::Publish {
                items: vec![MockMedia::new("creator/rev-send", "rc-post")],
                checkpoint: b"cp-rc".to_vec(),
            },
        );
    }

    host.refresh_and_apply(acc, COLLECTION_MEMBERSHIPS).await;
    host.refresh_and_apply(acc, COLLECTION_FOLLOWING).await;
    host.refresh_and_apply(acc_pull_rev, COLLECTION_MEMBERSHIPS)
        .await;
    host.refresh_and_apply(acc_send_rev, COLLECTION_MEMBERSHIPS)
        .await;
    host.defer_periodic_checks(acc, COLLECTION_MEMBERSHIPS, cycle + 86_400_000)
        .await;
    host.defer_periodic_checks(acc_pull_rev, COLLECTION_MEMBERSHIPS, cycle + 86_400_000)
        .await;
    host.defer_periodic_checks(acc_send_rev, COLLECTION_MEMBERSHIPS, cycle + 86_400_000)
        .await;

    // Enable explicit per-contract `anti_renewal_priority = true` on all 3 late-tick targets.
    for (target, plan) in [
        ("creator/late-paused", "p-lp"),
        ("creator/late-drifted", "p-ld"),
        ("creator/late-valid", "p-lv"),
    ] {
        host.inventory(Action::ConfigureAutoCancel {
            account_id: acc,
            workspace_id: SPACE.into(),
            provider_id: PROVIDER.into(),
            target_key: target.into(),
            plan_key: plan.into(),
            billing_cycle_at_ms: cycle,
            route: None,
            reason_id: None,
            anti_renewal_priority: true,
        })
        .await
        .unwrap();
    }

    let Reply::Associations(assocs_a) = host
        .inventory(Action::ListAssociations {
            account_id: acc,
            collection: COLLECTION_MEMBERSHIPS.into(),
        })
        .await
        .unwrap()
    else {
        panic!("expected associations");
    };
    let item_a = |target: &str| {
        assocs_a
            .iter()
            .find(|a| a.target_key == target)
            .unwrap()
            .item_id
            .clone()
    };

    // Pause `creator/late-paused` with credential error in subscription runtime!
    {
        use sea_orm::{ActiveModelTrait, EntityTrait, IntoActiveModel, Set};
        let paused_item = item_a("creator/late-paused");
        let sub = lib
            .catalog()
            .subscription(paused_item.clone())
            .await
            .unwrap();
        host.management
            .store
            .observe_subscription(SPACE, &sub, clock.now_ms())
            .await
            .unwrap();
        let row = crate::store::entities::subscription_runtime::Entity::find_by_id(&paused_item)
            .one(&host.management.store.connection)
            .await
            .unwrap()
            .unwrap();
        let mut am = row.into_active_model();
        am.paused_reason = Set(Some("credentials".into()));
        am.paused_credential_revision = Set(Some(1));
        am.update(&host.management.store.connection).await.unwrap();
    }
    // Mutate a security-critical config field on `creator/late-drifted`!
    {
        let drifted_item = item_a("creator/late-drifted");
        let sub = lib
            .catalog()
            .subscription(drifted_item.clone())
            .await
            .unwrap();
        let mut cfg = sub.subscription.config.clone();
        cfg.route_policy = SubscriptionRoute::Node("edge-other".into());
        lib.catalog()
            .update_subscription(id(), drifted_item, sub.revision, cfg, false)
            .await
            .unwrap();
    }
    // Mutate ONLY polling cadence (`interval_secs`) on `creator/late-valid` — must STILL succeed!
    {
        let valid_item = item_a("creator/late-valid");
        let sub = lib
            .catalog()
            .subscription(valid_item.clone())
            .await
            .unwrap();
        let mut cfg = sub.subscription.config.clone();
        cfg.interval_secs = 7200;
        lib.catalog()
            .update_subscription(id(), valid_item, sub.revision, cfg, false)
            .await
            .unwrap();
    }
    // Remove ONLY the `memberships` association meta for `creator/wrong-coll` while keeping
    // its `following` association valid (Item 4: originating collection binding!).
    {
        let wc_target = assocs_a
            .iter()
            .find(|a| a.target_key == "creator/wrong-coll")
            .unwrap()
            .target
            .clone();
        let tx = host.management.store.begin().await.unwrap();
        crate::store::records::delete_inventory_association_meta_in(
            &tx,
            SPACE,
            PROVIDER,
            &acc.to_string(),
            COLLECTION_MEMBERSHIPS,
            &wc_target,
        )
        .await
        .unwrap();
        tx.commit().await.unwrap();
    }

    // Helper: disable and re-enable an account (bumping account_revision by +2 while keeping
    // credential_revision unchanged!).
    let bump_account_revision = |account_id: Uuid| {
        let host_store = host.management.store.clone();
        async move {
            let rec = host_store
                .get(Key {
                    kind: "account".into(),
                    id: account_id.to_string(),
                    ..Default::default()
                })
                .await
                .unwrap();
            let Some(record::Value::Account(mut acc_val)) = rec.value else {
                panic!("expected account");
            };
            let mut disabled = (*acc_val).clone();
            disabled.enabled = false;
            let r1 = host_store
                .mutate(Mutation {
                    command_id: id(),
                    expected_revision: rec.revision,
                    record: Some(Record {
                        value: Some(record::Value::Account(Box::new(disabled))),
                        ..Default::default()
                    })
                    .into(),
                    ..Default::default()
                })
                .await
                .unwrap();
            acc_val.enabled = true;
            let r2 = host_store
                .mutate(Mutation {
                    command_id: id(),
                    expected_revision: r1.record.unwrap().revision,
                    record: Some(Record {
                        value: Some(record::Value::Account(acc_val)),
                        ..Default::default()
                    })
                    .into(),
                    ..Default::default()
                })
                .await
                .unwrap();
            r2.record.unwrap().revision
        }
    };

    // Item 3a: Disable+re-enable `acc_pull_rev` BEFORE T-2h!
    bump_account_revision(acc_pull_rev).await;

    // Advance to T-2h:
    // - `acc_pull_rev` must alert `"account_or_credential_revision_changed"` (0 cancels).
    // - `acc_send_rev` starts & finishes its T-2h pull cleanly.
    clock.advance_to(cycle - AUTO_CANCEL_LEAD_MS).await;
    host.management.start_scheduler(SPACE);
    host.management
        .run_auto_cancel_tick(Some(acc_pull_rev))
        .await
        .unwrap();
    let r_pull_rev = &host.list_auto_cancels(acc_pull_rev).await[0];
    assert_eq!(r_pull_rev.state, AutoCancelState::Alerted);
    assert_eq!(
        r_pull_rev.alert.as_deref(),
        Some("account_or_credential_revision_changed")
    );

    host.management
        .run_auto_cancel_tick(Some(acc_send_rev))
        .await
        .unwrap();
    let r_send_t1 = &host.list_auto_cancels(acc_send_rev).await[0];
    let send_cmd = r_send_t1.pull_command_ids.last().unwrap().clone();
    let send_item = r_send_t1.subscription_item_id.clone().unwrap();
    host.wait_for_run_finished(&send_item, &send_cmd).await;

    // Item 3b: Disable+re-enable `acc_send_rev` AFTER pull settled, BEFORE send tick!
    bump_account_revision(acc_send_rev).await;
    host.management
        .run_auto_cancel_tick(Some(acc_send_rev))
        .await
        .unwrap();
    let r_send_rev = &host.list_auto_cancels(acc_send_rev).await[0];
    assert_eq!(r_send_rev.state, AutoCancelState::Alerted);
    assert_eq!(
        r_send_rev.alert.as_deref(),
        Some("account_or_credential_revision_changed")
    );

    // Item 1 & Item 4: First tick for `acc` arrives AFTER T-15min (`cycle - 10min`)!
    clock.advance_to(cycle - 10 * 60 * 1000).await;
    host.management
        .run_auto_cancel_tick(Some(acc))
        .await
        .unwrap();
    let list_a = host.list_auto_cancels(acc).await;

    let r_lp = list_a
        .iter()
        .find(|r| r.target_key == "creator/late-paused")
        .unwrap();
    assert_eq!(r_lp.state, AutoCancelState::Alerted);
    assert_eq!(
        r_lp.alert.as_deref(),
        Some("subscription_paused:credentials")
    );

    let r_ld = list_a
        .iter()
        .find(|r| r.target_key == "creator/late-drifted")
        .unwrap();
    assert_eq!(r_ld.state, AutoCancelState::Alerted);
    assert_eq!(
        r_ld.alert.as_deref(),
        Some("subscription_config_fingerprint_changed")
    );

    let r_wc = list_a
        .iter()
        .find(|r| r.target_key == "creator/wrong-coll")
        .unwrap();
    assert_eq!(r_wc.state, AutoCancelState::Alerted);
    assert_eq!(
        r_wc.alert.as_deref(),
        Some("missing_valid_subscription_association")
    );

    let r_lv = list_a
        .iter()
        .find(|r| r.target_key == "creator/late-valid")
        .unwrap();
    assert_eq!(r_lv.state, AutoCancelState::Completed);
    assert!(
        r_lv.incomplete_items
            .iter()
            .any(|s| s == "unsettled_checkpoint" || s == "timeout_before_settlement"),
        "expected incomplete audit markers on late priority override, got {:?}",
        r_lv.incomplete_items
    );

    // ONLY `creator/late-valid` may have sent an external cancel!
    let cancels = state.lock().await.cancel_calls.clone();
    assert_eq!(cancels.len(), 1);
    assert_eq!(cancels[0].1, "creator/late-valid");

    let (_root, url) = host.close().await;
    check_offline_url(&url).await;
}

/// 8. P1 Regressions (Items 5, 6, 7, 14):
/// - Item 5: Fresh run returning empty/absent checkpoint does NOT certify from stale prior checkpoint;
///   explicitly returning unchanged checkpoint DOES certify.
/// - Item 6: Durable `finished_at_ms >= T-15min` enforces timeout policy (default blocks with 0 cancels;
///   explicit `anti_renewal_priority == true` records `"settled_after_timeout_cutoff"` and cancels).
/// - Item 7: Live Catalog revision edit or clock crossing `billing_cycle_at_ms` rechecked INSIDE the
///   SQL send transaction lock rejects send atomically (0 cancels).
/// - Item 14: Intervening preview (`dry_run`) after targeted pull finishes does NOT overwrite retained
///   execution proof keyed by `pull_command_ids.last()`.
#[tokio::test(start_paused = true)]
async fn w3a_p1_checkpoint_proof_retention_and_finished_cutoff() {
    let clock = VirtualClock::new(base_time_ms());
    let mut host = VirtualHost::open(clock.clone()).await;
    let state = Arc::new(Mutex::new(MockState::new(PROVIDER, ARTIFACT, true)));
    host.attach_provider(state.clone(), None).await;

    let now = clock.now_ms();
    let cycle = now + 4 * 60 * 60 * 1000;
    let lib = host.library();

    let acc = host.create_account(PROVIDER, "remote-p1cp", "P1CP").await;
    host.save_credential(acc, 0, "sid=p1cp").await;
    host.set_rule(
        acc,
        COLLECTION_MEMBERSHIPS,
        0,
        ReconciliationMode::Conservative,
        Some(AutoCancelPolicy {
            enabled: true,
            target_overrides: BTreeMap::new(),
            route: direct_route(),
            reason_id: None,
            anti_renewal_priority: false,
        }),
        None,
    )
    .await;

    // Dedicated accounts for the two intentionally blocked late-finish pulls so per-account
    // subscription serialization does not block each other or the non-blocked targets on `acc`.
    let acc_lfd = host
        .create_account(PROVIDER, "remote-p1cp-lfd", "P1CP-LFD")
        .await;
    host.save_credential(acc_lfd, 0, "sid=p1cp-lfd").await;
    host.set_rule(
        acc_lfd,
        COLLECTION_MEMBERSHIPS,
        0,
        ReconciliationMode::Conservative,
        Some(AutoCancelPolicy {
            enabled: true,
            target_overrides: BTreeMap::new(),
            route: direct_route(),
            reason_id: None,
            anti_renewal_priority: false,
        }),
        None,
    )
    .await;

    let acc_lfp = host
        .create_account(PROVIDER, "remote-p1cp-lfp", "P1CP-LFP")
        .await;
    host.save_credential(acc_lfp, 0, "sid=p1cp-lfp").await;
    host.set_rule(
        acc_lfp,
        COLLECTION_MEMBERSHIPS,
        0,
        ReconciliationMode::Conservative,
        Some(AutoCancelPolicy {
            enabled: true,
            target_overrides: BTreeMap::new(),
            route: direct_route(),
            reason_id: None,
            anti_renewal_priority: false,
        }),
        None,
    )
    .await;

    let late_def_entered = Arc::new(Notify::new());
    let late_def_release = Arc::new(Notify::new());
    let late_prio_entered = Arc::new(Notify::new());
    let late_prio_release = Arc::new(Notify::new());

    {
        let mut s = state.lock().await;
        for (cookie, remote) in [
            ("sid=p1cp", "remote-p1cp"),
            ("sid=p1cp-lfd", "remote-p1cp-lfd"),
            ("sid=p1cp-lfp", "remote-p1cp-lfp"),
        ] {
            s.whoami_by_cookie.insert(
                cookie.into(),
                p::AccountIdentity {
                    remote_account: typed_ref("account", remote),
                    display_name: None,
                    handle: None,
                },
            );
        }
        let mut rows = Vec::new();
        for (target, plan) in [
            ("creator/cp-absent", "p-cpa"),
            ("creator/cp-unchanged", "p-cpu"),
            ("creator/lock-rev-edit", "p-lre"),
            ("creator/lock-deadline", "p-ldl"),
            ("creator/retained-proof", "p-ret"),
        ] {
            let m = active_membership(target, plan, "Monthly", Some(cycle), None, false);
            s.set_review(
                "remote-p1cp",
                target,
                plan,
                Some(make_terms(
                    m.clone(),
                    p::CancellationEffect::KeepAccessUntilExpiry,
                    vec![],
                    "$10",
                )),
            );
            rows.push(p::InventoryObservation::Membership { membership: m });
        }
        s.set_page("remote-p1cp", COLLECTION_MEMBERSHIPS, rows, true);

        for (remote, target, plan) in [
            ("remote-p1cp-lfd", "creator/late-fin-def", "p-lfd"),
            ("remote-p1cp-lfp", "creator/late-fin-prio", "p-lfp"),
        ] {
            let m = active_membership(target, plan, "Monthly", Some(cycle), None, false);
            s.set_review(
                remote,
                target,
                plan,
                Some(make_terms(
                    m.clone(),
                    p::CancellationEffect::KeepAccessUntilExpiry,
                    vec![],
                    "$10",
                )),
            );
            s.set_page(
                remote,
                COLLECTION_MEMBERSHIPS,
                vec![p::InventoryObservation::Membership { membership: m }],
                true,
            );
        }

        // Item 5a: absent checkpoint (`vec![]`) on T-2h run even though stale checkpoint exists!
        s.push_discover(
            "creator/cp-absent",
            DiscoverStep::Publish {
                items: vec![],
                checkpoint: vec![],
            },
        );
        // Item 5b: explicitly returns unchanged checkpoint `b"cp-same"`.
        s.push_discover(
            "creator/cp-unchanged",
            DiscoverStep::Publish {
                items: vec![],
                checkpoint: b"cp-same".to_vec(),
            },
        );
        // Item 6: block until clock reaches T-14min, then finish cleanly!
        s.push_discover(
            "creator/late-fin-def",
            DiscoverStep::Block {
                entered: late_def_entered.clone(),
                release: late_def_release.clone(),
                then: Box::new(DiscoverStep::Publish {
                    items: vec![MockMedia::new("creator/late-fin-def", "lfd-1")],
                    checkpoint: b"cp-lfd".to_vec(),
                }),
            },
        );
        s.push_discover(
            "creator/late-fin-prio",
            DiscoverStep::Block {
                entered: late_prio_entered.clone(),
                release: late_prio_release.clone(),
                then: Box::new(DiscoverStep::Publish {
                    items: vec![MockMedia::new("creator/late-fin-prio", "lfp-1")],
                    checkpoint: b"cp-lfp".to_vec(),
                }),
            },
        );
        // Items 7 & 14: normal T-2h pulls finish cleanly.
        for (target, cp) in [
            ("creator/lock-rev-edit", "cp-lre"),
            ("creator/lock-deadline", "cp-ldl"),
            ("creator/retained-proof", "cp-ret"),
        ] {
            s.push_discover(
                target,
                DiscoverStep::Publish {
                    items: vec![MockMedia::new(target, cp)],
                    checkpoint: cp.as_bytes().to_vec(),
                },
            );
        }
        // Intervening preview (`dry_run`) step for `creator/retained-proof`!
        s.push_discover(
            "creator/retained-proof",
            DiscoverStep::Publish {
                items: vec![MockMedia::new("creator/retained-proof", "preview-only")],
                checkpoint: b"cp-preview".to_vec(),
            },
        );
    }

    for account in [acc, acc_lfd, acc_lfp] {
        host.refresh_and_apply(account, COLLECTION_MEMBERSHIPS)
            .await;
        host.defer_periodic_checks(account, COLLECTION_MEMBERSHIPS, cycle + 86_400_000)
            .await;
    }

    // Opt `creator/late-fin-prio` into per-contract `anti_renewal_priority = true`.
    host.inventory(Action::ConfigureAutoCancel {
        account_id: acc_lfp,
        workspace_id: SPACE.into(),
        provider_id: PROVIDER.into(),
        target_key: "creator/late-fin-prio".into(),
        plan_key: "p-lfp".into(),
        billing_cycle_at_ms: cycle,
        route: None,
        reason_id: None,
        anti_renewal_priority: true,
    })
    .await
    .unwrap();

    let mut assocs = Vec::new();
    for account in [acc, acc_lfd, acc_lfp] {
        let Reply::Associations(page) = host
            .inventory(Action::ListAssociations {
                account_id: account,
                collection: COLLECTION_MEMBERSHIPS.into(),
            })
            .await
            .unwrap()
        else {
            panic!("expected associations");
        };
        assocs.extend(page);
    }
    let item_for = |target: &str| {
        assocs
            .iter()
            .find(|a| a.target_key == target)
            .unwrap()
            .item_id
            .clone()
    };

    // Seed prior checkpoints on `cp-absent` (`b"cp-stale"`) and `cp-unchanged` (`b"cp-same"`).
    for (target, cp) in [
        ("creator/cp-absent", b"cp-stale".as_slice()),
        ("creator/cp-unchanged", b"cp-same".as_slice()),
    ] {
        use sea_orm::{ActiveModelTrait, EntityTrait, IntoActiveModel, Set};
        let item_id = item_for(target);
        let sub = lib.catalog().subscription(item_id.clone()).await.unwrap();
        host.management
            .store
            .observe_subscription(SPACE, &sub, clock.now_ms())
            .await
            .unwrap();
        let row = crate::store::entities::subscription_runtime::Entity::find_by_id(&item_id)
            .one(&host.management.store.connection)
            .await
            .unwrap()
            .unwrap();
        let mut am = row.into_active_model();
        am.checkpoint_bytes = Set(cp.to_vec());
        am.update(&host.management.store.connection).await.unwrap();
    }

    host.management.start_scheduler(SPACE);
    clock.advance_to(cycle - AUTO_CANCEL_LEAD_MS).await;

    // Tick 1: trigger T-2h pulls for all 7 targets.
    for account in [acc, acc_lfd, acc_lfp] {
        host.management
            .run_auto_cancel_tick(Some(account))
            .await
            .unwrap();
    }
    late_def_entered.notified().await;
    late_prio_entered.notified().await;

    let list_t1 = host.list_auto_cancels(acc).await;
    let list_t1_lfd = host.list_auto_cancels(acc_lfd).await;
    let list_t1_lfp = host.list_auto_cancels(acc_lfp).await;
    for target in [
        "creator/cp-absent",
        "creator/cp-unchanged",
        "creator/lock-rev-edit",
        "creator/lock-deadline",
        "creator/retained-proof",
    ] {
        let r = list_t1.iter().find(|r| r.target_key == target).unwrap();
        let cmd = r.pull_command_ids.last().unwrap().clone();
        host.wait_for_run_finished(&item_for(target), &cmd).await;
    }

    // Item 14: Run an intervening `dry_run` preview on `creator/retained-proof` BEFORE tick 2,
    // overwriting `ext.last_run_proof` while `ext.retained_run_proofs[cmd]` stays intact!
    {
        let ret_item = item_for("creator/retained-proof");
        let ret_key = SubscriptionKey {
            workspace_id: SPACE.into(),
            item_id: ret_item.clone(),
            ..Default::default()
        };
        host.management
            .store
            .put_backfill(
                &ret_key,
                PutSubscriptionBackfillRequest {
                    key: Some(ret_key.clone()).into(),
                    window_id: id(),
                    after: b"p0".to_vec(),
                    through: b"p9".to_vec(),
                    dry_run: true,
                    archive: false,
                    expected_revision: 0,
                    ..Default::default()
                },
                clock.now_ms(),
            )
            .await
            .unwrap();
        let ret_sub = lib.catalog().subscription(ret_item.clone()).await.unwrap();
        let caps = mock_target_caps();
        let prev_run = host
            .management
            .store
            .admit_subscription(SPACE, &ret_sub, ARTIFACT, None, Some(&caps), clock.now_ms())
            .await
            .unwrap()
            .unwrap();
        assert!(prev_run.dry_request.is_some());
        host.management.store.schedule_changed.notify_one();
        host.wait_for_run_finished(&ret_item, &prev_run.command_id)
            .await;
    }

    // Item 7a: Call `fence_auto_cancel_for_send` directly AFTER mutating a security-critical
    // Catalog field on `creator/lock-rev-edit`!
    {
        let lre_item = item_for("creator/lock-rev-edit");
        let sub = lib.catalog().subscription(lre_item.clone()).await.unwrap();
        let mut cfg = sub.subscription.config.clone();
        cfg.filters.include_tags.push("restricted".into());
        lib.catalog()
            .update_subscription(id(), lre_item, sub.revision, cfg, false)
            .await
            .unwrap();

        let lre_res = host
            .list_auto_cancels(acc)
            .await
            .into_iter()
            .find(|r| r.target_key == "creator/lock-rev-edit")
            .unwrap();
        let (acc_rec, snap) = host.management.store.inventory_account(acc).await.unwrap();
        let access = p::AccountAccess {
            provider: p::ProviderIdentity {
                provider_id: PROVIDER.into(),
                artifact: ARTIFACT.into(),
            },
            account: p::RecordRef {
                id: acc,
                revision: snap.account_revision,
            },
            credential_revision: snap.credential_revision,
            remote_account: typed_ref("account", &acc_rec.remote_id),
        };
        let terms = state
            .lock()
            .await
            .reviews
            .get(&(
                "remote-p1cp".into(),
                "creator/lock-rev-edit".into(),
                "p-lre".into(),
            ))
            .unwrap()
            .clone()
            .unwrap();
        let outcome = host
            .management
            .store
            .fence_auto_cancel_for_send(
                SPACE,
                &lre_res,
                &access,
                &terms,
                &direct_route(),
                false,
                Vec::new(),
            )
            .await
            .unwrap();
        let crate::account_inventory::auto_cancel::AutoCancelFenceOutcome::AlreadyTerminal(res) =
            outcome
        else {
            panic!(
                "expected AlreadyTerminal on live Catalog security-config change inside send lock"
            );
        };
        assert_eq!(res.state, AutoCancelState::Alerted);
        assert_eq!(
            res.alert.as_deref(),
            Some("subscription_config_fingerprint_changed")
        );
    }

    // Item 7b: Advance clock to `cycle` right before `fence_auto_cancel_for_send` on `creator/lock-deadline`
    // (then restore clock for remaining assertions) -> must revoke `"billing_cycle_passed"` inside SQL lock!
    {
        let ldl_res = host
            .list_auto_cancels(acc)
            .await
            .into_iter()
            .find(|r| r.target_key == "creator/lock-deadline")
            .unwrap();
        let (acc_rec, snap) = host.management.store.inventory_account(acc).await.unwrap();
        let access = p::AccountAccess {
            provider: p::ProviderIdentity {
                provider_id: PROVIDER.into(),
                artifact: ARTIFACT.into(),
            },
            account: p::RecordRef {
                id: acc,
                revision: snap.account_revision,
            },
            credential_revision: snap.credential_revision,
            remote_account: typed_ref("account", &acc_rec.remote_id),
        };
        let terms = state
            .lock()
            .await
            .reviews
            .get(&(
                "remote-p1cp".into(),
                "creator/lock-deadline".into(),
                "p-ldl".into(),
            ))
            .unwrap()
            .clone()
            .unwrap();
        let saved_now = clock.now_ms();
        clock.reset(cycle);
        let outcome = host
            .management
            .store
            .fence_auto_cancel_for_send(
                SPACE,
                &ldl_res,
                &access,
                &terms,
                &direct_route(),
                false,
                Vec::new(),
            )
            .await
            .unwrap();
        clock.reset(saved_now);
        let crate::account_inventory::auto_cancel::AutoCancelFenceOutcome::AlreadyTerminal(res) =
            outcome
        else {
            panic!("expected AlreadyTerminal when charge deadline reached inside send lock");
        };
        assert_eq!(res.state, AutoCancelState::Revoked);
        assert_eq!(res.revoked_reason.as_deref(), Some("billing_cycle_passed"));
    }

    // Tick 2 (before T-15min):
    // - `creator/cp-absent` -> Alerted("execution_proof_mismatch"), 0 cancels!
    // - `creator/cp-unchanged` -> Completed (explicit unchanged checkpoint accepted!), 1 cancel!
    // - `creator/retained-proof` -> Completed (retained proof survived intervening preview!), 1 cancel!
    host.management
        .run_auto_cancel_tick(Some(acc))
        .await
        .unwrap();
    let list_t2 = host.list_auto_cancels(acc).await;
    assert_eq!(
        list_t2
            .iter()
            .find(|r| r.target_key == "creator/cp-absent")
            .unwrap()
            .alert
            .as_deref(),
        Some("execution_proof_mismatch")
    );
    assert_eq!(
        list_t2
            .iter()
            .find(|r| r.target_key == "creator/cp-unchanged")
            .unwrap()
            .state,
        AutoCancelState::Completed
    );
    assert_eq!(
        list_t2
            .iter()
            .find(|r| r.target_key == "creator/retained-proof")
            .unwrap()
            .state,
        AutoCancelState::Completed
    );

    // Item 6: Advance clock to T-14min (`cycle - 14min > cutoff`), THEN release the two blocked pulls
    // so both finish cleanly with durable `finished_at_ms = cycle - 14min >= cutoff`!
    clock.advance_to(cycle - 14 * 60 * 1000).await;
    late_def_release.notify_waiters();
    late_prio_release.notify_waiters();
    for (target, list) in [
        ("creator/late-fin-def", &list_t1_lfd),
        ("creator/late-fin-prio", &list_t1_lfp),
    ] {
        let r = list.iter().find(|r| r.target_key == target).unwrap();
        let cmd = r.pull_command_ids.last().unwrap().clone();
        let finished = host.wait_for_run_finished(&item_for(target), &cmd).await;
        assert_eq!(finished.state, "completed");
        assert!(finished.finished_at_ms.unwrap() >= cycle - AUTO_CANCEL_TIMEOUT_MARGIN_MS);
    }

    // Tick 3: `late-fin-def` MUST alert `"timeout_before_settlement"` (0 cancels!),
    // while `late-fin-prio` records `"settled_after_timeout_cutoff"` and cancels once!
    for account in [acc_lfd, acc_lfp] {
        host.management
            .run_auto_cancel_tick(Some(account))
            .await
            .unwrap();
    }
    let list_t3_lfd = host.list_auto_cancels(acc_lfd).await;
    let r_lfd = list_t3_lfd
        .iter()
        .find(|r| r.target_key == "creator/late-fin-def")
        .unwrap();
    assert_eq!(r_lfd.state, AutoCancelState::Alerted);
    assert_eq!(r_lfd.alert.as_deref(), Some("timeout_before_settlement"));

    let list_t3_lfp = host.list_auto_cancels(acc_lfp).await;
    let r_lfp = list_t3_lfp
        .iter()
        .find(|r| r.target_key == "creator/late-fin-prio")
        .unwrap();
    assert_eq!(r_lfp.state, AutoCancelState::Completed);
    assert!(
        r_lfp
            .incomplete_items
            .iter()
            .any(|s| s == "settled_after_timeout_cutoff")
    );

    let cancelled_targets: BTreeSet<String> = state
        .lock()
        .await
        .cancel_calls
        .iter()
        .map(|(_, t, _, _)| t.clone())
        .collect();
    assert_eq!(
        cancelled_targets,
        BTreeSet::from([
            "creator/cp-unchanged".to_owned(),
            "creator/retained-proof".to_owned(),
            "creator/late-fin-prio".to_owned(),
        ])
    );

    let (_root, url) = host.close().await;
    check_offline_url(&url).await;
}

/// 9. P1 Regressions (Items 8, 9, 10, 11, 12, 13):
/// - Item 8: Verified `KeepAccessUntilExpiry` (`RenewalOff`) fence stays closed for the SAME billing cycle.
/// - Item 9: New cycle reservation never adopts a prior cycle's active cancel fence (`"prior_cycle_fence_active"`).
/// - Item 10: Deduplicate reservations across workspaces by `(account_id, target_key, plan_key, billing_cycle_at_ms)`.
/// - Item 11: Manual `ReserveAutoCancel` with `collection = None` pins the authoritative collection and rejects missing/ambiguous collections.
/// - Item 12: `ReserveAutoCancel` & `ConfigureAutoCancel` replay safety via persisted `command_id` + fingerprint.
/// - Item 13: Pending `MirrorPause` & `AutoCancelCandidate` persisted atomically with `apply_inventory` survive crash/restart and drain cleanly.
#[tokio::test(start_paused = true)]
async fn w3a_p1_fences_dedup_collection_pin_replay_and_durable_effects() {
    let clock = VirtualClock::new(base_time_ms());
    let mut host = VirtualHost::open(clock.clone()).await;
    let state = Arc::new(Mutex::new(MockState::new(PROVIDER, ARTIFACT, true)));
    host.attach_provider(state.clone(), None).await;

    let now = clock.now_ms();
    let cycle1 = now + 4 * 60 * 60 * 1000;
    let cycle2 = cycle1 + 30 * 24 * 60 * 60 * 1000;

    let acc = host.create_account(PROVIDER, "remote-p1f", "P1F").await;
    host.save_credential(acc, 0, "sid=p1f").await;
    host.set_rule(
        acc,
        COLLECTION_MEMBERSHIPS,
        0,
        ReconciliationMode::Mirror,
        Some(AutoCancelPolicy {
            enabled: true,
            target_overrides: BTreeMap::new(),
            route: direct_route(),
            reason_id: Some("done".into()),
            anti_renewal_priority: false,
        }),
        None,
    )
    .await;
    host.set_rule(
        acc,
        COLLECTION_FOLLOWING,
        0,
        ReconciliationMode::Conservative,
        None,
        None,
    )
    .await;

    let reasons = vec![reason("done", "Done")];
    {
        let mut s = state.lock().await;
        s.whoami_by_cookie.insert(
            "sid=p1f".into(),
            p::AccountIdentity {
                remote_account: typed_ref("account", "remote-p1f"),
                display_name: None,
                handle: None,
            },
        );
        let m_pin = active_membership(
            "creator/manual-pin",
            "p-pin",
            "Monthly",
            Some(cycle1),
            None,
            false,
        );
        let m_prior = active_membership(
            "creator/prior-fence",
            "p-pf",
            "Monthly",
            Some(cycle1),
            None,
            false,
        );
        let m_mirror = active_membership(
            "creator/crash-mirror",
            "p-cm",
            "Monthly",
            Some(cycle1),
            None,
            false,
        );
        for m in [&m_pin, &m_prior, &m_mirror] {
            s.set_review(
                "remote-p1f",
                &m.key.target.key,
                &m.key.plan.key,
                Some(make_terms(
                    m.clone(),
                    p::CancellationEffect::KeepAccessUntilExpiry,
                    reasons.clone(),
                    "$10",
                )),
            );
        }
        // Only put `prior-fence` and `crash-mirror` in initial Mirror snapshot (not `manual-pin` yet).
        s.set_page(
            "remote-p1f",
            COLLECTION_MEMBERSHIPS,
            vec![
                p::InventoryObservation::Membership {
                    membership: m_prior,
                },
                p::InventoryObservation::Membership {
                    membership: m_mirror,
                },
            ],
            true,
        );
        // Put `manual-pin` on a separate non-auto-cancel account OR reserve manually on `acc` before rule creates it:
        s.set_page(
            "remote-p1f",
            COLLECTION_FOLLOWING,
            vec![p::InventoryObservation::Follow {
                target: typed_ref("creator", "creator/unrelated-follow"),
                label: "Unrelated".into(),
                target_handle: None,
            }],
            true,
        );
        s.push_discover(
            "creator/prior-fence",
            DiscoverStep::Publish {
                items: vec![MockMedia::new("creator/prior-fence", "pf-1")],
                checkpoint: b"cp-pf".to_vec(),
            },
        );
    }

    host.refresh_and_apply(acc, COLLECTION_MEMBERSHIPS).await;
    host.refresh_and_apply(acc, COLLECTION_FOLLOWING).await;

    // Item 11 (missing collection rejected) + Item 11 (pin authoritative collection) + Item 10 (cross-workspace dedup)
    // + Item 12 (command replay safety) on dedicated account `acc_man` without rule auto-cancel!
    let acc_man = host.create_account(PROVIDER, "remote-p1m", "P1M").await;
    host.save_credential(acc_man, 0, "sid=p1m").await;
    host.set_rule(
        acc_man,
        COLLECTION_MEMBERSHIPS,
        0,
        ReconciliationMode::Conservative,
        None,
        None,
    )
    .await;
    {
        let mut s = state.lock().await;
        s.whoami_by_cookie.insert(
            "sid=p1m".into(),
            p::AccountIdentity {
                remote_account: typed_ref("account", "remote-p1m"),
                display_name: None,
                handle: None,
            },
        );
        let m_pin = active_membership(
            "creator/manual-pin",
            "p-pin",
            "Monthly",
            Some(cycle1),
            None,
            false,
        );
        s.set_review(
            "remote-p1m",
            "creator/manual-pin",
            "p-pin",
            Some(make_terms(
                m_pin.clone(),
                p::CancellationEffect::KeepAccessUntilExpiry,
                reasons.clone(),
                "$10",
            )),
        );
        s.set_page(
            "remote-p1m",
            COLLECTION_MEMBERSHIPS,
            vec![p::InventoryObservation::Membership { membership: m_pin }],
            true,
        );
        s.set_page("remote-p1m", COLLECTION_FOLLOWING, Vec::new(), true);
    }
    // Before observing `creator/manual-pin`, manual ReserveAutoCancel with `collection: None` MUST fail!
    let missing_coll = host
        .inventory(Action::ReserveAutoCancel {
            account_id: acc_man,
            workspace_id: SPACE.into(),
            collection: None,
            key: membership_key("creator/manual-pin", "p-pin"),
            route: direct_route(),
            reason_id: Some("done".into()),
            anti_renewal_priority: false,
        })
        .await
        .unwrap_err();
    assert_eq!(
        missing_coll.cause.code(),
        connectrpc::ErrorCode::InvalidArgument
    );

    host.refresh_and_apply(acc_man, COLLECTION_MEMBERSHIPS)
        .await;
    // Now manual ReserveAutoCancel with `collection: None` pins `collection == Some("memberships")`!
    let reserve_cmd = Uuid::now_v7();
    let Reply::AutoCancel(reserved) = host
        .management
        .account_inventory(Command {
            command_id: reserve_cmd,
            action: Action::ReserveAutoCancel {
                account_id: acc_man,
                workspace_id: SPACE.into(),
                collection: None,
                key: membership_key("creator/manual-pin", "p-pin"),
                route: direct_route(),
                reason_id: Some("done".into()),
                anti_renewal_priority: false,
            },
        })
        .await
        .unwrap()
    else {
        panic!("expected reservation");
    };
    assert_eq!(reserved.collection.as_deref(), Some(COLLECTION_MEMBERSHIPS));

    // Refresh an UNRELATED collection (`follows`) -> pinned reservation MUST remain Scheduled!
    host.refresh_and_apply(acc_man, COLLECTION_FOLLOWING).await;
    assert_eq!(
        host.list_auto_cancels(acc_man).await[0].state,
        AutoCancelState::Scheduled
    );

    // Item 10: Reserving the exact same `(account, target, plan, cycle)` in a SECOND workspace MUST
    // be rejected with Conflict (cross-workspace deduplication)!
    let dup_ws_err = host
        .inventory(Action::ReserveAutoCancel {
            account_id: acc_man,
            workspace_id: "w3a-second-workspace".into(),
            collection: Some(COLLECTION_MEMBERSHIPS.into()),
            key: membership_key("creator/manual-pin", "p-pin"),
            route: direct_route(),
            reason_id: Some("done".into()),
            anti_renewal_priority: false,
        })
        .await
        .unwrap_err();
    assert_eq!(dup_ws_err.cause.code(), connectrpc::ErrorCode::Aborted);
    assert_eq!(host.list_auto_cancels(acc_man).await.len(), 1);

    // Item 12: Mutate via ConfigureAutoCancel with `cfg_cmd`, then replay BOTH `reserve_cmd` and
    // `cfg_cmd` (same payload -> returns original receipt without re-applying; mismatched payload -> Conflict!).
    let cfg_cmd = Uuid::now_v7();
    let Reply::AutoCancel(configured) = host
        .management
        .account_inventory(Command {
            command_id: cfg_cmd,
            action: Action::ConfigureAutoCancel {
                account_id: acc_man,
                workspace_id: SPACE.into(),
                provider_id: PROVIDER.into(),
                target_key: "creator/manual-pin".into(),
                plan_key: "p-pin".into(),
                billing_cycle_at_ms: cycle1,
                route: None,
                reason_id: None,
                anti_renewal_priority: true,
            },
        })
        .await
        .unwrap()
    else {
        panic!("expected configured reservation");
    };
    assert!(configured.anti_renewal_priority);

    // Replaying original `reserve_cmd` returns original `reserved` receipt (`anti_renewal_priority == false`)
    // WITHOUT reverting live DB state (`anti_renewal_priority == true`)!
    let Reply::AutoCancel(replayed_reserve) = host
        .management
        .account_inventory(Command {
            command_id: reserve_cmd,
            action: Action::ReserveAutoCancel {
                account_id: acc_man,
                workspace_id: SPACE.into(),
                collection: None,
                key: membership_key("creator/manual-pin", "p-pin"),
                route: direct_route(),
                reason_id: Some("done".into()),
                anti_renewal_priority: false,
            },
        })
        .await
        .unwrap()
    else {
        panic!("expected replayed reservation");
    };
    assert_eq!(*replayed_reserve, *reserved);
    assert!(
        host.list_auto_cancels(acc_man).await[0].anti_renewal_priority,
        "replaying ReserveAutoCancel must not clobber subsequent ConfigureAutoCancel"
    );

    // Replaying `cfg_cmd` with identical payload returns `configured`; with different payload returns Conflict!
    let Reply::AutoCancel(replayed_cfg) = host
        .management
        .account_inventory(Command {
            command_id: cfg_cmd,
            action: Action::ConfigureAutoCancel {
                account_id: acc_man,
                workspace_id: SPACE.into(),
                provider_id: PROVIDER.into(),
                target_key: "creator/manual-pin".into(),
                plan_key: "p-pin".into(),
                billing_cycle_at_ms: cycle1,
                route: None,
                reason_id: None,
                anti_renewal_priority: true,
            },
        })
        .await
        .unwrap()
    else {
        panic!("expected replayed config");
    };
    assert_eq!(*replayed_cfg, *configured);

    let conflict_cfg = host
        .management
        .account_inventory(Command {
            command_id: cfg_cmd,
            action: Action::ConfigureAutoCancel {
                account_id: acc_man,
                workspace_id: SPACE.into(),
                provider_id: PROVIDER.into(),
                target_key: "creator/manual-pin".into(),
                plan_key: "p-pin".into(),
                billing_cycle_at_ms: cycle1,
                route: None,
                reason_id: None,
                anti_renewal_priority: false,
            },
        })
        .await
        .unwrap_err();
    assert_eq!(conflict_cfg.cause.code(), connectrpc::ErrorCode::Aborted);

    // Item 8 & Item 9: Complete a KeepAccessUntilExpiry (`RenewalOff`) cancel on `creator/prior-fence`
    // for `cycle1`, verify a SAME-CYCLE snapshot keeps the fence closed (Item 8), AND verify a new
    // `cycle2` reservation NEVER adopts `cycle1`'s active fence as `Completed` (Item 9)!
    let Reply::Cancellation(pf_rev) = host
        .inventory(Action::ReviewCancellation {
            account_id: acc,
            key: membership_key("creator/prior-fence", "p-pf"),
            route: direct_route(),
        })
        .await
        .unwrap()
    else {
        panic!("expected review");
    };
    let Reply::Cancellation(pf_sent) = host
        .inventory(Action::ConfirmCancellation {
            preview_id: pf_rev.preview_id,
            digest: pf_rev.digest.clone(),
            reason: Some("done".into()),
        })
        .await
        .unwrap()
    else {
        panic!("expected cancellation");
    };
    assert_eq!(
        pf_sent.state,
        inventory::CancellationState::PendingVerification
    );
    let Reply::Cancellation(pf_done) = host
        .inventory(Action::VerifyCancellation {
            preview_id: pf_rev.preview_id,
            route: direct_route(),
        })
        .await
        .unwrap()
    else {
        panic!("expected verified cancellation");
    };
    assert_eq!(pf_done.state, inventory::CancellationState::RenewalOff);

    // Item 8: Re-apply a snapshot reporting the SAME cycle1 with `renews = true` -> fence MUST stay closed!
    host.refresh_and_apply(acc, COLLECTION_MEMBERSHIPS).await;
    let same_cycle_err = host
        .inventory(Action::ReviewCancellation {
            account_id: acc,
            key: membership_key("creator/prior-fence", "p-pf"),
            route: direct_route(),
        })
        .await
        .unwrap_err();
    assert_eq!(
        same_cycle_err.cause.code(),
        connectrpc::ErrorCode::Aborted,
        "KeepAccessUntilExpiry fence must stay closed for the same billing cycle"
    );

    // Item 9: Update local observation to `cycle2` via an incomplete snapshot (`complete = false`,
    // which does NOT release `cycle1`'s active `RenewalOff` fence!), reserve `cycle2`, settle its
    // T-2h pull, and verify `fence_auto_cancel_for_send` alerts `"prior_cycle_fence_active"`
    // (NEVER marking `cycle2` `Completed` from `cycle1`'s receipt!).
    {
        let mut s = state.lock().await;
        let m_c2 = active_membership(
            "creator/prior-fence",
            "p-pf",
            "Monthly",
            Some(cycle2),
            None,
            false,
        );
        s.set_review(
            "remote-p1f",
            "creator/prior-fence",
            "p-pf",
            Some(make_terms(
                m_c2.clone(),
                p::CancellationEffect::KeepAccessUntilExpiry,
                reasons.clone(),
                "$10",
            )),
        );
        s.set_page(
            "remote-p1f",
            COLLECTION_MEMBERSHIPS,
            vec![p::InventoryObservation::Membership { membership: m_c2 }],
            false,
        );
    }
    host.refresh_and_apply(acc, COLLECTION_MEMBERSHIPS).await;
    host.defer_periodic_checks(acc, COLLECTION_MEMBERSHIPS, cycle2 + 86_400_000)
        .await;
    clock.advance_to(cycle2 - AUTO_CANCEL_LEAD_MS).await;
    host.management
        .run_auto_cancel_tick(Some(acc))
        .await
        .unwrap();
    let r_c2_t1 = host
        .list_auto_cancels(acc)
        .await
        .into_iter()
        .find(|r| r.target_key == "creator/prior-fence" && r.billing_cycle_at_ms == cycle2)
        .unwrap();
    let pf_cmd = r_c2_t1.pull_command_ids.last().unwrap().clone();
    let pf_item = r_c2_t1.subscription_item_id.clone().unwrap();
    // Queue the pull before the unrelated following subscription can claim the account.
    host.management.start_scheduler(SPACE);
    host.wait_for_run_finished(&pf_item, &pf_cmd).await;

    let cancels_before_c2 = state.lock().await.cancel_calls.len();
    host.management
        .run_auto_cancel_tick(Some(acc))
        .await
        .unwrap();
    let r_c2_t2 = host
        .list_auto_cancels(acc)
        .await
        .into_iter()
        .find(|r| r.target_key == "creator/prior-fence" && r.billing_cycle_at_ms == cycle2)
        .unwrap();
    assert_eq!(r_c2_t2.state, AutoCancelState::Alerted);
    assert_eq!(r_c2_t2.alert.as_deref(), Some("prior_cycle_fence_active"));
    assert_eq!(state.lock().await.cancel_calls.len(), cancels_before_c2);

    // Item 13: Crash/restart right after `apply_inventory_with_metadata` (BEFORE runtime drains
    // effects)! Remove `creator/crash-mirror` (triggering durable `MirrorPause`) AND introduce
    // `creator/crash-new-ac` (triggering durable `AutoCancelCandidate`) in ONE batch!
    let cycle3 = cycle2 + 30 * 24 * 60 * 60 * 1000;
    let m_new_ac = active_membership(
        "creator/crash-new-ac",
        "p-nac",
        "Monthly",
        Some(cycle3),
        None,
        false,
    );
    {
        let mut s = state.lock().await;
        s.set_review(
            "remote-p1f",
            "creator/crash-new-ac",
            "p-nac",
            Some(make_terms(
                m_new_ac.clone(),
                p::CancellationEffect::KeepAccessUntilExpiry,
                reasons.clone(),
                "$10",
            )),
        );
        s.set_page(
            "remote-p1f",
            COLLECTION_MEMBERSHIPS,
            vec![p::InventoryObservation::Membership {
                membership: m_new_ac,
            }],
            true,
        );
    }
    let mirror_item_id = {
        let Reply::Associations(assocs) = host
            .inventory(Action::ListAssociations {
                account_id: acc,
                collection: COLLECTION_MEMBERSHIPS.into(),
            })
            .await
            .unwrap()
        else {
            panic!("expected associations");
        };
        assocs
            .iter()
            .find(|a| a.target_key == "creator/crash-mirror")
            .unwrap()
            .item_id
            .clone()
    };

    // Refresh + Apply at store layer ONLY (simulating process crash before `drain_pending_inventory_effects`!).
    let Reply::Batch(batch) = host
        .inventory(Action::Refresh {
            account_id: acc,
            collection: COLLECTION_MEMBERSHIPS.into(),
            route: direct_route(),
            page_size: 50,
        })
        .await
        .unwrap()
    else {
        panic!("expected batch");
    };
    host.management
        .store
        .apply_inventory_with_metadata(batch.batch_id, batch.base_revision, None)
        .await
        .unwrap();
    host.management
        .store
        .publish_inventory(batch.batch_id, &CancellationToken::new())
        .await
        .unwrap();

    // Verify BOTH durable pending effects exist in SQLite BEFORE restart!
    let pending_before = host
        .management
        .store
        .list_pending_inventory_effects(Some(acc))
        .await
        .unwrap();
    assert!(
        pending_before
            .iter()
            .any(|e| matches!(e.payload, crate::store::records::PendingInventoryEffectPayload::MirrorPause { ref item_id, .. } if item_id == &mirror_item_id)),
        "MirrorPause must be durably persisted in Apply tx: {pending_before:?}"
    );
    assert!(
        pending_before
            .iter()
            .any(|e| matches!(e.payload, crate::store::records::PendingInventoryEffectPayload::AutoCancelCandidate { ref membership, .. } if membership.key.target.key == "creator/crash-new-ac")),
        "AutoCancelCandidate must be durably persisted in Apply tx: {pending_before:?}"
    );
    // Subscription is NOT paused yet (crash happened before runtime drain!).
    assert!(
        host.library()
            .catalog()
            .subscription(mirror_item_id.clone())
            .await
            .unwrap()
            .subscription
            .config
            .enabled
    );

    // Close and REOPEN host from SQLite!
    let (root, url) = host.close().await;
    check_offline_url(&url).await;
    let mut host = VirtualHost::open_in(root, clock.clone()).await;
    host.attach_provider(state.clone(), None).await;

    // Running a normal tick after restart MUST drain BOTH durable pending effects!
    host.management
        .run_auto_cancel_tick(Some(acc))
        .await
        .unwrap();
    assert!(
        !host
            .library()
            .catalog()
            .subscription(mirror_item_id)
            .await
            .unwrap()
            .subscription
            .config
            .enabled,
        "MirrorPause must execute and pause subscription after restart"
    );
    assert!(
        host.list_auto_cancels(acc)
            .await
            .iter()
            .any(|r| r.target_key == "creator/crash-new-ac" && r.billing_cycle_at_ms == cycle3),
        "AutoCancelCandidate must create reservation after restart"
    );
    assert!(
        host.management
            .store
            .list_pending_inventory_effects(Some(acc))
            .await
            .unwrap()
            .is_empty(),
        "drained pending effects must be acknowledged & removed"
    );

    let (_root, url) = host.close().await;
    check_offline_url(&url).await;
}

/// 10. P1 Regressions (Items 15, 16, 17, 18):
/// - Item 15: Streaming BLAKE3 `progress_signature` handles retry queues > 512 KiB cleanly.
/// - Item 16: `bound_incomplete_items` strictly bounds count, per-entry bytes, and total bytes
///   within durable record limits and passes offline validation.
/// - Item 17: A failing reservation in a tick does NOT abort remaining valid reservations.
/// - Item 18: Missing provider plugin during startup leaves due reservation retryable (NOT Alerted)
///   and succeeds once the provider plugin registers.
#[tokio::test(start_paused = true)]
async fn w3a_p1_large_retry_hash_bounded_audit_isolation_and_startup() {
    // Item 15: Streaming BLAKE3 over > 512 KiB retry queue (800 keys * 800 bytes ~= 640 KiB!).
    let huge_keys: Vec<String> = (0..800)
        .map(|i| format!("retry-key-{i:04}-{}", "x".repeat(785)))
        .collect();
    let mut reversed_keys = huge_keys.clone();
    reversed_keys.reverse();
    let sig_a = crate::account_inventory::auto_cancel::progress_signature(b"cp-big", &huge_keys);
    let sig_b =
        crate::account_inventory::auto_cancel::progress_signature(b"cp-big", &reversed_keys);
    assert_eq!(sig_a.len(), 64);
    assert_eq!(
        sig_a, sig_b,
        "streaming progress_signature must be order-independent"
    );

    // Item 16: `bound_incomplete_items` caps count (<= 64), per-entry bytes (<= 256), and total
    // serialized bytes (<= 16 KiB) with an overflow digest entry.
    let raw_incomplete: Vec<String> = (0..500)
        .map(|i| format!("incomplete-{i:04}-{}", "y".repeat(900)))
        .collect();
    let bounded = crate::account_inventory::auto_cancel::bound_incomplete_items(raw_incomplete);
    assert!(bounded.len() <= 64);
    assert!(bounded.iter().all(|s| s.len() <= 256));
    let total_bytes: usize = bounded.iter().map(String::len).sum();
    assert!(total_bytes <= 16 * 1024);
    assert!(
        bounded.last().is_some_and(
            |s| s.starts_with("retry_overflow:omitted=") && s.contains(":total=500:blake3=")
        ),
        "expected overflow summary entry, got {:?}",
        bounded.last()
    );

    // Items 17 & 18: Startup missing-provider retryability + per-reservation error isolation!
    let clock = VirtualClock::new(base_time_ms());
    let mut host = VirtualHost::open(clock.clone()).await;
    let state = Arc::new(Mutex::new(MockState::new(PROVIDER, ARTIFACT, true)));
    host.attach_provider(state.clone(), None).await;

    let now = clock.now_ms();
    let cycle = now + 4 * 60 * 60 * 1000;
    let acc = host.create_account(PROVIDER, "remote-p1s", "P1S").await;
    host.save_credential(acc, 0, "sid=p1s").await;
    host.set_rule(
        acc,
        COLLECTION_MEMBERSHIPS,
        0,
        ReconciliationMode::Conservative,
        Some(AutoCancelPolicy {
            enabled: true,
            target_overrides: BTreeMap::new(),
            route: direct_route(),
            reason_id: None,
            anti_renewal_priority: false,
        }),
        None,
    )
    .await;

    {
        let mut s = state.lock().await;
        s.whoami_by_cookie.insert(
            "sid=p1s".into(),
            p::AccountIdentity {
                remote_account: typed_ref("account", "remote-p1s"),
                display_name: None,
                handle: None,
            },
        );
        let m_ok = active_membership(
            "creator/startup-ok",
            "p-ok",
            "Monthly",
            Some(cycle),
            None,
            false,
        );
        let m_bad = active_membership(
            "creator/iso-bad",
            "p-bad",
            "Monthly",
            Some(cycle),
            None,
            false,
        );
        for m in [&m_ok, &m_bad] {
            s.set_review(
                "remote-p1s",
                &m.key.target.key,
                &m.key.plan.key,
                Some(make_terms(
                    m.clone(),
                    p::CancellationEffect::KeepAccessUntilExpiry,
                    vec![],
                    "$10",
                )),
            );
        }
        s.set_page(
            "remote-p1s",
            COLLECTION_MEMBERSHIPS,
            vec![
                p::InventoryObservation::Membership { membership: m_ok },
                p::InventoryObservation::Membership { membership: m_bad },
            ],
            true,
        );
        s.push_discover(
            "creator/startup-ok",
            DiscoverStep::Publish {
                items: vec![MockMedia::new("creator/startup-ok", "ok-1")],
                checkpoint: b"cp-ok".to_vec(),
            },
        );
    }

    host.refresh_and_apply(acc, COLLECTION_MEMBERSHIPS).await;
    host.defer_periodic_checks(acc, COLLECTION_MEMBERSHIPS, cycle + 86_400_000)
        .await;

    // Also persist a reservation with `bounded` incomplete_items to confirm check_offline accepts it!
    {
        let mut res_bad = host
            .list_auto_cancels(acc)
            .await
            .into_iter()
            .find(|r| r.target_key == "creator/iso-bad")
            .unwrap();
        // Put `creator/iso-bad` into `PendingVerification` with a malformed review_preview_id
        // OR into `Scheduled` with a bad workspace? Using a malformed `review_preview_id` is
        // rejected by `validate()`, whereas putting `workspace_id = "nonexistent-ws"` causes
        // `library("nonexistent-ws")` to return `Err(Error::Closed)`? No, `library` succeeds and
        // `catalog().subscription` returns NotFound. Instead, use `PendingVerification` with a
        // valid UUID preview_id after attaching bounded `incomplete_items` on `iso-bad` — AND
        // test error isolation by injecting a reservation whose `subscription_item_id` points
        // into an uninitialized state while `account_id` is valid, plus verify `iso-bad` doesn't
        // stop `startup-ok`!
        res_bad.incomplete_items = bounded.clone();
        res_bad.workspace_id = "w3a-bad-ws".into();
        let tx = host.management.store.begin().await.unwrap();
        crate::store::records::upsert_inventory_auto_cancel_in(&tx, "w3a-bad-ws", &res_bad)
            .await
            .unwrap();
        tx.commit().await.unwrap();
    }

    // Item 18: Restart host WITHOUT attaching the provider plugin yet!
    let (root, url) = host.close().await;
    check_offline_url(&url).await;
    let mut host = VirtualHost::open_in(root, clock.clone()).await;

    clock.advance_to(cycle - AUTO_CANCEL_LEAD_MS).await;
    host.management
        .run_auto_cancel_tick(Some(acc))
        .await
        .unwrap();
    // MUST remain `Scheduled` (NOT `Alerted`!) while provider plugin is not yet registered!
    let r_waiting = host
        .list_auto_cancels(acc)
        .await
        .into_iter()
        .find(|r| r.target_key == "creator/startup-ok")
        .unwrap();
    assert_eq!(
        r_waiting.state,
        AutoCancelState::Scheduled,
        "missing provider at startup must stay retryable, not terminally Alerted"
    );
    assert!(r_waiting.alert.is_none());

    // Now attach provider plugin and run ticks (Item 17: `creator/iso-bad` fails/alerts on bad
    // workspace without aborting `creator/startup-ok` in the same tick!).
    host.attach_provider(state.clone(), None).await;
    host.management.start_scheduler(SPACE);
    host.management
        .run_auto_cancel_tick(Some(acc))
        .await
        .unwrap();
    let r_ok_t1 = host
        .list_auto_cancels(acc)
        .await
        .into_iter()
        .find(|r| r.target_key == "creator/startup-ok")
        .unwrap();
    assert_eq!(r_ok_t1.state, AutoCancelState::Pulling);
    let ok_cmd = r_ok_t1.pull_command_ids.last().unwrap().clone();
    let ok_item = r_ok_t1.subscription_item_id.clone().unwrap();
    host.wait_for_run_finished(&ok_item, &ok_cmd).await;

    host.management
        .run_auto_cancel_tick(Some(acc))
        .await
        .unwrap();
    let r_ok_done = host
        .list_auto_cancels(acc)
        .await
        .into_iter()
        .find(|r| r.target_key == "creator/startup-ok")
        .unwrap();
    assert_eq!(r_ok_done.state, AutoCancelState::Completed);
    assert_eq!(state.lock().await.cancel_calls.len(), 1);
    assert_eq!(state.lock().await.cancel_calls[0].1, "creator/startup-ok");

    let (_root, url) = host.close().await;
    check_offline_url(&url).await;
}

/// 11. P1 Regressions (Items 19, 20, 21, 22):
/// - Item 19: `whoami` auto-bind refuses accounts with prior verified binding, `inventory-readers`
///   grant, or existing subscription runs/checkpoints (even with zero inventory observations).
/// - Item 20: `refresh_browser_credential` with mismatched remote identity fails with Conflict,
///   blocks execution, and does not wake schedulers.
/// - Item 21: Credential update arriving WHILE an inventory pull is in-flight persists
///   `wake_credential_revision` and triggers an immediate follow-up pull upon completion.
/// - Item 22: `Mirror` rule excluding a still-present upstream target via `exclude_targets` unlinks
///   ONLY and does NOT pause the subscription, while true upstream removal pauses it.
#[tokio::test(start_paused = true)]
async fn w3a_p1_whoami_guards_inflight_wake_and_mirror_filter_exclusion() {
    let clock = VirtualClock::new(base_time_ms());
    let mut host = VirtualHost::open(clock.clone()).await;
    let state = Arc::new(Mutex::new(MockState::new(PROVIDER, ARTIFACT, true)));
    let decl = browser_declaration(PROVIDER);
    {
        let mut s = state.lock().await;
        for (cookie, remote) in [
            ("sid=bound-ok", "remote-bound-ok"),
            ("sid=bound-swap", "remote-other"),
            ("sid=reader-ok", "remote-reader-ok"),
            ("sid=reader-swap", "remote-other"),
            ("sid=subrun-ok", "remote-subrun-ok"),
            ("sid=subrun-swap", "remote-other"),
            ("sid=inflight-1", "remote-inflight"),
            ("sid=inflight-2", "remote-inflight"),
            ("sid=mirror", "remote-mirror"),
        ] {
            s.whoami_by_cookie.insert(
                cookie.into(),
                p::AccountIdentity {
                    remote_account: typed_ref("account", remote),
                    display_name: None,
                    handle: None,
                },
            );
        }
        s.set_page("remote-inflight", COLLECTION_MEMBERSHIPS, Vec::new(), true);
    }
    host.attach_provider(state.clone(), Some(decl.clone()))
        .await;

    // Item 19a: Account with prior verified whoami binding (ZERO observations!) refuses rebind
    // AND Item 20: `refresh_browser_credential` with mismatched identity returns Conflict!
    let acc_bound = host
        .create_account(PROVIDER, "placeholder-bound", "BoundOnce")
        .await;
    let rev = host.save_credential(acc_bound, 0, "sid=bound-ok").await;
    assert_eq!(
        host.get_account(acc_bound).await.0.remote_id,
        "remote-bound-ok"
    );
    // Now try saving a DIFFERENT account's cookie via `put_credential` -> MUST fail with Conflict!
    let err_put = host
        .try_save_credential(acc_bound, rev, "sid=bound-swap")
        .await
        .unwrap_err();
    assert_eq!(err_put.code(), connectrpc::ErrorCode::Aborted);
    assert_eq!(
        host.get_account(acc_bound).await.0.remote_id,
        "remote-bound-ok"
    );
    // Recover valid cookie, then test `refresh_browser_credential` mismatch -> MUST also fail with Conflict!
    let rev = host
        .save_credential(acc_bound, rev + 1, "sid=bound-ok")
        .await;
    let binding = host
        .management
        .prepare_browser_credential(&acc_bound.to_string())
        .await
        .unwrap();
    let real_now = trove_browser_contract::unix_ms().unwrap();
    let mismatch_refresh = host
        .management
        .refresh_browser_credential(RefreshBrowserCredentialRequest {
            account_id: acc_bound.to_string(),
            expected_node_id: binding.node_id.clone(),
            expected_account_revision: binding.account_revision,
            expected_credential_revision: binding.credential.revision,
            refresh_json: serde_json::to_vec(&json!({
                "version": 1,
                "request_id": id(),
                "session_id": id(),
                "provider": PROVIDER,
                "rule_ref": decl.rule_ref(ARTIFACT).unwrap(),
                "origin": ORIGIN,
                "captured_at_ms": real_now,
                "expires_at_ms": real_now + 60_000,
                "materials": [
                    { "id": "cookie", "value": { "kind": "text", "value": "sid=bound-swap" } }
                ]
            }))
            .unwrap(),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(mismatch_refresh.code(), connectrpc::ErrorCode::Aborted);
    let st = host
        .management
        .store
        .credential_state(&acc_bound.to_string())
        .await
        .unwrap();
    assert!(!st.present);
    assert_eq!(st.phase, CredentialPhase::Conflict);
    let _ = rev;

    // Item 19b: Account with `inventory-readers` grant (ZERO observations, never bound!) refuses rebind!
    let acc_reader = host
        .create_account(PROVIDER, "placeholder-reader", "ReaderGrant")
        .await;
    // Grant read BEFORE any credential/whoami occurs!
    host.inventory(Action::GrantRead {
        account_id: acc_reader,
        collection: COLLECTION_MEMBERSHIPS.into(),
    })
    .await
    .unwrap();
    let err_reader = host
        .try_save_credential(acc_reader, 0, "sid=reader-swap")
        .await
        .unwrap_err();
    assert_eq!(err_reader.code(), connectrpc::ErrorCode::Aborted);
    assert_eq!(
        host.get_account(acc_reader).await.0.remote_id,
        "placeholder-reader"
    );

    // Item 19c: Account with an existing subscription run/checkpoint (ZERO inventory!) refuses rebind!
    let acc_subrun = host
        .create_account(PROVIDER, "remote-subrun-ok", "SubRun")
        .await;
    // Save credential BEFORE plugin supports whoami? No, cookie matches `remote-subrun-ok` (wait:
    // that also sets `bound_remote_id`! To isolate the `subscription_run` check specifically, clear
    // `AccountIdentityState` after saving the credential so ONLY `subscription_run` guards rebind!).
    let subrun_cred_rev = host.save_credential(acc_subrun, 0, "sid=subrun-ok").await;
    {
        let lib = host.library();
        let sub_item = lib
            .catalog()
            .ensure_subscription(
                id(),
                trove_core::library::catalog::SubscriptionDraft {
                    source_provider: PROVIDER.into(),
                    kind: SubscriptionKind::PublicIdentity,
                    external_id: trove_core::library::catalog::ExternalId {
                        namespace: format!("{PROVIDER}:creator"),
                        value: "creator/subrun-guard".into(),
                    },
                    title: "SubRun Guard".into(),
                    config: SubscriptionConfig {
                        enabled: true,
                        interval_secs: 86_400,
                        manual_only: false,
                        account_ref: Some(acc_subrun.to_string()),
                        execution_node_id: host.management.store.node_id.clone(),
                        route_policy: SubscriptionRoute::Direct,
                        parent_item_id: None,
                        initial_window: None,
                        filters: SubscriptionFilters::default(),
                    },
                },
            )
            .await
            .unwrap();
        state.lock().await.push_discover(
            "creator/subrun-guard",
            DiscoverStep::Publish {
                items: vec![MockMedia::new("creator/subrun-guard", "sg-1")],
                checkpoint: b"cp-sg".to_vec(),
            },
        );
        host.management
            .store
            .observe_subscription(SPACE, &sub_item, clock.now_ms())
            .await
            .unwrap();
        host.management.start_scheduler(SPACE);
        let caps = mock_target_caps();
        let run = host
            .management
            .store
            .admit_subscription(
                SPACE,
                &sub_item,
                ARTIFACT,
                None,
                Some(&caps),
                clock.now_ms(),
            )
            .await
            .unwrap()
            .unwrap();
        host.management.store.schedule_changed.notify_one();
        host.wait_for_run_finished(&sub_item.item_id, &run.command_id)
            .await;

        // Clear `AccountIdentityState` row so ONLY `subscription_run` + `subscription_runtime_ext` exist!
        use sea_orm::{ColumnTrait, EntityTrait, QueryFilter};
        crate::store::entities::record::Entity::delete_many()
            .filter(crate::store::entities::record::Column::Kind.eq("account-identity-state"))
            .filter(crate::store::entities::record::Column::Id.eq(acc_subrun.to_string()))
            .exec(&host.management.store.connection)
            .await
            .unwrap();
    }
    let err_subrun = host
        .try_save_credential(acc_subrun, subrun_cred_rev, "sid=subrun-swap")
        .await
        .unwrap_err();
    assert_eq!(err_subrun.code(), connectrpc::ErrorCode::Aborted);
    assert_eq!(
        host.get_account(acc_subrun).await.0.remote_id,
        "remote-subrun-ok"
    );

    // Item 21: Credential update arriving WHILE an inventory pull is in-flight MUST NOT be dropped;
    // `complete_inventory_pull` must keep `next_pull_at_ms` due and immediately run a follow-up pull!
    let acc_inflight = host
        .create_account(PROVIDER, "remote-inflight", "InFlightWake")
        .await;
    let inf_rev = host
        .save_credential(acc_inflight, 0, "sid=inflight-1")
        .await;
    let page_entered = Arc::new(Notify::new());
    let page_release = Arc::new(Notify::new());
    let page_notify = state.lock().await.page_notify.clone();
    state.lock().await.page_block_once = Some((page_entered.clone(), page_release.clone()));
    host.set_rule(
        acc_inflight,
        COLLECTION_MEMBERSHIPS,
        0,
        ReconciliationMode::Conservative,
        None,
        Some(ScheduledPull {
            interval_secs: 3600,
            page_size: 50,
            route: direct_route(),
        }),
    )
    .await;
    // Wait until pull #1 is actively inside `Page` (in-flight with cred_rev = 1)!
    page_entered.notified().await;
    let pages_during_inflight = state
        .lock()
        .await
        .page_calls
        .iter()
        .filter(|(a, _)| a == "remote-inflight")
        .count();
    // Save cred_rev = 2 WHILE pull #1 is still blocked in-flight!
    let inf_rev2 = host
        .save_credential(acc_inflight, inf_rev, "sid=inflight-2")
        .await;
    assert_eq!(inf_rev2, inf_rev + 1);
    // Now release pull #1 -> upon completion, pull #2 MUST fire immediately (without advancing 3600s)!
    let next_pull_notify = page_notify.notified();
    tokio::pin!(next_pull_notify);
    next_pull_notify.as_mut().enable();
    page_release.notify_waiters();
    loop {
        let count = state
            .lock()
            .await
            .page_calls
            .iter()
            .filter(|(a, _)| a == "remote-inflight")
            .count();
        if count >= pages_during_inflight + 2 {
            break;
        }
        next_pull_notify.as_mut().await;
        next_pull_notify.set(page_notify.notified());
        next_pull_notify.as_mut().enable();
    }
    let final_inf_pages = state
        .lock()
        .await
        .page_calls
        .iter()
        .filter(|(a, _)| a == "remote-inflight")
        .count();
    assert!(
        final_inf_pages >= pages_during_inflight + 2,
        "credential update during in-flight pull must force immediate follow-up pull"
    );
    // Wait until the woken follow-up pull completes cleanly before running Item 22.
    loop {
        let Reply::Rule(r) = host
            .inventory(Action::GetRule {
                account_id: acc_inflight,
                collection: COLLECTION_MEMBERSHIPS.into(),
            })
            .await
            .unwrap()
        else {
            panic!("expected rule");
        };
        if r.next_pull_at_ms
            .is_some_and(|next| next > clock.now_ms() + 1_000_000)
        {
            break;
        }
        tokio::task::yield_now().await;
    }

    // Item 22: `Mirror` filter exclusion vs true upstream removal!
    let acc_mirror = host
        .create_account(PROVIDER, "remote-mirror", "Mirror")
        .await;
    host.save_credential(acc_mirror, 0, "sid=mirror").await;
    let mirror_rule_rev = host
        .set_rule(
            acc_mirror,
            COLLECTION_FOLLOWING,
            0,
            ReconciliationMode::Mirror,
            None,
            None,
        )
        .await;
    {
        let mut s = state.lock().await;
        s.set_page(
            "remote-mirror",
            COLLECTION_FOLLOWING,
            vec![
                p::InventoryObservation::Follow {
                    target: typed_ref("creator", "creator/m-keep"),
                    label: "Keep".into(),
                    target_handle: None,
                },
                p::InventoryObservation::Follow {
                    target: typed_ref("creator", "creator/m-filter-excluded"),
                    label: "Filter Excluded".into(),
                    target_handle: None,
                },
                p::InventoryObservation::Follow {
                    target: typed_ref("creator", "creator/m-truly-removed"),
                    label: "Truly Removed".into(),
                    target_handle: None,
                },
            ],
            true,
        );
    }
    host.refresh_and_apply(acc_mirror, COLLECTION_FOLLOWING)
        .await;
    host.defer_periodic_checks(
        acc_mirror,
        COLLECTION_FOLLOWING,
        clock.now_ms() + 86_400_000,
    )
    .await;
    let Reply::Associations(m_assocs) = host
        .inventory(Action::ListAssociations {
            account_id: acc_mirror,
            collection: COLLECTION_FOLLOWING.into(),
        })
        .await
        .unwrap()
    else {
        panic!("expected associations");
    };
    let m_item = |target: &str| {
        m_assocs
            .iter()
            .find(|a| a.target_key == target)
            .unwrap()
            .item_id
            .clone()
    };
    let keep_id = m_item("creator/m-keep");
    let excl_id = m_item("creator/m-filter-excluded");
    let rem_id = m_item("creator/m-truly-removed");

    // Update Mirror rule to exclude `creator/m-filter-excluded`, while the upstream complete
    // snapshot STILL contains `creator/m-keep` and `creator/m-filter-excluded`, and truly removes
    // ONLY `creator/m-truly-removed`!
    let mut updated_rule = host.build_rule(acc_mirror, ReconciliationMode::Mirror, None, None);
    updated_rule
        .exclude_targets
        .insert("creator/m-filter-excluded".into());
    host.inventory(Action::SetRule {
        account_id: acc_mirror,
        collection: COLLECTION_FOLLOWING.into(),
        expected_revision: mirror_rule_rev,
        rule: Box::new(updated_rule),
    })
    .await
    .unwrap();
    {
        let mut s = state.lock().await;
        s.set_page(
            "remote-mirror",
            COLLECTION_FOLLOWING,
            vec![
                p::InventoryObservation::Follow {
                    target: typed_ref("creator", "creator/m-keep"),
                    label: "Keep".into(),
                    target_handle: None,
                },
                p::InventoryObservation::Follow {
                    target: typed_ref("creator", "creator/m-filter-excluded"),
                    label: "Filter Excluded".into(),
                    target_handle: None,
                },
            ],
            true,
        );
    }
    host.refresh_and_apply(acc_mirror, COLLECTION_FOLLOWING)
        .await;
    host.defer_periodic_checks(
        acc_mirror,
        COLLECTION_FOLLOWING,
        clock.now_ms() + 86_400_000,
    )
    .await;

    let lib = host.library();
    assert!(
        lib.catalog()
            .subscription(keep_id)
            .await
            .unwrap()
            .subscription
            .config
            .enabled,
        "kept target stays enabled"
    );
    assert!(
        lib.catalog()
            .subscription(excl_id)
            .await
            .unwrap()
            .subscription
            .config
            .enabled,
        "target still present upstream and only excluded by Mirror rule filter MUST NOT be paused"
    );
    let rem_sub = lib.catalog().subscription(rem_id.clone()).await.unwrap();
    let rem_pending = host
        .management
        .store
        .list_pending_inventory_effects(Some(acc_mirror))
        .await
        .unwrap();
    assert!(
        !rem_sub.subscription.config.enabled,
        "target truly absent from unfiltered upstream snapshot MUST be paused by Mirror; rem_sub={rem_sub:?} pending={rem_pending:?} m_assocs={m_assocs:?}"
    );
    let Reply::Associations(after_assocs) = host
        .inventory(Action::ListAssociations {
            account_id: acc_mirror,
            collection: COLLECTION_FOLLOWING.into(),
        })
        .await
        .unwrap()
    else {
        panic!("expected associations");
    };
    assert_eq!(after_assocs.len(), 1);
    assert_eq!(after_assocs[0].target_key, "creator/m-keep");

    let (_root, url) = host.close().await;
    check_offline_url(&url).await;
}

/// Track B3: Editing ONLY `interval_secs` before freeze, during active pull, AND right before
/// `fence_auto_cancel_for_send` MUST allow auto-cancel to succeed and send cancellation, while
/// editing any security-critical field (`filters`, `route_policy`, `execution_node_id`, etc.)
/// MUST alert and send zero cancellations.
#[tokio::test(start_paused = true)]
async fn auto_cancel_tolerates_interval_edits_across_all_phases_but_blocks_security_edits() {
    let now = base_time_ms();
    let clock = VirtualClock::new(now);
    let mut host = VirtualHost::open(clock.clone()).await;
    let state = Arc::new(Mutex::new(MockState::new(PROVIDER, ARTIFACT, false)));
    host.attach_provider(state.clone(), None).await;

    let acc = host.create_account(PROVIDER, "remote-fp", "FP").await;
    host.save_credential(acc, 0, "sid=fp").await;
    let rule = host.build_rule(
        acc,
        ReconciliationMode::Conservative,
        Some(AutoCancelPolicy {
            enabled: true,
            target_overrides: BTreeMap::new(),
            route: direct_route(),
            reason_id: None,
            anti_renewal_priority: false,
        }),
        None,
    );
    host.inventory(Action::SetRule {
        account_id: acc,
        collection: COLLECTION_MEMBERSHIPS.into(),
        expected_revision: 0,
        rule: Box::new(rule),
    })
    .await
    .unwrap();

    let cycle = now + 4 * 60 * 60 * 1000;
    let m_ok = active_membership(
        "creator/interval-only",
        "plan-ok",
        "Monthly",
        Some(cycle),
        None,
        false,
    );
    let m_sec = active_membership(
        "creator/security-edit",
        "plan-sec",
        "Monthly",
        Some(cycle),
        None,
        false,
    );
    let effect = p::CancellationEffect::KeepAccessUntilExpiry;
    let pull_entered = Arc::new(Notify::new());
    let pull_release = Arc::new(Notify::new());
    {
        let mut s = state.lock().await;
        s.whoami_by_cookie.insert(
            "sid=fp".into(),
            p::AccountIdentity {
                remote_account: typed_ref("account", "remote-fp"),
                display_name: None,
                handle: None,
            },
        );
        s.set_review(
            "remote-fp",
            "creator/interval-only",
            "plan-ok",
            Some(make_terms(m_ok.clone(), effect, vec![], "$10")),
        );
        s.set_review(
            "remote-fp",
            "creator/security-edit",
            "plan-sec",
            Some(make_terms(m_sec.clone(), effect, vec![], "$10")),
        );
        s.set_page(
            "remote-fp",
            COLLECTION_MEMBERSHIPS,
            vec![
                p::InventoryObservation::Membership { membership: m_ok },
                p::InventoryObservation::Membership { membership: m_sec },
            ],
            true,
        );
        s.push_discover(
            "creator/interval-only",
            DiscoverStep::Block {
                entered: pull_entered.clone(),
                release: pull_release.clone(),
                then: Box::new(DiscoverStep::Publish {
                    items: vec![MockMedia::new("creator/interval-only", "p1")],
                    checkpoint: b"cp-ok".to_vec(),
                }),
            },
        );
        s.push_discover(
            "creator/security-edit",
            DiscoverStep::Publish {
                items: vec![MockMedia::new("creator/security-edit", "p2")],
                checkpoint: b"cp-sec".to_vec(),
            },
        );
    }

    host.refresh_and_apply(acc, COLLECTION_MEMBERSHIPS).await;
    host.defer_periodic_checks(acc, COLLECTION_MEMBERSHIPS, cycle + 86_400_000)
        .await;

    let Reply::Associations(assocs) = host
        .inventory(Action::ListAssociations {
            account_id: acc,
            collection: COLLECTION_MEMBERSHIPS.into(),
        })
        .await
        .unwrap()
    else {
        panic!("expected associations");
    };
    let ok_assoc = assocs
        .iter()
        .find(|a| a.target_key == "creator/interval-only")
        .unwrap();
    let sec_assoc = assocs
        .iter()
        .find(|a| a.target_key == "creator/security-edit")
        .unwrap();
    let ok_item_id = ok_assoc.item_id.clone();
    let sec_item_id = sec_assoc.item_id.clone();
    let original_ok_fp = ok_assoc.created_config_fingerprint.clone();

    let lib = host.library();

    // 1. Edit ONLY `interval_secs` BEFORE freeze on `creator/interval-only`.
    {
        let sub = lib
            .catalog()
            .subscription(ok_item_id.clone())
            .await
            .unwrap();
        let mut cfg = sub.subscription.config.clone();
        cfg.interval_secs = 1800;
        let updated = lib
            .catalog()
            .update_subscription(id(), ok_item_id.clone(), sub.revision, cfg, false)
            .await
            .unwrap();
        assert_ne!(updated.revision, ok_assoc.created_config_revision);
        assert_eq!(
            updated.subscription.security_config_fingerprint().unwrap(),
            original_ok_fp
        );
    }

    // Re-applying inventory MUST preserve the stored `created_config_fingerprint` even when
    // another target's security config changes!
    {
        let sub = lib
            .catalog()
            .subscription(sec_item_id.clone())
            .await
            .unwrap();
        let mut cfg = sub.subscription.config.clone();
        cfg.filters.exclude_tags.push("draft".into());
        lib.catalog()
            .update_subscription(id(), sec_item_id.clone(), sub.revision, cfg, false)
            .await
            .unwrap();
    }
    host.refresh_and_apply(acc, COLLECTION_MEMBERSHIPS).await;
    let Reply::Associations(rechecked) = host
        .inventory(Action::ListAssociations {
            account_id: acc,
            collection: COLLECTION_MEMBERSHIPS.into(),
        })
        .await
        .unwrap()
    else {
        panic!("expected associations");
    };
    assert_eq!(
        rechecked
            .iter()
            .find(|a| a.target_key == "creator/security-edit")
            .unwrap()
            .created_config_fingerprint,
        sec_assoc.created_config_fingerprint,
        "recheck must NEVER overwrite stored created_config_fingerprint with mutated live config"
    );

    // Advance to T - 2h and trigger pulls.
    clock.advance_to(cycle - AUTO_CANCEL_LEAD_MS).await;
    host.management.start_scheduler(SPACE);
    let tick1 = host
        .management
        .run_auto_cancel_tick(Some(acc))
        .await
        .unwrap();
    assert_eq!(tick1.pulls_triggered, 1);
    assert_eq!(tick1.alerted, 1);

    // Wait for `creator/interval-only` pull to enter active execution, then edit `interval_secs`
    // AGAIN while the pull is in flight!
    pull_entered.notified().await;
    {
        let sub = lib
            .catalog()
            .subscription(ok_item_id.clone())
            .await
            .unwrap();
        let mut cfg = sub.subscription.config.clone();
        cfg.interval_secs = 900;
        lib.catalog()
            .update_subscription(id(), ok_item_id.clone(), sub.revision, cfg, false)
            .await
            .unwrap();
    }
    pull_release.notify_one();

    let list_after_t1 = host.list_auto_cancels(acc).await;
    let sec_res = list_after_t1
        .iter()
        .find(|r| r.target_key == "creator/security-edit")
        .unwrap();
    assert_eq!(sec_res.state, AutoCancelState::Alerted);
    assert_eq!(
        sec_res.alert.as_deref(),
        Some("subscription_config_fingerprint_changed")
    );
    let ok_res = list_after_t1
        .iter()
        .find(|r| r.target_key == "creator/interval-only")
        .unwrap();
    assert_eq!(ok_res.state, AutoCancelState::Pulling);
    assert_eq!(
        ok_res.expected_config_fingerprint.as_deref(),
        Some(original_ok_fp.as_str())
    );
    let pull_cmd = ok_res.pull_command_ids.last().unwrap().clone();
    host.wait_for_run_finished(&ok_item_id, &pull_cmd).await;

    // 3. Edit `interval_secs` a THIRD time right before `fence_auto_cancel_for_send`!
    {
        let sub = lib
            .catalog()
            .subscription(ok_item_id.clone())
            .await
            .unwrap();
        let mut cfg = sub.subscription.config.clone();
        cfg.interval_secs = 14_400;
        lib.catalog()
            .update_subscription(id(), ok_item_id.clone(), sub.revision, cfg, false)
            .await
            .unwrap();
    }

    let tick2 = host
        .management
        .run_auto_cancel_tick(Some(acc))
        .await
        .unwrap();
    assert_eq!(tick2.cancels_sent, 1);
    assert_eq!(tick2.verified, 1);

    let final_list = host.list_auto_cancels(acc).await;
    let ok_final = final_list
        .iter()
        .find(|r| r.target_key == "creator/interval-only")
        .unwrap();
    assert_eq!(ok_final.state, AutoCancelState::Completed);
    assert_eq!(ok_final.verified_outcome.as_deref(), Some("renewal_off"));

    let cancels = state.lock().await.cancel_calls.clone();
    assert_eq!(cancels.len(), 1);
    assert_eq!(cancels[0].1, "creator/interval-only");

    // Verify strict 64-char lowercase hex validation on both stored structs.
    let mut bad_meta = ok_assoc.clone();
    bad_meta.created_config_fingerprint = original_ok_fp.to_ascii_uppercase();
    assert!(bad_meta.validate().is_err());
    bad_meta.created_config_fingerprint = "not-a-blake3-hash".into();
    assert!(bad_meta.validate().is_err());

    let mut bad_res = ok_final.clone();
    bad_res.expected_config_fingerprint = Some(original_ok_fp.to_ascii_uppercase());
    assert!(bad_res.validate().is_err());
    bad_res.expected_config_fingerprint = Some("short".into());
    assert!(bad_res.validate().is_err());

    let (_root, url) = host.close().await;
    check_offline_url(&url).await;
}

/// Track B4: Mismatched inventory rule `collection` emits explicit `"collection_mismatch"`
/// status & structured warning (for both scheduled pulls and manual Refresh), surfaces in
/// `ListRules` and `StatusDigest` (full + active, strictly workspace-scoped), allows safe
/// disable via `SetRule { enabled: false }`, and enforces all safety fences on `DeleteRule`
/// (`expected_revision` CAS, `in_flight_pull`, `active_auto_cancel_reservations`,
/// `pending_billing_fences`).
#[tokio::test(start_paused = true)]
async fn inventory_collection_mismatch_alerts_list_disable_and_safe_delete() {
    use sea_orm::{ActiveModelTrait, EntityTrait, IntoActiveModel, Set};

    const LEGACY_COLLECTION: &str = "legacy_collection";
    const DOWNGRADED_COLLECTION: &str = "downgraded_collection";
    const CANDIDATE_COLLECTION: &str = "candidate_collection";

    let now = base_time_ms();
    let clock = VirtualClock::new(now);
    let mut host = VirtualHost::open(clock.clone()).await;

    let state_v1 = Arc::new(Mutex::new(MockState::new(PROVIDER, ARTIFACT, false)));
    host.attach_provider_with_collections(
        state_v1.clone(),
        vec![
            p::InventoryCollection {
                id: COLLECTION_MEMBERSHIPS.into(),
                mode: p::InventoryMode::Remote,
            },
            p::InventoryCollection {
                id: LEGACY_COLLECTION.into(),
                mode: p::InventoryMode::Remote,
            },
            p::InventoryCollection {
                id: DOWNGRADED_COLLECTION.into(),
                mode: p::InventoryMode::Remote,
            },
            p::InventoryCollection {
                id: CANDIDATE_COLLECTION.into(),
                mode: p::InventoryMode::CandidateOnly,
            },
        ],
        None,
    )
    .await;

    let acc = host
        .create_account(
            PROVIDER,
            "remote-secret-id-do-not-leak",
            "Private Account Label",
        )
        .await;
    host.save_credential(acc, 0, "sid=secret-cookie-value")
        .await;

    let scheduled_pull = Some(ScheduledPull {
        interval_secs: 3600,
        page_size: 32,
        route: direct_route(),
    });
    for (collection, pull) in [
        (COLLECTION_MEMBERSHIPS, None),
        (LEGACY_COLLECTION, scheduled_pull.clone()),
        (DOWNGRADED_COLLECTION, scheduled_pull.clone()),
        (CANDIDATE_COLLECTION, None),
    ] {
        let rule = host.build_rule(acc, ReconciliationMode::Conservative, None, pull);
        host.inventory(Action::SetRule {
            account_id: acc,
            collection: collection.into(),
            expected_revision: 0,
            rule: Box::new(rule),
        })
        .await
        .unwrap();
    }

    // Initially all 4 rules match the v1 descriptor: zero alerts in StatusDigest and ListRules.
    let Reply::Rules(initial_rules) = host
        .inventory(Action::ListRules {
            account_id: Some(acc),
        })
        .await
        .unwrap()
    else {
        panic!("expected Reply::Rules");
    };
    assert_eq!(initial_rules.len(), 4);
    for rule in &initial_rules {
        assert!(rule.plugin_registered);
        assert!(rule.collection_supported, "rule={rule:?}");
        assert!(rule.mismatch_reason.is_none());
        assert_eq!(rule.active_auto_cancel_count, 0);
        assert_eq!(rule.pending_billing_fence_count, 0);
    }
    let clean_digest = host
        .management
        .status_digest(StatusDigestRequest::default())
        .await
        .unwrap();
    assert!(clean_digest.inventory_rule_alerts.is_empty());

    // Upgrade plugin to v2: remove `legacy_collection`, downgrade `downgraded_collection` to CandidateOnly.
    let state_v2 = Arc::new(Mutex::new(MockState::new(
        PROVIDER,
        "fixture-w3a-v2",
        false,
    )));
    let cycle = now + 4 * 60 * 60 * 1000;
    let m_legacy = active_membership(
        "creator/legacy-1",
        "plan-legacy",
        "Monthly",
        Some(cycle),
        None,
        false,
    );
    let terms_legacy = make_terms(
        m_legacy.clone(),
        p::CancellationEffect::KeepAccessUntilExpiry,
        vec![],
        "$10",
    );
    {
        let mut s = state_v2.lock().await;
        s.set_review(
            "remote-secret-id-do-not-leak",
            "creator/legacy-1",
            "plan-legacy",
            Some(terms_legacy.clone()),
        );
        s.cancel_mode = CancelMode::LostResponseAfterEffect;
    }
    host.management.remove_plugin(PROVIDER).await.unwrap();
    host.attach_provider_with_collections(
        state_v2.clone(),
        vec![
            p::InventoryCollection {
                id: COLLECTION_MEMBERSHIPS.into(),
                mode: p::InventoryMode::Remote,
            },
            p::InventoryCollection {
                id: DOWNGRADED_COLLECTION.into(),
                mode: p::InventoryMode::CandidateOnly,
            },
            p::InventoryCollection {
                id: CANDIDATE_COLLECTION.into(),
                mode: p::InventoryMode::CandidateOnly,
            },
        ],
        None,
    )
    .await;

    // 1a. Scheduled pull on removed `legacy_collection` and non-remote `downgraded_collection`
    //     records `last_pull = "collection_mismatch"` (NOT silent `"unimplemented"`), without deleting rules!
    host.management.start_scheduler(SPACE);
    host.management.store.inventory_wake.notify_one();
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let legacy = host
                .management
                .store
                .inventory_rule(acc, LEGACY_COLLECTION)
                .await
                .unwrap();
            let downgraded = host
                .management
                .store
                .inventory_rule(acc, DOWNGRADED_COLLECTION)
                .await
                .unwrap();
            if legacy.last_pull.is_some() && downgraded.last_pull.is_some() {
                assert_eq!(
                    legacy.last_pull.as_deref(),
                    Some(inventory::COLLECTION_MISMATCH_STATUS)
                );
                assert_eq!(
                    downgraded.last_pull.as_deref(),
                    Some(inventory::COLLECTION_MISMATCH_STATUS)
                );
                break;
            }
            host.management.store.inventory_wake.notify_one();
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();

    // 1b. Manual Refresh on removed `legacy_collection` also fails with FailedPrecondition and
    //     clean diagnostic label `"inventory/collection_mismatch"`.
    let err = host
        .inventory(Action::Refresh {
            account_id: acc,
            collection: LEGACY_COLLECTION.into(),
            page_size: 32,
            route: direct_route(),
        })
        .await
        .unwrap_err();
    assert_eq!(err.cause.code(), connectrpc::ErrorCode::FailedPrecondition);
    assert_eq!(
        err.cause.primary_diagnostic(),
        "inventory/collection_mismatch"
    );
    let Reply::Rule(legacy_after_refresh) = host
        .inventory(Action::GetRule {
            account_id: acc,
            collection: LEGACY_COLLECTION.into(),
        })
        .await
        .unwrap()
    else {
        panic!("expected Reply::Rule");
    };
    assert_eq!(
        legacy_after_refresh.last_pull.as_deref(),
        Some(inventory::COLLECTION_MISMATCH_STATUS)
    );

    // 2. ListRules reports exact mismatch reasons and supported collections.
    let Reply::Rules(rules_v2) = host
        .inventory(Action::ListRules { account_id: None })
        .await
        .unwrap()
    else {
        panic!("expected Reply::Rules");
    };
    let legacy_summary = rules_v2
        .iter()
        .find(|r| r.collection == LEGACY_COLLECTION)
        .unwrap();
    assert!(legacy_summary.plugin_registered);
    assert!(!legacy_summary.collection_supported);
    assert_eq!(
        legacy_summary.supported_collections,
        vec![COLLECTION_MEMBERSHIPS.to_owned()]
    );
    assert_eq!(
        legacy_summary.mismatch_reason.as_deref(),
        Some("collection_not_declared")
    );
    assert_eq!(
        legacy_summary.last_pull.as_deref(),
        Some(inventory::COLLECTION_MISMATCH_STATUS)
    );
    let downgraded_summary = rules_v2
        .iter()
        .find(|r| r.collection == DOWNGRADED_COLLECTION)
        .unwrap();
    assert!(downgraded_summary.plugin_registered);
    assert!(!downgraded_summary.collection_supported);
    assert_eq!(
        downgraded_summary.mismatch_reason.as_deref(),
        Some("collection_not_remote")
    );
    assert_eq!(
        downgraded_summary.supported_collections,
        vec![COLLECTION_MEMBERSHIPS.to_owned()]
    );
    let candidate_summary = rules_v2
        .iter()
        .find(|r| r.collection == CANDIDATE_COLLECTION)
        .unwrap();
    assert!(candidate_summary.collection_supported);
    assert!(candidate_summary.mismatch_reason.is_none());

    // 3. StatusDigest (both full and active) surfaces mismatch alerts with ONLY safe metadata,
    //    and strictly respects workspace scoping.
    for active in [false, true] {
        let digest = host
            .management
            .status_digest(StatusDigestRequest {
                active,
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(digest.inventory_rule_alerts.len(), 2);
        let legacy_alert = digest
            .inventory_rule_alerts
            .iter()
            .find(|a| a.collection == LEGACY_COLLECTION)
            .unwrap();
        assert_eq!(legacy_alert.account_id, acc.to_string());
        assert_eq!(legacy_alert.provider_id, PROVIDER);
        assert!(legacy_alert.enabled);
        assert_eq!(
            legacy_alert.last_pull.as_deref(),
            Some(inventory::COLLECTION_MISMATCH_STATUS)
        );
        assert_eq!(legacy_alert.reason, "collection_not_declared");
        assert_eq!(
            legacy_alert.supported_collections,
            vec![COLLECTION_MEMBERSHIPS.to_owned()]
        );
        let serialized = serde_json::to_string(&digest).unwrap();
        assert!(!serialized.contains("remote-secret-id-do-not-leak"));
        assert!(!serialized.contains("Private Account Label"));
        assert!(!serialized.contains("secret-cookie-value"));
    }
    let other_ws_digest = host
        .management
        .status_digest(StatusDigestRequest {
            workspace_id: Some("unrelated-workspace".into()),
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(other_ws_digest.inventory_rule_alerts.is_empty());

    // 4. SetRule rejects creating new rules or enabling undeclared/non-remote collections,
    //    but ALLOWS disabling an existing mismatched rule (and clearing pull).
    for enabled in [true, false] {
        let mut new_rule = host.build_rule(acc, ReconciliationMode::Conservative, None, None);
        new_rule.enabled = enabled;
        let create_err = host
            .inventory(Action::SetRule {
                account_id: acc,
                collection: "never_declared".into(),
                expected_revision: 0,
                rule: Box::new(new_rule),
            })
            .await
            .unwrap_err();
        assert_eq!(
            create_err.cause.code(),
            connectrpc::ErrorCode::InvalidArgument
        );
    }
    let reenable_err = host
        .inventory(Action::SetRule {
            account_id: acc,
            collection: LEGACY_COLLECTION.into(),
            expected_revision: legacy_after_refresh.revision,
            rule: Box::new(host.build_rule(
                acc,
                ReconciliationMode::Conservative,
                None,
                scheduled_pull.clone(),
            )),
        })
        .await
        .unwrap_err();
    assert_eq!(
        reenable_err.cause.code(),
        connectrpc::ErrorCode::InvalidArgument
    );

    let mut disabled_rule = legacy_after_refresh.rule.clone();
    disabled_rule.enabled = false;
    disabled_rule.pull = None;
    let Reply::Rule(disabled_receipt) = host
        .inventory(Action::SetRule {
            account_id: acc,
            collection: LEGACY_COLLECTION.into(),
            expected_revision: legacy_after_refresh.revision,
            rule: Box::new(disabled_rule),
        })
        .await
        .unwrap()
    else {
        panic!("expected Reply::Rule");
    };
    assert!(!disabled_receipt.rule.enabled);
    assert!(disabled_receipt.rule.pull.is_none());
    assert!(disabled_receipt.next_pull_at_ms.is_none());
    assert_eq!(disabled_receipt.revision, legacy_after_refresh.revision + 1);

    // 5. DeleteRule enforces CAS + in_flight_pull + active_auto_cancel_reservations + pending_billing_fences.
    // 5a. Wrong expected_revision -> Conflict (Aborted).
    let cas_err = host
        .inventory(Action::DeleteRule {
            account_id: acc,
            collection: LEGACY_COLLECTION.into(),
            expected_revision: disabled_receipt.revision - 1,
        })
        .await
        .unwrap_err();
    assert_eq!(cas_err.cause.code(), connectrpc::ErrorCode::Aborted);

    // 5b. In-flight pull -> FailedPrecondition ("in_flight_pull").
    {
        let row = crate::account_inventory::schema::rule::Entity::find_by_id((
            acc.to_string(),
            LEGACY_COLLECTION.to_owned(),
        ))
        .one(&host.management.store.connection)
        .await
        .unwrap()
        .unwrap();
        let mut am = row.into_active_model();
        am.pull_command = Set(Some(id()));
        am.update(&host.management.store.connection).await.unwrap();
    }
    let Reply::Rules(rules_in_flight) = host
        .inventory(Action::ListRules {
            account_id: Some(acc),
        })
        .await
        .unwrap()
    else {
        panic!("expected Reply::Rules");
    };
    assert!(
        rules_in_flight
            .iter()
            .find(|r| r.collection == LEGACY_COLLECTION)
            .unwrap()
            .pull_in_flight
    );
    let inflight_err = host
        .inventory(Action::DeleteRule {
            account_id: acc,
            collection: LEGACY_COLLECTION.into(),
            expected_revision: disabled_receipt.revision,
        })
        .await
        .unwrap_err();
    assert_eq!(
        inflight_err.cause.code(),
        connectrpc::ErrorCode::FailedPrecondition
    );
    assert_eq!(
        inflight_err.cause.primary_diagnostic(),
        "inventory/delete_rule_in_flight_pull"
    );
    // Clear in-flight pull command.
    {
        let row = crate::account_inventory::schema::rule::Entity::find_by_id((
            acc.to_string(),
            LEGACY_COLLECTION.to_owned(),
        ))
        .one(&host.management.store.connection)
        .await
        .unwrap()
        .unwrap();
        let mut am = row.into_active_model();
        am.pull_command = Set(None);
        am.update(&host.management.store.connection).await.unwrap();
    }

    // 5c. Active Scheduled auto-cancel reservation -> FailedPrecondition ("active_auto_cancel_reservations").
    host.inventory(Action::ReserveAutoCancel {
        account_id: acc,
        workspace_id: SPACE.into(),
        collection: Some(LEGACY_COLLECTION.into()),
        key: m_legacy.key.clone(),
        route: direct_route(),
        reason_id: None,
        anti_renewal_priority: false,
    })
    .await
    .unwrap();
    let Reply::Rules(rules_with_ac) = host
        .inventory(Action::ListRules {
            account_id: Some(acc),
        })
        .await
        .unwrap()
    else {
        panic!("expected Reply::Rules");
    };
    assert_eq!(
        rules_with_ac
            .iter()
            .find(|r| r.collection == LEGACY_COLLECTION)
            .unwrap()
            .active_auto_cancel_count,
        1
    );
    let ac_err = host
        .inventory(Action::DeleteRule {
            account_id: acc,
            collection: LEGACY_COLLECTION.into(),
            expected_revision: disabled_receipt.revision,
        })
        .await
        .unwrap_err();
    assert_eq!(
        ac_err.cause.code(),
        connectrpc::ErrorCode::FailedPrecondition
    );
    assert_eq!(
        ac_err.cause.primary_diagnostic(),
        "inventory/delete_rule_active_auto_cancel_reservations"
    );
    // Revoke the active auto-cancel reservation.
    host.inventory(Action::RevokeAutoCancel {
        account_id: acc,
        workspace_id: SPACE.into(),
        provider_id: PROVIDER.into(),
        target_key: "creator/legacy-1".into(),
        plan_key: "plan-legacy".into(),
        billing_cycle_at_ms: cycle,
    })
    .await
    .unwrap();

    // 5d. PendingVerification billing fence -> FailedPrecondition ("pending_billing_fences").
    let Reply::Cancellation(reviewed) = host
        .inventory(Action::ReviewCancellation {
            account_id: acc,
            key: m_legacy.key.clone(),
            route: direct_route(),
        })
        .await
        .unwrap()
    else {
        panic!("expected Reply::Cancellation");
    };
    let Reply::Cancellation(confirmed) = host
        .inventory(Action::ConfirmCancellation {
            preview_id: reviewed.preview_id,
            digest: reviewed.digest.clone(),
            reason: None,
        })
        .await
        .unwrap()
    else {
        panic!("expected Reply::Cancellation");
    };
    assert_eq!(
        confirmed.state,
        inventory::CancellationState::PendingVerification
    );
    let Reply::Rules(rules_with_fence) = host
        .inventory(Action::ListRules {
            account_id: Some(acc),
        })
        .await
        .unwrap()
    else {
        panic!("expected Reply::Rules");
    };
    assert_eq!(
        rules_with_fence
            .iter()
            .find(|r| r.collection == LEGACY_COLLECTION)
            .unwrap()
            .pending_billing_fence_count,
        1
    );
    let fence_err = host
        .inventory(Action::DeleteRule {
            account_id: acc,
            collection: LEGACY_COLLECTION.into(),
            expected_revision: disabled_receipt.revision,
        })
        .await
        .unwrap_err();
    assert_eq!(
        fence_err.cause.code(),
        connectrpc::ErrorCode::FailedPrecondition
    );
    assert_eq!(
        fence_err.cause.primary_diagnostic(),
        "inventory/delete_rule_pending_billing_fences"
    );

    // Verify/settle the billing fence -> DeleteRule now succeeds!
    let Reply::Cancellation(verified) = host
        .inventory(Action::VerifyCancellation {
            preview_id: confirmed.preview_id,
            route: direct_route(),
        })
        .await
        .unwrap()
    else {
        panic!("expected Reply::Cancellation");
    };
    assert_eq!(verified.state, inventory::CancellationState::RenewalOff);

    let Reply::RuleDeleted = host
        .inventory(Action::DeleteRule {
            account_id: acc,
            collection: LEGACY_COLLECTION.into(),
            expected_revision: disabled_receipt.revision,
        })
        .await
        .unwrap()
    else {
        panic!("expected Reply::RuleDeleted");
    };

    // Deleted rule is gone from GetRule, ListRules, and StatusDigest!
    assert_eq!(
        host.inventory(Action::GetRule {
            account_id: acc,
            collection: LEGACY_COLLECTION.into(),
        })
        .await
        .unwrap_err()
        .cause
        .code(),
        connectrpc::ErrorCode::NotFound
    );
    let digest_after_delete = host
        .management
        .status_digest(StatusDigestRequest::default())
        .await
        .unwrap();
    assert_eq!(digest_after_delete.inventory_rule_alerts.len(), 1);
    assert_eq!(
        digest_after_delete.inventory_rule_alerts[0].collection,
        DOWNGRADED_COLLECTION
    );

    // 6. Unregistered plugin resilience: removing the plugin keeps ListRules & StatusDigest fast
    //    and non-failing (and still surfaces persisted `last_pull == "collection_mismatch"`).
    host.management.remove_plugin(PROVIDER).await.unwrap();
    let Reply::Rules(rules_unregistered) = host
        .inventory(Action::ListRules {
            account_id: Some(acc),
        })
        .await
        .unwrap()
    else {
        panic!("expected Reply::Rules");
    };
    for rule in &rules_unregistered {
        assert!(!rule.plugin_registered);
        assert!(!rule.collection_supported);
        assert_eq!(
            rule.mismatch_reason.as_deref(),
            Some("plugin_not_registered")
        );
    }
    let digest_unregistered = host
        .management
        .status_digest(StatusDigestRequest::default())
        .await
        .unwrap();
    assert_eq!(digest_unregistered.inventory_rule_alerts.len(), 1);
    assert_eq!(
        digest_unregistered.inventory_rule_alerts[0].collection,
        DOWNGRADED_COLLECTION
    );
    assert_eq!(
        digest_unregistered.inventory_rule_alerts[0].reason,
        inventory::COLLECTION_MISMATCH_STATUS
    );

    let logging = host._logging.clone();
    let (root, url) = host.close().await;
    logging.close().await.unwrap();
    let raw_logs = std::fs::read_to_string(
        root.path()
            .join("logs")
            .join(weft_host_logging::ACTIVE_FILE),
    )
    .unwrap();
    assert!(
        raw_logs.contains("collection_mismatch"),
        "structured warning must record collection_mismatch in logs"
    );
    assert!(
        raw_logs.contains("inventory/collection_mismatch"),
        "structured log must record clean diagnostic label"
    );
    assert!(!raw_logs.contains("remote-secret-id-do-not-leak"));
    assert!(!raw_logs.contains("Private Account Label"));
    assert!(!raw_logs.contains("secret-cookie-value"));
    check_offline_url(&url).await;
}

/// P0-1 regression: Replaying an older unfinished publication batch (batch A) after a later
/// batch (batch B) established the association and a security-critical edit occurred on the
/// live Catalog subscription MUST preserve batch B's original `created_config_revision`,
/// `created_config_fingerprint`, and `RuleCreated` ownership so auto-cancel still alerts.
#[tokio::test(start_paused = true)]
async fn inventory_pending_publication_replay_preserves_existing_security_baseline() {
    let now = base_time_ms();
    let clock = VirtualClock::new(now);
    let mut host = VirtualHost::open(clock.clone()).await;

    let state = Arc::new(Mutex::new(MockState::new(PROVIDER, ARTIFACT, false)));
    host.attach_provider(state.clone(), None).await;

    let acc = host.create_account(PROVIDER, "remote-p01", "P01").await;
    host.save_credential(acc, 0, "sid=p01").await;
    host.set_rule(
        acc,
        COLLECTION_MEMBERSHIPS,
        0,
        ReconciliationMode::Conservative,
        Some(AutoCancelPolicy {
            enabled: true,
            route: direct_route(),
            reason_id: None,
            anti_renewal_priority: false,
            target_overrides: BTreeMap::new(),
        }),
        None,
    )
    .await;

    let cycle = now + 4 * 60 * 60 * 1000;
    let membership = active_membership(
        "creator/replay-p01",
        "plan-p01",
        "Monthly",
        Some(cycle),
        None,
        false,
    );
    let obs = vec![p::InventoryObservation::Membership {
        membership: membership.clone(),
    }];
    let terms = make_terms(
        membership.clone(),
        p::CancellationEffect::KeepAccessUntilExpiry,
        vec![],
        "$10",
    );
    {
        let mut s = state.lock().await;
        s.set_review("remote-p01", "creator/replay-p01", "plan-p01", Some(terms));
    }

    let (account_rec, creds) = host.management.store.inventory_account(acc).await.unwrap();
    let access = p::AccountAccess {
        account: p::RecordRef {
            id: acc,
            revision: creds.account_revision,
        },
        remote_account: typed_ref("account", &account_rec.remote_id),
        provider: p::ProviderIdentity {
            provider_id: PROVIDER.into(),
            artifact: ARTIFACT.into(),
        },
        credential_revision: creds.credential_revision,
    };

    // Batch A applies (creates unfinished publication row), but does NOT run publish_inventory yet.
    let batch_a = Uuid::now_v7();
    host.management
        .store
        .begin_inventory(
            batch_a,
            p::digest(&batch_a).unwrap(),
            &access,
            COLLECTION_MEMBERSHIPS,
        )
        .await
        .unwrap();
    host.management
        .store
        .stage_inventory_page(batch_a, &access, obs.clone())
        .await
        .unwrap();
    host.management
        .store
        .seal_inventory(batch_a, true, None)
        .await
        .unwrap();
    host.management
        .store
        .apply_inventory(batch_a, 0)
        .await
        .unwrap();

    // Batch B applies AND publishes, establishing the association & original security baseline.
    let batch_b = Uuid::now_v7();
    host.management
        .store
        .begin_inventory(
            batch_b,
            p::digest(&batch_b).unwrap(),
            &access,
            COLLECTION_MEMBERSHIPS,
        )
        .await
        .unwrap();
    host.management
        .store
        .stage_inventory_page(batch_b, &access, obs)
        .await
        .unwrap();
    host.management
        .store
        .seal_inventory(batch_b, true, None)
        .await
        .unwrap();
    host.management
        .store
        .apply_inventory(batch_b, 1)
        .await
        .unwrap();
    host.management
        .store
        .publish_inventory(batch_b, &CancellationToken::new())
        .await
        .unwrap();

    let assoc_b = host
        .management
        .store
        .list_inventory_association_meta(&acc.to_string(), Some(COLLECTION_MEMBERSHIPS))
        .await
        .unwrap()
        .into_iter()
        .find(|m| m.target_key == "creator/replay-p01")
        .unwrap();
    assert_eq!(
        assoc_b.ownership,
        InventoryAssociationOwnership::RuleCreated
    );
    let orig_rev = assoc_b.created_config_revision;
    let orig_fp = assoc_b.created_config_fingerprint.clone();

    // Mutate a security-critical field (`filters.exclude_tags`) on the live Catalog subscription.
    let library = Library::local(host.owner.clone(), SPACE);
    let live = library
        .catalog()
        .subscription(assoc_b.item_id.clone())
        .await
        .unwrap();
    let mut edited_cfg = live.subscription.config.clone();
    edited_cfg.filters.exclude_tags.push("restricted".into());
    library
        .catalog()
        .update_subscription(
            id(),
            assoc_b.item_id.clone(),
            live.revision,
            edited_cfg,
            false,
        )
        .await
        .unwrap();
    let live_after = library
        .catalog()
        .subscription(assoc_b.item_id.clone())
        .await
        .unwrap();
    assert_ne!(
        live_after
            .subscription
            .security_config_fingerprint()
            .unwrap(),
        orig_fp
    );

    // Now replay older Batch A's still-pending publication row!
    host.management
        .store
        .publish_inventory(batch_a, &CancellationToken::new())
        .await
        .unwrap();

    let assoc_after_replay = host
        .management
        .store
        .list_inventory_association_meta(&acc.to_string(), Some(COLLECTION_MEMBERSHIPS))
        .await
        .unwrap()
        .into_iter()
        .find(|m| m.target_key == "creator/replay-p01")
        .unwrap();
    assert_eq!(assoc_after_replay.created_config_revision, orig_rev);
    assert_eq!(assoc_after_replay.created_config_fingerprint, orig_fp);
    assert_eq!(
        assoc_after_replay.ownership,
        InventoryAssociationOwnership::RuleCreated
    );

    // Advance to T-2h and run auto-cancel check: MUST alert on fingerprint change, NEVER cancel!
    clock.reset(cycle - AUTO_CANCEL_LEAD_MS + 60_000);
    host.inventory(Action::RunAutoCancelCheck {
        account_id: Some(acc),
    })
    .await
    .unwrap();
    let list = host.list_auto_cancels(acc).await;
    assert_eq!(list.len(), 1);
    assert_eq!(list[0].state, AutoCancelState::Alerted);
    assert_eq!(
        list[0].alert.as_deref(),
        Some("subscription_config_fingerprint_changed")
    );
    assert!(state.lock().await.cancel_calls.is_empty());

    let (_root, url) = host.close().await;
    check_offline_url(&url).await;
}

/// P0-2 regression: `DeleteRule` refuses deletion while pending `AutoCancelCandidate` effects
/// exist; missing rules fail closed in BOTH `save_auto_cancel_reservation` and
/// `fence_auto_cancel_for_send`; and a stale worker holding a pre-opt-out candidate cannot
/// schedule or send cancellation after `SetRule` opt-out + `DeleteRule`.
#[tokio::test(start_paused = true)]
async fn inventory_delete_rule_and_stale_worker_cannot_bypass_auto_cancel_opt_out() {
    use sea_orm::EntityTrait;

    const OPT_OUT_TARGET: &str = "creator/optout-p02";

    let now = base_time_ms();
    let clock = VirtualClock::new(now);
    let mut host = VirtualHost::open(clock.clone()).await;

    let state = Arc::new(Mutex::new(MockState::new(PROVIDER, ARTIFACT, false)));
    host.attach_provider(state.clone(), None).await;

    let acc = host.create_account(PROVIDER, "remote-p02", "P02").await;
    host.save_credential(acc, 0, "sid=p02").await;
    host.set_rule(
        acc,
        COLLECTION_MEMBERSHIPS,
        0,
        ReconciliationMode::Conservative,
        Some(AutoCancelPolicy {
            enabled: true,
            route: direct_route(),
            reason_id: None,
            anti_renewal_priority: false,
            target_overrides: BTreeMap::new(),
        }),
        None,
    )
    .await;

    let cycle = now + 4 * 60 * 60 * 1000;
    let membership = active_membership(
        OPT_OUT_TARGET,
        "plan-p02",
        "Monthly",
        Some(cycle),
        None,
        false,
    );
    let terms = make_terms(
        membership.clone(),
        p::CancellationEffect::KeepAccessUntilExpiry,
        vec![],
        "$10",
    );
    {
        let mut s = state.lock().await;
        s.set_page(
            "remote-p02",
            COLLECTION_MEMBERSHIPS,
            vec![p::InventoryObservation::Membership {
                membership: membership.clone(),
            }],
            true,
        );
        s.set_review(
            "remote-p02",
            OPT_OUT_TARGET,
            "plan-p02",
            Some(terms.clone()),
        );
    }

    // Apply & publish inventory directly without draining pending effects so the durable
    // PendingInventoryEffect::AutoCancelCandidate remains pending on disk.
    let Reply::Batch(batch) = host
        .inventory(Action::Refresh {
            account_id: acc,
            collection: COLLECTION_MEMBERSHIPS.into(),
            page_size: 32,
            route: direct_route(),
        })
        .await
        .unwrap()
    else {
        panic!("expected Reply::Batch");
    };
    host.management
        .store
        .apply_inventory(batch.batch_id, batch.base_revision)
        .await
        .unwrap();
    host.management
        .store
        .publish_inventory(batch.batch_id, &CancellationToken::new())
        .await
        .unwrap();
    let pending_key = crate::store::records::pending_auto_cancel_candidate_key(
        &acc.to_string(),
        OPT_OUT_TARGET,
        "plan-p02",
        cycle,
    );
    let pending = host
        .management
        .store
        .list_pending_inventory_effects(Some(acc))
        .await
        .unwrap();
    assert!(pending.iter().any(|e| e.effect_key == pending_key));

    // (a) DeleteRule MUST fail closed while a pending AutoCancelCandidate exists.
    let pending_err = host
        .inventory(Action::DeleteRule {
            account_id: acc,
            collection: COLLECTION_MEMBERSHIPS.into(),
            expected_revision: 1,
        })
        .await
        .unwrap_err();
    assert_eq!(
        pending_err.cause.code(),
        connectrpc::ErrorCode::FailedPrecondition
    );
    assert_eq!(
        pending_err.cause.primary_diagnostic(),
        "inventory/delete_rule_pending_auto_cancel_candidates"
    );

    // Capture access as if a stale worker fetched the candidate before opt-out & delete.
    let (account_rec, creds) = host.management.store.inventory_account(acc).await.unwrap();
    let access = p::AccountAccess {
        account: p::RecordRef {
            id: acc,
            revision: creds.account_revision,
        },
        remote_account: typed_ref("account", &account_rec.remote_id),
        provider: p::ProviderIdentity {
            provider_id: PROVIDER.into(),
            artifact: ARTIFACT.into(),
        },
        credential_revision: creds.credential_revision,
    };

    // (b) Operator explicitly opts out the target via SetRule (deletes pending candidate),
    //     then deletes the rule.
    let mut opt_out_overrides = BTreeMap::new();
    opt_out_overrides.insert(OPT_OUT_TARGET.to_owned(), false);
    let mut disabled_rule = host.build_rule(
        acc,
        ReconciliationMode::Conservative,
        Some(AutoCancelPolicy {
            enabled: true,
            route: direct_route(),
            reason_id: None,
            anti_renewal_priority: false,
            target_overrides: opt_out_overrides,
        }),
        None,
    );
    disabled_rule.enabled = false;
    let Reply::Rule(opt_out_receipt) = host
        .inventory(Action::SetRule {
            account_id: acc,
            collection: COLLECTION_MEMBERSHIPS.into(),
            expected_revision: 1,
            rule: Box::new(disabled_rule),
        })
        .await
        .unwrap()
    else {
        panic!("expected Reply::Rule");
    };
    assert!(
        host.management
            .store
            .list_pending_inventory_effects(Some(acc))
            .await
            .unwrap()
            .is_empty()
    );

    let Reply::RuleDeleted = host
        .inventory(Action::DeleteRule {
            account_id: acc,
            collection: COLLECTION_MEMBERSHIPS.into(),
            expected_revision: opt_out_receipt.revision,
        })
        .await
        .unwrap()
    else {
        panic!("expected Reply::RuleDeleted");
    };

    // Stale worker tries to save reservation from the pre-opt-out candidate -> MUST fail closed!
    let stale_after_delete = host
        .management
        .store
        .save_auto_cancel_reservation(
            None,
            Some(&pending_key),
            &access,
            SPACE,
            Some(COLLECTION_MEMBERSHIPS),
            &terms,
            direct_route(),
            None,
            false,
        )
        .await;
    assert!(matches!(
        stale_after_delete,
        Err(crate::Error::Invalid("missing_inventory_rule"))
    ));
    // Manual reservation against the deleted rule also fails closed!
    let manual_after_delete = host
        .management
        .store
        .save_auto_cancel_reservation(
            None,
            None,
            &access,
            SPACE,
            Some(COLLECTION_MEMBERSHIPS),
            &terms,
            direct_route(),
            None,
            false,
        )
        .await;
    assert!(matches!(
        manual_after_delete,
        Err(crate::Error::Invalid("missing_inventory_rule"))
    ));
    assert!(host.list_auto_cancels(acc).await.is_empty());
    assert!(state.lock().await.cancel_calls.is_empty());

    // (c) Even if the rule is recreated without opt-out, a stale worker carrying the deleted
    //     `pending_key` MUST STILL be rejected because the pending effect no longer exists!
    let recreated = host.build_rule(
        acc,
        ReconciliationMode::Conservative,
        Some(AutoCancelPolicy {
            enabled: true,
            route: direct_route(),
            reason_id: None,
            anti_renewal_priority: false,
            target_overrides: BTreeMap::new(),
        }),
        None,
    );
    host.inventory(Action::SetRule {
        account_id: acc,
        collection: COLLECTION_MEMBERSHIPS.into(),
        expected_revision: 0,
        rule: Box::new(recreated),
    })
    .await
    .unwrap();
    let stale_missing_effect = host
        .management
        .store
        .save_auto_cancel_reservation(
            None,
            Some(&pending_key),
            &access,
            SPACE,
            Some(COLLECTION_MEMBERSHIPS),
            &terms,
            direct_route(),
            None,
            false,
        )
        .await;
    assert!(matches!(
        stale_missing_effect,
        Err(crate::Error::Invalid("stale_auto_cancel_candidate"))
    ));
    assert!(host.list_auto_cancels(acc).await.is_empty());

    // (d) Defense in depth at `fence_auto_cancel_for_send`: if an active reservation's
    //     originating rule row is absent, the fence MUST alert `"missing_inventory_rule"`
    //     and refuse to send cancellation!
    let Reply::AutoCancel(mut res) = host
        .inventory(Action::ReserveAutoCancel {
            account_id: acc,
            workspace_id: SPACE.into(),
            collection: Some(COLLECTION_MEMBERSHIPS.into()),
            key: membership.key.clone(),
            route: direct_route(),
            reason_id: None,
            anti_renewal_priority: false,
        })
        .await
        .unwrap()
    else {
        panic!("expected Reply::AutoCancel");
    };
    let assoc = host
        .management
        .store
        .list_inventory_association_meta(&acc.to_string(), Some(COLLECTION_MEMBERSHIPS))
        .await
        .unwrap()
        .into_iter()
        .find(|m| m.target_key == OPT_OUT_TARGET)
        .unwrap();
    res.state = AutoCancelState::Reviewing;
    res.subscription_item_id = Some(assoc.item_id.clone());
    res.expected_config_fingerprint = Some(assoc.created_config_fingerprint.clone());
    res.frozen_execution_node_id = Some(host.management.store.node_id.clone());
    res.pull_settled = true;
    res.pull_finished_at_ms = Some(now + 1000);
    host.management
        .store
        .upsert_inventory_auto_cancel(SPACE, &res)
        .await
        .unwrap();

    // Remove the rule row directly to simulate a missing rule reaching the send fence.
    crate::account_inventory::schema::rule::Entity::delete_by_id((
        acc.to_string(),
        COLLECTION_MEMBERSHIPS.to_owned(),
    ))
    .exec(&host.management.store.connection)
    .await
    .unwrap();

    let fence = host
        .management
        .store
        .fence_auto_cancel_for_send(
            SPACE,
            &res,
            &access,
            &terms,
            &direct_route(),
            false,
            Vec::new(),
        )
        .await
        .unwrap();
    match fence {
        crate::account_inventory::auto_cancel::AutoCancelFenceOutcome::AlreadyTerminal(done) => {
            assert_eq!(done.state, AutoCancelState::Alerted);
            assert_eq!(done.alert.as_deref(), Some("missing_inventory_rule"));
        }
        other => panic!("expected AlreadyTerminal(Alerted), got {other:?}"),
    }
    assert!(state.lock().await.cancel_calls.is_empty());

    let (_root, url) = host.close().await;
    check_offline_url(&url).await;
}

/// P1-7 regression: Updating or disabling a rule via `SetRule` while a scheduled pull is in
/// flight MUST preserve `pull_command` so `DeleteRule` still fails with `in_flight_pull`,
/// and completing or deferring that pull MUST clear `pull_command` without re-arming
/// `next_pull_at_ms` on the disabled rule.
#[tokio::test(start_paused = true)]
async fn inventory_set_rule_preserves_in_flight_pull_guard_and_disables_rearm() {
    let now = base_time_ms();
    let clock = VirtualClock::new(now);
    let mut host = VirtualHost::open(clock.clone()).await;

    let state = Arc::new(Mutex::new(MockState::new(PROVIDER, ARTIFACT, false)));
    host.attach_provider(state.clone(), None).await;

    let acc = host.create_account(PROVIDER, "remote-p17", "P17").await;
    host.save_credential(acc, 0, "sid=p17").await;

    let scheduled = Some(ScheduledPull {
        interval_secs: 600,
        page_size: 32,
        route: direct_route(),
    });
    for col in [COLLECTION_MEMBERSHIPS, COLLECTION_FOLLOWING] {
        let rule = host.build_rule(
            acc,
            ReconciliationMode::Conservative,
            None,
            scheduled.clone(),
        );
        host.inventory(Action::SetRule {
            account_id: acc,
            collection: col.into(),
            expected_revision: 0,
            rule: Box::new(rule),
        })
        .await
        .unwrap();
    }

    // Claim the due pull on COLLECTION_FOLLOWING (ordered before COLLECTION_MEMBERSHIPS).
    let claim1 = host
        .management
        .store
        .claim_inventory_pull(now)
        .await
        .unwrap()
        .expect("claim1");
    assert_eq!(claim1.collection, COLLECTION_FOLLOWING);

    // Disable COLLECTION_FOLLOWING while pull is in flight!
    let mut disabled1 = host.build_rule(acc, ReconciliationMode::Conservative, None, None);
    disabled1.enabled = false;
    let Reply::Rule(rev2) = host
        .inventory(Action::SetRule {
            account_id: acc,
            collection: COLLECTION_FOLLOWING.into(),
            expected_revision: 1,
            rule: Box::new(disabled1),
        })
        .await
        .unwrap()
    else {
        panic!("expected Reply::Rule");
    };
    assert!(!rev2.rule.enabled);
    assert!(rev2.next_pull_at_ms.is_none());

    // ListRules still reports `pull_in_flight = true`, and DeleteRule MUST still fail closed!
    let Reply::Rules(rules_mid) = host
        .inventory(Action::ListRules {
            account_id: Some(acc),
        })
        .await
        .unwrap()
    else {
        panic!("expected Reply::Rules");
    };
    let follow_mid = rules_mid
        .iter()
        .find(|r| r.collection == COLLECTION_FOLLOWING)
        .unwrap();
    assert!(follow_mid.pull_in_flight);
    let del_err = host
        .inventory(Action::DeleteRule {
            account_id: acc,
            collection: COLLECTION_FOLLOWING.into(),
            expected_revision: rev2.revision,
        })
        .await
        .unwrap_err();
    assert_eq!(
        del_err.cause.code(),
        connectrpc::ErrorCode::FailedPrecondition
    );
    assert_eq!(
        del_err.cause.primary_diagnostic(),
        "inventory/delete_rule_in_flight_pull"
    );

    // Complete the in-flight pull -> clears pull_command AND MUST keep next_pull_at_ms = None!
    host.management
        .store
        .complete_inventory_pull(claim1, now + 1000, None)
        .await
        .unwrap();
    let follow_done = host
        .management
        .store
        .inventory_rule(acc, COLLECTION_FOLLOWING)
        .await
        .unwrap();
    assert!(
        follow_done.next_pull_at_ms.is_none(),
        "completing an in-flight pull must not re-arm a disabled rule"
    );
    // DeleteRule now succeeds cleanly!
    let Reply::RuleDeleted = host
        .inventory(Action::DeleteRule {
            account_id: acc,
            collection: COLLECTION_FOLLOWING.into(),
            expected_revision: rev2.revision,
        })
        .await
        .unwrap()
    else {
        panic!("expected Reply::RuleDeleted");
    };

    // Repeat with `defer_inventory_pull` on COLLECTION_MEMBERSHIPS disabled mid-flight:
    // defer MUST clear pull_command and keep next_pull_at_ms = None so claim never hits Schema!
    let claim2 = host
        .management
        .store
        .claim_inventory_pull(now)
        .await
        .unwrap()
        .expect("claim2");
    assert_eq!(claim2.collection, COLLECTION_MEMBERSHIPS);
    let mut disabled2 = host.build_rule(acc, ReconciliationMode::Conservative, None, None);
    disabled2.enabled = false;
    let Reply::Rule(mem_rev2) = host
        .inventory(Action::SetRule {
            account_id: acc,
            collection: COLLECTION_MEMBERSHIPS.into(),
            expected_revision: 1,
            rule: Box::new(disabled2),
        })
        .await
        .unwrap()
    else {
        panic!("expected Reply::Rule");
    };
    host.management
        .store
        .defer_inventory_pull(&claim2, now + 2000)
        .await
        .unwrap();
    assert!(
        host.management
            .store
            .claim_inventory_pull(now + 10_000)
            .await
            .unwrap()
            .is_none()
    );
    let Reply::RuleDeleted = host
        .inventory(Action::DeleteRule {
            account_id: acc,
            collection: COLLECTION_MEMBERSHIPS.into(),
            expected_revision: mem_rev2.revision,
        })
        .await
        .unwrap()
    else {
        panic!("expected Reply::RuleDeleted");
    };

    let (_root, url) = host.close().await;
    check_offline_url(&url).await;
}

/// P1-8 regression: Deleting and recreating `(account_id, collection)` MUST advance the rule
/// revision monotonically past the deleted revision so stale `DeleteRule(expected_revision = 1)`
/// and stale staged batches targeting rev 1 BOTH fail with Conflict (no revision ABA).
#[tokio::test(start_paused = true)]
async fn inventory_delete_and_recreate_rule_prevents_revision_aba() {
    let now = base_time_ms();
    let clock = VirtualClock::new(now);
    let mut host = VirtualHost::open(clock.clone()).await;

    let state = Arc::new(Mutex::new(MockState::new(PROVIDER, ARTIFACT, false)));
    host.attach_provider(state.clone(), None).await;

    let acc = host.create_account(PROVIDER, "remote-p18", "P18").await;
    host.save_credential(acc, 0, "sid=p18").await;
    {
        let mut s = state.lock().await;
        s.set_page(
            "remote-p18",
            COLLECTION_MEMBERSHIPS,
            vec![p::InventoryObservation::Follow {
                target: typed_ref("creator", "creator/aba-1"),
                label: "Creator ABA".into(),
                target_handle: None,
            }],
            true,
        );
    }

    // 1. Create rule -> revision == 1.
    let rule_v1 = host.build_rule(acc, ReconciliationMode::Conservative, None, None);
    let Reply::Rule(created) = host
        .inventory(Action::SetRule {
            account_id: acc,
            collection: COLLECTION_MEMBERSHIPS.into(),
            expected_revision: 0,
            rule: Box::new(rule_v1.clone()),
        })
        .await
        .unwrap()
    else {
        panic!("expected Reply::Rule");
    };
    assert_eq!(created.revision, 1);

    // Stage & seal a batch against revision 1 (do NOT apply yet).
    let Reply::Batch(stale_batch) = host
        .inventory(Action::Refresh {
            account_id: acc,
            collection: COLLECTION_MEMBERSHIPS.into(),
            page_size: 32,
            route: direct_route(),
        })
        .await
        .unwrap()
    else {
        panic!("expected Reply::Batch");
    };
    assert_eq!(stale_batch.rule_revision, 1);

    // 2. Delete rule (rev 1) -> bumps durable revision floor to 1.
    let Reply::RuleDeleted = host
        .inventory(Action::DeleteRule {
            account_id: acc,
            collection: COLLECTION_MEMBERSHIPS.into(),
            expected_revision: 1,
        })
        .await
        .unwrap()
    else {
        panic!("expected Reply::RuleDeleted");
    };

    // 3. Recreate rule with expected_revision == 0 -> new revision MUST be 2!
    let Reply::Rule(recreated) = host
        .inventory(Action::SetRule {
            account_id: acc,
            collection: COLLECTION_MEMBERSHIPS.into(),
            expected_revision: 0,
            rule: Box::new(rule_v1.clone()),
        })
        .await
        .unwrap()
    else {
        panic!("expected Reply::Rule");
    };
    assert_eq!(recreated.revision, 2);

    // Idempotent retry of recreate (expected_revision = 0, identical rule) replays rev 2.
    let Reply::Rule(replayed) = host
        .inventory(Action::SetRule {
            account_id: acc,
            collection: COLLECTION_MEMBERSHIPS.into(),
            expected_revision: 0,
            rule: Box::new(rule_v1.clone()),
        })
        .await
        .unwrap()
    else {
        panic!("expected Reply::Rule");
    };
    assert_eq!(replayed.revision, 2);

    // 4. Stale DeleteRule(expected_revision = 1) MUST fail with Conflict (Aborted).
    let stale_delete = host
        .inventory(Action::DeleteRule {
            account_id: acc,
            collection: COLLECTION_MEMBERSHIPS.into(),
            expected_revision: 1,
        })
        .await
        .unwrap_err();
    assert_eq!(stale_delete.cause.code(), connectrpc::ErrorCode::Aborted);

    // 5. Stale batch staged against rev 1 MUST fail with Conflict (Aborted) on Apply!
    let stale_apply = host
        .inventory(Action::Apply {
            batch_id: stale_batch.batch_id,
            base_revision: stale_batch.base_revision,
        })
        .await
        .unwrap_err();
    assert_eq!(stale_apply.cause.code(), connectrpc::ErrorCode::Aborted);

    // 6. Delete rev 2 and recreate again -> monotonic revision 3.
    let Reply::RuleDeleted = host
        .inventory(Action::DeleteRule {
            account_id: acc,
            collection: COLLECTION_MEMBERSHIPS.into(),
            expected_revision: 2,
        })
        .await
        .unwrap()
    else {
        panic!("expected Reply::RuleDeleted");
    };
    let Reply::Rule(recreated_v3) = host
        .inventory(Action::SetRule {
            account_id: acc,
            collection: COLLECTION_MEMBERSHIPS.into(),
            expected_revision: 0,
            rule: Box::new(rule_v1),
        })
        .await
        .unwrap()
    else {
        panic!("expected Reply::Rule");
    };
    assert_eq!(recreated_v3.revision, 3);

    // Offline DB check proves `KIND_INVENTORY_RULE_REVISION_FLOOR` validates cleanly.
    let (_root, url) = host.close().await;
    check_offline_url(&url).await;
}

/// P1-9 regression:
/// (1) Manual `Refresh` against a valid unscheduled `CandidateOnly` rule rejects without
///     corrupting `last_pull` to `"collection_mismatch"` and produces 0 alerts in `StatusDigest`.
/// (2) A previously mismatched rule whose collection is restored in a live plugin descriptor
///     produces 0 alerts in `StatusDigest` even while stale `last_pull == "collection_mismatch"`
///     remains on disk.
#[tokio::test(start_paused = true)]
async fn inventory_status_digest_candidate_only_refresh_and_restored_collection() {
    const CANDIDATE_COL: &str = "candidate_only_col";
    const RESTORABLE_COL: &str = "restorable_remote_col";

    let now = base_time_ms();
    let clock = VirtualClock::new(now);
    let mut host = VirtualHost::open(clock.clone()).await;

    let state_v1 = Arc::new(Mutex::new(MockState::new(PROVIDER, ARTIFACT, false)));
    host.attach_provider_with_collections(
        state_v1,
        vec![
            p::InventoryCollection {
                id: COLLECTION_MEMBERSHIPS.into(),
                mode: p::InventoryMode::Remote,
            },
            p::InventoryCollection {
                id: CANDIDATE_COL.into(),
                mode: p::InventoryMode::CandidateOnly,
            },
            p::InventoryCollection {
                id: RESTORABLE_COL.into(),
                mode: p::InventoryMode::Remote,
            },
        ],
        None,
    )
    .await;

    let acc = host.create_account(PROVIDER, "remote-p19", "P19").await;
    host.save_credential(acc, 0, "sid=p19").await;

    let candidate_rule = host.build_rule(acc, ReconciliationMode::Conservative, None, None);
    host.inventory(Action::SetRule {
        account_id: acc,
        collection: CANDIDATE_COL.into(),
        expected_revision: 0,
        rule: Box::new(candidate_rule),
    })
    .await
    .unwrap();

    let restorable_rule = host.build_rule(
        acc,
        ReconciliationMode::Conservative,
        None,
        Some(ScheduledPull {
            interval_secs: 3600,
            page_size: 32,
            route: direct_route(),
        }),
    );
    host.inventory(Action::SetRule {
        account_id: acc,
        collection: RESTORABLE_COL.into(),
        expected_revision: 0,
        rule: Box::new(restorable_rule),
    })
    .await
    .unwrap();

    // (1) Manual Refresh on a valid unscheduled CandidateOnly rule fails with Unimplemented
    //     WITHOUT setting `last_pull = "collection_mismatch"`, and StatusDigest has 0 alerts.
    let refresh_err = host
        .inventory(Action::Refresh {
            account_id: acc,
            collection: CANDIDATE_COL.into(),
            page_size: 32,
            route: direct_route(),
        })
        .await
        .unwrap_err();
    assert_eq!(
        refresh_err.cause.code(),
        connectrpc::ErrorCode::Unimplemented
    );
    let candidate_after = host
        .management
        .store
        .inventory_rule(acc, CANDIDATE_COL)
        .await
        .unwrap();
    assert_eq!(candidate_after.last_pull, None);
    let digest_after_cand_refresh = host
        .management
        .status_digest(StatusDigestRequest::default())
        .await
        .unwrap();
    assert!(digest_after_cand_refresh.inventory_rule_alerts.is_empty());

    // (2) Upgrade plugin to v2 removing `restorable_remote_col` -> Refresh stamps
    //     `last_pull = "collection_mismatch"` and StatusDigest reports 1 alert.
    let state_v2 = Arc::new(Mutex::new(MockState::new(
        PROVIDER,
        "fixture-p19-v2",
        false,
    )));
    host.management.remove_plugin(PROVIDER).await.unwrap();
    host.attach_provider_with_collections(
        state_v2,
        vec![
            p::InventoryCollection {
                id: COLLECTION_MEMBERSHIPS.into(),
                mode: p::InventoryMode::Remote,
            },
            p::InventoryCollection {
                id: CANDIDATE_COL.into(),
                mode: p::InventoryMode::CandidateOnly,
            },
        ],
        None,
    )
    .await;
    let mismatch_err = host
        .inventory(Action::Refresh {
            account_id: acc,
            collection: RESTORABLE_COL.into(),
            page_size: 32,
            route: direct_route(),
        })
        .await
        .unwrap_err();
    assert_eq!(
        mismatch_err.cause.code(),
        connectrpc::ErrorCode::FailedPrecondition
    );
    assert_eq!(
        host.management
            .store
            .inventory_rule(acc, RESTORABLE_COL)
            .await
            .unwrap()
            .last_pull
            .as_deref(),
        Some(inventory::COLLECTION_MISMATCH_STATUS)
    );
    let digest_v2 = host
        .management
        .status_digest(StatusDigestRequest::default())
        .await
        .unwrap();
    assert_eq!(digest_v2.inventory_rule_alerts.len(), 1);
    assert_eq!(
        digest_v2.inventory_rule_alerts[0].collection,
        RESTORABLE_COL
    );

    // (3) Upgrade plugin to v3 restoring `restorable_remote_col` as Remote -> even though
    //     persisted `last_pull` is still `"collection_mismatch"`, live descriptor support wins
    //     and StatusDigest produces 0 alerts!
    let state_v3 = Arc::new(Mutex::new(MockState::new(
        PROVIDER,
        "fixture-p19-v3",
        false,
    )));
    host.management.remove_plugin(PROVIDER).await.unwrap();
    host.attach_provider_with_collections(
        state_v3,
        vec![
            p::InventoryCollection {
                id: COLLECTION_MEMBERSHIPS.into(),
                mode: p::InventoryMode::Remote,
            },
            p::InventoryCollection {
                id: CANDIDATE_COL.into(),
                mode: p::InventoryMode::CandidateOnly,
            },
            p::InventoryCollection {
                id: RESTORABLE_COL.into(),
                mode: p::InventoryMode::Remote,
            },
        ],
        None,
    )
    .await;
    assert_eq!(
        host.management
            .store
            .inventory_rule(acc, RESTORABLE_COL)
            .await
            .unwrap()
            .last_pull
            .as_deref(),
        Some(inventory::COLLECTION_MISMATCH_STATUS)
    );
    let Reply::Rules(rules_v3) = host
        .inventory(Action::ListRules {
            account_id: Some(acc),
        })
        .await
        .unwrap()
    else {
        panic!("expected Reply::Rules");
    };
    let restored = rules_v3
        .iter()
        .find(|r| r.collection == RESTORABLE_COL)
        .unwrap();
    assert!(restored.collection_supported);
    assert!(restored.mismatch_reason.is_none());
    let digest_v3 = host
        .management
        .status_digest(StatusDigestRequest::default())
        .await
        .unwrap();
    assert!(
        digest_v3.inventory_rule_alerts.is_empty(),
        "restored collection must produce 0 alerts in StatusDigest, got {:?}",
        digest_v3.inventory_rule_alerts
    );

    let (_root, url) = host.close().await;
    check_offline_url(&url).await;
}

/// P1-10 regression: Keyset pagination in `list_persisted_inventory_rules_chunked` traverses
/// every `(account_id, collection)` chunk without silent truncation across chunk boundaries,
/// exact chunk-multiple totals, account filters, and workspace filters.
#[tokio::test(start_paused = true)]
async fn inventory_list_persisted_rules_keyset_pagination_returns_all_rules_across_chunks() {
    const SECOND_SPACE: &str = "w3a-pagination-space";
    const COLS: [&str; 4] = ["col_a", "col_b", "col_c", "col_d"];

    let now = base_time_ms();
    let clock = VirtualClock::new(now);
    let mut host = VirtualHost::open(clock.clone()).await;

    Library::local(host.owner.clone(), SECOND_SPACE)
        .catalog()
        .initialize()
        .await
        .unwrap();

    let state = Arc::new(Mutex::new(MockState::new(PROVIDER, ARTIFACT, false)));
    host.attach_provider_with_collections(
        state,
        COLS.iter()
            .map(|id| p::InventoryCollection {
                id: (*id).into(),
                mode: p::InventoryMode::Remote,
            })
            .collect(),
        None,
    )
    .await;

    let acc1 = host
        .create_account(PROVIDER, "remote-p110-1", "P110-1")
        .await;
    host.save_credential(acc1, 0, "sid=p110-1").await;
    let acc2 = host
        .create_account(PROVIDER, "remote-p110-2", "P110-2")
        .await;
    host.save_credential(acc2, 0, "sid=p110-2").await;

    let plan = [
        (acc1, "col_a", SPACE),
        (acc1, "col_b", SECOND_SPACE),
        (acc1, "col_c", SPACE),
        (acc1, "col_d", SECOND_SPACE),
        (acc2, "col_a", SECOND_SPACE),
        (acc2, "col_b", SPACE),
        (acc2, "col_c", SECOND_SPACE),
    ];
    for (account_id, collection, ws) in plan {
        let mut rule = host.build_rule(account_id, ReconciliationMode::Conservative, None, None);
        rule.workspace_id = ws.into();
        host.inventory(Action::SetRule {
            account_id,
            collection: collection.into(),
            expected_revision: 0,
            rule: Box::new(rule),
        })
        .await
        .unwrap();
    }

    let mut expected_all: Vec<(String, String, String)> = plan
        .iter()
        .map(|(a, c, w)| (a.to_string(), (*c).to_owned(), (*w).to_owned()))
        .collect();
    expected_all.sort_by(|x, y| (&x.0, &x.1).cmp(&(&y.0, &y.1)));

    for chunk_size in [1u64, 2, 3, 7, 16] {
        let all = host
            .management
            .store
            .list_persisted_inventory_rules_chunked(None, None, false, chunk_size)
            .await
            .unwrap();
        let got_all: Vec<(String, String, String)> = all
            .iter()
            .map(|r| {
                (
                    r.account_id.to_string(),
                    r.collection.clone(),
                    r.workspace_id.clone(),
                )
            })
            .collect();
        assert_eq!(got_all, expected_all, "chunk_size={chunk_size}");

        let ws2 = host
            .management
            .store
            .list_persisted_inventory_rules_chunked(None, Some(SECOND_SPACE), false, chunk_size)
            .await
            .unwrap();
        let expected_ws2: Vec<_> = expected_all
            .iter()
            .filter(|(_, _, w)| w == SECOND_SPACE)
            .cloned()
            .collect();
        let got_ws2: Vec<_> = ws2
            .iter()
            .map(|r| {
                (
                    r.account_id.to_string(),
                    r.collection.clone(),
                    r.workspace_id.clone(),
                )
            })
            .collect();
        assert_eq!(got_ws2, expected_ws2, "ws2 chunk_size={chunk_size}");

        let only_acc1 = host
            .management
            .store
            .list_persisted_inventory_rules_chunked(Some(acc1), None, false, chunk_size)
            .await
            .unwrap();
        let expected_acc1: Vec<_> = expected_all
            .iter()
            .filter(|(a, _, _)| *a == acc1.to_string())
            .cloned()
            .collect();
        let got_acc1: Vec<_> = only_acc1
            .iter()
            .map(|r| {
                (
                    r.account_id.to_string(),
                    r.collection.clone(),
                    r.workspace_id.clone(),
                )
            })
            .collect();
        assert_eq!(got_acc1, expected_acc1, "acc1 chunk_size={chunk_size}");
    }

    let (_root, url) = host.close().await;
    check_offline_url(&url).await;
}

mod artifact_pins;
mod identity_proof;
mod target_overrides;
