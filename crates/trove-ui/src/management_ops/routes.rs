//! `RouteOps` state machine: node-scoped route subscriptions (write-only URLs, masked display),
//! nodes, pools, exact effective-route precedence (`ProviderOverride -> SubscriptionConfig -> Unconfigured`),
//! frozen active routes on in-flight runs, and pending refresh state preserving last active config.

use crate::error::UiError;
use rust_state::{Context, Feature, Input, TaskId};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use trove_core::library::catalog::SubscriptionRoute;

/// Explicit route selection choice across subscriptions, provider overrides, and active runs.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum RouteChoiceValue {
    #[default]
    Inherit,
    Local,
    Direct,
    Node {
        node_id: String,
    },
    Pool {
        pool_id: String,
    },
}

impl From<&SubscriptionRoute> for RouteChoiceValue {
    fn from(route: &SubscriptionRoute) -> Self {
        match route {
            SubscriptionRoute::Inherit => Self::Inherit,
            SubscriptionRoute::Local => Self::Local,
            SubscriptionRoute::Direct => Self::Direct,
            SubscriptionRoute::Node(id) => Self::Node {
                node_id: id.clone(),
            },
            SubscriptionRoute::Pool(id) => Self::Pool {
                pool_id: id.clone(),
            },
        }
    }
}

/// Authoritative source that produced a subscription's next-run effective route (C04).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EffectiveRouteSource {
    ProviderOverride,
    SubscriptionConfig,
    Unconfigured,
}

/// Resolved effective route for the next run of a subscription.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EffectiveRouteDisplay {
    pub source: EffectiveRouteSource,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub choice: Option<RouteChoiceValue>,
    pub ready: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unavailable_reason: Option<String>,
}

/// Masked route feed summary (NEVER stores or echoes raw subscription URLs!).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RouteSubscriptionDisplay {
    pub subscription_id: String,
    pub masked_label: String,
    pub node_count: u32,
    pub refresh_pending: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_refreshed_at_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
}

/// One node entry in a node's route catalog.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RouteNodeDisplay {
    pub id: String,
    pub name: String,
    pub enabled: bool,
    pub subscription_id: String,
}

/// One pool entry in a node's route catalog.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RoutePoolDisplay {
    pub id: String,
    pub node_ids: Vec<String>,
    pub selected_node: String,
}

/// Catalog snapshot returned by `ListRoutes` for one execution node.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RouteCatalogSnapshot {
    pub generation: u64,
    pub direct_enabled: bool,
    pub active_leases: u64,
    pub queued_leases: u64,
    pub closed: bool,
    pub candidate_pending: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failure: Option<String>,
    pub subscriptions: Vec<RouteSubscriptionDisplay>,
    pub nodes: Vec<RouteNodeDisplay>,
    pub pools: Vec<RoutePoolDisplay>,
}

/// Evaluate exact effective route precedence (`ProviderOverride -> SubscriptionConfig -> Unconfigured`)
/// against the active route catalog. NEVER silently falls back to `Direct`!
pub fn resolve_effective_route(
    provider_id: &str,
    provider_override: Option<&RouteChoiceValue>,
    subscription_route: &RouteChoiceValue,
    catalog: &RouteCatalogSnapshot,
) -> EffectiveRouteDisplay {
    if provider_id == "weft.local-import" {
        return EffectiveRouteDisplay {
            source: EffectiveRouteSource::SubscriptionConfig,
            choice: Some(RouteChoiceValue::Local),
            ready: true,
            unavailable_reason: None,
        };
    }

    let (source, chosen) = match provider_override {
        Some(ov) if *ov != RouteChoiceValue::Inherit => {
            (EffectiveRouteSource::ProviderOverride, Some(ov.clone()))
        }
        _ => match subscription_route {
            RouteChoiceValue::Inherit => (EffectiveRouteSource::Unconfigured, None),
            other => (
                EffectiveRouteSource::SubscriptionConfig,
                Some(other.clone()),
            ),
        },
    };

    let Some(choice) = chosen else {
        return EffectiveRouteDisplay {
            source: EffectiveRouteSource::Unconfigured,
            choice: None,
            ready: false,
            unavailable_reason: Some("route_unconfigured".into()),
        };
    };

    if catalog.closed {
        return EffectiveRouteDisplay {
            source,
            choice: Some(choice),
            ready: false,
            unavailable_reason: Some("route_runtime_closed".into()),
        };
    }
    if let Some(fail) = &catalog.failure {
        return EffectiveRouteDisplay {
            source,
            choice: Some(choice),
            ready: false,
            unavailable_reason: Some(format!("route_runtime_failed:{fail}")),
        };
    }

    let (ready, reason) = match &choice {
        RouteChoiceValue::Local => (true, None),
        RouteChoiceValue::Direct => {
            if catalog.direct_enabled {
                (true, None)
            } else {
                (false, Some("direct_route_disabled".into()))
            }
        }
        RouteChoiceValue::Node { node_id } => {
            if catalog.nodes.iter().any(|n| n.id == *node_id && n.enabled) {
                (true, None)
            } else {
                (false, Some("route_node_unavailable".into()))
            }
        }
        RouteChoiceValue::Pool { pool_id } => {
            let ready = catalog
                .pools
                .iter()
                .find(|p| p.id == *pool_id)
                .is_some_and(|pool| {
                    pool.node_ids
                        .iter()
                        .any(|nid| catalog.nodes.iter().any(|n| n.id == *nid && n.enabled))
                });
            if ready {
                (true, None)
            } else {
                (false, Some("route_pool_unavailable".into()))
            }
        }
        RouteChoiceValue::Inherit => (false, Some("route_unconfigured".into())),
    };

    EffectiveRouteDisplay {
        source,
        choice: Some(choice),
        ready,
        unavailable_reason: reason,
    }
}

/// Mask a write-only route subscription URL for safe display without leaking secrets or tokens.
pub fn mask_route_subscription_label(subscription_id: &str) -> String {
    format!("subscription:{subscription_id} (url hidden)")
}

/// Snapshot emitted by `RouteOps`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RouteOpsSnapshot {
    pub node_id: String,
    pub catalog: RouteCatalogSnapshot,
    pub provider_overrides: BTreeMap<String, RouteChoiceValue>,
    /// Frozen active routes for in-flight runs; immune to subsequent config/override edits!
    pub frozen_run_routes: BTreeMap<String, RouteChoiceValue>,
    /// Canonical alias exposing live frozen active routes for in-flight runs (Wave 3B P1 #13).
    #[serde(default)]
    pub frozen_active_routes: BTreeMap<String, RouteChoiceValue>,
    pub refreshing_subscriptions: BTreeSet<String>,
    pub loading: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_error: Option<UiError>,
    pub closed: bool,
}

/// Intents driving `RouteOps`.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum RouteOpsIntent {
    /// Update authoritative executor `node_id` resolved from connected management backend (Wave 3B P1 #7).
    SetNodeId {
        node_id: String,
    },
    LoadRoutes,
    /// Write-only URL feed subscription: URL is dispatched in work and NEVER retained in state!
    SubscribeRouteFeed {
        subscription_id: String,
        url: String,
        first_port: u32,
        fetch_route: RouteChoiceValue,
    },
    ImportRouteFeed {
        subscription_id: String,
        url: String,
        content: Vec<u8>,
        first_port: u32,
    },
    RefreshRouteFeed {
        subscription_id: String,
        fetch_route: RouteChoiceValue,
    },
    EnableRouteNode {
        node_id: String,
        enabled: bool,
    },
    PutRoutePool {
        pool: RoutePoolDisplay,
    },
    SetProviderOverride {
        provider_id: String,
        route: RouteChoiceValue,
    },
    /// Clear a persisted provider-level route override back to `Inherit` (Wave 3B P1 #13).
    ClearProviderOverride {
        provider_id: String,
    },
    /// Freeze the exact active route for an in-flight run command (C04).
    FreezeRunRoute {
        run_command_id: String,
        route: RouteChoiceValue,
    },
    ReleaseRunRoute {
        run_command_id: String,
    },
    /// Synchronize live active-run frozen routes observed from subscriptions/activity (Wave 3B P1 #13).
    SyncFrozenActiveRoutes {
        active_routes: BTreeMap<String, RouteChoiceValue>,
    },
    Close,
}

/// Asynchronous work emitted by `RouteOps`.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum RouteOpsWork {
    ListRoutes {
        node_id: String,
        #[serde(default, skip_serializing_if = "String::is_empty")]
        workspace_id: String,
    },
    PersistProviderRouteOverride {
        node_id: String,
        #[serde(default, skip_serializing_if = "String::is_empty")]
        workspace_id: String,
        provider_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        route: Option<RouteChoiceValue>,
    },
    SubscribeFeed {
        node_id: String,
        subscription_id: String,
        url: String,
        first_port: u32,
        fetch_route: RouteChoiceValue,
    },
    ImportFeed {
        node_id: String,
        subscription_id: String,
        url: String,
        content: Vec<u8>,
        first_port: u32,
    },
    RefreshFeed {
        node_id: String,
        subscription_id: String,
        fetch_route: RouteChoiceValue,
    },
    EnableNode {
        node_id: String,
        route_node_id: String,
        enabled: bool,
    },
    PutPool {
        node_id: String,
        pool: RoutePoolDisplay,
    },
}

impl std::fmt::Debug for RouteOpsIntent {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::SetNodeId { node_id } => f
                .debug_struct("SetNodeId")
                .field("node_id", node_id)
                .finish(),
            Self::LoadRoutes => f.write_str("LoadRoutes"),
            Self::SubscribeRouteFeed {
                subscription_id,
                first_port,
                fetch_route,
                ..
            } => f
                .debug_struct("SubscribeRouteFeed")
                .field("subscription_id", subscription_id)
                .field("url", &"<redacted>")
                .field("first_port", first_port)
                .field("fetch_route", fetch_route)
                .finish(),
            Self::ImportRouteFeed {
                subscription_id,
                content,
                first_port,
                ..
            } => f
                .debug_struct("ImportRouteFeed")
                .field("subscription_id", subscription_id)
                .field("url", &"<redacted>")
                .field("content_bytes", &content.len())
                .field("first_port", first_port)
                .finish(),
            Self::RefreshRouteFeed {
                subscription_id,
                fetch_route,
            } => f
                .debug_struct("RefreshRouteFeed")
                .field("subscription_id", subscription_id)
                .field("fetch_route", fetch_route)
                .finish(),
            Self::EnableRouteNode { node_id, enabled } => f
                .debug_struct("EnableRouteNode")
                .field("node_id", node_id)
                .field("enabled", enabled)
                .finish(),
            Self::PutRoutePool { pool } => {
                f.debug_struct("PutRoutePool").field("pool", pool).finish()
            }
            Self::SetProviderOverride { provider_id, route } => f
                .debug_struct("SetProviderOverride")
                .field("provider_id", provider_id)
                .field("route", route)
                .finish(),
            Self::ClearProviderOverride { provider_id } => f
                .debug_struct("ClearProviderOverride")
                .field("provider_id", provider_id)
                .finish(),
            Self::FreezeRunRoute {
                run_command_id,
                route,
            } => f
                .debug_struct("FreezeRunRoute")
                .field("run_command_id", run_command_id)
                .field("route", route)
                .finish(),
            Self::ReleaseRunRoute { run_command_id } => f
                .debug_struct("ReleaseRunRoute")
                .field("run_command_id", run_command_id)
                .finish(),
            Self::SyncFrozenActiveRoutes { active_routes } => f
                .debug_struct("SyncFrozenActiveRoutes")
                .field("active_routes", active_routes)
                .finish(),
            Self::Close => f.write_str("Close"),
        }
    }
}

impl std::fmt::Debug for RouteOpsWork {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::ListRoutes {
                node_id,
                workspace_id,
            } => f
                .debug_struct("ListRoutes")
                .field("node_id", node_id)
                .field("workspace_id", workspace_id)
                .finish(),
            Self::PersistProviderRouteOverride {
                node_id,
                workspace_id,
                provider_id,
                route,
            } => f
                .debug_struct("PersistProviderRouteOverride")
                .field("node_id", node_id)
                .field("workspace_id", workspace_id)
                .field("provider_id", provider_id)
                .field("route", route)
                .finish(),
            Self::SubscribeFeed {
                node_id,
                subscription_id,
                first_port,
                fetch_route,
                ..
            } => f
                .debug_struct("SubscribeFeed")
                .field("node_id", node_id)
                .field("subscription_id", subscription_id)
                .field("url", &"<redacted>")
                .field("first_port", first_port)
                .field("fetch_route", fetch_route)
                .finish(),
            Self::ImportFeed {
                node_id,
                subscription_id,
                content,
                first_port,
                ..
            } => f
                .debug_struct("ImportFeed")
                .field("node_id", node_id)
                .field("subscription_id", subscription_id)
                .field("url", &"<redacted>")
                .field("content_bytes", &content.len())
                .field("first_port", first_port)
                .finish(),
            Self::RefreshFeed {
                node_id,
                subscription_id,
                fetch_route,
            } => f
                .debug_struct("RefreshFeed")
                .field("node_id", node_id)
                .field("subscription_id", subscription_id)
                .field("fetch_route", fetch_route)
                .finish(),
            Self::EnableNode {
                node_id,
                route_node_id,
                enabled,
            } => f
                .debug_struct("EnableNode")
                .field("node_id", node_id)
                .field("route_node_id", route_node_id)
                .field("enabled", enabled)
                .finish(),
            Self::PutPool { node_id, pool } => f
                .debug_struct("PutPool")
                .field("node_id", node_id)
                .field("pool", pool)
                .finish(),
        }
    }
}

/// Replies returned to `RouteOps`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum RouteOpsReply {
    RoutesLoaded {
        catalog: RouteCatalogSnapshot,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        provider_overrides: Option<BTreeMap<String, RouteChoiceValue>>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        frozen_active_routes: Option<BTreeMap<String, RouteChoiceValue>>,
    },
    ProviderRouteOverridePersisted {
        provider_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        route: Option<RouteChoiceValue>,
    },
    FeedRefreshed {
        subscription_id: String,
    },
    MutationSucceeded {
        subscription_id: Option<String>,
    },
    Failed {
        subscription_id: Option<String>,
        error: UiError,
    },
}

/// Facts emitted by `RouteOps`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum RouteOpsFact {
    CatalogUpdated { generation: u64 },
    ProviderOverrideChanged { provider_id: String },
    Closed,
}

/// Allowlisted metric categories for `RouteOps`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RouteOpsMetric {
    RoutesLoaded,
    RouteRefreshed,
    RouteError,
}

/// Portable `rust-state` feature owning node-scoped route catalogs and precedence rules.
/// Intentionally omits `Serialize`/`Deserialize` so unconfigured engines cannot record raw
/// `ImportRouteFeed` URLs or bodies under `RecordingPolicy::Replayable` (R02).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RouteOps {
    node_id: String,
    workspace_id: String,
    catalog: RouteCatalogSnapshot,
    provider_overrides: BTreeMap<String, RouteChoiceValue>,
    frozen_run_routes: BTreeMap<String, RouteChoiceValue>,
    refreshing_subscriptions: BTreeSet<String>,
    node_scope: rust_state::Scope<String>,
    list_slot: Option<TaskId>,
    loading: bool,
    last_error: Option<UiError>,
    closed: bool,
}

impl RouteOps {
    pub fn new(node_id: impl Into<String>) -> Self {
        Self::for_workspace(node_id, String::new())
    }

    pub fn for_workspace(node_id: impl Into<String>, workspace_id: impl Into<String>) -> Self {
        Self {
            node_id: node_id.into(),
            workspace_id: workspace_id.into(),
            catalog: RouteCatalogSnapshot::default(),
            provider_overrides: BTreeMap::new(),
            frozen_run_routes: BTreeMap::new(),
            refreshing_subscriptions: BTreeSet::new(),
            node_scope: rust_state::Scope::default(),
            list_slot: None,
            loading: false,
            last_error: None,
            closed: false,
        }
    }

    fn issue(
        &mut self,
        work: RouteOpsWork,
        cx: &mut Context<RouteOpsWork, RouteOpsFact>,
    ) -> TaskId {
        self.node_scope.transition(Some(self.node_id.clone()), cx);
        let task = cx.run(work);
        self.node_scope.track(task);
        task
    }

    fn load_catalog(&mut self, cx: &mut Context<RouteOpsWork, RouteOpsFact>) {
        if let Some(previous) = self.list_slot.take() {
            self.node_scope.retire(previous);
            cx.cancel(previous);
        }
        self.loading = true;
        self.list_slot = Some(self.issue(
            RouteOpsWork::ListRoutes {
                node_id: self.node_id.clone(),
                workspace_id: self.workspace_id.clone(),
            },
            cx,
        ));
    }

    pub fn with_workspace(mut self, workspace_id: impl Into<String>) -> Self {
        self.workspace_id = workspace_id.into();
        self
    }

    /// Resolve effective route for a subscription using current provider overrides and catalog.
    pub fn effective_route_for(
        &self,
        provider_id: &str,
        subscription_route: &RouteChoiceValue,
    ) -> EffectiveRouteDisplay {
        resolve_effective_route(
            provider_id,
            self.provider_overrides.get(provider_id),
            subscription_route,
            &self.catalog,
        )
    }

    /// Look up the frozen active route for an in-flight run (unaffected by subsequent edits!).
    pub fn active_route_for_run(&self, run_command_id: &str) -> Option<&RouteChoiceValue> {
        self.frozen_run_routes.get(run_command_id)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum RouteOpsExpected {
    Catalog,
    Provider(String),
    Refresh(String),
    Mutation(Option<String>),
}
impl Feature for RouteOps {
    type ExpectedReply = RouteOpsExpected;

    fn expected(work: &Self::Work) -> Self::ExpectedReply {
        use RouteOpsExpected as E;
        use RouteOpsWork as W;
        match work {
            W::ListRoutes { .. } => E::Catalog,
            W::PersistProviderRouteOverride { provider_id, .. } => E::Provider(provider_id.clone()),
            W::SubscribeFeed {
                subscription_id, ..
            }
            | W::ImportFeed {
                subscription_id, ..
            } => E::Mutation(Some(subscription_id.clone())),
            W::RefreshFeed {
                subscription_id, ..
            } => E::Refresh(subscription_id.clone()),
            W::EnableNode { .. } | W::PutPool { .. } => E::Mutation(None),
        }
    }
    fn accepts(
        &self,
        _id: rust_state::TaskId,
        expected: &Self::ExpectedReply,
        reply: &Self::Reply,
    ) -> bool {
        use RouteOpsExpected as E;
        use RouteOpsReply as R;
        match (expected, reply) {
            (E::Catalog, R::RoutesLoaded { .. })
            | (
                E::Catalog | E::Provider(_),
                R::Failed {
                    subscription_id: None,
                    ..
                },
            ) => true,
            (E::Provider(k), R::ProviderRouteOverridePersisted { provider_id, .. }) => {
                k == provider_id
            }
            (
                E::Refresh(key),
                R::FeedRefreshed { subscription_id }
                | R::Failed {
                    subscription_id: Some(subscription_id),
                    ..
                },
            ) => key == subscription_id,
            (
                E::Mutation(k),
                R::MutationSucceeded { subscription_id }
                | R::Failed {
                    subscription_id, ..
                },
            ) => k == subscription_id,
            _ => false,
        }
    }

    const SCHEMA: &'static str = "trove.ui.route_ops/v3";

    type Intent = RouteOpsIntent;
    type Reply = RouteOpsReply;
    type Work = RouteOpsWork;
    type Fact = RouteOpsFact;
    type View = RouteOpsSnapshot;
    type Metric = RouteOpsMetric;

    fn view(&self) -> Self::View {
        let mut catalog = self.catalog.clone();
        for sub in &mut catalog.subscriptions {
            if self.refreshing_subscriptions.contains(&sub.subscription_id) {
                sub.refresh_pending = true;
            }
        }
        RouteOpsSnapshot {
            node_id: self.node_id.clone(),
            catalog,
            provider_overrides: self.provider_overrides.clone(),
            frozen_run_routes: self.frozen_run_routes.clone(),
            frozen_active_routes: self.frozen_run_routes.clone(),
            refreshing_subscriptions: self.refreshing_subscriptions.clone(),
            loading: self.loading,
            last_error: self.last_error.clone(),
            closed: self.closed,
        }
    }

    fn metrics(
        &self,
        input: &Input<Self::Intent, Self::Reply>,
        step: &rust_state::Step<Self::Work, Self::Fact>,
    ) -> Vec<Self::Metric> {
        match input {
            Input::Receive {
                reply: RouteOpsReply::RoutesLoaded { .. },
                ..
            } if step
                .facts
                .iter()
                .any(|f| matches!(f, RouteOpsFact::CatalogUpdated { .. })) =>
            {
                vec![RouteOpsMetric::RoutesLoaded]
            }
            Input::Receive {
                reply: RouteOpsReply::FeedRefreshed { .. },
                ..
            } => vec![RouteOpsMetric::RouteRefreshed],
            Input::Receive {
                reply: RouteOpsReply::Failed { .. },
                ..
            } => vec![RouteOpsMetric::RouteError],
            _ => Vec::new(),
        }
    }

    fn reduce(
        &mut self,
        input: &Input<Self::Intent, Self::Reply>,
        cx: &mut Context<Self::Work, Self::Fact>,
    ) {
        if self.closed {
            return;
        }
        match input {
            Input::Send(intent) => match intent {
                RouteOpsIntent::SetNodeId { node_id } => {
                    let trimmed = node_id.trim();
                    if !trimmed.is_empty() && trimmed != self.node_id {
                        self.node_scope.transition(None, cx);
                        *self = Self::for_workspace(trimmed, self.workspace_id.clone());
                    }
                }
                RouteOpsIntent::LoadRoutes => {
                    self.load_catalog(cx);
                }
                RouteOpsIntent::SubscribeRouteFeed {
                    subscription_id,
                    url,
                    first_port,
                    fetch_route,
                } => {
                    // Reject empty URL or implicit Inherit fetch route; never retain URL in state!
                    if url.trim().is_empty() || *fetch_route == RouteChoiceValue::Inherit {
                        self.last_error = Some(UiError::invalid_argument(
                            "route feed subscription requires non-empty URL and explicit route",
                        ));
                        return;
                    }
                    if !self
                        .refreshing_subscriptions
                        .insert(subscription_id.clone())
                    {
                        return;
                    }
                    self.last_error = None;
                    self.issue(
                        RouteOpsWork::SubscribeFeed {
                            node_id: self.node_id.clone(),
                            subscription_id: subscription_id.clone(),
                            url: url.clone(),
                            first_port: *first_port,
                            fetch_route: fetch_route.clone(),
                        },
                        cx,
                    );
                }
                RouteOpsIntent::ImportRouteFeed {
                    subscription_id,
                    url,
                    content,
                    first_port,
                } => {
                    if !self
                        .refreshing_subscriptions
                        .insert(subscription_id.clone())
                    {
                        return;
                    }
                    self.last_error = None;
                    self.issue(
                        RouteOpsWork::ImportFeed {
                            node_id: self.node_id.clone(),
                            subscription_id: subscription_id.clone(),
                            url: url.clone(),
                            content: content.clone(),
                            first_port: *first_port,
                        },
                        cx,
                    );
                }
                RouteOpsIntent::RefreshRouteFeed {
                    subscription_id,
                    fetch_route,
                } => {
                    // Preserve last active catalog while marking this subscription pending refresh!
                    if !self
                        .refreshing_subscriptions
                        .insert(subscription_id.clone())
                    {
                        return;
                    }
                    self.last_error = None;
                    self.issue(
                        RouteOpsWork::RefreshFeed {
                            node_id: self.node_id.clone(),
                            subscription_id: subscription_id.clone(),
                            fetch_route: fetch_route.clone(),
                        },
                        cx,
                    );
                }
                RouteOpsIntent::EnableRouteNode { node_id, enabled } => {
                    self.issue(
                        RouteOpsWork::EnableNode {
                            node_id: self.node_id.clone(),
                            route_node_id: node_id.clone(),
                            enabled: *enabled,
                        },
                        cx,
                    );
                }
                RouteOpsIntent::PutRoutePool { pool } => {
                    self.issue(
                        RouteOpsWork::PutPool {
                            node_id: self.node_id.clone(),
                            pool: pool.clone(),
                        },
                        cx,
                    );
                }
                RouteOpsIntent::SetProviderOverride { provider_id, route } => {
                    // Persists override via ManagementBackend; ONLY affects future commands and
                    // NEVER mutates `frozen_run_routes` (C04, Wave 3B P1 #13)!
                    let persisted_route = match route {
                        RouteChoiceValue::Inherit => None,
                        other => Some(other.clone()),
                    };
                    self.last_error = None;
                    self.issue(
                        RouteOpsWork::PersistProviderRouteOverride {
                            node_id: self.node_id.clone(),
                            workspace_id: self.workspace_id.clone(),
                            provider_id: provider_id.clone(),
                            route: persisted_route,
                        },
                        cx,
                    );
                }
                RouteOpsIntent::ClearProviderOverride { provider_id } => {
                    self.last_error = None;
                    self.issue(
                        RouteOpsWork::PersistProviderRouteOverride {
                            node_id: self.node_id.clone(),
                            workspace_id: self.workspace_id.clone(),
                            provider_id: provider_id.clone(),
                            route: None,
                        },
                        cx,
                    );
                }
                RouteOpsIntent::FreezeRunRoute {
                    run_command_id,
                    route,
                } => {
                    self.frozen_run_routes
                        .entry(run_command_id.clone())
                        .or_insert_with(|| route.clone());
                }
                RouteOpsIntent::ReleaseRunRoute { run_command_id } => {
                    self.frozen_run_routes.remove(run_command_id);
                }
                RouteOpsIntent::SyncFrozenActiveRoutes { active_routes } => {
                    for (run_id, route) in active_routes {
                        self.frozen_run_routes
                            .entry(run_id.clone())
                            .or_insert_with(|| route.clone());
                    }
                }
                RouteOpsIntent::Close => {
                    self.closed = true;
                    self.node_scope.transition(None, cx);
                    self.list_slot = None;
                    self.refreshing_subscriptions.clear();
                    self.loading = false;
                    cx.fact(RouteOpsFact::Closed);
                }
            },
            Input::Receive { id, reply } => {
                self.node_scope.retire(*id);
                match reply {
                    RouteOpsReply::RoutesLoaded {
                        catalog,
                        provider_overrides,
                        frozen_active_routes,
                    } => {
                        if self.list_slot == Some(*id) {
                            self.list_slot = None;
                        }
                        self.loading = false;
                        if catalog.generation < self.catalog.generation {
                            return;
                        }
                        self.last_error = None;
                        self.catalog = catalog.clone();
                        if let Some(failure) = &mut self.catalog.failure {
                            *failure = "route catalog refresh failed".into();
                        }
                        for feed in &mut self.catalog.subscriptions {
                            feed.masked_label =
                                mask_route_subscription_label(&feed.subscription_id);
                            if let Some(failure) = &mut feed.last_error {
                                *failure = "route feed refresh failed".into();
                            }
                        }
                        if let Some(overrides) = provider_overrides {
                            self.provider_overrides = overrides.clone();
                        }
                        if let Some(frozen) = frozen_active_routes {
                            for (run_id, route) in frozen {
                                self.frozen_run_routes
                                    .entry(run_id.clone())
                                    .or_insert_with(|| route.clone());
                            }
                        }
                        cx.fact(RouteOpsFact::CatalogUpdated {
                            generation: catalog.generation,
                        });
                    }
                    RouteOpsReply::ProviderRouteOverridePersisted { provider_id, route } => {
                        match route {
                            Some(choice) if *choice != RouteChoiceValue::Inherit => {
                                self.provider_overrides
                                    .insert(provider_id.clone(), choice.clone());
                            }
                            _ => {
                                self.provider_overrides.remove(provider_id);
                            }
                        }
                        self.last_error = None;
                        cx.fact(RouteOpsFact::ProviderOverrideChanged {
                            provider_id: provider_id.clone(),
                        });
                    }
                    RouteOpsReply::FeedRefreshed { subscription_id } => {
                        self.refreshing_subscriptions.remove(subscription_id);
                        self.last_error = None;
                        self.load_catalog(cx);
                    }
                    RouteOpsReply::MutationSucceeded { subscription_id } => {
                        if let Some(sub_id) = subscription_id {
                            self.refreshing_subscriptions.remove(sub_id);
                        }
                        self.last_error = None;
                        // Re-read authoritative catalog after every mutation (never fabricate active routes!).
                        self.load_catalog(cx);
                    }
                    RouteOpsReply::Failed {
                        subscription_id,
                        error,
                    } => {
                        if self.list_slot == Some(*id) {
                            self.list_slot = None;
                            self.loading = false;
                        }
                        // Backend errors can contain the private feed URL or imported contents.
                        let safe_error = UiError::new(error.code, "route operation failed");
                        if let Some(sub_id) = subscription_id {
                            self.refreshing_subscriptions.remove(sub_id);
                            if let Some(sub) = self
                                .catalog
                                .subscriptions
                                .iter_mut()
                                .find(|s| s.subscription_id == *sub_id)
                            {
                                sub.last_error = Some(safe_error.message.clone());
                            }
                        }
                        // Preserve last active catalog cleanly on error!
                        self.last_error = Some(safe_error);
                    }
                }
            }
        }
    }
}
