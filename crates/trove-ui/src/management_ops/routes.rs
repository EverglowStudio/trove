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
            other => (EffectiveRouteSource::SubscriptionConfig, Some(other.clone())),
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
                    pool.node_ids.iter().any(|nid| {
                        catalog.nodes.iter().any(|n| n.id == *nid && n.enabled)
                    })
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
    pub refreshing_subscriptions: BTreeSet<String>,
    pub loading: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_error: Option<UiError>,
    pub closed: bool,
}

/// Intents driving `RouteOps`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum RouteOpsIntent {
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
    /// Freeze the exact active route for an in-flight run command (C04).
    FreezeRunRoute {
        run_command_id: String,
        route: RouteChoiceValue,
    },
    ReleaseRunRoute {
        run_command_id: String,
    },
    Close,
}

/// Asynchronous work emitted by `RouteOps`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum RouteOpsWork {
    ListRoutes {
        node_id: String,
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

/// Replies returned to `RouteOps`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum RouteOpsReply {
    RoutesLoaded {
        catalog: RouteCatalogSnapshot,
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
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RouteOps {
    node_id: String,
    catalog: RouteCatalogSnapshot,
    provider_overrides: BTreeMap<String, RouteChoiceValue>,
    frozen_run_routes: BTreeMap<String, RouteChoiceValue>,
    refreshing_subscriptions: BTreeSet<String>,
    list_slot: Option<TaskId>,
    loading: bool,
    last_error: Option<UiError>,
    closed: bool,
}

impl RouteOps {
    pub fn new(node_id: impl Into<String>) -> Self {
        Self {
            node_id: node_id.into(),
            catalog: RouteCatalogSnapshot::default(),
            provider_overrides: BTreeMap::new(),
            frozen_run_routes: BTreeMap::new(),
            refreshing_subscriptions: BTreeSet::new(),
            list_slot: None,
            loading: false,
            last_error: None,
            closed: false,
        }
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

impl Feature for RouteOps {
    const SCHEMA: &'static str = "trove.ui.route_ops/v1";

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
            refreshing_subscriptions: self.refreshing_subscriptions.clone(),
            loading: self.loading,
            last_error: self.last_error.clone(),
            closed: self.closed,
        }
    }

    fn metrics(
        &self,
        input: &Input<Self::Intent, Self::Reply>,
        _step: &rust_state::Step<Self::Work, Self::Fact>,
    ) -> Vec<Self::Metric> {
        match input {
            Input::Receive {
                reply: RouteOpsReply::RoutesLoaded { .. },
                ..
            } => vec![RouteOpsMetric::RoutesLoaded],
            Input::Send(RouteOpsIntent::RefreshRouteFeed { .. }) => {
                vec![RouteOpsMetric::RouteRefreshed]
            }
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
                RouteOpsIntent::LoadRoutes => {
                    self.loading = true;
                    cx.run_latest(
                        &mut self.list_slot,
                        RouteOpsWork::ListRoutes {
                            node_id: self.node_id.clone(),
                        },
                    );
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
                    self.refreshing_subscriptions.insert(subscription_id.clone());
                    self.last_error = None;
                    cx.run(RouteOpsWork::SubscribeFeed {
                        node_id: self.node_id.clone(),
                        subscription_id: subscription_id.clone(),
                        url: url.clone(),
                        first_port: *first_port,
                        fetch_route: fetch_route.clone(),
                    });
                }
                RouteOpsIntent::ImportRouteFeed {
                    subscription_id,
                    url,
                    content,
                    first_port,
                } => {
                    self.refreshing_subscriptions.insert(subscription_id.clone());
                    self.last_error = None;
                    cx.run(RouteOpsWork::ImportFeed {
                        node_id: self.node_id.clone(),
                        subscription_id: subscription_id.clone(),
                        url: url.clone(),
                        content: content.clone(),
                        first_port: *first_port,
                    });
                }
                RouteOpsIntent::RefreshRouteFeed {
                    subscription_id,
                    fetch_route,
                } => {
                    // Preserve last active catalog while marking this subscription pending refresh!
                    self.refreshing_subscriptions.insert(subscription_id.clone());
                    self.last_error = None;
                    cx.run(RouteOpsWork::RefreshFeed {
                        node_id: self.node_id.clone(),
                        subscription_id: subscription_id.clone(),
                        fetch_route: fetch_route.clone(),
                    });
                }
                RouteOpsIntent::EnableRouteNode { node_id, enabled } => {
                    cx.run(RouteOpsWork::EnableNode {
                        node_id: self.node_id.clone(),
                        route_node_id: node_id.clone(),
                        enabled: *enabled,
                    });
                }
                RouteOpsIntent::PutRoutePool { pool } => {
                    cx.run(RouteOpsWork::PutPool {
                        node_id: self.node_id.clone(),
                        pool: pool.clone(),
                    });
                }
                RouteOpsIntent::SetProviderOverride { provider_id, route } => {
                    // Only affects future commands; `frozen_run_routes` remain untouched (C04)!
                    if *route == RouteChoiceValue::Inherit {
                        self.provider_overrides.remove(provider_id);
                    } else {
                        self.provider_overrides
                            .insert(provider_id.clone(), route.clone());
                    }
                    cx.fact(RouteOpsFact::ProviderOverrideChanged {
                        provider_id: provider_id.clone(),
                    });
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
                RouteOpsIntent::Close => {
                    self.closed = true;
                    cx.cancel_slot(&mut self.list_slot);
                    cx.fact(RouteOpsFact::Closed);
                }
            },
            Input::Receive { id, reply } => match reply {
                RouteOpsReply::RoutesLoaded { catalog } => {
                    if self.list_slot == Some(*id) {
                        self.list_slot = None;
                    }
                    self.loading = false;
                    self.last_error = None;
                    self.catalog = catalog.clone();
                    cx.fact(RouteOpsFact::CatalogUpdated {
                        generation: catalog.generation,
                    });
                }
                RouteOpsReply::MutationSucceeded { subscription_id } => {
                    if let Some(sub_id) = subscription_id {
                        self.refreshing_subscriptions.remove(sub_id);
                    }
                    self.last_error = None;
                    // Re-read authoritative catalog after every mutation (never fabricate active routes!).
                    self.loading = true;
                    cx.run_latest(
                        &mut self.list_slot,
                        RouteOpsWork::ListRoutes {
                            node_id: self.node_id.clone(),
                        },
                    );
                }
                RouteOpsReply::Failed {
                    subscription_id,
                    error,
                } => {
                    if self.list_slot == Some(*id) {
                        self.list_slot = None;
                    }
                    self.loading = false;
                    if let Some(sub_id) = subscription_id {
                        self.refreshing_subscriptions.remove(sub_id);
                        if let Some(sub) = self
                            .catalog
                            .subscriptions
                            .iter_mut()
                            .find(|s| s.subscription_id == *sub_id)
                        {
                            sub.last_error = Some(error.message.clone());
                        }
                    }
                    // Preserve last active catalog cleanly on error!
                    self.last_error = Some(error.clone());
                }
            },
        }
    }
}
