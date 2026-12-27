//! Connection, workspace routing, granular capabilities, and sync commit watermarks.
//!
//! Enforces strict separation between local durability and remote confirmation:
//! a local write or an active network link NEVER promotes a commit to `RemoteConfirmed`;
//! only an explicit remote confirmation watermark does.

use crate::error::{UiError, UiErrorCode};
use rust_state::{Context, Feature, Input, TaskId};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use trove_core::library::ItemVersion;

/// Transport and authorization lifecycle for a workspace connection.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ConnectionPhase {
    #[default]
    Connecting,
    Connected,
    Reconnecting,
    Offline,
    DaemonUnavailable,
    Unauthorized,
}

/// Independent capability flags for the active node and workspace route.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Capabilities {
    pub local_library: bool,
    pub local_management: bool,
    pub remote_media: bool,
    pub remote_management: bool,
    pub search_ready: bool,
}

impl Capabilities {
    pub const fn none() -> Self {
        Self {
            local_library: false,
            local_management: false,
            remote_media: false,
            remote_management: false,
            search_ready: false,
        }
    }

    pub const fn all() -> Self {
        Self {
            local_library: true,
            local_management: true,
            remote_media: true,
            remote_management: true,
            search_ready: true,
        }
    }

    /// Clamp these capabilities against an authoritative node/policy ceiling.
    pub const fn clamp(self, ceiling: Self) -> Self {
        Self {
            local_library: self.local_library && ceiling.local_library,
            local_management: self.local_management && ceiling.local_management,
            remote_media: self.remote_media && ceiling.remote_media,
            remote_management: self.remote_management && ceiling.remote_management,
            search_ready: self.search_ready && ceiling.search_ready,
        }
    }

    /// Encode these capabilities as a `CallScope` capability bitmask for R4 `Calls` revocation.
    pub const fn bitmask(self) -> u64 {
        trove_core::scoped_calls::capabilities_bitmask(
            self.local_library,
            self.local_management,
            self.remote_media,
            self.remote_management,
            self.search_ready,
        )
    }

    /// Bits present in `self` that were revoked in `next`.
    pub const fn revoked_bits(self, next: Self) -> u64 {
        self.bitmask() & !next.bitmask()
    }
}

/// Distinct local-vs-remote commit durability states (§06).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case", deny_unknown_fields)]
pub enum SyncCommitState {
    LocalSaved {
        #[serde(with = "crate::item_version_serde")]
        local_version: ItemVersion,
    },
    PendingSync {
        #[serde(with = "crate::item_version_serde")]
        local_version: ItemVersion,
    },
    RemoteConfirmed {
        #[serde(with = "crate::item_version_serde")]
        local_version: ItemVersion,
        confirmed_watermark: String,
    },
    Conflict {
        #[serde(with = "crate::item_version_serde")]
        local_version: ItemVersion,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            with = "crate::item_version_serde::option"
        )]
        remote_version: Option<ItemVersion>,
        reason: String,
    },
}

impl SyncCommitState {
    pub fn local_version(&self) -> &ItemVersion {
        match self {
            Self::LocalSaved { local_version }
            | Self::PendingSync { local_version }
            | Self::RemoteConfirmed { local_version, .. }
            | Self::Conflict { local_version, .. } => local_version,
        }
    }
}

/// Tracked commit entry stored by `ConnectionSession`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SyncCommitRecord {
    pub commit_id: String,
    pub state: SyncCommitState,
    pub updated_at_ms: u64,
}

/// In-flight command tracked across disconnects so it moves to reconciliation
/// rather than being silently dropped.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TrackedCommand {
    pub command_id: String,
    #[serde(with = "crate::u64_decimal_serde")]
    pub route_generation: u64,
    pub needs_reconcile: bool,
}

/// Snapshot emitted by `ConnectionSession`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConnectionSnapshot {
    pub node_id: String,
    pub workspace_id: String,
    #[serde(with = "crate::u64_decimal_serde")]
    pub route_generation: u64,
    pub phase: ConnectionPhase,
    pub capabilities: Capabilities,
    #[serde(default = "Capabilities::all")]
    pub capability_ceiling: Capabilities,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub remote_confirmed_watermark: Option<String>,
    pub sync_commits: BTreeMap<String, SyncCommitRecord>,
    pub reconciling_commands: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_error: Option<UiError>,
    pub closed: bool,
}

/// External intents driving `ConnectionSession`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ConnectionIntent {
    /// Start or restart connection verification for the current node/workspace.
    Connect,
    /// Explicitly switch target node/workspace, bumping `route_generation` and cancelling stale reads.
    SwitchWorkspace {
        node_id: String,
        workspace_id: String,
    },
    /// Register an active read task bound to the current `route_generation` so route invalidation cancels it.
    RegisterRead { read_key: String },
    /// Track an in-flight command so disconnects move it to reconciliation instead of dropping it.
    TrackInFlightCommand { command_id: String },
    /// Mark a tracked command settled and remove it from active reconciliation tracking.
    SettleCommand { command_id: String },
    /// Record a locally committed write. Always starts as `LocalSaved` or `PendingSync`,
    /// NEVER `RemoteConfirmed`.
    RecordLocalWrite {
        commit_id: String,
        #[serde(with = "crate::item_version_serde")]
        local_version: ItemVersion,
        remote_sync_configured: bool,
    },
    /// Mark a locally saved commit as queued for remote sync.
    MarkPendingSync { commit_id: String },
    /// Promote commits to `RemoteConfirmed` ONLY upon an explicit non-empty remote watermark.
    ConfirmRemoteWatermark {
        commit_ids: Vec<String>,
        watermark: String,
    },
    /// Record an explicit sync conflict for a tracked commit.
    RecordSyncConflict {
        commit_id: String,
        #[serde(default, with = "crate::item_version_serde::option")]
        remote_version: Option<ItemVersion>,
        reason: String,
    },
    /// Update granular capabilities without promoting unconfirmed commits.
    UpdateCapabilities { capabilities: Capabilities },
    /// Clamp active and future capabilities against an authoritative node ceiling (Sink 4).
    SetCapabilityCeiling { ceiling: Capabilities },
    /// Transport disconnect / offline transition. Bumps `route_generation`, cancels stale reads,
    /// and transitions in-flight commands to reconciliation.
    Disconnect { reason: String },
    /// Local daemon socket became unavailable; preserves offline/reconciliation state without opening a second Host.
    MarkDaemonUnavailable { reason: String },
    /// Route invalidated externally (e.g. peer re-pairing or transport reset).
    InvalidateRoute { reason: String },
    /// Authorization revoked. Immediately clears capabilities and sensitive route state.
    RevokeAuthorization { reason: String },
    /// Begin reconnect handshake (verify pairing, workspace, capabilities, then reconcile).
    BeginReconnect,
    /// Gracefully close the connection session, cancelling active reads.
    Close,
}

/// Asynchronous work emitted by `ConnectionSession`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ConnectionWork {
    VerifyRoute {
        node_id: String,
        workspace_id: String,
        #[serde(with = "crate::u64_decimal_serde")]
        route_generation: u64,
    },
    RunScopedRead {
        read_key: String,
        #[serde(with = "crate::u64_decimal_serde")]
        route_generation: u64,
    },
    ReconcileCommand {
        command_id: String,
        #[serde(with = "crate::u64_decimal_serde")]
        route_generation: u64,
    },
}

/// Asynchronous replies returned to `ConnectionSession`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ConnectionReply {
    RouteVerified {
        node_id: String,
        workspace_id: String,
        #[serde(with = "crate::u64_decimal_serde")]
        route_generation: u64,
        capabilities: Capabilities,
    },
    RouteFailed {
        #[serde(with = "crate::u64_decimal_serde")]
        route_generation: u64,
        phase: ConnectionPhase,
        error: UiError,
    },
    ScopedReadCompleted {
        read_key: String,
        #[serde(with = "crate::u64_decimal_serde")]
        route_generation: u64,
    },
    CommandReconciled {
        command_id: String,
        settled: bool,
    },
}

/// Business facts emitted for sibling sessions (workspace, views, actions, activity).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ConnectionFact {
    RouteInvalidated {
        #[serde(with = "crate::u64_decimal_serde")]
        route_generation: u64,
        cancelled_reads: usize,
        commands_queued_for_reconcile: Vec<String>,
    },
    AuthorizationRevoked {
        #[serde(with = "crate::u64_decimal_serde")]
        route_generation: u64,
    },
    ReadyForSessionRebuild {
        #[serde(with = "crate::u64_decimal_serde")]
        route_generation: u64,
        workspace_id: String,
    },
    LocalCommitRecorded {
        commit_id: String,
        #[serde(with = "crate::item_version_serde")]
        local_version: ItemVersion,
        remote_sync_configured: bool,
    },
    RemoteWatermarkConfirmed {
        commit_ids: Vec<String>,
        watermark: String,
    },
    RemoteWatermarkRejected {
        reason: String,
    },
    /// Emitted whenever effective (clamped) node capabilities change, including
    /// capability-mask diffs for R4 `Calls` scoped out-of-lock revocation.
    CapabilitiesChanged {
        #[serde(with = "crate::u64_decimal_serde")]
        route_generation: u64,
        capabilities: Capabilities,
        revoked_capability_mask: u64,
    },
}

/// Allowlisted diagnostic categories for `ConnectionSession`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ConnectionMetric {
    Connected,
    Disconnected,
    Reconnecting,
    Unauthorized,
    RemoteWatermarkConfirmed,
}

/// Portable `rust-state` feature owning connection lifecycle, route generation,
/// granular capabilities, and local-vs-remote commit confirmation watermarks.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConnectionSession {
    node_id: String,
    workspace_id: String,
    route_generation: u64,
    phase: ConnectionPhase,
    capabilities: Capabilities,
    capability_ceiling: Capabilities,
    remote_confirmed_watermark: Option<String>,
    sync_commits: BTreeMap<String, SyncCommitRecord>,
    in_flight_commands: BTreeMap<String, TrackedCommand>,
    route_scope: rust_state::Scope<u64>,
    verify_slot: Option<TaskId>,
    active_reads: BTreeMap<String, TaskId>,
    reconcile_tasks: BTreeMap<String, TaskId>,
    last_error: Option<UiError>,
    closed: bool,
}

impl ConnectionSession {
    pub fn new(node_id: impl Into<String>, workspace_id: impl Into<String>) -> Self {
        Self {
            node_id: node_id.into(),
            workspace_id: workspace_id.into(),
            route_generation: 1,
            phase: ConnectionPhase::Connecting,
            capabilities: Capabilities::none(),
            capability_ceiling: Capabilities::all(),
            remote_confirmed_watermark: None,
            sync_commits: BTreeMap::new(),
            in_flight_commands: BTreeMap::new(),
            route_scope: rust_state::Scope::default(),
            verify_slot: None,
            active_reads: BTreeMap::new(),
            reconcile_tasks: BTreeMap::new(),
            last_error: None,
            closed: false,
        }
    }

    pub fn route_generation(&self) -> u64 {
        self.route_generation
    }

    pub fn phase(&self) -> ConnectionPhase {
        self.phase
    }

    pub fn capabilities(&self) -> Capabilities {
        self.capabilities
    }

    pub fn capability_ceiling(&self) -> Capabilities {
        self.capability_ceiling
    }

    fn apply_clamped_capabilities(
        &mut self,
        requested: Capabilities,
        cx: &mut Context<ConnectionWork, ConnectionFact>,
    ) {
        let next = if self.phase == ConnectionPhase::Unauthorized {
            Capabilities::none()
        } else {
            requested.clamp(self.capability_ceiling)
        };
        let revoked_mask = self.capabilities.revoked_bits(next);
        if next != self.capabilities {
            self.capabilities = next;
            cx.fact(ConnectionFact::CapabilitiesChanged {
                route_generation: self.route_generation,
                capabilities: next,
                revoked_capability_mask: revoked_mask,
            });
        }
    }

    /// Return all tracked commits that have not yet received remote confirmation
    /// (`LocalSaved` or `PendingSync`).
    pub fn unconfirmed_commits(&self) -> BTreeMap<String, SyncCommitRecord> {
        self.sync_commits
            .iter()
            .filter(|(_, rec)| {
                matches!(
                    rec.state,
                    SyncCommitState::LocalSaved { .. } | SyncCommitState::PendingSync { .. }
                )
            })
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect()
    }

    fn invalidate_route_inner(
        &mut self,
        next_phase: ConnectionPhase,
        error: Option<UiError>,
        clear_auth_state: bool,
        cx: &mut Context<ConnectionWork, ConnectionFact>,
    ) {
        self.route_generation = self.route_generation.saturating_add(1);
        self.phase = next_phase;
        self.last_error = error;

        let cancelled_reads = self.active_reads.len();
        self.retire_route(cx);

        let mut moved = Vec::new();
        for cmd in self.in_flight_commands.values_mut() {
            cmd.needs_reconcile = true;
            moved.push(cmd.command_id.clone());
        }

        let prev_caps = self.capabilities;
        if clear_auth_state {
            self.capabilities = Capabilities::none();
            self.remote_confirmed_watermark = None;
            self.sync_commits.clear();
            cx.fact(ConnectionFact::AuthorizationRevoked {
                route_generation: self.route_generation,
            });
        } else {
            // Preserve local capabilities when only remote transport went offline.
            match next_phase {
                ConnectionPhase::Offline => {
                    self.capabilities.remote_media = false;
                    self.capabilities.remote_management = false;
                }
                ConnectionPhase::DaemonUnavailable => {
                    self.capabilities.local_library = false;
                    self.capabilities.local_management = false;
                    self.capabilities.search_ready = false;
                }
                _ => {}
            }
        }
        let revoked_mask = prev_caps.revoked_bits(self.capabilities);
        if self.capabilities != prev_caps {
            cx.fact(ConnectionFact::CapabilitiesChanged {
                route_generation: self.route_generation,
                capabilities: self.capabilities,
                revoked_capability_mask: revoked_mask,
            });
        }

        cx.fact(ConnectionFact::RouteInvalidated {
            route_generation: self.route_generation,
            cancelled_reads,
            commands_queued_for_reconcile: moved,
        });
    }

    fn retire_route(&mut self, cx: &mut Context<ConnectionWork, ConnectionFact>) {
        self.route_scope.transition(None, cx);
        self.verify_slot = None;
        self.active_reads.clear();
        self.reconcile_tasks.clear();
    }

    fn track(&mut self, id: TaskId, cx: &mut Context<ConnectionWork, ConnectionFact>) {
        self.route_scope.transition(Some(self.route_generation), cx);
        self.route_scope.track(id);
    }

    fn start_verify(&mut self, cx: &mut Context<ConnectionWork, ConnectionFact>) {
        let work = ConnectionWork::VerifyRoute {
            node_id: self.node_id.clone(),
            workspace_id: self.workspace_id.clone(),
            route_generation: self.route_generation,
        };
        if let Some(previous) = self.verify_slot {
            self.route_scope.retire(previous);
        }
        let id = cx.run_latest(&mut self.verify_slot, work);
        self.track(id, cx);
    }

    fn dispatch_reconciliations(&mut self, cx: &mut Context<ConnectionWork, ConnectionFact>) {
        let pending_ids: Vec<String> = self
            .in_flight_commands
            .values()
            .filter(|cmd| cmd.needs_reconcile)
            .map(|cmd| cmd.command_id.clone())
            .collect();
        for command_id in pending_ids {
            if self.reconcile_tasks.contains_key(&command_id) {
                continue;
            }
            let task = cx.run(ConnectionWork::ReconcileCommand {
                command_id: command_id.clone(),
                route_generation: self.route_generation,
            });
            self.track(task, cx);
            self.reconcile_tasks.insert(command_id, task);
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ConnectionExpected {
    Route(u64),
    Read(u64, String),
    Command(u64, String),
}
impl Feature for ConnectionSession {
    type ExpectedReply = ConnectionExpected;

    fn expected(work: &Self::Work) -> Self::ExpectedReply {
        use ConnectionExpected as E;
        use ConnectionWork as W;
        match work {
            W::VerifyRoute {
                route_generation, ..
            } => E::Route(*route_generation),
            W::RunScopedRead {
                route_generation,
                read_key,
            } => E::Read(*route_generation, read_key.clone()),
            W::ReconcileCommand {
                route_generation,
                command_id,
            } => E::Command(*route_generation, command_id.clone()),
        }
    }
    fn accepts(
        &self,
        id: rust_state::TaskId,
        expected: &Self::ExpectedReply,
        reply: &Self::Reply,
    ) -> bool {
        use ConnectionExpected as E;
        use ConnectionReply as R;
        match (expected, reply) {
            (
                E::Route(g),
                R::RouteVerified {
                    node_id,
                    workspace_id,
                    route_generation,
                    ..
                },
            ) => {
                self.verify_slot == Some(id)
                    && g == route_generation
                    && self.route_generation == *g
                    && *node_id == self.node_id
                    && *workspace_id == self.workspace_id
            }
            (
                E::Route(g),
                R::RouteFailed {
                    route_generation, ..
                },
            ) => {
                self.verify_slot == Some(id) && g == route_generation && self.route_generation == *g
            }
            (
                E::Read(g, k),
                R::ScopedReadCompleted {
                    read_key,
                    route_generation,
                },
            ) => {
                k == read_key
                    && g == route_generation
                    && self.route_generation == *g
                    && self.active_reads.get(k) == Some(&id)
            }
            (E::Command(g, cmd), R::CommandReconciled { command_id, .. }) => {
                cmd == command_id
                    && self.route_generation == *g
                    && self.reconcile_tasks.get(cmd) == Some(&id)
            }
            _ => false,
        }
    }

    const SCHEMA: &'static str = "trove.ui.connection/v3";

    type Intent = ConnectionIntent;
    type Reply = ConnectionReply;
    type Work = ConnectionWork;
    type Fact = ConnectionFact;
    type View = ConnectionSnapshot;
    type Metric = ConnectionMetric;

    fn view(&self) -> Self::View {
        let reconciling_commands = self
            .in_flight_commands
            .values()
            .filter(|c| c.needs_reconcile)
            .map(|c| c.command_id.clone())
            .collect();
        ConnectionSnapshot {
            node_id: self.node_id.clone(),
            workspace_id: self.workspace_id.clone(),
            route_generation: self.route_generation,
            phase: self.phase,
            capabilities: self.capabilities,
            capability_ceiling: self.capability_ceiling,
            remote_confirmed_watermark: self.remote_confirmed_watermark.clone(),
            sync_commits: self.sync_commits.clone(),
            reconciling_commands,
            last_error: self.last_error.clone(),
            closed: self.closed,
        }
    }

    fn metrics(
        &self,
        input: &Input<Self::Intent, Self::Reply>,
        step: &rust_state::Step<Self::Work, Self::Fact>,
    ) -> Vec<Self::Metric> {
        let mut out = Vec::new();
        match input {
            Input::Send(ConnectionIntent::BeginReconnect)
                if step.effects.iter().any(|effect| {
                    matches!(
                        effect,
                        rust_state::Effect::Run {
                            work: ConnectionWork::VerifyRoute { .. },
                            ..
                        }
                    )
                }) =>
            {
                out.push(ConnectionMetric::Reconnecting)
            }
            Input::Receive {
                reply:
                    ConnectionReply::RouteFailed {
                        phase: ConnectionPhase::Offline | ConnectionPhase::DaemonUnavailable,
                        ..
                    },
                ..
            } => out.push(ConnectionMetric::Disconnected),
            Input::Receive {
                reply:
                    ConnectionReply::RouteFailed {
                        phase: ConnectionPhase::Reconnecting,
                        ..
                    },
                ..
            } => out.push(ConnectionMetric::Reconnecting),
            _ => {}
        }
        for fact in &step.facts {
            match fact {
                // Switching workspaces also clears the previous grant.
                ConnectionFact::AuthorizationRevoked { .. }
                    if self.phase == ConnectionPhase::Unauthorized =>
                {
                    out.push(ConnectionMetric::Unauthorized);
                }
                ConnectionFact::AuthorizationRevoked { .. } => {}
                ConnectionFact::ReadyForSessionRebuild { .. } => {
                    out.push(ConnectionMetric::Connected);
                }
                ConnectionFact::RouteInvalidated { .. } => {
                    if self.phase == ConnectionPhase::Reconnecting {
                        out.push(ConnectionMetric::Reconnecting);
                    } else if matches!(
                        self.phase,
                        ConnectionPhase::Offline | ConnectionPhase::DaemonUnavailable
                    ) {
                        out.push(ConnectionMetric::Disconnected);
                    }
                }
                ConnectionFact::RemoteWatermarkConfirmed { .. } => {
                    out.push(ConnectionMetric::RemoteWatermarkConfirmed);
                }
                ConnectionFact::LocalCommitRecorded { .. }
                | ConnectionFact::RemoteWatermarkRejected { .. }
                | ConnectionFact::CapabilitiesChanged { .. } => {}
            }
        }
        out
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
                ConnectionIntent::Connect => {
                    self.phase = ConnectionPhase::Connecting;
                    self.last_error = None;
                    self.start_verify(cx);
                }
                ConnectionIntent::SwitchWorkspace {
                    node_id,
                    workspace_id,
                } => {
                    self.invalidate_route_inner(ConnectionPhase::Connecting, None, true, cx);
                    self.node_id = node_id.clone();
                    self.workspace_id = workspace_id.clone();
                    self.sync_commits.clear();
                    self.start_verify(cx);
                }
                ConnectionIntent::RegisterRead { read_key } => {
                    if self.phase == ConnectionPhase::Unauthorized {
                        return;
                    }
                    if let Some(prev) = self.active_reads.remove(read_key) {
                        self.route_scope.retire(prev);
                        cx.cancel(prev);
                    }
                    let task = cx.run(ConnectionWork::RunScopedRead {
                        read_key: read_key.clone(),
                        route_generation: self.route_generation,
                    });
                    self.track(task, cx);
                    self.active_reads.insert(read_key.clone(), task);
                }
                ConnectionIntent::TrackInFlightCommand { command_id } => {
                    self.in_flight_commands
                        .entry(command_id.clone())
                        .or_insert_with(|| TrackedCommand {
                            command_id: command_id.clone(),
                            route_generation: self.route_generation,
                            needs_reconcile: false,
                        });
                }
                ConnectionIntent::SettleCommand { command_id } => {
                    self.in_flight_commands.remove(command_id);
                    if let Some(task) = self.reconcile_tasks.remove(command_id) {
                        self.route_scope.retire(task);
                        cx.cancel(task);
                    }
                }
                ConnectionIntent::RecordLocalWrite {
                    commit_id,
                    local_version,
                    remote_sync_configured,
                } => {
                    // Reject empty commit_id, empty versions, or malformed zero-counter entries so
                    // commits without valid causal version evidence can never enter watermark tracking.
                    if commit_id.trim().is_empty()
                        || local_version.is_empty()
                        || local_version.iter().any(|pv| pv.counter == 0)
                    {
                        return;
                    }
                    // Strict rule: local write success NEVER implies `RemoteConfirmed`,
                    // even when `self.phase == ConnectionPhase::Connected`.
                    let state = if *remote_sync_configured {
                        SyncCommitState::PendingSync {
                            local_version: local_version.clone(),
                        }
                    } else {
                        SyncCommitState::LocalSaved {
                            local_version: local_version.clone(),
                        }
                    };
                    self.sync_commits.insert(
                        commit_id.clone(),
                        SyncCommitRecord {
                            commit_id: commit_id.clone(),
                            state,
                            updated_at_ms: cx.now_ms(),
                        },
                    );
                    cx.fact(ConnectionFact::LocalCommitRecorded {
                        commit_id: commit_id.clone(),
                        local_version: local_version.clone(),
                        remote_sync_configured: *remote_sync_configured,
                    });
                }
                ConnectionIntent::MarkPendingSync { commit_id } => {
                    if let Some(record) = self.sync_commits.get_mut(commit_id)
                        && let SyncCommitState::LocalSaved { local_version } = &record.state
                    {
                        record.state = SyncCommitState::PendingSync {
                            local_version: local_version.clone(),
                        };
                        record.updated_at_ms = cx.now_ms();
                    }
                }
                ConnectionIntent::ConfirmRemoteWatermark {
                    commit_ids,
                    watermark,
                } => {
                    // Require an explicit non-empty remote confirmation watermark and active auth.
                    let trimmed = watermark.trim();
                    if trimmed.is_empty() || self.phase == ConnectionPhase::Unauthorized {
                        cx.fact(ConnectionFact::RemoteWatermarkRejected {
                            reason: "explicit non-empty remote watermark required while authorized"
                                .into(),
                        });
                        return;
                    }

                    let now = cx.now_ms();
                    let mut confirmed = Vec::new();
                    for commit_id in commit_ids {
                        if let Some(record) = self.sync_commits.get_mut(commit_id) {
                            let local_version = match &record.state {
                                SyncCommitState::LocalSaved { local_version }
                                | SyncCommitState::PendingSync { local_version } => {
                                    Some(local_version.clone())
                                }
                                SyncCommitState::RemoteConfirmed { .. }
                                | SyncCommitState::Conflict { .. } => None,
                            };
                            if let Some(local_version) = local_version
                                && !local_version.is_empty()
                                && local_version.iter().all(|pv| pv.counter > 0)
                            {
                                record.state = SyncCommitState::RemoteConfirmed {
                                    local_version,
                                    confirmed_watermark: trimmed.to_owned(),
                                };
                                record.updated_at_ms = now;
                                confirmed.push(commit_id.clone());
                            }
                        }
                    }
                    if confirmed.is_empty() {
                        cx.fact(ConnectionFact::RemoteWatermarkRejected {
                            reason: "no matching unconfirmed local commit".into(),
                        });
                        return;
                    }
                    self.remote_confirmed_watermark = Some(trimmed.to_owned());
                    cx.fact(ConnectionFact::RemoteWatermarkConfirmed {
                        commit_ids: confirmed,
                        watermark: trimmed.to_owned(),
                    });
                }
                ConnectionIntent::RecordSyncConflict {
                    commit_id,
                    remote_version,
                    reason,
                } => {
                    if let Some(record) = self.sync_commits.get_mut(commit_id) {
                        let local_version = match &record.state {
                            SyncCommitState::LocalSaved { local_version }
                            | SyncCommitState::PendingSync { local_version }
                            | SyncCommitState::RemoteConfirmed { local_version, .. }
                            | SyncCommitState::Conflict { local_version, .. } => {
                                local_version.clone()
                            }
                        };
                        record.state = SyncCommitState::Conflict {
                            local_version,
                            remote_version: remote_version.clone(),
                            reason: reason.clone(),
                        };
                        record.updated_at_ms = cx.now_ms();
                    }
                }
                ConnectionIntent::UpdateCapabilities { capabilities } => {
                    self.apply_clamped_capabilities(*capabilities, cx);
                }
                ConnectionIntent::SetCapabilityCeiling { ceiling } => {
                    self.capability_ceiling = *ceiling;
                    self.apply_clamped_capabilities(self.capabilities, cx);
                }
                ConnectionIntent::Disconnect { reason } => {
                    self.invalidate_route_inner(
                        ConnectionPhase::Offline,
                        Some(UiError::unavailable(reason.clone())),
                        false,
                        cx,
                    );
                }
                ConnectionIntent::MarkDaemonUnavailable { reason } => {
                    self.invalidate_route_inner(
                        ConnectionPhase::DaemonUnavailable,
                        Some(UiError::unavailable(reason.clone())),
                        false,
                        cx,
                    );
                }
                ConnectionIntent::InvalidateRoute { reason } => {
                    self.invalidate_route_inner(
                        ConnectionPhase::Reconnecting,
                        Some(UiError::unavailable(reason.clone())),
                        false,
                        cx,
                    );
                }
                ConnectionIntent::RevokeAuthorization { reason } => {
                    self.invalidate_route_inner(
                        ConnectionPhase::Unauthorized,
                        Some(UiError::new(UiErrorCode::Unauthenticated, reason.clone())),
                        true,
                        cx,
                    );
                }
                ConnectionIntent::BeginReconnect => {
                    self.phase = ConnectionPhase::Reconnecting;
                    self.last_error = None;
                    self.start_verify(cx);
                }
                ConnectionIntent::Close => {
                    self.closed = true;
                    self.retire_route(cx);
                }
            },
            Input::Receive { id, reply } => {
                self.route_scope.retire(*id);
                match reply {
                    ConnectionReply::RouteVerified { capabilities, .. } => {
                        self.verify_slot = None;
                        self.phase = ConnectionPhase::Connected;
                        self.apply_clamped_capabilities(*capabilities, cx);
                        self.last_error = None;
                        // Connected network alone NEVER promotes LocalSaved/PendingSync to RemoteConfirmed!
                        self.dispatch_reconciliations(cx);
                        cx.fact(ConnectionFact::ReadyForSessionRebuild {
                            route_generation: self.route_generation,
                            workspace_id: self.workspace_id.clone(),
                        });
                    }
                    ConnectionReply::RouteFailed { phase, error, .. } => {
                        self.verify_slot = None;
                        if *phase == ConnectionPhase::Unauthorized {
                            self.invalidate_route_inner(
                                ConnectionPhase::Unauthorized,
                                Some(error.clone()),
                                true,
                                cx,
                            );
                        } else {
                            self.phase = *phase;
                            self.last_error = Some(error.clone());
                        }
                    }
                    ConnectionReply::ScopedReadCompleted { read_key, .. } => {
                        self.active_reads.remove(read_key);
                    }
                    ConnectionReply::CommandReconciled {
                        command_id,
                        settled,
                    } => {
                        self.reconcile_tasks.remove(command_id);
                        if *settled {
                            self.in_flight_commands.remove(command_id);
                        }
                    }
                }
            }
        }
    }
}
