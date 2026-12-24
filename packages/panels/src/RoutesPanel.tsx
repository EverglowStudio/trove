import { useMemo, useState } from "react";
import { CapabilityButton, EmptyState } from "@trove/components";
import {
  formatEpochMs,
  formatRouteChoice,
  routeChoiceToSelectValue,
  selectValueToRouteChoice,
} from "./format.ts";
import type {
  RouteChoiceValue,
  RouteOpsIntent,
  RouteOpsSnapshot,
  RoutePoolDisplay,
} from "./types.ts";
import { useSnapshotInput } from "./useSnapshotInput.ts";
import type { SnapshotInputProps } from "./useSnapshotInput.ts";

export interface RouteProviderDescriptor {
  readonly provider_id: string;
  readonly label: string;
}

export interface RoutesPanelBaseProps {
  readonly onIntent: (intent: RouteOpsIntent) => void;
  readonly providers?: readonly RouteProviderDescriptor[];
  readonly onToggleSubscriptionEnabled?: (subscriptionId: string, enabled: boolean) => void;
  readonly onTestNodeLatency?: (nodeId: string) => void;
  readonly canManageRoutes?: boolean;
  readonly manageDisabledReason?: string | null;
  readonly className?: string;
}

export type RoutesPanelProps = SnapshotInputProps<RouteOpsSnapshot> & RoutesPanelBaseProps;

export function RoutesPanel(props: RoutesPanelProps) {
  const {
    onIntent,
    providers = [],
    onToggleSubscriptionEnabled,
    onTestNodeLatency,
    canManageRoutes = true,
    manageDisabledReason = null,
    className,
  } = props;

  const snapshot = useSnapshotInput(props);
  const { catalog } = snapshot;

  // Write-only subscription feed form state (raw URL is cleared immediately on submit and NEVER echoed!).
  const [newSubId, setNewSubId] = useState("");
  const [newFeedUrl, setNewFeedUrl] = useState("");
  const [newFirstPort, setNewFirstPort] = useState(18000);
  const [selectedFetchRouteVal, setSelectedFetchRouteVal] = useState<string>("");

  // Pool editor state
  const [editingPoolId, setEditingPoolId] = useState("");
  const [editingPoolNodes, setEditingPoolNodes] = useState<readonly string[]>([]);
  const [editingPoolSelectedNode, setEditingPoolSelectedNode] = useState("");
  const [poolEditorOpen, setPoolEditorOpen] = useState(false);

  const effectiveDisabledReason =
    manageDisabledReason ?? "Route management is disabled in this host";

  const fetchRouteOptions = useMemo(() => {
    const opts: Array<{ readonly value: string; readonly label: string }> = [];
    if (catalog.direct_enabled) {
      opts.push({ value: "direct", label: "Direct" });
    }
    for (const node of catalog.nodes) {
      if (node.enabled) {
        opts.push({ value: `node:${node.id}`, label: `Node: ${node.name} (${node.id})` });
      }
    }
    return opts;
  }, [catalog.direct_enabled, catalog.nodes]);

  const overrideOptions = useMemo(() => {
    const opts: Array<{ readonly value: string; readonly label: string }> = [
      { value: "inherit", label: "Inherit (No override)" },
    ];
    if (catalog.direct_enabled) {
      opts.push({ value: "direct", label: "Direct" });
    }
    for (const node of catalog.nodes) {
      if (node.enabled) {
        opts.push({ value: `node:${node.id}`, label: `Node: ${node.name} (${node.id})` });
      }
    }
    for (const pool of catalog.pools) {
      opts.push({ value: `pool:${pool.id}`, label: `Pool: ${pool.id}` });
    }
    return opts;
  }, [catalog.direct_enabled, catalog.nodes, catalog.pools]);

  const resolvedFetchRouteValue = useMemo(() => {
    if (
      selectedFetchRouteVal &&
      fetchRouteOptions.some((opt) => opt.value === selectedFetchRouteVal)
    ) {
      return selectedFetchRouteVal;
    }
    return fetchRouteOptions[0]?.value ?? "";
  }, [fetchRouteOptions, selectedFetchRouteVal]);

  const effectiveProviders = useMemo(() => {
    const map = new Map<string, string>();
    for (const p of providers) {
      map.set(p.provider_id, p.label);
    }
    for (const entry of snapshot.source_overrides ?? []) {
      if (!map.has(entry.provider_id)) {
        map.set(entry.provider_id, entry.label ?? entry.provider_id);
      }
    }
    for (const providerId of Object.keys(snapshot.provider_overrides)) {
      if (!map.has(providerId)) {
        map.set(providerId, providerId);
      }
    }
    return Array.from(map.entries())
      .sort(([a], [b]) => a.localeCompare(b))
      .map(([provider_id, label]) => ({ provider_id, label }));
  }, [providers, snapshot.provider_overrides, snapshot.source_overrides]);

  const mergedFrozenRoutes = useMemo<ReadonlyArray<readonly [string, RouteChoiceValue]>>(() => {
    const merged = new Map<string, RouteChoiceValue>();
    for (const [k, v] of Object.entries(snapshot.frozen_run_routes ?? {})) {
      merged.set(k, v);
    }
    for (const [k, v] of Object.entries(snapshot.frozen_active_routes ?? {})) {
      merged.set(k, v);
    }
    return Array.from(merged.entries()).sort(([a], [b]) => a.localeCompare(b));
  }, [snapshot.frozen_active_routes, snapshot.frozen_run_routes]);

  const openPoolEditor = (pool?: RoutePoolDisplay) => {
    if (pool) {
      setEditingPoolId(pool.id);
      setEditingPoolNodes([...pool.node_ids]);
      setEditingPoolSelectedNode(pool.selected_node);
    } else {
      setEditingPoolId("");
      setEditingPoolNodes([]);
      setEditingPoolSelectedNode("");
    }
    setPoolEditorOpen(true);
  };

  const togglePoolMemberNode = (nodeId: string) => {
    setEditingPoolNodes((prev) => {
      const exists = prev.includes(nodeId);
      const next = exists ? prev.filter((id) => id !== nodeId) : [...prev, nodeId];
      if (!next.includes(editingPoolSelectedNode)) {
        setEditingPoolSelectedNode(next[0] ?? "");
      }
      return next;
    });
  };

  const handleSubscribeSubmit = () => {
    if (!canManageRoutes) return;
    const subId = newSubId.trim();
    const url = newFeedUrl.trim();
    if (!subId || !url || !resolvedFetchRouteValue) return;
    onIntent({
      kind: "subscribe_route_feed",
      subscription_id: subId,
      url,
      first_port: Math.max(1024, Math.trunc(newFirstPort) || 18000),
      fetch_route: selectValueToRouteChoice(resolvedFetchRouteValue),
    });
    // Immediately clear write-only secret URL so it is NEVER retained or echoed in DOM/state!
    setNewFeedUrl("");
    setNewSubId("");
  };

  return (
    <section
      className={className ? `trove-panel ${className}` : "trove-panel"}
      aria-label="Routes"
      data-testid="routes-panel"
    >
      <header className="trove-panel-toolbar">
        <div className="trove-toolbar-group">
          <h2 className="trove-panel-title">Routes</h2>
          <span className="trove-badge" data-tone="neutral" data-testid="routes-node-id">
            Execution node: {snapshot.node_id || "local"}
          </span>
          <span className="trove-badge" data-tone="neutral">
            Gen {catalog.generation}
          </span>
          <span className="trove-badge" data-tone={catalog.direct_enabled ? "success" : "warning"}>
            Direct: {catalog.direct_enabled ? "Enabled" : "Disabled"}
          </span>
          <span className="trove-disabled-reason">
            Leases: {catalog.active_leases} active · {catalog.queued_leases} queued
          </span>
        </div>

        <button
          type="button"
          className="trove-btn"
          disabled={snapshot.loading}
          data-testid="routes-refresh-button"
          onClick={() => onIntent({ kind: "load_routes" })}
        >
          {snapshot.loading ? "Refreshing…" : "Refresh routes"}
        </button>
      </header>

      {catalog.failure && (
        <div className="trove-banner" data-tone="error" role="alert" data-testid="routes-catalog-failure">
          <span>Route runtime failure: {catalog.failure}</span>
        </div>
      )}

      {catalog.candidate_pending && (
        <div className="trove-banner" data-tone="warning" role="status">
          <span>Route catalog update pending — active routes remain intact until swap completes.</span>
        </div>
      )}

      {snapshot.last_error && (
        <div className="trove-banner" data-tone="error" role="alert">
          <span>{snapshot.last_error.message}</span>
          {snapshot.last_error.error_id && (
            <span className="trove-error-id">{snapshot.last_error.error_id}</span>
          )}
        </div>
      )}

      {/* 1. Route Subscriptions (Write-only URL input — never echoes raw URLs!) */}
      <div className="trove-editor-section" data-testid="route-subscriptions-section">
        <h4>Route subscriptions</h4>
        <div className="trove-form-grid" data-testid="route-subscribe-form">
          <label className="trove-form-field">
            <span>Feed ID</span>
            <input
              type="text"
              className="trove-input"
              placeholder="e.g. primary-feed"
              value={newSubId}
              data-testid="route-feed-id-input"
              onChange={(e) => setNewSubId(e.target.value)}
            />
          </label>
          <label className="trove-form-field">
            <span>Subscription link (write-only, never stored in UI)</span>
            <input
              type="password"
              autoComplete="off"
              className="trove-input"
              placeholder="Paste subscription URL…"
              value={newFeedUrl}
              data-testid="route-feed-url-input"
              onChange={(e) => setNewFeedUrl(e.target.value)}
            />
          </label>
          <label className="trove-form-field">
            <span>First port</span>
            <input
              type="number"
              min={1024}
              max={65535}
              className="trove-input"
              value={newFirstPort}
              data-testid="route-feed-port-input"
              onChange={(e) => setNewFirstPort(Number(e.target.value))}
            />
          </label>
          <label className="trove-form-field">
            <span>Fetch route</span>
            <select
              className="trove-select"
              value={resolvedFetchRouteValue}
              data-testid="route-feed-fetch-route-select"
              onChange={(e) => setSelectedFetchRouteVal(e.target.value)}
            >
              {fetchRouteOptions.length === 0 ? (
                <option value="">No fetch route available</option>
              ) : (
                fetchRouteOptions.map((opt) => (
                  <option key={opt.value} value={opt.value}>
                    {opt.label}
                  </option>
                ))
              )}
            </select>
          </label>
        </div>

        <div className="trove-toolbar-group" style={{ justifyContent: "flex-end" }}>
          <CapabilityButton
            allowed={
              canManageRoutes &&
              newSubId.trim().length > 0 &&
              newFeedUrl.trim().length > 0 &&
              resolvedFetchRouteValue.length > 0
            }
            disabledReason={
              !canManageRoutes
                ? effectiveDisabledReason
                : resolvedFetchRouteValue.length === 0
                  ? "Enable Direct or a Route Node to fetch route feeds"
                  : "Enter a Feed ID and subscription link"
            }
            variant="primary"
            data-testid="route-subscribe-submit-button"
            onClick={handleSubscribeSubmit}
          >
            Subscribe feed
          </CapabilityButton>
        </div>

        {catalog.subscriptions.length === 0 ? (
          <div className="trove-disabled-reason">No route subscriptions configured on this node.</div>
        ) : (
          <div className="trove-stack">
            {catalog.subscriptions.map((sub) => {
              const isPending =
                sub.refresh_pending ||
                snapshot.refreshing_subscriptions.includes(sub.subscription_id);
              const subEnabled = sub.enabled ?? true;
              return (
                <div
                  key={sub.subscription_id}
                  className="trove-sub-row"
                  data-testid={`route-subscription-${sub.subscription_id}`}
                >
                  <div className="trove-toolbar-group" style={{ justifyContent: "space-between" }}>
                    <div>
                      <strong data-testid={`route-subscription-label-${sub.subscription_id}`}>
                        {sub.masked_label}
                      </strong>
                      <div className="trove-disabled-reason">
                        {sub.node_count} {sub.node_count === 1 ? "node" : "nodes"} · Refreshed:{" "}
                        {formatEpochMs(sub.last_refreshed_at_ms)}
                        {isPending ? " · Refresh pending (keeping last active config)" : ""}
                      </div>
                      {sub.last_error && (
                        <div className="trove-disabled-reason" style={{ color: "var(--trove-danger)" }}>
                          Error: {sub.last_error}
                        </div>
                      )}
                    </div>

                    <div className="trove-toolbar-group">
                      {(sub.enabled !== undefined || onToggleSubscriptionEnabled) && (
                        <CapabilityButton
                          allowed={canManageRoutes}
                          disabledReason={effectiveDisabledReason}
                          data-testid={`route-subscription-toggle-${sub.subscription_id}`}
                          onClick={() =>
                            onToggleSubscriptionEnabled?.(sub.subscription_id, !subEnabled)
                          }
                        >
                          {subEnabled ? "Disable" : "Enable"}
                        </CapabilityButton>
                      )}
                      <CapabilityButton
                        allowed={canManageRoutes && !isPending && resolvedFetchRouteValue.length > 0}
                        disabledReason={
                          !canManageRoutes
                            ? effectiveDisabledReason
                            : isPending
                              ? "Refresh already in progress"
                              : "Select an available fetch route first"
                        }
                        data-testid={`route-subscription-refresh-${sub.subscription_id}`}
                        onClick={() =>
                          onIntent({
                            kind: "refresh_route_feed",
                            subscription_id: sub.subscription_id,
                            fetch_route: selectValueToRouteChoice(resolvedFetchRouteValue),
                          })
                        }
                      >
                        {isPending ? "Refreshing…" : "Refresh"}
                      </CapabilityButton>
                    </div>
                  </div>
                </div>
              );
            })}
          </div>
        )}
      </div>

      {/* 2. Route Nodes */}
      <div className="trove-editor-section" data-testid="route-nodes-section">
        <h4>Route nodes ({catalog.nodes.length})</h4>
        {catalog.nodes.length === 0 ? (
          <EmptyState kind="empty" title="No route nodes" description="Subscribe to a route feed to populate nodes." />
        ) : (
          <div className="trove-stack">
            {catalog.nodes.map((node) => {
              const available = node.available ?? node.enabled;
              return (
                <div
                  key={node.id}
                  className="trove-sub-row"
                  data-testid={`route-node-${node.id}`}
                >
                  <div className="trove-toolbar-group" style={{ justifyContent: "space-between" }}>
                    <div>
                      <div className="trove-toolbar-group">
                        <strong>{node.name}</strong>
                        <span className="trove-disabled-reason">({node.id})</span>
                        <span
                          className="trove-badge"
                          data-tone={available && node.enabled ? "success" : "neutral"}
                          data-testid={`route-node-availability-${node.id}`}
                        >
                          {node.enabled ? (available ? "Available" : "Unavailable") : "Disabled"}
                        </span>
                      </div>
                      <div className="trove-disabled-reason" data-testid={`route-node-latency-${node.id}`}>
                        Feed: {node.subscription_id} · Latency:{" "}
                        {node.latency_ms != null ? `${Math.round(node.latency_ms)} ms` : "Unmeasured"}
                        {node.latency_ms != null
                          ? ` (via ${node.latency_measured_node_id ?? snapshot.node_id} @ ${formatEpochMs(node.latency_measured_at_ms)})`
                          : ""}
                      </div>
                    </div>

                    <div className="trove-toolbar-group">
                      {onTestNodeLatency && (
                        <button
                          type="button"
                          className="trove-btn trove-btn-quiet"
                          data-testid={`route-node-ping-${node.id}`}
                          onClick={() => onTestNodeLatency(node.id)}
                        >
                          Test latency
                        </button>
                      )}
                      <CapabilityButton
                        allowed={canManageRoutes}
                        disabledReason={effectiveDisabledReason}
                        data-testid={`route-node-toggle-${node.id}`}
                        onClick={() =>
                          onIntent({
                            kind: "enable_route_node",
                            node_id: node.id,
                            enabled: !node.enabled,
                          })
                        }
                      >
                        {node.enabled ? "Disable" : "Enable"}
                      </CapabilityButton>
                    </div>
                  </div>
                </div>
              );
            })}
          </div>
        )}
      </div>

      {/* 3. Route Pools (Member Selector & Failover Editor) */}
      <div className="trove-editor-section" data-testid="route-pools-section">
        <div className="trove-toolbar-group" style={{ justifyContent: "space-between" }}>
          <h4>Route pools ({catalog.pools.length})</h4>
          <CapabilityButton
            allowed={canManageRoutes}
            disabledReason={effectiveDisabledReason}
            data-testid="route-pool-new-button"
            onClick={() => openPoolEditor()}
          >
            New pool
          </CapabilityButton>
        </div>

        {catalog.pools.length === 0 ? (
          <div className="trove-disabled-reason">No route pools configured.</div>
        ) : (
          <div className="trove-stack">
            {catalog.pools.map((pool) => (
              <div
                key={pool.id}
                className="trove-sub-row"
                data-testid={`route-pool-${pool.id}`}
              >
                <div className="trove-toolbar-group" style={{ justifyContent: "space-between" }}>
                  <div>
                    <strong>{pool.id}</strong>
                    <div className="trove-disabled-reason">
                      Primary / Failover selected: {pool.selected_node || "auto"} · Members: [
                      {pool.node_ids.join(", ")}]
                    </div>
                  </div>
                  <CapabilityButton
                    allowed={canManageRoutes}
                    disabledReason={effectiveDisabledReason}
                    data-testid={`route-pool-edit-${pool.id}`}
                    onClick={() => openPoolEditor(pool)}
                  >
                    Edit pool
                  </CapabilityButton>
                </div>
              </div>
            ))}
          </div>
        )}

        {poolEditorOpen && (
          <div className="trove-banner" style={{ flexDirection: "column", alignItems: "stretch" }} data-testid="route-pool-editor">
            <strong>{editingPoolId ? `Edit pool ${editingPoolId}` : "Create route pool"}</strong>
            <div className="trove-form-grid">
              <label className="trove-form-field">
                <span>Pool ID</span>
                <input
                  type="text"
                  className="trove-input"
                  value={editingPoolId}
                  data-testid="route-pool-id-input"
                  onChange={(e) => setEditingPoolId(e.target.value)}
                />
              </label>

              <label className="trove-form-field">
                <span>Selected primary node</span>
                <select
                  className="trove-select"
                  value={editingPoolSelectedNode}
                  data-testid="route-pool-selected-node"
                  onChange={(e) => setEditingPoolSelectedNode(e.target.value)}
                >
                  <option value="">Auto failover</option>
                  {editingPoolNodes.map((nid) => (
                    <option key={nid} value={nid}>
                      {nid}
                    </option>
                  ))}
                </select>
              </label>
            </div>

            <div className="trove-chips" role="group" aria-label="Pool member nodes">
              {catalog.nodes.map((node) => {
                const checked = editingPoolNodes.includes(node.id);
                return (
                  <label key={node.id} className="trove-chip">
                    <input
                      type="checkbox"
                      checked={checked}
                      data-testid={`route-pool-member-${node.id}`}
                      onChange={() => togglePoolMemberNode(node.id)}
                    />
                    <span>{node.name}</span>
                  </label>
                );
              })}
            </div>

            <div className="trove-toolbar-group" style={{ justifyContent: "flex-end" }}>
              <button
                type="button"
                className="trove-btn trove-btn-quiet"
                onClick={() => setPoolEditorOpen(false)}
              >
                Cancel
              </button>
              <CapabilityButton
                allowed={
                  canManageRoutes &&
                  editingPoolId.trim().length > 0 &&
                  editingPoolNodes.length > 0
                }
                disabledReason={
                  !canManageRoutes
                    ? effectiveDisabledReason
                    : "Enter a Pool ID and select at least one member node"
                }
                variant="primary"
                data-testid="route-pool-save-button"
                onClick={() => {
                  onIntent({
                    kind: "put_route_pool",
                    pool: {
                      id: editingPoolId.trim(),
                      node_ids: editingPoolNodes,
                      selected_node: editingPoolSelectedNode || editingPoolNodes[0] || "",
                    },
                  });
                  setPoolEditorOpen(false);
                }}
              >
                Save pool
              </CapabilityButton>
            </div>
          </div>
        )}
      </div>

      {/* 4. Source Route Overrides (Canonical UUIDv7 command IDs!) */}
      <div className="trove-editor-section" data-testid="route-overrides-section">
        <h4>Source route overrides</h4>
        <div className="trove-disabled-reason">
          Precedence: Source Override → Subscription Config → Unconfigured (never silent Direct).
        </div>
        {effectiveProviders.length === 0 ? (
          <div className="trove-disabled-reason">No source providers available for route overrides.</div>
        ) : (
          <div className="trove-stack">
            {effectiveProviders.map(({ provider_id, label }) => {
              const currentOverride = snapshot.provider_overrides[provider_id] ?? { kind: "inherit" };
              const currentValue = routeChoiceToSelectValue(currentOverride);
              return (
                <div
                  key={provider_id}
                  className="trove-sub-row"
                  data-testid={`route-override-${provider_id}`}
                >
                  <div className="trove-toolbar-group" style={{ justifyContent: "space-between" }}>
                    <div>
                      <strong>{label}</strong>{" "}
                      <span className="trove-disabled-reason">({provider_id})</span>
                      <div className="trove-disabled-reason">
                        Active override: {formatRouteChoice(currentOverride)}
                      </div>
                    </div>

                    <div className="trove-toolbar-group">
                      <select
                        className="trove-select"
                        aria-label={`Route override for ${label}`}
                        disabled={!canManageRoutes}
                        value={currentValue}
                        data-testid={`route-override-select-${provider_id}`}
                        onChange={(e) => {
                          const choice = selectValueToRouteChoice(e.target.value);
                          if (choice.kind === "inherit") {
                            onIntent({
                              kind: "clear_provider_override",
                              provider_id,
                            });
                          } else {
                            onIntent({
                              kind: "set_provider_override",
                              provider_id,
                              route: choice,
                            });
                          }
                        }}
                      >
                        {overrideOptions.map((opt) => (
                          <option key={opt.value} value={opt.value}>
                            {opt.label}
                          </option>
                        ))}
                      </select>

                      {currentOverride.kind !== "inherit" && (
                        <CapabilityButton
                          allowed={canManageRoutes}
                          disabledReason={effectiveDisabledReason}
                          data-testid={`route-override-clear-${provider_id}`}
                          onClick={() =>
                            onIntent({
                              kind: "clear_provider_override",
                              provider_id,
                            })
                          }
                        >
                          Clear
                        </CapabilityButton>
                      )}
                    </div>
                  </div>
                </div>
              );
            })}
          </div>
        )}
      </div>

      {/* 5. Frozen Active Run Routes Indicator */}
      <div className="trove-editor-section" data-testid="route-frozen-active-runs">
        <h4>Frozen active run routes ({mergedFrozenRoutes.length})</h4>
        {mergedFrozenRoutes.length === 0 ? (
          <div className="trove-disabled-reason">
            No in-flight runs with frozen routes. Active runs retain their launch route even if
            overrides change.
          </div>
        ) : (
          <div className="trove-chips">
            {mergedFrozenRoutes.map(([runId, route]) => (
              <span
                key={runId}
                className="trove-chip"
                data-testid={`route-frozen-run-${runId}`}
              >
                <code>{runId}</code>
                <span>→ {formatRouteChoice(route)}</span>
              </span>
            ))}
          </div>
        )}
      </div>
    </section>
  );
}
