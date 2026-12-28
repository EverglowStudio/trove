import { useCallback, useEffect, useMemo, useState } from "react";
import { CapabilityButton, EmptyState } from "@trove/components";
import {
  formatEpochMs,
  formatRouteChoice,
  generateUuidV7,
  normalizeRouteChoice,
  routeChoiceToSelectValue,
  selectValueToRouteChoice,
  selectValueToSubscriptionRoute,
} from "./format.ts";
import type {
  PaidSyncPreviewState,
  ProviderGroupState,
  RouteChoiceValue,
  RouteOpsSnapshot,
  SubscriptionConfig,
  SubscriptionDraft,
  SubscriptionOpsIntent,
  SubscriptionOpsSnapshot,
  SubscriptionRowState,
  U64String,
} from "./types.ts";
import { useSnapshotInput } from "./useSnapshotInput.ts";
import type { SnapshotInputProps } from "./useSnapshotInput.ts";

export interface SubscriptionsPanelBaseProps {
  readonly onIntent: (intent: SubscriptionOpsIntent) => void;
  readonly routes?: RouteOpsSnapshot | null;
  readonly onOpenJobActivity?: (runCommandId: string, subscription: SubscriptionRowState) => void;
  readonly onViewBatch?: (runCommandId: string, subscription: SubscriptionRowState) => void;
  readonly onCancelActiveJob?: (runCommandId: string, subscription: SubscriptionRowState) => void;
  readonly onDeleteSubscription?: (subscription: SubscriptionRowState) => void;
  readonly canManageSubscriptions?: boolean;
  readonly manageDisabledReason?: string | null;
  readonly canControlJobs?: boolean;
  readonly controlDisabledReason?: string | null;
  readonly createCommandId?: () => string;
  readonly className?: string;
}

export type SubscriptionsPanelProps = SnapshotInputProps<SubscriptionOpsSnapshot> &
  SubscriptionsPanelBaseProps;

interface DrawerDraftState {
  readonly mode: "create" | "edit";
  readonly providerId: string;
  readonly subscriptionId: string | null;
  readonly baseRevision: U64String | null;
  readonly dirty: boolean;
  readonly reloading: boolean;
  readonly kind: "public_identity" | "collection";
  readonly title: string;
  readonly externalNamespace: string;
  readonly externalValue: string;
  readonly enabled: boolean;
  readonly intervalSecs: number;
  readonly executionNodeId: string;
  readonly accountRef: string;
  readonly routeChoiceValue: string;
}

interface PaidSyncLauncherState {
  readonly providerId: string;
  readonly accountId: string;
  readonly routeValue: string;
}

function readConfigEnabled(draft: SubscriptionDraft): boolean {
  const cfg = draft.config as Partial<SubscriptionConfig>;
  return cfg.enabled !== false;
}

function readConfigInterval(draft: SubscriptionDraft): number {
  const cfg = draft.config as Partial<SubscriptionConfig>;
  return typeof cfg.interval_secs === "number" && cfg.interval_secs > 0 ? cfg.interval_secs : 3600;
}

function readConfigNodeId(draft: SubscriptionDraft, fallbackNodeId: string): string {
  const cfg = draft.config as Partial<SubscriptionConfig>;
  return typeof cfg.execution_node_id === "string" && cfg.execution_node_id.length > 0
    ? cfg.execution_node_id
    : fallbackNodeId;
}

function readConfigAccountRef(draft: SubscriptionDraft): string {
  const cfg = draft.config as Partial<SubscriptionConfig>;
  return typeof cfg.account_ref === "string" ? cfg.account_ref : "";
}

function readConfigRoute(draft: SubscriptionDraft): RouteChoiceValue {
  const cfg = draft.config as Partial<SubscriptionConfig>;
  return normalizeRouteChoice(cfg.route_policy);
}

function resolvePendingWithdrawRequestId(row: SubscriptionRowState): string | null {
  const runNow = row.run_now;
  if (!runNow) return null;
  if (runNow.status === "pending") {
    return runNow.request_id;
  }
  if (runNow.status === "deferred") {
    if (runNow.pending_request_id && runNow.pending_request_id.trim().length > 0) {
      return runNow.pending_request_id;
    }
    if (runNow.pending_wakeup) {
      return runNow.request_id;
    }
  }
  return null;
}

function buildExplicitRouteOptions(
  routes: RouteOpsSnapshot | null | undefined,
  includeInherit: boolean,
): ReadonlyArray<{ readonly value: string; readonly label: string }> {
  const options: Array<{ readonly value: string; readonly label: string }> = [];
  if (includeInherit) {
    options.push({ value: "inherit", label: "Inherit (Provider override / Unconfigured)" });
  }
  if (routes?.catalog.direct_enabled) {
    options.push({ value: "direct", label: "Direct" });
  }
  for (const node of routes?.catalog.nodes ?? []) {
    if (node.enabled) {
      options.push({ value: `node:${node.id}`, label: `Node: ${node.name} (${node.id})` });
    }
  }
  for (const pool of routes?.catalog.pools ?? []) {
    options.push({ value: `pool:${pool.id}`, label: `Pool: ${pool.id}` });
  }
  return options;
}

function buildSubscriptionDraftFromDrawer(
  drawer: DrawerDraftState,
  existingConfig?: SubscriptionConfig | Readonly<Record<string, unknown>>,
): { readonly draft: SubscriptionDraft; readonly config: SubscriptionConfig } {
  const existing = (existingConfig ?? {}) as Partial<SubscriptionConfig>;
  const routePolicy = selectValueToSubscriptionRoute(drawer.routeChoiceValue);
  const config: SubscriptionConfig = {
    enabled: drawer.enabled,
    interval_secs: Math.max(60, Math.trunc(drawer.intervalSecs) || 3600),
    ...(existing.filters !== undefined ? { filters: existing.filters } : {}),
    ...(routePolicy !== "inherit" ? { route_policy: routePolicy } : {}),
    execution_node_id: drawer.executionNodeId.trim() || "local",
    parent_item_id: existing.parent_item_id ?? null,
    account_ref: drawer.accountRef.trim().length > 0 ? drawer.accountRef.trim() : null,
    ...(existing.initial_window !== undefined ? { initial_window: existing.initial_window } : {}),
  };
  const draft: SubscriptionDraft = {
    kind: drawer.kind,
    title: drawer.title.trim(),
    external_id: {
      namespace: drawer.externalNamespace.trim() || drawer.providerId,
      value: drawer.externalValue.trim(),
    },
    source_provider: drawer.providerId,
    config,
  };
  return { draft, config };
}

function canPauseMissingInPreview(preview: PaidSyncPreviewState): boolean {
  if (preview.is_expired) return false;
  if (!preview.complete) return false;
  if ((preview.indeterminate_count ?? 0) > 0) return false;
  if (preview.can_apply_pause_missing === false) return false;
  return true;
}

export function SubscriptionsPanel(props: SubscriptionsPanelProps) {
  const {
    onIntent,
    routes = null,
    onOpenJobActivity,
    onViewBatch,
    onCancelActiveJob,
    onDeleteSubscription,
    canManageSubscriptions = true,
    manageDisabledReason = null,
    canControlJobs = true,
    controlDisabledReason = null,
    createCommandId = generateUuidV7,
    className,
  } = props;

  const snapshot = useSnapshotInput(props);
  const [collapsedGroups, setCollapsedGroups] = useState<Readonly<Record<string, boolean>>>({});
  const [drawer, setDrawer] = useState<DrawerDraftState | null>(null);
  const [paidSyncLauncher, setPaidSyncLauncher] = useState<PaidSyncLauncherState | null>(null);
  const [pauseMissing, setPauseMissing] = useState(false);

  const activePreview = snapshot.paid_sync_preview ?? null;

  useEffect(() => {
    if (!activePreview) {
      setPauseMissing(false);
    } else if (!canPauseMissingInPreview(activePreview)) {
      setPauseMissing(false);
    }
  }, [activePreview]);

  const groupsById = useMemo(() => {
    const map = new Map<string, ProviderGroupState>();
    for (const group of snapshot.groups) {
      map.set(group.provider_id, group);
    }
    return map;
  }, [snapshot.groups]);

  const rowsById = useMemo(() => {
    const map = new Map<string, { readonly group: ProviderGroupState; readonly row: SubscriptionRowState }>();
    for (const group of snapshot.groups) {
      for (const row of group.entries) {
        map.set(row.subscription_id, { group, row });
      }
    }
    return map;
  }, [snapshot.groups]);

  const toggleGroupCollapsed = useCallback((providerId: string) => {
    setCollapsedGroups((prev) => ({
      ...prev,
      [providerId]: !prev[providerId],
    }));
  }, []);

  const openCreateDrawer = useCallback(
    (group: ProviderGroupState) => {
      const firstAccount = group.accounts.find((a) => a.enabled)?.account_id ?? "";
      setDrawer({
        mode: "create",
        providerId: group.provider_id,
        subscriptionId: null,
        baseRevision: null,
        dirty: false,
        reloading: false,
        kind: "public_identity",
        title: "",
        externalNamespace: group.provider_id,
        externalValue: "",
        enabled: true,
        intervalSecs: 3600,
        executionNodeId: snapshot.node_id || "local",
        accountRef: firstAccount,
        routeChoiceValue: "inherit",
      });
    },
    [snapshot.node_id],
  );

  const openEditDrawer = useCallback(
    (group: ProviderGroupState, row: SubscriptionRowState) => {
      setDrawer({
        mode: "edit",
        providerId: group.provider_id,
        subscriptionId: row.subscription_id,
        baseRevision: row.draft_base_revision ?? row.revision,
        dirty: Boolean(row.draft_dirty),
        reloading: false,
        kind: row.draft.kind,
        title: row.draft.title,
        externalNamespace: row.draft.external_id.namespace,
        externalValue: row.draft.external_id.value,
        enabled: readConfigEnabled(row.draft),
        intervalSecs: readConfigInterval(row.draft),
        executionNodeId: readConfigNodeId(row.draft, snapshot.node_id || "local"),
        accountRef: readConfigAccountRef(row.draft),
        routeChoiceValue: routeChoiceToSelectValue(readConfigRoute(row.draft)),
      });
    },
    [snapshot.node_id],
  );

  const updateDrawerField = useCallback(
    (patch: Partial<DrawerDraftState>) => {
      setDrawer((prev) => {
        if (!prev || prev.reloading) return prev;
        const next: DrawerDraftState = { ...prev, ...patch, dirty: true };
        if (next.mode === "edit" && next.subscriptionId) {
          const existing = rowsById.get(next.subscriptionId)?.row;
          const { draft } = buildSubscriptionDraftFromDrawer(next, existing?.draft.config);
          onIntent({
            kind: "edit_subscription_draft",
            subscription_id: next.subscriptionId,
            draft,
          });
        }
        return next;
      });
    },
    [onIntent, rowsById],
  );

  const openPaidSyncModal = useCallback((group: ProviderGroupState) => {
    const firstAccount = group.accounts.find((a) => a.enabled)?.account_id ?? group.accounts[0]?.account_id ?? "";
    const override = group.provider_route_override;
    // Never fall back to Direct when route is empty/unconfigured!
    const initialRoute =
      override && override.kind !== "inherit" ? routeChoiceToSelectValue(override) : "";
    setPaidSyncLauncher({
      providerId: group.provider_id,
      accountId: firstAccount,
      routeValue: initialRoute,
    });
  }, []);

  const routeOptionsWithInherit = useMemo(
    () => buildExplicitRouteOptions(routes, true),
    [routes],
  );
  const explicitPaidSyncRouteOptions = useMemo(
    () => buildExplicitRouteOptions(routes, false),
    [routes],
  );

  const editingLiveRow =
    drawer?.mode === "edit" && drawer.subscriptionId
      ? rowsById.get(drawer.subscriptionId)?.row ?? null
      : null;

  const editingGroup = drawer ? groupsById.get(drawer.providerId) ?? null : null;

  // Hydrate drawer strictly from the fresh clean server row once `discard_subscription_draft` settles.
  useEffect(() => {
    if (
      drawer?.mode === "edit" &&
      drawer.reloading &&
      editingLiveRow &&
      !editingLiveRow.draft_dirty &&
      !editingLiveRow.draft_conflict
    ) {
      setDrawer({
        mode: "edit",
        providerId: drawer.providerId,
        subscriptionId: editingLiveRow.subscription_id,
        baseRevision: editingLiveRow.revision,
        dirty: false,
        reloading: false,
        kind: editingLiveRow.draft.kind,
        title: editingLiveRow.draft.title,
        externalNamespace: editingLiveRow.draft.external_id.namespace,
        externalValue: editingLiveRow.draft.external_id.value,
        enabled: readConfigEnabled(editingLiveRow.draft),
        intervalSecs: readConfigInterval(editingLiveRow.draft),
        executionNodeId: readConfigNodeId(editingLiveRow.draft, snapshot.node_id || "local"),
        accountRef: readConfigAccountRef(editingLiveRow.draft),
        routeChoiceValue: routeChoiceToSelectValue(readConfigRoute(editingLiveRow.draft)),
      });
    }
  }, [drawer?.mode, drawer?.providerId, drawer?.reloading, editingLiveRow, snapshot.node_id]);

  const hasDrawerConflict = Boolean(
    drawer?.mode === "edit" &&
      !drawer.reloading &&
      editingLiveRow &&
      (editingLiveRow.draft_conflict ||
        (drawer.dirty &&
          drawer.baseRevision !== null &&
          (editingLiveRow.server_revision ?? editingLiveRow.revision) !== drawer.baseRevision)),
  );

  const inFlightPaidSync = (snapshot.in_flight_paid_sync_applies?.length ?? 0) > 0;
  const effectiveManageReason =
    manageDisabledReason ?? "Subscription management is disabled in this host";
  const effectiveControlReason =
    controlDisabledReason ?? "Job controls are disabled in this host";

  return (
    <section
      className={className ? `trove-panel ${className}` : "trove-panel"}
      aria-label="Subscriptions"
      data-testid="subscriptions-panel"
    >
      <header className="trove-panel-toolbar">
        <div className="trove-toolbar-group">
          <h2 className="trove-panel-title">Subscriptions</h2>
          <span className="trove-badge" data-tone="neutral">
            Node: {snapshot.node_id || "local"}
          </span>
          <span className="trove-badge" data-tone="accent">
            {snapshot.groups.length} {snapshot.groups.length === 1 ? "provider" : "providers"}
          </span>
        </div>
        <div className="trove-toolbar-group">
          <button
            type="button"
            className="trove-btn"
            disabled={snapshot.loading_groups}
            data-testid="subscriptions-refresh-button"
            onClick={() => onIntent({ kind: "load_provider_groups" })}
          >
            {snapshot.loading_groups ? "Loading…" : "Refresh"}
          </button>
          <button
            type="button"
            className="trove-btn trove-btn-quiet"
            data-testid="subscriptions-reconcile-button"
            onClick={() => onIntent({ kind: "reconcile_run_now" })}
          >
            Reconcile runs
          </button>
        </div>
      </header>

      {snapshot.last_error && (
        <div className="trove-banner" data-tone="error" role="alert" data-testid="subscriptions-error-banner">
          <span>{snapshot.last_error.message}</span>
          {snapshot.last_error.error_id && (
            <span className="trove-error-id">{snapshot.last_error.error_id}</span>
          )}
        </div>
      )}

      {snapshot.last_paid_sync_receipt && !activePreview && (
        <div
          className="trove-banner"
          data-tone="accent"
          role="status"
          data-testid="paid-sync-receipt-banner"
        >
          <span>
            Last Paid Sync receipt ({snapshot.last_paid_sync_receipt.command_id}): created{" "}
            {snapshot.last_paid_sync_receipt.created_count}, reused{" "}
            {snapshot.last_paid_sync_receipt.reused_count}, paused{" "}
            {snapshot.last_paid_sync_receipt.paused_count}, conflicts{" "}
            {snapshot.last_paid_sync_receipt.conflict_count}
          </span>
        </div>
      )}

      {/* Capabilities-driven Add/Edit Drawer */}
      {drawer && editingGroup && (
        <aside
          className="trove-editor-section trove-drawer"
          aria-label={drawer.mode === "create" ? "Add subscription" : "Edit subscription"}
          data-testid="subscription-editor-drawer"
          data-dirty={drawer.dirty ? "true" : "false"}
        >
          <header className="trove-toolbar-group" style={{ justifyContent: "space-between" }}>
            <div className="trove-toolbar-group">
              <strong>
                {drawer.mode === "create"
                  ? `Add subscription · ${editingGroup.label}`
                  : `Edit subscription · ${drawer.title || drawer.subscriptionId}`}
              </strong>
              {drawer.dirty && (
                <span className="trove-badge" data-tone="warning" data-testid="subscription-draft-dirty-badge">
                  Unsaved draft
                </span>
              )}
            </div>
            <button
              type="button"
              className="trove-btn trove-btn-quiet"
              aria-label="Close subscription editor"
              data-testid="subscription-drawer-close"
              onClick={() => {
                if (drawer.mode === "edit" && drawer.subscriptionId && drawer.dirty) {
                  onIntent({
                    kind: "discard_subscription_draft",
                    subscription_id: drawer.subscriptionId,
                  });
                }
                setDrawer(null);
              }}
            >
              ×
            </button>
          </header>

          {hasDrawerConflict && editingLiveRow && (
            <div
              className="trove-banner"
              data-tone="warning"
              role="alert"
              data-testid="subscription-draft-conflict-banner"
            >
              <span>
                Concurrent update detected (your draft base rev {drawer.baseRevision}, server rev{" "}
                {editingLiveRow.server_revision ?? editingLiveRow.revision}). Your unsaved edits
                have been preserved.
              </span>
              <button
                type="button"
                className="trove-btn"
                data-testid="subscription-draft-reload-button"
                onClick={() => {
                  // Mark pending reload FIRST so we hydrate strictly from the fresh clean server snapshot
                  // emitted after `discard_subscription_draft` (never from stale pre-reload `editingLiveRow`).
                  setDrawer((prev) =>
                    prev ? { ...prev, dirty: false, reloading: true } : null,
                  );
                  onIntent({
                    kind: "discard_subscription_draft",
                    subscription_id: editingLiveRow.subscription_id,
                  });
                }}
              >
                Reload server draft
              </button>
            </div>
          )}

          <div className="trove-form-grid">
            <label className="trove-form-field">
              <span>Title</span>
              <input
                type="text"
                className="trove-input"
                value={drawer.title}
                data-testid="sub-drawer-title"
                onChange={(e) => updateDrawerField({ title: e.target.value })}
              />
            </label>

            <label className="trove-form-field">
              <span>Kind</span>
              <select
                className="trove-select"
                value={drawer.kind}
                disabled={drawer.mode === "edit"}
                data-testid="sub-drawer-kind"
                onChange={(e) =>
                  updateDrawerField({
                    kind: e.target.value as "public_identity" | "collection",
                  })
                }
              >
                <option value="public_identity">Public Identity</option>
                <option value="collection">Collection</option>
              </select>
            </label>

            <label className="trove-form-field">
              <span>Target ID</span>
              <input
                type="text"
                className="trove-input"
                value={drawer.externalValue}
                disabled={drawer.mode === "edit"}
                data-testid="sub-drawer-external-id"
                onChange={(e) => updateDrawerField({ externalValue: e.target.value })}
              />
            </label>

            <label className="trove-form-field">
              <span>Interval (seconds)</span>
              <input
                type="number"
                min={60}
                className="trove-input"
                value={drawer.intervalSecs}
                data-testid="sub-drawer-interval"
                onChange={(e) => updateDrawerField({ intervalSecs: Number(e.target.value) })}
              />
            </label>

            <label className="trove-form-field">
              <span>Account ({editingGroup.label} only)</span>
              <select
                className="trove-select"
                value={drawer.accountRef}
                data-testid="sub-drawer-account"
                onChange={(e) => updateDrawerField({ accountRef: e.target.value })}
              >
                <option value="">None (public / default)</option>
                {editingGroup.accounts.map((acct) => (
                  <option key={acct.account_id} value={acct.account_id} disabled={!acct.enabled}>
                    {acct.label}
                    {!acct.enabled ? " (disabled)" : !acct.credential_ready ? " (needs auth)" : ""}
                  </option>
                ))}
              </select>
            </label>

            <label className="trove-form-field">
              <span>Route policy</span>
              <select
                className="trove-select"
                value={drawer.routeChoiceValue}
                data-testid="sub-drawer-route"
                onChange={(e) => updateDrawerField({ routeChoiceValue: e.target.value })}
              >
                {routeOptionsWithInherit.map((opt) => (
                  <option key={opt.value} value={opt.value}>
                    {opt.label}
                  </option>
                ))}
              </select>
            </label>

            <label className="trove-toolbar-group">
              <input
                type="checkbox"
                checked={drawer.enabled}
                data-testid="sub-drawer-enabled"
                onChange={(e) => updateDrawerField({ enabled: e.target.checked })}
              />
              <span>Schedule enabled</span>
            </label>
          </div>

          <div className="trove-toolbar-group" style={{ justifyContent: "flex-end" }}>
            <button
              type="button"
              className="trove-btn trove-btn-quiet"
              onClick={() => {
                if (drawer.mode === "edit" && drawer.subscriptionId && drawer.dirty) {
                  onIntent({
                    kind: "discard_subscription_draft",
                    subscription_id: drawer.subscriptionId,
                  });
                }
                setDrawer(null);
              }}
            >
              Cancel
            </button>
            <CapabilityButton
              allowed={
                !drawer.reloading &&
                canManageSubscriptions &&
                editingGroup.plugin_available &&
                editingGroup.authorized &&
                drawer.title.trim().length > 0 &&
                drawer.externalValue.trim().length > 0
              }
              disabledReason={
                drawer.reloading
                  ? "Reloading latest server draft…"
                  : !canManageSubscriptions
                    ? effectiveManageReason
                    : !editingGroup.plugin_available
                      ? (editingGroup.unavailable_reason ?? "Provider plugin is unavailable")
                      : !editingGroup.authorized
                        ? "Provider is not authorized"
                        : "Title and Target ID are required"
              }
              variant="primary"
              data-testid="sub-drawer-save"
              onClick={() => {
                if (drawer.reloading) return;
                const { draft, config } = buildSubscriptionDraftFromDrawer(
                  drawer,
                  editingLiveRow?.draft.config,
                );
                if (drawer.mode === "create") {
                  onIntent({
                    kind: "create_subscription",
                    command_id: createCommandId(),
                    provider_id: drawer.providerId,
                    draft,
                  });
                } else if (drawer.subscriptionId) {
                  onIntent({
                    kind: "update_subscription",
                    command_id: createCommandId(),
                    provider_id: drawer.providerId,
                    subscription_id: drawer.subscriptionId,
                    expected_revision: drawer.baseRevision ?? editingLiveRow?.revision ?? "0",
                    config,
                  });
                }
                setDrawer(null);
              }}
            >
              {drawer.reloading
                ? "Reloading…"
                : drawer.mode === "create"
                  ? "Create subscription"
                  : "Save changes"}
            </CapabilityButton>
          </div>
        </aside>
      )}

      {/* Paid Sync Preview -> Confirm -> Apply Modal */}
      {(paidSyncLauncher || activePreview) && (() => {
        const providerId = activePreview?.provider ?? paidSyncLauncher?.providerId ?? "";
        const group = groupsById.get(providerId) ?? null;
        const selectedRouteVal = paidSyncLauncher?.routeValue ?? "";
        const hasExplicitRoute =
          selectedRouteVal.length > 0 && selectedRouteVal !== "inherit";
        const previewCanPauseMissing = activePreview
          ? canPauseMissingInPreview(activePreview)
          : false;

        return (
          <div
            className="trove-diff-dialog"
            role="dialog"
            aria-label="Paid subscription sync"
            data-testid="paid-sync-modal"
          >
            <header className="trove-toolbar-group" style={{ justifyContent: "space-between" }}>
              <strong>Paid Subscription Sync · {group?.label ?? providerId}</strong>
              <button
                type="button"
                className="trove-btn trove-btn-quiet"
                aria-label="Close paid sync modal"
                data-testid="paid-sync-close"
                onClick={() => {
                  if (activePreview) {
                    onIntent({ kind: "cancel_paid_sync_preview" });
                  }
                  setPaidSyncLauncher(null);
                }}
              >
                ×
              </button>
            </header>

            {!activePreview && paidSyncLauncher && group && (
              <>
                <div className="trove-form-grid">
                  <label className="trove-form-field">
                    <span>Account</span>
                    <select
                      className="trove-select"
                      value={paidSyncLauncher.accountId}
                      data-testid="paid-sync-account-select"
                      onChange={(e) =>
                        setPaidSyncLauncher((prev) =>
                          prev ? { ...prev, accountId: e.target.value } : null,
                        )
                      }
                    >
                      {group.accounts.map((acct) => (
                        <option key={acct.account_id} value={acct.account_id} disabled={!acct.enabled}>
                          {acct.label}
                        </option>
                      ))}
                    </select>
                  </label>

                  <label className="trove-form-field">
                    <span>Explicit route (required — no silent Direct fallback)</span>
                    <select
                      className="trove-select"
                      value={paidSyncLauncher.routeValue}
                      data-testid="paid-sync-route-select"
                      onChange={(e) =>
                        setPaidSyncLauncher((prev) =>
                          prev ? { ...prev, routeValue: e.target.value } : null,
                        )
                      }
                    >
                      <option value="">Select an explicit route…</option>
                      {explicitPaidSyncRouteOptions.map((opt) => (
                        <option key={opt.value} value={opt.value}>
                          {opt.label}
                        </option>
                      ))}
                    </select>
                  </label>
                </div>

                {!hasExplicitRoute && (
                  <div
                    className="trove-banner"
                    data-tone="warning"
                    role="status"
                    data-testid="paid-sync-route-required-banner"
                  >
                    <span>
                      Select an explicit route node, pool, or enabled Direct route before
                      previewing Paid Sync. Empty routes never fall back to Direct.
                    </span>
                  </div>
                )}

                <div className="trove-toolbar-group" style={{ justifyContent: "flex-end" }}>
                  <CapabilityButton
                    allowed={
                      canManageSubscriptions &&
                      hasExplicitRoute &&
                      paidSyncLauncher.accountId.length > 0
                    }
                    disabledReason={
                      !canManageSubscriptions
                        ? effectiveManageReason
                        : !hasExplicitRoute
                          ? "Explicit route is required for Paid Sync (direct fallback is blocked)"
                          : "Select an enabled account first"
                    }
                    variant="primary"
                    data-testid="paid-sync-fetch-preview-button"
                    onClick={() => {
                      if (!hasExplicitRoute) return;
                      onIntent({
                        kind: "request_paid_sync_preview",
                        provider_id: paidSyncLauncher.providerId,
                        account_id: paidSyncLauncher.accountId,
                        route: selectValueToRouteChoice(paidSyncLauncher.routeValue),
                      });
                    }}
                  >
                    Preview paid sync
                  </CapabilityButton>
                </div>
              </>
            )}

            {activePreview && (
              <div data-testid="paid-sync-preview-body" className="trove-stack">
                <div className="trove-toolbar-group">
                  <span className="trove-badge" data-tone="success">
                    Added: {activePreview.added_count}
                  </span>
                  <span className="trove-badge" data-tone="neutral">
                    Existing: {activePreview.existing_count}
                  </span>
                  <span className="trove-badge" data-tone="warning">
                    May pause: {activePreview.may_pause_count}
                  </span>
                  <span className="trove-badge" data-tone="error">
                    Conflicts: {activePreview.conflict_count}
                  </span>
                  {(activePreview.indeterminate_count ?? 0) > 0 && (
                    <span className="trove-badge" data-tone="warning" data-testid="paid-sync-indeterminate-badge">
                      Indeterminate: {activePreview.indeterminate_count}
                    </span>
                  )}
                  {!activePreview.complete && (
                    <span className="trove-badge" data-tone="error" data-testid="paid-sync-incomplete-badge">
                      Incomplete{activePreview.incomplete_reason ? `: ${activePreview.incomplete_reason}` : ""}
                    </span>
                  )}
                  {activePreview.is_expired && (
                    <span className="trove-badge" data-tone="error" data-testid="paid-sync-expired-badge">
                      Expired — fetch a fresh preview
                    </span>
                  )}
                </div>

                {(activePreview.warnings ?? []).length > 0 && (
                  <div className="trove-banner" data-tone="warning" role="status">
                    <span>{(activePreview.warnings ?? []).join(" · ")}</span>
                  </div>
                )}

                <ul className="trove-simple-list" data-testid="paid-sync-preview-items">
                  {activePreview.items.map((item) => (
                    <li key={item.target_key} className="trove-toolbar-group" style={{ justifyContent: "space-between" }}>
                      <span>
                        <strong>{item.display_name}</strong> ({item.target_key})
                        {item.plan_label ? ` · ${item.plan_label}` : ""}
                      </span>
                      <span
                        className="trove-badge"
                        data-tone={
                          item.status === "added"
                            ? "success"
                            : item.status === "conflict"
                              ? "error"
                              : item.status === "may_pause"
                                ? "warning"
                                : "neutral"
                        }
                      >
                        {item.status}
                      </span>
                    </li>
                  ))}
                </ul>

                <label className="trove-toolbar-group">
                  <input
                    type="checkbox"
                    checked={pauseMissing}
                    disabled={!previewCanPauseMissing}
                    data-testid="paid-sync-pause-missing-checkbox"
                    onChange={(e) => setPauseMissing(e.target.checked)}
                  />
                  <span>
                    Pause missing subscriptions
                    {!previewCanPauseMissing
                      ? " (disabled: requires complete, non-expired preview with 0 indeterminate items)"
                      : ""}
                  </span>
                </label>

                <div className="trove-toolbar-group" style={{ justifyContent: "flex-end" }}>
                  <button
                    type="button"
                    className="trove-btn trove-btn-quiet"
                    onClick={() => {
                      onIntent({ kind: "cancel_paid_sync_preview" });
                      setPaidSyncLauncher(null);
                    }}
                  >
                    Cancel
                  </button>
                  <CapabilityButton
                    allowed={canManageSubscriptions && !activePreview.is_expired && !inFlightPaidSync}
                    disabledReason={
                      !canManageSubscriptions
                        ? effectiveManageReason
                        : activePreview.is_expired
                          ? "Preview expired; fetch a fresh preview"
                          : "Paid sync apply already in flight"
                    }
                    variant="primary"
                    data-testid="paid-sync-confirm-apply-button"
                    onClick={() => {
                      onIntent({
                        kind: "confirm_apply_paid_sync",
                        command_id: createCommandId(),
                        preview_id: activePreview.preview_id,
                        account_id: activePreview.account_id,
                        pause_missing: previewCanPauseMissing ? pauseMissing : false,
                      });
                    }}
                  >
                    {inFlightPaidSync ? "Applying…" : "Confirm & Apply"}
                  </CapabilityButton>
                </div>
              </div>
            )}
          </div>
        );
      })()}

      {/* Provider-grouped collapsible sections */}
      {snapshot.groups.length === 0 ? (
        <EmptyState
          kind="empty"
          title="No subscription providers"
          description="Available subscription providers and existing sources appear here."
        />
      ) : (
        <div className="trove-stack">
          {snapshot.groups.map((group) => {
            const isCollapsed = Boolean(collapsedGroups[group.provider_id]);
            const canAdd =
              canManageSubscriptions && group.plugin_available && group.authorized;
            const addReason = !canManageSubscriptions
              ? effectiveManageReason
              : !group.plugin_available
                ? (group.unavailable_reason ?? "Provider plugin unavailable")
                : !group.authorized
                  ? "Provider authorization required"
                  : null;

            return (
              <section
                key={group.provider_id}
                className="trove-editor-section"
                aria-label={group.label}
                data-testid={`subscription-group-${group.provider_id}`}
                data-collapsed={isCollapsed ? "true" : "false"}
              >
                <header className="trove-toolbar-group" style={{ justifyContent: "space-between" }}>
                  <div className="trove-toolbar-group">
                    <button
                      type="button"
                      className="trove-btn trove-btn-quiet"
                      aria-expanded={!isCollapsed}
                      data-testid={`subscription-group-toggle-${group.provider_id}`}
                      onClick={() => toggleGroupCollapsed(group.provider_id)}
                    >
                      {isCollapsed ? "▸" : "▾"} {group.label}
                    </button>
                    <span className="trove-badge" data-tone="neutral">
                      {group.total_subscription_count}
                    </span>
                    {!group.plugin_available && (
                      <span className="trove-badge" data-tone="warning">
                        Plugin unavailable{group.unavailable_reason ? `: ${group.unavailable_reason}` : ""}
                      </span>
                    )}
                    {!group.authorized && (
                      <span className="trove-badge" data-tone="warning">
                        Unauthorized
                      </span>
                    )}
                    {group.provider_route_override && group.provider_route_override.kind !== "inherit" && (
                      <span className="trove-badge" data-tone="accent">
                        Route override: {formatRouteChoice(group.provider_route_override)}
                      </span>
                    )}
                    {!group.route_ready && (
                      <span className="trove-badge" data-tone="warning">
                        Route unavailable
                        {group.route_unavailable_reason ? `: ${group.route_unavailable_reason}` : ""}
                      </span>
                    )}
                  </div>

                  <div className="trove-toolbar-group">
                    {group.supports_paid_sync && (
                      <CapabilityButton
                        allowed={canAdd}
                        disabledReason={addReason}
                        data-testid={`subscription-group-paid-sync-${group.provider_id}`}
                        onClick={() => openPaidSyncModal(group)}
                      >
                        Paid Sync
                      </CapabilityButton>
                    )}
                    <CapabilityButton
                      allowed={canAdd}
                      disabledReason={addReason}
                      variant="primary"
                      data-testid={`subscription-group-add-${group.provider_id}`}
                      onClick={() => openCreateDrawer(group)}
                    >
                      Add subscription
                    </CapabilityButton>
                  </div>
                </header>

                {!isCollapsed && (
                  <div className="trove-stack" data-testid={`subscription-group-entries-${group.provider_id}`}>
                    {group.entries.length === 0 ? (
                      <div className="trove-disabled-reason">No subscriptions in this provider group.</div>
                    ) : (
                      group.entries.map((row) => {
                        const enabled = readConfigEnabled(row.draft);
                        const nextRunAt = row.next_run_at_ms ?? row.next_check_at_ms ?? null;
                        const withdrawRequestId = resolvePendingWithdrawRequestId(row);
                        const canWithdraw =
                          Boolean(row.can_withdraw_pending || withdrawRequestId) &&
                          withdrawRequestId !== null &&
                          row.run_now?.status !== "accepted" &&
                          row.run_now?.status !== "reused";
                        const batchRunId =
                          row.last_settled_run?.command_id ?? row.active_run_command_id ?? null;

                        return (
                          <article
                            key={row.subscription_id}
                            className="trove-sub-row"
                            data-testid={`subscription-row-${row.subscription_id}`}
                          >
                            <div className="trove-toolbar-group" style={{ justifyContent: "space-between" }}>
                              <div className="trove-toolbar-group">
                                <strong>{row.draft.title}</strong>
                                <span className="trove-badge" data-tone={enabled ? "success" : "neutral"}>
                                  {enabled ? "Active" : "Paused"}
                                </span>
                                <span className="trove-disabled-reason">
                                  {row.draft.external_id.namespace}:{row.draft.external_id.value} · rev{" "}
                                  {row.revision}
                                </span>
                                {row.draft_conflict && (
                                  <span className="trove-badge" data-tone="error">
                                    Draft OCC conflict
                                  </span>
                                )}
                              </div>

                              <div className="trove-toolbar-group">
                                <CapabilityButton
                                  allowed={canControlJobs && group.plugin_available && group.authorized}
                                  disabledReason={
                                    !canControlJobs ? effectiveControlReason : addReason
                                  }
                                  data-testid={`sub-run-now-${row.subscription_id}`}
                                  onClick={() =>
                                    onIntent({
                                      kind: "run_now",
                                      request_id: createCommandId(),
                                      subscription_id: row.subscription_id,
                                      expected_revision: row.revision,
                                      defer: false,
                                    })
                                  }
                                >
                                  Run now
                                </CapabilityButton>

                                <CapabilityButton
                                  allowed={canControlJobs && group.plugin_available && group.authorized}
                                  disabledReason={
                                    !canControlJobs ? effectiveControlReason : addReason
                                  }
                                  data-testid={`sub-run-defer-${row.subscription_id}`}
                                  onClick={() =>
                                    onIntent({
                                      kind: "run_now",
                                      request_id: createCommandId(),
                                      subscription_id: row.subscription_id,
                                      expected_revision: row.revision,
                                      defer: true,
                                    })
                                  }
                                >
                                  Defer
                                </CapabilityButton>

                                {canWithdraw && withdrawRequestId && (
                                  <CapabilityButton
                                    allowed={canControlJobs}
                                    disabledReason={effectiveControlReason}
                                    data-testid={`sub-withdraw-pending-${row.subscription_id}`}
                                    onClick={() =>
                                      onIntent({
                                        kind: "withdraw_pending_run_now",
                                        subscription_id: row.subscription_id,
                                        request_id: withdrawRequestId,
                                        expected_revision: row.revision,
                                      })
                                    }
                                  >
                                    Withdraw pending
                                  </CapabilityButton>
                                )}

                                {row.can_cancel_active_job &&
                                  row.active_run_command_id &&
                                  onCancelActiveJob && (
                                    <CapabilityButton
                                      allowed={canControlJobs}
                                      disabledReason={effectiveControlReason}
                                      data-testid={`sub-cancel-active-${row.subscription_id}`}
                                      onClick={() =>
                                        onCancelActiveJob(row.active_run_command_id!, row)
                                      }
                                    >
                                      Cancel running job
                                    </CapabilityButton>
                                  )}

                                <CapabilityButton
                                  allowed={canManageSubscriptions}
                                  disabledReason={effectiveManageReason}
                                  data-testid={`sub-toggle-enabled-${row.subscription_id}`}
                                  onClick={() =>
                                    onIntent({
                                      kind: "toggle_enabled",
                                      command_id: createCommandId(),
                                      subscription_id: row.subscription_id,
                                      enabled: !enabled,
                                      clear_credential_pause: !enabled && Boolean(row.blocked_reason),
                                    })
                                  }
                                >
                                  {enabled ? "Pause" : "Resume"}
                                </CapabilityButton>

                                <CapabilityButton
                                  allowed={canManageSubscriptions}
                                  disabledReason={effectiveManageReason}
                                  data-testid={`sub-edit-${row.subscription_id}`}
                                  onClick={() => openEditDrawer(group, row)}
                                >
                                  Edit
                                </CapabilityButton>

                                {onDeleteSubscription && (
                                  <CapabilityButton
                                    allowed={canManageSubscriptions}
                                    disabledReason={effectiveManageReason}
                                    data-testid={`sub-delete-${row.subscription_id}`}
                                    onClick={() => onDeleteSubscription(row)}
                                  >
                                    Delete
                                  </CapabilityButton>
                                )}

                                {batchRunId && onViewBatch && (
                                  <button
                                    type="button"
                                    className="trove-btn"
                                    data-testid={`sub-view-batch-${row.subscription_id}`}
                                    onClick={() => onViewBatch(batchRunId, row)}
                                  >
                                    View this batch
                                  </button>
                                )}
                              </div>
                            </div>

                            {/* Plane 2: Schedule, blocked reason & effective route */}
                            <div className="trove-sub-meta">
                              <span>Next run: {formatEpochMs(nextRunAt)}</span>
                              <span>
                                Route ({row.effective_route.source}):{" "}
                                {formatRouteChoice(row.effective_route.choice)}
                                {!row.effective_route.ready
                                  ? ` (${row.effective_route.unavailable_reason ?? "unready"})`
                                  : ""}
                              </span>
                              {row.blocked_reason && (
                                <span
                                  className="trove-badge"
                                  data-tone="warning"
                                  data-testid={`sub-blocked-${row.subscription_id}`}
                                >
                                  Blocked: {row.blocked_reason}
                                </span>
                              )}
                            </div>

                            {/* Plane 3: Active execution progress & RunNow status */}
                            {(row.live_progress || row.active_run_command_id || row.run_now) && (
                              <div className="trove-toolbar-group" data-testid={`sub-live-${row.subscription_id}`}>
                                {row.live_progress && (
                                  <button
                                    type="button"
                                    className="trove-btn trove-btn-quiet"
                                    data-testid={`sub-active-progress-link-${row.subscription_id}`}
                                    onClick={() =>
                                      onOpenJobActivity?.(row.live_progress!.run_command_id, row)
                                    }
                                  >
                                    Live: {row.live_progress.phase}
                                    {row.live_progress.percent != null
                                      ? ` (${row.live_progress.percent}%)`
                                      : ""}
                                    {row.live_progress.stale ? " [stale]" : ""}
                                  </button>
                                )}
                                {row.active_route_choice && (
                                  <span className="trove-badge" data-tone="accent">
                                    Frozen active route: {formatRouteChoice(row.active_route_choice)}
                                  </span>
                                )}
                                {row.run_now && (
                                  <span className="trove-badge" data-tone="neutral" data-testid={`sub-run-now-status-${row.subscription_id}`}>
                                    RunNow: {row.run_now.status}
                                    {row.run_now.status === "deferred" ? ` (${row.run_now.reason})` : ""}
                                  </span>
                                )}
                              </div>
                            )}

                            {/* Plane 4: Settled run summary — strictly distinct quarantine counters + reconciliation lag */}
                            <div className="trove-sub-settled" data-testid={`sub-settled-${row.subscription_id}`}>
                              {row.last_settled_run ? (
                                <div className="trove-toolbar-group">
                                  <span>
                                    Last run ({row.last_settled_run.state}):{" "}
                                    {row.last_settled_run.published} published ·{" "}
                                    {row.last_settled_run.skipped} skipped ·{" "}
                                    {row.last_settled_run.failed} failed
                                  </span>
                                  <span
                                    className="trove-badge"
                                    data-tone="neutral"
                                    data-testid={`sub-discovery-quarantined-${row.subscription_id}`}
                                  >
                                    Discovery quarantined skips:{" "}
                                    {row.last_settled_run.discovery_quarantined_skips ?? 0}
                                  </span>
                                  <span
                                    className="trove-badge"
                                    data-tone="warning"
                                    data-testid={`sub-projection-quarantined-${row.subscription_id}`}
                                  >
                                    Projection quarantined:{" "}
                                    {row.last_settled_run.projection_quarantined}
                                  </span>
                                  <span
                                    className="trove-badge"
                                    data-tone="warning"
                                    data-testid={`sub-settled-quarantine-${row.subscription_id}`}
                                  >
                                    Settled quarantine total: {row.settled_quarantine_count}
                                  </span>
                                </div>
                              ) : (
                                <span className="trove-disabled-reason">
                                  No runs yet · Settled quarantine total: {row.settled_quarantine_count}
                                </span>
                              )}

                              {row.settlement_reconciliation_lagging && (
                                <span
                                  className="trove-badge"
                                  data-tone="warning"
                                  data-testid={`sub-reconciliation-lagging-${row.subscription_id}`}
                                >
                                  Reconciliation lagging
                                  {row.settlement_reconciliation_pending_run_id
                                    ? ` (${row.settlement_reconciliation_pending_run_id})`
                                    : ""}
                                </span>
                              )}
                            </div>
                          </article>
                        );
                      })
                    )}

                    {group.has_more && (
                      <button
                        type="button"
                        className="trove-btn"
                        disabled={group.loading_page}
                        data-testid={`subscription-group-load-more-${group.provider_id}`}
                        onClick={() =>
                          onIntent({
                            kind: "load_group_page",
                            provider_id: group.provider_id,
                            reset: false,
                          })
                        }
                      >
                        {group.loading_page ? "Loading more…" : "Load more subscriptions"}
                      </button>
                    )}
                  </div>
                )}
              </section>
            );
          })}
        </div>
      )}
    </section>
  );
}
