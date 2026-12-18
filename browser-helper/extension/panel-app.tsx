// Chrome MV3 Popup & SidePanel shared React UI entry consuming `@trove/components`
// and `@trove/panels` over `panel-bridge.js` immutable snapshots.
// Strictly zero WASM, zero eval, zero unsafe-inline (MV3 CSP compliant).
import React from "react";
import { flushSync } from "react-dom";
import { createRoot } from "react-dom/client";
import type { Root } from "react-dom/client";
import {
  CapabilityButton,
  CapabilityGate,
  connectionPhaseToStatus,
  createMemoryStoreAdapter,
  describeRating100,
  EmptyState,
  ProgressRow,
  RatingControl,
  StatusBadge,
  syncCommitStateToStatus,
  useSnapshotStore,
} from "@trove/components";
import {
  ActionBarPanel,
  InspectorPanel,
  jobRowToProgressSnapshot,
  JobsActivityPanel,
  RatingWorkspacePanel,
  ViewBrowserPanel,
} from "@trove/panels";
import {
  createExtensionPanelBridge,
  describeHostCapabilities,
} from "./panel-bridge.js";

export {
  ActionBarPanel,
  CapabilityButton,
  CapabilityGate,
  connectionPhaseToStatus,
  createExtensionPanelBridge,
  createMemoryStoreAdapter,
  createRoot,
  describeHostCapabilities,
  describeRating100,
  EmptyState,
  flushSync,
  InspectorPanel,
  jobRowToProgressSnapshot,
  JobsActivityPanel,
  ProgressRow,
  RatingControl,
  RatingWorkspacePanel,
  React,
  StatusBadge,
  syncCommitStateToStatus,
  useSnapshotStore,
  ViewBrowserPanel,
};

type ExtensionBridge = ReturnType<typeof createExtensionPanelBridge>;

export function PopupConnectionStatus({ bridge }: { readonly bridge: ExtensionBridge }) {
  const connection = useSnapshotStore(bridge.stores.connection);
  const activity = useSnapshotStore(bridge.stores.activity);
  const hasStale = activity.jobs.some(
    (job) => job.progress.observation_stale || job.progress.waiting_reason === "disconnected",
  );

  return (
    <span className="trove-ext-conn-strip" data-testid="ext-connection-status">
      <StatusBadge status={connectionPhaseToStatus(connection.phase)} />
      {hasStale && (
        <span
          className="trove-badge"
          data-tone="warning"
          data-testid="ext-stale-indicator"
          role="status"
        >
          Stale
        </span>
      )}
    </span>
  );
}

export function PopupSharedJobsPanel({
  bridge,
  compact = true,
  onOpenBatchWorks,
}: {
  readonly bridge: ExtensionBridge;
  readonly compact?: boolean;
  readonly onOpenBatchWorks?: (workIds: readonly string[], fileIds: readonly string[], batch: unknown) => void;
}) {
  const connection = useSnapshotStore(bridge.stores.connection);
  const meta = useSnapshotStore(bridge.stores.meta);
  const activity = useSnapshotStore(bridge.stores.activity);
  const needsResync =
    connection.phase !== "connected" ||
    activity.jobs.some((j) => j.progress.observation_stale) ||
    connection.reconciling_commands.length > 0;

  return (
    <div className="trove-ext-shared-jobs" data-density="compact" data-testid="ext-popup-jobs-root">
      {needsResync && (
        <div className="trove-banner" data-tone="warning" role="status" data-testid="ext-resync-banner">
          <span>
            {connection.reconciling_commands.length > 0
              ? `${connection.reconciling_commands.length} command(s) awaiting receipt reconciliation.`
              : "Native connection interrupted — live ETAs paused until full snapshot resync."}
          </span>
          <button
            type="button"
            className="trove-btn"
            data-testid="ext-resync-button"
            onClick={() => {
              void bridge.resync({ reconnect: true });
            }}
          >
            Resync
          </button>
        </div>
      )}

      <JobsActivityPanel
        store={bridge.stores.activity}
        connection={connection}
        onIntent={(intent) => {
          void bridge.handleActivityIntent(intent);
        }}
        onOpenBatchWorks={(workIds, fileIds, batch) => {
          bridge.openBatchWorks(workIds, fileIds, batch);
          onOpenBatchWorks?.(workIds, fileIds, batch);
        }}
        canControlJobs={meta.capabilities.canControlJobs}
        controlDisabledReason={meta.capabilities.controlDisabledReason}
        compact={compact}
      />
    </div>
  );
}

export function SidePanelWorkspace({ bridge }: { readonly bridge: ExtensionBridge }) {
  const meta = useSnapshotStore(bridge.stores.meta);
  const connection = useSnapshotStore(bridge.stores.connection);

  return (
    <div className="trove-ext-sidepanel-workspace" data-density="compact" data-testid="ext-sidepanel-workspace-root">
      {meta.batchFilterRunCommandId && (
        <div className="trove-banner" data-tone="accent" role="status" data-testid="ext-batch-filter-banner">
          <span>
            Showing batch {meta.batchFilterRunCommandId} ({meta.batchFilterWorkIds?.length ?? 0} distinct Work(s))
          </span>
          <button
            type="button"
            className="trove-btn"
            data-testid="ext-batch-filter-clear"
            onClick={() => bridge.clearBatchFilter()}
          >
            Show all
          </button>
        </div>
      )}

      {connection.phase !== "connected" && (
        <div className="trove-banner" data-tone="warning" role="status" data-testid="ext-sidepanel-reconnect-banner">
          <span>{meta.capabilities.writeDisabledReason ?? "Disconnected from Trove native host."}</span>
          <button
            type="button"
            className="trove-btn"
            data-testid="ext-sidepanel-resync-button"
            onClick={() => {
              void bridge.resync({ reconnect: true });
            }}
          >
            Reconnect & Resync
          </button>
        </div>
      )}

      <RatingWorkspacePanel
        view={bridge.stores.view}
        inspector={bridge.stores.inspector}
        actions={bridge.stores.actions}
        activity={bridge.stores.activity}
        connection={bridge.stores.connection}
        onViewIntent={(intent) => {
          void bridge.handleViewIntent(intent);
        }}
        onInspectorIntent={(intent) => {
          void bridge.handleInspectorIntent(intent);
        }}
        onActionIntent={(intent) => {
          void bridge.handleActionIntent(intent);
        }}
        onActivityIntent={(intent) => {
          void bridge.handleActivityIntent(intent);
        }}
        activeRatingFilter={meta.activeRatingFilter}
        onRatingFilterChange={(filter) => bridge.setRatingFilter(filter)}
        onRateWork={(workId, stars, expectedVersion) => {
          void bridge.rateWork(workId, stars, expectedVersion);
        }}
        onClearWorkRating={(workId, expectedVersion) => {
          void bridge.clearWorkRating(workId, expectedVersion);
        }}
        onOpenBatchWorks={(workIds, fileIds, batch) => {
          bridge.openBatchWorks(workIds, fileIds, batch);
        }}
        canWriteRating={meta.capabilities.canWriteRating}
        writeDisabledReason={meta.capabilities.writeDisabledReason}
        canControlJobs={meta.capabilities.canControlJobs}
        controlDisabledReason={meta.capabilities.controlDisabledReason}
        compact={true}
        defaultShowActivity={true}
      />
    </div>
  );
}

export function mountExtensionSharedPanels({
  doc = globalThis.document,
  win = globalThis.window,
  api = globalThis.chrome,
  bridge: providedBridge,
  isSidePanel: explicitSidePanel,
  syncInitial = true,
}: {
  readonly doc?: Document;
  readonly win?: Window & typeof globalThis;
  readonly api?: typeof globalThis.chrome;
  readonly bridge?: ExtensionBridge;
  readonly isSidePanel?: boolean;
  readonly syncInitial?: boolean;
} = {}) {
  const isSidePanel =
    explicitSidePanel ??
    (() => {
      try {
        return new URLSearchParams(win?.location?.search ?? "").get("view") === "sidepanel";
      } catch {
        return false;
      }
    })();

  const openLibraryTab = () => {
    const libraryBtn = doc?.getElementById?.("tab-btn-library") as HTMLButtonElement | null;
    if (libraryBtn && !libraryBtn.hidden) {
      libraryBtn.click();
    }
  };

  const ownsBridge = !providedBridge;
  const bridge =
    providedBridge ??
    createExtensionPanelBridge({
      api,
      isSidePanel,
      onOpenLibraryTab: openLibraryTab,
    });

  const roots: Root[] = [];
  const mountInto = (id: string, element: React.ReactElement) => {
    const container = doc?.getElementById?.(id);
    if (!container) return;
    const root = createRoot(container);
    root.render(element);
    roots.push(root);
  };

  mountInto("shared-popup-connection-root", React.createElement(PopupConnectionStatus, { bridge }));
  mountInto("shared-jobs-activity-root", React.createElement(PopupSharedJobsPanel, { bridge, compact: true }));
  if (isSidePanel) {
    mountInto("shared-rating-workspace-root", React.createElement(SidePanelWorkspace, { bridge }));
  }

  let unmounted = false;
  const unmount = () => {
    if (unmounted) return;
    unmounted = true;
    for (const root of roots) {
      try {
        root.unmount();
      } catch { /* Already unmounted. */ }
    }
    roots.length = 0;
    if (ownsBridge) {
      bridge.destroy();
    }
  };

  win?.addEventListener?.("pagehide", unmount, { once: true });

  if (syncInitial) {
    void bridge.resync({ reconnect: false });
  }

  return {
    bridge,
    isSidePanel,
    unmount,
    resync: () => bridge.resync({ reconnect: true }),
  };
}

// Auto-mount only inside a real browser extension DOM (never inside synthetic Node unit tests).
if (
  typeof window !== "undefined" &&
  typeof document !== "undefined" &&
  typeof Element !== "undefined" &&
  typeof chrome !== "undefined" &&
  document.getElementById("shared-jobs-activity-root") instanceof Element
) {
  mountExtensionSharedPanels();
}
