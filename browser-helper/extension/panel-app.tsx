// Chrome MV3 Popup & SidePanel shared React UI entry consuming `@trove/components`
// and `@trove/panels` over `panel-bridge.js` immutable snapshots.
// Strictly zero WASM, zero eval, zero unsafe-inline (MV3 CSP compliant).
import React, { useState } from "react";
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
import type {
  ConnectionSnapshot,
  JobRowState,
  RatingFilterMode,
  ViewThisBatchState,
} from "@trove/panels";
import {
  createExtensionPanelBridge,
  describeHostCapabilities,
  formatJobIdentityKey,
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

const FILTER_OPTIONS: ReadonlyArray<{ readonly id: RatingFilterMode; readonly label: string }> = [
  { id: "all", label: "All" },
  { id: "unrated", label: "Unrated" },
  { id: "rated", label: "Rated" },
  { id: "min_4_stars", label: "4★+" },
];

function latestSyncStatus(connection: ConnectionSnapshot | null) {
  if (!connection) return undefined;
  const commits = Object.values(connection.sync_commits ?? {});
  if (commits.length > 0) {
    commits.sort((a, b) => b.updated_at_ms - a.updated_at_ms);
    const newest = commits[0];
    if (newest) {
      return syncCommitStateToStatus(newest.state.state);
    }
  }
  return connectionPhaseToStatus(connection.phase);
}

function resolveDistinctFileCount(batch: ViewThisBatchState): number {
  return batch.has_authoritative_summary
    ? Math.max(batch.imported_file_total, batch.imported_file_ids.length)
    : batch.imported_file_ids.length;
}

function resolveDistinctWorkCount(batch: ViewThisBatchState): number {
  return batch.has_authoritative_summary
    ? Math.max(batch.imported_work_total, batch.imported_work_ids.length)
    : batch.imported_work_ids.length;
}

function jobIdentityPayload(job: JobRowState) {
  return {
    node_id: job.node_id,
    workspace_id: job.workspace_id,
    namespace: job.namespace,
    run_command_id: job.run_command_id,
  };
}

function ExtensionBatchSummaryCard({
  batch,
  canViewJobResults,
  jobResultsDisabledReason,
  onRecheck,
  onClose,
  onOpenBatchWorks,
}: {
  readonly batch: ViewThisBatchState;
  readonly canViewJobResults: boolean;
  readonly jobResultsDisabledReason: string | null;
  readonly onRecheck: () => void;
  readonly onClose: () => void;
  readonly onOpenBatchWorks?: (workIds: readonly string[], fileIds: readonly string[], batch: ViewThisBatchState) => void;
}) {
  const distinctFiles = resolveDistinctFileCount(batch);
  const distinctWorks = resolveDistinctWorkCount(batch);

  return (
    <section
      className="trove-batch-summary"
      aria-label="View this batch summary"
      data-testid="view-this-batch-panel"
      data-batch-status={batch.status}
      data-batch-coverage={batch.coverage}
    >
      <header className="trove-toolbar-group" style={{ justifyContent: "space-between" }}>
        <div className="trove-toolbar-group">
          <strong>Batch results · {batch.run_command_id}</strong>
          <span
            className="trove-badge"
            data-testid="batch-status-badge"
            data-tone={
              batch.status === "ready"
                ? "success"
                : batch.status === "results_expired" || batch.status === "missing_mapping"
                  ? "error"
                  : batch.status === "sync_lag" || batch.status === "unowned"
                    ? "warning"
                    : "neutral"
            }
          >
            {batch.status}
          </span>
        </div>
        <button
          type="button"
          className="trove-btn trove-btn-quiet"
          aria-label="Close batch summary"
          onClick={onClose}
        >
          ×
        </button>
      </header>

      <div className="trove-batch-counts">
        <div className="trove-batch-stat" data-testid="batch-files-count">
          <span className="trove-batch-stat-label">Imported Files (distinct)</span>
          <span className="trove-batch-stat-value">{distinctFiles}</span>
        </div>
        <div className="trove-batch-stat" data-testid="batch-works-count">
          <span className="trove-batch-stat-label">Imported Works (distinct)</span>
          <span className="trove-batch-stat-value">{distinctWorks}</span>
        </div>
        <div className="trove-batch-stat" data-testid="batch-processed-count">
          <span className="trove-batch-stat-label">Processed</span>
          <span className="trove-batch-stat-value">{batch.processed_count}</span>
        </div>
        <div className="trove-batch-stat" data-testid="batch-confirmed-skips-count">
          <span className="trove-batch-stat-label">Confirmed skipped</span>
          <span className="trove-batch-stat-value">{batch.confirmed_skip_count}</span>
        </div>
        <div className="trove-batch-stat" data-testid="batch-skipped-count">
          <span className="trove-batch-stat-label">Skipped</span>
          <span className="trove-batch-stat-value">{batch.skipped_count}</span>
        </div>
        <div className="trove-batch-stat" data-testid="batch-quarantined-count">
          <span className="trove-batch-stat-label">Quarantined</span>
          <span className="trove-batch-stat-value">{batch.quarantined_count}</span>
        </div>
        <div className="trove-batch-stat" data-testid="batch-failed-count">
          <span className="trove-batch-stat-label">Failed</span>
          <span className="trove-batch-stat-value">{batch.failed_count}</span>
        </div>
        <div className="trove-batch-stat" data-testid="batch-unchanged-count">
          <span className="trove-batch-stat-label">Unchanged</span>
          <span className="trove-batch-stat-value">{batch.unchanged_count}</span>
        </div>
      </div>

      {batch.status === "sync_lag" && (
        <div
          className="trove-banner"
          data-tone="warning"
          role="status"
          data-testid="batch-sync-lag-notice"
        >
          <span>
            SyncLag: {batch.sync_lag_file_ids.length} imported file(s) have not arrived in your
            local replica yet. Task completion and local visibility are tracked separately.
          </span>
          <CapabilityButton
            allowed={canViewJobResults}
            disabledReason={jobResultsDisabledReason ?? "Batch results via Native Messaging requires a host version supporting job_results"}
            data-testid="batch-recheck-sync-button"
            onClick={onRecheck}
          >
            Recheck local sync
          </CapabilityButton>
        </div>
      )}

      {batch.status === "results_expired" && (
        <div
          className="trove-banner"
          data-tone="error"
          role="alert"
          data-testid="batch-results-expired-notice"
        >
          <span>
            ResultsExpired ({batch.coverage}): Receipt records for this job are no longer retained
            on the execution node. Trove will not guess batch members from recent import dates.
          </span>
        </div>
      )}

      {batch.status === "unowned" && (
        <div
          className="trove-banner"
          data-tone="warning"
          role="status"
          data-testid="batch-unowned-notice"
        >
          <span>
            Unowned: {batch.unowned_file_ids.length} projected file(s) are visible locally but not
            yet linked to any Work.
          </span>
          <CapabilityButton
            allowed={canViewJobResults}
            disabledReason={jobResultsDisabledReason ?? "Batch results via Native Messaging requires a host version supporting job_results"}
            onClick={onRecheck}
          >
            Recheck Works
          </CapabilityButton>
        </div>
      )}

      {batch.status === "missing_mapping" && (
        <div className="trove-banner" data-tone="error" role="alert">
          <span>
            MissingMapping: {batch.missing_mapping_targets.length} target(s) succeeded without a
            durable file mapping.
          </span>
        </div>
      )}

      {batch.status === "empty" && (
        <div className="trove-disabled-reason" data-testid="batch-empty-notice">
          No new or updated projected files were imported in this batch.
        </div>
      )}

      <div className="trove-toolbar-group">
        {batch.status === "ready" && onOpenBatchWorks && (
          <button
            type="button"
            className="trove-btn trove-btn-primary"
            data-testid="batch-open-works-button"
            onClick={() => onOpenBatchWorks(batch.imported_work_ids, batch.imported_file_ids, batch)}
          >
            Open {distinctWorks} imported {distinctWorks === 1 ? "Work" : "Works"}
          </button>
        )}
      </div>
    </section>
  );
}

/**
 * Extension-aware JobsActivityPanel wrapper built on `@trove/components` `ProgressRow`
 * and `@trove/panels` `jobRowToProgressSnapshot`. Carries COMPLETE job identity
 * (`node_id`, `workspace_id`, `namespace`, `run_command_id`) on every control callback
 * and explicitly capability-gates `View batch` against `capabilities.job_results`.
 */
type ExtensionActivityFilter = "all" | "active" | "capture" | "subscription" | "failed";

function isActiveJobRow(job: JobRowState): boolean {
  const s = job.progress.state;
  return s === "running" || s === "pending" || s === "draining" || s === "paused";
}

function matchesExtensionActivityFilter(
  job: JobRowState,
  filter: ExtensionActivityFilter,
): boolean {
  if (filter === "all") return true;
  if (filter === "active") return isActiveJobRow(job);
  if (filter === "failed") return job.progress.state === "failed";
  return job.origin === filter;
}

function ExtensionJobsActivityPanel({
  bridge,
  compact = true,
  onOpenBatchWorks,
}: {
  readonly bridge: ExtensionBridge;
  readonly compact?: boolean;
  readonly onOpenBatchWorks?: (workIds: readonly string[], fileIds: readonly string[], batch: ViewThisBatchState) => void;
}) {
  const snapshot = useSnapshotStore(bridge.stores.activity);
  const connection = useSnapshotStore(bridge.stores.connection);
  const meta = useSnapshotStore(bridge.stores.meta);
  const [filter, setFilter] = useState<ExtensionActivityFilter>("all");

  const canControlJobs = meta.capabilities.canControlJobs;
  const controlDisabledReason = meta.capabilities.controlDisabledReason;
  const canViewJobResults = meta.capabilities.canViewJobResults;
  const jobResultsDisabledReason = meta.capabilities.jobResultsDisabledReason;

  const hasStaleObservation = snapshot.jobs.some(
    (job: JobRowState) =>
      job.progress.observation_stale || job.progress.waiting_reason === "disconnected",
  );
  const connectionDisconnected =
    connection !== null &&
    connection !== undefined &&
    connection.phase !== "connected" &&
    connection.phase !== "connecting";

  const filterCounts = {
    all: snapshot.jobs.length,
    active: snapshot.jobs.filter(isActiveJobRow).length,
    capture: snapshot.jobs.filter((job: JobRowState) => job.origin === "capture").length,
    subscription: snapshot.jobs.filter((job: JobRowState) => job.origin === "subscription").length,
    failed: snapshot.jobs.filter((job: JobRowState) => job.progress.state === "failed").length,
  };
  const visibleJobs = snapshot.jobs.filter((job: JobRowState) =>
    matchesExtensionActivityFilter(job, filter),
  );
  const filterOptions: readonly { readonly id: ExtensionActivityFilter; readonly label: string }[] = [
    { id: "all", label: "All" },
    { id: "active", label: "Active" },
    { id: "capture", label: "Captures" },
    { id: "subscription", label: "Subscriptions" },
    { id: "failed", label: "Failed" },
  ];

  return (
    <section
      className="trove-panel"
      aria-label="Import jobs and activity"
      data-testid="jobs-activity-panel"
    >
      <header className="trove-panel-toolbar">
        <div className="trove-toolbar-group">
          <h2 className="trove-panel-title">Activity</h2>
          <span className="trove-badge" data-tone={snapshot.badge.has_error ? "error" : "accent"}>
            {snapshot.badge.active_count} active
          </span>
          {connection && (
            <StatusBadge status={connectionPhaseToStatus(connection.phase)} />
          )}
        </div>
        <button
          type="button"
          className="trove-btn"
          disabled={snapshot.loading}
          onClick={() => {
            void bridge.handleActivityIntent({
              kind: "load_jobs",
              status_filter: null,
              provider_filter: null,
              reset: true,
            });
          }}
        >
          {snapshot.loading ? "Refreshing…" : "Refresh"}
        </button>
      </header>

      {(hasStaleObservation || connectionDisconnected) && (
        <div
          className="trove-banner"
          data-tone="warning"
          role="status"
          data-testid="activity-disconnect-banner"
        >
          <span>
            Live job observation is disconnected or stale — ETA countdowns are paused until fresh
            samples arrive.
          </span>
        </div>
      )}

      {snapshot.last_error && (
        <div className="trove-banner" data-tone="error" role="alert" data-testid="activity-error-banner">
          <span>{snapshot.last_error.message}</span>
          {snapshot.last_error.error_id && (
            <span className="trove-error-id">{snapshot.last_error.error_id}</span>
          )}
        </div>
      )}

      {snapshot.view_this_batch && (
        <ExtensionBatchSummaryCard
          batch={snapshot.view_this_batch}
          canViewJobResults={canViewJobResults}
          jobResultsDisabledReason={jobResultsDisabledReason}
          onRecheck={() => {
            void bridge.handleActivityIntent({ kind: "recheck_batch_local_visibility" });
          }}
          onClose={() => {
            void bridge.handleActivityIntent({ kind: "close_view_this_batch" });
          }}
          onOpenBatchWorks={(workIds, fileIds, batch) => {
            bridge.openBatchWorks(workIds, fileIds, batch);
            onOpenBatchWorks?.(workIds, fileIds, batch);
          }}
        />
      )}

      {snapshot.jobs.length > 0 && (
        <div
          className="trove-toolbar-group"
          role="toolbar"
          aria-label="Filter extension jobs"
          data-testid="ext-activity-filter-bar"
        >
          {filterOptions.map((option) => {
            const selected = filter === option.id;
            const count = filterCounts[option.id];
            return (
              <button
                key={option.id}
                type="button"
                className={selected ? "trove-btn trove-btn-primary" : "trove-btn trove-btn-quiet"}
                aria-pressed={selected}
                data-testid={`ext-activity-filter-${option.id}`}
                onClick={() => setFilter(option.id)}
              >
                {option.label} ({count})
              </button>
            );
          })}
        </div>
      )}

      {snapshot.jobs.length === 0 ? (
        <EmptyState
          kind="empty"
          title="No jobs yet"
          description="Import jobs and subscription runs for this workspace appear here."
        />
      ) : visibleJobs.length === 0 ? (
        <div className="trove-empty-state" data-testid="ext-activity-filter-empty">
          <p>No jobs match this filter.</p>
          <button
            type="button"
            className="trove-btn"
            data-testid="ext-activity-filter-reset"
            onClick={() => setFilter("all")}
          >
            Show all jobs
          </button>
        </div>
      ) : (
        <div style={{ display: "flex", flexDirection: "column", gap: "8px" }}>
          {visibleJobs.map((job: JobRowState) => {
            const identity = jobIdentityPayload(job);
            const rowKey = formatJobIdentityKey(identity);
            const baseSnap = jobRowToProgressSnapshot(job, canControlJobs, controlDisabledReason);
            const progressSnap = {
              ...baseSnap,
              capabilities: {
                ...baseSnap.capabilities,
                canViewBatch: canViewJobResults,
                disabledReasons: {
                  ...baseSnap.capabilities?.disabledReasons,
                  viewBatch:
                    jobResultsDisabledReason ??
                    "Batch results via Native Messaging requires a host version supporting job_results",
                },
              },
            };
            return (
              <div
                key={rowKey}
                data-testid="ext-job-item"
                data-node-id={job.node_id}
                data-workspace-id={job.workspace_id}
                data-namespace={job.namespace}
                data-run-command-id={job.run_command_id}
              >
                <ProgressRow
                  snapshot={progressSnap}
                  expanded={job.expanded}
                  compact={compact}
                  onToggleExpand={(expanded) => {
                    void bridge.handleActivityIntent({
                      kind: "set_job_expanded",
                      ...identity,
                      expanded,
                    });
                  }}
                  onLoadMoreTargets={() => {
                    void bridge.handleActivityIntent({
                      kind: "load_more_targets",
                      ...identity,
                    });
                  }}
                  {...((job.supports_pause && (job.can_pause ?? true))
                    ? {
                      onPause: () => {
                        void bridge.handleActivityIntent({
                          kind: "pause_job",
                          ...identity,
                        });
                      },
                    }
                    : {})}
                  {...((job.supports_resume && (job.can_resume ?? true))
                    ? {
                      onResume: () => {
                        void bridge.handleActivityIntent({
                          kind: "resume_job",
                          ...identity,
                        });
                      },
                    }
                    : {})}
                  {...((job.supports_cancel && (job.can_cancel ?? true))
                    ? {
                      onCancel: () => {
                        void bridge.handleActivityIntent({
                          kind: "cancel_job",
                          ...identity,
                        });
                      },
                    }
                    : {})}
                  {...((job.supports_retry && (job.can_retry ?? true))
                    ? {
                      onRetry: () => {
                        void bridge.handleActivityIntent({
                          kind: "retry_job",
                          ...identity,
                        });
                      },
                    }
                    : {})}
                  onViewBatch={() => {
                    void bridge.handleActivityIntent({
                      kind: "open_view_this_batch",
                      ...identity,
                    });
                  }}
                />
              </div>
            );
          })}
        </div>
      )}

      {snapshot.has_more && (
        <button
          type="button"
          className="trove-btn"
          data-testid="activity-load-more-jobs"
          onClick={() => {
            void bridge.handleActivityIntent({
              kind: "load_jobs",
              status_filter: null,
              provider_filter: null,
              reset: false,
            });
          }}
        >
          Load more jobs
        </button>
      )}
    </section>
  );
}

export function PopupConnectionStatus({ bridge }: { readonly bridge: ExtensionBridge }) {
  const connection = useSnapshotStore(bridge.stores.connection);
  const activity = useSnapshotStore(bridge.stores.activity);
  const hasStale = activity.jobs.some(
    (job: JobRowState) => job.progress.observation_stale || job.progress.waiting_reason === "disconnected",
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
  const activity = useSnapshotStore(bridge.stores.activity);
  const needsResync =
    connection.phase !== "connected" ||
    activity.jobs.some((j: JobRowState) => j.progress.observation_stale) ||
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

      <ExtensionJobsActivityPanel
        bridge={bridge}
        compact={compact}
        {...(onOpenBatchWorks ? { onOpenBatchWorks } : {})}
      />
    </div>
  );
}

export function SidePanelWorkspace({ bridge }: { readonly bridge: ExtensionBridge }) {
  const meta = useSnapshotStore(bridge.stores.meta);
  const connection = useSnapshotStore(bridge.stores.connection);
  const activity = useSnapshotStore(bridge.stores.activity);
  const [showActivity, setShowActivity] = useState(true);

  const syncStatus = latestSyncStatus(connection);
  const canQueryLibrary = meta.capabilities.canQueryLibrary;
  const libraryDisabledReason = meta.capabilities.libraryDisabledReason;
  const canWriteRating = meta.capabilities.canWriteRating;
  const writeDisabledReason = meta.capabilities.writeDisabledReason;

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
          <span>{writeDisabledReason ?? "Disconnected from Trove native host."}</span>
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

      {connection.phase === "connected" && !canQueryLibrary && libraryDisabledReason && (
        <div
          className="trove-banner"
          data-tone="warning"
          role="status"
          data-testid="ext-library-capability-banner"
        >
          <span>{libraryDisabledReason}</span>
        </div>
      )}

      <div
        className="trove-panel"
        data-testid="rating-workspace-panel"
        data-compact="true"
      >
        <header className="trove-panel-toolbar">
          <div className="trove-toolbar-group" role="tablist" aria-label="Rating filter">
            {FILTER_OPTIONS.map((opt) => (
              <button
                key={opt.id}
                type="button"
                role="tab"
                aria-selected={meta.activeRatingFilter === opt.id}
                disabled={!canQueryLibrary}
                data-disabled-reason={!canQueryLibrary ? (libraryDisabledReason ?? undefined) : undefined}
                title={!canQueryLibrary ? (libraryDisabledReason ?? undefined) : undefined}
                className={
                  meta.activeRatingFilter === opt.id ? "trove-btn trove-btn-primary" : "trove-btn"
                }
                data-rating-filter={opt.id}
                onClick={() => bridge.setRatingFilter(opt.id)}
              >
                {opt.label}
              </button>
            ))}
          </div>

          <div className="trove-toolbar-group">
            {connection && (
              <StatusBadge status={connectionPhaseToStatus(connection.phase)} />
            )}
            {!canWriteRating && writeDisabledReason && (
              <span className="trove-disabled-reason" data-testid="workspace-readonly-reason">
                {writeDisabledReason}
              </span>
            )}
            <button
              type="button"
              className="trove-btn"
              aria-expanded={showActivity}
              data-testid="workspace-toggle-activity"
              onClick={() => setShowActivity((prev) => !prev)}
            >
              Jobs ({activity.badge.active_count})
            </button>
          </div>
        </header>

        <ActionBarPanel
          store={bridge.stores.actions}
          onIntent={(intent) => {
            void bridge.handleActionIntent(intent);
          }}
          {...(syncStatus ? { syncStatus } : {})}
        />

        <div className="trove-rating-workspace" data-compact="true">
          <ViewBrowserPanel
            store={bridge.stores.view}
            onIntent={(intent) => {
              void bridge.handleViewIntent(intent);
            }}
            canRate={canWriteRating}
            rateDisabledReason={writeDisabledReason}
            onRateRow={(row, stars) => {
              if (row.work_id) void bridge.rateWork(row.work_id, stars);
            }}
            onClearRowRating={(row) => {
              if (row.work_id) void bridge.clearWorkRating(row.work_id);
            }}
          />

          <InspectorPanel
            store={bridge.stores.inspector}
            onIntent={(intent) => {
              void bridge.handleInspectorIntent(intent);
            }}
            onRateWork={(workId, stars, expectedVersion) => {
              void bridge.rateWork(workId, stars, expectedVersion);
            }}
            onClearWorkRating={(workId, expectedVersion) => {
              void bridge.clearWorkRating(workId, expectedVersion);
            }}
            canWriteRating={canWriteRating}
            writeDisabledReason={writeDisabledReason}
          />
        </div>

        {showActivity && (
          <ExtensionJobsActivityPanel
            bridge={bridge}
            compact={true}
          />
        )}
      </div>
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
