import {
  connectionPhaseToStatus,
  EmptyState,
  ProgressRow,
  StatusBadge,
} from "@trove/components";
import type {
  JobTargetProgressSnapshot,
  ProgressSnapshot,
  StageMeterSnapshot,
  StatusBadgeKind,
} from "@trove/components";
import { BatchSummaryCard } from "./BatchSummaryCard.tsx";
import type {
  ActivityIntent,
  ActivitySnapshot,
  ConnectionSnapshot,
  JobRowState,
  JobTargetRowState,
  StageMeterView,
  ViewThisBatchState,
} from "./types.ts";
import { useSnapshotInput } from "./useSnapshotInput.ts";
import type { SnapshotInputProps } from "./useSnapshotInput.ts";

export interface JobsActivityPanelBaseProps {
  readonly onIntent: (intent: ActivityIntent) => void;
  readonly connection?: ConnectionSnapshot | null;
  readonly onOpenBatchWorks?: (
    workIds: readonly string[],
    fileIds: readonly string[],
    batch: ViewThisBatchState,
  ) => void;
  readonly onRecheckBatch?: () => void;
  readonly canRecheckBatch?: boolean;
  readonly recheckBatchDisabledReason?: string | null;
  readonly canOpenBatchWorks?: boolean;
  readonly openBatchDisabledReason?: string | null;
  readonly onRetryJob?: (job: JobRowState) => void;
  readonly onPauseJob?: (job: JobRowState) => void;
  readonly onResumeJob?: (job: JobRowState) => void;
  readonly onCancelJob?: (job: JobRowState) => void;
  readonly onViewJobBatch?: (job: JobRowState) => void;
  readonly canControlJobs?: boolean;
  readonly controlDisabledReason?: string | null;
  readonly compact?: boolean;
  readonly className?: string;
}

export type JobsActivityPanelProps = SnapshotInputProps<ActivitySnapshot> &
  JobsActivityPanelBaseProps;

function mapStageMeter(meter: StageMeterView): StageMeterSnapshot {
  return {
    phase: meter.phase,
    unit: meter.unit,
    stageInstance: meter.stage_instance,
    completed: meter.completed,
    total: meter.total ?? null,
    totalKind: meter.total_kind,
    percent: meter.percent ?? null,
    ratePerSec: meter.rate_per_sec ?? null,
    etaSeconds: meter.eta_seconds ?? null,
    ...(meter.eta_kind !== undefined ? { etaKind: meter.eta_kind } : {}),
    etaBasis: meter.eta_basis,
    waitingReason: meter.waiting_reason,
    bytesRetried: meter.bytes_retried,
  };
}

function mapJobTarget(target: JobTargetRowState): JobTargetProgressSnapshot {
  return {
    targetKey: target.target_key,
    name: target.name,
    mediaKind: target.media_kind,
    directory: target.directory,
    ...(target.status !== undefined ? { status: target.status } : {}),
    phase: target.phase,
    unit: target.unit,
    completed: target.completed,
    total: target.total ?? null,
    totalKind: target.total_kind,
    percent: target.percent ?? null,
    ratePerSec: target.rate_per_sec ?? null,
    etaSeconds: target.eta_seconds ?? null,
    ...(target.eta_kind !== undefined ? { etaKind: target.eta_kind } : {}),
    etaBasis: target.eta_basis,
    waitingReason: target.waiting_reason,
    bytesRetried: target.bytes_retried,
    sealed: target.sealed,
    projected: target.projected,
    excluded: target.excluded,
    isStale: target.observation_stale,
    ...(target.awaiting_durable_reconcile !== undefined
      ? { awaitingDurableReconcile: target.awaiting_durable_reconcile }
      : {}),
    failureLabel: target.failure_label ?? null,
    stageMeters: target.stage_meters.map(mapStageMeter),
  };
}

function resolveJobActionFlag(primary: boolean, alias?: boolean): boolean {
  return alias !== undefined ? primary && alias : primary;
}

/**
 * Pure projection from Rust `JobRowState` to `@trove/components` `ProgressSnapshot`.
 * Performs ZERO rate or ETA calculation in JS.
 */
export function jobRowToProgressSnapshot(
  job: JobRowState,
  canControlJobs = true,
  controlDisabledReason?: string | null,
  hasRetryHandler = true,
): ProgressSnapshot {
  const targets = Object.values(job.targets).map(mapJobTarget);
  const primaryUnit = job.progress.stage_meters[0]?.unit ?? "bytes";
  const itemsStage = job.progress.stage_meters.find((m) => m.unit === "items");
  const supportsPause = resolveJobActionFlag(job.supports_pause, job.can_pause);
  const supportsResume = resolveJobActionFlag(job.supports_resume, job.can_resume);
  const supportsCancel = resolveJobActionFlag(job.supports_cancel, job.can_cancel);
  const supportsRetry = resolveJobActionFlag(job.supports_retry, job.can_retry);

  return {
    id: job.run_command_id,
    name: job.name,
    providerId: job.provider_id,
    ...(job.origin ? { origin: job.origin } : {}),
    state: job.progress.state,
    phase: job.progress.phase,
    unit: primaryUnit,
    completed: job.progress.completed,
    total: job.progress.total ?? null,
    totalKind: job.progress.total_kind,
    displayPercent: job.progress.display_percent ?? null,
    exactPercent: job.progress.exact_percent ?? null,
    ratePerSec: job.progress.rate_per_sec ?? null,
    itemsPerSec: itemsStage?.rate_per_sec ?? null,
    etaSeconds: job.progress.eta_seconds ?? null,
    ...(job.progress.eta_kind !== undefined ? { etaKind: job.progress.eta_kind } : {}),
    etaBasis: job.progress.eta_basis,
    ...(job.progress.observation_status !== undefined
      ? { observationStatus: job.progress.observation_status }
      : {}),
    waitingReason: job.progress.waiting_reason,
    isStale: job.progress.observation_stale,
    bytesRetried: job.progress.bytes_retried,
    targetsKnown: job.progress.targets_known,
    targetsDone: job.progress.targets_done,
    targetsFinal: job.progress.targets_final,
    stageMeters: job.progress.stage_meters.map(mapStageMeter),
    targets,
    hasMoreTargets: job.has_more_targets,
    errorId: job.error_id ?? null,
    capabilities: {
      canPause: canControlJobs && supportsPause,
      canResume: canControlJobs && supportsResume,
      canCancel: canControlJobs && supportsCancel,
      canRetry: canControlJobs && supportsRetry && hasRetryHandler,
      canViewBatch: true,
      disabledReasons: {
        pause: !canControlJobs
          ? (controlDisabledReason ?? "Job controls disabled")
          : "Pause unsupported for this job",
        resume: !canControlJobs
          ? (controlDisabledReason ?? "Job controls disabled")
          : "Resume unsupported for this job",
        cancel: !canControlJobs
          ? (controlDisabledReason ?? "Job controls disabled")
          : "Cancel unsupported for this job",
        retry: !canControlJobs
          ? (controlDisabledReason ?? "Job controls disabled")
          : "Retry unsupported for this job",
      },
    },
  };
}

export function JobsActivityPanel(props: JobsActivityPanelProps) {
  const {
    onIntent,
    connection,
    onOpenBatchWorks,
    onRecheckBatch,
    canRecheckBatch = true,
    recheckBatchDisabledReason,
    canOpenBatchWorks = true,
    openBatchDisabledReason,
    onRetryJob,
    onPauseJob,
    onResumeJob,
    onCancelJob,
    onViewJobBatch,
    canControlJobs = true,
    controlDisabledReason,
    compact = false,
    className,
  } = props;

  const snapshot = useSnapshotInput(props);

  if (snapshot.availability?.available === false) {
    const unavailableReason =
      snapshot.availability.message ??
      snapshot.last_error?.message ??
      "Management activity is unavailable in the current mode.";
    const reasonCode = snapshot.availability.reason_code ?? "backend_unavailable";
    const unavailableBadge: StatusBadgeKind =
      reasonCode === "unauthorized" || connection?.phase === "unauthorized"
        ? "Unauthorized"
        : reasonCode === "disconnected" || connection?.phase === "offline"
          ? "Offline"
          : "Unavailable";

    return (
      <section
        className={className ? `trove-panel ${className}` : "trove-panel"}
        aria-label="Import jobs and activity"
        data-testid="jobs-activity-unavailable"
        data-activity-available="false"
        data-unavailable-reason-code={reasonCode}
      >
        <header className="trove-panel-toolbar">
          <div className="trove-toolbar-group">
            <h2 className="trove-panel-title">Activity</h2>
            <StatusBadge status={unavailableBadge} />
          </div>
          <button
            type="button"
            className="trove-btn"
            disabled
            aria-disabled="true"
            data-testid="activity-refresh-button"
            title={unavailableReason}
          >
            Refresh
          </button>
        </header>
        <div
          className="trove-empty-state"
          role="status"
          data-testid="activity-unavailable-notice"
        >
          {unavailableReason}
        </div>
      </section>
    );
  }

  const hasStaleObservation = snapshot.jobs.some(
    (job) =>
      job.progress.observation_stale || job.progress.waiting_reason === "disconnected",
  );
  const connectionDisconnected =
    connection !== null &&
    connection !== undefined &&
    connection.phase !== "connected" &&
    connection.phase !== "connecting";

  const activeStatusFilter = snapshot.status_filter ?? null;
  const activeProviderFilter = snapshot.provider_filter ?? null;
  const activeOriginFilter = snapshot.origin_filter ?? null;

  const filterPresets: readonly {
    readonly id: string;
    readonly label: string;
    readonly status: string | null;
    readonly origin: string | null;
  }[] = [
    { id: "all", label: "All", status: null, origin: null },
    { id: "capture", label: "Captures", status: null, origin: "capture" },
    { id: "subscription", label: "Subscriptions", status: null, origin: "subscription" },
    { id: "running", label: "Running", status: "running", origin: null },
    { id: "failed", label: "Failed", status: "failed", origin: null },
  ];

  return (
    <section
      className={className ? `trove-panel ${className}` : "trove-panel"}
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
          onClick={() =>
            onIntent({
              kind: "load_jobs",
              status_filter: activeStatusFilter,
              provider_filter: activeProviderFilter,
              origin_filter: activeOriginFilter,
              reset: true,
            })
          }
        >
          {snapshot.loading ? "Refreshing…" : "Refresh"}
        </button>
      </header>

      <div
        className="trove-toolbar-group"
        role="toolbar"
        aria-label="Filter jobs"
        data-testid="activity-filter-bar"
      >
        {filterPresets.map((preset) => {
          const isSelected =
            activeStatusFilter === preset.status && activeOriginFilter === preset.origin;
          return (
            <button
              key={preset.id}
              type="button"
              className={isSelected ? "trove-btn trove-btn-primary" : "trove-btn trove-btn-quiet"}
              aria-pressed={isSelected}
              data-testid={`activity-filter-${preset.id}`}
              onClick={() =>
                onIntent({
                  kind: "load_jobs",
                  status_filter: preset.status,
                  provider_filter: activeProviderFilter,
                  origin_filter: preset.origin,
                  reset: true,
                })
              }
            >
              {preset.label}
            </button>
          );
        })}
      </div>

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
        <div className="trove-banner" data-tone="error" role="alert">
          <span>{snapshot.last_error.message}</span>
          {snapshot.last_error.error_id && (
            <span className="trove-error-id">{snapshot.last_error.error_id}</span>
          )}
        </div>
      )}

      {snapshot.view_this_batch && (
        <BatchSummaryCard
          batch={snapshot.view_this_batch}
          onClose={() => onIntent({ kind: "close_view_this_batch" })}
          onRecheck={
            onRecheckBatch ??
            (() => onIntent({ kind: "recheck_batch_local_visibility" }))
          }
          onLoadMore={() => onIntent({ kind: "load_next_batch_results_page" })}
          canRecheck={canRecheckBatch}
          {...(recheckBatchDisabledReason !== undefined
            ? { recheckDisabledReason: recheckBatchDisabledReason }
            : {})}
          canOpenBatchWorks={canOpenBatchWorks}
          {...(openBatchDisabledReason !== undefined
            ? { openBatchDisabledReason }
            : {})}
          {...(onOpenBatchWorks ? { onOpenBatchWorks } : {})}
        />
      )}

      {snapshot.jobs.length === 0 ? (
        <EmptyState
          kind="empty"
          title="No jobs yet"
          description="Import jobs and subscription runs for this workspace appear here."
        />
      ) : (
        <div style={{ display: "flex", flexDirection: "column", gap: "8px" }}>
          {snapshot.jobs.map((job) => {
            const supportsPause = resolveJobActionFlag(job.supports_pause, job.can_pause);
            const supportsResume = resolveJobActionFlag(job.supports_resume, job.can_resume);
            const supportsCancel = resolveJobActionFlag(job.supports_cancel, job.can_cancel);
            const supportsRetry = resolveJobActionFlag(job.supports_retry, job.can_retry);
            return (
              <ProgressRow
                key={`${job.node_id}::${job.workspace_id}::${job.namespace}::${job.run_command_id}`}
                snapshot={jobRowToProgressSnapshot(
                  job,
                  canControlJobs,
                  controlDisabledReason,
                  Boolean(onRetryJob),
                )}
                expanded={job.expanded}
                compact={compact}
                onToggleExpand={(expanded) =>
                  onIntent({
                    kind: "set_job_expanded",
                    run_command_id: job.run_command_id,
                    expanded,
                  })
                }
                onLoadMoreTargets={() =>
                  onIntent({ kind: "load_more_targets", run_command_id: job.run_command_id })
                }
                {...(supportsPause
                  ? {
                      onPause: () =>
                        onPauseJob
                          ? onPauseJob(job)
                          : onIntent({ kind: "pause_job", run_command_id: job.run_command_id }),
                    }
                  : {})}
                {...(supportsResume
                  ? {
                      onResume: () =>
                        onResumeJob
                          ? onResumeJob(job)
                          : onIntent({ kind: "resume_job", run_command_id: job.run_command_id }),
                    }
                  : {})}
                {...(supportsCancel
                  ? {
                      onCancel: () =>
                        onCancelJob
                          ? onCancelJob(job)
                          : onIntent({ kind: "cancel_job", run_command_id: job.run_command_id }),
                    }
                  : {})}
                {...(supportsRetry && onRetryJob
                  ? {
                      onRetry: () => onRetryJob(job),
                    }
                  : {})}
                onViewBatch={() =>
                  onViewJobBatch
                    ? onViewJobBatch(job)
                    : onIntent({ kind: "open_view_this_batch", run_command_id: job.run_command_id })
                }
              />
            );
          })}
        </div>
      )}

      {snapshot.has_more && (
        <button
          type="button"
          className="trove-btn"
          data-testid="activity-load-more-jobs"
          onClick={() =>
            onIntent({
              kind: "load_jobs",
              status_filter: activeStatusFilter,
              provider_filter: activeProviderFilter,
              origin_filter: activeOriginFilter,
              reset: false,
            })
          }
        >
          Load more jobs
        </button>
      )}
    </section>
  );
}
