import { CapabilityButton } from "@trove/components";
import type { ViewThisBatchState } from "./types.ts";

export interface BatchSummaryCardProps {
  readonly batch: ViewThisBatchState;
  readonly onClose: () => void;
  readonly onRecheck?: () => void;
  readonly onLoadMore?: () => void;
  readonly onOpenBatchWorks?: (
    workIds: readonly string[],
    fileIds: readonly string[],
    batch: ViewThisBatchState,
  ) => void;
  readonly canRecheck?: boolean;
  readonly recheckDisabledReason?: string | null;
  readonly canOpenBatchWorks?: boolean;
  readonly openBatchDisabledReason?: string | null;
  readonly openBatchLabel?: string;
  readonly className?: string;
}

/**
 * Resolve authoritative distinct imported File count (never collapsed with Work count).
 */
export function resolveDistinctBatchFileCount(batch: ViewThisBatchState): number {
  return batch.has_authoritative_summary
    ? Math.max(batch.imported_file_total, batch.imported_file_ids.length)
    : batch.imported_file_ids.length;
}

/**
 * Resolve authoritative distinct imported Work count (strictly separate from File count).
 */
export function resolveDistinctBatchWorkCount(batch: ViewThisBatchState): number {
  return batch.has_authoritative_summary
    ? Math.max(batch.imported_work_total, batch.imported_work_ids.length)
    : batch.imported_work_ids.length;
}

function batchStatusTone(status: ViewThisBatchState["status"]): "success" | "error" | "warning" | "neutral" {
  switch (status) {
    case "ready":
      return "success";
    case "results_expired":
    case "missing_mapping":
      return "error";
    case "sync_lag":
    case "unowned":
      return "warning";
    case "loading":
    case "empty":
      return "neutral";
  }
}

/**
 * Pure shared "View This Batch" summary card consumed by Chrome Extension, Web,
 * and Electron hosts. Strictly separates distinct File vs Work counts and renders
 * explicit contextual guidance for SyncLag, ResultsExpired, Unowned, and MissingMapping.
 */
export function BatchSummaryCard({
  batch,
  onClose,
  onRecheck,
  onLoadMore,
  onOpenBatchWorks,
  canRecheck = true,
  recheckDisabledReason = null,
  canOpenBatchWorks = true,
  openBatchDisabledReason = null,
  openBatchLabel,
  className,
}: BatchSummaryCardProps) {
  const distinctFiles = resolveDistinctBatchFileCount(batch);
  const distinctWorks = resolveDistinctBatchWorkCount(batch);
  const resolvedOpenLabel =
    openBatchLabel ??
    `Open ${distinctWorks} imported ${distinctWorks === 1 ? "Work" : "Works"} in library`;

  return (
    <section
      className={className ? `trove-batch-summary ${className}` : "trove-batch-summary"}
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
            data-tone={batchStatusTone(batch.status)}
          >
            {batch.status}
          </span>
        </div>
        <button
          type="button"
          className="trove-btn trove-btn-quiet"
          aria-label="Close batch summary"
          data-testid="batch-close-button"
          onClick={onClose}
        >
          ×
        </button>
      </header>

      {/* Distinct File count vs Distinct Work count MUST stay strictly separate */}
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

      {batch.status === "loading" && (
        <div className="trove-banner" data-tone="accent" role="status" data-testid="batch-loading-notice">
          <span>Loading batch receipt records…</span>
        </div>
      )}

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
          {onRecheck && (
            <CapabilityButton
              allowed={canRecheck}
              disabledReason={recheckDisabledReason ?? "Rechecking local batch sync is unavailable"}
              data-testid="batch-recheck-sync-button"
              onClick={onRecheck}
            >
              Recheck local sync
            </CapabilityButton>
          )}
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
          {onRecheck && (
            <CapabilityButton
              allowed={canRecheck}
              disabledReason={recheckDisabledReason ?? "Rechecking batch Work bindings is unavailable"}
              data-testid="batch-recheck-unowned-button"
              onClick={onRecheck}
            >
              Recheck Works
            </CapabilityButton>
          )}
        </div>
      )}

      {batch.status === "missing_mapping" && (
        <div
          className="trove-banner"
          data-tone="error"
          role="alert"
          data-testid="batch-missing-mapping-notice"
        >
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
          <CapabilityButton
            allowed={canOpenBatchWorks}
            disabledReason={openBatchDisabledReason ?? "Opening batch in library is unavailable"}
            variant="primary"
            data-testid="batch-open-works-button"
            onClick={() =>
              onOpenBatchWorks(batch.imported_work_ids, batch.imported_file_ids, batch)
            }
          >
            {resolvedOpenLabel}
          </CapabilityButton>
        )}
        {batch.has_more && onLoadMore && (
          <button
            type="button"
            className="trove-btn"
            data-testid="batch-load-more-button"
            onClick={onLoadMore}
          >
            Load more results
          </button>
        )}
      </div>
    </section>
  );
}
