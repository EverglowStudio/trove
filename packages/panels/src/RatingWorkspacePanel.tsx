import { useState } from "react";
import {
  connectionPhaseToStatus,
  StatusBadge,
  syncCommitStateToStatus,
} from "@trove/components";
import type { ConnectionSyncStatus, StarRating, StoreAdapter } from "@trove/components";
import { ActionBarPanel } from "./ActionBarPanel.tsx";
import { InspectorPanel } from "./InspectorPanel.tsx";
import { JobsActivityPanel } from "./JobsActivityPanel.tsx";
import type {
  ActionCenterSnapshot,
  ActionIntent,
  ActionRecord,
  ActivityIntent,
  ActivitySnapshot,
  AvailableAction,
  ConnectionSnapshot,
  InspectorIntent,
  InspectorMemberSummary,
  InspectorSnapshot,
  ItemVersion,
  JobRowState,
  ViewEditorIntent,
  ViewEditorSnapshot,
  ViewIntent,
  ViewRow,
  ViewSessionSnapshot,
  ViewThisBatchState,
} from "./types.ts";
import { useSnapshotInput } from "./useSnapshotInput.ts";
import { ViewBrowserPanel } from "./ViewBrowserPanel.tsx";
import { ViewEditorPanel } from "./ViewEditorPanel.tsx";

export type RatingFilterMode = "all" | "unrated" | "rated" | "min_4_stars";

export interface RatingWorkspacePanelProps {
  readonly view: ViewSessionSnapshot | StoreAdapter<ViewSessionSnapshot>;
  readonly inspector: InspectorSnapshot | StoreAdapter<InspectorSnapshot>;
  readonly actions: ActionCenterSnapshot | StoreAdapter<ActionCenterSnapshot>;
  readonly activity: ActivitySnapshot | StoreAdapter<ActivitySnapshot>;
  readonly connection?: ConnectionSnapshot | StoreAdapter<ConnectionSnapshot> | null;
  readonly editor?: ViewEditorSnapshot | StoreAdapter<ViewEditorSnapshot> | null;

  readonly onViewIntent: (intent: ViewIntent) => void;
  readonly onInspectorIntent: (intent: InspectorIntent) => void;
  readonly onActionIntent: (intent: ActionIntent) => void;
  readonly onActivityIntent: (intent: ActivityIntent) => void;
  readonly onEditorIntent?: (intent: ViewEditorIntent) => void;

  readonly activeRatingFilter?: RatingFilterMode;
  readonly onRatingFilterChange?: (filter: RatingFilterMode) => void;

  readonly onRateWork?: (
    workId: string,
    stars: StarRating,
    expectedVersion?: ItemVersion | null,
  ) => void;
  readonly onClearWorkRating?: (
    workId: string,
    expectedVersion?: ItemVersion | null,
  ) => void;
  readonly onOpenMedia?: (row: ViewRow) => void;
  readonly onOpenMember?: (member: InspectorMemberSummary) => void;
  readonly onReloadConflict?: (record: ActionRecord) => void;
  readonly onOpenBatchWorks?: (
    workIds: readonly string[],
    fileIds: readonly string[],
    batch: ViewThisBatchState,
  ) => void;
  readonly onRetryJob?: (job: JobRowState) => void;
  readonly onOpenViewEditor?: () => void;

  readonly canWriteRating?: boolean;
  readonly writeDisabledReason?: string | null;
  readonly canControlJobs?: boolean;
  readonly controlDisabledReason?: string | null;
  readonly toolbarActions?: readonly AvailableAction[];
  readonly onRunToolbarAction?: (action: AvailableAction) => void;
  readonly compact?: boolean;
  readonly defaultShowActivity?: boolean;
  readonly className?: string;
}

function isStoreAdapter<T>(value: T | StoreAdapter<T>): value is StoreAdapter<T> {
  return (
    typeof value === "object" &&
    value !== null &&
    "getSnapshot" in value &&
    "subscribe" in value &&
    typeof (value as StoreAdapter<T>).getSnapshot === "function" &&
    typeof (value as StoreAdapter<T>).subscribe === "function"
  );
}

function toSnapshotProps<T>(value: T | StoreAdapter<T>) {
  return isStoreAdapter(value)
    ? ({ store: value } as const)
    : ({ snapshot: value } as const);
}

function latestSyncStatus(connection: ConnectionSnapshot | null): ConnectionSyncStatus | undefined {
  if (!connection) return undefined;
  const commits = Object.values(connection.sync_commits);
  if (commits.length > 0) {
    commits.sort((a, b) => b.updated_at_ms - a.updated_at_ms);
    const newest = commits[0];
    if (newest) {
      return syncCommitStateToStatus(newest.state.state);
    }
  }
  return connectionPhaseToStatus(connection.phase);
}

const FILTER_OPTIONS: ReadonlyArray<{ readonly id: RatingFilterMode; readonly label: string }> = [
  { id: "all", label: "All" },
  { id: "unrated", label: "Unrated" },
  { id: "rated", label: "Rated" },
  { id: "min_4_stars", label: "4★+" },
];

/**
 * Composed rating-focused workspace shared directly between Web (`apps/web`)
 * and Chrome Extension SidePanel. Strictly snapshot-driven with zero WASM imports.
 */
export function RatingWorkspacePanel({
  view,
  inspector,
  actions,
  activity,
  connection = null,
  editor = null,
  onViewIntent,
  onInspectorIntent,
  onActionIntent,
  onActivityIntent,
  onEditorIntent,
  activeRatingFilter = "all",
  onRatingFilterChange,
  onRateWork,
  onClearWorkRating,
  onOpenMedia,
  onOpenMember,
  onReloadConflict,
  onOpenBatchWorks,
  onRetryJob,
  onOpenViewEditor,
  canWriteRating = true,
  writeDisabledReason,
  canControlJobs = true,
  controlDisabledReason,
  toolbarActions,
  onRunToolbarAction,
  compact = false,
  defaultShowActivity = true,
  className,
}: RatingWorkspacePanelProps) {
  const [showActivity, setShowActivity] = useState(defaultShowActivity);

  const connectionSnapshot = useSnapshotInput<ConnectionSnapshot | null>(
    connection === null ? { snapshot: null } : toSnapshotProps(connection),
  );
  const activitySnapshot = useSnapshotInput<ActivitySnapshot>(toSnapshotProps(activity));

  const syncStatus = latestSyncStatus(connectionSnapshot);

  return (
    <div
      className={className ? `trove-panel ${className}` : "trove-panel"}
      data-testid="rating-workspace-panel"
      data-compact={compact ? "true" : "false"}
    >
      <header className="trove-panel-toolbar">
        <div className="trove-toolbar-group" role="tablist" aria-label="Rating filter">
          {FILTER_OPTIONS.map((opt) => (
            <button
              key={opt.id}
              type="button"
              role="tab"
              aria-selected={activeRatingFilter === opt.id}
              className={
                activeRatingFilter === opt.id ? "trove-btn trove-btn-primary" : "trove-btn"
              }
              data-rating-filter={opt.id}
              onClick={() => onRatingFilterChange?.(opt.id)}
            >
              {opt.label}
            </button>
          ))}
        </div>

        <div className="trove-toolbar-group">
          {connectionSnapshot && (
            <StatusBadge status={connectionPhaseToStatus(connectionSnapshot.phase)} />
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
            Jobs ({activitySnapshot.badge.active_count})
          </button>
        </div>
      </header>

      <ActionBarPanel
        {...toSnapshotProps(actions)}
        onIntent={onActionIntent}
        {...(toolbarActions ? { actions: toolbarActions } : {})}
        {...(onRunToolbarAction ? { onRunAction: onRunToolbarAction } : {})}
        {...(onReloadConflict ? { onReloadConflict } : {})}
        {...(syncStatus ? { syncStatus } : {})}
      />

      {editor && onEditorIntent && (
        <ViewEditorPanel {...toSnapshotProps(editor)} onIntent={onEditorIntent} />
      )}

      <div className="trove-rating-workspace" data-compact={compact ? "true" : "false"}>
        <ViewBrowserPanel
          {...toSnapshotProps(view)}
          onIntent={onViewIntent}
          canRate={canWriteRating}
          {...(writeDisabledReason !== undefined ? { rateDisabledReason: writeDisabledReason } : {})}
          onRateRow={(row, stars) => {
            if (row.work_id) onRateWork?.(row.work_id, stars);
          }}
          onClearRowRating={(row) => {
            if (row.work_id) onClearWorkRating?.(row.work_id);
          }}
          {...(onOpenMedia ? { onOpenMedia } : {})}
          {...(onOpenViewEditor ? { onOpenViewEditor } : {})}
        />

        <InspectorPanel
          {...toSnapshotProps(inspector)}
          onIntent={onInspectorIntent}
          {...(onRateWork ? { onRateWork } : {})}
          {...(onClearWorkRating ? { onClearWorkRating } : {})}
          {...(onOpenMember ? { onOpenMember } : {})}
          canWriteRating={canWriteRating}
          {...(writeDisabledReason !== undefined ? { writeDisabledReason } : {})}
        />
      </div>

      {showActivity && (
        <JobsActivityPanel
          snapshot={activitySnapshot}
          onIntent={onActivityIntent}
          connection={connectionSnapshot}
          {...(onOpenBatchWorks ? { onOpenBatchWorks } : {})}
          {...(onRetryJob ? { onRetryJob } : {})}
          canControlJobs={canControlJobs}
          {...(controlDisabledReason !== undefined ? { controlDisabledReason } : {})}
          compact={compact}
        />
      )}
    </div>
  );
}
