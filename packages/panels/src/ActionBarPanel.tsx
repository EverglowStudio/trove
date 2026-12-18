import { CapabilityButton, describeRating100, StatusBadge } from "@trove/components";
import type { ConnectionSyncStatus } from "@trove/components";
import { normalizeItemVersion, normalizeUndoToken } from "./types.ts";
import type {
  ActionCenterSnapshot,
  ActionIntent,
  ActionRecord,
  AvailableAction,
  UndoToken,
} from "./types.ts";
import { useSnapshotInput } from "./useSnapshotInput.ts";
import type { SnapshotInputProps } from "./useSnapshotInput.ts";

export interface ActionBarPanelBaseProps {
  readonly onIntent: (intent: ActionIntent) => void;
  readonly actions?: readonly AvailableAction[];
  readonly onRunAction?: (action: AvailableAction) => void;
  readonly onReloadConflict?: (record: ActionRecord) => void;
  readonly onUndo?: (token: UndoToken) => void;
  readonly createCommandId?: () => string;
  readonly syncStatus?: ConnectionSyncStatus;
  readonly className?: string;
}

export type ActionBarPanelProps = SnapshotInputProps<ActionCenterSnapshot> & ActionBarPanelBaseProps;

function defaultCommandId(): string {
  return `cmd-${Date.now()}-${Math.random().toString(36).slice(2, 10)}`;
}

export function ActionBarPanel(props: ActionBarPanelProps) {
  const {
    onIntent,
    actions = [],
    onRunAction,
    onReloadConflict,
    onUndo,
    createCommandId = defaultCommandId,
    syncStatus,
    className,
  } = props;

  const snapshot = useSnapshotInput(props);
  const allCommands = Object.values(snapshot.commands ?? {});
  const pendingCommands = allCommands.filter(
    (c) => c.status.status === "queued" || c.status.status === "pending",
  );
  const uncertainCommands = allCommands.filter(
    (c) => c.status.status === "unknown_awaiting_reconcile",
  );
  const conflictCommands = allCommands.filter(
    (c) =>
      c.status.status === "failed" &&
      (c.status.error.code === "conflict" || c.status.error.code === "version_changed"),
  );
  const otherFailures = allCommands.filter(
    (c) =>
      c.status.status === "failed" &&
      c.status.error.code !== "conflict" &&
      c.status.error.code !== "version_changed",
  );

  const undo = snapshot.latest_undo ?? null;

  return (
    <section
      className={className ? `trove-panel ${className}` : "trove-panel"}
      aria-label="Action bar"
      data-testid="action-bar-panel"
    >
      <div className="trove-toolbar-group">
        {actions.map((action) => (
          <CapabilityButton
            key={action.key}
            allowed={action.enabled}
            disabledReason={action.disabled_reason ?? null}
            data-action-key={action.key}
            onClick={() => onRunAction?.(action)}
          >
            {action.key}
          </CapabilityButton>
        ))}

        {syncStatus && <StatusBadge status={syncStatus} />}

        {pendingCommands.length > 0 && (
          <span className="trove-badge" data-tone="accent" data-testid="action-pending-badge">
            {pendingCommands.length} pending
          </span>
        )}

        {uncertainCommands.length > 0 && (
          <span className="trove-toolbar-group" data-testid="action-uncertain-badge">
            <span className="trove-badge" data-tone="warning">
              {uncertainCommands.length} awaiting verification
            </span>
            <button
              type="button"
              className="trove-btn"
              onClick={() => onIntent({ kind: "reconcile_pending" })}
            >
              Reconcile
            </button>
          </span>
        )}
      </div>

      {undo && (
        <div className="trove-banner" data-tone="accent" role="status" data-testid="rating-undo-toast">
          <span>
            Rating updated for {undo.work_id}
            {undo.retain_playback ? " (playback kept)" : ""} · Restore{" "}
            {describeRating100(undo.restore_rating100).label}
          </span>
          <button
            type="button"
            className="trove-btn trove-btn-primary"
            data-testid="rating-undo-button"
            onClick={() => {
              const normalizedUndo = normalizeUndoToken(undo);
              if (onUndo) {
                onUndo(normalizedUndo);
              } else {
                onIntent({
                  kind: "dispatch_undo",
                  new_command_id: createCommandId(),
                  undo_token: normalizedUndo,
                });
              }
            }}
          >
            Undo
          </button>
        </div>
      )}

      {conflictCommands.map((record) => {
        const message =
          record.status.status === "failed" ? record.status.error.message : "Version conflict";
        return (
          <div
            key={record.command_id}
            className="trove-banner"
            data-tone="error"
            role="alert"
            data-testid="action-conflict-banner"
          >
            <span>
              Conflict on {record.action_key} ({record.target_entity_id}): {message}
            </span>
            <div className="trove-toolbar-group">
              {onReloadConflict && (
                <button
                  type="button"
                  className="trove-btn trove-btn-primary"
                  data-testid="action-conflict-reload"
                  onClick={() =>
                    onReloadConflict({
                      ...record,
                      frozen: {
                        ...record.frozen,
                        ...(record.frozen.expected_version !== undefined
                          ? {
                              expected_version:
                                record.frozen.expected_version === null
                                  ? null
                                  : normalizeItemVersion(record.frozen.expected_version),
                            }
                          : {}),
                      },
                    })
                  }
                >
                  Reload latest
                </button>
              )}
              <button
                type="button"
                className="trove-btn trove-btn-quiet"
                onClick={() =>
                  onIntent({ kind: "dismiss_settled", command_id: record.command_id })
                }
              >
                Dismiss
              </button>
            </div>
          </div>
        );
      })}

      {otherFailures.map((record) => {
        if (record.status.status !== "failed") return null;
        return (
          <div key={record.command_id} className="trove-banner" data-tone="error" role="alert">
            <span>
              {record.action_key} failed: {record.status.error.message}
            </span>
            <button
              type="button"
              className="trove-btn trove-btn-quiet"
              onClick={() => onIntent({ kind: "dismiss_settled", command_id: record.command_id })}
            >
              Dismiss
            </button>
          </div>
        );
      })}
    </section>
  );
}
