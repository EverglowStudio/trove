import { CapabilityButton, describeRating100, StatusBadge } from "@trove/components";
import type { ConnectionSyncStatus } from "@trove/components";
import { generateUuidV7 } from "./format.ts";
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
  readonly undoInFlight?: boolean;
  readonly resolveEntityTitle?: (entityId: string) => string | null;
  readonly createCommandId?: () => string;
  readonly syncStatus?: ConnectionSyncStatus;
  readonly className?: string;
}

export type ActionBarPanelProps = SnapshotInputProps<ActionCenterSnapshot> & ActionBarPanelBaseProps;

const UUID_PATTERN =
  /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

const ACTION_KEY_LABELS: Readonly<Record<string, string>> = {
  "work.rate": "Rate Work",
  "work.clearRating": "Clear Rating",
  "work.clear_rating": "Clear Rating",
  "work.undoRating": "Undo Rating",
  "work.undo_rating": "Undo Rating",
  "work.open": "Open",
  "work.openMedia": "Open Media",
  "work.open_media": "Open Media",
  "work.preview": "Preview",
  "work.inspect": "Inspect",
  "work.delete": "Delete",
  "work.tag": "Tag Work",
  "item.open": "Open",
  "item.preview": "Preview",
  "item.inspect": "Inspect",
  "media.open": "Open Media",
  "media.preview": "Preview",
  "view.open": "Open View",
  "view.refresh": "Refresh",
  "job.viewResults": "View Results",
  "subscription.viewRuns": "View Runs",
};

const FIELD_KEY_LABELS: Readonly<Record<string, string>> = {
  "work.title": "Title",
  "work.rating100": "Rating",
  "work.rating": "Rating",
  "work.latestImport": "Imported",
  "work.importedAt": "Imported",
  "work.imported_at": "Imported",
  "work.importDay": "Import Date",
  "work.createdAt": "Created",
  "work.updatedAt": "Updated",
  "work.source": "Source",
  "work.sourceProvider": "Source",
  "work.mediaCount": "Media Items",
  "work.size": "Size",
  "work.durationMs": "Duration",
  "work.hasVideo": "Video",
  "work.tags": "Tags",
  "work.author": "Creator",
  "file.title": "File Name",
  "file.size": "File Size",
  "file.mimeType": "Media Type",
  "file.mediaType": "Media Type",
  "file.durationMs": "Duration",
  "dir.name": "Folder",
};

function titleCaseSegment(raw: string): string {
  const spaced = raw
    .replace(/([a-z0-9])([A-Z])/g, "$1 $2")
    .replace(/[_-]+/g, " ")
    .trim();
  if (!spaced) return raw;
  return spaced
    .split(/\s+/)
    .map((part) => (part.length > 0 ? part[0]!.toUpperCase() + part.slice(1) : part))
    .join(" ");
}

/** Return true when `value` looks like an opaque 36-character UUID. */
export function isUuidLike(value: string | null | undefined): boolean {
  if (!value) return false;
  return UUID_PATTERN.test(value.trim());
}

/** Convert an internal dotted action key (e.g. `work.rate`) into a clean user-facing label. */
export function humanizeActionKey(key: string): string {
  const mapped = ACTION_KEY_LABELS[key];
  if (mapped) return mapped;
  const tail = key.includes(".") ? key.slice(key.indexOf(".") + 1) : key;
  return titleCaseSegment(tail);
}

/** Convert an internal dotted metadata field key (e.g. `work.latestImport`) into a clean label. */
export function humanizeFieldKey(key: string): string {
  const mapped = FIELD_KEY_LABELS[key];
  if (mapped) return mapped;
  const tail = key.includes(".") ? key.slice(key.indexOf(".") + 1) : key;
  return titleCaseSegment(tail);
}

/** Resolve a safe human-readable entity title, never leaking raw UUIDs or internal IDs. */
function formatOptionalEntityTitle(
  entityId: string | null | undefined,
  resolveEntityTitle?: (entityId: string) => string | null,
): string | null {
  if (!entityId) return null;
  const title = resolveEntityTitle?.(entityId)?.trim();
  if (title && !isUuidLike(title)) {
    return title;
  }
  return null;
}

type UndoBlockState = "ready" | "in_flight" | "awaiting_reconcile" | "read_only";

function resolveUndoBlockState(
  commands: readonly ActionRecord[],
  readOnlyCeiling: boolean,
  undoInFlightOverride?: boolean,
): UndoBlockState {
  if (undoInFlightOverride === true) return "in_flight";
  let awaitingReconcile = false;
  for (const c of commands) {
    const isUndo =
      c.undo_of_command_id != null ||
      c.action_key === "work.undoRating" ||
      c.action_key === "work.undo_rating";
    if (!isUndo) continue;
    if (c.status.status === "queued" || c.status.status === "pending") {
      return "in_flight";
    }
    if (c.status.status === "unknown_awaiting_reconcile") {
      awaitingReconcile = true;
    }
  }
  if (awaitingReconcile) return "awaiting_reconcile";
  if (readOnlyCeiling) return "read_only";
  return "ready";
}

export function ActionBarPanel(props: ActionBarPanelProps) {
  const {
    onIntent,
    actions = [],
    onRunAction,
    onReloadConflict,
    onUndo,
    undoInFlight,
    resolveEntityTitle,
    createCommandId = generateUuidV7,
    syncStatus,
    className,
  } = props;

  const snapshot = useSnapshotInput(props);
  const allCommands = Object.values(snapshot.commands ?? {});
  const undoBlockState = resolveUndoBlockState(
    allCommands,
    Boolean(snapshot.read_only_ceiling),
    undoInFlight,
  );
  const isUndoDisabled = undoBlockState !== "ready";
  const undoDisabledReason =
    undoBlockState === "in_flight"
      ? "Undo command already in flight"
      : undoBlockState === "awaiting_reconcile"
        ? "Previous undo outcome is awaiting reconciliation"
        : undoBlockState === "read_only"
          ? "Read-only ceiling active"
          : null;
  const pendingCommands = allCommands.filter(
    (c) => c.status.status === "queued" || c.status.status === "pending",
  );
  const uncertainCommands = allCommands.filter(
    (c) => c.status.status === "unknown_awaiting_reconcile",
  );

  // Deduplicate conflicts targeting the same entity so repeated OCC failures never stack identical red banners.
  const rawConflictCommands = allCommands.filter(
    (c) =>
      c.status.status === "failed" &&
      (c.status.error.code === "conflict" || c.status.error.code === "version_changed"),
  );
  const conflictByTarget = new Map<string, ActionRecord>();
  for (const record of rawConflictCommands) {
    const key = record.target_entity_id || record.command_id;
    const prev = conflictByTarget.get(key);
    if (!prev || record.updated_at_ms >= prev.updated_at_ms) {
      conflictByTarget.set(key, record);
    }
  }
  const conflictCommands = Array.from(conflictByTarget.values());

  const otherFailures = allCommands.filter(
    (c) =>
      c.status.status === "failed" &&
      c.status.error.code !== "conflict" &&
      c.status.error.code !== "version_changed",
  );

  const undo = snapshot.latest_undo ?? null;
  const hasToolbarItems =
    actions.length > 0 ||
    Boolean(syncStatus) ||
    pendingCommands.length > 0 ||
    uncertainCommands.length > 0;
  const hasBanners =
    Boolean(undo) || conflictCommands.length > 0 || otherFailures.length > 0;

  if (!hasToolbarItems && !hasBanners) {
    return null;
  }

  const undoTitle = undo ? formatOptionalEntityTitle(undo.work_id, resolveEntityTitle) : null;

  return (
    <section
      className={className ? `trove-panel ${className}` : "trove-panel"}
      aria-label="Action bar"
      data-testid="action-bar-panel"
    >
      {hasToolbarItems && (
        <div className="trove-toolbar-group">
          {actions.map((action) => (
            <CapabilityButton
              key={action.key}
              allowed={action.enabled}
              disabledReason={action.disabled_reason ?? null}
              data-action-key={action.key}
              onClick={() => onRunAction?.(action)}
            >
              {humanizeActionKey(action.key)}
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
      )}

      {undo && (
        <div className="trove-banner" data-tone="accent" role="status" data-testid="rating-undo-toast">
          <span>
            {undoTitle ? `Rating updated — ${undoTitle}` : "Rating updated"}
            {undo.retain_playback ? " · Playback kept" : ""} · Restore{" "}
            {describeRating100(undo.restore_rating100).label}
          </span>
          <button
            type="button"
            className="trove-btn trove-btn-primary"
            disabled={isUndoDisabled}
            aria-disabled={isUndoDisabled || undefined}
            aria-busy={
              undoBlockState === "in_flight" || undoBlockState === "awaiting_reconcile"
                ? true
                : undefined
            }
            title={undoDisabledReason ?? undefined}
            data-disabled-reason={undoDisabledReason ?? undefined}
            data-testid="rating-undo-button"
            onClick={() => {
              if (isUndoDisabled) return;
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
            {undoBlockState === "in_flight"
              ? "Undoing…"
              : undoBlockState === "awaiting_reconcile"
                ? "Awaiting reconcile…"
                : "Undo"}
          </button>
        </div>
      )}

      {conflictCommands.map((record) => {
        const message =
          record.status.status === "failed" ? record.status.error.message : "Version conflict";
        const actionLabel = humanizeActionKey(record.action_key);
        const targetTitle = formatOptionalEntityTitle(
          record.target_entity_id,
          resolveEntityTitle,
        );
        return (
          <div
            key={record.command_id}
            className="trove-banner"
            data-tone="error"
            role="alert"
            data-testid="action-conflict-banner"
            data-action-key={record.action_key}
          >
            <span>
              {actionLabel} conflict{targetTitle ? ` for ${targetTitle}` : ""}: {message}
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
        const actionLabel = humanizeActionKey(record.action_key);
        const targetTitle = formatOptionalEntityTitle(
          record.target_entity_id,
          resolveEntityTitle,
        );
        return (
          <div
            key={record.command_id}
            className="trove-banner"
            data-tone="error"
            role="alert"
            data-action-key={record.action_key}
          >
            <span>
              {actionLabel} failed{targetTitle ? ` for ${targetTitle}` : ""}:{" "}
              {record.status.error.message}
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
