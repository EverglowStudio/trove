import type { ReactNode } from "react";
import { describeRating100, EmptyState, RatingControl } from "@trove/components";
import type { StarRating } from "@trove/components";
import { normalizeItemVersion, normalizeUndoToken } from "./types.ts";
import type {
  ActionCenterSnapshot,
  ActionRecord,
  DisambiguationState,
  InspectorDetail,
  InspectorIntent,
  InspectorMemberSummary,
  InspectorRelation,
  InspectorSnapshot,
  ItemVersion,
  UndoToken,
} from "./types.ts";
import { useSnapshotInput } from "./useSnapshotInput.ts";
import type { SnapshotInputProps } from "./useSnapshotInput.ts";

export interface InspectorPanelBaseProps {
  readonly onIntent: (intent: InspectorIntent) => void;
  readonly onRateWork?: (
    workId: string,
    stars: StarRating,
    expectedVersion?: ItemVersion | null,
  ) => void;
  readonly onClearWorkRating?: (
    workId: string,
    expectedVersion?: ItemVersion | null,
  ) => void;
  readonly onOpenMember?: (member: InspectorMemberSummary) => void;
  readonly onSelectRelation?: (relation: InspectorRelation) => void;
  readonly actionCenter?: ActionCenterSnapshot | null;
  readonly latestUndo?: UndoToken | null;
  readonly undoInFlight?: boolean;
  readonly onUndo?: (token: UndoToken) => void;
  readonly highlightedMemberIds?: readonly string[];
  readonly conflictMessage?: string | null;
  readonly onReloadConflict?: () => void;
  readonly canWriteRating?: boolean;
  readonly writeDisabledReason?: string | null;
  readonly pendingRating?: boolean;
  readonly renderThumbnail?: (detail: InspectorDetail) => ReactNode;
  readonly className?: string;
}

export type InspectorPanelProps = SnapshotInputProps<InspectorSnapshot> & InspectorPanelBaseProps;

type InspectorUndoBlockState = "ready" | "in_flight" | "awaiting_reconcile" | "read_only";

function resolveInspectorUndoBlockState(
  commands: readonly ActionRecord[],
  readOnly: boolean,
  undoInFlightOverride?: boolean,
): InspectorUndoBlockState {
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
  if (readOnly) return "read_only";
  return "ready";
}

function resolvedWorkId(disambiguation: DisambiguationState): string | null {
  if (disambiguation.kind === "single_work") return disambiguation.work_id;
  if (disambiguation.kind === "ambiguous_multi_work") {
    return disambiguation.chosen_work_id ?? null;
  }
  return null;
}

function humanizeRatingReason(code: string | null | undefined): string | null {
  switch (code) {
    case "select_work_to_disambiguate":
      return "Select a specific Work below before rating";
    case "orphan_file_no_work":
      return "Orphan file (preview only) — cannot be rated without a Work binding";
    case "rating100_locked":
      return "Rating field is locked";
    case "not_a_work":
      return "Selected entity is not a Work";
    case "no_selection":
      return "Select an item to inspect";
    default:
      return code ?? null;
  }
}

export function InspectorPanel(props: InspectorPanelProps) {
  const {
    onIntent,
    onRateWork,
    onClearWorkRating,
    onOpenMember,
    onSelectRelation,
    actionCenter,
    latestUndo,
    undoInFlight,
    onUndo,
    highlightedMemberIds,
    conflictMessage,
    onReloadConflict,
    canWriteRating = true,
    writeDisabledReason,
    pendingRating = false,
    renderThumbnail,
    className,
  } = props;

  const snapshot = useSnapshotInput(props);
  const { phase, detail } = snapshot;

  if (phase.phase === "empty" || phase.phase === "closed") {
    return (
      <aside className={className ? `trove-inspector ${className}` : "trove-inspector"} data-testid="inspector-panel">
        <EmptyState
          kind="empty"
          title="Nothing selected"
          description="Select a Work, file, or cluster to inspect metadata, relations, and rating."
        />
      </aside>
    );
  }

  if (phase.phase === "loading") {
    return (
      <aside className={className ? `trove-inspector ${className}` : "trove-inspector"} data-testid="inspector-panel">
        <div role="status">Loading inspector details…</div>
      </aside>
    );
  }

  if (phase.phase === "permission_denied") {
    return (
      <aside className={className ? `trove-inspector ${className}` : "trove-inspector"} data-testid="inspector-panel">
        <EmptyState kind="permission_denied" />
      </aside>
    );
  }

  if (phase.phase === "error") {
    return (
      <aside className={className ? `trove-inspector ${className}` : "trove-inspector"} data-testid="inspector-panel">
        <EmptyState
          kind="error"
          description={phase.error.message}
          errorId={phase.error.error_id ?? null}
        />
      </aside>
    );
  }

  if (!detail) {
    return (
      <aside className={className ? `trove-inspector ${className}` : "trove-inspector"} data-testid="inspector-panel">
        <EmptyState kind="empty" title="No detail loaded" />
      </aside>
    );
  }

  const workId = snapshot.resolved_work_id ?? resolvedWorkId(detail.disambiguation);
  const lockedFields = detail.locked_fields ?? [];
  const relations = detail.relations ?? [];
  const fields = detail.fields ?? [];
  const members = detail.members ?? [];
  const expectedVersion: ItemVersion | null =
    detail.expected_version != null ? normalizeItemVersion(detail.expected_version) : null;
  const ratingLocked = lockedFields.includes("rating100");
  const ratingDisabled = !snapshot.can_rate || !canWriteRating || workId === null;
  const effectiveDisabledReason = !canWriteRating
    ? (writeDisabledReason ?? "Rating writes are unavailable in this host")
    : humanizeRatingReason(snapshot.rating_disabled_reason);

  const actionCommands = actionCenter ? Object.values(actionCenter.commands ?? {}) : [];
  const effectiveUndo =
    latestUndo !== undefined
      ? latestUndo
      : actionCenter?.latest_undo && (!workId || actionCenter.latest_undo.work_id === workId)
        ? actionCenter.latest_undo
        : null;
  const undoReadOnly = Boolean(actionCenter?.read_only_ceiling) || !canWriteRating;
  const undoBlockState = resolveInspectorUndoBlockState(
    actionCommands,
    undoReadOnly,
    undoInFlight,
  );
  const effectiveUndoDisabled = undoBlockState !== "ready";
  const effectiveUndoDisabledReason =
    undoBlockState === "in_flight"
      ? "Undo command already in flight"
      : undoBlockState === "awaiting_reconcile"
        ? "Previous undo outcome is awaiting reconciliation"
        : undoBlockState === "read_only"
          ? (writeDisabledReason ?? "Read-only ceiling active")
          : null;

  const actionConflictRecord =
    !conflictMessage && workId
      ? actionCommands.find(
          (c) =>
            c.target_entity_id === workId &&
            c.status.status === "failed" &&
            (c.status.error.code === "conflict" || c.status.error.code === "version_changed"),
        )
      : undefined;
  const effectiveConflictMessage =
    conflictMessage ??
    (actionConflictRecord && actionConflictRecord.status.status === "failed"
      ? actionConflictRecord.status.error.message
      : null);

  const highlightedSet = new Set(
    highlightedMemberIds ?? snapshot.highlighted_member_ids ?? [],
  );

  return (
    <aside
      className={className ? `trove-inspector ${className}` : "trove-inspector"}
      aria-label="Item inspector"
      data-testid="inspector-panel"
    >
      <header className="trove-toolbar-group" style={{ justifyContent: "space-between" }}>
        <div>
          <h3 className="trove-panel-title">{detail.title}</h3>
          <div className="trove-disabled-reason">
            {detail.source_provider ? `${detail.source_provider} · ` : ""}
            {detail.media_count} {detail.media_count === 1 ? "media item" : "media items"}
          </div>
        </div>
        <button
          type="button"
          className="trove-btn trove-btn-quiet"
          aria-label="Clear inspector selection"
          onClick={() => onIntent({ kind: "clear" })}
        >
          ×
        </button>
      </header>

      {renderThumbnail && <div className="trove-gallery-thumb">{renderThumbnail(detail)}</div>}

      {effectiveConflictMessage && (
        <div
          className="trove-banner"
          data-tone="error"
          role="alert"
          data-testid="inspector-conflict-banner"
        >
          <span>Version conflict: {effectiveConflictMessage}</span>
          {onReloadConflict && (
            <button
              type="button"
              className="trove-btn trove-btn-primary"
              data-testid="inspector-conflict-reload-button"
              onClick={onReloadConflict}
            >
              Reload latest
            </button>
          )}
        </div>
      )}

      {effectiveUndo && onUndo && (
        <div
          className="trove-banner"
          data-tone="accent"
          role="status"
          data-testid="inspector-undo-banner"
        >
          <span>
            Restore {describeRating100(effectiveUndo.restore_rating100).label}
          </span>
          <button
            type="button"
            className="trove-btn trove-btn-primary"
            disabled={effectiveUndoDisabled}
            aria-disabled={effectiveUndoDisabled || undefined}
            aria-busy={
              undoBlockState === "in_flight" || undoBlockState === "awaiting_reconcile"
                ? true
                : undefined
            }
            title={effectiveUndoDisabledReason ?? undefined}
            data-disabled-reason={effectiveUndoDisabledReason ?? undefined}
            data-testid="inspector-undo-button"
            onClick={() => {
              if (effectiveUndoDisabled) return;
              onUndo(normalizeUndoToken(effectiveUndo));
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

      {detail.disambiguation.kind === "orphan_file" && (
        <div
          className="trove-banner"
          data-tone="warning"
          role="status"
          data-testid="inspector-orphan-indicator"
        >
          <span>
            Preview only — orphan file ({detail.disambiguation.file_id}) has no visible Work
            binding. Rating is disabled.
          </span>
        </div>
      )}

      {detail.disambiguation.kind === "ambiguous_multi_work" && (
        <div
          className="trove-disambiguation-list"
          role="radiogroup"
          aria-label="Select target Work"
          data-testid="inspector-disambiguation-picker"
        >
          <strong>This file belongs to multiple Works — choose one before rating:</strong>
          {(detail.disambiguation.candidates ?? []).map((candidate) => {
            const chosen = detail.disambiguation.kind === "ambiguous_multi_work" &&
              detail.disambiguation.chosen_work_id === candidate.work_id;
            return (
              <button
                key={candidate.work_id}
                type="button"
                role="radio"
                aria-checked={chosen}
                className={chosen ? "trove-btn trove-btn-primary" : "trove-btn"}
                data-candidate-work={candidate.work_id}
                onClick={() =>
                  onIntent({
                    kind: "select_disambiguated_work",
                    work_id: candidate.work_id,
                  })
                }
              >
                <span>{candidate.work_title}</span>
                <span>({describeRating100(candidate.rating100).label})</span>
              </button>
            );
          })}
        </div>
      )}

      <section aria-label="Rating">
        <RatingControl
          rating100={detail.rating100}
          locked={ratingLocked}
          disabled={ratingDisabled}
          disabledReason={effectiveDisabledReason}
          pending={pendingRating}
          onRate={(stars) => {
            if (!workId) return;
            if (onRateWork) {
              onRateWork(workId, stars, expectedVersion);
            } else {
              onIntent({
                kind: "prepare_write_action",
                action_key: "work.rate",
                params: { stars },
              });
            }
          }}
          onClear={() => {
            if (!workId) return;
            if (onClearWorkRating) {
              onClearWorkRating(workId, expectedVersion);
            } else {
              onIntent({
                kind: "prepare_write_action",
                action_key: "work.clearRating",
                params: {},
              });
            }
          }}
        />
      </section>

      {relations.length > 0 && (
        <section aria-label="Relations" data-testid="inspector-relations">
          <div className="trove-chips">
            {relations.map((rel) => (
              <button
                key={`${rel.relation}:${rel.target_id}`}
                type="button"
                className="trove-chip"
                data-relation={rel.relation}
                onClick={() => onSelectRelation?.(rel)}
              >
                <span>{rel.relation}:</span>
                <strong>{rel.label}</strong>
              </button>
            ))}
          </div>
        </section>
      )}

      {fields.length > 0 && (
        <dl className="trove-editor-section" data-testid="inspector-fields">
          {fields.map((field) => (
            <div key={field.key} style={{ display: "flex", justifyContent: "space-between", gap: "8px" }}>
              <dt className="trove-disabled-reason">{field.key}</dt>
              <dd style={{ margin: 0, fontSize: "12px" }}>
                {field.value.kind === "text"
                  ? field.value.value
                  : field.value.kind === "integer"
                    ? String(field.value.value)
                    : field.value.kind === "rating100"
                      ? describeRating100(field.value.value).label
                      : field.value.kind === "string_list"
                        ? (field.value.values ?? []).join(", ")
                        : field.value.kind}
              </dd>
            </div>
          ))}
        </dl>
      )}

      {members.length > 0 && (
        <section aria-label="Work members" data-testid="inspector-members">
          <div className="trove-toolbar-group" style={{ flexDirection: "column", alignItems: "stretch" }}>
            {members.map((member) => {
              const isHighlighted =
                highlightedSet.has(member.file_id) ||
                highlightedSet.has(member.artifact_id) ||
                highlightedSet.has(member.binding_id);
              return (
                <button
                  key={member.binding_id}
                  type="button"
                  className={isHighlighted ? "trove-btn trove-member-highlighted" : "trove-btn"}
                  style={{ justifyContent: "space-between" }}
                  data-batch-highlighted={isHighlighted ? "true" : "false"}
                  onClick={() => onOpenMember?.(member)}
                >
                  <span>{member.title}</span>
                  <span className="trove-toolbar-group">
                    {isHighlighted && (
                      <span
                        className="trove-badge"
                        data-tone="accent"
                        data-testid={`inspector-member-highlight-${member.binding_id}`}
                      >
                        New in batch
                      </span>
                    )}
                    <span className="trove-badge">{member.media_kind}</span>
                  </span>
                </button>
              );
            })}
          </div>
        </section>
      )}
    </aside>
  );
}
