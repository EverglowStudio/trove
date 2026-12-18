import type { ReactNode } from "react";
import { describeRating100, EmptyState, RatingControl } from "@trove/components";
import type { StarRating } from "@trove/components";
import { normalizeItemVersion } from "./types.ts";
import type {
  DisambiguationState,
  InspectorDetail,
  InspectorIntent,
  InspectorMemberSummary,
  InspectorRelation,
  InspectorSnapshot,
  ItemVersion,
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
  readonly canWriteRating?: boolean;
  readonly writeDisabledReason?: string | null;
  readonly pendingRating?: boolean;
  readonly renderThumbnail?: (detail: InspectorDetail) => ReactNode;
  readonly className?: string;
}

export type InspectorPanelProps = SnapshotInputProps<InspectorSnapshot> & InspectorPanelBaseProps;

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

  const workId = resolvedWorkId(detail.disambiguation);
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
            {members.map((member) => (
              <button
                key={member.binding_id}
                type="button"
                className="trove-btn"
                style={{ justifyContent: "space-between" }}
                onClick={() => onOpenMember?.(member)}
              >
                <span>{member.title}</span>
                <span className="trove-badge">{member.media_kind}</span>
              </button>
            ))}
          </div>
        </section>
      )}
    </aside>
  );
}
