import { useState } from "react";
import { CapabilityButton } from "@trove/components";
import { generateUuidV7 } from "./format.ts";
import { normalizeItemVersion, normalizeViewSpec } from "./types.ts";
import type {
  ActionScope,
  AppPredicate,
  FieldFormat,
  ItemVersion,
  OrderDirection,
  ViewEditorIntent,
  ViewEditorSnapshot,
  ViewLayout,
  ViewSource,
  ViewSourceKind,
  ViewSpec,
} from "./types.ts";
import { useSnapshotInput } from "./useSnapshotInput.ts";
import type { SnapshotInputProps } from "./useSnapshotInput.ts";

export interface EditorFieldOption {
  readonly key: string;
  readonly label: string;
  readonly format: FieldFormat;
  readonly groupable?: boolean;
  readonly sortable?: boolean;
}

export interface EditorActionOption {
  readonly key: string;
  readonly label: string;
  readonly scope: ActionScope;
  readonly input?: string;
}

export interface ViewEditorPanelBaseProps {
  readonly onIntent: (intent: ViewEditorIntent) => void;
  readonly onConflictRebase?: (remoteVersion: ItemVersion, resolvedSpec: ViewSpec) => void;
  readonly onReconcilePendingSaveAs?: () => void;
  readonly availableSources?: readonly ViewSourceKind[];
  readonly availableFields?: readonly EditorFieldOption[];
  readonly availableActions?: readonly EditorActionOption[];
  readonly createCommandId?: () => string;
  readonly className?: string;
}

export type ViewEditorPanelProps = SnapshotInputProps<ViewEditorSnapshot> & ViewEditorPanelBaseProps;

const DEFAULT_SOURCES: readonly ViewSourceKind[] = [
  "works",
  "directory",
  "similar",
  "items",
  "subscriptions",
  "jobs",
];

const DEFAULT_FIELDS: readonly EditorFieldOption[] = [
  { key: "work.title", label: "Title", format: "text", sortable: true },
  { key: "work.rating100", label: "Rating", format: "rating", groupable: true, sortable: true },
  { key: "work.latestImport", label: "Latest Import", format: "date", groupable: true, sortable: true },
  { key: "work.mediaCount", label: "Media Count", format: "number", sortable: true },
  { key: "work.source", label: "Source", format: "badge", groupable: true, sortable: true },
  { key: "similarity", label: "Similarity Tier", format: "badge", groupable: true, sortable: true },
  { key: "savingsBand", label: "Savings Band", format: "badge", groupable: true, sortable: true },
  { key: "cluster", label: "Cluster", format: "text", groupable: true },
  { key: "clarityRank", label: "Clarity Rank", format: "number", sortable: true },
];

const DEFAULT_ACTIONS: readonly EditorActionOption[] = [
  { key: "work.rate", label: "Rate Work (stars)", scope: "row", input: "stars" },
  { key: "work.clearRating", label: "Clear Work Rating", scope: "row" },
  { key: "item.open", label: "Open Item", scope: "row" },
  { key: "item.preview", label: "Preview Item", scope: "row" },
];

function sourceKindToViewSource(kind: ViewSourceKind): ViewSource {
  switch (kind) {
    case "items":
      return { kind: "Items" };
    case "works":
      return { kind: "Works" };
    case "directory":
      return { kind: "Directory" };
    case "search":
      return { kind: "Search" };
    case "similar":
      return { kind: "Similar" };
    case "subscriptions":
      return { kind: "Subscriptions" };
    case "jobs":
      return { kind: "Jobs" };
    case "job_targets":
      return { kind: "JobTargets" };
  }
}

function viewSourceToKind(source: ViewSource): ViewSourceKind {
  switch (source.kind) {
    case "Items":
      return "items";
    case "Works":
      return "works";
    case "Directory":
      return "directory";
    case "Search":
      return "search";
    case "Similar":
      return "similar";
    case "Subscriptions":
      return "subscriptions";
    case "Jobs":
      return "jobs";
    case "JobTargets":
      return "job_targets";
  }
}

function describePredicate(pred: AppPredicate | null | undefined): string {
  if (!pred) return "No filter (all visible items)";
  if ("all" in pred) return `ALL(${(pred.all ?? []).map(describePredicate).join(" AND ")})`;
  if ("any" in pred) return `ANY(${(pred.any ?? []).map(describePredicate).join(" OR ")})`;
  if ("not" in pred) return `NOT(${describePredicate(pred.not)})`;
  if ("time_range" in pred) {
    return `${pred.time_range.field} in [${pred.time_range.timezone}]`;
  }
  return `${pred.field} ${pred.op}${pred.value !== undefined ? ` ${JSON.stringify(pred.value)}` : ""}`;
}

export function ViewEditorPanel(props: ViewEditorPanelProps) {
  const {
    onIntent,
    onConflictRebase,
    onReconcilePendingSaveAs,
    availableSources = DEFAULT_SOURCES,
    availableFields = DEFAULT_FIELDS,
    availableActions = DEFAULT_ACTIONS,
    createCommandId = generateUuidV7,
    className,
  } = props;

  const snapshot = useSnapshotInput(props);
  const { draft, permissions, phase, preview, source_change_impact: impact } = snapshot;
  const normalizedDraft = normalizeViewSpec(draft);

  const [minStarsDraft, setMinStarsDraft] = useState(4);
  const [newGroupField, setNewGroupField] = useState(availableFields[0]?.key ?? "work.source");
  const [newOrderField, setNewOrderField] = useState(availableFields[0]?.key ?? "work.rating100");
  const [newOrderDirection, setNewOrderDirection] = useState<OrderDirection>("desc");
  const [newPresentationField, setNewPresentationField] = useState(
    availableFields[0]?.key ?? "work.title",
  );
  const [saveAsName, setSaveAsName] = useState(`${normalizedDraft.name} (Copy)`);

  const groups = normalizedDraft.query.groups;
  const orders = normalizedDraft.query.orders;
  const presentationFields = normalizedDraft.presentation.fields;
  const presentationInspector = normalizedDraft.presentation.inspector;
  const actions = normalizedDraft.actions;
  const validationErrors = snapshot.validation_errors ?? [];
  const orderTargets = snapshot.order_targets ?? [];
  const invalidatedOrderIndices = snapshot.invalidated_order_indices ?? [];

  const invalidPredicateFields = impact?.invalid_predicate_fields ?? [];
  const invalidGroups = impact?.invalid_groups ?? [];
  const invalidOrderIndices = impact?.invalid_order_indices ?? [];
  const invalidPresentationFields = impact?.invalid_presentation_fields ?? [];
  const invalidInspectorFields = impact?.invalid_inspector_fields ?? [];
  const invalidActions = impact?.invalid_actions ?? [];

  const hasSourceImpact =
    invalidPredicateFields.length > 0 ||
    invalidGroups.length > 0 ||
    invalidOrderIndices.length > 0 ||
    invalidPresentationFields.length > 0 ||
    invalidInspectorFields.length > 0 ||
    invalidActions.length > 0;

  const mountDiff = preview?.mount_diff ?? null;
  const showMountDiffGate =
    snapshot.mount_plan_changed || snapshot.mount_confirmation_required || mountDiff !== null;

  const saveBlockedReason = !permissions.can_write_views
    ? "Read-only permission: use Save As to create a copy"
    : validationErrors.length > 0
      ? validationErrors[0] ?? "Resolve validation errors before saving"
      : snapshot.mount_confirmation_required && !snapshot.mount_changes_confirmed
        ? "Preview and confirm directory mount changes before saving"
        : null;

  const canSave = saveBlockedReason === null && phase.phase !== "saving";

  return (
    <section
      className={className ? `trove-panel ${className}` : "trove-panel"}
      aria-label="View editor"
      data-testid="view-editor-panel"
      data-phase={phase.phase}
    >
      <header className="trove-panel-toolbar">
        <div className="trove-toolbar-group" style={{ flex: 1 }}>
          <label style={{ display: "inline-flex", alignItems: "center", gap: "6px" }}>
            <span className="trove-disabled-reason">View name</span>
            <input
              type="text"
              className="trove-input"
              aria-label="View name"
              value={normalizedDraft.name}
              data-testid="editor-name-input"
              onChange={(e) => onIntent({ kind: "set_name", name: e.target.value })}
            />
          </label>
          {snapshot.dirty && (
            <span className="trove-badge" data-tone="warning">
              Unsaved changes
            </span>
          )}
          <span className="trove-badge" data-tone="neutral">
            {phase.phase}
          </span>
        </div>
        <div className="trove-toolbar-group">
          <button
            type="button"
            className="trove-btn"
            data-testid="editor-preview-button"
            disabled={phase.phase === "previewing"}
            onClick={() => onIntent({ kind: "request_preview" })}
          >
            {phase.phase === "previewing" ? "Previewing…" : "Live preview"}
          </button>
          <button
            type="button"
            className="trove-btn trove-btn-quiet"
            data-testid="editor-cancel-button"
            onClick={() => onIntent({ kind: "cancel" })}
          >
            Cancel
          </button>
        </div>
      </header>

      {!permissions.can_write_views && (
        <div className="trove-banner" data-tone="warning" role="status">
          <span>Read-only access: in-place Save is disabled. You can preview or Save As a new copy.</span>
        </div>
      )}

      {validationErrors.length > 0 && (
        <div className="trove-banner" data-tone="error" role="alert" data-testid="editor-validation-errors">
          <ul style={{ margin: 0, paddingLeft: "18px" }}>
            {validationErrors.map((err, idx) => (
              <li key={idx}>{err}</li>
            ))}
          </ul>
        </div>
      )}

      {phase.phase === "error" && (
        <div className="trove-banner" data-tone="error" role="alert">
          <span>{phase.error.message}</span>
        </div>
      )}

      {snapshot.pending_save_as && (() => {
        const canReconcilePendingSaveAs =
          permissions.can_write_views && phase.phase !== "saving";
        const reconcileDisabledReason = !permissions.can_write_views
          ? "Read-only permission: cannot reconcile pending Save As"
          : phase.phase === "saving"
            ? "Save operation currently in progress"
            : null;
        return (
          <div
            className="trove-banner"
            data-tone="warning"
            role="status"
            data-testid="editor-pending-save-as-banner"
          >
            <span>
              Pending Save As "{snapshot.pending_save_as.new_name}" (
              <code>{snapshot.pending_save_as.command_id}</code>)
              {snapshot.pending_save_as.reason ? ` — ${snapshot.pending_save_as.reason}` : ""}
            </span>
            <CapabilityButton
              allowed={canReconcilePendingSaveAs}
              disabledReason={reconcileDisabledReason}
              variant="primary"
              data-testid="editor-reconcile-save-as-button"
              onClick={() => {
                if (!canReconcilePendingSaveAs) return;
                if (onReconcilePendingSaveAs) {
                  onReconcilePendingSaveAs();
                } else {
                  onIntent({ kind: "reconcile_pending_save_as" });
                }
              }}
            >
              Reconcile Save As
            </CapabilityButton>
          </div>
        );
      })()}

      {/* Source & invalidation impact */}
      <div className="trove-editor-section">
        <h4>Data source</h4>
        <div className="trove-toolbar-group">
          <select
            className="trove-select"
            aria-label="Data source"
            value={viewSourceToKind(normalizedDraft.source)}
            data-testid="editor-source-select"
            onChange={(e) =>
              onIntent({
                kind: "change_source",
                source: sourceKindToViewSource(e.target.value as ViewSourceKind),
              })
            }
          >
            {availableSources.map((src) => (
              <option key={src} value={src}>
                {src}
              </option>
            ))}
          </select>
        </div>

        {hasSourceImpact && (
          <div className="trove-banner" data-tone="warning" role="alert" data-testid="editor-source-impact">
            <span>
              Changing source invalidated rules (predicates: {invalidPredicateFields.length},
              groups: {invalidGroups.length}, orders: {invalidOrderIndices.length},
              fields: {invalidPresentationFields.length}, actions: {invalidActions.length}).
            </span>
            <button
              type="button"
              className="trove-btn"
              onClick={() => onIntent({ kind: "strip_invalid_for_source" })}
            >
              Strip invalidated rules
            </button>
          </div>
        )}
      </div>

      {/* Filters */}
      <div className="trove-editor-section">
        <h4>Filters</h4>
        <div className="trove-disabled-reason" data-testid="editor-predicate-summary">
          {describePredicate(normalizedDraft.query.where)}
        </div>
        <div className="trove-toolbar-group">
          <select
            className="trove-select"
            aria-label="Minimum stars"
            value={minStarsDraft}
            onChange={(e) => setMinStarsDraft(Number(e.target.value))}
          >
            {[1, 2, 3, 4, 5].map((n) => (
              <option key={n} value={n}>
                At least {n}★ (≥{n * 20})
              </option>
            ))}
          </select>
          <button
            type="button"
            className="trove-btn"
            onClick={() => onIntent({ kind: "add_min_stars_filter", min_stars: minStarsDraft })}
          >
            Add min-stars filter
          </button>
          <button
            type="button"
            className="trove-btn"
            onClick={() => onIntent({ kind: "add_unrated_filter" })}
          >
            Unrated only
          </button>
          <button
            type="button"
            className="trove-btn"
            onClick={() =>
              onIntent({ kind: "add_media_presence_filter", field: "work.hasVideo", required: true })
            }
          >
            Has video
          </button>
          <button
            type="button"
            className="trove-btn trove-btn-quiet"
            onClick={() => onIntent({ kind: "set_predicate", predicate: null })}
          >
            Clear filter
          </button>
        </div>
      </div>

      {/* Groups */}
      <div className="trove-editor-section">
        <h4>Grouping chain</h4>
        <div className="trove-toolbar-group">
          {groups.length === 0 ? (
            <span className="trove-disabled-reason">No grouping (flat rows)</span>
          ) : (
            groups.map((grp, idx) => (
              <span key={`${grp}-${idx}`} className="trove-chip">
                <span>
                  {idx + 1}. {grp}
                </span>
                {idx > 0 && (
                  <button
                    type="button"
                    className="trove-btn trove-btn-quiet"
                    aria-label={`Move group ${grp} earlier`}
                    onClick={() =>
                      onIntent({ kind: "reorder_group", from_index: idx, to_index: idx - 1 })
                    }
                  >
                    ←
                  </button>
                )}
                <button
                  type="button"
                  className="trove-btn trove-btn-quiet"
                  aria-label={`Remove group ${grp}`}
                  onClick={() =>
                    onIntent({
                      kind: "set_groups",
                      groups: groups.filter((_, i) => i !== idx),
                    })
                  }
                >
                  ×
                </button>
              </span>
            ))
          )}
        </div>
        <div className="trove-toolbar-group">
          <select
            className="trove-select"
            aria-label="Add group field"
            value={newGroupField}
            onChange={(e) => setNewGroupField(e.target.value)}
          >
            {availableFields.map((f) => (
              <option key={f.key} value={f.key}>
                {f.label} ({f.key})
              </option>
            ))}
          </select>
          <button
            type="button"
            className="trove-btn"
            onClick={() => onIntent({ kind: "set_groups", groups: [...groups, newGroupField] })}
          >
            Add group
          </button>
        </div>
      </div>

      {/* Scoped Orders + Re-randomize */}
      <div className="trove-editor-section">
        <h4>Scoped ordering</h4>
        {orders.map((order, idx) => {
          const desc = orderTargets.find((t) => t.order_index === idx);
          const invalidScope = invalidatedOrderIndices.includes(idx);
          const scopeLabel = order.scope.length === 0 ? "Root []" : `[${order.scope.join(" → ")}]`;
          const targetLabel = desc
            ? desc.sorts_group_field
              ? `Sorts group: ${desc.sorts_group_field}`
              : "Sorts rows"
            : "Sorts rows";

          return (
            <div
              key={idx}
              className="trove-banner"
              data-tone={invalidScope ? "warning" : undefined}
              data-testid={`editor-order-row-${idx}`}
            >
              <div>
                <strong>{scopeLabel}</strong> · {targetLabel} ·{" "}
                {order.kind.kind === "field" ? (
                  <span>
                    {order.kind.field} ({order.kind.direction})
                  </span>
                ) : (
                  <span>Random (seed: {order.kind.seed})</span>
                )}
                {invalidScope && (
                  <span className="trove-badge" data-tone="warning">
                    Invalid scope — update scope
                  </span>
                )}
              </div>

              <div className="trove-toolbar-group">
                {order.kind.kind === "field" && (
                  <button
                    type="button"
                    className="trove-btn"
                    data-testid={`editor-order-flip-${idx}`}
                    onClick={() =>
                      onIntent({
                        kind: "set_order_direction",
                        index: idx,
                        direction:
                          order.kind.kind === "field" && order.kind.direction === "asc"
                            ? "desc"
                            : "asc",
                      })
                    }
                  >
                    Flip asc/desc
                  </button>
                )}

                {order.kind.kind === "random" && (
                  <CapabilityButton
                    allowed={permissions.can_write_views}
                    disabledReason="Read-only users can Save As to re-randomize their own copy"
                    variant="primary"
                    data-testid="editor-rerandomize-button"
                    onClick={() =>
                      onIntent({ kind: "re_randomize", order_index: idx, new_seed: null })
                    }
                  >
                    Re-randomize
                  </CapabilityButton>
                )}

                {idx > 0 && (
                  <button
                    type="button"
                    className="trove-btn trove-btn-quiet"
                    onClick={() =>
                      onIntent({ kind: "reorder_order", from_index: idx, to_index: idx - 1 })
                    }
                  >
                    ↑
                  </button>
                )}

                <button
                  type="button"
                  className="trove-btn trove-btn-quiet"
                  onClick={() => onIntent({ kind: "remove_order", index: idx })}
                >
                  Remove
                </button>
              </div>
            </div>
          );
        })}

        <div className="trove-toolbar-group">
          <select
            className="trove-select"
            aria-label="Order field"
            value={newOrderField}
            onChange={(e) => setNewOrderField(e.target.value)}
          >
            {availableFields.map((f) => (
              <option key={f.key} value={f.key}>
                {f.label}
              </option>
            ))}
          </select>
          <select
            className="trove-select"
            aria-label="Order direction"
            value={newOrderDirection}
            onChange={(e) => setNewOrderDirection(e.target.value as OrderDirection)}
          >
            <option value="desc">Descending</option>
            <option value="asc">Ascending</option>
          </select>
          <button
            type="button"
            className="trove-btn"
            onClick={() =>
              onIntent({
                kind: "add_order",
                order: {
                  scope: groups,
                  kind: { kind: "field", field: newOrderField, direction: newOrderDirection },
                },
              })
            }
          >
            Add sort rule
          </button>
          <button
            type="button"
            className="trove-btn"
            onClick={() => onIntent({ kind: "add_random_order", scope: groups, seed: null })}
          >
            Add random order
          </button>
        </div>
      </div>

      {/* Presentation & Actions */}
      <div className="trove-editor-section">
        <h4>Layout, fields &amp; actions</h4>
        <div className="trove-toolbar-group">
          {(["list", "gallery", "column"] as const).map((layout: ViewLayout) => (
            <button
              key={layout}
              type="button"
              className={
                normalizedDraft.presentation.layout === layout
                  ? "trove-btn trove-btn-primary"
                  : "trove-btn"
              }
              aria-pressed={normalizedDraft.presentation.layout === layout}
              onClick={() => onIntent({ kind: "set_layout", layout })}
            >
              {layout}
            </button>
          ))}
        </div>

        <div className="trove-chips" data-testid="editor-presentation-fields">
          {presentationFields.map((field, idx) => (
            <span key={`${field.key}-${idx}`} className="trove-chip">
              <span>{field.key}</span>
              {idx > 0 && (
                <button
                  type="button"
                  className="trove-btn trove-btn-quiet"
                  aria-label={`Move field ${field.key} earlier`}
                  onClick={() =>
                    onIntent({
                      kind: "reorder_presentation_field",
                      from_index: idx,
                      to_index: idx - 1,
                    })
                  }
                >
                  ←
                </button>
              )}
              <button
                type="button"
                className="trove-btn trove-btn-quiet"
                aria-label={`Remove field ${field.key}`}
                data-testid={`editor-remove-field-${field.key}`}
                onClick={() =>
                  onIntent({
                    kind: "set_presentation",
                    presentation: {
                      layout: normalizedDraft.presentation.layout,
                      fields: presentationFields.filter((_, i) => i !== idx),
                      inspector: presentationInspector,
                    },
                  })
                }
              >
                ×
              </button>
            </span>
          ))}
        </div>

        <div className="trove-toolbar-group">
          <select
            className="trove-select"
            aria-label="Add presentation field"
            value={newPresentationField}
            data-testid="editor-add-field-select"
            onChange={(e) => setNewPresentationField(e.target.value)}
          >
            {availableFields.map((f) => (
              <option key={f.key} value={f.key}>
                {f.label} ({f.key})
              </option>
            ))}
          </select>
          <button
            type="button"
            className="trove-btn"
            data-testid="editor-add-field-button"
            onClick={() => {
              const chosen = availableFields.find((f) => f.key === newPresentationField);
              if (!chosen) return;
              onIntent({
                kind: "set_presentation",
                presentation: {
                  layout: normalizedDraft.presentation.layout,
                  fields: [...presentationFields, { key: chosen.key, format: chosen.format }],
                  inspector: presentationInspector,
                },
              });
            }}
          >
            Add field
          </button>
        </div>

        <div className="trove-toolbar-group">
          {availableActions.map((opt) => {
            const active = actions.some((a) => a.key === opt.key);
            return (
              <button
                key={opt.key}
                type="button"
                className={active ? "trove-btn trove-btn-primary" : "trove-btn"}
                aria-pressed={active}
                onClick={() => {
                  if (active) {
                    onIntent({
                      kind: "set_actions",
                      actions: actions.filter((a) => a.key !== opt.key),
                    });
                  } else {
                    onIntent({
                      kind: "add_action",
                      action: {
                        key: opt.key,
                        scope: opt.scope,
                        ...(opt.input ? { input: opt.input } : {}),
                      },
                    });
                  }
                }}
              >
                {active ? `✓ ${opt.label}` : `+ ${opt.label}`}
              </button>
            );
          })}
        </div>
      </div>

      {/* Directory Mount */}
      <div className="trove-editor-section" data-testid="editor-mount-section">
        <h4>Directory mount</h4>
        {normalizedDraft.mount ? (
          <div className="trove-toolbar-group">
            <span className="trove-disabled-reason" data-testid="editor-mount-summary">
              Subroot:{" "}
              {normalizedDraft.mount.subroot.length > 0
                ? normalizedDraft.mount.subroot.join("/")
                : "/"}{" "}
              · {normalizedDraft.mount.publish ? "Published" : "Unpublished"}
            </span>
            <CapabilityButton
              allowed={permissions.can_publish_mounts}
              disabledReason="Publishing directory mounts requires mount-publish permission"
              data-testid="editor-mount-publish-toggle"
              onClick={() => {
                if (!normalizedDraft.mount) return;
                onIntent({
                  kind: "set_mount",
                  mount: {
                    ...normalizedDraft.mount,
                    publish: !normalizedDraft.mount.publish,
                  },
                });
              }}
            >
              {normalizedDraft.mount.publish ? "Unpublish mount" : "Publish mount"}
            </CapabilityButton>
            <button
              type="button"
              className="trove-btn trove-btn-quiet"
              data-testid="editor-clear-mount-button"
              onClick={() => onIntent({ kind: "set_mount", mount: null })}
            >
              Remove mount
            </button>
          </div>
        ) : (
          <div className="trove-toolbar-group">
            <span className="trove-disabled-reason" data-testid="editor-mount-summary">
              No directory mount configured
            </span>
          </div>
        )}
      </div>

      {/* Isolated Preview */}
      {preview && (
        <div className="trove-editor-section" data-testid="editor-preview-result">
          <h4>Isolated preview ({preview.total_rows} rows — zero writes)</h4>
          <ul style={{ margin: 0, paddingLeft: "18px", fontSize: "12px" }}>
            {(preview.rows ?? []).slice(0, 5).map((row) => (
              <li key={row.row_id}>{row.title}</li>
            ))}
          </ul>
        </div>
      )}

      {/* Mount Diff Confirmation Gate */}
      {showMountDiffGate && (
        <div
          className="trove-diff-dialog"
          role="dialog"
          aria-label="Directory mount diff confirmation"
          data-testid="mount-diff-confirmation"
        >
          <strong>Directory mount changes require explicit confirmation</strong>
          {mountDiff ? (
            <>
              <div className="trove-disabled-reason">
                Added paths: {(mountDiff.added_paths ?? []).length} · Removed paths:{" "}
                {(mountDiff.removed_paths ?? []).length} · Renamed:{" "}
                {(mountDiff.renamed_paths ?? []).length} · Conflicts:{" "}
                {(mountDiff.conflicts ?? []).length}
                {mountDiff.publish_changed ? " · Publish state changed" : ""}
                {mountDiff.truncated ? " · Diff truncated" : ""}
              </div>
              {(mountDiff.conflicts ?? []).length > 0 && (
                <div role="alert" className="trove-banner" data-tone="error">
                  Mount path conflicts: {(mountDiff.conflicts ?? []).join(", ")}
                </div>
              )}
            </>
          ) : (
            <span className="trove-disabled-reason">
              Run Live preview first to inspect directory path changes before confirming.
            </span>
          )}

          <div className="trove-toolbar-group">
            {!mountDiff && (
              <button
                type="button"
                className="trove-btn"
                onClick={() => onIntent({ kind: "request_preview" })}
              >
                Preview mount diff
              </button>
            )}
            <CapabilityButton
              allowed={mountDiff !== null && !snapshot.mount_changes_confirmed}
              disabledReason={
                snapshot.mount_changes_confirmed
                  ? "Mount changes already confirmed"
                  : "Preview mount diff before confirming"
              }
              variant="primary"
              data-testid="confirm-mount-changes-button"
              onClick={() =>
                onIntent({
                  kind: "confirm_mount_changes",
                  ...(snapshot.preview_proposed_mount_digest
                    ? { proposed_digest: snapshot.preview_proposed_mount_digest }
                    : {}),
                  ...(snapshot.base_version_digest
                    ? { base_version_digest: snapshot.base_version_digest }
                    : {}),
                })
              }
            >
              {snapshot.mount_changes_confirmed
                ? "Mount changes confirmed"
                : "Confirm mount changes"}
            </CapabilityButton>
          </div>
        </div>
      )}

      {/* OCC Conflict Resolution */}
      {phase.phase === "conflict" && (() => {
        const remoteVersion = normalizeItemVersion(phase.resolution.remote_version);
        const normalizedRemote = normalizeViewSpec(phase.resolution.current_remote.spec);
        const normalizedLocal = normalizeViewSpec(phase.resolution.local_draft);
        return (
          <div
            className="trove-conflict-panel"
            role="alertdialog"
            aria-label="Optimistic concurrency conflict"
            data-testid="editor-conflict-panel"
          >
            <strong>Save conflict — this view was modified elsewhere</strong>
            <div className="trove-disabled-reason" data-testid="conflict-remote-version">
              Remote version:{" "}
              {remoteVersion.length > 0
                ? remoteVersion.map((entry) => `${entry.peer_id}@${entry.counter}`).join(", ")
                : "unknown"}
            </div>
            <div className="trove-conflict-compare">
              <div className="trove-conflict-column">
                <strong>Remote version</strong>
                <div>Name: {normalizedRemote.name}</div>
                <div>Layout: {normalizedRemote.presentation.layout}</div>
                <div>Groups: {normalizedRemote.query.groups.join(", ") || "None"}</div>
              </div>
              <div className="trove-conflict-column">
                <strong>Your local draft</strong>
                <div>Name: {normalizedLocal.name}</div>
                <div>Layout: {normalizedLocal.presentation.layout}</div>
                <div>Groups: {normalizedLocal.query.groups.join(", ") || "None"}</div>
              </div>
            </div>

            <div className="trove-toolbar-group">
              <button
                type="button"
                className="trove-btn trove-btn-primary"
                data-testid="conflict-rebase-local-button"
                onClick={() => {
                  onConflictRebase?.(remoteVersion, phase.resolution.local_draft);
                  onIntent({
                    kind: "resolve_conflict_rebase_retry",
                    command_id: createCommandId(),
                    resolved_spec: phase.resolution.local_draft,
                  });
                }}
              >
                Rebase my draft &amp; retry Save
              </button>
              <button
                type="button"
                className="trove-btn"
                data-testid="conflict-keep-remote-button"
                onClick={() => {
                  onConflictRebase?.(remoteVersion, phase.resolution.current_remote.spec);
                  onIntent({
                    kind: "resolve_conflict_rebase_retry",
                    command_id: createCommandId(),
                    resolved_spec: phase.resolution.current_remote.spec,
                  });
                }}
              >
                Keep remote version
              </button>
              <button
                type="button"
                className="trove-btn"
                data-testid="conflict-save-as-button"
                onClick={() => onIntent({ kind: "save_as", new_name: saveAsName })}
              >
                Save As independent copy
              </button>
            </div>
          </div>
        );
      })()}

      {/* Footer Save / Save As */}
      <footer className="trove-panel-toolbar">
        <div className="trove-toolbar-group">
          <input
            type="text"
            className="trove-input"
            aria-label="Save As name"
            value={saveAsName}
            data-testid="editor-save-as-input"
            onChange={(e) => setSaveAsName(e.target.value)}
          />
          <button
            type="button"
            className="trove-btn"
            data-testid="editor-save-as-button"
            onClick={() => onIntent({ kind: "save_as", new_name: saveAsName })}
          >
            Save As
          </button>
        </div>

        <CapabilityButton
          allowed={canSave}
          disabledReason={saveBlockedReason}
          variant="primary"
          showReasonInline={!canSave}
          data-testid="editor-save-button"
          onClick={() => onIntent({ kind: "save", command_id: createCommandId() })}
        >
          {phase.phase === "saving" ? "Saving…" : "Save"}
        </CapabilityButton>
      </footer>
    </section>
  );
}
