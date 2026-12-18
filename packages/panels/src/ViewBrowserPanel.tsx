import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import type { KeyboardEvent, ReactNode } from "react";
import {
  CapabilityButton,
  describeRating100,
  EmptyState,
  isEditableEventTarget,
  KeyboardList,
  KeyboardListRow,
  StatusBadge,
  VirtualListHeader,
} from "@trove/components";
import type { ListHeaderColumn, StarRating } from "@trove/components";
import type {
  AvailableAction,
  FieldDisplayValue,
  RowFieldValue,
  ViewIntent,
  ViewLayout,
  ViewRow,
  ViewSessionSnapshot,
} from "./types.ts";
import { useSnapshotInput } from "./useSnapshotInput.ts";
import type { SnapshotInputProps } from "./useSnapshotInput.ts";

export interface ViewBrowserPanelBaseProps {
  readonly onIntent: (intent: ViewIntent) => void;
  readonly onRateRow?: (row: ViewRow, stars: StarRating) => void;
  readonly onClearRowRating?: (row: ViewRow) => void;
  readonly onOpenMedia?: (row: ViewRow) => void;
  readonly onRunRowAction?: (row: ViewRow, action: AvailableAction) => void;
  readonly onSortColumn?: (fieldKey: string) => void;
  readonly sortField?: string | null;
  readonly sortDirection?: "asc" | "desc" | null;
  readonly onOpenViewEditor?: () => void;
  readonly onReRandomize?: () => void;
  readonly canRate?: boolean;
  readonly rateDisabledReason?: string | null;
  readonly canEditView?: boolean;
  readonly editDisabledReason?: string | null;
  readonly searchDebounceMs?: number;
  readonly renderRowThumbnail?: (row: ViewRow) => ReactNode;
  readonly className?: string;
}

export type ViewBrowserPanelProps = SnapshotInputProps<ViewSessionSnapshot> & ViewBrowserPanelBaseProps;

function formatFieldDisplayValue(value: FieldDisplayValue): string {
  switch (value.kind) {
    case "text":
      return value.value;
    case "integer":
      return String(value.value);
    case "boolean":
      return value.value ? "Yes" : "No";
    case "timestamp_ms": {
      if (!Number.isFinite(value.value)) return "—";
      return new Date(value.value).toISOString().slice(0, 10);
    }
    case "duration_ms": {
      const totalSec = Math.max(0, Math.floor(value.value / 1000));
      const mins = Math.floor(totalSec / 60);
      const secs = totalSec % 60;
      return `${mins}:${String(secs).padStart(2, "0")}`;
    }
    case "string_list":
      return (value.values ?? []).join(", ");
    case "rating100":
      return describeRating100(value.value).label;
    case "progress":
      return value.stale
        ? `${value.label} (stale)`
        : value.percent !== null
          ? `${value.label} (${Math.floor(value.percent)}%)`
          : value.label;
    case "empty":
      return "—";
    case "unauthorized":
      return "Unauthorized";
    case "loading":
      return "Loading…";
    case "stale":
      return "Stale";
    case "failed":
      return value.message;
  }
}

function formatRowField(field: RowFieldValue): string {
  return formatFieldDisplayValue(field.value);
}

const LAYOUT_LABELS: Readonly<Record<ViewLayout, string>> = {
  list: "List",
  gallery: "Gallery",
  column: "Column",
};

export function ViewBrowserPanel(props: ViewBrowserPanelProps) {
  const {
    onIntent,
    onRateRow,
    onClearRowRating,
    onOpenMedia,
    onRunRowAction,
    onSortColumn,
    sortField,
    sortDirection,
    onOpenViewEditor,
    onReRandomize,
    canRate,
    rateDisabledReason,
    canEditView,
    editDisabledReason,
    searchDebounceMs = 250,
    renderRowThumbnail,
    className,
  } = props;

  const snapshot = useSnapshotInput(props);

  // Local input draft for IME-safe search bar without mutating Rust snapshot.
  const [draftQuery, setDraftQuery] = useState(snapshot.search.query_text);
  const isComposingRef = useRef(false);
  const debounceTimerRef = useRef<ReturnType<typeof setTimeout> | null>(null);

  useEffect(() => {
    if (!isComposingRef.current) {
      setDraftQuery(snapshot.search.query_text);
    }
  }, [snapshot.search.query_text, snapshot.search.is_active]);

  const clearPendingDebounce = useCallback(() => {
    if (debounceTimerRef.current !== null) {
      clearTimeout(debounceTimerRef.current);
      debounceTimerRef.current = null;
    }
  }, []);

  useEffect(() => clearPendingDebounce, [clearPendingDebounce]);

  const dispatchSearchNow = useCallback(
    (text: string) => {
      clearPendingDebounce();
      onIntent({ kind: "update_search_text", text });
      onIntent({ kind: "submit_search" });
    },
    [clearPendingDebounce, onIntent],
  );

  const scheduleSearch = useCallback(
    (text: string) => {
      clearPendingDebounce();
      debounceTimerRef.current = setTimeout(() => {
        debounceTimerRef.current = null;
        onIntent({ kind: "update_search_text", text });
        onIntent({ kind: "submit_search" });
      }, searchDebounceMs);
    },
    [clearPendingDebounce, onIntent, searchDebounceMs],
  );

  const handleSearchChange = (nextText: string, nativeComposing: boolean) => {
    setDraftQuery(nextText);
    if (isComposingRef.current || nativeComposing) {
      // Never dispatch search queries mid-IME composition (§02, A04).
      return;
    }
    scheduleSearch(nextText);
  };

  const handleCompositionStart = () => {
    isComposingRef.current = true;
    clearPendingDebounce();
  };

  const handleCompositionEnd = (finalText: string) => {
    isComposingRef.current = false;
    setDraftQuery(finalText);
    scheduleSearch(finalText);
  };

  const handleSearchKeyDown = (event: KeyboardEvent<HTMLInputElement>) => {
    if (isComposingRef.current || event.nativeEvent?.isComposing) {
      return;
    }
    if (event.key === "Enter") {
      event.preventDefault();
      dispatchSearchNow(draftQuery);
    } else if (event.key === "Escape") {
      event.preventDefault();
      clearPendingDebounce();
      onIntent({ kind: "exit_search" });
    }
  };

  const effectiveCanRate = (canRate ?? true) && snapshot.capabilities.can_rate;
  const effectiveCanEdit = (canEditView ?? true) && snapshot.capabilities.can_edit_view;

  const snapshotRows = snapshot.rows ?? [];
  const snapshotSections = snapshot.sections ?? [];
  const supportedLayouts = snapshot.capabilities.supported_layouts ?? [];
  const visibleColumns = snapshot.list_columns?.visible_columns ?? [];

  const rowIds = useMemo(() => snapshotRows.map((r) => r.row_id), [snapshotRows]);
  const rowsById = useMemo(() => {
    const map = new Map<string, ViewRow>();
    for (const row of snapshotRows) {
      map.set(row.row_id, row);
    }
    return map;
  }, [snapshotRows]);

  const headerColumns = useMemo<ListHeaderColumn[]>(
    () =>
      visibleColumns.map((col) => ({
        fieldKey: col.field_key,
        label: col.label,
        width: col.width,
        minWidth: col.min_width,
        sortable: col.sortable,
      })),
    [visibleColumns],
  );

  const activateRow = useCallback(
    (rowId: string) => {
      const row = rowsById.get(rowId);
      if (row && onOpenMedia) {
        onOpenMedia(row);
      } else {
        onIntent({ kind: "open_media", row_id: rowId, member_index: null });
      }
    },
    [onIntent, onOpenMedia, rowsById],
  );

  const handleListShortcut = useCallback(
    (event: KeyboardEvent<HTMLDivElement>, selectedRowId: string | null) => {
      if ((event.metaKey || event.ctrlKey) && event.key.toLowerCase() === "f") {
        if (snapshot.capabilities.can_search) {
          event.preventDefault();
          onIntent({ kind: "enter_search" });
        }
        return;
      }
      if (event.metaKey || event.ctrlKey || event.altKey) return;
      if (!selectedRowId || !effectiveCanRate) return;
      const row = rowsById.get(selectedRowId);
      if (!row) return;

      if (event.key >= "1" && event.key <= "5") {
        event.preventDefault();
        onRateRow?.(row, Number(event.key) as StarRating);
      } else if (event.key === "0") {
        event.preventDefault();
        onClearRowRating?.(row);
      }
    },
    [
      effectiveCanRate,
      onClearRowRating,
      onIntent,
      onRateRow,
      rowsById,
      snapshot.capabilities.can_search,
    ],
  );

  const handleContainerKeyDown = useCallback(
    (event: KeyboardEvent<HTMLElement>) => {
      if (isEditableEventTarget(event.target)) return;
      if ((event.metaKey || event.ctrlKey) && event.key.toLowerCase() === "f") {
        if (snapshot.capabilities.can_search) {
          event.preventDefault();
          onIntent({ kind: "enter_search" });
        }
      }
    },
    [onIntent, snapshot.capabilities.can_search],
  );

  const renderRefreshNotice = () => {
    const notice = snapshot.refresh_notice;
    if (!notice) return null;
    let message = "View update available";
    if (notice.notice === "new_items_available") {
      message = "New items are available in this library.";
    } else if (notice.notice === "definition_updated") {
      message = "View definition was updated.";
    } else if (notice.notice === "seed_updated") {
      const scope = notice.scope ?? [];
      message = `Random order seed updated for scope [${scope.join(", ") || "root"}].`;
    } else if (notice.notice === "cursor_invalidated") {
      message = "Pagination cursor changed; refresh to relocate from your anchor.";
    }
    return (
      <div className="trove-banner" data-tone="accent" role="status" data-testid="refresh-notice">
        <span>{message}</span>
        <button
          type="button"
          className="trove-btn"
          onClick={() => onIntent({ kind: "refresh" })}
        >
          Refresh
        </button>
      </div>
    );
  };

  const renderPhaseBody = () => {
    const { phase, search, layout } = snapshot;
    const rows = snapshotRows;
    const sections = snapshotSections;

    // A04: Search readiness states MUST NOT report zero hits while index is building/catching up.
    if (phase.phase === "index_preparing" || (search.is_active && search.readiness === "preparing")) {
      return <EmptyState kind="index_preparing" />;
    }
    if (
      (phase.phase === "index_catching_up" || (search.is_active && search.readiness === "catching_up")) &&
      rows.length === 0
    ) {
      return <EmptyState kind="index_catching_up" />;
    }
    if (phase.phase === "disconnected") {
      return (
        <EmptyState
          kind="disconnected"
          action={
            <button type="button" className="trove-btn" onClick={() => onIntent({ kind: "refresh" })}>
              Retry
            </button>
          }
        />
      );
    }
    if (phase.phase === "permission_denied") {
      return <EmptyState kind="permission_denied" />;
    }
    if (phase.phase === "stale") {
      return (
        <EmptyState
          kind="stale"
          action={
            <button type="button" className="trove-btn" onClick={() => onIntent({ kind: "refresh" })}>
              Reload view
            </button>
          }
        />
      );
    }
    if (phase.phase === "error") {
      return (
        <EmptyState
          kind="error"
          description={phase.error.message}
          errorId={phase.error.error_id ?? null}
          action={
            phase.error.retryable ? (
              <button type="button" className="trove-btn" onClick={() => onIntent({ kind: "refresh" })}>
                Retry
              </button>
            ) : undefined
          }
        />
      );
    }
    if (phase.phase === "loading" && rows.length === 0) {
      return (
        <div role="status" className="trove-empty-state" data-testid="view-loading">
          Loading {snapshot.title}…
        </div>
      );
    }
    if (layout === "column" && snapshot.column_navigator) {
      const nav = snapshot.column_navigator;
      const navColumns = nav.columns ?? [];
      const collapsedAncestors = nav.breadcrumb_collapsed_ancestors ?? [];
      const visibleColumnIndices = nav.visible_column_indices ?? [];
      return (
        <div data-testid="view-column-layout">
          <div className="trove-toolbar-group" style={{ marginBottom: "8px" }}>
            <button
              type="button"
              className="trove-btn"
              disabled={navColumns.length <= 1 && !nav.inspector_file}
              onClick={() => onIntent({ kind: "column_back" })}
            >
              Back
            </button>
            {collapsedAncestors.length > 0 && (
              <span className="trove-disabled-reason" data-testid="column-breadcrumbs">
                {collapsedAncestors.join(" / ")}
              </span>
            )}
          </div>
          <div className="trove-column-browser">
            {visibleColumnIndices.map((colIdx) => {
              const col = navColumns[colIdx];
              if (!col) return null;
              const colRows = col.rows ?? [];
              return (
                <section
                  key={`${col.column_index}-${col.title}`}
                  className="trove-column-pane"
                  aria-label={col.title}
                >
                  <div className="trove-section-header">
                    <span>{col.title}</span>
                    <span>{colRows.length}</span>
                  </div>
                  {colRows.map((row) => (
                    <button
                      key={row.row_id}
                      type="button"
                      className="trove-list-row"
                      aria-selected={col.selection === row.row_id}
                      onClick={() =>
                        onIntent({
                          kind: "column_select_entry",
                          column_index: col.column_index,
                          row_id: row.row_id,
                        })
                      }
                      onDoubleClick={() => activateRow(row.row_id)}
                    >
                      <span className="trove-row-title">{row.title}</span>
                    </button>
                  ))}
                  {col.has_more && (
                    <button
                      type="button"
                      className="trove-btn trove-btn-quiet"
                      onClick={() =>
                        onIntent({ kind: "column_request_page", column_index: col.column_index })
                      }
                    >
                      Load more
                    </button>
                  )}
                </section>
              );
            })}
            {nav.inspector_file && (
              <aside className="trove-column-pane" aria-label="Selected file preview">
                <div className="trove-section-header">
                  <span>File</span>
                </div>
                <div style={{ padding: "10px" }}>
                  <strong>{nav.inspector_file.title}</strong>
                  {nav.inspector_file.subtitle && (
                    <p className="trove-row-subtitle">{nav.inspector_file.subtitle}</p>
                  )}
                </div>
              </aside>
            )}
          </div>
        </div>
      );
    }

    if (rows.length === 0 || phase.phase === "empty") {
      return <EmptyState kind="empty" />;
    }

    if (layout === "gallery") {
      return (
        <KeyboardList
          ariaLabel={`${snapshot.title} gallery`}
          rowIds={rowIds}
          selectedRowId={snapshot.selection}
          onSelectRow={(rowId) => onIntent({ kind: "select", row_id: rowId })}
          onActivateRow={activateRow}
          onKeyShortcut={handleListShortcut}
          className="trove-gallery-grid"
        >
          {rows.map((row) => {
            const selected = snapshot.selection === row.row_id;
            return (
              <div
                key={row.row_id}
                role="option"
                aria-selected={selected}
                tabIndex={selected ? 0 : -1}
                data-row-id={row.row_id}
                className="trove-gallery-card"
                onClick={() => onIntent({ kind: "select", row_id: row.row_id })}
                onDoubleClick={() => activateRow(row.row_id)}
              >
                <div className="trove-gallery-thumb">
                  {renderRowThumbnail
                    ? renderRowThumbnail(row)
                    : (row.media_ref?.media_kind ?? "No preview")}
                </div>
                <span className="trove-row-title">{row.title}</span>
                {row.fields && row.fields.length > 0 && (
                  <div className="trove-row-fields">
                    {row.fields.map((field) => (
                      <span key={field.key}>{formatRowField(field)}</span>
                    ))}
                  </div>
                )}
              </div>
            );
          })}
        </KeyboardList>
      );
    }

    // List layout
    return (
      <div data-testid="view-list-layout" data-compact={snapshot.list_columns.is_compact ? "true" : "false"}>
        {snapshot.list_columns.show_sticky_header && headerColumns.length > 0 && (
          <VirtualListHeader
            columns={headerColumns}
            sortField={sortField ?? null}
            sortDirection={sortDirection ?? null}
            {...(onSortColumn ? { onSort: onSortColumn } : {})}
            onResizeColumn={(fieldKey, width) =>
              onIntent({ kind: "resize_list_column", field_key: fieldKey, width })
            }
            onReorderColumn={(fromIndex, toIndex) =>
              onIntent({ kind: "reorder_list_column", from_index: fromIndex, to_index: toIndex })
            }
          />
        )}

        {sections.length > 0 && (
          <div data-testid="view-sections">
            {sections.map((section) => (
              <div key={section.section_id} className="trove-section-header">
                <span>
                  {section.label}
                  {section.continued_from_previous ? " (continued)" : ""}
                </span>
                <span>{section.total_items}</span>
              </div>
            ))}
          </div>
        )}

        <KeyboardList
          ariaLabel={`${snapshot.title} rows`}
          rowIds={rowIds}
          selectedRowId={snapshot.selection}
          onSelectRow={(rowId) => onIntent({ kind: "select", row_id: rowId })}
          onActivateRow={activateRow}
          onKeyShortcut={handleListShortcut}
        >
          {rows.map((row) => {
            const selected = snapshot.selection === row.row_id;
            return (
              <KeyboardListRow
                key={row.row_id}
                rowId={row.row_id}
                selected={selected}
                onSelect={(id) => onIntent({ kind: "select", row_id: id })}
                onActivate={activateRow}
              >
                <div className="trove-row-main">
                  {renderRowThumbnail && (
                    <span className="trove-row-thumb">{renderRowThumbnail(row)}</span>
                  )}
                  <div className="trove-row-title-block">
                    <span className="trove-row-title">{row.title}</span>
                    {row.subtitle && <span className="trove-row-subtitle">{row.subtitle}</span>}
                  </div>
                </div>

                {row.fields && row.fields.length > 0 && (
                  <div className="trove-row-fields">
                    {row.fields.map((field) => (
                      <span key={field.key} data-field-key={field.key}>
                        {formatRowField(field)}
                      </span>
                    ))}
                  </div>
                )}

                {row.badges && row.badges.length > 0 && (
                  <div className="trove-toolbar-group">
                    {row.badges.map((badge) => (
                      <span key={badge.key} className="trove-badge" data-tone={badge.tone}>
                        {badge.label}
                      </span>
                    ))}
                  </div>
                )}

                {row.available_actions && row.available_actions.length > 0 && (
                  <div
                    className="trove-toolbar-group"
                    onClick={(e) => e.stopPropagation()}
                  >
                    {row.available_actions.map((action) => (
                      <CapabilityButton
                        key={action.key}
                        allowed={action.enabled}
                        disabledReason={action.disabled_reason ?? null}
                        data-row-action={action.key}
                        onClick={() => onRunRowAction?.(row, action)}
                      >
                        {action.key}
                      </CapabilityButton>
                    ))}
                  </div>
                )}
              </KeyboardListRow>
            );
          })}
        </KeyboardList>
      </div>
    );
  };

  return (
    <section
      className={className ? `trove-panel ${className}` : "trove-panel"}
      aria-label={snapshot.title}
      data-testid="view-browser-panel"
      data-session-id={snapshot.session_id}
      data-layout={snapshot.layout}
      onKeyDown={handleContainerKeyDown}
    >
      <header className="trove-panel-toolbar">
        <div className="trove-toolbar-group">
          <h2 className="trove-panel-title">{snapshot.title}</h2>
          {snapshot.search.is_active && snapshot.search.readiness === "catching_up" && (
            <StatusBadge status="IndexCatchingUp" />
          )}
          {!effectiveCanRate && rateDisabledReason && (
            <span className="trove-disabled-reason" data-testid="view-rate-disabled-reason">
              {rateDisabledReason}
            </span>
          )}
        </div>

        <div className="trove-toolbar-group">
          {supportedLayouts.length > 1 && (
            <div role="group" aria-label="View layout" className="trove-toolbar-group">
              {supportedLayouts.map((mode) => (
                <button
                  key={mode}
                  type="button"
                  className={mode === snapshot.layout ? "trove-btn trove-btn-primary" : "trove-btn"}
                  aria-pressed={mode === snapshot.layout}
                  data-layout-button={mode}
                  onClick={() => onIntent({ kind: "set_layout", layout: mode })}
                >
                  {LAYOUT_LABELS[mode]}
                </button>
              ))}
            </div>
          )}

          {snapshot.capabilities.can_search && (
            snapshot.search.input_expanded ? (
              <div className="trove-toolbar-group" data-testid="search-bar">
                <input
                  type="search"
                  className="trove-input"
                  aria-label="Search view"
                  placeholder="Search…"
                  value={draftQuery}
                  data-testid="view-search-input"
                  onChange={(e) => {
                    const native = e.nativeEvent as Event & { readonly isComposing?: boolean };
                    handleSearchChange(e.target.value, Boolean(native?.isComposing));
                  }}
                  onCompositionStart={handleCompositionStart}
                  onCompositionEnd={(e) => handleCompositionEnd(e.currentTarget.value)}
                  onKeyDown={handleSearchKeyDown}
                  onBlur={() => onIntent({ kind: "collapse_search_input" })}
                />
                <button
                  type="button"
                  className="trove-btn trove-btn-quiet"
                  aria-label="Exit search"
                  data-testid="view-search-exit"
                  onMouseDown={(e) => e.preventDefault()}
                  onClick={() => {
                    clearPendingDebounce();
                    onIntent({ kind: "exit_search" });
                  }}
                >
                  Esc
                </button>
              </div>
            ) : (
              <button
                type="button"
                className="trove-btn"
                aria-label="Search"
                data-testid="view-search-trigger"
                data-search-active={snapshot.search.is_active ? "true" : "false"}
                onClick={() => onIntent({ kind: "enter_search" })}
              >
                {snapshot.search.is_active ? `Search: ${snapshot.search.query_text}` : "Search"}
              </button>
            )
          )}

          {onReRandomize && (
            <CapabilityButton
              allowed={snapshot.capabilities.can_rerandomize}
              disabledReason="Re-randomize is only available for views with a random order rule"
              data-testid="view-rerandomize-button"
              onClick={onReRandomize}
            >
              Re-randomize
            </CapabilityButton>
          )}

          {onOpenViewEditor && (
            <CapabilityButton
              allowed={effectiveCanEdit}
              disabledReason={editDisabledReason ?? "Editing is disabled for this view source"}
              data-testid="view-edit-button"
              onClick={onOpenViewEditor}
            >
              Edit view
            </CapabilityButton>
          )}
        </div>
      </header>

      {renderRefreshNotice()}
      {snapshot.media_error && (
        <div className="trove-banner" data-tone="error" role="alert">
          <span>{snapshot.media_error.message}</span>
          {snapshot.media_error.error_id && (
            <span className="trove-error-id">{snapshot.media_error.error_id}</span>
          )}
        </div>
      )}

      {renderPhaseBody()}

      <footer className="trove-pagination" data-testid="view-pagination">
        <button
          type="button"
          className="trove-btn"
          disabled={!snapshot.has_previous}
          data-testid="view-page-prev"
          onClick={() => onIntent({ kind: "request_page", direction: { direction: "prev" } })}
        >
          Previous page
        </button>
        <span>
          {snapshotRows.length} shown · {snapshot.total_rows} total
        </span>
        <button
          type="button"
          className="trove-btn"
          disabled={!snapshot.has_next}
          data-testid="view-page-next"
          onClick={() => onIntent({ kind: "request_page", direction: { direction: "next" } })}
        >
          Next page
        </button>
      </footer>
    </section>
  );
}
