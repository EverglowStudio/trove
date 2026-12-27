import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import type { KeyboardEvent, ReactNode } from "react";
import {
  CapabilityButton,
  describeRating100,
  EmptyState,
  isEditableEventTarget,
  StatusBadge,
  VirtualizedGrid,
  VirtualizedList,
  VirtualListHeader,
} from "@trove/components";
import type {
  ListHeaderColumn,
  StarRating,
  VirtualListSection,
  VirtualRestoreAnchor,
  VirtualViewportChange,
} from "@trove/components";
import { humanizeActionKey, humanizeFieldKey } from "./ActionBarPanel.tsx";
import { generateUuidV7 } from "./format.ts";
import type {
  AvailableAction,
  ColumnState,
  FieldDisplayValue,
  ItemVersion,
  RandomOrderRuleDescriptor,
  RenderedRowGroup,
  RowFieldValue,
  SectionSnapshot,
  ViewFieldDisplay,
  ViewIntent,
  ViewLayout,
  ViewRow,
  ViewSessionSnapshot,
  ViewportAnchorState,
} from "./types.ts";
import { useSnapshotInput } from "./useSnapshotInput.ts";
import type { SnapshotInputProps } from "./useSnapshotInput.ts";

export interface ViewBrowserPanelBaseProps {
  readonly onIntent: (intent: ViewIntent) => void;
  readonly onRateRow?: (row: ViewRow, stars: StarRating) => void;
  readonly onClearRowRating?: (row: ViewRow) => void;
  readonly onRunRowAction?: (
    row: ViewRow,
    action: AvailableAction,
    payload?: unknown,
  ) => void;
  readonly onSortColumn?: (fieldKey: string) => void;
  readonly sortField?: string | null;
  readonly sortDirection?: "asc" | "desc" | null;
  readonly onOpenViewEditor?: () => void;
  readonly onReRandomize?: () => void;
  readonly onReRandomizeRule?: (ruleKey: string, definitionVersion: ItemVersion | null) => void;
  readonly onViewportAnchorChange?: (anchor: ViewportAnchorState) => void;
  /** Sink 5: Reports only this pane's visible row index range `[visibleStart, visibleEnd)` to Rust coordinator. */
  readonly onVisibleRangeChange?: (visibleStart: number, visibleEnd: number) => void;
  readonly restoreAnchor?: VirtualRestoreAnchor | null;
  readonly conflictMessage?: string | null;
  readonly onReloadDefinition?: () => void;
  readonly presentationFields?: readonly ViewFieldDisplay[];
  readonly galleryTileWidth?: number;
  readonly onGalleryTileWidthChange?: (tileWidth: number) => void;
  readonly rowHeight?: number;
  readonly estimatedViewportHeight?: number;
  readonly canRate?: boolean;
  readonly rateDisabledReason?: string | null;
  readonly canEditView?: boolean;
  readonly editDisabledReason?: string | null;
  readonly searchDebounceMs?: number;
  readonly renderRowThumbnail?: (row: ViewRow) => ReactNode;
  readonly toolbarTrailing?: ReactNode;
  readonly createCommandId?: () => string;
  readonly className?: string;
}

export type ViewBrowserPanelProps = SnapshotInputProps<ViewSessionSnapshot> &
  ViewBrowserPanelBaseProps;

const READ_NAV_ACTION_KEYS = new Set([
  "item.open",
  "item.preview",
  "item.inspect",
  "work.open",
  "work.preview",
  "work.inspect",
  "media.open",
  "media.preview",
  "view.open",
  "view.refresh",
  "job.viewResults",
  "subscription.viewRuns",
]);

const TITLE_FIELD_KEYS = new Set(["work.title", "file.title", "dir.name"]);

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

function renderNeutralThumbPlaceholder(row: ViewRow): ReactNode {
  const isDir = Boolean(row.binding?.is_directory);
  const kind = row.media_ref?.media_kind;
  return (
    <span className="trove-thumb-placeholder" aria-hidden="true">
      <svg
        width="18"
        height="18"
        viewBox="0 0 16 16"
        fill="none"
        stroke="currentColor"
        strokeWidth="1.4"
        strokeLinecap="round"
        strokeLinejoin="round"
        className="trove-thumb-placeholder-icon"
        aria-hidden="true"
      >
        {isDir ? (
          <path d="M2.25 4.75a1.5 1.5 0 0 1 1.5-1.5h2.7l1.3 1.5h4.5a1.5 1.5 0 0 1 1.5 1.5v5a1.5 1.5 0 0 1-1.5 1.5h-8.5a1.5 1.5 0 0 1-1.5-1.5v-6.5Z" />
        ) : kind === "video" ? (
          <>
            <rect x="2" y="3.25" width="12" height="9.5" rx="1.75" />
            <path d="M6.75 6.25 10.25 8l-3.5 1.75v-3.5Z" fill="currentColor" stroke="none" />
          </>
        ) : kind === "audio" ? (
          <>
            <path d="M6 11.25V4.5l6-1.25v6.75" />
            <circle cx="4.5" cy="11.5" r="1.5" />
            <circle cx="10.5" cy="10.25" r="1.5" />
          </>
        ) : kind === "comic" ? (
          <>
            <path d="M2.5 3.5h4.25A1.25 1.25 0 0 1 8 4.75v8a1.25 1.25 0 0 0-1.25-1.25H2.5v-8Z" />
            <path d="M13.5 3.5H9.25A1.25 1.25 0 0 0 8 4.75v8a1.25 1.25 0 0 1 1.25-1.25h4.25v-8Z" />
          </>
        ) : (
          <>
            <rect x="2.25" y="3" width="11.5" height="10" rx="1.75" />
            <circle cx="5.75" cy="6.25" r="1" fill="currentColor" stroke="none" />
            <path d="m3.5 11.25 3-3 2.25 2 1.75-1.75 2 2.75" />
          </>
        )}
      </svg>
    </span>
  );
}

function findMatchingFieldForColumn(
  visibleFields: readonly RowFieldValue[],
  columnKey: string,
): RowFieldValue | undefined {
  const exact = visibleFields.find((f) => f.key === columnKey);
  if (exact) return exact;
  if (columnKey === "work.rating") {
    return visibleFields.find((f) => f.key === "work.rating100");
  }
  if (columnKey === "work.rating100") {
    return visibleFields.find((f) => f.key === "work.rating");
  }
  return undefined;
}

/**
 * Sink 6: Project Rust `ViewSnapshot.rendered_groups` verbatim into `VirtualListSection[]`
 * without client-side `group_path` splitting or ancestor deduplication.
 *
 * Falls back to flat `sections` only when a test fixture omits `rendered_groups`.
 */
function buildVirtualSections(
  renderedGroups: readonly RenderedRowGroup[] | undefined,
  sections: readonly SectionSnapshot[],
  rows: readonly ViewRow[],
): readonly VirtualListSection[] {
  if (renderedGroups && renderedGroups.length > 0) {
    const result: VirtualListSection[] = [];
    for (const group of renderedGroups) {
      for (const ancestor of group.ancestor_headers ?? []) {
        result.push({
          id: ancestor.section_id,
          title: ancestor.label,
          startIndex: group.flat_row_offset,
          count: 0,
          level: ancestor.level,
          continuedFromPrevious: ancestor.continued_from_previous,
          totalItems: ancestor.total_items,
        });
      }
      if (group.header) {
        result.push({
          id: group.header.section_id,
          title: group.header.label,
          startIndex: group.flat_row_offset,
          count: group.row_count,
          level: group.header.level,
          continuedFromPrevious: group.header.continued_from_previous,
          totalItems: group.header.total_items,
        });
      }
    }
    return result;
  }

  if (sections.length === 0) return [];
  return sections.map((section) => ({
    id: section.section_id,
    title: section.label,
    startIndex: 0,
    count: Math.min(section.total_items, rows.length),
    level: section.level,
    continuedFromPrevious: section.continued_from_previous,
    totalItems: section.total_items,
  }));
}

function formatRandomRuleLabel(rule: RandomOrderRuleDescriptor): string {
  const scopeLabel =
    rule.scope.length === 0 ? "Top-Level Order" : rule.scope.join(" / ");
  return `${scopeLabel} (Layer ${rule.order_index + 1} · ${rule.seed_fingerprint.slice(0, 8)})`;
}

function isWriteActionKey(actionKey: string): boolean {
  return !READ_NAV_ACTION_KEYS.has(actionKey);
}

export function ViewBrowserPanel(props: ViewBrowserPanelProps) {
  const {
    onIntent,
    onRateRow,
    onClearRowRating,
    onRunRowAction,
    onSortColumn,
    sortField,
    sortDirection,
    onOpenViewEditor,
    onReRandomize,
    onReRandomizeRule,
    onViewportAnchorChange,
    onVisibleRangeChange,
    restoreAnchor,
    conflictMessage,
    onReloadDefinition,
    presentationFields,
    galleryTileWidth: controlledTileWidth,
    onGalleryTileWidthChange,
    rowHeight = 46,
    estimatedViewportHeight = 480,
    canRate,
    rateDisabledReason,
    canEditView,
    editDisabledReason,
    searchDebounceMs = 250,
    renderRowThumbnail,
    toolbarTrailing,
    createCommandId = generateUuidV7,
    className,
  } = props;

  const snapshot = useSnapshotInput(props);

  // Local input draft for IME-safe search bar without mutating Rust snapshot.
  const [draftQuery, setDraftQuery] = useState(snapshot.search.query_text);
  const [uncontrolledTileWidth, setUncontrolledTileWidth] = useState(180);
  const [randomMenuOpen, setRandomMenuOpen] = useState(false);
  const [openStarPickerKey, setOpenStarPickerKey] = useState<string | null>(null);

  const searchInputRef = useRef<HTMLInputElement | null>(null);
  const isComposingRef = useRef(false);
  const debounceTimerRef = useRef<ReturnType<typeof setTimeout> | null>(null);
  const pageDedupRef = useRef<{ next: string | null; prev: string | null }>({
    next: null,
    prev: null,
  });
  const columnPageDedupRef = useRef<Map<string, string>>(new Map());

  const effectiveTileWidth = controlledTileWidth ?? uncontrolledTileWidth;

  useEffect(() => {
    if (!isComposingRef.current) {
      setDraftQuery(snapshot.search.query_text);
    }
  }, [snapshot.search.query_text, snapshot.search.is_active]);

  useEffect(() => {
    if (snapshot.search.input_expanded && searchInputRef.current) {
      if (typeof document === "undefined" || document.activeElement !== searchInputRef.current) {
        searchInputRef.current.focus?.();
      }
    }
  }, [snapshot.search.input_expanded]);

  useEffect(() => {
    setRandomMenuOpen(false);
    setOpenStarPickerKey(null);
  }, [snapshot.view_id, snapshot.generation]);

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
      // Never dispatch search queries mid-IME composition.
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

  const readOnlyCeiling = Boolean(snapshot.read_only_ceiling);
  const effectiveCanRate = !readOnlyCeiling && (canRate ?? true) && snapshot.capabilities.can_rate;
  const effectiveCanEdit = !readOnlyCeiling && (canEditView ?? true) && snapshot.capabilities.can_edit_view;
  const effectiveCanReRandomize = !readOnlyCeiling && snapshot.capabilities.can_rerandomize;

  const snapshotRows = snapshot.rows ?? [];
  const snapshotSections = snapshot.sections ?? [];
  const supportedLayouts = snapshot.capabilities.supported_layouts ?? [];
  const visibleColumns = snapshot.list_columns?.visible_columns ?? [];
  const randomOrderRules = snapshot.random_order_rules ?? [];

  // Immediately close open menus/popovers if write/re-randomize permissions are revoked live!
  useEffect(() => {
    if (!effectiveCanReRandomize || randomOrderRules.length <= 1) {
      setRandomMenuOpen(false);
    }
  }, [effectiveCanReRandomize, randomOrderRules.length]);

  useEffect(() => {
    if (readOnlyCeiling || !effectiveCanRate) {
      setOpenStarPickerKey(null);
    }
  }, [effectiveCanRate, readOnlyCeiling]);

  const effectiveSortField = sortField !== undefined ? sortField : (snapshot.active_sort_field ?? null);
  const effectiveSortDirection =
    sortDirection !== undefined ? sortDirection : (snapshot.active_sort_direction ?? null);

  // Honor custom presentation fields / `list_columns.visible_columns` strictly in BOTH wide and compact rows.
  const presentationFieldKeys = useMemo(() => {
    const keys = new Set<string>();
    if (presentationFields && presentationFields.length > 0) {
      for (const field of presentationFields) {
        keys.add(field.key);
      }
    } else if (visibleColumns.length > 0) {
      for (const col of visibleColumns) {
        keys.add(col.field_key);
      }
    }
    return keys;
  }, [presentationFields, visibleColumns]);

  const allowsWorkSource = useMemo(() => {
    if (presentationFieldKeys.size > 0) {
      return (
        presentationFieldKeys.has("work.source") ||
        presentationFieldKeys.has("work.sourceProvider")
      );
    }
    return snapshot.source_kind !== "works";
  }, [presentationFieldKeys, snapshot.source_kind]);

  const { rowsById, rowIndexById } = useMemo(() => {
    const byId = new Map<string, ViewRow>();
    const indexById = new Map<string, number>();
    for (let i = 0; i < snapshotRows.length; i += 1) {
      const row = snapshotRows[i];
      if (!row) continue;
      byId.set(row.row_id, row);
      indexById.set(row.row_id, i);
    }
    return { rowsById: byId, rowIndexById: indexById };
  }, [snapshotRows]);

  const virtualSections = useMemo(
    () => buildVirtualSections(snapshot.rendered_groups, snapshotSections, snapshotRows),
    [snapshot.rendered_groups, snapshotRows, snapshotSections],
  );

  const headerColumns = useMemo<ListHeaderColumn[]>(
    () =>
      visibleColumns.map((col) => ({
        fieldKey: col.field_key,
        label: col.label.includes(".") ? humanizeFieldKey(col.label) : col.label,
        width: col.width,
        minWidth: col.min_width,
        sortable: col.sortable,
      })),
    [visibleColumns],
  );

  const effectiveRestoreAnchor = useMemo<VirtualRestoreAnchor | null>(() => {
    if (restoreAnchor !== undefined) return restoreAnchor;
    if (snapshot.viewport_anchor?.first_visible_row_id) {
      return {
        key: snapshot.viewport_anchor.first_visible_row_id,
        pixelOffset: snapshot.viewport_anchor.pixel_offset,
        token: `${snapshot.generation}:${snapshot.revision}:${snapshot.viewport_anchor.first_visible_row_id}`,
      };
    }
    return null;
  }, [restoreAnchor, snapshot.generation, snapshot.revision, snapshot.viewport_anchor]);

  const firstRowKey = snapshotRows[0]?.row_id ?? "";
  const lastRowKey = snapshotRows[snapshotRows.length - 1]?.row_id ?? "";

  const handleReachEnd = useCallback(() => {
    if (!snapshot.has_next || snapshot.phase.phase === "loading") return;
    const token = `${snapshot.generation}:next:${firstRowKey}:${lastRowKey}`;
    if (pageDedupRef.current.next === token) return;
    pageDedupRef.current.next = token;
    onIntent({ kind: "request_page", direction: { direction: "next" } });
  }, [firstRowKey, lastRowKey, onIntent, snapshot.generation, snapshot.has_next, snapshot.phase.phase]);

  const handleReachStart = useCallback(() => {
    if (!snapshot.has_previous || snapshot.phase.phase === "loading") return;
    const token = `${snapshot.generation}:prev:${firstRowKey}:${lastRowKey}`;
    if (pageDedupRef.current.prev === token) return;
    pageDedupRef.current.prev = token;
    onIntent({ kind: "request_page", direction: { direction: "prev" } });
  }, [firstRowKey, lastRowKey, onIntent, snapshot.generation, snapshot.has_previous, snapshot.phase.phase]);

  const handleColumnReachBoundary = useCallback(
    (col: ColumnState, direction: "next" | "prev") => {
      if (col.loading) return;
      if (direction === "next" && !col.has_more) return;
      if (direction === "prev" && !col.has_prev) return;
      const colRows = col.rows ?? [];
      const firstKey = colRows[0]?.row_id ?? "";
      const lastKey = colRows[colRows.length - 1]?.row_id ?? "";
      const mapKey = `${col.column_index}:${direction}`;
      const token = `${col.generation}:${direction}:${firstKey}:${lastKey}`;
      if (columnPageDedupRef.current.get(mapKey) === token) return;
      columnPageDedupRef.current.set(mapKey, token);
      if (direction === "next") {
        onIntent({ kind: "column_request_page", column_index: col.column_index });
      } else {
        onIntent({ kind: "column_request_prev_page", column_index: col.column_index });
      }
    },
    [onIntent],
  );

  const handleViewportChange = useCallback(
    (change: VirtualViewportChange) => {
      if (onVisibleRangeChange && change.visibleKeys.length > 0) {
        let minIdx = Number.POSITIVE_INFINITY;
        let maxIdx = -1;
        for (const key of change.visibleKeys) {
          const idx = rowIndexById.get(key);
          if (idx !== undefined) {
            if (idx < minIdx) minIdx = idx;
            if (idx > maxIdx) maxIdx = idx;
          }
        }
        if (maxIdx >= minIdx && Number.isFinite(minIdx)) {
          onVisibleRangeChange(minIdx, maxIdx + 1);
        }
      }
      if (!onViewportAnchorChange || !change.firstVisibleKey) return;
      onViewportAnchorChange({
        first_visible_row_id: change.firstVisibleKey,
        pixel_offset: change.pixelOffset,
        visible_row_ids: change.visibleKeys,
      });
    },
    [onViewportAnchorChange, onVisibleRangeChange, rowIndexById],
  );

  const activateRow = useCallback(
    (rowId: string, fallbackRow?: ViewRow) => {
      const row = rowsById.get(rowId) ?? fallbackRow;
      // Never forge or dispatch media opening for directory entries.
      if (row?.binding?.is_directory) {
        return;
      }
      // Rust routes MediaOpenReady to the workspace after resolving the row.
      onIntent({ kind: "open_media", row_id: rowId, member_index: null });
    },
    [onIntent, rowsById],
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

  const triggerReRandomizeRule = useCallback(
    (rule: RandomOrderRuleDescriptor) => {
      setRandomMenuOpen(false);
      if (!effectiveCanReRandomize) return;
      if (onReRandomizeRule) {
        onReRandomizeRule(rule.rule_key, snapshot.definition_version ?? null);
      } else {
        onIntent({
          kind: "re_randomize_rule",
          command_id: createCommandId(),
          rule_key: rule.rule_key,
          scope: rule.scope,
          order_index: rule.order_index,
          expected_version: snapshot.definition_version ?? null,
        });
      }
    },
    [
      createCommandId,
      effectiveCanReRandomize,
      onIntent,
      onReRandomizeRule,
      snapshot.definition_version,
    ],
  );

  const handleReRandomizeButtonClick = useCallback(() => {
    if (!effectiveCanReRandomize) {
      setRandomMenuOpen(false);
      return;
    }
    if (randomOrderRules.length > 1) {
      setRandomMenuOpen((open) => !open);
      return;
    }
    if (randomOrderRules.length === 1) {
      const onlyRule = randomOrderRules[0]!;
      if (onReRandomizeRule) {
        onReRandomizeRule(onlyRule.rule_key, snapshot.definition_version ?? null);
      } else if (onReRandomize) {
        onReRandomize();
      } else {
        triggerReRandomizeRule(onlyRule);
      }
      return;
    }
    onReRandomize?.();
  }, [
    effectiveCanReRandomize,
    onReRandomize,
    onReRandomizeRule,
    randomOrderRules,
    snapshot.definition_version,
    triggerReRandomizeRule,
  ]);

  const filterVisibleRowFields = useCallback(
    (row: ViewRow): readonly RowFieldValue[] => {
      const fields = row.fields ?? [];
      if (fields.length === 0) return [];
      if (presentationFieldKeys.size === 0) {
        if (snapshot.source_kind === "works" && !allowsWorkSource) {
          return fields.filter(
            (f) => f.key !== "work.source" && f.key !== "work.sourceProvider",
          );
        }
        return fields;
      }
      return fields.filter(
        (field) =>
          presentationFieldKeys.has(field.key) && !TITLE_FIELD_KEYS.has(field.key),
      );
    },
    [allowsWorkSource, presentationFieldKeys, snapshot.source_kind],
  );

  const shouldShowSubtitle = useCallback(
    (row: ViewRow): boolean => {
      if (!row.subtitle) return false;
      if (snapshot.source_kind === "works" && !allowsWorkSource) {
        return false;
      }
      return true;
    },
    [allowsWorkSource, snapshot.source_kind],
  );

  const renderRowActions = useCallback(
    (row: ViewRow) => {
      const actions = row.available_actions ?? [];
      if (actions.length === 0) return null;
      return (
        <div
          className="trove-toolbar-group"
          onClick={(e) => e.stopPropagation()}
          onDoubleClick={(e) => e.stopPropagation()}
        >
          {actions.map((action) => {
            const isRatingAction =
              action.key === "work.rate" ||
              action.key === "work.clearRating" ||
              action.key === "work.clear_rating";
            const blockedByReadOnly = readOnlyCeiling && isWriteActionKey(action.key);
            const blockedByRateCap = isRatingAction && !effectiveCanRate;
            const allowed = action.enabled && !blockedByReadOnly && !blockedByRateCap;
            const disabledReason =
              action.disabled_reason ??
              (blockedByReadOnly
                ? "Read-only ceiling active"
                : blockedByRateCap
                  ? (rateDisabledReason ?? "Rating is disabled for this view")
                  : "Action unavailable");

            const requiresStarsInput =
              action.input === "stars" ||
              (action.key === "work.rate" && (action.input === undefined || action.input === null));
            const pickerKey = `${row.row_id}::${action.key}`;
            const pickerOpen = requiresStarsInput && openStarPickerKey === pickerKey && allowed;

            if (requiresStarsInput) {
              return (
                <div key={action.key} className="trove-dropdown-anchor">
                  <CapabilityButton
                    allowed={allowed}
                    disabledReason={disabledReason}
                    aria-haspopup="menu"
                    aria-expanded={pickerOpen}
                    data-testid={`row-action-${row.row_id}-${action.key}`}
                    data-row-action={action.key}
                    onClick={() => {
                      if (!allowed) return;
                      setOpenStarPickerKey((prev) => (prev === pickerKey ? null : pickerKey));
                    }}
                  >
                    {humanizeActionKey(action.key)}
                  </CapabilityButton>
                  {pickerOpen && (
                    <div
                      role="group"
                      aria-label={`Rate ${row.title}`}
                      className="trove-dropdown-menu trove-toolbar-group"
                      data-testid={`row-action-stars-${row.row_id}-${action.key}`}
                    >
                      {([1, 2, 3, 4, 5] as const).map((stars) => (
                        <button
                          key={stars}
                          type="button"
                          className="trove-btn trove-btn-quiet"
                          data-testid={`row-action-star-${row.row_id}-${stars}`}
                          onClick={() => {
                            setOpenStarPickerKey(null);
                            if (!allowed) return;
                            onRunRowAction?.(row, action, { kind: "stars", stars });
                          }}
                        >
                          {stars}★
                        </button>
                      ))}
                      <button
                        type="button"
                        className="trove-btn trove-btn-quiet"
                        data-testid={`row-action-star-${row.row_id}-clear`}
                        onClick={() => {
                          setOpenStarPickerKey(null);
                          if (!allowed) return;
                          onRunRowAction?.(row, action, { kind: "clear" });
                        }}
                      >
                        Clear
                      </button>
                    </div>
                  )}
                </div>
              );
            }

            return (
              <CapabilityButton
                key={action.key}
                allowed={allowed}
                disabledReason={disabledReason}
                data-testid={`row-action-${row.row_id}-${action.key}`}
                data-row-action={action.key}
                onClick={() => {
                  if (!allowed) return;
                  if (action.key === "work.clearRating" || action.key === "work.clear_rating") {
                    onRunRowAction?.(row, action, { kind: "clear" });
                  } else {
                    onRunRowAction?.(row, action);
                  }
                }}
              >
                {humanizeActionKey(action.key)}
              </CapabilityButton>
            );
          })}
        </div>
      );
    },
    [effectiveCanRate, onRunRowAction, openStarPickerKey, rateDisabledReason, readOnlyCeiling],
  );

  const effectiveConflictMessage = useMemo(() => {
    if (conflictMessage) return conflictMessage;
    const err = snapshot.last_refresh_error;
    if (err && (err.code === "conflict" || err.code === "version_changed")) {
      return err.message;
    }
    return null;
  }, [conflictMessage, snapshot.last_refresh_error]);

  const showReRandomizeControl =
    snapshot.capabilities.can_rerandomize || randomOrderRules.length > 0;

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
          onClick={() => onIntent({ kind: "apply_refresh" })}
        >
          Refresh
        </button>
      </div>
    );
  };

  const renderSectionHeader = useCallback(
    (section: VirtualListSection) => {
      const level = section.level ?? 0;
      const count = section.totalItems ?? section.count;
      return (
        <div
          className="trove-section-header trove-view-section-header"
          data-testid={`view-section-${section.id}`}
          data-section-level={level}
          style={level > 0 ? { paddingLeft: `${level * 14}px` } : undefined}
        >
          <span className="trove-view-section-title">
            {section.title}
            {section.continuedFromPrevious ? " (continued)" : ""}
          </span>
          {" "}
          <span
            className="trove-view-section-count"
            data-testid={`view-section-count-${section.id}`}
          >
            {count === 1 ? "1 item" : `${count} items`}
          </span>
        </div>
      );
    },
    [],
  );

  const renderPhaseBody = () => {
    const { phase, search, layout } = snapshot;
    const rows = snapshotRows;

    // Search readiness states MUST NOT report zero hits while index is building/catching up.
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
            <button type="button" className="trove-btn" onClick={() => onIntent({ kind: "apply_refresh" })}>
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
            <button type="button" className="trove-btn" onClick={() => onIntent({ kind: "apply_refresh" })}>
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
              <button type="button" className="trove-btn" onClick={() => onIntent({ kind: "apply_refresh" })}>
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

    // Column mode: multi-column Miller navigator using VirtualizedList per column,
    // supporting bidirectional top/bottom pagination and active search projection!
    if (layout === "column") {
      const nav = snapshot.column_navigator ?? null;
      const showSearchProjection =
        search.is_active &&
        (!nav || nav.columns.length === 0 || rows.length > 0 && nav.columns.every((c) => c.rows.length === 0));

      if (showSearchProjection) {
        const restorePath = search.restore_context?.path ?? [];
        return (
          <div data-testid="view-column-layout" className="trove-column-layout">
            <div className="trove-banner" data-tone="accent" data-testid="column-search-projection">
              <span>
                Search results in column view ({rows.length})
                {restorePath.length > 0
                  ? ` · Press Esc to restore ${restorePath.join(" / ")}`
                  : ""}
              </span>
              <button
                type="button"
                className="trove-btn trove-btn-quiet"
                data-testid="column-search-exit-button"
                onClick={() => onIntent({ kind: "exit_search" })}
              >
                Restore columns (Esc)
              </button>
            </div>
            {rows.length === 0 ? (
              <EmptyState kind="empty" />
            ) : (
              <div className="trove-column-browser">
                <section className="trove-column-pane" aria-label="Search results column">
                  <div className="trove-section-header">
                    <span>Search: {search.query_text || "…"}</span>
                    <span>{rows.length}</span>
                  </div>
                  <VirtualizedList
                    items={rows}
                    getItemKey={(row) => row.row_id}
                    rowHeight={rowHeight}
                    estimatedViewportHeight={estimatedViewportHeight}
                    generation={snapshot.generation}
                    hasNext={snapshot.has_next}
                    hasPrevious={snapshot.has_previous}
                    loading={phase.phase === "loading"}
                    onReachEnd={handleReachEnd}
                    onReachStart={handleReachStart}
                    selectedKey={snapshot.selection ?? null}
                    onSelectKey={(rowId) => onIntent({ kind: "select", row_id: rowId })}
                    onActivateKey={(rowId, row) => activateRow(rowId, row)}
                    onKeyShortcut={handleListShortcut}
                    ariaLabel="Search results column"
                    renderItem={(row) => (
                      <div className="trove-row-main">
                        <div className="trove-row-title-block">
                          <span className="trove-row-title">{row.title}</span>
                          {shouldShowSubtitle(row) && (
                            <span className="trove-row-subtitle">{row.subtitle}</span>
                          )}
                        </div>
                        {renderRowActions(row)}
                      </div>
                    )}
                  />
                </section>
              </div>
            )}
          </div>
        );
      }

      if (nav) {
        const navColumns = nav.columns ?? [];
        const collapsedAncestors = nav.breadcrumb_collapsed_ancestors ?? [];
        const visibleColumnIndices = nav.visible_column_indices ?? [];

        return (
          <div data-testid="view-column-layout" className="trove-column-layout">
            <div className="trove-toolbar-group" style={{ marginBottom: "8px" }}>
              <button
                type="button"
                className="trove-btn"
                disabled={navColumns.length <= 1 && !nav.inspector_file}
                data-testid="column-back-button"
                onClick={() => onIntent({ kind: "column_back" })}
              >
                Back
              </button>
              {collapsedAncestors.length > 0 && (
                <span className="trove-disabled-reason" data-testid="column-breadcrumbs">
                  {collapsedAncestors.join(" / ")}
                </span>
              )}
              {search.is_active && (
                <span className="trove-badge" data-tone="accent" data-testid="column-search-active-badge">
                  Searching: {search.query_text}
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
                    data-testid={`column-pane-${col.column_index}`}
                    data-window-start-index={col.window_start_index ?? 0}
                    data-resident-pages={col.resident_page_count ?? 1}
                  >
                    <div className="trove-section-header">
                      <span>{col.title}</span>
                      <span>{col.loading ? "…" : colRows.length}</span>
                    </div>
                    {col.has_prev && (
                      <button
                        type="button"
                        className="trove-btn trove-btn-quiet"
                        data-testid={`column-page-prev-${col.column_index}`}
                        disabled={col.loading}
                        onClick={() =>
                          onIntent({
                            kind: "column_request_prev_page",
                            column_index: col.column_index,
                          })
                        }
                      >
                        Load previous
                      </button>
                    )}
                    <VirtualizedList
                      items={colRows}
                      getItemKey={(row) => row.row_id}
                      rowHeight={rowHeight}
                      estimatedViewportHeight={Math.min(estimatedViewportHeight, 360)}
                      generation={`${col.column_index}:${col.generation}`}
                      hasNext={col.has_more}
                      hasPrevious={Boolean(col.has_prev)}
                      loading={col.loading}
                      onReachEnd={() => handleColumnReachBoundary(col, "next")}
                      onReachStart={() => handleColumnReachBoundary(col, "prev")}
                      selectedKey={col.selection ?? null}
                      onSelectKey={(rowId) =>
                        onIntent({
                          kind: "column_select_entry",
                          column_index: col.column_index,
                          row_id: rowId,
                        })
                      }
                      onActivateKey={(rowId, row) => {
                        if (row.binding?.is_directory) {
                          onIntent({
                            kind: "column_select_entry",
                            column_index: col.column_index,
                            row_id: rowId,
                          });
                        } else {
                          activateRow(rowId, row);
                        }
                      }}
                      ariaLabel={`${col.title} entries`}
                      className="trove-column-vlist"
                      renderItem={(row) => {
                        const isDir = Boolean(row.binding?.is_directory);
                        return (
                          <div className="trove-row-main">
                            <span className="trove-row-title">{row.title}</span>
                            {isDir && (
                              <span className="trove-disabled-reason" aria-hidden="true">
                                ›
                              </span>
                            )}
                          </div>
                        );
                      }}
                    />
                    {col.has_more && (
                      <button
                        type="button"
                        className="trove-btn trove-btn-quiet"
                        data-testid={`column-page-next-${col.column_index}`}
                        disabled={col.loading}
                        onClick={() =>
                          onIntent({
                            kind: "column_request_page",
                            column_index: col.column_index,
                          })
                        }
                      >
                        Load more
                      </button>
                    )}
                  </section>
                );
              })}
              {nav.inspector_file && (
                <aside
                  className="trove-column-pane"
                  aria-label="Selected file preview"
                  data-testid="column-inspector-file"
                >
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
    }

    if (rows.length === 0 || phase.phase === "empty") {
      return <EmptyState kind="empty" />;
    }

    // Gallery mode: VirtualizedGrid with fixed aspect-ratio placeholders and zoom slider
    if (layout === "gallery") {
      return (
        <div data-testid="view-gallery-layout" className="trove-gallery-layout">
          {snapshotSections.length > 0 && (
            <div className="trove-gallery-section-strip" data-testid="view-sections">
              {snapshotSections.map((section) => (
                <span
                  key={section.section_id}
                  className="trove-chip"
                  data-section-level={section.level}
                >
                  {section.label}
                  {section.continued_from_previous ? " (cont.)" : ""} · {section.total_items}
                </span>
              ))}
            </div>
          )}
          <VirtualizedGrid
            items={rows}
            getItemKey={(row) => row.row_id}
            tileWidth={effectiveTileWidth}
            minTileWidth={120}
            aspectRatio={4 / 3}
            footerHeight={56}
            estimatedViewportHeight={estimatedViewportHeight}
            generation={snapshot.generation}
            hasNext={snapshot.has_next}
            hasPrevious={snapshot.has_previous}
            loading={phase.phase === "loading"}
            onReachEnd={handleReachEnd}
            onReachStart={handleReachStart}
            {...(onViewportAnchorChange || onVisibleRangeChange
              ? { onViewportChange: handleViewportChange }
              : {})}
            restoreAnchor={effectiveRestoreAnchor}
            selectedKey={snapshot.selection ?? null}
            onSelectKey={(rowId) => onIntent({ kind: "select", row_id: rowId })}
            onActivateKey={(rowId, row) => activateRow(rowId, row)}
            onKeyShortcut={handleListShortcut}
            ariaLabel={`${snapshot.title} gallery`}
            className="trove-gallery-vgrid"
            renderTile={(row, _index, meta) => {
              const visibleFields = filterVisibleRowFields(row);
              const highlightedCount = row.highlighted_member_ids?.length ?? 0;
              return (
                <div
                  className="trove-gallery-card"
                  data-selected={meta.selected ? "true" : "false"}
                  style={{ height: "100%" }}
                >
                  <div className="trove-gallery-thumb">
                    {(renderRowThumbnail ? renderRowThumbnail(row) : null) ??
                      renderNeutralThumbPlaceholder(row)}
                  </div>
                  <div className="trove-row-title-block">
                    <span className="trove-row-title">{row.title}</span>
                    {highlightedCount > 0 && (
                      <span
                        className="trove-badge"
                        data-tone="accent"
                        data-testid="row-batch-highlight-badge"
                      >
                        +{highlightedCount} new
                      </span>
                    )}
                  </div>
                  {visibleFields.length > 0 && (
                    <div className="trove-row-fields">
                      {visibleFields.map((field) => (
                        <span key={field.key} data-field-key={field.key}>
                          {formatRowField(field)}
                        </span>
                      ))}
                    </div>
                  )}
                </div>
              );
            }}
          />
        </div>
      );
    }

    // List mode: VirtualizedList with interleaved section headers, sticky column header,
    // shared CSS grid column tracks (`--trove-list-grid`), and interactive row actions!
    const isWideGrid = !snapshot.list_columns.is_compact && headerColumns.length > 0;
    const showThumbColumn = Boolean(renderRowThumbnail);
    const maxRowActions = snapshotRows.reduce(
      (max, r) => Math.max(max, r.available_actions?.length ?? 0),
      0,
    );
    const hasRowActions = maxRowActions > 0;
    const primaryTitleColumnKey =
      headerColumns.find((col) => TITLE_FIELD_KEYS.has(col.fieldKey))?.fieldKey ??
      headerColumns[0]?.fieldKey ??
      null;

    const actionsColumnWidth = hasRowActions ? (maxRowActions >= 2 ? 188 : 108) : 0;
    const minListWidthPx = isWideGrid
      ? (showThumbColumn ? 56 : 0) +
        headerColumns.reduce((sum, col) => sum + Math.max(col.minWidth, col.width), 0) +
        actionsColumnWidth
      : 0;

    const listGridTemplateColumns = isWideGrid
      ? [
          ...(showThumbColumn ? ["56px"] : []),
          ...headerColumns.map((col) => {
            const baseWidth = Math.max(col.minWidth, col.width);
            return col.fieldKey === primaryTitleColumnKey
              ? `minmax(${baseWidth}px, 1fr)`
              : `${baseWidth}px`;
          }),
          ...(hasRowActions ? [`${actionsColumnWidth}px`] : []),
        ].join(" ")
      : undefined;

    const stickyHeader =
      snapshot.list_columns.show_sticky_header && headerColumns.length > 0 ? (
        <VirtualListHeader
          columns={headerColumns}
          sortField={effectiveSortField}
          sortDirection={effectiveSortDirection}
          {...(listGridTemplateColumns
            ? {
                gridTemplateColumns: listGridTemplateColumns,
                leadingSpacer: showThumbColumn,
                trailingLabel: hasRowActions ? "Actions" : null,
              }
            : {})}
          {...(onSortColumn
            ? { onSort: onSortColumn }
            : {
                onSort: (fieldKey: string) =>
                  onIntent({ kind: "sort_by_field", field_key: fieldKey }),
              })}
          onResizeColumn={(fieldKey, width) =>
            onIntent({ kind: "resize_list_column", field_key: fieldKey, width })
          }
          onReorderColumn={(fromIndex, toIndex) =>
            onIntent({ kind: "reorder_list_column", from_index: fromIndex, to_index: toIndex })
          }
        />
      ) : undefined;

    return (
      <div
        ref={(node) => {
          if (node && typeof node.style?.setProperty === "function") {
            if (listGridTemplateColumns) {
              node.style.setProperty("--trove-list-grid", listGridTemplateColumns);
              node.style.setProperty("--trove-list-min-width", `${minListWidthPx}px`);
            } else {
              node.style.removeProperty?.("--trove-list-grid");
              node.style.removeProperty?.("--trove-list-min-width");
            }
          }
        }}
        data-testid="view-list-layout"
        data-compact={snapshot.list_columns.is_compact ? "true" : "false"}
        data-grid-template={listGridTemplateColumns ?? ""}
        className="trove-list-layout"
      >
        <VirtualizedList
          items={rows}
          getItemKey={(row) => row.row_id}
          rowHeight={rowHeight}
          sections={virtualSections}
          renderSectionHeader={renderSectionHeader}
          stickyHeader={stickyHeader}
          estimatedViewportHeight={estimatedViewportHeight}
          generation={snapshot.generation}
          hasNext={snapshot.has_next}
          hasPrevious={snapshot.has_previous}
          loading={phase.phase === "loading"}
          onReachEnd={handleReachEnd}
          onReachStart={handleReachStart}
          {...(onViewportAnchorChange || onVisibleRangeChange
            ? { onViewportChange: handleViewportChange }
            : {})}
          restoreAnchor={effectiveRestoreAnchor}
          selectedKey={snapshot.selection ?? null}
          onSelectKey={(rowId) => onIntent({ kind: "select", row_id: rowId })}
          onActivateKey={(rowId, row) => activateRow(rowId, row)}
          onKeyShortcut={handleListShortcut}
          ariaLabel={`${snapshot.title} rows`}
          className="trove-list-vlist"
          renderItem={(row) => {
            const visibleFields = filterVisibleRowFields(row);
            const highlightedCount = row.highlighted_member_ids?.length ?? 0;
            const thumbContent = showThumbColumn
              ? (renderRowThumbnail?.(row) ?? renderNeutralThumbPlaceholder(row))
              : null;

            if (isWideGrid) {
              return (
                <div
                  className="trove-view-row trove-view-row--wide"
                  data-row-layout="wide"
                  style={
                    listGridTemplateColumns
                      ? { gridTemplateColumns: listGridTemplateColumns }
                      : undefined
                  }
                >
                  {showThumbColumn && (
                    <div className="trove-view-cell trove-view-cell--thumb">
                      <span className="trove-row-thumb">{thumbContent}</span>
                    </div>
                  )}
                  {headerColumns.map((col) => {
                    if (col.fieldKey === primaryTitleColumnKey) {
                      return (
                        <div
                          key={col.fieldKey}
                          className="trove-view-cell trove-view-cell--title"
                          data-column-cell={col.fieldKey}
                        >
                          <div className="trove-row-main">
                            <div className="trove-row-title-block">
                              <span className="trove-row-title">{row.title}</span>
                              {shouldShowSubtitle(row) && (
                                <span
                                  className="trove-row-subtitle"
                                  data-testid={`row-subtitle-${row.row_id}`}
                                >
                                  {row.subtitle}
                                </span>
                              )}
                            </div>
                            {highlightedCount > 0 && (
                              <span
                                className="trove-badge"
                                data-tone="accent"
                                data-testid="row-batch-highlight-badge"
                              >
                                +{highlightedCount} new
                              </span>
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
                          </div>
                        </div>
                      );
                    }

                    const field = findMatchingFieldForColumn(visibleFields, col.fieldKey);
                    return (
                      <div
                        key={col.fieldKey}
                        className="trove-view-cell trove-view-cell--field"
                        data-column-cell={col.fieldKey}
                      >
                        {field ? (
                          <span
                            className={
                              field.value.kind === "rating100"
                                ? "trove-cell-rating"
                                : "trove-cell-value"
                            }
                            data-field-key={field.key}
                          >
                            {formatRowField(field)}
                          </span>
                        ) : (
                          <span className="trove-cell-empty">—</span>
                        )}
                      </div>
                    );
                  })}
                  {hasRowActions && (
                    <div className="trove-view-cell trove-view-cell--actions">
                      {renderRowActions(row)}
                    </div>
                  )}
                </div>
              );
            }

            return (
              <div
                className="trove-view-row trove-view-row--compact"
                data-row-layout="compact"
              >
                <div className="trove-row-main">
                  {showThumbColumn && <span className="trove-row-thumb">{thumbContent}</span>}
                  <div className="trove-row-title-block">
                    <span className="trove-row-title">{row.title}</span>
                    {shouldShowSubtitle(row) && (
                      <span className="trove-row-subtitle" data-testid={`row-subtitle-${row.row_id}`}>
                        {row.subtitle}
                      </span>
                    )}
                  </div>
                </div>

                {highlightedCount > 0 && (
                  <span
                    className="trove-badge"
                    data-tone="accent"
                    data-testid="row-batch-highlight-badge"
                  >
                    +{highlightedCount} new
                  </span>
                )}

                {visibleFields.length > 0 && (
                  <div className="trove-row-fields">
                    {visibleFields.map((field) => (
                      <span
                        key={field.key}
                        className={field.value.kind === "rating100" ? "trove-cell-rating" : undefined}
                        data-field-key={field.key}
                      >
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

                {renderRowActions(row)}
              </div>
            );
          }}
        />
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
          {snapshot.batch_context?.has_pending_sync && (
            <span className="trove-badge" data-tone="warning" data-testid="view-batch-sync-pending">
              Sync pending ({snapshot.batch_context.pending_sync_file_ids?.length ?? 0})
            </span>
          )}
          {!effectiveCanRate && rateDisabledReason && (
            <span className="trove-disabled-reason" data-testid="view-rate-disabled-reason">
              {rateDisabledReason}
            </span>
          )}
        </div>

        <div className="trove-toolbar-group">
          {snapshot.layout === "gallery" && (
            <label className="trove-toolbar-group" style={{ gap: "4px" }}>
              <span className="trove-disabled-reason">Zoom</span>
              <input
                type="range"
                min={120}
                max={360}
                step={16}
                value={effectiveTileWidth}
                aria-label="Gallery tile size"
                data-testid="gallery-zoom-slider"
                onChange={(e) => {
                  const nextWidth = Number(e.target.value);
                  if (onGalleryTileWidthChange) {
                    onGalleryTileWidthChange(nextWidth);
                  } else {
                    setUncontrolledTileWidth(nextWidth);
                  }
                }}
              />
            </label>
          )}

          {supportedLayouts.length > 1 && (
            <div role="group" aria-label="View layout" className="trove-segmented-control">
              {supportedLayouts.map((mode) => (
                <button
                  key={mode}
                  type="button"
                  className={
                    mode === snapshot.layout
                      ? "trove-segmented-btn trove-segmented-btn--active"
                      : "trove-segmented-btn"
                  }
                  aria-pressed={mode === snapshot.layout}
                  data-layout-button={mode}
                  onClick={() => onIntent({ kind: "set_layout", layout: mode })}
                >
                  {LAYOUT_LABELS[mode]}
                </button>
              ))}
            </div>
          )}

          {snapshot.capabilities.can_search &&
            (snapshot.search.input_expanded ? (
              <div className="trove-toolbar-group" data-testid="search-bar">
                <input
                  ref={searchInputRef}
                  type="search"
                  autoFocus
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
            ))}

          {showReRandomizeControl && (
            <div className="trove-dropdown-anchor">
              <CapabilityButton
                allowed={effectiveCanReRandomize}
                disabledReason={
                  readOnlyCeiling
                    ? "Read-only ceiling active"
                    : "Re-randomize is only available for views with a random order rule"
                }
                aria-haspopup={randomOrderRules.length > 1 ? "menu" : undefined}
                aria-expanded={randomOrderRules.length > 1 ? randomMenuOpen : undefined}
                data-testid="view-rerandomize-button"
                onClick={handleReRandomizeButtonClick}
              >
                {randomOrderRules.length > 1 ? "Re-randomize ▾" : "Re-randomize"}
              </CapabilityButton>
              {randomMenuOpen && effectiveCanReRandomize && randomOrderRules.length > 1 && (
                <div
                  role="menu"
                  aria-label="Choose random order rule"
                  className="trove-dropdown-menu"
                  data-testid="rerandomize-rule-menu"
                >
                  {randomOrderRules.map((rule) => (
                    <button
                      key={rule.rule_key}
                      type="button"
                      role="menuitem"
                      className="trove-btn trove-btn-quiet trove-dropdown-item"
                      data-testid={`rerandomize-rule-${rule.rule_key}`}
                      onClick={() => triggerReRandomizeRule(rule)}
                    >
                      {formatRandomRuleLabel(rule)}
                    </button>
                  ))}
                </div>
              )}
            </div>
          )}

          {onOpenViewEditor && (
            <CapabilityButton
              allowed={effectiveCanEdit}
              disabledReason={
                editDisabledReason ??
                (readOnlyCeiling
                  ? "Read-only ceiling active"
                  : "Editing is disabled for this view source")
              }
              data-testid="view-edit-button"
              onClick={onOpenViewEditor}
            >
              Edit view
            </CapabilityButton>
          )}

          {toolbarTrailing}
        </div>
      </header>

      {effectiveConflictMessage && (
        <div
          className="trove-banner"
          data-tone="error"
          role="alert"
          data-testid="view-conflict-banner"
        >
          <span>View definition conflict: {effectiveConflictMessage}</span>
          <button
            type="button"
            className="trove-btn trove-btn-primary"
            data-testid="view-conflict-reload-button"
            onClick={() => {
              if (onReloadDefinition) {
                onReloadDefinition();
              } else {
                onIntent({ kind: "apply_refresh" });
              }
            }}
          >
            Reload definition
          </button>
        </div>
      )}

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
