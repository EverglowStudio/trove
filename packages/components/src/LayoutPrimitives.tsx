import { useCallback, useRef, useState } from "react";
import type { KeyboardEvent, PointerEvent as ReactPointerEvent, ReactNode } from "react";

/**
 * Return true when an event originates from an interactive text input or editor
 * so list/view keyboard shortcuts never hijack typing or IME input.
 */
export function isEditableEventTarget(target: EventTarget | null): boolean {
  if (!target || typeof target !== "object") return false;
  const el = target as {
    tagName?: string;
    isContentEditable?: boolean;
    getAttribute?: (name: string) => string | null;
  };
  const tag = el.tagName?.toUpperCase();
  if (tag === "INPUT" || tag === "TEXTAREA" || tag === "SELECT") return true;
  if (el.isContentEditable) return true;
  if (el.getAttribute?.("contenteditable") === "true") return true;
  return false;
}

export interface SplitDividerProps {
  readonly orientation: "horizontal" | "vertical";
  readonly ratio: number;
  readonly minRatio?: number;
  readonly maxRatio?: number;
  readonly step?: number;
  readonly ariaLabel?: string;
  readonly onResizeDelta?: (deltaPx: number) => void;
  readonly onRatioChange?: (nextRatio: number) => void;
  readonly onResizeCommit?: () => void;
  readonly onDoubleClickReset?: () => void;
  readonly className?: string;
}

/**
 * Accessible draggable split divider separating drag resize from layout persistence:
 * `onResizeCommit` fires only on pointer release so hosts persist only final ratios.
 */
export function SplitDivider({
  orientation,
  ratio,
  minRatio = 0.15,
  maxRatio = 0.85,
  step = 0.05,
  ariaLabel = "Resize split panes",
  onResizeDelta,
  onRatioChange,
  onResizeCommit,
  onDoubleClickReset,
  className,
}: SplitDividerProps) {
  const [dragging, setDragging] = useState(false);
  const lastPosRef = useRef<number | null>(null);

  const clampRatio = (value: number) => Math.max(minRatio, Math.min(maxRatio, value));

  const handlePointerDown = (event: ReactPointerEvent<HTMLDivElement>) => {
    event.preventDefault();
    setDragging(true);
    lastPosRef.current = orientation === "horizontal" ? event.clientX : event.clientY;
    event.currentTarget.setPointerCapture?.(event.pointerId);
  };

  const handlePointerMove = (event: ReactPointerEvent<HTMLDivElement>) => {
    if (!dragging || lastPosRef.current === null) return;
    const current = orientation === "horizontal" ? event.clientX : event.clientY;
    const delta = current - lastPosRef.current;
    if (delta !== 0) {
      lastPosRef.current = current;
      onResizeDelta?.(delta);
    }
  };

  const finishDrag = () => {
    if (!dragging) return;
    setDragging(false);
    lastPosRef.current = null;
    onResizeCommit?.();
  };

  const handleKeyDown = (event: KeyboardEvent<HTMLDivElement>) => {
    const decKey = orientation === "horizontal" ? "ArrowLeft" : "ArrowUp";
    const incKey = orientation === "horizontal" ? "ArrowRight" : "ArrowDown";
    if (event.key === decKey) {
      event.preventDefault();
      onRatioChange?.(clampRatio(ratio - step));
      onResizeCommit?.();
    } else if (event.key === incKey) {
      event.preventDefault();
      onRatioChange?.(clampRatio(ratio + step));
      onResizeCommit?.();
    } else if (event.key === "Home") {
      event.preventDefault();
      onRatioChange?.(minRatio);
      onResizeCommit?.();
    } else if (event.key === "End") {
      event.preventDefault();
      onRatioChange?.(maxRatio);
      onResizeCommit?.();
    }
  };

  return (
    <div
      role="separator"
      tabIndex={0}
      aria-label={ariaLabel}
      aria-orientation={orientation === "horizontal" ? "vertical" : "horizontal"}
      aria-valuemin={Math.round(minRatio * 100)}
      aria-valuemax={Math.round(maxRatio * 100)}
      aria-valuenow={Math.round(ratio * 100)}
      className={className ? `trove-split-divider ${className}` : "trove-split-divider"}
      data-orientation={orientation}
      data-dragging={dragging ? "true" : "false"}
      onPointerDown={handlePointerDown}
      onPointerMove={handlePointerMove}
      onPointerUp={finishDrag}
      onPointerCancel={finishDrag}
      onDoubleClick={onDoubleClickReset}
      onKeyDown={handleKeyDown}
    />
  );
}

export interface ListHeaderColumn {
  readonly fieldKey: string;
  readonly label: string;
  readonly width: number;
  readonly minWidth: number;
  readonly sortable: boolean;
}

export interface VirtualListHeaderProps {
  readonly columns: readonly ListHeaderColumn[];
  readonly sortField?: string | null;
  readonly sortDirection?: "asc" | "desc" | null;
  readonly onSort?: (fieldKey: string) => void;
  readonly onResizeColumn?: (fieldKey: string, nextWidth: number) => void;
  readonly onResizeCommit?: (fieldKey: string, finalWidth: number) => void;
  readonly onReorderColumn?: (fromIndex: number, toIndex: number) => void;
  readonly dragThresholdPx?: number;
  readonly gridTemplateColumns?: string;
  readonly leadingSpacer?: boolean;
  readonly trailingLabel?: string | null;
  readonly className?: string;
}

/**
 * Sticky draggable column header implementing A08 invariants:
 * - Drag-resizing a column border NEVER triggers `onSort`.
 * - Drag-reordering a column header NEVER triggers `onSort`.
 * - Clicking a sortable column header without dragging dispatches `onSort(fieldKey)`.
 */
export function VirtualListHeader({
  columns,
  sortField,
  sortDirection,
  onSort,
  onResizeColumn,
  onResizeCommit,
  onReorderColumn,
  dragThresholdPx = 4,
  gridTemplateColumns,
  leadingSpacer = false,
  trailingLabel = null,
  className,
}: VirtualListHeaderProps) {
  const suppressNextClickRef = useRef(false);
  const reorderOriginRef = useRef<{ index: number; startX: number; moved: boolean } | null>(null);
  const resizeOriginRef = useRef<{
    fieldKey: string;
    startX: number;
    startWidth: number;
    minWidth: number;
    lastWidth: number;
  } | null>(null);
  const [draggingIndex, setDraggingIndex] = useState<number | null>(null);

  const handleSortClick = (column: ListHeaderColumn) => {
    if (suppressNextClickRef.current) {
      suppressNextClickRef.current = false;
      return;
    }
    if (!column.sortable) return;
    onSort?.(column.fieldKey);
  };

  const handleCellPointerDown = (index: number, event: ReactPointerEvent<HTMLDivElement>) => {
    reorderOriginRef.current = { index, startX: event.clientX, moved: false };
  };

  const handleCellPointerMove = (event: ReactPointerEvent<HTMLDivElement>) => {
    const origin = reorderOriginRef.current;
    if (!origin) return;
    if (!origin.moved && Math.abs(event.clientX - origin.startX) >= dragThresholdPx) {
      origin.moved = true;
      suppressNextClickRef.current = true;
      setDraggingIndex(origin.index);
    }
  };

  const handleCellPointerUp = (targetIndex: number) => {
    const origin = reorderOriginRef.current;
    reorderOriginRef.current = null;
    setDraggingIndex(null);
    if (!origin || !origin.moved) return;
    suppressNextClickRef.current = true;
    if (origin.index !== targetIndex) {
      onReorderColumn?.(origin.index, targetIndex);
    }
  };

  const handleResizePointerDown = (
    column: ListHeaderColumn,
    event: ReactPointerEvent<HTMLDivElement>,
  ) => {
    event.stopPropagation();
    event.preventDefault();
    suppressNextClickRef.current = true;
    resizeOriginRef.current = {
      fieldKey: column.fieldKey,
      startX: event.clientX,
      startWidth: column.width,
      minWidth: column.minWidth,
      lastWidth: column.width,
    };
    event.currentTarget.setPointerCapture?.(event.pointerId);
  };

  const handleResizePointerMove = (event: ReactPointerEvent<HTMLDivElement>) => {
    const origin = resizeOriginRef.current;
    if (!origin) return;
    event.stopPropagation();
    const nextWidth = Math.max(origin.minWidth, Math.round(origin.startWidth + (event.clientX - origin.startX)));
    if (nextWidth !== origin.lastWidth) {
      origin.lastWidth = nextWidth;
      onResizeColumn?.(origin.fieldKey, nextWidth);
    }
  };

  const handleResizePointerUp = (event: ReactPointerEvent<HTMLDivElement>) => {
    const origin = resizeOriginRef.current;
    if (!origin) return;
    event.stopPropagation();
    resizeOriginRef.current = null;
    suppressNextClickRef.current = true;
    onResizeCommit?.(origin.fieldKey, origin.lastWidth);
  };

  const useGrid = Boolean(gridTemplateColumns);
  const headerClassName = [
    "trove-list-header",
    useGrid ? "trove-list-header--grid" : null,
    className ?? null,
  ]
    .filter(Boolean)
    .join(" ");

  return (
    <div
      role="row"
      className={headerClassName}
      data-testid="virtual-list-header"
      data-grid-aligned={useGrid ? "true" : "false"}
      style={useGrid ? { gridTemplateColumns } : undefined}
    >
      {useGrid && leadingSpacer && (
        <div
          className="trove-list-header-spacer"
          data-testid="virtual-list-header-thumb-spacer"
          aria-hidden="true"
        />
      )}
      {columns.map((column, index) => {
        const isSorted = sortField === column.fieldKey;
        const ariaSort = isSorted
          ? sortDirection === "asc"
            ? "ascending"
            : "descending"
          : "none";

        return (
          <div
            key={column.fieldKey}
            role="columnheader"
            aria-sort={column.sortable ? ariaSort : undefined}
            className="trove-list-header-cell"
            data-column-key={column.fieldKey}
            data-dragging={draggingIndex === index ? "true" : "false"}
            style={
              useGrid
                ? undefined
                : { width: `${column.width}px`, minWidth: `${column.minWidth}px` }
            }
            draggable={Boolean(onReorderColumn)}
            onPointerDown={(e) => handleCellPointerDown(index, e)}
            onPointerMove={handleCellPointerMove}
            onPointerUp={() => handleCellPointerUp(index)}
            onDragStart={(e) => {
              suppressNextClickRef.current = true;
              setDraggingIndex(index);
              e.dataTransfer?.setData("text/plain", String(index));
            }}
            onDragOver={(e) => {
              if (onReorderColumn) e.preventDefault();
            }}
            onDrop={(e) => {
              e.preventDefault();
              const raw = e.dataTransfer?.getData("text/plain");
              const from = raw !== undefined && raw !== "" ? Number(raw) : draggingIndex;
              setDraggingIndex(null);
              suppressNextClickRef.current = true;
              if (from !== null && Number.isInteger(from) && from !== index) {
                onReorderColumn?.(from, index);
              }
            }}
            onDragEnd={() => {
              setDraggingIndex(null);
            }}
          >
            <button
              type="button"
              className="trove-list-header-button"
              disabled={!column.sortable}
              data-sort-button={column.fieldKey}
              onClick={() => handleSortClick(column)}
            >
              <span className="trove-list-header-label">{column.label}</span>
              {isSorted && (
                <span aria-hidden="true">{sortDirection === "asc" ? "↑" : "↓"}</span>
              )}
            </button>
            <div
              role="separator"
              aria-orientation="vertical"
              aria-label={`Resize ${column.label} column`}
              className="trove-list-resize-handle"
              data-resize-handle={column.fieldKey}
              onPointerDown={(e) => handleResizePointerDown(column, e)}
              onPointerMove={handleResizePointerMove}
              onPointerUp={handleResizePointerUp}
              onPointerCancel={handleResizePointerUp}
              onClick={(e) => {
                e.stopPropagation();
                suppressNextClickRef.current = false;
              }}
            />
          </div>
        );
      })}
      {useGrid && trailingLabel !== null && (
        <div
          role="columnheader"
          className="trove-list-header-cell trove-list-header-cell--actions"
          data-testid="virtual-list-header-actions"
        >
          <span className="trove-list-header-label">{trailingLabel}</span>
        </div>
      )}
    </div>
  );
}

export interface KeyboardListProps {
  readonly ariaLabel: string;
  readonly rowIds: readonly string[];
  readonly selectedRowId: string | null | undefined;
  readonly onSelectRow: (rowId: string) => void;
  readonly onActivateRow?: (rowId: string) => void;
  readonly onKeyShortcut?: (event: KeyboardEvent<HTMLDivElement>, selectedRowId: string | null) => void;
  readonly children: ReactNode;
  readonly className?: string;
}

/**
 * Keyboard-navigable list container supporting ArrowUp, ArrowDown, Home, End, and Enter
 * while skipping events inside editable inputs or IME composition.
 */
export function KeyboardList({
  ariaLabel,
  rowIds,
  selectedRowId,
  onSelectRow,
  onActivateRow,
  onKeyShortcut,
  children,
  className,
}: KeyboardListProps) {
  const handleKeyDown = useCallback(
    (event: KeyboardEvent<HTMLDivElement>) => {
      if (isEditableEventTarget(event.target)) return;
      if (event.nativeEvent?.isComposing) return;

      const currentIndex = selectedRowId ? rowIds.indexOf(selectedRowId) : -1;

      if (event.key === "ArrowDown") {
        event.preventDefault();
        const nextIdx = currentIndex < 0 ? 0 : Math.min(rowIds.length - 1, currentIndex + 1);
        const nextId = rowIds[nextIdx];
        if (nextId !== undefined) onSelectRow(nextId);
        return;
      }
      if (event.key === "ArrowUp") {
        event.preventDefault();
        const prevIdx = currentIndex <= 0 ? 0 : currentIndex - 1;
        const prevId = rowIds[prevIdx];
        if (prevId !== undefined) onSelectRow(prevId);
        return;
      }
      if (event.key === "Home") {
        event.preventDefault();
        const firstId = rowIds[0];
        if (firstId !== undefined) onSelectRow(firstId);
        return;
      }
      if (event.key === "End") {
        event.preventDefault();
        const lastId = rowIds[rowIds.length - 1];
        if (lastId !== undefined) onSelectRow(lastId);
        return;
      }
      if (event.key === "Enter" && selectedRowId) {
        event.preventDefault();
        onActivateRow?.(selectedRowId);
        return;
      }

      onKeyShortcut?.(event, selectedRowId ?? null);
    },
    [onActivateRow, onKeyShortcut, onSelectRow, rowIds, selectedRowId],
  );

  return (
    <div
      role="listbox"
      aria-label={ariaLabel}
      tabIndex={0}
      className={className ? `trove-list ${className}` : "trove-list"}
      onKeyDown={handleKeyDown}
    >
      {children}
    </div>
  );
}

export interface KeyboardListRowProps {
  readonly rowId: string;
  readonly selected: boolean;
  readonly onSelect: (rowId: string) => void;
  readonly onActivate?: (rowId: string) => void;
  readonly children: ReactNode;
  readonly className?: string;
}

export function KeyboardListRow({
  rowId,
  selected,
  onSelect,
  onActivate,
  children,
  className,
}: KeyboardListRowProps) {
  return (
    <div
      role="option"
      aria-selected={selected}
      tabIndex={selected ? 0 : -1}
      data-row-id={rowId}
      className={className ? `trove-list-row ${className}` : "trove-list-row"}
      onClick={() => onSelect(rowId)}
      onDoubleClick={() => onActivate?.(rowId)}
    >
      {children}
    </div>
  );
}
