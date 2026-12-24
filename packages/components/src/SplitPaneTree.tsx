import {
  useCallback,
  useEffect,
  useMemo,
  useRef,
  useState,
} from "react";
import type {
  DragEvent,
  KeyboardEvent,
  PointerEvent as ReactPointerEvent,
  ReactNode,
} from "react";

export type SplitAxis = "horizontal" | "vertical";

export type DropEdge = "left" | "right" | "top" | "bottom";

export type PaneDropZone = "center" | DropEdge;

export interface LayoutRect {
  readonly x: number;
  readonly y: number;
  readonly width: number;
  readonly height: number;
}

export interface PaneDegradation {
  readonly collapsed_search_and_secondary_tools: boolean;
  readonly collapsed_secondary_list_columns: boolean;
  readonly collapsed_distant_ancestor_columns: boolean;
  readonly stacked_hidden: boolean;
}

export interface StackedSubtree {
  readonly split_id: string;
  readonly pane_ids: readonly string[];
  readonly active_pane_id: string;
}

export type StackedGroupRect = StackedSubtree;

export interface ComputedPaneLayout {
  readonly pane_id: string;
  readonly frame: LayoutRect;
  readonly content_frame: LayoutRect;
  readonly degradation: PaneDegradation;
}

export type ComputedPaneRect = ComputedPaneLayout;

export interface ComputedDivider {
  readonly split_id: string;
  readonly axis: SplitAxis;
  readonly frame: LayoutRect;
}

export interface DegradationState {
  readonly any_search_collapsed: boolean;
  readonly any_list_columns_collapsed: boolean;
  readonly any_ancestor_columns_collapsed: boolean;
  readonly stacked_subtrees: readonly StackedSubtree[];
}

export interface ComputedLayout {
  readonly content_bounds: LayoutRect;
  readonly panes: Readonly<Record<string, ComputedPaneLayout>>;
  readonly dividers: readonly ComputedDivider[];
  readonly degradation: DegradationState;
}

export type PaneNode =
  | {
      readonly node: "leaf";
      readonly pane_id: string;
      readonly kind?: unknown;
    }
  | {
      readonly node: "split";
      readonly id: string;
      readonly axis: SplitAxis;
      readonly ratio: number;
      readonly first: PaneNode;
      readonly second: PaneNode;
    };

export interface SplitDividerMetrics {
  readonly splitOrigin: number;
  readonly netSpan: number;
  readonly dividerThickness: number;
  readonly currentRatio: number;
  readonly firstPaneIds: ReadonlySet<string>;
  readonly secondPaneIds: ReadonlySet<string>;
  readonly firstSplitIds: ReadonlySet<string>;
  readonly secondSplitIds: ReadonlySet<string>;
}

export interface SplitDragPreview {
  readonly splitId: string;
  readonly axis: SplitAxis;
  readonly ratio: number;
}

export interface SplitPaneRenderMeta {
  readonly paneId: string;
  readonly isFocused: boolean;
  readonly isMaximized: boolean;
  readonly isStackedHidden: boolean;
  readonly stackedSplitId: string | null;
  readonly activeDropZone: PaneDropZone | null;
  readonly toggleMaximize: () => void;
  readonly focusPane: () => void;
  readonly startPaneDrag: (event: DragEvent<HTMLElement>) => void;
}

export interface SplitPaneTreeProps {
  readonly layout: ComputedLayout;
  readonly root?: PaneNode | null;
  readonly focusedPaneId?: string | null;
  readonly maximizedPaneId?: string | null;
  readonly renderPane: (paneRect: ComputedPaneLayout, meta: SplitPaneRenderMeta) => ReactNode;
  readonly getPaneTitle?: (paneId: string) => string;
  readonly onCommitRatio?: (splitId: string, ratio: number) => void;
  readonly onEqualizeSplits?: () => void;
  readonly onSelectStackedPane?: (splitId: string, paneId: string) => void;
  readonly onToggleMaximize?: (paneId: string) => void;
  readonly onFocusPane?: (paneId: string) => void;
  readonly onDropPane?: (
    sourcePaneId: string,
    targetPaneId: string,
    zone: PaneDropZone,
  ) => void;
  readonly minRatio?: number;
  readonly maxRatio?: number;
  readonly keyboardStep?: number;
  readonly stackedHeaderHeight?: number;
  readonly showPaneControls?: boolean;
  readonly ariaLabel?: string;
  readonly className?: string;
}

const DEFAULT_MIN_RATIO = 0.1;
const DEFAULT_MAX_RATIO = 0.9;
const DEFAULT_KEYBOARD_STEP = 0.05;
const DEFAULT_STACKED_HEADER_HEIGHT = 32;
const PANE_DRAG_MIME = "application/x-trove-pane-id";

function clampRatio(value: number, minRatio: number, maxRatio: number): number {
  if (!Number.isFinite(value)) return 0.5;
  return Math.max(minRatio, Math.min(maxRatio, value));
}

function collectNodeIds(
  node: PaneNode,
  paneIds: Set<string>,
  splitIds: Set<string>,
): void {
  if (node.node === "leaf") {
    paneIds.add(node.pane_id);
    return;
  }
  splitIds.add(node.id);
  collectNodeIds(node.first, paneIds, splitIds);
  collectNodeIds(node.second, paneIds, splitIds);
}

function findSplitNode(node: PaneNode | null | undefined, splitId: string): Extract<PaneNode, { node: "split" }> | null {
  if (!node || node.node !== "split") return null;
  if (node.id === splitId) return node;
  return findSplitNode(node.first, splitId) ?? findSplitNode(node.second, splitId);
}

/**
 * Resolve exact geometry, child membership, and current ratio for a computed split divider.
 * Uses `root` when provided and falls back deterministically to adjacent pane rects.
 */
export function resolveSplitBounds(
  layout: ComputedLayout,
  divider: ComputedDivider,
  root?: PaneNode | null,
): SplitDividerMetrics {
  const firstPaneIds = new Set<string>();
  const secondPaneIds = new Set<string>();
  const firstSplitIds = new Set<string>();
  const secondSplitIds = new Set<string>();

  const splitNode = findSplitNode(root, divider.split_id);
  if (splitNode) {
    collectNodeIds(splitNode.first, firstPaneIds, firstSplitIds);
    collectNodeIds(splitNode.second, secondPaneIds, secondSplitIds);
  } else {
    const eps = 1.5;
    const isHoriz = divider.axis === "horizontal";
    const dMainStart = isHoriz ? divider.frame.x : divider.frame.y;
    const dMainEnd = dMainStart + (isHoriz ? divider.frame.width : divider.frame.height);
    const dCrossStart = isHoriz ? divider.frame.y : divider.frame.x;
    const dCrossEnd = dCrossStart + (isHoriz ? divider.frame.height : divider.frame.width);

    let minBound = isHoriz ? layout.content_bounds.x : layout.content_bounds.y;
    let maxBound =
      minBound + (isHoriz ? layout.content_bounds.width : layout.content_bounds.height);

    // Clamp split domain to the nearest covering same-axis dividers on either side
    // so nested same-axis splits (e.g. A | [B | C]) never absorb ancestor siblings.
    for (const other of layout.dividers) {
      if (other.split_id === divider.split_id || other.axis !== divider.axis) continue;
      const oCrossStart = isHoriz ? other.frame.y : other.frame.x;
      const oCrossEnd = oCrossStart + (isHoriz ? other.frame.height : other.frame.width);
      if (oCrossStart > dCrossStart + eps || oCrossEnd < dCrossEnd - eps) continue;
      const oMainStart = isHoriz ? other.frame.x : other.frame.y;
      const oMainEnd = oMainStart + (isHoriz ? other.frame.width : other.frame.height);
      if (oMainEnd <= dMainStart + eps) {
        minBound = Math.max(minBound, oMainEnd);
      } else if (oMainStart >= dMainEnd - eps) {
        maxBound = Math.min(maxBound, oMainStart);
      }
    }

    for (const pane of Object.values(layout.panes)) {
      if (pane.degradation.stacked_hidden) continue;
      const pMainStart = isHoriz ? pane.frame.x : pane.frame.y;
      const pMainEnd = pMainStart + (isHoriz ? pane.frame.width : pane.frame.height);
      const pCrossStart = isHoriz ? pane.frame.y : pane.frame.x;
      const pCrossEnd = pCrossStart + (isHoriz ? pane.frame.height : pane.frame.width);

      if (pCrossStart < dCrossStart - eps || pCrossEnd > dCrossEnd + eps) {
        continue;
      }
      if (pMainStart >= minBound - eps && pMainEnd <= dMainStart + eps) {
        firstPaneIds.add(pane.pane_id);
      } else if (pMainStart >= dMainEnd - eps && pMainEnd <= maxBound + eps) {
        secondPaneIds.add(pane.pane_id);
      }
    }

    for (const other of layout.dividers) {
      if (other.split_id === divider.split_id) continue;
      const oMainStart = isHoriz ? other.frame.x : other.frame.y;
      const oMainEnd = oMainStart + (isHoriz ? other.frame.width : other.frame.height);
      const oCrossStart = isHoriz ? other.frame.y : other.frame.x;
      const oCrossEnd = oCrossStart + (isHoriz ? other.frame.height : other.frame.width);
      if (oCrossStart < dCrossStart - eps || oCrossEnd > dCrossEnd + eps) continue;
      if (oMainStart >= minBound - eps && oMainEnd <= dMainStart + eps) {
        firstSplitIds.add(other.split_id);
      } else if (oMainStart >= dMainEnd - eps && oMainEnd <= maxBound + eps) {
        secondSplitIds.add(other.split_id);
      }
    }
  }

  const dividerThickness =
    divider.axis === "horizontal" ? divider.frame.width : divider.frame.height;

  let minStart = Number.POSITIVE_INFINITY;
  let maxEnd = Number.NEGATIVE_INFINITY;
  for (const id of [...firstPaneIds, ...secondPaneIds]) {
    const pane = layout.panes[id];
    if (!pane || pane.degradation.stacked_hidden) continue;
    const start = divider.axis === "horizontal" ? pane.frame.x : pane.frame.y;
    const end =
      divider.axis === "horizontal"
        ? pane.frame.x + pane.frame.width
        : pane.frame.y + pane.frame.height;
    if (start < minStart) minStart = start;
    if (end > maxEnd) maxEnd = end;
  }

  if (!Number.isFinite(minStart) || !Number.isFinite(maxEnd) || maxEnd <= minStart) {
    minStart =
      divider.axis === "horizontal" ? layout.content_bounds.x : layout.content_bounds.y;
    maxEnd =
      divider.axis === "horizontal"
        ? layout.content_bounds.x + layout.content_bounds.width
        : layout.content_bounds.y + layout.content_bounds.height;
  }

  const netSpan = Math.max(1, maxEnd - minStart - dividerThickness);
  const dividerStart = divider.axis === "horizontal" ? divider.frame.x : divider.frame.y;
  const geomRatio = clampRatio((dividerStart - minStart) / netSpan, 0.05, 0.95);
  const currentRatio = splitNode ? clampRatio(splitNode.ratio, 0.05, 0.95) : geomRatio;

  return {
    splitOrigin: minStart,
    netSpan,
    dividerThickness,
    currentRatio,
    firstPaneIds,
    secondPaneIds,
    firstSplitIds,
    secondSplitIds,
  };
}

function scaleRectAxis(
  rect: LayoutRect,
  axis: SplitAxis,
  oldOrigin: number,
  oldSpan: number,
  newOrigin: number,
  newSpan: number,
): LayoutRect {
  if (oldSpan <= 0) return rect;
  const scale = newSpan / oldSpan;
  if (axis === "horizontal") {
    return {
      x: newOrigin + (rect.x - oldOrigin) * scale,
      y: rect.y,
      width: Math.max(0, rect.width * scale),
      height: rect.height,
    };
  }
  return {
    x: rect.x,
    y: newOrigin + (rect.y - oldOrigin) * scale,
    width: rect.width,
    height: Math.max(0, rect.height * scale),
  };
}

/**
 * Pure visual drag preview projection over `ComputedLayout`.
 * Keeps pointer drags silky smooth without issuing per-pixel Rust IPC calls.
 */
export function applySplitDragPreview(
  layout: ComputedLayout,
  preview: SplitDragPreview,
  root?: PaneNode | null,
): ComputedLayout {
  const divider = layout.dividers.find((d) => d.split_id === preview.splitId);
  if (!divider) return layout;

  const bounds = resolveSplitBounds(layout, divider, root);
  const oldFirstOrigin = bounds.splitOrigin;
  const oldDividerPos = divider.axis === "horizontal" ? divider.frame.x : divider.frame.y;
  const oldFirstSpan = Math.max(1, oldDividerPos - oldFirstOrigin);
  const oldSecondOrigin = oldDividerPos + bounds.dividerThickness;
  const oldSecondSpan = Math.max(1, bounds.netSpan - oldFirstSpan);

  const newFirstSpan = bounds.netSpan * preview.ratio;
  const newDividerPos = bounds.splitOrigin + newFirstSpan;
  const newSecondOrigin = newDividerPos + bounds.dividerThickness;
  const newSecondSpan = Math.max(0, bounds.netSpan - newFirstSpan);

  const nextPanes: Record<string, ComputedPaneLayout> = {};
  for (const [paneId, pane] of Object.entries(layout.panes)) {
    if (bounds.firstPaneIds.has(paneId)) {
      nextPanes[paneId] = {
        ...pane,
        frame: scaleRectAxis(
          pane.frame,
          divider.axis,
          oldFirstOrigin,
          oldFirstSpan,
          bounds.splitOrigin,
          newFirstSpan,
        ),
        content_frame: scaleRectAxis(
          pane.content_frame,
          divider.axis,
          oldFirstOrigin,
          oldFirstSpan,
          bounds.splitOrigin,
          newFirstSpan,
        ),
      };
    } else if (bounds.secondPaneIds.has(paneId)) {
      nextPanes[paneId] = {
        ...pane,
        frame: scaleRectAxis(
          pane.frame,
          divider.axis,
          oldSecondOrigin,
          oldSecondSpan,
          newSecondOrigin,
          newSecondSpan,
        ),
        content_frame: scaleRectAxis(
          pane.content_frame,
          divider.axis,
          oldSecondOrigin,
          oldSecondSpan,
          newSecondOrigin,
          newSecondSpan,
        ),
      };
    } else {
      nextPanes[paneId] = pane;
    }
  }

  const nextDividers = layout.dividers.map((d) => {
    if (d.split_id === divider.split_id) {
      return {
        ...d,
        frame:
          divider.axis === "horizontal"
            ? { ...d.frame, x: newDividerPos }
            : { ...d.frame, y: newDividerPos },
      };
    }
    if (bounds.firstSplitIds.has(d.split_id)) {
      return {
        ...d,
        frame: scaleRectAxis(
          d.frame,
          divider.axis,
          oldFirstOrigin,
          oldFirstSpan,
          bounds.splitOrigin,
          newFirstSpan,
        ),
      };
    }
    if (bounds.secondSplitIds.has(d.split_id)) {
      return {
        ...d,
        frame: scaleRectAxis(
          d.frame,
          divider.axis,
          oldSecondOrigin,
          oldSecondSpan,
          newSecondOrigin,
          newSecondSpan,
        ),
      };
    }
    return d;
  });

  return {
    ...layout,
    panes: nextPanes,
    dividers: nextDividers,
  };
}

/**
 * Pure docking hit-test partitioning a target pane rectangle into 5 docking zones:
 * `left`, `right`, `top`, `bottom` edge strips and `center` merge region.
 */
export function computePaneDropZone(
  rect: { readonly left: number; readonly top: number; readonly width: number; readonly height: number },
  clientX: number,
  clientY: number,
  edgeThreshold = 0.25,
): PaneDropZone {
  if (rect.width <= 0 || rect.height <= 0) return "center";
  const nx = Math.max(0, Math.min(1, (clientX - rect.left) / rect.width));
  const ny = Math.max(0, Math.min(1, (clientY - rect.top) / rect.height));
  const clampedThreshold = Math.max(0.05, Math.min(0.45, edgeThreshold));

  const dLeft = nx;
  const dRight = 1 - nx;
  const dTop = ny;
  const dBottom = 1 - ny;
  const minEdge = Math.min(dLeft, dRight, dTop, dBottom);

  if (minEdge >= clampedThreshold) return "center";
  if (minEdge === dLeft) return "left";
  if (minEdge === dRight) return "right";
  if (minEdge === dTop) return "top";
  return "bottom";
}

interface ActiveDividerDrag {
  readonly splitId: string;
  readonly axis: SplitAxis;
  readonly pointerId: number;
  readonly startClientPos: number;
  readonly initialDividerPos: number;
  readonly splitOrigin: number;
  readonly netSpan: number;
  latestRatio: number;
  moved: boolean;
}

const DROP_ZONES: readonly PaneDropZone[] = ["center", "left", "right", "top", "bottom"];

/**
 * Pure recursive/computed pane layout renderer driven directly by Rust
 * `WorkspaceSession::compute_layout_json`.
 *
 * All leaf panes render in a single flat sibling container keyed by `pane_id`
 * so dragging dividers, maximizing/restoring, splitting, merging, or switching
 * narrow stacked groups NEVER unmounts or remounts child components or media elements.
 */
export function SplitPaneTree({
  layout,
  root,
  focusedPaneId,
  maximizedPaneId,
  renderPane,
  getPaneTitle,
  onCommitRatio,
  onEqualizeSplits,
  onSelectStackedPane,
  onToggleMaximize,
  onFocusPane,
  onDropPane,
  minRatio = DEFAULT_MIN_RATIO,
  maxRatio = DEFAULT_MAX_RATIO,
  keyboardStep = DEFAULT_KEYBOARD_STEP,
  stackedHeaderHeight = DEFAULT_STACKED_HEADER_HEIGHT,
  showPaneControls = true,
  ariaLabel = "Workspace panes",
  className,
}: SplitPaneTreeProps) {
  const [dragPreview, setDragPreview] = useState<SplitDragPreview | null>(null);
  const [draggingPaneId, setDraggingPaneId] = useState<string | null>(null);
  const [activeDropTarget, setActiveDropTarget] = useState<{
    readonly targetPaneId: string;
    readonly zone: PaneDropZone;
  } | null>(null);

  const dividerDragRef = useRef<ActiveDividerDrag | null>(null);
  const dividerRafRef = useRef<number | null>(null);
  const draggingPaneIdRef = useRef<string | null>(null);

  const cancelDividerRaf = useCallback(() => {
    if (dividerRafRef.current !== null && typeof cancelAnimationFrame === "function") {
      cancelAnimationFrame(dividerRafRef.current);
      dividerRafRef.current = null;
    }
  }, []);

  useEffect(() => cancelDividerRaf, [cancelDividerRaf]);

  const effectiveLayout = useMemo(
    () => (dragPreview ? applySplitDragPreview(layout, dragPreview, root) : layout),
    [dragPreview, layout, root],
  );

  // Map every pane participating in a narrow stacked group to its StackedSubtree.
  const stackedByPaneId = useMemo(() => {
    const map = new Map<string, StackedSubtree>();
    for (const group of effectiveLayout.degradation.stacked_subtrees) {
      for (const paneId of group.pane_ids) {
        map.set(paneId, group);
      }
    }
    return map;
  }, [effectiveLayout.degradation.stacked_subtrees]);

  // Lexicographic pane ID order matches Rust BTreeMap and keeps DOM identity stable.
  const orderedPaneIds = useMemo(
    () => Object.keys(effectiveLayout.panes).sort(),
    [effectiveLayout.panes],
  );

  const handleDividerPointerDown = (
    divider: ComputedDivider,
    event: ReactPointerEvent<HTMLDivElement>,
  ) => {
    if (dividerDragRef.current !== null) return;
    event.preventDefault();
    const bounds = resolveSplitBounds(layout, divider, root);
    const startClientPos = divider.axis === "horizontal" ? event.clientX : event.clientY;
    const initialDividerPos =
      divider.axis === "horizontal" ? divider.frame.x : divider.frame.y;

    dividerDragRef.current = {
      splitId: divider.split_id,
      axis: divider.axis,
      pointerId: event.pointerId,
      startClientPos,
      initialDividerPos,
      splitOrigin: bounds.splitOrigin,
      netSpan: bounds.netSpan,
      latestRatio: bounds.currentRatio,
      moved: false,
    };

    event.currentTarget.setPointerCapture?.(event.pointerId);
  };

  const handleDividerPointerMove = (event: ReactPointerEvent<HTMLDivElement>) => {
    const session = dividerDragRef.current;
    if (!session || event.pointerId !== session.pointerId) return;
    const clientPos = session.axis === "horizontal" ? event.clientX : event.clientY;
    const delta = clientPos - session.startClientPos;
    const rawRatio = (session.initialDividerPos - session.splitOrigin + delta) / session.netSpan;
    const nextRatio = clampRatio(rawRatio, minRatio, maxRatio);

    session.latestRatio = nextRatio;
    session.moved = true;

    const commitPreviewFrame = () => {
      dividerRafRef.current = null;
      const active = dividerDragRef.current;
      if (!active) return;
      setDragPreview({
        splitId: active.splitId,
        axis: active.axis,
        ratio: active.latestRatio,
      });
    };

    if (typeof requestAnimationFrame === "function") {
      if (dividerRafRef.current === null) {
        dividerRafRef.current = requestAnimationFrame(commitPreviewFrame);
      }
    } else {
      commitPreviewFrame();
    }
  };

  const handleDividerPointerUp = (event: ReactPointerEvent<HTMLDivElement>) => {
    const session = dividerDragRef.current;
    if (!session || event.pointerId !== session.pointerId) return;
    dividerDragRef.current = null;
    cancelDividerRaf();
    setDragPreview(null);
    event.currentTarget.releasePointerCapture?.(event.pointerId);

    const clientPos = session.axis === "horizontal" ? event.clientX : event.clientY;
    const delta = clientPos - session.startClientPos;
    if (delta !== 0) {
      session.moved = true;
    }
    if (session.moved) {
      const rawRatio = (session.initialDividerPos - session.splitOrigin + delta) / session.netSpan;
      const finalRatio = clampRatio(rawRatio, minRatio, maxRatio);
      onCommitRatio?.(session.splitId, Number(finalRatio.toFixed(4)));
    }
  };

  const handleDividerPointerCancel = (event: ReactPointerEvent<HTMLDivElement>) => {
    const session = dividerDragRef.current;
    if (!session || event.pointerId !== session.pointerId) return;
    dividerDragRef.current = null;
    cancelDividerRaf();
    setDragPreview(null);
    event.currentTarget.releasePointerCapture?.(event.pointerId);
  };

  const handleDividerKeyDown = (
    divider: ComputedDivider,
    event: KeyboardEvent<HTMLDivElement>,
  ) => {
    const bounds = resolveSplitBounds(layout, divider, root);
    const decKey = divider.axis === "horizontal" ? "ArrowLeft" : "ArrowUp";
    const incKey = divider.axis === "horizontal" ? "ArrowRight" : "ArrowDown";

    if (event.key === decKey) {
      event.preventDefault();
      onCommitRatio?.(
        divider.split_id,
        Number(clampRatio(bounds.currentRatio - keyboardStep, minRatio, maxRatio).toFixed(4)),
      );
    } else if (event.key === incKey) {
      event.preventDefault();
      onCommitRatio?.(
        divider.split_id,
        Number(clampRatio(bounds.currentRatio + keyboardStep, minRatio, maxRatio).toFixed(4)),
      );
    } else if (event.key === "Home") {
      event.preventDefault();
      onCommitRatio?.(divider.split_id, minRatio);
    } else if (event.key === "End") {
      event.preventDefault();
      onCommitRatio?.(divider.split_id, maxRatio);
    } else if (event.key === "Escape" && dividerDragRef.current) {
      event.preventDefault();
      dividerDragRef.current = null;
      cancelDividerRaf();
      setDragPreview(null);
    }
  };

  const startPaneDrag = useCallback((paneId: string, event: DragEvent<HTMLElement>) => {
    draggingPaneIdRef.current = paneId;
    setDraggingPaneId(paneId);
    event.dataTransfer?.setData(PANE_DRAG_MIME, paneId);
    event.dataTransfer?.setData("text/plain", paneId);
  }, []);

  const endPaneDrag = useCallback(() => {
    draggingPaneIdRef.current = null;
    setDraggingPaneId(null);
    setActiveDropTarget(null);
  }, []);

  const resolveDraggedPaneId = (event: DragEvent<HTMLElement>): string | null => {
    const mimeVal = event.dataTransfer?.getData(PANE_DRAG_MIME);
    if (mimeVal) return mimeVal;
    const textVal = event.dataTransfer?.getData("text/plain");
    if (textVal && effectiveLayout.panes[textVal]) return textVal;
    return draggingPaneIdRef.current;
  };

  const bounds = effectiveLayout.content_bounds;
  const originX = bounds.x;
  const originY = bounds.y;

  const resolvePaneDropRect = (
    el: HTMLElement,
    pane: ComputedPaneLayout,
  ): { readonly left: number; readonly top: number; readonly width: number; readonly height: number } => {
    const rect = el.getBoundingClientRect?.();
    if (rect && rect.width > 0 && rect.height > 0) {
      return rect;
    }
    return {
      left: pane.frame.x - originX,
      top: pane.frame.y - originY,
      width: pane.frame.width,
      height: pane.frame.height,
    };
  };

  const handlePaneDragOver = (
    pane: ComputedPaneLayout,
    event: DragEvent<HTMLElement>,
  ) => {
    if (!onDropPane) return;
    const sourcePaneId = resolveDraggedPaneId(event);
    if (!sourcePaneId || sourcePaneId === pane.pane_id) return;
    event.preventDefault();

    const zone = computePaneDropZone(
      resolvePaneDropRect(event.currentTarget, pane),
      event.clientX,
      event.clientY,
    );

    setActiveDropTarget((prev) =>
      prev && prev.targetPaneId === pane.pane_id && prev.zone === zone
        ? prev
        : { targetPaneId: pane.pane_id, zone },
    );
  };

  const handlePaneDrop = (
    pane: ComputedPaneLayout,
    event: DragEvent<HTMLElement>,
  ) => {
    if (!onDropPane) return;
    event.preventDefault();
    event.stopPropagation();
    const sourcePaneId = resolveDraggedPaneId(event);
    const zone = computePaneDropZone(
      resolvePaneDropRect(event.currentTarget, pane),
      event.clientX,
      event.clientY,
    );
    endPaneDrag();
    if (sourcePaneId && sourcePaneId !== pane.pane_id) {
      onDropPane(sourcePaneId, pane.pane_id, zone);
    }
  };

  return (
    <div
      className={className ? `trove-split-tree ${className}` : "trove-split-tree"}
      role="region"
      aria-label={ariaLabel}
      data-testid="split-pane-tree"
      data-dragging-split={dragPreview ? dragPreview.splitId : undefined}
      data-dragging-pane={draggingPaneId ?? undefined}
      style={{
        width: bounds.width > 0 ? `${bounds.width}px` : "100%",
        height: bounds.height > 0 ? `${bounds.height}px` : "100%",
      }}
    >
      {/* Narrow non-destructive stacked group tab switchers */}
      {effectiveLayout.degradation.stacked_subtrees.map((group) => {
        const anchorPane =
          effectiveLayout.panes[group.active_pane_id] ??
          (group.pane_ids[0] ? effectiveLayout.panes[group.pane_ids[0]] : undefined);
        if (!anchorPane) return null;
        const left = anchorPane.frame.x - originX;
        const top = anchorPane.frame.y - originY;

        return (
          <div
            key={`stack:${group.split_id}`}
            role="tablist"
            aria-label="Stacked panes"
            className="trove-split-stack-bar"
            data-testid="split-stacked-bar"
            data-stacked-split-id={group.split_id}
            style={{
              left: `${left}px`,
              top: `${top}px`,
              width: `${anchorPane.frame.width}px`,
              height: `${stackedHeaderHeight}px`,
            }}
          >
            {group.pane_ids.map((paneId, idx) => {
              const isActive = paneId === group.active_pane_id;
              const label = getPaneTitle ? getPaneTitle(paneId) : paneId;
              return (
                <button
                  key={paneId}
                  type="button"
                  role="tab"
                  aria-selected={isActive}
                  tabIndex={isActive ? 0 : -1}
                  className="trove-split-stack-pill"
                  data-stacked-pane-id={paneId}
                  onClick={() => onSelectStackedPane?.(group.split_id, paneId)}
                  onKeyDown={(e) => {
                    if (e.key === "ArrowRight") {
                      e.preventDefault();
                      const next = group.pane_ids[(idx + 1) % group.pane_ids.length];
                      if (next) onSelectStackedPane?.(group.split_id, next);
                    } else if (e.key === "ArrowLeft") {
                      e.preventDefault();
                      const prev =
                        group.pane_ids[(idx - 1 + group.pane_ids.length) % group.pane_ids.length];
                      if (prev) onSelectStackedPane?.(group.split_id, prev);
                    }
                  }}
                >
                  {label}
                </button>
              );
            })}
          </div>
        );
      })}

      {/* Flat sibling leaf panes keyed strictly by pane_id to preserve component & media identity */}
      {orderedPaneIds.map((paneId) => {
        const pane = effectiveLayout.panes[paneId];
        if (!pane) return null;

        const stackedGroup = stackedByPaneId.get(paneId) ?? null;
        const isStackedHidden = pane.degradation.stacked_hidden;
        const isFocused = focusedPaneId === paneId;
        const isMaximized = maximizedPaneId === paneId;
        const headerOffset = stackedGroup && !isStackedHidden && !isMaximized ? stackedHeaderHeight : 0;

        const left = pane.frame.x - originX;
        const top = pane.frame.y - originY + headerOffset;
        const width = pane.frame.width;
        const height = Math.max(0, pane.frame.height - headerOffset);

        const activeZone =
          activeDropTarget && activeDropTarget.targetPaneId === paneId
            ? activeDropTarget.zone
            : null;

        const meta: SplitPaneRenderMeta = {
          paneId,
          isFocused,
          isMaximized,
          isStackedHidden,
          stackedSplitId: stackedGroup ? stackedGroup.split_id : null,
          activeDropZone: activeZone,
          toggleMaximize: () => onToggleMaximize?.(paneId),
          focusPane: () => onFocusPane?.(paneId),
          startPaneDrag: (event) => startPaneDrag(paneId, event),
        };

        return (
          <section
            key={paneId}
            className="trove-split-pane"
            data-testid="split-pane"
            data-pane-id={paneId}
            data-focused={isFocused ? "true" : "false"}
            data-maximized={isMaximized ? "true" : "false"}
            data-stacked-hidden={isStackedHidden ? "true" : "false"}
            data-drop-zone-active={activeZone ?? undefined}
            aria-hidden={isStackedHidden || undefined}
            style={{
              left: `${left}px`,
              top: `${top}px`,
              width: `${width}px`,
              height: `${height}px`,
            }}
            onPointerDown={() => onFocusPane?.(paneId)}
            onDragOver={(e) => handlePaneDragOver(pane, e)}
            onDrop={(e) => handlePaneDrop(pane, e)}
            onDragEnd={endPaneDrag}
          >
            {showPaneControls && (onToggleMaximize || onDropPane) && !isStackedHidden && (
              <div className="trove-split-pane-controls">
                {onDropPane && (
                  <button
                    type="button"
                    className="trove-split-pane-control-btn"
                    draggable
                    aria-label={`Drag pane ${getPaneTitle ? getPaneTitle(paneId) : paneId}`}
                    title="Drag to dock or split pane"
                    data-testid="pane-drag-handle"
                    data-pane-id={paneId}
                    onDragStart={(e) => startPaneDrag(paneId, e)}
                    onDragEnd={endPaneDrag}
                  >
                    ⋮⋮
                  </button>
                )}
                {onToggleMaximize && (
                  <button
                    type="button"
                    className="trove-split-pane-control-btn"
                    aria-label={isMaximized ? "Restore pane" : "Maximize pane"}
                    aria-pressed={isMaximized}
                    title={isMaximized ? "Restore split layout" : "Maximize pane"}
                    data-testid="pane-maximize-toggle"
                    data-pane-id={paneId}
                    onClick={(e) => {
                      e.stopPropagation();
                      onToggleMaximize(paneId);
                    }}
                  >
                    {isMaximized ? "⤡" : "⤢"}
                  </button>
                )}
              </div>
            )}

            <div className="trove-split-pane-body">{renderPane(pane, meta)}</div>

            {onDropPane && draggingPaneId && draggingPaneId !== paneId && !isStackedHidden && (
              <div
                className="trove-split-drop-targets"
                data-testid="pane-drop-targets"
                aria-hidden="true"
              >
                {DROP_ZONES.map((zone) => (
                  <div
                    key={zone}
                    className="trove-split-drop-zone"
                    data-drop-zone={zone}
                    data-target-pane-id={paneId}
                    data-active={activeZone === zone ? "true" : "false"}
                  />
                ))}
              </div>
            )}
          </section>
        );
      })}

      {/* Interactive split dividers */}
      {effectiveLayout.dividers.map((divider) => {
        const isDragging = dragPreview?.splitId === divider.split_id;
        const boundsInfo = resolveSplitBounds(effectiveLayout, divider, root);
        const isHorizontalSplit = divider.axis === "horizontal";
        const hitThickness = Math.max(7, isHorizontalSplit ? divider.frame.width : divider.frame.height);
        const left = isHorizontalSplit
          ? divider.frame.x - originX + divider.frame.width / 2 - hitThickness / 2
          : divider.frame.x - originX;
        const top = isHorizontalSplit
          ? divider.frame.y - originY
          : divider.frame.y - originY + divider.frame.height / 2 - hitThickness / 2;
        const width = isHorizontalSplit ? hitThickness : divider.frame.width;
        const height = isHorizontalSplit ? divider.frame.height : hitThickness;

        return (
          <div
            key={`divider:${divider.split_id}`}
            role="separator"
            tabIndex={0}
            aria-label={`Resize split ${divider.split_id}`}
            aria-orientation={isHorizontalSplit ? "vertical" : "horizontal"}
            aria-valuemin={Math.round(minRatio * 100)}
            aria-valuemax={Math.round(maxRatio * 100)}
            aria-valuenow={Math.round(
              (isDragging && dragPreview ? dragPreview.ratio : boundsInfo.currentRatio) * 100,
            )}
            className="trove-split-tree-divider"
            data-testid="split-tree-divider"
            data-split-id={divider.split_id}
            data-split-axis={divider.axis}
            data-dragging={isDragging ? "true" : "false"}
            style={{
              left: `${left}px`,
              top: `${top}px`,
              width: `${width}px`,
              height: `${height}px`,
            }}
            onPointerDown={(e) => handleDividerPointerDown(divider, e)}
            onPointerMove={handleDividerPointerMove}
            onPointerUp={handleDividerPointerUp}
            onPointerCancel={handleDividerPointerCancel}
            onDoubleClick={() => {
              if (onEqualizeSplits) {
                onEqualizeSplits();
              } else {
                onCommitRatio?.(divider.split_id, 0.5);
              }
            }}
            onKeyDown={(e) => handleDividerKeyDown(divider, e)}
          >
            <span className="trove-split-tree-divider-line" aria-hidden="true" />
          </div>
        );
      })}
    </div>
  );
}
