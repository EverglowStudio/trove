import {
  useCallback,
  useEffect,
  useLayoutEffect,
  useMemo,
  useRef,
  useState,
} from "react";
import type { KeyboardEvent, ReactNode, UIEvent } from "react";
import { isEditableEventTarget } from "./LayoutPrimitives.tsx";
import type { VirtualRestoreAnchor, VirtualViewportChange } from "./VirtualizedList.tsx";

export interface ComputeGridMetricsOptions {
  readonly containerWidth: number;
  readonly itemCount: number;
  readonly tileWidth?: number;
  readonly minTileWidth?: number;
  readonly gap?: number;
  readonly padding?: number;
  readonly aspectRatio?: number;
  readonly footerHeight?: number;
  readonly tileHeight?: number;
}

export interface VirtualGridMetrics {
  readonly containerWidth: number;
  readonly columnCount: number;
  readonly rowCount: number;
  readonly tileWidth: number;
  readonly tileHeight: number;
  readonly rowPitch: number;
  readonly gap: number;
  readonly padding: number;
  readonly totalHeight: number;
}

export interface ComputeGridVirtualRangeOptions {
  readonly metrics: VirtualGridMetrics;
  readonly itemCount: number;
  readonly scrollTop: number;
  readonly viewportHeight: number;
  readonly overscanRows?: number;
}

export interface VirtualGridRangeResult {
  readonly startRow: number;
  readonly endRow: number;
  readonly visibleStartRow: number;
  readonly visibleEndRow: number;
  readonly startIndex: number;
  readonly endIndex: number;
  readonly visibleStartIndex: number;
  readonly visibleEndIndex: number;
  readonly firstVisibleIndex: number | null;
  readonly firstVisiblePixelOffset: number;
  readonly totalHeight: number;
}

export interface GridShiftCompensationInput {
  readonly prevGeneration?: number | string;
  readonly nextGeneration?: number | string;
  readonly prevKeys: readonly string[];
  readonly nextKeys: readonly string[];
  readonly prevMetrics: VirtualGridMetrics;
  readonly nextMetrics: VirtualGridMetrics;
  readonly anchorKey: string | null;
  readonly fallbackAnchorKeys?: readonly string[];
  readonly currentScrollTop: number;
}

export interface GridShiftCompensationResult {
  readonly adjusted: boolean;
  readonly reason: "none" | "window_shift" | "layout_change";
  readonly anchorKey: string | null;
  readonly prevRowTop: number | null;
  readonly nextRowTop: number | null;
  readonly deltaPx: number;
  readonly nextScrollTop: number;
}

export interface VirtualizedGridProps<T> {
  readonly items: readonly T[];
  readonly getItemKey: (item: T, index: number) => string;
  readonly renderTile: (
    item: T,
    index: number,
    meta: {
      readonly key: string;
      readonly selected: boolean;
      readonly width: number;
      readonly height: number;
      readonly column: number;
      readonly row: number;
    },
  ) => ReactNode;
  readonly tileWidth?: number;
  readonly minTileWidth?: number;
  readonly gap?: number;
  readonly padding?: number;
  readonly aspectRatio?: number;
  readonly footerHeight?: number;
  readonly tileHeight?: number;
  readonly overscanRows?: number;
  readonly fallbackWidth?: number;
  readonly estimatedViewportHeight?: number;
  readonly generation?: number | string;
  readonly hasNext?: boolean;
  readonly hasPrevious?: boolean;
  readonly loading?: boolean;
  readonly reachEndThresholdPx?: number;
  readonly reachStartThresholdPx?: number;
  readonly onReachEnd?: () => void;
  readonly onReachStart?: () => void;
  readonly onViewportChange?: (change: VirtualViewportChange) => void;
  readonly restoreAnchor?: VirtualRestoreAnchor | null;
  readonly selectedKey?: string | null;
  readonly onSelectKey?: (key: string, item: T, index: number) => void;
  readonly onActivateKey?: (key: string, item: T, index: number) => void;
  readonly onKeyShortcut?: (
    event: KeyboardEvent<HTMLDivElement>,
    selectedKey: string | null,
  ) => void;
  readonly ariaLabel?: string;
  readonly className?: string;
}

const DEFAULT_TILE_WIDTH = 180;
const DEFAULT_MIN_TILE_WIDTH = 120;
const DEFAULT_GAP = 12;
const DEFAULT_PADDING = 12;
const DEFAULT_ASPECT_RATIO = 1;
const DEFAULT_FOOTER_HEIGHT = 44;
const DEFAULT_OVERSCAN_ROWS = 3;
const DEFAULT_FALLBACK_WIDTH = 800;
const DEFAULT_ESTIMATED_VIEWPORT_HEIGHT = 600;

function sanitizePositive(value: number | undefined, fallback: number): number {
  return value !== undefined && Number.isFinite(value) && value > 0 ? value : fallback;
}

function sanitizeNonNegative(value: number | undefined, fallback: number): number {
  return value !== undefined && Number.isFinite(value) && value >= 0 ? value : fallback;
}

/**
 * Pure deterministic grid geometry solver computing responsive column count and
 * fixed aspect-ratio tile dimensions so late-decoded thumbnails never shift layout.
 */
export function computeGridMetrics({
  containerWidth,
  itemCount,
  tileWidth = DEFAULT_TILE_WIDTH,
  minTileWidth = DEFAULT_MIN_TILE_WIDTH,
  gap = DEFAULT_GAP,
  padding = DEFAULT_PADDING,
  aspectRatio = DEFAULT_ASPECT_RATIO,
  footerHeight = DEFAULT_FOOTER_HEIGHT,
  tileHeight,
}: ComputeGridMetricsOptions): VirtualGridMetrics {
  const safeContainerWidth = sanitizePositive(containerWidth, DEFAULT_FALLBACK_WIDTH);
  const safeCount = Math.max(0, Math.trunc(itemCount));
  const safeGap = sanitizeNonNegative(gap, DEFAULT_GAP);
  const safePadding = sanitizeNonNegative(padding, DEFAULT_PADDING);
  const safeMinTileWidth = sanitizePositive(minTileWidth, DEFAULT_MIN_TILE_WIDTH);
  const targetTileWidth = Math.max(safeMinTileWidth, sanitizePositive(tileWidth, safeMinTileWidth));
  const safeAspectRatio = sanitizePositive(aspectRatio, DEFAULT_ASPECT_RATIO);
  const safeFooterHeight = sanitizeNonNegative(footerHeight, DEFAULT_FOOTER_HEIGHT);

  const innerWidth = Math.max(1, safeContainerWidth - safePadding * 2);
  const columnCount = Math.max(
    1,
    Math.floor((innerWidth + safeGap) / (targetTileWidth + safeGap)),
  );
  const actualTileWidth = Math.max(
    1,
    (innerWidth - Math.max(0, columnCount - 1) * safeGap) / columnCount,
  );
  const actualTileHeight =
    tileHeight !== undefined && Number.isFinite(tileHeight) && tileHeight > 0
      ? tileHeight
      : Math.max(1, Math.round(actualTileWidth / safeAspectRatio) + safeFooterHeight);

  const rowCount = safeCount === 0 ? 0 : Math.ceil(safeCount / columnCount);
  const rowPitch = actualTileHeight + safeGap;
  const totalHeight =
    rowCount === 0
      ? safePadding * 2
      : safePadding * 2 + rowCount * actualTileHeight + Math.max(0, rowCount - 1) * safeGap;

  return {
    containerWidth: safeContainerWidth,
    columnCount,
    rowCount,
    tileWidth: actualTileWidth,
    tileHeight: actualTileHeight,
    rowPitch,
    gap: safeGap,
    padding: safePadding,
    totalHeight,
  };
}

/**
 * Pure row-based virtual range solver for `VirtualizedGrid`.
 */
export function computeGridVirtualRange({
  metrics,
  itemCount,
  scrollTop,
  viewportHeight,
  overscanRows = DEFAULT_OVERSCAN_ROWS,
}: ComputeGridVirtualRangeOptions): VirtualGridRangeResult {
  const safeCount = Math.max(0, Math.trunc(itemCount));
  const safeOverscan = Math.max(0, Math.trunc(overscanRows));
  if (safeCount === 0 || metrics.rowCount === 0) {
    return {
      startRow: 0,
      endRow: 0,
      visibleStartRow: 0,
      visibleEndRow: 0,
      startIndex: 0,
      endIndex: 0,
      visibleStartIndex: -1,
      visibleEndIndex: 0,
      firstVisibleIndex: null,
      firstVisiblePixelOffset: 0,
      totalHeight: metrics.totalHeight,
    };
  }

  const effectiveScrollTop = Math.max(0, Number.isFinite(scrollTop) ? scrollTop : 0);
  const effectiveViewportHeight = Math.max(
    0,
    Number.isFinite(viewportHeight) ? viewportHeight : 0,
  );

  const relTop = effectiveScrollTop - metrics.padding;
  let visibleStartRow: number;
  if (relTop <= 0) {
    visibleStartRow = 0;
  } else {
    const candidate = Math.floor(relTop / metrics.rowPitch);
    const rowBottom = candidate * metrics.rowPitch + metrics.tileHeight;
    visibleStartRow = Math.min(metrics.rowCount, rowBottom > relTop ? candidate : candidate + 1);
  }

  const relBottom = effectiveScrollTop + effectiveViewportHeight - metrics.padding;
  const visibleEndRow =
    effectiveViewportHeight <= 0 || relBottom <= 0
      ? visibleStartRow
      : Math.max(
          visibleStartRow,
          Math.min(metrics.rowCount, Math.ceil(relBottom / metrics.rowPitch)),
        );

  const startRow = Math.max(0, visibleStartRow - safeOverscan);
  const endRow = Math.min(metrics.rowCount, visibleEndRow + safeOverscan);

  const startIndex = Math.min(safeCount, startRow * metrics.columnCount);
  const endIndex = Math.min(safeCount, endRow * metrics.columnCount);

  const hasVisibleRows = visibleStartRow < visibleEndRow;
  const visibleStartIndex = hasVisibleRows
    ? Math.min(safeCount, visibleStartRow * metrics.columnCount)
    : -1;
  const visibleEndIndex = hasVisibleRows
    ? Math.min(safeCount, visibleEndRow * metrics.columnCount)
    : 0;
  const firstVisibleIndex =
    visibleStartIndex >= 0 && visibleStartIndex < safeCount ? visibleStartIndex : null;
  const firstVisibleRowTop = metrics.padding + visibleStartRow * metrics.rowPitch;
  const firstVisiblePixelOffset =
    firstVisibleIndex !== null ? Math.max(0, effectiveScrollTop - firstVisibleRowTop) : 0;

  return {
    startRow,
    endRow,
    visibleStartRow,
    visibleEndRow,
    startIndex,
    endIndex,
    visibleStartIndex,
    visibleEndIndex,
    firstVisibleIndex,
    firstVisiblePixelOffset,
    totalHeight: metrics.totalHeight,
  };
}

/**
 * Pure scroll-offset compensation for both:
 * 1. Sliding-window eviction / prepend (`prevFirstKey !== nextFirstKey`, same generation)
 * 2. Zoom (`tileWidth`) or container resize geometry changes (`columnCount` / `rowPitch` change)
 *    preserving the user's visible object position cleanly.
 */
export function computeGridShiftCompensation({
  prevGeneration,
  nextGeneration,
  prevKeys,
  nextKeys,
  prevMetrics,
  nextMetrics,
  anchorKey,
  fallbackAnchorKeys,
  currentScrollTop,
}: GridShiftCompensationInput): GridShiftCompensationResult {
  const safeScrollTop = Math.max(0, Number.isFinite(currentScrollTop) ? currentScrollTop : 0);
  const noop: GridShiftCompensationResult = {
    adjusted: false,
    reason: "none",
    anchorKey: null,
    prevRowTop: null,
    nextRowTop: null,
    deltaPx: 0,
    nextScrollTop: safeScrollTop,
  };

  if (prevGeneration !== undefined && nextGeneration !== undefined && prevGeneration !== nextGeneration) {
    return noop;
  }
  if (prevKeys.length === 0 || nextKeys.length === 0) {
    return noop;
  }

  const windowShifted = prevKeys[0] !== nextKeys[0];
  const layoutChanged =
    prevMetrics.columnCount !== nextMetrics.columnCount ||
    prevMetrics.rowPitch !== nextMetrics.rowPitch ||
    prevMetrics.padding !== nextMetrics.padding;

  if (!windowShifted && !layoutChanged) {
    return noop;
  }

  // When resting at the very top and only tile zoom/width changed (no window origin shift), keep top at 0.
  if (!windowShifted && safeScrollTop === 0) {
    return noop;
  }

  const candidates: string[] = [];
  if (anchorKey) candidates.push(anchorKey);
  if (fallbackAnchorKeys) {
    for (const key of fallbackAnchorKeys) {
      if (key && !candidates.includes(key)) {
        candidates.push(key);
      }
    }
  }
  if (candidates.length === 0) {
    return noop;
  }

  const prevIndexByKey = new Map<string, number>();
  for (let i = 0; i < prevKeys.length; i += 1) {
    prevIndexByKey.set(prevKeys[i]!, i);
  }
  const nextIndexByKey = new Map<string, number>();
  for (let i = 0; i < nextKeys.length; i += 1) {
    nextIndexByKey.set(nextKeys[i]!, i);
  }

  for (const candidate of candidates) {
    const prevIdx = prevIndexByKey.get(candidate);
    const nextIdx = nextIndexByKey.get(candidate);
    if (prevIdx === undefined || nextIdx === undefined) continue;

    const prevRow = Math.floor(prevIdx / prevMetrics.columnCount);
    const nextRow = Math.floor(nextIdx / nextMetrics.columnCount);
    const prevRowTop = prevMetrics.padding + prevRow * prevMetrics.rowPitch;
    const nextRowTop = nextMetrics.padding + nextRow * nextMetrics.rowPitch;

    let nextScrollTop: number;
    if (prevMetrics.rowPitch === nextMetrics.rowPitch) {
      nextScrollTop = Math.max(0, safeScrollTop + (nextRowTop - prevRowTop));
    } else {
      const subRowOffset = Math.max(0, Math.min(prevMetrics.rowPitch, safeScrollTop - prevRowTop));
      const scaledOffset = Math.round((subRowOffset / prevMetrics.rowPitch) * nextMetrics.rowPitch);
      nextScrollTop = Math.max(0, nextRowTop + scaledOffset);
    }

    const deltaPx = nextScrollTop - safeScrollTop;
    if (deltaPx === 0) {
      return {
        adjusted: false,
        reason: "none",
        anchorKey: candidate,
        prevRowTop,
        nextRowTop,
        deltaPx: 0,
        nextScrollTop: safeScrollTop,
      };
    }

    return {
      adjusted: true,
      reason: windowShifted ? "window_shift" : "layout_change",
      anchorKey: candidate,
      prevRowTop,
      nextRowTop,
      deltaPx,
      nextScrollTop,
    };
  }

  return noop;
}

function areViewportChangesEqual(
  prev: VirtualViewportChange | null,
  next: VirtualViewportChange,
): boolean {
  if (!prev) return false;
  if (prev.firstVisibleKey !== next.firstVisibleKey) return false;
  if (Math.round(prev.pixelOffset) !== Math.round(next.pixelOffset)) return false;
  if (prev.visibleKeys.length !== next.visibleKeys.length) return false;
  for (let i = 0; i < prev.visibleKeys.length; i += 1) {
    if (prev.visibleKeys[i] !== next.visibleKeys[i]) return false;
  }
  return true;
}

/**
 * High-FPS responsive virtualized gallery grid with fixed aspect-ratio cells,
 * zero layout shift on late thumbnail decode, sliding-window eviction scroll
 * compensation, zoom/resize anchor preservation, and 2D keyboard navigation.
 */
export function VirtualizedGrid<T>({
  items,
  getItemKey,
  renderTile,
  tileWidth = DEFAULT_TILE_WIDTH,
  minTileWidth = DEFAULT_MIN_TILE_WIDTH,
  gap = DEFAULT_GAP,
  padding = DEFAULT_PADDING,
  aspectRatio = DEFAULT_ASPECT_RATIO,
  footerHeight = DEFAULT_FOOTER_HEIGHT,
  tileHeight,
  overscanRows = DEFAULT_OVERSCAN_ROWS,
  fallbackWidth = DEFAULT_FALLBACK_WIDTH,
  estimatedViewportHeight = DEFAULT_ESTIMATED_VIEWPORT_HEIGHT,
  generation = 0,
  hasNext = true,
  hasPrevious = true,
  loading = false,
  reachEndThresholdPx,
  reachStartThresholdPx,
  onReachEnd,
  onReachStart,
  onViewportChange,
  restoreAnchor,
  selectedKey,
  onSelectKey,
  onActivateKey,
  onKeyShortcut,
  ariaLabel = "Virtualized grid",
  className,
}: VirtualizedGridProps<T>) {
  const scrollContainerRef = useRef<HTMLDivElement | null>(null);
  const [scrollTop, setScrollTop] = useState(0);
  const [containerSize, setContainerSize] = useState(() => ({
    width: sanitizePositive(fallbackWidth, DEFAULT_FALLBACK_WIDTH),
    height: sanitizePositive(estimatedViewportHeight, DEFAULT_ESTIMATED_VIEWPORT_HEIGHT),
  }));

  const scrollTopRef = useRef(0);
  const containerSizeRef = useRef(containerSize);
  containerSizeRef.current = containerSize;

  const itemKeys = useMemo(
    () => items.map((item, idx) => getItemKey(item, idx)),
    [getItemKey, items],
  );

  const keyToIndex = useMemo(() => {
    const map = new Map<string, number>();
    for (let i = 0; i < itemKeys.length; i += 1) {
      map.set(itemKeys[i]!, i);
    }
    return map;
  }, [itemKeys]);

  const metrics = useMemo(
    () =>
      computeGridMetrics({
        containerWidth: containerSize.width,
        itemCount: items.length,
        tileWidth,
        minTileWidth,
        gap,
        padding,
        aspectRatio,
        footerHeight,
        ...(tileHeight !== undefined ? { tileHeight } : {}),
      }),
    [
      aspectRatio,
      containerSize.width,
      footerHeight,
      gap,
      items.length,
      minTileWidth,
      padding,
      tileHeight,
      tileWidth,
    ],
  );

  const range = useMemo(
    () =>
      computeGridVirtualRange({
        metrics,
        itemCount: items.length,
        scrollTop,
        viewportHeight: containerSize.height,
        overscanRows,
      }),
    [containerSize.height, items.length, metrics, overscanRows, scrollTop],
  );

  const currentFirstVisibleKey =
    range.firstVisibleIndex !== null ? (itemKeys[range.firstVisibleIndex] ?? null) : null;
  const currentVisibleKeys = useMemo(() => {
    if (range.visibleStartIndex < 0 || range.visibleEndIndex <= range.visibleStartIndex) {
      return [] as string[];
    }
    return itemKeys.slice(range.visibleStartIndex, range.visibleEndIndex);
  }, [itemKeys, range.visibleEndIndex, range.visibleStartIndex]);

  const prevStateRef = useRef<{
    generation: number | string;
    firstKey: string | null;
    lastKey: string | null;
    keys: readonly string[];
    metrics: VirtualGridMetrics;
    firstVisibleKey: string | null;
    visibleKeys: readonly string[];
  } | null>(null);

  const lastAppliedRestoreTokenRef = useRef<string | number | null>(null);
  const lastEndBoundaryRef = useRef<string | null>(null);
  const lastStartBoundaryRef = useRef<string | null>(null);
  const lastWindowBoundaryIdentityRef = useRef<string>("");
  const suppressAutoPaginationRef = useRef<boolean>(true);
  const lastUserScrollDirRef = useRef<"up" | "down" | null>(null);
  const pinnedAnchorRef = useRef<{
    readonly key: string;
    readonly subRowFraction: number;
  } | null>(null);

  const firstKey = itemKeys[0] ?? null;
  const lastKey = itemKeys.length > 0 ? (itemKeys[itemKeys.length - 1] ?? null) : null;
  const windowBoundaryIdentity = `${String(generation)}:${firstKey ?? ""}:${lastKey ?? ""}`;

  // Observe width & height via ResizeObserver (with clean fallbackWidth / estimatedViewportHeight).
  useEffect(() => {
    const el = scrollContainerRef.current;
    if (!el) return;

    const updateSize = (w: number, h: number) => {
      const nextWidth = w > 0 ? w : containerSizeRef.current.width;
      const nextHeight = h > 0 ? h : containerSizeRef.current.height;
      if (
        nextWidth !== containerSizeRef.current.width ||
        nextHeight !== containerSizeRef.current.height
      ) {
        const next = { width: nextWidth, height: nextHeight };
        containerSizeRef.current = next;
        setContainerSize(next);
      }
    };

    updateSize(el.clientWidth, el.clientHeight);

    if (typeof ResizeObserver === "undefined") {
      return;
    }
    const observer = new ResizeObserver((entries) => {
      const entry = entries[0];
      updateSize(
        entry?.contentRect?.width ?? el.clientWidth,
        entry?.contentRect?.height ?? el.clientHeight,
      );
    });
    observer.observe(el);
    return () => {
      observer.disconnect();
    };
  }, []);

  // Pre-paint restoration, sliding-window eviction compensation, and drift-free zoom/resize anchor preservation.
  useLayoutEffect(() => {
    const el = scrollContainerRef.current;
    let appliedScrollTop: number | null = null;
    const liveViewportHeight =
      el && el.clientHeight > 0 ? el.clientHeight : containerSizeRef.current.height;
    const maxScrollTop = Math.max(0, metrics.totalHeight - liveViewportHeight);

    const prev = prevStateRef.current;
    if (prev && prev.generation !== generation) {
      pinnedAnchorRef.current = null;
    }

    if (restoreAnchor && restoreAnchor.token !== lastAppliedRestoreTokenRef.current) {
      const targetIndex = keyToIndex.get(restoreAnchor.key);
      if (targetIndex !== undefined) {
        const row = Math.floor(targetIndex / metrics.columnCount);
        const rowTop = metrics.padding + row * metrics.rowPitch;
        const rawPixelOffset = restoreAnchor.pixelOffset ?? 0;
        const targetScrollTop = Math.max(0, rowTop + rawPixelOffset);
        lastAppliedRestoreTokenRef.current = restoreAnchor.token;
        pinnedAnchorRef.current = {
          key: restoreAnchor.key,
          subRowFraction: Math.max(0, Math.min(1, rawPixelOffset / metrics.rowPitch)),
        };
        appliedScrollTop = Math.min(targetScrollTop, maxScrollTop);
      }
    }

    if (appliedScrollTop === null && prev && prev.generation === generation) {
      const windowShifted = prev.firstKey !== firstKey;
      const layoutChanged =
        prev.metrics.columnCount !== metrics.columnCount ||
        prev.metrics.rowPitch !== metrics.rowPitch ||
        prev.metrics.padding !== metrics.padding;

      if (!windowShifted && layoutChanged && scrollTopRef.current > 0) {
        // Capture the original user-scrolled anchor once and retain it across consecutive resizes/zooms.
        if (pinnedAnchorRef.current === null && prev.firstVisibleKey !== null) {
          const prevIdx = prev.keys.indexOf(prev.firstVisibleKey);
          if (prevIdx >= 0) {
            const prevRow = Math.floor(prevIdx / prev.metrics.columnCount);
            const prevRowTop = prev.metrics.padding + prevRow * prev.metrics.rowPitch;
            const subRowOffset = Math.max(
              0,
              Math.min(prev.metrics.rowPitch, scrollTopRef.current - prevRowTop),
            );
            pinnedAnchorRef.current = {
              key: prev.firstVisibleKey,
              subRowFraction: subRowOffset / prev.metrics.rowPitch,
            };
          }
        }

        const pinned = pinnedAnchorRef.current;
        if (pinned !== null) {
          const nextIdx = keyToIndex.get(pinned.key);
          if (nextIdx !== undefined) {
            const nextRow = Math.floor(nextIdx / metrics.columnCount);
            const nextRowTop = metrics.padding + nextRow * metrics.rowPitch;
            const target = Math.max(
              0,
              nextRowTop + Math.round(pinned.subRowFraction * metrics.rowPitch),
            );
            const clamped = Math.min(target, maxScrollTop);
            if (clamped !== scrollTopRef.current) {
              appliedScrollTop = clamped;
            }
          } else {
            pinnedAnchorRef.current = null;
          }
        }
      }

      if (appliedScrollTop === null && (windowShifted || (layoutChanged && pinnedAnchorRef.current === null))) {
        const comp = computeGridShiftCompensation({
          prevGeneration: prev.generation,
          nextGeneration: generation,
          prevKeys: prev.keys,
          nextKeys: itemKeys,
          prevMetrics: prev.metrics,
          nextMetrics: metrics,
          anchorKey: pinnedAnchorRef.current?.key ?? prev.firstVisibleKey,
          fallbackAnchorKeys: prev.visibleKeys,
          currentScrollTop: scrollTopRef.current,
        });
        if (comp.adjusted) {
          appliedScrollTop = Math.max(0, Math.min(comp.nextScrollTop, maxScrollTop));
        }
      }
    }

    if (appliedScrollTop !== null) {
      suppressAutoPaginationRef.current = true;
      let actualScrollTop = appliedScrollTop;
      if (el) {
        if (el.scrollTop !== appliedScrollTop) {
          el.scrollTop = appliedScrollTop;
        }
        actualScrollTop = Math.max(0, Math.min(el.scrollTop, maxScrollTop));
      }
      scrollTopRef.current = actualScrollTop;
      setScrollTop(actualScrollTop);
    }

    const effectiveRange =
      appliedScrollTop !== null
        ? computeGridVirtualRange({
            metrics,
            itemCount: items.length,
            scrollTop: scrollTopRef.current,
            viewportHeight: liveViewportHeight,
            overscanRows,
          })
        : range;

    const effectiveFirstVisibleKey =
      effectiveRange.firstVisibleIndex !== null
        ? (itemKeys[effectiveRange.firstVisibleIndex] ?? null)
        : null;
    const effectiveVisibleKeys =
      effectiveRange.visibleStartIndex >= 0 &&
      effectiveRange.visibleEndIndex > effectiveRange.visibleStartIndex
        ? itemKeys.slice(effectiveRange.visibleStartIndex, effectiveRange.visibleEndIndex)
        : [];

    prevStateRef.current = {
      generation,
      firstKey,
      lastKey,
      keys: itemKeys,
      metrics,
      firstVisibleKey: effectiveFirstVisibleKey,
      visibleKeys: effectiveVisibleKeys,
    };
  }, [
    firstKey,
    generation,
    itemKeys,
    items.length,
    keyToIndex,
    lastKey,
    metrics,
    overscanRows,
    range,
    restoreAnchor,
  ]);

  if (lastWindowBoundaryIdentityRef.current !== windowBoundaryIdentity) {
    lastWindowBoundaryIdentityRef.current = windowBoundaryIdentity;
    lastEndBoundaryRef.current = null;
    lastStartBoundaryRef.current = null;
    suppressAutoPaginationRef.current = true;
  }

  const onReachEndRef = useRef(onReachEnd);
  onReachEndRef.current = onReachEnd;
  const onReachStartRef = useRef(onReachStart);
  onReachStartRef.current = onReachStart;

  const endThreshold = reachEndThresholdPx ?? metrics.rowPitch * 2;
  const startThreshold = reachStartThresholdPx ?? metrics.rowPitch * 2;

  useEffect(() => {
    if (loading || items.length === 0 || firstKey === null || lastKey === null) return;
    if (suppressAutoPaginationRef.current) return;

    const currentScroll = scrollTopRef.current;
    const currentViewport = containerSizeRef.current.height;
    const distanceFromBottom = metrics.totalHeight - (currentScroll + currentViewport);

    if (
      hasNext &&
      onReachEndRef.current &&
      lastUserScrollDirRef.current !== "up" &&
      distanceFromBottom <= endThreshold
    ) {
      const endToken = `${String(generation)}:end:${firstKey}:${lastKey}`;
      if (lastEndBoundaryRef.current !== endToken) {
        lastEndBoundaryRef.current = endToken;
        onReachEndRef.current();
      }
    }

    if (
      hasPrevious &&
      onReachStartRef.current &&
      lastUserScrollDirRef.current !== "down" &&
      currentScroll <= startThreshold
    ) {
      const startToken = `${String(generation)}:start:${firstKey}:${lastKey}`;
      if (lastStartBoundaryRef.current !== startToken) {
        lastStartBoundaryRef.current = startToken;
        onReachStartRef.current();
      }
    }
  }, [
    endThreshold,
    firstKey,
    generation,
    hasNext,
    hasPrevious,
    items.length,
    lastKey,
    loading,
    metrics.totalHeight,
    scrollTop,
    startThreshold,
    containerSize.height,
  ]);

  // rAF-coalesced viewport anchor reporting.
  const onViewportChangeRef = useRef(onViewportChange);
  onViewportChangeRef.current = onViewportChange;
  const pendingViewportRef = useRef<VirtualViewportChange | null>(null);
  const lastEmittedViewportRef = useRef<VirtualViewportChange | null>(null);
  const rafIdRef = useRef<number | null>(null);
  const timeoutIdRef = useRef<ReturnType<typeof setTimeout> | null>(null);

  const cancelScheduledViewportNotify = useCallback(() => {
    if (rafIdRef.current !== null && typeof cancelAnimationFrame === "function") {
      cancelAnimationFrame(rafIdRef.current);
      rafIdRef.current = null;
    }
    if (timeoutIdRef.current !== null) {
      clearTimeout(timeoutIdRef.current);
      timeoutIdRef.current = null;
    }
  }, []);

  useEffect(() => cancelScheduledViewportNotify, [cancelScheduledViewportNotify]);

  useEffect(() => {
    if (!onViewportChangeRef.current) return;

    const nextChange: VirtualViewportChange = {
      firstVisibleKey: currentFirstVisibleKey,
      visibleKeys: currentVisibleKeys,
      pixelOffset: range.firstVisiblePixelOffset,
    };

    if (areViewportChangesEqual(lastEmittedViewportRef.current, nextChange)) {
      pendingViewportRef.current = null;
      return;
    }

    pendingViewportRef.current = nextChange;

    const flush = () => {
      rafIdRef.current = null;
      timeoutIdRef.current = null;
      const pending = pendingViewportRef.current;
      if (!pending || !onViewportChangeRef.current) return;
      if (areViewportChangesEqual(lastEmittedViewportRef.current, pending)) {
        pendingViewportRef.current = null;
        return;
      }
      pendingViewportRef.current = null;
      lastEmittedViewportRef.current = pending;
      onViewportChangeRef.current(pending);
    };

    if (rafIdRef.current !== null || timeoutIdRef.current !== null) {
      return;
    }

    if (typeof requestAnimationFrame === "function") {
      rafIdRef.current = requestAnimationFrame(flush);
    } else {
      timeoutIdRef.current = setTimeout(flush, 16);
    }
  }, [currentFirstVisibleKey, currentVisibleKeys, range.firstVisiblePixelOffset]);

  const handleScroll = useCallback((event: UIEvent<HTMLDivElement>) => {
    const nextScrollTop = Math.max(0, event.currentTarget.scrollTop);
    if (nextScrollTop === scrollTopRef.current) return;
    lastUserScrollDirRef.current = nextScrollTop > scrollTopRef.current ? "down" : "up";
    suppressAutoPaginationRef.current = false;
    pinnedAnchorRef.current = null;
    scrollTopRef.current = nextScrollTop;
    setScrollTop(nextScrollTop);
  }, []);

  const ensureIndexVisible = useCallback(
    (index: number) => {
      const row = Math.floor(index / metrics.columnCount);
      const top = metrics.padding + row * metrics.rowPitch;
      const bottom = top + metrics.tileHeight;
      const currentScroll = scrollTopRef.current;
      const currentViewport = containerSizeRef.current.height;
      const maxScrollTop = Math.max(0, metrics.totalHeight - currentViewport);
      let nextScroll: number | null = null;
      if (top < currentScroll) {
        nextScroll = Math.max(0, Math.min(top - metrics.padding, maxScrollTop));
      } else if (bottom > currentScroll + currentViewport) {
        nextScroll = Math.max(0, Math.min(bottom + metrics.padding - currentViewport, maxScrollTop));
      }
      if (nextScroll !== null && nextScroll !== currentScroll) {
        lastUserScrollDirRef.current = nextScroll > currentScroll ? "down" : "up";
        suppressAutoPaginationRef.current = false;
        pinnedAnchorRef.current = null;
        let actualScroll = nextScroll;
        if (scrollContainerRef.current) {
          scrollContainerRef.current.scrollTop = nextScroll;
          actualScroll = Math.max(0, Math.min(scrollContainerRef.current.scrollTop, maxScrollTop));
        }
        scrollTopRef.current = actualScroll;
        setScrollTop(actualScroll);
      }
    },
    [metrics.columnCount, metrics.padding, metrics.rowPitch, metrics.tileHeight, metrics.totalHeight],
  );

  const handleKeyDown = useCallback(
    (event: KeyboardEvent<HTMLDivElement>) => {
      if (isEditableEventTarget(event.target)) return;
      if (event.nativeEvent?.isComposing) return;

      const currentIndex = selectedKey ? (keyToIndex.get(selectedKey) ?? -1) : -1;

      const selectIndex = (nextIndex: number) => {
        const clamped = Math.max(0, Math.min(items.length - 1, nextIndex));
        const item = items[clamped];
        const key = itemKeys[clamped];
        if (item === undefined || key === undefined) return;
        ensureIndexVisible(clamped);
        onSelectKey?.(key, item, clamped);
      };

      if (event.key === "ArrowRight") {
        event.preventDefault();
        if (items.length > 0) selectIndex(currentIndex < 0 ? 0 : currentIndex + 1);
        return;
      }
      if (event.key === "ArrowLeft") {
        event.preventDefault();
        if (items.length > 0) selectIndex(currentIndex <= 0 ? 0 : currentIndex - 1);
        return;
      }
      if (event.key === "ArrowDown") {
        event.preventDefault();
        if (items.length > 0) {
          selectIndex(currentIndex < 0 ? 0 : currentIndex + metrics.columnCount);
        }
        return;
      }
      if (event.key === "ArrowUp") {
        event.preventDefault();
        if (items.length > 0) {
          selectIndex(currentIndex < 0 ? 0 : currentIndex - metrics.columnCount);
        }
        return;
      }
      if (event.key === "Home") {
        event.preventDefault();
        if (items.length > 0) selectIndex(0);
        return;
      }
      if (event.key === "End") {
        event.preventDefault();
        if (items.length > 0) selectIndex(items.length - 1);
        return;
      }
      if (event.key === "Enter" && selectedKey && currentIndex >= 0) {
        const item = items[currentIndex];
        if (item !== undefined) {
          event.preventDefault();
          onActivateKey?.(selectedKey, item, currentIndex);
        }
        return;
      }

      onKeyShortcut?.(event, selectedKey ?? null);
    },
    [
      ensureIndexVisible,
      itemKeys,
      items,
      keyToIndex,
      metrics.columnCount,
      onActivateKey,
      onKeyShortcut,
      onSelectKey,
      selectedKey,
    ],
  );

  const renderedTiles: ReactNode[] = [];
  for (let idx = range.startIndex; idx < range.endIndex; idx += 1) {
    const item = items[idx];
    const key = itemKeys[idx];
    if (item === undefined || key === undefined) continue;
    const row = Math.floor(idx / metrics.columnCount);
    const col = idx % metrics.columnCount;
    const x = metrics.padding + col * (metrics.tileWidth + metrics.gap);
    const y = metrics.padding + row * metrics.rowPitch;
    const isSelected = selectedKey === key;

    renderedTiles.push(
      <div
        key={key}
        role="option"
        aria-selected={isSelected}
        tabIndex={isSelected ? 0 : -1}
        data-row-id={key}
        data-item-index={idx}
        data-grid-row={row}
        data-grid-col={col}
        className="trove-vgrid-tile"
        style={{
          width: `${metrics.tileWidth}px`,
          height: `${metrics.tileHeight}px`,
          transform: `translate3d(${x}px, ${y}px, 0)`,
        }}
        onClick={() => onSelectKey?.(key, item, idx)}
        onDoubleClick={() => onActivateKey?.(key, item, idx)}
      >
        {renderTile(item, idx, {
          key,
          selected: isSelected,
          width: metrics.tileWidth,
          height: metrics.tileHeight,
          column: col,
          row,
        })}
      </div>,
    );
  }

  return (
    <div
      ref={scrollContainerRef}
      role="listbox"
      aria-label={ariaLabel}
      tabIndex={0}
      className={className ? `trove-vgrid ${className}` : "trove-vgrid"}
      data-testid="virtualized-grid"
      data-columns={metrics.columnCount}
      data-tile-width={Math.round(metrics.tileWidth)}
      data-tile-height={Math.round(metrics.tileHeight)}
      data-rendered-tiles={renderedTiles.length}
      onScroll={handleScroll}
      onKeyDown={handleKeyDown}
    >
      <div
        className="trove-vgrid-spacer"
        data-testid="virtualized-grid-spacer"
        style={{ height: `${metrics.totalHeight}px` }}
      >
        {renderedTiles}
      </div>
    </div>
  );
}
