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

export interface VirtualListSection {
  readonly id: string;
  readonly title: string;
  readonly startIndex: number;
  readonly count: number;
  readonly level?: number;
  readonly continuedFromPrevious?: boolean;
  readonly totalItems?: number;
}

export type VirtualListLayoutEntry =
  | {
      readonly kind: "section";
      readonly entryIndex: number;
      readonly section: VirtualListSection;
      readonly sectionIndex: number;
      readonly top: number;
      readonly height: number;
    }
  | {
      readonly kind: "item";
      readonly entryIndex: number;
      readonly itemIndex: number;
      readonly top: number;
      readonly height: number;
    };

export interface VirtualListLayout {
  readonly entries: readonly VirtualListLayoutEntry[];
  readonly itemOffsets: readonly number[];
  readonly itemHeights: readonly number[];
  readonly totalHeight: number;
}

export interface BuildVirtualListLayoutOptions {
  readonly itemCount: number;
  readonly rowHeight: number;
  readonly getItemHeightAt?: (index: number) => number;
  readonly sections?: readonly VirtualListSection[];
  readonly sectionHeaderHeight?: number;
}

export interface ComputeVirtualRangeOptions {
  readonly layout?: VirtualListLayout;
  readonly itemCount?: number;
  readonly rowHeight?: number;
  readonly getItemHeightAt?: (index: number) => number;
  readonly sections?: readonly VirtualListSection[];
  readonly sectionHeaderHeight?: number;
  readonly scrollTop: number;
  readonly viewportHeight: number;
  readonly overscan?: number;
}

export interface VirtualRangeResult {
  readonly startEntryIndex: number;
  readonly endEntryIndex: number;
  readonly visibleStartEntryIndex: number;
  readonly visibleEndEntryIndex: number;
  readonly startIndex: number;
  readonly endIndex: number;
  readonly visibleStartIndex: number;
  readonly visibleEndIndex: number;
  readonly firstVisibleItemIndex: number | null;
  readonly firstVisiblePixelOffset: number;
  readonly totalHeight: number;
}

export interface WindowShiftCompensationInput {
  readonly prevGeneration?: number | string;
  readonly nextGeneration?: number | string;
  readonly prevKeys: readonly string[];
  readonly nextKeys: readonly string[];
  readonly prevItemOffsets: readonly number[];
  readonly nextItemOffsets: readonly number[];
  readonly anchorKey: string | null;
  readonly fallbackAnchorKeys?: readonly string[];
  readonly currentScrollTop: number;
}

export interface WindowShiftCompensationResult {
  readonly adjusted: boolean;
  readonly anchorKey: string | null;
  readonly prevOffset: number | null;
  readonly nextOffset: number | null;
  readonly deltaPx: number;
  readonly nextScrollTop: number;
}

export interface VirtualViewportChange {
  readonly firstVisibleKey: string | null;
  readonly visibleKeys: readonly string[];
  readonly pixelOffset: number;
}

export interface VirtualRestoreAnchor {
  readonly key: string;
  readonly pixelOffset?: number;
  readonly token: string | number;
}

export interface VirtualizedListProps<T> {
  readonly items: readonly T[];
  readonly getItemKey: (item: T, index: number) => string;
  readonly renderItem: (
    item: T,
    index: number,
    meta: { readonly key: string; readonly selected: boolean },
  ) => ReactNode;
  readonly rowHeight?: number;
  readonly getItemHeight?: (item: T, index: number) => number;
  readonly sections?: readonly VirtualListSection[];
  readonly sectionHeaderHeight?: number;
  readonly renderSectionHeader?: (section: VirtualListSection, index: number) => ReactNode;
  readonly overscan?: number;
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
  readonly stickyHeader?: ReactNode;
  readonly stickyHeaderHeight?: number;
  readonly ariaLabel?: string;
  readonly className?: string;
}

const DEFAULT_ROW_HEIGHT = 40;
const DEFAULT_SECTION_HEADER_HEIGHT = 28;
const DEFAULT_OVERSCAN = 6;
const DEFAULT_ESTIMATED_VIEWPORT_HEIGHT = 480;

function sanitizeHeight(value: number, fallback: number): number {
  return Number.isFinite(value) && value > 0 ? value : fallback;
}

/**
 * Build a deterministic entry offset table interleaving optional section headers
 * with fixed- or known-height items for O(log N) binary-search virtualization.
 */
export function buildVirtualListLayout({
  itemCount,
  rowHeight,
  getItemHeightAt,
  sections,
  sectionHeaderHeight = DEFAULT_SECTION_HEADER_HEIGHT,
}: BuildVirtualListLayoutOptions): VirtualListLayout {
  const safeRowHeight = sanitizeHeight(rowHeight, DEFAULT_ROW_HEIGHT);
  const safeSectionHeight = sanitizeHeight(sectionHeaderHeight, DEFAULT_SECTION_HEADER_HEIGHT);
  const safeCount = Math.max(0, Math.trunc(itemCount));

  const entries: VirtualListLayoutEntry[] = [];
  const itemOffsets = new Array<number>(safeCount);
  const itemHeights = new Array<number>(safeCount);

  let sectionsByStart: Map<number, Array<{ section: VirtualListSection; sectionIndex: number }>> | null =
    null;
  const trailingSections: Array<{ section: VirtualListSection; sectionIndex: number }> = [];

  if (sections && sections.length > 0) {
    sectionsByStart = new Map();
    for (let s = 0; s < sections.length; s += 1) {
      const section = sections[s]!;
      const clampedStart = Math.max(0, Math.trunc(section.startIndex));
      if (clampedStart >= safeCount) {
        trailingSections.push({ section, sectionIndex: s });
      } else {
        const bucket = sectionsByStart.get(clampedStart);
        if (bucket) {
          bucket.push({ section, sectionIndex: s });
        } else {
          sectionsByStart.set(clampedStart, [{ section, sectionIndex: s }]);
        }
      }
    }
  }

  let cursorY = 0;

  for (let i = 0; i < safeCount; i += 1) {
    const headerBucket = sectionsByStart?.get(i);
    if (headerBucket) {
      for (const { section, sectionIndex } of headerBucket) {
        entries.push({
          kind: "section",
          entryIndex: entries.length,
          section,
          sectionIndex,
          top: cursorY,
          height: safeSectionHeight,
        });
        cursorY += safeSectionHeight;
      }
    }

    const h = getItemHeightAt
      ? sanitizeHeight(getItemHeightAt(i), safeRowHeight)
      : safeRowHeight;
    itemOffsets[i] = cursorY;
    itemHeights[i] = h;
    entries.push({
      kind: "item",
      entryIndex: entries.length,
      itemIndex: i,
      top: cursorY,
      height: h,
    });
    cursorY += h;
  }

  for (const { section, sectionIndex } of trailingSections) {
    entries.push({
      kind: "section",
      entryIndex: entries.length,
      section,
      sectionIndex,
      top: cursorY,
      height: safeSectionHeight,
    });
    cursorY += safeSectionHeight;
  }

  return {
    entries,
    itemOffsets,
    itemHeights,
    totalHeight: cursorY,
  };
}

/**
 * O(log N) binary search for the first entry whose bottom edge exceeds `offset`.
 */
function findFirstEntryAfter(entries: readonly VirtualListLayoutEntry[], offset: number): number {
  let lo = 0;
  let hi = entries.length;
  while (lo < hi) {
    const mid = (lo + hi) >>> 1;
    const entry = entries[mid]!;
    if (entry.top + entry.height <= offset) {
      lo = mid + 1;
    } else {
      hi = mid;
    }
  }
  return lo;
}

/**
 * O(log N) binary search for the first entry whose top edge is >= `offset`.
 */
function findFirstEntryAtOrAfter(
  entries: readonly VirtualListLayoutEntry[],
  offset: number,
): number {
  let lo = 0;
  let hi = entries.length;
  while (lo < hi) {
    const mid = (lo + hi) >>> 1;
    const entry = entries[mid]!;
    if (entry.top < offset) {
      lo = mid + 1;
    } else {
      hi = mid;
    }
  }
  return lo;
}

/**
 * Pure deterministic virtual range calculation over fixed-height, known-height,
 * or sectioned lists using O(log N) binary search.
 */
export function computeVirtualRange(options: ComputeVirtualRangeOptions): VirtualRangeResult {
  const overscan = Math.max(0, Math.trunc(options.overscan ?? DEFAULT_OVERSCAN));
  const layout =
    options.layout ??
    buildVirtualListLayout({
      itemCount: options.itemCount ?? 0,
      rowHeight: options.rowHeight ?? DEFAULT_ROW_HEIGHT,
      ...(options.getItemHeightAt ? { getItemHeightAt: options.getItemHeightAt } : {}),
      ...(options.sections ? { sections: options.sections } : {}),
      ...(options.sectionHeaderHeight !== undefined
        ? { sectionHeaderHeight: options.sectionHeaderHeight }
        : {}),
    });

  const { entries, totalHeight } = layout;
  if (entries.length === 0) {
    return {
      startEntryIndex: 0,
      endEntryIndex: 0,
      visibleStartEntryIndex: 0,
      visibleEndEntryIndex: 0,
      startIndex: 0,
      endIndex: 0,
      visibleStartIndex: -1,
      visibleEndIndex: 0,
      firstVisibleItemIndex: null,
      firstVisiblePixelOffset: 0,
      totalHeight: 0,
    };
  }

  const effectiveScrollTop = Math.max(0, Number.isFinite(options.scrollTop) ? options.scrollTop : 0);
  const effectiveViewportHeight = Math.max(
    0,
    Number.isFinite(options.viewportHeight) ? options.viewportHeight : 0,
  );
  const viewportBottom = effectiveScrollTop + effectiveViewportHeight;

  const visibleStartEntryIndex = Math.min(
    entries.length,
    findFirstEntryAfter(entries, effectiveScrollTop),
  );
  const visibleEndEntryIndex =
    effectiveViewportHeight <= 0
      ? visibleStartEntryIndex
      : Math.max(
          visibleStartEntryIndex,
          Math.min(entries.length, findFirstEntryAtOrAfter(entries, viewportBottom)),
        );

  const startEntryIndex = Math.max(0, visibleStartEntryIndex - overscan);
  const endEntryIndex = Math.min(entries.length, visibleEndEntryIndex + overscan);

  let startIndex = -1;
  let endIndex = 0;
  for (let i = startEntryIndex; i < endEntryIndex; i += 1) {
    const entry = entries[i]!;
    if (entry.kind === "item") {
      if (startIndex === -1) startIndex = entry.itemIndex;
      endIndex = entry.itemIndex + 1;
    }
  }
  if (startIndex === -1) {
    startIndex = 0;
    endIndex = 0;
  }

  let visibleStartIndex = -1;
  let visibleEndIndex = 0;
  let firstVisibleItemEntry: Extract<VirtualListLayoutEntry, { kind: "item" }> | null = null;
  for (let i = visibleStartEntryIndex; i < visibleEndEntryIndex; i += 1) {
    const entry = entries[i]!;
    if (entry.kind === "item") {
      if (visibleStartIndex === -1) {
        visibleStartIndex = entry.itemIndex;
        firstVisibleItemEntry = entry;
      }
      visibleEndIndex = entry.itemIndex + 1;
    }
  }

  if (firstVisibleItemEntry === null && visibleStartEntryIndex < entries.length) {
    // Viewport may overlap only a section header; anchor to the immediate following item if present.
    for (let i = visibleStartEntryIndex; i < endEntryIndex; i += 1) {
      const entry = entries[i]!;
      if (entry.kind === "item") {
        firstVisibleItemEntry = entry;
        break;
      }
    }
  }

  const firstVisibleItemIndex = firstVisibleItemEntry ? firstVisibleItemEntry.itemIndex : null;
  const firstVisiblePixelOffset = firstVisibleItemEntry
    ? Math.max(0, effectiveScrollTop - firstVisibleItemEntry.top)
    : 0;

  return {
    startEntryIndex,
    endEntryIndex,
    visibleStartEntryIndex,
    visibleEndEntryIndex,
    startIndex,
    endIndex,
    visibleStartIndex,
    visibleEndIndex,
    firstVisibleItemIndex,
    firstVisiblePixelOffset,
    totalHeight,
  };
}

/**
 * Pure sliding-window eviction scroll-offset compensation.
 *
 * When a bounded sliding window evicts leading rows (e.g. page 4 arrives and
 * page 1 is evicted) or prepends earlier rows (scrolling back to page 1), the
 * first item key changes while the currently visible anchor item survives at a
 * shifted offset. Returning the exact `nextOffset - prevOffset` delta lets
 * `useLayoutEffect` update `scrollTop` atomically before paint with zero jump.
 */
export function computeWindowShiftCompensation({
  prevGeneration,
  nextGeneration,
  prevKeys,
  nextKeys,
  prevItemOffsets,
  nextItemOffsets,
  anchorKey,
  fallbackAnchorKeys,
  currentScrollTop,
}: WindowShiftCompensationInput): WindowShiftCompensationResult {
  const safeScrollTop = Math.max(0, Number.isFinite(currentScrollTop) ? currentScrollTop : 0);
  const noop: WindowShiftCompensationResult = {
    adjusted: false,
    anchorKey: null,
    prevOffset: null,
    nextOffset: null,
    deltaPx: 0,
    nextScrollTop: safeScrollTop,
  };

  if (prevGeneration !== undefined && nextGeneration !== undefined && prevGeneration !== nextGeneration) {
    return noop;
  }
  if (prevKeys.length === 0 || nextKeys.length === 0) {
    return noop;
  }

  const prevFirst = prevKeys[0];
  const nextFirst = nextKeys[0];
  if (prevFirst === nextFirst && safeScrollTop === 0) {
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
    const prevOffset = prevItemOffsets[prevIdx];
    const nextOffset = nextItemOffsets[nextIdx];
    if (prevOffset === undefined || nextOffset === undefined) continue;
    const deltaPx = nextOffset - prevOffset;
    if (deltaPx === 0) {
      return {
        adjusted: false,
        anchorKey: candidate,
        prevOffset,
        nextOffset,
        deltaPx: 0,
        nextScrollTop: safeScrollTop,
      };
    }
    const nextScrollTop = Math.max(0, safeScrollTop + deltaPx);
    return {
      adjusted: true,
      anchorKey: candidate,
      prevOffset,
      nextOffset,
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
 * High-performance 60 Hz virtualized list primitive supporting:
 * - Fixed-height and known-height rows with optional interleaved section headers
 * - O(log N) binary-search visible range calculation
 * - Atomic pre-paint scroll-offset compensation for bounded sliding-window eviction
 * - Directional boundary pagination deduplicated by `(generation, direction, firstKey, lastKey)`
 * - rAF-coalesced viewport anchor reporting & declarative anchor restoration
 * - Keyboard navigation (`ArrowUp`/`ArrowDown`/`Home`/`End`/`PageUp`/`PageDown`/`Enter`)
 */
export function VirtualizedList<T>({
  items,
  getItemKey,
  renderItem,
  rowHeight = DEFAULT_ROW_HEIGHT,
  getItemHeight,
  sections,
  sectionHeaderHeight = DEFAULT_SECTION_HEADER_HEIGHT,
  renderSectionHeader,
  overscan = DEFAULT_OVERSCAN,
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
  stickyHeader,
  stickyHeaderHeight,
  ariaLabel = "Virtualized list",
  className,
}: VirtualizedListProps<T>) {
  const scrollContainerRef = useRef<HTMLDivElement | null>(null);
  const stickyHeaderRef = useRef<HTMLDivElement | null>(null);
  const [scrollTop, setScrollTop] = useState(0);
  const [viewportHeight, setViewportHeight] = useState(() =>
    sanitizeHeight(estimatedViewportHeight, DEFAULT_ESTIMATED_VIEWPORT_HEIGHT),
  );
  const [measuredStickyHeight, setMeasuredStickyHeight] = useState(0);

  const effectiveStickyHeight = stickyHeader
    ? stickyHeaderHeight !== undefined && Number.isFinite(stickyHeaderHeight)
      ? Math.max(0, stickyHeaderHeight)
      : measuredStickyHeight
    : 0;
  const effectiveViewportHeight = Math.max(0, viewportHeight - effectiveStickyHeight);

  const scrollTopRef = useRef(0);
  const viewportHeightRef = useRef(viewportHeight);
  viewportHeightRef.current = viewportHeight;
  const effectiveViewportHeightRef = useRef(effectiveViewportHeight);
  effectiveViewportHeightRef.current = effectiveViewportHeight;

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

  const layout = useMemo(
    () =>
      buildVirtualListLayout({
        itemCount: items.length,
        rowHeight,
        ...(getItemHeight
          ? {
              getItemHeightAt: (idx: number) => {
                const item = items[idx];
                return item !== undefined ? getItemHeight(item, idx) : rowHeight;
              },
            }
          : {}),
        ...(sections ? { sections } : {}),
        sectionHeaderHeight,
      }),
    [getItemHeight, items, rowHeight, sectionHeaderHeight, sections],
  );

  const range = useMemo(
    () =>
      computeVirtualRange({
        layout,
        scrollTop,
        viewportHeight: effectiveViewportHeight,
        overscan,
      }),
    [effectiveViewportHeight, layout, overscan, scrollTop],
  );

  const currentFirstVisibleKey =
    range.firstVisibleItemIndex !== null ? (itemKeys[range.firstVisibleItemIndex] ?? null) : null;
  const currentVisibleKeys = useMemo(() => {
    if (range.visibleStartIndex < 0 || range.visibleEndIndex <= range.visibleStartIndex) {
      return [] as string[];
    }
    return itemKeys.slice(range.visibleStartIndex, range.visibleEndIndex);
  }, [itemKeys, range.visibleEndIndex, range.visibleStartIndex]);

  // Track previous rendered snapshot for atomic sliding-window shift compensation.
  const prevWindowRef = useRef<{
    generation: number | string;
    firstKey: string | null;
    lastKey: string | null;
    keys: readonly string[];
    itemOffsets: readonly number[];
    firstVisibleKey: string | null;
    visibleKeys: readonly string[];
  } | null>(null);

  const lastAppliedRestoreTokenRef = useRef<string | number | null>(null);
  const lastEndBoundaryRef = useRef<string | null>(null);
  const lastStartBoundaryRef = useRef<string | null>(null);
  const lastWindowBoundaryIdentityRef = useRef<string>("");
  const suppressAutoPaginationRef = useRef<boolean>(true);
  const lastUserScrollDirRef = useRef<"up" | "down" | null>(null);

  const firstKey = itemKeys[0] ?? null;
  const lastKey = itemKeys.length > 0 ? (itemKeys[itemKeys.length - 1] ?? null) : null;
  const windowBoundaryIdentity = `${String(generation)}:${firstKey ?? ""}:${lastKey ?? ""}`;

  // Observe container height via ResizeObserver (with clean fallback for SSR/mock DOM).
  useEffect(() => {
    const el = scrollContainerRef.current;
    if (!el) return;

    const measure = () => {
      if (el.clientHeight > 0 && el.clientHeight !== viewportHeightRef.current) {
        viewportHeightRef.current = el.clientHeight;
        setViewportHeight(el.clientHeight);
      }
    };
    measure();

    if (typeof ResizeObserver === "undefined") {
      return;
    }
    const observer = new ResizeObserver((entries) => {
      const entry = entries[0];
      const nextHeight = entry?.contentRect?.height ?? el.clientHeight;
      if (nextHeight > 0 && nextHeight !== viewportHeightRef.current) {
        viewportHeightRef.current = nextHeight;
        setViewportHeight(nextHeight);
      }
    });
    observer.observe(el);
    return () => {
      observer.disconnect();
    };
  }, []);

  // Measure sticky header height before paint whenever stickyHeader is rendered and no explicit override is supplied.
  useLayoutEffect(() => {
    if (!stickyHeader) {
      setMeasuredStickyHeight(0);
      return;
    }
    if (stickyHeaderHeight !== undefined && Number.isFinite(stickyHeaderHeight)) {
      return;
    }
    const headerEl = stickyHeaderRef.current;
    if (!headerEl) return;

    const measureHeader = () => {
      const rectHeight = headerEl.getBoundingClientRect?.().height ?? 0;
      const h = headerEl.offsetHeight || headerEl.clientHeight || rectHeight || 0;
      if (Number.isFinite(h) && h >= 0) {
        setMeasuredStickyHeight((prev) => (prev === h ? prev : h));
      }
    };
    measureHeader();

    if (typeof ResizeObserver === "undefined") {
      return;
    }
    const observer = new ResizeObserver((entries) => {
      const entry = entries[0];
      const nextH = entry?.contentRect?.height ?? headerEl.offsetHeight ?? headerEl.clientHeight ?? 0;
      if (Number.isFinite(nextH) && nextH >= 0) {
        setMeasuredStickyHeight((prev) => (prev === nextH ? prev : nextH));
      }
    });
    observer.observe(headerEl);
    return () => {
      observer.disconnect();
    };
  }, [stickyHeader, stickyHeaderHeight]);

  // Pre-paint restoration and sliding-window/section-offset scroll compensation.
  useLayoutEffect(() => {
    const el = scrollContainerRef.current;
    let appliedScrollTop: number | null = null;
    const liveContainerHeight = el && el.clientHeight > 0 ? el.clientHeight : viewportHeightRef.current;
    const liveEffectiveViewport = Math.max(0, liveContainerHeight - effectiveStickyHeight);
    const maxScrollTop = Math.max(0, layout.totalHeight - liveEffectiveViewport);

    if (restoreAnchor && restoreAnchor.token !== lastAppliedRestoreTokenRef.current) {
      const targetIndex = keyToIndex.get(restoreAnchor.key);
      if (targetIndex !== undefined) {
        const itemTop = layout.itemOffsets[targetIndex];
        if (itemTop !== undefined) {
          const targetScrollTop = Math.max(0, itemTop + (restoreAnchor.pixelOffset ?? 0));
          lastAppliedRestoreTokenRef.current = restoreAnchor.token;
          appliedScrollTop = Math.min(targetScrollTop, maxScrollTop);
        }
      }
    }

    if (appliedScrollTop === null) {
      const prev = prevWindowRef.current;
      if (prev && (prev.keys !== itemKeys || prev.itemOffsets !== layout.itemOffsets)) {
        const comp = computeWindowShiftCompensation({
          prevGeneration: prev.generation,
          nextGeneration: generation,
          prevKeys: prev.keys,
          nextKeys: itemKeys,
          prevItemOffsets: prev.itemOffsets,
          nextItemOffsets: layout.itemOffsets,
          anchorKey: prev.firstVisibleKey,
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

    const effectiveScroll = scrollTopRef.current;
    const effectiveRange =
      appliedScrollTop !== null
        ? computeVirtualRange({
            layout,
            scrollTop: effectiveScroll,
            viewportHeight: effectiveViewportHeightRef.current,
            overscan,
          })
        : range;
    const effectiveFirstVisibleKey =
      effectiveRange.firstVisibleItemIndex !== null
        ? (itemKeys[effectiveRange.firstVisibleItemIndex] ?? null)
        : null;
    const effectiveVisibleKeys =
      effectiveRange.visibleStartIndex >= 0 &&
      effectiveRange.visibleEndIndex > effectiveRange.visibleStartIndex
        ? itemKeys.slice(effectiveRange.visibleStartIndex, effectiveRange.visibleEndIndex)
        : [];

    prevWindowRef.current = {
      generation,
      firstKey,
      lastKey,
      keys: itemKeys,
      itemOffsets: layout.itemOffsets,
      firstVisibleKey: effectiveFirstVisibleKey,
      visibleKeys: effectiveVisibleKeys,
    };
  }, [
    effectiveViewportHeight,
    firstKey,
    generation,
    itemKeys,
    keyToIndex,
    lastKey,
    layout,
    overscan,
    range,
    restoreAnchor,
  ]);

  // Reset boundary pagination dedup tokens and suppress automatic re-trigger whenever the window changes.
  if (lastWindowBoundaryIdentityRef.current !== windowBoundaryIdentity) {
    lastWindowBoundaryIdentityRef.current = windowBoundaryIdentity;
    lastEndBoundaryRef.current = null;
    lastStartBoundaryRef.current = null;
    suppressAutoPaginationRef.current = true;
  }

  // Directional boundary pagination deduplicated by (generation, direction, firstKey, lastKey).
  const onReachEndRef = useRef(onReachEnd);
  onReachEndRef.current = onReachEnd;
  const onReachStartRef = useRef(onReachStart);
  onReachStartRef.current = onReachStart;

  const endThreshold = reachEndThresholdPx ?? sanitizeHeight(rowHeight, DEFAULT_ROW_HEIGHT) * 6;
  const startThreshold = reachStartThresholdPx ?? sanitizeHeight(rowHeight, DEFAULT_ROW_HEIGHT) * 6;

  useEffect(() => {
    if (loading || items.length === 0 || firstKey === null || lastKey === null) return;
    if (suppressAutoPaginationRef.current) return;

    const currentScroll = scrollTopRef.current;
    const currentViewport = effectiveViewportHeightRef.current;
    const distanceFromBottom = layout.totalHeight - (currentScroll + currentViewport);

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
    effectiveViewportHeight,
    endThreshold,
    firstKey,
    generation,
    hasNext,
    hasPrevious,
    items.length,
    lastKey,
    layout.totalHeight,
    loading,
    scrollTop,
    startThreshold,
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
    scrollTopRef.current = nextScrollTop;
    setScrollTop(nextScrollTop);
  }, []);

  const ensureIndexVisible = useCallback(
    (index: number) => {
      const top = layout.itemOffsets[index];
      const height = layout.itemHeights[index];
      if (top === undefined || height === undefined) return;
      const currentScroll = scrollTopRef.current;
      const currentViewport = effectiveViewportHeightRef.current;
      const maxScrollTop = Math.max(0, layout.totalHeight - currentViewport);
      let nextScroll: number | null = null;
      if (top < currentScroll) {
        nextScroll = Math.max(0, Math.min(top, maxScrollTop));
      } else if (top + height > currentScroll + currentViewport) {
        nextScroll = Math.max(0, Math.min(top + height - currentViewport, maxScrollTop));
      }
      if (nextScroll !== null && nextScroll !== currentScroll) {
        lastUserScrollDirRef.current = nextScroll > currentScroll ? "down" : "up";
        suppressAutoPaginationRef.current = false;
        let actualScroll = nextScroll;
        if (scrollContainerRef.current) {
          scrollContainerRef.current.scrollTop = nextScroll;
          actualScroll = Math.max(0, Math.min(scrollContainerRef.current.scrollTop, maxScrollTop));
        }
        scrollTopRef.current = actualScroll;
        setScrollTop(actualScroll);
      }
    },
    [layout.itemHeights, layout.itemOffsets, layout.totalHeight],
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

      if (event.key === "ArrowDown") {
        event.preventDefault();
        if (items.length > 0) {
          selectIndex(currentIndex < 0 ? 0 : currentIndex + 1);
        }
        return;
      }
      if (event.key === "ArrowUp") {
        event.preventDefault();
        if (items.length > 0) {
          selectIndex(currentIndex <= 0 ? 0 : currentIndex - 1);
        }
        return;
      }
      if (event.key === "PageDown") {
        event.preventDefault();
        if (items.length > 0) {
          const step = Math.max(
            1,
            Math.floor(effectiveViewportHeightRef.current / sanitizeHeight(rowHeight, DEFAULT_ROW_HEIGHT)),
          );
          selectIndex(currentIndex < 0 ? 0 : currentIndex + step);
        }
        return;
      }
      if (event.key === "PageUp") {
        event.preventDefault();
        if (items.length > 0) {
          const step = Math.max(
            1,
            Math.floor(effectiveViewportHeightRef.current / sanitizeHeight(rowHeight, DEFAULT_ROW_HEIGHT)),
          );
          selectIndex(currentIndex < 0 ? 0 : currentIndex - step);
        }
        return;
      }
      if (event.key === "Home") {
        event.preventDefault();
        if (items.length > 0) {
          selectIndex(0);
        }
        return;
      }
      if (event.key === "End") {
        event.preventDefault();
        if (items.length > 0) {
          selectIndex(items.length - 1);
        }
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
      onActivateKey,
      onKeyShortcut,
      onSelectKey,
      rowHeight,
      selectedKey,
    ],
  );

  const visibleEntries = layout.entries.slice(range.startEntryIndex, range.endEntryIndex);

  return (
    <div
      ref={scrollContainerRef}
      role="listbox"
      aria-label={ariaLabel}
      tabIndex={0}
      className={className ? `trove-vlist ${className}` : "trove-vlist"}
      data-testid="virtualized-list"
      data-total-items={items.length}
      data-rendered-entries={visibleEntries.length}
      onScroll={handleScroll}
      onKeyDown={handleKeyDown}
    >
      {stickyHeader && (
        <div
          ref={stickyHeaderRef}
          className="trove-vlist-sticky-header"
          data-testid="virtualized-list-sticky-header"
        >
          {stickyHeader}
        </div>
      )}
      <div
        className="trove-vlist-spacer"
        data-testid="virtualized-list-spacer"
        style={{ height: `${layout.totalHeight}px` }}
      >
        {visibleEntries.map((entry) => {
          if (entry.kind === "section") {
            const { section, sectionIndex } = entry;
            return (
              <div
                key={`section:${section.id}`}
                role="presentation"
                className="trove-vlist-section"
                data-section-id={section.id}
                data-section-level={section.level ?? 0}
                style={{
                  height: `${entry.height}px`,
                  transform: `translate3d(0, ${entry.top}px, 0)`,
                }}
              >
                {renderSectionHeader ? (
                  renderSectionHeader(section, sectionIndex)
                ) : (
                  <div className="trove-vlist-section-inner">
                    <span className="trove-vlist-section-title">
                      {section.title}
                      {section.continuedFromPrevious ? " (continued)" : ""}
                    </span>
                    <span className="trove-vlist-section-count">
                      {section.totalItems ?? section.count}
                    </span>
                  </div>
                )}
              </div>
            );
          }

          const item = items[entry.itemIndex];
          const key = itemKeys[entry.itemIndex];
          if (item === undefined || key === undefined) return null;
          const isSelected = selectedKey === key;

          return (
            <div
              key={key}
              role="option"
              aria-selected={isSelected}
              tabIndex={isSelected ? 0 : -1}
              data-row-id={key}
              data-item-index={entry.itemIndex}
              className="trove-vlist-item"
              style={{
                height: `${entry.height}px`,
                transform: `translate3d(0, ${entry.top}px, 0)`,
              }}
              onClick={() => onSelectKey?.(key, item, entry.itemIndex)}
              onDoubleClick={() => onActivateKey?.(key, item, entry.itemIndex)}
            >
              {renderItem(item, entry.itemIndex, { key, selected: isSelected })}
            </div>
          );
        })}
      </div>
    </div>
  );
}
