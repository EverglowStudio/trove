import { afterEach, describe, expect, it } from "bun:test";
import { useEffect } from "react";
import { renderToStaticMarkup } from "react-dom/server";
import {
  applySplitDragPreview,
  buildVirtualListLayout,
  computeGridMetrics,
  computeGridShiftCompensation,
  computeGridVirtualRange,
  computePaneDropZone,
  computeVirtualRange,
  computeWindowShiftCompensation,
  nextSidebarPinState,
  partitionSidebarTabs,
  resolveSplitBounds,
  SidebarNav,
  SplitPaneTree,
  VirtualizedGrid,
  VirtualizedList,
} from "../src/index.ts";
import type {
  ComputedLayout,
  FixedBottomEntry,
  PaneDropZone,
  PaneNode,
  SidebarPinState,
  VirtualListSection,
  VirtualViewportChange,
  WorkspaceTabSummary,
} from "../src/index.ts";
import { createMockDataTransfer, fireEvent, mountReact } from "./dom-harness.ts";
import type { MountedRender } from "./dom-harness.ts";

let activeMount: MountedRender | null = null;

afterEach(() => {
  activeMount?.cleanup();
  activeMount = null;
});

interface RowModel {
  readonly id: string;
  readonly label: string;
}

function makeRows(start: number, count: number): RowModel[] {
  return Array.from({ length: count }, (_, idx) => {
    const n = start + idx;
    return { id: `row-${n}`, label: `Row #${n}` };
  });
}

for (const layout of ["list", "grid"] as const) {
  it(`reports zero above a ${layout} row and restores the in-row offset`, () => {
    const rows = makeRows(0, 40);
    const updates: VirtualViewportChange[] = [];
    const props = {
      items: rows,
      getItemKey: (row: RowModel) => row.id,
      estimatedViewportHeight: 200,
      onViewportChange: (change: VirtualViewportChange) => updates.push(change),
    };
    const render = (anchor?: VirtualViewportChange) => {
      const restoreAnchor = anchor?.firstVisibleKey
        ? { key: anchor.firstVisibleKey, pixelOffset: anchor.pixelOffset, token: 1 }
        : null;
      return layout === "list" ? (
        <VirtualizedList
          {...props}
          restoreAnchor={restoreAnchor}
          rowHeight={40}
          sectionHeaderHeight={28}
          sections={[
            { id: "a", title: "A", startIndex: 0, count: 2 },
            { id: "b", title: "B", startIndex: 2, count: 38 },
          ]}
          renderItem={(row) => row.label}
        />
      ) : (
        <VirtualizedGrid
          {...props}
          restoreAnchor={restoreAnchor}
          tileWidth={180}
          fallbackWidth={824}
          padding={12}
          gap={12}
          renderTile={(row) => row.label}
        />
      );
    };

    activeMount = mountReact(render());
    const scroller = activeMount.container.querySelector(`[data-testid="virtualized-${layout}"]`)!;
    activeMount.flushAnimationFrames();
    expect(updates.at(-1)).toMatchObject({ firstVisibleKey: "row-0", pixelOffset: 0 });

    const rowTop = layout === "list"
      ? 28 + 2 * 40 + 28
      : 12 + computeGridMetrics({ containerWidth: 824, itemCount: rows.length, tileWidth: 180 }).rowPitch;
    const firstVisibleKey = layout === "list" ? "row-2" : "row-4";
    scroller.scrollTop = rowTop - 5; // Inside the second section header or the inter-row gap.
    fireEvent(scroller, "scroll");
    activeMount.flushAnimationFrames();
    expect(updates.at(-1)).toMatchObject({ firstVisibleKey, pixelOffset: 0 });

    scroller.scrollTop = rowTop + 6;
    fireEvent(scroller, "scroll");
    activeMount.flushAnimationFrames();
    const anchor = updates.at(-1);
    expect(anchor).toMatchObject({ firstVisibleKey, pixelOffset: 6 });
    scroller.scrollTop = 0;
    fireEvent(scroller, "scroll");
    activeMount.rerender(render(anchor));
    expect(scroller.scrollTop).toBe(rowTop + 6);
  });
}

describe("VirtualizedList", () => {
  it("computes exact O(log N) virtual ranges for flat and sectioned lists with variable heights", () => {
    // 10,000 flat fixed-height rows
    const flatRange = computeVirtualRange({
      itemCount: 10_000,
      rowHeight: 40,
      scrollTop: 1015,
      viewportHeight: 400,
      overscan: 6,
    });
    expect(flatRange.totalHeight).toBe(400_000);
    expect(flatRange.visibleStartIndex).toBe(25);
    expect(flatRange.visibleEndIndex).toBe(36);
    expect(flatRange.startIndex).toBe(19);
    expect(flatRange.endIndex).toBe(42);
    expect(flatRange.firstVisibleItemIndex).toBe(25);
    expect(flatRange.firstVisiblePixelOffset).toBe(15);

    // Interleaved nested sections + variable item heights
    const sections: VirtualListSection[] = [
      { id: "sec-day-1", title: "2026-12-20", startIndex: 0, count: 2, level: 0 },
      { id: "sec-sub-1", title: "Video", startIndex: 0, count: 2, level: 1 },
      { id: "sec-day-2", title: "2026-12-19", startIndex: 2, count: 2, level: 0 },
    ];
    const layout = buildVirtualListLayout({
      itemCount: 4,
      rowHeight: 40,
      getItemHeightAt: (i) => (i % 2 === 0 ? 40 : 60),
      sections,
      sectionHeaderHeight: 28,
    });
    // Entries: sec-day-1 [0..28], sec-sub-1 [28..56], item0 [56..96], item1 [96..156],
    //          sec-day-2 [156..184], item2 [184..224], item3 [224..284]
    expect(layout.totalHeight).toBe(284);
    expect(layout.itemOffsets).toEqual([56, 96, 184, 224]);

    const secRange = computeVirtualRange({
      layout,
      scrollTop: 100,
      viewportHeight: 100,
      overscan: 1,
    });
    expect(secRange.visibleStartIndex).toBe(1);
    expect(secRange.visibleEndIndex).toBe(3);
    expect(secRange.firstVisibleItemIndex).toBe(1);
    expect(secRange.firstVisiblePixelOffset).toBe(4);
  });

  it("computes deterministic sliding-window shift compensation and skips cross-generation shifts", () => {
    const prevKeys = Array.from({ length: 192 }, (_, i) => `row-${i}`);
    const nextKeys = Array.from({ length: 192 }, (_, i) => `row-${i + 64}`);
    const offsets = Array.from({ length: 192 }, (_, i) => i * 40);

    const comp = computeWindowShiftCompensation({
      prevGeneration: 1,
      nextGeneration: 1,
      prevKeys,
      nextKeys,
      prevItemOffsets: offsets,
      nextItemOffsets: offsets,
      anchorKey: "row-175",
      currentScrollTop: 7015,
    });
    expect(comp.adjusted).toBe(true);
    expect(comp.anchorKey).toBe("row-175");
    expect(comp.deltaPx).toBe(-2560);
    expect(comp.nextScrollTop).toBe(4455);

    const crossGen = computeWindowShiftCompensation({
      prevGeneration: 1,
      nextGeneration: 2,
      prevKeys,
      nextKeys,
      prevItemOffsets: offsets,
      nextItemOffsets: offsets,
      anchorKey: "row-175",
      currentScrollTop: 7015,
    });
    expect(crossGen.adjusted).toBe(false);
    expect(crossGen.nextScrollTop).toBe(7015);
  });

  it("renders only visible + overscan rows and compensates scrollTop atomically across page-4+ eviction", () => {
    const page1to3 = makeRows(0, 192);
    const page2to4 = makeRows(64, 192);
    const page3to5 = makeRows(128, 192);

    const endCalls: number[] = [];
    const startCalls: number[] = [];

    const renderList = (
      items: readonly RowModel[],
      hasPrevious: boolean,
      hasNext: boolean,
    ) => (
      <VirtualizedList
        items={items}
        getItemKey={(row) => row.id}
        rowHeight={40}
        overscan={4}
        estimatedViewportHeight={400}
        generation={1}
        hasPrevious={hasPrevious}
        hasNext={hasNext}
        reachEndThresholdPx={200}
        reachStartThresholdPx={200}
        onReachEnd={() => endCalls.push(endCalls.length + 1)}
        onReachStart={() => startCalls.push(startCalls.length + 1)}
        renderItem={(row) => <span>{row.label}</span>}
      />
    );

    activeMount = mountReact(renderList(page1to3, false, true));
    const scroller = activeMount.container.querySelector('[data-testid="virtualized-list"]')!;
    expect(
      activeMount.container.querySelector('[data-testid="virtualized-list-spacer"]')?.style.height,
    ).toBe("7680px");
    // Only 10 visible + 4 overscan = 14 rendered items instead of 192!
    expect(scroller.querySelectorAll('[role="option"]').length).toBeLessThan(24);

    // Scroll to bottom of page 3 (row-175 at 15px into viewport -> 7015; distanceToEnd = 7680 - 7415 = 265, then 7150 -> distance 130 <= 200)
    scroller.scrollTop = 7150;
    fireEvent(scroller, "scroll");
    expect(endCalls).toHaveLength(1);

    // Repeated scroll jiggles inside same (generation, firstKey, lastKey) window are deduplicated
    scroller.scrollTop = 7160;
    fireEvent(scroller, "scroll");
    scroller.scrollTop = 7175;
    fireEvent(scroller, "scroll");
    expect(endCalls).toHaveLength(1);

    // Page 4 arrives and page 1 (64 rows = 2560px) is evicted! items.length is STILL 192!
    activeMount.rerender(renderList(page2to4, true, true));
    // scrollTop MUST compensate atomically by -2560px: 7175 - 2560 = 4615!
    expect(scroller.scrollTop).toBe(4615);
    // Anchored item row-179 (index 115 in page2to4 -> top 4600) remains rendered with zero jump!
    expect(scroller.querySelector('[data-row-id="row-179"]')).not.toBeNull();
    // Must NOT spuriously fire onReachEnd or onReachStart after compensation
    expect(endCalls).toHaveLength(1);
    expect(startCalls).toHaveLength(0);

    // Scroll down to bottom of page 4 -> fires onReachEnd AGAIN even though items.length === 192!
    scroller.scrollTop = 7200;
    fireEvent(scroller, "scroll");
    expect(endCalls).toHaveLength(2);

    // Page 5 arrives, page 2 evicted -> scrollTop compensates to 7200 - 2560 = 4640!
    activeMount.rerender(renderList(page3to5, true, true));
    expect(scroller.scrollTop).toBe(4640);

    // Scroll up near top of page 3 -> fires onReachStart once for this window
    scroller.scrollTop = 120;
    fireEvent(scroller, "scroll");
    expect(startCalls).toHaveLength(1);
    scroller.scrollTop = 80;
    fireEvent(scroller, "scroll");
    expect(startCalls).toHaveLength(1);

    // Page 2 reloads and page 5 evicted -> scrollTop shifts forward by +2560px (80 + 2560 = 2640)!
    activeMount.rerender(renderList(page2to4, true, true));
    expect(scroller.scrollTop).toBe(2640);
  });

  it("coalesces onViewportChange per animation frame, restores anchors declaratively, and supports keyboard nav", () => {
    const items = makeRows(0, 200);
    const viewportUpdates: VirtualViewportChange[] = [];
    const selected: string[] = [];
    const activated: string[] = [];

    const renderControlled = (
      selectedKey: string | null,
      restoreAnchor?: { readonly key: string; readonly pixelOffset?: number; readonly token: string },
    ) => (
      <VirtualizedList
        items={items}
        getItemKey={(row) => row.id}
        rowHeight={40}
        estimatedViewportHeight={400}
        onViewportChange={(change) => viewportUpdates.push(change)}
        selectedKey={selectedKey}
        onSelectKey={(key) => selected.push(key)}
        onActivateKey={(key) => activated.push(key)}
        {...(restoreAnchor ? { restoreAnchor } : {})}
        renderItem={(row) => (
          <div>
            <span>{row.label}</span>
            <input type="text" data-testid={`input-${row.id}`} />
          </div>
        )}
      />
    );

    activeMount = mountReact(renderControlled("row-0"));
    const scroller = activeMount.container.querySelector('[data-testid="virtualized-list"]')!;

    // Burst of rapid scrolls inside one frame coalesces into a single rAF emission
    scroller.scrollTop = 120;
    fireEvent(scroller, "scroll");
    scroller.scrollTop = 240;
    fireEvent(scroller, "scroll");
    scroller.scrollTop = 415;
    fireEvent(scroller, "scroll");
    expect(viewportUpdates).toHaveLength(0);

    activeMount.flushAnimationFrames();
    expect(viewportUpdates).toHaveLength(1);
    expect(viewportUpdates[0]?.firstVisibleKey).toBe("row-10");
    expect(viewportUpdates[0]?.pixelOffset).toBe(15);
    expect(viewportUpdates[0]?.visibleKeys[0]).toBe("row-10");

    // Declarative anchor restoration snaps accurately
    activeMount.rerender(
      renderControlled("row-0", { key: "row-120", pixelOffset: 12, token: "restore-1" }),
    );
    expect(scroller.scrollTop).toBe(4812);

    // Keyboard navigation works and skips editable targets
    fireEvent(scroller, "keydown", { key: "ArrowDown" });
    fireEvent(scroller, "keydown", { key: "End" });
    fireEvent(scroller, "keydown", { key: "Home" });
    fireEvent(scroller, "keydown", { key: "Enter" });
    expect(selected).toEqual(["row-1", "row-199", "row-0"]);
    expect(activated).toEqual(["row-0"]);

    // Editable input inside a row MUST NOT trigger list keyboard navigation
    const input = scroller.querySelector('[data-testid="input-row-0"]')!;
    fireEvent(input, "keydown", { key: "ArrowDown" });
    fireEvent(input, "keydown", { key: "Enter" });
    expect(selected).toEqual(["row-1", "row-199", "row-0"]);
    expect(activated).toEqual(["row-0"]);
  });

  it("compensates evicted section headers + rows and applies deferred restoreAnchor once relocated rows arrive", () => {
    const page1to3 = makeRows(0, 192);
    const page2to4 = makeRows(64, 192);
    const sections1: VirtualListSection[] = [
      { id: "day-1", title: "Day 1", startIndex: 0, count: 32 },
      { id: "day-2", title: "Day 2", startIndex: 32, count: 32 },
      { id: "day-3", title: "Day 3", startIndex: 64, count: 128 },
    ];
    const sections2: VirtualListSection[] = [
      { id: "day-3", title: "Day 3", startIndex: 0, count: 128, continuedFromPrevious: true },
      { id: "day-4", title: "Day 4", startIndex: 128, count: 64 },
    ];

    const renderSectioned = (
      items: readonly RowModel[],
      sections: readonly VirtualListSection[],
      restoreAnchor?: { readonly key: string; readonly pixelOffset?: number; readonly token: string },
    ) => (
      <VirtualizedList
        items={items}
        getItemKey={(row) => row.id}
        rowHeight={40}
        sections={sections}
        sectionHeaderHeight={28}
        estimatedViewportHeight={400}
        generation={1}
        {...(restoreAnchor ? { restoreAnchor } : {})}
        renderItem={(row) => <span>{row.label}</span>}
      />
    );

    activeMount = mountReact(renderSectioned(page1to3, sections1));
    const scroller = activeMount.container.querySelector('[data-testid="virtualized-list"]')!;
    // In page1to3, row-100 sits after 3 section headers (3 * 28 = 84) + 100 * 40 = 4084
    scroller.scrollTop = 4094; // 10px into row-100
    fireEvent(scroller, "scroll");

    // Evict page 1 (64 rows = 2560px) AND 2 section headers (2 * 28 = 56px) -> total delta = -2616px!
    activeMount.rerender(renderSectioned(page2to4, sections2));
    expect(scroller.scrollTop).toBe(4094 - 2616);

    // Deferred restoreAnchor: key "row-260" not yet in page2to4 -> waits until page3to5 arrives
    const anchor = { key: "row-260", pixelOffset: 8, token: "relocate-260" } as const;
    activeMount.rerender(renderSectioned(page2to4, sections2, anchor));
    expect(scroller.scrollTop).toBe(4094 - 2616);

    // Relocated window containing row-260 at index 132 (132 * 40 + 28 = 5308) arrives -> snaps immediately!
    const page3to5 = makeRows(128, 192);
    const sections3: VirtualListSection[] = [
      { id: "day-5", title: "Day 5", startIndex: 0, count: 192 },
    ];
    activeMount.rerender(renderSectioned(page3to5, sections3, anchor));
    expect(scroller.scrollTop).toBe(28 + 132 * 40 + 8);
  });

  it("clamps and reads back actual scrollTop on short-list anchor restore (P1-02)", () => {
    const shortItems = makeRows(0, 10); // 10 * 40 = 400px in 400px viewport -> maxScrollTop = 0
    const viewportUpdates: VirtualViewportChange[] = [];

    activeMount = mountReact(
      <VirtualizedList
        items={shortItems}
        getItemKey={(row) => row.id}
        rowHeight={40}
        overscan={0}
        estimatedViewportHeight={400}
        onViewportChange={(change) => viewportUpdates.push(change)}
        restoreAnchor={{ key: "row-9", pixelOffset: 0, token: "restore-row-9" }}
        renderItem={(row) => <span>{row.label}</span>}
      />,
    );

    const scroller = activeMount.container.querySelector('[data-testid="virtualized-list"]')!;
    expect(scroller.scrollTop).toBe(0);
    // All 10 rows (0..9) must remain rendered — never clipped to rows 3..9!
    const renderedIds = scroller
      .querySelectorAll('[role="option"]')
      .map((el) => el.getAttribute("data-row-id"));
    expect(renderedIds).toEqual(shortItems.map((r) => r.id));

    activeMount.flushAnimationFrames();
    expect(viewportUpdates).toHaveLength(1);
    expect(viewportUpdates[0]?.firstVisibleKey).toBe("row-0");
    expect(viewportUpdates[0]?.visibleKeys).toEqual(shortItems.map((r) => r.id));
  });

  it("compensates scrollTop when a section header is inserted above the viewport with unchanged firstKey (P1-04)", () => {
    const items = makeRows(0, 100);
    const renderList = (sections?: readonly VirtualListSection[]) => (
      <VirtualizedList
        items={items}
        getItemKey={(row) => row.id}
        rowHeight={40}
        sectionHeaderHeight={28}
        estimatedViewportHeight={400}
        generation={1}
        {...(sections ? { sections } : {})}
        renderItem={(row) => <span>{row.label}</span>}
      />
    );

    activeMount = mountReact(renderList());
    const scroller = activeMount.container.querySelector('[data-testid="virtualized-list"]')!;
    // Scroll to 410px (row-10 top=400, pinned at +10px into viewport)
    scroller.scrollTop = 410;
    fireEvent(scroller, "scroll");

    // Insert a 28px top section header with same generation and unchanged firstKey ("row-0")
    activeMount.rerender(
      renderList([{ id: "top-header", title: "Today", startIndex: 0, count: 100 }]),
    );
    expect(scroller.scrollTop).toBe(438);
    expect(scroller.querySelector('[data-row-id="row-10"]')).not.toBeNull();
  });

  it("subtracts stickyHeader height from effective viewport height for visibility and keyboard scroll (P1-05)", () => {
    const items = makeRows(0, 30);
    const viewportUpdates: VirtualViewportChange[] = [];
    const selected: string[] = [];

    const renderWithSticky = (selectedKey: string) => (
      <VirtualizedList
        items={items}
        getItemKey={(row) => row.id}
        rowHeight={40}
        overscan={2}
        estimatedViewportHeight={400}
        stickyHeader={<div style={{ height: "40px" }}>Header</div>}
        stickyHeaderHeight={40}
        onViewportChange={(change) => viewportUpdates.push(change)}
        selectedKey={selectedKey}
        onSelectKey={(key) => selected.push(key)}
        renderItem={(row) => <span>{row.label}</span>}
      />
    );

    activeMount = mountReact(renderWithSticky("row-8"));
    const scroller = activeMount.container.querySelector('[data-testid="virtualized-list"]')!;
    activeMount.flushAnimationFrames();

    // 400px container - 40px sticky header = 360px effective viewport -> 9 visible rows (row-0..row-8)!
    expect(viewportUpdates).toHaveLength(1);
    expect(viewportUpdates[0]?.visibleKeys).toHaveLength(9);
    expect(viewportUpdates[0]?.visibleKeys[0]).toBe("row-0");
    expect(viewportUpdates[0]?.visibleKeys[8]).toBe("row-8");

    // ArrowDown from row-8 -> row-9 MUST scroll scrollTop to 40 so row-9 is completely visible!
    fireEvent(scroller, "keydown", { key: "ArrowDown" });
    expect(selected).toEqual(["row-9"]);
    expect(scroller.scrollTop).toBe(40);
  });

  it("measures stickyHeader via ResizeObserver without stickyHeaderHeight override and blocks post-shift ping-pong (P1-01 & P1-05)", () => {
    const page1to3 = makeRows(0, 192);
    const page2to4 = makeRows(64, 192);
    const endCalls: number[] = [];
    const startCalls: number[] = [];

    const renderList = (items: readonly RowModel[], hasPrevious: boolean) => (
      <VirtualizedList
        items={items}
        getItemKey={(row) => row.id}
        rowHeight={40}
        estimatedViewportHeight={400}
        stickyHeader={<div>Measured Sticky</div>}
        generation={1}
        hasPrevious={hasPrevious}
        hasNext
        reachEndThresholdPx={200}
        reachStartThresholdPx={5000}
        onReachEnd={() => endCalls.push(endCalls.length + 1)}
        onReachStart={() => startCalls.push(startCalls.length + 1)}
        renderItem={(row) => <span>{row.label}</span>}
      />
    );

    activeMount = mountReact(renderList(page1to3, false));
    const scroller = activeMount.container.querySelector('[data-testid="virtualized-list"]')!;
    const header = activeMount.container.querySelector(
      '[data-testid="virtualized-list-sticky-header"]',
    )!;
    activeMount.triggerResize(header, 400, 40);

    // Scroll to bottom -> fires onReachEnd once
    scroller.scrollTop = 7680 - 360;
    fireEvent(scroller, "scroll");
    expect(endCalls).toHaveLength(1);

    // Page 4 arrives and compensates scrollTop into startThreshold (5000): MUST NOT ping-pong onReachStart!
    activeMount.rerender(renderList(page2to4, true));
    expect(scroller.scrollTop).toBe(7680 - 360 - 64 * 40);
    expect(startCalls).toHaveLength(0);
  });
});

describe("VirtualizedGrid", () => {
  it("computes deterministic responsive columns, fixed aspect-ratio tile heights, and shift/zoom compensation", () => {
    const metrics4 = computeGridMetrics({
      containerWidth: 824,
      itemCount: 192,
      tileWidth: 180,
      minTileWidth: 120,
      gap: 12,
      padding: 12,
      aspectRatio: 1,
      footerHeight: 44,
    });
    // innerWidth = 800, (800 + 12) / (180 + 12) = 4.229 -> 4 columns, actualTileWidth = (800 - 36)/4 = 191
    expect(metrics4.columnCount).toBe(4);
    expect(metrics4.tileWidth).toBe(191);
    expect(metrics4.tileHeight).toBe(235); // 191 + 44
    expect(metrics4.rowCount).toBe(48);

    const range = computeGridVirtualRange({
      metrics: metrics4,
      itemCount: 192,
      scrollTop: 510,
      viewportHeight: 600,
      overscanRows: 2,
    });
    // Row 0: [12..247), Row 1: [259..494), gap [494..506), Row 2: [506..741)
    expect(range.visibleStartRow).toBe(2);
    expect(range.firstVisibleIndex).toBe(8);
    expect(range.firstVisiblePixelOffset).toBe(4);
    expect(range.startRow).toBe(0);

    // Zooming to 2 columns preserves anchor item #40 position
    const metrics2 = computeGridMetrics({
      containerWidth: 824,
      itemCount: 192,
      tileWidth: 340,
      minTileWidth: 120,
      gap: 12,
      padding: 12,
      aspectRatio: 1,
      footerHeight: 44,
    });
    expect(metrics2.columnCount).toBe(2);
    const keys = Array.from({ length: 192 }, (_, i) => `row-${i}`);
    const row10Top = metrics4.padding + 10 * metrics4.rowPitch;
    const zoomComp = computeGridShiftCompensation({
      prevGeneration: 1,
      nextGeneration: 1,
      prevKeys: keys,
      nextKeys: keys,
      prevMetrics: metrics4,
      nextMetrics: metrics2,
      anchorKey: "row-40",
      currentScrollTop: row10Top,
    });
    expect(zoomComp.adjusted).toBe(true);
    expect(zoomComp.reason).toBe("layout_change");
    expect(zoomComp.nextScrollTop).toBe(metrics2.padding + 20 * metrics2.rowPitch);
  });

  it("preserves visible object position across tileWidth zoom, sliding-window eviction, and 2D keyboard navigation", () => {
    const page1to3 = makeRows(0, 192);
    const page2to4 = makeRows(64, 192);
    const selected: string[] = [];
    const endCalls: number[] = [];

    const renderGrid = (
      items: readonly RowModel[],
      tileWidth: number,
      selectedKey: string | null,
    ) => (
      <VirtualizedGrid
        items={items}
        getItemKey={(row) => row.id}
        tileWidth={tileWidth}
        minTileWidth={120}
        gap={12}
        padding={12}
        aspectRatio={1}
        footerHeight={44}
        overscanRows={2}
        fallbackWidth={824}
        estimatedViewportHeight={600}
        generation={1}
        hasNext
        onReachEnd={() => endCalls.push(endCalls.length + 1)}
        selectedKey={selectedKey}
        onSelectKey={(key) => selected.push(key)}
        renderTile={(row, _idx, meta) => (
          <div data-tile-dims={`${Math.round(meta.width)}x${Math.round(meta.height)}`}>
            {row.label}
          </div>
        )}
      />
    );

    activeMount = mountReact(renderGrid(page1to3, 180, "row-0"));
    const grid = activeMount.container.querySelector('[data-testid="virtualized-grid"]')!;
    expect(grid.getAttribute("data-columns")).toBe("4");
    expect(grid.querySelectorAll('[role="option"]').length).toBeLessThan(40);

    // 2D keyboard nav: ArrowRight -> row-1, ArrowDown (+4 cols) -> row-4 from row-0
    fireEvent(grid, "keydown", { key: "ArrowRight" });
    fireEvent(grid, "keydown", { key: "ArrowDown" });
    expect(selected).toEqual(["row-1", "row-4"]);

    // Scroll to row 10 (row-40 at top: 12 + 10 * 247 = 2482)
    grid.scrollTop = 2482;
    fireEvent(grid, "scroll");

    // Zoom tileWidth from 180 -> 340 (4 cols -> 2 cols)
    activeMount.rerender(renderGrid(page1to3, 340, "row-40"));
    expect(grid.getAttribute("data-columns")).toBe("2");
    const metrics2 = computeGridMetrics({
      containerWidth: 824,
      itemCount: 192,
      tileWidth: 340,
      minTileWidth: 120,
      gap: 12,
      padding: 12,
      aspectRatio: 1,
      footerHeight: 44,
    });
    expect(grid.scrollTop).toBe(metrics2.padding + 20 * metrics2.rowPitch);
    expect(grid.querySelector('[data-row-id="row-40"]')).not.toBeNull();

    // Sliding-window eviction (64 items = 32 rows evicted in 2-col layout)
    const scrollBeforeEvict = metrics2.padding + 80 * metrics2.rowPitch;
    grid.scrollTop = scrollBeforeEvict;
    fireEvent(grid, "scroll");
    activeMount.rerender(renderGrid(page2to4, 340, "row-160"));
    expect(grid.scrollTop).toBe(scrollBeforeEvict - 32 * metrics2.rowPitch);
    expect(grid.querySelector('[data-row-id="row-160"]')).not.toBeNull();
  });

  it("handles ResizeObserver reflow, page 4->5->6 boundary pagination, rAF viewport reporting, and anchor restore", () => {
    const page1to3 = makeRows(0, 192);
    const page2to4 = makeRows(64, 192);
    const page3to5 = makeRows(128, 192);
    const endCalls: number[] = [];
    const startCalls: number[] = [];
    const viewportUpdates: VirtualViewportChange[] = [];

    const renderGrid = (
      items: readonly RowModel[],
      hasPrevious: boolean,
      restoreAnchor?: { readonly key: string; readonly pixelOffset?: number; readonly token: string },
    ) => (
      <VirtualizedGrid
        items={items}
        getItemKey={(row) => row.id}
        tileWidth={180}
        minTileWidth={120}
        gap={12}
        padding={12}
        aspectRatio={1}
        footerHeight={44}
        fallbackWidth={824}
        estimatedViewportHeight={600}
        generation={1}
        hasPrevious={hasPrevious}
        hasNext
        onReachEnd={() => endCalls.push(endCalls.length + 1)}
        onReachStart={() => startCalls.push(startCalls.length + 1)}
        onViewportChange={(change) => viewportUpdates.push(change)}
        {...(restoreAnchor ? { restoreAnchor } : {})}
        renderTile={(row) => <div>{row.label}</div>}
      />
    );

    activeMount = mountReact(renderGrid(page1to3, false));
    const grid = activeMount.container.querySelector('[data-testid="virtualized-grid"]')!;
    expect(grid.getAttribute("data-columns")).toBe("4");

    // Scroll to row 10 (row-40) then trigger ResizeObserver narrowing to 424px (2 columns)
    const m4 = computeGridMetrics({ containerWidth: 824, itemCount: 192, tileWidth: 180 });
    grid.scrollTop = m4.padding + 10 * m4.rowPitch;
    fireEvent(grid, "scroll");
    activeMount.triggerResize(grid, 424, 600);
    expect(grid.getAttribute("data-columns")).toBe("2");
    const m2 = computeGridMetrics({ containerWidth: 424, itemCount: 192, tileWidth: 180 });
    expect(grid.scrollTop).toBe(m2.padding + 20 * m2.rowPitch);

    // Flush coalesced viewport change
    activeMount.flushAnimationFrames();
    expect(viewportUpdates.length).toBeGreaterThanOrEqual(1);
    expect(viewportUpdates[viewportUpdates.length - 1]?.firstVisibleKey).toBe("row-40");

    // Paginate cleanly across steady 192-item windows (page 4 -> 5 -> 6)
    grid.scrollTop = m2.totalHeight - 600;
    fireEvent(grid, "scroll");
    expect(endCalls).toHaveLength(1);
    activeMount.rerender(renderGrid(page2to4, true));
    grid.scrollTop = m2.totalHeight - 600;
    fireEvent(grid, "scroll");
    expect(endCalls).toHaveLength(2);
    activeMount.rerender(renderGrid(page3to5, true));
    grid.scrollTop = 10;
    fireEvent(grid, "scroll");
    expect(startCalls).toHaveLength(1);

    // Declarative restoreAnchor snaps directly to row-140 (index 12 in page3to5 -> row 6)
    activeMount.rerender(
      renderGrid(page3to5, true, { key: "row-140", pixelOffset: 10, token: "grid-restore-1" }),
    );
    expect(grid.scrollTop).toBe(m2.padding + 6 * m2.rowPitch + 10);
  });

  it("prevents bidirectional pagination ping-pong loop after forward window compensation on wide viewports (P1-01)", () => {
    const page1to3 = makeRows(0, 192);
    const page2to4 = makeRows(64, 192);
    const endCalls: number[] = [];
    const startCalls: number[] = [];

    const renderWideGrid = (items: readonly RowModel[], hasPrevious: boolean) => (
      <VirtualizedGrid
        items={items}
        getItemKey={(row) => row.id}
        tileWidth={120}
        minTileWidth={120}
        gap={12}
        padding={12}
        aspectRatio={1}
        footerHeight={44}
        fallbackWidth={2124}
        estimatedViewportHeight={1300}
        generation={1}
        hasPrevious={hasPrevious}
        hasNext
        onReachEnd={() => endCalls.push(endCalls.length + 1)}
        onReachStart={() => startCalls.push(startCalls.length + 1)}
        renderTile={(row) => <div>{row.label}</div>}
      />
    );

    activeMount = mountReact(renderWideGrid(page1to3, false));
    const grid = activeMount.container.querySelector('[data-testid="virtualized-grid"]')!;
    const metrics = computeGridMetrics({
      containerWidth: 2124,
      itemCount: 192,
      tileWidth: 120,
      minTileWidth: 120,
      gap: 12,
      padding: 12,
      aspectRatio: 1,
      footerHeight: 44,
    });
    const maxScroll = Math.max(0, metrics.totalHeight - 1300);

    // User scrolls to bottom -> triggers onReachEnd ONCE
    grid.scrollTop = maxScroll;
    fireEvent(grid, "scroll");
    expect(endCalls).toHaveLength(1);
    expect(startCalls).toHaveLength(0);

    // Forward shift (pages 1-3 -> pages 2-4): compensated scrollTop lands well inside startThreshold!
    activeMount.rerender(renderWideGrid(page2to4, true));
    expect(grid.scrollTop).toBeLessThanOrEqual(metrics.rowPitch * 2);
    // Programmatic compensation MUST NOT trigger onReachStart ping-pong!
    expect(startCalls).toHaveLength(0);
    expect(endCalls).toHaveLength(1);

    // Scrolling DOWN slightly (even while still <= startThreshold) MUST NOT fire onReachStart
    grid.scrollTop = grid.scrollTop + 20;
    fireEvent(grid, "scroll");
    expect(startCalls).toHaveLength(0);

    // Only an explicit UPWARD user scroll triggers onReachStart
    grid.scrollTop = Math.max(0, grid.scrollTop - 40);
    fireEvent(grid, "scroll");
    expect(startCalls).toHaveLength(1);
  });

  it("preserves original user-scrolled anchor across consecutive 4 -> 3 -> 4 column resizes with zero drift (P1-03)", () => {
    const items = makeRows(0, 192);

    const renderGrid = (tileWidth: number) => (
      <VirtualizedGrid
        items={items}
        getItemKey={(row) => row.id}
        tileWidth={tileWidth}
        minTileWidth={120}
        gap={12}
        padding={12}
        aspectRatio={1}
        footerHeight={44}
        overscanRows={0}
        fallbackWidth={824}
        estimatedViewportHeight={240}
        generation={1}
        renderTile={(row) => <div>{row.label}</div>}
      />
    );

    activeMount = mountReact(renderGrid(180));
    const grid = activeMount.container.querySelector('[data-testid="virtualized-grid"]')!;
    expect(grid.getAttribute("data-columns")).toBe("4");

    const m4 = computeGridMetrics({
      containerWidth: 824,
      itemCount: 192,
      tileWidth: 180,
      minTileWidth: 120,
    });
    // User scrolls to row 10: [row-40, row-41, row-42, row-43]
    grid.scrollTop = m4.padding + 10 * m4.rowPitch;
    fireEvent(grid, "scroll");
    expect(grid.querySelector('[data-row-id="row-40"]')).not.toBeNull();

    // Zoom 4 -> 3 columns (tileWidth=240): row-40 lands in row 13 [39, 40, 41]
    activeMount.rerender(renderGrid(240));
    expect(grid.getAttribute("data-columns")).toBe("3");
    expect(grid.querySelector('[data-row-id="row-40"]')).not.toBeNull();

    // Zoom back 3 -> 4 columns (tileWidth=180): MUST return straight to row 10, keeping row-40 visible!
    activeMount.rerender(renderGrid(180));
    expect(grid.getAttribute("data-columns")).toBe("4");
    expect(grid.scrollTop).toBe(m4.padding + 10 * m4.rowPitch);
    expect(grid.querySelector('[data-row-id="row-40"]')).not.toBeNull();
  });

  it("clamps and reads back actual scrollTop on short-grid anchor restore (P1-02)", () => {
    const shortItems = makeRows(0, 4); // 1 row in 4-col grid -> totalHeight < viewportHeight (600)
    const viewportUpdates: VirtualViewportChange[] = [];

    activeMount = mountReact(
      <VirtualizedGrid
        items={shortItems}
        getItemKey={(row) => row.id}
        tileWidth={180}
        minTileWidth={120}
        overscanRows={0}
        fallbackWidth={824}
        estimatedViewportHeight={600}
        onViewportChange={(change) => viewportUpdates.push(change)}
        restoreAnchor={{ key: "row-3", pixelOffset: 0, token: "restore-short-grid" }}
        renderTile={(row) => <div>{row.label}</div>}
      />,
    );

    const grid = activeMount.container.querySelector('[data-testid="virtualized-grid"]')!;
    expect(grid.scrollTop).toBe(0);
    expect(grid.querySelectorAll('[role="option"]')).toHaveLength(4);
    activeMount.flushAnimationFrames();
    expect(viewportUpdates[0]?.firstVisibleKey).toBe("row-0");
    expect(viewportUpdates[0]?.visibleKeys).toEqual(["row-0", "row-1", "row-2", "row-3"]);
  });
});

describe("SplitPaneTree", () => {
  const twoPaneRoot: PaneNode = {
    node: "split",
    id: "split-1",
    axis: "horizontal",
    ratio: 0.35,
    first: { node: "leaf", pane_id: "pane-1" },
    second: { node: "leaf", pane_id: "pane-2" },
  };

  function makeSplitLayout(firstWidth: number, sidebarOffset = 0): ComputedLayout {
    const netWidth = 1000;
    const secondWidth = netWidth - firstWidth;
    return {
      content_bounds: { x: sidebarOffset, y: 0, width: netWidth, height: 600 },
      panes: {
        "pane-1": {
          pane_id: "pane-1",
          frame: { x: sidebarOffset, y: 0, width: firstWidth, height: 600 },
          content_frame: { x: sidebarOffset, y: 36, width: firstWidth, height: 564 },
          degradation: {
            collapsed_search_and_secondary_tools: false,
            collapsed_secondary_list_columns: false,
            collapsed_distant_ancestor_columns: false,
            stacked_hidden: false,
          },
        },
        "pane-2": {
          pane_id: "pane-2",
          frame: { x: sidebarOffset + firstWidth, y: 0, width: secondWidth, height: 600 },
          content_frame: { x: sidebarOffset + firstWidth, y: 0, width: secondWidth, height: 600 },
          degradation: {
            collapsed_search_and_secondary_tools: false,
            collapsed_secondary_list_columns: false,
            collapsed_distant_ancestor_columns: false,
            stacked_hidden: false,
          },
        },
      },
      dividers: [
        {
          split_id: "split-1",
          axis: "horizontal",
          frame: { x: sidebarOffset + firstWidth, y: 0, width: 0, height: 600 },
        },
      ],
      degradation: {
        any_search_collapsed: false,
        any_list_columns_collapsed: false,
        any_ancestor_columns_collapsed: false,
        stacked_subtrees: [],
      },
    };
  }

  it("preserves exact pane React identity across divider drag, maximize/restore, and stacked switches", () => {
    const mounts: Record<string, number> = { "pane-1": 0, "pane-2": 0 };
    const unmounts: Record<string, number> = { "pane-1": 0, "pane-2": 0 };

    function StatefulMediaProbe({ paneId }: { readonly paneId: string }) {
      useEffect(() => {
        mounts[paneId] = (mounts[paneId] ?? 0) + 1;
        return () => {
          unmounts[paneId] = (unmounts[paneId] ?? 0) + 1;
        };
      }, [paneId]);
      return <div data-probe-pane={paneId}>{paneId}</div>;
    }

    const committedRatios: Array<[string, number]> = [];
    const maximizedCalls: string[] = [];
    const stackedCalls: Array<[string, string]> = [];

    const renderTree = (layout: ComputedLayout, maximizedPaneId: string | null) => (
      <SplitPaneTree
        layout={layout}
        root={twoPaneRoot}
        focusedPaneId="pane-1"
        maximizedPaneId={maximizedPaneId}
        getPaneTitle={(id) => (id === "pane-1" ? "Library View" : "Media Stage")}
        onCommitRatio={(splitId, ratio) => committedRatios.push([splitId, ratio])}
        onToggleMaximize={(paneId) => maximizedCalls.push(paneId)}
        onSelectStackedPane={(splitId, paneId) => stackedCalls.push([splitId, paneId])}
        renderPane={(pane) => <StatefulMediaProbe paneId={pane.pane_id} />}
      />
    );

    // Includes mac_default sidebar offset (220px) to verify relative normalization!
    const initialLayout = makeSplitLayout(350, 220);
    activeMount = mountReact(renderTree(initialLayout, null));

    const pane1 = activeMount.container.querySelector('[data-pane-id="pane-1"]')!;
    const pane2 = activeMount.container.querySelector('[data-pane-id="pane-2"]')!;
    expect(pane1.style.left).toBe("0px");
    expect(pane1.style.width).toBe("350px");
    expect(pane2.style.left).toBe("350px");
    expect(pane2.style.width).toBe("650px");

    // Pointer drag emits ZERO IPC commits during pointermove, updates RAF preview smoothly,
    // and commits ONCE on pointerup!
    const divider = activeMount.container.querySelector('[data-testid="split-tree-divider"]')!;
    expect(divider.getAttribute("role")).toBe("separator");
    expect(divider.getAttribute("aria-orientation")).toBe("vertical");

    fireEvent(divider, "pointerdown", { clientX: 350, pointerId: 1 });
    for (let step = 1; step <= 10; step += 1) {
      fireEvent(divider, "pointermove", { clientX: 350 + step * 15, pointerId: 1 });
    }
    expect(committedRatios).toHaveLength(0);
    activeMount.flushAnimationFrames();
    // Live preview width updated to 350 + 150 = 500px!
    expect(pane1.style.width).toBe("500px");
    expect(pane2.style.width).toBe("500px");

    fireEvent(divider, "pointerup", { clientX: 500, pointerId: 1 });
    expect(committedRatios).toEqual([["split-1", 0.5]]);

    // Keyboard arrow commits step immediately
    fireEvent(divider, "keydown", { key: "ArrowRight" });
    expect(committedRatios).toEqual([
      ["split-1", 0.5],
      ["split-1", 0.4],
    ]);

    // Maximize toggle button
    const maxBtn = activeMount.container.querySelector(
      '[data-testid="pane-maximize-toggle"][data-pane-id="pane-2"]',
    )!;
    fireEvent(maxBtn, "click");
    expect(maximizedCalls).toEqual(["pane-2"]);

    // Rerender as maximized layout (pane-1 stacked_hidden = true, pane-2 full width)
    const maximizedLayout: ComputedLayout = {
      content_bounds: { x: 0, y: 0, width: 1000, height: 600 },
      panes: {
        "pane-1": {
          ...initialLayout.panes["pane-1"]!,
          frame: { x: 0, y: 0, width: 1000, height: 600 },
          degradation: { ...initialLayout.panes["pane-1"]!.degradation, stacked_hidden: true },
        },
        "pane-2": {
          ...initialLayout.panes["pane-2"]!,
          frame: { x: 0, y: 0, width: 1000, height: 600 },
          degradation: { ...initialLayout.panes["pane-2"]!.degradation, stacked_hidden: false },
        },
      },
      dividers: [],
      degradation: initialLayout.degradation,
    };
    activeMount.rerender(renderTree(maximizedLayout, "pane-2"));

    // Rerender as narrow stacked group
    const stackedLayout: ComputedLayout = {
      content_bounds: { x: 0, y: 0, width: 500, height: 600 },
      panes: {
        "pane-1": {
          ...initialLayout.panes["pane-1"]!,
          frame: { x: 0, y: 0, width: 500, height: 600 },
          degradation: { ...initialLayout.panes["pane-1"]!.degradation, stacked_hidden: false },
        },
        "pane-2": {
          ...initialLayout.panes["pane-2"]!,
          frame: { x: 0, y: 0, width: 500, height: 600 },
          degradation: { ...initialLayout.panes["pane-2"]!.degradation, stacked_hidden: true },
        },
      },
      dividers: [],
      degradation: {
        any_search_collapsed: true,
        any_list_columns_collapsed: true,
        any_ancestor_columns_collapsed: false,
        stacked_subtrees: [
          { split_id: "split-1", pane_ids: ["pane-1", "pane-2"], active_pane_id: "pane-1" },
        ],
      },
    };
    activeMount.rerender(renderTree(stackedLayout, null));

    const stackPill2 = activeMount.container.querySelector('[data-stacked-pane-id="pane-2"]')!;
    fireEvent(stackPill2, "click");
    expect(stackedCalls).toEqual([["split-1", "pane-2"]]);

    // ZERO unmount/remount across the entire lifecycle!
    expect(mounts).toEqual({ "pane-1": 1, "pane-2": 1 });
    expect(unmounts).toEqual({ "pane-1": 0, "pane-2": 0 });
  });

  it("computes 5 docking drop zones accurately and dispatches onDropPane on drag-and-drop", () => {
    const rect = { left: 100, top: 50, width: 400, height: 200 };
    expect(computePaneDropZone(rect, 300, 150)).toBe("center");
    expect(computePaneDropZone(rect, 110, 150)).toBe("left");
    expect(computePaneDropZone(rect, 490, 150)).toBe("right");
    expect(computePaneDropZone(rect, 300, 60)).toBe("top");
    expect(computePaneDropZone(rect, 300, 240)).toBe("bottom");

    // Verify pure drag preview helper directly
    const baseLayout = makeSplitLayout(350);
    const previewed = applySplitDragPreview(
      baseLayout,
      { splitId: "split-1", axis: "horizontal", ratio: 0.6 },
      twoPaneRoot,
    );
    expect(previewed.panes["pane-1"]?.frame.width).toBe(600);
    expect(previewed.panes["pane-2"]?.frame.width).toBe(400);

    const drops: Array<[string, string, PaneDropZone]> = [];
    activeMount = mountReact(
      <SplitPaneTree
        layout={baseLayout}
        root={twoPaneRoot}
        onDropPane={(src, dst, zone) => drops.push([src, dst, zone])}
        renderPane={(pane) => <div>{pane.pane_id}</div>}
      />,
    );

    const dragHandle1 = activeMount.container.querySelector(
      '[data-testid="pane-drag-handle"][data-pane-id="pane-1"]',
    )!;
    const pane2El = activeMount.container.querySelector('[data-pane-id="pane-2"]')!;
    pane2El._boundingRect = { left: 350, top: 0, width: 650, height: 600 };

    // Drop near right edge of pane-2
    const dt = createMockDataTransfer();
    fireEvent(dragHandle1, "dragstart", { dataTransfer: dt });
    fireEvent(pane2El, "dragover", { dataTransfer: dt, clientX: 980, clientY: 300 });
    expect(pane2El.getAttribute("data-drop-zone-active")).toBe("right");
    fireEvent(pane2El, "drop", { dataTransfer: dt, clientX: 980, clientY: 300 });
    expect(drops).toEqual([["pane-1", "pane-2", "right"]]);

    // Drop in center of pane-2
    const dt2 = createMockDataTransfer();
    fireEvent(dragHandle1, "dragstart", { dataTransfer: dt2 });
    fireEvent(pane2El, "dragover", { dataTransfer: dt2, clientX: 675, clientY: 300 });
    expect(pane2El.getAttribute("data-drop-zone-active")).toBe("center");
    fireEvent(pane2El, "drop", { dataTransfer: dt2, clientX: 675, clientY: 300 });
    expect(drops).toEqual([
      ["pane-1", "pane-2", "right"],
      ["pane-1", "pane-2", "center"],
    ]);

    // Self-drop is strictly ignored
    const dtSelf = createMockDataTransfer();
    fireEvent(dragHandle1, "dragstart", { dataTransfer: dtSelf });
    const pane1El = activeMount.container.querySelector('[data-pane-id="pane-1"]')!;
    fireEvent(pane1El, "drop", { dataTransfer: dtSelf, clientX: 100, clientY: 300 });
    expect(drops).toHaveLength(2);

    // P1-08: Unify drop-zone hit-testing & visual highlight via computePaneDropZone:
    // At (80, 10) inside a 400x500 pane at (0, 0), dTop=0.02 < dLeft=0.20 -> MUST highlight & commit "top"!
    pane2El._boundingRect = { left: 0, top: 0, width: 400, height: 500 };
    const dtTopCorner = createMockDataTransfer();
    fireEvent(dragHandle1, "dragstart", { dataTransfer: dtTopCorner });
    fireEvent(pane2El, "dragover", { dataTransfer: dtTopCorner, clientX: 80, clientY: 10 });
    expect(pane2El.getAttribute("data-drop-zone-active")).toBe("top");
    expect(
      pane2El.querySelector('[data-drop-zone="top"]')?.getAttribute("data-active"),
    ).toBe("true");
    expect(
      pane2El.querySelector('[data-drop-zone="left"]')?.getAttribute("data-active"),
    ).toBe("false");
    fireEvent(pane2El, "drop", { dataTransfer: dtTopCorner, clientX: 80, clientY: 10 });
    expect(drops).toEqual([
      ["pane-1", "pane-2", "right"],
      ["pane-1", "pane-2", "center"],
      ["pane-1", "pane-2", "top"],
    ]);
  });

  it("resolves nested same-axis split bounds without root, binds pointerId, and computes final ratio from pointerup (P1-06 & P1-07)", () => {
    const emptyDeg = {
      collapsed_search_and_secondary_tools: false,
      collapsed_secondary_list_columns: false,
      collapsed_distant_ancestor_columns: false,
      stacked_hidden: false,
    };
    // 1600px layout: A(0..800) | [B(800..1200) | C(1200..1600)] WITHOUT optional `root`
    const nestedSameAxisLayout: ComputedLayout = {
      content_bounds: { x: 0, y: 0, width: 1600, height: 600 },
      panes: {
        "pane-a": {
          pane_id: "pane-a",
          frame: { x: 0, y: 0, width: 800, height: 600 },
          content_frame: { x: 0, y: 36, width: 800, height: 564 },
          degradation: emptyDeg,
        },
        "pane-b": {
          pane_id: "pane-b",
          frame: { x: 800, y: 0, width: 400, height: 600 },
          content_frame: { x: 800, y: 36, width: 400, height: 564 },
          degradation: emptyDeg,
        },
        "pane-c": {
          pane_id: "pane-c",
          frame: { x: 1200, y: 0, width: 400, height: 600 },
          content_frame: { x: 1200, y: 0, width: 400, height: 600 },
          degradation: emptyDeg,
        },
      },
      dividers: [
        { split_id: "split-outer", axis: "horizontal", frame: { x: 800, y: 0, width: 0, height: 600 } },
        { split_id: "split-inner", axis: "horizontal", frame: { x: 1200, y: 0, width: 0, height: 600 } },
      ],
      degradation: {
        any_search_collapsed: false,
        any_list_columns_collapsed: false,
        any_ancestor_columns_collapsed: false,
        stacked_subtrees: [],
      },
    };

    // Pure helper verification: inner split spans strictly [800, 1600] (netSpan = 800), excluding pane-a!
    const innerBounds = resolveSplitBounds(
      nestedSameAxisLayout,
      nestedSameAxisLayout.dividers[1]!,
    );
    expect(innerBounds.splitOrigin).toBe(800);
    expect(innerBounds.netSpan).toBe(800);
    expect(Array.from(innerBounds.firstPaneIds)).toEqual(["pane-b"]);
    expect(Array.from(innerBounds.secondPaneIds)).toEqual(["pane-c"]);

    const committed: Array<[string, number]> = [];
    activeMount = mountReact(
      <SplitPaneTree
        layout={nestedSameAxisLayout}
        onCommitRatio={(splitId, ratio) => committed.push([splitId, ratio])}
        renderPane={(pane) => <div>{pane.pane_id}</div>}
      />,
    );

    const innerDivider = activeMount.container.querySelector('[data-split-id="split-inner"]')!;
    // P1-07: pointerdown=1200 -> pointermove=1240 -> pointerup=1280 commits 0.6 ((1280-800)/800)!
    fireEvent(innerDivider, "pointerdown", { clientX: 1200, pointerId: 1 });
    fireEvent(innerDivider, "pointermove", { clientX: 1240, pointerId: 1 });
    activeMount.flushAnimationFrames();
    expect(
      parseFloat(activeMount.container.querySelector('[data-pane-id="pane-a"]')?.style.width ?? "0"),
    ).toBeCloseTo(800, 6);
    expect(
      parseFloat(activeMount.container.querySelector('[data-pane-id="pane-b"]')?.style.width ?? "0"),
    ).toBeCloseTo(440, 6);
    expect(
      parseFloat(activeMount.container.querySelector('[data-pane-id="pane-c"]')?.style.width ?? "0"),
    ).toBeCloseTo(360, 6);
    fireEvent(innerDivider, "pointerup", { clientX: 1280, pointerId: 1 });
    expect(committed).toEqual([["split-inner", 0.6]]);

    // P1-07: Foreign pointerId=2 pointerup MUST NOT prematurely commit pointerId=1's active drag
    fireEvent(innerDivider, "pointerdown", { clientX: 1200, pointerId: 1 });
    fireEvent(innerDivider, "pointermove", { clientX: 1260, pointerId: 1 });
    fireEvent(innerDivider, "pointerup", { clientX: 1500, pointerId: 2 });
    expect(committed).toEqual([["split-inner", 0.6]]);
    fireEvent(innerDivider, "pointercancel", { clientX: 1260, pointerId: 1 });
    expect(committed).toEqual([["split-inner", 0.6]]);
  });

  it("handles nested vertical + horizontal splits and cancels drag preview cleanly on pointercancel", () => {
    const nestedRoot: PaneNode = {
      node: "split",
      id: "split-outer",
      axis: "vertical",
      ratio: 0.5,
      first: { node: "leaf", pane_id: "pane-top" },
      second: { node: "leaf", pane_id: "pane-bottom" },
    };
    const verticalLayout: ComputedLayout = {
      content_bounds: { x: 0, y: 0, width: 800, height: 600 },
      panes: {
        "pane-top": {
          pane_id: "pane-top",
          frame: { x: 0, y: 0, width: 800, height: 300 },
          content_frame: { x: 0, y: 36, width: 800, height: 264 },
          degradation: {
            collapsed_search_and_secondary_tools: false,
            collapsed_secondary_list_columns: false,
            collapsed_distant_ancestor_columns: false,
            stacked_hidden: false,
          },
        },
        "pane-bottom": {
          pane_id: "pane-bottom",
          frame: { x: 0, y: 300, width: 800, height: 300 },
          content_frame: { x: 0, y: 300, width: 800, height: 300 },
          degradation: {
            collapsed_search_and_secondary_tools: false,
            collapsed_secondary_list_columns: false,
            collapsed_distant_ancestor_columns: false,
            stacked_hidden: false,
          },
        },
      },
      dividers: [
        {
          split_id: "split-outer",
          axis: "vertical",
          frame: { x: 0, y: 300, width: 800, height: 0 },
        },
      ],
      degradation: {
        any_search_collapsed: false,
        any_list_columns_collapsed: false,
        any_ancestor_columns_collapsed: false,
        stacked_subtrees: [],
      },
    };

    const committed: Array<[string, number]> = [];
    activeMount = mountReact(
      <SplitPaneTree
        layout={verticalLayout}
        root={nestedRoot}
        onCommitRatio={(splitId, ratio) => committed.push([splitId, ratio])}
        renderPane={(pane) => <div>{pane.pane_id}</div>}
      />,
    );

    const divider = activeMount.container.querySelector('[data-split-id="split-outer"]')!;
    expect(divider.getAttribute("aria-orientation")).toBe("horizontal");

    // Drag and cancel -> ZERO commits and preview resets to 300px
    fireEvent(divider, "pointerdown", { clientY: 300, pointerId: 2 });
    fireEvent(divider, "pointermove", { clientY: 420, pointerId: 2 });
    activeMount.flushAnimationFrames();
    expect(activeMount.container.querySelector('[data-pane-id="pane-top"]')?.style.height).toBe(
      "420px",
    );
    fireEvent(divider, "pointercancel", { clientY: 420, pointerId: 2 });
    expect(committed).toHaveLength(0);
    expect(activeMount.container.querySelector('[data-pane-id="pane-top"]')?.style.height).toBe(
      "300px",
    );

    // ArrowDown commits vertical step
    fireEvent(divider, "keydown", { key: "ArrowDown" });
    expect(committed).toEqual([["split-outer", 0.55]]);
  });
});

describe("SidebarNav", () => {
  const iconOnlyTabs: WorkspaceTabSummary[] = [
    { tab_id: "subscriptions", title: "Subscriptions", pin_state: "icon_only" },
    { tab_id: "recent_imports", title: "Recent Imports", pin_state: "icon_only" },
    { tab_id: "rated", title: "Rated", pin_state: "icon_only" },
    {
      tab_id: "split-pinned",
      title: "Split Media",
      pin_state: "icon_only",
      is_split: true,
      pane_count: 2,
    },
  ];
  const normalTabs: WorkspaceTabSummary[] = [
    { tab_id: "native", title: "native", pin_state: "normal" },
    { tab_id: "imported-file", title: "imported-file", pin_state: "normal" },
    { tab_id: "stash", title: "stash", pin_state: "normal" },
    { tab_id: "similar", title: "similar", pin_state: "normal" },
  ];
  const unpinnedTabs: WorkspaceTabSummary[] = [
    { tab_id: "custom-view-1", title: "Favorites 4★+", pin_state: "unpinned" },
    { tab_id: "split-unpinned", title: "Recent + Player", pin_state: "unpinned", is_split: true },
  ];
  const fixedBottom: FixedBottomEntry[] = [
    { kind: "routes", title: "Routes" },
    { kind: "jobs", title: "Jobs", jobs_badge: { active_count: 3, has_error: true } },
  ];

  it("renders 3-tier pin sidebar, hairline divider with no text, split indicator, and fixed bottom badges", () => {
    expect(nextSidebarPinState("icon_only")).toBe("normal");
    expect(nextSidebarPinState("normal")).toBe("unpinned");
    expect(nextSidebarPinState("unpinned")).toBe("icon_only");

    const partitioned = partitionSidebarTabs([...iconOnlyTabs, ...normalTabs, ...unpinnedTabs]);
    expect(partitioned.iconOnly).toHaveLength(4);
    expect(partitioned.normal).toHaveLength(4);
    expect(partitioned.unpinned).toHaveLength(2);

    const html = renderToStaticMarkup(
      <SidebarNav
        iconOnlyTabs={iconOnlyTabs}
        normalTabs={normalTabs}
        unpinnedTabs={unpinnedTabs}
        fixedBottom={fixedBottom}
        activeTabId="recent_imports"
        onSelectTab={() => {}}
        onCloseTab={() => {}}
      />,
    );
    expect(html).toContain('aria-label="Recent Imports"');
    expect(html).toContain('aria-current="page"');
    expect(html).toContain('data-split-indicator="true"');
    expect(html).toContain('data-testid="sidebar-divider"');
    expect(html).toContain('data-testid="sidebar-jobs-count"');
    expect(html).toContain('data-testid="sidebar-jobs-error-dot"');
    expect(html).toContain('data-pin-excluded="true"');
  });

  it("supports selection, split-tab close isolation, context-menu pin changes, drag-to-reorder, and keyboard nav", () => {
    const selectedTabs: string[] = [];
    const selectedFixed: string[] = [];
    const closedTabs: string[] = [];
    const moved: Array<[string, SidebarPinState, number]> = [];

    activeMount = mountReact(
      <SidebarNav
        iconOnlyTabs={iconOnlyTabs}
        normalTabs={normalTabs}
        unpinnedTabs={unpinnedTabs}
        fixedBottom={fixedBottom}
        activeTabId="recent_imports"
        activeFixedEntry={null}
        onSelectTab={(id) => selectedTabs.push(id)}
        onSelectFixedBottom={(entry) => selectedFixed.push(entry)}
        onCloseTab={(id) => closedTabs.push(id)}
        onMoveTab={(tabId, tier, idx) => moved.push([tabId, tier, idx])}
      />,
    );

    // Hairline divider has strictly NO section header text
    const divider = activeMount.container.querySelector('[data-testid="sidebar-divider"]')!;
    expect(divider.textContent).toBe("");

    // Clicking close button on icon-only split tab closes WITHOUT selecting it
    const closeIconSplit = activeMount.container.querySelector('[data-close-tab="split-pinned"]')!;
    fireEvent(closeIconSplit, "click");
    expect(closedTabs).toEqual(["split-pinned"]);
    expect(selectedTabs).toEqual([]);

    // Clicking fixed bottom Jobs selects fixed entry
    const jobsBtn = activeMount.container.querySelector('[data-testid="sidebar-fixed-jobs"]')!;
    expect(jobsBtn.getAttribute("draggable")).toBe("false");
    fireEvent(jobsBtn, "click");
    expect(selectedFixed).toEqual(["jobs"]);

    // Context menu pin-state change (move unpinned custom view to icon_only)
    const customRow = activeMount.container.querySelector('[data-tab-id="custom-view-1"]')!;
    fireEvent(customRow, "contextmenu", { clientX: 50, clientY: 120 });
    const menu = activeMount.container.querySelector('[data-testid="sidebar-pin-menu"]')!;
    expect(menu).not.toBeNull();
    const pinIconOption = menu.querySelector('[data-pin-option="icon_only"]')!;
    fireEvent(pinIconOption, "click");
    expect(moved).toEqual([["custom-view-1", "icon_only", 4]]);
    expect(activeMount.container.querySelector('[data-testid="sidebar-pin-menu"]')).toBeNull();

    // Drag-to-reorder across pin tiers (drag "similar" from normal -> index 1 of icon_only)
    const similarItem = activeMount.container.querySelector('[data-tab-id="similar"]')!;
    const recentItem = activeMount.container.querySelector('[data-tab-id="recent_imports"]')!;
    const dt = createMockDataTransfer();
    fireEvent(similarItem, "dragstart", { dataTransfer: dt });
    fireEvent(recentItem, "dragover", { dataTransfer: dt });
    fireEvent(recentItem, "drop", { dataTransfer: dt });
    expect(moved).toEqual([
      ["custom-view-1", "icon_only", 4],
      ["similar", "icon_only", 1],
    ]);

    // Keyboard navigation across sidebar items + 'p' pin cycling
    const subsBtn = activeMount.container.querySelector('[data-tab-button="subscriptions"]')!;
    subsBtn.focus();
    fireEvent(subsBtn, "keydown", { key: "ArrowDown" });
    expect(activeMount.document.activeElement?.getAttribute("data-tab-button")).toBe(
      "recent_imports",
    );
    fireEvent(activeMount.document.activeElement!, "keydown", { key: "p" });
    expect(moved[2]).toEqual(["recent_imports", "normal", 4]);

    // Active fixed entry clears aria-current on regular tabs
    activeMount.rerender(
      <SidebarNav
        iconOnlyTabs={iconOnlyTabs}
        normalTabs={normalTabs}
        unpinnedTabs={unpinnedTabs}
        fixedBottom={fixedBottom}
        activeTabId="recent_imports"
        activeFixedEntry="jobs"
        onSelectTab={(id) => selectedTabs.push(id)}
      />,
    );
    expect(
      activeMount.container
        .querySelector('[data-tab-button="recent_imports"]')
        ?.getAttribute("aria-current"),
    ).toBeNull();
    expect(
      activeMount.container
        .querySelector('[data-testid="sidebar-fixed-jobs"]')
        ?.getAttribute("aria-current"),
    ).toBe("page");
  });

  it("supports Shift+F10 context menu, Escape dismissal, empty tier drop, onCyclePinState, and Delete close guard", () => {
    const cycled: Array<[string, SidebarPinState]> = [];
    const moved: Array<[string, SidebarPinState, number]> = [];
    const closed: string[] = [];

    activeMount = mountReact(
      <SidebarNav
        iconOnlyTabs={iconOnlyTabs}
        normalTabs={normalTabs}
        unpinnedTabs={[]}
        fixedBottom={fixedBottom}
        activeTabId="native"
        onSelectTab={() => {}}
        onCloseTab={(id) => closed.push(id)}
        onMoveTab={(tabId, tier, idx) => moved.push([tabId, tier, idx])}
        onCyclePinState={(tabId, nextState) => cycled.push([tabId, nextState])}
      />,
    );

    // Shift+F10 opens context menu; Escape dismisses it
    const nativeBtn = activeMount.container.querySelector('[data-tab-button="native"]')!;
    fireEvent(nativeBtn, "keydown", { key: "F10", shiftKey: true });
    expect(activeMount.container.querySelector('[data-testid="sidebar-pin-menu"]')).not.toBeNull();
    fireEvent(activeMount.document, "keydown", { key: "Escape" });
    expect(activeMount.container.querySelector('[data-testid="sidebar-pin-menu"]')).toBeNull();

    // Pressing 'p' invokes dedicated onCyclePinState when provided
    fireEvent(nativeBtn, "keydown", { key: "p" });
    expect(cycled).toEqual([["native", "unpinned"]]);

    // Delete on non-closable normal tab does NOT call onCloseTab, while Delete on split tab DOES
    fireEvent(nativeBtn, "keydown", { key: "Delete" });
    expect(closed).toEqual([]);
    const splitPinnedBtn = activeMount.container.querySelector('[data-tab-button="split-pinned"]')!;
    fireEvent(splitPinnedBtn, "keydown", { key: "Delete" });
    expect(closed).toEqual(["split-pinned"]);

    // Dropping a normal tab onto an empty unpinned tier container moves it to ("unpinned", 0)
    const stashItem = activeMount.container.querySelector('[data-tab-id="stash"]')!;
    const emptyUnpinnedTier = activeMount.container.querySelector(
      '[data-testid="sidebar-tier-unpinned"]',
    )!;
    const dt = createMockDataTransfer();
    fireEvent(stashItem, "dragstart", { dataTransfer: dt });
    fireEvent(emptyUnpinnedTier, "dragover", { dataTransfer: dt });
    fireEvent(emptyUnpinnedTier, "drop", { dataTransfer: dt });
    expect(moved).toEqual([["stash", "unpinned", 0]]);
  });

  it("prevents flex shrinking and vertical overlap across many pinned and unpinned tabs (P1-09)", () => {
    const manyNormal: WorkspaceTabSummary[] = Array.from({ length: 12 }, (_, i) => ({
      tab_id: `norm-${i}`,
      title: `Normal ${i}`,
      pin_state: "normal",
    }));
    const manyUnpinned: WorkspaceTabSummary[] = Array.from({ length: 12 }, (_, i) => ({
      tab_id: `unpin-${i}`,
      title: `Unpinned ${i}`,
      pin_state: "unpinned",
    }));

    activeMount = mountReact(
      <SidebarNav
        iconOnlyTabs={iconOnlyTabs}
        normalTabs={manyNormal}
        unpinnedTabs={manyUnpinned}
        fixedBottom={fixedBottom}
        activeTabId="norm-0"
        onSelectTab={() => {}}
      />,
    );

    const scrollRegion = activeMount.container.querySelector(".trove-sidebar-scroll")!;
    const iconTier = scrollRegion.querySelector(".trove-sidebar-icon-row")!;
    const normalTier = scrollRegion.querySelector('[data-pin-tier="normal"]')!;
    const unpinnedTier = scrollRegion.querySelector('[data-pin-tier="unpinned"]')!;
    const fixedBar = activeMount.container.querySelector(".trove-sidebar-fixed-bottom")!;
    expect(iconTier).not.toBeNull();
    expect(normalTier.querySelectorAll(".trove-sidebar-row-item")).toHaveLength(12);
    expect(unpinnedTier.querySelectorAll(".trove-sidebar-row-item")).toHaveLength(12);
    expect(fixedBar.querySelectorAll(".trove-sidebar-fixed-btn")).toHaveLength(2);

    // Behavioral DOM layout checks: all 3 tiers and dividers live inside the dedicated
    // `.trove-sidebar-scroll` container while `.trove-sidebar-fixed-bottom` stays a direct
    // non-scrolling sibling so scrolling the sidebar keeps fixed bottom controls pinned and clickable.
    expect(scrollRegion.contains(iconTier)).toBe(true);
    expect(scrollRegion.contains(normalTier)).toBe(true);
    expect(scrollRegion.contains(unpinnedTier)).toBe(true);
    expect(scrollRegion.querySelectorAll(".trove-sidebar-divider")).toHaveLength(1);
    expect(scrollRegion.contains(fixedBar)).toBe(false);
    expect(fixedBar.parentElement).toBe(scrollRegion.parentElement);

    // Verify scrolling the tier region still leaves fixed bottom actions interactive.
    scrollRegion.scrollTop = 400;
    const fixedButtons = Array.from(
      fixedBar.querySelectorAll<HTMLButtonElement>(".trove-sidebar-fixed-btn"),
    );
    expect(fixedButtons).toHaveLength(2);
    expect(fixedButtons.every((b) => !b.disabled)).toBe(true);
  });
});
