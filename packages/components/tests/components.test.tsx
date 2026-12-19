import { afterEach, describe, expect, it } from "bun:test";
import { renderToStaticMarkup } from "react-dom/server";
import {
  CapabilityButton,
  CapabilityGate,
  createMemoryStoreAdapter,
  describeRating100,
  EmptyState,
  ProgressRow,
  RatingControl,
  SplitDivider,
  StatusBadge,
  useSnapshotStore,
  VirtualListHeader,
} from "../src/index.ts";
import type { ProgressSnapshot, StarRating, StoreAdapter } from "../src/index.ts";
import { act, fireEvent, mountReact } from "./dom-harness.ts";
import type { MountedRender } from "./dom-harness.ts";

let activeMount: MountedRender | null = null;

afterEach(() => {
  activeMount?.cleanup();
  activeMount = null;
});

describe("useSnapshotStore", () => {
  it("keeps SSR render parity, updates on immutable snapshot changes, and cleanly unsubscribes on unmount", () => {
    interface CounterSnapshot {
      readonly revision: number;
      readonly label: string;
    }

    const store = createMemoryStoreAdapter<CounterSnapshot>({
      revision: 1,
      label: "Initial snapshot",
    });

    let renders = 0;
    function SnapshotView({ adapter }: { readonly adapter: StoreAdapter<CounterSnapshot> }) {
      renders += 1;
      const snap = useSnapshotStore(adapter);
      return (
        <div data-testid="snap-out" data-revision={snap.revision}>
          {snap.label}
        </div>
      );
    }

    // SSR parity check
    const ssrHtml = renderToStaticMarkup(<SnapshotView adapter={store} />);
    expect(ssrHtml).toContain('data-revision="1"');
    expect(ssrHtml).toContain("Initial snapshot");

    // Live React 18 mount
    renders = 0;
    activeMount = mountReact(<SnapshotView adapter={store} />);
    expect(store.listenerCount()).toBe(1);
    expect(activeMount.container.querySelector('[data-testid="snap-out"]')?.textContent).toBe(
      "Initial snapshot",
    );
    const rendersAfterMount = renders;

    // Setting the exact same object reference must NOT notify or re-render
    act(() => {
      store.setSnapshot(store.getSnapshot());
    });
    expect(renders).toBe(rendersAfterMount);

    // Immutable replacement re-renders cleanly
    act(() => {
      store.setSnapshot({ revision: 2, label: "Updated immutable snapshot" });
    });
    expect(activeMount.container.querySelector('[data-testid="snap-out"]')?.textContent).toBe(
      "Updated immutable snapshot",
    );
    expect(
      activeMount.container.querySelector('[data-testid="snap-out"]')?.getAttribute("data-revision"),
    ).toBe("2");

    // Unmount cleanly removes the subscription without leaks
    activeMount.unmount();
    expect(store.listenerCount()).toBe(0);
  });
});

describe("RatingControl", () => {
  it("distinguishes Unrated (null) vs historical 0 (Present) vs historical 79 (no rounding to 4★)", () => {
    expect(describeRating100(null)).toEqual({
      kind: "unrated",
      filledStars: 0,
      rawRating100: null,
      label: "Unrated",
    });
    expect(describeRating100(0)).toEqual({
      kind: "historical_zero",
      filledStars: 0,
      rawRating100: 0,
      label: "Rated 0 (historical)",
    });
    expect(describeRating100(79)).toEqual({
      kind: "historical_exact",
      filledStars: 3,
      rawRating100: 79,
      label: "79/100 (historical)",
    });
    expect(describeRating100(80)).toEqual({
      kind: "stars",
      filledStars: 4,
      rawRating100: 80,
      label: "4 stars",
    });

    const zeroHtml = renderToStaticMarkup(
      <RatingControl rating100={0} onRate={() => {}} onClear={() => {}} />,
    );
    expect(zeroHtml).toContain('data-rating-state="historical_zero"');
    expect(zeroHtml).toContain("Rated 0 (historical)");

    const unratedHtml = renderToStaticMarkup(
      <RatingControl rating100={null} onRate={() => {}} onClear={() => {}} />,
    );
    expect(unratedHtml).toContain('data-rating-state="unrated"');
    expect(unratedHtml).toContain("Unrated");
  });

  it("dispatches 1..5 clicks, Clear (0) click, and keyboard 1-5 / 0 shortcuts", () => {
    const rated: StarRating[] = [];
    let cleared = 0;

    activeMount = mountReact(
      <RatingControl
        rating100={60}
        onRate={(s) => rated.push(s)}
        onClear={() => {
          cleared += 1;
        }}
      />,
    );

    const star4 = activeMount.container.querySelector('[data-star="4"]')!;
    fireEvent(star4, "click");
    expect(rated).toEqual([4]);

    const clearBtn = activeMount.container.querySelector('[data-rating-clear="true"]')!;
    fireEvent(clearBtn, "click");
    expect(cleared).toBe(1);

    const group = activeMount.container.querySelector('[role="group"]')!;
    fireEvent(group, "keydown", { key: "1" });
    fireEvent(group, "keydown", { key: "5" });
    fireEvent(group, "keydown", { key: "0" });
    expect(rated).toEqual([4, 1, 5]);
    expect(cleared).toBe(2);

    // Arrow key roving focus across star buttons
    star4.focus();
    fireEvent(star4, "keydown", { key: "ArrowRight" });
    expect(activeMount.document.activeElement?.getAttribute("data-star")).toBe("5");
  });

  it("blocks writes and displays reason when locked or capability-disabled (e.g. read-only remote)", () => {
    let calls = 0;
    activeMount = mountReact(
      <RatingControl
        rating100={80}
        locked
        onRate={() => {
          calls += 1;
        }}
        onClear={() => {
          calls += 1;
        }}
      />,
    );

    expect(
      activeMount.container.querySelector('[data-testid="rating-locked-badge"]')?.textContent,
    ).toBe("Locked");
    const group = activeMount.container.querySelector('[role="group"]')!;
    fireEvent(group, "keydown", { key: "5" });
    fireEvent(group, "keydown", { key: "0" });
    expect(calls).toBe(0);

    // Capability disabled (HTTPS read-only remote)
    activeMount.rerender(
      <RatingControl
        rating100={80}
        disabled
        disabledReason="HTTPS remote library is read-only"
        onRate={() => {
          calls += 1;
        }}
        onClear={() => {
          calls += 1;
        }}
      />,
    );
    expect(
      activeMount.container.querySelector('[data-testid="rating-disabled-reason"]')?.textContent,
    ).toBe("HTTPS remote library is read-only");
    fireEvent(group, "keydown", { key: "3" });
    expect(calls).toBe(0);
  });
});

describe("ProgressRow", () => {
  const baseProgress: ProgressSnapshot = {
    id: "cmd-1",
    name: "Import Batch #1",
    state: "running",
    phase: "downloading",
    unit: "bytes",
    completed: 100 * 1024 * 1024,
    total: 400 * 1024 * 1024,
    totalKind: "exact",
    displayPercent: 25,
    ratePerSec: 12 * 1024 * 1024,
    itemsPerSec: 2.5,
    etaSeconds: 25,
    etaBasis: "overall",
    waitingReason: "none",
    isStale: false,
    bytesRetried: 10 * 1024 * 1024,
    targetsKnown: 3,
    targetsDone: 0,
    targetsFinal: true,
    targets: [
      {
        targetKey: "target-a",
        name: "image-01.jpg",
        mediaKind: "image",
        phase: "downloading",
        unit: "bytes",
        completed: 40 * 1024 * 1024,
        total: 100 * 1024 * 1024,
        totalKind: "exact",
        percent: 40,
        ratePerSec: 4 * 1024 * 1024,
        etaSeconds: 15,
        waitingReason: "none",
      },
      {
        targetKey: "target-b",
        name: "video-01.mp4",
        mediaKind: "video",
        phase: "queued",
        unit: "bytes",
        completed: 0,
        total: 80 * 1024 * 1024,
        totalKind: "exact",
        percent: 0,
        ratePerSec: null,
        etaSeconds: null,
        waitingReason: "queued",
      },
    ],
    capabilities: {
      canPause: true,
      canCancel: true,
      canViewBatch: true,
    },
  };

  it("renders two-level progress with expandable child targets and action callbacks", () => {
    const actions: string[] = [];
    activeMount = mountReact(
      <ProgressRow
        snapshot={baseProgress}
        onPause={() => actions.push("pause")}
        onCancel={() => actions.push("cancel")}
        onViewBatch={() => actions.push("view_batch")}
      />,
    );

    expect(activeMount.container.querySelector('[data-testid="progress-percent"]')?.textContent).toBe(
      "25%",
    );
    expect(activeMount.container.querySelector('[data-testid="progress-rate"]')?.textContent).toBe(
      "12.0 MiB/s",
    );
    expect(
      activeMount.container.querySelector('[data-testid="progress-items-rate"]')?.textContent,
    ).toBe("2.5 items/s");
    expect(activeMount.container.querySelector('[data-testid="progress-eta"]')?.textContent).toBe(
      "ETA ~25s",
    );
    expect(
      activeMount.container.querySelector('[data-testid="progress-retried"]')?.textContent,
    ).toContain("10.0 MiB");

    // Targets start collapsed
    expect(activeMount.container.querySelector('[data-testid="progress-targets"]')).toBeNull();

    // Expand targets
    const toggle = activeMount.container.querySelector('[data-testid="progress-expand-toggle"]')!;
    fireEvent(toggle, "click");
    const targetRows = activeMount.container.querySelectorAll('[data-testid="progress-target-row"]');
    expect(targetRows).toHaveLength(2);
    expect(targetRows[0]?.textContent).toContain("image-01.jpg");
    expect(targetRows[0]?.textContent).toContain("4.0 MiB/s");
    expect(targetRows[0]?.textContent).toContain("ETA ~15s");
    // Queued target has no ETA countdown
    expect(targetRows[1]?.querySelector('[data-testid="target-eta"]')).toBeNull();

    // Trigger callbacks
    fireEvent(activeMount.container.querySelector('[data-testid="progress-action-pause"]')!, "click");
    fireEvent(
      activeMount.container.querySelector('[data-testid="progress-action-view-batch"]')!,
      "click",
    );
    expect(actions).toEqual(["pause", "view_batch"]);
  });

  it("stops ETA display cleanly when observation is stale, disconnected, or stalled", () => {
    const staleSnapshot: ProgressSnapshot = {
      ...baseProgress,
      isStale: true,
      waitingReason: "disconnected",
      // Even if a stale frame still carries a leftover etaSeconds, UI MUST stop displaying ETA!
      etaSeconds: 25,
    };

    activeMount = mountReact(<ProgressRow snapshot={staleSnapshot} defaultExpanded />);
    expect(activeMount.container.querySelector('[data-testid="progress-eta"]')).toBeNull();
    expect(activeMount.container.querySelector('[data-testid="progress-rate"]')).toBeNull();
    expect(
      activeMount.container.querySelector('[data-testid="progress-status-badge"]')?.textContent,
    ).toBe("Observation stale");
    // Child targets also stop showing ETA when parent observation is stale
    expect(activeMount.container.querySelector('[data-testid="target-eta"]')).toBeNull();

    // Stalled state also stops ETA display
    activeMount.rerender(
      <ProgressRow
        snapshot={{
          ...baseProgress,
          isStale: false,
          waitingReason: "stalled",
          etaKind: "stalled",
          ratePerSec: 0,
          etaSeconds: 99,
        }}
      />,
    );
    expect(activeMount.container.querySelector('[data-testid="progress-eta"]')).toBeNull();
    expect(activeMount.container.querySelector('[data-testid="progress-rate"]')?.textContent).toBe(
      "0 B/s",
    );
    expect(
      activeMount.container.querySelector('[data-testid="progress-status-badge"]')?.textContent,
    ).toBe("Stalled");

    // Unobserved state stops both rate and ETA and never renders indeterminate spinner
    activeMount.rerender(
      <ProgressRow
        snapshot={{
          ...baseProgress,
          state: "unobserved",
          totalKind: "unknown",
          total: null,
          isStale: false,
          waitingReason: "none",
          ratePerSec: 5 * 1024 * 1024,
          etaSeconds: 12,
        }}
      />,
    );
    expect(activeMount.container.querySelector('[data-testid="progress-eta"]')).toBeNull();
    expect(activeMount.container.querySelector('[data-testid="progress-rate"]')).toBeNull();
    expect(
      activeMount.container.querySelector('[data-testid="progress-status-badge"]')?.textContent,
    ).toBe("Unobserved");
    expect(
      activeMount.container.querySelector(".trove-progress-fill")?.getAttribute("data-indeterminate"),
    ).toBe("false");
  });

  it("renders multi-stage job and target stageMeters (bytes + media_microseconds), Pause/Resume gating, and departed unobserved targets without fabricated rates (D02/D03/D05)", () => {
    const actions: string[] = [];
    const multiStage: ProgressSnapshot = {
      ...baseProgress,
      state: "paused",
      waitingReason: "paused",
      etaKind: "paused",
      ratePerSec: 12 * 1024 * 1024,
      etaSeconds: 25,
      stageMeters: [
        {
          phase: "source_download",
          unit: "bytes",
          stageInstance: 1,
          completed: 40 * 1024 * 1024,
          total: 100 * 1024 * 1024,
          totalKind: "exact",
          ratePerSec: 8 * 1024 * 1024,
          etaSeconds: 8,
          waitingReason: "paused",
          bytesRetried: 5 * 1024 * 1024,
        },
        {
          phase: "remux",
          unit: "media_microseconds",
          stageInstance: 2,
          completed: 30_000_000,
          total: 120_000_000,
          totalKind: "estimated",
          ratePerSec: 2_000_000,
          etaSeconds: 45,
          waitingReason: "paused",
        },
      ],
      targets: [
        {
          targetKey: "t-departed",
          name: "departed-a.mp4",
          mediaKind: "video",
          status: "unobserved",
          awaitingDurableReconcile: true,
          phase: "transfer",
          unit: "bytes",
          completed: 40 * 1024 * 1024,
          total: 100 * 1024 * 1024,
          totalKind: "exact",
          percent: 40,
          ratePerSec: 4 * 1024 * 1024,
          etaSeconds: 15,
          waitingReason: "none",
          stageMeters: [
            {
              phase: "source_download",
              unit: "bytes",
              stageInstance: 1,
              completed: 40 * 1024 * 1024,
              total: 100 * 1024 * 1024,
              totalKind: "exact",
              ratePerSec: 4 * 1024 * 1024,
              etaSeconds: 15,
              waitingReason: "none",
            },
          ],
        },
      ],
      capabilities: {
        canPause: false,
        canResume: true,
        canCancel: true,
        disabledReasons: { pause: "Job is already paused" },
      },
    };

    activeMount = mountReact(
      <ProgressRow
        snapshot={multiStage}
        defaultExpanded
        compact
        onPause={() => actions.push("pause")}
        onResume={() => actions.push("resume")}
      />,
    );

    // Stage meters stay visible even in compact mode, with distinct units and paused rates suppressed!
    const jobMeters = activeMount.container.querySelectorAll('[data-testid="progress-stage-meter"]');
    expect(jobMeters).toHaveLength(2);
    expect(jobMeters[0]?.getAttribute("data-stage-phase")).toBe("source_download");
    expect(jobMeters[0]?.textContent).toContain("40.0 MiB / 100.0 MiB");
    expect(jobMeters[0]?.textContent).toContain("Retried 5.0 MiB");
    expect(jobMeters[0]?.textContent).not.toContain("MiB/s");
    expect(jobMeters[1]?.getAttribute("data-stage-phase")).toBe("remux");
    expect(jobMeters[1]?.textContent).toContain("30s / ~2m");
    expect(jobMeters[1]?.textContent).not.toContain("2.0x");

    // Departed unobserved target suppresses rate/ETA and shows neutral Unobserved badge!
    const targetRow = activeMount.container.querySelector('[data-target-key="t-departed"]');
    expect(targetRow?.getAttribute("data-awaiting-reconcile")).toBe("true");
    expect(targetRow?.querySelector('[data-testid="target-rate"]')).toBeNull();
    expect(targetRow?.querySelector('[data-testid="target-eta"]')).toBeNull();
    expect(targetRow?.querySelector('[data-testid="target-status-badge"]')?.textContent).toBe(
      "Unobserved",
    );

    // Pause is disabled while Resume is enabled and dispatches cleanly!
    const pauseBtn = activeMount.container.querySelector('[data-testid="progress-action-pause"]')!;
    const resumeBtn = activeMount.container.querySelector('[data-testid="progress-action-resume"]')!;
    expect(pauseBtn.disabled).toBe(true);
    expect(pauseBtn.getAttribute("data-disabled-reason")).toBe("Job is already paused");
    expect(resumeBtn.disabled).toBe(false);
    fireEvent(resumeBtn, "click");
    expect(actions).toEqual(["resume"]);
  });
});

describe("StatusBadge, CapabilityGate, and EmptyState", () => {
  it("renders typed sync/connection badges, activity states, search readiness, and exact disabled reasons", () => {
    const html = renderToStaticMarkup(
      <div>
        <StatusBadge status="LocalSaved" />
        <StatusBadge status="PendingSync" />
        <StatusBadge status="RemoteConfirmed" />
        <StatusBadge status="Offline" />
        <StatusBadge status="Disconnected" />
        <StatusBadge status="Unauthorized" />
        <StatusBadge status="Unavailable" />
        <StatusBadge status="Stalled" />
        <StatusBadge status="Unobserved" />
        <EmptyState kind="index_preparing" />
        <EmptyState kind="index_catching_up" />
        <CapabilityGate allowed={false} reason="Management requires NAS admin credentials">
          <button type="button">Manage</button>
        </CapabilityGate>
        <CapabilityButton
          allowed={false}
          disabledReason="Read-only HTTPS mirror"
          showReasonInline
        >
          Rate
        </CapabilityButton>
      </div>,
    );

    expect(html).toContain('data-status="LocalSaved"');
    expect(html).toContain('data-status="PendingSync"');
    expect(html).toContain('data-status="RemoteConfirmed"');
    expect(html).toContain('data-status="Offline"');
    expect(html).toContain('data-status="Disconnected"');
    expect(html).toContain('data-status="Unauthorized"');
    expect(html).toContain("Preparing search index");
    expect(html).toContain("Search index catching up");
    expect(html).toContain("Management requires NAS admin credentials");
    expect(html).toContain("Read-only HTTPS mirror");
  });
});

describe("VirtualListHeader & SplitDivider", () => {
  it("separates drag-resize and drag-reorder from click-sort so dragging NEVER triggers sort", () => {
    const sorted: string[] = [];
    const resized: Array<[string, number]> = [];
    const reordered: Array<[number, number]> = [];

    activeMount = mountReact(
      <VirtualListHeader
        columns={[
          { fieldKey: "work.title", label: "Title", width: 200, minWidth: 120, sortable: true },
          { fieldKey: "work.rating100", label: "Rating", width: 100, minWidth: 80, sortable: true },
        ]}
        onSort={(key) => sorted.push(key)}
        onResizeColumn={(key, width) => resized.push([key, width])}
        onReorderColumn={(from, to) => reordered.push([from, to])}
      />,
    );

    // 1. Plain click on sortable column triggers sort
    const titleSortBtn = activeMount.container.querySelector('[data-sort-button="work.title"]')!;
    fireEvent(titleSortBtn, "click");
    expect(sorted).toEqual(["work.title"]);

    // 2. Dragging resize handle + trailing click MUST NOT trigger sort
    const resizeHandle = activeMount.container.querySelector('[data-resize-handle="work.title"]')!;
    fireEvent(resizeHandle, "pointerdown", { clientX: 200, pointerId: 1 });
    fireEvent(resizeHandle, "pointermove", { clientX: 240, pointerId: 1 });
    fireEvent(resizeHandle, "pointerup", { clientX: 240, pointerId: 1 });
    fireEvent(titleSortBtn, "click");
    expect(resized).toEqual([["work.title", 240]]);
    expect(sorted).toEqual(["work.title"]);

    // 3. Drag-reordering column header across threshold MUST NOT trigger sort
    const ratingHeader = activeMount.container.querySelector('[data-column-key="work.rating100"]')!;
    const titleHeader = activeMount.container.querySelector('[data-column-key="work.title"]')!;
    const ratingSortBtn = activeMount.container.querySelector(
      '[data-sort-button="work.rating100"]',
    )!;
    fireEvent(ratingHeader, "pointerdown", { clientX: 260, pointerId: 2 });
    fireEvent(ratingHeader, "pointermove", { clientX: 120, pointerId: 2 });
    fireEvent(titleHeader, "pointerup", { clientX: 120, pointerId: 2 });
    fireEvent(ratingSortBtn, "click");
    expect(reordered).toEqual([[1, 0]]);
    expect(sorted).toEqual(["work.title"]);
  });

  it("commits ratio changes via keyboard and pointer release on SplitDivider", () => {
    const ratios: number[] = [];
    let commits = 0;

    activeMount = mountReact(
      <SplitDivider
        orientation="horizontal"
        ratio={0.35}
        onRatioChange={(r) => ratios.push(Number(r.toFixed(2)))}
        onResizeCommit={() => {
          commits += 1;
        }}
      />,
    );

    const divider = activeMount.container.querySelector('[role="separator"]')!;
    fireEvent(divider, "keydown", { key: "ArrowRight" });
    expect(ratios).toEqual([0.4]);
    expect(commits).toBe(1);
  });
});
