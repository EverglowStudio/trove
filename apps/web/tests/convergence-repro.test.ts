/**
 * W0B baseline reproduction tests for Web Worker runtime & management bridge convergence.
 *
 * Uses Bun's built-in `it.failing(...)` so `bun run --cwd apps/web test` stays GREEN while
 * proving each real baseline defect reproduces deterministically right now (if any defect
 * stops reproducing, `it.failing` fails immediately). In Wave 1/W2A, convert each
 * `it.failing` to `it` so every repro becomes a permanent regression guard.
 */

import { describe, expect, it } from "bun:test";
import type {
  ActionCenterSnapshot,
  ConnectionSnapshot,
  InspectorSnapshot,
  MediaStageSnapshot,
  ViewSessionSnapshot,
  WorkspaceSnapshot,
} from "@trove/panels";
import { mapWireJobToRustRow } from "../src/worker/activity-bridge.ts";
import { createInMemoryWorkerTransport, TroveUiWorkerClient } from "../src/worker/client.ts";
import { createMemoryUiStoragePort } from "../src/worker/command-journal.ts";
import type { WorkerAsyncStream, WorkerWasmBackend } from "../src/worker/runtime.ts";

function createSignal<T = void>() {
  let resolve!: (value: T) => void;
  const promise = new Promise<T>((r) => {
    resolve = r;
  });
  return { promise, resolve };
}

function createMockStream<T>(): WorkerAsyncStream<T> & {
  push: (item: T) => void;
  close: () => void;
} {
  const queue: T[] = [];
  const waiters: Array<(result: IteratorResult<T>) => void> = [];
  let closed = false;
  return {
    push(item: T) {
      if (closed) return;
      const waiter = waiters.shift();
      if (waiter) waiter({ value: item, done: false });
      else queue.push(item);
    },
    close() {
      if (closed) return;
      closed = true;
      while (waiters.length > 0) {
        waiters.shift()!({ value: undefined as unknown as T, done: true });
      }
    },
    cancel() {
      this.close();
    },
    [Symbol.asyncIterator]() {
      return {
        next(): Promise<IteratorResult<T>> {
          if (queue.length > 0) return Promise.resolve({ value: queue.shift()!, done: false });
          if (closed) return Promise.resolve({ value: undefined as unknown as T, done: true });
          return new Promise((resolve) => waiters.push(resolve));
        },
      };
    },
  };
}

function makeMediaStageJson(
  paneId: string,
  mediaGeneration: number | string,
  positionMs: number,
  playbackState: "paused" | "playing" = "paused",
): string {
  return JSON.stringify({
    pane_id: paneId,
    media_generation: mediaGeneration,
    current_target: null,
    group_index: null,
    member_index: null,
    playback_state: playbackState,
    playback_intent: playbackState === "playing" ? "play" : "pause",
    position_ms: positionMs,
    target_position_ms: positionMs,
    explicit_seek_epoch: 0,
    volume: 1,
    user_muted: false,
    audio_owner: true,
    effective_muted: false,
    last_rendered_frame_generation: null,
    has_prev_page: false,
    has_next_page: false,
    loading_boundary: false,
    close_phase: { phase: "idle" },
  });
}

async function waitUntil(pred: () => boolean, label: string, maxTurns = 50): Promise<void> {
  for (let i = 0; i < maxTurns; i += 1) {
    if (pred()) return;
    await Bun.sleep(5);
  }
  throw new Error(`Timed out waiting for condition: ${label}`);
}

function createMediaCoordinatorHarness(opts: {
  readonly initialMediaJson: string;
  readonly onDispatchMediaStage?: (paneId: string, intentJson: string) => Promise<string>;
}) {
  const mediaPaneId = "media-repro-1";
  const mediaStream = createMockStream<string>();
  const wsStream = createMockStream<string>();
  const connStream = createMockStream<string>();
  const acStream = createMockStream<string>();
  const thumbsStream = createMockStream<string>();
  const thumbsPendingStream = createMockStream<string>();
  const viewStream = createMockStream<string>();
  const inspStream = createMockStream<string>();

  let latestMediaJson = opts.initialMediaJson;

  const connSnap: ConnectionSnapshot = {
    node_id: "web-repro",
    workspace_id: "ws-repro",
    route_generation: 1,
    phase: "connected",
    capabilities: {
      local_library: true,
      local_management: false,
      remote_media: false,
      remote_management: false,
      search_ready: true,
    },
    capability_ceiling: {
      local_library: true,
      local_management: false,
      remote_media: false,
      remote_management: false,
      search_ready: true,
    },
    remote_confirmed_watermark: null,
    sync_commits: {},
    reconciling_commands: [],
    last_error: null,
    closed: false,
  };

  const wsSnap: WorkspaceSnapshot = {
    workspace_id: "ws-repro",
    active_tab_id: "tab-split",
    active_fixed_entry: null,
    focused_pane_id: mediaPaneId,
    active_audio_pane_id: mediaPaneId,
    icon_only_tabs: [],
    normal_tabs: ["tab-split"],
    unpinned_tabs: [],
    fixed_bottom: [],
    tabs: {
      "tab-split": {
        tab_id: "tab-split",
        title: "Split",
        pin_state: "normal",
        kind: { kind: "independent", view_id: "recent_imports" },
        root: {
          node: "split",
          split_id: "split-1",
          axis: "horizontal",
          ratio: 0.4,
          first: {
            node: "leaf",
            pane_id: "pane-view-1",
            kind: {
              kind: "view",
              session_id: "vs-1",
              context: { view_id: "recent_imports", layout: "list" },
            },
          },
          second: {
            node: "leaf",
            pane_id: mediaPaneId,
            kind: {
              kind: "media",
              binding: null,
              position_ms: 0,
              is_playing: false,
              was_playing_before_leave: false,
              player_pinned: false,
              volume: 1,
              user_muted: false,
            },
          },
        },
      },
    },
    closed: false,
  };

  const viewSnap: ViewSessionSnapshot = {
    session_id: "vs-1",
    view_id: "recent_imports",
    title: "Recent",
    source_kind: "works",
    generation: 1,
    revision: 1,
    phase: { phase: "ready" },
    capabilities: {
      can_search: true,
      can_rate: true,
      can_edit_view: true,
      can_rerandomize: false,
      supported_layouts: ["list"],
    },
    layout: "list",
    sections: [],
    rows: [],
    selection: null,
    anchor: null,
    has_previous: false,
    has_next: false,
    resident_page_count: 1,
    total_rows: 0,
    pending_actions: [],
    search: { is_active: false, input_expanded: false, query_text: "", readiness: "ready" },
    column_navigator: null,
    list_columns: {
      is_compact: false,
      show_sticky_header: true,
      available_width: 800,
      min_wide_width: 500,
      visible_columns: [],
      overflow_to_inspector: [],
    },
  };

  const inspSnap: InspectorSnapshot = {
    generation: 1,
    phase: { phase: "empty" },
    target: null,
    detail: null,
    can_preview: true,
    can_rate: true,
  };

  const acSnap: ActionCenterSnapshot = {
    commands: {},
    active_by_entity: {},
    unresolved_count: 0,
    latest_undo: null,
    closed: false,
  };

  const thumbSnap = { viewport_id: "coord", generation: 1, ready_leases: [], pending_work: [] };

  const backend: WorkerWasmBackend = {
    openLibrary: async () => ({
      library: {
        beginClose: () => {},
        close: async () => ({ clean: true, errors: [], mediaDrained: true, clientLocalDrained: true }),
      },
      app: {
        openCoordinator: () => ({
          snapshotJson: () =>
            JSON.stringify({
              active_view_pane_ids: ["pane-view-1"],
              active_media_pane_ids: [mediaPaneId],
              active_inspector_pane_ids: ["pane-view-1"],
              closed: false,
            }),
          workspaceSnapshotJson: () => JSON.stringify(wsSnap),
          workspaceStatesJson: () => wsStream,
          dispatchWorkspaceJson: async () => JSON.stringify(wsSnap),
          connectionSnapshotJson: () => JSON.stringify(connSnap),
          connectionStatesJson: () => connStream,
          dispatchConnectionJson: async () => JSON.stringify(connSnap),
          actionCenterSnapshotJson: () => JSON.stringify(acSnap),
          actionCenterStatesJson: () => acStream,
          dispatchActionJson: async () => JSON.stringify(acSnap),
          thumbnailsSnapshotJson: () => JSON.stringify(thumbSnap),
          thumbnailsStatesJson: () => thumbsStream,
          dispatchThumbnailsJson: async () => JSON.stringify(thumbSnap),
          thumbnailsPendingWorkJson: () => "[]",
          thumbnailsPendingUpdatesJson: () => thumbsPendingStream,
          completeThumbnailWorkJson: async () => JSON.stringify(thumbSnap),
          acknowledgeThumbnailBatch: () => 0,
          viewSnapshotJson: () => JSON.stringify(viewSnap),
          viewRowUpdates: () => ({
            async *[Symbol.asyncIterator]() {
              yield {
                sessionId: "vs-1",
                base: null,
                lists: [],
                snapshot: { revision: 1n, generation: 1n, json: JSON.stringify(viewSnap) },
              };
            },
          }),
          viewStatesJson: () => viewStream,
          dispatchViewJson: async () => JSON.stringify(viewSnap),
          mediaStageSnapshotJson: () => latestMediaJson,
          mediaStageStatesJson: () => mediaStream,
          dispatchMediaStageJson: async (paneId: string, intentJson: string) => {
            if (opts.onDispatchMediaStage) {
              return opts.onDispatchMediaStage(paneId, intentJson);
            }
            return latestMediaJson;
          },
          activeMediaForPane: () => null,
          mediaStagePendingWorkJson: () => "[]",
          completeMediaStageWorkJson: async () => latestMediaJson,
          acknowledgeMediaStageWork: () => true,
          inspectorSnapshotJson: () => JSON.stringify(inspSnap),
          inspectorStatesJson: () => inspStream,
          dispatchInspectorJson: async () => JSON.stringify(inspSnap),
          reconcilePanesJson: async () =>
            JSON.stringify({
              spawned_view_panes: ["pane-view-1"],
              spawned_media_panes: [mediaPaneId],
              spawned_inspector_panes: ["pane-view-1"],
              retired_view_panes: [],
              retired_media_panes: [],
              retired_inspector_panes: [],
              retirement_errors: [],
            }),
          openMediaFromViewJson: async () => mediaPaneId,
          resolveWorkRatingContextJson: () => null,
          reportPaneThumbnailRange: async () => {},
          close: async () => {
            wsStream.close();
            connStream.close();
            acStream.close();
            thumbsStream.close();
            thumbsPendingStream.close();
            viewStream.close();
            mediaStream.close();
            inspStream.close();
            return { clean: true, errors: [] };
          },
        }),
        listViewsJson: async () => JSON.stringify({ builtin: [], persisted: [] }),
        close: async () => ({ clean: true, errors: [] }),
      } as unknown as Awaited<ReturnType<WorkerWasmBackend["openLibrary"]>>["app"],
    }),
    releaseReference: () => {},
    closeWasmRuntime: async () => {},
  };

  const { transport } = createInMemoryWorkerTransport(backend, {
    storagePort: createMemoryUiStoragePort(),
  });
  const client = new TroveUiWorkerClient(transport);

  return {
    mediaPaneId,
    client,
    pushMedia(json: string) {
      latestMediaJson = json;
      mediaStream.push(json);
    },
  };
}

describe("W0B baseline convergence repros (Web)", () => {
  it.failing(
    "repro 1 (web): same-generation arrival-order bug (0 -> 300 -> late 100) must not regress media position",
    async () => {
      const dispatchEntered = createSignal();
      const releaseDelayedReply = createSignal<string>();

      const harness = createMediaCoordinatorHarness({
        initialMediaJson: makeMediaStageJson("media-repro-1", 3, 0, "paused"),
        onDispatchMediaStage: async () => {
          dispatchEntered.resolve();
          return releaseDelayedReply.promise;
        },
      });

      try {
        await harness.client.connect({
          mode: "opfs_local",
          workspaceId: "ws-repro",
          storageKey: "k-repro-1",
          create: true,
        });
        await harness.client.openMediaStage(harness.mediaPaneId);

        const stageStore = harness.client.getMediaStageStore(harness.mediaPaneId);
        await waitUntil(
          () => stageStore.getSnapshot().media_generation === 3 && stageStore.getSnapshot().position_ms === 0,
          "initial gen=3 position_ms=0",
        );

        // Start a play dispatch whose RPC reply (older same-generation position 100 ms) is delayed.
        const dispatchPromise = harness.client.dispatchMediaStage(harness.mediaPaneId, { kind: "play" });
        await dispatchEntered.promise;

        // Meanwhile, the stream delivers a newer same-generation update at 300 ms.
        harness.pushMedia(makeMediaStageJson(harness.mediaPaneId, 3, 300, "playing"));
        await waitUntil(
          () => stageStore.getSnapshot().position_ms === 300,
          "streamed gen=3 position_ms=300",
        );

        // Now deliver the stale in-flight dispatch reply carrying position 100 ms.
        releaseDelayedReply.resolve(makeMediaStageJson(harness.mediaPaneId, 3, 100, "playing"));
        await dispatchPromise;
        await Bun.sleep(10);

        // Target invariant: authoritative Rust ordering MUST keep 300 ms and reject the stale 100 ms reply.
        // Baseline defect (`runtime.ts:4231`): arrival-order `++revision` (2 -> 3 -> 4) regresses to 100!
        expect(stageStore.getSnapshot().position_ms).toBe(300);
      } finally {
        await harness.client.close();
      }
    },
  );

  it.failing(
    "repro 5a (web): activity-bridge mapWireJobToRustRow must match Rust native pending + targets=0 semantics",
    () => {
      const mapped = mapWireJobToRustRow(
        {
          command_id: "cmd-pending-zero-targets",
          workspace_id: "ws-repro",
          provider_id: "provider-a",
          state: "pending",
          targets: 0,
          can_retry: true,
        },
        "node-remote",
        "ws-repro",
      );

      expect(mapped).not.toBeNull();
      // Target invariant (Rust native `driver/management.rs:1260-1305`):
      // - plain `pending` does NOT infer `waiting_reason: "queued"` -> must be `"none"`.
      // - before first targets page load, even with `targets === 0`, `has_more_targets` must be `true`.
      // Baseline defect (`activity-bridge.ts:997,1043`): returns `"queued"` and `false`!
      expect({
        waiting_reason: mapped!.row.progress.waiting_reason,
        has_more_targets: mapped!.row.has_more_targets,
      }).toEqual({
        waiting_reason: "none",
        has_more_targets: true,
      });
    },
  );

  it.failing(
    "repro 5b (web): runtime extractJsonGeneration must not corrupt > 2^53 u64 (9007199254740993 -> 9007199254740992)",
    async () => {
      const TWO_POW_53_PLUS_1 = "9007199254740993";
      const TWO_POW_53 = "9007199254740992";

      const harness = createMediaCoordinatorHarness({
        initialMediaJson: makeMediaStageJson("media-repro-1", TWO_POW_53_PLUS_1, 500, "playing"),
      });

      try {
        await harness.client.connect({
          mode: "opfs_local",
          workspaceId: "ws-repro",
          storageKey: "k-repro-5b",
          create: true,
        });
        await harness.client.openMediaStage(harness.mediaPaneId);

        const stageStore = harness.client.getMediaStageStore(harness.mediaPaneId);
        await waitUntil(
          () => stageStore.getSnapshot().position_ms === 500,
          "initial gen=2^53+1 position_ms=500",
        );

        // Push a stale OLDER generation (`2^53 < 2^53 + 1`) with an outdated position (111 ms).
        // Baseline defect (`runtime.ts:542`): `BigInt(Number("9007199254740993") || 0)` rounds
        // `9007199254740993` down to `9007199254740992n`, so `tryPublishRustEnvelope` fails to see
        // that `2^53 < 2^53 + 1` and allows the stale generation to clobber position 500 -> 111!
        harness.pushMedia(makeMediaStageJson(harness.mediaPaneId, TWO_POW_53, 111, "paused"));
        await Bun.sleep(20);

        const finalSnap = stageStore.getSnapshot() as MediaStageSnapshot & {
          readonly media_generation: number | string;
        };
        expect(finalSnap.position_ms).toBe(500);
        expect(String(finalSnap.media_generation)).toBe(TWO_POW_53_PLUS_1);
      } finally {
        await harness.client.close();
      }
    },
  );
});
