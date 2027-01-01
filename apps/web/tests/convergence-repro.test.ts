/**
 * Convergence regression tests for Web single-root `TroveUiCoordinatorHandle` cutover.
 *
 * Every former `it.failing` W0B baseline repro is now a permanent passing `it(...)`
 * regression guard proving:
 * 1. Ordered `UiSnapshotEnvelope` streams reject delayed/lower-revision replies and
 *    never regress same-generation state (`0 -> 300 -> late 100` stays `300`).
 * 2. Web management (Activity, Subscriptions, Routes) connects directly to Rust
 *    `openPortableManagementBrowserFetch`, unwrapping `UiSnapshotEnvelope` frames from
 *    `statesJson()` without any JS `activity-bridge.ts` re-mapping.
 * 3. Lossless `U64String` / `BigInt` ordering preserves `u64 > 2^53` (`9007199254740993`
 *    vs `9007199254740992`) across Worker <-> Main thread.
 * 4. Full 4-tuple `(instance_id, session_id, generation, task_id)` host-work settlement
 *    works end-to-end for `WorkspaceWork`, `MediaStageWork`, and two-phase `ThumbnailWork`
 *    (`acknowledgeThumbnailBatch`), while dropping stale `instance_id` frames.
 */

import { describe, expect, it } from "bun:test";
import type {
  ActionCenterSnapshot,
  ActivitySnapshot,
  ConnectionSnapshot,
  InspectorSnapshot,
  MediaStageSnapshot,
  RouteOpsSnapshot,
  SubscriptionOpsSnapshot,
  ViewSessionSnapshot,
  WorkspaceSnapshot,
} from "@trove/panels";
import { createInMemoryWorkerTransport, TroveUiWorkerClient } from "../src/worker/client.ts";
import type { HostTaskRef } from "../src/worker/protocol.ts";
import type {
  WorkerAsyncStream,
  WorkerSnapshotEnvelope,
  WorkerTaskRef,
  WorkerWasmBackend,
} from "../src/worker/runtime.ts";
import { encodeEnvelopeJson, makeDecisionJson, makeEnvelope } from "./coordinator-fixture.ts";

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
  mediaGeneration: string,
  positionMs: number,
  playbackState: "paused" | "playing" = "paused",
  pendingWork: unknown[] = [],
): string {
  return JSON.stringify({
    pane_id: paneId,
    open_id: "test-open",
    media_generation: mediaGeneration,
    current_target: null,
    group_index: null,
    member_index: null,
    playback_state: { state: playbackState },
    playback_intent: playbackState,
    position_ms: positionMs,
    restore_pending_position_ms: null,
    position_is_explicit: false,
    duration_ms: null,
    volume: 1,
    user_muted: false,
    audio_owner: true,
    effective_muted: false,
    last_rendered_frame_generation: null,
    boundary_notice: null,
    has_prev_page: false,
    has_next_page: false,
    loading_boundary: false,
    close_phase: { phase: "idle" },
    pending_work: pendingWork,
  });
}

async function waitUntil(pred: () => boolean, label: string, maxTurns = 50): Promise<void> {
  for (let i = 0; i < maxTurns; i += 1) {
    if (pred()) return;
    await Bun.sleep(5);
  }
  throw new Error(`Timed out waiting for condition: ${label}`);
}

function createSingleRootHarness(opts: {
  readonly initialMediaJson: string;
  readonly initialMediaGeneration: bigint;
  readonly onDispatchMediaStage?: (paneId: string, intentJson: string, mediaInstanceId: string) => Promise<string>;
  readonly portableBrowserFetch?: WorkerWasmBackend["openLibrary"] extends (...args: never[]) => Promise<infer B>
    ? B extends { readonly app: infer A }
      ? A extends { readonly openPortableManagementBrowserFetch?: infer F }
        ? F
        : never
      : never
    : never;
}) {
  const mediaPaneId = "media-repro-1";
  const connId = crypto.randomUUID();
  const wsId = crypto.randomUUID();
  const acId = crypto.randomUUID();
  const thumbId = crypto.randomUUID();
  const viewId = crypto.randomUUID();
  const mediaId = crypto.randomUUID();
  const inspId = crypto.randomUUID();

  const mediaStream = createMockStream<string>();
  const wsStream = createMockStream<string>();
  const wsPendingStream = createMockStream<string>();
  const connStream = createMockStream<string>();
  const acStream = createMockStream<string>();
  const thumbsStream = createMockStream<string>();
  const thumbsPendingStream = createMockStream<string>();
  const viewStream = createMockStream<string>();
  const inspStream = createMockStream<string>();

  const completedWorkspaceTasks: Array<{ task: WorkerTaskRef; reply: Record<string, unknown> }> = [];
  const completedMediaTasks: Array<{ paneId: string; task: WorkerTaskRef; reply: Record<string, unknown> }> = [];
  const completedThumbTasks: Array<{ task: WorkerTaskRef; reply: Record<string, unknown> }> = [];
  const ackedThumbBatches: WorkerTaskRef[][] = [];

  let workspacePendingJson = "[]";
  let mediaPendingJson = "[]";
  let thumbsPendingJson = "[]";

  const connSnap: ConnectionSnapshot = {
    node_id: "web-repro",
    workspace_id: "ws-repro",
    route_generation: "1",
    phase: "connected",
    capabilities: {
      local_library: true,
      local_management: false,
      remote_media: true,
      remote_management: true,
      search_ready: true,
    },
    capability_ceiling: {
      local_library: true,
      local_management: false,
      remote_media: true,
      remote_management: true,
      search_ready: true,
    },
    remote_confirmed_watermark: null,
    sync_commits: {},
    reconciling_commands: [],
    last_error: null,
    closed: false,
  };
  let connEnv = makeEnvelope(JSON.stringify(connSnap), { instanceId: connId, revision: 1n, generation: 1n });
  connStream.push(encodeEnvelopeJson(connEnv));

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
          id: "split-1",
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
  let wsEnv = makeEnvelope(JSON.stringify(wsSnap), { instanceId: wsId, revision: 1n });
  wsStream.push(encodeEnvelopeJson(wsEnv));

  const viewSnap: ViewSessionSnapshot = {
    session_id: "vs-1",
    view_id: "recent_imports",
    title: "Recent",
    source_kind: "works",
    generation: "1",
    revision: "1",
    read_version: null,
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
    refresh_notice: null,
    search: { is_active: false, input_expanded: false, query_text: "", readiness: "ready", restore_context: null },
    column_navigator: null,
    list_columns: {
      is_compact: false,
      show_sticky_header: true,
      available_width: 800,
      min_wide_width: 500,
      visible_columns: [],
      overflow_to_inspector: [],
    },
    resolved_media: null,
    media_error: null,
  };
  const viewEnv = makeEnvelope(JSON.stringify(viewSnap), { instanceId: viewId, revision: 1n, generation: 1n });

  const inspSnap: InspectorSnapshot = {
    generation: "1",
    phase: { phase: "empty" },
    target: null,
    detail: null,
    can_preview: true,
    can_rate: true,
    rating_disabled_reason: null,
  };
  const inspEnv = makeEnvelope(JSON.stringify(inspSnap), { instanceId: inspId, revision: 1n, generation: 1n });
  inspStream.push(encodeEnvelopeJson(inspEnv));

  const acSnap: ActionCenterSnapshot = {
    commands: {},
    active_by_entity: {},
    unresolved_count: 0,
    latest_undo: null,
    closed: false,
  };
  const acEnv = makeEnvelope(JSON.stringify(acSnap), { instanceId: acId, revision: 1n });
  acStream.push(encodeEnvelopeJson(acEnv));

  const thumbSnap = { viewport_id: "coord", generation: "1", ready_leases: [] };
  const thumbEnv = makeEnvelope(JSON.stringify(thumbSnap), { instanceId: thumbId, revision: 1n, generation: 1n });
  thumbsStream.push(encodeEnvelopeJson(thumbEnv));

  let mediaEnv = makeEnvelope(opts.initialMediaJson, {
    instanceId: mediaId,
    revision: 1n,
    generation: opts.initialMediaGeneration,
  });
  mediaStream.push(encodeEnvelopeJson(mediaEnv));

  const backend: WorkerWasmBackend = {
    openLibrary: async () => ({
      library: {
        beginClose: () => {},
        close: async () => ({ clean: true, errors: [], mediaDrained: true, clientLocalDrained: true }),
      },
      app: {
        openCoordinator: async () => ({
          snapshotJson: () =>
            JSON.stringify({
              active_view_pane_ids: ["pane-view-1"],
              active_media_pane_ids: [mediaPaneId],
              active_inspector_pane_ids: ["pane-view-1"],
              closed: false,
            }),
          workspaceInstanceId: () => wsId,
          workspaceSnapshotEnvelope: () => wsEnv,
          workspaceSnapshotJson: () => wsEnv.json,
          workspaceStatesJson: () => wsStream,
          workspacePendingWorkJson: () => workspacePendingJson,
          workspacePendingUpdatesJson: () => wsPendingStream,
          completeWorkspaceWorkJson: async (task, replyJson) => {
            completedWorkspaceTasks.push({ task, reply: JSON.parse(replyJson) });
            workspacePendingJson = "[]";
            return makeDecisionJson(wsEnv);
          },
          acknowledgeWorkspaceWork: () => true,
          dispatchWorkspaceJson: async () => makeDecisionJson(wsEnv),
          connectionInstanceId: () => connId,
          connectionSnapshotEnvelope: () => connEnv,
          connectionSnapshotJson: () => connEnv.json,
          connectionStatesJson: () => connStream,
          dispatchConnectionJson: async () => {
            connEnv = makeEnvelope(connEnv.json, { instanceId: connId, revision: connEnv.revision + 1n, generation: 1n });
            connStream.push(encodeEnvelopeJson(connEnv));
            return makeDecisionJson(connEnv);
          },
          actionCenterInstanceId: () => acId,
          actionCenterSnapshotEnvelope: () => acEnv,
          actionCenterSnapshotJson: () => acEnv.json,
          actionCenterStatesJson: () => acStream,
          dispatchActionJson: async () => makeDecisionJson(acEnv),
          thumbnailsInstanceId: () => thumbId,
          thumbnailsSnapshotEnvelope: () => thumbEnv,
          thumbnailsSnapshotJson: () => thumbEnv.json,
          thumbnailsStatesJson: () => thumbsStream,
          dispatchThumbnailsJson: async () => makeDecisionJson(thumbEnv),
          thumbnailsPendingWorkJson: () => thumbsPendingJson,
          thumbnailsPendingUpdatesJson: () => thumbsPendingStream,
          completeThumbnailWorkJson: async (task, replyJson) => {
            completedThumbTasks.push({ task, reply: JSON.parse(replyJson) });
            thumbsPendingJson = "[]";
            return makeDecisionJson(thumbEnv);
          },
          acknowledgeThumbnailBatch: (tasks) => {
            ackedThumbBatches.push(tasks);
            return tasks.length;
          },
          viewPaneInstanceId: () => viewId,
          viewSnapshotEnvelope: () => viewEnv,
          viewSnapshotJson: () => viewEnv.json,
          viewRowUpdates: () => ({
            async *[Symbol.asyncIterator]() {
              yield { sessionId: "vs-1", base: null, lists: [], snapshot: viewEnv };
            },
          }),
          viewStatesJson: () => viewStream,
          dispatchViewJson: async () => makeDecisionJson(viewEnv),
          mediaStageInstanceId: () => mediaId,
          mediaStageSnapshotEnvelope: () => mediaEnv,
          mediaStageSnapshotJson: () => mediaEnv.json,
          mediaStageStatesJson: () => mediaStream,
          dispatchMediaStageJson: async (paneId, intentJson) => {
            if (opts.onDispatchMediaStage) return opts.onDispatchMediaStage(paneId, intentJson, mediaId);
            return makeDecisionJson(mediaEnv);
          },
          activeMediaForPane: () => null,
          mediaStagePendingWorkJson: () => mediaPendingJson,
          completeMediaStageWorkJson: async (paneId, task, replyJson) => {
            completedMediaTasks.push({ paneId, task, reply: JSON.parse(replyJson) });
            mediaPendingJson = "[]";
            return makeDecisionJson(mediaEnv);
          },
          acknowledgeMediaStageWork: () => true,
          inspectorPaneInstanceId: () => inspId,
          inspectorSnapshotEnvelope: () => inspEnv,
          inspectorSnapshotJson: () => inspEnv.json,
          inspectorStatesJson: () => inspStream,
          dispatchInspectorJson: async () => makeDecisionJson(inspEnv),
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
            wsPendingStream.close();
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
        ...(opts.portableBrowserFetch ? { openPortableManagementBrowserFetch: opts.portableBrowserFetch } : {}),
        openViewEditor: async () => {
          throw new Error("unused");
        },
        listViewsJson: async () => JSON.stringify({ builtin: [], persisted: [] }),
        close: async () => ({ clean: true, errors: [] }),
      },
    }),
    releaseReference: () => {},
    closeWasmRuntime: async () => {},
  };

  const { transport } = createInMemoryWorkerTransport(backend);
  const client = new TroveUiWorkerClient(transport);

  return {
    mediaPaneId,
    mediaId,
    wsId,
    thumbId,
    client,
    completedWorkspaceTasks,
    completedMediaTasks,
    completedThumbTasks,
    ackedThumbBatches,
    pushMediaEnvelope(env: WorkerSnapshotEnvelope) {
      mediaEnv = env;
      mediaStream.push(encodeEnvelopeJson(env));
    },
    pushWorkspacePending(json: string) {
      workspacePendingJson = json;
      wsPendingStream.push('{"kind":"update"}');
    },
    pushMediaPending(json: string, env: WorkerSnapshotEnvelope) {
      mediaPendingJson = json;
      mediaEnv = env;
      mediaStream.push(encodeEnvelopeJson(env));
    },
    pushThumbPending(json: string) {
      thumbsPendingJson = json;
      thumbsPendingStream.push('{"kind":"update"}');
    },
  };
}

describe("Web single-root convergence regressions (all former W0B repros PASS)", () => {
  it("repro 1 (web): same-generation ordered stream (0 -> 300 -> late 100) never regresses media position", async () => {
    const dispatchEntered = createSignal();
    const releaseDelayedDecision = createSignal<string>();

    const harness = createSingleRootHarness({
      initialMediaJson: makeMediaStageJson("media-repro-1", "3", 0, "paused"),
      initialMediaGeneration: 3n,
      onDispatchMediaStage: async () => {
        dispatchEntered.resolve();
        return releaseDelayedDecision.promise;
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
        () => stageStore.getSnapshot().media_generation === "3" && stageStore.getSnapshot().position_ms === 0,
        "initial gen=3 position_ms=0",
      );

      // Start play dispatch whose pure UiDispatchDecision reply (older rev=2) is delayed.
      const dispatchPromise = harness.client.dispatchMediaStage(harness.mediaPaneId, { kind: "play" });
      await dispatchEntered.promise;

      // Stream delivers newer rev=3 at 300 ms.
      const rev3 = makeEnvelope(makeMediaStageJson(harness.mediaPaneId, "3", 300, "playing"), {
        instanceId: harness.mediaId,
        revision: 3n,
        generation: 3n,
      });
      harness.pushMediaEnvelope(rev3);
      await waitUntil(() => stageStore.getSnapshot().position_ms === 300, "streamed rev=3 position_ms=300");

      // Even if a stale rev=2 frame (100 ms) AND the delayed rev=2 decision arrive later, 300 ms holds!
      const staleRev2 = makeEnvelope(makeMediaStageJson(harness.mediaPaneId, "3", 100, "playing"), {
        instanceId: harness.mediaId,
        revision: 2n,
        generation: 3n,
      });
      harness.pushMediaEnvelope(staleRev2);
      releaseDelayedDecision.resolve(makeDecisionJson(staleRev2));
      await dispatchPromise;
      await Bun.sleep(10);

      expect(stageStore.getSnapshot().position_ms).toBe(300);
    } finally {
      await harness.client.close();
    }
  });

  it("repro 5a (web): management streams directly from Rust openPortableManagementBrowserFetch unwrapping UiSnapshotEnvelope", async () => {
    const mgmtInstanceId = crypto.randomUUID();
    const mgmtStream = createMockStream<string>();
    const pendingActivity: ActivitySnapshot = {
      node_id: "node-remote",
      workspace_id: "ws-repro",
      jobs: [
        {
          run_command_id: "cmd-pending-zero-targets",
          namespace: "trove",
          workspace_id: "ws-repro",
          node_id: "node-remote",
          name: "Pending Sync",
          provider_id: "provider-a",
          origin: "manual",
          durable_revision: "1",
          progress: {
            watermark: { attempt: 1, generation: 1, sequence: 1, stage_instance: 0, observation_id: "" },
            observation_status: "unobserved",
            state: "pending",
            phase: "pending",
            completed: 0,
            total_kind: "unknown",
            bytes_retried: 0,
            waiting_reason: "none",
            observation_stale: false,
            targets_known: 0,
            targets_done: 0,
            targets_final: false,
            stage_meters: [],
          },
          expanded: false,
          targets: {},
          has_more_targets: true,
          supports_pause: false,
          supports_resume: false,
          supports_cancel: true,
          supports_retry: false,
        },
      ],
      next_cursor: null,
      has_more: false,
      badge: { active_count: 1, has_error: false },
      active_observation_counts: {},
      view_this_batch: null,
      loading: false,
      last_error: null,
      availability: { available: true },
      closed: false,
    };
    const emptySubs: SubscriptionOpsSnapshot = {
      node_id: "node-remote",
      workspace_id: "ws-repro",
      groups: [],
      paid_sync_preview: null,
      last_paid_sync_receipt: null,
      in_flight_paid_sync_applies: [],
      loading_groups: false,
      last_error: null,
      closed: false,
    };
    const emptyRoutes: RouteOpsSnapshot = {
      node_id: "node-remote",
      catalog: {
        generation: "1",
        direct_enabled: true,
        active_leases: 0,
        queued_leases: 0,
        closed: false,
        candidate_pending: false,
        failure: null,
        subscriptions: [],
        nodes: [],
        pools: [],
      },
      provider_overrides: {},
      frozen_active_routes: {},
      refreshing_subscriptions: [],
      loading: false,
      last_error: null,
      closed: false,
    };
    const portableJson = JSON.stringify({
      node_id: "node-remote",
      workspace_id: "ws-repro",
      transport_kind: "https_connect",
      route_generation: "1",
      capabilities: {
        local_library: false,
        local_management: false,
        remote_media: true,
        remote_management: true,
        search_ready: true,
      },
      subscriptions: emptySubs,
      routes: emptyRoutes,
      activity: pendingActivity,
      closed: false,
    });
    const env1 = makeEnvelope(portableJson, { instanceId: mgmtInstanceId, revision: 1n, generation: 1n });
    mgmtStream.push(encodeEnvelopeJson(env1));

    let openedArgs: string[] | null = null;
    const harness = createSingleRootHarness({
      initialMediaJson: makeMediaStageJson("media-repro-1", "1", 0),
      initialMediaGeneration: 1n,
      portableBrowserFetch: (endpoint, nodeId, workspaceId, bearerToken, managementToken) => {
        openedArgs = [endpoint, nodeId, workspaceId, bearerToken, managementToken];
        return {
          managementInstanceId: () => mgmtInstanceId,
          snapshotEnvelope: () => env1,
          snapshotJson: () => portableJson,
          statesJson: () => mgmtStream,
          dispatchActivityJson: async () => portableJson,
          dispatchSubscriptionsJson: async () => portableJson,
          dispatchRoutesJson: async () => portableJson,
          close: async () => {
            mgmtStream.close();
            return { clean: true, errors: [] };
          },
        };
      },
    });

    try {
      await harness.client.connectHttpsRemote({
        workspaceId: "ws-repro",
        url: "https://nas.example.test:8443",
        token: "bearer-secret",
        managementToken: "mgmt-secret",
        managementNodeId: "node-remote",
        writable: true,
        managementAuthorized: true,
      });

      await waitUntil(
        () => harness.client.activityStore.getSnapshot().jobs.length === 1,
        "activity envelope unwrapped from portable.statesJson()",
      );
      expect(openedArgs).toEqual([
        "https://nas.example.test:8443",
        "node-remote",
        "ws-repro",
        "bearer-secret",
        "mgmt-secret",
      ]);

      // Push a stale mismatched instance_id frame — must be dropped!
      const rogueEnv = makeEnvelope(
        JSON.stringify({ ...JSON.parse(portableJson), activity: { ...pendingActivity, jobs: [] } }),
        { instanceId: crypto.randomUUID(), revision: 99n, generation: 1n },
      );
      mgmtStream.push(encodeEnvelopeJson(rogueEnv));
      await Bun.sleep(15);

      const job = harness.client.activityStore.getSnapshot().jobs[0]!;
      expect({
        waiting_reason: job.progress.waiting_reason,
        has_more_targets: job.has_more_targets,
      }).toEqual({
        waiting_reason: "none",
        has_more_targets: true,
      });
    } finally {
      await harness.client.close();
    }
  });

  it("repro 5b (web): lossless BigInt u64 ordering preserves > 2^53 (9007199254740993 vs 9007199254740992)", async () => {
    const TWO_POW_53_PLUS_1 = "9007199254740993";
    const TWO_POW_53 = "9007199254740992";

    const harness = createSingleRootHarness({
      initialMediaJson: makeMediaStageJson("media-repro-1", TWO_POW_53_PLUS_1, 500, "playing"),
      initialMediaGeneration: 9007199254740993n,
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

      // Push stale older generation (2^53 < 2^53 + 1) AND stale wrong instance_id; both must be dropped!
      harness.pushMediaEnvelope(
        makeEnvelope(makeMediaStageJson(harness.mediaPaneId, TWO_POW_53, 111, "paused"), {
          instanceId: harness.mediaId,
          revision: 2n,
          generation: 9007199254740992n,
        }),
      );
      harness.pushMediaEnvelope(
        makeEnvelope(makeMediaStageJson(harness.mediaPaneId, TWO_POW_53_PLUS_1, 222, "paused"), {
          instanceId: crypto.randomUUID(),
          revision: 9n,
          generation: 9007199254740993n,
        }),
      );
      await Bun.sleep(20);

      const finalSnap = stageStore.getSnapshot();
      expect(finalSnap.position_ms).toBe(500);
      expect(finalSnap.media_generation).toBe(TWO_POW_53_PLUS_1);
    } finally {
      await harness.client.close();
    }
  });

  it("repro 6 (web): settles full 4-tuple WorkspaceWork, MediaStageWork, and two-phase ThumbnailWork", async () => {
    const harness = createSingleRootHarness({
      initialMediaJson: makeMediaStageJson("media-repro-1", "9007199254740993", 100, "playing"),
      initialMediaGeneration: 9007199254740993n,
    });

    const receivedFacts: Array<{ domain: string; kind: string; task?: HostTaskRef }> = [];
    harness.client.onFact((fact) => {
      const payload = (fact.payload ?? {}) as { paneId?: string; task?: HostTaskRef; generation?: string };
      receivedFacts.push({ domain: fact.domain, kind: fact.kind, ...(payload.task ? { task: payload.task } : {}) });
      if (fact.domain === "workspace" && fact.kind === "mute_audio_pane" && payload.task) {
        void harness.client.settleWorkspaceWork(payload.task, {
          kind: "directive_completed",
          directive_kind: "mute_audio_pane",
          target: payload.paneId ?? harness.mediaPaneId,
          error: null,
        });
      }
      if (fact.domain === "mediaStage" && fact.kind === "retire_native_media" && payload.task) {
        void harness.client.settleMediaStageWork(payload.paneId ?? harness.mediaPaneId, payload.task, {
          kind: "native_media_retired",
          generation: payload.generation ?? "0",
          error: null,
        });
      }
    });

    try {
      await harness.client.connect({
        mode: "opfs_local",
        workspaceId: "ws-repro",
        storageKey: "k-repro-6",
        create: true,
      });

      // 1. WorkspaceWork with full 4-tuple and >2^53 task_id
      harness.pushWorkspacePending(
        JSON.stringify([
          {
            instance_id: harness.wsId,
            session_id: "workspace",
            generation: "1",
            task_id: "9007199254740995",
            work: { kind: "mute_audio_pane", pane_id: harness.mediaPaneId },
          },
        ]),
      );

      // 2. MediaStageWork with full 4-tuple and >2^53 generation
      const mediaDirective = {
        instance_id: harness.mediaId,
        session_id: harness.mediaPaneId,
        generation: "9007199254740993",
        task_id: "9007199254740997",
        work: {
          kind: "retire_native_media",
          pane_id: harness.mediaPaneId,
          generation: "9007199254740993",
        },
      };
      harness.pushMediaPending(
        JSON.stringify([mediaDirective]),
        makeEnvelope(makeMediaStageJson(harness.mediaPaneId, "9007199254740993", 100, "playing", [mediaDirective]), {
          instanceId: harness.mediaId,
          revision: 2n,
          generation: 9007199254740993n,
        }),
      );

      // 3. ThumbnailWork two-phase release_lease -> completeThumbnailWorkJson + acknowledgeThumbnailBatch
      harness.pushThumbPending(
        JSON.stringify([
          {
            instance_id: harness.thumbId,
            session_id: "thumbnails",
            generation: "1",
            task_id: "9007199254740999",
            work: {
              kind: "release_lease",
              lease_id: "lease-1",
              key: { file_hash: "sha-1", derivation_kind: "image_preview", pixel_tier: "small" },
            },
          },
        ]),
      );

      await waitUntil(
        () =>
          harness.completedWorkspaceTasks.length === 1 &&
          harness.completedMediaTasks.length === 1 &&
          harness.completedThumbTasks.length === 1 &&
          harness.ackedThumbBatches.length === 1,
        "all 4-tuple host work settled",
      );

      expect(harness.completedWorkspaceTasks[0]!.task).toEqual({
        instanceId: harness.wsId,
        sessionId: "workspace",
        generation: 1n,
        taskId: 9007199254740995n,
      });
      expect(harness.completedMediaTasks[0]!.task).toEqual({
        instanceId: harness.mediaId,
        sessionId: harness.mediaPaneId,
        generation: 9007199254740993n,
        taskId: 9007199254740997n,
      });
      expect(harness.completedMediaTasks[0]!.reply).toEqual({
        kind: "native_media_retired",
        generation: "9007199254740993",
        error: null,
      });
      expect(harness.ackedThumbBatches[0]![0]).toEqual({
        instanceId: harness.thumbId,
        sessionId: "thumbnails",
        generation: 1n,
        taskId: 9007199254740999n,
      });
    } finally {
      await harness.client.close();
    }
  });
});
