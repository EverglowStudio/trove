import { describe, expect, it } from "bun:test";
import { act, mountReact } from "../../../packages/components/tests/dom-harness.ts";
import type {
  MediaStageSnapshot,
  MediaSurfaceRenderContext,
  SubscriptionOpsSnapshot,
  U64String,
} from "@trove/panels";
import {
  createInMemoryWorkerTransport,
  formatThumbnailKey,
  TroveUiWorkerClient,
} from "../src/worker/client.ts";
import {
  createInitialActionCenterSnapshot,
  createInitialActivitySnapshot,
  createInitialConnectionSnapshot,
  createInitialInspectorSnapshot,
  createInitialMediaStageSnapshot,
  createInitialRoutesSnapshot,
  createInitialSubscriptionsSnapshot,
  createInitialViewSnapshot,
  createInitialWorkspaceSnapshot,
  type HostTaskRef,
  type ThumbnailAssetPushMessage,
  type UiWorkerTransport,
  type WorkerOutboundMessage,
  type WorkerRequest,
} from "../src/worker/protocol.ts";
import { parseTaskRefsJson } from "../src/worker/runtime-envelope.ts";
import { CoordinatorHostWorkManager } from "../src/worker/runtime-host-work.ts";
import type {
  WorkerAsyncStream,
  WorkerCoordinatorHandle,
  WorkerLibraryMediaHandle,
  WorkerTaskRef,
  WorkerWasmBackend,
} from "../src/worker/runtime.ts";
import { WebAudioHandoffRegistry, WebMediaSurface } from "../src/workspace/WebMediaSurface.tsx";
import {
  encodeEnvelopeJson,
  makeDecisionJson,
  makeEnvelope,
  portableFixture,
} from "./coordinator-fixture.ts";

const U64_MAX_STR = "18446744073709551615" as U64String;
const TWO_POW_53_PLUS_1 = "9007199254740993" as U64String;

function createDeferred<T = void>() {
  let resolve!: (value: T) => void;
  let reject!: (error: unknown) => void;
  const promise = new Promise<T>((res, rej) => {
    resolve = res;
    reject = rej;
  });
  return { promise, resolve, reject };
}

function createPushStream<T>(): WorkerAsyncStream<T> & {
  push: (value: T) => void;
  close: () => void;
} {
  const queue: T[] = [];
  const waiters: Array<(r: IteratorResult<T>) => void> = [];
  let closed = false;
  return {
    push(value: T) {
      if (closed) return;
      const w = waiters.shift();
      if (w) w({ value, done: false });
      else queue.push(value);
    },
    close() {
      closed = true;
      while (waiters.length > 0) waiters.shift()!({ value: undefined, done: true });
    },
    cancel() {
      closed = true;
      while (waiters.length > 0) waiters.shift()!({ value: undefined, done: true });
    },
    [Symbol.asyncIterator]() {
      return {
        next: () => {
          if (queue.length > 0) return Promise.resolve({ value: queue.shift()!, done: false });
          if (closed) return Promise.resolve({ value: undefined, done: true });
          return new Promise<IteratorResult<T>>((resolve) => waiters.push(resolve));
        },
      };
    },
  };
}

async function waitUntil(check: () => boolean, label: string, timeoutMs = 1500): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (check()) return;
    await Bun.sleep(5);
  }
  throw new Error(`Timed out waiting for: ${label}`);
}

function makeMinimalCoordinatorHarness(opts: {
  readonly mediaPaneId?: string;
  readonly onWorkspaceComplete?: (task: WorkerTaskRef, reply: Record<string, unknown>) => void;
  readonly onMediaComplete?: (paneId: string, task: WorkerTaskRef, reply: Record<string, unknown>) => void;
  readonly onThumbComplete?: (task: WorkerTaskRef, reply: Record<string, unknown>) => Promise<void> | void;
  readonly onThumbAck?: (tasks: WorkerTaskRef[]) => number;
  readonly onActiveMediaForInstance?: (
    paneId: string,
    expectedInstanceId: string,
    expectedMediaGeneration: bigint,
  ) => WorkerLibraryMediaHandle | null;
  readonly onOpenMediaTarget?: (target: unknown) => Promise<WorkerLibraryMediaHandle>;
  readonly onClose?: (controls: {
    wsPendingStream: ReturnType<typeof createPushStream<string>>;
    mediaPendingStream: ReturnType<typeof createPushStream<string>>;
    thumbPendingStream: ReturnType<typeof createPushStream<string>>;
  }) => Promise<void>;
  readonly portable?: ReturnType<typeof portableFixture>;
} = {}) {
  const mediaPaneId = opts.mediaPaneId ?? "media-1";
  const connId = crypto.randomUUID();
  const wsId = crypto.randomUUID();
  const acId = crypto.randomUUID();
  const thumbId = crypto.randomUUID();
  const viewId = crypto.randomUUID();
  const inspId = crypto.randomUUID();
  const mediaId = crypto.randomUUID();

  let connEnv = makeEnvelope(
    JSON.stringify({
      ...createInitialConnectionSnapshot("web-worker", "ws-pi"),
      phase: "connected",
      capabilities: {
        local_library: true,
        local_management: false,
        remote_media: true,
        remote_management: true,
        search_ready: true,
      },
    }),
    { instanceId: connId, revision: 1n, generation: 1n },
  );
  const wsSnap = createInitialWorkspaceSnapshot("ws-pi");
  const wsEnv = makeEnvelope(JSON.stringify(wsSnap), { instanceId: wsId, revision: 1n, generation: 1n });
  const acEnv = makeEnvelope(JSON.stringify(createInitialActionCenterSnapshot()), { instanceId: acId, revision: 1n });
  const thumbEnv = makeEnvelope(JSON.stringify({ viewport_id: "web-main", generation: "1", ready_leases: [] }), {
    instanceId: thumbId,
    revision: 1n,
    generation: 1n,
  });
  const viewEnv = makeEnvelope(
    JSON.stringify({ ...createInitialViewSnapshot("vs-1", "recent_imports"), phase: { phase: "ready" } }),
    { instanceId: viewId, revision: 1n, generation: 1n },
  );
  const inspEnv = makeEnvelope(JSON.stringify(createInitialInspectorSnapshot()), { instanceId: inspId, revision: 1n });
  let mediaEnv = makeEnvelope(JSON.stringify(createInitialMediaStageSnapshot(mediaPaneId)), {
    instanceId: mediaId,
    revision: 1n,
    generation: 1n,
  });

  const connStream = createPushStream<string>();
  const wsStream = createPushStream<string>();
  const wsPendingStream = createPushStream<string>();
  const acStream = createPushStream<string>();
  const thumbStream = createPushStream<string>();
  const thumbPendingStream = createPushStream<string>();
  const mediaStream = createPushStream<string>();
  const mediaPendingStream = createPushStream<string>();
  const inspStream = createPushStream<string>();
  connStream.push(encodeEnvelopeJson(connEnv));
  wsStream.push(encodeEnvelopeJson(wsEnv));
  acStream.push(encodeEnvelopeJson(acEnv));
  thumbStream.push(encodeEnvelopeJson(thumbEnv));
  mediaStream.push(encodeEnvelopeJson(mediaEnv));
  inspStream.push(encodeEnvelopeJson(inspEnv));

  let wsPendingJson = "[]";
  let mediaPendingJson = "[]";
  let thumbPendingJson = "[]";

  const coord: WorkerCoordinatorHandle = {
    snapshotJson: () =>
      JSON.stringify({
        active_view_pane_ids: ["pane-1"],
        active_media_pane_ids: [mediaPaneId],
        active_inspector_pane_ids: ["pane-1"],
        closed: false,
      }),
    connectionInstanceId: () => connId,
    connectionSnapshotEnvelope: () => connEnv,
    connectionSnapshotJson: () => connEnv.json,
    connectionStatesJson: () => connStream,
    dispatchConnectionJson: async () => {
      connEnv = makeEnvelope(connEnv.json, { instanceId: connId, revision: connEnv.revision + 1n, generation: 1n });
      connStream.push(encodeEnvelopeJson(connEnv));
      return makeDecisionJson(connEnv);
    },
    workspaceInstanceId: () => wsId,
    workspaceSnapshotEnvelope: () => wsEnv,
    workspaceSnapshotJson: () => wsEnv.json,
    workspaceStatesJson: () => wsStream,
    workspacePendingWorkJson: () => wsPendingJson,
    workspacePendingUpdatesJson: () => wsPendingStream,
    completeWorkspaceWorkJson: async (task, replyJson) => {
      const reply = JSON.parse(replyJson) as Record<string, unknown>;
      opts.onWorkspaceComplete?.(task, reply);
      return makeDecisionJson(wsEnv);
    },
    acknowledgeWorkspaceWork: () => true,
    dispatchWorkspaceJson: async () => makeDecisionJson(wsEnv),
    actionCenterInstanceId: () => acId,
    actionCenterSnapshotEnvelope: () => acEnv,
    actionCenterSnapshotJson: () => acEnv.json,
    actionCenterStatesJson: () => acStream,
    dispatchActionJson: async () => makeDecisionJson(acEnv),
    thumbnailsInstanceId: () => thumbId,
    thumbnailsSnapshotEnvelope: () => thumbEnv,
    thumbnailsSnapshotJson: () => thumbEnv.json,
    thumbnailsStatesJson: () => thumbStream,
    thumbnailsPendingWorkJson: () => thumbPendingJson,
    thumbnailsPendingUpdatesJson: () => thumbPendingStream,
    dispatchThumbnailsJson: async () => makeDecisionJson(thumbEnv),
    completeThumbnailWorkJson: async (task, replyJson) => {
      const reply = JSON.parse(replyJson) as Record<string, unknown>;
      await opts.onThumbComplete?.(task, reply);
      return makeDecisionJson(thumbEnv);
    },
    acknowledgeThumbnailBatch: (tasks) => (opts.onThumbAck ? opts.onThumbAck(tasks) : tasks.length),
    viewPaneInstanceId: () => viewId,
    viewSnapshotEnvelope: () => viewEnv,
    viewSnapshotJson: () => viewEnv.json,
    viewStatesJson: () => createPushStream<string>(),
    viewRowUpdates: () => ({
      async *[Symbol.asyncIterator]() {
        yield { sessionId: "vs-1", base: null, lists: [], snapshot: viewEnv };
      },
    }),
    dispatchViewJson: async () => makeDecisionJson(viewEnv),
    mediaStageInstanceId: () => mediaId,
    mediaStageSnapshotEnvelope: () => mediaEnv,
    mediaStageSnapshotJson: () => mediaEnv.json,
    mediaStageStatesJson: () => mediaStream,
    activeMediaForPane: () => null,
    ...(opts.onActiveMediaForInstance ? { activeMediaForInstance: opts.onActiveMediaForInstance } : {}),
    mediaStagePendingWorkJson: () => mediaPendingJson,
    mediaStagePendingUpdatesJson: () => mediaPendingStream,
    completeMediaStageWorkJson: async (paneId, task, replyJson) => {
      const reply = JSON.parse(replyJson) as Record<string, unknown>;
      opts.onMediaComplete?.(paneId, task, reply);
      return makeDecisionJson(mediaEnv);
    },
    acknowledgeMediaStageWork: () => true,
    dispatchMediaStageJson: async () => makeDecisionJson(mediaEnv),
    inspectorPaneInstanceId: () => inspId,
    inspectorSnapshotEnvelope: () => inspEnv,
    inspectorSnapshotJson: () => inspEnv.json,
    inspectorStatesJson: () => inspStream,
    dispatchInspectorJson: async () => makeDecisionJson(inspEnv),
    reconcilePanesJson: async () =>
      JSON.stringify({
        spawned_view_panes: ["pane-1"],
        spawned_media_panes: [mediaPaneId],
        spawned_inspector_panes: ["pane-1"],
        retired_view_panes: [],
        retired_media_panes: [],
        retired_inspector_panes: [],
      }),
    openMediaFromViewJson: async () => mediaPaneId,
    resolveWorkRatingContextJson: () => null,
    reportPaneThumbnailRange: async () => {},
    close: async () => {
      await opts.onClose?.({ wsPendingStream, mediaPendingStream, thumbPendingStream });
      connStream.close();
      wsStream.close();
      wsPendingStream.close();
      acStream.close();
      thumbStream.close();
      thumbPendingStream.close();
      mediaStream.close();
      mediaPendingStream.close();
      inspStream.close();
      return { clean: true, errors: [] };
    },
  };

  const backend: WorkerWasmBackend = {
    openLibrary: async () => ({
      library: { beginClose: () => {}, close: async () => ({ clean: true, errors: [] }) },
      app: {
        openCoordinator: async () => coord,
        openViewEditor: async () => {
          throw new Error("unused");
        },
        ...(opts.portable ? { openPortableManagementBrowserFetch: () => opts.portable! } : {}),
        ...(opts.onOpenMediaTarget ? { openMediaTarget: opts.onOpenMediaTarget } : {}),
        listViewsJson: async () => JSON.stringify({ builtin: [], persisted: [] }),
        close: async () => ({ clean: true, errors: [] }),
      },
    }),
    releaseReference: () => {},
    closeWasmRuntime: async () => {},
  };

  return {
    backend,
    coord,
    wsId,
    mediaId,
    thumbId,
    mediaPaneId,
    setWorkspacePending(list: unknown[]) {
      wsPendingJson = JSON.stringify(list);
      wsPendingStream.push('{"kind":"update"}');
    },
    setMediaPending(list: unknown[]) {
      mediaPendingJson = JSON.stringify(list);
      mediaPendingStream.push('{"kind":"update"}');
    },
    setThumbPending(list: unknown[]) {
      thumbPendingJson = JSON.stringify(list);
      thumbPendingStream.push('{"kind":"update"}');
    },
    pushMediaSnapshot(snap: MediaStageSnapshot) {
      mediaEnv = makeEnvelope(JSON.stringify(snap), {
        instanceId: mediaId,
        revision: mediaEnv.revision + 1n,
        generation: BigInt(snap.media_generation),
      });
      mediaStream.push(encodeEnvelopeJson(mediaEnv));
    },
  };
}

// ---------------------------------------------------------------------------
// P1-05: Never fabricate `all_sessions_drained` / `tab_drained`; settle only concrete directives
// ---------------------------------------------------------------------------

describe("Pi-Review P1-05 (Web): coordinator-owned drain settlement exclusivity", () => {
  it("never calls completeWorkspaceWorkJson with tab_drained or all_sessions_drained while settling concrete host directives", async () => {
    const completedWorkspace: Array<{ task: WorkerTaskRef; reply: Record<string, unknown> }> = [];
    const closeConcreteSettled = createDeferred<void>();

    const harness = makeMinimalCoordinatorHarness({
      onWorkspaceComplete: (task, reply) => {
        if (reply.kind === "tab_drained" || reply.kind === "all_sessions_drained") {
          throw { code: "permission_denied", message: "coordinator-owned drain replies cannot be settled by host" };
        }
        completedWorkspace.push({ task, reply });
        if (reply.directive_kind === "stop_audio_track") {
          closeConcreteSettled.resolve();
        }
      },
      onClose: async () => {
        harness.setWorkspacePending([
          {
            instance_id: harness.wsId,
            session_id: "workspace",
            generation: "1",
            task_id: "201",
            work: { kind: "drain_all_sessions", pane_ids: ["pane-1"], view_session_ids: ["vs-1"], media_pane_ids: [harness.mediaPaneId] },
          },
          {
            instance_id: harness.wsId,
            session_id: "workspace",
            generation: "1",
            task_id: "202",
            work: { kind: "stop_audio_track", pane_id: harness.mediaPaneId },
          },
        ]);
        await closeConcreteSettled.promise;
      },
    });

    const { transport } = createInMemoryWorkerTransport(harness.backend);
    const client = new TroveUiWorkerClient(transport);
    client.onFact((fact) => {
      if (fact.domain !== "workspace") return;
      const p = (fact.payload ?? {}) as { paneId?: string; task?: HostTaskRef };
      if ((fact.kind === "mute_audio_pane" || fact.kind === "stop_audio_track") && p.task) {
        void client.settleWorkspaceWork(p.task, {
          kind: "directive_completed",
          directive_kind: fact.kind,
          target: p.paneId ?? harness.mediaPaneId,
          error: null,
        });
      }
    });

    await client.connectOpfsLocal({ workspaceId: "ws-pi", storageKey: "k-p105" });

    harness.setWorkspacePending([
      {
        instance_id: harness.wsId,
        session_id: "workspace",
        generation: "1",
        task_id: "101",
        work: { kind: "drain_tab_resources", tab_id: "tab-1", pane_ids: ["pane-1"], view_session_ids: ["vs-1"], media_pane_ids: [] },
      },
      {
        instance_id: harness.wsId,
        session_id: "workspace",
        generation: "1",
        task_id: "102",
        work: { kind: "mute_audio_pane", pane_id: harness.mediaPaneId },
      },
    ]);

    await waitUntil(() => completedWorkspace.length === 1, "concrete mute_audio_pane settled");
    expect(completedWorkspace[0]!.task.taskId).toBe(102n);
    expect(completedWorkspace[0]!.reply.directive_kind).toBe("mute_audio_pane");

    // Direct host attempts to settle drain replies must fail closed with permission_denied.
    await expect(
      client.settleWorkspaceWork(
        { instanceId: harness.wsId, sessionId: "workspace", generation: "1", taskId: "101" },
        { kind: "tab_drained", tab_id: "tab-1" },
      ),
    ).rejects.toMatchObject({ code: "permission_denied" });
    await expect(
      client.settleWorkspaceWork(
        { instanceId: harness.wsId, sessionId: "workspace", generation: "1", taskId: "201" },
        { kind: "all_sessions_drained" },
      ),
    ).rejects.toMatchObject({ code: "permission_denied" });

    const closeReport = await client.close();
    expect(closeReport.clean).toBe(true);
    expect(completedWorkspace.map((c) => c.task.taskId)).toEqual([102n, 202n]);
    expect(
      completedWorkspace.some(
        (c) => c.reply.kind === "tab_drained" || c.reply.kind === "all_sessions_drained",
      ),
    ).toBe(false);
  });
});

// ---------------------------------------------------------------------------
// P1-06: Shared per-task execution promises, join existing waiter, token-guarded timeouts
// ---------------------------------------------------------------------------

describe("Pi-Review P1-06 (Web): shared per-task execution promises and token-guarded ack waiters", () => {
  it("joins 2 concurrent media requests on the same 4-tuple so 1 completion settles cleanly and close() never hangs", async () => {
    const emittedFacts: Array<{ kind: string; task: HostTaskRef }> = [];
    const completedMedia: Array<{ task: WorkerTaskRef; reply: Record<string, unknown> }> = [];
    const mediaSettled = createDeferred<void>();

    const harness = makeMinimalCoordinatorHarness({
      onMediaComplete: (_paneId, task, reply) => {
        completedMedia.push({ task, reply });
        harness.setMediaPending([]);
        mediaSettled.resolve();
      },
      onClose: async () => {
        // Trigger close while the SAME 4-tuple media directive is already in-flight live!
        await mediaSettled.promise;
      },
    });

    // Long ack timeout proves a leaked/overwritten waiter would hang close()!
    const { transport } = createInMemoryWorkerTransport(harness.backend, {
      mediaHostAckTimeoutMs: 5_000,
    });
    const client = new TroveUiWorkerClient(transport);
    client.onFact((fact) => {
      if (fact.domain === "mediaStage") {
        const p = (fact.payload ?? {}) as { task?: HostTaskRef };
        if (p.task) emittedFacts.push({ kind: fact.kind, task: p.task });
      }
    });

    await client.connectOpfsLocal({ workspaceId: "ws-pi", storageKey: "k-p106" });

    const directive = {
      instance_id: harness.mediaId,
      session_id: harness.mediaPaneId,
      generation: "1",
      task_id: "777",
      work: { kind: "stop_audio", pane_id: harness.mediaPaneId },
    };
    // Request #1 (live)
    harness.setMediaPending([directive]);
    await waitUntil(() => emittedFacts.length === 1, "first live media fact emitted");

    // Request #2 (overlapping live update) + Request #3 (close drain for the SAME 4-tuple)
    harness.setMediaPending([directive]);
    const closePromise = client.close();
    await Bun.sleep(15);

    // Joining the shared execution promise + waiter MUST emit only ONE fact!
    expect(emittedFacts).toHaveLength(1);

    // Send ONE completion -> settles BOTH live and close waiters cleanly without hanging!
    await client.settleMediaStageWork(harness.mediaPaneId, emittedFacts[0]!.task, {
      kind: "audio_stopped",
      error: null,
    });

    const report = await Promise.race([
      closePromise,
      Bun.sleep(500).then(() => null),
    ]);
    expect(report).not.toBeNull();
    expect(report?.clean).toBe(true);
    expect(completedMedia).toHaveLength(1);
    expect(completedMedia[0]!.reply).toEqual({ kind: "audio_stopped", error: null });
  });

  it("returns the same in-flight promise for concurrent settle calls and isolates timeout tokens across retries", async () => {
    const emitted: WorkerOutboundMessage[] = [];
    const manager = new CoordinatorHostWorkManager({
      emit: (m) => emitted.push(m),
      trackTeardown: () => {},
      syncCoordinatorPanes: async () => {},
      isClosed: () => false,
      ackTimeoutMs: 30,
    });

    let completeAttempt = 0;
    const replies: Array<Record<string, unknown>> = [];
    const coord = {
      completeMediaStageWorkJson: async (_paneId: string, _task: WorkerTaskRef, replyJson: string) => {
        completeAttempt += 1;
        replies.push(JSON.parse(replyJson) as Record<string, unknown>);
        if (completeAttempt === 1) throw new Error("transient rust error");
        return "{}";
      },
    } as unknown as WorkerCoordinatorHandle;

    const directive = {
      task: { instanceId: "inst-1", sessionId: "pane-1", generation: 1n, taskId: 11n },
      hostTask: { instanceId: "inst-1", sessionId: "pane-1", generation: "1" as U64String, taskId: "11" as U64String },
      work: { kind: "stop_audio" as const, pane_id: "pane-1" },
    };

    // 2 concurrent calls share the exact same promise and emit only 1 fact.
    const [p1] = manager.settleMediaStageDirectives(coord, "pane-1", [directive]);
    const [p2] = manager.settleMediaStageDirectives(coord, "pane-1", [directive]);
    expect(p1).toBe(p2);
    expect(emitted).toHaveLength(1);

    // Resolve attempt 1 before its 30ms timeout; completeMediaStageWorkJson throws -> remains retryable.
    expect(manager.resolveMediaAck(directive.hostTask, { kind: "audio_stopped", error: null })).toBe(true);
    await p1;
    expect(replies).toHaveLength(1);

    // Immediately re-issue attempt 2 and resolve it after 15ms; attempt 1's cleared timer must not interfere.
    const [p3] = manager.settleMediaStageDirectives(coord, "pane-1", [directive]);
    await Bun.sleep(10);
    expect(manager.resolveMediaAck(directive.hostTask, { kind: "audio_stopped", error: null })).toBe(true);
    await p3;
    expect(replies).toEqual([
      { kind: "audio_stopped", error: null },
      { kind: "audio_stopped", error: null },
    ]);
  });
});

// ---------------------------------------------------------------------------
// P1-07: Wait for active_media_generation === media_generation, pass 3-arg activeMediaForInstance, no openMediaTarget fallback
// ---------------------------------------------------------------------------

describe("Pi-Review P1-07 (Web): generation-checked activeMediaForInstance and open-receipt surface reload", () => {
  it("waits for active_media_generation === media_generation, passes (paneId, instanceId, generation), reloads on open receipt, and never falls back to app.openMediaTarget", async () => {
    const activeMediaCalls: Array<{ paneId: string; instanceId: string; generation: bigint }> = [];
    let openMediaTargetCalls = 0;
    const gen2Bytes = new Uint8Array([0x21, 0x22, 0x23, 0x24]);
    let activeReaderGen: bigint | null = null;

    const makeReader = (bytes: Uint8Array): WorkerLibraryMediaHandle => ({
      info: () => ({ size: BigInt(bytes.byteLength), mediaType: "video/mp4" }),
      media: () => ({
        snapshot: () => ({ generation: 2n }),
        reserveResource: () => ({ finish: () => {} }),
        readAt: (_g, offset, length) => {
          const slice = bytes.slice(Number(offset), Number(offset) + length);
          return {
            wait: async () => ({
              length: () => slice.byteLength,
              copyInto: (dest) => dest.set(slice, 0),
            }),
          };
        },
      }),
    });

    const harness = makeMinimalCoordinatorHarness({
      onActiveMediaForInstance: (paneId, expectedInstanceId, expectedMediaGeneration) => {
        activeMediaCalls.push({ paneId, instanceId: expectedInstanceId, generation: expectedMediaGeneration });
        if (activeReaderGen !== expectedMediaGeneration) return null;
        return makeReader(gen2Bytes);
      },
      onOpenMediaTarget: async () => {
        openMediaTargetCalls += 1;
        throw new Error("coordinator playback MUST NOT fall back to app.openMediaTarget");
      },
    });

    const { transport } = createInMemoryWorkerTransport(harness.backend);
    const client = new TroveUiWorkerClient(transport);
    await client.connectOpfsLocal({ workspaceId: "ws-pi", storageKey: "k-p107" });

    const target = {
      session_id: "vs-1",
      query_generation: "1" as U64String,
      row_id: "r-2",
      title: "Gen2 Clip",
      file_id: "f-2",
      expected_hash: "2".repeat(64),
      expected_size: gen2Bytes.byteLength,
      media_kind: "video" as const,
    };

    // Phase 1: open_target committed (media_generation=2), but open receipt NOT arrived yet (active_media_generation=1).
    const pendingSnap: MediaStageSnapshot = {
      ...createInitialMediaStageSnapshot(harness.mediaPaneId),
      media_generation: "2",
      active_media_generation: "1",
      current_target: target,
      playback_state: { state: "paused" },
      playback_intent: "paused",
    };
    harness.pushMediaSnapshot(pendingSnap);
    await waitUntil(
      () => client.getMediaStageStore(harness.mediaPaneId).getSnapshot().media_generation === "2",
      "pending gen2 snapshot delivered",
    );

    // Worker MUST refuse reads before active_media_generation matches and NEVER call app.openMediaTarget!
    await expect(client.loadMediaStageAsset(harness.mediaPaneId, "2")).rejects.toMatchObject({
      code: "unavailable",
    });
    await expect(client.readMediaStageChunk(harness.mediaPaneId, "2", 0, 4)).rejects.toMatchObject({
      code: "unavailable",
    });
    expect(openMediaTargetCalls).toBe(0);

    // Mount WebMediaSurface with pending snapshot -> MUST NOT call loadMediaAsset until active_media_generation === media_generation!
    const registry = new WebAudioHandoffRegistry();
    const surfaceLoadCalls: string[] = [];
    const buildSurface = (snap: MediaStageSnapshot) => {
      const ctx: MediaSurfaceRenderContext = {
        snapshot: snap,
        target,
        isActiveAudio: true,
        effectiveMuted: false,
        isPlaying: false,
        restorePendingPositionMs: null,
        onObservePosition: () => {},
        onObserveFrame: () => {},
        onObserveError: () => {},
        onRestorePositionSettled: () => {},
      };
      return (
        <WebMediaSurface
          ctx={ctx}
          audioRegistry={registry}
          loadMediaAsset={async (paneId, gen) => {
            surfaceLoadCalls.push(gen);
            const asset = await client.loadMediaStageAsset(paneId, gen);
            expect(Array.from(asset.bytes)).toEqual([0x21, 0x22, 0x23, 0x24]);
            return { url: `blob:gen-${gen}`, revoke: () => {} };
          }}
        />
      );
    };

    const render = mountReact(buildSurface(pendingSnap));
    try {
      await act(async () => {
        await Bun.sleep(15);
      });
      expect(surfaceLoadCalls).toEqual([]);
      expect(registry.getElement(harness.mediaPaneId)?.getAttribute("src")).toBeNull();

      // Phase 2: Matching open receipt arrives (active_media_generation === "2")!
      activeReaderGen = 2n;
      const readySnap: MediaStageSnapshot = { ...pendingSnap, active_media_generation: "2" };
      harness.pushMediaSnapshot(readySnap);
      await waitUntil(
        () => client.getMediaStageStore(harness.mediaPaneId).getSnapshot().active_media_generation === "2",
        "ready gen2 snapshot delivered",
      );

      await act(async () => {
        render.rerender(buildSurface(readySnap));
        await Bun.sleep(20);
      });
      expect(surfaceLoadCalls).toEqual(["2"]);
      expect(registry.getElement(harness.mediaPaneId)?.getAttribute("src")).toBe("blob:gen-2");
      expect(activeMediaCalls).toEqual([
        { paneId: harness.mediaPaneId, instanceId: harness.mediaId, generation: 2n },
      ]);
      expect(openMediaTargetCalls).toBe(0);
    } finally {
      render.cleanup();
      await client.close();
    }
  });
});

// ---------------------------------------------------------------------------
// P1-08: WorkPriority::AdjacentPrefetch, always send DecodeFailed on error, never starve 4+ failures
// ---------------------------------------------------------------------------

describe("Pi-Review P1-08 (Web): WorkPriority AdjacentPrefetch, typed DecodeFailed, and retryable settlement", () => {
  it("completes 6 consecutive injected decode failures with DecodeFailed, never starves max_concurrent_decodes=4, and retries transient settlement errors", async () => {
    const MAX_CONCURRENT = 4;
    const inFlight = new Set<string>();
    const pendingDirectives = new Map<string, Record<string, unknown>>();
    const observedPriorities: string[] = [];
    const completions: Array<{ taskId: bigint; reply: Record<string, unknown> }> = [];
    let transientFailureInjected = false;

    const makeThumbDirective = (idx: number) => {
      const taskId = String(500 + idx);
      return {
        instance_id: harness.thumbId,
        session_id: "thumbnails",
        generation: "1",
        task_id: taskId,
        work: {
          kind: "decode_thumbnail",
          viewport_id: "web-main",
          generation: "1",
          request: {
            key: {
              file_hash: `${idx}`.repeat(64).slice(0, 64),
              derivation_kind: "image_preview" as const,
              pixel_tier: "small" as const,
            },
            file_id: `thumb-${idx}`,
            expected_size: 8,
          },
        },
      };
    };

    const queue = [1, 2, 3, 4, 5, 6, 7, 8];
    const schedule = () => {
      while (inFlight.size < MAX_CONCURRENT && queue.length > 0) {
        const idx = queue.shift()!;
        const dir = makeThumbDirective(idx);
        inFlight.add(`thumb-${idx}`);
        pendingDirectives.set(dir.task_id, dir);
      }
      harness.setThumbPending(Array.from(pendingDirectives.values()));
    };

    const harness = makeMinimalCoordinatorHarness({
      onOpenMediaTarget: async (raw) => {
        const target = raw as { itemId: string };
        // Items 1..6 inject diverse failures (open error, reserve error, read error, empty bytes)
        if (target.itemId === "thumb-1" || target.itemId === "thumb-2") {
          throw new Error(`injected open failure for ${target.itemId}`);
        }
        if (target.itemId === "thumb-3" || target.itemId === "thumb-4") {
          return {
            info: () => ({ size: 8n, mediaType: "image/png" }),
            media: () => ({
              snapshot: () => ({ generation: 1n }),
              reserveResource: (_g, _k, _b, priority) => {
                observedPriorities.push(priority);
                if (priority !== "AdjacentPrefetch") throw new Error(`invalid priority ${priority}`);
                throw new Error(`injected reserve failure for ${target.itemId}`);
              },
              readAt: () => {
                throw new Error("should not reach readAt");
              },
            }),
          };
        }
        if (target.itemId === "thumb-5") {
          return {
            info: () => ({ size: 8n, mediaType: "image/png" }),
            media: () => ({
              snapshot: () => ({ generation: 1n }),
              reserveResource: (_g, _k, _b, priority) => {
                observedPriorities.push(priority);
                if (priority !== "AdjacentPrefetch") throw new Error(`invalid priority ${priority}`);
                return { finish: () => {} };
              },
              readAt: (_g, _o, _l, priority) => {
                observedPriorities.push(priority);
                if (priority !== "AdjacentPrefetch") throw new Error(`invalid priority ${priority}`);
                return { wait: async () => { throw new Error("injected read failure"); } };
              },
            }),
          };
        }
        if (target.itemId === "thumb-6") {
          return {
            info: () => ({ size: 0n, mediaType: "image/png" }),
            media: () => ({
              snapshot: () => ({ generation: 1n }),
              readAt: () => ({ wait: async () => ({ length: () => 0, copyInto: () => {} }) }),
            }),
          };
        }
        // Items 7 & 8 succeed strictly with `WorkPriority = "AdjacentPrefetch"`
        const payload = new Uint8Array([1, 2, 3, 4, 5, 6, 7, 8]);
        return {
          info: () => ({ size: 8n, mediaType: "image/png" }),
          media: () => ({
            snapshot: () => ({ generation: 1n }),
            reserveResource: (_g, _k, _b, priority) => {
              observedPriorities.push(priority);
              if (priority !== "AdjacentPrefetch") throw new Error(`invalid priority ${priority}`);
              return { finish: () => {} };
            },
            readAt: (_g, _o, _l, priority) => {
              observedPriorities.push(priority);
              if (priority !== "AdjacentPrefetch") throw new Error(`invalid priority ${priority}`);
              return {
                wait: async () => ({
                  length: () => payload.byteLength,
                  copyInto: (dest) => dest.set(payload, 0),
                }),
              };
            },
          }),
        };
      },
      onThumbComplete: (task, reply) => {
        // Inject 1 transient Rust completion failure on item 7 to verify it is NOT permanently marked settled!
        if (task.taskId === 507n && !transientFailureInjected) {
          transientFailureInjected = true;
          throw new Error("transient completion failure");
        }
        completions.push({ taskId: task.taskId, reply });
        const dir = pendingDirectives.get(task.taskId.toString(10)) as
          | { work?: { request?: { file_id?: string } } }
          | undefined;
        if (dir?.work?.request?.file_id) inFlight.delete(dir.work.request.file_id);
        pendingDirectives.delete(task.taskId.toString(10));
        schedule();
      },
    });

    const { transport } = createInMemoryWorkerTransport(harness.backend);
    const client = new TroveUiWorkerClient(transport);
    await client.connectOpfsLocal({ workspaceId: "ws-pi", storageKey: "k-p108" });

    schedule();
    await waitUntil(() => transientFailureInjected && completions.length >= 6, "6 failures completed and transient injected");
    // Re-trigger pending update so item 7 (which failed transiently before retirement) retries cleanly!
    harness.setThumbPending(Array.from(pendingDirectives.values()));
    await waitUntil(() => completions.length === 8, "all 8 thumbnail tasks settled");

    expect(inFlight.size).toBe(0);
    expect(observedPriorities.length).toBeGreaterThan(0);
    expect(observedPriorities.every((p) => p === "AdjacentPrefetch")).toBe(true);
    const failedReplies = completions.filter((c) => c.reply.kind === "decode_failed");
    const decodedReplies = completions.filter((c) => c.reply.kind === "decoded");
    expect(failedReplies).toHaveLength(6);
    expect(decodedReplies.map((c) => c.taskId).sort()).toEqual([507n, 508n]);

    await client.close();
  });
});

// ---------------------------------------------------------------------------
// P1-09: Full 4-tuple + leaseId main-thread validation and Worker awaits ack BEFORE Rust receipt
// ---------------------------------------------------------------------------

describe("Pi-Review P1-09 (Web): leaseId-checked thumbnail revoke and two-phase main-thread confirmation", () => {
  it("awaits main-thread ack before completing/batch-acknowledging Rust and never revokes a replacement lease on delayed release", async () => {
    const origCreate = URL.createObjectURL;
    const origRevoke = URL.revokeObjectURL;
    let urlSeq = 0;
    const revokedUrls: string[] = [];
    URL.createObjectURL = () => `blob:p109-${++urlSeq}`;
    URL.revokeObjectURL = (u: string) => revokedUrls.push(u);

    try {
      const thumbKey = {
        file_hash: "9".repeat(64),
        derivation_kind: "image_preview" as const,
        pixel_tier: "small" as const,
      };
      const thumbKeyStr = formatThumbnailKey(thumbKey);
      const events: string[] = [];
      const ackedBatches: WorkerTaskRef[][] = [];

      const harness = makeMinimalCoordinatorHarness({
        onThumbComplete: (task, reply) => {
          events.push(`complete:${task.taskId}:${reply.kind}`);
        },
        onThumbAck: (tasks) => {
          ackedBatches.push(tasks);
          events.push(`batch_ack:${tasks.map((t) => t.taskId).join(",")}`);
          return tasks.length;
        },
      });

      const base = createInMemoryWorkerTransport(harness.backend);
      let holdNextAck = false;
      const heldAcks: WorkerRequest[] = [];
      const observedAssetPushes: ThumbnailAssetPushMessage[] = [];
      const outboundListeners = new Set<(m: WorkerOutboundMessage) => void>();

      const interceptedTransport: UiWorkerTransport = {
        postMessage(message) {
          if (message.type === "request" && message.method === "ack_thumbnail_asset" && holdNextAck) {
            heldAcks.push(message);
            return;
          }
          base.transport.postMessage(message);
        },
        onMessage(listener) {
          outboundListeners.add(listener);
          const unsub = base.transport.onMessage((msg) => {
            if (msg.type === "thumbnail_asset") observedAssetPushes.push(msg);
            listener(msg);
          });
          return () => {
            outboundListeners.delete(listener);
            unsub();
          };
        },
        terminate: () => base.transport.terminate(),
      };

      const client = new TroveUiWorkerClient(interceptedTransport);
      await client.connectOpfsLocal({ workspaceId: "ws-pi", storageKey: "k-p109" });

      // Install initial lease-1 on main thread, then immediately replace with lease-2 for the SAME key!
      const emitSynthetic = (msg: ThumbnailAssetPushMessage) => {
        for (const l of outboundListeners) l(msg);
      };
      emitSynthetic({
        type: "thumbnail_asset",
        action: "ready",
        key: thumbKey,
        leaseId: "lease-1",
        mimeType: "image/png",
        bytes: new Uint8Array([1, 2, 3]),
      });
      expect(client.thumbnailUrlsStore.getSnapshot()[thumbKeyStr]).toBe("blob:p109-1");

      emitSynthetic({
        type: "thumbnail_asset",
        action: "ready",
        key: thumbKey,
        leaseId: "lease-2",
        mimeType: "image/png",
        bytes: new Uint8Array([4, 5, 6]),
      });
      expect(client.thumbnailUrlsStore.getSnapshot()[thumbKeyStr]).toBe("blob:p109-2");
      expect(revokedUrls).toEqual(["blob:p109-1"]);

      // Hold the main-thread ack while Worker issues a delayed release_lease for stale `lease-1`!
      holdNextAck = true;
      harness.setThumbPending([
        {
          instance_id: harness.thumbId,
          session_id: "thumbnails",
          generation: "2",
          task_id: "9007199254740999",
          work: { kind: "release_lease", lease_id: "lease-1", key: thumbKey },
        },
      ]);

      await waitUntil(() => heldAcks.length === 1, "main thread sent ack_thumbnail_asset");

      // 1. Outbound thumbnail_asset release MUST carry full 4-tuple task AND leaseId!
      const releasePush = observedAssetPushes.find((m) => m.action === "release");
      expect(releasePush?.leaseId).toBe("lease-1");
      expect(releasePush?.task).toEqual({
        instanceId: harness.thumbId,
        sessionId: "thumbnails",
        generation: "2",
        taskId: "9007199254740999",
      });

      // 2. Stale lease-1 release MUST NOT revoke replacement lease-2's object URL!
      expect(client.thumbnailUrlsStore.getSnapshot()[thumbKeyStr]).toBe("blob:p109-2");
      expect(revokedUrls).toEqual(["blob:p109-1"]);

      // 3. BEFORE ack reaches Worker, Rust MUST NOT have received complete or batch_ack!
      await Bun.sleep(15);
      expect(events).toEqual([]);

      // 4. Release the held ack -> NOW Worker completes & batch-acknowledges Rust with full 4-tuple!
      holdNextAck = false;
      base.transport.postMessage(heldAcks.shift()!);
      await waitUntil(() => ackedBatches.length === 1, "Worker batch-acknowledged Rust after main-thread ack");
      expect(events).toEqual([
        "complete:9007199254740999:lease_released",
        "batch_ack:9007199254740999",
      ]);
      expect(ackedBatches[0]![0]).toEqual({
        instanceId: harness.thumbId,
        sessionId: "thumbnails",
        generation: 2n,
        taskId: 9007199254740999n,
      });

      // 5. Matching release for active lease-2 DOES revoke blob:p109-2!
      harness.setThumbPending([
        {
          instance_id: harness.thumbId,
          session_id: "thumbnails",
          generation: "2",
          task_id: "9007199254741000",
          work: { kind: "release_lease", lease_id: "lease-2", key: thumbKey },
        },
      ]);
      await waitUntil(() => ackedBatches.length === 2, "matching lease-2 released and acked");
      expect(client.thumbnailUrlsStore.getSnapshot()[thumbKeyStr]).toBeUndefined();
      expect(revokedUrls).toEqual(["blob:p109-1", "blob:p109-2"]);

      await client.close();
    } finally {
      URL.createObjectURL = origCreate;
      URL.revokeObjectURL = origRevoke;
    }
  });
});

// ---------------------------------------------------------------------------
// P1-12 & P1-10: Lossless U64String subscription/activity revisions and 4-tuple UiTaskRef parsing
// ---------------------------------------------------------------------------

describe("Pi-Review P1-12 & P1-10 (Web): lossless U64String revisions and 4-tuple UiTaskRef", () => {
  it("preserves u64::MAX and >2^53 subscription & job revisions as lossless U64String without Number() truncation", async () => {
    const rawSubIntents: string[] = [];
    const mgmtId = crypto.randomUUID();
    const subsSnapshot: SubscriptionOpsSnapshot = {
      ...createInitialSubscriptionsSnapshot("node-12", "ws-pi"),
      groups: [
        {
          provider_id: "feed.alpha",
          label: "Feed Alpha",
          plugin_available: true,
          authorized: true,
          subscription_count: 1,
          route_ready: true,
          subscriptions: [
            {
              subscription_id: "sub-u64",
              revision: U64_MAX_STR,
              draft: { name: "High Rev", enabled: true, config: {} } as never,
              draft_dirty: true,
              draft_base_revision: TWO_POW_53_PLUS_1,
              draft_conflict: true,
              server_revision: U64_MAX_STR,
              effective_route: { kind: "direct" } as never,
              settled_quarantine_count: 0,
            },
          ],
        },
      ],
    };
    const actSnapshot = {
      ...createInitialActivitySnapshot("node-12", "ws-pi"),
      availability: { available: true },
      jobs: [
        {
          run_command_id: "job-u64",
          namespace: "trove",
          workspace_id: "ws-pi",
          node_id: "node-12",
          name: "High Rev Job",
          provider_id: "feed.alpha",
          durable_revision: U64_MAX_STR,
          progress: {
            watermark: { attempt: 1, generation: 1, sequence: 1, stage_instance: 0, observation_id: "" },
            observation_status: "live",
            state: "running",
            phase: "downloading",
            completed: 1,
            total: 2,
            total_kind: "exact",
            bytes_retried: 0,
            waiting_reason: "none",
            observation_stale: false,
            targets_known: 1,
            targets_done: 0,
            targets_final: false,
            stage_meters: [],
          },
          expanded: false,
          targets: {},
          has_more_targets: false,
          supports_pause: true,
          supports_resume: false,
          supports_cancel: true,
          supports_retry: false,
        },
      ],
    };
    const payload = JSON.stringify({
      subscriptions: subsSnapshot,
      routes: createInitialRoutesSnapshot("node-12"),
      activity: actSnapshot,
      closed: false,
    });
    const env = makeEnvelope(payload, { instanceId: mgmtId, revision: 1n, generation: 1n });
    const portable = portableFixture({
      managementInstanceId: () => mgmtId,
      snapshotEnvelope: () => env,
      snapshotJson: () => payload,
      statesJson: () => ({
        async *[Symbol.asyncIterator]() {
          yield encodeEnvelopeJson(env);
        },
      }),
      dispatchSubscriptionsJson: async (raw) => {
        rawSubIntents.push(raw);
        return payload;
      },
    });

    const harness = makeMinimalCoordinatorHarness({ portable });
    const { transport } = createInMemoryWorkerTransport(harness.backend);
    const client = new TroveUiWorkerClient(transport);

    await client.connectHttpsRemote({
      workspaceId: "ws-pi",
      url: "https://nas.example.test",
      token: "tok-12",
      managementToken: "mgmt-12",
      managementNodeId: "node-12",
      writable: true,
      managementAuthorized: true,
    });

    const subRow = client.subscriptionsStore.getSnapshot().groups[0]?.subscriptions[0];
    expect(subRow?.revision).toBe(U64_MAX_STR);
    expect(subRow?.draft_base_revision).toBe(TWO_POW_53_PLUS_1);
    expect(subRow?.server_revision).toBe(U64_MAX_STR);
    expect(client.activityStore.getSnapshot().jobs[0]?.durable_revision).toBe(U64_MAX_STR);

    await client.dispatchSubscriptions({
      kind: "update_subscription",
      command_id: "cmd-sub-1",
      provider_id: "feed.alpha",
      subscription_id: "sub-u64",
      expected_revision: U64_MAX_STR,
      config: { kind: "public_identity", identifier: "id-1" } as never,
    });
    await client.dispatchSubscriptions({
      kind: "run_now",
      request_id: "req-run-1",
      subscription_id: "sub-u64",
      expected_revision: TWO_POW_53_PLUS_1,
      defer: false,
    });
    await client.dispatchSubscriptions({
      kind: "withdraw_pending_run_now",
      subscription_id: "sub-u64",
      request_id: "req-run-1",
      expected_revision: U64_MAX_STR,
    });

    expect(rawSubIntents).toHaveLength(3);
    expect(rawSubIntents[0]).toContain(`"expected_revision":"${U64_MAX_STR}"`);
    expect(rawSubIntents[1]).toContain(`"expected_revision":"${TWO_POW_53_PLUS_1}"`);
    expect(rawSubIntents[2]).toContain(`"expected_revision":"${U64_MAX_STR}"`);

    // P1-10: Full 4-tuple UiTaskRef lossless parsing for retained management cancellations.
    const parsedRefs = parseTaskRefsJson(
      JSON.stringify([
        {
          instance_id: mgmtId,
          session_id: "subscriptions",
          generation: TWO_POW_53_PLUS_1,
          task_id: U64_MAX_STR,
        },
      ]),
    );
    expect(parsedRefs).toEqual([
      {
        instanceId: mgmtId,
        sessionId: "subscriptions",
        generation: 9007199254740993n,
        taskId: 18446744073709551615n,
      },
    ]);

    await client.close();
  });
});
