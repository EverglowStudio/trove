import { coordinatorFixture, portableFixture } from "./coordinator-fixture.ts";
/**
 * End-to-end contract & regression tests for Web live job activity driven by
 * Rust `TroveUiActivity` (`dispatch_json` -> `pending_work_json` -> thin HTTPS
 * ConnectRPC executor -> `complete_work_json` -> `ActivitySnapshot`).
 *
 * Covers:
 * (a) D01 + D03: 3-target streaming job (`25%`, `12 MiB/s`, `~25s`, 3 child rows,
 *     job & target `stage_meters` with `bytes` + `media_microseconds` + `bytes_retried`)
 *     using ONLY real `management.proto` `Job` / `JobProgress` / `JobTarget` payloads
 *     and split-chunk 5-byte ConnectRPC envelope reassembly.
 * (b) D02 + D04: Target A departing while B continues & C stays queued (no fabricated
 *     permanent success/100%, multi-page durable `ListJobTargets`), retired
 *     `observation_id` rejection, post-generation durable `PauseJob`, and live `0 B/s`
 *     stall heartbeats vs genuine `>1s` silence disconnect.
 * (c) P1 #1–#4:
 *     - P1 #1: `CheckLocalFileVisibility` (`recheck_batch_local_visibility`) executes
 *       directly inside Rust `TroveUiActivity` against local library (ZERO remote
 *       `ListJobResults` reloads!), with strict `serde(deny_unknown_fields)` validation.
 *     - P1 #2: Starting from realistic Rust `ConnectionSession` with initial
 *       `remote_management: false`, authorized management probe calls
 *       `app.setManagementAuthorization(false, true, nodeId)` and starts activity,
 *       while 401/403 unauthorized probe fails closed and keeps activity disabled!
 *     - P1 #3: Never advertises `can_retry = true` or fires invalid bare `StartJob`!
 *     - P1 #4: Fail-closed Pause/Resume suppression for non-resumable `trove.browser`
 *       one-shot capture jobs derived purely from real `management.proto` `Job` fields!
 * (d) P1 #5–#8:
 *     - P1 #5: Observation recovers cleanly after `InactiveUnobserved` EOF AND after
 *       failed reconnect exhaustion on subsequent refresh or `pending -> running`.
 *     - P1 #6: Delayed pre-Resume `paused` durable response from a concurrent `ListJobs`
 *       / `GetJob` NEVER overwrites newer post-Resume `running`/`pending` lifecycle state.
 *     - P1 #7: Automatic watches are explicitly released & aborted without leaking when
 *       jobs leave the listing (stream abort count strictly matches removed jobs).
 *     - P1 #8: `close()` NEVER resolves until EVERY deferred in-flight fetch & stream
 *       `reader.cancel()` promise has settled!
 * (e) Cross-surface disconnect/reconnect resync: honest unavailable modes, mid-session
 *     401 revocation, mounted `MediaStage` `<video>` DOM preservation, D06 File vs Work
 *     counts, terminal preservation, and durable `u64::MAX` rating journal replay.
 */

import { emptyLedger } from "./save-as-fixture.ts";
import type { RowSessionHandle } from "../src/worker/row-frames.ts";
import { resetStream } from "./row-fixtures.ts";
import { describe, expect, it } from "bun:test";
import { useState } from "react";
import {
  act,
  fireEvent,
  mountReact,
} from "../../../packages/components/tests/dom-harness.ts";
import type {
  ActionCenterSnapshot,
  ActionIntent,
  InspectorIntent,
  InspectorSnapshot,
  ItemVersion,
  ViewIntent,
  ViewRow,
  ViewSessionSnapshot,
} from "@trove/panels";
import { JobsActivityPanel } from "@trove/panels";
import { WEB_CAPABILITY_REASONS } from "../src/capabilities.ts";
import {
  createWebManagementActivityExecutor,
  encodeConnectJsonFrame,
  mapWireJobToRustRow,
  type ConnectJsonFrameFlags,
} from "../src/worker/activity-bridge.ts";
import {
  createMemoryCommandJournalStorage,
  WebCommandJournal,
} from "../src/worker/command-journal.ts";
import {
  createInMemoryWorkerTransport,
  createWebTroveHostClient,
  TroveUiWorkerClient,
  WorkerRpcError,
} from "../src/worker/client.ts";
import type {
  WorkerAsyncStream,
  WorkerLibraryHandle,
  WorkerSnapshotEnvelope,
  WorkerUiAppHandle,
} from "../src/worker/runtime.ts";
import {
  createWasmWorkerBackend,
  type GeneratedWasmApiLike,
  type WorkerBindingsBridge,
} from "../src/worker/wasm-backend.ts";
import { WebSurfaceShell, type WebAppSurface } from "../src/workspace/WebSurfaceShell.tsx";
import { WebWorkspaceView } from "../src/workspace/WebWorkspaceView.tsx";
import {
  createRustConnectionController,
  createTestRustActivitySession,
  type TestRustActivityHandle,
} from "./rust-activity-test-harness.ts";

const U64_MAX_PEER_ID = "18446744073709551615";

async function flushMicrotasks(rounds = 16): Promise<void> {
  for (let i = 0; i < rounds; i += 1) {
    await Promise.resolve();
  }
}

class FakePushStream<T> implements WorkerAsyncStream<T> {
  private readonly queue: T[] = [];
  private readonly waiters: Array<(res: IteratorResult<T>) => void> = [];
  private closed = false;

  push(item: T): void {
    if (this.closed) return;
    const waiter = this.waiters.shift();
    if (waiter) {
      waiter({ value: item, done: false });
    } else {
      this.queue.push(item);
    }
  }

  cancel(): void {
    if (this.closed) return;
    this.closed = true;
    while (this.waiters.length > 0) {
      this.waiters.shift()?.({ value: undefined as unknown as T, done: true });
    }
  }

  [Symbol.asyncIterator](): AsyncIterator<T> {
    return {
      next: () => {
        if (this.queue.length > 0) {
          return Promise.resolve({ value: this.queue.shift()!, done: false });
        }
        if (this.closed) {
          return Promise.resolve({ value: undefined as unknown as T, done: true });
        }
        return new Promise<IteratorResult<T>>((resolvePromise) => {
          this.waiters.push(resolvePromise);
        });
      },
    };
  }
}

function createFakeSession<TSnap, TIntent>(
  initial: TSnap,
  reduce: (current: TSnap, intent: TIntent) => TSnap,
): {
  readonly handle: RowSessionHandle;
  readonly receivedIntents: TIntent[];
} {
  const rowId = crypto.randomUUID();
  let state = initial;
  let revision = 1;
  const streams = new Set<FakePushStream<WorkerSnapshotEnvelope>>();
  const receivedIntents: TIntent[] = [];

  const envOf = (): WorkerSnapshotEnvelope => ({
    revision: BigInt(revision),
    generation: 1n,
    json: JSON.stringify(state),
  });

  const handle: RowSessionHandle = {
    snapshot: () => envOf(),
    rowUpdates: () => resetStream(rowId, handle.states(), handle.snapshot()),
    states: () => {
      const s = new FakePushStream<WorkerSnapshotEnvelope>();
      streams.add(s);
      return s;
    },
    dispatchJson: async (intentJson: string) => {
      const intent = JSON.parse(intentJson) as TIntent;
      receivedIntents.push(intent);
      state = reduce(state, intent);
      revision += 1;
      const env = envOf();
      for (const s of streams) s.push(env);
      return env;
    },
    close: async () => {
      for (const s of streams) s.cancel();
      streams.clear();
      return { clean: true, errors: [] };
    },
  };
  return { receivedIntents, handle };
}

interface MockWasmBindingsHarness {
  readonly bindingsBridge: WorkerBindingsBridge;
  readonly dispatchedActions: ActionIntent[];
  readonly authCalls: Array<{
    readonly localManagement: boolean;
    readonly remoteManagement: boolean;
    readonly managementNodeId: string | null;
  }>;
  readonly openedActivities: TestRustActivityHandle[];
  setActionMode: (mode: "succeed" | "unknown_reconcile") => void;
}

function createMockWasmBindings(options: {
  readonly nowMs?: () => number;
  /** Whether Rust `setManagementAuthorization` grants `remote_management` (default `true`; set `false` to test Rust-side refusal). */
  readonly allowRustManagementElevation?: boolean;
  readonly resolveLocalFileVisibility?: (fileIds: readonly string[]) => Record<string, string[]>;
} = {}): MockWasmBindingsHarness {
  const dispatchedActions: ActionIntent[] = [];
  const authCalls: Array<{
    readonly localManagement: boolean;
    readonly remoteManagement: boolean;
    readonly managementNodeId: string | null;
  }> = [];
  const openedActivities: TestRustActivityHandle[] = [];
  let actionMode: "succeed" | "unknown_reconcile" = "succeed";
  let currentRating: number | null = 60;
  let currentVersion: ItemVersion = [{ peer_id: U64_MAX_PEER_ID, counter: 10 }];

  const buildApp = (mode: "opfs_local" | "https_remote", workspaceId: string): WorkerUiAppHandle => {
    const sampleRow: ViewRow = {
      row_id: "row-1",
      item_id: "item-1",
      work_id: "work-1",
      title: "Studio Footage",
      subtitle: "1 video",
      fields: [
        { key: "work.rating100", format: "rating", value: { kind: "rating100", value: currentRating ?? 0 } },
      ],
      media_ref: {
        file_id: "file-1",
        expected_hash: "b".repeat(64),
        expected_size: 2048,
        media_type: "video/mp4",
        media_kind: "video",
        duration_ms: 10_000,
      },
    };

    // Real Rust `TroveUiApp::open_connection` ALWAYS initializes `remote_management: false`!
    const connCtrl = createRustConnectionController({
      mode,
      workspaceId,
      initialRemoteManagement: false,
    });

    const inspectorSession = createFakeSession<InspectorSnapshot, InspectorIntent>(
      {
        generation: "1",
        phase: { phase: "ready" },
        target: { row_id: "row-1", work_id: "work-1", file_id: "file-1" },
        detail: {
          title: "Studio Footage",
          source_provider: "generic-feed",
          media_count: 1,
          rating100: currentRating,
          locked_fields: [],
          fields: [],
          relations: [],
          members: [],
          disambiguation: {
            kind: "single_work",
            work_id: "work-1",
            work_title: "Studio Footage",
            rating100: currentRating,
          },
          expected_version: currentVersion,
        },
        can_preview: true,
        can_rate: true,
        rating_disabled_reason: null,
      },
      (cur) => cur,
    );

    const actionSession = createFakeSession<ActionCenterSnapshot, ActionIntent>(
      {
        commands: {},
        active_by_entity: {},
        unresolved_count: 0,
        latest_undo: null,
        closed: false,
      },
      (cur, intent) => {
        dispatchedActions.push(intent);
        if (intent.kind === "rate_work") {
          const nextRating =
            intent.input.kind === "clear"
              ? null
              : intent.input.kind === "stars"
                ? intent.input.stars * 20
                : intent.input.rating100;
          if (actionMode === "unknown_reconcile") {
            return {
              ...cur,
              unresolved_count: 1,
              active_by_entity: { ...cur.active_by_entity, [intent.work_id]: intent.command_id },
              commands: {
                ...cur.commands,
                [intent.command_id]: {
                  command_id: intent.command_id,
                  category: "work_write",
                  action_key: "work.rate",
                  target_entity_id: intent.work_id,
                  frozen: {
                    target_entity_id: intent.work_id,
                    expected_version: intent.expected_version,
                    params: intent.input,
                    previous_rating100: currentRating,
                  },
                  idempotent_reconcilable: true,
                  status: { status: "unknown_awaiting_reconcile", reason: "transport_drop" },
                  created_at_ms: 1000,
                  updated_at_ms: 1001,
                },
              },
            };
          }
          currentRating = nextRating;
          currentVersion = [
            { peer_id: U64_MAX_PEER_ID, counter: (currentVersion[0]?.counter ?? 10) + 1 },
          ];
          const nextCommands = { ...cur.commands };
          nextCommands[intent.command_id] = {
            command_id: intent.command_id,
            category: "work_write",
            action_key: intent.input.kind === "clear" ? "work.clearRating" : "work.rate",
            target_entity_id: intent.work_id,
            frozen: {
              target_entity_id: intent.work_id,
              expected_version: intent.expected_version,
              params: intent.input,
              previous_rating100: currentRating,
            },
            idempotent_reconcilable: true,
            status: {
              status: "succeeded",
              receipt: {
                command_id: intent.command_id,
                confirmed_version: currentVersion,
                new_rating100: currentRating,
                rating_cleared: intent.input.kind === "clear",
              },
            },
            created_at_ms: 1000,
            updated_at_ms: 1002,
          };
          const nextActive = { ...cur.active_by_entity };
          delete nextActive[intent.work_id];
          return {
            ...cur,
            unresolved_count: 0,
            active_by_entity: nextActive,
            commands: nextCommands,
          };
        }
        return cur;
      },
    );

    return {
      ...emptyLedger(workspaceId),
      openPortableManagementWithTransport: () => portableFixture(),
      openCoordinator: coordinatorFixture({
        connection: () => connCtrl.handle,
        inspector: () => inspectorSession.handle,
        actions: () => actionSession.handle,
        view: async (sessionId, viewId) => {
          const viewSession = createFakeSession<ViewSessionSnapshot, ViewIntent>(
            {
              session_id: sessionId,
              view_id: viewId,
              title: "Recent Imports",
              source_kind: "works",
              generation: "1",
              revision: "1",
              read_version: { epoch: "ep-1", change_head: "1" },
              phase: { phase: "ready" },
              capabilities: {
                can_search: true,
                can_rate: true,
                can_edit_view: true,
                can_rerandomize: false,
                supported_layouts: ["list", "gallery", "column"],
              },
              layout: "list",
              sections: [],
              rows: [sampleRow],
              selection: "row-1",
              anchor: { row_id: "row-1" },
              has_previous: false,
              has_next: false,
              resident_page_count: 1,
              total_rows: 1,
              pending_actions: [],
              refresh_notice: null,
              search: {
                is_active: false,
                input_expanded: false,
                query_text: "",
                readiness: "ready",
                restore_context: null,
              },
              column_navigator: null,
              list_columns: {
                is_compact: false,
                show_sticky_header: true,
                available_width: 960,
                min_wide_width: 640,
                visible_columns: [],
                overflow_to_inspector: [],
              },
              resolved_media: null,
              media_error: null,
            },
            (cur) => cur,
          );
          return viewSession.handle;
        },
      }, workspaceId),
      setManagementAuthorization: async (localMgmt, remoteMgmt, mgmtNodeId) => {
        authCalls.push({
          localManagement: localMgmt,
          remoteManagement: remoteMgmt,
          managementNodeId: mgmtNodeId,
        });
        const granted =
          (options.allowRustManagementElevation ?? true) ? remoteMgmt : false;
        return connCtrl.setManagementAuthorization(localMgmt, granted, mgmtNodeId);
      },
      openActivity: (mgmtNodeId, canControlJobs) => {
        const rustAct = createTestRustActivitySession({
          nodeId: mgmtNodeId ?? "web-worker",
          workspaceId,
          canControlJobs: Boolean(canControlJobs),
          ...(options.nowMs !== undefined ? { nowMs: options.nowMs } : {}),
          ...(options.resolveLocalFileVisibility !== undefined
            ? { resolveLocalFileVisibility: options.resolveLocalFileVisibility }
            : {}),
        });
        openedActivities.push(rustAct);
        return rustAct.handle;
      },
      openViewEditor: async () => {
        throw new Error("not used in activity contract test");
      },
      listViewsJson: async () => JSON.stringify({ builtin: [], persisted: [] }),
      close: async () => ({ clean: true, errors: [] }),
    };
  };

  const makeLib = (mode: "opfs_local" | "https_remote", workspaceId: string): WorkerLibraryHandle =>
    ({
      beginClose: () => {},
      close: async () => {},
      __app: buildApp(mode, workspaceId),
    }) as unknown as WorkerLibraryHandle;

  const wasmApi: GeneratedWasmApiLike = {
    LibraryRangeIoError: Error as unknown as GeneratedWasmApiLike["LibraryRangeIoError"],
    TroveLibrary: {
      openOpfs: async (_storageKey, workspaceId) => makeLib("opfs_local", workspaceId),
      openPeer: async (workspaceId) => makeLib("https_remote", workspaceId),
      openLoopback: async (workspaceId) => makeLib("https_remote", workspaceId),
    },
    TroveUiApp: {
      fromLibrary: (library) => (library as unknown as { __app: WorkerUiAppHandle }).__app,
    },
  };

  return {
    dispatchedActions,
    authCalls,
    openedActivities,
    setActionMode: (mode) => {
      actionMode = mode;
    },
    bindingsBridge: {
      init: async () => ({ api: wasmApi }),
      releaseReference: () => {},
      isCancelledError: () => false,
      close: async () => {},
    },
  };
}

interface WatchStreamHandle {
  readonly commandId: string;
  readonly pushFrame: (
    payload: unknown,
    options?: { readonly splitAt?: number; readonly flags?: ConnectJsonFrameFlags },
  ) => void;
  readonly closeClean: (errorPayload?: unknown) => void;
  readonly dropAbruptly: () => void;
  readonly isAborted: () => boolean;
}

function createControllableConnectStream(
  commandId: string,
  signal?: AbortSignal,
  onAbort?: () => void,
): {
  readonly response: Response;
  readonly handle: WatchStreamHandle;
} {
  let streamCtrl: ReadableStreamDefaultController<Uint8Array> | null = null;
  let aborted = Boolean(signal?.aborted);
  const markAborted = () => {
    if (aborted) return;
    aborted = true;
    onAbort?.();
    try {
      streamCtrl?.close();
    } catch {
      // Already closed
    }
  };
  signal?.addEventListener("abort", markAborted);

  const body = new ReadableStream<Uint8Array>({
    start(controller) {
      streamCtrl = controller;
    },
    cancel() {
      markAborted();
      streamCtrl = null;
    },
  });

  return {
    response: new Response(body, {
      status: 200,
      headers: { "Content-Type": "application/connect+json" },
    }),
    handle: {
      commandId,
      pushFrame: (payload, opts) => {
        if (!streamCtrl || aborted) return;
        const frame = encodeConnectJsonFrame(payload, opts?.flags ?? 0);
        if (opts?.splitAt !== undefined && opts.splitAt > 0 && opts.splitAt < frame.byteLength) {
          streamCtrl.enqueue(frame.subarray(0, opts.splitAt));
          streamCtrl.enqueue(frame.subarray(opts.splitAt));
        } else {
          streamCtrl.enqueue(frame);
        }
      },
      closeClean: (errorPayload) => {
        if (!streamCtrl || aborted) return;
        streamCtrl.enqueue(encodeConnectJsonFrame(errorPayload ?? {}, 2));
        streamCtrl.close();
        streamCtrl = null;
      },
      dropAbruptly: () => {
        if (!streamCtrl || aborted) return;
        streamCtrl.close();
        streamCtrl = null;
      },
      isAborted: () => aborted,
    },
  };
}

function decodeConnectRequestJson(body: BodyInit | null | undefined): Record<string, unknown> {
  if (typeof body === "string") {
    return JSON.parse(body) as Record<string, unknown>;
  }
  if (body instanceof Uint8Array && body.byteLength >= 5) {
    const len = new DataView(body.buffer, body.byteOffset, 5).getUint32(1, false);
    const json = new TextDecoder().decode(body.subarray(5, 5 + len));
    return JSON.parse(json) as Record<string, unknown>;
  }
  return {};
}

// ---------------------------------------------------------------------------
// (a) Real 3-target D01 + D03 job streaming through Rust TroveUiActivity
// ---------------------------------------------------------------------------

describe("Web activity worker contract (a): D01/D03 3-target streaming job through Rust TroveUiActivity", () => {
  it("drives ActivityIntent -> pending_work -> ConnectRPC executor -> complete_work -> JobsActivityPanel with real management.proto fields", async () => {
    const watch: { handle: WatchStreamHandle | null } = { handle: null };
    const rpcLog: string[] = [];

    const fetchImpl: typeof fetch = async (input, init) => {
      const url = typeof input === "string" ? input : input instanceof URL ? input.toString() : input.url;
      const method = url.split("/").pop() ?? "";
      const body = decodeConnectRequestJson(init?.body);
      rpcLog.push(method);

      if (method === "ListJobs") {
        // Real `management.proto` `Job` JSON with server-authoritative `canPause`/`canResume`
        return new Response(
          JSON.stringify({
            jobs: [
              {
                commandId: "job-d01",
                sourceId: "feed:studio",
                workspaceId: "ws-studio",
                providerId: "media-ingest",
                state: "running",
                attempt: 1,
                revision: 2,
                knownBytes: "419430400",
                bytesDoneTotal: "0",
                targets: 3,
                publishedFiles: 0,
                canPause: true,
              },
            ],
          }),
          { status: 200, headers: { "Content-Type": "application/json" } },
        );
      }

      if (method === "WatchJobProgress") {
        const created = createControllableConnectStream(
          String(body.commandId ?? ""),
          init?.signal ?? undefined,
        );
        watch.handle = created.handle;
        return created.response;
      }

      if (method === "ListJobTargets") {
        return new Response(
          JSON.stringify({
            targets: [
              {
                targetKey: "t-a",
                name: "video-a.mp4",
                mediaKind: "video",
                phase: "source_download",
                unit: "bytes",
                completed: "52428800",
                total: "209715200",
                totalKind: "TASK_TOTAL_KIND_EXACT",
              },
              {
                targetKey: "t-b",
                name: "video-b.mp4",
                mediaKind: "video",
                phase: "transcode",
                unit: "bytes",
                completed: "52428800",
                total: "104857600",
                totalKind: "TASK_TOTAL_KIND_EXACT",
              },
              {
                targetKey: "t-c",
                name: "video-c.mp4",
                mediaKind: "video",
                phase: "queued",
                waitingReason: "PROGRESS_WAITING_REASON_QUEUED",
                unit: "bytes",
                completed: "0",
                total: "104857600",
                totalKind: "TASK_TOTAL_KIND_EXACT",
              },
            ],
          }),
          { status: 200, headers: { "Content-Type": "application/json" } },
        );
      }

      return new Response(JSON.stringify({}), {
        status: 200,
        headers: { "Content-Type": "application/json" },
      });
    };

    const mockBindings = createMockWasmBindings({ nowMs: () => 1700000005000 });
    const backend = createWasmWorkerBackend(mockBindings.bindingsBridge, {
      fetchImpl,
      activityStalenessCheckIntervalMs: 0,
    });
    const { transport } = createInMemoryWorkerTransport(backend);
    const client = new TroveUiWorkerClient(transport);

    const render = mountReact(
      <JobsActivityPanel
        store={client.activityStore}
        canControlJobs={true}
        onIntent={(intent) => {
          void client.dispatchActivity(intent);
        }}
      />,
    );

    try {
      await act(async () => {
        await client.connectHttpsRemote({
          workspaceId: "ws-studio",
          url: "https://nas.example.test",
          token: "bearer-1",
          managementToken: "mgmt-1",
          writable: true,
          managementAuthorized: true,
        });
        await flushMicrotasks(24);
      });

      expect(mockBindings.openedActivities).toHaveLength(1);
      expect(watch.handle).not.toBeNull();

      // Push D01/D03 ConnectRPC frame split across two chunks!
      await act(async () => {
        watch.handle!.pushFrame(
          {
            observationStatus: "PROGRESS_OBSERVATION_STATUS_LIVE",
            state: "TASK_STATE_RUNNING",
            phase: "TASK_PHASE_SOURCE_DOWNLOAD",
            attempt: 1,
            generation: 2,
            sequence: 1,
            observationId: "obs-d01",
            bytesDoneTotal: "104857600",
            bytesTotal: "419430400",
            totalKind: "TASK_TOTAL_KIND_EXACT",
            exactPercent: 25,
            percent: 25,
            bytesRetried: "2097152",
            ratePerSec: 12 * 1024 * 1024,
            etaSeconds: 25,
            waitingReason: "PROGRESS_WAITING_REASON_NONE",
            targetsKnown: 3,
            targetsDone: 0,
            targetsFinal: true,
            sampledAtMs: 1700000005000,
            stageMeters: [
              {
                phase: "TASK_PHASE_SOURCE_DOWNLOAD",
                unit: "TASK_UNIT_BYTES",
                completed: "104857600",
                total: "419430400",
                totalKind: "TASK_TOTAL_KIND_EXACT",
                ratePerSec: 12 * 1024 * 1024,
                etaSeconds: 25,
                waitingReason: "PROGRESS_WAITING_REASON_NONE",
                bytesRetried: "2097152",
              },
              {
                phase: "TASK_PHASE_TRANSCODE",
                unit: "TASK_UNIT_MEDIA_MICROSECONDS",
                completed: "30000000",
                total: "120000000",
                totalKind: "TASK_TOTAL_KIND_ESTIMATED",
                ratePerSec: 2_000_000,
                etaSeconds: 45,
                waitingReason: "PROGRESS_WAITING_REASON_NONE",
              },
            ],
            activeTargets: [
              {
                targetKey: "t-a",
                attempt: 1,
                generation: 2,
                sequence: 1,
                observationId: "obs-d01",
                stage: {
                  phase: "TASK_PHASE_SOURCE_DOWNLOAD",
                  unit: "TASK_UNIT_BYTES",
                  completed: "52428800",
                  total: "209715200",
                  totalKind: "TASK_TOTAL_KIND_EXACT",
                  percent: 25,
                },
                totalKind: "TASK_TOTAL_KIND_EXACT",
                ratePerSec: 8 * 1024 * 1024,
                etaSeconds: 19,
                waitingReason: "PROGRESS_WAITING_REASON_NONE",
                stageMeters: [
                  {
                    phase: "TASK_PHASE_SOURCE_DOWNLOAD",
                    unit: "TASK_UNIT_BYTES",
                    completed: "52428800",
                    total: "209715200",
                    totalKind: "TASK_TOTAL_KIND_EXACT",
                    ratePerSec: 8 * 1024 * 1024,
                    etaSeconds: 19,
                    waitingReason: "PROGRESS_WAITING_REASON_NONE",
                  },
                ],
              },
              {
                targetKey: "t-b",
                attempt: 1,
                generation: 2,
                sequence: 1,
                observationId: "obs-d01",
                stage: {
                  phase: "TASK_PHASE_TRANSCODE",
                  unit: "TASK_UNIT_BYTES",
                  completed: "52428800",
                  total: "104857600",
                  totalKind: "TASK_TOTAL_KIND_EXACT",
                  percent: 50,
                },
                totalKind: "TASK_TOTAL_KIND_EXACT",
                ratePerSec: 4 * 1024 * 1024,
                etaSeconds: 13,
                waitingReason: "PROGRESS_WAITING_REASON_NONE",
                stageMeters: [
                  {
                    phase: "TASK_PHASE_REMUX",
                    unit: "TASK_UNIT_MEDIA_MICROSECONDS",
                    completed: "15000000",
                    total: "60000000",
                    totalKind: "TASK_TOTAL_KIND_EXACT",
                    ratePerSec: 1_500_000,
                    etaSeconds: 30,
                    waitingReason: "PROGRESS_WAITING_REASON_NONE",
                  },
                ],
              },
            ],
          },
          { splitAt: 17 },
        );
        await flushMicrotasks(24);
      });

      const expandBtn = render.container.querySelector('[data-testid="progress-expand-toggle"]');
      expect(expandBtn).not.toBeNull();
      await act(async () => {
        fireEvent(expandBtn!, "click");
        await flushMicrotasks(24);
      });

      // Verify Rust `TroveUiActivity` drove the work directives!
      const rustWorkKinds = mockBindings.openedActivities[0]!.emittedWorks.map((w) => w.kind);
      expect(rustWorkKinds).toContain("list_jobs");
      expect(rustWorkKinds).toContain("start_watch_job_progress");
      expect(rustWorkKinds).toContain("list_job_targets");
      expect(rpcLog).toContain("ListJobTargets");

      expect(render.container.textContent).toContain("media-ingest (job-d01)");
      expect(render.container.textContent).toContain("25%");
      expect(render.container.textContent).toContain("12.0 MiB/s");
      expect(render.container.textContent).toContain("25s");
      expect(render.container.textContent).toContain("Retried");
      expect(render.container.textContent).toContain("1 active");

      const jobMeters = render.container.querySelectorAll('[data-testid="progress-stage-meter"]');
      expect(jobMeters).toHaveLength(2);
      expect(jobMeters[0]?.textContent).toContain("source_download");
      expect(jobMeters[0]?.textContent).toContain("12.0 MiB/s");
      expect(jobMeters[1]?.textContent).toContain("transcode");
      expect(jobMeters[1]?.textContent).toContain("30s / ~2m");
      expect(jobMeters[1]?.textContent).toContain("2.0x");

      const targetRows = render.container.querySelectorAll('[data-testid="progress-target-row"]');
      expect(targetRows).toHaveLength(3);
      expect(render.container.textContent).toContain("video-a.mp4");
      expect(render.container.textContent).toContain("8.0 MiB/s");
      expect(render.container.textContent).toContain("video-b.mp4");
      expect(render.container.textContent).toContain("4.0 MiB/s");
      expect(render.container.textContent).toContain("video-c.mp4");
      expect(render.container.querySelectorAll('[data-testid="target-stage-meter"]')).toHaveLength(2);
    } finally {
      watch.handle?.closeClean();
      render.cleanup();
      await client.close();
    }
  });
});

// ---------------------------------------------------------------------------
// (b) D02 Target Departure + Guards + Post-Gen Durable Pause + D04 Stall vs Disconnect
// ---------------------------------------------------------------------------

describe("Web activity worker contract (b): D02 target departure, guards, durable transitions, D04 stall vs disconnect", () => {
  it("reconciles departed targets honestly across pages, rejects retired observation_id, accepts post-gen durable Pause, and separates live 0 B/s stall from >1s disconnect", async () => {
    let clockMs = 1_000;
    const watch: { handle: WatchStreamHandle | null } = { handle: null };
    let releaseDurablePage1: (() => void) | null = null;
    let listTargetCalls = 0;

    const fetchImpl: typeof fetch = async (input, init) => {
      const url = typeof input === "string" ? input : input instanceof URL ? input.toString() : input.url;
      const method = url.split("/").pop() ?? "";
      const bodyJson = decodeConnectRequestJson(init?.body);

      if (method === "ListJobs") {
        return new Response(
          JSON.stringify({
            jobs: [
              {
                commandId: "job-guard",
                sourceId: "feed:guard",
                workspaceId: "ws-guard",
                providerId: "media-ingest",
                state: "running",
                attempt: 1,
                revision: 1,
                knownBytes: "314572800",
                bytesDoneTotal: "0",
                targets: 3,
                canPause: true,
              },
            ],
          }),
          { status: 200, headers: { "Content-Type": "application/json" } },
        );
      }

      if (method === "WatchJobProgress") {
        const created = createControllableConnectStream(
          String(bodyJson.commandId ?? ""),
          init?.signal ?? undefined,
        );
        watch.handle = created.handle;
        return created.response;
      }

      if (method === "ListJobTargets") {
        listTargetCalls += 1;
        const afterKey = String(bodyJson.afterTargetKey ?? "");
        if (listTargetCalls === 1) {
          return new Response(
            JSON.stringify({
              targets: [
                { targetKey: "t-a", name: "a.mp4", phase: "source_download", unit: "bytes", completed: "10485760", total: "104857600", totalKind: "exact" },
                { targetKey: "t-b", name: "b.mp4", phase: "source_download", unit: "bytes", completed: "20971520", total: "104857600", totalKind: "exact" },
                { targetKey: "t-c", name: "c.mp4", phase: "queued", waitingReason: "queued", unit: "bytes", completed: "0", total: "104857600", totalKind: "exact" },
              ],
            }),
            { status: 200, headers: { "Content-Type": "application/json" } },
          );
        }
        if (afterKey === "") {
          await new Promise<void>((resolvePromise) => {
            releaseDurablePage1 = resolvePromise;
          });
          return new Response(
            JSON.stringify({
              targets: [
                { targetKey: "t-b", name: "b.mp4", phase: "source_download", unit: "bytes", completed: "20971520", total: "104857600", totalKind: "exact" },
                { targetKey: "t-c", name: "c.mp4", phase: "queued", waitingReason: "queued", unit: "bytes", completed: "0", total: "104857600", totalKind: "exact" },
              ],
              nextTargetKey: "cursor-page-2",
            }),
            { status: 200, headers: { "Content-Type": "application/json" } },
          );
        }
        return new Response(
          JSON.stringify({
            targets: [
              {
                targetKey: "t-a",
                name: "a.mp4",
                phase: "failed",
                unit: "bytes",
                completed: "10485760",
                total: "104857600",
                totalKind: "exact",
                failure: { diagnosticLabel: "HTTP 503 upstream timeout" },
              },
            ],
          }),
          { status: 200, headers: { "Content-Type": "application/json" } },
        );
      }

      if (method === "PauseJob") {
        return new Response(
          JSON.stringify({
            commandId: "job-guard",
            sourceId: "feed:guard",
            workspaceId: "ws-guard",
            providerId: "media-ingest",
            state: "paused",
            pausedByUser: true,
            attempt: 1,
            revision: 9,
            knownBytes: "314572800",
            bytesDoneTotal: "62914560",
            targets: 3,
            canPause: false,
            canResume: true,
          }),
          { status: 200, headers: { "Content-Type": "application/json" } },
        );
      }

      return new Response(JSON.stringify({}), { status: 200, headers: { "Content-Type": "application/json" } });
    };

    const mockBindings = createMockWasmBindings({ nowMs: () => clockMs });
    const backend = createWasmWorkerBackend(mockBindings.bindingsBridge, {
      fetchImpl,
      activityStalenessCheckIntervalMs: 0,
    });
    const { transport, runtime } = createInMemoryWorkerTransport(backend);
    const client = new TroveUiWorkerClient(transport);

    const render = mountReact(
      <JobsActivityPanel
        store={client.activityStore}
        canControlJobs={true}
        onIntent={(intent) => {
          void client.dispatchActivity(intent);
        }}
      />,
    );

    try {
      await act(async () => {
        await client.connectHttpsRemote({
          workspaceId: "ws-guard",
          url: "https://nas.example.test",
          token: "tok",
          writable: true,
          managementAuthorized: true,
        });
        await flushMicrotasks(24);
      });

      await act(async () => {
        watch.handle!.pushFrame({
          observationStatus: "PROGRESS_OBSERVATION_STATUS_LIVE",
          state: "TASK_STATE_RUNNING",
          phase: "TASK_PHASE_SOURCE_DOWNLOAD",
          attempt: 1,
          generation: 1,
          sequence: 1,
          observationId: "obs-a",
          bytesDoneTotal: "31457280",
          bytesTotal: "314572800",
          totalKind: "TASK_TOTAL_KIND_EXACT",
          exactPercent: 10,
          percent: 10,
          ratePerSec: 10 * 1024 * 1024,
          etaSeconds: 27,
          targetsKnown: 3,
          sampledAtMs: 1_000,
          activeTargets: [
            {
              targetKey: "t-a",
              attempt: 1,
              generation: 1,
              sequence: 1,
              observationId: "obs-a",
              stage: { phase: "TASK_PHASE_SOURCE_DOWNLOAD", unit: "TASK_UNIT_BYTES", completed: "10485760", total: "104857600", totalKind: "TASK_TOTAL_KIND_EXACT", percent: 10 },
              totalKind: "TASK_TOTAL_KIND_EXACT",
              ratePerSec: 4 * 1024 * 1024,
              etaSeconds: 22,
            },
            {
              targetKey: "t-b",
              attempt: 1,
              generation: 1,
              sequence: 1,
              observationId: "obs-a",
              stage: { phase: "TASK_PHASE_SOURCE_DOWNLOAD", unit: "TASK_UNIT_BYTES", completed: "20971520", total: "104857600", totalKind: "TASK_TOTAL_KIND_EXACT", percent: 20 },
              totalKind: "TASK_TOTAL_KIND_EXACT",
              ratePerSec: 6 * 1024 * 1024,
              etaSeconds: 13,
            },
          ],
        });
        await flushMicrotasks(24);
      });

      await act(async () => {
        await client.dispatchActivity({ kind: "set_job_expanded", run_command_id: "job-guard", expanded: true });
        await flushMicrotasks(24);
      });
      expect(client.activityStore.getSnapshot().jobs[0]?.targets["t-c"]?.phase).toBe("queued");

      // Frame 2 (gen 2, obs-b): Target A departs while B continues!
      clockMs = 1_500;
      await act(async () => {
        watch.handle!.pushFrame({
          observationStatus: "PROGRESS_OBSERVATION_STATUS_LIVE",
          state: "TASK_STATE_RUNNING",
          phase: "TASK_PHASE_SOURCE_DOWNLOAD",
          attempt: 1,
          generation: 2,
          sequence: 1,
          observationId: "obs-b",
          bytesDoneTotal: "62914560",
          bytesTotal: "314572800",
          totalKind: "TASK_TOTAL_KIND_EXACT",
          exactPercent: 20,
          percent: 20,
          ratePerSec: 6 * 1024 * 1024,
          etaSeconds: 40,
          targetsKnown: 3,
          sampledAtMs: 1_500,
          activeTargets: [
            {
              targetKey: "t-b",
              attempt: 1,
              generation: 2,
              sequence: 1,
              observationId: "obs-b",
              stage: { phase: "TASK_PHASE_SOURCE_DOWNLOAD", unit: "TASK_UNIT_BYTES", completed: "52428800", total: "104857600", totalKind: "TASK_TOTAL_KIND_EXACT", percent: 50 },
              totalKind: "TASK_TOTAL_KIND_EXACT",
              ratePerSec: 6 * 1024 * 1024,
              etaSeconds: 8,
            },
          ],
        });
        await flushMicrotasks(20);
      });

      const beforeReconcile = client.activityStore.getSnapshot().jobs[0]!;
      expect(beforeReconcile.targets["t-a"]?.status).toBe("unobserved");
      expect(beforeReconcile.targets["t-a"]?.awaiting_durable_reconcile).toBe(true);
      expect(beforeReconcile.targets["t-a"]?.rate_per_sec).toBeUndefined();
      expect(beforeReconcile.targets["t-a"]?.percent).toBe(10); // NEVER fabricated to 100!
      expect(beforeReconcile.targets["t-b"]?.rate_per_sec).toBe(6 * 1024 * 1024);
      expect(beforeReconcile.targets["t-c"]?.phase).toBe("queued");

      const rowA = render.container.querySelector('[data-target-key="t-a"]');
      expect(rowA?.getAttribute("data-target-status")).toBe("unobserved");
      expect(rowA?.textContent).toContain("Unobserved");
      expect(rowA?.textContent).not.toContain("4.0 MiB/s");

      // Release multi-page ListJobTargets -> resolves Target A as failed while preserving Target B's live speed!
      await act(async () => {
        releaseDurablePage1?.();
        await flushMicrotasks(32);
      });

      const afterReconcile = client.activityStore.getSnapshot().jobs[0]!;
      expect(afterReconcile.targets["t-a"]?.status).toBe("failed");
      expect(afterReconcile.targets["t-a"]?.failure_label).toBe("HTTP 503 upstream timeout");
      expect(afterReconcile.targets["t-a"]?.awaiting_durable_reconcile).toBe(false);
      expect(afterReconcile.targets["t-b"]?.rate_per_sec).toBe(6 * 1024 * 1024);
      expect(afterReconcile.targets["t-c"]?.phase).toBe("queued");

      // Retired observation_id (`obs-a`) MUST be rejected by Rust ObservationGuard!
      clockMs = 1_800;
      await act(async () => {
        watch.handle!.pushFrame({
          observationStatus: "PROGRESS_OBSERVATION_STATUS_LIVE",
          state: "TASK_STATE_RUNNING",
          phase: "TASK_PHASE_SOURCE_DOWNLOAD",
          attempt: 1,
          generation: 2,
          sequence: 99,
          observationId: "obs-a",
          bytesDoneTotal: "299999999",
          bytesTotal: "314572800",
          totalKind: "TASK_TOTAL_KIND_EXACT",
          exactPercent: 95,
          percent: 95,
          ratePerSec: 99 * 1024 * 1024,
          etaSeconds: 1,
          sampledAtMs: 1_800,
          activeTargets: [],
        });
        await flushMicrotasks(20);
      });
      expect(client.activityStore.getSnapshot().jobs[0]?.progress.display_percent).toBe(20);
      expect(client.activityStore.getSnapshot().jobs[0]?.progress.watermark.observation_id).toBe("obs-b");

      // D04: Live 0 B/s heartbeats stay live + stalled across >1s!
      for (const [stepClock, seq] of [
        [2_200, 2],
        [2_900, 3],
      ] as const) {
        clockMs = stepClock;
        await act(async () => {
          watch.handle!.pushFrame({
            observationStatus: "PROGRESS_OBSERVATION_STATUS_LIVE",
            state: "TASK_STATE_RUNNING",
            phase: "TASK_PHASE_SOURCE_DOWNLOAD",
            attempt: 1,
            generation: 2,
            sequence: seq,
            observationId: "obs-b",
            bytesDoneTotal: "62914560",
            bytesTotal: "314572800",
            totalKind: "TASK_TOTAL_KIND_EXACT",
            exactPercent: 20,
            percent: 20,
            ratePerSec: 0,
            waitingReason: "PROGRESS_WAITING_REASON_NONE",
            targetsKnown: 3,
            sampledAtMs: stepClock,
            activeTargets: [
              {
                targetKey: "t-b",
                attempt: 1,
                generation: 2,
                sequence: seq,
                observationId: "obs-b",
                stage: { phase: "TASK_PHASE_SOURCE_DOWNLOAD", unit: "TASK_UNIT_BYTES", completed: "52428800", total: "104857600", totalKind: "TASK_TOTAL_KIND_EXACT", percent: 50 },
                totalKind: "TASK_TOTAL_KIND_EXACT",
                ratePerSec: 0,
                waitingReason: "PROGRESS_WAITING_REASON_STALLED",
              },
            ],
          });
          await flushMicrotasks(16);
          await runtime.tickActivityStaleness();
          await flushMicrotasks(16);
        });
      }

      const stalledProg = client.activityStore.getSnapshot().jobs[0]!.progress;
      expect(stalledProg.observation_status).toBe("live");
      expect(stalledProg.observation_stale).toBe(false);
      expect(stalledProg.waiting_reason).toBe("stalled");
      expect(stalledProg.eta_kind).toBe("stalled");
      expect(stalledProg.eta_seconds).toBeUndefined();
      expect(render.container.querySelector('[data-testid="progress-status-badge"]')?.textContent).toBe("Stalled");

      // Genuine >1s silence -> TickStaleness inside Rust marks observation_stale + disconnected!
      clockMs = 4_000;
      await act(async () => {
        await runtime.tickActivityStaleness();
        await flushMicrotasks(16);
      });
      const disconnectedJob = client.activityStore.getSnapshot().jobs[0]!;
      expect(disconnectedJob.progress.observation_stale).toBe(true);
      expect(disconnectedJob.progress.waiting_reason).toBe("disconnected");
      expect(disconnectedJob.progress.eta_kind).toBe("disconnected");
      expect(disconnectedJob.progress.rate_per_sec).toBeUndefined();
      expect(disconnectedJob.targets["t-a"]?.status).toBe("failed");
      expect(disconnectedJob.targets["t-a"]?.observation_stale).toBe(false);
      expect(disconnectedJob.targets["t-b"]?.observation_stale).toBe(true);
      expect(render.container.querySelector('[data-testid="progress-status-badge"]')?.textContent).toBe(
        "Observation stale",
      );

      // Post-generation durable PauseJob accepted cleanly!
      await act(async () => {
        await client.dispatchActivity({ kind: "pause_job", run_command_id: "job-guard" });
        await flushMicrotasks(24);
      });
      const pausedJob = client.activityStore.getSnapshot().jobs[0]!;
      expect(pausedJob.progress.state).toBe("paused");
      expect(pausedJob.progress.waiting_reason).toBe("paused");
      expect(pausedJob.supports_pause).toBe(false);
      expect(pausedJob.supports_resume).toBe(true);
      expect(watch.handle!.isAborted()).toBe(true);
    } finally {
      watch.handle?.closeClean();
      render.cleanup();
      await client.close();
    }
  });
});

// ---------------------------------------------------------------------------
// (c) P1 #1, #2, #3, #4 Regressions
// ---------------------------------------------------------------------------

describe("Web activity P1 regressions (#1 Rust local visibility, #2 management auth elevation, #3 no bare StartJob retry, #4 fail-closed non-resumable capture jobs)", () => {
  it("P1 #1: CheckLocalFileVisibility executes directly inside Rust TroveUiActivity without reloading remote ListJobResults", async () => {
    let listJobResultsCalls = 0;
    let locallySynced = false;

    const fetchImpl: typeof fetch = async (input) => {
      const url = typeof input === "string" ? input : input instanceof URL ? input.toString() : input.url;
      const method = url.split("/").pop() ?? "";
      if (method === "ListJobs") {
        return new Response(
          JSON.stringify({
            jobs: [
              {
                commandId: "job-batch-1",
                sourceId: "feed:1",
                workspaceId: "ws-vis",
                providerId: "media-sync",
                state: "completed",
                attempt: 1,
                revision: 3,
                targets: 2,
                publishedFiles: 2,
              },
            ],
          }),
          { status: 200, headers: { "Content-Type": "application/json" } },
        );
      }
      if (method === "ListJobResults") {
        listJobResultsCalls += 1;
        return new Response(
          JSON.stringify({
            coverage: "complete",
            results: [
              { targetKey: "t-1", outcomeKind: "added", projected: true, fileId: "file-1" },
              { targetKey: "t-2", outcomeKind: "added", projected: true, fileId: "file-2" },
            ],
          }),
          { status: 200, headers: { "Content-Type": "application/json" } },
        );
      }
      return new Response(JSON.stringify({}), { status: 200, headers: { "Content-Type": "application/json" } });
    };

    const mockBindings = createMockWasmBindings({
      resolveLocalFileVisibility: (fileIds) => {
        if (!locallySynced) return {};
        const out: Record<string, string[]> = {};
        for (const fid of fileIds) {
          out[fid] = [fid === "file-1" ? "work-1" : "work-2"];
        }
        return out;
      },
    });
    const backend = createWasmWorkerBackend(mockBindings.bindingsBridge, {
      fetchImpl,
      activityStalenessCheckIntervalMs: 0,
    });
    const { transport } = createInMemoryWorkerTransport(backend);
    const client = new TroveUiWorkerClient(transport);

    try {
      await client.connectHttpsRemote({
        workspaceId: "ws-vis",
        url: "https://nas.example.test",
        token: "tok",
        writable: true,
        managementAuthorized: true,
      });
      await flushMicrotasks(24);

      await client.dispatchActivity({ kind: "open_view_this_batch", run_command_id: "job-batch-1" });
      await flushMicrotasks(24);
      expect(listJobResultsCalls).toBe(1);
      expect(client.activityStore.getSnapshot().view_this_batch?.imported_file_ids).toEqual([
        "file-1",
        "file-2",
      ]);

      // Recheck #1 before local replica catches up -> Rust runs CheckLocalFileVisibility -> sync_lag, ZERO remote ListJobResults!
      await client.dispatchActivity({ kind: "recheck_batch_local_visibility" });
      await flushMicrotasks(24);
      expect(listJobResultsCalls).toBe(1);
      expect(mockBindings.openedActivities[0]!.localVisibilityChecks).toEqual([["file-1", "file-2"]]);
      expect(client.activityStore.getSnapshot().view_this_batch?.status).toBe("sync_lag");
      expect(client.activityStore.getSnapshot().view_this_batch?.sync_lag_file_ids).toEqual([
        "file-1",
        "file-2",
      ]);

      // Local OPFS replica catches up -> Recheck #2 executes locally inside Rust -> status becomes ready, STILL zero extra ListJobResults!
      locallySynced = true;
      await client.dispatchActivity({ kind: "recheck_batch_local_visibility" });
      await flushMicrotasks(24);
      expect(listJobResultsCalls).toBe(1);
      expect(mockBindings.openedActivities[0]!.localVisibilityChecks).toHaveLength(2);
      expect(client.activityStore.getSnapshot().view_this_batch?.status).toBe("ready");
      expect(client.activityStore.getSnapshot().view_this_batch?.imported_work_ids).toEqual([
        "work-1",
        "work-2",
      ]);
    } finally {
      await client.close();
    }
  });

  it("P1 #2: transitions initial remote_management=false to true via app.setManagementAuthorization after verified probe, and fails closed on 401/403", async () => {
    let allowAuth = false;
    const fetchImpl: typeof fetch = async () => {
      if (!allowAuth) {
        return new Response(
          JSON.stringify({ code: "permission_denied", message: "Management header rejected" }),
          { status: 403, headers: { "Content-Type": "application/json" } },
        );
      }
      return new Response(JSON.stringify({ jobs: [] }), {
        status: 200,
        headers: { "Content-Type": "application/json" },
      });
    };

    // 1. Unauthorized management endpoint -> fails closed!
    const deniedBindings = createMockWasmBindings();
    const deniedBackend = createWasmWorkerBackend(deniedBindings.bindingsBridge, {
      fetchImpl,
      activityStalenessCheckIntervalMs: 0,
    });
    const { transport: tDenied } = createInMemoryWorkerTransport(deniedBackend);
    const deniedClient = new TroveUiWorkerClient(tDenied);
    try {
      await deniedClient.connectHttpsRemote({
        workspaceId: "ws-auth",
        url: "https://nas.example.test",
        token: "lib-ok",
        managementToken: "bad-mgmt-token",
        writable: true,
        managementAuthorized: true,
      });
      await flushMicrotasks(20);

      // Must NEVER have called setManagementAuthorization(false, true, ...) or openActivity!
      expect(deniedBindings.authCalls.some((c) => c.remoteManagement === true)).toBe(false);
      expect(deniedBindings.openedActivities).toHaveLength(0);
      expect(deniedClient.connectionStore.getSnapshot().capabilities.remote_management).toBe(false);
      expect(deniedClient.statusStore.getSnapshot().capabilities.activityAvailable).toBe(false);
      expect(deniedClient.activityStore.getSnapshot().availability).toMatchObject({
        available: false,
        reason_code: "unauthorized",
      });
    } finally {
      await deniedClient.close();
    }

    // 2. Authorized management endpoint -> probes, elevates remote_management false -> true, opens TroveUiActivity!
    allowAuth = true;
    const okBindings = createMockWasmBindings();
    const okBackend = createWasmWorkerBackend(okBindings.bindingsBridge, {
      fetchImpl,
      activityStalenessCheckIntervalMs: 0,
    });
    const { transport: tOk } = createInMemoryWorkerTransport(okBackend);
    const okClient = new TroveUiWorkerClient(tOk);
    try {
      await okClient.connectHttpsRemote({
        workspaceId: "ws-auth",
        url: "https://nas.example.test",
        token: "lib-ok",
        managementToken: "good-mgmt-token",
        writable: true,
        managementAuthorized: true,
      });
      await flushMicrotasks(20);

      expect(okBindings.authCalls).toEqual([
        { localManagement: false, remoteManagement: true, managementNodeId: "web-worker" },
      ]);
      expect(okBindings.openedActivities).toHaveLength(1);
      expect(okClient.connectionStore.getSnapshot().capabilities.remote_management).toBe(true);
      expect(okClient.statusStore.getSnapshot().capabilities.activityAvailable).toBe(true);
      expect(okClient.activityStore.getSnapshot().availability?.available).toBe(true);
    } finally {
      await okClient.close();
    }
  });

  it("P1 #3 & #4: never advertises retry or calls bare StartJob, and suppresses Pause/Resume fail-closed for non-resumable trove.browser jobs using real management.proto fields", async () => {
    const rpcCalls: string[] = [];
    const watchStreams: WatchStreamHandle[] = [];

    const fetchImpl: typeof fetch = async (input, init) => {
      const url = typeof input === "string" ? input : input instanceof URL ? input.toString() : input.url;
      const method = url.split("/").pop() ?? "";
      const body = decodeConnectRequestJson(init?.body);
      rpcCalls.push(method);

      if (method === "ListJobs") {
        // Real `management.proto` `Job` fields with server-authoritative `canPause` / `canResume`!
        return new Response(
          JSON.stringify({
            jobs: [
              {
                commandId: "job-resumable",
                sourceId: "feed:1",
                workspaceId: "ws-cap",
                providerId: "media-sync",
                state: "running",
                attempt: 1,
                revision: 2,
                targets: 2,
                canPause: true,
              },
              {
                commandId: "job-browser-capture",
                sourceId: "browser:tab-42",
                workspaceId: "ws-cap",
                providerId: "trove.browser",
                state: "running",
                attempt: 1,
                revision: 1,
                targets: 1,
                // Proto3 JSON omits false `canPause`/`canResume` for non-restartable capture jobs
              },
              {
                commandId: "job-failed",
                sourceId: "feed:2",
                workspaceId: "ws-cap",
                providerId: "media-sync",
                state: "failed",
                attempt: 1,
                revision: 3,
                errorId: "err-1",
                targets: 1,
              },
            ],
          }),
          { status: 200, headers: { "Content-Type": "application/json" } },
        );
      }

      if (method === "WatchJobProgress") {
        const created = createControllableConnectStream(
          String(body.commandId ?? ""),
          init?.signal ?? undefined,
        );
        watchStreams.push(created.handle);
        return created.response;
      }

      if (method === "PauseJob") {
        return new Response(
          JSON.stringify({
            commandId: body.commandId,
            sourceId: "feed:1",
            workspaceId: "ws-cap",
            providerId: "media-sync",
            state: "paused",
            pausedByUser: true,
            attempt: 1,
            revision: 3,
            canPause: false,
            canResume: true,
          }),
          { status: 200, headers: { "Content-Type": "application/json" } },
        );
      }

      if (method === "ResumeJob") {
        return new Response(
          JSON.stringify({
            commandId: body.commandId,
            sourceId: "feed:1",
            workspaceId: "ws-cap",
            providerId: "media-sync",
            state: "pending",
            pausedByUser: false,
            attempt: 1,
            revision: 4,
            canPause: true,
            canResume: false,
          }),
          { status: 200, headers: { "Content-Type": "application/json" } },
        );
      }

      if (method === "CancelJob") {
        return new Response(
          JSON.stringify({
            commandId: body.commandId,
            sourceId: "feed:1",
            workspaceId: "ws-cap",
            providerId: "media-sync",
            state: "cancelled",
            attempt: 1,
            revision: 5,
          }),
          { status: 200, headers: { "Content-Type": "application/json" } },
        );
      }

      return new Response(JSON.stringify({}), { status: 200, headers: { "Content-Type": "application/json" } });
    };

    const mockBindings = createMockWasmBindings();
    const backend = createWasmWorkerBackend(mockBindings.bindingsBridge, {
      fetchImpl,
      activityStalenessCheckIntervalMs: 0,
    });
    const { transport } = createInMemoryWorkerTransport(backend);
    const client = new TroveUiWorkerClient(transport);

    const render = mountReact(<WebWorkspaceView client={client} />);
    try {
      // Read-only library + authorized management -> rating blocked, resumable job controls enabled!
      // Writable library + authorized management -> resumable job controls enabled,
      // while non-resumable one-shot capture jobs suppress Pause/Resume fail-closed!
      await act(async () => {
        await client.connectHttpsRemote({
          workspaceId: "ws-cap",
          url: "https://nas.example.test",
          token: "rw-tok",
          managementToken: "mgmt-tok",
          writable: true,
          managementAuthorized: true,
        });
        await flushMicrotasks(24);
      });

      const jobs = client.activityStore.getSnapshot().jobs;
      expect(jobs).toHaveLength(3);
      // Resumable job: Pause allowed, Retry false
      expect(jobs[0]?.supports_pause).toBe(true);
      expect(jobs[0]?.can_pause).toBe(true);
      expect(jobs[0]?.supports_retry).toBe(false);
      // One-shot trove.browser capture job: Pause & Resume fail-closed false, Cancel allowed!
      expect(jobs[1]?.supports_pause).toBe(false);
      expect(jobs[1]?.can_pause).toBe(false);
      expect(jobs[1]?.supports_resume).toBe(false);
      expect(jobs[1]?.can_resume).toBe(false);
      expect(jobs[1]?.supports_cancel).toBe(true);
      // Failed job: Retry MUST be false (no replay descriptor for StartJob!)
      expect(jobs[2]?.supports_retry).toBe(false);
      expect(jobs[2]?.can_retry).toBe(false);

      const jobsNav = render.container.querySelector('[data-testid="sidebar-fixed-jobs"]');
      expect(jobsNav).not.toBeNull();
      await act(async () => {
        fireEvent(jobsNav!, "click");
        await flushMicrotasks(12);
      });

      const jobRows = render.container.querySelectorAll('[data-testid="progress-row"]');
      expect(jobRows).toHaveLength(3);
      expect(jobRows[0]?.querySelector('[data-testid="progress-action-pause"]')).not.toBeNull();
      expect(jobRows[1]?.querySelector('[data-testid="progress-action-pause"]')).toBeNull();
      expect(jobRows[1]?.querySelector('[data-testid="progress-action-resume"]')).toBeNull();
      expect(jobRows[1]?.querySelector('[data-testid="progress-action-cancel"]')).not.toBeNull();
      expect(jobRows[2]?.querySelector('[data-testid="progress-action-retry"]')).toBeNull();

      // Rejecting pause_job on non-resumable capture job BEFORE hitting network!
      await act(async () => {
        await expect(
          client.dispatchActivity({ kind: "pause_job", run_command_id: "job-browser-capture" }),
        ).rejects.toBeInstanceOf(WorkerRpcError);
      });
      expect(rpcCalls).not.toContain("PauseJob");

      // Rejecting legacy retry_job cleanly WITHOUT ever calling StartJob!
      await act(async () => {
        await expect(
          client.dispatchActivity({
            kind: "retry_job",
            run_command_id: "job-failed",
          } as unknown as Parameters<typeof client.dispatchActivity>[0]),
        ).rejects.toBeInstanceOf(WorkerRpcError);
      });
      expect(rpcCalls).not.toContain("StartJob");

      // Pause -> Resume (auto-rewatches pending!) -> Cancel on resumable job succeeds cleanly!
      await act(async () => {
        await client.dispatchActivity({ kind: "pause_job", run_command_id: "job-resumable" });
        await flushMicrotasks(24);
      });
      expect(client.activityStore.getSnapshot().jobs[0]?.progress.state).toBe("paused");
      expect(client.activityStore.getSnapshot().jobs[0]?.supports_resume).toBe(true);

      const watchesBeforeResume = watchStreams.length;
      await act(async () => {
        await client.dispatchActivity({ kind: "resume_job", run_command_id: "job-resumable" });
        await flushMicrotasks(24);
      });
      expect(client.activityStore.getSnapshot().jobs[0]?.progress.state).toBe("pending");
      expect(watchStreams.length).toBeGreaterThan(watchesBeforeResume);

      await act(async () => {
        await client.dispatchActivity({ kind: "cancel_job", run_command_id: "job-resumable" });
        await flushMicrotasks(24);
      });
      expect(client.activityStore.getSnapshot().jobs[0]?.progress.state).toBe("cancelled");
      expect(client.activityStore.getSnapshot().jobs[0]?.supports_retry).toBe(false);
      expect(rpcCalls).not.toContain("StartJob");
    } finally {
      for (const s of watchStreams) s.closeClean();
      render.cleanup();
      await client.close();
    }
  });
});

// ---------------------------------------------------------------------------
// (d) P1 #5, #6, #7, #8 Regressions
// ---------------------------------------------------------------------------

describe("Web activity P1 regressions (#5 re-watch recovery, #6 stale durable guard, #7 watch cleanup on listing removal, #8 strict close drain)", () => {
  it("P1 #5: cleanly re-acquires WatchJobProgress after InactiveUnobserved EOF AND after failed reconnect exhaustion", async () => {
    let jobState = "running";
    let watchOpenCount = 0;
    let failWatchesUntil = 0;
    const streams: WatchStreamHandle[] = [];

    const fetchImpl: typeof fetch = async (input, init) => {
      const url = typeof input === "string" ? input : input instanceof URL ? input.toString() : input.url;
      const method = url.split("/").pop() ?? "";
      const body = decodeConnectRequestJson(init?.body);

      if (method === "ListJobs") {
        return new Response(
          JSON.stringify({
            jobs: [
              {
                commandId: "job-recover",
                sourceId: "feed:rec",
                workspaceId: "ws-rec",
                providerId: "media-sync",
                state: jobState,
                attempt: 1,
                revision: watchOpenCount + 1,
              },
            ],
          }),
          { status: 200, headers: { "Content-Type": "application/json" } },
        );
      }
      if (method === "GetJob") {
        return new Response(
          JSON.stringify({
            commandId: "job-recover",
            sourceId: "feed:rec",
            workspaceId: "ws-rec",
            providerId: "media-sync",
            state: jobState,
            attempt: 1,
            revision: watchOpenCount + 1,
          }),
          { status: 200, headers: { "Content-Type": "application/json" } },
        );
      }
      if (method === "WatchJobProgress") {
        watchOpenCount += 1;
        if (watchOpenCount <= failWatchesUntil) {
          return new Response(JSON.stringify({ code: "unavailable", message: "transient drop" }), {
            status: 503,
            headers: { "Content-Type": "application/json" },
          });
        }
        const created = createControllableConnectStream(
          String(body.commandId ?? ""),
          init?.signal ?? undefined,
        );
        streams.push(created.handle);
        return created.response;
      }
      return new Response(JSON.stringify({}), { status: 200, headers: { "Content-Type": "application/json" } });
    };

    const mockBindings = createMockWasmBindings();
    const backend = createWasmWorkerBackend(mockBindings.bindingsBridge, {
      fetchImpl,
      activityStalenessCheckIntervalMs: 0,
    });
    const { transport } = createInMemoryWorkerTransport(backend);
    const client = new TroveUiWorkerClient(transport);

    try {
      await client.connectHttpsRemote({
        workspaceId: "ws-rec",
        url: "https://nas.example.test",
        token: "tok",
        writable: true,
        managementAuthorized: true,
      });
      await flushMicrotasks(24);
      expect(watchOpenCount).toBe(1);

      // Part A: Server sends `InactiveUnobserved` frame and closes stream cleanly -> MUST NOT spin-loop!
      streams[0]!.pushFrame({
        observationStatus: "PROGRESS_OBSERVATION_STATUS_INACTIVE_UNOBSERVED",
        state: "TASK_STATE_UNOBSERVED",
        durableState: "DURABLE_JOB_STATE_PENDING",
        attempt: 1,
        generation: 1,
        sequence: 1,
        observationId: "obs-inactive",
      });
      streams[0]!.closeClean();
      await flushMicrotasks(24);
      expect(watchOpenCount).toBe(1); // No watch -> GetJob -> watch loop!

      // Subsequent ListJobs refresh shows job running -> MUST cleanly re-acquire WatchJobProgress!
      jobState = "running";
      await client.dispatchActivity({
        kind: "load_jobs",
        status_filter: null,
        provider_filter: null,
        reset: true,
      });
      await flushMicrotasks(32);
      expect(watchOpenCount).toBe(2);

      // Part B: Stream receives a live frame, then drops abruptly and exhausts reconnect attempts (503) -> MUST recover on next manual refresh!
      streams[streams.length - 1]!.pushFrame({
        observationStatus: "PROGRESS_OBSERVATION_STATUS_LIVE",
        state: "TASK_STATE_RUNNING",
        phase: "TASK_PHASE_SOURCE_DOWNLOAD",
        attempt: 1,
        generation: 2,
        sequence: 1,
        observationId: "obs-live-before-drop",
        bytesDoneTotal: "10485760",
        bytesTotal: "104857600",
        totalKind: "TASK_TOTAL_KIND_EXACT",
        exactPercent: 10,
        percent: 10,
        ratePerSec: 4 * 1024 * 1024,
        etaSeconds: 22,
      });
      await flushMicrotasks(24);
      expect(client.activityStore.getSnapshot().jobs[0]?.progress.observation_status).toBe("live");

      failWatchesUntil = watchOpenCount + 6;
      streams[streams.length - 1]!.dropAbruptly();
      // The fixture returns immediate 503s. Drain the entire retry chain across
      // runtimes instead of assuming a fixed number of promise continuations.
      await new Promise<void>((resolve) => setTimeout(resolve, 0));
      const countAfterExhaustion = watchOpenCount;
      expect(countAfterExhaustion).toBeGreaterThanOrEqual(7); // 2 + 5 bounded reconnect attempts

      // Server comes back healthy; user triggers Refresh -> MUST cleanly release dead observation & open a fresh watch!
      failWatchesUntil = 0;
      await client.dispatchActivity({
        kind: "load_jobs",
        status_filter: null,
        provider_filter: null,
        reset: true,
      });
      await flushMicrotasks(32);
      expect(watchOpenCount).toBe(countAfterExhaustion + 1);
      const recoveredStream = streams[streams.length - 1]!;
      recoveredStream.pushFrame({
        observationStatus: "PROGRESS_OBSERVATION_STATUS_LIVE",
        state: "TASK_STATE_RUNNING",
        phase: "TASK_PHASE_SOURCE_DOWNLOAD",
        attempt: 1,
        generation: 3,
        sequence: 1,
        observationId: "obs-recovered",
        bytesDoneTotal: "52428800",
        bytesTotal: "104857600",
        totalKind: "TASK_TOTAL_KIND_EXACT",
        exactPercent: 50,
        percent: 50,
        ratePerSec: 8 * 1024 * 1024,
        etaSeconds: 6,
      });
      await flushMicrotasks(24);
      expect(client.activityStore.getSnapshot().jobs[0]?.progress.display_percent).toBe(50);
      expect(client.activityStore.getSnapshot().jobs[0]?.progress.observation_stale).toBe(false);
    } finally {
      for (const s of streams) s.closeClean();
      await client.close();
    }
  });

  it("P1 #6: delayed pre-Resume paused ListJobs response NEVER overwrites newer post-Resume running attempt", async () => {
    let listJobsCallCount = 0;
    let releaseStaleListJobs: (() => void) | null = null;
    const streams: WatchStreamHandle[] = [];

    const fetchImpl: typeof fetch = async (input, init) => {
      const url = typeof input === "string" ? input : input instanceof URL ? input.toString() : input.url;
      const method = url.split("/").pop() ?? "";
      const body = decodeConnectRequestJson(init?.body);

      if (method === "ListJobs") {
        listJobsCallCount += 1;
        // Call 1: verifyAuthorization probe; Call 2: initial load (job is paused at attempt 1, rev 2)
        if (listJobsCallCount <= 2) {
          return new Response(
            JSON.stringify({
              jobs: [
                {
                  commandId: "job-race",
                  sourceId: "feed:race",
                  workspaceId: "ws-race",
                  providerId: "media-sync",
                  state: "paused",
                  pausedByUser: true,
                  attempt: 1,
                  revision: 2,
                  canPause: false,
                  canResume: true,
                },
              ],
            }),
            { status: 200, headers: { "Content-Type": "application/json" } },
          );
        }
        // Call 3: concurrent slow ListJobs started BEFORE ResumeJob, returning stale `paused` attempt 1 rev 2!
        await new Promise<void>((resolvePromise) => {
          releaseStaleListJobs = resolvePromise;
        });
        return new Response(
          JSON.stringify({
            jobs: [
              {
                commandId: "job-race",
                sourceId: "feed:race",
                workspaceId: "ws-race",
                providerId: "media-sync",
                state: "paused",
                pausedByUser: true,
                attempt: 1,
                revision: 2,
                canPause: false,
                canResume: true,
              },
            ],
          }),
          { status: 200, headers: { "Content-Type": "application/json" } },
        );
      }

      if (method === "ResumeJob") {
        return new Response(
          JSON.stringify({
            commandId: "job-race",
            sourceId: "feed:race",
            workspaceId: "ws-race",
            providerId: "media-sync",
            state: "running",
            pausedByUser: false,
            attempt: 2,
            revision: 5,
            canPause: true,
            canResume: false,
          }),
          { status: 200, headers: { "Content-Type": "application/json" } },
        );
      }

      if (method === "WatchJobProgress") {
        const created = createControllableConnectStream(
          String(body.commandId ?? ""),
          init?.signal ?? undefined,
        );
        streams.push(created.handle);
        return created.response;
      }

      return new Response(JSON.stringify({}), { status: 200, headers: { "Content-Type": "application/json" } });
    };

    const mockBindings = createMockWasmBindings();
    const backend = createWasmWorkerBackend(mockBindings.bindingsBridge, {
      fetchImpl,
      activityStalenessCheckIntervalMs: 0,
    });
    const { transport } = createInMemoryWorkerTransport(backend);
    const client = new TroveUiWorkerClient(transport);

    try {
      await client.connectHttpsRemote({
        workspaceId: "ws-race",
        url: "https://nas.example.test",
        token: "tok",
        writable: true,
        managementAuthorized: true,
      });
      await flushMicrotasks(24);
      expect(client.activityStore.getSnapshot().jobs[0]?.progress.state).toBe("paused");

      // Start a slow ListJobs poll BEFORE ResumeJob!
      await client.dispatchActivity({
        kind: "load_jobs",
        status_filter: null,
        provider_filter: null,
        reset: true,
      });
      await flushMicrotasks(8);
      expect(releaseStaleListJobs).not.toBeNull();

      // ResumeJob runs & completes with newer running attempt 2, rev 5!
      await client.dispatchActivity({ kind: "resume_job", run_command_id: "job-race" });
      await flushMicrotasks(24);
      expect(client.activityStore.getSnapshot().jobs[0]?.progress.state).toBe("running");
      expect(client.activityStore.getSnapshot().jobs[0]?.progress.watermark.attempt).toBe(2);

      // Now deliver the delayed pre-Resume stale `paused` ListJobs response!
      releaseStaleListJobs!();
      await flushMicrotasks(24);

      // Job MUST remain `running` at attempt 2 (NEVER overwritten back to `paused`!)
      const finalJob = client.activityStore.getSnapshot().jobs[0]!;
      expect(finalJob.progress.state).toBe("running");
      expect(finalJob.progress.watermark.attempt).toBe(2);
    } finally {
      for (const s of streams) s.closeClean();
      await client.close();
    }
  });

  it("P1 #7: explicitly aborts and releases WatchJobProgress streams when jobs leave the listing without leaking", async () => {
    let activeListing = ["job-a", "job-b"];
    const abortedCommands: string[] = [];
    const streamsByCommand = new Map<string, WatchStreamHandle>();

    const fetchImpl: typeof fetch = async (input, init) => {
      const url = typeof input === "string" ? input : input instanceof URL ? input.toString() : input.url;
      const method = url.split("/").pop() ?? "";
      const body = decodeConnectRequestJson(init?.body);

      if (method === "ListJobs") {
        return new Response(
          JSON.stringify({
            jobs: activeListing.map((id) => ({
              commandId: id,
              sourceId: `feed:${id}`,
              workspaceId: "ws-leak",
              providerId: "media-sync",
              state: "running",
              attempt: 1,
              revision: 1,
            })),
          }),
          { status: 200, headers: { "Content-Type": "application/json" } },
        );
      }

      if (method === "WatchJobProgress") {
        const cmdId = String(body.commandId ?? "");
        const created = createControllableConnectStream(cmdId, init?.signal ?? undefined, () => {
          abortedCommands.push(cmdId);
        });
        streamsByCommand.set(cmdId, created.handle);
        return created.response;
      }

      return new Response(JSON.stringify({}), { status: 200, headers: { "Content-Type": "application/json" } });
    };

    const mockBindings = createMockWasmBindings();
    const backend = createWasmWorkerBackend(mockBindings.bindingsBridge, {
      fetchImpl,
      activityStalenessCheckIntervalMs: 0,
    });
    const { transport } = createInMemoryWorkerTransport(backend);
    const client = new TroveUiWorkerClient(transport);

    try {
      await client.connectHttpsRemote({
        workspaceId: "ws-leak",
        url: "https://nas.example.test",
        token: "tok",
        writable: true,
        managementAuthorized: true,
      });
      await flushMicrotasks(24);
      expect(streamsByCommand.size).toBe(2);
      expect(abortedCommands).toEqual([]);

      // Listing refreshes and `job-a` leaves the listing (only `job-b` remains)!
      activeListing = ["job-b"];
      await client.dispatchActivity({
        kind: "load_jobs",
        status_filter: null,
        provider_filter: null,
        reset: true,
      });
      await flushMicrotasks(32);

      // `job-a`'s watch stream MUST be aborted; `job-b`'s watch stream MUST remain live!
      expect(abortedCommands).toEqual(["job-a"]);
      expect(streamsByCommand.get("job-a")?.isAborted()).toBe(true);
      expect(streamsByCommand.get("job-b")?.isAborted()).toBe(false);
      expect(client.activityStore.getSnapshot().active_observation_counts["job-a"]).toBeUndefined();
      expect(client.activityStore.getSnapshot().active_observation_counts["job-b"]).toBe(1);

      // Listing filters out `job-b` too -> second stream aborts cleanly!
      activeListing = [];
      await client.dispatchActivity({
        kind: "load_jobs",
        status_filter: "failed",
        provider_filter: null,
        reset: true,
      });
      await flushMicrotasks(32);

      expect(abortedCommands).toEqual(["job-a", "job-b"]);
      expect(streamsByCommand.get("job-b")?.isAborted()).toBe(true);
      expect(Object.keys(client.activityStore.getSnapshot().active_observation_counts)).toHaveLength(0);
    } finally {
      await client.close();
    }
  });

  it("P1 #8: close() waits until EVERY deferred in-flight fetch AND deferred stream reader.cancel() settles before resolving", async () => {
    let listJobsCalls = 0;
    let settleDeferredFetch: (() => void) | null = null;
    let settleDeferredReaderCancel: (() => void) | null = null;
    let readerCancelCalled = false;

    const fetchImpl: typeof fetch = async (input) => {
      const url = typeof input === "string" ? input : input instanceof URL ? input.toString() : input.url;
      const method = url.split("/").pop() ?? "";

      if (method === "ListJobs") {
        listJobsCalls += 1;
        if (listJobsCalls <= 2) {
          return new Response(
            JSON.stringify({
              jobs: [
                {
                  commandId: "job-drain",
                  sourceId: "feed:drain",
                  workspaceId: "ws-drain",
                  providerId: "media-sync",
                  state: "running",
                  attempt: 1,
                  revision: 1,
                },
              ],
            }),
            { status: 200, headers: { "Content-Type": "application/json" } },
          );
        }
        // Call 3: deferred fetch that does NOT immediately reject on abort — stays pending until explicitly settled!
        await new Promise<void>((resolvePromise) => {
          settleDeferredFetch = resolvePromise;
        });
        return new Response(JSON.stringify({ jobs: [] }), {
          status: 200,
          headers: { "Content-Type": "application/json" },
        });
      }

      if (method === "WatchJobProgress") {
        // Stream whose `cancel()` returns a deferred promise so we prove `close()` awaits reader drainage!
        const stream = new ReadableStream<Uint8Array>({
          start() {
            // Stay open waiting for chunks
          },
          cancel() {
            readerCancelCalled = true;
            return new Promise<void>((resolvePromise) => {
              settleDeferredReaderCancel = resolvePromise;
            });
          },
        });
        return new Response(stream, {
          status: 200,
          headers: { "Content-Type": "application/connect+json" },
        });
      }

      return new Response(JSON.stringify({}), { status: 200, headers: { "Content-Type": "application/json" } });
    };

    const mockBindings = createMockWasmBindings();
    const backend = createWasmWorkerBackend(mockBindings.bindingsBridge, {
      fetchImpl,
      activityStalenessCheckIntervalMs: 0,
    });
    const { transport } = createInMemoryWorkerTransport(backend);
    const client = new TroveUiWorkerClient(transport);

    await client.connectHttpsRemote({
      workspaceId: "ws-drain",
      url: "https://nas.example.test",
      token: "tok",
      writable: true,
      managementAuthorized: true,
    });
    await flushMicrotasks(24);

    // Kick off a deferred in-flight ListJobs fetch while WatchJobProgress reader is open!
    await client.dispatchActivity({
      kind: "load_jobs",
      status_filter: null,
      provider_filter: null,
      reset: true,
    });
    await flushMicrotasks(8);
    expect(settleDeferredFetch).not.toBeNull();

    let closeSettled = false;
    const closePromise = client.close().then((report) => {
      closeSettled = true;
      return report;
    });
    await flushMicrotasks(24);

    // Reader cancel MUST have been invoked, AND close() MUST NOT resolve while deferred fetch & reader cancel are pending!
    expect(readerCancelCalled).toBe(true);
    expect(settleDeferredReaderCancel).not.toBeNull();
    expect(closeSettled).toBe(false);

    // Settle only the deferred fetch -> close() MUST STILL wait for deferred reader cancel!
    settleDeferredFetch!();
    await flushMicrotasks(24);
    expect(closeSettled).toBe(false);

    // Now settle deferred reader cancel -> close() immediately completes cleanly!
    settleDeferredReaderCancel!();
    const report = await closePromise;
    expect(closeSettled).toBe(true);
    expect(report.clean).toBe(true);
    expect(report.drainedSessions).toContain("activity_executor");
    expect(report.drainedSessions).toContain("activity");
  });
});

// ---------------------------------------------------------------------------
// (e) Unavailable Modes, Mid-Session 401 Revocation, Cross-Surface Resync & Journal Replay
// ---------------------------------------------------------------------------

describe("Web activity worker contract (e): unavailable modes, mid-session 401 revocation, cross-surface resync & rating journal", () => {
  it("surfaces exact unavailable states across modes and revokes ALL sibling domains on mid-session 401", async () => {
    let mgmtCalls = 0;
    let revokeMidSession = false;

    const fetchImpl: typeof fetch = async (input) => {
      mgmtCalls += 1;
      const url = typeof input === "string" ? input : input instanceof URL ? input.toString() : input.url;
      const method = url.split("/").pop() ?? "";
      if (revokeMidSession) {
        return new Response(
          JSON.stringify({ code: "unauthenticated", message: "Management token revoked" }),
          { status: 401, headers: { "Content-Type": "application/json" } },
        );
      }
      if (method === "ListJobs") {
        return new Response(JSON.stringify({ jobs: [] }), {
          status: 200,
          headers: { "Content-Type": "application/json" },
        });
      }
      return new Response(JSON.stringify({}), { status: 200, headers: { "Content-Type": "application/json" } });
    };

    const mockBindings = createMockWasmBindings();
    const backend = createWasmWorkerBackend(mockBindings.bindingsBridge, {
      detectOpfs: async () => true,
      fetchImpl,
      activityStalenessCheckIntervalMs: 0,
    });
    const { transport } = createInMemoryWorkerTransport(backend);
    const client = new TroveUiWorkerClient(transport);

    // Observe the actual promise discarded by the sidebar click handler.
    const hostClient = createWebTroveHostClient({ client });
    const dispatch = hostClient.dispatchWorkspace;
    let navigation: Promise<void> | undefined;
    hostClient.dispatchWorkspace = (intent) => {
      navigation = dispatch(intent);
      return navigation;
    };

    // Without a coordinator the shell has no selected tab. Exercise the panel
    // directly against the same live worker stores in those two states.
    const workspace = (showUnavailablePanel = false) => (
      <>
        <WebWorkspaceView client={client} hostClient={hostClient} />
        {showUnavailablePanel && (
          <JobsActivityPanel
            store={client.activityStore}
            connection={client.connectionStore.getSnapshot()}
            canControlJobs={client.capabilitiesStore.getSnapshot().canControlJobs}
            onIntent={(intent) => void client.dispatchActivity(intent)}
          />
        )}
      </>
    );
    const render = mountReact(workspace());
    const openActivityTab = async (connected = true) => {
      const jobsNav = render.container.querySelector('[data-testid="sidebar-fixed-jobs"]');
      expect(jobsNav).not.toBeNull();
      await act(async () => {
        navigation = undefined;
        fireEvent(jobsNav!, "click");
        expect(navigation).toBeDefined();
        if (connected) {
          await navigation;
        } else {
          await expect(navigation).rejects.toMatchObject({ code: "failed_precondition" });
        }
        await flushMicrotasks(12);
      });
    };
    try {
      // 1. Disconnected
      await openActivityTab(false);
      expect(render.container.querySelector('[data-status="Offline"]')).not.toBeNull();
      render.rerender(workspace(true));
      expect(client.workspaceStore.getSnapshot().active_fixed_entry).toBeNull();
      expect(
        render.container.querySelector('[data-testid="jobs-activity-unavailable"]')?.getAttribute(
          "data-unavailable-reason-code",
        ),
      ).toBe("disconnected");
      expect(render.container.querySelector('[data-testid="activity-refresh-button"]')?.disabled).toBe(true);

      // 2. OPFS-only
      render.rerender(workspace());
      await act(async () => {
        await client.connectOpfsLocal({ workspaceId: "ws-opfs", storageKey: "opfs-k" });
        await flushMicrotasks(12);
      });
      await openActivityTab();
      expect(mgmtCalls).toBe(0);
      expect(
        render.container.querySelector('[data-testid="jobs-activity-unavailable"]')?.getAttribute(
          "data-unavailable-reason-code",
        ),
      ).toBe("opfs_local_only");
      await act(async () => {
        await expect(
          client.dispatchActivity({
            kind: "load_jobs",
            status_filter: null,
            provider_filter: null,
            reset: true,
          }),
        ).rejects.toBeInstanceOf(WorkerRpcError);
      });

      // 3. Read-only HTTPS remote without management
      await act(async () => {
        await client.connectHttpsRemote({
          workspaceId: "ws-r",
          url: "https://nas.example.test",
          token: "tok",
          writable: false,
          managementAuthorized: false,
        });
        await flushMicrotasks(12);
      });
      await openActivityTab();
      expect(mgmtCalls).toBe(0);
      expect(
        render.container.querySelector('[data-testid="jobs-activity-unavailable"]')?.getAttribute(
          "data-unavailable-reason-code",
        ),
      ).toBe("read_only_no_management");

      // 4. Writable HTTPS remote without management
      await act(async () => {
        await client.connectHttpsRemote({
          workspaceId: "ws-r",
          url: "https://nas.example.test",
          token: "tok",
          writable: true,
          managementAuthorized: false,
        });
        await flushMicrotasks(12);
      });
      await openActivityTab();
      expect(mgmtCalls).toBe(0);
      expect(
        render.container.querySelector('[data-testid="jobs-activity-unavailable"]')?.getAttribute(
          "data-unavailable-reason-code",
        ),
      ).toBe("management_unauthorized");
      expect(render.container.querySelector('[data-testid="activity-unavailable-notice"]')?.textContent).toBe(
        WEB_CAPABILITY_REASONS.ACTIVITY_UNAVAILABLE,
      );

      // 5. Authorized HTTPS management connects cleanly, THEN mid-session 401 revokes ALL sibling domains!
      await act(async () => {
        await client.connectHttpsRemote({
          workspaceId: "ws-r",
          url: "https://nas.example.test",
          token: "valid-tok",
          managementToken: "valid-mgmt",
          writable: true,
          managementAuthorized: true,
        });
        await flushMicrotasks(24);
      });
      expect(client.viewStore.getSnapshot().rows).toHaveLength(1);

      await openActivityTab();
      expect(client.workspaceStore.getSnapshot().active_fixed_entry).toBe("jobs");

      // This immediate 401 invalidates the route before its acknowledgement.
      // No old-owner decision may be delivered after all domains were cleared.
      const decisions: (string | null)[] = [];
      const callsBefore = mgmtCalls;
      revokeMidSession = true;
      await act(async () => {
        await expect(client.dispatchActivity({
          kind: "load_jobs",
          status_filter: null,
          provider_filter: null,
          reset: true,
        }, decision => decisions.push(decision))).rejects.toMatchObject({ code: "cancelled" });
        await flushMicrotasks(24);
      });
      expect(client.workspaceStore.getSnapshot().active_fixed_entry).toBeNull();
      expect(mgmtCalls).toBeGreaterThan(callsBefore);
      expect(decisions).toEqual([]);

      expect(client.connectionStore.getSnapshot().phase).toBe("unauthorized");
      expect(client.viewStore.getSnapshot().rows).toHaveLength(0);
      expect(client.activityStore.getSnapshot().jobs).toHaveLength(0);
      expect(client.activityStore.getSnapshot().availability).toMatchObject({
        available: false,
        reason_code: "unauthorized",
      });
      expect(render.container.querySelector('[data-status="Unauthorized"]')).not.toBeNull();
      await openActivityTab(false);
      expect(client.workspaceStore.getSnapshot().active_fixed_entry).toBeNull();
      render.rerender(workspace(true));
      expect(
        render.container.querySelector('[data-testid="jobs-activity-unavailable"]')?.getAttribute(
          "data-unavailable-reason-code",
        ),
      ).toBe("unauthorized");
      expect(render.container.querySelector('[data-testid="activity-refresh-button"]')?.disabled).toBe(true);
    } finally {
      render.cleanup();
      await client.close();
    }
  });

  it("keeps MediaStage video mounted across switches, preserves terminal state & units across restart, folds D06 counts, and replays u64::MAX ratings", async () => {
    const sharedJournalStorage = createMemoryCommandJournalStorage();
    const watch: { handle: WatchStreamHandle | null } = { handle: null };
    let durableState = "running";

    const fetchImpl: typeof fetch = async (input, init) => {
      const url = typeof input === "string" ? input : input instanceof URL ? input.toString() : input.url;
      const method = url.split("/").pop() ?? "";
      const body = decodeConnectRequestJson(init?.body);

      if (method === "ListJobs" || method === "GetJob") {
        const job = {
          commandId: "job-cross",
          sourceId: "feed:cross",
          workspaceId: "ws-cross",
          providerId: "media-ingest",
          state: durableState,
          attempt: 1,
          revision: durableState === "completed" ? 8 : 2,
          knownBytes: "209715200",
          bytesDoneTotal: durableState === "completed" ? "209715200" : "104857600",
          targets: 3,
          publishedFiles: durableState === "completed" ? 3 : 0,
        };
        return new Response(
          JSON.stringify(method === "ListJobs" ? { jobs: [job] } : job),
          { status: 200, headers: { "Content-Type": "application/json" } },
        );
      }

      if (method === "WatchJobProgress") {
        const created = createControllableConnectStream(
          String(body.commandId ?? ""),
          init?.signal ?? undefined,
        );
        watch.handle = created.handle;
        return created.response;
      }

      if (method === "ListJobResults") {
        return new Response(
          JSON.stringify({
            coverage: "complete",
            summary: {
              processedCount: 3,
              addedProjectedFiles: 3,
              updatedProjectedFiles: 0,
              importedFileCount: 3,
              importedWorkCount: 2,
              unchangedCount: 0,
              confirmedSkipCount: 0,
              skippedCount: 0,
              failedCount: 0,
              quarantinedCount: 0,
              directoryCount: 0,
              totalTargets: 3,
              importedFileIds: ["file-1", "file-2", "file-3"],
              importedWorkIds: ["work-1", "work-2"],
            },
            results: [],
          }),
          { status: 200, headers: { "Content-Type": "application/json" } },
        );
      }

      return new Response(JSON.stringify({}), { status: 200, headers: { "Content-Type": "application/json" } });
    };

    // Worker #1
    const mockBindings1 = createMockWasmBindings();
    mockBindings1.setActionMode("unknown_reconcile");
    const backend1 = createWasmWorkerBackend(mockBindings1.bindingsBridge, {
      fetchImpl,
      activityStalenessCheckIntervalMs: 0,
    });
    const { transport: t1 } = createInMemoryWorkerTransport(backend1, {
      commandJournal: new WebCommandJournal(sharedJournalStorage),
    });
    const client1 = new TroveUiWorkerClient(t1);

    function HarnessShell({ activeClient }: { readonly activeClient: TroveUiWorkerClient }) {
      const [surface, setSurface] = useState<WebAppSurface>("media");
      return (
        <WebSurfaceShell
          surfaceMode={surface}
          onSwitchSurface={setSurface}
          mediaStage={<video data-testid="persistent-media-video" />}
          workspace={<WebWorkspaceView client={activeClient} />}
        />
      );
    }

    const render = mountReact(<HarnessShell activeClient={client1} />);
    try {
      const videoBeforeSwitch = render.container.querySelector('[data-testid="persistent-media-video"]');
      expect(videoBeforeSwitch).not.toBeNull();

      await act(async () => {
        fireEvent(render.container.querySelector('[data-testid="surface-tab-workspace"]')!, "click");
        await client1.connectHttpsRemote({
          workspaceId: "ws-cross",
          url: "https://nas.example.test",
          token: "tok",
          writable: true,
          managementAuthorized: true,
        });
        await flushMicrotasks(24);
      });
      expect(render.container.querySelector('[data-testid="persistent-media-video"]')).toBe(
        videoBeforeSwitch,
      );

      await act(async () => {
        watch.handle!.pushFrame({
          observationStatus: "PROGRESS_OBSERVATION_STATUS_LIVE",
          state: "TASK_STATE_RUNNING",
          phase: "TASK_PHASE_TRANSCODE",
          attempt: 1,
          generation: 1,
          sequence: 1,
          observationId: "obs-cross-1",
          bytesDoneTotal: "104857600",
          bytesTotal: "209715200",
          totalKind: "TASK_TOTAL_KIND_EXACT",
          exactPercent: 50,
          percent: 50,
          ratePerSec: 8 * 1024 * 1024,
          etaSeconds: 12,
          sampledAtMs: 1000,
          stageMeters: [
            { phase: "TASK_PHASE_SOURCE_DOWNLOAD", unit: "TASK_UNIT_BYTES", completed: "209715200", total: "209715200", totalKind: "TASK_TOTAL_KIND_EXACT" },
            { phase: "TASK_PHASE_TRANSCODE", unit: "TASK_UNIT_MEDIA_MICROSECONDS", completed: "45000000", total: "90000000", totalKind: "TASK_TOTAL_KIND_EXACT", ratePerSec: 2_000_000, etaSeconds: 22 },
          ],
        });
        durableState = "completed";
        watch.handle!.pushFrame({
          observationStatus: "PROGRESS_OBSERVATION_STATUS_COMPLETED",
          state: "TASK_STATE_SUCCEEDED",
          phase: "TASK_PHASE_DONE",
          attempt: 1,
          generation: 1,
          sequence: 2,
          observationId: "obs-cross-1",
          bytesDoneTotal: "209715200",
          bytesTotal: "209715200",
          totalKind: "TASK_TOTAL_KIND_EXACT",
          exactPercent: 100,
          percent: 100,
          sampledAtMs: 2000,
          stageMeters: [
            { phase: "TASK_PHASE_SOURCE_DOWNLOAD", unit: "TASK_UNIT_BYTES", completed: "209715200", total: "209715200", totalKind: "TASK_TOTAL_KIND_EXACT" },
            { phase: "TASK_PHASE_TRANSCODE", unit: "TASK_UNIT_MEDIA_MICROSECONDS", completed: "90000000", total: "90000000", totalKind: "TASK_TOTAL_KIND_EXACT" },
          ],
        });
        // Delayed non-terminal frame MUST NEVER regress terminal succeeded job!
        watch.handle!.pushFrame({
          observationStatus: "PROGRESS_OBSERVATION_STATUS_LIVE",
          state: "TASK_STATE_RUNNING",
          phase: "TASK_PHASE_TRANSCODE",
          attempt: 1,
          generation: 1,
          sequence: 3,
          observationId: "obs-cross-1",
          bytesDoneTotal: "120000000",
          bytesTotal: "209715200",
          totalKind: "TASK_TOTAL_KIND_EXACT",
          exactPercent: 57,
          percent: 57,
          sampledAtMs: 2100,
        });
        await flushMicrotasks(24);
      });

      const finishedJob = client1.activityStore.getSnapshot().jobs[0]!;
      expect(finishedJob.progress.state).toBe("succeeded");
      expect(finishedJob.progress.display_percent).toBe(100);
      expect(finishedJob.progress.stage_meters.map((m) => m.unit)).toEqual([
        "bytes",
        "media_microseconds",
      ]);

      await act(async () => {
        await client1.dispatchActivity({ kind: "open_view_this_batch", run_command_id: "job-cross" });
        await flushMicrotasks(20);
      });
      const jobsNav = render.container.querySelector('[data-testid="sidebar-fixed-jobs"]');
      expect(jobsNav).not.toBeNull();
      await act(async () => {
        fireEvent(jobsNav!, "click");
        await flushMicrotasks(12);
      });
      const batch = client1.activityStore.getSnapshot().view_this_batch!;
      expect(batch.status).toBe("ready");
      expect(batch.imported_file_total).toBe(3);
      expect(batch.imported_work_total).toBe(2);
      expect(render.container.querySelector('[data-testid="batch-files-count"]')?.textContent).toContain("3");
      expect(render.container.querySelector('[data-testid="batch-works-count"]')?.textContent).toContain("2");

      await act(async () => {
        await client1.rateWork(
          "work-1",
          5,
          [{ peer_id: U64_MAX_PEER_ID, counter: 10 }],
          { previousRating100: 60 },
        );
        await flushMicrotasks(12);
      });

      await act(async () => {
        fireEvent(render.container.querySelector('[data-testid="surface-tab-media"]')!, "click");
        await flushMicrotasks(8);
      });
      expect(render.container.querySelector('[data-testid="persistent-media-video"]')).toBe(
        videoBeforeSwitch,
      );

      await act(async () => {
        await client1.disconnect("offline", "Network interrupted");
        await client1.close();
      });
    } finally {
      watch.handle?.closeClean();
      render.cleanup();
    }

    // Worker #2 sharing durable WebCommandJournal
    const mockBindings2 = createMockWasmBindings();
    mockBindings2.setActionMode("succeed");
    const backend2 = createWasmWorkerBackend(mockBindings2.bindingsBridge, {
      fetchImpl,
      activityStalenessCheckIntervalMs: 0,
    });
    const { transport: t2 } = createInMemoryWorkerTransport(backend2, {
      commandJournal: new WebCommandJournal(sharedJournalStorage),
    });
    const client2 = new TroveUiWorkerClient(t2);
    try {
      await client2.connectHttpsRemote({
        workspaceId: "ws-cross",
        url: "https://nas.example.test",
        token: "tok",
        writable: true,
        managementAuthorized: true,
      });
      await flushMicrotasks(24);

      const reconnectedJob = client2.activityStore.getSnapshot().jobs[0]!;
      expect(reconnectedJob.progress.state).toBe("succeeded");
      expect(reconnectedJob.progress.display_percent).toBe(100);

      const replayedRate = mockBindings2.dispatchedActions.find(
        (intent) => intent.kind === "rate_work" && intent.work_id === "work-1",
      );
      expect(replayedRate).toBeDefined();
      if (replayedRate?.kind === "rate_work") {
        expect(replayedRate.expected_version).toEqual([{ peer_id: U64_MAX_PEER_ID, counter: 10 }]);
        expect(replayedRate.input).toEqual({ kind: "stars", stars: 5 });
      }
      await expect(client2.rateWork("work-1", 4)).resolves.toBeDefined();
    } finally {
      await client2.close();
    }
  });
});

// ---------------------------------------------------------------------------
// (f) Authoritative `Job.can_pause` / `Job.can_resume`: UUID one-shot capture
//     vs restartable subscription (no source-prefix heuristics!)
// ---------------------------------------------------------------------------

describe("Web activity authoritative can_pause / can_resume: UUID one-shot capture vs restartable subscription", () => {
  it("consumes proto3 camelCase, snake_case, and omitted defaults fail-closed and strictly obeys server booleans across live streaming & Pause/Resume transitions", async () => {
    // 1) Pure wire mapping contract: proto3 JSON camelCase, snake_case, and omitted defaults.
    const uuidCaptureOmitted = mapWireJobToRustRow(
      {
        commandId: "cmd-uuid-omitted",
        sourceId: "01941234-5678-7abc-8def-111111111111",
        workspaceId: "ws-auth-caps",
        providerId: "media-sync",
        state: "running",
        attempt: 1,
        revision: 1,
      },
      "nas-1",
      "ws-auth-caps",
    );
    expect(uuidCaptureOmitted?.row.supports_pause).toBe(false);
    expect(uuidCaptureOmitted?.row.supports_resume).toBe(false);
    expect(uuidCaptureOmitted?.row.server_can_pause).toBe(false);
    expect(uuidCaptureOmitted?.row.server_can_resume).toBe(false);
    expect(uuidCaptureOmitted?.capabilities).toEqual({ canPause: false, canResume: false });

    const snakeCaseRestartable = mapWireJobToRustRow(
      {
        command_id: "cmd-snake-paused",
        source_id: "01941234-5678-7abc-8def-222222222222",
        workspace_id: "ws-auth-caps",
        provider_id: "media-sync",
        state: "paused",
        can_pause: false,
        can_resume: true,
      },
      "nas-1",
      "ws-auth-caps",
    );
    expect(snakeCaseRestartable?.row.supports_pause).toBe(false);
    expect(snakeCaseRestartable?.row.supports_resume).toBe(true);
    expect(snakeCaseRestartable?.row.server_can_pause).toBe(false);
    expect(snakeCaseRestartable?.row.server_can_resume).toBe(true);
    expect(snakeCaseRestartable?.capabilities).toEqual({ canPause: false, canResume: true });

    // Strict fail-closed boolean parsing: ONLY JS boolean `true` maps to `true`;
    // `undefined`, `false`, `"false"`, `"true"`, `1`, `{}`, `null` MUST all map to `false`!
    const nonTrueValues: readonly unknown[] = [undefined, null, false, "false", "true", 1, {}];
    for (const val of nonTrueValues) {
      for (const fieldStyle of ["camel", "snake"] as const) {
        const runningMapped = mapWireJobToRustRow(
          {
            commandId: `cmd-bad-pause-${fieldStyle}`,
            workspaceId: "ws-auth-caps",
            providerId: "media-sync",
            state: "running",
            ...(fieldStyle === "camel" ? { canPause: val } : { can_pause: val }),
          },
          "nas-1",
          "ws-auth-caps",
        );
        expect(runningMapped?.row.server_can_pause).toBe(false);
        expect(runningMapped?.row.supports_pause).toBe(false);
        expect(runningMapped?.capabilities.canPause).toBe(false);

        const pausedMapped = mapWireJobToRustRow(
          {
            commandId: `cmd-bad-resume-${fieldStyle}`,
            workspaceId: "ws-auth-caps",
            providerId: "media-sync",
            state: "paused",
            ...(fieldStyle === "camel" ? { canResume: val } : { can_resume: val }),
          },
          "nas-1",
          "ws-auth-caps",
        );
        expect(pausedMapped?.row.server_can_resume).toBe(false);
        expect(pausedMapped?.row.supports_resume).toBe(false);
        expect(pausedMapped?.capabilities.canResume).toBe(false);
      }
    }
    for (const fieldStyle of ["camel", "snake"] as const) {
      const runningTrue = mapWireJobToRustRow(
        {
          commandId: `cmd-true-pause-${fieldStyle}`,
          workspaceId: "ws-auth-caps",
          providerId: "media-sync",
          state: "running",
          ...(fieldStyle === "camel" ? { canPause: true } : { can_pause: true }),
        },
        "nas-1",
        "ws-auth-caps",
      );
      expect(runningTrue?.row.server_can_pause).toBe(true);
      expect(runningTrue?.row.supports_pause).toBe(true);
      expect(runningTrue?.capabilities.canPause).toBe(true);

      const pausedTrue = mapWireJobToRustRow(
        {
          commandId: `cmd-true-resume-${fieldStyle}`,
          workspaceId: "ws-auth-caps",
          providerId: "media-sync",
          state: "paused",
          ...(fieldStyle === "camel" ? { canResume: true } : { can_resume: true }),
        },
        "nas-1",
        "ws-auth-caps",
      );
      expect(pausedTrue?.row.server_can_resume).toBe(true);
      expect(pausedTrue?.row.supports_resume).toBe(true);
      expect(pausedTrue?.capabilities.canResume).toBe(true);
    }

    // 2) Full end-to-end Web Worker + JobsActivityPanel flow contrasting:
    //    - UUID-source one-shot capture (`canPause` omitted / `false`, `canResume: false`)
    //    - Normal restartable subscription (`canPause: true` while running -> `canResume: true` while paused)
    //    - Paused disabled subscription (`state: "paused"`, `canPause: false`, `canResume: false`)
    const rpcCalls: Array<{ readonly method: string; readonly commandId?: string }> = [];
    const watchStreams = new Map<string, WatchStreamHandle>();

    const fetchImpl: typeof fetch = async (input, init) => {
      const url = typeof input === "string" ? input : input instanceof URL ? input.toString() : input.url;
      const method = url.split("/").pop() ?? "";
      const body = decodeConnectRequestJson(init?.body);
      rpcCalls.push({
        method,
        ...(typeof body.commandId === "string" ? { commandId: body.commandId } : {}),
      });

      if (method === "ListJobs") {
        return new Response(
          JSON.stringify({
            jobs: [
              {
                // UUID-source one-shot browser capture: same providerId as subscriptions, UUID sourceId,
                // proto3 JSON omits false `canPause` and `canResume`!
                commandId: "job-uuid-capture",
                sourceId: "01941234-5678-7abc-8def-999999999999",
                workspaceId: "ws-auth-caps",
                providerId: "media-sync",
                state: "running",
                attempt: 1,
                revision: 1,
                targets: 1,
              },
              {
                // Restartable subscription job with UUID sourceId and explicit server `canPause: true`!
                commandId: "job-sub-restartable",
                sourceId: "01941234-5678-7abc-8def-aaaaaaaaaaaa",
                workspaceId: "ws-auth-caps",
                providerId: "media-sync",
                state: "running",
                attempt: 1,
                revision: 2,
                targets: 2,
                canPause: true,
                canResume: false,
              },
              {
                // Paused job whose subscription was disabled -> server sets `canResume: false`!
                commandId: "job-paused-disabled",
                sourceId: "01941234-5678-7abc-8def-bbbbbbbbbbbb",
                workspaceId: "ws-auth-caps",
                providerId: "media-sync",
                state: "paused",
                pausedByUser: true,
                attempt: 1,
                revision: 3,
                targets: 1,
                canPause: false,
                canResume: false,
              },
            ],
          }),
          { status: 200, headers: { "Content-Type": "application/json" } },
        );
      }

      if (method === "WatchJobProgress") {
        const cmdId = String(body.commandId ?? "");
        const created = createControllableConnectStream(cmdId, init?.signal ?? undefined);
        watchStreams.set(cmdId, created.handle);
        return created.response;
      }

      if (method === "PauseJob") {
        return new Response(
          JSON.stringify({
            commandId: body.commandId,
            sourceId: "01941234-5678-7abc-8def-aaaaaaaaaaaa",
            workspaceId: "ws-auth-caps",
            providerId: "media-sync",
            state: "paused",
            pausedByUser: true,
            attempt: 1,
            revision: 3,
            canPause: false,
            canResume: true,
          }),
          { status: 200, headers: { "Content-Type": "application/json" } },
        );
      }

      if (method === "ResumeJob") {
        return new Response(
          JSON.stringify({
            commandId: body.commandId,
            sourceId: "01941234-5678-7abc-8def-aaaaaaaaaaaa",
            workspaceId: "ws-auth-caps",
            providerId: "media-sync",
            state: "pending",
            pausedByUser: false,
            attempt: 2,
            revision: 4,
            canPause: true,
            canResume: false,
          }),
          { status: 200, headers: { "Content-Type": "application/json" } },
        );
      }

      return new Response(JSON.stringify({}), { status: 200, headers: { "Content-Type": "application/json" } });
    };

    const mockBindings = createMockWasmBindings();
    const backend = createWasmWorkerBackend(mockBindings.bindingsBridge, {
      fetchImpl,
      activityStalenessCheckIntervalMs: 0,
    });
    const { transport } = createInMemoryWorkerTransport(backend);
    const client = new TroveUiWorkerClient(transport);

    const render = mountReact(
      <JobsActivityPanel
        store={client.activityStore}
        canControlJobs={true}
        onIntent={(intent) => {
          void client.dispatchActivity(intent);
        }}
      />,
    );

    try {
      await act(async () => {
        await client.connectHttpsRemote({
          workspaceId: "ws-auth-caps",
          url: "https://nas.example.test",
          token: "tok",
          managementToken: "mgmt-tok",
          writable: true,
          managementAuthorized: true,
        });
        await flushMicrotasks(24);
      });

      // Push live WatchJobProgress frames for BOTH running jobs (`job-uuid-capture` AND
      // `job-sub-restartable`) to prove live streaming:
      // 1) NEVER flips `can_pause` back to `true` on the UUID one-shot capture job, AND
      // 2) NEVER clears `supports_pause` on the restartable subscription (verifying
      //    `server_can_pause: true` is sent to Rust `ActivitySession`!).
      expect(watchStreams.has("job-uuid-capture")).toBe(true);
      expect(watchStreams.has("job-sub-restartable")).toBe(true);
      await act(async () => {
        watchStreams.get("job-uuid-capture")?.pushFrame({
          observationStatus: "PROGRESS_OBSERVATION_STATUS_LIVE",
          state: "TASK_STATE_RUNNING",
          phase: "TASK_PHASE_TRANSFER",
          attempt: 1,
          generation: 1,
          sequence: 1,
          observationId: "obs-uuid-1",
          bytesDoneTotal: "1048576",
          bytesTotal: "10485760",
          totalKind: "TASK_TOTAL_KIND_EXACT",
          exactPercent: 10,
          percent: 10,
          ratePerSec: 1048576,
          etaSeconds: 9,
          waitingReason: "PROGRESS_WAITING_REASON_NONE",
          targetsKnown: 1,
          targetsDone: 0,
          targetsFinal: true,
          sampledAtMs: 1_700_000_001_000,
        });
        watchStreams.get("job-sub-restartable")?.pushFrame({
          observationStatus: "PROGRESS_OBSERVATION_STATUS_LIVE",
          state: "TASK_STATE_RUNNING",
          phase: "TASK_PHASE_TRANSFER",
          attempt: 1,
          generation: 1,
          sequence: 1,
          observationId: "obs-sub-1",
          bytesDoneTotal: "2097152",
          bytesTotal: "20971520",
          totalKind: "TASK_TOTAL_KIND_EXACT",
          exactPercent: 10,
          percent: 10,
          ratePerSec: 2097152,
          etaSeconds: 9,
          waitingReason: "PROGRESS_WAITING_REASON_NONE",
          targetsKnown: 2,
          targetsDone: 0,
          targetsFinal: true,
          sampledAtMs: 1_700_000_001_000,
        });
        await flushMicrotasks(16);
      });

      const jobs = client.activityStore.getSnapshot().jobs;
      expect(jobs).toHaveLength(3);
      const uuidJob = jobs[0]!;
      const subJob = jobs[1]!;
      const pausedDisabledJob = jobs[2]!;

      // UUID-source one-shot capture: Pause & Resume strictly suppressed fail-closed!
      expect(uuidJob.run_command_id).toBe("job-uuid-capture");
      expect(uuidJob.supports_pause).toBe(false);
      expect(uuidJob.can_pause).toBe(false);
      expect(uuidJob.supports_resume).toBe(false);
      expect(uuidJob.can_resume).toBe(false);
      expect(uuidJob.supports_cancel).toBe(true);

      // Restartable subscription: Pause allowed while running, Resume false!
      expect(subJob.run_command_id).toBe("job-sub-restartable");
      expect(subJob.supports_pause).toBe(true);
      expect(subJob.can_pause).toBe(true);
      expect(subJob.supports_resume).toBe(false);
      expect(subJob.can_resume).toBe(false);

      // Paused disabled subscription: Resume strictly suppressed even while paused!
      expect(pausedDisabledJob.run_command_id).toBe("job-paused-disabled");
      expect(pausedDisabledJob.supports_pause).toBe(false);
      expect(pausedDisabledJob.can_pause).toBe(false);
      expect(pausedDisabledJob.supports_resume).toBe(false);
      expect(pausedDisabledJob.can_resume).toBe(false);

      // Verify DOM buttons strictly match authoritative booleans!
      const rows = render.container.querySelectorAll('[data-testid="progress-row"]');
      expect(rows).toHaveLength(3);
      expect(rows[0]?.querySelector('[data-testid="progress-action-pause"]')).toBeNull();
      expect(rows[0]?.querySelector('[data-testid="progress-action-resume"]')).toBeNull();
      expect(rows[0]?.querySelector('[data-testid="progress-action-cancel"]')).not.toBeNull();

      expect(rows[1]?.querySelector('[data-testid="progress-action-pause"]')).not.toBeNull();
      expect(rows[1]?.querySelector('[data-testid="progress-action-resume"]')).toBeNull();

      expect(rows[2]?.querySelector('[data-testid="progress-action-pause"]')).toBeNull();
      expect(rows[2]?.querySelector('[data-testid="progress-action-resume"]')).toBeNull();

      // Intents for disallowed Pause / Resume MUST reject fail-closed BEFORE hitting network!
      await act(async () => {
        await expect(
          client.dispatchActivity({ kind: "pause_job", run_command_id: "job-uuid-capture" }),
        ).rejects.toBeInstanceOf(WorkerRpcError);
        await expect(
          client.dispatchActivity({ kind: "resume_job", run_command_id: "job-paused-disabled" }),
        ).rejects.toBeInstanceOf(WorkerRpcError);
      });
      expect(rpcCalls.some((c) => c.method === "PauseJob")).toBe(false);
      expect(rpcCalls.some((c) => c.method === "ResumeJob")).toBe(false);

      // Restartable subscription: AFTER live frames, Pause STILL produces real PauseJob work ->
      // server flips canPause=false, canResume=true -> Resume produces real ResumeJob work!
      await act(async () => {
        await client.dispatchActivity({ kind: "pause_job", run_command_id: "job-sub-restartable" });
        await flushMicrotasks(24);
      });
      expect(
        rpcCalls.filter((c) => c.method === "PauseJob" && c.commandId === "job-sub-restartable"),
      ).toHaveLength(1);
      const pausedSub = client.activityStore.getSnapshot().jobs[1]!;
      expect(pausedSub.progress.state).toBe("paused");
      expect(pausedSub.can_pause).toBe(false);
      expect(pausedSub.can_resume).toBe(true);
      const pausedRows = render.container.querySelectorAll('[data-testid="progress-row"]');
      expect(pausedRows[1]?.querySelector('[data-testid="progress-action-pause"]')).toBeNull();
      expect(pausedRows[1]?.querySelector('[data-testid="progress-action-resume"]')).not.toBeNull();

      await act(async () => {
        await client.dispatchActivity({ kind: "resume_job", run_command_id: "job-sub-restartable" });
        await flushMicrotasks(24);
      });
      expect(
        rpcCalls.filter((c) => c.method === "ResumeJob" && c.commandId === "job-sub-restartable"),
      ).toHaveLength(1);
      const resumedSub = client.activityStore.getSnapshot().jobs[1]!;
      expect(resumedSub.progress.state).toBe("pending");
      expect(resumedSub.can_pause).toBe(true);
      expect(resumedSub.can_resume).toBe(false);
      const resumedRows = render.container.querySelectorAll('[data-testid="progress-row"]');
      expect(resumedRows[1]?.querySelector('[data-testid="progress-action-pause"]')).not.toBeNull();
      expect(resumedRows[1]?.querySelector('[data-testid="progress-action-resume"]')).toBeNull();
    } finally {
      for (const s of watchStreams.values()) s.closeClean();
      render.cleanup();
      await client.close();
    }
  });
});

// ---------------------------------------------------------------------------
// (g) D02 First-Expand Contract: Active Targets A & B Arrive Before First
//     Expand While C Is Queued (`durable_targets_loaded`)
// ---------------------------------------------------------------------------

describe("Web activity D02 first-expand contract (durable_targets_loaded)", () => {
  it("loads durable page 1 containing queued C when active samples A & B arrive before first expand, merges live speeds & real names, and loses zero items across collapse & re-expand", async () => {
    const MiB = 1024 * 1024;
    const watch: { handle: WatchStreamHandle | null } = { handle: null };
    const listTargetCursors: string[] = [];

    const fetchImpl: typeof fetch = async (input, init) => {
      const url = typeof input === "string" ? input : input instanceof URL ? input.toString() : input.url;
      const method = url.split("/").pop() ?? "";
      const body = decodeConnectRequestJson(init?.body);

      if (method === "ListJobs") {
        return new Response(
          JSON.stringify({
            jobs: [
              {
                commandId: "job-d02-expand",
                sourceId: "feed:d02",
                workspaceId: "ws-d02",
                providerId: "media-sync",
                state: "running",
                attempt: 1,
                revision: 1,
                knownBytes: String(400 * MiB),
                bytesDoneTotal: String(100 * MiB),
                // Even if initial durable `targets` count equals active count (2) before discovery finishes,
                // first expand MUST still fetch durable page 1 because `durable_targets_loaded` is false!
                targets: 2,
                directoriesPending: 1,
                canPause: true,
              },
            ],
          }),
          { status: 200, headers: { "Content-Type": "application/json" } },
        );
      }

      if (method === "WatchJobProgress") {
        const created = createControllableConnectStream(
          String(body.commandId ?? ""),
          init?.signal ?? undefined,
        );
        watch.handle = created.handle;
        return created.response;
      }

      if (method === "ListJobTargets") {
        const afterKey = String(body.afterTargetKey ?? "");
        listTargetCursors.push(afterKey);
        if (afterKey === "") {
          return new Response(
            JSON.stringify({
              targets: [
                {
                  targetKey: "t-a",
                  name: "File A.mp4",
                  mediaKind: "video",
                  phase: "source_download",
                  unit: "bytes",
                  completed: String(20 * MiB),
                  total: String(100 * MiB),
                  totalKind: "TASK_TOTAL_KIND_EXACT",
                },
                {
                  targetKey: "t-b",
                  name: "Video B.mp4",
                  mediaKind: "video",
                  phase: "transfer",
                  unit: "bytes",
                  completed: String(30 * MiB),
                  total: String(120 * MiB),
                  totalKind: "TASK_TOTAL_KIND_EXACT",
                },
                {
                  targetKey: "t-c",
                  name: "File C.png",
                  mediaKind: "image",
                  phase: "queued",
                  waitingReason: "PROGRESS_WAITING_REASON_QUEUED",
                  unit: "bytes",
                  completed: "0",
                  total: String(80 * MiB),
                  totalKind: "TASK_TOTAL_KIND_EXACT",
                },
              ],
              nextTargetKey: "t-c",
            }),
            { status: 200, headers: { "Content-Type": "application/json" } },
          );
        }
        return new Response(
          JSON.stringify({
            targets: [
              {
                targetKey: "t-d",
                name: "File D.jpg",
                mediaKind: "image",
                phase: "queued",
                waitingReason: "PROGRESS_WAITING_REASON_QUEUED",
                unit: "bytes",
                completed: "0",
                total: String(100 * MiB),
                totalKind: "TASK_TOTAL_KIND_EXACT",
              },
            ],
          }),
          { status: 200, headers: { "Content-Type": "application/json" } },
        );
      }

      return new Response(JSON.stringify({}), { status: 200, headers: { "Content-Type": "application/json" } });
    };

    const mockBindings = createMockWasmBindings();
    const backend = createWasmWorkerBackend(mockBindings.bindingsBridge, {
      fetchImpl,
      activityStalenessCheckIntervalMs: 0,
    });
    const { transport } = createInMemoryWorkerTransport(backend);
    const client = new TroveUiWorkerClient(transport);

    const render = mountReact(
      <JobsActivityPanel
        store={client.activityStore}
        canControlJobs={true}
        onIntent={(intent) => {
          void client.dispatchActivity(intent);
        }}
      />,
    );

    try {
      await act(async () => {
        await client.connectHttpsRemote({
          workspaceId: "ws-d02",
          url: "https://nas.example.test",
          token: "tok",
          managementToken: "mgmt-tok",
          writable: true,
          managementAuthorized: true,
        });
        await flushMicrotasks(24);
      });

      // Step 1: Active samples for A and B arrive BEFORE first expand (with NO target departures!).
      expect(watch.handle).not.toBeNull();
      await act(async () => {
        watch.handle!.pushFrame({
          observationStatus: "PROGRESS_OBSERVATION_STATUS_LIVE",
          state: "TASK_STATE_RUNNING",
          phase: "TASK_PHASE_TRANSFER",
          attempt: 1,
          generation: 1,
          sequence: 1,
          observationId: "obs-d02-1",
          bytesDoneTotal: String(100 * MiB),
          bytesTotal: String(400 * MiB),
          totalKind: "TASK_TOTAL_KIND_EXACT",
          exactPercent: 25,
          percent: 25,
          ratePerSec: 12 * MiB,
          etaSeconds: 25,
          waitingReason: "PROGRESS_WAITING_REASON_NONE",
          // Note: `targetsKnown === 2` matches `Object.keys(job.targets).length === 2`!
          // Only explicit `durable_targets_loaded` tracking guarantees page 1 is still fetched!
          targetsKnown: 2,
          targetsDone: 0,
          targetsFinal: false,
          sampledAtMs: 1_700_000_005_000,
          activeTargets: [
            {
              targetKey: "t-a",
              attempt: 1,
              generation: 1,
              sequence: 1,
              observationId: "obs-d02-1",
              stage: {
                phase: "TASK_PHASE_SOURCE_DOWNLOAD",
                unit: "TASK_UNIT_BYTES",
                completed: String(40 * MiB),
                total: String(100 * MiB),
                totalKind: "TASK_TOTAL_KIND_EXACT",
                percent: 40,
              },
              totalKind: "TASK_TOTAL_KIND_EXACT",
              ratePerSec: 4 * MiB,
              etaSeconds: 15,
              waitingReason: "PROGRESS_WAITING_REASON_NONE",
            },
            {
              targetKey: "t-b",
              attempt: 1,
              generation: 1,
              sequence: 1,
              observationId: "obs-d02-1",
              stage: {
                phase: "TASK_PHASE_TRANSFER",
                unit: "TASK_UNIT_BYTES",
                completed: String(60 * MiB),
                total: String(120 * MiB),
                totalKind: "TASK_TOTAL_KIND_EXACT",
                percent: 50,
              },
              totalKind: "TASK_TOTAL_KIND_EXACT",
              ratePerSec: 8 * MiB,
              etaSeconds: 8,
              waitingReason: "PROGRESS_WAITING_REASON_NONE",
            },
          ],
        });
        await flushMicrotasks(20);
      });

      // Before first expand: A & B arrived in `targets`, C is not loaded yet, and ListJobTargets was NOT called!
      const preExpandJob = client.activityStore.getSnapshot().jobs[0]!;
      expect(preExpandJob.expanded).toBe(false);
      expect(Object.keys(preExpandJob.targets).sort()).toEqual(["t-a", "t-b"]);
      expect(listTargetCursors).toEqual([]);

      // Step 2: First expand MUST fetch durable page 1 containing queued C & real names for A, B!
      await act(async () => {
        fireEvent(render.container.querySelector('[data-testid="progress-expand-toggle"]')!, "click");
        await flushMicrotasks(24);
      });

      expect(listTargetCursors).toEqual([""]);
      const expandedJob = client.activityStore.getSnapshot().jobs[0]!;
      expect(expandedJob.expanded).toBe(true);
      expect(Object.keys(expandedJob.targets)).toEqual(["t-a", "t-b", "t-c"]);
      // A & B keep their live active speeds/ETAs AND gain their real durable display names!
      expect(expandedJob.targets["t-a"]?.name).toBe("File A.mp4");
      expect(expandedJob.targets["t-a"]?.media_kind).toBe("video");
      expect(expandedJob.targets["t-a"]?.rate_per_sec).toBe(4 * MiB);
      expect(expandedJob.targets["t-a"]?.eta_seconds).toBe(15);
      expect(expandedJob.targets["t-b"]?.name).toBe("Video B.mp4");
      expect(expandedJob.targets["t-b"]?.media_kind).toBe("video");
      expect(expandedJob.targets["t-b"]?.rate_per_sec).toBe(8 * MiB);
      expect(expandedJob.targets["t-b"]?.eta_seconds).toBe(8);
      // Queued C appears with real display name and queued status!
      expect(expandedJob.targets["t-c"]?.name).toBe("File C.png");
      expect(expandedJob.targets["t-c"]?.phase).toBe("queued");
      expect(expandedJob.targets["t-c"]?.waiting_reason).toBe("queued");
      expect(expandedJob.has_more_targets).toBe(true);

      // Step 3: Load page 2 (`t-d`), then collapse & re-expand -> ZERO items lost and ZERO clobbering page-1 refetch!
      await act(async () => {
        await client.dispatchActivity({ kind: "load_more_targets", run_command_id: "job-d02-expand" });
        await flushMicrotasks(20);
      });
      expect(listTargetCursors).toEqual(["", "t-c"]);
      expect(Object.keys(client.activityStore.getSnapshot().jobs[0]!.targets)).toEqual([
        "t-a",
        "t-b",
        "t-c",
        "t-d",
      ]);

      // Collapse
      await act(async () => {
        fireEvent(render.container.querySelector('[data-testid="progress-expand-toggle"]')!, "click");
        await flushMicrotasks(12);
      });
      expect(client.activityStore.getSnapshot().jobs[0]!.expanded).toBe(false);

      // Re-expand
      await act(async () => {
        fireEvent(render.container.querySelector('[data-testid="progress-expand-toggle"]')!, "click");
        await flushMicrotasks(20);
      });
      const reExpandedJob = client.activityStore.getSnapshot().jobs[0]!;
      expect(reExpandedJob.expanded).toBe(true);
      expect(listTargetCursors).toEqual(["", "t-c"]); // No redundant refetch!
      expect(Object.keys(reExpandedJob.targets)).toEqual(["t-a", "t-b", "t-c", "t-d"]);
      expect(reExpandedJob.targets["t-a"]?.name).toBe("File A.mp4");
      expect(reExpandedJob.targets["t-a"]?.rate_per_sec).toBe(4 * MiB);
      expect(reExpandedJob.targets["t-b"]?.name).toBe("Video B.mp4");
      expect(reExpandedJob.targets["t-b"]?.rate_per_sec).toBe(8 * MiB);
      expect(reExpandedJob.targets["t-c"]?.name).toBe("File C.png");
      expect(reExpandedJob.targets["t-d"]?.name).toBe("File D.jpg");

      const renderedTargets = render.container.querySelectorAll('[data-testid="progress-target-row"]');
      expect(renderedTargets).toHaveLength(4);
      expect(renderedTargets[0]?.textContent).toContain("File A.mp4");
      expect(renderedTargets[0]?.textContent).toContain("4.0 MiB/s");
      expect(renderedTargets[1]?.textContent).toContain("Video B.mp4");
      expect(renderedTargets[1]?.textContent).toContain("8.0 MiB/s");
      expect(renderedTargets[2]?.textContent).toContain("File C.png");
      expect(renderedTargets[3]?.textContent).toContain("File D.jpg");
    } finally {
      watch.handle?.closeClean();
      render.cleanup();
      await client.close();
    }
  });

  it("refetches on collapse and re-expand when the initial durable target page was empty (matching Rust ActivitySession)", async () => {
    let listTargetCalls = 0;
    const watch: { handle: WatchStreamHandle | null } = { handle: null };

    const fetchImpl: typeof fetch = async (input, init) => {
      const url = typeof input === "string" ? input : input instanceof URL ? input.toString() : input.url;
      const method = url.split("/").pop() ?? "";
      const body = decodeConnectRequestJson(init?.body);

      if (method === "ListJobs") {
        return new Response(
          JSON.stringify({
            jobs: [
              {
                commandId: "job-empty-first-page",
                sourceId: "feed:empty-first",
                workspaceId: "ws-d02-empty",
                providerId: "media-sync",
                state: "running",
                attempt: 1,
                revision: 1,
                targets: 0,
                directoriesPending: 1,
                canPause: true,
              },
            ],
          }),
          { status: 200, headers: { "Content-Type": "application/json" } },
        );
      }

      if (method === "WatchJobProgress") {
        const created = createControllableConnectStream(String(body.commandId ?? ""), init?.signal ?? undefined);
        watch.handle = created.handle;
        return created.response;
      }

      if (method === "ListJobTargets") {
        listTargetCalls += 1;
        if (listTargetCalls === 1) {
          // First durable page is empty while discovery is still scanning.
          return new Response(JSON.stringify({ targets: [], nextTargetKey: "" }), {
            status: 200,
            headers: { "Content-Type": "application/json" },
          });
        }
        // Second durable fetch after collapse & re-expand returns newly discovered target!
        return new Response(
          JSON.stringify({
            targets: [
              {
                targetKey: "t-discovered-1",
                name: "Discovered Item.jpg",
                mediaKind: "image",
                directory: false,
                phase: "queued",
                state: "pending",
                bytesDone: "0",
                bytesTotal: "1048576",
              },
            ],
            nextTargetKey: "",
          }),
          { status: 200, headers: { "Content-Type": "application/json" } },
        );
      }

      return new Response(JSON.stringify({}), { status: 200, headers: { "Content-Type": "application/json" } });
    };

    const mockBindings = createMockWasmBindings();
    const backend = createWasmWorkerBackend(mockBindings.bindingsBridge, {
      fetchImpl,
      activityStalenessCheckIntervalMs: 0,
    });
    const { transport } = createInMemoryWorkerTransport(backend);
    const client = new TroveUiWorkerClient(transport);

    try {
      await client.connectHttpsRemote({
        workspaceId: "ws-d02-empty",
        url: "https://nas.example.test",
        token: "tok",
        managementToken: "mgmt-tok",
        writable: true,
        managementAuthorized: true,
      });
      await flushMicrotasks(20);

      // Expand #1 -> receives empty durable page (`targets: []`).
      await client.dispatchActivity({
        kind: "set_job_expanded",
        run_command_id: "job-empty-first-page",
        expanded: true,
      });
      await flushMicrotasks(20);
      expect(listTargetCalls).toBe(1);
      expect(Object.keys(client.activityStore.getSnapshot().jobs[0]!.targets)).toEqual([]);

      // Collapse -> Re-expand #2 -> because `targets` is still empty, MUST refetch!
      await client.dispatchActivity({
        kind: "set_job_expanded",
        run_command_id: "job-empty-first-page",
        expanded: false,
      });
      await flushMicrotasks(10);
      await client.dispatchActivity({
        kind: "set_job_expanded",
        run_command_id: "job-empty-first-page",
        expanded: true,
      });
      await flushMicrotasks(20);
      expect(listTargetCalls).toBe(2);
      const loaded = client.activityStore.getSnapshot().jobs[0]!;
      expect(Object.keys(loaded.targets)).toEqual(["t-discovered-1"]);
      expect(loaded.targets["t-discovered-1"]?.name).toBe("Discovered Item.jpg");

      // Collapse -> Re-expand #3 -> now that durable targets are non-empty & loaded, NO redundant refetch!
      await client.dispatchActivity({
        kind: "set_job_expanded",
        run_command_id: "job-empty-first-page",
        expanded: false,
      });
      await flushMicrotasks(10);
      await client.dispatchActivity({
        kind: "set_job_expanded",
        run_command_id: "job-empty-first-page",
        expanded: true,
      });
      await flushMicrotasks(20);
      expect(listTargetCalls).toBe(2);
    } finally {
      watch.handle?.closeClean();
      await client.close();
    }
  });

  it("preserves status_filter, provider_filter, and origin_filter across Refresh and Load more", async () => {
    const listRequests: Array<Record<string, unknown>> = [];
    const fetchImpl: typeof fetch = async (input, init) => {
      const url = typeof input === "string" ? input : input instanceof URL ? input.toString() : input.url;
      const method = url.split("/").pop() ?? "";
      const body = decodeConnectRequestJson(init?.body);

      if (method === "ListJobs") {
        listRequests.push(body);
        return new Response(
          JSON.stringify({
            jobs: [
              {
                commandId: listRequests.length === 1 ? "job-cap-2" : "job-cap-1",
                sourceId: "src-cap",
                workspaceId: "ws-filter-roundtrip",
                providerId: "trove.browser",
                title: "Captured Gallery Vol. 1",
                origin: "capture",
                state: "completed",
                attempt: 1,
                revision: 1,
              },
            ],
            next: body.after === "" ? "job-cap-2" : "",
          }),
          { status: 200, headers: { "Content-Type": "application/json" } },
        );
      }

      return new Response(JSON.stringify({}), { status: 200, headers: { "Content-Type": "application/json" } });
    };

    const mockBindings = createMockWasmBindings();
    const backend = createWasmWorkerBackend(mockBindings.bindingsBridge, {
      fetchImpl,
      activityStalenessCheckIntervalMs: 0,
    });
    const { transport } = createInMemoryWorkerTransport(backend);
    const client = new TroveUiWorkerClient(transport);

    try {
      await client.connectHttpsRemote({
        workspaceId: "ws-filter-roundtrip",
        url: "https://nas.example.test",
        token: "tok",
        managementToken: "mgmt-tok",
        writable: true,
        managementAuthorized: true,
      });
      await flushMicrotasks(20);

      await client.dispatchActivity({
        kind: "load_jobs",
        status_filter: "failed",
        provider_filter: "trove.browser",
        origin_filter: "capture",
        reset: true,
      });
      await flushMicrotasks(20);

      const snap = client.activityStore.getSnapshot();
      expect(snap.status_filter).toBe("failed");
      expect(snap.provider_filter).toBe("trove.browser");
      expect(snap.origin_filter).toBe("capture");
      expect(snap.has_more).toBe(true);

      // Load more using the snapshot's preserved filters must keep the same server filters & cursor.
      await client.dispatchActivity({
        kind: "load_jobs",
        status_filter: snap.status_filter ?? null,
        provider_filter: snap.provider_filter ?? null,
        origin_filter: snap.origin_filter ?? null,
        reset: false,
      });
      await flushMicrotasks(20);

      const loadMoreReq = listRequests[listRequests.length - 1]!;
      expect(loadMoreReq.newestFirst).toBe(true);
      expect(loadMoreReq.state).toBe("failed");
      expect(loadMoreReq.providerId).toBe("trove.browser");
      expect(loadMoreReq.origin).toBe("capture");
      expect(loadMoreReq.after).toBe("job-cap-2");
    } finally {
      await client.close();
    }
  });

  it("executor close awaits in-flight tasks before final reconciliation and prunes cleanly retired replies", async () => {
    let releaseWork!: () => void;
    const workBlocked = new Promise<void>((resolve) => {
      releaseWork = resolve;
    });
    let workStarted!: () => void;
    const started = new Promise<void>((resolve) => {
      workStarted = resolve;
    });

    const retiredTask = { sessionId: "sess-retire", generation: 1n, taskId: 42n };
    let retired = false;
    let reconcileCalls = 0;

    const fakeSession = {
      beginClose: async () => {
        retired = true;
        return { revision: 1, generation: 1, json: "{}" };
      },
      pendingWorkJson: () => "[]",
      completeWorkJson: async () => {
        throw new Error("session closing");
      },
      reconcileWork: async () => {
        reconcileCalls += 1;
        return { snapshot: { revision: 1, generation: 1, json: "{}" }, unacknowledged: [] };
      },
      workDisposition: (task: { sessionId: string; generation: bigint; taskId: bigint }) =>
        retired && task.taskId === retiredTask.taskId ? "Retired" : "Outstanding",
      acknowledgeWork: () => false,
      dispatchJson: async () => ({ revision: 1, generation: 1, json: "{}" }),
    };

    const executor = createWebManagementActivityExecutor({
      baseUrl: "https://nas.example.test",
      workspaceId: "ws-1",
      nodeId: "node-1",
      token: "tok",
      fetchImpl: async () => {
        workStarted();
        await workBlocked;
        return new Response(JSON.stringify({ jobs: [], next: "" }), {
          status: 200,
          headers: { "Content-Type": "application/json" },
        });
      },
      stalenessCheckIntervalMs: 0,
    });
    executor.attach(fakeSession as never, {
      onAuthRevoked: () => {},
    });

    executor.syncFromRustSnapshot(
      {
        node_id: "node-1",
        workspace_id: "ws-1",
        jobs: [],
        next_cursor: null,
        has_more: false,
        badge: { active_count: 0, has_error: false },
        active_observation_counts: {},
        view_this_batch: null,
        loading: false,
        last_error: null,
        availability: { available: true, reason_code: null, message: null },
        closed: false,
      },
      [
        {
          session_id: retiredTask.sessionId,
          generation: Number(retiredTask.generation),
          task_id: Number(retiredTask.taskId),
          work: {
            kind: "list_jobs",
            node_id: "node-1",
            workspace_id: "ws-1",
            status_filter: null,
            provider_filter: null,
            origin_filter: null,
            after: "",
            limit: 20,
          },
        },
      ],
    );

    await started;
    const closing = executor.close();
    releaseWork();
    await closing;
    expect(reconcileCalls).toBeGreaterThanOrEqual(1);
  });
});
