/**
 * Dedicated contract tests for live ManagementService job activity flowing
 * through `createWasmWorkerBackend` -> `TroveWorkerRuntime` -> `TroveUiWorkerClient`
 * -> `JobsActivityPanel` / `WebWorkspaceView` / `WebSurfaceShell`.
 *
 * Covers:
 * (a) D01 + D03: 3-target streaming job (`25%`, `12 MiB/s`, `~25s`, 3 child rows,
 *     job & target `stage_meters` with `bytes` + `media_microseconds` + `bytes_retried`),
 *     including split-chunk 5-byte ConnectRPC envelope reassembly.
 * (b) D02 + D04: Target A departing while B continues & C remains queued (no fabricated
 *     permanent success/100%, multi-page durable `ListJobTargets` reconciliation without
 *     clobbering B's live speed), retired `observation_id` rejection, durable lifecycle
 *     transitions accepted after generation advancement, and live zero-speed heartbeat
 *     (`live` + `stalled`) vs genuine >1s silence (`observation_stale` + `disconnected`).
 * (c) D05: Pause/Resume/Cancel/Retry capability & `can_pause`/`can_resume` gating
 *     (resumable job, non-resumable capture job, fail-closed server `remote_management: false`,
 *     read-only library + authorized management).
 * (d) Explicit honest unavailable states for OPFS-only, disconnected, read-only without
 *     management, writable without management, and mid-session 401 credential revocation.
 * (e) Cross-surface disconnect/reconnect resync preserving units (`bytes` +
 *     `media_microseconds`), terminal `succeeded` state, mounted `MediaStage` `<video>`
 *     DOM identity, D06 `ListJobResults` File vs Work counts, and durable rating journal
 *     replay with lossless `u64::MAX` `peer_id`.
 */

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
  ConnectionIntent,
  ConnectionSnapshot,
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
  encodeConnectJsonFrame,
  type ConnectJsonFrameFlags,
} from "../src/worker/activity-bridge.ts";
import {
  createMemoryCommandJournalStorage,
  WebCommandJournal,
} from "../src/worker/command-journal.ts";
import {
  createInMemoryWorkerTransport,
  TroveUiWorkerClient,
  WorkerRpcError,
} from "../src/worker/client.ts";
import type {
  WorkerAsyncStream,
  WorkerLibraryHandle,
  WorkerSessionHandle,
  WorkerSnapshotEnvelope,
  WorkerUiAppHandle,
} from "../src/worker/runtime.ts";
import {
  createWasmWorkerBackend,
  type WorkerBindingsBridge,
  type WorkerWasmRuntimeLike,
} from "../src/worker/wasm-backend.ts";
import { WebSurfaceShell, type WebAppSurface } from "../src/workspace/WebSurfaceShell.tsx";
import { WebWorkspaceView } from "../src/workspace/WebWorkspaceView.tsx";

const U64_MAX_PEER_ID = "18446744073709551615";

async function flushMicrotasks(rounds = 12): Promise<void> {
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
  readonly handle: WorkerSessionHandle;
  readonly receivedIntents: TIntent[];
  readonly push: (next: TSnap) => void;
} {
  let state = initial;
  let revision = 1;
  const streams = new Set<FakePushStream<WorkerSnapshotEnvelope>>();
  const receivedIntents: TIntent[] = [];

  const envOf = (): WorkerSnapshotEnvelope => ({
    revision: BigInt(revision),
    generation: 1n,
    json: JSON.stringify(state),
  });

  return {
    receivedIntents,
    push: (next: TSnap) => {
      state = next;
      revision += 1;
      const env = envOf();
      for (const s of streams) s.push(env);
    },
    handle: {
      snapshot: () => envOf(),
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
    },
  };
}

interface MockAppHarness {
  readonly bindingsBridge: WorkerBindingsBridge;
  readonly dispatchedActions: ActionIntent[];
  setActionMode: (mode: "succeed" | "unknown_reconcile") => void;
}

function createMockWasmBindings(options: {
  readonly serverRemoteManagement?: boolean;
} = {}): MockAppHarness {
  const dispatchedActions: ActionIntent[] = [];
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

    const connInitial: ConnectionSnapshot = {
      node_id: "web-worker",
      workspace_id: workspaceId,
      route_generation: 1,
      phase: "connecting",
      capabilities: {
        local_library: mode === "opfs_local",
        local_management: false,
        remote_media: mode === "https_remote",
        remote_management: mode === "https_remote" ? (options.serverRemoteManagement ?? true) : false,
        search_ready: true,
      },
      remote_confirmed_watermark: null,
      sync_commits: {},
      reconciling_commands: [],
      last_error: null,
      closed: false,
    };

    const connSession = createFakeSession<ConnectionSnapshot, ConnectionIntent>(
      connInitial,
      (cur, intent) =>
        intent.kind === "connect"
          ? { ...cur, phase: "connected", route_generation: cur.route_generation + 1 }
          : cur,
    );

    const inspectorSession = createFakeSession<InspectorSnapshot, InspectorIntent>(
      {
        generation: 1,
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
      openConnection: () => connSession.handle,
      openInspector: () => inspectorSession.handle,
      openActionCenter: () => actionSession.handle,
      openView: async (sessionId, viewId) => {
        const viewSession = createFakeSession<ViewSessionSnapshot, ViewIntent>(
          {
            session_id: sessionId,
            view_id: viewId,
            title: "Recent Imports",
            source_kind: "works",
            generation: 1,
            revision: 1,
            read_version: { epoch: "ep-1", change_head: 1 },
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

  const wasmRuntime: WorkerWasmRuntimeLike = {
    api: {
      TroveLibrary: {
        openOpfs: async (_storageKey, workspaceId) => makeLib("opfs_local", workspaceId),
        openPeer: async (workspaceId) => makeLib("https_remote", workspaceId),
        openLoopback: async (workspaceId) => makeLib("https_remote", workspaceId),
      },
      TroveUiApp: {
        fromLibrary: (library) => (library as unknown as { __app: WorkerUiAppHandle }).__app,
      },
    },
  };

  return {
    dispatchedActions,
    setActionMode: (mode) => {
      actionMode = mode;
    },
    bindingsBridge: {
      init: async () => wasmRuntime,
      releaseReference: () => {},
      isCancelledError: () => false,
      close: () => {},
    },
  };
}

interface WatchStreamHandle {
  readonly pushFrame: (payload: unknown, options?: { readonly splitAt?: number; readonly flags?: ConnectJsonFrameFlags }) => void;
  readonly closeClean: (errorPayload?: unknown) => void;
  readonly dropAbruptly: () => void;
  readonly isAborted: () => boolean;
}

function createControllableConnectStream(signal?: AbortSignal): {
  readonly response: Response;
  readonly handle: WatchStreamHandle;
} {
  let streamCtrl: ReadableStreamDefaultController<Uint8Array> | null = null;
  let aborted = Boolean(signal?.aborted);
  signal?.addEventListener("abort", () => {
    aborted = true;
    try {
      streamCtrl?.close();
    } catch {
      // Already closed
    }
  });

  const body = new ReadableStream<Uint8Array>({
    start(controller) {
      streamCtrl = controller;
    },
    cancel() {
      aborted = true;
      streamCtrl = null;
    },
  });

  return {
    response: new Response(body, {
      status: 200,
      headers: { "Content-Type": "application/connect+json" },
    }),
    handle: {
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

// ---------------------------------------------------------------------------
// (a) Real 3-target D01 + D03 job snapshot & streaming delta through wasm-backend
// ---------------------------------------------------------------------------

describe("Web activity worker contract (a): D01/D03 3-target streaming job & stage_meters", () => {
  it("streams 25%, 12 MiB/s, ~25s, 3 child rows, and job+target stage_meters (bytes + media_microseconds) through wasm-backend into JobsActivityPanel", async () => {
    let watchHandle: WatchStreamHandle | null = null;
    const rpcLog: string[] = [];

    const fetchImpl: typeof fetch = async (input, init) => {
      const url = typeof input === "string" ? input : input instanceof URL ? input.toString() : input.url;
      const method = url.split("/").pop() ?? "";
      rpcLog.push(method);

      if (method === "ListJobs") {
        return new Response(
          JSON.stringify({
            jobs: [
              {
                commandId: "job-d01",
                workspaceId: "ws-studio",
                providerId: "media-ingest",
                name: "Batch Ingest (3 items)",
                state: "JOB_STATE_RUNNING",
                attempt: 1,
                revision: 2,
                knownBytes: "419430400",
                bytesDoneTotal: "0",
                targets: 3,
                publishedFiles: 0,
                canPause: true,
                canResume: false,
                canCancel: true,
              },
            ],
          }),
          { status: 200, headers: { "Content-Type": "application/json" } },
        );
      }

      if (method === "WatchJobProgress") {
        const created = createControllableConnectStream(init?.signal ?? undefined);
        watchHandle = created.handle;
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
                phase: "downloading",
                status: "running",
                unit: "bytes",
                completed: "52428800",
                total: "209715200",
                totalKind: "exact",
              },
              {
                targetKey: "t-b",
                name: "video-b.mp4",
                mediaKind: "video",
                phase: "transcoding",
                status: "running",
                unit: "bytes",
                completed: "52428800",
                total: "104857600",
                totalKind: "exact",
              },
              {
                targetKey: "t-c",
                name: "video-c.mp4",
                mediaKind: "video",
                phase: "queued",
                status: "pending",
                waitingReason: "queued",
                unit: "bytes",
                completed: "0",
                total: "104857600",
                totalKind: "exact",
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

    const mockBindings = createMockWasmBindings();
    const backend = createWasmWorkerBackend(mockBindings.bindingsBridge, {
      fetchImpl,
      nowMs: () => 1700000005000,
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
        await flushMicrotasks(16);
      });

      expect(watchHandle).not.toBeNull();

      // Push D01/D03 ConnectRPC frame using authentic management.proto enums, split across two chunks!
      await act(async () => {
        watchHandle!.pushFrame(
          {
            observationStatus: "PROGRESS_OBSERVATION_STATUS_LIVE",
            state: "TASK_STATE_RUNNING",
            phase: "TASK_PHASE_SOURCE_DOWNLOAD",
            attempt: 1,
            generation: 2,
            sequence: 1,
            observationId: "obs-d01",
            bytesDoneTotal: "104857600", // 100 MiB of 400 MiB = 25%
            bytesTotal: "419430400",
            totalKind: "TASK_TOTAL_KIND_EXACT",
            exactPercent: 25,
            displayPercent: 25,
            bytesRetried: "2097152", // 2 MiB retried
            ratePerSec: 12 * 1024 * 1024, // 12.0 MiB/s
            etaSeconds: 25,
            etaKind: "exact",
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
                etaKind: "exact",
                waitingReason: "PROGRESS_WAITING_REASON_NONE",
                bytesRetried: "2097152",
              },
              {
                phase: "TASK_PHASE_TRANSCODE",
                unit: "TASK_UNIT_MEDIA_MICROSECONDS",
                completed: "30000000", // 30s
                total: "120000000", // 2m
                totalKind: "TASK_TOTAL_KIND_ESTIMATED",
                ratePerSec: 2_000_000, // 2.0s/s
                etaSeconds: 45,
                etaKind: "estimated",
                waitingReason: "PROGRESS_WAITING_REASON_NONE",
              },
            ],
            activeTargets: [
              {
                targetKey: "t-a",
                name: "video-a.mp4",
                mediaKind: "video",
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
                etaKind: "exact",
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
                    etaKind: "exact",
                    waitingReason: "PROGRESS_WAITING_REASON_NONE",
                  },
                ],
              },
              {
                targetKey: "t-b",
                name: "video-b.mp4",
                mediaKind: "video",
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
                etaKind: "exact",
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
                    etaKind: "exact",
                    waitingReason: "PROGRESS_WAITING_REASON_NONE",
                  },
                ],
              },
            ],
          },
          { splitAt: 17 },
        );
        await flushMicrotasks(16);
      });

      // Expand job -> fetches ListJobTargets so 3rd queued child row joins without clobbering active live rates!
      const expandBtn = render.container.querySelector('[data-testid="progress-expand-toggle"]');
      expect(expandBtn).not.toBeNull();
      await act(async () => {
        fireEvent(expandBtn!, "click");
        await flushMicrotasks(16);
      });

      expect(rpcLog).toContain("ListJobTargets");
      expect(render.container.textContent).toContain("Batch Ingest (3 items)");
      expect(render.container.textContent).toContain("25%");
      expect(render.container.textContent).toContain("12.0 MiB/s");
      expect(render.container.textContent).toContain("25s");
      expect(render.container.textContent).toContain("Retried");
      expect(render.container.textContent).toContain("1 active");

      // Job-level stage meters (bytes + media_microseconds)
      const jobMeters = render.container.querySelectorAll('[data-testid="progress-stage-meter"]');
      expect(jobMeters).toHaveLength(2);
      expect(jobMeters[0]?.textContent).toContain("source_download");
      expect(jobMeters[0]?.textContent).toContain("12.0 MiB/s");
      expect(jobMeters[1]?.textContent).toContain("transcode");
      expect(jobMeters[1]?.textContent).toContain("30s / ~2m");
      expect(jobMeters[1]?.textContent).toContain("2.0x");

      // All 3 child target rows rendered + per-target stage meters + active live speeds preserved
      const targetRows = render.container.querySelectorAll('[data-testid="progress-target-row"]');
      expect(targetRows).toHaveLength(3);
      expect(render.container.textContent).toContain("video-a.mp4");
      expect(render.container.textContent).toContain("8.0 MiB/s");
      expect(render.container.textContent).toContain("video-b.mp4");
      expect(render.container.textContent).toContain("4.0 MiB/s");
      expect(render.container.textContent).toContain("video-c.mp4");
      expect(render.container.querySelectorAll('[data-testid="target-stage-meter"]')).toHaveLength(2);
    } finally {
      watchHandle?.closeClean();
      render.cleanup();
      await client.close();
    }
  });
});

// ---------------------------------------------------------------------------
// (b) D02 Target Departure + Observation Guards + D04 Stall vs Disconnect
// ---------------------------------------------------------------------------

describe("Web activity worker contract (b): D02 target departure, guards, durable transitions, D04 stall vs disconnect", () => {
  it("reconciles departed targets honestly across pages, rejects retired observation_id, accepts post-gen durable Pause, and separates live 0 B/s stall from >1s disconnect", async () => {
    let clockMs = 1_000;
    let watchHandle: WatchStreamHandle | null = null;
    let releaseDurablePage1: (() => void) | null = null;
    let listTargetCalls = 0;

    const fetchImpl: typeof fetch = async (input, init) => {
      const url = typeof input === "string" ? input : input instanceof URL ? input.toString() : input.url;
      const method = url.split("/").pop() ?? "";
      const bodyJson = typeof init?.body === "string" ? (JSON.parse(init.body) as Record<string, unknown>) : {};

      if (method === "ListJobs") {
        return new Response(
          JSON.stringify({
            jobs: [
              {
                commandId: "job-guard",
                workspaceId: "ws-guard",
                providerId: "media-ingest",
                name: "Resilient Ingest",
                state: "JOB_STATE_RUNNING",
                attempt: 1,
                revision: 1,
                knownBytes: "314572800",
                bytesDoneTotal: "0",
                targets: 3,
                canPause: true,
                canCancel: true,
              },
            ],
          }),
          { status: 200, headers: { "Content-Type": "application/json" } },
        );
      }

      if (method === "WatchJobProgress") {
        const created = createControllableConnectStream(init?.signal ?? undefined);
        watchHandle = created.handle;
        return created.response;
      }

      if (method === "ListJobTargets") {
        listTargetCalls += 1;
        const afterKey = String(bodyJson.afterTargetKey ?? "");
        if (listTargetCalls === 1) {
          // Initial expand: return all 3 targets (A, B active; C queued)
          return new Response(
            JSON.stringify({
              targets: [
                { targetKey: "t-a", name: "a.mp4", phase: "downloading", status: "running", unit: "bytes", completed: "10485760", total: "104857600", totalKind: "exact" },
                { targetKey: "t-b", name: "b.mp4", phase: "downloading", status: "running", unit: "bytes", completed: "20971520", total: "104857600", totalKind: "exact" },
                { targetKey: "t-c", name: "c.mp4", phase: "queued", status: "pending", waitingReason: "queued", unit: "bytes", completed: "0", total: "104857600", totalKind: "exact" },
              ],
            }),
            { status: 200, headers: { "Content-Type": "application/json" } },
          );
        }
        // Departure reconciliation (multi-page: page 1 has B & C, page 2 resolves departed A as failed!)
        if (afterKey === "") {
          await new Promise<void>((resolvePromise) => {
            releaseDurablePage1 = resolvePromise;
          });
          return new Response(
            JSON.stringify({
              targets: [
                { targetKey: "t-b", name: "b.mp4", phase: "downloading", status: "running", unit: "bytes", completed: "20971520", total: "104857600", totalKind: "exact" },
                { targetKey: "t-c", name: "c.mp4", phase: "queued", status: "pending", waitingReason: "queued", unit: "bytes", completed: "0", total: "104857600", totalKind: "exact" },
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
                status: "failed",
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
        // Authoritative durable pause response WITHOUT live generation/sequence!
        return new Response(
          JSON.stringify({
            commandId: "job-guard",
            workspaceId: "ws-guard",
            providerId: "media-ingest",
            name: "Resilient Ingest",
            state: "JOB_STATE_PAUSED",
            attempt: 1,
            revision: 9,
            knownBytes: "314572800",
            bytesDoneTotal: "62914560",
            targets: 3,
          }),
          { status: 200, headers: { "Content-Type": "application/json" } },
        );
      }

      return new Response(JSON.stringify({}), { status: 200, headers: { "Content-Type": "application/json" } });
    };

    const mockBindings = createMockWasmBindings();
    const backend = createWasmWorkerBackend(mockBindings.bindingsBridge, {
      fetchImpl,
      nowMs: () => clockMs,
      activityStalenessCheckIntervalMs: 0,
      activityStaleAfterMs: 1_000,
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
        await flushMicrotasks(16);
      });

      // Frame 1 (gen 1, obs-a, seq 1): Targets A & B actively downloading
      await act(async () => {
        watchHandle!.pushFrame({
          observationStatus: "OBSERVATION_LIFECYCLE_STATUS_LIVE",
          state: "JOB_STATE_RUNNING",
          phase: "downloading",
          attempt: 1,
          generation: 1,
          sequence: 1,
          observationId: "obs-a",
          bytesDoneTotal: "31457280",
          bytesTotal: "314572800",
          totalKind: "exact",
          exactPercent: 10,
          displayPercent: 10,
          ratePerSec: 10 * 1024 * 1024,
          etaSeconds: 27,
          etaKind: "exact",
          targetsKnown: 3,
          sampledAtMs: 1_000,
          activeTargets: [
            {
              targetKey: "t-a",
              name: "a.mp4",
              attempt: 1,
              generation: 1,
              sequence: 1,
              observationId: "obs-a",
              phase: "downloading",
              unit: "bytes",
              completed: "10485760",
              total: "104857600",
              totalKind: "exact",
              percent: 10,
              ratePerSec: 4 * 1024 * 1024,
              etaSeconds: 22,
              etaKind: "exact",
            },
            {
              targetKey: "t-b",
              name: "b.mp4",
              attempt: 1,
              generation: 1,
              sequence: 1,
              observationId: "obs-a",
              phase: "downloading",
              unit: "bytes",
              completed: "20971520",
              total: "104857600",
              totalKind: "exact",
              percent: 20,
              ratePerSec: 6 * 1024 * 1024,
              etaSeconds: 13,
              etaKind: "exact",
            },
          ],
        });
        await flushMicrotasks(16);
      });

      // Expand to load Target C (queued)
      await act(async () => {
        await client.dispatchActivity({ kind: "set_job_expanded", run_command_id: "job-guard", expanded: true });
        await flushMicrotasks(16);
      });
      expect(client.activityStore.getSnapshot().jobs[0]?.targets["t-c"]?.phase).toBe("queued");

      // Frame 2 (gen 2, obs-b, seq 1): Target A departs while Target B continues!
      clockMs = 1_500;
      await act(async () => {
        watchHandle!.pushFrame({
          observationStatus: "OBSERVATION_LIFECYCLE_STATUS_LIVE",
          state: "JOB_STATE_RUNNING",
          phase: "downloading",
          attempt: 1,
          generation: 2,
          sequence: 1,
          observationId: "obs-b",
          bytesDoneTotal: "62914560",
          bytesTotal: "314572800",
          totalKind: "exact",
          exactPercent: 20,
          displayPercent: 20,
          ratePerSec: 6 * 1024 * 1024,
          etaSeconds: 40,
          etaKind: "exact",
          targetsKnown: 3,
          sampledAtMs: 1_500,
          activeTargets: [
            {
              targetKey: "t-b",
              name: "b.mp4",
              attempt: 1,
              generation: 2,
              sequence: 1,
              observationId: "obs-b",
              phase: "downloading",
              unit: "bytes",
              completed: "52428800",
              total: "104857600",
              totalKind: "exact",
              percent: 50,
              ratePerSec: 6 * 1024 * 1024,
              etaSeconds: 8,
              etaKind: "exact",
            },
          ],
        });
        await flushMicrotasks(12);
      });

      // BEFORE ListJobTargets finishes: Target A MUST be unobserved (NEVER fabricated as 100% succeeded!),
      // Target B keeps 6 MiB/s, Target C stays queued!
      const beforeReconcile = client.activityStore.getSnapshot().jobs[0]!;
      expect(beforeReconcile.targets["t-a"]?.status).toBe("unobserved");
      expect(beforeReconcile.targets["t-a"]?.awaiting_durable_reconcile).toBe(true);
      expect(beforeReconcile.targets["t-a"]?.rate_per_sec).toBeNull();
      expect(beforeReconcile.targets["t-a"]?.eta_seconds).toBeNull();
      expect(beforeReconcile.targets["t-a"]?.percent).toBe(10); // NOT fabricated to 100!
      expect(beforeReconcile.targets["t-b"]?.rate_per_sec).toBe(6 * 1024 * 1024);
      expect(beforeReconcile.targets["t-c"]?.phase).toBe("queued");

      const rowA = render.container.querySelector('[data-target-key="t-a"]');
      expect(rowA?.getAttribute("data-target-status")).toBe("unobserved");
      expect(rowA?.textContent).toContain("Unobserved");
      expect(rowA?.textContent).not.toContain("4.0 MiB/s");

      // Release multi-page ListJobTargets -> resolves Target A as failed while keeping Target B's live speed!
      await act(async () => {
        releaseDurablePage1?.();
        await flushMicrotasks(24);
      });

      const afterReconcile = client.activityStore.getSnapshot().jobs[0]!;
      expect(afterReconcile.targets["t-a"]?.status).toBe("failed");
      expect(afterReconcile.targets["t-a"]?.failure_label).toBe("HTTP 503 upstream timeout");
      expect(afterReconcile.targets["t-a"]?.awaiting_durable_reconcile).toBe(false);
      expect(afterReconcile.targets["t-b"]?.rate_per_sec).toBe(6 * 1024 * 1024);
      expect(afterReconcile.targets["t-c"]?.phase).toBe("queued");

      // Retired observation_id (`obs-a`) MUST be rejected even with higher sequence (seq 99)!
      clockMs = 1_800;
      await act(async () => {
        watchHandle!.pushFrame({
          observationStatus: "OBSERVATION_LIFECYCLE_STATUS_LIVE",
          state: "JOB_STATE_RUNNING",
          phase: "downloading",
          attempt: 1,
          generation: 2,
          sequence: 99,
          observationId: "obs-a", // RETIRED!
          bytesDoneTotal: "299999999",
          bytesTotal: "314572800",
          totalKind: "exact",
          exactPercent: 95,
          displayPercent: 95,
          ratePerSec: 99 * 1024 * 1024,
          etaSeconds: 1,
          sampledAtMs: 1_800,
          activeTargets: [],
        });
        await flushMicrotasks(12);
      });
      expect(client.activityStore.getSnapshot().jobs[0]?.progress.display_percent).toBe(20);
      expect(client.activityStore.getSnapshot().jobs[0]?.progress.watermark.observation_id).toBe("obs-b");

      // D04: Live zero-speed server heartbeats (t=2200, t=2900 -> >1s elapsed with 0 progress) stay LIVE + STALLED!
      for (const [stepClock, seq] of [
        [2_200, 2],
        [2_900, 3],
      ] as const) {
        clockMs = stepClock;
        await act(async () => {
          watchHandle!.pushFrame({
            observationStatus: "OBSERVATION_LIFECYCLE_STATUS_LIVE",
            state: "JOB_STATE_RUNNING",
            phase: "downloading",
            attempt: 1,
            generation: 2,
            sequence: seq,
            observationId: "obs-b",
            bytesDoneTotal: "62914560", // unchanged
            bytesTotal: "314572800",
            totalKind: "exact",
            exactPercent: 20,
            displayPercent: 20,
            ratePerSec: 0,
            etaSeconds: null,
            waitingReason: "none",
            targetsKnown: 3,
            sampledAtMs: stepClock,
            activeTargets: [
              {
                targetKey: "t-b",
                name: "b.mp4",
                attempt: 1,
                generation: 2,
                sequence: seq,
                observationId: "obs-b",
                phase: "downloading",
                unit: "bytes",
                completed: "52428800",
                total: "104857600",
                totalKind: "exact",
                percent: 50,
                ratePerSec: 0,
                etaSeconds: null,
                waitingReason: "stalled",
              },
            ],
          });
          runtime.tickActivityStaleness();
          await flushMicrotasks(12);
        });
      }

      const stalledProg = client.activityStore.getSnapshot().jobs[0]!.progress;
      expect(stalledProg.observation_status).toBe("live");
      expect(stalledProg.observation_stale).toBe(false);
      expect(stalledProg.waiting_reason).toBe("stalled");
      expect(stalledProg.eta_kind).toBe("stalled");
      expect(stalledProg.eta_seconds).toBeNull();
      expect(stalledProg.rate_per_sec).toBe(0);
      expect(render.container.querySelector('[data-testid="progress-status-badge"]')?.textContent).toBe("Stalled");

      // Genuine >1s silence (t=4000, 1100ms after last frame at t=2900) -> marks DISCONNECTED / observation_stale!
      clockMs = 4_000;
      await act(async () => {
        runtime.tickActivityStaleness();
        await flushMicrotasks(12);
      });
      const disconnectedJob = client.activityStore.getSnapshot().jobs[0]!;
      expect(disconnectedJob.progress.observation_stale).toBe(true);
      expect(disconnectedJob.progress.waiting_reason).toBe("disconnected");
      expect(disconnectedJob.progress.eta_kind).toBe("disconnected");
      expect(disconnectedJob.progress.rate_per_sec).toBeNull();
      expect(disconnectedJob.progress.eta_seconds).toBeNull();
      // Terminal Target A keeps its failed state untouched while active Target B marks disconnected!
      expect(disconnectedJob.targets["t-a"]?.status).toBe("failed");
      expect(disconnectedJob.targets["t-a"]?.observation_stale).toBe(false);
      expect(disconnectedJob.targets["t-b"]?.observation_stale).toBe(true);
      expect(disconnectedJob.targets["t-b"]?.waiting_reason).toBe("disconnected");
      expect(render.container.querySelector('[data-testid="progress-status-badge"]')?.textContent).toBe(
        "Observation stale",
      );

      // Authoritative durable PauseJob accepted AFTER generation=2 advancement (even without live watermark)!
      await act(async () => {
        await client.dispatchActivity({ kind: "pause_job", run_command_id: "job-guard" });
        await flushMicrotasks(16);
      });
      const pausedJob = client.activityStore.getSnapshot().jobs[0]!;
      expect(pausedJob.progress.state).toBe("paused");
      expect(pausedJob.progress.waiting_reason).toBe("paused");
      expect(pausedJob.progress.observation_stale).toBe(false);
      expect(pausedJob.supports_pause).toBe(false);
      expect(pausedJob.supports_resume).toBe(true);
      expect(watchHandle!.isAborted()).toBe(true);
    } finally {
      watchHandle?.closeClean();
      render.cleanup();
      await client.close();
    }
  });
});

// ---------------------------------------------------------------------------
// (c) D05 Capability & can_pause/can_resume Gating + Lifecycle Actions
// ---------------------------------------------------------------------------

describe("Web activity worker contract (c): D05 Pause/Resume/Cancel/Retry & capability gating", () => {
  it("gates resumable vs non-resumable jobs, auto-rewatches on Resume/Retry, retires attempt-1 observations, and enforces fail-closed server remote_management", async () => {
    const rpcCalls: Array<{ readonly method: string; readonly body: Record<string, unknown> }> = [];
    const watchStreams: WatchStreamHandle[] = [];

    const fetchImpl: typeof fetch = async (input, init) => {
      const url = typeof input === "string" ? input : input instanceof URL ? input.toString() : input.url;
      const method = url.split("/").pop() ?? "";
      const body = typeof init?.body === "string" ? (JSON.parse(init.body) as Record<string, unknown>) : {};
      rpcCalls.push({ method, body });

      if (method === "ListJobs") {
        return new Response(
          JSON.stringify({
            jobs: [
              {
                commandId: "job-resumable",
                workspaceId: "ws-d05",
                providerId: "media-sync",
                name: "Resumable Sync",
                state: "JOB_STATE_RUNNING",
                attempt: 1,
                revision: 2,
                canPause: true,
                canResume: false,
                canCancel: true,
              },
              {
                commandId: "job-capture",
                workspaceId: "ws-d05",
                providerId: "live-capture",
                name: "Non-Resumable Capture",
                state: "JOB_STATE_RUNNING",
                attempt: 1,
                revision: 1,
                canPause: false,
                canResume: false,
                canCancel: true,
              },
            ],
          }),
          { status: 200, headers: { "Content-Type": "application/json" } },
        );
      }

      if (method === "WatchJobProgress") {
        const created = createControllableConnectStream(init?.signal ?? undefined);
        watchStreams.push(created.handle);
        return created.response;
      }

      if (method === "PauseJob") {
        return new Response(
          JSON.stringify({
            commandId: body.commandId,
            workspaceId: "ws-d05",
            name: "Resumable Sync",
            state: "JOB_STATE_PAUSED",
            attempt: 1,
            revision: 3,
          }),
          { status: 200, headers: { "Content-Type": "application/json" } },
        );
      }

      if (method === "ResumeJob") {
        return new Response(
          JSON.stringify({
            commandId: body.commandId,
            workspaceId: "ws-d05",
            name: "Resumable Sync",
            state: "JOB_STATE_PENDING",
            attempt: 1,
            revision: 4,
          }),
          { status: 200, headers: { "Content-Type": "application/json" } },
        );
      }

      if (method === "CancelJob") {
        return new Response(
          JSON.stringify({
            commandId: body.commandId,
            workspaceId: "ws-d05",
            name: "Resumable Sync",
            state: "JOB_STATE_CANCELLED",
            attempt: 1,
            revision: 5,
          }),
          { status: 200, headers: { "Content-Type": "application/json" } },
        );
      }

      if (method === "StartJob") {
        return new Response(
          JSON.stringify({
            commandId: body.commandId,
            workspaceId: "ws-d05",
            name: "Resumable Sync",
            state: "JOB_STATE_RUNNING",
            attempt: 2,
            revision: 6,
          }),
          { status: 200, headers: { "Content-Type": "application/json" } },
        );
      }

      return new Response(JSON.stringify({}), { status: 200, headers: { "Content-Type": "application/json" } });
    };

    // 1. Read-only library + managementAuthorized=true -> rating blocked, job controls enabled!
    const mockBindings = createMockWasmBindings({ serverRemoteManagement: true });
    const backend = createWasmWorkerBackend(mockBindings.bindingsBridge, {
      fetchImpl,
      activityStalenessCheckIntervalMs: 0,
    });
    const { transport } = createInMemoryWorkerTransport(backend);
    const client = new TroveUiWorkerClient(transport);

    const render = mountReact(<WebWorkspaceView client={client} />);
    try {
      await act(async () => {
        await client.connectHttpsRemote({
          workspaceId: "ws-d05",
          url: "https://nas.example.test",
          token: "ro-lib-token",
          managementToken: "mgmt-secret",
          writable: false,
          managementAuthorized: true,
        });
        await flushMicrotasks(16);
      });

      // Read-only rating writes MUST still be blocked while job controls work!
      await act(async () => {
        await expect(client.rateWork("work-1", 4)).rejects.toThrow(
          WEB_CAPABILITY_REASONS.REMOTE_READONLY_WRITE,
        );
      });

      // Push attempt-1 live frame on resumable job
      await act(async () => {
        watchStreams[0]?.pushFrame({
          observationStatus: "OBSERVATION_LIFECYCLE_STATUS_LIVE",
          state: "JOB_STATE_RUNNING",
          phase: "downloading",
          attempt: 1,
          generation: 1,
          sequence: 2,
          observationId: "obs-attempt-1",
          bytesDoneTotal: "10485760",
          bytesTotal: "104857600",
          totalKind: "exact",
          exactPercent: 10,
          displayPercent: 10,
          ratePerSec: 5 * 1024 * 1024,
          etaSeconds: 18,
          sampledAtMs: 1000,
        });
        await flushMicrotasks(12);
      });

      // UI shows Pause for resumable job, hides Pause/Resume for non-resumable capture job!
      const jobRows = render.container.querySelectorAll('[data-testid="progress-row"]');
      expect(jobRows).toHaveLength(2);
      expect(jobRows[0]?.querySelector('[data-testid="progress-action-pause"]')).not.toBeNull();
      expect(jobRows[0]?.querySelector('[data-testid="progress-action-resume"]')).toBeNull();
      expect(jobRows[1]?.querySelector('[data-testid="progress-action-pause"]')).toBeNull();
      expect(jobRows[1]?.querySelector('[data-testid="progress-action-resume"]')).toBeNull();
      expect(jobRows[1]?.querySelector('[data-testid="progress-action-cancel"]')).not.toBeNull();

      // Rejecting pause_job on non-resumable capture job BEFORE hitting network
      const pauseCallsBefore = rpcCalls.filter((c) => c.method === "PauseJob").length;
      await act(async () => {
        await expect(
          client.dispatchActivity({ kind: "pause_job", run_command_id: "job-capture" }),
        ).rejects.toBeInstanceOf(WorkerRpcError);
      });
      expect(rpcCalls.filter((c) => c.method === "PauseJob").length).toBe(pauseCallsBefore);

      // Pause -> Resume (returns PENDING & auto-rewatches!) -> Cancel -> Retry (attempt 2 retires attempt-1 obs!)
      await act(async () => {
        await client.dispatchActivity({ kind: "pause_job", run_command_id: "job-resumable" });
        await flushMicrotasks(12);
      });
      expect(client.activityStore.getSnapshot().jobs[0]?.progress.state).toBe("paused");
      expect(client.activityStore.getSnapshot().jobs[0]?.supports_resume).toBe(true);

      const watchCountBeforeResume = watchStreams.length;
      await act(async () => {
        await client.dispatchActivity({ kind: "resume_job", run_command_id: "job-resumable" });
        await flushMicrotasks(12);
      });
      expect(client.activityStore.getSnapshot().jobs[0]?.progress.state).toBe("pending");
      expect(watchStreams.length).toBeGreaterThan(watchCountBeforeResume);

      await act(async () => {
        await client.dispatchActivity({ kind: "cancel_job", run_command_id: "job-resumable" });
        await flushMicrotasks(12);
      });
      expect(client.activityStore.getSnapshot().jobs[0]?.progress.state).toBe("cancelled");
      expect(client.activityStore.getSnapshot().jobs[0]?.supports_retry).toBe(true);

      const watchCountBeforeRetry = watchStreams.length;
      await act(async () => {
        await client.dispatchActivity({ kind: "retry_job", run_command_id: "job-resumable" });
        await flushMicrotasks(12);
      });
      expect(rpcCalls.some((c) => c.method === "StartJob")).toBe(true);
      expect(client.activityStore.getSnapshot().jobs[0]?.progress.watermark.attempt).toBe(2);
      expect(watchStreams.length).toBeGreaterThan(watchCountBeforeRetry);

      // Delayed attempt-1 frame on the new stream MUST be rejected; attempt-2 frame accepted!
      const retryStream = watchStreams[watchStreams.length - 1]!;
      await act(async () => {
        retryStream.pushFrame({
          observationStatus: "OBSERVATION_LIFECYCLE_STATUS_LIVE",
          state: "JOB_STATE_RUNNING",
          phase: "downloading",
          attempt: 1,
          generation: 99,
          sequence: 99,
          observationId: "obs-attempt-1",
          bytesDoneTotal: "99999999",
          bytesTotal: "104857600",
          totalKind: "exact",
          exactPercent: 95,
          displayPercent: 95,
          ratePerSec: 99 * 1024 * 1024,
          sampledAtMs: 2000,
        });
        retryStream.pushFrame({
          observationStatus: "OBSERVATION_LIFECYCLE_STATUS_LIVE",
          state: "JOB_STATE_RUNNING",
          phase: "downloading",
          attempt: 2,
          generation: 1,
          sequence: 1,
          observationId: "obs-attempt-2",
          bytesDoneTotal: "20971520",
          bytesTotal: "104857600",
          totalKind: "exact",
          exactPercent: 20,
          displayPercent: 20,
          ratePerSec: 10 * 1024 * 1024,
          etaSeconds: 8,
          sampledAtMs: 2100,
        });
        await flushMicrotasks(12);
      });
      expect(client.activityStore.getSnapshot().jobs[0]?.progress.display_percent).toBe(20);
      expect(client.activityStore.getSnapshot().jobs[0]?.progress.watermark.observation_id).toBe(
        "obs-attempt-2",
      );
    } finally {
      for (const s of watchStreams) s.closeClean();
      render.cleanup();
      await client.close();
    }

    // 2. Server-side fail-closed `remote_management: false`: ZERO management RPCs even if client asks!
    const deniedCalls: string[] = [];
    const deniedBindings = createMockWasmBindings({ serverRemoteManagement: false });
    const deniedBackend = createWasmWorkerBackend(deniedBindings.bindingsBridge, {
      fetchImpl: async (input) => {
        deniedCalls.push(String(input));
        return new Response("{}", { status: 200 });
      },
      activityStalenessCheckIntervalMs: 0,
    });
    const { transport: deniedTransport } = createInMemoryWorkerTransport(deniedBackend);
    const deniedClient = new TroveUiWorkerClient(deniedTransport);
    try {
      await deniedClient.connectHttpsRemote({
        workspaceId: "ws-d05",
        url: "https://nas.example.test",
        token: "tok",
        writable: true,
        managementAuthorized: true,
      });
      await flushMicrotasks(12);
      expect(deniedCalls).toHaveLength(0);
      expect(deniedClient.statusStore.getSnapshot().capabilities.activityAvailable).toBe(false);
      expect(deniedClient.activityStore.getSnapshot().availability).toEqual({
        available: false,
        reason_code: "management_unauthorized",
        message: WEB_CAPABILITY_REASONS.REMOTE_MANAGEMENT_UNAUTHORIZED,
      });
    } finally {
      await deniedClient.close();
    }
  });
});

// ---------------------------------------------------------------------------
// (d) Explicit Honest Unavailable States Across All Modes & Auth Revocation
// ---------------------------------------------------------------------------

describe("Web activity worker contract (d): honest unavailable states & mid-session revocation", () => {
  it("surfaces exact unavailable reasons with disabled controls for disconnected, OPFS, read-only, non-management, and mid-session 401 revocation", async () => {
    let mgmtCalls = 0;
    let shouldRevokeOnWatch = false;

    const fetchImpl: typeof fetch = async (input) => {
      mgmtCalls += 1;
      const url = typeof input === "string" ? input : input instanceof URL ? input.toString() : input.url;
      const method = url.split("/").pop() ?? "";
      if (shouldRevokeOnWatch) {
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

    const mockBindings = createMockWasmBindings({ serverRemoteManagement: true });
    const backend = createWasmWorkerBackend(mockBindings.bindingsBridge, {
      detectOpfs: async () => true,
      fetchImpl,
      activityStalenessCheckIntervalMs: 0,
    });
    const { transport } = createInMemoryWorkerTransport(backend);
    const client = new TroveUiWorkerClient(transport);

    const render = mountReact(<WebWorkspaceView client={client} />);
    try {
      // 1. Initial disconnected state
      expect(
        render.container.querySelector('[data-testid="jobs-activity-unavailable"]')?.getAttribute(
          "data-unavailable-reason-code",
        ),
      ).toBe("disconnected");
      expect(render.container.querySelector('[data-testid="activity-refresh-button"]')?.disabled).toBe(true);
      expect(render.container.querySelector('[data-testid="activity-active-badge"]')).toBeNull();
      expect(render.container.querySelector('[data-status="Offline"]')).not.toBeNull();

      // 2. OPFS-only mode
      await act(async () => {
        await client.connectOpfsLocal({ workspaceId: "ws-opfs", storageKey: "opfs-k" });
        await flushMicrotasks(12);
      });
      expect(mgmtCalls).toBe(0);
      expect(
        render.container.querySelector('[data-testid="jobs-activity-unavailable"]')?.getAttribute(
          "data-unavailable-reason-code",
        ),
      ).toBe("opfs_local_only");
      expect(render.container.querySelector('[data-testid="activity-unavailable-notice"]')?.textContent).toBe(
        WEB_CAPABILITY_REASONS.OPFS_ACTIVITY_UNAVAILABLE,
      );
      expect(render.container.querySelector('[data-testid="activity-refresh-button"]')?.disabled).toBe(true);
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
      expect(mgmtCalls).toBe(0);
      expect(
        render.container.querySelector('[data-testid="jobs-activity-unavailable"]')?.getAttribute(
          "data-unavailable-reason-code",
        ),
      ).toBe("management_unauthorized");
      expect(render.container.querySelector('[data-testid="activity-unavailable-notice"]')?.textContent).toBe(
        WEB_CAPABILITY_REASONS.ACTIVITY_UNAVAILABLE,
      );

      // 5. Authorized HTTPS management where ListJobs returns 401 -> authoritative revocation wipes ALL domains!
      shouldRevokeOnWatch = true;
      await act(async () => {
        await client.connectHttpsRemote({
          workspaceId: "ws-r",
          url: "https://nas.example.test",
          token: "expired-tok",
          managementToken: "expired-mgmt",
          writable: true,
          managementAuthorized: true,
        });
        await flushMicrotasks(20);
      });
      expect(mgmtCalls).toBeGreaterThan(0);
      expect(client.connectionStore.getSnapshot().phase).toBe("unauthorized");
      expect(client.viewStore.getSnapshot().rows).toHaveLength(0);
      expect(client.activityStore.getSnapshot().jobs).toHaveLength(0);
      expect(client.activityStore.getSnapshot().availability).toMatchObject({
        available: false,
        reason_code: "unauthorized",
      });
      expect(
        render.container.querySelector('[data-testid="jobs-activity-unavailable"]')?.getAttribute(
          "data-unavailable-reason-code",
        ),
      ).toBe("unauthorized");
      expect(render.container.querySelector('[data-status="Unauthorized"]')).not.toBeNull();
      expect(render.container.querySelector('[data-testid="activity-refresh-button"]')?.disabled).toBe(true);
    } finally {
      render.cleanup();
      await client.close();
    }
  });
});

// ---------------------------------------------------------------------------
// (e) Cross-surface disconnect/reconnect resync + mounted MediaStage + D06 + Rating Journal
// ---------------------------------------------------------------------------

describe("Web activity worker contract (e): cross-surface resync, terminal preservation, D06 batch results, and rating journal replay", () => {
  it("keeps MediaStage video mounted across switches, preserves terminal state & units across disconnect/restart, folds D06 File vs Work counts, and replays unsettled u64::MAX ratings", async () => {
    const sharedJournalStorage = createMemoryCommandJournalStorage();
    let watchHandle: WatchStreamHandle | null = null;
    let durableState = "JOB_STATE_RUNNING";

    const fetchImpl: typeof fetch = async (input, init) => {
      const url = typeof input === "string" ? input : input instanceof URL ? input.toString() : input.url;
      const method = url.split("/").pop() ?? "";

      if (method === "ListJobs" || method === "GetJob") {
        const job = {
          commandId: "job-cross",
          workspaceId: "ws-cross",
          providerId: "media-ingest",
          name: "Cross-Surface Batch",
          state: durableState,
          attempt: 1,
          revision: durableState === "JOB_STATE_SUCCEEDED" ? 8 : 2,
          knownBytes: "209715200",
          bytesDoneTotal: durableState === "JOB_STATE_SUCCEEDED" ? "209715200" : "104857600",
          targets: 3,
          publishedFiles: durableState === "JOB_STATE_SUCCEEDED" ? 3 : 0,
        };
        return new Response(
          JSON.stringify(method === "ListJobs" ? { jobs: [job] } : job),
          { status: 200, headers: { "Content-Type": "application/json" } },
        );
      }

      if (method === "WatchJobProgress") {
        const created = createControllableConnectStream(init?.signal ?? undefined);
        watchHandle = created.handle;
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
    const mockBindings1 = createMockWasmBindings({ serverRemoteManagement: true });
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

      // Switch to Workspace, connect, verify Media Stage video DOM node stayed mounted!
      await act(async () => {
        fireEvent(render.container.querySelector('[data-testid="surface-tab-workspace"]')!, "click");
        await client1.connectHttpsRemote({
          workspaceId: "ws-cross",
          url: "https://nas.example.test",
          token: "tok",
          writable: true,
          managementAuthorized: true,
        });
        await flushMicrotasks(16);
      });
      expect(render.container.querySelector('[data-testid="persistent-media-video"]')).toBe(
        videoBeforeSwitch,
      );

      // Stream live frame with bytes + media_microseconds stage meters -> then finish as succeeded!
      await act(async () => {
        watchHandle!.pushFrame({
          observationStatus: "OBSERVATION_LIFECYCLE_STATUS_LIVE",
          state: "JOB_STATE_RUNNING",
          phase: "transcoding",
          attempt: 1,
          generation: 1,
          sequence: 1,
          observationId: "obs-cross-1",
          bytesDoneTotal: "104857600",
          bytesTotal: "209715200",
          totalKind: "exact",
          exactPercent: 50,
          displayPercent: 50,
          ratePerSec: 8 * 1024 * 1024,
          etaSeconds: 12,
          sampledAtMs: 1000,
          stageMeters: [
            { stage: "download", unit: "bytes", completed: "209715200", total: "209715200", totalKind: "exact" },
            { stage: "transcode", unit: "media_microseconds", completed: "45000000", total: "90000000", totalKind: "exact", ratePerSec: 2_000_000, etaSeconds: 22 },
          ],
        });
        durableState = "JOB_STATE_SUCCEEDED";
        watchHandle!.pushFrame({
          observationStatus: "OBSERVATION_LIFECYCLE_STATUS_COMPLETED",
          state: "JOB_STATE_SUCCEEDED",
          phase: "done",
          attempt: 1,
          generation: 1,
          sequence: 2,
          observationId: "obs-cross-1",
          bytesDoneTotal: "209715200",
          bytesTotal: "209715200",
          totalKind: "exact",
          exactPercent: 100,
          displayPercent: 100,
          sampledAtMs: 2000,
          stageMeters: [
            { stage: "download", unit: "bytes", completed: "209715200", total: "209715200", totalKind: "exact" },
            { stage: "transcode", unit: "media_microseconds", completed: "90000000", total: "90000000", totalKind: "exact" },
          ],
        });
        // Delayed non-terminal frame MUST NEVER regress terminal succeeded job!
        watchHandle!.pushFrame({
          observationStatus: "OBSERVATION_LIFECYCLE_STATUS_LIVE",
          state: "JOB_STATE_RUNNING",
          phase: "transcoding",
          attempt: 1,
          generation: 1,
          sequence: 3,
          observationId: "obs-cross-1",
          bytesDoneTotal: "120000000",
          bytesTotal: "209715200",
          totalKind: "exact",
          exactPercent: 57,
          displayPercent: 57,
          sampledAtMs: 2100,
        });
        await flushMicrotasks(16);
      });

      const finishedJob = client1.activityStore.getSnapshot().jobs[0]!;
      expect(finishedJob.progress.state).toBe("succeeded");
      expect(finishedJob.progress.display_percent).toBe(100);
      expect(finishedJob.progress.stage_meters.map((m) => m.unit)).toEqual([
        "bytes",
        "media_microseconds",
      ]);

      // D06: Open View This Batch -> distinct 3 Files vs 2 Works!
      await act(async () => {
        await client1.dispatchActivity({ kind: "open_view_this_batch", run_command_id: "job-cross" });
        await flushMicrotasks(12);
      });
      const batch = client1.activityStore.getSnapshot().view_this_batch!;
      expect(batch.status).toBe("ready");
      expect(batch.imported_file_total).toBe(3);
      expect(batch.imported_work_total).toBe(2);
      expect(render.container.querySelector('[data-testid="batch-files-count"]')?.textContent).toContain("3");
      expect(render.container.querySelector('[data-testid="batch-works-count"]')?.textContent).toContain("2");

      // Dispatch a rating write that lands in unknown_awaiting_reconcile with lossless u64::MAX peer_id
      await act(async () => {
        await client1.rateWork(
          "work-1",
          5,
          [{ peer_id: U64_MAX_PEER_ID, counter: 10 }],
          { previousRating100: 60 },
        );
        await flushMicrotasks(12);
      });
      const originalCmdId = Object.keys(client1.actionCenterStore.getSnapshot().commands)[0]!;
      expect(originalCmdId).toBeTruthy();

      // Switch back to Media Stage -> exact same <video> DOM node!
      await act(async () => {
        fireEvent(render.container.querySelector('[data-testid="surface-tab-media"]')!, "click");
        await flushMicrotasks(8);
      });
      expect(render.container.querySelector('[data-testid="persistent-media-video"]')).toBe(
        videoBeforeSwitch,
      );

      // Disconnect and terminate Worker #1
      await act(async () => {
        await client1.disconnect("offline", "Network interrupted");
        await client1.close();
      });
    } finally {
      watchHandle?.closeClean();
      render.cleanup();
    }

    // Worker #2 (fresh restart sharing the same durable WebCommandJournal!)
    const mockBindings2 = createMockWasmBindings({ serverRemoteManagement: true });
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
      await flushMicrotasks(20);

      // Reconnected activity preserves terminal succeeded job cleanly (no unnecessary WatchJobProgress regression)
      const reconnectedJob = client2.activityStore.getSnapshot().jobs[0]!;
      expect(reconnectedJob.progress.state).toBe("succeeded");
      expect(reconnectedJob.progress.display_percent).toBe(100);

      // Durable rating command replayed automatically with lossless u64::MAX peer_id!
      const replayedRate = mockBindings2.dispatchedActions.find(
        (intent) => intent.kind === "rate_work" && intent.work_id === "work-1",
      );
      expect(replayedRate).toBeDefined();
      if (replayedRate?.kind === "rate_work") {
        expect(replayedRate.expected_version).toEqual([{ peer_id: U64_MAX_PEER_ID, counter: 10 }]);
        expect(replayedRate.input).toEqual({ kind: "stars", stars: 5 });
      }
      // Once reconciled, new writes to work-1 succeed cleanly!
      await expect(client2.rateWork("work-1", 4)).resolves.toBeDefined();
    } finally {
      await client2.close();
    }
  });
});
