import { coordinatorFixture, portableFixture } from "./coordinator-fixture.ts";
import { emptyLedger, idleEditor, FixtureStorage, SaveAsOwner } from "./save-as-fixture.ts";
import type { RowFrame, RowSessionHandle } from "../src/worker/row-frames.ts";
import { seededActivity } from "./row-fixtures.ts";
import { describe, expect, it } from "bun:test";
import { readFileSync } from "node:fs";
import { resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { useEffect, useState } from "react";
import {
  act,
  fireEvent,
  mountReact,
} from "../../../packages/components/tests/dom-harness.ts";
import type {
  ActionCenterSnapshot,
  ActionIntent,
  ActivityIntent,
  ActivitySnapshot,
  ConnectionIntent,
  ConnectionSnapshot,
  InspectorIntent,
  InspectorSnapshot,
  ItemVersion,
  ViewEditorIntent,
  ViewEditorSnapshot,
  ViewRow,
  ViewSessionSnapshot,
} from "@trove/panels";
import {
  resolveWebCapabilities,
  WEB_CAPABILITY_REASONS,
} from "../src/capabilities.ts";
import {
  createInMemoryWorkerTransport,
  createMemoryCommandJournalStorage,
  TroveUiWorkerClient,
  WebCommandJournal,
  WorkerRpcError,
} from "../src/worker/client.ts";
import type { WorkerConnectConfig, WorkerOutboundMessage, WorkerRequest } from "../src/worker/protocol.ts";
import type {
  WorkerAsyncStream,
  WorkerLibraryHandle,
  WorkerOpenedBundle,
  WorkerSnapshotEnvelope,
  WorkerUiAppHandle,
  WorkerUniFfiMediaOpenTarget,
  WorkerWasmBackend,
} from "../src/worker/runtime.ts";
import { createWasmWorkerBackend } from "../src/worker/wasm-backend.ts";
import type { GeneratedWasmApiLike } from "../src/worker/wasm-backend.ts";
import { WebSurfaceShell } from "../src/workspace/WebSurfaceShell.tsx";
import type { WebAppSurface } from "../src/workspace/WebSurfaceShell.tsx";
import { WebWorkspaceView } from "../src/workspace/WebWorkspaceView.tsx";

const TEST_DIR = fileURLToPath(new URL(".", import.meta.url));
const U64_MAX_STR = "18446744073709551615";
const U64_OVER_SAFE_INT_STR = "9007199254740993";

async function flushMicrotasks(rounds = 10): Promise<void> {
  for (let i = 0; i < rounds; i += 1) {
    await Promise.resolve();
  }
}

interface Deferred<T> {
  readonly promise: Promise<T>;
  readonly resolve: (value: T) => void;
  readonly reject: (reason?: unknown) => void;
}

function createDeferred<T>(): Deferred<T> {
  let resolve!: (value: T) => void;
  let reject!: (reason?: unknown) => void;
  const promise = new Promise<T>((res, rej) => {
    resolve = res;
    reject = rej;
  });
  return { promise, resolve, reject };
}

class ControlledPushStream<T> implements WorkerAsyncStream<T> {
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
        return new Promise<IteratorResult<T>>((resolve) => {
          this.waiters.push(resolve);
        });
      },
    };
  }
}

interface ControlledSession<TSnap, TIntent> {
  readonly handle: RowSessionHandle;
  readonly pushDelta: (next: TSnap, header: TSnap, lists: RowFrame["lists"]) => WorkerSnapshotEnvelope;
  readonly pushSnapshot: (next: TSnap, revisionOverride?: number, generationOverride?: number) => void;
  readonly setDispatchOverride: (
    fn: ((intent: TIntent, defaultApply: () => Promise<WorkerSnapshotEnvelope>) => Promise<WorkerSnapshotEnvelope>) | null,
  ) => void;
  readonly receivedIntents: TIntent[];
  readonly getState: () => TSnap;
  readonly getRevision: () => number;
}

function createControlledSession<TSnap, TIntent>(
  initial: TSnap,
  reduce: (current: TSnap, intent: TIntent) => TSnap,
): ControlledSession<TSnap, TIntent> {
  const rowId = crypto.randomUUID();
  let state = initial;
  let revision = 1;
  let generation = 1;
  const streams = new Set<ControlledPushStream<WorkerSnapshotEnvelope>>();
  const rows = new Set<ControlledPushStream<RowFrame>>();
  const receivedIntents: TIntent[] = [];
  let dispatchOverride:
    | ((intent: TIntent, defaultApply: () => Promise<WorkerSnapshotEnvelope>) => Promise<WorkerSnapshotEnvelope>)
    | null = null;

  const toEnvelope = (snap: TSnap, rev = revision, gen = generation): WorkerSnapshotEnvelope => ({
    revision: BigInt(rev),
    generation: BigInt(gen),
    json: JSON.stringify(snap),
  });

  const handle: RowSessionHandle = {
    rowUpdates: () => {
      const stream = new ControlledPushStream<RowFrame>();
      rows.add(stream);
      stream.push({ sessionId: rowId, base: null, snapshot: handle.snapshot(), lists: [] });
      return stream;
    },
    snapshot: () => toEnvelope(state),
    states: () => {
      const stream = new ControlledPushStream<WorkerSnapshotEnvelope>();
      streams.add(stream);
      return stream;
    },
    dispatchJson: async (intentJson: string) => {
      const intent = JSON.parse(intentJson) as TIntent;
      receivedIntents.push(intent);
      const defaultApply = async () => {
        state = reduce(state, intent);
        revision += 1;
        const env = toEnvelope(state);
        for (const stream of rows) stream.push({ sessionId: rowId, base: null, snapshot: env, lists: [] });
        for (const stream of streams) {
          stream.push(env);
        }
        return env;
      };
      if (dispatchOverride) {
        return dispatchOverride(intent, defaultApply);
      }
      return defaultApply();
    },
    close: async () => {
      for (const stream of streams) {
        stream.cancel();
      }
      streams.clear();
      for (const stream of rows) stream.cancel();
      rows.clear();
      return { clean: true, errors: [] };
    },
  };

  return {
    handle,
    receivedIntents,
    getState: () => state,
    getRevision: () => revision,
    setDispatchOverride: (fn) => {
      dispatchOverride = fn;
    },
    pushDelta: (next, header, lists) => {
      const base = BigInt(revision);
      revision += 1;
      state = next;
      const frame = { sessionId: rowId, base, snapshot: toEnvelope(header), lists };
      for (const stream of rows) stream.push(frame);
      return toEnvelope(state);
    },
    pushSnapshot: (next, revOverride, genOverride) => {
      state = next;
      revision = revOverride ?? revision + 1;
      generation = genOverride ?? generation;
      const env = toEnvelope(state, revision, generation);
      for (const stream of rows) stream.push({ sessionId: rowId, base: null, snapshot: env, lists: [] });
      for (const stream of streams) {
        stream.push(env);
      }
    },
  };
}

function makeWorkRow(
  idSuffix: string,
  title: string,
  rating100: number | null,
  expectedSize = 4096,
): ViewRow {
  return {
    row_id: `row-work-${idSuffix}`,
    item_id: `item-work-${idSuffix}`,
    work_id: `work-${idSuffix}`,
    title,
    subtitle: "local",
    fields: [
      {
        key: "work.rating100",
        format: "rating",
        value: rating100 === null ? { kind: "empty" } : { kind: "rating100", value: rating100 },
      },
    ],
    media_ref: {
      file_id: `file-${idSuffix}`,
      expected_hash: "a".repeat(64),
      expected_size: expectedSize,
      media_type: "video/mp4",
      media_kind: "video",
      duration_ms: 10_000,
    },
    binding: {
      artifact_id: `art-${idSuffix}`,
      binding_id: `bind-${idSuffix}`,
      file_id: `file-${idSuffix}`,
      expected_hash: "a".repeat(64),
      expected_size: expectedSize,
    },
  };
}

function makeInspectorForWork(
  idSuffix: string,
  title: string,
  rating100: number | null,
  version: ItemVersion | null,
): InspectorSnapshot {
  return {
    generation: 1,
    phase: { phase: "ready" },
    target: {
      row_id: `row-work-${idSuffix}`,
      work_id: `work-${idSuffix}`,
      binding_id: `bind-${idSuffix}`,
      file_id: `file-${idSuffix}`,
    },
    detail: {
      title,
      source_provider: "local",
      media_count: 1,
      rating100,
      locked_fields: [],
      fields: [],
      relations: [],
      members: [
        {
          artifact_id: `art-${idSuffix}`,
          binding_id: `bind-${idSuffix}`,
          file_id: `file-${idSuffix}`,
          title: `${title}.mp4`,
          media_kind: "video",
          expected_hash: "a".repeat(64),
          expected_size: 4096,
        },
      ],
      disambiguation: {
        kind: "single_work",
        work_id: `work-${idSuffix}`,
        work_title: title,
        rating100,
      },
      expected_version: version,
    },
    can_preview: true,
    can_rate: true,
    rating_disabled_reason: null,
  };
}

interface ControllableBackendOptions {
  readonly owner?: SaveAsOwner;
  readonly rows?: readonly ViewRow[];
  readonly initialInspector?: InspectorSnapshot;
  readonly includeActivity?: boolean;
  readonly remoteManagementCap?: boolean;
  readonly playbackBridgeAvailable?: boolean;
  readonly onOpenLibrary?: (config: WorkerConnectConfig) => Promise<void> | void;
  readonly onOpenMediaTarget?: (target: WorkerUniFfiMediaOpenTarget) => Promise<unknown>;
  readonly actionMode?: "settle" | "stay_pending" | "stay_unknown_reconcile";
}

interface ControllableBackendContext {
  readonly backend: WorkerWasmBackend;
  readonly receivedViewIntents: Array<Record<string, unknown>>;
  readonly receivedActions: ActionIntent[];
  readonly receivedMediaTargets: WorkerUniFfiMediaOpenTarget[];
  readonly retainedMediaClosed: number[];
  latestConnectionSession: ControlledSession<ConnectionSnapshot, ConnectionIntent> | null;
  latestViewSession: ControlledSession<ViewSessionSnapshot, Record<string, unknown>> | null;
  latestInspectorSession: ControlledSession<InspectorSnapshot, InspectorIntent> | null;
  latestActivitySession: ControlledSession<ActivitySnapshot, ActivityIntent> | null;
  latestActionSession: ControlledSession<ActionCenterSnapshot, ActionIntent> | null;
  latestEditorSession: ControlledSession<ViewEditorSnapshot, ViewEditorIntent> | null;
}

function createControllableBackend(
  options: ControllableBackendOptions = {},
): ControllableBackendContext {
  const row1 = makeWorkRow("1", "Aurora Clip", 60);
  const row2 = makeWorkRow("2", "Canyon Time Lapse", 20);
  const rows = options.rows ?? [row1, row2];
  const initialInspector =
    options.initialInspector ??
    makeInspectorForWork("1", "Aurora Clip", 60, [{ peer_id: U64_MAX_STR, counter: 41 }]);

  const ctx: ControllableBackendContext = {
    backend: null as unknown as WorkerWasmBackend,
    receivedViewIntents: [],
    receivedActions: [],
    receivedMediaTargets: [],
    retainedMediaClosed: [],
    latestConnectionSession: null,
    latestViewSession: null,
    latestInspectorSession: null,
    latestActivitySession: null,
    latestActionSession: null,
    latestEditorSession: null,
  };

  let mediaCounter = 0;

  const backend: WorkerWasmBackend = {
    async openLibrary(config: WorkerConnectConfig): Promise<WorkerOpenedBundle> {
      await options.onOpenLibrary?.(config);

      const connSession = createControlledSession<ConnectionSnapshot, ConnectionIntent>(
        {
          node_id: config.nodeId ?? "web-worker",
          workspace_id: config.workspaceId,
          route_generation: "1",
          phase: "connecting",
          capabilities: {
            local_library: config.mode === "opfs_local",
            local_management: false,
            remote_media: config.mode === "https_remote" || Boolean(config.mode === "opfs_local" && config.hasPairedRemote),
            remote_management:
              config.mode === "https_remote" &&
              (options.remoteManagementCap ?? Boolean(config.managementAuthorized)),
            search_ready: true,
          },
          remote_confirmed_watermark: null,
          sync_commits: {},
          reconciling_commands: [],
          last_error: null,
          closed: false,
        },
        (cur, intent) => {
          if (intent.kind === "connect") {
            return { ...cur, phase: "connected", route_generation: String(BigInt(cur.route_generation) + 1n) };
          }
          return cur;
        },
      );
      ctx.latestConnectionSession = connSession;

      const inspectorSession = createControlledSession<InspectorSnapshot, InspectorIntent>(
        initialInspector,
        (cur, intent) => {
          if (intent.kind === "clear") {
            return { ...cur, phase: { phase: "empty" }, target: null, detail: null, can_rate: false };
          }
          if (intent.kind === "select") {
            if (intent.target.work_id === "work-2") {
              return makeInspectorForWork("2", "Canyon Time Lapse", 20, [
                { peer_id: U64_MAX_STR, counter: 99 },
              ]);
            }
            if (intent.target.work_id === "work-1") {
              return makeInspectorForWork("1", "Aurora Clip", 60, [
                { peer_id: U64_MAX_STR, counter: 41 },
              ]);
            }
          }
          return cur;
        },
      );
      ctx.latestInspectorSession = inspectorSession;

      const actionMode = options.actionMode ?? "settle";
      const actionSession = createControlledSession<ActionCenterSnapshot, ActionIntent>(
        {
          commands: {},
          active_by_entity: {},
          unresolved_count: 0,
          latest_undo: null,
          closed: false,
        },
        (cur, intent) => {
          ctx.receivedActions.push(intent);
          if (intent.kind === "dispatch_undo") {
            const { new_command_id: id, undo_token: token } = intent;
            const pending = {
              command_id: id, category: "work_write", action_key: "work.undo_rating",
              target_entity_id: token.work_id, undo_of_command_id: token.original_command_id,
              frozen: {
                target_entity_id: token.work_id, binding_id: null, expected_version: token.confirmed_version,
                params: null, previous_rating100: null, active_filter_may_exclude: false,
              },
              idempotent_reconcilable: true, status: { status: "pending" },
              created_at_ms: 1000, updated_at_ms: 1000,
            } as const;
            return {
              ...cur, commands: { ...cur.commands, [id]: pending },
              active_by_entity: { ...cur.active_by_entity, [token.work_id]: id },
              unresolved_count: cur.unresolved_count + 1,
            };
          }
          if (intent.kind === "rate_work") {
            const targetRating =
              intent.input.kind === "clear"
                ? null
                : intent.input.kind === "stars"
                  ? intent.input.stars * 20
                  : intent.input.rating100;
            const confirmedVersion: ItemVersion = [{ peer_id: U64_MAX_STR, counter: 42 }];
            const status =
              actionMode === "stay_pending"
                ? ({ status: "pending" } as const)
                : actionMode === "stay_unknown_reconcile"
                  ? ({ status: "unknown_awaiting_reconcile", reason: "awaiting_server_receipt" } as const)
                  : ({
                      status: "succeeded",
                      receipt: {
                        command_id: intent.command_id,
                        confirmed_version: confirmedVersion,
                        new_rating100: targetRating,
                        rating_cleared: intent.input.kind === "clear",
                      },
                    } as const);
            const settled = status.status === "succeeded";
            return {
              ...cur,
              active_by_entity: settled
                ? cur.active_by_entity
                : { ...cur.active_by_entity, [intent.work_id]: intent.command_id },
              unresolved_count: settled ? cur.unresolved_count : cur.unresolved_count + 1,
              latest_undo: settled
                ? {
                    work_id: intent.work_id,
                    restore_rating100: intent.previous_rating100,
                    confirmed_version: confirmedVersion,
                    original_command_id: intent.command_id,
                    retain_playback: true,
                  }
                : cur.latest_undo ?? null,
              commands: {
                ...cur.commands,
                [intent.command_id]: {
                  command_id: intent.command_id,
                  category: "work_write",
                  action_key: intent.input.kind === "clear" ? "work.clearRating" : "work.rate",
                  target_entity_id: intent.work_id,
                  frozen: {
                    target_entity_id: intent.work_id,
                    binding_id: intent.binding_id,
                    expected_version: intent.expected_version,
                    params: intent.input,
                    previous_rating100: intent.previous_rating100,
                    active_filter_may_exclude: intent.active_filter_may_exclude,
                  },
                  idempotent_reconcilable: true,
                  status,
                  created_at_ms: 1000,
                  updated_at_ms: 1001,
                },
              },
            };
          }
          return cur;
        },
      );
      ctx.latestActionSession = actionSession;

      ctx.latestActivitySession = options.includeActivity && config.mode === "https_remote" && config.managementAuthorized
        ? createControlledSession<ActivitySnapshot, ActivityIntent>({
              node_id: config.nodeId ?? "web-worker",
              workspace_id: config.workspaceId,
              jobs: [
                {
                  run_command_id: "job-sensitive-1",
                  namespace: "imports",
                  workspace_id: config.workspaceId,
                  node_id: config.nodeId ?? "web-worker",
                  name: "Private Import Batch",
                  provider_id: "generic-feed",
                  progress: {
                    watermark: {
                      attempt: 1,
                      generation: 1,
                      sequence: 1,
                      stage_instance: 1,
                      observation_id: "obs-1",
                    },
                    state: "running",
                    phase: "downloading",
                    completed: 100,
                    total: 200,
                    total_kind: "exact",
                    exact_percent: 50,
                    display_percent: 50,
                    bytes_retried: 0,
                    rate_per_sec: 10,
                    eta_seconds: 10,
                    eta_basis: "overall_bytes",
                    waiting_reason: "none",
                    observation_stale: false,
                    targets_known: 1,
                    targets_done: 0,
                    targets_final: true,
                    last_sample_at_ms: 1700000000000,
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
              next_cursor: null,
              has_more: false,
              badge: { active_count: 1, has_error: false },
              active_observation_counts: { "job-sensitive-1": 1 },
              view_this_batch: null,
              loading: false,
              last_error: null,
              closed: false,
          }, (state) => state)
        : null;
      const activity = ctx.latestActivitySession && seededActivity(ctx.latestActivitySession.handle);

      const app: WorkerUiAppHandle = {
        ...(activity && { openActivity: activity.openActivity }),
        ...(options.owner?.app ?? emptyLedger(config.workspaceId)),
        openPortableManagementWithTransport: () => portableFixture(),
        openCoordinator: coordinatorFixture({
          connection: () => connSession.handle,
          inspector: () => inspectorSession.handle,
          actions: () => actionSession.handle,
          view: async (sessionId: string, viewId: string) => {
            // Real Rust ViewSession starts idle/empty until `request_page(initial)` is dispatched!
            const viewSession = createControlledSession<ViewSessionSnapshot, Record<string, unknown>>(
              {
                session_id: sessionId,
                view_id: viewId,
                title: viewId === "rated" ? "Rated Works" : "Recent Imports",
                source_kind: "works",
                generation: "1",
                revision: "1",
                read_version: { epoch: "ep-1", change_head: "1" },
                phase: { phase: "idle" },
                capabilities: {
                  can_search: true,
                  can_rate: true,
                  can_edit_view: true,
                  can_rerandomize: false,
                  supported_layouts: ["list", "gallery", "column"],
                },
                layout: "list",
                sections: [],
                rows: [],
                selection: null,
                anchor: null,
                has_previous: false,
                has_next: false,
                resident_page_count: 0,
                total_rows: 0,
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
                  visible_columns: [
                    { field_key: "work.title", label: "Title", width: 280, min_width: 140, sortable: true, compact_priority: 1 },
                  ],
                  overflow_to_inspector: [],
                },
                resolved_media: null,
                media_error: null,
              },
              (cur, intent) => {
                ctx.receivedViewIntents.push(intent);
                if (intent.kind === "request_page") {
                  return {
                    ...cur,
                    phase: { phase: "ready" },
                    rows: [...rows],
                    selection: rows[0]?.row_id ?? null,
                    anchor: rows[0] ? { row_id: rows[0].row_id } : null,
                    resident_page_count: 1,
                    total_rows: rows.length,
                  };
                }
                if (intent.kind === "apply_refresh") {
                  return { ...cur, refresh_notice: null, phase: { phase: "ready" } };
                }
                if (intent.kind === "select") {
                  return { ...cur, selection: (intent.row_id as string | null) ?? null };
                }
                if (intent.kind === "set_layout") {
                  return { ...cur, layout: intent.layout as ViewSessionSnapshot["layout"] };
                }
                return cur;
              },
            );
            ctx.latestViewSession = viewSession;
            return viewSession.handle;
          },
        }, config.workspaceId, config.nodeId),
        openViewEditor: async (existingViewId: string | null, canPublishMounts: boolean) => {
          const editorSession = createControlledSession<ViewEditorSnapshot, ViewEditorIntent>(
            {
              original_item_id: existingViewId,
              phase: { phase: "editing" },
              draft: {
                version: 1,
                name: "Secret Draft View",
                source: { kind: "Works" },
                query: { groups: [], orders: [] },
                presentation: { layout: "list", fields: [], inspector: [] },
                actions: [],
                mount: null,
              },
              dirty: true,
              permissions: {
                can_write_views: true,
                can_publish_mounts: canPublishMounts,
                granted_action_permissions: ["work.rate"],
                denied_field_keys: [],
              },
              validation_errors: [],
              source_change_impact: {
                invalid_predicate_fields: [],
                invalid_groups: [],
                invalid_order_indices: [],
                invalid_presentation_fields: [],
                invalid_inspector_fields: [],
                invalid_actions: [],
              },
              invalidated_order_indices: [],
              order_targets: [],
              mount_plan_changed: false,
              mount_confirmation_required: false,
              mount_changes_confirmed: false,
              preview: null,
            },
            (cur) => cur,
          );
          ctx.latestEditorSession = editorSession;
          return options.owner?.editor(editorSession.handle) ?? idleEditor(editorSession.handle);
        },
        listViewsJson: async () => JSON.stringify({ builtin: [], persisted: [] }),
        openMediaTarget: async (target: WorkerUniFfiMediaOpenTarget) => {
          ctx.receivedMediaTargets.push(target);
          if (options.onOpenMediaTarget) {
            return options.onOpenMediaTarget(target);
          }
          mediaCounter += 1;
          const id = mediaCounter;
          return {
            id,
            close: async () => {
              ctx.retainedMediaClosed.push(id);
            },
          };
        },
        close: async () => ({ clean: true, errors: [] }),
      };

      const library: WorkerLibraryHandle = {
        beginClose: () => {},
        close: async () => {},
      };

      return {
        library,
        app,
        activityExecutor: activity?.activityExecutor ?? null,
        opfsSupported: true,
        ...(options.playbackBridgeAvailable !== undefined
          ? { playbackBridgeAvailable: options.playbackBridgeAvailable }
          : {}),
      };
    },
    closeWasmRuntime: () => {},
  };

  (ctx as { backend: WorkerWasmBackend }).backend = backend;
  return ctx;
}

// ---------------------------------------------------------------------------
// P0 #8 — Keyboard ratings require matching loaded expected_version & previous_rating100
// ---------------------------------------------------------------------------

describe("P0 #8: Keyboard ratings expected-version & Undo protection", () => {
  it("blocks keyboard rating after rapid selection change before Inspector loads so expected_version is NEVER null and Undo is NEVER corrupted", async () => {
    const harness = createControllableBackend();
    const { transport } = createInMemoryWorkerTransport(harness.backend);
    const client = new TroveUiWorkerClient(transport);

    await client.connectOpfsLocal({
      workspaceId: "ws-p0-8",
      storageKey: "opfs-p0-8",
    });

    // Hold Inspector selection update for work-2 pending to simulate rapid arrow/click + immediate keypress!
    const pendingInspectorSelect = createDeferred<WorkerSnapshotEnvelope>();
    harness.latestInspectorSession!.setDispatchOverride((intent, defaultApply) => {
      if (intent.kind === "select" && intent.target.work_id === "work-2") {
        return pendingInspectorSelect.promise.then(() => defaultApply());
      }
      return defaultApply();
    });

    const render = mountReact(<WebWorkspaceView client={client} />);
    try {
      const row2 = render.container.querySelector('[data-row-id="row-work-2"]');
      const listbox = render.container.querySelector('[role="listbox"]');
      expect(row2).not.toBeNull();
      expect(listbox).not.toBeNull();

      // Rapidly select row-work-2 while Inspector STILL holds work-1 (rating 60, counter 41)!
      await act(async () => {
        fireEvent(row2!, "click");
        await flushMicrotasks();
      });

      expect(client.viewStore.getSnapshot().selection).toBe("row-work-2");
      expect(client.inspectorStore.getSnapshot().detail?.disambiguation).toEqual({
        kind: "single_work",
        work_id: "work-1",
        work_title: "Aurora Clip",
        rating100: 60,
      });

      // Press "5" and "0" on the list while row-work-2 is selected before Inspector finishes loading!
      await act(async () => {
        fireEvent(listbox!, "keydown", { key: "5" });
        fireEvent(listbox!, "keydown", { key: "0" });
        await flushMicrotasks();
      });

      // MUST NOT rate with expected_version: null or work-1's previous_rating100!
      expect(harness.receivedActions).toHaveLength(0);

      // Now finish loading Inspector for work-2 (counter 99, previous rating 20)
      await act(async () => {
        pendingInspectorSelect.resolve(harness.latestInspectorSession!.handle.snapshot());
        await flushMicrotasks();
      });

      expect(client.inspectorStore.getSnapshot().detail?.disambiguation).toEqual({
        kind: "single_work",
        work_id: "work-2",
        work_title: "Canyon Time Lapse",
        rating100: 20,
      });

      // Now press "5" on row-work-2 -> succeeds with exact work-2 expected_version & previous_rating100!
      await act(async () => {
        fireEvent(listbox!, "keydown", { key: "5" });
        await flushMicrotasks();
      });

      expect(harness.receivedActions).toHaveLength(1);
      const action = harness.receivedActions[0]!;
      expect(action.kind).toBe("rate_work");
      if (action.kind === "rate_work") {
        expect(action.work_id).toBe("work-2");
        expect(action.expected_version).toEqual([{ peer_id: U64_MAX_STR, counter: 99 }]);
        expect(action.previous_rating100).toBe(20);
        expect(action.input).toEqual({ kind: "stars", stars: 5 });
      }
    } finally {
      render.cleanup();
      await client.close();
    }
  });
});

// ---------------------------------------------------------------------------
// P0 #9 — Failed workspace switches & PermissionDenied revocation clear ALL sensitive domains
// ---------------------------------------------------------------------------

describe("P0 #9: Authorization revocation and failed workspace switches wipe sensitive snapshots", () => {
  it("immediately wipes ALL prior workspace data BEFORE awaiting replacement setup and leaves ZERO data on failed switch", async () => {
    const switchGate = createDeferred<void>();
    let calls = 0;
    const harness = createControllableBackend({
      includeActivity: true,
      onOpenLibrary: async (config) => {
        calls += 1;
        if (calls === 2) {
          expect(config.workspaceId).toBe("ws-broken");
          await switchGate.promise;
          throw { variant: "Unavailable", message: "Destination workspace offline" };
        }
      },
    });
    const { transport } = createInMemoryWorkerTransport(harness.backend);
    const client = new TroveUiWorkerClient(transport);

    await client.connectHttpsRemote({
      workspaceId: "ws-secret", url: "https://nas.example.test", token: "secret",
      writable: true, managementAuthorized: true,
    });
    await client.openViewEditor("recent_imports");
    await client.rateWork("work-1", 5, [{ peer_id: U64_MAX_STR, counter: 41 }]);

    // Confirm sensitive data is populated across EVERY domain before switching.
    expect(client.viewStore.getSnapshot().rows).toHaveLength(2);
    expect(client.inspectorStore.getSnapshot().detail?.title).toBe("Aurora Clip");
    expect(client.viewEditorStore.getSnapshot()?.draft.name).toBe("Secret Draft View");
    expect(client.actionCenterStore.getSnapshot().latest_undo).not.toBeNull();
    expect(client.activityStore.getSnapshot().jobs).toHaveLength(1);

    // Start switching to a workspace that will fail — verify data is wiped IMMEDIATELY even before openLibrary rejects!
    const switchPromise = client.connectHttpsRemote({
      workspaceId: "ws-broken",
      url: "https://broken.example.test",
      token: "tok-2",
    });
    await flushMicrotasks();

    expect(client.viewStore.getSnapshot().rows).toHaveLength(0);
    expect(client.viewStore.getSnapshot().title).toBe("");
    expect(client.inspectorStore.getSnapshot().detail).toBeNull();
    expect(client.viewEditorStore.getSnapshot()).toBeNull();
    expect(Object.keys(client.actionCenterStore.getSnapshot().commands)).toHaveLength(0);
    expect(client.actionCenterStore.getSnapshot().latest_undo).toBeNull();
    expect(client.activityStore.getSnapshot().jobs).toHaveLength(0);
    expect(client.statusStore.getSnapshot().capabilities.canWrite).toBe(false);

    // Reject switch and confirm ZERO prior workspace data remains.
    switchGate.resolve();
    await expect(switchPromise).rejects.toBeInstanceOf(WorkerRpcError);

    expect(client.connectionStore.getSnapshot().phase).toBe("offline");
    expect(client.viewStore.getSnapshot().rows).toHaveLength(0);
    expect(client.inspectorStore.getSnapshot().detail).toBeNull();
    expect(client.viewEditorStore.getSnapshot()).toBeNull();
    expect(Object.keys(client.actionCenterStore.getSnapshot().commands)).toHaveLength(0);
    expect(client.activityStore.getSnapshot().jobs).toHaveLength(0);

    await client.close();
  });

  it("treats PermissionDenied from constructor AND from streamed ViewSession as authoritative revocation wiping ALL sibling domains", async () => {
    // Part A: Constructor PermissionDenied
    let denyNext = false;
    const harness = createControllableBackend({
      includeActivity: true,
      onOpenLibrary: () => {
        if (denyNext) {
          throw { variant: "PermissionDenied", message: "Workspace role revoked" };
        }
      },
    });
    const { transport } = createInMemoryWorkerTransport(harness.backend);
    const client = new TroveUiWorkerClient(transport);

    await client.connectHttpsRemote({
      workspaceId: "ws-auth",
      url: "https://nas.example.test",
      token: "tok-1",
      writable: true,
      managementAuthorized: true,
    });
    await client.openViewEditor("recent_imports");
    await client.rateWork("work-1", 4, [{ peer_id: U64_MAX_STR, counter: 41 }]);

    expect(client.viewStore.getSnapshot().rows).toHaveLength(2);
    expect(client.inspectorStore.getSnapshot().detail).not.toBeNull();
    expect(client.viewEditorStore.getSnapshot()).not.toBeNull();
    expect(client.activityStore.getSnapshot().jobs).toHaveLength(1);

    // Push a streamed ViewSession snapshot with phase: permission_denied!
    harness.latestViewSession!.pushSnapshot({
      ...harness.latestViewSession!.getState(),
      phase: { phase: "permission_denied" },
      rows: [],
    });
    await flushMicrotasks();

    // ALL sibling domains MUST be wiped and capabilities zeroed!
    expect(client.connectionStore.getSnapshot().phase).toBe("unauthorized");
    expect(client.statusStore.getSnapshot().capabilities.statusBadge).toBe("Unauthorized");
    expect(client.statusStore.getSnapshot().capabilities.canWrite).toBe(false);
    expect(client.statusStore.getSnapshot().capabilities.search.allowed).toBe(false);
    expect(client.statusStore.getSnapshot().capabilities.playback.allowed).toBe(false);
    expect(client.viewStore.getSnapshot().rows).toHaveLength(0);
    expect(client.viewStore.getSnapshot().phase).toEqual({ phase: "permission_denied" });
    expect(client.inspectorStore.getSnapshot().detail).toBeNull();
    expect(client.inspectorStore.getSnapshot().phase).toEqual({ phase: "permission_denied" });
    expect(client.viewEditorStore.getSnapshot()).toBeNull();
    expect(Object.keys(client.actionCenterStore.getSnapshot().commands)).toHaveLength(0);
    expect(client.actionCenterStore.getSnapshot().latest_undo).toBeNull();
    expect(client.activityStore.getSnapshot().jobs).toHaveLength(0);

    // Part B: Reconnect succeeds, populate again, then constructor PermissionDenied revokes!
    await client.connectHttpsRemote({
      workspaceId: "ws-auth",
      url: "https://nas.example.test",
      token: "tok-2",
      writable: true,
      managementAuthorized: true,
    });
    await client.openViewEditor("recent_imports");
    expect(client.viewStore.getSnapshot().rows).toHaveLength(2);

    denyNext = true;
    await expect(
      client.connectHttpsRemote({
        workspaceId: "ws-auth",
        url: "https://nas.example.test",
        token: "tok-revoked",
      }),
    ).rejects.toMatchObject({ code: "permission_denied" });

    expect(client.connectionStore.getSnapshot().phase).toBe("unauthorized");
    expect(client.viewStore.getSnapshot().rows).toHaveLength(0);
    expect(client.inspectorStore.getSnapshot().detail).toBeNull();
    expect(client.viewEditorStore.getSnapshot()).toBeNull();
    expect(client.activityStore.getSnapshot().jobs).toHaveLength(0);
    expect(client.statusStore.getSnapshot().capabilities.canWrite).toBe(false);

    await client.close();
  });
});

// ---------------------------------------------------------------------------
// P1 #10 (Web side) — NEVER use TroveLibrary.openExample as production OPFS
// ---------------------------------------------------------------------------

describe("P1 #10 (Web side): Production OPFS binding detection without openExample fallback", () => {
  it("refuses to call openExample when openOpfs is absent and marks OPFS disabled with explicit capability reason", async () => {
    let openExampleCalls = 0;
    const fakeApi = {
      LibraryRangeIoError: class extends Error {},
      TroveLibrary: {
        // Deliberately expose ONLY openExample (must NEVER be called!)
        openExample: async () => {
          openExampleCalls += 1;
          return { beginClose: () => {}, close: async () => {} };
        },
        openPeer: async () => ({ beginClose: () => {}, close: async () => {} }),
        openLoopback: async () => ({ beginClose: () => {}, close: async () => {} }),
      },
    } as unknown as GeneratedWasmApiLike;

    const wasmBackend = createWasmWorkerBackend(
      {
        init: async () => ({ api: fakeApi }),
        close: async () => {},
        releaseReference: () => {},
        isCancelledError: () => false,
      },
      { detectOpfs: async () => true },
    );

    const { transport } = createInMemoryWorkerTransport(wasmBackend);
    const client = new TroveUiWorkerClient(transport);

    await expect(
      client.connectOpfsLocal({ workspaceId: "ws-prod", storageKey: "prod-opfs-key", create: true }),
    ).rejects.toMatchObject({
      code: "unsupported",
      message: WEB_CAPABILITY_REASONS.OPFS_BINDING_UNAVAILABLE,
    });

    expect(openExampleCalls).toBe(0);
    expect(client.statusStore.getSnapshot().meta.opfsSupported).toBe(false);
    expect(client.statusStore.getSnapshot().capabilities.opfsOpen).toEqual({
      allowed: false,
      reason: WEB_CAPABILITY_REASONS.OPFS_BINDING_UNAVAILABLE,
    });

    const render = mountReact(<WebWorkspaceView client={client} />);
    try {
      const opfsBtn = render.container.querySelector('[data-testid="web-connect-opfs-button"]');
      expect(opfsBtn?.disabled).toBe(true);
      expect(opfsBtn?.getAttribute("data-disabled-reason")).toBe(
        WEB_CAPABILITY_REASONS.OPFS_BINDING_UNAVAILABLE,
      );
    } finally {
      render.cleanup();
      await client.close();
    }
  });

  it("invokes production TroveLibrary.openOpfs(storageKey, workspaceId, create) when exported", async () => {
    let openExampleCalls = 0;
    const openOpfsCalls: Array<{ storageKey: string; workspaceId: string; create: boolean }> = [];
    const fakeLib: WorkerLibraryHandle = { beginClose: () => {}, close: async () => {} };
    const fakeApp = (await createControllableBackend().backend.openLibrary({
      mode: "opfs_local",
      workspaceId: "ws-prod",
      storageKey: "k",
    })).app;

    const fakeApi = {
      LibraryRangeIoError: class extends Error {},
      TroveLibrary: {
        openExample: async () => {
          openExampleCalls += 1;
          return fakeLib;
        },
        openOpfs: async (storageKey: string, workspaceId: string, create: boolean) => {
          openOpfsCalls.push({ storageKey, workspaceId, create });
          return fakeLib;
        },
        openPeer: async () => fakeLib,
        openLoopback: async () => fakeLib,
      },
      TroveUiApp: {
        fromLibrary: () => fakeApp,
      },
    } as unknown as GeneratedWasmApiLike;

    const wasmBackend = createWasmWorkerBackend(
      {
        init: async () => ({ api: fakeApi }),
        close: async () => {},
        releaseReference: () => {},
        isCancelledError: () => false,
      },
      { detectOpfs: async () => true },
    );

    const { transport } = createInMemoryWorkerTransport(wasmBackend);
    const client = new TroveUiWorkerClient(transport);

    const conn = await client.connectOpfsLocal({
      workspaceId: "ws-prod",
      storageKey: "prod-key",
      create: true,
    });
    expect(conn.phase).toBe("connected");
    expect(openExampleCalls).toBe(0);
    expect(openOpfsCalls).toEqual([
      { storageKey: "prod-key", workspaceId: "ws-prod", create: true },
    ]);

    await client.close();
  });
});

// ---------------------------------------------------------------------------
// P1 #12 — Initial Web view requests first page & Refresh sends apply_refresh
// ---------------------------------------------------------------------------

describe("P1 #12: Initial page request and Rust apply_refresh wire intent", () => {
  it("dispatches request_page(initial) on connect and translates refresh intents to apply_refresh", async () => {
    const harness = createControllableBackend();
    const { transport } = createInMemoryWorkerTransport(harness.backend);
    const client = new TroveUiWorkerClient(transport);

    await client.connectOpfsLocal({ workspaceId: "ws-p1-12", storageKey: "opfs-12" });

    // Initial view started idle/empty in backend and MUST have received request_page(initial)!
    expect(harness.receivedViewIntents[0]).toEqual({
      kind: "request_page",
      direction: { direction: "initial" },
    });
    expect(client.viewStore.getSnapshot().phase).toEqual({ phase: "ready" });
    expect(client.viewStore.getSnapshot().rows).toHaveLength(2);

    // Direct refresh intent uses exact Rust `apply_refresh` (no legacy `"refresh"` shim)!
    await client.dispatchView({ kind: "apply_refresh" });
    expect(harness.receivedViewIntents.at(-1)).toEqual({ kind: "apply_refresh" });
    expect(harness.receivedViewIntents.some((i) => (i as { kind: string }).kind === "refresh")).toBe(false);

    // UI Refresh button inside ViewBrowserPanel refresh notice MUST also send `apply_refresh`!
    harness.latestViewSession!.pushSnapshot({
      ...harness.latestViewSession!.getState(),
      refresh_notice: { notice: "cursor_invalidated" },
    });
    await flushMicrotasks();

    const render = mountReact(<WebWorkspaceView client={client} />);
    try {
      const refreshBtn = render.container.querySelector('[data-testid="refresh-notice"] button');
      expect(refreshBtn).not.toBeNull();
      const beforeCount = harness.receivedViewIntents.length;
      await act(async () => {
        fireEvent(refreshBtn!, "click");
        await flushMicrotasks();
      });
      expect(harness.receivedViewIntents.length).toBeGreaterThan(beforeCount);
      expect(harness.receivedViewIntents.at(-1)).toEqual({ kind: "apply_refresh" });
      expect(harness.receivedViewIntents.some((i) => (i as { kind: string }).kind === "refresh")).toBe(false);
    } finally {
      render.cleanup();
      await client.close();
    }
  });
});

// ---------------------------------------------------------------------------
// P1 #13 — Strictly drop stale out-of-order Rust envelopes & cross-session replies
// ---------------------------------------------------------------------------

describe("P1 #13: Strict (handleId, generation, revision) ordering without promoting stale envelopes", () => {
  it("drops an out-of-order stale dispatch reply after a newer stream snapshot AND after a session switch", async () => {
    const harness = createControllableBackend();
    const { transport } = createInMemoryWorkerTransport(harness.backend);
    const client = new TroveUiWorkerClient(transport);

    await client.connectOpfsLocal({ workspaceId: "ws-p1-13", storageKey: "opfs-13" });
    const view1 = harness.latestViewSession!;
    const baseState = view1.getState();

    // Part A: Same handle — slow dispatch returns rev 3 AFTER stream already pushed rev 5!
    const slowReply = createDeferred<WorkerSnapshotEnvelope>();
    view1.setDispatchOverride((intent, defaultApply) => {
      if (intent.kind === "set_layout" && intent.layout === "column") {
        return slowReply.promise;
      }
      return defaultApply();
    });

    const staleDispatchPromise = client.dispatchView({ kind: "set_layout", layout: "column" });
    await flushMicrotasks();

    // Newer stream snapshot arrives at rev 5 (layout: gallery)!
    view1.pushSnapshot({ ...baseState, layout: "gallery" }, 5, 1);
    await flushMicrotasks();
    expect(client.viewStore.getSnapshot().layout).toBe("gallery");

    // Now the slow dispatch resolves with STALE rev 3 (layout: column)!
    slowReply.resolve({
      revision: 3n,
      generation: 1n,
      json: JSON.stringify({ ...baseState, layout: "column" }),
    });
    const resolvedSnap = await staleDispatchPromise;

    // Stale rev 3 MUST be strictly dropped and NEVER promoted to rev 6!
    expect(resolvedSnap.layout).toBe("gallery");
    expect(client.viewStore.getSnapshot().layout).toBe("gallery");

    // Part B: Session switch — slow dispatch on view #1 resolves after Rust selects a new view!
    const switchReply = createDeferred<WorkerSnapshotEnvelope>();
    view1.setDispatchOverride((intent, defaultApply) => {
      if (intent.kind === "set_layout" && intent.layout === "list") {
        return switchReply.promise;
      }
      return defaultApply();
    });

    const oldViewDispatch = client.dispatchView({ kind: "set_layout", layout: "list" });
    await flushMicrotasks();

    await client.openView("rated");
    expect(client.viewStore.getSnapshot().view_id).toBe("rated");

    // Resolve old view #1 with huge rev 99 — MUST be dropped & rejected cleanly!
    switchReply.resolve({
      revision: 99n,
      generation: 1n,
      json: JSON.stringify({ ...baseState, view_id: "recent_imports", layout: "column" }),
    });
    await expect(oldViewDispatch).rejects.toMatchObject({ code: "cancelled" });
    expect(client.viewStore.getSnapshot().view_id).toBe("rated");
    expect(client.viewStore.getSnapshot().layout).toBe("list");

    await client.close();
  });
});

// ---------------------------------------------------------------------------
// P1 #14 — Authoritative action_key allowlist blocks disguised writes on read-only remote
// ---------------------------------------------------------------------------

describe("P1 #14: Authoritative action_key write gate ignores caller-supplied category", () => {
  it("rejects work.rate and other write actions disguised with category: read_nav on read-only HTTPS remote", async () => {
    const harness = createControllableBackend();
    const { transport } = createInMemoryWorkerTransport(harness.backend);
    const client = new TroveUiWorkerClient(transport);

    await client.connectHttpsRemote({
      workspaceId: "ws-ro",
      url: "https://nas.example.test",
      token: "ro-tok",
      writable: false,
      managementAuthorized: false,
    });

    const disguisedWriteKeys = [
      "work.rate",
      "work.clear_rating",
      "work.undo_rating",
      "view.save",
      "view.delete",
      "work.unknownMutation",
    ];

    for (const actionKey of disguisedWriteKeys) {
      await expect(
        client.dispatchAction({
          kind: "dispatch",
          command_id: `cmd-disguised-${actionKey}`,
          category: "read_nav",
          action_key: actionKey,
          frozen: {
            target_entity_id: "work-1",
            expected_version: [{ peer_id: U64_MAX_STR, counter: 41 }],
            params: { stars: 5 },
          },
          idempotent_reconcilable: true,
        }),
      ).rejects.toMatchObject({ code: "permission_denied" });
    }

    // ZERO disguised write commands may EVER reach the backend!
    expect(harness.receivedActions).toHaveLength(0);

    // Even on a writable connection, category vs action_key mismatch MUST be rejected!
    await client.connectHttpsRemote({
      workspaceId: "ws-rw",
      url: "https://nas.example.test",
      token: "rw-tok",
      writable: true,
      managementAuthorized: false,
    });
    await expect(
      client.dispatchAction({
        kind: "dispatch",
        command_id: "cmd-mismatch",
        category: "read_nav",
        action_key: "work.rate",
        frozen: {
          target_entity_id: "work-1",
          expected_version: [{ peer_id: U64_MAX_STR, counter: 41 }],
          params: { stars: 5 },
        },
        idempotent_reconcilable: true,
      }),
    ).rejects.toMatchObject({ code: "invalid_argument" });
    expect(harness.receivedActions).toHaveLength(0);

    await client.close();
  });
});

// ---------------------------------------------------------------------------
// P1 #15 — Durable workspace-scoped WebCommandJournal across disconnect & restart
// ---------------------------------------------------------------------------

describe("P1 #15: Durable WebCommandJournal survives disconnect/restart and reconciles before new writes", () => {
  it("restores unsettled rating command after disconnect & Worker restart, blocks same-entity writes until reconciled, then allows new writes", async () => {
    const sharedJournal = new WebCommandJournal(createMemoryCommandJournalStorage());

    // Worker 1: rating command stays unsettled (pending) when connection drops & worker restarts.
    const harness1 = createControllableBackend({ actionMode: "stay_pending" });
    const worker1 = createInMemoryWorkerTransport(harness1.backend, { commandJournal: sharedJournal });
    const client1 = new TroveUiWorkerClient(worker1.transport);

    await client1.connectHttpsRemote({
      workspaceId: "ws-durable",
      url: "https://nas.example.test",
      token: "tok-1",
      writable: true,
    });

    await client1.rateWork("work-1", 4, [{ peer_id: U64_MAX_STR, counter: 41 }], {
      commandId: "cmd-orig-rating-1",
      previousRating100: 60,
    });
    expect(client1.actionCenterStore.getSnapshot().commands["cmd-orig-rating-1"]?.status).toEqual({
      status: "pending",
    });

    // Simulate disconnect + Worker 1 shutdown/restart while cmd-orig-rating-1 is unsettled!
    await client1.disconnect("offline", "Network lost");
    await client1.close();

    // Verify command persisted durably in workspace journal!
    const persisted = await sharedJournal.loadWorkspace("ws-durable");
    expect(persisted).toHaveLength(1);
    expect(persisted[0]?.command_id).toBe("cmd-orig-rating-1");
    expect(persisted[0]?.target_entity_id).toBe("work-1");
    expect(persisted[0]?.frozen.expected_version).toEqual([{ peer_id: U64_MAX_STR, counter: 41 }]);

    // Worker 2: restarts against the SAME durable journal, holding reconciliation unresolved first!
    const harness2 = createControllableBackend({ actionMode: "stay_unknown_reconcile" });
    const worker2 = createInMemoryWorkerTransport(harness2.backend, { commandJournal: sharedJournal });
    const client2 = new TroveUiWorkerClient(worker2.transport);

    await client2.connectHttpsRemote({
      workspaceId: "ws-durable",
      url: "https://nas.example.test",
      token: "tok-2",
      writable: true,
    });

    // Original command_id MUST have been restored & reconciled first!
    expect(harness2.receivedActions[0]?.kind).toBe("rate_work");
    if (harness2.receivedActions[0]?.kind === "rate_work") {
      expect(harness2.receivedActions[0].command_id).toBe("cmd-orig-rating-1");
      expect(harness2.receivedActions[0].expected_version).toEqual([
        { peer_id: U64_MAX_STR, counter: 41 },
      ]);
    }
    expect(client2.actionCenterStore.getSnapshot().commands["cmd-orig-rating-1"]?.status.status).toBe(
      "unknown_awaiting_reconcile",
    );
    expect(client2.connectionStore.getSnapshot().reconciling_commands).toContain(
      "cmd-orig-rating-1",
    );

    // Subsequent write to the SAME entity work-1 MUST be blocked while cmd-orig-rating-1 is unresolved!
    const countBeforeBlocked = harness2.receivedActions.length;
    await expect(
      client2.rateWork("work-1", 5, [{ peer_id: U64_MAX_STR, counter: 42 }], {
        commandId: "cmd-new-write-2",
      }),
    ).rejects.toMatchObject({ code: "conflict" });
    expect(harness2.receivedActions.length).toBe(countBeforeBlocked);

    // Now backend settles original command_id via stream -> journal & reconciling_commands clear!
    const actSnap = harness2.latestActionSession!.getState();
    const origRec = actSnap.commands["cmd-orig-rating-1"]!;
    harness2.latestActionSession!.pushSnapshot({
      ...actSnap,
      unresolved_count: 0,
      active_by_entity: {},
      commands: {
        ...actSnap.commands,
        "cmd-orig-rating-1": {
          ...origRec,
          status: {
            status: "succeeded",
            receipt: {
              command_id: "cmd-orig-rating-1",
              confirmed_version: [{ peer_id: U64_MAX_STR, counter: 42 }],
              new_rating100: 80,
              rating_cleared: false,
            },
          },
        },
      },
    });
    await flushMicrotasks();

    expect(client2.connectionStore.getSnapshot().reconciling_commands).toEqual([]);
    expect(await sharedJournal.loadWorkspace("ws-durable")).toHaveLength(0);

    // Now subsequent write to work-1 is allowed and reaches backend AFTER original command settled!
    await client2.rateWork("work-1", 5, [{ peer_id: U64_MAX_STR, counter: 42 }], {
      commandId: "cmd-new-write-2",
    });
    expect(
      harness2.receivedActions.some(
        (a) => a.kind === "rate_work" && a.command_id === "cmd-new-write-2",
      ),
    ).toBe(true);

    await client2.close();
  });
});

// ---------------------------------------------------------------------------
// P1 #16 — NEVER fabricate RemoteConfirmed without an authoritative commit record
// ---------------------------------------------------------------------------

describe("P1 #16: No fabricated RemoteConfirmed without authoritative sync_commits watermark", () => {
  it("shows NO RemoteConfirmed badge on newly connected writable HTTPS session until a real commit record with watermark arrives", async () => {
    const harness = createControllableBackend();
    const { transport } = createInMemoryWorkerTransport(harness.backend);
    const client = new TroveUiWorkerClient(transport);

    await client.connectHttpsRemote({
      workspaceId: "ws-remote-sync",
      url: "https://nas.example.test",
      token: "rw-tok",
      writable: true,
    });

    const render = mountReact(<WebWorkspaceView client={client} />);
    try {
      // Freshly connected writable HTTPS session with empty sync_commits MUST NOT show RemoteConfirmed!
      expect(client.statusStore.getSnapshot().capabilities.syncWriteStatus).toBeNull();
      expect(render.container.querySelector('[data-status="RemoteConfirmed"]')).toBeNull();
      expect(render.container.querySelector('[data-status="PendingSync"]')).toBeNull();
      expect(render.container.querySelector('[data-status="LocalSaved"]')).toBeNull();

      // Malformed remote_confirmed commit with empty watermark MUST NOT show RemoteConfirmed!
      await act(async () => {
        harness.latestConnectionSession!.pushSnapshot({
          ...harness.latestConnectionSession!.getState(),
          sync_commits: {
            "c-empty-wm": {
              commit_id: "c-empty-wm",
              state: {
                state: "remote_confirmed",
                local_version: [{ peer_id: U64_MAX_STR, counter: 42 }],
                confirmed_watermark: "   ",
              },
              updated_at_ms: 1000,
            },
          },
        });
        await flushMicrotasks();
      });
      expect(client.statusStore.getSnapshot().capabilities.syncWriteStatus).toBeNull();
      expect(render.container.querySelector('[data-status="RemoteConfirmed"]')).toBeNull();

      // Authoritative remote_confirmed commit with explicit non-empty watermark -> NOW shows RemoteConfirmed!
      await act(async () => {
        harness.latestConnectionSession!.pushSnapshot({
          ...harness.latestConnectionSession!.getState(),
          remote_confirmed_watermark: "wm-99",
          sync_commits: {
            "c-real": {
              commit_id: "c-real",
              state: {
                state: "remote_confirmed",
                local_version: [{ peer_id: U64_MAX_STR, counter: 43 }],
                confirmed_watermark: "wm-99",
              },
              updated_at_ms: 2000,
            },
          },
        });
        await flushMicrotasks();
      });
      expect(client.statusStore.getSnapshot().capabilities.syncWriteStatus).toBe("RemoteConfirmed");
      expect(render.container.querySelector('[data-status="RemoteConfirmed"]')).not.toBeNull();
    } finally {
      render.cleanup();
      await client.close();
    }
  });
});

// ---------------------------------------------------------------------------
// P1 #17 & P1 #18 — Lossless u64 media open, retained handle, explicit errors & persistent media stage DOM
// ---------------------------------------------------------------------------

describe("P1 #17 & P1 #18: Workspace media playback precision/errors and persistent mounted Media Stage", () => {
  it("preserves lossless BigInt expectedSize, retains media handle until closed, surfaces openMediaTarget errors, and disables playback when bridge is unavailable", async () => {
    // Part A: Lossless BigInt expectedSize + retained handle + explicit error surfacing
    let failOpen = false;
    const harness = createControllableBackend({
      playbackBridgeAvailable: true,
      onOpenMediaTarget: async (target) => {
        if (failOpen) {
          throw new Error("Media verification failed: hash mismatch");
        }
        return {
          target,
          close: async () => {
            harness.retainedMediaClosed.push(1);
          },
        };
      },
    });
    const { transport } = createInMemoryWorkerTransport(harness.backend);
    const client = new TroveUiWorkerClient(transport);

    await client.connectHttpsRemote({
      workspaceId: "ws-media",
      url: "https://nas.example.test",
      token: "tok",
    });

    // Pass > Number.MAX_SAFE_INTEGER u64 decimal string!
    const result = await client.openMediaTarget({
      itemId: "file-huge",
      entryId: "bind-huge",
      displayName: "4K Master.mp4",
      expectedHash: "b".repeat(64),
      expectedSize: U64_OVER_SAFE_INT_STR,
      mediaType: "video/mp4",
    });

    expect(result.expectedSize).toBe(U64_OVER_SAFE_INT_STR);
    expect(harness.receivedMediaTargets).toHaveLength(1);
    expect(harness.receivedMediaTargets[0]?.expectedSize).toBe(BigInt(U64_OVER_SAFE_INT_STR));
    // Handle MUST be retained cleanly (NOT opened and immediately closed)!
    expect(harness.retainedMediaClosed).toHaveLength(0);

    // Rejecting openMediaTarget MUST surface explicitly (never swallowed)!
    failOpen = true;
    await expect(
      client.openMediaTarget({
        itemId: "file-bad",
        entryId: "bind-bad",
        displayName: "Bad.mp4",
        expectedHash: "c".repeat(64),
        expectedSize: U64_MAX_STR,
        mediaType: "video/mp4",
      }),
    ).rejects.toThrow("Media verification failed: hash mismatch");

    // Surface error inside WebWorkspaceView when onOpenMediaRow fails!
    const render = mountReact(
      <WebWorkspaceView
        client={client}
        onOpenMediaRow={async (row) => {
          await client.openMediaTarget({
            itemId: row.media_ref!.file_id,
            entryId: row.row_id,
            displayName: row.title,
            expectedHash: row.media_ref!.expected_hash,
            expectedSize: String(row.media_ref!.expected_size),
            mediaType: row.media_ref!.media_type,
          });
        }}
      />,
    );
    try {
      const playBtn = render.container.querySelector('[data-testid="web-cap-playback"]');
      expect(playBtn?.disabled).toBe(false);
      await act(async () => {
        fireEvent(playBtn!, "click");
        await flushMicrotasks();
      });
      expect(render.container.querySelector('[data-testid="web-workspace-error"]')?.textContent).toContain(
        "Media verification failed: hash mismatch",
      );
    } finally {
      render.cleanup();
    }

    // Closing client drains the retained media handle cleanly!
    await client.close();
    expect(harness.retainedMediaClosed).toEqual([1]);

    // Part B: Missing live worker-to-main-thread playback bridge disables workspace playback explicitly!
    const noBridgeHarness = createControllableBackend({ playbackBridgeAvailable: false });
    const noBridgeWorker = createInMemoryWorkerTransport(noBridgeHarness.backend);
    const noBridgeClient = new TroveUiWorkerClient(noBridgeWorker.transport);

    await noBridgeClient.connectOpfsLocal({ workspaceId: "ws-nobridge", storageKey: "k" });
    expect(noBridgeClient.statusStore.getSnapshot().capabilities.playback).toEqual({
      allowed: false,
      reason: WEB_CAPABILITY_REASONS.PLAYBACK_BRIDGE_UNAVAILABLE,
    });
    await expect(
      noBridgeClient.openMediaTarget({
        itemId: "f1",
        entryId: "b1",
        displayName: "x.mp4",
        expectedHash: "a".repeat(64),
        expectedSize: "1024",
        mediaType: "video/mp4",
      }),
    ).rejects.toThrow(WEB_CAPABILITY_REASONS.PLAYBACK_BRIDGE_UNAVAILABLE);

    await noBridgeClient.close();
  });

  it("keeps the exact same Media Stage DOM element mounted without unmounting across Media Stage -> Workspace -> Media Stage switches (P1 #18)", async () => {
    let mediaMountCount = 0;
    let mediaUnmountCount = 0;

    function TrackedMediaStage() {
      useEffect(() => {
        mediaMountCount += 1;
        return () => {
          mediaUnmountCount += 1;
        };
      }, []);
      return (
        <div data-testid="mounted-media-surface">
          <video data-testid="active-video-element" />
        </div>
      );
    }

    function Harness() {
      const [mode, setMode] = useState<WebAppSurface>("media");
      return (
        <WebSurfaceShell
          surfaceMode={mode}
          onSwitchSurface={setMode}
          mediaStage={<TrackedMediaStage />}
          workspace={<div data-testid="fake-workspace-content">Workspace</div>}
        />
      );
    }

    const render = mountReact(<Harness />);
    try {
      const mediaContainer = render.container.querySelector('[data-testid="web-media-stage-container"]');
      const videoBefore = render.container.querySelector('[data-testid="active-video-element"]');
      expect(mediaContainer).not.toBeNull();
      expect(videoBefore).not.toBeNull();
      expect(mediaContainer?.hasAttribute("hidden")).toBe(false);
      expect(mediaContainer?.getAttribute("aria-hidden")).toBe("false");
      expect(mediaMountCount).toBe(1);
      expect(mediaUnmountCount).toBe(0);

      // Switch Media Stage -> Workspace
      const workspaceTab = render.container.querySelector('[data-testid="surface-tab-workspace"]');
      await act(async () => {
        fireEvent(workspaceTab!, "click");
      });

      // Media stage container MUST stay mounted in DOM (hidden), NEVER unmounted!
      expect(mediaContainer?.hasAttribute("hidden")).toBe(true);
      expect(mediaContainer?.getAttribute("aria-hidden")).toBe("true");
      expect(render.container.querySelector('[data-testid="active-video-element"]')).toBe(videoBefore);
      expect(mediaUnmountCount).toBe(0);

      // Switch Workspace -> Media Stage
      const mediaTab = render.container.querySelector('[data-testid="surface-tab-media"]');
      await act(async () => {
        fireEvent(mediaTab!, "click");
      });

      expect(mediaContainer?.hasAttribute("hidden")).toBe(false);
      expect(mediaContainer?.getAttribute("aria-hidden")).toBe("false");
      expect(render.container.querySelector('[data-testid="active-video-element"]')).toBe(videoBefore);
      expect(mediaMountCount).toBe(1);
      expect(mediaUnmountCount).toBe(0);
    } finally {
      render.cleanup();
    }

    // Verify apps/web/src/main.tsx wires WebSurfaceShell and never swallows openMediaTarget errors!
    const mainSource = readFileSync(resolve(TEST_DIR, "../src/main.tsx"), "utf8");
    expect(mainSource).toContain("WebSurfaceShell");
    expect(mainSource).toContain("normalizeLosslessU64");
    expect(mainSource).not.toContain(".catch(() => {})");
  });
});

// ---------------------------------------------------------------------------
// P1 #19 — Unavailable Web activity renders explicit unavailable state with Refresh disabled
// ---------------------------------------------------------------------------

describe("P1 #19: Unavailable management activity never shows 'No jobs yet' with enabled Refresh", () => {
  it("marks activityAvailable=false, renders explicit unavailable notice with disabled Refresh, and rejects activity refresh RPCs", async () => {
    const harness = createControllableBackend({
      includeActivity: false,
      remoteManagementCap: false,
    });
    const { transport } = createInMemoryWorkerTransport(harness.backend);
    const client = new TroveUiWorkerClient(transport);

    await client.connectHttpsRemote({
      workspaceId: "ws-no-mgmt",
      url: "https://nas.example.test",
      token: "tok",
      writable: true,
      managementAuthorized: false,
    });

    expect(client.connectionStore.getSnapshot().capabilities.remote_management).toBe(false);
    expect(client.statusStore.getSnapshot().capabilities.activityAvailable).toBe(false);
    expect(client.statusStore.getSnapshot().capabilities.activity).toEqual({
      allowed: false,
      reason: WEB_CAPABILITY_REASONS.ACTIVITY_UNAVAILABLE,
    });

    // Direct capability matrix check too:
    const capDirect = resolveWebCapabilities({
      mode: "https_remote",
      connection: client.connectionStore.getSnapshot(),
      remoteWritable: true,
      remoteManagementAuthorized: false,
    });
    expect(capDirect.activityAvailable).toBe(false);

    // Direct activity refresh RPC MUST fail cleanly with unsupported!
    await expect(
      client.dispatchActivity({
        kind: "load_jobs",
        status_filter: null,
        provider_filter: null,
        reset: true,
      }),
    ).rejects.toMatchObject({
      code: "unsupported",
      message: WEB_CAPABILITY_REASONS.ACTIVITY_UNAVAILABLE,
    });

    const render = mountReact(<WebWorkspaceView client={client} />);
    try {
      const jobsNav = render.container.querySelector('[data-testid="sidebar-fixed-jobs"]');
      expect(jobsNav).not.toBeNull();
      await act(async () => {
        fireEvent(jobsNav!, "click");
        await flushMicrotasks();
      });

      const unavailableSection = render.container.querySelector('[data-testid="jobs-activity-unavailable"]');
      expect(unavailableSection).not.toBeNull();
      expect(unavailableSection?.getAttribute("data-activity-available")).toBe("false");
      expect(
        render.container.querySelector('[data-testid="activity-unavailable-notice"]')?.textContent,
      ).toBe(WEB_CAPABILITY_REASONS.ACTIVITY_UNAVAILABLE);

      const refreshBtn = render.container.querySelector('[data-testid="activity-refresh-button"]');
      expect(refreshBtn).not.toBeNull();
      expect(refreshBtn?.disabled).toBe(true);

      // MUST NEVER show "No jobs yet" when activity is unavailable!
      expect(render.container.textContent).not.toContain("No jobs yet");
    } finally {
      render.cleanup();
      await client.close();
    }
  });
});

// ---------------------------------------------------------------------------
// P1 #20 — Fatal Worker failure rejects pending RPCs, wipes snapshots, and settles close()
// ---------------------------------------------------------------------------

describe("P1 #20: Fatal Worker failure terminates client cleanly without hanging RPCs or close()", () => {
  it("immediately rejects in-flight RPCs, clears busy, wipes sensitive snapshots, and settles close() with failed drain report", async () => {
    const harness = createControllableBackend({ includeActivity: true });
    const { transport, failWorker } = createInMemoryWorkerTransport(harness.backend);
    const client = new TroveUiWorkerClient(transport);

    await client.connectHttpsRemote({
      workspaceId: "ws-fatal",
      url: "https://nas.example.test",
      token: "tok-1",
      writable: true,
      managementAuthorized: true,
    });
    await client.openViewEditor("recent_imports");
    await client.rateWork("work-1", 5, [{ peer_id: U64_MAX_STR, counter: 41 }]);

    // Confirm sensitive data is populated before worker failure.
    expect(client.viewStore.getSnapshot().rows).toHaveLength(2);
    expect(client.inspectorStore.getSnapshot().detail).not.toBeNull();
    expect(client.viewEditorStore.getSnapshot()).not.toBeNull();
    expect(client.activityStore.getSnapshot().jobs).toHaveLength(1);

    // Hang an in-flight RPC forever on the worker!
    const neverResolves = createDeferred<WorkerSnapshotEnvelope>();
    harness.latestViewSession!.setDispatchOverride(() => neverResolves.promise);

    const pendingRpc = client.dispatchView({ kind: "set_layout", layout: "gallery" });
    expect(client.statusStore.getSnapshot().busy).toBe(true);

    // Trigger fatal Worker crash!
    failWorker(new Error("WASM trap: unreachable instruction"));

    // Pending RPC MUST reject immediately with typed WorkerRpcError!
    await expect(pendingRpc).rejects.toMatchObject({
      name: "WorkerRpcError",
      code: "unavailable",
    });

    // Status MUST be terminal failed, NOT busy, capabilities all disabled!
    const status = client.statusStore.getSnapshot();
    expect(status.busy).toBe(false);
    expect(status.failed).toBe(true);
    expect(status.closed).toBe(true);
    expect(status.lastError?.message).toContain("WASM trap: unreachable instruction");
    expect(status.capabilities.canWrite).toBe(false);
    expect(status.capabilities.search.allowed).toBe(false);
    expect(status.capabilities.playback.allowed).toBe(false);

    // ALL sensitive snapshots MUST be wiped!
    expect(client.connectionStore.getSnapshot().closed).toBe(true);
    expect(client.viewStore.getSnapshot().rows).toHaveLength(0);
    expect(client.inspectorStore.getSnapshot().detail).toBeNull();
    expect(client.viewEditorStore.getSnapshot()).toBeNull();
    expect(Object.keys(client.actionCenterStore.getSnapshot().commands)).toHaveLength(0);
    expect(client.actionCenterStore.getSnapshot().latest_undo).toBeNull();
    expect(client.activityStore.getSnapshot().jobs).toHaveLength(0);

    // close() MUST settle immediately with an explicit failed WorkerCloseReport (never hang!)
    const closeReport = await client.close();
    expect(closeReport.clean).toBe(false);
    expect(closeReport.wasmClosed).toBe(false);
    expect(closeReport.drainedSessions).toEqual([]);
    expect(closeReport.errors.some((e) => e.includes("WASM trap: unreachable instruction"))).toBe(
      true,
    );

    // Subsequent RPCs MUST fail immediately without turning busy back on!
    await expect(client.listViews()).rejects.toMatchObject({ code: "unavailable" });
    expect(client.statusStore.getSnapshot().busy).toBe(false);
  });
});

describe("Row subscriptions, dispatch receipts and Worker message boundaries", () => {
  const authorized = {
    workspaceId: "same-workspace", url: "https://nas.example.test", token: "test-only",
    managementAuthorized: true, writable: true,
  };
  const decision = (id: string) => JSON.stringify({
    admission: "applied", facts: [{ kind: "result", id }], view_revision: 2, pending_revision: 0,
  });

  it("sends copies instead of full rows, correlates reversed receipts, and reloads a lost Window base", async () => {
    const harness = createControllableBackend();
    const { transport } = createInMemoryWorkerTransport(harness.backend);
    const sent: WorkerOutboundMessage[] = [];
    const requests: WorkerRequest[] = [];
    let damageNextBase = false;
    const client = new TroveUiWorkerClient({
      ...transport,
      postMessage: (request) => {
        requests.push(request);
        transport.postMessage(structuredClone(request));
      },
      onMessage: (listener) => transport.onMessage((message) => {
        sent.push(message);
        if (damageNextBase && message.type === "snapshot" && message.domain === "view" && message.edits) {
          damageNextBase = false;
          listener({ ...message, edits: { ...message.edits, base: 0n } });
        } else {
          listener(structuredClone(message));
        }
      }),
    });
    await client.connectOpfsLocal({ workspaceId: "orders", storageKey: "orders" });
    const session = harness.latestViewSession!;
    const before = session.getState();
    const [a, b] = before.rows;
    const moved = { ...before, layout: "gallery" as const, rows: [b!, a!] };
    const header = { ...moved, rows: [] };
    const reverse = [{
      column: null, beforeCount: 2, afterCount: 2,
      runs: [{ start: 1, count: 1, json: null }, { start: 0, count: 1, json: null }],
    }];
    sent.length = 0;
    const slow = createDeferred<WorkerSnapshotEnvelope>();
    const first = session.handle.snapshot();
    let calls = 0;
    const receipts: (string | null)[] = [];
    session.setDispatchOverride(async () => {
      if (++calls === 1) return slow.promise;
      return {
        ...first, revision: BigInt(session.getRevision() + 1), json: JSON.stringify(moved),

      };
    });
    const command = { kind: "set_layout", layout: "gallery" } as const;
    const earlier = client.dispatchView(command, (json) => { receipts[0] = json; });
    const later = client.dispatchView(command, (json) => { receipts[1] = json; });
    await flushMicrotasks();
    expect(calls).toBe(2);
    expect(receipts).toEqual([]);
    expect(client.viewStore.getSnapshot().rows).toEqual([a, b]);
    session.pushDelta(moved, header, reverse);
    expect((await later).rows).toEqual([b, a]);
    expect(receipts[1]).toBeNull();
    expect(receipts[0]).toBe(undefined);
    slow.resolve(first);
    expect((await earlier).rows).toEqual([b, a]);
    expect(receipts).toEqual([null, null]); // Coordinator dispatch returns a snapshot only.
    const pushes = sent.filter((m) => m.type === "snapshot" && m.domain === "view");
    expect(pushes).toHaveLength(1);
    expect(pushes[0]).toMatchObject({ snapshot: { rows: [] }, edits: { lists: [{
      column: null, runs: [{ start: 1, values: null }, { start: 0, values: null }],
    }] } });
    const responses = sent.filter((m) => m.type === "response");
    expect(responses).toHaveLength(2);
    for (const response of responses) expect(response).toMatchObject({ ok: true, result: null });

    damageNextBase = true;
    session.setDispatchOverride(async () => session.pushDelta(before, { ...before, rows: [] }, reverse));
    const recovered = await client.dispatchView({ kind: "set_layout", layout: "list" });
    expect(recovered.rows).toEqual([a, b]);
    expect(recovered.layout).toBe("list");
    expect(requests.filter((r) => r.method === "reset_rows")).toHaveLength(1);
    await client.close();
  });

  it("uses projected job inserts and rejects outstanding requests after capability loss and same-workspace reconnect", async () => {
    const harness = createControllableBackend({ includeActivity: true });
    const { transport } = createInMemoryWorkerTransport(harness.backend);
    const sent: WorkerOutboundMessage[] = [];
    transport.onMessage((message) => sent.push(message));
    const client = new TroveUiWorkerClient(transport);
    await client.connectHttpsRemote(authorized);
    const session = harness.latestActivitySession!;
    const initial = session.getState();
    const job = { ...initial.jobs[0]!, expanded: true };
    const intent = { kind: "set_job_expanded", run_command_id: job.run_command_id, expanded: true } as const;
    const receipts: (string | null)[] = [];
    sent.length = 0;
    session.setDispatchOverride(async () => ({
      ...session.pushDelta({ ...initial, jobs: [job] }, { ...initial, jobs: [] }, [{
        column: null, beforeCount: 1, afterCount: 1,
        runs: [{ start: null, count: 1, json: JSON.stringify([job]) }],
      }]),
      decisionJson: decision("expand"),
    }));
    const result = await client.dispatchActivity(intent, (value) => receipts.push(value));
    expect(result.jobs[0]?.expanded).toBe(true);
    expect(result.jobs[0]?.can_pause).toBe(false);
    expect(sent.find((m) => m.type === "snapshot" && m.domain === "activity")).toMatchObject({
      snapshot: { jobs: [] }, edits: { lists: [{ runs: [{ values: [{ expanded: true, can_pause: false }] }] }] },
    });
    await expect(client.dispatchActivity({ kind: "pause_job", run_command_id: job.run_command_id }))
      .rejects.toMatchObject({ code: "failed_precondition" });

    const late = createDeferred<WorkerSnapshotEnvelope>();
    session.setDispatchOverride(() => late.promise);
    const previous = client.dispatchActivity(intent, (value) => receipts.push(value));
    await flushMicrotasks();
    const conn = harness.latestConnectionSession!;
    const state = conn.getState();
    conn.pushSnapshot({ ...state, capabilities: { ...state.capabilities, remote_management: false } });
    await flushMicrotasks();
    expect(client.activityStore.getSnapshot().jobs).toEqual([]);
    expect(client.viewStore.getSnapshot().rows).toEqual([]);
    await client.connectHttpsRemote(authorized);
    late.resolve({ ...session.handle.snapshot(), decisionJson: decision("stale") });
    await expect(previous).rejects.toMatchObject({ code: "cancelled" });
    expect(receipts).toEqual([decision("expand")]);
    expect(client.activityStore.getSnapshot().jobs[0]?.expanded).toBe(false);
    expect(client.connectionStore.getSnapshot().phase).toBe("connected");
    await client.close();
  });

  it("stops waiting for an unpublished revision on disconnect and ignores the prior owner on resubscribe", async () => {
    const harness = createControllableBackend();
    const { transport } = createInMemoryWorkerTransport(harness.backend);
    const client = new TroveUiWorkerClient(transport);
    await client.connectHttpsRemote(authorized);
    const first = harness.latestViewSession!;
    first.setDispatchOverride(async () => ({ ...first.handle.snapshot(), revision: 999n, decisionJson: decision("orphan") }));
    const receipts: (string | null)[] = [];
    const pending = client.dispatchView({ kind: "set_layout", layout: "gallery" }, (value) => receipts.push(value));
    const rejected = pending.then(() => { throw new Error("unexpectedly fulfilled"); }, error => error);
    await flushMicrotasks();
    await client.disconnect();
    expect(await rejected).toMatchObject({ code: "cancelled" });
    await client.connectHttpsRemote(authorized);
    first.pushSnapshot({ ...first.getState(), layout: "gallery" }, 1000);
    await flushMicrotasks();
    expect(receipts).toEqual([]);
    expect(client.viewStore.getSnapshot().layout).toBe("list");
    await client.close();
  });
});

describe("Pending command identity and recovery evidence", () => {
  it("never turns an incomplete frozen display record or another command's replay into a rating write", async () => {
    const journal = new WebCommandJournal(createMemoryCommandJournalStorage());
    const original = {
      command_id: "unresolved", workspace_id: "journal", target_entity_id: "work-1",
      category: "work_write", action_key: "work.rate", created_at_ms: 10,
      status: "unknown_awaiting_reconcile", idempotent_reconcilable: true,
      frozen: { target_entity_id: "work-1", params: { kind: "unrecognized" } },
    } as const;
    await journal.recordPending(original);
    await journal.recordPending({
      ...original, command_id: "mismatched",
      replay_intent: {
        kind: "rate_work", command_id: "foreign", work_id: "work-1", binding_id: null,
        input: { kind: "stars", stars: 1 }, expected_version: null,
        previous_rating100: null, active_filter_may_exclude: false,
      },
    });
    const harness = createControllableBackend();
    const { transport } = createInMemoryWorkerTransport(harness.backend, { commandJournal: journal });
    const client = new TroveUiWorkerClient(transport);
    await client.connectOpfsLocal({ workspaceId: "journal", storageKey: "journal" });
    await client.reconcilePending();
    expect(harness.receivedActions).toEqual([]);
    expect(client.actionCenterStore.getSnapshot().commands.unresolved?.status.status)
      .toBe("unknown_awaiting_reconcile");
    expect(await journal.loadWorkspace("journal")).toHaveLength(2);
    await client.close();
  });

  it("keeps an undo bound to its original command and refuses settlement by a different target", async () => {
    const journal = new WebCommandJournal(createMemoryCommandJournalStorage());
    const harness = createControllableBackend();
    const { transport } = createInMemoryWorkerTransport(harness.backend, { commandJournal: journal });
    const client = new TroveUiWorkerClient(transport);
    await client.connectOpfsLocal({ workspaceId: "undo", storageKey: "undo" });
    await client.undoRating({
      work_id: "work-1", restore_rating100: null, original_command_id: "rate-1", retain_playback: true,
      confirmed_version: [{ peer_id: U64_MAX_STR, counter: 4 }],
    }, "undo-1");
    const pending = await journal.loadWorkspace("undo");
    expect(pending).toMatchObject([{
      action_key: "work.undo_rating", command_id: "undo-1",
      replay_intent: { kind: "dispatch_undo", undo_token: { original_command_id: "rate-1" } },
    }]);
    const previous = pending[0]!;
    const record = {
      ...previous, target_entity_id: "work-2", updated_at_ms: 20,
      status: { status: "failed", error: { code: "not_found", message: "Other command" } },
    } as const;
    const snapshot = client.actionCenterStore.getSnapshot();
    await journal.syncFromActionSnapshot("undo", { ...snapshot, commands: { "undo-1": record } });
    expect(await journal.loadWorkspace("undo")).toEqual(pending);
    await journal.syncFromActionSnapshot("undo", {
      ...snapshot, commands: { "undo-1": { ...record, target_entity_id: "work-1" } },
    });
    expect(await journal.loadWorkspace("undo")).toEqual([]);
    await client.close();
  });

  it("rejects a concurrent reuse of a pending command ID without overwriting its frozen target", async () => {
    const journal = new WebCommandJournal(createMemoryCommandJournalStorage());
    const harness = createControllableBackend({ actionMode: "stay_pending" });
    const { transport } = createInMemoryWorkerTransport(harness.backend, { commandJournal: journal });
    const client = new TroveUiWorkerClient(transport);
    await client.connectOpfsLocal({ workspaceId: "original", storageKey: "original" });
    const pending = client.rateWork("work-1", 5, null, { commandId: "exact" });
    const replaced = client.rateWork("work-2", 1, null, { commandId: "exact" });
    await expect(replaced).rejects.toMatchObject({ code: "conflict" });
    await pending;
    expect(harness.receivedActions).toHaveLength(1);
    expect(await journal.loadWorkspace("original")).toMatchObject([{
      command_id: "exact", target_entity_id: "work-1",
      replay_intent: { kind: "rate_work", work_id: "work-1", input: { kind: "stars", stars: 5 } },
    }]);
    await client.close();
  });
});

describe("Rust admission and durable Web command ownership", () => {
  const config = { workspaceId: "same", storageKey: "local" };
  const save = { kind: "save_as", new_name: "Copy" } as const;

  it("removes only an unadmitted duplicate, then settles A without replaying B on restart", async () => {
    const commandJournal = new WebCommandJournal(createMemoryCommandJournalStorage());
    const harness = createControllableBackend({ actionMode: "stay_pending" });
    const client = new TroveUiWorkerClient(createInMemoryWorkerTransport(harness.backend, { commandJournal }).transport);
    await client.connectOpfsLocal(config);
    const actions = harness.latestActionSession!;
    const version = [{ peer_id: U64_MAX_STR, counter: 41 }];
    await client.rateWork("work-1", 4, version, { commandId: "A" });
    // Coordinator returns only the authoritative command map. An unadmitted
    // command has no record and must not be replayed on restart.
    actions.setDispatchOverride(async () => actions.handle.snapshot());
    for (const id of ["B", "C", "D"]) {
      await client.rateWork("work-1", 4, version, { commandId: id });
      expect((await commandJournal.loadWorkspace("same")).map(x => x.command_id)).toEqual(["A"]);
    }
    const before = actions.getState();
    actions.pushSnapshot({
      ...before, active_by_entity: {}, unresolved_count: 0,
      commands: { A: { ...before.commands.A!, status: {
        status: "succeeded", receipt: { command_id: "A", confirmed_version: version, rating_cleared: false, new_rating100: 80 },
      } } },
    });
    await flushMicrotasks();
    await client.close();
    expect(await commandJournal.loadWorkspace("same")).toEqual([]);
    const next = createControllableBackend();
    const restarted = new TroveUiWorkerClient(createInMemoryWorkerTransport(next.backend, { commandJournal }).transport);
    await restarted.connectOpfsLocal(config);
    expect(next.receivedActions).toEqual([]);
    await restarted.close();
  });

  async function open(owner: SaveAsOwner, storage: FixtureStorage) {
    const harness = createControllableBackend({ owner });
    const worker = createInMemoryWorkerTransport(harness.backend, { ledgerStorage: storage });
    const client = new TroveUiWorkerClient(worker.transport);
    await client.connectOpfsLocal(config);
    await client.openViewEditor("recent_imports");
    return { client, harness, worker };
  }

  it("waits for durable bytes, restores once by library and checkpoints the original command after a crash", async () => {
    const storage = new FixtureStorage();
    const first = new SaveAsOwner("one");
    const { client, worker } = await open(first, storage);
    const entered = createDeferred<void>();
    const commit = createDeferred<void>();
    storage.beforeCommit = () => { entered.resolve(); return commit.promise; };
    const request = client.dispatchEditor(save);
    await entered.promise;
    expect(first.sent).toEqual([]);
    expect(storage.bytes.size).toBe(0);
    commit.resolve();
    await request;
    const original = first.sent[0]!;
    expect(original).toBeTruthy();
    expect(storage.bytes.get("one")).toBe(first.app.exportPendingSaveAsLedgerJson());
    worker.failWorker(new Error("crash after release"));
    const other = new SaveAsOwner("two");
    const unrelated = await open(other, storage);
    expect(other.restores).toBe(0);
    expect(other.sent).toEqual([]);
    await unrelated.client.close();
    const next = new SaveAsOwner("one");
    const restarted = await open(next, storage);
    expect(next.restores).toBe(1);
    expect(next.sent).toEqual([original]);
    next.pending = null;
    const editor = restarted.harness.latestEditorSession!;
    editor.pushSnapshot({ ...editor.getState(), dirty: false });
    await flushMicrotasks();
    expect(storage.bytes.get("one")).toBe(next.app.exportPendingSaveAsLedgerJson());
    await restarted.client.closeViewEditor();
    await restarted.client.openViewEditor("recent_imports");
    expect(next.restores).toBe(1);
    expect(next.sent).toEqual([original]);
    await restarted.client.close();
  });

  it("fails closed on damaged storage, rejected transactions and a replaced editor during commit", async () => {
    const storage = new FixtureStorage();
    storage.bytes.set("corrupt", "{");
    const broken = new SaveAsOwner("corrupt");
    const first = await open(broken, storage);
    await expect(first.client.dispatchEditor(save)).rejects.toMatchObject({ code: "unavailable" });
    expect(broken.pending).toBeNull();
    expect(storage.bytes.get("corrupt")).toBe("{");
    await first.client.close();

    storage.fail = true;
    const full = new SaveAsOwner("full");
    const second = await open(full, storage);
    await expect(second.client.dispatchEditor(save)).rejects.toMatchObject({ code: "unavailable" });
    expect(full.rejected).toEqual([full.pending!]);
    expect(full.sent).toEqual([]);
    expect(storage.bytes.has("full")).toBe(false);
    await second.client.close();

    storage.fail = false;
    const stale = new SaveAsOwner("stale");
    const third = await open(stale, storage);
    const entered = createDeferred<void>();
    const gate = createDeferred<void>();
    storage.beforeCommit = () => { entered.resolve(); return gate.promise; };
    const pending = third.client.dispatchEditor(save);
    const refused = pending.then(() => { throw new Error("unexpectedly fulfilled"); }, error => error);
    await entered.promise;
    const closing = third.client.closeViewEditor();
    await flushMicrotasks();
    gate.resolve();
    expect(await refused).toMatchObject({ code: "unavailable" });
    await closing;
    expect(stale.sent).toEqual([]);
    expect(stale.rejected).toHaveLength(1);
    await third.client.close();
  });

  it("can recover a prepared checkpoint when the dispatch return was lost", async () => {
    const storage = new FixtureStorage();
    const owner = new SaveAsOwner("lost");
    const { client } = await open(owner, storage);
    owner.loseResponse = true;
    await expect(client.dispatchEditor(save)).rejects.toThrow("response lost");
    expect(storage.bytes.get("lost")).toBe(owner.app.exportPendingSaveAsLedgerJson());
    expect(owner.sent).toEqual([owner.pending!]);
    await client.close();
  });
});
