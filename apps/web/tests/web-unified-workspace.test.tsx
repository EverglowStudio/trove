import {
  coordinatorFixture,
  encodeEnvelopeJson,
  makeDecisionJson,
  makeEnvelope,
  portableFixture,
  type WorkSession,
} from "./coordinator-fixture.ts";
import { describe, expect, it } from "bun:test";
import {
  act,
  fireEvent,
  mountReact,
} from "../../../packages/components/tests/dom-harness.ts";
import { MediaStagePanel, WorkspaceShell } from "@trove/panels";
import type {
  ActionCenterSnapshot,
  ActionIntent,
  ActivitySnapshot,
  ConnectionSnapshot,
  InspectorIntent,
  InspectorSnapshot,
  MediaStageIntent,
  MediaStageSnapshot,
  RouteOpsSnapshot,
  SubscriptionOpsSnapshot,
  ViewEditorIntent,
  ViewEditorSnapshot,
  ViewIntent,
  ViewRow,
  ViewSessionSnapshot,
  WorkspaceIntent,
  WorkspaceSnapshot,
} from "@trove/panels";
import { WebWorkspaceView } from "../src/workspace/WebWorkspaceView.tsx";
import { WEB_CAPABILITY_REASONS } from "../src/capabilities.ts";
import {
  createInMemoryWorkerTransport,
  createWebTroveHostClient,
  TroveUiWorkerClient,
  WorkerRpcError,
} from "../src/worker/client.ts";
import type {
  HostTaskRef,
  WorkerConnectConfig,
  WorkerFactPushMessage,
  WorkerOutboundMessage,
} from "../src/worker/protocol.ts";
import type {
  WorkerAsyncStream,
  WorkerLibraryCloseReport,
  WorkerSessionHandle,
  WorkerSnapshotEnvelope,
  WorkerTaskRef,
  WorkerUiAppHandle,
  WorkerWasmBackend,
} from "../src/worker/runtime.ts";
import {
  createWebMediaSurfaceRenderer,
  WebAudioHandoffRegistry,
} from "../src/workspace/WebMediaSurface.tsx";
import type { WebAudioHandoffEvent } from "../src/workspace/WebMediaSurface.tsx";

const U64_MAX_STR = "18446744073709551615";

function createDeferred<T>() {
  let resolve!: (value: T | PromiseLike<T>) => void;
  let reject!: (reason?: unknown) => void;
  const promise = new Promise<T>((res, rej) => {
    resolve = res;
    reject = rej;
  });
  return { promise, resolve, reject };
}

async function flushMicrotasks(rounds = 12): Promise<void> {
  for (let i = 0; i < rounds; i += 1) {
    await Promise.resolve();
  }
}

async function activateFirstMedia(client: ReturnType<typeof createWebTroveHostClient>) {
  const stage = client.getMediaStageStore("media-pane-1");
  const mounted = createDeferred<void>();
  const unsubscribe = stage.subscribe(() => {
    if (stage.getSnapshot().current_target?.row_id === "row-1") mounted.resolve();
  });
  try {
    await client.dispatchView("vs-1", { kind: "open_media", row_id: "row-1", member_index: null });
    await mounted.promise;
    expect(stage.getSnapshot().current_target).toEqual(client.getViewStore("vs-1").getSnapshot().resolved_media);
  } finally {
    unsubscribe();
  }
}

class AsyncQueue<T> implements WorkerAsyncStream<T> {
  private readonly items: T[] = [];
  private readonly waiters: Array<(v: T | null) => void> = [];
  private closed = false;

  push(item: T): void {
    if (this.closed) return;
    const waiter = this.waiters.shift();
    if (waiter) {
      waiter(item);
    } else {
      this.items.push(item);
    }
  }

  close(): void {
    if (this.closed) return;
    this.closed = true;
    while (this.waiters.length > 0) {
      this.waiters.shift()!(null);
    }
  }

  next(): Promise<T | null> {
    if (this.items.length > 0) {
      return Promise.resolve(this.items.shift()!);
    }
    if (this.closed) {
      return Promise.resolve(null);
    }
    return new Promise<T | null>((resolve) => {
      this.waiters.push(resolve);
    });
  }

  [Symbol.asyncIterator](): AsyncIterator<T> {
    return {
      next: async () => {
        const value = await this.next();
        if (value === null) {
          return { done: true as const, value: undefined };
        }
        return { done: false as const, value };
      },
    };
  }
}

interface MockSessionBox<S> {
  readonly handle: WorkerSessionHandle;
  getState: () => S;
  push: (next: S) => WorkerSnapshotEnvelope;
  isClosed: () => boolean;
}

function makeMockSession<S>(
  initial: S,
  onDispatch: (intent: unknown, current: S) => S | Promise<S>,
  onClose?: () => void,
): MockSessionBox<S> {
  const instanceId = crypto.randomUUID();
  let state = initial;
  let generation = 1n;
  let revision = 1n;
  let closed = false;
  const statesQueue = new AsyncQueue<WorkerSnapshotEnvelope>();

  const buildEnvelope = (): WorkerSnapshotEnvelope =>
    makeEnvelope(JSON.stringify(state), {
      instanceId,
      generation,
      revision,
    });

  const handle: WorkerSessionHandle = {
    snapshot: () => buildEnvelope(),
    dispatchJson: async (intentJson: string) => {
      const intent = JSON.parse(intentJson) as unknown;
      state = await onDispatch(intent, state);
      revision += 1n;
      const env = buildEnvelope();
      statesQueue.push(env);
      return env;
    },
    states: () => statesQueue,
    close: async () => {
      if (closed) return { clean: true, errors: [] };
      closed = true;
      statesQueue.close();
      onClose?.();
      return { clean: true, errors: [] };
    },
  };

  return {
    handle,
    getState: () => state,
    push: (next: S) => {
      state = next;
      revision += 1n;
      const env = buildEnvelope();
      statesQueue.push(env);
      return env;
    },
    isClosed: () => closed,
  };
}

function makeWorkRow(id: string, workId: string, title: string, rating100: number | null, counter: number): ViewRow {
  return {
    row_id: id,
    item_id: `item-${workId}`,
    work_id: workId,
    work_version: [{ peer_id: U64_MAX_STR, counter }],
    current_rating100: rating100,
    title,
    subtitle: "2 media files",
    fields: [
      { key: "work.title", format: "text", value: { kind: "text", value: title } },
      { key: "work.rating100", format: "rating", value: { kind: "rating100", value: rating100 } },
    ],
    media_ref: {
      file_id: `file-${workId}`,
      expected_hash: "a".repeat(64),
      expected_size: 8192,
      media_type: "video/mp4",
      media_kind: "video",
      duration_ms: 90_000,
    },
    binding: {
      artifact_id: `art-${workId}`,
      binding_id: `bind-${workId}`,
      file_id: `file-${workId}`,
      expected_hash: "a".repeat(64),
      expected_size: 8192,
      is_directory: false,
    },
  };
}

function makeFullAppleParityBackend(options: {
  readonly beforeRateWork?: () => Promise<void>;
  readonly beforeOpenView?: (sessionId: string) => Promise<void>;
  readonly failOnOpenActionCenter?: boolean;
  readonly initialOpaqueLedger?: string;
  readonly libraryCloseReport?: Partial<WorkerLibraryCloseReport>;
  readonly managementFetchImpl?: typeof fetch;
} = {}) {
  let opaqueLedger = options.initialOpaqueLedger ?? "";
  let releasedHandles = 0;
  let allocatedHandles = 0;
  const openHandles = new Set<object>();

  const trackHandle = <T extends object>(h: T): T => {
    allocatedHandles += 1;
    openHandles.add(h);
    return h;
  };

  const rowActionCalls: Array<{
    sessionId: string;
    rowId: string;
    actionKey: string;
    commandId: string;
    payloadJson: string | null;
  }> = [];
  const initialPageViews: string[] = [];
  const widthCalls: Array<{ sessionId: string; width: number }> = [];
  const anchorCalls: Array<{ sessionId: string; firstRow: string; visible: readonly string[] }> = [];
  const openedViews = new Map<string, { viewId: string; handle: WorkerSessionHandle }>();
  const openedMediaStages = new Map<
    string,
    {
      handle: WorkSession;
      completedWork: Array<{ taskId: string; reply: unknown }>;
      push: (next: MediaStageSnapshot) => void;
    }
  >();
  const restoredLedgers: string[] = [];
  const portableCalls: string[] = [];
  const receivedReadOnlyCeilings: boolean[] = [];

  const rowsByView: Record<string, ViewRow[]> = {
    recent_imports: [
      makeWorkRow("row-1", "work-1", "Glacier Panorama", 80, 11),
      makeWorkRow("row-2", "work-2", "Desert Dusk", 60, 22),
    ],
    subscriptions: [],
    rated_works: [makeWorkRow("row-3", "work-3", "Ocean Horizon", 100, 33)],
  };

  let latestWorkspace: MockSessionBox<WorkspaceSnapshot> | null = null;

  const backend: WorkerWasmBackend = {
    openLibrary: async (config: WorkerConnectConfig) => {
      const nodeId = config.nodeId ?? "web-worker";
      const wsId = config.workspaceId;

      const library = trackHandle({
        beginClose: () => {},
        close: async (): Promise<WorkerLibraryCloseReport> => ({
          clean: true,
          firstError: null,
          errors: [],
          cleanupErrors: [],
          mediaDrained: true,
          clientLocalDrained: true,
          clientCleanupAcknowledged: true,
          cacheClosed: false,
          hostClosed: null,
          ...options.libraryCloseReport,
        }),
      });

      const app: WorkerUiAppHandle = trackHandle({
        saveAsLibraryIdentity: () => `lib-identity:${wsId}`,
        setReadOnlyCeiling: async (ro: boolean) => {
          receivedReadOnlyCeilings.push(ro);
          return "{}";
        },
        setWriteAuthorization: async () => "{}",
        setManagementAuthorization: async () => "{}",
        openCoordinator: coordinatorFixture({
          thumbnails: () => trackHandle(makeMockSession({ generation: "1", ready_leases: [] }, (_, cur) => cur).handle),
          connection: (nId: string, wId: string) => {
            const initial: ConnectionSnapshot = {
              node_id: nId,
              workspace_id: wId,
              route_generation: "1",
              phase: "connected",
              capabilities: {
                local_library: config.mode === "opfs_local",
                local_management: false,
                remote_media: config.mode === "https_remote",
                remote_management:
                  config.mode === "https_remote" && Boolean(config.managementAuthorized),
                search_ready: true,
              },
              remote_confirmed_watermark: null,
              sync_commits: {},
              reconciling_commands: [],
              last_error: null,
              closed: false,
            };
            return trackHandle(makeMockSession(initial, (_i, s) => s).handle);
          },
          rating: (workId: string) =>
            workId === "work-3"
              ? JSON.stringify({
                  work_id: "work-3",
                  expected_version: [{ peer_id: U64_MAX_STR, counter: 33 }],
                  previous_rating100: 100,
                  binding_id: "bind-work-3",
                })
              : null,
          workspace: () => {
            const initialWs: WorkspaceSnapshot = {
              workspace_id: wsId,
              active_tab_id: "tab-recent",
              active_fixed_entry: null,
              focused_pane_id: "pane-1",
              active_audio_pane_id: null,
              icon_only_tabs: [],
              normal_tabs: ["tab-recent", "tab-rated", "tab-subscriptions"],
              unpinned_tabs: [],
              fixed_bottom: [
                { kind: "routes", title: "Routes" },
                { kind: "jobs", title: "Activity", jobs_badge: { active_count: 1, has_error: false } },
              ],
              tabs: {
                "tab-recent": {
                  tab_id: "tab-recent",
                  title: "Recent Imports",
                  pin_state: "normal",
                  kind: { kind: "independent", view_id: "recent_imports" },
                  root: {
                    node: "leaf",
                    pane_id: "pane-1",
                    kind: {
                      kind: "view",
                      session_id: "vs-1",
                      context: { view_id: "recent_imports", layout: "list" },
                    },
                  },
                },
                "tab-rated": {
                  tab_id: "tab-rated",
                  title: "Rated Works",
                  pin_state: "normal",
                  kind: { kind: "independent", view_id: "rated_works" },
                  root: {
                    node: "leaf",
                    pane_id: "pane-2",
                    kind: {
                      kind: "view",
                      session_id: "vs-2",
                      context: { view_id: "rated_works", layout: "gallery" },
                    },
                  },
                },
                "tab-subscriptions": {
                  tab_id: "tab-subscriptions",
                  title: "Subscriptions",
                  pin_state: "normal",
                  kind: { kind: "independent", view_id: "subscriptions" },
                  root: {
                    node: "leaf",
                    pane_id: "pane-sub",
                    kind: {
                      kind: "view",
                      session_id: "vs-sub",
                      context: { view_id: "subscriptions", layout: "list" },
                    },
                  },
                },
              },
              closed: false,
            };

            const box = makeMockSession(initialWs, (raw, cur) => {
              const intent = raw as WorkspaceIntent;
              if (intent.kind === "select_tab") {
                const tab = cur.tabs[intent.tab_id];
                if (!tab) return cur;
                const firstPaneId =
                  tab.root.node === "leaf" ? tab.root.pane_id : tab.root.first.node === "leaf" ? tab.root.first.pane_id : "pane-1";
                return {
                  ...cur,
                  active_tab_id: intent.tab_id,
                  active_fixed_entry: null,
                  focused_pane_id: firstPaneId,
                };
              }
              if (intent.kind === "select_fixed_bottom") {
                return { ...cur, active_fixed_entry: intent.entry };
              }
              if (intent.kind === "focus_pane") {
                return { ...cur, focused_pane_id: intent.pane_id };
              }
              if (intent.kind === "activate_audio_pane") {
                return { ...cur, active_audio_pane_id: intent.pane_id };
              }
              if (intent.kind === "double_click_media") {
                const tab = cur.tabs[intent.tab_id];
                if (tab?.root.node !== "leaf" || tab.root.kind.kind !== "view") return cur;
                const mediaPaneId = "media-pane-1";
                return {
                  ...cur,
                  active_tab_id: "tab-split",
                  unpinned_tabs: [...cur.unpinned_tabs, "tab-split"],
                  focused_pane_id: mediaPaneId,
                  active_audio_pane_id: mediaPaneId,
                  tabs: {
                    ...cur.tabs,
                    "tab-split": {
                      ...tab,
                      tab_id: "tab-split",
                      pin_state: "unpinned",
                      kind: { kind: "split", source_tab_id: intent.tab_id, source_view_id: "recent_imports" },
                      root: {
                        node: "split",
                        id: "split-1",
                        axis: "horizontal",
                        ratio: 0.4,
                        first: {
                          ...tab.root,
                          pane_id: "pane-17",
                          kind: { ...tab.root.kind, session_id: "vs-19" },
                        },
                        second: {
                          node: "leaf",
                          pane_id: mediaPaneId,
                          kind: {
                            kind: "media",
                            binding: intent.media,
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
                };
              }
              return cur;
            });

            latestWorkspace = box;

            return trackHandle(box.handle);
          },
          inspector: () => {
            const initial: InspectorSnapshot = {
              generation: "1",
              phase: { phase: "empty" },
              target: null,
              detail: null,
              can_preview: false,
              can_rate: false,
              rating_disabled_reason: "no_selection",
            };
            const box = makeMockSession(initial, (raw, cur) => {
              const intent = raw as InspectorIntent;
              if (intent.kind === "clear") {
                return { ...cur, generation: String(BigInt(cur.generation) + 1n), phase: { phase: "empty" }, target: null, detail: null, can_rate: false };
              }
              if (intent.kind === "select") {
                const allRows = [...rowsByView.recent_imports!, ...rowsByView.rated_works!];
                const match = allRows.find((r) => r.row_id === intent.target.row_id || r.work_id === intent.target.work_id);
                const workId = match?.work_id ?? intent.target.work_id ?? "work-1";
                return {
                  generation: String(BigInt(cur.generation) + 1n),
                  phase: { phase: "ready" },
                  target: intent.target,
                  resolved_work_id: workId,
                  resolved_binding_id: match?.binding?.binding_id ?? null,
                  detail: {
                    title: match?.title ?? workId,
                    subtitle: "Inspector detail",
                    fields: match?.fields ?? [],
                    disambiguation: {
                      kind: "single_work",
                      work_id: workId,
                      work_title: match?.title ?? workId,
                      rating100: match?.current_rating100 ?? null,
                    },
                    expected_version: match?.work_version ?? [{ peer_id: U64_MAX_STR, counter: 11 }],
                    rating100: match?.current_rating100 ?? null,
                    members: [],
                  },
                  can_preview: true,
                  can_rate: true,
                  rating_disabled_reason: null,
                };
              }
              return cur;
            });
            return trackHandle(box.handle);
          },
          actions: () => {
            if (options.failOnOpenActionCenter) {
              throw new Error("Simulated mid-init openActionCenter failure");
            }
            const initial: ActionCenterSnapshot = {
              commands: {},
              active_by_entity: {},
              unresolved_count: 0,
              latest_undo: null,
              closed: false,
            };
            const box = makeMockSession(initial, async (raw, cur) => {
              const intent = raw as ActionIntent;
              if (intent.kind === "rate_work") {
                await options.beforeRateWork?.();
                return {
                  ...cur,
                  commands: {
                    ...cur.commands,
                    [intent.command_id]: {
                      command_id: intent.command_id,
                      target_entity_id: intent.work_id,
                      status: { status: "succeeded" },
                    },
                  },
                };
              }
              return cur;
            });
            return trackHandle(box.handle);
          },
          view: async (sessionId: string, viewId: string) => {
            await options.beforeOpenView?.(sessionId);
            const rows = rowsByView[viewId] ?? rowsByView.recent_imports!;
            const subscriptions = viewId === "subscriptions";
            const initial: ViewSessionSnapshot = {
              session_id: sessionId,
              view_id: viewId,
              title: subscriptions ? "Subscriptions" : viewId === "rated_works" ? "Rated Works" : "Recent Imports",
              source_kind: subscriptions ? "subscriptions" : "works",
              generation: "1",
              revision: "1",
              read_version: { epoch: "ep-1", change_head: "1" },
              phase: { phase: "idle" },
              capabilities: {
                can_search: !subscriptions,
                can_rate: !subscriptions,
                can_edit_view: !subscriptions,
                can_rerandomize: false,
                supported_layouts: subscriptions ? ["list"] : ["list", "gallery", "column"],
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
                  { field_key: "work.rating100", label: "Rating", width: 120, min_width: 90, sortable: true, compact_priority: 2 },
                ],
                overflow_to_inspector: [],
              },
              resolved_media: null,
              media_error: null,
            };

            const box = makeMockSession(initial, (raw, cur) => {
              const intent = raw as ViewIntent;
              if (intent.kind === "set_available_width" && cur.list_columns) {
                widthCalls.push({ sessionId, width: intent.width });
                return { ...cur, list_columns: { ...cur.list_columns, available_width: intent.width } };
              }
              if (intent.kind === "set_batch_context") return { ...cur, batch_context: intent.context };
              if (intent.kind === "run_action") {
                rowActionCalls.push({ sessionId, rowId: intent.row_id, actionKey: intent.action_key,
                  commandId: intent.command_id, payloadJson: JSON.stringify(intent.payload) });
              }
              if (intent.kind === "set_visible") {
                anchorCalls.push({ sessionId, firstRow: intent.first_visible_row_id,
                  visible: intent.visible_row_ids });
              }
              if (intent.kind === "request_page" && intent.direction.direction === "initial") {
                initialPageViews.push(viewId);
              }
              if (intent.kind === "request_page" || intent.kind === "apply_refresh") {
                return {
                  ...cur,
                  phase: { phase: "ready" },
                  rows,
                  selection: cur.selection ?? rows[0]?.row_id ?? null,
                  resident_page_count: 1,
                  total_rows: rows.length,
                };
              }
              if (intent.kind === "select") {
                return { ...cur, selection: intent.row_id };
              }
              if (intent.kind === "open_media") {
                const row = rows.find((r) => r.row_id === intent.row_id);
                return {
                  ...cur,
                  resolved_media: row?.media_ref
                    ? {
                        session_id: sessionId, query_generation: "1", row_id: row.row_id,
                        work_id: row.work_id ?? null,
                        artifact_id: row.binding?.artifact_id ?? null,
                        binding_id: row.binding?.binding_id ?? null,
                        file_id: row.media_ref.file_id,
                        expected_hash: row.media_ref.expected_hash,
                        expected_size: row.media_ref.expected_size,
                        title: row.title,
                        media_kind: row.media_ref.media_kind,
                      }
                    : null,
                };
              }
              return cur;
            });

            const viewHandle = trackHandle(box.handle);
            openedViews.set(sessionId, { viewId, handle: viewHandle });
            return viewHandle;
          },
          media: (paneId: string) => {
            const completedWork: Array<{ taskId: string; reply: unknown }> = [];
            let pendingWork: Array<{
              instance_id: string;
              session_id: string;
              generation: string;
              task_id: string;
              work: Record<string, unknown>;
            }> = [];
            let nextTaskId = 100;

            const initial: MediaStageSnapshot = {
              pane_id: paneId,
              open_id: "test-open",
              media_generation: "1",
              current_target: null,
              group_index: null,
              member_index: null,
              playback_state: { state: "paused" },
              playback_intent: "paused",
              position_ms: 0,
              restore_pending_position_ms: null,
              position_is_explicit: false,
              duration_ms: 90_000,
              volume: 1,
              user_muted: false,
              last_rendered_frame_generation: null,
              boundary_notice: null,
              has_prev_page: false,
              has_next_page: false,
              loading_boundary: false,
              close_phase: { phase: "idle" },
            };

            const box = makeMockSession(initial, (raw, cur) => {
              const intent = raw as MediaStageIntent;
              if (intent.kind === "open_target") {
                const nextGen = String(BigInt(cur.media_generation) + 1n);
                const iid = box.handle.snapshot().instanceId;
                pendingWork = [
                  { instance_id: iid, session_id: paneId, generation: nextGen, task_id: String(++nextTaskId), work: { kind: "stop_audio", pane_id: paneId } },
                  { instance_id: iid, session_id: paneId, generation: nextGen, task_id: String(++nextTaskId), work: { kind: "retire_native_media", pane_id: paneId, generation: nextGen } },
                ];
                return {
                  ...cur,
                  media_generation: nextGen,
                  current_target: intent.target,
                  playback_state: { state: "loading" },
                  playback_intent: "playing",
                  position_ms: 0,
                  restore_pending_position_ms: null,
                  position_is_explicit: false,
                };
              }
              if (intent.kind === "play") {
                return { ...cur, playback_state: { state: "playing" }, playback_intent: "playing" };
              }
              if (intent.kind === "pause") {
                return { ...cur, playback_state: { state: "paused" }, playback_intent: "paused" };
              }
              if (intent.kind === "seek") {
                return {
                  ...cur,
                  position_ms: intent.target_ms,
                  restore_pending_position_ms: null,
                  position_is_explicit: true,
                };
              }
              if (intent.kind === "restore_position_settled") {
                return {
                  ...cur,
                  position_ms: intent.position_ms,
                  restore_pending_position_ms: null,
                  position_is_explicit: false,
                };
              }
              return cur;
            });

            let closeDrainDeferred: ReturnType<typeof createDeferred<void>> | null = null;

            const stageHandle: WorkSession = trackHandle({
              ...box.handle,
              pendingWorkJson: () => JSON.stringify(pendingWork),
              completeWorkJson: async (task: WorkerTaskRef, replyJson: string) => {
                const idStr = task.taskId.toString(10);
                completedWork.push({ taskId: idStr, reply: JSON.parse(replyJson) });
                pendingWork = pendingWork.filter((d) => d.task_id !== idStr);
                const finishedClose =
                  pendingWork.length === 0 && box.getState().close_phase.phase === "closing";
                if (finishedClose && closeDrainDeferred) {
                  closeDrainDeferred.resolve();
                  closeDrainDeferred = null;
                }
                return box.push({
                  ...box.getState(),
                  ...(finishedClose
                    ? {
                        close_phase: {
                          phase: "closed",
                          report: {
                            pane_id: paneId,
                            read_errors: [],
                            backend_errors: [],
                            cleanup_errors: [],
                            coalesced_close_requests: 0,
                          },
                        },
                      }
                    : {}),
                });
              },
              close: async () => {
                const iid = box.handle.snapshot().instanceId;
                const gen = String(box.getState().media_generation);
                pendingWork = [
                  { instance_id: iid, session_id: paneId, generation: gen, task_id: String(++nextTaskId), work: { kind: "stop_audio", pane_id: paneId } },
                  { instance_id: iid, session_id: paneId, generation: gen, task_id: String(++nextTaskId), work: { kind: "release_surfaces", pane_id: paneId } },
                  { instance_id: iid, session_id: paneId, generation: gen, task_id: String(++nextTaskId), work: { kind: "await_backend_close", pane_id: paneId } },
                ];
                box.push({
                  ...box.getState(),
                  close_phase: { phase: "closing" },
                });
                closeDrainDeferred = createDeferred<void>();
                await closeDrainDeferred.promise;
                return box.handle.close();
              },
            });

            openedMediaStages.set(paneId, {
              handle: stageHandle,
              completedWork,
              push: (next) => {
                box.push(next);
              },
            });
            return stageHandle;
          },
        }, wsId, nodeId, (h) => backend.releaseReference?.(h)),
        openViewEditor: async (existingViewId: string | null) => {
          const initial: ViewEditorSnapshot = {
            mode: existingViewId ? { mode: "edit", view_id: existingViewId } : { mode: "create" },
            phase: { phase: "editing" },
            draft: {
              version: 1,
              name: "Recent Imports",
              source: { kind: "Works" },
              query: { where: null, groups: [], orders: [] },
              presentation: { layout: "list", fields: [], inspector: [] },
              actions: [],
              mount: null,
            },
            validation_errors: [],
            permissions: { can_write_views: true, can_publish_mounts: false },
            preview: null,
            pending_save_as: opaqueLedger
              ? {
                  command_id: "cmd-save-as-1",
                  new_name: "Saved Filter",
                  created_view_id: "view-saved-1",
                }
              : null,
            last_error: null,
          };
          const box = makeMockSession(initial, (raw, cur) => {
            const intent = raw as ViewEditorIntent;
            if (intent.kind === "save_as") {
              opaqueLedger = JSON.stringify({
                rust_opaque_v1: "ledger-blob-exact-42",
                pending_name: intent.new_name,
              });
              return {
                ...cur,
                pending_save_as: {
                  command_id: intent.command_id,
                  new_name: intent.new_name,
                  created_view_id: "view-saved-1",
                },
              };
            }
            if (intent.kind === "reconcile_pending_save_as") {
              opaqueLedger = "";
              return {
                ...cur,
                pending_save_as: null,
              };
            }
            return cur;
          });
          return trackHandle(box.handle);
        },
        listViewsJson: async () => JSON.stringify({ builtin: [], persisted: [] }),
        openPortableManagementBrowserFetch: (_endpoint, nId, _wsId) => {
          portableCalls.push(nId);
          const subscriptions: SubscriptionOpsSnapshot = {
            node_id: nId,
            workspace_id: wsId,
            groups: [
              {
                provider_id: "studio-provider",
                label: "Studio Feed",
                plugin_available: true,
                authorized: true,
                total_subscription_count: 0,
                supports_paid_sync: false,
                route_ready: true,
                accounts: [],
                entries: [],
                has_more: false,
                loading_page: false,
              },
            ],
            paid_sync_preview: null,
            last_paid_sync_receipt: null,
            in_flight_paid_sync_applies: [],
            loading_groups: false,
            last_error: null,
            closed: false,
          };
          const routes: RouteOpsSnapshot = {
            node_id: nId,
            catalog: {
              generation: "1",
              direct_enabled: true,
              active_leases: 0,
              queued_leases: 0,
              closed: false,
              candidate_pending: false,
              failure: null,
              subscriptions: [
                {
                  subscription_id: "sub-route-1",
                  masked_label: "subscription:sub-route-1 (url hidden)",
                  node_count: 2,
                  refresh_pending: false,
                  last_refreshed_at_ms: 1000,
                  last_error: null,
                },
              ],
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
          const activity: ActivitySnapshot = {
            node_id: nId,
            workspace_id: wsId,
            jobs: [],
            next_cursor: null,
            has_more: false,
            badge: { active_count: 0, has_error: false },
            active_observation_counts: {},
            view_this_batch: null,
            loading: false,
            last_error: null,
            availability: { available: true },
            closed: false,
          };
          const mgmtId = crypto.randomUUID();
          const payload = JSON.stringify({ subscriptions, routes, activity, closed: false });
          const env = makeEnvelope(payload, { instanceId: mgmtId, revision: 1n, generation: 1n });
          return trackHandle(
            portableFixture({
              managementInstanceId: () => mgmtId,
              snapshotEnvelope: () => env,
              snapshotJson: () => payload,
              statesJson: () => ({
                async *[Symbol.asyncIterator]() {
                  yield encodeEnvelopeJson(env);
                },
              }),
              dispatchSubscriptionsJson: async () => payload,
              dispatchRoutesJson: async () => payload,
              dispatchActivityJson: async () => payload,
            }),
          );
        },
        close: async () => ({ clean: true, errors: [] }),
      });

      return {
        library,
        app,
        opfsSupported: true,
        opfsUnavailableReason: null,
      };
    },
    releaseReference: (handle: unknown) => {
      if (handle && typeof handle === "object" && openHandles.delete(handle)) {
        releasedHandles += 1;
      }
    },
    closeWasmRuntime: () => {},
  };

  return {
    backend,
    rowActionCalls,
    initialPageViews,
    widthCalls,
    anchorCalls,
    openedViews,
    openedMediaStages,
    restoredLedgers,
    portableCalls,
    receivedReadOnlyCeilings,
    getLatestWorkspace: () => latestWorkspace,
    getLeakedHandleCount: () => openHandles.size,
    getStats: () => ({ allocatedHandles, releasedHandles, leaked: openHandles.size }),
  };
}

// ---------------------------------------------------------------------------
// 1. Full `createWebTroveHostClient` Apple-Parity Contract & Opaque Ledger
// ---------------------------------------------------------------------------

describe("createWebTroveHostClient full Apple-parity contract", () => {
  it("drives Rust Workspace layout, multi-pane Views, 4-tuple MediaStage host work settlement, pane-local Inspector, and ViewEditor Save-As reconcile", async () => {
    const harness1 = makeFullAppleParityBackend();
    const { transport: transport1 } = createInMemoryWorkerTransport(harness1.backend);
    const hostClient1 = createWebTroveHostClient({ transport: transport1 });

    expect(hostClient1.hostKind).toBe("web");

    await hostClient1.connectOpfsLocal({ workspaceId: "ws-unified", storageKey: "opfs-unified" });

    // Layout consumes the coordinator workspace snapshot.
    const layout = await hostClient1.computeWorkspaceLayout(
      { x: 0, y: 0, width: 1200, height: 700 },
      { toolbar_height: 36 },
    );
    expect(layout.content_bounds.width).toBe(1200);
    expect(layout.content_bounds.height).toBe(700);
    expect(layout.panes["pane-1"]?.frame.width).toBe(1200);

    // 2. Multi-pane View sessions (`vs-1` and `vs-2`) + BatchView + anchor + Rust `dispatchViewRowAction`
    expect(hostClient1.getViewStore("vs-1").getSnapshot().rows).toHaveLength(2);
    await hostClient1.openView("vs-2", "rated_works");
    expect(hostClient1.getViewStore("vs-2").getSnapshot().rows).toHaveLength(1);
    expect(hostClient1.getViewStore("vs-2").getSnapshot().rows[0]?.title).toBe("Ocean Horizon");
    // `vs-1` remains completely intact and independent!
    expect(hostClient1.getViewStore("vs-1").getSnapshot().rows).toHaveLength(2);

    await hostClient1.setViewportAnchor("vs-1", {
      first_visible_row_id: "row-2",
      visible_row_ids: ["row-1", "row-2"],
      pixel_offset: 24,
    });
    expect(harness1.anchorCalls).toEqual([
      { sessionId: "vs-1", firstRow: "row-2", visible: ["row-1", "row-2"], },
    ]);

    await hostClient1.dispatchViewRowAction("vs-1", "row-1", "work.rate", JSON.stringify({ stars: 5 }));
    expect(harness1.rowActionCalls).toHaveLength(1);
    expect(harness1.rowActionCalls[0]).toMatchObject({
      sessionId: "vs-1",
      rowId: "row-1",
      actionKey: "work.rate",
    });

    await hostClient1.openBatchView("vs-2", {
      run_command_id: "job-batch-42",
      work_ids: ["work-1", "work-2"],
      batch_member_ids: ["file-work-1", "file-work-2"],
    });
    expect(hostClient1.getViewStore("vs-2").getSnapshot().batch_context?.run_command_id).toBe(
      "job-batch-42",
    );

    // 3. Pane-local Inspector sessions (`pane-1` vs `pane-2`) + authoritative `lookupWorkRatingContext` (Rust coordinator)
    await hostClient1.dispatchInspector("pane-1", {
      kind: "select",
      target: { row_id: "row-1", work_id: "work-1" },
    });
    await hostClient1.dispatchInspector("pane-2", {
      kind: "select",
      target: { row_id: "row-3", work_id: "work-3" },
    });
    expect(hostClient1.getInspectorStore("pane-1").getSnapshot().resolved_work_id).toBe("work-1");
    expect(hostClient1.getInspectorStore("pane-2").getSnapshot().resolved_work_id).toBe("work-3");

    const ratingCtx = await hostClient1.lookupWorkRatingContext!("work-3");
    expect(ratingCtx).toEqual({
      work_id: "work-3",
      expected_version: [{ peer_id: U64_MAX_STR, counter: 33 }],
      previous_rating100: 100,
      binding_id: "bind-work-3",
    });

    // 4. Multi-pane MediaStage + REAL main-thread host work settlement (`stop_audio`, `retire_native_media`, `release_surfaces`, `await_backend_close`)
    const observedFacts: WorkerFactPushMessage[] = [];
    const unsubFact = hostClient1.onFact((fact) => {
      observedFacts.push(fact);
      if (fact.domain !== "mediaStage" || !fact.sessionKey) return;
      const p = (fact.payload ?? {}) as { paneId?: string; task?: HostTaskRef; generation?: string };
      const paneId = p.paneId ?? fact.sessionKey;
      if (!p.task) return;
      if (fact.kind === "stop_audio") {
        void hostClient1
          .settleMediaStageWork(paneId, p.task, { kind: "audio_stopped", error: null })
          .catch(() => {});
      } else if (fact.kind === "retire_native_media") {
        void hostClient1
          .settleMediaStageWork(paneId, p.task, {
            kind: "native_media_retired",
            generation: p.generation ?? "0",
            error: null,
          })
          .catch(() => {});
      } else if (fact.kind === "release_surfaces") {
        void hostClient1
          .settleMediaStageWork(paneId, p.task, { kind: "surfaces_released", error: null })
          .catch(() => {});
      } else if (fact.kind === "await_backend_close") {
        void hostClient1
          .settleMediaStageWork(paneId, p.task, {
            kind: "backend_closed",
            acknowledged: true,
            error: null,
          })
          .catch(() => {});
      }
    });

    await activateFirstMedia(hostClient1);
    await expect(hostClient1.openMediaSequenceFromView("media-pane-1", "vs-1", "row-2"))
      .rejects.toMatchObject({ code: "failed_precondition" });
    await flushMicrotasks(24);
    expect(hostClient1.getMediaStageStore("media-pane-1").getSnapshot().current_target?.title).toBe(
      "Glacier Panorama",
    );
    const stage1Rec = harness1.openedMediaStages.get("media-pane-1")!;
    expect(stage1Rec.completedWork.map((w) => (w.reply as { kind: string }).kind)).toEqual(
      expect.arrayContaining(["audio_stopped", "native_media_retired"]),
    );
    expect(observedFacts.map((f) => f.kind)).toEqual(
      expect.arrayContaining(["stop_audio", "retire_native_media"]),
    );

    // 5. Rust ViewEditor Save-As and reconcile_pending_save_as
    await hostClient1.openViewEditor("recent_imports");
    await hostClient1.dispatchViewEditor({
      kind: "save_as",
      command_id: "cmd-save-as-1",
      new_name: "Saved Filter",
    });
    expect(hostClient1.viewEditorStore.getSnapshot()?.pending_save_as?.command_id).toBe("cmd-save-as-1");
    await hostClient1.reconcilePendingSaveAs();
    expect(hostClient1.viewEditorStore.getSnapshot()?.pending_save_as).toBeNull();

    // 6. Clean drain verifies `LibraryCloseReport` & zero leaked UniFFI handles + real MediaStage close settlement!
    const report1 = await hostClient1.dispose();
    unsubFact();
    expect(report1.clean).toBe(true);
    expect(report1.wasmClosed).toBe(true);
    expect(report1.errors).toEqual([]);
    expect(stage1Rec.completedWork.map((w) => (w.reply as { kind: string }).kind)).toEqual(
      expect.arrayContaining(["surfaces_released", "backend_closed"]),
    );
    expect(harness1.getLeakedHandleCount()).toBe(0);
  });
});

// ---------------------------------------------------------------------------
// 2. Mounting real `<WorkspaceShell />` + `WebMediaSurface` playback invariants
// ---------------------------------------------------------------------------

describe("WorkspaceShell and WebMediaSurface playback invariants", () => {
  it("queues multiple pane widths cleanly while initial pane reconciliation is in flight", async () => {
    const workspaceId = "ws-restore-width";
    const opening = createDeferred<void>();
    const allowOpen = createDeferred<void>();
    const harness = makeFullAppleParityBackend({
      beforeOpenView: async (sid) => {
        if (sid !== "vs-1") return;
        opening.resolve();
        await allowOpen.promise;
      },
    });
    const { transport } = createInMemoryWorkerTransport(harness.backend);
    const host = createWebTroveHostClient({ transport });
    try {
      const connected = host.connectOpfsLocal({ workspaceId, storageKey: "opfs-restore-width" });
      await opening.promise;
      expect(host.workspaceStore.getSnapshot().tabs["tab-recent"]?.root).toMatchObject({
        node: "leaf", kind: { kind: "view", session_id: "vs-1" },
      });
      const resize = (sid: string, width: number) =>
        host.dispatchView(sid, { kind: "set_available_width", width });
      const first = resize("vs-1", 720);
      const other = resize("vs-2", 640);
      const latest = resize("vs-1", 800);
      await flushMicrotasks();
      expect(harness.openedViews.size).toBe(0);
      expect(harness.widthCalls).toEqual([]);
      allowOpen.resolve();
      await Promise.all([connected, first, other, latest]);
      expect(harness.widthCalls).toEqual([
        { sessionId: "vs-1", width: 720 },
        { sessionId: "vs-2", width: 640 },
        { sessionId: "vs-1", width: 800 },
      ]);
      expect(host.getViewStore("vs-2").getSnapshot().list_columns?.available_width).toBe(640);
      expect(host.getViewStore("vs-1").getSnapshot().list_columns?.available_width).toBe(800);
      expect(host.statusStore.getSnapshot().lastError).toBeNull();
    } finally {
      allowOpen.resolve();
      await host.dispose();
    }
  });

  it("applies the initial width even when no coordinator view has attached yet", async () => {
    const opening = createDeferred<void>();
    const allowOpen = createDeferred<void>();
    const harness = makeFullAppleParityBackend({
      beforeOpenView: async (sid) => {
        if (sid !== "vs-1") return;
        opening.resolve();
        await allowOpen.promise;
      },
    });
    const { transport } = createInMemoryWorkerTransport(harness.backend);
    const host = createWebTroveHostClient({ transport });
    try {
      const connected = host.connectOpfsLocal({ workspaceId: "ws-width", storageKey: "opfs-width" });
      await opening.promise;
      await host.computeWorkspaceLayout({ x: 0, y: 0, width: 800, height: 600 });
      const resized = host.dispatchView("vs-1", { kind: "set_available_width", width: 800 });
      await flushMicrotasks();
      allowOpen.resolve();
      await Promise.all([connected, resized]);
      expect(host.getViewStore("vs-1").getSnapshot().list_columns?.available_width).toBe(800);
      expect(host.statusStore.getSnapshot().lastError).toBeNull();
    } finally {
      allowOpen.resolve();
      await host.dispose();
    }
  });

  it("delivers the first automatic split width to the cloned view while reconciliation is pending", async () => {
    const allowClone = createDeferred<void>();
    const harness = makeFullAppleParityBackend({
      beforeOpenView: async (sid) => {
        if (sid === "vs-19") await allowClone.promise;
      },
    });
    const { transport } = createInMemoryWorkerTransport(harness.backend);
    const host = createWebTroveHostClient({ transport });
    await host.connectHttpsRemote({
      workspaceId: "ws-split", url: "https://nas.example.test", token: "tok-split",
    });
    const render = mountReact(
      <WebWorkspaceView client={host.workerClient} hostClient={host} resolveMediaUrl={() => "blob:test"} />,
    );
    try {
      await act(async () => { await flushMicrotasks(); });
      const width = (sid: string) => host.getViewStore(sid).getSnapshot().list_columns?.available_width;
      expect(width("vs-1")).toBe(1024);
      await act(async () => {
        const list = render.container.querySelector('[data-testid="virtualized-list"]');
        fireEvent(list!, "keydown", { key: "Enter" });
        await flushMicrotasks(32);
      });
      expect(host.workspaceStore.getSnapshot().active_tab_id).toBe("tab-split");
      expect(harness.openedViews.has("vs-19")).toBe(false);
      // A pending clone must not stall the already mounted source.
      await act(async () => {
        await host.dispatchView("vs-1", { kind: "set_available_width", width: 1000 });
      });
      expect(host.statusStore.getSnapshot().lastError).toBeNull();
      await act(async () => {
        allowClone.resolve();
        await flushMicrotasks(64);
      });
      expect(width("vs-19")).toBe(512);
      const disconnect = render.container.querySelector('[data-testid="web-disconnect-button"]');
      expect(disconnect?.disabled).toBe(false);
      expect(width("vs-1")).toBe(1000);
      expect(host.statusStore.getSnapshot().lastError).toBeNull();
      expect(render.container.querySelector('[data-testid="web-workspace-error"]')).toBeNull();
      await act(async () => {
        await expect(host.dispatchView("vs-missing", { kind: "set_available_width", width: 320 }))
          .rejects.toMatchObject({ code: "not_found" });
      });
      expect(host.statusStore.getSnapshot().lastError?.code).toBe("not_found");
    } finally {
      allowClone.resolve();
      render.cleanup();
      await host.dispose();
    }
  });

  it("keeps the background subscriptions view idle and reports missing remote management access", async () => {
    const harness = makeFullAppleParityBackend();
    const { transport } = createInMemoryWorkerTransport(harness.backend);
    const host = createWebTroveHostClient({ transport });
    try {
      await host.connectHttpsRemote({
        workspaceId: "ws-library",
        url: "https://nas.example.test",
        token: "tok-library",
        writable: true,
        managementAuthorized: false,
      });
      const workspace = host.workspaceStore.getSnapshot();
      expect(workspace.active_tab_id).toBe("tab-recent");
      const root = workspace.tabs["tab-subscriptions"]?.root;
      if (root?.node !== "leaf" || root.kind.kind !== "view") {
        throw new Error("Expected the independent subscriptions view");
      }
      const sessionId = root.kind.session_id;
      expect([...harness.initialPageViews].sort()).toEqual(["rated_works", "recent_imports"]);
      expect(host.getViewStore(sessionId).getSnapshot()).toMatchObject({
        source_kind: "subscriptions", phase: { phase: "idle" },
      });
      expect(harness.portableCalls).toEqual([]);
      expect(host.subscriptionsStore.getSnapshot().last_error).toMatchObject({
        code: "permission_denied",
        message: WEB_CAPABILITY_REASONS.REMOTE_MANAGEMENT_TOKEN_REQUIRED,
      });

      await host.dispatchView(sessionId, { kind: "request_page", direction: { direction: "initial" } });
      expect(harness.initialPageViews.at(-1)).toBe("subscriptions");
    } finally {
      await host.dispose();
    }
  });

  it("mounts real WorkspaceShell with split panes, sidebar navigation, Subscriptions/Routes/Activity panels, and pane-local Inspector", async () => {
    const mgmtFetch: typeof fetch = (async (input: RequestInfo | URL) => {
      const url = String(input);
      if (url.endsWith("/ListJobs")) {
        return new Response(JSON.stringify({ nodeId: "node-shell", jobs: [] }), {
          status: 200,
          headers: { "content-type": "application/json" },
        });
      }
      if (url.endsWith("/ListSubscriptionProviderGroups")) {
        return new Response(JSON.stringify({ nodeId: "node-shell", groups: [] }), {
          status: 200,
          headers: { "content-type": "application/json" },
        });
      }
      return new Response(JSON.stringify({}), {
        status: 200,
        headers: { "content-type": "application/json" },
      });
    }) as typeof fetch;

    const harness = makeFullAppleParityBackend({ managementFetchImpl: mgmtFetch });
    const { transport } = createInMemoryWorkerTransport(harness.backend);
    const hostClient = createWebTroveHostClient({ transport });
    await hostClient.connectHttpsRemote({
      workspaceId: "ws-shell",
      url: "https://nas.example.test",
      token: "tok-shell",
      remoteManagementEndpoint: "https://nas.example.test",
      managementToken: "mgmt-shell-tok",
      writable: true,
      managementAuthorized: true,
    });

    const { renderMediaSurface } = createWebMediaSurfaceRenderer();
    const render = mountReact(
      <WorkspaceShell client={hostClient} renderMediaSurface={renderMediaSurface} />,
    );

    try {
      await act(async () => {
        await flushMicrotasks(12);
      });

      expect(render.container.querySelector('[data-testid="workspace-shell"]')).not.toBeNull();
      expect(render.container.textContent).toContain("Glacier Panorama");

      // Switch sidebar to Subscriptions tab
      const subTab = render.container.querySelector('[data-tab-id="tab-subscriptions"] button');
      expect(subTab).not.toBeNull();
      await act(async () => {
        fireEvent(subTab!, "click");
        await flushMicrotasks(12);
      });
      expect(render.container.querySelector('[data-testid="subscriptions-panel"]')).not.toBeNull();
      expect(render.container.textContent).toContain("Studio Feed");
      expect(harness.initialPageViews).not.toContain("subscriptions");

      // Switch sidebar to fixed bottom Routes panel
      const routesBtn = render.container.querySelector('[data-testid="sidebar-fixed-routes"]');
      expect(routesBtn).not.toBeNull();
      await act(async () => {
        fireEvent(routesBtn!, "click");
        await flushMicrotasks(12);
      });
      expect(render.container.querySelector('[data-testid="routes-panel"]')).not.toBeNull();
      expect(render.container.textContent).toContain("sub-route-1");

      // Switch sidebar to fixed bottom Activity panel (live when authorized remote management is attached)
      const jobsBtn = render.container.querySelector('[data-testid="sidebar-fixed-jobs"]');
      expect(jobsBtn).not.toBeNull();
      await act(async () => {
        fireEvent(jobsBtn!, "click");
        await flushMicrotasks(12);
      });
      expect(render.container.querySelector('[data-testid="jobs-activity-panel"]')).not.toBeNull();

      // Switch back to Recent Imports and open a split media pane via one view intent
      const recentTab = render.container.querySelector('[data-tab-id="tab-recent"] button');
      await act(async () => {
        fireEvent(recentTab!, "click");
        await flushMicrotasks(12);
      });
      await act(async () => {
        await activateFirstMedia(hostClient);
        await flushMicrotasks(16);
      });

      expect(render.container.querySelector('[data-testid="media-stage-panel"]')).not.toBeNull();
      expect(render.container.querySelector('[data-testid="web-media-video-element"]')).not.toBeNull();
    } finally {
      render.cleanup();
      await hostClient.dispose();
    }
  });

  it("enforces true RestoreTarget seeked-only settle, suppresses transient 0ms timeupdate, honors explicit Seek(0), and performs mute-before-unmute dual-playback audio handoff", async () => {
    const audioRegistry = new WebAudioHandoffRegistry();
    const handoffLog: WebAudioHandoffEvent[] = [];
    audioRegistry.subscribe((ev) => handoffLog.push(ev));

    const retiredEvents: Array<{ paneId: string; fileId: string; mediaGeneration: number }> = [];
    const { renderMediaSurface } = createWebMediaSurfaceRenderer({
      audioRegistry,
      resolveMediaUrl: (target) => `https://media.example.test/${target.file_id}.mp4`,
      onSurfaceRetired: (info) => retiredEvents.push(info),
    });

    const dispatchedPane1: MediaStageIntent[] = [];
    const dispatchedPane2: MediaStageIntent[] = [];

    const makeStageSnap = (
      paneId: string,
      overrides: Partial<MediaStageSnapshot> = {},
    ): MediaStageSnapshot => ({
      pane_id: paneId,
      open_id: "test-open",
      media_generation: "3",
      current_target: {
        row_id: `row-${paneId}`,
        work_id: `work-${paneId}`,
        file_id: `file-${paneId}`,
        expected_hash: "b".repeat(64),
        expected_size: 16384,
        title: `Clip ${paneId}`,
        media_kind: "video",
      },
      group_index: 0,
      member_index: 0,
      playback_state: { state: "paused" },
      playback_intent: "paused",
      position_ms: 0,
      restore_pending_position_ms: null,
      position_is_explicit: false,
      duration_ms: 120_000,
      volume: 0.8,
      user_muted: false,
      last_rendered_frame_generation: null,
      boundary_notice: null,
      has_prev_page: false,
      has_next_page: false,
      loading_boundary: false,
      close_phase: { phase: "idle" },
      ...overrides,
    });

    const pane1Restoring = makeStageSnap("media-pane-1", {
      restore_pending_position_ms: 42_000,
      position_ms: 42_000,
      position_is_explicit: false,
    });
    const pane2Idle = makeStageSnap("media-pane-2");

    const render = mountReact(
      <div>
        <MediaStagePanel
          snapshot={pane1Restoring}
          isActiveAudio={true}
          renderMediaSurface={renderMediaSurface}
          onIntent={(intent) => dispatchedPane1.push(intent)}
        />
        <MediaStagePanel
          snapshot={pane2Idle}
          isActiveAudio={false}
          renderMediaSurface={renderMediaSurface}
          onIntent={(intent) => dispatchedPane2.push(intent)}
        />
      </div>,
    );

    try {
      const video1 = render.container.querySelector(
        'video[data-pane-id="media-pane-1"]',
      ) as unknown as HTMLVideoElement & { readyState: number; currentTime: number; duration: number; pausedCalls?: number };
      const video2 = render.container.querySelector(
        'video[data-pane-id="media-pane-2"]',
      ) as unknown as HTMLVideoElement & { readyState: number; currentTime: number; duration: number };

      expect(video1).not.toBeNull();
      expect(video2).not.toBeNull();

      // Instrument HTMLMediaElement fields on minimal DOM nodes
      let pauseCount1 = 0;
      video1.readyState = 0;
      video1.currentTime = 0;
      video1.duration = 120;
      video1.pause = () => {
        pauseCount1 += 1;
      };
      video1.play = () => Promise.resolve();
      video1.load = () => {};

      video2.readyState = 1;
      video2.currentTime = 0;
      video2.duration = 120;
      video2.pause = () => {};
      video2.play = () => Promise.resolve();
      video2.load = () => {};

      // Initial audio ownership: pane-1 unmuted, pane-2 muted!
      expect(video1.muted).toBe(false);
      expect(video2.muted).toBe(true);

      // MUST NOT fabricate `restore_position_settled` before metadata & genuine `seeked`!
      expect(dispatchedPane1.some((i) => i.kind === "restore_position_settled")).toBe(false);

      // Transient `timeupdate` at 0s while restoring MUST be suppressed!
      fireEvent(video1 as unknown as Element, "timeupdate");
      expect(dispatchedPane1.some((i) => i.kind === "observe_position")).toBe(false);
      expect(dispatchedPane1.some((i) => i.kind === "restore_position_settled")).toBe(false);

      // Metadata loads -> seeks `video1.currentTime` to 42s, STILL does NOT settle before `seeked`!
      video1.readyState = 1;
      fireEvent(video1 as unknown as Element, "loadedmetadata");
      expect(video1.currentTime).toBe(42);
      expect(dispatchedPane1.some((i) => i.kind === "restore_position_settled")).toBe(false);

      // Genuine `seeked` fires -> NOW dispatches `restore_position_settled(42000)`!
      fireEvent(video1 as unknown as Element, "seeked");
      expect(dispatchedPane1).toContainEqual({
        kind: "restore_position_settled",
        media_generation: "3",
        position_ms: 42_000,
      });

      // Explicit user `Seek(0)` (`position_is_explicit: true`, `restore_pending_position_ms: null`):
      // MUST seek `video1.currentTime` back to 0 and report `observe_position(0)` on `seeked`!
      dispatchedPane1.length = 0;
      const pane1ExplicitZero = makeStageSnap("media-pane-1", {
        position_ms: 0,
        restore_pending_position_ms: null,
        position_is_explicit: true,
      });

      // Simultaneously hand off active audio from pane-1 -> pane-2!
      handoffLog.length = 0;
      render.rerender(
        <div>
          <MediaStagePanel
            snapshot={pane1ExplicitZero}
            isActiveAudio={false}
            renderMediaSurface={renderMediaSurface}
            onIntent={(intent) => dispatchedPane1.push(intent)}
          />
          <MediaStagePanel
            snapshot={pane2Idle}
            isActiveAudio={true}
            renderMediaSurface={renderMediaSurface}
            onIntent={(intent) => dispatchedPane2.push(intent)}
          />
        </div>,
      );

      expect(video1.currentTime).toBe(0);
      fireEvent(video1 as unknown as Element, "seeked");
      expect(dispatchedPane1).toContainEqual({
        kind: "observe_position",
        media_generation: "3",
        position_ms: 0,
        duration_ms: 120_000,
      });

      // Dual-playback audio handoff MUST mute pane-1 BEFORE unmuting pane-2!
      expect(video1.muted).toBe(true);
      expect(video2.muted).toBe(false);
      const muteIdx = handoffLog.findIndex((e) => e.kind === "mute" && e.paneId === "media-pane-1");
      const unmuteIdx = handoffLog.findIndex((e) => e.kind === "unmute" && e.paneId === "media-pane-2");
      expect(muteIdx).toBeGreaterThanOrEqual(0);
      expect(unmuteIdx).toBeGreaterThan(muteIdx);

      // Manual `user_muted: true` on pane-2 ALWAYS overrides `isActiveAudio: true` — even if
      // `snapshot.effective_muted` is explicitly `false` (P1-4)!
      render.rerender(
        <div>
          <MediaStagePanel
            snapshot={makeStageSnap("media-pane-1", {
              effective_muted: false,
              user_muted: false,
              audio_owner: true,
            })}
            isActiveAudio={false}
            renderMediaSurface={renderMediaSurface}
            onIntent={(intent) => dispatchedPane1.push(intent)}
          />
          <MediaStagePanel
            snapshot={makeStageSnap("media-pane-2", {
              effective_muted: false,
              user_muted: true,
              audio_owner: true,
            })}
            isActiveAudio={true}
            renderMediaSurface={renderMediaSurface}
            onIntent={(intent) => dispatchedPane2.push(intent)}
          />
        </div>,
      );
      expect(video1.muted).toBe(true);
      expect(video2.muted).toBe(true);

      // Unmount triggers clean pause, mute, unregister, and `onSurfaceRetired`!
      render.cleanup();
      expect(pauseCount1).toBeGreaterThan(0);
      expect(audioRegistry.getElement("media-pane-1")).toBeUndefined();
      expect(audioRegistry.getElement("media-pane-2")).toBeUndefined();
      expect(retiredEvents).toHaveLength(2);
    } finally {
      render.cleanup();
    }
  });
});

// ---------------------------------------------------------------------------
// 3. Fail-Closed Management Gating, Secret Isolation & Claim-vs-Close Safety
// ---------------------------------------------------------------------------

describe("Management fail-closed gating over Rust openPortableManagementBrowserFetch", () => {
  it("enforces fail-closed OPFS-only and missing-token gating and keeps loading=false", async () => {
    const harness = makeFullAppleParityBackend();
    const { transport } = createInMemoryWorkerTransport(harness.backend);
    const hostClient = createWebTroveHostClient({ transport });
    await hostClient.connectOpfsLocal({ workspaceId: "ws-opfs-gated", storageKey: "opfs-gated" });

    expect(hostClient.capabilities.canManageSubscriptions).toBe(false);
    expect(hostClient.capabilities.canManageRoutes).toBe(false);
    expect(hostClient.capabilities.canControlJobs).toBe(false);
    expect(harness.portableCalls).toEqual([]);
    expect(hostClient.subscriptionsStore.getSnapshot().loading_groups).toBe(false);
    expect(hostClient.routesStore.getSnapshot().loading).toBe(false);

    await expect(
      hostClient.dispatchRoutes({
        kind: "subscribe_route_feed",
        subscription_id: "sub-secret",
        url: "https://secret-feed.invalid/token=TOP_SECRET_FEED_TOKEN_999",
        first_port: 0,
        fetch_route: { kind: "direct" },
      }),
    ).rejects.toBeInstanceOf(WorkerRpcError);

    // Authorized HTTPS remote with separate managementToken opens Rust browser-fetch portable management!
    await hostClient.connectHttpsRemote({
      workspaceId: "ws-remote-mgmt",
      url: "https://nas.example.test",
      token: "bearer-1",
      managementToken: "mgmt-1",
      writable: true,
      managementAuthorized: true,
    });
    expect(harness.portableCalls).toHaveLength(1);
    expect(hostClient.subscriptionsStore.getSnapshot().groups[0]?.provider_id).toBe("studio-provider");
    expect(hostClient.routesStore.getSnapshot().catalog.subscriptions[0]?.subscription_id).toBe("sub-route-1");

    await hostClient.dispose();
  });
});

// ---------------------------------------------------------------------------
// 4. Host-Only Intent Rejection, 16ms Coalescing, Stale Revision & Rollback
// ---------------------------------------------------------------------------

describe("Worker hardening: host-only intent rejection, 16ms batch coalescing, stale rejection, and mid-init rollback", () => {
  it("rejects host-only permission-mutating intents from UI thread and rolls back ALL opened handles on mid-init error", async () => {
    // 1. Mid-init error rollback leaves ZERO leaked handles!
    const failingHarness = makeFullAppleParityBackend({ failOnOpenActionCenter: true });
    const { transport: failTransport } = createInMemoryWorkerTransport(failingHarness.backend);
    const failClient = new TroveUiWorkerClient(failTransport);

    await expect(
      failClient.connectOpfsLocal({ workspaceId: "ws-fail", storageKey: "opfs-fail" }),
    ).rejects.toThrow("Simulated mid-init openActionCenter failure");
    expect(failingHarness.getLeakedHandleCount()).toBe(0);
    await failClient.close();

    // 2. Host-only permission-mutating intents are strictly rejected from UI thread!
    const harness = makeFullAppleParityBackend();
    const { transport } = createInMemoryWorkerTransport(harness.backend);
    const client = new TroveUiWorkerClient(transport);
    await client.connectOpfsLocal({ workspaceId: "ws-sec", storageKey: "opfs-sec" });

    await expect(
      client.dispatchView({ kind: "set_read_only_ceiling", read_only: false } as unknown as ViewIntent),
    ).rejects.toMatchObject({ code: "permission_denied" });
    await expect(
      client.dispatchAction({ kind: "set_read_only_ceiling", read_only: false } as unknown as ActionIntent),
    ).rejects.toMatchObject({ code: "permission_denied" });
    await expect(
      client.dispatchEditor({ kind: "set_permissions", can_write_views: true } as unknown as ViewEditorIntent),
    ).rejects.toMatchObject({ code: "permission_denied" });
    await expect(
      client.dispatchSubscriptions({
        kind: "set_management_capabilities",
        can_manage: true,
      } as unknown as Parameters<typeof client.dispatchSubscriptions>[0]),
    ).rejects.toMatchObject({ code: "permission_denied" });
    await expect(
      client.dispatchRoutes({
        kind: "set_node_id",
        node_id: "spoofed-node",
      } as unknown as Parameters<typeof client.dispatchRoutes>[0]),
    ).rejects.toMatchObject({ code: "permission_denied" });

    await client.close();
    expect(harness.getLeakedHandleCount()).toBe(0);
  });

  it("coalesces rapid outbound snapshots into 16ms SnapshotBatchPushMessage and drops stale out-of-order revisions", async () => {
    const harness = makeFullAppleParityBackend();
    const capturedMessages: WorkerOutboundMessage[] = [];
    const { transport } = createInMemoryWorkerTransport(harness.backend, {
      snapshotCoalesceMs: 16,
    });

    const unsub = transport.onMessage((msg) => capturedMessages.push(msg));
    const client = new TroveUiWorkerClient(transport);

    await client.connectOpfsLocal({ workspaceId: "ws-batch", storageKey: "opfs-batch" });
    capturedMessages.length = 0;

    // Push 3 rapid workspace snapshots within the same 16ms window without awaiting an RPC
    const wsBox = harness.getLatestWorkspace()!;
    const baseWs = wsBox.getState();
    let resolveBatch!: () => void;
    const batchArrived = new Promise<void>((resolve) => {
      resolveBatch = resolve;
    });
    const unsubBatch = transport.onMessage((msg) => {
      if (msg.type === "snapshot_batch") {
        resolveBatch();
      }
    });
    wsBox.push({ ...baseWs, focused_pane_id: "pane-a" });
    wsBox.push({ ...baseWs, focused_pane_id: "pane-b" });
    wsBox.push({ ...baseWs, focused_pane_id: "pane-c" });

    // Deterministically await the single coalesced `snapshot_batch` push (zero arbitrary sleep!).
    await batchArrived;
    unsubBatch();
    await flushMicrotasks(4);

    const batches = capturedMessages.filter((m) => m.type === "snapshot_batch");
    expect(batches.length).toBeGreaterThanOrEqual(1);
    const totalWorkspacePushes = batches.reduce(
      (sum, b) =>
        sum +
        (b.type === "snapshot_batch"
          ? b.snapshots.filter((s) => s.domain === "workspace").length
          : 0),
      0,
    );
    // 3 rapid updates coalesced down to 1 outbound workspace push with latest state!
    expect(totalWorkspacePushes).toBe(1);
    expect(client.workspaceStore.getSnapshot().focused_pane_id).toBe("pane-c");

    // Stale lower revision with same/older sessionInstanceId MUST be ignored!
    const snapshotBeforeStale = client.workspaceStore.getSnapshot();
    const internalHandler = (client as unknown as { handleOutbound: (m: WorkerOutboundMessage) => void });
    internalHandler.handleOutbound({
      type: "snapshot",
      domain: "workspace",
      handleId: 1,
      sessionInstanceId: 1,
      rustGeneration: "1",
      rustRevision: "1",
      snapshot: { ...baseWs, focused_pane_id: "stale-pane" },
    });
    expect(client.workspaceStore.getSnapshot()).toBe(snapshotBeforeStale);

    unsub();
    const closeReport = await client.close();
    expect(closeReport.clean).toBe(true);
    expect(harness.getLeakedHandleCount()).toBe(0);
  });

  it("reports a clean OPFS smoke close only after both drains and the cleanup acknowledgement", async () => {
    const close = async (libraryCloseReport: WorkerLibraryCloseReport) => {
      const harness = makeFullAppleParityBackend({ libraryCloseReport });
      const { transport } = createInMemoryWorkerTransport(harness.backend);
      const client = new TroveUiWorkerClient(transport);
      const workspaceId = "ui-smoke-opfs-close";
      await client.connectOpfsLocal({ workspaceId, storageKey: workspaceId, create: false });

      const previousMode = process.env.MODE;
      try {
        process.env.MODE = "ui-smoke";
        const report = await client.close();
        expect(report.wasmClosed).toBe(true);
        expect(report.drainedSessions).toContain("library");
        expect(harness.getLeakedHandleCount()).toBe(0);
        return report.smoke;
      } finally {
        if (previousMode === undefined) delete process.env.MODE;
        else process.env.MODE = previousMode;
      }
    };

    expect(await close({})).toMatchObject({ ui_clean: true, library_clean: true, ack: true });
    for (const failure of [
      { mediaDrained: false },
      { clientLocalDrained: false },
      { clientCleanupAcknowledged: false },
      { cacheClosed: true },
      { hostClosed: true },
      { firstError: "failed" },
      { cleanupErrors: ["failed"] },
    ]) {
      expect((await close(failure))?.library_clean).toBe(false);
    }
  });

  it("Review regressions (#14, #15, #18): drains coordinator thumbnail work and rejects stale row targets", async () => {
    const harness = makeFullAppleParityBackend();
    const thumbCloseReplies: string[] = [];
    const thumbCloseAcks: number[] = [];
    const open = harness.backend.openLibrary.bind(harness.backend);
    const openLibrary: WorkerWasmBackend["openLibrary"] = async (cfg) => {
      const bundle = await open(cfg);
      const factory = bundle.app.openCoordinator;
      const openCoordinator: WorkerUiAppHandle["openCoordinator"] = async (...args) => {
        const coord = await factory(...args);
        const thumbInstanceId = coord.thumbnailsInstanceId?.() ?? crypto.randomUUID();
        let pending = false;
        const drained = createDeferred<void>();
        return {
          ...coord,
          thumbnailsInstanceId: () => thumbInstanceId,
          thumbnailsSnapshotJson: () => JSON.stringify({ generation: "1", ready_leases: [] }),
          thumbnailsPendingWorkJson: () => JSON.stringify(pending ? [{
            instance_id: thumbInstanceId,
            session_id: "thumbs-1",
            generation: "1",
            task_id: "701",
            work: {
              kind: "release_lease",
              lease_id: "lease-close-1",
              key: { file_hash: "fh-1", derivation_kind: "image_preview", pixel_tier: "small" },
            },
          }] : []),
          completeThumbnailWorkJson: async (_, reply) => {
            thumbCloseReplies.push(reply);
            pending = false;
            return makeDecisionJson(makeEnvelope("{}", { instanceId: thumbInstanceId, revision: 2n, generation: 1n }));
          },
          acknowledgeThumbnailBatch: (tasks) => {
            thumbCloseAcks.push(...tasks.map((t) => Number(t.taskId)));
            drained.resolve();
            return tasks.length;
          },
          close: async () => {
            pending = true;
            await drained.promise;
            return coord.close();
          },
        };
      };
      return { ...bundle, app: { ...bundle.app, openCoordinator } };
    };

    const { transport } = createInMemoryWorkerTransport({ ...harness.backend, openLibrary });
    const client = new TroveUiWorkerClient(transport);
    await client.connectOpfsLocal({ workspaceId: "ws-regressions", storageKey: "opfs-reg" });
    await expect(client.dispatchViewRowAction("vs-1", "row-1", "work.open", null,
      "cmd-row-stale", { row_id: "row-1", item_id: null, work_id: "stale-work", binding_json: null },
    )).rejects.toMatchObject({ code: "version_changed" });
    const closeReport = await client.close();
    expect(closeReport.clean).toBe(true);
    expect(thumbCloseReplies).toEqual([
      JSON.stringify({ kind: "lease_released", lease_id: "lease-close-1" }),
    ]);
    expect(thumbCloseAcks).toEqual([701]);
  });
});
