import {
  coordinatorFixture,
  encodeEnvelopeJson,
  makeEnvelope,
  portableFixture,
} from "./coordinator-fixture.ts";
import { describe, expect, it } from "bun:test";
import {
  act,
  fireEvent,
  mountReact,
} from "../../../packages/components/tests/dom-harness.ts";
import type {
  ActivitySnapshot,
  ConnectionSnapshot,
  InspectorSnapshot,
  MediaStageIntent,
  MediaStageSnapshot,
  MediaSurfaceRenderContext,
  RouteOpsSnapshot,
  SubscriptionOpsSnapshot,
  ViewEditorSnapshot,
  ViewRow,
  ViewSessionSnapshot,
  WorkspaceSnapshot,
} from "@trove/panels";
import { WEB_CAPABILITY_REASONS } from "../src/capabilities.ts";
import {
  createInMemoryWorkerTransport,
  createWebTroveHostClient,
  TroveUiWorkerClient,
  WorkerRpcError,
} from "../src/worker/client.ts";
import {
  createInitialViewSnapshot,
  createInitialMediaStageSnapshot,
  type HostTaskRef,
  type WorkerConnectConfig,
  type WorkerOutboundMessage,
} from "../src/worker/protocol.ts";
import type {
  WorkerAsyncStream,
  WorkerLibraryCloseReport,
  WorkerLibraryMediaHandle,
  WorkerSessionHandle,
  WorkerSnapshotEnvelope,
  WorkerTaskRef,
  WorkerUiAppHandle,
  WorkerViewEditorSessionHandle,
  WorkerWasmBackend,
} from "../src/worker/runtime.ts";
import {
  createWasmWorkerBackend,
} from "../src/worker/wasm-backend.ts";
import {
  createLazyMediaHostStarter,
  resolveInitialWebSurface,
} from "../src/workspace/surface-boot.ts";
import {
  WebAudioHandoffRegistry,
  WebMediaSurface,
} from "../src/workspace/WebMediaSurface.tsx";
import { WebWorkspaceView } from "../src/workspace/WebWorkspaceView.tsx";

async function flushMicrotasks(ticks = 12): Promise<void> {
  for (let i = 0; i < ticks; i += 1) {
    await Promise.resolve();
  }
}

function makeSimpleStream(): WorkerAsyncStream<WorkerSnapshotEnvelope> & {
  push: (env: WorkerSnapshotEnvelope) => void;
  close: () => void;
} {
  const queue: WorkerSnapshotEnvelope[] = [];
  const waiters: Array<(r: IteratorResult<WorkerSnapshotEnvelope>) => void> = [];
  let closed = false;
  return {
    push(env) {
      if (closed) return;
      const w = waiters.shift();
      if (w) w({ value: env, done: false });
      else queue.push(env);
    },
    close() {
      closed = true;
      while (waiters.length > 0) {
        waiters.shift()!({ value: undefined, done: true });
      }
    },
    async cancel() {
      closed = true;
      while (waiters.length > 0) {
        waiters.shift()!({ value: undefined, done: true });
      }
    },
    [Symbol.asyncIterator]() {
      return {
        next: () => {
          if (queue.length > 0) {
            return Promise.resolve({ value: queue.shift()!, done: false });
          }
          if (closed) return Promise.resolve({ value: undefined, done: true });
          return new Promise<IteratorResult<WorkerSnapshotEnvelope>>((resolve) => {
            waiters.push(resolve);
          });
        },
      };
    },
  };
}

function makeSessionBox<S>(
  initial: S,
  reducer: (intent: unknown, state: S) => S = (_i, s) => s,
  opts: {
    readonly onClose?: () => Promise<void>;
    readonly onDispatch?: (intent: unknown) => void;
  } = {},
) {
  const instanceId = crypto.randomUUID();
  let state = initial;
  let rev = 1n;
  const stream = makeSimpleStream();
  const env = (): WorkerSnapshotEnvelope =>
    makeEnvelope(JSON.stringify(state), {
      instanceId,
      generation: 1n,
      revision: rev,
    });
  const handle: WorkerSessionHandle = {
    snapshot: () => env(),
    dispatchJson: async (intentJson: string) => {
      const parsed = JSON.parse(intentJson);
      opts.onDispatch?.(parsed);
      state = reducer(parsed, state);
      rev += 1n;
      const next = env();
      stream.push(next);
      return next;
    },
    states: () => stream,
    close: async () => {
      await opts.onClose?.();
      stream.close();
      return { clean: true, errors: [] };
    },
  };
  return {
    handle,
    getState: () => state,
    push: (nextState: S) => {
      state = nextState;
      rev += 1n;
      stream.push(env());
    },
  };
}

function makeMockLibraryMedia(
  bytes: Uint8Array,
  mimeType: string,
  counters: { reserveCalls: number; finishCalls: number; readCalls: number; closeCalls: number },
): WorkerLibraryMediaHandle {
  return {
    info: () => ({ size: BigInt(bytes.byteLength), mediaType: mimeType }),
    media: () => ({
      snapshot: () => ({ generation: 1n }),
      reserveResource: () => {
        counters.reserveCalls += 1;
        return {
          finish: () => {
            counters.finishCalls += 1;
          },
        };
      },
      readAt: (_gen, offset, length) => {
        counters.readCalls += 1;
        const start = Number(offset);
        const slice = bytes.slice(start, Math.min(bytes.byteLength, start + length));
        return {
          wait: async () => ({
            length: () => slice.byteLength,
            copyInto: (dest: Uint8Array) => {
              dest.set(slice, 0);
            },
          }),
        };
      },
    }),
    beginClose: () => {},
    close: async () => {
      counters.closeCalls += 1;
    },
  };
}

function makeBaseBackend(overrides: {
  readonly openActivitySpy?: (nodeId: string, canControlJobs: boolean) => void;
  readonly openPortableSpy?: (nodeId: string) => void;
  readonly onManagementIntent?: (domain: string, intent: string) => void;
  readonly openCoordinatorSpy?: (persistedJson: string | null) => void;
  readonly initialWorkspaceSnapshot?: (wsId: string) => WorkspaceSnapshot;
  readonly onOpenViewEditor?: () => Promise<void>;
  readonly onCloseView?: (sessionId: string) => Promise<void>;
  readonly onViewDispatch?: (sessionId: string, intent: unknown) => void;
  readonly onMediaStageDispatch?: (paneId: string, intent: unknown) => void;
  readonly mediaBytes?: Uint8Array;
  readonly mediaMimeType?: string;
  readonly mediaCounters?: {
    reserveCalls: number;
    finishCalls: number;
    readCalls: number;
    closeCalls: number;
  };
  readonly emitMediaPendingWorkOnOpen?: boolean;
  readonly emitMediaCloseWork?: boolean;
  readonly managementFetchImpl?: typeof fetch;
  readonly restoreLedgerThrows?: boolean;
  readonly activityJobs?: ActivitySnapshot["jobs"];
  readonly onActivityDispatch?: (intent: unknown) => void;
  readonly onWasmClose?: () => void;
  readonly thumbnailRows?: ViewRow[];
  readonly onThumbnailsIntent?: (intent: unknown) => void;
  readonly onThumbnailsComplete?: (taskId: string, reply: Record<string, unknown>) => void;
  readonly emitThumbnailWorkOnViewport?: boolean;
  readonly onOpenThumbnailsReady?: (controls: {
    triggerEvict: (key: {
      file_hash: string;
      derivation_kind: "image_preview" | "video_poster" | "comic_cover";
      pixel_tier: "small" | "medium" | "large";
    }) => void;
  }) => void;
} = {}) {
  const openHandles = new Set<object>();
  const track = <T extends object>(h: T): T => {
    openHandles.add(h);
    return h;
  };
  const mediaCompletedWork = new Map<string, Array<{ taskId: string; reply: Record<string, unknown> }>>();
  let opaqueLedger = "";
  let wasmClosedAt: number | null = null;

  const backend: WorkerWasmBackend = {
    openLibrary: async (config: WorkerConnectConfig) => {
      const wsId = config.workspaceId;
      const nodeId = config.nodeId ?? "web-worker";

      const library = track({
        beginClose: () => {},
        close: async (): Promise<WorkerLibraryCloseReport> => ({
          clean: true,
          firstError: null,
          errors: [],
          mediaDrained: true,
          clientLocalDrained: true,
        }),
      });

      const app: WorkerUiAppHandle = track({
        saveAsLibraryIdentity: () => `identity:${wsId}`,
        setReadOnlyCeiling: async () => "{}",
        setWriteAuthorization: async () => "{}",
        setManagementAuthorization: async () => "{}",
        openCoordinator: coordinatorFixture({
          connection: (nId, wId) => {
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
            return track(makeSessionBox(initial).handle);
          },
          workspace: (persistedJson?: string | null) => {
            overrides.openCoordinatorSpy?.(persistedJson ?? null);
            let wsInit: WorkspaceSnapshot;
            if (persistedJson) {
              wsInit = JSON.parse(persistedJson) as WorkspaceSnapshot;
            } else if (overrides.initialWorkspaceSnapshot) {
              wsInit = overrides.initialWorkspaceSnapshot(wsId);
            } else {
              wsInit = {
                workspace_id: wsId,
                active_tab_id: "tab-1",
                active_fixed_entry: null,
                focused_pane_id: "pane-1",
                active_audio_pane_id: null,
                icon_only_tabs: [],
                normal_tabs: ["tab-1"],
                unpinned_tabs: [],
                fixed_bottom: [],
                tabs: {
                  "tab-1": {
                    tab_id: "tab-1",
                    title: "Recent",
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
                },
                closed: false,
              };
            }
            const box = makeSessionBox<WorkspaceSnapshot>(wsInit, (intent, cur) => {
              const raw = intent as { kind?: string; pane_id?: string };
              if (raw.kind === "close_pane" && raw.pane_id) {
                // Remove secondary pane cleanly
                const tab = cur.tabs[cur.active_tab_id];
                if (tab && tab.root.node === "split") {
                  return {
                    ...cur,
                    tabs: {
                      ...cur.tabs,
                      [cur.active_tab_id]: { ...tab, root: tab.root.first },
                    },
                  };
                }
              }
              return cur;
            });
            return track(box.handle);
          },
          view: async (sid: string, viewId: string) => {
            const rows = overrides.thumbnailRows ?? [
              {
                row_id: "row-1",
                work_id: "work-1",
                title: "Alpine Sunrise",
                media_ref: {
                  file_id: "file-1",
                  expected_hash: "a".repeat(64),
                  expected_size: 16,
                  media_type: "image/png",
                  media_kind: "image",
                },
                binding: {
                  artifact_id: "art-1",
                  binding_id: "bind-1",
                  file_id: "file-1",
                  expected_hash: "a".repeat(64),
                  expected_size: 16,
                  is_directory: false,
                },
              },
            ];
            const baseView = createInitialViewSnapshot(sid);
            const init: ViewSessionSnapshot = {
              ...baseView,
              session_id: sid,
              view_id: viewId,
              title: viewId,
              phase: { phase: "ready" },
              rows,
              total_count: rows.length,
              selection: rows[0]?.row_id ?? null,
              capabilities: {
                ...baseView.capabilities,
                can_search: true,
                can_save: true,
                can_save_as: true,
              },
            };
            const box = makeSessionBox(init, (_i, s) => s, {
              onDispatch: (intent) => overrides.onViewDispatch?.(sid, intent),
              onClose: () => overrides.onCloseView?.(sid) ?? Promise.resolve(),
            });
            return track(box.handle);
          },
          media: (paneId: string) => {
            const completed: Array<{ taskId: string; reply: Record<string, unknown> }> = [];
            mediaCompletedWork.set(paneId, completed);
            let pendingWork: Array<{
              instance_id: string;
              session_id: string;
              generation: string;
              task_id: string;
              work: Record<string, unknown>;
            }> = [];
            let closeWorkEmitted = false;
            let closeResolve: (() => void) | null = null;
            let mediaHandle: WorkerLibraryMediaHandle | null = null;

            const init = createInitialMediaStageSnapshot(paneId);

            const box = makeSessionBox<MediaStageSnapshot>(init, (rawIntent, cur) => {
              const intent = rawIntent as MediaStageIntent;
              overrides.onMediaStageDispatch?.(paneId, intent);
              if (intent.kind === "open_target" || intent.kind === "restore_target") {
                const nextGenNum = Number(cur.media_generation) + 1;
                const nextGen = String(nextGenNum);
                if (overrides.mediaBytes && overrides.mediaCounters) {
                  mediaHandle = makeMockLibraryMedia(
                    overrides.mediaBytes,
                    overrides.mediaMimeType ?? "video/mp4",
                    overrides.mediaCounters,
                  );
                }
                if (overrides.emitMediaPendingWorkOnOpen) {
                  const iid = box.handle.snapshot().instanceId;
                  pendingWork.push({
                    instance_id: iid,
                    session_id: paneId,
                    generation: nextGen,
                    task_id: String(nextGenNum * 10 + 1),
                    work: { kind: "retire_native_media", pane_id: paneId, generation: String(nextGenNum - 1) },
                  });
                }
                return {
                  ...cur,
                  media_generation: nextGen,
                  active_media_generation: nextGen,
                  current_target: intent.target,
                  playback_state: { state: "ready" },
                  position_ms: intent.kind === "restore_target" ? intent.position_ms : 0,
                  restore_pending_position_ms:
                    intent.kind === "restore_target" ? intent.position_ms : null,
                  position_is_explicit: false,
                };
              }
              return cur;
            });

            const stageHandle = track({
              ...box.handle,
              activeMedia: () => mediaHandle,
              pendingWorkJson: () => JSON.stringify(pendingWork),
              completeWorkJson: async (task: WorkerTaskRef, replyJson: string) => {
                const reply = JSON.parse(replyJson) as Record<string, unknown>;
                completed.push({ taskId: task.taskId.toString(10), reply });
                pendingWork = pendingWork.filter((d) => BigInt(d.task_id) !== task.taskId);
                if (reply.kind === "backend_closed" && closeResolve) {
                  const fn = closeResolve;
                  closeResolve = null;
                  fn();
                }
                return box.handle.snapshot();
              },
              close: async () => {
                if (overrides.emitMediaCloseWork && !closeWorkEmitted) {
                  closeWorkEmitted = true;
                  const iid = box.handle.snapshot().instanceId;
                  const gen = String(box.getState().media_generation);
                  pendingWork.push(
                    { instance_id: iid, session_id: paneId, generation: gen, task_id: "901", work: { kind: "stop_audio", pane_id: paneId } },
                    { instance_id: iid, session_id: paneId, generation: gen, task_id: "902", work: { kind: "release_surfaces", pane_id: paneId } },
                    { instance_id: iid, session_id: paneId, generation: gen, task_id: "903", work: { kind: "await_backend_close", pane_id: paneId } },
                  );
                  await new Promise<void>((resolve) => {
                    closeResolve = resolve;
                  });
                }
                await box.handle.close();
                const failedClose = completed.some(
                  (w) =>
                    w.reply.kind === "backend_closed" &&
                    (w.reply.acknowledged === false || w.reply.error != null),
                );
                return {
                  clean: !failedClose,
                  errors: failedClose ? ["media host did not acknowledge close"] : [],
                };
              },
            });
            return stageHandle;
          },
          inspector: () => {
            const init: InspectorSnapshot = {
              generation: "1",
              phase: { phase: "ready" },
              target: { row_id: "row-1", work_id: "work-1" },
              detail: {
                title: "Alpine Sunrise",
                media_count: 1,
                disambiguation: { kind: "single_work", work_id: "work-1" },
                members: [
                  {
                    artifact_id: "art-1",
                    binding_id: "bind-1",
                    file_id: "file-insp-1",
                    title: "Cover",
                    media_kind: "image",
                    expected_hash: "b".repeat(64),
                    expected_size: 20,
                  },
                ],
              },
              can_preview: true,
              can_rate: true,
              resolved_work_id: "work-1",
            };
            return track(makeSessionBox(init).handle);
          },
          actions: () => {
            const box = makeSessionBox({
              commands: {},
              latest_undo_token: null,
              closed: false,
            });
            return track(box.handle);
          },
          thumbnails: () => {
            let pendingWork: Array<{
              instance_id: string;
              session_id: string;
              generation: string;
              task_id: string;
              work: Record<string, unknown>;
            }> = [];
            let taskSeq = 500;
            const init = {
              viewport_id: "web-main",
              generation: "0",
              ready_leases: [],
              closed: false,
            };
            const box = makeSessionBox(init, (intent, cur) => {
              overrides.onThumbnailsIntent?.(intent);
              const raw = intent as {
                kind?: string;
                generation?: string | number;
                viewport_id?: string;
                visible?: Array<{ key: Record<string, unknown>; file_id: string; expected_size: number }>;
              };
              if (raw.kind === "set_viewport" && overrides.emitThumbnailWorkOnViewport) {
                const iid = box.handle.snapshot().instanceId;
                const gen = String(raw.generation ?? "1");
                for (const req of raw.visible ?? []) {
                  taskSeq += 1;
                  pendingWork.push({
                    instance_id: iid,
                    session_id: "thumbnails",
                    generation: gen,
                    task_id: String(taskSeq),
                    work: {
                      kind: "decode_thumbnail",
                      viewport_id: raw.viewport_id ?? "web-main",
                      generation: gen,
                      priority: "visible",
                      request: req,
                    },
                  });
                }
                return { ...cur, generation: raw.generation !== undefined ? String(raw.generation) : cur.generation };
              }
              return cur;
            });

            overrides.onOpenThumbnailsReady?.({
              triggerEvict: (key) => {
                taskSeq += 1;
                const iid = box.handle.snapshot().instanceId;
                const nextGen = String(BigInt(box.getState().generation) + 1n);
                pendingWork.push({
                  instance_id: iid,
                  session_id: "thumbnails",
                  generation: nextGen,
                  task_id: String(taskSeq),
                  work: { kind: "evict_cache_entry", key },
                });
                box.push({ ...box.getState(), generation: nextGen });
              },
            });

            const th = track({
              ...box.handle,
              pendingWorkJson: () => JSON.stringify(pendingWork),
              completeWorkJson: async (task: WorkerTaskRef, replyJson: string) => {
                const parsed = JSON.parse(replyJson) as Record<string, unknown>;
                overrides.onThumbnailsComplete?.(task.taskId.toString(10), parsed);
                pendingWork = pendingWork.filter((d) => BigInt(d.task_id) !== task.taskId);
                return box.handle.snapshot();
              },
            });
            return th;
          },
        }, wsId, nodeId, (h) => backend.releaseReference?.(h)),
        openViewEditor: async () => {
          await overrides.onOpenViewEditor?.();
          const init: ViewEditorSnapshot = {
            phase: { phase: "editing" },
            mode: { mode: "create" },
            draft: {
              name: "Draft",
              version: 1,
              group_by: [],
              sort_by: [],
              presentation: {
                layout: "list",
                show_fields: [],
              },
              media_only: false,
            },
            dirty: false,
            permissions: {
              can_write_views: true,
              can_publish_mounts: false,
              read_only_ceiling: false,
            },
            validation_errors: [],
            can_save: true,
            can_save_as: true,
            can_publish_mount: false,
            saving: false,
            pending_save_as: null,
            last_error: null,
            closed: false,
          } as unknown as ViewEditorSnapshot;
          const box = makeSessionBox(init, (intent, cur) => {
            const raw = intent as { kind?: string; new_name?: string };
            if (raw.kind === "save_as") {
              opaqueLedger = JSON.stringify({ rust_opaque: true, name: raw.new_name });
            }
            return cur;
          });
          const eh: WorkerViewEditorSessionHandle = track({
            ...box.handle,
            reconcilePendingSaveAs: async () => {
              opaqueLedger = "";
              return box.handle.snapshot();
            },
          });
          return eh;
        },
        openPortableManagementBrowserFetch: (_endpoint, node, _wsId) => {
          overrides.openPortableSpy?.(node);
          if (overrides.restoreLedgerThrows) {
            throw { code: "unauthenticated", message: "Auth failed for token=SUPER_SECRET_MGMT_TOKEN_P04_XYZ while reaching https://secret-internal.invalid/leak" };
          }
          const mgmtId = crypto.randomUUID();
          const payload = JSON.stringify({
            subscriptions: { node_id: node, workspace_id: wsId, groups: [], paid_sync_preview: null, last_paid_sync_receipt: null, in_flight_paid_sync_applies: [], loading_groups: false, last_error: null, closed: false },
            routes: { node_id: node, catalog: { generation: "1", direct_enabled: true, active_leases: 0, queued_leases: 0, closed: false, candidate_pending: false, failure: null, subscriptions: [], nodes: [], pools: [] }, provider_overrides: {}, frozen_active_routes: {}, refreshing_subscriptions: [], loading: false, last_error: null, closed: false },
            activity: {
              node_id: node,
              workspace_id: wsId,
              jobs: overrides.activityJobs ?? [],
              next_cursor: null,
              has_more: false,
              badge: { active_count: 0, has_error: false },
              active_observation_counts: {},
              view_this_batch: null,
              loading: false,
              last_error: null,
              availability: { available: true },
              closed: false,
            },
            closed: false,
          });
          const env = makeEnvelope(payload, { instanceId: mgmtId, revision: 1n, generation: 1n });
          return track(
            portableFixture({
              managementInstanceId: () => mgmtId,
              snapshotEnvelope: () => env,
              snapshotJson: () => payload,
              statesJson: () => ({
                async *[Symbol.asyncIterator]() {
                  yield encodeEnvelopeJson(env);
                },
              }),
              dispatchSubscriptionsJson: async (intent) => {
                overrides.onManagementIntent?.("subscriptions", JSON.parse(intent).kind);
                return payload;
              },
              dispatchRoutesJson: async (intent) => {
                overrides.onManagementIntent?.("routes", JSON.parse(intent).kind);
                return payload;
              },
              dispatchActivityJson: async (intent) => {
                overrides.onActivityDispatch?.(JSON.parse(intent));
                return payload;
              },
            }),
          );
        },
        openMediaTarget: async () => {
          const bytes = overrides.mediaBytes ?? new Uint8Array([137, 80, 78, 71, 13, 10, 26, 10]);
          const counters = overrides.mediaCounters ?? {
            reserveCalls: 0,
            finishCalls: 0,
            readCalls: 0,
            closeCalls: 0,
          };
          return track(
            makeMockLibraryMedia(bytes, overrides.mediaMimeType ?? "image/png", counters),
          );
        },
        listViewsJson: async () => JSON.stringify({ builtin: [], persisted: [] }),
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
      if (handle && typeof handle === "object") {
        openHandles.delete(handle);
      }
    },
    closeWasmRuntime: () => {
      wasmClosedAt = Date.now();
      overrides.onWasmClose?.();
    },
  };

  return {
    backend,
    mediaCompletedWork,
    getLeakedHandleCount: () => openHandles.size,
    getWasmClosedAt: () => wasmClosedAt,
  };
}

// ---------------------------------------------------------------------------
// P0-2: Read-only remote fails closed on BOTH capabilities AND Worker dispatchActivity RPC
// ---------------------------------------------------------------------------

describe("P0-2: Read-only remote blocks Activity job controls in capabilities and Worker RPC", () => {
  it("clamps job controls fail-closed and rejects pause/resume/cancel RPCs when writable=false", async () => {
    const forwardedActivityIntents: unknown[] = [];

    const harness = makeBaseBackend({
      onActivityDispatch: (intent) => forwardedActivityIntents.push(intent),
      activityJobs: [
        {
          run_command_id: "job-ro-1",
          namespace: "trove",
          workspace_id: "ws-ro",
          node_id: "nas-ro-1",
          name: "Feed Sync",
          provider_id: "generic.feed",
          origin: "manual",
          durable_revision: "1",
          progress: {
            watermark: { attempt: 1, generation: 1, sequence: 1, stage_instance: 0, observation_id: "" },
            observation_status: "live",
            state: "paused",
            phase: "paused",
            completed: 4,
            total: 10,
            total_kind: "exact",
            bytes_retried: 0,
            waiting_reason: "paused",
            observation_stale: false,
            targets_known: 1,
            targets_done: 0,
            targets_final: true,
            stage_meters: [],
          },
          expanded: false,
          targets: {},
          has_more_targets: false,
          supports_pause: true,
          supports_resume: true,
          supports_cancel: true,
          supports_retry: false,
        },
      ],
    });

    const { transport } = createInMemoryWorkerTransport(harness.backend);
    const client = new TroveUiWorkerClient(transport);

    await client.connectHttpsRemote({
      workspaceId: "ws-ro",
      url: "https://nas.example.test",
      token: "tok-ro",
      remoteManagementEndpoint: "https://nas.example.test",
      managementToken: "mgmt-ro",
      managementNodeId: "nas-ro-1",
      writable: false,
      managementAuthorized: true,
    });
    await flushMicrotasks(12);

    expect(client.statusStore.getSnapshot().capabilities.jobControls).toEqual({
      allowed: false,
      reason: WEB_CAPABILITY_REASONS.REMOTE_READONLY_WRITE,
    });
    expect(client.activityStore.getSnapshot().jobs[0]?.supports_pause).toBe(false);
    expect(client.activityStore.getSnapshot().jobs[0]?.supports_resume).toBe(false);
    expect(client.activityStore.getSnapshot().jobs[0]?.supports_cancel).toBe(false);

    forwardedActivityIntents.length = 0;
    for (const kind of ["pause_job", "resume_job", "cancel_job"] as const) {
      await expect(
        client.dispatchActivity({ kind, run_command_id: "job-ro-1" }),
      ).rejects.toMatchObject({ code: "permission_denied" });
    }
    expect(forwardedActivityIntents).toHaveLength(0);
    await client.close();
  });
});

// ---------------------------------------------------------------------------
// P0-4: Management error channels NEVER leak tokens or URLs over postMessage
// ---------------------------------------------------------------------------

describe("P0-4: Management error channels never leak tokens or secret URLs across postMessage", () => {
  it("sanitizes raw management open errors echoing secret token & secret URL", async () => {
    const secretToken = "SUPER_SECRET_MGMT_TOKEN_P04_XYZ";
    const outboundMessages: WorkerOutboundMessage[] = [];

    const harness = makeBaseBackend({ restoreLedgerThrows: true });
    const { transport } = createInMemoryWorkerTransport(harness.backend);
    const origOnMessage = transport.onMessage.bind(transport);
    const wrappedTransport = {
      ...transport,
      onMessage: (listener: (msg: WorkerOutboundMessage) => void) =>
        origOnMessage((msg) => {
          outboundMessages.push(msg);
          listener(msg);
        }),
    };

    const client = new TroveUiWorkerClient(wrappedTransport);
    await client.connectHttpsRemote({
      workspaceId: "ws-p04",
      url: "https://nas.example.test",
      token: "tok-p04",
      remoteManagementEndpoint: "https://nas.example.test",
      managementToken: secretToken,
      writable: true,
      managementAuthorized: true,
    });
    await flushMicrotasks(12);

    const serialized = JSON.stringify(outboundMessages);
    expect(serialized).not.toContain(secretToken);
    expect(serialized).not.toContain("secret-internal.invalid");
    expect(client.statusStore.getSnapshot().capabilities.activityAvailable).toBe(false);
    await client.close();
  });
});

// ---------------------------------------------------------------------------
// P1-2: Unbacked Subscriptions & Routes read intents NEVER stall in loading: true
// ---------------------------------------------------------------------------

describe("P1-2: Unbacked subscriptions/routes read intents reject cleanly without stalling in loading=true", () => {
  it("does not synthesize workspace navigation while disconnected", async () => {
    const harness = makeBaseBackend();
    const client = new TroveUiWorkerClient(createInMemoryWorkerTransport(harness.backend).transport);
    await expect(client.dispatchWorkspace({ kind: "select_fixed_bottom", entry: "routes" }))
      .rejects.toMatchObject({ code: "failed_precondition" });
    expect(client.workspaceStore.getSnapshot().active_fixed_entry).toBeNull();
    await client.close();
  });

  it("rejects load_provider_groups and load_routes in OPFS-only mode and keeps loading=false", async () => {
    const harness = makeBaseBackend();
    const client = createWebTroveHostClient({
      transport: createInMemoryWorkerTransport(harness.backend).transport,
    });
    await client.connectOpfsLocal({ workspaceId: "ws-p12", storageKey: "opfs-p12" });

    await expect(
      client.dispatchSubscriptions({ kind: "load_provider_groups" }),
    ).rejects.toMatchObject({ code: "unavailable" });
    await expect(client.dispatchRoutes({ kind: "load_routes" })).rejects.toMatchObject({
      code: "unavailable",
    });

    expect(client.subscriptionsStore.getSnapshot().loading_groups).toBe(false);
    expect(client.routesStore.getSnapshot().loading).toBe(false);
    await client.dispose();
  });
});

// ---------------------------------------------------------------------------
// P1-3: Same-connection async open/replace/close races for Views, ViewEditor, and MediaStage
// ---------------------------------------------------------------------------

describe("P1-3: Same-connection open/replace/close races leak zero handles and never clobber newer sessions", () => {
  it("rejects unknown view panes and handles editor and media reopen races", async () => {
    let openEditorCallCount = 0;

    const harness = makeBaseBackend({
      onOpenViewEditor: async () => {
        openEditorCallCount += 1;
        if (openEditorCallCount === 1) return;
        await flushMicrotasks(2);
      },
    });

    const client = new TroveUiWorkerClient(createInMemoryWorkerTransport(harness.backend).transport);
    await client.connectOpfsLocal({ workspaceId: "ws-p13", storageKey: "opfs-p13" });

    await expect(client.openViewSession("vs-race", "slow_view")).rejects.toMatchObject({
      code: "not_found",
    });

    // Race 2: Open editor -> close editor + immediately reopen editor concurrently
    await client.openViewEditor(null);
    const slowCloseEditor = client.closeViewEditor();
    const reopenEditor = client.openViewEditor("recent_imports");
    await Promise.allSettled([slowCloseEditor, reopenEditor]);
    await flushMicrotasks(8);
    expect(client.viewEditorStore.getSnapshot()).not.toBeNull();

    // Race 3: Open MediaStage -> close + immediately reopen same pane
    await client.openMediaStage("pane-race");
    const closeStage = client.closeMediaStage("pane-race");
    const reopenStage = client.openMediaStage("pane-race");
    await Promise.all([closeStage, reopenStage]);
    await flushMicrotasks(8);
    expect(client.getMediaStageStore("pane-race").getSnapshot().close_phase.phase).toBe("idle");

    const report = await client.close();
    expect(report.clean).toBe(true);
    expect(harness.getLeakedHandleCount()).toBe(0);
  });
});

// ---------------------------------------------------------------------------
// P1-4: Explicit sessionId MUST exact-match (never fall back to unrelated View pane!)
// ---------------------------------------------------------------------------

describe("P1-4: resolveViewPump enforces exact sessionId matching without cross-pane fallback", () => {
  it("rejects dispatchView, setViewportAnchor, reloadViewDefinition, and dispatchViewRowAction for unopened sessionId", async () => {
    const viewDispatches: string[] = [];

    const harness = makeBaseBackend({
      onViewDispatch: (sid) => viewDispatches.push(sid),
    });
    const client = createWebTroveHostClient({
      transport: createInMemoryWorkerTransport(harness.backend).transport,
    });
    await client.connectOpfsLocal({ workspaceId: "ws-p14", storageKey: "opfs-p14" });
    viewDispatches.length = 0;

    await expect(
      client.dispatchView("vs-does-not-exist", { kind: "apply_refresh" }),
    ).rejects.toMatchObject({ code: "not_found" });
    await expect(
      client.setViewportAnchor("vs-does-not-exist", { first_visible_row_id: "row-1", pixel_offset: 0 }),
    ).rejects.toMatchObject({ code: "not_found" });
    await expect(
      client.reloadViewDefinition("vs-does-not-exist", "recent_imports"),
    ).rejects.toMatchObject({ code: "not_found" });
    await expect(
      client.dispatchViewRowAction("vs-does-not-exist", "row-1", "work.rate"),
    ).rejects.toMatchObject({ code: "not_found" });

    expect(viewDispatches).toHaveLength(0);
    await client.dispose();
  });
});

// ---------------------------------------------------------------------------
// P1-5: close() seals management executors FIRST & awaits all tracked background teardowns
// ---------------------------------------------------------------------------

describe("P1-5: close() seals management claims before persistence and drains tracked teardowns before WASM close", () => {
  it("seals management claims immediately and waits for deferred orphan pane teardown before closing WASM", async () => {
    let releaseOrphanClose!: () => void;
    let orphanCloseFinished = false;
    let wasmClosedBeforeOrphanDone = false;

    const harness = makeBaseBackend({
      initialWorkspaceSnapshot: (wsId) => ({
        workspace_id: wsId,
        active_tab_id: "tab-1",
        active_fixed_entry: null,
        focused_pane_id: "pane-1",
        active_audio_pane_id: null,
        icon_only_tabs: [],
        normal_tabs: ["tab-1"],
        unpinned_tabs: [],
        fixed_bottom: [],
        tabs: {
          "tab-1": {
            tab_id: "tab-1",
            title: "Split",
            pin_state: "normal",
            kind: { kind: "split", source_tab_id: "tab-1", source_view_id: "recent_imports" },
            root: {
              node: "split",
              id: "split-1",
              axis: "horizontal",
              ratio: 0.5,
              first: {
                node: "leaf",
                pane_id: "pane-1",
                kind: {
                  kind: "view",
                  session_id: "vs-1",
                  context: { view_id: "recent_imports", layout: "list" },
                },
              },
              second: {
                node: "leaf",
                pane_id: "pane-2",
                kind: {
                  kind: "view",
                  session_id: "vs-2",
                  context: { view_id: "rated_works", layout: "list" },
                },
              },
            },
          },
        },
        closed: false,
      }),
      onCloseView: async (sid) => {
        if (sid === "vs-2") {
          await new Promise<void>((resolve) => {
            releaseOrphanClose = () => {
              orphanCloseFinished = true;
              resolve();
            };
          });
        }
      },
      onWasmClose: () => {
        if (!orphanCloseFinished) {
          wasmClosedBeforeOrphanDone = true;
        }
      },
    });

    const client = new TroveUiWorkerClient(createInMemoryWorkerTransport(harness.backend).transport);
    await client.connectOpfsLocal({ workspaceId: "ws-p15", storageKey: "opfs-p15" });
    await client.openViewSession("vs-2", "rated_works");

    // The coordinator owns the retired pane until its close completes.
    await client.dispatchWorkspace({ kind: "close_pane", tab_id: "tab-1", pane_id: "pane-2" });
    await flushMicrotasks(6);

    const closePromise = client.close();
    await flushMicrotasks(8);
    expect(harness.getWasmClosedAt()).toBeNull(); // MUST NOT close WASM yet!

    releaseOrphanClose();
    const report = await closePromise;
    expect(report.clean).toBe(true);
    expect(wasmClosedBeforeOrphanDone).toBe(false);
    expect(harness.getLeakedHandleCount()).toBe(0);
  });
});

// ---------------------------------------------------------------------------
// P1-6: MediaStage real Worker <-> Main Thread ack round-trip + honest timeout reply
// ---------------------------------------------------------------------------

describe("P1-6: MediaStage waits for genuine main-thread settle and reports honest acknowledged=false on timeout", () => {
  it("blocks Rust completeWorkJson until main thread settles and reports acknowledged=false on timeout", async () => {
    const harness = makeBaseBackend({
      emitMediaPendingWorkOnOpen: true,
      emitMediaCloseWork: true,
    });
    const { transport } = createInMemoryWorkerTransport(harness.backend, {
      mediaHostAckTimeoutMs: 40,
    });
    const client = new TroveUiWorkerClient(transport);
    await client.connectOpfsLocal({ workspaceId: "ws-p16", storageKey: "opfs-p16" });

    let capturedTask: HostTaskRef | null = null;
    const unsub = client.onFact((fact) => {
      if (fact.domain === "mediaStage" && fact.kind === "retire_native_media") {
        const p = fact.payload as { task?: HostTaskRef };
        capturedTask = p.task ?? null;
      }
    });

    await client.dispatchMediaStage("pane-m", {
      kind: "open_target",
      target: {
        row_id: "r1",
        file_id: "f1",
        expected_hash: "a".repeat(64),
        expected_size: 16,
        title: "Clip",
        media_kind: "video",
      },
    });
    await flushMicrotasks(8);

    // BEFORE main thread settles, Rust MUST NOT have received completeWorkJson yet!
    expect(capturedTask).not.toBeNull();
    expect(harness.mediaCompletedWork.get("pane-m") ?? []).toHaveLength(0);

    // Now main thread genuinely settles with full 4-tuple HostTaskRef -> Rust receives exact reply!
    await client.settleMediaStageWork("pane-m", capturedTask!, {
      kind: "native_media_retired",
      generation: "0",
      error: null,
    });
    await flushMicrotasks(8);
    expect(harness.mediaCompletedWork.get("pane-m")?.map((w) => w.reply.kind)).toEqual([
      "native_media_retired",
    ]);
    unsub();

    // Close WITHOUT any main-thread ack listener -> MUST report honest acknowledged=false (NEVER true!)
    const report = await client.close();
    const backendClosedReply = harness.mediaCompletedWork
      .get("pane-m")
      ?.find((w) => w.reply.kind === "backend_closed");
    expect(backendClosedReply?.reply.acknowledged).toBe(false);
    expect(report.clean).toBe(false);
  });
});

// ---------------------------------------------------------------------------
// P1-7: Real Worker activeMedia() byte streaming -> playable URL & deterministic revoke
// ---------------------------------------------------------------------------

describe("P1-7: Real Worker activeMedia() playback reads bounded bytes, renders blob URL, and revokes on retire", () => {
  it("keeps a live URL across deserialized snapshots and discards a late generation once", async () => {
    let registry = new WebAudioHandoffRegistry();
    const loads: string[] = [];
    const revoked: string[] = [];
    const originalRevoke = URL.revokeObjectURL;
    URL.revokeObjectURL = (url) => revoked.push(url);
    let finishSecond!: () => void;
    let finishThird!: () => void;
    const second = new Promise<void>((resolve) => {
      finishSecond = resolve;
    });
    const third = new Promise<void>((resolve) => {
      finishThird = resolve;
    });
    let resolutions = 0;
    const resolveDirect = () => `blob:direct-${++resolutions}`;
    const surface = (generation: string, playing = false, direct = false) => {
      const target = {
        session_id: "view",
        query_generation: "1",
        row_id: "row",
        file_id: "file",
        expected_hash: "a".repeat(64),
        expected_size: 1024,
        title: "Clip",
        media_kind: "video" as const,
      };
      const ctx: MediaSurfaceRenderContext = {
        snapshot: {
          ...createInitialMediaStageSnapshot("pane"),
          media_generation: generation,
          active_media_generation: generation,
          current_target: target,
          playback_state: { state: playing ? "playing" : "paused" },
          playback_intent: playing ? "playing" : "paused",
        },
        target,
        isActiveAudio: true,
        effectiveMuted: false,
        isPlaying: playing,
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
          {...(direct ? { resolveMediaUrl: resolveDirect } : {})}
          loadMediaAsset={async (_, gen) => {
            loads.push(gen);
            if (gen === "2") await second;
            if (gen === "3") await third;
            const url = `blob:clip-${gen}`;
            return { url, revoke: () => URL.revokeObjectURL(url) };
          }}
        />
      );
    };
    const render = mountReact(surface("1"));
    try {
      await act(async () => flushMicrotasks());
      const video = registry.getElement("pane")!;
      expect(video.getAttribute("src")).toBe("blob:clip-1");
      let pauses = 0;
      let plays = 0;
      video.play = async () => {
        plays++;
      };
      video.pause = () => {
        pauses++;
      };
      for (const playing of [false, true, true]) {
        await act(async () => render.rerender(surface("1", playing)));
      }
      expect(loads).toEqual(["1"]);
      const previous = registry;
      registry = new WebAudioHandoffRegistry();
      await act(async () => render.rerender(surface("1", true)));
      previous.retirePane("pane");
      expect(registry.getElement("pane")).toBe(video);
      expect(video.getAttribute("src")).toBe("blob:clip-1");
      expect(plays).toBe(1);
      expect(pauses).toBe(0);
      expect(revoked).toEqual([]);

      await act(async () => render.rerender(surface("2")));
      expect(registry.getElement("pane")!.getAttribute("src")).toBeNull();
      expect(revoked).toEqual(["blob:clip-1"]);
      await act(async () => render.rerender(surface("2")));
      await act(async () => render.rerender(surface("3", true)));
      const nextVideo = registry.getElement("pane")!;
      const played: (string | null)[] = [];
      nextVideo.play = async () => {
        played.push(nextVideo.getAttribute("src"));
      };
      await act(async () => finishThird());
      expect(played).toEqual(["blob:clip-3"]);
      await act(async () => finishSecond());
      expect(loads).toEqual(["1", "2", "3"]);
      expect(registry.getElement("pane")!.getAttribute("src")).toBe("blob:clip-3");
      expect(revoked).toEqual(["blob:clip-1", "blob:clip-2"]);
      await act(async () => render.rerender(surface("4", false, true)));
      await act(async () => render.rerender(surface("4", false, true)));
      expect(registry.getElement("pane")!.getAttribute("src")).toBe("blob:direct-1");
      expect(loads).toEqual(["1", "2", "3"]);
      render.unmount();
      expect(revoked).toEqual(["blob:clip-1", "blob:clip-2", "blob:clip-3", "blob:direct-1"]);
    } finally {
      render.cleanup();
      URL.revokeObjectURL = originalRevoke;
    }
  });

  it("never binds or plays an asset retired after resolution but before React commits", async () => {
    const registry = new WebAudioHandoffRegistry();
    const target = {
      row_id: "row",
      file_id: "file",
      expected_hash: "a".repeat(64),
      expected_size: 1024,
      title: "Clip",
      media_kind: "video" as const,
    };
    const ctx: MediaSurfaceRenderContext = {
      snapshot: {
        ...createInitialMediaStageSnapshot("pane"),
        media_generation: "1",
        active_media_generation: "1",
        current_target: target,
        playback_state: { state: "playing" },
        playback_intent: "playing",
      },
      target,
      isActiveAudio: true,
      effectiveMuted: false,
      isPlaying: true,
      restorePendingPositionMs: null,
      onObservePosition: () => {},
      onObserveFrame: () => {},
      onObserveError: () => {},
      onRestorePositionSettled: () => {},
    };
    let revocations = 0;
    const asset = Promise.resolve({
      url: "blob:queued",
      revoke: () => {
        revocations++;
      },
    });
    const render = mountReact(
      <WebMediaSurface ctx={ctx} audioRegistry={registry} loadMediaAsset={() => asset} />,
    );
    try {
      const video = registry.getElement("pane")!;
      const bindings: string[] = [];
      const setAttribute = video.setAttribute.bind(video);
      video.setAttribute = (name, value) => {
        if (name === "src") bindings.push(value);
        setAttribute(name, value);
      };
      let plays = 0;
      video.play = async () => {
        plays++;
      };
      await act(async () => {
        // The surface registered its then handler first. React flushes when act exits.
        await asset;
        expect(video.getAttribute("src")).toBeNull();
        registry.retirePane("pane");
        expect(revocations).toBe(1);
      });
      expect({ bindings, plays, src: video.getAttribute("src") }).toEqual({
        bindings: [],
        plays: 0,
        src: null,
      });
      render.unmount();
      expect(revocations).toBe(1);
    } finally {
      render.cleanup();
    }
  });

  it("reads real bytes via reserveResource/readAt/copyInto, sets playbackBridgeAvailable=true, and revokes blob URLs", async () => {
    const sampleBytes = new Uint8Array([0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07]);
    const counters = { reserveCalls: 0, finishCalls: 0, readCalls: 0, closeCalls: 0 };

    const harness = makeBaseBackend({
      mediaBytes: sampleBytes,
      mediaMimeType: "video/mp4",
      mediaCounters: counters,
    });
    const client = createWebTroveHostClient({
      transport: createInMemoryWorkerTransport(harness.backend).transport,
    });
    await client.connectOpfsLocal({ workspaceId: "ws-p17", storageKey: "opfs-p17" });

    await client.dispatchMediaStage("pane-play", {
      kind: "open_target",
      target: {
        row_id: "r1",
        file_id: "f1",
        expected_hash: "a".repeat(64),
        expected_size: sampleBytes.byteLength,
        title: "Real Clip",
        media_kind: "video",
      },
    });

    const chunk = await client.readMediaStageChunk("pane-play", "1", 2, 4);
    expect(Array.from(chunk.bytes)).toEqual([0x02, 0x03, 0x04, 0x05]);
    expect(chunk.mimeType).toBe("video/mp4");

    const full = await client.loadMediaStageAsset("pane-play", "1");
    expect(Array.from(full.bytes)).toEqual(Array.from(sampleBytes));
    expect(counters.reserveCalls).toBe(2);
    expect(counters.finishCalls).toBe(2);
    expect(counters.readCalls).toBe(2);

    // Verify WebMediaSurface loads real Blob URL via `loadMediaAsset` & revokes cleanly on retire!
    const audioRegistry = new WebAudioHandoffRegistry();
    const revokedUrls: string[] = [];
    const ctx: MediaSurfaceRenderContext = {
      snapshot: client.getMediaStageStore("pane-play").getSnapshot(),
      target: client.getMediaStageStore("pane-play").getSnapshot().current_target!,
      isActiveAudio: true,
      effectiveMuted: false,
      isPlaying: false,
      restorePendingPositionMs: null,
      onObservePosition: () => {},
      onObserveFrame: () => {},
      onObserveError: () => {},
      onRestorePositionSettled: () => {},
    };
    const loadMediaAsset = async (paneId: string, gen: string) => {
      const loaded = await client.loadMediaStageAsset(paneId, gen);
      expect(loaded.bytes.byteLength).toBe(sampleBytes.byteLength);
      const url = "blob:mock-real-video-1";
      return { url, revoke: () => revokedUrls.push(url) };
    };
    const surface = (snapshot: MediaStageSnapshot) => (
      <WebMediaSurface
        ctx={{ ...ctx, snapshot, target: snapshot.current_target! }}
        audioRegistry={audioRegistry}
        loadMediaAsset={loadMediaAsset}
      />
    );
    const render = mountReact(surface(ctx.snapshot));
    await act(async () => {
      await flushMicrotasks(12);
    });
    const videoEl = render.container.querySelector("video") as HTMLVideoElement | null;
    expect(videoEl?.getAttribute("src")).toBe("blob:mock-real-video-1");

    await act(async () => {
      render.rerender(surface(structuredClone(ctx.snapshot)));
    });
    expect(counters.readCalls).toBe(3);
    expect(revokedUrls).toEqual([]);
    expect(videoEl?.getAttribute("src")).toBe("blob:mock-real-video-1");

    act(() => audioRegistry.retirePane("pane-play"));
    expect(videoEl?.getAttribute("src")).toBeNull();
    expect(revokedUrls).toEqual(["blob:mock-real-video-1"]);
    render.cleanup();

    // Verify `createWasmWorkerBackend` defaults `hasPlaybackBridge: true` (no longer false placeholder!)
    const wasmBackend = createWasmWorkerBackend({
      init: async () => ({
        api: {
          TroveLibrary: {
            openOpfs: async () => ({
              beginClose: () => {},
              close: async () => ({
                clean: true,
                firstError: null,
                errors: [],
                mediaDrained: true,
                clientLocalDrained: true,
              }),
            }),
            connectHttp: async () => ({
              beginClose: () => {},
              close: async () => ({
                clean: true,
                firstError: null,
                errors: [],
                mediaDrained: true,
                clientLocalDrained: true,
              }),
            }),
          },
          TroveUiApp: {
            fromLibrary: () => ({
              openViewEditor: async () => makeSessionBox({}).handle,
              listViewsJson: async () => JSON.stringify({ builtin: [], persisted: [] }),
              close: async () => ({ clean: true, errors: [] }),
            }),
          },
        },
      }),
      close: async () => {},
    }, { detectOpfs: async () => ({ supported: true, reason: null }) });
    const opened = await wasmBackend.openLibrary({
      mode: "opfs_local",
      workspaceId: "ws-pb",
      storageKey: "opfs-pb",
    });
    expect(opened.playbackBridgeAvailable).toBe(true);

    await client.dispose();
  });
});

// ---------------------------------------------------------------------------
// P1-8: Workspace persistence + RestoreTarget auto-dispatch + no false 0ms settle + mediaGeneration remount audio/play sync
// ---------------------------------------------------------------------------

describe("P1-8: Persisted workspace media restore, no false 0ms seeked settle, and mediaGeneration remount sync", () => {
  it("restores the persisted workspace through the coordinator without a second media dispatch", async () => {
    const persistedWs: WorkspaceSnapshot = {
      workspace_id: "ws-p18",
      active_tab_id: "tab-1",
      active_fixed_entry: null,
      focused_pane_id: "media-pane-1",
      active_audio_pane_id: "media-pane-1",
      icon_only_tabs: [],
      normal_tabs: ["tab-1"],
      unpinned_tabs: [],
      fixed_bottom: [],
      tabs: {
        "tab-1": {
          tab_id: "tab-1",
          title: "Split",
          pin_state: "normal",
          kind: { kind: "split", source_tab_id: "tab-1", source_view_id: "recent_imports" },
          root: {
            node: "split",
            id: "split-1",
            axis: "horizontal",
            ratio: 0.5,
            first: {
              node: "leaf",
              pane_id: "pane-1",
              kind: {
                kind: "view",
                session_id: "vs-1",
                context: { view_id: "recent_imports", layout: "list" },
              },
            },
            second: {
              node: "leaf",
              pane_id: "media-pane-1",
              kind: {
                kind: "media",
                binding: {
                  title: "Restored Movie",
                  row_id: "row-1",
                  file_id: "file-movie-1",
                  expected_hash: "c".repeat(64),
                  expected_size: 4096,
                  media_kind: "video",
                },
                position_ms: 42500,
                is_playing: false,
                was_playing_before_leave: false,
                player_pinned: false,
                volume: 0.75,
                user_muted: false,
              },
            },
          },
        },
      },
      closed: false,
    };

    const stageDispatches: unknown[] = [];
    const h2 = makeBaseBackend({
      initialWorkspaceSnapshot: () => persistedWs,
      onMediaStageDispatch: (_paneId, intent) => stageDispatches.push(intent),
    });
    const c2 = new TroveUiWorkerClient(createInMemoryWorkerTransport(h2.backend).transport);
    await c2.connectOpfsLocal({ workspaceId: "ws-p18", storageKey: "opfs-p18" });

    const snap = await c2.openMediaStage("media-pane-1");
    expect(snap.restore_pending_position_ms).toBe(42500);
    expect(stageDispatches).toHaveLength(1);
    expect(stageDispatches[0]).toMatchObject({
      kind: "restore_target",
      position_ms: 42500,
    });
    await c2.close();
  });

  it("refuses to settle non-zero restore_pending_position_ms at 0ms and immediately syncs mute/play across mediaGeneration remount", async () => {
    const audioRegistry = new WebAudioHandoffRegistry();
    const settledPositions: number[] = [];
    const makeCtx = (
      mediaGen: number,
      restoreMs: number | null,
      isPlaying: boolean,
    ): MediaSurfaceRenderContext => ({
      snapshot: {
        pane_id: "pane-sync",
        open_id: "test-open",
        media_generation: String(mediaGen),
        active_media_generation: String(mediaGen),
        current_target: {
          row_id: "row-1",
          file_id: "file-1",
          expected_hash: "d".repeat(64),
          expected_size: 4096,
          title: "Clip",
          media_kind: "video",
        },
        sequence: null,
        playback_state: { state: isPlaying ? "playing" : "ready" },
        position_ms: restoreMs ?? 0,
        duration_ms: 120_000,
        position_is_explicit: false,
        restore_pending_position_ms: restoreMs,
        volume: 1,
        user_muted: false,
        active_audio_pane: true,
        effective_muted: false,
        last_error: null,
        closed: false,
      },
      target: {
        row_id: "row-1",
        file_id: "file-1",
        expected_hash: "d".repeat(64),
        expected_size: 4096,
        title: "Clip",
        media_kind: "video",
      },
      isActiveAudio: true,
      effectiveMuted: false,
      isPlaying,
      restorePendingPositionMs: restoreMs,
      onObservePosition: () => {},
      onObserveFrame: () => {},
      onObserveError: () => {},
      onRestorePositionSettled: (ms) => settledPositions.push(ms),
    });

    const render = mountReact(
      <WebMediaSurface
        ctx={makeCtx(1, 42500, false)}
        audioRegistry={audioRegistry}
        resolveMediaUrl={() => "https://cdn.example.test/video.mp4"}
      />,
    );

    try {
      const video1 = render.container.querySelector("video") as HTMLVideoElement;
      Object.defineProperty(video1, "readyState", { configurable: true, value: 2 });
      Object.defineProperty(video1, "duration", { configurable: true, value: 120 });

      // Simulate browser firing spurious early `seeked` at 0ms while restore target is 42500ms!
      await act(async () => {
        video1.dispatchEvent(new Event("loadedmetadata"));
        video1.currentTime = 0;
        video1.dispatchEvent(new Event("seeked"));
      });
      expect(settledPositions).toEqual([]); // MUST NOT falsely settle at 0ms!
      expect(video1.currentTime).toBe(42.5); // Re-issued seek to 42.5s!

      // Genuine seeked at 42.5s settles cleanly!
      await act(async () => {
        video1.dispatchEvent(new Event("seeked"));
      });
      expect(settledPositions).toEqual([42500]);

      // Now switch `mediaGeneration` 1 -> 2 while `isActiveAudio=true`, `user_muted=false`, `isPlaying=true`!
      let play2Called = 0;
      await act(async () => {
        render.rerender(
          <WebMediaSurface
            ctx={makeCtx(2, null, true)}
            audioRegistry={audioRegistry}
            resolveMediaUrl={() => "https://cdn.example.test/video.mp4"}
          />,
        );
      });
      const video2 = render.container.querySelector("video") as HTMLVideoElement;
      expect(video2).not.toBe(video1);
      expect(video2.muted).toBe(false); // Unmuted immediately after remount!

      // Verify play() is also invoked on a subsequent remount with spied prototype!
      const videoProto = Object.getPrototypeOf(video2) as { play: () => Promise<void> };
      const origPlay = videoProto.play;
      videoProto.play = function () {
        play2Called += 1;
        return Promise.resolve();
      };
      try {
        await act(async () => {
          render.rerender(
            <WebMediaSurface
              ctx={makeCtx(3, null, true)}
              audioRegistry={audioRegistry}
              resolveMediaUrl={() => "https://cdn.example.test/video.mp4"}
            />,
          );
        });
        const video3 = render.container.querySelector("video") as HTMLVideoElement;
        expect(video3.muted).toBe(false);
        expect(play2Called).toBeGreaterThan(0);
      } finally {
        videoProto.play = origPlay;
      }
    } finally {
      render.cleanup();
    }
  });
});

// ---------------------------------------------------------------------------
// P1-9: Thumbnails full-viewport SetViewport batching + decode/evict host work consumer
// ---------------------------------------------------------------------------

describe("P1-9: Full-viewport ref-counted SetViewport batching and TroveUiThumbnails decode/evict cycle", () => {
  it("coalesces visible thumbnails into a single SetViewport, decodes via Worker, renders <img>, and retries on eviction", async () => {
    const thumbIntents: Array<Record<string, unknown>> = [];
    const thumbCompletions: Array<{ taskId: string; reply: Record<string, unknown> }> = [];
    let thumbControls: {
      triggerEvict: (key: {
        file_hash: string;
        derivation_kind: "image_preview" | "video_poster" | "comic_cover";
        pixel_tier: "small" | "medium" | "large";
      }) => void;
    } | null = null;

    const origCreateObjectUrl = URL.createObjectURL;
    const origRevokeObjectUrl = URL.revokeObjectURL;
    let urlSeq = 0;
    const revoked: string[] = [];
    URL.createObjectURL = () => `blob:thumb-${++urlSeq}`;
    URL.revokeObjectURL = (u: string) => {
      revoked.push(u);
    };

    try {
      const harness = makeBaseBackend({
        thumbnailRows: [
          {
            row_id: "row-t1",
            work_id: "work-t1",
            title: "Thumb One",
            media_ref: {
              file_id: "file-t1",
              expected_hash: "1".repeat(64),
              expected_size: 8,
              media_type: "image/png",
              media_kind: "image",
            },
          },
          {
            row_id: "row-t2",
            work_id: "work-t2",
            title: "Thumb Two",
            media_ref: {
              file_id: "file-t2",
              expected_hash: "2".repeat(64),
              expected_size: 8,
              media_type: "video/mp4",
              media_kind: "video",
            },
          },
        ],
        emitThumbnailWorkOnViewport: true,
        onThumbnailsIntent: (intent) => thumbIntents.push(intent as Record<string, unknown>),
        onThumbnailsComplete: (taskId, reply) => thumbCompletions.push({ taskId, reply }),
        onOpenThumbnailsReady: (controls) => {
          thumbControls = controls;
        },
      });

      const client = new TroveUiWorkerClient(createInMemoryWorkerTransport(harness.backend).transport);
      await client.connectOpfsLocal({ workspaceId: "ws-p19", storageKey: "opfs-p19" });

      const render = mountReact(<WebWorkspaceView client={client} />);
      try {
        await act(async () => {
          await flushMicrotasks(24);
        });

        // Full-viewport batch: at least one SetViewport containing BOTH visible rows with Rust ThumbnailKey!
        const viewportIntents = thumbIntents.filter((i) => i.kind === "set_viewport");
        expect(viewportIntents.length).toBeGreaterThanOrEqual(1);
        const firstBatch = viewportIntents[0] as {
          visible: Array<{
            key: { file_hash: string; derivation_kind: string; pixel_tier: string };
            file_id: string;
          }>;
        };
        expect(firstBatch.visible.map((v) => v.file_id)).toEqual(
          expect.arrayContaining(["file-t1", "file-t2"]),
        );
        expect(firstBatch.visible.find((v) => v.file_id === "file-t2")?.key).toEqual({
          file_hash: "2".repeat(64),
          derivation_kind: "video_poster",
          pixel_tier: "small",
        });

        // Worker decoded thumbnails -> settled via completeWorkJson(decoded) -> rendered <img>!
        expect(thumbCompletions.some((c) => c.reply.kind === "decoded")).toBe(true);
        const renderedImgs = render.container.querySelectorAll('[data-testid="web-thumbnail-image-row"]');
        expect(renderedImgs.length).toBe(2);

        // Evict cache entry while row-t1 is STILL visible -> revokes URL, settles cache_evicted, AND retries SetViewport!
        const beforeCount = thumbIntents.filter((i) => i.kind === "set_viewport").length;
        await act(async () => {
          thumbControls!.triggerEvict({
            file_hash: "1".repeat(64),
            derivation_kind: "image_preview",
            pixel_tier: "small",
          });
          await flushMicrotasks(24);
        });
        expect(revoked.length).toBeGreaterThanOrEqual(1);
        expect(thumbCompletions.some((c) => c.reply.kind === "cache_evicted")).toBe(true);
        expect(thumbIntents.filter((i) => i.kind === "set_viewport").length).toBeGreaterThan(
          beforeCount,
        );
      } finally {
        render.cleanup();
        await client.close();
      }
    } finally {
      URL.createObjectURL = origCreateObjectUrl;
      URL.revokeObjectURL = origRevokeObjectUrl;
    }
  });
});

// ---------------------------------------------------------------------------
// P1-10: Zero main-thread WASM init on #/workspace + TroveLibrary.open_opfs exported unconditionally
// ---------------------------------------------------------------------------

describe("P1-10: Cold-starting #/workspace runs zero main-thread WASM and TroveLibrary.open_opfs is exported", () => {
  it("never invokes main-thread media host startup on #/workspace and lazily starts it once on #/media", () => {
    expect(resolveInitialWebSurface("", "")).toBe("workspace");
    expect(resolveInitialWebSurface("#/", "")).toBe("workspace");
    expect(resolveInitialWebSurface("#/workspace", "")).toBe("workspace");
    expect(resolveInitialWebSurface("", "", "contract")).toBe("media");
    expect(resolveInitialWebSurface("#/media", "")).toBe("media");
    expect(resolveInitialWebSurface("", "?surface=media")).toBe("media");

    let startCalls = 0;
    const starter = createLazyMediaHostStarter(() => {
      startCalls += 1;
    });

    // Cold-starting Workspace route runs ZERO main-thread WASM!
    starter.startForSurface(resolveInitialWebSurface("#/workspace", ""));
    starter.startForSurface(resolveInitialWebSurface("", ""));
    expect(startCalls).toBe(0);
    expect(starter.isStarted()).toBe(false);

    // Navigating to #/media lazily starts media host exactly once!
    starter.startForSurface(resolveInitialWebSurface("#/media", ""));
    starter.startForSurface("media");
    expect(startCalls).toBe(1);
    expect(starter.isStarted()).toBe(true);
  });

  it("invokes TroveLibrary.openOpfs directly in createWasmWorkerBackend without falling back to openExample", async () => {
    const { createWasmWorkerBackend } = await import("../src/worker/wasm-backend.ts");
    const openOpfsCalls: Array<{ readonly storageKey: string; readonly workspaceId: string }> = [];
    let openExampleCalls = 0;
    const mockLib = {
      beginClose: () => {},
      close: async () => ({ clean: true, firstError: null, errors: [] }),
    };
    const mockApp = {
      close: async () => ({ clean: true, errors: [] }),
    };
    const backend = createWasmWorkerBackend(
      {
        init: async () => ({
          api: {
            TroveLibrary: {
              openOpfs: async (storageKey: string, workspaceId: string) => {
                openOpfsCalls.push({ storageKey, workspaceId });
                return mockLib;
              },
              openExample: async () => {
                openExampleCalls += 1;
                return mockLib;
              },
            },
            TroveUiApp: {
              fromLibrary: () => mockApp,
            },
          } as unknown as Parameters<typeof createWasmWorkerBackend>[0]["init"] extends () => Promise<{ api: infer A }> ? A : never,
        }),
        close: async () => {},
        releaseReference: () => {},
        isCancelledError: () => false,
      },
      { detectOpfs: async () => true },
    );

    const bundle = await backend.openLibrary({
      mode: "opfs_local",
      workspaceId: "ws-opfs-contract",
      storageKey: "opfs-real-key",
    });
    expect(openOpfsCalls).toEqual([
      { storageKey: "opfs-real-key", workspaceId: "ws-opfs-contract" },
    ]);
    expect(openExampleCalls).toBe(0);
    expect(bundle.opfsSupported).toBe(true);
    await backend.closeWasmRuntime();
  });
});
