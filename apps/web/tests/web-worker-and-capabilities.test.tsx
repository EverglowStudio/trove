import { coordinatorFixture, portableFixture } from "./coordinator-fixture.ts";
import { emptyLedger, idleEditor } from "./save-as-fixture.ts";
import type { RowSessionHandle } from "../src/worker/row-frames.ts";
import { resetStream, seededActivity } from "./row-fixtures.ts";
import { afterEach, describe, expect, it } from "bun:test";
import { readdirSync, readFileSync, statSync } from "node:fs";
import { join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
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
  ViewIntent,
  ViewRow,
  ViewSessionSnapshot,
} from "@trove/panels";
import {
  closeWebBindings,
  fileThumbnailPage,
  getWebBindings,
  initWebBindings,
  isUniffiCancelled,
  releaseReference,
  resetWebBindings,
  setWebBindings,
} from "../src/bindings.ts";
import type { WebBindingsRuntime } from "../src/bindings.ts";
import {
  resolveWebCapabilities,
  WEB_CAPABILITY_REASONS,
} from "../src/capabilities.ts";
import {
  createInMemoryWorkerTransport,
  TroveUiWorkerClient,
  WorkerRpcError,
} from "../src/worker/client.ts";
import type {
  WorkerConnectConfig,
  WorkerOutboundMessage,
} from "../src/worker/protocol.ts";
import type {
  WorkerAsyncStream,
  WorkerSnapshotEnvelope,
  WorkerWasmBackend,
} from "../src/worker/runtime.ts";
import {
  createWasmWorkerBackend,
  type GeneratedWasmApiLike,
  type WorkerBindingsBridge,
} from "../src/worker/wasm-backend.ts";
import { encodeConnectJsonFrame } from "../src/worker/activity-bridge.ts";
import { WebWorkspaceView } from "../src/workspace/WebWorkspaceView.tsx";
import {
  createRustConnectionController,
  createTestRustActivitySession,
} from "./rust-activity-test-harness.ts";

const TEST_DIR = fileURLToPath(new URL(".", import.meta.url));
const U64_MAX_PEER_ID = "18446744073709551615";

afterEach(() => {
  resetWebBindings();
});

async function flushMicrotasks(rounds = 8): Promise<void> {
  for (let i = 0; i < rounds; i += 1) {
    await Promise.resolve();
  }
}

function walkTsFiles(dir: string): string[] {
  const out: string[] = [];
  for (const entry of readdirSync(dir)) {
    if (entry === "node_modules" || entry === "dist" || entry.startsWith(".")) continue;
    const full = join(dir, entry);
    const stat = statSync(full);
    if (stat.isDirectory()) {
      out.push(...walkTsFiles(full));
    } else if (/\.(ts|tsx)$/.test(entry)) {
      out.push(full);
    }
  }
  return out;
}

// ---------------------------------------------------------------------------
// Realistic fake Worker WASM backend matching `trove-ffi` `TroveUiApp`
// ---------------------------------------------------------------------------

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
  onClose?: () => void,
): {
  readonly handle: RowSessionHandle;
  readonly pushSnapshot: (next: TSnap, revisionOverride?: number, generationOverride?: number) => void;
  readonly receivedIntents: TIntent[];
} {
  const rowId = crypto.randomUUID();
  let state = initial;
  let revision = 1;
  let generation = 1;
  const streams = new Set<FakePushStream<WorkerSnapshotEnvelope>>();
  const receivedIntents: TIntent[] = [];

  const toEnvelope = (snap: TSnap, rev = revision, gen = generation): WorkerSnapshotEnvelope => ({
    revision: BigInt(rev),
    generation: BigInt(gen),
    json: JSON.stringify(snap),
  });

  const handle: RowSessionHandle = {
    rowUpdates: () => resetStream(rowId, handle.states(), handle.snapshot()),
    snapshot: () => toEnvelope(state),
    states: () => {
      const stream = new FakePushStream<WorkerSnapshotEnvelope>();
      streams.add(stream);
      return stream;
    },
    dispatchJson: async (intentJson: string) => {
      const intent = JSON.parse(intentJson) as TIntent;
      receivedIntents.push(intent);
      state = reduce(state, intent);
      revision += 1;
      const env = toEnvelope(state);
      for (const stream of streams) {
        stream.push(env);
      }
      return env;
    },
    close: async () => {
      for (const stream of streams) {
        stream.cancel();
      }
      streams.clear();
      onClose?.();
      return { clean: true, errors: [] };
    },
  };

  return {
    handle,
    receivedIntents,
    pushSnapshot: (next, revOverride, genOverride) => {
      state = next;
      revision = revOverride ?? revision + 1;
      generation = genOverride ?? generation;
      const env = toEnvelope(state, revision, generation);
      for (const stream of streams) {
        stream.push(env);
      }
    },
  };
}

interface FakeBackendHarness {
  readonly backend: WorkerWasmBackend;
  readonly closedSessions: string[];
  readonly releasedHandles: unknown[];
  readonly openedViewEditors: Array<{ existingViewId: string | null; canPublishMounts: boolean }>;
  readonly dispatchedActions: ActionIntent[];
  readonly dispatchedViewIntents: ViewIntent[];
  readonly dispatchedActivityIntents: ActivityIntent[];
  wasmCloseCalls: number;
  openCalls: number;
}

function createFakeWorkerBackend(options: {
  readonly initialRating100?: number | null;
  readonly searchReady?: boolean;
  readonly remoteManagementCap?: boolean;
  readonly connection?: ReturnType<typeof createRustConnectionController>["handle"];
} = {}): FakeBackendHarness {
  const closedSessions: string[] = [];
  const releasedHandles: unknown[] = [];
  const openedViewEditors: Array<{ existingViewId: string | null; canPublishMounts: boolean }> = [];
  const dispatchedActions: ActionIntent[] = [];
  const dispatchedViewIntents: ViewIntent[] = [];
  const dispatchedActivityIntents: ActivityIntent[] = [];

  const harness: FakeBackendHarness = {
    closedSessions,
    releasedHandles,
    openedViewEditors,
    dispatchedActions,
    dispatchedViewIntents,
    dispatchedActivityIntents,
    wasmCloseCalls: 0,
    openCalls: 0,
    backend: null as unknown as WorkerWasmBackend,
  };

  let currentRating: number | null = options.initialRating100 ?? 60;
  let currentVersion: ItemVersion = [{ peer_id: U64_MAX_PEER_ID, counter: 41 }];

  const sampleRow: ViewRow = {
    row_id: "row-work-1",
    item_id: "item-work-1",
    work_id: "work-1",
    title: "Alpine Sunset Clip",
    subtitle: "2 media items · local",
    fields: [
      { key: "work.rating100", format: "rating", value: { kind: "rating100", value: currentRating ?? 0 } },
      { key: "work.mediaCount", format: "number", value: { kind: "integer", value: 2 } },
    ],
    media_ref: {
      file_id: "file-video-1",
      expected_hash: "a".repeat(64),
      expected_size: 4096,
      media_type: "video/mp4",
      media_kind: "video",
      duration_ms: 15_000,
    },
    binding: {
      artifact_id: "art-1",
      binding_id: "bind-1",
      file_id: "file-video-1",
      expected_hash: "a".repeat(64),
      expected_size: 4096,
    },
  };

  const backend: WorkerWasmBackend = {
    async openLibrary(config: WorkerConnectConfig) {
      harness.openCalls += 1;

      const connInitial: ConnectionSnapshot = {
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
          search_ready: options.searchReady ?? true,
        },
        remote_confirmed_watermark: config.mode === "https_remote" ? "wm-10" : null,
        sync_commits: {},
        reconciling_commands: [],
        last_error: null,
        closed: false,
      };

      const connSession = createFakeSession<ConnectionSnapshot, ConnectionIntent>(
        connInitial,
        (cur, intent) => {
          if (intent.kind === "connect") {
            return { ...cur, phase: "connected", route_generation: String(BigInt(cur.route_generation) + 1n) };
          }
          if (intent.kind === "close") {
            return { ...cur, closed: true, phase: "offline" };
          }
          return cur;
        },
        () => closedSessions.push("connection"),
      );

      const inspectorInitial: InspectorSnapshot = {
        generation: "1",
        phase: { phase: "ready" },
        target: { row_id: sampleRow.row_id, work_id: "work-1", file_id: "file-video-1" },
        detail: {
          title: sampleRow.title,
          source_provider: "local",
          media_count: 2,
          rating100: currentRating,
          locked_fields: [],
          fields: [],
          relations: [],
          members: [
            {
              artifact_id: "art-1",
              binding_id: "bind-1",
              file_id: "file-video-1",
              title: "clip.mp4",
              media_kind: "video",
              expected_hash: "a".repeat(64),
              expected_size: 4096,
            },
          ],
          disambiguation: {
            kind: "single_work",
            work_id: "work-1",
            work_title: sampleRow.title,
            rating100: currentRating,
          },
          expected_version: currentVersion,
        },
        can_preview: true,
        can_rate: true,
        rating_disabled_reason: null,
      };

      const inspectorSession = createFakeSession<InspectorSnapshot, InspectorIntent>(
        inspectorInitial,
        (cur, intent) => {
          if (intent.kind === "clear") {
            return { ...cur, phase: { phase: "empty" }, detail: null, can_rate: false };
          }
          if (intent.kind === "work_rating_updated" && cur.detail) {
            return {
              ...cur,
              detail: {
                ...cur.detail,
                rating100: intent.new_rating100,
                expected_version: intent.new_version ?? cur.detail.expected_version ?? null,
              },
            };
          }
          return cur;
        },
        () => closedSessions.push("inspector"),
      );

      const actionInitial: ActionCenterSnapshot = {
        commands: {},
        active_by_entity: {},
        unresolved_count: 0,
        latest_undo: null,
        closed: false,
      };

      const actionSession = createFakeSession<ActionCenterSnapshot, ActionIntent>(
        actionInitial,
        (cur, intent) => {
          dispatchedActions.push(intent);
          if (intent.kind === "rate_work") {
            const prev = currentRating;
            const nextRating =
              intent.input.kind === "clear"
                ? null
                : intent.input.kind === "stars"
                  ? intent.input.stars * 20
                  : intent.input.rating100;
            currentRating = nextRating;
            const nextCounter = (currentVersion[0]?.counter ?? 40) + 1;
            currentVersion = [{ peer_id: U64_MAX_PEER_ID, counter: nextCounter }];

            // Push updated rating into inspector snapshot as Rust driver does.
            const inspNow = JSON.parse(inspectorSession.handle.snapshot().json) as InspectorSnapshot;
            if (inspNow.detail) {
              inspectorSession.pushSnapshot({
                ...inspNow,
                detail: {
                  ...inspNow.detail,
                  rating100: currentRating,
                  expected_version: currentVersion,
                },
              });
            }

            return {
              ...cur,
              latest_undo: {
                work_id: intent.work_id,
                restore_rating100: prev,
                confirmed_version: currentVersion,
                original_command_id: intent.command_id,
                retain_playback: true,
              },
              commands: {
                ...cur.commands,
                [intent.command_id]: {
                  command_id: intent.command_id,
                  category: "work_write",
                  action_key: intent.input.kind === "clear" ? "work.clearRating" : "work.rate",
                  target_entity_id: intent.work_id,
                  frozen: {
                    target_entity_id: intent.work_id,
                    expected_version: intent.expected_version,
                    params: intent.input,
                    previous_rating100: prev,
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
                  updated_at_ms: 1001,
                },
              },
            };
          }
          if (intent.kind === "dispatch_undo") {
            currentRating = intent.undo_token.restore_rating100 ?? null;
            const nextCounter = (currentVersion[0]?.counter ?? 40) + 1;
            currentVersion = [{ peer_id: U64_MAX_PEER_ID, counter: nextCounter }];

            const inspNow = JSON.parse(inspectorSession.handle.snapshot().json) as InspectorSnapshot;
            if (inspNow.detail) {
              inspectorSession.pushSnapshot({
                ...inspNow,
                detail: {
                  ...inspNow.detail,
                  rating100: currentRating,
                  expected_version: currentVersion,
                },
              });
            }

            return {
              ...cur,
              latest_undo: null,
            };
          }
          return cur;
        },
        () => closedSessions.push("action_center"),
      );

      const initialActivity: ActivitySnapshot = {
        node_id: config.nodeId ?? "web-worker",
        workspace_id: config.workspaceId,
        jobs: [
          {
            run_command_id: "job-101",
            namespace: "imports",
            workspace_id: config.workspaceId,
            node_id: config.nodeId ?? "web-worker",
            name: "Sync Media Batch",
            provider_id: "generic-feed",
            progress: {
              watermark: {
                attempt: 1,
                generation: 1,
                sequence: 4,
                stage_instance: 1,
                observation_id: "obs-1",
              },
              state: "running",
              phase: "downloading",
              completed: 100 * 1024 * 1024,
              total: 400 * 1024 * 1024,
              total_kind: "exact",
              exact_percent: 25,
              display_percent: 25,
              bytes_retried: 0,
              rate_per_sec: 12 * 1024 * 1024,
              eta_seconds: 25,
              eta_basis: "overall_bytes",
              waiting_reason: "none",
              observation_stale: false,
              targets_known: 2,
              targets_done: 0,
              targets_final: true,
              last_sample_at_ms: 1700000000000,
              stage_meters: [],
            },
            expanded: false,
            targets: {
              "t-1": {
                target_key: "t-1",
                name: "clip-a.mp4",
                media_kind: "video",
                directory: false,
                watermark: {
                  attempt: 1,
                  generation: 1,
                  sequence: 4,
                  stage_instance: 1,
                  observation_id: "obs-1",
                },
                phase: "downloading",
                unit: "bytes",
                completed: 40 * 1024 * 1024,
                total: 100 * 1024 * 1024,
                total_kind: "exact",
                percent: 40,
                rate_per_sec: 4 * 1024 * 1024,
                eta_seconds: 15,
                eta_basis: "target_bytes",
                waiting_reason: "none",
                bytes_retried: 0,
                sealed: false,
                projected: false,
                excluded: false,
                observation_stale: false,
                stage_meters: [],
              },
            },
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
        active_observation_counts: { "job-101": 1 },
        view_this_batch: null,
        loading: false,
        last_error: null,
        closed: false,
      };

      const activity = seededActivity(createFakeSession<ActivitySnapshot, ActivityIntent>(
        initialActivity,
        (activityState, intent) => {
          dispatchedActivityIntents.push(intent);
          if (intent.kind === "set_job_expanded") {
            activityState = {
              ...activityState,
              jobs: activityState.jobs.map((job) =>
                job.run_command_id === intent.run_command_id
                  ? { ...job, expanded: intent.expanded }
                  : job,
              ),
            };
          } else if (intent.kind === "pause_job") {
            activityState = {
              ...activityState,
              jobs: activityState.jobs.map((job) =>
                job.run_command_id === intent.run_command_id
                  ? {
                      ...job,
                      supports_pause: false,
                      supports_resume: true,
                      progress: { ...job.progress, state: "paused", waiting_reason: "paused", eta_seconds: null },
                    }
                  : job,
              ),
            };
          }
          return activityState;
        },
        () => closedSessions.push("activity"),
      ).handle);

      const app = {
        openActivity: activity.openActivity,
        ...emptyLedger(config.workspaceId),
        openPortableManagementWithTransport: () => portableFixture(),
        openCoordinator: coordinatorFixture({
          connection: () => options.connection ?? connSession.handle,
          inspector: () => inspectorSession.handle,
          actions: () => actionSession.handle,
          view: async (sessionId: string, viewId: string) => {
            const viewInitial: ViewSessionSnapshot = {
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
              selection: sampleRow.row_id,
              anchor: { row_id: sampleRow.row_id },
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
                visible_columns: [
                  { field_key: "work.title", label: "Title", width: 280, min_width: 140, sortable: true, compact_priority: 1 },
                  { field_key: "work.rating100", label: "Rating", width: 120, min_width: 90, sortable: true, compact_priority: 2 },
                ],
                overflow_to_inspector: [],
              },
              resolved_media: null,
              media_error: null,
            };

            const viewSession = createFakeSession<ViewSessionSnapshot, ViewIntent>(
              viewInitial,
              (cur, intent) => {
                dispatchedViewIntents.push(intent);
                if (intent.kind === "set_layout") {
                  return { ...cur, layout: intent.layout };
                }
                if (intent.kind === "select") {
                  return { ...cur, selection: intent.row_id };
                }
                if (intent.kind === "enter_search") {
                  return {
                    ...cur,
                    search: { ...cur.search, is_active: true, input_expanded: true },
                  };
                }
                if (intent.kind === "change_query") {
                  return { ...cur, title: intent.spec.name };
                }
                return cur;
              },
              () => closedSessions.push(sessionId),
            );
            return viewSession.handle;
          },
        }, config.workspaceId, config.nodeId),
        openViewEditor: async (existingViewId: string | null, canPublishMounts: boolean) => {
          openedViewEditors.push({ existingViewId, canPublishMounts });
          const editorInitial: ViewEditorSnapshot = {
            original_item_id: existingViewId,
            phase: { phase: "editing" },
            draft: {
              version: 1,
              name: "Recent Imports",
              source: { kind: "Works" },
              query: { groups: [], orders: [] },
              presentation: { layout: "list", fields: [], inspector: [] },
              actions: [{ key: "work.rate", scope: "row", input: "stars" }],
              mount: { definition: {}, matching: {}, subroot: ["recent"], publish: false },
            },
            dirty: false,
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
          };

          const editorSession = createFakeSession<ViewEditorSnapshot, ViewEditorIntent>(
            editorInitial,
            (cur, intent) => {
              if (intent.kind === "set_name") {
                return { ...cur, dirty: true, draft: { ...cur.draft, name: intent.name } };
              }
              return cur;
            },
            () => closedSessions.push("view_editor"),
          );
          return idleEditor(editorSession.handle);
        },
        listViewsJson: async () =>
          JSON.stringify({
            builtin: [
              {
                id: "recent_imports",
                spec: {
                  version: 1,
                  name: "Recent Imports",
                  source: { kind: "Works" },
                  presentation: { layout: "list" },
                },
              },
            ],
            persisted: [],
          }),
        close: async () => {
          closedSessions.push("app");
          return { clean: true, errors: [] };
        },
      };

      const library = {
        beginClose: () => {
          closedSessions.push("library:beginClose");
        },
        close: async () => {
          closedSessions.push("library:close");
        },
      };

      return {
        library, app, opfsSupported: true,
        activityExecutor: config.mode === "https_remote" && config.managementAuthorized
          ? activity.activityExecutor : null,
      };
    },
    releaseReference: (handle) => {
      releasedHandles.push(handle);
    },
    closeWasmRuntime: () => {
      harness.wasmCloseCalls += 1;
    },
  };

  (harness as { backend: WorkerWasmBackend }).backend = backend;
  return harness;
}

// ---------------------------------------------------------------------------
// 1. P1 #17 Binding & CSS Boundaries
// ---------------------------------------------------------------------------

describe("Wave 5C bindings migration & CSS boundaries (P1 #17)", () => {
  it("never initializes WASM on import, uses static Vite imports without @vite-ignore, and delegates cleanly", async () => {
    expect(getWebBindings()).toBeNull();

    const bindingsSource = readFileSync(resolve(TEST_DIR, "../src/bindings.ts"), "utf8");
    expect(bindingsSource).toContain("../../../target/bindings/wasm/src/ffi/browser/index.js");
    expect(bindingsSource).toContain("../../../target/bindings/wasm/src/ffi/browser/platform.js");
    expect(bindingsSource).not.toContain("@vite-ignore");
    expect(bindingsSource).toContain("setMediaBindings(");

    let initCalls = 0;
    let closeCalls = 0;
    const released: unknown[] = [];

    class FakeUniffiError extends Error {
      readonly errorName: string;
      constructor(errorName: string) {
        super(errorName);
        this.errorName = errorName;
      }
    }

    const fakeRuntime = {
      api: {
        fileThumbnailPage: (total: number, page: number) => ({
          index: page,
          pageCount: Math.max(1, Math.ceil(total / 4)),
          start: page * 4,
          end: Math.min(total, (page + 1) * 4),
        }),
      },
      trove_ffi: {
        fileThumbnailPage: (total: number, page: number) => ({
          index: page,
          pageCount: Math.max(1, Math.ceil(total / 4)),
          start: page * 4,
          end: Math.min(total, (page + 1) * 4),
        }),
      },
      UniffiError: FakeUniffiError,
      closeRuntime: () => {
        closeCalls += 1;
      },
      releaseReference: (handle: unknown) => {
        released.push(handle);
      },
    } as unknown as WebBindingsRuntime;

    setWebBindings(async () => {
      initCalls += 1;
      return fakeRuntime;
    });
    expect(initCalls).toBe(0);
    expect(getWebBindings()).toBeNull();

    const [rt1, rt2] = await Promise.all([initWebBindings(), initWebBindings()]);
    expect(rt1).toBe(fakeRuntime);
    expect(rt2).toBe(fakeRuntime);
    expect(initCalls).toBe(1);

    expect(fileThumbnailPage(9, 1)).toEqual({ index: 1, pageCount: 3, start: 4, end: 8 });
    expect(isUniffiCancelled(new FakeUniffiError("UniffiCancelled"))).toBe(true);
    expect(isUniffiCancelled(new FakeUniffiError("Other"))).toBe(false);

    const token = { id: "handle-1" };
    releaseReference(token);
    expect(released).toEqual([token]);

    await closeWebBindings();
    expect(closeCalls).toBe(1);
    expect(getWebBindings()).toBeNull();
  });

  it("removes every direct @trove/media-ui/bindings consumer outside apps/web/src/bindings.ts and declares @source in apps/web/src/style.css", () => {
    const webRoot = resolve(TEST_DIR, "..");
    for (const subdir of ["src", "e2e"]) {
      for (const file of walkTsFiles(join(webRoot, subdir))) {
        if (file.endsWith("/src/bindings.ts")) continue;
        const content = readFileSync(file, "utf8");
        expect(content).not.toContain("@trove/media-ui/bindings");
      }
    }

    const css = readFileSync(join(webRoot, "src/style.css"), "utf8");
    expect(css).toContain('@import "tailwindcss";');
    expect(css).toContain('@source "./";');
    expect(css).toContain('@import "@trove/components/style.css";');
    expect(css).toContain('@import "@trove/panels/style.css";');
    expect(css).toContain('@import "@trove/media-ui/style.css";');
  });
});

// ---------------------------------------------------------------------------
// 2. Worker RPC, StoreAdapter<T> Streaming & Clean Close Drain
// ---------------------------------------------------------------------------

describe("Dedicated Web Worker RPC client, StoreAdapter<T> streaming, and clean shutdown", () => {
  it("streams immutable StoreAdapter snapshots, ignores stale lower revisions, and drains all sessions cleanly without resurrection", async () => {
    const harness = createFakeWorkerBackend();
    const { transport } = createInMemoryWorkerTransport(harness.backend);

    // Intercept transport listeners to also inject a stale lower-revision push.
    const listenerRef: { current: ((msg: WorkerOutboundMessage) => void) | null } = {
      current: null,
    };
    const wrappedTransport = {
      ...transport,
      onMessage: (listener: (msg: WorkerOutboundMessage) => void) => {
        listenerRef.current = listener;
        return transport.onMessage(listener);
      },
    };

    const client = new TroveUiWorkerClient(wrappedTransport);

    let viewNotifications = 0;
    const unsubView = client.viewStore.subscribe(() => {
      viewNotifications += 1;
    });

    const conn = await client.connectOpfsLocal({
      workspaceId: "ws-opfs",
      storageKey: "opfs-test-key",
      create: true,
    });
    expect(conn.phase).toBe("connected");
    expect(conn.capabilities.local_library).toBe(true);
    expect(conn.capabilities.local_management).toBe(false);
    expect(conn.capabilities.search_ready).toBe(true);

    // Referential stability when no snapshot change occurred
    const snapA = client.viewStore.getSnapshot();
    const snapB = client.viewStore.getSnapshot();
    expect(snapA).toBe(snapB);
    expect(snapA.rows).toHaveLength(1);
    expect(snapA.rows[0]?.title).toBe("Alpine Sunset Clip");

    // Change layout -> pushes monotonic new immutable snapshot
    await client.dispatchView({ kind: "set_layout", layout: "gallery" });
    const snapAfterGallery = client.viewStore.getSnapshot();
    expect(snapAfterGallery).not.toBe(snapA);
    expect(snapAfterGallery.layout).toBe("gallery");
    const countAfterGallery = viewNotifications;

    // Inject a stale revision 0 push -> MUST be ignored without overwriting gallery layout
    listenerRef.current?.({
      type: "snapshot",
      domain: "view",
      revision: 0,
      generation: 1,
      snapshot: { ...snapA, layout: "column" },
    });
    expect(client.viewStore.getSnapshot()).toBe(snapAfterGallery);
    expect(client.viewStore.getSnapshot().layout).toBe("gallery");
    expect(viewNotifications).toBe(countAfterGallery);

    // Open editor, close it, reopen it, and switch views cleanly (monotonic session epochs!)
    const editor1 = await client.openViewEditor("recent_imports");
    expect(editor1.permissions.can_publish_mounts).toBe(false);
    expect(harness.openedViewEditors[0]?.canPublishMounts).toBe(false);

    await client.closeViewEditor();
    expect(client.viewEditorStore.getSnapshot()).toBeNull();

    const editor2 = await client.openViewEditor("recent_imports");
    expect(editor2.permissions.can_publish_mounts).toBe(false);
    expect(client.viewEditorStore.getSnapshot()).not.toBeNull();

    // Open a replacement View whose Rust session restarts at generation 1 / revision 1
    await client.openView("rated");
    expect(client.viewStore.getSnapshot().view_id).toBe("rated");
    expect(client.viewStore.getSnapshot().rows).toHaveLength(1);

    // Deterministic idempotent close drains every session + closes WASM runtime
    const [report1, report2] = await Promise.all([client.close(), client.close()]);
    expect(report1).toBe(report2);
    expect(report1.clean).toBe(true);
    expect(report1.wasmClosed).toBe(true);
    expect(report1.errors).toEqual([]);
    expect(harness.wasmCloseCalls).toBe(1);
    expect(harness.closedSessions).toContain("view_editor");
    expect(harness.closedSessions).toContain("inspector");
    expect(harness.closedSessions).toContain("action_center");
    expect(harness.closedSessions).toContain("connection");
    expect(harness.closedSessions).toContain("app");
    expect(harness.closedSessions).toContain("library:beginClose");
    expect(harness.closedSessions).toContain("library:close");

    // Post-close requests MUST fail cleanly and NEVER resurrect WASM
    const openCallsBefore = harness.openCalls;
    await expect(
      client.connectOpfsLocal({ workspaceId: "ws-opfs", storageKey: "opfs-test-key" }),
    ).rejects.toBeInstanceOf(WorkerRpcError);
    expect(harness.openCalls).toBe(openCallsBefore);

    unsubView();
  });
});

// ---------------------------------------------------------------------------
// 3. Explicit OPFS Local vs HTTPS Remote vs Read-Only vs Disconnected/Unauthorized
// ---------------------------------------------------------------------------

describe("Explicit OPFS Local vs HTTPS Remote capability gating", () => {
  const baseConnected: ConnectionSnapshot = {
    node_id: "web-worker",
    workspace_id: "ws-1",
    route_generation: "2",
    phase: "connected",
    capabilities: {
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

  it("enforces OPFS Local capabilities (no fabricated sync status until real sync_commits, disabled mounts & local daemon)", () => {
    const unpaired = resolveWebCapabilities({
      mode: "opfs_local",
      connection: baseConnected,
      hasPairedRemote: false,
    });
    expect(unpaired.capabilities.local_library).toBe(true);
    expect(unpaired.capabilities.search_ready).toBe(true);
    expect(unpaired.capabilities.local_management).toBe(false);
    expect(unpaired.rateWork.allowed).toBe(true);
    expect(unpaired.editView.allowed).toBe(true);
    // P1 #16: Never fabricate LocalSaved when sync_commits is empty.
    expect(unpaired.syncWriteStatus).toBeNull();
    expect(unpaired.publishMounts).toEqual({
      allowed: false,
      reason: WEB_CAPABILITY_REASONS.OPFS_MOUNT_PUBLISH,
    });
    expect(unpaired.localManagement).toEqual({
      allowed: false,
      reason: WEB_CAPABILITY_REASONS.OPFS_LOCAL_MANAGEMENT,
    });
    expect(unpaired.activity).toEqual({
      allowed: false,
      reason: WEB_CAPABILITY_REASONS.OPFS_ACTIVITY_UNAVAILABLE,
    });
    expect(unpaired.activityAvailable).toBe(false);

    const withLocalSavedCommit = resolveWebCapabilities({
      mode: "opfs_local",
      connection: {
        ...baseConnected,
        sync_commits: {
          "commit-1": {
            commit_id: "commit-1",
            state: { state: "local_saved", local_version: [{ peer_id: U64_MAX_PEER_ID, counter: 1 }] },
            updated_at_ms: 1000,
          },
        },
      },
      hasPairedRemote: false,
    });
    expect(withLocalSavedCommit.syncWriteStatus).toBe("LocalSaved");

    const pairedNoCommits = resolveWebCapabilities({
      mode: "opfs_local",
      connection: baseConnected,
      hasPairedRemote: true,
    });
    expect(pairedNoCommits.syncWriteStatus).toBeNull();
    expect(pairedNoCommits.remoteMedia.allowed).toBe(true);

    const pairedWithPendingCommit = resolveWebCapabilities({
      mode: "opfs_local",
      connection: {
        ...baseConnected,
        sync_commits: {
          "commit-2": {
            commit_id: "commit-2",
            state: { state: "pending_sync", local_version: [{ peer_id: U64_MAX_PEER_ID, counter: 2 }] },
            updated_at_ms: 2000,
          },
        },
      },
      hasPairedRemote: true,
    });
    expect(pairedWithPendingCommit.syncWriteStatus).toBe("PendingSync");
  });

  it("enforces HTTPS Remote writable vs read-only vs management-authorized gating", () => {
    const writableNoMgmt = resolveWebCapabilities({
      mode: "https_remote",
      connection: baseConnected,
      remoteWritable: true,
      remoteManagementAuthorized: false,
    });
    expect(writableNoMgmt.capabilities.remote_media).toBe(true);
    expect(writableNoMgmt.capabilities.local_library).toBe(false);
    expect(writableNoMgmt.capabilities.remote_management).toBe(false);
    expect(writableNoMgmt.rateWork.allowed).toBe(true);
    expect(writableNoMgmt.publishMounts).toEqual({
      allowed: false,
      reason: WEB_CAPABILITY_REASONS.REMOTE_MOUNT_PUBLISH,
    });
    expect(writableNoMgmt.remoteManagement.allowed).toBe(false);
    expect(writableNoMgmt.jobControls.allowed).toBe(false);
    expect(writableNoMgmt.activity).toEqual({
      allowed: false,
      reason: WEB_CAPABILITY_REASONS.ACTIVITY_UNAVAILABLE,
    });

    const readOnlyNoMgmt = resolveWebCapabilities({
      mode: "https_remote",
      connection: baseConnected,
      remoteWritable: false,
      remoteManagementAuthorized: false,
      activityBackendAvailable: false,
    });
    expect(readOnlyNoMgmt.activity).toEqual({
      allowed: false,
      reason: WEB_CAPABILITY_REASONS.REMOTE_READONLY_ACTIVITY,
    });
    expect(readOnlyNoMgmt.jobControls.allowed).toBe(false);

    const readOnlyRemote = resolveWebCapabilities({
      mode: "https_remote",
      connection: baseConnected,
      remoteWritable: false,
      remoteManagementAuthorized: true,
      activityBackendAvailable: true,
    });
    expect(readOnlyRemote.rateWork).toEqual({
      allowed: false,
      reason: WEB_CAPABILITY_REASONS.REMOTE_READONLY_WRITE,
    });
    expect(readOnlyRemote.editView).toEqual({
      allowed: false,
      reason: WEB_CAPABILITY_REASONS.REMOTE_READONLY_WRITE,
    });
    expect(readOnlyRemote.offlineLocalWrite).toEqual({
      allowed: false,
      reason: WEB_CAPABILITY_REASONS.REMOTE_READONLY_WRITE,
    });
    expect(readOnlyRemote.remoteManagement.allowed).toBe(true);
    expect(readOnlyRemote.jobControls).toEqual({
      allowed: false,
      reason: WEB_CAPABILITY_REASONS.REMOTE_READONLY_WRITE,
    });
    expect(readOnlyRemote.activity.allowed).toBe(true);
    expect(readOnlyRemote.activityAvailable).toBe(true);

    const serverDeniedMgmt = resolveWebCapabilities({
      mode: "https_remote",
      connection: {
        ...baseConnected,
        capabilities: { ...baseConnected.capabilities, remote_management: false },
      },
      remoteWritable: true,
      remoteManagementAuthorized: true,
      activityBackendAvailable: false,
    });
    expect(serverDeniedMgmt.remoteManagement.allowed).toBe(false);
    expect(serverDeniedMgmt.jobControls.allowed).toBe(false);
    expect(serverDeniedMgmt.activity.allowed).toBe(false);
  });

  it("immediately disables actions and clears revoked snapshots on disconnect and unauthorized revocation", async () => {
    const harness = createFakeWorkerBackend();
    const { transport } = createInMemoryWorkerTransport(harness.backend);
    const client = new TroveUiWorkerClient(transport);

    await client.connectHttpsRemote({
      workspaceId: "ws-remote",
      url: "https://nas.example.test",
      token: "token-1",
      writable: false,
      managementAuthorized: false,
    });

    // Worker enforces read-only remote write rejection directly too
    await expect(client.rateWork("work-1", 4)).rejects.toThrow(
      WEB_CAPABILITY_REASONS.REMOTE_READONLY_WRITE,
    );
    await expect(client.openViewEditor("recent_imports")).rejects.toThrow(
      WEB_CAPABILITY_REASONS.REMOTE_READONLY_WRITE,
    );

    // Revoke credentials -> snapshots MUST clear immediately & status badge becomes Unauthorized
    await client.disconnect("unauthorized", "Token revoked");
    expect(client.connectionStore.getSnapshot().phase).toBe("unauthorized");
    expect(client.statusStore.getSnapshot().capabilities.statusBadge).toBe("Unauthorized");
    expect(client.statusStore.getSnapshot().capabilities.rateWork.allowed).toBe(false);
    expect(client.statusStore.getSnapshot().capabilities.playback.allowed).toBe(false);
    expect(client.statusStore.getSnapshot().capabilities.search.allowed).toBe(false);
    expect(client.viewStore.getSnapshot().rows).toHaveLength(0);
    expect(client.viewStore.getSnapshot().phase).toEqual({ phase: "permission_denied" });
    expect(client.inspectorStore.getSnapshot().detail).toBeNull();
    expect(client.viewEditorStore.getSnapshot()).toBeNull();
    expect(client.activityStore.getSnapshot().jobs).toHaveLength(0);

    await client.close();
  });
});

// ---------------------------------------------------------------------------
// 4. WebWorkspaceView React 18 Integration with @trove/panels & Lossless u64 Undo
// ---------------------------------------------------------------------------

describe("WebWorkspaceView integration with @trove/panels", () => {
  it("renders RatingWorkspacePanel, ViewEditorPanel, JobsActivityPanel, rates 1..5 / Clear / Undo with lossless u64::MAX peer_id, and opens media", async () => {
    const harness = createFakeWorkerBackend({ initialRating100: 60 });
    const { transport } = createInMemoryWorkerTransport(harness.backend);
    const client = new TroveUiWorkerClient(transport);

    await client.connectOpfsLocal({
      workspaceId: "ws-opfs",
      storageKey: "opfs-ui-test",
      hasPairedRemote: true,
    });

    const openedMediaRows: ViewRow[] = [];
    const render = mountReact(
      <WebWorkspaceView
        client={client}
        onOpenMediaRow={(row) => { openedMediaRows.push(row); }}
      />,
    );

    try {
      // OPFS Local paired with empty sync_commits shows Connected (no fabricated PendingSync!)
      expect(render.container.querySelector('[data-status="Connected"]')).not.toBeNull();
      expect(render.container.querySelector('[data-status="PendingSync"]')).toBeNull();
      expect(render.container.querySelector('[data-status="RemoteConfirmed"]')).toBeNull();

      const publishMountBtn = render.container.querySelector('[data-testid="web-cap-publish-mount"]');
      expect(publishMountBtn?.disabled).toBe(true);
      expect(publishMountBtn?.getAttribute("data-disabled-reason")).toBe(
        WEB_CAPABILITY_REASONS.OPFS_MOUNT_PUBLISH,
      );

      const localDaemonBtn = render.container.querySelector('[data-testid="web-cap-local-management"]');
      expect(localDaemonBtn?.disabled).toBe(true);
      expect(localDaemonBtn?.getAttribute("data-disabled-reason")).toBe(
        WEB_CAPABILITY_REASONS.OPFS_LOCAL_MANAGEMENT,
      );

      // Expand pane-local Inspector and rate 5 stars -> lossless u64::MAX peer_id preserved!
      const inspToggle = render.container.querySelector('[data-testid="pane-inspector-toggle-pane-1"]');
      expect(inspToggle).not.toBeNull();
      await act(async () => {
        fireEvent(inspToggle!, "click");
        await flushMicrotasks();
      });

      const star5 = render.container.querySelector('button[data-star="5"]');
      expect(star5).not.toBeNull();
      expect(star5?.disabled).toBe(false);
      await act(async () => {
        fireEvent(star5!, "click");
        await flushMicrotasks();
      });

      const rateAction = harness.dispatchedActions.find(
        (action) => action.kind === "rate_work" && action.input.kind === "stars",
      );
      expect(rateAction).toBeDefined();
      if (rateAction?.kind === "rate_work") {
        expect(rateAction.input).toEqual({ kind: "stars", stars: 5 });
        expect(rateAction.expected_version).toEqual([{ peer_id: U64_MAX_PEER_ID, counter: 41 }]);
      }

      // ActionBarPanel displays Undo toast; clicking Undo sends lossless u64::MAX peer_id!
      const undoButton = render.container.querySelector('[data-testid="rating-undo-button"]');
      expect(undoButton).not.toBeNull();
      await act(async () => {
        fireEvent(undoButton!, "click");
        await flushMicrotasks();
      });

      const undoAction = harness.dispatchedActions.find(
        (action) => action.kind === "dispatch_undo",
      );
      expect(undoAction).toBeDefined();
      if (undoAction?.kind === "dispatch_undo") {
        expect(undoAction.undo_token.confirmed_version).toEqual([
          { peer_id: U64_MAX_PEER_ID, counter: 42 },
        ]);
        expect(undoAction.undo_token.restore_rating100).toBe(60);
      }

      // Clear rating (0 -> delete property)
      const clearBtn = render.container.querySelector('button[data-rating-clear="true"]');
      expect(clearBtn).not.toBeNull();
      await act(async () => {
        fireEvent(clearBtn!, "click");
        await flushMicrotasks();
      });

      const clearAction = harness.dispatchedActions.find(
        (action) => action.kind === "rate_work" && action.input.kind === "clear",
      );
      expect(clearAction).toBeDefined();
      if (clearAction?.kind === "rate_work") {
        expect(clearAction.expected_version).toEqual([{ peer_id: U64_MAX_PEER_ID, counter: 43 }]);
      }

      // Open ViewEditorPanel and verify mount publication is explicitly capability-disabled
      const editViewBtn = render.container.querySelector('[data-testid="view-edit-button"]');
      expect(editViewBtn).not.toBeNull();
      await act(async () => {
        fireEvent(editViewBtn!, "click");
        await flushMicrotasks();
      });
      expect(render.container.querySelector('[data-testid="view-editor-panel"]')).not.toBeNull();
      const editorMountToggle = render.container.querySelector(
        '[data-testid="editor-mount-publish-toggle"]',
      );
      expect(editorMountToggle?.disabled).toBe(true);

      // Open Activity via WorkspaceShell sidebar fixed entry
      const jobsNav = render.container.querySelector('[data-testid="sidebar-fixed-jobs"]');
      expect(jobsNav).not.toBeNull();
      await act(async () => {
        fireEvent(jobsNav!, "click");
        await flushMicrotasks();
      });

      // OPFS cannot authorize management or expose job data.
      expect(render.container.querySelector('[data-testid="jobs-activity-unavailable"]')).not.toBeNull();
      expect(render.container.querySelector('[data-testid="activity-refresh-button"]')?.disabled).toBe(true);
      expect(client.activityStore.getSnapshot().jobs).toHaveLength(0);

      // Open media via Play Selected button -> forwards row to media stage
      const playSelectedBtn = render.container.querySelector('[data-testid="web-cap-playback"]');
      expect(playSelectedBtn?.disabled).toBe(false);
      await act(async () => {
        fireEvent(playSelectedBtn!, "click");
        await flushMicrotasks();
      });
      expect(openedMediaRows).toHaveLength(1);
      expect(openedMediaRows[0]?.work_id).toBe("work-1");

      // The same panel exposes expandable targets after management authorization.
      await act(async () => {
        await client.connectHttpsRemote({
          workspaceId: "ws-jobs", url: "https://nas.example.test", token: "jobs-token",
          writable: true, managementAuthorized: true,
        });
        await flushMicrotasks();
      });
      const jobsNavAfter = render.container.querySelector('[data-testid="sidebar-fixed-jobs"]');
      expect(jobsNavAfter).not.toBeNull();
      await act(async () => {
        fireEvent(jobsNavAfter!, "click");
        await flushMicrotasks();
      });
      expect(render.container.querySelector('[data-testid="jobs-activity-panel"]')).not.toBeNull();
      const expandJobBtn = render.container.querySelector('[data-testid="progress-expand-toggle"]');
      expect(expandJobBtn).not.toBeNull();
      await act(async () => {
        fireEvent(expandJobBtn!, "click");
        await flushMicrotasks();
      });
      expect(render.container.textContent).toContain("clip-a.mp4");

      // Switch to read-only HTTPS remote -> rating controls become disabled with exact reason
      await act(async () => {
        await client.connectHttpsRemote({
          workspaceId: "ws-remote",
          url: "https://nas.example.test",
          token: "ro-token",
          writable: false,
          managementAuthorized: false,
        });
        await flushMicrotasks();
      });

      const roReason = render.container.querySelector('[data-testid="workspace-readonly-reason"]');
      expect(roReason?.textContent).toBe(WEB_CAPABILITY_REASONS.REMOTE_READONLY_WRITE);
      const roInspToggle = render.container.querySelector('[data-testid="pane-inspector-toggle-pane-1"]');
      expect(roInspToggle).not.toBeNull();
      await act(async () => {
        fireEvent(roInspToggle!, "click");
        await flushMicrotasks();
      });
      const star1ReadOnly = render.container.querySelector('button[data-star="1"]');
      expect(star1ReadOnly?.disabled).toBe(true);
      const remoteMountBtn = render.container.querySelector('[data-testid="web-cap-publish-mount"]');
      expect(remoteMountBtn?.getAttribute("data-disabled-reason")).toBe(
        WEB_CAPABILITY_REASONS.REMOTE_MOUNT_PUBLISH,
      );
    } finally {
      render.cleanup();
      await client.close();
    }
  });
});

// ---------------------------------------------------------------------------
// 5. Real createWasmWorkerBackend Live Activity Wiring & Honest Capability Modes
// ---------------------------------------------------------------------------

describe("Real createWasmWorkerBackend live activity plumbing & OPFS vs HTTPS honesty", () => {
  it("establishes management authorization from initial remote_management=false via Rust TroveUiActivity and surfaces explicit unavailable states in OPFS & read-only modes", async () => {
    const requests: Array<{
      readonly url: string;
      readonly headers: Record<string, string>;
      readonly method: string;
    }> = [];
    const authCalls: Array<{
      readonly localManagement: boolean;
      readonly remoteManagement: boolean;
      readonly managementNodeId: string | null;
    }> = [];
    let currentJobState = "running";
    const watch: { controller: ReadableStreamDefaultController<Uint8Array> | null } = { controller: null };

    const fetchImpl: typeof fetch = async (input, init) => {
      const url = typeof input === "string" ? input : input instanceof URL ? input.toString() : input.url;
      const headersRecord: Record<string, string> = {};
      if (init?.headers && typeof init.headers === "object" && !Array.isArray(init.headers)) {
        for (const [k, v] of Object.entries(init.headers as Record<string, string>)) {
          headersRecord[k.toLowerCase()] = v;
        }
      }
      const rpcMethod = url.split("/").pop() ?? "";
      requests.push({ url, headers: headersRecord, method: rpcMethod });

      if (rpcMethod === "ListJobs") {
        // Real `management.proto` `Job` fields including server-authoritative `canPause`/`canResume`
        return new Response(
          JSON.stringify({
            jobs: [
              {
                commandId: "job-real-1",
                sourceId: "feed:1",
                workspaceId: "ws-remote",
                providerId: "media-sync",
                state: currentJobState,
                attempt: 1,
                revision: 4,
                knownBytes: "419430400",
                bytesDoneTotal: "104857600",
                targets: 2,
                publishedFiles: 0,
                canPause: currentJobState === "running" || currentJobState === "pending",
                canResume: currentJobState === "paused",
              },
            ],
          }),
          { status: 200, headers: { "Content-Type": "application/json" } },
        );
      }

      if (rpcMethod === "WatchJobProgress") {
        const stream = new ReadableStream<Uint8Array>({
          start(controller) {
            watch.controller = controller;
            if (currentJobState !== "running") return;
            controller.enqueue(
              encodeConnectJsonFrame({
                observationStatus: "PROGRESS_OBSERVATION_STATUS_LIVE",
                state: "TASK_STATE_RUNNING",
                phase: "TASK_PHASE_SOURCE_DOWNLOAD",
                attempt: 1,
                generation: 2,
                sequence: 1,
                observationId: "obs-real-1",
                bytesDoneTotal: "104857600",
                bytesTotal: "419430400",
                totalKind: "TASK_TOTAL_KIND_EXACT",
                exactPercent: 25,
                percent: 25,
                ratePerSec: 12 * 1024 * 1024,
                etaSeconds: 25,
                waitingReason: "PROGRESS_WAITING_REASON_NONE",
                targetsKnown: 2,
                targetsDone: 0,
                targetsFinal: true,
                sampledAtMs: 1700000001000,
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
                  },
                ],
                activeTargets: [
                  {
                    targetKey: "t-a",
                    attempt: 1,
                    generation: 2,
                    sequence: 1,
                    observationId: "obs-real-1",
                    stage: {
                      phase: "TASK_PHASE_SOURCE_DOWNLOAD",
                      unit: "TASK_UNIT_BYTES",
                      completed: "52428800",
                      total: "209715200",
                      totalKind: "TASK_TOTAL_KIND_EXACT",
                      percent: 25,
                    },
                    totalKind: "TASK_TOTAL_KIND_EXACT",
                    ratePerSec: 12 * 1024 * 1024,
                    etaSeconds: 13,
                    waitingReason: "PROGRESS_WAITING_REASON_NONE",
                  },
                ],
              }),
            );
          },
          cancel() {
            watch.controller = null;
          },
        });
        return new Response(stream, {
          status: 200,
          headers: { "Content-Type": "application/connect+json" },
        });
      }

      if (rpcMethod === "PauseJob") {
        currentJobState = "paused";
        return new Response(
          JSON.stringify({
            commandId: "job-real-1",
            sourceId: "feed:1",
            workspaceId: "ws-remote",
            providerId: "media-sync",
            state: "paused",
            pausedByUser: true,
            attempt: 1,
            revision: 5,
            knownBytes: "419430400",
            bytesDoneTotal: "104857600",
            targets: 2,
            canPause: false,
            canResume: true,
          }),
          { status: 200, headers: { "Content-Type": "application/json" } },
        );
      }

      if (rpcMethod === "ResumeJob") {
        currentJobState = "pending";
        return new Response(
          JSON.stringify({
            commandId: "job-real-1",
            sourceId: "feed:1",
            workspaceId: "ws-remote",
            providerId: "media-sync",
            state: "pending",
            pausedByUser: false,
            attempt: 1,
            revision: 6,
            knownBytes: "419430400",
            bytesDoneTotal: "104857600",
            targets: 2,
            canPause: true,
            canResume: false,
          }),
          { status: 200, headers: { "Content-Type": "application/json" } },
        );
      }

      return new Response(JSON.stringify({ targets: [] }), {
        status: 200,
        headers: { "Content-Type": "application/json" },
      });
    };

    const buildRealishApp = async (mode: "opfs_local" | "https_remote", workspaceId: string) => {
      // Real Rust ConnectionSession starts with `remote_management: false`!
      const connCtrl = createRustConnectionController({
        mode,
        workspaceId,
        initialRemoteManagement: false,
      });
      const fakeHarness = createFakeWorkerBackend({ connection: connCtrl.handle });
      const bundle = await fakeHarness.backend.openLibrary(
        mode === "opfs_local"
          ? { mode: "opfs_local", workspaceId, storageKey: "opfs-key" }
          : { mode: "https_remote", workspaceId, url: "https://nas.example.test", token: "tok" },
      );
      const app: import("../src/worker/runtime.ts").WorkerUiAppHandle = {
        ...bundle.app,
        setManagementAuthorization: async (localMgmt, remoteMgmt, mgmtNodeId) => {
          authCalls.push({ localManagement: localMgmt, remoteManagement: remoteMgmt, managementNodeId: mgmtNodeId });
          return connCtrl.setManagementAuthorization(localMgmt, remoteMgmt, mgmtNodeId);
        },
        openActivity: (mgmtNodeId, canControlJobs) =>
          createTestRustActivitySession({
            nodeId: mgmtNodeId ?? "web-worker",
            workspaceId,
            canControlJobs: Boolean(canControlJobs),
          }).handle,
      };
      return {
        ...bundle.library,
        __app: app,
      } as unknown as import("../src/worker/runtime.ts").WorkerLibraryHandle;
    };

    const wasmApi: GeneratedWasmApiLike = {
      LibraryRangeIoError: Error as unknown as GeneratedWasmApiLike["LibraryRangeIoError"],
      TroveLibrary: {
        openOpfs: async (_storageKey, workspaceId) => buildRealishApp("opfs_local", workspaceId),
        openPeer: async (workspaceId) => buildRealishApp("https_remote", workspaceId),
        openLoopback: async (workspaceId) => buildRealishApp("https_remote", workspaceId),
      },
      TroveUiApp: {
        fromLibrary: (library) =>
          (library as unknown as { __app: import("../src/worker/runtime.ts").WorkerUiAppHandle }).__app,
      },
    };

    const bindingsBridge: WorkerBindingsBridge = {
      init: async () => ({ api: wasmApi }),
      releaseReference: () => {},
      isCancelledError: () => false,
      close: async () => {},
    };

    const realBackend = createWasmWorkerBackend(bindingsBridge, {
      detectOpfs: async () => true,
      fetchImpl,
      activityStalenessCheckIntervalMs: 0,
    });
    const { transport } = createInMemoryWorkerTransport(realBackend);
    const client = new TroveUiWorkerClient(transport);

    const render = mountReact(<WebWorkspaceView client={client} />);
    try {
      // 1. Connect via management-authorized HTTPS remote (initial remote_management=false -> verified -> setManagementAuthorization -> Rust TroveUiActivity!)
      await act(async () => {
        await client.connectHttpsRemote({
          workspaceId: "ws-remote",
          url: "https://nas.example.test",
          token: "lib-bearer-secret",
          managementToken: "mgmt-header-secret",
          writable: true,
          managementAuthorized: true,
        });
        await flushMicrotasks(24);
      });

      expect(authCalls).toEqual([
        { localManagement: false, remoteManagement: true, managementNodeId: "web-worker" },
      ]);
      expect(client.connectionStore.getSnapshot().capabilities.remote_management).toBe(true);
      expect(requests.some((r) => r.method === "ListJobs")).toBe(true);
      expect(requests.some((r) => r.method === "WatchJobProgress")).toBe(true);
      const listReq = requests.find((r) => r.method === "ListJobs")!;
      expect(listReq.headers.authorization).toBe("Bearer lib-bearer-secret");
      expect(listReq.headers["x-trove-management"]).toBe("mgmt-header-secret");

      // Open Activity fixed sidebar view to inspect live JobsActivityPanel
      const openActivityTab = async () => {
        const jobsNav = render.container.querySelector('[data-testid="sidebar-fixed-jobs"]');
        expect(jobsNav).not.toBeNull();
        await act(async () => {
          fireEvent(jobsNav!, "click");
          await flushMicrotasks(12);
        });
      };
      await openActivityTab();

      // Live progress + stage meter flowed from Rust TroveUiActivity directly into JobsActivityPanel
      expect(render.container.querySelector('[data-testid="jobs-activity-unavailable"]')).toBeNull();
      expect(render.container.textContent).toContain("media-sync (job-real-1)");
      expect(render.container.textContent).toContain("25%");
      expect(render.container.textContent).toContain("12.0 MiB/s");
      expect(render.container.textContent).toContain("25s");
      expect(render.container.querySelectorAll('[data-testid="progress-stage-meter"]')).toHaveLength(1);

      // Pause & Resume via UI buttons hit real PauseJob / ResumeJob RPCs through Rust pending_work
      const pauseBtn = render.container.querySelector('[data-testid="progress-action-pause"]');
      expect(pauseBtn).not.toBeNull();
      await act(async () => {
        fireEvent(pauseBtn!, "click");
        await flushMicrotasks(24);
      });
      expect(requests.some((r) => r.method === "PauseJob")).toBe(true);
      expect(client.activityStore.getSnapshot().jobs[0]?.progress.state).toBe("paused");
      expect(render.container.querySelector('[data-testid="progress-action-pause"]')).toBeNull();

      const resumeBtn = render.container.querySelector('[data-testid="progress-action-resume"]');
      expect(resumeBtn).not.toBeNull();
      await act(async () => {
        fireEvent(resumeBtn!, "click");
        await flushMicrotasks(24);
      });
      expect(requests.some((r) => r.method === "ResumeJob")).toBe(true);
      expect(client.activityStore.getSnapshot().jobs[0]?.progress.state).toBe("pending");

      // 2. Switch to OPFS-local -> real backend sets activityExecutor=null -> explicit OPFS unavailable state!
      const reqCountBeforeOpfs = requests.length;
      await act(async () => {
        await client.connectOpfsLocal({
          workspaceId: "ws-opfs",
          storageKey: "opfs-real-key",
          create: true,
        });
        await flushMicrotasks(12);
      });
      expect(requests.length).toBe(reqCountBeforeOpfs);
      await openActivityTab();
      const opfsUnavail = render.container.querySelector('[data-testid="jobs-activity-unavailable"]');
      expect(opfsUnavail).not.toBeNull();
      expect(opfsUnavail?.getAttribute("data-unavailable-reason-code")).toBe("opfs_local_only");
      expect(render.container.querySelector('[data-testid="activity-unavailable-notice"]')?.textContent).toBe(
        WEB_CAPABILITY_REASONS.OPFS_ACTIVITY_UNAVAILABLE,
      );
      expect(render.container.querySelector('[data-testid="activity-refresh-button"]')?.disabled).toBe(true);
      expect(render.container.textContent).not.toContain("No jobs yet");

      // 3. Switch to read-only HTTPS remote without management -> explicit read-only unavailable state, ZERO RPCs!
      await act(async () => {
        await client.connectHttpsRemote({
          workspaceId: "ws-remote",
          url: "https://nas.example.test",
          token: "ro-bearer",
          writable: false,
          managementAuthorized: false,
        });
        await flushMicrotasks(12);
      });
      expect(requests.length).toBe(reqCountBeforeOpfs);
      await openActivityTab();
      const roUnavail = render.container.querySelector('[data-testid="jobs-activity-unavailable"]');
      expect(roUnavail).not.toBeNull();
      expect(roUnavail?.getAttribute("data-unavailable-reason-code")).toBe("read_only_no_management");
      expect(render.container.querySelector('[data-testid="activity-unavailable-notice"]')?.textContent).toBe(
        WEB_CAPABILITY_REASONS.REMOTE_READONLY_ACTIVITY,
      );
      expect(render.container.querySelector('[data-testid="activity-refresh-button"]')?.disabled).toBe(true);
    } finally {
      try {
        watch.controller?.close();
      } catch {
        // Ignore already-closed test stream
      }
      render.cleanup();
      await client.close();
    }
  });
});
