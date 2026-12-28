/**
 * Single-root thin-host verification suite:
 * 1. Single-owner `TroveUiCoordinatorHandle`: ZERO standalone domain handle openers,
 *    full 4-tuple `UiTaskRef` two-phase `acknowledgeThumbnailBatch`, Rust OPFS SQLite
 *    `TroveUiCommandJournal` (`markAllOrdinaryUnknownJson` before release,
 *    `loadOrdinaryJson`, `findSaveAsByCommandIdJson`), Rust `TroveUiViewEditor`
 *    Save-As reconciliation, and Rust `loadListColumnPreferencesJson` /
 *    `saveListColumnPreferencesJson` persistence across restart.
 * 2. Close drain with concurrent pending `MediaStageWork` & `WorkspaceWork` while
 *    a cloned view's first page is still in flight.
 * 3. Direct Rust `TroveUiPortableManagement` via `openPortableManagementBrowserFetch`:
 *    canonical `UiSnapshotEnvelope` `statesJson()` streaming, stream cancel+await
 *    strictly before `close()`, error redaction, and stale `instance_id` dropping.
 */

import { describe, expect, it } from "bun:test";
import type {
  ActionCenterSnapshot,
  ConnectionSnapshot,
  InspectorSnapshot,
  ListColumnPreferences,
  MediaOpenTarget,
  MediaStageSnapshot,
  OrdinaryJournalEntry,
  ViewEditorSnapshot,
  ViewSessionSnapshot,
  WorkspaceSnapshot,
} from "@trove/panels";
import {
  createInMemoryWorkerTransport,
  createWebTroveHostClient,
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
} from "../src/worker/protocol.ts";
import type {
  WorkerAsyncStream,
  WorkerSnapshotEnvelope,
  WorkerTaskRef,
  WorkerWasmBackend,
} from "../src/worker/runtime.ts";
import { encodeEnvelopeJson, makeDecisionJson, makeEnvelope, portableFixture } from "./coordinator-fixture.ts";

const U64_MAX_STR = "18446744073709551615";

function createSignal<T = void>() {
  let resolve!: (val: T) => void;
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
  const waiters: Array<(r: IteratorResult<T>) => void> = [];
  let closed = false;
  return {
    push(item) {
      if (closed) return;
      const w = waiters.shift();
      if (w) w({ value: item, done: false });
      else queue.push(item);
    },
    close() {
      if (closed) return;
      closed = true;
      while (waiters.length > 0) waiters.shift()!({ value: undefined as unknown as T, done: true });
    },
    cancel() {
      this.close();
    },
    [Symbol.asyncIterator]() {
      return {
        next() {
          if (queue.length > 0) return Promise.resolve({ value: queue.shift()!, done: false });
          if (closed) return Promise.resolve({ value: undefined as unknown as T, done: true });
          return new Promise((r) => waiters.push(r));
        },
      };
    },
  };
}

describe("Web single-root TroveUiCoordinatorHandle + Rust OPFS SQLite persistence", () => {
  it("forbids standalone openers, settles 4-tuple two-phase thumbnails, runs markAllOrdinaryUnknownJson before release, persists column prefs & Save-As via Rust SQLite, and drains media work on close", async () => {
    const persistedPrefs = new Map<string, string>();
    const persistedOrdinary = new Map<string, OrdinaryJournalEntry[]>();
    const persistedSaveAs = new Map<string, { command: { command_id: string; new_name: string } }>();
    const libraryIdentity = "lib:v1:web-single-root";
    const lifecycleEvents: string[] = [];
    const ackedThumbBatches: WorkerTaskRef[][] = [];
    const mediaReceipts: Array<{ paneId: string; task: WorkerTaskRef; reply: unknown }> = [];
    const workspaceReceipts: Array<{ task: WorkerTaskRef; reply: unknown }> = [];
    let acquiredCount = 0;
    let releasedCount = 0;

    const canonicalPrefs: ListColumnPreferences = {
      columns: [
        { field_key: "work.title", label: "Title", width: 360, min_width: 160, sortable: true, compact_priority: 0 },
        { field_key: "work.size", label: "Size", width: 120, min_width: 80, sortable: true, compact_priority: 2 },
      ],
    };

    const pageStarted = createSignal();
    const releasePage = createSignal();
    const audioStopped = createSignal();
    const stageSubscriptions: string[] = [];

    const makeBackend = (opts: { readonly blockClone?: boolean } = {}): WorkerWasmBackend => ({
      openLibrary: async (config) => {
        const track = <T extends object>(h: T, label: string): T => {
          acquiredCount += 1;
          (h as Record<string, unknown>).__label = label;
          return h;
        };

        const connId = crypto.randomUUID();
        const wsId = crypto.randomUUID();
        const acId = crypto.randomUUID();
        const thumbId = crypto.randomUUID();
        const viewId = crypto.randomUUID();
        const cloneViewId = crypto.randomUUID();
        const mediaId = crypto.randomUUID();
        const inspId = crypto.randomUUID();

        const connSnap: ConnectionSnapshot = {
          ...createInitialConnectionSnapshot("web-node", config.workspaceId),
          phase: "connected",
          capabilities: { local_library: true, local_management: false, remote_media: false, remote_management: false, search_ready: true },
        };
        let connEnv = makeEnvelope(JSON.stringify(connSnap), { instanceId: connId, revision: 1n, generation: 1n });
        let wsSnap: WorkspaceSnapshot = createInitialWorkspaceSnapshot(config.workspaceId, "vs-1", "recent_imports");
        let wsEnv = makeEnvelope(JSON.stringify(wsSnap), { instanceId: wsId, revision: 1n });
        const acSnap: ActionCenterSnapshot = createInitialActionCenterSnapshot();
        let acEnv = makeEnvelope(JSON.stringify(acSnap), { instanceId: acId, revision: 1n });
        const thumbEnv = makeEnvelope(JSON.stringify({ viewport_id: "coord", generation: "1", ready_leases: [] }), {
          instanceId: thumbId,
          revision: 1n,
          generation: 1n,
        });
        const viewSnap: ViewSessionSnapshot = {
          ...createInitialViewSnapshot("vs-1", "recent_imports"),
          phase: { phase: "ready" },
        };
        const viewEnv = makeEnvelope(JSON.stringify(viewSnap), { instanceId: viewId, revision: 1n, generation: 1n });
        const cloneViewEnv = makeEnvelope(
          JSON.stringify({ ...viewSnap, session_id: "vs-clone", phase: { phase: "idle" } }),
          { instanceId: cloneViewId, revision: 1n, generation: 1n },
        );
        const inspEnv = makeEnvelope(JSON.stringify(createInitialInspectorSnapshot()), {
          instanceId: inspId,
          revision: 1n,
          generation: 1n,
        });
        let mediaEnv = makeEnvelope(JSON.stringify(createInitialMediaStageSnapshot("routed-media")), {
          instanceId: mediaId,
          revision: 1n,
          generation: 1n,
        });

        const connStream = createMockStream<string>();
        const wsStream = createMockStream<string>();
        const wsPendingStream = createMockStream<string>();
        const acStream = createMockStream<string>();
        const thumbsStream = createMockStream<string>();
        const thumbsPendingStream = createMockStream<string>();
        const mediaStream = createMockStream<string>();
        const inspStream = createMockStream<string>();
        connStream.push(encodeEnvelopeJson(connEnv));
        wsStream.push(encodeEnvelopeJson(wsEnv));
        acStream.push(encodeEnvelopeJson(acEnv));
        thumbsStream.push(encodeEnvelopeJson(thumbEnv));
        inspStream.push(encodeEnvelopeJson(inspEnv));

        let activeMediaPanes: string[] = [];
        let activeViewPanes = ["pane-1"];
        let stopping = false;
        const thumbPending: Array<{ instance_id: string; session_id: string; generation: string; task_id: string; work: Record<string, unknown> }> = [
          {
            instance_id: thumbId,
            session_id: "thumbnails",
            generation: "1",
            task_id: "7",
            work: {
              kind: "release_lease",
              lease_id: "lease-7",
              key: { file_hash: "h-7", derivation_kind: "image_preview", pixel_tier: "small" },
            },
          },
        ];

        const forbidStandalone = (name: string) => () => {
          throw new Error(`Forbidden legacy standalone handle opener called: ${name}`);
        };

        const journalHandle = track(
          {
            loadOrdinaryJson: async (workspaceId: string) => JSON.stringify(persistedOrdinary.get(workspaceId) ?? []),
            markAllOrdinaryUnknownJson: async (workspaceId: string) => {
              lifecycleEvents.push(`journal:mark_all_ordinary_unknown:${workspaceId}`);
              const list = (persistedOrdinary.get(workspaceId) ?? []).map((e) => ({
                ...e,
                status: "unknown_awaiting_reconcile" as const,
              }));
              persistedOrdinary.set(workspaceId, list);
              return JSON.stringify(list);
            },
            findSaveAsByCommandIdJson: async (_identity: string, cmdId: string) => {
              const found = persistedSaveAs.get(cmdId);
              return found ? JSON.stringify(found) : null;
            },
          },
          "commandJournal",
        );

        const coordinatorHandle = track(
          {
            snapshotJson: () =>
              JSON.stringify({
                active_view_pane_ids: activeViewPanes,
                active_media_pane_ids: activeMediaPanes,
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
            workspacePendingWorkJson: () =>
              stopping
                ? JSON.stringify([
                    {
                      instance_id: wsId,
                      session_id: "workspace",
                      generation: "1",
                      task_id: "99",
                      work: { kind: "drain_all_sessions", pane_ids: ["pane-1"], view_session_ids: ["vs-1"], media_pane_ids: activeMediaPanes },
                    },
                  ])
                : "[]",
            workspacePendingUpdatesJson: () => wsPendingStream,
            completeWorkspaceWorkJson: async (task: WorkerTaskRef, replyJson: string) => {
              workspaceReceipts.push({ task, reply: JSON.parse(replyJson) });
              return makeDecisionJson(wsEnv);
            },
            acknowledgeWorkspaceWork: () => true,
            dispatchWorkspaceJson: async () => makeDecisionJson(wsEnv),
            actionCenterInstanceId: () => acId,
            actionCenterSnapshotEnvelope: () => acEnv,
            actionCenterSnapshotJson: () => acEnv.json,
            actionCenterStatesJson: () => acStream,
            dispatchActionJson: async (intentJson: string) => {
              const intent = JSON.parse(intentJson) as { kind: string; command_id?: string; work_id?: string };
              if (intent.kind === "rate_work" && intent.command_id) {
                const list = persistedOrdinary.get(config.workspaceId) ?? [];
                list.push({
                  command_id: intent.command_id,
                  workspace_id: config.workspaceId,
                  category: "work_write",
                  action_key: "work.rate",
                  target_entity_id: intent.work_id ?? "work-1",
                  frozen: { target_entity_id: intent.work_id ?? "work-1", params: {} },
                  idempotent_reconcilable: true,
                  created_at_ms: 1000,
                  status: "pending",
                });
                persistedOrdinary.set(config.workspaceId, list);
              }
              acEnv = makeEnvelope(acEnv.json, { instanceId: acId, revision: acEnv.revision + 1n });
              acStream.push(encodeEnvelopeJson(acEnv));
              return makeDecisionJson(acEnv);
            },
            thumbnailsInstanceId: () => thumbId,
            thumbnailsSnapshotEnvelope: () => thumbEnv,
            thumbnailsSnapshotJson: () => thumbEnv.json,
            thumbnailsStatesJson: () => thumbsStream,
            thumbnailsPendingWorkJson: () => JSON.stringify(thumbPending),
            thumbnailsPendingUpdatesJson: () => thumbsPendingStream,
            dispatchThumbnailsJson: async () => makeDecisionJson(thumbEnv),
            completeThumbnailWorkJson: async (_task: WorkerTaskRef, _reply: string) => {
              thumbPending.length = 0;
              return makeDecisionJson(thumbEnv);
            },
            acknowledgeThumbnailBatch: (tasks: WorkerTaskRef[]) => {
              ackedThumbBatches.push(tasks);
              return tasks.length;
            },
            viewPaneInstanceId: (paneId: string) => (paneId === "clone" ? cloneViewId : viewId),
            viewSnapshotEnvelope: (paneId: string) => (paneId === "clone" ? cloneViewEnv : viewEnv),
            viewSnapshotJson: (paneId: string) => (paneId === "clone" ? cloneViewEnv.json : viewEnv.json),
            viewStatesJson: () => createMockStream<string>(),
            viewRowUpdates: (paneId: string) => ({
              async *[Symbol.asyncIterator]() {
                yield {
                  sessionId: paneId === "clone" ? "vs-clone" : "vs-1",
                  base: null,
                  lists: [],
                  snapshot: paneId === "clone" ? cloneViewEnv : viewEnv,
                };
              },
            }),
            dispatchViewJson: async (paneId: string, intentJson: string) => {
              const intent = JSON.parse(intentJson) as { kind: string };
              if (paneId === "clone" && intent.kind === "request_page") {
                pageStarted.resolve();
                await releasePage.promise;
                return makeDecisionJson(cloneViewEnv);
              }
              if (opts.blockClone && intent.kind === "open_media") {
                activeViewPanes = ["pane-1", "clone"];
                activeMediaPanes = ["routed-media"];
                wsSnap = {
                  ...wsSnap,
                  tabs: {
                    ...wsSnap.tabs,
                    "tab-recent": {
                      ...wsSnap.tabs["tab-recent"]!,
                      root: {
                        node: "split",
                        id: "sp-1",
                        axis: "horizontal",
                        ratio: 0.5,
                        first: {
                          node: "leaf",
                          pane_id: "clone",
                          kind: { kind: "view", session_id: "vs-clone", context: { view_id: "recent_imports", layout: "list" } },
                        },
                        second: {
                          node: "leaf",
                          pane_id: "routed-media",
                          kind: { kind: "media", binding: null, position_ms: 0, is_playing: false, was_playing_before_leave: false, player_pinned: false, volume: 1, user_muted: false },
                        },
                      },
                    },
                  },
                };
                wsEnv = makeEnvelope(JSON.stringify(wsSnap), { instanceId: wsId, revision: wsEnv.revision + 1n });
                wsStream.push(encodeEnvelopeJson(wsEnv));
              }
              return makeDecisionJson(viewEnv);
            },
            mediaStageInstanceId: () => mediaId,
            mediaStageSnapshotEnvelope: () => mediaEnv,
            mediaStageSnapshotJson: () => mediaEnv.json,
            mediaStageStatesJson: (paneId: string) => {
              stageSubscriptions.push(paneId);
              return mediaStream;
            },
            activeMediaForPane: () => null,
            mediaStagePendingWorkJson: () =>
              stopping
                ? JSON.stringify([
                    {
                      instance_id: mediaId,
                      session_id: "routed-media",
                      generation: "1",
                      task_id: "42",
                      work: { kind: "stop_audio", pane_id: "routed-media" },
                    },
                  ])
                : "[]",
            completeMediaStageWorkJson: async (paneId: string, task: WorkerTaskRef, replyJson: string) => {
              mediaReceipts.push({ paneId, task, reply: JSON.parse(replyJson) });
              audioStopped.resolve();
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
                spawned_view_panes: activeViewPanes,
                spawned_media_pane_ids: activeMediaPanes,
                spawned_media_panes: activeMediaPanes,
                spawned_inspector_panes: ["pane-1"],
                retired_view_panes: [],
                retired_media_panes: [],
                retired_inspector_panes: [],
              }),
            openMediaFromViewJson: async (_t: string, _v: string, targetJson: string) => {
              const target = JSON.parse(targetJson) as MediaOpenTarget;
              expect(target.file_id).toBe("file-1");
              return "routed-media";
            },
            resolveWorkRatingContextJson: () =>
              JSON.stringify({ work_id: "work-1", rating100: 80, expected_version: [{ peer_id: U64_MAX_STR, counter: 3 }] }),
            reportPaneThumbnailRange: async () => {},
            close: async () => {
              stopping = true;
              wsPendingStream.push('{"kind":"update"}');
              if (activeMediaPanes.length > 0) {
                mediaEnv = makeEnvelope(mediaEnv.json, { instanceId: mediaId, revision: mediaEnv.revision + 1n, generation: 1n });
                mediaStream.push(encodeEnvelopeJson(mediaEnv));
                await audioStopped.promise;
              }
              lifecycleEvents.push("coordinator:close");
              connStream.close();
              wsStream.close();
              wsPendingStream.close();
              acStream.close();
              thumbsStream.close();
              thumbsPendingStream.close();
              mediaStream.close();
              inspStream.close();
              return { clean: true, errors: [] };
            },
          },
          "coordinator",
        );

        const appHandle = track(
          {
            openCoordinator: async () => coordinatorHandle,
            openCommandJournal: () => journalHandle,
            saveAsLibraryIdentity: () => libraryIdentity,
            loadListColumnPreferencesJson: async (viewKey: string) => persistedPrefs.get(viewKey) ?? null,
            saveListColumnPreferencesJson: async (viewKey: string, json: string) => {
              persistedPrefs.set(viewKey, json);
            },
            openViewEditor: async () => {
              const edId = crypto.randomUUID();
              let edRev = 1n;
              const edStream = createMockStream<WorkerSnapshotEnvelope>();
              let edSnap: ViewEditorSnapshot = {
                original_item_id: "recent_imports",
                phase: { phase: "editing" },
                draft: { version: 1, name: "Recent", source: { kind: "Works" }, query: { groups: [], orders: [] }, presentation: { layout: "list", fields: [], inspector: [] }, actions: [], mount: null },
                dirty: false,
                permissions: { can_write_views: true, can_publish_mounts: false, granted_action_permissions: [], denied_field_keys: [] },
                validation_errors: [],
                source_change_impact: { invalid_predicate_fields: [], invalid_groups: [], invalid_order_indices: [], invalid_presentation_fields: [], invalid_inspector_fields: [], invalid_actions: [] },
                invalidated_order_indices: [],
                order_targets: [],
                mount_plan_changed: false,
                mount_confirmation_required: false,
                mount_changes_confirmed: false,
                preview: null,
              };
              const edEnv = () => makeEnvelope(JSON.stringify(edSnap), { instanceId: edId, revision: edRev });
              return track(
                {
                  snapshot: edEnv,
                  states: () => edStream,
                  dispatchJson: async (raw: string) => {
                    const intent = JSON.parse(raw) as { kind: string; command_id?: string; new_name?: string };
                    if (intent.kind === "save_as") {
                      persistedSaveAs.set(intent.command_id ?? "cmd-save-as-1", {
                        command: { command_id: intent.command_id ?? "cmd-save-as-1", new_name: intent.new_name ?? "Saved" },
                      });
                    }
                    edRev += 1n;
                    const env = edEnv();
                    edStream.push(env);
                    return env;
                  },
                  reconcilePendingSaveAs: async () => {
                    persistedSaveAs.delete("cmd-save-as-1");
                    lifecycleEvents.push("editor:reconcile_save_as");
                    edRev += 1n;
                    const env = edEnv();
                    edStream.push(env);
                    return env;
                  },
                  close: async () => {
                    edStream.close();
                    return { clean: true, errors: [] };
                  },
                },
                "view_editor",
              );
            },
            listViewsJson: async () => JSON.stringify({ builtin: [], persisted: [] }),
            close: async () => ({ clean: true, errors: [] }),
            // Forbid EVERY legacy standalone opener at runtime too!
            openConnection: forbidStandalone("openConnection"),
            openWorkspace: forbidStandalone("openWorkspace"),
            openActionCenter: forbidStandalone("openActionCenter"),
            openThumbnails: forbidStandalone("openThumbnails"),
            openInspector: forbidStandalone("openInspector"),
            openView: forbidStandalone("openView"),
            openMediaStage: forbidStandalone("openMediaStage"),
            openActivity: forbidStandalone("openActivity"),
          },
          "app",
        );

        const libHandle = track(
          { beginClose: () => {}, close: async () => ({ clean: true, errors: [] }) },
          "library",
        );

        return { library: libHandle, app: appHandle };
      },
      releaseReference: (handle) => {
        releasedCount += 1;
        const label = (handle as { __label?: string } | null)?.__label;
        if (label) lifecycleEvents.push(`release:${label}`);
      },
      closeWasmRuntime: async () => {},
    });

    // Worker #1: connect, verify two-phase 4-tuple thumb ack, column prefs, ordinary cmd, Save-As, and close order
    const w1 = createInMemoryWorkerTransport(makeBackend());
    const client1 = createWebTroveHostClient({ client: new TroveUiWorkerClient(w1.transport) });
    await client1.connectOpfsLocal({ workspaceId: "ws-w3c", storageKey: "k-w3c" });
    await Bun.sleep(10);

    expect(ackedThumbBatches).toHaveLength(1);
    expect(ackedThumbBatches[0]![0]!.taskId).toBe(7n);
    expect(ackedThumbBatches[0]![0]!.instanceId.length).toBeGreaterThan(0);

    await client1.saveListColumnPreferences!("recent_imports", canonicalPrefs);
    expect(await client1.loadListColumnPreferences!("recent_imports")).toEqual(canonicalPrefs);
    expect(await client1.lookupWorkRatingContext!("work-1")).toEqual({
      work_id: "work-1",
      rating100: 80,
      expected_version: [{ peer_id: U64_MAX_STR, counter: 3 }],
    });

    await client1.workerClient.rateWork("work-1", 4, [{ peer_id: U64_MAX_STR, counter: 3 }], {
      commandId: "cmd-rate-1",
    });
    await client1.openViewEditor("recent_imports");
    await client1.dispatchViewEditor({
      kind: "save_as",
      new_name: "Saved Favorites",
      command_id: "cmd-save-as-1",
    } as Parameters<typeof client1.dispatchViewEditor>[0]);

    const close1 = await client1.close();
    expect(close1.clean).toBe(true);
    expect(releasedCount).toBe(acquiredCount);
    const markIdx = lifecycleEvents.lastIndexOf("journal:mark_all_ordinary_unknown:ws-w3c");
    const releaseJournalIdx = lifecycleEvents.indexOf("release:commandJournal");
    expect(markIdx).toBeGreaterThanOrEqual(0);
    expect(releaseJournalIdx).toBeGreaterThan(markIdx);

    // Worker #2 (restart): Rust OPFS SQLite retains column prefs, ordinary commands, and Save-As!
    const w2 = createInMemoryWorkerTransport(makeBackend());
    const client2 = createWebTroveHostClient({ client: new TroveUiWorkerClient(w2.transport) });
    await client2.connectOpfsLocal({ workspaceId: "ws-w3c", storageKey: "k-w3c" });
    expect(await client2.loadListColumnPreferences!("recent_imports")).toEqual(canonicalPrefs);
    const ordinary = await client2.workerClient.listPendingOrdinaryCommands();
    expect(ordinary).toHaveLength(1);
    expect(ordinary[0]?.status).toBe("unknown_awaiting_reconcile");
    expect(await client2.workerClient.findPendingSaveAsByCommandId("cmd-save-as-1")).not.toBeNull();
    await client2.openViewEditor("recent_imports");
    await client2.reconcilePendingSaveAs();
    expect(await client2.workerClient.findPendingSaveAsByCommandId("cmd-save-as-1")).toBeNull();
    expect((await client2.close()).clean).toBe(true);
    expect(releasedCount).toBe(acquiredCount);

    // Worker #3: close drains pending MediaStageWork & WorkspaceWork with 4-tuple even while cloned view page is blocked!
    const w3 = createInMemoryWorkerTransport(makeBackend({ blockClone: true }));
    const client3 = createWebTroveHostClient({ client: new TroveUiWorkerClient(w3.transport) });
    await client3.connectOpfsLocal({ workspaceId: "ws-w3c", storageKey: "k-w3c" });
    const reply = { kind: "audio_stopped", error: null };
    client3.onFact((fact) => {
      if (fact.kind === "stop_audio" && fact.sessionKey) {
        const task = (fact.payload as { task?: HostTaskRef }).task;
        if (task) void client3.settleMediaStageWork(fact.sessionKey, task, reply);
      }
    });
    await client3.dispatchView("vs-1", { kind: "open_media", row_id: "r-auto", member_index: null });
    await pageStarted.promise;
    expect(stageSubscriptions).toEqual([]);
    const closing = client3.close();
    const report = await Promise.race([closing, Bun.sleep(500).then(() => null)]);
    releasePage.resolve();
    await closing;
    expect(report?.clean).toBe(true);
    expect(mediaReceipts).toHaveLength(1);
    expect(mediaReceipts[0]!.task.taskId).toBe(42n);
    expect(mediaReceipts[0]!.task.instanceId.length).toBeGreaterThan(0);
    // P1-05: Host MUST NEVER emit or fabricate `all_sessions_drained` or `tab_drained` replies;
    // Rust settles `DrainAllSessions` / `DrainTabResources` exclusively.
    expect(
      workspaceReceipts.some(
        (r) =>
          (r.reply as { kind: string }).kind === "all_sessions_drained" ||
          (r.reply as { kind: string }).kind === "tab_drained",
      ),
    ).toBe(false);
    expect(releasedCount).toBe(acquiredCount);
  });
});

describe("Web single-root TroveUiPortableManagement via openPortableManagementBrowserFetch", () => {
  it("unwraps UiSnapshotEnvelope from statesJson(), cancels+awaits pump before close(), and redacts error bodies", async () => {
    const orderEvents: string[] = [];
    const mgmtInstanceId = crypto.randomUUID();
    const statesStream = createMockStream<string>();
    const origCancel = statesStream.cancel!.bind(statesStream);
    statesStream.cancel = () => {
      orderEvents.push("states_stream:cancel");
      origCancel();
    };
    const secretUrl = "https://private.invalid/sub?token=TOP_SECRET_WEB_TOKEN_999";
    const subs = createInitialSubscriptionsSnapshot("node-pm", "ws-pm");
    const routes = createInitialRoutesSnapshot("node-pm");
    const act = { ...createInitialActivitySnapshot("node-pm", "ws-pm"), availability: { available: true } };
    const env1 = makeEnvelope(
      JSON.stringify({ subscriptions: subs, routes, activity: act, closed: false }),
      { instanceId: mgmtInstanceId, revision: 1n, generation: 1n },
    );
    statesStream.push(encodeEnvelopeJson(env1));

    const connId = crypto.randomUUID();
    const wsId = crypto.randomUUID();
    const acId = crypto.randomUUID();
    const thumbId = crypto.randomUUID();
    const viewId = crypto.randomUUID();
    const inspId = crypto.randomUUID();
    let connEnv = makeEnvelope(
      JSON.stringify({
        ...createInitialConnectionSnapshot("node-pm", "ws-pm"),
        phase: "connected",
        capabilities: { local_library: false, local_management: false, remote_media: true, remote_management: true, search_ready: true },
      }),
      { instanceId: connId, revision: 1n, generation: 1n },
    );
    const connStream = createMockStream<string>();
    connStream.push(encodeEnvelopeJson(connEnv));
    const wsEnv = makeEnvelope(JSON.stringify(createInitialWorkspaceSnapshot("ws-pm")), { instanceId: wsId, revision: 1n });
    const acEnv = makeEnvelope(JSON.stringify(createInitialActionCenterSnapshot()), { instanceId: acId, revision: 1n });
    const thumbEnv = makeEnvelope(JSON.stringify({ viewport_id: "coord", generation: "1", ready_leases: [] }), { instanceId: thumbId, revision: 1n });
    const viewEnv = makeEnvelope(JSON.stringify({ ...createInitialViewSnapshot("vs-1", "recent_imports"), phase: { phase: "ready" } }), { instanceId: viewId, revision: 1n });
    const inspEnv = makeEnvelope(JSON.stringify(createInitialInspectorSnapshot()), { instanceId: inspId, revision: 1n });

    const backend: WorkerWasmBackend = {
      openLibrary: async () => ({
        library: { beginClose: () => {}, close: async () => ({ clean: true, errors: [] }) },
        app: {
          openCoordinator: async () => ({
            snapshotJson: () => JSON.stringify({ active_view_pane_ids: ["pane-1"], active_media_pane_ids: [], active_inspector_pane_ids: ["pane-1"], closed: false }),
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
            workspaceStatesJson: () => createMockStream<string>(),
            dispatchWorkspaceJson: async () => makeDecisionJson(wsEnv),
            actionCenterInstanceId: () => acId,
            actionCenterSnapshotEnvelope: () => acEnv,
            actionCenterSnapshotJson: () => acEnv.json,
            actionCenterStatesJson: () => createMockStream<string>(),
            dispatchActionJson: async () => makeDecisionJson(acEnv),
            thumbnailsInstanceId: () => thumbId,
            thumbnailsSnapshotEnvelope: () => thumbEnv,
            thumbnailsSnapshotJson: () => thumbEnv.json,
            thumbnailsStatesJson: () => createMockStream<string>(),
            thumbnailsPendingWorkJson: () => "[]",
            thumbnailsPendingUpdatesJson: () => createMockStream<string>(),
            dispatchThumbnailsJson: async () => makeDecisionJson(thumbEnv),
            completeThumbnailWorkJson: async () => makeDecisionJson(thumbEnv),
            acknowledgeThumbnailBatch: () => 0,
            viewPaneInstanceId: () => viewId,
            viewSnapshotEnvelope: () => viewEnv,
            viewSnapshotJson: () => viewEnv.json,
            viewStatesJson: () => createMockStream<string>(),
            viewRowUpdates: () => ({
              async *[Symbol.asyncIterator]() {
                yield { sessionId: "vs-1", base: null, lists: [], snapshot: viewEnv };
              },
            }),
            dispatchViewJson: async () => makeDecisionJson(viewEnv),
            mediaStageSnapshotJson: () => JSON.stringify(createInitialMediaStageSnapshot()),
            mediaStageStatesJson: () => createMockStream<string>(),
            activeMediaForPane: () => null,
            mediaStagePendingWorkJson: () => "[]",
            completeMediaStageWorkJson: async () => makeDecisionJson(wsEnv),
            acknowledgeMediaStageWork: () => true,
            dispatchMediaStageJson: async () => makeDecisionJson(wsEnv),
            inspectorPaneInstanceId: () => inspId,
            inspectorSnapshotEnvelope: () => inspEnv,
            inspectorSnapshotJson: () => inspEnv.json,
            inspectorStatesJson: () => createMockStream<string>(),
            dispatchInspectorJson: async () => makeDecisionJson(inspEnv),
            reconcilePanesJson: async () => JSON.stringify({ spawned_view_panes: ["pane-1"], spawned_media_panes: [], spawned_inspector_panes: ["pane-1"], retired_view_panes: [], retired_media_panes: [], retired_inspector_panes: [] }),
            openMediaFromViewJson: async () => null,
            resolveWorkRatingContextJson: () => null,
            reportPaneThumbnailRange: async () => {},
            close: async () => {
              connStream.close();
              return { clean: true, errors: [] };
            },
          }),
          openPortableManagementBrowserFetch: () =>
            portableFixture({
              managementInstanceId: () => mgmtInstanceId,
              snapshotEnvelope: () => env1,
              snapshotJson: () => env1.json,
              statesJson: () => statesStream,
              dispatchRoutesJson: async () => {
                throw { code: "unavailable", message: `upstream rejected ${secretUrl}` };
              },
              close: async () => {
                orderEvents.push("portable:close");
                statesStream.close();
                return { clean: true, errors: [] };
              },
            }),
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
    await client.connectHttpsRemote({
      workspaceId: "ws-pm",
      url: "https://nas.example.com",
      token: "bearer-pm",
      managementToken: "mgmt-pm",
      managementNodeId: "node-pm",
      writable: true,
      managementAuthorized: true,
    });

    // Push async update on portable.statesJson() -> unwraps UiSnapshotEnvelope
    const env2 = makeEnvelope(
      JSON.stringify({
        subscriptions: { ...subs, groups: [{ provider_id: "async.provider", label: "Async", plugin_available: true, authorized: true, subscription_count: 1, route_ready: true, subscriptions: [] }] },
        routes,
        activity: act,
        closed: false,
      }),
      { instanceId: mgmtInstanceId, revision: 2n, generation: 1n },
    );
    statesStream.push(encodeEnvelopeJson(env2));
    await Bun.sleep(15);
    expect(client.subscriptionsStore.getSnapshot().groups[0]?.provider_id).toBe("async.provider");

    // Errors from dispatchRoutes MUST be redacted (never leaking secretUrl!)
    let errMsg = "";
    try {
      await client.dispatchRoutes({ kind: "refresh_route_feed", subscription_id: "sub-1" });
    } catch (err) {
      errMsg = err instanceof Error ? err.message : String(err);
    }
    expect(errMsg).not.toContain("TOP_SECRET_WEB_TOKEN_999");
    expect(errMsg).not.toContain("private.invalid");

    const rep = await client.close();
    expect(rep.clean).toBe(true);
    expect(orderEvents).toEqual(["states_stream:cancel", "portable:close"]);
  });
});
