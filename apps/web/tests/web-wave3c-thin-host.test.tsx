/**
 * Wave 3C deterministic Web thin-host verification suite:
 * 1. Strict `{ durability: "strict" }` single-transaction IndexedDB CAS `UiStoragePort`
 *    (fails closed when IndexedDB is unavailable — NEVER falls back to volatile Map!).
 * 2. Dual-class Rust `TroveUiCommandJournal` over `UiStoragePort`: restart AND lost-receipt
 *    recovery strictly by original `command_id` for BOTH Save-As AND ordinary commands
 *    (rating / undo / frozen target).
 * 3. `TroveUiCoordinatorHandle` on Web: `openCoordinator`, `reconcilePanes`,
 *    `openMediaFromView`, `lookupWorkRatingContext`, `reportPaneThumbnailRange`,
 *    R3 `acknowledgeThumbnailBatch`, list column preferences persistence across restart,
 *    and R2 `close()` with 0 leaked handles.
 * 4. `TroveUiPortableManagement` on Web: `openPortableManagementWithTransport`
 *    (`"web_worker_bridge"` callback + zero secret leakage) AND R3 host-claim
 *    `openPortableManagement` (`pendingUpdatesJson` / `claimReadyJson` /
 *    `completeWorkJson` / `acknowledgeCancelledBatch` + claim-vs-close race safety).
 */

import { afterEach, describe, expect, it } from "bun:test";
import type {
  ActionCenterSnapshot,
  ConnectionSnapshot,
  InspectorSnapshot,
  MediaOpenTarget,
  ViewEditorSnapshot,
  ViewSessionSnapshot,
  WorkspaceSnapshot,
} from "@trove/panels";
import {
  createBrowserCommandJournalStorage,
  createBrowserOpaqueLedgerStorage,
  createMemoryUiStoragePort,
  createStrictIndexedDbUiStoragePort,
  OpaqueLedgerStorageError,
  type RustCommandJournalHandle,
  type WebUiStoragePort,
} from "../src/worker/command-journal.ts";
import {
  createInMemoryWorkerTransport,
  createWebTroveHostClient,
  TroveUiWorkerClient,
} from "../src/worker/client.ts";
import {
  createWebManagementOpsExecutor,
  type WebUiManagementTransportCallback,
  type WorkerPortableManagementHandle,
} from "../src/worker/management-bridge.ts";
import type {
  WorkerAsyncStream,
  WorkerSessionHandle,
  WorkerSnapshotEnvelope,
  WorkerWasmBackend,
} from "../src/worker/runtime.ts";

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
    push(item: T) {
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
        next(): Promise<IteratorResult<T>> {
          if (queue.length > 0) return Promise.resolve({ value: queue.shift()!, done: false });
          if (closed) return Promise.resolve({ value: undefined as unknown as T, done: true });
          return new Promise((resolve) => waiters.push(resolve));
        },
      };
    },
  };
}

/** Faithful synchronous-schedule mock IndexedDB verifying `{ durability: "strict" }` & single-tx CAS. */
function createMockIndexedDb(backing = new Map<string, unknown>()) {
  const observedDurabilities: Array<string | undefined> = [];
  const keyToStr = (key: IDBValidKey): string =>
    Array.isArray(key) ? JSON.stringify(key) : `s:${String(key)}`;

  const factory: IDBFactory = {
    open(_name: string) {
      const req: Record<string, unknown> = {
        result: null,
        error: null,
        onupgradeneeded: null,
        onsuccess: null,
        onerror: null,
      };
      const db = {
        objectStoreNames: { contains: () => true },
        createObjectStore: () => ({}),
        close: () => {},
        transaction(_storeName: string, mode: IDBTransactionMode, opts?: { durability?: string }) {
          if (mode === "readwrite") observedDurabilities.push(opts?.durability);
          let aborted = false;
          const pendingOps: Array<() => void> = [];
          const tx: Record<string, unknown> = {
            error: null,
            onabort: null,
            onerror: null,
            oncomplete: null,
            abort() {
              if (aborted) return;
              aborted = true;
              pendingOps.length = 0;
              queueMicrotask(() => (tx.onabort as (() => void) | null)?.());
            },
            objectStore() {
              return {
                get(key: IDBValidKey) {
                  const getReq: Record<string, unknown> = { result: undefined, onsuccess: null };
                  queueMicrotask(() => {
                    if (aborted) return;
                    getReq.result = backing.get(keyToStr(key));
                    (getReq.onsuccess as (() => void) | null)?.();
                    if (!aborted) {
                      for (const op of pendingOps) op();
                      pendingOps.length = 0;
                      queueMicrotask(() => {
                        if (!aborted) (tx.oncomplete as (() => void) | null)?.();
                      });
                    }
                  });
                  return getReq;
                },
                put(value: unknown, key: IDBValidKey) {
                  pendingOps.push(() => backing.set(keyToStr(key), value));
                },
                delete(key: IDBValidKey) {
                  pendingOps.push(() => backing.delete(keyToStr(key)));
                },
              };
            },
          };
          return tx;
        },
      };
      queueMicrotask(() => {
        req.result = db;
        (req.onupgradeneeded as (() => void) | null)?.();
        (req.onsuccess as (() => void) | null)?.();
      });
      return req as unknown as IDBOpenDBRequest;
    },
  } as unknown as IDBFactory;

  return { factory, backing, observedDurabilities };
}

function makeSimpleSession<T>(
  initial: T,
  onDispatch?: (intent: Record<string, unknown>, state: T) => T | Promise<T>,
): WorkerSessionHandle & { readonly push: (next: T) => void } {
  let state = initial;
  let rev = 1n;
  const stream = createMockStream<WorkerSnapshotEnvelope>();
  const env = (): WorkerSnapshotEnvelope => ({ revision: rev, generation: 1n, json: JSON.stringify(state) });
  return {
    snapshot: env,
    states: () => stream,
    async dispatchJson(intentJson: string) {
      const intent = JSON.parse(intentJson) as Record<string, unknown>;
      if (onDispatch) state = await onDispatch(intent, state);
      rev += 1n;
      const next = env();
      stream.push(next);
      return next;
    },
    async close() {
      stream.close();
      return { clean: true, errors: [] };
    },
    push(next: T) {
      state = next;
      rev += 1n;
      stream.push(env());
    },
  };
}

function makeRustCommandJournalMock(port: WebUiStoragePort): RustCommandJournalHandle {
  return {
    loadOrdinaryJson: (wsId) => port.load("ordinary_commands", wsId) ?? "[]",
    recordOrdinaryPendingJson(entryJson) {
      const entry = JSON.parse(entryJson) as { command_id: string; workspace_id: string };
      const list = JSON.parse(port.load("ordinary_commands", entry.workspace_id) ?? "[]") as Array<{ command_id: string }>;
      if (list.some((e) => e.command_id === entry.command_id)) {
        throw { code: "conflict", message: `Duplicate command_id ${entry.command_id}` };
      }
      list.push(entry);
      port.save("ordinary_commands", entry.workspace_id, JSON.stringify(list));
    },
    markAllOrdinaryUnknownJson(wsId) {
      const list = JSON.parse(port.load("ordinary_commands", wsId) ?? "[]") as Array<Record<string, unknown>>;
      const updated = list.map((e) => ({ ...e, status: "unknown_awaiting_reconcile" }));
      port.save("ordinary_commands", wsId, updated.length > 0 ? JSON.stringify(updated) : null);
      return JSON.stringify(updated);
    },
    removeOrdinaryCommands(wsId, commandIds) {
      const drop = new Set(commandIds);
      const list = JSON.parse(port.load("ordinary_commands", wsId) ?? "[]") as Array<{ command_id: string }>;
      const kept = list.filter((e) => !drop.has(e.command_id));
      port.save("ordinary_commands", wsId, kept.length > 0 ? JSON.stringify(kept) : null);
      return list.length - kept.length;
    },
    syncFromActionSnapshotJson(wsId, snapJson) {
      const snap = JSON.parse(snapJson) as ActionCenterSnapshot;
      const list = JSON.parse(port.load("ordinary_commands", wsId) ?? "[]") as Array<{ command_id: string }>;
      const kept = list.filter((e) => {
        const rec = snap.commands?.[e.command_id];
        if (!rec) return true;
        return rec.status.status !== "succeeded" && rec.status.status !== "failed";
      });
      port.save("ordinary_commands", wsId, kept.length > 0 ? JSON.stringify(kept) : null);
      return JSON.stringify(kept);
    },
    prepareSaveAsCheckpointJson(libId, token, keyJson, cmdJson) {
      const expected = port.load("save_as_ledger", libId);
      const current = expected
        ? (JSON.parse(expected) as { version: 1; library_identity: string; entries: Array<{ key: unknown; command: { command_id: string } }> })
        : { version: 1 as const, library_identity: libId, entries: [] };
      const key = JSON.parse(keyJson) as unknown;
      const command = JSON.parse(cmdJson) as { command_id: string };
      const entries = current.entries.filter((e) => e.command.command_id !== command.command_id);
      entries.push({ key, command });
      return JSON.stringify({
        library_identity: libId,
        token,
        expected,
        next: JSON.stringify({ ...current, entries }),
      });
    },
    commitSaveAsCheckpointJson(ticketJson) {
      const t = JSON.parse(ticketJson) as { library_identity: string; expected: string | null; next: string };
      const ok = port.compareAndSwap("save_as_ledger", t.library_identity, t.expected, t.next);
      if (!ok) throw { code: "conflict", message: "Save-As CAS conflict" };
    },
    findSaveAsByCommandIdJson(libId, commandId) {
      const raw = port.load("save_as_ledger", libId);
      if (!raw) return null;
      const env = JSON.parse(raw) as { entries: Array<{ key: unknown; command: { command_id: string } }> };
      const hit = env.entries.find((e) => e.command.command_id === commandId);
      return hit ? JSON.stringify(hit) : null;
    },
    loadColumnPreferencesJson: (scopeKey) => port.load("column_prefs", scopeKey),
    saveColumnPreferencesJson: (scopeKey, prefsJson) => port.save("column_prefs", scopeKey, prefsJson),
  };
}

let savedIndexedDb: unknown;
let savedNavigator: unknown;

afterEach(() => {
  if (savedIndexedDb !== undefined) {
    Object.defineProperty(globalThis, "indexedDB", { value: savedIndexedDb, configurable: true, writable: true });
    savedIndexedDb = undefined;
  }
  if (savedNavigator !== undefined) {
    Object.defineProperty(globalThis, "navigator", { value: savedNavigator, configurable: true, writable: true });
    savedNavigator = undefined;
  }
});

describe("Wave 3C Web: Strict IndexedDB CAS UiStoragePort (zero volatile fallback)", () => {
  it("fails closed when IndexedDB is unavailable (NEVER falls back to volatile Map) and enforces { durability: 'strict' } CAS", async () => {
    savedIndexedDb = (globalThis as { indexedDB?: unknown }).indexedDB;
    savedNavigator = (globalThis as { navigator?: unknown }).navigator;
    Object.defineProperty(globalThis, "indexedDB", { value: undefined, configurable: true, writable: true });
    Object.defineProperty(globalThis, "navigator", { value: {}, configurable: true, writable: true });

    const strictPort = createStrictIndexedDbUiStoragePort();
    await expect(strictPort.hydrate("ordinary_commands", "ws-1")).rejects.toBeInstanceOf(
      OpaqueLedgerStorageError,
    );
    await expect(createBrowserCommandJournalStorage().load("ws-1")).rejects.toBeInstanceOf(
      OpaqueLedgerStorageError,
    );
    await expect(createBrowserOpaqueLedgerStorage().load("lib-1")).rejects.toBeInstanceOf(
      OpaqueLedgerStorageError,
    );

    // Install faithful mock IndexedDB and verify `{ durability: "strict" }` single-tx CAS + conflict rollback!
    const backing = new Map<string, unknown>();
    const mockIdb = createMockIndexedDb(backing);
    Object.defineProperty(globalThis, "indexedDB", { value: mockIdb.factory, configurable: true, writable: true });

    const portA = createStrictIndexedDbUiStoragePort();
    const portB = createStrictIndexedDbUiStoragePort();

    expect(await portA.hydrate("save_as_ledger", "lib-cas")).toBeNull();
    expect(await portA.compareAndSwapDurably("save_as_ledger", "lib-cas", null, '{"v":1}')).toBe(true);
    expect(mockIdb.observedDurabilities).toEqual(["strict"]);

    // Concurrent writer B observes v1 and updates to v2
    expect(await portB.hydrate("save_as_ledger", "lib-cas")).toBe('{"v":1}');
    portB.save("save_as_ledger", "lib-cas", '{"v":2}');
    await portB.flushDurably("save_as_ledger", "lib-cas");

    // Stale writer A still thinks committed value is v1 -> flushDurably MUST reject and roll back mirror to v2!
    portA.save("save_as_ledger", "lib-cas", '{"v":999}');
    await expect(portA.flushDurably("save_as_ledger", "lib-cas")).rejects.toBeInstanceOf(
      OpaqueLedgerStorageError,
    );
    expect(portA.load("save_as_ledger", "lib-cas")).toBe('{"v":2}');
    expect(mockIdb.observedDurabilities.every((d) => d === "strict")).toBe(true);
  });
});

describe("Wave 3C Web: TroveUiCoordinatorHandle & Dual-Class Rust Command Journal recovery", () => {
  it("recovers BOTH Save-As and ordinary commands (rating, undo, frozen target) by original command_id across lost-receipt & Worker restart, plus coordinator & column prefs", async () => {
    const sharedStorageBacking = new Map<string, string>();
    const sharedLedgerMap = new Map<string, string>();
    const libraryIdentity = "lib:v1:web-wave3c-dual";
    const coordCalls: Array<Record<string, unknown>> = [];
    let releasedCount = 0;
    let acquiredCount = 0;

    const makeBackend = (opts: { readonly dropRateReceipt?: boolean } = {}): WorkerWasmBackend => ({
      openLibrary: async (config) => {
        let attachedPort: WebUiStoragePort | null = null;
        let exportedLedger = JSON.stringify({
          version: 1,
          library_identity: libraryIdentity,
          workspace_id: config.workspaceId,
          entries: [],
        });

        const track = <T extends object>(h: T): T => {
          acquiredCount += 1;
          return h;
        };

        const connSnap: ConnectionSnapshot = {
          node_id: "web-node",
          workspace_id: config.workspaceId,
          route_generation: 1,
          phase: "connected",
          capabilities: { local_library: true, local_management: false, remote_media: false, remote_management: false, search_ready: true },
          capability_ceiling: { local_library: true, local_management: false, remote_media: false, remote_management: false, search_ready: true },
          remote_confirmed_watermark: null,
          sync_commits: {},
          reconciling_commands: [],
          last_error: null,
          closed: false,
        };
        const wsSnap: WorkspaceSnapshot = {
          workspace_id: config.workspaceId,
          active_tab_id: "tab-1",
          active_fixed_entry: null,
          focused_pane_id: "pane-view-1",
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
                pane_id: "pane-view-1",
                kind: { kind: "view", session_id: "vs-1", context: { view_id: "recent_imports", layout: "list" } },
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
          capabilities: { can_search: true, can_rate: true, can_edit_view: true, can_rerandomize: false, supported_layouts: ["list"] },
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
          list_columns: { is_compact: false, show_sticky_header: true, available_width: 800, min_wide_width: 500, visible_columns: [], overflow_to_inspector: [] },
        };
        const inspSnap: InspectorSnapshot = { generation: 1, phase: { phase: "empty" }, target: null, detail: null, can_preview: true, can_rate: true };
        const acSnap: ActionCenterSnapshot = { commands: {}, active_by_entity: {}, unresolved_count: 0, latest_undo: null, closed: false };

        const app = track({
          saveAsLibraryIdentity: () => libraryIdentity,
          exportPendingSaveAsLedgerJson: () => exportedLedger,
          restorePendingSaveAsLedgerJson: (raw: string) => {
            exportedLedger = raw;
          },
          attachStoragePort: (port: WebUiStoragePort) => {
            attachedPort = port;
          },
          openCommandJournalWithPort: (port: WebUiStoragePort) => {
            attachedPort = port;
            return track(makeRustCommandJournalMock(port));
          },
          loadListColumnPreferencesJson: (k: string) => attachedPort?.load("column_prefs", k) ?? null,
          saveListColumnPreferencesJson: (k: string, json: string) => attachedPort?.save("column_prefs", k, json),
          openCoordinator: () =>
            track({
              reconcilePanesJson: async () => {
                coordCalls.push({ op: "reconcile_panes" });
                return JSON.stringify({ opened_views: ["pane-view-1"], opened_media: [], opened_inspectors: [], closed_panes: [] });
              },
              openMediaFromViewJson: async (tabId: string, viewPaneId: string, targetJson: string) => {
                coordCalls.push({ op: "open_media_from_view", tabId, viewPaneId, target: JSON.parse(targetJson) });
                return `media-${viewPaneId}`;
              },
              ["resolve_work_rating_context_json"]: (workId: string) =>
                workId === "work-77"
                  ? JSON.stringify({
                      work_id: "work-77",
                      expected_version: [{ peer_id: U64_MAX_STR, counter: 19 }],
                      previous_rating100: 80,
                      binding_id: "bind-77",
                    })
                  : null,
              reportPaneThumbnailRange: async (
                paneId: string,
                visibleStart: number,
                visibleEnd: number,
                prefetchPad: number,
                derivJson: string,
                tierJson: string,
              ) => {
                coordCalls.push({
                  op: "report_pane_thumbnail_range",
                  paneId,
                  visibleStart,
                  visibleEnd,
                  prefetchPad,
                  derivationKind: JSON.parse(derivJson),
                  pixelTier: JSON.parse(tierJson),
                });
              },
              acknowledgeThumbnailBatch: (tasks: unknown[]) => {
                coordCalls.push({ op: "acknowledge_thumbnail_batch", count: tasks.length });
                return tasks.length;
              },
              close: async () => {
                coordCalls.push({ op: "coordinator_close" });
                return { clean: true, errors: [] };
              },
            }),
          openConnection: () => track(makeSimpleSession(connSnap)),
          openWorkspace: () => track(makeSimpleSession(wsSnap)),
          openInspector: () => track(makeSimpleSession(inspSnap)),
          openView: async () => track(makeSimpleSession(viewSnap)),
          openActionCenter: () =>
            track(
              makeSimpleSession(acSnap, (intent, cur) => {
                if (opts.dropRateReceipt && intent.command_id === "cmd-web-rate-lost") {
                  throw { code: "unavailable", message: "simulated dropped transport receipt" };
                }
                const cid = String(intent.command_id ?? intent.new_command_id ?? "cmd-x");
                if (intent.kind === "rate_work" || intent.kind === "dispatch_undo" || intent.kind === "dispatch") {
                  return {
                    ...cur,
                    unresolved_count: Object.keys(cur.commands).length + 1,
                    commands: {
                      ...cur.commands,
                      [cid]: {
                        command_id: cid,
                        category: "work_write",
                        action_key: String(intent.action_key ?? "work.rate"),
                        target_entity_id: String(intent.work_id ?? (intent.frozen as { target_entity_id?: string })?.target_entity_id ?? "work-77"),
                        frozen: (intent.frozen as ActionCenterSnapshot["commands"][string]["frozen"]) ?? { target_entity_id: "work-77", params: {} },
                        idempotent_reconcilable: true,
                        status: { status: "pending" },
                        created_at_ms: 1000,
                        updated_at_ms: 1000,
                      },
                    },
                  };
                }
                return cur;
              }),
            ),
          openViewEditor: async (existingViewId: string | null) => {
            let activeCheckpoint: { token: string; commandId: string; libraryIdentity: string } | null = null;
            const initialEd: ViewEditorSnapshot = {
              original_item_id: existingViewId,
              phase: { phase: "editing" },
              draft: { version: 1, name: "Recent", source: { kind: "Works" }, presentation: { layout: "list" } },
              dirty: true,
              permissions: { can_write_views: true, can_publish_mounts: false, granted_action_permissions: [], denied_field_keys: [] },
              validation_errors: [],
              source_change_impact: { invalid_predicate_fields: [], invalid_groups: [], invalid_order_indices: [], invalid_presentation_fields: [], invalid_inspector_fields: [], invalid_actions: [] },
              invalidated_order_indices: [],
              order_targets: [],
              mount_plan_changed: false,
              mount_confirmation_required: false,
              mount_changes_confirmed: false,
            };
            const base = makeSimpleSession(initialEd, (intent, cur) => {
              if (intent.kind === "save_as") {
                const cid = String(intent.command_id ?? "cmd-web-save-as-1");
                exportedLedger = JSON.stringify({
                  version: 1,
                  library_identity: libraryIdentity,
                  workspace_id: config.workspaceId,
                  entries: [
                    {
                      key: { workspace_id: config.workspaceId, source_item_id: existingViewId },
                      command: {
                        command_id: cid,
                        source_item_id: existingViewId,
                        new_name: String(intent.new_name ?? "Copy"),
                        spec: cur.draft,
                        awaiting_reconcile: true,
                        reason: null,
                      },
                    },
                  ],
                });
                activeCheckpoint = { token: "tok-web-sa-1", commandId: cid, libraryIdentity };
              }
              return cur;
            });
            return track({
              ...base,
              saveAsCheckpoint: () => activeCheckpoint,
              confirmSaveAsCheckpoint: (tok: string, raw: string | null) => {
                if (!activeCheckpoint || tok !== activeCheckpoint.token || !raw) return false;
                activeCheckpoint = null;
                return true;
              },
            });
          },
          listViewsJson: async () => JSON.stringify({ builtin: [], persisted: [] }),
          close: async () => ({ clean: true, errors: [] }),
        });

        const library = track({
          beginClose: () => {},
          close: async () => ({ clean: true, errors: [], mediaDrained: true, clientLocalDrained: true }),
        });
        return { library, app };
      },
      releaseReference: () => {
        releasedCount += 1;
      },
      closeWasmRuntime: async () => {},
    });

    const ledgerStorage = {
      load: async (id: string) => sharedLedgerMap.get(id) ?? null,
      commit: async (id: string, prev: string | null, next: string) => {
        if ((sharedLedgerMap.get(id) ?? null) !== prev) throw new Error("CAS conflict");
        sharedLedgerMap.set(id, next);
      },
    };

    // Worker #1: Coordinator + Column Prefs + Lost-Receipt Rating + Undo + Frozen Target + Save-As Checkpoint!
    const w1 = createInMemoryWorkerTransport(makeBackend({ dropRateReceipt: true }), {
      storagePort: createMemoryUiStoragePort(sharedStorageBacking),
      ledgerStorage,
    });
    const client1 = createWebTroveHostClient({ client: new TroveUiWorkerClient(w1.transport) });
    await client1.connectOpfsLocal({ workspaceId: "ws-w3c", storageKey: "k-w3c" });

    // Coordinator methods
    expect(await client1.lookupWorkRatingContext!("work-77")).toEqual({
      work_id: "work-77",
      expected_version: [{ peer_id: U64_MAX_STR, counter: 19 }],
      previous_rating100: 80,
      binding_id: "bind-77",
    });
    const mediaTarget: MediaOpenTarget = {
      session_id: "vs-1",
      query_generation: 1,
      row_id: "r-1",
      title: "Clip.mp4",
      file_id: "f-1",
      expected_hash: "h-1",
      expected_size: 2048,
      media_kind: "video",
    };
    expect(await client1.openMediaFromView!("tab-1", "pane-view-1", mediaTarget)).toBe("media-pane-view-1");
    await client1.reportPaneThumbnailRange!("pane-view-1", 5, 25, 4, "image_preview", "small");
    await client1.saveListColumnPreferences!("recent_imports", { widths: { "work.title": 360 }, hidden: ["work.size"] });
    expect(await client1.loadListColumnPreferences!("recent_imports")).toEqual({
      widths: { "work.title": 360 },
      hidden: ["work.size"],
    });

    // 1. Ordinary rating hitting lost-receipt transport failure
    await expect(
      client1.dispatchActionCenter({
        kind: "rate_work",
        command_id: "cmd-web-rate-lost",
        work_id: "work-77",
        binding_id: "bind-77",
        expected_version: [{ peer_id: U64_MAX_STR, counter: 19 }],
        previous_rating100: 80,
        input: { kind: "stars", stars: 5 },
        active_filter_may_exclude: false,
      }),
    ).rejects.toThrow("dropped transport receipt");

    // 2. Ordinary undo command on another entity remaining pending across restart
    await client1.dispatchActionCenter({
      kind: "dispatch_undo",
      new_command_id: "cmd-web-undo-1",
      undo_token: {
        original_command_id: "cmd-prev-1",
        work_id: "work-88",
        restore_rating100: 60,
        confirmed_version: [{ peer_id: U64_MAX_STR, counter: 7 }],
        retain_playback: false,
      },
    });

    // 3. Ordinary frozen-target command remaining pending across restart
    await client1.dispatchActionCenter({
      kind: "dispatch",
      command_id: "cmd-web-frozen-1",
      category: "work_write",
      action_key: "work.rate",
      frozen: {
        target_entity_id: "work-99",
        binding_id: "bind-99",
        expected_version: [{ peer_id: U64_MAX_STR, counter: 3 }],
        params: { stars: 4 },
      },
      idempotent_reconcilable: true,
    });

    // 4. Class A Save-As checkpoint committed durably through Rust TroveUiCommandJournal
    await client1.openViewEditor("recent_imports");
    await client1.dispatchViewEditor({
      kind: "save_as",
      new_name: "Saved Favorites",
      command_id: "cmd-web-save-as-1",
    } as Parameters<typeof client1.dispatchViewEditor>[0]);

    const close1 = await client1.close();
    expect(close1.clean).toBe(true);
    expect(coordCalls.some((c) => c.op === "coordinator_close")).toBe(true);
    expect(releasedCount).toBe(acquiredCount);

    // Worker #2 (fresh Worker restart on same durable UiStoragePort):
    // Verify ALL ordinary commands + Save-As + column prefs survive and recover strictly by original command_id!
    const w2 = createInMemoryWorkerTransport(makeBackend({ dropRateReceipt: false }), {
      storagePort: createMemoryUiStoragePort(sharedStorageBacking),
      ledgerStorage,
    });
    const client2 = createWebTroveHostClient({ client: new TroveUiWorkerClient(w2.transport) });
    await client2.connectOpfsLocal({ workspaceId: "ws-w3c", storageKey: "k-w3c" });

    // Column prefs survived restart via UiStoragePort!
    expect(await client2.loadListColumnPreferences!("recent_imports")).toEqual({
      widths: { "work.title": 360 },
      hidden: ["work.size"],
    });

    // Class A Save-As recovered strictly by original command_id!
    const recoveredSaveAs = (await client2.workerClient.findPendingSaveAsByCommandId(
      "cmd-web-save-as-1",
    )) as { command?: { command_id: string; new_name: string } } | null;
    expect(recoveredSaveAs?.command?.command_id).toBe("cmd-web-save-as-1");
    expect(recoveredSaveAs?.command?.new_name).toBe("Saved Favorites");

    // Class B ordinary commands (rating lost-receipt + undo + frozen target) persisted & replayed by original command_id!
    const ordinary = await client2.workerClient.listPendingOrdinaryCommands();
    expect(ordinary.map((e) => e.command_id).sort()).toEqual([
      "cmd-web-frozen-1",
      "cmd-web-rate-lost",
      "cmd-web-undo-1",
    ]);
    expect(
      ordinary.find((e) => e.command_id === "cmd-web-rate-lost")?.frozen.expected_version,
    ).toEqual([{ peer_id: U64_MAX_STR, counter: 19 }]);
    expect(ordinary.find((e) => e.command_id === "cmd-web-frozen-1")?.frozen.binding_id).toBe("bind-99");

    const close2 = await client2.close();
    expect(close2.clean).toBe(true);
    expect(releasedCount).toBe(acquiredCount);
  });
});

describe("Wave 3C Web: TroveUiPortableManagement (web_worker_bridge callback & R3 host-claim)", () => {
  it("drives UiManagementTransportCallback ('web_worker_bridge') with zero secret leakage AND R3 claim-vs-close race safety", async () => {
    const secretUrl = "https://private.invalid/sub?token=TOP_SECRET_WEB_TOKEN_999";
    let fetchCalls = 0;

    // Part A: `web_worker_bridge` transport callback executes ConnectRPC HTTPS and redacts secret URLs on failure!
    const execA = createWebManagementOpsExecutor({
      endpoint: "https://nas.example.com",
      workspaceId: "ws-pm",
      nodeId: "node-pm",
      managementToken: "mgmt-secret-tok",
      fetchImpl: (async (url: string | URL) => {
        fetchCalls += 1;
        if (String(url).endsWith("/SubscribeRoutes")) {
          return new Response(
            JSON.stringify({ code: "unavailable", message: `upstream rejected ${secretUrl}` }),
            { status: 502, headers: { "Content-Type": "application/json" } },
          );
        }
        return new Response(
          JSON.stringify({
            nodeId: "node-pm",
            groups: [{ provider: "prov.web", label: "Web Provider", pluginAvailable: true, authorized: true, subscriptionCount: 1, routeReady: true }],
          }),
          { status: 200, headers: { "Content-Type": "application/json" } },
        );
      }) as unknown as typeof fetch,
    });

    const callback: WebUiManagementTransportCallback = execA.createTransportCallback();
    expect(callback.transportKind()).toBe("web_worker_bridge");

    const subResp = JSON.parse(
      await callback.executeJson(
        JSON.stringify({ domain: "subscription", work: { kind: "list_provider_groups", node_id: "node-pm", workspace_id: "ws-pm" } }),
        null,
      ),
    ) as { domain: string; reply: { kind: string; groups: Array<{ provider_id: string }> } };
    expect(subResp.domain).toBe("subscription");
    expect(subResp.reply.kind).toBe("provider_groups_loaded");
    expect(subResp.reply.groups[0]?.provider_id).toBe("prov.web");

    const routeErrRaw = await callback.executeJson(
      JSON.stringify({
        domain: "route",
        work: { kind: "subscribe_feed", node_id: "node-pm", subscription_id: "sub-1", url: secretUrl, first_port: 1080, fetch_route: { kind: "direct" } },
      }),
      null,
    );
    expect(routeErrRaw).not.toContain("TOP_SECRET_WEB_TOKEN_999");
    expect(routeErrRaw).not.toContain("private.invalid");
    expect(JSON.parse(routeErrRaw).reply.kind).toBe("failed");
    await execA.close();

    // Part B: R3 Host-Claim `TroveUiPortableManagement` claim-vs-close race spawns ZERO fetches & calls acknowledgeCancelledBatch!
    const claimStarted = createSignal();
    const releaseClaim = createSignal();
    const cancelledRouteIds: bigint[] = [];
    const routesStream = createMockStream<string>();
    const subsStream = createMockStream<string>();
    let raceFetchCalls = 0;

    const execB = createWebManagementOpsExecutor({
      endpoint: "https://nas.example.com",
      workspaceId: "ws-race",
      nodeId: "node-race",
      managementToken: "mgmt-tok",
      fetchImpl: (async () => {
        raceFetchCalls += 1;
        return new Response("{}", { status: 200 });
      }) as unknown as typeof fetch,
    });

    const portableHandle: WorkerPortableManagementHandle = {
      snapshotJson: () => JSON.stringify({ subscriptions: {}, routes: {}, activity: {} }),
      transportKind: () => "host_claim",
      dispatchSubscriptionsJson: async () => "{}",
      dispatchRoutesJson: async () => "{}",
      dispatchActivityJson: async () => "{}",
      revokeAuthorization: () => {},
      pendingUpdatesJson: (d) => (d === "routes" ? routesStream : subsStream),
      claimReadyJson: async (domain) => {
        if (domain !== "routes") return "[]";
        claimStarted.resolve();
        await releaseClaim.promise;
        return JSON.stringify([
          {
            task_id: 77,
            work: { kind: "subscribe_feed", node_id: "node-race", subscription_id: "s1", url: secretUrl, first_port: 1080, fetch_route: { kind: "direct" } },
          },
        ]);
      },
      completeWorkJson: async () => "{}",
      acknowledgeCancelledBatch: (domain, ids) => {
        if (domain === "routes") cancelledRouteIds.push(...ids);
        return ids.length;
      },
      close: async () => {
        routesStream.close();
        subsStream.close();
        return { clean: true, errors: [] };
      },
    };

    execB.attachPortableManagement(portableHandle, {
      onSnapshotJson: () => {},
      onAuthRevoked: () => {},
    });

    await claimStarted.promise;
    const closePromise = execB.close();
    releaseClaim.resolve();
    await closePromise;
    await portableHandle.close();

    expect(raceFetchCalls).toBe(0);
    expect(cancelledRouteIds).toEqual([77n]);
    expect(fetchCalls).toBe(2);
  });
});
