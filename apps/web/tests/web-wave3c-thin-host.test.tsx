/**
 * Wave 3C + Review Fix deterministic Web thin-host verification suite:
 * 1. Strict `{ durability: "strict" }` single-transaction IndexedDB CAS `UiStoragePort`:
 *    fails closed when IndexedDB is unavailable AND preserves `dirty` across concurrent
 *    synchronous writes occurring mid-IndexedDB-transaction (P0-6).
 * 2. Single-owner `TroveUiCoordinatorHandle` on Web (P0-1):
 *    ZERO duplicate standalone sessions opened; pane mounting, streamed splits and explicit `openMediaFromView`,
 *    `lookupWorkRatingContext`, same-session `acknowledgeThumbnailBatch`, pane retirement,
 *    `"list_column_preferences"` restart durability (P0-6), and R2 `close()` with 0 leaked handles.
 * 3. Dual-class Rust `TroveUiCommandJournal` over shared `attachStoragePort` + `openCommandJournal(null)`:
 *    - P0-3: Save-As opaque `SaveAsCheckpointTicket` + `Conflict` on occupied key / duplicate `command_id` +
 *      reconciliation reuse (`findSaveAsByCommandIdJson`) + `settleSaveAsCommand` + `loadSaveAsLedgerJson` restore.
 *    - P0-4: Web teardown runs `markAllOrdinaryUnknownJson` + `flushDurably` BEFORE releasing `commandJournalHandle`.
 * 4. `TroveUiPortableManagement` on Web (P0-2):
 *    `web_worker_bridge` callback + `statesJson()` async stream publishing `subscriptions`/`routes`/`activity` +
 *    stream cancelled & awaited BEFORE `handle.close()`, plus R3 host-claim claim-vs-close race safety.
 */

import { afterEach, describe, expect, it } from "bun:test";
import type {
  ActionCenterSnapshot,
  ConnectionSnapshot,
  InspectorSnapshot,
  ListColumnPreferences,
  MediaOpenTarget,
  MediaStageSnapshot,
  ViewEditorSnapshot,
  ViewSessionSnapshot,
  WorkspaceSnapshot,
} from "@trove/panels";
import {
  createBrowserCommandJournalStorage,
  createBrowserOpaqueLedgerStorage,
  createMemoryUiStoragePort,
  createStrictIndexedDbUiStoragePort,
  JOURNAL_NS_COLUMN_PREFS,
  JOURNAL_NS_ORDINARY,
  JOURNAL_NS_SAVE_AS,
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
  WorkerTaskRef,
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
  readonly isCancelled: () => boolean;
} {
  const queue: T[] = [];
  const waiters: Array<(r: IteratorResult<T>) => void> = [];
  let closed = false;
  let cancelled = false;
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
      cancelled = true;
      this.close();
    },
    isCancelled: () => cancelled,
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

/**
 * Faithful mock IndexedDB verifying `{ durability: "strict" }`, single-tx CAS, and optional
 * deterministic pause hook on a specific readwrite transaction (ZERO setTimeout races!).
 */
function createMockIndexedDb(
  backing = new Map<string, unknown>(),
  opts: {
    readonly onReadWriteTx?: (txIndex: number) => Promise<void> | void;
  } = {},
) {
  const observedDurabilities: Array<string | undefined> = [];
  let rwCount = 0;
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
        transaction(_storeName: string, mode: IDBTransactionMode, txOpts?: { durability?: string }) {
          let myRwIndex = 0;
          if (mode === "readwrite") {
            observedDurabilities.push(txOpts?.durability);
            myRwIndex = ++rwCount;
          }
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
                      const finish = async () => {
                        if (mode === "readwrite" && opts.onReadWriteTx) {
                          await opts.onReadWriteTx(myRwIndex);
                        }
                        if (aborted) return;
                        for (const op of pendingOps) op();
                        pendingOps.length = 0;
                        if (!aborted) (tx.oncomplete as (() => void) | null)?.();
                      };
                      void finish();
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

/**
 * Faithful Rust `DualClassCommandJournal` / `TroveUiCommandJournal` mock matching Step 1 contracts:
 * - Column preferences stored in `"list_column_preferences"` (NOT `"column_prefs"`).
 * - `SaveAsJournalEnvelope.entries` stored as `Array<[key, command]>` tuples.
 * - `prepareSaveAsCheckpointJson` returns opaque `SaveAsCheckpointTicket { token, library_identity, key, command }`
 *   and THROWS `Conflict` if `PendingSaveAsKey` is ALREADY occupied OR `command_id` already exists!
 * - `commitSaveAsCheckpointToken` / `commitSaveAsCheckpointJson` commit atomically via `port.compareAndSwap`.
 * - `loadSaveAsLedgerJson` & `settleSaveAsCommand` faithfully read and settle entries.
 */
function makeRustCommandJournalMock(
  port: WebUiStoragePort,
  eventsLog?: string[],
): RustCommandJournalHandle {
  type KeyObj = { readonly workspace_id: string; readonly source_item_id: string | null };
  type CmdObj = { readonly command_id: string; readonly new_name?: string; readonly [k: string]: unknown };
  type EntryTuple = [KeyObj, CmdObj];
  type Envelope = { readonly version: 1; readonly library_identity: string; readonly entries: EntryTuple[] };

  const preparedTickets = new Map<
    string,
    { readonly library_identity: string; readonly expected: string | null; readonly next: string }
  >();

  const sameKey = (a: KeyObj, b: KeyObj): boolean =>
    a.workspace_id === b.workspace_id && (a.source_item_id ?? null) === (b.source_item_id ?? null);

  const loadEnvelope = (libId: string): { raw: string | null; env: Envelope } => {
    const raw = port.load(JOURNAL_NS_SAVE_AS, libId);
    if (!raw) {
      return { raw: null, env: { version: 1, library_identity: libId, entries: [] } };
    }
    return { raw, env: JSON.parse(raw) as Envelope };
  };

  return {
    loadOrdinaryJson: (wsId) => port.load(JOURNAL_NS_ORDINARY, wsId) ?? "[]",
    recordOrdinaryPendingJson(entryJson) {
      const entry = JSON.parse(entryJson) as { command_id: string; workspace_id: string };
      const list = JSON.parse(port.load(JOURNAL_NS_ORDINARY, entry.workspace_id) ?? "[]") as Array<{ command_id: string }>;
      if (list.some((e) => e.command_id === entry.command_id)) {
        throw { code: "conflict", message: `Conflict: duplicate command_id ${entry.command_id}` };
      }
      list.push(entry);
      port.save(JOURNAL_NS_ORDINARY, entry.workspace_id, JSON.stringify(list));
    },
    markAllOrdinaryUnknownJson(wsId) {
      eventsLog?.push(`journal:mark_all_ordinary_unknown:${wsId}`);
      const list = JSON.parse(port.load(JOURNAL_NS_ORDINARY, wsId) ?? "[]") as Array<Record<string, unknown>>;
      const updated = list.map((e) => ({ ...e, status: "unknown_awaiting_reconcile" }));
      port.save(JOURNAL_NS_ORDINARY, wsId, updated.length > 0 ? JSON.stringify(updated) : null);
      return JSON.stringify(updated);
    },
    removeOrdinaryCommands(wsId, commandIds) {
      const drop = new Set(commandIds);
      const list = JSON.parse(port.load(JOURNAL_NS_ORDINARY, wsId) ?? "[]") as Array<{ command_id: string }>;
      const kept = list.filter((e) => !drop.has(e.command_id));
      port.save(JOURNAL_NS_ORDINARY, wsId, kept.length > 0 ? JSON.stringify(kept) : null);
      return list.length - kept.length;
    },
    syncFromActionSnapshotJson(wsId, snapJson) {
      const snap = JSON.parse(snapJson) as ActionCenterSnapshot;
      const list = JSON.parse(port.load(JOURNAL_NS_ORDINARY, wsId) ?? "[]") as Array<{ command_id: string }>;
      const kept = list.filter((e) => {
        const rec = snap.commands?.[e.command_id];
        if (!rec) return true;
        return rec.status.status !== "succeeded" && rec.status.status !== "failed";
      });
      port.save(JOURNAL_NS_ORDINARY, wsId, kept.length > 0 ? JSON.stringify(kept) : null);
      return JSON.stringify(kept);
    },
    loadSaveAsLedgerJson(libId) {
      return port.load(JOURNAL_NS_SAVE_AS, libId);
    },
    prepareSaveAsCheckpointJson(libId, token, keyJson, cmdJson) {
      const { raw: expected, env: current } = loadEnvelope(libId);
      const key = JSON.parse(keyJson) as KeyObj;
      const command = JSON.parse(cmdJson) as CmdObj;
      // Real Step 1 Rust contract: reject BOTH occupied PendingSaveAsKey AND duplicate command_id!
      if (current.entries.some(([k]) => sameKey(k, key))) {
        throw { code: "conflict", message: `Conflict: occupied PendingSaveAsKey for ${key.workspace_id}` };
      }
      if (current.entries.some(([, c]) => c.command_id === command.command_id)) {
        throw { code: "conflict", message: `Conflict: duplicate Save-As command_id ${command.command_id}` };
      }
      const nextEntries: EntryTuple[] = [...current.entries, [key, command]];
      const next = JSON.stringify({ ...current, entries: nextEntries });
      preparedTickets.set(token, { library_identity: libId, expected, next });
      // Real opaque SaveAsCheckpointTicket: ONLY (token, library_identity, key, command)!
      return JSON.stringify({ token, library_identity: libId, key, command });
    },
    commitSaveAsCheckpointToken(token) {
      const prepared = preparedTickets.get(token);
      if (!prepared) throw { code: "not_found", message: `Unknown Save-As checkpoint token ${token}` };
      preparedTickets.delete(token);
      const ok = port.compareAndSwap(JOURNAL_NS_SAVE_AS, prepared.library_identity, prepared.expected, prepared.next);
      if (!ok) throw { code: "conflict", message: "Save-As CAS conflict" };
    },
    commitSaveAsCheckpointJson(ticketJson) {
      const ticket = JSON.parse(ticketJson) as { token: string };
      this.commitSaveAsCheckpointToken!(ticket.token);
    },
    settleSaveAsCommand(libId, workspaceId, sourceItemId, commandId) {
      eventsLog?.push(`journal:settle_save_as:${commandId}`);
      const { raw: expected, env: current } = loadEnvelope(libId);
      const targetKey: KeyObj = { workspace_id: workspaceId, source_item_id: sourceItemId };
      const kept = current.entries.filter(([k, c]) => !(sameKey(k, targetKey) && c.command_id === commandId));
      if (kept.length === current.entries.length) return false;
      const next = kept.length > 0 ? JSON.stringify({ ...current, entries: kept }) : null;
      return port.compareAndSwap(JOURNAL_NS_SAVE_AS, libId, expected, next);
    },
    findSaveAsByCommandIdJson(libId, commandId) {
      const { raw, env } = loadEnvelope(libId);
      if (!raw) return null;
      const hit = env.entries.find(([, c]) => c.command_id === commandId);
      return hit ? JSON.stringify({ key: hit[0], command: hit[1] }) : null;
    },
    loadColumnPreferencesJson: (scopeKey) => port.load(JOURNAL_NS_COLUMN_PREFS, scopeKey),
    saveColumnPreferencesJson: (scopeKey, prefsJson) => port.save(JOURNAL_NS_COLUMN_PREFS, scopeKey, prefsJson),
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

describe("Wave 3C Web: Strict IndexedDB CAS UiStoragePort (zero volatile fallback & monotonic write versions)", () => {
  it("fails closed when IndexedDB is unavailable, enforces { durability: 'strict' } CAS, and preserves dirty on concurrent write mid-flush (P0-6)", async () => {
    savedIndexedDb = (globalThis as { indexedDB?: unknown }).indexedDB;
    savedNavigator = (globalThis as { navigator?: unknown }).navigator;
    Object.defineProperty(globalThis, "indexedDB", { value: undefined, configurable: true, writable: true });
    Object.defineProperty(globalThis, "navigator", { value: {}, configurable: true, writable: true });

    const strictPort = createStrictIndexedDbUiStoragePort();
    await expect(strictPort.hydrate(JOURNAL_NS_ORDINARY, "ws-1")).rejects.toBeInstanceOf(
      OpaqueLedgerStorageError,
    );
    await expect(createBrowserCommandJournalStorage().load("ws-1")).rejects.toBeInstanceOf(
      OpaqueLedgerStorageError,
    );
    await expect(createBrowserOpaqueLedgerStorage().load("lib-1")).rejects.toBeInstanceOf(
      OpaqueLedgerStorageError,
    );

    // Part A: `{ durability: "strict" }` single-tx CAS + stale conflict rollback
    const backing = new Map<string, unknown>();
    const mockIdb = createMockIndexedDb(backing);
    Object.defineProperty(globalThis, "indexedDB", { value: mockIdb.factory, configurable: true, writable: true });

    const portA = createStrictIndexedDbUiStoragePort();
    const portB = createStrictIndexedDbUiStoragePort();

    expect(await portA.hydrate(JOURNAL_NS_SAVE_AS, "lib-cas")).toBeNull();
    expect(await portA.compareAndSwapDurably(JOURNAL_NS_SAVE_AS, "lib-cas", null, '{"v":1}')).toBe(true);
    expect(mockIdb.observedDurabilities).toEqual(["strict"]);

    expect(await portB.hydrate(JOURNAL_NS_SAVE_AS, "lib-cas")).toBe('{"v":1}');
    portB.save(JOURNAL_NS_SAVE_AS, "lib-cas", '{"v":2}');
    await portB.flushDurably(JOURNAL_NS_SAVE_AS, "lib-cas");

    portA.save(JOURNAL_NS_SAVE_AS, "lib-cas", '{"v":999}');
    await expect(portA.flushDurably(JOURNAL_NS_SAVE_AS, "lib-cas")).rejects.toBeInstanceOf(
      OpaqueLedgerStorageError,
    );
    expect(portA.load(JOURNAL_NS_SAVE_AS, "lib-cas")).toBe('{"v":2}');
    expect(mockIdb.observedDurabilities.every((d) => d === "strict")).toBe(true);

    // Part B (P0-6): Synchronous write occurring MID-IndexedDB-flush MUST keep `dirty=true`
    // so the subsequent `flushDurably()` persists the newer write instead of silently dropping it!
    const concurrentBacking = new Map<string, unknown>();
    const tx1Paused = createSignal();
    const releaseTx1 = createSignal();
    const concurrentIdb = createMockIndexedDb(concurrentBacking, {
      onReadWriteTx: async (txIndex) => {
        if (txIndex === 1) {
          tx1Paused.resolve();
          await releaseTx1.promise;
        }
      },
    });
    Object.defineProperty(globalThis, "indexedDB", {
      value: concurrentIdb.factory,
      configurable: true,
      writable: true,
    });

    const writer = createStrictIndexedDbUiStoragePort();
    await writer.hydrate(JOURNAL_NS_COLUMN_PREFS, "recent_imports");
    writer.save(JOURNAL_NS_COLUMN_PREFS, "recent_imports", '{"columns":[{"field_key":"v1"}]}');

    const flush1 = writer.flushDurably(JOURNAL_NS_COLUMN_PREFS, "recent_imports");
    await tx1Paused.promise;

    // A newer synchronous save arrives while tx1 is in-flight!
    writer.save(JOURNAL_NS_COLUMN_PREFS, "recent_imports", '{"columns":[{"field_key":"v2"}]}');
    releaseTx1.resolve();
    await flush1;

    // Next flush MUST still see dirty=true and durably commit v2!
    await writer.flushDurably(JOURNAL_NS_COLUMN_PREFS, "recent_imports");

    const freshReader = createStrictIndexedDbUiStoragePort();
    expect(await freshReader.hydrate(JOURNAL_NS_COLUMN_PREFS, "recent_imports")).toBe(
      '{"columns":[{"field_key":"v2"}]}',
    );
  });
});

describe("Wave 3C Web: Single-Owner TroveUiCoordinatorHandle + Dual-Class Journal (P0-1, P0-3, P0-4, P0-6)", () => {
  it("runs single-owner coordinator with zero standalone duplicates, same-session thumb ack, teardown markAllUnknown before release, Save-As reconcile without Conflict, settleSaveAsCommand, and list_column_preferences persistence", async () => {
    const sharedStorageBacking = new Map<string, string>();
    const libraryIdentity = "lib:v1:web-wave3c-single-owner";
    const coordCalls: Array<Record<string, unknown>> = [];
    const lifecycleEvents: string[] = [];
    let releasedCount = 0;
    let acquiredCount = 0;

    const canonicalPrefs: ListColumnPreferences = {
      columns: [
        {
          field_key: "work.title",
          label: "Title",
          width: 360,
          min_width: 160,
          sortable: true,
          compact_priority: 0,
        },
        {
          field_key: "work.size",
          label: "Size",
          width: 120,
          min_width: 80,
          sortable: true,
          compact_priority: 2,
        },
      ],
    };

    const pageStarted = createSignal();
    const releasePage = createSignal();
    const audioStopped = createSignal();
    const receipts: unknown[] = [];
    const stageSubscriptions: string[] = [];
    const makeBackend = (opts: { readonly blockClone?: boolean; readonly dropRateReceipt?: boolean; readonly settleSaveAsOnReconcile?: boolean } = {}): WorkerWasmBackend => ({
      openLibrary: async (config) => {
        let attachedPort: WebUiStoragePort | null = null;
        let exportedLedger = JSON.stringify({
          version: 1,
          library_identity: libraryIdentity,
          workspace_id: config.workspaceId,
          entries: [],
        });

        const track = <T extends object>(h: T, label: string): T => {
          acquiredCount += 1;
          (h as Record<string, unknown>).__label = label;
          return h;
        };

        const connSnap: ConnectionSnapshot = {
          node_id: "web-node",
          workspace_id: config.workspaceId,
          route_generation: "1",
          phase: "connected",
          capabilities: { local_library: true, local_management: false, remote_media: false, remote_management: false, search_ready: true },
          capability_ceiling: { local_library: true, local_management: false, remote_media: false, remote_management: false, search_ready: true },
          remote_confirmed_watermark: null,
          sync_commits: {},
          reconciling_commands: [],
          last_error: null,
          closed: false,
        };
        let wsSnap: WorkspaceSnapshot = {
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
          generation: "1",
          revision: "1",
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
        const viewForPane = (paneId: string): ViewSessionSnapshot => paneId === "clone"
          ? { ...viewSnap, session_id: "vs-clone", phase: { phase: "idle" } }
          : viewSnap;
        const inspSnap: InspectorSnapshot = { generation: "1", phase: { phase: "empty" }, target: null, detail: null, can_preview: true, can_rate: true };
        let acSnap: ActionCenterSnapshot = { commands: {}, active_by_entity: {}, unresolved_count: 0, latest_undo: null, closed: false };

        const wsStream = createMockStream<string>();
        const connStream = createMockStream<string>();
        const acStream = createMockStream<string>();
        const thumbsStream = createMockStream<string>();
        const thumbsPendingStream = createMockStream<string>();
        const viewStreams = new Map<string, ReturnType<typeof createMockStream<string>>>();
        const mediaStreams = new Map<string, ReturnType<typeof createMockStream<string>>>();
        const inspStreams = new Map<string, ReturnType<typeof createMockStream<string>>>();
        const mediaStates = new Map<string, MediaStageSnapshot>();
        function addMediaPane(mediaPaneId: string, target: MediaOpenTarget) {
          mediaStates.set(mediaPaneId, {
            pane_id: mediaPaneId,
            media_generation: "1",
            phase: { phase: "ready" },
            current_target: target,
            playback: { playing: false, position_ms: 0, duration_ms: 10_000, rate: 1, volume: 1 },
            user_muted: false,
            effective_muted: false,
            audio_owner: true,
            closed: false,
          } as unknown as MediaStageSnapshot);
          wsSnap = {
            ...wsSnap,
            tabs: {
              "tab-1": {
                ...wsSnap.tabs["tab-1"]!,
                root: {
                  node: "split",
                  split_id: "sp-media",
                  axis: "horizontal",
                  ratio: 0.5,
                  first: opts.blockClone ? {
                    node: "leaf",
                    pane_id: "clone",
                    kind: { kind: "view", session_id: "vs-clone", context: { view_id: "recent_imports", layout: "list" } },
                  } : wsSnap.tabs["tab-1"]!.root,
                  second: {
                    node: "leaf",
                    pane_id: mediaPaneId,
                    kind: { kind: "media", position_ms: 0, paused: true, muted: false },
                  },
                },
              },
            },
          };
        }
        const activeViewPanes = new Set<string>();
        const activeMediaPanes = new Set<string>();
        let stopping = false;
        const activeInspectorPanes = new Set<string>();
        const thumbPendingWork: Array<{ session_id: string; generation: string; task_id: string; work: Record<string, unknown> }> = [
          {
            session_id: "coord-thumbs-sess",
            generation: "1",
            task_id: "901",
            work: {
              kind: "evict_cache_entry",
              key: { file_hash: "stale-h", derivation_kind: "image_preview", pixel_tier: "small" },
            },
          },
        ];
        let thumbSnap = { viewport_id: "coord", generation: "1", ready_leases: [], pending_work: thumbPendingWork };

        const forbidStandalone = (name: string) => () => {
          throw new Error(`P0-1 split-brain violation: standalone ${name}() MUST NOT be called when openCoordinator exists!`);
        };

        const app = track(
          {
            saveAsLibraryIdentity: () => libraryIdentity,
            exportPendingSaveAsLedgerJson: () => exportedLedger,
            restorePendingSaveAsLedgerJson: (raw: string) => {
              exportedLedger = raw;
            },
            attachStoragePort: (port: WebUiStoragePort) => {
              attachedPort = port;
              lifecycleEvents.push("app:attachStoragePort");
            },
            openCommandJournal: (_path: string | null) => {
              if (!attachedPort) throw new Error("attachStoragePort must be called before openCommandJournal(null)");
              lifecycleEvents.push("app:openCommandJournal");
              return track(makeRustCommandJournalMock(attachedPort, lifecycleEvents), "commandJournal");
            },
            loadListColumnPreferencesJson: (k: string) => attachedPort?.load(JOURNAL_NS_COLUMN_PREFS, k) ?? null,
            saveListColumnPreferencesJson: (k: string, json: string) => attachedPort?.save(JOURNAL_NS_COLUMN_PREFS, k, json),
            openCoordinator: () =>
              track(
                {
                  snapshotJson: () =>
                    JSON.stringify({
                      active_view_pane_ids: Array.from(activeViewPanes),
                      active_media_pane_ids: Array.from(activeMediaPanes),
                      active_inspector_pane_ids: Array.from(activeInspectorPanes),
                      closed: false,
                    }),
                  workspaceSnapshotJson: () => JSON.stringify(wsSnap),
                  workspaceStatesJson: () => wsStream,
                  dispatchWorkspaceJson: async (intentJson: string) => {
                    const intent = JSON.parse(intentJson) as { kind: string; pane_id?: string };
                    if (intent.kind === "close_pane" && intent.pane_id && mediaStates.has(intent.pane_id)) {
                      // Remove media pane from workspace split back to single view leaf
                      wsSnap = {
                        ...wsSnap,
                        tabs: {
                          "tab-1": {
                            ...wsSnap.tabs["tab-1"]!,
                            root: {
                              node: "leaf",
                              pane_id: "pane-view-1",
                              kind: { kind: "view", session_id: "vs-1", context: { view_id: "recent_imports", layout: "list" } },
                            },
                          },
                        },
                      };
                      wsStream.push(JSON.stringify(wsSnap));
                    }
                    return JSON.stringify(wsSnap);
                  },
                  connectionSnapshotJson: () => JSON.stringify(connSnap),
                  connectionStatesJson: () => connStream,
                  dispatchConnectionJson: async () => JSON.stringify(connSnap),
                  actionCenterSnapshotJson: () => JSON.stringify(acSnap),
                  actionCenterStatesJson: () => acStream,
                  dispatchActionJson: async (intentJson: string) => {
                    const intent = JSON.parse(intentJson) as Record<string, unknown>;
                    if (opts.dropRateReceipt && intent.command_id === "cmd-web-rate-lost") {
                      throw { code: "unavailable", message: "simulated dropped transport receipt" };
                    }
                    const cid = String(intent.command_id ?? intent.new_command_id ?? "cmd-x");
                    if (intent.kind === "rate_work" || intent.kind === "dispatch_undo" || intent.kind === "dispatch") {
                      acSnap = {
                        ...acSnap,
                        unresolved_count: Object.keys(acSnap.commands).length + 1,
                        commands: {
                          ...acSnap.commands,
                          [cid]: {
                            command_id: cid,
                            category: "work_write",
                            action_key: String(intent.action_key ?? "work.rate"),
                            target_entity_id: String(
                              intent.work_id ??
                                (intent.frozen as { target_entity_id?: string })?.target_entity_id ??
                                "work-77",
                            ),
                            frozen:
                              (intent.frozen as ActionCenterSnapshot["commands"][string]["frozen"]) ?? {
                                target_entity_id: "work-77",
                                params: {},
                              },
                            idempotent_reconcilable: true,
                            status: { status: "pending" },
                            created_at_ms: 1000,
                            updated_at_ms: 1000,
                          },
                        },
                      };
                      acStream.push(JSON.stringify(acSnap));
                    }
                    return JSON.stringify(acSnap);
                  },
                  dispatchThumbnailsJson: async () => JSON.stringify(thumbSnap),
                  activeMediaForPane: () => null,
                  thumbnailsSnapshotJson: () => JSON.stringify(thumbSnap),
                  thumbnailsStatesJson: () => thumbsStream,
                  thumbnailsPendingWorkJson: () => JSON.stringify(thumbPendingWork),
                  thumbnailsPendingUpdatesJson: () => thumbsPendingStream,
                  completeThumbnailWorkJson: async (taskRef: WorkerTaskRef, _replyJson: string) => {
                    expect(taskRef.sessionId).toBe("coord-thumbs-sess");
                    const idx = thumbPendingWork.findIndex((w) => BigInt(w.task_id) === taskRef.taskId);
                    if (idx !== -1) thumbPendingWork.splice(idx, 1);
                    thumbSnap = { ...thumbSnap, generation: String(BigInt(thumbSnap.generation) + 1n), pending_work: [...thumbPendingWork] };
                    return JSON.stringify(thumbSnap);
                  },
                  acknowledgeThumbnailBatch: (tasks: WorkerTaskRef[]) => {
                    // P0-1: Assert EVERY acknowledged task belongs to the coordinator's OWN thumbnail session!
                    for (const t of tasks) {
                      expect(t.sessionId).toBe("coord-thumbs-sess");
                    }
                    coordCalls.push({ op: "acknowledge_thumbnail_batch", count: tasks.length, sessionIds: tasks.map((t) => t.sessionId) });
                    return tasks.length;
                  },
                  viewSnapshotJson: (paneId: string) => JSON.stringify(viewForPane(paneId)),
                  viewRowUpdates: (paneId: string) => ({
                    async *[Symbol.asyncIterator]() {
                      const view = viewForPane(paneId);
                      yield { sessionId: view.session_id, base: null, lists: [], snapshot: {
                        revision: BigInt(view.revision), generation: BigInt(view.generation), json: JSON.stringify(view),
                      } };
                    },
                  }),
                  viewStatesJson: (paneId: string) => {
                    let s = viewStreams.get(paneId);
                    if (!s) {
                      s = createMockStream<string>();
                      viewStreams.set(paneId, s);
                    }
                    return s;
                  },
                  dispatchViewJson: async (paneId: string, intentJson: string) => {
                    const intent = JSON.parse(intentJson);
                    if (paneId === "clone" && intent.kind === "request_page") {
                      pageStarted.resolve();
                      await releasePage.promise;
                      return JSON.stringify({ ...viewSnap, session_id: "vs-clone" });
                    }
                    if (intent.kind === "open_media") {
                      const target = intent.row_id === "r-reused" ? replacementTarget : { ...mediaTarget, row_id: intent.row_id };
                      const existing = mediaStates.get("routed-media");
                      if (existing && activeMediaPanes.has("routed-media")) {
                        const updated = { ...existing, current_target: target, media_generation: String(BigInt(existing.media_generation) + 1n) };
                        mediaStates.set("routed-media", updated);
                        mediaStreams.get("routed-media")?.push(JSON.stringify(updated));
                      } else {
                        addMediaPane("routed-media", target);
                        wsStream.push(JSON.stringify(wsSnap));
                      }
                    }
                    return JSON.stringify(viewSnap);
                  },
                  mediaStageSnapshotJson: (paneId: string) =>
                    JSON.stringify(
                      mediaStates.get(paneId) ?? {
                        pane_id: paneId,
                        media_generation: "0",
                        phase: { phase: "empty" },
                        current_target: null,
                        playback: { playing: false, position_ms: 0, duration_ms: null, rate: 1, volume: 1 },
                        user_muted: false,
                        effective_muted: false,
                        audio_owner: false,
                        closed: false,
                      },
                    ),
                  mediaStageStatesJson: (paneId: string) => {
                    if (opts.blockClone) stageSubscriptions.push(paneId);
                    let s = mediaStreams.get(paneId);
                    if (!s) {
                      s = createMockStream<string>();
                      mediaStreams.set(paneId, s);
                    }
                    return s;
                  },
                  dispatchMediaStageJson: async (paneId: string) =>
                    JSON.stringify(mediaStates.get(paneId) ?? { pane_id: paneId }),
                  mediaStagePendingWorkJson: (paneId: string) => JSON.stringify(stopping && activeMediaPanes.has(paneId)
                    ? [{ session_id: "stage", generation: "1", task_id: "42", work: { kind: "stop_audio" } }]
                    : []),
                  completeMediaStageWorkJson: async (paneId: string, task: WorkerTaskRef, reply: string) => {
                    receipts.push({ paneId, task, reply: JSON.parse(reply) });
                    stopping = false;
                    audioStopped.resolve();
                    return JSON.stringify(mediaStates.get(paneId) ?? { pane_id: paneId });
                  },
                  acknowledgeMediaStageWork: () => true,
                  inspectorSnapshotJson: () => JSON.stringify(inspSnap),
                  inspectorStatesJson: (paneId: string) => {
                    let s = inspStreams.get(paneId);
                    if (!s) {
                      s = createMockStream<string>();
                      inspStreams.set(paneId, s);
                    }
                    return s;
                  },
                  dispatchInspectorJson: async () => JSON.stringify(inspSnap),
                  reconcilePanesJson: async () => {
                    coordCalls.push({ op: "reconcile_panes" });
                    const desiredViews = new Set<string>();
                    const desiredMedia = new Set<string>();
                    const walk = (node: WorkspaceSnapshot["tabs"][string]["root"]) => {
                      if (node.node === "leaf") {
                        if (node.kind.kind === "view") desiredViews.add(node.pane_id);
                        else desiredMedia.add(node.pane_id);
                      } else {
                        walk(node.first);
                        walk(node.second);
                      }
                    };
                    for (const tab of Object.values(wsSnap.tabs)) walk(tab.root);

                    const spawnedViews = [...desiredViews].filter((id) => !activeViewPanes.has(id));
                    const retiredViews = [...activeViewPanes].filter((id) => !desiredViews.has(id));
                    const spawnedMedia = [...desiredMedia].filter((id) => !activeMediaPanes.has(id));
                    const retiredMedia = [...activeMediaPanes].filter((id) => !desiredMedia.has(id));
                    const spawnedInsp = [...desiredViews].filter((id) => !activeInspectorPanes.has(id));
                    const retiredInsp = [...activeInspectorPanes].filter((id) => !desiredViews.has(id));

                    for (const id of spawnedViews) activeViewPanes.add(id);
                    for (const id of retiredViews) activeViewPanes.delete(id);
                    for (const id of spawnedMedia) activeMediaPanes.add(id);
                    for (const id of retiredMedia) activeMediaPanes.delete(id);
                    for (const id of spawnedInsp) activeInspectorPanes.add(id);
                    for (const id of retiredInsp) activeInspectorPanes.delete(id);

                    return JSON.stringify({
                      spawned_view_panes: spawnedViews,
                      spawned_media_panes: spawnedMedia,
                      spawned_inspector_panes: spawnedInsp,
                      retired_view_panes: retiredViews,
                      retired_media_panes: retiredMedia,
                      retired_inspector_panes: retiredInsp,
                      retirement_errors: [],
                    });
                  },
                  openMediaFromViewJson: async (tabId: string, viewPaneId: string, targetJson: string) => {
                    const target = JSON.parse(targetJson) as MediaOpenTarget;
                    const mediaPaneId = `media-${viewPaneId}`;
                    coordCalls.push({ op: "open_media_from_view", tabId, viewPaneId, target });
                    addMediaPane(mediaPaneId, target);
                    return mediaPaneId;
                  },
                  resolveWorkRatingContextJson: (workId: string) =>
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
                  close: async () => {
                    coordCalls.push({ op: "coordinator_close" });
                    if (opts.blockClone) {
                      stopping = true;
                      await Promise.race([audioStopped.promise, Bun.sleep(200)]);
                    }
                    wsStream.close();
                    connStream.close();
                    acStream.close();
                    thumbsStream.close();
                    thumbsPendingStream.close();
                    for (const s of viewStreams.values()) s.close();
                    for (const s of mediaStreams.values()) s.close();
                    for (const s of inspStreams.values()) s.close();
                    if (stopping) return { clean: false, errors: ["StoppingAudio"] };
                    return { clean: true, errors: [] };
                  },
                },
                "coordinator",
              ),
            // P0-1: Standalone openers MUST NEVER be invoked when `openCoordinator` exists!
            openConnection: forbidStandalone("openConnection"),
            openWorkspace: forbidStandalone("openWorkspace"),
            openActionCenter: forbidStandalone("openActionCenter"),
            openThumbnails: forbidStandalone("openThumbnails"),
            openInspector: forbidStandalone("openInspector"),
            openView: forbidStandalone("openView"),
            openMediaStage: forbidStandalone("openMediaStage"),
            openViewEditor: async (existingViewId: string | null) => {
              let activeCheckpoint: { token: string; commandId: string; libraryIdentity: string } | null = null;
              const restoredEntries = (JSON.parse(exportedLedger) as { entries?: Array<[unknown, { command_id: string; new_name?: string }]> }).entries ?? [];
              const existingPending = restoredEntries[0]?.[1];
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
                ...(existingPending
                  ? {
                      pending_save_as: {
                        command_id: existingPending.command_id,
                        source_item_id: existingViewId,
                        new_name: existingPending.new_name ?? "Saved Favorites",
                        spec: { version: 1, name: "Recent", source: { kind: "Works" }, presentation: { layout: "list" } },
                        awaiting_reconcile: true,
                      },
                    }
                  : {}),
              };
              const base = makeSimpleSession(initialEd, (intent, cur) => {
                if (intent.kind === "save_as") {
                  const cid = String(intent.command_id ?? "cmd-web-save-as-1");
                  exportedLedger = JSON.stringify({
                    version: 1,
                    library_identity: libraryIdentity,
                    workspace_id: config.workspaceId,
                    entries: [
                      [
                        { workspace_id: config.workspaceId, source_item_id: existingViewId },
                        {
                          command_id: cid,
                          source_item_id: existingViewId,
                          new_name: String(intent.new_name ?? "Copy"),
                          spec: cur.draft,
                          awaiting_reconcile: true,
                          reason: null,
                        },
                      ],
                    ],
                  });
                  activeCheckpoint = { token: "tok-web-sa-1", commandId: cid, libraryIdentity };
                } else if (intent.kind === "reconcile_pending_save_as") {
                  const cid = cur.pending_save_as?.command_id ?? "cmd-web-save-as-1";
                  if (opts.settleSaveAsOnReconcile) {
                    // Emit checkpoint FIRST while entry is still in exportedLedger (matching real Rust);
                    // once `confirmSaveAsCheckpoint` commits, settle `exportedLedger` to `entries: []`!
                    activeCheckpoint = { token: "tok-web-sa-reconcile", commandId: cid, libraryIdentity };
                    return { ...cur, pending_save_as: undefined };
                  }
                }
                return cur;
              });
              return track(
                {
                  ...base,
                  saveAsCheckpoint: () => activeCheckpoint,
                  confirmSaveAsCheckpoint: (tok: string, raw: string | null) => {
                    if (!activeCheckpoint || tok !== activeCheckpoint.token || !raw) return false;
                    const wasReconcile = tok === "tok-web-sa-reconcile";
                    activeCheckpoint = null;
                    if (wasReconcile && opts.settleSaveAsOnReconcile) {
                      exportedLedger = JSON.stringify({
                        version: 1,
                        library_identity: libraryIdentity,
                        workspace_id: config.workspaceId,
                        entries: [],
                      });
                    }
                    return true;
                  },
                },
                "viewEditor",
              );
            },
            listViewsJson: async () => JSON.stringify({ builtin: [], persisted: [] }),
            close: async () => ({ clean: true, errors: [] }),
          },
          "app",
        );

        const library = track(
          {
            beginClose: () => {},
            close: async () => ({ clean: true, errors: [], mediaDrained: true, clientLocalDrained: true }),
          },
          "library",
        );
        return { library, app };
      },
      releaseReference: (handle: unknown) => {
        releasedCount += 1;
        const label = (handle as { __label?: string } | null)?.__label;
        if (label) lifecycleEvents.push(`release:${label}`);
      },
      closeWasmRuntime: async () => {},
    });

    const makeFreshEmptyLedgerStorage = () => {
      const m = new Map<string, string>();
      return {
        load: async (id: string) => m.get(id) ?? null,
        commit: async (id: string, prev: string | null, next: string) => {
          if ((m.get(id) ?? null) !== prev) throw new Error("CAS conflict");
          m.set(id, next);
        },
      };
    };

    // Worker #2 uses a BRAND-NEW empty legacy `ledgerStorage` so Save-As MUST restore
    // purely from `TroveUiCommandJournal.loadSaveAsLedgerJson` over `sharedStorageBacking` (P0-3)!
    const w1 = createInMemoryWorkerTransport(makeBackend({ dropRateReceipt: true }), {
      storagePort: createMemoryUiStoragePort(sharedStorageBacking),
      ledgerStorage: makeFreshEmptyLedgerStorage(),
    });
    const client1 = createWebTroveHostClient({ client: new TroveUiWorkerClient(w1.transport) });
    await client1.connectOpfsLocal({ workspaceId: "ws-w3c", storageKey: "k-w3c" });

    // Coordinator single-owner operations + same-session thumbnail batch ack!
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
    const replacementTarget: MediaOpenTarget = {
      ...mediaTarget,
      row_id: "r-reused",
      file_id: "f-2",
      title: "Next.mp4",
      expected_hash: "h-2",
      expected_size: 4096,
    };
    // A Rust bridge can spawn a pane via the workspace stream without a host workspace command.
    const routedStage = client1.getMediaStageStore("routed-media");
    const stageMounted = createSignal();
    const unsubscribe = routedStage.subscribe(() => stageMounted.resolve());
    await client1.dispatchView("vs-1", { kind: "open_media", row_id: "r-auto", member_index: null });
    await stageMounted.promise;
    unsubscribe();
    expect(client1.workspaceStore.getSnapshot().tabs["tab-1"]!.root.node).toBe("split");
    expect(routedStage.getSnapshot().current_target).toEqual({ ...mediaTarget, row_id: "r-auto" });
    // Reusing the stage only publishes a media update, without another workspace frame.
    const reused = createSignal();
    const stopReused = routedStage.subscribe(() => {
      if (routedStage.getSnapshot().current_target?.row_id === "r-reused") reused.resolve();
    });
    await client1.dispatchView("vs-1", { kind: "open_media", row_id: "r-reused", member_index: null });
    await reused.promise;
    stopReused();
    expect(routedStage.getSnapshot().current_target).toEqual(replacementTarget);
    expect(routedStage.getSnapshot().media_generation).toBe("2");
    expect(coordCalls.filter((c) => c.op === "open_media_from_view")).toEqual([]);
    await client1.dispatchWorkspace({ kind: "close_pane", pane_id: "routed-media" });

    expect(await client1.openMediaFromView!("tab-1", "pane-view-1", mediaTarget)).toBe("media-pane-view-1");
    expect(client1.getMediaStageStore("media-pane-view-1").getSnapshot().current_target?.row_id).toBe("r-1");
    expect(coordCalls.some((c) => c.op === "acknowledge_thumbnail_batch")).toBe(true);

    await client1.reportPaneThumbnailRange!("pane-view-1", 5, 25, 4, "image_preview", "small");

    // P0-6: Real ListColumnPreferences persisted under `"list_column_preferences"`
    await client1.saveListColumnPreferences!("recent_imports", canonicalPrefs);
    expect(await client1.loadListColumnPreferences!("recent_imports")).toEqual(canonicalPrefs);
    expect(sharedStorageBacking.has(`${JOURNAL_NS_COLUMN_PREFS}\0recent_imports`)).toBe(true);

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

    // 2. Ordinary undo + frozen-target remaining pending across close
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

    // 3. Class A Save-As checkpoint committed via opaque ticket + commitSaveAsCheckpointToken
    await client1.openViewEditor("recent_imports");
    await client1.dispatchViewEditor({
      kind: "save_as",
      new_name: "Saved Favorites",
      command_id: "cmd-web-save-as-1",
    } as Parameters<typeof client1.dispatchViewEditor>[0]);

    // Pane retirement via workspace close_pane
    await client1.dispatchWorkspace({ kind: "close_pane", pane_id: "media-pane-view-1" });

    // P0-4: Closing Worker #1 MUST run `mark_all_ordinary_unknown` BEFORE releasing `commandJournal`!
    const close1 = await client1.close();
    expect(close1.clean).toBe(true);
    expect(coordCalls.some((c) => c.op === "coordinator_close")).toBe(true);
    expect(releasedCount).toBe(acquiredCount);

    const markIdx = lifecycleEvents.lastIndexOf("journal:mark_all_ordinary_unknown:ws-w3c");
    const releaseJournalIdx = lifecycleEvents.indexOf("release:commandJournal");
    expect(markIdx).toBeGreaterThanOrEqual(0);
    expect(releaseJournalIdx).toBeGreaterThan(markIdx);

    // Persisted ordinary commands on disk are already marked `unknown_awaiting_reconcile`!
    const rawOrdinaryAfterClose = JSON.parse(
      sharedStorageBacking.get(`${JOURNAL_NS_ORDINARY}\0ws-w3c`) ?? "[]",
    ) as Array<{ command_id: string; status: string }>;
    expect(rawOrdinaryAfterClose.every((e) => e.status === "unknown_awaiting_reconcile")).toBe(true);

    // Worker #2 (fresh restart on SAME durable UiStoragePort, fresh empty legacy ledgerStorage):
    // Verify column prefs, ordinary commands, AND Save-As recovery + reconcile without `Conflict` + `settleSaveAsCommand`!
    const w2 = createInMemoryWorkerTransport(
      makeBackend({ dropRateReceipt: false, settleSaveAsOnReconcile: true }),
      {
        storagePort: createMemoryUiStoragePort(sharedStorageBacking),
        ledgerStorage: makeFreshEmptyLedgerStorage(),
      },
    );
    const client2 = createWebTroveHostClient({ client: new TroveUiWorkerClient(w2.transport) });
    await client2.connectOpfsLocal({ workspaceId: "ws-w3c", storageKey: "k-w3c" });

    expect(await client2.loadListColumnPreferences!("recent_imports")).toEqual(canonicalPrefs);

    const recoveredSaveAs = (await client2.workerClient.findPendingSaveAsByCommandId(
      "cmd-web-save-as-1",
    )) as { command?: { command_id: string; new_name: string } } | null;
    expect(recoveredSaveAs?.command?.command_id).toBe("cmd-web-save-as-1");
    expect(recoveredSaveAs?.command?.new_name).toBe("Saved Favorites");

    const ordinary = await client2.workerClient.listPendingOrdinaryCommands();
    expect(ordinary.map((e) => e.command_id).sort()).toEqual([
      "cmd-web-frozen-1",
      "cmd-web-rate-lost",
      "cmd-web-undo-1",
    ]);

    // P0-3: Reconciling the restored Save-As entry MUST reuse the existing durable journal record
    // WITHOUT throwing `Conflict`, AND settle it via `settleSaveAsCommand` so the ledger becomes empty!
    await client2.openViewEditor("recent_imports");
    await client2.reconcilePendingSaveAs();
    expect(lifecycleEvents).toContain("journal:settle_save_as:cmd-web-save-as-1");
    expect(await client2.workerClient.findPendingSaveAsByCommandId("cmd-web-save-as-1")).toBeNull();
    expect(sharedStorageBacking.get(`${JOURNAL_NS_SAVE_AS}\0${libraryIdentity}`) ?? null).toBeNull();

    const close2 = await client2.close();
    expect(close2.clean).toBe(true);
    expect(releasedCount).toBe(acquiredCount);

    // Rust already owns both panes while the cloned view's first page is blocked.
    const w3 = createInMemoryWorkerTransport(makeBackend({ blockClone: true }), {
      storagePort: createMemoryUiStoragePort(new Map()),
      ledgerStorage: makeFreshEmptyLedgerStorage(),
    });
    const client3 = createWebTroveHostClient({ client: new TroveUiWorkerClient(w3.transport) });
    await client3.connectOpfsLocal({ workspaceId: "ws-w3c", storageKey: "k-w3c" });
    const reply = { kind: "audio_stopped", error: null };
    client3.onFact((fact) => {
      if (fact.kind === "stop_audio" && fact.sessionKey) {
        void client3.settleMediaStageWork(fact.sessionKey, (fact.payload as { taskId: string }).taskId, reply);
      }
    });
    await client3.dispatchView("vs-1", { kind: "open_media", row_id: "r-auto", member_index: null });
    await pageStarted.promise;
    expect(stageSubscriptions).toEqual([]);
    const closing = client3.close();
    const report = await Promise.race([closing, Bun.sleep(500).then(() => null)]);
    releasePage.resolve();
    await closing;
    await Bun.sleep(0);
    expect(receipts).toEqual([{
      paneId: "routed-media",
      task: { sessionId: "stage", generation: 1n, taskId: 42n },
      reply,
    }]);
    expect(report?.clean).toBe(true);
    expect(stageSubscriptions).toEqual(["routed-media"]);
    expect(releasedCount).toBe(acquiredCount);
  });
});

describe("Wave 3C Web: TroveUiPortableManagement (statesJson stream, web_worker_bridge & R3 host-claim) (P0-2)", () => {
  it("subscribes to portable.statesJson() for async updates, cancels+awaits pump before close, redacts secrets, and handles R3 claim-vs-close race", async () => {
    const secretUrl = "https://private.invalid/sub?token=TOP_SECRET_WEB_TOKEN_999";
    let fetchCalls = 0;

    // Part A: `web_worker_bridge` transport callback executes ConnectRPC HTTPS and redacts secret URLs!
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

    // Part A2 (P0-2): `attachPortableManagement` on `web_worker_bridge` handle subscribes to
    // `portable.statesJson()`, delivers async snapshots to `onSnapshotJson`, and cancels+awaits
    // the states pump cleanly BEFORE `portable.close()`!
    const statesStream = createMockStream<string>();
    const receivedAsyncSnapshots: string[] = [];
    const receivedAsyncSignal = createSignal();
    const orderEvents: string[] = [];

    const origCancel = statesStream.cancel!.bind(statesStream);
    statesStream.cancel = () => {
      orderEvents.push("states_stream:cancel");
      origCancel();
    };

    const transportPortableHandle: WorkerPortableManagementHandle = {
      snapshotJson: () => JSON.stringify({ subscriptions: {}, routes: {}, activity: {} }),
      statesJson: () => statesStream,
      transportKind: () => "web_worker_bridge",
      dispatchSubscriptionsJson: async () => "{}",
      dispatchRoutesJson: async () => "{}",
      dispatchActivityJson: async () => "{}",
      revokeAuthorization: () => {},
      close: async () => {
        orderEvents.push("portable:close");
        statesStream.close();
        return { clean: true, errors: [] };
      },
    };

    execA.attachPortableManagement(transportPortableHandle, {
      onSnapshotJson: (snapJson) => {
        receivedAsyncSnapshots.push(snapJson);
        receivedAsyncSignal.resolve();
      },
      onAuthRevoked: () => {},
    });

    const asyncPayload = JSON.stringify({
      subscriptions: { groups: [{ provider_id: "async.provider" }] },
      routes: { pools: [{ id: "async-pool" }] },
      activity: { jobs: [{ run_command_id: "async-job-1" }] },
    });
    statesStream.push(asyncPayload);
    await receivedAsyncSignal.promise;
    expect(receivedAsyncSnapshots).toEqual([asyncPayload]);

    await execA.close();
    await transportPortableHandle.close();
    expect(orderEvents).toEqual(["states_stream:cancel", "portable:close"]);

    // Part B: R3 Host-Claim `TroveUiPortableManagement` claim-vs-close race spawns ZERO fetches & calls acknowledgeCancelledBatch!
    const claimStarted = createSignal();
    const releaseClaim = createSignal();
    const cancelledRouteIds: bigint[] = [];
    const routesStream = createMockStream<string>();
    const subsStream = createMockStream<string>();
    const claimStatesStream = createMockStream<string>();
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
      statesJson: () => claimStatesStream,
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
        claimStatesStream.close();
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
    expect(claimStatesStream.isCancelled()).toBe(true);
    expect(fetchCalls).toBe(2);
  });
});
