/**
 * Thin browser durable storage adapter (`UiStoragePort`) and Rust
 * `TroveUiCommandJournal` bridge for the Dedicated Web Worker.
 *
 * Production Web strictly uses `{ durability: "strict" }` single-transaction
 * IndexedDB CAS (or dual-slot checksummed OPFS for workspace blobs) and NEVER
 * falls back to a volatile in-memory `Map` when browser durable storage is
 * unavailable. All Save-As CAS checkpoint logic, ordinary command journal state
 * transitions, and restart/lost-receipt recovery by original `command_id` live
 * in Rust `TroveUiCommandJournal`.
 */

import { normalizeItemVersion, normalizeUndoToken } from "@trove/panels";
import type {
  ActionCategory,
  ActionCenterSnapshot,
  ActionIntent,
  ActionRecord,
  FrozenActionTarget,
  ListColumnPreferences,
} from "@trove/panels";

export const JOURNAL_NS_ORDINARY = "ordinary_commands";
export const JOURNAL_NS_SAVE_AS = "save_as_ledger";
export const JOURNAL_NS_COLUMN_PREFS = "list_column_preferences";

export interface PersistedCommandEntry {
  readonly command_id: string;
  readonly workspace_id: string;
  readonly category: ActionCategory;
  readonly action_key: string;
  readonly target_entity_id: string;
  readonly frozen: FrozenActionTarget;
  readonly idempotent_reconcilable: boolean;
  readonly created_at_ms: number;
  readonly status: "queued" | "pending" | "unknown_awaiting_reconcile";
  readonly replay_intent?: ActionIntent;
}

export interface WebCommandJournalStorage {
  readonly load: (workspaceId: string) => Promise<readonly PersistedCommandEntry[]>;
  readonly save: (workspaceId: string, entries: readonly PersistedCommandEntry[]) => Promise<void>;
}

export interface WebOpaqueLedgerStorage {
  readonly load: (libraryIdentityKey: string) => Promise<string | null>;
  readonly save: (libraryIdentityKey: string, opaqueJson: string | null) => Promise<void>;
}

/**
 * Synchronous `UiStoragePort` contract exported by Wave 3A Rust FFI
 * (`crates/trove-ffi/src/ui/storage.rs`) paired with async IndexedDB CAS
 * hydration & strict `{ durability: "strict" }` commit hooks.
 */
export interface WebUiStoragePort {
  readonly load: (namespace: string, key: string) => string | null;
  readonly save: (namespace: string, key: string, payload: string | null) => void;
  readonly compareAndSwap: (
    namespace: string,
    key: string,
    expected: string | null,
    next: string | null,
  ) => boolean;
  readonly hydrate: (namespace: string, key: string) => Promise<string | null>;
  readonly flushDurably: (namespace: string, key: string) => Promise<void>;
  readonly compareAndSwapDurably: (
    namespace: string,
    key: string,
    expected: string | null,
    next: string | null,
  ) => Promise<boolean>;
}

/** UniFFI handle mirroring Rust `TroveUiCommandJournal`. */
export interface RustCommandJournalHandle {
  readonly loadOrdinaryJson: (workspaceId: string) => string;
  readonly recordOrdinaryPendingJson: (entryJson: string) => void;
  readonly markAllOrdinaryUnknownJson: (workspaceId: string) => string;
  readonly removeOrdinaryCommands: (workspaceId: string, commandIds: string[]) => number;
  readonly syncFromActionSnapshotJson: (workspaceId: string, snapshotJson: string) => string;
  readonly loadSaveAsLedgerJson?: (libraryIdentity: string) => string;
  readonly prepareSaveAsCheckpointJson?: (
    libraryIdentity: string,
    token: string,
    keyJson: string,
    commandJson: string,
  ) => string;
  readonly commitSaveAsCheckpointJson?: (ticketJson: string) => void;
  readonly commitSaveAsCheckpointToken?: (token: string) => void;
  readonly settleSaveAsCommand?: (
    libraryIdentity: string,
    workspaceId: string,
    sourceItemId: string | null,
    commandId: string,
  ) => boolean;
  readonly findSaveAsByCommandIdJson?: (libraryIdentity: string, commandId: string) => string | null;
  readonly loadColumnPreferencesJson?: (scopeKey: string) => string | null;
  readonly saveColumnPreferencesJson?: (scopeKey: string, prefsJson: string) => void;
}

export class OpaqueLedgerStorageError extends Error {
  readonly kind: "corrupt" | "io_error";
  constructor(kind: "corrupt" | "io_error", message: string) {
    super(message);
    this.name = "OpaqueLedgerStorageError";
    this.kind = kind;
  }
}

export interface BrowserOpaqueStorageOptions {
  readonly namespace?: string;
  readonly dirName?: string;
  readonly dbName?: string;
  readonly storeName?: string;
}

export function matchesCommand(entry: PersistedCommandEntry, record: ActionRecord): boolean {
  return (
    entry.command_id === record.command_id &&
    entry.target_entity_id === record.target_entity_id &&
    entry.category === record.category &&
    entry.action_key === record.action_key
  );
}

function normalizePersistedEntry(entry: PersistedCommandEntry): PersistedCommandEntry {
  const frozen: FrozenActionTarget =
    entry.frozen.expected_version != null
      ? { ...entry.frozen, expected_version: normalizeItemVersion(entry.frozen.expected_version) }
      : entry.frozen;
  let replay = entry.replay_intent;
  if (replay?.kind === "rate_work") {
    replay = {
      ...replay,
      expected_version:
        replay.expected_version != null ? normalizeItemVersion(replay.expected_version) : null,
    };
  } else if (replay?.kind === "dispatch_undo") {
    replay = { ...replay, undo_token: normalizeUndoToken(replay.undo_token) };
  } else if (replay?.kind === "dispatch" && replay.frozen.expected_version != null) {
    replay = {
      ...replay,
      frozen: { ...replay.frozen, expected_version: normalizeItemVersion(replay.frozen.expected_version) },
    };
  }
  return { ...entry, frozen, ...(replay !== undefined ? { replay_intent: replay } : {}) };
}

function parseEntries(raw: string | null | undefined): readonly PersistedCommandEntry[] {
  if (!raw || raw.trim().length === 0) return [];
  const parsed = JSON.parse(raw) as unknown;
  return Array.isArray(parsed) ? (parsed as PersistedCommandEntry[]).map(normalizePersistedEntry) : [];
}

export function persistedEntryToActionRecord(
  entry: PersistedCommandEntry,
  reason = "restored_after_restart",
): ActionRecord {
  const n = normalizePersistedEntry(entry);
  return {
    command_id: n.command_id,
    category: n.category,
    action_key: n.action_key,
    target_entity_id: n.target_entity_id,
    frozen: n.frozen,
    idempotent_reconcilable: n.idempotent_reconcilable,
    status: { status: "unknown_awaiting_reconcile", reason },
    created_at_ms: n.created_at_ms,
    updated_at_ms: n.created_at_ms,
  };
}

export async function sha256Hex(input: string): Promise<string> {
  const digest = await crypto.subtle.digest("SHA-256", new TextEncoder().encode(input));
  return Array.from(new Uint8Array(digest), (b) => b.toString(16).padStart(2, "0")).join("");
}

// ---------------------------------------------------------------------------
// Strict Single-Transaction `{ durability: "strict" }` IndexedDB CAS Primitives
// ---------------------------------------------------------------------------

export function openJournalIndexedDb(
  dbName = "trove-web-command-journal",
  storeName = "workspaces",
): Promise<IDBDatabase | null> {
  const idb = (globalThis as { indexedDB?: IDBFactory }).indexedDB;
  if (!idb || typeof idb.open !== "function") return Promise.resolve(null);
  return new Promise((resolve, reject) => {
    try {
      const req = idb.open(dbName, 1);
      req.onupgradeneeded = () => {
        if (!req.result.objectStoreNames.contains(storeName)) {
          req.result.createObjectStore(storeName);
        }
      };
      req.onsuccess = () => resolve(req.result);
      req.onerror = () => reject(req.error ?? new Error("IndexedDB open failed"));
    } catch (error) {
      reject(error);
    }
  });
}

async function idbTransact(
  key: IDBValidKey,
  opts: {
    readonly dbName?: string;
    readonly storeName?: string;
    readonly mode: "readonly" | "readwrite";
    readonly write?: (current: string | null) => { readonly commit: boolean; readonly next: string | null };
  },
): Promise<{ readonly ok: boolean; readonly value: string | null }> {
  const storeName = opts.storeName ?? "workspaces";
  const db = await openJournalIndexedDb(opts.dbName ?? "trove-web-command-journal", storeName);
  if (!db) {
    throw new OpaqueLedgerStorageError(
      "io_error",
      "IndexedDB unavailable; refusing volatile memory fallback",
    );
  }
  try {
    return await new Promise((resolve, reject) => {
      const tx =
        opts.mode === "readwrite"
          ? db.transaction(storeName, "readwrite", { durability: "strict" })
          : db.transaction(storeName, "readonly");
      const store = tx.objectStore(storeName);
      const req = store.get(key);
      let current: string | null = null;
      let casOk = true;
      tx.onabort = () => {
        if (!casOk) {
          resolve({ ok: false, value: current });
        } else {
          reject(tx.error ?? new OpaqueLedgerStorageError("io_error", "IndexedDB transaction aborted"));
        }
      };
      tx.onerror = () => reject(tx.error ?? new OpaqueLedgerStorageError("io_error", "IndexedDB error"));
      tx.oncomplete = () => resolve({ ok: casOk, value: current });
      req.onsuccess = () => {
        if (req.result !== undefined && typeof req.result !== "string") {
          tx.abort();
          return;
        }
        current = req.result ?? null;
        if (opts.mode === "readwrite" && opts.write) {
          const decision = opts.write(current);
          if (!decision.commit) {
            casOk = false;
            tx.abort();
            return;
          }
          if (decision.next === null) store.delete(key);
          else store.put(decision.next, key);
          current = decision.next;
        }
      };
    });
  } finally {
    db.close();
  }
}

function slotKey(namespace: string, key: string): string {
  return `${namespace}\0${key}`;
}

/**
 * Production Web `UiStoragePort` backed strictly by single-transaction
 * `{ durability: "strict" }` IndexedDB CAS. NEVER falls back to volatile memory!
 *
 * Operations (`hydrate`, `flushDurably`, `compareAndSwapDurably`) are serialized per
 * `(namespace, key)` slot and track a monotonic per-slot write version so `flushDurably`
 * ONLY clears `dirty` when no newer synchronous write occurred during the IndexedDB transaction.
 */
export function createStrictIndexedDbUiStoragePort(
  dbName = "trove-web-command-journal",
  storeName = "workspaces",
): WebUiStoragePort {
  const mirror = new Map<string, string>();
  const committed = new Map<string, string | null>();
  const dirty = new Set<string>();
  const writeVersions = new Map<string, number>();
  const slotQueues = new Map<string, Promise<unknown>>();

  const toIdbKey = (namespace: string, key: string): IDBValidKey => [namespace, key];

  const runSlotSerialized = <T>(sk: string, op: () => Promise<T>): Promise<T> => {
    const prev = slotQueues.get(sk) ?? Promise.resolve();
    const next = prev.then(op, op);
    const tail = next.then(
      () => undefined,
      () => undefined,
    );
    slotQueues.set(sk, tail);
    void tail.finally(() => {
      if (slotQueues.get(sk) === tail) slotQueues.delete(sk);
    });
    return next;
  };

  return {
    load(namespace, key) {
      return mirror.get(slotKey(namespace, key)) ?? null;
    },
    save(namespace, key, payload) {
      const sk = slotKey(namespace, key);
      if (!committed.has(sk)) committed.set(sk, mirror.get(sk) ?? null);
      if (payload === null) mirror.delete(sk);
      else mirror.set(sk, payload);
      writeVersions.set(sk, (writeVersions.get(sk) ?? 0) + 1);
      dirty.add(sk);
    },
    compareAndSwap(namespace, key, expected, next) {
      const sk = slotKey(namespace, key);
      const cur = mirror.get(sk) ?? null;
      if (cur !== expected) return false;
      if (!committed.has(sk)) committed.set(sk, cur);
      if (next === null) mirror.delete(sk);
      else mirror.set(sk, next);
      writeVersions.set(sk, (writeVersions.get(sk) ?? 0) + 1);
      dirty.add(sk);
      return true;
    },
    hydrate(namespace, key) {
      const sk = slotKey(namespace, key);
      return runSlotSerialized(sk, async () => {
        const startVersion = writeVersions.get(sk) ?? 0;
        const wasDirty = dirty.has(sk);
        const res = await idbTransact(toIdbKey(namespace, key), {
          dbName,
          storeName,
          mode: "readonly",
        });
        committed.set(sk, res.value);
        // Never clobber an unflushed write or a synchronous write that raced `hydrate`!
        if (!wasDirty && (writeVersions.get(sk) ?? 0) === startVersion) {
          if (res.value === null) mirror.delete(sk);
          else mirror.set(sk, res.value);
          dirty.delete(sk);
          return res.value;
        }
        return mirror.get(sk) ?? null;
      });
    },
    flushDurably(namespace, key) {
      const sk = slotKey(namespace, key);
      return runSlotSerialized(sk, async () => {
        if (!dirty.has(sk)) return;
        const snapVersion = writeVersions.get(sk) ?? 0;
        const expected = committed.has(sk) ? (committed.get(sk) ?? null) : null;
        const next = mirror.get(sk) ?? null;
        const res = await idbTransact(toIdbKey(namespace, key), {
          dbName,
          storeName,
          mode: "readwrite",
          write: (cur) => (cur === expected ? { commit: true, next } : { commit: false, next: cur }),
        });
        if (!res.ok) {
          committed.set(sk, res.value);
          // Roll back mirror to authoritative durable state on CAS conflict unless a newer write arrived.
          if ((writeVersions.get(sk) ?? 0) === snapVersion) {
            if (res.value === null) mirror.delete(sk);
            else mirror.set(sk, res.value);
            dirty.delete(sk);
          }
          throw new OpaqueLedgerStorageError(
            "io_error",
            "IndexedDB CAS conflict during command journal commit",
          );
        }
        committed.set(sk, next);
        // Only clear `dirty` when no newer synchronous write occurred during the IDB transaction!
        if ((writeVersions.get(sk) ?? 0) === snapVersion) {
          dirty.delete(sk);
        }
      });
    },
    compareAndSwapDurably(namespace, key, expected, next) {
      const sk = slotKey(namespace, key);
      return runSlotSerialized(sk, async () => {
        const startVersion = writeVersions.get(sk) ?? 0;
        const res = await idbTransact(toIdbKey(namespace, key), {
          dbName,
          storeName,
          mode: "readwrite",
          write: (cur) => (cur === expected ? { commit: true, next } : { commit: false, next: cur }),
        });
        committed.set(sk, res.value);
        if ((writeVersions.get(sk) ?? 0) === startVersion) {
          if (res.value === null) mirror.delete(sk);
          else mirror.set(sk, res.value);
          dirty.delete(sk);
        }
        return res.ok;
      });
    },
  };
}

/** Deterministic in-memory `UiStoragePort` for offline Bun unit tests & restart simulations. */
export function createMemoryUiStoragePort(backing = new Map<string, string>()): WebUiStoragePort {
  return {
    load: (ns, key) => backing.get(slotKey(ns, key)) ?? null,
    save: (ns, key, payload) => {
      const sk = slotKey(ns, key);
      if (payload === null) backing.delete(sk);
      else backing.set(sk, payload);
    },
    compareAndSwap: (ns, key, expected, next) => {
      const sk = slotKey(ns, key);
      if ((backing.get(sk) ?? null) !== expected) return false;
      if (next === null) backing.delete(sk);
      else backing.set(sk, next);
      return true;
    },
    hydrate: async (ns, key) => backing.get(slotKey(ns, key)) ?? null,
    flushDurably: async () => {},
    compareAndSwapDurably: async (ns, key, expected, next) => {
      const sk = slotKey(ns, key);
      if ((backing.get(sk) ?? null) !== expected) return false;
      if (next === null) backing.delete(sk);
      else backing.set(sk, next);
      return true;
    },
  };
}

export function createMemoryCommandJournalStorage(): WebCommandJournalStorage {
  const store = new Map<string, string>();
  return {
    load: async (wsId) => parseEntries(store.get(wsId)),
    save: async (wsId, entries) => {
      if (entries.length === 0) store.delete(wsId);
      else store.set(wsId, JSON.stringify(entries.map(normalizePersistedEntry)));
    },
  };
}

/** Production browser journal storage backed strictly by `{ durability: "strict" }` IndexedDB (NO volatile fallback!). */
export function createBrowserCommandJournalStorage(): WebCommandJournalStorage {
  return {
    async load(workspaceId) {
      const res = await idbTransact(workspaceId, { mode: "readonly" });
      return parseEntries(res.value);
    },
    async save(workspaceId, entries) {
      const serialized = entries.length === 0 ? null : JSON.stringify(entries.map(normalizePersistedEntry));
      await idbTransact(workspaceId, {
        mode: "readwrite",
        write: () => ({ commit: true, next: serialized }),
      });
    },
  };
}

// ---------------------------------------------------------------------------
// Thin Rust `TroveUiCommandJournal` Coordinator Wrapper
// ---------------------------------------------------------------------------

export class WebCommandJournal {
  private readonly queues = new Map<string, Promise<unknown>>();
  private rustHandle: RustCommandJournalHandle | null = null;
  private rustPort: WebUiStoragePort | null = null;

  constructor(
    private readonly storage: WebCommandJournalStorage = createMemoryCommandJournalStorage(),
  ) {}

  attachRustJournal(handle: RustCommandJournalHandle, port: WebUiStoragePort): void {
    this.rustHandle = handle;
    this.rustPort = port;
  }

  detachRustJournal(): void {
    this.rustHandle = null;
    this.rustPort = null;
  }

  get hasRustJournal(): boolean {
    return this.rustHandle !== null && this.rustPort !== null;
  }

  private runSerialized<T>(scope: string, task: () => Promise<T>): Promise<T> {
    const prev = this.queues.get(scope) ?? Promise.resolve();
    const next = prev.then(task, task);
    const tail = next.then(() => undefined, () => undefined);
    this.queues.set(scope, tail);
    void tail.finally(() => {
      if (this.queues.get(scope) === tail) this.queues.delete(scope);
    });
    return next;
  }

  loadWorkspace(workspaceId: string): Promise<readonly PersistedCommandEntry[]> {
    return this.runSerialized(workspaceId, async () => {
      if (this.rustHandle && this.rustPort) {
        await this.rustPort.hydrate("ordinary_commands", workspaceId);
        return parseEntries(this.rustHandle.loadOrdinaryJson(workspaceId));
      }
      return (await this.storage.load(workspaceId)).map(normalizePersistedEntry);
    });
  }

  recordPending(entry: PersistedCommandEntry): Promise<void> {
    const normalized = normalizePersistedEntry(entry);
    return this.runSerialized(normalized.workspace_id, async () => {
      if (this.rustHandle && this.rustPort) {
        await this.rustPort.hydrate("ordinary_commands", normalized.workspace_id);
        this.rustHandle.recordOrdinaryPendingJson(JSON.stringify(normalized));
        await this.rustPort.flushDurably("ordinary_commands", normalized.workspace_id);
        return;
      }
      const cur = await this.storage.load(normalized.workspace_id);
      if (cur.some((i) => i.command_id === normalized.command_id)) {
        throw { code: "conflict", message: "Command is awaiting its original receipt" };
      }
      await this.storage.save(normalized.workspace_id, [...cur, normalized]);
    });
  }

  markAllUnknown(workspaceId: string): Promise<readonly PersistedCommandEntry[]> {
    return this.runSerialized(workspaceId, async () => {
      if (this.rustHandle && this.rustPort) {
        await this.rustPort.hydrate(JOURNAL_NS_ORDINARY, workspaceId);
        const updated = parseEntries(this.rustHandle.markAllOrdinaryUnknownJson(workspaceId));
        await this.rustPort.flushDurably(JOURNAL_NS_ORDINARY, workspaceId);
        return updated;
      }
      const cur = await this.storage.load(workspaceId);
      if (cur.length === 0) return [];
      const next: PersistedCommandEntry[] = cur.map((i) => ({
        ...normalizePersistedEntry(i),
        status: "unknown_awaiting_reconcile",
      }));
      await this.storage.save(workspaceId, next);
      return next;
    });
  }

  /**
   * Mark unresolved ordinary commands unknown directly on a detached Rust
   * `TroveUiCommandJournal` handle + `UiStoragePort` (serialized per workspace)
   * BEFORE the detached handle is released during teardown/reconnect (P0-4).
   */
  markAllUnknownWithHandle(
    workspaceId: string,
    handle: RustCommandJournalHandle,
    port: WebUiStoragePort,
  ): Promise<readonly PersistedCommandEntry[]> {
    return this.runSerialized(workspaceId, async () => {
      await port.hydrate(JOURNAL_NS_ORDINARY, workspaceId);
      const updated = parseEntries(handle.markAllOrdinaryUnknownJson(workspaceId));
      await port.flushDurably(JOURNAL_NS_ORDINARY, workspaceId);
      return updated;
    });
  }

  removeCommands(workspaceId: string, commandIds: readonly string[]): Promise<void> {
    if (commandIds.length === 0) return Promise.resolve();
    return this.runSerialized(workspaceId, async () => {
      if (this.rustHandle && this.rustPort) {
        await this.rustPort.hydrate("ordinary_commands", workspaceId);
        this.rustHandle.removeOrdinaryCommands(workspaceId, [...commandIds]);
        await this.rustPort.flushDurably("ordinary_commands", workspaceId);
        return;
      }
      const removeSet = new Set(commandIds);
      const cur = await this.storage.load(workspaceId);
      const next = cur.filter((i) => !removeSet.has(i.command_id));
      if (next.length !== cur.length) await this.storage.save(workspaceId, next);
    });
  }

  syncFromActionSnapshot(
    workspaceId: string,
    snapshot: ActionCenterSnapshot,
  ): Promise<readonly PersistedCommandEntry[]> {
    return this.runSerialized(workspaceId, async () => {
      if (this.rustHandle && this.rustPort) {
        await this.rustPort.hydrate("ordinary_commands", workspaceId);
        const entries = parseEntries(
          this.rustHandle.syncFromActionSnapshotJson(workspaceId, JSON.stringify(snapshot)),
        );
        await this.rustPort.flushDurably("ordinary_commands", workspaceId);
        return entries;
      }
      const byId = new Map<string, PersistedCommandEntry>(
        (await this.storage.load(workspaceId)).map((i) => [i.command_id, normalizePersistedEntry(i)]),
      );
      let changed = false;
      for (const rec of Object.values(snapshot.commands)) {
        const existing = byId.get(rec.command_id);
        if (existing && !matchesCommand(existing, rec)) continue;
        if (rec.status.status === "succeeded" || rec.status.status === "failed") {
          if (byId.delete(rec.command_id)) changed = true;
          continue;
        }
        byId.set(rec.command_id, {
          command_id: rec.command_id,
          workspace_id: workspaceId,
          category: rec.category,
          action_key: rec.action_key,
          target_entity_id: rec.target_entity_id,
          frozen:
            rec.frozen.expected_version != null
              ? { ...rec.frozen, expected_version: normalizeItemVersion(rec.frozen.expected_version) }
              : rec.frozen,
          idempotent_reconcilable: rec.idempotent_reconcilable,
          created_at_ms: rec.created_at_ms,
          status: rec.status.status,
          ...(existing?.replay_intent !== undefined ? { replay_intent: existing.replay_intent } : {}),
        });
        changed = true;
      }
      const next = Array.from(byId.values());
      if (changed) await this.storage.save(workspaceId, next);
      return next;
    });
  }

  async findSaveAsByCommandId(libraryIdentity: string, commandId: string): Promise<unknown | null> {
    if (!this.rustHandle?.findSaveAsByCommandIdJson || !this.rustPort) return null;
    await this.rustPort.hydrate(JOURNAL_NS_SAVE_AS, libraryIdentity);
    const raw = this.rustHandle.findSaveAsByCommandIdJson(libraryIdentity, commandId);
    return raw ? (JSON.parse(raw) as unknown) : null;
  }

  async loadColumnPreferences(viewKey: string): Promise<ListColumnPreferences | null> {
    if (!this.rustHandle?.loadColumnPreferencesJson || !this.rustPort) return null;
    await this.rustPort.hydrate(JOURNAL_NS_COLUMN_PREFS, viewKey);
    const raw = this.rustHandle.loadColumnPreferencesJson(viewKey);
    return raw ? (JSON.parse(raw) as ListColumnPreferences) : null;
  }

  async saveColumnPreferences(viewKey: string, prefs: ListColumnPreferences): Promise<void> {
    if (!this.rustHandle?.saveColumnPreferencesJson || !this.rustPort) return;
    await this.rustPort.hydrate(JOURNAL_NS_COLUMN_PREFS, viewKey);
    this.rustHandle.saveColumnPreferencesJson(viewKey, JSON.stringify(prefs));
    await this.rustPort.flushDurably(JOURNAL_NS_COLUMN_PREFS, viewKey);
  }
}

// ---------------------------------------------------------------------------
// Atomic Checksummed OPFS + Strict IndexedDB Opaque Storage (Zero Memory Fallback)
// ---------------------------------------------------------------------------

interface OpfsFileHandleLike {
  getFile: () => Promise<{ text: () => Promise<string> }>;
  createWritable?: () => Promise<{ write: (data: string) => Promise<void>; close: () => Promise<void> }>;
  createSyncAccessHandle?: () => Promise<{
    getSize: () => number;
    read: (buf: Uint8Array, opts?: { at?: number }) => number;
    truncate: (size: number) => void;
    write: (buf: Uint8Array, opts?: { at?: number }) => number;
    flush: () => void;
    close: () => void;
  }>;
}

interface OpfsDirHandleLike {
  getDirectoryHandle: (name: string, opts?: { create?: boolean }) => Promise<OpfsDirHandleLike>;
  getFileHandle: (name: string, opts?: { create?: boolean }) => Promise<OpfsFileHandleLike>;
  removeEntry?: (name: string) => Promise<void>;
}

const isNotFound = (err: unknown): boolean =>
  (err instanceof DOMException && err.name === "NotFoundError") ||
  (typeof err === "object" && err !== null && (err as { name?: unknown }).name === "NotFoundError");

async function getOpfsDir(dirName: string): Promise<OpfsDirHandleLike | null> {
  const storage = (
    globalThis as { navigator?: { storage?: { getDirectory?: () => Promise<OpfsDirHandleLike> } } }
  ).navigator?.storage;
  if (!storage?.getDirectory) return null;
  return (await storage.getDirectory()).getDirectoryHandle(dirName, { create: true });
}

async function readOpfsSlot(dir: OpfsDirHandleLike, name: string): Promise<string | null> {
  let fh: OpfsFileHandleLike;
  try {
    fh = await dir.getFileHandle(name, { create: false });
  } catch (err) {
    if (isNotFound(err)) return null;
    throw new OpaqueLedgerStorageError("io_error", `Failed opening OPFS slot ${name}`);
  }
  try {
    if (fh.createSyncAccessHandle) {
      const acc = await fh.createSyncAccessHandle();
      try {
        const buf = new Uint8Array(Math.max(0, acc.getSize()));
        if (buf.byteLength > 0) acc.read(buf, { at: 0 });
        return new TextDecoder().decode(buf);
      } finally {
        acc.close();
      }
    }
    return await (await fh.getFile()).text();
  } catch (err) {
    if (err instanceof OpaqueLedgerStorageError) throw err;
    throw new OpaqueLedgerStorageError("io_error", `Failed reading OPFS slot ${name}`);
  }
}

async function writeOpfsSlot(dir: OpfsDirHandleLike, name: string, content: string): Promise<void> {
  const fh = await dir.getFileHandle(name, { create: true });
  if (fh.createSyncAccessHandle) {
    const acc = await fh.createSyncAccessHandle();
    try {
      acc.truncate(0);
      acc.write(new TextEncoder().encode(content), { at: 0 });
      acc.flush();
    } finally {
      acc.close();
    }
    return;
  }
  if (fh.createWritable) {
    const w = await fh.createWritable();
    try {
      await w.write(content);
    } finally {
      await w.close();
    }
    return;
  }
  throw new OpaqueLedgerStorageError("io_error", "OPFS handle lacks writable API");
}

async function parseSlot(raw: string | null): Promise<{ seq: number; payload: string } | null> {
  if (!raw || raw.trim().length === 0) return null;
  try {
    const o = JSON.parse(raw) as Record<string, unknown>;
    if (o.v !== 1 || typeof o.seq !== "number" || !Number.isSafeInteger(o.seq) || o.seq < 1) return null;
    if (typeof o.sha256 !== "string" || typeof o.payload !== "string") return null;
    return (await sha256Hex(o.payload)) === o.sha256 ? { seq: o.seq, payload: o.payload } : null;
  } catch {
    return null;
  }
}

async function loadOpfsAb(dir: OpfsDirHandleLike, base: string) {
  const [rawA, rawB] = await Promise.all([readOpfsSlot(dir, `${base}.a.json`), readOpfsSlot(dir, `${base}.b.json`)]);
  if (rawA === null && rawB === null) return { payload: null, active: null as "a" | "b" | null, seq: 0 };
  const [a, b] = await Promise.all([parseSlot(rawA), parseSlot(rawB)]);
  if (!a && !b) throw new OpaqueLedgerStorageError("corrupt", "Persisted opaque ledger is corrupt or failed checksum");
  return a && (!b || a.seq >= b.seq)
    ? { payload: a.payload, active: "a" as const, seq: a.seq }
    : { payload: b!.payload, active: "b" as const, seq: b!.seq };
}

export function createMemoryOpaqueLedgerStorage(): WebOpaqueLedgerStorage {
  const store = new Map<string, string>();
  return {
    load: async (key) => store.get(key) ?? null,
    save: async (key, json) => {
      if (!json) store.delete(key);
      else store.set(key, json);
    },
  };
}

/**
 * Production browser opaque storage using dual-slot checksummed OPFS files or
 * strict `{ durability: "strict" }` IndexedDB. NEVER falls back to volatile memory!
 */
export function createBrowserOpaqueLedgerStorage(
  options: BrowserOpaqueStorageOptions = {},
): WebOpaqueLedgerStorage {
  const ns = options.namespace ?? "save-as-ledger";
  const dirName = options.dirName ?? "trove-save-as-ledger";
  const dbName = options.dbName ?? "trove-web-save-as-ledger";
  const storeName = options.storeName ?? "ledgers";

  return {
    async load(key) {
      const dir = await getOpfsDir(dirName);
      if (dir) {
        const base = `${ns}-${await sha256Hex(`${ns}\0${key}`)}`;
        return (await loadOpfsAb(dir, base)).payload;
      }
      return (await idbTransact(`${ns}:${key}`, { dbName, storeName, mode: "readonly" })).value;
    },
    async save(key, opaqueJson) {
      const dir = await getOpfsDir(dirName);
      if (dir) {
        const base = `${ns}-${await sha256Hex(`${ns}\0${key}`)}`;
        if (!opaqueJson) {
          for (const slot of ["a", "b"] as const) {
            try {
              await dir.removeEntry?.(`${base}.${slot}.json`);
            } catch (err) {
              if (!isNotFound(err)) throw new OpaqueLedgerStorageError("io_error", `Failed removing ${base}.${slot}.json`);
            }
          }
          return;
        }
        const cur = await loadOpfsAb(dir, base);
        const target = cur.active === "a" ? "b" : "a";
        const env = { v: 1, seq: cur.seq + 1, sha256: await sha256Hex(opaqueJson), payload: opaqueJson };
        await writeOpfsSlot(dir, `${base}.${target}.json`, JSON.stringify(env));
        if (cur.active) {
          try { await dir.removeEntry?.(`${base}.${cur.active}.json`); } catch {}
        }
        return;
      }
      await idbTransact(`${ns}:${key}`, {
        dbName,
        storeName,
        mode: "readwrite",
        write: () => ({ commit: true, next: opaqueJson && opaqueJson.length > 0 ? opaqueJson : null }),
      });
    },
  };
}
