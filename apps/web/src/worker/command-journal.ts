/**
 * Durable workspace-scoped command journal owned by the Web Worker runtime.
 *
 * Ensures unsettled rating and write commands (`command_id`, frozen target,
 * `action_key`, and lossless `ItemVersion`) survive transport disconnects and
 * Dedicated Worker restarts, enabling idempotent reconciliation by original
 * `command_id` before any subsequent write to the same entity.
 */

import { normalizeItemVersion, normalizeUndoToken } from "@trove/panels";
import type {
  ActionCategory,
  ActionCenterSnapshot,
  ActionIntent,
  ActionRecord,
  FrozenActionTarget,
} from "@trove/panels";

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

export function matchesCommand(entry: PersistedCommandEntry, record: ActionRecord): boolean {
  return entry.command_id === record.command_id && entry.target_entity_id === record.target_entity_id &&
    entry.category === record.category && entry.action_key === record.action_key;
}

export interface WebCommandJournalStorage {
  readonly load: (workspaceId: string) => Promise<readonly PersistedCommandEntry[]>;
  readonly save: (workspaceId: string, entries: readonly PersistedCommandEntry[]) => Promise<void>;
}

function normalizeReplayIntent(intent: ActionIntent | undefined): ActionIntent | undefined {
  if (!intent) return undefined;
  if (intent.kind === "rate_work") {
    return {
      ...intent,
      expected_version:
        intent.expected_version != null ? normalizeItemVersion(intent.expected_version) : null,
    };
  }
  if (intent.kind === "dispatch_undo") {
    return {
      ...intent,
      undo_token: normalizeUndoToken(intent.undo_token),
    };
  }
  if (intent.kind === "dispatch" && intent.frozen.expected_version != null) {
    return {
      ...intent,
      frozen: {
        ...intent.frozen,
        expected_version: normalizeItemVersion(intent.frozen.expected_version),
      },
    };
  }
  return intent;
}

function normalizePersistedEntry(entry: PersistedCommandEntry): PersistedCommandEntry {
  const normalizedFrozen: FrozenActionTarget =
    entry.frozen.expected_version != null
      ? {
          ...entry.frozen,
          expected_version: normalizeItemVersion(entry.frozen.expected_version),
        }
      : entry.frozen;
  const replayIntent = normalizeReplayIntent(entry.replay_intent);
  return {
    ...entry,
    frozen: normalizedFrozen,
    ...(replayIntent !== undefined ? { replay_intent: replayIntent } : {}),
  };
}

function parseSerializedEntries(raw: string | null | undefined): readonly PersistedCommandEntry[] {
  if (!raw || raw.trim().length === 0) return [];
  const parsed = JSON.parse(raw) as unknown;
  if (!Array.isArray(parsed)) return [];
  return (parsed as PersistedCommandEntry[]).map(normalizePersistedEntry);
}

/**
 * Deterministic JSON-serialized in-memory journal storage for Bun tests and
 * worker-restart simulations.
 */
export function createMemoryCommandJournalStorage(): WebCommandJournalStorage {
  const store = new Map<string, string>();
  return {
    async load(workspaceId: string): Promise<readonly PersistedCommandEntry[]> {
      return parseSerializedEntries(store.get(workspaceId));
    },
    async save(workspaceId: string, entries: readonly PersistedCommandEntry[]): Promise<void> {
      if (entries.length === 0) {
        store.delete(workspaceId);
      } else {
        store.set(workspaceId, JSON.stringify(entries.map(normalizePersistedEntry)));
      }
    },
  };
}

function encodeWorkspaceFileName(workspaceId: string): string {
  const bytes = new TextEncoder().encode(workspaceId);
  let hex = "";
  for (const byte of bytes) {
    hex += byte.toString(16).padStart(2, "0");
  }
  return `ws-${hex || "empty"}.json`;
}

interface OpfsFileWritableLike {
  write: (data: string) => Promise<void>;
  close: () => Promise<void>;
}

interface OpfsSyncAccessHandleLike {
  getSize: () => number;
  read: (buffer: Uint8Array, options?: { at?: number }) => number;
  truncate: (newSize: number) => void;
  write: (buffer: Uint8Array, options?: { at?: number }) => number;
  flush: () => void;
  close: () => void;
}

interface OpfsFileHandleLike {
  getFile: () => Promise<{ text: () => Promise<string> }>;
  createWritable?: () => Promise<OpfsFileWritableLike>;
  createSyncAccessHandle?: () => Promise<OpfsSyncAccessHandleLike>;
}

interface OpfsDirHandleLike {
  getDirectoryHandle: (name: string, options?: { create?: boolean }) => Promise<OpfsDirHandleLike>;
  getFileHandle: (name: string, options?: { create?: boolean }) => Promise<OpfsFileHandleLike>;
  removeEntry?: (name: string) => Promise<void>;
}

async function getOpfsJournalDir(): Promise<OpfsDirHandleLike | null> {
  try {
    const storage = (
      globalThis as { navigator?: { storage?: { getDirectory?: () => Promise<OpfsDirHandleLike> } } }
    ).navigator?.storage;
    if (!storage || typeof storage.getDirectory !== "function") {
      return null;
    }
    const root = await storage.getDirectory();
    return await root.getDirectoryHandle("trove-command-journal", { create: true });
  } catch {
    return null;
  }
}

async function loadFromOpfs(
  dir: OpfsDirHandleLike,
  workspaceId: string,
): Promise<readonly PersistedCommandEntry[]> {
  try {
    const fileHandle = await dir.getFileHandle(encodeWorkspaceFileName(workspaceId), {
      create: false,
    });
    if (typeof fileHandle.createSyncAccessHandle === "function") {
      const access = await fileHandle.createSyncAccessHandle();
      try {
        const size = access.getSize();
        if (size <= 0) return [];
        const buf = new Uint8Array(size);
        access.read(buf, { at: 0 });
        return parseSerializedEntries(new TextDecoder().decode(buf));
      } finally {
        access.close();
      }
    }
    const file = await fileHandle.getFile();
    return parseSerializedEntries(await file.text());
  } catch {
    return [];
  }
}

async function saveToOpfs(
  dir: OpfsDirHandleLike,
  workspaceId: string,
  entries: readonly PersistedCommandEntry[],
): Promise<void> {
  const fileName = encodeWorkspaceFileName(workspaceId);
  if (entries.length === 0) {
    try {
      await dir.removeEntry?.(fileName);
    } catch {
      // File may not exist yet.
    }
    return;
  }
  const serialized = JSON.stringify(entries.map(normalizePersistedEntry));
  const fileHandle = await dir.getFileHandle(fileName, { create: true });
  if (typeof fileHandle.createSyncAccessHandle === "function") {
    const access = await fileHandle.createSyncAccessHandle();
    try {
      const encoded = new TextEncoder().encode(serialized);
      access.truncate(0);
      access.write(encoded, { at: 0 });
      access.flush();
    } finally {
      access.close();
    }
    return;
  }
  if (typeof fileHandle.createWritable === "function") {
    const writable = await fileHandle.createWritable();
    try {
      await writable.write(serialized);
    } finally {
      await writable.close();
    }
  }
}

export function openJournalIndexedDb(): Promise<IDBDatabase | null> {
  const idb = (globalThis as { indexedDB?: IDBFactory }).indexedDB;
  if (!idb || typeof idb.open !== "function") {
    return Promise.resolve(null);
  }
  return new Promise((resolve) => {
    try {
      const req = idb.open("trove-web-command-journal", 1);
      req.onupgradeneeded = () => {
        const db = req.result;
        if (!db.objectStoreNames.contains("workspaces")) {
          db.createObjectStore("workspaces");
        }
      };
      req.onsuccess = () => resolve(req.result);
      req.onerror = () => resolve(null);
    } catch {
      resolve(null);
    }
  });
}

async function loadFromIdb(
  db: IDBDatabase,
  workspaceId: string,
): Promise<readonly PersistedCommandEntry[]> {
  return new Promise((resolve) => {
    try {
      const tx = db.transaction("workspaces", "readonly");
      const store = tx.objectStore("workspaces");
      const req = store.get(workspaceId);
      req.onsuccess = () => {
        const raw = typeof req.result === "string" ? req.result : null;
        resolve(parseSerializedEntries(raw));
      };
      req.onerror = () => resolve([]);
    } catch {
      resolve([]);
    }
  });
}

async function saveToIdb(
  db: IDBDatabase,
  workspaceId: string,
  entries: readonly PersistedCommandEntry[],
): Promise<void> {
  return new Promise((resolve, reject) => {
    try {
      const tx = db.transaction("workspaces", "readwrite");
      const store = tx.objectStore("workspaces");
      if (entries.length === 0) {
        store.delete(workspaceId);
      } else {
        store.put(JSON.stringify(entries.map(normalizePersistedEntry)), workspaceId);
      }
      tx.oncomplete = () => resolve();
      tx.onerror = () => reject(tx.error ?? new Error("IndexedDB command journal write failed"));
    } catch (error) {
      reject(error);
    }
  });
}

/**
 * Browser Worker durable storage preferring OPFS, falling back to IndexedDB,
 * and finally an in-memory map when running in a bare non-browser environment.
 */
export function createBrowserCommandJournalStorage(): WebCommandJournalStorage {
  const memoryFallback = createMemoryCommandJournalStorage();

  return {
    async load(workspaceId: string): Promise<readonly PersistedCommandEntry[]> {
      const opfsDir = await getOpfsJournalDir();
      if (opfsDir) {
        return loadFromOpfs(opfsDir, workspaceId);
      }
      const db = await openJournalIndexedDb();
      if (db) {
        try {
          return await loadFromIdb(db, workspaceId);
        } finally {
          db.close();
        }
      }
      return memoryFallback.load(workspaceId);
    },
    async save(workspaceId: string, entries: readonly PersistedCommandEntry[]): Promise<void> {
      const opfsDir = await getOpfsJournalDir();
      if (opfsDir) {
        await saveToOpfs(opfsDir, workspaceId, entries);
        return;
      }
      const db = await openJournalIndexedDb();
      if (db) {
        try {
          await saveToIdb(db, workspaceId, entries);
          return;
        } finally {
          db.close();
        }
      }
      await memoryFallback.save(workspaceId, entries);
    },
  };
}

/**
 * Convert a persisted journal entry into a UI `ActionRecord` awaiting
 * reconciliation by its original `command_id`.
 */
export function persistedEntryToActionRecord(
  entry: PersistedCommandEntry,
  reason = "restored_after_restart",
): ActionRecord {
  const normalized = normalizePersistedEntry(entry);
  return {
    command_id: normalized.command_id,
    category: normalized.category,
    action_key: normalized.action_key,
    target_entity_id: normalized.target_entity_id,
    frozen: normalized.frozen,
    idempotent_reconcilable: normalized.idempotent_reconcilable,
    status: {
      status: "unknown_awaiting_reconcile",
      reason,
    },
    created_at_ms: normalized.created_at_ms,
    updated_at_ms: normalized.created_at_ms,
  };
}

/**
 * Serialized workspace-scoped durable command journal.
 */
export class WebCommandJournal {
  private readonly queues = new Map<string, Promise<unknown>>();

  constructor(
    private readonly storage: WebCommandJournalStorage = createMemoryCommandJournalStorage(),
  ) {}

  private runSerialized<T>(workspaceId: string, task: () => Promise<T>): Promise<T> {
    const prev = this.queues.get(workspaceId) ?? Promise.resolve();
    const next = prev.then(task, task);
    const tail = next.then(
      () => undefined,
      () => undefined,
    );
    this.queues.set(workspaceId, tail);
    void tail.finally(() => {
      if (this.queues.get(workspaceId) === tail) {
        this.queues.delete(workspaceId);
      }
    });
    return next;
  }

  loadWorkspace(workspaceId: string): Promise<readonly PersistedCommandEntry[]> {
    return this.runSerialized(workspaceId, async () => {
      const entries = await this.storage.load(workspaceId);
      return entries.map(normalizePersistedEntry);
    });
  }

  recordPending(entry: PersistedCommandEntry): Promise<void> {
    const normalized = normalizePersistedEntry(entry);
    return this.runSerialized(normalized.workspace_id, async () => {
      const current = await this.storage.load(normalized.workspace_id);
      if (current.some((item) => item.command_id === normalized.command_id)) {
        throw { code: "conflict", message: "Command is awaiting its original receipt" };
      }
      await this.storage.save(normalized.workspace_id, [...current, normalized]);
    });
  }

  markAllUnknown(workspaceId: string): Promise<readonly PersistedCommandEntry[]> {
    return this.runSerialized(workspaceId, async () => {
      const current = await this.storage.load(workspaceId);
      if (current.length === 0) return [];
      const next: PersistedCommandEntry[] = current.map((item) => ({
        ...normalizePersistedEntry(item),
        status: "unknown_awaiting_reconcile",
      }));
      await this.storage.save(workspaceId, next);
      return next;
    });
  }

  removeCommands(workspaceId: string, commandIds: readonly string[]): Promise<void> {
    if (commandIds.length === 0) return Promise.resolve();
    const removeSet = new Set(commandIds);
    return this.runSerialized(workspaceId, async () => {
      const current = await this.storage.load(workspaceId);
      const next = current.filter((item) => !removeSet.has(item.command_id));
      if (next.length !== current.length) {
        await this.storage.save(workspaceId, next);
      }
    });
  }

  /**
   * Reconcile durable journal entries against a fresh `ActionCenterSnapshot`.
   * Settled (`succeeded` / `failed`) commands are removed; unresolved commands
   * are retained and updated.
   */
  syncFromActionSnapshot(
    workspaceId: string,
    snapshot: ActionCenterSnapshot,
  ): Promise<readonly PersistedCommandEntry[]> {
    return this.runSerialized(workspaceId, async () => {
      const current = await this.storage.load(workspaceId);
      const byId = new Map<string, PersistedCommandEntry>();
      for (const item of current) {
        byId.set(item.command_id, normalizePersistedEntry(item));
      }

      let changed = false;
      for (const rec of Object.values(snapshot.commands)) {
        const existing = byId.get(rec.command_id);
        if (existing && !matchesCommand(existing, rec)) continue;
        const statusKind = rec.status.status;
        if (statusKind === "succeeded" || statusKind === "failed") {
          if (byId.delete(rec.command_id)) {
            changed = true;
          }
          continue;
        }
        const updated: PersistedCommandEntry = {
          command_id: rec.command_id,
          workspace_id: workspaceId,
          category: rec.category,
          action_key: rec.action_key,
          target_entity_id: rec.target_entity_id,
          frozen:
            rec.frozen.expected_version != null
              ? {
                  ...rec.frozen,
                  expected_version: normalizeItemVersion(rec.frozen.expected_version),
                }
              : rec.frozen,
          idempotent_reconcilable: rec.idempotent_reconcilable,
          created_at_ms: rec.created_at_ms,
          status: statusKind,
          ...(existing?.replay_intent !== undefined
            ? { replay_intent: existing.replay_intent }
            : {}),
        };
        byId.set(rec.command_id, updated);
        changed = true;
      }

      const next = Array.from(byId.values());
      if (changed) {
        await this.storage.save(workspaceId, next);
      }
      return next;
    });
  }
}
