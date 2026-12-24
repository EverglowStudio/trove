import { openJournalIndexedDb } from "./command-journal.ts";
import type { WorkerSessionHandle } from "./runtime.ts";

export interface SaveAsAppHandle {
  saveAsLibraryIdentity(): string;
  exportPendingSaveAsLedgerJson(): string;
  restorePendingSaveAsLedgerJson(json: string): void;
}

export interface EditorHandle extends WorkerSessionHandle {
  saveAsCheckpoint(): { token: string; commandId: string; libraryIdentity: string } | null;
  confirmSaveAsCheckpoint(token: string, committedLedgerJson: string | null): boolean;
}

export interface LedgerStorage {
  load(identity: string): Promise<string | null>;
  commit(identity: string, previous: string | null, json: string): Promise<void>;
}

// An array key cannot collide with a workspace's string action-journal key.
// Compare and replace in one transaction so a different Worker cannot erase a
// newer pending command. Only transaction completion authorizes a remote write.
async function transact(identity: string, update?: { previous: string | null; json: string }) {
  const db = await openJournalIndexedDb();
  if (!db) throw new Error("IndexedDB unavailable");
  try {
    return await new Promise<string | null>((resolve, reject) => {
      const tx = db.transaction("workspaces", update ? "readwrite" : "readonly", { durability: "strict" });
      const store = tx.objectStore("workspaces");
      const key = ["save-as", identity];
      const request = store.get(key);
      let current: string | null = null;
      tx.onabort = () => reject(tx.error ?? new Error("Save-As ledger changed or invalid"));
      tx.oncomplete = () => resolve(current);
      request.onsuccess = () => {
        if (request.result !== undefined && typeof request.result !== "string") return tx.abort();
        current = request.result ?? null;
        if (!update) return;
        if (current !== update.previous) return tx.abort();
        store.put(update.json, key);
      };
    });
  } finally {
    db.close();
  }
}

export const browserLedgerStorage: LedgerStorage = {
  load: identity => transact(identity),
  commit: async (identity, previous, json) => { await transact(identity, { previous, json }); },
};

const unavailable = () => ({ code: "unavailable", message: "Save-As ledger unavailable or invalid. Reopen the library." });

export interface SaveAsJournalMirror {
  prepareAndCommit(
    libraryIdentity: string,
    token: string,
    commandId: string,
    exportedLedgerJson: string,
  ): Promise<void>;
}

export class SaveAsJournal {
  private identity = "";
  private current: string | null = null;
  private restored = false;
  private tail = Promise.resolve();

  constructor(
    private readonly app: SaveAsAppHandle,
    private readonly storage: LedgerStorage,
    private readonly mirror?: SaveAsJournalMirror,
  ) {}

  async restore(active: () => boolean): Promise<void> {
    try {
      this.identity = this.app.saveAsLibraryIdentity();
      if (!this.identity) throw unavailable();
      this.current = await this.storage.load(this.identity);
      if (!active()) throw unavailable();
      if (this.current !== null) this.app.restorePendingSaveAsLedgerJson(this.current);
      this.restored = true;
    } catch {
      throw unavailable();
    }
  }

  private serial<T>(operation: () => Promise<T>): Promise<T> {
    const next = this.tail.then(operation);
    this.tail = next.then(() => {}, () => {});
    return next;
  }

  private async persist(checkpoint: boolean): Promise<string> {
    if (!this.restored || this.identity !== this.app.saveAsLibraryIdentity()) throw unavailable();
    const json = this.app.exportPendingSaveAsLedgerJson();
    if (checkpoint || (this.current !== null && this.current !== json)) {
      await this.storage.commit(this.identity, this.current, json);
      this.current = json;
    }
    return json;
  }

  flush(): Promise<void> {
    return this.serial(async () => {
      if (!this.restored || this.current === null) return;
      try { await this.persist(false); } catch { throw unavailable(); }
    });
  }

  dispatch(editor: EditorHandle, intent: string, active: () => boolean, expectedCommand?: string) {
    return this.serial(async () => {
      if (!this.restored || !active()) throw unavailable();
      let response;
      try {
        response = await editor.dispatchJson(intent);
      } finally {
        // Even if the return was lost, Rust may already have prepared a write.
        const gate = editor.saveAsCheckpoint();
        if (gate) {
          try {
            if (!active() || gate.libraryIdentity !== this.identity || !gate.commandId ||
                (expectedCommand !== undefined && gate.commandId !== expectedCommand)) throw unavailable();
            const committed = await this.persist(true);
            if (this.mirror) {
              await this.mirror.prepareAndCommit(this.identity, gate.token, gate.commandId, committed);
            }
            if (!active() || !editor.confirmSaveAsCheckpoint(gate.token, committed)) throw unavailable();
          } catch {
            editor.confirmSaveAsCheckpoint(gate.token, null);
            throw unavailable();
          }
        }
      }
      return response;
    });
  }
}
