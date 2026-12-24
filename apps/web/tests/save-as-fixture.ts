import type { WorkerSessionHandle } from "../src/worker/runtime.ts";
import type { EditorHandle, LedgerStorage } from "../src/worker/save-as.ts";

export function emptyLedger(identity: string) {
  return {
    saveAsLibraryIdentity: () => identity,
    exportPendingSaveAsLedgerJson: () => JSON.stringify({ version: 1, library_identity: identity, entries: [] }),
    restorePendingSaveAsLedgerJson: () => { throw new Error("unexpected ledger"); },
  };
}

export function idleEditor(session: WorkerSessionHandle): EditorHandle {
  return { ...session, saveAsCheckpoint: () => null, confirmSaveAsCheckpoint: () => false };
}

export class FixtureStorage implements LedgerStorage {
  readonly bytes = new Map<string, string>();
  fail = false;
  beforeCommit: (() => Promise<void>) | null = null;
  async load(id: string) { return this.bytes.get(id) ?? null; }
  async commit(id: string, previous: string | null, json: string) {
    await this.beforeCommit?.();
    if (this.fail || previous !== (this.bytes.get(id) ?? null)) throw new Error("storage conflict");
    this.bytes.set(id, json);
  }
}

// Only confirmation of the exact current token and bytes releases the simulated writer.
export class SaveAsOwner {
  pending: string | null = null;
  restores = 0;
  readonly sent: string[] = [];
  readonly rejected: string[] = [];
  loseResponse = false;
  constructor(readonly identity: string) {}
  readonly app = {
    saveAsLibraryIdentity: () => this.identity,
    exportPendingSaveAsLedgerJson: (): string => JSON.stringify({
      version: 1, library_identity: this.identity, workspace_id: "same", command: this.pending,
    }),
    restorePendingSaveAsLedgerJson: (json: string) => {
      const saved = JSON.parse(json);
      if (this.restores++ || saved.library_identity !== this.identity || saved.workspace_id !== "same") {
        throw new Error("invalid owner");
      }
      this.pending = saved.command;
    },
  };

  editor(session: WorkerSessionHandle): EditorHandle {
    let checkpoint: ReturnType<EditorHandle["saveAsCheckpoint"]> = null;
    return {
      ...session,
      snapshot: () => {
        const envelope = session.snapshot();
        return { ...envelope, json: JSON.stringify({
          ...JSON.parse(envelope.json), pending_save_as: this.pending ? { command_id: this.pending, awaiting_reconcile: true } : null,
        }) };
      },
      dispatchJson: async json => {
        const intent = JSON.parse(json);
        if (intent.kind === "save_as" || intent.kind === "reconcile_pending_save_as") {
          this.pending ??= crypto.randomUUID();
          checkpoint = { token: crypto.randomUUID(), libraryIdentity: this.identity, commandId: this.pending };
          if (this.loseResponse) throw new Error("response lost");
        }
        return session.dispatchJson(json);
      },
      saveAsCheckpoint: () => checkpoint,
      confirmSaveAsCheckpoint: (token, json) => {
        if (!checkpoint || token !== checkpoint.token) return false;
        if (json === null) this.rejected.push(checkpoint.commandId);
        else {
          if (json !== this.app.exportPendingSaveAsLedgerJson()) throw new Error("different bytes");
          this.sent.push(checkpoint.commandId);
        }
        checkpoint = null;
        return true;
      },
    };
  }
}
