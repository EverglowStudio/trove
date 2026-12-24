/**
 * Dedicated Web Worker hosting the Trove WASM runtime and `trove-ui` sessions.
 *
 * All OPFS SQLite access, WASM queries, and HTTPS peer library RPCs run inside
 * this worker so the main browser UI thread remains responsive.
 */

import {
  closeWebBindings,
  initWebBindings,
  isUniffiCancelled,
  releaseReference,
} from "../bindings.ts";
import type { WorkerOutboundMessage, WorkerRequest } from "./protocol.ts";
import {
  createBrowserCommandJournalStorage,
  createBrowserOpaqueLedgerStorage,
  WebCommandJournal,
} from "./command-journal.ts";
import { TroveWorkerRuntime } from "./runtime.ts";
import { createWasmWorkerBackend } from "./wasm-backend.ts";
import type { GeneratedWasmApiLike } from "./wasm-backend.ts";

interface WorkerScopeLike {
  postMessage(message: WorkerOutboundMessage): void;
  addEventListener(
    type: "message",
    listener: (event: MessageEvent<WorkerRequest>) => void,
  ): void;
}

const workerScope = globalThis as unknown as WorkerScopeLike;

const backend = createWasmWorkerBackend({
  init: async () => {
    const runtime = await initWebBindings();
    return { api: runtime.api as unknown as GeneratedWasmApiLike };
  },
  close: () => closeWebBindings(),
  releaseReference: (handle) => releaseReference(handle),
  isCancelledError: (error) => isUniffiCancelled(error),
});

const commandJournal = new WebCommandJournal(createBrowserCommandJournalStorage());
const workspaceStateStorage = createBrowserOpaqueLedgerStorage({
  namespace: "workspace",
  dirName: "trove-workspace-state",
});

// Production Web uses Stage 2's strict single-transaction IndexedDB CAS
// `browserLedgerStorage` inside `SaveAsJournal` (never bypassing it with
// `opaqueLedgerStorage` or falling back to volatile memory).
const runtime = new TroveWorkerRuntime(
  backend,
  (message) => {
    workerScope.postMessage(message);
  },
  {
    commandJournal,
    workspaceStateStorage,
    snapshotCoalesceMs: 16,
  },
);

workerScope.addEventListener("message", (event) => {
  void runtime.handleRequest(event.data);
});
