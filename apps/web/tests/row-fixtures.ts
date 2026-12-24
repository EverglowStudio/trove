import type { RowFrame, RowSessionHandle } from "../src/worker/row-frames.ts";
import type { WorkerAsyncStream, WorkerSnapshotEnvelope } from "../src/worker/runtime.ts";
import type { WebManagementActivityExecutor, WorkerActivitySessionHandle } from "../src/worker/activity-bridge.ts";

// Small fixture sessions have no diff producer. Register before taking the
// initial snapshot, just as the Rust watch subscription does.
export function resetStream(
  sessionId: string,
  stream: WorkerAsyncStream<WorkerSnapshotEnvelope>,
  first: WorkerSnapshotEnvelope,
): WorkerAsyncStream<RowFrame> {
  const reset = (snapshot: WorkerSnapshotEnvelope): RowFrame => ({
    sessionId, base: null, snapshot, lists: [],
  });
  return {
    cancel: () => stream.cancel?.(),
    async *[Symbol.asyncIterator]() {
      yield reset(first);
      for await (const envelope of stream) yield reset(envelope);
    },
  };
}

// Preloaded display fixtures issue no RPC directives. Tests exercising actual
// work use the Rust activity harness and the production ConnectRPC executor.
export function seededActivity(session: RowSessionHandle): {
  openActivity: () => WorkerActivitySessionHandle;
  activityExecutor: WebManagementActivityExecutor;
} {
  return {
    openActivity: () => ({
      ...session,
      pendingWorkJson: () => "[]",
      completeWorkJson: async () => { throw new Error("Unexpected fixture work"); },
      workDisposition: () => "WrongSource",
      acknowledgeWork: () => false,
      reconcileWork: async () => ({ snapshot: session.snapshot(), unacknowledged: [] }),
      beginClose: async () => session.snapshot(),
    }),
    activityExecutor: {
      verifyAuthorization: async () => ({ ok: true }),
      attach: () => {},
      syncFromRustSnapshot: (_, pending) => {
        if (pending.length) throw new Error("Unexpected fixture directives");
      },
      getAuthoritativeJobCapabilities: () => null,
      tickStaleness: async () => {},
      close: async () => {},
    },
  };
}
