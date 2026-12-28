import type { RowFrame } from "../src/worker/row-frames.ts";
import type { WorkerAsyncStream, WorkerSnapshotEnvelope } from "../src/worker/runtime.ts";

// Small fixture sessions have no diff producer. Register before taking the
// initial snapshot, just as the Rust watch subscription does.
export function resetStream(
  sessionId: string,
  stream: WorkerAsyncStream<WorkerSnapshotEnvelope>,
  first: WorkerSnapshotEnvelope,
): WorkerAsyncStream<RowFrame> {
  const reset = (snapshot: WorkerSnapshotEnvelope): RowFrame => ({
    sessionId,
    base: null,
    snapshot,
    lists: [],
  });
  return {
    cancel: () => stream.cancel?.(),
    async *[Symbol.asyncIterator]() {
      yield reset(first);
      for await (const envelope of stream) yield reset(envelope);
    },
  };
}
