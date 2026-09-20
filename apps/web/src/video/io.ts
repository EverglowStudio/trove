import type { Api, TroveMediaBuffer, TroveMediaLease, TroveMediaSession } from "@trove/media-ui/bindings";
import type { VideoIO } from "@weft-media/video";

/** Copies are charged before crossing FFI; library retention has its own lease. */
export function videoIO(api: Api, session: TroveMediaSession): VideoIO {
  return {
    size: Number(session.snapshot().source.size),
    cancelled(error) {
      return error instanceof api.MediaError && ["Stale", "Closed", "Cancelled"].includes(error.variant ?? "");
    },
    current(generation) {
      const state = session.snapshot();
      if (state.generation !== generation || ["Closing", "Closed", "Failed", "Unsupported"].includes(state.phase)) {
        throw new api.MediaError("Video operation was superseded", "Stale");
      }
    },
    reserve(generation, bytes) { return session.reserveResource(generation, "Compressed", BigInt(bytes), "Visible"); },
    fail(kind): never { throw new api.MediaError("Video platform could not complete the operation", kind); },
    async read(generation, start, length) {
      let buffer: TroveMediaBuffer | null = null;
      let copy: TroveMediaLease | null = null;
      const task = session.readAt(generation, BigInt(start), length, "Visible");
      try {
        buffer = await task.wait();
        copy = session.reserveResource(generation, "Compressed", BigInt(length * 3), "Visible");
        const bytes = buffer.copyBytes();
        if (!(bytes.buffer instanceof ArrayBuffer)) throw new api.MediaError("Video requires owned bytes", "Integrity");
        return new Uint8Array(bytes.buffer, bytes.byteOffset, bytes.byteLength);
      } finally { buffer?.dispose(); copy?.dispose(); task.dispose(); }
    },
  };
}
