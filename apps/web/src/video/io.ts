import { releaseReference } from "@trove/media-ui/bindings";
import { mediaError } from "../errors.ts";
import type { Api, TroveMediaBuffer, TroveMediaLease, TroveMediaSession } from "@trove/media-ui/bindings";
import type { VideoIO, VideoLease } from "@weft-media/video";

export class VideoAllocation implements VideoLease {
  constructor(readonly lease: TroveMediaLease) {}
  ensureCurrent(): void { this.lease.ensureCurrent(); }
  finish(): void { this.lease.finish(); }
  dispose(): void { releaseReference(this.lease); }
}

/** Copies are charged before crossing FFI; library retention has its own lease. */
export function videoIO(api: Api, session: TroveMediaSession): VideoIO {
  return {
    size: Number(session.snapshot().source.size),
    cancelled(error) {
      return error instanceof api.MediaError && ["Stale", "Closed", "Cancelled"].includes(error.variant);
    },
    current(generation) {
      const state = session.snapshot();
      if (state.generation !== generation || ["Closing", "Closed", "Failed", "Unsupported"].includes(state.phase)) {
        throw mediaError("Video operation was superseded", "Stale");
      }
    },
    reserve(generation, bytes) {
      return new VideoAllocation(session.reserveResource(generation, "Compressed", BigInt(bytes), "Visible"));
    },
    fail(kind): never { throw mediaError("Video platform could not complete the operation", kind); },
    async read(generation, start, length) {
      let buffer: TroveMediaBuffer | null = null;
      let copy: TroveMediaLease | null = null;
      const task = session.readAt(generation, BigInt(start), length, "Visible");
      try {
        buffer = await task.wait();
        copy = session.reserveResource(generation, "Compressed", BigInt(length * 3), "Visible");
        const bytes = new Uint8Array(length);
        buffer.copyInto(bytes);
        return bytes;
      } finally { if (buffer) releaseReference(buffer); if (copy) releaseReference(copy); releaseReference(task); }
    },
  };
}
