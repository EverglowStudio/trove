import type { MediaCloseResult } from "@trove/media-ui/bindings";

/** Local cleanup collection; the generated MediaCloseResult remains the wire type. */
export class CloseErrors<T> {
  firstError: T | null = null;
  cleanupErrors: T[] = [];
  omittedCleanupErrors = 0;

  add(error: T): void {
    if (this.firstError === null) this.firstError = error;
    else if (this.cleanupErrors.length < 16) this.cleanupErrors.push(error);
    else this.omittedCleanupErrors = Math.min(0xffff_ffff, this.omittedCleanupErrors + 1);
  }

  merge(result: { firstError: T | null; cleanupErrors: readonly T[]; omittedCleanupErrors: number }): void {
    if (result.firstError !== null) this.add(result.firstError);
    for (const error of result.cleanupErrors) this.add(error);
    this.omittedCleanupErrors = Math.min(0xffff_ffff, this.omittedCleanupErrors + result.omittedCleanupErrors);
  }

  snapshot() {
    return { firstError: this.firstError, cleanupErrors: [...this.cleanupErrors], omittedCleanupErrors: this.omittedCleanupErrors };
  }
}

export interface SurfaceDisposal {
  result: MediaCloseResult;
  drained: boolean;
}

/** ACK errors belong to the host, never to the payload whose delivery failed. */
export interface BackendCloseResult extends SurfaceDisposal {
  acknowledged: boolean;
  acknowledgementError: unknown;
}
