import { mediaError } from "./errors.ts";
import type {
  Api, BackendRequest, MediaError, TroveMediaSession,
} from "@trove/media-ui/bindings";
import type { SourcePresentation } from "./source.ts";
import { VideoSurface } from "./video/surface.ts";
import { CloseErrors } from "./close-result.ts";
import type { BackendCloseResult } from "./close-result.ts";

/** Only the video backend owns a request stream. Image pixels require Rust image leases. */
export class HtmlSurface {
  private readonly video: VideoSurface;
  private acknowledging: Promise<BackendCloseResult> | null = null;
  private closeResult: BackendCloseResult | null = null;

  constructor(private readonly api: Api, private readonly session: TroveMediaSession,
    source: SourcePresentation, mount: HTMLElement) {
    this.video = new VideoSurface(api, session, source, mount);
  }

  async apply(request: BackendRequest): Promise<void> {
    if (request.target.intent === "Closed") await this.closeBackend(request);
    else await this.video.apply(request);
  }

  closeBackend(request: BackendRequest, failure: MediaError | null = null): Promise<BackendCloseResult> {
    return this.acknowledging ??= (async () => {
      const errors = new CloseErrors<MediaError>();
      if (failure !== null) errors.add(failure);
      let drained = false;
      try {
        const disposal = await this.video.dispose();
        errors.merge(disposal.result);
        drained = disposal.drained;
      } catch (error) { errors.add(this.cleanupError(error)); }
      const receipt: BackendCloseResult = { result: errors.snapshot(), drained,
        acknowledged: false, acknowledgementError: null };
      if (receipt.drained) {
        try {
          // Final ACK never uses report()'s ordinary stale-event suppression.
          this.session.reportBackend({ sequence: request.sequence, generation: request.generation,
            event: { tag: "Closed", result: receipt.result } });
          receipt.acknowledged = true;
        } catch (error) { receipt.acknowledgementError = error; }
      }
      this.closeResult = receipt;
      return receipt;
    })();
  }

  backendCloseResult(): BackendCloseResult | null { return this.closeResult; }
  private cleanupError(error: unknown): MediaError {
    return error instanceof this.api.MediaError ? error : mediaError("Browser media cleanup failed", "Backend");
  }

  resources(): { elements: number; objectUrls: number; video?: ReturnType<VideoSurface["resources"]>["video"] } {
    return this.video.resources();
  }
}
