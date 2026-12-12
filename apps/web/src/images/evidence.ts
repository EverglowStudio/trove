import type { ImageViewport } from "@trove/media-ui/bindings";
import type { BrowserImagePipeline } from "./pipeline.ts";

/** Debug-only observation of the actual pipeline. Install in the existing host
 * after image dispatch is integrated; never construct a second test renderer. */
export function imageEvidence(pipeline: BrowserImagePipeline) {
  return {
    inspect: () => JSON.parse(JSON.stringify(pipeline.inspect(), (_key, value: unknown) =>
      typeof value === "bigint" ? value.toString() : value)) as unknown,
    view: (view: ImageViewport) => pipeline.setView(view),
    animate: (enabled: boolean) => pipeline.setAnimating(enabled),
    close: () => pipeline.close(),
    pixels: () => {
      const { canvas } = pipeline;
      const context = canvas.getContext("2d", { colorSpace: "srgb", willReadFrequently: true });
      if (!context || !canvas.width || !canvas.height) throw new Error("No submitted image surface");
      // Four one-pixel readbacks; no full-frame FFI/JS copy or synthetic bitmap.
      return [[0.25, 0.25], [0.75, 0.25], [0.25, 0.75], [0.75, 0.75]].map(([x, y]) =>
        Array.from(context.getImageData(Math.floor(canvas.width * x!), Math.floor(canvas.height * y!), 1, 1).data));
    },
  };
}

declare global {
  interface Window { __troveImages?: ReturnType<typeof imageEvidence> }
}
