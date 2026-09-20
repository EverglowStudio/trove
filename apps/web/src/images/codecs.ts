/** Narrow typing of the optional browser WebCodecs API (not a Rust binding). */
export interface BrowserImageDecoder {
  tracks: {
    ready: Promise<void>;
    selectedTrack: { frameCount: number; repetitionCount: number } | null;
  };
  decode(options: { frameIndex: number; completeFramesOnly: boolean }): Promise<{ image: VideoFrame; complete: boolean }>;
  close(): void;
}
export interface BrowserImageDecoderConstructor {
  new(options: { data: Uint8Array<ArrayBuffer>; type: string; colorSpaceConversion: "default";
    preferAnimation: boolean }): BrowserImageDecoder;
  isTypeSupported(type: string): Promise<boolean>;
}
export function imageDecoder(): BrowserImageDecoderConstructor | undefined {
  return (globalThis as typeof globalThis & { ImageDecoder?: BrowserImageDecoderConstructor }).ImageDecoder;
}
