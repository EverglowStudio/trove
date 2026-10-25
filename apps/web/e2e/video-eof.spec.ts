import type { Page } from "playwright/test";
import type { TroveMediaSession } from "@trove/media-ui/bindings";
import { boot, closeVideo, expect, observeObjects, openChannel, sameVideo, seekFrame, test, videoSample } from "./video-fixtures.ts";

interface EofSample {
  stage: string;
  timeMs: number;
  trusted: boolean | null;
  mediaState: MediaSource["readyState"] | null;
  updating: boolean | null;
  range: { start: number; end: number } | null;
  currentTime: number | null;
  duration: number | null;
  ended: boolean | null;
  buffered: { start: number; end: number }[];
  phase: string | null;
  generation: string | null;
  sequence: string | null;
  compressed: string | null;
  retained: number;
}
interface EofEvidence {
  samples: EofSample[];
  dropped: number;
  nativeEnded: number;
  nativeAppends: number;
  frames: number;
  lastPts: number | null;
  frameCallback: number | null;
}
declare global {
  interface Window {
    __videoContractEof: EofEvidence;
    __videoContractEofSession: TroveMediaSession;
  }
}

/** Observe real native calls/events; never dispatch, delay or replace completion. */
async function observeEof(page: Page) {
  await page.evaluate(() => {
    const evidence: EofEvidence = window.__videoContractEof = { samples: [], dropped: 0, nativeEnded: 0,
      nativeAppends: 0, frames: 0, lastPts: null, frameCallback: null };
    const sources = new WeakMap<SourceBuffer, MediaSource>();
    const operations = new WeakMap<SourceBuffer, string>();
    const record = (stage: string, media: MediaSource | null, buffer: SourceBuffer | null = null,
      event: Event | null = null, range: EofSample["range"] = null) => {
      if (evidence.samples.length === 128) { evidence.dropped++; return; }
      const element = document.querySelector("video");
      const state = window.__troveMedia.session()?.snapshot();
      const buffered: EofSample["buffered"] = [];
      if (element) for (let i = 0; i < element.buffered.length; i++) {
        buffered.push({ start: element.buffered.start(i), end: element.buffered.end(i) });
      }
      evidence.samples.push({ stage, timeMs: performance.now(), trusted: event?.isTrusted ?? null,
        mediaState: media?.readyState ?? null, updating: buffer?.updating ?? null, range,
        currentTime: element?.currentTime ?? null,
        duration: element && Number.isFinite(element.duration) ? element.duration : null,
        ended: element?.ended ?? null, buffered, phase: state?.phase ?? null,
        generation: state?.generation.toString() ?? null, sequence: state?.sequence.toString() ?? null,
        compressed: state?.budget.compressedBytes.toString() ?? null,
        retained: window.__troveMedia.inspect().surface.video?.retainedBytes ?? 0 });
    };
    const create = URL.createObjectURL;
    URL.createObjectURL = object => {
      const url = create.call(URL, object);
      if (object instanceof MediaSource) for (const name of ["sourceopen", "sourceended", "sourceclose"]) {
        object.addEventListener(name, event => record(name, object, null, event));
      }
      return url;
    };
    const addSourceBuffer = MediaSource.prototype.addSourceBuffer;
    MediaSource.prototype.addSourceBuffer = function(mime) {
      const buffer = addSourceBuffer.call(this, mime);
      sources.set(buffer, this);
      // Register before production can attach its completion listener.
      buffer.addEventListener("updateend", event => {
        record(`${operations.get(buffer) ?? "unknown"}-updateend`, this, buffer, event);
        operations.delete(buffer);
      });
      return buffer;
    };
    const remove = SourceBuffer.prototype.remove;
    SourceBuffer.prototype.remove = function(start, end) {
      const media = sources.get(this) ?? null;
      record("remove-before", media, this, null, { start, end });
      operations.set(this, "remove");
      const result = remove.call(this, start, end);
      record("remove-return", media, this, null, { start, end });
      return result;
    };
    const append = SourceBuffer.prototype.appendBuffer;
    SourceBuffer.prototype.appendBuffer = function(bytes) {
      operations.set(this, "append");
      const result = append.call(this, bytes);
      evidence.nativeAppends++;
      record("append-return", sources.get(this) ?? null, this);
      return result;
    };
    const endOfStream = MediaSource.prototype.endOfStream;
    MediaSource.prototype.endOfStream = function(error) {
      record("eos-call", this);
      const result = endOfStream.call(this, error);
      record("eos-return", this);
      return result;
    };
    for (const name of ["playing", "waiting", "pause", "seeking", "seeked", "ended"]) {
      document.addEventListener(name, event => {
        if (!(event.target instanceof HTMLVideoElement)) return;
        if (name === "ended" && event.isTrusted) evidence.nativeEnded++;
        record(`native-${name}`, window.__videoContractObjects.media[0] ?? null, null, event);
      }, { capture: true });
    }
  });
}

async function stopFrames(page: Page) {
  await page.evaluate(() => {
    const evidence = window.__videoContractEof;
    if (evidence.frameCallback !== null) window.__videoContractElement?.cancelVideoFrameCallback(evidence.frameCallback);
    evidence.frameCallback = null;
  });
}

async function endedPlayback(page: Page, identity: string, count: number) {
  await expect.poll(() => page.evaluate(() => ({ native: window.__videoContractEof.nativeEnded,
    ended: window.__videoContractElement.ended, phase: window.__troveMedia.session()!.snapshot().phase })))
    .toEqual({ native: count, ended: true, phase: "Ended" });
  // Drain any fill triggered by the browser's final timeupdate before counting
  // appends. The observer does not synthesize another timeupdate or fill call.
  await expect.poll(() => page.evaluate(() => window.__troveMedia.inspect().surface.video?.activeAppends)).toBe(0);
  const finalPts = videoSample(identity).actual.pts_seconds.at(-1)!;
  await expect.poll(() => page.evaluate(pts => Math.abs((window.__videoContractEof.lastPts ?? -1) - pts), finalPts)).toBeLessThanOrEqual(0.002);
  const result = await page.evaluate(() => ({ native: window.__videoContractEof.nativeEnded,
    ended: window.__videoContractElement.ended, phase: window.__troveMedia.session()!.snapshot().phase,
    media: window.__videoContractObjects.media.map(source => source.readyState),
    nativeAppends: window.__videoContractEof.nativeAppends, frames: window.__videoContractEof.frames, pts: window.__videoContractEof.lastPts,
    sameSession: window.__troveMedia.session() === window.__videoContractEofSession,
    state: window.__troveMedia.session()!.snapshot(), surface: window.__troveMedia.inspect().surface }));
  expect(result.native).toBe(count);
  expect(result.ended).toBe(true);
  expect(result.phase).toBe("Ended");
  expect(result.media).toEqual(["ended"]);
  expect(result.sameSession).toBe(true);
  expect(result.state.error).toBeNull();
  expect(Number(result.state.budget.compressedBytes)).toBeLessThanOrEqual(33_554_432);
  await sameVideo(page);
  return result;
}

for (const route of ["file-mkv", "channel-mp4"]) {
  test(`EOF: ${route} restores EOS after eviction, ends natively, seeks and closes`, async ({ page, videoServer }, info) => {
    const identity = route === "file-mkv" ? "video-tracks" : "video-1080p";
    const entry = videoSample(identity);
    const errors: string[] = [];
    const passes: Awaited<ReturnType<typeof endedPlayback>>[] = [];
    const firstRow = videoServer.rows.length;
    page.on("pageerror", error => errors.push(error.message));
    await observeObjects(page);
    await boot(page);
    await observeEof(page);
    try {
      if (route === "file-mkv") {
        await page.getByLabel("Choose media files").setInputFiles(entry.path);
        await expect(page.getByTestId("media-phase")).toHaveAttribute("data-phase", "Ready");
      } else await openChannel(page, videoServer.select(identity));
      expect(await page.evaluate(() => window.__troveMedia.session()!.snapshot().capabilities!.backend)).toBe("mediabunny-mse");
      await page.evaluate(() => {
        window.__videoContractElement = document.querySelector("video")!;
        window.__videoContractUrl = window.__videoContractElement.currentSrc;
        window.__videoContractEofSession = window.__troveMedia.session()!;
        const frame = (_now: number, metadata: VideoFrameCallbackMetadata) => {
          window.__videoContractEof.frames++;
          window.__videoContractEof.lastPts = metadata.mediaTime;
          window.__videoContractEof.frameCallback = window.__videoContractElement.requestVideoFrameCallback(frame);
        };
        window.__videoContractEof.frameCallback = window.__videoContractElement.requestVideoFrameCallback(frame);
      });
      await page.getByRole("button", { name: "Play", exact: true }).click();
      const first = await endedPlayback(page, identity, 1);
      passes.push(first);
      expect(first.frames).toBeGreaterThan(2);
      // Both fixed media corpus inputs contain exactly two GOPs, starting at 0s and 2s.
      expect(first.nativeAppends).toBe(2);
      expect(first.surface.video?.appended).toBe(2);
      expect(first.surface.video?.evicted).toBeGreaterThan(0);
      const samples = await page.evaluate(() => window.__videoContractEof.samples);
      const evict = samples.findIndex(row => row.stage === "remove-before" && row.mediaState === "ended"
        && row.range !== null && row.currentTime !== null && row.range.end < row.currentTime);
      expect(evict).toBeGreaterThanOrEqual(0);
      const reopened = samples.findIndex((row, index) => index > evict && row.stage === "remove-return"
        && row.mediaState === "open" && row.updating === true);
      expect(reopened).toBeGreaterThan(evict);
      const drained = samples.findIndex((row, index) => index > reopened && row.stage === "remove-updateend"
        && row.trusted === true && row.updating === false);
      expect(drained).toBeGreaterThan(reopened);
      const eos = samples.findIndex((row, index) => index > drained && row.stage === "eos-return" && row.mediaState === "ended");
      expect(eos).toBeGreaterThan(drained);
      const sourceEnded = samples.findIndex((row, index) => index > eos && row.stage === "sourceended" && row.trusted === true);
      expect(sourceEnded).toBeGreaterThan(eos);
      const ended = samples.findIndex((row, index) => index > sourceEnded && row.stage === "native-ended" && row.trusted === true);
      expect(ended).toBeGreaterThan(sourceEnded);
      expect(samples.slice(reopened, ended).some(row => row.stage === "append-return")).toBe(false);
      await page.evaluate(() => window.__troveMedia.session()!.command({ tag: "Pause" }));
      await seekFrame(page, identity, 1);
      expect(await page.evaluate(() => window.__videoContractElement.paused)).toBe(true);
      const frames = await page.evaluate(() => { window.__videoContractEof.lastPts = null; return window.__videoContractEof.frames; });
      await page.getByRole("button", { name: "Play", exact: true }).click();
      const second = await endedPlayback(page, identity, 2);
      passes.push(second);
      expect(second.frames).toBeGreaterThan(frames + 2);
      expect(second.nativeAppends).toBe(4);
      expect(second.surface.video?.appended).toBe(4);
      expect(await page.evaluate(() => window.__videoContractEof.dropped)).toBe(0);
      await stopFrames(page);
      await closeVideo(page);
      expect(await page.evaluate(() => window.__troveMedia.inspect().closeError)).toBeNull();
      expect(errors).toEqual([]);
    } finally {
      await stopFrames(page);
      await info.attach("native-eof.json", { body: JSON.stringify({ route, source: entry.sha256, passes, errors,
        rows: videoServer.rows.slice(firstRow), browser: await page.evaluate(() => ({ evidence: window.__videoContractEof,
          state: window.__troveMedia.session()?.snapshot() ?? null, inspect: window.__troveMedia.inspect(),
          objects: { urls: window.__videoContractObjects.urls.size,
            media: window.__videoContractObjects.media.map(source => ({ state: source.readyState, buffers: source.sourceBuffers.length })) },
        })) }, (_, value) => typeof value === "bigint" ? value.toString() : value, 2), contentType: "application/json" });
    }
  });
}
