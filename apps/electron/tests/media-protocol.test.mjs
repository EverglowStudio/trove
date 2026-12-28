import { describe, expect, test } from "bun:test";
import crypto from "node:crypto";

import {
  DEFAULT_MAX_CHUNK_BYTES,
  TROVE_MEDIA_SCHEME,
  TROVE_MEDIA_SCHEME_PRIVILEGES,
  createMediaProtocolController,
  matchesIfNoneMatch,
  matchesIfRange,
  parseByteRange,
} from "../electron/media-protocol.mjs";

function createSyntheticMediaHarness(
  byteLength,
  {
    readDelayMs = 0,
    hangUntilCancelled = false,
    initialGeneration = 1n,
    onReadAt = null,
  } = {},
) {
  const backing = new Uint8Array(byteLength);
  for (let i = 0; i < byteLength; i += 1) {
    backing[i] = (i * 31 + (i >>> 8) * 17 + 13) & 0xff;
  }
  const sha256 = crypto.createHash("sha256").update(backing).digest("hex");

  const acquired = new Set();
  const released = new Set();
  let currentGeneration = initialGeneration;
  let cancelledTasks = 0;
  let totalReadAtCalls = 0;
  let maxRequestedChunkLen = 0;
  let activeCompressedLeaseBytes = 0;
  let peakCompressedLeaseBytes = 0;
  let compressedLeaseAcquires = 0;
  let compressedLeaseFinishes = 0;
  let waitEnteredCount = 0;
  const waitEnteredListeners = new Set();
  const observedReadGenerations = [];

  function notifyWaitEntered() {
    for (const listener of Array.from(waitEnteredListeners)) {
      listener();
    }
  }

  function waitForWaitEntered(expectedCount) {
    if (waitEnteredCount >= expectedCount) {
      return Promise.resolve();
    }
    return new Promise((resolve) => {
      const check = () => {
        if (waitEnteredCount >= expectedCount) {
          waitEnteredListeners.delete(check);
          resolve();
        }
      };
      waitEnteredListeners.add(check);
    });
  }

  function acquire(obj, kind) {
    obj.__kind = kind;
    acquired.add(obj);
    return obj;
  }

  function releaseReference(obj) {
    if (!obj) return;
    if (released.has(obj)) {
      throw new Error(`Double releaseReference detected for ${obj.__kind ?? "unknown"}`);
    }
    released.add(obj);
    if (obj.__leaseBytes) {
      activeCompressedLeaseBytes = Math.max(0, activeCompressedLeaseBytes - obj.__leaseBytes);
    }
  }

  function makeMediaHandle({ contentType = "video/mp4", etagHash = sha256 } = {}) {
    const mediaHandle = acquire(
      {
        info() {
          return {
            itemId: "item-1",
            entryId: "entry-1",
            displayName: "sample.mp4",
            file: {
              hash: etagHash,
              size: BigInt(byteLength),
              mediaType: contentType,
            },
          };
        },
        media() {
          return acquire(
            {
              snapshot() {
                return {
                  generation: currentGeneration,
                  source: { size: BigInt(byteLength) },
                };
              },
              reserveResource(gen, kind, bytesBig, priority) {
                if (typeof gen !== "bigint") throw new TypeError("reserveResource gen must be bigint");
                if (kind !== "Compressed") throw new TypeError(`Unexpected resource kind: ${kind}`);
                if (typeof bytesBig !== "bigint") throw new TypeError("reserveResource bytes must be bigint");
                if (priority !== "Visible" && priority !== "AdjacentPrefetch") {
                  throw new TypeError(`Invalid priority: ${String(priority)}`);
                }
                const bytes = Number(bytesBig);
                compressedLeaseAcquires += 1;
                activeCompressedLeaseBytes += bytes;
                if (activeCompressedLeaseBytes > peakCompressedLeaseBytes) {
                  peakCompressedLeaseBytes = activeCompressedLeaseBytes;
                }
                const lease = acquire(
                  {
                    __leaseBytes: bytes,
                    generation: () => gen,
                    reservedBytes: () => bytesBig,
                    finish() {
                      compressedLeaseFinishes += 1;
                    },
                  },
                  "TroveMediaLease",
                );
                return lease;
              },
              readAt(reqGen, offsetBigInt, length, priority) {
                totalReadAtCalls += 1;
                observedReadGenerations.push(reqGen);
                if (typeof reqGen !== "bigint") {
                  throw new TypeError("readAt generation must be bigint");
                }
                if (typeof offsetBigInt !== "bigint") {
                  throw new TypeError("readAt offset must be bigint");
                }
                if (priority !== "Visible" && priority !== "AdjacentPrefetch") {
                  throw new TypeError(`Invalid priority: ${String(priority)}`);
                }
                if (length > maxRequestedChunkLen) {
                  maxRequestedChunkLen = length;
                }

                if (typeof onReadAt === "function") {
                  const hookResult = onReadAt({
                    callIndex: totalReadAtCalls,
                    reqGen,
                    offset: Number(offsetBigInt),
                    length,
                    setGeneration: (g) => {
                      currentGeneration = g;
                    },
                  });
                  if (hookResult?.throwSync) {
                    throw hookResult.throwSync;
                  }
                  if (hookResult?.rejectWait) {
                    return acquire(
                      {
                        cancel() {},
                        wait: () => Promise.reject(hookResult.rejectWait),
                      },
                      "TroveMediaReadTask(Err)",
                    );
                  }
                }

                if (reqGen !== currentGeneration) {
                  const staleErr = new Error("media generation or backend request is stale");
                  staleErr.variant = "Stale";
                  throw staleErr;
                }

                const offset = Number(offsetBigInt);
                let cancelled = false;
                let rejectPending = null;
                let timer = null;

                const task = acquire(
                  {
                    cancel() {
                      if (cancelled) return;
                      cancelled = true;
                      cancelledTasks += 1;
                      if (timer !== null) {
                        clearTimeout(timer);
                        timer = null;
                      }
                      if (rejectPending) {
                        const err = new Error("media request is cancelled");
                        err.variant = "Cancelled";
                        err.errorName = "UniffiCancelled";
                        const fn = rejectPending;
                        rejectPending = null;
                        fn(err);
                      }
                    },
                    wait() {
                      if (cancelled) {
                        const err = new Error("media request is cancelled");
                        err.variant = "Cancelled";
                        return Promise.reject(err);
                      }
                      return new Promise((resolve, reject) => {
                        rejectPending = reject;
                        waitEnteredCount += 1;
                        notifyWaitEntered();
                        if (hangUntilCancelled) {
                          return;
                        }
                        const finish = () => {
                          timer = null;
                          rejectPending = null;
                          if (cancelled) {
                            const err = new Error("media request is cancelled");
                            err.variant = "Cancelled";
                            reject(err);
                            return;
                          }
                          const slice = backing.slice(offset, Math.min(byteLength, offset + length));
                          const buf = acquire(
                            {
                              generation: () => reqGen,
                              length: () => slice.byteLength,
                              copyBytes() {
                                return new Uint8Array(slice);
                              },
                            },
                            "TroveMediaBuffer",
                          );
                          resolve(buf);
                        };
                        if (readDelayMs > 0) {
                          timer = setTimeout(finish, readDelayMs);
                        } else {
                          queueMicrotask(finish);
                        }
                      });
                    },
                  },
                  "TroveMediaReadTask",
                );
                return task;
              },
            },
            "TroveMediaSession",
          );
        },
      },
      "TroveLibraryMedia",
    );
    return mediaHandle;
  }

  return {
    backing,
    sha256,
    releaseReference,
    makeMediaHandle,
    setGeneration: (g) => {
      currentGeneration = g;
    },
    waitForWaitEntered,
    stats: () => ({
      acquiredCount: acquired.size,
      releasedCount: released.size,
      leakedCount: acquired.size - released.size,
      cancelledTasks,
      totalReadAtCalls,
      maxRequestedChunkLen,
      activeCompressedLeaseBytes,
      peakCompressedLeaseBytes,
      compressedLeaseAcquires,
      compressedLeaseFinishes,
      observedReadGenerations: [...observedReadGenerations],
    }),
  };
}

describe("media-protocol RFC 9110 parsing helpers", () => {
  test("parses start-end, open-end, suffix, clamping, and rejects invalid ranges", () => {
    expect(parseByteRange("bytes=0-99", 1000)).toEqual({ ok: true, start: 0, end: 99, length: 100 });
    expect(parseByteRange("bytes=900-", 1000)).toEqual({ ok: true, start: 900, end: 999, length: 100 });
    expect(parseByteRange("bytes=-250", 1000)).toEqual({ ok: true, start: 750, end: 999, length: 250 });
    expect(parseByteRange("bytes=-5000", 1000)).toEqual({ ok: true, start: 0, end: 999, length: 1000 });
    expect(parseByteRange("bytes=500-99999", 1000)).toEqual({ ok: true, start: 500, end: 999, length: 500 });

    expect(parseByteRange("bytes=1000-1001", 1000)).toEqual({ ok: false, status: 416 });
    expect(parseByteRange("bytes=500-400", 1000)).toEqual({ ok: false, status: 416 });
    expect(parseByteRange("bytes=-0", 1000)).toEqual({ ok: false, status: 416 });
    expect(parseByteRange("bytes=-", 1000)).toEqual({ ok: false, status: 416 });
    expect(parseByteRange("bytes=0-10, 20-30", 1000)).toEqual({ ok: false, status: 416 });
    expect(parseByteRange("items=0-10", 1000)).toEqual({ ok: false, status: 416 });
    expect(parseByteRange("bytes=0-0", 0)).toEqual({ ok: false, status: 416 });
  });

  test("validates If-None-Match (weak) and If-Range (strong)", () => {
    expect(matchesIfNoneMatch('"abc"', '"abc"')).toBe(true);
    expect(matchesIfNoneMatch('W/"abc"', '"abc"')).toBe(true);
    expect(matchesIfNoneMatch('"x", "abc"', '"abc"')).toBe(true);
    expect(matchesIfNoneMatch("*", '"abc"')).toBe(true);
    expect(matchesIfNoneMatch('"other"', '"abc"')).toBe(false);

    expect(matchesIfRange('"abc"', '"abc"')).toBe(true);
    expect(matchesIfRange('W/"abc"', '"abc"')).toBe(false);
    expect(matchesIfRange('"other"', '"abc"')).toBe(false);
  });
});

describe("media-protocol HTTP semantics, streaming cap, cancellation, leases, and error finalization", () => {
  test("exports exact scheme name and privileged flags", () => {
    expect(TROVE_MEDIA_SCHEME).toBe("trove-media");
    expect(TROVE_MEDIA_SCHEME_PRIVILEGES).toEqual({
      standard: true,
      secure: true,
      supportFetchAPI: true,
      stream: true,
      corsEnabled: true,
    });
  });

  test("enforces 405, 400, 403, 404, 304, 416, 200, and 206 Range semantics", async () => {
    const harness = createSyntheticMediaHarness(4096);
    const controller = createMediaProtocolController({
      releaseReference: harness.releaseReference,
      maxChunkBytes: 1024,
    });
    const reg = controller.registerMedia({
      paneId: "pane-1",
      mediaHandle: harness.makeMediaHandle(),
    });

    const postRes = await controller.handleRequest(new Request(reg.url, { method: "POST" }));
    expect(postRes.status).toBe(405);
    expect(postRes.headers.get("allow")).toBe("GET, HEAD");

    const badRes = await controller.handleRequest(new Request("trove-media://media/only-one-part"));
    expect(badRes.status).toBe(400);

    const badTokenUrl = `trove-media://media/wrong-token-value/${reg.handleId}`;
    const forbiddenRes = await controller.handleRequest(new Request(badTokenUrl));
    expect(forbiddenRes.status).toBe(403);

    const missingUrl = `trove-media://media/${controller.getSessionToken()}/missing-handle`;
    const notFoundRes = await controller.handleRequest(new Request(missingUrl));
    expect(notFoundRes.status).toBe(404);

    const notModRes = await controller.handleRequest(
      new Request(reg.url, { headers: { "If-None-Match": reg.etag } }),
    );
    expect(notModRes.status).toBe(304);
    expect(notModRes.headers.get("etag")).toBe(reg.etag);

    const headRes = await controller.handleRequest(new Request(reg.url, { method: "HEAD" }));
    expect(headRes.status).toBe(200);
    expect(headRes.headers.get("content-length")).toBe("4096");
    expect(headRes.headers.get("accept-ranges")).toBe("bytes");
    expect(headRes.headers.get("cache-control")).toBe("no-store");
    expect(headRes.headers.get("x-content-type-options")).toBe("nosniff");
    expect(harness.stats().totalReadAtCalls).toBe(0);

    const badRangeRes = await controller.handleRequest(
      new Request(reg.url, { headers: { Range: "bytes=5000-6000" } }),
    );
    expect(badRangeRes.status).toBe(416);
    expect(badRangeRes.headers.get("content-range")).toBe("bytes */4096");

    const r1 = await controller.handleRequest(
      new Request(reg.url, { headers: { Range: "bytes=100-599" } }),
    );
    expect(r1.status).toBe(206);
    expect(r1.headers.get("content-range")).toBe("bytes 100-599/4096");
    expect(r1.headers.get("content-length")).toBe("500");
    const r1Bytes = new Uint8Array(await r1.arrayBuffer());
    expect(Buffer.from(r1Bytes).equals(Buffer.from(harness.backing.subarray(100, 600)))).toBe(true);

    const r2 = await controller.handleRequest(
      new Request(reg.url, { headers: { Range: "bytes=3500-" } }),
    );
    expect(r2.status).toBe(206);
    expect(r2.headers.get("content-range")).toBe("bytes 3500-4095/4096");
    const r2Bytes = new Uint8Array(await r2.arrayBuffer());
    expect(Buffer.from(r2Bytes).equals(Buffer.from(harness.backing.subarray(3500)))).toBe(true);

    const r3 = await controller.handleRequest(
      new Request(reg.url, { headers: { Range: "bytes=-256" } }),
    );
    expect(r3.status).toBe(206);
    expect(r3.headers.get("content-range")).toBe("bytes 3840-4095/4096");
    const r3Bytes = new Uint8Array(await r3.arrayBuffer());
    expect(Buffer.from(r3Bytes).equals(Buffer.from(harness.backing.subarray(3840)))).toBe(true);

    const ifRangeMismatch = await controller.handleRequest(
      new Request(reg.url, {
        headers: { Range: "bytes=0-127", "If-Range": '"stale-etag"' },
      }),
    );
    expect(ifRangeMismatch.status).toBe(200);
    expect((await ifRangeMismatch.arrayBuffer()).byteLength).toBe(4096);

    const ifRangeMatch = await controller.handleRequest(
      new Request(reg.url, {
        headers: { Range: "bytes=0-127", "If-Range": reg.etag },
      }),
    );
    expect(ifRangeMatch.status).toBe(206);
    expect((await ifRangeMatch.arrayBuffer()).byteLength).toBe(128);

    await controller.close();
    expect(harness.stats().leakedCount).toBe(0);
    expect(harness.stats().activeCompressedLeaseBytes).toBe(0);
  });

  test("streams 16 MiB media in bounded <= 256 KiB chunks with Compressed leases and zero leaks", async () => {
    const size16MiB = 16 * 1024 * 1024;
    const harness = createSyntheticMediaHarness(size16MiB);
    const controller = createMediaProtocolController({
      releaseReference: harness.releaseReference,
      maxChunkBytes: DEFAULT_MAX_CHUNK_BYTES,
    });

    const reg = controller.registerMedia({
      paneId: "pane-video",
      mediaHandle: harness.makeMediaHandle(),
    });

    const response = await controller.handleRequest(new Request(reg.url));
    expect(response.status).toBe(200);
    expect(response.headers.get("content-length")).toBe(String(size16MiB));

    const hash = crypto.createHash("sha256");
    let totalBytes = 0;
    let chunkCount = 0;
    const reader = response.body.getReader();
    while (true) {
      const { done, value } = await reader.read();
      if (done) break;
      chunkCount += 1;
      expect(value.byteLength).toBeLessThanOrEqual(DEFAULT_MAX_CHUNK_BYTES);
      totalBytes += value.byteLength;
      hash.update(value);
    }

    expect(totalBytes).toBe(size16MiB);
    expect(chunkCount).toBe(64);
    expect(hash.digest("hex")).toBe(harness.sha256);

    const metrics = controller.getMetrics();
    expect(metrics.completedStreams).toBe(1);
    expect(metrics.activeStreams).toBe(0);
    expect(metrics.inFlightHostCopyBytes).toBe(0);
    expect(metrics.maxChunkBytesObserved).toBeLessThanOrEqual(DEFAULT_MAX_CHUNK_BYTES);
    expect(metrics.bytesStreamed).toBe(size16MiB);

    await controller.close();
    const finalStats = harness.stats();
    expect(finalStats.compressedLeaseAcquires).toBe(64);
    expect(finalStats.compressedLeaseFinishes).toBe(64);
    expect(finalStats.activeCompressedLeaseBytes).toBe(0);
    expect(finalStats.releasedCount).toBe(finalStats.acquiredCount);
    expect(finalStats.leakedCount).toBe(0);
  });

  test("P1-3: uses live TroveMediaSession generation, retries once on generation advance, and errors (never silent EOF) on unresolved Stale", async () => {
    // 1. Seek advances generation mid-read -> retry succeeds with refreshed generation!
    let staleOnce = true;
    const harness1 = createSyntheticMediaHarness(4096, {
      initialGeneration: 1n,
      onReadAt({ callIndex, setGeneration }) {
        if (callIndex === 2 && staleOnce) {
          staleOnce = false;
          setGeneration(2n);
          const err = new Error("media generation or backend request is stale");
          err.variant = "Stale";
          return { rejectWait: err };
        }
        return null;
      },
    });
    const ctrl1 = createMediaProtocolController({
      releaseReference: harness1.releaseReference,
      maxChunkBytes: 1024,
    });
    const reg1 = ctrl1.registerMedia({
      paneId: "pane-seek",
      mediaHandle: harness1.makeMediaHandle(),
    });
    const res1 = await ctrl1.handleRequest(new Request(reg1.url));
    const buf1 = new Uint8Array(await res1.arrayBuffer());
    expect(buf1.byteLength).toBe(4096);
    expect(ctrl1.getMetrics().staleRetries).toBe(1);
    expect(harness1.stats().observedReadGenerations).toContain(1n);
    expect(harness1.stats().observedReadGenerations).toContain(2n);
    await ctrl1.close();
    expect(harness1.stats().leakedCount).toBe(0);

    // 2. Unresolved Stale (generation doesn't recover) MUST error the stream, NOT return truncated EOF!
    const harness2 = createSyntheticMediaHarness(4096, {
      initialGeneration: 1n,
      onReadAt({ callIndex }) {
        if (callIndex === 2) {
          const err = new Error("media generation or backend request is stale");
          err.variant = "Stale";
          return { rejectWait: err };
        }
        return null;
      },
    });
    const ctrl2 = createMediaProtocolController({
      releaseReference: harness2.releaseReference,
      maxChunkBytes: 1024,
    });
    const reg2 = ctrl2.registerMedia({
      paneId: "pane-stale",
      mediaHandle: harness2.makeMediaHandle(),
    });
    const res2 = await ctrl2.handleRequest(new Request(reg2.url));
    await expect(res2.arrayBuffer()).rejects.toThrow("stale");
    expect(ctrl2.getMetrics().activeStreams).toBe(0);
    expect(ctrl2.getMetrics().completedStreams).toBe(0);
    expect(ctrl2.getMetrics().erroredStreams).toBe(1);
    await ctrl2.close();
    expect(harness2.stats().leakedCount).toBe(0);
  });

  test("P1-4: synchronous readAt() throw (Busy) and async wait() error immediately finalize stream and never hang close()", async () => {
    // 1. Synchronous readAt() throw (Busy)
    const busyErr = new Error("media capacity is exhausted");
    busyErr.variant = "Busy";
    const harnessSync = createSyntheticMediaHarness(4096, {
      onReadAt: () => ({ throwSync: busyErr }),
    });
    const ctrlSync = createMediaProtocolController({
      releaseReference: harnessSync.releaseReference,
      maxChunkBytes: 1024,
    });
    const regSync = ctrlSync.registerMedia({
      paneId: "pane-busy",
      mediaHandle: harnessSync.makeMediaHandle(),
    });
    const resSync = await ctrlSync.handleRequest(new Request(regSync.url));
    await expect(resSync.arrayBuffer()).rejects.toThrow("capacity is exhausted");
    expect(ctrlSync.getMetrics().activeStreams).toBe(0);
    expect(ctrlSync.getMetrics().erroredStreams).toBe(1);
    await ctrlSync.close(); // Must resolve immediately without hanging!
    expect(harnessSync.stats().leakedCount).toBe(0);

    // 2. Async wait() rejection (Io)
    const ioErr = new Error("media source I/O failed");
    ioErr.variant = "Io";
    const harnessAsync = createSyntheticMediaHarness(4096, {
      onReadAt: ({ callIndex }) => (callIndex === 2 ? { rejectWait: ioErr } : null),
    });
    const ctrlAsync = createMediaProtocolController({
      releaseReference: harnessAsync.releaseReference,
      maxChunkBytes: 1024,
    });
    const regAsync = ctrlAsync.registerMedia({
      paneId: "pane-io",
      mediaHandle: harnessAsync.makeMediaHandle(),
    });
    const resAsync = await ctrlAsync.handleRequest(new Request(regAsync.url));
    await expect(resAsync.arrayBuffer()).rejects.toThrow("I/O failed");
    expect(ctrlAsync.getMetrics().activeStreams).toBe(0);
    expect(ctrlAsync.getMetrics().erroredStreams).toBe(1);
    await ctrlAsync.close();
    expect(harnessAsync.stats().leakedCount).toBe(0);
  });

  test("P1-10: holds Rust Compressed lease & enforces global host-copy byte budget across concurrent slow consumers", async () => {
    const harness = createSyntheticMediaHarness(8192);
    // Tight 2048-byte global budget with 1024-byte chunks -> at most 2 slow streams can hold queued chunks simultaneously!
    const controller = createMediaProtocolController({
      releaseReference: harness.releaseReference,
      maxChunkBytes: 1024,
      globalCopyBudgetBytes: 2048,
    });
    const reg = controller.registerMedia({
      paneId: "pane-budget",
      mediaHandle: harness.makeMediaHandle(),
    });

    // Start 3 concurrent slow streams without draining them yet.
    const r1 = await controller.handleRequest(new Request(reg.url));
    const r2 = await controller.handleRequest(new Request(reg.url));
    const r3 = await controller.handleRequest(new Request(reg.url));

    // All 3 reads resolve on microtasks; flush microtask queue deterministically until stream 3 blocks on budget.
    for (let turn = 0; turn < 64 && controller.getMetrics().copyBudgetWaiters < 1; turn += 1) {
      await Promise.resolve();
    }
    const midMetrics = controller.getMetrics();
    expect(midMetrics.inFlightHostCopyBytes).toBeLessThanOrEqual(2048);
    expect(midMetrics.peakHostCopyBytes).toBeLessThanOrEqual(2048);
    expect(harness.stats().activeCompressedLeaseBytes).toBeGreaterThan(0);
    expect(harness.stats().activeCompressedLeaseBytes).toBeLessThanOrEqual(2048);
    expect(midMetrics.copyBudgetWaiters).toBeGreaterThanOrEqual(1);

    // Cancel slow stream 1 -> frees budget for waiting stream 3!
    await r1.body.cancel();
    const [b2, b3] = await Promise.all([r2.arrayBuffer(), r3.arrayBuffer()]);
    expect(b2.byteLength).toBe(8192);
    expect(b3.byteLength).toBe(8192);

    expect(controller.getMetrics().inFlightHostCopyBytes).toBe(0);
    expect(harness.stats().activeCompressedLeaseBytes).toBe(0);

    await controller.close();
    expect(harness.stats().leakedCount).toBe(0);
  });

  test("propagates AbortSignal, reader.cancel(), pane replacement, and token rotation to Rust task.cancel() with zero leaks", async () => {
    const harness = createSyntheticMediaHarness(2 * 1024 * 1024, { hangUntilCancelled: true });
    const controller = createMediaProtocolController({
      releaseReference: harness.releaseReference,
      maxChunkBytes: 64 * 1024,
    });

    const reg1 = controller.registerMedia({
      paneId: "pane-abort",
      mediaHandle: harness.makeMediaHandle(),
    });
    const abortController = new AbortController();
    const res1 = await controller.handleRequest(
      new Request(reg1.url, { signal: abortController.signal }),
    );
    const reader1 = res1.body.getReader();
    const readPromise1 = reader1.read().catch((err) => err);
    await harness.waitForWaitEntered(1);
    abortController.abort();
    await readPromise1;
    expect(harness.stats().cancelledTasks).toBe(1);

    const res2 = await controller.handleRequest(new Request(reg1.url));
    const reader2 = res2.body.getReader();
    const readPromise2 = reader2.read().catch(() => null);
    await harness.waitForWaitEntered(2);
    await reader2.cancel("seek");
    await readPromise2;
    expect(harness.stats().cancelledTasks).toBe(2);

    const res3 = await controller.handleRequest(new Request(reg1.url));
    const reader3 = res3.body.getReader();
    const readPromise3 = reader3.read().catch(() => null);
    await harness.waitForWaitEntered(3);
    const reg2 = controller.registerMedia({
      paneId: "pane-abort",
      mediaHandle: harness.makeMediaHandle(),
    });
    await readPromise3;
    expect(harness.stats().cancelledTasks).toBe(3);

    const staleRes = await controller.handleRequest(new Request(reg1.url));
    expect(staleRes.status).toBe(404);

    const res4 = await controller.handleRequest(new Request(reg2.url));
    const reader4 = res4.body.getReader();
    const readPromise4 = reader4.read().catch(() => null);
    await harness.waitForWaitEntered(4);
    const { drain } = controller.rotateSessionToken();
    await drain();
    await readPromise4;
    expect(harness.stats().cancelledTasks).toBe(4);

    const postRotateRes = await controller.handleRequest(new Request(reg2.url));
    expect(postRotateRes.status).toBe(403);

    await controller.close();
    expect(controller.getMetrics().activeStreams).toBe(0);
    expect(harness.stats().leakedCount).toBe(0);
  });

  test("serves bounded LRU thumbnails over trove-media://thumb/<token>/<key> and supports explicit eviction", async () => {
    const controller = createMediaProtocolController({
      releaseReference: () => {},
      thumbMaxEntryBytes: 1024,
      thumbMaxTotalBytes: 2048,
    });

    expect(() =>
      controller.registerThumbnail({
        key: "too-big",
        bytes: new Uint8Array(2048),
      }),
    ).toThrow();

    const t1 = controller.registerThumbnail({
      key: "item-1",
      bytes: new Uint8Array(900).fill(1),
      contentType: "image/webp",
    });
    const t2 = controller.registerThumbnail({
      key: "item-2",
      bytes: new Uint8Array(900).fill(2),
      contentType: "image/webp",
    });

    const hit1 = await controller.handleRequest(new Request(t1.url));
    expect(hit1.status).toBe(200);
    expect(hit1.headers.get("content-type")).toBe("image/webp");
    expect((await hit1.arrayBuffer()).byteLength).toBe(900);

    const hit304 = await controller.handleRequest(
      new Request(t1.url, { headers: { "If-None-Match": t1.etag } }),
    );
    expect(hit304.status).toBe(304);

    const t3 = controller.registerThumbnail({
      key: "item-3",
      bytes: new Uint8Array(900).fill(3),
    });
    expect(controller.getMetrics().thumbnailBytes).toBe(1800);
    expect((await controller.handleRequest(new Request(t2.url))).status).toBe(404);
    expect((await controller.handleRequest(new Request(t1.url))).status).toBe(200);
    expect((await controller.handleRequest(new Request(t3.url))).status).toBe(200);

    // Explicit eviction (P1-11)
    expect(controller.getThumbnailUrl("item-3")).toBe(t3.url);
    expect(controller.evictThumbnail("item-3")).toBe(true);
    expect(controller.getThumbnailUrl("item-3")).toBeNull();
    expect((await controller.handleRequest(new Request(t3.url))).status).toBe(404);

    await controller.close();
  });

  test("enforces exact trusted-origin CORS for Range fetch while rejecting untrusted origins with 403", async () => {
    const harness = createSyntheticMediaHarness(4096);
    const controller = createMediaProtocolController({
      releaseReference: harness.releaseReference,
      isTrustedOrigin: (origin) => origin === "trove-app://app",
    });
    const reg = controller.registerMedia({
      paneId: "pane-cors",
      mediaHandle: harness.makeMediaHandle(),
    });

    // Trusted origin OPTIONS preflight for Range succeeds with exact Origin (never *)
    const preflightOk = await controller.handleRequest(
      new Request(reg.url, {
        method: "OPTIONS",
        headers: {
          Origin: "trove-app://app",
          "Access-Control-Request-Method": "GET",
          "Access-Control-Request-Headers": "range",
        },
      }),
    );
    expect(preflightOk.status).toBe(204);
    expect(preflightOk.headers.get("access-control-allow-origin")).toBe("trove-app://app");
    expect(preflightOk.headers.get("access-control-allow-headers")).toContain("Range");

    // Trusted origin GET Range returns 206 with exact ACAO & exposed headers
    const rangeOk = await controller.handleRequest(
      new Request(reg.url, {
        method: "GET",
        headers: { Origin: "trove-app://app", Range: "bytes=0-127" },
      }),
    );
    expect(rangeOk.status).toBe(206);
    expect(rangeOk.headers.get("access-control-allow-origin")).toBe("trove-app://app");
    expect(rangeOk.headers.get("access-control-expose-headers")).toContain("Content-Range");
    expect((await rangeOk.arrayBuffer()).byteLength).toBe(128);

    // Untrusted origin OPTIONS and GET are strictly rejected with 403 and NO ACAO header
    const evilPreflight = await controller.handleRequest(
      new Request(reg.url, {
        method: "OPTIONS",
        headers: { Origin: "https://evil.example", "Access-Control-Request-Method": "GET" },
      }),
    );
    expect(evilPreflight.status).toBe(403);
    expect(evilPreflight.headers.get("access-control-allow-origin")).toBeNull();

    const evilGet = await controller.handleRequest(
      new Request(reg.url, {
        method: "GET",
        headers: { Origin: "https://evil.example" },
      }),
    );
    expect(evilGet.status).toBe(403);
    expect(evilGet.headers.get("access-control-allow-origin")).toBeNull();

    await controller.close();
    expect(harness.stats().leakedCount).toBe(0);
  });

  test("P1-07: records lossless U64String UI mediaGeneration separately from TroveMediaSession readAt() generation", async () => {
    const harness = createSyntheticMediaHarness(2048, { initialGeneration: 41n });
    const controller = createMediaProtocolController({
      releaseReference: harness.releaseReference,
      maxChunkBytes: 1024,
    });

    const reg = controller.registerMedia({
      paneId: "pane-gen",
      mediaHandle: harness.makeMediaHandle(),
      mediaGeneration: "9007199254740993",
    });

    expect(reg.mediaGeneration).toBe("9007199254740993");
    expect(reg.sessionGeneration).toBe("41");

    const res = await controller.handleRequest(
      new Request(reg.url, { headers: { Range: "bytes=0-63" } }),
    );
    expect(res.status).toBe(206);
    expect((await res.arrayBuffer()).byteLength).toBe(64);
    expect(harness.stats().observedReadGenerations).toEqual([41n]);

    expect(() =>
      controller.registerMedia({
        paneId: "pane-bad-gen",
        mediaHandle: harness.makeMediaHandle(),
        mediaGeneration: "01",
      }),
    ).toThrow(/mediaGeneration/);

    await controller.close();
  });
});
