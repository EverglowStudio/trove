#!/usr/bin/env bun
/**
 * Trove Electron Host Performance Benchmark Harness.
 *
 * Benchmarks and enforces hard performance budgets for:
 * 1. 10,000-row virtual window dispatch/snapshot latency (p50/p95 ms) & IPC frame bytes.
 * 2. 1,000 rapid state updates coalescing ratio & IPC byte reduction.
 * 3. 64 MiB zero-copy `trove-media://` Range streaming:
 *    - first-byte latency (ms)
 *    - 50 random seeks latency (p50/p95 ms)
 *    - sustained streaming throughput (MiB/s)
 *    - max chunk size (<= 256 KiB)
 *    - RSS delta (MiB)
 *    - zero leaked handles
 */

import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";

import {
  DEFAULT_MAX_CHUNK_BYTES,
  createMediaProtocolController,
} from "../electron/media-protocol.mjs";
import { createElectronRustHost } from "../electron/rust-host.mjs";

function percentile(samples, p) {
  if (samples.length === 0) return 0;
  const sorted = [...samples].sort((a, b) => a - b);
  const idx = Math.min(sorted.length - 1, Math.max(0, Math.ceil((p / 100) * sorted.length) - 1));
  return sorted[idx];
}

function round(n, digits = 3) {
  const factor = 10 ** digits;
  return Math.round(n * factor) / factor;
}

function createPushStream() {
  const queue = [];
  const waiters = [];
  let closed = false;
  const stream = {
    push(val) {
      if (closed) return;
      if (waiters.length > 0) waiters.shift().resolve({ value: val, done: false });
      else queue.push(val);
    },
    close() {
      if (closed) return;
      closed = true;
      while (waiters.length > 0) waiters.shift().resolve({ value: undefined, done: true });
    },
    async cancel() {
      stream.close();
    },
    next() {
      if (queue.length > 0) return Promise.resolve({ value: queue.shift(), done: false });
      if (closed) return Promise.resolve({ value: undefined, done: true });
      return new Promise((resolve) => waiters.push({ resolve }));
    },
    [Symbol.asyncIterator]() {
      return stream;
    },
  };
  return stream;
}

function makeEnvelope(instanceId, rev, json, generation = 1n) {
  return {
    instanceId,
    decisionJson: null,
    sequence: rev,
    revision: rev,
    viewRevision: rev,
    pendingRevision: 0n,
    eventCursor: rev,
    generation,
    json,
  };
}

function makeDecisionJson(instanceId, rev) {
  const s = rev.toString(10);
  return JSON.stringify({
    admission: "applied",
    instance_id: instanceId,
    sequence: s,
    revision: s,
    view_revision: s,
    pending_revision: "0",
    event_cursor: s,
    facts_json: [],
  });
}

async function runVirtualWindowAndCoalescingBenchmarks() {
  const tempRoot = await fs.mkdtemp(path.join(os.tmpdir(), "trove-electron-bench-"));
  const liveHandles = new Set();
  const track = (obj) => {
    liveHandles.add(obj);
    return obj;
  };
  const releaseReference = (obj) => {
    if (obj) liveHandles.delete(obj);
  };

  // Build synthetic 10,000-row catalog in "Rust" memory; only virtual viewport slices cross IPC.
  const TOTAL_ROWS = 10_000;
  const VIEWPORT_ROWS = 60;
  const allRows = Array.from({ length: TOTAL_ROWS }, (_, idx) => ({
    row_id: `row-${String(idx).padStart(5, "0")}`,
    title: `Media Item #${idx}`,
    size_bytes: 1024 * 1024 + idx * 512,
    rating: idx % 6,
    tags: ["archive", `bucket-${idx % 20}`],
  }));
  const fullCatalogBytes = Buffer.byteLength(
    JSON.stringify({ total_rows: TOTAL_ROWS, rows: allRows }),
  );

  const streamsToClose = [];
  const makeTrackedStream = () => {
    const s = createPushStream();
    streamsToClose.push(s);
    return s;
  };

  let viewRowStream = null;
  let viewRev = 1n;
  const viewInstanceId = "bench-view-inst-1";
  let currentViewJson = JSON.stringify({
    session_id: "pane-catalog",
    pane_id: "pane-catalog",
    phase: { phase: "ready" },
    total_rows: TOTAL_ROWS,
    window_start: 0,
    rows: allRows.slice(0, VIEWPORT_ROWS),
  });

  const workspaceSnap = {
    workspace_id: "ws-bench",
    active_tab_id: "tab-1",
    focused_pane_id: "pane-catalog",
    tabs: {
      "tab-1": {
        tab_id: "tab-1",
        root: {
          node: "leaf",
          pane_id: "pane-catalog",
          kind: { kind: "view", session_id: "pane-catalog" },
        },
      },
    },
  };

  const makeObserved = (instanceId, initialJson) => {
    const updates = makeTrackedStream();
    const facts = makeTrackedStream();
    return track({
      initialEnvelope: () => makeEnvelope(instanceId, 1n, initialJson),
      updates: () => updates,
      facts: () => facts,
    });
  };

  const mockBindings = {
    releaseReference,
    async close() {},
    trove_ffi: {
      TroveMediaBuffer: class {
        copyBytes() {
          return new Uint8Array(0);
        }
      },
      TroveLibrary: {
        async openExisting() {
          return track({ async close() {} });
        },
      },
      TroveUiApp: {
        fromLibrary() {
          return track({
            targetStatusJson: () => JSON.stringify({ read_only_ceiling: false }),
            async openCoordinator() {
              return track({
                observeWorkspace: () => makeObserved("bench-ws-1", JSON.stringify(workspaceSnap)),
                observeConnection: () => makeObserved("bench-conn-1", JSON.stringify({ phase: "connected" })),
                observeActionCenter: () => makeObserved("bench-ac-1", JSON.stringify({ commands: {} })),
                observeThumbnails: () => makeObserved("bench-thumb-1", JSON.stringify({ cache_bytes: 0 })),
                workspacePendingUpdatesJson: () => makeTrackedStream(),
                thumbnailsPendingUpdatesJson: () => makeTrackedStream(),
                workspacePendingWorkJson: () => "[]",
                thumbnailsPendingWorkJson: () => "[]",
                workspaceSnapshotJson: () => JSON.stringify(workspaceSnap),
                snapshotJson: () =>
                  JSON.stringify({
                    active_view_pane_ids: ["pane-catalog"],
                    active_media_pane_ids: [],
                    active_inspector_pane_ids: [],
                  }),
                async reconcilePanesJson() {
                  return JSON.stringify({
                    spawned_view_panes: ["pane-catalog"],
                    spawned_media_panes: [],
                    spawned_inspector_panes: [],
                    retired_view_panes: [],
                    retired_media_panes: [],
                    retired_inspector_panes: [],
                    retirement_errors: [],
                  });
                },
                viewPaneInstanceId: () => viewInstanceId,
                viewSnapshotJson: () => currentViewJson,
                viewSnapshotEnvelope: () => makeEnvelope(viewInstanceId, viewRev, currentViewJson),
                observeViewRows: () => {
                  viewRowStream = makeTrackedStream();
                  return track({
                    initialFrame: () => ({
                      sessionId: "pane-catalog",
                      base: null,
                      snapshot: makeEnvelope(viewInstanceId, viewRev, currentViewJson),
                      lists: [],
                    }),
                    updates: () => viewRowStream,
                  });
                },
                async dispatchViewJson(_paneId, intentJson) {
                  const intent = JSON.parse(intentJson);
                  const start = Math.max(
                    0,
                    Math.min(TOTAL_ROWS - VIEWPORT_ROWS, intent.offset ?? 0),
                  );
                  viewRev += 1n;
                  currentViewJson = JSON.stringify({
                    session_id: "pane-catalog",
                    pane_id: "pane-catalog",
                    phase: { phase: "ready" },
                    total_rows: TOTAL_ROWS,
                    window_start: start,
                    rows: allRows.slice(start, start + VIEWPORT_ROWS),
                  });
                  viewRowStream.push({
                    sessionId: "pane-catalog",
                    base: null,
                    snapshot: makeEnvelope(viewInstanceId, viewRev, currentViewJson),
                    lists: [],
                  });
                  return makeDecisionJson(viewInstanceId, viewRev);
                },
                async close() {
                  for (const s of streamsToClose) s.close();
                  return { clean: true, errors: [] };
                },
              });
            },
            async close() {
              return { clean: true, errors: [] };
            },
          });
        },
      },
    },
  };

  const emittedBatches = [];
  const mediaProtocol = createMediaProtocolController({ releaseReference });
  const host = createElectronRustHost({
    bindings: mockBindings,
    mediaProtocol,
    cacheRoot: tempRoot,
    onSnapshotBatch: (batch) => emittedBatches.push(batch),
    coalesceMs: 16,
  });

  try {
    await host.connect({ mode: "openExisting", root: "/tmp/bench-lib", workspaceId: "ws-bench" });

    // Benchmark 1: 10,000-row virtual window scroll dispatches (100 viewport jumps)
    const dispatchLatenciesMs = [];
    const ipcFrameBytes = [];
    for (let step = 0; step < 100; step += 1) {
      const offset = (step * 97) % (TOTAL_ROWS - VIEWPORT_ROWS);
      const t0 = performance.now();
      const decision = await host.dispatch({
        domain: "view",
        handleId: "pane-catalog",
        intent: { type: "ScrollWindow", offset },
      });
      const dt = performance.now() - t0;
      dispatchLatenciesMs.push(dt);
      ipcFrameBytes.push(Buffer.byteLength(JSON.stringify(decision)));
    }

    // Benchmark 2: 1,000 rapid state updates coalescing ratio & IPC byte reduction
    emittedBatches.length = 0;
    const RAPID_UPDATES = 1_000;
    let rawUpdateBytes = 0;
    for (let i = 1; i <= RAPID_UPDATES; i += 1) {
      const start = (i * 13) % (TOTAL_ROWS - VIEWPORT_ROWS);
      const payload = JSON.stringify({
        session_id: "pane-catalog",
        pane_id: "pane-catalog",
        phase: { phase: "ready" },
        total_rows: TOTAL_ROWS,
        window_start: start,
        tick: i,
        rows: allRows.slice(start, start + VIEWPORT_ROWS),
      });
      rawUpdateBytes += Buffer.byteLength(payload);
      viewRev += 1n;
      viewRowStream.push({
        sessionId: "pane-catalog",
        base: null,
        snapshot: makeEnvelope(viewInstanceId, viewRev, payload),
        lists: [],
      });
    }
    await new Promise((r) => setTimeout(r, 40));

    const coalescedBatches = emittedBatches.length;
    const coalescedBytes = emittedBatches.reduce(
      (sum, batch) => sum + Buffer.byteLength(JSON.stringify(batch)),
      0,
    );
    const coalescingRatio = coalescedBatches > 0 ? RAPID_UPDATES / coalescedBatches : 0;
    const byteReductionPct =
      rawUpdateBytes > 0 ? ((rawUpdateBytes - coalescedBytes) / rawUpdateBytes) * 100 : 0;

    const drainReport = await host.close();
    await mediaProtocol.close();

    return {
      virtualWindow: {
        totalRows: TOTAL_ROWS,
        viewportRows: VIEWPORT_ROWS,
        dispatches: dispatchLatenciesMs.length,
        p50LatencyMs: round(percentile(dispatchLatenciesMs, 50)),
        p95LatencyMs: round(percentile(dispatchLatenciesMs, 95)),
        avgIpcFrameBytes: Math.round(
          ipcFrameBytes.reduce((a, b) => a + b, 0) / ipcFrameBytes.length,
        ),
        fullCatalogBytes,
      },
      coalescing: {
        rapidUpdates: RAPID_UPDATES,
        coalescedBatches,
        coalescingRatio: round(coalescingRatio, 1),
        rawBytes: rawUpdateBytes,
        coalescedBytes,
        byteReductionPct: round(byteReductionPct, 2),
      },
      hostCleanDrain: drainReport.clean,
      hostLeakedHandles: liveHandles.size,
    };
  } finally {
    await fs.rm(tempRoot, { recursive: true, force: true });
  }
}

async function runMediaStreamingBenchmark() {
  const MEDIA_SIZE = 64 * 1024 * 1024; // 64 MiB
  const patternBlock = new Uint8Array(1024 * 1024);
  for (let i = 0; i < patternBlock.byteLength; i += 1) {
    patternBlock[i] = (i * 29 + 7) & 0xff;
  }

  const liveHandles = new Set();
  const track = (obj) => {
    liveHandles.add(obj);
    return obj;
  };
  const releaseReference = (obj) => {
    if (obj) liveHandles.delete(obj);
  };

  const mediaHandle = track({
    info() {
      return {
        itemId: "bench-64m",
        displayName: "bench-64m.mp4",
        file: {
          hash: "sha256-bench-64m",
          size: BigInt(MEDIA_SIZE),
          mediaType: "video/mp4",
        },
      };
    },
    media() {
      return track({
        snapshot: () => ({ generation: 1n, source: { size: BigInt(MEDIA_SIZE) } }),
        readAt(generation, offsetBig, length) {
          const offset = Number(offsetBig);
          const actualLen = Math.min(length, MEDIA_SIZE - offset);
          const task = track({
            cancel() {},
            async wait() {
              const out = new Uint8Array(actualLen);
              const startInPattern = offset % patternBlock.byteLength;
              const firstCopy = Math.min(actualLen, patternBlock.byteLength - startInPattern);
              out.set(patternBlock.subarray(startInPattern, startInPattern + firstCopy), 0);
              if (firstCopy < actualLen) {
                out.set(patternBlock.subarray(0, actualLen - firstCopy), firstCopy);
              }
              return track({
                generation: () => generation,
                length: () => out.byteLength,
                copyBytes: () => out,
              });
            },
          });
          return task;
        },
      });
    },
  });

  const controller = createMediaProtocolController({
    releaseReference,
    maxChunkBytes: DEFAULT_MAX_CHUNK_BYTES,
  });

  const reg = controller.registerMedia({
    paneId: "pane-bench",
    mediaHandle,
  });

  const rssBefore = process.memoryUsage().rss;

  const streamStart = performance.now();
  const fullRes = await controller.handleRequest(new Request(reg.url));
  if (fullRes.status !== 200) {
    throw new Error(`Expected 200 OK for 64 MiB stream, got ${fullRes.status}`);
  }
  const reader = fullRes.body.getReader();
  let firstByteLatencyMs = null;
  let totalStreamed = 0;
  let maxChunkObserved = 0;
  while (true) {
    const { done, value } = await reader.read();
    if (done) break;
    if (firstByteLatencyMs === null) {
      firstByteLatencyMs = performance.now() - streamStart;
    }
    if (value.byteLength > maxChunkObserved) {
      maxChunkObserved = value.byteLength;
    }
    totalStreamed += value.byteLength;
  }
  const streamElapsedMs = performance.now() - streamStart;
  const throughputMiBPerSec =
    (totalStreamed / (1024 * 1024)) / Math.max(0.0001, streamElapsedMs / 1000);

  const seekLatenciesMs = [];
  const SEEK_WINDOW = 64 * 1024;
  let rng = 0x5eed1234;
  for (let i = 0; i < 50; i += 1) {
    rng = (rng * 1664525 + 1013904223) >>> 0;
    const start = rng % (MEDIA_SIZE - SEEK_WINDOW);
    const end = start + SEEK_WINDOW - 1;
    const t0 = performance.now();
    const res = await controller.handleRequest(
      new Request(reg.url, { headers: { Range: `bytes=${start}-${end}` } }),
    );
    if (res.status !== 206) {
      throw new Error(`Expected 206 for Range seek, got ${res.status}`);
    }
    const buf = await res.arrayBuffer();
    if (buf.byteLength !== SEEK_WINDOW) {
      throw new Error(`Expected ${SEEK_WINDOW} seek bytes, got ${buf.byteLength}`);
    }
    seekLatenciesMs.push(performance.now() - t0);
  }

  const rssAfter = process.memoryUsage().rss;
  const rssDeltaMiB = (rssAfter - rssBefore) / (1024 * 1024);

  const metrics = controller.getMetrics();
  await controller.close();

  return {
    mediaSizeMiB: 64,
    totalStreamedBytes: totalStreamed,
    firstByteLatencyMs: round(firstByteLatencyMs ?? 0),
    sustainedThroughputMiBPerSec: round(throughputMiBPerSec, 1),
    randomSeekCount: seekLatenciesMs.length,
    seekP50Ms: round(percentile(seekLatenciesMs, 50)),
    seekP95Ms: round(percentile(seekLatenciesMs, 95)),
    maxChunkBytesObserved: Math.max(maxChunkObserved, metrics.maxChunkBytesObserved),
    rssDeltaMiB: round(rssDeltaMiB, 2),
    leakedHandles: liveHandles.size,
  };
}

async function main() {
  const hostBench = await runVirtualWindowAndCoalescingBenchmarks();
  const mediaBench = await runMediaStreamingBenchmark();

  const budgets = {
    maxChunkWithin256KiB: mediaBench.maxChunkBytesObserved <= DEFAULT_MAX_CHUNK_BYTES,
    coalescingRatioAtLeast10x: hostBench.coalescing.coalescingRatio >= 10,
    firstByteUnder50ms: mediaBench.firstByteLatencyMs < 50,
    zeroLeakedHandles: hostBench.hostLeakedHandles === 0 && mediaBench.leakedHandles === 0,
    cleanHostDrain: hostBench.hostCleanDrain === true,
  };

  const report = {
    virtualWindow: hostBench.virtualWindow,
    coalescing: hostBench.coalescing,
    mediaStreaming: mediaBench,
    budgets,
  };

  console.log("=== Trove Electron Host Performance Benchmark ===");
  console.table([
    {
      Benchmark: "10k-row Virtual Window Dispatch",
      Metric: `p50=${report.virtualWindow.p50LatencyMs}ms, p95=${report.virtualWindow.p95LatencyMs}ms`,
      Detail: `avgFrame=${report.virtualWindow.avgIpcFrameBytes}B (full=${report.virtualWindow.fullCatalogBytes}B)`,
    },
    {
      Benchmark: "1,000 Rapid State Updates Coalescing",
      Metric: `${report.coalescing.coalescingRatio}x (${report.coalescing.coalescedBatches} batches)`,
      Detail: `byteReduction=${report.coalescing.byteReductionPct}% (${report.coalescing.coalescedBytes}B / ${report.coalescing.rawBytes}B)`,
    },
    {
      Benchmark: "64 MiB trove-media:// Streaming",
      Metric: `${report.mediaStreaming.sustainedThroughputMiBPerSec} MiB/s`,
      Detail: `firstByte=${report.mediaStreaming.firstByteLatencyMs}ms, maxChunk=${report.mediaStreaming.maxChunkBytesObserved}B, rssDelta=${report.mediaStreaming.rssDeltaMiB}MiB`,
    },
    {
      Benchmark: "50 Random 64 KiB Range Seeks",
      Metric: `p50=${report.mediaStreaming.seekP50Ms}ms, p95=${report.mediaStreaming.seekP95Ms}ms`,
      Detail: `leakedHandles=${report.mediaStreaming.leakedHandles}`,
    },
  ]);

  console.log(JSON.stringify(report, null, 2));

  const failedBudgets = Object.entries(budgets)
    .filter(([, passed]) => !passed)
    .map(([name]) => name);
  if (failedBudgets.length > 0) {
    console.error(`Performance budget assertions FAILED: ${failedBudgets.join(", ")}`);
    process.exit(1);
  }
}

await main();
