/**
 * Real headless Electron 44.1.1 end-to-end smoke test.
 *
 * Supports two explicitly reported modes (never conflating fixture smoke with real FFI E2E):
 * - Default (`mode: "fixture-shell-smoke"`): runs unmodified `apps/electron/electron/main.cjs`
 *   against Vite-built `apps/electron/dist/index.html` (`trove-app://app/index.html`) with a
 *   generated-layout fixture package serving a REAL decodable 16-second PCM WAV payload
 *   (256,044 bytes) over `trove-media://`.
 *   Verifies INSIDE real Electron 44 Chromium:
 *     1. Real sandbox (`window.troveDesktop` present, `window.require` & `window.process` undefined).
 *     2. `<WorkspaceShell />` mounts cleanly on `trove-app://app/index.html` with 0 errors.
 *     3. Persisted workspace media pane automatically triggers Main-Process `RestoreTarget(5000ms)`,
 *        Chromium genuinely decodes the real WAV over `trove-media://` (`readyState >= 1`,
 *        `duration ≈ 16s`), seeks to `5.0s`, fires real `loadedmetadata` + `seeked`, and settles
 *        `restore_position_settled` back to the host!
 *     4. `fetch(streamUrl, { headers: { Range: "bytes=0-65535" } })` returns `206 Partial Content`,
 *        exact `Content-Range`, `Cache-Control: no-store`, and byte-exact WAV data (`RIFF...WAVE`),
 *        while a tampered token returns `403`.
 *     5. Window close triggers `prepare-close` -> renderer detach + ACK -> host drain -> exit 0
 *        in well under 3s with 0 leaked handles.
 * - `--real-ffi` / `TROVE_SMOKE_REAL_FFI=1` (`mode: "real-ffi-e2e"`): loads the real compiled
 *   `target/bindings/trove-electron` N-API addon (fails loudly if not built; never falls back),
 *   initializes a real local Rust `TroveLibrary`, exercises real `TroveUiApp` + `<WorkspaceShell />`
 *   IPC, and verifies clean shutdown.
 */

import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import fs from "node:fs";
import fsp from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";

const THIS_DIR = path.dirname(fileURLToPath(import.meta.url));
const ELECTRON_APP_DIR = path.resolve(THIS_DIR, "..");
const REPO_ROOT = path.resolve(ELECTRON_APP_DIR, "../..");
const DIST_INDEX_HTML = path.join(ELECTRON_APP_DIR, "dist", "index.html");
const DEFAULT_ELECTRON_BIN =
  "/Users/frain/Developer/weft-workspace/weft-demo/node_modules/.bin/electron";
const ELECTRON_BIN = process.env.ELECTRON_BIN || DEFAULT_ELECTRON_BIN;
const REAL_FFI_MODE =
  process.argv.includes("--real-ffi") || process.env.TROVE_SMOKE_REAL_FFI === "1";

const SAMPLE_RATE = 8000;
const DURATION_SECONDS = 16;
const PCM_SAMPLES = SAMPLE_RATE * DURATION_SECONDS;
const WAV_DATA_BYTES = PCM_SAMPLES * 2; // 16-bit mono PCM = 256,000 bytes
const WAV_TOTAL_BYTES = 44 + WAV_DATA_BYTES; // 256,044 bytes
const RANGE_END = 65_535;
const PERSISTED_RESTORE_MS = 5_000;

function buildRealWavBytes() {
  const buf = new ArrayBuffer(WAV_TOTAL_BYTES);
  const view = new DataView(buf);
  const writeAscii = (offset, str) => {
    for (let i = 0; i < str.length; i += 1) {
      view.setUint8(offset + i, str.charCodeAt(i));
    }
  };
  writeAscii(0, "RIFF");
  view.setUint32(4, WAV_TOTAL_BYTES - 8, true);
  writeAscii(8, "WAVE");
  writeAscii(12, "fmt ");
  view.setUint32(16, 16, true); // PCM fmt chunk size
  view.setUint16(20, 1, true); // PCM format
  view.setUint16(22, 1, true); // mono
  view.setUint32(24, SAMPLE_RATE, true);
  view.setUint32(28, SAMPLE_RATE * 2, true); // byte rate
  view.setUint16(32, 2, true); // block align
  view.setUint16(34, 16, true); // bits per sample
  writeAscii(36, "data");
  view.setUint32(40, WAV_DATA_BYTES, true);
  for (let i = 0; i < PCM_SAMPLES; i += 1) {
    const sample = Math.round(Math.sin((2 * Math.PI * 440 * i) / SAMPLE_RATE) * 12000);
    view.setInt16(44 + i * 2, sample, true);
  }
  return new Uint8Array(buf);
}

function createBindingsFixtureSource(reportPath) {
  return `
import fs from "node:fs";

const REPORT_PATH = ${JSON.stringify(reportPath)};
const SAMPLE_RATE = ${SAMPLE_RATE};
const DURATION_SECONDS = ${DURATION_SECONDS};
const PCM_SAMPLES = SAMPLE_RATE * DURATION_SECONDS;
const WAV_DATA_BYTES = PCM_SAMPLES * 2;
const MEDIA_SIZE = 44 + WAV_DATA_BYTES;
const PERSISTED_RESTORE_MS = ${PERSISTED_RESTORE_MS};

function buildWavBytes() {
  const buf = new ArrayBuffer(MEDIA_SIZE);
  const view = new DataView(buf);
  const writeAscii = (offset, str) => {
    for (let i = 0; i < str.length; i += 1) {
      view.setUint8(offset + i, str.charCodeAt(i));
    }
  };
  writeAscii(0, "RIFF");
  view.setUint32(4, MEDIA_SIZE - 8, true);
  writeAscii(8, "WAVE");
  writeAscii(12, "fmt ");
  view.setUint32(16, 16, true);
  view.setUint16(20, 1, true);
  view.setUint16(22, 1, true);
  view.setUint32(24, SAMPLE_RATE, true);
  view.setUint32(28, SAMPLE_RATE * 2, true);
  view.setUint16(32, 2, true);
  view.setUint16(34, 16, true);
  writeAscii(36, "data");
  view.setUint32(40, WAV_DATA_BYTES, true);
  for (let i = 0; i < PCM_SAMPLES; i += 1) {
    const sample = Math.round(Math.sin((2 * Math.PI * 440 * i) / SAMPLE_RATE) * 12000);
    view.setInt16(44 + i * 2, sample, true);
  }
  return new Uint8Array(buf);
}

const MEDIA_BYTES = buildWavBytes();

const acquired = new Set();
const released = new Set();
let bindingsClosed = false;
let libraryClosed = false;

function acquire(obj, kind) {
  obj.__kind = kind;
  acquired.add(obj);
  return obj;
}

export function releaseReference(obj) {
  if (!obj) return;
  released.add(obj);
}

export async function close() {
  bindingsClosed = true;
  const leaked = [];
  for (const h of acquired) {
    if (!released.has(h)) leaked.push(h.__kind || "unknown");
  }
  fs.writeFileSync(
    REPORT_PATH,
    JSON.stringify({
      bindingsClosed,
      libraryClosed,
      acquiredCount: acquired.size,
      releasedCount: released.size,
      leakedHandles: leaked.length,
      leakedKinds: leaked,
    }),
    "utf8",
  );
}

function makeStream() {
  let closed = false;
  const queue = [];
  let waiter = null;
  return {
    push(val) {
      if (closed) return;
      if (waiter) {
        const w = waiter;
        waiter = null;
        w.resolve({ value: val, done: false });
      } else {
        queue.push(val);
      }
    },
    close() {
      if (closed) return;
      closed = true;
      if (waiter) {
        const w = waiter;
        waiter = null;
        w.resolve({ value: undefined, done: true });
      }
    },
    cancel() {
      this.close();
    },
    [Symbol.asyncIterator]() {
      return {
        next() {
          if (queue.length > 0) {
            return Promise.resolve({ value: queue.shift(), done: false });
          }
          if (closed) {
            return Promise.resolve({ value: undefined, done: true });
          }
          return new Promise((resolve) => {
            waiter = { resolve };
          });
        },
        return() {
          closed = true;
          return Promise.resolve({ value: undefined, done: true });
        },
      };
    },
  };
}

export class TroveMediaBuffer {
  constructor(bytes) {
    this._bytes = bytes;
  }
  copyBytes() {
    return new Uint8Array(this._bytes);
  }
}

function makeMediaHandle() {
  return acquire(
    {
      info() {
        return {
          itemId: "item-smoke-wav",
          entryId: "entry-smoke-wav",
          displayName: "smoke-tone.wav",
          file: {
            hash: "sha256-smoke-wav",
            size: BigInt(MEDIA_SIZE),
            mediaType: "audio/wav",
          },
        };
      },
      media() {
        return acquire(
          {
            snapshot() {
              return {
                generation: 1n,
                source: { size: BigInt(MEDIA_SIZE) },
              };
            },
            reserveResource(gen, _kind, bytesBig) {
              return acquire(
                {
                  generation: () => gen,
                  reservedBytes: () => bytesBig,
                  finish() {},
                },
                "TroveMediaLease",
              );
            },
            readAt(_gen, offsetBig, length) {
              const offset = Number(offsetBig);
              const end = Math.min(MEDIA_SIZE, offset + Number(length));
              const slice = MEDIA_BYTES.subarray(offset, end);
              return acquire(
                {
                  cancel() {},
                  wait() {
                    return Promise.resolve(acquire(new TroveMediaBuffer(slice), "TroveMediaBuffer"));
                  },
                },
                "TroveMediaReadTask",
              );
            },
          },
          "TroveMediaSession",
        );
      },
      async close() {
        return { clean: true, errors: [] };
      },
    },
    "TroveLibraryMedia",
  );
}

function makeEnvelope(instanceId, rev, payload, generation = 1n) {
  return {
    instanceId,
    decisionJson: null,
    sequence: rev,
    revision: rev,
    viewRevision: rev,
    pendingRevision: 0n,
    eventCursor: rev,
    generation,
    json: JSON.stringify(payload),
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

// Persisted workspace containing a media pane bound to our real decodable WAV at 5000ms (P1-5 + P1-9)!
const initialWorkspace = {
  workspace_id: "ws-smoke",
  active_tab_id: "tab-split",
  active_fixed_entry: null,
  focused_pane_id: "pane-view-1",
  active_audio_pane_id: "pane-media-1",
  icon_only_tabs: [],
  normal_tabs: ["tab-split"],
  unpinned_tabs: [],
  fixed_bottom: [
    { kind: "routes", title: "Routes" },
    { kind: "jobs", title: "Activity", jobs_badge: { active_count: 0, has_error: false } },
  ],
  tabs: {
    "tab-split": {
      tab_id: "tab-split",
      title: "Smoke Split Workspace",
      pin_state: "normal",
      kind: { kind: "split", source_tab_id: "tab-split", source_view_id: "recent_imports" },
      root: {
        node: "split",
        id: "split-root",
        axis: "horizontal",
        ratio: 0.5,
        first: {
          node: "leaf",
          pane_id: "pane-view-1",
          kind: {
            kind: "view",
            session_id: "vs-1",
            context: { view_id: "recent_imports", layout: "list" },
          },
        },
        second: {
          node: "leaf",
          pane_id: "pane-media-1",
          kind: {
            kind: "media",
            binding: {
              title: "Smoke Tone.wav",
              row_id: "row-smoke-1",
              work_id: "work-smoke-1",
              file_id: "file-smoke-wav",
              expected_hash: "sha256-smoke-wav",
              expected_size: MEDIA_SIZE,
              media_kind: "audio",
            },
            position_ms: PERSISTED_RESTORE_MS,
            is_playing: false,
            was_playing_before_leave: false,
            player_pinned: false,
            volume: 1,
            user_muted: false,
          },
        },
      },
      maximized_pane_id: null,
      stacked_selections: {},
    },
  },
  closed: false,
};

const initialView = {
  session_id: "vs-1",
  view_id: "recent_imports",
  title: "Recent Imports",
  source_kind: "works",
  generation: "1",
  revision: "1",
  phase: { phase: "ready" },
  capabilities: {
    can_search: true,
    can_rate: true,
    can_edit_view: true,
    can_rerandomize: false,
    supported_layouts: ["list", "gallery", "column"],
  },
  layout: "list",
  sections: [],
  rows: [
    {
      row_id: "row-smoke-1",
      work_id: "work-smoke-1",
      title: "Smoke Tone.wav",
      fields: [{ key: "work.rating100", format: "rating", value: { kind: "rating100", value: 80 } }],
      binding: {
        file_id: "file-smoke-wav",
        expected_hash: "sha256-smoke-wav",
        expected_size: MEDIA_SIZE,
        is_directory: false,
      },
      media_ref: {
        file_id: "file-smoke-wav",
        expected_hash: "sha256-smoke-wav",
        expected_size: MEDIA_SIZE,
        media_type: "audio/wav",
        media_kind: "audio",
      },
      available_actions: [{ key: "work.rate", scope: "row", enabled: true }],
      current_rating100: 80,
      work_version: [{ peer_id: "1", counter: 1 }],
    },
  ],
  selection: "row-smoke-1",
  has_previous: false,
  has_next: false,
  resident_page_count: 1,
  total_rows: 1,
  pending_actions: [],
  search: { is_active: false, input_expanded: false, query_text: "", readiness: "ready" },
  list_columns: {
    is_compact: false,
    show_sticky_header: true,
    available_width: 500,
    min_wide_width: 400,
    visible_columns: [
      { field_key: "work.title", label: "Title", width: 240, min_width: 140, sortable: true, compact_priority: 0 },
    ],
    overflow_to_inspector: [],
  },
};

export const trove_ffi = {
  TroveMediaBuffer,
  TroveLibrary: {
    async connectDaemon(_ps, _ms, wsId, _tok, _cache, loc) {
      const scope = "scope:v1:smoke-daemon-" + String(loc?.pairingId ?? "local") + "-" + String(wsId);
      return acquire(
        {
          workspaceId: wsId,
          canonicalClientStateScope: () => scope,
          defaultClientStateDbPath: (baseDir) => baseDir + "/ui-state-smoke-daemon.sqlite",
          defaultWorkspaceDbPath: (baseDir) => baseDir + "/ui-workspace-smoke-daemon.sqlite",
          async close() {
            libraryClosed = true;
            return { firstError: null, cleanupErrors: [], mediaDrained: true, cacheClosed: true, hostClosed: true };
          },
        },
        "TroveLibrary(daemon)",
      );
    },
    async openExisting(_root, wsId, loc) {
      const scope = "scope:v1:smoke-open-" + String(loc?.pairingId ?? "local") + "-" + String(wsId);
      return acquire(
        {
          workspaceId: wsId,
          canonicalClientStateScope: () => scope,
          defaultClientStateDbPath: (baseDir) => baseDir + "/ui-state-smoke-open.sqlite",
          defaultWorkspaceDbPath: (baseDir) => baseDir + "/ui-workspace-smoke-open.sqlite",
          async close() {
            libraryClosed = true;
            return { firstError: null, cleanupErrors: [], mediaDrained: true, cacheClosed: true, hostClosed: true };
          },
        },
        "TroveLibrary(openExisting)",
      );
    },
    async initializeLocal(_root, wsId) {
      const scope = "scope:v1:smoke-init-" + String(wsId);
      return acquire(
        {
          workspaceId: wsId,
          canonicalClientStateScope: () => scope,
          defaultClientStateDbPath: (baseDir) => baseDir + "/ui-state-smoke-init.sqlite",
          defaultWorkspaceDbPath: (baseDir) => baseDir + "/ui-workspace-smoke-init.sqlite",
          async close() {
            libraryClosed = true;
            return { firstError: null, cleanupErrors: [], mediaDrained: true, cacheClosed: true, hostClosed: true };
          },
        },
        "TroveLibrary(initializeLocal)",
      );
    },
  },
  TroveUiApp: {
    fromLibrary(_lib, nodeId, _clientStateDbPath) {
      return acquire(
        {
          targetStatusJson() {
            return JSON.stringify({
              library_node_id: nodeId,
              workspace_id: "ws-smoke",
              library_is_remote: false,
              remote_sync_configured: false,
              capabilities: {
                local_library: true,
                local_management: false,
                remote_media: false,
                remote_management: false,
                search_ready: true,
              },
              read_only_ceiling: false,
              can_write_views: true,
            });
          },
          async loadListColumnPreferencesJson() {
            return null;
          },
          async saveListColumnPreferencesJson() {},
          async openCoordinator() {
            const openStreams = [];
            const makeTrackedStream = () => {
              const s = makeStream();
              openStreams.push(s);
              return s;
            };
            const makeObserved = (instanceId, initialPayload) => {
              const updates = makeTrackedStream();
              const facts = makeTrackedStream();
              const obs = acquire(
                {
                  initialEnvelope: () => makeEnvelope(instanceId, 1n, initialPayload),
                  updates: () => updates,
                  facts: () => facts,
                },
                "TroveUiObservedStream(" + instanceId + ")",
              );
              return { obs, updates, facts };
            };

            const wsInst = "smoke-ws-inst-1";
            const connInst = "smoke-conn-inst-1";
            const acInst = "smoke-ac-inst-1";
            const thumbInst = "smoke-thumb-inst-1";
            const viewInst = "smoke-view-inst-1";
            const mediaInst = "smoke-media-inst-1";
            const inspInst = "smoke-insp-inst-1";

            let wsRev = 1n;
            let wsCurrent = structuredClone(initialWorkspace);
            let viewRev = 1n;
            let viewCurrent = structuredClone(initialView);
            let mediaRev = 1n;
            let mediaOpen = false;
            let mediaCurrent = {
              pane_id: "pane-media-1",
              media_generation: "0",
              active_media_generation: null,
              current_target: null,
              group_index: null,
              member_index: null,
              playback_state: { state: "paused" },
              playback_intent: "paused",
              position_ms: 0,
              restore_pending_position_ms: null,
              restore_settled_count: 0,
              duration_ms: null,
              volume: 1,
              user_muted: false,
              effective_muted: false,
              last_rendered_frame_generation: null,
              close_phase: { phase: "idle" },
            };
            let inspRev = 1n;
            let inspCurrent = {
              generation: "1",
              phase: { phase: "empty" },
              target: null,
              detail: null,
              can_preview: true,
              can_rate: true,
              highlighted_member_ids: [],
            };

            let wsUpdates = null;
            let viewRowUpdates = null;
            let mediaUpdates = null;
            let inspUpdates = null;

            return acquire(
              {
                observeWorkspace() {
                  const o = makeObserved(wsInst, wsCurrent);
                  wsUpdates = o.updates;
                  return o.obs;
                },
                observeConnection() {
                  return makeObserved(connInst, {
                    node_id: nodeId,
                    workspace_id: "ws-smoke",
                    route_generation: "1",
                    phase: "connected",
                    capabilities: {
                      local_library: true,
                      local_management: false,
                      remote_media: false,
                      remote_management: false,
                      search_ready: true,
                    },
                    capability_ceiling: {
                      local_library: true,
                      local_management: false,
                      remote_media: false,
                      remote_management: false,
                      search_ready: true,
                    },
                    sync_commits: {},
                    reconciling_commands: [],
                    closed: false,
                  }).obs;
                },
                observeActionCenter() {
                  return makeObserved(acInst, {
                    commands: {},
                    active_by_entity: {},
                    unresolved_count: 0,
                    latest_undo: null,
                    last_persist_error: null,
                    read_only_ceiling: false,
                    closed: false,
                  }).obs;
                },
                observeThumbnails() {
                  return makeObserved(thumbInst, { cache_bytes: 0, closed: false }).obs;
                },
                observeViewRows() {
                  viewRowUpdates = makeTrackedStream();
                  return acquire(
                    {
                      initialFrame: () => ({
                        sessionId: "vs-1",
                        base: null,
                        snapshot: makeEnvelope(viewInst, viewRev, viewCurrent),
                        lists: [],
                      }),
                      updates: () => viewRowUpdates,
                    },
                    "TroveUiObservedRowStream(pane-view-1)",
                  );
                },
                observeMediaStage() {
                  const o = makeObserved(mediaInst, mediaCurrent);
                  mediaUpdates = o.updates;
                  return o.obs;
                },
                observeInspector() {
                  const o = makeObserved(inspInst, inspCurrent);
                  inspUpdates = o.updates;
                  return o.obs;
                },
                workspacePendingUpdatesJson: () => makeTrackedStream(),
                thumbnailsPendingUpdatesJson: () => makeTrackedStream(),
                mediaStagePendingUpdatesJson: () => makeTrackedStream(),
                workspacePendingWorkJson: () => "[]",
                thumbnailsPendingWorkJson: () => "[]",
                mediaStagePendingWorkJson: () => "[]",
                workspaceSnapshotJson: () => JSON.stringify(wsCurrent),
                snapshotJson: () =>
                  JSON.stringify({
                    active_view_pane_ids: ["pane-view-1"],
                    active_media_pane_ids: ["pane-media-1"],
                    active_inspector_pane_ids: ["pane-view-1"],
                  }),
                async reconcilePanesJson() {
                  return JSON.stringify({
                    spawned_view_panes: ["pane-view-1"],
                    spawned_media_panes: ["pane-media-1"],
                    spawned_inspector_panes: ["pane-view-1"],
                    retired_view_panes: [],
                    retired_media_panes: [],
                    retired_inspector_panes: [],
                    retirement_errors: [],
                  });
                },
                viewPaneInstanceId: () => viewInst,
                viewSnapshotJson: () => JSON.stringify(viewCurrent),
                viewSnapshotEnvelope: () => makeEnvelope(viewInst, viewRev, viewCurrent),
                mediaStageInstanceId: () => mediaInst,
                inspectorPaneInstanceId: () => inspInst,
                activeMediaForInstance(_paneId, expectedInstanceId, expectedMediaGeneration) {
                  if (expectedInstanceId !== mediaInst) return null;
                  if (typeof expectedMediaGeneration !== "bigint") {
                    throw new TypeError("expectedMediaGeneration must be bigint");
                  }
                  if (
                    !mediaOpen ||
                    mediaCurrent.active_media_generation == null ||
                    BigInt(mediaCurrent.active_media_generation) !== expectedMediaGeneration ||
                    BigInt(mediaCurrent.media_generation) !== expectedMediaGeneration
                  ) {
                    return null;
                  }
                  return makeMediaHandle();
                },
                computeLayoutJson(width, height) {
                  const half = Math.max(1, width / 2);
                  return JSON.stringify({
                    content_bounds: { x: 0, y: 0, width, height },
                    panes: {
                      "pane-view-1": {
                        pane_id: "pane-view-1",
                        frame: { x: 0, y: 0, width: half, height },
                        content_frame: { x: 0, y: 36, width: half, height: Math.max(0, height - 36) },
                        degradation: {
                          collapsed_search_and_secondary_tools: false,
                          collapsed_secondary_list_columns: false,
                          collapsed_distant_ancestor_columns: false,
                          stacked_hidden: false,
                        },
                      },
                      "pane-media-1": {
                        pane_id: "pane-media-1",
                        frame: { x: half, y: 0, width: half, height },
                        content_frame: { x: half, y: 0, width: half, height },
                        degradation: {
                          collapsed_search_and_secondary_tools: false,
                          collapsed_secondary_list_columns: false,
                          collapsed_distant_ancestor_columns: false,
                          stacked_hidden: false,
                        },
                      },
                    },
                    dividers: [],
                    degradation: {
                      any_search_collapsed: false,
                      any_list_columns_collapsed: false,
                      any_ancestor_columns_collapsed: false,
                      stacked_subtrees: [],
                    },
                  });
                },
                async dispatchWorkspaceJson() {
                  wsRev += 1n;
                  wsUpdates?.push(makeEnvelope(wsInst, wsRev, wsCurrent));
                  return makeDecisionJson(wsInst, wsRev);
                },
                async dispatchConnectionJson() {
                  return makeDecisionJson(connInst, 2n);
                },
                async dispatchActionJson() {
                  return makeDecisionJson(acInst, 2n);
                },
                async dispatchThumbnailsJson() {
                  return makeDecisionJson(thumbInst, 2n);
                },
                async dispatchViewJson() {
                  viewRev += 1n;
                  viewRowUpdates?.push({
                    sessionId: "vs-1",
                    base: null,
                    snapshot: makeEnvelope(viewInst, viewRev, viewCurrent),
                    lists: [],
                  });
                  return makeDecisionJson(viewInst, viewRev);
                },
                async viewSetViewportAnchor() {
                  viewRev += 1n;
                  return makeDecisionJson(viewInst, viewRev);
                },
                async reportPaneThumbnailRange() {},
                resolveWorkRatingContextJson() {
                  return null;
                },
                async dispatchInspectorJson() {
                  inspRev += 1n;
                  inspUpdates?.push(makeEnvelope(inspInst, inspRev, inspCurrent));
                  return makeDecisionJson(inspInst, inspRev);
                },
                async dispatchMediaStageJson(_paneId, intentJson) {
                  const intent = JSON.parse(intentJson);
                  mediaRev += 1n;
                  if (intent.kind === "restore_target") {
                    mediaOpen = true;
                    const nextGen = (BigInt(mediaCurrent.media_generation || "0") + 1n).toString(10);
                    mediaCurrent = {
                      ...mediaCurrent,
                      media_generation: nextGen,
                      active_media_generation: nextGen,
                      current_target: intent.target,
                      position_ms: intent.position_ms ?? 0,
                      restore_pending_position_ms:
                        intent.position_ms > 0 ? intent.position_ms : null,
                      position_is_explicit: false,
                    };
                  } else if (intent.kind === "restore_position_settled") {
                    if (
                      String(intent.media_generation) === String(mediaCurrent.media_generation) &&
                      mediaCurrent.restore_pending_position_ms !== null
                    ) {
                      mediaCurrent = {
                        ...mediaCurrent,
                        restore_pending_position_ms: null,
                        position_ms: intent.position_ms,
                        restore_settled_count: (mediaCurrent.restore_settled_count || 0) + 1,
                      };
                    }
                  } else if (intent.kind === "observe_position") {
                    if (mediaCurrent.restore_pending_position_ms === null) {
                      mediaCurrent = {
                        ...mediaCurrent,
                        position_ms: intent.position_ms,
                        duration_ms: intent.duration_ms ?? mediaCurrent.duration_ms,
                      };
                    }
                  }
                  mediaUpdates?.push(
                    makeEnvelope(
                      mediaInst,
                      mediaRev,
                      mediaCurrent,
                      BigInt(mediaCurrent.media_generation || "0"),
                    ),
                  );
                  return makeDecisionJson(mediaInst, mediaRev);
                },
                async close() {
                  for (const s of openStreams) s.close();
                  return { clean: true, errors: [] };
                },
              },
              "TroveUiCoordinatorHandle",
            );
          },
          async close() {
            return { clean: true, errors: [] };
          },
        },
        "TroveUiApp",
      );
    },
  },
};
`;
}

class CdpClient {
  constructor(wsUrl) {
    this.ws = new WebSocket(wsUrl);
    this.nextId = 1;
    this.pending = new Map();
    this.events = [];
    this.opened = new Promise((resolve, reject) => {
      this.ws.addEventListener("open", () => resolve(), { once: true });
      this.ws.addEventListener(
        "error",
        (ev) => reject(new Error(`CDP WebSocket error: ${String(ev)}`)),
        { once: true },
      );
    });
    this.ws.addEventListener("message", (event) => {
      const msg = JSON.parse(String(event.data));
      if (msg.id !== undefined) {
        const entry = this.pending.get(msg.id);
        if (entry) {
          this.pending.delete(msg.id);
          if (msg.error) {
            entry.reject(new Error(`CDP ${entry.method}: ${msg.error.message}`));
          } else {
            entry.resolve(msg.result);
          }
        }
      } else if (msg.method) {
        this.events.push(msg);
      }
    });
  }

  async send(method, params = {}) {
    await this.opened;
    const id = this.nextId++;
    return new Promise((resolve, reject) => {
      this.pending.set(id, { method, resolve, reject });
      this.ws.send(JSON.stringify({ id, method, params }));
    });
  }

  async evaluate(expression) {
    const res = await this.send("Runtime.evaluate", {
      expression,
      awaitPromise: true,
      returnByValue: true,
    });
    if (res.exceptionDetails) {
      const desc =
        res.exceptionDetails.exception?.description ||
        res.exceptionDetails.text ||
        "Runtime.evaluate exception";
      throw new Error(`Renderer evaluation threw: ${desc}`);
    }
    return res.result?.value;
  }

  close() {
    try {
      this.ws.close();
    } catch {
      // Ignore close errors.
    }
  }
}

async function waitForPageTarget(port, timeoutMs = 10_000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    try {
      const resp = await fetch(`http://127.0.0.1:${port}/json/list`);
      if (resp.ok) {
        const targets = await resp.json();
        const page = targets.find(
          (t) =>
            t.type === "page" &&
            typeof t.url === "string" &&
            t.url.startsWith("trove-app://app/") &&
            t.webSocketDebuggerUrl,
        );
        if (page) return page;
      }
    } catch {
      // DevTools server not ready yet.
    }
    await new Promise((r) => setTimeout(r, 80));
  }
  throw new Error(`Timed out waiting for trove-app://app/ page target on DevTools port ${port}`);
}

async function main() {
  const modeLabel = REAL_FFI_MODE ? "real-ffi-e2e" : "fixture-shell-smoke";

  assert.ok(
    fs.existsSync(ELECTRON_BIN),
    `Electron binary not found at ${ELECTRON_BIN}. Set ELECTRON_BIN to a valid Electron executable.`,
  );
  assert.ok(
    fs.existsSync(DIST_INDEX_HTML),
    `Built renderer not found at ${DIST_INDEX_HTML}. Run "bun run --cwd apps/electron build:renderer" first.`,
  );

  const realBindingsEntry = path.join(
    REPO_ROOT,
    "target/bindings/trove-electron/src/ffi/node/platform.js",
  );
  if (REAL_FFI_MODE && !fs.existsSync(realBindingsEntry)) {
    throw new Error(
      `--real-ffi requested, but compiled bindings were not found at "${realBindingsEntry}". Run "python3 tools/electron-bindings.py build" first.`,
    );
  }

  const tempRoot = await fsp.mkdtemp(path.join(os.tmpdir(), "trove-electron-smoke-"));
  const dataDir = path.join(tempRoot, "user-data");
  const reportPath = path.join(tempRoot, "shutdown-report.json");
  await fsp.mkdir(dataDir, { recursive: true });

  const env = {
    ...process.env,
    TROVE_ELECTRON_DATA_DIR: dataDir,
    TROVE_ELECTRON_HEADLESS: "1",
  };
  delete env.TROVE_ELECTRON_BINDINGS_DIR;
  delete env.TROVE_RENDERER_URL;

  if (!REAL_FFI_MODE) {
    const bindingsDir = path.join(tempRoot, "bindings");
    const platformFile = path.join(bindingsDir, "src/ffi/node/platform.js");
    await fsp.mkdir(path.dirname(platformFile), { recursive: true });
    await fsp.writeFile(platformFile, createBindingsFixtureSource(reportPath), "utf8");
    env.TROVE_ELECTRON_BINDINGS_DIR = bindingsDir;
  }

  let stderrBuf = "";
  let debugPort = null;

  const child = spawn(ELECTRON_BIN, ["--remote-debugging-port=0", ELECTRON_APP_DIR], {
    cwd: ELECTRON_APP_DIR,
    env,
    stdio: ["ignore", "pipe", "pipe"],
  });

  const exitPromise = new Promise((resolve) => {
    child.once("exit", (code, signal) => resolve({ code, signal }));
  });

  const portPromise = new Promise((resolve, reject) => {
    const timeout = setTimeout(() => {
      reject(new Error(`Timed out waiting for Electron DevTools port.\nstderr:\n${stderrBuf}`));
    }, 10_000);

    child.stderr.on("data", (chunk) => {
      const text = chunk.toString("utf8");
      stderrBuf += text;
      const match = /DevTools listening on ws:\/\/127\.0\.0\.1:(\d+)\//.exec(stderrBuf);
      if (match && debugPort === null) {
        debugPort = Number(match[1]);
        clearTimeout(timeout);
        resolve(debugPort);
      }
    });
    child.once("exit", (code, signal) => {
      if (debugPort === null) {
        clearTimeout(timeout);
        reject(
          new Error(
            `Electron exited before DevTools became ready (code=${code}, signal=${signal}).\nstderr:\n${stderrBuf}`,
          ),
        );
      }
    });
  });

  let cdp = null;
  try {
    const port = await portPromise;
    const target = await waitForPageTarget(port);
    cdp = new CdpClient(target.webSocketDebuggerUrl);
    await cdp.send("Runtime.enable");
    await cdp.send("Log.enable");

    const mounted = await cdp.evaluate(`
      (async () => {
        const deadline = Date.now() + 8000;
        while (Date.now() < deadline) {
          if (document.querySelector('[data-testid="workspace-shell"]')) {
            return {
              href: window.location.href,
              hasTroveDesktop: typeof window.troveDesktop === "object" && window.troveDesktop !== null,
              requireType: typeof window.require,
              processType: typeof window.process,
              hasElectronApp: Boolean(document.querySelector('[data-testid="electron-app"]')),
              hasWorkspaceShell: Boolean(document.querySelector('[data-testid="workspace-shell"]')),
            };
          }
          await new Promise((r) => setTimeout(r, 50));
        }
        return {
          href: window.location.href,
          hasTroveDesktop: typeof window.troveDesktop === "object" && window.troveDesktop !== null,
          requireType: typeof window.require,
          processType: typeof window.process,
          hasElectronApp: Boolean(document.querySelector('[data-testid="electron-app"]')),
          hasWorkspaceShell: Boolean(document.querySelector('[data-testid="workspace-shell"]')),
        };
      })()
    `);

    assert.equal(mounted.href, "trove-app://app/index.html", "Expected packaged trove-app:// URL");
    assert.equal(mounted.hasTroveDesktop, true, "window.troveDesktop bridge must exist");
    assert.equal(mounted.requireType, "undefined", "Sandbox violation: window.require must be undefined");
    assert.equal(mounted.processType, "undefined", "Sandbox violation: window.process must be undefined");
    assert.equal(mounted.hasElectronApp, true, "<App /> must render");
    assert.equal(mounted.hasWorkspaceShell, true, "<WorkspaceShell /> must render");

    let summaryExtra = {};

    if (REAL_FFI_MODE) {
      const realCheck = await cdp.evaluate(`
        (async () => {
          const libDir = ${JSON.stringify(path.join(tempRoot, "real-library"))};
          await window.troveDesktop.connect({
            mode: "initializeLocal",
            root: libDir,
            workspaceId: "ws-real-e2e",
            nodeId: "electron-real-e2e",
          });
          const caps = await window.troveDesktop.getCapabilities();
          const wsCursor = await window.troveDesktop.getSnapshot("workspace", "default");
          const layout = await window.troveDesktop.computeWorkspaceLayout({
            bounds: { x: 0, y: 0, width: 1000, height: 600 },
          });
          const decision = await window.troveDesktop.dispatch({
            domain: "workspace",
            handleId: "default",
            intent: {
              kind: "add_view_tab",
              tab_id: "tab-smoke-2",
              view_id: "recent_imports",
              title: "Smoke Tab",
              layout: "list",
              select: true,
            },
          });
          return {
            connected: caps.connected,
            coordinatorAttached: caps.coordinatorAttached,
            workspaceId: caps.connection?.workspaceId ?? null,
            hasWorkspaceSnapshot: Boolean(wsCursor?.payloadJson),
            wsInstanceId: wsCursor?.instanceId ?? null,
            wsRevisionType: typeof wsCursor?.revision,
            wsRevision: wsCursor?.revision ?? null,
            layoutWidth: layout?.content_bounds?.width ?? 0,
            decisionAdmission: decision?.admission ?? null,
            decisionHasPayload: "payloadJson" in (decision || {}),
            decisionRevisionType: typeof decision?.revision,
          };
        })()
      `);
      assert.equal(realCheck.connected, true);
      assert.equal(realCheck.coordinatorAttached, true);
      assert.equal(realCheck.workspaceId, "ws-real-e2e");
      assert.equal(realCheck.hasWorkspaceSnapshot, true);
      assert.ok(
        typeof realCheck.wsInstanceId === "string" && realCheck.wsInstanceId.length > 0,
        "Workspace snapshot envelope must carry non-empty Rust instanceId",
      );
      assert.equal(realCheck.wsRevisionType, "string", "Envelope revision must be canonical U64String");
      assert.equal(realCheck.layoutWidth, 1000);
      assert.equal(realCheck.decisionAdmission, "applied");
      assert.equal(realCheck.decisionHasPayload, false, "dispatch must return pure UiDispatchDecision");
      assert.equal(realCheck.decisionRevisionType, "string");
      summaryExtra = {
        realFfiVerified: true,
        coordinatorAttached: realCheck.coordinatorAttached,
        wsInstanceId: realCheck.wsInstanceId,
        layoutWidth: realCheck.layoutWidth,
      };
    } else {
      const expectedWav = buildRealWavBytes();
      const expectedPrefixHex = Array.from(expectedWav.subarray(0, 16))
        .map((b) => b.toString(16).padStart(2, "0"))
        .join("");
      const expectedRangeTailHex = Array.from(expectedWav.subarray(RANGE_END - 15, RANGE_END + 1))
        .map((b) => b.toString(16).padStart(2, "0"))
        .join("");

      // Connect -> Main Process automatically restores persisted media pane via RestoreTarget(5000ms) ->
      // Real Chromium decodes real 16s WAV over trove-media:// -> loadedmetadata -> seek(5s) -> seeked ->
      // real restore_position_settled IPC clears restore_pending_position_ms!
      const mediaCheck = await cdp.evaluate(`
        (async () => {
          await window.troveDesktop.connect({
            mode: "openExisting",
            root: ${JSON.stringify(path.join(tempRoot, "library"))},
            workspaceId: "ws-smoke",
            nodeId: "electron-smoke",
          });

          // Wait for real Chromium <audio> to decode the WAV over trove-media://, seek to 5.0s,
          // and complete restore_position_settled round-trip!
          let stageSnap = null;
          let streamUrl = null;
          let audioReadyState = 0;
          let audioDuration = 0;
          let audioCurrentTime = 0;
          const deadline = Date.now() + 8000;
          while (Date.now() < deadline) {
            const stageCursor = await window.troveDesktop.getSnapshot("mediaStage", "pane-media-1");
            const audioEl = document.querySelector('[data-testid="electron-media-audio-pane-media-1"]');
            if (stageCursor?.mediaStream?.url) {
              streamUrl = stageCursor.mediaStream.url;
            }
            if (stageCursor?.payloadJson) {
              stageSnap = JSON.parse(stageCursor.payloadJson);
            }
            if (audioEl) {
              audioReadyState = audioEl.readyState;
              audioDuration = audioEl.duration;
              audioCurrentTime = audioEl.currentTime;
            }
            if (
              streamUrl &&
              audioReadyState >= 1 &&
              Number.isFinite(audioDuration) &&
              audioDuration >= 15 &&
              stageSnap &&
              stageSnap.restore_pending_position_ms === null &&
              (stageSnap.restore_settled_count || 0) >= 1
            ) {
              break;
            }
            await new Promise((r) => setTimeout(r, 40));
          }

          if (!streamUrl || !streamUrl.startsWith("trove-media://media/")) {
            throw new Error("Expected trove-media://media/ URL in mediaStage cursor, got: " + String(streamUrl));
          }

          // 1. Valid 64 KiB Range request inside sandboxed Chromium renderer
          const rangeResp = await fetch(streamUrl, {
            headers: { Range: "bytes=0-${RANGE_END}" },
          });
          const buf = new Uint8Array(await rangeResp.arrayBuffer());
          const toHex = (arr) => Array.from(arr).map((b) => b.toString(16).padStart(2, "0")).join("");

          // 2. Tampered capability token MUST be rejected with 403
          const parsed = new URL(streamUrl);
          const parts = parsed.pathname.split("/").filter(Boolean);
          const tamperedUrl = "trove-media://media/tampered-invalid-token/" + parts[1];
          const tamperedResp = await fetch(tamperedUrl);

          const viewCursor = await window.troveDesktop.getSnapshot("view", "vs-1");

          return {
            hasViewRows: Boolean(viewCursor?.payloadJson?.includes("Smoke Tone.wav")),
            workspaceConnected: document.querySelector('[data-testid="electron-app"]')?.getAttribute("data-connected"),
            streamUrlPrefix: streamUrl.slice(0, 20),
            audioReadyState,
            audioDuration,
            audioCurrentTime,
            restorePendingAfterSettle: stageSnap?.restore_pending_position_ms,
            restoreSettledCount: stageSnap?.restore_settled_count ?? 0,
            settledPositionMs: stageSnap?.position_ms ?? 0,
            rangeStatus: rangeResp.status,
            contentRange: rangeResp.headers.get("content-range"),
            cacheControl: rangeResp.headers.get("cache-control"),
            contentTypeOptions: rangeResp.headers.get("x-content-type-options"),
            byteLength: buf.byteLength,
            prefixHex: toHex(buf.subarray(0, 16)),
            rangeTailHex: toHex(buf.subarray(buf.length - 16)),
            tamperedStatus: tamperedResp.status,
          };
        })()
      `);

      assert.equal(mediaCheck.hasViewRows, true, "Expected view rows to hydrate");
      assert.equal(mediaCheck.workspaceConnected, "true", "Electron App must reflect connected state");
      assert.equal(mediaCheck.streamUrlPrefix, "trove-media://media/");
      assert.ok(mediaCheck.audioReadyState >= 1, "Chromium must genuinely decode real WAV metadata (readyState >= 1)");
      assert.ok(
        mediaCheck.audioDuration >= 15 && mediaCheck.audioDuration <= 17,
        `Expected real decoded WAV duration ~16s, got ${mediaCheck.audioDuration}`,
      );
      assert.ok(
        Math.abs(mediaCheck.audioCurrentTime - PERSISTED_RESTORE_MS / 1000) < 0.25,
        `Expected real Chromium currentTime ~5.0s after restore seek, got ${mediaCheck.audioCurrentTime}`,
      );
      assert.equal(
        mediaCheck.restorePendingAfterSettle,
        null,
        "restore_pending_position_ms must clear only after real Chromium seeked settled",
      );
      assert.ok(
        mediaCheck.restoreSettledCount >= 1,
        "Main host must receive genuine restore_position_settled IPC",
      );
      assert.ok(
        Math.abs(mediaCheck.settledPositionMs - PERSISTED_RESTORE_MS) <= 500,
        `Settled position must match 5000ms within tolerance, got ${mediaCheck.settledPositionMs}`,
      );
      assert.equal(mediaCheck.rangeStatus, 206, "Expected 206 Partial Content for Range request");
      assert.equal(
        mediaCheck.contentRange,
        `bytes 0-${RANGE_END}/${WAV_TOTAL_BYTES}`,
        "Exact RFC 9110 Content-Range required",
      );
      assert.equal(mediaCheck.cacheControl, "no-store", "Cache-Control: no-store required");
      assert.equal(mediaCheck.contentTypeOptions, "nosniff", "X-Content-Type-Options: nosniff required");
      assert.equal(mediaCheck.byteLength, RANGE_END + 1, "Exact 65536 bytes required");
      assert.equal(mediaCheck.prefixHex, expectedPrefixHex, "WAV RIFF/WAVE header bytes must match exactly");
      assert.equal(mediaCheck.rangeTailHex, expectedRangeTailHex, "WAV range tail bytes must match exactly");
      assert.equal(mediaCheck.tamperedStatus, 403, "Tampered token must return 403 Forbidden");

      summaryExtra = {
        decodedMediaDurationSec: Number(mediaCheck.audioDuration.toFixed(2)),
        restoredCurrentTimeSec: Number(mediaCheck.audioCurrentTime.toFixed(2)),
        restoreSettledPositionMs: mediaCheck.settledPositionMs,
        rangeStatus: mediaCheck.rangeStatus,
        contentRange: mediaCheck.contentRange,
        bytesVerified: mediaCheck.byteLength,
        tamperedStatus: mediaCheck.tamperedStatus,
      };
    }

    // Verify 0 console errors / uncaught page exceptions inside the loaded trove-app://app document!
    const appContextIds = new Set(
      cdp.events
        .filter(
          (e) =>
            e.method === "Runtime.executionContextCreated" &&
            e.params?.context?.origin === "trove-app://app",
        )
        .map((e) => e.params.context.id),
    );
    const runtimeExceptions = cdp.events.filter(
      (e) =>
        e.method === "Runtime.exceptionThrown" &&
        (appContextIds.size === 0 || appContextIds.has(e.params?.exceptionDetails?.executionContextId)),
    );
    const consoleErrors = cdp.events.filter(
      (e) =>
        (e.method === "Runtime.consoleAPICalled" &&
          e.params?.type === "error" &&
          (appContextIds.size === 0 || appContextIds.has(e.params?.executionContextId))) ||
        (e.method === "Log.entryAdded" &&
          e.params?.entry?.level === "error" &&
          !String(e.params?.entry?.text || "").includes("403")),
    );
    assert.equal(
      runtimeExceptions.length,
      0,
      `Unexpected renderer exceptions: ${JSON.stringify(runtimeExceptions)}`,
    );
    assert.equal(
      consoleErrors.length,
      0,
      `Unexpected renderer console errors: ${JSON.stringify(consoleErrors)}`,
    );

    // Close the window and verify deterministic prepare-close -> ACK -> main drain -> exit 0 in < 3s!
    const closeStart = Date.now();
    await cdp.send("Runtime.evaluate", { expression: "window.close()", returnByValue: true });
    cdp.close();
    cdp = null;

    const exitOutcome = await Promise.race([
      exitPromise,
      new Promise((_, reject) =>
        setTimeout(() => reject(new Error("Electron did not exit within 5s after window.close()")), 5_000),
      ),
    ]);
    const closeElapsedMs = Date.now() - closeStart;

    assert.equal(
      exitOutcome.code,
      0,
      `Expected Electron exit code 0, got ${exitOutcome.code}\nstderr:\n${stderrBuf}`,
    );
    assert.equal(exitOutcome.signal, null, `Expected clean exit without signal, got ${exitOutcome.signal}`);
    assert.ok(
      closeElapsedMs < 3_000,
      `Close handshake took ${closeElapsedMs}ms (must be < 3000ms, no 10s timeout!)`,
    );
    assert.ok(
      !stderrBuf.includes("close was not acknowledged"),
      `Main process hit close ACK timeout!\nstderr:\n${stderrBuf}`,
    );

    let handleSummary = {};
    if (!REAL_FFI_MODE) {
      const shutdownReport = JSON.parse(await fsp.readFile(reportPath, "utf8"));
      assert.equal(shutdownReport.bindingsClosed, true, "bindings.close() must be awaited before exit");
      assert.equal(shutdownReport.libraryClosed, true, "TroveLibrary.close() must be awaited before exit");
      assert.equal(
        shutdownReport.leakedHandles,
        0,
        `Leaked Rust handles on exit: ${JSON.stringify(shutdownReport.leakedKinds)}`,
      );
      handleSummary = {
        releasedHandles: shutdownReport.releasedCount,
        leakedHandles: shutdownReport.leakedHandles,
      };
    }

    console.log(
      JSON.stringify(
        {
          ok: true,
          mode: modeLabel,
          electronBin: ELECTRON_BIN,
          entryUrl: mounted.href,
          sandboxVerified: true,
          ...summaryExtra,
          closeElapsedMs,
          ...handleSummary,
        },
        null,
        2,
      ),
    );
  } catch (err) {
    if (cdp) {
      console.error("CDP events:", JSON.stringify(cdp.events, null, 2));
    }
    throw err;
  } finally {
    if (cdp) cdp.close();
    if (child.exitCode === null) {
      child.kill("SIGKILL");
      await exitPromise.catch(() => {});
    }
    await fsp.rm(tempRoot, { recursive: true, force: true }).catch(() => {});
  }
}

main().catch((error) => {
  console.error("Electron headless smoke test FAILED:", error);
  process.exit(1);
});
