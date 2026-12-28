import { afterEach, beforeEach, describe, expect, test } from "bun:test";
import crypto from "node:crypto";
import { createRequire } from "node:module";
import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";

import {
  loadElectronBindings,
  resolveBindingsPaths,
  validateBindingsModule,
} from "../electron/bindings-loader.mjs";
import { resolveLibraryPersistencePaths, resolveLibraryStateBaseDir } from "../electron/cache-paths.mjs";
import {
  IPC_CHANNELS,
  formatU64String,
  parseU64String,
  serializeHostError,
  toU64BigInt,
} from "../electron/ipc-contract.mjs";
import { createMediaProtocolController } from "../electron/media-protocol.mjs";
import { createElectronRustHost, validateLibraryCloseReport } from "../electron/rust-host.mjs";

const require = createRequire(import.meta.url);
const { isTrustedRendererUrl, resolveRendererTarget } = require("../electron/origin-trust.cjs");
const mainHostMod = require("../electron/main.cjs");

let tempRoot;

beforeEach(async () => {
  tempRoot = await fs.mkdtemp(path.join(os.tmpdir(), "trove-electron-host-test-"));
});

afterEach(async () => {
  if (tempRoot) {
    await fs.rm(tempRoot, { recursive: true, force: true });
    tempRoot = null;
  }
});

function createAsyncQueue() {
  const items = [];
  const waiters = [];
  let closed = false;
  let cancelled = false;
  const stream = {
    push(value) {
      if (closed) return;
      if (waiters.length > 0) waiters.shift().resolve({ value, done: false });
      else items.push(value);
    },
    close() {
      if (closed) return;
      closed = true;
      while (waiters.length > 0) waiters.shift().resolve({ value: undefined, done: true });
    },
    async cancel() {
      cancelled = true;
      stream.close();
    },
    isCancelled: () => cancelled,
    next() {
      if (items.length > 0) return Promise.resolve({ value: items.shift(), done: false });
      if (closed) return Promise.resolve({ value: undefined, done: true });
      return new Promise((resolve) => waiters.push({ resolve }));
    },
    [Symbol.asyncIterator]() {
      return stream;
    },
  };
  return stream;
}

function createSignal() {
  let resolve;
  let reject;
  const promise = new Promise((res, rej) => {
    resolve = res;
    reject = rej;
  });
  return { promise, resolve, reject };
}

async function flushMicrotasks(rounds = 8) {
  for (let i = 0; i < rounds; i += 1) {
    await Promise.resolve();
  }
}

async function waitUntil(predicate, timeoutMs = 2_000) {
  const deadline = Date.now() + timeoutMs;
  while (!predicate()) {
    if (Date.now() > deadline) {
      throw new Error("Timed out waiting for async condition");
    }
    await new Promise((r) => setTimeout(r, 5));
  }
}

function makeEnvelope(instanceId, rev, payload, { generation = 1n, sequence = rev, pendingRevision = 0n } = {}) {
  const json = typeof payload === "string" ? payload : JSON.stringify(payload);
  return {
    instanceId,
    decisionJson: null,
    sequence,
    revision: rev,
    viewRevision: rev,
    pendingRevision,
    eventCursor: sequence,
    generation,
    json,
  };
}

function makeWireEnvelopeJson(instanceId, rev, payload, opts = {}) {
  const env = makeEnvelope(instanceId, rev, payload, opts);
  return JSON.stringify({
    instance_id: env.instanceId,
    sequence: env.sequence.toString(10),
    revision: env.revision.toString(10),
    view_revision: env.viewRevision.toString(10),
    pending_revision: env.pendingRevision.toString(10),
    event_cursor: env.eventCursor.toString(10),
    generation: env.generation.toString(10),
    json: env.json,
  });
}

function makeDecisionJson(
  instanceId,
  rev,
  { admission = "applied", sequence = rev, pendingRevision = 0n, factsJson = [] } = {},
) {
  return JSON.stringify({
    admission,
    instance_id: instanceId,
    sequence: sequence.toString(10),
    revision: rev.toString(10),
    view_revision: rev.toString(10),
    pending_revision: pendingRevision.toString(10),
    event_cursor: sequence.toString(10),
    facts_json: factsJson,
  });
}

function defaultWorkspace(workspaceId = "ws-1", { includeMediaPane = false, mediaPosMs = 0 } = {}) {
  const viewLeaf = {
    node: "leaf",
    pane_id: "pane-view-1",
    kind: {
      kind: "view",
      session_id: "vs-1",
      context: { view_id: "recent_imports", layout: "list" },
    },
  };
  const root = includeMediaPane
    ? {
        node: "split",
        id: "split-root",
        axis: "horizontal",
        ratio: 0.5,
        first: viewLeaf,
        second: {
          node: "leaf",
          pane_id: "pane-media-1",
          kind: {
            kind: "media",
            binding: {
              title: "Saved Track.mp4",
              row_id: "row-1",
              work_id: "work-1",
              file_id: "file-1",
              expected_hash: "hash-1",
              expected_size: 4096,
              media_kind: "video",
            },
            position_ms: mediaPosMs,
            is_playing: false,
            was_playing_before_leave: false,
            player_pinned: false,
            volume: 0.85,
            user_muted: false,
          },
        },
      }
    : viewLeaf;
  return {
    workspace_id: workspaceId,
    active_tab_id: "tab-1",
    active_fixed_entry: null,
    focused_pane_id: "pane-view-1",
    active_audio_pane_id: includeMediaPane ? "pane-media-1" : null,
    icon_only_tabs: [],
    normal_tabs: ["tab-1"],
    unpinned_tabs: [],
    fixed_bottom: [],
    tabs: {
      "tab-1": {
        tab_id: "tab-1",
        title: "Recent Imports",
        pin_state: "normal",
        kind: { kind: "independent", view_id: "recent_imports" },
        root,
        maximized_pane_id: null,
        stacked_selections: {},
      },
    },
    closed: false,
  };
}

function defaultViewSnap(sessionId = "vs-1", overrides = {}) {
  return {
    session_id: sessionId,
    view_id: "recent_imports",
    title: "Recent Imports",
    source_kind: "works",
    generation: "1",
    revision: "1",
    phase: { phase: "ready" },
    rows: [
      {
        row_id: "row-1",
        work_id: "work-1",
        title: "Sample Item",
        media_ref: {
          file_id: "file-1",
          expected_hash: "hash-1",
          expected_size: 4096,
          media_type: "video/mp4",
          media_kind: "video",
        },
      },
    ],
    total_rows: 1,
    search: { is_active: false, query_text: "" },
    ...overrides,
  };
}

function defaultMediaStageSnap(paneId = "pane-media-1", overrides = {}) {
  return {
    pane_id: paneId,
    media_generation: "0",
    active_media_generation: null,
    current_target: null,
    playback_state: { state: "paused" },
    playback_intent: "paused",
    position_ms: 0,
    restore_pending_position_ms: null,
    volume: 1,
    user_muted: false,
    effective_muted: false,
    close_phase: { phase: "idle" },
    ...overrides,
  };
}

/**
 * Faithful single-root `TroveUiCoordinatorHandle` + Rust Connect `TroveUiPortableManagement`
 * + `TroveUiViewEditor` mock FFI harness with strict handle leak tracking.
 */
function createCoordinatorFfiHarness(options = {}) {
  const liveHandles = new Map();
  let handleIdSeq = 1;
  const track = (label, obj) => {
    liveHandles.set(obj, `${label}#${handleIdSeq++}`);
    return obj;
  };
  const releaseReference = (obj) => {
    if (obj) liveHandles.delete(obj);
  };

  const eventsLog = [];
  const fromLibraryCalls = [];
  const openCoordinatorCalls = [];
  const connectDaemonCalls = [];
  const computeLayoutCalls = [];
  const dispatchedIntents = [];
  const rowActionCalls = [];
  const batchViewCalls = [];
  const viewportAnchorCalls = [];
  const openMediaFromViewCalls = [];
  const openMediaSeqCalls = [];
  const thumbnailRangeCalls = [];
  const columnPrefsStore = new Map();
  const completedWorkspaceWork = [];
  const ackedWorkspaceWork = [];
  const completedMediaWork = [];
  const ackedMediaWork = [];
  const completedThumbnailWork = [];
  const ackedThumbnailBatches = [];
  const portableMgmtCalls = [];
  const editorOps = [];
  const activeMediaLookupCalls = [];
  const retainedMgmtAcks = [];
  let retainedUnsettledTasks = [...(options.initialRetainedManagementTasks ?? [])];

  const streams = {
    workspace: { updates: null, facts: null, pending: null },
    connection: { updates: null, facts: null },
    actionCenter: { updates: null, facts: null },
    thumbnails: { updates: null, facts: null, pending: null },
    views: new Map(),
    mediaStages: new Map(),
    inspectors: new Map(),
    portable: null,
    viewEditor: null,
  };

  let wsInst = options.wsInstanceId ?? "ws-inst-1";
  let connInst = "conn-inst-1";
  let acInst = "ac-inst-1";
  let thumbInst = options.thumbInstanceId ?? "thumb-inst-1";
  let wsRev = 1n;
  let connRev = 1n;
  let acRev = 1n;
  let thumbRev = 1n;

  let wsState =
    options.initialWorkspace ??
    defaultWorkspace("ws-1", {
      includeMediaPane: Boolean(options.includeMediaPane),
      mediaPosMs: options.mediaPosMs ?? 0,
    });
  let thumbState = { cache_bytes: 0, closed: false };

  const viewStates = new Map();
  const mediaStates = new Map();
  const inspectorStates = new Map();

  let workspacePendingWork = [];
  let workspaceUnacked = [];
  let workspaceCloseGate = null;
  let mediaPendingWork = new Map();
  let mediaUnacked = new Map();
  let mediaCloseGate = null;
  let thumbPendingWork = [];
  let thumbUnacked = [];
  let thumbCloseGate = null;
  let activeMediaReads = [];
  let readOnlyCeiling = false;
  let canWriteViews = true;
  let portableRev = 1n;
  let portableInst = "mgmt-inst-1";

  function makeMediaHandle(mediaSessionGen = 99n, bytes = new Uint8Array(4096).fill(0x42)) {
    return track("TroveLibraryMedia", {
      info: () => ({
        itemId: "item-1",
        entryId: "entry-1",
        displayName: "sample.mp4",
        file: { hash: "hash-1", size: BigInt(bytes.byteLength), mediaType: "video/mp4" },
      }),
      media: () =>
        track("TroveMediaSession", {
          snapshot: () => ({
            generation: mediaSessionGen,
            source: { size: BigInt(bytes.byteLength) },
          }),
          reserveResource: (gen, _kind, sz) =>
            track("TroveMediaLease", {
              generation: () => gen,
              reservedBytes: () => sz,
              finish() {},
            }),
          readAt: (gen, offsetBig, len) => {
            activeMediaReads.push({ generation: gen, offset: offsetBig, length: len });
            const start = Number(offsetBig);
            const slice = bytes.subarray(start, Math.min(bytes.byteLength, start + len));
            return track("TroveMediaReadTask", {
              cancel() {},
              wait: async () =>
                track("TroveMediaBuffer", {
                  generation: () => gen,
                  length: () => slice.byteLength,
                  copyBytes: () => new Uint8Array(slice),
                }),
            });
          },
        }),
      async close() {},
    });
  }

  function makeObservedStream(label, instanceId, getInitialEnv, slotStreams) {
    const updates = createAsyncQueue();
    const facts = createAsyncQueue();
    slotStreams.updates = updates;
    slotStreams.facts = facts;
    return track(`TroveUiObservedStream(${label})`, {
      initialEnvelope: () => getInitialEnv(),
      updates: () => updates,
      facts: () => facts,
    });
  }

  function ensurePaneState(ws) {
    const activeViews = [];
    const activeMedias = [];
    const activeInspectors = [];
    const walk = (node) => {
      if (!node) return;
      if (node.node === "leaf") {
        if (node.kind?.kind === "view") {
          activeViews.push(node.pane_id);
          activeInspectors.push(node.pane_id);
          if (!viewStates.has(node.pane_id)) {
            const sid = node.kind.session_id || node.pane_id;
            viewStates.set(node.pane_id, {
              instanceId: options.viewInstanceId ?? `view-inst-${node.pane_id}`,
              rev: 1n,
              snap: defaultViewSnap(sid, options.initialViewOverrides ?? {}),
            });
          }
          if (!inspectorStates.has(node.pane_id)) {
            inspectorStates.set(node.pane_id, {
              instanceId: `insp-inst-${node.pane_id}`,
              rev: 1n,
              snap: { generation: "1", phase: { phase: "empty" }, detail: null },
            });
          }
        } else if (node.kind?.kind === "media") {
          activeMedias.push(node.pane_id);
          if (!mediaStates.has(node.pane_id)) {
            mediaStates.set(node.pane_id, {
              instanceId: options.mediaInstanceId ?? `media-inst-${node.pane_id}`,
              rev: 1n,
              hasMedia: false,
              mediaSessionGen: options.mediaSessionGeneration ?? 77n,
              snap: defaultMediaStageSnap(node.pane_id),
            });
          }
        }
        return;
      }
      walk(node.first);
      walk(node.second);
    };
    for (const tab of Object.values(ws.tabs ?? {})) {
      walk(tab?.root);
    }
    return { activeViews, activeMedias, activeInspectors };
  }

  function makeScopedLibraryMethods(kind, backingParts, workspaceId) {
    const scopeInput = [kind, ...backingParts.map((p) => String(p ?? "")), String(workspaceId)].join("\0");
    const scopeDigest = crypto.createHash("sha256").update(scopeInput).digest("hex").slice(0, 32);
    const canonicalScope = `scope:v1:${scopeDigest}`;
    const dbDigest = crypto.createHash("sha256").update(canonicalScope).digest("hex").slice(0, 32);
    return {
      canonicalClientStateScope: () => canonicalScope,
      defaultClientStateDbPath: (baseDir) => path.join(baseDir, `ui-state-${dbDigest}.sqlite`),
      defaultWorkspaceDbPath: (baseDir) => path.join(baseDir, `ui-workspace-${dbDigest}.sqlite`),
    };
  }

  function makePortableManagementHandle(kindLabel, initialSnapshot) {
    const stateStream = createAsyncQueue();
    streams.portable = stateStream;
    let revoked = false;
    let current = initialSnapshot ?? {
      subscriptions: { node_id: "node-1", workspace_id: "ws-1", groups: [], closed: false },
      routes: { node_id: "node-1", catalog: { generation: "1", nodes: [] }, closed: false },
      activity: { node_id: "node-1", workspace_id: "ws-1", jobs: [], closed: false },
    };
    const handle = track(`TroveUiPortableManagement(${kindLabel})`, {
      managementInstanceId: () => portableInst,
      snapshotEnvelope: () => makeEnvelope(portableInst, portableRev, current),
      statesJson: () => stateStream,
      async dispatchSubscriptionsJson(intentJson) {
        dispatchedIntents.push({ domain: "subscriptions", intent: JSON.parse(intentJson) });
        portableRev += 1n;
        current = {
          ...current,
          subscriptions: { ...current.subscriptions, last_intent: JSON.parse(intentJson) },
        };
        stateStream.push(makeWireEnvelopeJson(portableInst, portableRev, current));
        return makeDecisionJson(portableInst, portableRev);
      },
      async dispatchRoutesJson(intentJson) {
        dispatchedIntents.push({ domain: "routes", intent: JSON.parse(intentJson) });
        portableRev += 1n;
        current = {
          ...current,
          routes: { ...current.routes, last_intent: JSON.parse(intentJson) },
        };
        stateStream.push(makeWireEnvelopeJson(portableInst, portableRev, current));
        return makeDecisionJson(portableInst, portableRev);
      },
      async dispatchActivityJson(intentJson) {
        dispatchedIntents.push({ domain: "activity", intent: JSON.parse(intentJson) });
        portableRev += 1n;
        current = {
          ...current,
          activity: { ...current.activity, last_intent: JSON.parse(intentJson) },
        };
        stateStream.push(makeWireEnvelopeJson(portableInst, portableRev, current));
        return makeDecisionJson(portableInst, portableRev);
      },
      revokeAuthorization() {
        revoked = true;
        eventsLog.push(`portable:revoke:${kindLabel}`);
      },
      async close() {
        eventsLog.push(`portable:close:${kindLabel}:revoked=${revoked}`);
        stateStream.close();
        return { clean: true, errors: [] };
      },
    });
    return handle;
  }

  class MockTroveMediaBuffer {
    copyBytes() {
      return new Uint8Array(0);
    }
  }

  const bindings = {
    releaseReference,
    async close() {},
    trove_ffi: {
      TroveMediaBuffer: MockTroveMediaBuffer,
      LibraryLocation: {
        Local: "Local",
        Pair: ({ pairingId }) => ({ tag: "Pair", pairingId }),
      },
      TroveLibrary: {
        async connectDaemon(platformSock, managementSock, workspaceId, fileGrantToken, mediaCacheRoot, location) {
          connectDaemonCalls.push([
            platformSock,
            managementSock,
            workspaceId,
            fileGrantToken,
            mediaCacheRoot,
            location,
          ]);
          const idx = connectDaemonCalls.length;
          const locTag = location?.tag === "Pair" ? `pair:${location.pairingId}` : "local";
          const scoped = makeScopedLibraryMethods("daemon", [platformSock, locTag], workspaceId);
          return track(`TroveLibrary(daemon:${idx})`, {
            ...scoped,
            async close() {
              if (options.dirtyAuxLibraryClose && idx > 1) {
                return {
                  firstError: null,
                  cleanupErrors: [],
                  mediaDrained: false,
                  cacheClosed: true,
                  clientLocalDrained: true,
                  clientCleanupAcknowledged: true,
                  hostClosed: true,
                };
              }
              return (
                options.primaryCloseReport ?? {
                  firstError: null,
                  cleanupErrors: [],
                  mediaDrained: true,
                  cacheClosed: true,
                  clientLocalDrained: true,
                  clientCleanupAcknowledged: true,
                  hostClosed: true,
                }
              );
            },
          });
        },
        async openExisting(root, workspaceId, location) {
          const locTag = location?.tag === "Pair" ? `pair:${location.pairingId}` : "local";
          const scoped = makeScopedLibraryMethods("openExisting", [root, locTag], workspaceId);
          return track("TroveLibrary(openExisting)", {
            ...scoped,
            async close() {
              return (
                options.primaryCloseReport ?? {
                  firstError: null,
                  cleanupErrors: [],
                  mediaDrained: true,
                  cacheClosed: true,
                  clientLocalDrained: true,
                  clientCleanupAcknowledged: true,
                  hostClosed: true,
                }
              );
            },
          });
        },
        async initializeLocal(root, workspaceId) {
          const scoped = makeScopedLibraryMethods("initializeLocal", [root, "local"], workspaceId);
          return track("TroveLibrary(initializeLocal)", {
            ...scoped,
            async close() {
              return (
                options.primaryCloseReport ?? {
                  firstError: null,
                  cleanupErrors: [],
                  mediaDrained: true,
                  cacheClosed: true,
                  clientLocalDrained: true,
                  clientCleanupAcknowledged: true,
                  hostClosed: true,
                }
              );
            },
          });
        },
      },
      TroveUiApp: {
        fromLibrary(library, nodeId, commandStorePath) {
          fromLibraryCalls.push({ library, nodeId, commandStorePath });
          const appObj = {
            targetStatusJson: () =>
              JSON.stringify({
                library_node_id: nodeId,
                workspace_id: wsState.workspace_id,
                library_is_remote: false,
                remote_sync_configured: false,
                capabilities: {
                  local_library: true,
                  local_management: true,
                  remote_media: false,
                  remote_management: false,
                  search_ready: true,
                },
                read_only_ceiling: readOnlyCeiling,
                can_write_views: canWriteViews,
              }),
            async setReadOnlyCeiling(flag) {
              readOnlyCeiling = flag;
              eventsLog.push(`setReadOnlyCeiling:${flag}`);
              return appObj.targetStatusJson();
            },
            async setWriteAuthorization(flag) {
              canWriteViews = flag;
              eventsLog.push(`setWriteAuthorization:${flag}`);
              return appObj.targetStatusJson();
            },
            async setManagementAuthorization(local, remote, mgmtNode) {
              eventsLog.push(`setManagementAuthorization:${local}:${remote}:${mgmtNode}`);
              return appObj.targetStatusJson();
            },
            async attachRemoteSyncLibrary(remoteNodeId) {
              eventsLog.push(`attachRemoteSyncLibrary:${remoteNodeId}`);
              return appObj.targetStatusJson();
            },
            async detachRemoteSyncLibrary() {
              eventsLog.push("detachRemoteSyncLibrary");
              return appObj.targetStatusJson();
            },
            async resolveViewReferenceJson(viewId) {
              return JSON.stringify({
                view_id: viewId,
                definition_version: 2,
                spec: { version: 1, name: viewId, source: { kind: "Works" } },
              });
            },
            async loadListColumnPreferencesJson(viewKey) {
              return columnPrefsStore.get(viewKey) ?? null;
            },
            async saveListColumnPreferencesJson(viewKey, prefsJson) {
              columnPrefsStore.set(viewKey, prefsJson);
            },
            openPortableManagementUnix(managementSock, workspaceId) {
              portableMgmtCalls.push({ kind: "unix", managementSock, workspaceId });
              return makePortableManagementHandle("unix");
            },
            openPortableManagementPaired(managementToken, workspaceId) {
              portableMgmtCalls.push({ kind: "paired", managementToken, workspaceId });
              return makePortableManagementHandle("paired");
            },
            async openPortableManagementPairedLibrary(
              managementNodeId,
              pairedLibrary,
              managementToken,
              workspaceId,
            ) {
              portableMgmtCalls.push({
                kind: "pairedLibrary",
                managementNodeId,
                pairedLibrary,
                managementToken,
                workspaceId,
              });
              return makePortableManagementHandle("pairedLibrary");
            },
            unsettledManagementTasksJson() {
              return JSON.stringify(
                retainedUnsettledTasks.map((t) => ({
                  instance_id: t.instanceId,
                  session_id: t.sessionId,
                  generation: t.generation.toString(10),
                  task_id: t.taskId.toString(10),
                })),
              );
            },
            acknowledgeRetainedManagementCancellation(taskRef) {
              if (
                !taskRef ||
                typeof taskRef.instanceId !== "string" ||
                typeof taskRef.sessionId !== "string" ||
                typeof taskRef.generation !== "bigint" ||
                typeof taskRef.taskId !== "bigint"
              ) {
                throw new TypeError("acknowledgeRetainedManagementCancellation requires full 4-tuple UiTaskRef");
              }
              retainedMgmtAcks.push(taskRef);
              const before = retainedUnsettledTasks.length;
              retainedUnsettledTasks = retainedUnsettledTasks.filter(
                (t) =>
                  !(
                    t.instanceId === taskRef.instanceId &&
                    t.sessionId === taskRef.sessionId &&
                    t.generation === taskRef.generation &&
                    t.taskId === taskRef.taskId
                  ),
              );
              return retainedUnsettledTasks.length < before;
            },
            async openViewEditor(existingViewId, canPublishMounts) {
              eventsLog.push(`openViewEditor:${existingViewId}:${canPublishMounts}`);
              let edRev = 1n;
              const edInst = `editor-inst-${editorOps.length + 1}`;
              const edStream = createAsyncQueue();
              streams.viewEditor = edStream;
              let edSnap = {
                original_item_id: existingViewId,
                phase: { phase: "editing" },
                draft: { version: 1, name: "Draft View", source: { kind: "Works" } },
                permissions: { can_write_views: canWriteViews, can_publish_mounts: canPublishMounts },
                pending_save_as: options.editorPendingSaveAs ? { ...options.editorPendingSaveAs } : null,
              };
              return track("TroveUiViewEditor", {
                snapshot: () => makeEnvelope(edInst, edRev, edSnap),
                states: () => edStream,
                async dispatchJson(intentJson) {
                  editorOps.push({ op: "dispatch", intent: JSON.parse(intentJson) });
                  edRev += 1n;
                  edSnap = { ...edSnap, last_intent: JSON.parse(intentJson) };
                  const env = makeEnvelope(edInst, edRev, edSnap);
                  edStream.push(env);
                  return env;
                },
                async reconcilePendingSaveAs() {
                  editorOps.push({ op: "reconcile" });
                  edRev += 1n;
                  // Receipt-only reconciliation: only clears pending_save_as if receipt confirmed applied!
                  if (options.editorSaveAsReceiptApplied !== false) {
                    edSnap = { ...edSnap, pending_save_as: null, reconciled: true };
                  } else {
                    edSnap = { ...edSnap, receipt_checked: true };
                  }
                  const env = makeEnvelope(edInst, edRev, edSnap);
                  edStream.push(env);
                  return env;
                },
                async retryPendingSaveAs() {
                  editorOps.push({ op: "retry" });
                  edRev += 1n;
                  edSnap = { ...edSnap, pending_save_as: null, retried: true };
                  const env = makeEnvelope(edInst, edRev, edSnap);
                  edStream.push(env);
                  return env;
                },
                async close() {
                  edStream.close();
                  return { clean: true, errors: [] };
                },
              });
            },
            async close() {
              eventsLog.push("app:close");
              return { clean: true, errors: [] };
            },
          };

          if (!options.omitOpenCoordinator) {
            appObj.openCoordinator = async (persistedJson, workspaceStorePath) => {
              openCoordinatorCalls.push({ persistedJson, workspaceStorePath });
              eventsLog.push("open:coordinator");

              const coord = track("TroveUiCoordinatorHandle", {
                observeWorkspace: () =>
                  makeObservedStream("workspace", wsInst, () => makeEnvelope(wsInst, wsRev, wsState), streams.workspace),
                observeConnection: () =>
                  makeObservedStream(
                    "connection",
                    connInst,
                    () => makeEnvelope(connInst, connRev, { phase: "connected", route_generation: "1" }),
                    streams.connection,
                  ),
                observeActionCenter: () =>
                  makeObservedStream(
                    "actionCenter",
                    acInst,
                    () => makeEnvelope(acInst, acRev, { commands: {}, unresolved_count: 0 }),
                    streams.actionCenter,
                  ),
                observeThumbnails: () =>
                  makeObservedStream(
                    "thumbnails",
                    thumbInst,
                    () => makeEnvelope(thumbInst, thumbRev, thumbState),
                    streams.thumbnails,
                  ),
                workspacePendingUpdatesJson: () => {
                  const q = createAsyncQueue();
                  streams.workspace.pending = q;
                  return q;
                },
                thumbnailsPendingUpdatesJson: () => {
                  const q = createAsyncQueue();
                  streams.thumbnails.pending = q;
                  return q;
                },
                mediaStagePendingUpdatesJson: (paneId) => {
                  const q = createAsyncQueue();
                  const entry = streams.mediaStages.get(paneId) ?? {};
                  entry.pending = q;
                  streams.mediaStages.set(paneId, entry);
                  return q;
                },
                workspacePendingWorkJson: () => JSON.stringify(workspacePendingWork),
                thumbnailsPendingWorkJson: () => JSON.stringify(thumbPendingWork),
                mediaStagePendingWorkJson: (paneId) =>
                  JSON.stringify(mediaPendingWork.get(paneId) ?? []),
                workspaceSnapshotJson: () => JSON.stringify(wsState),
                snapshotJson: () => {
                  const p = ensurePaneState(wsState);
                  return JSON.stringify({
                    active_view_pane_ids: p.activeViews,
                    active_media_pane_ids: p.activeMedias,
                    active_inspector_pane_ids: p.activeInspectors,
                  });
                },
                async reconcilePanesJson() {
                  if (typeof options.onReconcilePanes === "function") {
                    await options.onReconcilePanes();
                  }
                  const p = ensurePaneState(wsState);
                  // Mirror Phase 1 Rust: coordinator internally settles `drain_tab_resources` inside reconcile_panes.
                  workspacePendingWork = workspacePendingWork.filter(
                    (it) => it?.work?.kind !== "drain_tab_resources",
                  );
                  return JSON.stringify({
                    spawned_view_panes: p.activeViews,
                    spawned_media_panes: p.activeMedias,
                    spawned_inspector_panes: p.activeInspectors,
                    retired_view_panes: options.retiredViewPanes ?? [],
                    retired_media_panes: options.retiredMediaPanes ?? [],
                    retired_inspector_panes: options.retiredInspectorPanes ?? [],
                    retirement_errors: [],
                  });
                },
                viewPaneInstanceId: (paneId) => viewStates.get(paneId).instanceId,
                viewSnapshotJson: (paneId) => JSON.stringify(viewStates.get(paneId).snap),
                viewSnapshotEnvelope: (paneId) => {
                  const v = viewStates.get(paneId);
                  return makeEnvelope(v.instanceId, v.rev, v.snap);
                },
                observeViewRows: (paneId) => {
                  const v = viewStates.get(paneId);
                  const updates = createAsyncQueue();
                  streams.views.set(paneId, updates);
                  return track(`TroveUiObservedRowStream(${paneId})`, {
                    initialFrame: () => ({
                      sessionId: v.snap.session_id,
                      base: null,
                      snapshot: makeEnvelope(v.instanceId, v.rev, v.snap),
                      lists: [],
                    }),
                    updates: () => updates,
                  });
                },
                mediaStageInstanceId: (paneId) => mediaStates.get(paneId).instanceId,
                observeMediaStage: (paneId) => {
                  const m = mediaStates.get(paneId);
                  const entry = streams.mediaStages.get(paneId) ?? {};
                  streams.mediaStages.set(paneId, entry);
                  return makeObservedStream(
                    `mediaStage:${paneId}`,
                    m.instanceId,
                    () => makeEnvelope(m.instanceId, m.rev, m.snap, BigInt(m.snap.media_generation)),
                    entry,
                  );
                },
                activeMediaForInstance: (paneId, expectedInstanceId, expectedMediaGeneration) => {
                  activeMediaLookupCalls.push({
                    paneId,
                    expectedInstanceId,
                    expectedMediaGeneration,
                  });
                  if (typeof expectedMediaGeneration !== "bigint") {
                    throw new TypeError("activeMediaForInstance requires bigint expectedMediaGeneration");
                  }
                  const m = mediaStates.get(paneId);
                  if (!m || m.instanceId !== expectedInstanceId || !m.hasMedia) return null;
                  if (
                    m.snap.active_media_generation == null ||
                    BigInt(m.snap.active_media_generation) !== expectedMediaGeneration ||
                    BigInt(m.snap.media_generation) !== expectedMediaGeneration
                  ) {
                    return null;
                  }
                  return makeMediaHandle(m.mediaSessionGen);
                },
                inspectorPaneInstanceId: (paneId) => inspectorStates.get(paneId).instanceId,
                observeInspector: (paneId) => {
                  const ins = inspectorStates.get(paneId);
                  const entry = {};
                  streams.inspectors.set(paneId, entry);
                  return makeObservedStream(
                    `inspector:${paneId}`,
                    ins.instanceId,
                    () => makeEnvelope(ins.instanceId, ins.rev, ins.snap),
                    entry,
                  );
                },
                computeLayoutJson: (width, height, chromeJson) => {
                  computeLayoutCalls.push({ width, height, chromeJson });
                  return JSON.stringify({
                    content_bounds: { x: 0, y: 0, width, height },
                    panes: {
                      "pane-view-1": {
                        pane_id: "pane-view-1",
                        frame: { x: 0, y: 0, width, height },
                        content_frame: { x: 0, y: 36, width, height: Math.max(0, height - 36) },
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
                async dispatchWorkspaceJson(intentJson) {
                  const intent = JSON.parse(intentJson);
                  dispatchedIntents.push({ domain: "workspace", intent });
                  wsRev += 1n;
                  wsState = { ...wsState, last_intent: intent };
                  streams.workspace.updates?.push(makeEnvelope(wsInst, wsRev, wsState));
                  return makeDecisionJson(wsInst, wsRev);
                },
                async dispatchConnectionJson(intentJson) {
                  const intent = JSON.parse(intentJson);
                  dispatchedIntents.push({ domain: "connection", intent });
                  connRev += 1n;
                  streams.connection.updates?.push(
                    makeEnvelope(connInst, connRev, { phase: "connected", last_intent: intent }),
                  );
                  return makeDecisionJson(connInst, connRev);
                },
                async dispatchActionJson(intentJson) {
                  const intent = JSON.parse(intentJson);
                  dispatchedIntents.push({ domain: "actionCenter", intent });
                  acRev += 1n;
                  streams.actionCenter.updates?.push(
                    makeEnvelope(acInst, acRev, { commands: {}, last_intent: intent }),
                  );
                  return makeDecisionJson(acInst, acRev);
                },
                async dispatchThumbnailsJson(intentJson) {
                  const intent = JSON.parse(intentJson);
                  dispatchedIntents.push({ domain: "thumbnails", intent });
                  thumbRev += 1n;
                  streams.thumbnails.updates?.push(makeEnvelope(thumbInst, thumbRev, thumbState));
                  return makeDecisionJson(thumbInst, thumbRev);
                },
                async dispatchViewJson(paneId, intentJson) {
                  const intent = JSON.parse(intentJson);
                  dispatchedIntents.push({ domain: "view", paneId, intent });
                  const v = viewStates.get(paneId);
                  v.rev += 1n;
                  v.snap = { ...v.snap, revision: v.rev.toString(10), last_intent: intent };
                  streams.views.get(paneId)?.push({
                    sessionId: v.snap.session_id,
                    base: null,
                    snapshot: makeEnvelope(v.instanceId, v.rev, v.snap),
                    lists: [],
                  });
                  return makeDecisionJson(v.instanceId, v.rev);
                },
                async dispatchMediaStageJson(paneId, intentJson) {
                  const intent = JSON.parse(intentJson);
                  dispatchedIntents.push({ domain: "mediaStage", paneId, intent });
                  const m = mediaStates.get(paneId);
                  m.rev += 1n;
                  if (intent.kind === "restore_target" || intent.kind === "open_target") {
                    m.hasMedia = true;
                    const nextGen = (BigInt(m.snap.media_generation) + 1n).toString(10);
                    m.snap = {
                      ...m.snap,
                      media_generation: nextGen,
                      active_media_generation: nextGen,
                      current_target: intent.target,
                      position_ms: intent.position_ms ?? 0,
                      restore_pending_position_ms: intent.position_ms > 0 ? intent.position_ms : null,
                    };
                  } else if (intent.kind === "pause") {
                    m.snap = { ...m.snap, playback_intent: "paused" };
                  } else if (intent.kind === "play") {
                    m.snap = { ...m.snap, playback_intent: "playing" };
                  }
                  streams.mediaStages
                    .get(paneId)
                    ?.updates?.push(
                      makeEnvelope(m.instanceId, m.rev, m.snap, BigInt(m.snap.media_generation)),
                    );
                  return makeDecisionJson(m.instanceId, m.rev);
                },
                async dispatchInspectorJson(paneId, intentJson) {
                  const intent = JSON.parse(intentJson);
                  dispatchedIntents.push({ domain: "inspector", paneId, intent });
                  const ins = inspectorStates.get(paneId);
                  ins.rev += 1n;
                  ins.snap = { ...ins.snap, last_intent: intent };
                  streams.inspectors
                    .get(paneId)
                    ?.updates?.push(makeEnvelope(ins.instanceId, ins.rev, ins.snap));
                  return makeDecisionJson(ins.instanceId, ins.rev);
                },
                async dispatchViewRowActionInPane(paneId, target, actionKey, commandId, payloadJson) {
                  rowActionCalls.push({ paneId, target, actionKey, commandId, payloadJson });
                  acRev += 1n;
                  streams.actionCenter.updates?.push(
                    makeEnvelope(acInst, acRev, {
                      commands: { [commandId]: { command_id: commandId, action_key: actionKey } },
                      unresolved_count: 1,
                    }),
                  );
                  return makeDecisionJson(acInst, acRev);
                },
                async openBatchViewJsonInPane(paneId, batchContextJson) {
                  batchViewCalls.push({ paneId, batchContextJson });
                  const v = viewStates.get(paneId);
                  v.rev += 1n;
                  v.snap = { ...v.snap, batch_context: JSON.parse(batchContextJson) };
                  streams.views.get(paneId)?.push({
                    sessionId: v.snap.session_id,
                    base: null,
                    snapshot: makeEnvelope(v.instanceId, v.rev, v.snap),
                    lists: [],
                  });
                  return makeDecisionJson(v.instanceId, v.rev);
                },
                async viewSetViewportAnchor(paneId, firstVisibleRowId, visibleRowIds, pixelOffset) {
                  viewportAnchorCalls.push({ paneId, firstVisibleRowId, visibleRowIds, pixelOffset });
                  const v = viewStates.get(paneId);
                  v.rev += 1n;
                  return makeDecisionJson(v.instanceId, v.rev);
                },
                async openMediaFromViewJson(tabId, viewPaneId, targetJson) {
                  openMediaFromViewCalls.push({ tabId, viewPaneId, targetJson });
                  return "pane-media-1";
                },
                async mediaStageOpenSequenceJson(...args) {
                  openMediaSeqCalls.push(args);
                  const paneId = args[0];
                  const m = mediaStates.get(paneId);
                  m.rev += 1n;
                  return makeDecisionJson(m.instanceId, m.rev);
                },
                resolveWorkRatingContextJson(workId) {
                  if (workId === "work-1") {
                    return JSON.stringify({
                      work_id: "work-1",
                      expected_version: [{ peer_id: "9007199254740993", counter: 4 }],
                      previous_rating100: 80,
                      binding_id: "bind-1",
                    });
                  }
                  return null;
                },
                async reportPaneThumbnailRange(...args) {
                  thumbnailRangeCalls.push(args);
                },
                async completeWorkspaceWorkTwoPhaseJson(taskRef, replyJson) {
                  const reply = JSON.parse(replyJson);
                  // Mirror Phase 1 Rust P1-05 exclusivity: strictly reject host drain replies & drain tasks!
                  if (reply?.kind === "tab_drained" || reply?.kind === "all_sessions_drained") {
                    const err = new Error("coordinator-owned drain replies cannot be settled by host");
                    err.variant = "PermissionDenied";
                    throw err;
                  }
                  const targetPending = workspacePendingWork.find(
                    (it) => BigInt(it.task_id) === taskRef.taskId,
                  );
                  if (
                    targetPending?.work?.kind === "drain_tab_resources" ||
                    targetPending?.work?.kind === "drain_all_sessions"
                  ) {
                    const err = new Error("coordinator-owned drain work cannot be settled by host");
                    err.variant = "PermissionDenied";
                    throw err;
                  }
                  completedWorkspaceWork.push({ taskRef, reply });
                  if (options.onCompleteWorkspaceWork) {
                    const custom = await options.onCompleteWorkspaceWork(taskRef, replyJson);
                    if (custom !== undefined) return custom;
                  }
                  workspacePendingWork = workspacePendingWork.filter(
                    (it) => BigInt(it.task_id) !== taskRef.taskId,
                  );
                  workspaceUnacked.push(taskRef);
                  wsRev += 1n;
                  return makeDecisionJson(wsInst, wsRev);
                },
                acknowledgeWorkspaceWork(taskRef) {
                  ackedWorkspaceWork.push(taskRef);
                  workspaceUnacked = workspaceUnacked.filter((t) => t.taskId !== taskRef.taskId);
                  const remainingHostWork = workspacePendingWork.filter(
                    (it) =>
                      it?.work?.kind !== "drain_tab_resources" &&
                      it?.work?.kind !== "drain_all_sessions",
                  );
                  if (workspaceCloseGate && workspaceUnacked.length === 0 && remainingHostWork.length === 0) {
                    workspaceCloseGate.resolve();
                  }
                  return true;
                },
                workspaceWorkDisposition(taskRef) {
                  if (options.workspaceWorkDisposition) {
                    return options.workspaceWorkDisposition(taskRef);
                  }
                  if (workspaceUnacked.some((t) => t.taskId === taskRef.taskId)) return "Accepted";
                  return "Outstanding";
                },
                async reconcileWorkspaceWork() {
                  return {
                    snapshot: makeEnvelope(wsInst, wsRev, wsState),
                    unacknowledged: [...workspaceUnacked],
                  };
                },
                async completeMediaStageWorkTwoPhaseJson(paneId, taskRef, replyJson) {
                  completedMediaWork.push({ paneId, taskRef, reply: JSON.parse(replyJson) });
                  if (options.onCompleteMediaWork) {
                    const custom = await options.onCompleteMediaWork(paneId, taskRef, replyJson);
                    if (custom !== undefined) return custom;
                  }
                  const list = (mediaPendingWork.get(paneId) ?? []).filter(
                    (it) => BigInt(it.task_id) !== taskRef.taskId,
                  );
                  mediaPendingWork.set(paneId, list);
                  const un = mediaUnacked.get(paneId) ?? [];
                  un.push(taskRef);
                  mediaUnacked.set(paneId, un);
                  const m = mediaStates.get(paneId);
                  m.rev += 1n;
                  return makeDecisionJson(m.instanceId, m.rev);
                },
                acknowledgeMediaStageWork(paneId, taskRef) {
                  ackedMediaWork.push({ paneId, taskRef });
                  const un = (mediaUnacked.get(paneId) ?? []).filter((t) => t.taskId !== taskRef.taskId);
                  mediaUnacked.set(paneId, un);
                  if (mediaCloseGate && un.length === 0 && (mediaPendingWork.get(paneId) ?? []).length === 0) {
                    mediaCloseGate.resolve();
                  }
                  return true;
                },
                mediaStageWorkDisposition(paneId, taskRef) {
                  if (options.mediaWorkDisposition) {
                    return options.mediaWorkDisposition(paneId, taskRef);
                  }
                  if ((mediaUnacked.get(paneId) ?? []).some((t) => t.taskId === taskRef.taskId)) {
                    return "Accepted";
                  }
                  return "Outstanding";
                },
                async reconcileMediaStageWork(paneId) {
                  const m = mediaStates.get(paneId);
                  return {
                    snapshot: makeEnvelope(m.instanceId, m.rev, m.snap),
                    unacknowledged: [...(mediaUnacked.get(paneId) ?? [])],
                  };
                },
                async completeThumbnailWorkJson(taskRef, replyJson) {
                  const reply = JSON.parse(replyJson);
                  completedThumbnailWork.push({ taskRef, reply });
                  thumbPendingWork = thumbPendingWork.filter(
                    (it) => BigInt(it.task_id) !== taskRef.taskId,
                  );
                  const twoPhase = reply.kind === "lease_released" || reply.kind === "cache_evicted";
                  if (twoPhase) {
                    thumbUnacked.push(taskRef);
                  }
                  thumbRev += 1n;
                  thumbState = {
                    ...thumbState,
                    cache_bytes: reply.kind === "decoded" ? reply.cache_bytes : 0,
                  };
                  streams.thumbnails.updates?.push(makeEnvelope(thumbInst, thumbRev, thumbState));
                  return makeDecisionJson(thumbInst, thumbRev);
                },
                acknowledgeThumbnailBatch(tasks) {
                  ackedThumbnailBatches.push(tasks);
                  const ackIds = new Set(tasks.map((t) => t.taskId));
                  thumbUnacked = thumbUnacked.filter((t) => !ackIds.has(t.taskId));
                  if (thumbCloseGate && thumbUnacked.length === 0 && thumbPendingWork.length === 0) {
                    thumbCloseGate.resolve();
                  }
                  return tasks.length;
                },
                thumbnailsWorkDisposition(taskRef) {
                  return thumbUnacked.some((t) => t.taskId === taskRef.taskId)
                    ? "Accepted"
                    : "Outstanding";
                },
                async reconcileThumbnailsWork() {
                  return {
                    snapshot: makeEnvelope(thumbInst, thumbRev, thumbState),
                    unacknowledged: [...thumbUnacked],
                  };
                },
                async connectionPollRemoteLibraryWatermarks() {
                  return [];
                },
                async startUiSmokeRecording() {
                  eventsLog.push("smoke:start");
                },
                async finishUiSmokeRecording() {
                  eventsLog.push("smoke:finish");
                  return Uint8Array.of(1, 2, 3);
                },
                async close() {
                  eventsLog.push("coordinator:close:start");
                  if (options.requireWorkspaceCloseWork) {
                    workspaceCloseGate = createSignal();
                    // Emit BOTH coordinator-owned `drain_all_sessions` (host must NEVER settle!)
                    // AND a concrete host directive `stop_audio_track` (host MUST execute & ack!).
                    workspacePendingWork = [
                      {
                        instance_id: wsInst,
                        session_id: "workspace",
                        generation: "1",
                        task_id: "9007199254740999",
                        work: { kind: "drain_all_sessions", pane_ids: [], view_session_ids: [], media_pane_ids: [] },
                      },
                      {
                        instance_id: wsInst,
                        session_id: "workspace",
                        generation: "1",
                        task_id: "9007199254741000",
                        work: { kind: "stop_audio_track", pane_id: "pane-media-1" },
                      },
                    ];
                    streams.workspace.pending?.push(JSON.stringify({ kind: "update" }));
                    await workspaceCloseGate.promise;
                    // Coordinator internally settles drain_all_sessions once concrete work drained cleanly.
                    workspacePendingWork = [];
                  }
                  if (options.requireMediaCloseWork && mediaStates.has("pane-media-1")) {
                    const m = mediaStates.get("pane-media-1");
                    mediaCloseGate = createSignal();
                    mediaPendingWork.set("pane-media-1", [
                      {
                        instance_id: m.instanceId,
                        session_id: "pane-media-1",
                        generation: "9007199254740993",
                        task_id: "9007199254741001",
                        work: { kind: "stop_audio" },
                      },
                      {
                        instance_id: m.instanceId,
                        session_id: "pane-media-1",
                        generation: "9007199254740993",
                        task_id: "9007199254741002",
                        work: { kind: "release_surfaces" },
                      },
                      {
                        instance_id: m.instanceId,
                        session_id: "pane-media-1",
                        generation: "9007199254740993",
                        task_id: "9007199254741003",
                        work: { kind: "await_backend_close" },
                      },
                    ]);
                    streams.mediaStages.get("pane-media-1")?.pending?.push(JSON.stringify({ kind: "update" }));
                    await mediaCloseGate.promise;
                  }
                  if (options.requireThumbnailCloseWork) {
                    thumbCloseGate = createSignal();
                    thumbPendingWork = [
                      {
                        instance_id: thumbInst,
                        session_id: "thumbnails",
                        generation: "1",
                        task_id: "9007199254741010",
                        work: {
                          kind: "release_lease",
                          lease_id: "lease-close-1",
                          key: {
                            file_hash: "h-thumb-1",
                            derivation_kind: "image_preview",
                            pixel_tier: "small",
                          },
                        },
                      },
                    ];
                    streams.thumbnails.pending?.push(JSON.stringify({ kind: "update" }));
                    await thumbCloseGate.promise;
                  }

                  streams.workspace.updates?.close();
                  streams.workspace.facts?.close();
                  streams.workspace.pending?.close();
                  streams.connection.updates?.close();
                  streams.connection.facts?.close();
                  streams.actionCenter.updates?.close();
                  streams.actionCenter.facts?.close();
                  streams.thumbnails.updates?.close();
                  streams.thumbnails.facts?.close();
                  streams.thumbnails.pending?.close();
                  for (const q of streams.views.values()) q.close();
                  for (const e of streams.mediaStages.values()) {
                    e.updates?.close();
                    e.facts?.close();
                    e.pending?.close();
                  }
                  for (const e of streams.inspectors.values()) {
                    e.updates?.close();
                    e.facts?.close();
                  }
                  eventsLog.push("coordinator:close:done");
                  return { clean: true, errors: [] };
                },
              });
              return coord;
            };
          }

          return track("TroveUiApp", appObj);
        },
      },
    },
  };

  return {
    bindings,
    eventsLog,
    fromLibraryCalls,
    openCoordinatorCalls,
    connectDaemonCalls,
    computeLayoutCalls,
    dispatchedIntents,
    rowActionCalls,
    batchViewCalls,
    viewportAnchorCalls,
    openMediaFromViewCalls,
    openMediaSeqCalls,
    thumbnailRangeCalls,
    columnPrefsStore,
    completedWorkspaceWork,
    ackedWorkspaceWork,
    completedMediaWork,
    ackedMediaWork,
    completedThumbnailWork,
    ackedThumbnailBatches,
    portableMgmtCalls,
    editorOps,
    activeMediaReads,
    activeMediaLookupCalls,
    retainedMgmtAcks,
    setRetainedUnsettledTasks(tasks) {
      retainedUnsettledTasks = [...tasks];
    },
    streams,
    viewStates,
    mediaStates,
    setWorkspacePendingWork(items) {
      workspacePendingWork = items;
      streams.workspace.pending?.push(JSON.stringify({ kind: "update" }));
    },
    setMediaPendingWork(paneId, items) {
      mediaPendingWork.set(paneId, items);
      streams.mediaStages.get(paneId)?.pending?.push(JSON.stringify({ kind: "update" }));
    },
    setThumbPendingWork(items) {
      thumbPendingWork = items;
      streams.thumbnails.pending?.push(JSON.stringify({ kind: "update" }));
    },
    pushWorkspaceUnacked(ref) {
      workspaceUnacked.push(ref);
    },
    pushMediaUnacked(paneId, ref) {
      const list = mediaUnacked.get(paneId) ?? [];
      list.push(ref);
      mediaUnacked.set(paneId, list);
    },
    getWsInstanceId: () => wsInst,
    getThumbInstanceId: () => thumbInst,
    getPortableInstanceId: () => portableInst,
    handleStats: () => ({
      liveCount: liveHandles.size,
      liveLabels: Array.from(liveHandles.values()),
    }),
  };
}

describe("P1-1: origin-trust validation for dev HTTP and packaged trove-app://", () => {
  test("validates dev loopback URLs and packaged trove-app://app/... despite WHATWG origin === 'null'", () => {
    expect(new URL("trove-app://app/index.html").origin).toBe("null");

    const packagedTarget = resolveRendererTarget({}, "/tmp/dist");
    expect(packagedTarget.isDevServer).toBe(false);
    expect(isTrustedRendererUrl("trove-app://app/index.html", packagedTarget)).toBe(true);
    expect(isTrustedRendererUrl("trove-app://app/assets/main.js", packagedTarget)).toBe(true);

    expect(isTrustedRendererUrl("trove-app://evil/index.html", packagedTarget)).toBe(false);
    expect(isTrustedRendererUrl("trove-app://user:pass@app/index.html", packagedTarget)).toBe(false);
    expect(isTrustedRendererUrl("trove-app://app:8080/index.html", packagedTarget)).toBe(false);
    expect(isTrustedRendererUrl("file:///etc/passwd", packagedTarget)).toBe(false);
    expect(isTrustedRendererUrl("https://evil.invalid/", packagedTarget)).toBe(false);
    expect(isTrustedRendererUrl("javascript:alert(1)", packagedTarget)).toBe(false);
    expect(isTrustedRendererUrl("http://127.0.0.1:5187/", packagedTarget)).toBe(false);

    const devTarget = resolveRendererTarget({ TROVE_RENDERER_URL: "http://127.0.0.1:5187" });
    expect(devTarget.isDevServer).toBe(true);
    expect(isTrustedRendererUrl("http://127.0.0.1:5187/", devTarget)).toBe(true);
    expect(isTrustedRendererUrl("http://127.0.0.1:5187/pane/1", devTarget)).toBe(true);
    expect(isTrustedRendererUrl("http://127.0.0.1:5188/", devTarget)).toBe(false);
    expect(isTrustedRendererUrl("http://localhost:5187/", devTarget)).toBe(false);
    expect(isTrustedRendererUrl("http://user@127.0.0.1:5187/", devTarget)).toBe(false);
    expect(isTrustedRendererUrl("trove-app://app/index.html", devTarget)).toBe(false);
  });
});

describe("bindings-loader, preload sandbox, and packaged trust root", () => {
  test("surfaces actionable rebuild guidance when generated bindings are missing", async () => {
    await expect(
      loadElectronBindings({ bindingsDir: path.join(tempRoot, "nonexistent") }),
    ).rejects.toThrow("python3 tools/electron-bindings.py build");
  });

  test("validates required native-file-bindings, owned-byte-bindings, and openCoordinator exports", () => {
    const harness = createCoordinatorFfiHarness();
    const validated = validateBindingsModule(harness.bindings);
    expect(validated.trove_ffi).toBe(harness.bindings.trove_ffi);

    expect(() =>
      validateBindingsModule({
        trove_ffi: { TroveLibrary: {}, TroveUiApp: { fromLibrary() {} }, TroveMediaBuffer: {} },
        releaseReference: () => {},
        close: async () => {},
      }),
    ).toThrow("native-file-bindings");

    expect(() =>
      validateBindingsModule({
        trove_ffi: {
          TroveLibrary: harness.bindings.trove_ffi.TroveLibrary,
          TroveUiApp: { fromLibrary() {} },
          TroveMediaBuffer: class {},
        },
        releaseReference: () => {},
        close: async () => {},
      }),
    ).toThrow("owned-byte-bindings");

    class MissingCoordUiApp {
      static fromLibrary() {
        return new MissingCoordUiApp();
      }
    }
    expect(() =>
      validateBindingsModule({
        trove_ffi: {
          TroveLibrary: harness.bindings.trove_ffi.TroveLibrary,
          TroveUiApp: MissingCoordUiApp,
          TroveMediaBuffer: harness.bindings.trove_ffi.TroveMediaBuffer,
        },
        releaseReference: () => {},
        close: async () => {},
      }),
    ).toThrow("openCoordinator");
  });

  test("loads and validates a real generated-layout platform.js via TROVE_ELECTRON_BINDINGS_DIR", async () => {
    const pkgDir = path.join(tempRoot, "fake-trove-electron");
    const platformFile = path.join(pkgDir, "src/ffi/node/platform.js");
    await fs.mkdir(path.dirname(platformFile), { recursive: true });
    await fs.writeFile(
      platformFile,
      [
        "export class TroveMediaBuffer { copyBytes() { return new Uint8Array(0); } }",
        "export const trove_ffi = {",
        "  TroveLibrary: { connectDaemon: async () => ({}), openExisting: async () => ({}), initializeLocal: async () => ({}) },",
        "  TroveUiApp: { fromLibrary: () => ({}) },",
        "  TroveMediaBuffer,",
        "};",
        "export function releaseReference() {}",
        "export async function close() {}",
      ].join("\n"),
      "utf8",
    );

    const loaded = await loadElectronBindings({
      env: { TROVE_ELECTRON_BINDINGS_DIR: pkgDir },
    });
    expect(loaded.paths.platformEntry).toBe(platformFile);
  });

  test("preload.cjs stays sandbox-safe, drops deleted legacy channels, and aligns 100% with ipc-contract", async () => {
    const preloadPath = path.resolve(import.meta.dir, "../electron/preload.cjs");
    const source = await fs.readFile(preloadPath, "utf8");

    const requiredSpecifiers = [];
    const invoked = [];
    const sent = [];
    const listeners = new Map();
    const removedListeners = [];
    let exposedName = null;
    let exposedApi = null;

    const mockElectron = {
      contextBridge: {
        exposeInMainWorld(name, api) {
          exposedName = name;
          exposedApi = api;
        },
      },
      ipcRenderer: {
        invoke(channel, payload) {
          invoked.push({ channel, payload });
          return Promise.resolve({ ok: true, channel });
        },
        send(channel, payload) {
          sent.push({ channel, payload });
        },
        on(channel, fn) {
          if (!listeners.has(channel)) listeners.set(channel, new Set());
          listeners.get(channel).add(fn);
        },
        removeListener(channel, fn) {
          listeners.get(channel)?.delete(fn);
          removedListeners.push(channel);
        },
      },
    };

    const runPreload = new Function("require", "module", "exports", source);
    runPreload(
      (specifier) => {
        requiredSpecifiers.push(specifier);
        if (specifier !== "electron") throw new Error(`Forbidden require: ${specifier}`);
        return mockElectron;
      },
      { exports: {} },
      {},
    );

    expect(requiredSpecifiers).toEqual(["electron"]);
    expect(exposedName).toBe("troveDesktop");
    expect(Object.isFrozen(exposedApi)).toBe(true);
    expect("openPaneSession" in exposedApi).toBe(false);
    expect("closePaneSession" in exposedApi).toBe(false);
    expect("listPendingSaveAs" in exposedApi).toBe(false);
    expect("recordPendingSaveAs" in exposedApi).toBe(false);
    expect("clearPendingSaveAs" in exposedApi).toBe(false);
    expect("takePendingWork" in exposedApi).toBe(false);
    expect("releaseReference" in exposedApi).toBe(false);

    expect(Object.keys(exposedApi).sort()).toEqual([
      "acknowledgeClose",
      "closeViewEditor",
      "computeWorkspaceLayout",
      "connect",
      "disconnect",
      "dispatch",
      "dispatchViewRowAction",
      "getCapabilities",
      "getSnapshot",
      "loadListColumnPreferences",
      "lookupWorkRatingContext",
      "onHostError",
      "onPrepareClose",
      "onSnapshotBatch",
      "openBatchView",
      "openMediaFromView",
      "openMediaSequenceFromView",
      "openViewEditor",
      "reconcilePanes",
      "reconcilePendingSaveAs",
      "reloadViewDefinition",
      "reportPaneThumbnailRange",
      "requestThumbnail",
      "saveListColumnPreferences",
      "setViewportAnchor",
    ]);

    await exposedApi.connect({ mode: "openExisting", root: "/tmp/a", workspaceId: "ws" });
    await exposedApi.disconnect();
    await exposedApi.getCapabilities();
    await exposedApi.getSnapshot("workspace", "default");
    await exposedApi.dispatch({ domain: "workspace", intentJson: "{}" });
    await exposedApi.computeWorkspaceLayout({ bounds: { x: 0, y: 0, width: 100, height: 100 } });
    await exposedApi.openBatchView({ paneId: "b1", batchContext: {} });
    await exposedApi.setViewportAnchor({ paneId: "p1", firstVisibleRowId: "r1" });
    await exposedApi.reloadViewDefinition({ paneId: "p1", viewId: "v1" });
    await exposedApi.dispatchViewRowAction({ paneId: "p1", rowId: "r1", actionKey: "k", commandId: "c1" });
    await exposedApi.openMediaFromView({ tabId: "t1", viewPaneId: "p1", target: { file_id: "f1" } });
    await exposedApi.openMediaSequenceFromView({ paneId: "m1", viewPaneId: "p1", anchorRowId: "r1" });
    await exposedApi.openViewEditor({ existingViewId: "v1" });
    await exposedApi.closeViewEditor();
    await exposedApi.reconcilePendingSaveAs();
    await exposedApi.lookupWorkRatingContext({ workId: "w1" });
    await exposedApi.reconcilePanes();
    await exposedApi.reportPaneThumbnailRange({ paneId: "p1", visibleStart: 0, visibleEnd: 10 });
    await exposedApi.loadListColumnPreferences({ viewKey: "recent_imports" });
    await exposedApi.saveListColumnPreferences({ viewKey: "recent_imports", prefs: { columns: [] } });
    await exposedApi.requestThumbnail({ viewportId: "vp", generation: "1", visible: [] });
    exposedApi.acknowledgeClose(null);

    const receivedEvents = [];
    const unsubBatch = exposedApi.onSnapshotBatch((p) => receivedEvents.push(["batch", p]));
    const unsubErr = exposedApi.onHostError((p) => receivedEvents.push(["err", p]));
    const unsubClose = exposedApi.onPrepareClose((p) => receivedEvents.push(["close", p]));
    for (const fn of listeners.get(IPC_CHANNELS.SNAPSHOT_BATCH)) fn({}, { updates: [] });
    for (const fn of listeners.get(IPC_CHANNELS.HOST_ERROR)) fn({}, { code: "E" });
    for (const fn of listeners.get(IPC_CHANNELS.PREPARE_CLOSE)) fn({}, undefined);
    unsubBatch();
    unsubErr();
    unsubClose();
    expect(receivedEvents).toEqual([
      ["batch", { updates: [] }],
      ["err", { code: "E" }],
      ["close", undefined],
    ]);
    expect(removedListeners.sort()).toEqual([
      IPC_CHANNELS.HOST_ERROR,
      IPC_CHANNELS.PREPARE_CLOSE,
      IPC_CHANNELS.SNAPSHOT_BATCH,
    ]);

    const observedChannels = new Set([
      ...invoked.map((i) => i.channel),
      ...sent.map((s) => s.channel),
      ...listeners.keys(),
    ]);
    expect(Array.from(observedChannels).sort()).toEqual(Object.values(IPC_CHANNELS).sort());
    expect(sent).toEqual([{ channel: IPC_CHANNELS.ACKNOWLEDGE_CLOSE, payload: null }]);
  });

  test("isPackaged locks renderer URL, bindings path, headless flag, and cacheRoot; dev rejects non-loopback", async () => {
    const packagedEvil = resolveRendererTarget(
      { TROVE_RENDERER_URL: "https://evil.example/hijack" },
      { distDir: "/tmp/app/dist", isPackaged: true },
    );
    expect(packagedEvil.entryUrl).toBe("trove-app://app/index.html");
    expect(isTrustedRendererUrl("https://evil.example/hijack", packagedEvil)).toBe(false);

    expect(() =>
      resolveRendererTarget(
        { TROVE_RENDERER_URL: "https://evil.example/app" },
        { distDir: "/tmp/app/dist", isPackaged: false },
      ),
    ).toThrow(/loopback/i);
    expect(() =>
      resolveRendererTarget(
        { TROVE_RENDERER_URL: "http://user:pass@127.0.0.1:5187" },
        { distDir: "/tmp/app/dist", isPackaged: false },
      ),
    ).toThrow(/credentials/i);

    const resourcesPath = path.join(tempRoot, "Trove.app/Contents/Resources");
    const fakeOverrideDir = path.join(tempRoot, "attacker-bindings");
    const packagedPaths = resolveBindingsPaths({
      env: { TROVE_ELECTRON_BINDINGS_DIR: fakeOverrideDir },
      bindingsDir: fakeOverrideDir,
      isPackaged: true,
      resourcesPath,
    });
    expect(packagedPaths.packageDir).toBe(path.join(resourcesPath, "bindings/trove-electron"));

    const distDir = path.join(tempRoot, "packaged-dist");
    await fs.mkdir(distDir, { recursive: true });
    await fs.writeFile(path.join(distDir, "index.html"), "<!doctype html><div id='root'></div>", "utf8");
    const packagedPlatformFile = path.join(
      resourcesPath,
      "bindings/trove-electron/src/ffi/node/platform.js",
    );
    await fs.mkdir(path.dirname(packagedPlatformFile), { recursive: true });
    await fs.writeFile(
      packagedPlatformFile,
      [
        "export class TroveMediaBuffer { copyBytes() { return new Uint8Array(0); } }",
        "export const trove_ffi = {",
        "  TroveLibrary: { connectDaemon: async () => ({}), openExisting: async () => ({}), initializeLocal: async () => ({}) },",
        "  TroveUiApp: { fromLibrary: () => ({}) },",
        "  TroveMediaBuffer,",
        "};",
        "export function releaseReference() {}",
        "export async function close() {}",
      ].join("\n"),
      "utf8",
    );

    const trustedUserDataDir = path.join(tempRoot, "trusted-user-data");
    const createdWindows = [];
    const ipcHandles = new Map();
    class MockBrowserWindow {
      static getAllWindows() {
        return createdWindows;
      }
      constructor(opts) {
        this.opts = opts;
        this.loadedUrls = [];
        this.destroyed = false;
        this.webContents = {
          id: createdWindows.length + 1,
          mainFrame: { url: "trove-app://app/index.html" },
          isDestroyed: () => this.destroyed,
          setWindowOpenHandler() {},
          on() {},
          send() {},
          getURL: () => this.loadedUrls.at(-1) ?? "",
        };
        createdWindows.push(this);
      }
      on() {}
      isDestroyed() {
        return this.destroyed;
      }
      destroy() {
        this.destroyed = true;
      }
      loadURL(url) {
        this.loadedUrls.push(url);
        return Promise.resolve();
      }
    }

    const booted = mainHostMod.startMain({
      electron: {
        app: {
          isPackaged: true,
          whenReady: () => Promise.resolve(),
          getPath: (name) => (name === "userData" ? trustedUserDataDir : tempRoot),
          on() {},
          quit() {},
          exit(code) {
            throw new Error(`Unexpected app.exit(${code})`);
          },
        },
        BrowserWindow: MockBrowserWindow,
        Menu: { buildFromTemplate: (tpl) => tpl, setApplicationMenu() {} },
        ipcMain: {
          handle(ch, fn) {
            ipcHandles.set(ch, fn);
          },
          on() {},
        },
        protocol: { registerSchemesAsPrivileged() {}, handle() {} },
      },
      env: {
        TROVE_RENDERER_URL: "https://evil.example/hijack",
        TROVE_ELECTRON_HEADLESS: "1",
        TROVE_ELECTRON_DATA_DIR: path.join(tempRoot, "attacker-data-dir"),
        TROVE_ELECTRON_BINDINGS_DIR: fakeOverrideDir,
      },
      distDir,
      resourcesPath,
      rethrowStartupErrors: true,
    });
    const bootState = await booted.readyPromise;
    expect(bootState.isPackaged).toBe(true);
    expect(bootState.isHeadless).toBe(false);
    expect(bootState.cacheRoot).toBe(trustedUserDataDir);
    expect(createdWindows[0].loadedUrls).toEqual(["trove-app://app/index.html"]);
    expect(ipcHandles.has("trove:open-pane-session")).toBe(false);
    expect(ipcHandles.has("trove:list-pending-save-as")).toBe(false);
    await booted.shutdownHost();
  });
});

describe("W2B cutover hygiene & zero standalone fallback enforcement", () => {
  test("apps/electron/electron/ contains ZERO references to deleted fallbacks, method probing, ledgers, or toSafeUint", async () => {
    const electronDir = path.resolve(import.meta.dir, "../electron");
    const entries = await fs.readdir(electronDir);
    const forbiddenTokens = [
      "getRustFfiMethod",
      "computeFallbackWorkspaceLayout",
      "PendingSaveAsLedger",
      "createAtomicFileUiStoragePort",
      "toSafeUint",
      "workspaceDirectiveReplyJson",
      "HostClaim",
      "openWorkspaceWithStore",
      "openPortableManagementWithTransport",
      "claimReadyJson",
      "openConnection",
      "openActionCenter",
      "openThumbnails",
      "openMediaStage",
      "openInspector",
      "openSubscriptions",
      "openRoutes",
      "openActivity",
    ];
    for (const file of entries) {
      if (!file.endsWith(".mjs") && !file.endsWith(".cjs")) continue;
      const content = await fs.readFile(path.join(electronDir, file), "utf8");
      for (const token of forbiddenTokens) {
        expect(content.includes(token)).toBe(false);
      }
    }
  });

  test("fails fast with zero leaked handles when TroveUiApp lacks openCoordinator (zero standalone fallback)", async () => {
    const harness = createCoordinatorFfiHarness({ omitOpenCoordinator: true });
    const mediaProtocol = createMediaProtocolController({
      releaseReference: harness.bindings.releaseReference,
    });
    const host = createElectronRustHost({
      bindings: harness.bindings,
      mediaProtocol,
      cacheRoot: tempRoot,
    });

    await expect(
      host.connect({ mode: "openExisting", root: "/tmp/lib", workspaceId: "ws-fail" }),
    ).rejects.toThrow();

    expect(host.getCapabilities().connected).toBe(false);
    expect(harness.handleStats().liveCount).toBe(0);
    const report = await host.close();
    expect(report.clean).toBe(true);
    await mediaProtocol.close();
  });
});

describe("Security boundaries, single SQLite path, and secret redaction", () => {
  test("passes single SQLite client-state DB to Rust, enforces hostPolicy ceilings before coordinator open, and rejects forbidden fields/intents", async () => {
    const harness = createCoordinatorFfiHarness();
    const mediaProtocol = createMediaProtocolController({
      releaseReference: harness.bindings.releaseReference,
    });
    const host = createElectronRustHost({
      bindings: harness.bindings,
      mediaProtocol,
      cacheRoot: tempRoot,
      hostPolicy: { readOnlyCeiling: true, canWriteViews: false },
    });

    for (const forbidden of [
      { readOnlyCeiling: false },
      { canWriteViews: true },
      { localManagement: true },
      { remoteManagement: true },
      { clientStateDbPath: "/tmp/evil.sqlite" },
      { client_state_db_path: "/tmp/evil.sqlite" },
      { workspaceStorePath: "/etc/evil-overwrite.json" },
      { commandStorePath: "/tmp/arbitrary-command-store.json" },
      { persistedWorkspaceJson: '{"injected":true}' },
    ]) {
      await expect(
        host.connect({
          mode: "openExisting",
          root: "/tmp/lib",
          workspaceId: "ws-1",
          ...forbidden,
        }),
      ).rejects.toThrow("not allowed");
    }

    const res = await host.connect({
      mode: "openExisting",
      root: "/tmp/lib",
      workspaceId: "ws-1",
      nodeId: "node-desktop",
    });

    const expectedPaths = resolveLibraryPersistencePaths({
      rootDir: tempRoot,
      library: harness.fromLibraryCalls[0].library,
    });
    expect(res.coordinatorAttached).toBe(true);
    expect(res.canonicalScope).toBe(expectedPaths.canonicalScope);
    expect(res.clientStateDbPath).toBe(expectedPaths.clientStateDbPath);
    expect(harness.fromLibraryCalls[0].commandStorePath).toBe(expectedPaths.clientStateDbPath);
    expect(harness.openCoordinatorCalls).toEqual([{ persistedJson: null, workspaceStorePath: null }]);

    // Zero JS JSON ledger directories created under cacheRoot!
    const cacheEntries = await fs.readdir(tempRoot);
    expect(cacheEntries).not.toContain("pending-save-as");

    // HostPolicy readOnlyCeiling applied BEFORE openCoordinator!
    const roIdx = harness.eventsLog.indexOf("setReadOnlyCeiling:true");
    const openIdx = harness.eventsLog.indexOf("open:coordinator");
    expect(roIdx).toBeGreaterThan(-1);
    expect(openIdx).toBeGreaterThan(roIdx);

    const forbiddenIntents = [
      { domain: "view", handleId: "vs-1", intent: { kind: "set_read_only_ceiling", read_only: false } },
      { domain: "view", handleId: "vs-1", intent: { kind: "set_write_authorization", can_write_views: true } },
      { domain: "actionCenter", intent: { kind: "set_read_only_ceiling", read_only: false } },
      { domain: "actionCenter", intent: { kind: "set_rating_capabilities", can_rate: true } },
      { domain: "connection", intent: { kind: "update_capabilities", capabilities: {} } },
      { domain: "workspace", intent: { kind: "set_permissions", permissions: {} } },
      { domain: "workspace", intent: { kind: "set_management_capabilities", can_control_jobs: true } },
      { domain: "workspace", intent: { kind: "set_node_id", node_id: "spoof" } },
      { domain: "workspace", intent: { kind: "revoke_authorization", reason: "spoof" } },
    ];
    for (const req of forbiddenIntents) {
      await expect(host.dispatch(req)).rejects.toThrow("forbidden");
    }

    const report = await host.close();
    expect(report.clean).toBe(true);
    expect(harness.handleStats().liveCount).toBe(0);
    await mediaProtocol.close();
  });

  test("redacts secret URLs and management errors cleanly via serializeHostError", () => {
    const secretUrl = "https://private.invalid/sub?token=SUPER_SECRET_TOKEN_777";
    const mgmtSafe = serializeHostError(new Error(`HTTP 502 fetching ${secretUrl}`), {
      domain: "routes",
      sensitive: true,
    });
    expect(mgmtSafe.message).toBe("Management operation failed.");
    expect(JSON.stringify(mgmtSafe)).not.toContain("SUPER_SECRET_TOKEN_777");
    expect(JSON.stringify(mgmtSafe)).not.toContain("502");

    const viewSafe = serializeHostError(new Error(`Failed loading ${secretUrl}`), {
      domain: "view",
    });
    expect(viewSafe.message).not.toContain("SUPER_SECRET_TOKEN_777");
    expect(viewSafe.message).toContain("[redacted-url]");
  });
});

describe("Lossless BigInt / U64String (> 2^53), ordered envelopes, arrival-order rejection, and pure UiDispatchDecision", () => {
  test("round-trips > 2^53 and u64::MAX values losslessly and rejects non-canonical / overflow U64Strings", async () => {
    const SAFE_MAX = 9007199254740991n;
    const TWO_POW_53 = 9007199254740992n;
    const TWO_POW_53_PLUS_1 = 9007199254740993n;
    const U64_MAX = 18446744073709551615n;

    expect(parseU64String("0")).toBe(0n);
    expect(parseU64String(SAFE_MAX.toString(10))).toBe(SAFE_MAX);
    expect(parseU64String(TWO_POW_53.toString(10))).toBe(TWO_POW_53);
    expect(parseU64String(TWO_POW_53_PLUS_1.toString(10))).toBe(TWO_POW_53_PLUS_1);
    expect(parseU64String(U64_MAX.toString(10))).toBe(U64_MAX);
    expect(formatU64String(U64_MAX)).toBe("18446744073709551615");
    expect(toU64BigInt(TWO_POW_53_PLUS_1)).toBe(TWO_POW_53_PLUS_1);

    for (const invalid of ["", "01", "-1", "+1", "18446744073709551616", " 1", "1 ", "1.0", "abc"]) {
      expect(() => parseU64String(invalid)).toThrow();
    }
    expect(() => toU64BigInt(-1n)).toThrow();
    expect(() => toU64BigInt(U64_MAX + 1n)).toThrow();
    expect(() => toU64BigInt(9007199254740992)).toThrow(); // Unsafe JS number > MAX_SAFE_INTEGER!

    const harness = createCoordinatorFfiHarness();
    const mediaProtocol = createMediaProtocolController({
      releaseReference: harness.bindings.releaseReference,
    });
    const batches = [];
    const host = createElectronRustHost({
      bindings: harness.bindings,
      mediaProtocol,
      cacheRoot: tempRoot,
      onSnapshotBatch: (b) => batches.push(b),
      coalesceMs: 0,
    });

    await host.connect({ mode: "openExisting", root: "/tmp/lib", workspaceId: "ws-u64" });

    // 1. Push > 2^53 envelopes on workspace stream and verify lossless canonical U64String on cursor
    const wsInst = harness.getWsInstanceId();
    harness.streams.workspace.updates.push(
      makeEnvelope(wsInst, TWO_POW_53, { ...defaultWorkspace("ws-u64"), marker: "at-2^53" }, { generation: TWO_POW_53 }),
    );
    harness.streams.workspace.updates.push(
      makeEnvelope(wsInst, TWO_POW_53_PLUS_1, { ...defaultWorkspace("ws-u64"), marker: "above-2^53" }, { generation: TWO_POW_53_PLUS_1 }),
    );
    await flushMicrotasks();

    const wsCursor = host.getSnapshot("workspace", "default");
    expect(wsCursor.instanceId).toBe(wsInst);
    expect(wsCursor.revision).toBe("9007199254740993");
    expect(wsCursor.generation).toBe("9007199254740993");
    expect(JSON.parse(wsCursor.payloadJson).marker).toBe("above-2^53");

    // 2. Arrival-order rejection: late older revision 2^53 (< 2^53 + 1) MUST be dropped!
    harness.streams.workspace.updates.push(
      makeEnvelope(wsInst, TWO_POW_53, { ...defaultWorkspace("ws-u64"), marker: "stale-drop" }),
    );
    // Wrong instanceId MUST ALSO be dropped even with u64::MAX revision!
    harness.streams.workspace.updates.push(
      makeEnvelope("foreign-ws-inst", U64_MAX, { ...defaultWorkspace("ws-u64"), marker: "foreign-drop" }),
    );
    await flushMicrotasks();
    expect(JSON.parse(host.getSnapshot("workspace", "default").payloadJson).marker).toBe("above-2^53");

    // 3. u64::MAX revision accepted losslessly!
    harness.streams.workspace.updates.push(
      makeEnvelope(wsInst, U64_MAX, { ...defaultWorkspace("ws-u64"), marker: "at-u64-max" }, { generation: U64_MAX }),
    );
    await flushMicrotasks();
    expect(host.getSnapshot("workspace", "default").revision).toBe("18446744073709551615");

    // 4. Thumbnail request with > 2^53 generation forwards exact canonical U64String!
    const thumbDecision = await host.requestThumbnail({
      viewportId: "vp-u64",
      generation: "18446744073709551615",
      visible: [],
      prefetch: [],
    });
    expect(thumbDecision.admission).toBe("applied");
    expect("payloadJson" in thumbDecision).toBe(false);
    const lastThumbIntent = harness.dispatchedIntents.filter((d) => d.domain === "thumbnails").at(-1);
    expect(lastThumbIntent.intent.generation).toBe("18446744073709551615");

    const report = await host.close();
    expect(report.clean).toBe(true);
    expect(harness.handleStats().liveCount).toBe(0);
    await mediaProtocol.close();
  });

  test("coalesces 200 rapid stream updates into minimal 16ms batches and calls Rust computeLayoutJson directly", async () => {
    const harness = createCoordinatorFfiHarness();
    const mediaProtocol = createMediaProtocolController({
      releaseReference: harness.bindings.releaseReference,
    });
    const batches = [];
    const host = createElectronRustHost({
      bindings: harness.bindings,
      mediaProtocol,
      cacheRoot: tempRoot,
      onSnapshotBatch: (b) => batches.push(b),
      coalesceMs: 16,
    });

    await host.connect({ mode: "openExisting", root: "/tmp/lib", workspaceId: "ws-coal" });
    batches.length = 0;

    const wsInst = harness.getWsInstanceId();
    for (let i = 2; i <= 201; i += 1) {
      harness.streams.workspace.updates.push(
        makeEnvelope(wsInst, BigInt(i), { ...defaultWorkspace("ws-coal"), tick: i }),
      );
    }
    await new Promise((r) => setTimeout(r, 45));

    expect(batches.length).toBeGreaterThanOrEqual(1);
    expect(batches.length).toBeLessThan(10);
    expect(host.getSnapshot("workspace", "default").revision).toBe("201");

    const layout = host.computeWorkspaceLayout({
      bounds: { x: 0, y: 0, width: 1280, height: 720 },
    });
    expect(layout.content_bounds).toEqual({ x: 0, y: 0, width: 1280, height: 720 });
    expect(harness.computeLayoutCalls).toEqual([{ width: 1280, height: 720, chromeJson: null }]);

    const report = await host.close();
    expect(report.clean).toBe(true);
    expect(harness.handleStats().liveCount).toBe(0);
    await mediaProtocol.close();
  });
});

describe("Real 4-tuple host-work settlement (Workspace, MediaStage, Thumbnails) + Busy/lost-receipt recovery", () => {
  test("executes real WorkspaceWork directives (audio, pause/resume, stop, drain_tab, drain_all) with 4-tuple two-phase acks live and during close()", async () => {
    const harness = createCoordinatorFfiHarness({
      includeMediaPane: true,
      requireWorkspaceCloseWork: true,
    });
    const mediaProtocol = createMediaProtocolController({
      releaseReference: harness.bindings.releaseReference,
    });
    const observedDirectives = [];
    const host = createElectronRustHost({
      bindings: harness.bindings,
      mediaProtocol,
      cacheRoot: tempRoot,
      onWorkspaceHostWork: ({ taskRef, work }) => {
        observedDirectives.push({ taskRef, kind: work.kind });
      },
      coalesceMs: 0,
    });

    await host.connect({ mode: "openExisting", root: "/tmp/lib", workspaceId: "ws-work" });
    const wsInst = harness.getWsInstanceId();

    harness.setWorkspacePendingWork([
      // Foreign instanceId directive MUST be ignored!
      {
        instance_id: "wrong-ws-instance",
        session_id: "workspace",
        generation: "1",
        task_id: "99999",
        work: { kind: "apply_audio_state", pane_id: "pane-media-1", volume: 0.1, effective_muted: true },
      },
      {
        instance_id: wsInst,
        session_id: "workspace",
        generation: "9007199254740993",
        task_id: "9007199254740994",
        work: { kind: "apply_audio_state", pane_id: "pane-media-1", volume: 0.65, effective_muted: false },
      },
      {
        instance_id: wsInst,
        session_id: "workspace",
        generation: "9007199254740993",
        task_id: "9007199254740995",
        work: { kind: "mute_audio_pane", pane_id: "pane-media-1" },
      },
      {
        instance_id: wsInst,
        session_id: "workspace",
        generation: "9007199254740993",
        task_id: "9007199254740996",
        work: { kind: "resume_media_pane", pane_id: "pane-media-1" },
      },
      {
        instance_id: wsInst,
        session_id: "workspace",
        generation: "9007199254740993",
        task_id: "9007199254740997",
        work: { kind: "pause_media_pane", pane_id: "pane-media-1" },
      },
      {
        instance_id: wsInst,
        session_id: "workspace",
        generation: "9007199254740993",
        task_id: "9007199254740998",
        work: { kind: "drain_tab_resources", tab_id: "tab-1", media_pane_ids: ["pane-media-1"] },
      },
    ]);
    await waitUntil(() => harness.ackedWorkspaceWork.length >= 4 && observedDirectives.length >= 5);

    // Foreign directive never executed; ONLY the 4 concrete host directives are settled & acked;
    // coordinator-owned `drain_tab_resources` runs host cleanup + reconcilePanes WITHOUT fabricating `tab_drained`!
    expect(observedDirectives.map((d) => d.kind)).toEqual([
      "apply_audio_state",
      "mute_audio_pane",
      "resume_media_pane",
      "pause_media_pane",
      "drain_tab_resources",
    ]);
    expect(harness.completedWorkspaceWork[0].taskRef).toEqual({
      instanceId: wsInst,
      sessionId: "workspace",
      generation: 9007199254740993n,
      taskId: 9007199254740994n,
    });
    expect(
      harness.completedWorkspaceWork.some(
        (w) => w.reply.kind === "tab_drained" || w.reply.kind === "all_sessions_drained",
      ),
    ).toBe(false);
    expect(harness.ackedWorkspaceWork.map((t) => t.taskId)).toEqual([
      9007199254740994n,
      9007199254740995n,
      9007199254740996n,
      9007199254740997n,
    ]);

    // Close executes concrete `stop_audio_track` + runs cleanup for `drain_all_sessions`
    // WITHOUT fabricating `all_sessions_drained`!
    const report = await host.close();
    expect(report.clean).toBe(true);
    expect(
      harness.completedWorkspaceWork.some(
        (w) => w.reply.kind === "all_sessions_drained" || w.reply.kind === "tab_drained",
      ),
    ).toBe(false);
    expect(
      harness.completedWorkspaceWork.some(
        (w) => w.reply.kind === "directive_completed" && w.reply.directive_kind === "stop_audio_track",
      ),
    ).toBe(true);
    expect(harness.ackedWorkspaceWork.some((t) => t.taskId === 9007199254741000n)).toBe(true);
    expect(harness.ackedWorkspaceWork.some((t) => t.taskId === 9007199254740999n)).toBe(false);
    expect(harness.handleStats().liveCount).toBe(0);
    await mediaProtocol.close();
  });

  test("MediaStage auto-restores persisted binding, streams via activeMediaForInstance using TroveMediaSession generation, and settles 5-phase close directives with 4-tuple acks", async () => {
    const harness = createCoordinatorFfiHarness({
      includeMediaPane: true,
      mediaPosMs: 5_000,
      mediaSessionGeneration: 77n,
      requireMediaCloseWork: true,
    });
    const mediaProtocol = createMediaProtocolController({
      releaseReference: harness.bindings.releaseReference,
    });
    const host = createElectronRustHost({
      bindings: harness.bindings,
      mediaProtocol,
      cacheRoot: tempRoot,
      coalesceMs: 0,
    });

    await host.connect({ mode: "openExisting", root: "/tmp/lib", workspaceId: "ws-media" });
    await flushMicrotasks(16);

    // Persisted workspace media pane triggered automatic RestoreTarget(5000ms) with canonical query_generation: "0"
    const restoreCall = harness.dispatchedIntents.find(
      (d) => d.domain === "mediaStage" && d.intent.kind === "restore_target",
    );
    expect(restoreCall).toBeDefined();
    expect(restoreCall.intent.position_ms).toBe(5_000);
    expect(restoreCall.intent.target.query_generation).toBe("0");

    // Stream URL bound via activeMediaForInstance and reads using TroveMediaSession generation (77n, NOT UI gen 1n)!
    const stageCursor = host.getSnapshot("mediaStage", "pane-media-1");
    expect(stageCursor.mediaStream?.url?.startsWith("trove-media://media/")).toBe(true);
    const resp = await mediaProtocol.handleRequest(
      new Request(stageCursor.mediaStream.url, { headers: { Range: "bytes=0-15" } }),
    );
    expect(resp.status).toBe(206);
    const bytes = new Uint8Array(await resp.arrayBuffer());
    expect(bytes.byteLength).toBe(16);
    expect(harness.activeMediaReads[0].generation).toBe(77n);

    // Live retire_native_media directive with > 2^53 generation settles losslessly!
    const mInst = harness.mediaStates.get("pane-media-1").instanceId;
    harness.setMediaPendingWork("pane-media-1", [
      {
        instance_id: mInst,
        session_id: "pane-media-1",
        generation: "9007199254740993",
        task_id: "9007199254740995",
        work: { kind: "retire_native_media", generation: "9007199254740993" },
      },
    ]);
    await flushMicrotasks(16);
    expect(harness.completedMediaWork[0].reply).toEqual({
      kind: "native_media_retired",
      generation: "9007199254740993",
    });
    expect(harness.ackedMediaWork[0].taskRef.taskId).toBe(9007199254740995n);

    // Close triggers stop_audio + release_surfaces + await_backend_close 5-phase drain and settles cleanly!
    const report = await host.close();
    expect(report.clean).toBe(true);
    expect(harness.completedMediaWork.map((w) => w.reply.kind)).toEqual([
      "native_media_retired",
      "audio_stopped",
      "surfaces_released",
      "backend_closed",
    ]);
    expect(harness.ackedMediaWork.map((a) => a.taskRef.taskId)).toEqual([
      9007199254740995n,
      9007199254741001n,
      9007199254741002n,
      9007199254741003n,
    ]);
    expect(harness.handleStats().liveCount).toBe(0);
    await mediaProtocol.close();
  });

  test("Thumbnail host work: decodes -> trove-media://thumb -> two-phase evict/release with acknowledgeThumbnailBatch & work.cancel abort", async () => {
    const harness = createCoordinatorFfiHarness({ requireThumbnailCloseWork: true });
    const mediaProtocol = createMediaProtocolController({
      releaseReference: harness.bindings.releaseReference,
    });
    let cancelledSignal = null;
    const decodeWait = createSignal();

    const host = createElectronRustHost({
      bindings: harness.bindings,
      mediaProtocol,
      cacheRoot: tempRoot,
      thumbnailDecoder: async ({ request, signal }) => {
        if (request.key.file_hash === "h-cancel") {
          signal.addEventListener("abort", () => {
            cancelledSignal = signal.reason;
          });
          await decodeWait.promise;
        }
        return { bytes: new Uint8Array([1, 2, 3, 4]), contentType: "image/webp" };
      },
      coalesceMs: 0,
    });

    await host.connect({ mode: "openExisting", root: "/tmp/lib", workspaceId: "ws-thumbs" });
    const thumbInst = harness.getThumbInstanceId();
    const thumbKey = {
      file_hash: "h-thumb-1",
      derivation_kind: "image_preview",
      pixel_tier: "small",
    };

    // 1. Decode thumbnail with > 2^53 generation & task_id
    harness.setThumbPendingWork([
      {
        instance_id: thumbInst,
        session_id: "thumbnails",
        generation: "9007199254740993",
        task_id: "9007199254740994",
        work: {
          kind: "decode_thumbnail",
          viewport_id: "vp-1",
          generation: "9007199254740993",
          priority: "visible",
          request: { key: thumbKey, file_id: "f-1", expected_size: 4096 },
        },
      },
    ]);
    await flushMicrotasks(20);

    expect(harness.completedThumbnailWork[0].reply.kind).toBe("decoded");
    expect(harness.completedThumbnailWork[0].reply.generation).toBe("9007199254740993");
    expect(harness.completedThumbnailWork[0].reply.cache_bytes).toBe(4);
    const thumbCursor = host.getSnapshot("thumbnails", "default");
    const thumbUrl = thumbCursor.thumbnailUrls["h-thumb-1:image_preview:small"];
    expect(thumbUrl.startsWith("trove-media://thumb/")).toBe(true);
    expect((await mediaProtocol.handleRequest(new Request(thumbUrl))).status).toBe(200);

    // 2. Evict cache entry -> removes from mediaProtocol + two-phase acknowledgeThumbnailBatch!
    harness.setThumbPendingWork([
      {
        instance_id: thumbInst,
        session_id: "thumbnails",
        generation: "1",
        task_id: "9007199254740995",
        work: { kind: "evict_cache_entry", key: thumbKey },
      },
    ]);
    await flushMicrotasks(20);
    expect((await mediaProtocol.handleRequest(new Request(thumbUrl))).status).toBe(404);
    expect(harness.ackedThumbnailBatches[0][0].taskId).toBe(9007199254740995n);

    // 3. Cancel fact aborts in-flight decode cleanly
    harness.setThumbPendingWork([
      {
        instance_id: thumbInst,
        session_id: "thumbnails",
        generation: "1",
        task_id: "9007199254740996",
        work: {
          kind: "decode_thumbnail",
          viewport_id: "vp-1",
          generation: "1",
          priority: "visible",
          request: {
            key: { file_hash: "h-cancel", derivation_kind: "image_preview", pixel_tier: "small" },
            file_id: "f-cancel",
            expected_size: 4096,
          },
        },
      },
    ]);
    await flushMicrotasks(12);
    harness.streams.thumbnails.facts.push({
      cursor: 1n,
      kind: "work.cancel",
      json: JSON.stringify({ task_id: "9007199254740996" }),
    });
    await flushMicrotasks(12);
    expect(cancelledSignal).toBe("thumbnail_cancelled");
    decodeWait.resolve();

    // 4. Close settles release_lease via acknowledgeThumbnailBatch!
    const report = await host.close();
    expect(report.clean).toBe(true);
    expect(
      harness.ackedThumbnailBatches.some((batch) =>
        batch.some((t) => t.taskId === 9007199254741010n),
      ),
    ).toBe(true);
    expect(harness.handleStats().liveCount).toBe(0);
    await mediaProtocol.close();
  });

  test("reconciles Busy and lost-receipt complete errors via reconcileWorkspaceWork/workspaceWorkDisposition", async () => {
    let completeAttempt = 0;
    const harness = createCoordinatorFfiHarness({
      onCompleteWorkspaceWork: async (taskRef) => {
        completeAttempt += 1;
        if (completeAttempt === 1) {
          // Simulate Busy on first attempt -> host reconciles and retries!
          return makeDecisionJson(taskRef.instanceId, 1n, { admission: "busy" });
        }
        if (completeAttempt === 2) {
          // Simulate lost-receipt error after Rust already accepted the work!
          harness.pushWorkspaceUnacked(taskRef);
          throw new Error("simulated lost receipt");
        }
        return undefined;
      },
    });
    const mediaProtocol = createMediaProtocolController({
      releaseReference: harness.bindings.releaseReference,
    });
    const host = createElectronRustHost({
      bindings: harness.bindings,
      mediaProtocol,
      cacheRoot: tempRoot,
      coalesceMs: 0,
    });

    await host.connect({ mode: "openExisting", root: "/tmp/lib", workspaceId: "ws-busy" });
    harness.setWorkspacePendingWork([
      {
        instance_id: harness.getWsInstanceId(),
        session_id: "workspace",
        generation: "1",
        task_id: "42",
        work: { kind: "mute_audio_pane", pane_id: "pane-media-1" },
      },
    ]);
    await flushMicrotasks(24);

    expect(completeAttempt).toBe(2);
    expect(harness.ackedWorkspaceWork).toHaveLength(1);
    expect(harness.ackedWorkspaceWork[0].taskId).toBe(42n);

    const report = await host.close();
    expect(report.clean).toBe(true);
    expect(harness.handleStats().liveCount).toBe(0);
    await mediaProtocol.close();
  });
});

describe("Rust Connect Management ONLY (Unix UDS & Paired HTTPS) + IPC Parity + UiRowFrame + ViewEditor + LibraryCloseReport", () => {
  test("wires openPortableManagementUnix and openPortableManagementPairedLibrary unwrapping UiSnapshotEnvelope from statesJson() and fails closed in local mode", async () => {
    const harness = createCoordinatorFfiHarness();
    const mediaProtocol = createMediaProtocolController({
      releaseReference: harness.bindings.releaseReference,
    });
    const host = createElectronRustHost({
      bindings: harness.bindings,
      mediaProtocol,
      cacheRoot: tempRoot,
      coalesceMs: 0,
    });

    // 1. Local standalone mode has NO management backend -> fails closed!
    await host.connect({ mode: "openExisting", root: "/tmp/lib", workspaceId: "ws-local" });
    expect(host.getCapabilities().portableManagementAttached).toBe(false);
    await expect(
      host.dispatch({ domain: "routes", intent: { kind: "refresh_routes" } }),
    ).rejects.toThrow("standalone local mode");
    await host.disconnect();

    // 2. Daemon mode with managementSock attaches openPortableManagementUnix
    await host.connect({
      mode: "daemon",
      platformSock: "/tmp/platform.sock",
      managementSock: "/tmp/mgmt.sock",
      workspaceId: "ws-daemon",
      nodeId: "node-1",
    });
    expect(host.getCapabilities().portableManagementAttached).toBe(true);
    expect(harness.portableMgmtCalls[0]).toEqual({
      kind: "unix",
      managementSock: "/tmp/mgmt.sock",
      workspaceId: "ws-daemon",
    });

    const routeDecision = await host.dispatch({
      domain: "routes",
      intent: { kind: "refresh_routes" },
    });
    expect(routeDecision.admission).toBe("applied");
    expect("payloadJson" in routeDecision).toBe(false);
    await flushMicrotasks(12);
    expect(host.getSnapshot("routes", "default").instanceId).toBe(harness.getPortableInstanceId());
    expect(JSON.parse(host.getSnapshot("routes", "default").payloadJson).last_intent).toEqual({
      kind: "refresh_routes",
    });

    // 3. Attach primary paired management -> openPortableManagementPaired
    await host.attachPrimaryPairedManagement({
      managementToken: "tok-primary",
      workspaceId: "ws-daemon",
    });
    expect(harness.portableMgmtCalls[1]).toEqual({
      kind: "paired",
      managementToken: "tok-primary",
      workspaceId: "ws-daemon",
    });

    // 4. Attach separate paired management library -> openPortableManagementPairedLibrary with isolated cache dir!
    const pairedRes = await host.attachPairedManagement({
      nodeId: "nas-node-1",
      platformSock: "/tmp/nas-platform.sock",
      workspaceId: "ws-nas",
      managementToken: "tok-nas",
    });
    expect(pairedRes.portableManagementAttached).toBe(true);
    expect(pairedRes.nodeId).toBe("nas-node-1");
    expect(harness.portableMgmtCalls[2].kind).toBe("pairedLibrary");
    expect(harness.portableMgmtCalls[2].managementNodeId).toBe("nas-node-1");

    const report = await host.close();
    expect(report.clean).toBe(true);
    expect(harness.handleStats().liveCount).toBe(0);
    await mediaProtocol.close();
  });

  test("forwards UI-presented UiRowActionTarget, supports UiRowFrame deltas, coordinator IPC parity, ViewEditor auto-reconcile & close cursor, observer hooks, and LibraryCloseReport validation", async () => {
    const harness = createCoordinatorFfiHarness({
      includeMediaPane: true,
      editorPendingSaveAs: { command_id: "cmd-sa-1", awaiting_reconcile: true },
    });
    const mediaProtocol = createMediaProtocolController({
      releaseReference: harness.bindings.releaseReference,
    });
    const batches = [];
    const observerEvents = [];
    const host = createElectronRustHost({
      bindings: harness.bindings,
      mediaProtocol,
      cacheRoot: tempRoot,
      onSnapshotBatch: (b) => batches.push(b),
      coalesceMs: 0,
      observer: {
        beforeConnect: (cfg) => observerEvents.push(`beforeConnect:${cfg.workspaceId}`),
        onCoordinatorOpen: async () => observerEvents.push("onCoordinatorOpen"),
        beforeCoordinatorClose: async () => observerEvents.push("beforeCoordinatorClose"),
        onUiClose: (key) => observerEvents.push(`onUiClose:${key}`),
      },
    });

    await host.connect({ mode: "openExisting", root: "/tmp/lib", workspaceId: "ws-parity" });
    expect(observerEvents).toEqual(["beforeConnect:ws-parity", "onCoordinatorOpen"]);

    // 1. UiRowFrame contiguous delta over observeViewRows with > 2^53 baseRevision
    const viewStream = harness.streams.views.get("pane-view-1");
    const vState = harness.viewStates.get("pane-view-1");
    const row2 = { row_id: "row-2", title: "Second Row" };
    vState.rev = 2n;
    viewStream.push({
      sessionId: "vs-1",
      base: 1n,
      snapshot: makeEnvelope(vState.instanceId, 2n, { ...vState.snap, rows: [] }),
      lists: [
        {
          column: null,
          beforeCount: 1,
          afterCount: 2,
          runs: [
            { start: 0, count: 1, json: null },
            { start: null, count: 1, json: JSON.stringify([row2]) },
          ],
        },
      ],
    });
    await flushMicrotasks(12);
    const patchedBatch = batches
      .flatMap((b) => b.updates)
      .find((u) => u.domain === "view" && u.rowPatch);
    expect(patchedBatch?.rowPatch?.baseRevision).toBe("1");
    expect(JSON.parse(host.getSnapshot("view", "vs-1").payloadJson).rows.map((r) => r.row_id)).toEqual([
      "row-1",
      "row-2",
    ]);

    // 2. dispatchViewRowAction forwards UI-presented target verbatim!
    const actionDec = await host.dispatchViewRowAction({
      paneId: "vs-1",
      rowId: "row-1",
      actionKey: "work.rate",
      commandId: "cmd-rate-1",
      payloadJson: JSON.stringify({ stars: 5 }),
      target: {
        rowId: "row-1",
        itemId: "item-ui-1",
        workId: "work-ui-1",
        bindingJson: '{"binding_id":"bind-ui-1"}',
      },
    });
    expect(actionDec.admission).toBe("applied");
    expect("payloadJson" in actionDec).toBe(false);
    expect(harness.rowActionCalls[0].target).toEqual({
      rowId: "row-1",
      itemId: "item-ui-1",
      workId: "work-ui-1",
      bindingJson: '{"binding_id":"bind-ui-1"}',
    });

    // 3. Coordinator parity methods + async column prefs
    await host.openBatchView({
      paneId: "vs-1",
      batchContext: { run_command_id: "run-1", work_ids: ["work-1"] },
    });
    await host.setViewportAnchor({
      paneId: "vs-1",
      firstVisibleRowId: "row-1",
      visibleRowIds: ["row-1"],
      pixelOffset: 10,
    });
    await host.reloadViewDefinition({ paneId: "vs-1", viewId: "recent_imports" });
    expect(await host.openMediaFromView({ tabId: "tab-1", viewPaneId: "pane-view-1", target: { file_id: "f1" } })).toBe(
      "pane-media-1",
    );
    await host.openMediaSequenceFromView({
      paneId: "pane-media-1",
      viewPaneId: "vs-1",
      anchorRowId: "row-1",
    });
    expect(host.lookupWorkRatingContext({ workId: "work-1" })?.expected_version).toEqual([
      { peer_id: "9007199254740993", counter: 4 },
    ]);
    await host.reportPaneThumbnailRange({
      paneId: "vs-1",
      visibleStart: 0,
      visibleEnd: 20,
      prefetchPad: 4,
      derivationKind: "image_preview",
      pixelTier: "small",
    });
    await host.saveListColumnPreferences({
      viewKey: "recent_imports",
      prefs: { columns: [{ field_key: "work.title", width: 300 }] },
    });
    expect(await host.loadListColumnPreferences({ viewKey: "recent_imports" })).toEqual({
      columns: [{ field_key: "work.title", width: 300 }],
    });

    // 4. ViewEditor opens, auto-reconciles pending_save_as via Rust SQLite journal, and closes with monotonic null cursor!
    const edCursor = await host.openViewEditor({ existingViewId: "recent_imports" });
    expect(harness.editorOps.map((o) => o.op)).toContain("reconcile");
    expect(edCursor.sessionInstanceId).toBeGreaterThan(0);
    batches.length = 0;
    const closeEd = await host.closeViewEditor();
    expect(closeEd.closed).toBe(true);
    const nullCursor = batches
      .flatMap((b) => b.updates)
      .find((u) => u.domain === "viewEditor" && u.payloadJson === "null");
    expect(nullCursor).toBeDefined();
    expect(nullCursor.sessionInstanceId).toBeGreaterThanOrEqual(edCursor.sessionInstanceId);

    // 5. LibraryCloseReport validation catches dirty reports
    const dirtyErrors = [];
    validateLibraryCloseReport(
      "primaryLibrary",
      {
        firstError: null,
        cleanupErrors: [],
        mediaDrained: false,
        cacheClosed: true,
        clientLocalDrained: true,
        clientCleanupAcknowledged: true,
        hostClosed: true,
      },
      dirtyErrors,
    );
    expect(dirtyErrors.length).toBeGreaterThan(0);

    const report = await host.close();
    expect(report.clean).toBe(true);
    expect(observerEvents).toEqual([
      "beforeConnect:ws-parity",
      "onCoordinatorOpen",
      "beforeCoordinatorClose",
      "onUiClose:coordinator",
      "onUiClose:app",
    ]);
    expect(harness.handleStats().liveCount).toBe(0);
    await mediaProtocol.close();
  });

  test("surfaces dirty primary LibraryCloseReport as clean: false", async () => {
    const harness = createCoordinatorFfiHarness({
      primaryCloseReport: {
        firstError: { variant: "Io", message: "flush failed" },
        cleanupErrors: [],
        mediaDrained: true,
        cacheClosed: false,
        clientLocalDrained: true,
        clientCleanupAcknowledged: true,
        hostClosed: true,
      },
    });
    const mediaProtocol = createMediaProtocolController({
      releaseReference: harness.bindings.releaseReference,
    });
    const host = createElectronRustHost({
      bindings: harness.bindings,
      mediaProtocol,
      cacheRoot: tempRoot,
    });
    await host.connect({ mode: "openExisting", root: "/tmp/lib", workspaceId: "ws-dirty" });
    const report = await host.close();
    expect(report.clean).toBe(false);
    expect(report.errors.some((e) => e.includes("cacheClosed"))).toBe(true);
    expect(harness.handleStats().liveCount).toBe(0);
    await mediaProtocol.close();
  });
});

describe("Pi-Review RF-Electron fixes: P0-01, P1-01, P1-05, P1-07, P1-10, P1-12", () => {
  test("P0-01: two paired libraries sharing the same workspace_id, platformSock, and nodeId resolve distinct SQLite DB filenames and never cross-hydrate", async () => {
    const harness = createCoordinatorFfiHarness();
    const mediaProtocol = createMediaProtocolController({
      releaseReference: harness.bindings.releaseReference,
    });
    const host = createElectronRustHost({
      bindings: harness.bindings,
      mediaProtocol,
      cacheRoot: tempRoot,
      coalesceMs: 0,
    });

    const connA = await host.connect({
      mode: "daemon",
      platformSock: "/tmp/shared-platform.sock",
      workspaceId: "ws-shared",
      nodeId: "electron-main",
      location: { tag: "Pair", pairingId: "pair-alpha" },
    });
    await host.disconnect();

    const connB = await host.connect({
      mode: "daemon",
      platformSock: "/tmp/shared-platform.sock",
      workspaceId: "ws-shared",
      nodeId: "electron-main",
      location: { tag: "Pair", pairingId: "pair-beta" },
    });

    const stateBase = resolveLibraryStateBaseDir(tempRoot);
    expect(connA.canonicalScope).toMatch(/^scope:v1:[0-9a-f]{32}$/);
    expect(connB.canonicalScope).toMatch(/^scope:v1:[0-9a-f]{32}$/);
    expect(connA.canonicalScope).not.toBe(connB.canonicalScope);
    expect(connA.clientStateDbPath).not.toBe(connB.clientStateDbPath);
    expect(path.dirname(connA.clientStateDbPath)).toBe(stateBase);
    expect(path.dirname(connB.clientStateDbPath)).toBe(stateBase);
    expect(path.basename(connA.clientStateDbPath)).not.toBe(path.basename(connB.clientStateDbPath));
    expect(harness.fromLibraryCalls).toHaveLength(2);
    expect(harness.fromLibraryCalls[0].commandStorePath).toBe(connA.clientStateDbPath);
    expect(harness.fromLibraryCalls[1].commandStorePath).toBe(connB.clientStateDbPath);
    expect(harness.fromLibraryCalls[0].commandStorePath).not.toBe(
      harness.fromLibraryCalls[1].commandStorePath,
    );

    const report = await host.close();
    expect(report.clean).toBe(true);
    expect(harness.handleStats().liveCount).toBe(0);
    await mediaProtocol.close();
  });

  test("P1-01: Save-As reopen runs receipt-only reconcilePendingSaveAs (even under readOnlyCeiling) and NEVER auto-retries without explicit user retry", async () => {
    const pendingCmd = {
      command_id: "cmd-save-as-unapplied",
      new_name: "Saved Copy",
      awaiting_reconcile: true,
    };

    // 1. Read-only host: reopen still performs read-only receipt check, keeps unapplied pending entry,
    //    NEVER executes retry/create, and rejects explicit retry_pending_save_as with PERMISSION_DENIED!
    const roHarness = createCoordinatorFfiHarness({
      editorPendingSaveAs: pendingCmd,
      editorSaveAsReceiptApplied: false,
    });
    const roMedia = createMediaProtocolController({
      releaseReference: roHarness.bindings.releaseReference,
    });
    const roHost = createElectronRustHost({
      bindings: roHarness.bindings,
      mediaProtocol: roMedia,
      cacheRoot: tempRoot,
      hostPolicy: { readOnlyCeiling: true, canWriteViews: false },
      coalesceMs: 0,
    });

    await roHost.connect({ mode: "openExisting", root: "/tmp/lib", workspaceId: "ws-sa-ro" });
    const roCursor = await roHost.openViewEditor({ existingViewId: "recent_imports" });
    await flushMicrotasks(12);
    expect(roHarness.editorOps.map((o) => o.op)).toEqual(["reconcile"]);
    const roSnap = JSON.parse(roHost.getSnapshot("viewEditor", "default").payloadJson);
    expect(roSnap.pending_save_as?.command_id).toBe("cmd-save-as-unapplied");
    expect(roSnap.retried).toBeUndefined();
    expect(roCursor).not.toBeNull();

    await expect(
      roHost.dispatch({ domain: "viewEditor", intent: { kind: "retry_pending_save_as" } }),
    ).rejects.toThrow(/Cannot retry pending Save-As/);
    await expect(roHost.retryPendingSaveAs()).rejects.toThrow(/Cannot retry pending Save-As/);
    expect(roHarness.editorOps.map((o) => o.op)).toEqual(["reconcile"]);

    const roReport = await roHost.close();
    expect(roReport.clean).toBe(true);
    await roMedia.close();

    // 2. Writable host: reopen checks receipt ONLY (leaves unapplied entry pending),
    //    and ONLY explicit user `{ kind: "retry_pending_save_as" }` triggers retryPendingSaveAs()!
    const rwHarness = createCoordinatorFfiHarness({
      editorPendingSaveAs: pendingCmd,
      editorSaveAsReceiptApplied: false,
    });
    const rwMedia = createMediaProtocolController({
      releaseReference: rwHarness.bindings.releaseReference,
    });
    const rwHost = createElectronRustHost({
      bindings: rwHarness.bindings,
      mediaProtocol: rwMedia,
      cacheRoot: tempRoot,
      coalesceMs: 0,
    });

    await rwHost.connect({ mode: "openExisting", root: "/tmp/lib", workspaceId: "ws-sa-rw" });
    await rwHost.openViewEditor({ existingViewId: "recent_imports" });
    await flushMicrotasks(12);
    expect(rwHarness.editorOps.map((o) => o.op)).toEqual(["reconcile"]);
    expect(
      JSON.parse(rwHost.getSnapshot("viewEditor", "default").payloadJson).pending_save_as
        ?.command_id,
    ).toBe("cmd-save-as-unapplied");

    // Explicit user retry now calls Rust retryPendingSaveAs()!
    const retryDec = await rwHost.dispatch({
      domain: "viewEditor",
      intent: { kind: "retry_pending_save_as" },
    });
    expect(retryDec.admission).toBe("applied");
    await flushMicrotasks(12);
    expect(rwHarness.editorOps.map((o) => o.op)).toEqual(["reconcile", "retry"]);
    expect(JSON.parse(rwHost.getSnapshot("viewEditor", "default").payloadJson).pending_save_as).toBeNull();

    const rwReport = await rwHost.close();
    expect(rwReport.clean).toBe(true);
    expect(rwHarness.handleStats().liveCount).toBe(0);
    await rwMedia.close();
  });

  test("P1-05: never swallows cleanup or reconciliation errors during drain_tab_resources and never fabricates tab_drained", async () => {
    let failReconcile = false;
    const harness = createCoordinatorFfiHarness({
      includeMediaPane: true,
      onReconcilePanes: async () => {
        if (failReconcile) {
          throw new Error("simulated reconcilePanes failure");
        }
      },
    });
    const baseMediaProtocol = createMediaProtocolController({
      releaseReference: harness.bindings.releaseReference,
    });
    const failingMediaProtocol = {
      ...baseMediaProtocol,
      unregisterPane: async (paneId) => {
        if (paneId === "pane-media-1" && failReconcile) {
          throw new Error("simulated unregisterPane cleanup failure");
        }
        return baseMediaProtocol.unregisterPane(paneId);
      },
    };
    const hostErrors = [];
    const host = createElectronRustHost({
      bindings: harness.bindings,
      mediaProtocol: failingMediaProtocol,
      cacheRoot: tempRoot,
      onHostError: (err) => hostErrors.push(err),
      coalesceMs: 0,
    });

    await host.connect({ mode: "openExisting", root: "/tmp/lib", workspaceId: "ws-drain-err" });
    failReconcile = true;

    harness.setWorkspacePendingWork([
      {
        instance_id: harness.getWsInstanceId(),
        session_id: "workspace",
        generation: "1",
        task_id: "7001",
        work: { kind: "drain_tab_resources", tab_id: "tab-1", media_pane_ids: ["pane-media-1"] },
      },
    ]);
    await waitUntil(() => hostErrors.length >= 1);

    expect(hostErrors[0].code).toBe("WORKSPACE_DRAIN_FAILED");
    expect(hostErrors[0].message).toContain("simulated unregisterPane cleanup failure");
    expect(hostErrors[0].message).toContain("simulated reconcilePanes failure");
    // Host MUST NEVER fabricate tab_drained or call completeWorkspaceWork for drain_tab_resources!
    expect(harness.completedWorkspaceWork).toHaveLength(0);
    expect(harness.ackedWorkspaceWork).toHaveLength(0);

    failReconcile = false;
    const report = await host.close();
    expect(report.clean).toBe(false);
    expect(report.errors.some((e) => e.includes("simulated unregisterPane cleanup failure"))).toBe(true);
    expect(harness.handleStats().liveCount).toBe(0);
    await baseMediaProtocol.close();
  });

  test("P1-07: passes lossless BigInt expectedMediaGeneration to activeMediaForInstance and clears stale streams on generation transition", async () => {
    const harness = createCoordinatorFfiHarness({
      includeMediaPane: true,
      mediaPosMs: 0,
      mediaSessionGeneration: 55n,
    });
    const mediaProtocol = createMediaProtocolController({
      releaseReference: harness.bindings.releaseReference,
    });
    const host = createElectronRustHost({
      bindings: harness.bindings,
      mediaProtocol,
      cacheRoot: tempRoot,
      coalesceMs: 0,
    });

    await host.connect({ mode: "openExisting", root: "/tmp/lib", workspaceId: "ws-media-gen" });
    await flushMicrotasks(16);

    const mState = harness.mediaStates.get("pane-media-1");
    expect(harness.activeMediaLookupCalls[0]).toEqual({
      paneId: "pane-media-1",
      expectedInstanceId: mState.instanceId,
      expectedMediaGeneration: 1n,
    });
    const firstCursor = host.getSnapshot("mediaStage", "pane-media-1");
    expect(firstCursor.mediaStream?.mediaGeneration).toBe("1");
    const firstUrl = firstCursor.mediaStream.url;

    // Transition to a > 2^53 UI generation while active_media_generation lags -> stale URL MUST revoke immediately!
    const BIG_GEN = 9007199254740993n;
    mState.rev += 1n;
    mState.snap = {
      ...mState.snap,
      media_generation: BIG_GEN.toString(10),
      active_media_generation: "1",
    };
    harness.streams.mediaStages
      .get("pane-media-1")
      .updates.push(makeEnvelope(mState.instanceId, mState.rev, mState.snap, { generation: BIG_GEN }));
    await flushMicrotasks(16);

    expect(host.getSnapshot("mediaStage", "pane-media-1").mediaStream).toBeNull();
    expect((await mediaProtocol.handleRequest(new Request(firstUrl))).status).toBe(404);

    // Once active_media_generation catches up to BIG_GEN -> activeMediaForInstance called with 9007199254740993n!
    mState.rev += 1n;
    mState.snap = {
      ...mState.snap,
      media_generation: BIG_GEN.toString(10),
      active_media_generation: BIG_GEN.toString(10),
    };
    harness.streams.mediaStages
      .get("pane-media-1")
      .updates.push(makeEnvelope(mState.instanceId, mState.rev, mState.snap, { generation: BIG_GEN }));
    await flushMicrotasks(16);

    expect(harness.activeMediaLookupCalls.at(-1)).toEqual({
      paneId: "pane-media-1",
      expectedInstanceId: mState.instanceId,
      expectedMediaGeneration: BIG_GEN,
    });
    expect(host.getSnapshot("mediaStage", "pane-media-1").mediaStream?.mediaGeneration).toBe(
      "9007199254740993",
    );

    const report = await host.close();
    expect(report.clean).toBe(true);
    expect(harness.handleStats().liveCount).toBe(0);
    await mediaProtocol.close();
  });

  test("P1-10: parses and acknowledges retained management cancellations using full 4-tuple UiTaskRef (> 2^53 safe)", async () => {
    const taskRefLive = {
      instanceId: "mgmt-inst-1",
      sessionId: "routes",
      generation: 9007199254740993n,
      taskId: 18446744073709551615n,
    };
    const taskRefRetainedOnClose = {
      instanceId: "mgmt-inst-1",
      sessionId: "subscriptions",
      generation: 9007199254740994n,
      taskId: 9007199254740995n,
    };
    const harness = createCoordinatorFfiHarness({
      initialRetainedManagementTasks: [taskRefLive, taskRefRetainedOnClose],
    });
    const mediaProtocol = createMediaProtocolController({
      releaseReference: harness.bindings.releaseReference,
    });
    const host = createElectronRustHost({
      bindings: harness.bindings,
      mediaProtocol,
      cacheRoot: tempRoot,
      coalesceMs: 0,
    });

    await host.connect({
      mode: "daemon",
      platformSock: "/tmp/platform.sock",
      managementSock: "/tmp/mgmt.sock",
      workspaceId: "ws-mgmt-4tuple",
      nodeId: "node-1",
    });

    // 1. getUnsettledManagementTasks parses full 4-tuple UiTaskRef losslessly
    expect(host.getUnsettledManagementTasks()).toEqual([taskRefLive, taskRefRetainedOnClose]);

    // 2. Rejects bare numeric taskId or missing instanceId/sessionId
    expect(() => host.acknowledgeRetainedManagementCancellation(42)).toThrow();
    expect(() =>
      host.acknowledgeRetainedManagementCancellation({ taskId: 42n, generation: 1n }),
    ).toThrow(/instance_id/);

    // 3. Explicit 4-tuple ack forwards full UiTaskRef to Rust TroveUiApp
    expect(host.acknowledgeRetainedManagementCancellation(taskRefLive)).toBe(true);
    expect(harness.retainedMgmtAcks[0]).toEqual(taskRefLive);
    expect(host.getUnsettledManagementTasks()).toEqual([taskRefRetainedOnClose]);

    // 4. Teardown acknowledges remaining retained task belonging to the closed portable management instance!
    const report = await host.close();
    expect(report.clean).toBe(true);
    expect(report.unsettledTasks).toBe(0);
    expect(harness.retainedMgmtAcks[1]).toEqual(taskRefRetainedOnClose);
    expect(harness.handleStats().liveCount).toBe(0);
    await mediaProtocol.close();
  });

  test("P1-12: preserves lossless > 2^53 U64String subscription revisions and rejects numeric/non-canonical expected_revision", async () => {
    const REV_BIG = "9007199254740993";
    const REV_MAX = "18446744073709551615";
    const harness = createCoordinatorFfiHarness();
    const mediaProtocol = createMediaProtocolController({
      releaseReference: harness.bindings.releaseReference,
    });
    const host = createElectronRustHost({
      bindings: harness.bindings,
      mediaProtocol,
      cacheRoot: tempRoot,
      coalesceMs: 0,
    });

    await host.connect({
      mode: "daemon",
      platformSock: "/tmp/platform.sock",
      managementSock: "/tmp/mgmt.sock",
      workspaceId: "ws-subs-u64",
      nodeId: "node-1",
    });

    // Push management envelope with > 2^53 subscription revisions & activity durable_revision
    const mgmtInst = harness.getPortableInstanceId();
    harness.streams.portable.push(
      makeWireEnvelopeJson(mgmtInst, 2n, {
        subscriptions: {
          node_id: "node-1",
          workspace_id: "ws-subs-u64",
          groups: [
            {
              provider_id: "p1",
              entries: [
                {
                  subscription_id: "sub-1",
                  revision: REV_BIG,
                  draft_base_revision: REV_BIG,
                  server_revision: REV_MAX,
                },
              ],
            },
          ],
          closed: false,
        },
        routes: { node_id: "node-1", catalog: { generation: REV_MAX, nodes: [] }, closed: false },
        activity: {
          node_id: "node-1",
          workspace_id: "ws-subs-u64",
          jobs: [{ run_command_id: "run-1", durable_revision: REV_MAX }],
          closed: false,
        },
      }),
    );
    await flushMicrotasks(12);

    const subsSnap = JSON.parse(host.getSnapshot("subscriptions", "default").payloadJson);
    expect(subsSnap.groups[0].entries[0].revision).toBe(REV_BIG);
    expect(subsSnap.groups[0].entries[0].draft_base_revision).toBe(REV_BIG);
    expect(subsSnap.groups[0].entries[0].server_revision).toBe(REV_MAX);
    const actSnap = JSON.parse(host.getSnapshot("activity", "default").payloadJson);
    expect(actSnap.jobs[0].durable_revision).toBe(REV_MAX);

    // Valid lossless canonical U64String expected_revision passes verbatim to Rust
    await host.dispatch({
      domain: "subscriptions",
      intent: {
        kind: "update_subscription",
        command_id: "cmd-sub-1",
        provider_id: "p1",
        subscription_id: "sub-1",
        expected_revision: REV_MAX,
        config: {},
      },
    });
    const lastSubIntent = harness.dispatchedIntents.filter((d) => d.domain === "subscriptions").at(-1);
    expect(lastSubIntent.intent.expected_revision).toBe(REV_MAX);

    // Numeric or non-canonical expected_revision is strictly rejected at IPC boundary!
    for (const badRev of [123, 9007199254740992, "01", "-1", "18446744073709551616", null]) {
      await expect(
        host.dispatch({
          domain: "subscriptions",
          intent: {
            kind: "run_now",
            request_id: "req-bad",
            subscription_id: "sub-1",
            expected_revision: badRev,
            defer: false,
          },
        }),
      ).rejects.toThrow(/canonical U64String expected_revision/);
    }

    const report = await host.close();
    expect(report.clean).toBe(true);
    expect(harness.handleStats().liveCount).toBe(0);
    await mediaProtocol.close();
  });
});
