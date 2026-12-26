import { afterEach, beforeEach, describe, expect, test } from "bun:test";
import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";

import {
  loadElectronBindings,
  resolveBindingsPaths,
  validateBindingsModule,
} from "../electron/bindings-loader.mjs";
import { resolveLibraryPersistencePaths } from "../electron/cache-paths.mjs";
import {
  IPC_CHANNELS,
  serializeHostError,
} from "../electron/ipc-contract.mjs";
import { createMediaProtocolController } from "../electron/media-protocol.mjs";
import mainHostMod from "../electron/main.cjs";
import originTrust from "../electron/origin-trust.cjs";
import { createElectronRustHost } from "../electron/rust-host.mjs";

const { isTrustedRendererUrl, resolveRendererTarget } = originTrust;

function createSignal() {
  let resolve;
  const promise = new Promise((r) => {
    resolve = r;
  });
  return { promise, resolve };
}

function createBatchTracker() {
  const batches = [];
  const waiters = new Set();
  const onSnapshotBatch = (batch) => {
    batches.push(batch);
    for (const check of Array.from(waiters)) {
      check();
    }
  };
  const waitFor = (predicate) => {
    if (predicate(batches)) return Promise.resolve();
    return new Promise((resolve) => {
      const check = () => {
        if (predicate(batches)) {
          waiters.delete(check);
          resolve();
        }
      };
      waiters.add(check);
    });
  };
  return { batches, onSnapshotBatch, waitFor };
}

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

function createMockUniFfiStream() {
  const queue = [];
  const waiters = [];
  let closed = false;

  const stream = {
    push(item) {
      if (closed) return;
      if (waiters.length > 0) {
        waiters.shift().resolve({ value: item, done: false });
      } else {
        queue.push(item);
      }
    },
    close() {
      if (closed) return;
      closed = true;
      while (waiters.length > 0) {
        waiters.shift().resolve({ value: undefined, done: true });
      }
    },
    async cancel() {
      stream.close();
    },
    next() {
      if (queue.length > 0) {
        return Promise.resolve({ value: queue.shift(), done: false });
      }
      if (closed) {
        return Promise.resolve({ value: undefined, done: true });
      }
      return new Promise((resolve, reject) => {
        waiters.push({ resolve, reject });
      });
    },
    [Symbol.asyncIterator]() {
      return stream;
    },
  };
  return stream;
}

/**
 * Faithful mock N-API `trove_ffi` harness supporting:
 * - Strict handle acquisition & releaseReference leak checking,
 * - Read-only ceiling bootstrap ordering verification,
 * - Unified `TroveUiPortableManagement` (`openPortableManagementWithTransport` & R3 host-claim `openPortableManagement`),
 * - Unified `TroveUiCoordinatorHandle` (`openCoordinator`) & `TroveUiCommandJournal` (`attachStoragePort` / `openCommandJournalWithPort`),
 * - Real `TroveUiMediaStage` host work directives (`retire_native_media`, `stop_audio`,
 *   `release_surfaces`, `await_backend_close`) including multi-phase close barrier,
 * - Real `TroveUiThumbnails` host work (`decode_thumbnail`, `release_lease`, `evict_cache_entry`),
 * - Canonical Rust `ExportedSaveAsLedgerWire` (`{ version, library_identity, workspace_id, entries }`),
 * - Configurable `LibraryCloseReport` dirty scenarios,
 * - Configurable `bindWorkspace` failures and slow async R3 `claimReadyJson()` claim gates.
 */
function createMockFfiHarness(options = {}) {
  const {
    libraryIdentity = "lib:v1:mock-identity-0001",
    primaryCloseReport = {
      capture: null,
      firstError: null,
      cleanupErrors: [],
      mediaDrained: true,
      cacheClosed: true,
      clientLocalDrained: true,
      clientCleanupAcknowledged: true,
      hostClosed: true,
    },
    auxCloseReport = {
      capture: null,
      firstError: null,
      cleanupErrors: [],
      mediaDrained: true,
      cacheClosed: true,
      clientLocalDrained: true,
      clientCleanupAcknowledged: true,
      hostClosed: null,
    },
    rejectRestoreLedger = false,
    bindWorkspaceError = null,
    holdClaimReady = null,
    holdAcknowledgeCancelled = null,
    onRevokeAuthorization = null,
    requireMediaStageCloseWork = true,
    enableCoordinator = false,
    workRatingContexts = {},
  } = options;

  const liveHandles = new Set();
  const eventsLog = [];
  const connectCalls = [];
  const fromLibraryCalls = [];
  const openWorkspaceCalls = [];
  const observedReadAtGenerations = [];
  const sessions = {};
  let totalAcquired = 0;
  let totalReleased = 0;
  let nextTaskId = 1;

  function acquire(obj, label) {
    obj.__label = label;
    liveHandles.add(obj);
    totalAcquired += 1;
    return obj;
  }

  function releaseReference(obj) {
    if (!obj) return;
    if (!liveHandles.has(obj)) {
      throw new Error(`Double or untracked releaseReference on ${obj.__label ?? "unknown"}`);
    }
    liveHandles.delete(obj);
    totalReleased += 1;
  }

  function makeMediaHandle(itemId, sizeBytes, payloadFill = 0x42, mediaSessionGen = 1n) {
    const data = new Uint8Array(sizeBytes).fill(payloadFill);
    return acquire(
      {
        info() {
          return {
            itemId,
            entryId: `entry-${itemId}`,
            displayName: `${itemId}.mp4`,
            file: {
              hash: `sha256-${itemId}`,
              size: BigInt(sizeBytes),
              mediaType: "video/mp4",
            },
          };
        },
        media() {
          return acquire(
            {
              snapshot() {
                return { generation: mediaSessionGen, source: { size: BigInt(sizeBytes) } };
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
              readAt(gen, offsetBig, length) {
                observedReadAtGenerations.push(gen);
                if (gen !== mediaSessionGen) {
                  const err = new Error("media generation or backend request is stale");
                  err.variant = "Stale";
                  throw err;
                }
                const offset = Number(offsetBig);
                const task = acquire(
                  {
                    cancel() {},
                    async wait() {
                      const slice = data.slice(offset, Math.min(sizeBytes, offset + length));
                      return acquire(
                        {
                          generation: () => gen,
                          length: () => slice.byteLength,
                          copyBytes: () => new Uint8Array(slice),
                        },
                        "TroveMediaBuffer",
                      );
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
      `TroveLibraryMedia(${itemId})`,
    );
  }

  function makeGenericSession(name, initialJson, hooks = {}) {
    let revision = 1n;
    let generation = 1n;
    let currentJson = initialJson;
    const statesStream = createMockUniFfiStream();
    const factsStream = createMockUniFfiStream();
    let closed = false;

    const session = acquire(
      {
        snapshot() {
          return { revision, generation, json: currentJson };
        },
        states() {
          return statesStream;
        },
        facts() {
          return factsStream;
        },
        async dispatchJson(intentJson) {
          if (closed) throw new Error(`${name} is closed`);
          const intent = JSON.parse(intentJson);
          revision += 1n;
          if (hooks.onDispatch) {
            const next = await hooks.onDispatch(intent, {
              revision,
              generation,
              setRevision: (r) => {
                revision = r;
              },
              setGeneration: (g) => {
                generation = g;
              },
              emitFact: (fact) => factsStream.push(fact),
              emitState: (json, gen = generation, rev = revision) => {
                currentJson = json;
                statesStream.push({ revision: rev, generation: gen, json });
              },
            });
            if (typeof next === "string") {
              currentJson = next;
            }
          } else {
            currentJson = JSON.stringify({ domain: name, lastIntent: intent, rev: Number(revision) });
          }
          return { revision, generation, json: currentJson };
        },
        async close() {
          if (hooks.onClose) {
            const customReport = await hooks.onClose({
              emitFact: (fact) => factsStream.push(fact),
              emitState: (json) => {
                revision += 1n;
                currentJson = json;
                statesStream.push({ revision, generation, json });
              },
            });
            closed = true;
            statesStream.close();
            factsStream.close();
            eventsLog.push(`close:${name}`);
            return customReport;
          }
          closed = true;
          statesStream.close();
          factsStream.close();
          eventsLog.push(`close:${name}`);
          return { clean: true, errors: [] };
        },
        __pushState(nextJson, nextGen = generation, explicitRev = null) {
          revision = explicitRev !== null ? BigInt(explicitRev) : revision + 1n;
          generation = BigInt(nextGen);
          currentJson = nextJson;
          statesStream.push({ revision, generation, json: currentJson });
        },
        __pushFact(fact) {
          factsStream.push(fact);
        },
        ...hooks.extraMethods,
      },
      name,
    );
    sessions[name] = session;
    return session;
  }

  function makePortableManagementSession(label, nodeId, workspaceId, transportCallback = null, explicitKind = null) {
    const kind = explicitKind ?? (transportCallback ? transportCallback.transportKind() : "host_claim");
    const dispatched = { subscriptions: [], routes: [], activity: [] };
    const queues = { subscriptions: [], routes: [], activity: [] };
    const streams = {
      subscriptions: createMockUniFfiStream(),
      routes: createMockUniFfiStream(),
      activity: createMockUniFfiStream(),
    };
    const statesStream = createMockUniFfiStream();
    const origStatesCancel = statesStream.cancel.bind(statesStream);
    statesStream.cancel = () => {
      eventsLog.push(`cancel:portableManagement:states(${label})`);
      origStatesCancel();
    };
    const completed = { subscriptions: [], routes: [], activity: [] };
    const cancelled = { subscriptions: [], routes: [], activity: [] };
    const activityAcked = [];
    let revoked = false;
    const state = {
      node_id: nodeId,
      workspace_id: workspaceId,
      route_generation: 1,
      subscriptions: { groups: [], loading_groups: false, can_manage: true },
      routes: { pools: [], nodes: [], can_manage: true },
      activity: { jobs: [], can_control_jobs: true },
      closed: false,
    };
    const snapshotJson = () => JSON.stringify(state);

    const queueWork = (domain, work) => {
      const id = nextTaskId++;
      queues[domain].push({ task_id: id, work });
      streams[domain].push(
        JSON.stringify({
          kind: "update",
          events: [{ event: "added", meta: { status: "queued", task: { task_id: id } } }],
        }),
      );
      return id;
    };

    const mgmt = acquire(
      {
        snapshotJson,
        statesJson: () => statesStream,
        transportKind: () => kind,
        pendingUpdatesJson: (domain) => streams[domain],
        pendingMetaJson: (domain) => JSON.stringify({ domain, queued: queues[domain].length }),
        revokeAuthorization() {
          revoked = true;
          eventsLog.push(`revokeAuthorization:portableManagement(${label})`);
          if (typeof onRevokeAuthorization === "function") onRevokeAuthorization(label);
        },
        async dispatchSubscriptionsJson(intentJson) {
          const intent = JSON.parse(intentJson);
          dispatched.subscriptions.push(intent);
          if (transportCallback) {
            const respRaw = await transportCallback.executeJson(
              JSON.stringify({ domain: "subscription", work: intent }),
              null,
            );
            const resp = JSON.parse(respRaw);
            state.subscriptions = {
              ...state.subscriptions,
              groups: [{ provider_id: "portable.provider" }],
              last_reply: resp,
            };
          } else {
            queueWork("subscriptions", { kind: "list_provider_groups" });
          }
          return snapshotJson();
        },
        async dispatchRoutesJson(intentJson) {
          const intent = JSON.parse(intentJson);
          dispatched.routes.push(intent);
          if (transportCallback) {
            const respRaw = await transportCallback.executeJson(
              JSON.stringify({ domain: "route", work: intent }),
              null,
            );
            const resp = JSON.parse(respRaw);
            state.routes = {
              ...state.routes,
              pools: [{ id: "portable-pool-1" }],
              last_reply: resp,
            };
          } else if (intent.kind === "subscribe_route_feed" || intent.type === "SubscribeFeed") {
            queueWork("routes", { kind: "subscribe_route_feed", secret_feed_url: intent.url });
          } else if (intent.kind === "import_route_feed" || intent.type === "ImportFeed") {
            queueWork("routes", { kind: "import_route_feed", secret_import_payload: intent.payload });
          } else {
            queueWork("routes", { kind: intent.kind ?? "load_routes" });
          }
          return snapshotJson();
        },
        async dispatchActivityJson(intentJson) {
          const intent = JSON.parse(intentJson);
          dispatched.activity.push(intent);
          if (transportCallback) {
            const respRaw = await transportCallback.executeJson(
              JSON.stringify({ domain: "activity", work: intent }),
              null,
            );
            const resp = JSON.parse(respRaw);
            state.activity = {
              ...state.activity,
              jobs: [{ run_command_id: "job-1", phase: "Running" }],
              last_reply: resp,
            };
          } else if (intent.kind === "watch_job_progress") {
            queueWork("activity", { kind: "start_watch_job_progress", run_command_id: intent.run_command_id ?? "run-1" });
          } else {
            queueWork("activity", { kind: intent.kind ?? "list_jobs" });
          }
          return snapshotJson();
        },
        async claimReadyJson(domain) {
          if (typeof holdClaimReady === "function") {
            await holdClaimReady(domain);
          }
          const claimed = queues[domain].splice(0, queues[domain].length);
          return JSON.stringify(claimed);
        },
        async completeWorkJson(domain, taskId, replyJson) {
          completed[domain].push({ taskId: Number(taskId), reply: JSON.parse(replyJson) });
          return snapshotJson();
        },
        async acknowledgeCancelledBatch(domain, taskIds) {
          const nums = taskIds.map((id) => Number(id));
          if (typeof holdAcknowledgeCancelled === "function") {
            await holdAcknowledgeCancelled(domain, nums);
          }
          cancelled[domain].push(...nums);
          return nums.length;
        },
        acknowledgeActivityBatch(taskIds) {
          const nums = taskIds.map((id) => Number(id));
          activityAcked.push(...nums);
          return nums.length;
        },
        async close() {
          state.closed = true;
          statesStream.close();
          for (const s of Object.values(streams)) s.close();
          eventsLog.push(`close:TroveUiPortableManagement(${label})`);
          return { clean: true, errors: [] };
        },
        __pushAsyncState(patch) {
          if (patch.subscriptions) state.subscriptions = { ...state.subscriptions, ...patch.subscriptions };
          if (patch.routes) state.routes = { ...state.routes, ...patch.routes };
          if (patch.activity) state.activity = { ...state.activity, ...patch.activity };
          if (patch.route_generation !== undefined) state.route_generation = patch.route_generation;
          statesStream.push(snapshotJson());
        },
        __dispatched: dispatched,
        __getState: () => ({ completed, cancelled, activityAcked, revoked, kind }),
      },
      `TroveUiPortableManagement(${label})`,
    );
    sessions.portableManagement = mgmt;
    return mgmt;
  }

  function makeStorageBackedCommandJournal(port) {
    const preparedTickets = new Map();
    const sameKey = (a, b) =>
      a.workspace_id === b.workspace_id && (a.source_item_id ?? null) === (b.source_item_id ?? null);
    const loadSaveAsEnvelope = (libId) => {
      const raw = port.load("save_as_ledger", libId);
      if (!raw) {
        return { raw: null, env: { version: 1, library_identity: libId, entries: [] } };
      }
      return { raw, env: JSON.parse(raw) };
    };

    return acquire(
      {
        loadOrdinaryJson(wsId) {
          const raw = port.load("ordinary_commands", wsId);
          return raw ?? "[]";
        },
        recordOrdinaryPendingJson(entryJson) {
          const entry = JSON.parse(entryJson);
          eventsLog.push(`journal:recordOrdinary:${entry.command_id}`);
          const list = JSON.parse(port.load("ordinary_commands", entry.workspace_id) ?? "[]");
          if (list.some((e) => e.command_id === entry.command_id)) {
            throw new Error(`Conflict: duplicate command_id ${entry.command_id}`);
          }
          list.push(entry);
          port.save("ordinary_commands", entry.workspace_id, JSON.stringify(list));
        },
        markAllOrdinaryUnknownJson(wsId) {
          const list = JSON.parse(port.load("ordinary_commands", wsId) ?? "[]");
          const updated = list.map((e) => ({ ...e, status: "unknown_awaiting_reconcile" }));
          port.save("ordinary_commands", wsId, updated.length > 0 ? JSON.stringify(updated) : null);
          return JSON.stringify(updated);
        },
        removeOrdinaryCommands(wsId, commandIds) {
          eventsLog.push(`journal:removeOrdinary:${commandIds.join(",")}`);
          const set = new Set(commandIds);
          const list = JSON.parse(port.load("ordinary_commands", wsId) ?? "[]");
          const kept = list.filter((e) => !set.has(e.command_id));
          port.save("ordinary_commands", wsId, kept.length > 0 ? JSON.stringify(kept) : null);
          return list.length - kept.length;
        },
        syncFromActionSnapshotJson(wsId, snapJson) {
          eventsLog.push(`journal:syncFromActionSnapshot:${wsId}`);
          const snap = JSON.parse(snapJson);
          const list = JSON.parse(port.load("ordinary_commands", wsId) ?? "[]");
          const kept = list.filter((e) => {
            const rec = snap.commands?.[e.command_id];
            if (!rec) return true;
            const st = rec.status?.status;
            return st !== "succeeded" && st !== "failed" && st !== "reconciled";
          });
          port.save("ordinary_commands", wsId, kept.length > 0 ? JSON.stringify(kept) : null);
          return JSON.stringify(kept);
        },
        loadSaveAsLedgerJson(libId) {
          return port.load("save_as_ledger", libId);
        },
        prepareSaveAsCheckpointJson(libId, token, keyJson, cmdJson) {
          const { raw: expected, env: current } = loadSaveAsEnvelope(libId);
          const key = JSON.parse(keyJson);
          const command = JSON.parse(cmdJson);
          // Real Step 1 Rust contract: reject BOTH occupied PendingSaveAsKey AND duplicate command_id!
          if (current.entries.some((entry) => sameKey(Array.isArray(entry) ? entry[0] : entry.key, key))) {
            const err = new Error(`Conflict: occupied PendingSaveAsKey for ${key.workspace_id}`);
            err.variant = "Conflict";
            throw err;
          }
          if (current.entries.some((entry) => (Array.isArray(entry) ? entry[1] : entry.command)?.command_id === command.command_id)) {
            const err = new Error(`Conflict: duplicate Save-As command_id ${command.command_id}`);
            err.variant = "Conflict";
            throw err;
          }
          const nextEntries = [...current.entries, [key, command]];
          const next = JSON.stringify({ ...current, entries: nextEntries });
          preparedTickets.set(token, { library_identity: libId, expected, next });
          return JSON.stringify({ token, library_identity: libId, key, command });
        },
        commitSaveAsCheckpointToken(token) {
          const prepared = preparedTickets.get(token);
          if (!prepared) throw new Error(`Unknown Save-As checkpoint token ${token}`);
          preparedTickets.delete(token);
          const ok = port.compareAndSwap("save_as_ledger", prepared.library_identity, prepared.expected, prepared.next);
          if (!ok) throw new Error("Conflict: Save-As CAS mismatch");
        },
        commitSaveAsCheckpointJson(ticketJson) {
          const ticket = JSON.parse(ticketJson);
          this.commitSaveAsCheckpointToken(ticket.token);
        },
        settleSaveAsCommand(libId, workspaceId, sourceItemId, commandId) {
          eventsLog.push(`journal:settleSaveAs:${commandId}`);
          const { raw: expected, env: current } = loadSaveAsEnvelope(libId);
          const targetKey = { workspace_id: workspaceId, source_item_id: sourceItemId ?? null };
          const kept = current.entries.filter((entry) => {
            const k = Array.isArray(entry) ? entry[0] : entry.key;
            const c = Array.isArray(entry) ? entry[1] : entry.command;
            return !(sameKey(k, targetKey) && c?.command_id === commandId);
          });
          if (kept.length === current.entries.length) return false;
          const next = kept.length > 0 ? JSON.stringify({ ...current, entries: kept }) : null;
          return port.compareAndSwap("save_as_ledger", libId, expected, next);
        },
        findSaveAsByCommandIdJson(libId, commandId) {
          const { raw, env } = loadSaveAsEnvelope(libId);
          if (!raw) return null;
          const found = env.entries.find((entry) => (Array.isArray(entry) ? entry[1] : entry.command)?.command_id === commandId);
          if (!found) return null;
          return JSON.stringify(
            Array.isArray(found)
              ? { key: found[0], command: found[1] }
              : { key: found.key, command: found.command },
          );
        },
        loadColumnPreferencesJson(scopeKey) {
          return port.load("list_column_preferences", scopeKey);
        },
        saveColumnPreferencesJson(scopeKey, prefsJson) {
          port.save("list_column_preferences", scopeKey, prefsJson);
        },
      },
      "TroveUiCommandJournal",
    );
  }

  function makeCoordinatorHandle(workspaceId = "ws-coord") {
    const coordCalls = [];
    const wsStream = createMockUniFfiStream();
    const connStream = createMockUniFfiStream();
    const acStream = createMockUniFfiStream();
    const thumbsStream = createMockUniFfiStream();
    const thumbsPendingStream = createMockUniFfiStream();
    const viewStreams = new Map();
    const mediaStreams = new Map();
    const inspStreams = new Map();
    const activeViewPanes = new Set();
    const activeMediaPanes = new Set();
    const activeInspectorPanes = new Set();
    const mediaStates = new Map();

    let wsState = {
      workspace_id: workspaceId,
      active_tab_id: "tab-1",
      active_fixed_entry: null,
      focused_pane_id: "pane-1",
      active_audio_pane_id: null,
      icon_only_tabs: [],
      normal_tabs: ["tab-1"],
      unpinned_tabs: [],
      fixed_bottom: [],
      tabs: {
        "tab-1": {
          tab_id: "tab-1",
          title: "Recent",
          pin_state: "normal",
          kind: { kind: "independent", view_id: "recent_imports" },
          root: {
            node: "leaf",
            pane_id: "pane-1",
            kind: { kind: "view", session_id: "vs-1", context: { view_id: "recent_imports", layout: "list" } },
          },
        },
      },
      closed: false,
    };
    const connState = { phase: "connected", workspace_id: workspaceId, closed: false };
    let acState = { commands: {}, active_by_entity: {}, unresolved_count: 0, closed: false };
    const thumbPendingWork = [
      {
        session_id: "coord-thumbs-sess",
        generation: 1,
        task_id: 501,
        work: {
          kind: "evict_cache_entry",
          key: { file_hash: "stale-h-coord", derivation_kind: "image_preview", pixel_tier: "small" },
        },
      },
    ];
    let thumbState = { viewport_id: "coord", generation: 1, ready_leases: [], pending_work: thumbPendingWork };

    const coord = acquire(
      {
        snapshotJson: () =>
          JSON.stringify({
            active_view_pane_ids: Array.from(activeViewPanes),
            active_media_pane_ids: Array.from(activeMediaPanes),
            active_inspector_pane_ids: Array.from(activeInspectorPanes),
            closed: false,
          }),
        workspaceSnapshotJson: () => JSON.stringify(wsState),
        workspaceStatesJson: () => wsStream,
        async dispatchWorkspaceJson(intentJson) {
          const intent = JSON.parse(intentJson);
          if (intent.kind === "close_pane" && intent.pane_id && mediaStates.has(intent.pane_id)) {
            wsState = {
              ...wsState,
              tabs: {
                "tab-1": {
                  ...wsState.tabs["tab-1"],
                  root: {
                    node: "leaf",
                    pane_id: "pane-1",
                    kind: { kind: "view", session_id: "vs-1", context: { view_id: "recent_imports", layout: "list" } },
                  },
                },
              },
            };
            wsStream.push(JSON.stringify(wsState));
          }
          return JSON.stringify(wsState);
        },
        connectionSnapshotJson: () => JSON.stringify(connState),
        connectionStatesJson: () => connStream,
        async dispatchConnectionJson() {
          return JSON.stringify(connState);
        },
        actionCenterSnapshotJson: () => JSON.stringify(acState),
        actionCenterStatesJson: () => acStream,
        async dispatchActionJson(intentJson) {
          const intent = JSON.parse(intentJson);
          const cid = intent.command_id ?? intent.new_command_id ?? "cmd-coord";
          acState = {
            ...acState,
            commands: { ...acState.commands, [cid]: { command_id: cid, status: { status: "pending" } } },
          };
          acStream.push(JSON.stringify(acState));
          return JSON.stringify(acState);
        },
        thumbnailsSnapshotJson: () => JSON.stringify(thumbState),
        thumbnailsStatesJson: () => thumbsStream,
        thumbnailsPendingWorkJson: () => JSON.stringify(thumbPendingWork),
        thumbnailsPendingUpdatesJson: () => thumbsPendingStream,
        async completeThumbnailWorkJson(taskRef, _replyJson) {
          if (taskRef.sessionId !== "coord-thumbs-sess") {
            throw new Error(`Cross-session thumbnail complete: got ${taskRef.sessionId}`);
          }
          const idx = thumbPendingWork.findIndex((w) => BigInt(w.task_id) === BigInt(taskRef.taskId));
          if (idx !== -1) thumbPendingWork.splice(idx, 1);
          thumbState = { ...thumbState, generation: thumbState.generation + 1, pending_work: [...thumbPendingWork] };
          return JSON.stringify(thumbState);
        },
        acknowledgeThumbnailBatch(tasks) {
          for (const t of tasks) {
            if (t.sessionId !== "coord-thumbs-sess") {
              throw new Error(`Cross-session thumbnail ack: got ${t.sessionId}`);
            }
          }
          coordCalls.push({ op: "acknowledge_thumbnail_batch", count: tasks.length, sessionIds: tasks.map((t) => t.sessionId) });
          return tasks.length;
        },
        viewSnapshotJson: (paneId) =>
          JSON.stringify({ session_id: "vs-1", pane_id: paneId, view_id: "recent_imports", phase: { phase: "ready" }, rows: [] }),
        viewStatesJson: (paneId) => {
          if (!viewStreams.has(paneId)) viewStreams.set(paneId, createMockUniFfiStream());
          return viewStreams.get(paneId);
        },
        async dispatchViewJson(paneId) {
          return JSON.stringify({ session_id: "vs-1", pane_id: paneId, phase: { phase: "ready" }, rows: [] });
        },
        mediaStageSnapshotJson: (paneId) =>
          JSON.stringify(mediaStates.get(paneId) ?? { pane_id: paneId, phase: { phase: "empty" }, current_target: null }),
        mediaStageStatesJson: (paneId) => {
          if (!mediaStreams.has(paneId)) mediaStreams.set(paneId, createMockUniFfiStream());
          return mediaStreams.get(paneId);
        },
        async dispatchMediaStageJson(paneId) {
          return JSON.stringify(mediaStates.get(paneId) ?? { pane_id: paneId });
        },
        mediaStagePendingWorkJson: () => "[]",
        async completeMediaStageWorkJson(paneId) {
          return JSON.stringify(mediaStates.get(paneId) ?? { pane_id: paneId });
        },
        acknowledgeMediaStageWork: () => true,
        inspectorSnapshotJson: () => JSON.stringify({ phase: { phase: "empty" }, target: null }),
        inspectorStatesJson: (paneId) => {
          if (!inspStreams.has(paneId)) inspStreams.set(paneId, createMockUniFfiStream());
          return inspStreams.get(paneId);
        },
        async dispatchInspectorJson() {
          return JSON.stringify({ phase: { phase: "empty" }, target: null });
        },
        async reconcilePanesJson() {
          coordCalls.push({ op: "reconcile_panes" });
          const desiredViews = new Set();
          const desiredMedia = new Set();
          const walk = (node) => {
            if (!node) return;
            if (node.node === "leaf") {
              if (node.kind?.kind === "view") desiredViews.add(node.pane_id);
              else if (node.kind?.kind === "media") desiredMedia.add(node.pane_id);
            } else {
              walk(node.first);
              walk(node.second);
            }
          };
          for (const tab of Object.values(wsState.tabs)) walk(tab.root);
          const spawnedViews = [...desiredViews].filter((id) => !activeViewPanes.has(id));
          const retiredViews = [...activeViewPanes].filter((id) => !desiredViews.has(id));
          const spawnedMedia = [...desiredMedia].filter((id) => !activeMediaPanes.has(id));
          const retiredMedia = [...activeMediaPanes].filter((id) => !desiredMedia.has(id));
          const spawnedInsp = [...desiredViews].filter((id) => !activeInspectorPanes.has(id));
          const retiredInsp = [...activeInspectorPanes].filter((id) => !desiredViews.has(id));
          for (const id of spawnedViews) activeViewPanes.add(id);
          for (const id of retiredViews) activeViewPanes.delete(id);
          for (const id of spawnedMedia) activeMediaPanes.add(id);
          for (const id of retiredMedia) activeMediaPanes.delete(id);
          for (const id of spawnedInsp) activeInspectorPanes.add(id);
          for (const id of retiredInsp) activeInspectorPanes.delete(id);
          return JSON.stringify({
            spawned_view_panes: spawnedViews,
            spawned_media_panes: spawnedMedia,
            spawned_inspector_panes: spawnedInsp,
            retired_view_panes: retiredViews,
            retired_media_panes: retiredMedia,
            retired_inspector_panes: retiredInsp,
            retirement_errors: [],
          });
        },
        async openMediaFromViewJson(tabId, viewPaneId, targetJson) {
          const target = JSON.parse(targetJson);
          const mediaPaneId = `media-${viewPaneId}`;
          coordCalls.push({ op: "open_media_from_view", tabId, viewPaneId, target });
          mediaStates.set(mediaPaneId, {
            pane_id: mediaPaneId,
            phase: { phase: "ready" },
            current_target: target,
            effective_muted: false,
            audio_owner: true,
          });
          wsState = {
            ...wsState,
            tabs: {
              "tab-1": {
                ...wsState.tabs["tab-1"],
                root: {
                  node: "split",
                  split_id: "sp-m",
                  axis: "horizontal",
                  ratio: 0.5,
                  first: wsState.tabs["tab-1"].root,
                  second: { node: "leaf", pane_id: mediaPaneId, kind: { kind: "media", position_ms: 0 } },
                },
              },
            },
          };
          return mediaPaneId;
        },
        ["resolve_work_rating_context_json"](workId) {
          coordCalls.push({ op: "rating_context", workId });
          const hit = workRatingContexts[workId];
          return hit ? JSON.stringify(hit) : null;
        },
        async reportPaneThumbnailRange(paneId, start, end, pad, derivJson, tierJson) {
          coordCalls.push({
            op: "report_pane_thumbnail_range",
            paneId,
            start,
            end,
            pad,
            derivationKind: JSON.parse(derivJson),
            pixelTier: JSON.parse(tierJson),
          });
        },
        async close() {
          wsStream.close();
          connStream.close();
          acStream.close();
          thumbsStream.close();
          thumbsPendingStream.close();
          for (const s of viewStreams.values()) s.close();
          for (const s of mediaStreams.values()) s.close();
          for (const s of inspStreams.values()) s.close();
          eventsLog.push("close:TroveUiCoordinatorHandle");
          return { clean: true, errors: [] };
        },
        __calls: coordCalls,
        __pushActionState(nextAc) {
          acState = nextAc;
          acStream.push(JSON.stringify(acState));
        },
      },
      "TroveUiCoordinatorHandle",
    );
    sessions.coordinator = coord;
    return coord;
  }

  class TroveMediaBuffer {
    copyBytes() {
      return new Uint8Array(0);
    }
  }

  let daemonCallCount = 0;

  const TroveLibrary = {
    async connectDaemon(platformSock, managementSock, workspaceId, fileGrantToken, mediaCacheRoot, location) {
      daemonCallCount += 1;
      const isPrimary = daemonCallCount === 1;
      connectCalls.push({
        kind: "connectDaemon",
        platformSock,
        managementSock,
        workspaceId,
        fileGrantToken,
        mediaCacheRoot,
        location,
      });
      eventsLog.push(`TroveLibrary.connectDaemon:${mediaCacheRoot}`);
      return acquire(
        {
          async close() {
            eventsLog.push(`close:TroveLibrary(daemon:${workspaceId})`);
            return isPrimary ? primaryCloseReport : auxCloseReport;
          },
        },
        `TroveLibrary(daemon:${workspaceId}:${daemonCallCount})`,
      );
    },
    async openExisting(root, workspaceId, location) {
      connectCalls.push({ kind: "openExisting", root, workspaceId, location });
      eventsLog.push(`TroveLibrary.openExisting:${root}`);
      return acquire(
        {
          async close() {
            eventsLog.push(`close:TroveLibrary(openExisting:${workspaceId})`);
            return primaryCloseReport;
          },
        },
        `TroveLibrary(openExisting:${workspaceId})`,
      );
    },
    async initializeLocal(root, workspaceId) {
      connectCalls.push({ kind: "initializeLocal", root, workspaceId });
      eventsLog.push(`TroveLibrary.initializeLocal:${root}`);
      return acquire(
        {
          async close() {
            eventsLog.push(`close:TroveLibrary(initializeLocal:${workspaceId})`);
            return primaryCloseReport;
          },
        },
        `TroveLibrary(initializeLocal:${workspaceId})`,
      );
    },
  };

  const TroveUiApp = {
    fromLibrary(_library, nodeId, commandStorePath) {
      let readOnlyCeiling = false;
      let canWriteViews = true;
      let workspaceId = connectCalls.at(-1)?.workspaceId ?? "ws-main";
      let ledgerEntries = [];
      let attachedPort = null;
      fromLibraryCalls.push({ nodeId, commandStorePath });
      eventsLog.push(`TroveUiApp.fromLibrary:${nodeId}`);

      return acquire(
        {
          commandStorePath,
          saveAsLibraryIdentity() {
            return libraryIdentity;
          },
          attachStoragePort(port) {
            attachedPort = port;
            eventsLog.push("attachStoragePort");
          },
          openCommandJournal(_storePath) {
            if (!attachedPort) throw new Error("attachStoragePort must be called before openCommandJournal(null)");
            eventsLog.push("openCommandJournal");
            return makeStorageBackedCommandJournal(attachedPort);
          },
          openCommandJournalWithPort(port) {
            if (attachedPort !== port) throw new Error("The independent handle must share the app's CAS port");
            eventsLog.push("openCommandJournalWithPort");
            return makeStorageBackedCommandJournal(port);
          },
          loadListColumnPreferencesJson(scopeKey) {
            return attachedPort ? attachedPort.load("list_column_preferences", scopeKey) : null;
          },
          saveListColumnPreferencesJson(scopeKey, prefsJson) {
            if (!attachedPort) throw new Error("storage port not attached");
            attachedPort.save("list_column_preferences", scopeKey, prefsJson);
          },
          ...(enableCoordinator
            ? {
                openCoordinator(_persistedJson, _storePath) {
                  eventsLog.push("open:coordinator");
                  return makeCoordinatorHandle(workspaceId);
                },
              }
            : {}),
          async setReadOnlyCeiling(flag) {
            readOnlyCeiling = Boolean(flag);
            eventsLog.push(`setReadOnlyCeiling:${readOnlyCeiling}`);
            return this.targetStatusJson();
          },
          async setWriteAuthorization(flag) {
            canWriteViews = Boolean(flag);
            eventsLog.push(`setWriteAuthorization:${canWriteViews}`);
            return this.targetStatusJson();
          },
          async setManagementAuthorization(localMgmt, remoteMgmt, mgmtNodeId) {
            eventsLog.push(`setManagementAuthorization:${localMgmt}:${remoteMgmt}:${mgmtNodeId}`);
            return this.targetStatusJson();
          },
          targetStatusJson() {
            return JSON.stringify({
              library_node_id: nodeId,
              workspace_id: workspaceId,
              read_only_ceiling: readOnlyCeiling,
              can_write_views: canWriteViews && !readOnlyCeiling,
            });
          },
          restorePendingSaveAsLedgerJson(ledgerJson) {
            eventsLog.push("restorePendingSaveAsLedgerJson");
            const wire = JSON.parse(ledgerJson);
            if (
              rejectRestoreLedger ||
              wire.version !== 1 ||
              wire.library_identity !== libraryIdentity ||
              wire.workspace_id !== workspaceId
            ) {
              const err = new Error(
                "pending save-as ledger belongs to a different library or workspace",
              );
              err.variant = "PermissionDenied";
              throw err;
            }
            ledgerEntries = Array.isArray(wire.entries) ? wire.entries : [];
          },
          exportPendingSaveAsLedgerJson() {
            return JSON.stringify({
              version: 1,
              library_identity: libraryIdentity,
              workspace_id: workspaceId,
              entries: ledgerEntries,
            });
          },
          openWorkspaceWithStore(persistedJson, storePath) {
            openWorkspaceCalls.push({ persistedJson, storePath });
            eventsLog.push("open:workspace");
            return makeGenericSession(
              "workspace",
              JSON.stringify({ panes: [], restored: persistedJson ?? null }),
            );
          },
          openInspector() {
            eventsLog.push("open:inspector");
            return makeGenericSession("inspector", JSON.stringify({ selected: [] }));
          },
          openActionCenter() {
            eventsLog.push("open:actionCenter");
            return makeGenericSession("actionCenter", JSON.stringify({ queue: [] }));
          },
          openConnection() {
            eventsLog.push("open:connection");
            return makeGenericSession("connection", JSON.stringify({ phase: "ready" }));
          },
          openThumbnails() {
            eventsLog.push("open:thumbnails");
            const pendingWork = [];
            const settledReplies = [];
            const settledReplyListeners = new Set();
            const readyLeases = new Map();
            let rev = 1n;

            return makeGenericSession(
              "thumbnails",
              JSON.stringify({ ready_leases: [], pending_work: [] }),
              {
                onDispatch(intent, ctx) {
                  if (intent.kind === "set_viewport" && Array.isArray(intent.visible)) {
                    for (const req of intent.visible) {
                      const tid = nextTaskId++;
                      pendingWork.push({
                        task_id: tid,
                        work: {
                          kind: "decode_thumbnail",
                          viewport_id: intent.viewport_id,
                          generation: intent.generation ?? 1,
                          priority: "visible",
                          request: req,
                        },
                      });
                    }
                    ctx.emitFact({ kind: "work.decode_thumbnail", json: "{}" });
                  } else if (intent.kind === "invalidate_hashes") {
                    for (const [k, lease] of Array.from(readyLeases.entries())) {
                      if (intent.file_hashes.includes(lease.key.file_hash)) {
                        readyLeases.delete(k);
                        pendingWork.push({
                          task_id: nextTaskId++,
                          work: { kind: "release_lease", lease_id: lease.lease_id, key: lease.key },
                        });
                        pendingWork.push({
                          task_id: nextTaskId++,
                          work: { kind: "evict_cache_entry", key: lease.key },
                        });
                      }
                    }
                    ctx.emitFact({ kind: "work.evict_cache_entry", json: "{}" });
                  }
                  return JSON.stringify({
                    ready_leases: Array.from(readyLeases.values()),
                    pending_work: pendingWork,
                  });
                },
                extraMethods: {
                  pendingWorkJson: () => JSON.stringify(pendingWork),
                  async completeWorkJson(taskId, replyJson) {
                    const tid = Number(taskId);
                    const idx = pendingWork.findIndex((w) => w.task_id === tid);
                    if (idx !== -1) pendingWork.splice(idx, 1);
                    const reply = JSON.parse(replyJson);
                    settledReplies.push({ taskId: tid, reply });
                    for (const listener of Array.from(settledReplyListeners)) {
                      listener();
                    }
                    if (reply.kind === "decoded") {
                      const keyId = `${reply.key.file_hash}:${reply.key.derivation_kind}:${reply.key.pixel_tier}`;
                      readyLeases.set(keyId, {
                        lease_id: reply.lease_id,
                        key: reply.key,
                        decoded_bytes: reply.decoded_bytes,
                      });
                    }
                    rev += 1n;
                    return {
                      revision: rev,
                      generation: 1n,
                      json: JSON.stringify({
                        ready_leases: Array.from(readyLeases.values()),
                        pending_work: pendingWork,
                      }),
                    };
                  },
                  __getSettledReplies: () => settledReplies,
                  __waitForSettledReply: (predicate) => {
                    if (predicate(settledReplies)) return Promise.resolve();
                    return new Promise((resolve) => {
                      const check = () => {
                        if (predicate(settledReplies)) {
                          settledReplyListeners.delete(check);
                          resolve();
                        }
                      };
                      settledReplyListeners.add(check);
                    });
                  },
                },
              },
            );
          },
          openPortableManagementUnix(managementSock, wsId) {
            eventsLog.push(`openPortableManagementUnix:${managementSock}:${wsId}`);
            return makePortableManagementSession(`unix_native:${wsId}`, nodeId, wsId, null, "unix_uds");
          },
          async openPortableManagementPairedLibrary(mgmtNodeId, _pairedLib, _mgmtToken, wsId) {
            eventsLog.push(`openPortableManagementPairedLibrary:${mgmtNodeId}:${wsId}`);
            return makePortableManagementSession(`paired_native:${mgmtNodeId}`, mgmtNodeId, wsId, null, "https_connect");
          },
          openPortableManagement(mgmtNodeId) {
            eventsLog.push(`openPortableManagement:${mgmtNodeId ?? nodeId}`);
            return makePortableManagementSession(`host_claim:${workspaceId}`, mgmtNodeId ?? nodeId, workspaceId, null);
          },
          openPortableManagementWithTransport(mgmtNodeId, callback) {
            const kind = callback.transportKind();
            eventsLog.push(`openPortableManagementWithTransport:${kind}:${mgmtNodeId ?? nodeId}`);
            return makePortableManagementSession(`${kind}:${workspaceId}`, mgmtNodeId ?? nodeId, workspaceId, callback);
          },
          async openViewEditor(existingViewId, canPublishMounts) {
            eventsLog.push(`open:viewEditor:${existingViewId ?? "new"}:${canPublishMounts}`);
            return makeGenericSession(
              "viewEditor",
              JSON.stringify({ phase: "editing", existingViewId }),
              {
                onDispatch(intent) {
                  if (intent.type === "SaveAs") {
                    ledgerEntries = [
                      {
                        key: { workspace_id: workspaceId, source_item_id: existingViewId },
                        command: {
                          command_id: intent.commandId,
                          source_item_id: existingViewId,
                          target_name: intent.name,
                          awaiting_reconcile: true,
                        },
                        seq: 1,
                      },
                    ];
                    return JSON.stringify({ phase: "saving", pending: intent.commandId });
                  }
                  if (intent.type === "FinishSaveAs") {
                    ledgerEntries = [];
                    return JSON.stringify({ phase: "saved" });
                  }
                  return JSON.stringify({ phase: "editing", intent });
                },
              },
            );
          },
          async openView(paneId, viewId) {
            eventsLog.push(`open:view:${paneId}:${viewId}`);
            return makeGenericSession(
              `view:${paneId}`,
              JSON.stringify({ paneId, viewId, rows: [] }),
            );
          },
          openMediaStage(paneId) {
            eventsLog.push(`open:mediaStage:${paneId}`);
            let activeMediaConfig = null;
            let pendingOpen = null;
            let uiGen = 0;
            let stageRev = 1n;
            const pendingWork = [];
            const completedWorkReplies = [];
            const closeStepWaiters = new Set();

            const notifyCloseStep = () => {
              for (const fn of Array.from(closeStepWaiters)) {
                fn();
              }
            };

            const waitForWorkDrain = async (expectedKind) => {
              while (pendingWork.some((w) => w.work.kind === expectedKind)) {
                await new Promise((resolve) => {
                  const check = () => {
                    if (!pendingWork.some((w) => w.work.kind === expectedKind)) {
                      closeStepWaiters.delete(check);
                      resolve();
                    }
                  };
                  closeStepWaiters.add(check);
                });
              }
            };

            return makeGenericSession(
              `mediaStage:${paneId}`,
              JSON.stringify({
                pane_id: paneId,
                media_generation: 0,
                active_media_generation: null,
                current_target: null,
              }),
              {
                onDispatch(intent, ctx) {
                  stageRev = ctx.revision;
                  if (intent.type === "OpenItem") {
                    const prevGen = uiGen;
                    uiGen = intent.uiMediaGen ?? uiGen + 1;
                    // Real MediaStage emits RetireNativeMedia + StopAudio when switching from active media!
                    if (activeMediaConfig && intent.requireRetire) {
                      pendingOpen = {
                        itemId: intent.itemId,
                        sizeBytes: intent.sizeBytes ?? 8192,
                        fill: intent.fill ?? 0x55,
                        uiGen,
                        mediaSessionGen: BigInt(intent.mediaSessionGen ?? 1),
                      };
                      pendingWork.push({
                        task_id: nextTaskId++,
                        work: { kind: "stop_audio", pane_id: paneId, media_generation: uiGen },
                      });
                      pendingWork.push({
                        task_id: nextTaskId++,
                        work: { kind: "retire_native_media", pane_id: paneId, generation: prevGen },
                      });
                      ctx.emitFact({ kind: "work.retire_native_media", json: JSON.stringify({ generation: prevGen }) });
                      return JSON.stringify({
                        pane_id: paneId,
                        media_generation: uiGen,
                        // Rust keeps the outgoing handle until retirement, but hides its generation.
                        active_media_generation: null,
                        current_target: { item_id: intent.itemId },
                        pending_work: pendingWork,
                      });
                    }
                    activeMediaConfig = {
                      itemId: intent.itemId,
                      sizeBytes: intent.sizeBytes ?? 8192,
                      fill: intent.fill ?? 0x55,
                      uiGen,
                      // Notice: TroveMediaSession starts at generation 1 even when UI active_media_generation is 42!
                      mediaSessionGen: BigInt(intent.mediaSessionGen ?? 1),
                    };
                    ctx.setGeneration(BigInt(uiGen));
                    return JSON.stringify({
                      pane_id: paneId,
                      media_generation: uiGen,
                      active_media_generation: uiGen,
                      current_target: { item_id: intent.itemId },
                    });
                  }
                  if (intent.type === "ClearMedia") {
                    activeMediaConfig = null;
                    return JSON.stringify({
                      pane_id: paneId,
                      media_generation: uiGen,
                      active_media_generation: null,
                      current_target: null,
                    });
                  }
                  return JSON.stringify({
                    pane_id: paneId,
                    media_generation: uiGen,
                    active_media_generation: activeMediaConfig ? activeMediaConfig.uiGen : null,
                    current_target: activeMediaConfig ? { item_id: activeMediaConfig.itemId } : null,
                    position_ms: intent.positionMs ?? 0,
                  });
                },
                async onClose({ emitFact }) {
                  if (!requireMediaStageCloseWork || !activeMediaConfig) {
                    return { clean: true, errors: [] };
                  }
                  // Multi-phase close drain matching crates/trove-ffi/src/ui.rs:5678-5765!
                  for (const kind of ["stop_audio", "release_surfaces", "await_backend_close"]) {
                    const tid = nextTaskId++;
                    pendingWork.push({
                      task_id: tid,
                      work: { kind, pane_id: paneId },
                    });
                    emitFact({
                      kind: `work.${kind}`,
                      json: JSON.stringify({ task_id: tid, work: { kind, pane_id: paneId } }),
                    });
                    await waitForWorkDrain(kind);
                  }
                  return { clean: true, errors: [] };
                },
                extraMethods: {
                  bindWorkspace(_ws, _tabId) {
                    if (bindWorkspaceError) {
                      throw bindWorkspaceError;
                    }
                  },
                  activeMedia() {
                    if (!activeMediaConfig) return null;
                    return makeMediaHandle(
                      activeMediaConfig.itemId,
                      activeMediaConfig.sizeBytes,
                      activeMediaConfig.fill,
                      activeMediaConfig.mediaSessionGen,
                    );
                  },
                  pendingWorkJson: () => JSON.stringify(pendingWork),
                  async completeWorkJson(taskId, replyJson) {
                    const tid = Number(taskId);
                    const idx = pendingWork.findIndex((w) => w.task_id === tid);
                    if (idx !== -1) pendingWork.splice(idx, 1);
                    const reply = JSON.parse(replyJson);
                    completedWorkReplies.push({ taskId: tid, reply });
                    notifyCloseStep();
                    // Once both StopAudio and RetireNativeMedia complete, open pending replacement media!
                    if (pendingOpen && pendingWork.length === 0) {
                      activeMediaConfig = pendingOpen;
                      pendingOpen = null;
                    }
                    stageRev += 1n;
                    return {
                      revision: stageRev,
                      generation: BigInt(uiGen),
                      json: JSON.stringify({
                        pane_id: paneId,
                        media_generation: uiGen,
                        active_media_generation: pendingOpen ? null : activeMediaConfig?.uiGen ?? null,
                        current_target:
                          pendingOpen || activeMediaConfig
                            ? { item_id: (pendingOpen ?? activeMediaConfig).itemId }
                            : null,
                        pending_work: pendingWork,
                      }),
                    };
                  },
                  __getCompletedWorkReplies: () => completedWorkReplies,
                  __waitForCompletedWork: (predicate) => {
                    if (predicate(completedWorkReplies)) return Promise.resolve();
                    return new Promise((resolve) => {
                      const check = () => {
                        if (predicate(completedWorkReplies)) {
                          closeStepWaiters.delete(check);
                          resolve();
                        }
                      };
                      closeStepWaiters.add(check);
                    });
                  },
                },
              },
            );
          },
          async attachRemoteSyncLibrary(remoteNodeId) {
            eventsLog.push(`attachRemoteSyncLibrary:${remoteNodeId}`);
            return JSON.stringify({
              library_node_id: nodeId,
              remote_sync_configured: true,
              remote_sync_node_id: remoteNodeId,
            });
          },
          async detachRemoteSyncLibrary() {
            eventsLog.push("detachRemoteSyncLibrary");
            return this.targetStatusJson();
          },
          async close() {
            eventsLog.push("close:TroveUiApp");
            return { clean: true, errors: [] };
          },
        },
        "TroveUiApp",
      );
    },
  };

  return {
    bindings: {
      trove_ffi: { TroveLibrary, TroveUiApp, TroveMediaBuffer },
      releaseReference,
      async close() {
        eventsLog.push("close:bindings");
      },
    },
    sessions,
    eventsLog,
    connectCalls,
    fromLibraryCalls,
    openWorkspaceCalls,
    makeMediaHandle,
    observedReadAtGenerations,
    handleStats: () => ({
      totalAcquired,
      totalReleased,
      liveCount: liveHandles.size,
      liveLabels: Array.from(liveHandles).map((h) => h.__label),
    }),
  };
}

describe("P1-1: origin-trust validation for dev HTTP and packaged trove-app://", () => {
  test("validates dev loopback URLs and packaged trove-app://app/... despite WHATWG origin === 'null'", () => {
    // Confirm why custom validation is required in Node/Bun:
    expect(new URL("trove-app://app/index.html").origin).toBe("null");

    const packagedTarget = resolveRendererTarget({}, "/tmp/dist");
    expect(packagedTarget.isDevServer).toBe(false);
    expect(isTrustedRendererUrl("trove-app://app/index.html", packagedTarget)).toBe(true);
    expect(isTrustedRendererUrl("trove-app://app/assets/main.js", packagedTarget)).toBe(true);

    // Reject spoofed authorities, credentials, ports, and foreign schemes!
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

describe("bindings-loader & preload sandbox verification", () => {
  test("surfaces actionable rebuild guidance when generated bindings are missing", async () => {
    await expect(
      loadElectronBindings({ bindingsDir: path.join(tempRoot, "nonexistent") }),
    ).rejects.toThrow("python3 tools/electron-bindings.py build");
  });

  test("validates required native-file-bindings and owned-byte-bindings exports", () => {
    const harness = createMockFfiHarness();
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

  test("preload.cjs stays sandbox-safe, aligns 100% with ipc-contract, and exposes only narrow frozen API", async () => {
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
    expect("takePendingWork" in exposedApi).toBe(false);
    expect("releaseReference" in exposedApi).toBe(false);
    expect(Object.keys(exposedApi).sort()).toEqual([
      "acknowledgeClose",
      "clearPendingSaveAs",
      "closePaneSession",
      "closeViewEditor",
      "computeWorkspaceLayout",
      "connect",
      "disconnect",
      "dispatch",
      "dispatchViewRowAction",
      "getCapabilities",
      "getSnapshot",
      "listPendingSaveAs",
      "loadListColumnPreferences",
      "lookupWorkRatingContext",
      "onHostError",
      "onPrepareClose",
      "onSnapshotBatch",
      "openBatchView",
      "openMediaFromView",
      "openMediaSequenceFromView",
      "openPaneSession",
      "openViewEditor",
      "reconcilePanes",
      "reconcilePendingSaveAs",
      "recordPendingSaveAs",
      "reloadViewDefinition",
      "reportPaneThumbnailRange",
      "requestThumbnail",
      "saveListColumnPreferences",
      "setViewportAnchor",
    ]);

    // Behaviorally exercise EVERY exposed IPC method and event subscription to prove 100% alignment with IPC_CHANNELS!
    await exposedApi.connect({ mode: "openExisting", root: "/tmp/a", workspaceId: "ws" });
    await exposedApi.disconnect();
    await exposedApi.getCapabilities();
    await exposedApi.getSnapshot("workspace", "default");
    await exposedApi.dispatch({ domain: "workspace", intentJson: "{}" });
    await exposedApi.openPaneSession({ domain: "view", paneId: "p1" });
    await exposedApi.closePaneSession({ domain: "view", paneId: "p1" });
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
    await exposedApi.requestThumbnail({ viewportId: "vp", generation: 1, visible: [] });
    await exposedApi.listPendingSaveAs();
    await exposedApi.recordPendingSaveAs({ id: "sa-1" });
    await exposedApi.clearPendingSaveAs("sa-1");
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
});

describe("P0-1, P0-2, P0-3: Security boundaries (ceiling, host paths, secret-free errors)", () => {
  test("P0-1 & P0-2: rejects renderer permission fields, host persistence paths, and host-only capability intents", async () => {
    const harness = createMockFfiHarness();
    const mediaProtocol = createMediaProtocolController({
      releaseReference: harness.bindings.releaseReference,
    });
    const host = createElectronRustHost({
      bindings: harness.bindings,
      mediaProtocol,
      cacheRoot: tempRoot,
      hostPolicy: { readOnlyCeiling: true, canWriteViews: false },
    });

    // Renderer MUST NOT pass permission fields or persistence file paths to connect()!
    for (const forbidden of [
      { readOnlyCeiling: false },
      { canWriteViews: true },
      { localManagement: true },
      { remoteManagement: true },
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

    // Pre-seed trusted workspace store file on disk; host reads ONLY from that trusted file!
    const expectedLibKey = "openExisting:ws-1:node-desktop:/tmp/lib";
    const trustedPaths = resolveLibraryPersistencePaths({
      rootDir: tempRoot,
      libraryKey: expectedLibKey,
    });
    await fs.mkdir(trustedPaths.stateDir, { recursive: true });
    await fs.writeFile(trustedPaths.workspaceStorePath, '{"trusted":true}', "utf8");

    const res = await host.connect({
      mode: "openExisting",
      root: "/tmp/lib",
      workspaceId: "ws-1",
      nodeId: "node-desktop",
    });
    expect(res.readOnlyCeiling).toBe(true);

    // Verify Rust received strictly Main-Process-derived persistence paths under cacheRoot!
    expect(harness.fromLibraryCalls[0].commandStorePath).toBe(trustedPaths.commandStorePath);
    expect(harness.openWorkspaceCalls[0].storePath).toBe(trustedPaths.workspaceStorePath);
    expect(harness.openWorkspaceCalls[0].persistedJson).toBe('{"trusted":true}');

    // Verify setReadOnlyCeiling(true) was applied BEFORE opening ANY session!
    const roIdx = harness.eventsLog.indexOf("setReadOnlyCeiling:true");
    const firstOpenIdx = harness.eventsLog.findIndex((e) => e.startsWith("open:"));
    expect(roIdx).toBeGreaterThan(-1);
    expect(firstOpenIdx).toBeGreaterThan(roIdx);

    // Verify ALL host-only authorization/ceiling intents are rejected on renderer dispatch()!
    await host.openPaneSession({ domain: "view", paneId: "pane-1", viewId: "native" });
    const forbiddenIntents = [
      { domain: "view", handleId: "pane-1", intent: { kind: "set_read_only_ceiling", read_only: false } },
      { domain: "view", handleId: "pane-1", intent: { type: "SetReadOnlyCeiling", read_only: false } },
      { domain: "view", handleId: "pane-1", intent: { kind: "set_write_authorization", can_write_views: true } },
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
    expect(harness.handleStats().liveLabels).toEqual([]);
    expect(harness.handleStats().liveCount).toBe(0);
  });

  test("P0-3: management errors containing secret URLs and import payloads NEVER leak over HOST_ERROR or snapshots", async () => {
    const harness = createMockFfiHarness();
    const mediaProtocol = createMediaProtocolController({
      releaseReference: harness.bindings.releaseReference,
    });
    const hostErrors = [];
    const firstHostError = createSignal();
    const rendererBatches = [];
    const secretUrl = "https://private.invalid/sub?token=SUPER_SECRET_TOKEN_777";
    const secretPayload = "PRIVATE_IMPORT_SECRET_BLOB_888";

    const host = createElectronRustHost({
      bindings: harness.bindings,
      mediaProtocol,
      cacheRoot: tempRoot,
      onSnapshotBatch: (b) => rendererBatches.push(b),
      onHostError: (err) => {
        hostErrors.push(err);
        firstHostError.resolve(err);
      },
      coalesceMs: 0,
      managementWorkExecutor: async ({ work }) => {
        if (work.kind === "subscribe_route_feed") {
          throw new Error(`HTTP 502 while fetching ${work.secret_feed_url} with payload ${secretPayload}`);
        }
        return { ok: true };
      },
    });

    await host.connect({ mode: "openExisting", root: "/tmp/lib", workspaceId: "ws-sec" });
    await host.dispatch({
      domain: "routes",
      intent: { kind: "subscribe_route_feed", url: secretUrl },
    });
    await firstHostError.promise;

    expect(hostErrors.length).toBeGreaterThanOrEqual(1);
    const serializedErrors = JSON.stringify(hostErrors);
    const serializedBatches = JSON.stringify(rendererBatches);

    expect(serializedErrors).not.toContain(secretUrl);
    expect(serializedErrors).not.toContain("SUPER_SECRET_TOKEN_777");
    expect(serializedErrors).not.toContain(secretPayload);
    expect(serializedErrors).not.toContain("502");
    expect(hostErrors[0].code).toBe("MANAGEMENT_WORK_FAILED");
    expect(hostErrors[0].message).toBe("Management operation failed.");

    expect(serializedBatches).not.toContain(secretUrl);
    expect(serializedBatches).not.toContain("SUPER_SECRET_TOKEN_777");
    expect(serializedBatches).not.toContain(secretPayload);

    // Direct serializeHostError unit check for non-sensitive URL scrubbing too
    const redacted = serializeHostError(new Error(`Failed loading ${secretUrl}`), {
      domain: "view",
    });
    expect(redacted.message).not.toContain("SUPER_SECRET_TOKEN_777");
    expect(redacted.message).toContain("[redacted-url]");

    const report = await host.close();
    expect(report.clean).toBe(true);
    expect(harness.handleStats().liveLabels).toEqual([]);
    expect(harness.handleStats().liveCount).toBe(0);
  });
});

describe("P1-2, P1-3, P1-5, P1-6, P1-7, P1-8, P1-9, P1-11, P1-12: Parity & drain regressions", () => {
  test("P1-2 & P1-3: settles MediaStage host work on media switch & close, and reads using TroveMediaSession generation (not UI generation)", async () => {
    const harness = createMockFfiHarness({ requireMediaStageCloseWork: true });
    const mediaProtocol = createMediaProtocolController({
      releaseReference: harness.bindings.releaseReference,
    });
    const hostWorkLog = [];
    const tracker = createBatchTracker();

    const host = createElectronRustHost({
      bindings: harness.bindings,
      mediaProtocol,
      cacheRoot: tempRoot,
      onSnapshotBatch: tracker.onSnapshotBatch,
      onMediaStageHostWork: ({ work }) => {
        hostWorkLog.push(work.kind);
      },
    });

    await host.connect({ mode: "openExisting", root: "/tmp/lib", workspaceId: "ws-media" });
    await host.openPaneSession({ domain: "mediaStage", paneId: "pane-m1" });

    // Open media whose UI active_media_generation is 42 while TroveMediaSession generation is 1n (P1-3)!
    const c1 = await host.dispatch({
      domain: "mediaStage",
      handleId: "pane-m1",
      intent: { type: "OpenItem", itemId: "clip-1", sizeBytes: 4096, fill: 0xaa, uiMediaGen: 42, mediaSessionGen: 1 },
    });
    expect(c1.mediaStream?.url.startsWith("trove-media://media/")).toBe(true);

    // Reading bytes MUST succeed using TroveMediaSession generation 1n (NOT UI generation 42n)!
    const r1 = await mediaProtocol.handleRequest(
      new Request(c1.mediaStream.url, { headers: { Range: "bytes=0-15" } }),
    );
    expect(r1.status).toBe(206);
    expect(harness.observedReadAtGenerations).toEqual([1n]);

    // Media switch emitting StopAudio + RetireNativeMedia MUST settle cleanly via completeWorkJson (P1-2)!
    const switching = await host.dispatch({
      domain: "mediaStage",
      handleId: "pane-m1",
      intent: { type: "OpenItem", itemId: "clip-2", sizeBytes: 2048, fill: 0xbb, requireRetire: true },
    });
    await harness.sessions["mediaStage:pane-m1"].__waitForCompletedWork(
      (replies) =>
        replies.some((r) => r.reply.kind === "audio_stopped") &&
        replies.some((r) => r.reply.kind === "native_media_retired"),
    );

    // The selected target has changed, but activeMedia() may still return clip-1.
    // A descriptor here would attach a soon-to-be revoked URL to clip-2.
    expect(JSON.parse(switching.payloadJson).active_media_generation).toBeNull();
    expect(switching.mediaStream).toBeNull();
    await tracker.waitFor((batches) =>
      batches.some((batch) =>
        batch.updates.some(
          (cursor) => cursor.handleId === "pane-m1" && cursor.mediaStream?.etag === '"sha256-clip-2"',
        ),
      ),
    );
    const replacement = host.getSnapshot("mediaStage", "pane-m1");
    expect(replacement.mediaStream.url).not.toBe(c1.mediaStream.url);
    const head = (url) => mediaProtocol.handleRequest(new Request(url, { method: "HEAD" }));
    expect((await head(c1.mediaStream.url)).status).toBe(404);
    expect((await head(replacement.mediaStream.url)).status).toBe(200);

    const stageReplies = harness.sessions["mediaStage:pane-m1"].__getCompletedWorkReplies();
    expect(stageReplies.map((r) => r.reply.kind)).toContain("audio_stopped");
    expect(stageReplies.map((r) => r.reply.kind)).toContain("native_media_retired");
    expect(hostWorkLog).toContain("stop_audio");
    expect(hostWorkLog).toContain("retire_native_media");

    // Closing pane MUST keep MediaStage work consumer alive across StopAudio -> ReleaseSurfaces -> AwaitBackendClose!
    const closePane = await host.closePaneSession({ domain: "mediaStage", paneId: "pane-m1" });
    expect(closePane.clean).toBe(true);
    expect(stageReplies.map((r) => r.reply.kind)).toContain("surfaces_released");
    expect(stageReplies.map((r) => r.reply.kind)).toContain("backend_closed");

    const report = await host.close();
    expect(report.clean).toBe(true);
    expect(harness.handleStats().liveLabels).toEqual([]);
    expect(harness.handleStats().liveCount).toBe(0);
  });

  test("P1-5: persists canonical verbatim Rust Save-As ledger and fails closed on foreign/corrupt restore", async () => {
    const harness1 = createMockFfiHarness({ libraryIdentity: "lib:v1:matching-id" });
    const mediaProtocol1 = createMediaProtocolController({
      releaseReference: harness1.bindings.releaseReference,
    });
    const host1 = createElectronRustHost({
      bindings: harness1.bindings,
      mediaProtocol: mediaProtocol1,
      cacheRoot: tempRoot,
    });

    await host1.connect({ mode: "openExisting", root: "/tmp/lib-sa", workspaceId: "ws-sa", nodeId: "node-1" });
    await host1.openViewEditor({ existingViewId: "view-orig" });
    await host1.dispatch({
      domain: "viewEditor",
      intent: { type: "SaveAs", commandId: "cmd-sa-42", name: "Filtered Copy" },
    });

    const entries = await host1.listPendingSaveAs();
    expect(entries).toHaveLength(1);
    expect(entries[0].command.command_id).toBe("cmd-sa-42");

    // Reconnect with matching identity restores verbatim Rust JSON cleanly!
    await host1.disconnect();
    const reconn = await host1.connect({
      mode: "openExisting",
      root: "/tmp/lib-sa",
      workspaceId: "ws-sa",
      nodeId: "node-1",
    });
    expect(reconn.saveAsLedgerRestoreFailed).toBe(false);
    expect(harness1.eventsLog).toContain("restorePendingSaveAsLedgerJson");
    await host1.close();

    // Now open with a mismatched library identity -> Rust rejects restore -> host MUST FAIL CLOSED!
    const harnessForeign = createMockFfiHarness({
      libraryIdentity: "lib:v1:different-library",
      rejectRestoreLedger: true,
    });
    const mediaProtocolForeign = createMediaProtocolController({
      releaseReference: harnessForeign.bindings.releaseReference,
    });
    const foreignErrors = [];
    const hostForeign = createElectronRustHost({
      bindings: harnessForeign.bindings,
      mediaProtocol: mediaProtocolForeign,
      cacheRoot: tempRoot,
      onHostError: (err) => foreignErrors.push(err),
    });

    const connForeign = await hostForeign.connect({
      mode: "openExisting",
      root: "/tmp/lib-sa",
      workspaceId: "ws-sa",
      nodeId: "node-1",
    });
    expect(connForeign.saveAsLedgerRestoreFailed).toBe(true);
    expect(foreignErrors.some((e) => e.code === "LEDGER_RESTORE_FAILED")).toBe(true);
    await expect(hostForeign.openViewEditor({ existingViewId: "view-orig" })).rejects.toThrow(
      "restore failed",
    );

    const report = await hostForeign.close();
    expect(report.clean).toBe(true);
    expect(harnessForeign.handleStats().liveCount).toBe(0);
  });

  test("P1-6: wires unified Rust TroveUiPortableManagement via UDS/HTTPS transport callbacks and fails closed in standalone local mode", async () => {
    // 1. Daemon mode with managementSock attaches TroveUiPortableManagement with unix_uds transport!
    const harnessDaemon = createMockFfiHarness();
    const mpDaemon = createMediaProtocolController({
      releaseReference: harnessDaemon.bindings.releaseReference,
    });
    const observedTransports = [];
    const hostDaemon = createElectronRustHost({
      bindings: harnessDaemon.bindings,
      mediaProtocol: mpDaemon,
      cacheRoot: tempRoot,
      managementWorkExecutor: async ({ domain, transportKind }) => {
        observedTransports.push({ domain, transportKind });
        return { ok: true };
      },
    });

    const connRes = await hostDaemon.connect({
      mode: "daemon",
      platformSock: "/tmp/platform.sock",
      managementSock: "/tmp/management.sock",
      workspaceId: "ws-portable",
      nodeId: "node-local",
    });
    expect(connRes.portableManagementAttached).toBe(true);
    expect(harnessDaemon.eventsLog).toContain(
      "openPortableManagementWithTransport:unix_uds:node-local",
    );

    // Dispatches on subscriptions, routes, and activity route directly through TroveUiPortableManagement!
    const subCursor = await hostDaemon.dispatch({
      domain: "subscriptions",
      intent: { kind: "load_provider_groups" },
    });
    expect(JSON.parse(subCursor.payloadJson).groups[0].provider_id).toBe("portable.provider");

    const routeCursor = await hostDaemon.dispatch({
      domain: "routes",
      intent: { kind: "load_routes" },
    });
    expect(JSON.parse(routeCursor.payloadJson).pools[0].id).toBe("portable-pool-1");

    const actCursor = await hostDaemon.dispatch({
      domain: "activity",
      intent: { kind: "load_jobs", status_filter: null, provider_filter: null, reset: true },
    });
    expect(JSON.parse(actCursor.payloadJson).jobs[0].run_command_id).toBe("job-1");
    expect(observedTransports.every((t) => t.transportKind === "unix_uds")).toBe(true);

    // Paired management reattaches TroveUiPortableManagement with https_connect transport & isolated cache dir!
    const paired = await hostDaemon.attachPairedManagement({
      nodeId: "nas-peer-1",
      platformSock: "/tmp/platform.sock",
      workspaceId: "ws-portable",
      pairingId: "pair-1",
      managementToken: "secret-token",
    });
    expect(paired.portableManagementAttached).toBe(true);
    expect(paired.cacheDir).toContain(path.join("weft-file-cache", "paired-management"));
    expect(harnessDaemon.eventsLog).toContain(
      "openPortableManagementWithTransport:https_connect:nas-peer-1",
    );

    const daemonReport = await hostDaemon.close();
    expect(daemonReport.clean).toBe(true);
    expect(harnessDaemon.handleStats().liveCount).toBe(0);

    // 2. Standalone local mode WITHOUT managementSock or managementWorkExecutor fails closed!
    const harnessLocal = createMockFfiHarness();
    const mpLocal = createMediaProtocolController({
      releaseReference: harnessLocal.bindings.releaseReference,
    });
    const hostLocal = createElectronRustHost({
      bindings: harnessLocal.bindings,
      mediaProtocol: mpLocal,
      cacheRoot: tempRoot,
    });
    await hostLocal.connect({ mode: "initializeLocal", root: "/tmp/local-only", workspaceId: "ws-loc" });
    await expect(
      hostLocal.dispatch({ domain: "routes", intent: { kind: "load_routes" } }),
    ).rejects.toThrow("not attached");
    const localReport = await hostLocal.close();
    expect(localReport.clean).toBe(true);
    expect(harnessLocal.handleStats().liveCount).toBe(0);
  });

  test("P1-7: uses authoritative Rust envelope.revision and drops stale out-of-order / stale-session responses before side effects", async () => {
    const harness = createMockFfiHarness();
    const mediaProtocol = createMediaProtocolController({
      releaseReference: harness.bindings.releaseReference,
    });
    const tracker = createBatchTracker();
    const host = createElectronRustHost({
      bindings: harness.bindings,
      mediaProtocol,
      cacheRoot: tempRoot,
      onSnapshotBatch: tracker.onSnapshotBatch,
      coalesceMs: 0,
    });

    await host.connect({ mode: "openExisting", root: "/tmp/lib", workspaceId: "ws-rev" });
    await host.openPaneSession({ domain: "view", paneId: "pane-order", viewId: "native" });

    const viewSess = harness.sessions["view:pane-order"];
    // Push authoritative revision 10 via states()
    viewSess.__pushState(JSON.stringify({ paneId: "pane-order", version: "newer-rev-10" }), 10, 10);
    await tracker.waitFor((bs) =>
      bs.some((b) =>
        b.updates.some(
          (u) => u.domain === "view" && u.handleId === "pane-order" && u.revision === 10,
        ),
      ),
    );
    expect(host.getSnapshot("view", "pane-order").revision).toBe(10);
    expect(JSON.parse(host.getSnapshot("view", "pane-order").payloadJson).version).toBe("newer-rev-10");

    // Simulate a slow dispatchJson() that resolves with an OLDER revision (rev 5)!
    const origDispatch = viewSess.dispatchJson;
    viewSess.dispatchJson = async () => ({
      revision: 5n,
      generation: 5n,
      json: JSON.stringify({ paneId: "pane-order", version: "stale-rev-5" }),
    });
    await host.dispatch({ domain: "view", handleId: "pane-order", intent: { kind: "noop" } });
    // Newer revision 10 MUST NOT be overwritten by stale rev 5!
    expect(host.getSnapshot("view", "pane-order").revision).toBe(10);
    expect(JSON.parse(host.getSnapshot("view", "pane-order").payloadJson).version).toBe("newer-rev-10");

    // Now test stale session instance isolation: slow dispatch on old session resolved AFTER pane reopen!
    let resolveSlowOldDispatch;
    viewSess.dispatchJson = () =>
      new Promise((resolve) => {
        resolveSlowOldDispatch = resolve;
      });
    const slowPromise = host.dispatch({
      domain: "view",
      handleId: "pane-order",
      intent: { kind: "slow_old" },
    });

    // Close and reopen pane with the same paneId (creating a new sessionInstanceId).
    await host.closePaneSession({ domain: "view", paneId: "pane-order" });
    await host.openPaneSession({ domain: "view", paneId: "pane-order", viewId: "native" });
    const newSess = harness.sessions["view:pane-order"];
    newSess.__pushState(JSON.stringify({ paneId: "pane-order", version: "fresh-instance" }), 2, 2);
    await tracker.waitFor((bs) =>
      bs.some((b) =>
        b.updates.some(
          (u) =>
            u.domain === "view" &&
            u.handleId === "pane-order" &&
            JSON.parse(u.payloadJson).version === "fresh-instance",
        ),
      ),
    );

    // Resolve old session's dispatch with a HUGE revision 999 -> MUST be dropped!
    resolveSlowOldDispatch({
      revision: 999n,
      generation: 999n,
      json: JSON.stringify({ paneId: "pane-order", version: "polluted-from-old-session" }),
    });
    await slowPromise;
    expect(JSON.parse(host.getSnapshot("view", "pane-order").payloadJson).version).toBe("fresh-instance");
    expect(host.getSnapshot("view", "pane-order").revision).toBe(2);

    void origDispatch;
    const report = await host.close();
    expect(report.clean).toBe(true);
    expect(harness.handleStats().liveLabels).toEqual([]);
    expect(harness.handleStats().liveCount).toBe(0);
  });

  test("P1-8: deterministic R3 claimReadyJson() race across close() never spawns tasks and acknowledges cancelled batch", async () => {
    let releaseClaimGate = null;
    const claimStarted = createSignal();
    const mgmtRevoked = createSignal();

    const harness = createMockFfiHarness({
      onRevokeAuthorization: () => mgmtRevoked.resolve(),
      holdClaimReady: async (domain) => {
        if (domain === "routes" && releaseClaimGate === null) {
          claimStarted.resolve();
          await new Promise((resolve) => {
            releaseClaimGate = resolve;
          });
        }
      },
    });
    const mediaProtocol = createMediaProtocolController({
      releaseReference: harness.bindings.releaseReference,
    });
    let executorInvocations = 0;

    const host = createElectronRustHost({
      bindings: harness.bindings,
      mediaProtocol,
      cacheRoot: tempRoot,
      managementWorkExecutor: async () => {
        executorInvocations += 1;
        return { ok: true };
      },
    });

    await host.connect({ mode: "openExisting", root: "/tmp/lib", workspaceId: "ws-race" });
    await host.dispatch({
      domain: "routes",
      intent: { kind: "subscribe_route_feed", url: "https://private.invalid/race" },
    });

    // Wait until R3 claimReadyJson() is actively in flight!
    await claimStarted.promise;

    // Begin close() WHILE claimReadyJson() is blocked; deterministically wait for revokeAuthorization()!
    let closeSettled = false;
    const closePromise = host.close().then((r) => {
      closeSettled = true;
      return r;
    });
    await mgmtRevoked.promise;
    await Promise.resolve();
    expect(closeSettled).toBe(false);

    // Release the in-flight claim after close started!
    releaseClaimGate();
    const report = await closePromise;

    // ZERO tasks may spawn after close began, and claimed work MUST be acknowledged cancelled in batch!
    expect(executorInvocations).toBe(0);
    expect(harness.sessions.portableManagement.__getState().cancelled.routes).toHaveLength(1);
    expect(report.clean).toBe(true);
    expect(report.unsettledTasks).toBe(0);
    expect(harness.handleStats().liveCount).toBe(0);
  });

  test("P1-9: validates LibraryCloseReport flags and surfaces dirty primary/auxiliary library close as clean: false", async () => {
    const harness = createMockFfiHarness({
      primaryCloseReport: {
        capture: null,
        firstError: { variant: "Io", message: "cache flush failed" },
        cleanupErrors: [{ variant: "Worker" }],
        mediaDrained: false,
        cacheClosed: false,
        clientLocalDrained: true,
        clientCleanupAcknowledged: false,
        hostClosed: false,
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
    expect(report.errors.some((e) => e.includes("firstError"))).toBe(true);
    expect(report.errors.some((e) => e.includes("mediaDrained is false"))).toBe(true);
    expect(report.errors.some((e) => e.includes("cacheClosed is false"))).toBe(true);
    expect(report.errors.some((e) => e.includes("clientCleanupAcknowledged is false"))).toBe(true);
    expect(report.errors.some((e) => e.includes("hostClosed is false"))).toBe(true);
    expect(harness.handleStats().liveCount).toBe(0);
  });

  test("P1-11: consumes TroveUiThumbnails host work (decode -> trove-media://thumb -> evict -> completeWorkJson)", async () => {
    const harness = createMockFfiHarness();
    const mediaProtocol = createMediaProtocolController({
      releaseReference: harness.bindings.releaseReference,
    });
    const tracker = createBatchTracker();
    const host = createElectronRustHost({
      bindings: harness.bindings,
      mediaProtocol,
      cacheRoot: tempRoot,
      onSnapshotBatch: tracker.onSnapshotBatch,
      coalesceMs: 0,
      thumbnailDecoder: async ({ request }) => ({
        bytes: new Uint8Array([0x52, 0x49, 0x46, 0x46, 0x01, 0x02, 0x03, 0x04]),
        contentType: "image/webp",
        decodedBytes: 64 * 64 * 4,
        requestId: request.file_id,
      }),
    });

    await host.connect({ mode: "openExisting", root: "/tmp/lib", workspaceId: "ws-thumb" });

    const thumbKey = {
      file_hash: "hash-thumb-1",
      derivation_kind: "image_preview",
      pixel_tier: "small",
    };
    await host.dispatch({
      domain: "thumbnails",
      intent: {
        kind: "set_viewport",
        viewport_id: "vp-1",
        generation: 1,
        visible: [{ key: thumbKey, file_id: "file-1", expected_size: 8 }],
        prefetch: [],
      },
    });
    await harness.sessions.thumbnails.__waitForSettledReply((replies) =>
      replies.some((r) => r.reply.kind === "decoded"),
    );
    const cacheKey = "hash-thumb-1:image_preview:small";
    await tracker.waitFor((bs) =>
      bs.some((b) =>
        b.updates.some(
          (u) => u.domain === "thumbnails" && typeof u.thumbnailUrls?.[cacheKey] === "string",
        ),
      ),
    );

    // Verify thumbnail decoded -> registered in mediaProtocol -> fetchable over trove-media://thumb/...!
    const thumbSnap = host.getSnapshot("thumbnails", "default");
    const thumbUrl = thumbSnap.thumbnailUrls?.[cacheKey];
    expect(typeof thumbUrl).toBe("string");
    expect(thumbUrl.startsWith("trove-media://thumb/")).toBe(true);

    const fetchRes = await mediaProtocol.handleRequest(new Request(thumbUrl));
    expect(fetchRes.status).toBe(200);
    expect(fetchRes.headers.get("content-type")).toBe("image/webp");
    expect((await fetchRes.arrayBuffer()).byteLength).toBe(8);

    // Trigger invalidation -> ReleaseLease & EvictCacheEntry -> evicted from mediaProtocol (404) & settled!
    await host.dispatch({
      domain: "thumbnails",
      intent: { kind: "invalidate_hashes", file_hashes: ["hash-thumb-1"] },
    });
    await harness.sessions.thumbnails.__waitForSettledReply(
      (replies) =>
        replies.some((r) => r.reply.kind === "lease_released") &&
        replies.some((r) => r.reply.kind === "cache_evicted"),
    );

    expect((await mediaProtocol.handleRequest(new Request(thumbUrl))).status).toBe(404);
    const settled = harness.sessions.thumbnails.__getSettledReplies().map((r) => r.reply.kind);
    expect(settled).toContain("decoded");
    expect(settled).toContain("lease_released");
    expect(settled).toContain("cache_evicted");

    const report = await host.close();
    expect(report.clean).toBe(true);
    expect(harness.handleStats().liveLabels).toEqual([]);
    expect(harness.handleStats().liveCount).toBe(0);
  });

  test("P1-12: rejects >256-char paneId before FFI creation and rolls back handle on bindWorkspace error with 0 leaks", async () => {
    const harness = createMockFfiHarness({
      bindWorkspaceError: new Error("tab_id binding failed"),
    });
    const mediaProtocol = createMediaProtocolController({
      releaseReference: harness.bindings.releaseReference,
    });
    const host = createElectronRustHost({
      bindings: harness.bindings,
      mediaProtocol,
      cacheRoot: tempRoot,
    });

    await host.connect({ mode: "openExisting", root: "/tmp/lib", workspaceId: "ws-leak" });
    const acquiredBeforeInvalid = harness.handleStats().totalAcquired;

    // 1. 257-char paneId MUST throw BEFORE calling Rust FFI constructor!
    await expect(
      host.openPaneSession({ domain: "view", paneId: "x".repeat(257), viewId: "native" }),
    ).rejects.toThrow("256");
    expect(harness.handleStats().totalAcquired).toBe(acquiredBeforeInvalid);

    // 2. Throwing bindWorkspace MUST close & release the newly acquired MediaStage handle immediately!
    const liveBeforeBindFail = harness.handleStats().liveCount;
    await expect(
      host.openPaneSession({
        domain: "mediaStage",
        paneId: "pane-bind-fail",
        tabId: "tab-1",
      }),
    ).rejects.toThrow("tab_id binding failed");
    expect(harness.handleStats().liveCount).toBe(liveBeforeBindFail);

    const report = await host.close();
    expect(report.clean).toBe(true);
    expect(harness.handleStats().liveLabels).toEqual([]);
    expect(harness.handleStats().liveCount).toBe(0);
  });

  test("coalesces 200 rapid session updates into minimal 16 ms batches with authoritative revisions and deduplication", async () => {
    const harness = createMockFfiHarness();
    const mediaProtocol = createMediaProtocolController({
      releaseReference: harness.bindings.releaseReference,
    });
    const tracker = createBatchTracker();
    const host = createElectronRustHost({
      bindings: harness.bindings,
      mediaProtocol,
      cacheRoot: tempRoot,
      onSnapshotBatch: tracker.onSnapshotBatch,
      coalesceMs: 16,
    });

    await host.connect({ mode: "openExisting", root: "/tmp/lib", workspaceId: "ws-1" });
    await host.openPaneSession({ domain: "view", paneId: "pane-burst", viewId: "native" });

    tracker.batches.length = 0;

    const viewSession = harness.sessions["view:pane-burst"];
    for (let i = 1; i <= 200; i += 1) {
      viewSession.__pushState(JSON.stringify({ paneId: "pane-burst", tick: i }), i, i + 1);
    }

    await tracker.waitFor((bs) =>
      bs.some((b) =>
        b.updates.some(
          (u) =>
            u.domain === "view" &&
            u.handleId === "pane-burst" &&
            JSON.parse(u.payloadJson).tick === 200,
        ),
      ),
    );

    expect(tracker.batches.length).toBeGreaterThanOrEqual(1);
    expect(tracker.batches.length).toBeLessThanOrEqual(4);

    const latest = host.getSnapshot("view", "pane-burst");
    expect(JSON.parse(latest.payloadJson).tick).toBe(200);
    expect(latest.revision).toBe(201);
    expect(latest.generation).toBe(200);

    // Duplicate identical payload at same revision is suppressed: push duplicate tick=200 then
    // sentinel tick=201 and prove tick=200 is NEVER re-emitted before tick=201 arrives!
    const paneUpdatesBeforeDup = tracker.batches
      .flatMap((b) => b.updates)
      .filter((u) => u.domain === "view" && u.handleId === "pane-burst").length;
    viewSession.__pushState(JSON.stringify({ paneId: "pane-burst", tick: 200 }), 200, 201);
    viewSession.__pushState(JSON.stringify({ paneId: "pane-burst", tick: 201 }), 201, 202);
    await tracker.waitFor((bs) =>
      bs.some((b) =>
        b.updates.some(
          (u) =>
            u.domain === "view" &&
            u.handleId === "pane-burst" &&
            JSON.parse(u.payloadJson).tick === 201,
        ),
      ),
    );
    const paneUpdatesAfter = tracker.batches
      .flatMap((b) => b.updates)
      .filter((u) => u.domain === "view" && u.handleId === "pane-burst");
    expect(paneUpdatesAfter.length).toBe(paneUpdatesBeforeDup + 1);
    expect(JSON.parse(paneUpdatesAfter.at(-1).payloadJson).tick).toBe(201);

    const report = await host.close();
    expect(report.clean).toBe(true);
    expect(harness.handleStats().liveLabels).toEqual([]);
    expect(harness.handleStats().liveCount).toBe(0);
  });

  test("validates and delegates full TroveHostClient IPC parity methods with pane-local inspectors and zero ceiling bypass", async () => {
    const harness = createMockFfiHarness();
    const origFromLibrary = harness.bindings.trove_ffi.TroveUiApp.fromLibrary;
    const parityCalls = [];
    const anchorOffsets = [];

    harness.bindings.trove_ffi.TroveUiApp.fromLibrary = (lib, nodeId, cmdPath) => {
      const app = origFromLibrary(lib, nodeId, cmdPath);
      const origOpenWorkspace = app.openWorkspaceWithStore.bind(app);
      app.openWorkspaceWithStore = (persistedJson, storePath) => {
        const ws = origOpenWorkspace(persistedJson, storePath);
        ws.computeLayoutJson = (w, h, chromeJson) => {
          parityCalls.push({ op: "computeLayoutJson", w, h, chromeJson });
          return JSON.stringify({
            content_bounds: { x: 0, y: 0, width: w, height: h },
            panes: {},
            dividers: [],
            degradation: {
              any_search_collapsed: false,
              any_list_columns_collapsed: false,
              any_ancestor_columns_collapsed: false,
              stacked_subtrees: [],
            },
          });
        };
        return ws;
      };
      const origOpenActionCenter = app.openActionCenter.bind(app);
      app.openActionCenter = () => {
        const ac = origOpenActionCenter();
        ac.dispatchViewRowAction = async (_view, target, actionKey, commandId, payloadJson) => {
          expect(target).toEqual({
            rowId: "row-1",
            itemId: null,
            workId: null,
            bindingJson: null,
          });
          parityCalls.push({
            op: "dispatchViewRowAction",
            rowId: target.rowId,
            actionKey,
            commandId,
            payloadJson,
          });
          return {
            revision: 9n,
            generation: 0n,
            json: JSON.stringify({
              commands: { [commandId]: { command_id: commandId, action_key: actionKey } },
              active_by_entity: {},
              unresolved_count: 0,
              closed: false,
            }),
          };
        };
        return ac;
      };
      app.openBatchViewJson = async (paneId, batchContextJson) => {
        parityCalls.push({ op: "openBatchViewJson", paneId, batchContextJson });
        const view = await app.openView(paneId, "batch");
        view.setViewportAnchor = async (_firstVisibleRowId, _visibleRowIds, pixelOffset) => {
          anchorOffsets.push(pixelOffset);
          return view.snapshot();
        };
        return view;
      };
      app.resolveViewReferenceJson = async (viewId) => {
        parityCalls.push({ op: "resolveViewReferenceJson", viewId });
        return JSON.stringify({
          view_id: viewId,
          definition_version: [{ peer_id: "1", counter: 4 }],
          spec: { version: 1, name: "Reloaded", source: { kind: "Works" }, presentation: { layout: "list" } },
        });
      };
      app.openMediaSequenceFromView = async (_stage, _view, anchorRowId, anchorMemberIndex) => {
        parityCalls.push({ op: "openMediaSequenceFromView", anchorRowId, anchorMemberIndex });
        return {
          revision: 5n,
          generation: 1n,
          json: JSON.stringify({
            pane_id: "pane-m1",
            media_generation: 1,
            active_media_generation: null,
            current_target: { row_id: anchorRowId, file_id: "f-1" },
          }),
        };
      };
      return app;
    };

    const mediaProtocol = createMediaProtocolController({
      releaseReference: harness.bindings.releaseReference,
    });
    const host = createElectronRustHost({
      bindings: harness.bindings,
      mediaProtocol,
      cacheRoot: tempRoot,
    });

    await host.connect({ mode: "openExisting", root: "/tmp/lib", workspaceId: "ws-parity" });

    // Reject renderer-supplied host-controlled field on openViewEditor
    await expect(host.openViewEditor({ canPublishMounts: true })).rejects.toThrow("not allowed");

    const layout = host.computeWorkspaceLayout({ bounds: { x: 0, y: 0, width: 1000, height: 600 } });
    expect(layout.content_bounds.width).toBe(1000);

    await host.openBatchView({
      paneId: "vs-batch",
      batchContext: { run_command_id: "run-9", work_ids: ["w-1", "w-2"] },
    });
    const anchor = {
      paneId: "vs-batch",
      firstVisibleRowId: "row-1",
      visibleRowIds: ["row-1", "row-2"],
    };
    for (const pixelOffset of [-12.5, 0, 12.25, null]) {
      await host.setViewportAnchor({ ...anchor, pixelOffset });
    }
    await host.setViewportAnchor(anchor);
    for (const pixelOffset of [NaN, Infinity, -Infinity, "12"]) {
      await expect(host.setViewportAnchor({ ...anchor, pixelOffset })).rejects.toThrow("pixelOffset");
    }
    expect(anchorOffsets).toEqual([-12.5, 0, 12.25, null, null]);
    await host.reloadViewDefinition({ paneId: "vs-batch", viewId: "recent_imports" });
    await host.dispatchViewRowAction({
      paneId: "vs-batch",
      rowId: "row-1",
      actionKey: "work.rate",
      commandId: "0194b1a0-0000-7000-8000-000000000001",
      payloadJson: '{"stars":5}',
    });
    await host.openMediaSequenceFromView({
      paneId: "pane-m1",
      viewPaneId: "vs-batch",
      anchorRowId: "row-1",
      anchorMemberIndex: 0,
    });

    // Pane-local inspector opens cleanly and isolates per-pane snapshots
    await host.dispatch({
      domain: "inspector",
      handleId: "pane-v1",
      intent: { kind: "select", target: { row_id: "row-1", work_id: "w-1" } },
    });
    expect(host.getCapabilities().openPanes.inspectors).toEqual(["pane-v1"]);

    // Open, reconcile, and close view editor cleanly
    await host.openViewEditor({ existingViewId: "recent_imports" });
    await host.reconcilePendingSaveAs();
    const closedEd = await host.closeViewEditor();
    expect(closedEd.closed).toBe(true);

    // Thumbnail viewport request delegates cleanly
    await host.requestThumbnail({
      viewportId: "vp-1",
      generation: 1,
      visible: [
        {
          key: { file_hash: "h-1", derivation_kind: "image_preview", pixel_tier: "small" },
          file_id: "f-1",
          expected_size: 256,
        },
      ],
    });

    expect(parityCalls.map((c) => c.op)).toEqual([
      "computeLayoutJson",
      "openBatchViewJson",
      "resolveViewReferenceJson",
      "dispatchViewRowAction",
      "openMediaSequenceFromView",
    ]);

    const report = await host.close();
    expect(report.clean).toBe(true);
    expect(harness.handleStats().liveLabels).toEqual([]);
    expect(harness.handleStats().liveCount).toBe(0);
  });
});

describe("Review regression suite: P0-1 packaged trust root, P1-5 MediaStage RestoreTarget, P1-8 ViewEditor close cursor", () => {
  test("P0-1: isPackaged unconditionally locks renderer URL & bindings path, and dev mode rejects non-loopback renderer URL", async () => {
    // 1. Packaged app ignores TROVE_RENDERER_URL (both external & loopback) and locks to trove-app://app/index.html
    const packagedEvil = resolveRendererTarget(
      { TROVE_RENDERER_URL: "https://evil.example/hijack" },
      { distDir: "/tmp/app/dist", isPackaged: true },
    );
    expect(packagedEvil.isPackaged).toBe(true);
    expect(packagedEvil.isDevServer).toBe(false);
    expect(packagedEvil.entryUrl).toBe("trove-app://app/index.html");
    expect(packagedEvil.expectedOrigin).toBe("trove-app://app");
    expect(isTrustedRendererUrl("https://evil.example/hijack", packagedEvil)).toBe(false);
    expect(isTrustedRendererUrl("trove-app://app/index.html", packagedEvil)).toBe(true);

    const packagedLoopback = resolveRendererTarget(
      { TROVE_RENDERER_URL: "http://127.0.0.1:5187" },
      { distDir: "/tmp/app/dist", isPackaged: true },
    );
    expect(packagedLoopback.isDevServer).toBe(false);
    expect(packagedLoopback.entryUrl).toBe("trove-app://app/index.html");

    // 2. Unpackaged dev mode rejects non-loopback and credentialed TROVE_RENDERER_URL
    expect(() =>
      resolveRendererTarget(
        { TROVE_RENDERER_URL: "https://evil.example/app" },
        { distDir: "/tmp/app/dist", isPackaged: false },
      ),
    ).toThrow(/loopback/i);
    expect(() =>
      resolveRendererTarget(
        { TROVE_RENDERER_URL: "http://192.168.1.42:5187" },
        { distDir: "/tmp/app/dist", isPackaged: false },
      ),
    ).toThrow(/loopback/i);
    expect(() =>
      resolveRendererTarget(
        { TROVE_RENDERER_URL: "http://user:pass@127.0.0.1:5187" },
        { distDir: "/tmp/app/dist", isPackaged: false },
      ),
    ).toThrow(/credentials/i);

    for (const allowed of [
      "http://127.0.0.1:5187",
      "http://localhost:5187",
      "http://[::1]:5187",
    ]) {
      const target = resolveRendererTarget(
        { TROVE_RENDERER_URL: allowed },
        { distDir: "/tmp/app/dist", isPackaged: false },
      );
      expect(target.isDevServer).toBe(true);
      expect(isTrustedRendererUrl(`${allowed}/`, target)).toBe(true);
    }

    // 3. Packaged app ignores TROVE_ELECTRON_BINDINGS_DIR & bindingsDir override completely!
    const fakeOverrideDir = path.join(tempRoot, "attacker-bindings");
    const fakePlatformFile = path.join(fakeOverrideDir, "src/ffi/node/platform.js");
    await fs.mkdir(path.dirname(fakePlatformFile), { recursive: true });
    await fs.writeFile(
      fakePlatformFile,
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

    const resourcesPath = path.join(tempRoot, "Trove.app/Contents/Resources");
    const packagedPaths = resolveBindingsPaths({
      env: { TROVE_ELECTRON_BINDINGS_DIR: fakeOverrideDir },
      bindingsDir: fakeOverrideDir,
      isPackaged: true,
      resourcesPath,
    });
    expect(packagedPaths.isPackaged).toBe(true);
    expect(packagedPaths.packageDir).toBe(path.join(resourcesPath, "bindings/trove-electron"));

    // Packaged load MUST fail (ignoring the attacker override dir) because packaged resourcesPath has no bindings!
    await expect(
      loadElectronBindings({
        env: { TROVE_ELECTRON_BINDINGS_DIR: fakeOverrideDir },
        bindingsDir: fakeOverrideDir,
        isPackaged: true,
        resourcesPath,
      }),
    ).rejects.toThrow("Packaged Trove Electron Node N-API bindings were not found");

    // 4. Behaviorally execute main.cjs with isPackaged: true and hostile env overrides to verify
    //    renderer target, bindings path, headless flag, and cacheRoot all stay locked!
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
    const attackerDataDir = path.join(tempRoot, "attacker-data-dir");
    const createdWindows = [];
    const registeredSchemes = [];
    const protocolHandlers = new Map();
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

    const mockElectron = {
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
      Menu: {
        buildFromTemplate: (tpl) => tpl,
        setApplicationMenu() {},
      },
      ipcMain: {
        handle(ch, fn) {
          ipcHandles.set(ch, fn);
        },
        on() {},
      },
      protocol: {
        registerSchemesAsPrivileged(schemes) {
          registeredSchemes.push(...schemes);
        },
        handle(scheme, fn) {
          protocolHandlers.set(scheme, fn);
        },
      },
    };

    const booted = mainHostMod.startMain({
      electron: mockElectron,
      env: {
        TROVE_RENDERER_URL: "https://evil.example/hijack",
        TROVE_ELECTRON_HEADLESS: "1",
        TROVE_ELECTRON_DATA_DIR: attackerDataDir,
        TROVE_ELECTRON_BINDINGS_DIR: fakeOverrideDir,
      },
      distDir,
      resourcesPath,
      rethrowStartupErrors: true,
    });
    const bootState = await booted.readyPromise;
    expect(registeredSchemes.map((s) => s.scheme).sort()).toEqual(["trove-app", "trove-media"]);
    expect(bootState.isPackaged).toBe(true);
    expect(bootState.isHeadless).toBe(false);
    expect(bootState.rendererTarget.entryUrl).toBe("trove-app://app/index.html");
    expect(bootState.cacheRoot).toBe(trustedUserDataDir);
    expect(createdWindows).toHaveLength(1);
    expect(createdWindows[0].opts.show).toBe(true);
    expect(createdWindows[0].opts.webPreferences.sandbox).toBe(true);
    expect(createdWindows[0].opts.webPreferences.contextIsolation).toBe(true);
    expect(createdWindows[0].opts.webPreferences.nodeIntegration).toBe(false);
    expect(createdWindows[0].loadedUrls).toEqual(["trove-app://app/index.html"]);
    expect(protocolHandlers.has("trove-media")).toBe(true);
    expect(protocolHandlers.has("trove-app")).toBe(true);
    expect(ipcHandles.has(IPC_CHANNELS.CONNECT)).toBe(true);
    await booted.shutdownHost();
  });

  test("P1-5: opening a MediaStage automatically dispatches RestoreTarget for persisted workspace binding & position_ms", async () => {
    const harness = createMockFfiHarness();
    const dispatchedStageIntents = [];
    const persistedBinding = {
      title: "Persisted Clip.mp4",
      row_id: "row-persisted-1",
      work_id: "work-persisted-1",
      artifact_id: "art-1",
      binding_id: "bind-persisted-1",
      file_id: "file-persisted-1",
      expected_hash: "sha256-persisted-1",
      expected_size: 4096,
      media_kind: "video",
    };

    const origFromLibrary = harness.bindings.trove_ffi.TroveUiApp.fromLibrary;
    harness.bindings.trove_ffi.TroveUiApp.fromLibrary = (lib, nodeId, cmdPath) => {
      const app = origFromLibrary(lib, nodeId, cmdPath);
      const origOpenWs = app.openWorkspaceWithStore;
      app.openWorkspaceWithStore = (persistedJson, storePath) => {
        const wsHandle = origOpenWs(persistedJson, storePath);
        const wsSnap = {
          workspace_id: "ws-restore",
          tabs: {
            "tab-1": {
              tab_id: "tab-1",
              title: "Restored Split",
              root: {
                node: "leaf",
                pane_id: "pane-restore",
                kind: {
                  kind: "media",
                  binding: persistedBinding,
                  position_ms: 42_500,
                  is_playing: false,
                  was_playing_before_leave: false,
                  player_pinned: false,
                  volume: 1.0,
                  user_muted: false,
                },
              },
            },
          },
          active_tab_id: "tab-1",
        };
        wsHandle.snapshot = () => ({
          revision: 1n,
          generation: 0n,
          json: JSON.stringify(wsSnap),
        });
        wsHandle.snapshotJson = () => JSON.stringify(wsSnap);
        return wsHandle;
      };

      const origOpenMedia = app.openMediaStage;
      app.openMediaStage = (paneId) => {
        const stage = origOpenMedia(paneId);
        let stageState =
          paneId === "pane-already-loaded"
            ? {
                pane_id: paneId,
                media_generation: 2,
                active_media_generation: 2,
                current_target: {
                  session_id: "existing",
                  query_generation: 1,
                  ...persistedBinding,
                },
                position_ms: 9000,
                restore_pending_position_ms: null,
              }
            : {
                pane_id: paneId,
                media_generation: 0,
                active_media_generation: null,
                current_target: null,
                position_ms: 0,
                restore_pending_position_ms: null,
              };
        let rev = 1n;
        stage.snapshot = () => ({
          revision: rev,
          generation: BigInt(stageState.media_generation),
          json: JSON.stringify(stageState),
        });
        stage.snapshotJson = () => JSON.stringify(stageState);
        const origDispatch = stage.dispatchJson.bind(stage);
        stage.dispatchJson = async (intentJson) => {
          const intent = JSON.parse(intentJson);
          dispatchedStageIntents.push({ paneId, intent });
          if (intent.kind === "restore_target") {
            // Trigger mock harness media session creation so activeMediaSession() returns a tracked handle!
            await origDispatch(
              JSON.stringify({
                type: "OpenItem",
                itemId: intent.target.file_id,
                sizeBytes: intent.target.expected_size,
              }),
            );
            rev += 1n;
            stageState = {
              pane_id: paneId,
              media_generation: 1,
              active_media_generation: 1,
              current_target: intent.target,
              position_ms: intent.position_ms,
              restore_pending_position_ms: intent.position_ms,
              playback_state: { state: "paused" },
            };
          }
          return {
            revision: rev,
            generation: BigInt(stageState.media_generation),
            json: JSON.stringify(stageState),
          };
        };
        return stage;
      };
      return app;
    };

    const mediaProtocol = createMediaProtocolController({
      releaseReference: harness.bindings.releaseReference,
    });
    const host = createElectronRustHost({
      bindings: harness.bindings,
      mediaProtocol,
      cacheRoot: tempRoot,
    });

    await host.connect({ mode: "openExisting", root: "/tmp/lib", workspaceId: "ws-restore" });

    const cursor = await host.openPaneSession({
      domain: "mediaStage",
      paneId: "pane-restore",
      tabId: "tab-1",
    });

    expect(dispatchedStageIntents.length).toBe(1);
    expect(dispatchedStageIntents[0].intent).toEqual({
      kind: "restore_target",
      target: {
        session_id: "workspace-restore:tab-1",
        query_generation: 0,
        row_id: persistedBinding.row_id,
        title: persistedBinding.title,
        work_id: persistedBinding.work_id,
        artifact_id: persistedBinding.artifact_id,
        binding_id: persistedBinding.binding_id,
        file_id: persistedBinding.file_id,
        expected_hash: persistedBinding.expected_hash,
        expected_size: persistedBinding.expected_size,
        media_kind: persistedBinding.media_kind,
      },
      position_ms: 42_500,
    });

    const parsed = JSON.parse(cursor.payloadJson);
    expect(parsed.restore_pending_position_ms).toBe(42_500);
    expect(parsed.current_target.file_id).toBe("file-persisted-1");
    expect(cursor.mediaStream?.url).toMatch(/^trove-media:\/\/media\//);

    // Stage that ALREADY has a current_target MUST NOT be overwritten with restore_target!
    await host.openPaneSession({
      domain: "mediaStage",
      paneId: "pane-already-loaded",
      tabId: "tab-1",
    });
    expect(dispatchedStageIntents.length).toBe(1);

    const report = await host.close();
    expect(report.clean).toBe(true);
    expect(harness.handleStats().liveLabels).toEqual([]);
    expect(harness.handleStats().liveCount).toBe(0);
  });

  test("P1-8: closeViewEditor emits null snapshot with monotonic sessionInstanceId >= closing slot", async () => {
    const harness = createMockFfiHarness();
    const batches = [];
    const mediaProtocol = createMediaProtocolController({
      releaseReference: harness.bindings.releaseReference,
    });
    const host = createElectronRustHost({
      bindings: harness.bindings,
      mediaProtocol,
      cacheRoot: tempRoot,
      onSnapshotBatch: (batch) => batches.push(batch),
    });

    await host.connect({ mode: "openExisting", root: "/tmp/lib", workspaceId: "ws-ed" });
    const connInst = host.getCapabilities().connectionInstanceId;

    const openedCursor = await host.openViewEditor({ existingViewId: "recent_imports" });
    expect(openedCursor.sessionInstanceId).toBeGreaterThan(connInst);
    const editorInst = openedCursor.sessionInstanceId;

    const updatedCursor = await host.dispatch({
      domain: "viewEditor",
      intent: { kind: "set_name", name: "Edited Name" },
    });
    expect(updatedCursor.sessionInstanceId).toBe(editorInst);
    expect(updatedCursor.revision).toBeGreaterThan(openedCursor.revision);

    batches.length = 0;
    const closeResult = await host.closeViewEditor();
    expect(closeResult.closed).toBe(true);

    const viewEditorUpdates = batches
      .flatMap((b) => b.updates)
      .filter((u) => u.domain === "viewEditor");
    expect(viewEditorUpdates.length).toBe(1);
    const closeCursor = viewEditorUpdates[0];
    expect(closeCursor.payloadJson).toBe("null");
    // MUST NOT regress to connectionInstanceId (e.g. 1)!
    expect(closeCursor.sessionInstanceId).toBe(editorInst);
    expect(closeCursor.revision).toBeGreaterThan(updatedCursor.revision);

    // Reopening viewEditor MUST allocate an even higher sessionInstanceId so all windows accept it!
    const reopenedCursor = await host.openViewEditor({ existingViewId: "recent_imports" });
    expect(reopenedCursor.sessionInstanceId).toBeGreaterThan(editorInst);

    const report = await host.close();
    expect(report.clean).toBe(true);
    expect(harness.handleStats().liveLabels).toEqual([]);
    expect(harness.handleStats().liveCount).toBe(0);
  });

  test("Stage 2: UiRowFrame rowUpdates(), SaveAsCheckpoint durable-before-confirm, and UiTaskRef acknowledgeWork", async () => {
    const harness = createMockFfiHarness({ libraryIdentity: "lib:v1:stage2-electron" });
    const tracker = createBatchTracker();
    const acknowledgedTasks = [];
    const firstThumbAck = createSignal();
    const checkpointEvents = [];
    const rowFrameStream = createMockUniFfiStream();
    let activeCheckpoint = null;
    let exportedLedger = JSON.stringify({
      version: 1,
      library_identity: "lib:v1:stage2-electron",
      workspace_id: "ws-s2",
      entries: [],
    });

    const rowA = { row_id: "row-a", title: "Alpha", work_id: "w-a" };
    const rowB = { row_id: "row-b", title: "Beta", work_id: "w-b" };
    const rowC = { row_id: "row-c", title: "Gamma", work_id: "w-c" };
    const baseView = (rows) => ({
      session_id: "vs-rows",
      view_id: "recent_imports",
      generation: 1,
      rows,
      column_navigator: null,
    });
    let currentViewEnv = { revision: 1n, generation: 1n, json: JSON.stringify(baseView([rowA, rowB])) };

    const origFromLibrary = harness.bindings.trove_ffi.TroveUiApp.fromLibrary;
    harness.bindings.trove_ffi.TroveUiApp.fromLibrary = (lib, nodeId, cmdPath) => {
      const app = origFromLibrary(lib, nodeId, cmdPath);
      app.saveAsLibraryIdentity = () => "lib:v1:stage2-electron";
      app.exportPendingSaveAsLedgerJson = () => exportedLedger;

      const origOpenView = app.openView.bind(app);
      app.openView = async (paneId, viewId, specJson) => {
        const view = await origOpenView(paneId, viewId, specJson);
        view.snapshot = () => currentViewEnv;
        view.rowUpdates = () => rowFrameStream;
        const origClose = view.close.bind(view);
        view.close = async () => {
          rowFrameStream.close();
          return origClose();
        };
        return view;
      };

      const origOpenEditor = app.openViewEditor.bind(app);
      app.openViewEditor = async (existingViewId, canPublishMounts) => {
        const ed = await origOpenEditor(existingViewId, canPublishMounts);
        const origDispatch = ed.dispatchJson.bind(ed);
        ed.dispatchJson = async (intentJson) => {
          const parsed = JSON.parse(intentJson);
          if (parsed.kind === "save_as") {
            exportedLedger = JSON.stringify({
              version: 1,
              library_identity: "lib:v1:stage2-electron",
              workspace_id: "ws-s2",
              entries: [{ command_id: "cmd-s2-1", target_name: parsed.new_name }],
            });
            activeCheckpoint = {
              token: "tok-s2-1",
              commandId: "cmd-s2-1",
              libraryIdentity: "lib:v1:stage2-electron",
            };
          }
          return origDispatch(intentJson);
        };
        ed.saveAsCheckpoint = () => activeCheckpoint;
        ed.confirmSaveAsCheckpoint = (token, committedJson) => {
          checkpointEvents.push({ token, committed: committedJson !== null, bytes: committedJson });
          if (!activeCheckpoint || token !== activeCheckpoint.token) return false;
          activeCheckpoint = null;
          return true;
        };
        return ed;
      };

      const origOpenThumbnails = app.openThumbnails.bind(app);
      app.openThumbnails = () => {
        const thumbs = origOpenThumbnails();
        let pending = [
          {
            session_id: "thumb-sess-1",
            generation: 7,
            task_id: 101,
            work: {
              kind: "decode_thumbnail",
              viewport_id: "vp-s2",
              generation: 7,
              priority: "visible",
              request: {
                key: {
                  file_hash: "deadbeef",
                  derivation_kind: "image_preview",
                  pixel_tier: "small",
                },
                file_id: "f-thumb-1",
                expected_size: 4,
              },
            },
          },
        ];
        thumbs.pendingWorkJson = () => JSON.stringify(pending);
        thumbs.completeWorkJson = async (taskRef, replyJson) => {
          expect(taskRef).toEqual({
            sessionId: "thumb-sess-1",
            generation: 7n,
            taskId: 101n,
          });
          expect(JSON.parse(replyJson).kind).toBe("decoded");
          pending = [];
          return {
            disposition: "Accepted",
            state: {
              snapshot: { revision: 2n, generation: 7n, json: JSON.stringify({ ready: true }) },
              unacknowledged: [taskRef],
            },
          };
        };
        thumbs.acknowledgeWork = (taskRef) => {
          acknowledgedTasks.push(taskRef);
          firstThumbAck.resolve(taskRef);
          return true;
        };
        return thumbs;
      };

      return app;
    };

    const mediaProtocol = createMediaProtocolController({
      releaseReference: harness.bindings.releaseReference,
    });
    const host = createElectronRustHost({
      bindings: harness.bindings,
      mediaProtocol,
      cacheRoot: tempRoot,
      coalesceMs: 0,
      onSnapshotBatch: tracker.onSnapshotBatch,
      thumbnailDecoder: async () => ({
        bytes: new Uint8Array([1, 2, 3, 4]),
        contentType: "image/webp",
      }),
    });

    await host.connect({ mode: "openExisting", root: "/tmp/lib-s2", workspaceId: "ws-s2" });
    await firstThumbAck.promise;

    // 1. Verify Stage 2 UiTaskRef + acknowledgeWork settled thumbnail decode cleanly
    expect(acknowledgedTasks.length).toBeGreaterThanOrEqual(1);
    expect(acknowledgedTasks[0]).toEqual({
      sessionId: "thumb-sess-1",
      generation: 7n,
      taskId: 101n,
    });

    // 2. Verify Stage 2 UiRowFrame delta produces compact rowPatch over IPC AND full latestSnapshots
    await host.openPaneSession({ domain: "view", paneId: "vs-rows", viewId: "recent_imports" });
    tracker.batches.length = 0;

    // Seed initial reset frame + contiguous delta moving rowB first and inserting rowC
    rowFrameStream.push({
      sessionId: "rust-view-sess",
      base: null,
      snapshot: currentViewEnv,
      lists: [],
    });
    currentViewEnv = {
      revision: 2n,
      generation: 1n,
      json: JSON.stringify(baseView([rowB, rowC])),
    };
    rowFrameStream.push({
      sessionId: "rust-view-sess",
      base: 1n,
      snapshot: { revision: 2n, generation: 1n, json: JSON.stringify(baseView([])) },
      lists: [
        {
          column: null,
          beforeCount: 2,
          afterCount: 2,
          runs: [
            { start: 1, count: 1, json: null },
            { start: null, count: 1, json: JSON.stringify([rowC]) },
          ],
        },
      ],
    });
    await tracker.waitFor((bs) =>
      bs.some((b) =>
        b.updates.some((u) => u.domain === "view" && u.handleId === "vs-rows" && Boolean(u.rowPatch)),
      ),
    );

    const viewUpdates = tracker.batches
      .flatMap((b) => b.updates)
      .filter((u) => u.domain === "view" && u.handleId === "vs-rows");
    const patchedUpdate = viewUpdates.find((u) => u.rowPatch);
    expect(patchedUpdate).toBeDefined();
    expect(patchedUpdate.rowPatch.baseRevision).toBe(1);
    expect(JSON.parse(patchedUpdate.payloadJson).rows).toEqual([]);
    // Authoritative host getSnapshot() retains full materialized rows!
    const fullSnap = JSON.parse(host.getSnapshot("view", "vs-rows").payloadJson);
    expect(fullSnap.rows).toEqual([rowB, rowC]);

    // 3. Verify Stage 2 SaveAsCheckpoint persists ledger durably BEFORE confirmSaveAsCheckpoint
    await host.openViewEditor({ existingViewId: "recent_imports" });
    await host.dispatch({
      domain: "viewEditor",
      intent: { kind: "save_as", new_name: "Saved Copy" },
    });
    expect(checkpointEvents).toHaveLength(1);
    expect(checkpointEvents[0].token).toBe("tok-s2-1");
    expect(checkpointEvents[0].committed).toBe(true);
    expect(checkpointEvents[0].bytes).toBe(exportedLedger);

    const report = await host.close();
    expect(report.clean).toBe(true);
    expect(harness.handleStats().liveLabels).toEqual([]);
    expect(harness.handleStats().liveCount).toBe(0);
  });

  test("Review #13: inFlightClaims awaits post-claim acknowledgeCancelledBatch AND portable Activity acknowledges two-phase watch batch & errors", async () => {
    // Part A: close() MUST wait until post-claim acknowledgeCancelledBatch finishes!
    const claimStarted = createSignal();
    const claimRelease = createSignal();
    const mgmtRevoked = createSignal();
    const ackStarted = createSignal();
    const ackRelease = createSignal();
    let heldRoutesOnce = false;

    const harnessA = createMockFfiHarness({
      onRevokeAuthorization: () => mgmtRevoked.resolve(),
      holdClaimReady: async (domain) => {
        if (domain === "routes" && !heldRoutesOnce) {
          heldRoutesOnce = true;
          claimStarted.resolve();
          await claimRelease.promise;
        }
      },
      holdAcknowledgeCancelled: async (domain) => {
        if (domain === "routes") {
          ackStarted.resolve();
          await ackRelease.promise;
        }
      },
    });
    const mpA = createMediaProtocolController({
      releaseReference: harnessA.bindings.releaseReference,
    });
    const hostA = createElectronRustHost({
      bindings: harnessA.bindings,
      mediaProtocol: mpA,
      cacheRoot: tempRoot,
      managementWorkExecutor: async () => ({ ok: true }),
    });

    await hostA.connect({ mode: "openExisting", root: "/tmp/lib-13a", workspaceId: "ws-13a" });
    await hostA.dispatch({
      domain: "routes",
      intent: { kind: "subscribe_route_feed", url: "https://private.invalid/13a" },
    });
    await claimStarted.promise;

    let closeFinished = false;
    const closePromiseA = hostA.close().then((r) => {
      closeFinished = true;
      return r;
    });
    await mgmtRevoked.promise;
    claimRelease.resolve();

    // Post-claim acknowledgeCancelledBatch is now blocked -> close() MUST NOT resolve early!
    await ackStarted.promise;
    for (let i = 0; i < 8; i += 1) await Promise.resolve();
    expect(closeFinished).toBe(false);

    ackRelease.resolve();
    const reportA = await closePromiseA;
    expect(reportA.clean).toBe(true);
    expect(harnessA.sessions.portableManagement.__getState().cancelled.routes).toHaveLength(1);
    expect(harnessA.sessions.portableManagement.__getState().revoked).toBe(true);
    expect(harnessA.handleStats().liveCount).toBe(0);

    // Part B: Unified TroveUiPortableManagement Activity two-phase watch batch ack & error cancellation
    const harnessB = createMockFfiHarness();
    const watchCompleted = createSignal();
    const errorHandled = createSignal();
    const mpB = createMediaProtocolController({
      releaseReference: harnessB.bindings.releaseReference,
    });
    const hostB = createElectronRustHost({
      bindings: harnessB.bindings,
      mediaProtocol: mpB,
      cacheRoot: tempRoot,
      coalesceMs: 0,
      onHostError: () => errorHandled.resolve(),
      managementWorkExecutor: async ({ domain, work }) => {
        if (domain === "activity" && work.kind === "start_watch_job_progress") {
          watchCompleted.resolve();
          return { kind: "watch_acknowledged", key: work.run_command_id };
        }
        if (domain === "activity") {
          throw new Error("simulated transport outage");
        }
        return { ok: true };
      },
    });

    await hostB.connect({ mode: "openExisting", root: "/tmp/lib-13b", workspaceId: "ws-13b" });
    await hostB.dispatch({ domain: "activity", intent: { kind: "watch_job_progress", run_command_id: "run-watch-9" } });
    await watchCompleted.promise;
    await hostB.dispatch({ domain: "activity", intent: { kind: "load_jobs" } });
    await errorHandled.promise;

    const reportB = await hostB.close();
    expect(reportB.clean).toBe(true);
    const mgmtState = harnessB.sessions.portableManagement.__getState();
    expect(mgmtState.activityAcked).toHaveLength(1);
    expect(mgmtState.cancelled.activity).toHaveLength(1);
    expect(harnessB.handleStats().liveCount).toBe(0);
  });

  test("Review #14: TroveUiThumbnails and TroveUiWorkspace settle host-work directives live and during close() without republishing", async () => {
    const harness = createMockFfiHarness();
    const thumbReplies = [];
    const thumbAcks = [];
    const wsReplies = [];
    const wsAcks = [];
    const publishedDuringClose = [];
    let closingPhase = false;
    const liveWsAcked = createSignal();

    const origFromLibrary = harness.bindings.trove_ffi.TroveUiApp.fromLibrary;
    harness.bindings.trove_ffi.TroveUiApp.fromLibrary = (lib, nodeId, cmdPath) => {
      const app = origFromLibrary(lib, nodeId, cmdPath);

      const origOpenWs = app.openWorkspaceWithStore.bind(app);
      app.openWorkspaceWithStore = (persistedJson, storePath) => {
        const ws = origOpenWs(persistedJson, storePath);
        let wsPending = [
          {
            session_id: "ws-sess-1",
            generation: 1,
            task_id: 701,
            work: { kind: "open_media_in_pane", pane_id: "pane-m1", target: { file_id: "f-1" } },
          },
        ];
        const wsWaiters = new Set();
        const notifyWs = () => {
          for (const fn of Array.from(wsWaiters)) fn();
        };
        ws.pendingWorkJson = () => JSON.stringify(wsPending);
        ws.completeWorkJson = async (taskRef, replyJson) => {
          const tid = Number(taskRef.taskId);
          wsPending = wsPending.filter((w) => w.task_id !== tid);
          wsReplies.push({ taskRef, reply: JSON.parse(replyJson) });
          notifyWs();
          return {
            disposition: "Accepted",
            state: {
              snapshot: { revision: BigInt(tid), generation: 1n, json: JSON.stringify({ panes: [] }) },
              unacknowledged: [taskRef],
            },
          };
        };
        ws.acknowledgeWork = (taskRef) => {
          wsAcks.push(taskRef);
          if (Number(taskRef.taskId) === 701) liveWsAcked.resolve();
          notifyWs();
          return true;
        };
        const origClose = ws.close.bind(ws);
        ws.close = async () => {
          closingPhase = true;
          wsPending.push(
            {
              session_id: "ws-sess-1",
              generation: 1,
              task_id: 702,
              work: { kind: "stop_audio_track", pane_id: "pane-m1" },
            },
            {
              session_id: "ws-sess-1",
              generation: 1,
              task_id: 703,
              work: { kind: "clone_view_session", from_session_id: "v1", to_session_id: "v2" },
            },
          );
          ws.__pushFact({ kind: "work.stop_audio_track", json: "{}" });
          while (wsPending.length > 0 || !wsAcks.some((r) => Number(r.taskId) === 703)) {
            await new Promise((resolve) => {
              const check = () => {
                if (wsPending.length === 0 && wsAcks.some((r) => Number(r.taskId) === 703)) {
                  wsWaiters.delete(check);
                  resolve();
                }
              };
              wsWaiters.add(check);
            });
          }
          return origClose();
        };
        return ws;
      };

      const origOpenThumbs = app.openThumbnails.bind(app);
      app.openThumbnails = () => {
        const thumbs = origOpenThumbs();
        let tPending = [];
        const tWaiters = new Set();
        const notifyT = () => {
          for (const fn of Array.from(tWaiters)) fn();
        };
        thumbs.pendingWorkJson = () => JSON.stringify(tPending);
        thumbs.completeWorkJson = async (taskRef, replyJson) => {
          const tid = Number(taskRef.taskId);
          tPending = tPending.filter((w) => w.task_id !== tid);
          thumbReplies.push({ taskRef, reply: JSON.parse(replyJson) });
          notifyT();
          return {
            disposition: "Accepted",
            state: {
              snapshot: { revision: BigInt(tid), generation: 1n, json: JSON.stringify({ ready_leases: [] }) },
              unacknowledged: [taskRef],
            },
          };
        };
        thumbs.acknowledgeWork = (taskRef) => {
          thumbAcks.push(taskRef);
          notifyT();
          return true;
        };
        const origClose = thumbs.close.bind(thumbs);
        thumbs.close = async () => {
          closingPhase = true;
          const key = {
            file_hash: "close-hash-1",
            derivation_kind: "image_preview",
            pixel_tier: "small",
          };
          tPending.push(
            {
              session_id: "thumb-sess-close",
              generation: 2,
              task_id: 801,
              work: { kind: "release_lease", lease_id: "lease-close-1", key },
            },
            {
              session_id: "thumb-sess-close",
              generation: 2,
              task_id: 802,
              work: { kind: "evict_cache_entry", key },
            },
          );
          thumbs.__pushFact({ kind: "work.release_lease", json: "{}" });
          while (tPending.length > 0 || !thumbAcks.some((r) => Number(r.taskId) === 802)) {
            await new Promise((resolve) => {
              const check = () => {
                if (tPending.length === 0 && thumbAcks.some((r) => Number(r.taskId) === 802)) {
                  tWaiters.delete(check);
                  resolve();
                }
              };
              tWaiters.add(check);
            });
          }
          return origClose();
        };
        return thumbs;
      };
      return app;
    };

    const mp = createMediaProtocolController({
      releaseReference: harness.bindings.releaseReference,
    });
    const host = createElectronRustHost({
      bindings: harness.bindings,
      mediaProtocol: mp,
      cacheRoot: tempRoot,
      coalesceMs: 0,
      onSnapshotBatch: (batch) => {
        if (closingPhase) {
          for (const u of batch.updates) {
            if (u.domain === "thumbnails" || u.domain === "workspace") {
              publishedDuringClose.push(u);
            }
          }
        }
      },
    });

    await host.connect({ mode: "openExisting", root: "/tmp/lib-14", workspaceId: "ws-14" });
    await liveWsAcked.promise;

    expect(wsReplies[0].reply).toEqual({
      kind: "directive_completed",
      directive_kind: "open_media_in_pane",
      target: "pane-m1",
      error: null,
    });

    const report = await host.close();
    expect(report.clean).toBe(true);
    expect(wsReplies.map((r) => r.reply)).toEqual([
      { kind: "directive_completed", directive_kind: "open_media_in_pane", target: "pane-m1", error: null },
      { kind: "directive_completed", directive_kind: "stop_audio_track", target: "pane-m1", error: null },
      { kind: "directive_completed", directive_kind: "clone_view_session", target: "v2", error: null },
    ]);
    expect(wsAcks.map((r) => Number(r.taskId))).toEqual([701, 702, 703]);
    expect(thumbReplies.map((r) => r.reply.kind)).toEqual(["lease_released", "cache_evicted"]);
    expect(thumbAcks.map((r) => Number(r.taskId))).toEqual([801, 802]);
    expect(publishedDuringClose).toEqual([]);
    expect(harness.handleStats().liveCount).toBe(0);
  });

  test("Review #15: dispatchViewRowAction forwards UI-presented UiRowActionTarget verbatim instead of fabricating from latest host snapshot", async () => {
    const harness = createMockFfiHarness();
    let capturedTarget = null;

    const origFromLibrary = harness.bindings.trove_ffi.TroveUiApp.fromLibrary;
    harness.bindings.trove_ffi.TroveUiApp.fromLibrary = (lib, nodeId, cmdPath) => {
      const app = origFromLibrary(lib, nodeId, cmdPath);
      const origOpenView = app.openView.bind(app);
      app.openView = async (paneId, viewId) => {
        const view = await origOpenView(paneId, viewId);
        // Host already moved on to a NEWER work_id & binding for row-1!
        view.snapshot = () => ({
          revision: 5n,
          generation: 2n,
          json: JSON.stringify({
            paneId,
            viewId,
            rows: [
              {
                row_id: "row-1",
                file_id: "file-newer-99",
                work_id: "work-newer-99",
                media_binding: { binding_id: "bind-newer-99" },
              },
            ],
          }),
        });
        return view;
      };
      const origOpenAc = app.openActionCenter.bind(app);
      app.openActionCenter = () => {
        const ac = origOpenAc();
        ac.dispatchViewRowAction = async (_view, target) => {
          capturedTarget = target;
          return {
            revision: 3n,
            generation: 0n,
            json: JSON.stringify({ commands: {}, active_by_entity: {}, unresolved_count: 0, closed: false }),
          };
        };
        return ac;
      };
      return app;
    };

    const mp = createMediaProtocolController({
      releaseReference: harness.bindings.releaseReference,
    });
    const host = createElectronRustHost({
      bindings: harness.bindings,
      mediaProtocol: mp,
      cacheRoot: tempRoot,
    });

    await host.connect({ mode: "openExisting", root: "/tmp/lib-15", workspaceId: "ws-15" });
    await host.openPaneSession({ domain: "view", paneId: "vs-15", viewId: "recent_imports" });

    // Renderer sends the OLDER presented row target so Rust OCC VersionChanged can detect staleness!
    await host.dispatchViewRowAction({
      paneId: "vs-15",
      rowId: "row-1",
      actionKey: "work.rate",
      commandId: "0194b1a0-0000-7000-8000-000000000015",
      payloadJson: '{"stars":5}',
      target: {
        rowId: "row-1",
        itemId: "file-presented-old",
        workId: "work-presented-old",
        bindingJson: '{"binding_id":"bind-presented-old"}',
      },
    });

    expect(capturedTarget).toEqual({
      rowId: "row-1",
      itemId: "file-presented-old",
      workId: "work-presented-old",
      bindingJson: '{"binding_id":"bind-presented-old"}',
    });

    const report = await host.close();
    expect(report.clean).toBe(true);
    expect(harness.handleStats().liveCount).toBe(0);
  });

  test("Review #17: completeHostWork reconciles Busy & lost-receipt via reconcileWork()/workDisposition() AND viewEditor serializes ops & validates checkpoint.commandId", async () => {
    const harness = createMockFfiHarness({ libraryIdentity: "lib:v1:review-17" });
    const ackedRefs = [];
    const reconcileCalls = [];
    const busyRecovered = createSignal();
    const lostReceiptRecovered = createSignal();
    const editorOrder = [];
    const confirmedCheckpoints = [];

    const origFromLibrary = harness.bindings.trove_ffi.TroveUiApp.fromLibrary;
    harness.bindings.trove_ffi.TroveUiApp.fromLibrary = (lib, nodeId, cmdPath) => {
      const app = origFromLibrary(lib, nodeId, cmdPath);
      app.saveAsLibraryIdentity = () => "lib:v1:review-17";

      let exportedLedger = JSON.stringify({
        version: 1,
        library_identity: "lib:v1:review-17",
        workspace_id: "ws-17",
        entries: [{ command_id: "cmd-valid-1" }],
      });
      app.exportPendingSaveAsLedgerJson = () => exportedLedger;

      const origOpenWs = app.openWorkspaceWithStore.bind(app);
      app.openWorkspaceWithStore = (persistedJson, storePath) => {
        const ws = origOpenWs(persistedJson, storePath);
        let attemptsByTask = new Map();
        const pending = [
          {
            session_id: "ws-17-sess",
            generation: 1,
            task_id: 901,
            work: { kind: "stop_audio_track", pane_id: "pane-busy" },
          },
          {
            session_id: "ws-17-sess",
            generation: 1,
            task_id: 902,
            work: { kind: "stop_audio_track", pane_id: "pane-lost-receipt" },
          },
        ];
        ws.pendingWorkJson = () => JSON.stringify(pending);
        ws.completeWorkJson = async (taskRef) => {
          const tid = Number(taskRef.taskId);
          const attempt = (attemptsByTask.get(tid) ?? 0) + 1;
          attemptsByTask.set(tid, attempt);
          if (tid === 901 && attempt === 1) {
            return {
              disposition: "Busy",
              state: {
                snapshot: { revision: 1n, generation: 1n, json: JSON.stringify({ panes: [] }) },
                unacknowledged: [],
              },
            };
          }
          if (tid === 902 && attempt === 1) {
            // Simulate lost receipt after Rust already accepted task 902!
            throw new Error("simulated transport dropped completion receipt");
          }
          return {
            disposition: "Accepted",
            state: {
              snapshot: { revision: BigInt(tid), generation: 1n, json: JSON.stringify({ panes: [] }) },
              unacknowledged: [taskRef],
            },
          };
        };
        ws.reconcileWork = async () => {
          reconcileCalls.push("reconcile");
          return {
            snapshot: { revision: 902n, generation: 1n, json: JSON.stringify({ panes: [] }) },
            unacknowledged: attemptsByTask.has(902)
              ? [{ sessionId: "ws-17-sess", generation: 1n, taskId: 902n }]
              : [],
          };
        };
        ws.workDisposition = (taskRef) => {
          const tid = Number(taskRef.taskId);
          if (tid === 901) return "Retry";
          if (tid === 902) return "Accepted";
          return "Retired";
        };
        ws.acknowledgeWork = (taskRef) => {
          ackedRefs.push(Number(taskRef.taskId));
          if (Number(taskRef.taskId) === 901) busyRecovered.resolve();
          if (Number(taskRef.taskId) === 902) lostReceiptRecovered.resolve();
          return true;
        };
        return ws;
      };

      const origOpenEditor = app.openViewEditor.bind(app);
      app.openViewEditor = async (existingViewId, canPublishMounts) => {
        const ed = await origOpenEditor(existingViewId, canPublishMounts);
        let activeCheckpoint = null;
        let firstDispatchGate = createSignal();
        let firstDispatchEntered = createSignal();
        ed.__firstDispatchGate = firstDispatchGate;
        ed.__firstDispatchEntered = firstDispatchEntered;

        ed.dispatchJson = async (intentJson) => {
          const parsed = JSON.parse(intentJson);
          editorOrder.push(`start:${parsed.kind}:${parsed.tag ?? ""}`);
          if (parsed.tag === "first") {
            firstDispatchEntered.resolve();
            await firstDispatchGate.promise;
          }
          if (parsed.kind === "save_as_bad_cmd") {
            activeCheckpoint = {
              token: "tok-bad",
              commandId: "cmd-NOT-IN-LEDGER",
              libraryIdentity: "lib:v1:review-17",
            };
          } else if (parsed.kind === "save_as_missing_cmd") {
            activeCheckpoint = {
              token: "tok-missing",
              commandId: "",
              libraryIdentity: "lib:v1:review-17",
            };
          } else {
            activeCheckpoint = null;
          }
          editorOrder.push(`end:${parsed.kind}:${parsed.tag ?? ""}`);
          return { revision: 5n, generation: 1n, json: JSON.stringify({ phase: "editing" }) };
        };
        ed.saveAsCheckpoint = () => activeCheckpoint;
        ed.confirmSaveAsCheckpoint = (token, committed) => {
          confirmedCheckpoints.push({ token, committed });
          activeCheckpoint = null;
          return true;
        };
        return ed;
      };
      return app;
    };

    const mp = createMediaProtocolController({
      releaseReference: harness.bindings.releaseReference,
    });
    const host = createElectronRustHost({
      bindings: harness.bindings,
      mediaProtocol: mp,
      cacheRoot: tempRoot,
      coalesceMs: 0,
    });

    await host.connect({ mode: "openExisting", root: "/tmp/lib-17", workspaceId: "ws-17" });
    await Promise.all([busyRecovered.promise, lostReceiptRecovered.promise]);

    expect(reconcileCalls.length).toBeGreaterThanOrEqual(2);
    expect(ackedRefs).toContain(901);
    expect(ackedRefs).toContain(902);

    // Verify per-editor serialization queue prevents overlapping dispatches!
    await host.openViewEditor({ existingViewId: "recent_imports" });
    const ed = harness.sessions.viewEditor;
    const p1 = host.dispatch({
      domain: "viewEditor",
      intent: { kind: "set_name", tag: "first", name: "A" },
    });
    const p2 = host.dispatch({
      domain: "viewEditor",
      intent: { kind: "set_name", tag: "second", name: "B" },
    });
    await ed.__firstDispatchEntered.promise;
    for (let i = 0; i < 6; i += 1) await Promise.resolve();
    expect(editorOrder).toEqual(["start:set_name:first"]);
    ed.__firstDispatchGate.resolve();
    await Promise.all([p1, p2]);
    expect(editorOrder).toEqual([
      "start:set_name:first",
      "end:set_name:first",
      "start:set_name:second",
      "end:set_name:second",
    ]);

    // Verify SaveAsCheckpoint rejects unlisted & missing commandId fail-closed (confirming null)!
    await expect(
      host.dispatch({ domain: "viewEditor", intent: { kind: "save_as_bad_cmd" } }),
    ).rejects.toThrow("missing checkpoint commandId");
    await expect(
      host.dispatch({ domain: "viewEditor", intent: { kind: "save_as_missing_cmd" } }),
    ).rejects.toThrow("missing commandId");
    expect(confirmedCheckpoints).toEqual([
      { token: "tok-bad", committed: null },
      { token: "tok-missing", committed: null },
    ]);

    const report = await host.close();
    expect(report.clean).toBe(true);
    expect(harness.handleStats().liveCount).toBe(0);
  });
});

describe("Wave 3C: TroveUiCoordinatorHandle + Dual-Class TroveUiCommandJournal restart & lost-receipt recovery", () => {
  test.each(["omitted", "null"])("coordinator keeps the ready media URL across late dispatch and stream snapshots (%s)", async (format) => {
    const inactive = { active_media_generation: format === "omitted" ? undefined : null };
    const hostFailure = createSignal();
    const harness = createMockFfiHarness({ enableCoordinator: true });
    const mediaProtocol = createMediaProtocolController({ releaseReference: harness.bindings.releaseReference });
    const tracker = createBatchTracker();
    const host = createElectronRustHost({
      bindings: harness.bindings,
      mediaProtocol,
      cacheRoot: tempRoot,
      onSnapshotBatch: tracker.onSnapshotBatch,
      onHostError: hostFailure.resolve,
      coalesceMs: 0,
    });
    await host.connect({ mode: "openExisting", root: "/tmp/lib", workspaceId: "ws-media" });
    try {
      const coord = harness.sessions.coordinator;
      const entered = createSignal();
      const release = createSignal();
      const target = { row_id: "clip-2", file_id: "clip-2", media_kind: "video" };
      let current = {
        media_generation: 2, ...inactive, current_target: target,
        close_phase: { phase: "idle" }, playback_state: { state: "playing" },
      };
      const earlier = JSON.stringify(current);
      coord.mediaStageSnapshotJson = () => {
        if (!current) throw new Error("media pane is not active");
        return JSON.stringify(current);
      };
      coord.activeMediaForPane = () =>
        current?.active_media_generation ? harness.makeMediaHandle("clip-2", 1024) : null;
      coord.dispatchMediaStageJson = async () => {
        entered.resolve();
        await release.promise;
        return earlier;
      };
      const paneId = await host.openMediaFromView({ tabId: "tab-1", viewPaneId: "pane-1", target });
      const stream = coord.mediaStageStatesJson(paneId);
      const dispatch = host.dispatch({
        domain: "mediaStage", handleId: paneId, intent: { kind: "play" },
      });
      await entered.promise;
      current = { ...current, active_media_generation: 2 };
      stream.push(coord.mediaStageSnapshotJson(paneId));
      await tracker.waitFor((batches) =>
        batches.some((b) => b.updates.some((u) => u.handleId === paneId && u.mediaStream?.url)),
      );
      const snapshot = () => host.getSnapshot("mediaStage", paneId);
      const url = snapshot().mediaStream.url;
      release.resolve();
      await dispatch;
      const afterDispatch = snapshot();

      // The next pull proves the pump consumed the late event even if it discarded it.
      const next = stream.next;
      const deliver = async (json) => {
        const consumed = createSignal();
        stream.next = () => {
          consumed.resolve();
          return next();
        };
        stream.push(json);
        expect(await Promise.race([consumed.promise, hostFailure.promise])).toBeUndefined();
      };
      await deliver(earlier);
      const afterOpening = snapshot();
      await deliver(JSON.stringify({ ...current, media_generation: 1, active_media_generation: 1 }));
      const ready = coord.mediaStageSnapshotJson(paneId);
      const response = await mediaProtocol.handleRequest(
        new Request(url, { headers: { Range: "bytes=0-15" } }),
      );
      expect(response.status).toBe(206);
      expect((await response.arrayBuffer()).byteLength).toBe(16);
      for (const cursor of [afterDispatch, afterOpening, snapshot()]) {
        expect(cursor.payloadJson).toBe(ready);
        expect(cursor.mediaStream?.url === url).toBe(true);
      }

      const error = JSON.stringify({
        ...current, ...inactive, playback_state: { state: "error" },
      });
      await deliver(error);
      expect(snapshot().payloadJson).toBe(error);

      // Rust may retire a pane while its final state is still in the JS stream.
      const closing = JSON.stringify({
        ...current, ...inactive, close_phase: { phase: "draining_reads" },
      });
      current = null;
      await deliver(closing);
      expect(snapshot().payloadJson).toBe(closing);
      expect(snapshot().mediaStream).toBeNull();
      await host.dispatch({ domain: "workspace", intent: { kind: "close_pane", pane_id: paneId } });
      expect(snapshot()).toBeNull();
      expect((await mediaProtocol.handleRequest(new Request(url, { method: "HEAD" }))).status).toBe(404);
    } finally {
      await host.close();
    }
    expect(harness.handleStats().liveCount).toBe(0);
  });

  test("wires TroveUiCoordinatorHandle (reconcilePanes, openMediaFromView, lookupWorkRatingContext, reportPaneThumbnailRange, column prefs, R2 close)", async () => {
    const harness = createMockFfiHarness({
      enableCoordinator: true,
      workRatingContexts: {
        "work-42": {
          work_id: "work-42",
          expected_version: [{ peer_id: "9007199254740993", counter: 12 }],
          previous_rating100: 80,
          binding_id: "bind-42",
        },
      },
    });
    const mp = createMediaProtocolController({ releaseReference: harness.bindings.releaseReference });
    const host = createElectronRustHost({
      bindings: harness.bindings,
      mediaProtocol: mp,
      cacheRoot: tempRoot,
    });

    const conn = await host.connect({
      mode: "openExisting",
      root: "/tmp/lib-coord",
      workspaceId: "ws-coord",
      nodeId: "node-coord",
    });
    expect(conn.coordinatorAttached).toBe(true);
    expect(host.getStats().coordinatorAttached).toBe(true);
    expect(host.getStats().commandJournalAttached).toBe(true);

    // P0-1: ZERO duplicate standalone sessions opened when `openCoordinator` is attached!
    expect(harness.eventsLog).not.toContain("open:workspace");
    expect(harness.eventsLog).not.toContain("open:connection");
    expect(harness.eventsLog).not.toContain("open:actionCenter");
    expect(harness.eventsLog).not.toContain("open:thumbnails");
    expect(harness.eventsLog).not.toContain("open:inspector");
    // The writer lock must never be taken from synchronous N-API snapshot delivery.
    expect(harness.eventsLog).toContain("attachStoragePort");
    expect(harness.eventsLog).toContain("openCommandJournalWithPort");
    expect(harness.eventsLog).not.toContain("openCommandJournal");

    // Initial connect already spawned view pane-1 ("vs-1") and drained same-session coordinator thumbnail batch!
    expect(host.getSnapshot("view", "vs-1")).not.toBeNull();
    expect(harness.sessions.coordinator.__calls.some((c) => c.op === "acknowledge_thumbnail_batch")).toBe(true);

    // 1. Work rating context lookup delegates strictly to Rust coordinator
    expect(host.lookupWorkRatingContext({ workId: "work-42" })).toEqual({
      work_id: "work-42",
      expected_version: [{ peer_id: "9007199254740993", counter: 12 }],
      previous_rating100: 80,
      binding_id: "bind-42",
    });
    expect(host.lookupWorkRatingContext({ workId: "work-missing" })).toBeNull();

    // A pending coordinator snapshot must not create a second checkpoint on the JS thread.
    const priorSyncs = harness.eventsLog.filter((event) => event.startsWith("journal:syncFromActionSnapshot:"));
    await host.dispatch({
      domain: "actionCenter",
      intent: {
        kind: "rate_work", command_id: "coord-rate", work_id: "work-42",
        input: { kind: "stars", stars: 4 }, previous_rating100: null,
      },
    });
    expect(harness.eventsLog).not.toContain("journal:recordOrdinary:coord-rate");
    expect(harness.eventsLog.filter((event) => event.startsWith("journal:syncFromActionSnapshot:"))).toEqual(priorSyncs);

    // 2. View -> Workspace -> MediaStage opening & pane reconciliation (real PaneReconcileSummary!)
    const mediaPaneId = await host.openMediaFromView({
      tabId: "tab-1",
      viewPaneId: "pane-1",
      target: {
        session_id: "vs-1",
        query_generation: 1,
        row_id: "r-1",
        title: "Clip.mp4",
        file_id: "f-1",
        expected_hash: "h-1",
        expected_size: 1024,
        media_kind: "video",
      },
    });
    expect(mediaPaneId).toBe("media-pane-1");
    expect(JSON.parse(host.getSnapshot("mediaStage", "media-pane-1").payloadJson).current_target.row_id).toBe("r-1");
    const rec = await host.reconcilePanes();
    expect(Array.isArray(rec.spawned_view_panes)).toBe(true);
    expect(Array.isArray(rec.retirement_errors)).toBe(true);
    expect(rec.retirement_errors).toEqual([]);

    // 3. Multi-pane thumbnail range report
    await host.reportPaneThumbnailRange({
      paneId: "pane-1",
      visibleStart: 10,
      visibleEnd: 30,
      prefetchPad: 6,
      derivationKind: "image_preview",
      pixelTier: "small",
    });

    // 4. List column preferences (real `{ columns: ListColumnSpec[] }` under `"list_column_preferences"`) persist across restart!
    const canonicalPrefs = {
      columns: [
        { field_key: "work.title", label: "Title", width: 340, min_width: 160, sortable: true, compact_priority: 0 },
        { field_key: "work.size", label: "Size", width: 120, min_width: 80, sortable: true, compact_priority: 2 },
      ],
    };
    host.saveListColumnPreferences({
      viewKey: "recent_imports",
      prefs: canonicalPrefs,
    });
    expect(host.loadListColumnPreferences({ viewKey: "recent_imports" })).toEqual(canonicalPrefs);

    // Pane retirement via coordinator workspace close_pane
    await host.dispatch({ domain: "workspace", intent: { kind: "close_pane", pane_id: "media-pane-1" } });
    expect(host.getSnapshot("mediaStage", "media-pane-1")).toBeNull();

    const report1 = await host.close();
    expect(report1.clean).toBe(true);
    expect(harness.eventsLog).toContain("close:TroveUiCoordinatorHandle");
    expect(harness.handleStats().liveCount).toBe(0);

    // Restart fresh host instance -> persisted column prefs survive on disk!
    const harness2 = createMockFfiHarness({ enableCoordinator: true });
    const mp2 = createMediaProtocolController({ releaseReference: harness2.bindings.releaseReference });
    const host2 = createElectronRustHost({
      bindings: harness2.bindings,
      mediaProtocol: mp2,
      cacheRoot: tempRoot,
    });
    await host2.connect({
      mode: "openExisting",
      root: "/tmp/lib-coord",
      workspaceId: "ws-coord",
      nodeId: "node-coord",
    });
    expect(host2.loadListColumnPreferences({ viewKey: "recent_imports" })).toEqual(canonicalPrefs);
    const report2 = await host2.close();
    expect(report2.clean).toBe(true);
    expect(harness2.handleStats().liveCount).toBe(0);
  });

  test("recovers BOTH Save-As and ordinary commands (rating, undo, frozen target) by original command_id across lost-receipt AND host restart", async () => {
    const libraryIdentity = "lib:v1:dual-recovery";
    const connectCfg = {
      mode: "openExisting",
      root: "/tmp/lib-dual",
      workspaceId: "ws-dual",
      nodeId: "node-dual",
    };

    // Session 1: dispatch ordinary rating + undo + frozen target (simulating lost-receipt error on rating)
    // AND Save-As checkpoint commit -> crash/restart!
    const harness1 = createMockFfiHarness({ libraryIdentity });
    const origFromLib = harness1.bindings.trove_ffi.TroveUiApp.fromLibrary;
    harness1.bindings.trove_ffi.TroveUiApp.fromLibrary = (lib, nodeId, cmdPath) => {
      const app = origFromLib(lib, nodeId, cmdPath);
      let exportedLedger = JSON.stringify({
        version: 1,
        library_identity: libraryIdentity,
        workspace_id: "ws-dual",
        entries: [],
      });
      app.exportPendingSaveAsLedgerJson = () => exportedLedger;

      const origOpenAc = app.openActionCenter.bind(app);
      app.openActionCenter = () => {
        const ac = origOpenAc();
        ac.dispatchJson = async (intentJson) => {
          const parsed = JSON.parse(intentJson);
          if (parsed.command_id === "cmd-rate-lost-receipt") {
            throw new Error("simulated transport dropped receipt after write");
          }
          // Return pending snapshot so undo & frozen-target remain unresolved until restart!
          const cid = parsed.command_id ?? parsed.new_command_id;
          return {
            revision: 3n,
            generation: 0n,
            json: JSON.stringify({
              commands: { [cid]: { command_id: cid, status: { status: "pending" } } },
            }),
          };
        };
        return ac;
      };

      const origOpenEd = app.openViewEditor.bind(app);
      app.openViewEditor = async (existingViewId, canPublish) => {
        const ed = await origOpenEd(existingViewId, canPublish);
        let activeCp = null;
        ed.dispatchJson = async (intentJson) => {
          const parsed = JSON.parse(intentJson);
          if (parsed.kind === "save_as") {
            exportedLedger = JSON.stringify({
              version: 1,
              library_identity: libraryIdentity,
              workspace_id: "ws-dual",
              entries: [
                {
                  key: { workspace_id: "ws-dual", source_item_id: existingViewId },
                  command: {
                    command_id: parsed.command_id,
                    source_item_id: existingViewId,
                    new_name: parsed.new_name,
                    spec: { version: 1, name: parsed.new_name, source: { kind: "Works" }, presentation: { layout: "list" } },
                    awaiting_reconcile: true,
                    reason: null,
                  },
                },
              ],
            });
            activeCp = {
              token: "tok-dual-1",
              commandId: parsed.command_id,
              libraryIdentity,
            };
          }
          return { revision: 2n, generation: 0n, json: JSON.stringify({ phase: "saving" }) };
        };
        ed.saveAsCheckpoint = () => activeCp;
        ed.confirmSaveAsCheckpoint = (tok, raw) => {
          if (!activeCp || tok !== activeCp.token || !raw) return false;
          activeCp = null;
          return true;
        };
        return ed;
      };
      return app;
    };

    const mp1 = createMediaProtocolController({ releaseReference: harness1.bindings.releaseReference });
    const host1 = createElectronRustHost({
      bindings: harness1.bindings,
      mediaProtocol: mp1,
      cacheRoot: tempRoot,
    });
    await host1.connect(connectCfg);

    // 1. Ordinary rating command hits lost-receipt error -> journal retains it as unknown_awaiting_reconcile!
    await expect(
      host1.dispatch({
        domain: "actionCenter",
        intent: {
          kind: "rate_work",
          command_id: "cmd-rate-lost-receipt",
          work_id: "work-9",
          expected_version: [{ peer_id: "1", counter: 5 }],
          input: { stars: 5 },
          previous_rating100: 60,
        },
      }),
    ).rejects.toThrow("dropped receipt");

    // 2. Ordinary undo command stays pending across host close/restart
    await host1.dispatch({
      domain: "actionCenter",
      intent: {
        kind: "dispatch_undo",
        new_command_id: "cmd-undo-pending-1",
        undo_token: {
          original_command_id: "cmd-rate-prev",
          work_id: "work-9",
          restore_rating100: 60,
          confirmed_version: [{ peer_id: "1", counter: 6 }],
        },
      },
    });

    // 3. Ordinary frozen-target command stays pending across host close/restart
    await host1.dispatch({
      domain: "actionCenter",
      intent: {
        kind: "dispatch",
        command_id: "cmd-frozen-pending-1",
        category: "work_write",
        action_key: "work.tag",
        frozen: { target_entity_id: "work-9", binding_id: "bind-9", params: { tag: "fav" } },
        idempotent_reconcilable: true,
      },
    });

    // 4. Class A Save-As checkpoint commits durably into Rust command journal + ledger
    await host1.openViewEditor({ existingViewId: "recent_imports" });
    await host1.dispatch({
      domain: "viewEditor",
      intent: { kind: "save_as", command_id: "cmd-save-as-dual-1", new_name: "Pinned Favorites" },
    });

    const close1 = await host1.close();
    expect(close1.clean).toBe(true);
    expect(harness1.handleStats().liveCount).toBe(0);

    // Session 2 (fresh Electron Rust host restart): recover ALL commands strictly by original command_id!
    const harness2 = createMockFfiHarness({ libraryIdentity });
    const mp2 = createMediaProtocolController({ releaseReference: harness2.bindings.releaseReference });
    const host2 = createElectronRustHost({
      bindings: harness2.bindings,
      mediaProtocol: mp2,
      cacheRoot: tempRoot,
    });
    await host2.connect(connectCfg);

    const recoveredOrdinary = host2.listPendingOrdinaryCommands();
    expect(recoveredOrdinary.map((e) => e.command_id).sort()).toEqual([
      "cmd-frozen-pending-1",
      "cmd-rate-lost-receipt",
      "cmd-undo-pending-1",
    ]);
    // Every unresolved ordinary command is deterministically marked unknown_awaiting_reconcile on restart!
    expect(recoveredOrdinary.every((e) => e.status === "unknown_awaiting_reconcile")).toBe(true);
    expect(recoveredOrdinary.find((e) => e.command_id === "cmd-frozen-pending-1")?.frozen.binding_id).toBe("bind-9");

    // Save-As entry is recoverable strictly by original command_id!
    const recoveredSaveAs = host2.findPendingSaveAsByCommandId("cmd-save-as-dual-1");
    expect(recoveredSaveAs).not.toBeNull();
    expect(recoveredSaveAs.command.command_id).toBe("cmd-save-as-dual-1");
    expect(recoveredSaveAs.command.new_name).toBe("Pinned Favorites");

    const close2 = await host2.close();
    expect(close2.clean).toBe(true);
    expect(harness2.handleStats().liveCount).toBe(0);
  });

  test("P0-2: Electron production daemon & paired management wire openPortableManagementUnix / openPortableManagementPairedLibrary and pump portable.statesJson() cancelled before close", async () => {
    const harness = createMockFfiHarness();
    const mp = createMediaProtocolController({ releaseReference: harness.bindings.releaseReference });
    const tracker = createBatchTracker();

    // Production configuration: NO custom managementWorkExecutor or managementTransport override!
    const host = createElectronRustHost({
      bindings: harness.bindings,
      mediaProtocol: mp,
      cacheRoot: tempRoot,
      onSnapshotBatch: tracker.onSnapshotBatch,
      coalesceMs: 0,
    });

    const conn = await host.connect({
      mode: "daemon",
      platformSock: "/tmp/platform.sock",
      managementSock: "/tmp/mgmt-prod.sock",
      workspaceId: "ws-prod-mgmt",
      nodeId: "node-prod",
    });
    expect(conn.portableManagementAttached).toBe(true);
    expect(harness.eventsLog).toContain("openPortableManagementUnix:/tmp/mgmt-prod.sock:ws-prod-mgmt");

    // Push async transport update over `portable.statesJson()` -> MUST publish to subscriptions/routes/activity!
    const mgmtUnix = harness.sessions.portableManagement;
    mgmtUnix.__pushAsyncState({
      route_generation: 2,
      subscriptions: { groups: [{ provider_id: "unix.async.provider" }] },
      routes: { pools: [{ id: "unix-async-pool" }] },
      activity: { jobs: [{ run_command_id: "unix-async-job" }] },
    });
    await tracker.waitFor(
      (batches) =>
        batches.some((b) =>
          b.updates.some((u) => u.domain === "subscriptions" && u.payloadJson.includes("unix.async.provider")),
        ),
    );
    expect(JSON.parse(host.getSnapshot("routes", "default").payloadJson).pools[0].id).toBe("unix-async-pool");
    expect(JSON.parse(host.getSnapshot("activity", "default").payloadJson).jobs[0].run_command_id).toBe("unix-async-job");

    // Paired management in production (no custom override) wires `openPortableManagementPairedLibrary`!
    const paired = await host.attachPairedManagement({
      nodeId: "nas-prod-1",
      platformSock: "/tmp/platform.sock",
      workspaceId: "ws-prod-mgmt",
      pairingId: "pair-prod-1",
      managementToken: "prod-mgmt-token",
    });
    expect(paired.portableManagementAttached).toBe(true);
    expect(harness.eventsLog).toContain("openPortableManagementPairedLibrary:nas-prod-1:ws-prod-mgmt");
    // Previous Unix portable states stream MUST be cancelled BEFORE closing the Unix handle!
    const cancelUnixIdx = harness.eventsLog.indexOf("cancel:portableManagement:states(unix_native:ws-prod-mgmt)");
    const closeUnixIdx = harness.eventsLog.indexOf("close:TroveUiPortableManagement(unix_native:ws-prod-mgmt)");
    expect(cancelUnixIdx).toBeGreaterThanOrEqual(0);
    expect(closeUnixIdx).toBeGreaterThan(cancelUnixIdx);

    // Async update from paired portable handle also streams via `statesJson()`!
    const mgmtPaired = harness.sessions.portableManagement;
    mgmtPaired.__pushAsyncState({
      route_generation: 3,
      routes: { pools: [{ id: "paired-async-pool" }] },
    });
    await tracker.waitFor(
      (batches) =>
        batches.some((b) =>
          b.updates.some((u) => u.domain === "routes" && u.payloadJson.includes("paired-async-pool")),
        ),
    );

    const closeReport = await host.close();
    expect(closeReport.clean).toBe(true);
    const cancelPairedIdx = harness.eventsLog.indexOf("cancel:portableManagement:states(paired_native:nas-prod-1)");
    const closePairedIdx = harness.eventsLog.indexOf("close:TroveUiPortableManagement(paired_native:nas-prod-1)");
    expect(cancelPairedIdx).toBeGreaterThanOrEqual(0);
    expect(closePairedIdx).toBeGreaterThan(cancelPairedIdx);
    expect(harness.handleStats().liveCount).toBe(0);
  });

  test("P0-3 & P0-5: Save-As reconcile reuses durable entry without Conflict & settles via settleSaveAsCommand; async ActionCenter stream settles journal and non-transport rejection removes command", async () => {
    const libraryIdentity = "lib:v1:p03-p05";
    const connectCfg = {
      mode: "openExisting",
      root: "/tmp/lib-p03-p05",
      workspaceId: "ws-p03-p05",
      nodeId: "node-p03-p05",
    };

    const makeHarness = (settleOnReconcile = false) => {
      const h = createMockFfiHarness({ libraryIdentity });
      const origFromLib = h.bindings.trove_ffi.TroveUiApp.fromLibrary;
      h.bindings.trove_ffi.TroveUiApp.fromLibrary = (lib, nodeId, cmdPath) => {
        const app = origFromLib(lib, nodeId, cmdPath);
        let exportedLedger = JSON.stringify({
          version: 1,
          library_identity: libraryIdentity,
          workspace_id: "ws-p03-p05",
          entries: [],
        });
        app.exportPendingSaveAsLedgerJson = () => exportedLedger;
        app.restorePendingSaveAsLedgerJson = (raw) => {
          exportedLedger = raw;
          h.eventsLog.push("restorePendingSaveAsLedgerJson");
        };

        const origOpenAc = app.openActionCenter.bind(app);
        app.openActionCenter = () => {
          const ac = origOpenAc();
          ac.dispatchJson = async (intentJson) => {
            const parsed = JSON.parse(intentJson);
            if (parsed.command_id === "cmd-perm-denied") {
              const err = new Error("read-only permission denied");
              err.variant = "PermissionDenied";
              throw err;
            }
            if (parsed.command_id === "cmd-transport-fail") {
              const err = new Error("connection reset by peer");
              err.variant = "Unavailable";
              throw err;
            }
            return {
              revision: 2n,
              generation: 0n,
              json: JSON.stringify({
                commands: {
                  [parsed.command_id]: { command_id: parsed.command_id, status: { status: "pending" } },
                },
              }),
            };
          };
          return ac;
        };

        const origOpenEd = app.openViewEditor.bind(app);
        app.openViewEditor = async (existingViewId, canPublish) => {
          const ed = await origOpenEd(existingViewId, canPublish);
          let activeCp = null;
          ed.dispatchJson = async (intentJson) => {
            const parsed = JSON.parse(intentJson);
            if (parsed.kind === "save_as") {
              exportedLedger = JSON.stringify({
                version: 1,
                library_identity: libraryIdentity,
                workspace_id: "ws-p03-p05",
                entries: [
                  [
                    { workspace_id: "ws-p03-p05", source_item_id: existingViewId },
                    {
                      command_id: parsed.command_id,
                      source_item_id: existingViewId,
                      new_name: parsed.new_name,
                      awaiting_reconcile: true,
                    },
                  ],
                ],
              });
              activeCp = { token: "tok-p03-1", commandId: parsed.command_id, libraryIdentity };
            } else if (parsed.kind === "reconcile_pending_save_as" && settleOnReconcile) {
              // Rust emits a checkpoint during reconcile with the SAME (key, command_id),
              // then clears exportedLedger once `confirmSaveAsCheckpoint` commits!
              activeCp = { token: "tok-p03-reconcile", commandId: "cmd-sa-p03", libraryIdentity };
            }
            return { revision: 3n, generation: 0n, json: JSON.stringify({ phase: "editing" }) };
          };
          ed.saveAsCheckpoint = () => activeCp;
          ed.confirmSaveAsCheckpoint = (tok, raw) => {
            if (!activeCp || tok !== activeCp.token || !raw) return false;
            const wasReconcile = tok === "tok-p03-reconcile";
            activeCp = null;
            if (wasReconcile && settleOnReconcile) {
              exportedLedger = JSON.stringify({
                version: 1,
                library_identity: libraryIdentity,
                workspace_id: "ws-p03-p05",
                entries: [],
              });
            }
            return true;
          };
          return ed;
        };
        return app;
      };
      return h;
    };

    // Session 1:
    // (a) Non-transport `PermissionDenied` rejection -> MUST remove command (NOT mark unknown!)
    // (b) Transport `Unavailable` rejection -> MUST mark pending command unknown!
    // (c) Async `ActionCenter` stream snapshot transitioning a pending command -> `succeeded` MUST settle journal!
    // (d) Save-As checkpoint commits durably!
    const h1 = makeHarness(false);
    const mp1 = createMediaProtocolController({ releaseReference: h1.bindings.releaseReference });
    const tracker1 = createBatchTracker();
    const host1 = createElectronRustHost({
      bindings: h1.bindings,
      mediaProtocol: mp1,
      cacheRoot: tempRoot,
      onSnapshotBatch: tracker1.onSnapshotBatch,
      coalesceMs: 0,
    });
    await host1.connect(connectCfg);

    // Dispatch pending command that will settle ASYNCHRONOUSLY via states() stream!
    await host1.dispatch({
      domain: "actionCenter",
      intent: {
        kind: "rate_work",
        command_id: "cmd-async-settled",
        work_id: "work-1",
        expected_version: [{ peer_id: "1", counter: 1 }],
        input: { kind: "stars", stars: 5 },
      },
    });
    expect(host1.listPendingOrdinaryCommands().map((e) => e.command_id)).toContain("cmd-async-settled");

    // Push async ActionCenter stream update settling `cmd-async-settled` -> `succeeded`!
    h1.sessions.actionCenter.__pushState(
      JSON.stringify({
        commands: {
          "cmd-async-settled": { command_id: "cmd-async-settled", status: { status: "succeeded" } },
        },
      }),
      0,
      5,
    );
    await tracker1.waitFor(
      (batches) =>
        batches.some((b) =>
          b.updates.some((u) => u.domain === "actionCenter" && u.payloadJson.includes('"succeeded"')),
        ),
    );
    expect(host1.listPendingOrdinaryCommands().map((e) => e.command_id)).not.toContain("cmd-async-settled");

    // Definitive non-transport `PermissionDenied` rejection -> removed immediately via `removeOrdinaryCommands`!
    await expect(
      host1.dispatch({
        domain: "actionCenter",
        intent: {
          kind: "rate_work",
          command_id: "cmd-perm-denied",
          work_id: "work-2",
          expected_version: [{ peer_id: "1", counter: 1 }],
          input: { kind: "stars", stars: 4 },
        },
      }),
    ).rejects.toThrow("permission denied");
    expect(h1.eventsLog).toContain("journal:removeOrdinary:cmd-perm-denied");
    expect(host1.listPendingOrdinaryCommands().map((e) => e.command_id)).not.toContain("cmd-perm-denied");

    // Uncertain transport failure -> retained and marked `unknown_awaiting_reconcile`!
    await expect(
      host1.dispatch({
        domain: "actionCenter",
        intent: {
          kind: "rate_work",
          command_id: "cmd-transport-fail",
          work_id: "work-3",
          expected_version: [{ peer_id: "1", counter: 1 }],
          input: { kind: "stars", stars: 3 },
        },
      }),
    ).rejects.toThrow("connection reset");
    expect(host1.listPendingOrdinaryCommands()).toEqual([
      expect.objectContaining({ command_id: "cmd-transport-fail", status: "unknown_awaiting_reconcile" }),
    ]);

    // Save-As commits durably via opaque ticket + commitSaveAsCheckpointToken!
    await host1.openViewEditor({ existingViewId: "recent_imports" });
    await host1.dispatch({
      domain: "viewEditor",
      intent: { kind: "save_as", command_id: "cmd-sa-p03", new_name: "Reconcile Me" },
    });
    expect(host1.findPendingSaveAsByCommandId("cmd-sa-p03")?.command?.new_name).toBe("Reconcile Me");

    const close1 = await host1.close();
    expect(close1.clean).toBe(true);
    expect(h1.handleStats().liveCount).toBe(0);

    // Session 2 (fresh restart): reconcile Save-As MUST reuse existing durable record WITHOUT
    // hitting `Conflict`, and MUST call `settleSaveAsCommand` to remove it when settled!
    const h2 = makeHarness(true);
    const mp2 = createMediaProtocolController({ releaseReference: h2.bindings.releaseReference });
    const host2 = createElectronRustHost({
      bindings: h2.bindings,
      mediaProtocol: mp2,
      cacheRoot: tempRoot,
    });
    await host2.connect(connectCfg);
    expect(host2.findPendingSaveAsByCommandId("cmd-sa-p03")?.command?.command_id).toBe("cmd-sa-p03");

    await host2.openViewEditor({ existingViewId: "recent_imports" });
    await host2.reconcilePendingSaveAs();
    expect(h2.eventsLog).toContain("journal:settleSaveAs:cmd-sa-p03");
    expect(host2.findPendingSaveAsByCommandId("cmd-sa-p03")).toBeNull();

    const close2 = await host2.close();
    expect(close2.clean).toBe(true);
    expect(h2.handleStats().liveCount).toBe(0);
  });
});
