import { captureTarget, createPageImports } from "./import-status.js";
import { CaptureReceipts, RelayReceipts } from "./capture-receipts.js";
import { uuidv7 } from "./uuidv7.js";
import { createRelayImport } from "./relay-import.js";
import { networkUrl } from "./protocol.js";
import { NATIVE_HOST, NativeSession, validBrowserId } from "./native-session.js";
import { CredentialStatusView } from "./account-status.js";
import { registerDevReload } from "./dev-reload.js";
import {
  MAX_PENDING_UI_RECEIPTS,
  NATIVE_ACTION_REQUIRED_CAPABILITY,
  PANEL_SYNC_PORT_NAME,
  PendingReceiptJournal,
  formatJobTargetKey,
  markBridgeStateJobsStale,
  normalizeVersionFrontier,
  resolveNativeRpcCapabilities
} from "./panel-bridge.js";
import {
  DEFAULT_MIN_IMAGE_DIMENSION,
  MAX_HLS_PLAYLIST_BYTES,
  MediaSniffer,
  isAllowedHlsProbeUrl,
  normalizePageUrl,
  parseHlsPlaylist
} from "./sniffer.js";
import {
  MAX_PREVIEW_HEADER_RULES,
  collectPassiveObserverConfigs,
  collectPreviewHeaderRules,
  matchSiteAdapter,
  sanitizePreviewUrlFilter,
  selectDefaultQuality
} from "./adapters/registry.js";
import { registerInstalledAdapters } from "./adapters/installed.js";

const RECONNECT = "trove-native-reconnect";
const UI_PREFS_KEY = "troveUiPrefsV1";
const UNCONFIRMED_OPS_SESSION_KEY = "troveUnconfirmedOpsV1";
const JOB_REPLACEMENTS_SESSION_KEY = "troveJobReplacementsV1";
const MAX_JOB_REPLACEMENTS = 256;
const PREVIEW_HEADER_RULE_ID_START = 10001;
const PREVIEW_HEADER_RULE_ID_END = PREVIEW_HEADER_RULE_ID_START + MAX_PREVIEW_HEADER_RULES - 1;
const MAX_VIEW_MODE_SITES = 128;
const VIEW_MODES = new Set(["grid", "list"]);
const SITE_KEY_RE = /^[A-Za-z0-9._:-]{1,255}$/;
const VALID_NATIVE_SESSION_TYPES = new Set([
  "probe",
  "capture",
  "credentials",
  "credential_tabs",
  "watch_credentials",
  "cancel"
]);
const BRIDGE_RPC_TIMEOUT_MS = 30_000;
const HLS_PROBE_TIMEOUT_MS = 10_000;
const MAX_HLS_REDIRECT_HOPS = 5;
const MAX_UNCONFIRMED_OPS = 64;
const VALID_BRIDGE_JOB_ACTIONS = new Set([
  "pause",
  "resume",
  "cancel",
  "retry"
]);
const BRIDGE_ID_RE = /^[A-Za-z0-9_.:-]{1,128}$/;
const TARGET_KEY_HEX_RE = /^[0-9a-f]{64}$/;
const MAX_BRIDGE_JOB_TARGETS = 64;
const MUTATING_BRIDGE_ACTIONS = new Set([
  "create_subscription",
  "update_subscription",
  "job_action"
]);
const MUTATING_EXTERNAL_OPS = new Set([
  "confirm",
  "dispatch",
  "publish"
]);

function sanitizeLoadJobTargetsAction(action) {
  if (!action || typeof action !== "object") return null;
  if (typeof action.node_id !== "string" || !BRIDGE_ID_RE.test(action.node_id)) return null;
  if (typeof action.command_id !== "string" || !BRIDGE_ID_RE.test(action.command_id)) return null;
  let cursor = null;
  if (action.cursor !== undefined && action.cursor !== null && action.cursor !== "") {
    if (typeof action.cursor !== "string" || !TARGET_KEY_HEX_RE.test(action.cursor)) return null;
    cursor = action.cursor;
  }
  let limit = null;
  if (action.limit !== undefined && action.limit !== null) {
    if (!Number.isSafeInteger(action.limit) || action.limit < 1 || action.limit > MAX_BRIDGE_JOB_TARGETS) {
      return null;
    }
    limit = action.limit;
  }
  return {
    kind: "load_job_targets",
    node_id: action.node_id,
    command_id: action.command_id,
    ...(cursor !== null ? { cursor } : {}),
    ...(limit !== null ? { limit } : {})
  };
}

function validateJobTargetsPageFrame(frame, reqAction) {
  const reqId = typeof frame?.request_id === "string" ? frame.request_id : "";
  const makeError = (code) => ({
    version: 1,
    type: "bridge_response",
    request_id: reqId,
    result: { type: "error", code }
  });
  if (!frame || typeof frame !== "object" || !frame.result || typeof frame.result !== "object") {
    return makeError("host_unavailable");
  }
  if (frame.result.type === "error") {
    return frame;
  }
  if (frame.result.type !== "job_targets_page") {
    return makeError("invalid_response");
  }
  const page = frame.result;
  if (
    page.node_id !== reqAction.node_id
    || page.command_id !== reqAction.command_id
    || !Array.isArray(page.targets)
    || page.targets.length > MAX_BRIDGE_JOB_TARGETS
    || typeof page.has_more_targets !== "boolean"
  ) {
    return makeError("invalid_response");
  }
  let prevKey = reqAction.cursor ?? null;
  for (const target of page.targets) {
    if (!target || typeof target !== "object" || typeof target.target_key !== "string" || !TARGET_KEY_HEX_RE.test(target.target_key)) {
      return makeError("invalid_response");
    }
    if (prevKey !== null && target.target_key <= prevKey) {
      return makeError("invalid_response");
    }
    prevKey = target.target_key;
  }
  const nextCursor = page.next_target_cursor ?? null;
  if (page.has_more_targets) {
    if (
      page.targets.length === 0
      || typeof nextCursor !== "string"
      || !TARGET_KEY_HEX_RE.test(nextCursor)
      || nextCursor !== page.targets[page.targets.length - 1].target_key
    ) {
      return makeError("invalid_response");
    }
  } else if (nextCursor !== null) {
    return makeError("invalid_response");
  }
  return frame;
}

function isMutatingBridgeAction(action) {
  if (!action || typeof action !== "object") return false;
  if (MUTATING_BRIDGE_ACTIONS.has(action.kind)) return true;
  if (action.kind === "external_operation") {
    return MUTATING_EXTERNAL_OPS.has(action.operation?.op);
  }
  return false;
}

const WORKER_INCARNATION_ID = uuidv7();
let opening;
let connection;
let bridgeState = { host_connected: false, nodes: [], preferences: {}, jobs: [] };
let bridgeRouteGeneration = 1;
let bridgeSnapshotRevision = 1;
let bridgeDisconnectedAtMs = null;
const panelPorts = new Set();
const handshakedPorts = new WeakSet();
const panelReceiptJournal = new PendingReceiptJournal(chrome.storage?.local);
const settledUiReceipts = new Map();
let panelAdmissionQueue = Promise.resolve();
const inFlightPanelCommands = new Map();
const dispatchedInMemory = new Set();
const PANEL_TRANSPORT_UNCERTAIN_CODES = new Set([
  "host_unavailable",
  "node_offline",
  "unconfirmed",
  "deadline_exceeded",
  "channel_closed",
  "outcome_unknown",
  "unavailable"
]);
const pendingBridgeRpcs = new Map();
const receiptStep = (action) => sendBridgeRpc(action, BRIDGE_RPC_TIMEOUT_MS, uuidv7(), true);
const receipts = new CaptureReceipts(chrome.storage.session, broadcastBridgeState, receiptStep);
const relayReceipts = new RelayReceipts(chrome.storage.session, broadcastBridgeState, receiptStep);
const unconfirmedOps = new Map();
const jobReplacements = new Map();
const importRelay = createRelayImport({
  sendBridgeRpc,
  observeImport: (action, id) => relayReceipts.observe(action, id),
  isUnconfirmed: (id) => [...unconfirmedOps.values()].some(
    (entry) => entry.action_kind === "external_operation" && entry.operation_id === id
  )
});

registerInstalledAdapters();
const sniffer = new MediaSniffer(chrome, {
  onSpaUrlChange: (tabId, nextUrl) => {
    if (nextUrl) void queryAndRecordTabObservations(tabId, nextUrl, null);
  },
  onTabComplete: (tabId, nextUrl) => {
    if (nextUrl && sniffer.getObservations(tabId, { url: nextUrl }).length === 0) {
      void queryAndRecordTabObservations(tabId, nextUrl, null);
    }
  }
});
sniffer.install();
const pageImports = createPageImports(chrome, receiptStep, () => captureTarget(bridgeState),
  (tabId, imported) => sniffer.markImported(tabId, imported));
let pageTarget = "";

function isPortOpen(conn = connection) {
  return Boolean(conn && !conn.closing && !conn.session?.closed);
}

function isBridgeConnected(conn = connection) {
  return Boolean(isPortOpen(conn) && (conn.confirmed || bridgeState?.host_connected === true));
}

/**
 * Only trusted extension UI pages (popup, SidePanel, extension views — never content
 * scripts with `sender.tab` or non-extension URLs) may invoke privileged bridge or
 * sniffer inspection messages.
 */
export function isTrustedExtensionPageSender(sender, runtime = chrome.runtime) {
  if (!sender || !runtime || sender.id !== runtime.id) return false;
  if (sender.tab !== undefined) return false;
  if (typeof sender.url === "string") {
    const prefix = typeof runtime.getURL === "function"
      ? runtime.getURL("")
      : `chrome-extension://${runtime.id}/`;
    if (!sender.url.startsWith(prefix)) return false;
  }
  return true;
}

function currentNativeRpcCapabilities() {
  return resolveNativeRpcCapabilities(bridgeState, connection?.helloCapabilities ?? null);
}

function requiredNativeCapability(actionKind) {
  return typeof actionKind === "string" && Object.hasOwn(NATIVE_ACTION_REQUIRED_CAPABILITY, actionKind)
    ? NATIVE_ACTION_REQUIRED_CAPABILITY[actionKind]
    : null;
}

function isNativeActionSupported(actionKind) {
  const required = requiredNativeCapability(actionKind);
  if (!required) return true;
  return currentNativeRpcCapabilities()[required] === true;
}

function enqueuePanelAdmission(fn) {
  const run = panelAdmissionQueue.then(fn, fn);
  panelAdmissionQueue = run.catch(() => {});
  return run;
}

function nonEmptyString(value) {
  return typeof value === "string" && value.length > 0 ? value : null;
}

function upsertBridgeStateJob(job) {
  if (!job || typeof job !== "object") return false;
  const cmdId = nonEmptyString(job.run_command_id) ?? nonEmptyString(job.command_id);
  const nodeId = nonEmptyString(job.node_id);
  const workspaceId = nonEmptyString(job.workspace_id);
  const namespace = nonEmptyString(job.namespace);
  if (!cmdId) return false;
  const jobs = (bridgeState.jobs ?? []).filter((j) => {
    if ((j.run_command_id ?? j.command_id) !== cmdId) return true;
    if (nodeId && j.node_id !== nodeId) return true;
    if (!nodeId && nonEmptyString(j.node_id)) return true;
    if (workspaceId && nonEmptyString(j.workspace_id) && j.workspace_id !== workspaceId) return true;
    if (namespace && nonEmptyString(j.namespace) && j.namespace !== namespace) return true;
    return false;
  });
  bridgeState = { ...bridgeState, jobs: [job, ...jobs] };
  return true;
}

function taskSnapshot() {
  return {
    capture_batches: receipts.batches,
    relay_imports: relayReceipts.tasks,
    unconfirmed: [...unconfirmedOps.values(), ...receipts.uncertain]
  };
}

function panelSnapshotPayload({ authoritativePending = false } = {}) {
  const connected = isBridgeConnected();
  const connecting = isPortOpen() && !connected;
  return {
    ok: true,
    worker_incarnation_id: WORKER_INCARNATION_ID,
    route_generation: bridgeRouteGeneration,
    revision: bridgeSnapshotRevision,
    connected,
    connecting,
    stale: !connected || bridgeState?.host_connected === false || bridgeState?.observation_stale === true,
    disconnected_at_ms: bridgeDisconnectedAtMs,
    native_capabilities: currentNativeRpcCapabilities(),
    state: bridgeState,
    pending_receipts: panelReceiptJournal.values(),
    pending_receipts_authoritative: authoritativePending,
    settled_receipts: [...settledUiReceipts.values()],
    ...taskSnapshot()
  };
}

function postToPanelPort(port, frame) {
  try {
    port.postMessage(frame);
  } catch {
    panelPorts.delete(port);
  }
}

function sendPanelHandshake(port, payload) {
  if (!panelPorts.has(port)) return;
  handshakedPorts.add(port);
  postToPanelPort(port, { type: "panel_handshake", ...payload });
}

function broadcastPanelPorts(frame) {
  for (const port of Array.from(panelPorts)) {
    if (!handshakedPorts.has(port)) continue;
    postToPanelPort(port, frame);
  }
}

function recordSettledUiReceipt(record, statusObj) {
  const settled = Object.freeze({
    ...record,
    status: Object.freeze(statusObj),
    updated_at_ms: Date.now()
  });
  settledUiReceipts.set(settled.command_id, settled);
  while (settledUiReceipts.size > MAX_PENDING_UI_RECEIPTS) {
    const oldest = settledUiReceipts.keys().next().value;
    settledUiReceipts.delete(oldest);
  }
  return settled;
}

function applyAuthoritativeReceiptsFromBridgeState(state) {
  const receiptsMap = state?.command_receipts;
  if (!receiptsMap || typeof receiptsMap !== "object") return false;
  let changed = false;
  for (const pending of panelReceiptJournal.values()) {
    if (pending.status?.status === "prepared" && !dispatchedInMemory.has(pending.command_id)) {
      continue;
    }
    const match = receiptsMap[pending.command_id];
    if (!match || typeof match !== "object") continue;
    if (match.status === "succeeded" && match.receipt) {
      recordSettledUiReceipt(pending, { status: "succeeded", receipt: match.receipt });
      void panelReceiptJournal.remove(pending.command_id, { flush: false }).catch(() => {});
      changed = true;
    } else if (match.status === "failed" && match.error) {
      recordSettledUiReceipt(pending, { status: "failed", error: match.error });
      void panelReceiptJournal.remove(pending.command_id, { flush: false }).catch(() => {});
      changed = true;
    }
  }
  if (changed) {
    void panelReceiptJournal.persist().catch(() => {});
  }
  return changed;
}

/**
 * Reconcile every persisted dispatched/unconfirmed UI command receipt strictly by
 * its original `command_id` using read-only native queries (NEVER duplicating
 * non-idempotent writes and NEVER reconciling unsent `"prepared"` entries).
 *
 * For `job.cancel`: NEVER treat a job's `completed`, `succeeded`, or `failed`
 * state as proof that cancel succeeded — require an explicit control receipt
 * keyed by `command_id` or an explicit `cancelled_by_command_id` match!
 */
let reconcileInFlight = null;

async function reconcilePersistedUiReceipts() {
  if (reconcileInFlight) return reconcileInFlight;
  reconcileInFlight = (async () => {
    try {
      await panelReceiptJournal.hydrate();
    } catch {
      return panelReceiptJournal.values();
    }
    if (panelReceiptJournal.size === 0 || !isPortOpen()) {
      return panelReceiptJournal.values();
    }

  let dirty = false;
  let stateChanged = false;
  const supportsCommandReceipts = isNativeActionSupported("get_command_receipt");

  for (const entry of panelReceiptJournal.values()) {
    // Entries persisted as "prepared" were NEVER sent to Native Messaging — never
    // query native receipts for them and never falsely promote them!
    if (entry.status?.status === "prepared" && !dispatchedInMemory.has(entry.command_id)) {
      continue;
    }

    // 1) Check whether the latest authoritative bridgeState already confirmed this command_id.
    const inline = bridgeState?.command_receipts?.[entry.command_id];
    if (inline?.status === "succeeded" && inline.receipt) {
      recordSettledUiReceipt(entry, { status: "succeeded", receipt: inline.receipt });
      await panelReceiptJournal.remove(entry.command_id, { flush: false }).catch(() => {});
      dirty = true;
      continue;
    }
    if (inline?.status === "failed" && inline.error) {
      recordSettledUiReceipt(entry, { status: "failed", error: inline.error });
      await panelReceiptJournal.remove(entry.command_id, { flush: false }).catch(() => {});
      dirty = true;
      continue;
    }

    const targetJobId = entry.run_command_id ?? entry.target_entity_id;

    // 2) Job control commands: check standard read-only `get_job` by exact (node_id, run_command_id),
    //    and consult `get_command_receipt` only when `capabilities.command_receipts === true` and
    //    `get_job` did not provide an authoritative confirmation.
    if (entry.action_key.startsWith("job.") && entry.node_id) {
      const resp = await sendBridgeRpc(
        { kind: "get_job", node_id: entry.node_id, command_id: targetJobId },
        BRIDGE_RPC_TIMEOUT_MS,
        uuidv7(),
        true
      );
      const job = resp?.result?.type === "job_updated" ? resp.result.job : null;
      const jobMatches = Boolean(
        job &&
        (job.run_command_id ?? job.command_id) === targetJobId &&
        (!job.node_id || job.node_id === entry.node_id)
      );
      if (jobMatches && upsertBridgeStateJob(job)) {
        stateChanged = true;
      }

      if (entry.action_key === "job.cancel") {
        // NEVER treat completed/succeeded/failed (or unattributed cancelled) as cancel success!
        if (jobMatches && job.state === "cancelled" && job.cancelled_by_command_id === entry.command_id) {
          recordSettledUiReceipt(entry, {
            status: "succeeded",
            receipt: { command_id: entry.command_id, detail: job }
          });
          await panelReceiptJournal.remove(entry.command_id, { flush: false }).catch(() => {});
          dirty = true;
          continue;
        }
        if (supportsCommandReceipts) {
          const receiptResp = await sendBridgeRpc(
            {
              kind: "get_command_receipt",
              command_id: entry.command_id,
              target_entity_id: targetJobId,
              action_key: entry.action_key
            },
            BRIDGE_RPC_TIMEOUT_MS,
            uuidv7(),
            true
          );
          const receiptResult = receiptResp?.result;
          if (receiptResult?.type === "command_receipt" && receiptResult.command_id === entry.command_id) {
            if (receiptResult.status === "succeeded" && receiptResult.receipt) {
              recordSettledUiReceipt(entry, { status: "succeeded", receipt: receiptResult.receipt });
              await panelReceiptJournal.remove(entry.command_id, { flush: false }).catch(() => {});
              dirty = true;
              continue;
            }
            if (receiptResult.status === "failed" && receiptResult.error) {
              recordSettledUiReceipt(entry, { status: "failed", error: receiptResult.error });
              await panelReceiptJournal.remove(entry.command_id, { flush: false }).catch(() => {});
              dirty = true;
              continue;
            }
          }
        }
        const terminalWithoutCancelProof = jobMatches &&
          (job.state === "completed" || job.state === "succeeded" || job.state === "failed");
        const nextStatus = terminalWithoutCancelProof
          ? {
            status: "unknown_awaiting_reconcile",
            reason: "superseded_by_terminal_job",
            observed_job_state: job.state
          }
          : (jobMatches && job.state === "cancelled")
            ? {
              status: "unknown_awaiting_reconcile",
              reason: "cancel_receipt_unconfirmed",
              observed_job_state: "cancelled"
            }
            : {
              status: "unknown_awaiting_reconcile",
              reason: "awaiting_cancel_receipt"
            };
        if (
          entry.status.status !== nextStatus.status ||
          entry.status.reason !== nextStatus.reason ||
          entry.status.observed_job_state !== nextStatus.observed_job_state
        ) {
          await panelReceiptJournal.upsert(
            { ...entry, status: nextStatus, updated_at_ms: Date.now() },
            { flush: false }
          ).catch(() => {});
          dirty = true;
        }
        continue;
      }

      if (jobMatches) {
        const confirmedPause = entry.action_key === "job.pause" && job.state === "paused";
        const confirmedResume = entry.action_key === "job.resume" && (job.state === "running" || job.state === "pending");
        if (confirmedPause || confirmedResume) {
          recordSettledUiReceipt(entry, {
            status: "succeeded",
            receipt: { command_id: entry.command_id, detail: job }
          });
          await panelReceiptJournal.remove(entry.command_id, { flush: false }).catch(() => {});
          dirty = true;
          continue;
        }
      }

      if (supportsCommandReceipts) {
        const receiptResp = await sendBridgeRpc(
          {
            kind: "get_command_receipt",
            command_id: entry.command_id,
            target_entity_id: targetJobId,
            action_key: entry.action_key
          },
          BRIDGE_RPC_TIMEOUT_MS,
          uuidv7(),
          true
        );
        const receiptResult = receiptResp?.result;
        if (receiptResult?.type === "command_receipt" && receiptResult.command_id === entry.command_id) {
          if (receiptResult.status === "succeeded" && receiptResult.receipt) {
            recordSettledUiReceipt(entry, { status: "succeeded", receipt: receiptResult.receipt });
            await panelReceiptJournal.remove(entry.command_id, { flush: false }).catch(() => {});
            dirty = true;
            continue;
          }
          if (receiptResult.status === "failed" && receiptResult.error) {
            recordSettledUiReceipt(entry, { status: "failed", error: receiptResult.error });
            await panelReceiptJournal.remove(entry.command_id, { flush: false }).catch(() => {});
            dirty = true;
            continue;
          }
        }
      }

      const isTerminal = jobMatches &&
        (job.state === "completed" || job.state === "succeeded" || job.state === "failed" || job.state === "cancelled");
      const nextStatus = isTerminal
        ? {
          status: "unknown_awaiting_reconcile",
          reason: "superseded_by_terminal_job",
          observed_job_state: job.state
        }
        : {
          status: "unknown_awaiting_reconcile",
          reason: "awaiting_job_reconcile"
        };
      if (
        entry.status.status !== nextStatus.status ||
        entry.status.reason !== nextStatus.reason ||
        entry.status.observed_job_state !== nextStatus.observed_job_state
      ) {
        await panelReceiptJournal.upsert(
          { ...entry, status: nextStatus, updated_at_ms: Date.now() },
          { flush: false }
        ).catch(() => {});
        dirty = true;
      }
      continue;
    }

    // 3) Non-job commands: query read-only `get_command_receipt` ONLY if host explicitly
    //    advertises `capabilities.command_receipts === true`.
    let receiptQueryCode = null;
    if (supportsCommandReceipts) {
      const receiptResp = await sendBridgeRpc(
        {
          kind: "get_command_receipt",
          command_id: entry.command_id,
          target_entity_id: targetJobId,
          action_key: entry.action_key
        },
        BRIDGE_RPC_TIMEOUT_MS,
        uuidv7(),
        true
      );
      const receiptResult = receiptResp?.result;
      if (receiptResult?.type === "command_receipt" && receiptResult.command_id === entry.command_id) {
        if (receiptResult.status === "succeeded" && receiptResult.receipt) {
          recordSettledUiReceipt(entry, { status: "succeeded", receipt: receiptResult.receipt });
          await panelReceiptJournal.remove(entry.command_id, { flush: false }).catch(() => {});
          dirty = true;
          continue;
        }
        if (receiptResult.status === "failed" && receiptResult.error) {
          recordSettledUiReceipt(entry, { status: "failed", error: receiptResult.error });
          await panelReceiptJournal.remove(entry.command_id, { flush: false }).catch(() => {});
          dirty = true;
          continue;
        }
      }
      receiptQueryCode = receiptResult?.code ?? null;
    }

    // 4) Non-job command remains unconfirmed under UnknownAwaitingReconcile (never sending unsupported RPCs).
    const nextReason = supportsCommandReceipts
      ? (receiptQueryCode ?? "receipt_unconfirmed")
      : "host_lacks_command_receipts";
    if (entry.status.status !== "unknown_awaiting_reconcile" || entry.status.reason !== nextReason) {
      await panelReceiptJournal.upsert(
        {
          ...entry,
          status: { status: "unknown_awaiting_reconcile", reason: nextReason },
          updated_at_ms: Date.now()
        },
        { flush: false }
      ).catch(() => {});
      dirty = true;
    }
  }

  if (dirty) {
    await panelReceiptJournal.persist().catch(() => {});
  }
  if (dirty || stateChanged) {
    bridgeSnapshotRevision += 1;
  }
  return panelReceiptJournal.values();
  })().finally(() => {
    reconcileInFlight = null;
  });
  return reconcileInFlight;
}

let panelResyncInFlight = null;

async function handlePanelResync({ reconnect = true } = {}) {
  if (panelResyncInFlight) {
    return panelResyncInFlight;
  }
  panelResyncInFlight = (async () => {
    if (opening) {
      await opening.catch(() => {});
    }
    await Promise.all([
      panelReceiptJournal.hydrate().catch(() => {}),
      hydrateUnconfirmedOps(),
      receipts.restore().catch(() => {}),
      relayReceipts.restore()
    ]);

    if (reconnect) {
      if (connection?.closing) {
        await connection.closing.catch(() => {});
      }
      if (!isPortOpen()) {
        await open();
      }
    }

    if (isPortOpen()) {
      // Request a full authoritative snapshot from Native Messaging before reconciling receipts.
      const fullResp = await sendBridgeRpc({ kind: "get_bridge_state" });
      if (fullResp?.result?.type === "bridge_state" && fullResp.result.state) {
        bridgeState = fullResp.result.state;
        bridgeDisconnectedAtMs = null;
        bridgeSnapshotRevision += 1;
        applyAuthoritativeReceiptsFromBridgeState(bridgeState);
      }
      await reconcilePersistedUiReceipts();
    }

    bridgeSnapshotRevision += 1;
    const payload = panelSnapshotPayload({ authoritativePending: panelReceiptJournal.hydrated });
    broadcastPanelPorts({ type: "panel_snapshot", ...payload });
    return payload;
  })().finally(() => {
    panelResyncInFlight = null;
  });
  return panelResyncInFlight;
}

function resolveJobIdentityForControl(message, nativeAction) {
  const runCommandId = nonEmptyString(message.run_command_id)
    ?? nonEmptyString(nativeAction.command_id)
    ?? nonEmptyString(message.target_entity_id);
  if (!runCommandId) {
    return {
      ok: false,
      error: {
        code: "invalid_argument",
        message: "Missing run_command_id for job control command",
        retryable: false
      }
    };
  }

  const explicitNodeId = nonEmptyString(message.node_id) ?? nonEmptyString(nativeAction.node_id);
  const explicitWorkspaceId = nonEmptyString(message.workspace_id);
  const explicitNamespace = nonEmptyString(message.namespace);
  const currentJobs = Array.isArray(bridgeState?.jobs) ? bridgeState.jobs : [];
  const matchingJobs = currentJobs.filter((j) => (j.run_command_id ?? j.command_id) === runCommandId);

  if (!explicitNodeId) {
    const distinctNodes = new Set(matchingJobs.map((j) => nonEmptyString(j.node_id)).filter(Boolean));
    if (distinctNodes.size > 1) {
      return {
        ok: false,
        error: {
          code: "ambiguous_job_target",
          message: `Ambiguous job control for ${runCommandId}: reported by multiple nodes (${[...distinctNodes].join(", ")}); specify node_id explicitly`,
          retryable: false
        }
      };
    }
    if (matchingJobs.length === 1 && nonEmptyString(matchingJobs[0].node_id)) {
      const only = matchingJobs[0];
      return {
        ok: true,
        matchedJob: only,
        identity: {
          node_id: only.node_id,
          workspace_id: explicitWorkspaceId ?? nonEmptyString(only.workspace_id) ?? nonEmptyString(bridgeState?.workspace_id) ?? "default",
          namespace: explicitNamespace ?? nonEmptyString(only.namespace) ?? "import",
          run_command_id: runCommandId
        }
      };
    }
    return {
      ok: false,
      error: {
        code: "invalid_argument",
        message: `Missing node_id for job control command ${runCommandId}`,
        retryable: false
      }
    };
  }

  const matched = matchingJobs.find((j) => j.node_id === explicitNodeId) ?? null;
  return {
    ok: true,
    matchedJob: matched,
    identity: {
      node_id: explicitNodeId,
      workspace_id: explicitWorkspaceId ?? nonEmptyString(matched?.workspace_id) ?? nonEmptyString(bridgeState?.workspace_id) ?? "default",
      namespace: explicitNamespace ?? nonEmptyString(matched?.namespace) ?? "import",
      run_command_id: runCommandId
    }
  };
}

async function handlePanelCommand(message) {
  const commandId = typeof message.command_id === "string" && message.command_id ? message.command_id : uuidv7();
  const actionKey = typeof message.action_key === "string" ? message.action_key : "";
  const targetEntityId = typeof message.target_entity_id === "string" ? message.target_entity_id : "";
  const nativeAction = message.native_action && typeof message.native_action === "object" ? message.native_action : null;

  if (!actionKey || !targetEntityId || !nativeAction) {
    return {
      ok: false,
      command_id: commandId,
      status: "failed",
      error: { code: "invalid_argument", message: "Invalid panel command payload", retryable: false }
    };
  }

  // Gate unsupported extended Native Messaging RPCs BEFORE touching journal or native port!
  const missingCapability = requiredNativeCapability(nativeAction.kind);
  if (missingCapability && !isNativeActionSupported(nativeAction.kind)) {
    return {
      ok: false,
      command_id: commandId,
      status: "failed",
      error: {
        code: "unsupported",
        capability: missingCapability,
        message: `Native host does not advertise required capability "${missingCapability}" for "${nativeAction.kind}"`,
        retryable: false
      }
    };
  }

  const isJobAction = message.category === "task_control" || actionKey.startsWith("job.") || nativeAction.kind === "job_action";
  let jobIdentity = null;
  if (isJobAction) {
    if (nativeAction.kind === "job_action" && !VALID_BRIDGE_JOB_ACTIONS.has(nativeAction.job_action)) {
      return {
        ok: false,
        command_id: commandId,
        status: "failed",
        error: {
          code: "invalid_argument",
          message: `Unsupported job_action "${String(nativeAction.job_action ?? "")}"`,
          retryable: false
        }
      };
    }
    const resolved = resolveJobIdentityForControl(message, nativeAction);
    if (!resolved.ok) {
      return {
        ok: false,
        command_id: commandId,
        status: "failed",
        error: resolved.error
      };
    }
    if (nativeAction.kind === "job_action" && resolved.matchedJob) {
      const mj = resolved.matchedJob;
      if (nativeAction.job_action === "pause" && !(mj.can_pause ?? mj.supports_pause)) {
        return {
          ok: false,
          command_id: commandId,
          status: "failed",
          error: {
            code: "capability_disabled",
            message: "Pause is not supported for this job",
            retryable: false
          }
        };
      }
      if (nativeAction.job_action === "resume" && !(mj.can_resume ?? mj.supports_resume)) {
        return {
          ok: false,
          command_id: commandId,
          status: "failed",
          error: {
            code: "capability_disabled",
            message: "Resume is not supported for this job",
            retryable: false
          }
        };
      }
      if (nativeAction.job_action === "retry" && (!(mj.can_retry ?? mj.supports_retry) || mj.replaced_by_command_id)) {
        return {
          ok: false,
          command_id: commandId,
          status: "failed",
          error: {
            code: "capability_disabled",
            message: "Retry is not supported for this job",
            retryable: false
          }
        };
      }
    }
    jobIdentity = resolved.identity;
  }

  const targetKey = isJobAction
    ? formatJobTargetKey(jobIdentity.node_id, jobIdentity.run_command_id)
    : (nonEmptyString(message.target_key) ?? targetEntityId);

  // Serialize durable admission (hydrate -> dedup -> capacity check -> persist "prepared")
  // so concurrent submissions never race capacity limits or clobber chrome.storage.local.
  const admission = await enqueuePanelAdmission(async () => {
    try {
      await panelReceiptJournal.hydrate();
    } catch (storageErr) {
      return {
        admitted: false,
        response: {
          ok: false,
          command_id: commandId,
          status: "failed",
          error: {
            code: "storage_read_failed",
            message: storageErr?.message || "Failed to read pending command journal from chrome.storage.local",
            retryable: true
          }
        }
      };
    }

    const existingSettled = settledUiReceipts.get(commandId);
    if (existingSettled) {
      return {
        admitted: false,
        response: {
          ok: existingSettled.status.status === "succeeded",
          deduplicated: true,
          command_id: commandId,
          status: existingSettled.status.status,
          receipt: existingSettled.status.receipt ?? null,
          error: existingSettled.status.error ?? null,
          record: existingSettled
        }
      };
    }

    if (inFlightPanelCommands.has(commandId)) {
      const existing = panelReceiptJournal.get(commandId);
      return {
        admitted: false,
        response: {
          ok: true,
          deduplicated: true,
          command_id: commandId,
          status: existing?.status?.status ?? "prepared",
          reason: existing?.status?.reason ?? null,
          record: existing
        }
      };
    }

    // Deduplicate ONLY entries that were actually dispatched (or awaiting reconciliation).
    // A cold-start "prepared" entry was NEVER sent to Native Messaging and MUST NOT be
    // falsely deduplicated as already sent!
    const existingPending = panelReceiptJournal.get(commandId);
    if (existingPending && existingPending.status?.status !== "prepared") {
      return {
        admitted: false,
        response: {
          ok: true,
          deduplicated: true,
          command_id: commandId,
          status: existingPending.status.status,
          reason: existingPending.status.reason ?? null,
          record: existingPending
        }
      };
    }

    for (const [activeId, activeMeta] of inFlightPanelCommands.entries()) {
      if (activeId !== commandId && activeMeta.targetKey === targetKey) {
        return {
          admitted: false,
          response: {
            ok: false,
            deduplicated: true,
            command_id: activeId,
            status: "failed",
            error: {
              code: "conflict",
              message: "Another command for this entity is still pending or awaiting reconciliation",
              retryable: false
            }
          }
        };
      }
    }
    const activeSameTarget = panelReceiptJournal.findActiveByTarget(targetKey);
    if (activeSameTarget && activeSameTarget.command_id !== commandId) {
      return {
        admitted: false,
        response: {
          ok: false,
          deduplicated: true,
          command_id: activeSameTarget.command_id,
          status: "failed",
          error: {
            code: "conflict",
            message: "Another command for this entity is still pending or awaiting reconciliation",
            retryable: false
          }
        }
      };
    }

    if (!isPortOpen()) {
      return {
        admitted: false,
        response: {
          ok: false,
          command_id: commandId,
          status: "failed",
          error: {
            code: "failed_precondition",
            message: "Disconnected from Trove native host — command was not sent",
            retryable: true
          }
        }
      };
    }

    const submittedAt = Number.isSafeInteger(message.submitted_at_ms) ? message.submitted_at_ms : Date.now();
    const frozen = message.frozen && typeof message.frozen === "object" ? message.frozen : {};
    let prepared;
    try {
      prepared = await panelReceiptJournal.upsert(
        {
          command_id: commandId,
          category: message.category ?? (isJobAction ? "task_control" : "work_write"),
          action_key: actionKey,
          target_entity_id: isJobAction ? jobIdentity.run_command_id : targetEntityId,
          target_key: targetKey,
          node_id: isJobAction ? jobIdentity.node_id : (nonEmptyString(message.node_id) ?? null),
          workspace_id: isJobAction ? jobIdentity.workspace_id : (nonEmptyString(message.workspace_id) ?? nonEmptyString(bridgeState?.workspace_id) ?? null),
          namespace: isJobAction ? jobIdentity.namespace : (nonEmptyString(message.namespace) ?? null),
          run_command_id: isJobAction ? jobIdentity.run_command_id : null,
          frozen: {
            ...frozen,
            target_entity_id: isJobAction ? jobIdentity.run_command_id : targetEntityId,
            target_key: targetKey,
            expected_version: frozen.expected_version != null
              ? normalizeVersionFrontier(frozen.expected_version)
              : null
          },
          idempotent_reconcilable: message.idempotent_reconcilable !== false,
          status: { status: "prepared" },
          submitted_at_ms: submittedAt,
          updated_at_ms: submittedAt
        },
        { flush: true }
      );
    } catch (err) {
      const code = err?.code === "journal_full" ? "journal_full" : (err?.code ?? "storage_write_failed");
      return {
        admitted: false,
        response: {
          ok: false,
          command_id: commandId,
          status: "failed",
          error: {
            code,
            message: err?.message || "Failed to persist pending command",
            retryable: code !== "journal_full"
          }
        }
      };
    }

    inFlightPanelCommands.set(commandId, { targetKey });
    return { admitted: true, prepared };
  });

  if (!admission.admitted) {
    return admission.response;
  }

  let persisted = admission.prepared;

  try {
    const wireAction = nativeAction.kind === "job_action"
      ? {
        kind: "job_action",
        node_id: jobIdentity.node_id,
        command_id: jobIdentity.run_command_id,
        job_action: nativeAction.job_action
      }
      : { ...nativeAction, command_id: nativeAction.command_id ?? commandId };

    dispatchedInMemory.add(commandId);
    const rpc = dispatchBridgeRpc(wireAction, BRIDGE_RPC_TIMEOUT_MS, commandId, false);
    if (!rpc.posted) {
      dispatchedInMemory.delete(commandId);
      await panelReceiptJournal.remove(commandId, { flush: true }).catch(() => {});
      const errFrame = await rpc.promise;
      const errCode = errFrame?.result?.code ?? "host_unavailable";
      return {
        ok: false,
        command_id: commandId,
        status: "failed",
        error: {
          code: errCode,
          message: errFrame?.result?.message ?? "Command could not be sent to Trove native host",
          retryable: errCode !== "unsupported"
        }
      };
    }

    // Native Messaging postMessage succeeded: transition durable record "prepared" -> "dispatched"
    // (without clobbering "unknown_awaiting_reconcile" if disconnect fired synchronously).
    const transitioned = await panelReceiptJournal
      .transitionStatus(commandId, ["prepared"], { status: "dispatched" }, { flush: true, updatedAtMs: Date.now() })
      .catch(() => null);
    if (transitioned) {
      persisted = transitioned;
    }

    const frame = await rpc.promise;
    dispatchedInMemory.delete(commandId);
    const result = frame?.result;

    if (result?.type === "command_receipt" && result.command_id === commandId) {
      if (result.status === "succeeded" && result.receipt) {
        await panelReceiptJournal.remove(commandId, { flush: true }).catch(() => {});
        const settled = recordSettledUiReceipt(persisted, { status: "succeeded", receipt: result.receipt });
        bridgeSnapshotRevision += 1;
        const snapshot = panelSnapshotPayload({ authoritativePending: true });
        broadcastPanelPorts({ type: "panel_snapshot", ...snapshot });
        return { ok: true, command_id: commandId, status: "succeeded", receipt: result.receipt, record: settled, snapshot };
      }
      if (result.status === "failed" && result.error) {
        await panelReceiptJournal.remove(commandId, { flush: true }).catch(() => {});
        const settled = recordSettledUiReceipt(persisted, { status: "failed", error: result.error });
        bridgeSnapshotRevision += 1;
        const snapshot = panelSnapshotPayload({ authoritativePending: true });
        broadcastPanelPorts({ type: "panel_snapshot", ...snapshot });
        return { ok: false, command_id: commandId, status: "failed", error: result.error, record: settled, snapshot };
      }
    }

    if (result?.type === "work_rating_updated") {
      const confirmedVersion = result.confirmed_version != null ? normalizeVersionFrontier(result.confirmed_version) : [];
      const defaultUndoToken = (actionKey === "work.rate" || actionKey === "work.clearRating")
        ? {
          work_id: targetEntityId,
          restore_rating100: persisted.frozen.previous_rating100 ?? null,
          confirmed_version: confirmedVersion,
          original_command_id: commandId,
          retain_playback: true
        }
        : null;
      const receipt = {
        command_id: commandId,
        confirmed_version: result.confirmed_version != null ? confirmedVersion : null,
        new_rating100: result.new_rating100 ?? null,
        rating_cleared: Boolean(result.rating_cleared),
        skipped_locked_fields: Array.isArray(result.skipped_locked_fields) ? result.skipped_locked_fields : [],
        undo_token: result.undo_token
          ? { ...result.undo_token, confirmed_version: normalizeVersionFrontier(result.undo_token.confirmed_version) }
          : defaultUndoToken
      };
      await panelReceiptJournal.remove(commandId, { flush: true }).catch(() => {});
      const settled = recordSettledUiReceipt(persisted, { status: "succeeded", receipt });
      bridgeSnapshotRevision += 1;
      const snapshot = panelSnapshotPayload({ authoritativePending: true });
      broadcastPanelPorts({ type: "panel_snapshot", ...snapshot });
      return { ok: true, command_id: commandId, status: "succeeded", receipt, record: settled, snapshot };
    }

    if (result?.type === "job_updated" && result.job) {
      upsertBridgeStateJob(result.job);
      if (
        actionKey === "job.cancel" &&
        result.job.state !== "cancelled" &&
        result.job.cancelled_by_command_id !== commandId
      ) {
        const isTerminal = result.job.state === "completed" || result.job.state === "succeeded" || result.job.state === "failed";
        const reason = isTerminal ? "superseded_by_terminal_job" : "cancel_receipt_unconfirmed";
        const uncertain = await panelReceiptJournal.upsert(
          {
            ...persisted,
            status: {
              status: "unknown_awaiting_reconcile",
              reason,
              ...(isTerminal ? { observed_job_state: result.job.state } : {})
            },
            updated_at_ms: Date.now()
          },
          { flush: true }
        ).catch(() => persisted);
        bridgeSnapshotRevision += 1;
        const snapshot = panelSnapshotPayload({ authoritativePending: true });
        broadcastPanelPorts({ type: "panel_snapshot", ...snapshot });
        return {
          ok: false,
          command_id: commandId,
          status: "unknown_awaiting_reconcile",
          reason,
          record: uncertain,
          snapshot
        };
      }
      const receipt = { command_id: commandId, detail: result.job };
      await panelReceiptJournal.remove(commandId, { flush: true }).catch(() => {});
      const settled = recordSettledUiReceipt(persisted, { status: "succeeded", receipt });
      bridgeSnapshotRevision += 1;
      const snapshot = panelSnapshotPayload({ authoritativePending: true });
      broadcastPanelPorts({ type: "panel_snapshot", ...snapshot });
      return { ok: true, command_id: commandId, status: "succeeded", receipt, record: settled, snapshot };
    }

    if (result?.type === "error" && !PANEL_TRANSPORT_UNCERTAIN_CODES.has(result.code)) {
      const error = {
        code: result.code ?? "failed",
        message: typeof result.message === "string" && result.message ? result.message : `Command failed (${result.code ?? "failed"})`,
        error_id: result.error_id ?? null,
        retryable: Boolean(result.retryable)
      };
      await panelReceiptJournal.remove(commandId, { flush: true }).catch(() => {});
      const settled = recordSettledUiReceipt(persisted, { status: "failed", error });
      bridgeSnapshotRevision += 1;
      const snapshot = panelSnapshotPayload({ authoritativePending: true });
      broadcastPanelPorts({ type: "panel_snapshot", ...snapshot });
      return { ok: false, command_id: commandId, status: "failed", error, record: settled, snapshot };
    }

    // Transport disconnect, timeout, or unknown outcome: keep original command_id in chrome.storage.local
    // under UnknownAwaitingReconcile for post-reconnect reconciliation.
    const reason = result?.code ?? "transport_disconnected";
    const uncertain = await panelReceiptJournal.upsert(
      {
        ...persisted,
        status: { status: "unknown_awaiting_reconcile", reason },
        updated_at_ms: Date.now()
      },
      { flush: true }
    ).catch(() => persisted);
    bridgeSnapshotRevision += 1;
    const snapshot = panelSnapshotPayload({ authoritativePending: true });
    broadcastPanelPorts({ type: "panel_snapshot", ...snapshot });
    return {
      ok: false,
      command_id: commandId,
      status: "unknown_awaiting_reconcile",
      reason,
      record: uncertain,
      snapshot
    };
  } finally {
    inFlightPanelCommands.delete(commandId);
    dispatchedInMemory.delete(commandId);
  }
}

function broadcastBridgeState({ skipPanelPorts = false } = {}) {
  const target = captureTarget(bridgeState);
  if (target !== pageTarget) {
    pageTarget = target;
    pageImports.refresh();
  }
  const connected = isBridgeConnected();
  const connecting = isPortOpen() && !connected;
  if (!skipPanelPorts && panelPorts.size > 0) {
    broadcastPanelPorts({
      type: "panel_snapshot",
      ...panelSnapshotPayload({ authoritativePending: panelReceiptJournal.hydrated })
    });
  }
  if (typeof chrome?.runtime?.sendMessage !== "function") return;
  try {
    void Promise.resolve(chrome.runtime.sendMessage({
      type: "bridge_state_push",
      worker_incarnation_id: WORKER_INCARNATION_ID,
      route_generation: bridgeRouteGeneration,
      revision: bridgeSnapshotRevision,
      connected,
      connecting,
      stale: !connected || bridgeState?.host_connected === false || bridgeState?.observation_stale === true,
      native_capabilities: currentNativeRpcCapabilities(),
      state: bridgeState,
      ...(panelReceiptJournal.size > 0 ? { pending_receipts: panelReceiptJournal.values() } : {}),
      ...(settledUiReceipts.size > 0 ? { settled_receipts: [...settledUiReceipts.values()] } : {}),
      ...taskSnapshot()
    })).catch(() => {});
  } catch { /* No popup or SidePanel currently listening. */ }
}

function notifyTabObservationsUpdated(tabId) {
  if (!Number.isSafeInteger(tabId) || tabId < 0) return;
  if (typeof chrome?.runtime?.sendMessage !== "function") return;
  try {
    void Promise.resolve(chrome.runtime.sendMessage({
      type: "tab_observations_updated",
      tabId
    })).catch(() => {});
  } catch { /* No popup or SidePanel currently listening. */ }
}

function persistJobReplacements() {
  if (typeof chrome?.storage?.session?.set !== "function") return;
  try {
    void Promise.resolve(
      chrome.storage.session.set({
        [JOB_REPLACEMENTS_SESSION_KEY]: Object.fromEntries([...jobReplacements.entries()].slice(-MAX_JOB_REPLACEMENTS))
      })
    ).catch(() => {});
  } catch { /* Best-effort session persistence. */ }
}

let jobReplacementsHydrationPromise = null;
function hydrateJobReplacements() {
  if (jobReplacementsHydrationPromise) return jobReplacementsHydrationPromise;
  jobReplacementsHydrationPromise = (async () => {
    if (typeof chrome?.storage?.session?.get !== "function") return;
    try {
      const stored = await chrome.storage.session.get(JOB_REPLACEMENTS_SESSION_KEY);
      const map = stored?.[JOB_REPLACEMENTS_SESSION_KEY];
      if (!map || typeof map !== "object" || Array.isArray(map)) return;
      for (const [key, nextId] of Object.entries(map).slice(-MAX_JOB_REPLACEMENTS)) {
        if (typeof key === "string" && key.includes("/") && typeof nextId === "string" && nextId.length > 0 && !jobReplacements.has(key)) {
          jobReplacements.set(key, nextId);
        }
      }
      while (jobReplacements.size > MAX_JOB_REPLACEMENTS) {
        jobReplacements.delete(jobReplacements.keys().next().value);
      }
      if (jobReplacements.size > 0) {
        bridgeState = { ...bridgeState, job_replacements: Object.fromEntries(jobReplacements) };
      }
    } catch { /* Ignore unavailable session storage. */ }
  })();
  return jobReplacementsHydrationPromise;
}

function recordJobReplacement(nodeId, oldCommandId, newCommandId) {
  if (typeof nodeId !== "string" || !nodeId
      || typeof oldCommandId !== "string" || !oldCommandId
      || typeof newCommandId !== "string" || !newCommandId
      || oldCommandId === newCommandId) {
    return false;
  }
  const key = `${nodeId}/${oldCommandId}`;
  if (jobReplacements.get(key) === newCommandId) return false;
  jobReplacements.set(key, newCommandId);
  while (jobReplacements.size > MAX_JOB_REPLACEMENTS) {
    jobReplacements.delete(jobReplacements.keys().next().value);
  }
  persistJobReplacements();
  bridgeState = { ...bridgeState, job_replacements: Object.fromEntries(jobReplacements) };
  return true;
}

function deleteJobReplacement(nodeId, oldCommandId) {
  if (typeof nodeId !== "string" || !nodeId || typeof oldCommandId !== "string" || !oldCommandId) {
    return false;
  }
  const key = `${nodeId}/${oldCommandId}`;
  if (!jobReplacements.delete(key)) return false;
  persistJobReplacements();
  bridgeState = { ...bridgeState, job_replacements: Object.fromEntries(jobReplacements) };
  return true;
}

function pruneReplacementsTargeting(nodeId, targetCommandId) {
  if (typeof nodeId !== "string" || !nodeId || typeof targetCommandId !== "string" || !targetCommandId) {
    return false;
  }
  const prefix = `${nodeId}/`;
  let changed = false;
  for (const [k, v] of [...jobReplacements.entries()]) {
    if (k.startsWith(prefix) && v === targetCommandId) {
      jobReplacements.delete(k);
      changed = true;
    }
  }
  if (changed) {
    persistJobReplacements();
    bridgeState = { ...bridgeState, job_replacements: Object.fromEntries(jobReplacements) };
  }
  return changed;
}

function observeJobReplacementsFromList(jobs) {
  let changed = false;
  for (const job of jobs ?? []) {
    if (!job || typeof job !== "object") continue;
    if (typeof job.replaced_by_command_id === "string" && job.replaced_by_command_id) {
      changed = recordJobReplacement(job.node_id, job.command_id, job.replaced_by_command_id) || changed;
    } else if (job.can_retry === true) {
      changed = deleteJobReplacement(job.node_id, job.command_id) || changed;
    }
    if (typeof job.replaces_command_id === "string" && job.replaces_command_id) {
      if (!(job.state === "cancelled" && !job.replaced_by_command_id)) {
        changed = recordJobReplacement(job.node_id, job.replaces_command_id, job.command_id) || changed;
      }
    } else if (job.state === "cancelled") {
      changed = pruneReplacementsTargeting(job.node_id, job.command_id) || changed;
    }
  }
  return changed;
}

function persistUnconfirmedOps() {
  if (typeof chrome?.storage?.session?.set !== "function") return;
  try {
    void Promise.resolve(
      chrome.storage.session.set({
        [UNCONFIRMED_OPS_SESSION_KEY]: [...unconfirmedOps.values()].slice(-MAX_UNCONFIRMED_OPS)
      })
    ).catch(() => {});
  } catch { /* Best-effort session persistence. */ }
}

let unconfirmedHydrationPromise = null;
function hydrateUnconfirmedOps() {
  if (unconfirmedHydrationPromise) return unconfirmedHydrationPromise;
  unconfirmedHydrationPromise = (async () => {
    if (typeof chrome?.storage?.session?.get !== "function") return;
    try {
      const stored = await chrome.storage.session.get(UNCONFIRMED_OPS_SESSION_KEY);
      const list = stored?.[UNCONFIRMED_OPS_SESSION_KEY];
      if (!Array.isArray(list)) return;
      for (const raw of list.slice(-MAX_UNCONFIRMED_OPS)) {
        if (!raw || typeof raw !== "object" || typeof raw.request_id !== "string" || typeof raw.action_kind !== "string") {
          continue;
        }
        if (unconfirmedOps.has(raw.request_id)) continue;
        unconfirmedOps.set(raw.request_id, {
          request_id: raw.request_id,
          action_kind: raw.action_kind,
          external_op: typeof raw.external_op === "string" ? raw.external_op : null,
          provider: typeof raw.provider === "string" ? raw.provider : null,
          operation_id: typeof raw.operation_id === "string" ? raw.operation_id : null,
          command_id: typeof raw.command_id === "string" ? raw.command_id : null,
          target_node_id: typeof raw.target_node_id === "string" ? raw.target_node_id : null,
          subscription_id: typeof raw.subscription_id === "string" ? raw.subscription_id : null,
          timed_out_at_ms: Number.isFinite(raw.timed_out_at_ms) ? raw.timed_out_at_ms : Date.now()
        });
      }
      while (unconfirmedOps.size > MAX_UNCONFIRMED_OPS) {
        const oldest = unconfirmedOps.keys().next().value;
        unconfirmedOps.delete(oldest);
      }
    } catch { /* Ignore unavailable session storage. */ }
  })();
  return unconfirmedHydrationPromise;
}

function recordUnconfirmedOp(requestId, action) {
  const entry = {
    request_id: requestId,
    action_kind: action.kind,
    external_op: action.kind === "external_operation" ? (action.operation?.op ?? null) : null,
    provider: action.provider ?? null,
    operation_id: action.operation?.operation_id ?? null,
    command_id: action.operation?.command_id ?? action.command_id ?? null,
    target_node_id: action.target_node_id ?? action.node_id ?? null,
    subscription_id: action.subscription_id ?? null,
    timed_out_at_ms: Date.now()
  };
  unconfirmedOps.set(requestId, entry);
  while (unconfirmedOps.size > MAX_UNCONFIRMED_OPS) {
    const oldest = unconfirmedOps.keys().next().value;
    unconfirmedOps.delete(oldest);
  }
  persistUnconfirmedOps();
  bridgeSnapshotRevision += 1;
  broadcastBridgeState();
  return entry;
}

function recordUncertainExternalOpResult(requestId, result) {
  const entry = {
    request_id: requestId,
    action_kind: "external_operation",
    external_op: typeof result.external_op === "string" ? result.external_op : null,
    provider: typeof result.provider === "string" ? result.provider : null,
    operation_id: typeof result.operation_id === "string" ? result.operation_id : null,
    command_id: typeof result.command_id === "string" ? result.command_id : null,
    target_node_id: typeof result.target_node_id === "string" ? result.target_node_id : null,
    subscription_id: null,
    timed_out_at_ms: Date.now()
  };
  unconfirmedOps.set(requestId, entry);
  while (unconfirmedOps.size > MAX_UNCONFIRMED_OPS) {
    const oldest = unconfirmedOps.keys().next().value;
    unconfirmedOps.delete(oldest);
  }
  persistUnconfirmedOps();
  return entry;
}

function unconfirmedResultFromEntry(op) {
  return {
    type: "unconfirmed",
    code: "unconfirmed",
    request_id: op.request_id,
    action_kind: op.action_kind,
    external_op: op.external_op,
    provider: op.provider,
    operation_id: op.operation_id,
    command_id: op.command_id
  };
}

async function queryAndRecordTabObservations(tabId, tabUrl, documentId = null) {
  if (!Number.isSafeInteger(tabId) || tabId < 0 || typeof tabUrl !== "string") return 0;
  const expectedPageUrl = normalizePageUrl(tabUrl);
  if (!expectedPageUrl) return 0;
  const adapter = matchSiteAdapter(expectedPageUrl);
  if (!adapter?.passiveObserver) return 0;
  if (typeof chrome?.tabs?.sendMessage !== "function") return 0;

  const startRoute = sniffer.getTabRouteState(tabId);
  let reply;
  try {
    reply = await chrome.tabs.sendMessage(
      tabId,
      { type: "query_passive_observation", url: expectedPageUrl },
      { frameId: 0 }
    );
  } catch {
    return 0;
  }
  if (!reply || reply.ok !== true || reply.messageType !== adapter.passiveObserver.messageType
      || !Array.isArray(reply.observations)) {
    return 0;
  }

  // Verify tab did not navigate, reload, change document, or close while query was in flight.
  const routeAfterSend = sniffer.getTabRouteState(tabId);
  if (routeAfterSend.generation !== startRoute.generation) return 0;
  if (routeAfterSend.url && routeAfterSend.url !== expectedPageUrl) return 0;
  if (documentId && routeAfterSend.documentId && routeAfterSend.documentId !== documentId) return 0;

  if (typeof chrome?.tabs?.get === "function") {
    let liveTab;
    try {
      liveTab = await chrome.tabs.get(tabId);
    } catch {
      return 0;
    }
    if (!liveTab || normalizePageUrl(liveTab.url) !== expectedPageUrl) return 0;
    const routeAfterTabCheck = sniffer.getTabRouteState(tabId);
    if (routeAfterTabCheck.generation !== startRoute.generation) return 0;
    if (routeAfterTabCheck.url && routeAfterTabCheck.url !== expectedPageUrl) return 0;
    if (documentId && routeAfterTabCheck.documentId && routeAfterTabCheck.documentId !== documentId) return 0;
  }

  let recorded = 0;
  for (const rawPayload of reply.observations.slice(0, 32)) {
    const normalized = typeof adapter.passiveObserver.normalizeObservation === "function"
      ? adapter.passiveObserver.normalizeObservation(rawPayload, expectedPageUrl)
      : rawPayload;
    if (normalized && sniffer.recordObservation(tabId, adapter.id, normalized, {
      documentId: documentId ?? routeAfterSend.documentId ?? null,
      url: expectedPageUrl
    })) {
      recorded += 1;
    }
  }
  return recorded;
}

/**
 * Install strictly scoped, extension-only declarative `Referer` session rules
 * declared by site adapters. Rules ONLY apply to requests initiated by this
 * extension (`initiatorDomains: [chrome.runtime.id]`), ONLY set `Referer`, and
 * never modify `Cookie`, `Authorization`, or normal web page requests.
 */
export async function syncPreviewHeaderRules() {
  if (typeof chrome?.declarativeNetRequest?.updateSessionRules !== "function") return;
  const extId = chrome?.runtime?.id;
  if (typeof extId !== "string" || !extId) return;
  try {
    const rules = collectPreviewHeaderRules()
      .filter((rule) => Boolean(sanitizePreviewUrlFilter(rule.urlFilter)))
      .slice(0, MAX_PREVIEW_HEADER_RULES);
    const addRules = rules.map((rule, idx) => ({
      id: PREVIEW_HEADER_RULE_ID_START + idx,
      priority: 1,
      action: {
        type: "modifyHeaders",
        requestHeaders: [
          { header: "Referer", operation: "set", value: rule.referer }
        ]
      },
      condition: {
        urlFilter: rule.urlFilter,
        initiatorDomains: [extId],
        resourceTypes: [...rule.resourceTypes]
      }
    }));
    let removeRuleIds;
    if (typeof chrome.declarativeNetRequest.getSessionRules === "function") {
      const existing = await chrome.declarativeNetRequest.getSessionRules();
      removeRuleIds = (Array.isArray(existing) ? existing : [])
        .map((r) => r?.id)
        .filter((id) => Number.isSafeInteger(id) && id >= PREVIEW_HEADER_RULE_ID_START && id <= PREVIEW_HEADER_RULE_ID_END);
      if (!removeRuleIds.length && !addRules.length) return;
    } else {
      removeRuleIds = Array.from({ length: MAX_PREVIEW_HEADER_RULES }, (_, idx) => PREVIEW_HEADER_RULE_ID_START + idx);
    }
    await chrome.declarativeNetRequest.updateSessionRules({ removeRuleIds, addRules });
  } catch { /* Ignore unavailable DNR session rules. */ }
}

async function syncPassiveObservers() {
  if (typeof chrome?.scripting?.registerContentScripts !== "function"
      || typeof chrome?.permissions?.contains !== "function") {
    return;
  }
  const configs = collectPassiveObserverConfigs();
  if (!configs.length) return;
  for (const cfg of configs) {
    try {
      const granted = await chrome.permissions.contains({ origins: cfg.matches });
      if (!granted) continue;
      const scripts = [];
      if (cfg.mainWorldScript) {
        scripts.push({
          id: `trove-obs-main-${cfg.id}`,
          matches: cfg.matches,
          js: [cfg.mainWorldScript],
          runAt: "document_start",
          world: "MAIN"
        });
      }
      if (cfg.isolatedBridgeScript) {
        scripts.push({
          id: `trove-obs-bridge-${cfg.id}`,
          matches: cfg.matches,
          js: [cfg.isolatedBridgeScript],
          runAt: "document_start",
          world: "ISOLATED"
        });
      }
      if (!scripts.length) continue;
      const existing = typeof chrome.scripting.getRegisteredContentScripts === "function"
        ? await chrome.scripting.getRegisteredContentScripts({ ids: scripts.map((s) => s.id) })
        : [];
      const existingIds = new Set(existing.map((entry) => entry.id));
      const toRegister = scripts.filter((entry) => !existingIds.has(entry.id));
      if (toRegister.length) {
        await chrome.scripting.registerContentScripts(toRegister);
      }
    } catch { /* Ignore ungranted/unavailable scripting registration. */ }
  }
}

// Timeout and disconnect leave the same transport uncertainty. Capture
// receipts are already checkpointed and never enter the generic RPC list.
function interruptBridgeRpc(request_id) {
  const pending = pendingBridgeRpcs.get(request_id);
  if (!pending) return;
  pendingBridgeRpcs.delete(request_id);
  clearTimeout(pending.timer);
  const result = pending.action.kind === "submit_capture" ? { type: "unconfirmed" }
    : isMutatingBridgeAction(pending.action) ? unconfirmedResultFromEntry(recordUnconfirmedOp(request_id, pending.action))
    : { type: "error", code: "host_unavailable" };
  pending.resolve({ version: 1, type: "bridge_response", request_id, result });
}

function dispatchBridgeRpc(action, timeoutMs = BRIDGE_RPC_TIMEOUT_MS, requestId = uuidv7(), taskRead = false) {
  const missingCap = requiredNativeCapability(action?.kind);
  if (missingCap && !isNativeActionSupported(action.kind)) {
    return {
      posted: false,
      promise: Promise.resolve({
        version: 1,
        type: "bridge_response",
        request_id: requestId,
        result: {
          type: "error",
          code: "unsupported",
          capability: missingCap,
          message: `Native host does not advertise required capability "${missingCap}" for "${action.kind}"`
        }
      })
    };
  }
  if (!connection || connection.closing || connection.session.closed) {
    return {
      posted: false,
      promise: Promise.resolve({
        version: 1,
        type: "bridge_response",
        request_id: requestId,
        result: { type: "error", code: "host_unavailable" }
      })
    };
  }
  const reference = ["submit_capture", "capture_step", "compare_receipts", "check_imports"].includes(action.kind)
    ? { kind: action.kind } : action;
  let posted = false;
  const promise = new Promise((resolve) => {
    const timer = setTimeout(() => interruptBridgeRpc(requestId), timeoutMs);
    pendingBridgeRpcs.set(requestId, { resolve, timer, action: reference, taskRead });
    try {
      connection.port.postMessage({
        version: 1,
        type: "bridge_request",
        request_id: requestId,
        action
      });
      posted = true;
    } catch {
      clearTimeout(timer);
      pendingBridgeRpcs.delete(requestId);
      resolve({
        version: 1,
        type: "bridge_response",
        request_id: requestId,
        result: { type: "error", code: "host_unavailable" }
      });
    }
  });
  return { posted, promise };
}

function sendBridgeRpc(action, timeoutMs = BRIDGE_RPC_TIMEOUT_MS, requestId = uuidv7(), taskRead = false) {
  return dispatchBridgeRpc(action, timeoutMs, requestId, taskRead).promise;
}

async function checkHlsHopAllowed(rawUrl, { allowLoopback = false } = {}) {
  let parsed;
  try { parsed = networkUrl(rawUrl); } catch { return { ok: false, error: "invalid_url" }; }
  if (!isAllowedHlsProbeUrl(parsed.href, { allowLoopback })) {
    return { ok: false, error: "disallowed_destination" };
  }
  if (typeof chrome?.permissions?.contains === "function") {
    try {
      const allowed = await chrome.permissions.contains({ origins: [`${parsed.origin}/*`] });
      if (!allowed) return { ok: false, error: "permission_required" };
    } catch {
      return { ok: false, error: "permission_required" };
    }
  }
  return { ok: true, url: parsed };
}

async function fetchBoundedPlaylistText(initialHref, maxBytes = MAX_HLS_PLAYLIST_BYTES, { allowLoopback = false } = {}) {
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), HLS_PROBE_TIMEOUT_MS);
  try {
    let currentHref = initialHref;
    for (let hop = 0; hop <= MAX_HLS_REDIRECT_HOPS; hop++) {
      const check = await checkHlsHopAllowed(currentHref, { allowLoopback });
      if (!check.ok) return check;
      const currentUrl = check.url;
      const response = await fetch(currentUrl.href, {
        method: "GET",
        credentials: "omit",
        cache: "no-store",
        redirect: "manual",
        signal: controller.signal
      });
      if (response.type === "opaqueredirect" || (response.status >= 300 && response.status < 400)) {
        const location = typeof response.headers?.get === "function" ? response.headers.get("location") : null;
        if (!location) return { ok: false, error: "redirect_blocked" };
        if (hop >= MAX_HLS_REDIRECT_HOPS) return { ok: false, error: "too_many_redirects" };
        try {
          currentHref = new URL(location, currentUrl.href).href;
        } catch {
          return { ok: false, error: "invalid_redirect_url" };
        }
        continue;
      }
      if (!response.ok) return { ok: false, error: `http_${response.status}` };
      if (response.body && typeof response.body.getReader === "function") {
        const reader = response.body.getReader();
        let size = 0;
        const chunks = [];
        try {
          for (;;) {
            const { done, value } = await reader.read();
            if (done) break;
            size += value.byteLength;
            if (size > maxBytes) return { ok: false, error: "playlist_too_large" };
            chunks.push(value);
          }
        } finally {
          await reader.cancel().catch(() => {});
        }
        const bytes = new Uint8Array(size);
        let offset = 0;
        for (const chunk of chunks) { bytes.set(chunk, offset); offset += chunk.byteLength; }
        return { ok: true, text: new TextDecoder().decode(bytes), finalUrl: currentUrl.href };
      }
      const text = await response.text();
      if (new TextEncoder().encode(text).byteLength > maxBytes) {
        return { ok: false, error: "playlist_too_large" };
      }
      return { ok: true, text, finalUrl: currentUrl.href };
    }
    return { ok: false, error: "too_many_redirects" };
  } catch {
    return { ok: false, error: "fetch_failed" };
  } finally {
    clearTimeout(timer);
  }
}

export async function probeHlsPlaylist(rawUrl, bandwidthBps = null, { allowLoopback = false } = {}) {
  const fetched = await fetchBoundedPlaylistText(rawUrl, MAX_HLS_PLAYLIST_BYTES, { allowLoopback });
  if (!fetched.ok) return fetched;
  const playlist = parseHlsPlaylist(fetched.text, fetched.finalUrl, bandwidthBps);
  if (!playlist) return { ok: false, error: "invalid_playlist" };

  // When master playlist has variants, probe the default selected variant's media playlist
  // once (bounded <= 512 KiB, enforcing SSRF/origin/redirect policy at every hop) to populate
  // duration, segment count, and estimated byte size.
  if (playlist.type === "master" && playlist.variants.length > 0) {
    const primary = selectDefaultQuality(playlist.variants);
    if (primary?.url) {
      try {
        const sub = await fetchBoundedPlaylistText(primary.url, MAX_HLS_PLAYLIST_BYTES, { allowLoopback });
        if (sub.ok) {
          const mediaInfo = parseHlsPlaylist(sub.text, sub.finalUrl, primary.bitrate_bps);
          if (mediaInfo?.type === "media") {
            playlist.totalDurationSec = mediaInfo.totalDurationSec;
            playlist.durationMs = mediaInfo.durationMs;
            playlist.segmentCount = mediaInfo.segmentCount;
            playlist.bandwidthBps = primary.bitrate_bps ?? mediaInfo.bandwidthBps;
            playlist.estimatedSizeBytes = mediaInfo.estimatedSizeBytes;
            playlist.targetDurationSec = mediaInfo.targetDurationSec;
            playlist.isLive = mediaInfo.isLive;
          }
        }
      } catch { /* Keep master variants without media stats. */ }
    }
  }
  return { ok: true, playlist };
}

function sanitizeViewModeBySite(raw) {
  if (!raw || typeof raw !== "object" || Array.isArray(raw)) return {};
  const entries = [];
  for (const [key, value] of Object.entries(raw)) {
    if (typeof key !== "string" || !SITE_KEY_RE.test(key)) continue;
    if (!VIEW_MODES.has(value)) continue;
    entries.push([key, value]);
  }
  return Object.fromEntries(entries.slice(-MAX_VIEW_MODE_SITES));
}

async function readUiPrefs() {
  try {
    const stored = await chrome.storage.local.get(UI_PREFS_KEY);
    const prefs = stored?.[UI_PREFS_KEY];
    const minImageDimension = Number.isSafeInteger(prefs?.minImageDimension) && prefs.minImageDimension >= 0 && prefs.minImageDimension <= 4096
      ? prefs.minImageDimension : DEFAULT_MIN_IMAGE_DIMENSION;
    const autoCollapseOnSubmit = Boolean(prefs?.autoCollapseOnSubmit);
    const viewModeBySite = sanitizeViewModeBySite(prefs?.viewModeBySite);
    sniffer.setMinImageDimension(minImageDimension);
    return { minImageDimension, autoCollapseOnSubmit, viewModeBySite };
  } catch {
    return { minImageDimension: DEFAULT_MIN_IMAGE_DIMENSION, autoCollapseOnSubmit: false, viewModeBySite: {} };
  }
}

async function writeUiPrefs(next) {
  const current = await readUiPrefs();
  let viewModeBySite = current.viewModeBySite ?? {};
  if (next?.viewModeBySite && typeof next.viewModeBySite === "object" && !Array.isArray(next.viewModeBySite)) {
    const ordered = new Map(Object.entries(viewModeBySite));
    for (const [key, value] of Object.entries(next.viewModeBySite)) {
      if (typeof key !== "string" || !SITE_KEY_RE.test(key)) continue;
      if (!VIEW_MODES.has(value)) continue;
      ordered.delete(key);
      ordered.set(key, value);
    }
    while (ordered.size > MAX_VIEW_MODE_SITES) {
      const oldest = ordered.keys().next().value;
      ordered.delete(oldest);
    }
    viewModeBySite = Object.fromEntries(ordered.entries());
  }
  const merged = {
    minImageDimension: Number.isSafeInteger(next?.minImageDimension) && next.minImageDimension >= 0 && next.minImageDimension <= 4096
      ? next.minImageDimension : current.minImageDimension,
    autoCollapseOnSubmit: typeof next?.autoCollapseOnSubmit === "boolean"
      ? next.autoCollapseOnSubmit : current.autoCollapseOnSubmit,
    viewModeBySite
  };
  sniffer.setMinImageDimension(merged.minImageDimension);
  try {
    await chrome.storage.local.set({ [UI_PREFS_KEY]: merged });
  } catch { /* Best-effort UI preference persistence. */ }
  return merged;
}

async function reconnectLater() {
  await chrome.alarms.create(RECONNECT, { delayInMinutes: 0.5 });
}

function teardown(current, disconnect) {
  if (current.closing) return current.closing;
  current.status.clear();
  bridgeRouteGeneration += 1;
  bridgeSnapshotRevision += 1;
  bridgeDisconnectedAtMs = Date.now();
  bridgeState = markBridgeStateJobsStale(bridgeState, "disconnected", bridgeDisconnectedAtMs);
  for (const id of [...pendingBridgeRpcs.keys()]) interruptBridgeRpc(id);
  if (panelReceiptJournal.size > 0) {
    void panelReceiptJournal
      .markAllInFlightUnknown("native_port_disconnected", bridgeDisconnectedAtMs, dispatchedInMemory)
      .catch(() => {});
  }
  if (panelPorts.size > 0) {
    broadcastPanelPorts({
      type: "panel_disconnect",
      reason: disconnect ? "protocol_failure" : "native_port_disconnected",
      ...panelSnapshotPayload({ authoritativePending: panelReceiptJournal.hydrated })
    });
  }
  broadcastBridgeState({ skipPanelPorts: true });
  current.closing = (async () => {
    await current.session.close();
    await Promise.all([receipts.drain(), relayReceipts.drain()]);
    if (connection === current) connection = undefined;
    await reconnectLater();
  })();
  // Calling disconnect does not fire onDisconnect at this end of a Chrome Port.
  if (disconnect) {
    try { current.port.disconnect(); } catch { /* The peer may already be gone. */ }
  }
  return current.closing;
}

async function open() {
  if (opening) return opening;
  if (connection) return;
  opening = (async () => {
    await chrome.storage.local.setAccessLevel({ accessLevel: "TRUSTED_CONTEXTS" });
    const stored = await chrome.storage.local.get("nativeBrowserId");
    let browserId = stored.nativeBrowserId;
    if (browserId === undefined) {
      browserId = uuidv7();
      await chrome.storage.local.set({ nativeBrowserId: browserId });
    }
    if (!validBrowserId(browserId)) throw new Error("Invalid browser identity");
    const port = chrome.runtime.connectNative(NATIVE_HOST);
    bridgeRouteGeneration += 1;
    const current = {
      port,
      session: undefined,
      closing: undefined,
      confirmed: false,
      helloCapabilities: null,
      status: new CredentialStatusView(browserId)
    };
    current.session = new NativeSession(chrome, (frame) => port.postMessage(frame), {
      protocolFailure: () => { void teardown(current, true); }
    });
    connection = current;
    port.onMessage.addListener((frame) => {
      if (current.closing || current.session.closed || connection !== current) return;
      if (frame?.type === "hello_ack" || frame?.type === "bridge_hello") {
        current.confirmed = true;
        if (frame.capabilities && typeof frame.capabilities === "object") {
          current.helloCapabilities = { ...(current.helloCapabilities ?? {}), ...frame.capabilities };
          bridgeSnapshotRevision += 1;
          broadcastBridgeState();
        }
        return;
      }
      if (frame?.type === "credential_status") {
        current.confirmed = true;
        current.status.accept(frame);
        return;
      }
      if (frame?.type === "bridge_state" && frame.state && typeof frame.state === "object") {
        current.confirmed = true;
        if (frame.capabilities && typeof frame.capabilities === "object") {
          current.helloCapabilities = { ...(current.helloCapabilities ?? {}), ...frame.capabilities };
        }
        bridgeSnapshotRevision += 1;
        bridgeDisconnectedAtMs = null;
        bridgeState = frame.state;
        applyAuthoritativeReceiptsFromBridgeState(bridgeState);
        broadcastBridgeState();
        if (panelPorts.size > 0 || panelReceiptJournal.size > 0 || !panelReceiptJournal.hydrated) {
          void reconcilePersistedUiReceipts().then(() => {
            if (panelPorts.size > 0) {
              bridgeSnapshotRevision += 1;
              broadcastPanelPorts({
                type: "panel_snapshot",
                ...panelSnapshotPayload({ authoritativePending: panelReceiptJournal.hydrated })
              });
            }
          }).catch(() => {});
        }
        return;
      }
      if (frame?.type === "bridge_response" && typeof frame.request_id === "string") {
        const wasConfirmed = current.confirmed;
        current.confirmed = true;
        const pending = pendingBridgeRpcs.get(frame.request_id);
        // Passive task reads must not clear uncertain writes, replace the node
        // snapshot, or feed their own result back into another refresh.
        if (pending?.taskRead) {
          pendingBridgeRpcs.delete(frame.request_id);
          clearTimeout(pending.timer);
          pending.resolve(frame);
          return;
        }
        if (!pending && frame.result?.type === "capture_report") {
          void receipts.accept(frame).catch(() => {});
        }
        let stateChanged = !wasConfirmed;
        if (frame.result?.type === "external_operation_uncertain") {
          recordUncertainExternalOpResult(frame.request_id, frame.result);
          stateChanged = true;
        } else {
          const wasUnconfirmed = unconfirmedOps.delete(frame.request_id);
          if (wasUnconfirmed) {
            persistUnconfirmedOps();
            stateChanged = true;
          }
        }
        if (frame.result?.type === "bridge_state" && frame.result.state) {
          observeJobReplacementsFromList(frame.result.state.jobs);
          bridgeState = {
            ...frame.result.state,
            job_replacements: Object.fromEntries(jobReplacements)
          };
          stateChanged = true;
        } else if (frame.result?.type === "preferences" && frame.result.preferences) {
          bridgeState = { ...bridgeState, preferences: frame.result.preferences };
          stateChanged = true;
        } else if (frame.result?.type === "job_updated" && frame.result.job) {
          const updated = frame.result.job;
          const requestedOldId = pending?.action?.kind === "job_action"
            && pending.action.job_action === "retry"
            && pending.action.node_id === updated.node_id
            && pending.action.command_id !== updated.command_id
            ? pending.action.command_id
            : null;
          const replacedOldId = updated.replaces_command_id || requestedOldId;
          if (replacedOldId) {
            recordJobReplacement(updated.node_id, replacedOldId, updated.command_id);
          }
          if (updated.replaced_by_command_id) {
            recordJobReplacement(updated.node_id, updated.command_id, updated.replaced_by_command_id);
          }
          if (upsertBridgeStateJob(updated)) {
            if (replacedOldId) {
              bridgeState = {
                ...bridgeState,
                jobs: (bridgeState.jobs ?? []).map((j) =>
                  (j.node_id === updated.node_id && (j.run_command_id ?? j.command_id) === replacedOldId)
                    ? { ...j, can_retry: false, replaced_by_command_id: updated.command_id }
                    : j
                ),
                job_replacements: Object.fromEntries(jobReplacements)
              };
            } else if (jobReplacements.size > 0) {
              bridgeState = {
                ...bridgeState,
                job_replacements: Object.fromEntries(jobReplacements)
              };
            }
            stateChanged = true;
          }
        } else if (frame.result?.type === "external_operation" && frame.result.result?.operation_id
            && pending?.action?.kind === "external_operation" && pending.action.operation?.op === "get") {
          // A confirmed Get receipt reconciles any unconfirmed mutating entries for that exact operation_id.
          const opId = frame.result.result.operation_id;
          for (const [reqId, op] of [...unconfirmedOps.entries()]) {
            if (op.action_kind === "external_operation" && op.operation_id === opId) {
              unconfirmedOps.delete(reqId);
              stateChanged = true;
            }
          }
          if (stateChanged) persistUnconfirmedOps();
        }
        if (pending) {
          pendingBridgeRpcs.delete(frame.request_id);
          clearTimeout(pending.timer);
          pending.resolve(frame);
        }
        if (stateChanged) {
          bridgeSnapshotRevision += 1;
          broadcastBridgeState();
        }
        return;
      }
      void current.session.receive(frame);
      if (!current.closing && !current.session.closed
          && frame?.version === 1 && VALID_NATIVE_SESSION_TYPES.has(frame?.type)) {
        current.confirmed = true;
      }
    });
    port.onDisconnect.addListener(() => {
      // Consume Chrome's diagnostic without forwarding arbitrary native error text.
      void chrome.runtime.lastError;
      void teardown(current, false);
    });
    port.postMessage({ version: 1, type: "hello", browser_id: browserId });
  })().catch(async () => {
    if (connection) {
      await teardown(connection, true);
    } else await reconnectLater();
  }).finally(() => { opening = undefined; });
  return opening;
}

chrome.runtime.onInstalled.addListener(() => {
  sniffer.install();
  void open();
  void syncPassiveObservers();
  void syncPreviewHeaderRules();
});
chrome.runtime.onStartup.addListener(() => {
  sniffer.install();
  void open();
  void syncPassiveObservers();
  void syncPreviewHeaderRules();
});
chrome.alarms.onAlarm.addListener((alarm) => { if (alarm.name === RECONNECT) void open(); });
if (chrome.permissions?.onAdded?.addListener) {
  chrome.permissions.onAdded.addListener(() => {
    sniffer.install();
    void syncPassiveObservers();
    void syncPreviewHeaderRules();
  });
}

chrome.runtime.onMessage.addListener((message, sender, respond) => {
  if (sender?.id !== chrome.runtime.id) return false;

  // Content scripts receive only positions in this same-site batch. They
  // cannot choose a node, read the catalog directly or invoke bridge RPCs.
  if (message?.type === "import_badges") {
    void pageImports.read(sender, message.entries).then(respond, () => respond({ imported: [] }));
    return true;
  }
  if (message?.type === "passive_observation") {
    if (!Number.isSafeInteger(sender.tab?.id)
        || (sender.frameId !== undefined && sender.frameId !== 0)) {
      return false;
    }
    const adapter = matchSiteAdapter(sender.tab.url);
    if (adapter?.passiveObserver && message.messageType === adapter.passiveObserver.messageType) {
      const normalized = typeof adapter.passiveObserver.normalizeObservation === "function"
        ? adapter.passiveObserver.normalizeObservation(message.payload, sender.tab.url)
        : message.payload;
      if (normalized) {
        const prevObsRev = sniffer.getObservationRevision(sender.tab.id);
        if (sniffer.recordObservation(sender.tab.id, adapter.id, normalized, {
          documentId: sender.documentId,
          url: sender.tab.url
        }) && sniffer.getObservationRevision(sender.tab.id) !== prevObsRev) {
          notifyTabObservationsUpdated(sender.tab.id);
        }
      }
    }
    respond({ ok: true });
    return false;
  }

  // All remaining messages are privileged and restricted strictly to trusted extension UI pages.
  if (!isTrustedExtensionPageSender(sender, chrome.runtime)) return false;

  if (message?.type === "native_status" && Object.keys(message).length === 1) {
    respond({ connected: isPortOpen(), busy: Boolean(connection?.session.active),
      last_failure: connection?.session.lastFailure ?? null, permission_plan: connection?.session.permissionPlan ?? null,
      observation_diagnostics: connection?.session.watch.observationDiagnostics ?? [],
      credential_status: connection?.status.read() ?? { availability: "disconnected", frame: null } });
    return false;
  }
  if (message?.type === "bridge_snapshot" && Object.keys(message).length === 1) {
    void Promise.all([readUiPrefs(), hydrateUnconfirmedOps(), hydrateJobReplacements(), receipts.restore().catch(() => {}), relayReceipts.restore()]).then(([prefs]) => {
      const connected = isBridgeConnected();
      const connecting = isPortOpen() && !connected;
      const stateWithReplacements = {
        ...bridgeState,
        job_replacements: Object.fromEntries(jobReplacements)
      };
      respond({
        connected,
        connecting,
        state: stateWithReplacements,
        prefs,
        ...taskSnapshot()
      });
    });
    return true;
  }
  if (message?.type === "record_job_replacement") {
    const changed = recordJobReplacement(message.node_id, message.old_command_id, message.new_command_id);
    if (changed) broadcastBridgeState();
    respond({ ok: true });
    return false;
  }
  if (message?.type === "bridge_reconnect" && Object.keys(message).length === 1) {
    void (async () => {
      if (connection?.closing) {
        await connection.closing.catch(() => {});
      }
      if (!isPortOpen()) {
        await open();
      }
      const connected = isBridgeConnected();
      const connecting = isPortOpen() && !connected;
      respond({ ok: true, connected, connecting });
    })();
    return true;
  }
  if (message?.type === "bridge_rpc" && message.action && typeof message.action === "object") {
    const { action } = message;
    const op = action.kind === "external_operation" ? action.operation?.op : null;
    if (message.action.kind === "submit_capture") {
      void receipts.submit(message, (action, id) => sendBridgeRpc(action, BRIDGE_RPC_TIMEOUT_MS, id)).then(respond);
    } else if (action.kind === "load_job_targets") {
      const sanitized = sanitizeLoadJobTargetsAction(action);
      if (!sanitized) {
        respond({
          version: 1,
          type: "bridge_response",
          request_id: uuidv7(),
          result: { type: "error", code: "invalid_request" }
        });
      } else {
        void sendBridgeRpc(sanitized, BRIDGE_RPC_TIMEOUT_MS, uuidv7(), true).then(
          (frame) => respond(validateJobTargetsPageFrame(frame, sanitized)),
          () => respond({
            version: 1,
            type: "bridge_response",
            request_id: uuidv7(),
            result: { type: "error", code: "host_unavailable" }
          })
        );
      }
    } else if (message.task_read === true && (action.kind === "get_job" || op === "get")) {
      void receiptStep(action).then(async (frame) => {
        if (op === "get") {
          const receipt_update = await relayReceipts.accept(action, frame.result, { version: message.receipt_version });
          respond({ ...frame, receipt_update });
        } else respond(frame);
      });
    } else if (["dispatch", "publish", "inspect", "get", "cancel"].includes(op)) {
      const observe = (op === "dispatch" || op === "publish") && relayReceipts.observe(action, action.operation.operation_id);
      void sendBridgeRpc(action).then(async (frame) => {
        if (observe) await observe({ result: frame.result, finished: true });
        else await relayReceipts.accept(action, frame.result);
        respond(frame);
      });
    } else {
      void sendBridgeRpc(message.action).then(respond);
    }
    return true;
  }
  if (message?.type === "relay_import" && typeof sender.url === "string") {
    void Promise.all([hydrateUnconfirmedOps(), relayReceipts.restore()]).then(() => importRelay(message)).then(async (frame) => {
      await relayReceipts.drain();
      respond(frame);
    });
    return true;
  }
  if (message?.type === "capture_acknowledge_unknown") {
    void receipts.acknowledge(message.requestId).then((ok) => respond({ ok }), () => respond({ ok: false }));
    return true;
  }
  if (message?.type === "bridge_reconcile_unconfirmed") {
    void Promise.all([hydrateUnconfirmedOps(), receipts.restore()]).then(async () => {
      await receipts.reconcile(message.requestId, sendBridgeRpc);
      return sendBridgeRpc({ kind: "get_bridge_state" });
    }).catch(() => null).then((resp) => {
      if (resp?.result?.type === "bridge_state") {
        if (typeof message.requestId === "string") {
          unconfirmedOps.delete(message.requestId);
        } else if (typeof message.operationId === "string") {
          for (const [reqId, op] of [...unconfirmedOps.entries()]) {
            if (op.action_kind === "external_operation" && op.operation_id === message.operationId) {
              unconfirmedOps.delete(reqId);
            }
          }
        } else {
          // Capture receipts require an exact command lookup. Reconcile other actions
          // while preserving unreconciled paid external operations until Get confirms them.
          for (const [reqId, op] of [...unconfirmedOps.entries()]) {
            if (op.action_kind !== "external_operation") {
              unconfirmedOps.delete(reqId);
            }
          }
        }
        persistUnconfirmedOps();
        bridgeSnapshotRevision += 1;
        broadcastBridgeState();
        respond({ ok: true, state: bridgeState, ...taskSnapshot() });
      } else {
        respond({ ok: false, state: bridgeState, ...taskSnapshot() });
      }
    });
    return true;
  }
  if (message?.type === "query_tab_observations" && Number.isSafeInteger(message.tabId) && typeof message.url === "string") {
    void sniffer.hydrate().then(() => queryAndRecordTabObservations(message.tabId, message.url, message.documentId ?? null)).then((recorded) => {
      respond({ ok: true, recorded });
    });
    return true;
  }
  if (message?.type === "tab_sniff_state" && Number.isSafeInteger(message.tabId)) {
    const expectedDoc = (message.url || message.documentId)
      ? { url: message.url ?? null, documentId: message.documentId ?? null }
      : null;
    void sniffer.hydrate().then(() => {
      const media = sniffer.getMedia(message.tabId, message.minImageDimension, expectedDoc);
      const observations = sniffer.getObservations(message.tabId, expectedDoc);
      respond({ media, observations });
    });
    return true;
  }
  if (message?.type === "tab_badge_update" && Number.isSafeInteger(message.tabId)) {
    sniffer.badge(message.tabId, Number(message.count) || 0, message.tone);
    respond({ ok: true });
    return false;
  }
  if (message?.type === "ui_prefs_get" && Object.keys(message).length === 1) {
    void readUiPrefs().then(respond);
    return true;
  }
  if (message?.type === "ui_prefs_set" && message.prefs && typeof message.prefs === "object") {
    void writeUiPrefs(message.prefs).then(respond);
    return true;
  }
  if (message?.type === "panel_resync") {
    void handlePanelResync({ reconnect: message.reconnect !== false }).then(
      (payload) => respond({ type: "panel_handshake", ...payload }),
      () => {
        bridgeSnapshotRevision += 1;
        respond({ type: "panel_handshake", ...panelSnapshotPayload({ authoritativePending: panelReceiptJournal.hydrated }) });
      }
    );
    return true;
  }
  if (message?.type === "panel_command") {
    void handlePanelCommand(message).then(respond, (err) => {
      respond({
        ok: false,
        command_id: message.command_id ?? null,
        status: "failed",
        error: {
          code: err?.code ?? "panel_command_error",
          message: err?.message || "Panel command failed",
          retryable: true
        }
      });
    });
    return true;
  }
  if (message?.type === "panel_reconcile") {
    void handlePanelResync({ reconnect: true }).then(
      (payload) => respond({ type: "panel_handshake", ...payload }),
      () => {
        bridgeSnapshotRevision += 1;
        respond({ type: "panel_handshake", ...panelSnapshotPayload({ authoritativePending: panelReceiptJournal.hydrated }) });
      }
    );
    return true;
  }
  if (message?.type === "panel_dismiss_receipt" && typeof message.command_id === "string") {
    settledUiReceipts.delete(message.command_id);
    respond({ ok: true });
    return false;
  }
  if (message?.type === "panel_view_query") {
    void (async () => {
      if (!isNativeActionSupported("query_library_works")) {
        respond({
          ok: false,
          error: {
            code: "unsupported",
            capability: "library_panel",
            message: "Library rating via Native Messaging requires a host version supporting library_panel",
            retryable: false
          },
          snapshot: panelSnapshotPayload({ authoritativePending: panelReceiptJournal.hydrated })
        });
        return;
      }
      if (isPortOpen()) {
        const resp = await sendBridgeRpc({
          kind: "query_library_works",
          query_text: typeof message.query_text === "string" ? message.query_text : "",
          rating_filter: typeof message.rating_filter === "string" ? message.rating_filter : "all",
          batch_work_ids: Array.isArray(message.batch_work_ids) ? message.batch_work_ids : null
        });
        if (resp?.result?.type === "bridge_state" && resp.result.state) {
          bridgeState = resp.result.state;
          bridgeSnapshotRevision += 1;
        } else if (resp?.result?.type === "library_works" && resp.result.library) {
          bridgeState = { ...bridgeState, library: resp.result.library };
          bridgeSnapshotRevision += 1;
        }
      }
      respond({ ok: true, snapshot: panelSnapshotPayload({ authoritativePending: panelReceiptJournal.hydrated }) });
    })();
    return true;
  }
  if (message?.type === "probe_hls_playlist" && typeof message.url === "string") {
    void probeHlsPlaylist(message.url, message.bandwidthBps ?? null).then(respond);
    return true;
  }
  return false;
});

if (chrome.runtime?.onConnect?.addListener) {
  chrome.runtime.onConnect.addListener((port) => {
    if (!port || port.name !== PANEL_SYNC_PORT_NAME || !isTrustedExtensionPageSender(port.sender, chrome.runtime)) {
      try { port?.disconnect?.(); } catch { /* Ignore closed port. */ }
      return;
    }
    panelPorts.add(port);
    port.onDisconnect?.addListener?.(() => {
      // Closing a Popup or SidePanel only detaches UI observation; never cancel Rust/host work.
      panelPorts.delete(port);
    });
    port.onMessage?.addListener?.((msg) => {
      if (!msg || typeof msg !== "object") return;
      if (msg.type === "panel_resync" || msg.type === "panel_reconcile") {
        void handlePanelResync({ reconnect: msg.reconnect !== false }).then((payload) => {
          sendPanelHandshake(port, payload);
        }).catch(() => {});
      } else if (msg.type === "panel_command") {
        void handlePanelCommand(msg).catch(() => {});
      } else if (msg.type === "panel_dismiss_receipt" && typeof msg.command_id === "string") {
        settledUiReceipts.delete(msg.command_id);
      }
    });
    void handlePanelResync({ reconnect: false }).then(
      (payload) => sendPanelHandshake(port, payload),
      () => sendPanelHandshake(port, panelSnapshotPayload({ authoritativePending: panelReceiptJournal.hydrated }))
    );
  });
}

registerDevReload(chrome);
void hydrateUnconfirmedOps();
void hydrateJobReplacements();
void receipts.restore().catch(() => {});
void relayReceipts.restore();
void sniffer.hydrate();
void open();
void syncPassiveObservers();
void syncPreviewHeaderRules();
void pageImports.sync();
