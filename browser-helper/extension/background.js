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
  PANEL_SYNC_PORT_NAME,
  PendingReceiptJournal,
  markBridgeStateJobsStale,
  normalizeVersionFrontier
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

function isMutatingBridgeAction(action) {
  if (!action || typeof action !== "object") return false;
  if (MUTATING_BRIDGE_ACTIONS.has(action.kind)) return true;
  if (action.kind === "external_operation") {
    return MUTATING_EXTERNAL_OPS.has(action.operation?.op);
  }
  return false;
}

let opening;
let connection;
let bridgeState = { host_connected: false, nodes: [], preferences: {}, jobs: [] };
let bridgeRouteGeneration = 1;
let bridgeSnapshotRevision = 0;
let bridgeDisconnectedAtMs = null;
const panelPorts = new Set();
const panelReceiptJournal = new PendingReceiptJournal(chrome.storage?.local);
const settledUiReceipts = new Map();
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
    route_generation: bridgeRouteGeneration,
    revision: bridgeSnapshotRevision,
    connected,
    connecting,
    stale: !connected || bridgeState?.host_connected === false || bridgeState?.observation_stale === true,
    disconnected_at_ms: bridgeDisconnectedAtMs,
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

function broadcastPanelPorts(frame) {
  for (const port of Array.from(panelPorts)) {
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
    const match = receiptsMap[pending.command_id];
    if (!match || typeof match !== "object") continue;
    if (match.status === "succeeded" && match.receipt) {
      recordSettledUiReceipt(pending, { status: "succeeded", receipt: match.receipt });
      void panelReceiptJournal.remove(pending.command_id, { flush: false });
      changed = true;
    } else if (match.status === "failed" && match.error) {
      recordSettledUiReceipt(pending, { status: "failed", error: match.error });
      void panelReceiptJournal.remove(pending.command_id, { flush: false });
      changed = true;
    }
  }
  if (changed) {
    void panelReceiptJournal.persist();
  }
  return changed;
}

/**
 * Reconcile every persisted pending UI command receipt strictly by its original
 * `command_id` using read-only native queries (NEVER duplicating non-idempotent
 * writes). Confirmed receipts are cleared from `chrome.storage.local`; unconfirmed
 * ones remain marked `unknown_awaiting_reconcile`.
 */
async function reconcilePersistedUiReceipts() {
  await panelReceiptJournal.hydrate();
  if (panelReceiptJournal.size === 0 || !isPortOpen()) {
    return panelReceiptJournal.values();
  }

  let dirty = false;
  for (const entry of panelReceiptJournal.values()) {
    // 1) Check whether the latest authoritative bridgeState already confirmed this command_id.
    const inline = bridgeState?.command_receipts?.[entry.command_id];
    if (inline?.status === "succeeded" && inline.receipt) {
      recordSettledUiReceipt(entry, { status: "succeeded", receipt: inline.receipt });
      await panelReceiptJournal.remove(entry.command_id, { flush: false });
      dirty = true;
      continue;
    }
    if (inline?.status === "failed" && inline.error) {
      recordSettledUiReceipt(entry, { status: "failed", error: inline.error });
      await panelReceiptJournal.remove(entry.command_id, { flush: false });
      dirty = true;
      continue;
    }

    // 2) Send a strictly read-only lookup by original command_id (never re-dispatching the write).
    if (entry.action_key.startsWith("job.") && entry.node_id) {
      const resp = await sendBridgeRpc(
        { kind: "get_job", node_id: entry.node_id, command_id: entry.target_entity_id },
        BRIDGE_RPC_TIMEOUT_MS,
        uuidv7(),
        true
      );
      const job = resp?.result?.type === "job_updated" ? resp.result.job : null;
      if (job && job.command_id === entry.target_entity_id) {
        const expectedStates = entry.action_key === "job.cancel"
          ? new Set(["cancelled", "failed", "completed", "succeeded"])
          : entry.action_key === "job.pause"
            ? new Set(["paused", "completed", "succeeded", "cancelled"])
            : new Set(["running", "pending", "completed", "succeeded"]);
        if (expectedStates.has(job.state)) {
          recordSettledUiReceipt(entry, {
            status: "succeeded",
            receipt: { command_id: entry.command_id, detail: job }
          });
          await panelReceiptJournal.remove(entry.command_id, { flush: false });
          dirty = true;
          continue;
        }
      }
      if (entry.status.status !== "unknown_awaiting_reconcile") {
        await panelReceiptJournal.upsert(
          {
            ...entry,
            status: { status: "unknown_awaiting_reconcile", reason: "awaiting_job_reconcile" },
            updated_at_ms: Date.now()
          },
          { flush: false }
        );
        dirty = true;
      }
      continue;
    }

    const resp = await sendBridgeRpc(
      {
        kind: "get_command_receipt",
        command_id: entry.command_id,
        target_entity_id: entry.target_entity_id,
        action_key: entry.action_key
      },
      BRIDGE_RPC_TIMEOUT_MS,
      uuidv7(),
      true
    );
    const result = resp?.result;
    if (result?.type === "command_receipt" && result.command_id === entry.command_id) {
      if (result.status === "succeeded" && result.receipt) {
        recordSettledUiReceipt(entry, { status: "succeeded", receipt: result.receipt });
        await panelReceiptJournal.remove(entry.command_id, { flush: false });
        dirty = true;
        continue;
      }
      if (result.status === "failed" && result.error) {
        recordSettledUiReceipt(entry, { status: "failed", error: result.error });
        await panelReceiptJournal.remove(entry.command_id, { flush: false });
        dirty = true;
        continue;
      }
    }

    // Unconfirmed: retain original command_id in chrome.storage.local under UnknownAwaitingReconcile.
    const nextReason = result?.code ?? "receipt_unconfirmed";
    if (entry.status.status !== "unknown_awaiting_reconcile" || entry.status.reason !== nextReason) {
      await panelReceiptJournal.upsert(
        {
          ...entry,
          status: { status: "unknown_awaiting_reconcile", reason: nextReason },
          updated_at_ms: Date.now()
        },
        { flush: false }
      );
      dirty = true;
    }
  }

  if (dirty) {
    await panelReceiptJournal.persist();
  }
  return panelReceiptJournal.values();
}

let panelResyncInFlight = null;

async function handlePanelResync({ reconnect = true } = {}) {
  if (panelResyncInFlight) {
    return panelResyncInFlight;
  }
  panelResyncInFlight = (async () => {
    await Promise.all([
      panelReceiptJournal.hydrate(),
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

    const payload = panelSnapshotPayload({ authoritativePending: true });
    broadcastPanelPorts({ type: "panel_full_snapshot", ...payload });
    return payload;
  })().finally(() => {
    panelResyncInFlight = null;
  });
  return panelResyncInFlight;
}

async function handlePanelCommand(message) {
  await panelReceiptJournal.hydrate();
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

  // Deduplicate by original command_id so reconnects / double-clicks NEVER duplicate writes.
  const existingPending = panelReceiptJournal.get(commandId);
  if (existingPending) {
    return {
      ok: true,
      deduplicated: true,
      command_id: commandId,
      status: existingPending.status.status,
      reason: existingPending.status.reason ?? null,
      record: existingPending
    };
  }
  const existingSettled = settledUiReceipts.get(commandId);
  if (existingSettled) {
    return {
      ok: existingSettled.status.status === "succeeded",
      deduplicated: true,
      command_id: commandId,
      status: existingSettled.status.status,
      receipt: existingSettled.status.receipt ?? null,
      error: existingSettled.status.error ?? null,
      record: existingSettled
    };
  }

  const activeSameTarget = panelReceiptJournal.findActiveByTarget(targetEntityId);
  if (activeSameTarget) {
    return {
      ok: false,
      deduplicated: true,
      command_id: activeSameTarget.command_id,
      status: "failed",
      error: {
        code: "conflict",
        message: "Another command for this entity is still pending or awaiting reconciliation",
        retryable: false
      }
    };
  }

  if (!isPortOpen()) {
    return {
      ok: false,
      command_id: commandId,
      status: "failed",
      error: {
        code: "failed_precondition",
        message: "Disconnected from Trove native host — command was not sent",
        retryable: true
      }
    };
  }

  const submittedAt = Number.isSafeInteger(message.submitted_at_ms) ? message.submitted_at_ms : Date.now();
  const frozen = message.frozen && typeof message.frozen === "object" ? message.frozen : {};
  const persisted = await panelReceiptJournal.upsert(
    {
      command_id: commandId,
      category: message.category ?? "work_write",
      action_key: actionKey,
      target_entity_id: targetEntityId,
      node_id: typeof message.node_id === "string" ? message.node_id : null,
      frozen: {
        ...frozen,
        target_entity_id: targetEntityId,
        expected_version: frozen.expected_version != null
          ? normalizeVersionFrontier(frozen.expected_version)
          : null
      },
      idempotent_reconcilable: message.idempotent_reconcilable !== false,
      status: { status: "pending" },
      submitted_at_ms: submittedAt,
      updated_at_ms: submittedAt
    },
    { flush: true }
  );

  const wireAction = { ...nativeAction, command_id: nativeAction.command_id ?? commandId };
  const frame = await sendBridgeRpc(wireAction, BRIDGE_RPC_TIMEOUT_MS, commandId);
  const result = frame?.result;

  if (result?.type === "command_receipt" && result.command_id === commandId) {
    if (result.status === "succeeded" && result.receipt) {
      await panelReceiptJournal.remove(commandId, { flush: true });
      const settled = recordSettledUiReceipt(persisted, { status: "succeeded", receipt: result.receipt });
      const snapshot = panelSnapshotPayload({ authoritativePending: true });
      broadcastPanelPorts({ type: "panel_full_snapshot", ...snapshot });
      return { ok: true, command_id: commandId, status: "succeeded", receipt: result.receipt, record: settled, snapshot };
    }
    if (result.status === "failed" && result.error) {
      await panelReceiptJournal.remove(commandId, { flush: true });
      const settled = recordSettledUiReceipt(persisted, { status: "failed", error: result.error });
      const snapshot = panelSnapshotPayload({ authoritativePending: true });
      broadcastPanelPorts({ type: "panel_full_snapshot", ...snapshot });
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
    await panelReceiptJournal.remove(commandId, { flush: true });
    const settled = recordSettledUiReceipt(persisted, { status: "succeeded", receipt });
    const snapshot = panelSnapshotPayload({ authoritativePending: true });
    broadcastPanelPorts({ type: "panel_full_snapshot", ...snapshot });
    return { ok: true, command_id: commandId, status: "succeeded", receipt, record: settled, snapshot };
  }

  if (result?.type === "job_updated" && result.job) {
    const receipt = { command_id: commandId, detail: result.job };
    await panelReceiptJournal.remove(commandId, { flush: true });
    const settled = recordSettledUiReceipt(persisted, { status: "succeeded", receipt });
    const snapshot = panelSnapshotPayload({ authoritativePending: true });
    broadcastPanelPorts({ type: "panel_full_snapshot", ...snapshot });
    return { ok: true, command_id: commandId, status: "succeeded", receipt, record: settled, snapshot };
  }

  if (result?.type === "error" && !PANEL_TRANSPORT_UNCERTAIN_CODES.has(result.code)) {
    const error = {
      code: result.code ?? "failed",
      message: typeof result.message === "string" && result.message ? result.message : `Command failed (${result.code ?? "failed"})`,
      error_id: result.error_id ?? null,
      retryable: Boolean(result.retryable)
    };
    await panelReceiptJournal.remove(commandId, { flush: true });
    const settled = recordSettledUiReceipt(persisted, { status: "failed", error });
    const snapshot = panelSnapshotPayload({ authoritativePending: true });
    broadcastPanelPorts({ type: "panel_full_snapshot", ...snapshot });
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
  );
  const snapshot = panelSnapshotPayload({ authoritativePending: true });
  broadcastPanelPorts({ type: "panel_full_snapshot", ...snapshot });
  return {
    ok: false,
    command_id: commandId,
    status: "unknown_awaiting_reconcile",
    reason,
    record: uncertain,
    snapshot
  };
}

function broadcastBridgeState() {
  const target = captureTarget(bridgeState);
  if (target !== pageTarget) {
    pageTarget = target;
    pageImports.refresh();
  }
  const connected = isBridgeConnected();
  const connecting = isPortOpen() && !connected;
  if (panelPorts.size > 0) {
    broadcastPanelPorts({
      type: "panel_full_snapshot",
      ...panelSnapshotPayload({ authoritativePending: panelReceiptJournal.hydrated })
    });
  }
  if (typeof chrome?.runtime?.sendMessage !== "function") return;
  try {
    void Promise.resolve(chrome.runtime.sendMessage({
      type: "bridge_state_push",
      route_generation: bridgeRouteGeneration,
      connected,
      connecting,
      stale: !connected || bridgeState?.host_connected === false || bridgeState?.observation_stale === true,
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

function sendBridgeRpc(action, timeoutMs = BRIDGE_RPC_TIMEOUT_MS, requestId = uuidv7(), taskRead = false) {
  if (!connection || connection.closing || connection.session.closed) {
    return Promise.resolve({
      version: 1,
      type: "bridge_response",
      request_id: requestId,
      result: { type: "error", code: "host_unavailable" }
    });
  }
  const reference = ["submit_capture", "capture_step", "compare_receipts", "check_imports"].includes(action.kind)
    ? { kind: action.kind } : action;
  return new Promise((resolve) => {
    const timer = setTimeout(() => interruptBridgeRpc(requestId), timeoutMs);
    pendingBridgeRpcs.set(requestId, { resolve, timer, action: reference, taskRead });
    try {
      connection.port.postMessage({
        version: 1,
        type: "bridge_request",
        request_id: requestId,
        action
      });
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
    void panelReceiptJournal.markAllInFlightUnknown("native_port_disconnected", bridgeDisconnectedAtMs);
  }
  if (panelPorts.size > 0) {
    broadcastPanelPorts({
      type: "panel_disconnect",
      reason: disconnect ? "protocol_failure" : "native_port_disconnected",
      ...panelSnapshotPayload({ authoritativePending: panelReceiptJournal.hydrated })
    });
  }
  broadcastBridgeState();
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
    const current = { port, session: undefined, closing: undefined, confirmed: false, status: new CredentialStatusView(browserId) };
    current.session = new NativeSession(chrome, (frame) => port.postMessage(frame), {
      protocolFailure: () => { void teardown(current, true); }
    });
    connection = current;
    port.onMessage.addListener((frame) => {
      if (current.closing || current.session.closed || connection !== current) return;
      if (frame?.type === "credential_status") {
        current.confirmed = true;
        current.status.accept(frame);
        return;
      }
      if (frame?.type === "bridge_state" && frame.state && typeof frame.state === "object") {
        current.confirmed = true;
        bridgeSnapshotRevision += 1;
        bridgeDisconnectedAtMs = null;
        bridgeState = frame.state;
        applyAuthoritativeReceiptsFromBridgeState(bridgeState);
        broadcastBridgeState();
        if (panelPorts.size > 0 || panelReceiptJournal.size > 0) {
          void reconcilePersistedUiReceipts().then(() => {
            if (panelPorts.size > 0) {
              broadcastPanelPorts({
                type: "panel_full_snapshot",
                ...panelSnapshotPayload({ authoritativePending: true })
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
          bridgeState = frame.result.state;
          stateChanged = true;
        } else if (frame.result?.type === "preferences" && frame.result.preferences) {
          bridgeState = { ...bridgeState, preferences: frame.result.preferences };
          stateChanged = true;
        } else if (frame.result?.type === "job_updated" && frame.result.job) {
          const updated = frame.result.job;
          const jobs = (bridgeState.jobs ?? []).filter((j) => j.command_id !== updated.command_id || j.node_id !== updated.node_id);
          bridgeState = { ...bridgeState, jobs: [updated, ...jobs] };
          stateChanged = true;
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
        if (stateChanged) broadcastBridgeState();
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
    void Promise.all([readUiPrefs(), hydrateUnconfirmedOps(), receipts.restore().catch(() => {}), relayReceipts.restore()]).then(([prefs]) => {
      const connected = isBridgeConnected();
      const connecting = isPortOpen() && !connected;
      respond({
        connected,
        connecting,
        state: bridgeState,
        prefs,
        ...taskSnapshot()
      });
    });
    return true;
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
    void handlePanelResync({ reconnect: message.reconnect !== false }).then(respond, () => {
      respond(panelSnapshotPayload({ authoritativePending: panelReceiptJournal.hydrated }));
    });
    return true;
  }
  if (message?.type === "panel_command") {
    void handlePanelCommand(message).then(respond, () => {
      respond({
        ok: false,
        command_id: message.command_id ?? null,
        status: "unknown_awaiting_reconcile",
        reason: "panel_command_error"
      });
    });
    return true;
  }
  if (message?.type === "panel_reconcile") {
    void handlePanelResync({ reconnect: true }).then(respond, () => {
      respond(panelSnapshotPayload({ authoritativePending: panelReceiptJournal.hydrated }));
    });
    return true;
  }
  if (message?.type === "panel_dismiss_receipt" && typeof message.command_id === "string") {
    settledUiReceipts.delete(message.command_id);
    respond({ ok: true });
    return false;
  }
  if (message?.type === "panel_view_query") {
    void (async () => {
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
        void handlePanelResync({ reconnect: msg.reconnect !== false }).catch(() => {});
      } else if (msg.type === "panel_command") {
        void handlePanelCommand(msg).catch(() => {});
      } else if (msg.type === "panel_dismiss_receipt" && typeof msg.command_id === "string") {
        settledUiReceipts.delete(msg.command_id);
      }
    });
    void handlePanelResync({ reconnect: false }).then((payload) => {
      if (panelPorts.has(port)) {
        postToPanelPort(port, { type: "panel_full_snapshot", ...payload });
      }
    }).catch(() => {});
  });
}

registerDevReload(chrome);
void hydrateUnconfirmedOps();
void receipts.restore().catch(() => {});
void relayReceipts.restore();
void sniffer.hydrate();
void open();
void syncPassiveObservers();
void syncPreviewHeaderRules();
void pageImports.sync();
