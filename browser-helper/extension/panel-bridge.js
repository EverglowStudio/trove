// Pure JS/ESM snapshot bridge adapting Chrome MV3 Native Messaging & Service Worker
// messages into immutable `@trove/components` `StoreAdapter<T>` & `@trove/panels`
// snapshots. Contains ZERO WASM and performs ZERO JS rate/ETA calculation.
import { uuidv7 } from "./uuidv7.js";

export const PANEL_SYNC_PORT_NAME = "trove-panel-sync";
export const PENDING_UI_RECEIPTS_STORAGE_KEY = "trovePendingUiReceiptsV1";
export const MAX_PENDING_UI_RECEIPTS = 64;
export const MAX_TERMINAL_JOB_CACHE = 256;
export const MAX_BRIDGE_JOB_TARGETS = 64;
export const TARGET_KEY_HEX_RE = /^[0-9a-f]{64}$/;
const MAX_RETIRED_OBSERVATION_IDS = 64;
const JOB_OBSERVATION_GUARDS = new WeakMap();
const TARGET_OBSERVATION_GUARDS = new WeakMap();
const JOB_PAGINATION_STATES = new WeakMap();

export function isValidTargetKeyCursor(value) {
  return typeof value === "string" && TARGET_KEY_HEX_RE.test(value);
}

function freezeSortedTargetsMap(mapObj) {
  const keys = Object.keys(mapObj);
  keys.sort((a, b) => (a < b ? -1 : a > b ? 1 : 0));
  const sorted = {};
  for (const key of keys) {
    sorted[key] = mapObj[key];
  }
  return Object.freeze(sorted);
}

export const NATIVE_ACTION_REQUIRED_CAPABILITY = Object.freeze({
  query_library_works: "library_panel",
  set_work_rating: "library_panel",
  clear_work_rating: "library_panel",
  get_command_receipt: "command_receipts",
  get_job_results: "job_results",
  recheck_batch_visibility: "job_results",
});

export function formatJobTargetKey(nodeId, runCommandId) {
  return `${String(nodeId ?? "")}::${String(runCommandId ?? "")}`;
}

export function formatJobIdentityKey({
  node_id = "local",
  workspace_id = "default",
  namespace = "import",
  run_command_id = "",
} = {}) {
  return `${String(node_id || "local")}::${String(workspace_id || "default")}::${String(namespace || "import")}::${String(run_command_id ?? "")}`;
}

export function resolveNativeRpcCapabilities(state, helloCapabilities = null) {
  const sources = [
    state?.connection?.capabilities,
    state?.capabilities,
    helloCapabilities,
  ];
  const resolveFlag = (flag) => {
    for (const src of sources) {
      if (src && typeof src === "object" && Object.hasOwn(src, flag) && typeof src[flag] === "boolean") {
        return src[flag] === true;
      }
    }
    return false;
  };
  return Object.freeze({
    library_panel: resolveFlag("library_panel"),
    command_receipts: resolveFlag("command_receipts"),
    job_results: resolveFlag("job_results"),
  });
}

const TERMINAL_JOB_STATES = new Set(["completed", "succeeded", "failed", "cancelled"]);
const ACTIVE_JOB_STATES = new Set(["pending", "running", "draining"]);
const VALID_TOTAL_KINDS = new Set(["unknown", "exact", "estimated"]);
const VALID_ETA_KINDS = new Set([
  "exact",
  "estimated",
  "unknown",
  "estimating",
  "stalled",
  "paused",
  "queued",
  "backoff",
  "disconnected",
  "reused",
  "done",
]);
const VALID_WAITING_REASONS = new Set([
  "none",
  "queued",
  "paused",
  "backoff",
  "stalled",
  "reused",
  "disconnected",
  "estimating",
]);
const VALID_RATING_FILTERS = new Set(["all", "unrated", "rated", "min_4_stars"]);
const TRANSPORT_UNCERTAIN_CODES = new Set([
  "host_unavailable",
  "node_offline",
  "unconfirmed",
  "deadline_exceeded",
  "channel_closed",
  "outcome_unknown",
  "unavailable",
]);

/**
 * Immutable `StoreAdapter<T>` matching `@trove/components`.
 * `getSnapshot()` returns the exact same object reference across calls until state changes.
 * `subscribe(listener)` returns an idempotent unsubscribe that never cancels host work.
 */
export function createSnapshotStore(initial) {
  let current = initial;
  const listeners = new Set();

  const emit = () => {
    for (const listener of Array.from(listeners)) {
      listener();
    }
  };

  return {
    getSnapshot: () => current,
    getServerSnapshot: () => current,
    subscribe: (listener) => {
      listeners.add(listener);
      let active = true;
      return () => {
        if (!active) return;
        active = false;
        listeners.delete(listener);
      };
    },
    setSnapshot: (next) => {
      if (Object.is(current, next)) return;
      current = next;
      emit();
    },
    updateSnapshot: (updater) => {
      const next = updater(current);
      if (Object.is(current, next)) return;
      current = next;
      emit();
    },
    listenerCount: () => listeners.size,
  };
}

/**
 * Losslessly normalize an `ItemVersion` frontier so every `peer_id` stays a decimal string.
 */
export function normalizeVersionFrontier(version) {
  if (!Array.isArray(version) || version.length === 0) return [];
  const normalized = [];
  for (const entry of version) {
    if (!entry || typeof entry !== "object") continue;
    const rawPeer = entry.peer_id;
    let peerId;
    if (typeof rawPeer === "string" && /^\d+$/.test(rawPeer)) {
      peerId = rawPeer;
    } else if (typeof rawPeer === "bigint" && rawPeer >= 0n) {
      peerId = rawPeer.toString(10);
    } else if (typeof rawPeer === "number" && Number.isSafeInteger(rawPeer) && rawPeer >= 0) {
      peerId = String(rawPeer);
    } else {
      continue;
    }
    const counter = Number.isSafeInteger(entry.counter) && entry.counter >= 0 ? entry.counter : 0;
    normalized.push(Object.freeze({ peer_id: peerId, counter }));
  }
  return Object.freeze(normalized);
}

function versionFrontierToMap(version) {
  const normalized = normalizeVersionFrontier(version);
  const map = new Map();
  for (const entry of normalized) {
    const prev = map.get(entry.peer_id) ?? -1;
    if (entry.counter > prev) {
      map.set(entry.peer_id, entry.counter);
    }
  }
  return map;
}

function versionFrontiersEqual(a, b) {
  const mapA = versionFrontierToMap(a);
  const mapB = versionFrontierToMap(b);
  if (mapA.size !== mapB.size) return false;
  for (const [peer, counter] of mapA.entries()) {
    if (mapB.get(peer) !== counter) return false;
  }
  return true;
}

/**
 * Returns true iff CRDT frontier `candidate` strictly dominates `current`:
 * every peer present in `current` has an equal-or-greater counter in `candidate`,
 * and at least one peer in `candidate` has a strictly greater counter than in `current`.
 */
function versionFrontierStrictlyDominates(candidate, current) {
  const candMap = versionFrontierToMap(candidate);
  if (candMap.size === 0) return false;
  const currMap = versionFrontierToMap(current);
  for (const [peer, currCounter] of currMap.entries()) {
    const candCounter = candMap.get(peer);
    if (candCounter === undefined || candCounter < currCounter) {
      return false;
    }
  }
  for (const [peer, candCounter] of candMap.entries()) {
    const currCounter = currMap.get(peer);
    if (currCounter === undefined ? candCounter > 0 : candCounter > currCounter) {
      return true;
    }
  }
  return false;
}

function finiteNonNegative(value) {
  return typeof value === "number" && Number.isFinite(value) && value >= 0 ? value : null;
}

function firstSafeInteger(...values) {
  for (const value of values) {
    if (Number.isSafeInteger(value)) return value;
  }
  return null;
}

function normalizeJobState(rawState) {
  switch (rawState) {
    case "pending":
      return "pending";
    case "running":
      return "running";
    case "draining":
      return "draining";
    case "paused":
      return "paused";
    case "completed":
    case "succeeded":
      return "succeeded";
    case "cancelled":
      return "cancelled";
    case "failed":
      return "failed";
    default:
      return "unobserved";
  }
}

function isTerminalState(state) {
  return TERMINAL_JOB_STATES.has(state);
}

function normalizeRawEtaKind(rawEtaKind) {
  return typeof rawEtaKind === "string" && VALID_ETA_KINDS.has(rawEtaKind) ? rawEtaKind : null;
}

function normalizeWaitingReason(rawReason, rawEtaKind, state, stale, disconnected) {
  if (isTerminalState(state)) return "none";
  if (disconnected) return "disconnected";
  if (typeof rawReason === "string" && VALID_WAITING_REASONS.has(rawReason) && rawReason !== "none") {
    if (stale && rawReason !== "disconnected") return "disconnected";
    return rawReason;
  }
  if (stale) return "disconnected";
  const etaKind = normalizeRawEtaKind(rawEtaKind);
  if (etaKind && VALID_WAITING_REASONS.has(etaKind) && etaKind !== "none") {
    return etaKind;
  }
  if (typeof rawReason === "string" && VALID_WAITING_REASONS.has(rawReason)) {
    return rawReason;
  }
  if (state === "paused") return "paused";
  if (state === "pending") return "queued";
  return "none";
}

function normalizeEtaKind(rawEtaKind, { state, waitingReason, stale, disconnected, totalKind, etaSeconds }) {
  const validRaw = normalizeRawEtaKind(rawEtaKind);
  if (isTerminalState(state)) {
    if (state === "succeeded" || validRaw === "done") return "done";
    return "unknown";
  }
  if (disconnected || stale || waitingReason === "disconnected") {
    return "disconnected";
  }
  if (validRaw) {
    return validRaw;
  }
  if (waitingReason === "stalled") return "stalled";
  if (waitingReason === "paused" || state === "paused") return "paused";
  if (waitingReason === "queued" || state === "pending") return "queued";
  if (waitingReason === "backoff") return "backoff";
  if (waitingReason === "reused") return "reused";
  if (waitingReason === "estimating") return "estimating";
  if (etaSeconds !== null && etaSeconds !== undefined) {
    return totalKind === "estimated" ? "estimated" : "exact";
  }
  return "unknown";
}

function isRateStopped({ stale, disconnected, terminal, waitingReason, etaKind }) {
  return Boolean(
    stale
    || disconnected
    || terminal
    || waitingReason === "disconnected"
    || waitingReason === "paused"
    || waitingReason === "queued"
    || waitingReason === "backoff"
    || waitingReason === "reused"
    || etaKind === "disconnected"
    || etaKind === "paused"
    || etaKind === "queued"
    || etaKind === "backoff"
    || etaKind === "reused"
    || etaKind === "done",
  );
}

function isEtaStopped({ stopRate, waitingReason, etaKind }) {
  return Boolean(
    stopRate
    || waitingReason === "stalled"
    || waitingReason === "estimating"
    || etaKind === "stalled"
    || etaKind === "estimating"
    || etaKind === "unknown",
  );
}

function normalizeTotalKind(rawKind, total, estimatedFlag) {
  if (typeof rawKind === "string" && VALID_TOTAL_KINDS.has(rawKind)) {
    return rawKind;
  }
  if (total === null || total === undefined) return "unknown";
  return estimatedFlag ? "estimated" : "exact";
}

function isTargetExplicitlyNonTerminal(status) {
  return status === "running" || status === "draining" || status === "pending" || status === "paused";
}

function isTargetTerminal(target) {
  if (!target || typeof target !== "object") return false;
  const status = normalizeJobState(target.status);
  if (isTerminalState(status)) return true;
  if (isTargetExplicitlyNonTerminal(status)) return false;
  // NEVER treat `sealed: true` alone as terminal `succeeded` — a sealed target may still be publishing!
  return target.eta_kind === "done"
    || target.phase === "done"
    || target.phase === "failed"
    || target.phase === "cancelled";
}

function isTargetQueued(target) {
  if (!target || typeof target !== "object") return false;
  const status = normalizeJobState(target.status);
  return status === "pending"
    || target.phase === "queued"
    || target.waiting_reason === "queued"
    || target.eta_kind === "queued";
}

function isTargetActive(target) {
  return Boolean(target && typeof target === "object" && !isTargetTerminal(target) && !isTargetQueued(target));
}

function emptyObservationGuard() {
  return {
    active: null,
    retiredIds: new Set(),
    retiredOrder: [],
    idBindings: new Map(),
  };
}

function cloneObservationGuard(guard) {
  if (!guard) return emptyObservationGuard();
  return {
    active: guard.active ? { ...guard.active } : null,
    retiredIds: new Set(guard.retiredIds),
    retiredOrder: [...guard.retiredOrder],
    idBindings: new Map(
      Array.from(guard.idBindings.entries(), ([k, v]) => [k, { ...v }]),
    ),
  };
}

function seedObservationGuardFromWatermark(watermark) {
  const guard = emptyObservationGuard();
  if (!watermark || typeof watermark !== "object") return guard;
  const hasLive =
    (Number.isSafeInteger(watermark.sequence) && watermark.sequence > 0)
    || (typeof watermark.observation_id === "string" && watermark.observation_id.length > 0)
    || (Number.isSafeInteger(watermark.generation) && watermark.generation > 1)
    || (Number.isSafeInteger(watermark.attempt) && watermark.attempt > 1);
  if (!hasLive) return guard;
  const active = {
    attempt: Number.isSafeInteger(watermark.attempt) && watermark.attempt > 0 ? watermark.attempt : 1,
    generation: Number.isSafeInteger(watermark.generation) && watermark.generation > 0 ? watermark.generation : 1,
    sequence: Number.isSafeInteger(watermark.sequence) && watermark.sequence >= 0 ? watermark.sequence : 0,
    stage_instance: Number.isSafeInteger(watermark.stage_instance) ? watermark.stage_instance : 0,
    observation_id: typeof watermark.observation_id === "string" ? watermark.observation_id : "",
  };
  guard.active = active;
  if (active.observation_id) {
    guard.idBindings.set(active.observation_id, {
      generation: active.generation,
      attempt: active.attempt,
    });
  }
  return guard;
}

function getJobObservationGuard(row) {
  if (!row || typeof row !== "object") return emptyObservationGuard();
  const existing = JOB_OBSERVATION_GUARDS.get(row);
  if (existing) return existing;
  return seedObservationGuardFromWatermark(row.progress?.watermark);
}

function copyJobObservationGuard(fromRow, toRow) {
  if (!fromRow || !toRow || fromRow === toRow) return toRow;
  const guard = JOB_OBSERVATION_GUARDS.get(fromRow);
  if (guard) {
    JOB_OBSERVATION_GUARDS.set(toRow, guard);
  }
  return toRow;
}

function copyJobMeta(fromRow, toRow) {
  if (!fromRow || !toRow || fromRow === toRow) return toRow;
  copyJobObservationGuard(fromRow, toRow);
  const pagination = JOB_PAGINATION_STATES.get(fromRow);
  if (pagination) {
    JOB_PAGINATION_STATES.set(toRow, pagination);
  }
  return toRow;
}

function getTargetObservationGuard(target) {
  if (!target || typeof target !== "object") return emptyObservationGuard();
  const existing = TARGET_OBSERVATION_GUARDS.get(target);
  if (existing) return existing;
  return seedObservationGuardFromWatermark(target.watermark);
}

function copyTargetObservationGuard(fromTarget, toTarget) {
  if (!fromTarget || !toTarget || fromTarget === toTarget) return toTarget;
  const guard = TARGET_OBSERVATION_GUARDS.get(fromTarget);
  if (guard) {
    TARGET_OBSERVATION_GUARDS.set(toTarget, guard);
  }
  return toTarget;
}

function retireObservationId(guard, obsId) {
  if (!obsId || guard.retiredIds.has(obsId)) return;
  guard.retiredIds.add(obsId);
  guard.retiredOrder.push(obsId);
  while (guard.retiredOrder.length > MAX_RETIRED_OBSERVATION_IDS) {
    const evicted = guard.retiredOrder.shift();
    if (evicted !== undefined) {
      guard.retiredIds.delete(evicted);
      guard.idBindings.delete(evicted);
    }
  }
}

function bindObservationId(guard, obsId, generation, attempt) {
  if (!obsId || guard.idBindings.has(obsId)) return;
  guard.idBindings.set(obsId, { generation, attempt });
}

/**
 * Evaluate an incoming live `ObservationWatermark` against a per-job or per-target
 * `ObservationGuard` (matching `crates/trove-ui/src/management_ops/activity.rs`):
 * - Unconditionally rejects any retired `observation_id`.
 * - Binds each non-empty `observation_id` to a single `(generation, attempt)`.
 * - Permanently retires the superseded `observation_id` whenever advancing to a
 *   new non-empty `observation_id` (within or across generations/attempts).
 */
function evaluateObservationWatermark(prevGuard, incoming) {
  const nextGuard = cloneObservationGuard(prevGuard);
  const obsId = typeof incoming?.observation_id === "string" ? incoming.observation_id : "";

  if (obsId && nextGuard.retiredIds.has(obsId)) {
    return { accepted: false, guard: prevGuard };
  }
  if (obsId && nextGuard.idBindings.has(obsId)) {
    const bound = nextGuard.idBindings.get(obsId);
    if (bound.generation !== incoming.generation || bound.attempt !== incoming.attempt) {
      return { accepted: false, guard: prevGuard };
    }
  }

  const current = nextGuard.active;
  if (current) {
    if (incoming.generation < current.generation) {
      return { accepted: false, guard: prevGuard };
    }
    if (incoming.generation > current.generation) {
      if (current.observation_id && current.observation_id !== obsId) {
        retireObservationId(nextGuard, current.observation_id);
      }
      bindObservationId(nextGuard, obsId, incoming.generation, incoming.attempt);
      nextGuard.active = { ...incoming, observation_id: obsId };
      return { accepted: true, guard: nextGuard };
    }
    if (incoming.attempt > 0 && incoming.attempt < current.attempt) {
      return { accepted: false, guard: prevGuard };
    }
    if (incoming.attempt > current.attempt) {
      if (current.observation_id && current.observation_id !== obsId) {
        retireObservationId(nextGuard, current.observation_id);
      }
      bindObservationId(nextGuard, obsId, incoming.generation, incoming.attempt);
      nextGuard.active = { ...incoming, observation_id: obsId };
      return { accepted: true, guard: nextGuard };
    }
    if (obsId === current.observation_id) {
      if (incoming.sequence < current.sequence) {
        return { accepted: false, guard: prevGuard };
      }
      nextGuard.active = { ...incoming, observation_id: obsId };
      return { accepted: true, guard: nextGuard };
    }
    if (!obsId && current.observation_id) {
      return { accepted: false, guard: prevGuard };
    }
    // Brand-new non-empty observation identity within the same (generation, attempt):
    // permanently retire the superseded identity so delayed frames from it are rejected!
    if (current.observation_id) {
      retireObservationId(nextGuard, current.observation_id);
    }
    bindObservationId(nextGuard, obsId, incoming.generation, incoming.attempt);
    nextGuard.active = { ...incoming, observation_id: obsId };
    return { accepted: true, guard: nextGuard };
  }

  bindObservationId(nextGuard, obsId, incoming.generation, incoming.attempt);
  nextGuard.active = { ...incoming, observation_id: obsId };
  return { accepted: true, guard: nextGuard };
}

function markStageMeterStale(meter, reason) {
  const etaKind = reason === "disconnected" ? "disconnected" : (normalizeRawEtaKind(reason) ?? "disconnected");
  return Object.freeze({
    ...meter,
    waiting_reason: reason,
    eta_kind: etaKind,
    rate_per_sec: null,
    eta_seconds: null,
  });
}

function markTargetStale(target, reason) {
  if (isTargetTerminal(target)) {
    return target;
  }
  const etaKind = reason === "disconnected" ? "disconnected" : (normalizeRawEtaKind(reason) ?? "disconnected");
  const stageMeters = Array.isArray(target.stage_meters)
    ? target.stage_meters.map((m) => markStageMeterStale(m, reason))
    : [];
  const nextTarget = Object.freeze({
    ...target,
    observation_stale: true,
    waiting_reason: reason,
    eta_kind: etaKind,
    rate_per_sec: null,
    eta_seconds: null,
    stage_meters: Object.freeze(stageMeters),
  });
  return copyTargetObservationGuard(target, nextTarget);
}

function reconcileStageMeterTerminal(meter, terminalState) {
  const isSuccess = terminalState === "succeeded";
  const total = finiteNonNegative(meter?.total);
  const completed = isSuccess && total !== null
    ? Math.max(finiteNonNegative(meter?.completed) ?? 0, total)
    : (finiteNonNegative(meter?.completed) ?? 0);
  const totalKind = meter?.total_kind ?? "unknown";
  return Object.freeze({
    ...meter,
    completed,
    percent: totalKind === "unknown"
      ? null
      : (isSuccess ? 100 : finiteNonNegative(meter?.percent)),
    rate_per_sec: null,
    eta_seconds: null,
    eta_kind: isSuccess ? "done" : "unknown",
    waiting_reason: "none",
  });
}

function reconcileTargetToTerminal(target, terminalState = "succeeded") {
  const resolvedState = isTerminalState(terminalState) ? terminalState : "succeeded";
  const isSuccess = resolvedState === "succeeded";
  const total = finiteNonNegative(target?.total);
  const completed = isSuccess && total !== null
    ? Math.max(finiteNonNegative(target?.completed) ?? 0, total)
    : (finiteNonNegative(target?.completed) ?? 0);
  const totalKind = target?.total_kind ?? "unknown";
  const stageMeters = Array.isArray(target?.stage_meters)
    ? target.stage_meters.map((m) => reconcileStageMeterTerminal(m, resolvedState))
    : [];
  const nextTarget = Object.freeze({
    ...target,
    status: resolvedState,
    phase: isSuccess ? "done" : resolvedState,
    completed,
    percent: totalKind === "unknown"
      ? null
      : (isSuccess ? 100 : finiteNonNegative(target?.percent)),
    rate_per_sec: null,
    eta_seconds: null,
    eta_kind: isSuccess ? "done" : "unknown",
    waiting_reason: "none",
    sealed: Boolean(target?.sealed),
    observation_stale: false,
    stage_meters: Object.freeze(stageMeters),
  });
  return copyTargetObservationGuard(target, nextTarget);
}

function reconcileDepartedActiveTarget(target) {
  const stageMeters = Array.isArray(target?.stage_meters)
    ? target.stage_meters.map((m) => Object.freeze({
      ...m,
      rate_per_sec: null,
      eta_seconds: null,
      eta_kind: "unknown",
      waiting_reason: "none",
    }))
    : [];
  // Clear stale live rate/ETA and mark unconfirmed (`status: "unobserved"`),
  // NEVER fabricating permanent `succeeded` / 100%, so subsequent live or
  // authoritative terminal frames for this target are accepted cleanly.
  const nextTarget = Object.freeze({
    ...target,
    status: "unobserved",
    rate_per_sec: null,
    eta_seconds: null,
    eta_kind: "unknown",
    waiting_reason: "none",
    observation_stale: false,
    stage_meters: Object.freeze(stageMeters),
  });
  return copyTargetObservationGuard(target, nextTarget);
}

function reconcileTargetToPaused(target, stale) {
  const waitingReason = stale ? "disconnected" : "paused";
  const etaKind = stale ? "disconnected" : "paused";
  const stageMeters = Array.isArray(target?.stage_meters)
    ? target.stage_meters.map((m) => Object.freeze({
      ...m,
      rate_per_sec: null,
      eta_seconds: null,
      eta_kind: etaKind,
      waiting_reason: waitingReason,
    }))
    : [];
  const nextTarget = Object.freeze({
    ...target,
    status: "paused",
    phase: target?.phase === "queued" ? "queued" : "paused",
    rate_per_sec: null,
    eta_seconds: null,
    eta_kind: etaKind,
    waiting_reason: waitingReason,
    observation_stale: Boolean(stale),
    stage_meters: Object.freeze(stageMeters),
  });
  return copyTargetObservationGuard(target, nextTarget);
}

function reconcileTargetToStalled(target, zeroRate = null) {
  const stageMeters = Array.isArray(target?.stage_meters)
    ? target.stage_meters.map((m) => Object.freeze({
      ...m,
      rate_per_sec: zeroRate,
      eta_seconds: null,
      eta_kind: "stalled",
      waiting_reason: "stalled",
    }))
    : [];
  const nextTarget = Object.freeze({
    ...target,
    rate_per_sec: zeroRate,
    eta_seconds: null,
    eta_kind: "stalled",
    waiting_reason: "stalled",
    observation_stale: false,
    stage_meters: Object.freeze(stageMeters),
  });
  return copyTargetObservationGuard(target, nextTarget);
}

/**
 * Synchronously mark all non-terminal jobs (and their nested non-terminal targets/stage meters)
 * in a native bridge state snapshot as stale on disconnect — immediately stopping
 * ETA countdowns while keeping terminal job and target outcomes intact.
 */
export function markBridgeStateJobsStale(state, reason = "disconnected", atMs = Date.now()) {
  const base = state && typeof state === "object" ? state : {};
  const rawJobs = Array.isArray(base.jobs) ? base.jobs : [];
  const staleEtaKind = reason === "disconnected" ? "disconnected" : (normalizeRawEtaKind(reason) ?? "disconnected");
  const nextJobs = rawJobs.map((job) => {
    if (!job || typeof job !== "object") return job;
    const stateValue = normalizeJobState(job.state ?? job.progress?.state);
    if (isTerminalState(stateValue)) return job;

    const rawProgress = job.progress && typeof job.progress === "object" ? job.progress : {};
    const stageMeters = Array.isArray(rawProgress.stage_meters)
      ? rawProgress.stage_meters.map((m) => markStageMeterStale(m, reason))
      : undefined;

    let targets = job.targets;
    if (Array.isArray(job.targets)) {
      targets = job.targets.map((t) => (t && typeof t === "object" ? markTargetStale(t, reason) : t));
    } else if (job.targets && typeof job.targets === "object") {
      targets = Object.fromEntries(
        Object.entries(job.targets).map(([k, t]) => [
          k,
          t && typeof t === "object" ? markTargetStale(t, reason) : t,
        ]),
      );
    }

    return {
      ...job,
      observation_stale: true,
      waiting_reason: reason,
      speed_bps: null,
      rate_per_sec: null,
      eta_seconds: null,
      eta_kind: staleEtaKind,
      ...(targets !== undefined ? { targets } : {}),
      progress: {
        ...rawProgress,
        observation_stale: true,
        waiting_reason: reason,
        rate_per_sec: null,
        eta_seconds: null,
        eta_kind: staleEtaKind,
        ...(stageMeters !== undefined ? { stage_meters: stageMeters } : {}),
      },
    };
  });

  return {
    ...base,
    host_connected: false,
    observation_stale: true,
    disconnected_at_ms: atMs,
    ...(base.connection && typeof base.connection === "object"
      ? { connection: { ...base.connection, phase: "offline" } }
      : {}),
    jobs: nextJobs,
  };
}

function projectStageMeter(rawMeter, { stale, disconnected, terminal, parentState = "running" }) {
  const total = finiteNonNegative(rawMeter?.total);
  const totalKind = normalizeTotalKind(rawMeter?.total_kind, total, Boolean(rawMeter?.estimated));
  const rawEtaKind = normalizeRawEtaKind(rawMeter?.eta_kind);
  const effectiveState = terminal ? parentState : "running";
  const meterDisconnected = !terminal && (
    disconnected
    || rawEtaKind === "disconnected"
    || rawMeter?.waiting_reason === "disconnected"
  );
  const meterStale = !terminal && (stale || meterDisconnected);
  const waitingReason = normalizeWaitingReason(
    rawMeter?.waiting_reason,
    rawEtaKind,
    effectiveState,
    meterStale,
    meterDisconnected,
  );
  const stopRate = isRateStopped({
    stale: meterStale,
    disconnected: meterDisconnected,
    terminal,
    waitingReason,
    etaKind: rawEtaKind,
  });
  const stopEta = isEtaStopped({
    stopRate,
    waitingReason,
    etaKind: rawEtaKind,
  });
  const ratePerSec = stopRate ? null : finiteNonNegative(rawMeter?.rate_per_sec);
  const etaSeconds = stopEta ? null : finiteNonNegative(rawMeter?.eta_seconds);
  const etaKind = normalizeEtaKind(rawEtaKind, {
    state: effectiveState,
    waitingReason,
    stale: meterStale,
    disconnected: meterDisconnected,
    totalKind,
    etaSeconds,
  });

  return Object.freeze({
    phase: typeof rawMeter?.phase === "string" && rawMeter.phase ? rawMeter.phase : "transfer",
    unit: typeof rawMeter?.unit === "string" && rawMeter.unit ? rawMeter.unit : "bytes",
    stage_instance: Number.isSafeInteger(rawMeter?.stage_instance) ? rawMeter.stage_instance : 0,
    completed: finiteNonNegative(rawMeter?.completed) ?? 0,
    total,
    total_kind: totalKind,
    percent: totalKind === "unknown" ? null : finiteNonNegative(rawMeter?.percent),
    rate_per_sec: ratePerSec,
    eta_seconds: etaSeconds,
    eta_kind: etaKind,
    eta_basis: typeof rawMeter?.eta_basis === "string" && rawMeter.eta_basis ? rawMeter.eta_basis : "stage",
    waiting_reason: waitingReason,
    bytes_retried: finiteNonNegative(rawMeter?.bytes_retried) ?? 0,
  });
}

function projectTargetRow(
  rawTarget,
  fallbackKey,
  {
    parentStale,
    disconnected,
    parentTerminal,
    parentState = "running",
    fallbackAttempt = 1,
    fallbackGeneration = 1,
  },
) {
  const targetKey = typeof rawTarget?.target_key === "string" && rawTarget.target_key
    ? rawTarget.target_key
    : fallbackKey;
  const total = finiteNonNegative(rawTarget?.total ?? rawTarget?.bytes_total);
  const totalKind = normalizeTotalKind(
    rawTarget?.total_kind,
    total,
    Boolean(rawTarget?.estimated),
  );
  const rawEtaKind = normalizeRawEtaKind(rawTarget?.eta_kind);
  const rawStatus = normalizeJobState(rawTarget?.status);
  const explicitlyNonTerminal = isTargetExplicitlyNonTerminal(rawStatus);
  // NEVER treat `sealed: true` alone as terminal `succeeded` — sealed blobs may still be publishing!
  const targetTerminal = parentTerminal
    || isTerminalState(rawStatus)
    || (!explicitlyNonTerminal && (
      rawEtaKind === "done"
      || rawTarget?.phase === "done"
      || rawTarget?.phase === "failed"
      || rawTarget?.phase === "cancelled"
    ));

  let targetStatus;
  if (targetTerminal) {
    if (isTerminalState(rawStatus)) {
      targetStatus = rawStatus;
    } else if (rawTarget?.phase === "failed" || rawTarget?.failure_label) {
      targetStatus = "failed";
    } else if (rawTarget?.phase === "cancelled") {
      targetStatus = "cancelled";
    } else if (parentTerminal && isTerminalState(parentState)) {
      targetStatus = parentState;
    } else {
      targetStatus = "succeeded";
    }
  } else if (rawStatus !== "unobserved") {
    targetStatus = rawStatus;
  } else if (rawTarget?.phase === "queued" || rawTarget?.waiting_reason === "queued" || rawEtaKind === "queued") {
    targetStatus = "pending";
  } else if (rawTarget?.phase === "paused" || rawTarget?.waiting_reason === "paused" || rawEtaKind === "paused") {
    targetStatus = "paused";
  } else {
    targetStatus = parentState === "paused" ? "paused" : "running";
  }

  const targetDisconnected = !targetTerminal && (
    disconnected
    || rawEtaKind === "disconnected"
    || rawTarget?.waiting_reason === "disconnected"
  );
  const effectiveStale = !targetTerminal && (
    parentStale
    || targetDisconnected
    || Boolean(rawTarget?.observation_stale)
  );
  const waitingReason = normalizeWaitingReason(
    rawTarget?.waiting_reason,
    rawEtaKind,
    targetStatus,
    effectiveStale,
    targetDisconnected,
  );
  const stopRate = isRateStopped({
    stale: effectiveStale,
    disconnected: targetDisconnected,
    terminal: targetTerminal,
    waitingReason,
    etaKind: rawEtaKind,
  });
  const stopEta = isEtaStopped({
    stopRate,
    waitingReason,
    etaKind: rawEtaKind,
  });
  const ratePerSec = stopRate ? null : finiteNonNegative(rawTarget?.rate_per_sec ?? rawTarget?.speed_bps);
  const etaSeconds = stopEta ? null : finiteNonNegative(rawTarget?.eta_seconds);
  const etaKind = normalizeEtaKind(rawEtaKind, {
    state: targetStatus,
    waitingReason,
    stale: effectiveStale,
    disconnected: targetDisconnected,
    totalKind,
    etaSeconds,
  });
  const rawMeters = Array.isArray(rawTarget?.stage_meters) ? rawTarget.stage_meters : [];
  const rawWatermark = rawTarget?.watermark && typeof rawTarget.watermark === "object"
    ? rawTarget.watermark
    : {};
  const targetStageInstance = Number.isSafeInteger(rawTarget?.stage_instance)
    ? rawTarget.stage_instance
    : (Number.isSafeInteger(rawWatermark.stage_instance) ? rawWatermark.stage_instance : 0);
  const watermarkStageInstance = Number.isSafeInteger(rawWatermark.stage_instance) && rawWatermark.stage_instance > 0
    ? rawWatermark.stage_instance
    : targetStageInstance;
  const rawPhase = typeof rawTarget?.phase === "string" && rawTarget.phase ? rawTarget.phase : "";
  let phase;
  if (targetTerminal) {
    if (rawPhase === "done" || rawPhase === "failed" || rawPhase === "cancelled") {
      phase = rawPhase;
    } else {
      phase = targetStatus === "succeeded" ? "done" : targetStatus;
    }
  } else {
    phase = rawPhase || (targetStatus === "pending" ? "queued" : targetStatus === "paused" ? "paused" : "transfer");
  }
  const rawPercent = totalKind === "unknown"
    ? null
    : finiteNonNegative(rawTarget?.percent);
  const percent = totalKind === "unknown"
    ? null
    : (rawPercent !== null ? rawPercent : (targetStatus === "succeeded" ? 100 : null));

  return Object.freeze({
    target_key: targetKey,
    name: typeof rawTarget?.name === "string" && rawTarget.name ? rawTarget.name : targetKey,
    media_kind: typeof rawTarget?.media_kind === "string" && rawTarget.media_kind ? rawTarget.media_kind : "other",
    directory: Boolean(rawTarget?.directory),
    stage_instance: targetStageInstance,
    status: targetStatus,
    watermark: Object.freeze({
      attempt: Number.isSafeInteger(rawWatermark.attempt) && rawWatermark.attempt > 0
        ? rawWatermark.attempt
        : fallbackAttempt,
      generation: Number.isSafeInteger(rawWatermark.generation) && rawWatermark.generation > 0
        ? rawWatermark.generation
        : fallbackGeneration,
      sequence: Number.isSafeInteger(rawWatermark.sequence) ? rawWatermark.sequence : 0,
      stage_instance: watermarkStageInstance,
      observation_id: typeof rawWatermark.observation_id === "string" ? rawWatermark.observation_id : "",
    }),
    phase,
    unit: typeof rawTarget?.unit === "string" && rawTarget.unit ? rawTarget.unit : "bytes",
    completed: finiteNonNegative(rawTarget?.completed ?? rawTarget?.bytes_done) ?? 0,
    total,
    total_kind: totalKind,
    // Strictly Rust-supplied percent; NEVER compute percent/rate/ETA in JS.
    percent,
    rate_per_sec: ratePerSec,
    eta_seconds: etaSeconds,
    eta_kind: etaKind,
    eta_basis: typeof rawTarget?.eta_basis === "string" && rawTarget.eta_basis ? rawTarget.eta_basis : "target",
    waiting_reason: waitingReason,
    bytes_retried: finiteNonNegative(rawTarget?.bytes_retried) ?? 0,
    sealed: Boolean(rawTarget?.sealed),
    projected: Boolean(rawTarget?.projected),
    excluded: Boolean(rawTarget?.excluded),
    observation_stale: effectiveStale,
    failure_label: typeof rawTarget?.failure_label === "string" ? rawTarget.failure_label : null,
    stage_meters: Object.freeze(
      rawMeters.map((m) =>
        projectStageMeter(m, {
          stale: effectiveStale,
          disconnected: targetDisconnected,
          terminal: targetTerminal,
          parentState: targetStatus,
        }),
      ),
    ),
  });
}

/**
 * Pure projection from a native bridge job (`BridgeJobStatus` or extended `JobRowState`)
 * into `@trove/panels` `JobRowState`. Performs ZERO JS rate or ETA calculation.
 */
export function projectBridgeJobToJobRowState(
  rawJob,
  {
    disconnected = false,
    workspaceId = "default",
    previousRow = null,
    authoritativeReset = false,
    resetTargetPagination = false,
  } = {},
) {
  const runCommandId = String(rawJob.run_command_id ?? rawJob.command_id ?? "");
  const nodeId = String(rawJob.node_id ?? "local");
  const rawProgress = rawJob.progress && typeof rawJob.progress === "object" ? rawJob.progress : {};
  const state = normalizeJobState(rawJob.state ?? rawProgress.state);
  const terminal = isTerminalState(state);

  const prevWm = !authoritativeReset ? (previousRow?.progress?.watermark ?? null) : null;
  const prevJobGuard = !authoritativeReset && previousRow
    ? getJobObservationGuard(previousRow)
    : emptyObservationGuard();

  const rawWm = rawProgress.watermark && typeof rawProgress.watermark === "object"
    ? rawProgress.watermark
    : {};
  const rawAttempt = firstSafeInteger(rawWm.attempt, rawProgress.attempt, rawJob.attempt);
  const hasExplicitAttempt = rawAttempt !== null && rawAttempt > 0;
  const rawGeneration = firstSafeInteger(
    rawWm.generation,
    rawProgress.generation,
    rawProgress.observation_generation,
    rawJob.generation,
    rawJob.observation_generation,
  );
  const hasLiveGeneration = rawGeneration !== null && rawGeneration > 0;
  const rawSequence = firstSafeInteger(rawWm.sequence, rawProgress.sequence, rawJob.sequence);
  const hasLiveSequence = rawSequence !== null;
  const stageInstance = firstSafeInteger(
    rawWm.stage_instance,
    rawProgress.stage_instance,
    rawJob.stage_instance,
  ) ?? 0;
  const observationId = typeof rawWm.observation_id === "string" && rawWm.observation_id
    ? rawWm.observation_id
    : (typeof rawProgress.observation_id === "string" ? rawProgress.observation_id : "");
  const hasLiveObservationId = observationId.length > 0;

  const effectiveAttempt = hasExplicitAttempt ? rawAttempt : (prevWm?.attempt ?? 1);

  // Never regress an already-observed terminal job back to a non-terminal state
  // on the same attempt.
  if (
    !authoritativeReset &&
    !disconnected &&
    previousRow &&
    prevWm &&
    isTerminalState(previousRow.progress.state) &&
    !terminal &&
    effectiveAttempt <= prevWm.attempt
  ) {
    return previousRow;
  }

  // Unconditionally reject any frame carrying a retired observation identity.
  if (
    !authoritativeReset &&
    !disconnected &&
    previousRow &&
    hasLiveObservationId &&
    prevJobGuard.retiredIds.has(observationId)
  ) {
    return previousRow;
  }

  // Authoritative durable lifecycle transitions (`paused`, `completed`, `cancelled`,
  // `failed`, or `paused -> running/pending/draining`) emitted by `BridgeJobStatus`
  // omit live `generation` and `sequence`. Do NOT default absent `generation` to `1`
  // or apply live-observation generation monotonicity to durable transitions that
  // omit live `generation`!
  const prevState = previousRow?.progress?.state ?? null;
  const isDurableStateTransition = Boolean(
    previousRow
    && (
      (!isTerminalState(prevState) && terminal)
      || (!isTerminalState(prevState) && state === "paused")
      || (prevState === "paused" && (state === "running" || state === "pending" || state === "draining"))
    ),
  );
  const isDurableNewerAttempt = Boolean(
    previousRow
    && prevWm
    && hasExplicitAttempt
    && rawAttempt > prevWm.attempt
    && !hasLiveSequence
    && !hasLiveGeneration,
  );
  const durableLifecycleTransition = Boolean(
    previousRow
    && prevWm
    && (isDurableStateTransition || isDurableNewerAttempt)
    && effectiveAttempt >= prevWm.attempt
    && (!hasLiveGeneration || rawGeneration >= prevWm.generation)
    && (
      (!hasLiveGeneration && !hasLiveSequence)
      || (!hasLiveSequence && hasLiveGeneration && rawGeneration >= prevWm.generation)
      || (!hasLiveGeneration && !hasLiveObservationId && (terminal || state === "paused"))
    ),
  );

  const boundForObs = hasLiveObservationId ? (prevJobGuard.idBindings.get(observationId) ?? null) : null;
  const effectiveGeneration = hasLiveGeneration
    ? rawGeneration
    : ((durableLifecycleTransition || disconnected) && prevWm
      ? prevWm.generation
      : (boundForObs ? boundForObs.generation : 1));
  const effectiveSequence = hasLiveSequence
    ? rawSequence
    : ((durableLifecycleTransition || disconnected) && prevWm ? prevWm.sequence : 0);

  const incomingWatermark = {
    attempt: effectiveAttempt,
    generation: effectiveGeneration,
    sequence: effectiveSequence,
    stage_instance: stageInstance || ((durableLifecycleTransition || disconnected) && prevWm ? prevWm.stage_instance : 0),
    observation_id: observationId || ((durableLifecycleTransition || disconnected) && prevWm ? prevWm.observation_id : ""),
  };

  let nextJobGuard = prevJobGuard;
  let watermark;

  if (authoritativeReset || !previousRow) {
    const hasAnyLive = hasLiveSequence || hasLiveGeneration || hasLiveObservationId;
    if (hasAnyLive) {
      const evaluated = evaluateObservationWatermark(emptyObservationGuard(), incomingWatermark);
      nextJobGuard = evaluated.guard;
    } else {
      nextJobGuard = emptyObservationGuard();
    }
    watermark = Object.freeze(incomingWatermark);
  } else if (disconnected) {
    // Preserve observation guard (including retired IDs and monotonic watermark) across
    // disconnects so delayed pre-disconnect frames remain rejected on reconnect.
    const mergedWm = {
      attempt: prevWm ? Math.max(incomingWatermark.attempt, prevWm.attempt) : incomingWatermark.attempt,
      generation: prevWm ? Math.max(incomingWatermark.generation, prevWm.generation) : incomingWatermark.generation,
      sequence: prevWm && incomingWatermark.generation <= prevWm.generation
        ? Math.max(incomingWatermark.sequence, prevWm.sequence)
        : incomingWatermark.sequence,
      stage_instance: incomingWatermark.stage_instance || (prevWm?.stage_instance ?? 0),
      observation_id: incomingWatermark.observation_id || (prevWm?.observation_id ?? ""),
    };
    nextJobGuard = cloneObservationGuard(prevJobGuard);
    watermark = Object.freeze(mergedWm);
  } else if (durableLifecycleTransition) {
    nextJobGuard = cloneObservationGuard(prevJobGuard);
    if (prevWm && effectiveAttempt > prevWm.attempt) {
      if (nextJobGuard.active?.observation_id) {
        retireObservationId(nextJobGuard, nextJobGuard.active.observation_id);
      }
      nextJobGuard.active = null;
      watermark = Object.freeze({
        attempt: effectiveAttempt,
        generation: effectiveGeneration,
        sequence: hasLiveSequence ? rawSequence : 0,
        stage_instance: stageInstance,
        observation_id: observationId,
      });
      if (hasLiveObservationId) {
        bindObservationId(nextJobGuard, observationId, watermark.generation, watermark.attempt);
        nextJobGuard.active = { ...watermark };
      }
    } else {
      watermark = Object.freeze({
        attempt: effectiveAttempt,
        generation: effectiveGeneration,
        sequence: prevWm ? Math.max(rawSequence ?? 0, prevWm.sequence) : (rawSequence ?? 0),
        stage_instance: stageInstance || (prevWm?.stage_instance ?? 0),
        observation_id: observationId || (prevWm?.observation_id ?? ""),
      });
      if (nextJobGuard.active || watermark.sequence > 0 || watermark.observation_id || watermark.generation > 1) {
        nextJobGuard.active = { ...watermark };
      }
    }
  } else {
    // D05 anti-regression guard with bounded retired observation identity tracking.
    const evaluated = evaluateObservationWatermark(prevJobGuard, incomingWatermark);
    if (!evaluated.accepted) {
      return previousRow;
    }
    nextJobGuard = evaluated.guard;
    watermark = Object.freeze(incomingWatermark);
  }

  const rawEtaKind = normalizeRawEtaKind(rawProgress.eta_kind ?? rawJob.eta_kind);
  const rawWaitingReason = rawProgress.waiting_reason ?? rawJob.waiting_reason;
  const wireDisconnected = !terminal && (
    disconnected
    || rawEtaKind === "disconnected"
    || rawWaitingReason === "disconnected"
  );
  // Distinguish live zero-speed heartbeat (`observation_stale: false`, `eta_kind: "stalled"`)
  // from genuine disconnect (`observation_stale: true`, `eta_kind: "disconnected"`).
  const observationStale = !terminal && (
    wireDisconnected
    || Boolean(rawJob.observation_stale)
    || Boolean(rawProgress.observation_stale)
  );
  const waitingReason = normalizeWaitingReason(
    rawWaitingReason,
    rawEtaKind,
    state,
    observationStale,
    wireDisconnected,
  );
  const stopRate = isRateStopped({
    stale: observationStale,
    disconnected: wireDisconnected,
    terminal,
    waitingReason,
    etaKind: rawEtaKind,
  });
  const stopEta = isEtaStopped({
    stopRate,
    waitingReason,
    etaKind: rawEtaKind,
  });

  const completed = finiteNonNegative(rawProgress.completed ?? rawJob.bytes_done) ?? 0;
  const total = finiteNonNegative(rawProgress.total ?? rawJob.bytes_total);
  const totalKind = normalizeTotalKind(
    rawProgress.total_kind ?? rawJob.total_kind,
    total,
    Boolean(rawProgress.estimated),
  );

  // Strictly relay Rust-supplied percent; enforce §09 invariants (unknown -> null,
  // non-terminal -> max 99%).
  const rawDisplayPercent = totalKind === "unknown" && state !== "succeeded"
    ? null
    : finiteNonNegative(
      rawProgress.display_percent
        ?? rawJob.display_percent
        ?? rawJob.percent
        ?? rawProgress.exact_percent
        ?? rawJob.exact_percent,
    );
  const rawExactPercent = totalKind === "unknown" && state !== "succeeded"
    ? null
    : finiteNonNegative(rawProgress.exact_percent ?? rawJob.exact_percent ?? rawJob.percent);
  const clampedDisplayPercent = rawDisplayPercent === null
    ? null
    : (state === "succeeded" ? Math.min(100, Math.floor(rawDisplayPercent)) : Math.min(99, Math.floor(rawDisplayPercent)));

  // Strictly relay Rust-supplied rate, ETA, and eta_kind; ZERO JS derivation!
  const ratePerSec = stopRate
    ? null
    : finiteNonNegative(rawProgress.rate_per_sec ?? rawJob.rate_per_sec ?? rawJob.speed_bps);
  const etaSeconds = stopEta
    ? null
    : finiteNonNegative(rawProgress.eta_seconds ?? rawJob.eta_seconds);
  const etaKind = normalizeEtaKind(rawEtaKind, {
    state,
    waitingReason,
    stale: observationStale,
    disconnected: wireDisconnected,
    totalKind,
    etaSeconds,
  });

  // Build stage meters cleanly; keep source_download and transfer strictly separate (D03).
  let stageMeters;
  if (Array.isArray(rawProgress.stage_meters) && rawProgress.stage_meters.length > 0) {
    stageMeters = rawProgress.stage_meters.map((m) =>
      projectStageMeter(m, {
        stale: observationStale,
        disconnected: wireDisconnected,
        terminal,
        parentState: state,
      }),
    );
  } else {
    stageMeters = [];
    if (finiteNonNegative(rawProgress.source_bytes) !== null) {
      const sourceTotal = finiteNonNegative(rawProgress.source_total);
      stageMeters.push(
        projectStageMeter(
          {
            phase: "source_download",
            unit: "bytes",
            stage_instance: stageInstance,
            completed: rawProgress.source_bytes,
            total: sourceTotal,
            total_kind: normalizeTotalKind(null, sourceTotal, Boolean(rawProgress.source_estimated)),
            rate_per_sec: ratePerSec,
            eta_seconds: null,
            eta_kind: etaKind,
            eta_basis: "source_download",
            waiting_reason: waitingReason,
            bytes_retried: finiteNonNegative(rawProgress.source_bytes_retried) ?? 0,
          },
          { stale: observationStale, disconnected: wireDisconnected, terminal, parentState: state },
        ),
      );
    }
    if (rawJob.phase && rawJob.phase !== "source_download") {
      stageMeters.push(
        projectStageMeter(
          {
            phase: rawJob.phase,
            unit: typeof rawJob.unit === "string" ? rawJob.unit : "bytes",
            stage_instance: stageInstance,
            completed,
            total,
            total_kind: totalKind,
            percent: rawExactPercent,
            rate_per_sec: finiteNonNegative(rawProgress.source_bytes) !== null ? null : ratePerSec,
            eta_seconds: etaSeconds,
            eta_kind: etaKind,
            eta_basis: typeof rawProgress.eta_basis === "string" && rawProgress.eta_basis ? rawProgress.eta_basis : "overall",
            waiting_reason: waitingReason,
            bytes_retried: finiteNonNegative(rawProgress.bytes_retried ?? rawJob.bytes_retried) ?? 0,
          },
          { stale: observationStale, disconnected: wireDisconnected, terminal, parentState: state },
        ),
      );
    }
  }

  // Project two-level JobTarget rows without flattening or losing per-target state.
  // Clear stale live speed/ETA when active targets leave the current target slice
  // WITHOUT fabricating permanent `succeeded` / 100%, so subsequent live or
  // authoritative terminal updates for those targets continue to apply cleanly.
  const incomingTargets = new Map();
  const rawTargets = rawJob.targets;
  const prevTargets = previousRow?.targets && typeof previousRow.targets === "object"
    ? previousRow.targets
    : null;
  const sameAttemptAsPrevious = Boolean(
    previousRow && !authoritativeReset && watermark.attempt === previousRow.progress.watermark.attempt,
  );

  const registerIncomingTarget = (rawTarget, fallbackKey) => {
    if (!rawTarget || typeof rawTarget !== "object") return;
    const targetKey = typeof rawTarget.target_key === "string" && rawTarget.target_key
      ? rawTarget.target_key
      : fallbackKey;
    const prevTarget = sameAttemptAsPrevious ? (prevTargets?.[targetKey] ?? null) : null;
    const prevTargetGuard = prevTarget
      ? getTargetObservationGuard(prevTarget)
      : emptyObservationGuard();

    const rawTargetWm = rawTarget.watermark && typeof rawTarget.watermark === "object"
      ? rawTarget.watermark
      : null;
    const rawTargetAttempt = firstSafeInteger(rawTargetWm?.attempt);
    const hasTargetAttempt = rawTargetAttempt !== null && rawTargetAttempt > 0;
    const rawTargetGeneration = firstSafeInteger(rawTargetWm?.generation);
    const hasTargetGeneration = rawTargetGeneration !== null && rawTargetGeneration > 0;
    const rawTargetSequence = firstSafeInteger(rawTargetWm?.sequence);
    const hasTargetSequence = rawTargetSequence !== null;
    const targetObsId = typeof rawTargetWm?.observation_id === "string" ? rawTargetWm.observation_id : "";
    const hasTargetObsId = targetObsId.length > 0;
    const hasTargetLiveWatermark = Boolean(hasTargetGeneration || hasTargetSequence || hasTargetObsId);

    const boundTargetObs = hasTargetObsId ? (prevTargetGuard.idBindings.get(targetObsId) ?? null) : null;
    let projected = projectTargetRow(rawTarget, fallbackKey, {
      parentStale: observationStale,
      disconnected: wireDisconnected,
      parentTerminal: terminal,
      parentState: state,
      fallbackAttempt: prevTarget?.watermark?.attempt ?? watermark.attempt,
      fallbackGeneration: boundTargetObs ? boundTargetObs.generation : 1,
    });
    if (prevTarget) {
      const nextName = projected.name === projected.target_key && prevTarget.name !== prevTarget.target_key
        ? prevTarget.name
        : projected.name;
      const nextMediaKind = projected.media_kind === "other" && prevTarget.media_kind !== "other"
        ? prevTarget.media_kind
        : projected.media_kind;
      if (nextName !== projected.name || nextMediaKind !== projected.media_kind) {
        projected = Object.freeze({
          ...projected,
          name: nextName,
          media_kind: nextMediaKind,
        });
      }
    }

    if (prevTarget && !disconnected) {
      // Never regress an already-terminal target back to non-terminal on the same attempt.
      if (isTargetTerminal(prevTarget) && !isTargetTerminal(projected)) {
        incomingTargets.set(projected.target_key, prevTarget);
        return;
      }
      // Unconditionally reject any frame carrying a retired target observation_id.
      if (hasTargetObsId && prevTargetGuard.retiredIds.has(targetObsId)) {
        incomingTargets.set(projected.target_key, prevTarget);
        return;
      }

      const targetDurableTransition = Boolean(
        (!isTargetTerminal(prevTarget) && isTargetTerminal(projected))
        || (prevTarget.status !== "paused" && projected.status === "paused")
        || (prevTarget.status === "paused" && isTargetExplicitlyNonTerminal(projected.status) && projected.status !== "paused"),
      );
      const allowTargetDurableWithoutLiveGen = Boolean(
        targetDurableTransition
        && (!hasTargetGeneration || rawTargetGeneration >= prevTarget.watermark.generation)
        && (!hasTargetLiveWatermark || (!hasTargetGeneration && !hasTargetObsId)),
      );

      if (allowTargetDurableWithoutLiveGen) {
        const preservedWm = Object.freeze({
          attempt: hasTargetAttempt ? rawTargetAttempt : prevTarget.watermark.attempt,
          generation: hasTargetGeneration ? rawTargetGeneration : prevTarget.watermark.generation,
          sequence: Math.max(rawTargetSequence ?? 0, prevTarget.watermark.sequence),
          stage_instance: projected.watermark.stage_instance || prevTarget.watermark.stage_instance,
          observation_id: targetObsId || prevTarget.watermark.observation_id,
        });
        projected = Object.freeze({ ...projected, watermark: preservedWm });
        const nextTargetGuard = cloneObservationGuard(prevTargetGuard);
        if (nextTargetGuard.active || preservedWm.sequence > 0 || preservedWm.observation_id || preservedWm.generation > 1) {
          nextTargetGuard.active = { ...preservedWm };
        }
        TARGET_OBSERVATION_GUARDS.set(projected, nextTargetGuard);
        incomingTargets.set(projected.target_key, projected);
        return;
      }

      if (hasTargetLiveWatermark) {
        const evaluated = evaluateObservationWatermark(prevTargetGuard, projected.watermark);
        if (!evaluated.accepted) {
          incomingTargets.set(projected.target_key, prevTarget);
          return;
        }
        TARGET_OBSERVATION_GUARDS.set(projected, evaluated.guard);
        incomingTargets.set(projected.target_key, projected);
        return;
      }

      // Target omitted optional `watermark` completely while the parent job already passed
      // job-level watermark validation: preserve the target's prior watermark & retired guard.
      if (prevTargetGuard.active) {
        projected = Object.freeze({ ...projected, watermark: prevTarget.watermark });
        TARGET_OBSERVATION_GUARDS.set(projected, cloneObservationGuard(prevTargetGuard));
      } else {
        copyTargetObservationGuard(prevTarget, projected);
      }
      incomingTargets.set(projected.target_key, projected);
      return;
    }

    if (disconnected && prevTarget) {
      if (!hasTargetLiveWatermark && prevTarget.watermark) {
        projected = Object.freeze({ ...projected, watermark: prevTarget.watermark });
      }
      TARGET_OBSERVATION_GUARDS.set(projected, cloneObservationGuard(prevTargetGuard));
    } else if (hasTargetLiveWatermark) {
      const evaluated = evaluateObservationWatermark(emptyObservationGuard(), projected.watermark);
      TARGET_OBSERVATION_GUARDS.set(projected, evaluated.guard);
    }
    incomingTargets.set(projected.target_key, projected);
  };

  if (Array.isArray(rawTargets)) {
    for (let i = 0; i < rawTargets.length; i += 1) {
      registerIncomingTarget(rawTargets[i], `target-${i}`);
    }
  } else if (rawTargets && typeof rawTargets === "object") {
    for (const [key, target] of Object.entries(rawTargets)) {
      registerIncomingTarget(target, key);
    }
  }

  const hasIncomingTargets = incomingTargets.size > 0;
  const targetsDone = Number.isSafeInteger(rawProgress.targets_done)
    ? rawProgress.targets_done
    : (Number.isSafeInteger(rawJob.items_done) ? rawJob.items_done : 0);
  const targetsFinal = Boolean(
    rawProgress.targets_final !== undefined ? rawProgress.targets_final : terminal,
  );
  const prevTargetsDone = previousRow?.progress?.targets_done ?? 0;

  const shouldResetPagination = Boolean(authoritativeReset || resetTargetPagination);
  const targetsMap = {};
  if (
    !shouldResetPagination
    && sameAttemptAsPrevious
    && prevTargets
    && Object.keys(prevTargets).length > 0
  ) {
    for (const [key, prevTarget] of Object.entries(prevTargets)) {
      if (incomingTargets.has(key)) {
        targetsMap[key] = incomingTargets.get(key);
        continue;
      }
      if (isTargetTerminal(prevTarget)) {
        targetsMap[key] = prevTarget;
      } else if (terminal) {
        targetsMap[key] = reconcileTargetToTerminal(prevTarget, state);
      } else if (state === "paused") {
        targetsMap[key] = reconcileTargetToPaused(prevTarget, observationStale);
      } else if (observationStale) {
        targetsMap[key] = markTargetStale(prevTarget, waitingReason);
      } else if (hasIncomingTargets) {
        if (isTargetQueued(prevTarget)) {
          targetsMap[key] = prevTarget.status === "paused"
            ? copyTargetObservationGuard(
              prevTarget,
              Object.freeze({
                ...prevTarget,
                status: "pending",
                phase: "queued",
                rate_per_sec: null,
                eta_seconds: null,
                eta_kind: "queued",
                waiting_reason: "queued",
                observation_stale: false,
              }),
            )
            : prevTarget;
        } else {
          // Previously active target absent from partial/paginated update or before
          // authoritative terminal target status arrives: clear stale live rate/ETA
          // and mark unconfirmed (NOT permanent `succeeded` / 100%).
          targetsMap[key] = reconcileDepartedActiveTarget(prevTarget);
        }
      } else if (targetsDone > prevTargetsDone && isTargetActive(prevTarget)) {
        // Aggregate targets_done increased without per-target terminal confirmation:
        // clear stale live rate/ETA without fabricating permanent `succeeded` / 100%.
        targetsMap[key] = reconcileDepartedActiveTarget(prevTarget);
      } else if (waitingReason === "stalled" && isTargetActive(prevTarget)) {
        targetsMap[key] = reconcileTargetToStalled(prevTarget, ratePerSec === 0 ? 0 : null);
      } else {
        targetsMap[key] = prevTarget;
      }
    }
    for (const [key, target] of incomingTargets.entries()) {
      if (!Object.hasOwn(targetsMap, key)) {
        targetsMap[key] = target;
      }
    }
  } else {
    for (const [key, target] of incomingTargets.entries()) {
      targetsMap[key] = target;
    }
  }

  const loadedTargetCount = Object.keys(targetsMap).length;
  const effectiveTargetsKnown = Number.isSafeInteger(rawProgress.targets_known)
    ? rawProgress.targets_known
    : (Number.isSafeInteger(rawJob.targets_total)
      ? rawJob.targets_total
      : (Number.isSafeInteger(rawJob.items_total) ? rawJob.items_total : loadedTargetCount));

  const prevPagination = (!shouldResetPagination && sameAttemptAsPrevious && previousRow)
    ? (JOB_PAGINATION_STATES.get(previousRow) ?? null)
    : null;
  const rawNextCursor = typeof rawJob.next_target_cursor === "string" && rawJob.next_target_cursor
    ? rawJob.next_target_cursor
    : null;
  const rawHasMore = Boolean(rawJob.has_more_targets);

  let nextTargetCursor = rawNextCursor;
  let hasMoreTargets = rawHasMore;
  let nextPagination = null;

  if (prevPagination && prevPagination.paginated) {
    // Target keys are BLAKE3 hashes (not discovery-time ordered). Whenever the
    // job's known target count grows (mid-pagination OR after exhaustion), or an
    // exhausted snapshot reports more durable targets than currently merged,
    // reset the durable continuation cursor to `null` (full durable rescan from
    // page 1 while keeping all already-loaded targets merged by `target_key`) so
    // newly added targets sorting before `cursor` / `lastTargetKey` are NEVER skipped.
    const targetsGrew =
      prevPagination.targetsKnown !== null
      && effectiveTargetsKnown > prevPagination.targetsKnown;
    const moreExistThanLoaded =
      prevPagination.exhausted && effectiveTargetsKnown > loadedTargetCount;

    if (targetsGrew || moreExistThanLoaded) {
      hasMoreTargets = true;
      nextTargetCursor = null;
      nextPagination = Object.freeze({
        paginated: true,
        exhausted: false,
        cursor: null,
        targetsKnown: effectiveTargetsKnown,
        attempt: watermark.attempt,
      });
    } else if (prevPagination.exhausted) {
      hasMoreTargets = false;
      nextTargetCursor = null;
      nextPagination = prevPagination;
    } else {
      hasMoreTargets = true;
      nextTargetCursor = prevPagination.cursor;
      nextPagination = prevPagination;
    }
  }

  const resolveCapability = (canFlag, supportsFlag) => {
    const hasCan = typeof canFlag === "boolean";
    const hasSupports = typeof supportsFlag === "boolean";
    if (hasCan && hasSupports) return canFlag && supportsFlag;
    if (hasCan) return canFlag;
    if (hasSupports) return supportsFlag;
    return false;
  };
  const replacedByCommandId = typeof rawJob.replaced_by_command_id === "string" && rawJob.replaced_by_command_id
    ? rawJob.replaced_by_command_id
    : null;
  const replacesCommandId = typeof rawJob.replaces_command_id === "string" && rawJob.replaces_command_id
    ? rawJob.replaces_command_id
    : null;
  const supportsPause = !terminal
    && (state === "pending" || state === "running" || state === "draining")
    && resolveCapability(rawJob.can_pause, rawJob.supports_pause);
  const supportsResume = !terminal
    && state === "paused"
    && resolveCapability(rawJob.can_resume, rawJob.supports_resume);
  const supportsCancel = !terminal
    && resolveCapability(rawJob.can_cancel, rawJob.supports_cancel);
  const supportsRetry = !replacedByCommandId
    && resolveCapability(rawJob.can_retry, rawJob.supports_retry);

  const phase = typeof rawProgress.phase === "string" && rawProgress.phase
    ? rawProgress.phase
    : (typeof rawJob.phase === "string" && rawJob.phase ? rawJob.phase : state);

  const rawOrigin = typeof rawJob.origin === "string" ? rawJob.origin : null;
  const origin = (rawOrigin === "capture" || rawOrigin === "subscription" || rawOrigin === "source")
    ? rawOrigin
    : (previousRow && typeof previousRow.origin === "string" ? previousRow.origin : null);

  const resultRow = Object.freeze({
    run_command_id: runCommandId,
    namespace: typeof rawJob.namespace === "string" && rawJob.namespace ? rawJob.namespace : "import",
    workspace_id: typeof rawJob.workspace_id === "string" && rawJob.workspace_id ? rawJob.workspace_id : workspaceId,
    node_id: nodeId,
    name: typeof rawJob.name === "string" && rawJob.name
      ? rawJob.name
      : (typeof rawJob.title === "string" && rawJob.title ? rawJob.title : runCommandId),
    provider_id: typeof rawJob.provider_id === "string" && rawJob.provider_id
      ? rawJob.provider_id
      : (typeof rawJob.provider === "string" && rawJob.provider ? rawJob.provider : "trove.browser"),
    ...(origin ? { origin } : {}),
    durable_revision: Number.isSafeInteger(rawJob.durable_revision) ? rawJob.durable_revision : null,
    progress: Object.freeze({
      watermark,
      stage_instance: stageInstance,
      observation_status: terminal ? "completed" : (observationStale ? "inactive_unobserved" : "live"),
      state,
      phase,
      completed,
      total,
      total_kind: totalKind,
      exact_percent: rawExactPercent,
      display_percent: clampedDisplayPercent,
      bytes_retried: finiteNonNegative(rawProgress.bytes_retried ?? rawJob.bytes_retried) ?? 0,
      rate_per_sec: ratePerSec,
      eta_seconds: etaSeconds,
      eta_kind: etaKind,
      eta_basis: typeof rawProgress.eta_basis === "string" && rawProgress.eta_basis ? rawProgress.eta_basis : "overall",
      waiting_reason: waitingReason,
      observation_stale: observationStale,
      targets_known: effectiveTargetsKnown,
      targets_done: targetsDone,
      targets_final: targetsFinal,
      last_sample_at_ms: finiteNonNegative(rawProgress.last_sample_at_ms ?? rawJob.updated_at_ms) ?? 0,
      stage_meters: Object.freeze(stageMeters),
    }),
    expanded: previousRow ? Boolean(previousRow.expanded) : Boolean(rawJob.expanded),
    targets: freezeSortedTargetsMap(targetsMap),
    next_target_cursor: nextTargetCursor,
    has_more_targets: hasMoreTargets,
    supports_pause: supportsPause,
    supports_resume: supportsResume,
    supports_cancel: supportsCancel,
    supports_retry: supportsRetry,
    can_pause: supportsPause,
    can_resume: supportsResume,
    can_cancel: supportsCancel,
    can_retry: supportsRetry,
    replaced_by_command_id: replacedByCommandId,
    replaces_command_id: replacesCommandId,
    local_date_type_path: typeof rawJob.local_date_type_path === "string" ? rawJob.local_date_type_path : null,
    error_code: typeof rawJob.error_code === "string" ? rawJob.error_code : null,
    error_id: typeof rawProgress.error_id === "string"
      ? rawProgress.error_id
      : (typeof rawJob.error_id === "string" ? rawJob.error_id : null),
  });
  JOB_OBSERVATION_GUARDS.set(resultRow, nextJobGuard);
  if (nextPagination) {
    JOB_PAGINATION_STATES.set(resultRow, nextPagination);
  }
  return resultRow;
}

/**
 * Deterministically merge a validated `BridgeResult::JobTargetsPage` page into an
 * existing `JobRowState`, preserving live active rates/stages when an active sample
 * updated a target while updating durable metadata and advancing pagination cleanly.
 */
export function mergeJobTargetsPage(
  currentJob,
  pageTargets,
  { hasMoreTargets = false, nextTargetCursor = null } = {},
) {
  const parentTerminal = isTerminalState(currentJob.progress.state);
  const parentStale = Boolean(currentJob.progress.observation_stale);
  const parentState = currentJob.progress.state;
  const fallbackAttempt = currentJob.progress.watermark?.attempt ?? 1;
  const fallbackGeneration = currentJob.progress.watermark?.generation ?? 1;

  const nextTargets = { ...(currentJob.targets ?? {}) };
  const projectedPage = [];

  for (const rawTarget of Array.isArray(pageTargets) ? pageTargets : []) {
    if (!rawTarget || typeof rawTarget !== "object") continue;
    const targetKey = typeof rawTarget.target_key === "string" ? rawTarget.target_key : "";
    if (!targetKey) continue;

    const existing = nextTargets[targetKey] ?? null;
    const prevTargetGuard = existing
      ? getTargetObservationGuard(existing)
      : emptyObservationGuard();

    const rawTargetWm = rawTarget.watermark && typeof rawTarget.watermark === "object"
      ? rawTarget.watermark
      : null;
    const rawTargetGeneration = firstSafeInteger(rawTargetWm?.generation);
    const hasTargetGeneration = rawTargetGeneration !== null && rawTargetGeneration > 0;
    const rawTargetSequence = firstSafeInteger(rawTargetWm?.sequence);
    const hasTargetSequence = rawTargetSequence !== null;
    const targetObsId = typeof rawTargetWm?.observation_id === "string" ? rawTargetWm.observation_id : "";
    const hasTargetObsId = targetObsId.length > 0;
    const hasTargetLiveWatermark = Boolean(hasTargetGeneration || hasTargetSequence || hasTargetObsId);

    const boundTargetObs = hasTargetObsId ? (prevTargetGuard.idBindings.get(targetObsId) ?? null) : null;
    let projected = projectTargetRow(rawTarget, targetKey, {
      parentStale,
      disconnected: false,
      parentTerminal,
      parentState,
      fallbackAttempt: existing?.watermark?.attempt ?? fallbackAttempt,
      fallbackGeneration: boundTargetObs ? boundTargetObs.generation : fallbackGeneration,
    });

    if (!existing) {
      if (hasTargetLiveWatermark) {
        const evaluated = evaluateObservationWatermark(emptyObservationGuard(), projected.watermark);
        TARGET_OBSERVATION_GUARDS.set(projected, evaluated.guard);
      }
      nextTargets[targetKey] = projected;
      projectedPage.push(projected);
      continue;
    }

    const preserveLiveWithDurableMeta = () => {
      const nextName = existing.name === existing.target_key && projected.name !== projected.target_key
        ? projected.name
        : existing.name;
      const nextMediaKind = existing.media_kind === "other" && projected.media_kind !== "other"
        ? projected.media_kind
        : existing.media_kind;
      const nextDirectory = Boolean(existing.directory || projected.directory);
      if (
        nextName === existing.name
        && nextMediaKind === existing.media_kind
        && nextDirectory === existing.directory
      ) {
        return existing;
      }
      const patched = Object.freeze({
        ...existing,
        name: nextName,
        media_kind: nextMediaKind,
        directory: nextDirectory,
      });
      return copyTargetObservationGuard(existing, patched);
    };

    // Never regress an already-terminal target back to non-terminal.
    if (isTargetTerminal(existing) && !isTargetTerminal(projected)) {
      const kept = preserveLiveWithDurableMeta();
      nextTargets[targetKey] = kept;
      projectedPage.push(kept);
      continue;
    }

    // Durable terminal truth wins over non-terminal (unless carrying a retired observation_id).
    if (isTargetTerminal(projected)) {
      if (hasTargetObsId && prevTargetGuard.retiredIds.has(targetObsId)) {
        const kept = preserveLiveWithDurableMeta();
        nextTargets[targetKey] = kept;
        projectedPage.push(kept);
        continue;
      }
      if (!hasTargetLiveWatermark && existing.watermark) {
        projected = Object.freeze({ ...projected, watermark: existing.watermark });
      }
      TARGET_OBSERVATION_GUARDS.set(projected, cloneObservationGuard(prevTargetGuard));
      nextTargets[targetKey] = projected;
      projectedPage.push(projected);
      continue;
    }

    // Incoming page row carries a live active watermark -> evaluate against TargetObservationGuard.
    if (hasTargetLiveWatermark) {
      if (hasTargetObsId && prevTargetGuard.retiredIds.has(targetObsId)) {
        const kept = preserveLiveWithDurableMeta();
        nextTargets[targetKey] = kept;
        projectedPage.push(kept);
        continue;
      }
      const evaluated = evaluateObservationWatermark(prevTargetGuard, projected.watermark);
      if (!evaluated.accepted) {
        const kept = preserveLiveWithDurableMeta();
        nextTargets[targetKey] = kept;
        projectedPage.push(kept);
        continue;
      }
      if (projected.name === projected.target_key && existing.name !== existing.target_key) {
        projected = Object.freeze({ ...projected, name: existing.name });
      }
      TARGET_OBSERVATION_GUARDS.set(projected, evaluated.guard);
      nextTargets[targetKey] = projected;
      projectedPage.push(projected);
      continue;
    }

    // Durable-only page row (no live watermark): preserve live active rates/stages if an active
    // sample already updated this target!
    const existingHasLiveActive = isTargetActive(existing)
      && !existing.observation_stale
      && (
        existing.rate_per_sec !== null
        || (Array.isArray(existing.stage_meters) && existing.stage_meters.some((m) => m.rate_per_sec !== null))
        || prevTargetGuard.active !== null
      );
    if (existingHasLiveActive) {
      const kept = preserveLiveWithDurableMeta();
      nextTargets[targetKey] = kept;
      projectedPage.push(kept);
      continue;
    }

    if (prevTargetGuard.active) {
      projected = Object.freeze({ ...projected, watermark: existing.watermark });
      TARGET_OBSERVATION_GUARDS.set(projected, cloneObservationGuard(prevTargetGuard));
    } else {
      copyTargetObservationGuard(existing, projected);
    }
    nextTargets[targetKey] = projected;
    projectedPage.push(projected);
  }

  const sortedTargets = freezeSortedTargetsMap(nextTargets);
  const effectiveHasMore = Boolean(hasMoreTargets);
  const effectiveCursor = effectiveHasMore && typeof nextTargetCursor === "string" && nextTargetCursor
    ? nextTargetCursor
    : null;
  const mergedCount = Object.keys(sortedTargets).length;
  const knownAtPage = Number.isSafeInteger(currentJob.progress.targets_known)
    ? Math.max(currentJob.progress.targets_known, mergedCount)
    : mergedCount;

  const updatedJob = Object.freeze({
    ...currentJob,
    targets: sortedTargets,
    has_more_targets: effectiveHasMore,
    next_target_cursor: effectiveCursor,
  });
  copyJobObservationGuard(currentJob, updatedJob);
  JOB_PAGINATION_STATES.set(
    updatedJob,
    Object.freeze({
      paginated: true,
      exhausted: !effectiveHasMore,
      cursor: effectiveCursor,
      targetsKnown: knownAtPage,
      attempt: fallbackAttempt,
    }),
  );

  return { updatedJob, projectedPage };
}

/**
 * Project a batch result summary into `ViewThisBatchState` honoring D06:
 * - Distinct imported File count and distinct imported Work count remain strictly separate.
 * - Never guesses batch membership from dates.
 */
export function projectBatchSummaryToViewThisBatch(rawBatch, fallbackRunCommandId = "") {
  if (!rawBatch || typeof rawBatch !== "object") return null;
  const importedFileIds = [...new Set(
    Array.isArray(rawBatch.imported_file_ids)
      ? rawBatch.imported_file_ids.filter((id) => typeof id === "string" && id.length > 0)
      : [],
  )];
  const importedWorkIds = [...new Set(
    Array.isArray(rawBatch.imported_work_ids)
      ? rawBatch.imported_work_ids.filter((id) => typeof id === "string" && id.length > 0)
      : [],
  )];
  const missingMappingTargets = Array.isArray(rawBatch.missing_mapping_targets)
    ? rawBatch.missing_mapping_targets.filter((id) => typeof id === "string")
    : [];
  const unownedFileIds = Array.isArray(rawBatch.unowned_file_ids)
    ? rawBatch.unowned_file_ids.filter((id) => typeof id === "string")
    : [];
  const syncLagFileIds = Array.isArray(rawBatch.sync_lag_file_ids)
    ? rawBatch.sync_lag_file_ids.filter((id) => typeof id === "string")
    : [];

  const coverage = typeof rawBatch.coverage === "string" ? rawBatch.coverage : "complete";
  const addedProjected = finiteNonNegative(rawBatch.added_projected_files) ?? 0;
  const updatedProjected = finiteNonNegative(rawBatch.updated_projected_files) ?? 0;
  const importedFileTotal = finiteNonNegative(rawBatch.imported_file_total) ?? importedFileIds.length;
  const importedWorkTotal = finiteNonNegative(rawBatch.imported_work_total) ?? importedWorkIds.length;

  let status = typeof rawBatch.status === "string" ? rawBatch.status : null;
  if (!status) {
    if (coverage === "expired" || coverage === "evicted") status = "results_expired";
    else if (syncLagFileIds.length > 0) status = "sync_lag";
    else if (missingMappingTargets.length > 0) status = "missing_mapping";
    else if (unownedFileIds.length > 0 && importedWorkIds.length === 0) status = "unowned";
    else if (importedFileTotal === 0 && importedWorkTotal === 0) status = "empty";
    else status = "ready";
  }

  return Object.freeze({
    run_command_id: String(rawBatch.run_command_id ?? fallbackRunCommandId),
    coverage,
    status,
    processed_count: finiteNonNegative(rawBatch.processed_count) ?? 0,
    added_projected_files: addedProjected,
    updated_projected_files: updatedProjected,
    unchanged_count: finiteNonNegative(rawBatch.unchanged_count) ?? 0,
    confirmed_skip_count: finiteNonNegative(rawBatch.confirmed_skip_count) ?? 0,
    skipped_count: finiteNonNegative(rawBatch.skipped_count) ?? 0,
    failed_count: finiteNonNegative(rawBatch.failed_count) ?? 0,
    quarantined_count: finiteNonNegative(rawBatch.quarantined_count) ?? 0,
    directory_count: finiteNonNegative(rawBatch.directory_count) ?? 0,
    total_targets: finiteNonNegative(rawBatch.total_targets) ?? 0,
    imported_file_total: importedFileTotal,
    imported_work_total: importedWorkTotal,
    has_authoritative_summary: Boolean(rawBatch.has_authoritative_summary ?? true),
    imported_file_ids: Object.freeze(importedFileIds),
    imported_work_ids: Object.freeze(importedWorkIds),
    missing_mapping_targets: Object.freeze(missingMappingTargets),
    unowned_file_ids: Object.freeze(unownedFileIds),
    sync_lag_file_ids: Object.freeze(syncLagFileIds),
    next_cursor: typeof rawBatch.next_cursor === "string" ? rawBatch.next_cursor : null,
    has_more: Boolean(rawBatch.has_more),
  });
}

function resolvePrimaryNode(bridgeState) {
  const nodes = Array.isArray(bridgeState?.nodes) ? bridgeState.nodes : [];
  const preferred = bridgeState?.preferences?.capture_target_node_id;
  return nodes.find((n) => n.node_id === preferred)
    ?? nodes.find((n) => n.online)
    ?? nodes[0]
    ?? null;
}

/**
 * Project native bridge payload into `@trove/panels` `ConnectionSnapshot`.
 */
export function projectBridgeStateToConnectionSnapshot(payload, previous = null) {
  const state = payload?.state && typeof payload.state === "object" ? payload.state : {};
  const primaryNode = resolvePrimaryNode(state);
  const rawConn = state.connection && typeof state.connection === "object" ? state.connection : null;

  const connected = Boolean(payload?.connected) && state.host_connected !== false;
  const connecting = Boolean(payload?.connecting) && !connected;
  let phase;
  if (typeof rawConn?.phase === "string" && connected) {
    phase = rawConn.phase;
  } else if (typeof rawConn?.phase === "string" && ["unauthorized", "daemon_unavailable", "offline", "reconnecting"].includes(rawConn.phase)) {
    phase = rawConn.phase;
  } else if (connected) {
    phase = "connected";
  } else if (connecting) {
    phase = "reconnecting";
  } else if (payload?.reason === "daemon_unavailable") {
    phase = "daemon_unavailable";
  } else if (payload?.reason === "unauthorized") {
    phase = "unauthorized";
  } else {
    phase = "offline";
  }

  const nodes = Array.isArray(state.nodes) ? state.nodes : [];
  const hasRemoteOnline = nodes.some((n) => n.kind === "remote" && n.online);
  const hasLocalOnline = nodes.some((n) => n.kind === "local" && n.online);
  const rawCaps = rawConn?.capabilities && typeof rawConn.capabilities === "object"
    ? rawConn.capabilities
    : null;
  const nativeRpcCaps = resolveNativeRpcCapabilities(
    state,
    payload?.native_capabilities ?? payload?.capabilities ?? null,
  );
  const readOnly = Boolean(rawConn?.read_only || state.library?.read_only);

  const capabilities = Object.freeze({
    local_library: rawCaps?.local_library !== undefined
      ? Boolean(rawCaps.local_library) && connected && phase === "connected" && !readOnly
      : (connected && phase === "connected" && !readOnly && (hasLocalOnline || nodes.length > 0)),
    local_management: rawCaps?.local_management !== undefined
      ? Boolean(rawCaps.local_management) && connected && phase === "connected"
      : (connected && phase === "connected" && (hasLocalOnline || nodes.length > 0)),
    remote_media: rawCaps?.remote_media !== undefined
      ? Boolean(rawCaps.remote_media) && connected && phase === "connected"
      : (connected && phase === "connected" && hasRemoteOnline),
    remote_management: rawCaps?.remote_management !== undefined
      ? Boolean(rawCaps.remote_management) && connected && phase === "connected"
      : (connected && phase === "connected" && hasRemoteOnline),
    search_ready: rawCaps?.search_ready !== undefined
      ? Boolean(rawCaps.search_ready) && nativeRpcCaps.library_panel && connected && phase === "connected"
      : (nativeRpcCaps.library_panel && connected && phase === "connected"),
    library_panel: nativeRpcCaps.library_panel && connected && phase === "connected",
    command_receipts: nativeRpcCaps.command_receipts && connected && phase === "connected",
    job_results: nativeRpcCaps.job_results && connected && phase === "connected",
  });

  const routeGeneration = Number.isSafeInteger(payload?.route_generation)
    ? payload.route_generation
    : (Number.isSafeInteger(rawConn?.route_generation)
      ? rawConn.route_generation
      : (previous?.route_generation ?? 1));

  const reconcilingCommands = Array.isArray(payload?.pending_receipts)
    ? payload.pending_receipts
      .filter((r) => r?.status?.status === "unknown_awaiting_reconcile")
      .map((r) => r.command_id)
    : (previous?.reconciling_commands ?? []);

  return Object.freeze({
    node_id: String(rawConn?.node_id ?? primaryNode?.node_id ?? previous?.node_id ?? "local"),
    workspace_id: String(rawConn?.workspace_id ?? state.workspace_id ?? previous?.workspace_id ?? "default"),
    route_generation: routeGeneration,
    phase,
    capabilities,
    remote_confirmed_watermark: rawConn?.remote_confirmed_watermark ?? previous?.remote_confirmed_watermark ?? null,
    sync_commits: rawConn?.sync_commits && typeof rawConn.sync_commits === "object"
      ? Object.freeze({ ...rawConn.sync_commits })
      : (previous?.sync_commits ?? Object.freeze({})),
    reconciling_commands: Object.freeze(reconcilingCommands),
    last_error: payload?.last_error ?? rawConn?.last_error ?? null,
    closed: false,
  });
}

/**
 * Derive explicit UI capability flags & human-readable disabled reasons (P5 / F03).
 */
export function describeHostCapabilities(connection, { readOnly = false } = {}) {
  const phase = connection?.phase ?? "offline";
  const caps = connection?.capabilities ?? {
    local_library: false,
    local_management: false,
    remote_media: false,
    remote_management: false,
    search_ready: false,
    library_panel: false,
    command_receipts: false,
    job_results: false,
  };

  let canQueryLibrary = true;
  let libraryDisabledReason = null;
  if (phase === "unauthorized") {
    canQueryLibrary = false;
    libraryDisabledReason = "Unauthorized — grant workspace access in Trove to browse library";
  } else if (phase === "daemon_unavailable") {
    canQueryLibrary = false;
    libraryDisabledReason = "Trove local daemon is unavailable — start Trove to browse library";
  } else if (phase !== "connected") {
    canQueryLibrary = false;
    libraryDisabledReason = "Disconnected from Trove native host — reconnect to browse library";
  } else if (caps.library_panel !== true) {
    canQueryLibrary = false;
    libraryDisabledReason = "Library rating via Native Messaging requires a host version supporting library_panel";
  }

  let canWriteRating = true;
  let writeDisabledReason = null;
  if (phase === "unauthorized") {
    canWriteRating = false;
    writeDisabledReason = "Unauthorized — grant workspace access in Trove to rate works";
  } else if (phase === "daemon_unavailable") {
    canWriteRating = false;
    writeDisabledReason = "Trove local daemon is unavailable — start Trove to rate works";
  } else if (phase !== "connected") {
    canWriteRating = false;
    writeDisabledReason = "Disconnected from Trove native host — reconnect to rate works";
  } else if (caps.library_panel !== true) {
    canWriteRating = false;
    writeDisabledReason = "Library rating via Native Messaging requires a host version supporting library_panel";
  } else if (readOnly || !caps.local_library) {
    canWriteRating = false;
    writeDisabledReason = "Read-only connection — rating writes are disabled";
  }

  let canControlJobs = true;
  let controlDisabledReason = null;
  if (phase === "unauthorized") {
    canControlJobs = false;
    controlDisabledReason = "Unauthorized — management access is required to control jobs";
  } else if (phase === "daemon_unavailable") {
    canControlJobs = false;
    controlDisabledReason = "Trove local daemon is unavailable";
  } else if (phase !== "connected") {
    canControlJobs = false;
    controlDisabledReason = "Disconnected from Trove native host — job controls disabled";
  } else if (!caps.local_management && !caps.remote_management) {
    canControlJobs = false;
    controlDisabledReason = "Host lacks management capability to control jobs";
  }

  let canViewJobResults = true;
  let jobResultsDisabledReason = null;
  if (phase === "unauthorized") {
    canViewJobResults = false;
    jobResultsDisabledReason = "Unauthorized — workspace access is required to view batch results";
  } else if (phase === "daemon_unavailable") {
    canViewJobResults = false;
    jobResultsDisabledReason = "Trove local daemon is unavailable — batch results unavailable";
  } else if (phase !== "connected") {
    canViewJobResults = false;
    jobResultsDisabledReason = "Disconnected from Trove native host — batch results unavailable";
  } else if (caps.job_results !== true) {
    canViewJobResults = false;
    jobResultsDisabledReason = "Batch results via Native Messaging requires a host version supporting job_results";
  }

  const canReconcileReceipts = phase === "connected" && caps.command_receipts === true;
  const commandReceiptsDisabledReason = canReconcileReceipts
    ? null
    : (phase !== "connected"
      ? "Disconnected from Trove native host — command receipt queries unavailable"
      : "Command receipt queries via Native Messaging require a host version supporting command_receipts");

  return Object.freeze({
    canQueryLibrary,
    libraryDisabledReason,
    canWriteRating,
    writeDisabledReason,
    canControlJobs,
    controlDisabledReason,
    canViewJobResults,
    jobResultsDisabledReason,
    canReconcileReceipts,
    commandReceiptsDisabledReason,
  });
}

function recordTerminalJobInCache(cache, row) {
  if (!cache || !row || !isTerminalState(row.progress?.state)) return;
  const key = formatJobIdentityKey(row);
  cache.delete(key);
  cache.set(key, row);
  while (cache.size > MAX_TERMINAL_JOB_CACHE) {
    const oldest = cache.keys().next().value;
    cache.delete(oldest);
  }
}

function lookupTerminalJobInCache(cache, { node_id, workspace_id, namespace, run_command_id }) {
  if (!cache || !run_command_id) return null;
  const exactKey = formatJobIdentityKey({ node_id, workspace_id, namespace, run_command_id });
  const exact = cache.get(exactKey);
  if (exact) return exact;
  for (const row of cache.values()) {
    if (row.node_id === node_id && row.run_command_id === run_command_id) {
      if (!workspace_id || row.workspace_id === workspace_id) return row;
    }
  }
  return null;
}

/**
 * Project native bridge state & capture/relay receipts into `@trove/panels` `ActivitySnapshot`.
 */
export function projectBridgeStateToActivitySnapshot(
  payload,
  previous = null,
  { authoritativeReset = false, resetTargetPagination = false, terminalJobCache = null } = {},
) {
  const state = payload?.state && typeof payload.state === "object" ? payload.state : {};
  const primaryNode = resolvePrimaryNode(state);
  const disconnected = !Boolean(payload?.connected) || state.host_connected === false || Boolean(payload?.stale);
  const workspaceId = String(state.workspace_id ?? previous?.workspace_id ?? "default");
  const nodeId = String(primaryNode?.node_id ?? previous?.node_id ?? "local");

  const previousById = new Map();
  const previousByNodeCmd = new Map();
  for (const row of previous?.jobs ?? []) {
    previousById.set(formatJobIdentityKey(row), row);
    previousByNodeCmd.set(formatJobTargetKey(row.node_id, row.run_command_id), row);
    if (terminalJobCache && isTerminalState(row.progress?.state)) {
      recordTerminalJobInCache(terminalJobCache, row);
    }
  }

  const projectedJobs = [];
  const seenKeys = new Set();
  const seenNodeCmdKeys = new Set();
  const rawJobs = Array.isArray(state.jobs) ? state.jobs : [];
  for (const rawJob of rawJobs) {
    if (!rawJob || typeof rawJob !== "object") continue;
    const id = String(rawJob.run_command_id ?? rawJob.command_id ?? "");
    if (!id) continue;
    const jobNodeId = String(rawJob.node_id ?? nodeId);
    const jobWorkspaceId = typeof rawJob.workspace_id === "string" && rawJob.workspace_id
      ? rawJob.workspace_id
      : workspaceId;
    const jobNamespace = typeof rawJob.namespace === "string" && rawJob.namespace
      ? rawJob.namespace
      : "import";
    const fullKey = formatJobIdentityKey({
      node_id: jobNodeId,
      workspace_id: jobWorkspaceId,
      namespace: jobNamespace,
      run_command_id: id,
    });
    if (seenKeys.has(fullKey)) continue;
    seenKeys.add(fullKey);
    seenNodeCmdKeys.add(formatJobTargetKey(jobNodeId, id));
    const projected = projectBridgeJobToJobRowState(rawJob, {
      disconnected,
      workspaceId: jobWorkspaceId,
      previousRow: previousById.get(fullKey) ?? null,
      authoritativeReset,
      resetTargetPagination,
    });
    if (terminalJobCache && isTerminalState(projected.progress.state)) {
      recordTerminalJobInCache(terminalJobCache, projected);
    }
    projectedJobs.push(projected);
  }

  // Surface active capture batch commands not yet present in `state.jobs` so user-submitted
  // captures remain observable without inventing rates or ETAs. NEVER synthesize `pending`
  // when a terminal receipt (`succeeded`/`failed`/`cancelled`) was already observed!
  const captureBatches = Array.isArray(payload?.capture_batches) ? payload.capture_batches : [];
  for (const batch of captureBatches) {
    for (const entry of batch?.entries ?? []) {
      for (const command of entry?.commands ?? []) {
        if (!command?.command_id) continue;
        const targetNodeId = String(batch.target_node_id ?? nodeId);
        const batchWorkspaceId = typeof batch.workspace_id === "string" && batch.workspace_id
          ? batch.workspace_id
          : workspaceId;
        const batchNamespace = typeof batch.namespace === "string" && batch.namespace
          ? batch.namespace
          : "import";
        const fullKey = formatJobIdentityKey({
          node_id: targetNodeId,
          workspace_id: batchWorkspaceId,
          namespace: batchNamespace,
          run_command_id: command.command_id,
        });
        const nodeCmdKey = formatJobTargetKey(targetNodeId, command.command_id);
        if (seenKeys.has(fullKey) || seenNodeCmdKeys.has(nodeCmdKey)) continue;
        seenKeys.add(fullKey);
        seenNodeCmdKeys.add(nodeCmdKey);

        const prevRow = previousById.get(fullKey) ?? previousByNodeCmd.get(nodeCmdKey) ?? null;
        const cachedTerminal = lookupTerminalJobInCache(terminalJobCache, {
          node_id: targetNodeId,
          workspace_id: batchWorkspaceId,
          namespace: batchNamespace,
          run_command_id: command.command_id,
        }) ?? (prevRow && isTerminalState(prevRow.progress?.state) ? prevRow : null);

        if (cachedTerminal) {
          const taggedTerminal = cachedTerminal.origin === "capture"
            ? cachedTerminal
            : Object.freeze({ ...cachedTerminal, origin: "capture" });
          recordTerminalJobInCache(terminalJobCache, taggedTerminal);
          projectedJobs.push(taggedTerminal);
          continue;
        }

        const stateTag = command.admission === "rejected"
          ? "failed"
          : (command.cancellation === "cancelled" ? "cancelled" : "pending");
        const projected = projectBridgeJobToJobRowState(
          {
            command_id: command.command_id,
            node_id: targetNodeId,
            workspace_id: batchWorkspaceId,
            namespace: batchNamespace,
            provider: "trove.browser",
            title: `Browser import · #${(command.ordinals ?? []).join(",") || "1"}`,
            origin: "capture",
            state: stateTag,
            phase: stateTag === "pending" ? "queued" : stateTag,
            waiting_reason: disconnected ? "disconnected" : (stateTag === "pending" ? "queued" : "none"),
            updated_at_ms: batch.clicked_at_ms ?? 0,
            error_id: command.error_id ?? null,
          },
          {
            disconnected,
            workspaceId: batchWorkspaceId,
            previousRow: prevRow,
            authoritativeReset,
          },
        );
        if (terminalJobCache && isTerminalState(projected.progress.state)) {
          recordTerminalJobInCache(terminalJobCache, projected);
        }
        projectedJobs.push(projected);
      }
    }
  }

  const activeCount = projectedJobs.filter((j) => ACTIVE_JOB_STATES.has(j.progress.state)).length;
  const hasError = projectedJobs.some(
    (j) => j.progress.state === "failed" || Boolean(j.error_id),
  );

  let viewThisBatch = previous?.view_this_batch ?? null;
  if (state.view_this_batch !== undefined) {
    viewThisBatch = state.view_this_batch
      ? projectBatchSummaryToViewThisBatch(state.view_this_batch)
      : null;
  }

  return Object.freeze({
    node_id: nodeId,
    workspace_id: workspaceId,
    jobs: Object.freeze(projectedJobs),
    next_cursor: typeof state.jobs_next_cursor === "string" ? state.jobs_next_cursor : null,
    has_more: Boolean(state.jobs_has_more),
    badge: Object.freeze({
      active_count: activeCount,
      has_error: hasError,
    }),
    active_observation_counts: Object.freeze(
      Object.fromEntries(
        projectedJobs
          .filter((j) => !isTerminalState(j.progress.state) && !j.progress.observation_stale)
          .map((j) => [formatJobTargetKey(j.node_id, j.run_command_id), 1]),
      ),
    ),
    view_this_batch: viewThisBatch,
    loading: false,
    last_error: payload?.activity_error ?? null,
    closed: false,
  });
}

// ---------------------------------------------------------------------------
// Pending UI Receipt Journal (persisted in chrome.storage.local, F03 / P5)
// ---------------------------------------------------------------------------

export function sanitizePersistedReceipt(raw) {
  if (!raw || typeof raw !== "object") return null;
  if (typeof raw.command_id !== "string" || !raw.command_id || raw.command_id.length > 128) return null;
  if (typeof raw.action_key !== "string" || !raw.action_key || raw.action_key.length > 128) return null;
  if (typeof raw.target_entity_id !== "string" || !raw.target_entity_id || raw.target_entity_id.length > 256) return null;

  const category = ["read_nav", "work_write", "config_manage", "task_control"].includes(raw.category)
    ? raw.category
    : "work_write";
  const rawStatus = raw.status && typeof raw.status === "object" ? raw.status : null;
  let status;
  if (rawStatus?.status === "prepared") {
    status = Object.freeze({ status: "prepared" });
  } else if (rawStatus?.status === "dispatched") {
    status = Object.freeze({ status: "dispatched" });
  } else if (rawStatus?.status === "pending" || rawStatus?.status === "queued") {
    status = Object.freeze({ status: rawStatus.status });
  } else if (rawStatus?.status === "unknown_awaiting_reconcile") {
    status = Object.freeze({
      status: "unknown_awaiting_reconcile",
      reason: typeof rawStatus.reason === "string" && rawStatus.reason ? rawStatus.reason : "awaiting_reconcile",
      ...(typeof rawStatus.observed_job_state === "string" && rawStatus.observed_job_state
        ? { observed_job_state: rawStatus.observed_job_state }
        : {}),
    });
  } else {
    status = Object.freeze({ status: "unknown_awaiting_reconcile", reason: "restored_after_restart" });
  }

  const nodeId = typeof raw.node_id === "string" && raw.node_id ? raw.node_id : null;
  const workspaceId = typeof raw.workspace_id === "string" && raw.workspace_id ? raw.workspace_id : null;
  const namespace = typeof raw.namespace === "string" && raw.namespace ? raw.namespace : null;
  const isJobAction = category === "task_control" || raw.action_key.startsWith("job.");
  const runCommandId = typeof raw.run_command_id === "string" && raw.run_command_id
    ? raw.run_command_id
    : (isJobAction ? raw.target_entity_id : null);
  const targetKey = typeof raw.target_key === "string" && raw.target_key
    ? raw.target_key
    : (isJobAction && nodeId && runCommandId
      ? formatJobTargetKey(nodeId, runCommandId)
      : raw.target_entity_id);

  const rawFrozen = raw.frozen && typeof raw.frozen === "object" ? raw.frozen : {};
  const frozen = Object.freeze({
    target_entity_id: raw.target_entity_id,
    target_key: targetKey,
    ...(isJobAction && nodeId && runCommandId
      ? {
        job_identity: Object.freeze({
          node_id: nodeId,
          workspace_id: workspaceId ?? "default",
          namespace: namespace ?? "import",
          run_command_id: runCommandId,
        }),
      }
      : {}),
    binding_id: typeof rawFrozen.binding_id === "string" ? rawFrozen.binding_id : null,
    expected_version: rawFrozen.expected_version != null
      ? normalizeVersionFrontier(rawFrozen.expected_version)
      : null,
    params: rawFrozen.params ?? {},
    previous_rating100: rawFrozen.previous_rating100 === undefined ? null : rawFrozen.previous_rating100,
    active_filter_may_exclude: Boolean(rawFrozen.active_filter_may_exclude),
  });

  const submittedAt = Number.isSafeInteger(raw.submitted_at_ms)
    ? raw.submitted_at_ms
    : (Number.isSafeInteger(raw.created_at_ms) ? raw.created_at_ms : 0);
  const updatedAt = Number.isSafeInteger(raw.updated_at_ms) ? raw.updated_at_ms : submittedAt;

  return Object.freeze({
    command_id: raw.command_id,
    category,
    action_key: raw.action_key,
    target_entity_id: raw.target_entity_id,
    target_key: targetKey,
    node_id: nodeId,
    workspace_id: workspaceId,
    namespace,
    run_command_id: runCommandId,
    frozen,
    idempotent_reconcilable: raw.idempotent_reconcilable !== false,
    status,
    submitted_at_ms: submittedAt,
    created_at_ms: submittedAt,
    updated_at_ms: updatedAt,
  });
}

function makeJournalError(code, message, cause = null) {
  const err = new Error(message);
  err.code = code;
  if (cause) err.cause = cause;
  return err;
}

export class PendingReceiptJournal {
  #storage;
  #key;
  #records = new Map();
  #hydrated = false;
  #hydratePromise = null;
  #writeQueue = Promise.resolve();

  constructor(storage, key = PENDING_UI_RECEIPTS_STORAGE_KEY) {
    this.#storage = storage ?? null;
    this.#key = key;
  }

  get hydrated() {
    return this.#hydrated;
  }

  get size() {
    return this.#records.size;
  }

  has(commandId) {
    return this.#records.has(commandId);
  }

  get(commandId) {
    return this.#records.get(commandId) ?? null;
  }

  values() {
    return [...this.#records.values()];
  }

  findActiveByTarget(targetKeyOrEntityId) {
    if (!targetKeyOrEntityId) return null;
    for (const rec of this.#records.values()) {
      const s = rec.status?.status;
      // Only already-dispatched / awaiting-reconcile entries represent active sent work;
      // cold-start unsent "prepared" entries were never sent to Native Messaging.
      if (s !== "dispatched" && s !== "unknown_awaiting_reconcile" && s !== "pending" && s !== "queued") {
        continue;
      }
      if (rec.target_key === targetKeyOrEntityId) return rec;
      if (rec.category !== "task_control" && rec.target_entity_id === targetKeyOrEntityId) {
        return rec;
      }
    }
    return null;
  }

  #enqueue(fn) {
    const run = this.#writeQueue.then(fn, fn);
    this.#writeQueue = run.catch(() => {});
    return run;
  }

  async #persistUnlocked() {
    if (typeof this.#storage?.set !== "function") return;
    const entries = [...this.#records.values()];
    try {
      await this.#storage.set({ [this.#key]: entries });
    } catch (storageErr) {
      throw makeJournalError(
        "storage_write_failed",
        storageErr?.message || "Failed to persist pending command journal to chrome.storage.local",
        storageErr,
      );
    }
  }

  async hydrate() {
    if (this.#hydrated) return this.values();
    if (this.#hydratePromise) return this.#hydratePromise;
    this.#hydratePromise = this.#enqueue(async () => {
      if (this.#hydrated) return this.values();
      if (typeof this.#storage?.get === "function") {
        const stored = await this.#storage.get(this.#key);
        const list = stored?.[this.#key];
        if (Array.isArray(list)) {
          // NEVER silently drop unresolved entries on hydrate.
          for (const raw of list) {
            const sanitized = sanitizePersistedReceipt(raw);
            if (!sanitized || this.#records.has(sanitized.command_id)) continue;
            // Distinguish "prepared" (never sent to Native Messaging) from
            // "dispatched" (sent, awaiting receipt/reconciliation).
            const s = sanitized.status.status;
            const restored = s === "prepared"
              ? sanitized
              : (s === "dispatched" || s === "pending" || s === "queued")
                ? Object.freeze({
                  ...sanitized,
                  status: Object.freeze({
                    status: "unknown_awaiting_reconcile",
                    reason: "service_worker_restarted",
                  }),
                })
                : sanitized;
            this.#records.set(restored.command_id, restored);
          }
        }
      }
      this.#hydrated = true;
      return this.values();
    }).finally(() => {
      this.#hydratePromise = null;
    });
    return this.#hydratePromise;
  }

  async persist() {
    return this.#enqueue(() => this.#persistUnlocked());
  }

  async upsert(record, { flush = true } = {}) {
    return this.#enqueue(async () => {
      const sanitized = sanitizePersistedReceipt(record);
      if (!sanitized) {
        throw makeJournalError("invalid_argument", "Invalid pending receipt record");
      }
      const existed = this.#records.has(sanitized.command_id);
      const previous = existed ? this.#records.get(sanitized.command_id) : null;
      // NEVER silently evict unresolved commands beyond MAX_PENDING_UI_RECEIPTS!
      if (!existed && this.#records.size >= MAX_PENDING_UI_RECEIPTS) {
        throw makeJournalError(
          "journal_full",
          `Pending command journal is full (${MAX_PENDING_UI_RECEIPTS} unresolved commands); reconcile pending commands before submitting more`,
        );
      }
      this.#records.set(sanitized.command_id, sanitized);
      if (flush) {
        try {
          await this.#persistUnlocked();
        } catch (err) {
          if (existed) {
            this.#records.set(sanitized.command_id, previous);
          } else {
            this.#records.delete(sanitized.command_id);
          }
          throw err;
        }
      }
      return sanitized;
    });
  }

  async transitionStatus(commandId, allowedFromStatuses, nextStatus, { flush = true, updatedAtMs = Date.now() } = {}) {
    return this.#enqueue(async () => {
      const current = this.#records.get(commandId);
      if (!current) return null;
      if (Array.isArray(allowedFromStatuses) && !allowedFromStatuses.includes(current.status.status)) {
        return current;
      }
      const updated = sanitizePersistedReceipt({
        ...current,
        status: nextStatus,
        updated_at_ms: updatedAtMs,
      });
      if (!updated) return current;
      this.#records.set(commandId, updated);
      if (flush) {
        try {
          await this.#persistUnlocked();
        } catch (err) {
          this.#records.set(commandId, current);
          throw err;
        }
      }
      return updated;
    });
  }

  async remove(commandId, { flush = true } = {}) {
    return this.#enqueue(async () => {
      const previous = this.#records.get(commandId);
      if (!previous) return false;
      this.#records.delete(commandId);
      if (flush) {
        try {
          await this.#persistUnlocked();
        } catch (err) {
          this.#records.set(commandId, previous);
          throw err;
        }
      }
      return true;
    });
  }

  async markAllInFlightUnknown(reason = "native_port_disconnected", atMs = Date.now(), extraDispatchedIds = null) {
    return this.#enqueue(async () => {
      const snapshotBefore = new Map(this.#records);
      let changed = false;
      for (const [id, rec] of this.#records.entries()) {
        const s = rec.status.status;
        const wasDispatched = s === "dispatched" || s === "pending" || s === "queued"
          || (s === "prepared" && Boolean(extraDispatchedIds?.has(id)));
        if (wasDispatched) {
          this.#records.set(
            id,
            Object.freeze({
              ...rec,
              status: Object.freeze({ status: "unknown_awaiting_reconcile", reason }),
              updated_at_ms: atMs,
            }),
          );
          changed = true;
        }
      }
      if (changed) {
        try {
          await this.#persistUnlocked();
        } catch (err) {
          this.#records = snapshotBefore;
          throw err;
        }
      }
      return changed;
    });
  }
}

// ---------------------------------------------------------------------------
// Library Works, Rating Filter (A06) & Inspector Disambiguation Projections
// ---------------------------------------------------------------------------

function normalizeWorkEntry(raw) {
  if (!raw || typeof raw !== "object") return null;
  const rowId = String(raw.row_id ?? raw.work_id ?? raw.file_id ?? raw.id ?? "");
  if (!rowId) return null;
  const workId = typeof raw.work_id === "string" && raw.work_id ? raw.work_id : null;
  const rating100 = raw.rating100 === null || raw.rating100 === undefined
    ? null
    : (Number.isFinite(raw.rating100) ? Math.max(0, Math.min(100, Math.trunc(raw.rating100))) : null);
  const lockedFields = Array.isArray(raw.locked_fields)
    ? raw.locked_fields.filter((f) => typeof f === "string")
    : [];
  const candidates = Array.isArray(raw.candidates)
    ? raw.candidates
      .filter((c) => c && typeof c === "object" && typeof c.work_id === "string")
      .map((c) => Object.freeze({
        work_id: c.work_id,
        work_title: String(c.work_title ?? c.work_id),
        artifact_id: String(c.artifact_id ?? ""),
        binding_id: String(c.binding_id ?? ""),
        rating100: c.rating100 === null || c.rating100 === undefined ? null : Math.trunc(c.rating100),
        expected_version: c.expected_version != null ? normalizeVersionFrontier(c.expected_version) : null,
      }))
    : [];

  return Object.freeze({
    row_id: rowId,
    item_id: typeof raw.item_id === "string" ? raw.item_id : null,
    work_id: workId,
    file_id: typeof raw.file_id === "string" ? raw.file_id : null,
    title: String(raw.title ?? workId ?? rowId),
    subtitle: typeof raw.subtitle === "string" ? raw.subtitle : null,
    source_provider: typeof raw.source_provider === "string" ? raw.source_provider : null,
    media_count: Number.isSafeInteger(raw.media_count) ? raw.media_count : 1,
    rating100,
    locked_fields: Object.freeze(lockedFields),
    expected_version: raw.expected_version != null ? normalizeVersionFrontier(raw.expected_version) : null,
    orphan_file: Boolean(raw.orphan_file || (!workId && raw.file_id && candidates.length === 0)),
    candidates: Object.freeze(candidates),
    members: Object.freeze(Array.isArray(raw.members) ? raw.members : []),
    relations: Object.freeze(Array.isArray(raw.relations) ? raw.relations : []),
    fields: Object.freeze(Array.isArray(raw.fields) ? raw.fields : []),
    badges: Object.freeze(Array.isArray(raw.badges) ? raw.badges : []),
  });
}

/**
 * Apply A06 rating filter semantics strictly:
 * - `unrated`: `rating100 === null` (historical `0` is rated, NOT unrated!)
 * - `rated`: `rating100 !== null` (includes historical `0` and non-star values like `79`)
 * - `min_4_stars`: `rating100 !== null && rating100 >= 80` (`79` does NOT match!)
 */
export function matchesRatingFilter(entry, filterMode) {
  if (!entry) return false;
  const rating = entry.rating100;
  switch (filterMode) {
    case "unrated":
      return rating === null || rating === undefined;
    case "rated":
      return rating !== null && rating !== undefined;
    case "min_4_stars":
      return typeof rating === "number" && rating >= 80;
    case "all":
    default:
      return true;
  }
}

function buildViewRow(entry, canWriteRating, writeDisabledReason) {
  const fields = [];
  if (entry.rating100 !== null && entry.rating100 !== undefined) {
    fields.push(Object.freeze({
      key: "work.rating100",
      format: "rating",
      value: Object.freeze({ kind: "rating100", value: entry.rating100 }),
    }));
  } else {
    fields.push(Object.freeze({
      key: "work.rating100",
      format: "rating",
      value: Object.freeze({ kind: "empty" }),
    }));
  }
  fields.push(Object.freeze({
    key: "work.mediaCount",
    format: "number",
    value: Object.freeze({ kind: "integer", value: entry.media_count }),
  }));
  for (const extra of entry.fields) {
    if (extra && extra.key && extra.key !== "work.rating100" && extra.key !== "work.mediaCount") {
      fields.push(extra);
    }
  }

  const isLocked = entry.locked_fields.includes("rating100");
  const isAmbiguous = entry.candidates.length > 1;
  const canRateRow = Boolean(
    canWriteRating && entry.work_id && !entry.orphan_file && !isAmbiguous && !isLocked,
  );
  let rowRateDisabledReason = null;
  if (!canWriteRating) rowRateDisabledReason = writeDisabledReason;
  else if (isLocked) rowRateDisabledReason = "Rating field is locked";
  else if (entry.orphan_file) rowRateDisabledReason = "Orphan file has no Work binding";
  else if (isAmbiguous) rowRateDisabledReason = "Select a specific Work in Inspector before rating";

  return Object.freeze({
    row_id: entry.row_id,
    item_id: entry.item_id,
    work_id: entry.work_id,
    title: entry.title,
    subtitle: entry.subtitle ?? (entry.source_provider ? `${entry.source_provider} · ${entry.media_count} items` : `${entry.media_count} items`),
    fields: Object.freeze(fields),
    badges: entry.badges,
    current_rating100: entry.rating100 ?? null,
    work_version: entry.expected_version ?? null,
    available_actions: Object.freeze([
      Object.freeze({
        key: "work.rate",
        scope: "row",
        enabled: canRateRow,
        disabled_reason: rowRateDisabledReason,
        input: "stars",
      }),
    ]),
  });
}

function buildInspectorSnapshot(
  entry,
  { generation, chosenWorkByRow, canWriteRating, writeDisabledReason, connectionPhase },
) {
  if (connectionPhase === "unauthorized") {
    return Object.freeze({
      generation,
      phase: Object.freeze({ phase: "permission_denied" }),
      target: null,
      detail: null,
      can_preview: false,
      can_rate: false,
      rating_disabled_reason: "Unauthorized",
    });
  }
  if (!entry) {
    return Object.freeze({
      generation,
      phase: Object.freeze({ phase: "empty" }),
      target: null,
      detail: null,
      can_preview: false,
      can_rate: false,
      rating_disabled_reason: "no_selection",
    });
  }

  let disambiguation;
  let effectiveRating100 = entry.rating100;
  let effectiveExpectedVersion = entry.expected_version;
  let canRate = true;
  let ratingDisabledReason = null;

  if (entry.candidates.length > 1) {
    const chosenWorkId = chosenWorkByRow.get(entry.row_id) ?? null;
    const chosenCandidate = chosenWorkId
      ? entry.candidates.find((c) => c.work_id === chosenWorkId) ?? null
      : null;
    disambiguation = Object.freeze({
      kind: "ambiguous_multi_work",
      file_id: entry.file_id ?? entry.row_id,
      candidates: entry.candidates,
      chosen_work_id: chosenCandidate?.work_id ?? null,
    });
    if (chosenCandidate) {
      effectiveRating100 = chosenCandidate.rating100;
      effectiveExpectedVersion = chosenCandidate.expected_version ?? entry.expected_version;
    } else {
      canRate = false;
      ratingDisabledReason = "select_work_to_disambiguate";
    }
  } else if (entry.orphan_file || !entry.work_id) {
    disambiguation = Object.freeze({
      kind: "orphan_file",
      file_id: entry.file_id ?? entry.row_id,
    });
    canRate = false;
    ratingDisabledReason = "orphan_file_no_work";
  } else {
    disambiguation = Object.freeze({
      kind: "single_work",
      work_id: entry.work_id,
      work_title: entry.title,
      rating100: entry.rating100,
    });
  }

  if (entry.locked_fields.includes("rating100")) {
    canRate = false;
    ratingDisabledReason = "rating100_locked";
  } else if (!canWriteRating) {
    canRate = false;
    ratingDisabledReason = writeDisabledReason ?? "Rating unavailable";
  }

  return Object.freeze({
    generation,
    phase: Object.freeze({ phase: "ready" }),
    target: Object.freeze({
      row_id: entry.row_id,
      item_id: entry.item_id,
      work_id: disambiguation.kind === "single_work"
        ? disambiguation.work_id
        : (disambiguation.kind === "ambiguous_multi_work" ? disambiguation.chosen_work_id : null),
      file_id: entry.file_id,
    }),
    detail: Object.freeze({
      title: entry.title,
      source_provider: entry.source_provider,
      media_count: entry.media_count,
      rating100: effectiveRating100,
      locked_fields: entry.locked_fields,
      fields: entry.fields,
      relations: entry.relations,
      members: entry.members,
      disambiguation,
      expected_version: effectiveExpectedVersion,
    }),
    can_preview: true,
    can_rate: canRate,
    rating_disabled_reason: ratingDisabledReason,
  });
}

function buildActionCenterSnapshot(pendingMap, settledMap, latestUndo, { readOnlyCeiling = false } = {}) {
  const commands = {};
  const activeByEntity = {};
  let unresolvedCount = 0;

  for (const [id, rec] of settledMap.entries()) {
    commands[id] = rec;
  }
  for (const [id, rec] of pendingMap.entries()) {
    commands[id] = rec;
    const s = rec.status.status;
    if (
      s === "prepared" ||
      s === "dispatched" ||
      s === "queued" ||
      s === "pending" ||
      s === "unknown_awaiting_reconcile"
    ) {
      unresolvedCount += 1;
      if (s !== "prepared") {
        activeByEntity[rec.target_key ?? rec.target_entity_id] = id;
      }
    }
  }

  return Object.freeze({
    commands: Object.freeze(commands),
    active_by_entity: Object.freeze(activeByEntity),
    unresolved_count: unresolvedCount,
    latest_undo: latestUndo ?? null,
    read_only_ceiling: Boolean(readOnlyCeiling),
    closed: false,
  });
}

function initialConnectionSnapshot() {
  return Object.freeze({
    node_id: "local",
    workspace_id: "default",
    route_generation: 1,
    phase: "connecting",
    capabilities: Object.freeze({
      local_library: false,
      local_management: false,
      remote_media: false,
      remote_management: false,
      search_ready: false,
      library_panel: false,
      command_receipts: false,
      job_results: false,
    }),
    remote_confirmed_watermark: null,
    sync_commits: Object.freeze({}),
    reconciling_commands: Object.freeze([]),
    last_error: null,
    closed: false,
  });
}

function initialActivitySnapshot() {
  return Object.freeze({
    node_id: "local",
    workspace_id: "default",
    jobs: Object.freeze([]),
    next_cursor: null,
    has_more: false,
    badge: Object.freeze({ active_count: 0, has_error: false }),
    active_observation_counts: Object.freeze({}),
    view_this_batch: null,
    loading: false,
    last_error: null,
    closed: false,
  });
}

function initialViewSnapshot() {
  return Object.freeze({
    session_id: "ext-sidepanel-works",
    view_id: "recent_imports",
    title: "Library Works",
    source_kind: "works",
    generation: 1,
    revision: 0,
    read_version: null,
    phase: Object.freeze({ phase: "idle" }),
    capabilities: Object.freeze({
      can_search: false,
      can_rate: false,
      can_edit_view: false,
      can_rerandomize: false,
      supported_layouts: Object.freeze(["list", "gallery"]),
    }),
    read_only_ceiling: true,
    layout: "list",
    sections: Object.freeze([]),
    rows: Object.freeze([]),
    selection: null,
    anchor: null,
    has_previous: false,
    has_next: false,
    resident_page_count: 1,
    total_rows: 0,
    pending_actions: Object.freeze([]),
    refresh_notice: null,
    search: Object.freeze({
      is_active: false,
      input_expanded: false,
      query_text: "",
      readiness: "ready",
      restore_context: null,
    }),
    column_navigator: null,
    list_columns: Object.freeze({
      is_compact: true,
      show_sticky_header: false,
      available_width: 340,
      min_wide_width: 600,
      visible_columns: Object.freeze([]),
      overflow_to_inspector: Object.freeze([]),
    }),
    resolved_media: null,
    media_error: null,
  });
}

function initialInspectorSnapshot() {
  return Object.freeze({
    generation: 1,
    phase: Object.freeze({ phase: "empty" }),
    target: null,
    detail: null,
    can_preview: false,
    can_rate: false,
    rating_disabled_reason: "no_selection",
  });
}

function initialActionsSnapshot() {
  return Object.freeze({
    commands: Object.freeze({}),
    active_by_entity: Object.freeze({}),
    unresolved_count: 0,
    latest_undo: null,
    read_only_ceiling: true,
    closed: false,
  });
}

/**
 * Create the Extension Popup / SidePanel bridge backed by immutable `StoreAdapter<T>`
 * stores, Native Messaging port/message sync, durable `chrome.storage.local` pending
 * receipts, and full disconnect/reconnect recovery.
 */
export function createExtensionPanelBridge({
  api = globalThis.chrome,
  isSidePanel = false,
  createCommandId = uuidv7,
  now = Date.now,
  onOpenLibraryTab = null,
  reconnectBaseDelayMs = 150,
  reconnectMaxDelayMs = 5000,
  maxReconnectAttempts = 10,
} = {}) {
  const connectionStore = createSnapshotStore(initialConnectionSnapshot());
  const activityStore = createSnapshotStore(initialActivitySnapshot());
  const viewStore = createSnapshotStore(initialViewSnapshot());
  const inspectorStore = createSnapshotStore(initialInspectorSnapshot());
  const actionsStore = createSnapshotStore(initialActionsSnapshot());
  const metaStore = createSnapshotStore(
    Object.freeze({
      isSidePanel: Boolean(isSidePanel),
      activeRatingFilter: "all",
      batchFilterWorkIds: null,
      batchFilterRunCommandId: null,
      readOnly: false,
      capabilities: describeHostCapabilities(initialConnectionSnapshot()),
      lastResyncAtMs: null,
    }),
  );

  // Popup & SidePanel NEVER write directly to chrome.storage.local — background.js
  // is the sole authoritative writer of the pending command journal. This bridge
  // maintains an in-memory mirror synchronized exclusively from background responses
  // and snapshots.
  const pendingMirror = new Map();
  const inFlightLocalCommandIds = new Set();
  const journal = Object.freeze({
    get hydrated() {
      return true;
    },
    get size() {
      return pendingMirror.size;
    },
    has(commandId) {
      return pendingMirror.has(commandId);
    },
    get(commandId) {
      return pendingMirror.get(commandId) ?? null;
    },
    values() {
      return [...pendingMirror.values()];
    },
    findActiveByTarget(targetKeyOrEntityId) {
      if (!targetKeyOrEntityId) return null;
      for (const rec of pendingMirror.values()) {
        const s = rec.status?.status;
        if (s !== "dispatched" && s !== "unknown_awaiting_reconcile" && s !== "pending" && s !== "queued") {
          continue;
        }
        if (rec.target_key === targetKeyOrEntityId) return rec;
        if (rec.category !== "task_control" && rec.target_entity_id === targetKeyOrEntityId) {
          return rec;
        }
      }
      return null;
    },
  });

  const settledReceipts = new Map();
  const terminalJobCache = new Map();
  const inFlightTargetPageLoads = new Map();
  let targetPaginationEpoch = 0;
  let latestUndo = null;

  let destroyed = false;
  let panelPort = null;
  let reconnectTimer = null;
  let reconnectAttempt = 0;

  let currentIncarnationId = null;
  const retiredIncarnations = new Set();
  let latestRouteGeneration = 0;
  let lastAppliedRevision = -1;

  let lastRawPayload = null;
  let rawWorks = [];
  let searchReadiness = "ready";
  let libraryReadOnly = false;
  let viewLayout = "list";
  let viewRevision = 0;
  let viewGeneration = 1;
  let inspectorGeneration = 1;
  let selectedRowId = null;
  let activeRatingFilter = "all";
  let batchFilterWorkIds = null;
  let batchFilterRunCommandId = null;
  let searchState = Object.freeze({
    is_active: false,
    input_expanded: false,
    query_text: "",
    readiness: "ready",
    restore_context: null,
  });
  const chosenWorkByRow = new Map();

  function clearReconnectTimer() {
    if (reconnectTimer !== null) {
      clearTimeout(reconnectTimer);
      reconnectTimer = null;
    }
  }

  function schedulePortReconnect() {
    if (destroyed || panelPort || reconnectTimer !== null) return;
    if (typeof api?.runtime?.connect !== "function") return;
    if (reconnectAttempt >= maxReconnectAttempts) return;
    const delay = Math.min(reconnectMaxDelayMs, Math.max(1, reconnectBaseDelayMs * (2 ** reconnectAttempt)));
    reconnectAttempt += 1;
    reconnectTimer = setTimeout(() => {
      reconnectTimer = null;
      if (!destroyed && !panelPort) {
        connectSyncPort();
      }
    }, delay);
  }

  /**
   * Validate `(worker_incarnation_id, route_generation, revision)` monotonically on
   * EVERY incoming frame. Only an explicit `panel_handshake` (initial handshake or
   * new non-retired `worker_incarnation_id`) may reset the generation/revision baseline
   * and trigger `authoritativeReset: true`.
   */
  function acceptFrameOrder(frame, { isHandshake = false } = {}) {
    const incId = typeof frame?.worker_incarnation_id === "string" && frame.worker_incarnation_id
      ? frame.worker_incarnation_id
      : null;
    const routeGen = Number.isSafeInteger(frame?.route_generation) ? frame.route_generation : null;
    const rev = Number.isSafeInteger(frame?.revision) ? frame.revision : null;

    if (incId) {
      if (retiredIncarnations.has(incId)) {
        return { accepted: false, authoritativeReset: false };
      }
      if (currentIncarnationId !== null && incId !== currentIncarnationId) {
        // Never reset generation/revision on non-handshake frames!
        if (!isHandshake) {
          return { accepted: false, authoritativeReset: false };
        }
        retiredIncarnations.add(currentIncarnationId);
        while (retiredIncarnations.size > 32) {
          const oldest = retiredIncarnations.values().next().value;
          retiredIncarnations.delete(oldest);
        }
        currentIncarnationId = incId;
        latestRouteGeneration = routeGen ?? 1;
        lastAppliedRevision = rev ?? 0;
        return { accepted: true, authoritativeReset: true };
      }
      if (currentIncarnationId === null) {
        if (isHandshake) {
          currentIncarnationId = incId;
          latestRouteGeneration = routeGen ?? 1;
          lastAppliedRevision = rev ?? 0;
          return { accepted: true, authoritativeReset: true };
        }
        if (latestRouteGeneration > 0) {
          return { accepted: false, authoritativeReset: false };
        }
        currentIncarnationId = incId;
        latestRouteGeneration = routeGen ?? 1;
        lastAppliedRevision = rev ?? 0;
        return { accepted: true, authoritativeReset: false };
      }

      // Same worker incarnation: enforce monotonic (route_generation, revision).
      if (routeGen !== null && routeGen < latestRouteGeneration) {
        return { accepted: false, authoritativeReset: false };
      }
      const effectiveGen = routeGen ?? latestRouteGeneration;
      if (effectiveGen === latestRouteGeneration && rev !== null && rev <= lastAppliedRevision) {
        return { accepted: false, authoritativeReset: false };
      }
      if (effectiveGen > latestRouteGeneration) {
        latestRouteGeneration = effectiveGen;
        lastAppliedRevision = rev ?? 0;
      } else if (rev !== null) {
        lastAppliedRevision = rev;
      }
      return { accepted: true, authoritativeReset: false };
    }

    // Legacy / synthetic frames without worker_incarnation_id:
    if (routeGen !== null && routeGen < latestRouteGeneration) {
      return { accepted: false, authoritativeReset: false };
    }
    const effectiveGen = routeGen ?? latestRouteGeneration;
    if (effectiveGen === latestRouteGeneration && rev !== null && rev <= lastAppliedRevision) {
      return { accepted: false, authoritativeReset: false };
    }
    const isInitial = latestRouteGeneration === 0 && lastAppliedRevision < 0;
    if (effectiveGen > latestRouteGeneration) {
      latestRouteGeneration = effectiveGen;
      lastAppliedRevision = rev ?? 0;
    } else if (rev !== null) {
      lastAppliedRevision = rev;
    }
    return { accepted: true, authoritativeReset: isHandshake && isInitial };
  }

  function syncMeta() {
    const conn = connectionStore.getSnapshot();
    const capabilities = describeHostCapabilities(conn, { readOnly: libraryReadOnly });
    const prev = metaStore.getSnapshot();
    metaStore.setSnapshot(
      Object.freeze({
        ...prev,
        activeRatingFilter,
        batchFilterWorkIds,
        batchFilterRunCommandId,
        readOnly: libraryReadOnly,
        capabilities,
      }),
    );
    return capabilities;
  }

  function syncActionsStore() {
    const caps = describeHostCapabilities(connectionStore.getSnapshot(), { readOnly: libraryReadOnly });
    actionsStore.setSnapshot(
      buildActionCenterSnapshot(pendingMirror, settledReceipts, latestUndo, {
        readOnlyCeiling: Boolean(libraryReadOnly || !caps.canWriteRating),
      }),
    );
  }

  function recomputeViewAndInspector() {
    const conn = connectionStore.getSnapshot();
    const capabilities = syncMeta();
    const q = searchState.is_active ? searchState.query_text.trim().toLowerCase() : "";

    let filtered = rawWorks.filter((entry) => matchesRatingFilter(entry, activeRatingFilter));
    if (Array.isArray(batchFilterWorkIds)) {
      const allowed = new Set(batchFilterWorkIds);
      filtered = filtered.filter((entry) => {
        if (entry.work_id && allowed.has(entry.work_id)) return true;
        return entry.candidates.some((c) => allowed.has(c.work_id));
      });
    }
    if (q) {
      filtered = filtered.filter((entry) => {
        if (entry.title.toLowerCase().includes(q)) return true;
        if (entry.subtitle?.toLowerCase().includes(q)) return true;
        if (entry.source_provider?.toLowerCase().includes(q)) return true;
        if (entry.work_id?.toLowerCase().includes(q)) return true;
        return false;
      });
    }

    const rows = filtered.map((entry) =>
      buildViewRow(entry, capabilities.canWriteRating, capabilities.writeDisabledReason),
    );

    if (selectedRowId && !rawWorks.some((w) => w.row_id === selectedRowId)) {
      selectedRowId = rows[0]?.row_id ?? null;
    }

    let phase;
    if (conn.phase === "unauthorized") {
      phase = Object.freeze({ phase: "permission_denied" });
    } else if (conn.phase !== "connected" && conn.phase !== "connecting" && rawWorks.length === 0) {
      phase = Object.freeze({ phase: "disconnected" });
    } else if (searchState.is_active && searchReadiness === "preparing") {
      phase = Object.freeze({ phase: "index_preparing" });
    } else if (searchState.is_active && searchReadiness === "catching_up" && rows.length === 0) {
      phase = Object.freeze({ phase: "index_catching_up" });
    } else if (rows.length === 0) {
      phase = Object.freeze({ phase: "empty" });
    } else {
      phase = Object.freeze({ phase: "ready" });
    }

    const pendingActionIds = [...pendingMirror.keys()];
    viewRevision += 1;

    const title = batchFilterRunCommandId
      ? `Batch Works (${batchFilterWorkIds?.length ?? 0})`
      : "Library Works";

    viewStore.setSnapshot(
      Object.freeze({
        session_id: "ext-sidepanel-works",
        view_id: batchFilterRunCommandId ? `batch:${batchFilterRunCommandId}` : "recent_imports",
        title,
        source_kind: "works",
        generation: viewGeneration,
        revision: viewRevision,
        read_version: null,
        phase,
        capabilities: Object.freeze({
          can_search: capabilities.canQueryLibrary && conn.capabilities.search_ready,
          can_rate: capabilities.canWriteRating,
          can_edit_view: false,
          can_rerandomize: false,
          supported_layouts: Object.freeze(["list", "gallery"]),
        }),
        read_only_ceiling: Boolean(libraryReadOnly || !capabilities.canWriteRating),
        layout: viewLayout,
        sections: Object.freeze([]),
        rows: Object.freeze(rows),
        selection: selectedRowId,
        anchor: selectedRowId ? Object.freeze({ row_id: selectedRowId }) : null,
        has_previous: false,
        has_next: false,
        resident_page_count: 1,
        total_rows: rows.length,
        pending_actions: Object.freeze(pendingActionIds),
        refresh_notice: null,
        search: Object.freeze({ ...searchState, readiness: searchReadiness }),
        column_navigator: null,
        list_columns: Object.freeze({
          is_compact: true,
          show_sticky_header: false,
          available_width: 340,
          min_wide_width: 600,
          visible_columns: Object.freeze([]),
          overflow_to_inspector: Object.freeze([]),
        }),
        resolved_media: null,
        media_error: null,
      }),
    );

    const selectedEntry = selectedRowId
      ? (rawWorks.find((w) => w.row_id === selectedRowId) ?? null)
      : null;

    inspectorStore.setSnapshot(
      buildInspectorSnapshot(selectedEntry, {
        generation: inspectorGeneration,
        chosenWorkByRow,
        canWriteRating: capabilities.canWriteRating,
        writeDisabledReason: capabilities.writeDisabledReason,
        connectionPhase: conn.phase,
      }),
    );
  }

  function shouldApplyRatingVersion(currentVersion, nextVersion, requireStrictDominance) {
    const currMap = versionFrontierToMap(currentVersion);
    const nextMap = versionFrontierToMap(nextVersion);
    if (requireStrictDominance) {
      return versionFrontierStrictlyDominates(nextVersion, currentVersion);
    }
    if (currMap.size > 0 && nextMap.size > 0 && versionFrontierStrictlyDominates(currentVersion, nextVersion)) {
      return false;
    }
    return true;
  }

  function applyConfirmedWorkRatingLocally(
    workId,
    newRating100,
    newVersion,
    { requireStrictDominance = false } = {},
  ) {
    let changed = false;
    rawWorks = rawWorks.map((entry) => {
      if (entry.work_id === workId) {
        if (!shouldApplyRatingVersion(entry.expected_version, newVersion, requireStrictDominance)) {
          return entry;
        }
        changed = true;
        return Object.freeze({
          ...entry,
          rating100: newRating100,
          expected_version: newVersion ?? entry.expected_version,
        });
      }
      if (entry.candidates.some((c) => c.work_id === workId)) {
        let candidateChanged = false;
        const nextCandidates = entry.candidates.map((c) => {
          if (c.work_id !== workId) return c;
          const currentCandVersion = c.expected_version ?? entry.expected_version;
          if (!shouldApplyRatingVersion(currentCandVersion, newVersion, requireStrictDominance)) {
            return c;
          }
          candidateChanged = true;
          return Object.freeze({
            ...c,
            rating100: newRating100,
            expected_version: newVersion ?? c.expected_version,
          });
        });
        if (candidateChanged) {
          changed = true;
          return Object.freeze({
            ...entry,
            candidates: Object.freeze(nextCandidates),
          });
        }
      }
      return entry;
    });
    if (changed) {
      recomputeViewAndInspector();
    }
    return changed;
  }

  function workMatchesConfirmedVersion(workId, confirmedVersion) {
    const confirmedMap = versionFrontierToMap(confirmedVersion);
    if (confirmedMap.size === 0) return true;
    const ctx = findWorkContext(workId);
    if (!ctx.entry) return true;
    const currentMap = versionFrontierToMap(ctx.expectedVersion);
    if (currentMap.size === 0) return true;
    return versionFrontiersEqual(ctx.expectedVersion, confirmedVersion);
  }

  function settleCommandRecord(
    commandId,
    statusObj,
    fallbackRecord = null,
    { fromAuthoritativeSnapshot = false } = {},
  ) {
    const existing = pendingMirror.get(commandId) ?? settledReceipts.get(commandId) ?? fallbackRecord;
    if (!existing) return null;
    const settled = Object.freeze({
      ...existing,
      status: Object.freeze(statusObj),
      updated_at_ms: now(),
    });
    settledReceipts.set(commandId, settled);
    while (settledReceipts.size > MAX_PENDING_UI_RECEIPTS) {
      const oldest = settledReceipts.keys().next().value;
      settledReceipts.delete(oldest);
    }
    if (statusObj.status === "succeeded" && statusObj.receipt) {
      const receipt = statusObj.receipt;
      let appliedLocally = false;
      if (
        existing.action_key === "work.rate" ||
        existing.action_key === "work.clearRating" ||
        existing.action_key === "work.undoRating"
      ) {
        const nextRating = receipt.rating_cleared
          ? null
          : (receipt.new_rating100 !== undefined ? receipt.new_rating100 : null);
        const nextVersion = receipt.confirmed_version != null
          ? normalizeVersionFrontier(receipt.confirmed_version)
          : null;
        appliedLocally = applyConfirmedWorkRatingLocally(
          existing.target_entity_id,
          nextRating,
          nextVersion,
          { requireStrictDominance: fromAuthoritativeSnapshot },
        );
      }
      if (receipt.undo_token) {
        const normalizedConfirmed = normalizeVersionFrontier(receipt.undo_token.confirmed_version);
        const undoMatchesCurrent =
          !fromAuthoritativeSnapshot ||
          appliedLocally ||
          workMatchesConfirmedVersion(receipt.undo_token.work_id, normalizedConfirmed);
        if (undoMatchesCurrent) {
          latestUndo = Object.freeze({
            ...receipt.undo_token,
            confirmed_version: normalizedConfirmed,
          });
        }
      }
    }
    return settled;
  }

  function syncPendingMirrorFromPayload(
    payload,
    authoritative,
    { hasAuthoritativeLibraryWorks = false } = {},
  ) {
    if (Array.isArray(payload.settled_receipts)) {
      for (const settled of payload.settled_receipts) {
        if (!settled?.command_id || !settled?.status) continue;
        pendingMirror.delete(settled.command_id);
        const existingSettled = settledReceipts.get(settled.command_id);
        if (existingSettled && existingSettled.status?.status === settled.status?.status) {
          // Historical already-processed receipt: NEVER re-apply stale ratings or resurrect undo!
          continue;
        }
        settleCommandRecord(settled.command_id, settled.status, settled, {
          fromAuthoritativeSnapshot: hasAuthoritativeLibraryWorks,
        });
      }
    }
    if (Array.isArray(payload.pending_receipts)) {
      const serverPendingIds = new Set();
      for (const pending of payload.pending_receipts) {
        const sanitized = sanitizePersistedReceipt(pending);
        if (!sanitized) continue;
        serverPendingIds.add(sanitized.command_id);
        pendingMirror.set(sanitized.command_id, sanitized);
      }
      if (authoritative || payload.pending_receipts_authoritative === true) {
        for (const existingId of [...pendingMirror.keys()]) {
          if (!serverPendingIds.has(existingId)) {
            pendingMirror.delete(existingId);
          }
        }
      }
    }
  }

  /**
   * Immediately mark active jobs stale (stopping ETA countdowns within <= 1s,
   * synchronously here in < 1ms) and mirror in-flight dispatched commands as
   * `unknown_awaiting_reconcile` in memory (NEVER writing chrome.storage.local
   * from the panel!).
   */
  async function markDisconnected(reason = "native_port_disconnected", incomingFrameOrGen = null) {
    if (incomingFrameOrGen && typeof incomingFrameOrGen === "object") {
      const order = acceptFrameOrder(incomingFrameOrGen, { isHandshake: false });
      if (!order.accepted) return false;
    } else if (Number.isSafeInteger(incomingFrameOrGen)) {
      if (incomingFrameOrGen < latestRouteGeneration) return false;
      latestRouteGeneration = incomingFrameOrGen;
    }

    const atMs = now();
    targetPaginationEpoch += 1;
    inFlightTargetPageLoads.clear();
    const prevConn = connectionStore.getSnapshot();
    const effectiveGen = Math.max(latestRouteGeneration, prevConn.route_generation);

    const baseState = incomingFrameOrGen && typeof incomingFrameOrGen === "object" && incomingFrameOrGen.state
      ? incomingFrameOrGen.state
      : lastRawPayload?.state;
    const staleBridgeState = markBridgeStateJobsStale(baseState, "disconnected", atMs);
    lastRawPayload = {
      ...(lastRawPayload ?? {}),
      ...(incomingFrameOrGen && typeof incomingFrameOrGen === "object" ? incomingFrameOrGen : {}),
      connected: false,
      connecting: false,
      stale: true,
      route_generation: effectiveGen,
      state: staleBridgeState,
    };

    const nextConn = projectBridgeStateToConnectionSnapshot(lastRawPayload, prevConn);
    connectionStore.setSnapshot(nextConn);

    const nextActivity = projectBridgeStateToActivitySnapshot(
      lastRawPayload,
      activityStore.getSnapshot(),
      { authoritativeReset: false, terminalJobCache },
    );
    activityStore.setSnapshot(nextActivity);

    if (incomingFrameOrGen && typeof incomingFrameOrGen === "object") {
      syncPendingMirrorFromPayload(incomingFrameOrGen, false);
    }
    for (const [id, rec] of pendingMirror.entries()) {
      const s = rec.status.status;
      if (s === "dispatched" || s === "pending" || s === "queued") {
        pendingMirror.set(
          id,
          Object.freeze({
            ...rec,
            status: Object.freeze({ status: "unknown_awaiting_reconcile", reason }),
            updated_at_ms: atMs,
          }),
        );
      }
    }

    syncActionsStore();
    recomputeViewAndInspector();
    return true;
  }

  /**
   * Apply a snapshot from `background.js` / Native Messaging, validating
   * `(worker_incarnation_id, route_generation, revision)` on every frame and
   * reserving `authoritativeReset` exclusively for explicit `panel_handshake`
   * on initial connect or a new `worker_incarnation_id`.
   */
  async function applyFullSnapshot(payload, { isHandshake = payload?.type === "panel_handshake" } = {}) {
    if (!payload || typeof payload !== "object") return false;
    const prevRouteGen = latestRouteGeneration;
    const order = acceptFrameOrder(payload, { isHandshake: Boolean(isHandshake) });
    if (!order.accepted) {
      return false;
    }

    const { authoritativeReset } = order;
    const routeGenAdvanced = prevRouteGen > 0 && latestRouteGeneration > prevRouteGen;
    if (isHandshake) {
      reconnectAttempt = 0;
      clearReconnectTimer();
    }

    lastRawPayload = payload;
    const state = payload.state && typeof payload.state === "object" ? payload.state : {};

    let hasAuthoritativeLibraryWorks = false;
    if (state.library && typeof state.library === "object") {
      libraryReadOnly = Boolean(state.library.read_only);
      if (typeof state.library.search_readiness === "string") {
        searchReadiness = state.library.search_readiness;
      }
      if (Array.isArray(state.library.works)) {
        hasAuthoritativeLibraryWorks = true;
        rawWorks = state.library.works.map(normalizeWorkEntry).filter(Boolean);
        if (!selectedRowId && rawWorks.length > 0) {
          selectedRowId = rawWorks[0].row_id;
        }
        if (latestUndo && !workMatchesConfirmedVersion(latestUndo.work_id, latestUndo.confirmed_version)) {
          latestUndo = null;
        }
      }
    }

    const prevConn = connectionStore.getSnapshot();
    const nextConn = projectBridgeStateToConnectionSnapshot(payload, prevConn);
    connectionStore.setSnapshot(nextConn);

    const reconnectedFromOffline =
      !authoritativeReset
      && nextConn.phase === "connected"
      && (
        prevConn.phase === "offline"
        || prevConn.phase === "reconnecting"
        || prevConn.phase === "daemon_unavailable"
        || prevConn.phase === "unauthorized"
      );
    const resetTargetPagination = Boolean(
      authoritativeReset
      || reconnectedFromOffline
      || (routeGenAdvanced && nextConn.phase === "connected"),
    );
    if (resetTargetPagination) {
      targetPaginationEpoch += 1;
      inFlightTargetPageLoads.clear();
    }

    const nextActivity = projectBridgeStateToActivitySnapshot(
      payload,
      activityStore.getSnapshot(),
      { authoritativeReset, resetTargetPagination, terminalJobCache },
    );
    activityStore.setSnapshot(nextActivity);

    // Sync in-memory pending & settled receipts strictly from background authoritative state.
    syncPendingMirrorFromPayload(payload, authoritativeReset, { hasAuthoritativeLibraryWorks });

    syncActionsStore();
    recomputeViewAndInspector();
    metaStore.updateSnapshot((prev) => Object.freeze({ ...prev, lastResyncAtMs: now() }));
    return true;
  }

  async function sendRuntimeMessage(message) {
    if (typeof api?.runtime?.sendMessage !== "function") return null;
    try {
      return await api.runtime.sendMessage(message);
    } catch {
      return null;
    }
  }

  /**
   * Request a full authoritative snapshot from `background.js` and reconcile all
   * persisted pending receipts by their original `command_id` (zero duplicate dispatch!).
   */
  async function resync({ reconnect = true } = {}) {
    if (!panelPort && !destroyed) {
      connectSyncPort();
    }
    const reply = await sendRuntimeMessage({
      type: "panel_resync",
      reconnect,
    });

    if (reply && reply.ok === true) {
      await applyFullSnapshot(reply, { isHandshake: reply.type === "panel_handshake" || currentIncarnationId === null });
      return reply;
    }

    // Fallback for minimal fixtures that only answer `bridge_snapshot` (e.g. layout fixtures).
    const fallback = await sendRuntimeMessage({ type: "bridge_snapshot" });
    if (fallback && typeof fallback === "object") {
      await applyFullSnapshot(
        {
          type: "panel_handshake",
          ok: true,
          connected: Boolean(fallback.connected),
          connecting: Boolean(fallback.connecting),
          stale: !Boolean(fallback.connected) || fallback.state?.host_connected === false,
          state: fallback.state ?? { host_connected: false, nodes: [], preferences: {}, jobs: [] },
          capture_batches: fallback.capture_batches ?? [],
          relay_imports: fallback.relay_imports ?? [],
          unconfirmed: fallback.unconfirmed ?? [],
        },
        { isHandshake: currentIncarnationId === null },
      );
      return fallback;
    }

    await markDisconnected("panel_resync_failed");
    return null;
  }

  /**
   * Reload latest authoritative host state after an OCC version conflict and
   * dismiss superseded conflict receipt(s) once the fresh snapshot has landed.
   */
  async function reloadConflict(workId = null, commandId = null) {
    const reply = await resync({ reconnect: true });
    if (reply && (reply.ok === true || reply.connected === true)) {
      const dismissedIds = [];
      for (const [id, rec] of settledReceipts.entries()) {
        if (rec.status?.status !== "failed") continue;
        const code = rec.status.error?.code;
        if (code !== "conflict" && code !== "version_changed") continue;
        const matchesCommand = typeof commandId === "string" && commandId.length > 0 && id === commandId;
        const matchesWork = typeof workId === "string" && workId.length > 0 && rec.target_entity_id === workId;
        const matchesAny = !commandId && !workId;
        if (matchesCommand || matchesWork || matchesAny) {
          dismissedIds.push(id);
        }
      }
      if (dismissedIds.length > 0) {
        for (const id of dismissedIds) {
          settledReceipts.delete(id);
          await sendRuntimeMessage({ type: "panel_dismiss_receipt", command_id: id });
        }
        syncActionsStore();
      }
    }
    return reply;
  }

  /**
   * Submit a capability-gated UI command to `background.js`, which is the SOLE
   * authoritative writer of `chrome.storage.local`. Popup & SidePanel NEVER write
   * directly to `chrome.storage.local`.
   */
  async function dispatchPanelCommand({
    commandId = createCommandId(),
    category = "work_write",
    actionKey,
    targetEntityId,
    targetKey = null,
    bindingId = null,
    expectedVersion = null,
    previousRating100 = null,
    params = {},
    activeFilterMayExclude = false,
    idempotentReconcilable = true,
    nativeAction,
    nodeId = null,
    workspaceId = null,
    namespace = null,
    runCommandId = null,
  }) {
    const isJobAction = category === "task_control" || (typeof actionKey === "string" && actionKey.startsWith("job."));
    const resolvedRunCommandId = runCommandId ?? (isJobAction ? targetEntityId : null);
    const resolvedTargetKey = targetKey
      ?? (isJobAction && nodeId && resolvedRunCommandId
        ? formatJobTargetKey(nodeId, resolvedRunCommandId)
        : targetEntityId);

    // Local in-memory dedup guard ONLY for already-sent/settled or currently-in-flight commands.
    // Cold-start "prepared" entries (never sent to Native Messaging) are NOT falsely deduplicated!
    if (inFlightLocalCommandIds.has(commandId)) {
      const existing = pendingMirror.get(commandId) ?? null;
      return { ok: true, deduplicated: true, command_id: commandId, record: existing };
    }
    const existingSettled = settledReceipts.get(commandId);
    if (existingSettled) {
      return {
        ok: existingSettled.status.status === "succeeded",
        deduplicated: true,
        command_id: commandId,
        record: existingSettled,
      };
    }
    const existingPending = pendingMirror.get(commandId);
    if (
      existingPending &&
      (existingPending.status.status === "dispatched" ||
        existingPending.status.status === "unknown_awaiting_reconcile" ||
        existingPending.status.status === "pending")
    ) {
      return { ok: true, deduplicated: true, command_id: commandId, record: existingPending };
    }
    const existingTarget = journal.findActiveByTarget(resolvedTargetKey);
    if (existingTarget && existingTarget.command_id !== commandId) {
      return {
        ok: false,
        deduplicated: true,
        command_id: existingTarget.command_id,
        record: existingTarget,
      };
    }

    const submittedAt = now();
    const normalizedVersion = expectedVersion != null ? normalizeVersionFrontier(expectedVersion) : null;
    const optimisticRecord = sanitizePersistedReceipt({
      command_id: commandId,
      category,
      action_key: actionKey,
      target_entity_id: targetEntityId,
      target_key: resolvedTargetKey,
      node_id: nodeId ?? (isJobAction ? null : connectionStore.getSnapshot().node_id),
      workspace_id: workspaceId ?? connectionStore.getSnapshot().workspace_id,
      namespace: namespace ?? (isJobAction ? "import" : null),
      run_command_id: resolvedRunCommandId,
      frozen: {
        target_entity_id: targetEntityId,
        target_key: resolvedTargetKey,
        binding_id: bindingId,
        expected_version: normalizedVersion,
        params,
        previous_rating100: previousRating100,
        active_filter_may_exclude: activeFilterMayExclude,
      },
      idempotent_reconcilable: idempotentReconcilable,
      status: { status: "prepared" },
      submitted_at_ms: submittedAt,
      updated_at_ms: submittedAt,
    });

    inFlightLocalCommandIds.add(commandId);
    if (optimisticRecord) {
      pendingMirror.set(commandId, optimisticRecord);
      syncActionsStore();
      recomputeViewAndInspector();
    }

    let reply;
    try {
      reply = await sendRuntimeMessage({
        type: "panel_command",
        command_id: commandId,
        category,
        action_key: actionKey,
        target_entity_id: targetEntityId,
        target_key: resolvedTargetKey,
        node_id: optimisticRecord?.node_id ?? nodeId,
        workspace_id: optimisticRecord?.workspace_id ?? workspaceId,
        namespace: optimisticRecord?.namespace ?? namespace,
        run_command_id: resolvedRunCommandId,
        frozen: optimisticRecord?.frozen ?? {
          target_entity_id: targetEntityId,
          target_key: resolvedTargetKey,
          binding_id: bindingId,
          expected_version: normalizedVersion,
          params,
          previous_rating100: previousRating100,
          active_filter_may_exclude: activeFilterMayExclude,
        },
        idempotent_reconcilable: idempotentReconcilable,
        submitted_at_ms: submittedAt,
        native_action: nativeAction,
      });
    } finally {
      inFlightLocalCommandIds.delete(commandId);
    }

    if (reply?.deduplicated === true) {
      if (reply.record) {
        const sanitized = sanitizePersistedReceipt(reply.record);
        if (sanitized) pendingMirror.set(sanitized.command_id, sanitized);
      }
      syncActionsStore();
      recomputeViewAndInspector();
      return {
        ok: Boolean(reply.ok),
        deduplicated: true,
        command_id: reply.command_id ?? commandId,
        record: reply.record ?? pendingMirror.get(commandId) ?? optimisticRecord,
        ...(reply.error ? { error: reply.error } : {}),
      };
    }

    if (!reply || reply.status === "unknown_awaiting_reconcile" || reply.result?.type === "unconfirmed") {
      const reason = reply?.reason ?? reply?.result?.code ?? "transport_disconnected";
      const updated = sanitizePersistedReceipt(
        reply?.record ?? {
          ...(optimisticRecord ?? {}),
          command_id: commandId,
          category,
          action_key: actionKey,
          target_entity_id: targetEntityId,
          status: { status: "unknown_awaiting_reconcile", reason },
          updated_at_ms: now(),
        },
      );
      if (updated) {
        pendingMirror.set(commandId, updated);
      }
      if (reply?.snapshot) {
        await applyFullSnapshot(reply.snapshot, { isHandshake: false });
      } else {
        syncActionsStore();
        recomputeViewAndInspector();
      }
      return { ok: false, uncertain: true, command_id: commandId, reason, record: updated };
    }

    if (reply.status === "succeeded" && reply.receipt) {
      pendingMirror.delete(commandId);
      const settled = settleCommandRecord(commandId, { status: "succeeded", receipt: reply.receipt }, reply.record ?? optimisticRecord);
      if (reply.snapshot) {
        await applyFullSnapshot(reply.snapshot, { isHandshake: false });
      } else {
        syncActionsStore();
        recomputeViewAndInspector();
      }
      return { ok: true, command_id: commandId, record: settled };
    }

    if (reply.status === "failed" && reply.error) {
      pendingMirror.delete(commandId);
      if (TRANSPORT_UNCERTAIN_CODES.has(reply.error.code) && reply.record?.status?.status === "unknown_awaiting_reconcile") {
        const updated = sanitizePersistedReceipt(reply.record);
        if (updated) pendingMirror.set(commandId, updated);
        syncActionsStore();
        recomputeViewAndInspector();
        return { ok: false, uncertain: true, command_id: commandId, error: reply.error, record: updated };
      }
      const settled = settleCommandRecord(commandId, { status: "failed", error: reply.error }, reply.record ?? optimisticRecord);
      if (reply.snapshot) {
        await applyFullSnapshot(reply.snapshot, { isHandshake: false });
      } else {
        syncActionsStore();
        recomputeViewAndInspector();
      }
      return { ok: false, command_id: commandId, error: reply.error, record: settled };
    }

    if (reply.result?.type === "job_updated" && reply.result.job) {
      pendingMirror.delete(commandId);
      const settled = settleCommandRecord(
        commandId,
        {
          status: "succeeded",
          receipt: { command_id: commandId, detail: reply.result.job },
        },
        optimisticRecord,
      );
      syncActionsStore();
      recomputeViewAndInspector();
      return { ok: true, command_id: commandId, record: settled };
    }

    const unknownCode = reply.result?.code ?? "receipt_unconfirmed";
    const updated = sanitizePersistedReceipt({
      ...(optimisticRecord ?? {}),
      command_id: commandId,
      category,
      action_key: actionKey,
      target_entity_id: targetEntityId,
      status: { status: "unknown_awaiting_reconcile", reason: unknownCode },
      updated_at_ms: now(),
    });
    if (updated) pendingMirror.set(commandId, updated);
    syncActionsStore();
    recomputeViewAndInspector();
    return { ok: false, uncertain: true, command_id: commandId, reason: unknownCode, record: updated };
  }

  function findWorkContext(workId, preferredRowId = null) {
    if (typeof preferredRowId === "string" && preferredRowId.length > 0) {
      const preferredEntry = rawWorks.find((entry) => entry.row_id === preferredRowId);
      if (preferredEntry) {
        if (preferredEntry.work_id === workId) {
          return {
            entry: preferredEntry,
            rating100: preferredEntry.rating100,
            expectedVersion: preferredEntry.expected_version,
            locked: preferredEntry.locked_fields.includes("rating100"),
          };
        }
        const preferredCand = preferredEntry.candidates.find((c) => c.work_id === workId);
        if (preferredCand) {
          return {
            entry: preferredEntry,
            rating100: preferredCand.rating100,
            expectedVersion: preferredCand.expected_version ?? preferredEntry.expected_version,
            locked: preferredEntry.locked_fields.includes("rating100"),
          };
        }
      }
    }
    for (const entry of rawWorks) {
      if (entry.work_id === workId) {
        return {
          entry,
          rating100: entry.rating100,
          expectedVersion: entry.expected_version,
          locked: entry.locked_fields.includes("rating100"),
        };
      }
      const cand = entry.candidates.find((c) => c.work_id === workId);
      if (cand) {
        return {
          entry,
          rating100: cand.rating100,
          expectedVersion: cand.expected_version ?? entry.expected_version,
          locked: entry.locked_fields.includes("rating100"),
        };
      }
    }
    return { entry: null, rating100: null, expectedVersion: null, locked: false };
  }

  async function rateWork(workId, stars, expectedVersion = undefined, options = {}) {
    if (!workId || !Number.isInteger(stars) || stars < 1 || stars > 5) {
      return { ok: false, error: "invalid_rating" };
    }
    const caps = describeHostCapabilities(connectionStore.getSnapshot(), { readOnly: libraryReadOnly });
    if (!caps.canWriteRating) {
      return { ok: false, error: "capability_disabled", reason: caps.writeDisabledReason };
    }
    const opts = options && typeof options === "object" ? options : {};
    const ctx = findWorkContext(workId, opts.rowId ?? null);
    if (ctx.locked) {
      return { ok: false, error: "locked", reason: "Rating field is locked" };
    }
    const rating100 = stars * 20;
    const version =
      expectedVersion !== undefined && expectedVersion !== null
        ? expectedVersion
        : (Object.hasOwn(opts, "expectedVersion") && opts.expectedVersion !== undefined
          ? opts.expectedVersion
          : (ctx.expectedVersion ?? null));
    const previousRating100 =
      Object.hasOwn(opts, "previousRating100") && opts.previousRating100 !== undefined
        ? opts.previousRating100
        : ctx.rating100;
    const filterMayExclude = activeRatingFilter === "unrated" || (activeRatingFilter === "min_4_stars" && rating100 < 80);

    return dispatchPanelCommand({
      ...(opts.commandId ? { commandId: opts.commandId } : {}),
      category: "work_write",
      actionKey: "work.rate",
      targetEntityId: workId,
      expectedVersion: version,
      previousRating100,
      params: { kind: "stars", stars, rating100 },
      activeFilterMayExclude: filterMayExclude,
      idempotentReconcilable: true,
      nativeAction: {
        kind: "set_work_rating",
        work_id: workId,
        rating100,
        expected_version: version != null ? normalizeVersionFrontier(version) : null,
      },
    });
  }

  async function clearWorkRating(workId, expectedVersion = undefined, options = {}) {
    if (!workId) return { ok: false, error: "invalid_work" };
    const caps = describeHostCapabilities(connectionStore.getSnapshot(), { readOnly: libraryReadOnly });
    if (!caps.canWriteRating) {
      return { ok: false, error: "capability_disabled", reason: caps.writeDisabledReason };
    }
    const opts = options && typeof options === "object" ? options : {};
    const ctx = findWorkContext(workId, opts.rowId ?? null);
    if (ctx.locked) {
      return { ok: false, error: "locked", reason: "Rating field is locked" };
    }
    const version =
      expectedVersion !== undefined && expectedVersion !== null
        ? expectedVersion
        : (Object.hasOwn(opts, "expectedVersion") && opts.expectedVersion !== undefined
          ? opts.expectedVersion
          : (ctx.expectedVersion ?? null));
    const previousRating100 =
      Object.hasOwn(opts, "previousRating100") && opts.previousRating100 !== undefined
        ? opts.previousRating100
        : ctx.rating100;
    const filterMayExclude = activeRatingFilter === "rated" || activeRatingFilter === "min_4_stars";

    return dispatchPanelCommand({
      ...(opts.commandId ? { commandId: opts.commandId } : {}),
      category: "work_write",
      actionKey: "work.clearRating",
      targetEntityId: workId,
      expectedVersion: version,
      previousRating100,
      params: { kind: "clear" },
      activeFilterMayExclude: filterMayExclude,
      idempotentReconcilable: true,
      nativeAction: {
        kind: "clear_work_rating",
        work_id: workId,
        expected_version: version != null ? normalizeVersionFrontier(version) : null,
      },
    });
  }

  async function undoRating(undoToken, { newCommandId } = {}) {
    if (!undoToken || typeof undoToken.work_id !== "string") {
      return { ok: false, error: "invalid_undo_token" };
    }
    const caps = describeHostCapabilities(connectionStore.getSnapshot(), { readOnly: libraryReadOnly });
    if (!caps.canWriteRating) {
      return { ok: false, error: "capability_disabled", reason: caps.writeDisabledReason };
    }
    const confirmedVersion = normalizeVersionFrontier(undoToken.confirmed_version);
    const restoreRating = undoToken.restore_rating100 === undefined ? null : undoToken.restore_rating100;
    const isClear = restoreRating === null;

    const result = await dispatchPanelCommand({
      commandId: newCommandId ?? createCommandId(),
      category: "work_write",
      actionKey: "work.undoRating",
      targetEntityId: undoToken.work_id,
      expectedVersion: confirmedVersion,
      previousRating100: null,
      params: isClear
        ? { kind: "clear", original_command_id: undoToken.original_command_id }
        : { kind: "exact", rating100: restoreRating, original_command_id: undoToken.original_command_id },
      idempotentReconcilable: true,
      nativeAction: isClear
        ? {
          kind: "clear_work_rating",
          work_id: undoToken.work_id,
          expected_version: confirmedVersion,
          undo_of_command_id: undoToken.original_command_id,
        }
        : {
          kind: "set_work_rating",
          work_id: undoToken.work_id,
          rating100: restoreRating,
          expected_version: confirmedVersion,
          undo_of_command_id: undoToken.original_command_id,
        },
    });
    if (result.ok) {
      latestUndo = null;
      syncActionsStore();
    }
    return result;
  }

  function setRatingFilter(nextFilter) {
    if (!VALID_RATING_FILTERS.has(nextFilter)) return;
    activeRatingFilter = nextFilter;
    viewGeneration += 1;
    recomputeViewAndInspector();
  }

  function openBatchWorks(workIds, _fileIds = [], batch = null) {
    batchFilterWorkIds = [...new Set((workIds ?? []).filter((id) => typeof id === "string" && id.length > 0))];
    batchFilterRunCommandId = batch?.run_command_id ?? "batch";
    activeRatingFilter = "all";
    viewGeneration += 1;
    recomputeViewAndInspector();
    if (typeof onOpenLibraryTab === "function") {
      onOpenLibraryTab(batchFilterWorkIds, batch);
    }
  }

  function clearBatchFilter() {
    batchFilterWorkIds = null;
    batchFilterRunCommandId = null;
    viewGeneration += 1;
    recomputeViewAndInspector();
  }

  async function handleViewIntent(intent) {
    if (!intent || typeof intent !== "object") return;
    switch (intent.kind) {
      case "select":
        selectedRowId = intent.row_id ?? null;
        inspectorGeneration += 1;
        recomputeViewAndInspector();
        break;
      case "set_layout":
        if (intent.layout === "list" || intent.layout === "gallery") {
          viewLayout = intent.layout;
          recomputeViewAndInspector();
        }
        break;
      case "enter_search": {
        const caps = describeHostCapabilities(connectionStore.getSnapshot(), { readOnly: libraryReadOnly });
        if (!caps.canQueryLibrary) return;
        searchState = Object.freeze({
          ...searchState,
          is_active: true,
          input_expanded: true,
          restore_context: searchState.restore_context ?? Object.freeze({
            path: Object.freeze([]),
            query_override: null,
            selection: selectedRowId,
            anchor: selectedRowId ? Object.freeze({ row_id: selectedRowId }) : null,
            layout: viewLayout,
          }),
        });
        recomputeViewAndInspector();
        break;
      }
      case "update_search_text":
        searchState = Object.freeze({
          ...searchState,
          is_active: true,
          query_text: String(intent.text ?? ""),
        });
        recomputeViewAndInspector();
        break;
      case "submit_search": {
        const caps = describeHostCapabilities(connectionStore.getSnapshot(), { readOnly: libraryReadOnly });
        viewGeneration += 1;
        recomputeViewAndInspector();
        if (!caps.canQueryLibrary) {
          return { ok: false, error: "capability_disabled", reason: caps.libraryDisabledReason };
        }
        const resp = await sendRuntimeMessage({
          type: "panel_view_query",
          query_text: searchState.query_text,
          rating_filter: activeRatingFilter,
          batch_work_ids: batchFilterWorkIds,
        });
        if (resp?.ok && resp.snapshot) {
          await applyFullSnapshot(resp.snapshot, { isHandshake: false });
        }
        return resp;
      }
      case "collapse_search_input":
        searchState = Object.freeze({ ...searchState, input_expanded: false });
        recomputeViewAndInspector();
        break;
      case "exit_search": {
        const restore = searchState.restore_context;
        searchState = Object.freeze({
          is_active: false,
          input_expanded: false,
          query_text: "",
          readiness: searchReadiness,
          restore_context: null,
        });
        if (restore) {
          selectedRowId = restore.selection ?? selectedRowId;
          viewLayout = restore.layout ?? viewLayout;
        }
        viewGeneration += 1;
        recomputeViewAndInspector();
        break;
      }
      case "apply_refresh":
        await resync({ reconnect: true });
        break;
      default:
        break;
    }
  }

  async function handleInspectorIntent(intent) {
    if (!intent || typeof intent !== "object") return;
    switch (intent.kind) {
      case "select":
        selectedRowId = intent.target?.row_id ?? null;
        inspectorGeneration += 1;
        recomputeViewAndInspector();
        break;
      case "clear":
        selectedRowId = null;
        inspectorGeneration += 1;
        recomputeViewAndInspector();
        break;
      case "select_disambiguated_work":
        if (selectedRowId && typeof intent.work_id === "string") {
          chosenWorkByRow.set(selectedRowId, intent.work_id);
          inspectorGeneration += 1;
          recomputeViewAndInspector();
        }
        break;
      case "prepare_write_action": {
        const snap = inspectorStore.getSnapshot();
        const workId = snap.target?.work_id ?? null;
        const version = snap.detail?.expected_version ?? null;
        const writeOpts = {
          ...(snap.target?.row_id ? { rowId: snap.target.row_id } : {}),
          ...(snap.detail && Object.hasOwn(snap.detail, "rating100") && snap.detail.rating100 !== undefined
            ? { previousRating100: snap.detail.rating100 }
            : {}),
        };
        if (!workId) return;
        if (intent.action_key === "work.rate" && intent.params?.stars) {
          await rateWork(workId, intent.params.stars, version, writeOpts);
        } else if (intent.action_key === "work.clearRating") {
          await clearWorkRating(workId, version, writeOpts);
        }
        break;
      }
      case "work_rating_updated":
        applyConfirmedWorkRatingLocally(
          intent.work_id,
          intent.new_rating100 ?? null,
          intent.new_version ?? null,
        );
        break;
      default:
        break;
    }
  }

  async function handleActionIntent(intent) {
    if (!intent || typeof intent !== "object") return;
    switch (intent.kind) {
      case "rate_work": {
        const rateOpts = {
          commandId: intent.command_id,
          ...(Object.hasOwn(intent, "previous_rating100") && intent.previous_rating100 !== undefined
            ? { previousRating100: intent.previous_rating100 }
            : {}),
        };
        if (intent.input?.kind === "clear") {
          await clearWorkRating(intent.work_id, intent.expected_version, rateOpts);
        } else if (intent.input?.kind === "stars") {
          await rateWork(intent.work_id, intent.input.stars, intent.expected_version, rateOpts);
        }
        break;
      }
      case "dispatch_undo":
        await undoRating(intent.undo_token, { newCommandId: intent.new_command_id });
        break;
      case "reconcile_pending":
        await resync({ reconnect: true });
        break;
      case "dismiss_settled":
        if (typeof intent.command_id === "string") {
          settledReceipts.delete(intent.command_id);
          await sendRuntimeMessage({ type: "panel_dismiss_receipt", command_id: intent.command_id });
          syncActionsStore();
        }
        break;
      default:
        break;
    }
  }

  function resolveJobFromIntent(current, intent) {
    const runCommandId = typeof intent?.run_command_id === "string" ? intent.run_command_id : "";
    if (!runCommandId) {
      return {
        ok: false,
        error: Object.freeze({
          code: "invalid_argument",
          message: "Missing run_command_id for job intent",
          retryable: false,
        }),
      };
    }

    const explicitNodeId = typeof intent.node_id === "string" && intent.node_id ? intent.node_id : null;
    const explicitWorkspaceId = typeof intent.workspace_id === "string" && intent.workspace_id ? intent.workspace_id : null;
    const explicitNamespace = typeof intent.namespace === "string" && intent.namespace ? intent.namespace : null;

    if (explicitNodeId) {
      const exact = current.jobs.find(
        (j) =>
          j.run_command_id === runCommandId &&
          j.node_id === explicitNodeId &&
          (!explicitWorkspaceId || j.workspace_id === explicitWorkspaceId) &&
          (!explicitNamespace || j.namespace === explicitNamespace),
      ) ?? current.jobs.find((j) => j.run_command_id === runCommandId && j.node_id === explicitNodeId);
      if (exact) {
        return {
          ok: true,
          matchedRow: exact,
          job: {
            node_id: exact.node_id,
            workspace_id: explicitWorkspaceId ?? exact.workspace_id,
            namespace: explicitNamespace ?? exact.namespace,
            run_command_id: exact.run_command_id,
          },
        };
      }
      return {
        ok: true,
        matchedRow: null,
        job: {
          node_id: explicitNodeId,
          workspace_id: explicitWorkspaceId ?? current.workspace_id,
          namespace: explicitNamespace ?? "import",
          run_command_id: runCommandId,
        },
      };
    }

    // Untargeted control request (omitted node_id): REJECT if >1 node reports this run_command_id!
    const matches = current.jobs.filter((j) => j.run_command_id === runCommandId);
    const matchingNodes = new Set(matches.map((j) => j.node_id));
    if (matchingNodes.size > 1) {
      return {
        ok: false,
        error: Object.freeze({
          code: "ambiguous_job_target",
          message: `Ambiguous job target for ${runCommandId}: reported by multiple nodes (${[...matchingNodes].join(", ")}); specify node_id explicitly`,
          retryable: false,
        }),
      };
    }
    if (matches.length === 1) {
      const only = matches[0];
      return {
        ok: true,
        matchedRow: only,
        job: {
          node_id: only.node_id,
          workspace_id: explicitWorkspaceId ?? only.workspace_id,
          namespace: explicitNamespace ?? only.namespace,
          run_command_id: only.run_command_id,
        },
      };
    }
    return {
      ok: false,
      error: Object.freeze({
        code: "not_found",
        message: `Job ${runCommandId} not found in current activity snapshot`,
        retryable: false,
      }),
    };
  }

  async function executeJobControlAction(jobAction, targetSpec) {
    const current = activityStore.getSnapshot();
    const caps = describeHostCapabilities(connectionStore.getSnapshot(), { readOnly: libraryReadOnly });
    if (!caps.canControlJobs) {
      return { ok: false, error: "capability_disabled", reason: caps.controlDisabledReason };
    }
    const resolved = resolveJobFromIntent(current, targetSpec);
    if (!resolved.ok) {
      activityStore.setSnapshot(Object.freeze({ ...current, last_error: resolved.error }));
      return { ok: false, error: resolved.error };
    }
    const targetJob = resolved.job;
    if (resolved.matchedRow) {
      if (jobAction === "pause" && !resolved.matchedRow.supports_pause) {
        return {
          ok: false,
          error: "capability_disabled",
          reason: "Pause is not supported for this job",
        };
      }
      if (jobAction === "resume" && !resolved.matchedRow.supports_resume) {
        return {
          ok: false,
          error: "capability_disabled",
          reason: "Resume is not supported for this job",
        };
      }
      if (jobAction === "cancel" && !resolved.matchedRow.supports_cancel) {
        return {
          ok: false,
          error: "capability_disabled",
          reason: "Cancel is not supported for this job",
        };
      }
      if (jobAction === "retry" && !resolved.matchedRow.supports_retry) {
        return {
          ok: false,
          error: "capability_disabled",
          reason: "Retry is not supported for this job",
        };
      }
    }
    return dispatchPanelCommand({
      ...(typeof targetSpec?.command_id === "string" && targetSpec.command_id ? { commandId: targetSpec.command_id } : {}),
      category: "task_control",
      actionKey: `job.${jobAction}`,
      targetEntityId: targetJob.run_command_id,
      targetKey: formatJobTargetKey(targetJob.node_id, targetJob.run_command_id),
      nodeId: targetJob.node_id,
      workspaceId: targetJob.workspace_id,
      namespace: targetJob.namespace,
      runCommandId: targetJob.run_command_id,
      params: {
        job_action: jobAction,
        job_identity: targetJob,
      },
      idempotentReconcilable: true,
      nativeAction: {
        kind: "job_action",
        node_id: targetJob.node_id,
        command_id: targetJob.run_command_id,
        job_action: jobAction,
      },
    });
  }

  async function controlJob(jobAction, jobIdentity, { commandId } = {}) {
    if (!["pause", "resume", "cancel", "retry"].includes(jobAction)) {
      return { ok: false, error: { code: "invalid_argument", message: `Unsupported job action "${jobAction}"`, retryable: false } };
    }
    return executeJobControlAction(jobAction, {
      ...(typeof jobIdentity === "string" ? { run_command_id: jobIdentity } : (jobIdentity ?? {})),
      ...(commandId ? { command_id: commandId } : {}),
    });
  }

  async function handleActivityIntent(intent) {
    if (!intent || typeof intent !== "object") return { ok: false, error: "invalid_intent" };
    const current = activityStore.getSnapshot();
    switch (intent.kind) {
      case "load_jobs":
        return resync({ reconnect: true });
      case "set_job_expanded": {
        const hasNode = typeof intent.node_id === "string" && intent.node_id.length > 0;
        const hasWorkspace = typeof intent.workspace_id === "string" && intent.workspace_id.length > 0;
        const hasNamespace = typeof intent.namespace === "string" && intent.namespace.length > 0;
        const nextJobs = current.jobs.map((job) => {
          const idMatches = job.run_command_id === intent.run_command_id
            && (!hasNode || job.node_id === intent.node_id)
            && (!hasWorkspace || job.workspace_id === intent.workspace_id)
            && (!hasNamespace || job.namespace === intent.namespace);
          return idMatches
            ? copyJobMeta(job, Object.freeze({ ...job, expanded: Boolean(intent.expanded) }))
            : job;
        });
        activityStore.setSnapshot(Object.freeze({ ...current, jobs: Object.freeze(nextJobs) }));
        return { ok: true };
      }
      case "load_more_targets": {
        const resolved = resolveJobFromIntent(current, intent);
        if (!resolved.ok) {
          activityStore.setSnapshot(Object.freeze({ ...current, last_error: resolved.error }));
          return { ok: false, error: resolved.error };
        }
        if (!resolved.matchedRow) {
          const error = Object.freeze({
            code: "not_found",
            message: `Job ${resolved.job.run_command_id} not found on node ${resolved.job.node_id}`,
            retryable: false,
          });
          activityStore.setSnapshot(Object.freeze({ ...current, last_error: error }));
          return { ok: false, error };
        }
        const row = resolved.matchedRow;
        const targetJob = resolved.job;
        if (!row.has_more_targets) {
          return {
            ok: true,
            node_id: targetJob.node_id,
            run_command_id: targetJob.run_command_id,
            targets: [],
            has_more_targets: false,
            next_target_cursor: null,
            total_loaded: Object.keys(row.targets ?? {}).length,
          };
        }

        const rawCursor = intent.cursor !== undefined ? intent.cursor : row.next_target_cursor;
        const cursor = rawCursor === null || rawCursor === undefined || rawCursor === ""
          ? null
          : rawCursor;
        if (cursor !== null && !isValidTargetKeyCursor(cursor)) {
          const error = Object.freeze({
            code: "invalid_argument",
            message: "Invalid next_target_cursor: expected 64-char lowercase hex target key",
            retryable: false,
          });
          activityStore.setSnapshot(Object.freeze({ ...current, last_error: error }));
          return { ok: false, error };
        }

        let limit = null;
        if (intent.limit !== undefined && intent.limit !== null) {
          if (!Number.isSafeInteger(intent.limit) || intent.limit < 1 || intent.limit > MAX_BRIDGE_JOB_TARGETS) {
            const error = Object.freeze({
              code: "invalid_argument",
              message: `Invalid target page limit: expected integer 1..=${MAX_BRIDGE_JOB_TARGETS}`,
              retryable: false,
            });
            activityStore.setSnapshot(Object.freeze({ ...current, last_error: error }));
            return { ok: false, error };
          }
          limit = intent.limit;
        }

        if (connectionStore.getSnapshot().phase !== "connected") {
          const error = Object.freeze({
            code: "unavailable",
            message: "Disconnected from Trove native host",
            retryable: true,
          });
          return { ok: false, error };
        }

        const dedupKey = `${targetJob.node_id}\0${targetJob.run_command_id}\0${cursor ?? ""}`;
        const existingInFlight = inFlightTargetPageLoads.get(dedupKey);
        if (existingInFlight) {
          return existingInFlight.then((res) => ({ ...res, deduplicated: true }));
        }

        const startEpoch = targetPaginationEpoch;
        const startAttempt = row.progress.watermark.attempt;
        const startTargetsKnown = row.progress.targets_known;
        const identityKey = formatJobIdentityKey(targetJob);

        const fetchPromise = (async () => {
          const reply = await sendRuntimeMessage({
            type: "bridge_rpc",
            action: {
              kind: "load_job_targets",
              node_id: targetJob.node_id,
              command_id: targetJob.run_command_id,
              ...(cursor !== null ? { cursor } : {}),
              ...(limit !== null ? { limit } : {}),
            },
          });

          if (destroyed || targetPaginationEpoch !== startEpoch) {
            return {
              ok: false,
              stale: true,
              error: Object.freeze({
                code: "cancelled",
                message: "Target page invalidated by disconnect or reconnect",
                retryable: true,
              }),
            };
          }

          const result = reply?.result;
          if (!result || typeof result !== "object") {
            const error = Object.freeze({
              code: "unavailable",
              message: "Failed to load job targets from native host",
              retryable: true,
            });
            activityStore.setSnapshot(Object.freeze({ ...activityStore.getSnapshot(), last_error: error }));
            return { ok: false, error };
          }

          if (result.type === "error") {
            const code = typeof result.code === "string" ? result.code : "unavailable";
            const error = Object.freeze({
              code,
              message: typeof result.message === "string" && result.message
                ? result.message
                : `Failed to load job targets (${code})`,
              retryable: TRANSPORT_UNCERTAIN_CODES.has(code),
            });
            activityStore.setSnapshot(Object.freeze({ ...activityStore.getSnapshot(), last_error: error }));
            return { ok: false, error };
          }

          if (
            result.type !== "job_targets_page"
            || result.node_id !== targetJob.node_id
            || result.command_id !== targetJob.run_command_id
            || !Array.isArray(result.targets)
            || result.targets.length > MAX_BRIDGE_JOB_TARGETS
            || typeof result.has_more_targets !== "boolean"
          ) {
            const error = Object.freeze({
              code: "invalid_response",
              message: "Invalid job_targets_page response from native host",
              retryable: false,
            });
            activityStore.setSnapshot(Object.freeze({ ...activityStore.getSnapshot(), last_error: error }));
            return { ok: false, error };
          }

          let prevKey = cursor;
          for (const item of result.targets) {
            if (!item || typeof item !== "object" || !isValidTargetKeyCursor(item.target_key)) {
              const error = Object.freeze({
                code: "invalid_response",
                message: "Invalid target_key in job_targets_page response",
                retryable: false,
              });
              activityStore.setSnapshot(Object.freeze({ ...activityStore.getSnapshot(), last_error: error }));
              return { ok: false, error };
            }
            if (prevKey !== null && item.target_key <= prevKey) {
              const error = Object.freeze({
                code: "invalid_response",
                message: "Out-of-order or duplicate target_key in job_targets_page response",
                retryable: false,
              });
              activityStore.setSnapshot(Object.freeze({ ...activityStore.getSnapshot(), last_error: error }));
              return { ok: false, error };
            }
            prevKey = item.target_key;
          }

          const pageNextCursor = result.next_target_cursor ?? null;
          if (result.has_more_targets) {
            if (
              result.targets.length === 0
              || !isValidTargetKeyCursor(pageNextCursor)
              || pageNextCursor !== result.targets[result.targets.length - 1].target_key
            ) {
              const error = Object.freeze({
                code: "invalid_response",
                message: "Missing or inconsistent next_target_cursor in job_targets_page response",
                retryable: false,
              });
              activityStore.setSnapshot(Object.freeze({ ...activityStore.getSnapshot(), last_error: error }));
              return { ok: false, error };
            }
          } else if (pageNextCursor !== null) {
            const error = Object.freeze({
              code: "invalid_response",
              message: "Unexpected next_target_cursor on final job_targets_page response",
              retryable: false,
            });
            activityStore.setSnapshot(Object.freeze({ ...activityStore.getSnapshot(), last_error: error }));
            return { ok: false, error };
          }

          const latestSnapshot = activityStore.getSnapshot();
          const jobIdx = latestSnapshot.jobs.findIndex((j) => formatJobIdentityKey(j) === identityKey);
          if (jobIdx < 0) {
            return {
              ok: false,
              stale: true,
              error: Object.freeze({
                code: "not_found",
                message: `Job ${targetJob.run_command_id} no longer present`,
                retryable: false,
              }),
            };
          }
          const latestJob = latestSnapshot.jobs[jobIdx];
          if (latestJob.progress.watermark.attempt !== startAttempt) {
            return {
              ok: false,
              stale: true,
              error: Object.freeze({
                code: "stale_attempt",
                message: "Job attempt advanced while loading targets",
                retryable: true,
              }),
            };
          }

          const latestPagination = JOB_PAGINATION_STATES.get(latestJob) ?? null;
          const growthResetDuringFetch =
            latestJob.progress.targets_known > startTargetsKnown
            || (latestPagination !== null && latestPagination.cursor !== cursor);

          const { updatedJob, projectedPage } = mergeJobTargetsPage(latestJob, result.targets, {
            hasMoreTargets: growthResetDuringFetch ? true : result.has_more_targets,
            nextTargetCursor: growthResetDuringFetch ? null : pageNextCursor,
          });
          const nextJobs = latestSnapshot.jobs.slice();
          nextJobs[jobIdx] = updatedJob;
          activityStore.setSnapshot(
            Object.freeze({
              ...latestSnapshot,
              jobs: Object.freeze(nextJobs),
              last_error: null,
            }),
          );

          return {
            ok: true,
            node_id: targetJob.node_id,
            run_command_id: targetJob.run_command_id,
            targets: projectedPage,
            has_more_targets: updatedJob.has_more_targets,
            next_target_cursor: updatedJob.next_target_cursor,
            total_loaded: Object.keys(updatedJob.targets).length,
          };
        })();

        inFlightTargetPageLoads.set(dedupKey, fetchPromise);
        fetchPromise.finally(() => {
          if (inFlightTargetPageLoads.get(dedupKey) === fetchPromise) {
            inFlightTargetPageLoads.delete(dedupKey);
          }
        });
        return fetchPromise;
      }
      case "pause_job":
        return executeJobControlAction("pause", intent);
      case "resume_job":
        return executeJobControlAction("resume", intent);
      case "cancel_job":
        return executeJobControlAction("cancel", intent);
      case "open_view_this_batch": {
        const caps = describeHostCapabilities(connectionStore.getSnapshot(), { readOnly: libraryReadOnly });
        if (!caps.canViewJobResults) {
          return { ok: false, error: "capability_disabled", reason: caps.jobResultsDisabledReason };
        }
        const resolved = resolveJobFromIntent(current, intent);
        if (!resolved.ok) {
          activityStore.setSnapshot(Object.freeze({ ...current, last_error: resolved.error }));
          return { ok: false, error: resolved.error };
        }
        const targetJob = resolved.job;
        const rawJob = (lastRawPayload?.state?.jobs ?? []).find(
          (j) =>
            (j.run_command_id ?? j.command_id) === targetJob.run_command_id &&
            (!j.node_id || j.node_id === targetJob.node_id),
        );
        const inlineBatch = rawJob?.batch_summary ?? rawJob?.view_this_batch ?? null;
        if (inlineBatch) {
          const projected = projectBatchSummaryToViewThisBatch(inlineBatch, targetJob.run_command_id);
          activityStore.setSnapshot(Object.freeze({ ...current, view_this_batch: projected }));
          return { ok: true, batch: projected };
        }
        const reply = await sendRuntimeMessage({
          type: "bridge_rpc",
          action: {
            kind: "get_job_results",
            node_id: targetJob.node_id,
            command_id: targetJob.run_command_id,
          },
        });
        if (reply?.result?.batch_summary || reply?.result?.view_this_batch) {
          const projected = projectBatchSummaryToViewThisBatch(
            reply.result.batch_summary ?? reply.result.view_this_batch,
            targetJob.run_command_id,
          );
          activityStore.setSnapshot(Object.freeze({ ...activityStore.getSnapshot(), view_this_batch: projected }));
          return { ok: true, batch: projected };
        }
        return { ok: false, error: reply?.result ?? { code: "unavailable", message: "Batch results unavailable" } };
      }
      case "recheck_batch_local_visibility": {
        const caps = describeHostCapabilities(connectionStore.getSnapshot(), { readOnly: libraryReadOnly });
        if (!caps.canViewJobResults) {
          return { ok: false, error: "capability_disabled", reason: caps.jobResultsDisabledReason };
        }
        const batch = current.view_this_batch;
        if (!batch) return { ok: false, error: "no_batch" };
        const reply = await sendRuntimeMessage({
          type: "bridge_rpc",
          action: {
            kind: "recheck_batch_visibility",
            run_command_id: batch.run_command_id,
          },
        });
        if (reply?.result?.batch_summary || reply?.result?.view_this_batch) {
          const projected = projectBatchSummaryToViewThisBatch(
            reply.result.batch_summary ?? reply.result.view_this_batch,
            batch.run_command_id,
          );
          activityStore.setSnapshot(Object.freeze({ ...activityStore.getSnapshot(), view_this_batch: projected }));
          return { ok: true, batch: projected };
        }
        await resync({ reconnect: true });
        return { ok: true };
      }
      case "close_view_this_batch":
        activityStore.setSnapshot(Object.freeze({ ...current, view_this_batch: null }));
        return { ok: true };
      default:
        return { ok: false, error: "unknown_intent" };
    }
  }

  // Runtime message listener (handles broadcasts even if long-lived port isn't open).
  const onRuntimeMessage = (message) => {
    if (destroyed || !message || typeof message !== "object") return;
    if (message.type === "panel_disconnect") {
      void markDisconnected(message.reason ?? "native_port_disconnected", message);
      return;
    }
    if (message.type === "panel_handshake") {
      void applyFullSnapshot(message, { isHandshake: true });
      return;
    }
    if (message.type === "panel_snapshot" || message.type === "panel_full_snapshot") {
      void applyFullSnapshot(message, { isHandshake: false });
      return;
    }
    if (message.type === "bridge_state_push") {
      if (!message.connected || message.state?.host_connected === false) {
        void markDisconnected("bridge_disconnected", message);
      } else {
        void applyFullSnapshot(
          {
            ok: true,
            worker_incarnation_id: message.worker_incarnation_id,
            route_generation: message.route_generation,
            revision: message.revision,
            connected: Boolean(message.connected),
            connecting: Boolean(message.connecting),
            stale: Boolean(message.stale),
            native_capabilities: message.native_capabilities,
            state: message.state,
            capture_batches: message.capture_batches ?? [],
            relay_imports: message.relay_imports ?? [],
            unconfirmed: message.unconfirmed ?? [],
            pending_receipts: message.pending_receipts,
            settled_receipts: message.settled_receipts,
          },
          { isHandshake: false },
        );
      }
    }
  };

  function connectSyncPort() {
    if (destroyed || typeof api?.runtime?.connect !== "function") return;
    clearReconnectTimer();
    try {
      const port = api.runtime.connect({ name: PANEL_SYNC_PORT_NAME });
      panelPort = port;
      port.onMessage?.addListener?.((frame) => {
        if (destroyed || port !== panelPort) return;
        if (frame?.type === "panel_disconnect") {
          void markDisconnected(frame.reason ?? "native_port_disconnected", frame);
        } else if (frame?.type === "panel_handshake") {
          void applyFullSnapshot(frame, { isHandshake: true });
        } else if (frame?.type === "panel_snapshot" || frame?.type === "panel_full_snapshot") {
          void applyFullSnapshot(frame, { isHandshake: false });
        }
      });
      port.onDisconnect?.addListener?.(() => {
        if (port !== panelPort) return;
        panelPort = null;
        if (!destroyed) {
          // Service Worker restarted or terminated — mark observations stale immediately
          // (stopping ETA countdown) and automatically reconnect with bounded backoff!
          void markDisconnected("service_worker_disconnected");
          schedulePortReconnect();
        }
      });
    } catch {
      panelPort = null;
      schedulePortReconnect();
    }
  }

  api?.runtime?.onMessage?.addListener?.(onRuntimeMessage);
  connectSyncPort();

  function destroy() {
    if (destroyed) return;
    destroyed = true;
    clearReconnectTimer();
    api?.runtime?.onMessage?.removeListener?.(onRuntimeMessage);
    if (panelPort) {
      const port = panelPort;
      panelPort = null;
      try {
        port.disconnect?.();
      } catch { /* Port already closed. */ }
    }
  }

  return {
    stores: Object.freeze({
      connection: connectionStore,
      activity: activityStore,
      view: viewStore,
      inspector: inspectorStore,
      actions: actionsStore,
      meta: metaStore,
    }),
    journal,
    getSyncState: () => Object.freeze({
      worker_incarnation_id: currentIncarnationId,
      route_generation: latestRouteGeneration,
      revision: lastAppliedRevision,
      port_connected: Boolean(panelPort),
      reconnect_attempts: reconnectAttempt,
    }),
    resync,
    reloadConflict,
    reconnectPort: connectSyncPort,
    markDisconnected,
    applyFullSnapshot,
    dispatchPanelCommand,
    controlJob,
    rateWork,
    clearWorkRating,
    undoRating,
    setRatingFilter,
    openBatchWorks,
    clearBatchFilter,
    handleViewIntent,
    handleInspectorIntent,
    handleActionIntent,
    handleActivityIntent,
    destroy,
  };
}
