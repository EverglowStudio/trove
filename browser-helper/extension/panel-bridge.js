// Pure JS/ESM snapshot bridge adapting Chrome MV3 Native Messaging & Service Worker
// messages into immutable `@trove/components` `StoreAdapter<T>` & `@trove/panels`
// snapshots. Contains ZERO WASM and performs ZERO JS rate/ETA calculation.
import { uuidv7 } from "./uuidv7.js";

export const PANEL_SYNC_PORT_NAME = "trove-panel-sync";
export const PENDING_UI_RECEIPTS_STORAGE_KEY = "trovePendingUiReceiptsV1";
export const MAX_PENDING_UI_RECEIPTS = 64;

const TERMINAL_JOB_STATES = new Set(["completed", "succeeded", "failed", "cancelled"]);
const ACTIVE_JOB_STATES = new Set(["pending", "running", "draining"]);
const VALID_TOTAL_KINDS = new Set(["unknown", "exact", "estimated"]);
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

function finiteNonNegative(value) {
  return typeof value === "number" && Number.isFinite(value) && value >= 0 ? value : null;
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

function normalizeWaitingReason(rawReason, state, stale, disconnected) {
  if (disconnected && !isTerminalState(state)) return "disconnected";
  if (typeof rawReason === "string" && VALID_WAITING_REASONS.has(rawReason)) {
    return rawReason;
  }
  if (stale && !isTerminalState(state)) return "disconnected";
  if (state === "paused") return "paused";
  if (state === "pending") return "queued";
  return "none";
}

function normalizeTotalKind(rawKind, total, estimatedFlag) {
  if (typeof rawKind === "string" && VALID_TOTAL_KINDS.has(rawKind)) {
    return rawKind;
  }
  if (total === null || total === undefined) return "unknown";
  return estimatedFlag ? "estimated" : "exact";
}

function markStageMeterStale(meter, reason) {
  return Object.freeze({
    ...meter,
    waiting_reason: reason,
    rate_per_sec: null,
    eta_seconds: null,
  });
}

function markTargetStale(target, reason) {
  const stageMeters = Array.isArray(target.stage_meters)
    ? target.stage_meters.map((m) => markStageMeterStale(m, reason))
    : [];
  return Object.freeze({
    ...target,
    observation_stale: true,
    waiting_reason: reason,
    rate_per_sec: null,
    eta_seconds: null,
    stage_meters: stageMeters,
  });
}

/**
 * Synchronously mark all non-terminal jobs (and their nested targets/stage meters)
 * in a native bridge state snapshot as stale on disconnect — immediately stopping
 * ETA countdowns while keeping terminal job outcomes intact.
 */
export function markBridgeStateJobsStale(state, reason = "disconnected", atMs = Date.now()) {
  const base = state && typeof state === "object" ? state : {};
  const rawJobs = Array.isArray(base.jobs) ? base.jobs : [];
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
      ...(targets !== undefined ? { targets } : {}),
      progress: {
        ...rawProgress,
        observation_stale: true,
        waiting_reason: reason,
        rate_per_sec: null,
        eta_seconds: null,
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

function projectStageMeter(rawMeter, { stale, disconnected, terminal }) {
  const total = finiteNonNegative(rawMeter?.total);
  const totalKind = normalizeTotalKind(rawMeter?.total_kind, total, Boolean(rawMeter?.estimated));
  const waitingReason = normalizeWaitingReason(
    rawMeter?.waiting_reason,
    terminal ? "succeeded" : "running",
    stale,
    disconnected,
  );
  const stopRateAndEta = stale || disconnected || terminal || waitingReason === "disconnected"
    || waitingReason === "paused" || waitingReason === "queued" || waitingReason === "backoff";

  return Object.freeze({
    phase: typeof rawMeter?.phase === "string" && rawMeter.phase ? rawMeter.phase : "transfer",
    unit: typeof rawMeter?.unit === "string" && rawMeter.unit ? rawMeter.unit : "bytes",
    stage_instance: Number.isSafeInteger(rawMeter?.stage_instance) ? rawMeter.stage_instance : 0,
    completed: finiteNonNegative(rawMeter?.completed) ?? 0,
    total,
    total_kind: totalKind,
    percent: totalKind === "unknown" ? null : finiteNonNegative(rawMeter?.percent),
    rate_per_sec: stopRateAndEta ? null : finiteNonNegative(rawMeter?.rate_per_sec),
    eta_seconds: stopRateAndEta ? null : finiteNonNegative(rawMeter?.eta_seconds),
    eta_basis: typeof rawMeter?.eta_basis === "string" ? rawMeter.eta_basis : "stage",
    waiting_reason: waitingReason,
    bytes_retried: finiteNonNegative(rawMeter?.bytes_retried) ?? 0,
  });
}

function projectTargetRow(rawTarget, fallbackKey, { parentStale, disconnected, parentTerminal }) {
  const targetKey = typeof rawTarget?.target_key === "string" && rawTarget.target_key
    ? rawTarget.target_key
    : fallbackKey;
  const total = finiteNonNegative(rawTarget?.total ?? rawTarget?.bytes_total);
  const totalKind = normalizeTotalKind(
    rawTarget?.total_kind,
    total,
    Boolean(rawTarget?.estimated),
  );
  const targetTerminal = parentTerminal
    || rawTarget?.sealed === true
    || rawTarget?.phase === "done"
    || rawTarget?.phase === "failed"
    || rawTarget?.phase === "cancelled";
  const effectiveStale = !targetTerminal && (parentStale || disconnected || Boolean(rawTarget?.observation_stale));
  const waitingReason = normalizeWaitingReason(
    rawTarget?.waiting_reason,
    targetTerminal ? "succeeded" : "running",
    effectiveStale,
    disconnected && !targetTerminal,
  );
  const stopRateAndEta = effectiveStale || targetTerminal || waitingReason === "disconnected"
    || waitingReason === "paused" || waitingReason === "queued" || waitingReason === "backoff";
  const rawMeters = Array.isArray(rawTarget?.stage_meters) ? rawTarget.stage_meters : [];
  const watermark = rawTarget?.watermark && typeof rawTarget.watermark === "object"
    ? rawTarget.watermark
    : {};

  return Object.freeze({
    target_key: targetKey,
    name: typeof rawTarget?.name === "string" && rawTarget.name ? rawTarget.name : targetKey,
    media_kind: typeof rawTarget?.media_kind === "string" ? rawTarget.media_kind : "other",
    directory: Boolean(rawTarget?.directory),
    watermark: Object.freeze({
      attempt: Number.isSafeInteger(watermark.attempt) ? watermark.attempt : 1,
      generation: Number.isSafeInteger(watermark.generation) ? watermark.generation : 1,
      sequence: Number.isSafeInteger(watermark.sequence) ? watermark.sequence : 0,
      stage_instance: Number.isSafeInteger(watermark.stage_instance) ? watermark.stage_instance : 0,
      observation_id: typeof watermark.observation_id === "string" ? watermark.observation_id : "",
    }),
    phase: typeof rawTarget?.phase === "string" && rawTarget.phase ? rawTarget.phase : "transfer",
    unit: typeof rawTarget?.unit === "string" && rawTarget.unit ? rawTarget.unit : "bytes",
    completed: finiteNonNegative(rawTarget?.completed ?? rawTarget?.bytes_done) ?? 0,
    total,
    total_kind: totalKind,
    // Strictly Rust-supplied percent; NEVER compute percent/rate/ETA in JS.
    percent: totalKind === "unknown" ? null : finiteNonNegative(rawTarget?.percent),
    rate_per_sec: stopRateAndEta ? null : finiteNonNegative(rawTarget?.rate_per_sec ?? rawTarget?.speed_bps),
    eta_seconds: stopRateAndEta ? null : finiteNonNegative(rawTarget?.eta_seconds),
    eta_basis: typeof rawTarget?.eta_basis === "string" ? rawTarget.eta_basis : "target",
    waiting_reason: waitingReason,
    bytes_retried: finiteNonNegative(rawTarget?.bytes_retried) ?? 0,
    sealed: Boolean(rawTarget?.sealed),
    projected: Boolean(rawTarget?.projected),
    excluded: Boolean(rawTarget?.excluded),
    observation_stale: effectiveStale,
    failure_label: typeof rawTarget?.failure_label === "string" ? rawTarget.failure_label : null,
    stage_meters: Object.freeze(
      rawMeters.map((m) =>
        projectStageMeter(m, { stale: effectiveStale, disconnected: disconnected && !targetTerminal, terminal: targetTerminal }),
      ),
    ),
  });
}

function isOlderWatermark(incoming, previous) {
  if (!incoming || !previous) return false;
  if (incoming.attempt !== previous.attempt) return incoming.attempt < previous.attempt;
  if (incoming.generation !== previous.generation) return incoming.generation < previous.generation;
  if (incoming.sequence !== previous.sequence) return incoming.sequence < previous.sequence;
  return false;
}

/**
 * Pure projection from a native bridge job (`BridgeJobStatus` or extended `JobRowState`)
 * into `@trove/panels` `JobRowState`. Performs ZERO JS rate or ETA calculation.
 */
export function projectBridgeJobToJobRowState(
  rawJob,
  { disconnected = false, workspaceId = "default", previousRow = null, authoritativeReset = false } = {},
) {
  const runCommandId = String(rawJob.run_command_id ?? rawJob.command_id ?? "");
  const nodeId = String(rawJob.node_id ?? "local");
  const rawProgress = rawJob.progress && typeof rawJob.progress === "object" ? rawJob.progress : {};
  const state = normalizeJobState(rawJob.state ?? rawProgress.state);
  const terminal = isTerminalState(state);

  const rawWm = rawProgress.watermark && typeof rawProgress.watermark === "object"
    ? rawProgress.watermark
    : {};
  const watermark = Object.freeze({
    attempt: Number.isSafeInteger(rawWm.attempt)
      ? rawWm.attempt
      : (Number.isSafeInteger(rawProgress.attempt) ? rawProgress.attempt : 1),
    generation: Number.isSafeInteger(rawWm.generation) ? rawWm.generation : 1,
    sequence: Number.isSafeInteger(rawWm.sequence)
      ? rawWm.sequence
      : (Number.isSafeInteger(rawProgress.sequence) ? rawProgress.sequence : 0),
    stage_instance: Number.isSafeInteger(rawWm.stage_instance) ? rawWm.stage_instance : 0,
    observation_id: typeof rawWm.observation_id === "string" ? rawWm.observation_id : "",
  });

  // D05 anti-regression guard: reject stale/out-of-order observations unless this is
  // an authoritative full-snapshot resync or a disconnect transition.
  if (
    !authoritativeReset &&
    !disconnected &&
    previousRow &&
    !previousRow.progress.observation_stale &&
    isOlderWatermark(watermark, previousRow.progress.watermark)
  ) {
    return previousRow;
  }

  const observationStale = !terminal && (
    disconnected
    || Boolean(rawJob.observation_stale)
    || Boolean(rawProgress.observation_stale)
  );
  const waitingReason = normalizeWaitingReason(
    rawProgress.waiting_reason ?? rawJob.waiting_reason,
    state,
    observationStale,
    disconnected,
  );
  const stopRateAndEta = observationStale || terminal || waitingReason === "disconnected"
    || waitingReason === "paused" || waitingReason === "queued" || waitingReason === "backoff";

  const completed = finiteNonNegative(rawProgress.completed ?? rawJob.bytes_done) ?? 0;
  const total = finiteNonNegative(rawProgress.total ?? rawJob.bytes_total);
  const totalKind = normalizeTotalKind(
    rawProgress.total_kind ?? rawJob.total_kind,
    total,
    Boolean(rawProgress.estimated),
  );

  // Strictly relay Rust-supplied percent; enforce §09 invariants (unknown -> null,
  // non-terminal -> max 99%).
  const rawDisplayPercent = totalKind === "unknown"
    ? null
    : finiteNonNegative(
      rawProgress.display_percent
        ?? rawJob.display_percent
        ?? rawJob.percent
        ?? rawProgress.exact_percent
        ?? rawJob.exact_percent,
    );
  const rawExactPercent = totalKind === "unknown"
    ? null
    : finiteNonNegative(rawProgress.exact_percent ?? rawJob.exact_percent ?? rawJob.percent);
  const clampedDisplayPercent = rawDisplayPercent === null
    ? null
    : (state === "succeeded" ? Math.min(100, Math.floor(rawDisplayPercent)) : Math.min(99, Math.floor(rawDisplayPercent)));

  // Strictly relay Rust-supplied rate and ETA; ZERO JS derivation!
  const ratePerSec = stopRateAndEta
    ? null
    : finiteNonNegative(rawProgress.rate_per_sec ?? rawJob.rate_per_sec ?? rawJob.speed_bps);
  const etaSeconds = stopRateAndEta
    ? null
    : finiteNonNegative(rawProgress.eta_seconds ?? rawJob.eta_seconds);

  // Build stage meters cleanly; keep source_download and transfer strictly separate (D03).
  let stageMeters;
  if (Array.isArray(rawProgress.stage_meters) && rawProgress.stage_meters.length > 0) {
    stageMeters = rawProgress.stage_meters.map((m) =>
      projectStageMeter(m, { stale: observationStale, disconnected, terminal }),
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
            stage_instance: 0,
            completed: rawProgress.source_bytes,
            total: sourceTotal,
            total_kind: normalizeTotalKind(null, sourceTotal, Boolean(rawProgress.source_estimated)),
            rate_per_sec: ratePerSec,
            eta_seconds: null,
            eta_basis: "source_download",
            waiting_reason: waitingReason,
            bytes_retried: finiteNonNegative(rawProgress.source_bytes_retried) ?? 0,
          },
          { stale: observationStale, disconnected, terminal },
        ),
      );
    }
    if (rawJob.phase && rawJob.phase !== "source_download") {
      stageMeters.push(
        projectStageMeter(
          {
            phase: rawJob.phase,
            unit: typeof rawJob.unit === "string" ? rawJob.unit : "bytes",
            stage_instance: 0,
            completed,
            total,
            total_kind: totalKind,
            percent: rawExactPercent,
            rate_per_sec: finiteNonNegative(rawProgress.source_bytes) !== null ? null : ratePerSec,
            eta_seconds: etaSeconds,
            eta_basis: typeof rawProgress.eta_basis === "string" ? rawProgress.eta_basis : "overall",
            waiting_reason: waitingReason,
            bytes_retried: finiteNonNegative(rawProgress.bytes_retried ?? rawJob.bytes_retried) ?? 0,
          },
          { stale: observationStale, disconnected, terminal },
        ),
      );
    }
  }

  // Project two-level JobTarget rows without flattening or losing per-target state.
  const targetsMap = {};
  const rawTargets = rawJob.targets;
  if (Array.isArray(rawTargets)) {
    for (let i = 0; i < rawTargets.length; i += 1) {
      const target = rawTargets[i];
      if (!target || typeof target !== "object") continue;
      const projected = projectTargetRow(target, `target-${i}`, {
        parentStale: observationStale,
        disconnected,
        parentTerminal: terminal,
      });
      targetsMap[projected.target_key] = projected;
    }
  } else if (rawTargets && typeof rawTargets === "object") {
    for (const [key, target] of Object.entries(rawTargets)) {
      if (!target || typeof target !== "object") continue;
      const projected = projectTargetRow(target, key, {
        parentStale: observationStale,
        disconnected,
        parentTerminal: terminal,
      });
      targetsMap[projected.target_key] = projected;
    }
  } else if (previousRow && previousRow.targets && Object.keys(previousRow.targets).length > 0) {
    // Retain known targets across incremental job updates, propagating staleness immediately.
    for (const [key, prevTarget] of Object.entries(previousRow.targets)) {
      targetsMap[key] = observationStale ? markTargetStale(prevTarget, waitingReason) : prevTarget;
    }
  }

  const targetsKnown = Number.isSafeInteger(rawProgress.targets_known)
    ? rawProgress.targets_known
    : (Number.isSafeInteger(rawJob.items_total) ? rawJob.items_total : Object.keys(targetsMap).length);
  const targetsDone = Number.isSafeInteger(rawProgress.targets_done)
    ? rawProgress.targets_done
    : (Number.isSafeInteger(rawJob.items_done) ? rawJob.items_done : 0);
  const targetsFinal = Boolean(
    rawProgress.targets_final !== undefined ? rawProgress.targets_final : terminal,
  );

  const phase = typeof rawProgress.phase === "string" && rawProgress.phase
    ? rawProgress.phase
    : (typeof rawJob.phase === "string" && rawJob.phase ? rawJob.phase : state);

  return Object.freeze({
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
    durable_revision: Number.isSafeInteger(rawJob.durable_revision) ? rawJob.durable_revision : null,
    progress: Object.freeze({
      watermark,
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
      eta_basis: typeof rawProgress.eta_basis === "string" ? rawProgress.eta_basis : "overall",
      waiting_reason: waitingReason,
      observation_stale: observationStale,
      targets_known: targetsKnown,
      targets_done: targetsDone,
      targets_final: targetsFinal,
      last_sample_at_ms: finiteNonNegative(rawProgress.last_sample_at_ms ?? rawJob.updated_at_ms) ?? 0,
      stage_meters: Object.freeze(stageMeters),
    }),
    expanded: previousRow ? Boolean(previousRow.expanded) : Boolean(rawJob.expanded),
    targets: Object.freeze(targetsMap),
    next_target_cursor: typeof rawJob.next_target_cursor === "string" ? rawJob.next_target_cursor : null,
    has_more_targets: Boolean(rawJob.has_more_targets),
    supports_pause: Boolean(rawJob.supports_pause ?? rawJob.can_pause),
    supports_resume: Boolean(rawJob.supports_resume ?? rawJob.can_resume),
    supports_cancel: Boolean(rawJob.supports_cancel ?? rawJob.can_cancel),
    supports_retry: Boolean(rawJob.supports_retry ?? rawJob.can_retry),
    error_id: typeof rawProgress.error_id === "string"
      ? rawProgress.error_id
      : (typeof rawJob.error_id === "string" ? rawJob.error_id : null),
  });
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
      ? Boolean(rawCaps.search_ready) && connected && phase === "connected"
      : (connected && phase === "connected"),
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
  };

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

  return Object.freeze({
    canWriteRating,
    writeDisabledReason,
    canControlJobs,
    controlDisabledReason,
  });
}

/**
 * Project native bridge state & capture/relay receipts into `@trove/panels` `ActivitySnapshot`.
 */
export function projectBridgeStateToActivitySnapshot(payload, previous = null, { authoritativeReset = false } = {}) {
  const state = payload?.state && typeof payload.state === "object" ? payload.state : {};
  const primaryNode = resolvePrimaryNode(state);
  const disconnected = !Boolean(payload?.connected) || state.host_connected === false || Boolean(payload?.stale);
  const workspaceId = String(state.workspace_id ?? previous?.workspace_id ?? "default");
  const nodeId = String(primaryNode?.node_id ?? previous?.node_id ?? "local");

  const previousById = new Map();
  for (const row of previous?.jobs ?? []) {
    previousById.set(`${row.node_id}/${row.run_command_id}`, row);
  }

  const projectedJobs = [];
  const seenKeys = new Set();
  const rawJobs = Array.isArray(state.jobs) ? state.jobs : [];
  for (const rawJob of rawJobs) {
    if (!rawJob || typeof rawJob !== "object") continue;
    const id = String(rawJob.run_command_id ?? rawJob.command_id ?? "");
    if (!id) continue;
    const key = `${rawJob.node_id ?? nodeId}/${id}`;
    if (seenKeys.has(key)) continue;
    seenKeys.add(key);
    projectedJobs.push(
      projectBridgeJobToJobRowState(rawJob, {
        disconnected,
        workspaceId,
        previousRow: previousById.get(key) ?? null,
        authoritativeReset,
      }),
    );
  }

  // Surface active capture batch commands not yet present in `state.jobs` so user-submitted
  // captures remain observable without inventing rates or ETAs.
  const captureBatches = Array.isArray(payload?.capture_batches) ? payload.capture_batches : [];
  for (const batch of captureBatches) {
    for (const entry of batch?.entries ?? []) {
      for (const command of entry?.commands ?? []) {
        if (!command?.command_id) continue;
        const key = `${batch.target_node_id ?? nodeId}/${command.command_id}`;
        if (seenKeys.has(key)) continue;
        seenKeys.add(key);
        const stateTag = command.admission === "rejected"
          ? "failed"
          : (command.cancellation === "cancelled" ? "cancelled" : "pending");
        projectedJobs.push(
          projectBridgeJobToJobRowState(
            {
              command_id: command.command_id,
              node_id: batch.target_node_id ?? nodeId,
              provider: "trove.browser",
              title: `Browser import · #${(command.ordinals ?? []).join(",") || "1"}`,
              state: stateTag,
              phase: stateTag === "pending" ? "queued" : stateTag,
              waiting_reason: disconnected ? "disconnected" : (stateTag === "pending" ? "queued" : "none"),
              updated_at_ms: batch.clicked_at_ms ?? 0,
              error_id: command.error_id ?? null,
            },
            {
              disconnected,
              workspaceId,
              previousRow: previousById.get(key) ?? null,
              authoritativeReset,
            },
          ),
        );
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
          .map((j) => [j.run_command_id, 1]),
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
  if (rawStatus?.status === "pending" || rawStatus?.status === "queued") {
    status = Object.freeze({ status: rawStatus.status });
  } else if (rawStatus?.status === "unknown_awaiting_reconcile") {
    status = Object.freeze({
      status: "unknown_awaiting_reconcile",
      reason: typeof rawStatus.reason === "string" && rawStatus.reason ? rawStatus.reason : "awaiting_reconcile",
    });
  } else {
    status = Object.freeze({ status: "unknown_awaiting_reconcile", reason: "restored_after_restart" });
  }

  const rawFrozen = raw.frozen && typeof raw.frozen === "object" ? raw.frozen : {};
  const frozen = Object.freeze({
    target_entity_id: raw.target_entity_id,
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
    node_id: typeof raw.node_id === "string" && raw.node_id ? raw.node_id : null,
    frozen,
    idempotent_reconcilable: raw.idempotent_reconcilable !== false,
    status,
    submitted_at_ms: submittedAt,
    created_at_ms: submittedAt,
    updated_at_ms: updatedAt,
  });
}

export class PendingReceiptJournal {
  #storage;
  #key;
  #records = new Map();
  #hydrated = false;
  #hydratePromise = null;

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

  findActiveByTarget(targetEntityId) {
    for (const rec of this.#records.values()) {
      if (rec.target_entity_id === targetEntityId) return rec;
    }
    return null;
  }

  async hydrate() {
    if (this.#hydrated) return this.values();
    if (this.#hydratePromise) return this.#hydratePromise;
    this.#hydratePromise = (async () => {
      try {
        if (typeof this.#storage?.get === "function") {
          const stored = await this.#storage.get(this.#key);
          const list = stored?.[this.#key];
          if (Array.isArray(list)) {
            for (const raw of list.slice(-MAX_PENDING_UI_RECEIPTS)) {
              const sanitized = sanitizePersistedReceipt(raw);
              if (sanitized && !this.#records.has(sanitized.command_id)) {
                // Any entry that was mid-flight before Service Worker restart must
                // transition to unknown_awaiting_reconcile until verified by command_id.
                const restored = sanitized.status.status === "pending" || sanitized.status.status === "queued"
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
        }
      } catch {
        /* Storage unavailable in minimal synthetic environments. */
      } finally {
        this.#hydrated = true;
        this.#hydratePromise = null;
      }
      return this.values();
    })();
    return this.#hydratePromise;
  }

  async persist() {
    if (typeof this.#storage?.set !== "function") return;
    const trimmed = [...this.#records.values()].slice(-MAX_PENDING_UI_RECEIPTS);
    try {
      await this.#storage.set({ [this.#key]: trimmed });
    } catch {
      /* Best-effort persistence when storage quota/mock rejects. */
    }
  }

  async upsert(record, { flush = true } = {}) {
    const sanitized = sanitizePersistedReceipt(record);
    if (!sanitized) return null;
    this.#records.set(sanitized.command_id, sanitized);
    while (this.#records.size > MAX_PENDING_UI_RECEIPTS) {
      const oldest = this.#records.keys().next().value;
      this.#records.delete(oldest);
    }
    if (flush) await this.persist();
    return sanitized;
  }

  async remove(commandId, { flush = true } = {}) {
    const existed = this.#records.delete(commandId);
    if (existed && flush) await this.persist();
    return existed;
  }

  async markAllInFlightUnknown(reason = "native_port_disconnected", atMs = Date.now()) {
    let changed = false;
    for (const [id, rec] of this.#records.entries()) {
      if (rec.status.status === "pending" || rec.status.status === "queued") {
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
    if (changed) await this.persist();
    return changed;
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

function buildActionCenterSnapshot(pendingMap, settledMap, latestUndo) {
  const commands = {};
  const activeByEntity = {};
  let unresolvedCount = 0;

  for (const [id, rec] of settledMap.entries()) {
    commands[id] = rec;
  }
  for (const [id, rec] of pendingMap.entries()) {
    commands[id] = rec;
    if (
      rec.status.status === "queued" ||
      rec.status.status === "pending" ||
      rec.status.status === "unknown_awaiting_reconcile"
    ) {
      unresolvedCount += 1;
      activeByEntity[rec.target_entity_id] = id;
    }
  }

  return Object.freeze({
    commands: Object.freeze(commands),
    active_by_entity: Object.freeze(activeByEntity),
    unresolved_count: unresolvedCount,
    latest_undo: latestUndo ?? null,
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
      can_search: true,
      can_rate: false,
      can_edit_view: false,
      can_rerandomize: false,
      supported_layouts: Object.freeze(["list", "gallery"]),
    }),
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
  storage = api?.storage?.local ?? null,
  isSidePanel = false,
  createCommandId = uuidv7,
  now = Date.now,
  onOpenLibraryTab = null,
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

  const journal = new PendingReceiptJournal(storage);
  const settledReceipts = new Map();
  let latestUndo = null;

  let destroyed = false;
  let panelPort = null;
  let latestRouteGeneration = 0;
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
    const pendingMap = new Map(journal.values().map((rec) => [rec.command_id, rec]));
    actionsStore.setSnapshot(buildActionCenterSnapshot(pendingMap, settledReceipts, latestUndo));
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

    const pendingActionIds = journal.values().map((rec) => rec.command_id);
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
          can_search: conn.capabilities.search_ready || rawWorks.length > 0,
          can_rate: capabilities.canWriteRating,
          can_edit_view: false,
          can_rerandomize: false,
          supported_layouts: Object.freeze(["list", "gallery"]),
        }),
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

  function applyConfirmedWorkRatingLocally(workId, newRating100, newVersion) {
    let changed = false;
    rawWorks = rawWorks.map((entry) => {
      if (entry.work_id === workId) {
        changed = true;
        return Object.freeze({
          ...entry,
          rating100: newRating100,
          expected_version: newVersion ?? entry.expected_version,
        });
      }
      if (entry.candidates.some((c) => c.work_id === workId)) {
        changed = true;
        return Object.freeze({
          ...entry,
          candidates: Object.freeze(
            entry.candidates.map((c) =>
              c.work_id === workId
                ? Object.freeze({
                  ...c,
                  rating100: newRating100,
                  expected_version: newVersion ?? c.expected_version,
                })
                : c,
            ),
          ),
        });
      }
      return entry;
    });
    if (changed) {
      recomputeViewAndInspector();
    }
  }

  function settleCommandRecord(commandId, statusObj, fallbackRecord = null) {
    const existing = journal.get(commandId) ?? settledReceipts.get(commandId) ?? fallbackRecord;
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
      if (receipt.undo_token) {
        latestUndo = Object.freeze({
          ...receipt.undo_token,
          confirmed_version: normalizeVersionFrontier(receipt.undo_token.confirmed_version),
        });
      }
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
        applyConfirmedWorkRatingLocally(existing.target_entity_id, nextRating, nextVersion);
      }
    }
    return settled;
  }

  /**
   * Immediately mark active jobs stale (stopping ETA countdowns within <= 1s,
   * synchronously here in < 1ms) and move in-flight UI commands to
   * `unknown_awaiting_reconcile` upon native port or Service Worker disconnect.
   */
  async function markDisconnected(reason = "native_port_disconnected", incomingRouteGeneration = null) {
    const atMs = now();
    const prevConn = connectionStore.getSnapshot();
    if (Number.isSafeInteger(incomingRouteGeneration) && incomingRouteGeneration > latestRouteGeneration) {
      latestRouteGeneration = incomingRouteGeneration;
    }
    const effectiveGen = Math.max(latestRouteGeneration, prevConn.route_generation);

    const staleBridgeState = markBridgeStateJobsStale(lastRawPayload?.state, "disconnected", atMs);
    lastRawPayload = {
      ...(lastRawPayload ?? {}),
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
      { authoritativeReset: false },
    );
    activityStore.setSnapshot(nextActivity);

    await journal.markAllInFlightUnknown(reason, atMs);
    syncActionsStore();
    recomputeViewAndInspector();
  }

  /**
   * Apply a full authoritative snapshot from `background.js` / Native Messaging,
   * rejecting stale lower-`route_generation` frames and reconciling persisted receipts.
   */
  async function applyFullSnapshot(payload, { authoritativeReset = true } = {}) {
    if (!payload || typeof payload !== "object") return;
    if (
      Number.isSafeInteger(payload.route_generation) &&
      payload.route_generation < latestRouteGeneration
    ) {
      return;
    }
    if (Number.isSafeInteger(payload.route_generation)) {
      latestRouteGeneration = payload.route_generation;
    }

    lastRawPayload = payload;
    const state = payload.state && typeof payload.state === "object" ? payload.state : {};

    if (state.library && typeof state.library === "object") {
      libraryReadOnly = Boolean(state.library.read_only);
      if (typeof state.library.search_readiness === "string") {
        searchReadiness = state.library.search_readiness;
      }
      if (Array.isArray(state.library.works)) {
        rawWorks = state.library.works.map(normalizeWorkEntry).filter(Boolean);
        if (!selectedRowId && rawWorks.length > 0) {
          selectedRowId = rawWorks[0].row_id;
        }
      }
    }

    const nextConn = projectBridgeStateToConnectionSnapshot(payload, connectionStore.getSnapshot());
    connectionStore.setSnapshot(nextConn);

    const nextActivity = projectBridgeStateToActivitySnapshot(
      payload,
      activityStore.getSnapshot(),
      { authoritativeReset },
    );
    activityStore.setSnapshot(nextActivity);

    // Sync pending & settled receipts from background authoritative state.
    if (Array.isArray(payload.settled_receipts)) {
      for (const settled of payload.settled_receipts) {
        if (!settled?.command_id || !settled?.status) continue;
        await journal.remove(settled.command_id, { flush: false });
        settleCommandRecord(settled.command_id, settled.status, settled);
      }
    }
    if (Array.isArray(payload.pending_receipts)) {
      const serverPendingIds = new Set();
      for (const pending of payload.pending_receipts) {
        const sanitized = sanitizePersistedReceipt(pending);
        if (!sanitized) continue;
        serverPendingIds.add(sanitized.command_id);
        await journal.upsert(sanitized, { flush: false });
      }
      if (authoritativeReset && payload.pending_receipts_authoritative === true) {
        for (const existing of journal.values()) {
          if (!serverPendingIds.has(existing.command_id)) {
            await journal.remove(existing.command_id, { flush: false });
          }
        }
      }
      if (journal.size > 0 || (Array.isArray(payload.settled_receipts) && payload.settled_receipts.length > 0)) {
        await journal.persist();
      }
    }

    syncActionsStore();
    recomputeViewAndInspector();
    metaStore.updateSnapshot((prev) => Object.freeze({ ...prev, lastResyncAtMs: now() }));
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
    await journal.hydrate();
    syncActionsStore();

    const persistedBefore = journal.values();
    const reply = await sendRuntimeMessage({
      type: "panel_resync",
      reconnect,
      pending_command_ids: persistedBefore.map((r) => r.command_id),
    });

    if (reply && reply.ok === true) {
      await applyFullSnapshot(reply, { authoritativeReset: true });
      return reply;
    }

    // Fallback for minimal fixtures that only answer `bridge_snapshot` (e.g. layout fixtures).
    const fallback = await sendRuntimeMessage({ type: "bridge_snapshot" });
    if (fallback && typeof fallback === "object") {
      await applyFullSnapshot(
        {
          ok: true,
          connected: Boolean(fallback.connected),
          connecting: Boolean(fallback.connecting),
          stale: !Boolean(fallback.connected) || fallback.state?.host_connected === false,
          state: fallback.state ?? { host_connected: false, nodes: [], preferences: {}, jobs: [] },
          capture_batches: fallback.capture_batches ?? [],
          relay_imports: fallback.relay_imports ?? [],
          unconfirmed: fallback.unconfirmed ?? [],
        },
        { authoritativeReset: true },
      );
      return fallback;
    }

    await markDisconnected("panel_resync_failed");
    return null;
  }

  /**
   * Submit a capability-gated, durably persisted UI command.
   * Persists `{ command_id, target_entity_id, action_key, submitted_at_ms, frozen }`
   * into `chrome.storage.local` BEFORE dispatching to `background.js` / Native Messaging,
   * and deduplicates by `command_id` so reconnects NEVER duplicate non-idempotent commands.
   */
  async function dispatchPanelCommand({
    commandId = createCommandId(),
    category = "work_write",
    actionKey,
    targetEntityId,
    bindingId = null,
    expectedVersion = null,
    previousRating100 = null,
    params = {},
    activeFilterMayExclude = false,
    idempotentReconcilable = true,
    nativeAction,
    nodeId = null,
  }) {
    await journal.hydrate();

    // Prevent duplicate dispatch for the same command_id or an already in-flight target command.
    const existingById = journal.get(commandId) ?? settledReceipts.get(commandId);
    if (existingById) {
      return { ok: true, deduplicated: true, record: existingById };
    }
    const existingTarget = journal.findActiveByTarget(targetEntityId);
    if (existingTarget) {
      return { ok: false, deduplicated: true, record: existingTarget };
    }

    const submittedAt = now();
    const normalizedVersion = expectedVersion != null ? normalizeVersionFrontier(expectedVersion) : null;
    const record = await journal.upsert(
      {
        command_id: commandId,
        category,
        action_key: actionKey,
        target_entity_id: targetEntityId,
        node_id: nodeId ?? connectionStore.getSnapshot().node_id,
        frozen: {
          target_entity_id: targetEntityId,
          binding_id: bindingId,
          expected_version: normalizedVersion,
          params,
          previous_rating100: previousRating100,
          active_filter_may_exclude: activeFilterMayExclude,
        },
        idempotent_reconcilable: idempotentReconcilable,
        status: { status: "pending" },
        submitted_at_ms: submittedAt,
        updated_at_ms: submittedAt,
      },
      { flush: true },
    );
    syncActionsStore();
    recomputeViewAndInspector();

    const reply = await sendRuntimeMessage({
      type: "panel_command",
      command_id: commandId,
      category,
      action_key: actionKey,
      target_entity_id: targetEntityId,
      node_id: record.node_id,
      frozen: record.frozen,
      idempotent_reconcilable: idempotentReconcilable,
      submitted_at_ms: submittedAt,
      native_action: nativeAction,
    });

    if (!reply || reply.status === "unknown_awaiting_reconcile" || reply.result?.type === "unconfirmed") {
      const reason = reply?.reason ?? reply?.result?.code ?? "transport_disconnected";
      const updated = await journal.upsert(
        {
          ...record,
          status: { status: "unknown_awaiting_reconcile", reason },
          updated_at_ms: now(),
        },
        { flush: true },
      );
      syncActionsStore();
      recomputeViewAndInspector();
      return { ok: false, uncertain: true, record: updated };
    }

    if (reply.status === "succeeded" && reply.receipt) {
      await journal.remove(commandId, { flush: true });
      const settled = settleCommandRecord(commandId, { status: "succeeded", receipt: reply.receipt }, record);
      if (reply.snapshot) {
        await applyFullSnapshot(reply.snapshot, { authoritativeReset: false });
      } else {
        syncActionsStore();
        recomputeViewAndInspector();
      }
      return { ok: true, record: settled };
    }

    if (reply.status === "failed" && reply.error) {
      if (TRANSPORT_UNCERTAIN_CODES.has(reply.error.code)) {
        const updated = await journal.upsert(
          {
            ...record,
            status: { status: "unknown_awaiting_reconcile", reason: reply.error.code },
            updated_at_ms: now(),
          },
          { flush: true },
        );
        syncActionsStore();
        recomputeViewAndInspector();
        return { ok: false, uncertain: true, record: updated };
      }
      await journal.remove(commandId, { flush: true });
      const settled = settleCommandRecord(commandId, { status: "failed", error: reply.error }, record);
      syncActionsStore();
      recomputeViewAndInspector();
      return { ok: false, record: settled };
    }

    // Fallback when background only returned raw bridge result.
    if (reply.result?.type === "job_updated" && reply.result.job) {
      await journal.remove(commandId, { flush: true });
      const settled = settleCommandRecord(
        commandId,
        {
          status: "succeeded",
          receipt: { command_id: commandId, detail: reply.result.job },
        },
        record,
      );
      syncActionsStore();
      recomputeViewAndInspector();
      return { ok: true, record: settled };
    }

    const unknownCode = reply.result?.code ?? "receipt_unconfirmed";
    const updated = await journal.upsert(
      {
        ...record,
        status: { status: "unknown_awaiting_reconcile", reason: unknownCode },
        updated_at_ms: now(),
      },
      { flush: true },
    );
    syncActionsStore();
    recomputeViewAndInspector();
    return { ok: false, uncertain: true, record: updated };
  }

  function findWorkContext(workId) {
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

  async function rateWork(workId, stars, expectedVersion = null, { commandId } = {}) {
    if (!workId || !Number.isInteger(stars) || stars < 1 || stars > 5) {
      return { ok: false, error: "invalid_rating" };
    }
    const caps = describeHostCapabilities(connectionStore.getSnapshot(), { readOnly: libraryReadOnly });
    if (!caps.canWriteRating) {
      return { ok: false, error: "capability_disabled", reason: caps.writeDisabledReason };
    }
    const ctx = findWorkContext(workId);
    if (ctx.locked) {
      return { ok: false, error: "locked", reason: "Rating field is locked" };
    }
    const rating100 = stars * 20;
    const version = expectedVersion ?? ctx.expectedVersion ?? null;
    const filterMayExclude = activeRatingFilter === "unrated" || (activeRatingFilter === "min_4_stars" && rating100 < 80);

    return dispatchPanelCommand({
      ...(commandId ? { commandId } : {}),
      category: "work_write",
      actionKey: "work.rate",
      targetEntityId: workId,
      expectedVersion: version,
      previousRating100: ctx.rating100,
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

  async function clearWorkRating(workId, expectedVersion = null, { commandId } = {}) {
    if (!workId) return { ok: false, error: "invalid_work" };
    const caps = describeHostCapabilities(connectionStore.getSnapshot(), { readOnly: libraryReadOnly });
    if (!caps.canWriteRating) {
      return { ok: false, error: "capability_disabled", reason: caps.writeDisabledReason };
    }
    const ctx = findWorkContext(workId);
    if (ctx.locked) {
      return { ok: false, error: "locked", reason: "Rating field is locked" };
    }
    const version = expectedVersion ?? ctx.expectedVersion ?? null;
    const filterMayExclude = activeRatingFilter === "rated" || activeRatingFilter === "min_4_stars";

    return dispatchPanelCommand({
      ...(commandId ? { commandId } : {}),
      category: "work_write",
      actionKey: "work.clearRating",
      targetEntityId: workId,
      expectedVersion: version,
      previousRating100: ctx.rating100,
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
      case "enter_search":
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
      case "update_search_text":
        searchState = Object.freeze({
          ...searchState,
          is_active: true,
          query_text: String(intent.text ?? ""),
        });
        recomputeViewAndInspector();
        break;
      case "submit_search": {
        viewGeneration += 1;
        recomputeViewAndInspector();
        const resp = await sendRuntimeMessage({
          type: "panel_view_query",
          query_text: searchState.query_text,
          rating_filter: activeRatingFilter,
          batch_work_ids: batchFilterWorkIds,
        });
        if (resp?.ok && resp.snapshot) {
          await applyFullSnapshot(resp.snapshot, { authoritativeReset: false });
        }
        break;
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
      case "refresh":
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
        if (!workId) return;
        if (intent.action_key === "work.rate" && intent.params?.stars) {
          await rateWork(workId, intent.params.stars, version);
        } else if (intent.action_key === "work.clearRating") {
          await clearWorkRating(workId, version);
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
      case "rate_work":
        if (intent.input?.kind === "clear") {
          await clearWorkRating(intent.work_id, intent.expected_version, { commandId: intent.command_id });
        } else if (intent.input?.kind === "stars") {
          await rateWork(intent.work_id, intent.input.stars, intent.expected_version, { commandId: intent.command_id });
        }
        break;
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

  async function handleActivityIntent(intent) {
    if (!intent || typeof intent !== "object") return;
    const current = activityStore.getSnapshot();
    switch (intent.kind) {
      case "load_jobs":
        await resync({ reconnect: true });
        break;
      case "set_job_expanded": {
        const nextJobs = current.jobs.map((job) =>
          job.run_command_id === intent.run_command_id
            ? Object.freeze({ ...job, expanded: Boolean(intent.expanded) })
            : job,
        );
        activityStore.setSnapshot(Object.freeze({ ...current, jobs: Object.freeze(nextJobs) }));
        break;
      }
      case "pause_job":
      case "resume_job":
      case "cancel_job": {
        const caps = describeHostCapabilities(connectionStore.getSnapshot(), { readOnly: libraryReadOnly });
        if (!caps.canControlJobs) return;
        const job = current.jobs.find((j) => j.run_command_id === intent.run_command_id);
        const jobAction = intent.kind === "pause_job" ? "pause" : intent.kind === "resume_job" ? "resume" : "cancel";
        await dispatchPanelCommand({
          category: "task_control",
          actionKey: `job.${jobAction}`,
          targetEntityId: intent.run_command_id,
          nodeId: job?.node_id ?? current.node_id,
          params: { job_action: jobAction },
          idempotentReconcilable: true,
          nativeAction: {
            kind: "job_action",
            node_id: job?.node_id ?? current.node_id,
            command_id: intent.run_command_id,
            job_action: jobAction,
          },
        });
        break;
      }
      case "open_view_this_batch": {
        const job = current.jobs.find((j) => j.run_command_id === intent.run_command_id);
        const rawJob = (lastRawPayload?.state?.jobs ?? []).find(
          (j) => (j.run_command_id ?? j.command_id) === intent.run_command_id,
        );
        const inlineBatch = rawJob?.batch_summary ?? rawJob?.view_this_batch ?? null;
        if (inlineBatch) {
          const projected = projectBatchSummaryToViewThisBatch(inlineBatch, intent.run_command_id);
          activityStore.setSnapshot(Object.freeze({ ...current, view_this_batch: projected }));
          return;
        }
        const reply = await sendRuntimeMessage({
          type: "bridge_rpc",
          action: {
            kind: "get_job_results",
            node_id: job?.node_id ?? current.node_id,
            command_id: intent.run_command_id,
          },
        });
        if (reply?.result?.batch_summary || reply?.result?.view_this_batch) {
          const projected = projectBatchSummaryToViewThisBatch(
            reply.result.batch_summary ?? reply.result.view_this_batch,
            intent.run_command_id,
          );
          activityStore.setSnapshot(Object.freeze({ ...activityStore.getSnapshot(), view_this_batch: projected }));
        }
        break;
      }
      case "recheck_batch_local_visibility": {
        const batch = current.view_this_batch;
        if (!batch) return;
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
        } else {
          await resync({ reconnect: true });
        }
        break;
      }
      case "close_view_this_batch":
        activityStore.setSnapshot(Object.freeze({ ...current, view_this_batch: null }));
        break;
      default:
        break;
    }
  }

  // Runtime message listener (handles broadcasts even if long-lived port isn't open).
  const onRuntimeMessage = (message) => {
    if (destroyed || !message || typeof message !== "object") return;
    if (message.type === "panel_disconnect") {
      void markDisconnected(message.reason ?? "native_port_disconnected", message.route_generation);
      return;
    }
    if (message.type === "panel_full_snapshot") {
      void applyFullSnapshot(message, { authoritativeReset: true });
      return;
    }
    if (message.type === "bridge_state_push") {
      if (!message.connected || message.state?.host_connected === false) {
        void markDisconnected("bridge_disconnected", message.route_generation);
      } else {
        void applyFullSnapshot(
          {
            ok: true,
            route_generation: message.route_generation,
            connected: Boolean(message.connected),
            connecting: Boolean(message.connecting),
            stale: Boolean(message.stale),
            state: message.state,
            capture_batches: message.capture_batches ?? [],
            relay_imports: message.relay_imports ?? [],
            unconfirmed: message.unconfirmed ?? [],
            pending_receipts: message.pending_receipts,
            settled_receipts: message.settled_receipts,
          },
          { authoritativeReset: false },
        );
      }
    }
  };

  function connectSyncPort() {
    if (destroyed || typeof api?.runtime?.connect !== "function") return;
    try {
      const port = api.runtime.connect({ name: PANEL_SYNC_PORT_NAME });
      panelPort = port;
      port.onMessage?.addListener?.((frame) => {
        if (destroyed || port !== panelPort) return;
        if (frame?.type === "panel_disconnect") {
          void markDisconnected(frame.reason ?? "native_port_disconnected", frame.route_generation);
        } else if (frame?.type === "panel_full_snapshot") {
          void applyFullSnapshot(frame, { authoritativeReset: true });
        }
      });
      port.onDisconnect?.addListener?.(() => {
        if (port !== panelPort) return;
        panelPort = null;
        if (!destroyed) {
          // Service Worker restarted or terminated — mark observations stale immediately
          // (stopping ETA countdown) and await explicit or automatic resync.
          void markDisconnected("service_worker_disconnected");
        }
      });
    } catch {
      panelPort = null;
    }
  }

  api?.runtime?.onMessage?.addListener?.(onRuntimeMessage);
  connectSyncPort();

  function destroy() {
    if (destroyed) return;
    destroyed = true;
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
    resync,
    reconnectPort: connectSyncPort,
    markDisconnected,
    applyFullSnapshot,
    dispatchPanelCommand,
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
