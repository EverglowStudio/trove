/**
 * Real Dedicated-Web-Worker management activity bridge communicating with
 * `trove.management.v1.ManagementService` over authenticated HTTPS ConnectRPC.
 *
 * Aligns 100% with the hardened Rust (`trove-ui::management_ops::activity`) and
 * extension (`panel-bridge.js`) contracts:
 * - Zero JS rate/ETA fabrication (strictly relays Rust-supplied metering),
 * - Bounded retired `observation_id` rejection & `(generation, attempt)` binding,
 * - Authoritative durable lifecycle transitions accepted after generation advancement,
 * - Departed active targets reconciled against durable `ListJobTargets` without
 *   fabricating permanent `succeeded` / 100%,
 * - Live zero-speed stall heartbeats stay `live` + `stalled` while genuine >1s
 *   silence or transport drops mark `observation_stale` + `disconnected` and stop ETA,
 * - Capability-gated `PauseJob`, `ResumeJob`, `CancelJob`, and `StartJob` (retry),
 * - Ref-counted `WatchJobProgress` streams that abort on release/close without
 *   cancelling server jobs.
 */

import type {
  ActivityIntent,
  ActivitySnapshot,
  BatchViewStatus,
  EtaKind,
  JobObservationKey,
  JobProgressView,
  JobRowState,
  JobTargetRowState,
  ObservationLifecycleStatus,
  ObservationWatermark,
  ObservedJobState,
  ResultsCoverage,
  StageMeterView,
  TotalKind,
  UiError,
  UiErrorCode,
  ViewThisBatchState,
  WaitingReason,
} from "@trove/panels";
import type { WorkerActivityBridge } from "./runtime.ts";

export const MANAGEMENT_SERVICE_PREFIX = "/trove.management.v1.ManagementService";
export const MANAGEMENT_HEADER_NAME = "x-trove-management";
export const OBSERVATION_STALE_AFTER_MS = 1_000;
export const DEFAULT_STALENESS_CHECK_INTERVAL_MS = 250;
export const MAX_WATCH_RECONNECT_ATTEMPTS = 5;
const MAX_RETIRED_OBSERVATION_IDS = 64;

const TERMINAL_JOB_STATES: ReadonlySet<ObservedJobState> = new Set([
  "succeeded",
  "cancelled",
  "failed",
]);

const ACTIVE_JOB_STATES: ReadonlySet<ObservedJobState> = new Set([
  "pending",
  "running",
  "draining",
]);

const VALID_WAITING_REASONS: ReadonlySet<WaitingReason> = new Set([
  "none",
  "queued",
  "paused",
  "backoff",
  "stalled",
  "reused",
  "disconnected",
  "estimating",
]);

const VALID_ETA_KINDS: ReadonlySet<EtaKind> = new Set([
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

const TERMINAL_TARGET_PHASES = new Set([
  "done",
  "completed",
  "succeeded",
  "failed",
  "skipped",
  "canceled",
  "cancelled",
  "quarantined",
  "unchanged",
]);

const CONNECT_FLAG_COMPRESSED = 0x01;
const CONNECT_FLAG_END_STREAM = 0x02;

export interface WebManagementActivityBridgeOptions {
  readonly baseUrl: string;
  readonly workspaceId: string;
  readonly nodeId: string;
  readonly token: string;
  readonly managementToken?: string;
  readonly canControlJobs: boolean;
  readonly fetchImpl?: typeof fetch;
  readonly nowMs?: () => number;
  readonly staleAfterMs?: number;
  readonly stalenessCheckIntervalMs?: number;
  readonly maxReconnectAttempts?: number;
  readonly reconnectDelayMs?: number;
  readonly autoStart?: boolean;
}

export interface LiveWebActivityBridge extends WorkerActivityBridge {
  readonly start: () => void;
  readonly tickStaleness: () => void;
  readonly setCanControlJobs: (allowed: boolean) => void;
}

type JsonObject = Readonly<Record<string, unknown>>;

/**
 * Encode one Connect v1 streaming envelope (`[flags:u8][len:u32be][utf8 json]`).
 */
export function encodeConnectJsonFrame(payload: unknown, flags = 0): Uint8Array<ArrayBuffer> {
  const encoded = new TextEncoder().encode(JSON.stringify(payload));
  const frame = new Uint8Array(new ArrayBuffer(5 + encoded.byteLength));
  frame[0] = flags;
  const view = new DataView(frame.buffer, frame.byteOffset, frame.byteLength);
  view.setUint32(1, encoded.byteLength, false);
  frame.set(encoded, 5);
  return frame;
}

function isObject(value: unknown): value is JsonObject {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function getField(obj: JsonObject | null | undefined, camel: string, snake?: string): unknown {
  if (!obj) return undefined;
  if (Object.hasOwn(obj, camel) && obj[camel] !== undefined) return obj[camel];
  if (snake && Object.hasOwn(obj, snake) && obj[snake] !== undefined) return obj[snake];
  return undefined;
}

function parseFiniteNonNegative(value: unknown): number | null {
  if (typeof value === "number") {
    return Number.isFinite(value) && value >= 0 ? value : null;
  }
  if (typeof value === "string") {
    const trimmed = value.trim();
    if (!trimmed) return null;
    const parsed = Number(trimmed);
    return Number.isFinite(parsed) && parsed >= 0 ? parsed : null;
  }
  return null;
}

function parseSafeNonNegativeInt(value: unknown): number | null {
  const num = parseFiniteNonNegative(value);
  if (num === null) return null;
  const floored = Math.floor(num);
  return Number.isSafeInteger(floored) ? floored : null;
}

function parseOptionalString(value: unknown): string | null {
  if (typeof value !== "string") return null;
  return value.length > 0 ? value : null;
}

function parseBoolean(value: unknown): boolean | null {
  if (typeof value === "boolean") return value;
  return null;
}

function isTerminalState(state: ObservedJobState): boolean {
  return TERMINAL_JOB_STATES.has(state);
}

function isActiveState(state: ObservedJobState): boolean {
  return ACTIVE_JOB_STATES.has(state);
}

function normalizeObservedJobState(raw: unknown): ObservedJobState {
  if (typeof raw === "number") {
    switch (raw) {
      case 2:
        return "running";
      case 3:
        return "draining";
      case 4:
        return "succeeded";
      case 5:
        return "cancelled";
      case 6:
        return "paused";
      case 7:
        return "failed";
      default:
        return "unobserved";
    }
  }
  if (typeof raw !== "string") return "unobserved";
  const normalized = raw
    .trim()
    .toLowerCase()
    .replace(/^(task_state_|durable_job_state_|publication_job_state_|job_state_)/, "");
  switch (normalized) {
    case "pending":
    case "queued":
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
    case "canceled":
    case "cancelled":
      return "cancelled";
    case "failed":
      return "failed";
    default:
      return "unobserved";
  }
}

function normalizeObservationStatus(
  raw: unknown,
  fallbackState: ObservedJobState,
): ObservationLifecycleStatus {
  if (typeof raw === "number") {
    if (raw === 1) return "live";
    if (raw === 2) return "completed";
    if (raw === 3) return "inactive_unobserved";
  }
  if (typeof raw === "string") {
    const normalized = raw
      .trim()
      .toLowerCase()
      .replace(/^(progress_observation_status_|observation_lifecycle_status_)/, "");
    if (normalized === "live") return "live";
    if (normalized === "completed") return "completed";
    if (normalized === "inactive_unobserved") return "inactive_unobserved";
  }
  if (isTerminalState(fallbackState) || fallbackState === "paused") return "completed";
  if (fallbackState === "running" || fallbackState === "draining") return "live";
  return "inactive_unobserved";
}

function normalizeTaskPhase(raw: unknown, fallback = "unspecified"): string {
  if (typeof raw === "number") {
    const table: Readonly<Record<number, string>> = {
      1: "queued",
      2: "discover",
      3: "resolve",
      4: "probe",
      5: "source_download",
      6: "remux",
      7: "transcode",
      8: "transfer",
      9: "verify",
      10: "seal",
      11: "publish",
      12: "cleanup",
      13: "done",
      14: "paused",
      15: "cancelled",
      16: "failed",
    };
    return table[raw] ?? fallback;
  }
  if (typeof raw === "string") {
    const cleaned = raw.trim().toLowerCase().replace(/^task_phase_/, "");
    if (cleaned && cleaned !== "unspecified") return cleaned;
  }
  return fallback;
}

function normalizeTaskUnit(raw: unknown, fallback = "bytes"): string {
  if (typeof raw === "number") {
    const table: Readonly<Record<number, string>> = {
      1: "none",
      2: "bytes",
      3: "items",
      4: "media_microseconds",
    };
    return table[raw] ?? fallback;
  }
  if (typeof raw === "string") {
    const cleaned = raw.trim().toLowerCase().replace(/^task_unit_/, "");
    if (cleaned && cleaned !== "unspecified") return cleaned;
  }
  return fallback;
}

function normalizeTotalKind(raw: unknown, total: number | null): TotalKind {
  if (typeof raw === "number") {
    if (raw === 2) return "exact";
    if (raw === 3) return "estimated";
    if (raw === 1) return "unknown";
  }
  if (typeof raw === "string") {
    const cleaned = raw.trim().toLowerCase().replace(/^(task_total_kind_|total_kind_)/, "");
    if (cleaned === "exact" || cleaned === "estimated" || cleaned === "unknown") {
      return cleaned;
    }
  }
  return total !== null ? "exact" : "unknown";
}

function normalizeWaitingReason(raw: unknown): WaitingReason {
  if (typeof raw === "number") {
    const table: Readonly<Record<number, WaitingReason>> = {
      1: "none",
      2: "queued",
      3: "paused",
      4: "backoff",
      5: "stalled",
      6: "reused",
      7: "disconnected",
      8: "estimating",
    };
    return table[raw] ?? "none";
  }
  if (typeof raw === "string") {
    const cleaned = raw.trim().toLowerCase().replace(/^progress_waiting_reason_/, "");
    if (VALID_WAITING_REASONS.has(cleaned as WaitingReason)) {
      return cleaned as WaitingReason;
    }
  }
  return "none";
}

function normalizeRawEtaKind(raw: unknown): EtaKind | null {
  if (typeof raw !== "string") return null;
  const cleaned = raw.trim().toLowerCase();
  return VALID_ETA_KINDS.has(cleaned as EtaKind) ? (cleaned as EtaKind) : null;
}

function deriveEtaKind(
  rawEtaKind: EtaKind | null,
  params: {
    readonly state: ObservedJobState;
    readonly waitingReason: WaitingReason;
    readonly stale: boolean;
    readonly totalKind: TotalKind;
    readonly etaSeconds: number | null;
  },
): EtaKind {
  if (isTerminalState(params.state)) {
    return params.state === "succeeded" || rawEtaKind === "done" ? "done" : "unknown";
  }
  if (params.stale || params.waitingReason === "disconnected") return "disconnected";
  if (rawEtaKind) return rawEtaKind;
  if (params.waitingReason === "stalled") return "stalled";
  if (params.waitingReason === "paused" || params.state === "paused") return "paused";
  if (params.waitingReason === "queued" || params.state === "pending") return "queued";
  if (params.waitingReason === "backoff") return "backoff";
  if (params.waitingReason === "reused") return "reused";
  if (params.waitingReason === "estimating") return "estimating";
  if (params.etaSeconds !== null) {
    return params.totalKind === "estimated" ? "estimated" : "exact";
  }
  return "unknown";
}

function isTargetQueued(target: JobTargetRowState): boolean {
  return (
    target.status === "pending" ||
    target.phase.trim().toLowerCase() === "queued" ||
    target.waiting_reason === "queued" ||
    target.eta_kind === "queued"
  );
}

function isTargetTerminal(target: JobTargetRowState): boolean {
  if (target.status && isTerminalState(target.status)) return true;
  if (target.projected || target.excluded || target.failure_label != null) return true;
  return TERMINAL_TARGET_PHASES.has(target.phase.trim().toLowerCase());
}

function clampJobDisplayPercent(
  state: ObservedJobState,
  totalKind: TotalKind,
  displayPercent: number | null,
  exactPercent: number | null,
): number | null {
  if (state === "succeeded") return 100;
  if (totalKind === "unknown") return null;
  const source = displayPercent ?? (exactPercent !== null ? Math.floor(exactPercent) : null);
  if (source === null || !Number.isFinite(source)) return null;
  return Math.max(0, Math.min(99, Math.floor(source)));
}

function mapConnectErrorCode(code: string | null, httpStatus: number): UiErrorCode {
  switch (code) {
    case "invalid_argument":
    case "out_of_range":
      return "invalid_argument";
    case "not_found":
      return "not_found";
    case "already_exists":
    case "aborted":
    case "conflict":
      return "conflict";
    case "permission_denied":
      return "permission_denied";
    case "unauthenticated":
      return "unauthenticated";
    case "failed_precondition":
      return "failed_precondition";
    case "resource_exhausted":
      return "resource_exhausted";
    case "unavailable":
      return "unavailable";
    case "deadline_exceeded":
      return "deadline_exceeded";
    case "canceled":
    case "cancelled":
      return "cancelled";
    case "unimplemented":
      return "unsupported";
    default:
      break;
  }
  if (httpStatus === 401) return "unauthenticated";
  if (httpStatus === 403) return "permission_denied";
  if (httpStatus === 404) return "not_found";
  if (httpStatus === 400) return "invalid_argument";
  if (httpStatus === 409) return "conflict";
  if (httpStatus === 429) return "resource_exhausted";
  if (httpStatus === 501) return "unsupported";
  if (httpStatus === 504) return "deadline_exceeded";
  if (httpStatus >= 500 || httpStatus === 0) return "unavailable";
  return "internal";
}

function makeUiError(code: UiErrorCode, message: string, retryable?: boolean): UiError {
  return {
    code,
    message,
    ...(retryable !== undefined ? { retryable } : {}),
  };
}

class ManagementRpcError extends Error {
  readonly uiError: UiError;

  constructor(uiError: UiError) {
    super(uiError.message);
    this.name = "ManagementRpcError";
    this.uiError = uiError;
  }
}

/**
 * Per-job / per-target observation watermark guard matching
 * `crates/trove-ui/src/management_ops/activity.rs` (`ObservationGuard`).
 */
class ObservationGuard {
  private active: ObservationWatermark | null = null;
  private readonly retiredIds = new Set<string>();
  private readonly retiredOrder: string[] = [];
  private readonly idBindings = new Map<string, { readonly generation: number; readonly attempt: number }>();

  hasLiveObservation(): boolean {
    return this.active !== null;
  }

  currentWatermark(): ObservationWatermark | null {
    return this.active;
  }

  isRetired(obsId: string): boolean {
    return obsId.length > 0 && this.retiredIds.has(obsId);
  }

  private retireId(obsId: string): void {
    if (!obsId || this.retiredIds.has(obsId)) return;
    this.retiredIds.add(obsId);
    this.retiredOrder.push(obsId);
    while (this.retiredOrder.length > MAX_RETIRED_OBSERVATION_IDS) {
      const evicted = this.retiredOrder.shift();
      if (evicted !== undefined) {
        this.retiredIds.delete(evicted);
        this.idBindings.delete(evicted);
      }
    }
  }

  private bindId(obsId: string, generation: number, attempt: number): void {
    if (!obsId || this.idBindings.has(obsId)) return;
    this.idBindings.set(obsId, { generation, attempt });
  }

  accept(incoming: ObservationWatermark): boolean {
    const obsId = incoming.observation_id;
    if (obsId && this.retiredIds.has(obsId)) {
      return false;
    }
    if (obsId) {
      const bound = this.idBindings.get(obsId);
      if (bound && (bound.generation !== incoming.generation || bound.attempt !== incoming.attempt)) {
        return false;
      }
    }

    if (this.active) {
      const current = this.active;
      if (incoming.generation < current.generation) return false;
      if (incoming.generation > current.generation) {
        if (current.observation_id && current.observation_id !== obsId) {
          this.retireId(current.observation_id);
        }
        this.bindId(obsId, incoming.generation, incoming.attempt);
        this.active = { ...incoming };
        return true;
      }
      if (incoming.attempt > 0 && incoming.attempt < current.attempt) return false;
      if (incoming.attempt > current.attempt) {
        if (current.observation_id && current.observation_id !== obsId) {
          this.retireId(current.observation_id);
        }
        this.bindId(obsId, incoming.generation, incoming.attempt);
        this.active = { ...incoming };
        return true;
      }
      if (obsId === current.observation_id) {
        if (incoming.sequence < current.sequence) return false;
        this.active = { ...incoming };
        return true;
      }
      if (!obsId && current.observation_id) {
        return false;
      }
      if (current.observation_id) {
        this.retireId(current.observation_id);
      }
      this.bindId(obsId, incoming.generation, incoming.attempt);
      this.active = { ...incoming };
      return true;
    }

    this.bindId(obsId, incoming.generation, incoming.attempt);
    this.active = { ...incoming };
    return true;
  }

  retireForNewerAttempt(newAttempt: number): void {
    if (this.active && newAttempt > this.active.attempt) {
      this.retireId(this.active.observation_id);
      this.active = null;
    }
  }
}

interface SharedObservationRuntime {
  readonly key: JobObservationKey;
  readonly observers: Set<string>;
  controller: AbortController | null;
  disconnectedAtMs: number | null;
  lastFrameReceivedAtMs: number | null;
  lastServerSampledAtMs: number | null;
  reconnectAttempts: number;
  reconnectTimer: ReturnType<typeof setTimeout> | null;
  lastCompletedStatus: ObservationLifecycleStatus | null;
}

function mapWireStageMeter(raw: unknown): StageMeterView {
  const obj = isObject(raw) ? raw : {};
  const total = parseSafeNonNegativeInt(getField(obj, "total"));
  const totalKind = normalizeTotalKind(getField(obj, "totalKind", "total_kind"), total);
  const waitingReason = normalizeWaitingReason(getField(obj, "waitingReason", "waiting_reason"));
  const ratePerSec = parseFiniteNonNegative(getField(obj, "ratePerSec", "rate_per_sec"));
  const etaSeconds = parseSafeNonNegativeInt(getField(obj, "etaSeconds", "eta_seconds"));
  const rawEtaKind = normalizeRawEtaKind(getField(obj, "etaKind", "eta_kind"));
  const etaKind = deriveEtaKind(rawEtaKind, {
    state: "running",
    waitingReason,
    stale: waitingReason === "disconnected",
    totalKind,
    etaSeconds,
  });

  return {
    phase: normalizeTaskPhase(getField(obj, "phase") ?? getField(obj, "stage"), "transfer"),
    unit: normalizeTaskUnit(getField(obj, "unit"), "bytes"),
    stage_instance: parseSafeNonNegativeInt(getField(obj, "stageInstance", "stage_instance")) ?? 0,
    completed: parseSafeNonNegativeInt(getField(obj, "completed")) ?? 0,
    total,
    total_kind: totalKind,
    percent:
      totalKind === "unknown"
        ? null
        : parseFiniteNonNegative(getField(obj, "percent")),
    rate_per_sec: ratePerSec,
    eta_seconds: etaSeconds,
    eta_kind: etaKind,
    eta_basis: parseOptionalString(getField(obj, "etaBasis", "eta_basis")) ?? "stage",
    waiting_reason: waitingReason,
    bytes_retried: parseSafeNonNegativeInt(getField(obj, "bytesRetried", "bytes_retried")) ?? 0,
  };
}

function mapWireActiveTarget(raw: unknown, fallbackAttempt: number): JobTargetRowState | null {
  if (!isObject(raw)) return null;
  const targetKey = parseOptionalString(getField(raw, "targetKey", "target_key"));
  if (!targetKey) return null;

  const stageObj = isObject(getField(raw, "stage")) ? (getField(raw, "stage") as JsonObject) : null;
  const wmObj = isObject(getField(raw, "watermark")) ? (getField(raw, "watermark") as JsonObject) : null;

  const attempt =
    parseSafeNonNegativeInt(getField(wmObj, "attempt") ?? getField(raw, "attempt")) ?? fallbackAttempt;
  const generation =
    parseSafeNonNegativeInt(getField(wmObj, "generation") ?? getField(raw, "generation")) ?? 1;
  const sequence =
    parseSafeNonNegativeInt(getField(wmObj, "sequence") ?? getField(raw, "sequence")) ?? 0;
  const stageInstance =
    parseSafeNonNegativeInt(
      getField(wmObj, "stageInstance", "stage_instance") ??
        getField(raw, "stageInstance", "stage_instance") ??
        getField(stageObj, "stageInstance", "stage_instance"),
    ) ?? 0;
  const observationId =
    parseOptionalString(
      getField(wmObj, "observationId", "observation_id") ??
        getField(raw, "observationId", "observation_id"),
    ) ?? "";

  const completed =
    parseSafeNonNegativeInt(
      getField(stageObj, "completed") ??
        getField(raw, "completed") ??
        getField(raw, "receivedBytes", "received_bytes"),
    ) ?? 0;
  const total = parseSafeNonNegativeInt(
    getField(stageObj, "total") ??
      getField(raw, "total") ??
      getField(raw, "receivedTotal", "received_total"),
  );
  const totalKind = normalizeTotalKind(
    getField(raw, "totalKind", "total_kind") ?? getField(stageObj, "totalKind", "total_kind"),
    total,
  );
  const phase = normalizeTaskPhase(getField(stageObj, "phase") ?? getField(raw, "phase"), "transfer");
  const unit = normalizeTaskUnit(getField(stageObj, "unit") ?? getField(raw, "unit"), "bytes");
  const waitingReason = normalizeWaitingReason(getField(raw, "waitingReason", "waiting_reason"));
  const observationStale = Boolean(
    getField(raw, "observationStale", "observation_stale") || waitingReason === "disconnected",
  );
  const rawStatus = getField(raw, "status");
  const status: ObservedJobState =
    rawStatus !== undefined
      ? normalizeObservedJobState(rawStatus)
      : phase === "done"
        ? "succeeded"
        : phase === "failed"
          ? "failed"
          : phase === "cancelled"
            ? "cancelled"
            : phase === "paused" || waitingReason === "paused"
              ? "paused"
              : phase === "queued" || waitingReason === "queued"
                ? "pending"
                : "running";

  const ratePerSec = observationStale
    ? null
    : parseFiniteNonNegative(getField(raw, "ratePerSec", "rate_per_sec"));
  const etaSeconds = observationStale
    ? null
    : parseSafeNonNegativeInt(getField(raw, "etaSeconds", "eta_seconds"));
  const rawEtaKind = normalizeRawEtaKind(getField(raw, "etaKind", "eta_kind"));
  const etaKind = deriveEtaKind(rawEtaKind, {
    state: status,
    waitingReason,
    stale: observationStale,
    totalKind,
    etaSeconds,
  });

  const rawStageMeters = getField(raw, "stageMeters", "stage_meters");
  const stageMeters = Array.isArray(rawStageMeters) ? rawStageMeters.map(mapWireStageMeter) : [];

  return {
    target_key: targetKey,
    name: parseOptionalString(getField(raw, "name")) ?? targetKey,
    media_kind: parseOptionalString(getField(raw, "mediaKind", "media_kind")) ?? "file",
    directory: Boolean(getField(raw, "directory")),
    status,
    watermark: {
      attempt,
      generation,
      sequence,
      stage_instance: stageInstance,
      observation_id: observationId,
    },
    phase,
    unit,
    completed,
    total,
    total_kind: totalKind,
    percent:
      totalKind === "unknown"
        ? null
        : parseFiniteNonNegative(getField(stageObj, "percent") ?? getField(raw, "percent")),
    rate_per_sec: ratePerSec,
    eta_seconds: etaSeconds,
    eta_kind: etaKind,
    eta_basis: parseOptionalString(getField(raw, "etaBasis", "eta_basis")) ?? "target",
    waiting_reason: waitingReason,
    bytes_retried: parseSafeNonNegativeInt(getField(raw, "bytesRetried", "bytes_retried")) ?? 0,
    sealed: Boolean(getField(raw, "sealed")),
    projected: Boolean(getField(raw, "projected")),
    excluded: Boolean(getField(raw, "excluded")),
    observation_stale: observationStale,
    awaiting_durable_reconcile: false,
    failure_label: parseOptionalString(getField(raw, "failureLabel", "failure_label")),
    stage_meters: stageMeters,
  };
}

function mapWireDurableTarget(raw: unknown): JobTargetRowState | null {
  if (!isObject(raw)) return null;
  const targetKey = parseOptionalString(getField(raw, "targetKey", "target_key"));
  if (!targetKey) return null;

  const directory = Boolean(getField(raw, "directory"));
  const failureObj = isObject(getField(raw, "failure")) ? (getField(raw, "failure") as JsonObject) : null;
  const failureLabel =
    parseOptionalString(getField(raw, "failureLabel", "failure_label")) ??
    parseOptionalString(getField(failureObj, "diagnosticLabel", "diagnostic_label")) ??
    parseOptionalString(getField(failureObj, "message"));
  const sealed = Boolean(getField(raw, "sealed"));
  const projected = Boolean(getField(raw, "projected"));
  const excluded = Boolean(getField(raw, "excluded"));

  const total = parseSafeNonNegativeInt(getField(raw, "total"));
  const totalKind = normalizeTotalKind(getField(raw, "totalKind", "total_kind"), total);
  const rawPhase = normalizeTaskPhase(getField(raw, "phase"), "");
  const phase =
    rawPhase ||
    (failureLabel ? "failed" : projected ? "done" : excluded ? "skipped" : sealed ? "publish" : "queued");
  const waitingReason = normalizeWaitingReason(getField(raw, "waitingReason", "waiting_reason"));
  const rawStatus = getField(raw, "status");
  let status: ObservedJobState;
  if (rawStatus !== undefined) {
    status = normalizeObservedJobState(rawStatus);
  } else if (failureLabel || phase === "failed") {
    status = "failed";
  } else if (phase === "cancelled" || phase === "canceled") {
    status = "cancelled";
  } else if (projected || phase === "done" || phase === "succeeded" || phase === "completed") {
    status = "succeeded";
  } else if (phase === "paused" || waitingReason === "paused") {
    status = "paused";
  } else if (phase === "queued" || waitingReason === "queued") {
    status = "pending";
  } else {
    status = "running";
  }

  const terminal = isTerminalState(status) || TERMINAL_TARGET_PHASES.has(phase);
  const observationStale = !terminal && Boolean(getField(raw, "observationStale", "observation_stale"));
  const ratePerSec = terminal || observationStale
    ? null
    : parseFiniteNonNegative(getField(raw, "ratePerSec", "rate_per_sec"));
  const etaSeconds = terminal || observationStale
    ? null
    : parseSafeNonNegativeInt(getField(raw, "etaSeconds", "eta_seconds"));
  const rawEtaKind = normalizeRawEtaKind(getField(raw, "etaKind", "eta_kind"));
  const etaKind = deriveEtaKind(rawEtaKind, {
    state: status,
    waitingReason: terminal ? "none" : waitingReason,
    stale: observationStale,
    totalKind,
    etaSeconds,
  });

  const rawStageMeters = getField(raw, "stageMeters", "stage_meters");
  const stageMeters = Array.isArray(rawStageMeters) ? rawStageMeters.map(mapWireStageMeter) : [];

  return {
    target_key: targetKey,
    name: parseOptionalString(getField(raw, "name")) ?? targetKey,
    media_kind:
      parseOptionalString(getField(raw, "mediaKind", "media_kind")) ??
      (directory ? "directory" : "file"),
    directory,
    status,
    watermark: {
      attempt: parseSafeNonNegativeInt(getField(raw, "attempt")) ?? 0,
      generation: parseSafeNonNegativeInt(getField(raw, "generation")) ?? 0,
      sequence: parseSafeNonNegativeInt(getField(raw, "sequence")) ?? 0,
      stage_instance: parseSafeNonNegativeInt(getField(raw, "stageInstance", "stage_instance")) ?? 0,
      observation_id: parseOptionalString(getField(raw, "observationId", "observation_id")) ?? "",
    },
    phase,
    unit: normalizeTaskUnit(getField(raw, "unit"), "bytes"),
    completed:
      parseSafeNonNegativeInt(getField(raw, "completed")) ??
      parseSafeNonNegativeInt(getField(raw, "stagedBytes", "staged_bytes")) ??
      parseSafeNonNegativeInt(getField(raw, "highWaterBytes", "high_water_bytes")) ??
      0,
    total,
    total_kind: totalKind,
    percent:
      totalKind === "unknown"
        ? null
        : parseFiniteNonNegative(getField(raw, "percent")) ?? (status === "succeeded" ? 100 : null),
    rate_per_sec: ratePerSec,
    eta_seconds: etaSeconds,
    eta_kind: etaKind,
    eta_basis: parseOptionalString(getField(raw, "etaBasis", "eta_basis")) ?? "target",
    waiting_reason: terminal ? "none" : waitingReason,
    bytes_retried: parseSafeNonNegativeInt(getField(raw, "bytesRetried", "bytes_retried")) ?? 0,
    sealed,
    projected,
    excluded,
    observation_stale: observationStale,
    awaiting_durable_reconcile: false,
    failure_label: failureLabel,
    stage_meters: stageMeters,
  };
}

function applyJobCapabilities(
  job: JobRowState,
  canControlJobs: boolean,
  explicitCaps?: {
    readonly pause?: boolean | null;
    readonly resume?: boolean | null;
    readonly cancel?: boolean | null;
    readonly retry?: boolean | null;
  },
): JobRowState {
  const state = job.progress.state;
  const terminal = isTerminalState(state);
  const pauseEligible = state === "pending" || state === "running";
  const resumeEligible = state === "paused";
  const retryEligible = state === "failed" || state === "cancelled";

  const supportsPause =
    canControlJobs &&
    !terminal &&
    pauseEligible &&
    (explicitCaps?.pause !== undefined && explicitCaps.pause !== null
      ? explicitCaps.pause
      : true);
  const supportsResume =
    canControlJobs &&
    !terminal &&
    resumeEligible &&
    (explicitCaps?.resume !== undefined && explicitCaps.resume !== null
      ? explicitCaps.resume
      : true);
  const supportsCancel =
    canControlJobs &&
    !terminal &&
    state !== "unobserved" &&
    (explicitCaps?.cancel !== undefined && explicitCaps.cancel !== null
      ? explicitCaps.cancel
      : true);
  const supportsRetry =
    canControlJobs &&
    (explicitCaps?.retry !== undefined && explicitCaps.retry !== null
      ? explicitCaps.retry && terminal
      : retryEligible);

  return {
    ...job,
    supports_pause: supportsPause,
    supports_resume: supportsResume,
    supports_cancel: supportsCancel,
    supports_retry: supportsRetry,
    can_pause: supportsPause,
    can_resume: supportsResume,
    can_cancel: supportsCancel,
    can_retry: supportsRetry,
  };
}

function clearTargetLiveRates(
  target: JobTargetRowState,
  markUnobserved: boolean,
): JobTargetRowState {
  const nextMeters: StageMeterView[] = target.stage_meters.map((stage) => ({
    ...stage,
    rate_per_sec: null,
    eta_seconds: null,
    eta_kind: stage.waiting_reason === "disconnected" ? "unknown" : (stage.eta_kind ?? "unknown"),
    waiting_reason: stage.waiting_reason === "disconnected" ? "none" : stage.waiting_reason,
  }));
  return {
    ...target,
    ...(markUnobserved ? { status: "unobserved" as const, awaiting_durable_reconcile: true } : {}),
    rate_per_sec: null,
    eta_seconds: null,
    eta_kind: "unknown",
    observation_stale: false,
    waiting_reason: "none",
    stage_meters: nextMeters,
  };
}

function markStageMeterDisconnected(meter: StageMeterView): StageMeterView {
  return {
    ...meter,
    rate_per_sec: null,
    eta_seconds: null,
    eta_kind: "disconnected",
    waiting_reason: "disconnected",
  };
}

function markTargetDisconnected(target: JobTargetRowState): JobTargetRowState {
  if (isTargetTerminal(target)) return target;
  return {
    ...target,
    observation_stale: true,
    rate_per_sec: null,
    eta_seconds: null,
    eta_kind: "disconnected",
    waiting_reason: "disconnected",
    stage_meters: target.stage_meters.map(markStageMeterDisconnected),
  };
}

function markJobProgressDisconnected(progress: JobProgressView): JobProgressView {
  if (isTerminalState(progress.state)) return progress;
  return {
    ...progress,
    observation_stale: true,
    rate_per_sec: null,
    eta_seconds: null,
    eta_kind: "disconnected",
    waiting_reason: "disconnected",
    stage_meters: progress.stage_meters.map(markStageMeterDisconnected),
  };
}

function mapWireJobToRow(
  raw: unknown,
  nodeId: string,
  workspaceId: string,
  canControlJobs: boolean,
): {
  readonly row: JobRowState;
  readonly explicitCaps: {
    readonly pause: boolean | null;
    readonly resume: boolean | null;
    readonly cancel: boolean | null;
    readonly retry: boolean | null;
  };
} | null {
  if (!isObject(raw)) return null;
  const runCommandId =
    parseOptionalString(getField(raw, "commandId", "command_id")) ??
    parseOptionalString(getField(raw, "runCommandId", "run_command_id"));
  if (!runCommandId) return null;

  const jobWorkspaceId =
    parseOptionalString(getField(raw, "workspaceId", "workspace_id")) ?? workspaceId;
  const providerId = parseOptionalString(getField(raw, "providerId", "provider_id")) ?? "";
  const state = normalizeObservedJobState(getField(raw, "state"));
  const attempt = parseSafeNonNegativeInt(getField(raw, "attempt")) ?? 0;
  const durableRevision = parseSafeNonNegativeInt(getField(raw, "revision") ?? getField(raw, "durableRevision", "durable_revision"));

  const bytesDoneTotal =
    parseSafeNonNegativeInt(getField(raw, "bytesDoneTotal", "bytes_done_total")) ??
    parseSafeNonNegativeInt(getField(raw, "publishedBytes", "published_bytes")) ??
    0;
  const knownBytes = parseSafeNonNegativeInt(getField(raw, "knownBytes", "known_bytes")) ?? 0;
  const filesWithoutSize =
    parseSafeNonNegativeInt(getField(raw, "filesWithoutSize", "files_without_size")) ?? 0;
  const directoriesPending =
    parseSafeNonNegativeInt(getField(raw, "directoriesPending", "directories_pending")) ?? 0;
  const total = knownBytes > 0 ? knownBytes : null;
  const totalKind: TotalKind =
    knownBytes > 0
      ? filesWithoutSize === 0 && directoriesPending === 0
        ? "exact"
        : "estimated"
      : "unknown";
  const exactPercent = knownBytes > 0 ? (bytesDoneTotal / knownBytes) * 100 : null;
  const displayPercent = clampJobDisplayPercent(state, totalKind, null, exactPercent);
  const waitingReason: WaitingReason =
    state === "paused" ? "paused" : state === "pending" ? "queued" : "none";
  const observationStatus: ObservationLifecycleStatus = isTerminalState(state)
    ? "completed"
    : state === "running" || state === "draining"
      ? "live"
      : "inactive_unobserved";

  const explicitCaps = {
    pause: parseBoolean(getField(raw, "canPause", "can_pause") ?? getField(raw, "supportsPause", "supports_pause")),
    resume: parseBoolean(getField(raw, "canResume", "can_resume") ?? getField(raw, "supportsResume", "supports_resume")),
    cancel: parseBoolean(getField(raw, "canCancel", "can_cancel") ?? getField(raw, "supportsCancel", "supports_cancel")),
    retry: parseBoolean(getField(raw, "canRetry", "can_retry") ?? getField(raw, "supportsRetry", "supports_retry")),
  };

  const targetsKnown = parseSafeNonNegativeInt(getField(raw, "targets")) ?? 0;

  const baseRow: JobRowState = {
    run_command_id: runCommandId,
    namespace: parseOptionalString(getField(raw, "namespace")) ?? "trove",
    workspace_id: jobWorkspaceId,
    node_id: parseOptionalString(getField(raw, "nodeId", "node_id")) ?? nodeId,
    name:
      parseOptionalString(getField(raw, "name")) ??
      (providerId ? `${providerId} (${runCommandId})` : runCommandId),
    provider_id: providerId,
    durable_revision: durableRevision,
    progress: {
      // Keep durable revision strictly separate from live observation generation (generation = 0).
      watermark: {
        attempt,
        generation: 0,
        sequence: 0,
        stage_instance: 0,
        observation_id: "",
      },
      observation_status: observationStatus,
      state,
      phase:
        parseOptionalString(getField(raw, "phase")) ??
        (state === "succeeded" ? "done" : state),
      completed: bytesDoneTotal,
      total,
      total_kind: totalKind,
      exact_percent: exactPercent,
      display_percent: displayPercent,
      bytes_retried: parseSafeNonNegativeInt(getField(raw, "bytesRetried", "bytes_retried")) ?? 0,
      rate_per_sec: null,
      eta_seconds: null,
      eta_kind: deriveEtaKind(null, {
        state,
        waitingReason,
        stale: false,
        totalKind,
        etaSeconds: null,
      }),
      eta_basis: "",
      waiting_reason: waitingReason,
      observation_stale: false,
      targets_known: targetsKnown,
      targets_done: parseSafeNonNegativeInt(getField(raw, "publishedFiles", "published_files")) ?? 0,
      targets_final: directoriesPending === 0,
      last_sample_at_ms: 0,
      stage_meters: [],
    },
    expanded: false,
    targets: {},
    next_target_cursor: null,
    has_more_targets: targetsKnown > 0,
    supports_pause: false,
    supports_resume: false,
    supports_cancel: false,
    supports_retry: false,
    error_id: parseOptionalString(getField(raw, "errorId", "error_id")),
  };

  return {
    row: applyJobCapabilities(baseRow, canControlJobs, explicitCaps),
    explicitCaps,
  };
}

function mapWireProgressFrame(
  raw: unknown,
): {
  readonly observationStatus: ObservationLifecycleStatus;
  readonly progress: JobProgressView;
  readonly activeTargets: readonly JobTargetRowState[];
  readonly serverSampledAtMs: number;
  readonly explicitCaps: {
    readonly pause: boolean | null;
    readonly resume: boolean | null;
    readonly cancel: boolean | null;
    readonly retry: boolean | null;
  };
  readonly errorId: string | null;
} | null {
  if (!isObject(raw)) return null;

  const rawState = getField(raw, "state");
  const rawDurableState = getField(raw, "durableState", "durable_state");
  let state = normalizeObservedJobState(rawState);
  if (state === "unobserved" && rawDurableState !== undefined) {
    state = normalizeObservedJobState(rawDurableState);
  }
  const observationStatus = normalizeObservationStatus(
    getField(raw, "observationStatus", "observation_status"),
    state,
  );

  const wmObj = isObject(getField(raw, "watermark")) ? (getField(raw, "watermark") as JsonObject) : null;
  const attempt =
    parseSafeNonNegativeInt(getField(wmObj, "attempt") ?? getField(raw, "attempt")) ?? 1;
  const generation =
    parseSafeNonNegativeInt(getField(wmObj, "generation") ?? getField(raw, "generation")) ?? 1;
  const sequence =
    parseSafeNonNegativeInt(getField(wmObj, "sequence") ?? getField(raw, "sequence")) ?? 0;
  const stageInstance =
    parseSafeNonNegativeInt(
      getField(wmObj, "stageInstance", "stage_instance") ??
        getField(raw, "stageInstance", "stage_instance"),
    ) ?? 0;
  const observationId =
    parseOptionalString(
      getField(wmObj, "observationId", "observation_id") ??
        getField(raw, "observationId", "observation_id"),
    ) ?? "";

  const completed =
    parseSafeNonNegativeInt(
      getField(raw, "bytesDoneTotal", "bytes_done_total") ??
        getField(raw, "completed") ??
        getField(raw, "receivedBytes", "received_bytes"),
    ) ?? 0;
  const total = parseSafeNonNegativeInt(
    getField(raw, "bytesTotal", "bytes_total") ?? getField(raw, "total"),
  );
  const totalKind = normalizeTotalKind(getField(raw, "totalKind", "total_kind"), total);
  const exactPercent =
    totalKind === "unknown" && state !== "succeeded"
      ? null
      : parseFiniteNonNegative(getField(raw, "exactPercent", "exact_percent"));
  const rawDisplayPercent =
    totalKind === "unknown" && state !== "succeeded"
      ? null
      : parseFiniteNonNegative(
          getField(raw, "displayPercent", "display_percent") ?? getField(raw, "percent"),
        );
  const displayPercent = clampJobDisplayPercent(state, totalKind, rawDisplayPercent, exactPercent);

  const waitingReason = normalizeWaitingReason(getField(raw, "waitingReason", "waiting_reason"));
  const terminal = isTerminalState(state);
  const observationStale =
    !terminal &&
    (Boolean(getField(raw, "observationStale", "observation_stale")) ||
      waitingReason === "disconnected");

  const ratePerSec =
    terminal || observationStale || waitingReason === "paused" || waitingReason === "queued" || waitingReason === "backoff"
      ? null
      : parseFiniteNonNegative(getField(raw, "ratePerSec", "rate_per_sec"));
  const etaSeconds =
    terminal || observationStale || waitingReason === "stalled" || waitingReason === "paused" || waitingReason === "queued" || waitingReason === "backoff"
      ? null
      : parseSafeNonNegativeInt(getField(raw, "etaSeconds", "eta_seconds"));
  const rawEtaKind = normalizeRawEtaKind(getField(raw, "etaKind", "eta_kind"));
  const etaKind = deriveEtaKind(rawEtaKind, {
    state,
    waitingReason: terminal ? "none" : waitingReason,
    stale: observationStale,
    totalKind,
    etaSeconds,
  });

  const rawStageMeters = getField(raw, "stageMeters", "stage_meters");
  const stageMeters = Array.isArray(rawStageMeters) ? rawStageMeters.map(mapWireStageMeter) : [];

  const rawActiveTargets = getField(raw, "activeTargets", "active_targets");
  const activeTargets: JobTargetRowState[] = [];
  if (Array.isArray(rawActiveTargets)) {
    for (const item of rawActiveTargets) {
      const mapped = mapWireActiveTarget(item, attempt);
      if (mapped) activeTargets.push(mapped);
    }
  }

  const serverSampledAtMs =
    parseSafeNonNegativeInt(getField(raw, "sampledAtMs", "sampled_at_ms")) ?? 0;

  const progress: JobProgressView = {
    watermark: {
      attempt,
      generation,
      sequence,
      stage_instance: stageInstance,
      observation_id: observationId,
    },
    observation_status: observationStatus,
    state,
    phase: normalizeTaskPhase(getField(raw, "phase"), state === "succeeded" ? "done" : state),
    completed,
    total,
    total_kind: totalKind,
    exact_percent: exactPercent,
    display_percent: displayPercent,
    bytes_retried: parseSafeNonNegativeInt(getField(raw, "bytesRetried", "bytes_retried")) ?? 0,
    rate_per_sec: ratePerSec,
    eta_seconds: etaSeconds,
    eta_kind: etaKind,
    eta_basis: parseOptionalString(getField(raw, "etaBasis", "eta_basis")) ?? "overall",
    waiting_reason: terminal ? "none" : waitingReason,
    observation_stale: observationStale,
    targets_known: parseSafeNonNegativeInt(getField(raw, "targetsKnown", "targets_known")) ?? activeTargets.length,
    targets_done: parseSafeNonNegativeInt(getField(raw, "targetsDone", "targets_done")) ?? 0,
    targets_final: Boolean(getField(raw, "targetsFinal", "targets_final")),
    last_sample_at_ms: serverSampledAtMs,
    stage_meters: stageMeters,
  };

  return {
    observationStatus,
    progress,
    activeTargets,
    serverSampledAtMs,
    explicitCaps: {
      pause: parseBoolean(getField(raw, "canPause", "can_pause") ?? getField(raw, "supportsPause", "supports_pause")),
      resume: parseBoolean(getField(raw, "canResume", "can_resume") ?? getField(raw, "supportsResume", "supports_resume")),
      cancel: parseBoolean(getField(raw, "canCancel", "can_cancel") ?? getField(raw, "supportsCancel", "supports_cancel")),
      retry: parseBoolean(getField(raw, "canRetry", "can_retry") ?? getField(raw, "supportsRetry", "supports_retry")),
    },
    errorId: parseOptionalString(getField(raw, "errorId", "error_id")),
  };
}

function normalizeCoverage(raw: unknown): ResultsCoverage {
  if (typeof raw !== "string") return "live";
  switch (raw.trim().toLowerCase()) {
    case "complete":
      return "complete";
    case "partial":
      return "partial";
    case "expired":
      return "expired";
    case "evicted":
      return "evicted";
    case "unavailable":
      return "unavailable";
    default:
      return "live";
  }
}

function foldJobResultsResponse(
  prev: ViewThisBatchState,
  raw: unknown,
): ViewThisBatchState {
  const obj = isObject(raw) ? raw : {};
  let coverage = normalizeCoverage(getField(obj, "coverage"));
  const nextCursor = parseOptionalString(getField(obj, "next"));
  const hasMore = nextCursor !== null;

  const fileIds = new Set(prev.imported_file_ids);
  const workIds = new Set(prev.imported_work_ids);
  const missingTargets = new Set(prev.missing_mapping_targets);
  const unownedIds = new Set(prev.unowned_file_ids);
  const lagIds = new Set(prev.sync_lag_file_ids);

  let processedCount = prev.processed_count;
  let addedProjected = prev.added_projected_files;
  let updatedProjected = prev.updated_projected_files;
  let unchangedCount = prev.unchanged_count;
  let confirmedSkipCount = prev.confirmed_skip_count;
  let skippedCount = prev.skipped_count;
  let failedCount = prev.failed_count;
  let quarantinedCount = prev.quarantined_count;
  let directoryCount = prev.directory_count;
  let totalTargets = prev.total_targets;
  let importedFileTotal = prev.imported_file_total;
  let importedWorkTotal = prev.imported_work_total;
  let hasAuthoritativeSummary = prev.has_authoritative_summary;

  const summaryObj = isObject(getField(obj, "summary")) ? (getField(obj, "summary") as JsonObject) : null;
  if (summaryObj) {
    processedCount = parseSafeNonNegativeInt(getField(summaryObj, "processedCount", "processed_count")) ?? 0;
    addedProjected = parseSafeNonNegativeInt(getField(summaryObj, "addedProjectedFiles", "added_projected_files")) ?? 0;
    updatedProjected = parseSafeNonNegativeInt(getField(summaryObj, "updatedProjectedFiles", "updated_projected_files")) ?? 0;
    importedFileTotal = parseSafeNonNegativeInt(getField(summaryObj, "importedFileCount", "imported_file_count")) ?? 0;
    importedWorkTotal = parseSafeNonNegativeInt(getField(summaryObj, "importedWorkCount", "imported_work_count")) ?? 0;
    unchangedCount = parseSafeNonNegativeInt(getField(summaryObj, "unchangedCount", "unchanged_count")) ?? 0;
    confirmedSkipCount = parseSafeNonNegativeInt(getField(summaryObj, "confirmedSkipCount", "confirmed_skip_count")) ?? 0;
    skippedCount = parseSafeNonNegativeInt(getField(summaryObj, "skippedCount", "skipped_count")) ?? 0;
    failedCount = parseSafeNonNegativeInt(getField(summaryObj, "failedCount", "failed_count")) ?? 0;
    quarantinedCount = parseSafeNonNegativeInt(getField(summaryObj, "quarantinedCount", "quarantined_count")) ?? 0;
    directoryCount = parseSafeNonNegativeInt(getField(summaryObj, "directoryCount", "directory_count")) ?? 0;
    totalTargets = parseSafeNonNegativeInt(getField(summaryObj, "totalTargets", "total_targets")) ?? 0;
    hasAuthoritativeSummary = true;
    if (Boolean(getField(summaryObj, "resultsExpired", "results_expired"))) {
      coverage = "expired";
    }
    const sumFiles = getField(summaryObj, "importedFileIds", "imported_file_ids");
    if (Array.isArray(sumFiles)) {
      for (const id of sumFiles) {
        if (typeof id === "string" && id) fileIds.add(id);
      }
    }
    const sumWorks = getField(summaryObj, "importedWorkIds", "imported_work_ids");
    if (Array.isArray(sumWorks)) {
      for (const id of sumWorks) {
        if (typeof id === "string" && id) workIds.add(id);
      }
    }
  }

  const accumulate = !summaryObj && !hasAuthoritativeSummary;
  const rawResults = getField(obj, "results");
  if (Array.isArray(rawResults)) {
    for (const item of rawResults) {
      if (!isObject(item)) continue;
      if (accumulate) processedCount += 1;
      const targetKey = parseOptionalString(getField(item, "targetKey", "target_key")) ?? "";
      const directory = Boolean(getField(item, "directory"));
      const quarantined = Boolean(getField(item, "quarantined"));
      const projected = Boolean(getField(item, "projected"));
      const outcomeRaw = String(getField(item, "outcomeKind", "outcome_kind") ?? getField(item, "outcome") ?? "")
        .trim()
        .toLowerCase()
        .replace(/^job_result_outcome_/, "");

      if (quarantined || outcomeRaw === "quarantined") {
        if (accumulate) quarantinedCount += 1;
        continue;
      }
      if (directory || outcomeRaw === "directory") {
        if (accumulate) directoryCount += 1;
        continue;
      }
      if (outcomeRaw === "added" || outcomeRaw === "created" || outcomeRaw === "published" || outcomeRaw === "updated") {
        if (!projected) {
          if (targetKey) missingTargets.add(targetKey);
          continue;
        }
        if (accumulate) {
          if (outcomeRaw === "updated") updatedProjected += 1;
          else addedProjected += 1;
        }
        const fileId =
          parseOptionalString(getField(item, "fileId", "file_id")) ??
          parseOptionalString(getField(item, "itemId", "item_id"));
        if (!fileId) {
          if (targetKey) missingTargets.add(targetKey);
          continue;
        }
        fileIds.add(fileId);
        const itemWorkIds: string[] = [];
        const rawWids = getField(item, "workIds", "work_ids");
        if (Array.isArray(rawWids)) {
          for (const wid of rawWids) {
            if (typeof wid === "string" && wid) itemWorkIds.push(wid);
          }
        }
        const singleWid = parseOptionalString(getField(item, "workId", "work_id"));
        if (singleWid && !itemWorkIds.includes(singleWid)) itemWorkIds.push(singleWid);
        if (itemWorkIds.length > 0) {
          for (const wid of itemWorkIds) workIds.add(wid);
          unownedIds.delete(fileId);
        } else {
          unownedIds.add(fileId);
        }
      } else if (outcomeRaw === "unchanged") {
        if (accumulate) unchangedCount += 1;
      } else if (outcomeRaw === "failed") {
        if (accumulate) failedCount += 1;
      } else {
        if (accumulate) skippedCount += 1;
      }
    }
  }

  const importedFileList = Array.from(fileIds);
  const importedWorkList = Array.from(workIds);
  if (!hasAuthoritativeSummary) {
    importedFileTotal = importedFileList.length;
    importedWorkTotal = importedWorkList.length;
    totalTargets = processedCount;
  }

  const distinctFiles = hasAuthoritativeSummary
    ? Math.max(importedFileTotal, importedFileList.length)
    : importedFileList.length;
  const distinctWorks = hasAuthoritativeSummary
    ? Math.max(importedWorkTotal, importedWorkList.length)
    : importedWorkList.length;

  let status: BatchViewStatus;
  if (coverage === "expired" || coverage === "evicted" || coverage === "unavailable") {
    status = "results_expired";
  } else if (lagIds.size > 0) {
    status = "sync_lag";
  } else if (missingTargets.size > 0 && importedFileList.length === 0) {
    status = "missing_mapping";
  } else if (unownedIds.size > 0 && distinctWorks === 0) {
    status = "unowned";
  } else if (distinctFiles === 0) {
    status = "empty";
  } else {
    status = "ready";
  }

  return {
    run_command_id: prev.run_command_id,
    coverage,
    status,
    processed_count: processedCount,
    added_projected_files: addedProjected,
    updated_projected_files: updatedProjected,
    unchanged_count: unchangedCount,
    confirmed_skip_count: confirmedSkipCount,
    skipped_count: skippedCount,
    failed_count: failedCount,
    quarantined_count: quarantinedCount,
    directory_count: directoryCount,
    total_targets: totalTargets,
    imported_file_total: importedFileTotal,
    imported_work_total: importedWorkTotal,
    has_authoritative_summary: hasAuthoritativeSummary,
    imported_file_ids: importedFileList,
    imported_work_ids: importedWorkList,
    missing_mapping_targets: Array.from(missingTargets),
    unowned_file_ids: Array.from(unownedIds),
    sync_lag_file_ids: Array.from(lagIds),
    next_cursor: nextCursor,
    has_more: hasMore,
  };
}

/**
 * Create a live HTTPS ConnectRPC `ManagementService` activity bridge for the
 * Dedicated Web Worker.
 */
export function createWebManagementActivityBridge(
  options: WebManagementActivityBridgeOptions,
): LiveWebActivityBridge {
  const baseUrl = options.baseUrl.replace(/\/+$/, "");
  const workspaceId = options.workspaceId;
  const nodeId = options.nodeId;
  const token = options.token;
  const managementToken = options.managementToken?.trim() ?? "";
  const fetchFn = options.fetchImpl ?? globalThis.fetch.bind(globalThis);
  const nowMs = options.nowMs ?? (() => Date.now());
  const staleAfterMs = options.staleAfterMs ?? OBSERVATION_STALE_AFTER_MS;
  const stalenessCheckIntervalMs =
    options.stalenessCheckIntervalMs ?? DEFAULT_STALENESS_CHECK_INTERVAL_MS;
  const maxReconnectAttempts = options.maxReconnectAttempts ?? MAX_WATCH_RECONNECT_ATTEMPTS;
  const reconnectDelayMs = options.reconnectDelayMs ?? 250;

  let canControlJobs = options.canControlJobs;
  let closed = false;
  let loading = false;
  let nextCursor: string | null = null;
  let hasMore = false;
  let lastError: UiError | null = null;
  let viewThisBatch: ViewThisBatchState | null = null;

  const jobsById = new Map<string, JobRowState>();
  const explicitCapsById = new Map<
    string,
    {
      readonly pause: boolean | null;
      readonly resume: boolean | null;
      readonly cancel: boolean | null;
      readonly retry: boolean | null;
    }
  >();
  let orderedJobIds: string[] = [];

  const jobGuards = new Map<string, ObservationGuard>();
  const targetGuards = new Map<string, ObservationGuard>();
  const activeTargetKeys = new Map<string, Set<string>>();
  const pendingDepartedTargets = new Map<string, Set<string>>();
  const dirtyTargetsJobs = new Set<string>();
  const targetReconcileControllers = new Map<string, AbortController>();

  const observations = new Map<string, SharedObservationRuntime>();
  const inFlightControllers = new Set<AbortController>();
  const listeners = new Set<(snapshot: ActivitySnapshot) => void>();

  const targetGuardKey = (runCommandId: string, targetKey: string): string =>
    `${runCommandId}\0${targetKey}`;

  const getJobGuard = (runCommandId: string): ObservationGuard => {
    let guard = jobGuards.get(runCommandId);
    if (!guard) {
      guard = new ObservationGuard();
      jobGuards.set(runCommandId, guard);
    }
    return guard;
  };

  const getTargetGuard = (runCommandId: string, targetKey: string): ObservationGuard => {
    const key = targetGuardKey(runCommandId, targetKey);
    let guard = targetGuards.get(key);
    if (!guard) {
      guard = new ObservationGuard();
      targetGuards.set(key, guard);
    }
    return guard;
  };

  const buildHeaders = (contentType: string): Record<string, string> => {
    const headers: Record<string, string> = {
      "Content-Type": contentType,
      "Connect-Protocol-Version": "1",
    };
    if (token) {
      headers.Authorization = `Bearer ${token}`;
    }
    if (managementToken) {
      headers[MANAGEMENT_HEADER_NAME] = managementToken;
    }
    return headers;
  };

  const buildSnapshot = (): ActivitySnapshot => {
    const jobs: JobRowState[] = [];
    let activeCount = 0;
    let hasError = false;
    for (const id of orderedJobIds) {
      const job = jobsById.get(id);
      if (!job) continue;
      jobs.push(job);
      if (isActiveState(job.progress.state)) activeCount += 1;
      if (job.progress.state === "failed" || job.error_id != null) hasError = true;
    }
    const activeObservationCounts: Record<string, number> = {};
    for (const [id, obs] of observations.entries()) {
      if (obs.observers.size > 0) {
        activeObservationCounts[id] = obs.observers.size;
      }
    }
    return {
      node_id: nodeId,
      workspace_id: workspaceId,
      jobs,
      next_cursor: nextCursor,
      has_more: hasMore,
      badge: { active_count: activeCount, has_error: hasError },
      active_observation_counts: activeObservationCounts,
      view_this_batch: viewThisBatch,
      loading,
      last_error: lastError,
      availability: { available: true, reason_code: null, message: null },
      closed,
    };
  };

  let cachedSnapshot: ActivitySnapshot = buildSnapshot();

  const emitSnapshot = (): void => {
    cachedSnapshot = buildSnapshot();
    for (const listener of Array.from(listeners)) {
      listener(cachedSnapshot);
    }
  };

  const trackController = (): AbortController => {
    const controller = new AbortController();
    inFlightControllers.add(controller);
    return controller;
  };

  const untrackController = (controller: AbortController): void => {
    inFlightControllers.delete(controller);
  };

  async function callUnary(
    method: string,
    payload: Record<string, unknown>,
    externalController?: AbortController,
  ): Promise<unknown> {
    if (closed) {
      throw new ManagementRpcError(makeUiError("closed", "Management activity bridge is closed"));
    }
    const controller = externalController ?? trackController();
    if (externalController) inFlightControllers.add(controller);
    try {
      const response = await fetchFn(`${baseUrl}${MANAGEMENT_SERVICE_PREFIX}/${method}`, {
        method: "POST",
        mode: "cors",
        credentials: "omit",
        redirect: "error",
        cache: "no-store",
        referrerPolicy: "no-referrer",
        headers: buildHeaders("application/json"),
        body: JSON.stringify(payload),
        signal: controller.signal,
      });

      const rawText = await response.text();
      let parsed: unknown = {};
      if (rawText.trim().length > 0) {
        try {
          parsed = JSON.parse(rawText);
        } catch {
          if (!response.ok) {
            throw new ManagementRpcError(
              makeUiError(
                mapConnectErrorCode(null, response.status),
                rawText.trim() || `Management RPC ${method} failed (HTTP ${response.status})`,
                response.status >= 500,
              ),
            );
          }
          throw new ManagementRpcError(
            makeUiError("internal", `Invalid JSON returned by ManagementService/${method}`),
          );
        }
      }

      if (!response.ok) {
        const errObj = isObject(parsed) ? parsed : {};
        const codeStr = parseOptionalString(getField(errObj, "code"));
        const message =
          parseOptionalString(getField(errObj, "message")) ??
          `Management RPC ${method} failed (HTTP ${response.status})`;
        const mapped = mapConnectErrorCode(codeStr, response.status);
        throw new ManagementRpcError(
          makeUiError(mapped, message, mapped === "unavailable" || mapped === "deadline_exceeded"),
        );
      }

      return parsed;
    } catch (error) {
      if (error instanceof ManagementRpcError) throw error;
      if (controller.signal.aborted) {
        throw new ManagementRpcError(makeUiError("cancelled", `Management RPC ${method} aborted`));
      }
      const msg = error instanceof Error ? error.message : String(error);
      throw new ManagementRpcError(makeUiError("unavailable", msg, true));
    } finally {
      untrackController(controller);
    }
  }

  function mergeDurableJob(
    incoming: JobRowState,
    explicitCaps: {
      readonly pause: boolean | null;
      readonly resume: boolean | null;
      readonly cancel: boolean | null;
      readonly retry: boolean | null;
    },
  ): void {
    const id = incoming.run_command_id;
    if (incoming.workspace_id !== workspaceId) return;
    if (!orderedJobIds.includes(id)) {
      orderedJobIds = [...orderedJobIds, id];
    }

    const existing = jobsById.get(id);
    const prevCaps = explicitCapsById.get(id);
    const sameState = existing !== undefined && existing.progress.state === incoming.progress.state;
    const mergedExplicitCaps = {
      pause:
        explicitCaps.pause !== null
          ? explicitCaps.pause
          : sameState
            ? (prevCaps?.pause ?? null)
            : prevCaps?.pause === false && (existing?.progress.state === "running" || existing?.progress.state === "pending")
              ? false
              : null,
      resume:
        explicitCaps.resume !== null
          ? explicitCaps.resume
          : sameState
            ? (prevCaps?.resume ?? null)
            : prevCaps?.resume === false && existing?.progress.state === "paused"
              ? false
              : null,
      cancel:
        explicitCaps.cancel !== null
          ? explicitCaps.cancel
          : sameState
            ? (prevCaps?.cancel ?? null)
            : null,
      retry:
        explicitCaps.retry !== null
          ? explicitCaps.retry
          : sameState
            ? (prevCaps?.retry ?? null)
            : null,
    };
    explicitCapsById.set(id, mergedExplicitCaps);

    const guard = getJobGuard(id);
    const hasLiveObs = guard.hasLiveObservation();

    if (!existing) {
      jobsById.set(id, applyJobCapabilities(incoming, canControlJobs, mergedExplicitCaps));
      return;
    }

    const incomingAttempt = incoming.progress.watermark.attempt;
    const prevAttempt = existing.progress.watermark.attempt;
    const newerAttempt = incomingAttempt > prevAttempt && incomingAttempt > 0;
    const incomingTerminal = isTerminalState(incoming.progress.state);
    const prevTerminal = isTerminalState(existing.progress.state);

    // Never regress an already-terminal job back to non-terminal on the same attempt.
    if (prevTerminal && !incomingTerminal && !newerAttempt) {
      return;
    }

    // Accept authoritative durable lifecycle transitions EVEN AFTER live generation
    // has advanced (`running -> paused`, `paused -> pending/running/draining`,
    // `non-terminal -> terminal`, or newer attempt), while never clobbering active
    // live metering during ordinary `ListJobs` refreshes!
    const durableSupersedesProgress =
      !hasLiveObs ||
      incomingTerminal ||
      newerAttempt ||
      (existing.progress.state === "paused" && isActiveState(incoming.progress.state)) ||
      (!prevTerminal && incoming.progress.state === "paused");

    if (newerAttempt) {
      guard.retireForNewerAttempt(incomingAttempt);
      activeTargetKeys.delete(id);
      pendingDepartedTargets.delete(id);
      dirtyTargetsJobs.delete(id);
    }

    let nextProgress: JobProgressView;
    if (!durableSupersedesProgress) {
      nextProgress = existing.progress;
    } else if (!newerAttempt && !incomingTerminal && hasLiveObs) {
      // Preserve live watermark metadata when applying durable pause/resume transition!
      nextProgress = {
        ...incoming.progress,
        watermark: existing.progress.watermark,
        completed: Math.max(incoming.progress.completed, existing.progress.completed),
        total: incoming.progress.total ?? existing.progress.total ?? null,
        total_kind:
          incoming.progress.total_kind !== "unknown"
            ? incoming.progress.total_kind
            : existing.progress.total_kind,
        stage_meters:
          existing.progress.stage_meters.length > 0 && incoming.progress.state === "paused"
            ? existing.progress.stage_meters.map((m) => ({
                ...m,
                rate_per_sec: null,
                eta_seconds: null,
                eta_kind: "paused",
                waiting_reason: "paused",
              }))
            : incoming.progress.stage_meters,
      };
    } else if (incomingTerminal) {
      nextProgress = {
        ...incoming.progress,
        watermark: newerAttempt
          ? incoming.progress.watermark
          : {
              ...existing.progress.watermark,
              attempt: Math.max(incomingAttempt, prevAttempt),
            },
        observation_status: "completed",
        observation_stale: false,
        rate_per_sec: null,
        eta_seconds: null,
        eta_kind: incoming.progress.state === "succeeded" ? "done" : "unknown",
        waiting_reason: "none",
      };
    } else {
      nextProgress = incoming.progress;
    }

    const nextTargets: Record<string, JobTargetRowState> =
      newerAttempt
        ? {}
        : Object.keys(incoming.targets).length > 0
          ? { ...incoming.targets }
          : { ...existing.targets };

    // On terminal transition, clear stale live rates on non-terminal child targets
    // without fabricating permanent `succeeded` / 100% until durable targets arrive.
    if (incomingTerminal && !newerAttempt) {
      for (const [tKey, tRow] of Object.entries(nextTargets)) {
        if (!isTargetTerminal(tRow)) {
          nextTargets[tKey] = clearTargetLiveRates(tRow, false);
        }
      }
      activeTargetKeys.delete(id);
    }

    // On paused transition, stop live rates on non-terminal child targets too.
    if (incoming.progress.state === "paused" && !newerAttempt) {
      for (const [tKey, tRow] of Object.entries(nextTargets)) {
        if (!isTargetTerminal(tRow)) {
          nextTargets[tKey] = {
            ...tRow,
            status: "paused",
            phase: tRow.phase === "queued" ? "queued" : "paused",
            rate_per_sec: null,
            eta_seconds: null,
            eta_kind: "paused",
            waiting_reason: "paused",
            observation_stale: false,
            stage_meters: tRow.stage_meters.map((m) => ({
              ...m,
              rate_per_sec: null,
              eta_seconds: null,
              eta_kind: "paused",
              waiting_reason: "paused",
            })),
          };
        }
      }
    }

    const merged: JobRowState = {
      ...incoming,
      expanded: existing.expanded,
      durable_revision: incoming.durable_revision ?? existing.durable_revision ?? null,
      progress: nextProgress,
      targets: nextTargets,
      next_target_cursor: existing.next_target_cursor ?? null,
      has_more_targets:
        Object.keys(incoming.targets).length > 0 ? incoming.has_more_targets : existing.has_more_targets,
    };

    jobsById.set(id, applyJobCapabilities(merged, canControlJobs, mergedExplicitCaps));
  }

  function mergeLiveTarget(runCommandId: string, incoming: JobTargetRowState): void {
    const job = jobsById.get(runCommandId);
    if (!job) return;
    const existing = job.targets[incoming.target_key];
    // Never regress an already-terminal target on the same attempt!
    if (
      existing &&
      isTargetTerminal(existing) &&
      !isTargetTerminal(incoming) &&
      incoming.watermark.attempt <= existing.watermark.attempt
    ) {
      return;
    }
    const guard = getTargetGuard(runCommandId, incoming.target_key);
    if (!guard.accept(incoming.watermark)) {
      return;
    }
    const pending = pendingDepartedTargets.get(runCommandId);
    if (pending) {
      pending.delete(incoming.target_key);
      if (pending.size === 0) pendingDepartedTargets.delete(runCommandId);
    }
    const preservedName =
      incoming.name === incoming.target_key && existing && existing.name !== existing.target_key
        ? existing.name
        : incoming.name;
    jobsById.set(runCommandId, {
      ...job,
      targets: {
        ...job.targets,
        [incoming.target_key]: {
          ...incoming,
          name: preservedName,
          awaiting_durable_reconcile: false,
        },
      },
    });
  }

  function mergeDurableTarget(runCommandId: string, incoming: JobTargetRowState): void {
    const job = jobsById.get(runCommandId);
    if (!job) return;

    const pending = pendingDepartedTargets.get(runCommandId);
    if (pending) {
      pending.delete(incoming.target_key);
      if (pending.size === 0) pendingDepartedTargets.delete(runCommandId);
    }

    const terminal = isTargetTerminal(incoming);
    const isCurrentlyActive = activeTargetKeys.get(runCommandId)?.has(incoming.target_key) ?? false;

    if (terminal) {
      activeTargetKeys.get(runCommandId)?.delete(incoming.target_key);
      const cleaned: JobTargetRowState = {
        ...clearTargetLiveRates(incoming, false),
        status: incoming.status ?? (incoming.failure_label ? "failed" : "succeeded"),
        eta_kind: incoming.failure_label || incoming.status === "failed" || incoming.status === "cancelled"
          ? "unknown"
          : "done",
        awaiting_durable_reconcile: false,
      };
      jobsById.set(runCommandId, {
        ...job,
        targets: {
          ...job.targets,
          [incoming.target_key]: cleaned,
        },
      });
      return;
    }

    const existing = job.targets[incoming.target_key];
    if (isCurrentlyActive && existing && !isTargetTerminal(existing)) {
      // Preserve live metering on active Target B while refreshing static metadata (name/media_kind)!
      const nextName =
        (existing.name === existing.target_key || !existing.name) && incoming.name
          ? incoming.name
          : existing.name;
      const nextMediaKind =
        (!existing.media_kind || existing.media_kind === "file") && incoming.media_kind
          ? incoming.media_kind
          : existing.media_kind;
      jobsById.set(runCommandId, {
        ...job,
        targets: {
          ...job.targets,
          [incoming.target_key]: {
            ...existing,
            name: nextName,
            media_kind: nextMediaKind,
            awaiting_durable_reconcile: false,
          },
        },
      });
      return;
    }

    jobsById.set(runCommandId, {
      ...job,
      targets: {
        ...job.targets,
        [incoming.target_key]: {
          ...incoming,
          awaiting_durable_reconcile: false,
        },
      },
    });
  }

  async function reconcileTargetsPage(
    runCommandId: string,
    afterTargetKey: string,
    append: boolean,
  ): Promise<void> {
    if (closed) return;
    const prevController = targetReconcileControllers.get(runCommandId);
    if (prevController) {
      prevController.abort();
      targetReconcileControllers.delete(runCommandId);
    }
    const controller = trackController();
    targetReconcileControllers.set(runCommandId, controller);

    try {
      const resp = await callUnary(
        "ListJobTargets",
        {
          commandId: runCommandId,
          workspaceId,
          afterTargetKey,
          limit: 64,
          filter: "JOB_TARGET_FILTER_ALL",
        },
        controller,
      );
      if (closed || controller.signal.aborted) return;

      const obj = isObject(resp) ? resp : {};
      const rawTargets = getField(obj, "targets");
      const targets: JobTargetRowState[] = [];
      if (Array.isArray(rawTargets)) {
        for (const item of rawTargets) {
          const mapped = mapWireDurableTarget(item);
          if (mapped) targets.push(mapped);
        }
      }
      const nextTargetCursor = parseOptionalString(
        getField(obj, "nextTargetKey", "next_target_key"),
      );

      const job = jobsById.get(runCommandId);
      if (!job) return;

      if (!append) {
        const activeSet = activeTargetKeys.get(runCommandId);
        const incomingSet = new Set(targets.map((t) => t.target_key));
        const retained: Record<string, JobTargetRowState> = {};
        for (const [tKey, existing] of Object.entries(job.targets)) {
          if (
            activeSet?.has(tKey) ||
            ((isTargetTerminal(existing) || existing.awaiting_durable_reconcile) &&
              !incomingSet.has(tKey))
          ) {
            retained[tKey] = existing;
          }
        }
        jobsById.set(runCommandId, { ...job, targets: retained });
      }

      for (const target of targets) {
        mergeDurableTarget(runCommandId, target);
      }

      const updatedJob = jobsById.get(runCommandId);
      if (updatedJob) {
        jobsById.set(runCommandId, {
          ...updatedJob,
          next_target_cursor: nextTargetCursor,
          has_more_targets: nextTargetCursor !== null,
        });
      }

      const remainingDeparted = pendingDepartedTargets.get(runCommandId);
      if (remainingDeparted && remainingDeparted.size > 0) {
        if (nextTargetCursor !== null && jobsById.get(runCommandId)?.expanded) {
          emitSnapshot();
          await reconcileTargetsPage(runCommandId, nextTargetCursor, true);
          return;
        }
        if (nextTargetCursor === null) {
          const curJob = jobsById.get(runCommandId);
          if (curJob) {
            const nextTargets = { ...curJob.targets };
            for (const depKey of remainingDeparted) {
              const curTarget = nextTargets[depKey];
              if (curTarget) {
                nextTargets[depKey] = {
                  ...curTarget,
                  awaiting_durable_reconcile: false,
                };
              }
            }
            jobsById.set(runCommandId, { ...curJob, targets: nextTargets });
          }
          pendingDepartedTargets.delete(runCommandId);
          dirtyTargetsJobs.delete(runCommandId);
        }
      } else {
        dirtyTargetsJobs.delete(runCommandId);
      }

      emitSnapshot();
    } catch (error) {
      if (controller.signal.aborted || closed) return;
      if (error instanceof ManagementRpcError) {
        if (error.uiError.code === "permission_denied" || error.uiError.code === "unauthenticated") {
          lastError = error.uiError;
          emitSnapshot();
        }
      }
    } finally {
      if (targetReconcileControllers.get(runCommandId) === controller) {
        targetReconcileControllers.delete(runCommandId);
      }
    }
  }

  function applyProgressFrame(runCommandId: string, rawFrame: unknown): void {
    const mapped = mapWireProgressFrame(rawFrame);
    if (!mapped) return;

    const guard = getJobGuard(runCommandId);
    const prevWatermark = guard.currentWatermark();
    const existingJob = jobsById.get(runCommandId);

    // Never regress an already-terminal job back to non-terminal on the same attempt.
    if (
      existingJob &&
      isTerminalState(existingJob.progress.state) &&
      !isTerminalState(mapped.progress.state) &&
      mapped.progress.watermark.attempt <= existingJob.progress.watermark.attempt
    ) {
      return;
    }

    if (!guard.accept(mapped.progress.watermark)) {
      return;
    }

    const watermarkAdvanced =
      prevWatermark === null ||
      mapped.progress.watermark.generation > prevWatermark.generation ||
      mapped.progress.watermark.attempt > prevWatermark.attempt ||
      mapped.progress.watermark.sequence > prevWatermark.sequence ||
      mapped.progress.watermark.observation_id !== prevWatermark.observation_id;

    const now = nowMs();
    const obs = observations.get(runCommandId);
    if (obs) {
      const serverClockAdvanced =
        mapped.serverSampledAtMs > 0 &&
        (obs.lastServerSampledAtMs === null || mapped.serverSampledAtMs > obs.lastServerSampledAtMs);

      if (watermarkAdvanced || serverClockAdvanced || obs.lastFrameReceivedAtMs === null) {
        obs.disconnectedAtMs = null;
        obs.lastFrameReceivedAtMs = now;
        if (mapped.serverSampledAtMs > 0) {
          obs.lastServerSampledAtMs = mapped.serverSampledAtMs;
        }
        if (mapped.observationStatus === "live") {
          obs.reconnectAttempts = 0;
          obs.lastCompletedStatus = null;
        }
      }
    }

    const prevCompleted = existingJob?.progress.completed ?? null;
    let nextProgress: JobProgressView = {
      ...mapped.progress,
      last_sample_at_ms: now,
    };

    // D04: Live zero-speed server heartbeats without forward progress stay `live` + `stalled`,
    // NEVER `disconnected` or `observation_stale`!
    if (nextProgress.observation_status === "live" && isActiveState(nextProgress.state)) {
      const zeroRate =
        nextProgress.rate_per_sec === null ||
        nextProgress.rate_per_sec === undefined ||
        !Number.isFinite(nextProgress.rate_per_sec) ||
        nextProgress.rate_per_sec <= 0;
      const noDelta = prevCompleted !== null && prevCompleted === nextProgress.completed;
      if (zeroRate && noDelta) {
        const nextWaiting: WaitingReason =
          nextProgress.waiting_reason === "none" || nextProgress.waiting_reason === "disconnected"
            ? "stalled"
            : nextProgress.waiting_reason;
        nextProgress = {
          ...nextProgress,
          observation_stale: false,
          eta_seconds: null,
          waiting_reason: nextWaiting,
          eta_kind: nextWaiting === "stalled" ? "stalled" : (nextProgress.eta_kind ?? "stalled"),
        };
      } else {
        const nextWaiting: WaitingReason =
          nextProgress.waiting_reason === "disconnected" ? "none" : nextProgress.waiting_reason;
        nextProgress = {
          ...nextProgress,
          observation_stale: false,
          waiting_reason: nextWaiting,
          eta_kind: deriveEtaKind(nextProgress.eta_kind === "disconnected" ? null : (nextProgress.eta_kind ?? null), {
            state: nextProgress.state,
            waitingReason: nextWaiting,
            stale: false,
            totalKind: nextProgress.total_kind,
            etaSeconds: nextProgress.eta_seconds ?? null,
          }),
        };
      }
    }

    const prevCaps = explicitCapsById.get(runCommandId);
    const sameState = existingJob !== undefined && existingJob.progress.state === nextProgress.state;
    const mergedCaps = {
      pause:
        mapped.explicitCaps.pause !== null
          ? mapped.explicitCaps.pause
          : sameState
            ? (prevCaps?.pause ?? null)
            : prevCaps?.pause === false &&
                (existingJob?.progress.state === "running" || existingJob?.progress.state === "pending")
              ? false
              : null,
      resume:
        mapped.explicitCaps.resume !== null
          ? mapped.explicitCaps.resume
          : sameState
            ? (prevCaps?.resume ?? null)
            : prevCaps?.resume === false && existingJob?.progress.state === "paused"
              ? false
              : null,
      cancel:
        mapped.explicitCaps.cancel !== null
          ? mapped.explicitCaps.cancel
          : sameState
            ? (prevCaps?.cancel ?? null)
            : null,
      retry:
        mapped.explicitCaps.retry !== null
          ? mapped.explicitCaps.retry
          : sameState
            ? (prevCaps?.retry ?? null)
            : null,
    };
    explicitCapsById.set(runCommandId, mergedCaps);

    if (!existingJob) {
      orderedJobIds = [...orderedJobIds, runCommandId];
      const created: JobRowState = {
        run_command_id: runCommandId,
        namespace: "trove",
        workspace_id: workspaceId,
        node_id: nodeId,
        name: runCommandId,
        provider_id: "",
        durable_revision: null,
        progress: nextProgress,
        expanded: false,
        targets: {},
        next_target_cursor: null,
        has_more_targets: false,
        supports_pause: false,
        supports_resume: false,
        supports_cancel: false,
        supports_retry: false,
        error_id: mapped.errorId,
      };
      jobsById.set(runCommandId, applyJobCapabilities(created, canControlJobs, mergedCaps));
    } else {
      const updated: JobRowState = {
        ...existingJob,
        progress: nextProgress,
        error_id: mapped.errorId ?? existingJob.error_id ?? null,
      };
      jobsById.set(runCommandId, applyJobCapabilities(updated, canControlJobs, mergedCaps));
    }

    const incomingKeys = new Set(mapped.activeTargets.map((t) => t.target_key));
    const prevActiveSet = activeTargetKeys.get(runCommandId) ?? new Set<string>();
    const departedKeys: string[] = [];
    for (const prevKey of prevActiveSet) {
      if (!incomingKeys.has(prevKey)) {
        departedKeys.push(prevKey);
      }
    }

    for (const target of mapped.activeTargets) {
      mergeLiveTarget(runCommandId, target);
    }

    if (departedKeys.length > 0) {
      const unresolved: string[] = [];
      const curJob = jobsById.get(runCommandId);
      if (curJob) {
        const nextTargets = { ...curJob.targets };
        for (const depKey of departedKeys) {
          const depTarget = nextTargets[depKey];
          if (!depTarget) continue;
          if (isTargetQueued(depTarget)) {
            // Keep queued targets queued (never misclassify as unobserved departed download).
            continue;
          }
          // D02: Clear stale live speed/ETA immediately, NEVER fabricating `succeeded` / 100%!
          const alreadyTerminal = isTargetTerminal(depTarget);
          nextTargets[depKey] = clearTargetLiveRates(depTarget, !alreadyTerminal);
          if (!alreadyTerminal) {
            unresolved.push(depKey);
          }
        }
        jobsById.set(runCommandId, { ...curJob, targets: nextTargets });
      }
      if (unresolved.length > 0) {
        let pending = pendingDepartedTargets.get(runCommandId);
        if (!pending) {
          pending = new Set();
          pendingDepartedTargets.set(runCommandId, pending);
        }
        for (const k of unresolved) pending.add(k);
      }
      dirtyTargetsJobs.add(runCommandId);
      if (jobsById.get(runCommandId)?.expanded) {
        void reconcileTargetsPage(runCommandId, "", false);
      }
    }

    const isTerminal = isTerminalState(nextProgress.state);
    if (isTerminal) {
      activeTargetKeys.delete(runCommandId);
    } else {
      activeTargetKeys.set(runCommandId, incomingKeys);
    }

    if (
      obs &&
      (mapped.observationStatus === "completed" ||
        mapped.observationStatus === "inactive_unobserved")
    ) {
      obs.lastCompletedStatus = mapped.observationStatus;
      obs.disconnectedAtMs = null;
      obs.reconnectAttempts = 0;
    }

    emitSnapshot();
  }

  function markJobStaleDisconnected(runCommandId: string): boolean {
    const job = jobsById.get(runCommandId);
    if (!job || isTerminalState(job.progress.state) || job.progress.observation_stale) {
      return false;
    }
    const nextTargets: Record<string, JobTargetRowState> = {};
    for (const [k, t] of Object.entries(job.targets)) {
      nextTargets[k] = markTargetDisconnected(t);
    }
    jobsById.set(runCommandId, {
      ...job,
      progress: markJobProgressDisconnected(job.progress),
      targets: nextTargets,
    });
    return true;
  }

  function tickStaleness(): void {
    if (closed) return;
    const now = nowMs();
    let changed = false;

    for (const [runCommandId, obs] of observations.entries()) {
      if (obs.lastCompletedStatus !== null) continue;
      const job = jobsById.get(runCommandId);
      if (!job || !isActiveState(job.progress.state)) continue;
      if (job.progress.observation_status !== "live") continue;

      const byDisconnect =
        obs.disconnectedAtMs !== null && now - obs.disconnectedAtMs >= staleAfterMs;
      const lastSample =
        obs.lastFrameReceivedAtMs ??
        (job.progress.last_sample_at_ms > 0 ? job.progress.last_sample_at_ms : null);
      const bySilence = lastSample !== null && now - lastSample >= staleAfterMs;

      if (byDisconnect || bySilence) {
        if (markJobStaleDisconnected(runCommandId)) {
          changed = true;
        }
      }
    }

    if (changed) {
      emitSnapshot();
    }
  }

  function stopWatchStream(runCommandId: string): void {
    const obs = observations.get(runCommandId);
    if (!obs) return;
    if (obs.reconnectTimer !== null) {
      clearTimeout(obs.reconnectTimer);
      obs.reconnectTimer = null;
    }
    if (obs.controller) {
      obs.controller.abort();
      untrackController(obs.controller);
      obs.controller = null;
    }
  }

  async function handleStreamDisconnect(runCommandId: string, obs: SharedObservationRuntime): Promise<void> {
    if (closed || observations.get(runCommandId) !== obs) return;
    const currentJob = jobsById.get(runCommandId);
    const alreadyFinished =
      obs.lastCompletedStatus === "completed" ||
      obs.lastCompletedStatus === "inactive_unobserved" ||
      (currentJob !== undefined &&
        (isTerminalState(currentJob.progress.state) ||
          currentJob.progress.observation_status === "completed" ||
          currentJob.progress.observation_status === "inactive_unobserved"));

    if (alreadyFinished) {
      obs.controller = null;
      obs.disconnectedAtMs = null;
      return;
    }

    obs.disconnectedAtMs = nowMs();
    obs.controller = null;
    const shouldReconcile = obs.reconnectAttempts < maxReconnectAttempts;
    if (shouldReconcile) {
      obs.reconnectAttempts += 1;
    }

    if (markJobStaleDisconnected(runCommandId)) {
      emitSnapshot();
    }

    if (!shouldReconcile || obs.observers.size === 0) return;

    try {
      const durableRaw = await callUnary("GetJob", {
        commandId: runCommandId,
        workspaceId,
      });
      if (closed || observations.get(runCommandId) !== obs) return;
      const mapped = mapWireJobToRow(durableRaw, nodeId, workspaceId, canControlJobs);
      if (mapped) {
        mergeDurableJob(mapped.row, mapped.explicitCaps);
        emitSnapshot();

        // ONLY re-establish WatchJobProgress when durable job is actively Running/Draining!
        if (
          (mapped.row.progress.state === "running" || mapped.row.progress.state === "draining") &&
          obs.observers.size > 0 &&
          obs.controller === null &&
          obs.lastCompletedStatus === null &&
          obs.reconnectAttempts <= maxReconnectAttempts
        ) {
          obs.reconnectTimer = setTimeout(() => {
            obs.reconnectTimer = null;
            if (!closed && observations.get(runCommandId) === obs && obs.observers.size > 0) {
              startWatchStream(runCommandId, obs);
            }
          }, reconnectDelayMs);
        }
      }
    } catch (error) {
      if (closed || observations.get(runCommandId) !== obs) return;
      if (
        error instanceof ManagementRpcError &&
        (error.uiError.code === "permission_denied" || error.uiError.code === "unauthenticated")
      ) {
        lastError = error.uiError;
        emitSnapshot();
      }
    }
  }

  function startWatchStream(runCommandId: string, obs: SharedObservationRuntime): void {
    if (closed || obs.controller !== null || obs.observers.size === 0) return;
    const controller = trackController();
    obs.controller = controller;
    obs.disconnectedAtMs = null;
    obs.lastCompletedStatus = null;

    void (async () => {
      let streamCompletedCleanly = false;
      try {
        const response = await fetchFn(`${baseUrl}${MANAGEMENT_SERVICE_PREFIX}/WatchJobProgress`, {
          method: "POST",
          mode: "cors",
          credentials: "omit",
          redirect: "error",
          cache: "no-store",
          referrerPolicy: "no-referrer",
          headers: buildHeaders("application/connect+json"),
          body: encodeConnectJsonFrame({ commandId: runCommandId, workspaceId }),
          signal: controller.signal,
        });

        if (!response.ok) {
          const rawText = await response.text().catch(() => "");
          let codeStr: string | null = null;
          let message = rawText.trim() || `WatchJobProgress failed (HTTP ${response.status})`;
          try {
            const parsedErr = JSON.parse(rawText);
            if (isObject(parsedErr)) {
              codeStr = parseOptionalString(getField(parsedErr, "code"));
              message = parseOptionalString(getField(parsedErr, "message")) ?? message;
            }
          } catch {
            // Non-JSON error body
          }
          const code = mapConnectErrorCode(codeStr, response.status);
          if (code === "permission_denied" || code === "unauthenticated") {
            lastError = makeUiError(code, message);
            emitSnapshot();
            return;
          }
          throw new ManagementRpcError(makeUiError(code, message, true));
        }

        const contentType = (response.headers.get("content-type") ?? "").toLowerCase();
        const decoder = new TextDecoder();

        if (!response.body) {
          const text = await response.text();
          if (text.trim()) {
            applyProgressFrame(runCommandId, JSON.parse(text));
          }
          streamCompletedCleanly = obs.lastCompletedStatus !== null;
        } else if (contentType.includes("application/connect+json")) {
          const reader = response.body.getReader();
          let buffer = new Uint8Array(0);
          let endStreamReceived = false;

          try {
            while (!closed && !controller.signal.aborted) {
              const { done, value } = await reader.read();
              if (done) break;
              if (value && value.byteLength > 0) {
                const merged = new Uint8Array(buffer.byteLength + value.byteLength);
                merged.set(buffer, 0);
                merged.set(value, buffer.byteLength);
                buffer = merged;

                while (buffer.byteLength >= 5) {
                  const flags = buffer[0]!;
                  const view = new DataView(buffer.buffer, buffer.byteOffset, 5);
                  const length = view.getUint32(1, false);
                  if (buffer.byteLength < 5 + length) break;

                  const payloadBytes = buffer.subarray(5, 5 + length);
                  buffer = buffer.subarray(5 + length);

                  if ((flags & CONNECT_FLAG_COMPRESSED) !== 0) {
                    throw new ManagementRpcError(
                      makeUiError("unsupported", "Compressed Connect frames are not supported"),
                    );
                  }

                  const payloadText = decoder.decode(payloadBytes);
                  if ((flags & CONNECT_FLAG_END_STREAM) !== 0) {
                    endStreamReceived = true;
                    const endPayload = payloadText.trim() ? JSON.parse(payloadText) : {};
                    if (isObject(endPayload) && isObject(endPayload.error)) {
                      const errObj = endPayload.error;
                      const errCode = mapConnectErrorCode(
                        parseOptionalString(getField(errObj, "code")),
                        500,
                      );
                      const errMsg =
                        parseOptionalString(getField(errObj, "message")) ??
                        "WatchJobProgress stream ended with error";
                      if (errCode === "permission_denied" || errCode === "unauthenticated") {
                        lastError = makeUiError(errCode, errMsg);
                        emitSnapshot();
                        return;
                      }
                      throw new ManagementRpcError(makeUiError(errCode, errMsg, true));
                    }
                    streamCompletedCleanly = true;
                    break;
                  }

                  if (payloadText.trim().length > 0) {
                    const frameJson = JSON.parse(payloadText);
                    applyProgressFrame(runCommandId, frameJson);
                  }
                }
              }
            }
          } finally {
            try {
              await reader.cancel();
            } catch {
              // Ignore cancel errors on closed stream
            }
            reader.releaseLock();
          }

          if (!endStreamReceived && obs.lastCompletedStatus === null) {
            streamCompletedCleanly = false;
          }
        } else {
          // NDJSON / plain JSON fallback stream
          const reader = response.body.getReader();
          let pendingText = "";
          try {
            while (!closed && !controller.signal.aborted) {
              const { done, value } = await reader.read();
              if (done) break;
              pendingText += decoder.decode(value, { stream: true });
              const lines = pendingText.split("\n");
              pendingText = lines.pop() ?? "";
              for (const line of lines) {
                const trimmed = line.trim();
                if (!trimmed) continue;
                applyProgressFrame(runCommandId, JSON.parse(trimmed));
              }
            }
            const rest = (pendingText + decoder.decode()).trim();
            if (rest) {
              applyProgressFrame(runCommandId, JSON.parse(rest));
            }
          } finally {
            try {
              await reader.cancel();
            } catch {
              // Ignore cancel errors
            }
            reader.releaseLock();
          }
          streamCompletedCleanly = obs.lastCompletedStatus !== null;
        }
      } catch (error) {
        if (controller.signal.aborted || closed) return;
        if (
          error instanceof ManagementRpcError &&
          (error.uiError.code === "permission_denied" || error.uiError.code === "unauthenticated")
        ) {
          lastError = error.uiError;
          emitSnapshot();
          return;
        }
        streamCompletedCleanly = false;
      } finally {
        untrackController(controller);
        if (obs.controller === controller) {
          obs.controller = null;
        }
      }

      if (controller.signal.aborted || closed) return;
      if (!streamCompletedCleanly && obs.lastCompletedStatus === null) {
        await handleStreamDisconnect(runCommandId, obs);
      }
    })();
  }

  function acquireObservation(key: JobObservationKey, observerId: string): void {
    if (key.workspace_id !== workspaceId || key.node_id !== nodeId) return;
    let obs = observations.get(key.run_command_id);
    if (!obs) {
      obs = {
        key,
        observers: new Set(),
        controller: null,
        disconnectedAtMs: null,
        lastFrameReceivedAtMs: null,
        lastServerSampledAtMs: null,
        reconnectAttempts: 0,
        reconnectTimer: null,
        lastCompletedStatus: null,
      };
      observations.set(key.run_command_id, obs);
    }
    const wasEmpty = obs.observers.size === 0;
    obs.observers.add(observerId);
    if (wasEmpty && obs.controller === null) {
      obs.disconnectedAtMs = null;
      obs.reconnectAttempts = 0;
      obs.lastCompletedStatus = null;
      startWatchStream(key.run_command_id, obs);
    }
  }

  function releaseObservation(key: JobObservationKey, observerId: string): void {
    const obs = observations.get(key.run_command_id);
    if (!obs) return;
    obs.observers.delete(observerId);
    if (obs.observers.size === 0) {
      stopWatchStream(key.run_command_id);
      observations.delete(key.run_command_id);
    }
  }

  function ensureAutoWatchForActiveJobs(): void {
    for (const id of orderedJobIds) {
      const job = jobsById.get(id);
      if (!job) continue;
      if (job.progress.state === "running" || job.progress.state === "draining") {
        acquireObservation(
          {
            node_id: nodeId,
            workspace_id: workspaceId,
            namespace: job.namespace,
            run_command_id: job.run_command_id,
          },
          "activity-panel",
        );
      }
    }
  }

  async function loadJobs(
    statusFilter: string | null,
    providerFilter: string | null,
    reset: boolean,
  ): Promise<ActivitySnapshot> {
    loading = true;
    lastError = null;
    const after = reset ? "" : (nextCursor ?? "");
    if (reset) {
      nextCursor = null;
    }
    emitSnapshot();

    try {
      const resp = await callUnary("ListJobs", {
        workspaceId,
        after,
        limit: 64,
        ...(statusFilter ? { state: statusFilter } : {}),
        ...(providerFilter ? { providerId: providerFilter } : {}),
      });
      const obj = isObject(resp) ? resp : {};
      const rawJobs = getField(obj, "jobs");
      if (reset) {
        orderedJobIds = [];
      }
      if (Array.isArray(rawJobs)) {
        for (const item of rawJobs) {
          const mapped = mapWireJobToRow(item, nodeId, workspaceId, canControlJobs);
          if (mapped) {
            mergeDurableJob(mapped.row, mapped.explicitCaps);
          }
        }
      }
      nextCursor = parseOptionalString(getField(obj, "next"));
      hasMore = nextCursor !== null;
      loading = false;
      lastError = null;
      ensureAutoWatchForActiveJobs();
      emitSnapshot();
      return cachedSnapshot;
    } catch (error) {
      loading = false;
      const uiError =
        error instanceof ManagementRpcError
          ? error.uiError
          : makeUiError("unavailable", error instanceof Error ? error.message : String(error), true);
      lastError = uiError;
      emitSnapshot();
      if (uiError.code === "permission_denied" || uiError.code === "unauthenticated") {
        return cachedSnapshot;
      }
      throw uiError;
    }
  }

  async function runJobControl(
    method: "PauseJob" | "ResumeJob" | "CancelJob" | "StartJob",
    runCommandId: string,
  ): Promise<ActivitySnapshot> {
    if (!canControlJobs) {
      throw makeUiError(
        "permission_denied",
        "Remote management requires explicit authenticated management capability",
      );
    }
    const existing = jobsById.get(runCommandId);
    if (!existing) {
      throw makeUiError("not_found", `Job "${runCommandId}" was not found`);
    }
    if (method === "PauseJob" && (!existing.supports_pause || isTerminalState(existing.progress.state))) {
      throw makeUiError("failed_precondition", "Pause is not supported for this job");
    }
    if (method === "ResumeJob" && (!existing.supports_resume || existing.progress.state !== "paused")) {
      throw makeUiError("failed_precondition", "Resume is not supported for this job");
    }
    if (method === "CancelJob" && (!existing.supports_cancel || isTerminalState(existing.progress.state))) {
      throw makeUiError("failed_precondition", "Cancel is not supported for this job");
    }
    if (method === "StartJob" && !existing.supports_retry) {
      throw makeUiError("failed_precondition", "Retry is not supported for this job");
    }

    const payload =
      method === "StartJob"
        ? { commandId: runCommandId, returnOnAdmission: true }
        : { commandId: runCommandId, workspaceId };

    try {
      const resp = await callUnary(method, payload);
      const mapped = mapWireJobToRow(resp, nodeId, workspaceId, canControlJobs);
      if (mapped) {
        mergeDurableJob(mapped.row, mapped.explicitCaps);
        if (
          (method === "PauseJob" || method === "CancelJob") &&
          !isActiveState(mapped.row.progress.state)
        ) {
          stopWatchStream(runCommandId);
          const obs = observations.get(runCommandId);
          if (obs) {
            obs.lastCompletedStatus = isTerminalState(mapped.row.progress.state)
              ? "completed"
              : "inactive_unobserved";
            obs.disconnectedAtMs = null;
          }
        }
        // Re-attach live WatchJobProgress for ANY active resumed/restarted state
        // (`pending` / `running` / `draining`), matching Rust `ActivitySession`!
        if ((method === "ResumeJob" || method === "StartJob") && isActiveState(mapped.row.progress.state)) {
          const obs = observations.get(runCommandId);
          if (obs && obs.observers.size > 0 && obs.controller === null) {
            obs.disconnectedAtMs = null;
            obs.lastCompletedStatus = null;
            obs.reconnectAttempts = 0;
            startWatchStream(runCommandId, obs);
          } else if (!obs) {
            acquireObservation(
              {
                node_id: nodeId,
                workspace_id: workspaceId,
                namespace: mapped.row.namespace,
                run_command_id: runCommandId,
              },
              "activity-panel",
            );
          }
        }
      }
      lastError = null;
      emitSnapshot();
      return cachedSnapshot;
    } catch (error) {
      const uiError =
        error instanceof ManagementRpcError
          ? error.uiError
          : makeUiError("unavailable", error instanceof Error ? error.message : String(error), true);
      lastError = uiError;
      emitSnapshot();
      if (uiError.code === "permission_denied" || uiError.code === "unauthenticated") {
        return cachedSnapshot;
      }
      throw uiError;
    }
  }

  async function loadJobResultsPage(runCommandId: string, after: string): Promise<ActivitySnapshot> {
    if (!viewThisBatch || viewThisBatch.run_command_id !== runCommandId || after === "") {
      viewThisBatch = {
        run_command_id: runCommandId,
        coverage: "live",
        status: "loading",
        processed_count: 0,
        added_projected_files: 0,
        updated_projected_files: 0,
        unchanged_count: 0,
        confirmed_skip_count: 0,
        skipped_count: 0,
        failed_count: 0,
        quarantined_count: 0,
        directory_count: 0,
        total_targets: 0,
        imported_file_total: 0,
        imported_work_total: 0,
        has_authoritative_summary: false,
        imported_file_ids: [],
        imported_work_ids: [],
        missing_mapping_targets: [],
        unowned_file_ids: [],
        sync_lag_file_ids: [],
        next_cursor: null,
        has_more: false,
      };
      emitSnapshot();
    }

    try {
      const resp = await callUnary("ListJobResults", {
        commandId: runCommandId,
        workspaceId,
        after,
        limit: 64,
      });
      if (viewThisBatch && viewThisBatch.run_command_id === runCommandId) {
        viewThisBatch = foldJobResultsResponse(viewThisBatch, resp);
      }
      lastError = null;
      emitSnapshot();
      return cachedSnapshot;
    } catch (error) {
      const uiError =
        error instanceof ManagementRpcError
          ? error.uiError
          : makeUiError("unavailable", error instanceof Error ? error.message : String(error), true);
      lastError = uiError;
      emitSnapshot();
      if (uiError.code === "permission_denied" || uiError.code === "unauthenticated") {
        return cachedSnapshot;
      }
      throw uiError;
    }
  }

  const stalenessTimer =
    stalenessCheckIntervalMs > 0
      ? setInterval(() => {
          tickStaleness();
        }, stalenessCheckIntervalMs)
      : null;

  async function close(): Promise<void> {
    if (closed) return;
    closed = true;
    if (stalenessTimer !== null) {
      clearInterval(stalenessTimer);
    }
    for (const runCommandId of Array.from(observations.keys())) {
      stopWatchStream(runCommandId);
    }
    observations.clear();
    for (const controller of Array.from(inFlightControllers)) {
      controller.abort();
    }
    inFlightControllers.clear();
    targetReconcileControllers.clear();
    listeners.clear();
    cachedSnapshot = buildSnapshot();
  }

  let started = false;
  const start = (): void => {
    if (started || closed) return;
    started = true;
    void loadJobs(null, null, true).catch(() => {});
  };

  const bridge: LiveWebActivityBridge = {
    snapshot: () => cachedSnapshot,
    start,
    subscribe: (listener) => {
      listeners.add(listener);
      return () => {
        listeners.delete(listener);
      };
    },
    tickStaleness,
    setCanControlJobs: (allowed: boolean) => {
      if (canControlJobs === allowed) return;
      canControlJobs = allowed;
      for (const [id, job] of jobsById.entries()) {
        jobsById.set(id, applyJobCapabilities(job, canControlJobs, explicitCapsById.get(id)));
      }
      emitSnapshot();
    },
    dispatch: async (intent: ActivityIntent): Promise<ActivitySnapshot> => {
      if (closed) {
        throw makeUiError("closed", "Management activity bridge is closed");
      }
      switch (intent.kind) {
        case "load_jobs":
          return loadJobs(intent.status_filter, intent.provider_filter, intent.reset);
        case "acquire_observation":
          acquireObservation(intent.key, intent.observer_id);
          emitSnapshot();
          return cachedSnapshot;
        case "release_observation":
          releaseObservation(intent.key, intent.observer_id);
          emitSnapshot();
          return cachedSnapshot;
        case "set_job_expanded": {
          const job = jobsById.get(intent.run_command_id);
          if (!job) return cachedSnapshot;
          const wasDirty =
            intent.expanded &&
            (dirtyTargetsJobs.has(intent.run_command_id) ||
              (pendingDepartedTargets.get(intent.run_command_id)?.size ?? 0) > 0);
          const knownTargetsMissing =
            intent.expanded &&
            (Object.keys(job.targets).length === 0 ||
              Object.keys(job.targets).length < job.progress.targets_known ||
              job.has_more_targets);
          jobsById.set(intent.run_command_id, { ...job, expanded: intent.expanded });
          emitSnapshot();
          if (intent.expanded && (knownTargetsMissing || wasDirty)) {
            await reconcileTargetsPage(intent.run_command_id, "", false);
          }
          return cachedSnapshot;
        }
        case "load_more_targets": {
          const job = jobsById.get(intent.run_command_id);
          if (!job || !job.has_more_targets) return cachedSnapshot;
          await reconcileTargetsPage(intent.run_command_id, job.next_target_cursor ?? "", true);
          return cachedSnapshot;
        }
        case "pause_job":
          return runJobControl("PauseJob", intent.run_command_id);
        case "resume_job":
          return runJobControl("ResumeJob", intent.run_command_id);
        case "cancel_job":
          return runJobControl("CancelJob", intent.run_command_id);
        case "retry_job":
          return runJobControl("StartJob", intent.run_command_id);
        case "open_view_this_batch":
          return loadJobResultsPage(intent.run_command_id, "");
        case "load_next_batch_results_page":
          if (!viewThisBatch || !viewThisBatch.has_more) return cachedSnapshot;
          return loadJobResultsPage(viewThisBatch.run_command_id, viewThisBatch.next_cursor ?? "");
        case "recheck_batch_local_visibility":
          if (!viewThisBatch) return cachedSnapshot;
          return loadJobResultsPage(viewThisBatch.run_command_id, "");
        case "close_view_this_batch":
          viewThisBatch = null;
          emitSnapshot();
          return cachedSnapshot;
        case "close":
          await close();
          return cachedSnapshot;
      }
    },
    close,
  };

  if (options.autoStart === true) {
    start();
  }

  return bridge;
}
