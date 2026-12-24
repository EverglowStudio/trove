/**
 * Thin HTTPS ConnectRPC transport executor for Rust `TroveUiActivity`.
 *
 * Architectural contract:
 * - Rust `TroveUiActivity` (`crates/trove-ui/src/management_ops/activity.rs`) is the
 *   SINGLE authoritative state machine owning job rows, target rows, `ObservationGuard`,
 *   staleness/disconnect transitions, `ViewThisBatchState` result folding, and local
 *   `CheckLocalFileVisibility` execution against the WASM/OPFS library.
 * - This module holds ZERO parallel business state: it verifies remote management auth
 *   fail-closed, translates real `management.proto` JSON wire payloads into exact
 *   `serde(deny_unknown_fields)` Rust `ActivityReply` / `ActivityIntent` payloads,
 *   executes host-transport `ActivityWork` directives (`ListJobs`, `WatchJobProgress`,
 *   `StopWatchJobProgress`, `ReadDurableJobState`, `ListJobTargets`, `PauseJob`,
 *   `ResumeJob`, `CancelJob`, `ListJobResults`), reconciles panel auto-observations,
 *   and drains EVERY in-flight fetch/reader promise strictly before `close()` settles.
 */

import type {
  ActivitySnapshot,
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
  WaitingReason,
} from "@trove/panels";
import { sanitizeManagementUiError } from "./management-bridge.ts";
import type { WorkerSnapshotEnvelope } from "./runtime.ts";
import type { RowSessionHandle } from "./row-frames.ts";

const MANAGEMENT_SERVICE_PREFIX = "/trove.management.v1.ManagementService";
const MANAGEMENT_HEADER_NAME = "x-trove-management";
const PANEL_OBSERVER_ID = "activity-panel";
const DEFAULT_STALENESS_CHECK_INTERVAL_MS = 250;

const CONNECT_FLAG_COMPRESSED = 0x01;
const CONNECT_FLAG_END_STREAM = 0x02;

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

const EXECUTING_JOB_STATES: ReadonlySet<ObservedJobState> = new Set([
  "running",
  "draining",
]);

const TERMINAL_TARGET_PHASES: ReadonlySet<string> = new Set([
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

export type ConnectJsonFrameFlags = 0 | 2;

/**
 * Encode one ConnectRPC streaming envelope frame (`1 byte flags + 4 byte big-endian length + UTF-8 JSON`).
 */
export function encodeConnectJsonFrame(
  payload: unknown,
  flags: ConnectJsonFrameFlags = 0,
): Uint8Array<ArrayBuffer> {
  const encoded = new TextEncoder().encode(JSON.stringify(payload));
  const frame = new Uint8Array(new ArrayBuffer(5 + encoded.byteLength));
  frame[0] = flags;
  new DataView(frame.buffer, frame.byteOffset, 5).setUint32(1, encoded.byteLength, false);
  frame.set(encoded, 5);
  return frame;
}

// ---------------------------------------------------------------------------
// Exact Rust `TroveUiActivity` FFI wire types (`#[serde(deny_unknown_fields)]`)
// ---------------------------------------------------------------------------

export interface RustStageMeterView {
  readonly phase: string;
  readonly unit: string;
  readonly stage_instance: number;
  readonly completed: number;
  readonly total?: number;
  readonly total_kind: TotalKind;
  readonly percent?: number;
  readonly rate_per_sec?: number;
  readonly eta_seconds?: number;
  readonly eta_basis: string;
  readonly waiting_reason: WaitingReason;
  readonly bytes_retried: number;
}

export interface RustJobTargetRowState {
  readonly target_key: string;
  readonly name: string;
  readonly media_kind: string;
  readonly directory: boolean;
  readonly watermark: ObservationWatermark;
  readonly phase: string;
  readonly unit: string;
  readonly completed: number;
  readonly total?: number;
  readonly total_kind: TotalKind;
  readonly percent?: number;
  readonly rate_per_sec?: number;
  readonly eta_seconds?: number;
  readonly eta_basis: string;
  readonly waiting_reason: WaitingReason;
  readonly bytes_retried: number;
  readonly sealed: boolean;
  readonly projected: boolean;
  readonly excluded: boolean;
  readonly observation_stale: boolean;
  readonly awaiting_durable_reconcile: boolean;
  readonly failure_label?: string;
  readonly stage_meters: readonly RustStageMeterView[];
}

export interface RustJobProgressView {
  readonly watermark: ObservationWatermark;
  readonly observation_status: ObservationLifecycleStatus;
  readonly state: ObservedJobState;
  readonly phase: string;
  readonly completed: number;
  readonly total?: number;
  readonly total_kind: TotalKind;
  readonly exact_percent?: number;
  readonly display_percent?: number;
  readonly bytes_retried: number;
  readonly rate_per_sec?: number;
  readonly eta_seconds?: number;
  readonly eta_basis: string;
  readonly waiting_reason: WaitingReason;
  readonly observation_stale: boolean;
  readonly targets_known: number;
  readonly targets_done: number;
  readonly targets_final: boolean;
  readonly last_sample_at_ms: number;
  readonly stage_meters: readonly RustStageMeterView[];
}

export interface RustJobRowState {
  readonly run_command_id: string;
  readonly namespace: string;
  readonly workspace_id: string;
  readonly node_id: string;
  readonly name: string;
  readonly provider_id: string;
  readonly origin?: string;
  readonly durable_revision?: number;
  readonly progress: RustJobProgressView;
  readonly expanded: boolean;
  readonly targets: Readonly<Record<string, RustJobTargetRowState>>;
  readonly next_target_cursor?: string;
  readonly has_more_targets: boolean;
  readonly supports_pause: boolean;
  readonly supports_resume: boolean;
  readonly supports_cancel: boolean;
  readonly supports_retry: boolean;
  readonly server_can_pause?: boolean;
  readonly server_can_resume?: boolean;
  readonly error_id?: string;
}

export type RustBatchResultOutcome =
  | "added"
  | "updated"
  | "unchanged"
  | "skipped"
  | "failed"
  | "directory"
  | "quarantined";

export interface RustBatchResultEntry {
  readonly target_key: string;
  readonly outcome: RustBatchResultOutcome;
  readonly projected: boolean;
  readonly quarantined: boolean;
  readonly directory: boolean;
  readonly file_id?: string;
  readonly work_id?: string;
  readonly work_ids: readonly string[];
}

export interface RustBatchResultsSummary {
  readonly processed_count: number;
  readonly added_projected_files: number;
  readonly updated_projected_files: number;
  readonly imported_file_count: number;
  readonly imported_work_count: number;
  readonly unchanged_count: number;
  readonly confirmed_skip_count: number;
  readonly skipped_count: number;
  readonly failed_count: number;
  readonly quarantined_count: number;
  readonly directory_count: number;
  readonly missing_mapping_count: number;
  readonly total_targets: number;
  readonly results_expired: boolean;
  readonly imported_file_ids: readonly string[];
  readonly imported_work_ids: readonly string[];
}

export interface RustUiError {
  readonly code: UiErrorCode;
  readonly message: string;
  readonly error_id?: string;
  readonly retryable: boolean;
}

export type ActivityWorkDirective =
  | {
      readonly kind: "list_jobs";
      readonly node_id: string;
      readonly workspace_id: string;
      readonly status_filter: string | null;
      readonly provider_filter: string | null;
      readonly origin_filter?: string | null;
      readonly after: string;
      readonly limit: number;
    }
  | {
      readonly kind: "start_watch_job_progress";
      readonly watch_generation: number;
      readonly key: JobObservationKey;
    }
  | {
      readonly kind: "stop_watch_job_progress";
      readonly watch_generation: number;
      readonly key: JobObservationKey;
    }
  | {
      readonly kind: "read_durable_job_state";
      readonly key: JobObservationKey;
    }
  | {
      readonly kind: "list_job_targets";
      readonly workspace_id: string;
      readonly run_command_id: string;
      readonly after_target_key: string;
      readonly limit: number;
    }
  | {
      readonly kind: "pause_job";
      readonly workspace_id: string;
      readonly run_command_id: string;
    }
  | {
      readonly kind: "resume_job";
      readonly workspace_id: string;
      readonly run_command_id: string;
    }
  | {
      readonly kind: "cancel_job";
      readonly workspace_id: string;
      readonly run_command_id: string;
    }
  | {
      readonly kind: "list_job_results";
      readonly workspace_id: string;
      readonly run_command_id: string;
      readonly after: string;
      readonly limit: number;
    }
  | {
      readonly kind: "check_local_file_visibility";
      readonly workspace_id: string;
      readonly run_command_id: string;
      readonly file_ids: readonly string[];
    };

export interface ActivityTask {
  readonly sessionId: string;
  readonly generation: bigint;
  readonly taskId: bigint;
}

type WorkDisposition = "Outstanding" | "Accepted" | "Duplicate" | "Conflict" |
  "WrongSource" | "Retired" | "Busy" | "InvalidReply";

interface ActivityWorkState {
  readonly snapshot: WorkerSnapshotEnvelope;
  readonly unacknowledged: readonly ActivityTask[];
}

export interface PendingActivityWorkDirective {
  readonly session_id: string;
  readonly generation: number | string;
  readonly task_id: number | string;
  readonly work: ActivityWorkDirective;
}

export type RustActivityReply =
  | {
      readonly kind: "jobs_loaded";
      readonly jobs: readonly RustJobRowState[];
      readonly next_cursor?: string;
      readonly append: boolean;
    }
  | {
      readonly kind: "durable_job_loaded";
      readonly key: JobObservationKey;
      readonly job: RustJobRowState;
    }
  | {
      readonly kind: "targets_loaded";
      readonly run_command_id: string;
      readonly targets: readonly RustJobTargetRowState[];
      readonly next_target_key?: string;
      readonly append: boolean;
    }
  | {
      readonly kind: "job_control_applied";
      readonly job: RustJobRowState;
    }
  | {
      readonly kind: "job_results_loaded";
      readonly run_command_id: string;
      readonly coverage: ResultsCoverage;
      readonly entries: readonly RustBatchResultEntry[];
      readonly summary?: RustBatchResultsSummary;
      readonly next_cursor?: string;
      readonly local_visible_files?: readonly string[];
    }
  | {
      readonly kind: "watch_acknowledged";
      readonly key: JobObservationKey;
    }
  | {
      readonly kind: "failed";
      readonly error: RustUiError;
    };

/**
 * Generated UniFFI `TroveUiActivity` session handle (available on BOTH native and WASM).
 */
export interface WorkerActivitySessionHandle extends RowSessionHandle {
  readonly pendingWorkJson: () => string;
  readonly completeWorkJson: (
    task: ActivityTask,
    replyJson: string,
  ) => Promise<{ readonly disposition: WorkDisposition; readonly state: ActivityWorkState }>;
  readonly workDisposition: (task: ActivityTask) => WorkDisposition;
  readonly acknowledgeWork: (task: ActivityTask) => boolean;
  readonly reconcileWork: () => Promise<ActivityWorkState>;
  readonly beginClose: () => Promise<WorkerSnapshotEnvelope>;
  readonly setManagementCapabilities?: (
    canControlJobs: boolean,
  ) => Promise<WorkerSnapshotEnvelope>;
  readonly viewThisBatchContextJson?: () => string | null;
}

export interface WebManagementActivityExecutorOptions {
  readonly baseUrl: string;
  readonly workspaceId: string;
  readonly nodeId: string;
  readonly token: string;
  /** Optional explicit `x-trove-management` header token (distinct from Library Bearer token). */
  readonly managementToken?: string;
  /** Injectable `fetch` for deterministic Bun contract tests. */
  readonly fetchImpl?: typeof fetch;
  /** Periodic `TickStaleness` interval in ms (defaults to 250ms; set `0` to drive manually in tests). */
  readonly stalenessCheckIntervalMs?: number;
}

export interface ActivityExecutorAttachHooks {
  readonly onAuthRevoked: (error: UiError) => void;
  readonly onDeliveryError?: (error: UiError) => void;
}

export interface AuthoritativeJobCapabilities {
  readonly canPause: boolean;
  readonly canResume: boolean;
}

export interface WebManagementActivityExecutor {
  /**
   * Fail-closed management auth probe against the remote `ManagementService`.
   * Must succeed BEFORE calling `app.setManagementAuthorization(false, true, nodeId)`.
   */
  readonly verifyAuthorization: () => Promise<
    | { readonly ok: true; readonly nodeId?: string | null }
    | { readonly ok: false; readonly error: UiError }
  >;
  /** Bind the thin transport executor to a live Rust `TroveUiActivity` session. */
  readonly attach: (
    session: WorkerActivitySessionHandle,
    hooks: ActivityExecutorAttachHooks,
  ) => void;
  /**
   * Reconcile unacknowledged `pending_work` directives and auto-observations
   * whenever Rust `TroveUiActivity` publishes a new snapshot.
   */
  readonly syncFromRustSnapshot: (
    snapshot: ActivitySnapshot,
    pendingWork: readonly PendingActivityWorkDirective[],
  ) => void;
  /** Server-authoritative `(can_pause, can_resume)` booleans from the latest `management.proto` `Job` response. */
  readonly getAuthoritativeJobCapabilities: (
    runCommandId: string,
  ) => AuthoritativeJobCapabilities | null;
  /** Drive one deterministic `TickStaleness` dispatch into Rust `TroveUiActivity`. */
  readonly tickStaleness: () => Promise<void>;
  /**
   * Abort all in-flight fetches & streams, cancel all active stream readers,
   * and AWAIT every async task promise to settle BEFORE resolving.
   */
  readonly close: () => Promise<void>;
}

// ---------------------------------------------------------------------------
// Real `management.proto` JSON -> Rust `ActivityReply` pure mappers
// ---------------------------------------------------------------------------

type JsonObject = Record<string, unknown>;

function isObject(value: unknown): value is JsonObject {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function getField(obj: JsonObject | null | undefined, ...keys: readonly string[]): unknown {
  if (!obj) return undefined;
  for (const key of keys) {
    if (key in obj && obj[key] !== undefined) {
      return obj[key];
    }
  }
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

function parseStrictBool(value: unknown): boolean {
  return value === true;
}

function isTerminalState(state: ObservedJobState): boolean {
  return TERMINAL_JOB_STATES.has(state);
}

function isExecutingState(state: ObservedJobState): boolean {
  return EXECUTING_JOB_STATES.has(state);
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
  if (isTerminalState(fallbackState)) return "completed";
  if (isExecutingState(fallbackState)) return "live";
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

function clampJobDisplayPercent(
  state: ObservedJobState,
  totalKind: TotalKind,
  displayPercent: number | null,
  exactPercent: number | null,
): number | undefined {
  if (state === "succeeded") return 100;
  if (totalKind === "unknown") return undefined;
  if (displayPercent !== null) {
    return Math.min(99, Math.max(0, Math.floor(displayPercent)));
  }
  if (exactPercent !== null) {
    return Math.min(99, Math.max(0, Math.floor(exactPercent)));
  }
  return undefined;
}

function mapConnectErrorCode(code: string | null, httpStatus: number): UiErrorCode {
  switch ((code ?? "").trim().toLowerCase()) {
    case "invalid_argument":
      return "invalid_argument";
    case "not_found":
      return "not_found";
    case "already_exists":
    case "aborted":
      return "conflict";
    case "permission_denied":
      return "permission_denied";
    case "unauthenticated":
      return "unauthenticated";
    case "failed_precondition":
      return "failed_precondition";
    case "resource_exhausted":
      return "resource_exhausted";
    case "deadline_exceeded":
      return "deadline_exceeded";
    case "canceled":
    case "cancelled":
      return "cancelled";
    case "unimplemented":
      return "unsupported";
    case "unavailable":
      return "unavailable";
    case "internal":
    case "data_loss":
    case "unknown":
      return "internal";
    default:
      break;
  }
  if (httpStatus === 401) return "unauthenticated";
  if (httpStatus === 403) return "permission_denied";
  if (httpStatus === 404) return "not_found";
  if (httpStatus === 409) return "conflict";
  if (httpStatus === 400) return "invalid_argument";
  if (httpStatus === 412) return "failed_precondition";
  if (httpStatus === 429) return "resource_exhausted";
  if (httpStatus === 504) return "deadline_exceeded";
  if (httpStatus === 501) return "unsupported";
  if (httpStatus >= 500 || httpStatus === 0) return "unavailable";
  return "internal";
}

function makeRustUiError(
  code: UiErrorCode,
  message: string,
  retryable = false,
): RustUiError {
  return { code, message, retryable };
}

class ManagementRpcError extends Error {
  readonly uiError: RustUiError;

  constructor(uiError: RustUiError) {
    super(uiError.message);
    this.name = "ManagementRpcError";
    this.uiError = uiError;
  }
}

function mapWireStageMeterToRust(raw: unknown): RustStageMeterView {
  const obj = isObject(raw) ? raw : {};
  const total = parseSafeNonNegativeInt(getField(obj, "total"));
  const totalKind = normalizeTotalKind(getField(obj, "totalKind", "total_kind"), total);
  const waitingReason = normalizeWaitingReason(getField(obj, "waitingReason", "waiting_reason"));
  const percent =
    totalKind === "unknown" ? null : parseFiniteNonNegative(getField(obj, "percent"));
  const ratePerSec = parseFiniteNonNegative(getField(obj, "ratePerSec", "rate_per_sec"));
  const etaSeconds = parseSafeNonNegativeInt(getField(obj, "etaSeconds", "eta_seconds"));

  return {
    phase: normalizeTaskPhase(getField(obj, "phase"), "transfer"),
    unit: normalizeTaskUnit(getField(obj, "unit"), "bytes"),
    stage_instance: parseSafeNonNegativeInt(getField(obj, "stageInstance", "stage_instance")) ?? 0,
    completed: parseSafeNonNegativeInt(getField(obj, "completed")) ?? 0,
    ...(total !== null ? { total } : {}),
    total_kind: totalKind,
    ...(percent !== null ? { percent } : {}),
    ...(ratePerSec !== null ? { rate_per_sec: ratePerSec } : {}),
    ...(etaSeconds !== null ? { eta_seconds: etaSeconds } : {}),
    eta_basis: parseOptionalString(getField(obj, "etaBasis", "eta_basis")) ?? "stage",
    waiting_reason: waitingReason,
    bytes_retried: parseSafeNonNegativeInt(getField(obj, "bytesRetried", "bytes_retried")) ?? 0,
  };
}

function mapWireActiveTargetToRust(
  raw: unknown,
  fallbackAttempt: number,
): RustJobTargetRowState | null {
  if (!isObject(raw)) return null;
  const targetKey = parseOptionalString(getField(raw, "targetKey", "target_key"));
  if (!targetKey) return null;

  const stageObj = isObject(getField(raw, "stage")) ? (getField(raw, "stage") as JsonObject) : null;
  const attempt = parseSafeNonNegativeInt(getField(raw, "attempt")) ?? fallbackAttempt;
  const generation = parseSafeNonNegativeInt(getField(raw, "generation")) ?? 1;
  const sequence = parseSafeNonNegativeInt(getField(raw, "sequence")) ?? 0;
  const stageInstance =
    parseSafeNonNegativeInt(
      getField(raw, "stageInstance", "stage_instance") ??
        getField(stageObj, "stageInstance", "stage_instance"),
    ) ?? 0;
  const observationId =
    parseOptionalString(getField(raw, "observationId", "observation_id")) ?? "";

  const completed =
    parseSafeNonNegativeInt(
      getField(stageObj, "completed") ??
        getField(raw, "receivedBytes", "received_bytes") ??
        getField(raw, "completed"),
    ) ?? 0;
  const total = parseSafeNonNegativeInt(
    getField(stageObj, "total") ??
      getField(raw, "receivedTotal", "received_total") ??
      getField(raw, "total"),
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
  const percent =
    totalKind === "unknown"
      ? null
      : parseFiniteNonNegative(getField(stageObj, "percent") ?? getField(raw, "percent"));
  const ratePerSec = observationStale
    ? null
    : parseFiniteNonNegative(getField(raw, "ratePerSec", "rate_per_sec"));
  const etaSeconds = observationStale
    ? null
    : parseSafeNonNegativeInt(getField(raw, "etaSeconds", "eta_seconds"));

  const rawStageMeters = getField(raw, "stageMeters", "stage_meters");
  const stageMeters = Array.isArray(rawStageMeters)
    ? rawStageMeters.map(mapWireStageMeterToRust)
    : [];

  return {
    target_key: targetKey,
    name: targetKey,
    media_kind: "file",
    directory: false,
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
    ...(total !== null ? { total } : {}),
    total_kind: totalKind,
    ...(percent !== null ? { percent } : {}),
    ...(ratePerSec !== null ? { rate_per_sec: ratePerSec } : {}),
    ...(etaSeconds !== null ? { eta_seconds: etaSeconds } : {}),
    eta_basis: parseOptionalString(getField(raw, "etaBasis", "eta_basis")) ?? "target",
    waiting_reason: waitingReason,
    bytes_retried: parseSafeNonNegativeInt(getField(raw, "bytesRetried", "bytes_retried")) ?? 0,
    sealed: false,
    projected: false,
    excluded: false,
    observation_stale: observationStale,
    awaiting_durable_reconcile: false,
    stage_meters: stageMeters,
  };
}

/**
 * Translate a real `management.proto` `JobTarget` JSON object into a strict
 * `serde(deny_unknown_fields)` Rust `JobTargetRowState`.
 */
export function mapWireDurableTargetToRust(raw: unknown): RustJobTargetRowState | null {
  if (!isObject(raw)) return null;
  const targetKey = parseOptionalString(getField(raw, "targetKey", "target_key"));
  if (!targetKey) return null;

  const directory = Boolean(getField(raw, "directory"));
  const failureObj = isObject(getField(raw, "failure")) ? (getField(raw, "failure") as JsonObject) : null;
  const failureLabel =
    parseOptionalString(getField(failureObj, "diagnosticLabel", "diagnostic_label")) ??
    parseOptionalString(getField(failureObj, "message")) ??
    parseOptionalString(getField(raw, "failureLabel", "failure_label"));
  const sealed = Boolean(getField(raw, "sealed"));
  const projected = Boolean(getField(raw, "projected"));
  const excluded = Boolean(getField(raw, "excluded"));
  const total = parseSafeNonNegativeInt(getField(raw, "total"));
  const totalKind = normalizeTotalKind(getField(raw, "totalKind", "total_kind"), total);
  const completed =
    parseSafeNonNegativeInt(
      getField(raw, "completed") ??
        getField(raw, "stagedBytes", "staged_bytes") ??
        getField(raw, "highWaterBytes", "high_water_bytes"),
    ) ?? 0;

  const rawPhase = normalizeTaskPhase(getField(raw, "phase"), "");
  const phase =
    rawPhase ||
    (failureLabel
      ? "failed"
      : projected
        ? "done"
        : excluded
          ? "skipped"
          : sealed
            ? "publish"
            : "queued");

  const terminal =
    sealed || projected || excluded || failureLabel !== null || TERMINAL_TARGET_PHASES.has(phase);
  const waitingReason = terminal
    ? "none"
    : normalizeWaitingReason(
        getField(raw, "waitingReason", "waiting_reason") ??
          (phase === "queued" ? "queued" : "none"),
      );
  const percent =
    totalKind === "unknown"
      ? null
      : (parseFiniteNonNegative(getField(raw, "percent")) ??
          (projected ? 100 : total && total > 0 ? Math.min(99, (completed / total) * 100) : null));

  return {
    target_key: targetKey,
    name: parseOptionalString(getField(raw, "name")) ?? targetKey,
    media_kind:
      parseOptionalString(getField(raw, "mediaKind", "media_kind")) ??
      (directory ? "directory" : "file"),
    directory,
    watermark: {
      attempt: 0,
      generation: 0,
      sequence: 0,
      stage_instance: 0,
      observation_id: "",
    },
    phase,
    unit: normalizeTaskUnit(getField(raw, "unit"), "bytes"),
    completed,
    ...(total !== null ? { total } : {}),
    total_kind: totalKind,
    ...(percent !== null ? { percent } : {}),
    eta_basis: "",
    waiting_reason: waitingReason,
    bytes_retried: parseSafeNonNegativeInt(getField(raw, "bytesRetried", "bytes_retried")) ?? 0,
    sealed,
    projected,
    excluded,
    observation_stale: false,
    awaiting_durable_reconcile: false,
    ...(failureLabel !== null ? { failure_label: failureLabel } : {}),
    stage_meters: [],
  };
}

/**
 * Translate a real `management.proto` `Job` JSON object into a strict
 * `serde(deny_unknown_fields)` Rust `JobRowState`.
 *
 * Strictly consumes server-authoritative `canPause`/`can_pause` and
 * `canResume`/`can_resume` booleans fail-closed (proto3 JSON omits `false`)
 * and sets `supports_retry: false`.
 */
export function mapWireJobToRustRow(
  raw: unknown,
  nodeId: string,
  workspaceId: string,
): { readonly row: RustJobRowState; readonly capabilities: AuthoritativeJobCapabilities } | null {
  if (!isObject(raw)) return null;
  const runCommandId = parseOptionalString(getField(raw, "commandId", "command_id"));
  if (!runCommandId) return null;

  const jobWorkspaceId =
    parseOptionalString(getField(raw, "workspaceId", "workspace_id")) ?? workspaceId;
  const providerId = parseOptionalString(getField(raw, "providerId", "provider_id")) ?? "";
  const title = parseOptionalString(getField(raw, "title"));
  const rawOrigin = parseOptionalString(getField(raw, "origin"));
  const origin =
    rawOrigin === "capture" || rawOrigin === "subscription" || rawOrigin === "source"
      ? rawOrigin
      : null;
  const state = normalizeObservedJobState(getField(raw, "state"));
  const attempt = parseSafeNonNegativeInt(getField(raw, "attempt")) ?? 0;
  const durableRevision = parseSafeNonNegativeInt(getField(raw, "revision"));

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
    : isExecutingState(state)
      ? "live"
      : "inactive_unobserved";

  const targetsKnown = parseSafeNonNegativeInt(getField(raw, "targets")) ?? 0;
  const errorId = parseOptionalString(getField(raw, "errorId", "error_id"));
  // Fail-closed strict boolean check: reject truthy non-booleans like `"false"`, `1`, `{}`!
  const serverCanPause = parseStrictBool(getField(raw, "canPause", "can_pause"));
  const serverCanResume = parseStrictBool(getField(raw, "canResume", "can_resume"));
  const canPause =
    !isTerminalState(state) && (state === "pending" || state === "running") && serverCanPause;
  const canResume = !isTerminalState(state) && state === "paused" && serverCanResume;

  const row: RustJobRowState = {
    run_command_id: runCommandId,
    namespace: "trove",
    workspace_id: jobWorkspaceId,
    node_id: nodeId,
    name: title ?? (providerId ? `${providerId} (${runCommandId})` : runCommandId),
    provider_id: providerId,
    ...(origin !== null ? { origin } : {}),
    ...(durableRevision !== null ? { durable_revision: durableRevision } : {}),
    progress: {
      // Keep durable revision strictly separate from live observation generation (`generation = 0`).
      watermark: {
        attempt,
        generation: 0,
        sequence: 0,
        stage_instance: 0,
        observation_id: "",
      },
      observation_status: observationStatus,
      state,
      phase: parseOptionalString(getField(raw, "state")) ?? state,
      completed: bytesDoneTotal,
      ...(total !== null ? { total } : {}),
      total_kind: totalKind,
      ...(exactPercent !== null ? { exact_percent: exactPercent } : {}),
      ...(displayPercent !== undefined ? { display_percent: displayPercent } : {}),
      bytes_retried: parseSafeNonNegativeInt(getField(raw, "bytesRetried", "bytes_retried")) ?? 0,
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
    has_more_targets: targetsKnown > 0,
    supports_pause: canPause,
    supports_resume: canResume,
    supports_cancel: !isTerminalState(state) && state !== "unobserved",
    // Real `Job` proto carries no replay parameters for `StartJob` — NEVER advertise bare retry!
    supports_retry: false,
    server_can_pause: serverCanPause,
    server_can_resume: serverCanResume,
    ...(errorId !== null ? { error_id: errorId } : {}),
  };

  return { row, capabilities: { canPause: serverCanPause, canResume: serverCanResume } };
}

/**
 * Translate a real `management.proto` `JobProgress` stream frame into strict
 * `serde(deny_unknown_fields)` Rust `JobProgressView` + `active_targets`.
 */
export function mapWireProgressFrameToRust(raw: unknown): {
  readonly observationStatus: ObservationLifecycleStatus;
  readonly progress: RustJobProgressView;
  readonly activeTargets: readonly RustJobTargetRowState[];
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

  const attempt = parseSafeNonNegativeInt(getField(raw, "attempt")) ?? 1;
  const generation = parseSafeNonNegativeInt(getField(raw, "generation")) ?? 1;
  const sequence = parseSafeNonNegativeInt(getField(raw, "sequence")) ?? 0;
  const stageInstance =
    parseSafeNonNegativeInt(getField(raw, "stageInstance", "stage_instance")) ?? 0;
  const observationId =
    parseOptionalString(getField(raw, "observationId", "observation_id")) ?? "";

  const completed =
    parseSafeNonNegativeInt(
      getField(raw, "bytesDoneTotal", "bytes_done_total") ??
        getField(raw, "receivedBytes", "received_bytes") ??
        getField(raw, "completed"),
    ) ?? 0;
  const total = parseSafeNonNegativeInt(
    getField(raw, "bytesTotal", "bytes_total") ??
      getField(raw, "receivedTotal", "received_total") ??
      getField(raw, "total"),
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
          getField(raw, "percent") ?? getField(raw, "displayPercent", "display_percent"),
        );
  const displayPercent = clampJobDisplayPercent(state, totalKind, rawDisplayPercent, exactPercent);

  const waitingReason = normalizeWaitingReason(getField(raw, "waitingReason", "waiting_reason"));
  const terminal = isTerminalState(state);
  const observationStale =
    !terminal &&
    (Boolean(getField(raw, "observationStale", "observation_stale")) ||
      waitingReason === "disconnected");

  const ratePerSec =
    terminal ||
    observationStale ||
    waitingReason === "paused" ||
    waitingReason === "queued" ||
    waitingReason === "backoff"
      ? null
      : parseFiniteNonNegative(getField(raw, "ratePerSec", "rate_per_sec"));
  const etaSeconds =
    terminal ||
    observationStale ||
    waitingReason === "stalled" ||
    waitingReason === "paused" ||
    waitingReason === "queued" ||
    waitingReason === "backoff"
      ? null
      : parseSafeNonNegativeInt(getField(raw, "etaSeconds", "eta_seconds"));

  const rawStageMeters = getField(raw, "stageMeters", "stage_meters");
  const stageMeters = Array.isArray(rawStageMeters)
    ? rawStageMeters.map(mapWireStageMeterToRust)
    : [];

  const rawActiveTargets = getField(raw, "activeTargets", "active_targets");
  const activeTargets: RustJobTargetRowState[] = [];
  if (Array.isArray(rawActiveTargets)) {
    for (const item of rawActiveTargets) {
      const mapped = mapWireActiveTargetToRust(item, attempt);
      if (mapped) activeTargets.push(mapped);
    }
  }

  const serverSampledAtMs =
    parseSafeNonNegativeInt(getField(raw, "sampledAtMs", "sampled_at_ms")) ?? 0;

  const progress: RustJobProgressView = {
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
    ...(total !== null ? { total } : {}),
    total_kind: totalKind,
    ...(exactPercent !== null ? { exact_percent: exactPercent } : {}),
    ...(displayPercent !== undefined ? { display_percent: displayPercent } : {}),
    bytes_retried: parseSafeNonNegativeInt(getField(raw, "bytesRetried", "bytes_retried")) ?? 0,
    ...(ratePerSec !== null ? { rate_per_sec: ratePerSec } : {}),
    ...(etaSeconds !== null ? { eta_seconds: etaSeconds } : {}),
    eta_basis: parseOptionalString(getField(raw, "etaBasis", "eta_basis")) ?? "overall",
    waiting_reason: terminal ? "none" : waitingReason,
    observation_stale: observationStale,
    targets_known:
      parseSafeNonNegativeInt(getField(raw, "targetsKnown", "targets_known")) ??
      activeTargets.length,
    targets_done: parseSafeNonNegativeInt(getField(raw, "targetsDone", "targets_done")) ?? 0,
    targets_final: Boolean(getField(raw, "targetsFinal", "targets_final")),
    last_sample_at_ms: serverSampledAtMs,
    stage_meters: stageMeters,
  };

  return { observationStatus, progress, activeTargets };
}

function normalizeBatchOutcome(
  raw: unknown,
  directory: boolean,
  quarantined: boolean,
): RustBatchResultOutcome {
  if (quarantined) return "quarantined";
  if (directory) return "directory";
  const cleaned = String(raw ?? "")
    .trim()
    .toLowerCase()
    .replace(/^job_result_outcome_/, "");
  switch (cleaned) {
    case "added":
    case "created":
    case "published":
      return "added";
    case "updated":
      return "updated";
    case "unchanged":
      return "unchanged";
    case "failed":
      return "failed";
    case "directory":
      return "directory";
    case "quarantined":
      return "quarantined";
    default:
      return "skipped";
  }
}

/**
 * Translate a real `management.proto` `JobResults` response into strict
 * `serde(deny_unknown_fields)` Rust `ActivityReply::JobResultsLoaded` fields.
 */
export function mapWireJobResultsToRust(raw: unknown): {
  readonly coverage: ResultsCoverage;
  readonly entries: readonly RustBatchResultEntry[];
  readonly summary: RustBatchResultsSummary | null;
  readonly nextCursor: string | null;
} {
  const obj = isObject(raw) ? raw : {};
  const coverage = normalizeCoverage(getField(obj, "coverage"));
  const nextCursor = parseOptionalString(getField(obj, "next"));

  const entries: RustBatchResultEntry[] = [];
  const rawResults = getField(obj, "results");
  if (Array.isArray(rawResults)) {
    for (const item of rawResults) {
      if (!isObject(item)) continue;
      const targetKey = parseOptionalString(getField(item, "targetKey", "target_key")) ?? "";
      const directory = Boolean(getField(item, "directory"));
      const quarantined = Boolean(getField(item, "quarantined"));
      const projected = Boolean(getField(item, "projected"));
      const outcome = normalizeBatchOutcome(
        getField(item, "outcomeKind", "outcome_kind") ?? getField(item, "outcome"),
        directory,
        quarantined,
      );
      const fileId =
        parseOptionalString(getField(item, "fileId", "file_id")) ??
        parseOptionalString(getField(item, "itemId", "item_id"));
      const workId = parseOptionalString(getField(item, "workId", "work_id"));
      const rawWorkIds = getField(item, "workIds", "work_ids");
      const workIds: string[] = [];
      if (Array.isArray(rawWorkIds)) {
        for (const wid of rawWorkIds) {
          if (typeof wid === "string" && wid) workIds.push(wid);
        }
      }
      if (workId && !workIds.includes(workId)) {
        workIds.push(workId);
      }
      entries.push({
        target_key: targetKey,
        outcome,
        projected,
        quarantined,
        directory,
        ...(fileId !== null ? { file_id: fileId } : {}),
        ...(workId !== null ? { work_id: workId } : {}),
        work_ids: workIds,
      });
    }
  }

  let summary: RustBatchResultsSummary | null = null;
  const summaryObj = isObject(getField(obj, "summary")) ? (getField(obj, "summary") as JsonObject) : null;
  if (summaryObj) {
    const importedFileIds: string[] = [];
    const rawFids = getField(summaryObj, "importedFileIds", "imported_file_ids");
    if (Array.isArray(rawFids)) {
      for (const id of rawFids) {
        if (typeof id === "string" && id) importedFileIds.push(id);
      }
    }
    const importedWorkIds: string[] = [];
    const rawWids = getField(summaryObj, "importedWorkIds", "imported_work_ids");
    if (Array.isArray(rawWids)) {
      for (const id of rawWids) {
        if (typeof id === "string" && id) importedWorkIds.push(id);
      }
    }
    summary = {
      processed_count:
        parseSafeNonNegativeInt(getField(summaryObj, "processedCount", "processed_count")) ?? 0,
      added_projected_files:
        parseSafeNonNegativeInt(
          getField(summaryObj, "addedProjectedFiles", "added_projected_files"),
        ) ?? 0,
      updated_projected_files:
        parseSafeNonNegativeInt(
          getField(summaryObj, "updatedProjectedFiles", "updated_projected_files"),
        ) ?? 0,
      imported_file_count:
        parseSafeNonNegativeInt(
          getField(summaryObj, "importedFileCount", "imported_file_count"),
        ) ?? 0,
      imported_work_count:
        parseSafeNonNegativeInt(
          getField(summaryObj, "importedWorkCount", "imported_work_count"),
        ) ?? 0,
      unchanged_count:
        parseSafeNonNegativeInt(getField(summaryObj, "unchangedCount", "unchanged_count")) ?? 0,
      confirmed_skip_count:
        parseSafeNonNegativeInt(
          getField(summaryObj, "confirmedSkipCount", "confirmed_skip_count"),
        ) ?? 0,
      skipped_count:
        parseSafeNonNegativeInt(getField(summaryObj, "skippedCount", "skipped_count")) ?? 0,
      failed_count:
        parseSafeNonNegativeInt(getField(summaryObj, "failedCount", "failed_count")) ?? 0,
      quarantined_count:
        parseSafeNonNegativeInt(getField(summaryObj, "quarantinedCount", "quarantined_count")) ?? 0,
      directory_count:
        parseSafeNonNegativeInt(getField(summaryObj, "directoryCount", "directory_count")) ?? 0,
      missing_mapping_count:
        parseSafeNonNegativeInt(
          getField(summaryObj, "missingMappingCount", "missing_mapping_count"),
        ) ?? 0,
      total_targets:
        parseSafeNonNegativeInt(getField(summaryObj, "totalTargets", "total_targets")) ?? 0,
      results_expired: Boolean(getField(summaryObj, "resultsExpired", "results_expired")),
      imported_file_ids: importedFileIds,
      imported_work_ids: importedWorkIds,
    };
  }

  return { coverage, entries, summary, nextCursor };
}

// ---------------------------------------------------------------------------
// UI display projection from authoritative Rust `TroveUiActivity` snapshot
// ---------------------------------------------------------------------------

function deriveEtaKind(params: {
  readonly state: ObservedJobState;
  readonly waitingReason: WaitingReason;
  readonly stale: boolean;
  readonly totalKind: TotalKind;
  readonly etaSeconds: number | null;
}): EtaKind {
  if (isTerminalState(params.state)) {
    return params.state === "succeeded" ? "done" : "unknown";
  }
  if (params.stale || params.waitingReason === "disconnected") return "disconnected";
  if (params.state === "paused" || params.waitingReason === "paused") return "paused";
  if (params.waitingReason === "stalled") return "stalled";
  if (params.waitingReason === "backoff") return "backoff";
  if (params.waitingReason === "queued") return "queued";
  if (params.waitingReason === "estimating") return "estimating";
  if (params.etaSeconds === null) {
    return params.totalKind === "unknown" ? "unknown" : "estimating";
  }
  return params.totalKind === "estimated" ? "estimated" : "exact";
}

function projectStageMeterForUi(
  meter: StageMeterView,
  jobState: ObservedJobState,
  jobStale: boolean,
): StageMeterView {
  const stale = jobStale || meter.waiting_reason === "disconnected";
  return {
    ...meter,
    eta_kind:
      meter.eta_kind ??
      deriveEtaKind({
        state: jobState,
        waitingReason: meter.waiting_reason,
        stale,
        totalKind: meter.total_kind,
        etaSeconds: meter.eta_seconds ?? null,
      }),
  };
}

function deriveTargetStatusForUi(target: JobTargetRowState): ObservedJobState {
  if (target.status) return target.status;
  if (target.awaiting_durable_reconcile) return "unobserved";
  if (target.failure_label != null || target.phase === "failed") return "failed";
  if (target.phase === "cancelled" || target.phase === "canceled") return "cancelled";
  if (target.projected || target.phase === "done" || target.phase === "succeeded" || target.phase === "completed") {
    return "succeeded";
  }
  if (target.phase === "paused" || target.waiting_reason === "paused") return "paused";
  if (target.phase === "queued" || target.waiting_reason === "queued") return "pending";
  return "running";
}

export interface RawRustActivitySnapshotEnvelopeJson extends ActivitySnapshot {
  readonly can_control_jobs?: boolean;
  readonly pending_work?: readonly PendingActivityWorkDirective[];
}

/**
 * Parse a `TroveUiActivity` JSON snapshot into:
 * - `snapshot`: UI-ready `ActivitySnapshot` with fail-closed `can_pause`/`can_resume`/`can_retry`
 *   and display-only `eta_kind`/target `status` derived directly from Rust's authoritative fields.
 * - `pendingWork`: unacknowledged host-transport `ActivityWork` directives embedded by Rust.
 */
export function parseAndProjectRustActivitySnapshot(
  rawJson: string | RawRustActivitySnapshotEnvelopeJson,
  options: {
    readonly canControlJobs: boolean;
    readonly getAuthoritativeJobCapabilities?: (
      runCommandId: string,
    ) => AuthoritativeJobCapabilities | null;
  },
): {
  readonly snapshot: ActivitySnapshot;
  readonly pendingWork: readonly PendingActivityWorkDirective[];
} {
  const parsed = typeof rawJson === "string" ? JSON.parse(rawJson) as RawRustActivitySnapshotEnvelopeJson : rawJson;
  const pendingWork = Array.isArray(parsed.pending_work) ? parsed.pending_work : [];
  const effectiveControl =
    options.canControlJobs && (parsed.can_control_jobs ?? true);
  const hasAuthoritativeLookup = typeof options.getAuthoritativeJobCapabilities === "function";

  const jobs: JobRowState[] = (parsed.jobs ?? []).map((job) => {
    const state = job.progress.state;
    const terminal = isTerminalState(state);
    const rawJob = job as JobRowState & {
      readonly server_can_pause?: boolean;
      readonly server_can_resume?: boolean;
    };
    const authCaps = hasAuthoritativeLookup
      ? options.getAuthoritativeJobCapabilities!(job.run_command_id)
      : null;
    const rustCanPause =
      typeof rawJob.server_can_pause === "boolean"
        ? rawJob.server_can_pause === true && job.supports_pause === true
        : job.supports_pause === true && (job.can_pause ?? true);
    const rustCanResume =
      typeof rawJob.server_can_resume === "boolean"
        ? rawJob.server_can_resume === true && job.supports_resume === true
        : job.supports_resume === true && (job.can_resume ?? true);
    const serverCanPause = hasAuthoritativeLookup
      ? rustCanPause && authCaps?.canPause === true
      : rustCanPause;
    const serverCanResume = hasAuthoritativeLookup
      ? rustCanResume && authCaps?.canResume === true
      : rustCanResume;

    const canPause =
      effectiveControl &&
      !terminal &&
      serverCanPause &&
      (state === "pending" || state === "running");
    const canResume =
      effectiveControl &&
      !terminal &&
      serverCanResume &&
      state === "paused";
    const canCancel =
      effectiveControl &&
      !terminal &&
      state !== "unobserved" &&
      job.supports_cancel;

    const projectedProgress: JobProgressView = {
      ...job.progress,
      eta_kind:
        job.progress.eta_kind ??
        deriveEtaKind({
          state,
          waitingReason: job.progress.waiting_reason,
          stale: job.progress.observation_stale,
          totalKind: job.progress.total_kind,
          etaSeconds: job.progress.eta_seconds ?? null,
        }),
      stage_meters: (job.progress.stage_meters ?? []).map((m) =>
        projectStageMeterForUi(m, state, job.progress.observation_stale),
      ),
    };

    const projectedTargets: Record<string, JobTargetRowState> = {};
    for (const [tKey, target] of Object.entries(job.targets ?? {})) {
      const targetStatus = deriveTargetStatusForUi(target);
      projectedTargets[tKey] = {
        ...target,
        status: targetStatus,
        eta_kind:
          target.eta_kind ??
          deriveEtaKind({
            state: targetStatus,
            waitingReason: target.waiting_reason,
            stale: target.observation_stale,
            totalKind: target.total_kind,
            etaSeconds: target.eta_seconds ?? null,
          }),
        stage_meters: (target.stage_meters ?? []).map((m) =>
          projectStageMeterForUi(m, targetStatus, target.observation_stale),
        ),
      };
    }

    return {
      ...job,
      progress: projectedProgress,
      targets: projectedTargets,
      supports_pause: canPause,
      supports_resume: canResume,
      supports_cancel: canCancel,
      // Bare `StartJob` retry is unsupported by `Job` proto — always fail-closed!
      supports_retry: false,
      can_pause: canPause,
      can_resume: canResume,
      can_cancel: canCancel,
      can_retry: false,
    };
  });

  const snapshot: ActivitySnapshot = {
    node_id: parsed.node_id,
    workspace_id: parsed.workspace_id,
    jobs,
    next_cursor: parsed.next_cursor ?? null,
    has_more: Boolean(parsed.has_more),
    status_filter: parsed.status_filter ?? null,
    provider_filter: parsed.provider_filter ?? null,
    origin_filter: parsed.origin_filter ?? null,
    badge: parsed.badge ?? { active_count: 0, has_error: false },
    active_observation_counts: parsed.active_observation_counts ?? {},
    focused_run_command_id: parsed.focused_run_command_id ?? null,
    view_this_batch: parsed.view_this_batch ?? null,
    loading: Boolean(parsed.loading),
    last_error: parsed.last_error
      ? sanitizeManagementUiError(parsed.last_error.code, Boolean(parsed.last_error.retryable))
      : null,
    availability: {
      available: true,
      reason_code: null,
      message: null,
    },
    closed: Boolean(parsed.closed),
  };

  return { snapshot, pendingWork };
}

// ---------------------------------------------------------------------------
// Thin ConnectRPC HTTPS Executor for Rust `TroveUiActivity`
// ---------------------------------------------------------------------------

interface ActiveStreamRecord {
  readonly generation: number;
  readonly key: JobObservationKey;
  readonly controller: AbortController;
  reader: ReadableStreamDefaultReader<Uint8Array> | null;
  readonly done: Promise<void>;
}

interface DurableFreshnessGuard {
  readonly attempt: number;
  readonly revision: number;
  readonly controlEpoch: number;
  readonly row: RustJobRowState;
}

function observationKeyId(key: JobObservationKey): string {
  return `${key.node_id}\0${key.workspace_id}\0${key.namespace}\0${key.run_command_id}`;
}

function hostIdentity(work: PendingActivityWorkDirective): ActivityTask {
  return { sessionId: work.session_id, generation: toBigIntTaskId(work.generation), taskId: toBigIntTaskId(work.task_id) };
}

function taskIdKey(task: ActivityTask): string {
  return [task.sessionId, task.generation, task.taskId].join("/");
}

function toBigIntTaskId(taskId: number | string | bigint): bigint {
  if (typeof taskId === "bigint") return taskId;
  if (typeof taskId === "number" && !Number.isSafeInteger(taskId)) {
    throw new Error("Invalid activity task identity");
  }
  return BigInt(taskId);
}

/**
 * Create a thin ConnectRPC HTTPS executor that fulfills host-transport
 * `ActivityWork` directives emitted by Rust `TroveUiActivity`.
 */
export function createWebManagementActivityExecutor(
  options: WebManagementActivityExecutorOptions,
): WebManagementActivityExecutor {
  const baseUrl = options.baseUrl.replace(/\/+$/, "");
  const workspaceId = options.workspaceId;
  const nodeId = options.nodeId;
  const token = options.token;
  const managementToken = options.managementToken?.trim() ?? "";
  const fetchFn = options.fetchImpl ?? globalThis.fetch.bind(globalThis);
  const stalenessCheckIntervalMs =
    options.stalenessCheckIntervalMs ?? DEFAULT_STALENESS_CHECK_INTERVAL_MS;

  let closed = false;
  let closingPromise: Promise<void> | null = null;
  let attachedSession: WorkerActivitySessionHandle | null = null;
  let attachedHooks: ActivityExecutorAttachHooks | null = null;
  let stalenessTimer: ReturnType<typeof setInterval> | null = null;

  // All in-flight async tasks (fetches, stream pumps, reader cancels, FFI deliveries)
  // tracked strictly so `close()` NEVER settles while async work is still running (Fix #8).
  const inFlightTasks = new Set<Promise<void>>();
  const inFlightControllers = new Set<AbortController>();
  const pendingTaskControllers = new Map<string, AbortController>();
  const startedTaskIds = new Set<string>();
  // Retain a completed transport result only until the two-sided handoff succeeds.
  const replies = new Map<string, { task: ActivityTask; json: string }>();
  const receipts = new Map<string, ActivityTask>();
  const activeStreams = new Map<string, ActiveStreamRecord>();

  // Thin transport-ordering & listing-reconciliation metadata (NOT business state):
  let listJobsSeq = 0;
  let completedListGeneration = 0;
  let controlEpochCounter = 0;
  const durableFreshnessByJob = new Map<string, DurableFreshnessGuard>();
  const authoritativeCapabilitiesByJob = new Map<string, AuthoritativeJobCapabilities>();
  const panelWatchedKeys = new Map<string, JobObservationKey>();
  const lastSeenStateByJob = new Map<string, ObservedJobState>();
  const lastReacquiredListGenByJob = new Map<string, number>();

  const trackTask = (promise: Promise<void>): Promise<void> => {
    inFlightTasks.add(promise);
    void promise.finally(() => {
      inFlightTasks.delete(promise);
    });
    return promise;
  };

  const trackController = (): AbortController => {
    const controller = new AbortController();
    inFlightControllers.add(controller);
    return controller;
  };

  const untrackController = (controller: AbortController): void => {
    inFlightControllers.delete(controller);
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

  const notifyAuthRevoked = (error: UiError): void => {
    if (closed) return;
    attachedHooks?.onAuthRevoked(error);
  };

  async function callUnary(
    method: string,
    payload: Record<string, unknown>,
    controller: AbortController,
  ): Promise<unknown> {
    if (closed) {
      throw new ManagementRpcError(
        makeRustUiError("closed", "Management activity executor is closed"),
      );
    }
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

      if (response.redirected || response.type === "opaqueredirect") {
        const sanitized = sanitizeManagementUiError("permission_denied", false);
        throw new ManagementRpcError(makeRustUiError(sanitized.code, sanitized.message, false));
      }

      const rawText = await response.text();
      let parsed: unknown = {};
      if (rawText.trim().length > 0) {
        try {
          parsed = JSON.parse(rawText);
        } catch {
          if (!response.ok) {
            const code = mapConnectErrorCode(null, response.status);
            const sanitized = sanitizeManagementUiError(code, response.status >= 500);
            throw new ManagementRpcError(
              makeRustUiError(sanitized.code, sanitized.message, Boolean(sanitized.retryable)),
            );
          }
          const sanitized = sanitizeManagementUiError("internal", false);
          throw new ManagementRpcError(makeRustUiError(sanitized.code, sanitized.message, false));
        }
      }

      if (!response.ok) {
        const errObj = isObject(parsed) ? parsed : {};
        const codeStr = parseOptionalString(getField(errObj, "code"));
        const mapped = mapConnectErrorCode(codeStr, response.status);
        const sanitized = sanitizeManagementUiError(
          mapped,
          mapped === "unavailable" || mapped === "deadline_exceeded",
        );
        throw new ManagementRpcError(
          makeRustUiError(sanitized.code, sanitized.message, Boolean(sanitized.retryable)),
        );
      }

      return parsed;
    } catch (error) {
      if (error instanceof ManagementRpcError) throw error;
      if (controller.signal.aborted || closed) {
        const sanitized = sanitizeManagementUiError("cancelled", false);
        throw new ManagementRpcError(makeRustUiError(sanitized.code, sanitized.message, false));
      }
      const sanitized = sanitizeManagementUiError("unavailable", true);
      throw new ManagementRpcError(makeRustUiError(sanitized.code, sanitized.message, true));
    }
  }

  function recordJobMetadata(
    row: RustJobRowState,
    capabilities: AuthoritativeJobCapabilities,
    bumpControlEpoch: boolean,
  ): void {
    const incomingAttempt = row.progress.watermark.attempt;
    const incomingRevision = row.durable_revision ?? 0;
    const prev = durableFreshnessByJob.get(row.run_command_id);
    const nextControlEpoch = bumpControlEpoch
      ? ++controlEpochCounter
      : (prev?.controlEpoch ?? 0);

    const isFresherOrEqual =
      !prev ||
      bumpControlEpoch ||
      incomingAttempt > prev.attempt ||
      (incomingAttempt === prev.attempt && incomingRevision >= prev.revision);

    if (isFresherOrEqual) {
      authoritativeCapabilitiesByJob.set(row.run_command_id, capabilities);
      durableFreshnessByJob.set(row.run_command_id, {
        attempt: Math.max(incomingAttempt, prev?.attempt ?? 0),
        revision:
          prev && incomingAttempt > prev.attempt
            ? incomingRevision
            : Math.max(incomingRevision, prev?.revision ?? 0),
        controlEpoch: nextControlEpoch,
        row,
      });
    }
  }

  function isStaleDurableRow(
    row: RustJobRowState,
    requestStartedControlEpoch: number,
  ): DurableFreshnessGuard | null {
    const prev = durableFreshnessByJob.get(row.run_command_id);
    if (!prev) return null;
    if (requestStartedControlEpoch < prev.controlEpoch) {
      return prev;
    }
    const incomingAttempt = row.progress.watermark.attempt;
    const incomingRevision = row.durable_revision ?? 0;
    if (incomingAttempt < prev.attempt) {
      return prev;
    }
    if (incomingAttempt === prev.attempt && incomingRevision > 0 && prev.revision > 0 && incomingRevision < prev.revision) {
      return prev;
    }
    // Never allow a stale pre-Resume `paused` response from an older request to
    // clobber a fresher active/terminal state on the same attempt when revision didn't advance.
    if (
      incomingAttempt === prev.attempt &&
      incomingRevision <= prev.revision &&
      row.progress.state === "paused" &&
      prev.row.progress.state !== "paused"
    ) {
      return prev;
    }
    return null;
  }

  function acknowledge(session: WorkerActivitySessionHandle, task: ActivityTask): void {
    const id = taskIdKey(task);
    receipts.set(id, task);
    if (session.acknowledgeWork(task) || session.workDisposition(task) === "Retired") {
      receipts.delete(id);
      replies.delete(id);
    }
  }

  async function submitResult(session: WorkerActivitySessionHandle, task: ActivityTask, json: string): Promise<void> {
    const id = taskIdKey(task);
    replies.set(id, { task, json });
    try {
      const result = await session.completeWorkJson(task, json);
      if (result.disposition === "Accepted" || result.disposition === "Duplicate") {
        acknowledge(session, task);
      } else if (result.disposition === "Retired") {
        replies.delete(id);
      } else {
        throw new Error("Mismatched activity result: " + result.disposition);
      }
    } catch {
      // A lost response cannot justify a second Pause/Resume/Cancel RPC.
      try {
        await session.reconcileWork();
      } catch {
        // Session may be closing; still inspect synchronous disposition below.
      }
      try {
        const status = session.workDisposition(task);
        if (status === "Accepted") acknowledge(session, task);
        if (status === "Retired") {
          receipts.delete(id);
          replies.delete(id);
        }
      } catch {
        // Keep the original result for the next reconciliation on this session.
      }
      if (replies.has(id)) attachedHooks?.onDeliveryError?.(makeRustUiError("outcome_unknown", "Activity receipt remains unresolved"));
    }
  }

  async function deliverCompleteWork(
    session: WorkerActivitySessionHandle,
    task: ActivityTask,
    reply: RustActivityReply,
  ): Promise<void> {
    if (closed || attachedSession !== session) return;
    await submitResult(session, task, JSON.stringify(reply));
  }

  async function deliverIntent(
    session: WorkerActivitySessionHandle,
    intent: Record<string, unknown>,
  ): Promise<void> {
    if (closed || attachedSession !== session) return;
    try {
      await session.dispatchJson(JSON.stringify(intent));
    } catch {
      // Session may have been closed or superseded concurrently.
    }
  }

  async function stopStreamAndAwait(keyId: string, generation?: number): Promise<void> {
    const record = activeStreams.get(keyId);
    if (!record || (generation !== undefined && record.generation !== generation)) return;
    record.controller.abort();
    if (record.reader) {
      try {
        await record.reader.cancel();
      } catch {
        // Ignore cancel errors on already-closed streams.
      }
    }
    await Promise.allSettled([record.done]);
    if (activeStreams.get(keyId) === record) {
      activeStreams.delete(keyId);
    }
  }

  function startWatchStream(
    session: WorkerActivitySessionHandle,
    key: JobObservationKey,
    generation: number,
  ): void {
    if (closed || attachedSession !== session) return;
    const keyId = observationKeyId(key);
    const existing = activeStreams.get(keyId);
    if (existing && existing.generation >= generation) return;
    if (existing) void trackTask(stopStreamAndAwait(keyId, existing.generation));

    const controller = trackController();
    let record!: ActiveStreamRecord;

    const pumpPromise = (async () => {
      let lastObsStatus: ObservationLifecycleStatus | null = null;
      let endedCleanly = false;
      try {
        const response = await fetchFn(`${baseUrl}${MANAGEMENT_SERVICE_PREFIX}/WatchJobProgress`, {
          method: "POST",
          mode: "cors",
          credentials: "omit",
          redirect: "error",
          cache: "no-store",
          referrerPolicy: "no-referrer",
          headers: buildHeaders("application/connect+json"),
          body: encodeConnectJsonFrame({
            commandId: key.run_command_id,
            workspaceId: key.workspace_id,
          }),
          signal: controller.signal,
        });

        if (closed || controller.signal.aborted) return;

        if (response.redirected || response.type === "opaqueredirect") {
          const sanitized = sanitizeManagementUiError("permission_denied", false);
          throw new ManagementRpcError(makeRustUiError(sanitized.code, sanitized.message, false));
        }

        if (!response.ok) {
          const rawText = await response.text().catch(() => "");
          let codeStr: string | null = null;
          try {
            const parsedErr = JSON.parse(rawText);
            if (isObject(parsedErr)) {
              codeStr = parseOptionalString(getField(parsedErr, "code"));
            }
          } catch {
            // Non-JSON error body — never echo raw text
          }
          const code = mapConnectErrorCode(codeStr, response.status);
          const sanitized = sanitizeManagementUiError(
            code,
            code === "unavailable" || code === "deadline_exceeded",
          );
          if (code === "unauthenticated" || code === "permission_denied") {
            notifyAuthRevoked(makeRustUiError(sanitized.code, sanitized.message, false));
            return;
          }
          throw new ManagementRpcError(
            makeRustUiError(sanitized.code, sanitized.message, Boolean(sanitized.retryable)),
          );
        }

        const contentType = (response.headers.get("content-type") ?? "").toLowerCase();
        const decoder = new TextDecoder();

        const handleParsedFrame = async (frameJson: unknown): Promise<void> => {
          const mapped = mapWireProgressFrameToRust(frameJson);
          if (!mapped || closed || controller.signal.aborted) return;
          lastObsStatus = mapped.observationStatus;

          // Keep monotonic attempt tracking in sync with live frames so an older
          // durable `ListJobs` response cannot regress a newer live attempt (Fix #6).
          const existingFresh = durableFreshnessByJob.get(key.run_command_id);
          if (
            existingFresh &&
            mapped.progress.watermark.attempt > existingFresh.attempt
          ) {
            durableFreshnessByJob.set(key.run_command_id, {
              ...existingFresh,
              attempt: mapped.progress.watermark.attempt,
            });
          }

          await deliverIntent(session, {
            kind: "receive_progress_frame",
            watch_generation: generation,
            key,
            progress: mapped.progress,
            active_targets: mapped.activeTargets,
          });
        };

        if (!response.body) {
          const text = await response.text();
          if (text.trim()) {
            await handleParsedFrame(JSON.parse(text));
          }
          endedCleanly =
            lastObsStatus === "completed" || lastObsStatus === "inactive_unobserved";
        } else if (contentType.includes("application/connect+json")) {
          const reader = response.body.getReader();
          record.reader = reader;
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
                      makeRustUiError("unsupported", "Compressed Connect frames are not supported"),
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
                        notifyAuthRevoked(makeRustUiError(errCode, errMsg));
                        return;
                      }
                      throw new ManagementRpcError(makeRustUiError(errCode, errMsg, true));
                    }
                    endedCleanly =
                      lastObsStatus === "completed" || lastObsStatus === "inactive_unobserved";
                    break;
                  }

                  if (payloadText.trim().length > 0) {
                    await handleParsedFrame(JSON.parse(payloadText));
                  }
                }
              }
            }
          } finally {
            record.reader = null;
            try {
              await reader.cancel();
            } catch {
              // Ignore cancel errors on closed stream
            }
            try {
              reader.releaseLock();
            } catch {
              // Ignore already-released reader
            }
          }

          if (!endStreamReceived) {
            endedCleanly =
              lastObsStatus === "completed" || lastObsStatus === "inactive_unobserved";
          }
        } else {
          const reader = response.body.getReader();
          record.reader = reader;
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
                await handleParsedFrame(JSON.parse(trimmed));
              }
            }
            const rest = (pendingText + decoder.decode()).trim();
            if (rest && !closed && !controller.signal.aborted) {
              await handleParsedFrame(JSON.parse(rest));
            }
          } finally {
            record.reader = null;
            try {
              await reader.cancel();
            } catch {
              // Ignore cancel errors
            }
            try {
              reader.releaseLock();
            } catch {
              // Ignore releaseLock errors
            }
          }
          endedCleanly =
            lastObsStatus === "completed" || lastObsStatus === "inactive_unobserved";
        }
      } catch (error) {
        if (controller.signal.aborted || closed) return;
        if (
          error instanceof ManagementRpcError &&
          (error.uiError.code === "permission_denied" || error.uiError.code === "unauthenticated")
        ) {
          notifyAuthRevoked(error.uiError);
          return;
        }
        endedCleanly = false;
      } finally {
        untrackController(controller);
        // Fix #5: ALWAYS remove the dead stream record on exit so subsequent
        // refreshes or `pending -> running` transitions can cleanly re-watch!
        if (activeStreams.get(keyId) === record) {
          activeStreams.delete(keyId);
        }
      }

      if (controller.signal.aborted || closed || attachedSession !== session) return;

      if (
        endedCleanly &&
        (lastObsStatus === "completed" || lastObsStatus === "inactive_unobserved")
      ) {
        await deliverIntent(session, {
          kind: "stream_completed",
          watch_generation: generation,
          key,
          status: lastObsStatus,
        });
      } else {
        await deliverIntent(session, {
          kind: "stream_disconnected",
          watch_generation: generation,
          key,
        });
      }
    })();

    record = {
      key,
      generation,
      controller,
      reader: null,
      done: trackTask(pumpPromise),
    };
    activeStreams.set(keyId, record);
  }

  function executeDirective(
    session: WorkerActivitySessionHandle,
    directive: PendingActivityWorkDirective,
  ): void {
    if (closed || attachedSession !== session) return;
    const taskId = hostIdentity(directive);
    const tKey = taskIdKey(taskId);
    if (startedTaskIds.has(tKey)) return;

    const work = directive.work;
    // `check_local_file_visibility` is executed strictly by Rust `TroveUiActivity`
    // against the local WASM/OPFS library — NEVER handled by remote HTTPS transport!
    if (work.kind === "check_local_file_visibility") {
      return;
    }

    if (session.workDisposition(taskId) !== "Outstanding") return;
    startedTaskIds.add(tKey);
    const existing = replies.get(tKey);
    if (existing) {
      void trackTask(submitResult(session, existing.task, existing.json).finally(() => startedTaskIds.delete(tKey)));
      return;
    }
    const controller = trackController();
    pendingTaskControllers.set(tKey, controller);

    const run = async (): Promise<void> => {
      try {
        switch (work.kind) {
          case "list_jobs": {
            const mySeq = ++listJobsSeq;
            const startedControlEpoch = controlEpochCounter;
            const resp = await callUnary(
              "ListJobs",
              {
                workspaceId: work.workspace_id,
                after: work.after,
                limit: work.limit,
                newestFirst: true,
                ...(work.status_filter ? { state: work.status_filter } : {}),
                ...(work.provider_filter ? { providerId: work.provider_filter } : {}),
                ...(work.origin_filter ? { origin: work.origin_filter } : {}),
              },
              controller,
            );
            if (closed || controller.signal.aborted || mySeq < listJobsSeq) return;

            const obj = isObject(resp) ? resp : {};
            const rawJobs = getField(obj, "jobs");
            const rows: RustJobRowState[] = [];
            if (Array.isArray(rawJobs)) {
              for (const item of rawJobs) {
                const mapped = mapWireJobToRustRow(item, work.node_id || nodeId, work.workspace_id);
                if (!mapped) continue;
                // Fix #6: Never let a concurrent pre-control/older-attempt ListJobs
                // response overwrite newer lifecycle state!
                const fresher = isStaleDurableRow(mapped.row, startedControlEpoch);
                if (fresher) {
                  rows.push(fresher.row);
                } else {
                  recordJobMetadata(mapped.row, mapped.capabilities, false);
                  rows.push(mapped.row);
                }
              }
            }
            const nextCursor = parseOptionalString(getField(obj, "next"));
            completedListGeneration += 1;
            await deliverCompleteWork(session, taskId, {
              kind: "jobs_loaded",
              jobs: rows,
              ...(nextCursor !== null ? { next_cursor: nextCursor } : {}),
              append: work.after.length > 0,
            });
            return;
          }

          case "read_durable_job_state": {
            const startedControlEpoch = controlEpochCounter;
            const resp = await callUnary(
              "GetJob",
              {
                commandId: work.key.run_command_id,
                workspaceId: work.key.workspace_id,
              },
              controller,
            );
            if (closed || controller.signal.aborted) return;

            const mapped = mapWireJobToRustRow(resp, work.key.node_id || nodeId, work.key.workspace_id);
            if (!mapped || mapped.row.run_command_id !== work.key.run_command_id) {
              await deliverCompleteWork(session, taskId, {
                kind: "failed",
                error: makeRustUiError("internal", "GetJob returned an invalid Job payload"),
              });
              return;
            }
            // Preserve the read's reply category even when a newer control won the race.
            const fresher = isStaleDurableRow(mapped.row, startedControlEpoch);
            if (!fresher) recordJobMetadata(mapped.row, mapped.capabilities, false);
            await deliverCompleteWork(session, taskId, {
              kind: "durable_job_loaded",
              key: work.key,
              job: fresher?.row ?? mapped.row,
            });
            return;
          }

          case "start_watch_job_progress": {
            startWatchStream(session, work.key, work.watch_generation);
            await deliverCompleteWork(session, taskId, {
              kind: "watch_acknowledged",
              key: work.key,
            });
            return;
          }

          case "stop_watch_job_progress": {
            // Fix #8: Await full stream/reader drain BEFORE acknowledging StopWatchJobProgress!
            await stopStreamAndAwait(observationKeyId(work.key), work.watch_generation);
            await deliverCompleteWork(session, taskId, {
              kind: "watch_acknowledged",
              key: work.key,
            });
            return;
          }

          case "list_job_targets": {
            const resp = await callUnary(
              "ListJobTargets",
              {
                commandId: work.run_command_id,
                workspaceId: work.workspace_id,
                afterTargetKey: work.after_target_key,
                limit: work.limit,
                filter: "JOB_TARGET_FILTER_ALL",
              },
              controller,
            );
            if (closed || controller.signal.aborted) return;

            const obj = isObject(resp) ? resp : {};
            const rawTargets = getField(obj, "targets");
            const targets: RustJobTargetRowState[] = [];
            if (Array.isArray(rawTargets)) {
              for (const item of rawTargets) {
                const mapped = mapWireDurableTargetToRust(item);
                if (mapped) targets.push(mapped);
              }
            }
            const nextTargetKey = parseOptionalString(
              getField(obj, "nextTargetKey", "next_target_key"),
            );
            await deliverCompleteWork(session, taskId, {
              kind: "targets_loaded",
              run_command_id: work.run_command_id,
              targets,
              ...(nextTargetKey !== null ? { next_target_key: nextTargetKey } : {}),
              append: work.after_target_key.length > 0,
            });
            return;
          }

          case "pause_job":
          case "resume_job":
          case "cancel_job": {
            const rpcMethod =
              work.kind === "pause_job"
                ? "PauseJob"
                : work.kind === "resume_job"
                  ? "ResumeJob"
                  : "CancelJob";
            // Bump control epoch immediately on control dispatch so any earlier in-flight
            // `ListJobs` / `GetJob` response cannot overwrite this newer transition (Fix #6)!
            const prevFresh = durableFreshnessByJob.get(work.run_command_id);
            const bumpedEpoch = ++controlEpochCounter;
            if (prevFresh) {
              durableFreshnessByJob.set(work.run_command_id, {
                ...prevFresh,
                controlEpoch: bumpedEpoch,
              });
            }

            const resp = await callUnary(
              rpcMethod,
              {
                commandId: work.run_command_id,
                workspaceId: work.workspace_id,
              },
              controller,
            );
            if (closed || controller.signal.aborted) return;

            const mapped = mapWireJobToRustRow(resp, nodeId, work.workspace_id);
            if (!mapped || mapped.row.run_command_id !== work.run_command_id) {
              await deliverCompleteWork(session, taskId, {
                kind: "failed",
                error: makeRustUiError("internal", `${rpcMethod} returned an invalid Job payload`),
              });
              return;
            }

            // If paused/cancelled, stop any active watch stream cleanly before reporting!
            if (
              (work.kind === "pause_job" || work.kind === "cancel_job") &&
              !ACTIVE_JOB_STATES.has(mapped.row.progress.state)
            ) {
              const key: JobObservationKey = {
                node_id: nodeId,
                workspace_id: work.workspace_id,
                namespace: mapped.row.namespace,
                run_command_id: work.run_command_id,
              };
              await stopStreamAndAwait(observationKeyId(key));
            }

            recordJobMetadata(mapped.row, mapped.capabilities, true);
            await deliverCompleteWork(session, taskId, {
              kind: "job_control_applied",
              job: mapped.row,
            });
            return;
          }

          case "list_job_results": {
            const resp = await callUnary(
              "ListJobResults",
              {
                commandId: work.run_command_id,
                workspaceId: work.workspace_id,
                after: work.after,
                limit: work.limit,
              },
              controller,
            );
            if (closed || controller.signal.aborted) return;

            const mapped = mapWireJobResultsToRust(resp);
            await deliverCompleteWork(session, taskId, {
              kind: "job_results_loaded",
              run_command_id: work.run_command_id,
              coverage: mapped.coverage,
              entries: mapped.entries,
              ...(mapped.summary !== null ? { summary: mapped.summary } : {}),
              ...(mapped.nextCursor !== null ? { next_cursor: mapped.nextCursor } : {}),
            });
            return;
          }
        }
      } catch (error) {
        if (closed || controller.signal.aborted) return;
        const uiError: RustUiError =
          error instanceof ManagementRpcError
            ? error.uiError
            : makeRustUiError(
                "unavailable",
                error instanceof Error ? error.message : String(error),
                true,
              );
        if (uiError.code === "unauthenticated" || uiError.code === "permission_denied") {
          notifyAuthRevoked(uiError);
          return;
        }
        await deliverCompleteWork(session, taskId, {
          kind: "failed",
          error: uiError,
        });
      } finally {
        untrackController(controller);
        if (pendingTaskControllers.get(tKey) === controller) {
          pendingTaskControllers.delete(tKey);
        }
        startedTaskIds.delete(tKey);
      }
    };

    void trackTask(run());
  }

  function reconcileAutoObservations(
    session: WorkerActivitySessionHandle,
    snapshot: ActivitySnapshot,
    pendingWork: readonly PendingActivityWorkDirective[],
  ): void {
    if (closed || attachedSession !== session || snapshot.closed) return;

    const pendingWatchOrDurable = new Set<string>();
    for (const d of pendingWork) {
      if (
        d.work.kind === "start_watch_job_progress" ||
        d.work.kind === "stop_watch_job_progress" ||
        d.work.kind === "read_durable_job_state"
      ) {
        pendingWatchOrDurable.add(observationKeyId(d.work.key));
      }
    }

    const jobsById = new Map<string, JobRowState>();
    for (const job of snapshot.jobs) {
      jobsById.set(job.run_command_id, job);
    }

    // Paused and terminal jobs may have no active watch. Their metadata
    // belongs to the current listing just like that of running jobs.
    for (const id of lastSeenStateByJob.keys()) {
      if (jobsById.has(id)) continue;
      lastSeenStateByJob.delete(id);
      lastReacquiredListGenByJob.delete(id);
      durableFreshnessByJob.delete(id);
      authoritativeCapabilitiesByJob.delete(id);
    }

    // Fix #7: Release automatic watches for jobs that LEFT the listing OR transitioned to paused/terminal!
    for (const [runCommandId, key] of Array.from(panelWatchedKeys.entries())) {
      const currentJob = jobsById.get(runCommandId);
      const shouldRelease =
        !currentJob || currentJob.namespace !== key.namespace ||
        currentJob.node_id !== key.node_id || currentJob.workspace_id !== key.workspace_id ||
        isTerminalState(currentJob.progress.state) ||
        currentJob.progress.state === "paused";
      if (shouldRelease) {
        panelWatchedKeys.delete(runCommandId);
        void trackTask(
          deliverIntent(session, {
            kind: "release_observation",
            key,
            observer_id: PANEL_OBSERVER_ID,
          }),
        );
      }
    }

    // Acquire or cleanly re-acquire watches for actively executing (`running`/`draining`) jobs (Fix #5)!
    for (const job of snapshot.jobs) {
      const id = job.run_command_id;
      const state = job.progress.state;
      const durableState = durableFreshnessByJob.get(id)?.row.progress.state;
      const prevState = lastSeenStateByJob.get(id);
      lastSeenStateByJob.set(id, state);

      const resumedIntoPending = prevState === "paused" && state === "pending";
      const executingFromDurable =
        durableState !== undefined &&
        isExecutingState(durableState) &&
        !isTerminalState(state) &&
        state !== "paused";
      if (!isExecutingState(state) && !executingFromDurable && !resumedIntoPending) continue;

      const key: JobObservationKey = {
        node_id: job.node_id || nodeId,
        workspace_id: job.workspace_id || workspaceId,
        namespace: job.namespace || "trove",
        run_command_id: id,
      };
      const keyId = observationKeyId(key);
      if (activeStreams.has(keyId) || pendingWatchOrDurable.has(keyId)) {
        panelWatchedKeys.set(id, key);
        continue;
      }

      const rustObserverCount = snapshot.active_observation_counts[id] ?? 0;
      if (rustObserverCount === 0) {
        panelWatchedKeys.set(id, key);
        lastReacquiredListGenByJob.set(id, completedListGeneration);
        void trackTask(
          deliverIntent(session, {
            kind: "acquire_observation",
            key,
            observer_id: PANEL_OBSERVER_ID,
          }),
        );
      } else {
        // Fix #5: Rust still holds a dead observation entry after an earlier
        // `InactiveUnobserved` EOF or exhausted reconnect while NO stream or durable recovery
        // is active. Re-acquire cleanly ONLY on a new `ListJobs` refresh OR state transition
        // into `running`/`draining` (never tight-looping on the same snapshot!).
        const transitionedToExecuting =
          prevState !== undefined && !isExecutingState(prevState) && isExecutingState(state);
        const lastReacqGen = lastReacquiredListGenByJob.get(id) ?? -1;
        const freshListRefresh = completedListGeneration > lastReacqGen;

        if (transitionedToExecuting || freshListRefresh) {
          panelWatchedKeys.set(id, key);
          lastReacquiredListGenByJob.set(id, completedListGeneration);
          void trackTask(
            (async () => {
              await deliverIntent(session, {
                kind: "release_observation",
                key,
                observer_id: PANEL_OBSERVER_ID,
              });
              if (!closed && attachedSession === session) {
                await deliverIntent(session, {
                  kind: "acquire_observation",
                  key,
                  observer_id: PANEL_OBSERVER_ID,
                });
              }
            })(),
          );
        }
      }
    }
  }

  async function verifyAuthorization(): Promise<
    | { readonly ok: true; readonly nodeId?: string | null }
    | { readonly ok: false; readonly error: UiError }
  > {
    if (closed) {
      return {
        ok: false,
        error: sanitizeManagementUiError("closed", false),
      };
    }
    const controller = trackController();
    let result:
      | { readonly ok: true; readonly nodeId?: string | null }
      | { readonly ok: false; readonly error: UiError } = {
      ok: false,
      error: sanitizeManagementUiError("unavailable", true),
    };
    const probeTask = (async () => {
      try {
        const resp = await callUnary(
          "ListJobs",
          { workspaceId, after: "", limit: 1 },
          controller,
        );
        const respObj = isObject(resp) ? resp : {};
        const resolvedNodeId = parseOptionalString(getField(respObj, "nodeId", "node_id"));
        result = {
          ok: true,
          nodeId: resolvedNodeId && resolvedNodeId.trim().length > 0 ? resolvedNodeId.trim() : null,
        };
      } catch (error) {
        const uiError: RustUiError =
          error instanceof ManagementRpcError
            ? error.uiError
            : (() => {
                const sanitized = sanitizeManagementUiError("unavailable", true);
                return makeRustUiError(sanitized.code, sanitized.message, true);
              })();
        result = { ok: false, error: uiError };
      } finally {
        untrackController(controller);
      }
    })();
    await trackTask(probeTask);
    return result;
  }

  function attach(
    session: WorkerActivitySessionHandle,
    hooks: ActivityExecutorAttachHooks,
  ): void {
    if (closed) return;
    attachedSession = session;
    attachedHooks = hooks;

    if (stalenessCheckIntervalMs > 0 && stalenessTimer === null) {
      stalenessTimer = setInterval(() => {
        void tickStaleness();
      }, stalenessCheckIntervalMs);
    }
  }

  function syncFromRustSnapshot(
    snapshot: ActivitySnapshot,
    pendingWork: readonly PendingActivityWorkDirective[],
  ): void {
    const session = attachedSession;
    if (closed || !session) return;

    // 1. Cancel any in-flight transport request whose `task_id` was cancelled by Rust!
    const currentTaskIds = new Set(pendingWork.map((d) => taskIdKey(hostIdentity(d))));
    for (const [tKey, controller] of Array.from(pendingTaskControllers.entries())) {
      if (!currentTaskIds.has(tKey)) {
        controller.abort();
        pendingTaskControllers.delete(tKey);
      }
    }

    // 2. Start execution for each new host-transport directive in `pending_work`.
    for (const directive of pendingWork) {
      executeDirective(session, directive);
    }

    // 3. Reconcile automatic panel observations (acquire new/recovered, release removed/finished).
    reconcileAutoObservations(session, snapshot, pendingWork);
  }

  async function tickStaleness(): Promise<void> {
    const session = attachedSession;
    if (closed || !session) return;
    for (const task of receipts.values()) acknowledge(session, task);
    for (const [id, pending] of replies) {
      if (startedTaskIds.has(id)) continue;
      startedTaskIds.add(id);
      await trackTask(submitResult(session, pending.task, pending.json).finally(() => startedTaskIds.delete(id)));
    }
    await trackTask(deliverIntent(session, { kind: "tick_staleness" }));
  }

  function close(): Promise<void> {
    if (closingPromise) return closingPromise;
    closed = true;

    closingPromise = (async () => {
      if (stalenessTimer !== null) {
        clearInterval(stalenessTimer);
        stalenessTimer = null;
      }

      const session = attachedSession;
      let failure: unknown;
      if (session) {
        try {
          // Freeze normal work, then drain the exact watch generations Rust retained.
          await session.beginClose();
          const pending = JSON.parse(session.pendingWorkJson()) as PendingActivityWorkDirective[];
          for (const item of pending) {
            const work = item.work;
            if (work.kind !== "stop_watch_job_progress") continue;
            await stopStreamAndAwait(observationKeyId(work.key), work.watch_generation);
            await submitResult(session, hostIdentity(item), JSON.stringify({ kind: "watch_acknowledged", key: work.key }));
          }
        } catch (error) {
          failure = error;
        }
      }

      // Abort every active stream controller and cancel every active stream reader.
      for (const stream of Array.from(activeStreams.values())) {
        stream.controller.abort();
        if (stream.reader) {
          void trackTask(stream.reader.cancel().catch(() => {}));
        }
      }

      // Abort every active unary fetch controller.
      for (const controller of Array.from(inFlightControllers)) {
        controller.abort();
      }

      // Fix #8: Strictly await ALL in-flight async work (deferred fetches, reader cancels,
      // stream pumps, and FFI deliveries) BEFORE final reconciliation and resolving `close()`!
      while (inFlightTasks.size > 0) {
        await Promise.allSettled(Array.from(inFlightTasks));
      }

      // Reconcile any unacknowledged receipts and prune cleanly-retired entries after
      // all in-flight tasks have settled while the session is still open.
      if (session) {
        try {
          const state = await session.reconcileWork();
          for (const task of state.unacknowledged) acknowledge(session, task);
        } catch (error) {
          if (failure === undefined) failure = error;
        }
        for (const [id, task] of Array.from(receipts.entries())) {
          try {
            const status = session.workDisposition(task);
            if (status === "Accepted") acknowledge(session, task);
            else if (status === "Retired") {
              receipts.delete(id);
              replies.delete(id);
            }
          } catch {
            // Keep unresolved entry so close() surfaces the real gap.
          }
        }
        for (const [id, entry] of Array.from(replies.entries())) {
          try {
            const status = session.workDisposition(entry.task);
            if (status === "Accepted") acknowledge(session, entry.task);
            else if (status === "Retired") {
              receipts.delete(id);
              replies.delete(id);
            }
          } catch {
            // Keep unresolved entry so close() surfaces the real gap.
          }
        }
      }

      activeStreams.clear();
      inFlightControllers.clear();
      pendingTaskControllers.clear();
      startedTaskIds.clear();
      panelWatchedKeys.clear();
      lastSeenStateByJob.clear();
      lastReacquiredListGenByJob.clear();
      durableFreshnessByJob.clear();
      authoritativeCapabilitiesByJob.clear();
      attachedSession = null;
      attachedHooks = null;
      if (failure) throw failure;
      if (receipts.size || replies.size) throw new Error("Activity work remains unacknowledged");
    })();

    return closingPromise;
  }

  return {
    verifyAuthorization,
    attach,
    syncFromRustSnapshot,
    getAuthoritativeJobCapabilities: (runCommandId: string) =>
      authoritativeCapabilitiesByJob.get(runCommandId) ?? null,
    tickStaleness,
    close,
  };
}
