/**
 * Faithful test double of Rust `TroveUiActivity` + `TroveUiApp` management auth
 * for deterministic offline Bun tests.
 *
 * Strictly mirrors `crates/trove-ffi/src/ui.rs` (`TroveUiApp::set_management_authorization`,
 * `TroveUiApp::open_activity`, `TroveUiActivity`) and `crates/trove-ui/src/management_ops/activity.rs`
 * (`ActivitySession`), INCLUDING:
 * - `#[serde(deny_unknown_fields)]` validation on every `ActivityIntent` & `ActivityReply`
 * - `ConnectionSession` starting with `remote_management: false` until `setManagementAuthorization`
 * - `pending_work_json()` / `complete_work_json(task, replyJson)` work-directive protocol
 * - Direct local execution of `CheckLocalFileVisibility` inside Rust (never remote `ListJobResults`)
 * - `ObservationGuard`, `cx.run_latest`, `TickStaleness`, `StreamCompleted`, `StreamDisconnected`,
 *   departed-target `awaiting_durable_reconcile`, and `ViewThisBatchState` folding.
 */

import { resetStream } from "./row-fixtures.ts";
import type {
  ActivitySnapshot,
  BatchViewStatus,
  ConnectionIntent,
  ConnectionSnapshot,
  JobObservationKey,
  ObservationLifecycleStatus,
  ObservationWatermark,
  ObservedJobState,
  ResultsCoverage,
  UiError,
  ViewThisBatchState,
  WaitingReason,
} from "@trove/panels";
import type {
  ActivityTask,
  ActivityWorkDirective,
  PendingActivityWorkDirective,
  RustActivityReply,
  RustBatchResultEntry,
  RustBatchResultsSummary,
  RustJobProgressView,
  RustJobRowState,
  RustJobTargetRowState,
  WorkerActivitySessionHandle,
} from "../src/worker/activity-bridge.ts";
import type {
  WorkerAsyncStream,
  WorkerSessionHandle,
  WorkerSnapshotEnvelope,
} from "../src/worker/runtime.ts";

// The Rust wire view includes aggregate counts beyond the panel's display subset.
interface RustViewThisBatch extends ViewThisBatchState {
  readonly distinct_file_count: number;
  readonly distinct_work_count: number;
}

const OBSERVATION_STALE_AFTER_MS = 1_000;
const MAX_WATCH_RECONNECT_ATTEMPTS = 5;
const MAX_RETIRED_OBSERVATION_IDS = 64;

const ALLOWED_STAGE_METER_KEYS = new Set([
  "phase",
  "unit",
  "stage_instance",
  "completed",
  "total",
  "total_kind",
  "percent",
  "rate_per_sec",
  "eta_seconds",
  "eta_basis",
  "waiting_reason",
  "bytes_retried",
]);

const ALLOWED_WATERMARK_KEYS = new Set([
  "attempt",
  "generation",
  "sequence",
  "stage_instance",
  "observation_id",
]);

const ALLOWED_TARGET_KEYS = new Set([
  "target_key",
  "name",
  "media_kind",
  "directory",
  "watermark",
  "phase",
  "unit",
  "completed",
  "total",
  "total_kind",
  "percent",
  "rate_per_sec",
  "eta_seconds",
  "eta_basis",
  "waiting_reason",
  "bytes_retried",
  "sealed",
  "projected",
  "excluded",
  "observation_stale",
  "awaiting_durable_reconcile",
  "failure_label",
  "stage_meters",
]);

const ALLOWED_PROGRESS_KEYS = new Set([
  "watermark",
  "observation_status",
  "state",
  "phase",
  "completed",
  "total",
  "total_kind",
  "exact_percent",
  "display_percent",
  "bytes_retried",
  "rate_per_sec",
  "eta_seconds",
  "eta_basis",
  "waiting_reason",
  "observation_stale",
  "targets_known",
  "targets_done",
  "targets_final",
  "last_sample_at_ms",
  "stage_meters",
]);

const ALLOWED_JOB_KEYS = new Set([
  "run_command_id",
  "namespace",
  "workspace_id",
  "node_id",
  "name",
  "provider_id",
  "origin",
  "durable_revision",
  "progress",
  "expanded",
  "targets",
  "next_target_cursor",
  "has_more_targets",
  "supports_pause",
  "supports_resume",
  "supports_cancel",
  "supports_retry",
  "server_can_pause",
  "server_can_resume",
  "error_id",
]);

const ALLOWED_OBS_KEY_FIELDS = new Set(["node_id", "workspace_id", "namespace", "run_command_id"]);

const ALLOWED_UI_ERROR_KEYS = new Set(["code", "message", "error_id", "retryable"]);

function assertAllowedKeys(
  obj: unknown,
  allowed: ReadonlySet<string>,
  label: string,
): void {
  if (typeof obj !== "object" || obj === null || Array.isArray(obj)) {
    throw new Error(`deny_unknown_fields(${label}): expected object`);
  }
  for (const key of Object.keys(obj as Record<string, unknown>)) {
    if (!allowed.has(key)) {
      throw new Error(`serde(deny_unknown_fields) violation in ${label}: unknown field "${key}"`);
    }
  }
}

function validateStageMeters(meters: unknown): void {
  if (!Array.isArray(meters)) throw new Error("stage_meters must be array");
  for (const m of meters) assertAllowedKeys(m, ALLOWED_STAGE_METER_KEYS, "StageMeterView");
}

function validateTarget(target: unknown): void {
  assertAllowedKeys(target, ALLOWED_TARGET_KEYS, "JobTargetRowState");
  const t = target as Record<string, unknown>;
  assertAllowedKeys(t.watermark, ALLOWED_WATERMARK_KEYS, "ObservationWatermark");
  validateStageMeters(t.stage_meters);
}

function validateProgress(progress: unknown): void {
  assertAllowedKeys(progress, ALLOWED_PROGRESS_KEYS, "JobProgressView");
  const p = progress as Record<string, unknown>;
  assertAllowedKeys(p.watermark, ALLOWED_WATERMARK_KEYS, "ObservationWatermark");
  validateStageMeters(p.stage_meters);
}

function validateJobRow(job: unknown): void {
  assertAllowedKeys(job, ALLOWED_JOB_KEYS, "JobRowState");
  const j = job as Record<string, unknown>;
  validateProgress(j.progress);
  if (typeof j.targets === "object" && j.targets !== null) {
    for (const t of Object.values(j.targets as Record<string, unknown>)) {
      validateTarget(t);
    }
  }
}

function validateActivityIntentStrict(intent: Record<string, unknown>): void {
  const kind = intent.kind;
  switch (kind) {
    case "set_node_id":
      assertAllowedKeys(intent, new Set(["kind", "node_id"]), "ActivityIntent::SetNodeId");
      return;
    case "set_management_capabilities":
      assertAllowedKeys(
        intent,
        new Set(["kind", "can_control_jobs"]),
        "ActivityIntent::SetManagementCapabilities",
      );
      return;
    case "load_jobs":
      assertAllowedKeys(
        intent,
        new Set(["kind", "status_filter", "provider_filter", "origin_filter", "reset"]),
        "ActivityIntent::LoadJobs",
      );
      return;
    case "acquire_observation":
    case "release_observation":
      assertAllowedKeys(intent, new Set(["kind", "key", "observer_id"]), `ActivityIntent::${kind}`);
      assertAllowedKeys(intent.key, ALLOWED_OBS_KEY_FIELDS, "JobObservationKey");
      return;
    case "receive_progress_frame":
      assertAllowedKeys(
        intent,
        new Set(["kind", "key", "watch_generation", "progress", "active_targets"]),
        "ActivityIntent::ReceiveProgressFrame",
      );
      assertAllowedKeys(intent.key, ALLOWED_OBS_KEY_FIELDS, "JobObservationKey");
      validateProgress(intent.progress);
      if (Array.isArray(intent.active_targets)) {
        for (const t of intent.active_targets) validateTarget(t);
      }
      return;
    case "stream_disconnected":
      assertAllowedKeys(intent, new Set(["kind", "key", "watch_generation"]), "ActivityIntent::StreamDisconnected");
      assertAllowedKeys(intent.key, ALLOWED_OBS_KEY_FIELDS, "JobObservationKey");
      return;
    case "stream_completed":
      assertAllowedKeys(
        intent,
        new Set(["kind", "key", "watch_generation", "status"]),
        "ActivityIntent::StreamCompleted",
      );
      assertAllowedKeys(intent.key, ALLOWED_OBS_KEY_FIELDS, "JobObservationKey");
      return;
    case "tick_staleness":
    case "load_next_batch_results_page":
    case "recheck_batch_local_visibility":
    case "close_view_this_batch":
    case "close":
      assertAllowedKeys(intent, new Set(["kind"]), `ActivityIntent::${kind}`);
      return;
    case "set_job_expanded":
      assertAllowedKeys(
        intent,
        new Set(["kind", "run_command_id", "expanded"]),
        "ActivityIntent::SetJobExpanded",
      );
      return;
    case "focus_or_load_job":
    case "load_more_targets":
    case "pause_job":
    case "resume_job":
    case "cancel_job":
    case "open_view_this_batch":
      assertAllowedKeys(intent, new Set(["kind", "run_command_id"]), `ActivityIntent::${kind}`);
      return;
    default:
      throw new Error(`Unknown ActivityIntent variant: "${String(kind)}"`);
  }
}

function validateActivityReplyStrict(reply: Record<string, unknown>): void {
  const kind = reply.kind;
  switch (kind) {
    case "jobs_loaded":
      assertAllowedKeys(
        reply,
        new Set(["kind", "jobs", "next_cursor", "append"]),
        "ActivityReply::JobsLoaded",
      );
      if (Array.isArray(reply.jobs)) {
        for (const j of reply.jobs) validateJobRow(j);
      }
      return;
    case "durable_job_loaded":
      assertAllowedKeys(
        reply,
        new Set(["kind", "key", "job"]),
        "ActivityReply::DurableJobLoaded",
      );
      assertAllowedKeys(reply.key, ALLOWED_OBS_KEY_FIELDS, "JobObservationKey");
      validateJobRow(reply.job);
      return;
    case "targets_loaded":
      assertAllowedKeys(
        reply,
        new Set(["kind", "run_command_id", "targets", "next_target_key", "append"]),
        "ActivityReply::TargetsLoaded",
      );
      if (Array.isArray(reply.targets)) {
        for (const t of reply.targets) validateTarget(t);
      }
      return;
    case "job_control_applied":
      assertAllowedKeys(reply, new Set(["kind", "job"]), "ActivityReply::JobControlApplied");
      validateJobRow(reply.job);
      return;
    case "job_results_loaded":
      assertAllowedKeys(
        reply,
        new Set([
          "kind",
          "run_command_id",
          "coverage",
          "entries",
          "summary",
          "next_cursor",
          "local_visible_files",
        ]),
        "ActivityReply::JobResultsLoaded",
      );
      return;
    case "watch_acknowledged":
      assertAllowedKeys(reply, new Set(["kind", "key"]), "ActivityReply::WatchAcknowledged");
      assertAllowedKeys(reply.key, ALLOWED_OBS_KEY_FIELDS, "JobObservationKey");
      return;
    case "failed":
      assertAllowedKeys(reply, new Set(["kind", "error"]), "ActivityReply::Failed");
      assertAllowedKeys(reply.error, ALLOWED_UI_ERROR_KEYS, "UiError");
      return;
    default:
      throw new Error(`Unknown ActivityReply variant: "${String(kind)}"`);
  }
}

class TestPushStream<T> implements WorkerAsyncStream<T> {
  private readonly queue: T[] = [];
  private readonly waiters: Array<(res: IteratorResult<T>) => void> = [];
  private closed = false;

  push(item: T): void {
    if (this.closed) return;
    const waiter = this.waiters.shift();
    if (waiter) {
      waiter({ value: item, done: false });
    } else {
      this.queue.push(item);
    }
  }

  cancel(): void {
    if (this.closed) return;
    this.closed = true;
    while (this.waiters.length > 0) {
      this.waiters.shift()?.({ value: undefined as unknown as T, done: true });
    }
  }

  [Symbol.asyncIterator](): AsyncIterator<T> {
    return {
      next: () => {
        if (this.queue.length > 0) {
          return Promise.resolve({ value: this.queue.shift()!, done: false });
        }
        if (this.closed) {
          return Promise.resolve({ value: undefined as unknown as T, done: true });
        }
        return new Promise<IteratorResult<T>>((resolve) => {
          this.waiters.push(resolve);
        });
      },
    };
  }
}

class RustObservationGuard {
  private active: ObservationWatermark | null = null;
  private readonly retired = new Set<string>();
  private readonly retiredOrder: string[] = [];
  private readonly bindings = new Map<string, { generation: number; attempt: number }>();

  hasLive(): boolean {
    return this.active !== null;
  }

  current(): ObservationWatermark | null {
    return this.active;
  }

  private retire(id: string): void {
    if (!id || this.retired.has(id)) return;
    this.retired.add(id);
    this.retiredOrder.push(id);
    while (this.retiredOrder.length > MAX_RETIRED_OBSERVATION_IDS) {
      const evicted = this.retiredOrder.shift();
      if (evicted !== undefined) {
        this.retired.delete(evicted);
        this.bindings.delete(evicted);
      }
    }
  }

  private bind(id: string, generation: number, attempt: number): void {
    if (!id || this.bindings.has(id)) return;
    this.bindings.set(id, { generation, attempt });
  }

  accept(incoming: ObservationWatermark): boolean {
    const id = incoming.observation_id;
    if (id && this.retired.has(id)) return false;
    if (id) {
      const bound = this.bindings.get(id);
      if (bound && (bound.generation !== incoming.generation || bound.attempt !== incoming.attempt)) {
        return false;
      }
    }
    if (this.active) {
      const cur = this.active;
      if (incoming.generation < cur.generation) return false;
      if (incoming.generation > cur.generation) {
        if (cur.observation_id && cur.observation_id !== id) this.retire(cur.observation_id);
        this.bind(id, incoming.generation, incoming.attempt);
        this.active = { ...incoming };
        return true;
      }
      if (incoming.attempt > 0 && incoming.attempt < cur.attempt) return false;
      if (incoming.attempt > cur.attempt) {
        if (cur.observation_id && cur.observation_id !== id) this.retire(cur.observation_id);
        this.bind(id, incoming.generation, incoming.attempt);
        this.active = { ...incoming };
        return true;
      }
      if (id === cur.observation_id) {
        if (incoming.sequence < cur.sequence) return false;
        this.active = { ...incoming };
        return true;
      }
      if (!id && cur.observation_id) return false;
      if (cur.observation_id) this.retire(cur.observation_id);
      this.bind(id, incoming.generation, incoming.attempt);
      this.active = { ...incoming };
      return true;
    }
    this.bind(id, incoming.generation, incoming.attempt);
    this.active = { ...incoming };
    return true;
  }

  retireForNewerAttempt(attempt: number): void {
    if (this.active && attempt > this.active.attempt) {
      this.retire(this.active.observation_id);
      this.active = null;
    }
  }
}

const TERMINAL_STATES = new Set<ObservedJobState>(["succeeded", "cancelled", "failed"]);
const ACTIVE_STATES = new Set<ObservedJobState>(["pending", "running", "draining"]);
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

function isTargetTerminal(t: RustJobTargetRowState): boolean {
  return (
    t.sealed ||
    t.projected ||
    t.excluded ||
    t.failure_label != null ||
    TERMINAL_TARGET_PHASES.has(t.phase.trim().toLowerCase())
  );
}

function keyStr(k: JobObservationKey): string {
  return `${k.node_id}\0${k.workspace_id}\0${k.namespace}\0${k.run_command_id}`;
}

export interface TestRustActivityOptions {
  readonly nodeId: string;
  readonly workspaceId: string;
  readonly canControlJobs: boolean;
  readonly nowMs?: () => number;
  /** Simulated local OPFS/SQLite visibility map (`file_id -> work_ids[]`) for `CheckLocalFileVisibility`. */
  readonly resolveLocalFileVisibility?: (fileIds: readonly string[]) => Record<string, string[]>;
}

export interface TestRustActivityHandle {
  readonly handle: WorkerActivitySessionHandle;
  readonly emittedWorks: readonly ActivityWorkDirective[];
  readonly receivedReplies: readonly RustActivityReply[];
  readonly localVisibilityChecks: Array<readonly string[]>;
}

/**
 * Create a faithful test double of Rust `TroveUiActivity` implementing the exact
 * `dispatch_json` -> `pending_work_json` -> `complete_work_json` protocol and
 * executing `CheckLocalFileVisibility` locally inside Rust.
 */
export function createTestRustActivitySession(
  options: TestRustActivityOptions,
): TestRustActivityHandle {
  const nowMs = options.nowMs ?? (() => Date.now());
  let nodeId = options.nodeId;
  const workspaceId = options.workspaceId;
  let canControlJobs = options.canControlJobs;
  let closed = false;
  let loading = false;
  let nextCursor: string | null = null;
  let hasMore = false;
  let lastError: UiError | null = null;
  let viewThisBatch: RustViewThisBatch | null = null;
  let statusFilter: string | null = null;
  let providerFilter: string | null = null;
  let originFilter: string | null = null;

  let revision = 1;
  let nextTaskId = 1;
  let jobsSlot: number | null = null;
  const targetSlots = new Map<string, number>();

  let orderedJobIds: string[] = [];
  const jobs = new Map<string, RustJobRowState>();
  const jobGuards = new Map<string, RustObservationGuard>();
  const targetGuards = new Map<string, RustObservationGuard>();
  const activeTargetKeys = new Map<string, Set<string>>();
  const pendingDeparted = new Map<string, Set<string>>();
  const dirtyTargetJobs = new Set<string>();
  const durableTargetsLoaded = new Set<string>();

  interface ObsEntry {
    key: JobObservationKey;
    observers: Set<string>;
    generation: number;
    watchTask: number | null;
    disconnectedAtMs: number | null;
    lastFrameReceivedAtMs: number | null;
    lastServerSampledAtMs: number | null;
    reconnectAttempts: number;
    lastCompletedStatus: ObservationLifecycleStatus | null;
  }
  const observations = new Map<string, ObsEntry>();
  let nextGeneration = 1;
  const sessionId = crypto.randomUUID();
  const accepted = new Map<bigint, { task: ActivityTask; json: string }>();
  const generationOf = (work: ActivityWorkDirective) => "watch_generation" in work ? work.watch_generation : 1;

  const pendingWork = new Map<number, ActivityWorkDirective>();
  const streams = new Set<TestPushStream<WorkerSnapshotEnvelope>>();
  const emittedWorks: ActivityWorkDirective[] = [];
  const receivedReplies: RustActivityReply[] = [];
  const localVisibilityChecks: Array<readonly string[]> = [];

  const getJobGuard = (id: string): RustObservationGuard => {
    let g = jobGuards.get(id);
    if (!g) {
      g = new RustObservationGuard();
      jobGuards.set(id, g);
    }
    return g;
  };

  const getTargetGuard = (jobId: string, tKey: string): RustObservationGuard => {
    const k = `${jobId}\0${tKey}`;
    let g = targetGuards.get(k);
    if (!g) {
      g = new RustObservationGuard();
      targetGuards.set(k, g);
    }
    return g;
  };

  const applyControlCaps = (job: RustJobRowState): RustJobRowState => {
    if (!canControlJobs) {
      return {
        ...job,
        supports_pause: false,
        supports_resume: false,
        supports_cancel: false,
        supports_retry: false,
      };
    }
    const s = job.progress.state;
    return {
      ...job,
      supports_cancel: !TERMINAL_STATES.has(s) && s !== "unobserved",
      // Exact 1:1 mirror of Rust `apply_job_control_capabilities` (`activity.rs:322-331`):
      // strictly recompute from `server_can_pause` / `server_can_resume` fail-closed.
      supports_pause: job.server_can_pause === true && (s === "pending" || s === "running"),
      supports_resume: job.server_can_resume === true && s === "paused",
      supports_retry: false,
    };
  };

  const serializePendingWork = (): PendingActivityWorkDirective[] =>
    Array.from(pendingWork.entries()).map(([task_id, work]) => ({
      task_id, work, session_id: sessionId, generation: generationOf(work),
    }));

  const serializeSnapshot = (): string => {
    const list: RustJobRowState[] = [];
    let activeCount = 0;
    let hasError = false;
    for (const id of orderedJobIds) {
      const j = jobs.get(id);
      if (!j) continue;
      list.push(j);
      if (ACTIVE_STATES.has(j.progress.state)) activeCount += 1;
      if (j.progress.state === "failed" || j.error_id != null) hasError = true;
    }
    const obsCounts: Record<string, number> = {};
    for (const entry of observations.values()) {
      obsCounts[entry.key.run_command_id] = entry.observers.size;
    }
    return JSON.stringify({
      node_id: nodeId,
      workspace_id: workspaceId,
      can_control_jobs: canControlJobs,
      jobs: list,
      ...(nextCursor !== null ? { next_cursor: nextCursor } : {}),
      has_more: hasMore,
      ...(statusFilter !== null ? { status_filter: statusFilter } : {}),
      ...(providerFilter !== null ? { provider_filter: providerFilter } : {}),
      ...(originFilter !== null ? { origin_filter: originFilter } : {}),
      badge: { active_count: activeCount, has_error: hasError },
      active_observation_counts: obsCounts,
      ...(viewThisBatch !== null ? { view_this_batch: viewThisBatch } : {}),
      loading,
      ...(lastError !== null ? { last_error: lastError } : {}),
      closed,
      pending_work: serializePendingWork(),
    });
  };

  const makeEnvelope = (): WorkerSnapshotEnvelope => ({
    revision: BigInt(revision),
    generation: 0n,
    json: serializeSnapshot(),
  });

  const publish = (): WorkerSnapshotEnvelope => {
    revision += 1;
    const env = makeEnvelope();
    for (const s of streams) s.push(env);
    return env;
  };

  const enqueueWork = (work: ActivityWorkDirective): number => {
    const tid = nextTaskId++;
    emittedWorks.push(work);
    if (work.kind === "check_local_file_visibility") {
      // Execute directly inside Rust against local OPFS/SQLite library!
      localVisibilityChecks.push([...work.file_ids]);
      const visibleMap = options.resolveLocalFileVisibility?.(work.file_ids) ?? {};
      queueMicrotask(() => {
        if (closed) return;
        applyLocalRecheck(work.run_command_id, visibleMap);
        publish();
      });
      return tid;
    }
    pendingWork.set(tid, work);
    return tid;
  };

  const cancelTask = (tid: number | null): void => {
    if (tid !== null) pendingWork.delete(tid);
  };

  const clampProgress = (p: RustJobProgressView): RustJobProgressView => {
    if (p.state === "succeeded") {
      return { ...p, display_percent: 100, eta_seconds: 0 };
    }
    if (p.display_percent !== undefined && p.display_percent >= 100) {
      return { ...p, display_percent: 99 };
    }
    if (p.display_percent === undefined && p.exact_percent !== undefined) {
      return {
        ...p,
        display_percent: Math.min(99, Math.max(0, Math.floor(p.exact_percent))),
      };
    }
    return p;
  };

  const mergeDurableJob = (incoming: RustJobRowState): void => {
    const id = incoming.run_command_id;
    if (incoming.workspace_id !== workspaceId) return;
    if (!orderedJobIds.includes(id)) orderedJobIds.push(id);

    const guard = getJobGuard(id);
    const existing = jobs.get(id);
    if (!existing) {
      const clamped: RustJobRowState = { ...incoming, progress: clampProgress(incoming.progress) };
      const shouldApplyCaps =
        !canControlJobs ||
        clamped.server_can_pause !== undefined ||
        clamped.server_can_resume !== undefined;
      jobs.set(id, shouldApplyCaps ? applyControlCaps(clamped) : clamped);
      return;
    }

    const prevAttempt = existing.progress.watermark.attempt;
    const incAttempt = incoming.progress.watermark.attempt;
    const newerAttempt = incAttempt > prevAttempt && incAttempt > 0;
    const prevTerm = TERMINAL_STATES.has(existing.progress.state);
    const incTerm = TERMINAL_STATES.has(incoming.progress.state);
    if (prevTerm && !incTerm && !newerAttempt) return;

    const durableSupersedes =
      !guard.hasLive() ||
      incTerm ||
      newerAttempt ||
      (existing.progress.state === "paused" && ACTIVE_STATES.has(incoming.progress.state)) ||
      (!prevTerm && incoming.progress.state === "paused");

    if (newerAttempt) {
      guard.retireForNewerAttempt(incAttempt);
      activeTargetKeys.delete(id);
      pendingDeparted.delete(id);
      dirtyTargetJobs.delete(id);
      durableTargetsLoaded.delete(id);
    }

    let nextProgress: RustJobProgressView;
    if (!durableSupersedes) {
      nextProgress = existing.progress;
    } else if (!newerAttempt && !incTerm && guard.hasLive()) {
      nextProgress = clampProgress({
        ...incoming.progress,
        watermark: existing.progress.watermark,
        completed: Math.max(incoming.progress.completed, existing.progress.completed),
        ...(incoming.progress.total !== undefined
          ? { total: incoming.progress.total }
          : existing.progress.total !== undefined
            ? { total: existing.progress.total }
            : {}),
        total_kind:
          incoming.progress.total_kind !== "unknown"
            ? incoming.progress.total_kind
            : existing.progress.total_kind,
      });
    } else if (incTerm) {
      const { rate_per_sec: _r, eta_seconds: _e, ...rest } = incoming.progress;
      nextProgress = clampProgress({
        ...rest,
        watermark: newerAttempt
          ? incoming.progress.watermark
          : { ...existing.progress.watermark, attempt: Math.max(incAttempt, prevAttempt) },
        observation_status: "completed",
        observation_stale: false,
        waiting_reason: "none",
      });
    } else {
      nextProgress = clampProgress(incoming.progress);
    }

    const nextTargets: Record<string, RustJobTargetRowState> = newerAttempt
      ? {}
      : Object.keys(incoming.targets).length > 0
        ? { ...incoming.targets }
        : { ...existing.targets };

    const mergedServerCanPause =
      incoming.server_can_pause !== undefined
        ? incoming.server_can_pause
        : existing.server_can_pause;
    const mergedServerCanResume =
      incoming.server_can_resume !== undefined
        ? incoming.server_can_resume
        : existing.server_can_resume;
    const mergedRow: RustJobRowState = {
      ...incoming,
      expanded: existing.expanded,
      progress: nextProgress,
      targets: nextTargets,
      ...(existing.next_target_cursor !== undefined
        ? { next_target_cursor: existing.next_target_cursor }
        : {}),
      has_more_targets:
        Object.keys(incoming.targets).length > 0
          ? incoming.has_more_targets
          : existing.has_more_targets,
      ...(mergedServerCanPause !== undefined ? { server_can_pause: mergedServerCanPause } : {}),
      ...(mergedServerCanResume !== undefined ? { server_can_resume: mergedServerCanResume } : {}),
    };
    const shouldApplyCaps =
      !canControlJobs ||
      mergedRow.server_can_pause !== undefined ||
      mergedRow.server_can_resume !== undefined;
    jobs.set(id, shouldApplyCaps ? applyControlCaps(mergedRow) : mergedRow);
  };

  const markJobStale = (key: JobObservationKey): void => {
    const job = jobs.get(key.run_command_id);
    if (!job || TERMINAL_STATES.has(job.progress.state) || job.progress.observation_stale) return;
    const { rate_per_sec: _r, eta_seconds: _e, ...progRest } = job.progress;
    const nextTargets: Record<string, RustJobTargetRowState> = {};
    for (const [tk, tv] of Object.entries(job.targets)) {
      if (isTargetTerminal(tv)) {
        nextTargets[tk] = tv;
      } else {
        const { rate_per_sec: _tr, eta_seconds: _te, ...tRest } = tv;
        nextTargets[tk] = {
          ...tRest,
          observation_stale: true,
          waiting_reason: "disconnected",
          stage_meters: tv.stage_meters.map(({ rate_per_sec: _sr, eta_seconds: _se, ...sRest }) => ({
            ...sRest,
            waiting_reason: "disconnected" as WaitingReason,
          })),
        };
      }
    }
    jobs.set(key.run_command_id, {
      ...job,
      progress: {
        ...progRest,
        observation_stale: true,
        waiting_reason: "disconnected",
        stage_meters: job.progress.stage_meters.map(
          ({ rate_per_sec: _sr, eta_seconds: _se, ...sRest }) => ({
            ...sRest,
            waiting_reason: "disconnected" as WaitingReason,
          }),
        ),
      },
      targets: nextTargets,
    });
  };

  const dispatchTargetReconcile = (runCommandId: string, afterKey: string): void => {
    const prev = targetSlots.get(runCommandId) ?? null;
    cancelTask(prev);
    const tid = enqueueWork({
      kind: "list_job_targets",
      workspace_id: workspaceId,
      run_command_id: runCommandId,
      after_target_key: afterKey,
      limit: 64,
    });
    targetSlots.set(runCommandId, tid);
  };

  const recomputeBatchStatus = (b: ViewThisBatchState): BatchViewStatus => {
    if (b.coverage === "expired" || b.coverage === "evicted" || b.coverage === "unavailable") {
      return "results_expired";
    }
    if (b.sync_lag_file_ids.length > 0) return "sync_lag";
    if (b.missing_mapping_targets.length > 0 && b.imported_file_ids.length === 0) {
      return "missing_mapping";
    }
    if (b.unowned_file_ids.length > 0 && b.imported_work_ids.length === 0 && b.imported_work_total === 0) {
      return "unowned";
    }
    if (b.imported_file_ids.length === 0 && b.imported_file_total === 0) return "empty";
    return "ready";
  };

  const applyBatchPage = (
    runCommandId: string,
    coverage: ResultsCoverage,
    entries: readonly RustBatchResultEntry[],
    summary: RustBatchResultsSummary | undefined,
    nextCur: string | undefined,
    localVisibleFiles: readonly string[] | undefined,
  ): void => {
    if (!viewThisBatch || viewThisBatch.run_command_id !== runCommandId) return;
    const visSet = localVisibleFiles ? new Set(localVisibleFiles) : null;
    const files = new Set(viewThisBatch.imported_file_ids);
    const works = new Set(viewThisBatch.imported_work_ids);
    const missing = new Set(viewThisBatch.missing_mapping_targets);
    const unowned = new Set(viewThisBatch.unowned_file_ids);
    const lag = new Set(viewThisBatch.sync_lag_file_ids);

    let processed = viewThisBatch.processed_count;
    let added = viewThisBatch.added_projected_files;
    let updated = viewThisBatch.updated_projected_files;
    let unchanged = viewThisBatch.unchanged_count;
    let confirmedSkips = viewThisBatch.confirmed_skip_count;
    let skipped = viewThisBatch.skipped_count;
    let failed = viewThisBatch.failed_count;
    let quarantined = viewThisBatch.quarantined_count;
    let directory = viewThisBatch.directory_count;
    let totalTargets = viewThisBatch.total_targets;
    let fileTotal = viewThisBatch.imported_file_total;
    let workTotal = viewThisBatch.imported_work_total;
    let hasAuthSummary = viewThisBatch.has_authoritative_summary;
    let effectiveCoverage = coverage;

    if (summary) {
      processed = summary.processed_count;
      added = summary.added_projected_files;
      updated = summary.updated_projected_files;
      unchanged = summary.unchanged_count;
      confirmedSkips = summary.confirmed_skip_count;
      skipped = summary.skipped_count;
      failed = summary.failed_count;
      quarantined = summary.quarantined_count;
      directory = summary.directory_count;
      totalTargets = summary.total_targets;
      fileTotal = summary.imported_file_count;
      workTotal = summary.imported_work_count;
      hasAuthSummary = true;
      if (summary.results_expired) effectiveCoverage = "expired";
      for (const fid of summary.imported_file_ids) {
        files.add(fid);
        if (visSet && !visSet.has(fid)) lag.add(fid);
        else lag.delete(fid);
      }
      for (const wid of summary.imported_work_ids) works.add(wid);
    }

    const accumulate = !summary && !hasAuthSummary;
    for (const e of entries) {
      if (accumulate) processed += 1;
      if (e.quarantined || e.outcome === "quarantined") {
        if (accumulate) quarantined += 1;
        continue;
      }
      if (e.directory || e.outcome === "directory") {
        if (accumulate) directory += 1;
        continue;
      }
      if (e.outcome === "added" || e.outcome === "updated") {
        if (!e.projected) {
          missing.add(e.target_key);
          continue;
        }
        if (accumulate) {
          if (e.outcome === "added") added += 1;
          else updated += 1;
        }
        if (!e.file_id) {
          missing.add(e.target_key);
          continue;
        }
        files.add(e.file_id);
        const locallyVisible = !visSet || visSet.has(e.file_id);
        const eWorks = e.work_ids.length > 0 ? e.work_ids : e.work_id ? [e.work_id] : [];
        if (!locallyVisible) {
          lag.add(e.file_id);
        } else if (eWorks.length > 0) {
          for (const w of eWorks) works.add(w);
          lag.delete(e.file_id);
          unowned.delete(e.file_id);
        } else {
          unowned.add(e.file_id);
        }
      } else if (e.outcome === "unchanged" && accumulate) {
        unchanged += 1;
      } else if (e.outcome === "failed" && accumulate) {
        failed += 1;
      } else if (accumulate) {
        skipped += 1;
      }
    }

    const importedFileIds = Array.from(files);
    const importedWorkIds = Array.from(works);
    if (!hasAuthSummary) {
      fileTotal = importedFileIds.length;
      workTotal = importedWorkIds.length;
      totalTargets = processed;
    }
    const nextBatch: RustViewThisBatch = {
      run_command_id: runCommandId,
      coverage: effectiveCoverage,
      status: "ready",
      processed_count: processed,
      added_projected_files: added,
      updated_projected_files: updated,
      unchanged_count: unchanged,
      confirmed_skip_count: confirmedSkips,
      skipped_count: skipped,
      failed_count: failed,
      quarantined_count: quarantined,
      directory_count: directory,
      total_targets: totalTargets,
      imported_file_total: fileTotal,
      imported_work_total: workTotal,
      distinct_file_count: hasAuthSummary ? Math.max(fileTotal, importedFileIds.length) : importedFileIds.length,
      distinct_work_count: hasAuthSummary ? Math.max(workTotal, importedWorkIds.length) : importedWorkIds.length,
      has_authoritative_summary: hasAuthSummary,
      imported_file_ids: importedFileIds,
      imported_work_ids: importedWorkIds,
      missing_mapping_targets: Array.from(missing),
      unowned_file_ids: Array.from(unowned),
      sync_lag_file_ids: Array.from(lag),
      next_cursor: nextCur ?? null,
      has_more: Boolean(nextCur && nextCur.length > 0),
    };
    viewThisBatch = { ...nextBatch, status: recomputeBatchStatus(nextBatch) };
  };

  const applyLocalRecheck = (
    runCommandId: string,
    visibleFileToWorks: Record<string, string[]>,
  ): void => {
    if (!viewThisBatch || viewThisBatch.run_command_id !== runCommandId) return;
    const works = new Set(viewThisBatch.imported_work_ids);
    const lag = new Set<string>();
    const unowned = new Set<string>();
    for (const fid of viewThisBatch.imported_file_ids) {
      if (!(fid in visibleFileToWorks)) {
        lag.add(fid);
      } else {
        const wids = visibleFileToWorks[fid] ?? [];
        if (wids.length === 0) unowned.add(fid);
        else for (const w of wids) works.add(w);
      }
    }
    const importedWorkIds = Array.from(works);
    const next: RustViewThisBatch = {
      ...viewThisBatch,
      imported_work_ids: importedWorkIds,
      imported_work_total: Math.max(viewThisBatch.imported_work_total, importedWorkIds.length),
      distinct_work_count: Math.max(viewThisBatch.imported_work_total, importedWorkIds.length),
      sync_lag_file_ids: Array.from(lag),
      unowned_file_ids: Array.from(unowned),
    };
    viewThisBatch = { ...next, status: recomputeBatchStatus(next) };
  };

  const reduceIntent = (intent: Record<string, unknown>): void => {
    validateActivityIntentStrict(intent);
    if (["receive_progress_frame", "stream_disconnected", "stream_completed"].includes(String(intent.kind))) {
      const obs = observations.get(keyStr(intent.key as JobObservationKey));
      if (!obs || intent.watch_generation !== obs.generation) return;
    }
    if (closed) return;
    switch (intent.kind) {
      case "set_node_id":
        nodeId = String(intent.node_id).trim() || nodeId;
        break;
      case "set_management_capabilities":
        canControlJobs = Boolean(intent.can_control_jobs);
        for (const [id, j] of jobs.entries()) {
          jobs.set(id, applyControlCaps(j));
        }
        break;
      case "load_jobs": {
        const reset = Boolean(intent.reset);
        statusFilter = (intent.status_filter as string | null) ?? null;
        providerFilter = (intent.provider_filter as string | null) ?? null;
        originFilter = (intent.origin_filter as string | null) ?? null;
        const after = reset ? "" : (nextCursor ?? "");
        if (reset) nextCursor = null;
        loading = true;
        cancelTask(jobsSlot);
        jobsSlot = enqueueWork({
          kind: "list_jobs",
          node_id: nodeId,
          workspace_id: workspaceId,
          status_filter: statusFilter,
          provider_filter: providerFilter,
          origin_filter: originFilter,
          after,
          limit: 64,
        });
        break;
      }
      case "acquire_observation": {
        const key = intent.key as JobObservationKey;
        const observerId = String(intent.observer_id);
        if (key.workspace_id !== workspaceId || key.node_id !== nodeId) return;
        const ks = keyStr(key);
        let entry = observations.get(ks);
        if (!entry) {
          entry = {
            key,
            observers: new Set(),
            generation: 0,
            watchTask: null,
            disconnectedAtMs: null,
            lastFrameReceivedAtMs: null,
            lastServerSampledAtMs: null,
            reconnectAttempts: 0,
            lastCompletedStatus: null,
          };
          observations.set(ks, entry);
        }
        const wasEmpty = entry.observers.size === 0;
        entry.observers.add(observerId);
        if (wasEmpty && entry.watchTask === null) {
          entry.disconnectedAtMs = null;
          entry.reconnectAttempts = 0;
          entry.lastCompletedStatus = null;
          entry.watchTask = enqueueWork({ kind: "start_watch_job_progress", key, watch_generation: entry.generation = nextGeneration++ });
        }
        break;
      }
      case "release_observation": {
        const key = intent.key as JobObservationKey;
        const observerId = String(intent.observer_id);
        const ks = keyStr(key);
        const entry = observations.get(ks);
        if (!entry) return;
        entry.observers.delete(observerId);
        if (entry.observers.size === 0) {
          observations.delete(ks);
          cancelTask(entry.watchTask);
          enqueueWork({ kind: "stop_watch_job_progress", key, watch_generation: entry.generation });
        }
        break;
      }
      case "receive_progress_frame": {
        const key = intent.key as JobObservationKey;
        if (key.workspace_id !== workspaceId || key.node_id !== nodeId) return;
        const rawProg = intent.progress as RustJobProgressView;
        const activeTargets = (intent.active_targets as RustJobTargetRowState[]) ?? [];
        const guard = getJobGuard(key.run_command_id);
        const existingJob = jobs.get(key.run_command_id);
        if (
          existingJob &&
          TERMINAL_STATES.has(existingJob.progress.state) &&
          !TERMINAL_STATES.has(rawProg.state) &&
          rawProg.watermark.attempt <= existingJob.progress.watermark.attempt
        ) {
          return;
        }
        const prevWm = guard.current();
        if (!guard.accept(rawProg.watermark)) return;

        const serverSampled = rawProg.last_sample_at_ms;
        const wmAdvanced =
          !prevWm ||
          rawProg.watermark.generation > prevWm.generation ||
          rawProg.watermark.attempt > prevWm.attempt ||
          rawProg.watermark.sequence > prevWm.sequence ||
          rawProg.watermark.observation_id !== prevWm.observation_id;
        const now = nowMs();
        const obs = observations.get(keyStr(key));
        if (obs) {
          const clockAdvanced =
            serverSampled > 0 &&
            (obs.lastServerSampledAtMs === null || serverSampled > obs.lastServerSampledAtMs);
          if (wmAdvanced || clockAdvanced || obs.lastFrameReceivedAtMs === null) {
            obs.disconnectedAtMs = null;
            obs.lastFrameReceivedAtMs = now;
            if (serverSampled > 0) obs.lastServerSampledAtMs = serverSampled;
            if (rawProg.observation_status === "live") {
              obs.reconnectAttempts = 0;
              obs.lastCompletedStatus = null;
            }
          }
        }

        const prevCompleted = existingJob?.progress.completed;
        let nextProg: RustJobProgressView = { ...rawProg, last_sample_at_ms: now };
        if (nextProg.observation_status === "live" && ACTIVE_STATES.has(nextProg.state)) {
          const zeroRate =
            nextProg.rate_per_sec === undefined ||
            !Number.isFinite(nextProg.rate_per_sec) ||
            nextProg.rate_per_sec <= 0;
          const noDelta = prevCompleted !== undefined && prevCompleted === nextProg.completed;
          if (zeroRate && noDelta) {
            const { eta_seconds: _e, ...rest } = nextProg;
            nextProg = {
              ...rest,
              observation_stale: false,
              waiting_reason:
                nextProg.waiting_reason === "none" || nextProg.waiting_reason === "disconnected"
                  ? "stalled"
                  : nextProg.waiting_reason,
            };
          } else {
            nextProg = {
              ...nextProg,
              observation_stale: false,
              waiting_reason:
                nextProg.waiting_reason === "disconnected" ? "none" : nextProg.waiting_reason,
            };
          }
        }
        nextProg = clampProgress(nextProg);

        let expanded = false;
        if (!existingJob) {
          orderedJobIds.push(key.run_command_id);
          jobs.set(
            key.run_command_id,
            applyControlCaps({
              run_command_id: key.run_command_id,
              namespace: key.namespace,
              workspace_id: key.workspace_id,
              node_id: key.node_id,
              name: key.run_command_id,
              provider_id: "",
              progress: nextProg,
              expanded: false,
              targets: {},
              has_more_targets: false,
              supports_pause: false,
              supports_resume: false,
              supports_cancel: false,
              supports_retry: false,
            }),
          );
        } else {
          expanded = existingJob.expanded;
          jobs.set(
            key.run_command_id,
            applyControlCaps({ ...existingJob, progress: nextProg }),
          );
        }

        const incomingKeys = new Set(activeTargets.map((t) => t.target_key));
        const prevActive = activeTargetKeys.get(key.run_command_id) ?? new Set<string>();
        const departedKeys = Array.from(prevActive).filter((k) => !incomingKeys.has(k));

        // Merge live active targets
        for (const t of activeTargets) {
          const curJob = jobs.get(key.run_command_id);
          if (!curJob) continue;
          const curT = curJob.targets[t.target_key];
          if (
            curT &&
            isTargetTerminal(curT) &&
            !isTargetTerminal(t) &&
            t.watermark.attempt <= curT.watermark.attempt
          ) {
            continue;
          }
          if (!getTargetGuard(key.run_command_id, t.target_key).accept(t.watermark)) continue;
          pendingDeparted.get(key.run_command_id)?.delete(t.target_key);
          const preservedName =
            t.name === t.target_key && curT && curT.name !== curT.target_key ? curT.name : t.name;
          const preservedMediaKind =
            (!t.media_kind || t.media_kind === "file") &&
            curT &&
            curT.media_kind &&
            curT.media_kind !== "file"
              ? curT.media_kind
              : t.media_kind;
          jobs.set(key.run_command_id, {
            ...curJob,
            targets: {
              ...curJob.targets,
              [t.target_key]: {
                ...t,
                name: preservedName,
                media_kind: preservedMediaKind,
                awaiting_durable_reconcile: false,
              },
            },
          });
        }

        if (departedKeys.length > 0) {
          const curJob = jobs.get(key.run_command_id);
          if (curJob) {
            const nextTargets = { ...curJob.targets };
            for (const dep of departedKeys) {
              const dt = nextTargets[dep];
              if (!dt) continue;
              if (dt.phase === "queued" || dt.waiting_reason === "queued") continue;
              const { rate_per_sec: _r, eta_seconds: _e, ...dtRest } = dt;
              const term = isTargetTerminal(dt);
              nextTargets[dep] = {
                ...dtRest,
                observation_stale: false,
                waiting_reason: "none",
                awaiting_durable_reconcile: !term,
                stage_meters: dt.stage_meters.map(
                  ({ rate_per_sec: _sr, eta_seconds: _se, ...sRest }) => ({
                    ...sRest,
                    waiting_reason: sRest.waiting_reason === "disconnected" ? "none" : sRest.waiting_reason,
                  }),
                ),
              };
              if (!term) {
                let set = pendingDeparted.get(key.run_command_id);
                if (!set) {
                  set = new Set();
                  pendingDeparted.set(key.run_command_id, set);
                }
                set.add(dep);
              }
            }
            jobs.set(key.run_command_id, { ...curJob, targets: nextTargets });
          }
          dirtyTargetJobs.add(key.run_command_id);
          if (expanded) {
            dispatchTargetReconcile(key.run_command_id, "");
          }
        }

        if (TERMINAL_STATES.has(nextProg.state)) {
          activeTargetKeys.delete(key.run_command_id);
        } else {
          activeTargetKeys.set(key.run_command_id, incomingKeys);
        }
        break;
      }
      case "stream_completed": {
        const key = intent.key as JobObservationKey;
        const status = intent.status as ObservationLifecycleStatus;
        const obs = observations.get(keyStr(key));
        if (obs) {
          obs.watchTask = null;
          obs.disconnectedAtMs = null;
          obs.reconnectAttempts = 0;
          obs.lastCompletedStatus = status;
        }
        const job = jobs.get(key.run_command_id);
        if (job) {
          jobs.set(key.run_command_id, {
            ...job,
            progress: { ...job.progress, observation_status: status },
          });
        }
        break;
      }
      case "stream_disconnected": {
        const key = intent.key as JobObservationKey;
        const obs = observations.get(keyStr(key));
        const job = jobs.get(key.run_command_id);
        const alreadyFinished =
          obs?.lastCompletedStatus === "completed" ||
          obs?.lastCompletedStatus === "inactive_unobserved" ||
          (job !== undefined &&
            (TERMINAL_STATES.has(job.progress.state) ||
              job.progress.observation_status === "completed" ||
              job.progress.observation_status === "inactive_unobserved"));
        if (alreadyFinished) {
          if (obs) {
            obs.watchTask = null;
            obs.disconnectedAtMs = null;
          }
          return;
        }
        let shouldReconcile = true;
        if (obs) {
          obs.disconnectedAtMs = nowMs();
          cancelTask(obs.watchTask);
          obs.watchTask = null;
          if (obs.reconnectAttempts >= MAX_WATCH_RECONNECT_ATTEMPTS) {
            shouldReconcile = false;
          } else {
            obs.reconnectAttempts += 1;
          }
        }
        markJobStale(key);
        if (shouldReconcile) {
          enqueueWork({ kind: "read_durable_job_state", key });
        }
        break;
      }
      case "tick_staleness": {
        const now = nowMs();
        for (const entry of observations.values()) {
          if (entry.lastCompletedStatus !== null) continue;
          const byDisconnect =
            entry.disconnectedAtMs !== null &&
            now - entry.disconnectedAtMs >= OBSERVATION_STALE_AFTER_MS;
          const job = jobs.get(entry.key.run_command_id);
          const lastSample =
            entry.lastFrameReceivedAtMs ??
            (job && job.progress.last_sample_at_ms > 0 ? job.progress.last_sample_at_ms : null);
          const bySilence =
            job !== undefined &&
            ACTIVE_STATES.has(job.progress.state) &&
            job.progress.observation_status === "live" &&
            lastSample !== null &&
            now - lastSample >= OBSERVATION_STALE_AFTER_MS;
          if (byDisconnect || bySilence) {
            markJobStale(entry.key);
          }
        }
        break;
      }
      case "set_job_expanded": {
        const id = String(intent.run_command_id);
        const expanded = Boolean(intent.expanded);
        const job = jobs.get(id);
        if (!job) return;
        const wasDirty =
          expanded &&
          (dirtyTargetJobs.has(id) || (pendingDeparted.get(id)?.size ?? 0) > 0);
        const durableLoaded = durableTargetsLoaded.has(id);
        const needsLoad =
          expanded && (!durableLoaded || Object.keys(job.targets).length === 0 || wasDirty);
        jobs.set(id, { ...job, expanded });
        if (needsLoad) {
          dispatchTargetReconcile(id, "");
        }
        break;
      }
      case "load_more_targets": {
        const id = String(intent.run_command_id);
        const job = jobs.get(id);
        if (!job || !job.has_more_targets) return;
        enqueueWork({
          kind: "list_job_targets",
          workspace_id: workspaceId,
          run_command_id: id,
          after_target_key: job.next_target_cursor ?? "",
          limit: 64,
        });
        break;
      }
      case "pause_job": {
        const id = String(intent.run_command_id);
        const j = jobs.get(id);
        if (canControlJobs && j && j.supports_pause && !TERMINAL_STATES.has(j.progress.state)) {
          enqueueWork({ kind: "pause_job", workspace_id: workspaceId, run_command_id: id });
        }
        break;
      }
      case "resume_job": {
        const id = String(intent.run_command_id);
        const j = jobs.get(id);
        if (canControlJobs && j && j.supports_resume && j.progress.state === "paused") {
          enqueueWork({ kind: "resume_job", workspace_id: workspaceId, run_command_id: id });
        }
        break;
      }
      case "cancel_job": {
        const id = String(intent.run_command_id);
        const j = jobs.get(id);
        if (canControlJobs && j && j.supports_cancel && !TERMINAL_STATES.has(j.progress.state)) {
          enqueueWork({ kind: "cancel_job", workspace_id: workspaceId, run_command_id: id });
        }
        break;
      }
      case "open_view_this_batch": {
        const id = String(intent.run_command_id);
        viewThisBatch = {
          run_command_id: id,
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
          distinct_file_count: 0,
          distinct_work_count: 0,
          has_authoritative_summary: false,
          imported_file_ids: [],
          imported_work_ids: [],
          missing_mapping_targets: [],
          unowned_file_ids: [],
          sync_lag_file_ids: [],
          next_cursor: null,
          has_more: false,
        };
        enqueueWork({
          kind: "list_job_results",
          workspace_id: workspaceId,
          run_command_id: id,
          after: "",
          limit: 64,
        });
        break;
      }
      case "load_next_batch_results_page": {
        if (!viewThisBatch || !viewThisBatch.has_more) return;
        enqueueWork({
          kind: "list_job_results",
          workspace_id: workspaceId,
          run_command_id: viewThisBatch.run_command_id,
          after: viewThisBatch.next_cursor ?? "",
          limit: 64,
        });
        break;
      }
      case "recheck_batch_local_visibility": {
        if (!viewThisBatch || viewThisBatch.imported_file_ids.length === 0) return;
        enqueueWork({
          kind: "check_local_file_visibility",
          workspace_id: workspaceId,
          run_command_id: viewThisBatch.run_command_id,
          file_ids: [...viewThisBatch.imported_file_ids],
        });
        break;
      }
      case "close_view_this_batch":
        viewThisBatch = null;
        break;
      case "close": {
        closed = true;
        cancelTask(jobsSlot);
        jobsSlot = null;
        for (const tid of targetSlots.values()) cancelTask(tid);
        targetSlots.clear();
        for (const entry of observations.values()) {
          cancelTask(entry.watchTask);
          enqueueWork({ kind: "stop_watch_job_progress", key: entry.key, watch_generation: entry.generation });
        }
        observations.clear();
        break;
      }
    }
  };

  const reduceReply = (taskId: number, reply: RustActivityReply): void => {
    validateActivityReplyStrict(reply as unknown as Record<string, unknown>);
    receivedReplies.push(reply);
    pendingWork.delete(taskId);
    if (closed) return;

    switch (reply.kind) {
      case "jobs_loaded": {
        if (jobsSlot === taskId) jobsSlot = null;
        loading = false;
        lastError = null;
        if (!reply.append) orderedJobIds = [];
        for (const job of reply.jobs) {
          if (job.workspace_id !== workspaceId) continue;
          mergeDurableJob(job);
        }
        nextCursor = reply.next_cursor ?? null;
        hasMore = Boolean(reply.next_cursor && reply.next_cursor.length > 0);
        break;
      }
      case "durable_job_loaded": {
        mergeDurableJob(reply.job);
        const executing =
          reply.job.progress.state === "running" || reply.job.progress.state === "draining";
        const obs = observations.get(keyStr(reply.key));
        if (
          executing &&
          obs &&
          obs.observers.size > 0 &&
          obs.watchTask === null &&
          obs.lastCompletedStatus === null &&
          obs.reconnectAttempts <= MAX_WATCH_RECONNECT_ATTEMPTS
        ) {
          obs.disconnectedAtMs = null;
          obs.watchTask = enqueueWork({ kind: "start_watch_job_progress", key: reply.key, watch_generation: obs.generation = nextGeneration++ });
        }
        break;
      }
      case "targets_loaded": {
        if (targetSlots.get(reply.run_command_id) === taskId) {
          targetSlots.delete(reply.run_command_id);
        }
        const job = jobs.get(reply.run_command_id);
        if (!job) break;
        const incomingKeys = new Set(reply.targets.map((t) => t.target_key));
        const activeSet = activeTargetKeys.get(reply.run_command_id);
        let nextTargets: Record<string, RustJobTargetRowState> = reply.append
          ? { ...job.targets }
          : {};
        if (!reply.append) {
          for (const [tk, existing] of Object.entries(job.targets)) {
            if (
              activeSet?.has(tk) ||
              ((isTargetTerminal(existing) || existing.awaiting_durable_reconcile) &&
                !incomingKeys.has(tk))
            ) {
              nextTargets[tk] = existing;
            }
          }
        }
        for (const t of reply.targets) {
          pendingDeparted.get(reply.run_command_id)?.delete(t.target_key);
          const isActiveNow = activeSet?.has(t.target_key) ?? false;
          const existing = nextTargets[t.target_key];
          if (isTargetTerminal(t)) {
            activeSet?.delete(t.target_key);
            const { rate_per_sec: _r, eta_seconds: _e, ...rest } = t;
            nextTargets[t.target_key] = { ...rest, awaiting_durable_reconcile: false };
          } else if (isActiveNow && existing && !isTargetTerminal(existing)) {
            nextTargets[t.target_key] = {
              ...existing,
              name: existing.name === existing.target_key && t.name ? t.name : existing.name,
              media_kind:
                (!existing.media_kind || existing.media_kind === "file") && t.media_kind
                  ? t.media_kind
                  : existing.media_kind,
              awaiting_durable_reconcile: false,
            };
          } else {
            nextTargets[t.target_key] = { ...t, awaiting_durable_reconcile: false };
          }
        }
        const nextCur =
          reply.next_target_key && reply.next_target_key.length > 0
            ? reply.next_target_key
            : undefined;
        durableTargetsLoaded.add(reply.run_command_id);
        const sortedTargetEntries = Object.entries(nextTargets).sort(([a], [b]) =>
          a < b ? -1 : a > b ? 1 : 0,
        );
        const { next_target_cursor: _prevCur, ...jobWithoutCursor } = job;
        jobs.set(reply.run_command_id, {
          ...jobWithoutCursor,
          targets: Object.fromEntries(sortedTargetEntries),
          ...(nextCur !== undefined ? { next_target_cursor: nextCur } : {}),
          has_more_targets: nextCur !== undefined,
        });
        const remainingDep = pendingDeparted.get(reply.run_command_id);
        if (remainingDep && remainingDep.size > 0) {
          if (nextCur !== undefined && job.expanded) {
            dispatchTargetReconcile(reply.run_command_id, nextCur);
          } else if (nextCur === undefined) {
            const updatedJob = jobs.get(reply.run_command_id)!;
            const cleaned = { ...updatedJob.targets };
            for (const dep of remainingDep) {
              if (cleaned[dep]) {
                cleaned[dep] = { ...cleaned[dep]!, awaiting_durable_reconcile: false };
              }
            }
            jobs.set(reply.run_command_id, { ...updatedJob, targets: cleaned });
            pendingDeparted.delete(reply.run_command_id);
            dirtyTargetJobs.delete(reply.run_command_id);
          }
        } else {
          dirtyTargetJobs.delete(reply.run_command_id);
        }
        break;
      }
      case "job_control_applied": {
        const runId = reply.job.run_command_id;
        const resumedActive = ACTIVE_STATES.has(reply.job.progress.state);
        mergeDurableJob(reply.job);
        if (resumedActive) {
          for (const obs of observations.values()) {
            if (
              obs.key.run_command_id === runId &&
              obs.observers.size > 0 &&
              obs.watchTask === null
            ) {
              obs.disconnectedAtMs = null;
              obs.lastCompletedStatus = null;
              obs.reconnectAttempts = 0;
              obs.watchTask = enqueueWork({
                kind: "start_watch_job_progress",
                watch_generation: obs.generation = nextGeneration++,
                key: obs.key,
              });
            }
          }
        }
        break;
      }
      case "job_results_loaded": {
        applyBatchPage(
          reply.run_command_id,
          reply.coverage,
          reply.entries,
          reply.summary,
          reply.next_cursor,
          reply.local_visible_files,
        );
        break;
      }
      case "watch_acknowledged":
        break;
      case "failed": {
        if (jobsSlot === taskId) jobsSlot = null;
        loading = false;
        lastError = reply.error;
        break;
      }
    }
  };

  const receiptState = () => ({
    snapshot: makeEnvelope(),
    unacknowledged: Array.from(accepted.values(), entry => entry.task),
  });
  const disposition = (task: ActivityTask) => {
    if (task.sessionId !== sessionId) return "WrongSource" as const;
    const done = accepted.get(task.taskId);
    if (done) return done.task.generation === task.generation ? "Accepted" as const : "WrongSource" as const;
    const work = pendingWork.get(Number(task.taskId));
    if (!work) return "Retired" as const;
    return BigInt(generationOf(work)) === task.generation ? "Outstanding" as const : "WrongSource" as const;
  };

  const handle: WorkerActivitySessionHandle = {
    rowUpdates: () => resetStream(sessionId, handle.states(), makeEnvelope()),
    snapshot: () => makeEnvelope(),
    states: () => {
      const s = new TestPushStream<WorkerSnapshotEnvelope>();
      streams.add(s);
      return s;
    },
    pendingWorkJson: () => JSON.stringify(serializePendingWork()),
    dispatchJson: async (intentJson: string) => {
      const parsed = JSON.parse(intentJson) as Record<string, unknown>;
      reduceIntent(parsed);
      return publish();
    },
    completeWorkJson: async (task, replyJson) => {
      const current = disposition(task);
      if (current === "Accepted") {
        return { disposition: accepted.get(task.taskId)?.json === replyJson ? "Duplicate" : "Conflict", state: receiptState() };
      }
      if (current !== "Outstanding") return { disposition: current, state: receiptState() };
      const parsed = JSON.parse(replyJson) as RustActivityReply;
      const work = pendingWork.get(Number(task.taskId))!;
      const replies: Record<ActivityWorkDirective["kind"], RustActivityReply["kind"]> = {
        list_jobs: "jobs_loaded", start_watch_job_progress: "watch_acknowledged",
        stop_watch_job_progress: "watch_acknowledged", read_durable_job_state: "durable_job_loaded",
        list_job_targets: "targets_loaded", pause_job: "job_control_applied",
        resume_job: "job_control_applied", cancel_job: "job_control_applied", list_job_results: "job_results_loaded",
        check_local_file_visibility: "failed",
      };
      if (parsed.kind !== "failed" && replies[work.kind] !== parsed.kind) {
        return { disposition: "InvalidReply", state: receiptState() };
      }
      reduceReply(Number(task.taskId), parsed);
      accepted.set(task.taskId, { task, json: replyJson });
      publish();
      return { disposition: "Accepted", state: receiptState() };
    },
    workDisposition: disposition,
    acknowledgeWork: task => disposition(task) === "Accepted" && accepted.delete(task.taskId),
    reconcileWork: async () => receiptState(),
    beginClose: async () => {
      if (!closed) reduceIntent({ kind: "close" });
      return publish();
    },
    setManagementCapabilities: async (allowed: boolean) => {
      reduceIntent({ kind: "set_management_capabilities", can_control_jobs: allowed });
      return publish();
    },
    close: async () => {
      reduceIntent({ kind: "close" });
      publish();
      for (const s of streams) s.cancel();
      streams.clear();
      return { clean: true, errors: [] };
    },
  };

  return {
    handle,
    emittedWorks,
    receivedReplies,
    localVisibilityChecks,
  };
}

/**
 * Helper creating a realistic Rust `ConnectionSession` that starts with
 * `remote_management: false` (matching real `TroveUiApp::open_connection`)
 * and transitions `remote_management` ONLY when `setManagementAuthorization` is invoked!
 */
export function createRustConnectionController(params: {
  readonly mode: "opfs_local" | "https_remote";
  readonly workspaceId: string;
  readonly nodeId?: string;
  readonly initialRemoteManagement?: boolean;
}): {
  readonly handle: WorkerSessionHandle;
  readonly setManagementAuthorization: (
    localMgmt: boolean,
    remoteMgmt: boolean,
    mgmtNodeId: string | null,
  ) => Promise<string>;
  readonly authCalls: Array<{
    readonly localManagement: boolean;
    readonly remoteManagement: boolean;
    readonly managementNodeId: string | null;
  }>;
} {
  let state: ConnectionSnapshot = {
    node_id: params.nodeId ?? "web-worker",
    workspace_id: params.workspaceId,
    route_generation: "1",
    phase: "connecting",
    capabilities: {
      local_library: params.mode === "opfs_local",
      local_management: false,
      remote_media: params.mode === "https_remote",
      // Real Rust `TroveUiApp::open_connection()` starts with `remote_management: false`!
      remote_management: params.initialRemoteManagement ?? false,
      search_ready: true,
    },
    remote_confirmed_watermark: null,
    sync_commits: {},
    reconciling_commands: [],
    last_error: null,
    closed: false,
  };
  let revision = 1;
  const streams = new Set<TestPushStream<WorkerSnapshotEnvelope>>();
  const authCalls: Array<{
    readonly localManagement: boolean;
    readonly remoteManagement: boolean;
    readonly managementNodeId: string | null;
  }> = [];

  const env = (): WorkerSnapshotEnvelope => ({
    revision: BigInt(revision),
    generation: BigInt(state.route_generation),
    json: JSON.stringify(state),
  });

  const pushState = (next: ConnectionSnapshot): WorkerSnapshotEnvelope => {
    state = next;
    revision += 1;
    const e = env();
    for (const s of streams) s.push(e);
    return e;
  };

  return {
    authCalls,
    setManagementAuthorization: async (localManagement, remoteManagement, managementNodeId) => {
      authCalls.push({ localManagement, remoteManagement, managementNodeId });
      pushState({
        ...state,
        capabilities: {
          ...state.capabilities,
          local_management: localManagement,
          remote_management: remoteManagement,
        },
      });
      return JSON.stringify({
        local_management_authorized: localManagement,
        remote_management_authorized: remoteManagement,
        management_node_id: managementNodeId,
      });
    },
    handle: {
      snapshot: () => env(),
      states: () => {
        const s = new TestPushStream<WorkerSnapshotEnvelope>();
        streams.add(s);
        return s;
      },
      dispatchJson: async (intentJson: string) => {
        const intent = JSON.parse(intentJson) as ConnectionIntent;
        if (intent.kind === "connect") {
          return pushState({
            ...state,
            phase: "connected",
            route_generation: String(BigInt(state.route_generation) + 1n),
          });
        }
        if (intent.kind === "close") {
          return pushState({ ...state, closed: true, phase: "offline" });
        }
        return env();
      },
      close: async () => {
        for (const s of streams) s.cancel();
        streams.clear();
        return { clean: true, errors: [] };
      },
    },
  };
}
