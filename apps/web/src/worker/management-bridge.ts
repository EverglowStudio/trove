/**
 * Worker-only ConnectRPC HTTPS transport executor driving Rust
 * `TroveUiPortableManagement` (`UiManagementTransportCallback` + R3 host-claim
 * `pending_updates_json` / `claim_ready_json` / `complete_work_json` /
 * `acknowledge_cancelled_batch` / `acknowledge_activity_batch`).
 *
 * Security & Lifecycle Contract:
 * - Runs STRICTLY inside the Dedicated Web Worker; NEVER touches the browser main thread.
 * - Activates ONLY with a validated HTTPS/loopback endpoint AND a separate management token.
 * - Uses `redirect: "error"`, `credentials: "omit"`, `cache: "no-store"`, `referrerPolicy: "no-referrer"`.
 * - Write-only SubscribeFeed URLs, tokens, and ImportFeed payloads NEVER cross `postMessage`
 *   in snapshots, facts, OR error messages (errors are strictly mapped to allowlisted static text).
 * - Synchronously seals admission on `close()` and strictly awaits every in-flight claim,
 *   aborted task, and cancellation batch acknowledgement before resolving.
 */

import type {
  EffectiveRouteDisplay,
  EffectiveRouteSource,
  PaidSyncApplyReceiptState,
  PaidSyncItemStatus,
  PaidSyncPreviewItemState,
  PaidSyncPreviewState,
  PaidSyncReconcileItemState,
  PaidSyncReconcileOutcome,
  ProviderAccountOption,
  ProviderGroupState,
  RouteCatalogSnapshot,
  RouteChoiceValue,
  RouteNodeDisplay,
  RouteOpsSnapshot,
  RoutePoolDisplay,
  RouteSubscriptionDisplay,
  RunNowState,
  SettledRunSummary,
  SubscriptionConfig,
  SubscriptionDraft,
  SubscriptionOpsSnapshot,
  SubscriptionRowState,
  UiError,
  UiErrorCode,
} from "@trove/panels";
import { generateUuidV7 } from "@trove/panels";
import type { WorkerAsyncStream, WorkerSessionHandle, WorkerSnapshotEnvelope } from "./runtime.ts";

const MANAGEMENT_SERVICE_PREFIX = "/trove.management.v1.ManagementService";
const MANAGEMENT_HEADER_NAME = "x-trove-management";
const LOOPBACK_HOSTS: ReadonlySet<string> = new Set(["localhost", "127.0.0.1", "::1", "[::1]"]);

export type EndpointValidationResult =
  | { readonly ok: true; readonly baseUrl: string }
  | { readonly ok: false; readonly reason: string };

export function validateRemoteManagementEndpoint(rawUrl: string): EndpointValidationResult {
  const trimmed = rawUrl.trim();
  if (trimmed.length === 0) return { ok: false, reason: "Remote management endpoint is empty" };
  let parsed: URL;
  try {
    parsed = new URL(trimmed);
  } catch {
    return { ok: false, reason: "Remote management endpoint is not a valid URL" };
  }
  if (parsed.username.length > 0 || parsed.password.length > 0) {
    return { ok: false, reason: "Remote management endpoint must not contain embedded credentials" };
  }
  const proto = parsed.protocol.toLowerCase();
  const host = parsed.hostname.toLowerCase();
  if (proto === "https:" || (proto === "http:" && LOOPBACK_HOSTS.has(host))) {
    return { ok: true, baseUrl: parsed.toString().replace(/\/+$/, "") };
  }
  return { ok: false, reason: "Remote management endpoint must use HTTPS or loopback HTTP" };
}

const SANITIZED_MANAGEMENT_ERROR_MESSAGES: Readonly<Record<UiErrorCode, string>> = {
  invalid_argument: "Management request rejected: invalid argument",
  not_found: "Management resource not found",
  conflict: "Management version conflict",
  permission_denied: "Management permission denied",
  unauthenticated: "Management authentication required",
  failed_precondition: "Management precondition failed",
  resource_exhausted: "Management service rate limit or quota exceeded",
  unavailable: "Management service unavailable",
  deadline_exceeded: "Management request timed out",
  cancelled: "Management request cancelled",
  outcome_unknown: "Management request outcome unknown; reconciliation required",
  version_changed: "Management resource version changed",
  unsupported: "Management operation unsupported",
  closed: "Management session closed",
  internal: "Management request failed",
};

const VALID_ERROR_CODES: ReadonlySet<string> = new Set(Object.keys(SANITIZED_MANAGEMENT_ERROR_MESSAGES));

export function sanitizeManagementUiError(
  code: UiErrorCode,
  retryable = false,
): UiError & { readonly retryable: boolean } {
  const safeCode: UiErrorCode = VALID_ERROR_CODES.has(code) ? code : "internal";
  return { code: safeCode, message: SANITIZED_MANAGEMENT_ERROR_MESSAGES[safeCode], retryable };
}

function mapConnectStatusToCode(connectCode: string | null, httpStatus: number): UiErrorCode {
  const map: Record<string, UiErrorCode> = {
    invalid_argument: "invalid_argument",
    not_found: "not_found",
    already_exists: "conflict",
    aborted: "conflict",
    permission_denied: "permission_denied",
    unauthenticated: "unauthenticated",
    failed_precondition: "failed_precondition",
    resource_exhausted: "resource_exhausted",
    deadline_exceeded: "deadline_exceeded",
    canceled: "cancelled",
    cancelled: "cancelled",
    unimplemented: "unsupported",
    unavailable: "unavailable",
  };
  const fromCode = map[(connectCode ?? "").trim().toLowerCase()];
  if (fromCode) return fromCode;
  if (httpStatus === 401) return "unauthenticated";
  if (httpStatus === 403) return "permission_denied";
  if (httpStatus === 404) return "not_found";
  if (httpStatus === 409) return "conflict";
  if (httpStatus === 400) return "invalid_argument";
  if (httpStatus === 412) return "failed_precondition";
  if (httpStatus === 429) return "resource_exhausted";
  if (httpStatus === 504) return "deadline_exceeded";
  if (httpStatus === 501) return "unsupported";
  return httpStatus >= 500 || httpStatus === 0 ? "unavailable" : "internal";
}

function isRetryableCode(code: UiErrorCode): boolean {
  return code === "unavailable" || code === "deadline_exceeded" || code === "resource_exhausted" || code === "outcome_unknown";
}

class SanitizedManagementRpcError extends Error {
  readonly uiError: UiError & { readonly retryable: boolean };
  constructor(code: UiErrorCode, retryable?: boolean) {
    const safe = sanitizeManagementUiError(code, retryable ?? isRetryableCode(code));
    super(safe.message);
    this.name = "SanitizedManagementRpcError";
    this.uiError = safe;
  }
}

// ---------------------------------------------------------------------------
// FFI Contracts (`TroveUiPortableManagement`, `UiManagementTransportCallback`)
// ---------------------------------------------------------------------------

export interface WorkerFactEvent {
  readonly kind: string;
  readonly json: string;
}

export interface WorkerManagementOpsSessionHandle extends WorkerSessionHandle {
  readonly facts?: () => WorkerAsyncStream<WorkerFactEvent>;
  readonly pendingWorkJson?: () => string;
  readonly takePendingWorkJson: () => Promise<string>;
  readonly completeWorkJson: (taskId: bigint, replyJson: string) => Promise<WorkerSnapshotEnvelope>;
  readonly acknowledgeTaskCancelled: (taskId: bigint) => Promise<WorkerSnapshotEnvelope>;
  readonly beginClose?: () => Promise<WorkerSnapshotEnvelope>;
}

export interface WebManagementCancellationToken {
  readonly isCancelled?: () => boolean;
  readonly cancelled?: (opts?: { signal?: AbortSignal }) => Promise<void>;
}

/** Platform transport executor callback matching Wave 3A `UiManagementTransportCallback`. */
export interface WebUiManagementTransportCallback {
  readonly transportKind: () => "web_worker_bridge";
  readonly executeJson: (
    requestJson: string,
    cancellation: WebManagementCancellationToken | null,
  ) => Promise<string>;
}

export type PortableManagementDomain = "subscriptions" | "routes" | "activity";

/** UniFFI handle mirroring Rust `TroveUiPortableManagement`. */
export interface WorkerPortableManagementHandle {
  readonly snapshotJson: () => string;
  readonly statesJson?: () => WorkerAsyncStream<string>;
  readonly transportKind: () => string;
  readonly dispatchSubscriptionsJson: (intentJson: string) => Promise<string>;
  readonly dispatchRoutesJson: (intentJson: string) => Promise<string>;
  readonly dispatchActivityJson: (intentJson: string) => Promise<string>;
  readonly updateCapabilitiesJson?: (capabilitiesJson: string) => void;
  readonly revokeAuthorization: () => void;
  readonly pendingMetaJson?: (domain: PortableManagementDomain) => string;
  readonly pendingUpdatesJson?: (domain: PortableManagementDomain) => WorkerAsyncStream<string>;
  readonly claimReadyJson?: (domain: PortableManagementDomain) => string | Promise<string>;
  readonly completeWorkJson?: (
    domain: PortableManagementDomain,
    taskId: bigint,
    replyJson: string,
  ) => Promise<string>;
  readonly acknowledgeCancelledBatch?: (
    domain: PortableManagementDomain,
    taskIds: bigint[],
  ) => number | Promise<number>;
  readonly acknowledgeActivityBatch?: (taskIds: bigint[]) => number | Promise<number>;
  readonly close: () => Promise<{ readonly clean: boolean; readonly errors: readonly string[] }>;
}

// ---------------------------------------------------------------------------
// Redacted snapshot projections (Worker -> Main Thread boundary)
// ---------------------------------------------------------------------------

interface RedactedPendingWorkSummary {
  readonly task_id: number | string;
  readonly state: string;
  readonly is_write: boolean;
}

export interface ProjectedSubscriptionsSnapshot {
  readonly snapshot: SubscriptionOpsSnapshot;
  readonly canManage: boolean;
  readonly hasQueuedWork: boolean;
}

export interface ProjectedRoutesSnapshot {
  readonly snapshot: RouteOpsSnapshot;
  readonly canManage: boolean;
  readonly hasQueuedWork: boolean;
}

const sanitizeOptErr = (error: UiError | null | undefined): UiError | null =>
  error ? sanitizeManagementUiError(error.code, Boolean(error.retryable)) : null;

export function parseAndSanitizeSubscriptionsSnapshot(rawJson: string): ProjectedSubscriptionsSnapshot {
  const p = JSON.parse(rawJson) as Record<string, unknown>;
  const pending = Array.isArray(p.pending_work) ? (p.pending_work as RedactedPendingWorkSummary[]) : [];
  return {
    canManage: p.can_manage === true,
    hasQueuedWork: pending.some((e) => e.state === "queued"),
    snapshot: {
      node_id: typeof p.node_id === "string" ? p.node_id : "",
      workspace_id: typeof p.workspace_id === "string" ? p.workspace_id : "",
      groups: Array.isArray(p.groups) ? (p.groups as ProviderGroupState[]) : [],
      paid_sync_preview: (p.paid_sync_preview as PaidSyncPreviewState | null | undefined) ?? null,
      last_paid_sync_receipt: (p.last_paid_sync_receipt as PaidSyncApplyReceiptState | null | undefined) ?? null,
      in_flight_paid_sync_applies: Array.isArray(p.in_flight_paid_sync_applies)
        ? (p.in_flight_paid_sync_applies as string[])
        : [],
      loading_groups: p.loading_groups === true,
      last_error: sanitizeOptErr(p.last_error as UiError | null | undefined),
      closed: p.closed === true,
    },
  };
}

export function parseAndSanitizeRoutesSnapshot(rawJson: string): ProjectedRoutesSnapshot {
  const p = JSON.parse(rawJson) as Record<string, unknown>;
  const pending = Array.isArray(p.pending_work) ? (p.pending_work as RedactedPendingWorkSummary[]) : [];
  const rawCat = (p.catalog as RouteCatalogSnapshot | undefined) ?? {
    generation: 0, direct_enabled: false, active_leases: 0, queued_leases: 0,
    closed: true, candidate_pending: false, failure: null, subscriptions: [], nodes: [], pools: [],
  };
  return {
    canManage: p.can_manage === true,
    hasQueuedWork: pending.some((e) => e.state === "queued"),
    snapshot: {
      node_id: typeof p.node_id === "string" ? p.node_id : "",
      catalog: {
        ...rawCat,
        failure: rawCat.failure ? SANITIZED_MANAGEMENT_ERROR_MESSAGES.unavailable : null,
        subscriptions: (rawCat.subscriptions ?? []).map((sub) => ({
          ...sub,
          masked_label: `subscription:${sub.subscription_id} (url hidden)`,
          last_error: sub.last_error ? SANITIZED_MANAGEMENT_ERROR_MESSAGES.internal : null,
        })),
      },
      provider_overrides: (p.provider_overrides as Readonly<Record<string, RouteChoiceValue>> | undefined) ?? {},
      frozen_run_routes: (p.frozen_run_routes as Readonly<Record<string, RouteChoiceValue>> | undefined) ?? {},
      frozen_active_routes:
        (p.frozen_active_routes as Readonly<Record<string, RouteChoiceValue>> | undefined) ??
        (p.frozen_run_routes as Readonly<Record<string, RouteChoiceValue>> | undefined) ??
        {},
      refreshing_subscriptions: Array.isArray(p.refreshing_subscriptions)
        ? (p.refreshing_subscriptions as string[])
        : [],
      loading: p.loading === true,
      last_error: sanitizeOptErr(p.last_error as UiError | null | undefined),
      closed: p.closed === true,
    },
  };
}

// ---------------------------------------------------------------------------
// Claimed wire work types & compact Proto3 JSON mappers
// ---------------------------------------------------------------------------

type ClaimedSubscriptionWork =
  | { readonly kind: "list_provider_groups"; readonly node_id: string; readonly workspace_id: string }
  | { readonly kind: "list_group_subscriptions"; readonly node_id: string; readonly workspace_id: string; readonly provider_id: string; readonly after: string; readonly limit: number }
  | { readonly kind: "ensure_subscription"; readonly command_id: string; readonly workspace_id: string; readonly draft: SubscriptionDraft }
  | { readonly kind: "update_subscription"; readonly command_id: string; readonly workspace_id: string; readonly subscription_id: string; readonly expected_revision: number; readonly config: SubscriptionConfig }
  | { readonly kind: "set_subscription_enabled"; readonly command_id: string; readonly workspace_id: string; readonly subscription_id: string; readonly enabled: boolean; readonly clear_credential_pause: boolean }
  | { readonly kind: "run_subscription_now"; readonly request_id: string; readonly workspace_id: string; readonly subscription_id: string; readonly expected_revision: number; readonly defer: boolean; readonly query: boolean; readonly cancel: boolean }
  | { readonly kind: "preview_paid_sync"; readonly workspace_id: string; readonly provider_id: string; readonly account_id: string; readonly route: RouteChoiceValue }
  | { readonly kind: "apply_paid_sync"; readonly command_id: string; readonly preview_id: string; readonly node_id: string; readonly workspace_id: string; readonly provider: string; readonly account_id: string; readonly batch_id: string; readonly rule_version: number; readonly pause_missing: boolean; readonly expect_complete: boolean }
  | { readonly kind: "list_subscription_runs"; readonly workspace_id: string; readonly subscription_id: string }
  | { readonly kind: "refresh_subscription_stats"; readonly node_id: string; readonly workspace_id: string; readonly provider_id: string; readonly subscription_id: string; readonly target_run_command_id?: string | null; readonly attempt?: number };

type ClaimedRouteWork =
  | { readonly kind: "list_routes"; readonly node_id: string; readonly workspace_id?: string }
  | { readonly kind: "persist_provider_route_override"; readonly node_id: string; readonly workspace_id?: string; readonly provider_id: string; readonly route?: RouteChoiceValue | null }
  | { readonly kind: "subscribe_feed"; readonly node_id: string; readonly subscription_id: string; readonly url: string; readonly first_port: number; readonly fetch_route: RouteChoiceValue }
  | { readonly kind: "import_feed"; readonly node_id: string; readonly subscription_id: string; readonly url: string; readonly content: readonly number[]; readonly first_port: number }
  | { readonly kind: "refresh_feed"; readonly node_id: string; readonly subscription_id: string; readonly fetch_route: RouteChoiceValue }
  | { readonly kind: "enable_node"; readonly node_id: string; readonly route_node_id: string; readonly enabled: boolean }
  | { readonly kind: "put_pool"; readonly node_id: string; readonly pool: RoutePoolDisplay };

interface ClaimedDirective<W> {
  readonly task_id: number | string;
  readonly work: W;
}

type JsonObject = Record<string, unknown>;
const isObject = (v: unknown): v is JsonObject => typeof v === "object" && v !== null && !Array.isArray(v);
const getField = (obj: JsonObject | null | undefined, ...keys: readonly string[]): unknown => {
  if (!obj) return undefined;
  for (const k of keys) if (k in obj && obj[k] !== undefined) return obj[k];
  return undefined;
};
const optStr = (v: unknown): string | null => (typeof v === "string" && v.length > 0 ? v : null);
const safeInt = (v: unknown, fb = 0): number => {
  if (typeof v === "number" && Number.isFinite(v)) return Math.trunc(v);
  if (typeof v === "string" && v.trim().length > 0) {
    const n = Number(v.trim());
    if (Number.isFinite(n)) return Math.trunc(n);
  }
  return fb;
};
const optInt = (v: unknown): number | null => (v == null ? null : (() => {
  const n = typeof v === "number" ? v : typeof v === "string" && v.trim() ? Number(v.trim()) : Number.NaN;
  return Number.isFinite(n) ? Math.trunc(n) : null;
})());

function bytesToBase64(bytes: Uint8Array): string {
  let bin = "";
  for (let i = 0; i < bytes.length; i += 0x8000) {
    bin += String.fromCharCode(...bytes.subarray(i, Math.min(i + 0x8000, bytes.length)));
  }
  return btoa(bin);
}
const utf8ToBase64 = (text: string): string => bytesToBase64(new TextEncoder().encode(text));

function decodeProtoBytesToUtf8(raw: unknown): string {
  if (typeof raw === "string") {
    const t = raw.trim();
    if (t.startsWith("{") || t.startsWith("[")) return t;
    const bin = atob(t);
    const bytes = new Uint8Array(bin.length);
    for (let i = 0; i < bin.length; i += 1) bytes[i] = bin.charCodeAt(i);
    return new TextDecoder().decode(bytes);
  }
  if (Array.isArray(raw)) return new TextDecoder().decode(Uint8Array.from(raw as number[]));
  return isObject(raw) ? JSON.stringify(raw) : "{}";
}

function routeChoiceToWire(c: RouteChoiceValue): JsonObject | undefined {
  if (c.kind === "local") return { local: true };
  if (c.kind === "direct") return { direct: true };
  if (c.kind === "node") return { node: c.node_id };
  if (c.kind === "pool") return { pool: c.pool_id };
  return undefined;
}

function routeChoiceFromWire(raw: unknown): RouteChoiceValue {
  if (!isObject(raw)) return { kind: "inherit" };
  if (raw.local === true) return { kind: "local" };
  if (raw.direct === true) return { kind: "direct" };
  if (typeof raw.node === "string" && raw.node) return { kind: "node", node_id: raw.node };
  if (typeof raw.pool === "string" && raw.pool) return { kind: "pool", pool_id: raw.pool };
  return { kind: "inherit" };
}

function parseEffSource(raw: unknown): EffectiveRouteSource {
  if (raw === 2 || raw === "EFFECTIVE_ROUTE_SOURCE_PROVIDER_OVERRIDE" || raw === "provider_override") return "provider_override";
  if (raw === 3 || raw === "EFFECTIVE_ROUTE_SOURCE_SUBSCRIPTION_CONFIG" || raw === "subscription_config") return "subscription_config";
  return "unconfigured";
}

function mapWireLastRun(raw: unknown): SettledRunSummary | null {
  if (!isObject(raw)) return null;
  const commandId = optStr(getField(raw, "commandId", "command_id"));
  if (!commandId) return null;
  const finishedAt = optInt(getField(raw, "finishedAtMs", "finished_at_ms"));
  const diagLabel = optStr(getField(raw, "diagnosticLabel", "diagnostic_label"));
  const skips = getField(raw, "skipCounts", "skip_counts");
  const quarantinedSkips = Array.isArray(skips)
    ? skips.reduce((acc, s) => {
        if (!isObject(s)) return acc;
        const r = getField(s, "reason");
        return r === 8 || r === "SKIP_REASON_QUARANTINED" || r === "quarantined"
          ? acc + safeInt(getField(s, "count"), 0)
          : acc;
      }, 0)
    : 0;
  return {
    command_id: commandId,
    started_at_ms: safeInt(getField(raw, "startedAtMs", "started_at_ms")),
    ...(finishedAt !== null ? { finished_at_ms: finishedAt } : {}),
    state: optStr(getField(raw, "state")) ?? "unknown",
    published: safeInt(getField(raw, "published")),
    failed: safeInt(getField(raw, "failed")),
    skipped: safeInt(getField(raw, "skipped")),
    projection_quarantined: safeInt(getField(raw, "projectionQuarantined", "projection_quarantined")),
    discovery_quarantined_skips: quarantinedSkips,
    ...(diagLabel !== null ? { diagnostic_label: diagLabel } : {}),
  };
}

function mapWireProviderGroup(raw: unknown): ProviderGroupState | null {
  if (!isObject(raw)) return null;
  const providerId = optStr(getField(raw, "provider", "providerId", "provider_id"));
  if (!providerId) return null;
  const caps = isObject(getField(raw, "capabilities")) ? (getField(raw, "capabilities") as JsonObject) : null;
  const accounts: ProviderAccountOption[] = Array.isArray(getField(caps, "accounts"))
    ? (getField(caps, "accounts") as unknown[]).filter(isObject).map((a) => ({
        account_id: optStr(getField(a, "accountId", "account_id")) ?? "",
        provider: optStr(getField(a, "provider")) ?? providerId,
        label: optStr(getField(a, "label")) ?? "",
        enabled: getField(a, "enabled") === true,
        credential_ready: getField(a, "credentialReady", "credential_ready") === true,
      }))
    : [];
  const rawManifest = getField(caps, "manifestMetadata", "manifest_metadata");
  let manifestMetadata: unknown;
  if (rawManifest != null && rawManifest !== "") {
    try { manifestMetadata = JSON.parse(decodeProtoBytesToUtf8(rawManifest)); } catch {}
  }
  const totalCount = safeInt(getField(raw, "subscriptionCount", "subscription_count", "total_subscription_count"));
  const overrideRaw = getField(raw, "providerRouteOverride", "provider_route_override");
  const unavail = optStr(getField(raw, "unavailableReason", "unavailable_reason"));
  const routeUnavail = optStr(getField(raw, "routeUnavailableReason", "route_unavailable_reason"));
  return {
    provider_id: providerId,
    label: optStr(getField(raw, "label")) ?? providerId,
    plugin_available: getField(raw, "pluginAvailable", "plugin_available") === true,
    authorized: getField(raw, "authorized") === true,
    ...(unavail !== null ? { unavailable_reason: unavail } : {}),
    total_subscription_count: totalCount,
    supports_paid_sync: getField(raw, "supportsPaidSync", "supports_paid_sync") === true,
    ...(isObject(overrideRaw) ? { provider_route_override: routeChoiceFromWire(overrideRaw) } : {}),
    route_ready: getField(raw, "routeReady", "route_ready") === true,
    ...(routeUnavail !== null ? { route_unavailable_reason: routeUnavail } : {}),
    accounts,
    ...(manifestMetadata !== undefined ? { manifest_metadata: manifestMetadata } : {}),
    entries: [],
    has_more: totalCount > 0,
    loading_page: false,
  };
}

function mapWireSubscriptionEntryToRow(raw: unknown): SubscriptionRowState {
  const obj = isObject(raw) ? raw : {};
  const keyObj = isObject(getField(obj, "key")) ? (getField(obj, "key") as JsonObject) : null;
  const subscriptionId =
    optStr(getField(keyObj, "itemId", "item_id")) ?? optStr(getField(obj, "subscriptionId", "subscription_id")) ?? "";
  let draft: SubscriptionDraft;
  try {
    draft = JSON.parse(decodeProtoBytesToUtf8(getField(obj, "draftJson", "draft_json", "draft"))) as SubscriptionDraft;
  } catch {
    throw new SanitizedManagementRpcError("invalid_argument", false);
  }
  const effObj = isObject(getField(obj, "effectiveRoute", "effective_route"))
    ? (getField(obj, "effectiveRoute", "effective_route") as JsonObject)
    : null;
  const effUnavail = optStr(getField(effObj, "unavailableReason", "unavailable_reason"));
  const effectiveRoute: EffectiveRouteDisplay = effObj
    ? {
        source: parseEffSource(getField(effObj, "source")),
        ...(isObject(getField(effObj, "choice")) ? { choice: routeChoiceFromWire(getField(effObj, "choice")) } : {}),
        ready: getField(effObj, "ready") === true,
        ...(effUnavail !== null ? { unavailable_reason: effUnavail } : {}),
      }
    : { source: "unconfigured", ready: false, unavailable_reason: "route_unconfigured" };
  const rt = isObject(getField(obj, "runtime")) ? (getField(obj, "runtime") as JsonObject) : null;
  const nextCheck = optInt(getField(rt, "nextCheckAtMs", "next_check_at_ms"));
  const blocked = optStr(getField(rt, "pausedReason", "paused_reason"));
  const activeRunId =
    optStr(getField(obj, "activeRunCommandId", "active_run_command_id")) ??
    optStr(getField(rt, "activeCommandId", "active_command_id"));
  const activeRouteRaw = getField(obj, "activeRouteChoice", "active_route_choice");
  const lastSettled = mapWireLastRun(getField(obj, "lastSettledRun", "last_settled_run"));
  const revision = safeInt(getField(obj, "revision"));
  return {
    subscription_id: subscriptionId,
    revision,
    draft,
    draft_dirty: false,
    draft_conflict: false,
    server_revision: revision,
    ...(nextCheck !== null ? { next_check_at_ms: nextCheck, next_run_at_ms: nextCheck } : {}),
    ...(blocked !== null ? { blocked_reason: blocked } : {}),
    effective_route: effectiveRoute,
    ...(activeRunId !== null ? { active_run_command_id: activeRunId } : {}),
    ...(isObject(activeRouteRaw) ? { active_route_choice: routeChoiceFromWire(activeRouteRaw) } : {}),
    can_withdraw_pending: false,
    can_cancel_active_job: false,
    ...(lastSettled !== null ? { last_settled_run: lastSettled } : {}),
    settled_quarantine_count: safeInt(getField(obj, "settledQuarantineCount", "settled_quarantine_count")),
    settlement_reconciliation_lagging: false,
    run_history: [],
  };
}

function mapWireRunNowReceipt(raw: unknown): RunNowState {
  const obj = isObject(raw) ? raw : {};
  const requestId = optStr(getField(obj, "commandId", "command_id")) ?? "";
  const runCommandId = optStr(getField(obj, "runCommandId", "run_command_id")) ?? "";
  const status = (optStr(getField(obj, "status")) ?? "").toLowerCase();
  const reason = optStr(getField(obj, "deferredReason", "deferred_reason")) ?? optStr(getField(obj, "reason")) ?? "rejected";
  if (status === "accepted" || status === "reused") {
    return { status, request_id: requestId, run_command_id: runCommandId };
  }
  if (status === "deferred") {
    const pendingCmd = optStr(getField(obj, "pendingCommandId", "pending_command_id"));
    const pendingFlag = getField(obj, "pending") === true;
    const pendingReqId = pendingCmd ?? (pendingFlag ? requestId : null);
    const blockingRunId = optStr(getField(obj, "blockingRunCommandId", "blocking_run_command_id"));
    const earliest = optInt(getField(obj, "earliestAtMs", "earliest_at_ms")) ?? optInt(getField(obj, "deferredUntilMs", "deferred_until_ms"));
    return {
      status: "deferred", request_id: requestId, reason,
      ...(blockingRunId !== null ? { blocking_run_id: blockingRunId } : {}),
      ...(earliest !== null ? { earliest_at_ms: earliest } : {}),
      pending_wakeup: pendingFlag || pendingReqId !== null,
      ...(pendingReqId !== null ? { pending_request_id: pendingReqId } : {}),
    };
  }
  if (status === "cancelled" || status === "canceled") return { status: "cancelled", request_id: requestId };
  return { status: "rejected", request_id: requestId, reason };
}

function mapPaidItemStatus(raw: unknown): PaidSyncItemStatus {
  if (raw === 1 || raw === "PAID_SYNC_ITEM_STATUS_ADDED" || raw === "added") return "added";
  if (raw === 2 || raw === "PAID_SYNC_ITEM_STATUS_EXISTING" || raw === "existing") return "existing";
  if (raw === 3 || raw === "PAID_SYNC_ITEM_STATUS_CONFLICT" || raw === "conflict") return "conflict";
  return "may_pause";
}

function mapWirePaidPreview(raw: unknown): PaidSyncPreviewState {
  const obj = isObject(raw) ? raw : {};
  const rawItems = getField(obj, "items");
  const items: PaidSyncPreviewItemState[] = Array.isArray(rawItems)
    ? rawItems.filter(isObject).map((it) => {
        const existingId = optStr(getField(it, "existingSubscriptionId", "existing_subscription_id"));
        const conflictReason = optStr(getField(it, "conflictReason", "conflict_reason"));
        const expiresAt = optInt(getField(it, "expiresAtMs", "expires_at_ms"));
        const planLabel = optStr(getField(it, "planLabel", "plan_label"));
        return {
          target_key: optStr(getField(it, "targetKey", "target_key")) ?? "",
          display_name: optStr(getField(it, "displayName", "display_name")) ?? "",
          status: mapPaidItemStatus(getField(it, "status")),
          ...(existingId !== null ? { existing_subscription_id: existingId } : {}),
          ...(conflictReason !== null ? { conflict_reason: conflictReason } : {}),
          ...(expiresAt !== null ? { expires_at_ms: expiresAt } : {}),
          paid: getField(it, "paid") === true,
          ...(planLabel !== null ? { plan_label: planLabel } : {}),
        };
      })
    : [];
  const incompleteReason = optStr(getField(obj, "incompleteReason", "incomplete_reason"));
  const warnings = Array.isArray(getField(obj, "warnings"))
    ? (getField(obj, "warnings") as unknown[]).filter((w): w is string => typeof w === "string")
    : [];
  return {
    preview_id: optStr(getField(obj, "previewId", "preview_id")) ?? "",
    node_id: optStr(getField(obj, "nodeId", "node_id")) ?? "",
    workspace_id: optStr(getField(obj, "workspaceId", "workspace_id")) ?? "",
    provider: optStr(getField(obj, "provider")) ?? "",
    account_id: optStr(getField(obj, "accountId", "account_id")) ?? "",
    batch_id: optStr(getField(obj, "batchId", "batch_id")) ?? "",
    rule_version: safeInt(getField(obj, "ruleVersion", "rule_version")),
    created_at_ms: Math.max(0, safeInt(getField(obj, "createdAtMs", "created_at_ms"))),
    expires_at_ms: Math.max(0, safeInt(getField(obj, "expiresAtMs", "expires_at_ms"))),
    complete: getField(obj, "complete") === true,
    is_expired: false,
    can_apply_pause_missing: false,
    ...(incompleteReason !== null ? { incomplete_reason: incompleteReason } : {}),
    indeterminate_count: safeInt(getField(obj, "indeterminateCount", "indeterminate_count")),
    ...(warnings.length > 0 ? { warnings } : {}),
    items,
    added_count: safeInt(getField(obj, "addedCount", "added_count")),
    existing_count: safeInt(getField(obj, "existingCount", "existing_count")),
    conflict_count: safeInt(getField(obj, "conflictCount", "conflict_count")),
    may_pause_count: safeInt(getField(obj, "mayPauseCount", "may_pause_count")),
  };
}

function mapPaidOutcome(raw: unknown): PaidSyncReconcileOutcome {
  if (raw === 1 || raw === "PAID_SYNC_RECONCILE_OUTCOME_CREATED" || raw === "created") return "created";
  if (raw === 2 || raw === "PAID_SYNC_RECONCILE_OUTCOME_REUSED" || raw === "reused") return "reused";
  if (raw === 3 || raw === "PAID_SYNC_RECONCILE_OUTCOME_PAUSED" || raw === "paused") return "paused";
  if (raw === 4 || raw === "PAID_SYNC_RECONCILE_OUTCOME_CONFLICT" || raw === "conflict") return "conflict";
  if (raw === 5 || raw === "PAID_SYNC_RECONCILE_OUTCOME_SKIPPED_INCOMPLETE" || raw === "skipped_incomplete") return "skipped_incomplete";
  return "skipped_policy";
}

function mapWirePaidReceipt(raw: unknown): PaidSyncApplyReceiptState {
  const obj = isObject(raw) ? raw : {};
  const rawItems = getField(obj, "items");
  const items: PaidSyncReconcileItemState[] = Array.isArray(rawItems)
    ? rawItems.filter(isObject).map((it) => {
        const subId = optStr(getField(it, "subscriptionId", "subscription_id"));
        const reason = optStr(getField(it, "reason"));
        return {
          target_key: optStr(getField(it, "targetKey", "target_key")) ?? "",
          outcome: mapPaidOutcome(getField(it, "outcome")),
          ...(subId !== null ? { subscription_id: subId } : {}),
          ...(reason !== null ? { reason } : {}),
        };
      })
    : [];
  return {
    command_id: optStr(getField(obj, "commandId", "command_id")) ?? "",
    preview_id: optStr(getField(obj, "previewId", "preview_id")) ?? "",
    complete: getField(obj, "complete") === true,
    pause_missing: getField(obj, "pauseMissing", "pause_missing") === true,
    duplicate: getField(obj, "duplicate") === true,
    created_count: safeInt(getField(obj, "createdCount", "created_count")),
    reused_count: safeInt(getField(obj, "reusedCount", "reused_count")),
    paused_count: safeInt(getField(obj, "pausedCount", "paused_count")),
    conflict_count: safeInt(getField(obj, "conflictCount", "conflict_count")),
    items,
  };
}

function mapWireRouteListToCatalog(raw: unknown): RouteCatalogSnapshot {
  const obj = isObject(raw) ? raw : {};
  const candidatePending = getField(obj, "candidatePending", "candidate_pending") === true;
  const rawSubs = getField(obj, "subscriptions");
  const subscriptions: RouteSubscriptionDisplay[] = Array.isArray(rawSubs)
    ? rawSubs.filter(isObject).map((s) => {
        const id = optStr(getField(s, "id")) ?? "";
        return {
          subscription_id: id,
          masked_label: `subscription:${id} (url hidden)`,
          node_count: safeInt(getField(s, "nodeCount", "node_count")),
          refresh_pending: candidatePending,
        };
      })
    : [];
  const rawNodes = getField(obj, "nodes");
  const nodes: RouteNodeDisplay[] = Array.isArray(rawNodes)
    ? rawNodes.filter(isObject).map((n) => ({
        id: optStr(getField(n, "id")) ?? "",
        name: optStr(getField(n, "name")) ?? "",
        enabled: getField(n, "enabled") === true,
        subscription_id: optStr(getField(n, "subscriptionId", "subscription_id")) ?? "",
      }))
    : [];
  const rawPools = getField(obj, "pools");
  const pools: RoutePoolDisplay[] = Array.isArray(rawPools)
    ? rawPools.filter(isObject).map((p) => ({
        id: optStr(getField(p, "id")) ?? "",
        node_ids: Array.isArray(getField(p, "nodeIds", "node_ids"))
          ? (getField(p, "nodeIds", "node_ids") as unknown[]).filter((id): id is string => typeof id === "string")
          : [],
        selected_node: optStr(getField(p, "selectedNode", "selected_node")) ?? "",
      }))
    : [];
  const rawFailure = optStr(getField(obj, "failure"));
  return {
    generation: safeInt(getField(obj, "generation")),
    direct_enabled: getField(obj, "directEnabled", "direct_enabled") === true,
    active_leases: safeInt(getField(obj, "active", "active_leases")),
    queued_leases: safeInt(getField(obj, "queued", "queued_leases")),
    closed: getField(obj, "closed") === true,
    candidate_pending: candidatePending,
    ...(rawFailure !== null ? { failure: SANITIZED_MANAGEMENT_ERROR_MESSAGES.unavailable } : {}),
    subscriptions,
    nodes,
    pools,
  };
}

// ---------------------------------------------------------------------------
// Public Management Ops Executor Contract (Unified Portable + Legacy Sessions)
// ---------------------------------------------------------------------------

export interface WebManagementOpsExecutorOptions {
  readonly endpoint: string;
  readonly workspaceId: string;
  readonly nodeId: string;
  readonly managementToken: string;
  readonly bearerToken?: string;
  readonly fetchImpl?: typeof fetch;
}

export interface ManagementOpsAttachHooks {
  readonly onSubscriptionsEnvelope: (envelope: WorkerSnapshotEnvelope) => void;
  readonly onRoutesEnvelope: (envelope: WorkerSnapshotEnvelope) => void;
  readonly onAuthRevoked: (error: UiError) => void;
}

export interface PortableManagementAttachHooks {
  readonly onSnapshotJson: (snapshotJson: string) => void;
  readonly onAuthRevoked: (error: UiError) => void;
}

export interface WebManagementOpsExecutor {
  readonly probeNodeIdentity: () => Promise<
    { readonly ok: true; readonly nodeId: string | null } | { readonly ok: false; readonly error: UiError }
  >;
  readonly setBoundNodeId: (nodeId: string) => void;
  /** Create a Wave 3A `UiManagementTransportCallback` (`"web_worker_bridge"`) for `openPortableManagementWithTransport`. */
  readonly createTransportCallback: () => WebUiManagementTransportCallback;
  /** Attach a Wave 3A `TroveUiPortableManagement` handle in R3 host-claim mode (`pendingUpdatesJson` / `claimReadyJson`). */
  readonly attachPortableManagement: (
    handle: WorkerPortableManagementHandle,
    hooks: PortableManagementAttachHooks,
  ) => void;
  readonly pumpPortableWork: (domain: PortableManagementDomain) => void;
  readonly attachSubscriptions: (
    session: WorkerManagementOpsSessionHandle,
    hooks: Pick<ManagementOpsAttachHooks, "onSubscriptionsEnvelope" | "onAuthRevoked">,
  ) => void;
  readonly attachRoutes: (
    session: WorkerManagementOpsSessionHandle,
    hooks: Pick<ManagementOpsAttachHooks, "onRoutesEnvelope" | "onAuthRevoked">,
  ) => void;
  readonly pumpSubscriptionsWork: () => void;
  readonly pumpRoutesWork: () => void;
  readonly close: () => Promise<void>;
}

export function createWebManagementOpsExecutor(
  options: WebManagementOpsExecutorOptions,
): WebManagementOpsExecutor {
  const endpointCheck = validateRemoteManagementEndpoint(options.endpoint);
  if (!endpointCheck.ok) throw new SanitizedManagementRpcError("invalid_argument", false);
  const managementToken = options.managementToken.trim();
  if (managementToken.length === 0) throw new SanitizedManagementRpcError("unauthenticated", false);
  const bearerToken = (options.bearerToken ?? managementToken).trim();
  const baseUrl = endpointCheck.baseUrl;
  const fetchFn: typeof fetch = options.fetchImpl ?? globalThis.fetch.bind(globalThis);

  let closing = false;
  let closingPromise: Promise<void> | null = null;
  let authRevokedNotified = false;
  let boundNodeId = (options.nodeId ?? "").trim();

  let subSession: WorkerManagementOpsSessionHandle | null = null;
  let subHooks: Pick<ManagementOpsAttachHooks, "onSubscriptionsEnvelope" | "onAuthRevoked"> | null = null;
  let routesSession: WorkerManagementOpsSessionHandle | null = null;
  let routesHooks: Pick<ManagementOpsAttachHooks, "onRoutesEnvelope" | "onAuthRevoked"> | null = null;
  let portableHandle: WorkerPortableManagementHandle | null = null;
  let portableHooks: PortableManagementAttachHooks | null = null;

  const activeStreams = new Set<WorkerAsyncStream<unknown>>();
  const inFlightClaims = new Set<Promise<unknown>>();
  const inFlightTasks = new Set<Promise<unknown>>();
  const activeControllers = new Map<string, AbortController>();
  const pumpStates = new Map<string, { running: boolean; pending: boolean }>();

  const toBigIntTaskId = (id: number | string | bigint): bigint => (typeof id === "bigint" ? id : BigInt(id));
  const track = <T>(set: Set<Promise<unknown>>, p: Promise<T>): Promise<T> => {
    set.add(p);
    void p.finally(() => set.delete(p));
    return p;
  };

  function notifyAuthRevoked(code: "unauthenticated" | "permission_denied"): void {
    if (authRevokedNotified || closing) return;
    authRevokedNotified = true;
    const err = sanitizeManagementUiError(code, false);
    subHooks?.onAuthRevoked(err);
    routesHooks?.onAuthRevoked(err);
    portableHooks?.onAuthRevoked(err);
  }

  async function callUnary(rpcMethod: string, payload: unknown, controller: AbortController): Promise<unknown> {
    if (closing || controller.signal.aborted) throw new SanitizedManagementRpcError("cancelled", false);
    const headers: Record<string, string> = {
      "Content-Type": "application/json",
      Accept: "application/json",
      "Connect-Protocol-Version": "1",
      [MANAGEMENT_HEADER_NAME]: managementToken,
      ...(bearerToken ? { Authorization: `Bearer ${bearerToken}` } : {}),
    };
    let response: Response;
    try {
      response = await fetchFn(`${baseUrl}${MANAGEMENT_SERVICE_PREFIX}/${rpcMethod}`, {
        method: "POST",
        mode: "cors",
        headers,
        body: JSON.stringify(payload),
        credentials: "omit",
        redirect: "error",
        cache: "no-store",
        referrerPolicy: "no-referrer",
        signal: controller.signal,
      });
    } catch (error) {
      if (controller.signal.aborted || closing) throw new SanitizedManagementRpcError("cancelled", false);
      if (error instanceof DOMException && error.name === "TimeoutError") {
        throw new SanitizedManagementRpcError("deadline_exceeded", true);
      }
      throw new SanitizedManagementRpcError("unavailable", true);
    }
    if (response.redirected || response.type === "opaqueredirect") {
      throw new SanitizedManagementRpcError("permission_denied", false);
    }
    if (!response.ok) {
      let connectCode: string | null = null;
      try {
        const body = (await response.json()) as unknown;
        if (isObject(body)) connectCode = optStr(getField(body, "code"));
      } catch {}
      throw new SanitizedManagementRpcError(mapConnectStatusToCode(connectCode, response.status));
    }
    try {
      const text = await response.text();
      return text.trim().length === 0 ? {} : (JSON.parse(text) as unknown);
    } catch {
      throw new SanitizedManagementRpcError("internal", false);
    }
  }

  // -------------------------------------------------------------------------
  // Pure ConnectRPC Work Translators (shared by TransportCallback & HostClaim)
  // -------------------------------------------------------------------------

  async function runSubscriptionRpc(work: ClaimedSubscriptionWork, ctrl: AbortController): Promise<{
    readonly reply: Record<string, unknown>;
    readonly fallbackFailed?: Record<string, unknown>;
  }> {
    switch (work.kind) {
      case "list_provider_groups": {
        const resp = await callUnary("ListSubscriptionProviderGroups", { workspaceId: work.workspace_id }, ctrl);
        const obj = isObject(resp) ? resp : {};
        const rawGroups = getField(obj, "groups");
        const groups = Array.isArray(rawGroups)
          ? rawGroups.map(mapWireProviderGroup).filter((g): g is ProviderGroupState => g !== null)
          : [];
        const respNodeId = optStr(getField(obj, "nodeId", "node_id"));
        const mismatchFailed = {
          kind: "failed",
          provider_id: null,
          error: sanitizeManagementUiError("permission_denied", false),
        };
        if (respNodeId && boundNodeId && respNodeId.trim() !== boundNodeId) {
          return { reply: mismatchFailed };
        }
        return {
          reply: { kind: "provider_groups_loaded", ...(respNodeId ? { node_id: respNodeId } : {}), groups },
          fallbackFailed: mismatchFailed,
        };
      }
      case "list_group_subscriptions": {
        const resp = await callUnary(
          "ListSubscriptions",
          { workspaceId: work.workspace_id, after: work.after, limit: work.limit, includeSummary: true, provider: work.provider_id },
          ctrl,
        );
        const obj = isObject(resp) ? resp : {};
        const entries = Array.isArray(getField(obj, "entries"))
          ? (getField(obj, "entries") as unknown[]).map(mapWireSubscriptionEntryToRow)
          : [];
        return {
          reply: {
            kind: "group_page_loaded",
            provider_id: work.provider_id,
            entries,
            next_cursor: optStr(getField(obj, "next")),
            append: work.after.length > 0,
          },
        };
      }
      case "ensure_subscription": {
        const resp = await callUnary(
          "EnsureSubscription",
          { commandId: work.command_id, workspaceId: work.workspace_id, draftJson: utf8ToBase64(JSON.stringify(work.draft)) },
          ctrl,
        );
        return { reply: { kind: "subscription_upserted", entry: mapWireSubscriptionEntryToRow(resp) } };
      }
      case "update_subscription": {
        const resp = await callUnary(
          "UpdateSubscription",
          {
            commandId: work.command_id,
            key: { workspaceId: work.workspace_id, itemId: work.subscription_id },
            configJson: utf8ToBase64(JSON.stringify(work.config)),
            expectedRevision: String(work.expected_revision),
          },
          ctrl,
        );
        return { reply: { kind: "subscription_upserted", entry: mapWireSubscriptionEntryToRow(resp) } };
      }
      case "set_subscription_enabled": {
        const resp = await callUnary(
          "SetSubscriptionEnabled",
          {
            commandId: work.command_id,
            key: { workspaceId: work.workspace_id, itemId: work.subscription_id },
            enabled: work.enabled,
            clearCredentialPause: work.clear_credential_pause,
          },
          ctrl,
        );
        return { reply: { kind: "subscription_upserted", entry: mapWireSubscriptionEntryToRow(resp) } };
      }
      case "run_subscription_now": {
        const resp = await callUnary(
          "RunSubscriptionNow",
          {
            commandId: work.request_id,
            key: { workspaceId: work.workspace_id, itemId: work.subscription_id },
            expectedRevision: String(work.expected_revision),
            defer: work.defer,
            query: work.query,
            cancel: work.cancel,
          },
          ctrl,
        );
        return { reply: { kind: "run_now_receipt", subscription_id: work.subscription_id, state: mapWireRunNowReceipt(resp) } };
      }
      case "preview_paid_sync": {
        const wireRoute = routeChoiceToWire(work.route);
        const resp = await callUnary(
          "PreviewPaidSubscriptions",
          { workspaceId: work.workspace_id, provider: work.provider_id, accountId: work.account_id, ...(wireRoute ? { route: wireRoute } : {}) },
          ctrl,
        );
        return { reply: { kind: "paid_sync_preview_loaded", preview: mapWirePaidPreview(resp) } };
      }
      case "apply_paid_sync": {
        const resp = await callUnary(
          "ApplyPaidSubscriptionSync",
          {
            commandId: work.command_id, previewId: work.preview_id, nodeId: work.node_id, workspaceId: work.workspace_id,
            provider: work.provider, accountId: work.account_id, batchId: work.batch_id,
            ruleVersion: String(work.rule_version), pauseMissing: work.pause_missing, expectComplete: work.expect_complete,
          },
          ctrl,
        );
        return { reply: { kind: "paid_sync_applied", receipt: mapWirePaidReceipt(resp) } };
      }
      case "list_subscription_runs": {
        const resp = await callUnary(
          "ListSubscriptionRuns",
          { key: { workspaceId: work.workspace_id, itemId: work.subscription_id }, after: "", limit: 32, newestFirst: true },
          ctrl,
        );
        const rawRuns = isObject(resp) ? getField(resp, "runs") : null;
        const runs = Array.isArray(rawRuns)
          ? rawRuns.map(mapWireLastRun).filter((r): r is SettledRunSummary => r !== null).map((r) => ({ ...r, projection_quarantined: 0 }))
          : [];
        return { reply: { kind: "subscription_runs_loaded", subscription_id: work.subscription_id, runs } };
      }
      case "refresh_subscription_stats": {
        const listResp = await callUnary(
          "ListSubscriptions",
          { workspaceId: work.workspace_id, provider: work.provider_id, after: "", limit: 128, includeSummary: true },
          ctrl,
        );
        const entries = isObject(listResp) && Array.isArray(getField(listResp, "entries")) ? (getField(listResp, "entries") as unknown[]) : [];
        let matched: SubscriptionRowState | null = null;
        for (const rawEntry of entries) {
          const row = mapWireSubscriptionEntryToRow(rawEntry);
          if (row.subscription_id === work.subscription_id) { matched = row; break; }
        }
        let runs: SettledRunSummary[] = [];
        try {
          const histResp = await callUnary(
            "ListSubscriptionRuns",
            { key: { workspaceId: work.workspace_id, itemId: work.subscription_id }, after: "", limit: 32, newestFirst: true },
            ctrl,
          );
          const rawRuns = isObject(histResp) ? getField(histResp, "runs") : null;
          if (Array.isArray(rawRuns)) runs = rawRuns.map(mapWireLastRun).filter((r): r is SettledRunSummary => r !== null);
        } catch {}
        return {
          reply: {
            kind: "subscription_stats_refreshed",
            subscription_id: work.subscription_id,
            ...(matched
              ? {
                  revision: matched.revision,
                  draft: matched.draft,
                  ...(matched.next_check_at_ms !== undefined ? { next_check_at_ms: matched.next_check_at_ms } : {}),
                  ...(matched.blocked_reason !== undefined ? { blocked_reason: matched.blocked_reason } : {}),
                  ...(matched.last_settled_run !== undefined ? { last_settled_run: matched.last_settled_run } : {}),
                  settled_quarantine_count: matched.settled_quarantine_count,
                  ...(matched.active_run_command_id !== undefined ? { active_run_command_id: matched.active_run_command_id } : {}),
                }
              : { settled_quarantine_count: 0 }),
            run_history: runs,
          },
        };
      }
    }
  }

  function buildSubscriptionErrorReply(work: ClaimedSubscriptionWork, uiError: UiError): Record<string, unknown> {
    if (work.kind === "run_subscription_now") {
      return uiError.code === "outcome_unknown" || uiError.code === "deadline_exceeded"
        ? { kind: "run_now_unknown", subscription_id: work.subscription_id, request_id: work.request_id }
        : { kind: "run_now_failed", subscription_id: work.subscription_id, request_id: work.request_id, error: uiError };
    }
    if (work.kind === "apply_paid_sync") {
      return { kind: "paid_sync_apply_failed", command_id: work.command_id, provider_id: work.provider, error: uiError };
    }
    const providerId =
      work.kind === "list_group_subscriptions" || work.kind === "preview_paid_sync" || work.kind === "refresh_subscription_stats"
        ? work.provider_id
        : work.kind === "ensure_subscription"
          ? work.draft.source_provider
          : null;
    return { kind: "failed", provider_id: providerId, error: uiError };
  }

  async function runRouteRpc(work: ClaimedRouteWork, ctrl: AbortController): Promise<Record<string, unknown>> {
    switch (work.kind) {
      case "list_routes": {
        const resp = await callUnary("ListRoutes", {}, ctrl);
        const catalog = mapWireRouteListToCatalog(resp);
        const wsId = work.workspace_id || options.workspaceId;
        let providerOverrides: Record<string, RouteChoiceValue> | undefined;
        let frozenActiveRoutes: Record<string, RouteChoiceValue> | undefined;
        if (wsId) {
          try {
            const recResp = await callUnary("List", { kind: "subscription-provider-route", workspaceId: wsId, limit: 128 }, ctrl);
            if (isObject(recResp) && Array.isArray(recResp.records)) {
              const map: Record<string, RouteChoiceValue> = {};
              for (const rec of recResp.records) {
                if (!isObject(rec)) continue;
                const val = getField(rec, "subscriptionProviderRoute", "subscription_provider_route");
                if (!isObject(val) || val.inherit === true) continue;
                const prov = optStr(getField(val, "provider"));
                const choice = routeChoiceFromWire(getField(val, "route"));
                if (prov && choice.kind !== "inherit") map[prov] = choice;
              }
              providerOverrides = map;
            }
          } catch {}
          try {
            const subResp = await callUnary("ListSubscriptions", { workspaceId: wsId, limit: 128, includeSummary: true }, ctrl);
            if (isObject(subResp) && Array.isArray(subResp.entries)) {
              const map: Record<string, RouteChoiceValue> = {};
              for (const rawEntry of subResp.entries) {
                if (!isObject(rawEntry)) continue;
                const rtObj = isObject(rawEntry.runtime) ? rawEntry.runtime : null;
                const runId = optStr(getField(rawEntry, "activeRunCommandId", "active_run_command_id")) ?? optStr(getField(rtObj, "activeCommandId", "active_command_id"));
                const choiceRaw = getField(rawEntry, "activeRouteChoice", "active_route_choice");
                if (runId && isObject(choiceRaw)) map[runId] = routeChoiceFromWire(choiceRaw);
              }
              frozenActiveRoutes = map;
            }
          } catch {}
        }
        return {
          kind: "routes_loaded",
          catalog,
          ...(providerOverrides !== undefined ? { provider_overrides: providerOverrides } : {}),
          ...(frozenActiveRoutes !== undefined ? { frozen_active_routes: frozenActiveRoutes } : {}),
        };
      }
      case "persist_provider_route_override": {
        const wsId = work.workspace_id || options.workspaceId;
        let recordId = generateUuidV7();
        let expectedRevision = 0;
        try {
          const existing = await callUnary(
            "LookupRemote",
            { kind: "subscription-provider-route", provider: work.provider_id, workspaceId: wsId, remoteId: work.provider_id },
            ctrl,
          );
          if (isObject(existing)) {
            expectedRevision = safeInt(getField(existing, "revision"));
            const val = getField(existing, "subscriptionProviderRoute", "subscription_provider_route");
            if (isObject(val)) recordId = optStr(getField(val, "id")) ?? recordId;
          }
        } catch (err) {
          if (!(err instanceof SanitizedManagementRpcError && err.uiError.code === "not_found")) throw err;
        }
        const effectiveRoute = work.route && work.route.kind !== "inherit" ? work.route : null;
        const wireRoute = effectiveRoute ? routeChoiceToWire(effectiveRoute) : undefined;
        const receipt = await callUnary(
          "Mutate",
          {
            commandId: generateUuidV7(),
            expectedRevision: String(expectedRevision),
            record: {
              revision: String(expectedRevision),
              subscriptionProviderRoute: {
                id: recordId, workspaceId: wsId, provider: work.provider_id,
                inherit: effectiveRoute === null,
                ...(wireRoute ? { route: wireRoute } : {}),
              },
            },
          },
          ctrl,
        );
        let confirmedRoute: RouteChoiceValue | null = effectiveRoute;
        if (isObject(receipt) && isObject(receipt.record)) {
          const val = getField(receipt.record, "subscriptionProviderRoute", "subscription_provider_route");
          if (isObject(val)) confirmedRoute = val.inherit === true ? null : routeChoiceFromWire(getField(val, "route"));
        }
        return {
          kind: "provider_route_override_persisted",
          provider_id: work.provider_id,
          ...(confirmedRoute !== null ? { route: confirmedRoute } : {}),
        };
      }
      case "subscribe_feed": {
        const wireRoute = routeChoiceToWire(work.fetch_route);
        await callUnary(
          "SubscribeRoutes",
          { subscriptionId: work.subscription_id, url: work.url, firstPort: work.first_port, ...(wireRoute ? { route: wireRoute } : {}) },
          ctrl,
        );
        return { kind: "mutation_succeeded", subscription_id: work.subscription_id };
      }
      case "import_feed": {
        await callUnary(
          "ImportRoutes",
          { subscriptionId: work.subscription_id, url: work.url, content: bytesToBase64(Uint8Array.from(work.content)), firstPort: work.first_port },
          ctrl,
        );
        return { kind: "mutation_succeeded", subscription_id: work.subscription_id };
      }
      case "refresh_feed": {
        const wireRoute = routeChoiceToWire(work.fetch_route);
        await callUnary("RefreshRoutes", { subscriptionId: work.subscription_id, ...(wireRoute ? { route: wireRoute } : {}) }, ctrl);
        return { kind: "mutation_succeeded", subscription_id: work.subscription_id };
      }
      case "enable_node":
        await callUnary("EnableRoute", { nodeId: work.route_node_id, enabled: work.enabled }, ctrl);
        return { kind: "mutation_succeeded", subscription_id: null };
      case "put_pool":
        await callUnary("PutRoutePool", { id: work.pool.id, nodeIds: [...work.pool.node_ids], selectedNode: work.pool.selected_node }, ctrl);
        return { kind: "mutation_succeeded", subscription_id: null };
    }
  }

  function buildRouteErrorReply(work: ClaimedRouteWork, uiError: UiError): Record<string, unknown> {
    const subscriptionId =
      work.kind === "subscribe_feed" || work.kind === "import_feed" || work.kind === "refresh_feed"
        ? work.subscription_id
        : null;
    return { kind: "failed", subscription_id: subscriptionId, error: uiError };
  }

  // -------------------------------------------------------------------------
  // Wave 3A `UiManagementTransportCallback` ("web_worker_bridge")
  // -------------------------------------------------------------------------

  function createTransportCallback(): WebUiManagementTransportCallback {
    return {
      transportKind: () => "web_worker_bridge",
      async executeJson(requestJson, cancellation) {
        const ctrl = new AbortController();
        const key = `transport:${generateUuidV7()}`;
        activeControllers.set(key, ctrl);
        const stopObs = new AbortController();
        const obs = cancellation?.cancelled
          ? cancellation.cancelled({ signal: stopObs.signal }).then(() => ctrl.abort(), () => {})
          : Promise.resolve();
        try {
          if (closing || cancellation?.isCancelled?.()) {
            ctrl.abort();
            throw new SanitizedManagementRpcError("cancelled", false);
          }
          const req = JSON.parse(requestJson) as {
            readonly domain: "subscription" | "route" | "activity";
            readonly work: unknown;
          };
          if (req.domain === "subscription") {
            const work = req.work as ClaimedSubscriptionWork;
            try {
              const { reply } = await runSubscriptionRpc(work, ctrl);
              return JSON.stringify({ domain: "subscription", reply });
            } catch (error) {
              const uiError = error instanceof SanitizedManagementRpcError ? error.uiError : sanitizeManagementUiError("unavailable", true);
              if (uiError.code === "unauthenticated" || uiError.code === "permission_denied") notifyAuthRevoked(uiError.code);
              return JSON.stringify({ domain: "subscription", reply: buildSubscriptionErrorReply(work, uiError) });
            }
          }
          if (req.domain === "route") {
            const work = req.work as ClaimedRouteWork;
            try {
              const reply = await runRouteRpc(work, ctrl);
              return JSON.stringify({ domain: "route", reply });
            } catch (error) {
              const uiError = error instanceof SanitizedManagementRpcError ? error.uiError : sanitizeManagementUiError("unavailable", true);
              if (uiError.code === "unauthenticated" || uiError.code === "permission_denied") notifyAuthRevoked(uiError.code);
              return JSON.stringify({ domain: "route", reply: buildRouteErrorReply(work, uiError) });
            }
          }
          throw new SanitizedManagementRpcError("unsupported", false);
        } finally {
          stopObs.abort();
          await obs;
          if (activeControllers.get(key) === ctrl) activeControllers.delete(key);
        }
      },
    };
  }

  // -------------------------------------------------------------------------
  // Unified Claim & Execution Helpers (Portable R3 + Legacy Session Handles)
  // -------------------------------------------------------------------------

  async function ackCancelLegacy(
    session: WorkerManagementOpsSessionHandle,
    taskId: bigint,
    onEnvelope: ((env: WorkerSnapshotEnvelope) => void) | undefined,
  ): Promise<void> {
    try {
      const env = await session.acknowledgeTaskCancelled(taskId);
      if (!closing) onEnvelope?.(env);
    } catch {}
  }

  async function completeLegacy(
    session: WorkerManagementOpsSessionHandle,
    taskId: bigint,
    reply: unknown,
    onEnvelope: ((env: WorkerSnapshotEnvelope) => void) | undefined,
    fallbackFailed?: unknown,
  ): Promise<void> {
    try {
      const env = await session.completeWorkJson(taskId, JSON.stringify(reply));
      if (!closing) onEnvelope?.(env);
      return;
    } catch {
      if (closing) return;
      if (fallbackFailed !== undefined) {
        try {
          const env = await session.completeWorkJson(taskId, JSON.stringify(fallbackFailed));
          if (!closing) onEnvelope?.(env);
          return;
        } catch {}
      }
      await ackCancelLegacy(session, taskId, onEnvelope);
    }
  }

  function executeWorkItem<W extends ClaimedSubscriptionWork | ClaimedRouteWork>(
    domain: "subscriptions" | "routes",
    ctrlKey: string,
    work: W,
    isStillActive: () => boolean,
    onComplete: (reply: Record<string, unknown>, fallbackFailed?: Record<string, unknown>) => Promise<void>,
    onCancel: () => Promise<void>,
  ): Promise<void> {
    return (async () => {
      if (closing || !isStillActive()) {
        await onCancel();
        return;
      }
      const ctrl = new AbortController();
      activeControllers.set(ctrlKey, ctrl);
      try {
        if (domain === "subscriptions") {
          const { reply, fallbackFailed } = await runSubscriptionRpc(work as ClaimedSubscriptionWork, ctrl);
          if (closing || ctrl.signal.aborted || !isStillActive()) { await onCancel(); return; }
          await onComplete(reply, fallbackFailed);
        } else {
          const reply = await runRouteRpc(work as ClaimedRouteWork, ctrl);
          if (closing || ctrl.signal.aborted || !isStillActive()) { await onCancel(); return; }
          await onComplete(reply);
        }
      } catch (error) {
        if (closing || ctrl.signal.aborted || !isStillActive()) { await onCancel(); return; }
        const uiError = error instanceof SanitizedManagementRpcError ? error.uiError : sanitizeManagementUiError("unavailable", true);
        if (uiError.code === "unauthenticated" || uiError.code === "permission_denied") notifyAuthRevoked(uiError.code);
        const reply =
          domain === "subscriptions"
            ? buildSubscriptionErrorReply(work as ClaimedSubscriptionWork, uiError)
            : buildRouteErrorReply(work as ClaimedRouteWork, uiError);
        await onComplete(reply);
      } finally {
        if (activeControllers.get(ctrlKey) === ctrl) activeControllers.delete(ctrlKey);
      }
    })();
  }

  function pumpDomain(
    pumpKey: string,
    isStillActive: () => boolean,
    claimFn: () => Promise<string> | string,
    spawnDirective: (d: ClaimedDirective<unknown>) => void,
    cancelBatch: (ids: bigint[]) => Promise<void>,
  ): void {
    if (closing || !isStillActive()) return;
    let st = pumpStates.get(pumpKey);
    if (!st) { st = { running: false, pending: false }; pumpStates.set(pumpKey, st); }
    if (st.running) { st.pending = true; return; }
    st.running = true;
    const state = st;

    const claim = (async () => {
      try {
        do {
          state.pending = false;
          if (closing || !isStillActive()) break;
          const raw = await claimFn();
          let directives: ClaimedDirective<unknown>[];
          try {
            const parsed = JSON.parse(raw) as unknown;
            directives = Array.isArray(parsed) ? (parsed as ClaimedDirective<unknown>[]) : [];
          } catch {
            continue;
          }
          if (directives.length === 0) continue;
          if (closing || !isStillActive()) {
            await cancelBatch(directives.map((d) => toBigIntTaskId(d.task_id)));
            break;
          }
          for (const d of directives) spawnDirective(d);
        } while (state.pending && !closing && isStillActive());
      } catch {
        // Ignore claim error on closed session
      } finally {
        state.running = false;
        state.pending = false;
      }
    })();
    void track(inFlightClaims, claim);
  }

  function pumpPortableWork(domain: PortableManagementDomain): void {
    const handle = portableHandle;
    if (!handle?.claimReadyJson || !handle.completeWorkJson || domain === "activity") return;
    const claimReady = handle.claimReadyJson.bind(handle);
    const completeWork = handle.completeWorkJson.bind(handle);
    const ackCancel = handle.acknowledgeCancelledBatch?.bind(handle);
    pumpDomain(
      `portable:${domain}`,
      () => portableHandle === handle,
      () => claimReady(domain),
      (d) => {
        const tid = toBigIntTaskId(d.task_id);
        void track(
          inFlightTasks,
          executeWorkItem(
            domain,
            `portable:${domain}:${String(d.task_id)}`,
            d.work as ClaimedSubscriptionWork | ClaimedRouteWork,
            () => portableHandle === handle,
            async (reply, fallbackFailed) => {
              try {
                const snapJson = await completeWork(domain, tid, JSON.stringify(reply));
                if (!closing && portableHandle === handle) portableHooks?.onSnapshotJson(snapJson);
              } catch {
                if (closing || portableHandle !== handle) return;
                if (fallbackFailed) {
                  try {
                    const snapJson = await completeWork(domain, tid, JSON.stringify(fallbackFailed));
                    if (!closing) portableHooks?.onSnapshotJson(snapJson);
                    return;
                  } catch {}
                }
                await Promise.resolve(ackCancel?.(domain, [tid])).catch(() => {});
              }
            },
            async () => { await Promise.resolve(ackCancel?.(domain, [tid])).catch(() => {}); },
          ),
        );
      },
      async (ids) => {
        if (ids.length > 0 && ackCancel) await Promise.resolve(ackCancel(domain, ids)).catch(() => {});
      },
    );
  }

  function attachPortableManagement(
    handle: WorkerPortableManagementHandle,
    hooks: PortableManagementAttachHooks,
  ): void {
    if (closing) return;
    portableHandle = handle;
    portableHooks = hooks;

    // P0-2: Subscribe to `handle.statesJson()` for ALL transport kinds (`web_worker_bridge`
    // AND `host_claim`) so async transport completions and live progress streams publish
    // continuously to subscriptions, routes, and activity UI domains, and are deterministically
    // cancelled + awaited during `close()` BEFORE `handle.close()`.
    if (typeof handle.statesJson === "function") {
      try {
        const statesStream = handle.statesJson();
        activeStreams.add(statesStream);
        void track(
          inFlightTasks,
          (async () => {
            try {
              for await (const rawSnap of statesStream) {
                if (closing || portableHandle !== handle) break;
                if (typeof rawSnap === "string") {
                  portableHooks?.onSnapshotJson(rawSnap);
                }
              }
            } catch {
            } finally {
              activeStreams.delete(statesStream);
            }
          })(),
        );
      } catch {
        // Ignore if mock does not support statesJson()
      }
    }

    if (handle.transportKind() !== "host_claim" || !handle.pendingUpdatesJson) return;
    for (const domain of ["subscriptions", "routes"] as const) {
      const stream = handle.pendingUpdatesJson(domain);
      activeStreams.add(stream);
      void track(
        inFlightTasks,
        (async () => {
          try {
            for await (const raw of stream) {
              if (closing || portableHandle !== handle) break;
              const ev = JSON.parse(raw) as { kind?: string; events?: Array<{ event?: string; meta?: { status?: string; task?: { task_id?: number | string } } }> };
              if (ev.kind === "delivery_gap") { pumpPortableWork(domain); continue; }
              if (ev.kind !== "update" || !Array.isArray(ev.events)) continue;
              let hasQueued = false;
              const cancelledIds: bigint[] = [];
              for (const item of ev.events) {
                if (item.meta?.status === "queued") hasQueued = true;
                if (item.meta?.status === "cancel_requested" && item.meta.task?.task_id !== undefined) {
                  const k = `portable:${domain}:${String(item.meta.task.task_id)}`;
                  activeControllers.get(k)?.abort();
                  activeControllers.delete(k);
                  cancelledIds.push(toBigIntTaskId(item.meta.task.task_id));
                }
              }
              if (cancelledIds.length > 0) {
                await Promise.resolve(handle.acknowledgeCancelledBatch?.(domain, cancelledIds)).catch(() => {});
              }
              if (hasQueued) pumpPortableWork(domain);
            }
          } catch {
          } finally {
            activeStreams.delete(stream);
          }
        })(),
      );
      pumpPortableWork(domain);
    }
  }

  function attachLegacyDomain(
    domain: "subscriptions" | "routes",
    session: WorkerManagementOpsSessionHandle,
    onEnvelope: () => ((env: WorkerSnapshotEnvelope) => void) | undefined,
  ): void {
    if (typeof session.facts !== "function") return;
    const stream = session.facts();
    activeStreams.add(stream);
    void track(
      inFlightTasks,
      (async () => {
        try {
          for await (const fact of stream) {
            if (fact.kind !== "work.cancel_task") continue;
            let parsed: { task_id?: number | string } | null = null;
            try { parsed = JSON.parse(fact.json) as { task_id?: number | string }; } catch { continue; }
            if (parsed?.task_id === undefined) continue;
            const k = `${domain}:${String(parsed.task_id)}`;
            activeControllers.get(k)?.abort();
            activeControllers.delete(k);
            void track(inFlightTasks, ackCancelLegacy(session, toBigIntTaskId(parsed.task_id), onEnvelope()));
          }
        } catch {
        } finally {
          activeStreams.delete(stream);
        }
      })(),
    );
  }

  function pumpLegacyDomain(domain: "subscriptions" | "routes"): void {
    const session = domain === "subscriptions" ? subSession : routesSession;
    if (!session) return;
    const getEnv = () => (domain === "subscriptions" ? subHooks?.onSubscriptionsEnvelope : routesHooks?.onRoutesEnvelope);
    const isActive = () => (domain === "subscriptions" ? subSession === session : routesSession === session);
    pumpDomain(
      domain,
      isActive,
      () => session.takePendingWorkJson(),
      (d) => {
        const tid = toBigIntTaskId(d.task_id);
        void track(
          inFlightTasks,
          executeWorkItem(
            domain,
            `${domain}:${String(d.task_id)}`,
            d.work as ClaimedSubscriptionWork | ClaimedRouteWork,
            isActive,
            (reply, fb) => completeLegacy(session, tid, reply, getEnv(), fb),
            () => ackCancelLegacy(session, tid, getEnv()),
          ),
        );
      },
      async (ids) => {
        await Promise.allSettled(ids.map((id) => ackCancelLegacy(session, id, getEnv())));
      },
    );
  }

  function close(): Promise<void> {
    if (closingPromise) return closingPromise;
    closing = true;
    closingPromise = (async () => {
      try { portableHandle?.revokeAuthorization(); } catch {}
      const beginClosers: Promise<unknown>[] = [];
      if (subSession?.beginClose) beginClosers.push(subSession.beginClose().catch(() => {}));
      if (routesSession?.beginClose) beginClosers.push(routesSession.beginClose().catch(() => {}));
      if (beginClosers.length > 0) await Promise.allSettled(beginClosers);
      for (const ctrl of Array.from(activeControllers.values())) ctrl.abort();
      for (const stream of Array.from(activeStreams)) {
        try { await stream.cancel?.(); } catch {}
      }
      while (inFlightClaims.size > 0 || inFlightTasks.size > 0) {
        await Promise.allSettled([...inFlightClaims, ...inFlightTasks]);
      }
      activeControllers.clear();
      activeStreams.clear();
      subSession = null;
      subHooks = null;
      routesSession = null;
      routesHooks = null;
      portableHandle = null;
      portableHooks = null;
    })();
    return closingPromise;
  }

  async function probeNodeIdentity(): Promise<
    { readonly ok: true; readonly nodeId: string | null } | { readonly ok: false; readonly error: UiError }
  > {
    if (closing) return { ok: false, error: sanitizeManagementUiError("closed", false) };
    const ctrl = new AbortController();
    const key = `probe:${Date.now()}`;
    activeControllers.set(key, ctrl);
    try {
      const resp = await track(
        inFlightTasks,
        callUnary("ListSubscriptionProviderGroups", { workspaceId: options.workspaceId }, ctrl),
      );
      const nodeId = optStr(getField(isObject(resp) ? resp : {}, "nodeId", "node_id"));
      const trimmed = nodeId ? nodeId.trim() : "";
      if (trimmed) boundNodeId = trimmed;
      return { ok: true, nodeId: trimmed || null };
    } catch (error) {
      return {
        ok: false,
        error: error instanceof SanitizedManagementRpcError ? error.uiError : sanitizeManagementUiError("unavailable", true),
      };
    } finally {
      if (activeControllers.get(key) === ctrl) activeControllers.delete(key);
    }
  }

  return {
    probeNodeIdentity,
    setBoundNodeId: (nextNodeId) => { boundNodeId = nextNodeId.trim(); },
    createTransportCallback,
    attachPortableManagement,
    pumpPortableWork,
    attachSubscriptions: (session, hooks) => {
      if (closing) return;
      subSession = session;
      subHooks = hooks;
      attachLegacyDomain("subscriptions", session, () => subHooks?.onSubscriptionsEnvelope);
    },
    attachRoutes: (session, hooks) => {
      if (closing) return;
      routesSession = session;
      routesHooks = hooks;
      attachLegacyDomain("routes", session, () => routesHooks?.onRoutesEnvelope);
    },
    pumpSubscriptionsWork: () => pumpLegacyDomain("subscriptions"),
    pumpRoutesWork: () => pumpLegacyDomain("routes"),
    close,
  };
}
