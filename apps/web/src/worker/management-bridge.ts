/**
 * Worker-only ConnectRPC HTTPS transport executor for Rust `TroveUiSubscriptions`
 * and `TroveUiRoutes` (complementing `activity-bridge.ts`).
 *
 * Security & Lifecycle Contract:
 * - Runs STRICTLY inside the Dedicated Web Worker; NEVER touches the browser main thread.
 * - Activates ONLY when paired remote management is explicitly authorized with a validated
 *   HTTPS (or loopback HTTP) endpoint AND a separate non-empty management token.
 * - Claims executable work strictly via `takePendingWorkJson()` inside the Worker ONLY:
 *   write-only `SubscribeFeed` URLs, tokens, and `ImportFeed` payloads NEVER cross
 *   `postMessage` to the main thread in snapshots, facts, OR error messages.
 * - Sanitizes ALL management error messages to allowlisted error codes + fixed static text.
 * - Maps `work.cancel_task` facts to `AbortController.abort()` + `acknowledgeTaskCancelled`,
 *   and strictly awaits every in-flight `takePendingWorkJson()` claim & task during `close()`
 *   so zero network tasks spawn after close begins.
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
import type {
  WorkerAsyncStream,
  WorkerSessionHandle,
  WorkerSnapshotEnvelope,
} from "./runtime.ts";

const MANAGEMENT_SERVICE_PREFIX = "/trove.management.v1.ManagementService";
const MANAGEMENT_HEADER_NAME = "x-trove-management";

// ---------------------------------------------------------------------------
// Endpoint validation & allowlisted error sanitization (zero secret leakage)
// ---------------------------------------------------------------------------

const LOOPBACK_HOSTS: ReadonlySet<string> = new Set([
  "localhost",
  "127.0.0.1",
  "::1",
  "[::1]",
]);

export type EndpointValidationResult =
  | { readonly ok: true; readonly baseUrl: string }
  | { readonly ok: false; readonly reason: string };

/**
 * Validate a remote management endpoint strictly fail-closed:
 * - Must be a syntactically valid URL with zero embedded username/password;
 * - Must use `https:`, OR `http:` strictly when hostname is loopback (`localhost`,
 *   `127.0.0.1`, `[::1]`).
 */
export function validateRemoteManagementEndpoint(rawUrl: string): EndpointValidationResult {
  const trimmed = rawUrl.trim();
  if (trimmed.length === 0) {
    return { ok: false, reason: "Remote management endpoint is empty" };
  }
  let parsed: URL;
  try {
    parsed = new URL(trimmed);
  } catch {
    return { ok: false, reason: "Remote management endpoint is not a valid URL" };
  }
  if (parsed.username.length > 0 || parsed.password.length > 0) {
    return { ok: false, reason: "Remote management endpoint must not contain embedded credentials" };
  }
  const protocol = parsed.protocol.toLowerCase();
  const host = parsed.hostname.toLowerCase();
  if (protocol === "https:") {
    return { ok: true, baseUrl: parsed.toString().replace(/\/+$/, "") };
  }
  if (protocol === "http:" && LOOPBACK_HOSTS.has(host)) {
    return { ok: true, baseUrl: parsed.toString().replace(/\/+$/, "") };
  }
  return {
    ok: false,
    reason: "Remote management endpoint must use HTTPS or loopback HTTP",
  };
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

const VALID_ERROR_CODES: ReadonlySet<string> = new Set(
  Object.keys(SANITIZED_MANAGEMENT_ERROR_MESSAGES),
);

/**
 * Construct a strictly sanitized `UiError` containing ONLY an allowlisted
 * `UiErrorCode` and a fixed static message — NEVER echoing raw feed URLs,
 * tokens, headers, backend exception details, or imported payload bytes!
 */
export function sanitizeManagementUiError(
  code: UiErrorCode,
  retryable = false,
): UiError & { readonly retryable: boolean } {
  const safeCode: UiErrorCode = VALID_ERROR_CODES.has(code) ? code : "internal";
  return {
    code: safeCode,
    message: SANITIZED_MANAGEMENT_ERROR_MESSAGES[safeCode],
    retryable,
  };
}

function mapConnectStatusToCode(connectCode: string | null, httpStatus: number): UiErrorCode {
  switch ((connectCode ?? "").trim().toLowerCase()) {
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

function isRetryableCode(code: UiErrorCode): boolean {
  return (
    code === "unavailable" ||
    code === "deadline_exceeded" ||
    code === "resource_exhausted" ||
    code === "outcome_unknown"
  );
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
// FFI Session Handles for `TroveUiSubscriptions` & `TroveUiRoutes`
// ---------------------------------------------------------------------------

export interface WorkerFactEvent {
  readonly kind: string;
  readonly json: string;
}

export interface WorkerManagementOpsSessionHandle extends WorkerSessionHandle {
  readonly facts?: () => WorkerAsyncStream<WorkerFactEvent>;
  readonly pendingWorkJson?: () => string;
  readonly takePendingWorkJson: () => Promise<string>;
  readonly completeWorkJson: (
    taskId: bigint,
    replyJson: string,
  ) => Promise<WorkerSnapshotEnvelope>;
  readonly acknowledgeTaskCancelled: (taskId: bigint) => Promise<WorkerSnapshotEnvelope>;
  readonly beginClose?: () => Promise<WorkerSnapshotEnvelope>;
}

// ---------------------------------------------------------------------------
// Redacted snapshot projection helpers (Worker -> Main Thread boundary)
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

function sanitizeOptionalUiError(error: UiError | null | undefined): UiError | null {
  if (!error) return null;
  return sanitizeManagementUiError(error.code, Boolean(error.retryable));
}

/**
 * Strip `pending_work` & internal FFI metadata and sanitize `last_error` before
 * posting a `SubscriptionOpsSnapshot` to the main thread.
 */
export function parseAndSanitizeSubscriptionsSnapshot(
  rawJson: string,
): ProjectedSubscriptionsSnapshot {
  const parsed = JSON.parse(rawJson) as Record<string, unknown>;
  const pending = Array.isArray(parsed.pending_work)
    ? (parsed.pending_work as RedactedPendingWorkSummary[])
    : [];
  const hasQueuedWork = pending.some((entry) => entry.state === "queued");
  const canManage = parsed.can_manage === true;
  const rawError = (parsed.last_error as UiError | null | undefined) ?? null;

  const snapshot: SubscriptionOpsSnapshot = {
    node_id: typeof parsed.node_id === "string" ? parsed.node_id : "",
    workspace_id: typeof parsed.workspace_id === "string" ? parsed.workspace_id : "",
    groups: Array.isArray(parsed.groups) ? (parsed.groups as ProviderGroupState[]) : [],
    paid_sync_preview: (parsed.paid_sync_preview as PaidSyncPreviewState | null | undefined) ?? null,
    last_paid_sync_receipt:
      (parsed.last_paid_sync_receipt as PaidSyncApplyReceiptState | null | undefined) ?? null,
    in_flight_paid_sync_applies: Array.isArray(parsed.in_flight_paid_sync_applies)
      ? (parsed.in_flight_paid_sync_applies as string[])
      : [],
    loading_groups: parsed.loading_groups === true,
    last_error: sanitizeOptionalUiError(rawError),
    closed: parsed.closed === true,
  };
  return { snapshot, canManage, hasQueuedWork };
}

/**
 * Strip `pending_work` & internal FFI metadata and sanitize `last_error` &
 * per-subscription error strings so write-only SubscribeFeed URLs, tokens, and
 * ImportFeed contents NEVER cross `postMessage` to the main thread!
 */
export function parseAndSanitizeRoutesSnapshot(rawJson: string): ProjectedRoutesSnapshot {
  const parsed = JSON.parse(rawJson) as Record<string, unknown>;
  const pending = Array.isArray(parsed.pending_work)
    ? (parsed.pending_work as RedactedPendingWorkSummary[])
    : [];
  const hasQueuedWork = pending.some((entry) => entry.state === "queued");
  const canManage = parsed.can_manage === true;
  const rawCatalog = (parsed.catalog as RouteCatalogSnapshot | undefined) ?? {
    generation: 0,
    direct_enabled: false,
    active_leases: 0,
    queued_leases: 0,
    closed: true,
    candidate_pending: false,
    failure: null,
    subscriptions: [],
    nodes: [],
    pools: [],
  };

  const sanitizedSubscriptions: RouteSubscriptionDisplay[] = (rawCatalog.subscriptions ?? []).map(
    (sub) => ({
      ...sub,
      masked_label: `subscription:${sub.subscription_id} (url hidden)`,
      last_error: sub.last_error ? SANITIZED_MANAGEMENT_ERROR_MESSAGES.internal : null,
    }),
  );

  const rawError = (parsed.last_error as UiError | null | undefined) ?? null;

  const snapshot: RouteOpsSnapshot = {
    node_id: typeof parsed.node_id === "string" ? parsed.node_id : "",
    catalog: {
      ...rawCatalog,
      failure: rawCatalog.failure ? SANITIZED_MANAGEMENT_ERROR_MESSAGES.unavailable : null,
      subscriptions: sanitizedSubscriptions,
    },
    provider_overrides:
      (parsed.provider_overrides as Readonly<Record<string, RouteChoiceValue>> | undefined) ?? {},
    frozen_run_routes:
      (parsed.frozen_run_routes as Readonly<Record<string, RouteChoiceValue>> | undefined) ?? {},
    frozen_active_routes:
      (parsed.frozen_active_routes as Readonly<Record<string, RouteChoiceValue>> | undefined) ??
      (parsed.frozen_run_routes as Readonly<Record<string, RouteChoiceValue>> | undefined) ??
      {},
    refreshing_subscriptions: Array.isArray(parsed.refreshing_subscriptions)
      ? (parsed.refreshing_subscriptions as string[])
      : [],
    loading: parsed.loading === true,
    last_error: sanitizeOptionalUiError(rawError),
    closed: parsed.closed === true,
  };
  return { snapshot, canManage, hasQueuedWork };
}

// ---------------------------------------------------------------------------
// Wire work types claimed via `takePendingWorkJson()` inside the Worker ONLY
// ---------------------------------------------------------------------------

type ClaimedSubscriptionWork =
  | { readonly kind: "list_provider_groups"; readonly node_id: string; readonly workspace_id: string }
  | {
      readonly kind: "list_group_subscriptions";
      readonly node_id: string;
      readonly workspace_id: string;
      readonly provider_id: string;
      readonly after: string;
      readonly limit: number;
    }
  | {
      readonly kind: "ensure_subscription";
      readonly command_id: string;
      readonly workspace_id: string;
      readonly draft: SubscriptionDraft;
    }
  | {
      readonly kind: "update_subscription";
      readonly command_id: string;
      readonly workspace_id: string;
      readonly subscription_id: string;
      readonly expected_revision: number;
      readonly config: SubscriptionConfig;
    }
  | {
      readonly kind: "set_subscription_enabled";
      readonly command_id: string;
      readonly workspace_id: string;
      readonly subscription_id: string;
      readonly enabled: boolean;
      readonly clear_credential_pause: boolean;
    }
  | {
      readonly kind: "run_subscription_now";
      readonly request_id: string;
      readonly workspace_id: string;
      readonly subscription_id: string;
      readonly expected_revision: number;
      readonly defer: boolean;
      readonly query: boolean;
      readonly cancel: boolean;
    }
  | {
      readonly kind: "preview_paid_sync";
      readonly workspace_id: string;
      readonly provider_id: string;
      readonly account_id: string;
      readonly route: RouteChoiceValue;
    }
  | {
      readonly kind: "apply_paid_sync";
      readonly command_id: string;
      readonly preview_id: string;
      readonly node_id: string;
      readonly workspace_id: string;
      readonly provider: string;
      readonly account_id: string;
      readonly batch_id: string;
      readonly rule_version: number;
      readonly pause_missing: boolean;
      readonly expect_complete: boolean;
    }
  | {
      readonly kind: "list_subscription_runs";
      readonly workspace_id: string;
      readonly subscription_id: string;
    }
  | {
      readonly kind: "refresh_subscription_stats";
      readonly node_id: string;
      readonly workspace_id: string;
      readonly provider_id: string;
      readonly subscription_id: string;
      readonly target_run_command_id?: string | null;
      readonly attempt?: number;
    };

type ClaimedRouteWork =
  | { readonly kind: "list_routes"; readonly node_id: string; readonly workspace_id?: string }
  | {
      readonly kind: "persist_provider_route_override";
      readonly node_id: string;
      readonly workspace_id?: string;
      readonly provider_id: string;
      readonly route?: RouteChoiceValue | null;
    }
  | {
      readonly kind: "subscribe_feed";
      readonly node_id: string;
      readonly subscription_id: string;
      readonly url: string;
      readonly first_port: number;
      readonly fetch_route: RouteChoiceValue;
    }
  | {
      readonly kind: "import_feed";
      readonly node_id: string;
      readonly subscription_id: string;
      readonly url: string;
      readonly content: readonly number[];
      readonly first_port: number;
    }
  | {
      readonly kind: "refresh_feed";
      readonly node_id: string;
      readonly subscription_id: string;
      readonly fetch_route: RouteChoiceValue;
    }
  | {
      readonly kind: "enable_node";
      readonly node_id: string;
      readonly route_node_id: string;
      readonly enabled: boolean;
    }
  | {
      readonly kind: "put_pool";
      readonly node_id: string;
      readonly pool: RoutePoolDisplay;
    };

interface ClaimedDirective<W> {
  readonly task_id: number | string;
  readonly work: W;
}

// ---------------------------------------------------------------------------
// Proto3 JSON helpers (strict ConnectRPC mapping matching `management.proto`)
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

function parseOptionalString(value: unknown): string | null {
  return typeof value === "string" && value.length > 0 ? value : null;
}

function parseSafeInt(value: unknown, fallback = 0): number {
  if (typeof value === "number" && Number.isFinite(value)) {
    return Math.trunc(value);
  }
  if (typeof value === "string" && value.trim().length > 0) {
    const parsed = Number(value.trim());
    if (Number.isFinite(parsed)) return Math.trunc(parsed);
  }
  return fallback;
}

function parseOptionalSafeInt(value: unknown): number | null {
  if (value === null || value === undefined) return null;
  if (typeof value === "number" && Number.isFinite(value)) return Math.trunc(value);
  if (typeof value === "string" && value.trim().length > 0) {
    const parsed = Number(value.trim());
    if (Number.isFinite(parsed)) return Math.trunc(parsed);
  }
  return null;
}

function bytesToBase64(bytes: Uint8Array): string {
  let binary = "";
  const chunkSize = 0x8000;
  for (let i = 0; i < bytes.length; i += chunkSize) {
    const slice = bytes.subarray(i, Math.min(i + chunkSize, bytes.length));
    binary += String.fromCharCode(...slice);
  }
  return btoa(binary);
}

function utf8ToBase64(text: string): string {
  return bytesToBase64(new TextEncoder().encode(text));
}

function decodeProtoBytesToUtf8(raw: unknown): string {
  if (typeof raw === "string") {
    const trimmed = raw.trim();
    if (trimmed.startsWith("{") || trimmed.startsWith("[")) {
      return trimmed;
    }
    const binary = atob(trimmed);
    const bytes = new Uint8Array(binary.length);
    for (let i = 0; i < binary.length; i += 1) {
      bytes[i] = binary.charCodeAt(i);
    }
    return new TextDecoder().decode(bytes);
  }
  if (Array.isArray(raw)) {
    return new TextDecoder().decode(Uint8Array.from(raw as number[]));
  }
  if (isObject(raw)) {
    return JSON.stringify(raw);
  }
  return "{}";
}

function routeChoiceToWire(choice: RouteChoiceValue): JsonObject | undefined {
  switch (choice.kind) {
    case "inherit":
      return undefined;
    case "local":
      return { local: true };
    case "direct":
      return { direct: true };
    case "node":
      return { node: choice.node_id };
    case "pool":
      return { pool: choice.pool_id };
  }
}

function routeChoiceFromWire(raw: unknown): RouteChoiceValue {
  if (!isObject(raw)) return { kind: "inherit" };
  if (raw.local === true) return { kind: "local" };
  if (raw.direct === true) return { kind: "direct" };
  if (typeof raw.node === "string" && raw.node.length > 0) {
    return { kind: "node", node_id: raw.node };
  }
  if (typeof raw.pool === "string" && raw.pool.length > 0) {
    return { kind: "pool", pool_id: raw.pool };
  }
  return { kind: "inherit" };
}

function parseEffectiveRouteSource(raw: unknown): EffectiveRouteSource {
  if (raw === 2 || raw === "EFFECTIVE_ROUTE_SOURCE_PROVIDER_OVERRIDE" || raw === "provider_override") {
    return "provider_override";
  }
  if (
    raw === 3 ||
    raw === "EFFECTIVE_ROUTE_SOURCE_SUBSCRIPTION_CONFIG" ||
    raw === "subscription_config"
  ) {
    return "subscription_config";
  }
  return "unconfigured";
}

function quarantinedFromSkipCounts(rawSkips: unknown): number {
  if (!Array.isArray(rawSkips)) return 0;
  let total = 0;
  for (const item of rawSkips) {
    if (!isObject(item)) continue;
    const reason = getField(item, "reason");
    if (reason === 8 || reason === "SKIP_REASON_QUARANTINED" || reason === "quarantined") {
      total += parseSafeInt(getField(item, "count"), 0);
    }
  }
  return total;
}

function mapWireLastRun(raw: unknown): SettledRunSummary | null {
  if (!isObject(raw)) return null;
  const commandId = parseOptionalString(getField(raw, "commandId", "command_id"));
  if (!commandId) return null;
  const finishedAt = parseOptionalSafeInt(getField(raw, "finishedAtMs", "finished_at_ms"));
  const diagLabel = parseOptionalString(getField(raw, "diagnosticLabel", "diagnostic_label"));
  return {
    command_id: commandId,
    started_at_ms: parseSafeInt(getField(raw, "startedAtMs", "started_at_ms"), 0),
    ...(finishedAt !== null ? { finished_at_ms: finishedAt } : {}),
    state: parseOptionalString(getField(raw, "state")) ?? "unknown",
    published: parseSafeInt(getField(raw, "published"), 0),
    failed: parseSafeInt(getField(raw, "failed"), 0),
    skipped: parseSafeInt(getField(raw, "skipped"), 0),
    projection_quarantined: parseSafeInt(
      getField(raw, "projectionQuarantined", "projection_quarantined"),
      0,
    ),
    discovery_quarantined_skips: quarantinedFromSkipCounts(
      getField(raw, "skipCounts", "skip_counts"),
    ),
    ...(diagLabel !== null ? { diagnostic_label: diagLabel } : {}),
  };
}

function mapWireProviderGroup(raw: unknown): ProviderGroupState | null {
  if (!isObject(raw)) return null;
  const providerId = parseOptionalString(getField(raw, "provider", "providerId", "provider_id"));
  if (!providerId) return null;

  const capsObj = isObject(getField(raw, "capabilities"))
    ? (getField(raw, "capabilities") as JsonObject)
    : null;
  const rawAccounts = getField(capsObj, "accounts");
  const accounts: ProviderAccountOption[] = Array.isArray(rawAccounts)
    ? rawAccounts.filter(isObject).map((a) => ({
        account_id: parseOptionalString(getField(a, "accountId", "account_id")) ?? "",
        provider: parseOptionalString(getField(a, "provider")) ?? providerId,
        label: parseOptionalString(getField(a, "label")) ?? "",
        enabled: getField(a, "enabled") === true,
        credential_ready: getField(a, "credentialReady", "credential_ready") === true,
      }))
    : [];

  const rawManifest = getField(capsObj, "manifestMetadata", "manifest_metadata");
  let manifestMetadata: unknown = undefined;
  if (rawManifest !== undefined && rawManifest !== null && rawManifest !== "") {
    try {
      manifestMetadata = JSON.parse(decodeProtoBytesToUtf8(rawManifest));
    } catch {
      manifestMetadata = undefined;
    }
  }

  const totalCount = parseSafeInt(
    getField(raw, "subscriptionCount", "subscription_count", "total_subscription_count"),
    0,
  );
  const overrideRaw = getField(raw, "providerRouteOverride", "provider_route_override");
  const unavailableReason = parseOptionalString(
    getField(raw, "unavailableReason", "unavailable_reason"),
  );
  const routeUnavailableReason = parseOptionalString(
    getField(raw, "routeUnavailableReason", "route_unavailable_reason"),
  );

  return {
    provider_id: providerId,
    label: parseOptionalString(getField(raw, "label")) ?? providerId,
    plugin_available: getField(raw, "pluginAvailable", "plugin_available") === true,
    authorized: getField(raw, "authorized") === true,
    ...(unavailableReason !== null ? { unavailable_reason: unavailableReason } : {}),
    total_subscription_count: totalCount,
    supports_paid_sync: getField(raw, "supportsPaidSync", "supports_paid_sync") === true,
    ...(isObject(overrideRaw) ? { provider_route_override: routeChoiceFromWire(overrideRaw) } : {}),
    route_ready: getField(raw, "routeReady", "route_ready") === true,
    ...(routeUnavailableReason !== null
      ? { route_unavailable_reason: routeUnavailableReason }
      : {}),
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
    parseOptionalString(getField(keyObj, "itemId", "item_id")) ??
    parseOptionalString(getField(obj, "subscriptionId", "subscription_id")) ??
    "";
  const rawDraft = getField(obj, "draftJson", "draft_json", "draft");
  let draft: SubscriptionDraft;
  try {
    draft = JSON.parse(decodeProtoBytesToUtf8(rawDraft)) as SubscriptionDraft;
  } catch {
    throw new SanitizedManagementRpcError("invalid_argument", false);
  }

  const effObj = isObject(getField(obj, "effectiveRoute", "effective_route"))
    ? (getField(obj, "effectiveRoute", "effective_route") as JsonObject)
    : null;
  const effUnavailable = parseOptionalString(
    getField(effObj, "unavailableReason", "unavailable_reason"),
  );
  const effectiveRoute: EffectiveRouteDisplay = effObj
    ? {
        source: parseEffectiveRouteSource(getField(effObj, "source")),
        ...(isObject(getField(effObj, "choice"))
          ? { choice: routeChoiceFromWire(getField(effObj, "choice")) }
          : {}),
        ready: getField(effObj, "ready") === true,
        ...(effUnavailable !== null ? { unavailable_reason: effUnavailable } : {}),
      }
    : {
        source: "unconfigured",
        ready: false,
        unavailable_reason: "route_unconfigured",
      };

  const rtObj = isObject(getField(obj, "runtime"))
    ? (getField(obj, "runtime") as JsonObject)
    : null;
  const nextCheckAtMs = parseOptionalSafeInt(
    getField(rtObj, "nextCheckAtMs", "next_check_at_ms"),
  );
  const blockedReason = parseOptionalString(getField(rtObj, "pausedReason", "paused_reason"));
  const runtimeActive = parseOptionalString(
    getField(rtObj, "activeCommandId", "active_command_id"),
  );
  const activeRunId =
    parseOptionalString(getField(obj, "activeRunCommandId", "active_run_command_id")) ??
    runtimeActive;
  const activeRouteRaw = getField(obj, "activeRouteChoice", "active_route_choice");
  const lastSettled = mapWireLastRun(getField(obj, "lastSettledRun", "last_settled_run"));
  const revision = parseSafeInt(getField(obj, "revision"), 0);

  return {
    subscription_id: subscriptionId,
    revision,
    draft,
    draft_dirty: false,
    draft_conflict: false,
    server_revision: revision,
    ...(nextCheckAtMs !== null ? { next_check_at_ms: nextCheckAtMs, next_run_at_ms: nextCheckAtMs } : {}),
    ...(blockedReason !== null ? { blocked_reason: blockedReason } : {}),
    effective_route: effectiveRoute,
    ...(activeRunId !== null ? { active_run_command_id: activeRunId } : {}),
    ...(isObject(activeRouteRaw) ? { active_route_choice: routeChoiceFromWire(activeRouteRaw) } : {}),
    can_withdraw_pending: false,
    can_cancel_active_job: false,
    ...(lastSettled !== null ? { last_settled_run: lastSettled } : {}),
    settled_quarantine_count: parseSafeInt(
      getField(obj, "settledQuarantineCount", "settled_quarantine_count"),
      0,
    ),
    settlement_reconciliation_lagging: false,
    run_history: [],
  };
}

function mapWireRunNowReceipt(raw: unknown): RunNowState {
  const obj = isObject(raw) ? raw : {};
  const requestId = parseOptionalString(getField(obj, "commandId", "command_id")) ?? "";
  const runCommandId = parseOptionalString(getField(obj, "runCommandId", "run_command_id")) ?? "";
  const status = (parseOptionalString(getField(obj, "status")) ?? "").toLowerCase();
  const reason =
    parseOptionalString(getField(obj, "deferredReason", "deferred_reason")) ??
    parseOptionalString(getField(obj, "reason")) ??
    "rejected";

  switch (status) {
    case "accepted":
      return { status: "accepted", request_id: requestId, run_command_id: runCommandId };
    case "reused":
      return { status: "reused", request_id: requestId, run_command_id: runCommandId };
    case "deferred": {
      const pendingCmd = parseOptionalString(
        getField(obj, "pendingCommandId", "pending_command_id"),
      );
      const pendingFlag = getField(obj, "pending") === true;
      const pendingRequestId = pendingCmd ?? (pendingFlag ? requestId : null);
      const blockingRunId = parseOptionalString(
        getField(obj, "blockingRunCommandId", "blocking_run_command_id"),
      );
      const earliestAtMs =
        parseOptionalSafeInt(getField(obj, "earliestAtMs", "earliest_at_ms")) ??
        parseOptionalSafeInt(getField(obj, "deferredUntilMs", "deferred_until_ms"));
      return {
        status: "deferred",
        request_id: requestId,
        reason,
        ...(blockingRunId !== null ? { blocking_run_id: blockingRunId } : {}),
        ...(earliestAtMs !== null ? { earliest_at_ms: earliestAtMs } : {}),
        pending_wakeup: pendingFlag || pendingRequestId !== null,
        ...(pendingRequestId !== null ? { pending_request_id: pendingRequestId } : {}),
      };
    }
    case "cancelled":
    case "canceled":
      return { status: "cancelled", request_id: requestId };
    default:
      return { status: "rejected", request_id: requestId, reason };
  }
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
        const existingId = parseOptionalString(
          getField(it, "existingSubscriptionId", "existing_subscription_id"),
        );
        const conflictReason = parseOptionalString(
          getField(it, "conflictReason", "conflict_reason"),
        );
        const expiresAt = parseOptionalSafeInt(getField(it, "expiresAtMs", "expires_at_ms"));
        const planLabel = parseOptionalString(getField(it, "planLabel", "plan_label"));
        return {
          target_key: parseOptionalString(getField(it, "targetKey", "target_key")) ?? "",
          display_name: parseOptionalString(getField(it, "displayName", "display_name")) ?? "",
          status: mapPaidItemStatus(getField(it, "status")),
          ...(existingId !== null ? { existing_subscription_id: existingId } : {}),
          ...(conflictReason !== null ? { conflict_reason: conflictReason } : {}),
          ...(expiresAt !== null ? { expires_at_ms: expiresAt } : {}),
          paid: getField(it, "paid") === true,
          ...(planLabel !== null ? { plan_label: planLabel } : {}),
        };
      })
    : [];
  const incompleteReason = parseOptionalString(
    getField(obj, "incompleteReason", "incomplete_reason"),
  );
  const warnings = Array.isArray(getField(obj, "warnings"))
    ? (getField(obj, "warnings") as unknown[]).filter((w): w is string => typeof w === "string")
    : [];
  return {
    preview_id: parseOptionalString(getField(obj, "previewId", "preview_id")) ?? "",
    node_id: parseOptionalString(getField(obj, "nodeId", "node_id")) ?? "",
    workspace_id: parseOptionalString(getField(obj, "workspaceId", "workspace_id")) ?? "",
    provider: parseOptionalString(getField(obj, "provider")) ?? "",
    account_id: parseOptionalString(getField(obj, "accountId", "account_id")) ?? "",
    batch_id: parseOptionalString(getField(obj, "batchId", "batch_id")) ?? "",
    rule_version: parseSafeInt(getField(obj, "ruleVersion", "rule_version"), 0),
    created_at_ms: Math.max(0, parseSafeInt(getField(obj, "createdAtMs", "created_at_ms"), 0)),
    expires_at_ms: Math.max(0, parseSafeInt(getField(obj, "expiresAtMs", "expires_at_ms"), 0)),
    complete: getField(obj, "complete") === true,
    is_expired: false,
    can_apply_pause_missing: false,
    ...(incompleteReason !== null ? { incomplete_reason: incompleteReason } : {}),
    indeterminate_count: parseSafeInt(
      getField(obj, "indeterminateCount", "indeterminate_count"),
      0,
    ),
    ...(warnings.length > 0 ? { warnings } : {}),
    items,
    added_count: parseSafeInt(getField(obj, "addedCount", "added_count"), 0),
    existing_count: parseSafeInt(getField(obj, "existingCount", "existing_count"), 0),
    conflict_count: parseSafeInt(getField(obj, "conflictCount", "conflict_count"), 0),
    may_pause_count: parseSafeInt(getField(obj, "mayPauseCount", "may_pause_count"), 0),
  };
}

function mapPaidOutcome(raw: unknown): PaidSyncReconcileOutcome {
  if (raw === 1 || raw === "PAID_SYNC_RECONCILE_OUTCOME_CREATED" || raw === "created") {
    return "created";
  }
  if (raw === 2 || raw === "PAID_SYNC_RECONCILE_OUTCOME_REUSED" || raw === "reused") {
    return "reused";
  }
  if (raw === 3 || raw === "PAID_SYNC_RECONCILE_OUTCOME_PAUSED" || raw === "paused") {
    return "paused";
  }
  if (raw === 4 || raw === "PAID_SYNC_RECONCILE_OUTCOME_CONFLICT" || raw === "conflict") {
    return "conflict";
  }
  if (
    raw === 5 ||
    raw === "PAID_SYNC_RECONCILE_OUTCOME_SKIPPED_INCOMPLETE" ||
    raw === "skipped_incomplete"
  ) {
    return "skipped_incomplete";
  }
  return "skipped_policy";
}

function mapWirePaidReceipt(raw: unknown): PaidSyncApplyReceiptState {
  const obj = isObject(raw) ? raw : {};
  const rawItems = getField(obj, "items");
  const items: PaidSyncReconcileItemState[] = Array.isArray(rawItems)
    ? rawItems.filter(isObject).map((it) => {
        const subId = parseOptionalString(getField(it, "subscriptionId", "subscription_id"));
        const reason = parseOptionalString(getField(it, "reason"));
        return {
          target_key: parseOptionalString(getField(it, "targetKey", "target_key")) ?? "",
          outcome: mapPaidOutcome(getField(it, "outcome")),
          ...(subId !== null ? { subscription_id: subId } : {}),
          ...(reason !== null ? { reason } : {}),
        };
      })
    : [];
  return {
    command_id: parseOptionalString(getField(obj, "commandId", "command_id")) ?? "",
    preview_id: parseOptionalString(getField(obj, "previewId", "preview_id")) ?? "",
    complete: getField(obj, "complete") === true,
    pause_missing: getField(obj, "pauseMissing", "pause_missing") === true,
    duplicate: getField(obj, "duplicate") === true,
    created_count: parseSafeInt(getField(obj, "createdCount", "created_count"), 0),
    reused_count: parseSafeInt(getField(obj, "reusedCount", "reused_count"), 0),
    paused_count: parseSafeInt(getField(obj, "pausedCount", "paused_count"), 0),
    conflict_count: parseSafeInt(getField(obj, "conflictCount", "conflict_count"), 0),
    items,
  };
}

function mapWireRouteListToCatalog(raw: unknown): RouteCatalogSnapshot {
  const obj = isObject(raw) ? raw : {};
  const candidatePending = getField(obj, "candidatePending", "candidate_pending") === true;
  const rawSubs = getField(obj, "subscriptions");
  const subscriptions: RouteSubscriptionDisplay[] = Array.isArray(rawSubs)
    ? rawSubs.filter(isObject).map((s) => {
        const id = parseOptionalString(getField(s, "id")) ?? "";
        return {
          subscription_id: id,
          masked_label: `subscription:${id} (url hidden)`,
          node_count: parseSafeInt(getField(s, "nodeCount", "node_count"), 0),
          refresh_pending: candidatePending,
        };
      })
    : [];
  const rawNodes = getField(obj, "nodes");
  const nodes: RouteNodeDisplay[] = Array.isArray(rawNodes)
    ? rawNodes.filter(isObject).map((n) => ({
        id: parseOptionalString(getField(n, "id")) ?? "",
        name: parseOptionalString(getField(n, "name")) ?? "",
        enabled: getField(n, "enabled") === true,
        subscription_id: parseOptionalString(getField(n, "subscriptionId", "subscription_id")) ?? "",
      }))
    : [];
  const rawPools = getField(obj, "pools");
  const pools: RoutePoolDisplay[] = Array.isArray(rawPools)
    ? rawPools.filter(isObject).map((p) => ({
        id: parseOptionalString(getField(p, "id")) ?? "",
        node_ids: Array.isArray(getField(p, "nodeIds", "node_ids"))
          ? (getField(p, "nodeIds", "node_ids") as unknown[]).filter(
              (id): id is string => typeof id === "string",
            )
          : [],
        selected_node: parseOptionalString(getField(p, "selectedNode", "selected_node")) ?? "",
      }))
    : [];
  const rawFailure = parseOptionalString(getField(obj, "failure"));
  return {
    generation: parseSafeInt(getField(obj, "generation"), 0),
    direct_enabled: getField(obj, "directEnabled", "direct_enabled") === true,
    active_leases: parseSafeInt(getField(obj, "active", "active_leases"), 0),
    queued_leases: parseSafeInt(getField(obj, "queued", "queued_leases"), 0),
    closed: getField(obj, "closed") === true,
    candidate_pending: candidatePending,
    ...(rawFailure !== null ? { failure: SANITIZED_MANAGEMENT_ERROR_MESSAGES.unavailable } : {}),
    subscriptions,
    nodes,
    pools,
  };
}

// ---------------------------------------------------------------------------
// Public Management Ops Executor Contract
// ---------------------------------------------------------------------------

export interface WebManagementOpsExecutorOptions {
  /** Validated HTTPS or loopback HTTP remote management endpoint. */
  readonly endpoint: string;
  readonly workspaceId: string;
  readonly nodeId: string;
  /** Separate management token sent via `x-trove-management` (required, non-empty). */
  readonly managementToken: string;
  /** Bearer token sent via `Authorization: Bearer` (defaults to `managementToken`). */
  readonly bearerToken?: string;
  /** Injectable `fetch` for deterministic offline Bun tests. */
  readonly fetchImpl?: typeof fetch;
}

export interface ManagementOpsAttachHooks {
  readonly onSubscriptionsEnvelope: (envelope: WorkerSnapshotEnvelope) => void;
  readonly onRoutesEnvelope: (envelope: WorkerSnapshotEnvelope) => void;
  readonly onAuthRevoked: (error: UiError) => void;
}

export interface WebManagementOpsExecutor {
  /** Probe the remote management service to resolve the authoritative target `node_id` before opening sessions. */
  readonly probeNodeIdentity: () => Promise<
    { readonly ok: true; readonly nodeId: string | null } | { readonly ok: false; readonly error: UiError }
  >;
  /** Bind the resolved management `node_id` expected on `ProviderGroupsLoaded` replies. */
  readonly setBoundNodeId: (nodeId: string) => void;
  readonly attachSubscriptions: (
    session: WorkerManagementOpsSessionHandle,
    hooks: Pick<ManagementOpsAttachHooks, "onSubscriptionsEnvelope" | "onAuthRevoked">,
  ) => void;
  readonly attachRoutes: (
    session: WorkerManagementOpsSessionHandle,
    hooks: Pick<ManagementOpsAttachHooks, "onRoutesEnvelope" | "onAuthRevoked">,
  ) => void;
  /** Claim and execute queued work via `takePendingWorkJson()` strictly inside the Worker. */
  readonly pumpSubscriptionsWork: () => void;
  /** Claim and execute queued work via `takePendingWorkJson()` strictly inside the Worker. */
  readonly pumpRoutesWork: () => void;
  /**
   * Synchronously seal admission (`closing = true`), abort all active requests,
   * acknowledge cancellation for any racing claims, and AWAIT every in-flight
   * `takePendingWorkJson()` claim and task before resolving.
   */
  readonly close: () => Promise<void>;
}

/**
 * Create the Dedicated Web Worker ConnectRPC transport executor for
 * `TroveUiSubscriptions` and `TroveUiRoutes`.
 */
export function createWebManagementOpsExecutor(
  options: WebManagementOpsExecutorOptions,
): WebManagementOpsExecutor {
  const endpointCheck = validateRemoteManagementEndpoint(options.endpoint);
  if (!endpointCheck.ok) {
    throw new SanitizedManagementRpcError("invalid_argument", false);
  }
  const managementToken = options.managementToken.trim();
  if (managementToken.length === 0) {
    throw new SanitizedManagementRpcError("unauthenticated", false);
  }
  const bearerToken = (options.bearerToken ?? managementToken).trim();
  const baseUrl = endpointCheck.baseUrl;
  const fetchFn: typeof fetch = options.fetchImpl ?? globalThis.fetch.bind(globalThis);

  let closing = false;
  let closingPromise: Promise<void> | null = null;
  let authRevokedNotified = false;
  let boundNodeId = (options.nodeId ?? "").trim();

  let subSession: WorkerManagementOpsSessionHandle | null = null;
  let subHooks: Pick<ManagementOpsAttachHooks, "onSubscriptionsEnvelope" | "onAuthRevoked"> | null =
    null;
  let subFactsStream: WorkerAsyncStream<WorkerFactEvent> | null = null;

  let routesSession: WorkerManagementOpsSessionHandle | null = null;
  let routesHooks: Pick<ManagementOpsAttachHooks, "onRoutesEnvelope" | "onAuthRevoked"> | null =
    null;
  let routesFactsStream: WorkerAsyncStream<WorkerFactEvent> | null = null;

  const inFlightClaims = new Set<Promise<unknown>>();
  const inFlightTasks = new Set<Promise<unknown>>();
  const subControllers = new Map<string, AbortController>();
  const routeControllers = new Map<string, AbortController>();
  let subPumpQueued = false;
  let routePumpQueued = false;

  function taskKey(taskId: number | string | bigint): string {
    return typeof taskId === "bigint" ? taskId.toString(10) : String(taskId);
  }

  function toBigIntTaskId(taskId: number | string | bigint): bigint {
    return typeof taskId === "bigint" ? taskId : BigInt(taskId);
  }

  function trackClaim<T>(promise: Promise<T>): Promise<T> {
    inFlightClaims.add(promise);
    void promise.finally(() => {
      inFlightClaims.delete(promise);
    });
    return promise;
  }

  function trackTask<T>(promise: Promise<T>): Promise<T> {
    inFlightTasks.add(promise);
    void promise.finally(() => {
      inFlightTasks.delete(promise);
    });
    return promise;
  }

  function notifyAuthRevoked(code: "unauthenticated" | "permission_denied"): void {
    if (authRevokedNotified || closing) return;
    authRevokedNotified = true;
    const err = sanitizeManagementUiError(code, false);
    subHooks?.onAuthRevoked(err);
    routesHooks?.onAuthRevoked(err);
  }

  async function callUnary(
    rpcMethod: string,
    payload: unknown,
    controller: AbortController,
  ): Promise<unknown> {
    if (closing || controller.signal.aborted) {
      throw new SanitizedManagementRpcError("cancelled", false);
    }
    const headers: Record<string, string> = {
      "Content-Type": "application/json",
      Accept: "application/json",
      "Connect-Protocol-Version": "1",
      [MANAGEMENT_HEADER_NAME]: managementToken,
    };
    if (bearerToken.length > 0) {
      headers.Authorization = `Bearer ${bearerToken}`;
    }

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
      if (controller.signal.aborted || closing) {
        throw new SanitizedManagementRpcError("cancelled", false);
      }
      if (error instanceof DOMException && error.name === "TimeoutError") {
        throw new SanitizedManagementRpcError("deadline_exceeded", true);
      }
      throw new SanitizedManagementRpcError("unavailable", true);
    }

    // Strictly reject redirected responses so tokens & write-only payloads can never leak cross-origin.
    if (response.redirected || response.type === "opaqueredirect") {
      throw new SanitizedManagementRpcError("permission_denied", false);
    }

    if (!response.ok) {
      let connectCode: string | null = null;
      try {
        const body = (await response.json()) as unknown;
        if (isObject(body)) {
          connectCode = parseOptionalString(getField(body, "code"));
        }
      } catch {
        // Never echo non-JSON body text into errors
      }
      const uiCode = mapConnectStatusToCode(connectCode, response.status);
      throw new SanitizedManagementRpcError(uiCode);
    }

    try {
      const text = await response.text();
      if (text.trim().length === 0) return {};
      return JSON.parse(text) as unknown;
    } catch {
      throw new SanitizedManagementRpcError("internal", false);
    }
  }

  async function ackCancelTask(
    session: WorkerManagementOpsSessionHandle,
    taskId: bigint,
    onEnvelope: ((env: WorkerSnapshotEnvelope) => void) | undefined,
  ): Promise<void> {
    try {
      const env = await session.acknowledgeTaskCancelled(taskId);
      if (!closing) {
        onEnvelope?.(env);
      }
    } catch {
      // Session may already be closed or task already settled.
    }
  }

  async function completeTask(
    session: WorkerManagementOpsSessionHandle,
    taskId: bigint,
    reply: unknown,
    onEnvelope: ((env: WorkerSnapshotEnvelope) => void) | undefined,
    fallbackFailedReply?: unknown,
  ): Promise<void> {
    try {
      const env = await session.completeWorkJson(taskId, JSON.stringify(reply));
      if (!closing) {
        onEnvelope?.(env);
      }
      return;
    } catch {
      if (closing) return;
      // NEVER silently swallow `completeWorkJson` rejection (e.g., node_id mismatch)
      // while session is still active — settle honestly via fallback Failed reply or
      // cancellation ack so Rust NEVER stalls in `loading: true` forever!
      if (fallbackFailedReply !== undefined) {
        try {
          const fallbackEnv = await session.completeWorkJson(
            taskId,
            JSON.stringify(fallbackFailedReply),
          );
          if (!closing) {
            onEnvelope?.(fallbackEnv);
          }
          return;
        } catch {
          // Fall through to cancellation acknowledgement
        }
      }
      await ackCancelTask(session, taskId, onEnvelope);
    }
  }

  async function executeSubscriptionWork(
    session: WorkerManagementOpsSessionHandle,
    directive: ClaimedDirective<ClaimedSubscriptionWork>,
  ): Promise<void> {
    const tKey = taskKey(directive.task_id);
    const taskId = toBigIntTaskId(directive.task_id);

    // Claim-vs-Close guard: NEVER spawn network work once close has started!
    if (closing || subSession !== session) {
      await ackCancelTask(session, taskId, subHooks?.onSubscriptionsEnvelope);
      return;
    }

    const controller = new AbortController();
    subControllers.set(tKey, controller);
    const work = directive.work;

    try {
      switch (work.kind) {
        case "list_provider_groups": {
          const resp = await callUnary(
            "ListSubscriptionProviderGroups",
            { workspaceId: work.workspace_id },
            controller,
          );
          if (closing || controller.signal.aborted) {
            await ackCancelTask(session, taskId, subHooks?.onSubscriptionsEnvelope);
            return;
          }
          const obj = isObject(resp) ? resp : {};
          const rawGroups = getField(obj, "groups");
          const groups = Array.isArray(rawGroups)
            ? rawGroups.map(mapWireProviderGroup).filter((g): g is ProviderGroupState => g !== null)
            : [];
          const respNodeId = parseOptionalString(getField(obj, "nodeId", "node_id"));
          if (
            respNodeId !== null &&
            respNodeId.trim().length > 0 &&
            boundNodeId.length > 0 &&
            respNodeId.trim() !== boundNodeId
          ) {
            await completeTask(
              session,
              taskId,
              {
                kind: "failed",
                provider_id: null,
                error: sanitizeManagementUiError("permission_denied", false),
              },
              subHooks?.onSubscriptionsEnvelope,
            );
            return;
          }
          await completeTask(
            session,
            taskId,
            {
              kind: "provider_groups_loaded",
              ...(respNodeId !== null ? { node_id: respNodeId } : {}),
              groups,
            },
            subHooks?.onSubscriptionsEnvelope,
            {
              kind: "failed",
              provider_id: null,
              error: sanitizeManagementUiError("permission_denied", false),
            },
          );
          return;
        }

        case "list_group_subscriptions": {
          const resp = await callUnary(
            "ListSubscriptions",
            {
              workspaceId: work.workspace_id,
              after: work.after,
              limit: work.limit,
              includeSummary: true,
              provider: work.provider_id,
            },
            controller,
          );
          if (closing || controller.signal.aborted) {
            await ackCancelTask(session, taskId, subHooks?.onSubscriptionsEnvelope);
            return;
          }
          const obj = isObject(resp) ? resp : {};
          const rawEntries = getField(obj, "entries");
          const entries: SubscriptionRowState[] = Array.isArray(rawEntries)
            ? rawEntries.map(mapWireSubscriptionEntryToRow)
            : [];
          const nextCursor = parseOptionalString(getField(obj, "next"));
          await completeTask(
            session,
            taskId,
            {
              kind: "group_page_loaded",
              provider_id: work.provider_id,
              entries,
              next_cursor: nextCursor,
              append: work.after.length > 0,
            },
            subHooks?.onSubscriptionsEnvelope,
          );
          return;
        }

        case "ensure_subscription": {
          const resp = await callUnary(
            "EnsureSubscription",
            {
              commandId: work.command_id,
              workspaceId: work.workspace_id,
              draftJson: utf8ToBase64(JSON.stringify(work.draft)),
            },
            controller,
          );
          if (closing || controller.signal.aborted) {
            await ackCancelTask(session, taskId, subHooks?.onSubscriptionsEnvelope);
            return;
          }
          const entry = mapWireSubscriptionEntryToRow(resp);
          await completeTask(
            session,
            taskId,
            { kind: "subscription_upserted", entry },
            subHooks?.onSubscriptionsEnvelope,
          );
          return;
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
            controller,
          );
          if (closing || controller.signal.aborted) {
            await ackCancelTask(session, taskId, subHooks?.onSubscriptionsEnvelope);
            return;
          }
          const entry = mapWireSubscriptionEntryToRow(resp);
          await completeTask(
            session,
            taskId,
            { kind: "subscription_upserted", entry },
            subHooks?.onSubscriptionsEnvelope,
          );
          return;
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
            controller,
          );
          if (closing || controller.signal.aborted) {
            await ackCancelTask(session, taskId, subHooks?.onSubscriptionsEnvelope);
            return;
          }
          const entry = mapWireSubscriptionEntryToRow(resp);
          await completeTask(
            session,
            taskId,
            { kind: "subscription_upserted", entry },
            subHooks?.onSubscriptionsEnvelope,
          );
          return;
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
            controller,
          );
          if (closing || controller.signal.aborted) {
            await ackCancelTask(session, taskId, subHooks?.onSubscriptionsEnvelope);
            return;
          }
          await completeTask(
            session,
            taskId,
            {
              kind: "run_now_receipt",
              subscription_id: work.subscription_id,
              state: mapWireRunNowReceipt(resp),
            },
            subHooks?.onSubscriptionsEnvelope,
          );
          return;
        }

        case "preview_paid_sync": {
          const wireRoute = routeChoiceToWire(work.route);
          const resp = await callUnary(
            "PreviewPaidSubscriptions",
            {
              workspaceId: work.workspace_id,
              provider: work.provider_id,
              accountId: work.account_id,
              ...(wireRoute ? { route: wireRoute } : {}),
            },
            controller,
          );
          if (closing || controller.signal.aborted) {
            await ackCancelTask(session, taskId, subHooks?.onSubscriptionsEnvelope);
            return;
          }
          await completeTask(
            session,
            taskId,
            { kind: "paid_sync_preview_loaded", preview: mapWirePaidPreview(resp) },
            subHooks?.onSubscriptionsEnvelope,
          );
          return;
        }

        case "apply_paid_sync": {
          const resp = await callUnary(
            "ApplyPaidSubscriptionSync",
            {
              commandId: work.command_id,
              previewId: work.preview_id,
              nodeId: work.node_id,
              workspaceId: work.workspace_id,
              provider: work.provider,
              accountId: work.account_id,
              batchId: work.batch_id,
              ruleVersion: String(work.rule_version),
              pauseMissing: work.pause_missing,
              expectComplete: work.expect_complete,
            },
            controller,
          );
          if (closing || controller.signal.aborted) {
            await ackCancelTask(session, taskId, subHooks?.onSubscriptionsEnvelope);
            return;
          }
          await completeTask(
            session,
            taskId,
            { kind: "paid_sync_applied", receipt: mapWirePaidReceipt(resp) },
            subHooks?.onSubscriptionsEnvelope,
          );
          return;
        }

        case "list_subscription_runs": {
          const resp = await callUnary(
            "ListSubscriptionRuns",
            {
              key: { workspaceId: work.workspace_id, itemId: work.subscription_id },
              after: "",
              limit: 32,
              newestFirst: true,
            },
            controller,
          );
          if (closing || controller.signal.aborted) {
            await ackCancelTask(session, taskId, subHooks?.onSubscriptionsEnvelope);
            return;
          }
          const obj = isObject(resp) ? resp : {};
          const rawRuns = getField(obj, "runs");
          const runs: SettledRunSummary[] = Array.isArray(rawRuns)
            ? rawRuns
                .map(mapWireLastRun)
                .filter((r): r is SettledRunSummary => r !== null)
                .map((r) => ({ ...r, projection_quarantined: 0 }))
            : [];
          await completeTask(
            session,
            taskId,
            { kind: "subscription_runs_loaded", subscription_id: work.subscription_id, runs },
            subHooks?.onSubscriptionsEnvelope,
          );
          return;
        }

        case "refresh_subscription_stats": {
          const listResp = await callUnary(
            "ListSubscriptions",
            {
              workspaceId: work.workspace_id,
              provider: work.provider_id,
              after: "",
              limit: 128,
              includeSummary: true,
            },
            controller,
          );
          if (closing || controller.signal.aborted) {
            await ackCancelTask(session, taskId, subHooks?.onSubscriptionsEnvelope);
            return;
          }
          const listObj = isObject(listResp) ? listResp : {};
          const entries = Array.isArray(getField(listObj, "entries"))
            ? (getField(listObj, "entries") as unknown[])
            : [];
          let matched: SubscriptionRowState | null = null;
          for (const rawEntry of entries) {
            const row = mapWireSubscriptionEntryToRow(rawEntry);
            if (row.subscription_id === work.subscription_id) {
              matched = row;
              break;
            }
          }
          let runs: SettledRunSummary[] = [];
          try {
            const histResp = await callUnary(
              "ListSubscriptionRuns",
              {
                key: { workspaceId: work.workspace_id, itemId: work.subscription_id },
                after: "",
                limit: 32,
                newestFirst: true,
              },
              controller,
            );
            const histObj = isObject(histResp) ? histResp : {};
            const rawRuns = getField(histObj, "runs");
            if (Array.isArray(rawRuns)) {
              runs = rawRuns
                .map(mapWireLastRun)
                .filter((r): r is SettledRunSummary => r !== null);
            }
          } catch {
            runs = [];
          }
          if (closing || controller.signal.aborted) {
            await ackCancelTask(session, taskId, subHooks?.onSubscriptionsEnvelope);
            return;
          }
          await completeTask(
            session,
            taskId,
            {
              kind: "subscription_stats_refreshed",
              subscription_id: work.subscription_id,
              ...(matched
                ? {
                    revision: matched.revision,
                    draft: matched.draft,
                    ...(matched.next_check_at_ms !== undefined
                      ? { next_check_at_ms: matched.next_check_at_ms }
                      : {}),
                    ...(matched.blocked_reason !== undefined
                      ? { blocked_reason: matched.blocked_reason }
                      : {}),
                    ...(matched.last_settled_run !== undefined
                      ? { last_settled_run: matched.last_settled_run }
                      : {}),
                    settled_quarantine_count: matched.settled_quarantine_count,
                    ...(matched.active_run_command_id !== undefined
                      ? { active_run_command_id: matched.active_run_command_id }
                      : {}),
                  }
                : { settled_quarantine_count: 0 }),
              run_history: runs,
            },
            subHooks?.onSubscriptionsEnvelope,
          );
          return;
        }
      }
    } catch (error) {
      if (closing || controller.signal.aborted) {
        await ackCancelTask(session, taskId, subHooks?.onSubscriptionsEnvelope);
        return;
      }
      const uiError =
        error instanceof SanitizedManagementRpcError
          ? error.uiError
          : sanitizeManagementUiError("unavailable", true);
      if (uiError.code === "unauthenticated" || uiError.code === "permission_denied") {
        notifyAuthRevoked(uiError.code);
      }

      if (work.kind === "run_subscription_now") {
        if (uiError.code === "outcome_unknown" || uiError.code === "deadline_exceeded") {
          await completeTask(
            session,
            taskId,
            {
              kind: "run_now_unknown",
              subscription_id: work.subscription_id,
              request_id: work.request_id,
            },
            subHooks?.onSubscriptionsEnvelope,
          );
        } else {
          await completeTask(
            session,
            taskId,
            {
              kind: "run_now_failed",
              subscription_id: work.subscription_id,
              request_id: work.request_id,
              error: uiError,
            },
            subHooks?.onSubscriptionsEnvelope,
          );
        }
        return;
      }
      if (work.kind === "apply_paid_sync") {
        await completeTask(
          session,
          taskId,
          {
            kind: "paid_sync_apply_failed",
            command_id: work.command_id,
            provider_id: work.provider,
            error: uiError,
          },
          subHooks?.onSubscriptionsEnvelope,
        );
        return;
      }
      const providerId =
        work.kind === "list_group_subscriptions" ||
        work.kind === "preview_paid_sync" ||
        work.kind === "refresh_subscription_stats"
          ? work.provider_id
          : work.kind === "ensure_subscription"
            ? work.draft.source_provider
            : null;
      await completeTask(
        session,
        taskId,
        { kind: "failed", provider_id: providerId, error: uiError },
        subHooks?.onSubscriptionsEnvelope,
      );
    } finally {
      if (subControllers.get(tKey) === controller) {
        subControllers.delete(tKey);
      }
    }
  }

  async function executeRouteWork(
    session: WorkerManagementOpsSessionHandle,
    directive: ClaimedDirective<ClaimedRouteWork>,
  ): Promise<void> {
    const tKey = taskKey(directive.task_id);
    const taskId = toBigIntTaskId(directive.task_id);

    // Claim-vs-Close guard: NEVER spawn network work once close has started!
    if (closing || routesSession !== session) {
      await ackCancelTask(session, taskId, routesHooks?.onRoutesEnvelope);
      return;
    }

    const controller = new AbortController();
    routeControllers.set(tKey, controller);
    const work = directive.work;

    try {
      switch (work.kind) {
        case "list_routes": {
          const resp = await callUnary("ListRoutes", {}, controller);
          if (closing || controller.signal.aborted) {
            await ackCancelTask(session, taskId, routesHooks?.onRoutesEnvelope);
            return;
          }
          const catalog = mapWireRouteListToCatalog(resp);
          const wsId = work.workspace_id || options.workspaceId;
          let providerOverrides: Record<string, RouteChoiceValue> | undefined;
          let frozenActiveRoutes: Record<string, RouteChoiceValue> | undefined;

          if (wsId.length > 0) {
            try {
              const recResp = await callUnary(
                "List",
                {
                  kind: "subscription-provider-route",
                  workspaceId: wsId,
                  limit: 128,
                },
                controller,
              );
              if (isObject(recResp) && Array.isArray(recResp.records)) {
                const map: Record<string, RouteChoiceValue> = {};
                for (const rec of recResp.records) {
                  if (!isObject(rec)) continue;
                  const val = getField(
                    rec,
                    "subscriptionProviderRoute",
                    "subscription_provider_route",
                  );
                  if (!isObject(val)) continue;
                  if (val.inherit === true) continue;
                  const provider = parseOptionalString(getField(val, "provider"));
                  const choice = routeChoiceFromWire(getField(val, "route"));
                  if (provider && choice.kind !== "inherit") {
                    map[provider] = choice;
                  }
                }
                providerOverrides = map;
              }
            } catch {
              // Optional overrides listing failure degrades gracefully without failing route catalog.
            }

            try {
              const subResp = await callUnary(
                "ListSubscriptions",
                {
                  workspaceId: wsId,
                  limit: 128,
                  includeSummary: true,
                },
                controller,
              );
              if (isObject(subResp) && Array.isArray(subResp.entries)) {
                const map: Record<string, RouteChoiceValue> = {};
                for (const rawEntry of subResp.entries) {
                  if (!isObject(rawEntry)) continue;
                  const rtObj = isObject(rawEntry.runtime) ? rawEntry.runtime : null;
                  const runId =
                    parseOptionalString(
                      getField(rawEntry, "activeRunCommandId", "active_run_command_id"),
                    ) ??
                    parseOptionalString(getField(rtObj, "activeCommandId", "active_command_id"));
                  const choiceRaw = getField(rawEntry, "activeRouteChoice", "active_route_choice");
                  if (runId && isObject(choiceRaw)) {
                    map[runId] = routeChoiceFromWire(choiceRaw);
                  }
                }
                frozenActiveRoutes = map;
              }
            } catch {
              // Optional active route lookup degrades gracefully.
            }
          }

          if (closing || controller.signal.aborted) {
            await ackCancelTask(session, taskId, routesHooks?.onRoutesEnvelope);
            return;
          }
          await completeTask(
            session,
            taskId,
            {
              kind: "routes_loaded",
              catalog,
              ...(providerOverrides !== undefined ? { provider_overrides: providerOverrides } : {}),
              ...(frozenActiveRoutes !== undefined
                ? { frozen_active_routes: frozenActiveRoutes }
                : {}),
            },
            routesHooks?.onRoutesEnvelope,
          );
          return;
        }

        case "persist_provider_route_override": {
          const wsId = work.workspace_id || options.workspaceId;
          let recordId = generateUuidV7();
          let expectedRevision = 0;

          try {
            const existing = await callUnary(
              "LookupRemote",
              {
                kind: "subscription-provider-route",
                provider: work.provider_id,
                workspaceId: wsId,
                remoteId: work.provider_id,
              },
              controller,
            );
            if (isObject(existing)) {
              expectedRevision = parseSafeInt(getField(existing, "revision"), 0);
              const val = getField(
                existing,
                "subscriptionProviderRoute",
                "subscription_provider_route",
              );
              if (isObject(val)) {
                const existingId = parseOptionalString(getField(val, "id"));
                if (existingId) recordId = existingId;
              }
            }
          } catch (err) {
            if (err instanceof SanitizedManagementRpcError && err.uiError.code === "not_found") {
              expectedRevision = 0;
            } else {
              throw err;
            }
          }

          const effectiveRoute =
            work.route && work.route.kind !== "inherit" ? work.route : null;
          const wireRoute = effectiveRoute ? routeChoiceToWire(effectiveRoute) : undefined;
          const receipt = await callUnary(
            "Mutate",
            {
              commandId: generateUuidV7(),
              expectedRevision: String(expectedRevision),
              record: {
                revision: String(expectedRevision),
                subscriptionProviderRoute: {
                  id: recordId,
                  workspaceId: wsId,
                  provider: work.provider_id,
                  inherit: effectiveRoute === null,
                  ...(wireRoute ? { route: wireRoute } : {}),
                },
              },
            },
            controller,
          );
          if (closing || controller.signal.aborted) {
            await ackCancelTask(session, taskId, routesHooks?.onRoutesEnvelope);
            return;
          }

          let confirmedRoute: RouteChoiceValue | null = effectiveRoute;
          if (isObject(receipt) && isObject(receipt.record)) {
            const val = getField(
              receipt.record,
              "subscriptionProviderRoute",
              "subscription_provider_route",
            );
            if (isObject(val)) {
              confirmedRoute =
                val.inherit === true ? null : routeChoiceFromWire(getField(val, "route"));
            }
          }
          await completeTask(
            session,
            taskId,
            {
              kind: "provider_route_override_persisted",
              provider_id: work.provider_id,
              ...(confirmedRoute !== null ? { route: confirmedRoute } : {}),
            },
            routesHooks?.onRoutesEnvelope,
          );
          return;
        }

        case "subscribe_feed": {
          // Write-only URL transmitted directly to authorized ConnectRPC server;
          // NEVER persisted in JS memory or echoed in snapshots/errors!
          const wireRoute = routeChoiceToWire(work.fetch_route);
          await callUnary(
            "SubscribeRoutes",
            {
              subscriptionId: work.subscription_id,
              url: work.url,
              firstPort: work.first_port,
              ...(wireRoute ? { route: wireRoute } : {}),
            },
            controller,
          );
          if (closing || controller.signal.aborted) {
            await ackCancelTask(session, taskId, routesHooks?.onRoutesEnvelope);
            return;
          }
          await completeTask(
            session,
            taskId,
            { kind: "mutation_succeeded", subscription_id: work.subscription_id },
            routesHooks?.onRoutesEnvelope,
          );
          return;
        }

        case "import_feed": {
          // Write-only import payload transmitted directly to ConnectRPC server;
          // NEVER persisted or echoed in snapshots/errors!
          const bytes = Uint8Array.from(work.content);
          await callUnary(
            "ImportRoutes",
            {
              subscriptionId: work.subscription_id,
              url: work.url,
              content: bytesToBase64(bytes),
              firstPort: work.first_port,
            },
            controller,
          );
          if (closing || controller.signal.aborted) {
            await ackCancelTask(session, taskId, routesHooks?.onRoutesEnvelope);
            return;
          }
          await completeTask(
            session,
            taskId,
            { kind: "mutation_succeeded", subscription_id: work.subscription_id },
            routesHooks?.onRoutesEnvelope,
          );
          return;
        }

        case "refresh_feed": {
          const wireRoute = routeChoiceToWire(work.fetch_route);
          await callUnary(
            "RefreshRoutes",
            {
              subscriptionId: work.subscription_id,
              ...(wireRoute ? { route: wireRoute } : {}),
            },
            controller,
          );
          if (closing || controller.signal.aborted) {
            await ackCancelTask(session, taskId, routesHooks?.onRoutesEnvelope);
            return;
          }
          await completeTask(
            session,
            taskId,
            { kind: "mutation_succeeded", subscription_id: work.subscription_id },
            routesHooks?.onRoutesEnvelope,
          );
          return;
        }

        case "enable_node": {
          await callUnary(
            "EnableRoute",
            {
              nodeId: work.route_node_id,
              enabled: work.enabled,
            },
            controller,
          );
          if (closing || controller.signal.aborted) {
            await ackCancelTask(session, taskId, routesHooks?.onRoutesEnvelope);
            return;
          }
          await completeTask(
            session,
            taskId,
            { kind: "mutation_succeeded", subscription_id: null },
            routesHooks?.onRoutesEnvelope,
          );
          return;
        }

        case "put_pool": {
          await callUnary(
            "PutRoutePool",
            {
              id: work.pool.id,
              nodeIds: [...work.pool.node_ids],
              selectedNode: work.pool.selected_node,
            },
            controller,
          );
          if (closing || controller.signal.aborted) {
            await ackCancelTask(session, taskId, routesHooks?.onRoutesEnvelope);
            return;
          }
          await completeTask(
            session,
            taskId,
            { kind: "mutation_succeeded", subscription_id: null },
            routesHooks?.onRoutesEnvelope,
          );
          return;
        }
      }
    } catch (error) {
      if (closing || controller.signal.aborted) {
        await ackCancelTask(session, taskId, routesHooks?.onRoutesEnvelope);
        return;
      }
      // Strictly sanitized error: NEVER echoes SubscribeFeed URL or ImportFeed payload!
      const uiError =
        error instanceof SanitizedManagementRpcError
          ? error.uiError
          : sanitizeManagementUiError("unavailable", true);
      if (uiError.code === "unauthenticated" || uiError.code === "permission_denied") {
        notifyAuthRevoked(uiError.code);
      }
      const subscriptionId =
        work.kind === "subscribe_feed" ||
        work.kind === "import_feed" ||
        work.kind === "refresh_feed"
          ? work.subscription_id
          : null;
      await completeTask(
        session,
        taskId,
        { kind: "failed", subscription_id: subscriptionId, error: uiError },
        routesHooks?.onRoutesEnvelope,
      );
    } finally {
      if (routeControllers.get(tKey) === controller) {
        routeControllers.delete(tKey);
      }
    }
  }

  function startFactCancellationPump(
    session: WorkerManagementOpsSessionHandle,
    controllers: Map<string, AbortController>,
    onEnvelope: () => ((env: WorkerSnapshotEnvelope) => void) | undefined,
    assignStream: (stream: WorkerAsyncStream<WorkerFactEvent> | null) => void,
  ): void {
    if (typeof session.facts !== "function") return;
    const stream = session.facts();
    assignStream(stream);

    const pump = (async () => {
      try {
        for await (const fact of stream) {
          if (fact.kind !== "work.cancel_task") continue;
          let parsed: { readonly task_id?: number | string } | null = null;
          try {
            parsed = JSON.parse(fact.json) as { readonly task_id?: number | string };
          } catch {
            continue;
          }
          if (parsed?.task_id === undefined) continue;
          const tKey = taskKey(parsed.task_id);
          const ctrl = controllers.get(tKey);
          if (ctrl) {
            ctrl.abort();
            controllers.delete(tKey);
          }
          // Acknowledge cancellation to wake Rust close drain cleanly.
          void trackTask(ackCancelTask(session, toBigIntTaskId(parsed.task_id), onEnvelope()));
        }
      } catch {
        // Ignore cancellation stream shutdown errors.
      } finally {
        assignStream(null);
      }
    })();

    void trackTask(pump);
  }

  let subPumpPending = false;
  let routePumpPending = false;

  function pumpSubscriptionsWork(): void {
    if (closing || !subSession) return;
    if (subPumpQueued) {
      subPumpPending = true;
      return;
    }
    const session = subSession;
    subPumpQueued = true;

    const claim = (async () => {
      try {
        do {
          subPumpPending = false;
          if (closing || subSession !== session) break;
          const raw = await session.takePendingWorkJson();
          let directives: ClaimedDirective<ClaimedSubscriptionWork>[];
          try {
            const parsed = JSON.parse(raw) as unknown;
            directives = Array.isArray(parsed)
              ? (parsed as ClaimedDirective<ClaimedSubscriptionWork>[])
              : [];
          } catch {
            continue;
          }
          if (directives.length === 0) continue;

          // If close started while `takePendingWorkJson()` was in flight, DO NOT
          // spawn ANY network task — immediately acknowledge cancellation!
          if (closing || subSession !== session) {
            await Promise.allSettled(
              directives.map((d) =>
                ackCancelTask(session, toBigIntTaskId(d.task_id), subHooks?.onSubscriptionsEnvelope),
              ),
            );
            break;
          }

          for (const directive of directives) {
            void trackTask(executeSubscriptionWork(session, directive));
          }
        } while (subPumpPending && !closing && subSession === session);
      } catch {
        // Ignore takePendingWorkJson errors if session already closed.
      } finally {
        subPumpQueued = false;
        subPumpPending = false;
      }
    })();

    void trackClaim(claim);
  }

  function pumpRoutesWork(): void {
    if (closing || !routesSession) return;
    if (routePumpQueued) {
      routePumpPending = true;
      return;
    }
    const session = routesSession;
    routePumpQueued = true;

    const claim = (async () => {
      try {
        do {
          routePumpPending = false;
          if (closing || routesSession !== session) break;
          const raw = await session.takePendingWorkJson();
          let directives: ClaimedDirective<ClaimedRouteWork>[];
          try {
            const parsed = JSON.parse(raw) as unknown;
            directives = Array.isArray(parsed)
              ? (parsed as ClaimedDirective<ClaimedRouteWork>[])
              : [];
          } catch {
            continue;
          }
          if (directives.length === 0) continue;

          // If close started while `takePendingWorkJson()` was in flight, DO NOT
          // spawn ANY network task — immediately acknowledge cancellation!
          if (closing || routesSession !== session) {
            await Promise.allSettled(
              directives.map((d) =>
                ackCancelTask(session, toBigIntTaskId(d.task_id), routesHooks?.onRoutesEnvelope),
              ),
            );
            break;
          }

          for (const directive of directives) {
            void trackTask(executeRouteWork(session, directive));
          }
        } while (routePumpPending && !closing && routesSession === session);
      } catch {
        // Ignore takePendingWorkJson errors if session already closed.
      } finally {
        routePumpQueued = false;
        routePumpPending = false;
      }
    })();

    void trackClaim(claim);
  }

  function attachSubscriptions(
    session: WorkerManagementOpsSessionHandle,
    hooks: Pick<ManagementOpsAttachHooks, "onSubscriptionsEnvelope" | "onAuthRevoked">,
  ): void {
    if (closing) return;
    subSession = session;
    subHooks = hooks;
    startFactCancellationPump(
      session,
      subControllers,
      () => subHooks?.onSubscriptionsEnvelope,
      (stream) => {
        subFactsStream = stream;
      },
    );
  }

  function attachRoutes(
    session: WorkerManagementOpsSessionHandle,
    hooks: Pick<ManagementOpsAttachHooks, "onRoutesEnvelope" | "onAuthRevoked">,
  ): void {
    if (closing) return;
    routesSession = session;
    routesHooks = hooks;
    startFactCancellationPump(
      session,
      routeControllers,
      () => routesHooks?.onRoutesEnvelope,
      (stream) => {
        routesFactsStream = stream;
      },
    );
  }

  function close(): Promise<void> {
    if (closingPromise) return closingPromise;
    // Synchronously seal admission so ZERO new claims or network tasks can start!
    closing = true;

    closingPromise = (async () => {
      // Begin close on Rust sessions to emit `work.cancel_task` and prevent new claims.
      const beginClosers: Promise<unknown>[] = [];
      if (subSession?.beginClose) {
        beginClosers.push(subSession.beginClose().catch(() => {}));
      }
      if (routesSession?.beginClose) {
        beginClosers.push(routesSession.beginClose().catch(() => {}));
      }
      if (beginClosers.length > 0) {
        await Promise.allSettled(beginClosers);
      }

      // Abort EVERY active fetch controller immediately.
      for (const ctrl of Array.from(subControllers.values())) {
        ctrl.abort();
      }
      for (const ctrl of Array.from(routeControllers.values())) {
        ctrl.abort();
      }

      // Cancel fact streams so fact pumps drain cleanly.
      try {
        await subFactsStream?.cancel?.();
      } catch {
        // Ignore stream cancel error during teardown
      }
      try {
        await routesFactsStream?.cancel?.();
      } catch {
        // Ignore stream cancel error during teardown
      }

      // Strictly await EVERY in-flight `takePendingWorkJson()` claim AND EVERY
      // aborted task / cancellation acknowledgement before resolving!
      while (inFlightClaims.size > 0 || inFlightTasks.size > 0) {
        await Promise.allSettled([...inFlightClaims, ...inFlightTasks]);
      }

      subControllers.clear();
      routeControllers.clear();
      subSession = null;
      subHooks = null;
      subFactsStream = null;
      routesSession = null;
      routesHooks = null;
      routesFactsStream = null;
    })();

    return closingPromise;
  }

  async function probeNodeIdentity(): Promise<
    { readonly ok: true; readonly nodeId: string | null } | { readonly ok: false; readonly error: UiError }
  > {
    if (closing) {
      return { ok: false, error: sanitizeManagementUiError("closed", false) };
    }
    const controller = new AbortController();
    const probeKey = `probe:${Date.now()}`;
    subControllers.set(probeKey, controller);
    try {
      const resp = await trackTask(
        callUnary(
          "ListSubscriptionProviderGroups",
          { workspaceId: options.workspaceId },
          controller,
        ),
      );
      const obj = isObject(resp) ? resp : {};
      const nodeId = parseOptionalString(getField(obj, "nodeId", "node_id"));
      const trimmed = nodeId ? nodeId.trim() : "";
      if (trimmed.length > 0) {
        boundNodeId = trimmed;
        return { ok: true, nodeId: trimmed };
      }
      return { ok: true, nodeId: null };
    } catch (error) {
      const uiError =
        error instanceof SanitizedManagementRpcError
          ? error.uiError
          : sanitizeManagementUiError("unavailable", true);
      return { ok: false, error: uiError };
    } finally {
      if (subControllers.get(probeKey) === controller) {
        subControllers.delete(probeKey);
      }
    }
  }

  function setBoundNodeId(nextNodeId: string): void {
    boundNodeId = nextNodeId.trim();
  }

  return {
    probeNodeIdentity,
    setBoundNodeId,
    attachSubscriptions,
    attachRoutes,
    pumpSubscriptionsWork,
    pumpRoutesWork,
    close,
  };
}
