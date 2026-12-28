/**
 * Lossless `UiSnapshotEnvelope` / `UiDispatchDecision` / 4-tuple `UiTaskRef` parsing,
 * monotonic domain cursor validation, error classification, and intent normalization.
 */

import {
  formatU64String,
  normalizeItemVersion,
  normalizeUndoToken,
  normalizeViewSpec,
  parseU64String,
} from "@trove/panels";
import type {
  ActionIntent,
  ActivitySnapshot,
  ComputedLayout,
  ConnectionSnapshot,
  InspectorIntent,
  InspectorSnapshot,
  ItemVersion,
  LayoutChrome,
  LayoutRect,
  Pane,
  RouteOpsIntent,
  SubscriptionOpsIntent,
  U64String,
  UiError,
  UiErrorCode,
  ViewEditorIntent,
  ViewEditorSnapshot,
  ViewRow,
  ViewSessionSnapshot,
  WorkspacePaneNode,
  WorkspaceSnapshot,
  WorkspaceTab,
} from "@trove/panels";
import { WEB_CAPABILITY_REASONS } from "../capabilities.ts";
import {
  normalizeLosslessU64,
  type HostTaskRef,
  type SnapshotDomain,
  type WebViewIntent,
  type WorkerSnapshotMap,
} from "./protocol.ts";
import {
  AUTHORITATIVE_ACTION_CATEGORIES,
  type WorkerDispatchDecision,
  type WorkerSnapshotEnvelope,
  type WorkerTaskRef,
} from "./runtime-types.ts";

export interface DomainCursor {
  handleId: number;
  rustInstanceId: string | null;
  hasPublishedRustEnvelope: boolean;
  rustSequence: bigint;
  rustGeneration: bigint;
  rustRevision: bigint;
  rustViewRevision: bigint;
  rustPendingRevision: bigint;
  rustEventCursor: bigint;
  overlaySeq: number;
}

export interface ParsedPendingDirective<W = Record<string, unknown>> {
  readonly task: WorkerTaskRef;
  readonly hostTask: HostTaskRef;
  readonly work: W;
}

export function parseLosslessBigInt(value: unknown, fieldName: string): bigint {
  if (typeof value === "bigint") {
    if (value < 0n || value > 0xffff_ffff_ffff_ffffn) {
      throw new RangeError(`${fieldName} out of u64 range`);
    }
    return value;
  }
  if (typeof value === "string") {
    return parseU64String(value);
  }
  if (typeof value === "number" && Number.isSafeInteger(value) && value >= 0) {
    return BigInt(value);
  }
  throw new RangeError(`Invalid u64 value for ${fieldName}: ${String(value)}`);
}

export function toU64String(value: bigint): U64String {
  return formatU64String(value);
}

/** Parse a canonical JSON-encoded Rust `UiSnapshotEnvelope` with lossless `u64` counters. */
export function parseUiSnapshotEnvelopeJson(rawJson: string): WorkerSnapshotEnvelope {
  const obj = JSON.parse(rawJson) as Record<string, unknown>;
  if (!obj || typeof obj !== "object" || Array.isArray(obj)) {
    throw new Error("Expected JSON object for UiSnapshotEnvelope");
  }
  const instanceId =
    typeof obj.instance_id === "string"
      ? obj.instance_id
      : typeof obj.instanceId === "string"
        ? obj.instanceId
        : "";
  if (!instanceId || typeof obj.json !== "string") {
    throw new Error("UiSnapshotEnvelope missing authoritative instance_id or json payload");
  }
  const decisionJson =
    typeof obj.decision_json === "string"
      ? obj.decision_json
      : typeof obj.decisionJson === "string"
        ? obj.decisionJson
        : null;
  return {
    instanceId,
    decisionJson,
    sequence: parseLosslessBigInt(obj.sequence ?? "0", "envelope.sequence"),
    revision: parseLosslessBigInt(obj.revision, "envelope.revision"),
    viewRevision: parseLosslessBigInt(
      obj.view_revision ?? obj.viewRevision ?? obj.revision,
      "envelope.view_revision",
    ),
    pendingRevision: parseLosslessBigInt(
      obj.pending_revision ?? obj.pendingRevision ?? "0",
      "envelope.pending_revision",
    ),
    eventCursor: parseLosslessBigInt(
      obj.event_cursor ?? obj.eventCursor ?? "0",
      "envelope.event_cursor",
    ),
    generation: parseLosslessBigInt(obj.generation ?? "0", "envelope.generation"),
    json: obj.json,
  };
}

/** Normalize a UniFFI `UiSnapshotEnvelope` record into strict `WorkerSnapshotEnvelope`. */
export function normalizeEnvelope(env: WorkerSnapshotEnvelope): WorkerSnapshotEnvelope {
  if (!env.instanceId) {
    throw new Error("UiSnapshotEnvelope missing authoritative instanceId");
  }
  return {
    instanceId: env.instanceId,
    decisionJson: env.decisionJson ?? null,
    sequence: parseLosslessBigInt(env.sequence ?? 0n, "envelope.sequence"),
    revision: parseLosslessBigInt(env.revision, "envelope.revision"),
    viewRevision: parseLosslessBigInt(env.viewRevision ?? env.revision, "envelope.viewRevision"),
    pendingRevision: parseLosslessBigInt(env.pendingRevision ?? 0n, "envelope.pendingRevision"),
    eventCursor: parseLosslessBigInt(env.eventCursor ?? 0n, "envelope.eventCursor"),
    generation: parseLosslessBigInt(env.generation ?? 0n, "envelope.generation"),
    json: env.json,
  };
}

/** Parse pure `UiDispatchDecision` JSON returned by coordinator `dispatch*Json`. */
export function parseUiDispatchDecisionJson(rawJson: string): WorkerDispatchDecision {
  const obj = JSON.parse(rawJson) as Record<string, unknown>;
  if (!obj || typeof obj !== "object" || Array.isArray(obj)) {
    throw new Error("Expected JSON object for UiDispatchDecision");
  }
  const instanceId =
    typeof obj.instance_id === "string"
      ? obj.instance_id
      : typeof obj.instanceId === "string"
        ? obj.instanceId
        : "";
  const admission = typeof obj.admission === "string" ? obj.admission : "";
  if (!instanceId || !admission) {
    throw new Error("UiDispatchDecision missing authoritative instance_id or admission");
  }
  const rawFacts = obj.facts_json ?? obj.factsJson;
  const factsJson = Array.isArray(rawFacts)
    ? rawFacts.filter((item): item is string => typeof item === "string")
    : [];
  return {
    admission,
    instanceId,
    sequence: parseLosslessBigInt(obj.sequence ?? "0", "decision.sequence"),
    revision: parseLosslessBigInt(obj.revision, "decision.revision"),
    viewRevision: parseLosslessBigInt(
      obj.view_revision ?? obj.viewRevision ?? obj.revision,
      "decision.view_revision",
    ),
    pendingRevision: parseLosslessBigInt(
      obj.pending_revision ?? obj.pendingRevision ?? "0",
      "decision.pending_revision",
    ),
    eventCursor: parseLosslessBigInt(
      obj.event_cursor ?? obj.eventCursor ?? "0",
      "decision.event_cursor",
    ),
    factsJson,
  };
}

export function taskRefToHostTaskRef(task: WorkerTaskRef): HostTaskRef {
  return {
    instanceId: task.instanceId,
    sessionId: task.sessionId,
    generation: toU64String(task.generation),
    taskId: toU64String(task.taskId),
  };
}

export function hostTaskRefToWorkerTaskRef(task: HostTaskRef): WorkerTaskRef {
  return {
    instanceId: task.instanceId,
    sessionId: task.sessionId,
    generation: parseLosslessBigInt(task.generation, "task.generation"),
    taskId: parseLosslessBigInt(task.taskId, "task.taskId"),
  };
}

export function parseTaskRefsJson(rawJson: string): WorkerTaskRef[] {
  const raw = JSON.parse(rawJson) as unknown;
  if (!Array.isArray(raw)) return [];
  const out: WorkerTaskRef[] = [];
  for (const item of raw) {
    if (!item || typeof item !== "object" || Array.isArray(item)) continue;
    const rec = item as Record<string, unknown>;
    const instanceId =
      typeof rec.instance_id === "string"
        ? rec.instance_id
        : typeof rec.instanceId === "string"
          ? rec.instanceId
          : "";
    const sessionId =
      typeof rec.session_id === "string"
        ? rec.session_id
        : typeof rec.sessionId === "string"
          ? rec.sessionId
          : "";
    if (!instanceId) continue;
    try {
      out.push({
        instanceId,
        sessionId,
        generation: parseLosslessBigInt(rec.generation ?? "0", "taskRef.generation"),
        taskId: parseLosslessBigInt(rec.task_id ?? rec.taskId, "taskRef.task_id"),
      });
    } catch {
      // Ignore malformed task refs
    }
  }
  return out;
}

export function formatTaskKey(task: Pick<HostTaskRef, "instanceId" | "sessionId" | "generation" | "taskId">): string {
  return `${task.instanceId}\0${task.sessionId}\0${task.generation}\0${task.taskId}`;
}

export function parsePendingDirectives<W = Record<string, unknown>>(
  raw: unknown,
  fallbackInstanceId?: string,
): ParsedPendingDirective<W>[] {
  if (!Array.isArray(raw)) return [];
  const out: ParsedPendingDirective<W>[] = [];
  for (const item of raw) {
    if (!item || typeof item !== "object" || Array.isArray(item)) continue;
    const rec = item as Record<string, unknown>;
    const instanceId =
      typeof rec.instance_id === "string" && rec.instance_id.length > 0
        ? rec.instance_id
        : typeof rec.instanceId === "string" && rec.instanceId.length > 0
          ? rec.instanceId
          : (fallbackInstanceId ?? "");
    const sessionId =
      typeof rec.session_id === "string"
        ? rec.session_id
        : typeof rec.sessionId === "string"
          ? rec.sessionId
          : "";
    if (!instanceId || !rec.work || typeof rec.work !== "object") continue;
    try {
      const task: WorkerTaskRef = {
        instanceId,
        sessionId,
        generation: parseLosslessBigInt(rec.generation ?? "0", "directive.generation"),
        taskId: parseLosslessBigInt(rec.task_id ?? rec.taskId, "directive.task_id"),
      };
      out.push({
        task,
        hostTask: taskRefToHostTaskRef(task),
        work: rec.work as W,
      });
    } catch {
      // Ignore malformed directives
    }
  }
  return out;
}

/**
 * Validate whether an incoming `UiSnapshotEnvelope` advances `cursor` strictly.
 * Drops stale `instance_id`, lower `generation`, lower `sequence`, or non-increasing `revision`.
 */
export function isEnvelopeFresh(
  cursor: DomainCursor,
  env: WorkerSnapshotEnvelope,
  expectedInstanceId?: string | null,
): boolean {
  if (!env.instanceId) return false;
  if (expectedInstanceId && env.instanceId !== expectedInstanceId) return false;
  if (cursor.rustInstanceId !== null && env.instanceId !== cursor.rustInstanceId) return false;
  if (!cursor.hasPublishedRustEnvelope) return true;
  if (env.generation < cursor.rustGeneration) return false;
  if (env.sequence < cursor.rustSequence) return false;
  if (env.revision <= cursor.rustRevision) return false;
  return true;
}

export function cursorKey(domain: SnapshotDomain, sessionKey?: string): string {
  return sessionKey ? `${domain}:${sessionKey}` : domain;
}

export class HostCapabilityError extends Error {
  readonly code: UiErrorCode;
  constructor(code: UiErrorCode, message: string) {
    super(message);
    this.name = "HostCapabilityError";
    this.code = code;
  }
}

export function classifyError(error: unknown): UiError {
  if (error instanceof HostCapabilityError) {
    return { code: error.code, message: error.message };
  }
  if (typeof error === "object" && error !== null && "code" in error && "message" in error) {
    const uiErr = error as UiError;
    return {
      code: uiErr.code,
      message: String(uiErr.message),
      ...(uiErr.error_id !== undefined ? { error_id: uiErr.error_id } : {}),
      ...(uiErr.retryable !== undefined ? { retryable: uiErr.retryable } : {}),
    };
  }
  const variant =
    typeof error === "object" && error !== null && "variant" in error
      ? String((error as { variant?: unknown }).variant ?? "")
      : "";
  const message = error instanceof Error ? error.message : String(error);
  const combined = `${variant} ${message}`.toLowerCase();
  if (combined.includes("unauthenticated") || combined.includes("401")) {
    return { code: "unauthenticated", message };
  }
  if (combined.includes("permissiondenied") || combined.includes("permission_denied") || combined.includes("403")) {
    return { code: "permission_denied", message };
  }
  if (combined.includes("closed")) return { code: "closed", message };
  if (combined.includes("cancel")) return { code: "cancelled", message };
  if (combined.includes("unsupported")) return { code: "unsupported", message };
  if (combined.includes("versionchanged") || combined.includes("version_changed")) {
    return { code: "version_changed", message };
  }
  if (combined.includes("conflict")) return { code: "conflict", message };
  if (combined.includes("notfound") || combined.includes("not_found")) {
    return { code: "not_found", message };
  }
  if (combined.includes("invalidinput") || combined.includes("invalid_argument")) {
    return { code: "invalid_argument", message };
  }
  if (combined.includes("failedprecondition") || combined.includes("failed_precondition")) {
    return { code: "failed_precondition", message };
  }
  if (combined.includes("unavailable") || combined.includes("offline")) {
    return { code: "unavailable", message, retryable: true };
  }
  return { code: "internal", message };
}

export function isAuthRevocationError(error: unknown, uiError: UiError): boolean {
  if (error instanceof HostCapabilityError) return false;
  return uiError.code === "unauthenticated" || uiError.code === "permission_denied";
}

export function sanitizeManagementUiError(code: UiErrorCode, retryable = false): UiError {
  switch (code) {
    case "unauthenticated":
      return { code, message: "Remote management authentication failed or credentials were revoked", retryable: false };
    case "permission_denied":
      return { code, message: "Remote management authorization was denied for this request", retryable: false };
    case "invalid_argument":
      return { code, message: "Management request arguments were rejected", retryable: false };
    case "failed_precondition":
      return { code, message: "Management operation precondition was not satisfied", retryable: false };
    case "not_found":
      return { code, message: "Requested remote management resource was not found", retryable: false };
    case "deadline_exceeded":
      return { code, message: "Remote management request timed out", retryable: true };
    case "cancelled":
      return { code, message: "Remote management request was cancelled", retryable: false };
    case "unavailable":
      return { code, message: "Remote management endpoint is unavailable", retryable };
    default:
      return { code, message: "Remote management operation failed", retryable };
  }
}

export function extractRevocationErrorFromSnapshot<K extends SnapshotDomain>(
  domain: K,
  snapshot: WorkerSnapshotMap[K],
): UiError | null {
  if (domain === "connection") {
    const conn = snapshot as ConnectionSnapshot;
    if (conn.phase === "unauthorized") {
      return conn.last_error ?? { code: "unauthenticated", message: WEB_CAPABILITY_REASONS.UNAUTHORIZED_WRITE };
    }
    if (conn.last_error?.code === "unauthenticated" || conn.last_error?.code === "permission_denied") {
      return conn.last_error;
    }
    return null;
  }
  if (domain === "view") {
    const view = snapshot as ViewSessionSnapshot;
    if (view.phase.phase === "permission_denied") {
      return { code: "permission_denied", message: WEB_CAPABILITY_REASONS.UNAUTHORIZED_WRITE };
    }
    if (
      view.phase.phase === "error" &&
      (view.phase.error.code === "permission_denied" || view.phase.error.code === "unauthenticated")
    ) {
      return view.phase.error;
    }
    return null;
  }
  if (domain === "inspector") {
    const insp = snapshot as InspectorSnapshot;
    if (insp.phase.phase === "permission_denied") {
      return { code: "permission_denied", message: WEB_CAPABILITY_REASONS.UNAUTHORIZED_WRITE };
    }
    if (
      insp.phase.phase === "error" &&
      (insp.phase.error.code === "permission_denied" || insp.phase.error.code === "unauthenticated")
    ) {
      return insp.phase.error;
    }
    return null;
  }
  if (domain === "editor" && snapshot !== null) {
    const ed = snapshot as ViewEditorSnapshot;
    if (
      ed.phase.phase === "error" &&
      (ed.phase.error.code === "permission_denied" || ed.phase.error.code === "unauthenticated")
    ) {
      return ed.phase.error;
    }
    return null;
  }
  if (domain === "activity") {
    const act = snapshot as ActivitySnapshot;
    if (act.last_error?.code === "permission_denied" || act.last_error?.code === "unauthenticated") {
      return act.last_error;
    }
    return null;
  }
  return null;
}

export function normalizeViewIntentForWire(intent: WebViewIntent): Record<string, unknown> {
  if (intent.kind === "change_query") {
    return { ...intent, spec: normalizeViewSpec(intent.spec) };
  }
  return intent as unknown as Record<string, unknown>;
}

export function normalizeActionIntentForWire(intent: ActionIntent): ActionIntent {
  if (intent.kind === "rate_work") {
    return {
      ...intent,
      expected_version: intent.expected_version != null ? normalizeItemVersion(intent.expected_version) : null,
    };
  }
  if (intent.kind === "dispatch_undo") {
    return { ...intent, undo_token: normalizeUndoToken(intent.undo_token) };
  }
  if (intent.kind === "dispatch") {
    const authoritative = AUTHORITATIVE_ACTION_CATEGORIES[intent.action_key];
    return {
      ...intent,
      category: authoritative ?? intent.category,
      frozen:
        intent.frozen.expected_version != null
          ? { ...intent.frozen, expected_version: normalizeItemVersion(intent.frozen.expected_version) }
          : intent.frozen,
    };
  }
  return intent;
}

export function normalizeInspectorIntentForWire(intent: InspectorIntent): InspectorIntent {
  if (intent.kind === "work_rating_updated") {
    return {
      ...intent,
      new_version: intent.new_version != null ? normalizeItemVersion(intent.new_version) : null,
    };
  }
  return intent;
}

export function normalizeEditorIntentForWire(intent: ViewEditorIntent): ViewEditorIntent {
  if (intent.kind === "resolve_conflict_rebase_retry") {
    return { ...intent, resolved_spec: normalizeViewSpec(intent.resolved_spec) };
  }
  return intent;
}

export function normalizeSubscriptionIntentForWire(
  intent: SubscriptionOpsIntent,
): SubscriptionOpsIntent {
  if (
    intent.kind === "update_subscription" ||
    intent.kind === "run_now" ||
    intent.kind === "withdraw_pending_run_now"
  ) {
    return {
      ...intent,
      expected_revision: normalizeLosslessU64(
        intent.expected_revision,
        `${intent.kind}.expected_revision`,
      ),
    };
  }
  return intent;
}

export function isWriteEditorIntent(intent: ViewEditorIntent): boolean {
  return (
    intent.kind === "save" ||
    intent.kind === "save_as" ||
    intent.kind === "retry_pending_save_as" ||
    intent.kind === "resolve_conflict_rebase_retry" ||
    intent.kind === "re_randomize"
  );
}

export function isMutatingSubscriptionIntent(intent: SubscriptionOpsIntent): boolean {
  return (
    intent.kind === "create_subscription" ||
    intent.kind === "edit_subscription_draft" ||
    intent.kind === "update_subscription" ||
    intent.kind === "toggle_enabled" ||
    intent.kind === "run_now" ||
    intent.kind === "withdraw_pending_run_now" ||
    intent.kind === "request_paid_sync_preview" ||
    intent.kind === "confirm_apply_paid_sync"
  );
}

export function isMutatingRouteIntent(intent: RouteOpsIntent): boolean {
  return (
    intent.kind === "subscribe_route_feed" ||
    intent.kind === "import_route_feed" ||
    intent.kind === "refresh_route_feed" ||
    intent.kind === "enable_route_node" ||
    intent.kind === "put_route_pool" ||
    intent.kind === "set_provider_override" ||
    intent.kind === "clear_provider_override"
  );
}

export function hasNonEmptyVersion(version: ItemVersion | null | undefined): version is ItemVersion {
  return Array.isArray(version) && version.length > 0;
}

export function collectWorkspacePanes(node: WorkspacePaneNode, out: Pane[] = []): Pane[] {
  if (node.node === "leaf") {
    out.push(node);
    return out;
  }
  collectWorkspacePanes(node.first, out);
  collectWorkspacePanes(node.second, out);
  return out;
}

export function findFirstViewPaneInWorkspace(ws: WorkspaceSnapshot): {
  readonly paneId: string;
  readonly sessionId: string;
  readonly viewId: string;
} | null {
  const activeTab = ws.tabs[ws.active_tab_id];
  const orderedTabs = activeTab
    ? [activeTab, ...Object.values(ws.tabs).filter((t) => t.tab_id !== activeTab.tab_id)]
    : Object.values(ws.tabs);
  for (const tab of orderedTabs) {
    for (const pane of collectWorkspacePanes(tab.root)) {
      if (pane.kind.kind === "view") {
        return {
          paneId: pane.pane_id,
          sessionId: pane.kind.session_id || pane.pane_id,
          viewId: pane.kind.context.view_id,
        };
      }
    }
  }
  return null;
}

export function findRowInView(
  snapshot: ViewSessionSnapshot,
  predicate: (row: ViewRow) => boolean,
): ViewRow | null {
  for (const row of snapshot.rows ?? []) {
    if (predicate(row)) return row;
  }
  const nav = snapshot.column_navigator;
  if (nav) {
    if (nav.inspector_file && predicate(nav.inspector_file)) return nav.inspector_file;
    for (const col of nav.columns ?? []) {
      for (const row of col.rows ?? []) {
        if (predicate(row)) return row;
      }
    }
  }
  return null;
}

export function computeFallbackLayout(
  tab: WorkspaceTab | undefined,
  bounds: LayoutRect,
  chrome: LayoutChrome,
): ComputedLayout {
  if (!tab) {
    return {
      content_bounds: bounds,
      panes: {},
      dividers: [],
      degradation: {
        any_search_collapsed: false,
        any_list_columns_collapsed: false,
        any_ancestor_columns_collapsed: false,
        stacked_subtrees: [],
      },
    };
  }
  const list = collectWorkspacePanes(tab.root);
  const panes: Record<string, ComputedLayout["panes"][string]> = {};
  const count = Math.max(1, list.length);
  const widthEach = Math.max(1, bounds.width / count);
  list.forEach((pane, idx) => {
    const isMax = Boolean(tab.maximized_pane_id);
    const hidden = isMax && tab.maximized_pane_id !== pane.pane_id;
    const frame: LayoutRect = isMax
      ? { x: bounds.x, y: bounds.y, width: bounds.width, height: bounds.height }
      : { x: bounds.x + idx * widthEach, y: bounds.y, width: widthEach, height: bounds.height };
    const contentFrame: LayoutRect =
      pane.kind.kind === "view"
        ? {
            x: frame.x,
            y: frame.y + chrome.toolbar_height,
            width: frame.width,
            height: Math.max(0, frame.height - chrome.toolbar_height),
          }
        : frame;
    panes[pane.pane_id] = {
      pane_id: pane.pane_id,
      frame,
      content_frame: contentFrame,
      degradation: {
        collapsed_search_and_secondary_tools: frame.width < chrome.search_collapse_width,
        collapsed_secondary_list_columns: frame.width < 520,
        collapsed_distant_ancestor_columns: frame.width < chrome.column_ancestor_collapse_width,
        stacked_hidden: hidden,
      },
    };
  });
  return {
    content_bounds: bounds,
    panes,
    dividers: [],
    degradation: {
      any_search_collapsed: false,
      any_list_columns_collapsed: false,
      any_ancestor_columns_collapsed: false,
      stacked_subtrees: [],
    },
  };
}
