/**
 * Single source of truth for Electron main <-> preload <-> renderer IPC contracts.
 *
 * Security & correctness invariants:
 * - Only narrow typed `UiSnapshotEnvelope` cursors, pure `UiDispatchDecision` responses,
 *   coordinator intents, and lightweight `trove-media://` URL descriptors cross IPC.
 * - Every wire `u64` ordering counter (`sequence`, `revision`, `viewRevision`,
 *   `pendingRevision`, `eventCursor`, `generation`, `baseRevision`) is encoded
 *   losslessly as a canonical decimal `U64String` (`^(0|[1-9][0-9]*)$`, `0..=u64::MAX`)
 *   so values above `2^53` never truncate across JS / Electron IPC.
 * - Permission ceilings, management authorization, and the single SQLite client-state
 *   path are owned strictly by the trusted Main Process and rejected if supplied by renderer.
 * - Host-only authorization-mutating intents are strictly rejected on renderer `dispatch()`.
 * - Raw media bytes and sensitive management error details NEVER cross IPC.
 */

export const IPC_CHANNELS = Object.freeze({
  // Request / response (ipcMain.handle <-> ipcRenderer.invoke)
  CONNECT: "trove:connect",
  DISCONNECT: "trove:disconnect",
  GET_CAPABILITIES: "trove:get-capabilities",
  GET_SNAPSHOT: "trove:get-snapshot",
  DISPATCH: "trove:dispatch",
  COMPUTE_WORKSPACE_LAYOUT: "trove:compute-workspace-layout",
  OPEN_BATCH_VIEW: "trove:open-batch-view",
  SET_VIEWPORT_ANCHOR: "trove:set-viewport-anchor",
  RELOAD_VIEW_DEFINITION: "trove:reload-view-definition",
  DISPATCH_VIEW_ROW_ACTION: "trove:dispatch-view-row-action",
  OPEN_MEDIA_FROM_VIEW: "trove:open-media-from-view",
  OPEN_MEDIA_SEQUENCE_FROM_VIEW: "trove:open-media-sequence-from-view",
  OPEN_VIEW_EDITOR: "trove:open-view-editor",
  CLOSE_VIEW_EDITOR: "trove:close-view-editor",
  RECONCILE_PENDING_SAVE_AS: "trove:reconcile-pending-save-as",
  LOOKUP_WORK_RATING_CONTEXT: "trove:lookup-work-rating-context",
  RECONCILE_PANES: "trove:reconcile-panes",
  REPORT_PANE_THUMBNAIL_RANGE: "trove:report-pane-thumbnail-range",
  LOAD_LIST_COLUMN_PREFERENCES: "trove:load-list-column-preferences",
  SAVE_LIST_COLUMN_PREFERENCES: "trove:save-list-column-preferences",
  REQUEST_THUMBNAIL: "trove:request-thumbnail",

  // Push notifications / close handshake (webContents.send <-> ipcRenderer.on / ipcMain.on)
  SNAPSHOT_BATCH: "trove:snapshot-batch",
  HOST_ERROR: "trove:host-error",
  PREPARE_CLOSE: "trove:prepare-close",
  ACKNOWLEDGE_CLOSE: "trove:acknowledge-close",
});

export const UI_DOMAINS = Object.freeze([
  "app",
  "workspace",
  "view",
  "mediaStage",
  "inspector",
  "actionCenter",
  "viewEditor",
  "connection",
  "thumbnails",
  "activity",
  "subscriptions",
  "routes",
]);

export const SINGLETON_DOMAINS = Object.freeze([
  "workspace",
  "inspector",
  "actionCenter",
  "viewEditor",
  "connection",
  "thumbnails",
  "activity",
  "subscriptions",
  "routes",
]);

export const PANE_DOMAINS = Object.freeze(["view", "mediaStage"]);

export const CONNECT_MODES = Object.freeze([
  "daemon",
  "openExisting",
  "initializeLocal",
]);

/**
 * Fields that belong strictly to trusted Main Process host policy or host storage
 * layout and MUST NEVER be accepted from an untrusted renderer `connect(config)` call.
 */
export const FORBIDDEN_RENDERER_CONNECT_FIELDS = Object.freeze([
  // Host-owned permission & capability ceilings
  "readOnlyCeiling",
  "read_only_ceiling",
  "canWriteViews",
  "can_write_views",
  "localManagement",
  "local_management",
  "remoteManagement",
  "remote_management",
  "managementNodeId",
  "management_node_id",
  "canControlJobs",
  "can_control_jobs",
  "canManageSubscriptions",
  "can_manage_subscriptions",
  "canManageRoutes",
  "can_manage_routes",
  "canPublishMounts",
  "can_publish_mounts",
  // Host-owned persistence paths & workspace snapshot bytes
  "clientStateDbPath",
  "client_state_db_path",
  "workspaceStorePath",
  "workspace_store_path",
  "commandStorePath",
  "command_store_path",
  "persistedWorkspaceJson",
  "persisted_workspace_json",
  "pendingSaveAsLedgerPath",
  "pending_save_as_ledger_path",
]);

/**
 * Normalized snake_case intent tags that mutate host capability ceilings or target
 * bindings and are strictly forbidden from renderer IPC `dispatch()`.
 */
export const FORBIDDEN_RENDERER_INTENT_KINDS = Object.freeze([
  "set_read_only_ceiling",
  "set_write_authorization",
  "set_rating_capabilities",
  "set_permissions",
  "set_management_capabilities",
  "update_capabilities",
  "set_node_id",
  "set_can_manage",
  "revoke_authorization",
]);

const FORBIDDEN_RENDERER_INTENT_SET = new Set(FORBIDDEN_RENDERER_INTENT_KINDS);
const UI_DOMAIN_SET = new Set(UI_DOMAINS);
const PANE_DOMAIN_SET = new Set(PANE_DOMAINS);
const CONNECT_MODE_SET = new Set(CONNECT_MODES);
const CONTROL_CHAR_RE = /[\u0000-\u001f\u007f]/;
const THUMBNAIL_DERIVATION_KINDS = new Set(["image_preview", "video_poster", "comic_cover"]);
const THUMBNAIL_PIXEL_TIERS = new Set(["small", "medium", "large"]);
const LAYOUT_CHROME_KEYS = Object.freeze([
  "sidebar_width",
  "divider_thickness",
  "outer_padding",
  "pane_border",
  "toolbar_height",
  "section_header_height",
  "list_row_height",
  "min_view_width",
  "min_media_width",
  "min_pane_height",
  "search_collapse_width",
  "column_ancestor_collapse_width",
]);
const LAYOUT_CHROME_KEY_SET = new Set(LAYOUT_CHROME_KEYS);
const DEFAULT_LAYOUT_CHROME = Object.freeze({
  sidebar_width: 0,
  divider_thickness: 1,
  outer_padding: 0,
  pane_border: 0,
  toolbar_height: 36,
  section_header_height: 24,
  list_row_height: 36,
  min_view_width: 300,
  min_media_width: 360,
  min_pane_height: 200,
  search_collapse_width: 460,
  column_ancestor_collapse_width: 560,
});

export const SENSITIVE_ERROR_DOMAINS = Object.freeze(
  new Set(["routes", "subscriptions", "activity", "management"]),
);

export const SENSITIVE_ERROR_PHASES = Object.freeze(
  new Set([
    "managementWork",
    "attachPairedManagement",
    "attachManagement",
    "managementStream",
    "managementDispatch",
  ]),
);

const STATIC_SENSITIVE_ERROR_MESSAGES = Object.freeze({
  PERMISSION_DENIED: "Permission denied for management operation.",
  UNAUTHENTICATED: "Management authentication is required.",
  NOT_FOUND: "Requested management resource was not found.",
  CONFLICT: "Management operation conflicted with current state.",
  VERSION_CHANGED: "Target revision changed before management operation completed.",
  FAILED_PRECONDITION: "Management precondition was not satisfied.",
  UNAVAILABLE: "Management service is unavailable.",
  UNSUPPORTED: "Management operation is not supported in this mode.",
  SESSION_CLOSED: "Management session is closed.",
  HOST_CLOSED: "Host is shutting down.",
  CANCELLED: "Management operation was cancelled.",
  INVALID_INPUT: "Invalid management request.",
  MANAGEMENT_WORK_FAILED: "Management operation failed.",
});

export const DEFAULT_SINGLETON_HANDLE_ID = "default";
export const MAX_HANDLE_ID_LENGTH = 256;

// Lossless canonical U64String helpers (0..=u64::MAX, never clamps above 2^53).
export const MAX_U64_BIGINT = 18446744073709551615n;
const CANONICAL_U64_RE = /^(0|[1-9][0-9]{0,19})$/;

function makeContractError(code, message) {
  const error = new Error(message);
  error.code = code;
  return error;
}

export function isCanonicalU64String(value) {
  return (
    typeof value === "string" &&
    CANONICAL_U64_RE.test(value) &&
    BigInt(value) <= MAX_U64_BIGINT
  );
}

export function parseU64String(value) {
  if (!isCanonicalU64String(value)) {
    throw new RangeError(`Expected canonical decimal u64 string, got ${JSON.stringify(value)}`);
  }
  return BigInt(value);
}

export function toU64BigInt(value) {
  if (typeof value === "bigint") {
    if (value < 0n || value > MAX_U64_BIGINT) {
      throw new RangeError(`u64 bigint out of range: ${value.toString()}`);
    }
    return value;
  }
  if (typeof value === "string") {
    return parseU64String(value);
  }
  if (typeof value === "number" && Number.isSafeInteger(value) && value >= 0) {
    return BigInt(value);
  }
  throw new RangeError(`Expected lossless u64 (bigint, safe integer, or canonical U64String), got ${String(value)}`);
}

export function formatU64String(value) {
  return toU64BigInt(value).toString(10);
}

export function compareU64String(a, b) {
  const lhs = parseU64String(a);
  const rhs = parseU64String(b);
  return lhs < rhs ? -1 : lhs > rhs ? 1 : 0;
}

export function isUiDomain(domain) {
  return typeof domain === "string" && UI_DOMAIN_SET.has(domain);
}

export function isPaneDomain(domain) {
  return typeof domain === "string" && PANE_DOMAIN_SET.has(domain);
}

export function assertUiDomain(domain) {
  if (!isUiDomain(domain)) {
    throw new TypeError(`Invalid Trove UI domain: ${String(domain)}`);
  }
  return domain;
}

export function assertPaneDomain(domain) {
  if (!isPaneDomain(domain)) {
    throw new TypeError(`Invalid Trove pane domain: ${String(domain)}`);
  }
  return domain;
}

export function normalizeHandleId(domain, handleId) {
  assertUiDomain(domain);
  if (handleId == null || handleId === "") {
    if (isPaneDomain(domain)) {
      throw new TypeError(`Pane domain "${domain}" requires a non-empty handleId/paneId`);
    }
    return DEFAULT_SINGLETON_HANDLE_ID;
  }
  if (typeof handleId !== "string") {
    throw new TypeError("handleId must be a non-empty string up to 256 characters");
  }
  const trimmed = handleId.trim();
  if (
    trimmed.length === 0 ||
    handleId.length > MAX_HANDLE_ID_LENGTH ||
    CONTROL_CHAR_RE.test(handleId)
  ) {
    throw new TypeError(
      `handleId must be a non-empty string up to ${MAX_HANDLE_ID_LENGTH} characters without control characters`,
    );
  }
  return trimmed;
}

export function snapshotKey(domain, handleId = DEFAULT_SINGLETON_HANDLE_ID) {
  return `${assertUiDomain(domain)}:${normalizeHandleId(domain, handleId)}`;
}

/**
 * Construct a canonical ordered `UiSnapshotEnvelope` cursor delivered over IPC
 * with lossless `U64String` counters.
 */
export function createSnapshotCursor({
  domain,
  handleId = DEFAULT_SINGLETON_HANDLE_ID,
  instanceId = "",
  sessionInstanceId,
  sequence = "0",
  generation = "0",
  revision = "0",
  viewRevision = "0",
  pendingRevision = "0",
  eventCursor = "0",
  payloadJson = "{}",
  emittedAtMs = Date.now(),
  mediaStream,
  thumbnailUrls,
  rowPatch,
}) {
  const normalizedDomain = assertUiDomain(domain);
  const normalizedHandleId = normalizeHandleId(normalizedDomain, handleId);
  if (typeof instanceId !== "string") {
    throw new TypeError("Snapshot instanceId must be a string");
  }
  if (typeof payloadJson !== "string") {
    throw new TypeError("Snapshot payloadJson must be a JSON string");
  }
  if (!Number.isSafeInteger(emittedAtMs) || emittedAtMs < 0) {
    throw new RangeError("emittedAtMs must be a non-negative safe integer");
  }
  const cursor = {
    domain: normalizedDomain,
    handleId: normalizedHandleId,
    instanceId,
    sequence: formatU64String(sequence),
    generation: formatU64String(generation),
    revision: formatU64String(revision),
    viewRevision: formatU64String(viewRevision),
    pendingRevision: formatU64String(pendingRevision),
    eventCursor: formatU64String(eventCursor),
    payloadJson,
    emittedAtMs,
  };
  if (sessionInstanceId !== undefined) {
    if (!Number.isSafeInteger(sessionInstanceId) || sessionInstanceId < 0) {
      throw new RangeError("sessionInstanceId must be a non-negative safe integer");
    }
    cursor.sessionInstanceId = sessionInstanceId;
  }
  if (mediaStream !== undefined) {
    cursor.mediaStream = mediaStream;
  }
  if (thumbnailUrls !== undefined) {
    cursor.thumbnailUrls = thumbnailUrls;
  }
  if (rowPatch !== undefined && rowPatch !== null) {
    cursor.rowPatch = {
      baseRevision: formatU64String(rowPatch.baseRevision),
      lists: rowPatch.lists,
    };
  }
  return cursor;
}

/**
 * Construct a pure `UiDispatchDecision` returned over IPC from `dispatch_*`
 * calls (NEVER embeds a renderable snapshot payload).
 */
export function createDispatchDecision({
  admission = "applied",
  instanceId = "",
  sequence = "0",
  revision = "0",
  viewRevision = "0",
  pendingRevision = "0",
  eventCursor = "0",
  factsJson = [],
}) {
  if (typeof admission !== "string" || admission.length === 0) {
    throw new TypeError("UiDispatchDecision admission must be a non-empty string");
  }
  if (typeof instanceId !== "string") {
    throw new TypeError("UiDispatchDecision instanceId must be a string");
  }
  if (!Array.isArray(factsJson)) {
    throw new TypeError("UiDispatchDecision factsJson must be an array");
  }
  return {
    admission,
    instanceId,
    sequence: formatU64String(sequence),
    revision: formatU64String(revision),
    viewRevision: formatU64String(viewRevision),
    pendingRevision: formatU64String(pendingRevision),
    eventCursor: formatU64String(eventCursor),
    factsJson: factsJson.map((entry) => (typeof entry === "string" ? entry : JSON.stringify(entry))),
  };
}

/**
 * Construct a coalesced snapshot batch envelope.
 */
export function createSnapshotBatch(seq, updates) {
  if (!Number.isSafeInteger(seq) || seq < 1) {
    throw new TypeError("Snapshot batch seq must be a positive safe integer");
  }
  if (!Array.isArray(updates)) {
    throw new TypeError("Snapshot batch updates must be an array");
  }
  return { seq, updates };
}

function assertNonEmptyString(value, fieldName) {
  if (typeof value !== "string" || value.trim().length === 0 || CONTROL_CHAR_RE.test(value)) {
    throw new TypeError(`${fieldName} must be a non-empty string`);
  }
  return value.trim();
}

function assertOptionalString(value, fieldName) {
  if (value == null) return null;
  if (typeof value !== "string" || CONTROL_CHAR_RE.test(value)) {
    throw new TypeError(`${fieldName} must be a string or null`);
  }
  return value;
}

function assertOptionalBoolean(value, fieldName) {
  if (value == null) return null;
  if (typeof value !== "boolean") {
    throw new TypeError(`${fieldName} must be a boolean or null`);
  }
  return value;
}

export function validateLocation(location) {
  if (location == null || location === "Local") {
    return { tag: "Local" };
  }
  if (typeof location !== "object") {
    throw new TypeError("location must be an object or 'Local'");
  }
  if (location.tag === "Local") {
    return { tag: "Local" };
  }
  if (location.tag === "Pair") {
    return {
      tag: "Pair",
      pairingId: assertNonEmptyString(location.pairingId, "location.pairingId"),
    };
  }
  throw new TypeError(`Unsupported library location tag: ${String(location.tag)}`);
}

/**
 * Validate trusted Main Process host policy (NEVER sourced from renderer IPC).
 */
export function validateHostPolicy(policy = {}) {
  if (!policy || typeof policy !== "object") {
    throw new TypeError("hostPolicy must be an object");
  }
  return Object.freeze({
    readOnlyCeiling: Boolean(policy.readOnlyCeiling),
    canWriteViews: assertOptionalBoolean(policy.canWriteViews, "hostPolicy.canWriteViews"),
    localManagement: assertOptionalBoolean(policy.localManagement, "hostPolicy.localManagement"),
    remoteManagement: assertOptionalBoolean(policy.remoteManagement, "hostPolicy.remoteManagement"),
    managementNodeId: assertOptionalString(policy.managementNodeId, "hostPolicy.managementNodeId"),
    canControlJobs: assertOptionalBoolean(policy.canControlJobs, "hostPolicy.canControlJobs"),
    canManageSubscriptions: assertOptionalBoolean(
      policy.canManageSubscriptions,
      "hostPolicy.canManageSubscriptions",
    ),
    canManageRoutes: assertOptionalBoolean(policy.canManageRoutes, "hostPolicy.canManageRoutes"),
    canPublishMounts: Boolean(policy.canPublishMounts),
  });
}

/**
 * Validate a renderer-supplied connect request.
 * Strictly rejects any permission/ceiling or host persistence file path fields.
 */
export function validateConnectRequest(request) {
  if (!request || typeof request !== "object") {
    throw new TypeError("connect request must be an object");
  }

  for (const field of FORBIDDEN_RENDERER_CONNECT_FIELDS) {
    if (Object.prototype.hasOwnProperty.call(request, field) && request[field] !== undefined) {
      throw makeContractError(
        "PermissionDenied",
        `Renderer connect request is not allowed to specify host-controlled field "${field}"`,
      );
    }
  }

  const mode = request.mode;
  if (typeof mode !== "string" || !CONNECT_MODE_SET.has(mode)) {
    throw new TypeError(`Unsupported connect mode: ${String(mode)}`);
  }
  const workspaceId = assertNonEmptyString(request.workspaceId, "workspaceId");
  const nodeId = assertNonEmptyString(request.nodeId ?? "electron-main", "nodeId");
  const normalized = {
    mode,
    workspaceId,
    nodeId,
    location: validateLocation(request.location),
    openViewEditorOnConnect: Boolean(request.openViewEditorOnConnect),
    existingViewId: assertOptionalString(request.existingViewId, "existingViewId"),
  };

  if (mode === "daemon") {
    normalized.platformSock = assertNonEmptyString(request.platformSock, "platformSock");
    normalized.managementSock = assertOptionalString(request.managementSock, "managementSock");
    normalized.fileGrantToken = assertOptionalString(request.fileGrantToken, "fileGrantToken");
  } else {
    normalized.root = assertNonEmptyString(request.root, "root");
  }
  return normalized;
}

/**
 * Normalize CamelCase / PascalCase / kebab-case intent names into snake_case
 * so allowlist/denylist checks cannot be bypassed by alternate casing.
 */
export function normalizeIntentTag(rawTag) {
  if (typeof rawTag !== "string") return "";
  return rawTag
    .trim()
    .replace(/([a-z0-9])([A-Z])/g, "$1_$2")
    .replace(/[-\s]+/g, "_")
    .toLowerCase();
}

/**
 * Parse and inspect a renderer-originated intent JSON payload, rejecting any
 * host-only capability, authorization, or node-retargeting intents.
 */
export function assertAllowedRendererIntent(intentJson) {
  if (typeof intentJson !== "string" || intentJson.trim().length === 0) {
    throw new TypeError("dispatch request requires non-empty intentJson or intent");
  }
  let parsed;
  try {
    parsed = JSON.parse(intentJson);
  } catch (error) {
    throw new TypeError(`Invalid intentJson payload: ${error?.message ?? String(error)}`);
  }
  if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) {
    throw new TypeError("intentJson must decode to a JSON object");
  }

  const candidates = [];
  if (typeof parsed.kind === "string") candidates.push(parsed.kind);
  if (typeof parsed.type === "string") candidates.push(parsed.type);
  if (parsed.intent && typeof parsed.intent === "object") {
    if (typeof parsed.intent.kind === "string") candidates.push(parsed.intent.kind);
    if (typeof parsed.intent.type === "string") candidates.push(parsed.intent.type);
  }

  for (const tag of candidates) {
    const normalized = normalizeIntentTag(tag);
    if (FORBIDDEN_RENDERER_INTENT_SET.has(normalized)) {
      throw makeContractError(
        "PermissionDenied",
        `Renderer is forbidden from dispatching host-only authorization intent "${normalized}"`,
      );
    }
  }
  return parsed;
}

const SUBSCRIPTION_REVISION_INTENT_KINDS = new Set([
  "update_subscription",
  "run_now",
  "withdraw_pending_run_now",
]);

export function validateDispatchRequest(request) {
  if (!request || typeof request !== "object") {
    throw new TypeError("dispatch request must be an object");
  }
  const domain = assertUiDomain(request.domain);
  const handleId = normalizeHandleId(domain, request.handleId ?? request.paneId);
  let intentJson = request.intentJson;
  if (intentJson == null && request.intent !== undefined) {
    intentJson = JSON.stringify(request.intent);
  }
  const parsed = assertAllowedRendererIntent(intentJson);
  if (domain === "subscriptions" && SUBSCRIPTION_REVISION_INTENT_KINDS.has(parsed.kind)) {
    if (!isCanonicalU64String(parsed.expected_revision)) {
      throw new TypeError(
        `Subscription intent "${parsed.kind}" requires canonical U64String expected_revision`,
      );
    }
  }
  return {
    domain,
    handleId,
    intentJson,
    flushImmediately: request.flushImmediately !== false,
  };
}

function assertFiniteNonNegative(value, fieldName) {
  if (typeof value !== "number" || !Number.isFinite(value) || value < 0) {
    throw new TypeError(`${fieldName} must be a finite non-negative number`);
  }
  return value;
}

export function validateComputeWorkspaceLayoutRequest(request) {
  if (!request || typeof request !== "object") {
    throw new TypeError("computeWorkspaceLayout request must be an object");
  }
  const bounds = request.bounds ?? request;
  if (!bounds || typeof bounds !== "object") {
    throw new TypeError("computeWorkspaceLayout requires a bounds object");
  }
  const width = assertFiniteNonNegative(bounds.width, "bounds.width");
  const height = assertFiniteNonNegative(bounds.height, "bounds.height");
  const x = bounds.x === undefined ? 0 : assertFiniteNonNegative(bounds.x, "bounds.x");
  const y = bounds.y === undefined ? 0 : assertFiniteNonNegative(bounds.y, "bounds.y");

  let chromeJson = null;
  if (request.chrome != null) {
    if (typeof request.chrome !== "object" || Array.isArray(request.chrome)) {
      throw new TypeError("chrome must be an object or null");
    }
    const merged = { ...DEFAULT_LAYOUT_CHROME };
    for (const [key, val] of Object.entries(request.chrome)) {
      if (val === undefined) continue;
      if (!LAYOUT_CHROME_KEY_SET.has(key)) {
        throw new TypeError(`Unsupported LayoutChrome field: ${key}`);
      }
      merged[key] = assertFiniteNonNegative(val, `chrome.${key}`);
    }
    chromeJson = JSON.stringify(merged);
  }

  return {
    bounds: { x, y, width, height },
    chromeJson,
  };
}

export function validateOpenBatchViewRequest(request) {
  if (!request || typeof request !== "object") {
    throw new TypeError("openBatchView request must be an object");
  }
  const paneId = normalizeHandleId("view", request.paneId ?? request.sessionId ?? request.handleId);
  let batchContextJson = request.batchContextJson;
  if (batchContextJson == null && request.batchContext !== undefined) {
    batchContextJson = JSON.stringify(request.batchContext);
  }
  if (typeof batchContextJson !== "string" || batchContextJson.trim().length === 0) {
    throw new TypeError("openBatchView requires batchContext or batchContextJson");
  }
  let parsed;
  try {
    parsed = JSON.parse(batchContextJson);
  } catch (error) {
    throw new TypeError(`Invalid batchContextJson: ${error?.message ?? String(error)}`);
  }
  if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) {
    throw new TypeError("batchContextJson must decode to a JSON object");
  }
  const runCommandId = assertNonEmptyString(parsed.run_command_id, "batchContext.run_command_id");
  if (!Array.isArray(parsed.work_ids)) {
    throw new TypeError("batchContext.work_ids must be an array");
  }
  const workIds = parsed.work_ids.map((id, i) =>
    assertNonEmptyString(id, `batchContext.work_ids[${i}]`),
  );
  const batchMemberIds = Array.isArray(parsed.batch_member_ids)
    ? parsed.batch_member_ids.map((id, i) =>
        assertNonEmptyString(id, `batchContext.batch_member_ids[${i}]`),
      )
    : [];
  const pendingSyncFileIds = Array.isArray(parsed.pending_sync_file_ids)
    ? parsed.pending_sync_file_ids.map((id, i) =>
        assertNonEmptyString(id, `batchContext.pending_sync_file_ids[${i}]`),
      )
    : [];
  return {
    paneId,
    runCommandId,
    workIds,
    batchMemberIds,
    pendingSyncFileIds,
    batchContextJson: JSON.stringify({
      run_command_id: runCommandId,
      work_ids: workIds,
      batch_member_ids: batchMemberIds,
      pending_sync_file_ids: pendingSyncFileIds,
      has_pending_sync: Boolean(parsed.has_pending_sync ?? pendingSyncFileIds.length > 0),
    }),
  };
}

export function validateSetViewportAnchorRequest(request) {
  if (!request || typeof request !== "object") {
    throw new TypeError("setViewportAnchor request must be an object");
  }
  const paneId = normalizeHandleId("view", request.paneId ?? request.sessionId ?? request.handleId);
  const firstVisibleRowId = assertOptionalString(
    request.firstVisibleRowId ?? request.first_visible_row_id,
    "firstVisibleRowId",
  );
  const rawVisible = request.visibleRowIds ?? request.visible_row_ids ?? [];
  if (!Array.isArray(rawVisible) || rawVisible.length > 2048) {
    throw new TypeError("visibleRowIds must be an array of at most 2048 row IDs");
  }
  const visibleRowIds = rawVisible.map((id, i) => assertNonEmptyString(id, `visibleRowIds[${i}]`));
  const pixelOffset = request.pixelOffset ?? request.pixel_offset ?? null;
  if (pixelOffset !== null && (!Number.isFinite(pixelOffset) || pixelOffset < 0)) {
    throw new TypeError("pixelOffset must be a finite non-negative number or null");
  }
  return {
    paneId,
    firstVisibleRowId,
    visibleRowIds,
    pixelOffset,
  };
}

export function validateReloadViewDefinitionRequest(request) {
  if (!request || typeof request !== "object") {
    throw new TypeError("reloadViewDefinition request must be an object");
  }
  const paneId = normalizeHandleId("view", request.paneId ?? request.sessionId ?? request.handleId);
  const viewId = assertNonEmptyString(request.viewId, "viewId");
  return { paneId, viewId };
}

export function validateDispatchViewRowActionRequest(request) {
  if (!request || typeof request !== "object") {
    throw new TypeError("dispatchViewRowAction request must be an object");
  }
  const paneId = normalizeHandleId("view", request.paneId ?? request.sessionId ?? request.handleId);
  const rowId = assertNonEmptyString(request.rowId, "rowId");
  const actionKey = assertNonEmptyString(request.actionKey, "actionKey");
  if (FORBIDDEN_RENDERER_INTENT_SET.has(normalizeIntentTag(actionKey))) {
    throw makeContractError(
      "PermissionDenied",
      `Renderer is forbidden from dispatching host-only action "${actionKey}"`,
    );
  }
  const commandId = assertNonEmptyString(request.commandId, "commandId");
  let payloadJson = assertOptionalString(request.payloadJson, "payloadJson");
  if (payloadJson == null && request.payload !== undefined) {
    payloadJson = JSON.stringify(request.payload);
  }
  if (payloadJson !== null && payloadJson.trim().length > 0) {
    try {
      JSON.parse(payloadJson);
    } catch (error) {
      throw new TypeError(`Invalid payloadJson: ${error?.message ?? String(error)}`);
    }
  }
  let target = null;
  if (request.target !== undefined && request.target !== null) {
    if (typeof request.target !== "object") {
      throw new TypeError("dispatchViewRowAction target must be an object");
    }
    const targetRowId = assertNonEmptyString(request.target.rowId ?? rowId, "target.rowId");
    if (targetRowId !== rowId) {
      throw new TypeError("dispatchViewRowAction target.rowId must match rowId");
    }
    const itemId = assertOptionalString(request.target.itemId, "target.itemId");
    const workId = assertOptionalString(request.target.workId, "target.workId");
    const bindingJson = assertOptionalString(request.target.bindingJson, "target.bindingJson");
    if (bindingJson !== null && bindingJson.trim().length > 0) {
      try {
        JSON.parse(bindingJson);
      } catch (error) {
        throw new TypeError(`Invalid target.bindingJson: ${error?.message ?? String(error)}`);
      }
    }
    target = {
      rowId: targetRowId,
      itemId,
      workId,
      bindingJson,
    };
  }
  return {
    paneId,
    rowId,
    actionKey,
    commandId,
    payloadJson,
    target,
  };
}

export function validateOpenMediaSequenceFromViewRequest(request) {
  if (!request || typeof request !== "object") {
    throw new TypeError("openMediaSequenceFromView request must be an object");
  }
  const paneId = normalizeHandleId("mediaStage", request.paneId ?? request.handleId);
  const viewPaneId = normalizeHandleId("view", request.viewPaneId ?? request.sessionId);
  const anchorRowId = assertOptionalString(request.anchorRowId ?? request.rowId, "anchorRowId");
  const rawMemberIdx = request.anchorMemberIndex ?? request.memberIndex ?? null;
  let anchorMemberIndex = null;
  if (rawMemberIdx !== null && rawMemberIdx !== undefined) {
    if (!Number.isSafeInteger(rawMemberIdx) || rawMemberIdx < 0) {
      throw new TypeError("anchorMemberIndex must be a non-negative safe integer or null");
    }
    anchorMemberIndex = rawMemberIdx;
  }
  const anchorFileId = assertOptionalString(request.anchorFileId, "anchorFileId");
  const rawLimit = request.pageLimit ?? null;
  let pageLimit = null;
  if (rawLimit !== null && rawLimit !== undefined) {
    if (!Number.isSafeInteger(rawLimit) || rawLimit < 1 || rawLimit > 128) {
      throw new TypeError("pageLimit must be an integer between 1 and 128");
    }
    pageLimit = rawLimit;
  }
  const tabId = assertOptionalString(request.tabId, "tabId");
  return {
    paneId,
    viewPaneId,
    anchorRowId,
    anchorMemberIndex,
    anchorFileId,
    pageLimit,
    tabId,
  };
}

export function validateOpenViewEditorRequest(request = {}) {
  if (request == null) {
    return { existingViewId: null };
  }
  if (typeof request !== "object" || Array.isArray(request)) {
    throw new TypeError("openViewEditor request must be an object");
  }
  for (const forbidden of ["canPublishMounts", "can_publish_mounts", "permissions"]) {
    if (Object.prototype.hasOwnProperty.call(request, forbidden) && request[forbidden] !== undefined) {
      throw makeContractError(
        "PermissionDenied",
        `Renderer openViewEditor request is not allowed to specify host-controlled field "${forbidden}"`,
      );
    }
  }
  const existingViewId = assertOptionalString(request.existingViewId, "existingViewId");
  return {
    existingViewId: existingViewId && existingViewId.trim().length > 0 ? existingViewId.trim() : null,
  };
}

export function validateLookupWorkRatingContextRequest(request) {
  if (!request || typeof request !== "object") {
    throw new TypeError("lookupWorkRatingContext request must be an object");
  }
  return {
    workId: assertNonEmptyString(request.workId, "workId"),
  };
}

export function validateOpenMediaFromViewRequest(request) {
  if (!request || typeof request !== "object") {
    throw new TypeError("openMediaFromView request must be an object");
  }
  const tabId = assertNonEmptyString(request.tabId, "tabId");
  const viewPaneId = normalizeHandleId("view", request.viewPaneId);
  let targetJson = assertOptionalString(request.targetJson, "targetJson");
  if (targetJson == null) {
    if (!request.target || typeof request.target !== "object") {
      throw new TypeError("openMediaFromView requires target or targetJson");
    }
    targetJson = JSON.stringify(request.target);
  } else {
    JSON.parse(targetJson);
  }
  return { tabId, viewPaneId, targetJson };
}

export function validateReportPaneThumbnailRangeRequest(request) {
  if (!request || typeof request !== "object") {
    throw new TypeError("reportPaneThumbnailRange request must be an object");
  }
  const paneId = normalizeHandleId("view", request.paneId);
  const visibleStart = request.visibleStart;
  const visibleEnd = request.visibleEnd;
  const prefetchPad = request.prefetchPad ?? 8;
  if (!Number.isSafeInteger(visibleStart) || visibleStart < 0) {
    throw new TypeError("visibleStart must be a non-negative safe integer");
  }
  if (!Number.isSafeInteger(visibleEnd) || visibleEnd < visibleStart) {
    throw new TypeError("visibleEnd must be an integer >= visibleStart");
  }
  if (!Number.isSafeInteger(prefetchPad) || prefetchPad < 0 || prefetchPad > 256) {
    throw new TypeError("prefetchPad must be an integer between 0 and 256");
  }
  const derivationKind = request.derivationKind ?? "image_preview";
  if (!THUMBNAIL_DERIVATION_KINDS.has(derivationKind)) {
    throw new TypeError(`Unsupported thumbnail derivationKind: ${String(derivationKind)}`);
  }
  const pixelTier = request.pixelTier ?? "small";
  if (!THUMBNAIL_PIXEL_TIERS.has(pixelTier)) {
    throw new TypeError(`Unsupported thumbnail pixelTier: ${String(pixelTier)}`);
  }
  return { paneId, visibleStart, visibleEnd, prefetchPad, derivationKind, pixelTier };
}

export function validateLoadListColumnPreferencesRequest(request) {
  if (!request || typeof request !== "object") {
    throw new TypeError("loadListColumnPreferences request must be an object");
  }
  return {
    viewKey: assertNonEmptyString(request.viewKey, "viewKey"),
  };
}

export function validateSaveListColumnPreferencesRequest(request) {
  if (!request || typeof request !== "object") {
    throw new TypeError("saveListColumnPreferences request must be an object");
  }
  const viewKey = assertNonEmptyString(request.viewKey, "viewKey");
  let prefsJson = assertOptionalString(request.prefsJson, "prefsJson");
  if (prefsJson == null) {
    if (!request.prefs || typeof request.prefs !== "object") {
      throw new TypeError("saveListColumnPreferences requires prefs or prefsJson");
    }
    prefsJson = JSON.stringify(request.prefs);
  } else {
    JSON.parse(prefsJson);
  }
  return { viewKey, prefsJson };
}

function validateThumbnailRequestItem(item, label) {
  if (!item || typeof item !== "object") {
    throw new TypeError(`${label} must be an object`);
  }
  if (!item.key || typeof item.key !== "object") {
    throw new TypeError(`${label}.key must be an object`);
  }
  const fileHash = assertNonEmptyString(item.key.file_hash ?? item.key.fileHash, `${label}.key.file_hash`);
  const derivationKind = assertNonEmptyString(
    item.key.derivation_kind ?? item.key.derivationKind,
    `${label}.key.derivation_kind`,
  );
  if (!THUMBNAIL_DERIVATION_KINDS.has(derivationKind)) {
    throw new TypeError(`Unsupported thumbnail derivation_kind: ${derivationKind}`);
  }
  const pixelTier = assertNonEmptyString(
    item.key.pixel_tier ?? item.key.pixelTier,
    `${label}.key.pixel_tier`,
  );
  if (!THUMBNAIL_PIXEL_TIERS.has(pixelTier)) {
    throw new TypeError(`Unsupported thumbnail pixel_tier: ${pixelTier}`);
  }
  const fileId = assertNonEmptyString(item.file_id ?? item.fileId, `${label}.file_id`);
  const expectedSize = item.expected_size ?? item.expectedSize;
  if (typeof expectedSize !== "number" || !Number.isSafeInteger(expectedSize) || expectedSize < 0) {
    throw new TypeError(`${label}.expected_size must be a non-negative safe integer`);
  }
  return {
    key: {
      file_hash: fileHash,
      derivation_kind: derivationKind,
      pixel_tier: pixelTier,
    },
    file_id: fileId,
    expected_size: expectedSize,
  };
}

export function validateRequestThumbnailRequest(request) {
  if (!request || typeof request !== "object") {
    throw new TypeError("requestThumbnail request must be an object");
  }
  const viewportId = assertNonEmptyString(
    request.viewportId ?? request.viewport_id,
    "viewportId",
  );
  if (viewportId.length > MAX_HANDLE_ID_LENGTH) {
    throw new TypeError(`viewportId exceeds max length ${MAX_HANDLE_ID_LENGTH}`);
  }
  const generation = formatU64String(request.generation);
  const rawVisible = request.visible ?? [];
  const rawPrefetch = request.prefetch ?? [];
  if (!Array.isArray(rawVisible) || rawVisible.length > 256) {
    throw new TypeError("visible must be an array of at most 256 thumbnail requests");
  }
  if (!Array.isArray(rawPrefetch) || rawPrefetch.length > 256) {
    throw new TypeError("prefetch must be an array of at most 256 thumbnail requests");
  }
  return {
    viewport_id: viewportId,
    generation,
    visible: rawVisible.map((item, i) => validateThumbnailRequestItem(item, `visible[${i}]`)),
    prefetch: rawPrefetch.map((item, i) => validateThumbnailRequestItem(item, `prefetch[${i}]`)),
  };
}

function classifyErrorCode(error, fallbackCode) {
  if (!error || typeof error !== "object") return fallbackCode;
  const raw =
    (typeof error.code === "string" && error.code) ||
    (typeof error.errorName === "string" && error.errorName) ||
    (typeof error.variant === "string" && error.variant) ||
    "";
  const normalized = normalizeIntentTag(raw).toUpperCase();
  if (!normalized) return fallbackCode;
  if (normalized === "CLOSED") return "SESSION_CLOSED";
  if (normalized === "UNIFFI_CANCELLED") return "CANCELLED";
  return normalized;
}

function redactPotentialSecrets(message) {
  return String(message)
    .replace(/\b(?:https?|wss?|trove-media):\/\/[^\s"'<>]+/gi, "[redacted-url]")
    .replace(/\b(?:bearer|token|authorization)\s*[:=]\s*[^\s,;]+/gi, "[redacted-credential]")
    .replace(/[\u0000-\u001f\u007f]/g, " ")
    .slice(0, 240);
}

/**
 * Strip stack traces, raw management errors, URLs, and credentials before sending
 * any error across IPC or `HOST_ERROR` to the renderer.
 *
 * For management/sensitive domains and phases, NEVER forwards `error.message` —
 * maps strictly to an allowlisted `{ code, message }` pair.
 */
export function serializeHostError(error, contextOrFallback = "HOST_ERROR") {
  const context =
    typeof contextOrFallback === "string"
      ? { fallbackCode: contextOrFallback }
      : contextOrFallback && typeof contextOrFallback === "object"
        ? contextOrFallback
        : {};
  const fallbackCode = context.fallbackCode || "HOST_ERROR";
  const isSensitive = Boolean(
    context.sensitive ||
      (typeof context.domain === "string" && SENSITIVE_ERROR_DOMAINS.has(context.domain)) ||
      (typeof context.phase === "string" && SENSITIVE_ERROR_PHASES.has(context.phase)),
  );

  if (isSensitive) {
    const rawCode = classifyErrorCode(error, "MANAGEMENT_WORK_FAILED");
    const allowlistedCode = Object.prototype.hasOwnProperty.call(
      STATIC_SENSITIVE_ERROR_MESSAGES,
      rawCode,
    )
      ? rawCode
      : "MANAGEMENT_WORK_FAILED";
    return {
      code: allowlistedCode,
      message: STATIC_SENSITIVE_ERROR_MESSAGES[allowlistedCode],
    };
  }

  const code = classifyErrorCode(error, fallbackCode);
  const rawMessage =
    error && typeof error === "object" && typeof error.message === "string" && error.message.length > 0
      ? error.message
      : String(error ?? "Unknown host error");
  return {
    code,
    message: redactPotentialSecrets(rawMessage),
  };
}
