/**
 * Direct Rust `TroveUiPortableManagement` integration via
 * `TroveUiApp.openPortableManagementBrowserFetch`.
 *
 * Strictly unwraps ordered `UiSnapshotEnvelope` JSON frames from `statesJson()`,
 * enforces lossless `u64` ordering and `instance_id` isolation, and routes
 * Activity, Subscriptions, and Routes intents directly to Rust WASM with zero
 * JS HTTP/ConnectRPC bridges.
 */

import type {
  ActivitySnapshot,
  ActivityUnavailableReasonCode,
  RouteOpsSnapshot,
  SubscriptionOpsSnapshot,
  UiError,
} from "@trove/panels";
import {
  createUnavailableActivitySnapshot,
  createUnavailableRoutesSnapshot,
  createUnavailableSubscriptionsSnapshot,
  WEB_CAPABILITY_REASONS,
} from "../capabilities.ts";
import type { WorkerConnectConfig } from "./protocol.ts";
import {
  classifyError,
  isAuthRevocationError,
  parseUiSnapshotEnvelopeJson,
  sanitizeManagementUiError,
} from "./runtime-envelope.ts";
import type {
  WorkerAsyncStream,
  WorkerPortableManagementHandle,
  WorkerSnapshotEnvelope,
  WorkerUiAppHandle,
} from "./runtime-types.ts";

interface PortableManagementWireSnapshot {
  readonly node_id?: string;
  readonly workspace_id?: string;
  readonly subscriptions?: SubscriptionOpsSnapshot;
  readonly routes?: RouteOpsSnapshot;
  readonly activity?: ActivitySnapshot;
  readonly closed?: boolean;
}

export interface PortableManagementPublication {
  readonly envelope: WorkerSnapshotEnvelope;
  readonly subscriptions?: SubscriptionOpsSnapshot;
  readonly routes?: RouteOpsSnapshot;
  readonly activity?: ActivitySnapshot;
}

export interface ActivePortableManagement {
  readonly handle: WorkerPortableManagementHandle;
  readonly instanceId: string;
  readonly stream: WorkerAsyncStream<string>;
  pump: Promise<void>;
  cancelling: boolean;
  ended: boolean;
  lastRevision: bigint;
  readonly waiters: Set<() => void>;
}

function sanitizeOptionalError(error: UiError | null | undefined): UiError | null {
  if (!error) return null;
  return sanitizeManagementUiError(error.code, Boolean(error.retryable));
}

function projectSubscriptionsSnapshot(raw: SubscriptionOpsSnapshot): SubscriptionOpsSnapshot {
  return {
    ...raw,
    last_error: sanitizeOptionalError(raw.last_error),
  };
}

function projectRoutesSnapshot(raw: RouteOpsSnapshot): RouteOpsSnapshot {
  return {
    ...raw,
    last_error: sanitizeOptionalError(raw.last_error),
  };
}

function projectActivitySnapshot(
  raw: ActivitySnapshot,
  canControlJobs: boolean,
): ActivitySnapshot {
  const jobs = canControlJobs
    ? raw.jobs
    : raw.jobs.map((job) => ({
        ...job,
        supports_pause: false,
        supports_resume: false,
        supports_cancel: false,
        supports_retry: false,
      }));
  return {
    ...raw,
    jobs,
    last_error: sanitizeOptionalError(raw.last_error),
    availability: raw.availability ?? { available: !raw.closed },
  };
}

export function extractManagementAuthRevocation(
  parsed: PortableManagementWireSnapshot,
): UiError | null {
  for (const err of [
    parsed.activity?.last_error,
    parsed.subscriptions?.last_error,
    parsed.routes?.last_error,
  ]) {
    if (err && (err.code === "unauthenticated" || err.code === "permission_denied")) {
      return sanitizeManagementUiError(err.code, false);
    }
  }
  return null;
}

export function resolveUnavailableManagementSnapshots(
  config: WorkerConnectConfig,
  nodeId: string,
  readOnlyCeiling: boolean,
  explicitReason?: { readonly activityReason: string; readonly activityCode: ActivityUnavailableReasonCode; readonly opsReason: string },
): {
  readonly activity: ActivitySnapshot;
  readonly subscriptions: SubscriptionOpsSnapshot;
  readonly routes: RouteOpsSnapshot;
} {
  if (explicitReason) {
    return {
      activity: createUnavailableActivitySnapshot(
        nodeId,
        config.workspaceId,
        explicitReason.activityReason,
        explicitReason.activityCode,
      ),
      subscriptions: createUnavailableSubscriptionsSnapshot(
        nodeId,
        config.workspaceId,
        explicitReason.opsReason,
      ),
      routes: createUnavailableRoutesSnapshot(nodeId, explicitReason.opsReason),
    };
  }
  let activityReason: string = WEB_CAPABILITY_REASONS.ACTIVITY_UNAVAILABLE;
  let activityCode: ActivityUnavailableReasonCode = "backend_unavailable";
  if (config.mode === "opfs_local") {
    activityReason = WEB_CAPABILITY_REASONS.OPFS_ACTIVITY_UNAVAILABLE;
    activityCode = "opfs_local_only";
  } else if (!(config.writable ?? true) && !config.managementAuthorized) {
    activityReason = WEB_CAPABILITY_REASONS.REMOTE_READONLY_ACTIVITY;
    activityCode = "read_only_no_management";
  } else if (!config.managementAuthorized) {
    activityReason = WEB_CAPABILITY_REASONS.ACTIVITY_UNAVAILABLE;
    activityCode = "management_unauthorized";
  }

  const opsReason =
    config.mode === "opfs_local"
      ? WEB_CAPABILITY_REASONS.OPFS_REMOTE_MANAGEMENT
      : readOnlyCeiling
        ? WEB_CAPABILITY_REASONS.REMOTE_READONLY_WRITE
        : WEB_CAPABILITY_REASONS.REMOTE_MANAGEMENT_TOKEN_REQUIRED;

  return {
    activity: createUnavailableActivitySnapshot(nodeId, config.workspaceId, activityReason, activityCode),
    subscriptions: createUnavailableSubscriptionsSnapshot(nodeId, config.workspaceId, opsReason),
    routes: createUnavailableRoutesSnapshot(nodeId, opsReason),
  };
}

export async function openBrowserFetchManagement(opts: {
  readonly config: WorkerConnectConfig;
  readonly app: WorkerUiAppHandle;
  readonly nodeId: string;
  readonly readOnlyCeiling: boolean;
  readonly isCurrent: () => boolean;
  readonly canControlJobs: () => boolean;
  readonly isCancelledError?: (error: unknown) => boolean;
  readonly onOpened?: () => void;
  readonly onPublish: (pub: PortableManagementPublication) => void;
  readonly onAuthRevoked: (error: UiError) => void;
}): Promise<
  | { readonly ok: true; readonly active: ActivePortableManagement }
  | {
      readonly ok: false;
      readonly unavailable: ReturnType<typeof resolveUnavailableManagementSnapshots>;
    }
> {
  const { config, app, nodeId, readOnlyCeiling } = opts;
  if (config.mode !== "https_remote" || !config.managementAuthorized) {
    return {
      ok: false,
      unavailable: resolveUnavailableManagementSnapshots(config, nodeId, readOnlyCeiling),
    };
  }

  const endpoint = (config.remoteManagementEndpoint ?? config.url).trim();
  const resolvedNodeId = (config.managementNodeId ?? config.nodeId ?? nodeId).trim() || nodeId;
  const bearerToken = (config.managementBearerToken ?? config.token).trim();
  const managementToken = (config.managementToken ?? "").trim();

  if (typeof app.openPortableManagementBrowserFetch !== "function") {
    return {
      ok: false,
      unavailable: resolveUnavailableManagementSnapshots(config, resolvedNodeId, readOnlyCeiling),
    };
  }
  if (!bearerToken || !managementToken) {
    return {
      ok: false,
      unavailable: resolveUnavailableManagementSnapshots(config, resolvedNodeId, readOnlyCeiling, {
        activityReason: WEB_CAPABILITY_REASONS.REMOTE_MANAGEMENT_TOKEN_REQUIRED,
        activityCode: "management_unauthorized",
        opsReason: WEB_CAPABILITY_REASONS.REMOTE_MANAGEMENT_TOKEN_REQUIRED,
      }),
    };
  }

  try {
    if (typeof app.setManagementAuthorization === "function") {
      await app.setManagementAuthorization(false, true, resolvedNodeId);
    }
    if (!opts.isCurrent()) {
      return {
        ok: false,
        unavailable: resolveUnavailableManagementSnapshots(config, resolvedNodeId, readOnlyCeiling),
      };
    }

    const handle = app.openPortableManagementBrowserFetch(
      endpoint,
      resolvedNodeId,
      config.workspaceId,
      bearerToken,
      managementToken,
    );
    opts.onOpened?.();
    const initialInstanceId =
      handle.managementInstanceId?.() ?? handle.snapshotEnvelope?.().instanceId ?? "";
    const stream = handle.statesJson();

    const active: ActivePortableManagement = {
      handle,
      instanceId: initialInstanceId,
      stream,
      pump: Promise.resolve(),
      cancelling: false,
      ended: false,
      lastRevision: -1n,
      waiters: new Set(),
    };

    const wakeAll = () => {
      for (const wake of active.waiters) wake();
      active.waiters.clear();
    };

    let boundInstanceId = initialInstanceId;
    active.pump = (async () => {
      try {
        for await (const rawFrame of stream) {
          if (active.cancelling || !opts.isCurrent()) break;
          let envelope: WorkerSnapshotEnvelope;
          try {
            envelope = parseUiSnapshotEnvelopeJson(rawFrame);
          } catch {
            continue;
          }
          if (!boundInstanceId) boundInstanceId = envelope.instanceId;
          if (envelope.instanceId !== boundInstanceId) continue;
          if (envelope.revision <= active.lastRevision) continue;

          let parsed: PortableManagementWireSnapshot;
          try {
            parsed = JSON.parse(envelope.json) as PortableManagementWireSnapshot;
          } catch {
            continue;
          }
          const revoked = extractManagementAuthRevocation(parsed);
          if (revoked) {
            void Promise.resolve()
              .then(() => app.setManagementAuthorization?.(false, false, null))
              .catch(() => {});
            opts.onAuthRevoked(revoked);
            break;
          }

          active.lastRevision = envelope.revision;
          const canControl = !readOnlyCeiling && opts.canControlJobs();
          opts.onPublish({
            envelope,
            ...(parsed.subscriptions !== undefined
              ? { subscriptions: projectSubscriptionsSnapshot(parsed.subscriptions) }
              : {}),
            ...(parsed.routes !== undefined
              ? { routes: projectRoutesSnapshot(parsed.routes) }
              : {}),
            ...(parsed.activity !== undefined
              ? { activity: projectActivitySnapshot(parsed.activity, canControl) }
              : {}),
          });
          wakeAll();
        }
      } catch (error) {
        if (active.cancelling || !opts.isCurrent() || opts.isCancelledError?.(error)) return;
        const uiError = classifyError(error);
        if (isAuthRevocationError(error, uiError)) {
          void Promise.resolve()
            .then(() => app.setManagementAuthorization?.(false, false, null))
            .catch(() => {});
          opts.onAuthRevoked(sanitizeManagementUiError(uiError.code, false));
        }
      } finally {
        active.ended = true;
        wakeAll();
      }
    })();

    return { ok: true, active };
  } catch (error) {
    await Promise.resolve()
      .then(() => app.setManagementAuthorization?.(false, false, null))
      .catch(() => {});
    const uiError = classifyError(error);
    const isAuth = uiError.code === "unauthenticated" || uiError.code === "permission_denied";
    const sanitized = sanitizeManagementUiError(uiError.code, Boolean(uiError.retryable));
    return {
      ok: false,
      unavailable: resolveUnavailableManagementSnapshots(config, resolvedNodeId, readOnlyCeiling, {
        activityReason: isAuth ? WEB_CAPABILITY_REASONS.REMOTE_MANAGEMENT_UNAUTHORIZED : sanitized.message,
        activityCode: isAuth ? "unauthorized" : "backend_unavailable",
        opsReason: isAuth ? WEB_CAPABILITY_REASONS.REMOTE_MANAGEMENT_UNAUTHORIZED : sanitized.message,
      }),
    };
  }
}

export async function waitForManagementRevision(
  active: ActivePortableManagement,
  targetRevision: bigint,
  isCurrent: () => boolean,
): Promise<void> {
  while (!active.cancelling && !active.ended && isCurrent()) {
    if (active.lastRevision >= targetRevision) return;
    await new Promise<void>((resolve) => active.waiters.add(resolve));
  }
}

export async function closeActivePortableManagement(
  active: ActivePortableManagement | null,
  errors: string[],
  drainedSessions: string[],
  releaseReference?: (handle: unknown) => void,
  isCancelledError?: (error: unknown) => boolean,
): Promise<void> {
  if (!active) return;
  active.cancelling = true;
  for (const wake of active.waiters) wake();
  active.waiters.clear();
  try {
    active.handle.revokeAuthorization?.();
  } catch {
    // Best-effort revoke before stream cancel
  }
  try {
    await active.stream.cancel?.();
  } catch (error) {
    if (!isCancelledError?.(error)) errors.push(`portable_management stream cancel failed: ${String(error)}`);
  }
  try {
    await active.pump;
  } catch (error) {
    if (!isCancelledError?.(error)) errors.push(`portable_management pump drain failed: ${String(error)}`);
  }
  try {
    const rep = await active.handle.close();
    drainedSessions.push("portable_management");
    if (!rep.clean) errors.push(...rep.errors);
  } catch (error) {
    errors.push(`portable_management close failed: ${String(error)}`);
  }
  try {
    releaseReference?.(active.handle);
  } catch (error) {
    errors.push(`portable_management release failed: ${String(error)}`);
  }
}
