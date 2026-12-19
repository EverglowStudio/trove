import type { ButtonHTMLAttributes, ReactNode } from "react";

export type StatusTone = "neutral" | "accent" | "success" | "warning" | "error";

export type ConnectionSyncStatus =
  | "LocalSaved"
  | "PendingSync"
  | "RemoteConfirmed"
  | "Conflict"
  | "Connecting"
  | "Connected"
  | "Reconnecting"
  | "Offline"
  | "Disconnected"
  | "DaemonUnavailable"
  | "Unauthorized";

export type SearchReadinessStatus =
  | "Ready"
  | "IndexPreparing"
  | "IndexCatchingUp"
  | "Empty";

export type ActivityBadgeStatus = "Unavailable" | "Stalled" | "Unobserved";

export type StatusBadgeKind =
  | ConnectionSyncStatus
  | SearchReadinessStatus
  | ActivityBadgeStatus;

interface StatusDescriptor {
  readonly label: string;
  readonly tone: StatusTone;
}

const STATUS_DESCRIPTORS: Readonly<Record<StatusBadgeKind, StatusDescriptor>> = {
  LocalSaved: { label: "Saved locally", tone: "neutral" },
  PendingSync: { label: "Pending sync", tone: "warning" },
  RemoteConfirmed: { label: "Remote confirmed", tone: "success" },
  Conflict: { label: "Sync conflict", tone: "error" },
  Connecting: { label: "Connecting…", tone: "accent" },
  Connected: { label: "Connected", tone: "success" },
  Reconnecting: { label: "Reconnecting…", tone: "warning" },
  Offline: { label: "Offline", tone: "warning" },
  Disconnected: { label: "Disconnected", tone: "warning" },
  DaemonUnavailable: { label: "Daemon unavailable", tone: "error" },
  Unauthorized: { label: "Unauthorized", tone: "error" },
  Ready: { label: "Search ready", tone: "success" },
  IndexPreparing: { label: "Preparing index…", tone: "accent" },
  IndexCatchingUp: { label: "Index catching up…", tone: "accent" },
  Empty: { label: "Empty", tone: "neutral" },
  Unavailable: { label: "Unavailable", tone: "neutral" },
  Stalled: { label: "Stalled", tone: "warning" },
  Unobserved: { label: "Unobserved", tone: "neutral" },
};

/**
 * Map a snake_case Rust `ConnectionPhase` to a `ConnectionSyncStatus`.
 */
export function connectionPhaseToStatus(phase: string): ConnectionSyncStatus {
  switch (phase) {
    case "connecting":
      return "Connecting";
    case "connected":
      return "Connected";
    case "reconnecting":
      return "Reconnecting";
    case "offline":
      return "Offline";
    case "daemon_unavailable":
      return "DaemonUnavailable";
    case "unauthorized":
      return "Unauthorized";
    default:
      return "Disconnected";
  }
}

/**
 * Map a snake_case Rust `SyncCommitState` tag to a `ConnectionSyncStatus`.
 */
export function syncCommitStateToStatus(state: string): ConnectionSyncStatus {
  switch (state) {
    case "local_saved":
      return "LocalSaved";
    case "pending_sync":
      return "PendingSync";
    case "remote_confirmed":
      return "RemoteConfirmed";
    case "conflict":
      return "Conflict";
    default:
      return "LocalSaved";
  }
}

export interface StatusBadgeProps {
  readonly status: StatusBadgeKind;
  readonly label?: string;
  readonly detail?: string | null;
  readonly tone?: StatusTone;
  readonly className?: string;
}

export function StatusBadge({ status, label, detail, tone, className }: StatusBadgeProps) {
  const descriptor = STATUS_DESCRIPTORS[status];
  const resolvedTone = tone ?? descriptor.tone;
  const resolvedLabel = label ?? descriptor.label;
  return (
    <span
      role="status"
      className={className ? `trove-badge ${className}` : "trove-badge"}
      data-status={status}
      data-tone={resolvedTone}
      title={detail ?? resolvedLabel}
    >
      <span className="trove-badge-dot" aria-hidden="true" />
      <span>{resolvedLabel}</span>
    </span>
  );
}

export interface CapabilityGateProps {
  readonly allowed: boolean;
  readonly reason?: string | null;
  readonly children: ReactNode;
  readonly fallback?: ReactNode;
  readonly renderDisabled?: (reason: string) => ReactNode;
  readonly className?: string;
}

/**
 * Gate interactive UI regions behind an explicit host/Rust capability flag,
 * surfacing the exact disabled reason whenever unavailable.
 */
export function CapabilityGate({
  allowed,
  reason,
  children,
  fallback,
  renderDisabled,
  className,
}: CapabilityGateProps) {
  if (allowed) {
    return <>{children}</>;
  }
  const resolvedReason = reason?.trim() || "Action unavailable in current context";
  if (renderDisabled) {
    return <>{renderDisabled(resolvedReason)}</>;
  }
  if (fallback !== undefined) {
    return <>{fallback}</>;
  }
  return (
    <div
      className={className ? `trove-capability-blocked ${className}` : "trove-capability-blocked"}
      data-capability-blocked="true"
      data-disabled-reason={resolvedReason}
      aria-disabled="true"
      title={resolvedReason}
    >
      <span className="trove-disabled-reason" role="note">
        {resolvedReason}
      </span>
    </div>
  );
}

export interface CapabilityButtonProps
  extends Omit<ButtonHTMLAttributes<HTMLButtonElement>, "disabled"> {
  readonly allowed: boolean;
  readonly disabled?: boolean;
  readonly disabledReason?: string | null;
  readonly variant?: "default" | "primary" | "danger" | "quiet";
  readonly showReasonInline?: boolean;
}

/**
 * Capability-gated button that preserves visible disabled affordance and surfaces
 * the exact disabled reason via tooltip, data attribute, and optional inline note.
 */
export function CapabilityButton({
  allowed,
  disabled = false,
  disabledReason,
  variant = "default",
  showReasonInline = false,
  className,
  title,
  children,
  type = "button",
  onClick,
  ...rest
}: CapabilityButtonProps) {
  const isDisabled = !allowed || disabled;
  const effectiveReason = !allowed
    ? (disabledReason?.trim() || "Unavailable in current host capability")
    : (disabled ? (disabledReason?.trim() || undefined) : undefined);

  const variantClass =
    variant === "primary"
      ? "trove-btn trove-btn-primary"
      : variant === "danger"
        ? "trove-btn trove-btn-danger"
        : variant === "quiet"
          ? "trove-btn trove-btn-quiet"
          : "trove-btn";
  const resolvedClass = className ? `${variantClass} ${className}` : variantClass;

  return (
    <span className="trove-capability-blocked">
      <button
        {...rest}
        type={type}
        className={resolvedClass}
        disabled={isDisabled}
        aria-disabled={isDisabled || undefined}
        data-capability-allowed={String(allowed)}
        data-disabled-reason={effectiveReason}
        title={effectiveReason ?? title}
        onClick={isDisabled ? undefined : onClick}
      >
        {children}
      </button>
      {showReasonInline && isDisabled && effectiveReason && (
        <span className="trove-disabled-reason">{effectiveReason}</span>
      )}
    </span>
  );
}

export type EmptyStateKind =
  | "empty"
  | "index_preparing"
  | "index_catching_up"
  | "offline"
  | "disconnected"
  | "permission_denied"
  | "stale"
  | "error";

interface EmptyStateCopy {
  readonly title: string;
  readonly description: string;
  readonly badge?: StatusBadgeKind;
}

const EMPTY_STATE_COPY: Readonly<Record<EmptyStateKind, EmptyStateCopy>> = {
  empty: {
    title: "No items match this view",
    description: "Try clearing filters or switching to another source.",
  },
  index_preparing: {
    title: "Preparing search index…",
    description: "Search results are not finalized yet while the local index builds.",
    badge: "IndexPreparing",
  },
  index_catching_up: {
    title: "Search index catching up…",
    description: "Recent changes are still being indexed; zero hits are not final yet.",
    badge: "IndexCatchingUp",
  },
  offline: {
    title: "Working offline",
    description: "Remote resources are unreachable; already synced metadata remains browsable.",
    badge: "Offline",
  },
  disconnected: {
    title: "Connection lost",
    description: "Reconnect to resume live queries and updates.",
    badge: "Disconnected",
  },
  permission_denied: {
    title: "Access denied",
    description: "You do not have permission to view this resource in the active workspace.",
    badge: "Unauthorized",
  },
  stale: {
    title: "View snapshot is out of date",
    description: "Refresh to reload from the latest library revision.",
  },
  error: {
    title: "Unable to load items",
    description: "An error occurred while reading this view.",
  },
};

export interface EmptyStateProps {
  readonly kind: EmptyStateKind;
  readonly title?: string;
  readonly description?: string;
  readonly errorId?: string | null;
  readonly action?: ReactNode;
  readonly className?: string;
}

export function EmptyState({
  kind,
  title,
  description,
  errorId,
  action,
  className,
}: EmptyStateProps) {
  const defaults = EMPTY_STATE_COPY[kind];
  const isError = kind === "error" || kind === "permission_denied";

  return (
    <section
      role={isError ? "alert" : "status"}
      className={className ? `trove-empty-state ${className}` : "trove-empty-state"}
      data-empty-kind={kind}
    >
      {defaults.badge && <StatusBadge status={defaults.badge} />}
      <h3 className="trove-empty-title">{title ?? defaults.title}</h3>
      <p className="trove-empty-description">{description ?? defaults.description}</p>
      {errorId && <span className="trove-error-id">Error ID: {errorId}</span>}
      {action && <div>{action}</div>}
    </section>
  );
}
