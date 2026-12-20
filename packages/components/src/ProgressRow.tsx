import { useState } from "react";
import { CapabilityButton } from "./StatusBadge.tsx";
import type { StatusTone } from "./StatusBadge.tsx";

export type TotalKind = "unknown" | "exact" | "estimated";

export type WaitingReason =
  | "none"
  | "queued"
  | "paused"
  | "backoff"
  | "stalled"
  | "reused"
  | "disconnected"
  | "estimating";

export type EtaKind =
  | "exact"
  | "estimated"
  | "unknown"
  | "estimating"
  | "stalled"
  | "paused"
  | "queued"
  | "backoff"
  | "disconnected"
  | "reused"
  | "done";

export type ObservedJobState =
  | "unobserved"
  | "pending"
  | "running"
  | "draining"
  | "paused"
  | "succeeded"
  | "cancelled"
  | "failed";

export interface StageMeterSnapshot {
  readonly phase: string;
  readonly unit: string;
  readonly stageInstance?: number;
  readonly completed: number;
  readonly total?: number | null;
  readonly totalKind: TotalKind;
  readonly percent?: number | null;
  readonly ratePerSec?: number | null;
  readonly etaSeconds?: number | null;
  readonly etaKind?: EtaKind;
  readonly etaBasis?: string;
  readonly waitingReason: WaitingReason;
  readonly bytesRetried?: number;
}

export interface JobTargetProgressSnapshot {
  readonly targetKey: string;
  readonly name: string;
  readonly mediaKind?: string;
  readonly directory?: boolean;
  readonly status?: ObservedJobState;
  readonly phase: string;
  readonly unit: string;
  readonly completed: number;
  readonly total?: number | null;
  readonly totalKind: TotalKind;
  readonly percent?: number | null;
  readonly ratePerSec?: number | null;
  readonly etaSeconds?: number | null;
  readonly etaKind?: EtaKind;
  readonly etaBasis?: string;
  readonly waitingReason: WaitingReason;
  readonly bytesRetried?: number;
  readonly sealed?: boolean;
  readonly projected?: boolean;
  readonly excluded?: boolean;
  readonly isStale?: boolean;
  readonly awaitingDurableReconcile?: boolean;
  readonly failureLabel?: string | null;
  readonly stageMeters?: readonly StageMeterSnapshot[];
}

export interface ProgressCapabilities {
  readonly canPause?: boolean;
  readonly canResume?: boolean;
  readonly canCancel?: boolean;
  readonly canRetry?: boolean;
  readonly canViewBatch?: boolean;
  readonly disabledReasons?: {
    readonly pause?: string | null;
    readonly resume?: string | null;
    readonly cancel?: string | null;
    readonly retry?: string | null;
    readonly viewBatch?: string | null;
  };
}

/**
 * Immutable host/Rust progress snapshot rendered by `ProgressRow`.
 * All progress percentages, rates, and ETAs are authoritative Rust measurements;
 * React strictly formats them for display without computing rates or ETAs in JS.
 */
export interface ProgressSnapshot {
  readonly id: string;
  readonly name: string;
  readonly providerId?: string;
  readonly origin?: "capture" | "subscription" | "source" | string | null;
  readonly state: ObservedJobState;
  readonly phase: string;
  readonly unit?: string;
  readonly completed: number;
  readonly total?: number | null;
  readonly totalKind: TotalKind;
  readonly displayPercent?: number | null;
  readonly exactPercent?: number | null;
  readonly ratePerSec?: number | null;
  readonly itemsPerSec?: number | null;
  readonly etaSeconds?: number | null;
  readonly etaKind?: EtaKind;
  readonly etaBasis?: string;
  readonly observationStatus?: "live" | "completed" | "inactive_unobserved";
  readonly waitingReason: WaitingReason;
  readonly isStale: boolean;
  readonly bytesRetried?: number;
  readonly targetsKnown?: number;
  readonly targetsDone?: number;
  readonly targetsFinal?: boolean;
  readonly stageMeters?: readonly StageMeterSnapshot[];
  readonly targets?: readonly JobTargetProgressSnapshot[];
  readonly hasMoreTargets?: boolean;
  readonly errorId?: string | null;
  readonly capabilities?: ProgressCapabilities;
}

export interface ProgressRowProps {
  readonly snapshot: ProgressSnapshot;
  readonly expanded?: boolean;
  readonly defaultExpanded?: boolean;
  readonly onToggleExpand?: (expanded: boolean) => void;
  readonly onLoadMoreTargets?: () => void;
  readonly onPause?: () => void;
  readonly onResume?: () => void;
  readonly onCancel?: () => void;
  readonly onRetry?: () => void;
  readonly onViewBatch?: () => void;
  readonly compact?: boolean;
  readonly className?: string;
}

const ETA_BLOCKING_REASONS: ReadonlySet<WaitingReason> = new Set([
  "queued",
  "paused",
  "backoff",
  "stalled",
  "reused",
  "disconnected",
]);

const RATE_BLOCKING_REASONS: ReadonlySet<WaitingReason> = new Set([
  "queued",
  "paused",
  "backoff",
  "reused",
  "disconnected",
]);

const RATE_BLOCKING_ETA_KINDS: ReadonlySet<EtaKind> = new Set([
  "queued",
  "paused",
  "backoff",
  "reused",
  "disconnected",
  "done",
]);

const ETA_BLOCKING_ETA_KINDS: ReadonlySet<EtaKind> = new Set([
  "queued",
  "paused",
  "backoff",
  "stalled",
  "reused",
  "disconnected",
  "done",
  "unknown",
]);

const TERMINAL_STATES: ReadonlySet<ObservedJobState> = new Set([
  "succeeded",
  "cancelled",
  "failed",
]);

export function formatBytes(bytes: number): string {
  if (!Number.isFinite(bytes) || bytes < 0) return "0 B";
  if (bytes < 1024) return `${Math.round(bytes)} B`;
  if (bytes < 1024 ** 2) return `${(bytes / 1024).toFixed(1)} KiB`;
  if (bytes < 1024 ** 3) return `${(bytes / 1024 ** 2).toFixed(1)} MiB`;
  return `${(bytes / 1024 ** 3).toFixed(2)} GiB`;
}

export function formatAmount(value: number, unit: string): string {
  if (!Number.isFinite(value) || value < 0) return "0";
  if (unit === "bytes") return formatBytes(value);
  if (unit === "media_ms") return formatEtaSeconds(Math.round(value / 1000));
  if (unit === "media_microseconds" || unit === "media_us") {
    return formatEtaSeconds(Math.round(value / 1_000_000));
  }
  if (unit === "items") return `${Math.round(value)} items`;
  return `${Math.round(value)} ${unit}`;
}

export function formatRate(ratePerSec: number | null | undefined, unit: string): string | null {
  if (ratePerSec === null || ratePerSec === undefined || !Number.isFinite(ratePerSec) || ratePerSec < 0) {
    return null;
  }
  if (unit === "bytes") return `${formatBytes(ratePerSec)}/s`;
  if (unit === "items") {
    const formatted = ratePerSec >= 10 ? Math.round(ratePerSec).toString() : ratePerSec.toFixed(1);
    return `${formatted} items/s`;
  }
  if (unit === "media_ms") {
    return `${(ratePerSec / 1000).toFixed(1)}x`;
  }
  if (unit === "media_microseconds" || unit === "media_us") {
    return `${(ratePerSec / 1_000_000).toFixed(1)}x`;
  }
  return `${ratePerSec.toFixed(1)} ${unit}/s`;
}

export function formatEtaSeconds(etaSeconds: number): string {
  if (!Number.isFinite(etaSeconds) || etaSeconds < 0) return "—";
  const rounded = Math.ceil(etaSeconds);
  if (rounded < 60) return `${rounded}s`;
  const minutes = Math.floor(rounded / 60);
  const seconds = rounded % 60;
  if (minutes < 60) {
    return seconds > 0 ? `${minutes}m ${seconds}s` : `${minutes}m`;
  }
  const hours = Math.floor(minutes / 60);
  const remMinutes = minutes % 60;
  return remMinutes > 0 ? `${hours}h ${remMinutes}m` : `${hours}h`;
}

/**
 * Pure display formatting of Rust-supplied percent, preserving §09 invariants:
 * - Unknown denominator -> `null` (indeterminate display)
 * - Estimated denominator -> prefixed with `~`
 * - Non-terminal whole job -> never formatted as 100%
 */
export function formatDisplayPercent(
  displayPercent: number | null | undefined,
  exactPercent: number | null | undefined,
  totalKind: TotalKind,
  state?: ObservedJobState,
): { readonly label: string | null; readonly value: number | null } {
  if (totalKind === "unknown") {
    return { label: null, value: null };
  }
  const raw = displayPercent ?? (exactPercent !== null && exactPercent !== undefined ? Math.floor(exactPercent) : null);
  if (raw === null || !Number.isFinite(raw)) {
    return { label: null, value: null };
  }
  const clamped =
    state !== undefined && state !== "succeeded"
      ? Math.max(0, Math.min(99, Math.floor(raw)))
      : Math.max(0, Math.min(100, Math.floor(raw)));
  const prefix = totalKind === "estimated" ? "~" : "";
  return { label: `${prefix}${clamped}%`, value: clamped };
}

function waitingBadgeInfo(
  reason: WaitingReason,
  isStale: boolean,
  state: ObservedJobState,
): { readonly label: string; readonly tone: StatusTone } | null {
  if (isStale) return { label: "Observation stale", tone: "warning" };
  if (reason === "disconnected") return { label: "Disconnected", tone: "warning" };
  if (reason === "stalled") return { label: "Stalled", tone: "warning" };
  if (reason === "paused" || state === "paused") return { label: "Paused", tone: "warning" };
  if (reason === "backoff") return { label: "Backoff", tone: "warning" };
  if (reason === "queued") return { label: "Queued", tone: "neutral" };
  if (reason === "reused") return { label: "Reused", tone: "neutral" };
  if (state === "failed") return { label: "Failed", tone: "error" };
  if (state === "cancelled") return { label: "Cancelled", tone: "neutral" };
  if (state === "succeeded") return { label: "Succeeded", tone: "success" };
  if (state === "unobserved") return { label: "Unobserved", tone: "neutral" };
  return null;
}

function resolveEtaDisplay(
  etaSeconds: number | null | undefined,
  etaBasis: string | undefined,
  waitingReason: WaitingReason,
  isStale: boolean,
  state?: ObservedJobState,
  etaKind?: EtaKind,
): string | null {
  if (isStale) return null;
  if (state && (TERMINAL_STATES.has(state) || state === "unobserved")) return null;
  if (ETA_BLOCKING_REASONS.has(waitingReason)) return null;
  if (etaKind && ETA_BLOCKING_ETA_KINDS.has(etaKind)) return null;
  if (waitingReason === "estimating" || etaKind === "estimating") return "Estimating…";
  if (etaSeconds === null || etaSeconds === undefined || !Number.isFinite(etaSeconds)) {
    return null;
  }
  const formatted = formatEtaSeconds(etaSeconds);
  if (etaBasis && etaBasis !== "overall" && etaBasis !== "job" && etaBasis !== "overall_bytes" && etaBasis !== "target_bytes") {
    return `${etaBasis}: ~${formatted}`;
  }
  return `ETA ~${formatted}`;
}

function isTargetRowTerminal(target: JobTargetProgressSnapshot): boolean {
  if (target.status && TERMINAL_STATES.has(target.status)) return true;
  if (target.failureLabel) return true;
  const phase = target.phase.trim().toLowerCase();
  return (
    phase === "done" ||
    phase === "completed" ||
    phase === "succeeded" ||
    phase === "failed" ||
    phase === "cancelled" ||
    phase === "canceled" ||
    phase === "skipped" ||
    phase === "quarantined" ||
    phase === "unchanged"
  );
}

function TargetRow({
  target,
  parentStale,
}: {
  readonly target: JobTargetProgressSnapshot;
  readonly parentStale: boolean;
}) {
  const terminal = isTargetRowTerminal(target);
  const unobserved =
    !terminal &&
    (target.status === "unobserved" || Boolean(target.awaitingDurableReconcile));
  const effectiveStale = !terminal && (parentStale || Boolean(target.isStale));
  const pct = formatDisplayPercent(undefined, target.percent, target.totalKind);
  const rateBlocked =
    terminal ||
    unobserved ||
    effectiveStale ||
    RATE_BLOCKING_REASONS.has(target.waitingReason) ||
    Boolean(target.etaKind && RATE_BLOCKING_ETA_KINDS.has(target.etaKind));
  const rate = !rateBlocked ? formatRate(target.ratePerSec, target.unit) : null;
  const eta = resolveEtaDisplay(
    target.etaSeconds,
    target.etaBasis,
    target.waitingReason,
    effectiveStale,
    terminal ? (target.status ?? "succeeded") : unobserved ? "unobserved" : target.status,
    target.etaKind,
  );
  const totalText =
    target.total !== null && target.total !== undefined
      ? `${target.totalKind === "estimated" ? "~" : ""}${formatAmount(target.total, target.unit)}`
      : null;

  return (
    <div
      className="trove-progress-target"
      data-testid="progress-target-row"
      data-target-key={target.targetKey}
      data-target-status={target.status ?? (terminal ? "succeeded" : undefined)}
      data-awaiting-reconcile={target.awaitingDurableReconcile ? "true" : "false"}
      data-waiting-reason={target.waitingReason}
      data-stale={effectiveStale ? "true" : "false"}
    >
      <div className="trove-progress-target-head">
        <span>
          <strong>{target.name}</strong>
          {target.mediaKind ? ` · ${target.mediaKind}` : ""}
        </span>
        <span
          className="trove-badge"
          data-tone={
            target.failureLabel
              ? "error"
              : terminal && !target.excluded
                ? "success"
                : "neutral"
          }
        >
          {target.phase}
        </span>
      </div>
      <div className="trove-progress-metrics">
        <span>
          {formatAmount(target.completed, target.unit)}
          {totalText ? ` / ${totalText}` : ""}
          {pct.label ? ` (${pct.label})` : ""}
        </span>
        {rate && <span data-testid="target-rate">{rate}</span>}
        {eta && <span data-testid="target-eta">{eta}</span>}
        {effectiveStale && <span className="trove-badge" data-tone="warning">Stale</span>}
        {!effectiveStale && unobserved && (
          <span className="trove-badge" data-testid="target-status-badge" data-tone="neutral">
            Unobserved
          </span>
        )}
        {!effectiveStale && !unobserved && target.waitingReason !== "none" && target.waitingReason !== "estimating" && (
          <span className="trove-badge" data-testid="target-waiting-badge" data-tone="warning">
            {target.waitingReason}
          </span>
        )}
        {target.bytesRetried !== undefined && target.bytesRetried > 0 && (
          <span data-testid="target-retried">Retried {formatBytes(target.bytesRetried)}</span>
        )}
        {target.failureLabel && (
          <span className="trove-badge" data-tone="error" role="alert">
            {target.failureLabel}
          </span>
        )}
      </div>
      {target.stageMeters && target.stageMeters.length > 0 && (
        <div className="trove-progress-stages" data-testid="target-stage-meters">
          {target.stageMeters.map((meter) => {
            const meterRateBlocked =
              terminal ||
              unobserved ||
              effectiveStale ||
              RATE_BLOCKING_REASONS.has(meter.waitingReason) ||
              Boolean(meter.etaKind && RATE_BLOCKING_ETA_KINDS.has(meter.etaKind));
            const meterRate = !meterRateBlocked ? formatRate(meter.ratePerSec, meter.unit) : null;
            const meterEta = resolveEtaDisplay(
              meter.etaSeconds,
              meter.etaBasis,
              meter.waitingReason,
              effectiveStale,
              terminal ? (target.status ?? "succeeded") : unobserved ? "unobserved" : target.status,
              meter.etaKind,
            );
            const meterTotalText =
              meter.total != null
                ? `${meter.totalKind === "estimated" ? "~" : ""}${formatAmount(meter.total, meter.unit)}`
                : null;
            return (
              <span
                key={`${meter.phase}-${meter.unit}-${meter.stageInstance ?? 0}`}
                data-testid="target-stage-meter"
                data-stage-phase={meter.phase}
                data-stage-unit={meter.unit}
              >
                {meter.phase}: {formatAmount(meter.completed, meter.unit)}
                {meterTotalText ? ` / ${meterTotalText}` : ""}
                {meterRate ? ` · ${meterRate}` : ""}
                {meterEta ? ` · ${meterEta}` : ""}
                {!effectiveStale && meter.waitingReason !== "none" && meter.waitingReason !== "estimating"
                  ? ` · ${meter.waitingReason}`
                  : ""}
                {meter.bytesRetried !== undefined && meter.bytesRetried > 0
                  ? ` · Retried ${formatBytes(meter.bytesRetried)}`
                  : ""}
              </span>
            );
          })}
        </div>
      )}
    </div>
  );
}

function formatOriginLabel(origin: string | null | undefined): string | null {
  if (origin === "capture") return "Capture";
  if (origin === "subscription") return "Subscription";
  if (origin === "source") return "Import";
  return null;
}

function formatShortProvider(providerId: string | undefined): string | null {
  if (!providerId) return null;
  const trimmed = providerId.trim();
  if (!trimmed || trimmed === "unknown") return null;
  return trimmed.startsWith("trove.") ? trimmed.slice("trove.".length) : trimmed;
}

export function ProgressRow({
  snapshot,
  expanded,
  defaultExpanded = false,
  onToggleExpand,
  onLoadMoreTargets,
  onPause,
  onResume,
  onCancel,
  onRetry,
  onViewBatch,
  compact = false,
  className,
}: ProgressRowProps) {
  const [internalExpanded, setInternalExpanded] = useState(defaultExpanded);
  const isExpanded = expanded ?? internalExpanded;
  const unit = snapshot.unit ?? "bytes";
  const targets = snapshot.targets ?? [];
  const hasTargetsSection = targets.length > 0 || Boolean(snapshot.hasMoreTargets) || (snapshot.targetsKnown ?? 0) > 0;

  const pct = formatDisplayPercent(
    snapshot.displayPercent,
    snapshot.exactPercent,
    snapshot.totalKind,
    snapshot.state,
  );
  const badge = waitingBadgeInfo(snapshot.waitingReason, snapshot.isStale, snapshot.state);
  const rateStopped =
    snapshot.isStale ||
    TERMINAL_STATES.has(snapshot.state) ||
    snapshot.state === "unobserved" ||
    RATE_BLOCKING_REASONS.has(snapshot.waitingReason) ||
    Boolean(snapshot.etaKind && RATE_BLOCKING_ETA_KINDS.has(snapshot.etaKind));

  const primaryRate = !rateStopped ? formatRate(snapshot.ratePerSec, unit) : null;
  const secondaryItemsRate =
    !rateStopped && unit !== "items" ? formatRate(snapshot.itemsPerSec, "items") : null;
  const etaLabel = resolveEtaDisplay(
    snapshot.etaSeconds,
    snapshot.etaBasis,
    snapshot.waitingReason,
    snapshot.isStale,
    snapshot.state,
    snapshot.etaKind,
  );

  const totalText =
    snapshot.total !== null && snapshot.total !== undefined
      ? `${snapshot.totalKind === "estimated" ? "~" : ""}${formatAmount(snapshot.total, unit)}`
      : null;

  const toggleExpand = () => {
    const next = !isExpanded;
    if (expanded === undefined) {
      setInternalExpanded(next);
    }
    onToggleExpand?.(next);
  };

  const caps = snapshot.capabilities;
  const isIndeterminate =
    snapshot.totalKind === "unknown" &&
    !TERMINAL_STATES.has(snapshot.state) &&
    snapshot.state !== "unobserved" &&
    snapshot.state !== "paused" &&
    !snapshot.isStale &&
    snapshot.waitingReason !== "disconnected";
  const targetsRegionId = `trove-targets-${snapshot.id}`;
  const originLabel = formatOriginLabel(snapshot.origin);
  const shortProvider = formatShortProvider(snapshot.providerId);
  const showProviderBadge =
    shortProvider !== null &&
    !snapshot.name.toLowerCase().startsWith(shortProvider.toLowerCase()) &&
    !(snapshot.providerId && snapshot.name.startsWith(snapshot.providerId));

  return (
    <article
      className={className ? `trove-progress-row ${className}` : "trove-progress-row"}
      data-testid="progress-row"
      data-job-id={snapshot.id}
      data-state={snapshot.state}
      data-stale={snapshot.isStale ? "true" : "false"}
      data-waiting-reason={snapshot.waitingReason}
    >
      <div className="trove-progress-header">
        <div className="trove-progress-title-group">
          {hasTargetsSection && (
            <button
              type="button"
              className="trove-btn trove-btn-quiet"
              aria-expanded={isExpanded}
              aria-controls={targetsRegionId}
              aria-label={isExpanded ? `Collapse targets for ${snapshot.name}` : `Expand targets for ${snapshot.name}`}
              data-testid="progress-expand-toggle"
              onClick={toggleExpand}
            >
              {isExpanded ? "▾" : "▸"}
            </button>
          )}
          <span className="trove-progress-title" title={snapshot.name}>
            {snapshot.name}
          </span>
          {originLabel && (
            <span
              className="trove-badge"
              data-testid="progress-origin-badge"
              data-origin={snapshot.origin ?? undefined}
              data-tone="neutral"
            >
              {originLabel}
            </span>
          )}
          {showProviderBadge && (
            <span
              className="trove-badge"
              data-testid="progress-provider-badge"
              data-tone="neutral"
            >
              {shortProvider}
            </span>
          )}
          <span className="trove-badge" data-testid="progress-stage-badge" data-tone="accent">
            {snapshot.phase}
          </span>
          {badge && (
            <span className="trove-badge" data-testid="progress-status-badge" data-tone={badge.tone}>
              {badge.label}
            </span>
          )}
        </div>

        <div className="trove-progress-actions">
          {onPause && (
            <CapabilityButton
              allowed={caps?.canPause ?? false}
              disabledReason={caps?.disabledReasons?.pause ?? "Pause unavailable for this job"}
              onClick={onPause}
              data-testid="progress-action-pause"
            >
              Pause
            </CapabilityButton>
          )}
          {onResume && (
            <CapabilityButton
              allowed={caps?.canResume ?? false}
              disabledReason={caps?.disabledReasons?.resume ?? "Resume unavailable for this job"}
              onClick={onResume}
              data-testid="progress-action-resume"
            >
              Resume
            </CapabilityButton>
          )}
          {onRetry && (
            <CapabilityButton
              allowed={caps?.canRetry ?? false}
              disabledReason={caps?.disabledReasons?.retry ?? "Retry unavailable for this job"}
              onClick={onRetry}
              data-testid="progress-action-retry"
            >
              Retry
            </CapabilityButton>
          )}
          {onCancel && (
            <CapabilityButton
              allowed={caps?.canCancel ?? false}
              disabledReason={caps?.disabledReasons?.cancel ?? "Cancel unavailable for this job"}
              variant="danger"
              onClick={onCancel}
              data-testid="progress-action-cancel"
            >
              Cancel
            </CapabilityButton>
          )}
          {onViewBatch && (
            <CapabilityButton
              allowed={caps?.canViewBatch ?? true}
              disabledReason={caps?.disabledReasons?.viewBatch ?? "Batch results unavailable"}
              variant="primary"
              onClick={onViewBatch}
              data-testid="progress-action-view-batch"
            >
              View batch
            </CapabilityButton>
          )}
        </div>
      </div>

      <div
        className="trove-progress-track"
        role="progressbar"
        aria-label={`${snapshot.name} progress`}
        aria-valuemin={0}
        aria-valuemax={100}
        aria-valuenow={pct.value ?? undefined}
      >
        <div
          className="trove-progress-fill"
          data-indeterminate={isIndeterminate ? "true" : "false"}
          style={pct.value !== null ? { width: `${pct.value}%` } : undefined}
        />
      </div>

      <div className="trove-progress-metrics">
        <span data-testid="progress-amount">
          {formatAmount(snapshot.completed, unit)}
          {totalText ? ` / ${totalText}` : ""}
        </span>
        {pct.label && <span data-testid="progress-percent">{pct.label}</span>}
        {primaryRate && <span data-testid="progress-rate">{primaryRate}</span>}
        {secondaryItemsRate && <span data-testid="progress-items-rate">{secondaryItemsRate}</span>}
        {etaLabel && <span data-testid="progress-eta">{etaLabel}</span>}
        {snapshot.targetsKnown !== undefined && (
          <span data-testid="progress-targets-count">
            {snapshot.targetsDone ?? 0} / {snapshot.targetsKnown}
            {snapshot.targetsFinal === false ? "+" : ""} targets
          </span>
        )}
        {snapshot.bytesRetried !== undefined && snapshot.bytesRetried > 0 && (
          <span data-testid="progress-retried">Retried {formatBytes(snapshot.bytesRetried)}</span>
        )}
        {snapshot.errorId && <span className="trove-error-id">Error ID: {snapshot.errorId}</span>}
      </div>

      {snapshot.stageMeters && snapshot.stageMeters.length > 0 && (
        <div
          className="trove-progress-stages"
          data-testid="progress-stage-meters"
          data-compact={compact ? "true" : "false"}
        >
          {snapshot.stageMeters.map((meter) => {
            const mRateStopped =
              rateStopped ||
              RATE_BLOCKING_REASONS.has(meter.waitingReason) ||
              Boolean(meter.etaKind && RATE_BLOCKING_ETA_KINDS.has(meter.etaKind));
            const mRate = !mRateStopped ? formatRate(meter.ratePerSec, meter.unit) : null;
            const mEta = resolveEtaDisplay(
              meter.etaSeconds,
              meter.etaBasis,
              meter.waitingReason,
              snapshot.isStale,
              snapshot.state,
              meter.etaKind,
            );
            const mTotalText =
              meter.total != null
                ? `${meter.totalKind === "estimated" ? "~" : ""}${formatAmount(meter.total, meter.unit)}`
                : null;
            return (
              <span
                key={`${meter.phase}-${meter.unit}-${meter.stageInstance ?? 0}`}
                data-testid="progress-stage-meter"
                data-stage-phase={meter.phase}
                data-stage-unit={meter.unit}
              >
                {meter.phase}: {formatAmount(meter.completed, meter.unit)}
                {mTotalText ? ` / ${mTotalText}` : ""}
                {mRate ? ` · ${mRate}` : ""}
                {mEta ? ` · ${mEta}` : ""}
                {!snapshot.isStale && meter.waitingReason !== "none" && meter.waitingReason !== "estimating"
                  ? ` · ${meter.waitingReason}`
                  : ""}
                {meter.bytesRetried !== undefined && meter.bytesRetried > 0
                  ? ` · Retried ${formatBytes(meter.bytesRetried)}`
                  : ""}
              </span>
            );
          })}
        </div>
      )}

      {isExpanded && hasTargetsSection && (
        <div id={targetsRegionId} className="trove-progress-targets" data-testid="progress-targets">
          {targets.map((target) => (
            <TargetRow key={target.targetKey} target={target} parentStale={snapshot.isStale} />
          ))}
          {snapshot.hasMoreTargets && onLoadMoreTargets && (
            <button
              type="button"
              className="trove-btn"
              data-testid="progress-load-more-targets"
              onClick={onLoadMoreTargets}
            >
              Load more targets
            </button>
          )}
        </div>
      )}
    </article>
  );
}
