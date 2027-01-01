import { useCallback, useMemo } from "react";
import type { ReactNode } from "react";
import { EmptyState } from "@trove/components";
import type { StarRating } from "@trove/components";
import { formatMediaTimeMs } from "./format.ts";
import type {
  MediaOpenTarget,
  MediaStageError,
  MediaStageIntent,
  MediaStageSnapshot,
} from "./types.ts";
import { useSnapshotInput } from "./useSnapshotInput.ts";
import type { SnapshotInputProps } from "./useSnapshotInput.ts";

export interface MediaSurfaceRenderContext {
  readonly snapshot: MediaStageSnapshot;
  readonly target: MediaOpenTarget;
  readonly isActiveAudio: boolean;
  readonly effectiveMuted: boolean;
  readonly isPlaying: boolean;
  readonly restorePendingPositionMs: number | null;
  readonly onObservePosition: (positionMs: number, durationMs?: number | null) => void;
  readonly onObserveFrame: (positionMs: number) => void;
  readonly onObserveError: (error: MediaStageError) => void;
  readonly onRestorePositionSettled: (positionMs: number) => void;
}

export interface MediaStagePanelBaseProps {
  readonly onIntent: (intent: MediaStageIntent) => void;
  readonly renderMediaSurface: (ctx: MediaSurfaceRenderContext) => ReactNode;
  readonly isActiveAudio?: boolean;
  readonly playerPinned?: boolean;
  readonly workPositionLabel?: string | null;
  readonly onUserSeek?: (positionMs: number) => void;
  readonly onTogglePinned?: (nextPinned: boolean) => void;
  readonly onActivateAudio?: () => void;
  readonly onSetUserMuted?: (muted: boolean) => void;
  readonly onRateCurrentWork?: (workId: string, stars: StarRating) => void;
  readonly onClearCurrentWorkRating?: (workId: string) => void;
  readonly className?: string;
}

export type MediaStagePanelProps = SnapshotInputProps<MediaStageSnapshot> &
  MediaStagePanelBaseProps;

function computePositionBadge(snapshot: MediaStageSnapshot): string | null {
  const gIdx = snapshot.group_index;
  const mIdx = snapshot.member_index;
  const seq = snapshot.sequence;

  if (seq) {
    if (seq.kind === "works" && gIdx !== null && mIdx !== null) {
      const groupCount = seq.groups.length;
      const memberCount = seq.groups[gIdx]?.members.length ?? 0;
      if (groupCount > 0 && memberCount > 0) {
        return `Work ${gIdx + 1}/${groupCount} · ${mIdx + 1}/${memberCount}`;
      }
    }
    if (seq.kind === "similar_clusters" && gIdx !== null && mIdx !== null) {
      const clusterCount = seq.clusters.length;
      const memberCount = seq.clusters[gIdx]?.members.length ?? 0;
      if (clusterCount > 0 && memberCount > 0) {
        return `Cluster ${gIdx + 1}/${clusterCount} · ${mIdx + 1}/${memberCount}`;
      }
    }
    if (seq.kind === "flat" && mIdx !== null && seq.items.length > 0) {
      return `${mIdx + 1}/${seq.items.length}`;
    }
  }

  if (gIdx !== null && mIdx !== null) {
    const groupPart =
      snapshot.group_count != null && snapshot.group_count > 0
        ? `Work ${gIdx + 1}/${snapshot.group_count}`
        : `Work ${gIdx + 1}`;
    const memberPart =
      snapshot.member_count != null && snapshot.member_count > 0
        ? `${mIdx + 1}/${snapshot.member_count}`
        : `${mIdx + 1}`;
    return `${groupPart} · ${memberPart}`;
  }
  return null;
}

function describeStageError(error: MediaStageError): string {
  switch (error.kind) {
    case "version_changed":
      return `Media file version changed: ${error.message}`;
    case "not_found":
      return `Media file not found: ${error.message}`;
    case "permission_denied":
      return `Permission denied: ${error.message}`;
    case "unavailable":
      return `Media temporarily unavailable: ${error.message}`;
    case "unsupported":
      return `Unsupported media format: ${error.message}`;
  }
}

function StageIcon({ children }: { readonly children: ReactNode }) {
  return (
    <svg
      width="14"
      height="14"
      viewBox="0 0 16 16"
      fill="none"
      stroke="currentColor"
      strokeWidth="1.6"
      strokeLinecap="round"
      strokeLinejoin="round"
      aria-hidden="true"
    >
      {children}
    </svg>
  );
}

/**
 * Pure snapshot-driven Media Stage panel with host-injected `renderMediaSurface(ctx)`
 * decoupling rendering from host media decoders, HTML video elements, or protocol streams.
 */
export function MediaStagePanel(props: MediaStagePanelProps) {
  const {
    onIntent,
    renderMediaSurface,
    isActiveAudio,
    playerPinned,
    workPositionLabel,
    onUserSeek,
    onTogglePinned,
    onActivateAudio,
    onSetUserMuted,
    className,
  } = props;

  const snapshot = useSnapshotInput(props);
  const target = snapshot.current_target ?? null;

  const effectiveActiveAudio = isActiveAudio ?? snapshot.audio_owner ?? snapshot.active_audio ?? true;
  const effectivePinned = playerPinned ?? snapshot.player_pinned ?? false;
  const isPlaying = snapshot.playback_state.state === "playing";
  const stageError =
    snapshot.playback_state.state === "error" ? snapshot.playback_state.error : null;

  // Sink 8: Strictly obey Rust `MediaStageSnapshot.effective_muted` and `audio_owner`
  // (`user_muted || !active_audio_pane_id`), never maintaining an independent JS audio state.
  const effectiveMuted =
    isActiveAudio !== undefined
      ? snapshot.user_muted || !isActiveAudio || snapshot.effective_muted === true
      : (snapshot.effective_muted ?? (snapshot.user_muted || !effectiveActiveAudio));
  const restorePendingMs = snapshot.restore_pending_position_ms ?? null;
  const displayedPositionMs = restorePendingMs ?? snapshot.position_ms;
  const durationMs = snapshot.duration_ms ?? 0;

  const positionBadge = useMemo(
    () => (workPositionLabel !== undefined ? workPositionLabel : computePositionBadge(snapshot)),
    [snapshot, workPositionLabel],
  );

  const handleObservePosition = useCallback(
    (positionMs: number, nextDurationMs?: number | null) => {
      onIntent({
        kind: "observe_position",
        media_generation: snapshot.media_generation,
        position_ms: positionMs,
        duration_ms: nextDurationMs ?? null,
      });
    },
    [onIntent, snapshot.media_generation],
  );

  const handleObserveFrame = useCallback(
    (positionMs: number) => {
      onIntent({
        kind: "observe_frame",
        media_generation: snapshot.media_generation,
        position_ms: positionMs,
      });
    },
    [onIntent, snapshot.media_generation],
  );

  const handleObserveError = useCallback(
    (error: MediaStageError) => {
      onIntent({
        kind: "observe_error",
        media_generation: snapshot.media_generation,
        error,
      });
    },
    [onIntent, snapshot.media_generation],
  );

  const handleRestoreSettled = useCallback(
    (positionMs: number) => {
      onIntent({
        kind: "restore_position_settled",
        media_generation: snapshot.media_generation,
        position_ms: positionMs,
      });
    },
    [onIntent, snapshot.media_generation],
  );

  const handlePlayPause = useCallback(() => {
    if (!effectiveActiveAudio) {
      onActivateAudio?.();
    }
    onIntent({ kind: isPlaying ? "pause" : "play" });
  }, [effectiveActiveAudio, isPlaying, onActivateAudio, onIntent]);

  const handleScrub = useCallback(
    (nextMs: number) => {
      const clamped = Math.max(0, Math.round(nextMs));
      if (onUserSeek) {
        onUserSeek(clamped);
      } else {
        onIntent({ kind: "seek", target_ms: clamped });
      }
    },
    [onIntent, onUserSeek],
  );

  const handleToggleMute = useCallback(() => {
    const nextMuted = !snapshot.user_muted;
    if (onSetUserMuted) {
      onSetUserMuted(nextMuted);
    } else {
      onIntent({ kind: "set_user_muted", muted: nextMuted });
    }
  }, [onIntent, onSetUserMuted, snapshot.user_muted]);

  return (
    <section
      className={
        className
          ? `trove-media-stage trove-media-stage--dark ${className}`
          : "trove-media-stage trove-media-stage--dark"
      }
      aria-label={target ? `Media stage: ${target.title}` : "Media stage"}
      data-testid="media-stage-panel"
      data-stage-theme="dark"
      data-pane-id={snapshot.pane_id}
      data-media-generation={snapshot.media_generation}
      data-playback-state={snapshot.playback_state.state}
      data-active-audio={effectiveActiveAudio ? "true" : "false"}
      data-player-pinned={effectivePinned ? "true" : "false"}
      onMouseDown={() => {
        if (!effectiveActiveAudio) {
          onActivateAudio?.();
        }
      }}
    >
      {/* Host-rendered media surface (flush top edge, decoupled from HTML video / media-ui / Electron) */}
      <div className="trove-media-stage-surface" data-testid="media-stage-surface">
        {target ? (
          renderMediaSurface({
            snapshot,
            target,
            isActiveAudio: effectiveActiveAudio,
            effectiveMuted,
            isPlaying,
            restorePendingPositionMs: restorePendingMs,
            onObservePosition: handleObservePosition,
            onObserveFrame: handleObserveFrame,
            onObserveError: handleObserveError,
            onRestorePositionSettled: handleRestoreSettled,
          })
        ) : (
          <EmptyState
            kind="empty"
            title="No media loaded"
            description="Double-click a Work or file to open it in this stage."
            className="trove-stage-empty"
          />
        )}
      </div>

      {/* Floating Overlay HUD */}
      <div className="trove-media-stage-hud" data-testid="media-stage-hud">
        {/* Top HUD Bar */}
        <header className="trove-media-hud-top">
          <div className="trove-toolbar-group" style={{ minWidth: 0 }}>
            <strong className="trove-media-hud-title" data-testid="media-stage-title">
              {target?.title ?? "Media Stage"}
            </strong>
            {positionBadge && (
              <span
                className="trove-badge trove-stage-badge"
                data-tone="neutral"
                data-testid="media-stage-position-badge"
              >
                {positionBadge}
              </span>
            )}
            {restorePendingMs !== null && (
              <span
                className="trove-badge trove-stage-badge"
                data-tone="warning"
                data-testid="media-stage-restore-pending"
              >
                Restoring {formatMediaTimeMs(restorePendingMs)}…
              </span>
            )}
            {snapshot.loading_boundary && (
              <span
                className="trove-badge trove-stage-badge"
                data-tone="accent"
                data-testid="media-stage-loading-boundary"
              >
                Loading boundary…
              </span>
            )}
            {snapshot.boundary_notice && (
              <span
                className="trove-badge trove-stage-badge"
                data-tone="neutral"
                data-testid="media-stage-boundary-notice"
              >
                {snapshot.boundary_notice === "start_of_sequence"
                  ? "Start of sequence"
                  : "End of sequence"}
              </span>
            )}
          </div>

          <div className="trove-toolbar-group">
            <button
              type="button"
              className="trove-badge trove-stage-badge trove-media-audio-pill"
              data-tone={effectiveActiveAudio && !snapshot.user_muted ? "accent" : "neutral"}
              data-testid="media-stage-active-audio-badge"
              aria-label={
                effectiveActiveAudio
                  ? "Active audio player"
                  : "Inactive audio player — click to switch audio here"
              }
              onClick={(e) => {
                e.stopPropagation();
                onActivateAudio?.();
              }}
            >
              {snapshot.user_muted
                ? "Muted (manual)"
                : effectiveActiveAudio
                  ? "Active Audio"
                  : "Audio Inactive"}
            </button>

            <button
              type="button"
              className={
                effectivePinned
                  ? "trove-btn trove-btn-primary trove-stage-btn trove-stage-btn--primary"
                  : "trove-btn trove-stage-btn"
              }
              aria-pressed={effectivePinned}
              data-testid="media-stage-pin-toggle"
              onClick={(e) => {
                e.stopPropagation();
                onTogglePinned?.(!effectivePinned);
              }}
            >
              {effectivePinned ? "Pinned" : "Pin Player"}
            </button>
          </div>
        </header>

        {/* In-place error / version-changed recovery banner (NEVER skips to another Work!) */}
        {stageError && (
          <div
            className="trove-banner trove-media-error-banner"
            data-tone="error"
            role="alert"
            data-testid="media-stage-error-banner"
            data-error-kind={stageError.kind}
          >
            <span>
              {describeStageError(stageError)}
              {stageError.error_id ? ` (${stageError.error_id})` : ""}
            </span>
            {stageError.can_retry_in_place && (
              <button
                type="button"
                className="trove-btn trove-btn-primary trove-stage-btn trove-stage-btn--primary"
                data-testid="media-stage-retry-button"
                onClick={(e) => {
                  e.stopPropagation();
                  onIntent({ kind: "retry_current" });
                }}
              >
                Retry in place
              </button>
            )}
          </div>
        )}

        {/* Bottom Transport & Sequence Navigation Controls */}
        <footer className="trove-media-hud-bottom">
          <div className="trove-toolbar-group">
            <button
              type="button"
              className="trove-btn trove-stage-btn trove-stage-icon-btn"
              aria-label="Previous Work"
              title="Previous Work (↑)"
              data-testid="media-nav-prev-work"
              onClick={(e) => {
                e.stopPropagation();
                onIntent({ kind: "navigate_prev_work", expected_open_id: snapshot.open_id });
              }}
            >
              <StageIcon>
                <path d="M4 10l4-4 4 4" />
              </StageIcon>
            </button>
            <button
              type="button"
              className="trove-btn trove-stage-btn trove-stage-icon-btn"
              aria-label="Next Work"
              title="Next Work (↓)"
              data-testid="media-nav-next-work"
              onClick={(e) => {
                e.stopPropagation();
                onIntent({ kind: "navigate_next_work", expected_open_id: snapshot.open_id });
              }}
            >
              <StageIcon>
                <path d="M4 6l4 4 4-4" />
              </StageIcon>
            </button>
            <button
              type="button"
              className="trove-btn trove-stage-btn trove-stage-icon-btn"
              aria-label="Previous Member"
              title="Previous Member (←)"
              data-testid="media-nav-prev-member"
              onClick={(e) => {
                e.stopPropagation();
                onIntent({ kind: "navigate_prev_item", expected_open_id: snapshot.open_id });
              }}
            >
              <StageIcon>
                <path d="M10 4L6 8l4 4" />
              </StageIcon>
            </button>
            <button
              type="button"
              className="trove-btn trove-stage-btn trove-stage-icon-btn"
              aria-label="Next Member"
              title="Next Member (→)"
              data-testid="media-nav-next-member"
              onClick={(e) => {
                e.stopPropagation();
                onIntent({ kind: "navigate_next_item", expected_open_id: snapshot.open_id });
              }}
            >
              <StageIcon>
                <path d="M6 4l4 4-4 4" />
              </StageIcon>
            </button>

            <button
              type="button"
              className="trove-btn trove-btn-primary trove-stage-btn trove-stage-btn--primary"
              aria-label={isPlaying ? "Pause" : "Play"}
              data-testid="media-play-pause"
              disabled={!target}
              onClick={(e) => {
                e.stopPropagation();
                handlePlayPause();
              }}
            >
              {isPlaying ? "Pause" : "Play"}
            </button>
          </div>

          <div className="trove-media-scrubber-group">
            <span className="trove-media-time" data-testid="media-time-current">
              {formatMediaTimeMs(displayedPositionMs)}
            </span>
            <input
              type="range"
              className="trove-media-scrubber"
              aria-label="Seek playback position"
              min={0}
              max={Math.max(durationMs, displayedPositionMs, 1)}
              value={displayedPositionMs}
              disabled={!target || (durationMs <= 0 && displayedPositionMs <= 0)}
              data-testid="media-scrubber"
              onChange={(e) => handleScrub(Number(e.target.value))}
            />
            <span className="trove-media-time" data-testid="media-time-duration">
              {formatMediaTimeMs(durationMs)}
            </span>
          </div>

          <div className="trove-toolbar-group">
            <button
              type="button"
              className={
                snapshot.user_muted
                  ? "trove-btn trove-btn-primary trove-stage-btn trove-stage-btn--primary"
                  : "trove-btn trove-stage-btn"
              }
              aria-pressed={snapshot.user_muted}
              aria-label={snapshot.user_muted ? "Unmute audio" : "Mute audio"}
              data-testid="media-mute-toggle"
              onClick={(e) => {
                e.stopPropagation();
                handleToggleMute();
              }}
            >
              {snapshot.user_muted ? "Muted" : "Sound"}
            </button>
          </div>
        </footer>
      </div>
    </section>
  );
}
