/**
 * Host-injected Web media surface renderer for `@trove/panels`'s
 * `<WorkspaceShell />` & `<MediaStagePanel />`.
 *
 * Strictly enforces Apple-parity playback invariants on the Web DOM surface:
 * 1. True `RestoreTarget` / `restore_pending_position_ms`: seeks the media
 *    element once metadata loads, suppresses transient `0` `timeupdate` noise,
 *    and dispatches `onRestorePositionSettled` ONLY after the genuine `seeked`
 *    event fires (never fabricating immediate settle).
 * 2. Explicit user `Seek(0)` vs `restore_pending_position_ms`
 *    (`position_is_explicit` epoch guard): honors explicit seeks to `0` once
 *    `restorePendingPositionMs === null` and clears any pending restore guard.
 * 3. Dual-playback audio handoff (`WebAudioHandoffRegistry`): synchronously
 *    mutes EVERY outgoing pane's media element BEFORE unmuting the incoming
 *    active-audio pane, while always letting manual `user_muted` win.
 * 4. Deterministic teardown on unmount, target change, or worker retirement
 *    facts (`retire_native_media` / `stop_audio` / `release_surfaces`).
 */

import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import type { ReactNode } from "react";
import type { MediaOpenTarget, MediaSurfaceRenderContext, U64String } from "@trove/panels";

export interface WebAudioHandoffEvent {
  readonly kind: "mute" | "unmute" | "stop" | "retire";
  readonly paneId: string;
  readonly reason: string;
}

/**
 * Coordinates dual-playback audio ownership across mounted Web media panes so
 * an outgoing pane is ALWAYS muted before an incoming pane unmutes.
 */
export class WebAudioHandoffRegistry {
  private readonly elements = new Map<string, HTMLMediaElement>();
  private readonly assetCleanups = new Map<string, Set<() => void>>();
  private readonly listeners = new Set<(event: WebAudioHandoffEvent) => void>();

  subscribe(listener: (event: WebAudioHandoffEvent) => void): () => void {
    this.listeners.add(listener);
    return () => {
      this.listeners.delete(listener);
    };
  }

  private emit(event: WebAudioHandoffEvent): void {
    for (const listener of Array.from(this.listeners)) {
      try {
        listener(event);
      } catch {
        // Isolate observer failures
      }
    }
  }

  register(paneId: string, element: HTMLMediaElement): void {
    this.elements.set(paneId, element);
  }

  unregister(paneId: string, element: HTMLMediaElement): void {
    if (this.elements.get(paneId) === element) {
      this.elements.delete(paneId);
    }
  }

  /**
   * Register a deterministic cleanup callback (e.g. `URL.revokeObjectURL`) bound to
   * a media pane so `retirePane(paneId)` immediately releases media assets/decoders.
   */
  registerAssetCleanup(paneId: string, cleanup: () => void): () => void {
    let set = this.assetCleanups.get(paneId);
    if (!set) {
      set = new Set<() => void>();
      this.assetCleanups.set(paneId, set);
    }
    set.add(cleanup);
    return () => {
      const cur = this.assetCleanups.get(paneId);
      if (!cur) return;
      cur.delete(cleanup);
      if (cur.size === 0) {
        this.assetCleanups.delete(paneId);
      }
    };
  }

  private runAssetCleanups(paneId: string): void {
    const cleanups = this.assetCleanups.get(paneId);
    if (!cleanups) return;
    this.assetCleanups.delete(paneId);
    for (const fn of Array.from(cleanups)) {
      try {
        fn();
      } catch {
        // Ignore asset cleanup errors
      }
    }
  }

  /**
   * Apply audio ownership and manual-mute precedence for `paneId`.
   * When activating audio, EVERY other registered pane is muted first.
   */
  syncAudio(
    paneId: string,
    opts: {
      readonly isActiveAudio: boolean;
      readonly userMuted: boolean;
      readonly volume: number;
    },
  ): void {
    const clampedVolume = Math.max(0, Math.min(1, Number.isFinite(opts.volume) ? opts.volume : 1));
    const current = this.elements.get(paneId);
    if (!current) return;

    const shouldUnmute = opts.isActiveAudio && !opts.userMuted;
    if (shouldUnmute) {
      // Strictly mute ALL outgoing panes BEFORE unmuting the incoming pane.
      for (const [otherPaneId, otherEl] of this.elements.entries()) {
        if (otherPaneId === paneId) continue;
        if (!otherEl.muted) {
          otherEl.muted = true;
          this.emit({
            kind: "mute",
            paneId: otherPaneId,
            reason: `handoff_to:${paneId}`,
          });
        }
      }
      current.volume = clampedVolume;
      if (current.muted) {
        current.muted = false;
        this.emit({
          kind: "unmute",
          paneId,
          reason: "active_audio_owner",
        });
      }
      return;
    }

    current.volume = clampedVolume;
    if (!current.muted) {
      current.muted = true;
      this.emit({
        kind: "mute",
        paneId,
        reason: opts.userMuted ? "user_muted" : "inactive_audio_pane",
      });
    }
  }

  /** Pause playback for a pane (e.g. Worker `pause_media_pane` workspace directive). */
  pausePane(paneId: string): void {
    const el = this.elements.get(paneId);
    if (!el) return;
    try {
      el.pause();
    } catch {
      // Ignore synthetic DOM pause errors
    }
  }

  /** Resume playback for a pane (e.g. Worker `resume_media_pane` workspace directive). */
  resumePane(paneId: string, positionMs?: number): void {
    const el = this.elements.get(paneId);
    if (!el) return;
    if (typeof positionMs === "number" && Number.isFinite(positionMs) && positionMs >= 0) {
      try {
        el.currentTime = positionMs / 1000;
      } catch {
        // Ignore early seek refusal
      }
    }
    try {
      const result = el.play();
      if (result && typeof result.catch === "function") {
        void result.catch(() => {});
      }
    } catch {
      // Ignore synthetic DOM play errors
    }
  }

  /** Mute a pane immediately (e.g. Worker `mute_audio_pane` workspace directive). */
  mutePane(paneId: string): void {
    const el = this.elements.get(paneId);
    if (!el) return;
    if (!el.muted) {
      el.muted = true;
      this.emit({ kind: "mute", paneId, reason: "host_mute_audio_pane" });
    }
  }

  /** Apply volume & effective mute state (e.g. Worker `apply_audio_state` workspace directive). */
  applyAudioState(paneId: string, volume: number, effectiveMuted: boolean): void {
    this.syncAudio(paneId, {
      isActiveAudio: !effectiveMuted,
      userMuted: effectiveMuted,
      volume,
    });
  }

  /** Immediately mute audio for a pane (e.g. Worker `stop_audio` host work). */
  stopAudioForPane(paneId: string): void {
    const el = this.elements.get(paneId);
    if (!el) return;
    if (!el.muted) {
      el.muted = true;
    }
    this.emit({ kind: "stop", paneId, reason: "host_stop_audio" });
  }

  /** Immediately pause, mute, detach source, and revoke active asset URLs for a pane on retirement. */
  retirePane(paneId: string): void {
    const el = this.elements.get(paneId);
    if (el) {
      el.muted = true;
      try {
        el.pause();
      } catch {
        // Ignore synthetic DOM pause rejections
      }
      el.removeAttribute("src");
      try {
        el.load();
      } catch {
        // Ignore synthetic DOM load errors
      }
      this.elements.delete(paneId);
    }
    this.runAssetCleanups(paneId);
    this.emit({ kind: "retire", paneId, reason: "host_retire_media" });
  }

  getElement(paneId: string): HTMLMediaElement | undefined {
    return this.elements.get(paneId);
  }
}

export interface LoadedMediaAssetHandle {
  readonly url: string;
  readonly revoke: () => void;
}

export interface WebMediaSurfaceOptions {
  /** Shared audio handoff registry coordinating dual-playback across panes. */
  readonly audioRegistry?: WebAudioHandoffRegistry;
  /** Resolve a playable browser URL (HTTPS peer range URL or object URL) for a target. */
  readonly resolveMediaUrl?: (target: MediaOpenTarget) => string | null;
  /**
   * P1-7: Asynchronously load playable bytes from the Dedicated Web Worker
   * (`TroveUiMediaStage.activeMedia()`) into a revocable object URL when
   * `resolveMediaUrl` does not supply a direct URL.
   */
  readonly loadMediaAsset?: (
    paneId: string,
    mediaGeneration: U64String,
    target: MediaOpenTarget,
  ) => Promise<LoadedMediaAssetHandle | null>;
  /** Optional hook to open the current target inside the standalone `#/media` stage. */
  readonly onOpenInStandaloneStage?: (target: MediaOpenTarget) => void | Promise<void>;
  /** Optional lifecycle hook fired when a pane's media element/surface is cleaned up. */
  readonly onSurfaceRetired?: (info: {
    readonly paneId: string;
    readonly fileId: string;
    readonly mediaGeneration: U64String;
  }) => void;
}

interface WebMediaSurfaceProps {
  readonly ctx: MediaSurfaceRenderContext;
  readonly audioRegistry: WebAudioHandoffRegistry;
  readonly resolveMediaUrl?: (target: MediaOpenTarget) => string | null;
  readonly loadMediaAsset?: (
    paneId: string,
    mediaGeneration: U64String,
    target: MediaOpenTarget,
  ) => Promise<LoadedMediaAssetHandle | null>;
  readonly onOpenInStandaloneStage?: (target: MediaOpenTarget) => void | Promise<void>;
  readonly onSurfaceRetired?: (info: {
    readonly paneId: string;
    readonly fileId: string;
    readonly mediaGeneration: U64String;
  }) => void;
}

interface RestoreGuardState {
  readonly mediaGeneration: U64String;
  readonly targetMs: number;
  seekDispatched: boolean;
  retryCount: number;
  settled: boolean;
}

const RESTORE_SETTLE_TOLERANCE_MS = 500;
const MAX_RESTORE_SEEK_RETRIES = 3;

function clampDurationMs(el: HTMLMediaElement): number | null {
  if (!Number.isFinite(el.duration) || el.duration <= 0) return null;
  return Math.round(el.duration * 1000);
}

function readCurrentPositionMs(el: HTMLMediaElement): number {
  if (!Number.isFinite(el.currentTime) || el.currentTime < 0) return 0;
  return Math.round(el.currentTime * 1000);
}

export function WebMediaSurface(props: WebMediaSurfaceProps) {
  const { snapshot, target } = props.ctx;
  const { resolveMediaUrl } = props;
  // A fresh Rust snapshot can describe the same source. Reset both the DOM and
  // the pending asset together only when the source itself changes or when the
  // worker-backed Rust media reader reaches the matching `active_media_generation`.
  const sourceKey = JSON.stringify([
    snapshot.pane_id,
    snapshot.media_generation,
    target.file_id,
    target.expected_hash,
    target.expected_size,
    target.media_kind,
  ]);
  const directUrl = useMemo(
    () => resolveMediaUrl?.(target) ?? null,
    [resolveMediaUrl, sourceKey],
  );
  const activeMediaReady =
    snapshot.active_media_generation != null &&
    String(snapshot.active_media_generation) === String(snapshot.media_generation);
  const key = `${sourceKey}:${
    directUrl ?? (props.loadMediaAsset ? (activeMediaReady ? "worker-ready" : "worker-pending") : "empty")
  }`;
  return (
    <MediaSourceSurface
      key={key}
      {...props}
      directUrl={directUrl}
      activeMediaReady={activeMediaReady}
    />
  );
}

function MediaSourceSurface({
  ctx,
  audioRegistry,
  directUrl,
  activeMediaReady,
  loadMediaAsset,
  onOpenInStandaloneStage,
  onSurfaceRetired,
}: WebMediaSurfaceProps & {
  readonly directUrl: string | null;
  readonly activeMediaReady: boolean;
}) {
  const {
    snapshot,
    target,
    isActiveAudio,
    effectiveMuted,
    isPlaying,
    restorePendingPositionMs,
    onObservePosition,
    onObserveFrame,
    onObserveError,
    onRestorePositionSettled,
  } = ctx;

  const paneId = snapshot.pane_id;
  const mediaGeneration = snapshot.media_generation;
  const mediaElRef = useRef<HTMLMediaElement | null>(null);
  const restoreGuardRef = useRef<RestoreGuardState | null>(null);
  const lastExplicitSeekRef = useRef<string | null>(null);
  const callbacksRef = useRef({
    onObservePosition,
    onObserveFrame,
    onObserveError,
    onRestorePositionSettled,
    onSurfaceRetired,
  });
  callbacksRef.current = {
    onObservePosition,
    onObserveFrame,
    onObserveError,
    onRestorePositionSettled,
    onSurfaceRetired,
  };

  const setMediaElementRef = useCallback((node: HTMLMediaElement | null) => {
    mediaElRef.current = node;
    if (node) node.muted = true;
  }, []);

  // Capture the opening request for this keyed source. Subsequent snapshots
  // still drive playback, observations and standalone-stage input below.
  const request = useRef({ loadMediaAsset, target });
  request.current = { loadMediaAsset, target };
  const [loadedAssetUrl, setLoadedAssetUrl] = useState<string | null>(null);
  const retireAsset = useRef<() => void>(() => {});
  useEffect(() => {
    let retired = false;
    let handle: LoadedMediaAssetHandle | null = null;
    const retire = () => {
      if (retired) return;
      retired = true;
      if (handle) {
        // Retirement can precede React's commit of the queued URL.
        setLoadedAssetUrl(null);
        handle.revoke();
      } else if (directUrl?.startsWith("blob:")) URL.revokeObjectURL?.(directUrl);
    };
    retireAsset.current = retire;
    const { loadMediaAsset: loadAsset, target: activeTarget } = request.current;
    if (!directUrl && loadAsset && activeMediaReady) {
      void loadAsset(paneId, mediaGeneration, activeTarget)
        .then((asset) => {
          if (retired) {
            asset?.revoke();
            return;
          }
          handle = asset;
          setLoadedAssetUrl(asset?.url ?? null);
        })
        .catch(() => {
          if (!retired) setLoadedAssetUrl(null);
        });
    }
    return retire;
  }, [activeMediaReady, directUrl, mediaGeneration, paneId]);

  const resolvedUrl = directUrl ?? loadedAssetUrl;
  const isTimeBasedMedia = target.media_kind === "video" || target.media_kind === "audio";

  // Registry replacement transfers ownership without pausing the live element.
  useEffect(() => {
    const el = mediaElRef.current;
    if (el) audioRegistry.register(paneId, el);
    const unregister = audioRegistry.registerAssetCleanup(paneId, () => retireAsset.current());
    return () => {
      unregister();
      if (el) audioRegistry.unregister(paneId, el);
    };
  }, [audioRegistry, paneId]);

  // 1. Attach media listeners and tear down the element with its source.
  useEffect(() => {
    if (!isTimeBasedMedia) return undefined;
    const el = mediaElRef.current;
    if (!el) return undefined;

    restoreGuardRef.current = null;
    lastExplicitSeekRef.current = null;

    const tryDispatchPendingRestoreSeek = () => {
      const guard = restoreGuardRef.current;
      if (!guard || guard.settled || guard.mediaGeneration !== mediaGeneration) return;
      if (guard.seekDispatched) return;
      if (!(el.readyState >= 1)) return;
      guard.seekDispatched = true;
      const dur = clampDurationMs(el);
      const expectedMs = dur !== null ? Math.min(guard.targetMs, dur) : guard.targetMs;
      const targetSec = Math.max(0, expectedMs / 1000);
      try {
        el.currentTime = targetSec;
      } catch {
        // Wait for next readiness event if browser refuses early seek
        guard.seekDispatched = false;
      }
    };

    const handleLoadedMetadata = () => {
      const dur = clampDurationMs(el);
      if (restoreGuardRef.current && !restoreGuardRef.current.settled) {
        tryDispatchPendingRestoreSeek();
        return;
      }
      if (dur !== null) {
        callbacksRef.current.onObservePosition(readCurrentPositionMs(el), dur);
      }
    };

    const handleCanPlay = () => {
      if (restoreGuardRef.current && !restoreGuardRef.current.settled) {
        tryDispatchPendingRestoreSeek();
      }
    };

    const handleSeeked = () => {
      const settledMs = readCurrentPositionMs(el);
      const guard = restoreGuardRef.current;
      if (guard && !guard.settled && guard.mediaGeneration === mediaGeneration) {
        // P1-8: NEVER falsely settle before our restore seek was actually dispatched
        // OR when an early browser `seeked` fires at 0ms while target is non-zero!
        if (!guard.seekDispatched) {
          tryDispatchPendingRestoreSeek();
          return;
        }
        const dur = clampDurationMs(el);
        const expectedClampedMs = dur !== null ? Math.min(guard.targetMs, dur) : guard.targetMs;
        const deltaMs = Math.abs(settledMs - expectedClampedMs);
        if (expectedClampedMs > RESTORE_SETTLE_TOLERANCE_MS && deltaMs > RESTORE_SETTLE_TOLERANCE_MS) {
          if (guard.retryCount < MAX_RESTORE_SEEK_RETRIES) {
            guard.retryCount += 1;
            try {
              el.currentTime = Math.max(0, expectedClampedMs / 1000);
            } catch {
              // Retry on next readiness event
            }
          }
          return;
        }
        guard.settled = true;
        restoreGuardRef.current = null;
        callbacksRef.current.onRestorePositionSettled(settledMs);
        callbacksRef.current.onObserveFrame(settledMs);
        return;
      }
      callbacksRef.current.onObservePosition(settledMs, clampDurationMs(el));
      callbacksRef.current.onObserveFrame(settledMs);
    };

    const handleTimeUpdate = () => {
      const posMs = readCurrentPositionMs(el);
      const guard = restoreGuardRef.current;
      // Suppress transient pre-seek / 0ms `timeupdate` emissions while restoring!
      if (guard && !guard.settled && guard.mediaGeneration === mediaGeneration) {
        return;
      }
      callbacksRef.current.onObservePosition(posMs, clampDurationMs(el));
    };

    const handleError = () => {
      restoreGuardRef.current = null;
      callbacksRef.current.onObserveError({
        kind: "unavailable",
        message: "Browser media playback failed to load or decode the current target",
        can_retry_in_place: true,
      });
    };

    el.addEventListener("loadedmetadata", handleLoadedMetadata);
    el.addEventListener("canplay", handleCanPlay);
    el.addEventListener("seeked", handleSeeked);
    el.addEventListener("timeupdate", handleTimeUpdate);
    el.addEventListener("error", handleError);

    return () => {
      el.removeEventListener("loadedmetadata", handleLoadedMetadata);
      el.removeEventListener("canplay", handleCanPlay);
      el.removeEventListener("seeked", handleSeeked);
      el.removeEventListener("timeupdate", handleTimeUpdate);
      el.removeEventListener("error", handleError);
      restoreGuardRef.current = null;
      el.muted = true;
      try {
        el.pause();
      } catch {
        // Ignore pause failure during teardown
      }
      el.removeAttribute("src");
      try {
        el.load();
      } catch {
        // Ignore load failure during teardown
      }
      callbacksRef.current.onSurfaceRetired?.({
        paneId,
        fileId: target.file_id,
        mediaGeneration,
      });
    };
  }, [
    isTimeBasedMedia,
    mediaGeneration,
    paneId,
    target.expected_hash,
    target.file_id,
  ]);

  // 2. Arm `RestoreTarget` / `restore_pending_position_ms` OR honor explicit user `Seek(0)`.
  useEffect(() => {
    if (!isTimeBasedMedia) return;
    const el = mediaElRef.current;
    if (!el) return;

    if (restorePendingPositionMs !== null) {
      const existing = restoreGuardRef.current;
      if (
        !existing ||
        existing.mediaGeneration !== mediaGeneration ||
        existing.targetMs !== restorePendingPositionMs
      ) {
        restoreGuardRef.current = {
          mediaGeneration,
          targetMs: restorePendingPositionMs,
          seekDispatched: false,
          retryCount: 0,
          settled: false,
        };
      }
      const guard = restoreGuardRef.current;
      if (guard && !guard.settled && !guard.seekDispatched && el.readyState >= 1) {
        guard.seekDispatched = true;
        const dur = clampDurationMs(el);
        const expectedMs = dur !== null ? Math.min(guard.targetMs, dur) : guard.targetMs;
        try {
          el.currentTime = Math.max(0, expectedMs / 1000);
        } catch {
          guard.seekDispatched = false;
        }
      }
      return;
    }

    // Explicit user seek (including `Seek(0)`!) supersedes any restore guard once
    // Rust clears `restore_pending_position_ms` and sets `position_is_explicit: true`.
    if (snapshot.position_is_explicit) {
      restoreGuardRef.current = null;
      const seekKey = `${mediaGeneration}:${snapshot.position_ms}`;
      if (lastExplicitSeekRef.current !== seekKey) {
        lastExplicitSeekRef.current = seekKey;
        const targetSec = Math.max(0, snapshot.position_ms / 1000);
        if (Math.abs(el.currentTime - targetSec) > 0.001 || snapshot.position_ms === 0) {
          try {
            el.currentTime = targetSec;
          } catch {
            // Element may not have loaded metadata yet
          }
        }
      }
    }
  }, [
    isTimeBasedMedia,
    mediaGeneration,
    restorePendingPositionMs,
    snapshot.position_is_explicit,
    snapshot.position_ms,
  ]);

  // 3. Synchronize dual-playback audio ownership strictly following Rust's authoritative
  //    `effective_muted` & `audio_owner` (`active_audio_pane_id`), muting outgoing panes first.
  useEffect(() => {
    if (!isTimeBasedMedia) return;
    const rustMuted =
      effectiveMuted || snapshot.effective_muted === true || snapshot.user_muted || !isActiveAudio;
    const rustAudioOwner = (snapshot.audio_owner ?? isActiveAudio) && isActiveAudio;
    audioRegistry.syncAudio(paneId, {
      isActiveAudio: rustAudioOwner && !rustMuted,
      userMuted: rustMuted,
      volume: snapshot.volume,
    });
  }, [
    audioRegistry,
    effectiveMuted,
    isActiveAudio,
    isTimeBasedMedia,
    mediaGeneration,
    paneId,
    snapshot.audio_owner,
    snapshot.effective_muted,
    snapshot.user_muted,
    snapshot.volume,
    target.expected_hash,
    target.file_id,
  ]);

  // 4. Synchronize play / pause playback intent (including after `mediaGeneration` remounts!).
  useEffect(() => {
    if (!isTimeBasedMedia) return;
    const el = mediaElRef.current;
    if (!el) return;

    if (isPlaying) {
      if (!resolvedUrl) return;
      if (restorePendingPositionMs !== null) {
        // Wait until restore seek finishes before playing from the restored timestamp.
        return;
      }
      try {
        const playResult = el.play();
        if (playResult && typeof playResult.catch === "function") {
          void playResult.catch(() => {
            // Ignore autoplay restriction errors in headless/test DOM environments.
          });
        }
      } catch {
        // Ignore synchronous play errors
      }
    } else {
      try {
        el.pause();
      } catch {
        // Ignore synchronous pause errors
      }
    }
  }, [
    isPlaying,
    resolvedUrl,
    isTimeBasedMedia,
    mediaGeneration,
    restorePendingPositionMs,
    target.expected_hash,
    target.file_id,
  ]);

  if (target.media_kind === "video") {
    return (
      <div
        className="web-media-surface"
        data-testid="web-media-surface"
        data-pane-id={paneId}
        data-media-kind="video"
        data-media-generation={mediaGeneration}
        data-active-audio={isActiveAudio ? "true" : "false"}
        data-effective-muted={effectiveMuted ? "true" : "false"}
        data-restore-pending-ms={restorePendingPositionMs !== null ? String(restorePendingPositionMs) : ""}
      >
        <video
          ref={setMediaElementRef}
          className="web-media-surface-video"
          data-testid="web-media-video-element"
          data-pane-id={paneId}
          src={resolvedUrl ?? undefined}
          playsInline
          preload="metadata"
        />
        {onOpenInStandaloneStage && (
          <button
            type="button"
            className="trove-btn trove-btn-quiet web-media-standalone-btn"
            data-testid="web-media-open-standalone"
            onClick={(event) => {
              event.stopPropagation();
              void onOpenInStandaloneStage(target);
            }}
          >
            Open Full Stage
          </button>
        )}
      </div>
    );
  }

  if (target.media_kind === "audio") {
    return (
      <div
        className="web-media-surface web-media-surface-audio-wrap"
        data-testid="web-media-surface"
        data-pane-id={paneId}
        data-media-kind="audio"
        data-media-generation={mediaGeneration}
        data-active-audio={isActiveAudio ? "true" : "false"}
        data-effective-muted={effectiveMuted ? "true" : "false"}
        data-restore-pending-ms={restorePendingPositionMs !== null ? String(restorePendingPositionMs) : ""}
      >
        <audio
          ref={setMediaElementRef}
          data-testid="web-media-audio-element"
          data-pane-id={paneId}
          src={resolvedUrl ?? undefined}
          preload="metadata"
        />
        <div className="web-media-surface-placeholder">
          <strong>{target.title}</strong>
          <span>Audio track · {target.file_id}</span>
        </div>
      </div>
    );
  }

  // Image / comic / other static visual target
  return (
    <div
      className="web-media-surface web-media-surface-image-wrap"
      data-testid="web-media-surface"
      data-pane-id={paneId}
      data-media-kind={target.media_kind}
      data-media-generation={mediaGeneration}
    >
      {resolvedUrl ? (
        <img
          src={resolvedUrl}
          alt={target.title}
          className="web-media-surface-image"
          data-testid="web-media-image-element"
          onLoad={() => {
            onObserveFrame(0);
          }}
          onError={() => {
            onObserveError({
              kind: "unavailable",
              message: "Failed to load image surface",
              can_retry_in_place: true,
            });
          }}
        />
      ) : (
        <div className="web-media-surface-placeholder" data-testid="web-media-static-placeholder">
          <strong>{target.title}</strong>
          <span>
            {target.media_kind} · {target.file_id}
          </span>
        </div>
      )}
      {onOpenInStandaloneStage && (
        <button
          type="button"
          className="trove-btn trove-btn-quiet web-media-standalone-btn"
          data-testid="web-media-open-standalone"
          onClick={(event) => {
            event.stopPropagation();
            void onOpenInStandaloneStage(target);
          }}
        >
          Open Full Stage
        </button>
      )}
    </div>
  );
}

/**
 * Create a reusable `renderMediaSurface(ctx)` callback for `<WorkspaceShell />`
 * sharing a single `WebAudioHandoffRegistry` across all split panes.
 */
export function createWebMediaSurfaceRenderer(
  options: WebMediaSurfaceOptions = {},
): {
  readonly audioRegistry: WebAudioHandoffRegistry;
  readonly renderMediaSurface: (ctx: MediaSurfaceRenderContext) => ReactNode;
} {
  const audioRegistry = options.audioRegistry ?? new WebAudioHandoffRegistry();
  const renderMediaSurface = (ctx: MediaSurfaceRenderContext): ReactNode => (
    <WebMediaSurface
      ctx={ctx}
      audioRegistry={audioRegistry}
      {...(options.resolveMediaUrl ? { resolveMediaUrl: options.resolveMediaUrl } : {})}
      {...(options.loadMediaAsset ? { loadMediaAsset: options.loadMediaAsset } : {})}
      {...(options.onOpenInStandaloneStage
        ? { onOpenInStandaloneStage: options.onOpenInStandaloneStage }
        : {})}
      {...(options.onSurfaceRetired ? { onSurfaceRetired: options.onSurfaceRetired } : {})}
    />
  );

  return { audioRegistry, renderMediaSurface };
}
