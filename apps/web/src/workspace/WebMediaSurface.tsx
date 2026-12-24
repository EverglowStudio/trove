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
import type { MediaOpenTarget, MediaSurfaceRenderContext } from "@trove/panels";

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
    mediaGeneration: number,
    target: MediaOpenTarget,
  ) => Promise<LoadedMediaAssetHandle | null>;
  /** Optional hook to open the current target inside the standalone `#/media` stage. */
  readonly onOpenInStandaloneStage?: (target: MediaOpenTarget) => void | Promise<void>;
  /** Optional lifecycle hook fired when a pane's media element/surface is cleaned up. */
  readonly onSurfaceRetired?: (info: {
    readonly paneId: string;
    readonly fileId: string;
    readonly mediaGeneration: number;
  }) => void;
}

interface WebMediaSurfaceProps {
  readonly ctx: MediaSurfaceRenderContext;
  readonly audioRegistry: WebAudioHandoffRegistry;
  readonly resolveMediaUrl?: (target: MediaOpenTarget) => string | null;
  readonly loadMediaAsset?: (
    paneId: string,
    mediaGeneration: number,
    target: MediaOpenTarget,
  ) => Promise<LoadedMediaAssetHandle | null>;
  readonly onOpenInStandaloneStage?: (target: MediaOpenTarget) => void | Promise<void>;
  readonly onSurfaceRetired?: (info: {
    readonly paneId: string;
    readonly fileId: string;
    readonly mediaGeneration: number;
  }) => void;
}

interface RestoreGuardState {
  readonly mediaGeneration: number;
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

export function WebMediaSurface({
  ctx,
  audioRegistry,
  resolveMediaUrl,
  loadMediaAsset,
  onOpenInStandaloneStage,
  onSurfaceRetired,
}: WebMediaSurfaceProps) {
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
  const lastBoundMediaElRef = useRef<HTMLMediaElement | null>(null);
  const initializedElementsRef = useRef<WeakSet<HTMLMediaElement>>(new WeakSet());
  const [elementVersion, setElementVersion] = useState(0);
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

  // P1-8: Stable callback ref (never inline!) tracking real DOM element replacements
  // across `mediaGeneration` remounts WITHOUT triggering a redundant cleanup on initial mount.
  const setMediaElementRef = useCallback((node: HTMLMediaElement | null) => {
    if (mediaElRef.current === node) return;
    mediaElRef.current = node;
    if (node) {
      if (!initializedElementsRef.current.has(node)) {
        initializedElementsRef.current.add(node);
        // Newly mounted media element always starts muted until `syncAudio` confirms ownership.
        node.muted = true;
      }
      if (lastBoundMediaElRef.current !== null && lastBoundMediaElRef.current !== node) {
        setElementVersion((prev) => prev + 1);
      }
      lastBoundMediaElRef.current = node;
    }
  }, []);

  const directUrl = useMemo(
    () => (resolveMediaUrl ? resolveMediaUrl(target) : null),
    [resolveMediaUrl, target],
  );

  // P1-7: Load real playable bytes from Rust `TroveUiMediaStage.activeMedia()` when no direct URL is supplied.
  const [loadedAssetUrl, setLoadedAssetUrl] = useState<string | null>(null);
  useEffect(() => {
    if (directUrl || !loadMediaAsset) {
      setLoadedAssetUrl(null);
      return undefined;
    }

    let cancelled = false;
    let activeRevoke: (() => void) | null = null;
    let unregisterRegistryCleanup: (() => void) | null = null;

    const cleanupAsset = () => {
      if (unregisterRegistryCleanup) {
        unregisterRegistryCleanup();
        unregisterRegistryCleanup = null;
      }
      if (activeRevoke) {
        const fn = activeRevoke;
        activeRevoke = null;
        try {
          fn();
        } catch {
          // Ignore revoke failure
        }
      }
    };

    void loadMediaAsset(paneId, mediaGeneration, target)
      .then((asset) => {
        if (cancelled) {
          asset?.revoke();
          return;
        }
        if (!asset) {
          setLoadedAssetUrl(null);
          return;
        }
        let revoked = false;
        const safeRevoke = () => {
          if (revoked) return;
          revoked = true;
          asset.revoke();
        };
        activeRevoke = safeRevoke;
        unregisterRegistryCleanup = audioRegistry.registerAssetCleanup(paneId, safeRevoke);
        setLoadedAssetUrl(asset.url);
      })
      .catch(() => {
        if (!cancelled) {
          setLoadedAssetUrl(null);
        }
      });

    return () => {
      cancelled = true;
      setLoadedAssetUrl(null);
      cleanupAsset();
    };
  }, [
    audioRegistry,
    directUrl,
    loadMediaAsset,
    mediaGeneration,
    paneId,
    target.expected_hash,
    target.file_id,
    target,
  ]);

  const resolvedUrl = directUrl ?? loadedAssetUrl;

  const isTimeBasedMedia = target.media_kind === "video" || target.media_kind === "audio";

  // 1. Register media element with audio handoff registry + deterministic teardown
  //    on unmount or `(paneId, file_id, expected_hash, media_generation, elementVersion)` change.
  useEffect(() => {
    if (!isTimeBasedMedia) return undefined;
    const el = mediaElRef.current;
    if (!el) return undefined;

    audioRegistry.register(paneId, el);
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
      audioRegistry.unregister(paneId, el);
      const srcAttr = el.getAttribute("src");
      el.removeAttribute("src");
      try {
        el.load();
      } catch {
        // Ignore load failure during teardown
      }
      if (srcAttr && srcAttr.startsWith("blob:") && typeof URL.revokeObjectURL === "function") {
        try {
          URL.revokeObjectURL(srcAttr);
        } catch {
          // Ignore revoke failure
        }
      }
      callbacksRef.current.onSurfaceRetired?.({
        paneId,
        fileId: target.file_id,
        mediaGeneration,
      });
    };
  }, [
    audioRegistry,
    elementVersion,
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
    elementVersion,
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
    elementVersion,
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
    elementVersion,
    isPlaying,
    isTimeBasedMedia,
    mediaGeneration,
    restorePendingPositionMs,
    target.expected_hash,
    target.file_id,
  ]);

  const stageKey = `${paneId}:${target.file_id}:${target.expected_hash}:${mediaGeneration}`;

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
          key={stageKey}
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
          key={stageKey}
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
          key={stageKey}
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
