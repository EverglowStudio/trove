/**
 * Hardware-accelerated Electron Media Surface for `<WorkspaceShell renderMediaSurface={...} />`.
 *
 * Security & performance invariants:
 * - Zero media bytes over IPC, zero whole-file JS buffering: `<video>` / `<audio>` / `<img>`
 *   stream directly from authenticated `trove-media://media/<token>/<handleId>`.
 * - True `RestoreTarget` / `restore_pending_position_ms`: waits for `loadedmetadata`, seeks
 *   to `restore_pending_position_ms / 1000`, and dispatches `restore_position_settled` ONLY
 *   after `seeked` fires (or after `loadedmetadata` confirms `currentTime === 0` for 0 ms).
 * - Explicit user `Seek(0)` epoch guard: respects `position_is_explicit` and user seek
 *   timestamps so a stale pending restore NEVER clobbers an explicit user seek to 0.
 * - Dual-playback mute-before-activate handoff: mutes every outgoing media element BEFORE
 *   unmuting the incoming active audio pane, strictly obeying `user_muted || !isActiveAudio`.
 * - Deterministic stream teardown on unmount / target change / `prepare-close`: pauses,
 *   clears `src`, and calls `load()` so Chromium immediately aborts the HTTP Range request
 *   and Electron Main Process cancels the Rust `TroveMediaReadTask` & `Compressed` leases.
 */

import { useCallback, useEffect, useLayoutEffect, useRef } from "react";
import type { MediaStageError, MediaSurfaceRenderContext } from "@trove/panels";
import type { DesktopMediaStreamDescriptor } from "./desktop-bridge.ts";

export interface ElectronMediaSurfaceProps {
  readonly ctx: MediaSurfaceRenderContext;
  readonly streamDescriptor: DesktopMediaStreamDescriptor | null;
}

const mountedMediaElements = new Set<HTMLMediaElement>();
const initializedMediaElements = new WeakSet<HTMLMediaElement>();
const RESTORE_SETTLE_TOLERANCE_MS = 500;
const MAX_RESTORE_SEEK_RETRIES = 3;

function detachMediaElement(el: HTMLMediaElement): void {
  try {
    if (typeof el.pause === "function") {
      el.pause();
    }
  } catch {
    // Ignore pause failures on already-detached elements.
  }
  el.muted = true;
  el.removeAttribute("src");
  try {
    el.src = "";
  } catch {
    // Ignore readonly src in minimal mock environments.
  }
  try {
    if (typeof el.load === "function") {
      el.load();
    }
  } catch {
    // Ignore load failures during teardown.
  }
}

/**
 * Synchronously detach every mounted `<video>` / `<audio>` element so Chromium
 * immediately closes all active `trove-media://` HTTP Range streams before window
 * teardown or quit drain begins.
 */
export function detachAllActiveMediaElements(): number {
  const elements = Array.from(mountedMediaElements);
  mountedMediaElements.clear();
  for (const el of elements) {
    detachMediaElement(el);
  }
  return elements.length;
}

function resolveEffectiveMediaKind(
  ctx: MediaSurfaceRenderContext,
  descriptor: DesktopMediaStreamDescriptor | null,
): "video" | "audio" | "image" | "other" {
  const kind = ctx.target.media_kind;
  if (kind === "video" || kind === "audio") return kind;
  if (kind === "image" || kind === "comic") return "image";
  const ct = descriptor?.contentType?.toLowerCase() ?? "";
  if (ct.startsWith("video/")) return "video";
  if (ct.startsWith("audio/")) return "audio";
  if (ct.startsWith("image/")) return "image";
  return "other";
}

function classifyMediaElementError(el: HTMLMediaElement): MediaStageError {
  const code = el.error?.code ?? 0;
  if (code === 4) {
    return {
      kind: "unsupported",
      message: el.error?.message || "Media format is not supported by hardware playback.",
      can_retry_in_place: false,
    };
  }
  if (code === 2) {
    return {
      kind: "unavailable",
      message: el.error?.message || "Media stream interrupted while reading from host.",
      can_retry_in_place: true,
    };
  }
  return {
    kind: "unavailable",
    message: el.error?.message || "Media playback failed.",
    can_retry_in_place: true,
  };
}

/**
 * Strictly obey Rust `MediaStageSnapshot.effective_muted` and `WorkspaceSnapshot.active_audio_pane_id`
 * without maintaining an independent JS audio-ownership mutex set. Mutes any outgoing mounted DOM
 * media element before unmuting the incoming Rust-authorized element so React commit order never
 * produces dual-unmuted overlap.
 */
function applyRustAudioMuteState(el: HTMLMediaElement, effectiveMuted: boolean): void {
  if (effectiveMuted) {
    el.muted = true;
    return;
  }
  for (const other of mountedMediaElements) {
    if (other !== el && !other.muted) {
      other.muted = true;
    }
  }
  el.muted = false;
}

interface RestoreTrackingState {
  targetIdentity: string;
  metadataLoaded: boolean;
  restoreSeekIssuedMs: number | null;
  restoreRetryCount: number;
  settledRestoreKey: string | null;
  explicitUserSeek: {
    readonly targetIdentity: string;
    readonly targetMs: number;
    readonly timestampMs: number;
  } | null;
}

export function ElectronMediaSurface({ ctx, streamDescriptor }: ElectronMediaSurfaceProps) {
  const {
    snapshot,
    target,
    isActiveAudio,
    isPlaying,
    restorePendingPositionMs,
    onObservePosition,
    onObserveFrame,
    onObserveError,
    onRestorePositionSettled,
  } = ctx;

  const mediaRef = useRef<HTMLMediaElement | null>(null);
  // P1-4: Memoized callback ref (stable identity) + WeakSet ensures brand-new DOM elements
  // start muted before useLayoutEffect runs mute-before-activate, while ordinary React re-renders
  // (e.g. position_ms ticks) NEVER detach/re-attach the ref or mute an active audio player!
  const setMediaElementRef = useCallback((node: HTMLMediaElement | null) => {
    if (node && !initializedMediaElements.has(node)) {
      initializedMediaElements.add(node);
      node.muted = true;
    }
    mediaRef.current = node;
  }, []);
  const callbacksRef = useRef({
    onObservePosition,
    onObserveFrame,
    onObserveError,
    onRestorePositionSettled,
  });
  callbacksRef.current = {
    onObservePosition,
    onObserveFrame,
    onObserveError,
    onRestorePositionSettled,
  };

  const streamUrl = streamDescriptor?.url ?? null;
  const mediaKind = resolveEffectiveMediaKind(ctx, streamDescriptor);
  const targetIdentity = `${target.file_id}:${target.expected_hash}:${snapshot.media_generation}`;
  // Sink 8: Strictly obey Rust `effective_muted` (`user_muted || !active_audio_pane_id`).
  const effectiveMuted =
    ctx.effectiveMuted || snapshot.effective_muted === true || snapshot.user_muted || !isActiveAudio;
  const playbackState = snapshot.playback_state;
  const explicitSeekTargetMs =
    playbackState.state === "seeking"
      ? playbackState.target_ms
      : snapshot.position_is_explicit
        ? snapshot.position_ms
        : null;

  const trackingRef = useRef<RestoreTrackingState>({
    targetIdentity,
    metadataLoaded: false,
    restoreSeekIssuedMs: null,
    restoreRetryCount: 0,
    settledRestoreKey: null,
    explicitUserSeek: null,
  });

  // Reset per-target restore tracking whenever target identity changes.
  if (trackingRef.current.targetIdentity !== targetIdentity) {
    trackingRef.current = {
      targetIdentity,
      metadataLoaded: false,
      restoreSeekIssuedMs: null,
      restoreRetryCount: 0,
      settledRestoreKey: null,
      explicitUserSeek: null,
    };
  }

  // Record explicit user seek epoch (e.g. explicit Seek(0)) so stale pending restores NEVER clobber it!
  if (explicitSeekTargetMs !== null) {
    const prevExplicit = trackingRef.current.explicitUserSeek;
    if (
      !prevExplicit ||
      prevExplicit.targetIdentity !== targetIdentity ||
      prevExplicit.targetMs !== explicitSeekTargetMs
    ) {
      trackingRef.current.explicitUserSeek = {
        targetIdentity,
        targetMs: explicitSeekTargetMs,
        timestampMs: Date.now(),
      };
      trackingRef.current.restoreSeekIssuedMs = null;
    }
  }

  // Synchronously enforce Rust-owned audio mute state and volume on every commit.
  useLayoutEffect(() => {
    const el = mediaRef.current;
    if (!el || (mediaKind !== "video" && mediaKind !== "audio")) return;
    applyRustAudioMuteState(el, effectiveMuted);
    const clampedVolume = Number.isFinite(snapshot.volume)
      ? Math.max(0, Math.min(1, snapshot.volume))
      : 1;
    el.volume = clampedVolume;
  }, [effectiveMuted, mediaKind, snapshot.volume, streamUrl, targetIdentity]);

  // Register mounted media element and guarantee clean stream teardown on unmount or target/URL change.
  useEffect(() => {
    const el = mediaRef.current;
    if (!el || !streamUrl || (mediaKind !== "video" && mediaKind !== "audio")) return;
    // Re-attach src if React 18 StrictMode double-invoked cleanup on the same DOM element.
    if (el.getAttribute("src") !== streamUrl) {
      el.setAttribute("src", streamUrl);
    }
    mountedMediaElements.add(el);
    applyRustAudioMuteState(el, effectiveMuted);

    return () => {
      mountedMediaElements.delete(el);
      detachMediaElement(el);
    };
    // Intentionally scoped to element identity + target/stream switches so teardown aborts old Range stream.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [mediaKind, streamUrl, targetIdentity]);

  // Apply restore seek or explicit user seek once metadata is loaded.
  useEffect(() => {
    const el = mediaRef.current;
    if (!el || !streamUrl || (mediaKind !== "video" && mediaKind !== "audio")) return;

    const applySeekState = () => {
      const state = trackingRef.current;
      if (!state.metadataLoaded && (el.readyState ?? 0) >= 1) {
        state.metadataLoaded = true;
      }
      if (!state.metadataLoaded) return;

      // Explicit user seek ALWAYS wins over any stale restore_pending_position_ms!
      if (state.explicitUserSeek && state.explicitUserSeek.targetIdentity === targetIdentity) {
        const desiredSec = Math.max(0, state.explicitUserSeek.targetMs / 1000);
        const currentSec = Number.isFinite(el.currentTime) ? el.currentTime : 0;
        if (Math.abs(currentSec - desiredSec) > 0.05) {
          el.currentTime = desiredSec;
        }
        return;
      }

      if (restorePendingPositionMs === null) {
        return;
      }

      const restoreKey = `${targetIdentity}:${restorePendingPositionMs}`;
      if (state.settledRestoreKey === restoreKey) {
        return;
      }

      const durationMs =
        Number.isFinite(el.duration) && el.duration > 0 ? Math.round(el.duration * 1000) : null;
      const expectedMs =
        durationMs !== null && durationMs > 0
          ? Math.min(restorePendingPositionMs, durationMs)
          : restorePendingPositionMs;
      const desiredSec = Math.max(0, expectedMs / 1000);
      const currentSec = Number.isFinite(el.currentTime) ? el.currentTime : 0;

      if (expectedMs === 0 && Math.abs(currentSec) < 0.01) {
        // Metadata loaded and element confirmed at 0 ms: settle cleanly without faking before metadata!
        state.settledRestoreKey = restoreKey;
        state.restoreSeekIssuedMs = null;
        state.restoreRetryCount = 0;
        callbacksRef.current.onRestorePositionSettled(0);
        return;
      }

      if (state.restoreSeekIssuedMs !== restorePendingPositionMs) {
        state.restoreSeekIssuedMs = restorePendingPositionMs;
        state.restoreRetryCount = 0;
        el.currentTime = desiredSec;
      }
    };

    const handleLoadedMetadata = () => {
      const state = trackingRef.current;
      state.metadataLoaded = true;
      const durationMs =
        Number.isFinite(el.duration) && el.duration > 0 ? Math.round(el.duration * 1000) : null;
      applySeekState();
      // Only report initial position on loadedmetadata when no restore is still awaiting `seeked`.
      const waitingOnRestore =
        restorePendingPositionMs !== null &&
        !(state.explicitUserSeek && state.explicitUserSeek.targetIdentity === targetIdentity) &&
        state.settledRestoreKey !== `${targetIdentity}:${restorePendingPositionMs}`;
      if (!waitingOnRestore) {
        const posMs = Math.max(0, Math.round((Number.isFinite(el.currentTime) ? el.currentTime : 0) * 1000));
        callbacksRef.current.onObservePosition(posMs, durationMs);
        callbacksRef.current.onObserveFrame(posMs);
      }
    };

    const handleSeeked = () => {
      const state = trackingRef.current;
      const currentPosMs = Math.max(
        0,
        Math.round((Number.isFinite(el.currentTime) ? el.currentTime : 0) * 1000),
      );
      const durationMs =
        Number.isFinite(el.duration) && el.duration > 0 ? Math.round(el.duration * 1000) : null;

      if (
        state.metadataLoaded &&
        state.restoreSeekIssuedMs !== null &&
        !(state.explicitUserSeek && state.explicitUserSeek.targetIdentity === targetIdentity)
      ) {
        const targetRestoreMs = state.restoreSeekIssuedMs;
        const expectedMs =
          durationMs !== null && durationMs > 0
            ? Math.min(targetRestoreMs, durationMs)
            : targetRestoreMs;
        // P1-6: Never let a spurious early `seeked` (e.g. at 0 ms for a 42500 ms target)
        // falsely settle the restore guard and clobber the saved playback position!
        if (Math.abs(currentPosMs - expectedMs) > RESTORE_SETTLE_TOLERANCE_MS) {
          if (state.restoreRetryCount < MAX_RESTORE_SEEK_RETRIES) {
            state.restoreRetryCount += 1;
            el.currentTime = Math.max(0, expectedMs / 1000);
          }
          return;
        }
        state.settledRestoreKey = `${targetIdentity}:${targetRestoreMs}`;
        state.restoreSeekIssuedMs = null;
        state.restoreRetryCount = 0;
        callbacksRef.current.onRestorePositionSettled(currentPosMs);
      }

      callbacksRef.current.onObserveFrame(currentPosMs);
      callbacksRef.current.onObservePosition(currentPosMs, durationMs);
    };

    const handleTimeUpdate = () => {
      const state = trackingRef.current;
      const hasExplicitSeek = Boolean(
        state.explicitUserSeek && state.explicitUserSeek.targetIdentity === targetIdentity,
      );
      const waitingOnRestore =
        restorePendingPositionMs !== null &&
        !hasExplicitSeek &&
        state.settledRestoreKey !== `${targetIdentity}:${restorePendingPositionMs}`;
      if (waitingOnRestore) {
        // Never report pre-seek 0 ms position while awaiting restore_pending_position_ms!
        return;
      }
      const posMs = Math.max(
        0,
        Math.round((Number.isFinite(el.currentTime) ? el.currentTime : 0) * 1000),
      );
      const durationMs =
        Number.isFinite(el.duration) && el.duration > 0 ? Math.round(el.duration * 1000) : null;
      callbacksRef.current.onObservePosition(posMs, durationMs);
    };

    const handleError = () => {
      callbacksRef.current.onObserveError(classifyMediaElementError(el));
    };

    el.addEventListener("loadedmetadata", handleLoadedMetadata);
    el.addEventListener("seeked", handleSeeked);
    el.addEventListener("timeupdate", handleTimeUpdate);
    el.addEventListener("error", handleError);

    // If metadata is already loaded (e.g. seek/restore prop update on same element), apply immediately.
    applySeekState();

    return () => {
      el.removeEventListener("loadedmetadata", handleLoadedMetadata);
      el.removeEventListener("seeked", handleSeeked);
      el.removeEventListener("timeupdate", handleTimeUpdate);
      el.removeEventListener("error", handleError);
    };
  }, [explicitSeekTargetMs, mediaKind, restorePendingPositionMs, streamUrl, targetIdentity]);

  // Drive hardware play / pause state after restore settles (or immediately if explicit user seek).
  useEffect(() => {
    const el = mediaRef.current;
    if (!el || !streamUrl || (mediaKind !== "video" && mediaKind !== "audio")) return;

    const state = trackingRef.current;
    const hasExplicitSeek = Boolean(
      state.explicitUserSeek && state.explicitUserSeek.targetIdentity === targetIdentity,
    );
    const waitingOnRestore =
      restorePendingPositionMs !== null &&
      !hasExplicitSeek &&
      state.settledRestoreKey !== `${targetIdentity}:${restorePendingPositionMs}`;

    if (isPlaying && !waitingOnRestore) {
      if (typeof el.play === "function") {
        const promise = el.play();
        if (promise && typeof promise.catch === "function") {
          void promise.catch(() => {
            // Autoplay or interrupted play transitions are non-fatal; snapshot remains authoritative.
          });
        }
      }
    } else if (!isPlaying) {
      if (typeof el.pause === "function") {
        el.pause();
      }
    }
  }, [isPlaying, mediaKind, restorePendingPositionMs, streamUrl, targetIdentity]);

  if (!streamUrl) {
    return (
      <div
        className="electron-media-loading"
        data-testid={`electron-media-loading-${snapshot.pane_id}`}
        data-media-kind={mediaKind}
      >
        <span>Preparing media stream for {target.title}…</span>
      </div>
    );
  }

  if (mediaKind === "image") {
    return (
      <img
        key={targetIdentity}
        className="electron-media-image"
        src={streamUrl}
        alt={target.title}
        decoding="async"
        draggable={false}
        data-testid={`electron-media-image-${snapshot.pane_id}`}
        data-stream-url={streamUrl}
        onLoad={() => {
          onObserveFrame(0);
          onObservePosition(0, null);
        }}
        onError={() => {
          onObserveError({
            kind: "unavailable",
            message: `Unable to load image "${target.title}".`,
            can_retry_in_place: true,
          });
        }}
      />
    );
  }

  if (mediaKind === "audio") {
    return (
      <div
        className="electron-media-audio-wrapper"
        data-testid={`electron-media-audio-container-${snapshot.pane_id}`}
      >
        <div className="electron-media-audio-card">
          <strong>{target.title}</strong>
          <span className="electron-media-audio-meta">
            {streamDescriptor?.contentType ?? "audio"}
          </span>
        </div>
        <audio
          key={targetIdentity}
          ref={setMediaElementRef}
          className="electron-media-audio"
          src={streamUrl}
          preload="metadata"
          data-testid={`electron-media-audio-${snapshot.pane_id}`}
          data-stream-url={streamUrl}
          data-effective-muted={effectiveMuted ? "true" : "false"}
        />
      </div>
    );
  }

  if (mediaKind === "video") {
    return (
      <video
        key={targetIdentity}
        ref={setMediaElementRef}
        className="electron-media-video"
        src={streamUrl}
        preload="metadata"
        playsInline
        data-testid={`electron-media-video-${snapshot.pane_id}`}
        data-stream-url={streamUrl}
        data-effective-muted={effectiveMuted ? "true" : "false"}
      />
    );
  }

  return (
    <div
      className="electron-media-unsupported"
      data-testid={`electron-media-unsupported-${snapshot.pane_id}`}
    >
      <span>Preview is not available for {target.title}.</span>
    </div>
  );
}
