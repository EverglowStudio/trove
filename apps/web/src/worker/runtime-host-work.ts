/**
 * Full 4-tuple `(instance_id, session_id, generation, task_id)` host-work
 * coordinator for Rust `WorkspaceWork`, `MediaStageWork`, and `ThumbnailWork`
 * (including strict two-phase `acknowledgeThumbnailBatch`) live and during close.
 */

import type { CoordinatorSnapshot, UiError, U64String } from "@trove/panels";
import type {
  HostTaskRef,
  ThumbnailKeyLike,
  ThumbnailRequestLike,
  WorkerOutboundMessage,
} from "./protocol.ts";
import {
  formatTaskKey,
  parseLosslessBigInt,
  parsePendingDirectives,
  toU64String,
  type ParsedPendingDirective,
} from "./runtime-envelope.ts";
import { readBoundedMediaSessionBytes } from "./runtime-media.ts";
import type {
  WorkerAsyncStream,
  WorkerCoordinatorHandle,
  WorkerLibraryMediaHandle,
  WorkerUiAppHandle,
} from "./runtime-types.ts";

export type MediaHostWorkPayload =
  | { readonly kind: "retire_native_media"; readonly pane_id: string; readonly generation: U64String | number }
  | { readonly kind: "stop_audio"; readonly pane_id: string; readonly media_generation?: U64String | number | null }
  | { readonly kind: "release_surfaces"; readonly pane_id: string }
  | { readonly kind: "await_backend_close"; readonly pane_id: string };

export type WorkspaceHostWorkPayload =
  | { readonly kind: "clone_view_session"; readonly from_session_id: string; readonly to_session_id: string }
  | { readonly kind: "open_media_in_pane"; readonly tab_id: string; readonly pane_id: string }
  | { readonly kind: "pause_media_pane"; readonly pane_id: string }
  | { readonly kind: "resume_media_pane"; readonly pane_id: string; readonly position_ms: number }
  | { readonly kind: "mute_audio_pane"; readonly pane_id: string }
  | { readonly kind: "apply_audio_state"; readonly pane_id: string; readonly volume: number; readonly effective_muted: boolean }
  | { readonly kind: "stop_audio_track"; readonly pane_id: string }
  | { readonly kind: "drain_tab_resources"; readonly tab_id: string; readonly pane_ids: readonly string[]; readonly view_session_ids: readonly string[]; readonly media_pane_ids: readonly string[] }
  | { readonly kind: "drain_all_sessions"; readonly pane_ids: readonly string[]; readonly view_session_ids: readonly string[]; readonly media_pane_ids: readonly string[] };

export type ThumbnailHostWorkPayload =
  | { readonly kind: "decode_thumbnail"; readonly viewport_id: string; readonly generation: U64String | number; readonly request: ThumbnailRequestLike }
  | { readonly kind: "release_lease"; readonly lease_id: string; readonly key: ThumbnailKeyLike }
  | { readonly kind: "evict_cache_entry"; readonly key: ThumbnailKeyLike };

interface PendingAckWaiter {
  readonly resolve: (reply: Readonly<Record<string, unknown>>) => void;
  readonly timer: ReturnType<typeof setTimeout>;
  readonly timeoutReply: Readonly<Record<string, unknown>>;
}

export interface HostWorkManagerDeps {
  readonly emit: (message: WorkerOutboundMessage) => void;
  readonly trackTeardown: (promise: Promise<void>) => void;
  readonly syncCoordinatorPanes: () => Promise<unknown>;
  readonly isClosed: () => boolean;
  readonly ackTimeoutMs: number;
  readonly releaseReference?: (handle: unknown) => void;
}

export class CoordinatorHostWorkManager {
  private readonly mediaAcks = new Map<string, PendingAckWaiter>();
  private readonly workspaceAcks = new Map<string, PendingAckWaiter>();
  private readonly settledMedia = new Set<string>();
  private readonly settledWorkspace = new Set<string>();
  private readonly settledThumbs = new Set<string>();
  private thumbnailLeaseSeq = 0;

  constructor(private readonly deps: HostWorkManagerDeps) {}

  resetForNewConnection(): void {
    this.settledMedia.clear();
    this.settledWorkspace.clear();
    this.settledThumbs.clear();
  }

  clearMediaPaneTracking(paneId: string): void {
    const marker = `\0${paneId}\0`;
    for (const key of Array.from(this.settledMedia)) {
      if (key.includes(marker)) this.settledMedia.delete(key);
    }
  }

  hasPendingMediaAck(task: HostTaskRef): boolean {
    return this.mediaAcks.has(formatTaskKey(task));
  }

  hasPendingWorkspaceAck(task: HostTaskRef): boolean {
    return this.workspaceAcks.has(formatTaskKey(task));
  }

  resolveMediaAck(task: HostTaskRef, reply: Readonly<Record<string, unknown>>): boolean {
    const key = formatTaskKey(task);
    const waiter = this.mediaAcks.get(key);
    if (!waiter) return false;
    this.mediaAcks.delete(key);
    clearTimeout(waiter.timer);
    waiter.resolve(reply);
    return true;
  }

  resolveWorkspaceAck(task: HostTaskRef, reply: Readonly<Record<string, unknown>>): boolean {
    const key = formatTaskKey(task);
    const waiter = this.workspaceAcks.get(key);
    if (!waiter) return false;
    this.workspaceAcks.delete(key);
    clearTimeout(waiter.timer);
    waiter.resolve(reply);
    return true;
  }

  cancelAllPendingAcks(): void {
    for (const [key, waiter] of Array.from(this.mediaAcks.entries())) {
      this.mediaAcks.delete(key);
      clearTimeout(waiter.timer);
      waiter.resolve(waiter.timeoutReply);
    }
    for (const [key, waiter] of Array.from(this.workspaceAcks.entries())) {
      this.workspaceAcks.delete(key);
      clearTimeout(waiter.timer);
      waiter.resolve(waiter.timeoutReply);
    }
  }

  private buildMediaTimeoutReply(workKind: string, generation: U64String): Readonly<Record<string, unknown>> {
    const timeoutError: UiError = {
      code: "deadline_exceeded",
      message: `Main-thread media host did not acknowledge ${workKind} before timeout`,
      retryable: false,
    };
    if (workKind === "retire_native_media") {
      return { kind: "native_media_retired", generation, error: timeoutError.message };
    }
    if (workKind === "stop_audio") return { kind: "audio_stopped", error: timeoutError };
    if (workKind === "release_surfaces") return { kind: "surfaces_released", error: timeoutError };
    return { kind: "backend_closed", acknowledged: false, error: timeoutError };
  }

  private requestMediaAck(
    paneId: string,
    task: HostTaskRef,
    workKind: "retire_native_media" | "stop_audio" | "release_surfaces" | "await_backend_close",
    generation: U64String,
  ): Promise<Readonly<Record<string, unknown>>> {
    const key = formatTaskKey(task);
    const timeoutReply = this.buildMediaTimeoutReply(workKind, generation);
    return new Promise((resolve) => {
      const timer = setTimeout(() => {
        const pending = this.mediaAcks.get(key);
        if (!pending) return;
        this.mediaAcks.delete(key);
        pending.resolve(pending.timeoutReply);
      }, this.deps.ackTimeoutMs);
      this.mediaAcks.set(key, { resolve, timer, timeoutReply });
      this.deps.emit({
        type: "fact",
        domain: "mediaStage",
        sessionKey: paneId,
        kind: workKind,
        payload: {
          paneId,
          task,
          ...(workKind === "retire_native_media" ? { generation } : {}),
        },
      });
    });
  }

  private requestWorkspaceAck(
    workKind: "pause_media_pane" | "resume_media_pane" | "mute_audio_pane" | "apply_audio_state" | "stop_audio_track",
    paneId: string,
    task: HostTaskRef,
    extraPayload: Readonly<Record<string, unknown>>,
  ): Promise<Readonly<Record<string, unknown>>> {
    const key = formatTaskKey(task);
    const timeoutReply: Readonly<Record<string, unknown>> = {
      kind: "directive_completed",
      directive_kind: workKind,
      target: paneId,
      error: {
        code: "deadline_exceeded",
        message: `Main-thread workspace host did not acknowledge ${workKind} before timeout`,
        retryable: false,
      } satisfies UiError,
    };
    return new Promise((resolve) => {
      const timer = setTimeout(() => {
        const pending = this.workspaceAcks.get(key);
        if (!pending) return;
        this.workspaceAcks.delete(key);
        pending.resolve(pending.timeoutReply);
      }, this.deps.ackTimeoutMs);
      this.workspaceAcks.set(key, { resolve, timer, timeoutReply });
      this.deps.emit({
        type: "fact",
        domain: "workspace",
        sessionKey: paneId,
        kind: workKind,
        payload: { paneId, task, ...extraPayload },
      });
    });
  }

  settleWorkspaceDirectives(
    coord: WorkerCoordinatorHandle,
    directives: readonly ParsedPendingDirective<WorkspaceHostWorkPayload>[],
    isStillCurrent: () => boolean,
    settledSet = this.settledWorkspace,
  ): Promise<void>[] {
    if (directives.length === 0 || typeof coord.completeWorkspaceWorkJson !== "function") return [];
    const tasks: Promise<void>[] = [];
    for (const directive of directives) {
      const tKey = formatTaskKey(directive.hostTask);
      if (settledSet.has(tKey)) continue;
      const work = directive.work;
      if (
        work.kind !== "clone_view_session" &&
        work.kind !== "open_media_in_pane" &&
        work.kind !== "pause_media_pane" &&
        work.kind !== "resume_media_pane" &&
        work.kind !== "mute_audio_pane" &&
        work.kind !== "apply_audio_state" &&
        work.kind !== "stop_audio_track" &&
        work.kind !== "drain_tab_resources" &&
        work.kind !== "drain_all_sessions"
      ) {
        continue;
      }
      settledSet.add(tKey);
      const op = (async () => {
        try {
          let reply: Readonly<Record<string, unknown>>;
          if (work.kind === "clone_view_session") {
            const toSessionId = String(work.to_session_id ?? "");
            if (isStillCurrent()) await this.deps.syncCoordinatorPanes().catch(() => {});
            reply = { kind: "directive_completed", directive_kind: "clone_view_session", target: toSessionId, error: null };
          } else if (work.kind === "open_media_in_pane") {
            const paneId = String(work.pane_id ?? "");
            if (isStillCurrent()) await this.deps.syncCoordinatorPanes().catch(() => {});
            reply = { kind: "directive_completed", directive_kind: "open_media_in_pane", target: paneId, error: null };
          } else if (work.kind === "drain_tab_resources") {
            this.deps.emit({
              type: "fact",
              domain: "workspace",
              kind: "drain_tab_resources",
              payload: {
                tabId: work.tab_id,
                paneIds: work.pane_ids,
                mediaPaneIds: work.media_pane_ids,
                task: directive.hostTask,
              },
            });
            if (isStillCurrent()) await this.deps.syncCoordinatorPanes().catch(() => {});
            reply = { kind: "tab_drained", tab_id: work.tab_id };
          } else if (work.kind === "drain_all_sessions") {
            this.deps.emit({
              type: "fact",
              domain: "workspace",
              kind: "drain_all_sessions",
              payload: {
                paneIds: work.pane_ids,
                mediaPaneIds: work.media_pane_ids,
                task: directive.hostTask,
              },
            });
            reply = { kind: "all_sessions_drained" };
          } else {
            const paneId = String(work.pane_id ?? "");
            const extra: Record<string, unknown> = {};
            if (work.kind === "resume_media_pane") extra.positionMs = work.position_ms;
            if (work.kind === "apply_audio_state") {
              extra.volume = work.volume;
              extra.effectiveMuted = work.effective_muted;
            }
            reply = await this.requestWorkspaceAck(work.kind, paneId, directive.hostTask, extra);
          }
          await coord.completeWorkspaceWorkJson!(directive.task, JSON.stringify(reply)).catch(() => {});
        } catch {
          // Session may have already closed cleanly
        }
      })();
      this.deps.trackTeardown(op);
      tasks.push(op);
    }
    return tasks;
  }

  settleMediaStageDirectives(
    coord: WorkerCoordinatorHandle,
    paneId: string,
    directives: readonly ParsedPendingDirective<MediaHostWorkPayload>[],
    settledSet = this.settledMedia,
  ): Promise<void>[] {
    if (directives.length === 0) return [];
    const tasks: Promise<void>[] = [];
    for (const directive of directives) {
      const tKey = formatTaskKey(directive.hostTask);
      if (settledSet.has(tKey)) continue;
      const work = directive.work;
      if (
        work.kind !== "retire_native_media" &&
        work.kind !== "stop_audio" &&
        work.kind !== "release_surfaces" &&
        work.kind !== "await_backend_close"
      ) {
        continue;
      }
      settledSet.add(tKey);
      const gen =
        work.kind === "retire_native_media"
          ? toU64String(parseLosslessBigInt(work.generation ?? "0", "retire_native_media.generation"))
          : ("0" as U64String);
      const workKind = work.kind;
      const op = (async () => {
        const reply = await this.requestMediaAck(paneId, directive.hostTask, workKind, gen);
        await coord.completeMediaStageWorkJson(paneId, directive.task, JSON.stringify(reply)).catch(() => {});
      })();
      this.deps.trackTeardown(op);
      tasks.push(op);
    }
    return tasks;
  }

  settleThumbnailDirectives(
    coord: WorkerCoordinatorHandle,
    app: WorkerUiAppHandle | null,
    directives: readonly ParsedPendingDirective<ThumbnailHostWorkPayload>[],
    isStillCurrent: () => boolean,
    closing = false,
    settledSet = this.settledThumbs,
  ): Promise<void>[] {
    if (directives.length === 0) return [];
    const tasks: Promise<void>[] = [];
    for (const directive of directives) {
      const tKey = formatTaskKey(directive.hostTask);
      if (settledSet.has(tKey)) continue;
      const work = directive.work;
      if (work.kind !== "release_lease" && work.kind !== "evict_cache_entry" && work.kind !== "decode_thumbnail") {
        continue;
      }
      settledSet.add(tKey);
      const op = (async () => {
        try {
          if (work.kind === "release_lease") {
            this.deps.emit({ type: "thumbnail_asset", action: "release", key: work.key, leaseId: work.lease_id });
            await coord.completeThumbnailWorkJson(
              directive.task,
              JSON.stringify({ kind: "lease_released", lease_id: work.lease_id }),
            );
            coord.acknowledgeThumbnailBatch([directive.task]);
            return;
          }
          if (work.kind === "evict_cache_entry") {
            this.deps.emit({ type: "thumbnail_asset", action: "evict", key: work.key });
            await coord.completeThumbnailWorkJson(
              directive.task,
              JSON.stringify({ kind: "cache_evicted", key: work.key }),
            );
            coord.acknowledgeThumbnailBatch([directive.task]);
            return;
          }
          const gen = toU64String(parseLosslessBigInt(work.generation ?? "0", "decode_thumbnail.generation"));
          if (closing || !isStillCurrent()) {
            await coord.completeThumbnailWorkJson(
              directive.task,
              JSON.stringify({
                kind: "decode_failed",
                key: work.request.key,
                generation: gen,
                error: { code: "cancelled", message: "thumbnail session closing" },
              }),
            );
            return;
          }
          await this.executeThumbnailDecode(coord, app, directive, work.request, gen, isStillCurrent);
        } catch {
          // Ignore errors when session closes concurrently
        }
      })();
      this.deps.trackTeardown(op);
      tasks.push(op);
    }
    return tasks;
  }

  private async executeThumbnailDecode(
    coord: WorkerCoordinatorHandle,
    app: WorkerUiAppHandle | null,
    directive: ParsedPendingDirective<ThumbnailHostWorkPayload>,
    req: ThumbnailRequestLike,
    gen: U64String,
    isStillCurrent: () => boolean,
  ): Promise<void> {
    const maxThumbBytes = 2 * 1024 * 1024;
    let bytes: Uint8Array | null = null;
    let mimeType = req.key.derivation_kind === "video_poster" ? "image/jpeg" : "image/png";

    if (app && typeof app.openMediaTarget === "function") {
      const rawMedia = (await app.openMediaTarget({
        itemId: req.file_id,
        entryId: req.file_id,
        displayName: req.file_id,
        expectedHash: req.key.file_hash,
        expectedSize: parseLosslessBigInt(req.expected_size ?? 0, "thumbnail.expected_size"),
        mediaType: mimeType,
      })) as WorkerLibraryMediaHandle;
      try {
        const info = rawMedia?.info?.();
        if (info?.mediaType) mimeType = info.mediaType;
        const session = rawMedia?.media?.();
        if (session) {
          const totalSize = Math.min(maxThumbBytes, Number(info?.size ?? req.expected_size ?? 0));
          bytes = await readBoundedMediaSessionBytes(
            session,
            totalSize,
            "Prefetch",
            this.deps.isClosed,
            this.deps.releaseReference,
          );
        }
      } finally {
        try {
          rawMedia?.beginClose?.();
        } catch {}
        await rawMedia?.close?.().catch(() => {});
        this.deps.releaseReference?.(rawMedia);
      }
    }

    if (!isStillCurrent()) return;
    if (!bytes || bytes.byteLength === 0) {
      await coord.completeThumbnailWorkJson(
        directive.task,
        JSON.stringify({
          kind: "decode_failed",
          key: req.key,
          generation: gen,
          error: { code: "unavailable", message: "Thumbnail source bytes unavailable", retryable: true },
        }),
      );
      return;
    }

    const leaseId = `web-thumb-${++this.thumbnailLeaseSeq}`;
    this.deps.emit({ type: "thumbnail_asset", action: "ready", key: req.key, leaseId, mimeType, bytes });
    await coord.completeThumbnailWorkJson(
      directive.task,
      JSON.stringify({
        kind: "decoded",
        key: req.key,
        generation: gen,
        lease_id: leaseId,
        decoded_bytes: bytes.byteLength,
        cache_bytes: bytes.byteLength,
      }),
    );
  }
}

export async function drainCoordinatorDuringClose(opts: {
  readonly coord: WorkerCoordinatorHandle;
  readonly hostWork: CoordinatorHostWorkManager;
  readonly mountedMediaPaneIds: readonly string[];
  readonly errors: string[];
  readonly drainedSessions: string[];
}): Promise<void> {
  const { coord, hostWork, mountedMediaPaneIds, errors, drainedSessions } = opts;
  let closeDone = false;
  let wakeResolve: (() => void) | null = null;
  let wakePending = false;
  const signalWake = () => {
    if (wakeResolve) {
      const r = wakeResolve;
      wakeResolve = null;
      r();
    } else {
      wakePending = true;
    }
  };
  const waitWake = () => {
    if (wakePending || closeDone) {
      wakePending = false;
      return Promise.resolve();
    }
    return new Promise<void>((resolve) => {
      wakeResolve = resolve;
    });
  };

  const watchStreams: WorkerAsyncStream<unknown>[] = [];
  const watchTasks: Promise<void>[] = [];
  const pendingTasks = new Set<Promise<void>>();
  const settledWorkspace = new Set<string>();
  const settledMedia = new Set<string>();
  const settledThumbs = new Set<string>();

  const track = (ops: Promise<void>[]) => {
    for (const op of ops) {
      const wrapped = op.finally(() => {
        pendingTasks.delete(wrapped);
        signalWake();
      });
      pendingTasks.add(wrapped);
    }
  };

  const attachWatch = (stream: WorkerAsyncStream<unknown> | null | undefined) => {
    if (!stream || typeof stream[Symbol.asyncIterator] !== "function") return;
    watchStreams.push(stream);
    watchTasks.push(
      (async () => {
        try {
          for await (const _ of stream) {
            signalWake();
            if (closeDone) break;
          }
        } catch {
          // Stream closed during drain
        } finally {
          signalWake();
        }
      })(),
    );
  };

  const mediaPaneIds = new Set<string>(mountedMediaPaneIds);
  try {
    const topo = JSON.parse(coord.snapshotJson()) as CoordinatorSnapshot;
    for (const id of topo.active_media_pane_ids ?? []) mediaPaneIds.add(id);
  } catch (error) {
    errors.push(`coordinator close snapshot failed: ${String(error)}`);
  }

  try { attachWatch(coord.workspaceStatesJson()); } catch {}
  try { attachWatch(coord.workspacePendingUpdatesJson?.()); } catch {}
  for (const paneId of mediaPaneIds) {
    try { attachWatch(coord.mediaStageStatesJson(paneId)); } catch {}
    try { attachWatch(coord.mediaStagePendingUpdatesJson?.(paneId)); } catch {}
  }
  try { attachWatch(coord.thumbnailsStatesJson()); } catch {}
  try { attachWatch(coord.thumbnailsPendingUpdatesJson()); } catch {}

  const drainPending = () => {
    try {
      const rawWs = coord.workspacePendingWorkJson?.();
      if (typeof rawWs === "string") {
        const wsId = coord.workspaceInstanceId?.();
        const dirs = parsePendingDirectives<WorkspaceHostWorkPayload>(JSON.parse(rawWs), wsId);
        track(hostWork.settleWorkspaceDirectives(coord, dirs, () => false, settledWorkspace));
      }
    } catch {}
    for (const paneId of mediaPaneIds) {
      try {
        const rawMedia = coord.mediaStagePendingWorkJson(paneId);
        const mediaId = coord.mediaStageInstanceId?.(paneId);
        const dirs = parsePendingDirectives<MediaHostWorkPayload>(JSON.parse(rawMedia), mediaId);
        track(hostWork.settleMediaStageDirectives(coord, paneId, dirs, settledMedia));
      } catch {}
    }
    try {
      const rawThumb = coord.thumbnailsPendingWorkJson();
      const thumbId = coord.thumbnailsInstanceId?.();
      const dirs = parsePendingDirectives<ThumbnailHostWorkPayload>(JSON.parse(rawThumb), thumbId);
      track(hostWork.settleThumbnailDirectives(coord, null, dirs, () => false, true, settledThumbs));
    } catch {}
  };

  try {
    const closeOp = coord.close().finally(() => {
      closeDone = true;
      signalWake();
    });
    const drainLoop = (async () => {
      while (!closeDone) {
        drainPending();
        if (closeDone) break;
        await waitWake();
      }
      drainPending();
      if (pendingTasks.size > 0) await Promise.allSettled(Array.from(pendingTasks));
    })();
    const [rep] = await Promise.all([closeOp, drainLoop]);
    drainedSessions.push("coordinator");
    if (!rep.clean && !rep.errors.length) errors.push("Unclean coordinator close");
    errors.push(...rep.errors);
  } catch (error) {
    errors.push(`coordinator close failed: ${String(error)}`);
  } finally {
    for (const s of watchStreams) {
      try { await s.cancel?.(); } catch {}
    }
    if (watchStreams.every((s) => typeof s.cancel === "function")) {
      await Promise.allSettled(watchTasks);
    }
  }
}
