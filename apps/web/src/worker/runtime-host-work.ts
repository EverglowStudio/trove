/**
 * Full 4-tuple `(instance_id, session_id, generation, task_id)` host-work
 * coordinator for Rust `WorkspaceWork`, `MediaStageWork`, and `ThumbnailWork`
 * (including strict two-phase `acknowledgeThumbnailBatch`) live and during close.
 */

import type { CoordinatorSnapshot, UiError, U64String } from "@trove/panels";
import type { WorkPriority } from "../bindings.ts";
import type {
  HostTaskRef,
  ThumbnailKeyLike,
  ThumbnailRequestLike,
  WorkerOutboundMessage,
} from "./protocol.ts";
import {
  classifyError,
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
  | { readonly kind: "evict_cache_entry"; readonly key: ThumbnailKeyLike; readonly lease_id?: string };

interface PendingAckWaiter<T = Readonly<Record<string, unknown>>> {
  readonly token: symbol;
  readonly promise: Promise<T>;
  readonly resolve: (reply: T) => void;
  readonly timer: ReturnType<typeof setTimeout>;
  readonly timeoutReply: T;
  settled: boolean;
}

interface ThumbnailAckResult {
  readonly acknowledged: boolean;
}

function formatThumbKey(key: ThumbnailKeyLike): string {
  return `${key.file_hash}:${key.derivation_kind}:${key.pixel_tier}`;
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
  private readonly thumbnailAcks = new Map<string, PendingAckWaiter<ThumbnailAckResult>>();
  private readonly inFlightMedia = new Map<string, Promise<void>>();
  private readonly inFlightWorkspace = new Map<string, Promise<void>>();
  private readonly inFlightThumbs = new Map<string, Promise<void>>();
  private readonly settledMedia = new Set<string>();
  private readonly settledWorkspace = new Set<string>();
  private readonly settledThumbs = new Set<string>();
  private readonly completedTwoPhaseThumbs = new Set<string>();
  private readonly notifiedWorkspaceDrains = new Set<string>();
  private readonly activeThumbnailLeaseByKey = new Map<string, string>();
  private thumbnailLeaseSeq = 0;

  constructor(private readonly deps: HostWorkManagerDeps) {}

  resetForNewConnection(): void {
    this.settledMedia.clear();
    this.settledWorkspace.clear();
    this.settledThumbs.clear();
    this.completedTwoPhaseThumbs.clear();
    this.notifiedWorkspaceDrains.clear();
    this.activeThumbnailLeaseByKey.clear();
  }

  clearInstanceTracking(instanceIds: Iterable<string>): void {
    const prefixes: string[] = [];
    for (const id of instanceIds) {
      if (id) prefixes.push(`${id}\0`);
    }
    if (prefixes.length === 0) return;
    const prune = (set: Set<string>) => {
      for (const key of Array.from(set)) {
        if (prefixes.some((p) => key.startsWith(p))) set.delete(key);
      }
    };
    prune(this.settledMedia);
    prune(this.settledWorkspace);
    prune(this.settledThumbs);
    prune(this.completedTwoPhaseThumbs);
    prune(this.notifiedWorkspaceDrains);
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

  hasPendingThumbnailAck(task: HostTaskRef): boolean {
    return this.thumbnailAcks.has(formatTaskKey(task));
  }

  private registerAckWaiter<T>(
    map: Map<string, PendingAckWaiter<T>>,
    key: string,
    timeoutReply: T,
    emitOnce: () => void,
  ): Promise<T> {
    const existing = map.get(key);
    if (existing) {
      return existing.promise;
    }
    const token = Symbol(key);
    let resolveFn!: (reply: T) => void;
    const promise = new Promise<T>((resolve) => {
      resolveFn = resolve;
    });
    const waiter: PendingAckWaiter<T> = {
      token,
      promise,
      resolve: resolveFn,
      timer: setTimeout(() => {
        const current = map.get(key);
        if (current?.token !== token) return;
        map.delete(key);
        if (!waiter.settled) {
          waiter.settled = true;
          waiter.resolve(waiter.timeoutReply);
        }
      }, this.deps.ackTimeoutMs),
      timeoutReply,
      settled: false,
    };
    map.set(key, waiter);
    emitOnce();
    return promise;
  }

  private trackInFlight(
    map: Map<string, Promise<void>>,
    tKey: string,
    run: () => Promise<void>,
  ): Promise<void> {
    let op!: Promise<void>;
    op = run().finally(() => {
      if (map.get(tKey) === op) map.delete(tKey);
    });
    map.set(tKey, op);
    this.deps.trackTeardown(op);
    return op;
  }

  private resolveAckWaiter<T>(
    map: Map<string, PendingAckWaiter<T>>,
    task: HostTaskRef,
    reply: T,
  ): boolean {
    const key = formatTaskKey(task);
    const waiter = map.get(key);
    if (!waiter) return false;
    map.delete(key);
    clearTimeout(waiter.timer);
    if (!waiter.settled) {
      waiter.settled = true;
      waiter.resolve(reply);
    }
    return true;
  }

  resolveMediaAck(task: HostTaskRef, reply: Readonly<Record<string, unknown>>): boolean {
    return this.resolveAckWaiter(this.mediaAcks, task, reply);
  }

  resolveWorkspaceAck(task: HostTaskRef, reply: Readonly<Record<string, unknown>>): boolean {
    return this.resolveAckWaiter(this.workspaceAcks, task, reply);
  }

  resolveThumbnailAck(task: HostTaskRef): boolean {
    return this.resolveAckWaiter(this.thumbnailAcks, task, { acknowledged: true });
  }

  cancelAllPendingAcks(): void {
    const cancelMap = <T,>(map: Map<string, PendingAckWaiter<T>>) => {
      for (const [key, waiter] of Array.from(map.entries())) {
        map.delete(key);
        clearTimeout(waiter.timer);
        if (!waiter.settled) {
          waiter.settled = true;
          waiter.resolve(waiter.timeoutReply);
        }
      }
    };
    cancelMap(this.mediaAcks);
    cancelMap(this.workspaceAcks);
    cancelMap(this.thumbnailAcks);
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
    return this.registerAckWaiter(this.mediaAcks, key, timeoutReply, () => {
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
    return this.registerAckWaiter(this.workspaceAcks, key, timeoutReply, () => {
      this.deps.emit({
        type: "fact",
        domain: "workspace",
        sessionKey: paneId,
        kind: workKind,
        payload: { paneId, task, ...extraPayload },
      });
    });
  }

  private requestThumbnailAck(
    action: "release" | "evict",
    key: ThumbnailKeyLike,
    task: HostTaskRef,
    leaseId?: string,
  ): Promise<ThumbnailAckResult> {
    const taskKey = formatTaskKey(task);
    return this.registerAckWaiter(this.thumbnailAcks, taskKey, { acknowledged: false }, () => {
      this.deps.emit({
        type: "thumbnail_asset",
        action,
        key,
        task,
        ...(leaseId !== undefined ? { leaseId } : {}),
      });
    });
  }

  settleWorkspaceDirectives(
    coord: WorkerCoordinatorHandle,
    directives: readonly ParsedPendingDirective<WorkspaceHostWorkPayload>[],
    isStillCurrent: () => boolean,
  ): Promise<void>[] {
    if (directives.length === 0) return [];
    const tasks: Promise<void>[] = [];
    for (const directive of directives) {
      const tKey = formatTaskKey(directive.hostTask);
      const existing = this.inFlightWorkspace.get(tKey);
      if (existing) {
        tasks.push(existing);
        continue;
      }
      if (this.settledWorkspace.has(tKey)) continue;
      const work = directive.work;
      // P1-05: Coordinator-owned drain directives (`DrainTabResources`, `DrainAllSessions`)
      // MUST be settled exclusively by Rust; NEVER emit/fabricate `tab_drained` or
      // `all_sessions_drained` via `completeWorkspaceWorkJson`.
      if (work.kind === "drain_tab_resources") {
        if (this.notifiedWorkspaceDrains.has(tKey)) continue;
        this.notifiedWorkspaceDrains.add(tKey);
        const op = this.trackInFlight(this.inFlightWorkspace, tKey, async () => {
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
        });
        tasks.push(op);
        continue;
      }
      if (work.kind === "drain_all_sessions") {
        if (this.notifiedWorkspaceDrains.has(tKey)) continue;
        this.notifiedWorkspaceDrains.add(tKey);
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
        continue;
      }
      if (typeof coord.completeWorkspaceWorkJson !== "function") continue;
      if (
        work.kind !== "clone_view_session" &&
        work.kind !== "open_media_in_pane" &&
        work.kind !== "pause_media_pane" &&
        work.kind !== "resume_media_pane" &&
        work.kind !== "mute_audio_pane" &&
        work.kind !== "apply_audio_state" &&
        work.kind !== "stop_audio_track"
      ) {
        continue;
      }
      const op = this.trackInFlight(this.inFlightWorkspace, tKey, async () => {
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
          await coord.completeWorkspaceWorkJson!(directive.task, JSON.stringify(reply));
          this.settledWorkspace.add(tKey);
        } catch {
          // Leave unset in `settledWorkspace` so retryable failures are not permanently skipped.
        }
      });
      tasks.push(op);
    }
    return tasks;
  }

  settleMediaStageDirectives(
    coord: WorkerCoordinatorHandle,
    paneId: string,
    directives: readonly ParsedPendingDirective<MediaHostWorkPayload>[],
  ): Promise<void>[] {
    if (directives.length === 0) return [];
    const tasks: Promise<void>[] = [];
    for (const directive of directives) {
      const tKey = formatTaskKey(directive.hostTask);
      const existing = this.inFlightMedia.get(tKey);
      if (existing) {
        tasks.push(existing);
        continue;
      }
      if (this.settledMedia.has(tKey)) continue;
      const work = directive.work;
      if (
        work.kind !== "retire_native_media" &&
        work.kind !== "stop_audio" &&
        work.kind !== "release_surfaces" &&
        work.kind !== "await_backend_close"
      ) {
        continue;
      }
      const gen =
        work.kind === "retire_native_media"
          ? toU64String(parseLosslessBigInt(work.generation ?? "0", "retire_native_media.generation"))
          : ("0" as U64String);
      const workKind = work.kind;
      const op = this.trackInFlight(this.inFlightMedia, tKey, async () => {
        try {
          const reply = await this.requestMediaAck(paneId, directive.hostTask, workKind, gen);
          await coord.completeMediaStageWorkJson(paneId, directive.task, JSON.stringify(reply));
          this.settledMedia.add(tKey);
        } catch {
          // Leave unset in `settledMedia` so retryable failures are not permanently skipped.
        }
      });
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
  ): Promise<void>[] {
    if (directives.length === 0) return [];
    const tasks: Promise<void>[] = [];
    for (const directive of directives) {
      const tKey = formatTaskKey(directive.hostTask);
      const existing = this.inFlightThumbs.get(tKey);
      if (existing) {
        tasks.push(existing);
        continue;
      }
      if (this.settledThumbs.has(tKey)) continue;
      const work = directive.work;
      if (work.kind !== "release_lease" && work.kind !== "evict_cache_entry" && work.kind !== "decode_thumbnail") {
        continue;
      }
      const op = this.trackInFlight(this.inFlightThumbs, tKey, async () => {
        try {
          if (work.kind === "release_lease") {
            // P1-09: Await confirmed main-thread lease release ack BEFORE completing
            // and batch-acknowledging the Rust receipt.
            if (!this.completedTwoPhaseThumbs.has(tKey)) {
              const ack = await this.requestThumbnailAck("release", work.key, directive.hostTask, work.lease_id);
              if (!ack.acknowledged) return;
              const keyStr = formatThumbKey(work.key);
              if (this.activeThumbnailLeaseByKey.get(keyStr) === work.lease_id) {
                this.activeThumbnailLeaseByKey.delete(keyStr);
              }
              await coord.completeThumbnailWorkJson(
                directive.task,
                JSON.stringify({ kind: "lease_released", lease_id: work.lease_id }),
              );
              this.completedTwoPhaseThumbs.add(tKey);
            }
            const acked = coord.acknowledgeThumbnailBatch([directive.task]);
            if (acked > 0) {
              this.completedTwoPhaseThumbs.delete(tKey);
              this.settledThumbs.add(tKey);
            }
            return;
          }
          if (work.kind === "evict_cache_entry") {
            if (!this.completedTwoPhaseThumbs.has(tKey)) {
              const keyStr = formatThumbKey(work.key);
              const leaseId = work.lease_id ?? this.activeThumbnailLeaseByKey.get(keyStr);
              const ack = await this.requestThumbnailAck("evict", work.key, directive.hostTask, leaseId);
              if (!ack.acknowledged) return;
              if (leaseId !== undefined && this.activeThumbnailLeaseByKey.get(keyStr) === leaseId) {
                this.activeThumbnailLeaseByKey.delete(keyStr);
              }
              await coord.completeThumbnailWorkJson(
                directive.task,
                JSON.stringify({ kind: "cache_evicted", key: work.key }),
              );
              this.completedTwoPhaseThumbs.add(tKey);
            }
            const acked = coord.acknowledgeThumbnailBatch([directive.task]);
            if (acked > 0) {
              this.completedTwoPhaseThumbs.delete(tKey);
              this.settledThumbs.add(tKey);
            }
            return;
          }
          let gen: U64String = "0";
          try {
            gen = toU64String(parseLosslessBigInt(work.generation ?? "0", "decode_thumbnail.generation"));
          } catch {
            gen = "0";
          }
          if (closing || !isStillCurrent()) {
            await coord.completeThumbnailWorkJson(
              directive.task,
              JSON.stringify({
                kind: "decode_failed",
                key: work.request.key,
                generation: gen,
                error: { code: "cancelled", message: "thumbnail session closing", retryable: false },
              }),
            );
            this.settledThumbs.add(tKey);
            return;
          }
          await this.executeThumbnailDecode(coord, app, directive, work.request, gen, isStillCurrent, tKey);
        } catch {
          // Leave unset in `settledThumbs` so retryable failures are not permanently skipped.
        }
      });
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
    tKey: string,
  ): Promise<void> {
    const maxThumbBytes = 2 * 1024 * 1024;
    let bytes: Uint8Array | null = null;
    let mimeType = req.key.derivation_kind === "video_poster" ? "image/jpeg" : "image/png";
    let decodeError: UiError | null = null;

    // P1-08: Catch every open/read/decode failure and ALWAYS complete the outstanding
    // Rust task with a typed `decode_failed` reply so decode concurrency never starves.
    try {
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
            const priority: WorkPriority = "AdjacentPrefetch";
            bytes = await readBoundedMediaSessionBytes(
              session,
              totalSize,
              priority,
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
    } catch (error) {
      const classified = classifyError(error);
      decodeError = {
        code: classified.code,
        message: classified.message,
        retryable: classified.retryable ?? false,
      };
    }

    if (!isStillCurrent()) {
      await coord.completeThumbnailWorkJson(
        directive.task,
        JSON.stringify({
          kind: "decode_failed",
          key: req.key,
          generation: gen,
          error: { code: "cancelled", message: "thumbnail session superseded or closed", retryable: false },
        }),
      );
      this.settledThumbs.add(tKey);
      return;
    }

    if (decodeError !== null || !bytes || bytes.byteLength === 0) {
      const errPayload: UiError = decodeError ?? {
        code: "unavailable",
        message: "Thumbnail source bytes unavailable",
        retryable: true,
      };
      await coord.completeThumbnailWorkJson(
        directive.task,
        JSON.stringify({
          kind: "decode_failed",
          key: req.key,
          generation: gen,
          error: errPayload,
        }),
      );
      this.settledThumbs.add(tKey);
      return;
    }

    const leaseId = `web-thumb-${++this.thumbnailLeaseSeq}`;
    const keyStr = formatThumbKey(req.key);
    this.activeThumbnailLeaseByKey.set(keyStr, leaseId);
    this.deps.emit({ type: "thumbnail_asset", action: "ready", key: req.key, leaseId, mimeType, bytes });
    try {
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
      this.settledThumbs.add(tKey);
    } catch (error) {
      if (this.activeThumbnailLeaseByKey.get(keyStr) === leaseId) {
        this.activeThumbnailLeaseByKey.delete(keyStr);
      }
      throw error;
    }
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
  const trackedOps = new Set<Promise<void>>();

  const track = (ops: Promise<void>[]) => {
    for (const op of ops) {
      if (trackedOps.has(op)) continue;
      trackedOps.add(op);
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
        track(hostWork.settleWorkspaceDirectives(coord, dirs, () => false));
      }
    } catch {}
    for (const paneId of mediaPaneIds) {
      try {
        const rawMedia = coord.mediaStagePendingWorkJson(paneId);
        const mediaId = coord.mediaStageInstanceId?.(paneId);
        const dirs = parsePendingDirectives<MediaHostWorkPayload>(JSON.parse(rawMedia), mediaId);
        track(hostWork.settleMediaStageDirectives(coord, paneId, dirs));
      } catch {}
    }
    try {
      const rawThumb = coord.thumbnailsPendingWorkJson();
      const thumbId = coord.thumbnailsInstanceId?.();
      const dirs = parsePendingDirectives<ThumbnailHostWorkPayload>(JSON.parse(rawThumb), thumbId);
      track(hostWork.settleThumbnailDirectives(coord, null, dirs, () => false, true));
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
