import {
  SaveAsJournal,
  browserLedgerStorage,
  type EditorHandle,
  type LedgerStorage,
  type SaveAsAppHandle,
} from "./save-as.ts";
import {
  RowReader,
  displayFrame,
  type DisplayPatch,
  type RowFrame,
  type RowSessionHandle,
} from "./row-frames.ts";
/**
 * Worker-side `trove-ui` & WASM session runtime.
 *
 * Designed to execute inside a Dedicated Web Worker (`trove.worker.ts`) so
 * OPFS SQLite access, WASM execution, and HTTPS peer queries never block the
 * browser's main UI thread. Also accepts an injectable `WorkerWasmBackend`,
 * `WebCommandJournal`, and `WebOpaqueLedgerStorage` for deterministic offline Bun tests.
 */

import {
  DEFAULT_LAYOUT_CHROME,
  generateUuidV7,
  normalizeItemVersion,
  normalizeUndoToken,
  normalizeViewSpec,
} from "@trove/panels";
import type {
  ActionCategory,
  ActionCenterSnapshot,
  ActionIntent,
  ActionRecord,
  ActivityIntent,
  ActivitySnapshot,
  ActivityUnavailableReasonCode,
  BatchViewOpenContext,
  ComputedLayout,
  ConnectionIntent,
  ConnectionSnapshot,
  CoordinatorSnapshot,
  FrozenActionTarget,
  InspectorIntent,
  InspectorSnapshot,
  ItemVersion,
  LayoutChrome,
  LayoutRect,
  ListColumnPreferences,
  MediaOpenTarget,
  MediaStageIntent,
  MediaStageSnapshot,
  Pane,
  PaneReconcileSummary,
  RouteOpsIntent,
  RouteOpsSnapshot,
  SubscriptionOpsIntent,
  SubscriptionOpsSnapshot,
  ThumbnailDerivationKind,
  ThumbnailPixelTier,
  UiError,
  UiErrorCode,
  ViewEditorIntent,
  ViewEditorSnapshot,
  ViewOpenContext,
  ViewRow,
  ViewSessionSnapshot,
  ViewSpec,
  ViewportAnchorState,
  WorkRatingContext,
  WorkspaceIntent,
  WorkspacePaneNode,
  WorkspaceSnapshot,
  WorkspaceTab,
} from "@trove/panels";
import {
  applyWebEditorCapabilityGating,
  applyWebViewCapabilityGating,
  createRevokedActivitySnapshot,
  createRevokedConnectionSnapshot,
  createRevokedInspectorSnapshot,
  createRevokedMediaStageSnapshot,
  createRevokedRoutesSnapshot,
  createRevokedSubscriptionsSnapshot,
  createRevokedViewSnapshot,
  createRevokedWorkspaceSnapshot,
  createUnavailableActivitySnapshot,
  createUnavailableRoutesSnapshot,
  createUnavailableSubscriptionsSnapshot,
  resolveWebCapabilities,
  sanitizeConnectionSyncCommits,
  WEB_CAPABILITY_REASONS,
} from "../capabilities.ts";
import {
  parseAndProjectRustActivitySnapshot,
  type PendingActivityWorkDirective,
  type WebManagementActivityExecutor,
  type WorkerActivitySessionHandle,
} from "./activity-bridge.ts";
import {
  createMemoryCommandJournalStorage,
  createMemoryOpaqueLedgerStorage,
  createMemoryUiStoragePort,
  JOURNAL_NS_COLUMN_PREFS,
  JOURNAL_NS_SAVE_AS,
  matchesCommand,
  persistedEntryToActionRecord,
  sha256Hex,
  WebCommandJournal,
} from "./command-journal.ts";
import type {
  PersistedCommandEntry,
  RustCommandJournalHandle,
  WebOpaqueLedgerStorage,
  WebUiStoragePort,
} from "./command-journal.ts";
import {
  parseAndSanitizeRoutesSnapshot,
  parseAndSanitizeSubscriptionsSnapshot,
  sanitizeManagementUiError,
  type WebManagementOpsExecutor,
  type WebUiManagementTransportCallback,
  type WorkerManagementOpsSessionHandle,
  type WorkerPortableManagementHandle,
} from "./management-bridge.ts";
import type {
  ListedViewsResult,
  MediaOpenTargetRequest,
  MediaOpenTargetResult,
  MediaStageAssetResult,
  MediaStageChunkResult,
  SnapshotDomain,
  SnapshotPushMessage,
  ThumbnailKeyLike,
  ThumbnailRequestLike,
  ThumbnailWindowSnapshotLike,
  WebRuntimeSessionMeta,
  WebViewIntent,
  WorkerCloseReport,
  WorkerConnectConfig,
  WorkerOutboundMessage,
  WorkerRequest,
  WorkerSnapshotMap,
} from "./protocol.ts";
import {
  createInitialActionCenterSnapshot,
  createInitialActivitySnapshot,
  createInitialConnectionSnapshot,
  createInitialInspectorSnapshot,
  createInitialMediaStageSnapshot,
  createInitialRoutesSnapshot,
  createInitialRuntimeMeta,
  createInitialSubscriptionsSnapshot,
  createInitialViewSnapshot,
  createInitialWorkspaceSnapshot,
  normalizeLosslessU64,
  parseLosslessU64ToBigInt,
} from "./protocol.ts";

// ---------------------------------------------------------------------------
// Structural contracts mirroring UniFFI-generated `trove-ffi` UI handles
// ---------------------------------------------------------------------------

export interface WorkerSnapshotEnvelope {
  readonly decisionJson?: string | null;
  readonly revision: bigint | number;
  readonly generation: bigint | number;
  readonly json: string;
}

export interface WorkerUiRowActionTarget {
  readonly rowId: string;
  readonly itemId: string | null;
  readonly workId: string | null;
  readonly bindingJson: string | null;
}

export interface WorkerTaskRef {
  readonly sessionId: string;
  readonly generation: bigint;
  readonly taskId: bigint;
}

export interface WorkerWorkState {
  readonly snapshot: WorkerSnapshotEnvelope;
  readonly unacknowledged: readonly WorkerTaskRef[];
}

export interface WorkerWorkResult {
  readonly disposition: string;
  readonly state: WorkerWorkState;
}

export type WorkerSubscriptionsSessionHandle = WorkerManagementOpsSessionHandle;
export type WorkerRoutesSessionHandle = WorkerManagementOpsSessionHandle;

export interface WorkerAsyncStream<T> extends AsyncIterable<T> {
  readonly cancel?: () => Promise<void> | void;
}

export interface WorkerSessionCloseReport {
  readonly clean: boolean;
  readonly errors: readonly string[];
}

export interface WorkerSessionHandle {
  readonly snapshot: () => WorkerSnapshotEnvelope;
  readonly states: () => WorkerAsyncStream<WorkerSnapshotEnvelope>;
  readonly dispatchJson: (intentJson: string) => Promise<WorkerSnapshotEnvelope>;
  readonly close: () => Promise<WorkerSessionCloseReport>;
}

export interface WorkerWorkspaceSessionHandle extends WorkerSessionHandle {
  readonly computeLayoutJson?: (
    width: number,
    height: number,
    chromeJson: string | null,
  ) => string;
  readonly persistJson?: () => string;
  readonly lastPersistError?: () => string | null;
  readonly updateMediaStageState?: (
    tabId: string,
    stage: WorkerMediaStageSessionHandle,
    activateAudio: boolean,
  ) => Promise<WorkerSnapshotEnvelope | null>;
}

export interface WorkerViewSessionHandle extends WorkerSessionHandle {
  readonly rowUpdates?: () => WorkerAsyncStream<RowFrame>;
  readonly setViewportAnchor?: (
    firstVisibleRowId: string | null,
    visibleRowIds: string[],
    pixelOffset: number | null,
  ) => Promise<WorkerSnapshotEnvelope>;
  readonly runActionJson?: (
    actionKey: string,
    rowId: string | null,
    commandId: string,
    payloadJson: string | null,
  ) => Promise<WorkerSnapshotEnvelope>;
  readonly setReadOnlyCeiling?: (readOnly: boolean) => Promise<WorkerSnapshotEnvelope>;
  readonly setWriteAuthorization?: (canWriteViews: boolean) => Promise<WorkerSnapshotEnvelope>;
  readonly mediaSequenceSourceJson?: () => string;
}

export interface WorkerMediaBufferHandle {
  readonly copyInto: (destination: Uint8Array) => void;
  readonly length: () => number;
}

export interface WorkerMediaLeaseHandle {
  readonly finish: () => void;
}

export interface WorkerMediaReadTaskHandle {
  readonly cancel?: () => void;
  readonly wait: () => Promise<WorkerMediaBufferHandle>;
}

export interface WorkerMediaSessionHandle {
  readonly snapshot: () => { readonly generation: bigint | number };
  readonly reserveResource?: (
    generation: bigint,
    kind: "Compressed" | string,
    bytes: bigint,
    priority: "Visible" | "Prefetch" | string,
  ) => WorkerMediaLeaseHandle;
  readonly readAt: (
    generation: bigint,
    offset: bigint,
    length: number,
    priority: "Visible" | "Prefetch" | string,
  ) => WorkerMediaReadTaskHandle;
}

export interface WorkerLibraryMediaHandle {
  readonly beginClose?: () => void;
  readonly close?: () => Promise<void>;
  readonly info?: () => {
    readonly mediaType?: string;
    readonly size?: bigint | number;
    readonly fileId?: string;
  };
  readonly media?: () => WorkerMediaSessionHandle;
}

export interface WorkerMediaStageSessionHandle extends WorkerSessionHandle {
  readonly activeMedia?: () => WorkerLibraryMediaHandle | null;
  readonly pendingWorkJson?: () => string;
  readonly completeWorkJson?:
    | ((task: WorkerTaskRef, replyJson: string) => Promise<WorkerWorkResult>)
    | ((taskId: bigint, replyJson: string) => Promise<WorkerSnapshotEnvelope>);
  readonly acknowledgeWork?: (task: WorkerTaskRef) => boolean;
  readonly reconcileWork?: () => Promise<WorkerWorkState>;
  readonly workDisposition?: (task: WorkerTaskRef) => string;
  readonly bindWorkspace?: (
    workspace: WorkerWorkspaceSessionHandle,
    tabId: string,
    activateAudioOnTransition: boolean,
  ) => void;
  readonly unbindWorkspace?: () => void;
  readonly armRestorePosition?: (positionMs: bigint) => Promise<WorkerSnapshotEnvelope>;
  readonly restorePositionSettled?: (
    mediaGeneration: bigint,
    positionMs: bigint,
  ) => Promise<WorkerSnapshotEnvelope>;
}

export interface WorkerActionCenterSessionHandle extends WorkerSessionHandle {
  readonly dispatchViewRowAction?: (
    view: WorkerViewSessionHandle,
    target: WorkerUiRowActionTarget,
    actionKey: string,
    commandId: string,
    payloadJson: string | null,
  ) => Promise<WorkerSnapshotEnvelope>;
}

export interface WorkerViewEditorSessionHandle extends WorkerSessionHandle {
  readonly saveAsCheckpoint?: () => {
    readonly token: string;
    readonly commandId: string;
    readonly libraryIdentity: string;
  } | null;
  readonly confirmSaveAsCheckpoint?: (
    token: string,
    committedLedgerJson: string | null,
  ) => boolean;
  readonly reconcilePendingSaveAs?: () => Promise<WorkerSnapshotEnvelope>;
  readonly pendingSaveAsJson?: () => string | null;
}

export interface WorkerThumbnailsSessionHandle extends WorkerSessionHandle {
  readonly pendingWorkJson?: () => string;
  readonly completeWorkJson?:
    | ((task: WorkerTaskRef, replyJson: string) => Promise<WorkerWorkResult>)
    | ((taskId: bigint, replyJson: string) => Promise<WorkerSnapshotEnvelope>);
  readonly acknowledgeWork?: (task: WorkerTaskRef) => boolean;
  readonly reconcileWork?: () => Promise<WorkerWorkState>;
  readonly workDisposition?: (task: WorkerTaskRef) => string;
}

/**
 * UniFFI `LibraryMediaOpenTarget` shape where `expectedSize` is a lossless
 * `bigint` (`u64`), never a JS floating-point `number`.
 */
export interface WorkerUniFfiMediaOpenTarget {
  readonly itemId: string;
  readonly entryId: string;
  readonly displayName: string;
  readonly expectedHash: string;
  readonly expectedSize: bigint;
  readonly mediaType: string;
}

export interface WorkerCoordinatorHandle {
  readonly startUiSmokeRecording?: () => Promise<void>;
  readonly finishUiSmokeRecording?: () => Promise<Uint8Array>;
  readonly snapshotJson?: () => string;
  readonly statesJson?: () => WorkerAsyncStream<string>;
  readonly workspaceSnapshotJson?: () => string;
  readonly workspaceStatesJson?: () => WorkerAsyncStream<string>;
  readonly connectionSnapshotJson?: () => string;
  readonly connectionStatesJson?: () => WorkerAsyncStream<string>;
  readonly actionCenterSnapshotJson?: () => string;
  readonly actionCenterStatesJson?: () => WorkerAsyncStream<string>;
  readonly thumbnailsSnapshotJson?: () => string;
  readonly thumbnailsStatesJson?: () => WorkerAsyncStream<string>;
  readonly viewSnapshotJson?: (paneId: string) => string;
  readonly viewStatesJson?: (paneId: string) => WorkerAsyncStream<string>;
  readonly viewRowUpdates?: (paneId: string) => WorkerAsyncStream<RowFrame>;
  readonly mediaStageSnapshotJson?: (paneId: string) => string;
  readonly mediaStageStatesJson?: (paneId: string) => WorkerAsyncStream<string>;
  readonly activeMediaForPane?: (paneId: string) => WorkerLibraryMediaHandle | null;
  readonly mediaStagePendingWorkJson?: (paneId: string) => string;
  readonly completeMediaStageWorkJson?: (
    paneId: string,
    task: WorkerTaskRef,
    replyJson: string,
  ) => Promise<string>;
  readonly acknowledgeMediaStageWork?: (paneId: string, task: WorkerTaskRef) => boolean;
  readonly inspectorSnapshotJson?: (paneId: string) => string;
  readonly inspectorStatesJson?: (paneId: string) => WorkerAsyncStream<string>;
  readonly reconcilePanesJson?: () => Promise<string>;
  readonly dispatchWorkspaceJson?: (intentJson: string) => Promise<string>;
  readonly dispatchConnectionJson?: (intentJson: string) => Promise<string>;
  readonly dispatchActionJson?: (intentJson: string) => Promise<string>;
  readonly dispatchViewJson?: (paneId: string, intentJson: string) => Promise<string>;
  readonly dispatchMediaStageJson?: (paneId: string, intentJson: string) => Promise<string>;
  readonly dispatchInspectorJson?: (paneId: string, intentJson: string) => Promise<string>;
  readonly dispatchThumbnailsJson?: (intentJson: string) => Promise<string>;
  readonly openMediaFromViewJson?: (
    tabId: string,
    viewPaneId: string,
    targetJson: string,
  ) => Promise<string | null>;
  readonly resolveWorkRatingContextJson?: (workId: string) => string | null;
  readonly reportPaneThumbnailRange?: (
    paneId: string,
    visibleStart: number,
    visibleEnd: number,
    prefetchPad: number,
    derivationKindJson: string,
    pixelTierJson: string,
  ) => Promise<void>;
  readonly thumbnailsPendingWorkJson?: () => string;
  readonly thumbnailsPendingUpdatesJson?: () => WorkerAsyncStream<string>;
  readonly completeThumbnailWorkJson?: (
    task: WorkerTaskRef,
    replyJson: string,
  ) => Promise<string>;
  readonly acknowledgeThumbnailBatch?: (tasks: WorkerTaskRef[]) => number;
  readonly close: () => Promise<WorkerSessionCloseReport>;
  readonly [key: string]: unknown;
}

export interface WorkerUiAppHandle {
  readonly openWorkspace?: (persistedJson: string | null) => WorkerWorkspaceSessionHandle;
  readonly openCoordinator?: (
    persistedJson: string | null,
    storePath: string | null,
  ) => WorkerCoordinatorHandle;
  readonly attachStoragePort?: (port: WebUiStoragePort) => void;
  readonly openCommandJournal?: (storageDir: string | null) => RustCommandJournalHandle;
  readonly openCommandJournalWithPort?: (port: WebUiStoragePort) => RustCommandJournalHandle;
  readonly loadListColumnPreferencesJson?: (scopeKey: string) => string | null;
  readonly saveListColumnPreferencesJson?: (scopeKey: string, prefsJson: string) => void;
  readonly openPortableManagement?: (
    managementNodeId: string | null,
  ) => WorkerPortableManagementHandle;
  readonly openPortableManagementWithTransport?: (
    managementNodeId: string | null,
    callback: WebUiManagementTransportCallback,
  ) => WorkerPortableManagementHandle;
  readonly openConnection: () => WorkerSessionHandle;
  readonly openView: (
    sessionId: string,
    viewId: string,
    specJson: string | null,
  ) => Promise<WorkerViewSessionHandle>;
  readonly openViewWithContext?: (
    sessionId: string,
    viewId: string,
    specJson: string | null,
    contextJson: string | null,
  ) => Promise<WorkerViewSessionHandle>;
  readonly openBatchView?: (
    sessionId: string,
    runCommandId: string,
    workIds: string[],
  ) => Promise<WorkerViewSessionHandle>;
  readonly openBatchViewJson?: (
    sessionId: string,
    batchContextJson: string,
  ) => Promise<WorkerViewSessionHandle>;
  readonly openBatchViewWithContext?: (
    sessionId: string,
    runCommandId: string,
    workIds: string[],
    batchMemberIds: string[],
    pendingSyncFileIds: string[],
  ) => Promise<WorkerViewSessionHandle>;
  readonly openMediaStage?: (paneId: string) => WorkerMediaStageSessionHandle;
  readonly openInspector: () => WorkerSessionHandle;
  readonly openActionCenter: () => WorkerActionCenterSessionHandle;
  readonly openViewEditor: (
    existingViewId: string | null,
    canPublishMounts: boolean,
  ) => Promise<WorkerViewEditorSessionHandle>;
  readonly openThumbnails?: () => WorkerThumbnailsSessionHandle;
  readonly openActivity?: (
    managementNodeId: string | null,
    canControlJobs: boolean | null,
  ) => WorkerActivitySessionHandle;
  readonly openSubscriptions?: (
    managementNodeId: string | null,
    canManageSubscriptions: boolean | null,
  ) => WorkerManagementOpsSessionHandle;
  readonly openRoutes?: (
    managementNodeId: string | null,
    canManageRoutes: boolean | null,
  ) => WorkerManagementOpsSessionHandle;
  readonly openMediaSequenceFromView?: (
    stage: WorkerMediaStageSessionHandle,
    view: WorkerViewSessionHandle,
    anchorRowId: string | null,
    anchorMemberIndex: number | null,
    anchorFileId: string | null,
    pageLimit: number | null,
  ) => Promise<WorkerSnapshotEnvelope>;
  readonly dispatchViewRowAction?: (
    view: WorkerViewSessionHandle,
    target: WorkerUiRowActionTarget,
    actionKey: string,
    commandId: string,
    payloadJson: string | null,
  ) => Promise<WorkerSnapshotEnvelope>;
  readonly saveAsLibraryIdentity?: () => string;
  readonly exportPendingSaveAsLedgerJson?: () => string;
  readonly restorePendingSaveAsLedgerJson?: (ledgerJson: string) => void;
  readonly importPendingSaveAsLedgerJson?: (ledgerJson: string) => void;
  readonly resolveViewReferenceJson?: (viewRef: string) => Promise<string>;
  readonly setReadOnlyCeiling?: (readOnly: boolean) => Promise<string>;
  readonly setWriteAuthorization?: (canWriteViews: boolean) => Promise<string>;
  readonly setManagementAuthorization?: (
    localManagement: boolean,
    remoteManagement: boolean,
    managementNodeId: string | null,
  ) => Promise<string>;
  readonly targetStatusJson?: () => string;
  readonly listViewsJson: () => Promise<string>;
  readonly openMediaTarget?: (target: WorkerUniFfiMediaOpenTarget) => Promise<unknown>;
  readonly close: () => Promise<WorkerSessionCloseReport>;
}

export interface WorkerLibraryCloseReport {
  readonly cleanupErrors?: readonly unknown[];
  readonly cacheClosed?: boolean;
  readonly hostClosed?: boolean | null;
  readonly clientCleanupAcknowledged?: boolean;
  readonly firstError?: unknown;
  readonly clean?: boolean;
  readonly errors?: readonly string[];
  readonly mediaDrained?: boolean;
  readonly clientLocalDrained?: boolean;
}

export interface WorkerLibraryHandle {
  readonly uiSmokeObserveJson?: (view: string, inspector: string, actions: string) => string;
  readonly beginClose: () => void;
  readonly close: () => Promise<WorkerLibraryCloseReport | void>;
}

export interface WorkerOpenedBundle {
  readonly library: WorkerLibraryHandle;
  readonly app: WorkerUiAppHandle;
  /** Thin stateless ConnectRPC HTTPS work executor paired with Rust `TroveUiActivity`. */
  readonly activityExecutor?: WebManagementActivityExecutor | null;
  /** Thin stateless ConnectRPC HTTPS work executor paired with Rust `TroveUiSubscriptions` & `TroveUiRoutes`. */
  readonly managementOpsExecutor?: WebManagementOpsExecutor | null;
  readonly opfsSupported?: boolean;
  readonly opfsUnavailableReason?: string | null;
  readonly playbackBridgeAvailable?: boolean;
}

export interface WorkerWasmBackend {
  readonly seedSmoke?: (workspaceId: string) => Promise<string>;
  readonly openLibrary: (config: WorkerConnectConfig) => Promise<WorkerOpenedBundle>;
  readonly releaseReference?: (handle: unknown) => void;
  readonly isCancelledError?: (error: unknown) => boolean;
  readonly closeWasmRuntime: () => Promise<void> | void;
}

export interface TroveWorkerRuntimeOptions {
  readonly ledgerStorage?: LedgerStorage;
  readonly commandJournal?: WebCommandJournal;
  readonly storagePort?: WebUiStoragePort;
  readonly opaqueLedgerStorage?: WebOpaqueLedgerStorage;
  /** Atomic opaque persistence store for Rust `TroveUiWorkspace.persistJson()`. */
  readonly workspaceStateStorage?: WebOpaqueLedgerStorage;
  /**
   * Outbound snapshot coalescing window in milliseconds (default `0` for direct
   * microtask delivery in unit tests; set `16` in the browser Dedicated Web Worker).
   */
  readonly snapshotCoalesceMs?: number;
  /**
   * Bounded timeout (ms) waiting for real main-thread `settle_media_stage_work`
   * acknowledgement before reporting an honest unacknowledged timeout to Rust
   * (default `1500`).
   */
  readonly mediaHostAckTimeoutMs?: number;
}

// ---------------------------------------------------------------------------
// Authoritative Action Allowlist (never trust caller category!)
// ---------------------------------------------------------------------------

export const AUTHORITATIVE_ACTION_CATEGORIES: Readonly<Record<string, ActionCategory>> = {
  // Read & navigation actions (never mutate library or management state)
  "work.open": "read_nav",
  "work.preview": "read_nav",
  "work.inspect": "read_nav",
  "media.open": "read_nav",
  "media.preview": "read_nav",
  "view.open": "read_nav",
  "view.refresh": "read_nav",

  // Library write actions (require write capability)
  "work.rate": "work_write",
  "work.clearRating": "work_write",
  "work.clear_rating": "work_write",
  "work.undoRating": "work_write",
  "work.undo_rating": "work_write",
  "view.save": "work_write",
  "view.write": "work_write",
  "view.delete": "work_write",
  "view.rerandomize": "work_write",

  // Management configuration actions
  "mount.publish": "config_manage",
  "daemon.manage": "config_manage",
  "remote.manage": "config_manage",

  // Task / job control actions
  "job.pause": "task_control",
  "job.resume": "task_control",
  "job.cancel": "task_control",
};

// ---------------------------------------------------------------------------
// Internal stream pump, handle cursor, and resource tracking
// ---------------------------------------------------------------------------

interface DispatchReceipt {
  decisionJson: string | null;
}

interface ActiveSessionPump<H extends WorkerSessionHandle = WorkerSessionHandle> {
  readonly ledger: SaveAsJournal | null;
  readonly usesRowStream: boolean;
  readonly isCoordinatorFacade: boolean;
  readonly waiting: Set<() => void>;
  ended: boolean;
  readonly domain: SnapshotDomain;
  readonly sessionKey?: string;
  readonly name: string;
  readonly handleId: number;
  readonly handle: H;
  readonly stream: WorkerAsyncStream<WorkerSnapshotEnvelope | RowFrame>;
  cancelling: boolean;
  pump: Promise<void>;
}

interface RetainedMediaHandle {
  readonly id: number;
  readonly handle: unknown;
}

interface DomainCursor {
  handleId: number;
  hasPublishedRustEnvelope: boolean;
  rustGeneration: bigint;
  rustRevision: bigint;
  overlaySeq: number;
}

interface DetachedResources {
  readonly workspace: ActiveSessionPump<WorkerWorkspaceSessionHandle> | null;
  readonly editor: ActiveSessionPump<WorkerViewEditorSessionHandle> | null;
  readonly views: readonly ActiveSessionPump<WorkerViewSessionHandle>[];
  readonly mediaStages: readonly ActiveSessionPump<WorkerMediaStageSessionHandle>[];
  readonly inspectors: readonly ActiveSessionPump[];
  readonly actions: ActiveSessionPump<WorkerActionCenterSessionHandle> | null;
  readonly connection: ActiveSessionPump | null;
  readonly thumbnails: ActiveSessionPump<WorkerThumbnailsSessionHandle> | null;
  readonly activityPump: ActiveSessionPump | null;
  readonly subscriptionsPump: ActiveSessionPump<WorkerManagementOpsSessionHandle> | null;
  readonly routesPump: ActiveSessionPump<WorkerManagementOpsSessionHandle> | null;
  readonly coordinator: WorkerCoordinatorHandle | null;
  readonly coordThumbPendingStream: WorkerAsyncStream<string> | null;
  readonly coordThumbPendingPump: Promise<void> | null;
  readonly commandJournalHandle: RustCommandJournalHandle | null;
  readonly portableManagement: WorkerPortableManagementHandle | null;
  readonly activityExecutor: WebManagementActivityExecutor | null;
  readonly managementOpsExecutor: WebManagementOpsExecutor | null;
  readonly media: RetainedMediaHandle | null;
  readonly app: WorkerUiAppHandle | null;
  readonly library: WorkerLibraryHandle | null;
}

function createEmptyAsyncStream<T>(): WorkerAsyncStream<T> {
  return {
    cancel() {},
    [Symbol.asyncIterator]() {
      return {
        next: () => Promise.resolve({ value: undefined as unknown as T, done: true }),
      };
    },
  };
}

function extractJsonGeneration(rawJson: string): bigint {
  try {
    const parsed = JSON.parse(rawJson) as {
      readonly generation?: number | string | bigint;
      readonly route_generation?: number | string | bigint;
      readonly media_generation?: number | string | bigint;
    };
    const raw = parsed.generation ?? parsed.route_generation ?? parsed.media_generation ?? 0;
    return typeof raw === "bigint" ? raw : BigInt(Number(raw) || 0);
  } catch {
    return 0n;
  }
}

function wrapCoordinatorJsonStream(
  rawStream: WorkerAsyncStream<string> | null | undefined,
  nextRevision: () => bigint,
): WorkerAsyncStream<WorkerSnapshotEnvelope> {
  if (!rawStream || typeof rawStream[Symbol.asyncIterator] !== "function") {
    return createEmptyAsyncStream();
  }
  return {
    cancel: () => rawStream.cancel?.(),
    [Symbol.asyncIterator]() {
      const inner = rawStream[Symbol.asyncIterator]();
      return {
        async next(): Promise<IteratorResult<WorkerSnapshotEnvelope>> {
          const item = await inner.next();
          if (item.done) return { value: undefined as unknown as WorkerSnapshotEnvelope, done: true };
          const json = typeof item.value === "string" ? item.value : JSON.stringify(item.value);
          return {
            value: {
              revision: nextRevision(),
              generation: extractJsonGeneration(json),
              json,
            },
            done: false,
          };
        },
        return: () =>
          inner.return
            ? inner.return().then(() => ({ value: undefined as unknown as WorkerSnapshotEnvelope, done: true }))
            : Promise.resolve({ value: undefined as unknown as WorkerSnapshotEnvelope, done: true }),
      };
    },
  };
}

function parseSaveAsLedgerEntries(
  rawJson: string | null | undefined,
): Array<{
  readonly key: { readonly workspace_id: string; readonly source_item_id: string | null };
  readonly command: Record<string, unknown> & { readonly command_id: string };
}> {
  if (!rawJson || rawJson.trim().length === 0) return [];
  try {
    const parsed = JSON.parse(rawJson) as { readonly entries?: unknown };
    if (!Array.isArray(parsed?.entries)) return [];
    const out: Array<{
      readonly key: { readonly workspace_id: string; readonly source_item_id: string | null };
      readonly command: Record<string, unknown> & { readonly command_id: string };
    }> = [];
    for (const item of parsed.entries) {
      let rawKey: Record<string, unknown> | null = null;
      let rawCmd: Record<string, unknown> | null = null;
      if (Array.isArray(item) && item.length === 2) {
        rawKey = item[0] as Record<string, unknown>;
        rawCmd = item[1] as Record<string, unknown>;
      } else if (item && typeof item === "object") {
        const obj = item as Record<string, unknown>;
        rawKey = (obj.key as Record<string, unknown> | null | undefined) ?? null;
        rawCmd = (obj.command as Record<string, unknown> | null | undefined) ?? null;
      }
      if (
        rawKey &&
        typeof rawKey.workspace_id === "string" &&
        rawCmd &&
        typeof rawCmd.command_id === "string" &&
        rawCmd.command_id.length > 0
      ) {
        out.push({
          key: {
            workspace_id: rawKey.workspace_id,
            source_item_id:
              typeof rawKey.source_item_id === "string" ? rawKey.source_item_id : null,
          },
          command: rawCmd as Record<string, unknown> & { readonly command_id: string },
        });
      }
    }
    return out;
  } catch {
    return [];
  }
}

function getRustFfiMethod(
  handle: unknown,
  snakeName: string,
): ((...args: unknown[]) => unknown) | null {
  if (!handle || typeof handle !== "object") return null;
  const obj = handle as Record<string, unknown>;
  const camelName = snakeName.replace(/_([a-z0-9])/g, (_, ch: string) => ch.toUpperCase());
  if (typeof obj[camelName] === "function") return (obj[camelName] as (...a: unknown[]) => unknown).bind(obj);
  if (typeof obj[snakeName] === "function") return (obj[snakeName] as (...a: unknown[]) => unknown).bind(obj);
  return null;
}

interface MediaStagePendingWorkDirective {
  readonly session_id?: string;
  readonly generation?: number | string | bigint;
  readonly task_id: number | string;
  readonly work:
    | { readonly kind: "retire_native_media"; readonly pane_id: string; readonly generation: number }
    | { readonly kind: "stop_audio"; readonly pane_id: string; readonly media_generation?: number | null }
    | { readonly kind: "release_surfaces"; readonly pane_id: string }
    | { readonly kind: "await_backend_close"; readonly pane_id: string }
    | { readonly kind: string; readonly [key: string]: unknown };
}

interface HostWorkCapableHandle {
  readonly completeWorkJson?:
    | ((task: WorkerTaskRef, replyJson: string) => Promise<WorkerWorkResult>)
    | ((taskId: bigint, replyJson: string) => Promise<WorkerSnapshotEnvelope>);
  readonly acknowledgeWork?: (task: WorkerTaskRef) => boolean;
}

async function settleHostWorkDirective(
  handle: HostWorkCapableHandle,
  directive: {
    readonly session_id?: string;
    readonly generation?: number | string | bigint;
    readonly task_id: number | string;
  },
  replyJson: string,
): Promise<WorkerSnapshotEnvelope | null> {
  if (typeof handle.completeWorkJson !== "function") return null;
  if (typeof handle.acknowledgeWork === "function") {
    const task: WorkerTaskRef = {
      sessionId: directive.session_id ?? "",
      generation: BigInt(directive.generation ?? 0),
      taskId: BigInt(directive.task_id),
    };
    const res = await (
      handle.completeWorkJson as (task: WorkerTaskRef, replyJson: string) => Promise<WorkerWorkResult>
    )(task, replyJson);
    if (
      res.disposition === "Accepted" ||
      res.disposition === "Duplicate" ||
      res.disposition === "Retired"
    ) {
      try {
        handle.acknowledgeWork(task);
      } catch {
        // Ignore acknowledge failure during teardown
      }
    }
    for (const pending of res.state.unacknowledged ?? []) {
      try {
        handle.acknowledgeWork(pending);
      } catch {
        // Ignore acknowledge failure during teardown
      }
    }
    return res.state.snapshot;
  }
  return await (
    handle.completeWorkJson as (taskId: bigint, replyJson: string) => Promise<WorkerSnapshotEnvelope>
  )(BigInt(directive.task_id), replyJson);
}

function cursorKey(domain: SnapshotDomain, sessionKey?: string): string {
  return sessionKey ? `${domain}::${sessionKey}` : domain;
}

function toBigIntVersion(value: bigint | number): bigint {
  if (typeof value === "bigint") return value;
  if (!Number.isFinite(value) || value < 0) return 0n;
  return BigInt(Math.trunc(value));
}

function toSafeWireNumber(value: bigint): number {
  const maxSafe = BigInt(Number.MAX_SAFE_INTEGER);
  return value > maxSafe ? Number.MAX_SAFE_INTEGER : Number(value);
}

function collectWorkspacePanes(node: WorkspacePaneNode, out: Pane[] = []): Pane[] {
  if (node.node === "leaf") {
    out.push({ pane_id: node.pane_id, kind: node.kind });
    return out;
  }
  collectWorkspacePanes(node.first, out);
  collectWorkspacePanes(node.second, out);
  return out;
}

function findFirstViewPaneInWorkspace(ws: WorkspaceSnapshot): {
  readonly tabId: string;
  readonly paneId: string;
  readonly sessionId: string;
  readonly viewId: string;
} | null {
  const activeTab = ws.tabs[ws.active_tab_id] ?? Object.values(ws.tabs)[0];
  if (!activeTab) return null;
  for (const pane of collectWorkspacePanes(activeTab.root)) {
    if (pane.kind.kind === "view") {
      return {
        tabId: activeTab.tab_id,
        paneId: pane.pane_id,
        sessionId: pane.kind.session_id,
        viewId: pane.kind.context.view_id,
      };
    }
  }
  return null;
}

function computeFallbackLayout(
  tab: WorkspaceTab,
  bounds: LayoutRect,
  chrome: LayoutChrome,
): ComputedLayout {
  const panes = collectWorkspacePanes(tab.root);
  const paneMap: Record<string, ComputedLayout["panes"][string]> = {};
  const count = Math.max(1, panes.length);
  const widthEach = Math.max(1, bounds.width / count);

  panes.forEach((pane, idx) => {
    const isMax = Boolean(tab.maximized_pane_id);
    const hidden = isMax && tab.maximized_pane_id !== pane.pane_id;
    const frame: LayoutRect = isMax
      ? { x: bounds.x, y: bounds.y, width: bounds.width, height: bounds.height }
      : { x: bounds.x + idx * widthEach, y: bounds.y, width: widthEach, height: bounds.height };
    const contentFrame: LayoutRect =
      pane.kind.kind === "view"
        ? {
            x: frame.x,
            y: frame.y + chrome.toolbar_height,
            width: frame.width,
            height: Math.max(0, frame.height - chrome.toolbar_height),
          }
        : frame;
    paneMap[pane.pane_id] = {
      pane_id: pane.pane_id,
      frame,
      content_frame: contentFrame,
      degradation: {
        collapsed_search_and_secondary_tools: frame.width < chrome.search_collapse_width,
        collapsed_secondary_list_columns: frame.width < 520,
        collapsed_distant_ancestor_columns: frame.width < chrome.column_ancestor_collapse_width,
        stacked_hidden: hidden,
      },
    };
  });

  return {
    content_bounds: bounds,
    panes: paneMap,
    dividers: [],
    degradation: {
      any_search_collapsed: false,
      any_list_columns_collapsed: false,
      any_ancestor_columns_collapsed: false,
      stacked_subtrees: [],
    },
  };
}

class HostCapabilityError extends Error {
  readonly uiError: UiError;

  constructor(code: UiErrorCode, message: string) {
    super(message);
    this.name = "HostCapabilityError";
    this.uiError = { code, message };
  }
}

function classifyError(error: unknown): UiError {
  if (error instanceof HostCapabilityError) {
    return error.uiError;
  }
  if (
    typeof error === "object" &&
    error !== null &&
    "code" in error &&
    "message" in error &&
    typeof (error as { code: unknown }).code === "string" &&
    typeof (error as { message: unknown }).message === "string"
  ) {
    return error as UiError;
  }

  const rawMessage = error instanceof Error ? error.message : String(error);
  const variant =
    typeof error === "object" && error !== null && "variant" in error
      ? String((error as { variant: unknown }).variant)
      : "";
  const errorName =
    typeof error === "object" && error !== null && "errorName" in error
      ? String((error as { errorName: unknown }).errorName)
      : "";
  const tag = variant || errorName;

  let code: UiErrorCode = "internal";
  if (tag === "PermissionDenied" || /permission denied|forbidden|403/i.test(rawMessage)) {
    code = "permission_denied";
  } else if (tag === "Unauthenticated" || /unauthenticated|unauthorized|401|revoked/i.test(rawMessage)) {
    code = "unauthenticated";
  } else if (tag === "NotFound") {
    code = "not_found";
  } else if (tag === "Conflict") {
    code = "conflict";
  } else if (tag === "VersionChanged") {
    code = "version_changed";
  } else if (tag === "Unsupported") {
    code = "unsupported";
  } else if (tag === "Closed") {
    code = "closed";
  } else if (tag === "InvalidInput" || error instanceof RangeError) {
    code = "invalid_argument";
  } else if (tag === "Unavailable") {
    code = "unavailable";
  }
  return { code, message: rawMessage };
}

function isAuthRevocationError(error: unknown, uiError: UiError): boolean {
  if (error instanceof HostCapabilityError) return false;
  return uiError.code === "unauthenticated" || uiError.code === "permission_denied";
}

function extractRevocationErrorFromSnapshot<K extends SnapshotDomain>(
  domain: K,
  snapshot: WorkerSnapshotMap[K],
): UiError | null {
  if (domain === "connection") {
    const conn = snapshot as ConnectionSnapshot;
    if (conn.phase === "unauthorized") {
      return (
        conn.last_error ?? {
          code: "unauthenticated",
          message: WEB_CAPABILITY_REASONS.UNAUTHORIZED_WRITE,
        }
      );
    }
    if (
      conn.last_error?.code === "unauthenticated" ||
      conn.last_error?.code === "permission_denied"
    ) {
      return conn.last_error;
    }
    return null;
  }

  if (domain === "view") {
    const view = snapshot as ViewSessionSnapshot;
    if (view.phase.phase === "permission_denied") {
      return {
        code: "permission_denied",
        message: WEB_CAPABILITY_REASONS.UNAUTHORIZED_WRITE,
      };
    }
    if (
      view.phase.phase === "error" &&
      (view.phase.error.code === "permission_denied" ||
        view.phase.error.code === "unauthenticated")
    ) {
      return view.phase.error;
    }
    return null;
  }

  if (domain === "inspector") {
    const insp = snapshot as InspectorSnapshot;
    if (insp.phase.phase === "permission_denied") {
      return {
        code: "permission_denied",
        message: WEB_CAPABILITY_REASONS.UNAUTHORIZED_WRITE,
      };
    }
    if (
      insp.phase.phase === "error" &&
      (insp.phase.error.code === "permission_denied" ||
        insp.phase.error.code === "unauthenticated")
    ) {
      return insp.phase.error;
    }
    return null;
  }

  if (domain === "editor" && snapshot !== null) {
    const ed = snapshot as ViewEditorSnapshot;
    if (
      ed.phase.phase === "error" &&
      (ed.phase.error.code === "permission_denied" || ed.phase.error.code === "unauthenticated")
    ) {
      return ed.phase.error;
    }
    return null;
  }

  if (domain === "activity") {
    const act = snapshot as ActivitySnapshot;
    if (
      act.last_error?.code === "permission_denied" ||
      act.last_error?.code === "unauthenticated"
    ) {
      return act.last_error;
    }
    return null;
  }

  return null;
}

function normalizeViewIntentForWire(intent: WebViewIntent): Record<string, unknown> {
  if (intent.kind === "change_query") {
    return { ...intent, spec: normalizeViewSpec(intent.spec) };
  }
  return intent as unknown as Record<string, unknown>;
}

function normalizeActionIntentForWire(intent: ActionIntent): ActionIntent {
  if (intent.kind === "rate_work") {
    return {
      ...intent,
      expected_version:
        intent.expected_version != null
          ? normalizeItemVersion(intent.expected_version)
          : null,
    };
  }
  if (intent.kind === "dispatch_undo") {
    return {
      ...intent,
      undo_token: normalizeUndoToken(intent.undo_token),
    };
  }
  if (intent.kind === "dispatch") {
    const authoritative = AUTHORITATIVE_ACTION_CATEGORIES[intent.action_key];
    return {
      ...intent,
      category: authoritative ?? intent.category,
      frozen:
        intent.frozen.expected_version != null
          ? {
              ...intent.frozen,
              expected_version: normalizeItemVersion(intent.frozen.expected_version),
            }
          : intent.frozen,
    };
  }
  return intent;
}

function normalizeInspectorIntentForWire(intent: InspectorIntent): InspectorIntent {
  if (intent.kind === "work_rating_updated") {
    return {
      ...intent,
      new_version: intent.new_version != null ? normalizeItemVersion(intent.new_version) : null,
    };
  }
  return intent;
}

function normalizeEditorIntentForWire(intent: ViewEditorIntent): ViewEditorIntent {
  if (intent.kind === "resolve_conflict_rebase_retry") {
    return {
      ...intent,
      resolved_spec: normalizeViewSpec(intent.resolved_spec),
    };
  }
  return intent;
}

function isWriteEditorIntent(intent: ViewEditorIntent): boolean {
  return (
    intent.kind === "save" ||
    intent.kind === "save_as" ||
    intent.kind === "resolve_conflict_rebase_retry" ||
    intent.kind === "re_randomize"
  );
}

function isMutatingSubscriptionIntent(intent: SubscriptionOpsIntent): boolean {
  return (
    intent.kind === "create_subscription" ||
    intent.kind === "edit_subscription_draft" ||
    intent.kind === "update_subscription" ||
    intent.kind === "toggle_enabled" ||
    intent.kind === "run_now" ||
    intent.kind === "withdraw_pending_run_now" ||
    intent.kind === "request_paid_sync_preview" ||
    intent.kind === "confirm_apply_paid_sync"
  );
}

function isMutatingRouteIntent(intent: RouteOpsIntent): boolean {
  return (
    intent.kind === "subscribe_route_feed" ||
    intent.kind === "import_route_feed" ||
    intent.kind === "refresh_route_feed" ||
    intent.kind === "enable_route_node" ||
    intent.kind === "put_route_pool" ||
    intent.kind === "set_provider_override" ||
    intent.kind === "clear_provider_override"
  );
}

function buildJournalEntryForAction(
  workspaceId: string,
  intent: ActionIntent,
  nowMs: number,
): PersistedCommandEntry | null {
  if (intent.kind === "rate_work") {
    const actionKey = intent.input.kind === "clear" ? "work.clearRating" : "work.rate";
    const frozen: FrozenActionTarget = {
      target_entity_id: intent.work_id,
      binding_id: intent.binding_id,
      expected_version:
        intent.expected_version != null ? normalizeItemVersion(intent.expected_version) : null,
      params: intent.input,
      previous_rating100: intent.previous_rating100,
      active_filter_may_exclude: intent.active_filter_may_exclude,
    };
    return {
      command_id: intent.command_id,
      workspace_id: workspaceId,
      category: "work_write",
      action_key: actionKey,
      target_entity_id: intent.work_id,
      frozen,
      idempotent_reconcilable: true,
      created_at_ms: nowMs,
      status: "pending",
      replay_intent: intent,
    };
  }
  if (intent.kind === "dispatch_undo") {
    const token = normalizeUndoToken(intent.undo_token);
    const actionKey = "work.undo_rating";
    const frozen: FrozenActionTarget = {
      target_entity_id: token.work_id,
      binding_id: null,
      expected_version: token.confirmed_version,
      params: {
        patch:
          token.restore_rating100 == null
            ? { kind: "clear" }
            : { kind: "exact", rating100: token.restore_rating100 },
        undo_of_command_id: token.original_command_id,
      },
      previous_rating100: null,
      active_filter_may_exclude: token.retain_playback,
    };
    return {
      command_id: intent.new_command_id,
      workspace_id: workspaceId,
      category: "work_write",
      action_key: actionKey,
      target_entity_id: token.work_id,
      frozen,
      idempotent_reconcilable: true,
      created_at_ms: nowMs,
      status: "pending",
      replay_intent: { ...intent, undo_token: token },
    };
  }
  if (intent.kind === "dispatch") {
    const authoritativeCategory = AUTHORITATIVE_ACTION_CATEGORIES[intent.action_key];
    if (!authoritativeCategory || authoritativeCategory === "read_nav") {
      return null;
    }
    return {
      command_id: intent.command_id,
      workspace_id: workspaceId,
      category: authoritativeCategory,
      action_key: intent.action_key,
      target_entity_id: intent.frozen.target_entity_id,
      frozen:
        intent.frozen.expected_version != null
          ? {
              ...intent.frozen,
              expected_version: normalizeItemVersion(intent.frozen.expected_version),
            }
          : intent.frozen,
      idempotent_reconcilable: intent.idempotent_reconcilable,
      created_at_ms: nowMs,
      status: "pending",
      replay_intent: { ...intent, category: authoritativeCategory },
    };
  }
  return null;
}

function adaptOpaqueStorageToLedgerStorage(storage: WebOpaqueLedgerStorage): LedgerStorage {
  const queues = new Map<string, Promise<unknown>>();
  const serialized = <T>(key: string, fn: () => Promise<T>): Promise<T> => {
    const prev = queues.get(key) ?? Promise.resolve();
    const next = prev.then(fn, fn);
    const tail = next.then(
      () => undefined,
      () => undefined,
    );
    queues.set(key, tail);
    void tail.finally(() => {
      if (queues.get(key) === tail) queues.delete(key);
    });
    return next;
  };
  return {
    load: (identity) => serialized(identity, () => storage.load(identity)),
    commit: (identity, previous, json) =>
      serialized(identity, async () => {
        const current = await storage.load(identity);
        if (current !== previous) {
          throw new Error("Save-As ledger changed concurrently");
        }
        await storage.save(identity, json);
      }),
  };
}

function isDefinitiveNonTransportError(code: UiErrorCode): boolean {
  return (
    code === "invalid_argument" ||
    code === "permission_denied" ||
    code === "unauthenticated" ||
    code === "version_changed" ||
    code === "conflict" ||
    code === "not_found" ||
    code === "unsupported"
  );
}

function hasNonEmptyVersion(version: ItemVersion | null | undefined): version is ItemVersion {
  return Array.isArray(version) && version.length > 0;
}

function findRowInView(snapshot: ViewSessionSnapshot, predicate: (row: ViewRow) => boolean): ViewRow | null {
  for (const row of snapshot.rows ?? []) {
    if (predicate(row)) return row;
  }
  const nav = snapshot.column_navigator;
  if (nav) {
    if (nav.inspector_file && predicate(nav.inspector_file)) return nav.inspector_file;
    for (const col of nav.columns ?? []) {
      for (const row of col.rows ?? []) {
        if (predicate(row)) return row;
      }
    }
  }
  return null;
}

function parseMediaStageSnapshotAndWork(rawJson: string): {
  readonly snapshot: MediaStageSnapshot;
  readonly pendingWork: readonly MediaStagePendingWorkDirective[];
} {
  const parsed = JSON.parse(rawJson) as Record<string, unknown>;
  const pendingWork = Array.isArray(parsed.pending_work)
    ? (parsed.pending_work as MediaStagePendingWorkDirective[])
    : [];
  const { pending_work: _pw, active_media_generation: _amg, ...clean } = parsed;
  return {
    snapshot: clean as unknown as MediaStageSnapshot,
    pendingWork,
  };
}

/**
 * Derive a collision-free SHA-256 identity key from the FULL unique library target
 * (`mode`, canonical OPFS `storageKey` or remote `origin + pathname`, `workspaceId`,
 * plus any Rust `targetStatusJson` library identity/node metadata) so distinct OPFS
 * keys or distinct remote origins sharing the same `workspaceId` NEVER collide.
 */
async function computeLibraryIdentityKey(
  config: WorkerConnectConfig,
  app: WorkerUiAppHandle,
): Promise<string> {
  let targetPart: string;
  if (config.mode === "opfs_local") {
    targetPart = `opfs_key=${config.storageKey}`;
  } else {
    try {
      const parsed = new URL(config.url);
      targetPart = `remote_origin=${parsed.origin}|path=${parsed.pathname.replace(/\/+$/, "")}`;
    } catch {
      targetPart = `remote_raw=${config.url}`;
    }
  }

  let statusIdentity = "";
  let statusNodeId = "";
  try {
    const raw = app.targetStatusJson?.();
    if (raw) {
      const parsed = JSON.parse(raw) as {
        readonly library_identity?: string;
        readonly library_node_id?: string;
      };
      statusIdentity = parsed.library_identity ?? "";
      statusNodeId = parsed.library_node_id ?? "";
    }
  } catch {
    // Ignore optional status parse failures
  }

  const canonical = [
    `v2`,
    `mode=${config.mode}`,
    targetPart,
    `workspace=${config.workspaceId}`,
    `lib_id=${statusIdentity}`,
    `lib_node=${statusNodeId}`,
  ].join("\0");

  return `lib-${await sha256Hex(canonical)}`;
}

interface PendingMediaHostAck {
  readonly paneId: string;
  readonly taskId: string;
  readonly workKind: string;
  readonly generation: number;
  readonly resolve: (reply: Readonly<Record<string, unknown>>) => void;
  readonly timer: ReturnType<typeof setTimeout>;
}

interface ThumbnailPendingWorkDirective {
  readonly session_id?: string;
  readonly generation?: number | string | bigint;
  readonly task_id: number | string;
  readonly work:
    | {
        readonly kind: "decode_thumbnail";
        readonly viewport_id: string;
        readonly generation: number;
        readonly priority: "visible" | "prefetch";
        readonly request: ThumbnailRequestLike;
      }
    | {
        readonly kind: "release_lease";
        readonly lease_id: string;
        readonly key: ThumbnailKeyLike;
      }
    | {
        readonly kind: "evict_cache_entry";
        readonly key: ThumbnailKeyLike;
      };
}

/**
 * Worker-side coordinator owning the WASM runtime, `TroveLibrary`, `TroveUiApp`,
 * durable `WebCommandJournal`, opaque `PendingSaveAsLedger` persistence,
 * ConnectRPC management bridges, and all Apple-parity child `trove-ui` sessions.
 */
export class TroveWorkerRuntime {
  private closed = false;
  private closingPromise: Promise<WorkerCloseReport> | null = null;
  private wasmInitialized = false;

  private library: WorkerLibraryHandle | null = null;
  private app: WorkerUiAppHandle | null = null;
  private coordinatorHandle: WorkerCoordinatorHandle | null = null;
  private coordThumbPendingStream: WorkerAsyncStream<string> | null = null;
  private coordThumbPendingPump: Promise<void> | null = null;
  private coordReconcileQueue: Promise<unknown> = Promise.resolve();
  // Reconciliation is serialized, so at most one initial page can block the workspace pump.
  private cancelCoordinatorPageWait: (() => void) | null = null;
  private readonly coordViewPaneBySessionId = new Map<string, string>();
  private readonly coordViewSessionByPaneId = new Map<string, string>();
  private commandJournalHandle: RustCommandJournalHandle | null = null;
  private portableManagementHandle: WorkerPortableManagementHandle | null = null;
  private activityExecutor: WebManagementActivityExecutor | null = null;
  private managementOpsExecutor: WebManagementOpsExecutor | null = null;
  private activeMediaHandle: RetainedMediaHandle | null = null;
  private activeWorkspaceId: string | null = null;
  private activeLibraryIdentityKey: string | null = null;
  private readonly storagePort: WebUiStoragePort;

  private connectionPump: ActiveSessionPump | null = null;
  private workspacePump: ActiveSessionPump<WorkerWorkspaceSessionHandle> | null = null;
  private actionCenterPump: ActiveSessionPump<WorkerActionCenterSessionHandle> | null = null;
  private viewEditorPump: ActiveSessionPump<WorkerViewEditorSessionHandle> | null = null;
  private activityPump: ActiveSessionPump | null = null;
  private subscriptionsPump: ActiveSessionPump<WorkerManagementOpsSessionHandle> | null = null;
  private routesPump: ActiveSessionPump<WorkerManagementOpsSessionHandle> | null = null;
  private thumbnailsPump: ActiveSessionPump<WorkerThumbnailsSessionHandle> | null = null;

  // Multi-pane session registries
  private readonly viewPumps = new Map<string, ActiveSessionPump<WorkerViewSessionHandle>>();
  private readonly mediaStagePumps = new Map<string, ActiveSessionPump<WorkerMediaStageSessionHandle>>();
  private readonly inspectorPumps = new Map<string, ActiveSessionPump>();
  private readonly settledMediaTaskIds = new Map<string, Set<string>>();

  private primaryViewSessionId: string | null = null;
  private primaryInspectorPaneId = "pane-1";

  private viewCounter = 0;
  private mediaHandleCounter = 0;
  private connectEpoch = 0;
  private nextHandleId = 0;
  private opfsSupported = true;
  private opfsUnavailableReason: string | null = null;
  private meta: WebRuntimeSessionMeta = createInitialRuntimeMeta();

  private readonly ledgerStorage: LedgerStorage;
  private ledger: SaveAsJournal | null = null;
  private readonly commandJournal: WebCommandJournal;
  private readonly opaqueLedgerStorage: WebOpaqueLedgerStorage;
  private readonly snapshotCoalesceMs: number;
  private readonly restoredUnresolved = new Map<string, PersistedCommandEntry>();
  private readonly reconcilingEntities = new Set<string>();

  // 16ms outbound snapshot coalescing queue
  private readonly queuedOutboundSnapshots = new Map<string, SnapshotPushMessage>();
  private coalesceTimer: ReturnType<typeof setTimeout> | null = null;

  private snapshots: WorkerSnapshotMap = {
    connection: createInitialConnectionSnapshot(),
    workspace: createInitialWorkspaceSnapshot(),
    view: createInitialViewSnapshot(),
    mediaStage: createInitialMediaStageSnapshot(),
    inspector: createInitialInspectorSnapshot(),
    actions: createInitialActionCenterSnapshot(),
    editor: null,
    activity: createInitialActivitySnapshot(),
    subscriptions: createInitialSubscriptionsSnapshot(),
    routes: createInitialRoutesSnapshot(),
    thumbnails: null,
  };

  private readonly viewSnapshots = new Map<string, ViewSessionSnapshot>();
  private readonly mediaStageSnapshots = new Map<string, MediaStageSnapshot>();
  private readonly inspectorSnapshots = new Map<string, InspectorSnapshot>();
  private readonly cursors = new Map<string, DomainCursor>();

  // Per-slot monotonic tokens & tracked teardowns (P1-3, P1-5)
  private nextSlotToken = 0;
  private readonly viewSlotTokens = new Map<string, number>();
  private readonly mediaStageSlotTokens = new Map<string, number>();
  private editorSlotToken = 0;
  private readonly activeTeardowns = new Set<Promise<void>>();
  private inFlightOpenLibrary: Promise<void> | null = null;
  private currentReadOnlyCeiling = false;

  // Fail-closed PendingSaveAsLedger restore guard (P0-3)
  private saveAsLedgerRestoreFailed = false;
  private saveAsLedgerRestoreError: string | null = null;

  // Real main-thread MediaStage host work acknowledgement waiters (P1-6)
  private readonly pendingMediaHostAcks = new Map<string, PendingMediaHostAck>();
  private readonly mediaHostAckTimeoutMs: number;
  private readonly workspaceStateStorage: WebOpaqueLedgerStorage;

  // Thumbnails host work tracking (P1-9)
  private readonly handledThumbnailTaskIds = new Set<string>();
  private thumbnailLeaseSeq = 0;

  constructor(
    private readonly backend: WorkerWasmBackend,
    private readonly emit: (message: WorkerOutboundMessage) => void,
    options: TroveWorkerRuntimeOptions = {},
  ) {
    this.storagePort = options.storagePort ?? createMemoryUiStoragePort();
    this.commandJournal =
      options.commandJournal ?? new WebCommandJournal(createMemoryCommandJournalStorage());
    this.opaqueLedgerStorage =
      options.opaqueLedgerStorage ?? createMemoryOpaqueLedgerStorage();
    this.ledgerStorage =
      options.ledgerStorage ??
      (options.opaqueLedgerStorage
        ? adaptOpaqueStorageToLedgerStorage(options.opaqueLedgerStorage)
        : browserLedgerStorage);
    this.workspaceStateStorage =
      options.workspaceStateStorage ?? createMemoryOpaqueLedgerStorage();
    this.snapshotCoalesceMs = Math.max(0, options.snapshotCoalesceMs ?? 0);
    this.mediaHostAckTimeoutMs = Math.max(10, options.mediaHostAckTimeoutMs ?? 1500);
  }

  private trackTeardown(work: Promise<void>): void {
    this.activeTeardowns.add(work);
    void work.finally(() => {
      this.activeTeardowns.delete(work);
    });
  }

  get isClosed(): boolean {
    return this.closed;
  }

  /**
   * Manually drive one staleness tick into Rust `TroveUiActivity`
   * for deterministic clock-driven tests.
   */
  async tickActivityStaleness(): Promise<void> {
    if (this.closed) return;
    await this.activityExecutor?.tickStaleness();
  }

  private enqueueSnapshotEmit(message: SnapshotPushMessage): void {
    if (this.snapshotCoalesceMs <= 0) {
      this.emit(message);
      return;
    }
    // Never overwrite or reorder a contiguous DisplayPatch delta inside coalescing.
    if (message.edits !== undefined) {
      this.flushPendingSnapshots();
      this.emit(message);
      return;
    }
    const key = cursorKey(message.domain, message.sessionKey);
    this.queuedOutboundSnapshots.set(key, message);
    if (this.coalesceTimer === null) {
      this.coalesceTimer = setTimeout(() => {
        this.coalesceTimer = null;
        this.flushPendingSnapshots();
      }, this.snapshotCoalesceMs);
    }
  }

  /**
   * Synchronously flush any coalesced outbound snapshots as a single
   * `SnapshotBatchPushMessage` before returning an RPC response or tearing down.
   */
  flushPendingSnapshots(): void {
    if (this.coalesceTimer !== null) {
      clearTimeout(this.coalesceTimer);
      this.coalesceTimer = null;
    }
    if (this.queuedOutboundSnapshots.size === 0) return;
    const snapshots = Array.from(this.queuedOutboundSnapshots.values());
    this.queuedOutboundSnapshots.clear();
    this.emit({ type: "snapshot_batch", snapshots });
  }

  private getOrCreateCursor(domain: SnapshotDomain, sessionKey?: string): DomainCursor {
    const key = cursorKey(domain, sessionKey);
    let cursor = this.cursors.get(key);
    if (!cursor) {
      cursor = {
        handleId: 0,
        hasPublishedRustEnvelope: false,
        rustGeneration: 0n,
        rustRevision: 0n,
        overlaySeq: 0,
      };
      this.cursors.set(key, cursor);
    }
    return cursor;
  }

  private allocateHandleId(domain: SnapshotDomain, sessionKey?: string): number {
    this.nextHandleId += 1;
    const handleId = this.nextHandleId;
    this.cursors.set(cursorKey(domain, sessionKey), {
      handleId,
      hasPublishedRustEnvelope: false,
      rustGeneration: 0n,
      rustRevision: 0n,
      overlaySeq: 0,
    });
    return handleId;
  }

  private isActivePump(entry: ActiveSessionPump): boolean {
    switch (entry.domain) {
      case "connection":
        return this.connectionPump === entry;
      case "workspace":
        return this.workspacePump === entry;
      case "view":
        return entry.sessionKey !== undefined && this.viewPumps.get(entry.sessionKey) === entry;
      case "mediaStage":
        return (
          entry.sessionKey !== undefined && this.mediaStagePumps.get(entry.sessionKey) === entry
        );
      case "inspector":
        return (
          entry.sessionKey !== undefined && this.inspectorPumps.get(entry.sessionKey) === entry
        );
      case "actions":
        return this.actionCenterPump === entry;
      case "editor":
        return this.viewEditorPump === entry;
      case "activity":
        return this.activityPump === entry;
      case "subscriptions":
        return this.subscriptionsPump === entry;
      case "routes":
        return this.routesPump === entry;
      case "thumbnails":
        return this.thumbnailsPump === entry;
    }
  }

  /**
   * Handle a single RPC request from the main thread and post a typed response.
   */
  async handleRequest(request: WorkerRequest): Promise<void> {
    if (request.method === "close") {
      try {
        const report = await this.close();
        this.flushPendingSnapshots();
        this.emit({ type: "response", id: request.id, ok: true, result: report });
      } catch (error) {
        this.flushPendingSnapshots();
        this.emit({ type: "response", id: request.id, ok: false, error: classifyError(error) });
      }
      return;
    }

    if (
      request.method === "settle_media_stage_work" &&
      this.pendingMediaHostAcks.has(`${request.paneId}:${request.taskId}`)
    ) {
      try {
        const result = await this.settleMediaStageWork(
          request.paneId,
          request.taskId,
          request.reply,
        );
        this.flushPendingSnapshots();
        this.emit({ type: "response", id: request.id, ok: true, result });
      } catch (error) {
        this.flushPendingSnapshots();
        this.emit({ type: "response", id: request.id, ok: false, error: classifyError(error) });
      }
      return;
    }

    if (this.closed) {
      this.emit({
        type: "response",
        id: request.id,
        ok: false,
        error: {
          code: "closed",
          message: "Web Worker runtime is closed and cannot be resurrected",
        },
      });
      return;
    }

    const receipt: DispatchReceipt = { decisionJson: null };
    const operation = this.dispatchRequest(request, receipt);
    // Connect and disconnect invalidate their previous route synchronously.
    const requestEpoch = this.connectEpoch;
    try {
      const value = await operation;
      if (
        "intent" in request &&
        request.method !== "dispatch_connection" &&
        requestEpoch !== this.connectEpoch
      ) {
        throw { code: "cancelled", message: "Dispatch owner changed" } satisfies UiError;
      }
      // Snapshot pushes are ordered before acknowledgements on this port.
      // Acknowledge row-backed dispatches without sending the same rows twice.
      const result =
        request.method === "dispatch_view" ||
        request.method === "dispatch_activity" ||
        request.method === "open_view" ||
        request.method === "open_batch_view" ||
        request.method === "set_viewport_anchor" ||
        request.method === "reload_view_definition"
          ? null
          : value;
      this.flushPendingSnapshots();
      this.emit({ type: "response", id: request.id, ok: true, result, ...receipt });
    } catch (error) {
      const uiError = classifyError(error);
      if (isAuthRevocationError(error, uiError) && requestEpoch === this.connectEpoch) {
        await this.applyRevocation("unauthorized", uiError);
      }
      this.flushPendingSnapshots();
      this.emit({ type: "response", id: request.id, ok: false, error: uiError });
    }
  }

  private async dispatchRequest(
    request: Exclude<WorkerRequest, { method: "close" }>,
    receipt: DispatchReceipt,
  ): Promise<unknown> {
    if (import.meta.env.MODE === "ui-smoke") {
      if (request.method === "ui_smoke_seed") {
        if (this.library || !this.backend.seedSmoke || !/^ui-smoke-[a-zA-Z0-9_-]+$/.test(request.workspaceId)) {
          throw new Error("Expected an isolated preparation Worker");
        }
        return JSON.parse(await this.backend.seedSmoke(request.workspaceId));
      }
      if (request.method === "ui_smoke_facts") {
        const coord = this.coordinatorHandle;
        if (request.workspaceId !== this.activeWorkspaceId || !this.library?.uiSmokeObserveJson ||
            !coord?.workspaceSnapshotJson || !coord.viewSnapshotJson || !coord.actionCenterSnapshotJson) {
          throw new Error("No active smoke coordinator for this workspace");
        }
        const ws = JSON.parse(coord.workspaceSnapshotJson()) as WorkspaceSnapshot;
        const tab = ws.tabs[ws.active_tab_id];
        const pane = tab && collectWorkspacePanes(tab.root).find(p => p.pane_id === ws.focused_pane_id);
        if (ws.workspace_id !== request.workspaceId || ws.active_fixed_entry || pane?.kind.kind !== "view") {
          throw new Error("No focused view in the requested workspace");
        }
        const id = pane.pane_id;
        return JSON.parse(this.library.uiSmokeObserveJson(
          coord.viewSnapshotJson(id),
          this.inspectorPumps.has(id) ? coord.inspectorSnapshotJson!(id) : "null",
          coord.actionCenterSnapshotJson(),
        ));
      }
      if (request.method === "connect") {
        const config = request.config;
        if (config.mode !== "opfs_local" || config.create !== false ||
            config.storageKey !== config.workspaceId || !/^ui-smoke-[a-zA-Z0-9_-]+$/.test(config.workspaceId)) {
          throw new Error("Smoke runs may only open an existing isolated OPFS library");
        }
      }
    }
    switch (request.method) {
      case "connect":
        return this.connect(request.config);
      case "disconnect":
        return this.disconnect(request.reason, request.message);
      case "reset_rows": {
        const domain = request.domain;
        const sessionKey =
          domain === "view" ? (request.sessionKey ?? this.primaryViewSessionId ?? undefined) : undefined;
        const cursor = this.getOrCreateCursor(domain, sessionKey);
        if (cursor.handleId === request.handleId) {
          const snapshot =
            domain === "view" && sessionKey
              ? (this.viewSnapshots.get(sessionKey) ?? this.snapshots.view)
              : this.snapshots[domain];
          const isPrimary = domain === "view" && sessionKey === this.primaryViewSessionId;
          this.flushPendingSnapshots();
          this.emit({
            type: "snapshot",
            domain,
            ...(sessionKey !== undefined ? { sessionKey } : {}),
            ...(isPrimary ? { isPrimary: true } : {}),
            handleId: cursor.handleId,
            sessionInstanceId: cursor.handleId,
            generation: toSafeWireNumber(cursor.rustGeneration),
            revision: toSafeWireNumber(cursor.rustRevision),
            rustGeneration: String(cursor.rustGeneration),
            rustRevision: String(cursor.rustRevision),
            overlaySeq: cursor.overlaySeq,
            snapshot,
          });
        }
        return null;
      }
      case "dispatch_workspace":
        return this.dispatchWorkspace(request.intent, receipt);
      case "compute_workspace_layout":
        return this.computeWorkspaceLayout(request.bounds, request.chrome ?? undefined);
      case "open_view":
        return this.openView(
          request.sessionId,
          request.viewId,
          request.spec ?? null,
          request.context ?? null,
        );
      case "open_batch_view":
        return this.openBatchView(request.sessionId, request.batchContext);
      case "close_view":
        return this.closeViewSession(request.sessionId);
      case "list_views":
        return this.listViews();
      case "open_view_editor":
        return this.openViewEditor(request.existingViewId);
      case "reconcile_pending_save_as":
        return this.reconcilePendingSaveAs();
      case "close_view_editor":
        return this.closeViewEditor();
      case "dispatch_view":
        return this.dispatchView(request.sessionId, request.intent, receipt);
      case "set_viewport_anchor":
        return this.setViewportAnchor(request.sessionId, request.anchor);
      case "reload_view_definition":
        return this.reloadViewDefinition(request.sessionId, request.viewId);
      case "dispatch_view_row_action":
        return this.dispatchViewRowAction(
          request.sessionId,
          request.rowId,
          request.actionKey,
          request.commandId,
          request.payloadJson ?? null,
          request.target,
        );
      case "open_media_stage":
        return this.openMediaStage(request.paneId, request.tabId ?? null);
      case "dispatch_media_stage":
        return this.dispatchMediaStage(request.paneId, request.intent, receipt);
      case "open_media_sequence_from_view":
        return this.openMediaSequenceFromView(
          request.paneId,
          request.sessionId,
          request.rowId,
          request.memberIndex ?? null,
        );
      case "close_media_stage":
        return this.closeMediaStage(request.paneId);
      case "settle_media_stage_work":
        return this.settleMediaStageWork(request.paneId, request.taskId, request.reply);
      case "read_media_stage_chunk":
        return this.readMediaStageChunk(
          request.paneId,
          request.mediaGeneration,
          request.offset,
          request.length,
        );
      case "load_media_stage_asset":
        return this.loadMediaStageAsset(
          request.paneId,
          request.mediaGeneration,
          request.maxBytes,
        );
      case "dispatch_inspector":
        return this.dispatchInspector(request.paneId, request.intent, receipt);
      case "close_inspector":
        return this.closeInspectorPane(request.paneId);
      case "dispatch_action":
        return this.dispatchAction(request.intent, receipt);
      case "lookup_work_rating_context":
        return this.lookupWorkRatingContext(request.workId);
      case "open_media_from_view":
        return this.openMediaFromView(request.tabId, request.viewPaneId, request.target);
      case "reconcile_panes":
        return this.reconcilePanes();
      case "report_pane_thumbnail_range":
        return this.reportPaneThumbnailRange(
          request.paneId,
          request.visibleStart,
          request.visibleEnd,
          request.prefetchPad ?? 8,
          request.derivationKind ?? "image_preview",
          request.pixelTier ?? "small",
        );
      case "load_list_column_preferences":
        return this.loadListColumnPreferences(request.viewKey);
      case "save_list_column_preferences":
        return this.saveListColumnPreferences(request.viewKey, request.prefs);
      case "list_pending_ordinary_commands":
        return this.activeWorkspaceId ? this.commandJournal.loadWorkspace(this.activeWorkspaceId) : [];
      case "find_pending_save_as_by_command_id":
        return this.findPendingSaveAsByCommandId(request.commandId);
      case "dispatch_editor":
        return this.dispatchEditor(request.intent, receipt);
      case "dispatch_activity":
        return this.dispatchActivity(request.intent, receipt);
      case "dispatch_subscriptions":
        return this.dispatchSubscriptions(request.intent, receipt);
      case "dispatch_routes":
        return this.dispatchRoutes(request.intent, receipt);
      case "dispatch_thumbnails":
        return this.dispatchThumbnails(request.intent);
      case "dispatch_connection":
        return this.dispatchConnection(request.intent, receipt);
      case "open_media_target":
        return this.openMediaTarget(request.target);
      case "close_media_target":
        return this.closeMediaTarget();
    }
  }

  private currentCapabilities() {
    return resolveWebCapabilities({
      mode: this.meta.mode,
      connection: this.snapshots.connection,
      hasPairedRemote: this.meta.hasPairedRemote,
      remoteWritable: this.meta.remoteWritable,
      remoteManagementAuthorized: this.meta.remoteManagementAuthorized,
      opfsSupported: this.meta.opfsSupported,
      opfsUnavailableReason: this.meta.opfsUnavailableReason,
      activityBackendAvailable: this.meta.activityBackendAvailable,
      hasPlaybackBridge: this.meta.hasPlaybackBridge,
    });
  }

  private publishMeta(next: WebRuntimeSessionMeta): void {
    this.meta = next;
    this.emit({ type: "meta", meta: next });
  }

  private publishSyntheticReset<K extends SnapshotDomain>(
    domain: K,
    snapshot: WorkerSnapshotMap[K],
    sessionKey?: string,
    isPrimary?: boolean,
  ): void {
    const handleId = this.allocateHandleId(domain, sessionKey);
    if (domain === "view" && sessionKey) {
      this.viewSnapshots.set(sessionKey, snapshot as ViewSessionSnapshot);
      if (isPrimary) {
        this.snapshots = { ...this.snapshots, view: snapshot as ViewSessionSnapshot };
      }
    } else if (domain === "mediaStage" && sessionKey) {
      this.mediaStageSnapshots.set(sessionKey, snapshot as MediaStageSnapshot);
    } else if (domain === "inspector" && sessionKey) {
      this.inspectorSnapshots.set(sessionKey, snapshot as InspectorSnapshot);
      if (isPrimary) {
        this.snapshots = { ...this.snapshots, inspector: snapshot as InspectorSnapshot };
      }
    } else {
      this.snapshots = { ...this.snapshots, [domain]: snapshot };
    }

    // Resets publish immediately (never stale behind coalesced frames).
    this.flushPendingSnapshots();
    this.emit({
      type: "snapshot",
      domain,
      ...(sessionKey !== undefined ? { sessionKey } : {}),
      ...(isPrimary !== undefined ? { isPrimary } : {}),
      handleId,
      sessionInstanceId: handleId,
      generation: 0,
      revision: 0,
      rustGeneration: "0",
      rustRevision: "0",
      overlaySeq: 0,
      snapshot,
    });
  }

  private publishLocalOverlay<K extends SnapshotDomain>(
    domain: K,
    snapshot: WorkerSnapshotMap[K],
    sessionKey?: string,
    isPrimary?: boolean,
  ): void {
    const cursor = this.getOrCreateCursor(domain, sessionKey);
    cursor.overlaySeq += 1;
    if (domain === "view" && sessionKey) {
      this.viewSnapshots.set(sessionKey, snapshot as ViewSessionSnapshot);
      if (isPrimary) {
        this.snapshots = { ...this.snapshots, view: snapshot as ViewSessionSnapshot };
      }
    } else if (domain === "mediaStage" && sessionKey) {
      this.mediaStageSnapshots.set(sessionKey, snapshot as MediaStageSnapshot);
    } else if (domain === "inspector" && sessionKey) {
      this.inspectorSnapshots.set(sessionKey, snapshot as InspectorSnapshot);
      if (isPrimary) {
        this.snapshots = { ...this.snapshots, inspector: snapshot as InspectorSnapshot };
      }
    } else {
      this.snapshots = { ...this.snapshots, [domain]: snapshot };
    }
    this.enqueueSnapshotEmit({
      type: "snapshot",
      domain,
      ...(sessionKey !== undefined ? { sessionKey } : {}),
      ...(isPrimary !== undefined ? { isPrimary } : {}),
      handleId: cursor.handleId,
      sessionInstanceId: cursor.handleId,
      generation: toSafeWireNumber(cursor.rustGeneration),
      revision: toSafeWireNumber(cursor.rustRevision),
      rustGeneration: cursor.rustGeneration.toString(10),
      rustRevision: cursor.rustRevision.toString(10),
      overlaySeq: cursor.overlaySeq,
      snapshot,
    });
  }

  private projectDomainSnapshot<K extends SnapshotDomain>(
    domain: K,
    raw: WorkerSnapshotMap[K],
  ): WorkerSnapshotMap[K] {
    if (domain === "connection") {
      let conn = sanitizeConnectionSyncCommits(raw as ConnectionSnapshot);
      const pendingIds = Array.from(this.restoredUnresolved.keys());
      if (pendingIds.length > 0) {
        const mergedIds = Array.from(new Set([...conn.reconciling_commands, ...pendingIds]));
        conn = { ...conn, reconciling_commands: mergedIds };
      }
      if (conn.phase === "connected" && !conn.closed) {
        if (this.meta.mode === "opfs_local") {
          return {
            ...conn,
            capabilities: {
              ...conn.capabilities,
              local_library: this.meta.opfsSupported && conn.capabilities.local_library,
              local_management: false,
              remote_management: false,
              remote_media: this.meta.hasPairedRemote && conn.capabilities.remote_media,
            },
          } as WorkerSnapshotMap[K];
        }
        if (this.meta.mode === "https_remote") {
          return {
            ...conn,
            capabilities: {
              ...conn.capabilities,
              local_library: false,
              local_management: false,
              remote_media: conn.capabilities.remote_media,
              remote_management:
                this.meta.remoteManagementAuthorized && conn.capabilities.remote_management,
            },
          } as WorkerSnapshotMap[K];
        }
      }
      return conn as WorkerSnapshotMap[K];
    }

    if (domain === "actions") {
      const snap = raw as ActionCenterSnapshot;
      if (this.restoredUnresolved.size === 0) return snap as WorkerSnapshotMap[K];
      const commands: Record<string, ActionRecord> = { ...snap.commands };
      const activeByEntity: Record<string, string> = { ...snap.active_by_entity };
      let addedUnresolved = 0;

      for (const [cmdId, entry] of this.restoredUnresolved.entries()) {
        const existing = commands[cmdId];
        if (existing && matchesCommand(entry, existing)) continue;
        commands[cmdId] = persistedEntryToActionRecord(entry);
        if (!activeByEntity[entry.target_entity_id]) {
          activeByEntity[entry.target_entity_id] = cmdId;
        }
        addedUnresolved += 1;
      }

      if (addedUnresolved === 0) return snap as WorkerSnapshotMap[K];
      return {
        ...snap,
        commands,
        active_by_entity: activeByEntity,
        unresolved_count: Math.max(snap.unresolved_count, snap.unresolved_count + addedUnresolved),
      } as WorkerSnapshotMap[K];
    }

    const matrix = this.currentCapabilities();
    if (domain === "view") {
      return applyWebViewCapabilityGating(
        raw as ViewSessionSnapshot,
        matrix,
      ) as WorkerSnapshotMap[K];
    }

    if (domain === "editor" && raw !== null) {
      const editor = raw as ViewEditorSnapshot;
      return applyWebEditorCapabilityGating(
        { ...editor, draft: normalizeViewSpec(editor.draft) },
        matrix,
      ) as WorkerSnapshotMap[K];
    }

    return raw;
  }

  private buildHonestMediaTimeoutReply(
    workKind: string,
    generation: number,
  ): Readonly<Record<string, unknown>> {
    const timeoutError: UiError = {
      code: "deadline_exceeded",
      message: `Main-thread media host did not acknowledge ${workKind} before timeout`,
      retryable: false,
    };
    if (workKind === "retire_native_media") {
      return { kind: "native_media_retired", generation, error: timeoutError };
    }
    if (workKind === "stop_audio") {
      return { kind: "audio_stopped", error: timeoutError };
    }
    if (workKind === "release_surfaces") {
      return { kind: "surfaces_released", error: timeoutError };
    }
    return { kind: "backend_closed", acknowledged: false, error: timeoutError };
  }

  /**
   * Emit a real `mediaStage` host-work fact to the browser main thread and AWAIT
   * genuine `settle_media_stage_work` acknowledgement (with a bounded safety timeout).
   * If main thread fails to acknowledge before timeout, returns an honest unacknowledged
   * error reply — NEVER fabricating `{ acknowledged: true }`!
   */
  private requestMainThreadMediaAck(
    paneId: string,
    taskId: string,
    workKind: "retire_native_media" | "stop_audio" | "release_surfaces" | "await_backend_close",
    generation: number,
  ): Promise<Readonly<Record<string, unknown>>> {
    const ackKey = `${paneId}:${taskId}`;
    const existing = this.pendingMediaHostAcks.get(ackKey);
    if (existing) {
      return new Promise((resolve) => {
        const prevResolve = existing.resolve;
        (existing as { resolve: (r: Readonly<Record<string, unknown>>) => void }).resolve = (r) => {
          prevResolve(r);
          resolve(r);
        };
      });
    }

    return new Promise((resolve) => {
      const timer = setTimeout(() => {
        const pending = this.pendingMediaHostAcks.get(ackKey);
        if (!pending) return;
        this.pendingMediaHostAcks.delete(ackKey);
        pending.resolve(this.buildHonestMediaTimeoutReply(workKind, generation));
      }, this.mediaHostAckTimeoutMs);

      this.pendingMediaHostAcks.set(ackKey, {
        paneId,
        taskId,
        workKind,
        generation,
        resolve,
        timer,
      });

      this.emit({
        type: "fact",
        domain: "mediaStage",
        sessionKey: paneId,
        kind: workKind,
        payload: {
          paneId,
          taskId,
          ...(workKind === "retire_native_media" ? { generation } : {}),
        },
      });
    });
  }

  private settleMediaStageDirectives(
    paneId: string,
    pump: ActiveSessionPump<WorkerMediaStageSessionHandle>,
    directives: readonly MediaStagePendingWorkDirective[],
  ): void {
    if (directives.length === 0 || typeof pump.handle.completeWorkJson !== "function") return;
    let settled = this.settledMediaTaskIds.get(paneId);
    if (!settled) {
      settled = new Set<string>();
      this.settledMediaTaskIds.set(paneId, settled);
    }

    for (const directive of directives) {
      const tKey = String(directive.task_id);
      if (settled.has(tKey)) continue;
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
        work.kind === "retire_native_media" && typeof work.generation === "number"
          ? work.generation
          : 0;
      settled.add(tKey);
      const workKind = work.kind;

      const workPromise = (async () => {
        const reply = await this.requestMainThreadMediaAck(paneId, tKey, workKind, gen);
        if (typeof pump.handle.completeWorkJson !== "function") return;
        try {
          const env = await settleHostWorkDirective(pump.handle, directive, JSON.stringify(reply));
          if (env && !pump.cancelling && this.isActivePump(pump)) {
            this.tryPublishRustEnvelope("mediaStage", env, pump);
          }
        } catch {
          // Session may have already closed cleanly.
        }
      })();
      this.trackTeardown(workPromise);
    }
  }

  /**
   * Consume host-owned `TroveUiThumbnails` pending work (`decode_thumbnail`,
   * `release_lease`, `evict_cache_entry`), streaming bounded bytes from Rust
   * media handles and settling every directive via `completeWorkJson`.
   */
  private handleThumbnailsPendingWork(
    pump: ActiveSessionPump<WorkerThumbnailsSessionHandle>,
    directives: readonly ThumbnailPendingWorkDirective[],
  ): void {
    if (directives.length === 0 || typeof pump.handle.completeWorkJson !== "function") return;
    const app = this.app;
    const myConnectEpoch = this.connectEpoch;

    for (const directive of directives) {
      const tKey = `${pump.handleId}:${String(directive.task_id)}`;
      if (this.handledThumbnailTaskIds.has(tKey)) continue;
      this.handledThumbnailTaskIds.add(tKey);

      const work = directive.work;

      const workPromise = (async () => {
        if (this.closed || this.connectEpoch !== myConnectEpoch || !this.isActivePump(pump)) {
          return;
        }
        try {
          if (work.kind === "release_lease") {
            this.emit({
              type: "thumbnail_asset",
              action: "release",
              key: work.key,
              leaseId: work.lease_id,
            });
            const env = await settleHostWorkDirective(
              pump.handle,
              directive,
              JSON.stringify({ kind: "lease_released", lease_id: work.lease_id }),
            );
            // P0-1: NEVER cross-acknowledge a standalone handle's UiTaskRef on coordinatorHandle!
            if (pump.isCoordinatorFacade && directive.session_id !== undefined) {
              const ackBatch = getRustFfiMethod(this.coordinatorHandle, "acknowledge_thumbnail_batch");
              ackBatch?.([
                { sessionId: directive.session_id, generation: BigInt(directive.generation ?? 0), taskId: BigInt(directive.task_id) },
              ]);
            }
            if (env && !this.closed && this.isActivePump(pump)) {
              this.tryPublishRustEnvelope("thumbnails", env, pump);
            }
            return;
          }

          if (work.kind === "evict_cache_entry") {
            this.emit({
              type: "thumbnail_asset",
              action: "evict",
              key: work.key,
            });
            const env = await settleHostWorkDirective(
              pump.handle,
              directive,
              JSON.stringify({ kind: "cache_evicted", key: work.key }),
            );
            if (pump.isCoordinatorFacade && directive.session_id !== undefined) {
              const ackBatch = getRustFfiMethod(this.coordinatorHandle, "acknowledge_thumbnail_batch");
              ackBatch?.([
                { sessionId: directive.session_id, generation: BigInt(directive.generation ?? 0), taskId: BigInt(directive.task_id) },
              ]);
            }
            if (env && !this.closed && this.isActivePump(pump)) {
              this.tryPublishRustEnvelope("thumbnails", env, pump);
            }
            return;
          }

          if (work.kind === "decode_thumbnail") {
            const req = work.request;
            const maxThumbBytes = 2 * 1024 * 1024;
            let bytes: Uint8Array | null = null;
            let mimeType =
              req.key.derivation_kind === "video_poster" ? "image/jpeg" : "image/png";

            if (app && typeof app.openMediaTarget === "function") {
              const rawMedia = (await app.openMediaTarget({
                itemId: req.file_id,
                entryId: req.file_id,
                displayName: req.file_id,
                expectedHash: req.key.file_hash,
                expectedSize: BigInt(Math.max(0, req.expected_size)),
                mediaType: mimeType,
              })) as WorkerLibraryMediaHandle;

              try {
                const info = rawMedia?.info?.();
                if (info?.mediaType) {
                  mimeType = info.mediaType;
                }
                const session = rawMedia?.media?.();
                if (session) {
                  const totalSize = Math.min(
                    maxThumbBytes,
                    Number(info?.size ?? req.expected_size ?? 0),
                  );
                  bytes = await this.readBoundedMediaSessionBytes(
                    session,
                    totalSize,
                    "Prefetch",
                  );
                }
              } finally {
                try {
                  rawMedia?.beginClose?.();
                } catch {
                  // Ignore beginClose errors on temporary thumbnail media handle
                }
                await rawMedia?.close?.().catch(() => {});
                this.backend.releaseReference?.(rawMedia);
              }
            }

            if (this.closed || this.connectEpoch !== myConnectEpoch || !this.isActivePump(pump)) {
              return;
            }

            if (!bytes || bytes.byteLength === 0) {
              const env = await settleHostWorkDirective(
                pump.handle,
                directive,
                JSON.stringify({
                  kind: "decode_failed",
                  key: req.key,
                  generation: work.generation,
                  error: {
                    code: "unavailable",
                    message: "Thumbnail source bytes unavailable",
                    retryable: true,
                  },
                }),
              );
              if (env && !this.closed && this.isActivePump(pump)) {
                this.tryPublishRustEnvelope("thumbnails", env, pump);
              }
              return;
            }

            const leaseId = `web-thumb-${++this.thumbnailLeaseSeq}`;
            this.emit({
              type: "thumbnail_asset",
              action: "ready",
              key: req.key,
              leaseId,
              mimeType,
              bytes,
            });

            const env = await settleHostWorkDirective(
              pump.handle,
              directive,
              JSON.stringify({
                kind: "decoded",
                key: req.key,
                generation: work.generation,
                lease_id: leaseId,
                decoded_bytes: bytes.byteLength,
                cache_bytes: bytes.byteLength,
              }),
            );
            if (env && !this.closed && this.isActivePump(pump)) {
              this.tryPublishRustEnvelope("thumbnails", env, pump);
            }
          }
        } catch {
          if (this.closed || !this.isActivePump(pump)) return;
          if (work.kind === "decode_thumbnail") {
            await settleHostWorkDirective(
              pump.handle,
              directive,
              JSON.stringify({
                kind: "decode_failed",
                key: work.request.key,
                generation: work.generation,
                error: {
                  code: "unavailable",
                  message: "Thumbnail decode failed",
                  retryable: true,
                },
              }),
            )
              .then((env) => {
                if (env && !this.closed && this.isActivePump(pump)) {
                  this.tryPublishRustEnvelope("thumbnails", env, pump);
                }
              })
              .catch(() => {});
          }
        }
      })();
      this.trackTeardown(workPromise);
    }
  }

  /**
   * Read bounded bytes from a `TroveMediaSession` honoring Rust's
   * `snapshot().generation`, `reserveResource("Compressed")`, `readAt(...)`,
   * `copyInto(...)`, `lease.finish()`, and deterministic `releaseReference`.
   */
  private async readBoundedMediaSessionBytes(
    session: WorkerMediaSessionHandle,
    maxBytes: number,
    priority: "Visible" | "Prefetch",
  ): Promise<Uint8Array> {
    if (maxBytes <= 0) return new Uint8Array(0);
    const snap = session.snapshot();
    const generation =
      typeof snap.generation === "bigint" ? snap.generation : BigInt(snap.generation);
    const chunkLimit = 256 * 1024;
    const chunks: Uint8Array[] = [];
    let total = 0;

    while (total < maxBytes) {
      if (this.closed) {
        throw new HostCapabilityError("cancelled", "Worker closed during media byte read");
      }
      const reqLen = Math.min(chunkLimit, maxBytes - total);
      let lease: WorkerMediaLeaseHandle | null = null;
      let task: WorkerMediaReadTaskHandle | null = null;
      let buffer: WorkerMediaBufferHandle | null = null;
      try {
        if (typeof session.reserveResource === "function") {
          lease = session.reserveResource(generation, "Compressed", BigInt(reqLen), priority);
        }
        task = session.readAt(generation, BigInt(total), reqLen, priority);
        buffer = await task.wait();
        const actualLen = buffer.length();
        if (actualLen <= 0) break;
        const copy = new Uint8Array(actualLen);
        buffer.copyInto(copy);
        chunks.push(copy);
        total += actualLen;
        if (actualLen < reqLen) break;
      } finally {
        if (buffer) this.backend.releaseReference?.(buffer);
        if (task) this.backend.releaseReference?.(task);
        if (lease) {
          try {
            lease.finish();
          } catch {
            // Ignore finish failure
          }
          this.backend.releaseReference?.(lease);
        }
      }
    }

    const out = new Uint8Array(total);
    let offset = 0;
    for (const chunk of chunks) {
      out.set(chunk, offset);
      offset += chunk.byteLength;
    }
    return out;
  }

  private tryPublishRustEnvelope<K extends SnapshotDomain>(
    domain: K,
    envelope: WorkerSnapshotEnvelope,
    pump: ActiveSessionPump,
    decoded?: WorkerSnapshotMap["view" | "activity"],
    edits?: DisplayPatch | null,
  ): boolean {
    if (this.closed || pump.cancelling || !this.isActivePump(pump)) {
      return false;
    }
    const sessionKey = pump.sessionKey;
    const cursor = this.getOrCreateCursor(domain, sessionKey);
    if (cursor.handleId !== pump.handleId) {
      return false;
    }

    const rustGen = toBigIntVersion(envelope.generation);
    const rustRev = toBigIntVersion(envelope.revision);

    if (cursor.hasPublishedRustEnvelope) {
      if (rustGen < cursor.rustGeneration) {
        return false;
      }
      if (rustGen === cursor.rustGeneration && rustRev <= cursor.rustRevision) {
        return false;
      }
    }

    let parsed: WorkerSnapshotMap[K];
    let activityPendingWork: readonly PendingActivityWorkDirective[] | null = null;
    let mediaPendingWork: readonly MediaStagePendingWorkDirective[] | null = null;
    let thumbnailPendingWork: readonly ThumbnailPendingWorkDirective[] | null = null;
    let subscriptionsHasQueuedWork = false;
    let routesHasQueuedWork = false;

    if (domain === "activity") {
      const matrix = this.currentCapabilities();
      const projectedActivity = parseAndProjectRustActivitySnapshot(
        (decoded as ActivitySnapshot | undefined) ?? envelope.json,
        {
          canControlJobs: matrix.jobControls.allowed,
          ...(this.activityExecutor
            ? {
                getAuthoritativeJobCapabilities: (runCommandId) =>
                  this.activityExecutor?.getAuthoritativeJobCapabilities(runCommandId) ?? null,
              }
            : {}),
        },
      );
      parsed = projectedActivity.snapshot as WorkerSnapshotMap[K];
      activityPendingWork = projectedActivity.pendingWork;
    } else if (domain === "subscriptions") {
      const projectedSubs = parseAndSanitizeSubscriptionsSnapshot(envelope.json);
      parsed = projectedSubs.snapshot as WorkerSnapshotMap[K];
      subscriptionsHasQueuedWork = projectedSubs.hasQueuedWork;
    } else if (domain === "routes") {
      const projectedRoutes = parseAndSanitizeRoutesSnapshot(envelope.json);
      parsed = projectedRoutes.snapshot as WorkerSnapshotMap[K];
      routesHasQueuedWork = projectedRoutes.hasQueuedWork;
    } else if (domain === "mediaStage") {
      const extracted = parseMediaStageSnapshotAndWork(envelope.json);
      parsed = extracted.snapshot as WorkerSnapshotMap[K];
      mediaPendingWork = extracted.pendingWork;
      if (
        mediaPendingWork.length === 0 &&
        "pendingWorkJson" in pump.handle &&
        typeof (pump.handle as WorkerMediaStageSessionHandle).pendingWorkJson === "function"
      ) {
        try {
          const fromMethod = JSON.parse(
            (pump.handle as WorkerMediaStageSessionHandle).pendingWorkJson!(),
          ) as MediaStagePendingWorkDirective[];
          if (Array.isArray(fromMethod) && fromMethod.length > 0) {
            mediaPendingWork = fromMethod;
          }
        } catch {
          // Ignore pendingWorkJson errors during teardown
        }
      }
    } else if (domain === "thumbnails") {
      const rawObj = JSON.parse(envelope.json) as Record<string, unknown>;
      const embeddedPending = Array.isArray(rawObj.pending_work)
        ? (rawObj.pending_work as ThumbnailPendingWorkDirective[])
        : [];
      const { pending_work: _tpw, ...cleanThumb } = rawObj;
      parsed = cleanThumb as unknown as WorkerSnapshotMap[K];
      thumbnailPendingWork = embeddedPending;
      if (
        thumbnailPendingWork.length === 0 &&
        "pendingWorkJson" in pump.handle &&
        typeof (pump.handle as WorkerThumbnailsSessionHandle).pendingWorkJson === "function"
      ) {
        try {
          const fromMethod = JSON.parse(
            (pump.handle as WorkerThumbnailsSessionHandle).pendingWorkJson!(),
          ) as ThumbnailPendingWorkDirective[];
          if (Array.isArray(fromMethod) && fromMethod.length > 0) {
            thumbnailPendingWork = fromMethod;
          }
        } catch {
          // Ignore pendingWorkJson errors during teardown
        }
      }
    } else {
      parsed = ((decoded as WorkerSnapshotMap[K] | undefined) ??
        JSON.parse(envelope.json)) as WorkerSnapshotMap[K];
    }

    const revocationError = extractRevocationErrorFromSnapshot(domain, parsed);
    if (revocationError !== null) {
      this.scheduleRevocation("unauthorized", revocationError);
      return false;
    }

    let settledRestoredAny = false;
    if (domain === "actions" && this.activeWorkspaceId) {
      const actionSnap = parsed as ActionCenterSnapshot;
      for (const rec of Object.values(actionSnap.commands)) {
        if (rec.status.status === "succeeded" || rec.status.status === "failed") {
          const entry = this.restoredUnresolved.get(rec.command_id);
          if (entry && matchesCommand(entry, rec)) {
            this.restoredUnresolved.delete(rec.command_id);
            settledRestoredAny = true;
          }
        }
      }
      void this.commandJournal.syncFromActionSnapshot(this.activeWorkspaceId, actionSnap);
    }

    const projected =
      domain === "activity" || domain === "subscriptions" || domain === "routes"
        ? parsed
        : this.projectDomainSnapshot(domain, parsed);

    if (
      domain === "connection" &&
      this.activityPump &&
      this.snapshots.connection.capabilities.remote_management &&
      (projected as ConnectionSnapshot).phase === "connected" &&
      !(projected as ConnectionSnapshot).capabilities.remote_management
    ) {
      this.scheduleRevocation("unauthorized", {
        code: "permission_denied",
        message: WEB_CAPABILITY_REASONS.REMOTE_MANAGEMENT_UNAUTHORIZED,
      });
      return false;
    }

    const prevRowSnapshot =
      domain === "view" && sessionKey
        ? (this.viewSnapshots.get(sessionKey) ?? this.snapshots.view)
        : domain === "view" || domain === "activity"
          ? this.snapshots[domain]
          : null;
    const display =
      edits &&
      prevRowSnapshot !== null &&
      (domain === "view" || domain === "activity") &&
      cursor.hasPublishedRustEnvelope &&
      cursor.rustGeneration === rustGen &&
      cursor.rustRevision === edits.base
        ? displayFrame(
            prevRowSnapshot as WorkerSnapshotMap["view" | "activity"],
            projected as WorkerSnapshotMap["view" | "activity"],
            edits,
          )
        : null;

    cursor.hasPublishedRustEnvelope = true;
    cursor.rustGeneration = rustGen;
    cursor.rustRevision = rustRev;
    cursor.overlaySeq = 0;

    const isPrimary =
      (domain === "view" && sessionKey === this.primaryViewSessionId) ||
      (domain === "inspector" && sessionKey === this.primaryInspectorPaneId);

    if (domain === "view" && sessionKey) {
      this.viewSnapshots.set(sessionKey, projected as ViewSessionSnapshot);
      if (isPrimary) {
        this.snapshots = { ...this.snapshots, view: projected as ViewSessionSnapshot };
      }
    } else if (domain === "mediaStage" && sessionKey) {
      this.mediaStageSnapshots.set(sessionKey, projected as MediaStageSnapshot);
    } else if (domain === "inspector" && sessionKey) {
      this.inspectorSnapshots.set(sessionKey, projected as InspectorSnapshot);
      if (isPrimary) {
        this.snapshots = { ...this.snapshots, inspector: projected as InspectorSnapshot };
      }
    } else {
      this.snapshots = { ...this.snapshots, [domain]: projected };
    }

    this.enqueueSnapshotEmit({
      type: "snapshot",
      domain,
      ...(sessionKey !== undefined ? { sessionKey } : {}),
      ...(isPrimary ? { isPrimary: true } : {}),
      handleId: pump.handleId,
      sessionInstanceId: pump.handleId,
      generation: toSafeWireNumber(rustGen),
      revision: toSafeWireNumber(rustRev),
      rustGeneration: rustGen.toString(10),
      rustRevision: rustRev.toString(10),
      overlaySeq: 0,
      ...(display ?? { snapshot: projected }),
    });

    if (pump.ledger) {
      void pump.ledger.flush().catch(() => {
        if (this.isActivePump(pump)) this.reportLedgerFailure();
      });
    }

    if (domain === "activity" && activityPendingWork !== null) {
      this.activityExecutor?.syncFromRustSnapshot(
        projected as ActivitySnapshot,
        activityPendingWork,
      );
      this.syncActivityToSiblings(projected as ActivitySnapshot);
    }

    if (domain === "subscriptions" && subscriptionsHasQueuedWork) {
      this.managementOpsExecutor?.pumpSubscriptionsWork();
    }

    if (domain === "routes" && routesHasQueuedWork) {
      this.managementOpsExecutor?.pumpRoutesWork();
    }

    if (domain === "mediaStage" && sessionKey && mediaPendingWork && mediaPendingWork.length > 0) {
      this.settleMediaStageDirectives(
        sessionKey,
        pump as ActiveSessionPump<WorkerMediaStageSessionHandle>,
        mediaPendingWork,
      );
    }

    if (domain === "thumbnails" && thumbnailPendingWork && thumbnailPendingWork.length > 0) {
      this.handleThumbnailsPendingWork(
        pump as ActiveSessionPump<WorkerThumbnailsSessionHandle>,
        thumbnailPendingWork,
      );
    }

    if (domain === "workspace") {
      this.handleWorkspacePendingWork(
        pump as ActiveSessionPump<WorkerWorkspaceSessionHandle>,
        parsed,
      );
      this.pruneOrphanedPaneSessions(projected as WorkspaceSnapshot);
      this.trackTeardown(this.persistWorkspaceState().catch(() => {}));
    }

    if (domain === "editor" && !pump.ledger && !this.saveAsLedgerRestoreFailed) {
      this.trackTeardown(this.persistOpaqueSaveAsLedger(false).catch(() => {}));
    }

    if (
      settledRestoredAny &&
      this.connectionPump &&
      this.snapshots.connection.phase === "connected"
    ) {
      const remaining = Array.from(this.restoredUnresolved.keys());
      this.publishLocalOverlay("connection", {
        ...this.snapshots.connection,
        reconciling_commands: remaining,
      });
    }

    return true;
  }

  private syncActivityToSiblings(activitySnap: ActivitySnapshot): void {
    // Sync badge to Rust workspace if active
    if (this.workspacePump && !this.workspacePump.cancelling) {
      const prevBadge = this.snapshots.workspace.fixed_bottom.find((e) => e.kind === "jobs")
        ?.jobs_badge;
      if (
        !prevBadge ||
        prevBadge.active_count !== activitySnap.badge.active_count ||
        prevBadge.has_error !== activitySnap.badge.has_error
      ) {
        void this.workspacePump.handle
          .dispatchJson(
            JSON.stringify({ kind: "update_jobs_badge", badge: activitySnap.badge }),
          )
          .catch(() => {});
      }
    }
  }

  private pruneOrphanedPaneSessions(workspace: WorkspaceSnapshot): void {
    // Coordinator owns pane retirement via `syncCoordinatorPanes()` (reconcile_panes_json).
    if (this.coordinatorHandle) return;
    const liveViewSessions = new Set<string>();
    const liveMediaPanes = new Set<string>();
    const liveViewPanes = new Set<string>();
    for (const tab of Object.values(workspace.tabs)) {
      for (const pane of collectWorkspacePanes(tab.root)) {
        if (pane.kind.kind === "view") {
          liveViewSessions.add(pane.kind.session_id);
          liveViewPanes.add(pane.pane_id);
        } else if (pane.kind.kind === "media") {
          liveMediaPanes.add(pane.pane_id);
        }
      }
    }

    for (const [sid, pump] of Array.from(this.viewPumps.entries())) {
      if (sid === this.primaryViewSessionId) continue;
      if (!liveViewSessions.has(sid)) {
        this.viewSlotTokens.set(sid, ++this.nextSlotToken);
        this.viewPumps.delete(sid);
        this.viewSnapshots.delete(sid);
        this.trackTeardown(this.stopSessionPump(pump, [], []));
      }
    }

    for (const [paneId, pump] of Array.from(this.mediaStagePumps.entries())) {
      if (!liveMediaPanes.has(paneId)) {
        this.mediaStageSlotTokens.set(paneId, ++this.nextSlotToken);
        this.mediaStagePumps.delete(paneId);
        this.mediaStageSnapshots.delete(paneId);
        this.settledMediaTaskIds.delete(paneId);
        this.trackTeardown(this.stopMediaStagePump(pump, [], []));
      }
    }

    for (const [paneId, pump] of Array.from(this.inspectorPumps.entries())) {
      if (paneId === this.primaryInspectorPaneId) continue;
      if (!liveViewPanes.has(paneId)) {
        this.inspectorPumps.delete(paneId);
        this.inspectorSnapshots.delete(paneId);
        this.trackTeardown(this.stopSessionPump(pump, [], []));
      }
    }
  }

  private async persistOpaqueSaveAsLedger(throwOnError = true): Promise<void> {
    if (this.ledger || this.saveAsLedgerRestoreFailed) {
      // SaveAsJournal owns atomic durable ledger commits; never overwrite via legacy opaque storage.
      return;
    }
    if (!this.app || !this.activeLibraryIdentityKey) return;
    if (typeof this.app.exportPendingSaveAsLedgerJson !== "function") return;
    try {
      const opaqueJson = this.app.exportPendingSaveAsLedgerJson();
      await this.opaqueLedgerStorage.save(this.activeLibraryIdentityKey, opaqueJson);
    } catch (error) {
      if (throwOnError) {
        throw new HostCapabilityError(
          "internal",
          "Failed to persist opaque PendingSaveAsLedger atomically",
        );
      }
    }
  }

  private async persistWorkspaceState(): Promise<void> {
    if (!this.workspacePump || !this.activeLibraryIdentityKey) return;
    if (typeof this.workspacePump.handle.persistJson !== "function") return;
    try {
      const persisted = this.workspacePump.handle.persistJson();
      if (typeof persisted === "string" && persisted.trim().length > 0) {
        await this.workspaceStateStorage.save(this.activeLibraryIdentityKey, persisted);
      }
    } catch {
      // Best-effort workspace layout persistence
    }
  }

  // A dispatch response is an acknowledgement, never a second row producer.
  // A slow reader may jump past the acknowledged revision via a full reset.
  private async waitForRows(
    pump: ActiveSessionPump,
    envelope: WorkerSnapshotEnvelope,
  ): Promise<void> {
    if (!pump.usesRowStream) {
      this.tryPublishRustEnvelope(pump.domain, envelope, pump);
      return;
    }
    const generation = toBigIntVersion(envelope.generation);
    const revision = toBigIntVersion(envelope.revision);
    while (!this.closed && !pump.cancelling && this.isActivePump(pump)) {
      const cursor = this.getOrCreateCursor(pump.domain, pump.sessionKey);
      if (cursor.handleId !== pump.handleId) break;
      if (
        cursor.hasPublishedRustEnvelope &&
        (cursor.rustGeneration > generation ||
          (cursor.rustGeneration === generation && cursor.rustRevision >= revision))
      ) {
        return;
      }
      if (pump.ended) break;
      await new Promise<void>((resolve) => pump.waiting.add(resolve));
    }
    throw {
      code: "cancelled",
      message: "Row subscription was replaced or closed",
    } satisfies UiError;
  }

  private startSessionPump<H extends WorkerSessionHandle>(
    domain: SnapshotDomain,
    name: string,
    handle: H,
    sessionKey?: string,
    isCoordinatorFacade = false,
  ): ActiveSessionPump<H> {
    const handleId = this.allocateHandleId(domain, sessionKey);
    const hasRowUpdates =
      (domain === "view" || domain === "activity") &&
      typeof (handle as Partial<RowSessionHandle>).rowUpdates === "function";
    const reader = hasRowUpdates
      ? new RowReader(domain as "view" | "activity", () => handle.snapshot())
      : null;
    const stream: WorkerAsyncStream<WorkerSnapshotEnvelope | RowFrame> = reader
      ? (handle as unknown as RowSessionHandle).rowUpdates()
      : handle.states();
    const entry: ActiveSessionPump<H> = {
      ledger: domain === "editor" ? this.ledger : null,
      usesRowStream: hasRowUpdates,
      isCoordinatorFacade,
      waiting: new Set(),
      ended: false,
      domain,
      ...(sessionKey !== undefined ? { sessionKey } : {}),
      name,
      handleId,
      handle,
      stream,
      cancelling: false,
      pump: Promise.resolve(),
    };

    entry.pump = (async () => {
      try {
        for await (const frame of stream) {
          if (entry.cancelling || this.closed || !this.isActivePump(entry)) break;
          if ("lists" in frame) {
            const update = reader!.read(frame);
            if (update) {
              this.tryPublishRustEnvelope(
                domain,
                update.envelope,
                entry,
                update.value,
                update.patch,
              );
            }
            for (const wake of entry.waiting) wake();
            entry.waiting.clear();
          } else {
            const published = this.tryPublishRustEnvelope(domain, frame, entry);
            if (published && domain === "workspace" && isCoordinatorFacade) {
              // Rust can spawn a split from MediaOpenReady without a host workspace dispatch.
              const ws = this.snapshots.workspace;
              const needsStage = Object.values(ws.tabs).some((tab) =>
                collectWorkspacePanes(tab.root).some(
                  (pane) => pane.kind.kind === "media" && !this.mediaStagePumps.has(pane.pane_id),
                ),
              );
              if (!ws.closed && needsStage) {
                try {
                  await this.syncCoordinatorPanes();
                } catch (error) {
                  // Keep the workspace stream live for the next snapshot on a transient failure.
                  if (isAuthRevocationError(error, classifyError(error))) throw error;
                }
              }
            }
            for (const wake of entry.waiting) wake();
            entry.waiting.clear();
          }
        }
      } catch (error) {
        if (entry.cancelling || this.closed || !this.isActivePump(entry)) return;
        if (this.backend.isCancelledError?.(error)) return;
        const uiError = classifyError(error);
        if (isAuthRevocationError(error, uiError)) {
          await this.applyRevocation("unauthorized", uiError);
        }
      } finally {
        entry.ended = true;
        for (const wake of entry.waiting) wake();
        entry.waiting.clear();
      }
    })();

    return entry;
  }

  private async finalizeStoppedPump(pump: ActiveSessionPump, errors: string[]): Promise<void> {
    try {
      await pump.stream.cancel?.();
    } catch (error) {
      if (!this.backend.isCancelledError?.(error)) errors.push(`${pump.name} stream cancel failed: ${String(error)}`);
    }
    try {
      await pump.pump;
    } catch (error) {
      if (!this.backend.isCancelledError?.(error)) errors.push(`${pump.name} pump drain failed: ${String(error)}`);
    }
    if (!pump.isCoordinatorFacade) {
      try {
        this.backend.releaseReference?.(pump.handle);
      } catch (error) {
        errors.push(`${pump.name} release failed: ${String(error)}`);
      }
    }
  }

  private async stopSessionPump(
    pump: ActiveSessionPump | null,
    errors: string[],
    drainedSessions: string[],
  ): Promise<void> {
    if (!pump) return;
    pump.cancelling = true;
    for (const wake of pump.waiting) wake();
    pump.waiting.clear();
    if (pump.ledger) await pump.ledger.flush().catch(() => errors.push("Save-As checkpoint drain failed"));
    if (!pump.isCoordinatorFacade) {
      try {
        const report = await pump.handle.close();
        if (pump.ledger) await pump.ledger.flush().catch(() => errors.push("Save-As ledger flush failed"));
        drainedSessions.push(pump.name);
        if (!report.clean) errors.push(...report.errors);
      } catch (error) {
        errors.push(`${pump.name} close failed: ${String(error)}`);
      }
    }
    await this.finalizeStoppedPump(pump, errors);
  }

  private readonly handledWorkspaceTaskIds = new Set<string>();

  private workspaceDirectiveReply(work: Record<string, unknown>): string | null {
    const kind = typeof work.kind === "string" ? work.kind : "";
    let target: string | null = null;
    if (kind === "clone_view_session") {
      target = typeof work.to_session_id === "string" ? work.to_session_id : null;
    } else if (
      kind === "open_media_in_pane" ||
      kind === "pause_media_pane" ||
      kind === "resume_media_pane" ||
      kind === "mute_audio_pane" ||
      kind === "apply_audio_state" ||
      kind === "stop_audio_track"
    ) {
      target = typeof work.pane_id === "string" ? work.pane_id : null;
    }
    if (!target) return null;
    return JSON.stringify({
      kind: "directive_completed",
      directive_kind: kind,
      target,
      error: null,
    });
  }

  private handleWorkspacePendingWork(
    pump: ActiveSessionPump<WorkerWorkspaceSessionHandle>,
    rawSnapshot?: unknown,
    options: { readonly closing?: boolean } = {},
  ): Promise<void>[] {
    type WorkspacePendingDirective = {
      readonly session_id?: string;
      readonly generation?: number | string | bigint;
      readonly task_id: number | string;
      readonly work?: Record<string, unknown> | null;
    };
    const handle = pump.handle as WorkerWorkspaceSessionHandle &
      HostWorkCapableHandle & { readonly pendingWorkJson?: () => string };
    if (typeof handle.completeWorkJson !== "function") return [];
    let directives: WorkspacePendingDirective[] = [];
    if (typeof handle.pendingWorkJson === "function") {
      try {
        const parsed = JSON.parse(handle.pendingWorkJson()) as unknown;
        if (Array.isArray(parsed)) {
          directives = parsed as WorkspacePendingDirective[];
        }
      } catch {
        directives = [];
      }
    }
    if (
      directives.length === 0 &&
      rawSnapshot &&
      typeof rawSnapshot === "object" &&
      Array.isArray((rawSnapshot as { pending_work?: unknown }).pending_work)
    ) {
      directives = (rawSnapshot as { pending_work: WorkspacePendingDirective[] }).pending_work;
    }
    const tasks: Promise<void>[] = [];
    for (const directive of directives) {
      const tKey = `${pump.handleId}:${String(directive.task_id)}`;
      if (this.handledWorkspaceTaskIds.has(tKey)) continue;
      const work = directive.work as Record<string, unknown> | null | undefined;
      if (!work || typeof work !== "object") continue;
      const replyJson = this.workspaceDirectiveReply(work);
      if (!replyJson) continue;
      this.handledWorkspaceTaskIds.add(tKey);
      const task = (async () => {
        try {
          const env = await settleHostWorkDirective(handle, directive, replyJson);
          if (env && !options.closing && !this.closed && !pump.cancelling && this.isActivePump(pump)) {
            this.tryPublishRustEnvelope("workspace", env, pump);
          }
        } catch {
          // Ignore errors when workspace is closing or already closed.
        }
      })();
      this.trackTeardown(task);
      tasks.push(task);
    }
    return tasks;
  }

  /**
   * Event-driven close-drain helper: runs `pump.handle.close()` while listening
   * to `states()`/`facts()` and waking after every settled task until `close()`
   * resolves — zero hardcoded fixed-iteration/256ms timeout cutoffs!
   */
  private async runEventDrivenCloseDrain<H extends WorkerSessionHandle>(
    pump: ActiveSessionPump<H>,
    settlePending: (onTaskDone: () => void) => void,
    pendingTasks: Set<Promise<void>>,
    beforeClose?: () => void,
  ): Promise<WorkerSessionCloseReport> {
    let closeDone = false;
    let wakeResolve: (() => void) | null = null;
    let wakePending = false;

    const signalWake = (): void => {
      if (wakeResolve) {
        const r = wakeResolve;
        wakeResolve = null;
        r();
      } else {
        wakePending = true;
      }
    };
    const waitWake = (): Promise<void> => {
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
    const attachWatcher = (stream: WorkerAsyncStream<unknown> | undefined): void => {
      if (!stream) return;
      watchStreams.push(stream);
      watchTasks.push(
        (async () => {
          try {
            for await (const _ev of stream) {
              signalWake();
              if (closeDone) break;
            }
          } catch {
            // Stream closed/cancelled during close drain.
          } finally {
            signalWake();
          }
        })(),
      );
    };

    // Subscribe to independent `facts()` and `states()` streams BEFORE calling `close()`
    // so zero close-phase directives can be missed without republishing UI snapshots.
    try {
      const withFacts = pump.handle as WorkerSessionHandle & {
        facts?: () => WorkerAsyncStream<unknown>;
      };
      if (typeof withFacts.facts === "function") {
        attachWatcher(withFacts.facts());
      }
    } catch {
      // Ignore if session doesn't expose facts()
    }
    try {
      if (typeof pump.handle.states === "function") {
        attachWatcher(pump.handle.states());
      }
    } catch {
      // Ignore if mock session allows only one states() subscriber
    }

    beforeClose?.();

    const closePromise = pump.handle.close().finally(() => {
      closeDone = true;
      signalWake();
    });

    const drainLoop = (async () => {
      while (!closeDone) {
        settlePending(signalWake);
        if (closeDone) break;
        await waitWake();
      }
      settlePending(signalWake);
      if (pendingTasks.size > 0) {
        await Promise.allSettled(Array.from(pendingTasks));
      }
    })();

    try {
      const [report] = await Promise.all([closePromise, drainLoop]);
      return report;
    } finally {
      for (const s of watchStreams) {
        try {
          await s.cancel?.();
        } catch {
          // Ignore cancel errors on closed stream
        }
      }
      if (watchStreams.every((s) => typeof s.cancel === "function")) {
        await Promise.allSettled(watchTasks);
      }
    }
  }

  /**
   * Close a `TroveUiMediaStage` while actively settling its multi-phase close-drain
   * host work directives (`StopAudio` -> `ReleaseSurfaces` -> `AwaitBackendClose`)
   * using an event-driven drain loop (never a hardcoded 256ms iteration cutoff).
   */
  private async stopMediaStagePump(
    pump: ActiveSessionPump<WorkerMediaStageSessionHandle> | null,
    errors: string[],
    drainedSessions: string[],
  ): Promise<void> {
    if (!pump) return;
    pump.cancelling = true;
    const paneId = pump.sessionKey ?? pump.name;
    const settledDuringClose = new Set<string>();
    const pendingCloseTasks = new Set<Promise<void>>();

    const settlePendingCloseWork = (onTaskDone: () => void): void => {
      if (
        typeof pump.handle.pendingWorkJson !== "function" ||
        typeof pump.handle.completeWorkJson !== "function"
      ) {
        return;
      }
      try {
        const raw = pump.handle.pendingWorkJson();
        const directives = JSON.parse(raw) as MediaStagePendingWorkDirective[];
        if (!Array.isArray(directives)) return;
        for (const d of directives) {
          const tKey = String(d.task_id);
          if (settledDuringClose.has(tKey)) continue;
          const work = d.work;
          if (
            work.kind !== "retire_native_media" &&
            work.kind !== "stop_audio" &&
            work.kind !== "release_surfaces" &&
            work.kind !== "await_backend_close"
          ) {
            continue;
          }
          settledDuringClose.add(tKey);
          const gen =
            work.kind === "retire_native_media" && typeof work.generation === "number"
              ? work.generation
              : 0;
          const workKind = work.kind;

          // Request REAL main-thread acknowledgement for every close-drain phase
          // (`stop_audio`, `release_surfaces`, `await_backend_close`); on timeout
          // report honest unacknowledged failure rather than fabricating `{ acknowledged: true }`!
          const taskPromise = (async () => {
            try {
              const reply = await this.requestMainThreadMediaAck(paneId, tKey, workKind, gen);
              await settleHostWorkDirective(pump.handle, d, JSON.stringify(reply)).catch(() => {});
            } finally {
              onTaskDone();
            }
          })();
          pendingCloseTasks.add(taskPromise);
          void taskPromise.finally(() => pendingCloseTasks.delete(taskPromise));
        }
      } catch {
        // Ignore parse/closed errors while draining
      }
    };

    try {
      const report = await this.runEventDrivenCloseDrain(
        pump,
        settlePendingCloseWork,
        pendingCloseTasks,
        () => {
          try {
            pump.handle.unbindWorkspace?.();
          } catch {
            // Ignore unbind errors
          }
        },
      );
      drainedSessions.push(pump.name);
      if (!report.clean) {
        errors.push(...report.errors);
      }
    } catch (error) {
      errors.push(`${pump.name} close failed: ${String(error)}`);
    }
    await this.finalizeStoppedPump(pump, errors);
  }

  /**
   * Close `TroveUiThumbnails` with a dedicated event-driven close-drain consumer
   * settling `release_lease` and `evict_cache_entry` directives via `completeWorkJson`
   * + `acknowledgeWork` WITHOUT republishing snapshots during teardown/revocation.
   */
  private async stopThumbnailsPump(
    pump: ActiveSessionPump<WorkerThumbnailsSessionHandle> | null,
    errors: string[],
    drainedSessions: string[],
  ): Promise<void> {
    if (!pump) return;
    pump.cancelling = true;
    const settledDuringClose = new Set<string>();
    const pendingCloseTasks = new Set<Promise<void>>();

    const settlePendingThumbClose = (onTaskDone: () => void): void => {
      if (
        typeof pump.handle.pendingWorkJson !== "function" ||
        typeof pump.handle.completeWorkJson !== "function"
      ) {
        return;
      }
      try {
        const raw = pump.handle.pendingWorkJson();
        const directives = JSON.parse(raw) as ThumbnailPendingWorkDirective[];
        if (!Array.isArray(directives)) return;
        for (const d of directives) {
          const tKey = `${pump.handleId}:${String(d.task_id)}`;
          if (settledDuringClose.has(tKey) || this.handledThumbnailTaskIds.has(tKey)) continue;
          const work = d.work;
          if (!work || typeof work !== "object") continue;
          let replyJson: string | null = null;
          if (work.kind === "release_lease") {
            this.emit({
              type: "thumbnail_asset",
              action: "release",
              key: work.key,
              leaseId: work.lease_id,
            });
            replyJson = JSON.stringify({ kind: "lease_released", lease_id: work.lease_id });
          } else if (work.kind === "evict_cache_entry") {
            this.emit({
              type: "thumbnail_asset",
              action: "evict",
              key: work.key,
            });
            replyJson = JSON.stringify({ kind: "cache_evicted", key: work.key });
          } else if (work.kind === "decode_thumbnail") {
            replyJson = JSON.stringify({
              kind: "decode_failed",
              key: work.request.key,
              generation: work.generation,
              error: { code: "cancelled", message: "thumbnail session closing" },
            });
          }
          if (!replyJson) continue;
          settledDuringClose.add(tKey);
          this.handledThumbnailTaskIds.add(tKey);
          const taskPromise = (async () => {
            try {
              await settleHostWorkDirective(pump.handle, d, replyJson).catch(() => {});
            } finally {
              onTaskDone();
            }
          })();
          pendingCloseTasks.add(taskPromise);
          void taskPromise.finally(() => pendingCloseTasks.delete(taskPromise));
        }
      } catch {
        // Ignore parse/closed errors while draining
      }
    };

    try {
      const report = await this.runEventDrivenCloseDrain(
        pump,
        settlePendingThumbClose,
        pendingCloseTasks,
      );
      drainedSessions.push(pump.name);
      if (!report.clean) {
        errors.push(...report.errors);
      }
    } catch (error) {
      errors.push(`${pump.name} close failed: ${String(error)}`);
    }
    await this.finalizeStoppedPump(pump, errors);
  }

  /**
   * Close `TroveUiWorkspace` with a dedicated event-driven close-drain consumer
   * settling any remaining host `WorkspaceWork` directives (`DirectiveCompleted`)
   * via `UiTaskRef` `completeWorkJson` + `acknowledgeWork` without republishing snapshots.
   */
  private async stopWorkspacePump(
    pump: ActiveSessionPump<WorkerWorkspaceSessionHandle> | null,
    errors: string[],
    drainedSessions: string[],
  ): Promise<void> {
    if (!pump) return;
    pump.cancelling = true;
    const pendingCloseTasks = new Set<Promise<void>>();

    const settlePendingWorkspaceClose = (onTaskDone: () => void): void => {
      const spawned = this.handleWorkspacePendingWork(pump, undefined, { closing: true });
      for (const task of spawned) {
        const tracked = task.finally(() => {
          pendingCloseTasks.delete(tracked);
          onTaskDone();
        });
        pendingCloseTasks.add(tracked);
      }
    };

    try {
      const report = await this.runEventDrivenCloseDrain(
        pump,
        settlePendingWorkspaceClose,
        pendingCloseTasks,
      );
      drainedSessions.push(pump.name);
      if (!report.clean) {
        errors.push(...report.errors);
      }
    } catch (error) {
      errors.push(`${pump.name} close failed: ${String(error)}`);
    }
    await this.finalizeStoppedPump(pump, errors);
  }

  private async closeRetainedMediaHandle(
    retained: RetainedMediaHandle | null,
    errors: string[],
    drainedSessions: string[],
  ): Promise<void> {
    if (!retained) return;
    const { handle } = retained;
    if (handle && typeof handle === "object") {
      if (
        "close" in handle &&
        typeof (handle as { close: () => Promise<unknown> }).close === "function"
      ) {
        try {
          await (handle as { close: () => Promise<unknown> }).close();
          drainedSessions.push(`media:${retained.id}`);
        } catch (error) {
          errors.push(`media:${retained.id} close failed: ${String(error)}`);
        }
      }
      try {
        this.backend.releaseReference?.(handle);
      } catch (error) {
        errors.push(`media:${retained.id} release failed: ${String(error)}`);
      }
    }
  }

  private detachActiveResources(): DetachedResources {
    this.cancelCoordinatorPageWait?.();
    const views = Array.from(this.viewPumps.values());
    const mediaStages = Array.from(this.mediaStagePumps.values());
    const inspectors = Array.from(this.inspectorPumps.values());

    const detached: DetachedResources = {
      workspace: this.workspacePump,
      editor: this.viewEditorPump,
      views,
      mediaStages,
      inspectors,
      actions: this.actionCenterPump,
      connection: this.connectionPump,
      thumbnails: this.thumbnailsPump,
      activityPump: this.activityPump,
      subscriptionsPump: this.subscriptionsPump,
      routesPump: this.routesPump,
      coordinator: this.coordinatorHandle,
      coordThumbPendingStream: this.coordThumbPendingStream,
      coordThumbPendingPump: this.coordThumbPendingPump,
      commandJournalHandle: this.commandJournalHandle,
      portableManagement: this.portableManagementHandle,
      activityExecutor: this.activityExecutor,
      managementOpsExecutor: this.managementOpsExecutor,
      media: this.activeMediaHandle,
      app: this.app,
      library: this.library,
    };

    if (detached.workspace) detached.workspace.cancelling = true;
    if (detached.editor) detached.editor.cancelling = true;
    for (const v of detached.views) v.cancelling = true;
    for (const m of detached.mediaStages) m.cancelling = true;
    for (const i of detached.inspectors) i.cancelling = true;
    if (detached.actions) detached.actions.cancelling = true;
    if (detached.connection) detached.connection.cancelling = true;
    if (detached.thumbnails) detached.thumbnails.cancelling = true;
    if (detached.activityPump) detached.activityPump.cancelling = true;
    if (detached.subscriptionsPump) detached.subscriptionsPump.cancelling = true;
    if (detached.routesPump) detached.routesPump.cancelling = true;

    this.workspacePump = null;
    this.viewEditorPump = null;
    this.viewPumps.clear();
    this.mediaStagePumps.clear();
    this.inspectorPumps.clear();
    this.coordViewPaneBySessionId.clear();
    this.coordViewSessionByPaneId.clear();
    this.settledMediaTaskIds.clear();
    this.viewSnapshots.clear();
    this.mediaStageSnapshots.clear();
    this.inspectorSnapshots.clear();
    this.primaryViewSessionId = null;
    this.actionCenterPump = null;
    this.connectionPump = null;
    this.thumbnailsPump = null;
    this.activityPump = null;
    this.subscriptionsPump = null;
    this.routesPump = null;
    this.coordinatorHandle = null;
    this.coordThumbPendingStream = null;
    this.coordThumbPendingPump = null;
    this.commandJournalHandle = null;
    this.portableManagementHandle = null;
    this.commandJournal.detachRustJournal();
    this.activityExecutor = null;
    this.managementOpsExecutor = null;

    this.activeMediaHandle = null;
    this.app = null;
    this.ledger = null;
    this.library = null;
    this.activeWorkspaceId = null;
    this.activeLibraryIdentityKey = null;
    this.restoredUnresolved.clear();
    this.reconcilingEntities.clear();

    return detached;
  }

  private async closeCoordinatorWithDrain(
    detached: DetachedResources,
    errors: string[],
    drainedSessions: string[],
  ): Promise<void> {
    const coord = detached.coordinator;
    if (!coord) return;

    let closeDone = false;
    let wakeResolve: (() => void) | null = null;
    let wakePending = false;
    const signalWake = (): void => {
      if (wakeResolve) {
        const r = wakeResolve;
        wakeResolve = null;
        r();
      } else {
        wakePending = true;
      }
    };
    const waitWake = (): Promise<void> => {
      if (wakePending || closeDone) {
        wakePending = false;
        return Promise.resolve();
      }
      return new Promise<void>((resolve) => {
        wakeResolve = resolve;
      });
    };

    const settledMedia = new Set<string>();
    const settledThumbs = new Set<string>();
    const pendingTasks = new Set<Promise<void>>();
    const watchStreams: WorkerAsyncStream<unknown>[] = [];
    const watchTasks: Promise<void>[] = [];

    const attachWatch = (stream: WorkerAsyncStream<unknown> | null | undefined) => {
      if (!stream || typeof stream[Symbol.asyncIterator] !== "function") return;
      watchStreams.push(stream);
      watchTasks.push(
        (async () => {
          try {
            for await (const _item of stream) {
              signalWake();
              if (closeDone) break;
            }
          } catch {
            // Stream closed during coordinator close drain
          } finally {
            signalWake();
          }
        })(),
      );
    };

    const mediaPendingFn = getRustFfiMethod(coord, "media_stage_pending_work_json");
    const mediaCompleteFn = getRustFfiMethod(coord, "complete_media_stage_work_json");
    const mediaStatesFn = getRustFfiMethod(coord, "media_stage_states_json");
    const thumbPendingFn = getRustFfiMethod(coord, "thumbnails_pending_work_json");
    const thumbCompleteFn = getRustFfiMethod(coord, "complete_thumbnail_work_json");
    const thumbAckBatchFn = getRustFfiMethod(coord, "acknowledge_thumbnail_batch");
    const thumbStatesFn = getRustFfiMethod(coord, "thumbnails_states_json");
    const thumbUpdatesFn = getRustFfiMethod(coord, "thumbnails_pending_updates_json");

    // Rust may already own a media pane before the cloned view finishes its first page.
    const mediaPaneIds = new Set<string>();
    const snapshot = getRustFfiMethod(coord, "snapshot_json");
    if (snapshot) {
      try {
        const topology = JSON.parse(snapshot() as string) as CoordinatorSnapshot;
        for (const id of topology.active_media_pane_ids) mediaPaneIds.add(id);
      } catch (error) {
        errors.push(`coordinator close snapshot failed: ${String(error)}`);
      }
    }
    for (const pump of detached.mediaStages) {
      if (pump.sessionKey) mediaPaneIds.add(pump.sessionKey);
    }
    for (const paneId of mediaPaneIds) {
      try {
        attachWatch(mediaStatesFn?.(paneId) as WorkerAsyncStream<unknown> | undefined);
      } catch {}
    }
    try {
      attachWatch(thumbStatesFn?.() as WorkerAsyncStream<unknown> | undefined);
    } catch {}
    try {
      attachWatch(thumbUpdatesFn?.() as WorkerAsyncStream<unknown> | undefined);
    } catch {}

    const drainPending = () => {
      if (mediaPendingFn && mediaCompleteFn) {
        for (const paneId of mediaPaneIds) {
          let raw: unknown;
          try {
            raw = mediaPendingFn(paneId);
          } catch {
            continue;
          }
          if (typeof raw !== "string") continue;
          let directives: MediaStagePendingWorkDirective[];
          try {
            directives = JSON.parse(raw) as MediaStagePendingWorkDirective[];
          } catch {
            continue;
          }
          if (!Array.isArray(directives)) continue;
          for (const d of directives) {
            const k = `${paneId}:${String(d.task_id)}`;
            if (settledMedia.has(k)) continue;
            const work = d.work;
            if (
              work.kind !== "retire_native_media" &&
              work.kind !== "stop_audio" &&
              work.kind !== "release_surfaces" &&
              work.kind !== "await_backend_close"
            ) {
              continue;
            }
            settledMedia.add(k);
            const gen =
              work.kind === "retire_native_media" && typeof work.generation === "number"
                ? work.generation
                : 0;
            const workKind = work.kind;
            const taskRef: WorkerTaskRef = {
              sessionId: d.session_id ?? "",
              generation: BigInt(d.generation ?? 0),
              taskId: BigInt(d.task_id),
            };
            const p = (async () => {
              try {
                const reply = await this.requestMainThreadMediaAck(
                  paneId,
                  String(d.task_id),
                  workKind,
                  gen,
                );
                await (mediaCompleteFn(paneId, taskRef, JSON.stringify(reply)) as Promise<unknown>).catch(() => {});
              } finally {
                signalWake();
              }
            })();
            pendingTasks.add(p);
            void p.finally(() => pendingTasks.delete(p));
          }
        }
      }

      if (thumbPendingFn && thumbCompleteFn) {
        let raw: unknown;
        try {
          raw = thumbPendingFn();
        } catch {
          raw = null;
        }
        if (typeof raw === "string") {
          let directives: ThumbnailPendingWorkDirective[];
          try {
            directives = JSON.parse(raw) as ThumbnailPendingWorkDirective[];
          } catch {
            directives = [];
          }
          if (Array.isArray(directives)) {
            for (const d of directives) {
              const k = String(d.task_id);
              if (settledThumbs.has(k)) continue;
              const work = d.work;
              let replyJson: string | null = null;
              let needsBatchAck = false;
              if (work.kind === "release_lease") {
                this.emit({ type: "thumbnail_asset", action: "release", key: work.key, leaseId: work.lease_id });
                replyJson = JSON.stringify({ kind: "lease_released", lease_id: work.lease_id });
                needsBatchAck = true;
              } else if (work.kind === "evict_cache_entry") {
                this.emit({ type: "thumbnail_asset", action: "evict", key: work.key });
                replyJson = JSON.stringify({ kind: "cache_evicted", key: work.key });
                needsBatchAck = true;
              } else if (work.kind === "decode_thumbnail") {
                replyJson = JSON.stringify({
                  kind: "decode_failed",
                  key: work.request.key,
                  generation: work.generation,
                  error: { code: "cancelled", message: "thumbnail session closing" },
                });
              }
              if (!replyJson) continue;
              settledThumbs.add(k);
              const taskRef: WorkerTaskRef = {
                sessionId: d.session_id ?? "",
                generation: BigInt(d.generation ?? 0),
                taskId: BigInt(d.task_id),
              };
              const p = (async () => {
                try {
                  await (thumbCompleteFn(taskRef, replyJson!) as Promise<unknown>).catch(() => {});
                  if (needsBatchAck && d.session_id !== undefined) {
                    try {
                      thumbAckBatchFn?.([taskRef]);
                    } catch {}
                  }
                } finally {
                  signalWake();
                }
              })();
              pendingTasks.add(p);
              void p.finally(() => pendingTasks.delete(p));
            }
          }
        }
      }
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
        if (pendingTasks.size > 0) {
          await Promise.allSettled(Array.from(pendingTasks));
        }
      })();
      const [rep] = await Promise.all([closeOp, drainLoop]);
      drainedSessions.push("coordinator");
      if (!rep.clean && !rep.errors.length) errors.push("Unclean coordinator close");
      errors.push(...rep.errors);
    } catch (error) {
      errors.push(`coordinator close failed: ${String(error)}`);
    } finally {
      for (const s of watchStreams) {
        try {
          await s.cancel?.();
        } catch {}
      }
      if (watchStreams.every((s) => typeof s.cancel === "function")) {
        await Promise.allSettled(watchTasks);
      }
      if (detached.coordThumbPendingStream) {
        try {
          await detached.coordThumbPendingStream.cancel?.();
        } catch {}
      }
      if (detached.coordThumbPendingPump) {
        await detached.coordThumbPendingPump.catch(() => {});
      }
      const facadePumps: Array<ActiveSessionPump | null> = [
        detached.workspace,
        detached.actions,
        detached.connection,
        detached.thumbnails,
        ...detached.views,
        ...detached.mediaStages,
        ...detached.inspectors,
      ];
      await Promise.all(
        facadePumps
          .filter((p): p is ActiveSessionPump => p !== null && p.isCoordinatorFacade)
          .map((p) => this.finalizeStoppedPump(p, errors)),
      );
      try {
        this.backend.releaseReference?.(coord);
      } catch (error) {
        errors.push(`coordinator release failed: ${String(error)}`);
      }
    }
  }

  private async teardownDetachedResources(
    detached: DetachedResources,
    errors: string[],
    drainedSessions: string[],
    smoke?: WorkerCloseReport["smoke"],
  ): Promise<void> {
    // 1. Drain ConnectRPC executors FIRST (aborts controllers, cancels portable statesJson() &
    //    pendingUpdatesJson() streams, awaits all in-flight claims & cancel acks) BEFORE closing Rust sessions!
    if (detached.managementOpsExecutor) {
      try {
        await detached.managementOpsExecutor.close();
        drainedSessions.push("management_ops_executor");
      } catch (error) {
        errors.push(`management ops executor close failed: ${String(error)}`);
      }
    }

    if (detached.activityExecutor) {
      try {
        await detached.activityExecutor.close();
        drainedSessions.push("activity_executor");
      } catch (error) {
        errors.push(`activity executor close failed: ${String(error)}`);
      }
    }

    // 2. Drain non-coordinator child UI sessions concurrently (editor + standalone sessions when coordinator absent).
    const nonCoordStopOps: Promise<void>[] = [
      this.stopSessionPump(detached.editor, errors, drainedSessions),
      this.stopSessionPump(detached.activityPump, errors, drainedSessions),
      this.stopSessionPump(detached.subscriptionsPump, errors, drainedSessions),
      this.stopSessionPump(detached.routesPump, errors, drainedSessions),
      this.closeRetainedMediaHandle(detached.media, errors, drainedSessions),
    ];
    if (!detached.coordinator) {
      nonCoordStopOps.push(
        ...detached.views.map((p) => this.stopSessionPump(p, errors, drainedSessions)),
        ...detached.mediaStages.map((p) => this.stopMediaStagePump(p, errors, drainedSessions)),
        ...detached.inspectors.map((p) => this.stopSessionPump(p, errors, drainedSessions)),
        this.stopSessionPump(detached.actions, errors, drainedSessions),
        this.stopThumbnailsPump(detached.thumbnails, errors, drainedSessions),
        this.stopWorkspacePump(detached.workspace, errors, drainedSessions),
        this.stopSessionPump(detached.connection, errors, drainedSessions),
      );
    }
    await Promise.all(nonCoordStopOps);

    // 2b. Close unified Rust TroveUiPortableManagement & TroveUiCoordinatorHandle via R2 CloseBarrier.
    if (detached.portableManagement) {
      try {
        const rep = await detached.portableManagement.close();
        drainedSessions.push("portable_management");
        if (!rep.clean) errors.push(...rep.errors);
      } catch (error) {
        errors.push(`portable_management close failed: ${String(error)}`);
      }
      try {
        this.backend.releaseReference?.(detached.portableManagement);
      } catch (error) {
        errors.push(`portable_management release failed: ${String(error)}`);
      }
    }
    if (detached.coordinator) {
      await this.closeCoordinatorWithDrain(detached, errors, drainedSessions);
    }
    if (detached.commandJournalHandle) {
      try {
        this.backend.releaseReference?.(detached.commandJournalHandle);
      } catch (error) {
        errors.push(`command_journal release failed: ${String(error)}`);
      }
    }

    // 3. Close TroveUiApp and release its UniFFI reference.
    if (detached.app) {
      try {
        const appReport = await detached.app.close();
        drainedSessions.push("app");
        if (!appReport.clean && !appReport.errors.length) errors.push("Unclean app close");
        errors.push(...appReport.errors);
      } catch (error) {
        errors.push(`app close failed: ${String(error)}`);
      }
      try {
        this.backend.releaseReference?.(detached.app);
      } catch (error) {
        errors.push(`app release failed: ${String(error)}`);
      }
    }

    if (smoke) {
      smoke.ui_clean = errors.length === 0 && drainedSessions.includes("coordinator") && drainedSessions.includes("app");
    }

    // 4. Close TroveLibrary and verify every field of LibraryCloseReport!
    if (detached.library) {
      try {
        detached.library.beginClose();
      } catch (error) {
        errors.push(`library beginClose failed: ${String(error)}`);
      }
      try {
        const libReport = await detached.library.close();
        drainedSessions.push("library");
        if (libReport) {
          if (smoke) {
            // Web owns neither a native cache nor a TroveHost.
            smoke.library_clean = libReport.firstError == null && libReport.cleanupErrors?.length === 0 &&
              libReport.mediaDrained === true && libReport.clientLocalDrained === true &&
              libReport.cacheClosed === false && libReport.hostClosed == null;
            smoke.ack = libReport.clientCleanupAcknowledged === true;
          }
          if (libReport.firstError != null) {
            errors.push(`library close error: ${String(libReport.firstError)}`);
          }
          if (libReport.clean === false && libReport.firstError == null) {
            errors.push("library close reported clean=false");
          }
          if (Array.isArray(libReport.errors) && libReport.errors.length > 0) {
            errors.push(...libReport.errors);
          }
          if (libReport.mediaDrained === false) {
            errors.push("library close reported mediaDrained=false");
          }
          if (libReport.clientLocalDrained === false) {
            errors.push("library close reported clientLocalDrained=false");
          }
        }
      } catch (error) {
        errors.push(`library close failed: ${String(error)}`);
      }
      try {
        this.backend.releaseReference?.(detached.library);
      } catch (error) {
        errors.push(`library release failed: ${String(error)}`);
      }
    }
  }

  private sealDetachedExecutorsFirst(detached: DetachedResources): Promise<void> {
    try { detached.portableManagement?.revokeAuthorization(); } catch {}
    const ops: Promise<unknown>[] = [];
    if (detached.managementOpsExecutor) ops.push(detached.managementOpsExecutor.close().catch(() => {}));
    if (detached.activityExecutor) ops.push(detached.activityExecutor.close().catch(() => {}));
    return ops.length > 0 ? Promise.allSettled(ops).then(() => undefined) : Promise.resolve();
  }

  private async persistPreviousBeforeTeardown(info: {
    readonly prevWorkspaceId: string | null;
    readonly prevApp: WorkerUiAppHandle | null;
    readonly prevLedgerKey: string | null;
    readonly prevSaveAsFailed: boolean;
    readonly prevHadLedger: boolean;
    readonly prevWorkspacePump: ActiveSessionPump<WorkerWorkspaceSessionHandle> | null;
    readonly markUnknownPromise: Promise<unknown>;
  }): Promise<void> {
    if (!info.prevHadLedger && !info.prevSaveAsFailed && info.prevApp && info.prevLedgerKey && typeof info.prevApp.exportPendingSaveAsLedgerJson === "function") {
      try {
        await this.opaqueLedgerStorage.save(info.prevLedgerKey, info.prevApp.exportPendingSaveAsLedgerJson()).catch(() => {});
      } catch {}
    }
    if (info.prevWorkspacePump && info.prevLedgerKey && typeof info.prevWorkspacePump.handle.persistJson === "function") {
      try {
        const wsJson = info.prevWorkspacePump.handle.persistJson();
        if (wsJson.trim().length > 0) await this.workspaceStateStorage.save(info.prevLedgerKey, wsJson).catch(() => {});
      } catch {}
    }
    // P0-4: Await unknown-marking on the detached Rust commandJournalHandle + storagePort
    // BEFORE teardownDetachedResources releases commandJournalHandle!
    await info.markUnknownPromise.catch(() => {});
  }

  private publishClearedSnapshots(
    reason: "offline" | "unauthorized",
    error: UiError | null | undefined,
    closed: boolean,
    prevViewIds: readonly string[],
    prevMediaPaneIds: readonly string[],
    prevInspectorPaneIds: readonly string[],
    target?: { readonly nodeId?: string; readonly workspaceId?: string },
  ): void {
    this.publishMeta({
      mode: "disconnected", hasPairedRemote: false, remoteWritable: false, remoteManagementAuthorized: false,
      opfsSupported: this.opfsSupported, opfsUnavailableReason: this.opfsUnavailableReason,
      activityBackendAvailable: false, hasPlaybackBridge: false,
    });
    this.publishSyntheticReset("connection", {
      ...createRevokedConnectionSnapshot(this.snapshots.connection, reason, error, target),
      closed,
    });
    this.publishSyntheticReset("workspace", createRevokedWorkspaceSnapshot(this.snapshots.workspace, closed));
    const clearedView: ViewSessionSnapshot = closed
      ? { ...createRevokedViewSnapshot(this.snapshots.view, reason), phase: { phase: "closed" } }
      : createRevokedViewSnapshot(this.snapshots.view, reason);
    this.publishSyntheticReset("view", clearedView);
    for (const sid of prevViewIds) this.publishSyntheticReset("view", { ...clearedView, session_id: sid }, sid);
    for (const pid of prevMediaPaneIds) this.publishSyntheticReset("mediaStage", createRevokedMediaStageSnapshot(pid, null, closed), pid);
    const clearedInsp: InspectorSnapshot = closed
      ? { ...createRevokedInspectorSnapshot(this.snapshots.inspector, reason), phase: { phase: "closed" } }
      : createRevokedInspectorSnapshot(this.snapshots.inspector, reason);
    this.publishSyntheticReset("inspector", clearedInsp);
    for (const pid of prevInspectorPaneIds) this.publishSyntheticReset("inspector", clearedInsp, pid);
    this.publishSyntheticReset("actions", { ...createInitialActionCenterSnapshot(), closed });
    this.publishSyntheticReset("editor", null);
    this.publishSyntheticReset("activity", { ...createRevokedActivitySnapshot(this.snapshots.activity, reason), closed });
    this.publishSyntheticReset("subscriptions", createRevokedSubscriptionsSnapshot(this.snapshots.subscriptions, reason, closed));
    this.publishSyntheticReset("routes", createRevokedRoutesSnapshot(this.snapshots.routes, reason, closed));
    this.publishSyntheticReset("thumbnails", null);
  }

  private invalidateAndClearAllDomains(
    reason: "offline" | "unauthorized",
    error?: UiError | null,
    target?: { readonly nodeId?: string; readonly workspaceId?: string },
  ) {
    this.connectEpoch += 1;
    this.nextSlotToken += 1;
    this.editorSlotToken = this.nextSlotToken;
    for (const sid of this.viewSlotTokens.keys()) this.viewSlotTokens.set(sid, this.nextSlotToken);
    for (const pid of this.mediaStageSlotTokens.keys()) this.mediaStageSlotTokens.set(pid, this.nextSlotToken);
    const prev = {
      prevWorkspaceId: this.activeWorkspaceId,
      prevApp: this.app,
      prevLedgerKey: this.activeLibraryIdentityKey,
      prevSaveAsFailed: this.saveAsLedgerRestoreFailed,
      prevHadLedger: this.ledger !== null,
      prevWorkspacePump: this.workspacePump,
    };
    const prevViewIds = Array.from(this.viewSnapshots.keys());
    const prevMediaPaneIds = Array.from(this.mediaStageSnapshots.keys());
    const prevInspectorPaneIds = Array.from(this.inspectorSnapshots.keys());

    this.saveAsLedgerRestoreFailed = false;
    this.saveAsLedgerRestoreError = null;
    this.currentReadOnlyCeiling = false;
    this.handledThumbnailTaskIds.clear();
    this.handledWorkspaceTaskIds.clear();

    const detached = this.detachActiveResources();
    // P0-4: Enqueue unknown-marking on the detached Rust commandJournalHandle + storagePort
    // synchronously after sealing admission (and BEFORE releasing commandJournalHandle or any
    // subsequent connect() loading the same workspace!).
    const markUnknownPromise = prev.prevWorkspaceId
      ? detached.commandJournalHandle
        ? this.commandJournal.markAllUnknownWithHandle(
            prev.prevWorkspaceId,
            detached.commandJournalHandle,
            this.storagePort,
          )
        : this.commandJournal.markAllUnknown(prev.prevWorkspaceId)
      : Promise.resolve([]);
    void this.sealDetachedExecutorsFirst(detached);
    this.queuedOutboundSnapshots.clear();

    const sanitizedError =
      error && reason === "unauthorized"
        ? sanitizeManagementUiError(error.code, Boolean(error.retryable))
        : error;
    this.publishClearedSnapshots(reason, sanitizedError, false, prevViewIds, prevMediaPaneIds, prevInspectorPaneIds, target);
    return { detached, ...prev, markUnknownPromise };
  }

  private scheduleRevocation(reason: "offline" | "unauthorized", error?: UiError | null): void {
    const info = this.invalidateAndClearAllDomains(reason, error);
    this.trackTeardown((async () => {
      await this.sealDetachedExecutorsFirst(info.detached);
      await this.persistPreviousBeforeTeardown(info);
      await this.teardownDetachedResources(info.detached, [], []);
    })());
  }

  private async applyRevocation(
    reason: "offline" | "unauthorized",
    error?: UiError | null,
  ): Promise<ConnectionSnapshot> {
    const info = this.invalidateAndClearAllDomains(reason, error);
    await this.sealDetachedExecutorsFirst(info.detached);
    await this.persistPreviousBeforeTeardown(info);
    await this.teardownDetachedResources(info.detached, [], []);
    return this.snapshots.connection;
  }

  private async reconcileRestoredCommands(
    workspaceId: string,
    actionPump: ActiveSessionPump,
    myConnectEpoch: number,
  ): Promise<void> {
    if (this.restoredUnresolved.size === 0) return;

    const matrix = this.currentCapabilities();
    if (!matrix.canWrite) return;

    const entries = Array.from(this.restoredUnresolved.values());
    for (const entry of entries) {
      if (this.closed || this.connectEpoch !== myConnectEpoch || !this.isActivePump(actionPump)) {
        return;
      }
      // A frozen display record is not an executable command. Missing intent
      // evidence, changed permissions and mismatched identities stay unresolved.
      const replayIntent = entry.replay_intent;
      if (
        !entry.idempotent_reconcilable ||
        !replayIntent ||
        entry.workspace_id !== workspaceId ||
        this.reconcilingEntities.has(entry.target_entity_id)
      ) {
        continue;
      }
      const command = buildJournalEntryForAction(workspaceId, replayIntent, entry.created_at_ms);
      if (
        !command?.idempotent_reconcilable ||
        command.command_id !== entry.command_id ||
        command.target_entity_id !== entry.target_entity_id ||
        command.action_key !== entry.action_key ||
        command.category !== entry.category
      ) {
        continue;
      }
      try {
        this.validateActionIntentGate(replayIntent);
      } catch (error) {
        if (error instanceof HostCapabilityError) continue;
        throw error;
      }

      this.reconcilingEntities.add(entry.target_entity_id);
      try {
        const envelope = await actionPump.handle.dispatchJson(JSON.stringify(replayIntent));
        if (this.closed || this.connectEpoch !== myConnectEpoch || !this.isActivePump(actionPump)) {
          return;
        }
        await this.settleAdmission(entry, envelope, true);
        if (!this.isActivePump(actionPump)) return;
        this.tryPublishRustEnvelope("actions", envelope, actionPump);

        const currentRec = this.snapshots.actions.commands[entry.command_id];
        if (currentRec && currentRec.status.status === "unknown_awaiting_reconcile") {
          const recEnv = await actionPump.handle.dispatchJson(
            JSON.stringify({ kind: "reconcile_pending" }),
          );
          if (
            this.closed ||
            this.connectEpoch !== myConnectEpoch ||
            !this.isActivePump(actionPump)
          ) {
            return;
          }
          this.tryPublishRustEnvelope("actions", recEnv, actionPump);
        }
      } catch (error) {
        if (!this.isActivePump(actionPump)) return;
        const uiError = classifyError(error);
        if (isAuthRevocationError(error, uiError)) {
          await this.applyRevocation("unauthorized", uiError);
          return;
        }
        if (isDefinitiveNonTransportError(uiError.code)) {
          this.restoredUnresolved.delete(entry.command_id);
          await this.commandJournal.removeCommands(workspaceId, [entry.command_id]);
        }
      } finally {
        if (this.isActivePump(actionPump)) this.reconcilingEntities.delete(entry.target_entity_id);
      }
    }
  }

  private async connect(config: WorkerConnectConfig): Promise<ConnectionSnapshot> {
    const prev = this.invalidateAndClearAllDomains("offline", null, {
      nodeId: config.nodeId ?? "web-worker",
      workspaceId: config.workspaceId,
    });
    const myConnectEpoch = this.connectEpoch;
    await this.sealDetachedExecutorsFirst(prev.detached);
    await this.persistPreviousBeforeTeardown(prev);
    await this.teardownDetachedResources(prev.detached, [], []);

    if (this.inFlightOpenLibrary) {
      await this.inFlightOpenLibrary.catch(() => {});
    }

    if (this.closed || this.connectEpoch !== myConnectEpoch) {
      throw {
        code: "closed",
        message: "Web Worker runtime was closed or superseded during connect",
      } satisfies UiError;
    }

    let bundle!: WorkerOpenedBundle;
    let openError: unknown = null;
    const openOp = (async () => {
      try {
        bundle = await this.backend.openLibrary(config);
      } catch (error) {
        openError = error;
      }
    })();
    this.inFlightOpenLibrary = openOp;
    try {
      await openOp;
    } finally {
      if (this.inFlightOpenLibrary === openOp) {
        this.inFlightOpenLibrary = null;
      }
    }

    if (openError !== null) {
      const uiError = classifyError(openError);
      if (this.connectEpoch === myConnectEpoch && !this.closed) {
        if (config.mode === "opfs_local" && uiError.code === "unsupported") {
          this.opfsSupported = false;
          this.opfsUnavailableReason = uiError.message;
          this.publishMeta({
            ...this.meta,
            opfsSupported: false,
            opfsUnavailableReason: uiError.message,
          });
        }
        if (!isAuthRevocationError(openError, uiError)) {
          this.publishSyntheticReset(
            "connection",
            createRevokedConnectionSnapshot(this.snapshots.connection, "offline", uiError, {
              nodeId: config.nodeId ?? "web-worker",
              workspaceId: config.workspaceId,
            }),
          );
        }
      }
      throw openError;
    }

    this.wasmInitialized = true;

    if (this.closed || this.connectEpoch !== myConnectEpoch) {
      await this.teardownDetachedResources(
        {
          workspace: null,
          editor: null,
          views: [],
          mediaStages: [],
          inspectors: [],
          actions: null,
          connection: null,
          thumbnails: null,
          activityPump: null,
          subscriptionsPump: null,
          routesPump: null,
          coordinator: null,
          coordThumbPendingStream: null,
          coordThumbPendingPump: null,
          commandJournalHandle: null,
          portableManagement: null,
          activityExecutor: bundle.activityExecutor ?? null,
          managementOpsExecutor: bundle.managementOpsExecutor ?? null,
          media: null,
          app: bundle.app,
          library: bundle.library,
        },
        [],
        [],
      );
      throw {
        code: "closed",
        message: "Web Worker runtime was closed or superseded during connect",
      } satisfies UiError;
    }

    this.library = bundle.library;
    this.app = bundle.app;
    this.activityExecutor = bundle.activityExecutor ?? null;
    this.managementOpsExecutor = bundle.managementOpsExecutor ?? null;
    this.activeWorkspaceId = config.workspaceId;
    this.activeLibraryIdentityKey = await computeLibraryIdentityKey(config, bundle.app);
    this.opfsSupported = bundle.opfsSupported ?? true;
    this.opfsUnavailableReason = bundle.opfsUnavailableReason ?? null;

    try {
      // Enforce trusted `read_only_ceiling` & write authorization BEFORE opening any child session!
      const readOnlyCeiling = config.mode === "https_remote" && !(config.writable ?? true);
      this.currentReadOnlyCeiling = readOnlyCeiling;
      if (typeof bundle.app.setReadOnlyCeiling === "function") {
        await bundle.app.setReadOnlyCeiling(readOnlyCeiling);
      }
      if (typeof bundle.app.setWriteAuthorization === "function") {
        await bundle.app.setWriteAuthorization(!readOnlyCeiling);
      }
      if (this.closed || this.connectEpoch !== myConnectEpoch) {
        throw {
          code: "closed",
          message: "Web Worker runtime was closed or superseded during connect",
        } satisfies UiError;
      }

      // Wire strict Web `UiStoragePort` into Rust `TroveUiApp` & `TroveUiCommandJournal` (Sinks 9b & 10a)
      // BEFORE restoring Save-As or ordinary journals so both classes share the same durable port!
      bundle.app.attachStoragePort?.(this.storagePort);
      const openJournalOnApp = getRustFfiMethod(bundle.app, "open_command_journal");
      if (typeof bundle.app.attachStoragePort === "function" && openJournalOnApp) {
        const journalHandle = openJournalOnApp(null) as RustCommandJournalHandle;
        this.commandJournalHandle = journalHandle;
        this.commandJournal.attachRustJournal(journalHandle, this.storagePort);
      } else if (typeof bundle.app.openCommandJournalWithPort === "function") {
        const journalHandle = bundle.app.openCommandJournalWithPort(this.storagePort);
        this.commandJournalHandle = journalHandle;
        this.commandJournal.attachRustJournal(journalHandle, this.storagePort);
      }

      // Restore Rust's opaque PendingSaveAsLedger JSON verbatim for this library identity!
      if (
        typeof bundle.app.saveAsLibraryIdentity === "function" &&
        typeof bundle.app.exportPendingSaveAsLedgerJson === "function" &&
        typeof bundle.app.restorePendingSaveAsLedgerJson === "function"
      ) {
        const journalMirror = this.commandJournalHandle?.prepareSaveAsCheckpointJson &&
          (this.commandJournalHandle?.commitSaveAsCheckpointJson ||
            this.commandJournalHandle?.commitSaveAsCheckpointToken)
          ? {
              restoreFromJournal: async (libraryIdentity: string): Promise<string | null> => {
                const jh = this.commandJournalHandle;
                if (!jh?.loadSaveAsLedgerJson) return null;
                await this.storagePort.hydrate(JOURNAL_NS_SAVE_AS, libraryIdentity);
                const raw = jh.loadSaveAsLedgerJson(libraryIdentity);
                const entries = parseSaveAsLedgerEntries(raw).filter(
                  (e) => e.key.workspace_id === config.workspaceId,
                );
                if (entries.length === 0) return null;
                return JSON.stringify({
                  version: 1,
                  revision: 0,
                  library_identity: libraryIdentity,
                  workspace_id: config.workspaceId,
                  entries: entries.map((e) => ({ key: e.key, command: e.command, seq: 0 })),
                });
              },
              prepareAndCommit: async (
                libraryIdentity: string,
                token: string,
                commandId: string,
                exportedLedgerJson: string,
              ) => {
                const jh = this.commandJournalHandle;
                if (
                  !jh?.prepareSaveAsCheckpointJson ||
                  (!jh.commitSaveAsCheckpointJson && !jh.commitSaveAsCheckpointToken)
                ) {
                  return;
                }
                await this.storagePort.hydrate(JOURNAL_NS_SAVE_AS, libraryIdentity);
                const parsedEntries = parseSaveAsLedgerEntries(exportedLedgerJson);
                const matched = parsedEntries.find((e) => e.command.command_id === commandId);
                const normalizedKey = matched?.key ?? {
                  workspace_id: config.workspaceId,
                  source_item_id: null,
                };
                const command = matched?.command ?? {
                  command_id: commandId,
                  source_item_id: normalizedKey.source_item_id,
                  new_name: "",
                  spec: {},
                  awaiting_reconcile: true,
                  reason: null,
                };

                // P0-3: On Save-As reconciliation, reuse an exact already-durable `(key, commandId)`
                // record instead of re-preparing and hitting Rust `Conflict`!
                if (jh.findSaveAsByCommandIdJson) {
                  const existingRaw = jh.findSaveAsByCommandIdJson(libraryIdentity, commandId);
                  if (existingRaw) {
                    const existing = JSON.parse(existingRaw) as {
                      key?: { workspace_id?: string; source_item_id?: string | null };
                      command?: { command_id?: string };
                    };
                    if (
                      existing.command?.command_id === commandId &&
                      existing.key?.workspace_id === normalizedKey.workspace_id &&
                      (existing.key?.source_item_id ?? null) === normalizedKey.source_item_id
                    ) {
                      return;
                    }
                  }
                }

                const ticket = jh.prepareSaveAsCheckpointJson(
                  libraryIdentity,
                  token,
                  JSON.stringify(normalizedKey),
                  JSON.stringify(command),
                );
                if (jh.commitSaveAsCheckpointToken) {
                  jh.commitSaveAsCheckpointToken(token);
                } else {
                  jh.commitSaveAsCheckpointJson!(ticket);
                }
                await this.storagePort.flushDurably(JOURNAL_NS_SAVE_AS, libraryIdentity);
              },
              settleFromExportedLedger: async (
                libraryIdentity: string,
                exportedLedgerJson: string,
              ) => {
                const jh = this.commandJournalHandle;
                if (!jh?.loadSaveAsLedgerJson || !jh.settleSaveAsCommand) return;
                await this.storagePort.hydrate(JOURNAL_NS_SAVE_AS, libraryIdentity);
                const liveEntries = parseSaveAsLedgerEntries(exportedLedgerJson);
                const liveIds = new Set(liveEntries.map((e) => e.command.command_id));
                const persistedEntries = parseSaveAsLedgerEntries(
                  jh.loadSaveAsLedgerJson(libraryIdentity),
                );
                let settledAny = false;
                for (const entry of persistedEntries) {
                  if (!liveIds.has(entry.command.command_id)) {
                    const removed = jh.settleSaveAsCommand(
                      libraryIdentity,
                      entry.key.workspace_id,
                      entry.key.source_item_id,
                      entry.command.command_id,
                    );
                    if (removed) settledAny = true;
                  }
                }
                if (settledAny) {
                  await this.storagePort.flushDurably(JOURNAL_NS_SAVE_AS, libraryIdentity);
                }
              },
            }
          : undefined;
        this.ledger = new SaveAsJournal(bundle.app as SaveAsAppHandle, this.ledgerStorage, journalMirror);
        try {
          await this.ledger.restore(() => this.app === bundle.app && !this.closed);
        } catch {
          this.saveAsLedgerRestoreFailed = true;
          this.saveAsLedgerRestoreError =
            "Pending Save As ledger could not be restored; Save As writes are blocked to prevent overwriting unrecovered state.";
          if (this.app === bundle.app) this.reportLedgerFailure();
        }
      } else {
        const restoreLedgerFn =
          bundle.app.restorePendingSaveAsLedgerJson ?? bundle.app.importPendingSaveAsLedgerJson;
        if (typeof restoreLedgerFn === "function" && this.activeLibraryIdentityKey) {
          try {
            const savedOpaqueLedger = await this.opaqueLedgerStorage.load(
              this.activeLibraryIdentityKey,
            );
            if (savedOpaqueLedger && savedOpaqueLedger.trim().length > 0) {
              restoreLedgerFn.call(bundle.app, savedOpaqueLedger);
            }
          } catch {
            this.saveAsLedgerRestoreFailed = true;
            this.saveAsLedgerRestoreError =
              "Pending Save As ledger could not be restored; View Editor writes are blocked to prevent overwriting unrecovered state.";
            if (this.app === bundle.app) this.reportLedgerFailure();
          }
        }
      }

      const persistedEntries = await this.commandJournal.loadWorkspace(config.workspaceId);
      if (this.closed || this.connectEpoch !== myConnectEpoch) {
        throw {
          code: "closed",
          message: "Web Worker runtime was closed or superseded during connect",
        } satisfies UiError;
      }
      this.restoredUnresolved.clear();
      for (const entry of persistedEntries) {
        this.restoredUnresolved.set(entry.command_id, entry);
      }

      const hasPlaybackBridge =
        bundle.playbackBridgeAvailable !== undefined ? bundle.playbackBridgeAvailable : true;

      this.publishMeta({
        mode: config.mode,
        hasPairedRemote: config.mode === "opfs_local" ? Boolean(config.hasPairedRemote) : false,
        remoteWritable: config.mode === "https_remote" ? (config.writable ?? true) : true,
        remoteManagementAuthorized:
          config.mode === "https_remote" ? Boolean(config.managementAuthorized) : false,
        opfsSupported: this.opfsSupported,
        opfsUnavailableReason: this.opfsUnavailableReason,
        activityBackendAvailable: false,
        hasPlaybackBridge,
      });

      const initialViewId = config.initialViewId ?? "recent_imports";
      let persistedWorkspaceJson: string | null = null;
      if (this.activeLibraryIdentityKey) {
        try {
          persistedWorkspaceJson = await this.workspaceStateStorage.load(
            this.activeLibraryIdentityKey,
          );
        } catch {
          persistedWorkspaceJson = null;
        }
      }

      const nodeId = config.nodeId ?? "web-worker";

      // P0-1: Single-owner `TroveUiCoordinatorHandle` when `openCoordinator` is exported!
      // NEVER open duplicate standalone connection / workspace / actionCenter / thumbnails /
      // view / mediaStage / inspector sessions alongside a coordinator.
      if (typeof bundle.app.openCoordinator === "function") {
        const coord = bundle.app.openCoordinator(persistedWorkspaceJson, null);
        this.coordinatorHandle = coord;
        if (import.meta.env.MODE === "ui-smoke") {
          if (!coord.startUiSmokeRecording || !coord.finishUiSmokeRecording) {
            throw new Error("Missing coordinator recording bindings");
          }
          await coord.startUiSmokeRecording();
          if (this.closed || this.connectEpoch !== myConnectEpoch) return this.snapshots.connection;
        }

        const connFacade = this.createCoordinatorConnectionFacade(coord);
        const connPump = this.startSessionPump("connection", "connection", connFacade, undefined, true);
        this.connectionPump = connPump;
        const connEnvelope = await connFacade.dispatchJson(JSON.stringify({ kind: "connect" }));
        if (this.closed || this.connectEpoch !== myConnectEpoch || !this.isActivePump(connPump)) {
          return this.snapshots.connection;
        }
        this.tryPublishRustEnvelope("connection", connEnvelope, connPump);
        if (
          this.connectEpoch !== myConnectEpoch ||
          this.snapshots.connection.phase === "unauthorized"
        ) {
          return this.snapshots.connection;
        }

        const wsFacade = this.createCoordinatorWorkspaceFacade(coord);
        const wsPump = this.startSessionPump("workspace", "workspace", wsFacade, undefined, true);
        this.workspacePump = wsPump;
        this.tryPublishRustEnvelope("workspace", wsFacade.snapshot(), wsPump);
        if (this.connectEpoch !== myConnectEpoch) return this.snapshots.connection;

        const firstPane = findFirstViewPaneInWorkspace(this.snapshots.workspace);
        if (firstPane) {
          this.primaryViewSessionId = firstPane.sessionId;
          this.primaryInspectorPaneId = firstPane.paneId;
        }

        const actFacade = this.createCoordinatorActionCenterFacade(coord);
        const actPump = this.startSessionPump("actions", "action_center", actFacade, undefined, true);
        this.actionCenterPump = actPump;
        this.tryPublishRustEnvelope("actions", actFacade.snapshot(), actPump);
        if (this.connectEpoch !== myConnectEpoch) return this.snapshots.connection;

        await this.reconcileRestoredCommands(config.workspaceId, actPump, myConnectEpoch);
        if (this.closed || this.connectEpoch !== myConnectEpoch) return this.snapshots.connection;

        const thumbFacade = this.createCoordinatorThumbnailsFacade(coord);
        if (thumbFacade) {
          const thumbPump = this.startSessionPump("thumbnails", "thumbnails", thumbFacade, undefined, true);
          this.thumbnailsPump = thumbPump;
          this.tryPublishRustEnvelope("thumbnails", thumbFacade.snapshot(), thumbPump);
          this.startCoordinatorThumbnailPendingWatcher(coord, thumbPump);
        }

        // Reconcile & mount ALL coordinator-owned view / media / inspector pane streams!
        await this.syncCoordinatorPanes();
        if (this.closed || this.connectEpoch !== myConnectEpoch) return this.snapshots.connection;

        await this.setupManagementDomains(
          config,
          bundle,
          connFacade,
          connPump,
          nodeId,
          readOnlyCeiling,
          myConnectEpoch,
        );
        return this.snapshots.connection;
      }

      // Legacy standalone fallback ONLY when `openCoordinator` is absent (never mixed!).
      // 1. Open and connect `TroveUiConnection`.
      const connectionHandle = bundle.app.openConnection();
      const connPump = this.startSessionPump("connection", "connection", connectionHandle);
      this.connectionPump = connPump;
      const connEnvelope = await connectionHandle.dispatchJson(JSON.stringify({ kind: "connect" }));
      if (this.closed || this.connectEpoch !== myConnectEpoch || !this.isActivePump(connPump)) {
        return this.snapshots.connection;
      }
      this.tryPublishRustEnvelope("connection", connEnvelope, connPump);
      if (
        this.connectEpoch !== myConnectEpoch ||
        this.snapshots.connection.phase === "unauthorized"
      ) {
        return this.snapshots.connection;
      }

      // 2. Open `TroveUiWorkspace`.
      let initialViewSessionId = "vs-1";
      let initialPrimaryPaneId = "pane-1";
      if (typeof bundle.app.openWorkspace === "function") {
        const wsHandle = bundle.app.openWorkspace(persistedWorkspaceJson);
        const wsPump = this.startSessionPump("workspace", "workspace", wsHandle);
        this.workspacePump = wsPump;
        this.tryPublishRustEnvelope("workspace", wsHandle.snapshot(), wsPump);
        const firstPane = findFirstViewPaneInWorkspace(this.snapshots.workspace);
        if (firstPane) {
          initialViewSessionId = firstPane.sessionId;
          initialPrimaryPaneId = firstPane.paneId;
        }
      } else {
        this.viewCounter += 1;
        initialViewSessionId = `web-view-${this.viewCounter}`;
        this.publishSyntheticReset(
          "workspace",
          createInitialWorkspaceSnapshot(config.workspaceId, initialViewSessionId, initialViewId),
        );
      }

      if (this.connectEpoch !== myConnectEpoch) {
        return this.snapshots.connection;
      }

      // 3. Open primary pane-local `TroveUiInspector`.
      this.primaryInspectorPaneId = initialPrimaryPaneId;
      const inspectorHandle = bundle.app.openInspector();
      const inspPump = this.startSessionPump(
        "inspector",
        `inspector:${initialPrimaryPaneId}`,
        inspectorHandle,
        initialPrimaryPaneId,
      );
      this.inspectorPumps.set(initialPrimaryPaneId, inspPump);
      this.tryPublishRustEnvelope("inspector", inspectorHandle.snapshot(), inspPump);
      if (this.connectEpoch !== myConnectEpoch) {
        return this.snapshots.connection;
      }

      // 4. Open shared `TroveUiActionCenter` and reconcile restored unresolved commands.
      const actionHandle = bundle.app.openActionCenter();
      const actPump = this.startSessionPump("actions", "action_center", actionHandle);
      this.actionCenterPump = actPump;
      this.tryPublishRustEnvelope("actions", actionHandle.snapshot(), actPump);
      if (this.connectEpoch !== myConnectEpoch) {
        return this.snapshots.connection;
      }

      await this.reconcileRestoredCommands(config.workspaceId, actPump, myConnectEpoch);
      if (this.closed || this.connectEpoch !== myConnectEpoch) {
        return this.snapshots.connection;
      }

      // 5. Open initial `TroveUiView` bound to the workspace's primary view session ID.
      this.primaryViewSessionId = initialViewSessionId;
      await this.openView(initialViewSessionId, initialViewId, null, null);
      if (this.closed || this.connectEpoch !== myConnectEpoch) {
        return this.snapshots.connection;
      }

      // 6. Open `TroveUiThumbnails` if exported.
      if (typeof bundle.app.openThumbnails === "function") {
        const thumbHandle = bundle.app.openThumbnails();
        const thumbPump = this.startSessionPump("thumbnails", "thumbnails", thumbHandle);
        this.thumbnailsPump = thumbPump;
        this.tryPublishRustEnvelope("thumbnails", thumbHandle.snapshot(), thumbPump);
      }

      // 7. Management domains (`Activity`, `Subscriptions`, `Routes`) — strictly fail-closed!
      await this.setupManagementDomains(
        config,
        bundle,
        connectionHandle,
        connPump,
        nodeId,
        readOnlyCeiling,
        myConnectEpoch,
      );

      return this.snapshots.connection;
    } catch (initError) {
      // Mid-init failure rollback: drain & release EVERY handle opened so far so zero UniFFI handles leak!
      if (!this.closed && this.connectEpoch === myConnectEpoch) {
        const rolledBack = this.detachActiveResources();
        await this.teardownDetachedResources(rolledBack, [], []);
      }
      throw initError;
    }
  }

  private async setupManagementDomains(
    config: WorkerConnectConfig,
    bundle: WorkerOpenedBundle,
    connectionHandle: WorkerSessionHandle,
    connPump: ActiveSessionPump,
    nodeId: string,
    readOnlyCeiling: boolean,
    myConnectEpoch: number,
  ): Promise<void> {
    let remoteMgmtVerified = false;
    let resolvedNodeId =
      (config.mode === "https_remote" && config.managementNodeId?.trim()) || nodeId;

    if (this.activityExecutor) {
      const executor = this.activityExecutor;
      const authProbe = await executor.verifyAuthorization();
      if (
        this.closed ||
        this.connectEpoch !== myConnectEpoch ||
        this.activityExecutor !== executor
      ) {
        await executor.close().catch(() => {});
        return;
      }

      if (!authProbe.ok) {
        this.activityExecutor = null;
        const mgmtExec = this.managementOpsExecutor;
        this.managementOpsExecutor = null;
        await Promise.resolve()
          .then(() => bundle.app.setManagementAuthorization?.(false, false, null))
          .catch(() => {});
        await executor.close().catch(() => {});
        await mgmtExec?.close().catch(() => {});
        if (this.closed || this.connectEpoch !== myConnectEpoch) return;

        this.publishMeta({
          ...this.meta,
          activityBackendAvailable: false,
        });
        const isAuthFailure =
          authProbe.error.code === "unauthenticated" ||
          authProbe.error.code === "permission_denied";
        const sanitizedProbeErr = sanitizeManagementUiError(
          authProbe.error.code,
          Boolean(authProbe.error.retryable),
        );
        this.publishSyntheticReset(
          "activity",
          createUnavailableActivitySnapshot(
            resolvedNodeId,
            config.workspaceId,
            isAuthFailure
              ? WEB_CAPABILITY_REASONS.REMOTE_MANAGEMENT_UNAUTHORIZED
              : sanitizedProbeErr.message || WEB_CAPABILITY_REASONS.ACTIVITY_UNAVAILABLE,
            isAuthFailure ? "unauthorized" : "backend_unavailable",
          ),
        );
      } else {
        if (authProbe.nodeId && authProbe.nodeId.trim().length > 0) {
          resolvedNodeId = authProbe.nodeId.trim();
        } else if (
          this.managementOpsExecutor &&
          !(config.mode === "https_remote" && config.managementNodeId?.trim())
        ) {
          // Resolve authoritative server `store.node_id` via `ListSubscriptionProviderGroups`
          // BEFORE opening `openSubscriptions` / `openRoutes` / `openActivity` (P1-1)!
          const nodeProbe = await this.managementOpsExecutor.probeNodeIdentity();
          if (this.closed || this.connectEpoch !== myConnectEpoch) {
            await executor.close().catch(() => {});
            return;
          }
          if (nodeProbe.ok && nodeProbe.nodeId) {
            resolvedNodeId = nodeProbe.nodeId;
          }
        }
        this.managementOpsExecutor?.setBoundNodeId(resolvedNodeId);

        if (typeof bundle.app.setManagementAuthorization === "function") {
          await bundle.app.setManagementAuthorization(false, true, resolvedNodeId);
          if (
            this.closed ||
            this.connectEpoch !== myConnectEpoch ||
            !this.isActivePump(connPump)
          ) {
            await executor.close().catch(() => {});
            return;
          }
          this.tryPublishRustEnvelope("connection", connectionHandle.snapshot(), connPump);
        }

        const remoteMgmtAuthorizedByRust =
          this.snapshots.connection.capabilities.remote_management;
        const canOpenRustActivity = typeof bundle.app.openActivity === "function";
        remoteMgmtVerified = remoteMgmtAuthorizedByRust;

        if (!remoteMgmtAuthorizedByRust || !canOpenRustActivity) {
          this.activityExecutor = null;
          await executor.close().catch(() => {});
          if (this.closed || this.connectEpoch !== myConnectEpoch) return;
          this.publishMeta({
            ...this.meta,
            activityBackendAvailable: false,
          });
          this.publishSyntheticReset(
            "activity",
            createUnavailableActivitySnapshot(
              resolvedNodeId,
              config.workspaceId,
              !remoteMgmtAuthorizedByRust
                ? WEB_CAPABILITY_REASONS.REMOTE_MANAGEMENT_UNAUTHORIZED
                : "Generated WASM bindings do not yet export TroveUiApp.openActivity; regenerate target/bindings/wasm.",
              !remoteMgmtAuthorizedByRust ? "management_unauthorized" : "backend_unavailable",
            ),
          );
        } else {
          // P0-2: Respect `readOnlyCeiling` fail-closed when opening Activity!
          const effectiveCanControlJobs = !readOnlyCeiling;
          const activityHandle = bundle.app.openActivity!(
            resolvedNodeId,
            effectiveCanControlJobs,
          );
          this.publishMeta({
            ...this.meta,
            activityBackendAvailable: true,
          });
          const actSessionPump = this.startSessionPump("activity", "activity", activityHandle);
          this.activityPump = actSessionPump;

          executor.attach(activityHandle, {
            onDeliveryError: (error) => {
              if (!this.isActivePump(actSessionPump)) return;
              this.publishLocalOverlay("activity", {
                ...this.snapshots.activity,
                last_error: error,
              });
            },
            onAuthRevoked: (err) => {
              if (!this.isActivePump(actSessionPump)) return;
              void Promise.resolve()
                .then(() => bundle.app.setManagementAuthorization?.(false, false, null))
                .catch(() => {});
              this.scheduleRevocation(
                "unauthorized",
                sanitizeManagementUiError(err.code, false),
              );
            },
          });

          this.tryPublishRustEnvelope("activity", activityHandle.snapshot(), actSessionPump);
          if (
            !this.closed &&
            this.connectEpoch === myConnectEpoch &&
            this.isActivePump(actSessionPump)
          ) {
            const loadEnv = await activityHandle.dispatchJson(
              JSON.stringify({
                kind: "load_jobs",
                status_filter: null,
                provider_filter: null,
                reset: true,
              }),
            );
            if (
              !this.closed &&
              this.connectEpoch === myConnectEpoch &&
              this.isActivePump(actSessionPump)
            ) {
              await this.waitForRows(actSessionPump, loadEnv);
            }
          }
        }
      }
    } else {
      let unavailableReason: string = WEB_CAPABILITY_REASONS.ACTIVITY_UNAVAILABLE;
      let reasonCode: ActivityUnavailableReasonCode = "backend_unavailable";
      if (config.mode === "opfs_local") {
        unavailableReason = WEB_CAPABILITY_REASONS.OPFS_ACTIVITY_UNAVAILABLE;
        reasonCode = "opfs_local_only";
      } else if (config.mode === "https_remote") {
        if (!(config.writable ?? true) && !config.managementAuthorized) {
          unavailableReason = WEB_CAPABILITY_REASONS.REMOTE_READONLY_ACTIVITY;
          reasonCode = "read_only_no_management";
        } else if (!config.managementAuthorized) {
          unavailableReason = WEB_CAPABILITY_REASONS.ACTIVITY_UNAVAILABLE;
          reasonCode = "management_unauthorized";
        }
      }
      this.publishSyntheticReset(
        "activity",
        createUnavailableActivitySnapshot(
          nodeId,
          config.workspaceId,
          unavailableReason,
          reasonCode,
        ),
      );
    }

    if (this.closed || this.connectEpoch !== myConnectEpoch) return;

    // Subscriptions & Routes sessions (`TroveUiSubscriptions`, `TroveUiRoutes`):
    // Strictly fail-closed when OPFS-only / read-only / unauthenticated / missing separate mgmt token!
    const canAttachMgmtOps =
      config.mode === "https_remote" &&
      remoteMgmtVerified &&
      this.managementOpsExecutor !== null;
    const canManageOps = canAttachMgmtOps && !readOnlyCeiling;

    if (!canAttachMgmtOps && this.managementOpsExecutor) {
      const unusedExec = this.managementOpsExecutor;
      this.managementOpsExecutor = null;
      await unusedExec.close().catch(() => {});
    }

    const mgmtUnavailableReason =
      config.mode === "opfs_local"
        ? WEB_CAPABILITY_REASONS.OPFS_REMOTE_MANAGEMENT
        : readOnlyCeiling
          ? WEB_CAPABILITY_REASONS.REMOTE_READONLY_WRITE
          : WEB_CAPABILITY_REASONS.REMOTE_MANAGEMENT_TOKEN_REQUIRED;

    // Sink 10b: Prefer unified Rust `TroveUiPortableManagement` (`openPortableManagementWithTransport`
    // or R3 host-claim `openPortableManagement`) when exported; otherwise attach legacy sessions.
    const hasPortableMgmt =
      canAttachMgmtOps &&
      this.managementOpsExecutor !== null &&
      (typeof bundle.app.openPortableManagementWithTransport === "function" ||
        typeof bundle.app.openPortableManagement === "function");

    if (hasPortableMgmt && this.managementOpsExecutor) {
      const exec = this.managementOpsExecutor;
      const mgmtHandle =
        typeof bundle.app.openPortableManagementWithTransport === "function"
          ? bundle.app.openPortableManagementWithTransport(
              resolvedNodeId,
              exec.createTransportCallback(),
            )
          : bundle.app.openPortableManagement!(resolvedNodeId);
      this.portableManagementHandle = mgmtHandle;
      exec.attachPortableManagement(mgmtHandle, {
        onSnapshotJson: (rawJson) => {
          if (this.portableManagementHandle === mgmtHandle) {
            this.publishPortableManagementSnapshotJson(rawJson);
          }
        },
        onAuthRevoked: (err) => {
          void Promise.resolve()
            .then(() => bundle.app.setManagementAuthorization?.(false, false, null))
            .catch(() => {});
          this.scheduleRevocation("unauthorized", sanitizeManagementUiError(err.code, false));
        },
      });
      this.publishPortableManagementSnapshotJson(mgmtHandle.snapshotJson());
      return;
    }

    if (
      canAttachMgmtOps &&
      this.managementOpsExecutor &&
      typeof bundle.app.openSubscriptions === "function"
    ) {
      const subHandle = bundle.app.openSubscriptions(resolvedNodeId, canManageOps);
      const subPump = this.startSessionPump("subscriptions", "subscriptions", subHandle);
      this.subscriptionsPump = subPump;
      this.managementOpsExecutor.attachSubscriptions(subHandle, {
        onSubscriptionsEnvelope: (env) => {
          this.tryPublishRustEnvelope("subscriptions", env, subPump);
        },
        onAuthRevoked: (err) => {
          void Promise.resolve()
            .then(() => bundle.app.setManagementAuthorization?.(false, false, null))
            .catch(() => {});
          this.scheduleRevocation("unauthorized", sanitizeManagementUiError(err.code, false));
        },
      });
      this.tryPublishRustEnvelope("subscriptions", subHandle.snapshot(), subPump);
    } else {
      this.publishSyntheticReset(
        "subscriptions",
        createUnavailableSubscriptionsSnapshot(
          resolvedNodeId,
          config.workspaceId,
          mgmtUnavailableReason,
        ),
      );
    }

    if (
      canAttachMgmtOps &&
      this.managementOpsExecutor &&
      typeof bundle.app.openRoutes === "function"
    ) {
      const routesHandle = bundle.app.openRoutes(resolvedNodeId, canManageOps);
      const routesPump = this.startSessionPump("routes", "routes", routesHandle);
      this.routesPump = routesPump;
      this.managementOpsExecutor.attachRoutes(routesHandle, {
        onRoutesEnvelope: (env) => {
          this.tryPublishRustEnvelope("routes", env, routesPump);
        },
        onAuthRevoked: (err) => {
          void Promise.resolve()
            .then(() => bundle.app.setManagementAuthorization?.(false, false, null))
            .catch(() => {});
          this.scheduleRevocation("unauthorized", sanitizeManagementUiError(err.code, false));
        },
      });
      this.tryPublishRustEnvelope("routes", routesHandle.snapshot(), routesPump);
    } else {
      this.publishSyntheticReset(
        "routes",
        createUnavailableRoutesSnapshot(resolvedNodeId, mgmtUnavailableReason),
      );
    }
  }

  private async disconnect(
    reason: "offline" | "unauthorized",
    message?: string,
  ): Promise<ConnectionSnapshot> {
    const err: UiError | null = message
      ? { code: reason === "unauthorized" ? "unauthenticated" : "unavailable", message }
      : null;
    return this.applyRevocation(reason, err);
  }

  private requireApp(): WorkerUiAppHandle {
    if (!this.app) {
      throw {
        code: "failed_precondition",
        message: "No active library connection in Web Worker",
      } satisfies UiError;
    }
    return this.app;
  }

  // -------------------------------------------------------------------------
  // Workspace Domain (`TroveUiWorkspace`)
  // -------------------------------------------------------------------------

  private publishPortableManagementSnapshotJson(rawJson: string): void {
    let parsed: Record<string, unknown>;
    try {
      parsed = JSON.parse(rawJson) as Record<string, unknown>;
    } catch {
      return;
    }
    if (parsed.subscriptions !== undefined) {
      const proj = parseAndSanitizeSubscriptionsSnapshot(JSON.stringify(parsed.subscriptions));
      this.publishLocalOverlay("subscriptions", proj.snapshot);
    }
    if (parsed.routes !== undefined) {
      const proj = parseAndSanitizeRoutesSnapshot(JSON.stringify(parsed.routes));
      this.publishLocalOverlay("routes", proj.snapshot);
    }
    if (parsed.activity !== undefined && !this.activityPump) {
      const matrix = this.currentCapabilities();
      const proj = parseAndProjectRustActivitySnapshot(JSON.stringify(parsed.activity), {
        canControlJobs: matrix.jobControls.allowed,
      });
      this.publishLocalOverlay("activity", proj.snapshot);
    }
  }

  private async dispatchWorkspace(
    intent: WorkspaceIntent,
    receipt: DispatchReceipt,
  ): Promise<WorkspaceSnapshot> {
    const pump = this.workspacePump;
    if (pump) {
      const envelope = await pump.handle.dispatchJson(JSON.stringify(intent));
      if (this.closed || !this.isActivePump(pump)) {
        throw { code: "cancelled", message: "WorkspaceSession was replaced or closed during dispatch" } satisfies UiError;
      }
      receipt.decisionJson = envelope.decisionJson ?? null;
      this.tryPublishRustEnvelope("workspace", envelope, pump);
      await this.syncWorkspacePanes(this.snapshots.workspace);
      return this.snapshots.workspace;
    }
    // Minimal navigation overlay only when a unit-test mock omits `openWorkspace`.
    const cur = this.snapshots.workspace;
    let next: WorkspaceSnapshot = cur;
    if (intent.kind === "select_fixed_bottom") next = { ...cur, active_fixed_entry: intent.entry };
    else if (intent.kind === "select_tab" && cur.tabs[intent.tab_id]) {
      const firstPane = collectWorkspacePanes(cur.tabs[intent.tab_id]!.root)[0];
      next = { ...cur, active_tab_id: intent.tab_id, active_fixed_entry: null, focused_pane_id: firstPane?.pane_id ?? cur.focused_pane_id };
    } else if (intent.kind === "focus_pane") next = { ...cur, focused_pane_id: intent.pane_id };
    else if (intent.kind === "activate_audio_pane") next = { ...cur, active_audio_pane_id: intent.pane_id };
    if (next !== cur) this.publishLocalOverlay("workspace", next);
    return this.snapshots.workspace;
  }

  // -------------------------------------------------------------------------
  // Single-Owner `TroveUiCoordinatorHandle` Facades & Pane Stream Sync (P0-1)
  // -------------------------------------------------------------------------

  private createCoordinatorConnectionFacade(coord: WorkerCoordinatorHandle): WorkerSessionHandle {
    let rev = 1n;
    const nextRev = () => ++rev;
    const snapFn = getRustFfiMethod(coord, "connection_snapshot_json");
    const statesFn = getRustFfiMethod(coord, "connection_states_json");
    const dispatchFn = getRustFfiMethod(coord, "dispatch_connection_json");
    const readSnap = (): WorkerSnapshotEnvelope => {
      const json = (snapFn?.() as string | undefined) ?? JSON.stringify(createInitialConnectionSnapshot());
      return { revision: rev, generation: extractJsonGeneration(json), json };
    };
    return {
      snapshot: readSnap,
      states: () =>
        wrapCoordinatorJsonStream(
          statesFn?.() as WorkerAsyncStream<string> | undefined,
          nextRev,
        ),
      async dispatchJson(intentJson: string) {
        const json = dispatchFn
          ? ((await dispatchFn(intentJson)) as string)
          : readSnap().json;
        return { revision: nextRev(), generation: extractJsonGeneration(json), json };
      },
      close: async () => ({ clean: true, errors: [] }),
    };
  }

  private createCoordinatorWorkspaceFacade(
    coord: WorkerCoordinatorHandle,
  ): WorkerWorkspaceSessionHandle {
    let rev = 1n;
    const nextRev = () => ++rev;
    const snapFn = getRustFfiMethod(coord, "workspace_snapshot_json");
    const statesFn = getRustFfiMethod(coord, "workspace_states_json");
    const dispatchFn = getRustFfiMethod(coord, "dispatch_workspace_json");
    const readJson = (): string =>
      (snapFn?.() as string | undefined) ?? JSON.stringify(createInitialWorkspaceSnapshot());
    return {
      snapshot: () => {
        const json = readJson();
        return { revision: rev, generation: extractJsonGeneration(json), json };
      },
      states: () =>
        wrapCoordinatorJsonStream(
          statesFn?.() as WorkerAsyncStream<string> | undefined,
          nextRev,
        ),
      async dispatchJson(intentJson: string) {
        const json = dispatchFn ? ((await dispatchFn(intentJson)) as string) : readJson();
        return { revision: nextRev(), generation: extractJsonGeneration(json), json };
      },
      persistJson: readJson,
      close: async () => ({ clean: true, errors: [] }),
    };
  }

  private createCoordinatorActionCenterFacade(
    coord: WorkerCoordinatorHandle,
  ): WorkerActionCenterSessionHandle {
    let rev = 1n;
    const nextRev = () => ++rev;
    const snapFn = getRustFfiMethod(coord, "action_center_snapshot_json");
    const statesFn = getRustFfiMethod(coord, "action_center_states_json");
    const dispatchFn = getRustFfiMethod(coord, "dispatch_action_json");
    const readJson = (): string =>
      (snapFn?.() as string | undefined) ?? JSON.stringify(createInitialActionCenterSnapshot());
    return {
      snapshot: () => {
        const json = readJson();
        return { revision: rev, generation: extractJsonGeneration(json), json };
      },
      states: () =>
        wrapCoordinatorJsonStream(
          statesFn?.() as WorkerAsyncStream<string> | undefined,
          nextRev,
        ),
      async dispatchJson(intentJson: string) {
        const json = dispatchFn ? ((await dispatchFn(intentJson)) as string) : readJson();
        return { revision: nextRev(), generation: extractJsonGeneration(json), json };
      },
      close: async () => ({ clean: true, errors: [] }),
    };
  }

  private createCoordinatorThumbnailsFacade(
    coord: WorkerCoordinatorHandle,
  ): WorkerThumbnailsSessionHandle | null {
    const snapFn = getRustFfiMethod(coord, "thumbnails_snapshot_json");
    const statesFn = getRustFfiMethod(coord, "thumbnails_states_json");
    const dispatchFn = getRustFfiMethod(coord, "dispatch_thumbnails_json");
    const pendingFn = getRustFfiMethod(coord, "thumbnails_pending_work_json");
    const completeFn = getRustFfiMethod(coord, "complete_thumbnail_work_json");
    const ackBatchFn = getRustFfiMethod(coord, "acknowledge_thumbnail_batch");
    if (!snapFn && !pendingFn && !completeFn) return null;

    let rev = 1n;
    const nextRev = () => ++rev;
    const readJson = (): string =>
      (snapFn?.() as string | undefined) ??
      JSON.stringify({ viewport_id: "coordinator", generation: 0, ready_leases: [], pending_work: [] });
    return {
      snapshot: () => {
        const json = readJson();
        return { revision: rev, generation: extractJsonGeneration(json), json };
      },
      states: () =>
        wrapCoordinatorJsonStream(
          statesFn?.() as WorkerAsyncStream<string> | undefined,
          nextRev,
        ),
      async dispatchJson(intentJson: string) {
        const json = dispatchFn ? ((await dispatchFn(intentJson)) as string) : readJson();
        return { revision: nextRev(), generation: extractJsonGeneration(json), json };
      },
      pendingWorkJson: () => (pendingFn?.() as string | undefined) ?? "[]",
      completeWorkJson: async (taskOrId: WorkerTaskRef | bigint, replyJson: string) => {
        const task: WorkerTaskRef =
          typeof taskOrId === "bigint"
            ? { sessionId: "", generation: 0n, taskId: taskOrId }
            : taskOrId;
        const json = completeFn
          ? ((await completeFn(task, replyJson)) as string)
          : readJson();
        const env: WorkerSnapshotEnvelope = {
          revision: nextRev(),
          generation: extractJsonGeneration(json),
          json,
        };
        return {
          disposition: "Accepted",
          state: { snapshot: env, unacknowledged: [] },
        };
      },
      acknowledgeWork: (task: WorkerTaskRef) => {
        if (!ackBatchFn) return true;
        return Number(ackBatchFn([task]) ?? 0) > 0;
      },
      close: async () => ({ clean: true, errors: [] }),
    };
  }

  private startCoordinatorThumbnailPendingWatcher(
    coord: WorkerCoordinatorHandle,
    thumbPump: ActiveSessionPump<WorkerThumbnailsSessionHandle>,
  ): void {
    const updatesFn = getRustFfiMethod(coord, "thumbnails_pending_updates_json");
    const pendingFn = getRustFfiMethod(coord, "thumbnails_pending_work_json");
    if (!updatesFn || !pendingFn) return;
    let stream: WorkerAsyncStream<string> | null = null;
    try {
      stream = updatesFn() as WorkerAsyncStream<string> | null;
    } catch {
      return;
    }
    if (!stream || typeof stream[Symbol.asyncIterator] !== "function") return;
    this.coordThumbPendingStream = stream;
    const drainNow = () => {
      if (this.closed || this.coordinatorHandle !== coord || !this.isActivePump(thumbPump)) return;
      try {
        const raw = pendingFn() as string;
        const directives = JSON.parse(raw) as ThumbnailPendingWorkDirective[];
        if (Array.isArray(directives) && directives.length > 0) {
          this.handleThumbnailsPendingWork(thumbPump, directives);
        }
      } catch {}
    };
    this.coordThumbPendingPump = (async () => {
      try {
        for await (const _ev of stream!) {
          if (this.closed || this.coordinatorHandle !== coord || !this.isActivePump(thumbPump)) break;
          drainNow();
        }
      } catch {
        // Closed on teardown
      }
    })();
    drainNow();
  }

  private createCoordinatorViewFacade(
    coord: WorkerCoordinatorHandle,
    paneId: string,
    sessionId: string,
  ): WorkerViewSessionHandle {
    let rev = 1n;
    const nextRev = () => ++rev;
    const snapFn = getRustFfiMethod(coord, "view_snapshot_json");
    const statesFn = getRustFfiMethod(coord, "view_states_json");
    const rowUpdatesFn = getRustFfiMethod(coord, "view_row_updates");
    const dispatchFn = getRustFfiMethod(coord, "dispatch_view_json");
    const readJson = (): string =>
      (snapFn?.(paneId) as string | undefined) ?? JSON.stringify(createInitialViewSnapshot(sessionId));
    return {
      snapshot: () => {
        const json = readJson();
        return { revision: rev, generation: extractJsonGeneration(json), json };
      },
      ...(rowUpdatesFn
        ? {
            rowUpdates: () => rowUpdatesFn(paneId) as WorkerAsyncStream<RowFrame>,
          }
        : {}),
      states: () =>
        wrapCoordinatorJsonStream(
          statesFn?.(paneId) as WorkerAsyncStream<string> | undefined,
          nextRev,
        ),
      async dispatchJson(intentJson: string) {
        const json = dispatchFn
          ? ((await dispatchFn(paneId, intentJson)) as string)
          : readJson();
        return { revision: nextRev(), generation: extractJsonGeneration(json), json };
      },
      close: async () => ({ clean: true, errors: [] }),
    };
  }

  private createCoordinatorMediaStageFacade(
    coord: WorkerCoordinatorHandle,
    paneId: string,
  ): WorkerMediaStageSessionHandle {
    let rev = 1n;
    const nextRev = () => ++rev;
    const snapFn = getRustFfiMethod(coord, "media_stage_snapshot_json");
    const statesFn = getRustFfiMethod(coord, "media_stage_states_json");
    const dispatchFn = getRustFfiMethod(coord, "dispatch_media_stage_json");
    const activeMediaFn = getRustFfiMethod(coord, "active_media_for_pane");
    const pendingFn = getRustFfiMethod(coord, "media_stage_pending_work_json");
    const completeFn = getRustFfiMethod(coord, "complete_media_stage_work_json");
    const ackFn = getRustFfiMethod(coord, "acknowledge_media_stage_work");
    const readJson = (): string =>
      (snapFn?.(paneId) as string | undefined) ?? JSON.stringify(createInitialMediaStageSnapshot(paneId));
    return {
      snapshot: () => {
        const json = readJson();
        return { revision: rev, generation: extractJsonGeneration(json), json };
      },
      states: () =>
        wrapCoordinatorJsonStream(
          statesFn?.(paneId) as WorkerAsyncStream<string> | undefined,
          nextRev,
        ),
      async dispatchJson(intentJson: string) {
        const json = dispatchFn
          ? ((await dispatchFn(paneId, intentJson)) as string)
          : readJson();
        return { revision: nextRev(), generation: extractJsonGeneration(json), json };
      },
      activeMedia: () => (activeMediaFn?.(paneId) as WorkerLibraryMediaHandle | null | undefined) ?? null,
      pendingWorkJson: () => (pendingFn?.(paneId) as string | undefined) ?? "[]",
      completeWorkJson: async (taskOrId: WorkerTaskRef | bigint, replyJson: string) => {
        const task: WorkerTaskRef =
          typeof taskOrId === "bigint"
            ? { sessionId: "", generation: 0n, taskId: taskOrId }
            : taskOrId;
        const json = completeFn
          ? ((await completeFn(paneId, task, replyJson)) as string)
          : readJson();
        const env: WorkerSnapshotEnvelope = {
          revision: nextRev(),
          generation: extractJsonGeneration(json),
          json,
        };
        return {
          disposition: "Accepted",
          state: { snapshot: env, unacknowledged: [] },
        };
      },
      acknowledgeWork: (task: WorkerTaskRef) => {
        if (!ackFn) return true;
        return Boolean(ackFn(paneId, task));
      },
      close: async () => ({ clean: true, errors: [] }),
    };
  }

  private createCoordinatorInspectorFacade(
    coord: WorkerCoordinatorHandle,
    paneId: string,
  ): WorkerSessionHandle {
    let rev = 1n;
    const nextRev = () => ++rev;
    const snapFn = getRustFfiMethod(coord, "inspector_snapshot_json");
    const statesFn = getRustFfiMethod(coord, "inspector_states_json");
    const dispatchFn = getRustFfiMethod(coord, "dispatch_inspector_json");
    const readJson = (): string =>
      (snapFn?.(paneId) as string | undefined) ?? JSON.stringify(createInitialInspectorSnapshot());
    return {
      snapshot: () => {
        const json = readJson();
        return { revision: rev, generation: extractJsonGeneration(json), json };
      },
      states: () =>
        wrapCoordinatorJsonStream(
          statesFn?.(paneId) as WorkerAsyncStream<string> | undefined,
          nextRev,
        ),
      async dispatchJson(intentJson: string) {
        const json = dispatchFn
          ? ((await dispatchFn(paneId, intentJson)) as string)
          : readJson();
        return { revision: nextRev(), generation: extractJsonGeneration(json), json };
      },
      close: async () => ({ clean: true, errors: [] }),
    };
  }

  private refreshCoordinatorPaneMappings(ws: WorkspaceSnapshot): void {
    this.coordViewPaneBySessionId.clear();
    this.coordViewSessionByPaneId.clear();
    for (const tab of Object.values(ws.tabs ?? {})) {
      for (const pane of collectWorkspacePanes(tab.root)) {
        if (pane.kind.kind === "view") {
          const sid = pane.kind.session_id || pane.pane_id;
          this.coordViewPaneBySessionId.set(sid, pane.pane_id);
          this.coordViewSessionByPaneId.set(pane.pane_id, sid);
        }
      }
    }
  }

  /**
   * Single-owner `TroveUiCoordinatorHandle` pane reconciliation & stream attachment (P0-1).
   * Serialized so concurrent workspace updates never race spawning or retiring pane pumps.
   */
  private syncCoordinatorPanes(): Promise<PaneReconcileSummary | null> {
    const run = this.coordReconcileQueue.then(async () => {
      const coord = this.coordinatorHandle;
      if (this.closed || !coord) return null;
      const myEpoch = this.connectEpoch;
      const reconcileFn = getRustFfiMethod(coord, "reconcile_panes_json");
      if (!reconcileFn) return null;

      const summaryRaw = (await reconcileFn()) as string;
      if (this.closed || this.connectEpoch !== myEpoch || this.coordinatorHandle !== coord) {
        return null;
      }
      const summary = JSON.parse(summaryRaw) as PaneReconcileSummary;

      // Stop pumps for retired panes cleanly BEFORE refreshing mappings (ws snapshot
      // already removed retired panes, so old `coordViewSessionByPaneId` is needed here!).
      const stopRetiredPumps: Promise<void>[] = [];
      for (const paneId of summary.retired_view_panes ?? []) {
        const sid = this.coordViewSessionByPaneId.get(paneId) ?? paneId;
        const pump = this.viewPumps.get(sid) ?? this.viewPumps.get(paneId);
        if (pump) {
          this.viewPumps.delete(pump.sessionKey ?? sid);
          this.viewSnapshots.delete(pump.sessionKey ?? sid);
          pump.cancelling = true;
          stopRetiredPumps.push(this.finalizeStoppedPump(pump, []));
        }
      }
      for (const paneId of summary.retired_media_panes ?? []) {
        const pump = this.mediaStagePumps.get(paneId);
        if (pump) {
          this.mediaStagePumps.delete(paneId);
          this.mediaStageSnapshots.delete(paneId);
          this.settledMediaTaskIds.delete(paneId);
          pump.cancelling = true;
          stopRetiredPumps.push(this.finalizeStoppedPump(pump, []));
        }
      }
      for (const paneId of summary.retired_inspector_panes ?? []) {
        const pump = this.inspectorPumps.get(paneId);
        if (pump) {
          this.inspectorPumps.delete(paneId);
          this.inspectorSnapshots.delete(paneId);
          pump.cancelling = true;
          stopRetiredPumps.push(this.finalizeStoppedPump(pump, []));
        }
      }
      if (stopRetiredPumps.length > 0) {
        await Promise.allSettled(stopRetiredPumps);
      }
      if (this.closed || this.connectEpoch !== myEpoch || this.coordinatorHandle !== coord) {
        return summary;
      }

      const wsSnapFn = getRustFfiMethod(coord, "workspace_snapshot_json");
      if (wsSnapFn && this.workspacePump) {
        try {
          const wsJson = wsSnapFn() as string;
          const wsParsed = JSON.parse(wsJson) as WorkspaceSnapshot;
          this.refreshCoordinatorPaneMappings(wsParsed);
        } catch {
          this.refreshCoordinatorPaneMappings(this.snapshots.workspace);
        }
      } else {
        this.refreshCoordinatorPaneMappings(this.snapshots.workspace);
      }

      // Determine all active panes from coordinator topology snapshot union newly spawned panes.
      const activeViewPanes = new Set<string>(summary.spawned_view_panes ?? []);
      const activeMediaPanes = new Set<string>(summary.spawned_media_panes ?? []);
      const activeInspectorPanes = new Set<string>(summary.spawned_inspector_panes ?? []);
      const coordSnapFn = getRustFfiMethod(coord, "snapshot_json");
      if (coordSnapFn) {
        try {
          const topo = JSON.parse(coordSnapFn() as string) as CoordinatorSnapshot;
          for (const pid of topo.active_view_pane_ids ?? []) activeViewPanes.add(pid);
          for (const pid of topo.active_media_pane_ids ?? []) activeMediaPanes.add(pid);
          for (const pid of topo.active_inspector_pane_ids ?? []) activeInspectorPanes.add(pid);
        } catch {}
      }

      // Mount coordinator-backed View pumps
      const hasViewSnap = Boolean(getRustFfiMethod(coord, "view_snapshot_json"));
      if (hasViewSnap) {
        for (const paneId of activeViewPanes) {
          let sid = this.coordViewSessionByPaneId.get(paneId) ?? paneId;
          try {
            const snap = JSON.parse(
              getRustFfiMethod(coord, "view_snapshot_json")!(paneId) as string,
            ) as ViewSessionSnapshot;
            if (snap.session_id) {
              sid = snap.session_id;
              this.coordViewSessionByPaneId.set(paneId, sid);
              this.coordViewPaneBySessionId.set(sid, paneId);
            }
          } catch {}
          if (!this.primaryViewSessionId) this.primaryViewSessionId = sid;
          if (!this.viewPumps.has(sid)) {
            const facade = this.createCoordinatorViewFacade(coord, paneId, sid);
            const pump = this.startSessionPump("view", `coord:view:${paneId}`, facade, sid, true);
            this.viewPumps.set(sid, pump);
            const initialEnv = facade.snapshot();
            this.tryPublishRustEnvelope("view", initialEnv, pump);
            const viewSnap = this.viewSnapshots.get(sid);
            if (viewSnap?.phase?.phase === "idle") {
              try {
                const detached = new Promise<void>((resolve) => {
                  this.cancelCoordinatorPageWait = resolve;
                });
                const page = facade.dispatchJson(
                  JSON.stringify({ kind: "request_page", direction: { direction: "initial" } }),
                ).then((pageEnv) => {
                  if (!this.closed && this.connectEpoch === myEpoch && this.isActivePump(pump)) {
                    return this.waitForRows(pump, pageEnv);
                  }
                });
                await Promise.race([page, detached]);
              } catch {
                // The view stream can still publish after a failed initial request.
              } finally {
                this.cancelCoordinatorPageWait = null;
              }
              if (this.closed || this.connectEpoch !== myEpoch || this.coordinatorHandle !== coord) {
                return summary;
              }
            }
          }
        }
      }

      // Mount coordinator-backed MediaStage pumps
      const hasMediaSnap = Boolean(getRustFfiMethod(coord, "media_stage_snapshot_json"));
      if (hasMediaSnap) {
        for (const paneId of activeMediaPanes) {
          if (!this.mediaStagePumps.has(paneId)) {
            const facade = this.createCoordinatorMediaStageFacade(coord, paneId);
            const pump = this.startSessionPump(
              "mediaStage",
              `coord:media_stage:${paneId}`,
              facade,
              paneId,
              true,
            );
            this.mediaStagePumps.set(paneId, pump);
            this.tryPublishRustEnvelope("mediaStage", facade.snapshot(), pump);
          }
        }
      }

      // Mount coordinator-backed Inspector pumps
      const hasInspSnap = Boolean(getRustFfiMethod(coord, "inspector_snapshot_json"));
      if (hasInspSnap) {
        for (const paneId of activeInspectorPanes) {
          if (!this.inspectorPumps.has(paneId)) {
            const facade = this.createCoordinatorInspectorFacade(coord, paneId);
            const pump = this.startSessionPump(
              "inspector",
              `coord:inspector:${paneId}`,
              facade,
              paneId,
              true,
            );
            this.inspectorPumps.set(paneId, pump);
            this.tryPublishRustEnvelope("inspector", facade.snapshot(), pump);
          }
        }
      }

      return summary;
    });
    this.coordReconcileQueue = run.then(
      () => undefined,
      () => undefined,
    );
    return run;
  }

  /**
   * Sink 1: Delegate pane lifecycle reconciliation to Rust `TroveUiCoordinatorHandle.reconcile_panes_json`
   * (with thin active-pane hydration only when running against legacy mocks without `openCoordinator`).
   */
  private async syncWorkspacePanes(ws: WorkspaceSnapshot): Promise<void> {
    if (this.closed || !this.app) return;
    if (this.coordinatorHandle) {
      await this.syncCoordinatorPanes();
      return;
    }
    const myEpoch = this.connectEpoch;
    this.pruneOrphanedPaneSessions(ws);
    const activeTab = ws.tabs[ws.active_tab_id];
    if (!activeTab || ws.active_fixed_entry) return;
    for (const pane of collectWorkspacePanes(activeTab.root)) {
      if (this.closed || this.connectEpoch !== myEpoch) return;
      if (pane.kind.kind === "view") {
        const sid = pane.kind.session_id;
        const vid = pane.kind.context.view_id;
        if (!this.viewPumps.has(sid) && vid && vid !== "subscriptions" && !vid.startsWith("batch:")) {
          const ctx = pane.kind.context;
          await this.openView(sid, vid, null, {
            ...(ctx.layout !== undefined ? { layout: ctx.layout } : {}),
            ...(ctx.query_override_json !== undefined ? { query_override_json: ctx.query_override_json } : {}),
            ...(ctx.column_path ? { column_path: ctx.column_path } : {}),
            ...(ctx.selection !== undefined ? { selection: ctx.selection } : {}),
            ...(ctx.anchor !== undefined ? { anchor: ctx.anchor } : {}),
          }).catch(() => {});
        }
      } else if (
        pane.kind.kind === "media" &&
        pane.kind.binding != null &&
        !this.mediaStagePumps.has(pane.pane_id) &&
        typeof this.app?.openMediaStage === "function"
      ) {
        await this.openMediaStage(pane.pane_id, activeTab.tab_id).catch(() => {});
      }
    }
  }

  private computeWorkspaceLayout(
    bounds: LayoutRect,
    chrome?: Partial<LayoutChrome>,
  ): ComputedLayout {
    const mergedChrome: LayoutChrome = { ...DEFAULT_LAYOUT_CHROME, ...chrome };
    if (this.workspacePump && typeof this.workspacePump.handle.computeLayoutJson === "function") {
      const chromeJson = chrome ? JSON.stringify(mergedChrome) : null;
      const raw = this.workspacePump.handle.computeLayoutJson(
        bounds.width,
        bounds.height,
        chromeJson,
      );
      return JSON.parse(raw) as ComputedLayout;
    }

    const ws = this.snapshots.workspace;
    const activeTab = ws.tabs[ws.active_tab_id] ?? Object.values(ws.tabs)[0];
    if (!activeTab) {
      return {
        content_bounds: bounds,
        panes: {},
        dividers: [],
        degradation: {
          any_search_collapsed: false,
          any_list_columns_collapsed: false,
          any_ancestor_columns_collapsed: false,
          stacked_subtrees: [],
        },
      };
    }
    return computeFallbackLayout(activeTab, bounds, mergedChrome);
  }

  // -------------------------------------------------------------------------
  // Multi-Pane View Domain (`TroveUiView`)
  // -------------------------------------------------------------------------

  private async openView(
    requestedSessionId: string | undefined,
    viewId: string,
    spec: ViewSpec | null,
    context: ViewOpenContext | null,
  ): Promise<ViewSessionSnapshot> {
    const app = this.requireApp();
    if (this.coordinatorHandle) {
      await this.syncCoordinatorPanes();
      const targetSid = requestedSessionId ?? this.primaryViewSessionId ?? "vs-1";
      const existingPump =
        this.viewPumps.get(targetSid) ??
        (this.coordViewSessionByPaneId.has(targetSid)
          ? this.viewPumps.get(this.coordViewSessionByPaneId.get(targetSid)!)
          : undefined);
      if (existingPump) {
        if (spec) {
          const env = await existingPump.handle.dispatchJson(
            JSON.stringify({
              kind: "change_query",
              spec: normalizeViewSpec(spec),
              query_override: context?.query_override ?? null,
            }),
          );
          await this.waitForRows(existingPump, env);
        }
        return this.viewSnapshots.get(existingPump.sessionKey ?? targetSid) ?? this.snapshots.view;
      }
      return this.viewSnapshots.get(targetSid) ?? this.snapshots.view;
    }
    const myConnectEpoch = this.connectEpoch;
    const errors: string[] = [];
    const drained: string[] = [];

    const isLegacyReplace = requestedSessionId === undefined;
    let sessionId: string;
    if (isLegacyReplace) {
      if (this.primaryViewSessionId) {
        sessionId = this.primaryViewSessionId;
      } else {
        this.viewCounter += 1;
        sessionId = `web-view-${this.viewCounter}`;
        this.primaryViewSessionId = sessionId;
      }
    } else {
      sessionId = requestedSessionId;
      if (!this.primaryViewSessionId) {
        this.primaryViewSessionId = sessionId;
      }
    }

    // Per-slot monotonic token prevents same-connection concurrent open/replace/close races (P1-3).
    const mySlotToken = ++this.nextSlotToken;
    this.viewSlotTokens.set(sessionId, mySlotToken);

    const existing = this.viewPumps.get(sessionId) ?? null;
    if (existing) {
      this.viewPumps.delete(sessionId);
      existing.cancelling = true;
      await this.stopSessionPump(existing, errors, drained);
    }

    if (
      this.closed ||
      this.connectEpoch !== myConnectEpoch ||
      this.app !== app ||
      this.viewSlotTokens.get(sessionId) !== mySlotToken
    ) {
      throw {
        code: "cancelled",
        message: "ViewSession open was superseded or closed before opening",
      } satisfies UiError;
    }

    const specJson = spec ? JSON.stringify(normalizeViewSpec(spec)) : null;
    const handle =
      context && typeof app.openViewWithContext === "function"
        ? await app.openViewWithContext(sessionId, viewId, specJson, JSON.stringify(context))
        : await app.openView(sessionId, viewId, specJson);

    if (
      this.closed ||
      this.connectEpoch !== myConnectEpoch ||
      this.app !== app ||
      this.viewSlotTokens.get(sessionId) !== mySlotToken
    ) {
      await handle.close().catch(() => {});
      this.backend.releaseReference?.(handle);
      throw {
        code: "cancelled",
        message: "ViewSession open was superseded or closed during open_view",
      } satisfies UiError;
    }

    const displaced = this.viewPumps.get(sessionId) ?? null;
    if (displaced) {
      this.viewPumps.delete(sessionId);
      displaced.cancelling = true;
      this.trackTeardown(this.stopSessionPump(displaced, [], []));
    }

    const pump = this.startSessionPump("view", sessionId, handle, sessionId);
    this.viewPumps.set(sessionId, pump);
    this.tryPublishRustEnvelope("view", handle.snapshot(), pump);
    if (
      this.closed ||
      this.connectEpoch !== myConnectEpoch ||
      this.viewSlotTokens.get(sessionId) !== mySlotToken ||
      !this.isActivePump(pump)
    ) {
      return this.viewSnapshots.get(sessionId) ?? this.snapshots.view;
    }

    // Request initial page if not already restored via `openViewWithContext`.
    if (!(context && typeof app.openViewWithContext === "function")) {
      const firstPageEnvelope = await handle.dispatchJson(
        JSON.stringify({ kind: "request_page", direction: { direction: "initial" } }),
      );
      if (
        this.closed ||
        this.connectEpoch !== myConnectEpoch ||
        this.viewSlotTokens.get(sessionId) !== mySlotToken ||
        !this.isActivePump(pump)
      ) {
        return this.viewSnapshots.get(sessionId) ?? this.snapshots.view;
      }
      await this.waitForRows(pump, firstPageEnvelope);
    }

    return this.viewSnapshots.get(sessionId) ?? this.snapshots.view;
  }

  private async openBatchView(
    sessionId: string,
    batchContext: BatchViewOpenContext,
  ): Promise<ViewSessionSnapshot> {
    const app = this.requireApp();
    if (this.coordinatorHandle) {
      await this.syncCoordinatorPanes();
      const existingPump =
        this.viewPumps.get(sessionId) ??
        (this.coordViewSessionByPaneId.has(sessionId)
          ? this.viewPumps.get(this.coordViewSessionByPaneId.get(sessionId)!)
          : undefined);
      if (existingPump) {
        const env = await existingPump.handle.dispatchJson(
          JSON.stringify({ kind: "set_batch_context", context: batchContext }),
        );
        await this.waitForRows(existingPump, env);
        return this.viewSnapshots.get(existingPump.sessionKey ?? sessionId) ?? this.snapshots.view;
      }
      return this.viewSnapshots.get(sessionId) ?? this.snapshots.view;
    }
    const myConnectEpoch = this.connectEpoch;
    const mySlotToken = ++this.nextSlotToken;
    this.viewSlotTokens.set(sessionId, mySlotToken);

    const existing = this.viewPumps.get(sessionId);
    if (existing) {
      this.viewPumps.delete(sessionId);
      existing.cancelling = true;
      await this.stopSessionPump(existing, [], []);
    }
    if (
      this.closed ||
      this.connectEpoch !== myConnectEpoch ||
      this.app !== app ||
      this.viewSlotTokens.get(sessionId) !== mySlotToken
    ) {
      throw {
        code: "cancelled",
        message: "Batch ViewSession open was superseded or closed",
      } satisfies UiError;
    }

    let handle: WorkerViewSessionHandle;
    if (typeof app.openBatchViewJson === "function") {
      handle = await app.openBatchViewJson(sessionId, JSON.stringify(batchContext));
    } else if (typeof app.openBatchViewWithContext === "function") {
      handle = await app.openBatchViewWithContext(
        sessionId,
        batchContext.run_command_id,
        [...batchContext.work_ids],
        [...(batchContext.batch_member_ids ?? [])],
        [...(batchContext.pending_sync_file_ids ?? [])],
      );
    } else if (typeof app.openBatchView === "function") {
      handle = await app.openBatchView(
        sessionId,
        batchContext.run_command_id,
        [...batchContext.work_ids],
      );
    } else {
      throw new HostCapabilityError(
        "unsupported",
        "Generated WASM bindings do not export TroveUiApp.openBatchView",
      );
    }

    if (
      this.closed ||
      this.connectEpoch !== myConnectEpoch ||
      this.app !== app ||
      this.viewSlotTokens.get(sessionId) !== mySlotToken
    ) {
      await handle.close().catch(() => {});
      this.backend.releaseReference?.(handle);
      throw {
        code: "cancelled",
        message: "Batch ViewSession was superseded or closed during open_batch_view",
      } satisfies UiError;
    }

    const pump = this.startSessionPump("view", sessionId, handle, sessionId);
    this.viewPumps.set(sessionId, pump);
    this.tryPublishRustEnvelope("view", handle.snapshot(), pump);
    return this.viewSnapshots.get(sessionId) ?? this.snapshots.view;
  }

  private async closeViewSession(sessionId: string): Promise<null> {
    const myCloseToken = ++this.nextSlotToken;
    this.viewSlotTokens.set(sessionId, myCloseToken);
    const existing = this.viewPumps.get(sessionId) ?? null;
    this.viewPumps.delete(sessionId);
    this.viewSnapshots.delete(sessionId);
    if (existing) {
      await this.stopSessionPump(existing, [], []);
    }
    if (this.viewSlotTokens.get(sessionId) === myCloseToken) {
      if (this.primaryViewSessionId === sessionId) {
        this.primaryViewSessionId = this.viewPumps.keys().next().value ?? null;
      }
      if (existing) {
        const cursor = this.getOrCreateCursor("view", sessionId);
        const closedSnap: ViewSessionSnapshot = {
          ...createInitialViewSnapshot(sessionId),
          phase: { phase: "closed" },
        };
        cursor.rustRevision += 1n;
        cursor.overlaySeq = 0;
        this.enqueueSnapshotEmit({
          type: "snapshot",
          domain: "view",
          sessionKey: sessionId,
          handleId: existing.handleId,
          sessionInstanceId: existing.handleId,
          generation: toSafeWireNumber(cursor.rustGeneration),
          revision: toSafeWireNumber(cursor.rustRevision),
          rustGeneration: cursor.rustGeneration.toString(10),
          rustRevision: cursor.rustRevision.toString(10),
          overlaySeq: 0,
          snapshot: closedSnap,
        });
      }
    }
    return null;
  }

  private resolveViewPump(sessionId?: string): ActiveSessionPump<WorkerViewSessionHandle> {
    // P1-4: When an explicit `sessionId` is supplied, REQUIRE an exact match —
    // NEVER fall back to an unrelated View pane!
    if (sessionId !== undefined) {
      const exact = this.viewPumps.get(sessionId);
      if (exact) return exact;
      const mappedSid = this.coordViewSessionByPaneId.get(sessionId);
      if (mappedSid) {
        const byPane = this.viewPumps.get(mappedSid);
        if (byPane) return byPane;
      }
      throw new HostCapabilityError(
        "not_found",
        `ViewSession "${sessionId}" is not open`,
      );
    }
    if (this.primaryViewSessionId) {
      const primary = this.viewPumps.get(this.primaryViewSessionId);
      if (primary) return primary;
    }
    const fallback = this.viewPumps.values().next().value;
    if (fallback) return fallback;
    throw {
      code: "failed_precondition",
      message: "No active ViewSession in Web Worker",
    } satisfies UiError;
  }

  private async dispatchView(
    sessionId: string | undefined,
    intent: WebViewIntent,
    receipt?: DispatchReceipt,
  ): Promise<ViewSessionSnapshot> {
    const rawKind = (intent as { readonly kind?: string }).kind;
    if (rawKind === "set_read_only_ceiling" || rawKind === "set_write_authorization") {
      throw new HostCapabilityError(
        "permission_denied",
        `Host-only permission intent "${rawKind}" cannot be dispatched from UI thread`,
      );
    }

    const matrix = this.currentCapabilities();
    if (
      (intent.kind === "enter_search" ||
        intent.kind === "submit_search" ||
        intent.kind === "update_search_text") &&
      !matrix.search.allowed
    ) {
      throw {
        code: "failed_precondition",
        message: matrix.search.reason ?? WEB_CAPABILITY_REASONS.OFFLINE_SEARCH,
      } satisfies UiError;
    }
    if (intent.kind === "re_randomize_rule" && !matrix.editView.allowed) {
      throw new HostCapabilityError(
        "permission_denied",
        matrix.editView.reason ?? WEB_CAPABILITY_REASONS.OFFLINE_WRITE,
      );
    }

    if (intent.kind === "set_available_width" && this.viewPumps.size === 0) {
      return (sessionId ? this.viewSnapshots.get(sessionId) : undefined) ?? this.snapshots.view;
    }

    const pump = this.resolveViewPump(sessionId);
    const wireIntent = normalizeViewIntentForWire(intent);
    const envelope = await pump.handle.dispatchJson(JSON.stringify(wireIntent));
    if (this.closed || !this.isActivePump(pump)) {
      throw {
        code: "cancelled",
        message: "ViewSession was replaced or closed during dispatch",
      } satisfies UiError;
    }
    await this.waitForRows(pump, envelope);
    if (receipt) receipt.decisionJson = envelope.decisionJson ?? null;
    return (
      (pump.sessionKey ? this.viewSnapshots.get(pump.sessionKey) : undefined) ??
      this.snapshots.view
    );
  }

  private async setViewportAnchor(
    sessionId: string | undefined,
    anchor: ViewportAnchorState,
  ): Promise<ViewSessionSnapshot> {
    if (this.viewPumps.size === 0) {
      return (sessionId ? this.viewSnapshots.get(sessionId) : undefined) ?? this.snapshots.view;
    }
    const pump = this.resolveViewPump(sessionId);
    const visibleRowIds =
      anchor.visible_row_ids && anchor.visible_row_ids.length > 0
        ? [...anchor.visible_row_ids]
        : [anchor.first_visible_row_id];

    const envelope =
      typeof pump.handle.setViewportAnchor === "function"
        ? await pump.handle.setViewportAnchor(
            anchor.first_visible_row_id,
            visibleRowIds,
            anchor.pixel_offset,
          )
        : await pump.handle.dispatchJson(
            JSON.stringify({
              kind: "set_visible",
              first_visible_row_id: anchor.first_visible_row_id,
              visible_row_ids: visibleRowIds,
            }),
          );
    if (this.closed || !this.isActivePump(pump)) {
      throw {
        code: "cancelled",
        message: "ViewSession was replaced or closed during set_viewport_anchor",
      } satisfies UiError;
    }
    await this.waitForRows(pump, envelope);
    return (
      (pump.sessionKey ? this.viewSnapshots.get(pump.sessionKey) : undefined) ??
      this.snapshots.view
    );
  }

  private async reloadViewDefinition(
    sessionId: string | undefined,
    viewId: string,
  ): Promise<ViewSessionSnapshot> {
    const app = this.requireApp();
    const pump = this.resolveViewPump(sessionId);
    if (typeof app.resolveViewReferenceJson === "function") {
      try {
        const resolvedRaw = await app.resolveViewReferenceJson(viewId);
        const resolved = JSON.parse(resolvedRaw) as {
          readonly spec?: ViewSpec;
          readonly definition_version?: ItemVersion | null;
        };
        if (resolved.spec) {
          const envelope = await pump.handle.dispatchJson(
            JSON.stringify({
              kind: "change_query",
              spec: normalizeViewSpec(resolved.spec),
              query_override: null,
            }),
          );
          if (!this.closed && this.isActivePump(pump)) {
            await this.waitForRows(pump, envelope);
          }
          return (
            (pump.sessionKey ? this.viewSnapshots.get(pump.sessionKey) : undefined) ??
            this.snapshots.view
          );
        }
      } catch {
        // Fall back to `apply_refresh`
      }
    }
    return this.dispatchView(sessionId, { kind: "apply_refresh" });
  }

  private async dispatchViewRowAction(
    sessionId: string,
    rowId: string,
    actionKey: string,
    commandId?: string,
    payloadJson?: string | null,
    presentedTarget?: {
      readonly rowId: string;
      readonly itemId?: string | null;
      readonly workId?: string | null;
      readonly bindingJson?: string | null;
    },
  ): Promise<ActionCenterSnapshot> {
    const authoritativeCategory = AUTHORITATIVE_ACTION_CATEGORIES[actionKey];
    if (!authoritativeCategory) {
      throw new HostCapabilityError(
        "permission_denied",
        `Row action "${actionKey}" is not allowed by the Web host action allowlist`,
      );
    }
    const matrix = this.currentCapabilities();
    if (authoritativeCategory === "work_write" && !matrix.canWrite) {
      throw new HostCapabilityError(
        "permission_denied",
        matrix.rateWork.reason ?? WEB_CAPABILITY_REASONS.OFFLINE_WRITE,
      );
    }
    if (authoritativeCategory === "config_manage" && !matrix.remoteManagement.allowed) {
      throw new HostCapabilityError(
        "permission_denied",
        matrix.remoteManagement.reason ?? WEB_CAPABILITY_REASONS.REMOTE_MANAGEMENT_UNAUTHORIZED,
      );
    }
    if (authoritativeCategory === "task_control" && !matrix.jobControls.allowed) {
      throw new HostCapabilityError(
        "permission_denied",
        matrix.jobControls.reason ?? WEB_CAPABILITY_REASONS.OPFS_LOCAL_MANAGEMENT,
      );
    }

    const viewPump = this.resolveViewPump(sessionId);
    const acPump = this.actionCenterPump;
    if (!acPump) {
      throw {
        code: "failed_precondition",
        message: "No active ActionCenter in Web Worker",
      } satisfies UiError;
    }

    // Use the UI-presented `UiRowActionTarget` verbatim (NEVER fabricate from the
    // worker's newer `viewSnapshots`, so Rust stale-target `VersionChanged` checks work!).
    const target: WorkerUiRowActionTarget = {
      rowId: presentedTarget?.rowId ?? rowId,
      itemId: presentedTarget?.itemId ?? null,
      workId: presentedTarget?.workId ?? null,
      bindingJson: presentedTarget?.bindingJson ?? null,
    };

    const cmdId = commandId && commandId.trim().length > 0 ? commandId : generateUuidV7();
    if (this.coordinatorHandle) {
      const viewEnv = await viewPump.handle.dispatchJson(
        JSON.stringify({
          kind: "run_action",
          action_key: actionKey,
          row_id: rowId,
          command_id: cmdId,
          ...(payloadJson ? { payload: JSON.parse(payloadJson) } : {}),
        }),
      );
      if (!this.closed && this.isActivePump(viewPump)) {
        await this.waitForRows(viewPump, viewEnv);
      }
      return this.snapshots.actions;
    }

    let envelope: WorkerSnapshotEnvelope;
    if (typeof acPump.handle.dispatchViewRowAction === "function") {
      envelope = await acPump.handle.dispatchViewRowAction(
        viewPump.handle,
        target,
        actionKey,
        cmdId,
        payloadJson ?? null,
      );
    } else if (this.app && typeof this.app.dispatchViewRowAction === "function") {
      envelope = await this.app.dispatchViewRowAction(
        viewPump.handle,
        target,
        actionKey,
        cmdId,
        payloadJson ?? null,
      );
    } else if (typeof viewPump.handle.runActionJson === "function") {
      const viewEnv = await viewPump.handle.runActionJson(
        actionKey,
        rowId,
        cmdId,
        payloadJson ?? null,
      );
      if (!this.closed && this.isActivePump(viewPump)) {
        await this.waitForRows(viewPump, viewEnv);
      }
      return this.snapshots.actions;
    } else {
      throw new HostCapabilityError(
        "unsupported",
        "Generated WASM bindings do not export dispatchViewRowAction",
      );
    }

    if (this.closed || !this.isActivePump(acPump)) {
      throw {
        code: "cancelled",
        message: "ActionCenter was replaced or closed during dispatch_view_row_action",
      } satisfies UiError;
    }
    this.tryPublishRustEnvelope("actions", envelope, acPump);
    return this.snapshots.actions;
  }

  private async listViews(): Promise<ListedViewsResult> {
    const app = this.requireApp();
    const raw = await app.listViewsJson();
    const parsed = JSON.parse(raw) as ListedViewsResult;
    return {
      builtin: (parsed.builtin ?? []).map((item) => ({
        ...item,
        spec: normalizeViewSpec(item.spec),
      })),
      persisted: (parsed.persisted ?? []).map((rec) => ({
        ...rec,
        spec: normalizeViewSpec(rec.spec),
      })),
    };
  }

  // -------------------------------------------------------------------------
  // Multi-Pane MediaStage Domain (`TroveUiMediaStage`)
  // -------------------------------------------------------------------------

  private findWorkspaceMediaPaneState(paneId: string): {
    readonly tabId: string;
    readonly pane: Extract<Pane["kind"], { kind: "media" }>;
  } | null {
    for (const tab of Object.values(this.snapshots.workspace.tabs)) {
      for (const pane of collectWorkspacePanes(tab.root)) {
        if (pane.pane_id === paneId && pane.kind.kind === "media") {
          return { tabId: tab.tab_id, pane: pane.kind };
        }
      }
    }
    return null;
  }

  private ensureMediaStagePump(
    paneId: string,
    tabId?: string | null,
  ): { readonly pump: ActiveSessionPump<WorkerMediaStageSessionHandle>; readonly newlyOpened: boolean } {
    const existing = this.mediaStagePumps.get(paneId);
    if (existing) return { pump: existing, newlyOpened: false };

    if (this.coordinatorHandle) {
      const facade = this.createCoordinatorMediaStageFacade(this.coordinatorHandle, paneId);
      const pump = this.startSessionPump(
        "mediaStage",
        `coord:media_stage:${paneId}`,
        facade,
        paneId,
        true,
      );
      this.mediaStagePumps.set(paneId, pump);
      this.tryPublishRustEnvelope("mediaStage", facade.snapshot(), pump);
      return { pump, newlyOpened: false };
    }

    const app = this.requireApp();
    if (typeof app.openMediaStage !== "function") {
      throw new HostCapabilityError(
        "unsupported",
        "Generated WASM bindings do not export TroveUiApp.openMediaStage",
      );
    }
    const mySlotToken = ++this.nextSlotToken;
    this.mediaStageSlotTokens.set(paneId, mySlotToken);
    const handle = app.openMediaStage(paneId);
    const wsMediaInfo = this.findWorkspaceMediaPaneState(paneId);
    const effectiveTabId = tabId ?? wsMediaInfo?.tabId ?? this.snapshots.workspace.active_tab_id;
    if (this.workspacePump && effectiveTabId && typeof handle.bindWorkspace === "function") {
      try {
        handle.bindWorkspace(this.workspacePump.handle, effectiveTabId, true);
      } catch {
        // Ignore bind error if tabId not yet in workspace
      }
    }
    const pump = this.startSessionPump("mediaStage", `media_stage:${paneId}`, handle, paneId);
    this.mediaStagePumps.set(paneId, pump);
    this.tryPublishRustEnvelope("mediaStage", handle.snapshot(), pump);
    return { pump, newlyOpened: true };
  }

  /**
   * P1-8: When opening an empty `TroveUiMediaStage` for a persisted workspace
   * media pane that carries a saved `binding` + `position_ms`, dispatch Rust
   * `MediaStageIntent::RestoreTarget` automatically so restored playback state
   * arms `restore_pending_position_ms` cleanly!
   */
  private async restorePersistedMediaPaneIfEmpty(
    paneId: string,
    pump: ActiveSessionPump<WorkerMediaStageSessionHandle>,
  ): Promise<void> {
    const snap = this.mediaStageSnapshots.get(paneId);
    if (snap?.current_target != null) return;
    const wsMedia = this.findWorkspaceMediaPaneState(paneId);
    if (!wsMedia?.pane.binding) return;
    const b = wsMedia.pane.binding;
    if (!b.file_id || !b.expected_hash) return;

    const env = await pump.handle.dispatchJson(
      JSON.stringify({
        kind: "restore_target",
        target: {
          row_id: b.row_id ?? b.file_id,
          work_id: b.work_id ?? null,
          artifact_id: b.artifact_id ?? null,
          binding_id: b.binding_id ?? null,
          file_id: b.file_id,
          expected_hash: b.expected_hash,
          expected_size: b.expected_size,
          alias_occurrence: b.alias_occurrence ?? null,
          title: b.title,
          media_kind: b.media_kind,
        },
        position_ms: Math.max(0, Math.round(wsMedia.pane.position_ms ?? 0)),
      }),
    );
    if (!this.closed && this.isActivePump(pump)) {
      this.tryPublishRustEnvelope("mediaStage", env, pump);
      if (wsMedia.pane.user_muted) {
        const muteEnv = await pump.handle.dispatchJson(
          JSON.stringify({ kind: "set_user_muted", muted: true }),
        );
        if (!this.closed && this.isActivePump(pump)) {
          this.tryPublishRustEnvelope("mediaStage", muteEnv, pump);
        }
      }
      if (typeof wsMedia.pane.volume === "number" && wsMedia.pane.volume !== 1) {
        const volEnv = await pump.handle.dispatchJson(
          JSON.stringify({ kind: "set_volume", volume: wsMedia.pane.volume }),
        );
        if (!this.closed && this.isActivePump(pump)) {
          this.tryPublishRustEnvelope("mediaStage", volEnv, pump);
        }
      }
    }
  }

  private async openMediaStage(paneId: string, tabId: string | null): Promise<MediaStageSnapshot> {
    const { pump, newlyOpened } = this.ensureMediaStagePump(paneId, tabId);
    if (newlyOpened) {
      await this.restorePersistedMediaPaneIfEmpty(paneId, pump).catch(() => {});
    }
    return (
      this.mediaStageSnapshots.get(paneId) ??
      createInitialMediaStageSnapshot(pump.sessionKey ?? paneId)
    );
  }

  private async dispatchMediaStage(
    paneId: string,
    intent: MediaStageIntent,
    receipt?: DispatchReceipt,
  ): Promise<MediaStageSnapshot> {
    if (intent.kind === "close") {
      await this.closeMediaStage(paneId);
      return createRevokedMediaStageSnapshot(paneId, null, true);
    }
    const { pump, newlyOpened } = this.ensureMediaStagePump(paneId);
    if (newlyOpened && intent.kind !== "open_target" && intent.kind !== "restore_target") {
      await this.restorePersistedMediaPaneIfEmpty(paneId, pump).catch(() => {});
    }
    const envelope = await pump.handle.dispatchJson(JSON.stringify(intent));
    if (this.closed || !this.isActivePump(pump)) {
      throw {
        code: "cancelled",
        message: "MediaStageSession was replaced or closed during dispatch",
      } satisfies UiError;
    }
    if (receipt) receipt.decisionJson = envelope.decisionJson ?? null;
    this.tryPublishRustEnvelope("mediaStage", envelope, pump);
    return this.mediaStageSnapshots.get(paneId) ?? createInitialMediaStageSnapshot(paneId);
  }

  private async openMediaSequenceFromView(
    paneId: string,
    sessionId: string,
    rowId: string,
    memberIndex: number | null,
  ): Promise<MediaStageSnapshot> {
    const app = this.requireApp();
    if (this.coordinatorHandle) {
      await this.syncCoordinatorPanes();
      const stagePump = this.mediaStagePumps.get(paneId);
      if (stagePump) {
        this.tryPublishRustEnvelope("mediaStage", stagePump.handle.snapshot(), stagePump);
      }
      const existingSnap = this.mediaStageSnapshots.get(paneId);
      if (existingSnap?.current_target) {
        return existingSnap;
      }
      const viewSnap = this.viewSnapshots.get(sessionId) ?? this.snapshots.view;
      if (viewSnap.resolved_media && typeof viewSnap.resolved_media === "object") {
        return this.dispatchMediaStage(paneId, {
          kind: "open_target",
          target: viewSnap.resolved_media as MediaStageIntent extends { kind: "open_target"; target: infer T } ? T : never,
        });
      }
      return existingSnap ?? createInitialMediaStageSnapshot(paneId);
    }
    const viewPump = this.resolveViewPump(sessionId);
    const { pump: stagePump } = this.ensureMediaStagePump(paneId);

    if (typeof app.openMediaSequenceFromView === "function") {
      const envelope = await app.openMediaSequenceFromView(
        stagePump.handle,
        viewPump.handle,
        rowId,
        memberIndex,
        null,
        null,
      );
      if (this.closed || !this.isActivePump(stagePump)) {
        throw {
          code: "cancelled",
          message: "MediaStageSession was replaced or closed during open_media_sequence_from_view",
        } satisfies UiError;
      }
      this.tryPublishRustEnvelope("mediaStage", envelope, stagePump);
      return this.mediaStageSnapshots.get(paneId) ?? createInitialMediaStageSnapshot(paneId);
    }

    // Fallback when mock backend omits `openMediaSequenceFromView`: use view's `resolved_media`.
    const viewSnap = this.viewSnapshots.get(sessionId) ?? this.snapshots.view;
    if (viewSnap.resolved_media && typeof viewSnap.resolved_media === "object") {
      return this.dispatchMediaStage(paneId, {
        kind: "open_target",
        target: viewSnap.resolved_media as MediaStageIntent extends { kind: "open_target"; target: infer T } ? T : never,
      });
    }
    return this.mediaStageSnapshots.get(paneId) ?? createInitialMediaStageSnapshot(paneId);
  }

  private async closeMediaStage(paneId: string): Promise<null> {
    const myCloseToken = ++this.nextSlotToken;
    this.mediaStageSlotTokens.set(paneId, myCloseToken);
    const existing = this.mediaStagePumps.get(paneId) ?? null;
    this.mediaStagePumps.delete(paneId);
    this.mediaStageSnapshots.delete(paneId);
    this.settledMediaTaskIds.delete(paneId);
    if (existing) {
      await this.stopMediaStagePump(existing, [], []);
    }
    // P1-3: Only emit synthetic closed snapshot if NO newer reopen superseded this slot!
    if (this.mediaStageSlotTokens.get(paneId) === myCloseToken) {
      if (existing) {
        const cursor = this.getOrCreateCursor("mediaStage", paneId);
        cursor.rustRevision += 1n;
        cursor.overlaySeq = 0;
        this.enqueueSnapshotEmit({
          type: "snapshot",
          domain: "mediaStage",
          sessionKey: paneId,
          handleId: existing.handleId,
          sessionInstanceId: existing.handleId,
          generation: toSafeWireNumber(cursor.rustGeneration),
          revision: toSafeWireNumber(cursor.rustRevision),
          rustGeneration: cursor.rustGeneration.toString(10),
          rustRevision: cursor.rustRevision.toString(10),
          overlaySeq: 0,
          snapshot: createRevokedMediaStageSnapshot(paneId, null, true),
        });
      } else {
        this.publishSyntheticReset(
          "mediaStage",
          createRevokedMediaStageSnapshot(paneId, null, true),
          paneId,
        );
      }
    }
    return null;
  }

  private async settleMediaStageWork(
    paneId: string,
    taskId: string,
    reply: Readonly<Record<string, unknown>>,
  ): Promise<MediaStageSnapshot | null> {
    // P1-6: If Worker is awaiting real main-thread settlement for `(paneId, taskId)`,
    // resolve the waiter so `settleMediaStageDirectives` / `stopMediaStagePump` delivers
    // the exact real reply to Rust `completeWorkJson` exactly once!
    const ackKey = `${paneId}:${taskId}`;
    const waiter = this.pendingMediaHostAcks.get(ackKey);
    if (waiter) {
      this.pendingMediaHostAcks.delete(ackKey);
      clearTimeout(waiter.timer);
      waiter.resolve(reply);
      return this.mediaStageSnapshots.get(paneId) ?? null;
    }

    const pump = this.mediaStagePumps.get(paneId);
    if (!pump || typeof pump.handle.completeWorkJson !== "function") return null;
    let settled = this.settledMediaTaskIds.get(paneId);
    if (!settled) {
      settled = new Set<string>();
      this.settledMediaTaskIds.set(paneId, settled);
    }
    settled.add(taskId);
    let matchedDirective: {
      readonly session_id?: string;
      readonly generation?: number | string | bigint;
      readonly task_id: number | string;
    } = { task_id: taskId };
    if (typeof pump.handle.pendingWorkJson === "function") {
      try {
        const pending = JSON.parse(pump.handle.pendingWorkJson()) as MediaStagePendingWorkDirective[];
        const found = Array.isArray(pending)
          ? pending.find((d) => String(d.task_id) === taskId)
          : undefined;
        if (found) matchedDirective = found;
      } catch {
        // Fall back to bare task_id
      }
    }
    const env = await settleHostWorkDirective(
      pump.handle,
      matchedDirective,
      JSON.stringify(reply),
    );
    if (env && !this.closed && this.isActivePump(pump)) {
      this.tryPublishRustEnvelope("mediaStage", env, pump);
    }
    return this.mediaStageSnapshots.get(paneId) ?? null;
  }

  /**
   * P1-7: Read one bounded byte chunk directly from Rust `TroveUiMediaStage.activeMedia()`
   * honoring `TroveMediaSession.reserveResource("Compressed")` & `readAt(...)`.
   */
  private async readMediaStageChunk(
    paneId: string,
    mediaGeneration: number,
    offset: number,
    length: number,
  ): Promise<MediaStageChunkResult> {
    const pump = this.mediaStagePumps.get(paneId);
    const snap = this.mediaStageSnapshots.get(paneId);
    if (!pump || !snap || !snap.current_target) {
      throw new HostCapabilityError("not_found", `MediaStage "${paneId}" has no active media`);
    }
    if (snap.media_generation !== mediaGeneration) {
      throw new HostCapabilityError("cancelled", "MediaStage target generation changed");
    }
    const activeMedia = pump.handle.activeMedia?.() ?? null;
    if (!activeMedia || typeof activeMedia.media !== "function") {
      throw new HostCapabilityError(
        "unavailable",
        "Active Rust media session is not ready for byte reads",
      );
    }
    const info = activeMedia.info?.();
    const mimeType =
      info?.mediaType ??
      (snap.current_target.media_kind === "video"
        ? "video/mp4"
        : snap.current_target.media_kind === "audio"
          ? "audio/mpeg"
          : "image/png");
    const totalBytes = Number(info?.size ?? snap.current_target.expected_size ?? 0);
    const clampedLen = Math.max(0, Math.min(256 * 1024, Math.min(length, totalBytes - offset)));
    if (clampedLen <= 0) {
      return {
        bytes: new Uint8Array(0),
        offset,
        totalBytes,
        eof: true,
        mimeType,
        mediaGeneration,
      };
    }

    const session = activeMedia.media();
    const sessionSnap = session.snapshot();
    const liveGen =
      typeof sessionSnap.generation === "bigint"
        ? sessionSnap.generation
        : BigInt(sessionSnap.generation);
    let lease: WorkerMediaLeaseHandle | null = null;
    let task: WorkerMediaReadTaskHandle | null = null;
    let buffer: WorkerMediaBufferHandle | null = null;
    try {
      if (typeof session.reserveResource === "function") {
        lease = session.reserveResource(liveGen, "Compressed", BigInt(clampedLen), "Visible");
      }
      task = session.readAt(liveGen, BigInt(offset), clampedLen, "Visible");
      buffer = await task.wait();
      const actualLen = buffer.length();
      const bytes = new Uint8Array(actualLen);
      if (actualLen > 0) {
        buffer.copyInto(bytes);
      }
      return {
        bytes,
        offset,
        totalBytes,
        eof: offset + actualLen >= totalBytes || actualLen < clampedLen,
        mimeType,
        mediaGeneration,
      };
    } finally {
      if (buffer) this.backend.releaseReference?.(buffer);
      if (task) this.backend.releaseReference?.(task);
      if (lease) {
        try {
          lease.finish();
        } catch {
          // Ignore lease finish failure
        }
        this.backend.releaseReference?.(lease);
      }
    }
  }

  /**
   * P1-7: Load bounded playable bytes directly from Rust `TroveUiMediaStage.activeMedia()`
   * so `<WorkspaceShell />` media panes render real images, audio, and video without placeholders.
   */
  private async loadMediaStageAsset(
    paneId: string,
    mediaGeneration: number,
    maxBytes = 64 * 1024 * 1024,
  ): Promise<MediaStageAssetResult> {
    const pump = this.mediaStagePumps.get(paneId);
    const snap = this.mediaStageSnapshots.get(paneId);
    if (!pump || !snap || !snap.current_target) {
      throw new HostCapabilityError("not_found", `MediaStage "${paneId}" has no active media`);
    }
    if (snap.media_generation !== mediaGeneration) {
      throw new HostCapabilityError("cancelled", "MediaStage target generation changed");
    }

    let activeMedia = pump.handle.activeMedia?.() ?? null;
    let openedTempMedia: WorkerLibraryMediaHandle | null = null;
    try {
      if (!activeMedia && this.app && typeof this.app.openMediaTarget === "function") {
        const target = snap.current_target;
        openedTempMedia = (await this.app.openMediaTarget({
          itemId: target.file_id,
          entryId: target.binding_id ?? target.row_id,
          displayName: target.title,
          expectedHash: target.expected_hash,
          expectedSize: BigInt(Math.max(0, target.expected_size)),
          mediaType:
            target.media_kind === "video"
              ? "video/mp4"
              : target.media_kind === "audio"
                ? "audio/mpeg"
                : "image/png",
        })) as WorkerLibraryMediaHandle;
        activeMedia = openedTempMedia;
      }

      if (!activeMedia || typeof activeMedia.media !== "function") {
        throw new HostCapabilityError(
          "unavailable",
          "Active Rust media session is unavailable for playback",
        );
      }
      const info = activeMedia.info?.();
      const mimeType =
        info?.mediaType ??
        (snap.current_target.media_kind === "video"
          ? "video/mp4"
          : snap.current_target.media_kind === "audio"
            ? "audio/mpeg"
            : "image/png");
      const targetSize = Number(info?.size ?? snap.current_target.expected_size ?? 0);
      if (targetSize > maxBytes) {
        throw new HostCapabilityError(
          "invalid_argument",
          `Media size (${targetSize} bytes) exceeds bounded Worker asset load ceiling (${maxBytes} bytes)`,
        );
      }

      const session = activeMedia.media();
      const bytes = await this.readBoundedMediaSessionBytes(session, targetSize, "Visible");
      if (
        this.closed ||
        !this.isActivePump(pump) ||
        this.mediaStageSnapshots.get(paneId)?.media_generation !== mediaGeneration
      ) {
        throw new HostCapabilityError("cancelled", "MediaStage target changed during asset read");
      }

      return {
        bytes,
        totalBytes: bytes.byteLength,
        mimeType,
        fileId: snap.current_target.file_id,
        mediaGeneration,
      };
    } finally {
      if (openedTempMedia) {
        try {
          openedTempMedia.beginClose?.();
        } catch {
          // Ignore beginClose error
        }
        await openedTempMedia.close?.().catch(() => {});
        this.backend.releaseReference?.(openedTempMedia);
      }
    }
  }

  // -------------------------------------------------------------------------
  // Pane-Local Inspector Domain (`TroveUiInspector`)
  // -------------------------------------------------------------------------

  private ensureInspectorPump(paneId?: string): ActiveSessionPump {
    const targetPaneId = paneId ?? this.primaryInspectorPaneId;
    const existing = this.inspectorPumps.get(targetPaneId);
    if (existing) return existing;

    if (this.coordinatorHandle) {
      const facade = this.createCoordinatorInspectorFacade(this.coordinatorHandle, targetPaneId);
      const pump = this.startSessionPump(
        "inspector",
        `coord:inspector:${targetPaneId}`,
        facade,
        targetPaneId,
        true,
      );
      this.inspectorPumps.set(targetPaneId, pump);
      this.tryPublishRustEnvelope("inspector", facade.snapshot(), pump);
      return pump;
    }

    const app = this.requireApp();
    const handle = app.openInspector();
    const pump = this.startSessionPump(
      "inspector",
      `inspector:${targetPaneId}`,
      handle,
      targetPaneId,
    );
    this.inspectorPumps.set(targetPaneId, pump);
    this.tryPublishRustEnvelope("inspector", handle.snapshot(), pump);
    return pump;
  }

  private async dispatchInspector(
    paneId: string | undefined,
    intent: InspectorIntent,
    receipt: DispatchReceipt,
  ): Promise<InspectorSnapshot> {
    const pump = this.ensureInspectorPump(paneId);
    const envelope = await pump.handle.dispatchJson(
      JSON.stringify(normalizeInspectorIntentForWire(intent)),
    );
    if (this.closed || !this.isActivePump(pump)) {
      throw {
        code: "cancelled",
        message: "InspectorSession was replaced or closed during dispatch",
      } satisfies UiError;
    }
    receipt.decisionJson = envelope.decisionJson ?? null;
    this.tryPublishRustEnvelope("inspector", envelope, pump);
    return (
      (pump.sessionKey ? this.inspectorSnapshots.get(pump.sessionKey) : undefined) ??
      this.snapshots.inspector
    );
  }

  private async closeInspectorPane(paneId: string): Promise<null> {
    const existing = this.inspectorPumps.get(paneId) ?? null;
    this.inspectorPumps.delete(paneId);
    this.inspectorSnapshots.delete(paneId);
    if (existing) {
      await this.stopSessionPump(existing, [], []);
    }
    return null;
  }

  // -------------------------------------------------------------------------
  // Wave 3C Coordinator & Dual-Journal RPCs (Sinks 1–3, 5, 9b, 10a)
  // -------------------------------------------------------------------------

  private lookupWorkRatingContext(workId: string): WorkRatingContext | null {
    const fn =
      getRustFfiMethod(this.coordinatorHandle, "resolve_work_rating_context_json") ??
      getRustFfiMethod(this.app, "resolve_work_rating_context_json");
    if (!fn) return null;
    const raw = fn(workId);
    if (typeof raw !== "string" || raw.length === 0) return null;
    const parsed = JSON.parse(raw) as WorkRatingContext;
    return hasNonEmptyVersion(parsed.expected_version)
      ? { ...parsed, work_id: workId, expected_version: normalizeItemVersion(parsed.expected_version) }
      : null;
  }

  private async openMediaFromView(
    tabId: string,
    viewPaneId: string,
    target: MediaOpenTarget,
  ): Promise<string | null> {
    if (!this.coordinatorHandle?.openMediaFromViewJson) return null;
    const mediaPaneId = await this.coordinatorHandle.openMediaFromViewJson(
      tabId,
      viewPaneId,
      JSON.stringify(target),
    );
    await this.syncCoordinatorPanes();
    if (this.workspacePump && !this.closed) {
      this.tryPublishRustEnvelope("workspace", this.workspacePump.handle.snapshot(), this.workspacePump);
    }
    if (mediaPaneId && !this.closed) {
      const stagePump = this.mediaStagePumps.get(mediaPaneId);
      if (stagePump) {
        this.tryPublishRustEnvelope("mediaStage", stagePump.handle.snapshot(), stagePump);
      }
    }
    return mediaPaneId ?? null;
  }

  private async reconcilePanes(): Promise<PaneReconcileSummary | null> {
    if (!this.coordinatorHandle) return null;
    return this.syncCoordinatorPanes();
  }

  private async reportPaneThumbnailRange(
    paneId: string,
    visibleStart: number,
    visibleEnd: number,
    prefetchPad: number,
    derivationKind: ThumbnailDerivationKind,
    pixelTier: ThumbnailPixelTier,
  ): Promise<null> {
    if (!this.coordinatorHandle?.reportPaneThumbnailRange) {
      throw new HostCapabilityError("unsupported", "TroveUiCoordinatorHandle does not expose report_pane_thumbnail_range");
    }
    await this.coordinatorHandle.reportPaneThumbnailRange(
      paneId,
      visibleStart,
      visibleEnd,
      prefetchPad,
      JSON.stringify(derivationKind),
      JSON.stringify(pixelTier),
    );
    return null;
  }

  private async loadListColumnPreferences(viewKey: string): Promise<ListColumnPreferences | null> {
    if (this.app?.loadListColumnPreferencesJson) {
      await this.storagePort.hydrate(JOURNAL_NS_COLUMN_PREFS, viewKey);
      const raw = this.app.loadListColumnPreferencesJson(viewKey);
      return raw ? (JSON.parse(raw) as ListColumnPreferences) : null;
    }
    return this.commandJournal.loadColumnPreferences(viewKey);
  }

  private async saveListColumnPreferences(
    viewKey: string,
    prefs: ListColumnPreferences,
  ): Promise<null> {
    if (this.app?.saveListColumnPreferencesJson) {
      await this.storagePort.hydrate(JOURNAL_NS_COLUMN_PREFS, viewKey);
      this.app.saveListColumnPreferencesJson(viewKey, JSON.stringify(prefs));
      await this.storagePort.flushDurably(JOURNAL_NS_COLUMN_PREFS, viewKey);
      return null;
    }
    await this.commandJournal.saveColumnPreferences(viewKey, prefs);
    return null;
  }

  private async findPendingSaveAsByCommandId(commandId: string): Promise<unknown | null> {
    const id = this.app?.saveAsLibraryIdentity?.();
    if (!id) return null;
    return this.commandJournal.findSaveAsByCommandId(id, commandId);
  }

  private validateActionIntentGate(intent: ActionIntent): void {
    if (intent.kind === "set_read_only_ceiling") {
      throw new HostCapabilityError(
        "permission_denied",
        "Host-only intent `set_read_only_ceiling` cannot be dispatched from UI thread",
      );
    }

    const matrix = this.currentCapabilities();

    if (intent.kind === "rate_work" || intent.kind === "dispatch_undo") {
      if (!matrix.canWrite) {
        throw new HostCapabilityError(
          "permission_denied",
          matrix.rateWork.reason ?? WEB_CAPABILITY_REASONS.OFFLINE_WRITE,
        );
      }
      return;
    }

    if (intent.kind === "dispatch") {
      const authoritativeCategory = AUTHORITATIVE_ACTION_CATEGORIES[intent.action_key];
      if (!authoritativeCategory) {
        throw new HostCapabilityError(
          "permission_denied",
          `Action "${intent.action_key}" is not allowed by the Web host action allowlist`,
        );
      }

      if (authoritativeCategory === "work_write" && !matrix.canWrite) {
        throw new HostCapabilityError(
          "permission_denied",
          matrix.rateWork.reason ?? WEB_CAPABILITY_REASONS.OFFLINE_WRITE,
        );
      }
      if (authoritativeCategory === "config_manage") {
        if (intent.action_key === "mount.publish" && !matrix.publishMounts.allowed) {
          throw new HostCapabilityError(
            "permission_denied",
            matrix.publishMounts.reason ?? WEB_CAPABILITY_REASONS.OPFS_MOUNT_PUBLISH,
          );
        }
        if (intent.action_key === "daemon.manage" && !matrix.localManagement.allowed) {
          throw new HostCapabilityError(
            "permission_denied",
            matrix.localManagement.reason ?? WEB_CAPABILITY_REASONS.OPFS_LOCAL_MANAGEMENT,
          );
        }
        if (intent.action_key === "remote.manage" && !matrix.remoteManagement.allowed) {
          throw new HostCapabilityError(
            "permission_denied",
            matrix.remoteManagement.reason ??
              WEB_CAPABILITY_REASONS.REMOTE_MANAGEMENT_UNAUTHORIZED,
          );
        }
      }
      if (authoritativeCategory === "task_control" && !matrix.jobControls.allowed) {
        throw new HostCapabilityError(
          "permission_denied",
          matrix.jobControls.reason ?? WEB_CAPABILITY_REASONS.OPFS_LOCAL_MANAGEMENT,
        );
      }

      if (intent.category !== authoritativeCategory) {
        throw new HostCapabilityError(
          "invalid_argument",
          `Action category mismatch for "${intent.action_key}": expected "${authoritativeCategory}", got "${intent.category}"`,
        );
      }
    }
  }

  private assertEntityReconcileBarrier(entityId: string, incomingCommandId: string): void {
    if (this.reconcilingEntities.has(entityId)) {
      throw new HostCapabilityError(
        "conflict",
        `Entity "${entityId}" is reconciling an earlier unresolved command; retry after reconciliation completes`,
      );
    }
    for (const entry of this.restoredUnresolved.values()) {
      if (entry.target_entity_id === entityId && entry.command_id !== incomingCommandId) {
        throw new HostCapabilityError(
          "conflict",
          `Entity "${entityId}" has unresolved command "${entry.command_id}" awaiting reconciliation before new writes`,
        );
      }
    }
  }

  private async settleAdmission(
    entry: PersistedCommandEntry,
    envelope: WorkerSnapshotEnvelope,
    replay = false,
  ): Promise<void> {
    if (!envelope.decisionJson) return;
    const decision = JSON.parse(envelope.decisionJson) as {
      admission: string;
      facts: {
        kind: string;
        existing_command_id?: string;
        command_id?: string;
        target_entity_id?: string;
        action_key?: string;
      }[];
    };
    // A replay refused by the engine says nothing about the original attempt.
    const rejected =
      (!replay &&
        ["busy", "stale", "invalid_reply", "time_went_back", "unknown_task"].includes(
          decision.admission,
        )) ||
      decision.facts.some(
        (fact) =>
          (fact.kind === "command_rejected" && fact.command_id === entry.command_id) ||
          (fact.kind === "duplicate_deduplicated" &&
            fact.existing_command_id &&
            fact.existing_command_id !== entry.command_id &&
            fact.target_entity_id === entry.target_entity_id &&
            fact.action_key === entry.action_key),
      );
    if (!rejected) return;
    this.restoredUnresolved.delete(entry.command_id);
    await this.commandJournal.removeCommands(entry.workspace_id, [entry.command_id]);
  }

  private async dispatchAction(
    intent: ActionIntent,
    receipt: DispatchReceipt,
  ): Promise<ActionCenterSnapshot> {
    this.validateActionIntentGate(intent);

    const pump = this.actionCenterPump;
    if (!pump) {
      throw {
        code: "failed_precondition",
        message: "No active ActionCenter in Web Worker",
      } satisfies UiError;
    }

    const workspaceId = this.activeWorkspaceId;

    if (intent.kind === "reconcile_pending" && workspaceId && this.restoredUnresolved.size > 0) {
      await this.reconcileRestoredCommands(workspaceId, pump, this.connectEpoch);
      if (this.closed || !this.isActivePump(pump)) {
        throw {
          code: "cancelled",
          message: "ActionCenter was replaced or closed during reconciliation",
        } satisfies UiError;
      }
      return this.snapshots.actions;
    }

    const normalized = normalizeActionIntentForWire(intent);
    const journalEntry =
      workspaceId !== null
        ? buildJournalEntryForAction(workspaceId, normalized, Date.now())
        : null;

    if (journalEntry) {
      this.assertEntityReconcileBarrier(journalEntry.target_entity_id, journalEntry.command_id);
      await this.commandJournal.recordPending(journalEntry);
      if (this.closed || !this.isActivePump(pump)) {
        throw {
          code: "cancelled",
          message: "ActionCenter was replaced or closed before command dispatch",
        } satisfies UiError;
      }
    }

    let envelope: WorkerSnapshotEnvelope;
    try {
      envelope = await pump.handle.dispatchJson(JSON.stringify(normalized));
    } catch (error) {
      if (journalEntry && workspaceId !== null && this.isActivePump(pump)) {
        const uiError = classifyError(error);
        if (isDefinitiveNonTransportError(uiError.code)) {
          await this.commandJournal.removeCommands(workspaceId, [journalEntry.command_id]);
        } else {
          await this.commandJournal.markAllUnknown(workspaceId);
        }
      }
      throw error;
    }

    if (this.closed || !this.isActivePump(pump)) {
      throw {
        code: "cancelled",
        message: "ActionCenter was replaced or closed during dispatch",
      } satisfies UiError;
    }
    receipt.decisionJson = envelope.decisionJson ?? null;
    if (journalEntry) await this.settleAdmission(journalEntry, envelope);
    if (!this.isActivePump(pump)) throw { code: "cancelled", message: "Action owner changed" };
    this.tryPublishRustEnvelope("actions", envelope, pump);
    return this.snapshots.actions;
  }

  // -------------------------------------------------------------------------
  // ViewEditor & Opaque PendingSaveAsLedger (`TroveUiViewEditor`)
  // -------------------------------------------------------------------------

  private reportLedgerFailure(): void {
    this.emit({
      type: "fact",
      domain: "editor",
      kind: "ledger_unavailable",
      payload: { code: "unavailable", message: "Save-As ledger unavailable or invalid" },
    });
  }

  private dispatchEditorWrite(
    pump: ActiveSessionPump<WorkerViewEditorSessionHandle>,
    json: string,
    expectedCommand?: string,
  ): Promise<WorkerSnapshotEnvelope> {
    return pump.ledger!.dispatch(
      pump.handle as EditorHandle,
      json,
      () =>
        !this.closed &&
        this.isActivePump(pump) &&
        this.currentCapabilities().editView.allowed &&
        this.snapshots.editor?.permissions.can_write_views === true,
      expectedCommand,
    );
  }

  private assertSaveAsLedgerHealthy(): void {
    if (this.saveAsLedgerRestoreFailed) {
      throw new HostCapabilityError(
        this.ledger ? "unavailable" : "failed_precondition",
        this.saveAsLedgerRestoreError ??
          "PendingSaveAsLedger restore failed; view editor writes are blocked to prevent data loss",
      );
    }
  }

  private async openViewEditor(existingViewId: string | null): Promise<ViewEditorSnapshot> {
    const app = this.requireApp();
    if (!this.ledger) {
      this.assertSaveAsLedgerHealthy();
    }
    const matrix = this.currentCapabilities();
    if (!matrix.editView.allowed) {
      throw new HostCapabilityError(
        "permission_denied",
        matrix.editView.reason ?? WEB_CAPABILITY_REASONS.OFFLINE_WRITE,
      );
    }
    const myConnectEpoch = this.connectEpoch;
    const mySlotToken = ++this.nextSlotToken;
    this.editorSlotToken = mySlotToken;
    const errors: string[] = [];
    const drained: string[] = [];
    if (this.viewEditorPump) {
      const old = this.viewEditorPump;
      this.viewEditorPump = null;
      old.cancelling = true;
      await this.stopSessionPump(old, errors, drained);
    }
    if (
      this.closed ||
      this.connectEpoch !== myConnectEpoch ||
      this.app !== app ||
      this.editorSlotToken !== mySlotToken
    ) {
      throw {
        code: "cancelled",
        message: "ViewEditor open was superseded or closed before opening",
      } satisfies UiError;
    }
    // Web hosts NEVER hold local desktop daemon mount-publish authority.
    const handle = await app.openViewEditor(existingViewId, matrix.publishMounts.allowed);
    if (
      this.closed ||
      this.connectEpoch !== myConnectEpoch ||
      this.app !== app ||
      this.editorSlotToken !== mySlotToken
    ) {
      await handle.close().catch(() => {});
      this.backend.releaseReference?.(handle);
      throw {
        code: "cancelled",
        message: "ViewEditor open was superseded or closed during open_view_editor",
      } satisfies UiError;
    }
    const pump = this.startSessionPump("editor", "view_editor", handle);
    this.viewEditorPump = pump;
    this.tryPublishRustEnvelope("editor", handle.snapshot(), pump);
    const opened = this.snapshots.editor as
      | (ViewEditorSnapshot & {
          pending_save_as?: { command_id: string; awaiting_reconcile: boolean };
        })
      | null;
    const pending = opened?.pending_save_as;
    if (
      pump.ledger &&
      typeof pump.handle.saveAsCheckpoint === "function" &&
      pending?.awaiting_reconcile &&
      pending.command_id &&
      opened?.permissions.can_write_views
    ) {
      const result = await this.dispatchEditorWrite(
        pump,
        JSON.stringify({ kind: "reconcile_pending_save_as" }),
        pending.command_id,
      );
      if (!this.isActivePump(pump)) throw { code: "cancelled", message: "Editor replaced" };
      this.tryPublishRustEnvelope("editor", result, pump);
    }
    const snapshot = this.snapshots.editor;
    if (!snapshot) {
      throw { code: "internal", message: "ViewEditor returned null snapshot" } satisfies UiError;
    }
    return snapshot;
  }

  private async reconcilePendingSaveAs(): Promise<ViewEditorSnapshot | null> {
    this.assertSaveAsLedgerHealthy();
    const matrix = this.currentCapabilities();
    if (!matrix.editView.allowed) {
      throw new HostCapabilityError(
        "permission_denied",
        matrix.editView.reason ?? WEB_CAPABILITY_REASONS.OFFLINE_WRITE,
      );
    }
    let pump = this.viewEditorPump;
    if (!pump) {
      await this.openViewEditor(null);
      pump = this.viewEditorPump;
    }
    if (!pump) return null;

    const useCheckpoint =
      pump.ledger !== null && typeof pump.handle.saveAsCheckpoint === "function";
    const envelope = useCheckpoint
      ? await this.dispatchEditorWrite(
          pump,
          JSON.stringify({ kind: "reconcile_pending_save_as" }),
        )
      : typeof pump.handle.reconcilePendingSaveAs === "function"
        ? await pump.handle.reconcilePendingSaveAs()
        : await pump.handle.dispatchJson(JSON.stringify({ kind: "reconcile_pending_save_as" }));
    if (this.closed || !this.isActivePump(pump)) {
      throw {
        code: "cancelled",
        message: "ViewEditorSession was replaced or closed during reconcile_pending_save_as",
      } satisfies UiError;
    }
    this.tryPublishRustEnvelope("editor", envelope, pump);
    if (!useCheckpoint) {
      await this.persistOpaqueSaveAsLedger(true);
    }
    return this.snapshots.editor;
  }

  private async closeViewEditor(): Promise<null> {
    const myCloseToken = ++this.nextSlotToken;
    this.editorSlotToken = myCloseToken;
    const errors: string[] = [];
    const drained: string[] = [];
    const old = this.viewEditorPump;
    if (old) {
      this.viewEditorPump = null;
      old.cancelling = true;
      await this.stopSessionPump(old, errors, drained);
    }
    if (!old?.ledger) {
      await this.persistOpaqueSaveAsLedger(false);
    }
    // P1-3: Only emit synthetic `editor: null` if NO newer `openViewEditor` superseded this close!
    if (this.editorSlotToken === myCloseToken) {
      if (old) {
        const cursor = this.getOrCreateCursor("editor");
        cursor.rustRevision += 1n;
        cursor.overlaySeq = 0;
        this.snapshots = { ...this.snapshots, editor: null };
        this.enqueueSnapshotEmit({
          type: "snapshot",
          domain: "editor",
          handleId: old.handleId,
          sessionInstanceId: old.handleId,
          generation: toSafeWireNumber(cursor.rustGeneration),
          revision: toSafeWireNumber(cursor.rustRevision),
          rustGeneration: cursor.rustGeneration.toString(10),
          rustRevision: cursor.rustRevision.toString(10),
          overlaySeq: 0,
          snapshot: null,
        });
      } else {
        this.publishSyntheticReset("editor", null);
      }
    }
    return null;
  }

  private async dispatchEditor(
    intent: ViewEditorIntent,
    receipt: DispatchReceipt,
  ): Promise<ViewEditorSnapshot | null> {
    if (intent.kind === "set_permissions" || intent.kind === "set_read_only_ceiling") {
      throw new HostCapabilityError(
        "permission_denied",
        `Host-only permission intent "${intent.kind}" cannot be dispatched from UI thread`,
      );
    }

    const matrix = this.currentCapabilities();
    if (intent.kind === "set_mount" && intent.mount?.publish && !matrix.publishMounts.allowed) {
      throw new HostCapabilityError(
        "permission_denied",
        matrix.publishMounts.reason ?? WEB_CAPABILITY_REASONS.OPFS_MOUNT_PUBLISH,
      );
    }
    if (isWriteEditorIntent(intent)) {
      this.assertSaveAsLedgerHealthy();
      if (!matrix.editView.allowed) {
        throw new HostCapabilityError(
          "permission_denied",
          matrix.editView.reason ?? WEB_CAPABILITY_REASONS.OFFLINE_WRITE,
        );
      }
    }
    if (intent.kind === "cancel") {
      return this.closeViewEditor();
    }
    if (intent.kind === "reconcile_pending_save_as") {
      return this.reconcilePendingSaveAs();
    }
    const pump = this.viewEditorPump;
    if (!pump) {
      throw {
        code: "failed_precondition",
        message: "No active ViewEditorSession in Web Worker",
      } satisfies UiError;
    }
    const wireJson = JSON.stringify(normalizeEditorIntentForWire(intent));
    const useCheckpoint =
      pump.ledger !== null &&
      typeof pump.handle.saveAsCheckpoint === "function" &&
      isWriteEditorIntent(intent);
    const envelope = useCheckpoint
      ? await this.dispatchEditorWrite(pump, wireJson)
      : await pump.handle.dispatchJson(wireJson);
    if (this.closed || !this.isActivePump(pump)) {
      throw {
        code: "cancelled",
        message: "ViewEditorSession was replaced or closed during dispatch",
      } satisfies UiError;
    }
    receipt.decisionJson = envelope.decisionJson ?? null;
    this.tryPublishRustEnvelope("editor", envelope, pump);
    if (!useCheckpoint && (intent.kind === "save_as" || intent.kind === "save")) {
      await this.persistOpaqueSaveAsLedger(true);
    }
    return this.snapshots.editor;
  }

  // -------------------------------------------------------------------------
  // Management Domains (`Activity`, `Subscriptions`, `Routes`)
  // -------------------------------------------------------------------------

  private async dispatchActivity(
    intent: ActivityIntent,
    receipt: DispatchReceipt,
  ): Promise<ActivitySnapshot> {
    if (intent.kind === "set_management_capabilities" || intent.kind === "set_node_id") {
      throw new HostCapabilityError(
        "permission_denied",
        `Host-only intent "${intent.kind}" cannot be dispatched from UI thread`,
      );
    }

    const matrix = this.currentCapabilities();
    if (!this.activityPump && this.portableManagementHandle) {
      const handle = this.portableManagementHandle;
      const isControlIntent =
        intent.kind === "pause_job" ||
        intent.kind === "resume_job" ||
        intent.kind === "cancel_job";
      if (isControlIntent && (this.currentReadOnlyCeiling || !matrix.jobControls.allowed)) {
        throw new HostCapabilityError(
          "permission_denied",
          this.currentReadOnlyCeiling
            ? WEB_CAPABILITY_REASONS.REMOTE_READONLY_WRITE
            : (matrix.jobControls.reason ?? WEB_CAPABILITY_REASONS.OPFS_LOCAL_MANAGEMENT),
        );
      }
      const snapJson = await handle.dispatchActivityJson(JSON.stringify(intent));
      if (this.closed || this.portableManagementHandle !== handle) {
        throw { code: "cancelled", message: "PortableManagement was replaced or closed" } satisfies UiError;
      }
      this.publishPortableManagementSnapshotJson(snapJson);
      return this.snapshots.activity;
    }
    if (!matrix.activityAvailable || !this.activityPump) {
      throw new HostCapabilityError(
        "unsupported",
        matrix.activity.reason ?? WEB_CAPABILITY_REASONS.ACTIVITY_UNAVAILABLE,
      );
    }

    const isControlIntent =
      intent.kind === "pause_job" ||
      intent.kind === "resume_job" ||
      intent.kind === "cancel_job";
    // P0-2: Strictly fail closed on read-only ceiling AND capability matrix before forwarding job control!
    if (isControlIntent && (this.currentReadOnlyCeiling || !matrix.jobControls.allowed)) {
      throw new HostCapabilityError(
        "permission_denied",
        this.currentReadOnlyCeiling
          ? WEB_CAPABILITY_REASONS.REMOTE_READONLY_WRITE
          : (matrix.jobControls.reason ?? WEB_CAPABILITY_REASONS.OPFS_LOCAL_MANAGEMENT),
      );
    }

    if (isControlIntent) {
      const targetJob = this.snapshots.activity.jobs.find(
        (job) => job.run_command_id === intent.run_command_id,
      );
      if (!targetJob) {
        throw new HostCapabilityError("not_found", `Job "${intent.run_command_id}" was not found`);
      }
      if (intent.kind === "pause_job") {
        if (!targetJob.supports_pause || targetJob.can_pause === false) {
          throw new HostCapabilityError(
            "failed_precondition",
            "Pause is not supported for this job",
          );
        }
      } else if (intent.kind === "resume_job") {
        if (
          !targetJob.supports_resume ||
          targetJob.can_resume === false ||
          targetJob.progress.state !== "paused"
        ) {
          throw new HostCapabilityError(
            "failed_precondition",
            "Resume is not supported for this job",
          );
        }
      } else if (intent.kind === "cancel_job") {
        if (!targetJob.supports_cancel || targetJob.can_cancel === false) {
          throw new HostCapabilityError(
            "failed_precondition",
            "Cancel is not supported for this job",
          );
        }
      }
    }

    const pump = this.activityPump;
    const envelope = await pump.handle.dispatchJson(JSON.stringify(intent));
    if (this.closed || !this.isActivePump(pump)) {
      throw {
        code: "cancelled",
        message: "Activity session was replaced or closed during dispatch",
      } satisfies UiError;
    }
    await this.waitForRows(pump, envelope);
    receipt.decisionJson = envelope.decisionJson ?? null;
    return this.snapshots.activity;
  }

  private async dispatchSubscriptions(
    intent: SubscriptionOpsIntent,
    receipt: DispatchReceipt,
  ): Promise<SubscriptionOpsSnapshot> {
    const rawKind = (intent as { readonly kind?: string }).kind;
    if (
      rawKind === "set_node_id" ||
      rawKind === "set_management_capabilities" ||
      rawKind === "set_read_only_ceiling" ||
      rawKind === "set_permissions" ||
      rawKind === "set_write_authorization"
    ) {
      throw new HostCapabilityError(
        "permission_denied",
        `Host-only intent "${rawKind}" cannot be dispatched from UI thread`,
      );
    }

    const matrix = this.currentCapabilities();
    const canManage =
      matrix.remoteManagement.allowed &&
      matrix.canWrite &&
      !this.currentReadOnlyCeiling &&
      this.managementOpsExecutor !== null;

    if (isMutatingSubscriptionIntent(intent) && !canManage) {
      throw new HostCapabilityError(
        "permission_denied",
        !matrix.remoteManagement.allowed
          ? (matrix.remoteManagement.reason ?? WEB_CAPABILITY_REASONS.OPFS_REMOTE_MANAGEMENT)
          : !matrix.canWrite || this.currentReadOnlyCeiling
            ? (matrix.rateWork.reason ?? WEB_CAPABILITY_REASONS.REMOTE_READONLY_WRITE)
            : WEB_CAPABILITY_REASONS.REMOTE_MANAGEMENT_TOKEN_REQUIRED,
      );
    }

    // Sink 10b: Route through unified Rust `TroveUiPortableManagement` when attached!
    if (this.portableManagementHandle) {
      const handle = this.portableManagementHandle;
      try {
        const snapJson = await handle.dispatchSubscriptionsJson(JSON.stringify(intent));
        if (this.closed || this.portableManagementHandle !== handle) {
          throw { code: "cancelled", message: "PortableManagement was replaced or closed" } satisfies UiError;
        }
        this.publishPortableManagementSnapshotJson(snapJson);
        this.managementOpsExecutor?.pumpPortableWork("subscriptions");
        return this.snapshots.subscriptions;
      } catch (error) {
        const classified = classifyError(error);
        throw new HostCapabilityError(classified.code, sanitizeManagementUiError(classified.code).message);
      }
    }

    // P1-2: Never forward unbacked remote-work intents into Rust when no management
    // executor is attached (would hang Rust in `loading_groups: true` indefinitely)!
    const pump = this.subscriptionsPump;
    if (!pump || !this.managementOpsExecutor) {
      throw new HostCapabilityError(
        "unavailable",
        matrix.remoteManagement.reason ?? WEB_CAPABILITY_REASONS.OPFS_REMOTE_MANAGEMENT,
      );
    }

    try {
      const envelope = await pump.handle.dispatchJson(JSON.stringify(intent));
      if (this.closed || !this.isActivePump(pump)) {
        throw {
          code: "cancelled",
          message: "Subscriptions session was replaced or closed during dispatch",
        } satisfies UiError;
      }
      receipt.decisionJson = envelope.decisionJson ?? null;
      this.tryPublishRustEnvelope("subscriptions", envelope, pump);
      if (this.managementOpsExecutor) {
        this.managementOpsExecutor.pumpSubscriptionsWork();
      }
      return this.snapshots.subscriptions;
    } catch (error) {
      const classified = classifyError(error);
      throw new HostCapabilityError(
        classified.code,
        sanitizeManagementUiError(classified.code).message,
      );
    }
  }

  private async dispatchRoutes(
    intent: RouteOpsIntent,
    receipt: DispatchReceipt,
  ): Promise<RouteOpsSnapshot> {
    const rawKind = (intent as { readonly kind?: string }).kind;
    if (
      rawKind === "set_node_id" ||
      rawKind === "set_management_capabilities" ||
      rawKind === "set_read_only_ceiling" ||
      rawKind === "set_permissions" ||
      rawKind === "set_write_authorization"
    ) {
      throw new HostCapabilityError(
        "permission_denied",
        `Host-only intent "${rawKind}" cannot be dispatched from UI thread`,
      );
    }

    const matrix = this.currentCapabilities();
    const canManage =
      matrix.remoteManagement.allowed &&
      matrix.canWrite &&
      !this.currentReadOnlyCeiling &&
      this.managementOpsExecutor !== null;

    if (isMutatingRouteIntent(intent) && !canManage) {
      throw new HostCapabilityError(
        "permission_denied",
        !matrix.remoteManagement.allowed
          ? (matrix.remoteManagement.reason ?? WEB_CAPABILITY_REASONS.OPFS_REMOTE_MANAGEMENT)
          : !matrix.canWrite || this.currentReadOnlyCeiling
            ? (matrix.rateWork.reason ?? WEB_CAPABILITY_REASONS.REMOTE_READONLY_WRITE)
            : WEB_CAPABILITY_REASONS.REMOTE_MANAGEMENT_TOKEN_REQUIRED,
      );
    }

    // Sink 10b: Route through unified Rust `TroveUiPortableManagement` when attached!
    if (this.portableManagementHandle) {
      const handle = this.portableManagementHandle;
      try {
        const snapJson = await handle.dispatchRoutesJson(JSON.stringify(intent));
        if (this.closed || this.portableManagementHandle !== handle) {
          throw { code: "cancelled", message: "PortableManagement was replaced or closed" } satisfies UiError;
        }
        this.publishPortableManagementSnapshotJson(snapJson);
        this.managementOpsExecutor?.pumpPortableWork("routes");
        return this.snapshots.routes;
      } catch (error) {
        const classified = classifyError(error);
        throw new HostCapabilityError(classified.code, sanitizeManagementUiError(classified.code).message);
      }
    }

    // P1-2: Never forward unbacked remote-work intents into Rust when no management
    // executor is attached (would hang Rust in `loading: true` indefinitely)!
    const pump = this.routesPump;
    if (!pump || !this.managementOpsExecutor) {
      throw new HostCapabilityError(
        "unavailable",
        matrix.remoteManagement.reason ?? WEB_CAPABILITY_REASONS.OPFS_REMOTE_MANAGEMENT,
      );
    }

    try {
      const envelope = await pump.handle.dispatchJson(JSON.stringify(intent));
      if (this.closed || !this.isActivePump(pump)) {
        throw {
          code: "cancelled",
          message: "Routes session was replaced or closed during dispatch",
        } satisfies UiError;
      }
      receipt.decisionJson = envelope.decisionJson ?? null;
      this.tryPublishRustEnvelope("routes", envelope, pump);
      if (this.managementOpsExecutor) {
        this.managementOpsExecutor.pumpRoutesWork();
      }
      return this.snapshots.routes;
    } catch (error) {
      // Strictly sanitize ANY error raised while handling SubscribeRouteFeed / ImportRouteFeed
      // so raw write-only URLs or payloads NEVER escape to the main thread!
      const classified = classifyError(error);
      throw new HostCapabilityError(
        classified.code,
        sanitizeManagementUiError(classified.code).message,
      );
    }
  }

  private async dispatchThumbnails(
    intent: Readonly<Record<string, unknown>>,
  ): Promise<ThumbnailWindowSnapshotLike | null> {
    const pump = this.thumbnailsPump;
    if (!pump) {
      throw {
        code: "failed_precondition",
        message: "No active Thumbnails session in Web Worker",
      } satisfies UiError;
    }
    const envelope = await pump.handle.dispatchJson(JSON.stringify(intent));
    if (this.closed || !this.isActivePump(pump)) {
      throw {
        code: "cancelled",
        message: "Thumbnails session was replaced or closed during dispatch",
      } satisfies UiError;
    }
    this.tryPublishRustEnvelope("thumbnails", envelope, pump);
    return this.snapshots.thumbnails;
  }

  private async dispatchConnection(
    intent: ConnectionIntent,
    receipt: DispatchReceipt,
  ): Promise<ConnectionSnapshot> {
    if (intent.kind === "disconnect") {
      return this.disconnect("offline", intent.reason);
    }
    const pump = this.connectionPump;
    if (!pump) {
      throw {
        code: "failed_precondition",
        message: "No active ConnectionSession in Web Worker",
      } satisfies UiError;
    }
    const envelope = await pump.handle.dispatchJson(JSON.stringify(intent));
    if (this.closed || !this.isActivePump(pump)) {
      throw {
        code: "cancelled",
        message: "ConnectionSession was replaced or closed during dispatch",
      } satisfies UiError;
    }
    receipt.decisionJson = envelope.decisionJson ?? null;
    this.tryPublishRustEnvelope("connection", envelope, pump);
    return this.snapshots.connection;
  }

  private async openMediaTarget(target: MediaOpenTargetRequest): Promise<MediaOpenTargetResult> {
    const matrix = this.currentCapabilities();
    if (!matrix.playback.allowed) {
      throw new HostCapabilityError(
        "permission_denied",
        matrix.playback.reason ?? WEB_CAPABILITY_REASONS.OFFLINE_PLAYBACK,
      );
    }
    const app = this.requireApp();
    if (typeof app.openMediaTarget !== "function") {
      throw new HostCapabilityError(
        "unsupported",
        WEB_CAPABILITY_REASONS.PLAYBACK_BRIDGE_UNAVAILABLE,
      );
    }

    const normalizedSize = normalizeLosslessU64(target.expectedSize, "expectedSize");
    const expectedSizeBigInt = parseLosslessU64ToBigInt(normalizedSize, "expectedSize");

    const myConnectEpoch = this.connectEpoch;
    const uniffiTarget: WorkerUniFfiMediaOpenTarget = {
      itemId: target.itemId,
      entryId: target.entryId,
      displayName: target.displayName,
      expectedHash: target.expectedHash,
      expectedSize: expectedSizeBigInt,
      mediaType: target.mediaType,
    };

    const handle = await app.openMediaTarget(uniffiTarget);

    if (this.closed || this.connectEpoch !== myConnectEpoch || this.app !== app) {
      await this.closeRetainedMediaHandle({ id: -1, handle }, [], []);
      throw {
        code: "cancelled",
        message: "Connection changed or closed while opening media target",
      } satisfies UiError;
    }

    const previous = this.activeMediaHandle;
    this.mediaHandleCounter += 1;
    const mediaHandleId = this.mediaHandleCounter;
    this.activeMediaHandle = { id: mediaHandleId, handle };

    if (previous) {
      const cleanupErrors: string[] = [];
      await this.closeRetainedMediaHandle(previous, cleanupErrors, []);
      if (cleanupErrors.length > 0) {
        throw {
          code: "internal",
          message: cleanupErrors.join("; "),
        } satisfies UiError;
      }
    }

    return {
      ...target,
      expectedSize: normalizedSize,
      mode: this.meta.mode,
      mediaHandleId,
    };
  }

  private async closeMediaTarget(): Promise<null> {
    const current = this.activeMediaHandle;
    this.activeMediaHandle = null;
    if (!current) return null;
    const errors: string[] = [];
    await this.closeRetainedMediaHandle(current, errors, []);
    if (errors.length > 0) {
      throw { code: "internal", message: errors.join("; ") } satisfies UiError;
    }
    return null;
  }

  /**
   * Idempotently drain every active child session, close `TroveUiApp` &
   * `TroveLibrary` (verifying `LibraryCloseReport`), and close the WASM runtime without resurrection.
   */
  close(): Promise<WorkerCloseReport> {
    if (this.closingPromise) return this.closingPromise;
    this.closed = true;

    this.closingPromise = (async () => {
      const errors: string[] = [];
      const drainedSessions: string[] = [];
      const prev = {
        prevWorkspaceId: this.activeWorkspaceId,
        prevApp: this.app,
        prevLedgerKey: this.activeLibraryIdentityKey,
        prevSaveAsFailed: this.saveAsLedgerRestoreFailed,
        prevHadLedger: this.ledger !== null,
        prevWorkspacePump: this.workspacePump,
      };
      const prevViewIds = Array.from(this.viewSnapshots.keys());
      const prevMediaPaneIds = Array.from(this.mediaStageSnapshots.keys());
      const prevInspectorPaneIds = Array.from(this.inspectorSnapshots.keys());

      let smoke: WorkerCloseReport["smoke"];
      if (import.meta.env.MODE === "ui-smoke") {
        smoke = { ui_clean: false, library_clean: false, ack: false, bundle: [] };
        if (this.coordinatorHandle) {
          try {
            smoke.bundle = Array.from(await this.coordinatorHandle.finishUiSmokeRecording!());
          } catch (error) {
            smoke.recording_error = String(error);
          }
        }
      }

      this.connectEpoch += 1;
      const detached = this.detachActiveResources();
      // P0-4: Enqueue unknown-marking on detached Rust commandJournalHandle + storagePort
      // BEFORE releasing detached.commandJournalHandle during teardown!
      const markUnknownPromise = prev.prevWorkspaceId
        ? detached.commandJournalHandle
          ? this.commandJournal.markAllUnknownWithHandle(
              prev.prevWorkspaceId,
              detached.commandJournalHandle,
              this.storagePort,
            )
          : this.commandJournal.markAllUnknown(prev.prevWorkspaceId)
        : Promise.resolve([]);
      await this.sealDetachedExecutorsFirst(detached);
      await this.persistPreviousBeforeTeardown({ ...prev, markUnknownPromise });
      this.flushPendingSnapshots();

      if (this.inFlightOpenLibrary) await this.inFlightOpenLibrary.catch(() => {});
      await this.teardownDetachedResources(detached, errors, drainedSessions, smoke);
      while (this.activeTeardowns.size > 0) await Promise.allSettled(Array.from(this.activeTeardowns));

      for (const [key, waiter] of Array.from(this.pendingMediaHostAcks.entries())) {
        this.pendingMediaHostAcks.delete(key);
        clearTimeout(waiter.timer);
        waiter.resolve(this.buildHonestMediaTimeoutReply(waiter.workKind, waiter.generation));
      }

      let wasmClosed = false;
      try {
        await this.backend.closeWasmRuntime();
        wasmClosed = true;
      } catch (error) {
        errors.push(`wasm runtime close failed: ${String(error)}`);
      }

      this.publishClearedSnapshots("offline", null, true, prevViewIds, prevMediaPaneIds, prevInspectorPaneIds);
      const clean = errors.length === 0 && (wasmClosed || !this.wasmInitialized);
      if (smoke) smoke.ack &&= clean && wasmClosed;
      return { clean, errors, drainedSessions, wasmClosed, ...(smoke ? { smoke } : {}) };
    })();

    return this.closingPromise;
  }
}
