/**
 * Structural TypeScript contracts mirroring UniFFI-generated `trove-ffi` UI handles
 * for the single-root Dedicated Web Worker runtime.
 */

import type { ActionCategory } from "@trove/panels";
import type { ResourceKind, WorkPriority } from "../bindings.ts";
import type { WorkerConnectConfig } from "./protocol.ts";
import type { RowFrame } from "./row-frames.ts";

/** Authoritative Rust `UiSnapshotEnvelope` with lossless `bigint` counters. */
export interface WorkerSnapshotEnvelope {
  readonly instanceId: string;
  readonly decisionJson?: string | null;
  readonly sequence: bigint;
  readonly revision: bigint;
  readonly viewRevision: bigint;
  readonly pendingRevision: bigint;
  readonly eventCursor: bigint;
  readonly generation: bigint;
  readonly json: string;
}

/** Pure `UiDispatchDecision` returned by coordinator `dispatch*Json` / `complete*WorkJson`. */
export interface WorkerDispatchDecision {
  readonly admission: string;
  readonly instanceId: string;
  readonly sequence: bigint;
  readonly revision: bigint;
  readonly viewRevision: bigint;
  readonly pendingRevision: bigint;
  readonly eventCursor: bigint;
  readonly factsJson: readonly string[];
}

/** Full 4-tuple host task identity matching Rust `UiTaskRef`. */
export interface WorkerTaskRef {
  readonly instanceId: string;
  readonly sessionId: string;
  readonly generation: bigint;
  readonly taskId: bigint;
}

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

export interface WorkerViewEditorSessionHandle extends WorkerSessionHandle {
  readonly reconcilePendingSaveAs?: () => Promise<WorkerSnapshotEnvelope>;
  readonly retryPendingSaveAs?: () => Promise<WorkerSnapshotEnvelope>;
  readonly pendingSaveAsJson?: () => string | null;
}

export interface WorkerRowActionTarget {
  readonly rowId: string;
  readonly itemId: string | null;
  readonly workId: string | null;
  readonly bindingJson: string | null;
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
    kind: ResourceKind,
    bytes: bigint,
    priority: WorkPriority,
  ) => WorkerMediaLeaseHandle;
  readonly readAt: (
    generation: bigint,
    offset: bigint,
    length: number,
    priority: WorkPriority,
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

export interface WorkerUniFfiMediaOpenTarget {
  readonly itemId: string;
  readonly entryId: string;
  readonly displayName: string;
  readonly expectedHash: string;
  readonly expectedSize: bigint;
  readonly mediaType: string;
}

/** Rust SQLite / OPFS-SQLite dual-class command journal handle (`TroveUiCommandJournal`). */
export interface WorkerCommandJournalHandle {
  readonly loadOrdinaryJson: (workspaceId: string) => Promise<string> | string;
  readonly markAllOrdinaryUnknownJson?: (workspaceId: string) => Promise<string> | string;
  readonly findSaveAsByCommandIdJson?: (
    libraryIdentity: string,
    commandId: string,
  ) => Promise<string | null> | string | null;
  readonly loadColumnPreferencesJson?: (scopeKey: string) => Promise<string | null> | string | null;
  readonly saveColumnPreferencesJson?: (
    scopeKey: string,
    prefsJson: string,
  ) => Promise<void> | void;
}

/** Rust `TroveUiPortableManagement` backed directly by browser-fetch ConnectRPC. */
export interface WorkerPortableManagementHandle {
  readonly managementInstanceId?: () => string;
  readonly snapshotEnvelope?: () => WorkerSnapshotEnvelope;
  readonly snapshotJson: () => string;
  readonly statesJson: () => WorkerAsyncStream<string>;
  readonly transportKind?: () => string;
  readonly dispatchSubscriptionsJson: (intentJson: string) => Promise<string>;
  readonly dispatchRoutesJson: (intentJson: string) => Promise<string>;
  readonly dispatchActivityJson: (intentJson: string) => Promise<string>;
  readonly refreshSubscriptionClockJson?: () => Promise<string>;
  readonly viewThisBatchContextJson?: () => string | null;
  readonly claimReadyJson?: (domain: string) => string;
  readonly completeWorkJson?: (task: WorkerTaskRef, replyJson: string) => Promise<string>;
  readonly acknowledgeCancelledBatch?: (tasks: WorkerTaskRef[]) => number;
  readonly acknowledgeActivityBatch?: (tasks: WorkerTaskRef[]) => number;
  readonly revokeAuthorization?: () => void;
  readonly updateCapabilitiesJson?: (capabilitiesJson: string) => void;
  readonly close: () => Promise<WorkerSessionCloseReport>;
}

/** Single-root Rust `TroveUiCoordinatorHandle`. */
export interface WorkerCoordinatorHandle {
  readonly startUiSmokeRecording?: () => Promise<void>;
  readonly finishUiSmokeRecording?: () => Promise<Uint8Array>;
  readonly snapshotJson: () => string;
  readonly workspaceInstanceId?: () => string;
  readonly workspaceSnapshotEnvelope?: () => WorkerSnapshotEnvelope;
  readonly workspaceSnapshotJson: () => string;
  readonly workspaceStatesJson: () => WorkerAsyncStream<string>;
  readonly workspacePendingWorkJson?: () => string;
  readonly workspacePendingUpdatesJson?: () => WorkerAsyncStream<string>;
  readonly completeWorkspaceWorkJson?: (
    task: WorkerTaskRef,
    replyJson: string,
  ) => Promise<string>;
  readonly acknowledgeWorkspaceWork?: (task: WorkerTaskRef) => boolean;
  readonly computeLayoutJson?: (
    width: number,
    height: number,
    chromeJson: string | null,
  ) => string;
  readonly connectionInstanceId?: () => string;
  readonly connectionSnapshotEnvelope?: () => WorkerSnapshotEnvelope;
  readonly connectionSnapshotJson: () => string;
  readonly connectionStatesJson: () => WorkerAsyncStream<string>;
  readonly actionCenterInstanceId?: () => string;
  readonly actionCenterSnapshotEnvelope?: () => WorkerSnapshotEnvelope;
  readonly actionCenterSnapshotJson: () => string;
  readonly actionCenterStatesJson: () => WorkerAsyncStream<string>;
  readonly thumbnailsInstanceId?: () => string;
  readonly thumbnailsSnapshotEnvelope?: () => WorkerSnapshotEnvelope;
  readonly thumbnailsSnapshotJson: () => string;
  readonly thumbnailsStatesJson: () => WorkerAsyncStream<string>;
  readonly thumbnailsPendingWorkJson: () => string;
  readonly thumbnailsPendingUpdatesJson: () => WorkerAsyncStream<string>;
  readonly completeThumbnailWorkJson: (
    task: WorkerTaskRef,
    replyJson: string,
  ) => Promise<string>;
  readonly acknowledgeThumbnailBatch: (tasks: WorkerTaskRef[]) => number;
  readonly viewPaneInstanceId?: (paneId: string) => string;
  readonly viewSnapshotEnvelope?: (paneId: string) => WorkerSnapshotEnvelope;
  readonly viewSnapshotJson: (paneId: string) => string;
  readonly viewStatesJson: (paneId: string) => WorkerAsyncStream<string>;
  readonly viewRowUpdates: (paneId: string) => WorkerAsyncStream<RowFrame>;
  readonly viewSetViewportAnchor?: (
    paneId: string,
    firstVisibleRowId: string | null,
    visibleRowIds: string[],
    pixelOffset: number | null,
  ) => Promise<string>;
  readonly mediaStageInstanceId?: (paneId: string) => string;
  readonly mediaStageSnapshotEnvelope?: (paneId: string) => WorkerSnapshotEnvelope;
  readonly mediaStageSnapshotJson: (paneId: string) => string;
  readonly mediaStageStatesJson: (paneId: string) => WorkerAsyncStream<string>;
  readonly activeMediaForPane: (paneId: string) => WorkerLibraryMediaHandle | null;
  readonly activeMediaForInstance?: (
    paneId: string,
    expectedInstanceId: string,
    expectedMediaGeneration: bigint,
  ) => WorkerLibraryMediaHandle | null;
  readonly mediaStagePendingWorkJson: (paneId: string) => string;
  readonly mediaStagePendingUpdatesJson?: (paneId: string) => WorkerAsyncStream<string>;
  readonly completeMediaStageWorkJson: (
    paneId: string,
    task: WorkerTaskRef,
    replyJson: string,
  ) => Promise<string>;
  readonly acknowledgeMediaStageWork: (paneId: string, task: WorkerTaskRef) => boolean;
  readonly inspectorPaneInstanceId?: (paneId: string) => string;
  readonly inspectorSnapshotEnvelope?: (paneId: string) => WorkerSnapshotEnvelope;
  readonly inspectorSnapshotJson: (paneId: string) => string;
  readonly inspectorStatesJson: (paneId: string) => WorkerAsyncStream<string>;
  readonly reconcilePanesJson: () => Promise<string>;
  readonly dispatchWorkspaceJson: (intentJson: string) => Promise<string>;
  readonly dispatchConnectionJson: (intentJson: string) => Promise<string>;
  readonly dispatchActionJson: (intentJson: string) => Promise<string>;
  readonly dispatchViewJson: (paneId: string, intentJson: string) => Promise<string>;
  readonly dispatchViewRowActionInPane?: (
    paneId: string,
    target: WorkerRowActionTarget,
    actionKey: string,
    commandId: string,
    payloadJson: string | null,
  ) => Promise<string>;
  readonly openBatchViewJsonInPane?: (
    paneId: string,
    batchContextJson: string,
  ) => Promise<string>;
  readonly dispatchMediaStageJson: (paneId: string, intentJson: string) => Promise<string>;
  readonly dispatchInspectorJson: (paneId: string, intentJson: string) => Promise<string>;
  readonly dispatchThumbnailsJson: (intentJson: string) => Promise<string>;
  readonly openMediaFromViewJson: (
    tabId: string,
    viewPaneId: string,
    targetJson: string,
  ) => Promise<string | null>;
  readonly resolveWorkRatingContextJson: (workId: string) => string | null;
  readonly reportPaneThumbnailRange: (
    paneId: string,
    visibleStart: number,
    visibleEnd: number,
    prefetchPad: number,
    derivationKindJson: string,
    pixelTierJson: string,
  ) => Promise<void>;
  readonly close: () => Promise<WorkerSessionCloseReport>;
}

/** Single-root `TroveUiApp` contract (zero legacy standalone domain openers). */
export interface WorkerUiAppHandle {
  readonly openCoordinator: (
    persistedJson: string | null,
    storePath: string | null,
  ) => Promise<WorkerCoordinatorHandle> | WorkerCoordinatorHandle;
  readonly openCommandJournal?: (storageDir: string | null) => WorkerCommandJournalHandle;
  readonly loadListColumnPreferencesJson?: (
    viewKey: string,
  ) => Promise<string | null> | string | null;
  readonly saveListColumnPreferencesJson?: (
    viewKey: string,
    prefsJson: string,
  ) => Promise<void> | void;
  readonly openPortableManagementBrowserFetch?: (
    endpoint: string,
    managementNodeId: string,
    workspaceId: string,
    bearerToken: string,
    managementToken: string,
  ) => WorkerPortableManagementHandle;
  readonly openViewEditor: (
    existingViewId: string | null,
    canPublishMounts: boolean,
  ) => Promise<WorkerViewEditorSessionHandle>;
  readonly saveAsLibraryIdentity?: () => string;
  readonly canonicalClientStateScope?: () => string;
  readonly defaultClientStateDbPath?: (baseDir: string) => string;
  readonly defaultWorkspaceDbPath?: (baseDir: string) => string;
  readonly unsettledManagementTasksJson?: () => string;
  readonly acknowledgeRetainedManagementCancellation?: (task: WorkerTaskRef) => boolean;
  readonly resolveViewReferenceJson?: (viewRef: string) => Promise<string>;
  readonly setReadOnlyCeiling?: (readOnly: boolean) => Promise<string>;
  readonly setWriteAuthorization?: (canWriteViews: boolean) => Promise<string>;
  readonly setManagementAuthorization?: (
    localManagement: boolean,
    remoteManagement: boolean,
    managementNodeId: string | null,
  ) => Promise<string>;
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
  /** Outbound snapshot coalescing window in ms (default 0 for tests; 16 in browser worker). */
  readonly snapshotCoalesceMs?: number;
  /** Bounded timeout (ms) waiting for main-thread media/workspace host work settlement. */
  readonly mediaHostAckTimeoutMs?: number;
}

export const AUTHORITATIVE_ACTION_CATEGORIES: Readonly<Record<string, ActionCategory>> = {
  "work.open": "read_nav",
  "work.preview": "read_nav",
  "work.inspect": "read_nav",
  "media.open": "read_nav",
  "media.preview": "read_nav",
  "view.open": "read_nav",
  "view.refresh": "read_nav",
  "work.rate": "work_write",
  "work.clearRating": "work_write",
  "work.clear_rating": "work_write",
  "work.undoRating": "work_write",
  "work.undo_rating": "work_write",
  "view.save": "work_write",
  "view.write": "work_write",
  "view.delete": "work_write",
  "view.rerandomize": "work_write",
  "mount.publish": "config_manage",
  "daemon.manage": "config_manage",
  "remote.manage": "config_manage",
  "job.pause": "task_control",
  "job.resume": "task_control",
  "job.cancel": "task_control",
};
