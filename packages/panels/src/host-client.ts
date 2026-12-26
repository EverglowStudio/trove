import type { StoreAdapter } from "@trove/components";
import type {
  ActionCenterSnapshot,
  ActionIntent,
  ActivityIntent,
  ActivitySnapshot,
  AppViewQuery,
  BatchViewOpenContext,
  ComputedLayout,
  ConnectionSnapshot,
  InspectorIntent,
  InspectorSnapshot,
  ItemVersion,
  LayoutChrome,
  LayoutRect,
  ListColumnPreferences,
  MediaOpenTarget,
  MediaStageIntent,
  MediaStageSnapshot,
  RouteOpsIntent,
  RouteOpsSnapshot,
  SubscriptionOpsIntent,
  SubscriptionOpsSnapshot,
  ThumbnailDerivationKind,
  ThumbnailPixelTier,
  ViewAnchor,
  ViewEditorIntent,
  ViewEditorSnapshot,
  ViewIntent,
  ViewLayout,
  ViewSessionSnapshot,
  ViewportAnchorState,
  WorkRatingContext as GeneratedWorkRatingContext,
  WorkspaceIntent,
  WorkspaceSnapshot,
} from "./types.ts";

export type TroveHostKind = "electron" | "web" | "extension" | "test";

export interface TroveHostCapabilityReasons {
  readonly libraryWrite?: string | null;
  readonly viewWrite?: string | null;
  readonly mountPublish?: string | null;
  readonly management?: string | null;
  readonly subscriptions?: string | null;
  readonly routes?: string | null;
  readonly activity?: string | null;
  readonly jobControl?: string | null;
  readonly playback?: string | null;
}

export interface TroveHostCapabilities {
  readonly canReadLibrary: boolean;
  readonly canWriteLibrary: boolean;
  readonly canWriteViews: boolean;
  readonly canPublishMounts: boolean;
  readonly canLocalManagement: boolean;
  readonly canRemoteManagement: boolean;
  readonly canManageSubscriptions: boolean;
  readonly canManageRoutes: boolean;
  readonly canControlJobs: boolean;
  readonly canViewActivity: boolean;
  readonly canPlayMedia: boolean;
  readonly readOnlyCeiling: boolean;
  readonly disabledReasons?: TroveHostCapabilityReasons;
}

export interface WorkRatingContext extends Omit<GeneratedWorkRatingContext, "previous_rating100"> {
  readonly previous_rating100: number | null;
  readonly active_filter_may_exclude?: boolean;
}

/**
 * UI-presented row identity & binding snapshot passed verbatim to Rust
 * `dispatch_view_row_action` so stale-target `VersionChanged` checks evaluate
 * against the exact row the user acted on rather than a newer worker/host snapshot.
 */
export interface RowActionTarget {
  readonly row_id: string;
  readonly item_id?: string | null;
  readonly work_id?: string | null;
  readonly binding_json?: string | null;
}

export interface ViewOpenContext {
  readonly layout?: ViewLayout | null;
  readonly path?: readonly string[];
  readonly column_path?: readonly string[];
  readonly query_override?: AppViewQuery | null;
  readonly query_override_json?: string | null;
  readonly selection?: string | null;
  readonly anchor?: string | ViewAnchor | null;
  readonly pixel_offset?: number | null;
  readonly list_column_prefs?: ListColumnPreferences | null;
}

/**
 * Host-agnostic reactive client contract driving `WorkspaceShell` across
 * Electron Renderer (via preload IPC -> `trove-electron-host`), Web (via
 * Dedicated Web Worker + WASM `trove-ui`), Chrome Extension, and deterministic tests.
 *
 * Strictly zero host/WASM/Node/Chrome/Electron imports.
 */
export interface TroveHostClient {
  readonly hostKind: TroveHostKind;
  readonly capabilities: TroveHostCapabilities;
  /** Optional reactive capabilities store; when present, `WorkspaceShell` subscribes for live updates. */
  readonly capabilitiesStore?: StoreAdapter<TroveHostCapabilities>;

  readonly workspaceStore: StoreAdapter<WorkspaceSnapshot>;
  readonly connectionStore: StoreAdapter<ConnectionSnapshot>;
  readonly actionCenterStore: StoreAdapter<ActionCenterSnapshot>;
  readonly activityStore: StoreAdapter<ActivitySnapshot>;
  readonly subscriptionsStore: StoreAdapter<SubscriptionOpsSnapshot>;
  readonly routesStore: StoreAdapter<RouteOpsSnapshot>;
  readonly viewEditorStore: StoreAdapter<ViewEditorSnapshot | null>;

  getViewStore(sessionId: string): StoreAdapter<ViewSessionSnapshot>;
  getMediaStageStore(paneId: string): StoreAdapter<MediaStageSnapshot>;
  getInspectorStore(paneId: string): StoreAdapter<InspectorSnapshot>;

  dispatchWorkspace(intent: WorkspaceIntent): Promise<void>;
  computeWorkspaceLayout(
    bounds: LayoutRect,
    chrome?: Partial<LayoutChrome>,
  ): Promise<ComputedLayout> | ComputedLayout;

  openView(sessionId: string, viewId: string, context?: ViewOpenContext): Promise<void>;
  openBatchView(sessionId: string, batchContext: BatchViewOpenContext): Promise<void>;
  dispatchView(sessionId: string, intent: ViewIntent): Promise<void>;
  setViewportAnchor(sessionId: string, anchor: ViewportAnchorState): Promise<void>;
  reloadViewDefinition(sessionId: string, viewId: string): Promise<void>;
  dispatchViewRowAction(
    sessionId: string,
    rowId: string,
    actionKey: string,
    payloadJson?: string,
    target?: RowActionTarget,
  ): Promise<void>;

  dispatchInspector(paneId: string, intent: InspectorIntent): Promise<void>;
  dispatchActionCenter(intent: ActionIntent): Promise<void>;
  /**
   * Authoritative host lookup backed by Rust `TroveUiCoordinatorHandle.resolve_work_rating_context_json`
   * returning OCC `expected_version` and `previous_rating100` for a Work (used by keyboard rating
   * shortcuts when the focused media stage target is not present in the active view window).
   */
  lookupWorkRatingContext?(
    workId: string,
  ): Promise<WorkRatingContext | null> | WorkRatingContext | null;

  dispatchMediaStage(paneId: string, intent: MediaStageIntent): Promise<void>;
  /**
   * Explicitly open an independently supplied target. Row activation sends only
   * `open_media` because Rust routes its resolved target to the workspace.
   */
  openMediaFromView?(
    tabId: string,
    viewPaneId: string,
    target: MediaOpenTarget,
  ): Promise<string | null>;
  openMediaSequenceFromView(
    paneId: string,
    sessionId: string,
    rowId: string,
    memberIndex?: number | null,
  ): Promise<void>;

  /**
   * Sink 5: Report only this pane's visible index range `[visibleStart, visibleEnd)` to Rust
   * `TroveUiCoordinatorHandle.report_pane_thumbnail_range` for multi-pane aggregation.
   */
  reportPaneThumbnailRange?(
    paneId: string,
    visibleStart: number,
    visibleEnd: number,
    prefetchPad?: number,
    derivationKind?: ThumbnailDerivationKind,
    pixelTier?: ThumbnailPixelTier,
  ): Promise<void>;

  /** Sink 9b: Load persisted list column preferences from Rust `UiStoragePort`. */
  loadListColumnPreferences?(viewKey: string): Promise<ListColumnPreferences | null>;
  /** Sink 9b: Save list column preferences to Rust `UiStoragePort`. */
  saveListColumnPreferences?(viewKey: string, prefs: ListColumnPreferences): Promise<void>;

  openViewEditor(existingViewId?: string | null): Promise<void>;
  dispatchViewEditor(intent: ViewEditorIntent): Promise<void>;
  reconcilePendingSaveAs(): Promise<void>;
  closeViewEditor(): Promise<void>;

  dispatchActivity(intent: ActivityIntent): Promise<void>;
  dispatchSubscriptions(intent: SubscriptionOpsIntent): Promise<void>;
  dispatchRoutes(intent: RouteOpsIntent): Promise<void>;

  openExternal?(url: string): Promise<void>;
  revealInFileManager?(fileId: string): Promise<void>;
}
