import type { StarRating, StoreAdapter } from "@trove/components";
import type {
  ActionCenterSnapshot,
  ActionIntent,
  ActivityIntent,
  ActivitySnapshot,
  ConnectionSnapshot,
  InspectorIntent,
  InspectorSnapshot,
  ItemVersion,
  RatingFilterMode,
  UndoToken,
  ViewIntent,
  ViewSessionSnapshot,
  ViewThisBatchState,
} from "@trove/panels";

export interface ChromeRuntimeLike {
  readonly sendMessage?: (message: unknown) => Promise<unknown>;
  readonly connect?: (info: { readonly name: string }) => {
    readonly onMessage?: { readonly addListener?: (cb: (frame: unknown) => void) => void };
    readonly onDisconnect?: { readonly addListener?: (cb: () => void) => void };
    readonly disconnect?: () => void;
  };
  readonly onMessage?: {
    readonly addListener?: (cb: (message: unknown) => void) => void;
    readonly removeListener?: (cb: (message: unknown) => void) => void;
  };
}

export interface ChromeExtensionApiLike {
  readonly runtime?: ChromeRuntimeLike;
}

export interface ExtensionHostCapabilities {
  readonly canQueryLibrary: boolean;
  readonly libraryDisabledReason: string | null;
  readonly canWriteRating: boolean;
  readonly writeDisabledReason: string | null;
  readonly canControlJobs: boolean;
  readonly controlDisabledReason: string | null;
  readonly canViewJobResults: boolean;
  readonly jobResultsDisabledReason: string | null;
  readonly canReconcileReceipts: boolean;
  readonly commandReceiptsDisabledReason: string | null;
}

export interface ExtensionMetaSnapshot {
  readonly isSidePanel: boolean;
  readonly activeRatingFilter: RatingFilterMode;
  readonly batchFilterWorkIds: readonly string[] | null;
  readonly batchFilterRunCommandId: string | null;
  readonly readOnly: boolean;
  readonly capabilities: ExtensionHostCapabilities;
  readonly lastResyncAtMs: number | null;
}

export interface ExtensionJobIdentity {
  readonly node_id: string;
  readonly workspace_id: string;
  readonly namespace: string;
  readonly run_command_id: string;
}

export type ExtensionJobAction = "pause" | "resume" | "cancel" | "retry";

export type ExtensionActivityIntent =
  | ActivityIntent
  | {
      readonly kind: "set_job_expanded";
      readonly run_command_id: string;
      readonly expanded: boolean;
      readonly node_id?: string;
      readonly workspace_id?: string;
      readonly namespace?: string;
    }
  | {
      readonly kind: "load_more_targets";
      readonly run_command_id: string;
      readonly node_id?: string;
      readonly workspace_id?: string;
      readonly namespace?: string;
      readonly cursor?: string | null;
      readonly limit?: number | null;
    }
  | {
      readonly kind: "pause_job" | "resume_job" | "cancel_job" | "open_view_this_batch";
      readonly run_command_id: string;
      readonly node_id?: string;
      readonly workspace_id?: string;
      readonly namespace?: string;
      readonly command_id?: string;
    };

export interface ExtensionPanelBridgeStores {
  readonly connection: StoreAdapter<ConnectionSnapshot>;
  readonly activity: StoreAdapter<ActivitySnapshot>;
  readonly view: StoreAdapter<ViewSessionSnapshot>;
  readonly inspector: StoreAdapter<InspectorSnapshot>;
  readonly actions: StoreAdapter<ActionCenterSnapshot>;
  readonly meta: StoreAdapter<ExtensionMetaSnapshot>;
}

export interface RatingWriteOptions {
  readonly commandId?: string;
  readonly previousRating100?: number | null;
  readonly rowId?: string | null;
}

export interface ExtensionPanelBridge {
  readonly stores: ExtensionPanelBridgeStores;
  readonly resync: (options?: { readonly reconnect?: boolean }) => Promise<unknown>;
  readonly reloadConflict: (
    workId?: string | null,
    commandId?: string | null,
  ) => Promise<unknown>;
  readonly reconnectPort: () => void;
  readonly markDisconnected: (reason?: string, payload?: unknown) => Promise<boolean>;
  readonly applyFullSnapshot: (
    payload: unknown,
    options?: { readonly isHandshake?: boolean },
  ) => Promise<boolean>;
  readonly controlJob: (
    jobAction: ExtensionJobAction,
    jobIdentity: string | Partial<ExtensionJobIdentity>,
    options?: { readonly commandId?: string },
  ) => Promise<unknown>;
  readonly rateWork: (
    workId: string,
    stars: StarRating,
    expectedVersion?: ItemVersion | null,
    options?: RatingWriteOptions,
  ) => Promise<unknown>;
  readonly clearWorkRating: (
    workId: string,
    expectedVersion?: ItemVersion | null,
    options?: RatingWriteOptions,
  ) => Promise<unknown>;
  readonly undoRating: (
    undoToken: UndoToken,
    options?: { readonly newCommandId?: string },
  ) => Promise<unknown>;
  readonly setRatingFilter: (nextFilter: RatingFilterMode) => void;
  readonly openBatchWorks: (
    workIds: readonly string[],
    fileIds?: readonly string[],
    batch?: ViewThisBatchState | null,
  ) => void;
  readonly clearBatchFilter: () => void;
  readonly handleViewIntent: (intent: ViewIntent) => Promise<unknown>;
  readonly handleInspectorIntent: (intent: InspectorIntent) => Promise<unknown>;
  readonly handleActionIntent: (intent: ActionIntent) => Promise<unknown>;
  readonly handleActivityIntent: (intent: ExtensionActivityIntent) => Promise<unknown>;
  readonly destroy: () => void;
}

export interface CreateExtensionPanelBridgeOptions {
  readonly api?: ChromeExtensionApiLike | undefined;
  readonly isSidePanel?: boolean;
  readonly createCommandId?: () => string;
  readonly now?: () => number;
  readonly onOpenLibraryTab?: ((workIds: readonly string[], batch: ViewThisBatchState | null) => void) | null;
  readonly reconnectBaseDelayMs?: number;
  readonly reconnectMaxDelayMs?: number;
  readonly maxReconnectAttempts?: number;
}

export function createExtensionPanelBridge(
  options?: CreateExtensionPanelBridgeOptions,
): ExtensionPanelBridge;

export function describeHostCapabilities(
  connection: ConnectionSnapshot | null | undefined,
  options?: { readonly readOnly?: boolean },
): ExtensionHostCapabilities;

export function formatJobIdentityKey(identity?: Partial<ExtensionJobIdentity>): string;
