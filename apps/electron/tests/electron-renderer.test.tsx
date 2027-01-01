import { afterEach, describe, expect, it } from "bun:test";
import type {
  ActionCenterSnapshot,
  ActivitySnapshot,
  ComputedLayout,
  ConnectionSnapshot,
  InspectorSnapshot,
  MediaOpenTarget,
  MediaStageSnapshot,
  MediaSurfaceRenderContext,
  RouteOpsSnapshot,
  SubscriptionOpsSnapshot,
  ViewEditorSnapshot,
  ViewSessionSnapshot,
  WorkspaceSnapshot,
} from "@trove/panels";
import {
  MockDocument,
  MockElement,
  MockEvent,
  act,
  fireEvent,
  installMockDom,
  mountReact,
  setControlValue,
} from "../../../packages/components/tests/dom-harness.ts";
import type { MountedRender } from "../../../packages/components/tests/dom-harness.ts";
import { App } from "../src/App.tsx";
import {
  ElectronMediaSurface,
  detachAllActiveMediaElements,
} from "../src/ElectronMediaSurface.tsx";
import type {
  DesktopCapabilitiesResponse,
  DesktopConnectConfig,
  DesktopDispatchDecision,
  DesktopHostError,
  DesktopSnapshotBatch,
  DesktopSnapshotCursor,
  TroveDesktopBridge,
} from "../src/desktop-bridge.ts";
import { createElectronTroveHostClient } from "../src/host-client.ts";
import type { MountedElectronApp } from "../src/main.tsx";

const UUID_V7_RE =
  /^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/;

let activeMount: MountedRender | null = null;
let extraDomRestore: (() => void) | null = null;

afterEach(() => {
  detachAllActiveMediaElements();
  activeMount?.cleanup();
  activeMount = null;
  extraDomRestore?.();
  extraDomRestore = null;
});

interface AudioLogEntry {
  readonly id: string;
  readonly muted: boolean;
}

class MockHTMLMediaElement extends MockElement {
  private _muted = false;
  private _currentTime = 0;
  private _volume = 1;
  readyState = 0;
  duration = Number.NaN;
  paused = true;
  error: { code: number; message: string } | null = null;
  playCalls = 0;
  pauseCalls = 0;
  loadCalls = 0;
  readonly currentTimeHistory: number[] = [];
  readonly audioLog: AudioLogEntry[];
  readonly logId: string;

  constructor(tagName: string, doc: MockDocument, audioLog: AudioLogEntry[], logId: string) {
    super(tagName, doc);
    this.audioLog = audioLog;
    this.logId = logId;
  }

  get src(): string {
    return this.getAttribute("src") ?? "";
  }
  set src(val: string) {
    if (val === "") {
      this.removeAttribute("src");
    } else {
      this.setAttribute("src", val);
    }
  }

  get muted(): boolean {
    return this._muted;
  }
  set muted(val: boolean) {
    const next = Boolean(val);
    if (this._muted !== next) {
      this._muted = next;
      this.audioLog.push({ id: this.logId, muted: next });
    }
  }

  get volume(): number {
    return this._volume;
  }
  set volume(val: number) {
    this._volume = val;
  }

  get currentTime(): number {
    return this._currentTime;
  }
  set currentTime(val: number) {
    this._currentTime = val;
    this.currentTimeHistory.push(val);
  }

  play(): Promise<void> {
    this.playCalls += 1;
    this.paused = false;
    return Promise.resolve();
  }

  pause(): void {
    this.pauseCalls += 1;
    this.paused = true;
  }

  load(): void {
    this.loadCalls += 1;
  }
}

function patchMediaElementsInDom(doc: MockDocument): {
  readonly mediaElements: MockHTMLMediaElement[];
  readonly audioLog: AudioLogEntry[];
} {
  const mediaElements: MockHTMLMediaElement[] = [];
  const audioLog: AudioLogEntry[] = [];
  const origCreate = doc.createElement.bind(doc);
  doc.createElement = (tagName: string): MockElement => {
    const lower = tagName.toLowerCase();
    if (lower === "video" || lower === "audio") {
      const id = `${lower}-${mediaElements.length + 1}`;
      const el = new MockHTMLMediaElement(lower, doc, audioLog, id);
      mediaElements.push(el);
      return el;
    }
    return origCreate(tagName);
  };
  return { mediaElements, audioLog };
}

function makeDecision(
  instanceId: string,
  revision = "1",
  admission: DesktopDispatchDecision["admission"] = "applied",
): DesktopDispatchDecision {
  return {
    admission,
    instanceId,
    sequence: revision,
    revision,
    viewRevision: revision,
    pendingRevision: "0",
    eventCursor: revision,
    factsJson: [],
  };
}

function makeCursor(
  partial: {
    readonly domain: DesktopSnapshotCursor["domain"];
    readonly handleId: string;
    readonly instanceId?: string;
    readonly sessionInstanceId: number;
    readonly sequence?: string | number | bigint;
    readonly generation: string | number | bigint;
    readonly revision: string | number | bigint;
    readonly viewRevision?: string | number | bigint;
    readonly pendingRevision?: string | number | bigint;
    readonly eventCursor?: string | number | bigint;
    readonly payloadJson: string;
    readonly emittedAtMs: number;
    readonly mediaStream?: DesktopSnapshotCursor["mediaStream"];
    readonly thumbnailUrls?: DesktopSnapshotCursor["thumbnailUrls"];
    readonly rowPatch?: {
      readonly baseRevision: string | number | bigint;
      readonly lists: NonNullable<DesktopSnapshotCursor["rowPatch"]>["lists"];
    };
  },
): DesktopSnapshotCursor {
  const revStr = String(partial.revision);
  const seqStr = partial.sequence !== undefined ? String(partial.sequence) : revStr;
  return {
    domain: partial.domain,
    handleId: partial.handleId,
    instanceId:
      partial.instanceId ?? `${partial.domain}:${partial.handleId}:inst-${partial.sessionInstanceId}`,
    sessionInstanceId: partial.sessionInstanceId,
    sequence: seqStr,
    generation: String(partial.generation),
    revision: revStr,
    viewRevision: partial.viewRevision !== undefined ? String(partial.viewRevision) : revStr,
    pendingRevision: partial.pendingRevision !== undefined ? String(partial.pendingRevision) : "0",
    eventCursor: partial.eventCursor !== undefined ? String(partial.eventCursor) : seqStr,
    payloadJson: partial.payloadJson,
    emittedAtMs: partial.emittedAtMs,
    ...(partial.mediaStream !== undefined ? { mediaStream: partial.mediaStream } : {}),
    ...(partial.thumbnailUrls !== undefined ? { thumbnailUrls: partial.thumbnailUrls } : {}),
    ...(partial.rowPatch !== undefined
      ? {
          rowPatch: {
            baseRevision: String(partial.rowPatch.baseRevision),
            lists: partial.rowPatch.lists,
          },
        }
      : {}),
  };
}

function makeSampleTarget(overrides: Partial<MediaOpenTarget> = {}): MediaOpenTarget {
  return {
    session_id: "vs-1",
    query_generation: "1",
    row_id: "row-1",
    title: "Alpine Sunset.mp4",
    work_id: "work-1",
    artifact_id: "art-1",
    binding_id: "bind-1",
    file_id: "file-1",
    expected_hash: "hash-file-1",
    expected_size: 1_048_576,
    media_kind: "video",
    ...overrides,
  };
}

function makeMediaStageSnap(overrides: Partial<MediaStageSnapshot> = {}): MediaStageSnapshot {
  return {
    pane_id: "pane-media-1",
    open_id: "test-open",
    media_generation: "3",
    current_target: makeSampleTarget(),
    group_index: 0,
    member_index: 0,
    group_count: 2,
    member_count: 1,
    playback_state: { state: "paused" },
    playback_intent: "paused",
    position_ms: 0,
    restore_pending_position_ms: null,
    position_is_explicit: false,
    duration_ms: 120_000,
    volume: 1,
    user_muted: false,
    last_rendered_frame_generation: null,
    boundary_notice: null,
    has_prev_page: false,
    has_next_page: false,
    loading_boundary: false,
    close_phase: { phase: "idle" },
    ...overrides,
  };
}

function makeSplitWorkspaceSnap(): WorkspaceSnapshot {
  return {
    workspace_id: "ws-desktop",
    active_tab_id: "tab-split",
    active_fixed_entry: null,
    focused_pane_id: "pane-view-1",
    active_audio_pane_id: "pane-media-1",
    icon_only_tabs: [],
    normal_tabs: ["tab-split", "tab-subs"],
    unpinned_tabs: [],
    fixed_bottom: [
      { kind: "routes", title: "Routes" },
      { kind: "jobs", title: "Activity", jobs_badge: { active_count: 1, has_error: false } },
    ],
    tabs: {
      "tab-split": {
        tab_id: "tab-split",
        title: "Library Split",
        pin_state: "normal",
        kind: { kind: "split", source_tab_id: "tab-split", source_view_id: "recent_imports" },
        root: {
          node: "split",
          id: "split-root",
          axis: "horizontal",
          ratio: 0.5,
          first: {
            node: "leaf",
            pane_id: "pane-view-1",
            kind: {
              kind: "view",
              session_id: "vs-1",
              context: { view_id: "recent_imports", layout: "list" },
            },
          },
          second: {
            node: "leaf",
            pane_id: "pane-media-1",
            kind: {
              kind: "media",
              binding: {
                title: "Alpine Sunset.mp4",
                row_id: "row-1",
                work_id: "work-1",
                artifact_id: "art-1",
                binding_id: "bind-1",
                file_id: "file-1",
                expected_hash: "hash-file-1",
                expected_size: 1_048_576,
                media_kind: "video",
              },
              position_ms: 0,
              is_playing: false,
              was_playing_before_leave: false,
              player_pinned: false,
              volume: 1,
              user_muted: false,
            },
          },
        },
        maximized_pane_id: null,
        stacked_selections: {},
      },
      "tab-subs": {
        tab_id: "tab-subs",
        title: "Subscriptions",
        pin_state: "normal",
        kind: { kind: "independent", view_id: "subscriptions" },
        root: {
          node: "leaf",
          pane_id: "pane-subs-1",
          kind: {
            kind: "view",
            session_id: "vs-subs",
            context: { view_id: "subscriptions", layout: "list" },
          },
        },
        maximized_pane_id: null,
        stacked_selections: {},
      },
    },
    closed: false,
  };
}

function makeViewSnap(overrides: Partial<ViewSessionSnapshot> = {}): ViewSessionSnapshot {
  return {
    session_id: "vs-1",
    view_id: "recent_imports",
    title: "Recent Imports",
    source_kind: "works",
    generation: "1",
    revision: "1",
    phase: { phase: "ready" },
    capabilities: {
      can_search: true,
      can_rate: true,
      can_edit_view: true,
      can_rerandomize: false,
      supported_layouts: ["list", "gallery", "column"],
    },
    layout: "list",
    sections: [],
    rows: [
      {
        row_id: "row-1",
        work_id: "work-1",
        title: "Alpine Sunset",
        fields: [{ key: "work.rating100", format: "rating", value: { kind: "rating100", value: 80 } }],
        media_ref: {
          file_id: "file-1",
          expected_hash: "hash-file-1",
          expected_size: 1_048_576,
          media_type: "video/mp4",
          media_kind: "video",
        },
        binding: {
          artifact_id: "art-1",
          binding_id: "bind-1",
          file_id: "file-1",
          expected_hash: "hash-file-1",
          expected_size: 1_048_576,
          is_directory: false,
        },
        available_actions: [{ key: "work.rate", scope: "row", enabled: true }],
        current_rating100: 80,
        work_version: [{ peer_id: "1", counter: 7 }],
      },
    ],
    selection: "row-1",
    has_previous: false,
    has_next: false,
    resident_page_count: 1,
    total_rows: 1,
    pending_actions: [],
    search: { is_active: false, input_expanded: false, query_text: "", readiness: "ready" },
    list_columns: {
      is_compact: false,
      show_sticky_header: true,
      available_width: 600,
      min_wide_width: 400,
      visible_columns: [
        { field_key: "work.title", label: "Title", width: 240, min_width: 140, sortable: true, compact_priority: 0 },
      ],
      overflow_to_inspector: [],
    },
    ...overrides,
  };
}

function createMockDesktopBridge(options: {
  readonly computeLayoutImpl?: (req: { bounds: { width: number; height: number } }) => Promise<ComputedLayout>;
  readonly coordinatorAttached?: boolean;
  readonly reconcilePanesImpl?: () => Promise<import("@trove/panels").PaneReconcileSummary>;
} = {}) {
  const batchListeners = new Set<(batch: DesktopSnapshotBatch) => void>();
  const errorListeners = new Set<(err: DesktopHostError) => void>();
  const closeListeners = new Set<() => void>();
  const calls: Array<{ readonly method: string; readonly arg?: unknown }> = [];
  const snapshots = new Map<string, DesktopSnapshotCursor>();
  let connected = false;
  let seq = 1;
  let acknowledgedCloseCalls: Array<string | null | undefined> = [];

  const emitBatch = (updates: readonly DesktopSnapshotCursor[]) => {
    const batch: DesktopSnapshotBatch = { seq: seq++, updates };
    for (const cursor of updates) {
      if (!cursor.rowPatch) {
        snapshots.set(`${cursor.domain}:${cursor.handleId}`, cursor);
      }
    }
    for (const listener of Array.from(batchListeners)) {
      listener(batch);
    }
  };

  const emitError = (error: DesktopHostError) => {
    for (const listener of Array.from(errorListeners)) {
      listener(error);
    }
  };

  const emitPrepareClose = () => {
    for (const listener of Array.from(closeListeners)) {
      listener();
    }
  };

  const makeCapabilities = (): DesktopCapabilitiesResponse => ({
    connected,
    lifecycleState: connected ? "open" : "idle",
    hostPolicy: {
      readOnlyCeiling: false,
      canWriteViews: true,
      localManagement: true,
      remoteManagement: false,
      managementNodeId: "node-local",
      canControlJobs: true,
      canManageSubscriptions: true,
      canManageRoutes: true,
      canPublishMounts: true,
    },
    portableManagementAttached: connected,
    coordinatorAttached: options.coordinatorAttached ?? true,
    portableManagementUnbacked: false,
    connection: connected
      ? {
          mode: "daemon",
          workspaceId: "ws-desktop",
          nodeId: "electron-desktop",
          readOnlyCeiling: false,
          portableManagementAttached: true,
        }
      : null,
    capabilities: connected
      ? {
          library_node_id: "electron-desktop",
          workspace_id: "ws-desktop",
          capabilities: {
            local_library: true,
            local_management: true,
            remote_media: false,
            remote_management: false,
            search_ready: true,
          },
          read_only_ceiling: false,
          can_write_views: true,
        }
      : null,
    openPanes: {
      views: connected ? ["vs-1"] : [],
      mediaStages: connected ? ["pane-media-1"] : [],
      inspectors: [],
    },
  });

  const bridge: TroveDesktopBridge = {
    async connect(config: DesktopConnectConfig) {
      calls.push({ method: "connect", arg: config });
      connected = true;
      return {
        connected: true,
        mode: config.mode,
        workspaceId: config.workspaceId,
        nodeId: config.nodeId ?? "electron-desktop",
        primaryCacheDir: "/tmp/cache",
        readOnlyCeiling: false,
        portableManagementAttached: true,
        coordinatorAttached: options.coordinatorAttached ?? true,
        capabilities: makeCapabilities().capabilities,
        domains: ["workspace", "connection", "actionCenter", "activity", "subscriptions", "routes"],
      };
    },
    async disconnect() {
      calls.push({ method: "disconnect" });
      connected = false;
      return { clean: true, unsettledTasks: 0, releasedHandles: 1, leakedHandles: 0, errors: [] };
    },
    async getCapabilities() {
      calls.push({ method: "getCapabilities" });
      return makeCapabilities();
    },
    async getSnapshot(domain, handleId = "default") {
      calls.push({ method: "getSnapshot", arg: { domain, handleId } });
      return snapshots.get(`${domain}:${handleId}`) ?? null;
    },
    async dispatch(request) {
      calls.push({ method: "dispatch", arg: request });
      return makeDecision(`${request.domain}:${request.handleId ?? "default"}:inst-1`, "2");
    },
    async computeWorkspaceLayout(request) {
      calls.push({ method: "computeWorkspaceLayout", arg: request });
      if (options.computeLayoutImpl) {
        return options.computeLayoutImpl(request);
      }
      const w = request.bounds.width;
      const h = request.bounds.height;
      const half = Math.max(1, w / 2);
      return {
        content_bounds: request.bounds,
        panes: {
          "pane-view-1": {
            pane_id: "pane-view-1",
            frame: { x: 0, y: 0, width: half, height: h },
            content_frame: { x: 0, y: 36, width: half, height: Math.max(0, h - 36) },
            degradation: {
              collapsed_search_and_secondary_tools: false,
              collapsed_secondary_list_columns: false,
              collapsed_distant_ancestor_columns: false,
              stacked_hidden: false,
            },
          },
          "pane-media-1": {
            pane_id: "pane-media-1",
            frame: { x: half, y: 0, width: half, height: h },
            content_frame: { x: half, y: 0, width: half, height: h },
            degradation: {
              collapsed_search_and_secondary_tools: false,
              collapsed_secondary_list_columns: false,
              collapsed_distant_ancestor_columns: false,
              stacked_hidden: false,
            },
          },
        },
        dividers: [],
        degradation: {
          any_search_collapsed: false,
          any_list_columns_collapsed: false,
          any_ancestor_columns_collapsed: false,
          stacked_subtrees: [],
        },
      };
    },
    async openBatchView(request) {
      calls.push({ method: "openBatchView", arg: request });
      emitBatch([
        makeCursor({
          domain: "view",
          handleId: request.paneId,
          sessionInstanceId: 5,
          generation: "1",
          revision: "1",
          payloadJson: JSON.stringify(
            makeViewSnap({
              session_id: request.paneId,
              view_id: `batch:${request.batchContext?.run_command_id ?? "run-1"}`,
              title: "Batch Results",
              batch_context: request.batchContext ?? null,
            }),
          ),
          emittedAtMs: Date.now(),
        }),
      ]);
      return makeDecision(`view:${request.paneId}:inst-5`, "1");
    },
    async setViewportAnchor(request) {
      calls.push({ method: "setViewportAnchor", arg: request });
      return makeDecision(`view:${request.paneId}:inst-1`, "2");
    },
    async reloadViewDefinition(request) {
      calls.push({ method: "reloadViewDefinition", arg: request });
      return makeDecision(`view:${request.paneId}:inst-1`, "2");
    },
    async dispatchViewRowAction(request) {
      calls.push({ method: "dispatchViewRowAction", arg: request });
      const snap: ActionCenterSnapshot = {
        commands: {
          [request.commandId]: {
            command_id: request.commandId,
            category: "work_write",
            action_key: request.actionKey,
            target_entity_id: request.rowId,
            frozen: { target_entity_id: request.rowId, params: {} },
            idempotent_reconcilable: true,
            status: { status: "pending" },
            created_at_ms: 1000,
            updated_at_ms: 1000,
          },
        },
        active_by_entity: { [request.rowId]: request.commandId },
        unresolved_count: 1,
        latest_undo: null,
        last_persist_error: null,
        read_only_ceiling: false,
        closed: false,
      };
      emitBatch([
        makeCursor({
          domain: "actionCenter",
          handleId: "default",
          sessionInstanceId: 1,
          generation: "0",
          revision: "2",
          payloadJson: JSON.stringify(snap),
          emittedAtMs: Date.now(),
        }),
      ]);
      return makeDecision("actionCenter:default:inst-1", "2");
    },
    async openMediaSequenceFromView(request) {
      calls.push({ method: "openMediaSequenceFromView", arg: request });
      emitBatch([
        makeCursor({
          domain: "mediaStage",
          handleId: request.paneId,
          sessionInstanceId: 2,
          generation: "1",
          revision: "3",
          payloadJson: JSON.stringify(makeMediaStageSnap({ pane_id: request.paneId })),
          emittedAtMs: Date.now(),
          mediaStream: {
            url: "trove-media://media/tok-abc/handle-1",
            handleId: "handle-1",
            contentType: "video/mp4",
            sizeBytes: 1_048_576,
            etag: '"hash-file-1"',
          },
        }),
      ]);
      return makeDecision(`mediaStage:${request.paneId}:inst-2`, "3");
    },
    async openViewEditor(request) {
      calls.push({ method: "openViewEditor", arg: request });
      const editorSnap: ViewEditorSnapshot = {
        original_item_id: request?.existingViewId ?? null,
        phase: { phase: "editing" },
        draft: {
          version: 1,
          name: "Recent Imports",
          source: { kind: "Works" },
          presentation: { layout: "list" },
        },
        dirty: false,
        permissions: {
          can_write_views: true,
          can_publish_mounts: true,
          granted_action_permissions: [],
          denied_field_keys: [],
        },
        validation_errors: [],
        source_change_impact: {
          invalid_predicate_fields: [],
          invalid_groups: [],
          invalid_order_indices: [],
          invalid_presentation_fields: [],
          invalid_inspector_fields: [],
          invalid_actions: [],
        },
        invalidated_order_indices: [],
        order_targets: [],
        mount_plan_changed: false,
        mount_confirmation_required: false,
        mount_changes_confirmed: false,
      };
      return makeCursor({
        domain: "viewEditor",
        handleId: "default",
        sessionInstanceId: 1,
        generation: "0",
        revision: "1",
        payloadJson: JSON.stringify(editorSnap),
        emittedAtMs: Date.now(),
      });
    },
    async closeViewEditor() {
      calls.push({ method: "closeViewEditor" });
      return { closed: true };
    },
    async reconcilePendingSaveAs() {
      calls.push({ method: "reconcilePendingSaveAs" });
      return makeDecision("viewEditor:default:inst-1", "2");
    },
    async openMediaFromView(request) {
      calls.push({ method: "openMediaFromView", arg: request });
      return `media-${request.viewPaneId}`;
    },
    async reconcilePanes() {
      calls.push({ method: "reconcilePanes" });
      if (options.reconcilePanesImpl) {
        return options.reconcilePanesImpl();
      }
      return {
        spawned_view_panes: [],
        spawned_media_panes: [],
        spawned_inspector_panes: [],
        retired_view_panes: [],
        retired_media_panes: [],
        retired_inspector_panes: [],
        retirement_errors: [],
      };
    },
    async reportPaneThumbnailRange(request) {
      calls.push({ method: "reportPaneThumbnailRange", arg: request });
    },
    async loadListColumnPreferences(request) {
      calls.push({ method: "loadListColumnPreferences", arg: request });
      return {
        columns: [
          {
            field_key: "work.title",
            label: "Title",
            width: 280,
            min_width: 140,
            sortable: true,
            compact_priority: 0,
          },
        ],
      };
    },
    async saveListColumnPreferences(request) {
      calls.push({ method: "saveListColumnPreferences", arg: request });
    },
    async lookupWorkRatingContext(request) {
      calls.push({ method: "lookupWorkRatingContext", arg: request });
      if (request.workId === "work-1") {
        return {
          work_id: "work-1",
          expected_version: [{ peer_id: "1", counter: 9 }],
          previous_rating100: 100,
          binding_id: "bind-1",
        };
      }
      if (request.workId === "work-remote-only") {
        return {
          work_id: "work-remote-only",
          expected_version: [{ peer_id: "9007199254740993", counter: 4 }],
          previous_rating100: 60,
          binding_id: "bind-remote",
        };
      }
      return null;
    },
    async requestThumbnail(request) {
      calls.push({ method: "requestThumbnail", arg: request });
      return makeDecision("thumbnails:default:inst-1", "2");
    },
    onSnapshotBatch(listener) {
      batchListeners.add(listener);
      return () => batchListeners.delete(listener);
    },
    onHostError(listener) {
      errorListeners.add(listener);
      return () => errorListeners.delete(listener);
    },
    onPrepareClose(listener) {
      closeListeners.add(listener);
      return () => closeListeners.delete(listener);
    },
    acknowledgeClose(error) {
      acknowledgedCloseCalls.push(error);
    },
  };

  return {
    bridge,
    calls,
    snapshots,
    emitBatch,
    emitError,
    emitPrepareClose,
    getBatchListenerCount: () => batchListeners.size,
    getErrorListenerCount: () => errorListeners.size,
    getCloseListenerCount: () => closeListeners.size,
    getAcknowledgedCloseCalls: () => acknowledgedCloseCalls,
    setConnected: (flag: boolean) => {
      connected = flag;
    },
  };
}

describe("createElectronTroveHostClient", () => {
  it("enforces monotonic (sessionInstanceId, revision) ordering and strict referential stability", async () => {
    const mock = createMockDesktopBridge();
    const client = createElectronTroveHostClient(mock.bridge);

    const viewStore = client.getViewStore("vs-1");
    let viewNotifies = 0;
    const unsubView = viewStore.subscribe(() => {
      viewNotifies += 1;
    });

    const payloadA = JSON.stringify(makeViewSnap({ title: "Alpha", revision: "5" }));
    mock.emitBatch([
      makeCursor({
        domain: "view",
        handleId: "vs-1",
        sessionInstanceId: 1,
        generation: "1",
        revision: "5",
        payloadJson: payloadA,
        emittedAtMs: 100,
      }),
    ]);
    expect(viewNotifies).toBe(1);
    const snapAfterFirst = viewStore.getSnapshot();
    expect(snapAfterFirst.title).toBe("Alpha");

    // 1. Older revision (3 < 5) on same sessionInstanceId MUST be dropped!
    mock.emitBatch([
      makeCursor({
        domain: "view",
        handleId: "vs-1",
        sessionInstanceId: 1,
        generation: "1",
        revision: "3",
        payloadJson: JSON.stringify(makeViewSnap({ title: "Stale", revision: "3" })),
        emittedAtMs: 101,
      }),
    ]);
    expect(viewNotifies).toBe(1);
    expect(Object.is(viewStore.getSnapshot(), snapAfterFirst)).toBe(true);

    // 2. Identical payload at higher revision MUST preserve exact reference & NOT notify React!
    mock.emitBatch([
      makeCursor({
        domain: "view",
        handleId: "vs-1",
        sessionInstanceId: 1,
        generation: "1",
        revision: "6",
        payloadJson: payloadA,
        emittedAtMs: 102,
      }),
    ]);
    expect(viewNotifies).toBe(1);
    expect(Object.is(viewStore.getSnapshot(), snapAfterFirst)).toBe(true);

    // 3. Reopened pane with higher sessionInstanceId=2 resets revision to 1 and MUST be accepted!
    mock.emitBatch([
      makeCursor({
        domain: "view",
        handleId: "vs-1",
        sessionInstanceId: 2,
        generation: "1",
        revision: "1",
        payloadJson: JSON.stringify(makeViewSnap({ title: "Reopened", revision: "1" })),
        emittedAtMs: 103,
      }),
    ]);
    expect(viewNotifies).toBe(2);
    expect(viewStore.getSnapshot().title).toBe("Reopened");
    const snapReopened = viewStore.getSnapshot();

    // 4. Late message from older sessionInstanceId=1 with high revision=99 MUST be dropped!
    mock.emitBatch([
      makeCursor({
        domain: "view",
        handleId: "vs-1",
        sessionInstanceId: 1,
        generation: "1",
        revision: "99",
        payloadJson: JSON.stringify(makeViewSnap({ title: "Zombie", revision: "99" })),
        emittedAtMs: 104,
      }),
    ]);
    expect(viewNotifies).toBe(2);
    expect(Object.is(viewStore.getSnapshot(), snapReopened)).toBe(true);

    // 5. Referential stability for mediaStreamUrlsStore & thumbnailUrlsStore
    let mediaUrlNotifies = 0;
    const unsubMedia = client.mediaStreamUrlsStore.subscribe(() => {
      mediaUrlNotifies += 1;
    });
    const desc = {
      url: "trove-media://media/tok-1/h1",
      handleId: "h1",
      contentType: "video/mp4",
      sizeBytes: 1024,
    };
    mock.emitBatch([
      makeCursor({
        domain: "mediaStage",
        handleId: "pane-m1",
        sessionInstanceId: 1,
        generation: "1",
        revision: "1",
        payloadJson: JSON.stringify(makeMediaStageSnap({ pane_id: "pane-m1" })),
        emittedAtMs: 105,
        mediaStream: desc,
      }),
    ]);
    expect(mediaUrlNotifies).toBe(1);
    const urlsRef = client.mediaStreamUrlsStore.getSnapshot();
    mock.emitBatch([
      makeCursor({
        domain: "mediaStage",
        handleId: "pane-m1",
        sessionInstanceId: 1,
        generation: "1",
        revision: "2",
        payloadJson: JSON.stringify(makeMediaStageSnap({ pane_id: "pane-m1", position_ms: 500 })),
        emittedAtMs: 106,
        mediaStream: { ...desc },
      }),
    ]);
    expect(mediaUrlNotifies).toBe(1);
    expect(Object.is(client.mediaStreamUrlsStore.getSnapshot(), urlsRef)).toBe(true);

    unsubView();
    unsubMedia();
    client.dispose();
    expect(mock.getBatchListenerCount()).toBe(0);
    expect(mock.getErrorListenerCount()).toBe(0);
    expect(client.hostStatusStore.getSnapshot().disposed).toBe(true);
  });

  it("cancels out-of-order computeWorkspaceLayout races so slower older results never overwrite newer layout", async () => {
    const resolvers: Array<{ width: number; resolve: (layout: ComputedLayout) => void }> = [];
    const mock = createMockDesktopBridge({
      computeLayoutImpl: (req) =>
        new Promise<ComputedLayout>((resolve) => {
          resolvers.push({ width: req.bounds.width, resolve });
        }),
    });
    const client = createElectronTroveHostClient(mock.bridge);
    await client.connect({ mode: "openExisting", root: "/tmp/lib", workspaceId: "ws-1" });

    const pSlowOld = client.computeWorkspaceLayout({ x: 0, y: 0, width: 800, height: 600 });
    const pFastNew = client.computeWorkspaceLayout({ x: 0, y: 0, width: 1400, height: 900 });

    const makeLayout = (w: number, h: number): ComputedLayout => ({
      content_bounds: { x: 0, y: 0, width: w, height: h },
      panes: {},
      dividers: [],
      degradation: {
        any_search_collapsed: false,
        any_list_columns_collapsed: false,
        any_ancestor_columns_collapsed: false,
        stacked_subtrees: [],
      },
    });

    // Newer 1400px request settles FIRST
    resolvers[1]!.resolve(makeLayout(1400, 900));
    const fastResult = await pFastNew;
    expect(fastResult.content_bounds.width).toBe(1400);

    // Older slow 800px request settles LATER -> MUST NOT regress to 800!
    resolvers[0]!.resolve(makeLayout(800, 600));
    const slowResult = await pSlowOld;
    expect(slowResult.content_bounds.width).toBe(1400);

    client.dispose();
  });

  it("implements lookupWorkRatingContext (Rust coordinator), Wave 3C coordinator methods, dispatchViewRowAction (UUID v7), openBatchView, and editor lifecycle", async () => {
    const mock = createMockDesktopBridge({ coordinatorAttached: true });
    const client = createElectronTroveHostClient(mock.bridge);
    await client.connect({ mode: "openExisting", root: "/tmp/lib", workspaceId: "ws-1" });

    // Authoritative lookupWorkRatingContext delegates directly to Rust coordinator via IPC (zero JS scraping!)
    const fromRust = await client.lookupWorkRatingContext!("work-1");
    expect(fromRust).toEqual({
      work_id: "work-1",
      expected_version: [{ peer_id: "1", counter: 9 }],
      previous_rating100: 100,
      binding_id: "bind-1",
    });

    // Lossless u64 peer_id string preserved; unknown work returns null (never blind null version!)
    const fromRemote = await client.lookupWorkRatingContext!("work-remote-only");
    expect(fromRemote?.expected_version).toEqual([{ peer_id: "9007199254740993", counter: 4 }]);
    expect(await client.lookupWorkRatingContext!("work-unknown")).toBeNull();

    // Wave 3C coordinator methods: openMediaFromView, reportPaneThumbnailRange, list column prefs
    const openedMediaPane = await client.openMediaFromView!("tab-1", "pane-view-1", makeSampleTarget());
    expect(openedMediaPane).toBe("media-pane-view-1");
    await client.reportPaneThumbnailRange!("pane-view-1", 0, 20, 6, "image_preview", "small");
    expect(mock.calls.some((c) => c.method === "reportPaneThumbnailRange")).toBe(true);

    const loadedPrefs = await client.loadListColumnPreferences!("recent_imports");
    expect(loadedPrefs?.columns[0]?.field_key).toBe("work.title");
    expect(loadedPrefs?.columns[0]?.width).toBe(280);
    await client.saveListColumnPreferences!("recent_imports", {
      columns: [
        {
          field_key: "work.title",
          label: "Title",
          width: 320,
          min_width: 140,
          sortable: true,
          compact_priority: 0,
        },
      ],
    });
    expect(mock.calls.some((c) => c.method === "saveListColumnPreferences")).toBe(true);

    // Seed presented view row so dispatchViewRowAction forwards the exact UI-presented target!
    mock.emitBatch([
      makeCursor({
        domain: "view",
        handleId: "vs-1",
        sessionInstanceId: 1,
        generation: "3",
        revision: "3",
        payloadJson: JSON.stringify(
          makeViewSnap({
            session_id: "vs-1",
            rows: [
              {
                row_id: "row-1",
                title: "Presented Row",
                subtitle: null,
                item_kind: "work",
                item_id: "item-presented-1",
                work_id: "work-presented-1",
                work_version: [{ peer_id: "1", counter: 7 }],
                current_rating100: 80,
                binding: { binding_id: "bind-presented-1", file_id: "file-presented-1" },
                thumbnail_key: null,
                actions: [],
              } as any,
            ],
          }),
        ),
        emittedAtMs: 12,
      }),
    ]);

    // dispatchViewRowAction generates RFC 9562 UUID v7, forwards UI-presented target, and updates actionCenterStore
    await client.dispatchViewRowAction("vs-1", "row-1", "work.rate", JSON.stringify({ stars: 5 }));
    const rowActionCall = mock.calls.find((c) => c.method === "dispatchViewRowAction")?.arg as {
      paneId: string;
      rowId: string;
      actionKey: string;
      commandId: string;
      payloadJson: string;
      target?: {
        rowId: string;
        itemId?: string | null;
        workId?: string | null;
        bindingJson?: string | null;
      };
    };
    expect(rowActionCall.paneId).toBe("vs-1");
    expect(rowActionCall.actionKey).toBe("work.rate");
    expect(UUID_V7_RE.test(rowActionCall.commandId)).toBe(true);
    expect(rowActionCall.target).toEqual({
      rowId: "row-1",
      itemId: "item-presented-1",
      workId: "work-presented-1",
      bindingJson: JSON.stringify({ binding_id: "bind-presented-1", file_id: "file-presented-1" }),
    });
    expect(client.actionCenterStore.getSnapshot().unresolved_count).toBe(1);

    // Explicit RowActionTarget overrides even if viewStore changed afterward
    await client.dispatchViewRowAction(
      "vs-1",
      "row-1",
      "work.rate",
      JSON.stringify({ stars: 4 }),
      {
        row_id: "row-1",
        item_id: "file-explicit-9",
        work_id: "work-explicit-9",
        binding_json: '{"binding_id":"bind-explicit-9"}',
      },
    );
    const explicitRowCall = mock.calls
      .filter((c) => c.method === "dispatchViewRowAction")
      .at(-1)?.arg as { target?: unknown };
    expect(explicitRowCall.target).toEqual({
      rowId: "row-1",
      itemId: "file-explicit-9",
      workId: "work-explicit-9",
      bindingJson: '{"binding_id":"bind-explicit-9"}',
    });

    // openBatchView updates view store
    await client.openBatchView("vs-batch", {
      run_command_id: "run-42",
      work_ids: ["work-1"],
      batch_member_ids: ["file-1"],
    });
    expect(client.getViewStore("vs-batch").getSnapshot().title).toBe("Batch Results");

    // openViewEditor -> reconcilePendingSaveAs -> closeViewEditor
    await client.openViewEditor("recent_imports");
    expect(client.viewEditorStore.getSnapshot()?.draft.name).toBe("Recent Imports");
    await client.reconcilePendingSaveAs();
    await client.closeViewEditor();
    expect(client.viewEditorStore.getSnapshot()).toBeNull();

    client.dispose();
  });
});

describe("ElectronMediaSurface hardware streaming, true restore settle, Seek(0) guard, dual audio handoff, and teardown", () => {
  function mountSurfaceWithMockMedia(element: JSX.Element) {
    const dom = installMockDom();
    const { mediaElements, audioLog } = patchMediaElementsInDom(dom.document);
    extraDomRestore = dom.restore;

    const container = dom.document.createElement("div");
    dom.document.body.appendChild(container);
    const { createRoot } = require("react-dom/client") as typeof import("react-dom/client");
    const root = createRoot(container as unknown as Element);
    act(() => {
      root.render(element);
    });
    return {
      container,
      document: dom.document,
      mediaElements,
      audioLog,
      rerender: (next: JSX.Element) => {
        act(() => {
          root.render(next);
        });
      },
      unmount: () => {
        act(() => {
          root.unmount();
        });
      },
    };
  }

  it("waits for loadedmetadata -> seek -> seeked before dispatching restore_position_settled (never fakes settle)", () => {
    const settledPositions: number[] = [];
    const observedPositions: number[] = [];

    const makeCtx = (
      snapOverrides: Partial<MediaStageSnapshot> = {},
    ): MediaSurfaceRenderContext => {
      const snap = makeMediaStageSnap({
        restore_pending_position_ms: 42_500,
        ...snapOverrides,
      });
      return {
        snapshot: snap,
        target: snap.current_target!,
        isActiveAudio: true,
        effectiveMuted: false,
        isPlaying: false,
        restorePendingPositionMs: snap.restore_pending_position_ms ?? null,
        onObservePosition: (pos) => observedPositions.push(pos),
        onObserveFrame: () => {},
        onObserveError: () => {},
        onRestorePositionSettled: (pos) => settledPositions.push(pos),
      };
    };

    const descriptor = {
      url: "trove-media://media/tok-xyz/h-restore",
      handleId: "h-restore",
      contentType: "video/mp4",
    };

    const mounted = mountSurfaceWithMockMedia(
      <ElectronMediaSurface ctx={makeCtx()} streamDescriptor={descriptor} />,
    );
    const video = mounted.mediaElements[0]!;
    expect(video.getAttribute("src")).toBe(descriptor.url);
    expect(video.getAttribute("preload")).toBe("metadata");

    // 1. Before loadedmetadata: MUST NOT seek or settle!
    expect(video.currentTime).toBe(0);
    expect(settledPositions).toEqual([]);

    // Premature timeupdate at 0 ms before restore settles MUST be suppressed!
    act(() => {
      video.dispatchEvent(new MockEvent("timeupdate", { bubbles: false }));
    });
    expect(observedPositions).toEqual([]);

    // 2. loadedmetadata fires -> seeks to 42.5s, STILL does NOT settle before `seeked`!
    video.readyState = 1;
    video.duration = 120;
    act(() => {
      video.dispatchEvent(new MockEvent("loadedmetadata", { bubbles: false }));
    });
    expect(video.currentTime).toBe(42.5);
    expect(settledPositions).toEqual([]);

    // 3. `seeked` fires -> NOW dispatches restore_position_settled(42500)!
    act(() => {
      video.dispatchEvent(new MockEvent("seeked", { bubbles: false }));
    });
    expect(settledPositions).toEqual([42_500]);

    // 4. Unmount -> pauses, mutes, clears src, and calls load() to abort Range stream!
    mounted.unmount();
    expect(video.pauseCalls).toBeGreaterThanOrEqual(1);
    expect(video.muted).toBe(true);
    expect(video.getAttribute("src")).toBeNull();
    expect(video.loadCalls).toBeGreaterThanOrEqual(1);
  });

  it("settles 0 ms restore only after loadedmetadata confirms currentTime === 0", () => {
    const settledPositions: number[] = [];
    const snap = makeMediaStageSnap({ restore_pending_position_ms: 0 });
    const ctx: MediaSurfaceRenderContext = {
      snapshot: snap,
      target: snap.current_target!,
      isActiveAudio: true,
      effectiveMuted: false,
      isPlaying: false,
      restorePendingPositionMs: 0,
      onObservePosition: () => {},
      onObserveFrame: () => {},
      onObserveError: () => {},
      onRestorePositionSettled: (pos) => settledPositions.push(pos),
    };
    const descriptor = {
      url: "trove-media://media/tok-zero/h-zero",
      handleId: "h-zero",
      contentType: "video/mp4",
    };

    const mounted = mountSurfaceWithMockMedia(
      <ElectronMediaSurface ctx={ctx} streamDescriptor={descriptor} />,
    );
    const video = mounted.mediaElements[0]!;
    expect(settledPositions).toEqual([]);

    video.readyState = 1;
    video.duration = 60;
    act(() => {
      video.dispatchEvent(new MockEvent("loadedmetadata", { bubbles: false }));
    });
    expect(settledPositions).toEqual([0]);

    mounted.unmount();
  });

  it("protects explicit user Seek(0) from being clobbered by a stale restore_pending_position_ms", () => {
    const settledPositions: number[] = [];
    const descriptor = {
      url: "trove-media://media/tok-seek/h-seek",
      handleId: "h-seek",
      contentType: "video/mp4",
    };

    const makeCtx = (snap: MediaStageSnapshot): MediaSurfaceRenderContext => ({
      snapshot: snap,
      target: snap.current_target!,
      isActiveAudio: true,
      effectiveMuted: false,
      isPlaying: false,
      restorePendingPositionMs: snap.restore_pending_position_ms ?? null,
      onObservePosition: () => {},
      onObserveFrame: () => {},
      onObserveError: () => {},
      onRestorePositionSettled: (pos) => settledPositions.push(pos),
    });

    const initialSnap = makeMediaStageSnap({
      restore_pending_position_ms: 30_000,
      position_ms: 30_000,
      position_is_explicit: false,
    });
    const mounted = mountSurfaceWithMockMedia(
      <ElectronMediaSurface ctx={makeCtx(initialSnap)} streamDescriptor={descriptor} />,
    );
    const video = mounted.mediaElements[0]!;
    video.readyState = 1;
    video.duration = 120;
    act(() => {
      video.dispatchEvent(new MockEvent("loadedmetadata", { bubbles: false }));
    });
    expect(video.currentTime).toBe(30);

    // User explicitly seeks to 0 while stale restore_pending_position_ms=30000 is still present!
    const explicitZeroSnap = makeMediaStageSnap({
      restore_pending_position_ms: 30_000,
      position_ms: 0,
      position_is_explicit: true,
      playback_state: { state: "seeking", target_ms: 0 },
    });
    mounted.rerender(
      <ElectronMediaSurface ctx={makeCtx(explicitZeroSnap)} streamDescriptor={descriptor} />,
    );
    expect(video.currentTime).toBe(0);

    // Firing seeked after explicit Seek(0) MUST NOT emit stale restore settle for 30000 or jump back!
    act(() => {
      video.dispatchEvent(new MockEvent("seeked", { bubbles: false }));
    });
    expect(video.currentTime).toBe(0);
    expect(settledPositions).toEqual([]);

    mounted.unmount();
  });

  it("enforces dual-playback mute-before-activate handoff regardless of DOM order and obeys user_muted", () => {
    const descA = { url: "trove-media://media/tok/hA", handleId: "hA", contentType: "video/mp4" };
    const descB = { url: "trove-media://media/tok/hB", handleId: "hB", contentType: "video/mp4" };

    const makeCtx = (
      paneId: string,
      fileId: string,
      isActiveAudio: boolean,
      userMuted = false,
    ): MediaSurfaceRenderContext => {
      const snap = makeMediaStageSnap({
        pane_id: paneId,
        user_muted: userMuted,
        current_target: makeSampleTarget({ file_id: fileId, expected_hash: `hash-${fileId}` }),
      });
      return {
        snapshot: snap,
        target: snap.current_target!,
        isActiveAudio,
        effectiveMuted: userMuted || !isActiveAudio,
        isPlaying: true,
        restorePendingPositionMs: null,
        onObservePosition: () => {},
        onObserveFrame: () => {},
        onObserveError: () => {},
        onRestorePositionSettled: () => {},
      };
    };

    // Put Pane B BEFORE Pane A in DOM so B's layout effect runs FIRST during handoff!
    const mounted = mountSurfaceWithMockMedia(
      <div>
        <ElectronMediaSurface ctx={makeCtx("pane-B", "fB", false)} streamDescriptor={descB} />
        <ElectronMediaSurface ctx={makeCtx("pane-A", "fA", true)} streamDescriptor={descA} />
      </div>,
    );

    const elB = mounted.mediaElements[0]!;
    const elA = mounted.mediaElements[1]!;
    expect(elB.muted).toBe(true);
    expect(elA.muted).toBe(false);

    mounted.audioLog.length = 0;

    // Transfer active audio from A -> B even though B is earlier in React commit order!
    mounted.rerender(
      <div>
        <ElectronMediaSurface ctx={makeCtx("pane-B", "fB", true)} streamDescriptor={descB} />
        <ElectronMediaSurface ctx={makeCtx("pane-A", "fA", false)} streamDescriptor={descA} />
      </div>,
    );

    expect(elA.muted).toBe(true);
    expect(elB.muted).toBe(false);
    // Outgoing elA MUST be muted strictly BEFORE incoming elB is unmuted!
    expect(mounted.audioLog).toEqual([
      { id: elA.logId, muted: true },
      { id: elB.logId, muted: false },
    ]);

    // Manual user_muted=true on active audio pane B MUST mute it immediately
    mounted.rerender(
      <div>
        <ElectronMediaSurface ctx={makeCtx("pane-B", "fB", true, true)} streamDescriptor={descB} />
        <ElectronMediaSurface ctx={makeCtx("pane-A", "fA", false)} streamDescriptor={descA} />
      </div>,
    );
    expect(elB.muted).toBe(true);

    mounted.unmount();
  });
});

describe("Electron <App /> + <WorkspaceShell /> + mountElectronApp prepare-close drain", () => {
  it("mounts shared WorkspaceShell, connects safely, renders split media/subs/routes/activity, and drains prepare-close cleanly", async () => {
    const dom = installMockDom();
    const { mediaElements } = patchMediaElementsInDom(dom.document);
    extraDomRestore = dom.restore;

    const mock = createMockDesktopBridge();
    const wsSnap = makeSplitWorkspaceSnap();
    const viewSnap = makeViewSnap();
    const mediaSnap = makeMediaStageSnap();
    const connSnap: ConnectionSnapshot = {
      node_id: "electron-desktop",
      workspace_id: "ws-desktop",
      route_generation: "1",
      phase: "connected",
      capabilities: {
        local_library: true,
        local_management: true,
        remote_media: false,
        remote_management: false,
        search_ready: true,
      },
      capability_ceiling: {
        local_library: true,
        local_management: true,
        remote_media: false,
        remote_management: false,
        search_ready: true,
      },
      sync_commits: {},
      reconciling_commands: [],
      closed: false,
    };
    const subsSnap: SubscriptionOpsSnapshot = {
      node_id: "electron-desktop",
      workspace_id: "ws-desktop",
      groups: [
        {
          provider_id: "provider.alpha",
          label: "Alpha Feed",
          plugin_available: true,
          authorized: true,
          total_subscription_count: 1,
          supports_paid_sync: false,
          route_ready: true,
          accounts: [],
          entries: [],
          has_more: false,
          loading_page: false,
        },
      ],
      loading_groups: false,
      closed: false,
    };
    const routesSnap: RouteOpsSnapshot = {
      node_id: "electron-desktop",
      catalog: {
        generation: 1,
        direct_enabled: true,
        active_leases: 0,
        queued_leases: 0,
        closed: false,
        candidate_pending: false,
        subscriptions: [],
        nodes: [{ id: "node-1", name: "Edge Relay", enabled: true, subscription_id: "rs-1" }],
        pools: [],
      },
      provider_overrides: {},
      frozen_active_routes: {},
      refreshing_subscriptions: [],
      loading: false,
      closed: false,
    };
    const activitySnap: ActivitySnapshot = {
      node_id: "electron-desktop",
      workspace_id: "ws-desktop",
      jobs: [],
      has_more: false,
      badge: { active_count: 1, has_error: false },
      active_observation_counts: {},
      loading: false,
      closed: false,
    };

    const seedAllSnapshots = () => {
      mock.emitBatch([
        makeCursor({
          domain: "connection",
          handleId: "default",
          sessionInstanceId: 1,
          generation: "0",
          revision: "1",
          payloadJson: JSON.stringify(connSnap),
          emittedAtMs: 1,
        }),
        makeCursor({
          domain: "workspace",
          handleId: "default",
          sessionInstanceId: 1,
          generation: "0",
          revision: "1",
          payloadJson: JSON.stringify(wsSnap),
          emittedAtMs: 1,
        }),
        makeCursor({
          domain: "view",
          handleId: "vs-1",
          sessionInstanceId: 1,
          generation: "1",
          revision: "1",
          payloadJson: JSON.stringify(viewSnap),
          emittedAtMs: 1,
        }),
        makeCursor({
          domain: "mediaStage",
          handleId: "pane-media-1",
          sessionInstanceId: 1,
          generation: "3",
          revision: "1",
          payloadJson: JSON.stringify(mediaSnap),
          emittedAtMs: 1,
          mediaStream: {
            url: "trove-media://media/tok-split/h-video-1",
            handleId: "h-video-1",
            contentType: "video/mp4",
            sizeBytes: 1_048_576,
          },
        }),
        makeCursor({
          domain: "thumbnails",
          handleId: "default",
          sessionInstanceId: 1,
          generation: "1",
          revision: "1",
          payloadJson: JSON.stringify({ cache_bytes: 2048, closed: false }),
          emittedAtMs: 1,
          thumbnailUrls: {
            "hash-file-1:video_poster:small": "trove-media://thumb/tok-split/hash-file-1",
          },
        }),
        makeCursor({
          domain: "subscriptions",
          handleId: "default",
          sessionInstanceId: 1,
          generation: "0",
          revision: "1",
          payloadJson: JSON.stringify(subsSnap),
          emittedAtMs: 1,
        }),
        makeCursor({
          domain: "routes",
          handleId: "default",
          sessionInstanceId: 1,
          generation: "0",
          revision: "1",
          payloadJson: JSON.stringify(routesSnap),
          emittedAtMs: 1,
        }),
        makeCursor({
          domain: "activity",
          handleId: "default",
          sessionInstanceId: 1,
          generation: "0",
          revision: "1",
          payloadJson: JSON.stringify(activitySnap),
          emittedAtMs: 1,
        }),
      ]);
    };

    const container = dom.document.createElement("div");
    dom.document.body.appendChild(container);

    const { mountElectronApp } = await import("../src/main.tsx");
    let mountedApp!: MountedElectronApp;
    act(() => {
      mountedApp = mountElectronApp(container as unknown as Element, mock.bridge, {
        autoHydrate: false,
      });
    });

    // 1. Open Library Picker and connect strictly with safe fields (no forbidden host fields!)
    const toggleBtn = container.querySelector('[data-testid="electron-toggle-connect-picker"]')!;
    fireEvent(toggleBtn, "click");
    const rootInput = container.querySelector('[data-testid="electron-connect-root"]')!;
    setControlValue(rootInput, "/Users/test/trove-lib");
    const form = container.querySelector('[data-testid="electron-connect-form"]')!;
    fireEvent(form, "submit");
    await act(async () => {
      await Promise.resolve();
      await Promise.resolve();
    });

    const connectCall = mock.calls.find((c) => c.method === "connect")?.arg as Record<string, unknown>;
    expect(connectCall).toBeDefined();
    expect(connectCall.mode).toBe("openExisting");
    expect(connectCall.root).toBe("/Users/test/trove-lib");
    expect("readOnlyCeiling" in connectCall).toBe(false);
    expect("workspaceStorePath" in connectCall).toBe(false);
    expect("commandStorePath" in connectCall).toBe(false);

    // 2. Push split workspace + mediaStream + thumbnails -> verify zero-copy URLs rendered!
    await act(async () => {
      seedAllSnapshots();
      await Promise.resolve();
      await Promise.resolve();
    });

    expect(container.querySelector('[data-testid="workspace-shell"]')).not.toBeNull();
    expect(container.querySelector('[data-testid="workspace-view-pane-pane-view-1"]')).not.toBeNull();
    const video = container.querySelector('[data-testid="electron-media-video-pane-media-1"]');
    expect(video).not.toBeNull();
    expect(video?.getAttribute("src")).toBe("trove-media://media/tok-split/h-video-1");
    expect(mediaElements.length).toBeGreaterThanOrEqual(1);

    // 3. Switch fixed bottom entries -> verify Routes, Activity, and Subscriptions panels render!
    act(() => {
      mock.emitBatch([
        makeCursor({
          domain: "workspace",
          handleId: "default",
          sessionInstanceId: 1,
          generation: "0",
          revision: "2",
          payloadJson: JSON.stringify({ ...wsSnap, active_fixed_entry: "routes" }),
          emittedAtMs: 2,
        }),
      ]);
    });
    expect(container.textContent).toContain("Edge Relay");

    act(() => {
      mock.emitBatch([
        makeCursor({
          domain: "workspace",
          handleId: "default",
          sessionInstanceId: 1,
          generation: "0",
          revision: "3",
          payloadJson: JSON.stringify({ ...wsSnap, active_fixed_entry: "jobs" }),
          emittedAtMs: 3,
        }),
      ]);
    });
    expect(container.querySelector('[data-testid="jobs-activity-panel"]')).not.toBeNull();

    act(() => {
      mock.emitBatch([
        makeCursor({
          domain: "workspace",
          handleId: "default",
          sessionInstanceId: 1,
          generation: "0",
          revision: "4",
          payloadJson: JSON.stringify({
            ...wsSnap,
            active_fixed_entry: null,
            active_tab_id: "tab-subs",
          }),
          emittedAtMs: 4,
        }),
      ]);
    });
    expect(container.textContent).toContain("Alpha Feed");

    // Switch back to split tab so active <video> is mounted before prepare-close!
    act(() => {
      mock.emitBatch([
        makeCursor({
          domain: "workspace",
          handleId: "default",
          sessionInstanceId: 1,
          generation: "0",
          revision: "5",
          payloadJson: JSON.stringify(wsSnap),
          emittedAtMs: 5,
        }),
      ]);
    });
    const activeVideo = mediaElements[mediaElements.length - 1]!;
    expect(activeVideo.getAttribute("src")).toBe("trove-media://media/tok-split/h-video-1");

    // 4. Main process triggers prepare-close -> detaches <video>, disposes client, unmounts React, calls acknowledgeClose(null)!
    act(() => {
      mock.emitPrepareClose();
    });

    expect(activeVideo.pauseCalls).toBeGreaterThanOrEqual(1);
    expect(activeVideo.getAttribute("src")).toBeNull();
    expect(activeVideo.loadCalls).toBeGreaterThanOrEqual(1);
    expect(mountedApp.client.hostStatusStore.getSnapshot().disposed).toBe(true);
    expect(mock.getAcknowledgedCloseCalls()).toEqual([null]);
    expect(container.childNodes.length).toBe(0);
  });
});

describe("Review regression suite: P1-1..P1-8 renderer lifecycle, audio ref stability, restore seek guard, full-viewport thumbnails, editor close", () => {
  function mountSurfaceWithMockMedia(element: JSX.Element) {
    const dom = installMockDom();
    const { mediaElements, audioLog } = patchMediaElementsInDom(dom.document);
    extraDomRestore = dom.restore;

    const container = dom.document.createElement("div");
    dom.document.body.appendChild(container);
    const { createRoot } = require("react-dom/client") as typeof import("react-dom/client");
    const root = createRoot(container as unknown as Element);
    act(() => {
      root.render(element);
    });
    return {
      container,
      document: dom.document,
      mediaElements,
      audioLog,
      rerender: (next: JSX.Element) => {
        act(() => {
          root.render(next);
        });
      },
      unmount: () => {
        act(() => {
          root.unmount();
        });
      },
    };
  }

  function makeSingleViewWorkspace(
    workspaceId: string,
    sessionId: string,
    viewId = "recent_imports",
    extraMediaPaneId?: string,
  ): WorkspaceSnapshot {
    const viewLeaf = {
      node: "leaf" as const,
      pane_id: `pane-${sessionId}`,
      kind: {
        kind: "view" as const,
        session_id: sessionId,
        context: {
          view_id: viewId,
          layout: "list" as const,
          column_path: [],
          query_override_json: null,
          selection: null,
          anchor: null,
        },
        inspector_visible: false,
      },
    };
    const root = extraMediaPaneId
      ? {
          node: "split" as const,
          id: "split-root",
          axis: "horizontal" as const,
          ratio: 0.5,
          first: viewLeaf,
          second: {
            node: "leaf" as const,
            pane_id: extraMediaPaneId,
            kind: {
              kind: "media" as const,
              binding: null,
              position_ms: 0,
              is_playing: false,
              was_playing_before_leave: false,
              player_pinned: false,
              volume: 1,
              user_muted: false,
            },
          },
        }
      : viewLeaf;

    return {
      workspace_id: workspaceId,
      active_tab_id: "tab-1",
      active_fixed_entry: null,
      focused_pane_id: `pane-${sessionId}`,
      active_audio_pane_id: null,
      icon_only_tabs: [],
      normal_tabs: ["tab-1"],
      unpinned_tabs: [],
      fixed_bottom: [],
      tabs: {
        "tab-1": {
          tab_id: "tab-1",
          title: "Main",
          pin_state: "normal",
          kind: { kind: "independent", view_id: viewId },
          root,
          maximized_pane_id: null,
          stacked_selections: {},
        },
      },
      closed: false,
    };
  }

  it("P1-1: switching libraries clears stale sessions & snapshots even when new library reuses vs-4", async () => {
    let activeLib = 0;

    const mock = createMockDesktopBridge();
    const bridge: TroveDesktopBridge = {
      ...mock.bridge,
      async connect(config) {
        activeLib += 1;
        return mock.bridge.connect(config);
      },
      async getCapabilities() {
        const base = await mock.bridge.getCapabilities();
        return {
          ...base,
          connected: activeLib > 0,
          connectionInstanceId: activeLib,
          openPanes: { views: ["vs-4"], mediaStages: [], inspectors: [] },
        };
      },
      async getSnapshot(domain, handleId = "default") {
        if (domain === "workspace") {
          return makeCursor({
            domain: "workspace",
            handleId: "default",
            instanceId: `ws-lib-${activeLib}`,
            sessionInstanceId: activeLib * 10,
            generation: "0",
            revision: "1",
            payloadJson: JSON.stringify(makeSingleViewWorkspace(`ws-lib-${activeLib}`, "vs-4")),
            emittedAtMs: activeLib * 100,
          });
        }
        if (domain === "view" && handleId === "vs-4") {
          return makeCursor({
            domain: "view",
            handleId: "vs-4",
            instanceId: `view-lib-${activeLib}`,
            sessionInstanceId: activeLib * 10 + 1,
            generation: "1",
            revision: "1",
            payloadJson: JSON.stringify(
              makeViewSnap({
                session_id: "vs-4",
                title: activeLib === 1 ? "Library One View" : "Library Two View",
              }),
            ),
            emittedAtMs: activeLib * 100 + 1,
          });
        }
        return null;
      },
    };

    const client = createElectronTroveHostClient(bridge);
    const viewStore = client.getViewStore("vs-4");

    // Connect Library 1 -> hydrates coordinator-managed vs-4 -> displays "Library One View"
    await client.connect({ mode: "openExisting", root: "/tmp/lib-1", workspaceId: "ws-lib-1" });
    await Promise.resolve();
    await Promise.resolve();
    expect(viewStore.getSnapshot().title).toBe("Library One View");

    // Switch to Library 2 (which ALSO uses vs-4 with a fresh instanceId!) -> displays "Library Two View"!
    await client.connect({ mode: "openExisting", root: "/tmp/lib-2", workspaceId: "ws-lib-2" });
    await Promise.resolve();
    await Promise.resolve();
    expect(viewStore.getSnapshot().title).toBe("Library Two View");

    client.dispose();
  });

  it("P1-2: second window hydrate() loads active coordinator panes cleanly without mutating host state", async () => {
    const reconcileCalls: number[] = [];
    const mock = createMockDesktopBridge({
      reconcilePanesImpl: async () => {
        reconcileCalls.push(Date.now());
        return {
          spawned_view_panes: [],
          spawned_media_panes: [],
          spawned_inspector_panes: [],
          retired_view_panes: [],
          retired_media_panes: [],
          retired_inspector_panes: [],
          retirement_errors: [],
        };
      },
    });

    let resolveWorkspaceSnapshot!: (cursor: DesktopSnapshotCursor | null) => void;
    const workspaceDeferred = new Promise<DesktopSnapshotCursor | null>((resolve) => {
      resolveWorkspaceSnapshot = resolve;
    });

    const bridge: TroveDesktopBridge = {
      ...mock.bridge,
      async getCapabilities() {
        const base = await mock.bridge.getCapabilities();
        return {
          ...base,
          connected: true,
          lifecycleState: "open",
          connectionInstanceId: 1,
          openPanes: {
            views: ["vs-4"],
            mediaStages: ["pane-m4"],
            inspectors: ["pane-vs-4"],
          },
        };
      },
      async getSnapshot(domain, handleId = "default") {
        if (domain === "workspace") {
          return workspaceDeferred;
        }
        if (domain === "view" && handleId === "vs-4") {
          return makeCursor({
            domain: "view",
            handleId: "vs-4",
            sessionInstanceId: 4,
            generation: "1",
            revision: "3",
            payloadJson: JSON.stringify(
              makeViewSnap({ session_id: "vs-4", title: "Shared Active View" }),
            ),
            emittedAtMs: 50,
          });
        }
        if (domain === "mediaStage" && handleId === "pane-m4") {
          return makeCursor({
            domain: "mediaStage",
            handleId: "pane-m4",
            sessionInstanceId: 5,
            generation: "1",
            revision: "2",
            payloadJson: JSON.stringify(makeMediaStageSnap({ pane_id: "pane-m4" })),
            emittedAtMs: 50,
          });
        }
        return null;
      },
    };

    const window2Client = createElectronTroveHostClient(bridge);
    const hydratePromise = window2Client.hydrate();

    // Flush microtasks BEFORE workspace snapshot resolves
    await Promise.resolve();
    await Promise.resolve();
    expect(reconcileCalls).toEqual([]);

    // Resolve workspace snapshot with vs-4 & pane-m4 already active in openPanes
    resolveWorkspaceSnapshot(
      makeCursor({
        domain: "workspace",
        handleId: "default",
        sessionInstanceId: 2,
        generation: "0",
        revision: "1",
        payloadJson: JSON.stringify(
          makeSingleViewWorkspace("ws-shared", "vs-4", "recent_imports", "pane-m4"),
        ),
        emittedAtMs: 55,
      }),
    );
    await hydratePromise;
    await Promise.resolve();

    // Existing coordinator panes match openPanes -> zero unnecessary reconcilePanes mutations!
    expect(reconcileCalls).toEqual([]);
    expect(window2Client.getViewStore("vs-4").getSnapshot().title).toBe("Shared Active View");

    window2Client.dispose();
  });

  it("P1-3: rapid pane churn serializes coordinator reconcilePanes and stops cleanly on dispose()", async () => {
    let reconcileCount = 0;
    const pendingResolvers: Array<() => void> = [];

    const mock = createMockDesktopBridge({
      reconcilePanesImpl: () => {
        reconcileCount += 1;
        return new Promise((resolve) => {
          pendingResolvers.push(() =>
            resolve({
              spawned_view_panes: [],
              spawned_media_panes: [],
              spawned_inspector_panes: [],
              retired_view_panes: [],
              retired_media_panes: [],
              retired_inspector_panes: [],
              retirement_errors: [],
            }),
          );
        });
      },
    });

    const client = createElectronTroveHostClient(mock.bridge);
    await client.connect({ mode: "openExisting", root: "/tmp/lib", workspaceId: "ws-race" });

    // Workspace adds vs-pending -> reconcilePanes starts
    mock.emitBatch([
      makeCursor({
        domain: "workspace",
        handleId: "default",
        sessionInstanceId: 1,
        generation: "0",
        revision: "1",
        payloadJson: JSON.stringify(makeSingleViewWorkspace("ws-race", "vs-pending")),
        emittedAtMs: 10,
      }),
    ]);
    expect(reconcileCount).toBe(1);

    // Workspace churns to vs-keep while first reconcilePanes is still in flight -> coalesces follow-up
    mock.emitBatch([
      makeCursor({
        domain: "workspace",
        handleId: "default",
        sessionInstanceId: 1,
        generation: "0",
        revision: "2",
        payloadJson: JSON.stringify(makeSingleViewWorkspace("ws-race", "vs-keep")),
        emittedAtMs: 11,
      }),
    ]);
    expect(reconcileCount).toBe(1);

    // Dispose before first reconcilePanes resolves -> queued follow-up MUST NOT fire after dispose!
    client.dispose();
    pendingResolvers.shift()!();
    await Promise.resolve();
    await Promise.resolve();
    expect(reconcileCount).toBe(1);
  });

  it("P1-4: active <video> stays unmuted across ordinary React re-renders (position_ms ticks)", () => {
    const descriptor = {
      url: "trove-media://media/tok-unmuted/h-active",
      handleId: "h-active",
      contentType: "video/mp4",
    };

    const makeCtx = (positionMs: number): MediaSurfaceRenderContext => {
      const snap = makeMediaStageSnap({
        pane_id: "pane-active",
        position_ms: positionMs,
        user_muted: false,
        playback_state: { state: "playing" },
      });
      return {
        snapshot: snap,
        target: snap.current_target!,
        isActiveAudio: true,
        effectiveMuted: false,
        isPlaying: true,
        restorePendingPositionMs: null,
        onObservePosition: () => {},
        onObserveFrame: () => {},
        onObserveError: () => {},
        onRestorePositionSettled: () => {},
      };
    };

    const mounted = mountSurfaceWithMockMedia(
      <ElectronMediaSurface ctx={makeCtx(0)} streamDescriptor={descriptor} />,
    );
    const video = mounted.mediaElements[0]!;
    expect(video.muted).toBe(false);

    // Simulate repeated position_ms tick re-renders (previously caused inline ref to remount and set muted = true!)
    for (const posMs of [250, 1000, 2500, 5000]) {
      mounted.rerender(<ElectronMediaSurface ctx={makeCtx(posMs)} streamDescriptor={descriptor} />);
      expect(video.muted).toBe(false);
    }

    mounted.unmount();
  });

  it("P1-6: spurious early seeked at 0 ms does NOT falsely settle 42500 ms restore_pending_position_ms", () => {
    const settledPositions: number[] = [];
    const observedPositions: number[] = [];
    const descriptor = {
      url: "trove-media://media/tok-spurious/h-spurious",
      handleId: "h-spurious",
      contentType: "video/mp4",
    };
    const snap = makeMediaStageSnap({ restore_pending_position_ms: 42_500 });
    const ctx: MediaSurfaceRenderContext = {
      snapshot: snap,
      target: snap.current_target!,
      isActiveAudio: true,
      effectiveMuted: false,
      isPlaying: false,
      restorePendingPositionMs: 42_500,
      onObservePosition: (pos) => observedPositions.push(pos),
      onObserveFrame: () => {},
      onObserveError: () => {},
      onRestorePositionSettled: (pos) => settledPositions.push(pos),
    };

    const mounted = mountSurfaceWithMockMedia(
      <ElectronMediaSurface ctx={ctx} streamDescriptor={descriptor} />,
    );
    const video = mounted.mediaElements[0]!;
    video.readyState = 1;
    video.duration = 120;

    act(() => {
      video.dispatchEvent(new MockEvent("loadedmetadata", { bubbles: false }));
    });
    expect(video.currentTime).toBe(42.5);
    expect(settledPositions).toEqual([]);

    // Spurious early seeked event fires at currentTime = 0 (far from 42.5s)!
    video.currentTime = 0;
    act(() => {
      video.dispatchEvent(new MockEvent("seeked", { bubbles: false }));
    });
    // MUST NOT falsely settle at 0, MUST NOT report 0 observation, and MUST re-seek to 42.5s!
    expect(settledPositions).toEqual([]);
    expect(observedPositions).toEqual([]);
    expect(video.currentTime).toBe(42.5);

    // Genuine seeked lands at 42.5s -> NOW settles cleanly at 42500 ms!
    act(() => {
      video.dispatchEvent(new MockEvent("seeked", { bubbles: false }));
    });
    expect(settledPositions).toEqual([42_500]);

    mounted.unmount();
  });

  it("P1-7: coalesces all visible thumbnails into ONE full-viewport SetViewport batch and recovers after cache eviction", async () => {
    const dom = installMockDom();
    extraDomRestore = dom.restore;

    const thumbBatches: Array<Array<string>> = [];
    const mock = createMockDesktopBridge();
    const bridge: TroveDesktopBridge = {
      ...mock.bridge,
      async requestThumbnail(request) {
        thumbBatches.push(
          request.visible.map(
            (v) => `${v.key.file_hash}:${v.key.derivation_kind}:${v.key.pixel_tier}`,
          ),
        );
        return null;
      },
    };

    const client = createElectronTroveHostClient(bridge);
    await client.connect({ mode: "openExisting", root: "/tmp/lib", workspaceId: "ws-thumbs" });

    const makeRow = (n: number) => ({
      row_id: `row-${n}`,
      work_id: `work-${n}`,
      binding_id: `bind-${n}`,
      title: `Item ${n}`,
      media_count: 1,
      primary_media_kind: "image" as const,
      media_ref: {
        file_id: `file-${n}`,
        expected_hash: `hash-${n}`,
        expected_size: 1024 * n,
        media_kind: "image" as const,
      },
      members: [
        {
          file_id: `file-${n}`,
          expected_hash: `hash-${n}`,
          expected_size: 1024 * n,
          media_kind: "image" as const,
          display_name: `item-${n}.png`,
        },
      ],
    });

    const wsSnap = makeSingleViewWorkspace("ws-thumbs", "vs-1");
    mock.emitBatch([
      makeCursor({
        domain: "workspace",
        handleId: "default",
        sessionInstanceId: 1,
        generation: "0",
        revision: "1",
        payloadJson: JSON.stringify(wsSnap),
        emittedAtMs: 1,
      }),
      makeCursor({
        domain: "view",
        handleId: "vs-1",
        sessionInstanceId: 1,
        generation: "1",
        revision: "1",
        payloadJson: JSON.stringify(
          makeViewSnap({
            session_id: "vs-1",
            rows: [makeRow(1), makeRow(2), makeRow(3)],
            total_count: 3,
          }),
        ),
        emittedAtMs: 1,
      }),
    ]);

    const container = dom.document.createElement("div");
    dom.document.body.appendChild(container);
    const { createRoot } = require("react-dom/client") as typeof import("react-dom/client");
    const root = createRoot(container as unknown as Element);

    await act(async () => {
      root.render(<App client={client} autoHydrate={false} />);
      await Promise.resolve();
      await Promise.resolve();
    });

    // ALL 3 visible rows MUST coalesce into a SINGLE full-viewport SetViewport call (never 3 single-item overwrites!)
    expect(thumbBatches.length).toBe(1);
    expect([...thumbBatches[0]!].sort()).toEqual([
      "hash-1:image_preview:small",
      "hash-2:image_preview:small",
      "hash-3:image_preview:small",
    ]);

    // Update view so row-3 unmounts -> next coalesced SetViewport contains ONLY rows 1 & 2!
    await act(async () => {
      mock.emitBatch([
        makeCursor({
          domain: "view",
          handleId: "vs-1",
          sessionInstanceId: 1,
          generation: "1",
          revision: "2",
          payloadJson: JSON.stringify(
            makeViewSnap({
              session_id: "vs-1",
              rows: [makeRow(1), makeRow(2)],
              total_count: 2,
            }),
          ),
          emittedAtMs: 2,
        }),
      ]);
      await Promise.resolve();
      await Promise.resolve();
    });
    expect(thumbBatches.length).toBe(2);
    expect([...thumbBatches[1]!].sort()).toEqual([
      "hash-1:image_preview:small",
      "hash-2:image_preview:small",
    ]);

    // Both thumbnails load, then hash-2 is evicted from Rust cache while still visible -> MUST auto re-request!
    await act(async () => {
      mock.emitBatch([
        makeCursor({
          domain: "thumbnails",
          handleId: "default",
          sessionInstanceId: 1,
          generation: "1",
          revision: "1",
          payloadJson: JSON.stringify({ cache_bytes: 2048 }),
          emittedAtMs: 3,
          thumbnailUrls: {
            "hash-1:image_preview:small": "trove-media://thumb/tok/hash-1",
            "hash-2:image_preview:small": "trove-media://thumb/tok/hash-2",
          },
        }),
      ]);
      await Promise.resolve();
    });
    expect(thumbBatches.length).toBe(2);

    await act(async () => {
      mock.emitBatch([
        makeCursor({
          domain: "thumbnails",
          handleId: "default",
          sessionInstanceId: 1,
          generation: "1",
          revision: "2",
          payloadJson: JSON.stringify({ cache_bytes: 1024 }),
          emittedAtMs: 4,
          thumbnailUrls: {
            "hash-1:image_preview:small": "trove-media://thumb/tok/hash-1",
          },
        }),
      ]);
      await Promise.resolve();
      await Promise.resolve();
    });
    expect(thumbBatches.length).toBe(3);
    expect([...thumbBatches[2]!].sort()).toEqual([
      "hash-1:image_preview:small",
      "hash-2:image_preview:small",
    ]);

    act(() => {
      root.unmount();
    });
    client.dispose();
  });

  it("P1-8: renderer clears viewEditorStore to null when receiving monotonic close cursor from another window", async () => {
    const mock = createMockDesktopBridge();
    const client = createElectronTroveHostClient(mock.bridge);

    const openSnap: ViewEditorSnapshot = {
      original_item_id: "recent_imports",
      phase: { phase: "editing" },
      draft: {
        version: 1,
        name: "Window 1 Editor",
        source: { kind: "Works" },
        presentation: { layout: "list" },
      },
      dirty: true,
      permissions: {
        can_write_views: true,
        can_publish_mounts: true,
        granted_action_permissions: [],
        denied_field_keys: [],
      },
      validation_errors: [],
      source_change_impact: {
        invalid_predicate_fields: [],
        invalid_groups: [],
        invalid_order_indices: [],
        invalid_presentation_fields: [],
        invalid_inspector_fields: [],
        invalid_actions: [],
      },
      invalidated_order_indices: [],
      order_targets: [],
      mount_plan_changed: false,
      mount_confirmation_required: false,
      mount_changes_confirmed: false,
    };

    mock.emitBatch([
      makeCursor({
        domain: "viewEditor",
        handleId: "default",
        sessionInstanceId: 11,
        generation: "0",
        revision: "2",
        payloadJson: JSON.stringify(openSnap),
        emittedAtMs: 100,
      }),
    ]);
    expect(client.viewEditorStore.getSnapshot()?.draft.name).toBe("Window 1 Editor");

    // Monotonic close cursor carrying same sessionInstanceId=11 and revision=3 clears store to null!
    mock.emitBatch([
      makeCursor({
        domain: "viewEditor",
        handleId: "default",
        sessionInstanceId: 11,
        generation: "0",
        revision: "3",
        payloadJson: "null",
        emittedAtMs: 101,
      }),
    ]);
    expect(client.viewEditorStore.getSnapshot()).toBeNull();

    client.dispose();
  });

  it("Stage 2: applies immutable rowPatch deltas over IPC and recovers full snapshot on patch gap", async () => {
    const mock = createMockDesktopBridge();
    const client = createElectronTroveHostClient(mock.bridge);

    const rowA = { row_id: "r-a", title: "One" };
    const rowB = { row_id: "r-b", title: "Two" };
    const rowC = { row_id: "r-c", title: "Three" };
    const makeView = (rows: readonly unknown[], rev: string) => ({
      session_id: "vs-patch",
      view_id: "recent_imports",
      title: "Recent Imports",
      source_kind: "works",
      generation: "1",
      revision: rev,
      phase: { phase: "ready" },
      capabilities: {
        can_search: true,
        can_rate: true,
        can_edit_view: true,
        can_rerandomize: false,
        supported_layouts: ["list"],
      },
      layout: "list",
      sections: [],
      rows,
      selection: null,
      anchor: null,
      has_previous: false,
      has_next: false,
      resident_page_count: 1,
      total_rows: rows.length,
      pending_actions: [],
      refresh_notice: null,
      search: { is_active: false, input_expanded: false, query_text: "", readiness: "ready" },
      column_navigator: null,
      list_columns: {
        is_compact: false,
        show_sticky_header: true,
        available_width: 800,
        min_wide_width: 520,
        visible_columns: [],
        overflow_to_inspector: [],
      },
    });

    // 1. Seed initial full snapshot at rev 1
    mock.emitBatch([
      makeCursor({
        domain: "view",
        handleId: "vs-patch",
        sessionInstanceId: 5,
        generation: "1",
        revision: "1",
        payloadJson: JSON.stringify(makeView([rowA, rowB], "1")),
        emittedAtMs: 10,
      }),
    ]);
    const store = client.getViewStore("vs-patch");
    const prevRowsRef = store.getSnapshot().rows;
    expect(prevRowsRef.map((r) => r.row_id)).toEqual(["r-a", "r-b"]);

    // 2. Apply contiguous delta rev 1 -> rev 2 (copy rowB, insert rowC)
    mock.emitBatch([
      makeCursor({
        domain: "view",
        handleId: "vs-patch",
        sessionInstanceId: 5,
        generation: "1",
        revision: "2",
        payloadJson: JSON.stringify(makeView([], "2")),
        rowPatch: {
          baseRevision: "1",
          lists: [
            {
              column: null,
              beforeCount: 2,
              afterCount: 2,
              runs: [
                { start: 1, count: 1, values: null },
                { start: null, count: 1, values: [rowC] },
              ],
            },
          ],
        },
        emittedAtMs: 11,
      }),
    ]);
    expect(store.getSnapshot().rows.map((r) => r.row_id)).toEqual(["r-b", "r-c"]);
    // Previous array was NEVER mutated in place!
    expect(prevRowsRef.map((r) => r.row_id)).toEqual(["r-a", "r-b"]);

    // 3. Gap patch (rev 4 with baseRevision 3 while client is at rev 2) triggers full getSnapshot recovery!
    mock.snapshots.set(
      "view:vs-patch",
      makeCursor({
        domain: "view",
        handleId: "vs-patch",
        sessionInstanceId: 5,
        generation: "1",
        revision: "4",
        payloadJson: JSON.stringify(makeView([rowC, rowA], "4")),
        emittedAtMs: 13,
      }),
    );
    mock.emitBatch([
      makeCursor({
        domain: "view",
        handleId: "vs-patch",
        sessionInstanceId: 5,
        generation: "1",
        revision: "4",
        payloadJson: JSON.stringify(makeView([], "4")),
        rowPatch: {
          baseRevision: "3",
          lists: [
            {
              column: null,
              beforeCount: 2,
              afterCount: 1,
              runs: [{ start: 0, count: 1, values: null }],
            },
          ],
        },
        emittedAtMs: 12,
      }),
    ]);
    await Promise.resolve();
    await Promise.resolve();

    expect(store.getSnapshot().rows.map((r) => r.row_id)).toEqual(["r-c", "r-a"]);
    client.dispose();
  });

  it("P0-1 coordinatorAttached mode reconciles via bridge.reconcilePanes without standalone openPaneSession/closePaneSession and allows dispatchView/setViewportAnchor/dispatchMediaStage", async () => {
    let resolveReconcile!: () => void;
    const reconcileGate = new Promise<void>((r) => {
      resolveReconcile = r;
    });
    let reconcileStarted!: () => void;
    const reconcileStartedPromise = new Promise<void>((r) => {
      reconcileStarted = r;
    });

    const mock = createMockDesktopBridge({
      coordinatorAttached: true,
      reconcilePanesImpl: async () => {
        reconcileStarted();
        await reconcileGate;
        return {
          spawned_view_panes: ["pane-view-coord"],
          spawned_media_panes: ["pane-media-coord"],
          spawned_inspector_panes: ["pane-view-coord"],
          retired_view_panes: [],
          retired_media_panes: [],
          retired_inspector_panes: [],
          retirement_errors: [],
        };
      },
    });
    const client = createElectronTroveHostClient(mock.bridge);
    await client.connect({ mode: "openExisting", root: "/tmp/lib", workspaceId: "ws-coord-ui" });

    // Deliver a workspace snapshot containing brand-new coordinator-managed panes not in initial `openPanes`!
    const wsWithCoordPanes: WorkspaceSnapshot = {
      workspace_id: "ws-coord-ui",
      active_tab_id: "tab-1",
      active_fixed_entry: null,
      focused_pane_id: "pane-view-coord",
      active_audio_pane_id: "pane-media-coord",
      icon_only_tabs: [],
      normal_tabs: ["tab-1"],
      unpinned_tabs: [],
      fixed_bottom: [],
      tabs: {
        "tab-1": {
          tab_id: "tab-1",
          title: "Coord Tab",
          pin_state: "normal",
          kind: { kind: "independent", view_id: "recent_imports" },
          root: {
            node: "split",
            split_id: "sp-c",
            axis: "horizontal",
            ratio: 0.5,
            first: {
              node: "leaf",
              pane_id: "pane-view-coord",
              kind: {
                kind: "view",
                session_id: "vs-coord-1",
                context: { view_id: "recent_imports", layout: "list" },
              },
            },
            second: {
              node: "leaf",
              pane_id: "pane-media-coord",
              kind: { kind: "media", position_ms: 0, paused: true, muted: false },
            },
          },
        },
      },
      closed: false,
    };

    mock.emitBatch([
      makeCursor({
        domain: "workspace",
        handleId: "default",
        sessionInstanceId: 1,
        generation: "1",
        revision: "1",
        payloadJson: JSON.stringify(wsWithCoordPanes),
        emittedAtMs: 100,
      }),
    ]);
    await reconcileStartedPromise;

    // Issue dispatchView, setViewportAnchor, and dispatchMediaStage while reconcilePanes is in-flight!
    const pView = client.dispatchView("vs-coord-1", { kind: "select", row_id: "r-99" });
    const pAnchor = client.setViewportAnchor("vs-coord-1", {
      first_visible_row_id: "r-99",
      visible_row_ids: ["r-99"],
      pixel_offset: 12,
    });
    const pMedia = client.dispatchMediaStage("pane-media-coord", { kind: "play" });

    // Unblock reconcilePanes deterministically!
    resolveReconcile();
    await Promise.all([pView, pAnchor, pMedia]);

    expect(mock.calls.some((c) => c.method === "reconcilePanes")).toBe(true);
    expect(
      mock.calls.some(
        (c) =>
          c.method === "dispatch" &&
          (c.arg as { domain?: string; handleId?: string })?.domain === "view" &&
          (c.arg as { domain?: string; handleId?: string })?.handleId === "vs-coord-1",
      ),
    ).toBe(true);
    expect(
      mock.calls.some(
        (c) =>
          c.method === "setViewportAnchor" &&
          (c.arg as { paneId?: string })?.paneId === "vs-coord-1",
      ),
    ).toBe(true);
    expect(
      mock.calls.some(
        (c) =>
          c.method === "dispatch" &&
          (c.arg as { domain?: string; handleId?: string })?.domain === "mediaStage" &&
          (c.arg as { domain?: string; handleId?: string })?.handleId === "pane-media-coord",
      ),
    ).toBe(true);

    client.dispose();
  });

  it("W2B: lossless > 2^53 U64String ordering, arrival-order rejection, rowPatch.baseRevision > 2^53, and pure dispatch decisions", async () => {
    const mock = createMockDesktopBridge();
    const client = createElectronTroveHostClient(mock.bridge);
    const viewStore = client.getViewStore("vs-u64");

    const R_SAFE = "9007199254740991"; // 2^53 - 1
    const R_53 = "9007199254740992"; // 2^53
    const R_53_PLUS_1 = "9007199254740993"; // 2^53 + 1 (Number() loses precision here!)
    const R_MAX = "18446744073709551615"; // u64::MAX

    const row1 = { row_id: "r1", title: "Row 1" };
    const row2 = { row_id: "r2", title: "Row 2" };

    // 1. Seed at 2^53 - 1, advance to 2^53, then advance to 2^53 + 1 via contiguous > 2^53 rowPatch!
    mock.emitBatch([
      makeCursor({
        domain: "view",
        handleId: "vs-u64",
        instanceId: "inst-u64-a",
        sessionInstanceId: 1,
        generation: R_53,
        revision: R_SAFE,
        payloadJson: JSON.stringify(makeViewSnap({ session_id: "vs-u64", title: "Safe", revision: R_SAFE, rows: [row1] as any })),
        emittedAtMs: 1,
      }),
    ]);
    expect(viewStore.getSnapshot().title).toBe("Safe");

    mock.emitBatch([
      makeCursor({
        domain: "view",
        handleId: "vs-u64",
        instanceId: "inst-u64-a",
        sessionInstanceId: 1,
        generation: R_53,
        revision: R_53,
        payloadJson: JSON.stringify(makeViewSnap({ session_id: "vs-u64", title: "At2Pow53", revision: R_53, rows: [row1] as any })),
        emittedAtMs: 2,
      }),
    ]);
    expect(viewStore.getSnapshot().title).toBe("At2Pow53");

    mock.emitBatch([
      makeCursor({
        domain: "view",
        handleId: "vs-u64",
        instanceId: "inst-u64-a",
        sessionInstanceId: 1,
        generation: R_53,
        revision: R_53_PLUS_1,
        payloadJson: JSON.stringify(makeViewSnap({ session_id: "vs-u64", title: "Above2Pow53", revision: R_53_PLUS_1, rows: [] })),
        rowPatch: {
          baseRevision: R_53,
          lists: [
            {
              column: null,
              beforeCount: 1,
              afterCount: 2,
              runs: [
                { start: 0, count: 1, values: null },
                { start: null, count: 1, values: [row2] },
              ],
            },
          ],
        },
        emittedAtMs: 3,
      }),
    ]);
    expect(viewStore.getSnapshot().title).toBe("Above2Pow53");
    expect(viewStore.getSnapshot().rows.map((r) => r.row_id)).toEqual(["r1", "r2"]);

    // 2. Arrival-order rejection: late frame at 2^53 MUST be dropped after 2^53 + 1!
    mock.emitBatch([
      makeCursor({
        domain: "view",
        handleId: "vs-u64",
        instanceId: "inst-u64-a",
        sessionInstanceId: 1,
        generation: R_53,
        revision: R_53,
        payloadJson: JSON.stringify(makeViewSnap({ session_id: "vs-u64", title: "Stale2Pow53", revision: R_53 })),
        emittedAtMs: 4,
      }),
    ]);
    expect(viewStore.getSnapshot().title).toBe("Above2Pow53");

    // 3. Non-canonical / overflow U64String revision MUST be rejected cleanly without corrupting state!
    for (const badRev of ["01", "-1", "18446744073709551616", "abc"]) {
      mock.emitBatch([
        makeCursor({
          domain: "view",
          handleId: "vs-u64",
          instanceId: "inst-u64-a",
          sessionInstanceId: 1,
          generation: R_53,
          revision: badRev,
          payloadJson: JSON.stringify(makeViewSnap({ session_id: "vs-u64", title: "BadRev" })),
          emittedAtMs: 5,
        }),
      ]);
      expect(viewStore.getSnapshot().title).toBe("Above2Pow53");
    }

    // 4. u64::MAX revision accepted losslessly!
    mock.emitBatch([
      makeCursor({
        domain: "view",
        handleId: "vs-u64",
        instanceId: "inst-u64-a",
        sessionInstanceId: 1,
        generation: R_MAX,
        revision: R_MAX,
        payloadJson: JSON.stringify(makeViewSnap({ session_id: "vs-u64", title: "AtU64Max", revision: R_MAX })),
        emittedAtMs: 6,
      }),
    ]);
    expect(viewStore.getSnapshot().title).toBe("AtU64Max");

    // 5. Pure DesktopDispatchDecision: dispatchView NEVER mutates store until stream delivers envelope!
    await client.connect({ mode: "openExisting", root: "/tmp/lib", workspaceId: "ws-u64" });
    const beforeDispatchRef = viewStore.getSnapshot();
    await client.dispatchView("vs-u64", { kind: "select", row_id: "r2" });
    expect(Object.is(viewStore.getSnapshot(), beforeDispatchRef)).toBe(true);

    client.dispose();
  });

  it("P1-07: ElectronMediaPaneRenderer suppresses stale mediaStream descriptors when mediaGeneration mismatches snapshot", async () => {
    const dom = installMockDom();
    const { mediaElements } = patchMediaElementsInDom(dom.document);
    extraDomRestore = dom.restore;

    const mock = createMockDesktopBridge();
    const client = createElectronTroveHostClient(mock.bridge);
    await client.connect({ mode: "openExisting", root: "/tmp/lib", workspaceId: "ws-gen-guard" });

    const wsSnap = makeSplitWorkspaceSnap();
    mock.emitBatch([
      makeCursor({
        domain: "workspace",
        handleId: "default",
        sessionInstanceId: 1,
        generation: "0",
        revision: "1",
        payloadJson: JSON.stringify(wsSnap),
        emittedAtMs: 1,
      }),
      makeCursor({
        domain: "view",
        handleId: "vs-1",
        sessionInstanceId: 1,
        generation: "1",
        revision: "1",
        payloadJson: JSON.stringify(makeViewSnap()),
        emittedAtMs: 1,
      }),
      // MediaStage is at generation "2" but descriptor still reports stale generation "1"!
      makeCursor({
        domain: "mediaStage",
        handleId: "pane-media-1",
        sessionInstanceId: 1,
        generation: "2",
        revision: "1",
        payloadJson: JSON.stringify(
          makeMediaStageSnap({
            pane_id: "pane-media-1",
            media_generation: "2",
            active_media_generation: "2",
          }),
        ),
        emittedAtMs: 1,
        mediaStream: {
          url: "trove-media://media/tok/stale-gen-1",
          handleId: "h-gen-1",
          contentType: "video/mp4",
          sizeBytes: 4096,
          mediaGeneration: "1",
        },
      }),
    ]);

    const container = dom.document.createElement("div");
    dom.document.body.appendChild(container);
    const { createRoot } = require("react-dom/client") as typeof import("react-dom/client");
    const root = createRoot(container as unknown as Element);

    await act(async () => {
      root.render(<App client={client} autoHydrate={false} />);
      await Promise.resolve();
      await Promise.resolve();
    });

    // Stale generation-1 stream URL MUST NOT be bound to generation-2 media element!
    expect(
      mediaElements.some((el) => el.getAttribute("src") === "trove-media://media/tok/stale-gen-1"),
    ).toBe(false);

    // Matching generation-2 stream URL arrives -> NOW renders <video src="...">!
    await act(async () => {
      mock.emitBatch([
        makeCursor({
          domain: "mediaStage",
          handleId: "pane-media-1",
          sessionInstanceId: 1,
          generation: "2",
          revision: "2",
          payloadJson: JSON.stringify(
            makeMediaStageSnap({
              pane_id: "pane-media-1",
              media_generation: "2",
              active_media_generation: "2",
            }),
          ),
          emittedAtMs: 2,
          mediaStream: {
            url: "trove-media://media/tok/live-gen-2",
            handleId: "h-gen-2",
            contentType: "video/mp4",
            sizeBytes: 4096,
            mediaGeneration: "2",
          },
        }),
      ]);
      await Promise.resolve();
    });

    expect(
      mediaElements.some((el) => el.getAttribute("src") === "trove-media://media/tok/live-gen-2"),
    ).toBe(true);

    act(() => {
      root.unmount();
    });
    client.dispose();
  });

  it("P1-12: preserves lossless > 2^53 U64String subscription revisions and activity durable_revision across host-client", async () => {
    const mock = createMockDesktopBridge();
    const client = createElectronTroveHostClient(mock.bridge);
    await client.connect({ mode: "openExisting", root: "/tmp/lib", workspaceId: "ws-subs-u64" });

    const REV_BIG = "9007199254740993";
    const REV_MAX = "18446744073709551615";

    const subsSnap: SubscriptionOpsSnapshot = {
      node_id: "node-1",
      workspace_id: "ws-subs-u64",
      groups: [
        {
          provider_id: "provider.alpha",
          label: "Alpha",
          plugin_available: true,
          authorized: true,
          total_subscription_count: 1,
          supports_paid_sync: false,
          route_ready: true,
          accounts: [],
          entries: [
            {
              subscription_id: "sub-u64",
              revision: REV_BIG,
              draft_base_revision: REV_BIG,
              server_revision: REV_MAX,
              draft: {
                kind: "public_identity",
                title: "Big Rev Sub",
                external_id: { namespace: "ns", value: "v1" },
                source_provider: "provider.alpha",
                config: {},
              },
              effective_route: { source: "subscription_config", ready: true },
              settled_quarantine_count: 0,
            },
          ],
          has_more: false,
          loading_page: false,
        },
      ],
      loading_groups: false,
      closed: false,
    };

    const actSnap: ActivitySnapshot = {
      node_id: "node-1",
      workspace_id: "ws-subs-u64",
      jobs: [
        {
          run_command_id: "run-u64",
          namespace: "sync",
          workspace_id: "ws-subs-u64",
          node_id: "node-1",
          name: "Big Durable Rev Job",
          provider_id: "provider.alpha",
          durable_revision: REV_MAX,
          progress: {
            watermark: { attempt: 1, generation: 1, sequence: 1, stage_instance: 1, observation_id: "obs-1" },
            state: "running",
            phase: "fetch",
            completed: 1,
            total_kind: "unknown",
            bytes_retried: 0,
            eta_basis: "none",
            waiting_reason: "none",
            observation_stale: false,
            targets_known: 1,
            targets_done: 0,
            targets_final: false,
            last_sample_at_ms: 1000,
            stage_meters: [],
          },
          expanded: false,
          targets: {},
          has_more_targets: false,
          supports_pause: false,
          supports_resume: false,
          supports_cancel: false,
          supports_retry: false,
        },
      ],
      has_more: false,
      badge: { active_count: 1, has_error: false },
      active_observation_counts: {},
      loading: false,
      closed: false,
    };

    mock.emitBatch([
      makeCursor({
        domain: "subscriptions",
        handleId: "default",
        sessionInstanceId: 1,
        generation: "0",
        revision: REV_BIG,
        payloadJson: JSON.stringify(subsSnap),
        emittedAtMs: 1,
      }),
      makeCursor({
        domain: "activity",
        handleId: "default",
        sessionInstanceId: 1,
        generation: "0",
        revision: REV_BIG,
        payloadJson: JSON.stringify(actSnap),
        emittedAtMs: 1,
      }),
    ]);

    const row = client.subscriptionsStore.getSnapshot().groups[0]!.entries[0]!;
    expect(row.revision).toBe(REV_BIG);
    expect(row.draft_base_revision).toBe(REV_BIG);
    expect(row.server_revision).toBe(REV_MAX);
    expect(client.activityStore.getSnapshot().jobs[0]!.durable_revision).toBe(REV_MAX);

    await client.dispatchSubscriptions({
      kind: "run_now",
      request_id: "req-u64",
      subscription_id: "sub-u64",
      expected_revision: REV_MAX,
      defer: false,
    });
    const sent = mock.calls.filter((c) => c.method === "dispatch").at(-1)?.arg as {
      domain: string;
      intent: { kind: string; expected_revision: string };
    };
    expect(sent.domain).toBe("subscriptions");
    expect(sent.intent.expected_revision).toBe(REV_MAX);

    await expect(
      client.dispatchSubscriptions({
        kind: "run_now",
        request_id: "req-bad",
        subscription_id: "sub-u64",
        expected_revision: "01",
        defer: false,
      }),
    ).rejects.toThrow(/canonical decimal u64/);

    client.dispose();
  });
});
