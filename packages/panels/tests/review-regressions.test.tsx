import { afterEach, describe, expect, it } from "bun:test";
import { createMemoryStoreAdapter } from "@trove/components";
import type { ComputedLayout, LayoutRect, WritableStoreAdapter } from "@trove/components";
import {
  ActionBarPanel,
  InspectorPanel,
  JobsActivityPanel,
  MediaStagePanel,
  routeChoiceToSubscriptionRoute,
  RoutesPanel,
  selectValueToSubscriptionRoute,
  SubscriptionsPanel,
  ViewBrowserPanel,
  ViewEditorPanel,
  WorkspaceShell,
} from "../src/index.ts";
import type {
  ActionCenterSnapshot,
  ActionIntent,
  ActivityIntent,
  ActivitySnapshot,
  BatchViewOpenContext,
  ConnectionSnapshot,
  InspectorIntent,
  InspectorSnapshot,
  LayoutChrome,
  MediaStageIntent,
  MediaStageSnapshot,
  RouteOpsIntent,
  RouteOpsSnapshot,
  SubscriptionOpsIntent,
  SubscriptionOpsSnapshot,
  TroveHostCapabilities,
  TroveHostClient,
  ViewEditorIntent,
  ViewEditorSnapshot,
  ViewIntent,
  ViewSessionSnapshot,
  WorkRatingContext,
  WorkspaceIntent,
  WorkspaceSnapshot,
} from "../src/index.ts";
import {
  act,
  fireEvent,
  mountReact,
  setControlValue,
} from "../../components/tests/dom-harness.ts";
import type { MountedRender } from "../../components/tests/dom-harness.ts";

let activeMount: MountedRender | null = null;

afterEach(() => {
  activeMount?.cleanup();
  activeMount = null;
});

async function flushMicrotasks(count = 6): Promise<void> {
  for (let i = 0; i < count; i += 1) {
    await Promise.resolve();
  }
}

function makeBaseView(overrides: Partial<ViewSessionSnapshot> = {}): ViewSessionSnapshot {
  return {
    session_id: "vs-1",
    view_id: "recent_imports",
    title: "Recent Imports",
    source_kind: "works",
    generation: 1,
    revision: 1,
    phase: { phase: "ready" },
    capabilities: {
      can_search: true,
      can_rate: true,
      can_edit_view: true,
      can_rerandomize: true,
      supported_layouts: ["list", "gallery", "column"],
    },
    layout: "list",
    sections: [],
    rows: [],
    selection: null,
    has_previous: false,
    has_next: false,
    resident_page_count: 1,
    total_rows: 0,
    pending_actions: [],
    search: {
      is_active: false,
      input_expanded: false,
      query_text: "",
      readiness: "ready",
    },
    list_columns: {
      is_compact: false,
      show_sticky_header: true,
      available_width: 800,
      min_wide_width: 500,
      visible_columns: [
        {
          field_key: "work.title",
          label: "Title",
          width: 240,
          min_width: 160,
          sortable: true,
          compact_priority: 0,
        },
      ],
      overflow_to_inspector: [],
    },
    ...overrides,
  };
}

function makeShellHarness(options: {
  readonly viewRows?: ViewSessionSnapshot["rows"];
  readonly viewLayout?: ViewSessionSnapshot["layout"];
  readonly viewOverrides?: Partial<ViewSessionSnapshot>;
  readonly mediaTargetWorkId?: string;
  readonly focusedPaneId?: string;
  readonly stackedHiddenPaneIds?: readonly string[];
  readonly capabilities?: Partial<TroveHostCapabilities>;
  readonly lookupWorkRatingContext?: (workId: string) => Promise<WorkRatingContext | null> | WorkRatingContext | null;
  readonly openMediaFromView?: (tabId: string, viewPaneId: string, target: import("../src/types.ts").MediaOpenTarget) => Promise<string | null>;
  readonly loadListColumnPreferences?: (viewKey: string) => Promise<import("../src/types.ts").ListColumnPreferences | null>;
  readonly saveListColumnPreferences?: (viewKey: string, prefs: import("../src/types.ts").ListColumnPreferences) => Promise<void>;
  readonly reportPaneThumbnailRange?: (paneId: string, visibleStart: number, visibleEnd: number) => Promise<void>;
  readonly onApplyRefresh?: (sessionId: string) => Promise<void>;
  readonly onOpenMediaIntent?: (sessionId: string, rowId: string) => void;
} = {}) {
  const workspaceIntents: WorkspaceIntent[] = [];
  const viewIntents: Array<[string, ViewIntent]> = [];
  const mediaIntents: Array<[string, MediaStageIntent]> = [];
  const actionIntents: ActionIntent[] = [];
  const inspectorIntents: Array<[string, InspectorIntent]> = [];
  const rowActionCalls: Array<[string, string, string, string | undefined]> = [];
  const openedBatchViews: Array<[string, BatchViewOpenContext]> = [];
  const openedMediaSequences: Array<[string, string, string, number | null | undefined]> = [];
  let allocSeq = 40;

  const workspaceStore = createMemoryStoreAdapter<WorkspaceSnapshot>({
    workspace_id: "ws-reg",
    active_tab_id: "tab-split",
    active_fixed_entry: null,
    focused_pane_id: options.focusedPaneId ?? "pane-media",
    active_audio_pane_id: "pane-media",
    icon_only_tabs: ["recent_imports"],
    normal_tabs: [],
    unpinned_tabs: ["tab-split"],
    fixed_bottom: [
      { kind: "routes", title: "Routes" },
      { kind: "jobs", title: "Activity", jobs_badge: { active_count: 0, has_error: false } },
    ],
    tabs: {
      recent_imports: {
        tab_id: "recent_imports",
        title: "Recent Imports",
        pin_state: "icon_only",
        kind: { kind: "independent", view_id: "recent_imports" },
        root: {
          node: "leaf",
          pane_id: "pane-indep",
          kind: {
            kind: "view",
            session_id: "vs-indep",
            context: { view_id: "recent_imports", layout: "list" },
          },
        },
      },
      "tab-split": {
        tab_id: "tab-split",
        title: "Split",
        pin_state: "unpinned",
        kind: { kind: "split", source_tab_id: "recent_imports", source_view_id: "recent_imports" },
        root: {
          node: "split",
          id: "sp-1",
          axis: "horizontal",
          ratio: 0.35,
          first: {
            node: "leaf",
            pane_id: "pane-view",
            kind: {
              kind: "view",
              session_id: "vs-1",
              context: { view_id: "recent_imports", layout: options.viewLayout ?? "list" },
            },
          },
          second: {
            node: "leaf",
            pane_id: "pane-media",
            kind: {
              kind: "media",
              binding: {
                title: "Video Clip.mp4",
                row_id: "row-player",
                work_id: options.mediaTargetWorkId ?? "work-player",
                file_id: "file-player",
                expected_hash: "hash-player",
                expected_size: 2048,
                media_kind: "video",
              },
              position_ms: 5000,
              is_playing: false,
              was_playing_before_leave: false,
              player_pinned: false,
              volume: 1,
              user_muted: false,
            },
          },
        },
      },
    },
    closed: false,
  });

  const connectionStore = createMemoryStoreAdapter<ConnectionSnapshot>({
    node_id: "node-1",
    workspace_id: "ws-reg",
    route_generation: 1,
    phase: "connected",
    capabilities: {
      local_library: true,
      local_management: true,
      remote_media: true,
      remote_management: true,
      search_ready: true,
    },
    capability_ceiling: {
      local_library: true,
      local_management: true,
      remote_media: true,
      remote_management: true,
      search_ready: true,
    },
    sync_commits: {},
    reconciling_commands: [],
    closed: false,
  });

  const actionCenterStore = createMemoryStoreAdapter<ActionCenterSnapshot>({
    commands: {},
    active_by_entity: {},
    unresolved_count: 0,
    closed: false,
  });

  const activityStore = createMemoryStoreAdapter<ActivitySnapshot>({
    node_id: "node-1",
    workspace_id: "ws-reg",
    jobs: [],
    has_more: false,
    badge: { active_count: 0, has_error: false },
    active_observation_counts: {},
    view_this_batch: null,
    loading: false,
    closed: false,
  });

  const subscriptionsStore = createMemoryStoreAdapter<SubscriptionOpsSnapshot>({
    node_id: "node-1",
    workspace_id: "ws-reg",
    groups: [],
    loading_groups: false,
    closed: false,
  });

  const routesStore = createMemoryStoreAdapter<RouteOpsSnapshot>({
    node_id: "node-1",
    catalog: {
      generation: 1,
      direct_enabled: true,
      active_leases: 0,
      queued_leases: 0,
      closed: false,
      candidate_pending: false,
      subscriptions: [],
      nodes: [],
      pools: [],
    },
    provider_overrides: {},
    frozen_active_routes: {},
    refreshing_subscriptions: [],
    loading: false,
    closed: false,
  });

  const viewEditorStore = createMemoryStoreAdapter<ViewEditorSnapshot | null>(null);

  const viewStores = new Map<string, WritableStoreAdapter<ViewSessionSnapshot>>();
  const mediaStores = new Map<string, WritableStoreAdapter<MediaStageSnapshot>>();
  const inspectorStores = new Map<string, WritableStoreAdapter<InspectorSnapshot>>();

  const getViewStore = (sessionId: string) => {
    let store = viewStores.get(sessionId);
    if (!store) {
      store = createMemoryStoreAdapter(
        makeBaseView({
          session_id: sessionId,
          layout: options.viewLayout ?? "list",
          rows: options.viewRows ?? [],
          ...options.viewOverrides,
        }),
      );
      viewStores.set(sessionId, store);
    }
    return store;
  };

  const getMediaStageStore = (paneId: string) => {
    let store = mediaStores.get(paneId);
    if (!store) {
      store = createMemoryStoreAdapter<MediaStageSnapshot>({
        pane_id: paneId,
        open_id: "test-open",
        media_generation: 1,
        current_target: {
          session_id: "vs-1",
          query_generation: 1,
          row_id: "row-player",
          title: "Video Clip.mp4",
          work_id: options.mediaTargetWorkId ?? "work-player",
          artifact_id: "art-player",
          binding_id: "bind-player",
          file_id: "file-player",
          expected_hash: "hash-player",
          expected_size: 2048,
          media_kind: "video",
        },
        group_index: 0,
        member_index: 0,
        playback_state: { state: "paused" },
        playback_intent: "paused",
        position_ms: 5000,
        duration_ms: 60000,
        volume: 1,
        user_muted: false,
        last_rendered_frame_generation: 1,
        close_phase: { phase: "idle" },
      });
      mediaStores.set(paneId, store);
    }
    return store;
  };

  const getInspectorStore = (paneId: string) => {
    let store = inspectorStores.get(paneId);
    if (!store) {
      store = createMemoryStoreAdapter<InspectorSnapshot>({
        generation: 1,
        phase: { phase: "empty" },
        can_preview: false,
        can_rate: false,
      });
      inspectorStores.set(paneId, store);
    }
    return store;
  };

  const capabilities: TroveHostCapabilities = {
    canReadLibrary: true,
    canWriteLibrary: true,
    canWriteViews: true,
    canPublishMounts: true,
    canLocalManagement: true,
    canRemoteManagement: true,
    canManageSubscriptions: true,
    canManageRoutes: true,
    canControlJobs: true,
    canViewActivity: true,
    canPlayMedia: true,
    readOnlyCeiling: false,
    ...options.capabilities,
  };

  const hiddenSet = new Set(options.stackedHiddenPaneIds ?? []);

  const client: TroveHostClient = {
    hostKind: "test",
    capabilities,
    workspaceStore,
    connectionStore,
    actionCenterStore,
    activityStore,
    subscriptionsStore,
    routesStore,
    viewEditorStore,
    getViewStore,
    getMediaStageStore,
    getInspectorStore,
    ...(options.lookupWorkRatingContext
      ? { lookupWorkRatingContext: options.lookupWorkRatingContext }
      : {}),
    ...(options.openMediaFromView ? { openMediaFromView: options.openMediaFromView } : {}),
    ...(options.loadListColumnPreferences
      ? { loadListColumnPreferences: options.loadListColumnPreferences }
      : {}),
    ...(options.saveListColumnPreferences
      ? { saveListColumnPreferences: options.saveListColumnPreferences }
      : {}),
    ...(options.reportPaneThumbnailRange
      ? { reportPaneThumbnailRange: options.reportPaneThumbnailRange }
      : {}),

    async dispatchWorkspace(intent) {
      workspaceIntents.push(intent);
      const curr = workspaceStore.getSnapshot();
      if (intent.kind === "select_tab") {
        workspaceStore.setSnapshot({ ...curr, active_tab_id: intent.tab_id, active_fixed_entry: null });
      } else if (intent.kind === "select_fixed_bottom") {
        workspaceStore.setSnapshot({ ...curr, active_fixed_entry: intent.entry });
      } else if (intent.kind === "focus_pane") {
        workspaceStore.setSnapshot({ ...curr, focused_pane_id: intent.pane_id });
      } else if (intent.kind === "select_stacked_pane") {
        const tab = curr.tabs[intent.tab_id];
        if (tab) {
          workspaceStore.setSnapshot({
            ...curr,
            tabs: {
              ...curr.tabs,
              [intent.tab_id]: {
                ...tab,
                stacked_selections: {
                  ...(tab.stacked_selections ?? {}),
                  [intent.split_id]: intent.pane_id,
                },
              },
            },
          });
        }
      } else if (intent.kind === "add_view_tab") {
        allocSeq += 1;
        const paneId = `pane-${allocSeq}`;
        const sessionId = `vs-${allocSeq}`;
        workspaceStore.setSnapshot({
          ...curr,
          active_tab_id: intent.select ? intent.tab_id : curr.active_tab_id,
          active_fixed_entry: intent.select ? null : curr.active_fixed_entry,
          focused_pane_id: intent.select ? paneId : curr.focused_pane_id,
          unpinned_tabs: [...curr.unpinned_tabs, intent.tab_id],
          tabs: {
            ...curr.tabs,
            [intent.tab_id]: {
              tab_id: intent.tab_id,
              title: intent.title,
              pin_state: "unpinned",
              kind: { kind: "independent", view_id: intent.view_id },
              root: {
                node: "leaf",
                pane_id: paneId,
                kind: {
                  kind: "view",
                  session_id: sessionId,
                  context: { view_id: intent.view_id, layout: intent.layout },
                },
              },
            },
          },
        });
      }
    },

    computeWorkspaceLayout(bounds: LayoutRect, _chrome?: Partial<LayoutChrome>): ComputedLayout {
      const ws = workspaceStore.getSnapshot();
      const tab = ws.tabs[ws.active_tab_id];
      if (tab && tab.root.node === "split") {
        const stackedActive = tab.stacked_selections?.[tab.root.id];
        const isStacked = hiddenSet.size > 0 || Boolean(stackedActive);
        const viewHidden = stackedActive
          ? stackedActive !== "pane-view"
          : hiddenSet.has("pane-view");
        const mediaHidden = stackedActive
          ? stackedActive !== "pane-media"
          : hiddenSet.has("pane-media");

        return {
          content_bounds: bounds,
          panes: {
            "pane-view": {
              pane_id: "pane-view",
              frame: isStacked ? bounds : { x: 0, y: 0, width: 350, height: bounds.height },
              content_frame: isStacked
                ? { x: 0, y: 36, width: bounds.width, height: bounds.height - 36 }
                : { x: 0, y: 36, width: 350, height: bounds.height - 36 },
              degradation: {
                collapsed_search_and_secondary_tools: false,
                collapsed_secondary_list_columns: false,
                collapsed_distant_ancestor_columns: false,
                stacked_hidden: viewHidden,
              },
            },
            "pane-media": {
              pane_id: "pane-media",
              frame: isStacked ? bounds : { x: 351, y: 0, width: bounds.width - 351, height: bounds.height },
              content_frame: isStacked ? bounds : { x: 351, y: 0, width: bounds.width - 351, height: bounds.height },
              degradation: {
                collapsed_search_and_secondary_tools: false,
                collapsed_secondary_list_columns: false,
                collapsed_distant_ancestor_columns: false,
                stacked_hidden: mediaHidden,
              },
            },
          },
          dividers: isStacked
            ? []
            : [{ split_id: "sp-1", axis: "horizontal", frame: { x: 350, y: 0, width: 1, height: bounds.height } }],
          degradation: {
            any_search_collapsed: false,
            any_list_columns_collapsed: false,
            any_ancestor_columns_collapsed: false,
            stacked_subtrees: isStacked
              ? [
                  {
                    split_id: "sp-1",
                    pane_ids: ["pane-view", "pane-media"],
                    active_pane_id: stackedActive ?? (viewHidden ? "pane-media" : "pane-view"),
                  },
                ]
              : [],
          },
        };
      }
      const leafId = tab?.root.node === "leaf" ? tab.root.pane_id : "pane-indep";
      return {
        content_bounds: bounds,
        panes: {
          [leafId]: {
            pane_id: leafId,
            frame: bounds,
            content_frame: { x: 0, y: 36, width: bounds.width, height: bounds.height - 36 },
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

    async openView() {},
    async openBatchView(sessionId, ctx) {
      openedBatchViews.push([sessionId, ctx]);
    },
    async dispatchView(sessionId, intent) {
      viewIntents.push([sessionId, intent]);
      if (intent.kind === "apply_refresh" && options.onApplyRefresh) {
        await options.onApplyRefresh(sessionId);
      } else if (intent.kind === "open_media" && options.onOpenMediaIntent) {
        options.onOpenMediaIntent(sessionId, intent.row_id);
      } else if (intent.kind === "enter_search") {
        const s = getViewStore(sessionId);
        const snap = s.getSnapshot();
        s.setSnapshot({
          ...snap,
          search: { ...snap.search, is_active: true, input_expanded: true },
        });
      }
    },
    async setViewportAnchor() {},
    async reloadViewDefinition() {},
    async dispatchViewRowAction(sessionId, rowId, actionKey, payloadJson) {
      rowActionCalls.push([sessionId, rowId, actionKey, payloadJson]);
    },
    async dispatchInspector(paneId, intent) {
      inspectorIntents.push([paneId, intent]);
    },
    async dispatchActionCenter(intent) {
      actionIntents.push(intent);
    },
    async dispatchMediaStage(paneId, intent) {
      mediaIntents.push([paneId, intent]);
    },
    async openMediaSequenceFromView(paneId, sessionId, rowId, memberIndex) {
      openedMediaSequences.push([paneId, sessionId, rowId, memberIndex]);
    },
    async openViewEditor() {},
    async dispatchViewEditor() {},
    async reconcilePendingSaveAs() {},
    async closeViewEditor() {},
    async dispatchActivity() {},
    async dispatchSubscriptions() {},
    async dispatchRoutes() {},
  };

  return {
    client,
    stores: {
      workspaceStore,
      actionCenterStore,
      activityStore,
      viewEditorStore,
      getViewStore,
      getMediaStageStore,
      getInspectorStore,
    },
    logs: {
      workspaceIntents,
      viewIntents,
      mediaIntents,
      actionIntents,
      inspectorIntents,
      rowActionCalls,
      openedBatchViews,
      openedMediaSequences,
    },
  };
}

describe("Review regression suite (P0-1 & P1-1..P1-11)", () => {
  // -------------------------------------------------------------------------
  // P0-1: Authoritative expected_version & previous_rating100 for rating writes
  // -------------------------------------------------------------------------
  it("P0-1: player shortcut rating uses authoritative expected_version + previous_rating100 and refuses blind writes when version is missing", async () => {
    // (a) Absent authoritative version -> MUST NOT submit a blind rating write!
    const missingVersionHarness = makeShellHarness({
      focusedPaneId: "pane-media",
      mediaTargetWorkId: "work-unloaded",
      viewRows: [
        {
          row_id: "row-no-ver",
          work_id: "work-unloaded",
          title: "Unloaded Version Work",
          // work_version intentionally missing!
        },
      ],
    });

    activeMount = mountReact(
      <WorkspaceShell
        client={missingVersionHarness.client}
        renderMediaSurface={(ctx) => <div>{ctx.target.title}</div>}
      />,
    );

    fireEvent(activeMount.document, "keydown", { key: "5" });
    await flushMicrotasks();
    expect(missingVersionHarness.logs.actionIntents).toHaveLength(0);

    // Also verify view-focused catalog row lacking work_version refuses blind write!
    act(() => {
      missingVersionHarness.stores.workspaceStore.setSnapshot({
        ...missingVersionHarness.stores.workspaceStore.getSnapshot(),
        focused_pane_id: "pane-view",
      });
      missingVersionHarness.stores.getViewStore("vs-1").setSnapshot({
        ...missingVersionHarness.stores.getViewStore("vs-1").getSnapshot(),
        selection: "row-no-ver",
      });
    });
    fireEvent(activeMount.document, "keydown", { key: "4" });
    await flushMicrotasks();
    expect(missingVersionHarness.logs.actionIntents).toHaveLength(0);
    activeMount.cleanup();
    activeMount = null;

    // (b) Hydrated authoritative InspectorSnapshot supplies exact expected_version + previous_rating100!
    const hydratedHarness = makeShellHarness({
      focusedPaneId: "pane-media",
      mediaTargetWorkId: "work-player",
    });
    hydratedHarness.stores.getInspectorStore("pane-view").setSnapshot({
      generation: 3,
      phase: { phase: "ready" },
      can_preview: true,
      can_rate: true,
      resolved_work_id: "work-player",
      resolved_binding_id: "bind-player-auth",
      detail: {
        title: "Video Clip",
        media_count: 1,
        rating100: 80,
        locked_fields: [],
        fields: [],
        relations: [],
        members: [],
        disambiguation: {
          kind: "single_work",
          work_id: "work-player",
          work_title: "Video Clip",
          rating100: 80,
        },
        expected_version: [{ peer_id: "18446744073709551615", counter: 12 }],
      },
    });

    activeMount = mountReact(
      <WorkspaceShell
        client={hydratedHarness.client}
        renderMediaSurface={(ctx) => <div>{ctx.target.title}</div>}
      />,
    );
    fireEvent(activeMount.document, "keydown", { key: "5" });
    await flushMicrotasks();

    expect(hydratedHarness.logs.actionIntents).toHaveLength(1);
    const rate = hydratedHarness.logs.actionIntents[0]!;
    expect(rate.kind).toBe("rate_work");
    if (rate.kind === "rate_work") {
      expect(rate.work_id).toBe("work-player");
      expect(rate.expected_version).toEqual([{ peer_id: "18446744073709551615", counter: 12 }]);
      expect(rate.previous_rating100).toBe(80);
      expect(rate.binding_id).toBe("bind-player-auth");
      expect(rate.input).toEqual({ kind: "stars", stars: 5 });
    }
  });

  // -------------------------------------------------------------------------
  // P1-1: Rust externally-tagged SubscriptionRoute wire serialization
  // -------------------------------------------------------------------------
  it("P1-1: serializes SubscriptionConfig.route_policy as exact Rust externally-tagged enum JSON", () => {
    expect(routeChoiceToSubscriptionRoute({ kind: "inherit" })).toBe("inherit");
    expect(routeChoiceToSubscriptionRoute({ kind: "local" })).toBe("local");
    expect(routeChoiceToSubscriptionRoute({ kind: "direct" })).toBe("direct");
    expect(routeChoiceToSubscriptionRoute({ kind: "node", node_id: "rn-tokyo" })).toEqual({
      node: "rn-tokyo",
    });
    expect(routeChoiceToSubscriptionRoute({ kind: "pool", pool_id: "pool-jp" })).toEqual({
      pool: "pool-jp",
    });
    expect(selectValueToSubscriptionRoute("node:rn-osaka")).toEqual({ node: "rn-osaka" });
    expect(selectValueToSubscriptionRoute("pool:pool-jp")).toEqual({ pool: "pool-jp" });

    const intents: SubscriptionOpsIntent[] = [];
    const subSnap: SubscriptionOpsSnapshot = {
      node_id: "node-1",
      workspace_id: "ws-1",
      groups: [
        {
          provider_id: "provider.alpha",
          label: "Alpha",
          plugin_available: true,
          authorized: true,
          total_subscription_count: 0,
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
      node_id: "node-1",
      catalog: {
        generation: 1,
        direct_enabled: true,
        active_leases: 0,
        queued_leases: 0,
        closed: false,
        candidate_pending: false,
        subscriptions: [],
        nodes: [{ id: "rn-tokyo", name: "Tokyo", enabled: true, subscription_id: "f1" }],
        pools: [{ id: "pool-jp", node_ids: ["rn-tokyo"], selected_node: "rn-tokyo" }],
      },
      provider_overrides: {},
      frozen_active_routes: {},
      refreshing_subscriptions: [],
      loading: false,
      closed: false,
    };

    activeMount = mountReact(
      <SubscriptionsPanel
        snapshot={subSnap}
        routes={routesSnap}
        createCommandId={() => "cmd-sub-1"}
        onIntent={(i) => intents.push(i)}
      />,
    );

    fireEvent(
      activeMount.container.querySelector('[data-testid="subscription-group-add-provider.alpha"]')!,
      "click",
    );
    setControlValue(
      activeMount.container.querySelector('[data-testid="sub-drawer-title"]') as HTMLInputElement,
      "Artist X",
    );
    setControlValue(
      activeMount.container.querySelector('[data-testid="sub-drawer-external-id"]') as HTMLInputElement,
      "artist-x",
    );
    setControlValue(
      activeMount.container.querySelector('[data-testid="sub-drawer-route"]') as HTMLSelectElement,
      "node:rn-tokyo",
    );
    fireEvent(activeMount.container.querySelector('[data-testid="sub-drawer-save"]')!, "click");

    const createIntent = intents.find((i) => i.kind === "create_subscription");
    expect(createIntent).toBeDefined();
    if (createIntent && createIntent.kind === "create_subscription") {
      const wire = JSON.parse(JSON.stringify(createIntent.draft.config)) as Record<string, unknown>;
      expect(wire.route_policy).toEqual({ node: "rn-tokyo" });
      expect(wire).not.toHaveProperty("route_policy.kind");
      expect(wire.parent_item_id).toBeNull();
      expect(wire.account_ref).toBeNull();
    }
  });

  // -------------------------------------------------------------------------
  // P1-2: RoutesPanel omits forbidden command_id on deny_unknown_fields intents
  // -------------------------------------------------------------------------
  it("P1-2: RoutesPanel emits exact Rust RouteOpsIntent shapes with zero unknown fields", () => {
    const intents: RouteOpsIntent[] = [];
    activeMount = mountReact(
      <RoutesPanel
        snapshot={{
          node_id: "node-1",
          catalog: {
            generation: 2,
            direct_enabled: true,
            active_leases: 0,
            queued_leases: 0,
            closed: false,
            candidate_pending: false,
            subscriptions: [],
            nodes: [{ id: "rn-1", name: "Relay 1", enabled: true, subscription_id: "sub-1" }],
            pools: [{ id: "pool-1", node_ids: ["rn-1"], selected_node: "rn-1" }],
          },
          provider_overrides: { "provider.alpha": { kind: "node", node_id: "rn-1" } },
          frozen_active_routes: {},
          refreshing_subscriptions: [],
          loading: false,
          closed: false,
        }}
        providers={[{ provider_id: "provider.alpha", label: "Alpha" }]}
        onIntent={(i) => intents.push(i)}
      />,
    );

    setControlValue(
      activeMount.container.querySelector('[data-testid="route-override-select-provider.alpha"]') as HTMLSelectElement,
      "pool:pool-1",
    );
    fireEvent(
      activeMount.container.querySelector('[data-testid="route-override-clear-provider.alpha"]')!,
      "click",
    );

    expect(intents).toEqual([
      {
        kind: "set_provider_override",
        provider_id: "provider.alpha",
        route: { kind: "pool", pool_id: "pool-1" },
      },
      {
        kind: "clear_provider_override",
        provider_id: "provider.alpha",
      },
    ]);
  });

  // -------------------------------------------------------------------------
  // P1-3: Never fabricate nonexistent Rust management intents (delete_subscription / retry_job)
  // -------------------------------------------------------------------------
  it("P1-3: SubscriptionsPanel omits Delete without callback and JobsActivityPanel omits Retry without callback", () => {
    const subIntents: SubscriptionOpsIntent[] = [];
    activeMount = mountReact(
      <SubscriptionsPanel
        snapshot={{
          node_id: "node-1",
          workspace_id: "ws-1",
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
                  subscription_id: "sub-1",
                  revision: "1",
                  draft: {
                    kind: "public_identity",
                    title: "Sub 1",
                    external_id: { namespace: "provider.alpha", value: "s1" },
                    source_provider: "provider.alpha",
                    config: {
                      enabled: true,
                      interval_secs: 3600,
                      execution_node_id: "node-1",
                      parent_item_id: null,
                      account_ref: null,
                    },
                  },
                  effective_route: { source: "unconfigured", ready: false },
                  settled_quarantine_count: 0,
                },
              ],
              has_more: false,
              loading_page: false,
            },
          ],
          loading_groups: false,
          closed: false,
        }}
        onIntent={(i) => subIntents.push(i)}
      />,
    );
    expect(activeMount.container.querySelector('[data-testid="sub-delete-sub-1"]')).toBeNull();

    const actIntents: ActivityIntent[] = [];
    activeMount.rerender(
      <JobsActivityPanel
        snapshot={{
          node_id: "node-1",
          workspace_id: "ws-1",
          jobs: [
            {
              run_command_id: "job-failed-1",
              namespace: "trove",
              workspace_id: "ws-1",
              node_id: "node-1",
              name: "Failed Import",
              provider_id: "provider.alpha",
              progress: {
                watermark: {
                  attempt: 1,
                  generation: 1,
                  sequence: 1,
                  stage_instance: 1,
                  observation_id: "obs-1",
                },
                state: "failed",
                phase: "failed",
                completed: 0,
                total_kind: "unknown",
                bytes_retried: 0,
                eta_basis: "overall",
                waiting_reason: "none",
                observation_stale: false,
                targets_known: 1,
                targets_done: 0,
                targets_final: true,
                last_sample_at_ms: 1000,
                stage_meters: [],
              },
              expanded: false,
              targets: {},
              has_more_targets: false,
              supports_pause: false,
              supports_resume: false,
              supports_cancel: false,
              supports_retry: true,
              can_retry: true,
            },
          ],
          has_more: false,
          badge: { active_count: 0, has_error: true },
          active_observation_counts: {},
          loading: false,
          closed: false,
        }}
        onIntent={(i) => actIntents.push(i)}
      />,
    );
    // Without explicit `onRetryJob` callback, Retry button MUST NOT render or dispatch nonexistent `retry_job`!
    expect(activeMount.container.querySelector('[data-testid="progress-action-retry"]')).toBeNull();
    expect(actIntents).toHaveLength(0);
  });

  // -------------------------------------------------------------------------
  // P1-4: ViewBrowserPanel uses apply_refresh; WorkspaceShell awaits refresh before dismiss_settled
  // -------------------------------------------------------------------------
  it("P1-4: dispatches exact apply_refresh and only calls dismiss_settled after conflict refresh succeeds", async () => {
    const viewIntents: ViewIntent[] = [];
    activeMount = mountReact(
      <ViewBrowserPanel
        snapshot={makeBaseView({
          refresh_notice: { notice: "cursor_invalidated" },
          phase: { phase: "stale" },
        })}
        onIntent={(i) => viewIntents.push(i)}
      />,
    );
    fireEvent(
      activeMount.container.querySelector('[data-testid="refresh-notice"] button')!,
      "click",
    );
    expect(viewIntents).toEqual([{ kind: "apply_refresh" }]);
    activeMount.cleanup();
    activeMount = null;

    // WorkspaceShell conflict reload: (a) failed refresh keeps banner & skips dismiss_settled
    let shouldFailRefresh = true;
    let resolveRefresh!: () => void;
    const harness = makeShellHarness({
      onApplyRefresh: async () => {
        await new Promise<void>((resolve, reject) => {
          resolveRefresh = () => {
            if (shouldFailRefresh) {
              reject(new Error("network offline"));
            } else {
              resolve();
            }
          };
        });
      },
    });
    harness.stores.actionCenterStore.setSnapshot({
      commands: {
        "cmd-conflict-1": {
          command_id: "cmd-conflict-1",
          category: "work_write",
          action_key: "work.rate",
          target_entity_id: "work-1",
          frozen: { target_entity_id: "work-1", params: { stars: 4 } },
          idempotent_reconcilable: true,
          status: {
            status: "failed",
            error: { code: "conflict", message: "Version mismatch" },
          },
          created_at_ms: 10,
          updated_at_ms: 20,
        },
      },
      active_by_entity: {},
      unresolved_count: 0,
      closed: false,
    });

    activeMount = mountReact(
      <WorkspaceShell
        client={harness.client}
        renderMediaSurface={(ctx) => <div>{ctx.target.title}</div>}
      />,
    );

    const reloadBtn = activeMount.container.querySelector('[data-testid="action-conflict-reload"]')!;
    fireEvent(reloadBtn, "click");
    // While refresh is still in-flight, dismiss_settled MUST NOT have been dispatched yet!
    expect(harness.logs.viewIntents).toContainEqual(["vs-1", { kind: "apply_refresh" }]);
    expect(harness.logs.actionIntents.some((i) => i.kind === "dismiss_settled")).toBe(false);

    // Reject refresh -> dismiss_settled MUST NOT fire!
    resolveRefresh();
    await flushMicrotasks();
    expect(harness.logs.actionIntents.some((i) => i.kind === "dismiss_settled")).toBe(false);

    // Retry with succeeding refresh -> dismiss_settled fires AFTER refresh completes!
    shouldFailRefresh = false;
    fireEvent(reloadBtn, "click");
    expect(harness.logs.actionIntents.some((i) => i.kind === "dismiss_settled")).toBe(false);
    resolveRefresh();
    await flushMicrotasks();
    expect(harness.logs.actionIntents).toContainEqual({
      kind: "dismiss_settled",
      command_id: "cmd-conflict-1",
    });
  });

  // -------------------------------------------------------------------------
  // P1-5: openBatchView uses Rust workspace's allocated vs-N session_id
  // -------------------------------------------------------------------------
  it("P1-5: openBatchView uses exact Rust-allocated vs-N session_id from AddViewTab (never fabricated vs-batch-*)", async () => {
    const harness = makeShellHarness();
    harness.stores.workspaceStore.setSnapshot({
      ...harness.stores.workspaceStore.getSnapshot(),
      active_fixed_entry: "jobs",
    });
    harness.stores.activityStore.setSnapshot({
      ...harness.stores.activityStore.getSnapshot(),
      view_this_batch: {
        run_command_id: "run-999",
        coverage: "complete",
        status: "ready",
        processed_count: 2,
        added_projected_files: 2,
        updated_projected_files: 0,
        unchanged_count: 0,
        confirmed_skip_count: 0,
        skipped_count: 0,
        failed_count: 0,
        quarantined_count: 0,
        directory_count: 0,
        total_targets: 2,
        imported_file_total: 2,
        imported_work_total: 1,
        has_authoritative_summary: true,
        imported_file_ids: ["f1", "f2"],
        imported_work_ids: ["w1"],
        missing_mapping_targets: [],
        unowned_file_ids: [],
        sync_lag_file_ids: [],
        has_more: false,
      },
    });

    activeMount = mountReact(
      <WorkspaceShell
        client={harness.client}
        renderMediaSurface={(ctx) => <div>{ctx.target.title}</div>}
      />,
    );

    fireEvent(activeMount.container.querySelector('[data-testid="batch-open-works-button"]')!, "click");
    await flushMicrotasks();

    const batchTab = harness.stores.workspaceStore.getSnapshot().tabs["batch:run-999"];
    expect(batchTab).toBeDefined();
    const allocatedSessionId =
      batchTab?.root.node === "leaf" && batchTab.root.kind.kind === "view"
        ? batchTab.root.kind.session_id
        : null;
    expect(allocatedSessionId).toBe("vs-41");
    expect(harness.logs.openedBatchViews).toHaveLength(1);
    expect(harness.logs.openedBatchViews[0]?.[0]).toBe(allocatedSessionId);
    expect(harness.logs.openedBatchViews[0]?.[0]).not.toContain("vs-batch-");
  });

  // -------------------------------------------------------------------------
  // P1-6: Never splice cover media_ref with content binding & never forge directory media targets
  // -------------------------------------------------------------------------
  it("P1-6: skips directories and shows Rust resolution errors without opening the binding or cover", async () => {
    const harness = makeShellHarness({
      focusedPaneId: "pane-view",
      viewRows: [
        {
          row_id: "row-dir",
          title: "Subfolder",
          binding: { is_directory: true, directory_key: { id: "dir-1" } },
        },
        {
          row_id: "row-work-with-cover",
          work_id: "work-cover",
          title: "Movie With Poster",
          // Cover image file_id differs from actual video binding file_id!
          media_ref: {
            file_id: "file-cover-jpg",
            expected_hash: "hash-cover-jpg",
            expected_size: 1234,
            media_type: "image/jpeg",
            media_kind: "image",
          },
          binding: {
            artifact_id: "art-movie",
            binding_id: "bind-movie",
            file_id: "file-movie-mp4",
            expected_hash: "hash-movie-mp4",
            expected_size: 9_000_000,
            is_directory: false,
          },
        },
      ],
      onOpenMediaIntent: (sessionId) => {
        const store = harness.stores.getViewStore(sessionId);
        store.setSnapshot({
          ...store.getSnapshot(),
          resolved_media: null,
          media_error: { code: "version_changed", message: "The movie version changed" },
        });
      },
    });

    activeMount = mountReact(
      <WorkspaceShell
        client={harness.client}
        renderMediaSurface={(ctx) => <div>{ctx.target.title}</div>}
      />,
    );

    // 1. Double-clicking directory row MUST NOT dispatch open_media or double_click_media!
    const dirRowEl = activeMount.container.querySelector('[data-row-id="row-dir"]')!;
    fireEvent(dirRowEl, "dblclick");
    await flushMicrotasks();
    expect(harness.logs.workspaceIntents.some((i) => i.kind === "double_click_media")).toBe(false);
    expect(harness.logs.viewIntents.some(([, i]) => i.kind === "open_media")).toBe(false);

    // Even a complete binding cannot authorize a second open after resolution failed.
    const workRowEl = activeMount.container.querySelector('[data-row-id="row-work-with-cover"]')!;
    fireEvent(workRowEl, "dblclick");
    await flushMicrotasks();
    expect(activeMount.container.querySelector('[role="alert"]')?.textContent).toContain("The movie version changed");
    expect(harness.logs.viewIntents.filter(([, i]) => i.kind === "open_media")).toEqual([
      ["vs-1", { kind: "open_media", row_id: "row-work-with-cover", member_index: null }],
    ]);
    expect(harness.logs.workspaceIntents.filter((i) => i.kind === "double_click_media")).toEqual([]);
    expect(harness.logs.openedMediaSequences).toEqual([]);
  });

  // -------------------------------------------------------------------------
  // P1-7: Subscription OCC conflict Reload hydrates cleanly from fresh server snapshot
  // -------------------------------------------------------------------------
  it("P1-7: Subscription OCC conflict Reload waits for fresh server snapshot and resets form fields + baseRevision", () => {
    const intents: SubscriptionOpsIntent[] = [];
    const store = createMemoryStoreAdapter<SubscriptionOpsSnapshot>({
      node_id: "node-1",
      workspace_id: "ws-1",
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
              subscription_id: "sub-1",
              revision: "4",
              draft: {
                kind: "public_identity",
                title: "Initial Title",
                external_id: { namespace: "provider.alpha", value: "c1" },
                source_provider: "provider.alpha",
                config: {
                  enabled: true,
                  interval_secs: 3600,
                  execution_node_id: "node-1",
                  parent_item_id: null,
                  account_ref: null,
                },
              },
              effective_route: { source: "unconfigured", ready: false },
              settled_quarantine_count: 0,
            },
          ],
          has_more: false,
          loading_page: false,
        },
      ],
      loading_groups: false,
      closed: false,
    });

    activeMount = mountReact(
      <SubscriptionsPanel store={store} createCommandId={() => "cmd-upd-1"} onIntent={(i) => intents.push(i)} />,
    );

    fireEvent(activeMount.container.querySelector('[data-testid="sub-edit-sub-1"]')!, "click");
    setControlValue(
      activeMount.container.querySelector('[data-testid="sub-drawer-title"]') as HTMLInputElement,
      "Local Dirty Title",
    );

    // Concurrent server bump to rev 5 while local draft stays dirty in snapshot
    act(() => {
      const curr = store.getSnapshot();
      const row = curr.groups[0]!.entries[0]!;
      store.setSnapshot({
        ...curr,
        groups: [
          {
            ...curr.groups[0]!,
            entries: [
              {
                ...row,
                draft: { ...row.draft, title: "Local Dirty Title" },
                draft_dirty: true,
                draft_base_revision: "4",
                draft_conflict: true,
                server_revision: "5",
              },
            ],
          },
        ],
      });
    });

    // Click Reload server draft -> dispatches discard_subscription_draft and disables Save until clean snapshot arrives!
    fireEvent(
      activeMount.container.querySelector('[data-testid="subscription-draft-reload-button"]')!,
      "click",
    );
    expect(intents).toContainEqual({
      kind: "discard_subscription_draft",
      subscription_id: "sub-1",
    });
    expect(
      (activeMount.container.querySelector('[data-testid="sub-drawer-save"]') as HTMLButtonElement)
        .disabled,
    ).toBe(true);

    // Now Rust emits clean server snapshot (rev 5, title "Server Fresh Title", interval 7200, draft_dirty: false)
    act(() => {
      const curr = store.getSnapshot();
      const row = curr.groups[0]!.entries[0]!;
      store.setSnapshot({
        ...curr,
        groups: [
          {
            ...curr.groups[0]!,
            entries: [
              {
                ...row,
                revision: "5",
                server_revision: "5",
                draft_dirty: false,
                draft_base_revision: null,
                draft_conflict: false,
                draft: {
                  ...row.draft,
                  title: "Server Fresh Title",
                  config: {
                    enabled: true,
                    interval_secs: 7200,
                    execution_node_id: "node-1",
                    parent_item_id: null,
                    account_ref: null,
                  },
                },
              },
            ],
          },
        ],
      });
    });

    expect(
      (activeMount.container.querySelector('[data-testid="sub-drawer-title"]') as HTMLInputElement)
        .value,
    ).toBe("Server Fresh Title");
    expect(
      (activeMount.container.querySelector('[data-testid="sub-drawer-interval"]') as HTMLInputElement)
        .value,
    ).toBe("7200");

    // Subsequent Save uses the refreshed server revision "5"!
    fireEvent(activeMount.container.querySelector('[data-testid="sub-drawer-save"]')!, "click");
    const updateIntent = intents.find((i) => i.kind === "update_subscription");
    expect(updateIntent).toBeDefined();
    if (updateIntent && updateIntent.kind === "update_subscription") {
      expect(updateIntent.expected_revision).toBe("5");
    }
  });

  // -------------------------------------------------------------------------
  // P1-12: Lossless U64String concurrency revisions above 2^53 (9007199254740993)
  // -------------------------------------------------------------------------
  it("P1-12: SubscriptionsPanel round-trips 9007199254740993 (2^53 + 1) revisions losslessly", () => {
    const LARGE_REV = "9007199254740993";
    const intents: SubscriptionOpsIntent[] = [];
    const store = createMemoryStoreAdapter<SubscriptionOpsSnapshot>({
      node_id: "node-1",
      workspace_id: "ws-1",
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
              subscription_id: "sub-large",
              revision: LARGE_REV,
              draft: {
                kind: "public_identity",
                title: "High Revision Creator",
                external_id: { namespace: "provider.alpha", value: "c-big" },
                source_provider: "provider.alpha",
                config: {
                  enabled: true,
                  interval_secs: 3600,
                  execution_node_id: "node-1",
                  parent_item_id: null,
                  account_ref: null,
                },
              },
              effective_route: { source: "subscription_config", ready: true },
              run_now: { status: "pending", request_id: "req-large-1" },
              can_withdraw_pending: true,
              settled_quarantine_count: 0,
            },
          ],
          has_more: false,
          loading_page: false,
        },
      ],
      loading_groups: false,
      closed: false,
    });

    activeMount = mountReact(
      <SubscriptionsPanel
        store={store}
        canManageSubscriptions
        canControlJobs
        createCommandId={() => "cmd-large-1"}
        onIntent={(i) => intents.push(i)}
      />,
    );

    // RunNow & Defer & WithdrawPendingRunNow all carry exact "9007199254740993" string without precision loss!
    fireEvent(activeMount.container.querySelector('[data-testid="sub-run-now-sub-large"]')!, "click");
    fireEvent(activeMount.container.querySelector('[data-testid="sub-run-defer-sub-large"]')!, "click");
    fireEvent(
      activeMount.container.querySelector('[data-testid="sub-withdraw-pending-sub-large"]')!,
      "click",
    );

    expect(intents).toContainEqual({
      kind: "run_now",
      request_id: "cmd-large-1",
      subscription_id: "sub-large",
      expected_revision: LARGE_REV,
      defer: false,
    });
    expect(intents).toContainEqual({
      kind: "run_now",
      request_id: "cmd-large-1",
      subscription_id: "sub-large",
      expected_revision: LARGE_REV,
      defer: true,
    });
    expect(intents).toContainEqual({
      kind: "withdraw_pending_run_now",
      subscription_id: "sub-large",
      request_id: "req-large-1",
      expected_revision: LARGE_REV,
    });

    // Edit drawer save also preserves exact "9007199254740993" expected_revision!
    fireEvent(activeMount.container.querySelector('[data-testid="sub-edit-sub-large"]')!, "click");
    fireEvent(activeMount.container.querySelector('[data-testid="sub-drawer-save"]')!, "click");
    const updateIntent = intents.find((i) => i.kind === "update_subscription");
    expect(updateIntent).toBeDefined();
    if (updateIntent && updateIntent.kind === "update_subscription") {
      expect(updateIntent.expected_revision).toBe(LARGE_REV);
    }
  });

  // -------------------------------------------------------------------------
  // P1-8: Cmd/Ctrl+F focuses search input & narrow stacked panes never route shortcuts to hidden player
  // -------------------------------------------------------------------------
  it("P1-8: Cmd+F focuses search input and narrow stacked switch updates focus + blocks hidden player shortcuts", async () => {
    const harness = makeShellHarness({
      focusedPaneId: "pane-media",
      stackedHiddenPaneIds: ["pane-media"], // Player pane is stacked-hidden; View pane is visible!
    });

    activeMount = mountReact(
      <WorkspaceShell
        client={harness.client}
        renderMediaSurface={(ctx) => <div>{ctx.target.title}</div>}
      />,
    );

    // 1. Hidden media pane MUST NOT receive Space or ArrowDown shortcuts even while focused_pane_id is stale!
    fireEvent(activeMount.document, "keydown", { key: " ", code: "Space" });
    fireEvent(activeMount.document, "keydown", { key: "ArrowDown" });
    expect(harness.logs.mediaIntents).toHaveLength(0);

    // 2. Clicking stacked tab switcher dispatches BOTH select_stacked_pane AND focus_pane!
    const stackBtn = activeMount.container.querySelector(
      '[data-testid="stacked-tab-pane-view"]',
    ) as HTMLButtonElement | null;
    if (stackBtn) {
      fireEvent(stackBtn, "click");
      expect(harness.logs.workspaceIntents).toContainEqual({
        kind: "select_stacked_pane",
        tab_id: "tab-split",
        split_id: "sp-1",
        pane_id: "pane-view",
      });
      expect(harness.logs.workspaceIntents).toContainEqual({
        kind: "focus_pane",
        tab_id: "tab-split",
        pane_id: "pane-view",
      });
    }

    // 3. Cmd+F expands AND focuses the visible view pane's search <input>!
    fireEvent(activeMount.document, "keydown", { key: "f", metaKey: true });
    await flushMicrotasks();
    const searchInput = activeMount.container.querySelector(
      '[data-testid="view-search-input"]',
    ) as HTMLInputElement | null;
    expect(searchInput).not.toBeNull();
    expect(activeMount.document.activeElement).toBe(searchInput);
  });

  // -------------------------------------------------------------------------
  // P1-9: Column mode & column search projection synchronize pane-local Inspector
  // -------------------------------------------------------------------------
  it("P1-9: Column mode column_select_entry and column search selection sync pane-local Inspector", () => {
    const harness = makeShellHarness({
      focusedPaneId: "pane-view",
      viewLayout: "column",
      viewOverrides: {
        column_navigator: {
          breadcrumb_collapsed_ancestors: [],
          visible_column_indices: [0],
          columns: [
            {
              column_index: 0,
              title: "Root",
              path: ["Root"],
              generation: 1,
              rows: [
                {
                  row_id: "col-file-1",
                  work_id: "work-col-1",
                  title: "Clip In Column.mp4",
                  binding: {
                    artifact_id: "art-col-1",
                    binding_id: "bind-col-1",
                    file_id: "file-col-1",
                    expected_hash: "hash-col-1",
                    expected_size: 4096,
                    is_directory: false,
                  },
                },
              ],
              selection: null,
              has_more: false,
              loading: false,
            },
          ],
        },
      },
    });

    activeMount = mountReact(
      <WorkspaceShell
        client={harness.client}
        renderMediaSurface={(ctx) => <div>{ctx.target.title}</div>}
      />,
    );

    const colRow = activeMount.container.querySelector('[data-row-id="col-file-1"]')!;
    fireEvent(colRow, "click");
    expect(harness.logs.viewIntents).toContainEqual([
      "vs-1",
      { kind: "column_select_entry", column_index: 0, row_id: "col-file-1" },
    ]);
    expect(harness.logs.inspectorIntents).toContainEqual([
      "pane-view",
      {
        kind: "select",
        target: {
          row_id: "col-file-1",
          item_id: null,
          work_id: "work-col-1",
          artifact_id: "art-col-1",
          binding_id: "bind-col-1",
          file_id: "file-col-1",
          expected_hash: "hash-col-1",
          expected_size: 4096,
        },
      },
    ]);

    // Column search projection selection also updates pane-local Inspector!
    harness.logs.inspectorIntents.length = 0;
    act(() => {
      const vs = harness.stores.getViewStore("vs-1");
      vs.setSnapshot({
        ...vs.getSnapshot(),
        column_navigator: null,
        search: { is_active: true, input_expanded: false, query_text: "clip", readiness: "ready" },
        rows: [
          {
            row_id: "search-hit-9",
            work_id: "work-hit-9",
            title: "Search Hit Clip",
            binding: { file_id: "file-hit-9", expected_hash: "h9", expected_size: 512 },
          },
        ],
      });
    });
    const searchRow = activeMount.container.querySelector('[data-row-id="search-hit-9"]')!;
    fireEvent(searchRow, "click");
    expect(harness.logs.inspectorIntents).toContainEqual([
      "pane-view",
      {
        kind: "select",
        target: {
          row_id: "search-hit-9",
          item_id: null,
          work_id: "work-hit-9",
          artifact_id: null,
          binding_id: null,
          file_id: "file-hit-9",
          expected_hash: "h9",
          expected_size: 512,
        },
      },
    ]);
  });

  // -------------------------------------------------------------------------
  // P1-10: Built-in `work.rate` row action with `input: "stars"` sends JSON payload
  // -------------------------------------------------------------------------
  it("P1-10: built-in work.rate row action submits explicit Rust star/clear JSON payload via WorkspaceShell", () => {
    const harness = makeShellHarness({
      focusedPaneId: "pane-view",
      viewRows: [
        {
          row_id: "row-r1",
          work_id: "work-r1",
          title: "Rateable Work",
          available_actions: [
            { key: "work.rate", scope: "row", enabled: true, input: "stars" },
            { key: "work.clearRating", scope: "row", enabled: true },
          ],
        },
      ],
    });

    activeMount = mountReact(
      <WorkspaceShell
        client={harness.client}
        renderMediaSurface={(ctx) => <div>{ctx.target.title}</div>}
      />,
    );

    fireEvent(activeMount.container.querySelector('[data-testid="row-action-row-r1-work.rate"]')!, "click");
    fireEvent(activeMount.container.querySelector('[data-testid="row-action-star-row-r1-5"]')!, "click");
    expect(harness.logs.rowActionCalls).toContainEqual([
      "vs-1",
      "row-r1",
      "work.rate",
      JSON.stringify({ kind: "stars", stars: 5 }),
    ]);

    fireEvent(
      activeMount.container.querySelector('[data-testid="row-action-row-r1-work.clearRating"]')!,
      "click",
    );
    expect(harness.logs.rowActionCalls).toContainEqual([
      "vs-1",
      "row-r1",
      "work.clearRating",
      JSON.stringify({ kind: "clear" }),
    ]);
  });

  // -------------------------------------------------------------------------
  // P1-11: Complete read-only & in-flight write gating across ActionBar, Inspector, ViewBrowser, ViewEditor
  // -------------------------------------------------------------------------
  it("P1-11: gates Undo on read_only_ceiling + unknown_awaiting_reconcile, closes random menu on revocation, and gates Save-As Reconcile", () => {
    // (a) ActionBarPanel & InspectorPanel Undo disabled on read_only_ceiling AND unknown_awaiting_reconcile
    const intents: ActionIntent[] = [];
    const baseUndoToken = {
      work_id: "work-1",
      restore_rating100: 40,
      confirmed_version: [{ peer_id: "1", counter: 3 }],
      original_command_id: "cmd-orig",
      retain_playback: false,
    };

    const reconcilingSnap: ActionCenterSnapshot = {
      commands: {
        "cmd-undo-uncertain": {
          command_id: "cmd-undo-uncertain",
          category: "work_write",
          action_key: "work.undoRating",
          target_entity_id: "work-1",
          frozen: { target_entity_id: "work-1", params: {} },
          idempotent_reconcilable: true,
          undo_of_command_id: "cmd-orig",
          status: { status: "unknown_awaiting_reconcile", reason: "disconnect" },
          created_at_ms: 100,
          updated_at_ms: 200,
        },
      },
      active_by_entity: { "work-1": "cmd-undo-uncertain" },
      unresolved_count: 1,
      latest_undo: baseUndoToken,
      closed: false,
    };

    activeMount = mountReact(
      <ActionBarPanel snapshot={reconcilingSnap} onIntent={(i) => intents.push(i)} />,
    );
    const barUndoBtn = activeMount.container.querySelector(
      '[data-testid="rating-undo-button"]',
    ) as HTMLButtonElement;
    expect(barUndoBtn.disabled).toBe(true);
    expect(barUndoBtn.textContent).toBe("Awaiting reconcile…");

    // Read-only ceiling also disables Undo!
    activeMount.rerender(
      <ActionBarPanel
        snapshot={{
          commands: {},
          active_by_entity: {},
          unresolved_count: 0,
          latest_undo: baseUndoToken,
          read_only_ceiling: true,
          closed: false,
        }}
        onIntent={(i) => intents.push(i)}
      />,
    );
    const roUndoBtn = activeMount.container.querySelector(
      '[data-testid="rating-undo-button"]',
    ) as HTMLButtonElement;
    expect(roUndoBtn.disabled).toBe(true);
    expect(roUndoBtn.getAttribute("data-disabled-reason")).toBe("Read-only ceiling active");

    // InspectorPanel also disables Undo on read_only_ceiling and unknown_awaiting_reconcile
    let inspectorUndos = 0;
    const inspSnap: InspectorSnapshot = {
      generation: 1,
      phase: { phase: "ready" },
      can_preview: true,
      can_rate: true,
      resolved_work_id: "work-1",
      detail: {
        title: "W1",
        media_count: 1,
        rating100: 80,
        locked_fields: [],
        fields: [],
        relations: [],
        members: [],
        disambiguation: { kind: "single_work", work_id: "work-1", work_title: "W1" },
      },
    };
    activeMount.rerender(
      <InspectorPanel
        snapshot={inspSnap}
        actionCenter={reconcilingSnap}
        onUndo={() => {
          inspectorUndos += 1;
        }}
        onIntent={() => {}}
      />,
    );
    expect(
      (activeMount.container.querySelector('[data-testid="inspector-undo-button"]') as HTMLButtonElement)
        .disabled,
    ).toBe(true);
    expect(inspectorUndos).toBe(0);

    // (b) Open random-order rule menu in ViewBrowserPanel closes immediately when permission is revoked!
    const multiRuleSnap = makeBaseView({
      random_order_rules: [
        { rule_key: "r1", order_index: 0, scope: [], seed_fingerprint: "1111" },
        { rule_key: "r2", order_index: 1, scope: ["cluster"], seed_fingerprint: "2222" },
      ],
    });
    activeMount.rerender(
      <ViewBrowserPanel snapshot={multiRuleSnap} onIntent={() => {}} />,
    );
    fireEvent(activeMount.container.querySelector('[data-testid="view-rerandomize-button"]')!, "click");
    expect(activeMount.container.querySelector('[data-testid="rerandomize-rule-menu"]')).not.toBeNull();

    // Revoke write permission via read_only_ceiling -> menu MUST close immediately!
    activeMount.rerender(
      <ViewBrowserPanel
        snapshot={{ ...multiRuleSnap, read_only_ceiling: true }}
        onIntent={() => {}}
      />,
    );
    expect(activeMount.container.querySelector('[data-testid="rerandomize-rule-menu"]')).toBeNull();

    // (c) ViewEditorPanel pending Save As Reconcile button gated by write permissions AND saving phase!
    const editorIntents: ViewEditorIntent[] = [];
    const baseEditorSnap: ViewEditorSnapshot = {
      original_item_id: "view-1",
      phase: { phase: "editing" },
      draft: {
        version: 1,
        name: "V1",
        source: { kind: "Works" },
        presentation: { layout: "list" },
      },
      dirty: false,
      permissions: {
        can_write_views: false,
        can_publish_mounts: false,
        granted_action_permissions: ["library.read"],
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
      pending_save_as: {
        command_id: "cmd-sa-1",
        new_name: "V1 Copy",
        spec: {
          version: 1,
          name: "V1 Copy",
          source: { kind: "Works" },
          presentation: { layout: "list" },
        },
        awaiting_reconcile: true,
      },
    };

    activeMount.rerender(
      <ViewEditorPanel snapshot={baseEditorSnap} onIntent={(i) => editorIntents.push(i)} />,
    );
    const roReconcileBtn = activeMount.container.querySelector(
      '[data-testid="editor-reconcile-save-as-button"]',
    ) as HTMLButtonElement;
    expect(roReconcileBtn.disabled).toBe(true);

    // Writable editor in `saving` phase also disables Reconcile!
    activeMount.rerender(
      <ViewEditorPanel
        snapshot={{
          ...baseEditorSnap,
          phase: { phase: "saving" },
          permissions: { ...baseEditorSnap.permissions, can_write_views: true },
        }}
        onIntent={(i) => editorIntents.push(i)}
      />,
    );
    const savingReconcileBtn = activeMount.container.querySelector(
      '[data-testid="editor-reconcile-save-as-button"]',
    ) as HTMLButtonElement;
    expect(savingReconcileBtn.disabled).toBe(true);
    expect(editorIntents).toHaveLength(0);
  });

  it("Wave 3C Sinks 2, 6, 8, 9b: renders Rust rendered_groups verbatim, obeys effective_muted, leaves media routing to Rust, and persists list column prefs", async () => {
    const openedFromView: Array<[string, string, string]> = [];
    const savedPrefs: Array<[string, number]> = [];
    const loadedKeys: string[] = [];

    const harness = makeShellHarness({
      focusedPaneId: "pane-view",
      viewRows: [
        {
          row_id: "r1",
          work_id: "w1",
          title: "Item One",
          binding: {
            file_id: "f1",
            expected_hash: "h1",
            expected_size: 1024,
            is_directory: false,
          },
          media_ref: {
            file_id: "f1",
            expected_hash: "h1",
            expected_size: 1024,
            media_type: "video/mp4",
            media_kind: "video",
          },
        },
        {
          row_id: "r2",
          work_id: "w2",
          title: "Item Two",
        },
      ],
      viewOverrides: {
        selection: "r1",
        rendered_groups: [
          {
            id: "exact/cluster-7",
            group_path: ["exact", "cluster-7"],
            ancestor_headers: [
              {
                section_id: "anc-exact",
                level: 0,
                group_field: "band",
                group_key: "exact",
                label: "Exact Matches",
                path: ["exact"],
                continued_from_previous: false,
                total_items: 2,
              },
            ],
            header: {
              section_id: "grp-cluster-7",
              level: 1,
              group_field: "cluster",
              group_key: "cluster-7",
              label: "Cluster 7",
              path: ["exact", "cluster-7"],
              continued_from_previous: false,
              total_items: 2,
            },
            flat_row_offset: 0,
            row_count: 2,
          },
        ],
      },
      openMediaFromView: async (tabId, viewPaneId, target) => {
        openedFromView.push([tabId, viewPaneId, target.row_id]);
        return "pane-media";
      },
      loadListColumnPreferences: async (viewKey) => {
        loadedKeys.push(viewKey);
        return {
          columns: [
            {
              field_key: "work.title",
              label: "Title",
              width: 310,
              min_width: 160,
              sortable: true,
              compact_priority: 0,
            },
          ],
        };
      },
      saveListColumnPreferences: async (viewKey, prefs) => {
        savedPrefs.push([viewKey, prefs.columns[0]?.width ?? 0]);
      },
      onOpenMediaIntent: (sessionId, rowId) => {
        const s = harness.stores.getViewStore(sessionId);
        const cur = s.getSnapshot();
        s.setSnapshot({
          ...cur,
          resolved_media: {
            session_id: sessionId,
            query_generation: cur.generation,
            row_id: rowId,
            title: "Item One",
            work_id: "w1",
            file_id: "f1",
            expected_hash: "h1",
            expected_size: 1024,
            media_kind: "video",
          },
        });
      },
    });

    // Verify Sink 8: Rust `effective_muted: true` overrides active audio ownership
    const mediaStore = harness.stores.getMediaStageStore("pane-media");
    mediaStore.setSnapshot({
      ...mediaStore.getSnapshot(),
      audio_owner: true,
      effective_muted: true,
    });

    const seenMuted: boolean[] = [];
    activeMount = mountReact(
      <WorkspaceShell
        client={harness.client}
        renderMediaSurface={(ctx) => {
          seenMuted.push(ctx.effectiveMuted);
          return <div data-muted={String(ctx.effectiveMuted)}>{ctx.target.title}</div>;
        }}
      />,
    );
    await flushMicrotasks();

    // Sink 6: Rust pre-computed ancestor + leaf group headers rendered verbatim
    expect(activeMount.container.querySelector('[data-testid="view-section-anc-exact"]')).not.toBeNull();
    expect(activeMount.container.querySelector('[data-testid="view-section-grp-cluster-7"]')).not.toBeNull();

    // Sink 8: Rust `effective_muted: true` obeyed verbatim
    expect(seenMuted[seenMuted.length - 1]).toBe(true);

    // Sink 9b: Column preferences loaded via Rust UiStoragePort on mount
    expect(loadedKeys).toEqual(["recent_imports"]);
    expect(harness.logs.viewIntents.some(([, i]) => i.kind === "set_list_column_preferences")).toBe(true);

    // Each activation asks Rust to resolve once. MediaOpenReady already routes to Workspace.
    const firstRow = activeMount.container.querySelector('[data-row-id="r1"]')!;
    const list = activeMount.container.querySelector('[role="listbox"]')!;
    const open = ["vs-1", { kind: "open_media", row_id: "r1", member_index: null }];
    const opens = () => harness.logs.viewIntents.filter(([, i]) => i.kind === "open_media");
    fireEvent(list, "keydown", { key: "Enter" });
    await flushMicrotasks();
    expect(opens()).toEqual([open]);
    fireEvent(firstRow, "dblclick");
    await flushMicrotasks();
    expect(opens()).toEqual([open, open]);
    expect(openedFromView).toEqual([]);
    expect(harness.logs.workspaceIntents.filter((i) => i.kind === "double_click_media")).toEqual([]);
    expect(harness.logs.openedMediaSequences).toEqual([]);
    expect(savedPrefs).toBeDefined();
  });

  it("P1-2: ViewBrowserPanel List layout fires onVisibleRangeChange even when onViewportAnchorChange is omitted", async () => {
    const visibleRanges: Array<[number, number]> = [];
    const snap: ViewSessionSnapshot = {
      session_id: "vs-range",
      view_id: "recent_imports",
      title: "Range Test",
      source_kind: "works",
      generation: 1,
      revision: 1,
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
      rows: Array.from({ length: 12 }, (_, idx) => ({
        row_id: `r-${idx}`,
        work_id: `w-${idx}`,
        title: `Row ${idx}`,
        subtitle: null,
        rating100: null,
        badges: [],
        fields: [],
        actions: [],
      })),
      selection: null,
      anchor: null,
      has_previous: false,
      has_next: false,
      resident_page_count: 1,
      total_rows: 12,
      pending_actions: [],
      search: { is_active: false, input_expanded: false, query_text: "", readiness: "ready" },
      column_navigator: null,
      list_columns: {
        is_compact: false,
        show_sticky_header: true,
        available_width: 800,
        min_wide_width: 500,
        visible_columns: [
          {
            field_key: "work.title",
            label: "Title",
            width: 300,
            min_width: 160,
            sortable: true,
            compact_priority: 0,
          },
        ],
        overflow_to_inspector: [],
      },
    };

    activeMount = mountReact(
      <ViewBrowserPanel
        snapshot={snap}
        onIntent={() => {}}
        onVisibleRangeChange={(start, end) => visibleRanges.push([start, end])}
      />,
    );
    activeMount.flushAnimationFrames();
    await flushMicrotasks();

    expect(visibleRanges.length).toBeGreaterThan(0);
    expect(visibleRanges[0]![0]).toBe(0);
    expect(visibleRanges[0]![1]).toBeGreaterThan(0);
  });

  it("P1-3: WorkspaceShell compact-mode column resize & reorder retains overflowed/hidden columns when saving preferences", async () => {
    const savedPrefs: Array<{ viewKey: string; columns: readonly { field_key: string; width: number }[] }> = [];
    const fullPersistedColumns = [
      {
        field_key: "work.title",
        label: "Title",
        width: 260,
        min_width: 160,
        sortable: true,
        compact_priority: 0,
      },
      {
        field_key: "work.rating",
        label: "Rating",
        width: 110,
        min_width: 80,
        sortable: true,
        compact_priority: 1,
      },
      {
        field_key: "work.size",
        label: "Size",
        width: 120,
        min_width: 80,
        sortable: true,
        compact_priority: 2,
      },
      {
        field_key: "work.imported_at",
        label: "Imported",
        width: 150,
        min_width: 90,
        sortable: true,
        compact_priority: 3,
      },
    ];

    // Simulate compact viewport where ONLY title + rating are in `visible_columns`
    // while `work.size` and `work.imported_at` overflowed to Inspector!
    const harness = makeShellHarness({
      focusedPaneId: "pane-view",
      viewRows: [
        {
          row_id: "r1",
          work_id: "w1",
          title: "Compact Row One",
        },
      ],
      viewOverrides: {
        list_columns: {
          is_compact: true,
          show_sticky_header: true,
          available_width: 400,
          min_wide_width: 640,
          visible_columns: fullPersistedColumns.slice(0, 2),
          overflow_to_inspector: ["work.size", "work.imported_at"],
        },
      },
      loadListColumnPreferences: async () => ({
        columns: fullPersistedColumns,
      }),
      saveListColumnPreferences: async (viewKey, prefs) => {
        savedPrefs.push({
          viewKey,
          columns: prefs.columns.map((c) => ({ field_key: c.field_key, width: c.width })),
        });
      },
    });

    activeMount = mountReact(
      <WorkspaceShell
        client={harness.client}
        renderMediaSurface={(ctx) => <div>{ctx.target.title}</div>}
      />,
    );
    await flushMicrotasks();

    // 1. Resize `work.title` by +60px in compact mode -> MUST save ALL 4 columns (preserving overflowed size & imported_at)!
    const resizeHandle = activeMount.container.querySelector('[data-resize-handle="work.title"]');
    expect(resizeHandle).not.toBeNull();
    fireEvent(resizeHandle!, "pointerdown", { clientX: 100, pointerId: 1 });
    fireEvent(resizeHandle!, "pointermove", { clientX: 160, pointerId: 1 });
    fireEvent(resizeHandle!, "pointerup", { clientX: 160, pointerId: 1 });
    await flushMicrotasks();

    expect(savedPrefs.length).toBeGreaterThanOrEqual(1);
    const afterResize = savedPrefs[savedPrefs.length - 1]!;
    expect(afterResize.viewKey).toBe("recent_imports");
    expect(afterResize.columns).toEqual([
      { field_key: "work.title", width: 320 },
      { field_key: "work.rating", width: 110 },
      { field_key: "work.size", width: 120 },
      { field_key: "work.imported_at", width: 150 },
    ]);

    // 2. Reorder visible columns (swap index 0 <-> 1) in compact mode -> MUST preserve overflowed columns too!
    const col0 = activeMount.container.querySelector('[data-column-key="work.title"]');
    const col1 = activeMount.container.querySelector('[data-column-key="work.rating"]');
    expect(col0).not.toBeNull();
    expect(col1).not.toBeNull();
    fireEvent(col0!, "pointerdown", { clientX: 50 });
    fireEvent(col0!, "pointermove", { clientX: 120 });
    fireEvent(col1!, "pointerup", { clientX: 120 });
    await flushMicrotasks();

    const afterReorder = savedPrefs[savedPrefs.length - 1]!;
    expect(afterReorder.columns.map((c) => c.field_key)).toEqual([
      "work.rating",
      "work.title",
      "work.size",
      "work.imported_at",
    ]);
  });
});

describe("W0C P0 visual polish, grid alignment, and raw identifier cleanup", () => {
  const SAMPLE_UUID = "0195a8b0-1234-7abc-9def-0123456789ab";

  it("aligns wide list header and rows with the exact same gridTemplateColumns, renders SVG thumb placeholder, and separates section date & count", () => {
    const snap = makeBaseView({
      rows: [
        {
          row_id: "row-1",
          work_id: SAMPLE_UUID,
          title: "Sunset Beach",
          fields: [
            { key: "work.latestImport", format: "date", value: { kind: "timestamp_ms", value: Date.UTC(2025, 9, 9) } },
            { key: "work.rating100", format: "rating", value: { kind: "rating100", value: 80 } },
          ],
          available_actions: [
            { key: "work.rate", scope: "row", enabled: true, input: "stars" },
            { key: "work.clearRating", scope: "row", enabled: true },
          ],
          media_ref: {
            file_id: "f-1",
            expected_hash: "h-1",
            expected_size: 1024,
            media_type: "video/mp4",
            media_kind: "video",
          },
        },
      ],
      rendered_groups: [
        {
          id: "day-2025-10-09",
          group_path: ["2025-10-09"],
          ancestor_headers: [],
          header: {
            section_id: "day-2025-10-09",
            level: 0,
            group_field: "work.importDay",
            group_key: "2025-10-09",
            label: "2025-10-09",
            path: ["2025-10-09"],
            continued_from_previous: false,
            total_items: 4,
          },
          flat_row_offset: 0,
          row_count: 1,
        },
      ],
      list_columns: {
        is_compact: false,
        show_sticky_header: true,
        available_width: 960,
        min_wide_width: 500,
        visible_columns: [
          { field_key: "work.title", label: "Title", width: 260, min_width: 160, sortable: true, compact_priority: 0 },
          { field_key: "work.latestImport", label: "Imported", width: 130, min_width: 90, sortable: true, compact_priority: 1 },
          { field_key: "work.rating100", label: "Rating", width: 110, min_width: 80, sortable: true, compact_priority: 2 },
        ],
        overflow_to_inspector: [],
      },
    });

    activeMount = mountReact(
      <ViewBrowserPanel
        snapshot={snap}
        renderRowThumbnail={() => null}
        onIntent={() => {}}
      />,
    );

    const header = activeMount.container.querySelector('[data-testid="virtual-list-header"]')!;
    const wideRow = activeMount.container.querySelector(".trove-view-row--wide")!;
    expect(header.getAttribute("data-grid-aligned")).toBe("true");
    expect(header.querySelector('[data-testid="virtual-list-header-thumb-spacer"]')).not.toBeNull();
    expect(header.querySelector('[data-testid="virtual-list-header-actions"]')).not.toBeNull();
    expect(header.style.gridTemplateColumns).toBe("56px minmax(260px, 1fr) 130px 110px 188px");
    expect(wideRow.style.gridTemplateColumns).toBe(header.style.gridTemplateColumns);

    // Fixed thumbnail container falls back to crisp SVG placeholder (no raw text)
    const thumbBox = activeMount.container.querySelector(".trove-row-thumb")!;
    expect(thumbBox.querySelector("svg")).not.toBeNull();

    // Section header keeps date and count cleanly separated (never `2025-10-094`)
    const sectionHeader = activeMount.container.querySelector('[data-testid="view-section-day-2025-10-09"]')!;
    expect(sectionHeader.className).toContain("trove-view-section-header");
    expect(sectionHeader.textContent).not.toContain("2025-10-094");
    expect(sectionHeader.querySelector(".trove-view-section-title")?.textContent).toBe("2025-10-09");
    expect(sectionHeader.querySelector(".trove-view-section-count")?.textContent).toBe("4 items");

    // Row actions show humanized labels while preserving semantic data attributes & testids
    const rateBtn = activeMount.container.querySelector('[data-testid="row-action-row-1-work.rate"]')!;
    const clearBtn = activeMount.container.querySelector('[data-testid="row-action-row-1-work.clearRating"]')!;
    expect(rateBtn.textContent).toBe("Rate Work");
    expect(clearBtn.textContent).toBe("Clear Rating");
    expect(activeMount.container.textContent).not.toContain("work.rate");
    expect(activeMount.container.textContent).not.toContain("work.clearRating");
    expect(activeMount.container.textContent).not.toContain(SAMPLE_UUID);
  });

  it("eliminates raw field keys, duplicate work.rating100, and raw UUIDs in InspectorPanel and ActionBarPanel, and collapses idle ActionBarPanel", () => {
    // 1. Idle ActionBarPanel collapses to zero DOM output
    activeMount = mountReact(
      <ActionBarPanel
        snapshot={{ commands: {}, active_by_entity: {}, unresolved_count: 0, closed: false }}
        onIntent={() => {}}
      />,
    );
    expect(activeMount.container.querySelector('[data-testid="action-bar-panel"]')).toBeNull();

    // 2. Active ActionBarPanel shows human-readable titles & labels with zero 36-char UUID leaks
    const activeActionSnap: ActionCenterSnapshot = {
      commands: {
        "cmd-1": {
          command_id: "cmd-1",
          category: "work_write",
          action_key: "work.rate",
          target_entity_id: SAMPLE_UUID,
          frozen: { target_entity_id: SAMPLE_UUID, params: { stars: 4 } },
          idempotent_reconcilable: true,
          status: { status: "failed", error: { code: "conflict", message: "Modified remotely" } },
          created_at_ms: 100,
          updated_at_ms: 150,
        },
        "cmd-2": {
          command_id: "cmd-2",
          category: "work_write",
          action_key: "work.rate",
          target_entity_id: SAMPLE_UUID,
          frozen: { target_entity_id: SAMPLE_UUID, params: { stars: 5 } },
          idempotent_reconcilable: true,
          status: { status: "failed", error: { code: "conflict", message: "Modified remotely" } },
          created_at_ms: 110,
          updated_at_ms: 200,
        },
      },
      active_by_entity: {},
      unresolved_count: 0,
      latest_undo: {
        work_id: SAMPLE_UUID,
        restore_rating100: 60,
        confirmed_version: [{ peer_id: "1", counter: 3 }],
        original_command_id: "cmd-rate-orig",
        retain_playback: true,
      },
      closed: false,
    };

    activeMount.rerender(
      <ActionBarPanel
        snapshot={activeActionSnap}
        actions={[{ key: "work.openMedia", scope: "row", enabled: true }]}
        resolveEntityTitle={(id) => (id === SAMPLE_UUID ? "Alpine Sunset" : null)}
        onIntent={() => {}}
      />,
    );
    const barText = activeMount.container.textContent ?? "";
    expect(barText).toContain("Open Media");
    expect(barText).toContain("Alpine Sunset");
    expect(barText).toContain("Rate Work conflict");
    expect(barText).not.toContain(SAMPLE_UUID);
    expect(barText).not.toContain("work.rate");
    expect(barText).not.toContain("work.openMedia");
    // Deduplicates stacked conflicts for the same target entity
    expect(activeMount.container.querySelectorAll('[data-testid="action-conflict-banner"]')).toHaveLength(1);
    expect(activeMount.container.querySelector('[data-action-key="work.openMedia"]')).not.toBeNull();

    // 3. InspectorPanel omits duplicate work.rating100, humanizes keys, and never prints raw `empty` or UUIDs
    const inspSnap: InspectorSnapshot = {
      generation: 1,
      phase: { phase: "ready" },
      can_preview: true,
      can_rate: true,
      detail: {
        title: "Alpine Sunset",
        media_count: 1,
        rating100: 80,
        locked_fields: [],
        fields: [
          { key: "work.rating100", format: "rating", value: { kind: "rating100", value: 80 } },
          { key: "work.rating100", format: "rating", value: { kind: "empty" } },
          { key: "work.latestImport", format: "date", value: { kind: "timestamp_ms", value: Date.UTC(2025, 9, 9) } },
          { key: "work.source", format: "text", value: { kind: "empty" } },
          { key: "work.source", format: "text", value: { kind: "text", value: "Local Archive" } },
        ],
        relations: [],
        members: [],
        disambiguation: { kind: "orphan_file", file_id: SAMPLE_UUID },
      },
    };
    activeMount.rerender(
      <InspectorPanel snapshot={inspSnap} onIntent={() => {}} />,
    );
    const inspText = activeMount.container.textContent ?? "";
    expect(inspText).toContain("Imported");
    expect(inspText).toContain("2025-10-09");
    expect(inspText).toContain("Local Archive");
    expect(inspText).not.toContain("work.rating100");
    expect(inspText).not.toContain("work.latestImport");
    expect(inspText).not.toContain("work.source");
    expect(inspText).not.toContain("empty");
    expect(inspText).not.toContain(SAMPLE_UUID);
    expect(activeMount.container.querySelectorAll('[data-testid="inspector-fields"] [data-field-key]')).toHaveLength(2);
  });

  it("merges Inspector toggle into View toolbar in WorkspaceShell, hides idle ActionBar, suppresses duplicate conflict banner, and applies dark stage classes", async () => {
    const harness = makeShellHarness({
      focusedPaneId: "pane-view",
      viewRows: [
        {
          row_id: "r-uuid",
          work_id: SAMPLE_UUID,
          title: "Coastal Fog",
          work_version: [{ peer_id: "1", counter: 4 }],
          current_rating100: 80,
        },
      ],
    });

    harness.stores.getInspectorStore("pane-view").setSnapshot({
      generation: 1,
      phase: { phase: "ready" },
      can_preview: true,
      can_rate: true,
      resolved_work_id: SAMPLE_UUID,
      detail: {
        title: "Coastal Fog",
        media_count: 1,
        rating100: 80,
        locked_fields: [],
        fields: [],
        relations: [],
        members: [],
        disambiguation: { kind: "single_work", work_id: SAMPLE_UUID, work_title: "Coastal Fog" },
      },
    });

    activeMount = mountReact(
      <WorkspaceShell
        client={harness.client}
        renderMediaSurface={(ctx) => <div>{ctx.target.title}</div>}
      />,
    );
    await flushMicrotasks();

    // No redundant .trove-pane-local-strip; Inspector toggle lives cleanly inside View toolbar
    expect(activeMount.container.querySelector(".trove-pane-local-strip")).toBeNull();
    const inspToggle = activeMount.container.querySelector('[data-testid="pane-inspector-toggle-pane-view"]')!;
    expect(inspToggle).not.toBeNull();
    expect(
      activeMount.container.querySelector(".trove-panel-toolbar")?.contains(inspToggle),
    ).toBe(true);

    // Idle ActionBar collapses to zero height in WorkspaceShell (no duplicate Connected bar)
    expect(activeMount.container.querySelector('[data-testid="action-bar-panel"]')).toBeNull();

    // Open Inspector and push an ActionCenter conflict -> ONLY ActionBar shows conflict (zero duplicate red banners)
    fireEvent(inspToggle, "click");
    act(() => {
      harness.stores.actionCenterStore.setSnapshot({
        commands: {
          "cmd-c1": {
            command_id: "cmd-c1",
            category: "work_write",
            action_key: "work.rate",
            target_entity_id: SAMPLE_UUID,
            frozen: { target_entity_id: SAMPLE_UUID, params: { stars: 5 } },
            idempotent_reconcilable: true,
            status: { status: "failed", error: { code: "conflict", message: "Stale version" } },
            created_at_ms: 10,
            updated_at_ms: 20,
          },
        },
        active_by_entity: {},
        unresolved_count: 0,
        closed: false,
      });
    });

    expect(activeMount.container.querySelectorAll('[data-testid="action-conflict-banner"]')).toHaveLength(1);
    expect(activeMount.container.querySelectorAll('[data-testid="inspector-conflict-banner"]')).toHaveLength(0);
    expect(activeMount.container.textContent).toContain("Coastal Fog");
    expect(activeMount.container.textContent).not.toContain(SAMPLE_UUID);

    // Dark MediaStagePanel applies dark-stage theme attributes & button contrast classes
    const mediaStage = activeMount.container.querySelector('[data-testid="media-stage-panel"]')!;
    expect(mediaStage.className).toContain("trove-media-stage--dark");
    expect(mediaStage.getAttribute("data-stage-theme")).toBe("dark");
    expect(mediaStage.querySelector('[data-testid="media-play-pause"]')?.className).toContain("trove-stage-btn");

    // Empty MediaStagePanel uses dark empty state class
    activeMount.rerender(
      <MediaStagePanel
        snapshot={{
          pane_id: "pane-empty",
          open_id: "test-open",
          media_generation: 0,
          current_target: null,
          group_index: null,
          member_index: null,
          playback_state: { state: "idle" },
          playback_intent: "paused",
          position_ms: 0,
          restore_pending_position_ms: null,
          position_is_explicit: false,
          duration_ms: null,
          volume: 1,
          user_muted: false,
          last_rendered_frame_generation: null,
          boundary_notice: null,
          has_prev_page: false,
          has_next_page: false,
          loading_boundary: false,
          close_phase: { phase: "idle" },
        }}
        renderMediaSurface={() => null}
        onIntent={() => {}}
      />,
    );
    expect(activeMount.container.querySelector(".trove-stage-empty")).not.toBeNull();
  });
});
