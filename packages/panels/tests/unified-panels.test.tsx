import { afterEach, describe, expect, it } from "bun:test";
import { createMemoryStoreAdapter } from "@trove/components";
import type { ComputedLayout, LayoutRect, WritableStoreAdapter } from "@trove/components";
import {
  ActionBarPanel,
  BatchSummaryCard,
  generateUuidV7,
  InspectorPanel,
  MediaStagePanel,
  RoutesPanel,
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
  ItemVersion,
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
  ViewportAnchorState,
  ViewThisBatchState,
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

const UUID_V7_REGEX =
  /^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/;

function makeBatch(overrides: Partial<ViewThisBatchState> = {}): ViewThisBatchState {
  return {
    run_command_id: "run-batch-42",
    coverage: "complete",
    status: "ready",
    processed_count: 25,
    added_projected_files: 6,
    updated_projected_files: 1,
    unchanged_count: 3,
    confirmed_skip_count: 10,
    skipped_count: 2,
    failed_count: 1,
    quarantined_count: 2,
    directory_count: 0,
    total_targets: 25,
    imported_file_total: 7,
    imported_work_total: 3,
    has_authoritative_summary: true,
    imported_file_ids: ["f1", "f2", "f3", "f4", "f5", "f6", "f7"],
    imported_work_ids: ["w1", "w2", "w3"],
    missing_mapping_targets: [],
    unowned_file_ids: [],
    sync_lag_file_ids: [],
    has_more: false,
    ...overrides,
  };
}

function makeViewSnap(overrides: Partial<ViewSessionSnapshot> = {}): ViewSessionSnapshot {
  return {
    session_id: "vs-1",
    view_id: "recent_imports",
    title: "Recent Imports",
    source_kind: "works",
    generation: 1,
    revision: 1,
    definition_version: [{ peer_id: "1", counter: 3 }],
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
        title: "Work One",
        subtitle: "provider-secret-label",
        fields: [
          { key: "work.rating100", format: "rating", value: { kind: "rating100", value: 80 } },
          { key: "work.source", format: "badge", value: { kind: "text", value: "provider-secret-label" } },
        ],
        available_actions: [
          { key: "work.rate", scope: "row", enabled: true },
          { key: "item.open", scope: "row", enabled: true },
        ],
        highlighted_member_ids: ["file-new-1"],
        current_rating100: 80,
        work_version: [{ peer_id: "1", counter: 2 }],
      },
      {
        row_id: "row-2",
        work_id: "work-2",
        title: "Work Two",
        subtitle: "provider-b",
        fields: [
          { key: "work.rating100", format: "rating", value: { kind: "empty" } },
          { key: "work.source", format: "badge", value: { kind: "text", value: "provider-b" } },
        ],
        available_actions: [{ key: "work.rate", scope: "row", enabled: true }],
      },
    ],
    selection: "row-1",
    has_previous: false,
    has_next: true,
    resident_page_count: 1,
    total_rows: 20,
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
        {
          field_key: "work.rating100",
          label: "Rating",
          width: 100,
          min_width: 80,
          sortable: true,
          compact_priority: 1,
        },
      ],
      overflow_to_inspector: ["work.source"],
    },
    ...overrides,
  };
}

function makeMediaStageSnap(overrides: Partial<MediaStageSnapshot> = {}): MediaStageSnapshot {
  return {
    pane_id: "pane-media-1",
    open_id: "test-open",
    media_generation: 5,
    current_target: {
      session_id: "vs-1",
      query_generation: 1,
      row_id: "row-media-2",
      title: "Ocean Horizon.mp4",
      work_id: "work-player-99",
      artifact_id: "art-99",
      binding_id: "bind-99",
      file_id: "file-99",
      expected_hash: "abc123",
      expected_size: 4096,
      media_kind: "video",
    },
    group_index: 1,
    member_index: 0,
    group_count: 10,
    member_count: 3,
    playback_state: { state: "paused" },
    playback_intent: "paused",
    position_ms: 12000,
    restore_pending_position_ms: null,
    position_is_explicit: false,
    duration_ms: 120000,
    volume: 1.0,
    user_muted: false,
    last_rendered_frame_generation: 5,
    boundary_notice: null,
    has_prev_page: false,
    has_next_page: true,
    loading_boundary: false,
    close_phase: { phase: "idle" },
    active_audio: true,
    player_pinned: false,
    ...overrides,
  };
}

function makeSubscriptionsSnap(
  overrides: Partial<SubscriptionOpsSnapshot> = {},
): SubscriptionOpsSnapshot {
  return {
    node_id: "node-nas-1",
    workspace_id: "ws-main",
    groups: [
      {
        provider_id: "provider.alpha",
        label: "Alpha Feed",
        plugin_available: true,
        authorized: true,
        total_subscription_count: 2,
        supports_paid_sync: true,
        provider_route_override: null,
        route_ready: true,
        accounts: [
          {
            account_id: "acc-alpha-1",
            provider: "provider.alpha",
            label: "Alpha Main Account",
            enabled: true,
            credential_ready: true,
          },
        ],
        entries: [
          {
            subscription_id: "sub-1",
            revision: "4",
            draft: {
              kind: "public_identity",
              title: "Creator One",
              external_id: { namespace: "provider.alpha", value: "creator-1" },
              source_provider: "provider.alpha",
              config: {
                enabled: true,
                interval_secs: 3600,
                execution_node_id: "node-nas-1",
                account_ref: "acc-alpha-1",
              },
            },
            next_run_at_ms: 1_760_000_000_000,
            blocked_reason: null,
            effective_route: {
              source: "subscription_config",
              choice: { kind: "node", node_id: "rn-tokyo" },
              ready: true,
            },
            active_run_command_id: null,
            active_route_choice: null,
            live_progress: null,
            run_now: {
              status: "deferred",
              request_id: "req-dup-2",
              reason: "rate_limit",
              pending_wakeup: true,
              pending_request_id: "req-orig-1",
            },
            can_withdraw_pending: true,
            can_cancel_active_job: false,
            last_settled_run: {
              command_id: "run-settled-1",
              started_at_ms: 1_759_990_000_000,
              finished_at_ms: 1_759_990_060_000,
              state: "succeeded",
              published: 8,
              failed: 1,
              skipped: 4,
              projection_quarantined: 2,
              discovery_quarantined_skips: 5,
            },
            settled_quarantine_count: 11,
            settlement_reconciliation_pending_run_id: "run-settled-2",
            settlement_reconciliation_lagging: true,
          },
        ],
        next_cursor: "cur-2",
        has_more: true,
        loading_page: false,
      },
    ],
    paid_sync_preview: null,
    last_paid_sync_receipt: null,
    in_flight_paid_sync_applies: [],
    loading_groups: false,
    closed: false,
    ...overrides,
  };
}

function makeRoutesSnap(overrides: Partial<RouteOpsSnapshot> = {}): RouteOpsSnapshot {
  return {
    node_id: "node-nas-1",
    catalog: {
      generation: 7,
      direct_enabled: false,
      active_leases: 2,
      queued_leases: 0,
      closed: false,
      candidate_pending: false,
      subscriptions: [
        {
          subscription_id: "feed-main",
          masked_label: "subscription:feed-main (url hidden)",
          node_count: 2,
          refresh_pending: false,
          enabled: true,
          last_refreshed_at_ms: 1_760_000_000_000,
        },
      ],
      nodes: [
        {
          id: "rn-tokyo",
          name: "Tokyo Relay",
          enabled: true,
          available: true,
          subscription_id: "feed-main",
          latency_ms: 42,
          latency_measured_node_id: "node-nas-1",
          latency_measured_at_ms: 1_760_000_100_000,
        },
        {
          id: "rn-osaka",
          name: "Osaka Backup",
          enabled: true,
          available: true,
          subscription_id: "feed-main",
          latency_ms: 68,
          latency_measured_node_id: "node-nas-1",
          latency_measured_at_ms: 1_760_000_100_000,
        },
      ],
      pools: [
        {
          id: "pool-jp",
          node_ids: ["rn-tokyo", "rn-osaka"],
          selected_node: "rn-tokyo",
        },
      ],
    },
    provider_overrides: {
      "provider.alpha": { kind: "pool", pool_id: "pool-jp" },
    },
    frozen_active_routes: {
      "run-active-77": { kind: "node", node_id: "rn-tokyo" },
    },
    refreshing_subscriptions: [],
    loading: false,
    closed: false,
    ...overrides,
  };
}

// ---------------------------------------------------------------------------
// 1. BatchSummaryCard
// ---------------------------------------------------------------------------
describe("BatchSummaryCard", () => {
  it("renders distinct File vs Work counts, contextual banners, and capability-gated buttons", () => {
    let rechecked = 0;
    let closed = 0;
    const opened: Array<[readonly string[], readonly string[]]> = [];

    activeMount = mountReact(
      <BatchSummaryCard
        batch={makeBatch({ status: "ready" })}
        onClose={() => {
          closed += 1;
        }}
        onRecheck={() => {
          rechecked += 1;
        }}
        onOpenBatchWorks={(workIds, fileIds) => opened.push([workIds, fileIds])}
      />,
    );

    expect(activeMount.container.querySelector('[data-testid="batch-files-count"]')?.textContent).toContain("7");
    expect(activeMount.container.querySelector('[data-testid="batch-works-count"]')?.textContent).toContain("3");
    expect(activeMount.container.querySelector('[data-testid="batch-processed-count"]')?.textContent).toContain("25");
    expect(activeMount.container.querySelector('[data-testid="batch-confirmed-skips-count"]')?.textContent).toContain("10");
    expect(activeMount.container.querySelector('[data-testid="batch-quarantined-count"]')?.textContent).toContain("2");
    expect(activeMount.container.querySelector('[data-testid="batch-failed-count"]')?.textContent).toContain("1");
    expect(activeMount.container.querySelector('[data-testid="batch-unchanged-count"]')?.textContent).toContain("3");

    fireEvent(activeMount.container.querySelector('[data-testid="batch-open-works-button"]')!, "click");
    expect(opened).toEqual([
      [
        ["w1", "w2", "w3"],
        ["f1", "f2", "f3", "f4", "f5", "f6", "f7"],
      ],
    ]);

    // Capability-gated Open button when library read/open is disabled
    activeMount.rerender(
      <BatchSummaryCard
        batch={makeBatch({ status: "ready" })}
        canOpenBatchWorks={false}
        openBatchDisabledReason="Open library view unavailable in popup"
        onClose={() => {
          closed += 1;
        }}
        onOpenBatchWorks={(workIds, fileIds) => opened.push([workIds, fileIds])}
      />,
    );
    const gatedOpen = activeMount.container.querySelector(
      '[data-testid="batch-open-works-button"]',
    ) as HTMLButtonElement;
    expect(gatedOpen.disabled).toBe(true);
    expect(gatedOpen.getAttribute("data-disabled-reason")).toBe(
      "Open library view unavailable in popup",
    );

    // SyncLag status with capability-gated Recheck
    activeMount.rerender(
      <BatchSummaryCard
        batch={makeBatch({ status: "sync_lag", sync_lag_file_ids: ["f6", "f7"] })}
        canRecheck
        onClose={() => {
          closed += 1;
        }}
        onRecheck={() => {
          rechecked += 1;
        }}
      />,
    );
    expect(activeMount.container.querySelector('[data-testid="batch-sync-lag-notice"]')?.textContent).toContain(
      "SyncLag: 2 imported file(s)",
    );
    fireEvent(activeMount.container.querySelector('[data-testid="batch-recheck-sync-button"]')!, "click");
    expect(rechecked).toBe(1);

    fireEvent(activeMount.container.querySelector('[data-testid="batch-close-button"]')!, "click");
    expect(closed).toBe(1);
  });
});

// ---------------------------------------------------------------------------
// 2. Upgraded ViewBrowserPanel
// ---------------------------------------------------------------------------
describe("Upgraded ViewBrowserPanel", () => {
  it("renders virtualized 2-level sections, hides excluded work.source in wide+compact rows, renders row actions, and handles multi-layer random rules + OCC conflict", () => {
    const intents: ViewIntent[] = [];
    const triggeredActions: Array<[string, string, unknown]> = [];
    const reRandomized: Array<[string, ItemVersion | null]> = [];
    let reloadedDef = 0;

    const snap = makeViewSnap({
      capabilities: {
        can_search: true,
        can_rate: true,
        can_edit_view: true,
        can_rerandomize: true,
        supported_layouts: ["list", "gallery", "column"],
      },
      sections: [
        {
          section_id: "band-high",
          level: 0,
          group_field: "similarity",
          group_key: "high",
          label: "High Similarity",
          path: ["high"],
          continued_from_previous: false,
          total_items: 2,
        },
        {
          section_id: "cluster-1",
          level: 1,
          group_field: "cluster",
          group_key: "c1",
          label: "Cluster #1",
          path: ["high", "c1"],
          continued_from_previous: false,
          total_items: 2,
        },
      ],
      rows: [
        {
          ...makeViewSnap().rows[0]!,
          group_path: ["high", "c1"],
        },
        {
          ...makeViewSnap().rows[1]!,
          group_path: ["high", "c1"],
        },
      ],
      random_order_rules: [
        {
          rule_key: "scope::seed:aaaa1111",
          order_index: 0,
          scope: [],
          seed_fingerprint: "aaaa111122223333",
        },
        {
          rule_key: "scope:similarity/savingsBand:seed:bbbb4444",
          order_index: 2,
          scope: ["similarity", "savingsBand"],
          seed_fingerprint: "bbbb444455556666",
        },
      ],
    });

    activeMount = mountReact(
      <ViewBrowserPanel
        snapshot={snap}
        conflictMessage="View was updated remotely by another peer"
        onReloadDefinition={() => {
          reloadedDef += 1;
        }}
        onIntent={(i) => intents.push(i)}
        onRunRowAction={(row, action, payload) =>
          triggeredActions.push([row.row_id, action.key, payload])
        }
        onReRandomizeRule={(ruleKey, ver) => reRandomized.push([ruleKey, ver])}
      />,
    );

    // VirtualizedList mounted with 2-level sections
    expect(activeMount.container.querySelector('[data-testid="virtualized-list"]')).not.toBeNull();
    expect(
      activeMount.container.querySelector('[data-testid="view-section-band-high"]')?.getAttribute(
        "data-section-level",
      ),
    ).toBe("0");
    expect(
      activeMount.container.querySelector('[data-testid="view-section-cluster-1"]')?.getAttribute(
        "data-section-level",
      ),
    ).toBe("1");

    // Excluded `work.source` MUST NOT appear in wide row fields OR subtitle!
    expect(activeMount.container.textContent).not.toContain("provider-secret-label");
    expect(activeMount.container.querySelector('[data-field-key="work.source"]')).toBeNull();
    expect(activeMount.container.querySelector('[data-field-key="work.rating100"]')).not.toBeNull();

    // Row action `work.rate` opens star picker and submits exact Rust WorkRatingInput payload
    const rowActionBtn = activeMount.container.querySelector(
      '[data-testid="row-action-row-1-work.rate"]',
    ) as HTMLButtonElement;
    expect(rowActionBtn).not.toBeNull();
    expect(rowActionBtn.disabled).toBe(false);
    fireEvent(rowActionBtn, "click");
    expect(
      activeMount.container.querySelector('[data-testid="row-action-stars-row-1-work.rate"]'),
    ).not.toBeNull();
    fireEvent(
      activeMount.container.querySelector('[data-testid="row-action-star-row-1-4"]')!,
      "click",
    );
    expect(triggeredActions).toEqual([["row-1", "work.rate", { kind: "stars", stars: 4 }]]);

    // Multi-layer random rules opens menu and targets explicit rule_key + definition_version
    fireEvent(
      activeMount.container.querySelector('[data-testid="view-rerandomize-button"]')!,
      "click",
    );
    expect(activeMount.container.querySelector('[data-testid="rerandomize-rule-menu"]')).not.toBeNull();
    fireEvent(
      activeMount.container.querySelector(
        '[data-testid="rerandomize-rule-scope:similarity/savingsBand:seed:bbbb4444"]',
      )!,
      "click",
    );
    expect(reRandomized).toEqual([
      ["scope:similarity/savingsBand:seed:bbbb4444", [{ peer_id: "1", counter: 3 }]],
    ]);

    // OCC conflict reload banner
    expect(activeMount.container.querySelector('[data-testid="view-conflict-banner"]')).not.toBeNull();
    fireEvent(
      activeMount.container.querySelector('[data-testid="view-conflict-reload-button"]')!,
      "click",
    );
    expect(reloadedDef).toBe(1);

    // Compact mode + read-only ceiling: still hides work.source and disables write row actions!
    activeMount.rerender(
      <ViewBrowserPanel
        snapshot={{
          ...snap,
          read_only_ceiling: true,
          list_columns: { ...snap.list_columns, is_compact: true, show_sticky_header: false },
          random_order_rules: [snap.random_order_rules![0]!],
        }}
        onIntent={(i) => intents.push(i)}
        onRunRowAction={(row, action, payload) =>
          triggeredActions.push([row.row_id, action.key, payload])
        }
        onReRandomizeRule={(ruleKey, ver) => reRandomized.push([ruleKey, ver])}
      />,
    );
    expect(activeMount.container.textContent).not.toContain("provider-secret-label");
    const roRateBtn = activeMount.container.querySelector(
      '[data-testid="row-action-row-1-work.rate"]',
    ) as HTMLButtonElement;
    expect(roRateBtn.disabled).toBe(true);
    // Read-nav action stays enabled under read-only ceiling!
    const roOpenBtn = activeMount.container.querySelector(
      '[data-testid="row-action-row-1-item.open"]',
    ) as HTMLButtonElement;
    expect(roOpenBtn.disabled).toBe(false);
  });

  it("supports Gallery VirtualizedGrid zoom slider and Column bidirectional paging + search projection", () => {
    const intents: ViewIntent[] = [];
    const tileWidths: number[] = [];

    // 1. Gallery mode with zoom slider
    activeMount = mountReact(
      <ViewBrowserPanel
        snapshot={makeViewSnap({ layout: "gallery" })}
        galleryTileWidth={180}
        onGalleryTileWidthChange={(w) => tileWidths.push(w)}
        onIntent={(i) => intents.push(i)}
      />,
    );
    expect(activeMount.container.querySelector('[data-testid="virtualized-grid"]')).not.toBeNull();
    const zoomSlider = activeMount.container.querySelector(
      '[data-testid="gallery-zoom-slider"]',
    ) as HTMLInputElement;
    setControlValue(zoomSlider, "244");
    expect(tileWidths).toEqual([244]);

    // 2. Column mode with BOTH prev and next pagination buttons
    activeMount.rerender(
      <ViewBrowserPanel
        snapshot={makeViewSnap({
          layout: "column",
          column_navigator: {
            breadcrumb_collapsed_ancestors: ["Root"],
            visible_column_indices: [0],
            columns: [
              {
                column_index: 0,
                title: "Deep Folder",
                path: ["Root", "Deep Folder"],
                generation: 2,
                rows: [
                  { row_id: "col-r1", title: "Entry 1", binding: { is_directory: true } },
                  { row_id: "col-r2", title: "Entry 2" },
                ],
                selection: "col-r1",
                has_more: true,
                has_prev: true,
                window_start_index: 1,
                resident_page_count: 3,
                loading: false,
              },
            ],
          },
        })}
        onIntent={(i) => intents.push(i)}
      />,
    );
    fireEvent(activeMount.container.querySelector('[data-testid="column-page-prev-0"]')!, "click");
    fireEvent(activeMount.container.querySelector('[data-testid="column-page-next-0"]')!, "click");
    expect(intents).toContainEqual({ kind: "column_request_prev_page", column_index: 0 });
    expect(intents).toContainEqual({ kind: "column_request_page", column_index: 0 });

    // 3. Column active search projection + Esc restore button
    intents.length = 0;
    activeMount.rerender(
      <ViewBrowserPanel
        snapshot={makeViewSnap({
          layout: "column",
          column_navigator: null,
          search: {
            is_active: true,
            input_expanded: false,
            query_text: "sunset",
            readiness: "ready",
            restore_context: {
              path: ["Root", "Deep Folder"],
              query_override: null,
              selection: "col-r1",
              anchor: null,
              layout: "column",
            },
          },
        })}
        onIntent={(i) => intents.push(i)}
      />,
    );
    expect(
      activeMount.container.querySelector('[data-testid="column-search-projection"]')?.textContent,
    ).toContain("Root / Deep Folder");
    fireEvent(
      activeMount.container.querySelector('[data-testid="column-search-exit-button"]')!,
      "click",
    );
    expect(intents).toContainEqual({ kind: "exit_search" });
  });
});

// ---------------------------------------------------------------------------
// 3. Upgraded ActionBarPanel, InspectorPanel & ViewEditorPanel
// ---------------------------------------------------------------------------
describe("Upgraded ActionBarPanel, InspectorPanel, and ViewEditorPanel", () => {
  it("disables Undo while in-flight, highlights batch members in Inspector, and reconciles pending Save-As", () => {
    const pendingUndoActionCenter: ActionCenterSnapshot = {
      commands: {
        "cmd-undo-1": {
          command_id: "cmd-undo-1",
          category: "work_write",
          action_key: "work.undoRating",
          target_entity_id: "work-1",
          frozen: { target_entity_id: "work-1", params: {} },
          idempotent_reconcilable: true,
          undo_of_command_id: "cmd-rate-1",
          status: { status: "pending" },
          created_at_ms: 100,
          updated_at_ms: 100,
        },
      },
      active_by_entity: { "work-1": "cmd-undo-1" },
      unresolved_count: 1,
      latest_undo: {
        work_id: "work-1",
        restore_rating100: 60,
        confirmed_version: [{ peer_id: "1", counter: 5 }],
        original_command_id: "cmd-rate-1",
        retain_playback: true,
      },
      closed: false,
    };

    const actionIntents: ActionIntent[] = [];
    activeMount = mountReact(
      <ActionBarPanel
        snapshot={pendingUndoActionCenter}
        onIntent={(i) => actionIntents.push(i)}
      />,
    );
    const barUndoBtn = activeMount.container.querySelector(
      '[data-testid="rating-undo-button"]',
    ) as HTMLButtonElement;
    expect(barUndoBtn.disabled).toBe(true);
    expect(barUndoBtn.textContent).toBe("Undoing…");

    // InspectorPanel also disables Undo while in-flight, highlights batch members, and shows OCC conflict reload
    let inspectorReloaded = 0;
    const inspectorSnap: InspectorSnapshot = {
      generation: 1,
      phase: { phase: "ready" },
      can_preview: true,
      can_rate: true,
      detail: {
        title: "Work One",
        media_count: 2,
        rating100: 80,
        locked_fields: [],
        fields: [],
        relations: [],
        members: [
          {
            artifact_id: "art-1",
            binding_id: "bind-old",
            file_id: "file-old",
            title: "Existing Clip.mp4",
            media_kind: "video",
            expected_hash: "h1",
            expected_size: 100,
          },
          {
            artifact_id: "art-2",
            binding_id: "bind-new",
            file_id: "file-new-1",
            title: "Newly Added.jpg",
            media_kind: "image",
            expected_hash: "h2",
            expected_size: 200,
          },
        ],
        disambiguation: { kind: "single_work", work_id: "work-1", work_title: "Work One" },
      },
    };
    activeMount.rerender(
      <InspectorPanel
        snapshot={inspectorSnap}
        actionCenter={pendingUndoActionCenter}
        highlightedMemberIds={["file-new-1"]}
        conflictMessage="Work modified remotely"
        onReloadConflict={() => {
          inspectorReloaded += 1;
        }}
        onUndo={() => {}}
        onIntent={() => {}}
      />,
    );
    const inspUndoBtn = activeMount.container.querySelector(
      '[data-testid="inspector-undo-button"]',
    ) as HTMLButtonElement;
    expect(inspUndoBtn.disabled).toBe(true);
    expect(
      activeMount.container.querySelector('[data-testid="inspector-member-highlight-bind-new"]'),
    ).not.toBeNull();
    expect(
      activeMount.container.querySelector('[data-testid="inspector-member-highlight-bind-old"]'),
    ).toBeNull();
    fireEvent(
      activeMount.container.querySelector('[data-testid="inspector-conflict-reload-button"]')!,
      "click",
    );
    expect(inspectorReloaded).toBe(1);

    // ViewEditorPanel pending_save_as reconciliation banner
    const editorIntents: ViewEditorIntent[] = [];
    const pendingEditorSnap: ViewEditorSnapshot = {
      original_item_id: "view-1",
      phase: { phase: "editing" },
      draft: {
        version: 1,
        name: "My View",
        source: { kind: "Works" },
        presentation: { layout: "list" },
      },
      dirty: true,
      permissions: {
        can_write_views: true,
        can_publish_mounts: false,
        granted_action_permissions: ["library.read", "library.write", "view.write"],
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
        command_id: "cmd-save-as-preserved",
        source_item_id: "view-1",
        new_name: "My View (Copy)",
        spec: {
          version: 1,
          name: "My View (Copy)",
          source: { kind: "Works" },
          presentation: { layout: "list" },
        },
        awaiting_reconcile: true,
        reason: "Transport timeout after submit",
      },
    };
    activeMount.rerender(
      <ViewEditorPanel snapshot={pendingEditorSnap} onIntent={(i) => editorIntents.push(i)} />,
    );
    expect(
      activeMount.container.querySelector('[data-testid="editor-pending-save-as-banner"]')?.textContent,
    ).toContain("cmd-save-as-preserved");
    fireEvent(
      activeMount.container.querySelector('[data-testid="editor-reconcile-save-as-button"]')!,
      "click",
    );
    expect(editorIntents).toContainEqual({ kind: "reconcile_pending_save_as" });
  });
});

// ---------------------------------------------------------------------------
// 4. SubscriptionsPanel
// ---------------------------------------------------------------------------
describe("SubscriptionsPanel", () => {
  it("keeps quarantine metrics distinct, supports pending_request_id withdraw, preserves dirty draft on OCC conflict, and blocks empty-route Paid Sync", () => {
    const intents: SubscriptionOpsIntent[] = [];
    const batchViews: string[] = [];
    const store = createMemoryStoreAdapter(makeSubscriptionsSnap());
    const routes = makeRoutesSnap();

    activeMount = mountReact(
      <SubscriptionsPanel
        store={store}
        routes={routes}
        createCommandId={() => "01950000-0000-7000-8000-000000000001"}
        onViewBatch={(runId) => batchViews.push(runId)}
        onIntent={(i) => intents.push(i)}
      />,
    );

    // Distinct quarantine counters & lagging reconciliation badge
    expect(
      activeMount.container.querySelector('[data-testid="sub-discovery-quarantined-sub-1"]')
        ?.textContent,
    ).toContain("5");
    expect(
      activeMount.container.querySelector('[data-testid="sub-projection-quarantined-sub-1"]')
        ?.textContent,
    ).toContain("2");
    expect(
      activeMount.container.querySelector('[data-testid="sub-settled-quarantine-sub-1"]')
        ?.textContent,
    ).toContain("11");
    expect(
      activeMount.container.querySelector('[data-testid="sub-reconciliation-lagging-sub-1"]')
        ?.textContent,
    ).toContain("run-settled-2");

    // Withdraw pending uses authoritative `pending_request_id` ("req-orig-1"), NOT duplicate "req-dup-2"!
    fireEvent(
      activeMount.container.querySelector('[data-testid="sub-withdraw-pending-sub-1"]')!,
      "click",
    );
    expect(intents).toContainEqual({
      kind: "withdraw_pending_run_now",
      subscription_id: "sub-1",
      request_id: "req-orig-1",
      expected_revision: "4",
    });

    // Per-group pagination & View this batch
    fireEvent(
      activeMount.container.querySelector(
        '[data-testid="subscription-group-load-more-provider.alpha"]',
      )!,
      "click",
    );
    expect(intents).toContainEqual({
      kind: "load_group_page",
      provider_id: "provider.alpha",
      reset: false,
    });
    fireEvent(activeMount.container.querySelector('[data-testid="sub-view-batch-sub-1"]')!, "click");
    expect(batchViews).toEqual(["run-settled-1"]);

    // Edit drawer preserves dirty draft and flags OCC conflict when concurrent settlement bumps revision!
    fireEvent(activeMount.container.querySelector('[data-testid="sub-edit-sub-1"]')!, "click");
    const titleInput = activeMount.container.querySelector(
      '[data-testid="sub-drawer-title"]',
    ) as HTMLInputElement;
    setControlValue(titleInput, "Creator One Renamed");

    // Concurrent server revision bump from 4 -> 5
    act(() => {
      const curr = store.getSnapshot();
      store.setSnapshot({
        ...curr,
        groups: [
          {
            ...curr.groups[0]!,
            entries: [
              {
                ...curr.groups[0]!.entries[0]!,
                revision: "5",
                server_revision: "5",
                draft_conflict: true,
              },
            ],
          },
        ],
      });
    });

    expect(
      activeMount.container.querySelector('[data-testid="subscription-draft-conflict-banner"]'),
    ).not.toBeNull();
    // Dirty local title MUST still be preserved!
    expect(
      (activeMount.container.querySelector('[data-testid="sub-drawer-title"]') as HTMLInputElement)
        .value,
    ).toBe("Creator One Renamed");

    // Paid Sync modal blocks direct fallback when route is empty!
    fireEvent(
      activeMount.container.querySelector(
        '[data-testid="subscription-group-paid-sync-provider.alpha"]',
      )!,
      "click",
    );
    const previewBtn = activeMount.container.querySelector(
      '[data-testid="paid-sync-fetch-preview-button"]',
    ) as HTMLButtonElement;
    expect(previewBtn.disabled).toBe(true);
    expect(previewBtn.getAttribute("data-disabled-reason")).toContain("direct fallback is blocked");

    // Choosing explicit route node enables preview & dispatches request_paid_sync_preview
    const routeSelect = activeMount.container.querySelector(
      '[data-testid="paid-sync-route-select"]',
    ) as HTMLSelectElement;
    setControlValue(routeSelect, "node:rn-tokyo");
    expect(previewBtn.disabled).toBe(false);
    fireEvent(previewBtn, "click");
    expect(intents).toContainEqual({
      kind: "request_paid_sync_preview",
      provider_id: "provider.alpha",
      account_id: "acc-alpha-1",
      route: { kind: "node", node_id: "rn-tokyo" },
    });

    // Incomplete paid sync preview MUST disable pause_missing checkbox!
    act(() => {
      store.setSnapshot({
        ...store.getSnapshot(),
        paid_sync_preview: {
          preview_id: "prev-1",
          node_id: "node-nas-1",
          workspace_id: "ws-main",
          provider: "provider.alpha",
          account_id: "acc-alpha-1",
          batch_id: "b-1",
          rule_version: 1,
          created_at_ms: 1000,
          expires_at_ms: 9999999999999,
          complete: false,
          incomplete_reason: "page_truncated",
          can_apply_pause_missing: false,
          indeterminate_count: 1,
          items: [
            {
              target_key: "creator-2",
              display_name: "Creator Two",
              status: "added",
              paid: true,
            },
          ],
          added_count: 1,
          existing_count: 0,
          conflict_count: 0,
          may_pause_count: 1,
        },
      });
    });
    const pauseMissingBox = activeMount.container.querySelector(
      '[data-testid="paid-sync-pause-missing-checkbox"]',
    ) as HTMLInputElement;
    expect(pauseMissingBox.disabled).toBe(true);
    fireEvent(
      activeMount.container.querySelector('[data-testid="paid-sync-confirm-apply-button"]')!,
      "click",
    );
    expect(intents).toContainEqual({
      kind: "confirm_apply_paid_sync",
      command_id: "01950000-0000-7000-8000-000000000001",
      preview_id: "prev-1",
      account_id: "acc-alpha-1",
      pause_missing: false,
    });
  });
});

// ---------------------------------------------------------------------------
// 5. RoutesPanel
// ---------------------------------------------------------------------------
describe("RoutesPanel", () => {
  it("keeps feed URLs write-only, renders latency metadata, edits pools, uses UUIDv7 for overrides, and displays frozen active runs", () => {
    const intents: RouteOpsIntent[] = [];
    const routesSnap = makeRoutesSnap();

    activeMount = mountReact(
      <RoutesPanel
        snapshot={routesSnap}
        providers={[{ provider_id: "provider.alpha", label: "Alpha Feed" }]}
        onIntent={(i) => intents.push(i)}
      />,
    );

    // 1. Write-only feed URL: input clears immediately and masked_label never contains secret URL
    const idInput = activeMount.container.querySelector(
      '[data-testid="route-feed-id-input"]',
    ) as HTMLInputElement;
    const urlInput = activeMount.container.querySelector(
      '[data-testid="route-feed-url-input"]',
    ) as HTMLInputElement;
    expect(urlInput.type).toBe("password");
    setControlValue(idInput, "feed-secret");
    setControlValue(urlInput, "https://example.invalid/feed?token=super-secret-token");
    fireEvent(
      activeMount.container.querySelector('[data-testid="route-subscribe-submit-button"]')!,
      "click",
    );
    expect(urlInput.value).toBe("");
    expect(activeMount.container.textContent).not.toContain("super-secret-token");
    expect(intents).toContainEqual({
      kind: "subscribe_route_feed",
      subscription_id: "feed-secret",
      url: "https://example.invalid/feed?token=super-secret-token",
      first_port: 18000,
      fetch_route: { kind: "node", node_id: "rn-tokyo" },
    });

    // 2. Measured latency + node + timestamp rendered on route node
    const latencyText = activeMount.container.querySelector(
      '[data-testid="route-node-latency-rn-tokyo"]',
    )?.textContent;
    expect(latencyText).toContain("42 ms");
    expect(latencyText).toContain("node-nas-1");

    // 3. Pool editor creates/updates pool
    fireEvent(activeMount.container.querySelector('[data-testid="route-pool-edit-pool-jp"]')!, "click");
    fireEvent(activeMount.container.querySelector('[data-testid="route-pool-save-button"]')!, "click");
    expect(intents).toContainEqual({
      kind: "put_route_pool",
      pool: {
        id: "pool-jp",
        node_ids: ["rn-tokyo", "rn-osaka"],
        selected_node: "rn-tokyo",
      },
    });

    // 4. Source route override emits exact Rust deny_unknown_fields intent (NO command_id!)
    intents.length = 0;
    const overrideSelect = activeMount.container.querySelector(
      '[data-testid="route-override-select-provider.alpha"]',
    ) as HTMLSelectElement;
    setControlValue(overrideSelect, "node:rn-osaka");
    expect(intents).toContainEqual({
      kind: "set_provider_override",
      provider_id: "provider.alpha",
      route: { kind: "node", node_id: "rn-osaka" },
    });
    const setOverrideIntent = intents.find((i) => i.kind === "set_provider_override");
    expect(Object.keys(setOverrideIntent ?? {}).sort()).toEqual(["kind", "provider_id", "route"]);

    // Clear override also omits command_id cleanly
    fireEvent(
      activeMount.container.querySelector('[data-testid="route-override-clear-provider.alpha"]')!,
      "click",
    );
    expect(intents).toContainEqual({
      kind: "clear_provider_override",
      provider_id: "provider.alpha",
    });
    const clearOverrideIntent = intents.find((i) => i.kind === "clear_provider_override");
    expect(Object.keys(clearOverrideIntent ?? {}).sort()).toEqual(["kind", "provider_id"]);

    // 5. Frozen active run routes indicator
    expect(
      activeMount.container.querySelector('[data-testid="route-frozen-run-run-active-77"]')
        ?.textContent,
    ).toContain("Node: rn-tokyo");
  });
});

// ---------------------------------------------------------------------------
// 6. MediaStagePanel
// ---------------------------------------------------------------------------
describe("MediaStagePanel", () => {
  it("renders floating HUD, explicit user seek distinct from restore-pending, dual-playback audio handoff, and version_changed in-place retry", () => {
    const intents: MediaStageIntent[] = [];
    const userSeeks: number[] = [];
    let audioActivations = 0;
    const pinToggles: boolean[] = [];

    const snap = makeMediaStageSnap({
      restore_pending_position_ms: 45000,
      active_audio: false,
      user_muted: false,
    });

    activeMount = mountReact(
      <MediaStagePanel
        snapshot={snap}
        onIntent={(i) => intents.push(i)}
        onUserSeek={(ms) => userSeeks.push(ms)}
        onActivateAudio={() => {
          audioActivations += 1;
        }}
        onTogglePinned={(p) => pinToggles.push(p)}
        renderMediaSurface={(ctx) => (
          <div
            data-testid="mock-media-surface"
            data-effective-muted={ctx.effectiveMuted ? "true" : "false"}
            data-restore-pending={String(ctx.restorePendingPositionMs)}
          >
            {ctx.target.title}
          </div>
        )}
      />,
    );

    // Position badge & restore-pending indicator
    expect(
      activeMount.container.querySelector('[data-testid="media-stage-position-badge"]')?.textContent,
    ).toBe("Work 2/10 · 1/3");
    expect(
      activeMount.container.querySelector('[data-testid="media-stage-restore-pending"]')?.textContent,
    ).toContain("0:45");
    // Inactive audio -> surface receives effectiveMuted = true
    expect(
      activeMount.container
        .querySelector('[data-testid="mock-media-surface"]')
        ?.getAttribute("data-effective-muted"),
    ).toBe("true");

    // Clicking active-audio badge activates audio handoff
    fireEvent(
      activeMount.container.querySelector('[data-testid="media-stage-active-audio-badge"]')!,
      "click",
    );
    expect(audioActivations).toBe(1);

    // Explicit user scrub calls onUserSeek (distinct from restore-pending)
    const scrubber = activeMount.container.querySelector(
      '[data-testid="media-scrubber"]',
    ) as HTMLInputElement;
    setControlValue(scrubber, "60000");
    expect(userSeeks).toEqual([60000]);

    // Navigation & Pin Player & Play/Pause & Mute controls
    fireEvent(activeMount.container.querySelector('[data-testid="media-nav-prev-work"]')!, "click");
    fireEvent(activeMount.container.querySelector('[data-testid="media-nav-next-work"]')!, "click");
    fireEvent(activeMount.container.querySelector('[data-testid="media-nav-prev-member"]')!, "click");
    fireEvent(activeMount.container.querySelector('[data-testid="media-nav-next-member"]')!, "click");
    fireEvent(activeMount.container.querySelector('[data-testid="media-play-pause"]')!, "click");
    fireEvent(activeMount.container.querySelector('[data-testid="media-mute-toggle"]')!, "click");
    fireEvent(activeMount.container.querySelector('[data-testid="media-stage-pin-toggle"]')!, "click");

    expect(intents).toContainEqual({ kind: "navigate_prev_work", expected_open_id: "test-open" });
    expect(intents).toContainEqual({ kind: "navigate_next_work", expected_open_id: "test-open" });
    expect(intents).toContainEqual({ kind: "navigate_prev_item", expected_open_id: "test-open" });
    expect(intents).toContainEqual({ kind: "navigate_next_item", expected_open_id: "test-open" });
    expect(intents).toContainEqual({ kind: "play" });
    expect(intents).toContainEqual({ kind: "set_user_muted", muted: true });
    expect(pinToggles).toEqual([true]);

    // version_changed error recovery banner with Retry in place (never skips Work)
    intents.length = 0;
    activeMount.rerender(
      <MediaStagePanel
        snapshot={makeMediaStageSnap({
          playback_state: {
            state: "error",
            error: {
              kind: "version_changed",
              message: "Hash mismatch on media stream",
              error_id: "err-ver-1",
              can_retry_in_place: true,
            },
          },
        })}
        onIntent={(i) => intents.push(i)}
        renderMediaSurface={(ctx) => <div>{ctx.target.title}</div>}
      />,
    );
    expect(
      activeMount.container.querySelector('[data-testid="media-stage-error-banner"]')?.textContent,
    ).toContain("Media file version changed");
    fireEvent(
      activeMount.container.querySelector('[data-testid="media-stage-retry-button"]')!,
      "click",
    );
    expect(intents).toEqual([{ kind: "retry_current" }]);
  });
});

// ---------------------------------------------------------------------------
// 7. WorkspaceShell End-to-End with Deterministic In-Memory TroveHostClient
// ---------------------------------------------------------------------------
function createInMemoryHostClient() {
  const workspaceIntents: WorkspaceIntent[] = [];
  const viewIntents: Array<[string, ViewIntent]> = [];
  const mediaIntents: Array<[string, MediaStageIntent]> = [];
  const actionIntents: ActionIntent[] = [];
  const inspectorIntents: Array<[string, InspectorIntent]> = [];
  const activityIntents: ActivityIntent[] = [];
  const subscriptionIntents: SubscriptionOpsIntent[] = [];
  const routeIntents: RouteOpsIntent[] = [];
  const editorIntents: ViewEditorIntent[] = [];
  const viewportAnchors: Array<[string, ViewportAnchorState]> = [];
  const openedBatchViews: Array<[string, BatchViewOpenContext]> = [];
  let reconcileSaveAsCalls = 0;
  let closeEditorCalls = 0;

  const initialWorkspace: WorkspaceSnapshot = {
    workspace_id: "ws-main",
    active_tab_id: "tab-split-1",
    active_fixed_entry: null,
    focused_pane_id: "pane-media-1",
    active_audio_pane_id: "pane-media-1",
    icon_only_tabs: ["subscriptions", "recent_imports"],
    normal_tabs: ["native"],
    unpinned_tabs: ["tab-split-1"],
    fixed_bottom: [
      { kind: "routes", title: "Routes" },
      { kind: "jobs", title: "Activity", jobs_badge: { active_count: 1, has_error: false } },
    ],
    tabs: {
      subscriptions: {
        tab_id: "subscriptions",
        title: "Subscriptions",
        pin_state: "icon_only",
        kind: { kind: "independent", view_id: "subscriptions" },
        root: {
          node: "leaf",
          pane_id: "pane-subs",
          kind: {
            kind: "view",
            session_id: "vs-subs",
            context: { view_id: "subscriptions", layout: "list" },
          },
        },
      },
      recent_imports: {
        tab_id: "recent_imports",
        title: "Recent Imports",
        pin_state: "icon_only",
        kind: { kind: "independent", view_id: "recent_imports" },
        root: {
          node: "leaf",
          pane_id: "pane-recent",
          kind: {
            kind: "view",
            session_id: "vs-recent",
            context: { view_id: "recent_imports", layout: "list" },
          },
        },
      },
      native: {
        tab_id: "native",
        title: "native",
        pin_state: "normal",
        kind: { kind: "independent", view_id: "native" },
        root: {
          node: "leaf",
          pane_id: "pane-native",
          kind: {
            kind: "view",
            session_id: "vs-native",
            context: { view_id: "native", layout: "column" },
          },
        },
      },
      "tab-split-1": {
        tab_id: "tab-split-1",
        title: "Recent Imports · Player",
        pin_state: "unpinned",
        kind: { kind: "split", source_tab_id: "recent_imports", source_view_id: "recent_imports" },
        root: {
          node: "split",
          id: "split-main",
          axis: "horizontal",
          ratio: 0.35,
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
                title: "Ocean Horizon.mp4",
                row_id: "row-media-2",
                work_id: "work-player-99",
                file_id: "file-99",
                expected_hash: "abc123",
                expected_size: 4096,
                media_kind: "video",
              },
              position_ms: 12000,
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
  };

  const workspaceStore = createMemoryStoreAdapter(initialWorkspace);
  const connectionStore = createMemoryStoreAdapter<ConnectionSnapshot>({
    node_id: "node-nas-1",
    workspace_id: "ws-main",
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
    node_id: "node-nas-1",
    workspace_id: "ws-main",
    jobs: [],
    has_more: false,
    badge: { active_count: 2, has_error: false },
    active_observation_counts: {},
    view_this_batch: makeBatch({ status: "ready" }),
    loading: false,
    closed: false,
  });
  const subscriptionsStore = createMemoryStoreAdapter(makeSubscriptionsSnap());
  const routesStore = createMemoryStoreAdapter(makeRoutesSnap());
  const viewEditorStore = createMemoryStoreAdapter<ViewEditorSnapshot | null>(null);

  const viewStores = new Map<string, WritableStoreAdapter<ViewSessionSnapshot>>();
  const mediaStores = new Map<string, WritableStoreAdapter<MediaStageSnapshot>>();
  const inspectorStores = new Map<string, WritableStoreAdapter<InspectorSnapshot>>();

  const getViewStore = (sessionId: string) => {
    let store = viewStores.get(sessionId);
    if (!store) {
      store = createMemoryStoreAdapter(
        makeViewSnap({
          session_id: sessionId,
          rows: [
            ...makeViewSnap().rows,
            {
              row_id: "row-media-2",
              work_id: "work-player-99",
              title: "Ocean Horizon",
              current_rating100: 60,
              work_version: [{ peer_id: "1", counter: 9 }],
            },
          ],
        }),
      );
      viewStores.set(sessionId, store);
    }
    return store;
  };
  const getMediaStageStore = (paneId: string) => {
    let store = mediaStores.get(paneId);
    if (!store) {
      store = createMemoryStoreAdapter(makeMediaStageSnap({ pane_id: paneId }));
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
  };

    let allocSeq = 10;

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

    async dispatchWorkspace(intent) {
      workspaceIntents.push(intent);
      const curr = workspaceStore.getSnapshot();
      if (intent.kind === "select_tab") {
        workspaceStore.setSnapshot({
          ...curr,
          active_tab_id: intent.tab_id,
          active_fixed_entry: null,
        });
      } else if (intent.kind === "select_fixed_bottom") {
        workspaceStore.setSnapshot({
          ...curr,
          active_fixed_entry: intent.entry,
        });
      } else if (intent.kind === "focus_pane") {
        workspaceStore.setSnapshot({
          ...curr,
          focused_pane_id: intent.pane_id,
        });
      } else if (intent.kind === "add_view_tab") {
        allocSeq += 1;
        const paneId = `pane-${allocSeq}`;
        const sessionId = `vs-${allocSeq}`;
        const newTab: WorkspaceSnapshot["tabs"][string] = {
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
        };
        workspaceStore.setSnapshot({
          ...curr,
          active_tab_id: intent.select ? intent.tab_id : curr.active_tab_id,
          active_fixed_entry: intent.select ? null : curr.active_fixed_entry,
          focused_pane_id: intent.select ? paneId : curr.focused_pane_id,
          unpinned_tabs: curr.unpinned_tabs.includes(intent.tab_id)
            ? curr.unpinned_tabs
            : [...curr.unpinned_tabs, intent.tab_id],
          tabs: { ...curr.tabs, [intent.tab_id]: newTab },
        });
      }
    },

    computeWorkspaceLayout(bounds: LayoutRect, _chrome?: Partial<LayoutChrome>): ComputedLayout {
      const ws = workspaceStore.getSnapshot();
      const tab = ws.tabs[ws.active_tab_id];
      if (tab && tab.root.node === "split") {
        const firstW = Math.round(bounds.width * tab.root.ratio);
        const secondW = Math.max(0, bounds.width - firstW - 1);
        const firstId = tab.root.first.node === "leaf" ? tab.root.first.pane_id : "pane-view-1";
        const secondId = tab.root.second.node === "leaf" ? tab.root.second.pane_id : "pane-media-1";
        return {
          content_bounds: bounds,
          panes: {
            [firstId]: {
              pane_id: firstId,
              frame: { x: 0, y: 0, width: firstW, height: bounds.height },
              content_frame: { x: 0, y: 36, width: firstW, height: bounds.height - 36 },
              degradation: {
                collapsed_search_and_secondary_tools: false,
                collapsed_secondary_list_columns: false,
                collapsed_distant_ancestor_columns: false,
                stacked_hidden: false,
              },
            },
            [secondId]: {
              pane_id: secondId,
              frame: { x: firstW + 1, y: 0, width: secondW, height: bounds.height },
              content_frame: { x: firstW + 1, y: 0, width: secondW, height: bounds.height },
              degradation: {
                collapsed_search_and_secondary_tools: false,
                collapsed_secondary_list_columns: false,
                collapsed_distant_ancestor_columns: false,
                stacked_hidden: false,
              },
            },
          },
          dividers: [
            {
              split_id: tab.root.id,
              axis: tab.root.axis,
              frame: { x: firstW, y: 0, width: 1, height: bounds.height },
            },
          ],
          degradation: {
            any_search_collapsed: false,
            any_list_columns_collapsed: false,
            any_ancestor_columns_collapsed: false,
            stacked_subtrees: [],
          },
        };
      }
      const leafId = tab && tab.root.node === "leaf" ? tab.root.pane_id : "pane-recent";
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
    async openBatchView(sessionId, batchContext) {
      openedBatchViews.push([sessionId, batchContext]);
    },
    async dispatchView(sessionId, intent) {
      viewIntents.push([sessionId, intent]);
      if (intent.kind === "enter_search") {
        const s = getViewStore(sessionId);
        const snap = s.getSnapshot();
        s.setSnapshot({
          ...snap,
          search: { ...snap.search, is_active: true, input_expanded: true },
        });
      } else if (intent.kind === "exit_search") {
        const s = getViewStore(sessionId);
        const snap = s.getSnapshot();
        s.setSnapshot({
          ...snap,
          search: { ...snap.search, is_active: false, input_expanded: false, query_text: "" },
        });
      }
    },
    async setViewportAnchor(sessionId, anchor) {
      viewportAnchors.push([sessionId, anchor]);
    },
    async reloadViewDefinition() {},
    async dispatchViewRowAction() {},
    async dispatchInspector(paneId, intent) {
      inspectorIntents.push([paneId, intent]);
    },
    async dispatchActionCenter(intent) {
      actionIntents.push(intent);
    },
    async dispatchMediaStage(paneId, intent) {
      mediaIntents.push([paneId, intent]);
    },
    async openMediaSequenceFromView() {},
    async openViewEditor(existingViewId) {
      viewEditorStore.setSnapshot({
        original_item_id: existingViewId ?? null,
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
          granted_action_permissions: ["library.read", "library.write", "view.write"],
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
      });
    },
    async dispatchViewEditor(intent) {
      editorIntents.push(intent);
    },
    async reconcilePendingSaveAs() {
      reconcileSaveAsCalls += 1;
    },
    async closeViewEditor() {
      closeEditorCalls += 1;
      viewEditorStore.setSnapshot(null);
    },
    async dispatchActivity(intent) {
      activityIntents.push(intent);
    },
    async dispatchSubscriptions(intent) {
      subscriptionIntents.push(intent);
    },
    async dispatchRoutes(intent) {
      routeIntents.push(intent);
    },
  };

  return {
    client,
    stores: {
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
    },
    logs: {
      workspaceIntents,
      viewIntents,
      mediaIntents,
      actionIntents,
      inspectorIntents,
      activityIntents,
      subscriptionIntents,
      routeIntents,
      editorIntents,
      viewportAnchors,
      openedBatchViews,
      get reconcileSaveAsCalls() {
        return reconcileSaveAsCalls;
      },
      get closeEditorCalls() {
        return closeEditorCalls;
      },
    },
  };
}

describe("WorkspaceShell end-to-end", () => {
  it("composes SidebarNav, SplitPaneTree, pane-local Inspector, MediaStage, Subscriptions, Routes, Jobs, ViewEditor, and global shortcuts", async () => {
    const harness = createInMemoryHostClient();

    activeMount = mountReact(
      <WorkspaceShell
        client={harness.client}
        renderMediaSurface={(ctx) => (
          <div data-testid="shell-media-surface">{ctx.target.title}</div>
        )}
      />,
    );

    // 1. SidebarNav + SplitPaneTree rendered with both View and Media panes
    expect(activeMount.container.querySelector('[data-testid="sidebar-nav"]')).not.toBeNull();
    expect(activeMount.container.querySelector('[data-testid="split-pane-tree"]')).not.toBeNull();
    expect(
      activeMount.container.querySelector('[data-testid="workspace-view-pane-pane-view-1"]'),
    ).not.toBeNull();
    expect(activeMount.container.querySelector('[data-testid="media-stage-panel"]')).not.toBeNull();

    // 2. Pane-local inspector is collapsed by default in split tab and opens inside pane-view-1 only
    expect(
      activeMount.container.querySelector('[data-testid="pane-local-inspector-pane-view-1"]'),
    ).toBeNull();
    fireEvent(
      activeMount.container.querySelector('[data-testid="pane-inspector-toggle-pane-view-1"]')!,
      "click",
    );
    expect(
      activeMount.container.querySelector('[data-testid="pane-local-inspector-pane-view-1"]'),
    ).not.toBeNull();

    // 3. Global shortcuts when MEDIA PANE has focus:
    // - Space toggles play/pause
    // - ArrowUp/Down/Left/Right navigate Works/Members
    // - Digit 5 rates focused player's Work ("work-player-99") with authoritative OCC version & previous_rating100!
    fireEvent(activeMount.document, "keydown", { key: " ", code: "Space" });
    fireEvent(activeMount.document, "keydown", { key: "ArrowUp" });
    fireEvent(activeMount.document, "keydown", { key: "ArrowDown" });
    fireEvent(activeMount.document, "keydown", { key: "ArrowLeft" });
    fireEvent(activeMount.document, "keydown", { key: "ArrowRight" });
    fireEvent(activeMount.document, "keydown", { key: "5" });

    // IME composition and editable inputs MUST be ignored by global shortcuts!
    fireEvent(activeMount.document, "keydown", { key: "3", isComposing: true });

    // Flush microtasks for async authoritative rating resolution
    await Promise.resolve();

    expect(harness.logs.mediaIntents).toContainEqual(["pane-media-1", { kind: "toggle_play_pause" }]);
    expect(harness.logs.mediaIntents).toContainEqual(["pane-media-1", { kind: "navigate_prev_work", expected_open_id: "test-open" }]);
    expect(harness.logs.mediaIntents).toContainEqual(["pane-media-1", { kind: "navigate_next_work", expected_open_id: "test-open" }]);
    expect(harness.logs.mediaIntents).toContainEqual(["pane-media-1", { kind: "navigate_prev_item", expected_open_id: "test-open" }]);
    expect(harness.logs.mediaIntents).toContainEqual(["pane-media-1", { kind: "navigate_next_item", expected_open_id: "test-open" }]);

    const rateIntents = harness.logs.actionIntents.filter((i) => i.kind === "rate_work");
    expect(rateIntents).toHaveLength(1);
    const rateIntent = rateIntents[0];
    expect(rateIntent).toBeDefined();
    if (rateIntent && rateIntent.kind === "rate_work") {
      expect(rateIntent.work_id).toBe("work-player-99");
      expect(rateIntent.expected_version).toEqual([{ peer_id: "1", counter: 9 }]);
      expect(rateIntent.previous_rating100).toBe(60);
      expect(rateIntent.input).toEqual({ kind: "stars", stars: 5 });
      expect(rateIntent.command_id).toMatch(UUID_V7_REGEX);
    }

    // 4. Cmd+F focuses active view search; Esc closes modal first, then exits search WITHOUT closing split tab!
    fireEvent(activeMount.document, "keydown", { key: "f", metaKey: true });
    expect(harness.logs.viewIntents).toContainEqual(["vs-1", { kind: "enter_search" }]);

    // Open ViewEditor modal
    fireEvent(activeMount.container.querySelector('[data-testid="view-edit-button"]')!, "click");
    expect(
      activeMount.container.querySelector('[data-testid="workspace-view-editor-modal"]'),
    ).not.toBeNull();

    // First Esc closes ViewEditor modal (and does NOT close split tab!)
    fireEvent(activeMount.document, "keydown", { key: "Escape" });
    expect(harness.logs.closeEditorCalls).toBe(1);
    expect(
      activeMount.container.querySelector('[data-testid="workspace-view-editor-modal"]'),
    ).toBeNull();

    // Collapse search input so focus isn't inside editable input, then Esc exits search cleanly!
    act(() => {
      const vs = harness.stores.getViewStore("vs-1");
      vs.setSnapshot({
        ...vs.getSnapshot(),
        search: { ...vs.getSnapshot().search, is_active: true, input_expanded: false },
      });
    });
    fireEvent(activeMount.document, "keydown", { key: "Escape" });
    expect(harness.logs.viewIntents).toContainEqual(["vs-1", { kind: "exit_search" }]);
    expect(harness.logs.workspaceIntents.some((i) => i.kind === "close_tab")).toBe(false);

    // 5. Switch to Subscriptions tab, Routes fixed bottom, and Activity fixed bottom
    act(() => {
      void harness.client.dispatchWorkspace({ kind: "select_tab", tab_id: "subscriptions" });
    });
    expect(activeMount.container.querySelector('[data-testid="subscriptions-panel"]')).not.toBeNull();

    act(() => {
      void harness.client.dispatchWorkspace({ kind: "select_fixed_bottom", entry: "routes" });
    });
    expect(activeMount.container.querySelector('[data-testid="routes-panel"]')).not.toBeNull();

    act(() => {
      void harness.client.dispatchWorkspace({ kind: "select_fixed_bottom", entry: "jobs" });
    });
    expect(activeMount.container.querySelector('[data-testid="jobs-activity-panel"]')).not.toBeNull();

    // Open batch works from JobsActivityPanel -> uses Rust-allocated vs-N session_id!
    fireEvent(activeMount.container.querySelector('[data-testid="batch-open-works-button"]')!, "click");
    await Promise.resolve();
    await Promise.resolve();
    expect(harness.logs.openedBatchViews).toHaveLength(1);
    expect(harness.logs.openedBatchViews[0]?.[0]).toBe("vs-11");
    expect(harness.logs.openedBatchViews[0]?.[1].run_command_id).toBe("run-batch-42");

    // 6. Clean unmount releases every store listener cleanly
    activeMount.unmount();
    expect(harness.stores.workspaceStore.listenerCount()).toBe(0);
    expect(harness.stores.connectionStore.listenerCount()).toBe(0);
    expect(harness.stores.actionCenterStore.listenerCount()).toBe(0);
    expect(harness.stores.activityStore.listenerCount()).toBe(0);
    expect(harness.stores.subscriptionsStore.listenerCount()).toBe(0);
    expect(harness.stores.routesStore.listenerCount()).toBe(0);
    expect(harness.stores.viewEditorStore.listenerCount()).toBe(0);
  });

  it("generates valid canonical RFC-9562 UUIDv7 strings", () => {
    const ids = new Set(Array.from({ length: 20 }, () => generateUuidV7()));
    expect(ids.size).toBe(20);
    for (const id of ids) {
      expect(id).toMatch(UUID_V7_REGEX);
    }
  });
});
