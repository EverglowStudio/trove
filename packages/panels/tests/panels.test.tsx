import { afterEach, describe, expect, it } from "bun:test";
import { createMemoryStoreAdapter } from "@trove/components";
import {
  ActionBarPanel,
  InspectorPanel,
  JobsActivityPanel,
  normalizeItemVersion,
  normalizeViewSpec,
  RatingWorkspacePanel,
  ViewBrowserPanel,
  ViewEditorPanel,
} from "../src/index.ts";
import type {
  ActionCenterSnapshot,
  ActionIntent,
  ActivityIntent,
  ActivitySnapshot,
  InspectorIntent,
  InspectorSnapshot,
  ItemVersion,
  ViewEditorIntent,
  ViewEditorSnapshot,
  ViewIntent,
  ViewSessionSnapshot,
  ViewSpec,
} from "../src/types.ts";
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

function makeViewSnapshot(overrides: Partial<ViewSessionSnapshot> = {}): ViewSessionSnapshot {
  return {
    session_id: "sess-1",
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
      can_rerandomize: false,
      supported_layouts: ["list", "gallery", "column"],
    },
    layout: "list",
    sections: [],
    rows: [
      {
        row_id: "row-1",
        work_id: "work-1",
        title: "Work Alpha",
        subtitle: "2 items",
        available_actions: [
          {
            key: "work.rate",
            scope: "row",
            enabled: false,
            disabled_reason: "HTTPS remote library is read-only",
          },
        ],
      },
      {
        row_id: "row-2",
        work_id: "work-2",
        title: "Work Beta",
      },
    ],
    selection: "row-1",
    has_previous: false,
    has_next: true,
    resident_page_count: 1,
    total_rows: 120,
    pending_actions: [],
    search: {
      is_active: true,
      input_expanded: true,
      query_text: "",
      readiness: "ready",
    },
    list_columns: {
      is_compact: false,
      show_sticky_header: true,
      available_width: 900,
      min_wide_width: 600,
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

function makeEditorSnapshot(overrides: Partial<ViewEditorSnapshot> = {}): ViewEditorSnapshot {
  return {
    original_item_id: "view-1",
    phase: { phase: "editing" },
    draft: {
      version: 1,
      name: "Similar Media",
      source: { kind: "Similar" },
      query: {
        groups: ["similarity", "savingsBand", "cluster"],
        orders: [
          {
            scope: ["similarity", "savingsBand"],
            kind: { kind: "random", seed: "6b8e34c1" },
          },
        ],
      },
      presentation: {
        layout: "list",
        fields: [{ key: "work.title", format: "text" }],
        inspector: ["work.source"],
      },
      actions: [],
      mount: {
        definition: {},
        matching: {},
        subroot: [],
        publish: true,
      },
    },
    dirty: true,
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
    order_targets: [
      {
        order_index: 0,
        scope: ["similarity", "savingsBand"],
        sorts_group_field: "cluster",
        scope_valid: true,
      },
    ],
    mount_plan_changed: false,
    mount_confirmation_required: false,
    mount_changes_confirmed: false,
    preview: null,
    ...overrides,
  };
}

function makeActivitySnapshot(overrides: Partial<ActivitySnapshot> = {}): ActivitySnapshot {
  return {
    node_id: "node-local",
    workspace_id: "ws-1",
    jobs: [
      {
        run_command_id: "run-1",
        namespace: "imports",
        workspace_id: "ws-1",
        node_id: "node-local",
        name: "Sync Provider A",
        provider_id: "provider-a",
        progress: {
          watermark: {
            attempt: 1,
            generation: 1,
            sequence: 5,
            stage_instance: 1,
            observation_id: "obs-1",
          },
          state: "running",
          phase: "downloading",
          completed: 20 * 1024 * 1024,
          total: 100 * 1024 * 1024,
          total_kind: "exact",
          display_percent: 20,
          bytes_retried: 0,
          rate_per_sec: 4 * 1024 * 1024,
          eta_seconds: 20,
          eta_basis: "overall",
          waiting_reason: "none",
          observation_stale: false,
          targets_known: 2,
          targets_done: 0,
          targets_final: true,
          last_sample_at_ms: 1000,
          stage_meters: [],
        },
        expanded: false,
        targets: {},
        has_more_targets: false,
        supports_pause: true,
        supports_resume: false,
        supports_cancel: true,
        supports_retry: false,
      },
    ],
    has_more: false,
    badge: { active_count: 1, has_error: false },
    active_observation_counts: { "run-1": 1 },
    view_this_batch: null,
    loading: false,
    closed: false,
    ...overrides,
  };
}

describe("ViewBrowserPanel", () => {
  it("blocks search dispatch during IME composition, dispatches after compositionend debounce, and restores on Esc", async () => {
    const intents: ViewIntent[] = [];
    const store = createMemoryStoreAdapter(makeViewSnapshot());

    activeMount = mountReact(
      <ViewBrowserPanel
        store={store}
        searchDebounceMs={25}
        onIntent={(intent) => intents.push(intent)}
      />,
    );

    expect(store.listenerCount()).toBe(1);

    const searchInput = activeMount.container.querySelector('[data-testid="view-search-input"]')!;

    // 1. Mid-IME composition MUST NOT dispatch search intents
    fireEvent(searchInput, "compositionstart");
    setControlValue(searchInput, "haib", { isComposing: true });
    await new Promise((resolve) => setTimeout(resolve, 45));
    expect(intents.filter((i) => i.kind === "submit_search" || i.kind === "update_search_text")).toHaveLength(0);

    // 2. Finalizing composition dispatches debounced search once
    setControlValue(searchInput, "海边", { isComposing: true });
    fireEvent(searchInput, "compositionend", { data: "海边" });
    await new Promise((resolve) => setTimeout(resolve, 45));
    expect(intents).toContainEqual({ kind: "update_search_text", text: "海边" });
    expect(intents).toContainEqual({ kind: "submit_search" });

    // 3. Pressing Escape cancels pending debounce and dispatches `exit_search`
    intents.length = 0;
    setControlValue(searchInput, "海边2");
    fireEvent(searchInput, "keydown", { key: "Escape" });
    await new Promise((resolve) => setTimeout(resolve, 45));
    expect(intents).toEqual([{ kind: "exit_search" }]);

    // 4. Capability-disabled row action preserves exact disabled reason
    const disabledBtn = activeMount.container.querySelector('[data-row-action="work.rate"]')!;
    expect(disabledBtn.disabled).toBe(true);
    expect(disabledBtn.getAttribute("data-disabled-reason")).toBe(
      "HTTPS remote library is read-only",
    );

    // Clean unsubscribe on unmount
    activeMount.unmount();
    expect(store.listenerCount()).toBe(0);
  });

  for (const mode of ["list", "gallery", "column", "column search"] as const) {
    it(`sends one open per Enter or double-click in ${mode}`, () => {
      let snapshot = makeViewSnapshot({ layout: mode === "column search" ? "column" : mode });
      if (mode === "column") {
        snapshot = {
          ...snapshot,
          search: { ...snapshot.search, is_active: false },
          column_navigator: {
            breadcrumb_collapsed_ancestors: [],
            visible_column_indices: [0],
            columns: [
              {
                column_index: 0,
                title: "Root",
                path: ["Root"],
                generation: 1,
                rows: snapshot.rows,
                selection: snapshot.selection,
                has_more: false,
                loading: false,
              },
            ],
          },
        };
      }
      const intents: ViewIntent[] = [];
      activeMount = mountReact(
        <ViewBrowserPanel snapshot={snapshot} onIntent={(intent) => intents.push(intent)} />,
      );
      const list = activeMount.container.querySelector('[role="listbox"]')!;
      const row = activeMount.container.querySelector('[data-row-id="row-1"]')!;
      const opens = () => intents.filter((intent) => intent.kind === "open_media");
      const open = { kind: "open_media", row_id: "row-1", member_index: null };
      fireEvent(list, "keydown", { key: "Enter" });
      expect(opens()).toEqual([open]);
      fireEvent(row, "dblclick");
      expect(opens()).toEqual([open, open]);
      fireEvent(row, "dblclick");
      expect(opens()).toEqual([open, open, open]);
    });
  }

  it("handles keyboard navigation (ArrowDown/Enter/1-5/0) and pagination controls", () => {
    const intents: ViewIntent[] = [];
    const rated: Array<[string, number]> = [];
    const cleared: string[] = [];

    activeMount = mountReact(
      <ViewBrowserPanel
        snapshot={makeViewSnapshot({
          search: { is_active: false, input_expanded: false, query_text: "", readiness: "ready" },
        })}
        onIntent={(i) => intents.push(i)}
        onRateRow={(row, stars) => rated.push([row.row_id, stars])}
        onClearRowRating={(row) => cleared.push(row.row_id)}
      />,
    );

    const list = activeMount.container.querySelector('[role="listbox"]')!;
    fireEvent(list, "keydown", { key: "ArrowDown" });
    fireEvent(list, "keydown", { key: "Enter" });
    fireEvent(list, "keydown", { key: "4" });
    fireEvent(list, "keydown", { key: "0" });

    expect(intents).toContainEqual({ kind: "select", row_id: "row-2" });
    expect(intents).toContainEqual({ kind: "open_media", row_id: "row-1", member_index: null });
    expect(rated).toEqual([["row-1", 4]]);
    expect(cleared).toEqual(["row-1"]);

    // Pagination Next button
    const nextBtn = activeMount.container.querySelector('[data-testid="view-page-next"]')!;
    fireEvent(nextBtn, "click");
    expect(intents).toContainEqual({
      kind: "request_page",
      direction: { direction: "next" },
    });
  });

  it("renders IndexPreparing / IndexCatchingUp readiness without falsely claiming empty zero hits, plus Gallery and Column layouts", () => {
    const intents: ViewIntent[] = [];
    activeMount = mountReact(
      <ViewBrowserPanel
        snapshot={makeViewSnapshot({
          phase: { phase: "index_preparing" },
          rows: [],
          search: { is_active: true, input_expanded: true, query_text: "sunset", readiness: "preparing" },
        })}
        onIntent={(i) => intents.push(i)}
      />,
    );

    expect(activeMount.container.textContent).toContain("Preparing search index");
    expect(activeMount.container.textContent).not.toContain("No items match");

    // Switch to Gallery layout
    activeMount.rerender(
      <ViewBrowserPanel
        snapshot={makeViewSnapshot({ layout: "gallery" })}
        onIntent={(i) => intents.push(i)}
      />,
    );
    expect(activeMount.container.querySelectorAll(".trove-gallery-card")).toHaveLength(2);

    // Switch to Column layout with Miller navigator
    activeMount.rerender(
      <ViewBrowserPanel
        snapshot={makeViewSnapshot({
          layout: "column",
          column_navigator: {
            breadcrumb_collapsed_ancestors: ["Root"],
            visible_column_indices: [0],
            columns: [
              {
                column_index: 0,
                title: "imported-files",
                path: ["imported-files"],
                generation: 1,
                rows: [{ row_id: "col-r1", title: "Subfolder A" }],
                selection: null,
                has_more: false,
                loading: false,
              },
            ],
            inspector_file: { row_id: "file-1", title: "clip.mp4", subtitle: "video/mp4" },
          },
        })}
        onIntent={(i) => intents.push(i)}
      />,
    );
    expect(activeMount.container.querySelector('[data-testid="view-column-layout"]')).not.toBeNull();
    expect(activeMount.container.querySelector('[data-testid="column-breadcrumbs"]')?.textContent).toBe(
      "Root",
    );

    // Rust-serialized seed_updated refresh notice with omitted empty `scope`
    activeMount.rerender(
      <ViewBrowserPanel
        snapshot={makeViewSnapshot({
          refresh_notice: { notice: "seed_updated" },
          rows: [{ row_id: "row-bare", title: "Bare Row" }],
        })}
        onIntent={(i) => intents.push(i)}
      />,
    );
    expect(
      activeMount.container.querySelector('[data-testid="refresh-notice"]')?.textContent,
    ).toContain("scope [root]");
  });
});

describe("InspectorPanel & ActionBarPanel", () => {
  it("enforces multi-Work disambiguation before rating and marks orphan files preview-only", () => {
    const intents: InspectorIntent[] = [];
    const ambiguous: InspectorSnapshot = {
      generation: 1,
      phase: { phase: "ready" },
      can_preview: true,
      can_rate: false,
      rating_disabled_reason: "select_work_to_disambiguate",
      detail: {
        title: "shared-clip.mp4",
        media_count: 1,
        rating100: null,
        locked_fields: [],
        fields: [],
        relations: [{ relation: "author", target_id: "a-1", label: "Creator A" }],
        members: [],
        disambiguation: {
          kind: "ambiguous_multi_work",
          file_id: "file-9",
          candidates: [
            {
              work_id: "work-a",
              work_title: "Work A",
              artifact_id: "art-a",
              binding_id: "bind-a",
              rating100: 80,
            },
            {
              work_id: "work-b",
              work_title: "Work B",
              artifact_id: "art-b",
              binding_id: "bind-b",
              rating100: null,
            },
          ],
          chosen_work_id: null,
        },
      },
    };

    activeMount = mountReact(
      <InspectorPanel snapshot={ambiguous} onIntent={(i) => intents.push(i)} />,
    );

    expect(
      activeMount.container.querySelector('[data-testid="inspector-disambiguation-picker"]'),
    ).not.toBeNull();
    expect(activeMount.container.querySelector('[data-star="4"]')?.disabled).toBe(true);

    // Choose Work B explicitly
    const candB = activeMount.container.querySelector('[data-candidate-work="work-b"]')!;
    fireEvent(candB, "click");
    expect(intents).toEqual([{ kind: "select_disambiguated_work", work_id: "work-b" }]);

    // Orphan file preview-only indicator
    activeMount.rerender(
      <InspectorPanel
        snapshot={{
          ...ambiguous,
          rating_disabled_reason: "orphan_file_no_work",
          detail: {
            ...ambiguous.detail!,
            disambiguation: { kind: "orphan_file", file_id: "file-orphan" },
          },
        }}
        onIntent={() => {}}
      />,
    );
    expect(
      activeMount.container.querySelector('[data-testid="inspector-orphan-indicator"]')?.textContent,
    ).toContain("Preview only");
  });

  it("renders Undo toast and conflict reload prompt in ActionBarPanel", () => {
    const intents: ActionIntent[] = [];
    const reloaded: string[] = [];

    const actionSnap: ActionCenterSnapshot = {
      commands: {
        "cmd-conflict": {
          command_id: "cmd-conflict",
          category: "work_write",
          action_key: "work.rate",
          target_entity_id: "work-2",
          frozen: { target_entity_id: "work-2", params: { stars: 5 } },
          idempotent_reconcilable: true,
          status: {
            status: "failed",
            error: { code: "conflict", message: "Version changed remotely" },
          },
          created_at_ms: 100,
          updated_at_ms: 200,
        },
      },
      active_by_entity: {},
      unresolved_count: 0,
      latest_undo: {
        work_id: "work-1",
        restore_rating100: null,
        confirmed_version: [{ peer_id: "1", counter: 4 }],
        original_command_id: "cmd-rate-1",
        retain_playback: true,
      },
      closed: false,
    };

    activeMount = mountReact(
      <ActionBarPanel
        snapshot={actionSnap}
        createCommandId={() => "cmd-undo-99"}
        onIntent={(i) => intents.push(i)}
        onReloadConflict={(rec) => reloaded.push(rec.command_id)}
      />,
    );

    fireEvent(activeMount.container.querySelector('[data-testid="rating-undo-button"]')!, "click");
    expect(intents).toContainEqual({
      kind: "dispatch_undo",
      new_command_id: "cmd-undo-99",
      undo_token: actionSnap.latest_undo!,
    });

    fireEvent(
      activeMount.container.querySelector('[data-testid="action-conflict-reload"]')!,
      "click",
    );
    expect(reloaded).toEqual(["cmd-conflict"]);
  });
});

describe("ViewEditorPanel", () => {
  it("gates Save behind mount diff confirmation, supports Re-randomize, and dispatches OCC conflict resolutions", () => {
    const intents: ViewEditorIntent[] = [];
    const mountChanged = makeEditorSnapshot({
      mount_plan_changed: true,
      mount_confirmation_required: true,
      mount_changes_confirmed: false,
      preview: {
        sections: [],
        rows: [],
        total_rows: 10,
        mount_diff: {
          current_digest: "old",
          proposed_digest: "new",
          mount_changed: true,
          publish_changed: false,
          added_paths: ["/a/b"],
          removed_paths: ["/old"],
          renamed_paths: [],
          conflicts: [],
          truncated: false,
          requires_confirmation: true,
        },
      },
    });

    activeMount = mountReact(
      <ViewEditorPanel
        snapshot={mountChanged}
        createCommandId={() => "cmd-save-1"}
        onIntent={(i) => intents.push(i)}
      />,
    );

    // 1. Save MUST be gated until mount diff is confirmed
    const saveBtn = activeMount.container.querySelector('[data-testid="editor-save-button"]')!;
    expect(saveBtn.disabled).toBe(true);
    expect(saveBtn.getAttribute("data-disabled-reason")).toContain("confirm directory mount");

    // Confirm mount changes
    fireEvent(
      activeMount.container.querySelector('[data-testid="confirm-mount-changes-button"]')!,
      "click",
    );
    expect(intents).toContainEqual({ kind: "confirm_mount_changes" });

    // Re-randomize similar random order rule
    fireEvent(
      activeMount.container.querySelector('[data-testid="editor-rerandomize-button"]')!,
      "click",
    );
    expect(intents).toContainEqual({
      kind: "re_randomize",
      order_index: 0,
      new_seed: null,
    });

    // 2. OCC Conflict resolution callbacks (Rebase local, Keep remote, Save As)
    intents.length = 0;
    const remoteSpec = {
      ...mountChanged.draft,
      name: "Remote Similar Media",
    };
    activeMount.rerender(
      <ViewEditorPanel
        snapshot={makeEditorSnapshot({
          phase: {
            phase: "conflict",
            resolution: {
              current_remote: { item_id: "view-1", spec: remoteSpec, enabled: true },
              remote_version: [{ peer_id: "2", counter: 9 }],
              local_draft: mountChanged.draft,
            },
          },
        })}
        createCommandId={() => "cmd-rebase-1"}
        onIntent={(i) => intents.push(i)}
      />,
    );

    expect(
      activeMount.container.querySelector('[data-testid="editor-conflict-panel"]'),
    ).not.toBeNull();
    fireEvent(
      activeMount.container.querySelector('[data-testid="conflict-rebase-local-button"]')!,
      "click",
    );
    fireEvent(
      activeMount.container.querySelector('[data-testid="conflict-keep-remote-button"]')!,
      "click",
    );
    fireEvent(
      activeMount.container.querySelector('[data-testid="conflict-save-as-button"]')!,
      "click",
    );

    expect(intents).toEqual([
      {
        kind: "resolve_conflict_rebase_retry",
        command_id: "cmd-rebase-1",
        resolved_spec: mountChanged.draft,
      },
      {
        kind: "resolve_conflict_rebase_retry",
        command_id: "cmd-rebase-1",
        resolved_spec: remoteSpec,
      },
      {
        kind: "save_as",
        new_name: "Similar Media (Copy)",
      },
    ]);
  });

  it("renders and edits actual Rust-serialized recent_imports and similar ViewSpecs with omitted Vec fields without crashing (P1 #19)", () => {
    // Exact serde_json shape emitted by Rust `trove_core::library::views::presets`:
    // `#[serde(default, skip_serializing_if = "Vec::is_empty")]` omits `scope` on root ordering rules,
    // omits empty `fields`, `inspector`, `actions`, `groups`, `orders`, and `mount.subroot`.
    const rustRecentImportsJson = JSON.stringify({
      version: 1,
      name: "Recent Imports",
      source: { kind: "Works" },
      query: {
        groups: ["work.importDay"],
        orders: [
          // Root order rule: `scope` omitted by Rust skip_serializing_if = "Vec::is_empty"
          { kind: { kind: "field", field: "work.importDay", direction: "desc" } },
          {
            scope: ["work.importDay"],
            kind: { kind: "field", field: "work.latestImport", direction: "desc" },
          },
          {
            scope: ["work.importDay"],
            kind: { kind: "field", field: "work.id", direction: "asc" },
          },
        ],
        group_tz: "Asia/Shanghai",
      },
      presentation: {
        layout: "list",
        // Omitted `fields` and `inspector` as when empty in Rust JSON
      },
      // Omitted `actions` and `mount`
    });

    const rustSimilarJson = JSON.stringify({
      version: 1,
      name: "similar",
      source: { kind: "Similar" },
      query: {
        groups: ["similarity", "savingsBand", "cluster"],
        orders: [
          // Root order rule: `scope` omitted by Rust skip_serializing_if = "Vec::is_empty"
          { kind: { kind: "field", field: "tierOrder", direction: "asc" } },
          {
            scope: ["similarity"],
            kind: { kind: "field", field: "savingsBandOrder", direction: "asc" },
          },
          {
            scope: ["similarity", "savingsBand"],
            kind: { kind: "random", seed: "6b8e34c1" },
          },
          {
            scope: ["similarity", "savingsBand", "cluster"],
            kind: { kind: "field", field: "clarityRank", direction: "asc" },
          },
        ],
        group_tz: "Asia/Shanghai",
      },
      presentation: {
        layout: "list",
        fields: [{ key: "clarityRank", format: "number" }],
        // `inspector` omitted
      },
      // `actions` omitted
      mount: {
        definition: { kind: "similar" },
        matching: { kind: "all" },
        // `subroot` omitted by Rust skip_serializing_if = "Vec::is_empty"
      },
    });

    const recentImportsSpec = JSON.parse(rustRecentImportsJson) as ViewSpec;
    const similarSpec = JSON.parse(rustSimilarJson) as ViewSpec;

    expect(normalizeViewSpec(recentImportsSpec).query.orders[0]?.scope).toEqual([]);
    expect(normalizeViewSpec(recentImportsSpec).presentation.fields).toEqual([]);
    expect(normalizeViewSpec(recentImportsSpec).presentation.inspector).toEqual([]);
    expect(normalizeViewSpec(recentImportsSpec).actions).toEqual([]);

    const intents: ViewEditorIntent[] = [];
    activeMount = mountReact(
      <ViewEditorPanel
        snapshot={makeEditorSnapshot({
          draft: recentImportsSpec,
          order_targets: [
            {
              order_index: 0,
              scope: [],
              sorts_group_field: "work.importDay",
              scope_valid: true,
            },
          ],
        })}
        onIntent={(i) => intents.push(i)}
      />,
    );

    // 1. Root order row renders "Root []" cleanly without crashing on omitted `scope`
    expect(
      activeMount.container.querySelector('[data-testid="editor-order-row-0"]')?.textContent,
    ).toContain("Root []");

    // Flip direction on root ordering rule
    fireEvent(activeMount.container.querySelector('[data-testid="editor-order-flip-0"]')!, "click");
    expect(intents).toContainEqual({
      kind: "set_order_direction",
      index: 0,
      direction: "asc",
    });

    // Add a presentation field even when `fields` and `inspector` were omitted
    fireEvent(activeMount.container.querySelector('[data-testid="editor-add-field-button"]')!, "click");
    expect(intents).toContainEqual({
      kind: "set_presentation",
      presentation: {
        layout: "list",
        fields: [{ key: "work.title", format: "text" }],
        inspector: [],
      },
    });

    // 2. Rerender with Rust-serialized `similar` ViewSpec (omitted root `scope`, omitted `inspector`,
    // omitted `actions`, and `mount` omitting `subroot` & `publish`)
    intents.length = 0;
    activeMount.rerender(
      <ViewEditorPanel
        snapshot={makeEditorSnapshot({
          draft: similarSpec,
          order_targets: [
            {
              order_index: 0,
              sorts_group_field: "similarity",
              scope_valid: true,
            },
          ],
        })}
        onIntent={(i) => intents.push(i)}
      />,
    );

    expect(
      activeMount.container.querySelector('[data-testid="editor-order-row-0"]')?.textContent,
    ).toContain("Root []");
    expect(
      activeMount.container.querySelector('[data-testid="editor-mount-summary"]')?.textContent,
    ).toContain("Unpublished");

    // Flip root order rule on `similar`
    fireEvent(activeMount.container.querySelector('[data-testid="editor-order-flip-0"]')!, "click");
    expect(intents).toContainEqual({
      kind: "set_order_direction",
      index: 0,
      direction: "desc",
    });

    // Remove existing presentation field
    fireEvent(
      activeMount.container.querySelector('[data-testid="editor-remove-field-clarityRank"]')!,
      "click",
    );
    expect(intents).toContainEqual({
      kind: "set_presentation",
      presentation: {
        layout: "list",
        fields: [],
        inspector: [],
      },
    });

    // Toggle mount publish and clear mount cleanly with omitted `subroot`
    fireEvent(
      activeMount.container.querySelector('[data-testid="editor-mount-publish-toggle"]')!,
      "click",
    );
    expect(intents).toContainEqual({
      kind: "set_mount",
      mount: {
        definition: { kind: "similar" },
        matching: { kind: "all" },
        subroot: [],
        publish: true,
      },
    });

    fireEvent(
      activeMount.container.querySelector('[data-testid="editor-clear-mount-button"]')!,
      "click",
    );
    expect(intents).toContainEqual({
      kind: "set_mount",
      mount: null,
    });
  });

  it("preserves lossless u64::MAX peer_id across ActionBarPanel Undo, InspectorPanel rating, and ViewEditorPanel conflict rebase/save (P1 #20)", () => {
    const U64_MAX = "18446744073709551615";

    // Helper accepts decimal string, bigint, and safe integers; rejects precision-lost JS numbers
    expect(
      normalizeItemVersion([
        { peer_id: U64_MAX, counter: 1 },
        { peer_id: 18446744073709551615n, counter: 2 },
        { peer_id: 42, counter: 3 },
      ]),
    ).toEqual([
      { peer_id: U64_MAX, counter: 1 },
      { peer_id: U64_MAX, counter: 2 },
      { peer_id: "42", counter: 3 },
    ]);
    expect(() =>
      normalizeItemVersion([{ peer_id: Number(18446744073709551615n), counter: 1 }]),
    ).toThrow(RangeError);

    // 1. ActionBarPanel Undo lossless JSON round-trip with u64::MAX peer_id
    const actionIntents: ActionIntent[] = [];
    const rawActionSnapshotJson = JSON.stringify({
      commands: {},
      active_by_entity: {},
      unresolved_count: 0,
      latest_undo: {
        work_id: "work-u64",
        restore_rating100: 60,
        confirmed_version: [{ peer_id: U64_MAX, counter: 11 }],
        original_command_id: "cmd-rate-u64",
        retain_playback: true,
      },
      closed: false,
    });
    const parsedActionSnapshot = JSON.parse(rawActionSnapshotJson) as ActionCenterSnapshot;

    activeMount = mountReact(
      <ActionBarPanel
        snapshot={parsedActionSnapshot}
        createCommandId={() => "cmd-undo-u64"}
        onIntent={(i) => actionIntents.push(i)}
      />,
    );

    fireEvent(activeMount.container.querySelector('[data-testid="rating-undo-button"]')!, "click");
    expect(actionIntents).toHaveLength(1);
    const undoWireJson = JSON.stringify(actionIntents[0]);
    expect(undoWireJson).toContain(`"peer_id":"${U64_MAX}"`);
    const roundTrippedUndo = JSON.parse(undoWireJson) as Extract<
      ActionIntent,
      { kind: "dispatch_undo" }
    >;
    expect(roundTrippedUndo.undo_token.confirmed_version).toEqual([
      { peer_id: U64_MAX, counter: 11 },
    ]);

    // 2. InspectorPanel forwards exact lossless u64::MAX expected_version on rating actions
    const ratedVersions: Array<ItemVersion | null | undefined> = [];
    const rawInspectorSnapshotJson = JSON.stringify({
      generation: 2,
      phase: { phase: "ready" },
      can_preview: true,
      can_rate: true,
      detail: {
        title: "u64-work",
        media_count: 1,
        rating100: null,
        disambiguation: { kind: "single_work", work_id: "work-u64", work_title: "u64-work" },
        expected_version: [{ peer_id: U64_MAX, counter: 7 }],
      },
    });
    const parsedInspectorSnapshot = JSON.parse(rawInspectorSnapshotJson) as InspectorSnapshot;

    activeMount.rerender(
      <InspectorPanel
        snapshot={parsedInspectorSnapshot}
        onIntent={() => {}}
        onRateWork={(_workId, _stars, expectedVersion) => ratedVersions.push(expectedVersion)}
      />,
    );
    fireEvent(activeMount.container.querySelector('[data-star="5"]')!, "click");
    expect(ratedVersions).toEqual([[{ peer_id: U64_MAX, counter: 7 }]]);

    // 3. ViewEditorPanel conflict rebase & Save round-trip with u64::MAX remote_version
    const editorIntents: ViewEditorIntent[] = [];
    const rebasedVersions: ItemVersion[] = [];
    const rawConflictSnapshotJson = JSON.stringify(
      makeEditorSnapshot({
        phase: {
          phase: "conflict",
          resolution: {
            current_remote: {
              item_id: "view-u64",
              spec: {
                version: 1,
                name: "Remote View",
                source: { kind: "Works" },
                query: {
                  orders: [{ kind: { kind: "field", field: "work.title", direction: "asc" } }],
                },
                presentation: { layout: "list" },
              },
              enabled: true,
            },
            remote_version: [{ peer_id: U64_MAX, counter: 19 }],
            local_draft: {
              version: 1,
              name: "Local Draft",
              source: { kind: "Works" },
              query: {
                orders: [{ kind: { kind: "field", field: "work.latestImport", direction: "desc" } }],
              },
              presentation: { layout: "gallery" },
            },
          },
        },
      }),
    );
    const parsedConflictSnapshot = JSON.parse(rawConflictSnapshotJson) as ViewEditorSnapshot;

    activeMount.rerender(
      <ViewEditorPanel
        snapshot={parsedConflictSnapshot}
        createCommandId={() => "cmd-editor-u64"}
        onConflictRebase={(remoteVersion) => rebasedVersions.push(remoteVersion)}
        onIntent={(i) => editorIntents.push(i)}
      />,
    );

    expect(
      activeMount.container.querySelector('[data-testid="conflict-remote-version"]')?.textContent,
    ).toContain(`${U64_MAX}@19`);

    fireEvent(
      activeMount.container.querySelector('[data-testid="conflict-rebase-local-button"]')!,
      "click",
    );
    expect(rebasedVersions).toEqual([[{ peer_id: U64_MAX, counter: 19 }]]);
    expect(JSON.stringify(rebasedVersions[0])).toContain(`"peer_id":"${U64_MAX}"`);
    expect(editorIntents[0]).toEqual({
      kind: "resolve_conflict_rebase_retry",
      command_id: "cmd-editor-u64",
      resolved_spec:
        parsedConflictSnapshot.phase.phase === "conflict"
          ? parsedConflictSnapshot.phase.resolution.local_draft
          : parsedConflictSnapshot.draft,
    });

    // Save intent after rebase back to editing phase
    fireEvent(activeMount.container.querySelector('[data-testid="editor-save-button"]')!, "click");
    expect(editorIntents[1]).toEqual({
      kind: "save",
      command_id: "cmd-editor-u64",
    });
  });
});

describe("JobsActivityPanel", () => {
  it("renders separate distinct File vs Work counts and explicit SyncLag / ResultsExpired states", () => {
    const intents: ActivityIntent[] = [];
    const syncLagSnapshot = makeActivitySnapshot({
      view_this_batch: {
        run_command_id: "run-1",
        coverage: "complete",
        status: "sync_lag",
        processed_count: 124,
        added_projected_files: 5,
        updated_projected_files: 0,
        unchanged_count: 0,
        confirmed_skip_count: 112,
        skipped_count: 2,
        failed_count: 5,
        quarantined_count: 1,
        directory_count: 0,
        total_targets: 124,
        imported_file_total: 5,
        imported_work_total: 2,
        has_authoritative_summary: true,
        imported_file_ids: ["f1", "f2", "f3", "f4", "f5"],
        imported_work_ids: ["w1", "w2"],
        missing_mapping_targets: [],
        unowned_file_ids: [],
        sync_lag_file_ids: ["f4", "f5"],
        has_more: false,
      },
    });

    activeMount = mountReact(
      <JobsActivityPanel snapshot={syncLagSnapshot} onIntent={(i) => intents.push(i)} />,
    );

    expect(
      activeMount.container.querySelector('[data-testid="batch-files-count"]')?.textContent,
    ).toContain("5");
    expect(
      activeMount.container.querySelector('[data-testid="batch-works-count"]')?.textContent,
    ).toContain("2");
    expect(
      activeMount.container.querySelector('[data-testid="batch-confirmed-skips-count"]')
        ?.textContent,
    ).toContain("112");
    expect(
      activeMount.container.querySelector('[data-testid="batch-quarantined-count"]')?.textContent,
    ).toContain("1");
    expect(
      activeMount.container.querySelector('[data-testid="batch-failed-count"]')?.textContent,
    ).toContain("5");
    expect(
      activeMount.container.querySelector('[data-testid="batch-sync-lag-notice"]')?.textContent,
    ).toContain("SyncLag: 2 imported file(s)");

    fireEvent(
      activeMount.container.querySelector('[data-testid="batch-recheck-sync-button"]')!,
      "click",
    );
    expect(intents).toContainEqual({ kind: "recheck_batch_local_visibility" });

    // Switch to ResultsExpired + stale observation disconnect banner
    activeMount.rerender(
      <JobsActivityPanel
        snapshot={makeActivitySnapshot({
          jobs: [
            {
              ...syncLagSnapshot.jobs[0]!,
              progress: {
                ...syncLagSnapshot.jobs[0]!.progress,
                observation_stale: true,
                waiting_reason: "disconnected",
              },
            },
          ],
          view_this_batch: {
            ...syncLagSnapshot.view_this_batch!,
            coverage: "expired",
            status: "results_expired",
            sync_lag_file_ids: [],
          },
        })}
        onIntent={() => {}}
      />,
    );

    expect(
      activeMount.container.querySelector('[data-testid="activity-disconnect-banner"]'),
    ).not.toBeNull();
    expect(
      activeMount.container.querySelector('[data-testid="batch-results-expired-notice"]')
        ?.textContent,
    ).toContain("ResultsExpired (expired)");

    // D06: 124 processed, 119 skipped, 5 failed => 0 imported Files and 0 imported Works, plus Unowned notice
    activeMount.rerender(
      <JobsActivityPanel
        snapshot={makeActivitySnapshot({
          view_this_batch: {
            ...syncLagSnapshot.view_this_batch!,
            coverage: "complete",
            status: "unowned",
            processed_count: 124,
            added_projected_files: 0,
            updated_projected_files: 0,
            confirmed_skip_count: 119,
            skipped_count: 0,
            failed_count: 5,
            quarantined_count: 0,
            imported_file_total: 0,
            imported_work_total: 0,
            imported_file_ids: [],
            imported_work_ids: [],
            sync_lag_file_ids: [],
            unowned_file_ids: ["f-orphan-1"],
          },
        })}
        onIntent={() => {}}
      />,
    );

    expect(
      activeMount.container.querySelector('[data-testid="batch-files-count"]')?.textContent,
    ).toContain("0");
    expect(
      activeMount.container.querySelector('[data-testid="batch-works-count"]')?.textContent,
    ).toContain("0");
    expect(
      activeMount.container.querySelector('[data-testid="batch-unowned-notice"]')?.textContent,
    ).toContain("Unowned: 1 projected file(s)");
  });

  it("renders stage_meters, gates Pause/Resume/Retry by can_pause/can_resume & capability, separates stalled vs disconnected, and renders structured unavailable state", () => {
    const intents: ActivityIntent[] = [];

    // 1. Live stalled job with per-stage meters and non-resumable capture job (can_pause=false)
    const liveSnap = makeActivitySnapshot({
      jobs: [
        {
          ...makeActivitySnapshot().jobs[0]!,
          run_command_id: "run-resumable",
          name: "Subscription Sync",
          expanded: true,
          supports_pause: false,
          supports_resume: true,
          supports_cancel: true,
          supports_retry: false,
          can_pause: false,
          can_resume: true,
          can_cancel: true,
          can_retry: false,
          progress: {
            ...makeActivitySnapshot().jobs[0]!.progress,
            state: "paused",
            phase: "paused",
            waiting_reason: "paused",
            eta_kind: "paused",
            rate_per_sec: null,
            eta_seconds: null,
            stage_meters: [
              {
                phase: "source_download",
                unit: "bytes",
                stage_instance: 1,
                completed: 50 * 1024 * 1024,
                total: 200 * 1024 * 1024,
                total_kind: "exact",
                percent: 25,
                rate_per_sec: null,
                eta_seconds: null,
                eta_kind: "paused",
                eta_basis: "stage",
                waiting_reason: "paused",
                bytes_retried: 0,
              },
            ],
          },
        },
        {
          ...makeActivitySnapshot().jobs[0]!,
          run_command_id: "run-stalled",
          name: "Live Stalled Stream",
          supports_pause: true,
          supports_resume: false,
          supports_cancel: true,
          supports_retry: false,
          can_pause: false, // explicit fail-closed alias suppresses pause
          can_resume: false,
          progress: {
            ...makeActivitySnapshot().jobs[0]!.progress,
            state: "running",
            phase: "source_download",
            waiting_reason: "stalled",
            eta_kind: "stalled",
            observation_stale: false,
            rate_per_sec: 0,
            eta_seconds: null,
            stage_meters: [
              {
                phase: "source_download",
                unit: "bytes",
                stage_instance: 1,
                completed: 10 * 1024 * 1024,
                total: 40 * 1024 * 1024,
                total_kind: "exact",
                percent: 25,
                rate_per_sec: 0,
                eta_seconds: null,
                eta_kind: "stalled",
                eta_basis: "stage",
                waiting_reason: "stalled",
                bytes_retried: 0,
              },
            ],
          },
        },
      ],
    });

    activeMount = mountReact(
      <JobsActivityPanel
        snapshot={liveSnap}
        onIntent={(i) => intents.push(i)}
        canControlJobs
      />,
    );

    // Live stalled job MUST NOT trigger disconnect banner!
    expect(activeMount.container.querySelector('[data-testid="activity-disconnect-banner"]')).toBeNull();
    const stalledRow = activeMount.container.querySelector('[data-job-id="run-stalled"]')!;
    expect(stalledRow.querySelector('[data-testid="progress-status-badge"]')?.textContent).toBe("Stalled");
    expect(stalledRow.querySelector('[data-testid="progress-action-pause"]')).toBeNull();

    // Paused job shows Resume button and dispatches resume_job!
    const pausedRow = activeMount.container.querySelector('[data-job-id="run-resumable"]')!;
    expect(pausedRow.querySelector('[data-testid="progress-stage-meter"]')?.textContent).toContain(
      "source_download",
    );
    const resumeBtn = pausedRow.querySelector('[data-testid="progress-action-resume"]')!;
    expect(resumeBtn.disabled).toBe(false);
    fireEvent(resumeBtn, "click");
    expect(intents).toContainEqual({ kind: "resume_job", run_command_id: "run-resumable" });

    // 2. When canControlJobs=false, Resume is rendered disabled with explicit reason!
    activeMount.rerender(
      <JobsActivityPanel
        snapshot={liveSnap}
        onIntent={(i) => intents.push(i)}
        canControlJobs={false}
        controlDisabledReason="Management auth required"
      />,
    );
    const disabledResume = activeMount.container.querySelector(
      '[data-job-id="run-resumable"] [data-testid="progress-action-resume"]',
    )!;
    expect(disabledResume.disabled).toBe(true);
    expect(disabledResume.getAttribute("data-disabled-reason")).toBe("Management auth required");

    // 3. Structured unavailable ActivitySnapshot renders honest unavailable UI with zero live badges!
    activeMount.rerender(
      <JobsActivityPanel
        snapshot={makeActivitySnapshot({
          jobs: [],
          badge: { active_count: 0, has_error: false },
          availability: {
            available: false,
            reason_code: "opfs_local_only",
            message: "Live job activity is unavailable in OPFS Local mode",
          },
          closed: true,
        })}
        onIntent={(i) => intents.push(i)}
      />,
    );
    const unavail = activeMount.container.querySelector('[data-testid="jobs-activity-unavailable"]');
    expect(unavail).not.toBeNull();
    expect(unavail?.getAttribute("data-unavailable-reason-code")).toBe("opfs_local_only");
    expect(activeMount.container.querySelector('[data-status="Unavailable"]')).not.toBeNull();
    expect(activeMount.container.querySelector('[data-status="Connected"]')).toBeNull();
    expect(activeMount.container.querySelector('[data-testid="activity-refresh-button"]')?.disabled).toBe(
      true,
    );
    expect(activeMount.container.textContent).toContain("unavailable in OPFS Local mode");
    expect(activeMount.container.textContent).not.toContain("No jobs yet");
  });
});

describe("RatingWorkspacePanel", () => {
  it("composes ViewBrowser, Inspector, ActionBar, and JobsActivity with reactive stores", () => {
    const viewStore = createMemoryStoreAdapter(makeViewSnapshot());
    const inspectorStore = createMemoryStoreAdapter<InspectorSnapshot>({
      generation: 1,
      phase: { phase: "empty" },
      can_preview: false,
      can_rate: false,
    });
    const actionStore = createMemoryStoreAdapter<ActionCenterSnapshot>({
      commands: {},
      active_by_entity: {},
      unresolved_count: 0,
      closed: false,
    });
    const activityStore = createMemoryStoreAdapter(makeActivitySnapshot());
    const filters: string[] = [];

    activeMount = mountReact(
      <RatingWorkspacePanel
        view={viewStore}
        inspector={inspectorStore}
        actions={actionStore}
        activity={activityStore}
        activeRatingFilter="unrated"
        onRatingFilterChange={(f) => filters.push(f)}
        onViewIntent={() => {}}
        onInspectorIntent={() => {}}
        onActionIntent={() => {}}
        onActivityIntent={() => {}}
        compact
      />,
    );

    expect(
      activeMount.container.querySelector('[data-testid="rating-workspace-panel"]'),
    ).not.toBeNull();
    expect(
      activeMount.container.querySelector('[data-testid="view-browser-panel"]'),
    ).not.toBeNull();
    expect(activeMount.container.querySelector('[data-testid="inspector-panel"]')).not.toBeNull();
    expect(
      activeMount.container.querySelector('[data-testid="jobs-activity-panel"]'),
    ).not.toBeNull();

    const ratedTab = activeMount.container.querySelector('[data-rating-filter="rated"]')!;
    fireEvent(ratedTab, "click");
    expect(filters).toEqual(["rated"]);

    // Verify reactive snapshot update propagates cleanly
    act(() => {
      viewStore.setSnapshot(makeViewSnapshot({ title: "Unrated Works" }));
    });
    expect(activeMount.container.textContent).toContain("Unrated Works");

    // Unmount releases all store subscriptions cleanly
    activeMount.unmount();
    expect(viewStore.listenerCount()).toBe(0);
    expect(inspectorStore.listenerCount()).toBe(0);
    expect(actionStore.listenerCount()).toBe(0);
    expect(activityStore.listenerCount()).toBe(0);
  });
});
