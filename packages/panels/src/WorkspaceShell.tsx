import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import type { ReactNode } from "react";
import {
  CapabilityButton,
  connectionPhaseToStatus,
  EmptyState,
  isEditableEventTarget,
  SidebarNav,
  SplitPaneTree,
  syncCommitStateToStatus,
  useSnapshotStore,
} from "@trove/components";
import type {
  ComputedLayout,
  ConnectionSyncStatus,
  FixedBottomEntry,
  LayoutRect,
  PaneDropZone,
  SplitPaneRenderMeta,
  StarRating,
  WorkspaceTabSummary,
} from "@trove/components";
import { ActionBarPanel } from "./ActionBarPanel.tsx";
import { generateUuidV7 } from "./format.ts";
import type {
  TroveHostCapabilities,
  TroveHostClient,
  WorkRatingContext,
} from "./host-client.ts";
import { InspectorPanel } from "./InspectorPanel.tsx";
import { JobsActivityPanel } from "./JobsActivityPanel.tsx";
import { MediaStagePanel } from "./MediaStagePanel.tsx";
import type { MediaSurfaceRenderContext } from "./MediaStagePanel.tsx";
import { RoutesPanel } from "./RoutesPanel.tsx";
import { SubscriptionsPanel } from "./SubscriptionsPanel.tsx";
import { DEFAULT_LAYOUT_CHROME, normalizeItemVersion } from "./types.ts";
import type {
  ActionCenterSnapshot,
  ConnectionSnapshot,
  InspectorDetail,
  InspectorSnapshot,
  InspectorTarget,
  ItemVersion,
  LayoutChrome,
  ListColumnSpec,
  ListColumnsLayoutSnapshot,
  MediaOpenTarget,
  MediaPaneBinding,
  MediaPaneState,
  Pane,
  ViewPaneState,
  ViewRow,
  ViewSessionSnapshot,
  ViewThisBatchState,
  WorkRatingInput,
  WorkspacePaneNode,
  WorkspaceTab,
} from "./types.ts";
import { useSnapshotInput } from "./useSnapshotInput.ts";
import { ViewBrowserPanel } from "./ViewBrowserPanel.tsx";
import { ViewEditorPanel } from "./ViewEditorPanel.tsx";

export interface WorkspaceShellProps {
  readonly client: TroveHostClient;
  readonly renderMediaSurface: (ctx: MediaSurfaceRenderContext) => ReactNode;
  readonly renderRowThumbnail?: (row: ViewRow) => ReactNode;
  readonly renderInspectorThumbnail?: (detail: InspectorDetail) => ReactNode;
  readonly chrome?: Partial<LayoutChrome>;
  readonly defaultContainerBounds?: LayoutRect;
  readonly className?: string;
}

const DEFAULT_STAGE_BOUNDS: LayoutRect = {
  x: 0,
  y: 0,
  width: 1024,
  height: 640,
};

function collectPanes(node: WorkspacePaneNode, out: Pane[] = []): Pane[] {
  if (node.node === "leaf") {
    out.push({ pane_id: node.pane_id, kind: node.kind });
    return out;
  }
  collectPanes(node.first, out);
  collectPanes(node.second, out);
  return out;
}

function findPaneInTree(node: WorkspacePaneNode, paneId: string): Pane | null {
  if (node.node === "leaf") {
    return node.pane_id === paneId ? { pane_id: node.pane_id, kind: node.kind } : null;
  }
  return findPaneInTree(node.first, paneId) ?? findPaneInTree(node.second, paneId);
}

function latestSyncStatus(connection: ConnectionSnapshot): ConnectionSyncStatus {
  const commits = Object.values(connection.sync_commits ?? {});
  if (commits.length > 0) {
    commits.sort((a, b) => b.updated_at_ms - a.updated_at_ms);
    const newest = commits[0];
    if (newest) {
      return syncCommitStateToStatus(newest.state.state);
    }
  }
  return connectionPhaseToStatus(connection.phase);
}

function buildTabSummary(tab: WorkspaceTab): WorkspaceTabSummary {
  const panes = collectPanes(tab.root);
  const isSplit = tab.kind.kind === "split" || tab.root.node === "split" || panes.length > 1;
  const hasPlayingMedia = panes.some((p) => p.kind.kind === "media" && p.kind.is_playing);
  return {
    tab_id: tab.tab_id,
    title: tab.title,
    pin_state: tab.pin_state,
    is_split: isSplit,
    closable: isSplit || tab.pin_state === "unpinned",
    pane_count: panes.length,
    has_playing_media: hasPlayingMedia,
  };
}

/**
 * Deterministic instant layout fallback used only while an asynchronous
 * `client.computeWorkspaceLayout` promise is still resolving on the first frame.
 */
function buildFallbackLayout(
  tab: WorkspaceTab,
  bounds: LayoutRect,
  chrome: LayoutChrome,
): ComputedLayout {
  const panes = collectPanes(tab.root);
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

function isMediaOpenTarget(value: unknown): value is MediaOpenTarget {
  if (typeof value !== "object" || value === null) return false;
  const candidate = value as Record<string, unknown>;
  return (
    typeof candidate.row_id === "string" &&
    typeof candidate.file_id === "string" &&
    candidate.file_id.length > 0 &&
    typeof candidate.expected_hash === "string" &&
    candidate.expected_hash.length > 0 &&
    typeof candidate.expected_size === "number" &&
    typeof candidate.media_kind === "string"
  );
}

/**
 * 1:1 mirror of Rust `impl From<&MediaOpenTarget> for MediaPaneBinding`.
 */
function mediaOpenTargetToBinding(target: MediaOpenTarget): MediaPaneBinding {
  return {
    title: target.title,
    row_id: target.row_id,
    work_id: target.work_id ?? null,
    artifact_id: target.artifact_id ?? null,
    binding_id: target.binding_id ?? null,
    file_id: target.file_id,
    expected_hash: target.expected_hash,
    expected_size: target.expected_size,
    alias_occurrence: target.alias_occurrence ?? null,
    media_kind: target.media_kind,
  };
}

/**
 * Build a `MediaPaneBinding` ONLY from a verified non-directory `row.binding` carrying
 * complete authoritative content identity (`file_id`, `expected_hash`, `expected_size`).
 * NEVER splices cover `row.media_ref` with `row.binding`, and NEVER fabricates a target
 * for directory or unresolved rows!
 */
function verifiedRowBindingToMediaBinding(row: ViewRow): MediaPaneBinding | null {
  const b = row.binding;
  if (!b || b.is_directory) return null;
  if (
    !b.file_id ||
    b.file_id.trim().length === 0 ||
    !b.expected_hash ||
    b.expected_hash.trim().length === 0 ||
    typeof b.expected_size !== "number"
  ) {
    return null;
  }
  const sameMediaRefFile = row.media_ref?.file_id === b.file_id;
  return {
    title: row.title,
    row_id: row.row_id,
    work_id: row.work_id ?? null,
    artifact_id: b.artifact_id ?? null,
    binding_id: b.binding_id ?? null,
    file_id: b.file_id,
    expected_hash: b.expected_hash,
    expected_size: b.expected_size,
    alias_occurrence: b.alias_occurrence ?? null,
    media_kind: sameMediaRefFile ? (row.media_ref?.media_kind ?? "other") : "other",
  };
}

function rowToInspectorTarget(row: ViewRow): InspectorTarget {
  const b = row.binding;
  const useBindingFile = Boolean(b?.file_id);
  return {
    row_id: row.row_id,
    item_id: row.item_id ?? null,
    work_id: row.work_id ?? null,
    artifact_id: b?.artifact_id ?? null,
    binding_id: b?.binding_id ?? null,
    file_id: useBindingFile ? (b?.file_id ?? null) : (row.media_ref?.file_id ?? null),
    expected_hash: useBindingFile
      ? (b?.expected_hash ?? null)
      : (row.media_ref?.expected_hash ?? null),
    expected_size: useBindingFile
      ? (b?.expected_size ?? null)
      : (row.media_ref?.expected_size ?? null),
  };
}

function findRowInViewSnapshot(
  snapshot: ViewSessionSnapshot,
  predicate: (row: ViewRow) => boolean,
): ViewRow | null {
  for (const row of snapshot.rows ?? []) {
    if (predicate(row)) return row;
  }
  const nav = snapshot.column_navigator;
  if (nav) {
    if (nav.inspector_file && predicate(nav.inspector_file)) {
      return nav.inspector_file;
    }
    for (const col of nav.columns ?? []) {
      for (const row of col.rows ?? []) {
        if (predicate(row)) return row;
      }
    }
  }
  return null;
}

/**
 * Resolve the currently selected row across List, Gallery, Column navigator,
 * and active Column search projection.
 */
function findSelectedRowInView(snapshot: ViewSessionSnapshot): ViewRow | null {
  if (snapshot.layout === "column") {
    const nav = snapshot.column_navigator;
    if (snapshot.search.is_active && snapshot.selection) {
      const searchMatch = (snapshot.rows ?? []).find((r) => r.row_id === snapshot.selection);
      if (searchMatch) return searchMatch;
    }
    if (nav) {
      if (nav.inspector_file) {
        return nav.inspector_file;
      }
      const cols = nav.columns ?? [];
      for (let i = cols.length - 1; i >= 0; i -= 1) {
        const col = cols[i];
        if (col?.selection) {
          const match = (col.rows ?? []).find((r) => r.row_id === col.selection);
          if (match) return match;
        }
      }
    }
  }
  if (snapshot.selection) {
    return (snapshot.rows ?? []).find((r) => r.row_id === snapshot.selection) ?? null;
  }
  return null;
}

function extractInspectorResolvedWorkId(inspector: InspectorSnapshot): string | null {
  if (inspector.resolved_work_id) return inspector.resolved_work_id;
  const disambig = inspector.detail?.disambiguation;
  if (!disambig) return null;
  if (disambig.kind === "single_work") return disambig.work_id;
  if (disambig.kind === "ambiguous_multi_work") return disambig.chosen_work_id ?? null;
  return null;
}

function hasNonEmptyVersion(version: ItemVersion | null | undefined): version is ItemVersion {
  return Array.isArray(version) && version.length > 0;
}

/**
 * Resolve authoritative OCC `expected_version` and `previous_rating100` for `workId`
 * from host lookup or hydrated Rust snapshots (pane-local Inspectors and active View panes).
 * NEVER fabricates `null` for `expected_version` — returns `null` when authoritative
 * version/rating state is not yet loaded so blind writes are blocked!
 */
async function lookupAuthoritativeWorkRatingContext(
  client: TroveHostClient,
  panes: readonly Pane[],
  workId: string,
): Promise<WorkRatingContext | null> {
  // 1. Authoritative Rust coordinator lookup (`TroveUiCoordinatorHandle.resolve_work_rating_context_json`)
  if (client.lookupWorkRatingContext) {
    const resolved = await client.lookupWorkRatingContext(workId);
    if (resolved && hasNonEmptyVersion(resolved.expected_version)) {
      return {
        ...resolved,
        work_id: workId,
        expected_version: normalizeItemVersion(resolved.expected_version),
      };
    }
  }

  // 2. Hydrated pane-local InspectorSnapshots in the active tab
  for (const pane of panes) {
    if (pane.kind.kind !== "view") continue;
    const insp = client.getInspectorStore(pane.pane_id).getSnapshot();
    if (
      insp.phase.phase === "ready" &&
      insp.detail &&
      extractInspectorResolvedWorkId(insp) === workId &&
      hasNonEmptyVersion(insp.detail.expected_version)
    ) {
      return {
        work_id: workId,
        expected_version: normalizeItemVersion(insp.detail.expected_version),
        previous_rating100: insp.detail.rating100 ?? null,
        binding_id: insp.resolved_binding_id ?? null,
      };
    }
  }

  // 3. Authoritative rows in active tab ViewSessionSnapshots
  for (const pane of panes) {
    if (pane.kind.kind !== "view") continue;
    const viewSnap = client.getViewStore(pane.kind.session_id).getSnapshot();
    const row = findRowInViewSnapshot(
      viewSnap,
      (r) => r.work_id === workId && hasNonEmptyVersion(r.work_version),
    );
    if (row && hasNonEmptyVersion(row.work_version)) {
      return {
        work_id: workId,
        expected_version: normalizeItemVersion(row.work_version),
        previous_rating100: row.current_rating100 ?? null,
        binding_id: row.binding?.binding_id ?? null,
      };
    }
  }

  return null;
}

interface WorkspaceViewPaneProps {
  readonly client: TroveHostClient;
  readonly tabId: string;
  readonly paneId: string;
  readonly viewState: ViewPaneState;
  readonly activeTabPanes: readonly Pane[];
  readonly paneWidth: number;
  readonly paneHeight: number;
  readonly isSplitTab: boolean;
  readonly capabilities: TroveHostCapabilities;
  readonly actionCenter: ActionCenterSnapshot;
  readonly onRateWorkAuthoritative: (
    workId: string,
    input: WorkRatingInput,
    preferredContext?: Partial<WorkRatingContext>,
  ) => Promise<void>;
  readonly renderRowThumbnail?: (row: ViewRow) => ReactNode;
  readonly renderInspectorThumbnail?: (detail: InspectorDetail) => ReactNode;
}

/**
 * Merge visible list column edits (width / order) into the full column preference list
 * so compact mode never permanently deletes overflowed/hidden columns (P1-3).
 */
function mergeFullListColumnPreferences(
  baseColumns: readonly ListColumnSpec[],
  latestLayout: ListColumnsLayoutSnapshot | null | undefined,
  edit?: {
    readonly intent:
      | { readonly kind: "resize_list_column"; readonly field_key: string; readonly width: number }
      | { readonly kind: "reorder_list_column"; readonly from_index: number; readonly to_index: number };
    readonly preEditVisibleKeys: readonly string[];
  },
): readonly ListColumnSpec[] | null {
  const rawVisible = latestLayout?.visible_columns ?? [];
  const overflowKeys = latestLayout?.overflow_to_inspector ?? [];
  if (rawVisible.length === 0) return null;

  let visible: ListColumnSpec[] = rawVisible.map((c) => ({ ...c }));
  if (edit?.intent.kind === "resize_list_column") {
    const { field_key, width } = edit.intent;
    visible = visible.map((c) =>
      c.field_key === field_key
        ? { ...c, width: Math.max(c.min_width, Math.round(width)) }
        : c,
    );
  } else if (edit?.intent.kind === "reorder_list_column") {
    const { from_index, to_index } = edit.intent;
    const latestKeys = visible.map((c) => c.field_key);
    const alreadyReordered =
      latestKeys.length === edit.preEditVisibleKeys.length &&
      latestKeys.some((k, idx) => k !== edit.preEditVisibleKeys[idx]);
    if (
      !alreadyReordered &&
      from_index >= 0 &&
      from_index < visible.length &&
      to_index >= 0 &&
      to_index < visible.length &&
      from_index !== to_index
    ) {
      const [moved] = visible.splice(from_index, 1);
      if (moved) {
        visible.splice(to_index, 0, moved);
      }
    }
  }

  let merged: ListColumnSpec[];
  if (baseColumns.length === 0) {
    merged = [...visible];
  } else {
    const visibleKeySet = new Set(visible.map((c) => c.field_key));
    const emittedKeys = new Set<string>();
    let visibleIdx = 0;
    merged = [];
    for (const col of baseColumns) {
      if (visibleKeySet.has(col.field_key)) {
        const nextVisible = visible[visibleIdx++];
        if (nextVisible) {
          merged.push(nextVisible);
          emittedKeys.add(nextVisible.field_key);
        }
      } else {
        merged.push(col);
        emittedKeys.add(col.field_key);
      }
    }
    while (visibleIdx < visible.length) {
      const extra = visible[visibleIdx++];
      if (extra && !emittedKeys.has(extra.field_key)) {
        merged.push(extra);
        emittedKeys.add(extra.field_key);
      }
    }
  }

  if (edit?.intent.kind === "resize_list_column") {
    const { field_key, width } = edit.intent;
    merged = merged.map((c) =>
      c.field_key === field_key
        ? { ...c, width: Math.max(c.min_width, Math.round(width)) }
        : c,
    );
  }

  // Never overwrite persisted column preferences with a truncated list that omits overflowed columns.
  if (overflowKeys.length > 0) {
    const mergedKeys = new Set(merged.map((c) => c.field_key));
    for (const key of overflowKeys) {
      if (!mergedKeys.has(key)) {
        return null;
      }
    }
  }
  return merged;
}

function WorkspaceViewPane({
  client,
  tabId,
  paneId,
  viewState,
  paneWidth,
  paneHeight,
  isSplitTab,
  capabilities,
  actionCenter,
  onRateWorkAuthoritative,
  renderRowThumbnail,
  renderInspectorThumbnail,
}: WorkspaceViewPaneProps) {
  const viewStore = useMemo(
    () => client.getViewStore(viewState.session_id),
    [client, viewState.session_id],
  );
  const inspectorStore = useMemo(() => client.getInspectorStore(paneId), [client, paneId]);

  const viewSnapshot = useSnapshotStore(viewStore);
  const inspectorSnapshot = useSnapshotStore(inspectorStore);

  // Collapsible pane-local inspector (never takes a global 3rd column inside a split tab!).
  const [inspectorOpen, setInspectorOpen] = useState(false);
  const lastSyncedInspectorRowIdRef = useRef<string | null>(null);

  const lastWidthRef = useRef<number | null>(null);
  useEffect(() => {
    const rounded = Math.round(paneWidth);
    if (rounded > 0 && lastWidthRef.current !== rounded) {
      lastWidthRef.current = rounded;
      void client.dispatchView(viewState.session_id, {
        kind: "set_available_width",
        width: rounded,
      });
    }
  }, [client, paneWidth, viewState.session_id]);

  const canWriteLibrary = capabilities.canWriteLibrary && !capabilities.readOnlyCeiling;
  const canEditViews = capabilities.canWriteViews && !capabilities.readOnlyCeiling;

  const selectedRow = useMemo(() => findSelectedRowInView(viewSnapshot), [viewSnapshot]);

  const syncRowToWorkspaceAndInspector = useCallback(
    (row: ViewRow) => {
      lastSyncedInspectorRowIdRef.current = row.row_id;
      const target = rowToInspectorTarget(row);
      void client.dispatchWorkspace({
        kind: "single_click_row",
        tab_id: tabId,
        pane_id: paneId,
        selection: {
          row_id: row.row_id,
          item_id: target.item_id ?? null,
          work_id: target.work_id ?? null,
          file_id: target.file_id ?? null,
        },
      });
      void client.dispatchInspector(paneId, {
        kind: "select",
        target,
      });
    },
    [client, paneId, tabId],
  );

  // Keep pane-local Inspector synchronized whenever Column mode / search projection
  // updates the selected row (e.g. `column_select_entry`, `column_back`, or search exit).
  useEffect(() => {
    const nextRowId = selectedRow?.row_id ?? null;
    if (nextRowId && nextRowId !== lastSyncedInspectorRowIdRef.current && selectedRow) {
      lastSyncedInspectorRowIdRef.current = nextRowId;
      void client.dispatchInspector(paneId, {
        kind: "select",
        target: rowToInspectorTarget(selectedRow),
      });
    }
  }, [client, paneId, selectedRow]);

  const loadedColumnPrefsKeyRef = useRef<string | null>(null);
  const loadedColumnPrefsPromiseRef = useRef<Promise<void>>(Promise.resolve());
  const fullColumnsRef = useRef<readonly ListColumnSpec[]>([]);
  const fullColumnsViewIdRef = useRef<string | null>(null);

  useEffect(() => {
    if (fullColumnsViewIdRef.current !== viewSnapshot.view_id) {
      fullColumnsViewIdRef.current = viewSnapshot.view_id;
      fullColumnsRef.current = [];
    }
    const layout = viewSnapshot.list_columns;
    if (!layout || layout.visible_columns.length === 0) return;
    if (!layout.is_compact && (layout.overflow_to_inspector?.length ?? 0) === 0) {
      fullColumnsRef.current = layout.visible_columns;
    } else if (fullColumnsRef.current.length > 0) {
      const merged = mergeFullListColumnPreferences(fullColumnsRef.current, layout);
      if (merged) fullColumnsRef.current = merged;
    }
  }, [viewSnapshot.list_columns, viewSnapshot.view_id]);

  useEffect(() => {
    if (!client.loadListColumnPreferences || !viewSnapshot.view_id) return;
    const prefsKey = `${viewSnapshot.view_id}:${viewState.session_id}`;
    if (loadedColumnPrefsKeyRef.current === prefsKey) return;
    loadedColumnPrefsKeyRef.current = prefsKey;
    let cancelled = false;
    const loadOp = client
      .loadListColumnPreferences(viewSnapshot.view_id)
      .then((prefs) => {
        if (cancelled || !prefs || prefs.columns.length === 0) return;
        fullColumnsRef.current = prefs.columns;
        return client.dispatchView(viewState.session_id, {
          kind: "set_list_column_preferences",
          prefs,
        });
      })
      .catch(() => {});
    loadedColumnPrefsPromiseRef.current = loadOp;
    return () => {
      cancelled = true;
    };
  }, [client, viewSnapshot.view_id, viewState.session_id]);

  const handleOpenMediaFromRow = useCallback(
    async (row: ViewRow) => {
      // Strictly never open media for directory rows!
      if (row.binding?.is_directory) {
        return;
      }

      // Ask Rust ViewSession to resolve the exact fixed-version `MediaOpenTarget` first.
      await client.dispatchView(viewState.session_id, {
        kind: "open_media",
        row_id: row.row_id,
        member_index: null,
      });

      const latestView = client.getViewStore(viewState.session_id).getSnapshot();
      const resolvedTarget =
        isMediaOpenTarget(latestView.resolved_media) &&
        latestView.resolved_media.row_id === row.row_id
          ? latestView.resolved_media
          : null;

      // Sink 2: Route `View -> Workspace -> MediaStage` atomically via Rust coordinator when available!
      // Coordinator owns Workspace + MediaStage directly — do NOT call standalone openMediaSequenceFromView.
      if (resolvedTarget && client.openMediaFromView) {
        const openedPaneId = await client.openMediaFromView(tabId, paneId, resolvedTarget);
        if (openedPaneId) {
          return;
        }
      }

      // Build binding strictly from Rust `resolved_media`, or from a verified non-directory
      // `row.binding` (NEVER splicing cover `media_ref` with `binding` or forging targets!).
      const binding = resolvedTarget
        ? mediaOpenTargetToBinding(resolvedTarget)
        : verifiedRowBindingToMediaBinding(row);

      if (!binding) {
        return;
      }

      await client.dispatchWorkspace({
        kind: "double_click_media",
        tab_id: tabId,
        pane_id: paneId,
        media: binding,
      });

      const updatedWs = client.workspaceStore.getSnapshot();
      const activeTabAfter = updatedWs.tabs[updatedWs.active_tab_id];
      const focusedAfter =
        updatedWs.focused_pane_id && activeTabAfter
          ? findPaneInTree(activeTabAfter.root, updatedWs.focused_pane_id)
          : null;
      const mediaPanesAfter = activeTabAfter
        ? collectPanes(activeTabAfter.root).filter((p) => p.kind.kind === "media")
        : [];
      const targetMediaPane =
        (focusedAfter && focusedAfter.kind.kind === "media" ? focusedAfter : null) ??
        mediaPanesAfter.find(
          (p) =>
            p.kind.kind === "media" &&
            p.kind.binding?.file_id === binding.file_id &&
            p.kind.binding?.row_id === binding.row_id,
        ) ??
        mediaPanesAfter.find((p) => p.kind.kind === "media" && !p.kind.player_pinned) ??
        mediaPanesAfter[0] ??
        null;

      if (targetMediaPane && targetMediaPane.kind.kind === "media") {
        await client.openMediaSequenceFromView(
          targetMediaPane.pane_id,
          viewState.session_id,
          row.row_id,
          null,
        );
      }
    },
    [client, paneId, tabId, viewState.session_id],
  );

  return (
    <div
      className="trove-workspace-view-pane"
      data-testid={`workspace-view-pane-${paneId}`}
      data-split-tab={isSplitTab ? "true" : "false"}
      data-inspector-open={inspectorOpen ? "true" : "false"}
    >
      <div className="trove-workspace-view-main">
        <div className="trove-pane-local-strip">
          <button
            type="button"
            className={inspectorOpen ? "trove-btn trove-btn-primary" : "trove-btn trove-btn-quiet"}
            aria-expanded={inspectorOpen}
            data-testid={`pane-inspector-toggle-${paneId}`}
            onClick={() => setInspectorOpen((prev) => !prev)}
          >
            {inspectorOpen ? "Hide Inspector" : "Inspector"}
          </button>
        </div>

        <ViewBrowserPanel
          snapshot={viewSnapshot}
          estimatedViewportHeight={Math.max(200, Math.round(paneHeight - 96))}
          canRate={canWriteLibrary}
          {...(capabilities.disabledReasons?.libraryWrite !== undefined
            ? { rateDisabledReason: capabilities.disabledReasons.libraryWrite }
            : {})}
          canEditView={canEditViews}
          {...(capabilities.disabledReasons?.viewWrite !== undefined
            ? { editDisabledReason: capabilities.disabledReasons.viewWrite }
            : {})}
          {...(renderRowThumbnail ? { renderRowThumbnail } : {})}
          onIntent={(intent) => {
            const preEditVisibleKeys =
              intent.kind === "resize_list_column" || intent.kind === "reorder_list_column"
                ? (client.getViewStore(viewState.session_id).getSnapshot().list_columns?.visible_columns ?? []).map(
                    (c) => c.field_key,
                  )
                : [];
            const dispatched = client.dispatchView(viewState.session_id, intent);
            if (
              (intent.kind === "resize_list_column" || intent.kind === "reorder_list_column") &&
              client.saveListColumnPreferences &&
              viewSnapshot.view_id
            ) {
              void Promise.all([dispatched, loadedColumnPrefsPromiseRef.current])
                .then(() => {
                  const latestLayout =
                    client.getViewStore(viewState.session_id).getSnapshot().list_columns;
                  const merged = mergeFullListColumnPreferences(
                    fullColumnsRef.current,
                    latestLayout,
                    { intent, preEditVisibleKeys },
                  );
                  if (merged && merged.length > 0) {
                    fullColumnsRef.current = merged;
                    return client.saveListColumnPreferences!(viewSnapshot.view_id, {
                      columns: merged,
                    });
                  }
                  return undefined;
                })
                .catch(() => {});
            } else {
              void dispatched;
            }
            if (intent.kind === "select" && intent.row_id) {
              const row = findRowInViewSnapshot(
                viewSnapshot,
                (r) => r.row_id === intent.row_id,
              );
              if (row) {
                syncRowToWorkspaceAndInspector(row);
              }
            } else if (intent.kind === "column_select_entry") {
              const col = viewSnapshot.column_navigator?.columns.find(
                (c) => c.column_index === intent.column_index,
              );
              const row =
                col?.rows.find((r) => r.row_id === intent.row_id) ??
                findRowInViewSnapshot(viewSnapshot, (r) => r.row_id === intent.row_id);
              if (row) {
                syncRowToWorkspaceAndInspector(row);
              }
            }
          }}
          onRateRow={(row, stars) => {
            if (!row.work_id) return;
            void onRateWorkAuthoritative(
              row.work_id,
              { kind: "stars", stars },
              {
                ...(hasNonEmptyVersion(row.work_version)
                  ? {
                      expected_version: normalizeItemVersion(row.work_version),
                      previous_rating100: row.current_rating100 ?? null,
                    }
                  : {}),
                binding_id: row.binding?.binding_id ?? null,
              },
            );
          }}
          onClearRowRating={(row) => {
            if (!row.work_id) return;
            void onRateWorkAuthoritative(
              row.work_id,
              { kind: "clear" },
              {
                ...(hasNonEmptyVersion(row.work_version)
                  ? {
                      expected_version: normalizeItemVersion(row.work_version),
                      previous_rating100: row.current_rating100 ?? null,
                    }
                  : {}),
                binding_id: row.binding?.binding_id ?? null,
              },
            );
          }}
          onOpenMedia={(row) => {
            void handleOpenMediaFromRow(row);
          }}
          onRunRowAction={(row, action, payload) => {
            void client.dispatchViewRowAction(
              viewState.session_id,
              row.row_id,
              action.key,
              payload !== undefined ? JSON.stringify(payload) : undefined,
              {
                row_id: row.row_id,
                item_id: row.item_id ?? null,
                work_id: row.work_id ?? null,
                binding_json: row.binding ? JSON.stringify(row.binding) : null,
              },
            );
          }}
          onReRandomizeRule={(ruleKey, definitionVersion) => {
            void client.dispatchView(viewState.session_id, {
              kind: "re_randomize_rule",
              command_id: generateUuidV7(),
              rule_key: ruleKey,
              expected_version: definitionVersion,
            });
          }}
          onViewportAnchorChange={(anchor) => {
            void client.setViewportAnchor(viewState.session_id, anchor);
          }}
          {...(client.reportPaneThumbnailRange
            ? {
                onVisibleRangeChange: (visibleStart: number, visibleEnd: number) => {
                  void client
                    .reportPaneThumbnailRange!(
                      paneId,
                      visibleStart,
                      visibleEnd,
                      8,
                      "image_preview",
                      viewSnapshot.layout === "gallery" ? "medium" : "small",
                    )
                    .catch(() => {});
                },
              }
            : {})}
          onReloadDefinition={() => {
            void client.reloadViewDefinition(viewState.session_id, viewSnapshot.view_id);
          }}
          onOpenViewEditor={() => {
            void client.openViewEditor(viewSnapshot.view_id);
          }}
        />
      </div>

      {inspectorOpen && (
        <div
          className="trove-workspace-pane-inspector"
          data-testid={`pane-local-inspector-${paneId}`}
        >
          <InspectorPanel
            snapshot={inspectorSnapshot}
            actionCenter={actionCenter}
            highlightedMemberIds={
              selectedRow?.highlighted_member_ids ??
              viewSnapshot.batch_context?.batch_member_ids ??
              []
            }
            canWriteRating={canWriteLibrary}
            {...(capabilities.disabledReasons?.libraryWrite !== undefined
              ? { writeDisabledReason: capabilities.disabledReasons.libraryWrite }
              : {})}
            {...(renderInspectorThumbnail ? { renderThumbnail: renderInspectorThumbnail } : {})}
            onIntent={(intent) => {
              void client.dispatchInspector(paneId, intent);
            }}
            onRateWork={(workId, stars, expectedVersion) => {
              void onRateWorkAuthoritative(
                workId,
                { kind: "stars", stars },
                {
                  ...(hasNonEmptyVersion(expectedVersion)
                    ? {
                        expected_version: normalizeItemVersion(expectedVersion),
                        previous_rating100: inspectorSnapshot.detail?.rating100 ?? null,
                      }
                    : {}),
                  binding_id: inspectorSnapshot.resolved_binding_id ?? null,
                },
              );
            }}
            onClearWorkRating={(workId, expectedVersion) => {
              void onRateWorkAuthoritative(
                workId,
                { kind: "clear" },
                {
                  ...(hasNonEmptyVersion(expectedVersion)
                    ? {
                        expected_version: normalizeItemVersion(expectedVersion),
                        previous_rating100: inspectorSnapshot.detail?.rating100 ?? null,
                      }
                    : {}),
                  binding_id: inspectorSnapshot.resolved_binding_id ?? null,
                },
              );
            }}
            onUndo={(token) => {
              void client.dispatchActionCenter({
                kind: "dispatch_undo",
                new_command_id: generateUuidV7(),
                undo_token: token,
              });
            }}
            onReloadConflict={() => {
              if (inspectorSnapshot.target) {
                void client.dispatchInspector(paneId, {
                  kind: "select",
                  target: inspectorSnapshot.target,
                });
              }
            }}
          />
        </div>
      )}
    </div>
  );
}

interface WorkspaceMediaPaneProps {
  readonly client: TroveHostClient;
  readonly tabId: string;
  readonly paneId: string;
  readonly mediaState: MediaPaneState;
  readonly isActiveAudio: boolean;
  readonly renderMediaSurface: (ctx: MediaSurfaceRenderContext) => ReactNode;
}

function WorkspaceMediaPane({
  client,
  tabId,
  paneId,
  mediaState,
  isActiveAudio,
  renderMediaSurface,
}: WorkspaceMediaPaneProps) {
  const stageStore = useMemo(() => client.getMediaStageStore(paneId), [client, paneId]);
  const stageSnapshot = useSnapshotStore(stageStore);

  return (
    <MediaStagePanel
      snapshot={stageSnapshot}
      renderMediaSurface={renderMediaSurface}
      isActiveAudio={isActiveAudio}
      playerPinned={mediaState.player_pinned}
      onIntent={(intent) => {
        void client.dispatchMediaStage(paneId, intent);
      }}
      onUserSeek={(positionMs) => {
        void client.dispatchMediaStage(paneId, { kind: "seek", target_ms: positionMs });
      }}
      onTogglePinned={(nextPinned) => {
        void client.dispatchWorkspace({
          kind: "set_player_pinned",
          tab_id: tabId,
          pane_id: paneId,
          pinned: nextPinned,
        });
      }}
      onActivateAudio={() => {
        void client.dispatchWorkspace({
          kind: "activate_audio_pane",
          tab_id: tabId,
          pane_id: paneId,
        });
      }}
      onSetUserMuted={(muted) => {
        void client.dispatchMediaStage(paneId, { kind: "set_user_muted", muted });
        void client.dispatchWorkspace({
          kind: "set_media_user_muted",
          tab_id: tabId,
          pane_id: paneId,
          muted,
        });
      }}
    />
  );
}

/**
 * Unified Apple-parity Workspace Shell shared cleanly between Electron Renderer
 * and Web hosts, strictly parameterized by host-agnostic `TroveHostClient` +
 * `renderMediaSurface` + `renderRowThumbnail`.
 */
export function WorkspaceShell({
  client,
  renderMediaSurface,
  renderRowThumbnail,
  renderInspectorThumbnail,
  chrome,
  defaultContainerBounds = DEFAULT_STAGE_BOUNDS,
  className,
}: WorkspaceShellProps) {
  const workspace = useSnapshotStore(client.workspaceStore);
  const connection = useSnapshotStore(client.connectionStore);
  const actionCenter = useSnapshotStore(client.actionCenterStore);
  const activity = useSnapshotStore(client.activityStore);
  const subscriptions = useSnapshotStore(client.subscriptionsStore);
  const routes = useSnapshotStore(client.routesStore);
  const editor = useSnapshotStore(client.viewEditorStore);
  const capabilities = useSnapshotInput<TroveHostCapabilities>(
    client.capabilitiesStore
      ? { store: client.capabilitiesStore }
      : { snapshot: client.capabilities },
  );

  const shellRootRef = useRef<HTMLDivElement | null>(null);
  const stageHostRef = useRef<HTMLDivElement | null>(null);
  const [stageBounds, setStageBounds] = useState<LayoutRect>(defaultContainerBounds);
  const [computedLayout, setComputedLayout] = useState<ComputedLayout | null>(null);
  const layoutSeqRef = useRef(0);
  const reloadingConflictsRef = useRef<Set<string>>(new Set());

  const mergedChrome = useMemo<LayoutChrome>(
    () => ({ ...DEFAULT_LAYOUT_CHROME, ...chrome }),
    [chrome],
  );

  // Observe main stage container dimensions via ResizeObserver for Rust layout computation.
  useEffect(() => {
    const el = stageHostRef.current;
    if (!el) return;

    const updateFromRect = (width: number, height: number) => {
      if (width > 0 && height > 0) {
        setStageBounds((prev) =>
          Math.abs(prev.width - width) < 0.5 && Math.abs(prev.height - height) < 0.5
            ? prev
            : { x: 0, y: 0, width, height },
        );
      }
    };

    const rect = el.getBoundingClientRect?.();
    if (rect) {
      updateFromRect(rect.width, rect.height);
    }

    if (typeof ResizeObserver === "undefined") return;
    const observer = new ResizeObserver((entries) => {
      const entry = entries[0];
      if (!entry) return;
      updateFromRect(entry.contentRect.width, entry.contentRect.height);
    });
    observer.observe(el);
    return () => observer.disconnect();
  }, []);

  const activeTab: WorkspaceTab | null =
    workspace.tabs[workspace.active_tab_id] ??
    Object.values(workspace.tabs)[0] ??
    null;

  // Recompute workspace layout from Rust solver whenever active tab tree or container bounds change.
  useEffect(() => {
    if (!activeTab || workspace.active_fixed_entry) return;
    const seq = layoutSeqRef.current + 1;
    layoutSeqRef.current = seq;

    const result = client.computeWorkspaceLayout(stageBounds, mergedChrome);
    if (result && typeof (result as Promise<ComputedLayout>).then === "function") {
      void (result as Promise<ComputedLayout>).then((resolved) => {
        if (layoutSeqRef.current === seq) {
          setComputedLayout(resolved);
        }
      });
    } else {
      setComputedLayout(result as ComputedLayout);
    }
  }, [
    activeTab,
    client,
    mergedChrome,
    stageBounds,
    workspace.active_fixed_entry,
    workspace.active_tab_id,
    workspace.tabs,
  ]);

  // Sidebar tab summaries partitioned cleanly into 3 pin tiers + fixed bottom with live Jobs badge.
  const iconOnlyTabs = useMemo(
    () =>
      workspace.icon_only_tabs
        .map((id) => workspace.tabs[id])
        .filter((t): t is WorkspaceTab => t !== undefined)
        .map(buildTabSummary),
    [workspace.icon_only_tabs, workspace.tabs],
  );
  const normalTabs = useMemo(
    () =>
      workspace.normal_tabs
        .map((id) => workspace.tabs[id])
        .filter((t): t is WorkspaceTab => t !== undefined)
        .map(buildTabSummary),
    [workspace.normal_tabs, workspace.tabs],
  );
  const unpinnedTabs = useMemo(
    () =>
      workspace.unpinned_tabs
        .map((id) => workspace.tabs[id])
        .filter((t): t is WorkspaceTab => t !== undefined)
        .map(buildTabSummary),
    [workspace.tabs, workspace.unpinned_tabs],
  );

  const fixedBottom = useMemo<readonly FixedBottomEntry[]>(() => {
    const base =
      workspace.fixed_bottom.length > 0
        ? workspace.fixed_bottom
        : [
            { kind: "routes" as const, title: "Routes" },
            { kind: "jobs" as const, title: "Activity", jobs_badge: activity.badge },
          ];
    return base.map((entry) =>
      entry.kind === "jobs" ? { ...entry, jobs_badge: activity.badge } : entry,
    );
  }, [activity.badge, workspace.fixed_bottom]);

  const editorModalOpen =
    editor !== null && editor.phase.phase !== "cancelled" && editor.phase.phase !== "saved";

  const activeTabPanes = useMemo(
    () => (activeTab ? collectPanes(activeTab.root) : []),
    [activeTab],
  );

  const panesById = useMemo(() => {
    const map = new Map<string, Pane>();
    for (const pane of activeTabPanes) {
      map.set(pane.pane_id, pane);
    }
    return map;
  }, [activeTabPanes]);

  const activeTabIsSplit = Boolean(
    activeTab &&
      (activeTab.kind.kind === "split" ||
        activeTab.root.node === "split" ||
        activeTabPanes.length > 1),
  );

  const providerDescriptors = useMemo(
    () =>
      subscriptions.groups.map((g) => ({
        provider_id: g.provider_id,
        label: g.label,
      })),
    [subscriptions.groups],
  );

  const effectiveLayout = useMemo(() => {
    if (!activeTab) return null;
    if (computedLayout) {
      const allPresent = activeTabPanes.every((p) => p.pane_id in computedLayout.panes);
      if (allPresent) return computedLayout;
    }
    return buildFallbackLayout(activeTab, stageBounds, mergedChrome);
  }, [activeTab, activeTabPanes, computedLayout, mergedChrome, stageBounds]);

  const isPaneVisibleInLayout = useCallback(
    (paneId: string): boolean => {
      if (!effectiveLayout) return true;
      const paneLayout = effectiveLayout.panes[paneId];
      if (!paneLayout) return false;
      return !paneLayout.degradation.stacked_hidden;
    },
    [effectiveLayout],
  );

  const dispatchAuthoritativeWorkRating = useCallback(
    async (
      workId: string,
      input: WorkRatingInput,
      preferredContext?: Partial<WorkRatingContext>,
    ) => {
      if (!capabilities.canWriteLibrary || capabilities.readOnlyCeiling) return;
      if (actionCenter.read_only_ceiling) return;

      let ctx: WorkRatingContext | null = null;
      if (
        preferredContext &&
        hasNonEmptyVersion(preferredContext.expected_version) &&
        preferredContext.previous_rating100 !== undefined
      ) {
        ctx = {
          work_id: workId,
          expected_version: normalizeItemVersion(preferredContext.expected_version),
          previous_rating100: preferredContext.previous_rating100,
          ...(preferredContext.binding_id !== undefined
            ? { binding_id: preferredContext.binding_id }
            : {}),
          ...(preferredContext.active_filter_may_exclude !== undefined
            ? { active_filter_may_exclude: preferredContext.active_filter_may_exclude }
            : {}),
        };
      } else {
        ctx = await lookupAuthoritativeWorkRatingContext(client, activeTabPanes, workId);
      }

      // Strictly refuse blind rating writes without authoritative OCC expected_version!
      if (!ctx || !hasNonEmptyVersion(ctx.expected_version)) {
        return;
      }

      await client.dispatchActionCenter({
        kind: "rate_work",
        command_id: generateUuidV7(),
        work_id: workId,
        binding_id: ctx.binding_id ?? null,
        expected_version: ctx.expected_version,
        previous_rating100: ctx.previous_rating100,
        input,
        active_filter_may_exclude: ctx.active_filter_may_exclude ?? false,
      });
    },
    [
      actionCenter.read_only_ceiling,
      activeTabPanes,
      capabilities.canWriteLibrary,
      capabilities.readOnlyCeiling,
      client,
    ],
  );

  const handleOpenBatchWorks = useCallback(
    async (workIds: readonly string[], fileIds: readonly string[], batch: ViewThisBatchState) => {
      const batchTabId = `batch:${batch.run_command_id}`;
      // Let Rust WorkspaceSession allocate the authoritative `vs-N` session_id via `add_view_tab`!
      await client.dispatchWorkspace({
        kind: "add_view_tab",
        tab_id: batchTabId,
        view_id: batchTabId,
        title: `Batch (${batch.run_command_id})`,
        layout: "list",
        select: true,
      });

      const updatedWs = client.workspaceStore.getSnapshot();
      const targetTab =
        updatedWs.tabs[batchTabId] ??
        updatedWs.tabs[updatedWs.active_tab_id] ??
        Object.values(updatedWs.tabs).find(
          (tab) => tab.kind.kind === "independent" && tab.kind.view_id === batchTabId,
        );
      const allocatedViewPane = targetTab
        ? collectPanes(targetTab.root).find((p) => p.kind.kind === "view")
        : undefined;
      if (!allocatedViewPane || allocatedViewPane.kind.kind !== "view") {
        return;
      }

      await client.openBatchView(allocatedViewPane.kind.session_id, {
        run_command_id: batch.run_command_id,
        work_ids: workIds,
        batch_member_ids: fileIds,
        pending_sync_file_ids: batch.sync_lag_file_ids,
        has_pending_sync: batch.sync_lag_file_ids.length > 0,
      });
    },
    [client],
  );

  // Global keyboard shortcuts respecting IME composition, editable inputs, and layout visibility:
  // - Cmd/Ctrl+F: focuses search input in active VISIBLE view pane
  // - Esc: close editor modal -> exit active pane search WITHOUT closing split tab
  // - Focused VISIBLE player pane: Space (play/pause), Up/Down (prev/next Work), Left/Right
  //   (prev/next Member), 1-5 / 0 (rate/clear focused player's Work using authoritative OCC version!)
  // - Focused VISIBLE view pane: 1-5 / 0 (rate/clear selected row using authoritative OCC version!)
  useEffect(() => {
    const focusSearchInputForPane = (paneId: string) => {
      const root = shellRootRef.current;
      if (!root) return;
      const input = root.querySelector(
        `[data-testid="workspace-view-pane-${paneId}"] [data-testid="view-search-input"]`,
      ) as HTMLInputElement | null;
      input?.focus?.();
    };

    const handleDocumentKeyDown = (event: globalThis.KeyboardEvent) => {
      if (event.defaultPrevented) return;
      if (event.isComposing) return;

      const key = event.key;
      const lower = key.toLowerCase();

      // Esc closes modal first, then exits active search without closing split tab.
      if (key === "Escape") {
        if (editorModalOpen) {
          event.preventDefault();
          void client.closeViewEditor();
          return;
        }
        if (isEditableEventTarget(event.target)) return;
        if (activeTab && !workspace.active_fixed_entry) {
          const focused = workspace.focused_pane_id
            ? findPaneInTree(activeTab.root, workspace.focused_pane_id)
            : null;
          const candidateViewPane =
            focused?.kind.kind === "view" && isPaneVisibleInLayout(focused.pane_id)
              ? focused
              : activeTabPanes.find(
                  (p) => p.kind.kind === "view" && isPaneVisibleInLayout(p.pane_id),
                ) ?? null;
          if (candidateViewPane && candidateViewPane.kind.kind === "view") {
            const viewSnap = client.getViewStore(candidateViewPane.kind.session_id).getSnapshot();
            if (viewSnap.search.is_active || viewSnap.search.input_expanded) {
              event.preventDefault();
              void client.dispatchView(candidateViewPane.kind.session_id, {
                kind: "exit_search",
              });
            }
          }
        }
        return;
      }

      if (isEditableEventTarget(event.target)) return;

      // Cmd/Ctrl+F focuses active VISIBLE view pane search input.
      if ((event.metaKey || event.ctrlKey) && lower === "f") {
        if (!activeTab || workspace.active_fixed_entry || editorModalOpen) return;
        const focused = workspace.focused_pane_id
          ? findPaneInTree(activeTab.root, workspace.focused_pane_id)
          : null;
        const targetViewPane =
          focused?.kind.kind === "view" && isPaneVisibleInLayout(focused.pane_id)
            ? focused
            : activeTabPanes.find(
                (p) => p.kind.kind === "view" && isPaneVisibleInLayout(p.pane_id),
              ) ?? null;
        if (targetViewPane && targetViewPane.kind.kind === "view") {
          const viewSnap = client.getViewStore(targetViewPane.kind.session_id).getSnapshot();
          if (viewSnap.capabilities.can_search) {
            event.preventDefault();
            if (viewSnap.search.input_expanded) {
              focusSearchInputForPane(targetViewPane.pane_id);
            } else {
              void client
                .dispatchView(targetViewPane.kind.session_id, { kind: "enter_search" })
                .then(() => {
                  focusSearchInputForPane(targetViewPane.pane_id);
                });
            }
          }
        }
        return;
      }

      if (event.metaKey || event.ctrlKey || event.altKey) return;
      if (!activeTab || workspace.active_fixed_entry || editorModalOpen) return;

      const focusedPane = workspace.focused_pane_id
        ? findPaneInTree(activeTab.root, workspace.focused_pane_id)
        : null;

      // Never route shortcuts to a stacked-hidden pane!
      if (!focusedPane || !isPaneVisibleInLayout(focusedPane.pane_id)) {
        return;
      }

      // Focused visible player shortcuts: Space, Arrows, and 1-5/0 rating focused player's Work!
      if (focusedPane.kind.kind === "media") {
        const mediaPaneId = focusedPane.pane_id;
        if (key === " " || event.code === "Space") {
          event.preventDefault();
          void client.dispatchMediaStage(mediaPaneId, { kind: "toggle_play_pause" });
          return;
        }
        if (key === "ArrowUp") {
          event.preventDefault();
          void client.dispatchMediaStage(mediaPaneId, { kind: "navigate_prev_work" });
          return;
        }
        if (key === "ArrowDown") {
          event.preventDefault();
          void client.dispatchMediaStage(mediaPaneId, { kind: "navigate_next_work" });
          return;
        }
        if (key === "ArrowLeft") {
          event.preventDefault();
          void client.dispatchMediaStage(mediaPaneId, { kind: "navigate_prev_item" });
          return;
        }
        if (key === "ArrowRight") {
          event.preventDefault();
          void client.dispatchMediaStage(mediaPaneId, { kind: "navigate_next_item" });
          return;
        }
        if ((key >= "1" && key <= "5") || key === "0") {
          if (!capabilities.canWriteLibrary || capabilities.readOnlyCeiling) return;
          const stageSnap = client.getMediaStageStore(mediaPaneId).getSnapshot();
          const workId =
            stageSnap.current_target?.work_id ?? focusedPane.kind.binding?.work_id ?? null;
          if (!workId) return;
          event.preventDefault();
          void dispatchAuthoritativeWorkRating(
            workId,
            key === "0" ? { kind: "clear" } : { kind: "stars", stars: Number(key) },
          );
        }
        return;
      }

      // Focused visible view pane rating shortcut fallback
      if (focusedPane.kind.kind === "view" && ((key >= "1" && key <= "5") || key === "0")) {
        if (!capabilities.canWriteLibrary || capabilities.readOnlyCeiling) return;
        const viewSnap = client.getViewStore(focusedPane.kind.session_id).getSnapshot();
        if (!viewSnap.capabilities.can_rate || viewSnap.read_only_ceiling) return;
        const selected = findSelectedRowInView(viewSnap);
        if (!selected?.work_id) return;
        event.preventDefault();
        void dispatchAuthoritativeWorkRating(
          selected.work_id,
          key === "0" ? { kind: "clear" } : { kind: "stars", stars: Number(key) },
          {
            ...(hasNonEmptyVersion(selected.work_version)
              ? {
                  expected_version: normalizeItemVersion(selected.work_version),
                  previous_rating100: selected.current_rating100 ?? null,
                }
              : {}),
            binding_id: selected.binding?.binding_id ?? null,
          },
        );
      }
    };

    if (typeof document !== "undefined") {
      document.addEventListener("keydown", handleDocumentKeyDown);
      return () => document.removeEventListener("keydown", handleDocumentKeyDown);
    }
    return undefined;
  }, [
    activeTab,
    activeTabPanes,
    capabilities.canWriteLibrary,
    capabilities.readOnlyCeiling,
    client,
    dispatchAuthoritativeWorkRating,
    editorModalOpen,
    isPaneVisibleInLayout,
    workspace.active_fixed_entry,
    workspace.focused_pane_id,
  ]);

  const syncStatus = latestSyncStatus(connection);

  const isSubscriptionsTab = Boolean(
    !workspace.active_fixed_entry &&
      activeTab &&
      activeTab.kind.kind === "independent" &&
      activeTab.kind.view_id === "subscriptions" &&
      activeTab.root.node === "leaf",
  );

  const renderSplitPane = useCallback(
    (paneRect: ComputedLayout["panes"][string], _meta: SplitPaneRenderMeta) => {
      if (!activeTab) return null;
      const pane = panesById.get(paneRect.pane_id);
      if (!pane) return null;

      if (pane.kind.kind === "media") {
        return (
          <WorkspaceMediaPane
            client={client}
            tabId={activeTab.tab_id}
            paneId={pane.pane_id}
            mediaState={pane.kind}
            isActiveAudio={workspace.active_audio_pane_id === pane.pane_id}
            renderMediaSurface={renderMediaSurface}
          />
        );
      }

      return (
        <WorkspaceViewPane
          client={client}
          tabId={activeTab.tab_id}
          paneId={pane.pane_id}
          viewState={pane.kind}
          activeTabPanes={activeTabPanes}
          paneWidth={paneRect.content_frame.width}
          paneHeight={paneRect.content_frame.height}
          isSplitTab={activeTabIsSplit}
          capabilities={capabilities}
          actionCenter={actionCenter}
          onRateWorkAuthoritative={dispatchAuthoritativeWorkRating}
          {...(renderRowThumbnail ? { renderRowThumbnail } : {})}
          {...(renderInspectorThumbnail ? { renderInspectorThumbnail } : {})}
        />
      );
    },
    [
      actionCenter,
      activeTab,
      activeTabIsSplit,
      activeTabPanes,
      capabilities,
      client,
      dispatchAuthoritativeWorkRating,
      panesById,
      renderInspectorThumbnail,
      renderMediaSurface,
      renderRowThumbnail,
      workspace.active_audio_pane_id,
    ],
  );

  const canReconcileOuterSaveAs = Boolean(
    editor?.pending_save_as &&
      capabilities.canWriteViews &&
      !capabilities.readOnlyCeiling &&
      editor.permissions.can_write_views &&
      editor.phase.phase !== "saving",
  );

  return (
    <div
      ref={shellRootRef}
      className={className ? `trove-workspace-shell ${className}` : "trove-workspace-shell"}
      data-testid="workspace-shell"
      data-host-kind={client.hostKind}
      data-active-tab={workspace.active_tab_id}
      data-active-fixed={workspace.active_fixed_entry ?? ""}
      data-focused-pane={workspace.focused_pane_id ?? ""}
    >
      {/* Left 3-tier Pin Sidebar + Fixed Bottom Routes & Activity */}
      <SidebarNav
        iconOnlyTabs={iconOnlyTabs}
        normalTabs={normalTabs}
        unpinnedTabs={unpinnedTabs}
        fixedBottom={fixedBottom}
        activeTabId={workspace.active_fixed_entry ? null : workspace.active_tab_id}
        activeFixedEntry={workspace.active_fixed_entry ?? null}
        onSelectTab={(tabId) => {
          void client.dispatchWorkspace({ kind: "select_tab", tab_id: tabId });
        }}
        onSelectFixedBottom={(entry) => {
          void client.dispatchWorkspace({ kind: "select_fixed_bottom", entry });
        }}
        onCloseTab={(tabId) => {
          void client.dispatchWorkspace({ kind: "close_tab", tab_id: tabId });
        }}
        onMoveTab={(tabId, targetPinState, targetIndex) => {
          void client.dispatchWorkspace({
            kind: "set_tab_pin_state",
            tab_id: tabId,
            pin_state: targetPinState,
            target_index: targetIndex,
          });
        }}
        onCyclePinState={(tabId, nextPinState) => {
          void client.dispatchWorkspace({
            kind: "set_tab_pin_state",
            tab_id: tabId,
            pin_state: nextPinState,
            target_index: null,
          });
        }}
        className="trove-workspace-sidebar"
      />

      {/* Right Main Column: compact status/action bar + active stage */}
      <div className="trove-workspace-main">
        <ActionBarPanel
          snapshot={actionCenter}
          syncStatus={syncStatus}
          className="trove-workspace-actionbar"
          onIntent={(intent) => {
            void client.dispatchActionCenter(intent);
          }}
          onReloadConflict={(record) => {
            if (reloadingConflictsRef.current.has(record.command_id)) return;
            reloadingConflictsRef.current.add(record.command_id);

            void (async () => {
              try {
                const refreshPromises: Promise<void>[] = [];
                const refreshedSessions: string[] = [];

                if (activeTab) {
                  for (const pane of activeTabPanes) {
                    if (pane.kind.kind === "view") {
                      refreshedSessions.push(pane.kind.session_id);
                      refreshPromises.push(
                        client.dispatchView(pane.kind.session_id, { kind: "apply_refresh" }),
                      );
                      const insp = client.getInspectorStore(pane.pane_id).getSnapshot();
                      if (insp.target) {
                        refreshPromises.push(
                          client.dispatchInspector(pane.pane_id, {
                            kind: "select",
                            target: insp.target,
                          }),
                        );
                      }
                    }
                  }
                }

                await Promise.all(refreshPromises);

                // Keep conflict banner visible if any refreshed view reported a refresh error!
                const anyRefreshError = refreshedSessions.some((sid) => {
                  const snap = client.getViewStore(sid).getSnapshot();
                  return snap.last_refresh_error != null || snap.phase.phase === "error";
                });
                if (anyRefreshError) {
                  return;
                }

                await client.dispatchActionCenter({
                  kind: "dismiss_settled",
                  command_id: record.command_id,
                });
              } catch {
                // Refresh failed — keep the conflict banner visible so stale state is never hidden!
              } finally {
                reloadingConflictsRef.current.delete(record.command_id);
              }
            })();
          }}
        />

        {editor?.pending_save_as && !editorModalOpen && (
          <div
            className="trove-banner"
            data-tone="warning"
            role="status"
            data-testid="workspace-pending-save-as-banner"
          >
            <span>
              Pending Save As "{editor.pending_save_as.new_name}" awaiting reconciliation.
            </span>
            <CapabilityButton
              allowed={canReconcileOuterSaveAs}
              disabledReason={
                !capabilities.canWriteViews ||
                capabilities.readOnlyCeiling ||
                !editor.permissions.can_write_views
                  ? (capabilities.disabledReasons?.viewWrite ??
                    "Read-only permission: cannot reconcile pending Save As")
                  : "Save operation currently in progress"
              }
              variant="primary"
              data-testid="workspace-reconcile-save-as-button"
              onClick={() => {
                if (!canReconcileOuterSaveAs) return;
                void client.reconcilePendingSaveAs();
              }}
            >
              Reconcile Save As
            </CapabilityButton>
          </div>
        )}

        <main
          ref={stageHostRef}
          className="trove-workspace-stage"
          data-testid="workspace-stage"
        >
          {workspace.active_fixed_entry === "routes" ? (
            <div className="trove-workspace-scroll-page">
              <RoutesPanel
                snapshot={routes}
                providers={providerDescriptors}
                canManageRoutes={capabilities.canManageRoutes && !capabilities.readOnlyCeiling}
                {...(capabilities.disabledReasons?.routes !== undefined
                  ? { manageDisabledReason: capabilities.disabledReasons.routes }
                  : {})}
                onIntent={(intent) => {
                  void client.dispatchRoutes(intent);
                }}
              />
            </div>
          ) : workspace.active_fixed_entry === "jobs" ? (
            <div className="trove-workspace-scroll-page">
              <JobsActivityPanel
                snapshot={activity}
                connection={connection}
                canControlJobs={capabilities.canControlJobs && !capabilities.readOnlyCeiling}
                {...(capabilities.disabledReasons?.jobControl !== undefined
                  ? { controlDisabledReason: capabilities.disabledReasons.jobControl }
                  : {})}
                canOpenBatchWorks={capabilities.canReadLibrary}
                onOpenBatchWorks={(workIds, fileIds, batch) => {
                  void handleOpenBatchWorks(workIds, fileIds, batch);
                }}
                onIntent={(intent) => {
                  void client.dispatchActivity(intent);
                }}
              />
            </div>
          ) : isSubscriptionsTab ? (
            <div className="trove-workspace-scroll-page">
              <SubscriptionsPanel
                snapshot={subscriptions}
                routes={routes}
                canManageSubscriptions={
                  capabilities.canManageSubscriptions && !capabilities.readOnlyCeiling
                }
                {...(capabilities.disabledReasons?.subscriptions !== undefined
                  ? { manageDisabledReason: capabilities.disabledReasons.subscriptions }
                  : {})}
                canControlJobs={capabilities.canControlJobs && !capabilities.readOnlyCeiling}
                {...(capabilities.disabledReasons?.jobControl !== undefined
                  ? { controlDisabledReason: capabilities.disabledReasons.jobControl }
                  : {})}
                onOpenJobActivity={() => {
                  void client.dispatchWorkspace({ kind: "select_fixed_bottom", entry: "jobs" });
                }}
                onViewBatch={(runCommandId) => {
                  void client.dispatchActivity({
                    kind: "open_view_this_batch",
                    run_command_id: runCommandId,
                  });
                  void client.dispatchWorkspace({ kind: "select_fixed_bottom", entry: "jobs" });
                }}
                onCancelActiveJob={(runCommandId) => {
                  void client.dispatchActivity({
                    kind: "cancel_job",
                    run_command_id: runCommandId,
                  });
                }}
                onIntent={(intent) => {
                  void client.dispatchSubscriptions(intent);
                }}
              />
            </div>
          ) : activeTab && effectiveLayout ? (
            <SplitPaneTree
              layout={effectiveLayout}
              root={activeTab.root}
              focusedPaneId={workspace.focused_pane_id}
              maximizedPaneId={activeTab.maximized_pane_id ?? null}
              renderPane={renderSplitPane}
              getPaneTitle={(paneId) => {
                const pane = panesById.get(paneId);
                if (!pane) return paneId;
                if (pane.kind.kind === "media") {
                  return pane.kind.binding?.title ?? "Media Player";
                }
                return pane.kind.context.view_id;
              }}
              onCommitRatio={(splitId, ratio) => {
                void client.dispatchWorkspace({
                  kind: "resize_split",
                  tab_id: activeTab.tab_id,
                  split_id: splitId,
                  ratio,
                  commit: true,
                });
              }}
              onEqualizeSplits={() => {
                void client.dispatchWorkspace({
                  kind: "equalize_splits",
                  tab_id: activeTab.tab_id,
                });
              }}
              onSelectStackedPane={(splitId, paneId) => {
                // Rust `SelectStackedPane` does NOT update `focused_pane_id`; pair with `focus_pane`
                // so keyboard shortcuts never stay trapped on a now-hidden stacked pane!
                void client.dispatchWorkspace({
                  kind: "select_stacked_pane",
                  tab_id: activeTab.tab_id,
                  split_id: splitId,
                  pane_id: paneId,
                });
                void client.dispatchWorkspace({
                  kind: "focus_pane",
                  tab_id: activeTab.tab_id,
                  pane_id: paneId,
                });
              }}
              onToggleMaximize={(paneId) => {
                if (activeTab.maximized_pane_id === paneId) {
                  void client.dispatchWorkspace({
                    kind: "restore_maximized_pane",
                    tab_id: activeTab.tab_id,
                  });
                } else {
                  void client.dispatchWorkspace({
                    kind: "maximize_pane",
                    tab_id: activeTab.tab_id,
                    pane_id: paneId,
                  });
                  void client.dispatchWorkspace({
                    kind: "focus_pane",
                    tab_id: activeTab.tab_id,
                    pane_id: paneId,
                  });
                }
              }}
              onFocusPane={(paneId) => {
                void client.dispatchWorkspace({
                  kind: "focus_pane",
                  tab_id: activeTab.tab_id,
                  pane_id: paneId,
                });
              }}
              onDropPane={(sourcePaneId: string, targetPaneId: string, zone: PaneDropZone) => {
                if (zone === "center") {
                  void client.dispatchWorkspace({
                    kind: "merge_pane_to_center",
                    source_tab_id: activeTab.tab_id,
                    source_pane_id: sourcePaneId,
                    target_tab_id: activeTab.tab_id,
                    target_pane_id: targetPaneId,
                  });
                } else {
                  void client.dispatchWorkspace({
                    kind: "split_pane_at_edge",
                    source_tab_id: activeTab.tab_id,
                    source_pane_id: sourcePaneId,
                    target_tab_id: activeTab.tab_id,
                    target_pane_id: targetPaneId,
                    edge: zone,
                  });
                }
              }}
              ariaLabel={`${activeTab.title} workspace panes`}
            />
          ) : (
            <EmptyState
              kind="empty"
              title="No active workspace tab"
              description="Select a view from the sidebar to begin."
            />
          )}
        </main>
      </div>

      {/* ViewEditor Drawer / Modal Overlay */}
      {editorModalOpen && editor && (
        <div
          className="trove-modal-backdrop"
          role="dialog"
          aria-modal="true"
          aria-label="Edit view"
          data-testid="workspace-view-editor-modal"
        >
          <div className="trove-modal-drawer">
            <ViewEditorPanel
              snapshot={editor}
              onReconcilePendingSaveAs={() => {
                void client.reconcilePendingSaveAs();
              }}
              onIntent={(intent) => {
                if (intent.kind === "cancel") {
                  void client.closeViewEditor();
                } else {
                  void client.dispatchViewEditor(intent);
                }
              }}
            />
          </div>
        </div>
      )}
    </div>
  );
}
