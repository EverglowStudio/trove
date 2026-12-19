/**
 * Unified Web Library & Rating Workspace powered by `@trove/components`,
 * `@trove/panels`, and the Dedicated Web Worker (`TroveUiWorkerClient`).
 *
 * Strictly snapshot-driven: all WASM execution, OPFS SQLite access, and
 * HTTPS peer queries remain inside the Dedicated Web Worker.
 */

import { useCallback, useMemo, useState } from "react";
import {
  CapabilityButton,
  StatusBadge,
  useSnapshotStore,
} from "@trove/components";
import type { StarRating } from "@trove/components";
import {
  JobsActivityPanel,
  normalizeItemVersion,
  RatingWorkspacePanel,
} from "@trove/panels";
import type {
  ActionIntent,
  ActivityIntent,
  AppPredicate,
  InspectorIntent,
  InspectorMemberSummary,
  InspectorSnapshot,
  ItemVersion,
  RatingFilterMode,
  ViewEditorIntent,
  ViewIntent,
  ViewRow,
  ViewSpec,
} from "@trove/panels";
import {
  applyWebEditorCapabilityGating,
  applyWebViewCapabilityGating,
  buildWebToolbarActions,
  sanitizeConnectionSyncCommits,
  WEB_CAPABILITY_REASONS,
} from "../capabilities.ts";
import type { LibraryBootstrap } from "../library/bootstrap.ts";
import type { TroveUiWorkerClient } from "../worker/client.ts";

export interface WebWorkspaceViewProps {
  readonly client: TroveUiWorkerClient;
  readonly remoteBootstrap?: LibraryBootstrap | null;
  readonly onOpenMediaRow?: (row: ViewRow) => void | Promise<void>;
  readonly onOpenMember?: (member: InspectorMemberSummary) => void | Promise<void>;
  readonly onSwitchToMediaStage?: () => void;
  readonly defaultShowActivity?: boolean;
  readonly compact?: boolean;
}

interface FrozenRatingTarget {
  readonly workId: string;
  readonly expectedVersion: ItemVersion;
  readonly previousRating100: number | null;
  readonly bindingId: string | null;
}

const RATING_TARGET_NOT_READY_MESSAGE =
  "Select this Work and wait for Inspector details to finish loading before rating.";

function resolveInspectorWorkId(inspector: InspectorSnapshot): string | null {
  if (inspector.phase.phase !== "ready" || !inspector.detail) return null;
  const disambiguation = inspector.detail.disambiguation;
  if (disambiguation.kind === "single_work") {
    return disambiguation.work_id;
  }
  if (disambiguation.kind === "ambiguous_multi_work") {
    return disambiguation.chosen_work_id ?? null;
  }
  return null;
}

/**
 * P0 #8: Resolve a frozen rating target strictly from the matching loaded
 * Inspector snapshot so keyboard shortcuts NEVER submit `expected_version: null`
 * and NEVER borrow `previous_rating100` from a different Work.
 */
function resolveFrozenRatingTarget(
  workId: string,
  inspector: InspectorSnapshot,
  passedExpectedVersion?: ItemVersion | null,
): FrozenRatingTarget | null {
  if (inspector.phase.phase !== "ready" || !inspector.detail || !inspector.can_rate) {
    return null;
  }
  const loadedWorkId = resolveInspectorWorkId(inspector);
  if (loadedWorkId !== workId) {
    return null;
  }

  const rawVersion = passedExpectedVersion ?? inspector.detail.expected_version ?? null;
  if (rawVersion == null) {
    return null;
  }
  const normalizedVersion = normalizeItemVersion(rawVersion);
  if (normalizedVersion.length === 0) {
    return null;
  }

  let previousRating100: number | null = inspector.detail.rating100 ?? null;
  if (inspector.detail.disambiguation.kind === "ambiguous_multi_work") {
    const candidate = inspector.detail.disambiguation.candidates.find(
      (c) => c.work_id === workId,
    );
    if (candidate && candidate.rating100 !== undefined) {
      previousRating100 = candidate.rating100 ?? null;
    }
  }

  return {
    workId,
    expectedVersion: normalizedVersion,
    previousRating100,
    bindingId: inspector.target?.binding_id ?? null,
  };
}

function buildRatingFilterPredicate(mode: RatingFilterMode): AppPredicate | null {
  switch (mode) {
    case "all":
      return null;
    case "unrated":
      return { field: "work.rating100", op: "missing" };
    case "rated":
      return { field: "work.rating100", op: "present" };
    case "min_4_stars":
      return { field: "work.rating100", op: "gte", value: 80 };
  }
}

function buildRatingFilterSpec(mode: RatingFilterMode, currentTitle: string): ViewSpec {
  const labels: Readonly<Record<RatingFilterMode, string>> = {
    all: currentTitle || "Recent Imports",
    unrated: "Unrated Works",
    rated: "Rated Works",
    min_4_stars: "At least 4★ Works",
  };
  return {
    version: 1,
    name: labels[mode],
    source: { kind: "Works" },
    query: {
      where: buildRatingFilterPredicate(mode),
      groups: [],
      orders: [
        { scope: [], kind: { kind: "field", field: "work.rating100", direction: "desc" } },
        { scope: [], kind: { kind: "field", field: "work.latestImport", direction: "desc" } },
        { scope: [], kind: { kind: "field", field: "work.title", direction: "asc" } },
      ],
    },
    presentation: {
      layout: "list",
      fields: [
        { key: "work.title", format: "text" },
        { key: "work.rating100", format: "rating" },
        { key: "work.mediaCount", format: "number" },
        { key: "work.latestImport", format: "date" },
      ],
      inspector: ["work.source", "work.latestImport", "work.members"],
    },
    actions: [{ key: "work.rate", scope: "row", input: "stars" }],
    mount: null,
  };
}

export function WebWorkspaceView({
  client,
  remoteBootstrap = null,
  onOpenMediaRow,
  onOpenMember,
  onSwitchToMediaStage,
  defaultShowActivity = true,
  compact = false,
}: WebWorkspaceViewProps) {
  const status = useSnapshotStore(client.statusStore);
  const rawConnection = useSnapshotStore(client.connectionStore);
  const rawView = useSnapshotStore(client.viewStore);
  const inspector = useSnapshotStore(client.inspectorStore);
  const actions = useSnapshotStore(client.actionCenterStore);
  const rawEditor = useSnapshotStore(client.viewEditorStore);
  const activity = useSnapshotStore(client.activityStore);

  const [ratingFilter, setRatingFilter] = useState<RatingFilterMode>("all");
  const [showRemoteForm, setShowRemoteForm] = useState(false);
  const [remoteWorkspaceId, setRemoteWorkspaceId] = useState(
    remoteBootstrap?.workspaceId ?? "default",
  );
  const [remoteUrl, setRemoteUrl] = useState(remoteBootstrap?.url ?? "https://localhost:8443");
  const [remoteToken, setRemoteToken] = useState(remoteBootstrap?.token ?? "");
  const [remoteManagementToken, setRemoteManagementToken] = useState("");
  const [remoteReadOnly, setRemoteReadOnly] = useState(false);
  const [remoteMgmtAuth, setRemoteMgmtAuth] = useState(false);
  const [opfsStorageKey, setOpfsStorageKey] = useState("trove-web-opfs");
  const [localError, setLocalError] = useState<string | null>(null);

  const matrix = status.capabilities;

  // P1 #16: Strip any non-authoritative remote_confirmed commit records lacking
  // an explicit watermark before passing connection snapshots to shared panels.
  const connection = useMemo(
    () => sanitizeConnectionSyncCommits(rawConnection),
    [rawConnection],
  );
  const gatedView = useMemo(
    () => applyWebViewCapabilityGating(rawView, matrix),
    [rawView, matrix],
  );
  const gatedEditor = useMemo(
    () => (rawEditor ? applyWebEditorCapabilityGating(rawEditor, matrix) : null),
    [rawEditor, matrix],
  );
  const toolbarActions = useMemo(() => buildWebToolbarActions(matrix), [matrix]);

  const runWorkerCall = useCallback((op: Promise<unknown>) => {
    setLocalError(null);
    void op.catch((error: unknown) => {
      setLocalError(error instanceof Error ? error.message : String(error));
    });
  }, []);

  const handleViewIntent = useCallback(
    (intent: ViewIntent) => {
      if (intent.kind === "select") {
        runWorkerCall(client.dispatchView(intent));
        const row = gatedView.rows.find((r) => r.row_id === intent.row_id);
        if (row) {
          runWorkerCall(
            client.dispatchInspector({
              kind: "select",
              target: {
                row_id: row.row_id,
                item_id: row.item_id ?? null,
                work_id: row.work_id ?? null,
                artifact_id: row.binding?.artifact_id ?? null,
                binding_id: row.binding?.binding_id ?? null,
                file_id: row.binding?.file_id ?? row.media_ref?.file_id ?? null,
                expected_hash: row.binding?.expected_hash ?? row.media_ref?.expected_hash ?? null,
                expected_size: row.binding?.expected_size ?? row.media_ref?.expected_size ?? null,
              },
            }),
          );
        } else if (intent.row_id === null) {
          runWorkerCall(client.dispatchInspector({ kind: "clear" }));
        }
        return;
      }
      if (intent.kind === "refresh") {
        // P1 #12: Translate UI refresh intent to Rust's exact `apply_refresh`.
        runWorkerCall(client.dispatchView({ kind: "apply_refresh" }));
        return;
      }
      if (intent.kind === "open_media") {
        if (!matrix.playback.allowed) {
          setLocalError(matrix.playback.reason ?? "Media playback is unavailable");
          return;
        }
        const row = gatedView.rows.find((r) => r.row_id === intent.row_id);
        if (row && onOpenMediaRow) {
          runWorkerCall(Promise.resolve().then(() => onOpenMediaRow(row)));
          return;
        }
      }
      runWorkerCall(client.dispatchView(intent));
    },
    [client, gatedView.rows, matrix.playback.allowed, matrix.playback.reason, onOpenMediaRow, runWorkerCall],
  );

  const handleInspectorIntent = useCallback(
    (intent: InspectorIntent) => {
      runWorkerCall(client.dispatchInspector(intent));
    },
    [client, runWorkerCall],
  );

  const handleActionIntent = useCallback(
    (intent: ActionIntent) => {
      runWorkerCall(client.dispatchAction(intent));
    },
    [client, runWorkerCall],
  );

  const handleActivityIntent = useCallback(
    (intent: ActivityIntent) => {
      if (!matrix.activityAvailable) {
        setLocalError(matrix.activity.reason ?? WEB_CAPABILITY_REASONS.ACTIVITY_UNAVAILABLE);
        return;
      }
      runWorkerCall(client.dispatchActivity(intent));
    },
    [client, matrix.activity.reason, matrix.activityAvailable, runWorkerCall],
  );

  const handleEditorIntent = useCallback(
    (intent: ViewEditorIntent) => {
      if (intent.kind === "cancel") {
        runWorkerCall(client.closeViewEditor());
        return;
      }
      runWorkerCall(client.dispatchEditor(intent));
    },
    [client, runWorkerCall],
  );

  const handleRateWork = useCallback(
    (workId: string, stars: StarRating, expectedVersion?: ItemVersion | null) => {
      if (!matrix.rateWork.allowed) {
        setLocalError(matrix.rateWork.reason ?? "Rating writes are disabled");
        return;
      }
      const target = resolveFrozenRatingTarget(workId, inspector, expectedVersion);
      if (!target) {
        setLocalError(RATING_TARGET_NOT_READY_MESSAGE);
        return;
      }
      runWorkerCall(
        client.rateWork(target.workId, stars, target.expectedVersion, {
          bindingId: target.bindingId,
          previousRating100: target.previousRating100,
          activeFilterMayExclude: ratingFilter === "unrated",
        }),
      );
    },
    [client, inspector, matrix.rateWork.allowed, matrix.rateWork.reason, ratingFilter, runWorkerCall],
  );

  const handleClearWorkRating = useCallback(
    (workId: string, expectedVersion?: ItemVersion | null) => {
      if (!matrix.rateWork.allowed) {
        setLocalError(matrix.rateWork.reason ?? "Rating writes are disabled");
        return;
      }
      const target = resolveFrozenRatingTarget(workId, inspector, expectedVersion);
      if (!target) {
        setLocalError(RATING_TARGET_NOT_READY_MESSAGE);
        return;
      }
      runWorkerCall(
        client.clearWorkRating(target.workId, target.expectedVersion, {
          bindingId: target.bindingId,
          previousRating100: target.previousRating100,
          activeFilterMayExclude: ratingFilter === "rated" || ratingFilter === "min_4_stars",
        }),
      );
    },
    [client, inspector, matrix.rateWork.allowed, matrix.rateWork.reason, ratingFilter, runWorkerCall],
  );

  const handleRatingFilterChange = useCallback(
    (nextMode: RatingFilterMode) => {
      setRatingFilter(nextMode);
      if (connection.phase !== "connected" || connection.closed) return;
      const spec = buildRatingFilterSpec(nextMode, rawView.title);
      runWorkerCall(
        client.dispatchView({
          kind: "change_query",
          spec,
          query_override: spec.query ?? null,
        }),
      );
    },
    [client, connection.closed, connection.phase, rawView.title, runWorkerCall],
  );

  const handleOpenMedia = useCallback(
    (row: ViewRow) => {
      if (!matrix.playback.allowed) {
        setLocalError(matrix.playback.reason ?? "Media playback is unavailable");
        return;
      }
      if (onOpenMediaRow) {
        runWorkerCall(Promise.resolve().then(() => onOpenMediaRow(row)));
      }
    },
    [matrix.playback.allowed, matrix.playback.reason, onOpenMediaRow, runWorkerCall],
  );

  const handleOpenMember = useCallback(
    (member: InspectorMemberSummary) => {
      if (!matrix.playback.allowed) {
        setLocalError(matrix.playback.reason ?? "Media playback is unavailable");
        return;
      }
      if (onOpenMember) {
        runWorkerCall(Promise.resolve().then(() => onOpenMember(member)));
      }
    },
    [matrix.playback.allowed, matrix.playback.reason, onOpenMember, runWorkerCall],
  );

  const handleReloadConflict = useCallback(() => {
    // P1 #12: Dispatch Rust's exact `apply_refresh` intent!
    runWorkerCall(client.dispatchView({ kind: "apply_refresh" }));
    if (inspector.target) {
      runWorkerCall(client.dispatchInspector({ kind: "select", target: inspector.target }));
    }
  }, [client, inspector.target, runWorkerCall]);

  const handleOpenViewEditor = useCallback(() => {
    if (!matrix.editView.allowed) {
      setLocalError(matrix.editView.reason ?? "View editing is unavailable");
      return;
    }
    runWorkerCall(client.openViewEditor(gatedView.view_id));
  }, [client, gatedView.view_id, matrix.editView.allowed, matrix.editView.reason, runWorkerCall]);

  const effectiveError = localError ?? status.lastError?.message ?? null;

  return (
    <div
      className="web-workspace-shell"
      data-testid="web-workspace-view"
      data-runtime-mode={matrix.mode}
    >
      <header className="web-workspace-header" data-testid="web-workspace-header">
        <div className="trove-toolbar-group">
          <strong data-testid="web-runtime-mode-label">{matrix.modeLabel}</strong>
          <StatusBadge status={matrix.statusBadge} />
          {/* P1 #16: Only show write-status badge from real Rust sync_commits records */}
          {matrix.syncWriteStatus && (
            <StatusBadge status={matrix.syncWriteStatus} />
          )}
        </div>

        <div className="trove-toolbar-group">
          <CapabilityButton
            allowed={matrix.opfsOpen.allowed && !status.busy && !status.closed}
            disabledReason={
              !matrix.opfsOpen.allowed
                ? matrix.opfsOpen.reason
                : status.closed
                  ? "Worker session is closed"
                  : status.busy
                    ? "Connection busy"
                    : null
            }
            data-testid="web-connect-opfs-button"
            onClick={() =>
              runWorkerCall(
                client.connectOpfsLocal({
                  workspaceId: remoteWorkspaceId.trim() || "default",
                  storageKey: opfsStorageKey,
                  create: false,
                }),
              )
            }
          >
            Open OPFS Local
          </CapabilityButton>
          <button
            type="button"
            className="trove-btn"
            disabled={status.busy || status.closed}
            data-testid="web-toggle-remote-form"
            onClick={() => setShowRemoteForm((prev) => !prev)}
          >
            Connect HTTPS Remote
          </button>
          <button
            type="button"
            className="trove-btn trove-btn-quiet"
            disabled={status.busy || matrix.mode === "disconnected"}
            data-testid="web-disconnect-button"
            onClick={() => runWorkerCall(client.disconnect("offline"))}
          >
            Disconnect
          </button>
          {onSwitchToMediaStage && (
            <button
              type="button"
              className="trove-btn trove-btn-primary"
              data-testid="web-switch-media-stage"
              onClick={onSwitchToMediaStage}
            >
              Media Stage
            </button>
          )}
        </div>
      </header>

      {showRemoteForm && (
        <form
          className="web-remote-connect-form"
          data-testid="web-remote-connect-form"
          onSubmit={(event) => {
            event.preventDefault();
            setShowRemoteForm(false);
            runWorkerCall(
              client.connectHttpsRemote({
                workspaceId: remoteWorkspaceId.trim() || "default",
                url: remoteUrl.trim(),
                token: remoteToken,
                ...(remoteManagementToken.trim()
                  ? { managementToken: remoteManagementToken.trim() }
                  : {}),
                writable: !remoteReadOnly,
                managementAuthorized: remoteMgmtAuth,
              }),
            );
          }}
        >
          <label>
            Workspace ID
            <input
              type="text"
              className="trove-input"
              value={remoteWorkspaceId}
              onChange={(e) => setRemoteWorkspaceId(e.target.value)}
            />
          </label>
          <label>
            Peer HTTPS URL
            <input
              type="url"
              className="trove-input"
              value={remoteUrl}
              onChange={(e) => setRemoteUrl(e.target.value)}
              required
            />
          </label>
          <label>
            Bearer / Pair Token
            <input
              type="password"
              className="trove-input"
              value={remoteToken}
              onChange={(e) => setRemoteToken(e.target.value)}
              autoComplete="off"
            />
          </label>
          <label>
            Management Token
            <input
              type="password"
              className="trove-input"
              data-testid="web-remote-management-token"
              value={remoteManagementToken}
              onChange={(e) => setRemoteManagementToken(e.target.value)}
              autoComplete="off"
              placeholder="Optional x-trove-management"
            />
          </label>
          <label>
            OPFS Key
            <input
              type="text"
              className="trove-input"
              value={opfsStorageKey}
              onChange={(e) => setOpfsStorageKey(e.target.value)}
            />
          </label>
          <label style={{ flexDirection: "row", alignItems: "center", gap: "6px" }}>
            <input
              type="checkbox"
              checked={remoteReadOnly}
              onChange={(e) => setRemoteReadOnly(e.target.checked)}
            />
            Read-only remote
          </label>
          <label style={{ flexDirection: "row", alignItems: "center", gap: "6px" }}>
            <input
              type="checkbox"
              checked={remoteMgmtAuth}
              onChange={(e) => setRemoteMgmtAuth(e.target.checked)}
            />
            Management authorized
          </label>
          <button type="submit" className="trove-btn trove-btn-primary">
            Connect Peer
          </button>
        </form>
      )}

      {/* Explicit Web capability matrix controls with inline human-readable reasons */}
      <section
        className="web-capability-strip"
        aria-label="Web runtime capabilities"
        data-testid="web-capability-strip"
      >
        <CapabilityButton
          allowed={matrix.publishMounts.allowed}
          disabledReason={matrix.publishMounts.reason}
          showReasonInline
          data-testid="web-cap-publish-mount"
        >
          Publish mount
        </CapabilityButton>

        <CapabilityButton
          allowed={matrix.localManagement.allowed}
          disabledReason={matrix.localManagement.reason}
          showReasonInline
          data-testid="web-cap-local-management"
        >
          Local daemon
        </CapabilityButton>

        <CapabilityButton
          allowed={matrix.remoteManagement.allowed}
          disabledReason={matrix.remoteManagement.reason}
          showReasonInline
          data-testid="web-cap-remote-management"
        >
          Remote management
        </CapabilityButton>

        <CapabilityButton
          allowed={matrix.offlineLocalWrite.allowed}
          disabledReason={matrix.offlineLocalWrite.reason}
          showReasonInline
          data-testid="web-cap-offline-write"
        >
          Offline OPFS write
        </CapabilityButton>

        <CapabilityButton
          allowed={matrix.search.allowed}
          disabledReason={matrix.search.reason}
          showReasonInline
          data-testid="web-cap-search"
          onClick={() => handleViewIntent({ kind: "enter_search" })}
        >
          Search library
        </CapabilityButton>

        <CapabilityButton
          allowed={matrix.playback.allowed}
          disabledReason={matrix.playback.reason}
          showReasonInline
          data-testid="web-cap-playback"
          onClick={() => {
            const selected = gatedView.rows.find((row) => row.row_id === gatedView.selection);
            if (selected) handleOpenMedia(selected);
          }}
        >
          Play selected
        </CapabilityButton>
      </section>

      {effectiveError && (
        <div className="trove-banner" data-tone="error" role="alert" data-testid="web-workspace-error">
          <span>{effectiveError}</span>
          <button
            type="button"
            className="trove-btn trove-btn-quiet"
            onClick={() => setLocalError(null)}
          >
            Dismiss
          </button>
        </div>
      )}

      <RatingWorkspacePanel
        view={gatedView}
        inspector={inspector}
        actions={actions}
        activity={activity}
        connection={connection}
        editor={gatedEditor}
        onViewIntent={handleViewIntent}
        onInspectorIntent={handleInspectorIntent}
        onActionIntent={handleActionIntent}
        onActivityIntent={handleActivityIntent}
        onEditorIntent={handleEditorIntent}
        activeRatingFilter={ratingFilter}
        onRatingFilterChange={handleRatingFilterChange}
        onRateWork={handleRateWork}
        onClearWorkRating={handleClearWorkRating}
        onOpenMedia={handleOpenMedia}
        onOpenMember={handleOpenMember}
        onReloadConflict={handleReloadConflict}
        onOpenViewEditor={handleOpenViewEditor}
        canWriteRating={matrix.rateWork.allowed}
        writeDisabledReason={matrix.rateWork.reason}
        canControlJobs={matrix.jobControls.allowed}
        controlDisabledReason={matrix.jobControls.reason}
        toolbarActions={toolbarActions}
        compact={compact}
        defaultShowActivity={false}
      />

      {/* Render live JobsActivityPanel or structured unavailable state with disabled Refresh
          and zero fabricated live/connected badges whenever management activity is unavailable. */}
      {defaultShowActivity && (
        <JobsActivityPanel
          snapshot={
            matrix.activityAvailable
              ? activity
              : {
                  ...activity,
                  availability: {
                    available: false,
                    reason_code:
                      activity.availability?.reason_code ??
                      (matrix.mode === "opfs_local"
                        ? "opfs_local_only"
                        : matrix.mode === "disconnected"
                          ? connection.phase === "unauthorized"
                            ? "unauthorized"
                            : "disconnected"
                          : !matrix.canWrite
                            ? "read_only_no_management"
                            : "management_unauthorized"),
                    message:
                      matrix.activity.reason ??
                      activity.availability?.message ??
                      WEB_CAPABILITY_REASONS.ACTIVITY_UNAVAILABLE,
                  },
                }
          }
          onIntent={handleActivityIntent}
          connection={connection}
          canControlJobs={matrix.jobControls.allowed}
          controlDisabledReason={matrix.jobControls.reason}
          compact={compact}
        />
      )}
    </div>
  );
}
