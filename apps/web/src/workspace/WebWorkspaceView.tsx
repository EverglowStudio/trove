/**
 * Unified Web Workspace powered by `@trove/components`, `@trove/panels`'s
 * `<WorkspaceShell />`, and the Dedicated Web Worker (`TroveUiWorkerClient`).
 *
 * Strictly snapshot-driven: all WASM execution, OPFS SQLite access, ConnectRPC
 * remote management, and Rust `trove-ui` business state machines remain inside
 * the Dedicated Web Worker.
 */

import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import {
  CapabilityButton,
  StatusBadge,
  useSnapshotStore,
} from "@trove/components";
import { WorkspaceShell } from "@trove/panels";
import type {
  InspectorDetail,
  InspectorMemberSummary,
  MediaOpenTarget,
  ViewRow,
} from "@trove/panels";
import type { LibraryBootstrap } from "../library/bootstrap.ts";
import { createWebTroveHostClient, formatThumbnailKey } from "../worker/client.ts";
import type { TroveUiWorkerClient, WebTroveHostClient } from "../worker/client.ts";
import type { ThumbnailRequestLike } from "../worker/protocol.ts";
import { createWebMediaSurfaceRenderer } from "./WebMediaSurface.tsx";

function derivationKindForMediaKind(
  mediaKind?: string | null,
): "image_preview" | "video_poster" | "comic_cover" {
  if (mediaKind === "video") return "video_poster";
  if (mediaKind === "comic") return "comic_cover";
  return "image_preview";
}

function buildRowThumbnailRequest(row: ViewRow): ThumbnailRequestLike | null {
  const ref = row.media_ref;
  if (ref && ref.file_id && ref.expected_hash) {
    return {
      key: {
        file_hash: ref.expected_hash,
        derivation_kind: derivationKindForMediaKind(ref.media_kind),
        pixel_tier: "small",
      },
      file_id: ref.file_id,
      expected_size: Math.max(0, ref.expected_size ?? 0),
    };
  }
  const b = row.binding;
  if (b && !b.is_directory && b.file_id && b.expected_hash) {
    return {
      key: {
        file_hash: b.expected_hash,
        derivation_kind: "image_preview",
        pixel_tier: "small",
      },
      file_id: b.file_id,
      expected_size: Math.max(0, b.expected_size ?? 0),
    };
  }
  return null;
}

function buildInspectorThumbnailRequest(detail: InspectorDetail): ThumbnailRequestLike | null {
  const first = detail.members?.[0];
  if (!first || !first.file_id || !first.expected_hash) return null;
  return {
    key: {
      file_hash: first.expected_hash,
      derivation_kind: derivationKindForMediaKind(first.media_kind),
      pixel_tier: "medium",
    },
    file_id: first.file_id,
    expected_size: Math.max(0, first.expected_size ?? 0),
  };
}

function WebThumbnailSlot({
  client,
  request,
  alt,
  sizeClass,
}: {
  readonly client: WebTroveHostClient;
  readonly request: ThumbnailRequestLike;
  readonly alt: string;
  readonly sizeClass: "row" | "inspector";
}) {
  const keyString = formatThumbnailKey(request.key);
  const urls = useSnapshotStore(client.thumbnailUrlsStore);
  const url = urls[keyString] ?? null;

  useEffect(() => {
    return client.registerVisibleThumbnail(request);
  }, [
    client,
    request.file_id,
    request.expected_size,
    request.key.file_hash,
    request.key.derivation_kind,
    request.key.pixel_tier,
  ]);

  if (!url) {
    return (
      <span
        className={`web-thumbnail-placeholder web-thumbnail-${sizeClass}`}
        data-testid={`web-thumbnail-pending-${sizeClass}`}
        data-thumbnail-key={keyString}
        aria-hidden="true"
      />
    );
  }

  return (
    <img
      src={url}
      alt={alt}
      className={`web-thumbnail-image web-thumbnail-${sizeClass}`}
      data-testid={`web-thumbnail-image-${sizeClass}`}
      data-thumbnail-key={keyString}
    />
  );
}

export interface WebWorkspaceViewProps {
  readonly client: TroveUiWorkerClient;
  readonly smokeWorkspace?: string | null;
  readonly hostClient?: WebTroveHostClient;
  readonly remoteBootstrap?: LibraryBootstrap | null;
  readonly onOpenMediaRow?: (row: ViewRow) => void | Promise<void>;
  readonly onOpenMember?: (member: InspectorMemberSummary) => void | Promise<void>;
  readonly onSwitchToMediaStage?: () => void;
  readonly resolveMediaUrl?: (target: MediaOpenTarget) => string | null;
  readonly defaultShowActivity?: boolean;
  readonly compact?: boolean;
}

export function WebWorkspaceView({
  client,
  hostClient,
  remoteBootstrap = null,
  smokeWorkspace,
  onOpenMediaRow,
  onSwitchToMediaStage,
  resolveMediaUrl,
}: WebWorkspaceViewProps) {
  const status = useSnapshotStore(client.statusStore);
  const [showRemoteForm, setShowRemoteForm] = useState(false);
  const [remoteWorkspaceId, setRemoteWorkspaceId] = useState(
    smokeWorkspace ?? remoteBootstrap?.workspaceId ?? "default",
  );
  const [remoteUrl, setRemoteUrl] = useState(remoteBootstrap?.url ?? "https://localhost:8443");
  const [remoteManagementEndpoint, setRemoteManagementEndpoint] = useState("");
  const [remoteToken, setRemoteToken] = useState(remoteBootstrap?.token ?? "");
  const [remoteManagementToken, setRemoteManagementToken] = useState("");
  const [remoteReadOnly, setRemoteReadOnly] = useState(false);
  const [remoteMgmtAuth, setRemoteMgmtAuth] = useState(false);
  const [opfsStorageKey, setOpfsStorageKey] = useState(smokeWorkspace ?? "trove-web-opfs");
  const [localError, setLocalError] = useState<string | null>(null);

  const mountedRef = useRef(true);
  useEffect(() => {
    mountedRef.current = true;
    return () => {
      mountedRef.current = false;
    };
  }, []);

  const matrix = status.capabilities;

  const handleWorkerError = useCallback((error: unknown) => {
    if (!mountedRef.current) return;
    setLocalError(error instanceof Error ? error.message : String(error));
  }, []);

  const effectiveHostClient = useMemo(
    () =>
      hostClient ??
      createWebTroveHostClient({
        client,
        onError: handleWorkerError,
      }),
    [client, handleWorkerError, hostClient],
  );

  // Guard async `computeWorkspaceLayout` and passive effect dispatches after unmount/close
  // so fire-and-forget effects in `<WorkspaceShell />` never trigger unhandled rejections
  // or `setState` into a torn-down DOM environment.
  const shellHostClient = useMemo<WebTroveHostClient>(
    () => ({
      ...effectiveHostClient,
      get capabilities() {
        return effectiveHostClient.capabilities;
      },
      computeWorkspaceLayout: async (bounds, chrome) => {
        const resolved = await effectiveHostClient.computeWorkspaceLayout(bounds, chrome);
        if (!mountedRef.current) {
          return new Promise(() => {});
        }
        return resolved;
      },
      dispatchView: async (sessionId, intent) => {
        try {
          await effectiveHostClient.dispatchView(sessionId, intent);
        } catch (error) {
          const code = (error as { readonly code?: string } | null)?.code;
          if (
            intent.kind === "set_available_width" &&
            (!mountedRef.current || client.isClosed || code === "cancelled" || code === "not_found")
          ) {
            return;
          }
          throw error;
        }
      },
      dispatchInspector: async (paneId, intent) => {
        try {
          await effectiveHostClient.dispatchInspector(paneId, intent);
        } catch (error) {
          if (!mountedRef.current || client.isClosed) {
            return;
          }
          throw error;
        }
      },
    }),
    [client, effectiveHostClient],
  );

  const runWorkerCall = useCallback((op: Promise<unknown>) => {
    if (!mountedRef.current) return;
    setLocalError(null);
    void op.catch((error: unknown) => {
      if (!mountedRef.current) return;
      setLocalError(error instanceof Error ? error.message : String(error));
    });
  }, []);

  const handleOpenInStandaloneStage = useCallback(
    async (target: MediaOpenTarget) => {
      await client.openMediaTarget({
        itemId: target.file_id,
        entryId: target.binding_id ?? target.row_id,
        displayName: target.title,
        expectedHash: target.expected_hash,
        expectedSize: target.expected_size,
        mediaType: target.media_kind === "video" ? "video/mp4" : "image/png",
      });
      onSwitchToMediaStage?.();
    },
    [client, onSwitchToMediaStage],
  );

  const loadWorkerMediaAsset = useCallback(
    async (paneId: string, mediaGeneration: number) => {
      if (typeof URL === "undefined" || typeof URL.createObjectURL !== "function") {
        return null;
      }
      const asset = await effectiveHostClient.loadMediaStageAsset(paneId, mediaGeneration);
      if (!asset || asset.bytes.byteLength === 0) return null;
      const copy = new Uint8Array(asset.bytes.byteLength);
      copy.set(asset.bytes);
      const url = URL.createObjectURL(new Blob([copy], { type: asset.mimeType }));
      return {
        url,
        revoke: () => {
          if (typeof URL.revokeObjectURL === "function") {
            try {
              URL.revokeObjectURL(url);
            } catch {
              // Ignore revoke errors
            }
          }
        },
      };
    },
    [effectiveHostClient],
  );

  const { audioRegistry, renderMediaSurface } = useMemo(
    () =>
      createWebMediaSurfaceRenderer({
        ...(resolveMediaUrl ? { resolveMediaUrl } : {}),
        loadMediaAsset: loadWorkerMediaAsset,
        ...(onSwitchToMediaStage ? { onOpenInStandaloneStage: handleOpenInStandaloneStage } : {}),
      }),
    [handleOpenInStandaloneStage, loadWorkerMediaAsset, onSwitchToMediaStage, resolveMediaUrl],
  );

  // P1-6: Wire Worker-side MediaStage host work facts (`stop_audio`, `retire_native_media`,
  // `release_surfaces`, `await_backend_close`) to real DOM/audio/URL cleanup AND send
  // genuine `settleMediaStageWork` acknowledgement back to the Worker!
  useEffect(() => {
    return effectiveHostClient.onFact((fact) => {
      if (fact.domain !== "mediaStage" || !fact.sessionKey) return;
      const payload = (fact.payload ?? {}) as {
        readonly paneId?: string;
        readonly taskId?: string;
        readonly generation?: number;
      };
      const paneId = payload.paneId ?? fact.sessionKey;
      const taskId = payload.taskId;

      if (fact.kind === "stop_audio") {
        audioRegistry.stopAudioForPane(paneId);
        if (taskId) {
          void effectiveHostClient
            .settleMediaStageWork(paneId, taskId, { kind: "audio_stopped", error: null })
            .catch(() => {});
        }
      } else if (fact.kind === "retire_native_media") {
        audioRegistry.retirePane(paneId);
        if (taskId) {
          void effectiveHostClient
            .settleMediaStageWork(paneId, taskId, {
              kind: "native_media_retired",
              generation: typeof payload.generation === "number" ? payload.generation : 0,
              error: null,
            })
            .catch(() => {});
        }
      } else if (fact.kind === "release_surfaces") {
        audioRegistry.retirePane(paneId);
        if (taskId) {
          void effectiveHostClient
            .settleMediaStageWork(paneId, taskId, { kind: "surfaces_released", error: null })
            .catch(() => {});
        }
      } else if (fact.kind === "await_backend_close") {
        audioRegistry.retirePane(paneId);
        if (taskId) {
          void effectiveHostClient
            .settleMediaStageWork(paneId, taskId, {
              kind: "backend_closed",
              acknowledged: true,
              error: null,
            })
            .catch(() => {});
        }
      }
    });
  }, [audioRegistry, effectiveHostClient]);

  const renderRowThumbnail = useCallback(
    (row: ViewRow) => {
      const req = buildRowThumbnailRequest(row);
      if (!req) return null;
      return (
        <WebThumbnailSlot
          client={effectiveHostClient}
          request={req}
          alt={row.title}
          sizeClass="row"
        />
      );
    },
    [effectiveHostClient],
  );

  const renderInspectorThumbnail = useCallback(
    (detail: InspectorDetail) => {
      const req = buildInspectorThumbnailRequest(detail);
      if (!req) return null;
      return (
        <WebThumbnailSlot
          client={effectiveHostClient}
          request={req}
          alt={detail.title}
          sizeClass="inspector"
        />
      );
    },
    [effectiveHostClient],
  );

  const handlePlaySelectedRow = useCallback(() => {
    if (!matrix.playback.allowed) {
      setLocalError(matrix.playback.reason ?? "Media playback is unavailable");
      return;
    }
    const primaryView = client.viewStore.getSnapshot();
    const selected = primaryView.rows.find((row) => row.row_id === primaryView.selection);
    if (!selected) return;
    if (onOpenMediaRow) {
      runWorkerCall(Promise.resolve().then(() => onOpenMediaRow(selected)));
    }
  }, [client, matrix.playback.allowed, matrix.playback.reason, onOpenMediaRow, runWorkerCall]);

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
          {matrix.syncWriteStatus && <StatusBadge status={matrix.syncWriteStatus} />}
          {matrix.mode !== "disconnected" && !matrix.canWrite && matrix.rateWork.reason && (
            <span
              className="trove-badge"
              data-tone="warning"
              data-testid="workspace-readonly-reason"
            >
              {matrix.rateWork.reason}
            </span>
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
                ...(remoteManagementEndpoint.trim()
                  ? { remoteManagementEndpoint: remoteManagementEndpoint.trim() }
                  : {}),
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
            Management Endpoint
            <input
              type="url"
              className="trove-input"
              data-testid="web-remote-management-endpoint"
              value={remoteManagementEndpoint}
              onChange={(e) => setRemoteManagementEndpoint(e.target.value)}
              placeholder="Optional HTTPS / loopback URL"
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
          onClick={() => runWorkerCall(client.dispatchView({ kind: "enter_search" }))}
        >
          Search library
        </CapabilityButton>

        <CapabilityButton
          allowed={matrix.playback.allowed}
          disabledReason={matrix.playback.reason}
          showReasonInline
          data-testid="web-cap-playback"
          onClick={handlePlaySelectedRow}
        >
          Play selected
        </CapabilityButton>
      </section>

      {effectiveError && (
        <div
          className="trove-banner"
          data-tone="error"
          role="alert"
          data-testid="web-workspace-error"
        >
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

      <div className="web-workspace-stage-shell">
        <WorkspaceShell
          client={shellHostClient}
          renderMediaSurface={renderMediaSurface}
          renderRowThumbnail={renderRowThumbnail}
          renderInspectorThumbnail={renderInspectorThumbnail}
        />
      </div>
    </div>
  );
}
