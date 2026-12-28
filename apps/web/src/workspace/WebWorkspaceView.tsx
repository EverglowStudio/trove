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
  U64String,
  ViewRow,
} from "@trove/panels";
import type { LibraryBootstrap } from "../library/bootstrap.ts";
import { createWebTroveHostClient, formatThumbnailKey } from "../worker/client.ts";
import type { TroveUiWorkerClient, WebTroveHostClient } from "../worker/client.ts";
import type { HostTaskRef, ThumbnailRequestLike } from "../worker/protocol.ts";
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
    const kind = request.key.derivation_kind;
    return (
      <span
        className={`web-thumbnail-placeholder web-thumbnail-${sizeClass}`}
        data-testid={`web-thumbnail-pending-${sizeClass}`}
        data-thumbnail-key={keyString}
        aria-hidden="true"
      >
        <svg
          width="18"
          height="18"
          viewBox="0 0 16 16"
          fill="none"
          stroke="currentColor"
          strokeWidth="1.4"
          strokeLinecap="round"
          strokeLinejoin="round"
          aria-hidden="true"
        >
          {kind === "video_poster" ? (
            <>
              <rect x="2" y="3.25" width="12" height="9.5" rx="1.75" />
              <path d="M6.75 6.25 10.25 8l-3.5 1.75v-3.5Z" fill="currentColor" stroke="none" />
            </>
          ) : kind === "comic_cover" ? (
            <>
              <path d="M2.5 3.5h4.25A1.25 1.25 0 0 1 8 4.75v8a1.25 1.25 0 0 0-1.25-1.25H2.5v-8Z" />
              <path d="M13.5 3.5H9.25A1.25 1.25 0 0 0 8 4.75v8a1.25 1.25 0 0 1 1.25-1.25h4.25v-8Z" />
            </>
          ) : (
            <>
              <rect x="2.25" y="3" width="11.5" height="10" rx="1.75" />
              <circle cx="5.75" cy="6.25" r="1" fill="currentColor" stroke="none" />
              <path d="m3.5 11.25 3-3 2.25 2 1.75-1.75 2 2.75" />
            </>
          )}
        </svg>
      </span>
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
  const [capabilitiesOpen, setCapabilitiesOpen] = useState(false);

  useEffect(() => {
    if (!capabilitiesOpen || typeof document === "undefined") return undefined;
    const handleKeyDown = (event: Event) => {
      const kbEvent = event as { key?: string };
      if (kbEvent.key === "Escape") {
        setCapabilitiesOpen(false);
      }
    };
    document.addEventListener("keydown", handleKeyDown);
    return () => document.removeEventListener("keydown", handleKeyDown);
  }, [capabilitiesOpen]);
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
    async (paneId: string, mediaGeneration: U64String) => {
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

  // Wire Worker-side MediaStage and Workspace host directives carrying full 4-tuple
  // `(instanceId, sessionId, generation, taskId)` to real DOM/audio/URL cleanup and
  // send genuine `settleMediaStageWork` / `settleWorkspaceWork` acknowledgements back.
  useEffect(() => {
    return effectiveHostClient.onFact((fact) => {
      if (fact.domain === "mediaStage" && fact.sessionKey) {
        const payload = (fact.payload ?? {}) as {
          readonly paneId?: string;
          readonly task?: HostTaskRef;
          readonly generation?: U64String;
        };
        const paneId = payload.paneId ?? fact.sessionKey;
        const task = payload.task;

        if (fact.kind === "stop_audio") {
          audioRegistry.stopAudioForPane(paneId);
          if (task) {
            void effectiveHostClient
              .settleMediaStageWork(paneId, task, { kind: "audio_stopped", error: null })
              .catch(() => {});
          }
        } else if (fact.kind === "retire_native_media") {
          audioRegistry.retirePane(paneId);
          if (task) {
            void effectiveHostClient
              .settleMediaStageWork(paneId, task, {
                kind: "native_media_retired",
                generation: payload.generation ?? "0",
                error: null,
              })
              .catch(() => {});
          }
        } else if (fact.kind === "release_surfaces") {
          audioRegistry.retirePane(paneId);
          if (task) {
            void effectiveHostClient
              .settleMediaStageWork(paneId, task, { kind: "surfaces_released", error: null })
              .catch(() => {});
          }
        } else if (fact.kind === "await_backend_close") {
          audioRegistry.retirePane(paneId);
          if (task) {
            void effectiveHostClient
              .settleMediaStageWork(paneId, task, {
                kind: "backend_closed",
                acknowledged: true,
                error: null,
              })
              .catch(() => {});
          }
        }
        return;
      }

      if (fact.domain === "workspace") {
        const payload = (fact.payload ?? {}) as {
          readonly paneId?: string;
          readonly mediaPaneIds?: readonly string[];
          readonly positionMs?: number;
          readonly volume?: number;
          readonly effectiveMuted?: boolean;
          readonly task?: HostTaskRef;
        };
        const paneId = payload.paneId ?? fact.sessionKey ?? "";
        const task = payload.task;
        if (fact.kind === "drain_tab_resources" || fact.kind === "drain_all_sessions") {
          for (const id of payload.mediaPaneIds ?? []) audioRegistry.retirePane(id);
          return;
        }
        if (fact.kind === "pause_media_pane" && paneId) {
          audioRegistry.pausePane(paneId);
        } else if (fact.kind === "resume_media_pane" && paneId) {
          audioRegistry.resumePane(paneId, payload.positionMs);
        } else if (fact.kind === "mute_audio_pane" && paneId) {
          audioRegistry.mutePane(paneId);
        } else if (fact.kind === "apply_audio_state" && paneId) {
          audioRegistry.applyAudioState(paneId, payload.volume ?? 1, Boolean(payload.effectiveMuted));
        } else if (fact.kind === "stop_audio_track" && paneId) {
          audioRegistry.stopAudioForPane(paneId);
        } else {
          return;
        }
        if (task) {
          void effectiveHostClient
            .settleWorkspaceWork(task, {
              kind: "directive_completed",
              directive_kind: fact.kind,
              target: paneId,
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
        <div className="trove-toolbar-group web-status-anchor">
          <button
            type="button"
            className="web-status-pill"
            aria-expanded={capabilitiesOpen}
            aria-controls="web-capability-popover"
            data-testid="web-capabilities-toggle"
            onClick={() => setCapabilitiesOpen((prev) => !prev)}
          >
            <StatusBadge status={matrix.statusBadge} />
            <strong className="web-status-mode-label" data-testid="web-runtime-mode-label">
              {matrix.modeLabel}
            </strong>
            {matrix.syncWriteStatus && <StatusBadge status={matrix.syncWriteStatus} />}
            <svg
              width="12"
              height="12"
              viewBox="0 0 16 16"
              fill="none"
              stroke="currentColor"
              strokeWidth="1.6"
              strokeLinecap="round"
              strokeLinejoin="round"
              aria-hidden="true"
            >
              <path d={capabilitiesOpen ? "M4 10l4-4 4 4" : "M4 6l4 4 4-4"} />
            </svg>
          </button>

          {matrix.mode !== "disconnected" && !matrix.canWrite && matrix.rateWork.reason && (
            <span
              className="trove-badge"
              data-tone="warning"
              data-testid="workspace-readonly-reason"
            >
              {matrix.rateWork.reason}
            </span>
          )}

          {/* Diagnostic Web capability matrix tucked into expandable popover (0px when closed) */}
          <section
            id="web-capability-popover"
            className="web-capability-strip web-capability-popover"
            aria-label="Web runtime capabilities"
            data-testid="web-capability-strip"
            data-open={capabilitiesOpen ? "true" : "false"}
            hidden={!capabilitiesOpen}
            aria-hidden={!capabilitiesOpen}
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
              onClick={() => {
                setCapabilitiesOpen(false);
                runWorkerCall(client.dispatchView({ kind: "enter_search" }));
              }}
            >
              Search library
            </CapabilityButton>

            <CapabilityButton
              allowed={matrix.playback.allowed}
              disabledReason={matrix.playback.reason}
              showReasonInline
              data-testid="web-cap-playback"
              onClick={() => {
                setCapabilitiesOpen(false);
                handlePlaySelectedRow();
              }}
            >
              Play selected
            </CapabilityButton>
          </section>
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
            Connect Remote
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
