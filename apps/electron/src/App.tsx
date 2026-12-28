/**
 * Trove Electron Desktop Shell mounting `@trove/panels`'s shared `<WorkspaceShell />`
 * over the sandboxed `window.troveDesktop` IPC bridge and zero-copy `trove-media://`
 * streaming protocol.
 */

import { useCallback, useEffect, useMemo, useState } from "react";
import type { FormEvent } from "react";
import { StatusBadge, connectionPhaseToStatus, useSnapshotStore } from "@trove/components";
import { WorkspaceShell } from "@trove/panels";
import type {
  InspectorDetail,
  MediaItemKind,
  MediaSurfaceRenderContext,
  ViewRow,
} from "@trove/panels";
import { ElectronMediaSurface } from "./ElectronMediaSurface.tsx";
import type {
  DesktopConnectConfig,
  DesktopConnectMode,
  DesktopThumbnailDerivationKind,
  DesktopThumbnailPixelTier,
  TroveDesktopBridge,
} from "./desktop-bridge.ts";
import { createElectronTroveHostClient } from "./host-client.ts";
import type { ElectronTroveHostClient } from "./host-client.ts";

export interface ElectronAppProps {
  readonly client?: ElectronTroveHostClient;
  readonly bridge?: TroveDesktopBridge;
  readonly autoHydrate?: boolean;
}

function mediaKindToDerivation(kind: MediaItemKind | undefined): DesktopThumbnailDerivationKind {
  if (kind === "video") return "video_poster";
  if (kind === "comic") return "comic_cover";
  return "image_preview";
}

interface ElectronThumbProps {
  readonly client: ElectronTroveHostClient;
  readonly fileId: string | null;
  readonly fileHash: string | null;
  readonly expectedSize: number;
  readonly derivationKind: DesktopThumbnailDerivationKind;
  readonly pixelTier: DesktopThumbnailPixelTier;
  readonly alt: string;
  readonly testId: string;
}

function ElectronThumb({
  client,
  fileId,
  fileHash,
  expectedSize,
  derivationKind,
  pixelTier,
  alt,
  testId,
}: ElectronThumbProps) {
  const thumbnailUrls = useSnapshotStore(client.thumbnailUrlsStore);

  const cacheKey = fileHash ? `${fileHash}:${derivationKind}:${pixelTier}` : null;
  const thumbUrl = cacheKey ? (thumbnailUrls[cacheKey] ?? null) : null;

  // P1-7: Register into the client's full-viewport ref-counted SetViewport registry so all
  // mounted rows coalesce into ONE full-viewport SetViewport batch and evicted items recover.
  useEffect(() => {
    if (!fileHash || !fileId || expectedSize <= 0) {
      return undefined;
    }
    return client.registerVisibleThumbnail({
      key: {
        file_hash: fileHash,
        derivation_kind: derivationKind,
        pixel_tier: pixelTier,
      },
      file_id: fileId,
      expected_size: expectedSize,
    });
  }, [client, derivationKind, expectedSize, fileHash, fileId, pixelTier]);

  if (thumbUrl) {
    return (
      <img
        className="electron-thumb-img"
        src={thumbUrl}
        alt={alt}
        loading="lazy"
        decoding="async"
        data-testid={testId}
        data-thumb-url={thumbUrl}
      />
    );
  }

  return (
    <div className="electron-thumb-placeholder" data-testid={`${testId}-placeholder`} aria-hidden="true">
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
        {derivationKind === "video_poster" ? (
          <>
            <rect x="2" y="3.25" width="12" height="9.5" rx="1.75" />
            <path d="M6.75 6.25 10.25 8l-3.5 1.75v-3.5Z" fill="currentColor" stroke="none" />
          </>
        ) : derivationKind === "comic_cover" ? (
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
    </div>
  );
}

interface ElectronMediaPaneRendererProps {
  readonly client: ElectronTroveHostClient;
  readonly ctx: MediaSurfaceRenderContext;
}

function ElectronMediaPaneRenderer({ client, ctx }: ElectronMediaPaneRendererProps) {
  const mediaStreamUrls = useSnapshotStore(client.mediaStreamUrlsStore);
  const rawDescriptor = mediaStreamUrls[ctx.snapshot.pane_id] ?? null;
  const descriptor =
    rawDescriptor &&
    rawDescriptor.mediaGeneration !== undefined &&
    (rawDescriptor.mediaGeneration !== ctx.snapshot.media_generation ||
      (ctx.snapshot.active_media_generation != null &&
        rawDescriptor.mediaGeneration !== ctx.snapshot.active_media_generation))
      ? null
      : rawDescriptor;
  return <ElectronMediaSurface ctx={ctx} streamDescriptor={descriptor} />;
}

export function App({ client: externalClient, bridge, autoHydrate = true }: ElectronAppProps) {
  const ownedClient = useMemo(() => {
    if (externalClient) return null;
    if (!bridge) {
      throw new Error("Electron App requires either a client or a window.troveDesktop bridge");
    }
    return createElectronTroveHostClient(bridge, { autoHydrate });
  }, [autoHydrate, bridge, externalClient]);

  useEffect(() => {
    return () => {
      ownedClient?.dispose();
    };
  }, [ownedClient]);

  const client = externalClient ?? ownedClient!;
  const hostStatus = useSnapshotStore(client.hostStatusStore);
  const connection = useSnapshotStore(client.connectionStore);
  const capabilities = useSnapshotStore(client.capabilitiesStore);

  const [pickerOpen, setPickerOpen] = useState(false);
  const [connectMode, setConnectMode] = useState<DesktopConnectMode>("openExisting");
  const [workspaceId, setWorkspaceId] = useState("default");
  const [nodeId, setNodeId] = useState("electron-desktop");
  const [libraryRoot, setLibraryRoot] = useState("");
  const [platformSock, setPlatformSock] = useState("");
  const [managementSock, setManagementSock] = useState("");
  const [localError, setLocalError] = useState<string | null>(null);

  const handleConnectSubmit = useCallback(
    (event: FormEvent) => {
      event.preventDefault();
      setLocalError(null);
      const trimmedWorkspace = workspaceId.trim() || "default";
      const trimmedNode = nodeId.trim() || "electron-desktop";

      // Strictly transmit ONLY safe library selection config — NEVER permission ceilings or host paths!
      let config: DesktopConnectConfig;
      if (connectMode === "daemon") {
        const trimmedPlatform = platformSock.trim();
        if (!trimmedPlatform) {
          setLocalError("Daemon platform socket path is required.");
          return;
        }
        const trimmedMgmt = managementSock.trim();
        config = {
          mode: "daemon",
          workspaceId: trimmedWorkspace,
          nodeId: trimmedNode,
          platformSock: trimmedPlatform,
          managementSock: trimmedMgmt.length > 0 ? trimmedMgmt : null,
        };
      } else {
        const trimmedRoot = libraryRoot.trim();
        if (!trimmedRoot) {
          setLocalError("Library folder path is required.");
          return;
        }
        config = {
          mode: connectMode,
          workspaceId: trimmedWorkspace,
          nodeId: trimmedNode,
          root: trimmedRoot,
        };
      }

      void client
        .connect(config)
        .then(() => {
          setPickerOpen(false);
        })
        .catch((error: unknown) => {
          setLocalError(error instanceof Error ? error.message : String(error));
        });
    },
    [client, connectMode, libraryRoot, managementSock, nodeId, platformSock, workspaceId],
  );

  const handleDisconnect = useCallback(() => {
    setLocalError(null);
    void client.disconnect().catch((error: unknown) => {
      setLocalError(error instanceof Error ? error.message : String(error));
    });
  }, [client]);

  const renderMediaSurface = useCallback(
    (ctx: MediaSurfaceRenderContext) => <ElectronMediaPaneRenderer client={client} ctx={ctx} />,
    [client],
  );

  const renderRowThumbnail = useCallback(
    (row: ViewRow) => {
      const fileHash = row.media_ref?.expected_hash ?? row.binding?.expected_hash ?? null;
      const fileId = row.media_ref?.file_id ?? row.binding?.file_id ?? null;
      const expectedSize = row.media_ref?.expected_size ?? row.binding?.expected_size ?? 0;
      const derivationKind = mediaKindToDerivation(row.media_ref?.media_kind);
      return (
        <ElectronThumb
          client={client}
          fileId={fileId}
          fileHash={fileHash}
          expectedSize={expectedSize}
          derivationKind={derivationKind}
          pixelTier="small"
          alt={row.title}
          testId={`electron-row-thumb-${row.row_id}`}
        />
      );
    },
    [client],
  );

  const renderInspectorThumbnail = useCallback(
    (detail: InspectorDetail) => {
      const firstMember = detail.members?.[0];
      return (
        <ElectronThumb
          client={client}
          fileId={firstMember?.file_id ?? null}
          fileHash={firstMember?.expected_hash ?? null}
          expectedSize={firstMember?.expected_size ?? 0}
          derivationKind={mediaKindToDerivation(firstMember?.media_kind)}
          pixelTier="medium"
          alt={detail.title}
          testId="electron-inspector-thumb"
        />
      );
    },
    [client],
  );

  const effectiveError = localError ?? hostStatus.lastError?.message ?? null;
  const connectionStatus = hostStatus.connected
    ? connectionPhaseToStatus(connection.phase === "offline" ? "connected" : connection.phase)
    : connectionPhaseToStatus("offline");
  const isMac =
    typeof navigator !== "undefined" &&
    /mac/i.test(navigator.platform || navigator.userAgent || "");

  return (
    <div
      className="electron-app-root"
      data-testid="electron-app"
      data-platform={isMac ? "darwin" : "other"}
      data-connected={hostStatus.connected ? "true" : "false"}
      data-read-only={capabilities.readOnlyCeiling ? "true" : "false"}
    >
      <header className="electron-shell-header" data-testid="electron-shell-header">
        <div className="electron-header-brand">
          <div className="electron-status-pill">
            <StatusBadge status={connectionStatus} />
            {hostStatus.connected && hostStatus.workspaceId ? (
              <span className="electron-header-meta" data-testid="electron-connection-summary">
                {hostStatus.workspaceId}
              </span>
            ) : (
              <span className="electron-header-meta">Trove</span>
            )}
          </div>
          {capabilities.readOnlyCeiling && (
            <span className="trove-badge" data-tone="warning" data-testid="electron-readonly-badge">
              Read-only
            </span>
          )}
        </div>

        <div className="trove-toolbar-group electron-header-actions">
          <button
            type="button"
            className="trove-btn"
            disabled={hostStatus.busy || hostStatus.disposed}
            data-testid="electron-toggle-connect-picker"
            onClick={() => setPickerOpen((prev) => !prev)}
          >
            {pickerOpen ? "Close" : hostStatus.connected ? "Switch Library" : "Open Library"}
          </button>
          {hostStatus.connected && (
            <button
              type="button"
              className="trove-btn trove-btn-quiet"
              disabled={hostStatus.busy || hostStatus.disposed}
              data-testid="electron-disconnect-button"
              onClick={handleDisconnect}
            >
              Disconnect
            </button>
          )}
        </div>
      </header>

      {pickerOpen && (
        <form
          className="electron-connect-drawer"
          data-testid="electron-connect-form"
          onSubmit={handleConnectSubmit}
        >
          <label className="electron-connect-field">
            Mode
            <select
              className="trove-select"
              data-testid="electron-connect-mode"
              value={connectMode}
              onChange={(e) => setConnectMode(e.target.value as DesktopConnectMode)}
            >
              <option value="openExisting">Open Existing Library</option>
              <option value="initializeLocal">Initialize Local Folder</option>
              <option value="daemon">Connect Daemon</option>
            </select>
          </label>

          <label className="electron-connect-field">
            Workspace ID
            <input
              type="text"
              className="trove-input"
              data-testid="electron-connect-workspace-id"
              value={workspaceId}
              onChange={(e) => setWorkspaceId(e.target.value)}
              required
            />
          </label>

          <label className="electron-connect-field">
            Node ID
            <input
              type="text"
              className="trove-input"
              data-testid="electron-connect-node-id"
              value={nodeId}
              onChange={(e) => setNodeId(e.target.value)}
            />
          </label>

          {connectMode === "daemon" ? (
            <>
              <label className="electron-connect-field">
                Platform Socket
                <input
                  type="text"
                  className="trove-input"
                  data-testid="electron-connect-platform-sock"
                  placeholder="/path/to/platform.sock"
                  value={platformSock}
                  onChange={(e) => setPlatformSock(e.target.value)}
                  required
                />
              </label>
              <label className="electron-connect-field">
                Management Socket (optional)
                <input
                  type="text"
                  className="trove-input"
                  data-testid="electron-connect-management-sock"
                  placeholder="/path/to/management.sock"
                  value={managementSock}
                  onChange={(e) => setManagementSock(e.target.value)}
                />
              </label>
            </>
          ) : (
            <label className="electron-connect-field">
              Library Folder
              <input
                type="text"
                className="trove-input"
                data-testid="electron-connect-root"
                placeholder="/path/to/trove-library"
                value={libraryRoot}
                onChange={(e) => setLibraryRoot(e.target.value)}
                required
              />
            </label>
          )}

          <button
            type="submit"
            className="trove-btn trove-btn-primary"
            disabled={hostStatus.busy}
            data-testid="electron-connect-submit"
          >
            {hostStatus.busy ? "Connecting…" : "Connect"}
          </button>
        </form>
      )}

      {effectiveError && (
        <div
          className="trove-banner"
          data-tone="error"
          role="alert"
          data-testid="electron-host-error-banner"
        >
          <span>{effectiveError}</span>
          <button
            type="button"
            className="trove-btn trove-btn-quiet"
            data-testid="electron-dismiss-error"
            onClick={() => {
              setLocalError(null);
              client.clearError();
            }}
          >
            Dismiss
          </button>
        </div>
      )}

      <div className="electron-workspace-body">
        <WorkspaceShell
          client={client}
          renderMediaSurface={renderMediaSurface}
          renderRowThumbnail={renderRowThumbnail}
          renderInspectorThumbnail={renderInspectorThumbnail}
        />
      </div>
    </div>
  );
}
