/**
 * Persistent dual-surface Web shell keeping the Media Stage container mounted
 * in the DOM across Media Stage <-> Library & Rating Workspace switches (P1 #18)
 * so active image, comic, and video renderers never lose their mounted container.
 */

import type { ReactNode } from "react";

export type WebAppSurface = "media" | "workspace";

export interface WebSurfaceShellProps {
  readonly surfaceMode: WebAppSurface;
  readonly onSwitchSurface: (next: WebAppSurface) => void;
  readonly mediaStage: ReactNode;
  readonly workspace: ReactNode | null;
}

export function WebSurfaceShell({
  surfaceMode,
  onSwitchSurface,
  mediaStage,
  workspace,
}: WebSurfaceShellProps) {
  const isMedia = surfaceMode === "media";
  const isWorkspace = surfaceMode === "workspace";

  return (
    <>
      <nav
        className="web-surface-bar"
        aria-label="Application surface"
        data-testid="web-surface-bar"
      >
        <div
          className="web-surface-nav trove-segmented-control"
          role="tablist"
          aria-label="Web surfaces"
        >
          <button
            type="button"
            role="tab"
            aria-selected={isWorkspace}
            className={
              isWorkspace
                ? "trove-segmented-btn trove-segmented-btn--active"
                : "trove-segmented-btn"
            }
            data-testid="surface-tab-workspace"
            onClick={() => onSwitchSurface("workspace")}
          >
            Workspace
          </button>
          <button
            type="button"
            role="tab"
            aria-selected={isMedia}
            className={
              isMedia
                ? "trove-segmented-btn trove-segmented-btn--active"
                : "trove-segmented-btn"
            }
            data-testid="surface-tab-media"
            onClick={() => onSwitchSurface("media")}
          >
            Media Stage
          </button>
        </div>
      </nav>

      {/* Keep Media Stage mounted in the DOM (toggling hidden/CSS) so active
          image, comic, and video renderers never lose their DOM container. */}
      <div
        className="web-media-stage-container"
        data-testid="web-media-stage-container"
        hidden={!isMedia}
        aria-hidden={!isMedia}
        style={!isMedia ? { display: "none" } : undefined}
      >
        {mediaStage}
      </div>

      {workspace !== null && (
        <div
          className="web-workspace-container"
          data-testid="web-workspace-container"
          hidden={!isWorkspace}
          aria-hidden={!isWorkspace}
          style={!isWorkspace ? { display: "none" } : undefined}
        >
          {workspace}
        </div>
      )}
    </>
  );
}
