import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import type { DragEvent, KeyboardEvent, MouseEvent as ReactMouseEvent, ReactNode } from "react";
import { isEditableEventTarget } from "./LayoutPrimitives.tsx";

export type SidebarPinState = "icon_only" | "normal" | "unpinned";

export type FixedBottomEntryKind = "routes" | "jobs";

export interface JobsBadge {
  readonly active_count: number;
  readonly has_error: boolean;
}

export interface FixedBottomEntry {
  readonly kind: FixedBottomEntryKind;
  readonly title: string;
  readonly jobs_badge?: JobsBadge | null;
}

export interface WorkspaceTabSummary {
  readonly tab_id: string;
  readonly title: string;
  readonly pin_state: SidebarPinState;
  readonly is_split?: boolean;
  readonly closable?: boolean;
  readonly icon?: string | null;
  readonly badge_count?: number | null;
  readonly pane_count?: number;
  readonly has_playing_media?: boolean;
}

export interface SidebarNavProps {
  readonly iconOnlyTabs: readonly WorkspaceTabSummary[];
  readonly normalTabs: readonly WorkspaceTabSummary[];
  readonly unpinnedTabs: readonly WorkspaceTabSummary[];
  readonly fixedBottom: readonly FixedBottomEntry[];
  readonly activeTabId: string | null | undefined;
  readonly activeFixedEntry?: FixedBottomEntryKind | null;
  readonly onSelectTab: (tabId: string) => void;
  readonly onSelectFixedBottom?: (entry: FixedBottomEntryKind) => void;
  readonly onCloseTab?: (tabId: string) => void;
  readonly onMoveTab?: (
    tabId: string,
    targetPinState: SidebarPinState,
    targetIndex: number,
  ) => void;
  readonly onCyclePinState?: (tabId: string, nextPinState: SidebarPinState) => void;
  readonly renderTabIcon?: (tab: WorkspaceTabSummary) => ReactNode;
  readonly renderFixedIcon?: (entry: FixedBottomEntry) => ReactNode;
  readonly ariaLabel?: string;
  readonly className?: string;
}

const TAB_DRAG_MIME = "application/x-trove-tab-id";

const PIN_CYCLE_ORDER: readonly SidebarPinState[] = ["icon_only", "normal", "unpinned"];

const PIN_MENU_LABELS: Readonly<Record<SidebarPinState, string>> = {
  icon_only: "Pin as icon",
  normal: "Pin to sidebar",
  unpinned: "Unpin",
};

/**
 * Pure helper cycling a tab through the 3 sidebar pin tiers:
 * `icon_only -> normal -> unpinned -> icon_only`.
 */
export function nextSidebarPinState(current: SidebarPinState): SidebarPinState {
  const idx = PIN_CYCLE_ORDER.indexOf(current);
  return PIN_CYCLE_ORDER[(idx + 1) % PIN_CYCLE_ORDER.length] ?? "normal";
}

/**
 * Partition a flat array of `WorkspaceTabSummary` items into the three pin tiers
 * while preserving relative order inside each tier.
 */
export function partitionSidebarTabs(tabs: readonly WorkspaceTabSummary[]): {
  readonly iconOnly: readonly WorkspaceTabSummary[];
  readonly normal: readonly WorkspaceTabSummary[];
  readonly unpinned: readonly WorkspaceTabSummary[];
} {
  const iconOnly: WorkspaceTabSummary[] = [];
  const normal: WorkspaceTabSummary[] = [];
  const unpinned: WorkspaceTabSummary[] = [];
  for (const tab of tabs) {
    if (tab.pin_state === "icon_only") {
      iconOnly.push(tab);
    } else if (tab.pin_state === "normal") {
      normal.push(tab);
    } else {
      unpinned.push(tab);
    }
  }
  return { iconOnly, normal, unpinned };
}

function SidebarIcon({ children }: { readonly children: ReactNode }) {
  return (
    <svg
      width="16"
      height="16"
      viewBox="0 0 16 16"
      fill="none"
      stroke="currentColor"
      strokeWidth="1.5"
      strokeLinecap="round"
      strokeLinejoin="round"
      className="trove-sidebar-svg"
      aria-hidden="true"
    >
      {children}
    </svg>
  );
}

function defaultTabGlyph(tab: WorkspaceTabSummary): ReactNode {
  if (tab.icon) {
    return <span className="trove-sidebar-icon-custom">{tab.icon}</span>;
  }
  switch (tab.tab_id) {
    case "subscriptions":
      return (
        <SidebarIcon>
          <path d="M3 13a1 1 0 1 0 0-2 1 1 0 0 0 0 2Z" fill="currentColor" stroke="none" />
          <path d="M3 8.5A4.5 4.5 0 0 1 7.5 13" />
          <path d="M3 4.5A8.5 8.5 0 0 1 11.5 13" />
        </SidebarIcon>
      );
    case "recent_imports":
      return (
        <SidebarIcon>
          <circle cx="8" cy="8" r="5.5" />
          <path d="M8 5v3.2l2.1 1.3" />
        </SidebarIcon>
      );
    case "rated":
      return (
        <SidebarIcon>
          <path d="M8 2.4l1.65 3.35 3.7.54-2.68 2.61.63 3.68L8 10.84l-3.3 1.74.63-3.68-2.68-2.61 3.7-.54L8 2.4Z" />
        </SidebarIcon>
      );
    case "native":
      return (
        <SidebarIcon>
          <rect x="2.25" y="2.75" width="11.5" height="10.5" rx="2" />
          <path d="M2.25 6.25h11.5" />
          <path d="M6.25 6.25v7" />
        </SidebarIcon>
      );
    case "imported-file":
      return (
        <SidebarIcon>
          <path d="M2.25 4.75a1.5 1.5 0 0 1 1.5-1.5h2.7l1.3 1.5h4.5a1.5 1.5 0 0 1 1.5 1.5v5a1.5 1.5 0 0 1-1.5 1.5h-8.5a1.5 1.5 0 0 1-1.5-1.5v-6.5Z" />
        </SidebarIcon>
      );
    case "stash":
      return (
        <SidebarIcon>
          <path d="M2.5 9.25h3.1l1 1.5h2.8l1-1.5h3.1" />
          <path d="M3.6 3.25h8.8a1.25 1.25 0 0 1 1.22 1l.88 4.4v3.1a1.5 1.5 0 0 1-1.5 1.5H3a1.5 1.5 0 0 1-1.5-1.5v-3.1l.88-4.4a1.25 1.25 0 0 1 1.22-1Z" />
        </SidebarIcon>
      );
    case "similar":
      return (
        <SidebarIcon>
          <rect x="2.5" y="4.75" width="7.25" height="7.25" rx="1.5" />
          <path d="M6.25 4.75V3.75a1.5 1.5 0 0 1 1.5-1.5h4.25a1.5 1.5 0 0 1 1.5 1.5V8a1.5 1.5 0 0 1-1.5 1.5h-1" />
        </SidebarIcon>
      );
    default:
      return tab.is_split ? (
        <SidebarIcon>
          <rect x="2.25" y="2.75" width="11.5" height="10.5" rx="1.75" />
          <path d="M8 2.75v10.5" />
        </SidebarIcon>
      ) : (
        <SidebarIcon>
          <rect x="2.5" y="2.5" width="4.5" height="4.5" rx="1" />
          <rect x="9" y="2.5" width="4.5" height="4.5" rx="1" />
          <rect x="2.5" y="9" width="4.5" height="4.5" rx="1" />
          <rect x="9" y="9" width="4.5" height="4.5" rx="1" />
        </SidebarIcon>
      );
  }
}

function defaultFixedGlyph(entry: FixedBottomEntry): ReactNode {
  if (entry.kind === "routes") {
    return (
      <SidebarIcon>
        <path d="M3 5.25h8.5" />
        <path d="M9.25 3 11.5 5.25 9.25 7.5" />
        <path d="M13 10.75H4.5" />
        <path d="M6.75 8.5 4.5 10.75 6.75 13" />
      </SidebarIcon>
    );
  }
  return (
    <SidebarIcon>
      <path d="M2 8.25h2.5l1.6-4.25 2.4 8 1.85-5.25 1.15 1.5H14" />
    </SidebarIcon>
  );
}

function isTabClosable(tab: WorkspaceTabSummary): boolean {
  if (tab.closable !== undefined) return tab.closable;
  return Boolean(tab.is_split) || tab.pin_state === "unpinned";
}

function isTabSplit(tab: WorkspaceTabSummary): boolean {
  return Boolean(tab.is_split) || (tab.pane_count ?? 1) > 1;
}

interface ContextMenuState {
  readonly tab: WorkspaceTabSummary;
  readonly x: number;
  readonly y: number;
}

interface DropTargetState {
  readonly tier: SidebarPinState;
  readonly index: number;
}

/**
 * Apple-parity 3-tier pin sidebar + fixed bottom operations shared across
 * Electron and Web:
 * 1. Icon-only Pin row (hover tooltip, aria-label, split indicator, hover/focus `×`)
 * 2. Normal Pin list (icon + title)
 * 3. Subtle hairline divider (no section header text) + Unpinned list
 * 4. Fixed Bottom bar (Routes & Jobs with active count badge and error dot,
 *    strictly excluded from 3-tier pin sorting)
 */
export function SidebarNav({
  iconOnlyTabs,
  normalTabs,
  unpinnedTabs,
  fixedBottom,
  activeTabId,
  activeFixedEntry = null,
  onSelectTab,
  onSelectFixedBottom,
  onCloseTab,
  onMoveTab,
  onCyclePinState,
  renderTabIcon,
  renderFixedIcon,
  ariaLabel = "Workspace navigation",
  className,
}: SidebarNavProps) {
  const [draggingTabId, setDraggingTabId] = useState<string | null>(null);
  const [dropTarget, setDropTarget] = useState<DropTargetState | null>(null);
  const [contextMenu, setContextMenu] = useState<ContextMenuState | null>(null);

  const draggingTabIdRef = useRef<string | null>(null);
  const navRef = useRef<HTMLElement | null>(null);
  const itemButtonRefs = useRef<Map<string, HTMLButtonElement | null>>(new Map());

  const tabLookup = useMemo(() => {
    const map = new Map<
      string,
      { readonly tab: WorkspaceTabSummary; readonly tier: SidebarPinState; readonly index: number }
    >();
    iconOnlyTabs.forEach((tab, index) => map.set(tab.tab_id, { tab, tier: "icon_only", index }));
    normalTabs.forEach((tab, index) => map.set(tab.tab_id, { tab, tier: "normal", index }));
    unpinnedTabs.forEach((tab, index) => map.set(tab.tab_id, { tab, tier: "unpinned", index }));
    return map;
  }, [iconOnlyTabs, normalTabs, unpinnedTabs]);

  // Flat focus order across all 3 tiers + fixed bottom entries.
  const focusOrderKeys = useMemo(() => {
    const keys: string[] = [];
    for (const tab of iconOnlyTabs) keys.push(`tab:${tab.tab_id}`);
    for (const tab of normalTabs) keys.push(`tab:${tab.tab_id}`);
    for (const tab of unpinnedTabs) keys.push(`tab:${tab.tab_id}`);
    for (const entry of fixedBottom) keys.push(`fixed:${entry.kind}`);
    return keys;
  }, [fixedBottom, iconOnlyTabs, normalTabs, unpinnedTabs]);

  const tierLength = useCallback(
    (tier: SidebarPinState): number => {
      if (tier === "icon_only") return iconOnlyTabs.length;
      if (tier === "normal") return normalTabs.length;
      return unpinnedTabs.length;
    },
    [iconOnlyTabs.length, normalTabs.length, unpinnedTabs.length],
  );

  const dismissContextMenu = useCallback(() => {
    setContextMenu(null);
  }, []);

  useEffect(() => {
    if (!contextMenu || typeof document === "undefined") return;
    const handleGlobalClick = () => {
      setContextMenu(null);
    };
    const handleGlobalKeyDown = (event: Event) => {
      const kbEvent = event as { key?: string };
      if (kbEvent.key === "Escape") {
        setContextMenu(null);
      }
    };
    document.addEventListener("click", handleGlobalClick);
    document.addEventListener("keydown", handleGlobalKeyDown);
    return () => {
      document.removeEventListener("click", handleGlobalClick);
      document.removeEventListener("keydown", handleGlobalKeyDown);
    };
  }, [contextMenu]);

  const applyPinStateChange = useCallback(
    (tab: WorkspaceTabSummary, targetState: SidebarPinState) => {
      setContextMenu(null);
      if (tab.pin_state === targetState) return;
      if (onCyclePinState) {
        onCyclePinState(tab.tab_id, targetState);
      } else {
        onMoveTab?.(tab.tab_id, targetState, tierLength(targetState));
      }
    },
    [onCyclePinState, onMoveTab, tierLength],
  );

  const resolveDraggedTabId = (event: DragEvent<HTMLElement>): string | null => {
    const mimeVal = event.dataTransfer?.getData(TAB_DRAG_MIME);
    if (mimeVal) return mimeVal;
    const textVal = event.dataTransfer?.getData("text/plain");
    if (textVal && tabLookup.has(textVal)) return textVal;
    return draggingTabIdRef.current;
  };

  const handleTabDragStart = (tab: WorkspaceTabSummary, event: DragEvent<HTMLElement>) => {
    if (!onMoveTab) return;
    draggingTabIdRef.current = tab.tab_id;
    setDraggingTabId(tab.tab_id);
    event.dataTransfer?.setData(TAB_DRAG_MIME, tab.tab_id);
    event.dataTransfer?.setData("text/plain", tab.tab_id);
  };

  const endTabDrag = () => {
    draggingTabIdRef.current = null;
    setDraggingTabId(null);
    setDropTarget(null);
  };

  const handleTierDragOver = (
    tier: SidebarPinState,
    targetIndex: number,
    event: DragEvent<HTMLElement>,
  ) => {
    if (!onMoveTab) return;
    const draggedId = resolveDraggedTabId(event);
    if (!draggedId) return;
    event.preventDefault();
    event.stopPropagation();
    setDropTarget((prev) =>
      prev && prev.tier === tier && prev.index === targetIndex ? prev : { tier, index: targetIndex },
    );
  };

  const handleTierDrop = (
    tier: SidebarPinState,
    targetIndex: number,
    event: DragEvent<HTMLElement>,
  ) => {
    if (!onMoveTab) return;
    event.preventDefault();
    event.stopPropagation();
    const draggedId = resolveDraggedTabId(event);
    endTabDrag();
    if (!draggedId) return;
    const source = tabLookup.get(draggedId);
    if (source && source.tier === tier && source.index === targetIndex) {
      return;
    }
    onMoveTab(draggedId, tier, targetIndex);
  };

  const openContextMenuForTab = (
    tab: WorkspaceTabSummary,
    event: ReactMouseEvent<HTMLElement> | KeyboardEvent<HTMLElement>,
  ) => {
    if (!onCyclePinState && !onMoveTab && !(isTabClosable(tab) && onCloseTab)) {
      return;
    }
    event.preventDefault();
    event.stopPropagation();
    const pointer = event as { clientX?: number; clientY?: number };
    setContextMenu({
      tab,
      x: pointer.clientX ?? 12,
      y: pointer.clientY ?? 12,
    });
  };

  const focusItemByKey = useCallback((focusKey: string) => {
    itemButtonRefs.current.get(focusKey)?.focus();
  }, []);

  const handleItemKeyDown = (
    focusKey: string,
    tab: WorkspaceTabSummary | null,
    event: KeyboardEvent<HTMLButtonElement>,
  ) => {
    if (isEditableEventTarget(event.target)) return;
    if (event.nativeEvent?.isComposing) return;

    const currentIdx = focusOrderKeys.indexOf(focusKey);
    if (currentIdx < 0) return;

    if (event.key === "ArrowDown" || event.key === "ArrowRight") {
      event.preventDefault();
      const nextKey = focusOrderKeys[(currentIdx + 1) % focusOrderKeys.length];
      if (nextKey) focusItemByKey(nextKey);
      return;
    }
    if (event.key === "ArrowUp" || event.key === "ArrowLeft") {
      event.preventDefault();
      const prevKey =
        focusOrderKeys[(currentIdx - 1 + focusOrderKeys.length) % focusOrderKeys.length];
      if (prevKey) focusItemByKey(prevKey);
      return;
    }
    if (event.key === "Home") {
      event.preventDefault();
      const first = focusOrderKeys[0];
      if (first) focusItemByKey(first);
      return;
    }
    if (event.key === "End") {
      event.preventDefault();
      const last = focusOrderKeys[focusOrderKeys.length - 1];
      if (last) focusItemByKey(last);
      return;
    }
    if (tab && (event.key === "ContextMenu" || (event.shiftKey && event.key === "F10"))) {
      openContextMenuForTab(tab, event);
      return;
    }
    if (
      tab &&
      !event.metaKey &&
      !event.ctrlKey &&
      !event.altKey &&
      event.key.toLowerCase() === "p" &&
      (onCyclePinState || onMoveTab)
    ) {
      event.preventDefault();
      applyPinStateChange(tab, nextSidebarPinState(tab.pin_state));
      return;
    }
    if (
      tab &&
      (event.key === "Delete" || event.key === "Backspace") &&
      isTabClosable(tab) &&
      onCloseTab
    ) {
      event.preventDefault();
      onCloseTab(tab.tab_id);
    }
  };

  const renderTabEntry = (
    tab: WorkspaceTabSummary,
    tier: SidebarPinState,
    index: number,
  ) => {
    const isIconOnly = tier === "icon_only";
    const isActive = activeFixedEntry == null && activeTabId === tab.tab_id;
    const closable = isTabClosable(tab) && Boolean(onCloseTab);
    const split = isTabSplit(tab);
    const isDragging = draggingTabId === tab.tab_id;
    const isDropTarget = dropTarget?.tier === tier && dropTarget.index === index;
    const focusKey = `tab:${tab.tab_id}`;
    const iconContent = renderTabIcon ? renderTabIcon(tab) : defaultTabGlyph(tab);

    return (
      <div
        key={tab.tab_id}
        className={isIconOnly ? "trove-sidebar-icon-item" : "trove-sidebar-row-item"}
        data-testid={isIconOnly ? "sidebar-icon-tab" : "sidebar-row-tab"}
        data-tab-id={tab.tab_id}
        data-pin-state={tier}
        data-active={isActive ? "true" : "false"}
        data-split={split ? "true" : "false"}
        data-dragging={isDragging ? "true" : "false"}
        data-drop-target={isDropTarget ? "true" : "false"}
        draggable={Boolean(onMoveTab)}
        onDragStart={(e) => handleTabDragStart(tab, e)}
        onDragOver={(e) => handleTierDragOver(tier, index, e)}
        onDrop={(e) => handleTierDrop(tier, index, e)}
        onDragEnd={endTabDrag}
        onContextMenu={(e) => openContextMenuForTab(tab, e)}
      >
        <button
          ref={(node) => {
            itemButtonRefs.current.set(focusKey, node);
          }}
          type="button"
          className={isIconOnly ? "trove-sidebar-icon-btn" : "trove-sidebar-row-btn"}
          title={tab.title}
          aria-label={tab.title}
          aria-current={isActive ? "page" : undefined}
          data-tab-button={tab.tab_id}
          onClick={() => onSelectTab(tab.tab_id)}
          onKeyDown={(e) => handleItemKeyDown(focusKey, tab, e)}
        >
          <span className="trove-sidebar-glyph" aria-hidden="true">
            {iconContent}
          </span>
          {!isIconOnly && <span className="trove-sidebar-label">{tab.title}</span>}
          {split && (
            <span
              className="trove-sidebar-split-indicator"
              data-split-indicator="true"
              title="Split workspace tab"
              aria-hidden="true"
            >
              {tab.pane_count && tab.pane_count > 1 ? tab.pane_count : "∥"}
            </span>
          )}
          {!isIconOnly && tab.badge_count !== undefined && tab.badge_count !== null && tab.badge_count > 0 && (
            <span className="trove-sidebar-count" data-testid="sidebar-tab-badge">
              {tab.badge_count}
            </span>
          )}
        </button>

        {closable && onCloseTab && (
          <button
            type="button"
            className="trove-sidebar-close-btn"
            aria-label={`Close ${tab.title}`}
            title={`Close ${tab.title}`}
            data-close-tab={tab.tab_id}
            onClick={(e) => {
              e.stopPropagation();
              onCloseTab(tab.tab_id);
            }}
          >
            ×
          </button>
        )}
      </div>
    );
  };

  return (
    <nav
      ref={navRef}
      aria-label={ariaLabel}
      className={className ? `trove-sidebar-nav ${className}` : "trove-sidebar-nav"}
      data-testid="sidebar-nav"
    >
      <div className="trove-sidebar-scroll">
        {/* Tier 1: Icon-only Pin row */}
        <div
          className="trove-sidebar-icon-row"
          data-testid="sidebar-tier-icon-only"
          data-pin-tier="icon_only"
          data-drop-target={
            dropTarget?.tier === "icon_only" && dropTarget.index === iconOnlyTabs.length
              ? "true"
              : "false"
          }
          onDragOver={(e) => handleTierDragOver("icon_only", iconOnlyTabs.length, e)}
          onDrop={(e) => handleTierDrop("icon_only", iconOnlyTabs.length, e)}
        >
          {iconOnlyTabs.map((tab, idx) => renderTabEntry(tab, "icon_only", idx))}
        </div>

        {/* Tier 2: Normal Pin list */}
        <div
          className="trove-sidebar-list"
          data-testid="sidebar-tier-normal"
          data-pin-tier="normal"
          data-drop-target={
            dropTarget?.tier === "normal" && dropTarget.index === normalTabs.length
              ? "true"
              : "false"
          }
          onDragOver={(e) => handleTierDragOver("normal", normalTabs.length, e)}
          onDrop={(e) => handleTierDrop("normal", normalTabs.length, e)}
        >
          {normalTabs.map((tab, idx) => renderTabEntry(tab, "normal", idx))}
        </div>

        {/* Subtle hairline divider (strictly no section header text) */}
        <hr className="trove-sidebar-divider" data-testid="sidebar-divider" aria-hidden="true" />

        {/* Tier 3: Unpinned list */}
        <div
          className="trove-sidebar-list"
          data-testid="sidebar-tier-unpinned"
          data-pin-tier="unpinned"
          data-drop-target={
            dropTarget?.tier === "unpinned" && dropTarget.index === unpinnedTabs.length
              ? "true"
              : "false"
          }
          onDragOver={(e) => handleTierDragOver("unpinned", unpinnedTabs.length, e)}
          onDrop={(e) => handleTierDrop("unpinned", unpinnedTabs.length, e)}
        >
          {unpinnedTabs.map((tab, idx) => renderTabEntry(tab, "unpinned", idx))}
        </div>
      </div>

      {/* Fixed Bottom bar: Routes & Activity/Jobs (excluded from 3-tier pin sorting) */}
      <div
        className="trove-sidebar-fixed-bottom"
        data-testid="sidebar-fixed-bottom"
        data-pin-excluded="true"
      >
        {fixedBottom.map((entry) => {
          const isActive = activeFixedEntry === entry.kind;
          const focusKey = `fixed:${entry.kind}`;
          const iconContent = renderFixedIcon ? renderFixedIcon(entry) : defaultFixedGlyph(entry);
          const activeCount = entry.jobs_badge?.active_count ?? 0;
          const hasError = Boolean(entry.jobs_badge?.has_error);

          return (
            <button
              key={entry.kind}
              ref={(node) => {
                itemButtonRefs.current.set(focusKey, node);
              }}
              type="button"
              draggable={false}
              className="trove-sidebar-fixed-btn"
              title={entry.title}
              aria-label={entry.title}
              aria-current={isActive ? "page" : undefined}
              data-testid={`sidebar-fixed-${entry.kind}`}
              data-fixed-entry={entry.kind}
              data-active={isActive ? "true" : "false"}
              onClick={() => onSelectFixedBottom?.(entry.kind)}
              onKeyDown={(e) => handleItemKeyDown(focusKey, null, e)}
            >
              <span className="trove-sidebar-glyph" aria-hidden="true">
                {iconContent}
              </span>
              <span className="trove-sidebar-label">{entry.title}</span>
              {entry.kind === "jobs" && (activeCount > 0 || hasError) && (
                <span className="trove-sidebar-jobs-indicators">
                  {activeCount > 0 && (
                    <span
                      className="trove-sidebar-count"
                      data-testid="sidebar-jobs-count"
                      aria-label={`${activeCount} active jobs`}
                    >
                      {activeCount}
                    </span>
                  )}
                  {hasError && (
                    <span
                      className="trove-sidebar-error-dot"
                      data-testid="sidebar-jobs-error-dot"
                      data-has-error="true"
                      role="status"
                      aria-label="Job error"
                    />
                  )}
                </span>
              )}
            </button>
          );
        })}
      </div>

      {/* Context menu for 3-tier pin-state changes */}
      {contextMenu && (
        <div
          role="menu"
          aria-label={`Pin options for ${contextMenu.tab.title}`}
          className="trove-sidebar-context-menu"
          data-testid="sidebar-pin-menu"
          data-target-tab-id={contextMenu.tab.tab_id}
          style={{ left: `${contextMenu.x}px`, top: `${contextMenu.y}px` }}
          onClick={(e) => e.stopPropagation()}
        >
          {(onCyclePinState || onMoveTab) &&
            PIN_CYCLE_ORDER.map((state) => {
              const isCurrent = contextMenu.tab.pin_state === state;
              return (
                <button
                  key={state}
                  type="button"
                  role="menuitemradio"
                  aria-checked={isCurrent}
                  className="trove-sidebar-menu-item"
                  data-pin-option={state}
                  disabled={isCurrent}
                  onClick={() => applyPinStateChange(contextMenu.tab, state)}
                >
                  {PIN_MENU_LABELS[state]}
                </button>
              );
            })}
          {isTabClosable(contextMenu.tab) && onCloseTab && (
            <button
              type="button"
              role="menuitem"
              className="trove-sidebar-menu-item trove-sidebar-menu-danger"
              data-menu-action="close"
              onClick={() => {
                const id = contextMenu.tab.tab_id;
                dismissContextMenu();
                onCloseTab(id);
              }}
            >
              Close tab
            </button>
          )}
        </div>
      )}
    </nav>
  );
}
