"use strict";

/**
 * Sandboxed Electron preload bridge (`sandbox: true`, `contextIsolation: true`).
 *
 * Security invariants:
 * - Requires ONLY `electron` (`contextBridge`, `ipcRenderer`).
 * - Exposes ZERO Node, filesystem, process, or raw `ipcRenderer` primitives.
 * - Exposes ONLY narrow validated methods matching `electron/ipc-contract.mjs`.
 * - NEVER exposes host-only write-execution claim APIs, JS ledger persistence,
 *   standalone pane open/close handles, or raw media bytes.
 */

const { contextBridge, ipcRenderer } = require("electron");

const CHANNELS = Object.freeze({
  CONNECT: "trove:connect",
  DISCONNECT: "trove:disconnect",
  GET_CAPABILITIES: "trove:get-capabilities",
  GET_SNAPSHOT: "trove:get-snapshot",
  DISPATCH: "trove:dispatch",
  COMPUTE_WORKSPACE_LAYOUT: "trove:compute-workspace-layout",
  OPEN_BATCH_VIEW: "trove:open-batch-view",
  SET_VIEWPORT_ANCHOR: "trove:set-viewport-anchor",
  RELOAD_VIEW_DEFINITION: "trove:reload-view-definition",
  DISPATCH_VIEW_ROW_ACTION: "trove:dispatch-view-row-action",
  OPEN_MEDIA_FROM_VIEW: "trove:open-media-from-view",
  OPEN_MEDIA_SEQUENCE_FROM_VIEW: "trove:open-media-sequence-from-view",
  OPEN_VIEW_EDITOR: "trove:open-view-editor",
  CLOSE_VIEW_EDITOR: "trove:close-view-editor",
  RECONCILE_PENDING_SAVE_AS: "trove:reconcile-pending-save-as",
  LOOKUP_WORK_RATING_CONTEXT: "trove:lookup-work-rating-context",
  RECONCILE_PANES: "trove:reconcile-panes",
  REPORT_PANE_THUMBNAIL_RANGE: "trove:report-pane-thumbnail-range",
  LOAD_LIST_COLUMN_PREFERENCES: "trove:load-list-column-preferences",
  SAVE_LIST_COLUMN_PREFERENCES: "trove:save-list-column-preferences",
  REQUEST_THUMBNAIL: "trove:request-thumbnail",
  SNAPSHOT_BATCH: "trove:snapshot-batch",
  HOST_ERROR: "trove:host-error",
  PREPARE_CLOSE: "trove:prepare-close",
  ACKNOWLEDGE_CLOSE: "trove:acknowledge-close",
});

function subscribe(channel, listener) {
  if (typeof listener !== "function") {
    throw new TypeError(`Listener for ${channel} must be a function`);
  }
  let active = true;
  const wrapped = (_event, payload) => {
    if (!active) return;
    listener(payload);
  };
  ipcRenderer.on(channel, wrapped);
  return () => {
    if (!active) return;
    active = false;
    ipcRenderer.removeListener(channel, wrapped);
  };
}

const desktopApi = Object.freeze({
  connect(config) {
    return ipcRenderer.invoke(CHANNELS.CONNECT, config);
  },
  disconnect() {
    return ipcRenderer.invoke(CHANNELS.DISCONNECT);
  },
  getCapabilities() {
    return ipcRenderer.invoke(CHANNELS.GET_CAPABILITIES);
  },
  getSnapshot(domain, handleId) {
    return ipcRenderer.invoke(CHANNELS.GET_SNAPSHOT, { domain, handleId });
  },
  dispatch(request) {
    return ipcRenderer.invoke(CHANNELS.DISPATCH, request);
  },
  computeWorkspaceLayout(request) {
    return ipcRenderer.invoke(CHANNELS.COMPUTE_WORKSPACE_LAYOUT, request);
  },
  openBatchView(request) {
    return ipcRenderer.invoke(CHANNELS.OPEN_BATCH_VIEW, request);
  },
  setViewportAnchor(request) {
    return ipcRenderer.invoke(CHANNELS.SET_VIEWPORT_ANCHOR, request);
  },
  reloadViewDefinition(request) {
    return ipcRenderer.invoke(CHANNELS.RELOAD_VIEW_DEFINITION, request);
  },
  dispatchViewRowAction(request) {
    return ipcRenderer.invoke(CHANNELS.DISPATCH_VIEW_ROW_ACTION, request);
  },
  openMediaFromView(request) {
    return ipcRenderer.invoke(CHANNELS.OPEN_MEDIA_FROM_VIEW, request);
  },
  openMediaSequenceFromView(request) {
    return ipcRenderer.invoke(CHANNELS.OPEN_MEDIA_SEQUENCE_FROM_VIEW, request);
  },
  openViewEditor(request) {
    return ipcRenderer.invoke(CHANNELS.OPEN_VIEW_EDITOR, request ?? {});
  },
  closeViewEditor() {
    return ipcRenderer.invoke(CHANNELS.CLOSE_VIEW_EDITOR);
  },
  reconcilePendingSaveAs() {
    return ipcRenderer.invoke(CHANNELS.RECONCILE_PENDING_SAVE_AS);
  },
  lookupWorkRatingContext(request) {
    return ipcRenderer.invoke(CHANNELS.LOOKUP_WORK_RATING_CONTEXT, request);
  },
  reconcilePanes() {
    return ipcRenderer.invoke(CHANNELS.RECONCILE_PANES);
  },
  reportPaneThumbnailRange(request) {
    return ipcRenderer.invoke(CHANNELS.REPORT_PANE_THUMBNAIL_RANGE, request);
  },
  loadListColumnPreferences(request) {
    return ipcRenderer.invoke(CHANNELS.LOAD_LIST_COLUMN_PREFERENCES, request);
  },
  saveListColumnPreferences(request) {
    return ipcRenderer.invoke(CHANNELS.SAVE_LIST_COLUMN_PREFERENCES, request);
  },
  requestThumbnail(request) {
    return ipcRenderer.invoke(CHANNELS.REQUEST_THUMBNAIL, request);
  },
  onSnapshotBatch(listener) {
    return subscribe(CHANNELS.SNAPSHOT_BATCH, listener);
  },
  onHostError(listener) {
    return subscribe(CHANNELS.HOST_ERROR, listener);
  },
  onPrepareClose(listener) {
    return subscribe(CHANNELS.PREPARE_CLOSE, listener);
  },
  acknowledgeClose(error) {
    ipcRenderer.send(
      CHANNELS.ACKNOWLEDGE_CLOSE,
      error == null ? null : typeof error === "string" ? error : String(error),
    );
  },
});

contextBridge.exposeInMainWorld("troveDesktop", desktopApi);
