"use strict";

/**
 * Trove Electron Main Process Host.
 *
 * Security & lifecycle invariants:
 * - Registers privileged `trove-media://` (zero-copy media streaming) and
 *   `trove-app://` (packaged static renderer bundle) schemes synchronously
 *   BEFORE `app.whenReady()`.
 * - Validates renderer URLs with `isTrustedRendererUrl()` (exact scheme +
 *   authority verification that works identically for dev `http(s)://...` AND
 *   packaged `trove-app://app/...` without Node's `origin === "null"` bug).
 * - Enforces strict BrowserWindow sandbox (`contextIsolation: true`,
 *   `nodeIntegration: false`, `sandbox: true`, `webSecurity: true`,
 *   `webviewTag: false`), denies popups, blocks cross-origin navigations, and
 *   validates `trusted(event)` on every single `ipcMain.handle` and `ipcMain.on`.
 * - Owns `hostPolicy` (`readOnlyCeiling` / management capabilities) and all
 *   persistence file paths strictly in Main Process, sanitizing all errors
 *   before returning or broadcasting to the renderer.
 * - Executes a deterministic close handshake (`prepare-close` with 10s safety
 *   valve -> `acknowledge-close` -> `window.destroy()`) and awaits complete
 *   Rust session + media stream + N-API binding drain on `before-quit`.
 */

const fs = require("node:fs");
const fsp = require("node:fs/promises");
const path = require("node:path");
const {
  TROVE_APP_SCHEME,
  TROVE_APP_HOST,
  resolveRendererTarget,
  isTrustedRendererUrl,
} = require("./origin-trust.cjs");

const TROVE_MEDIA_SCHEME = "trove-media";
const CLOSE_ACK_TIMEOUT_MS = 10_000;

const STATIC_MIME_TYPES = Object.freeze({
  ".html": "text/html; charset=utf-8",
  ".js": "text/javascript; charset=utf-8",
  ".mjs": "text/javascript; charset=utf-8",
  ".css": "text/css; charset=utf-8",
  ".json": "application/json; charset=utf-8",
  ".svg": "image/svg+xml",
  ".png": "image/png",
  ".jpg": "image/jpeg",
  ".jpeg": "image/jpeg",
  ".webp": "image/webp",
  ".woff2": "font/woff2",
  ".ico": "image/x-icon",
});

function resolveMainHostPolicy(env = process.env) {
  const readOnlyCeiling = env.TROVE_READ_ONLY_CEILING === "1" || env.TROVE_READ_ONLY_CEILING === "true";
  return {
    readOnlyCeiling,
    canWriteViews: readOnlyCeiling ? false : null,
    localManagement: env.TROVE_DISABLE_LOCAL_MANAGEMENT === "1" ? false : null,
    remoteManagement: env.TROVE_DISABLE_REMOTE_MANAGEMENT === "1" ? false : null,
  };
}

function startMain(overrides = {}) {
  const electronMod = overrides.electron || require("electron");
  const { app, BrowserWindow, Menu, ipcMain, protocol, nativeTheme } = electronMod;
  const env = overrides.env || process.env;
  const resourcesPath =
    overrides.resourcesPath !== undefined ? overrides.resourcesPath : process.resourcesPath;
  const distDir = overrides.distDir || path.resolve(__dirname, "../dist");
  const repoRoot = overrides.repoRoot || path.resolve(__dirname, "../../..");

  // Must execute synchronously before app.whenReady().
  protocol.registerSchemesAsPrivileged([
    {
      scheme: TROVE_MEDIA_SCHEME,
      privileges: {
        standard: true,
        secure: true,
        supportFetchAPI: true,
        stream: true,
        corsEnabled: true,
      },
    },
    {
      scheme: TROVE_APP_SCHEME,
      privileges: {
        standard: true,
        secure: true,
        supportFetchAPI: true,
        corsEnabled: false,
      },
    },
  ]);

  const isPackaged = Boolean(app.isPackaged);
  const observer = isPackaged ? null : overrides.observer;
  const isHeadless = !isPackaged && env.TROVE_ELECTRON_HEADLESS === "1";
  const rendererTarget = resolveRendererTarget(env, {
    distDir,
    isPackaged,
  });

  let bindings = null;
  let mediaProtocol = null;
  let rustHost = null;
  let ipcContract = null;
  let quitting = false;
  let quitReady = false;
  const closingWindows = new Map();

function trusted(event) {
  if (!event || !event.senderFrame || event.senderFrame !== event.sender.mainFrame) {
    return false;
  }
  return isTrustedRendererUrl(event.senderFrame.url, rendererTarget);
}

function assertTrusted(event) {
  if (!trusted(event)) {
    throw new Error("Untrusted IPC sender");
  }
}

function broadcastToTrustedWindows(channel, payload) {
  for (const win of BrowserWindow.getAllWindows()) {
    if (win.isDestroyed() || win.webContents.isDestroyed()) continue;
    try {
      const currentUrl = win.webContents.mainFrame?.url || win.webContents.getURL();
      if (!isTrustedRendererUrl(currentUrl, rendererTarget)) continue;
      win.webContents.send(channel, payload);
    } catch {
      // Ignore windows still initializing or tearing down.
    }
  }
}

function registerStaticAppProtocol(distDir) {
  const resolvedDist = path.resolve(distDir);
  protocol.handle(TROVE_APP_SCHEME, async (request) => {
    const method = (request.method || "GET").toUpperCase();
    if (method !== "GET" && method !== "HEAD") {
      return new Response("Method Not Allowed", {
        status: 405,
        headers: { Allow: "GET, HEAD", "X-Content-Type-Options": "nosniff" },
      });
    }

    let parsed;
    try {
      parsed = new URL(request.url);
    } catch {
      return new Response("Bad Request", { status: 400 });
    }
    if (
      parsed.hostname.toLowerCase() !== TROVE_APP_HOST ||
      parsed.port !== "" ||
      parsed.username !== "" ||
      parsed.password !== ""
    ) {
      return new Response("Forbidden", { status: 403 });
    }

    const rawPath = decodeURIComponent(parsed.pathname || "/");
    const relativePath = rawPath === "/" ? "index.html" : rawPath.replace(/^\/+/, "");
    const candidate = path.resolve(resolvedDist, relativePath);
    const rel = path.relative(resolvedDist, candidate);
    if (rel.startsWith("..") || path.isAbsolute(rel)) {
      return new Response("Forbidden", { status: 403 });
    }

    let targetPath = candidate;
    try {
      const stat = await fsp.stat(targetPath);
      if (stat.isDirectory()) {
        targetPath = path.join(targetPath, "index.html");
      }
    } catch {
      return new Response("Not Found", { status: 404 });
    }

    const ext = path.extname(targetPath).toLowerCase();
    const contentType = STATIC_MIME_TYPES[ext] || "application/octet-stream";
    if (method === "HEAD") {
      const stat = await fsp.stat(targetPath);
      return new Response(null, {
        status: 200,
        headers: {
          "Content-Type": contentType,
          "Content-Length": String(stat.size),
          "X-Content-Type-Options": "nosniff",
        },
      });
    }

    const bytes = await fsp.readFile(targetPath);
    return new Response(bytes, {
      status: 200,
      headers: {
        "Content-Type": contentType,
        "Content-Length": String(bytes.byteLength),
        "X-Content-Type-Options": "nosniff",
      },
    });
  });
}

function closeRenderer(win) {
  if (!win || win.isDestroyed() || win.webContents.isDestroyed()) {
    return Promise.resolve();
  }
  const id = win.webContents.id;
  if (closingWindows.has(id)) {
    return closingWindows.get(id).pending;
  }

  let resolve;
  const pending = new Promise((done) => {
    resolve = done;
  });
  const timer = setTimeout(() => {
    console.error(
      `Renderer ${id} close was not acknowledged within ${CLOSE_ACK_TIMEOUT_MS}ms; destroying realm`,
    );
    if (!win.isDestroyed()) {
      win.destroy();
    }
  }, CLOSE_ACK_TIMEOUT_MS);

  closingWindows.set(id, { window: win, timer, pending, resolve });
  try {
    win.webContents.send(ipcContract.IPC_CHANNELS.PREPARE_CLOSE);
  } catch {
    clearTimeout(timer);
    closingWindows.delete(id);
    resolve();
    if (!win.isDestroyed()) win.destroy();
  }
  return pending;
}

function createWindow() {
  if (quitting || !rustHost) return null;
  const isMac = process.platform === "darwin";
  const backgroundColor = nativeTheme?.shouldUseDarkColors ? "#131417" : "#f6f6f7";
  const win = new BrowserWindow({
    width: 1360,
    height: 920,
    minWidth: 800,
    minHeight: 600,
    show: !isHeadless,
    title: "Trove",
    backgroundColor,
    ...(isMac
      ? {
          titleBarStyle: "hiddenInset",
          trafficLightPosition: { x: 14, y: 12 },
        }
      : {}),
    webPreferences: {
      preload: path.join(__dirname, "preload.cjs"),
      contextIsolation: true,
      nodeIntegration: false,
      sandbox: true,
      webSecurity: true,
      webviewTag: false,
    },
  });

  const id = win.webContents.id;
  win.webContents.setWindowOpenHandler(() => ({ action: "deny" }));
  win.webContents.on("will-attach-webview", (event) => {
    event.preventDefault();
  });
  win.webContents.on("will-navigate", (event, url) => {
    if (!isTrustedRendererUrl(url, rendererTarget)) {
      event.preventDefault();
    }
  });
  win.webContents.on("render-process-gone", (_event, details) => {
    console.error(`Renderer ${id} process gone: ${details?.reason || "unknown"}`);
    if (mediaProtocol) {
      mediaProtocol.rotateSessionToken();
    }
  });

  win.on("close", (event) => {
    if (win.webContents.isDestroyed()) return;
    event.preventDefault();
    void closeRenderer(win);
  });

  win.on("closed", () => {
    const closing = closingWindows.get(id);
    if (closing) {
      clearTimeout(closing.timer);
      closing.resolve();
      closingWindows.delete(id);
    }
  });

  void win.loadURL(rendererTarget.entryUrl);
  return win;
}

function registerIpcHandlers() {
  const { IPC_CHANNELS, serializeHostError } = ipcContract;

  const handleTrusted = (channel, handler, { sensitive = false } = {}) => {
    ipcMain.handle(channel, async (event, ...args) => {
      assertTrusted(event);
      if (quitting) {
        throw new Error("Application is shutting down");
      }
      try {
        return await handler(event, ...args);
      } catch (error) {
        const domain = args?.[0]?.domain;
        const safe = serializeHostError(error, { sensitive, domain });
        const wrapped = new Error(safe.message);
        wrapped.code = safe.code;
        throw wrapped;
      }
    });
  };

  handleTrusted(IPC_CHANNELS.CONNECT, (_event, config) => rustHost.connect(config));
  handleTrusted(IPC_CHANNELS.DISCONNECT, () => rustHost.disconnect());
  handleTrusted(IPC_CHANNELS.GET_CAPABILITIES, () => rustHost.getCapabilities());
  handleTrusted(IPC_CHANNELS.GET_SNAPSHOT, (_event, payload) =>
    rustHost.getSnapshot(payload?.domain, payload?.handleId),
  );
  handleTrusted(IPC_CHANNELS.DISPATCH, (_event, request) => rustHost.dispatch(request));
  handleTrusted(IPC_CHANNELS.OPEN_PANE_SESSION, (_event, request) =>
    rustHost.openPaneSession(request),
  );
  handleTrusted(IPC_CHANNELS.CLOSE_PANE_SESSION, (_event, request) =>
    rustHost.closePaneSession(request),
  );
  handleTrusted(IPC_CHANNELS.COMPUTE_WORKSPACE_LAYOUT, (_event, request) =>
    rustHost.computeWorkspaceLayout(request),
  );
  handleTrusted(IPC_CHANNELS.OPEN_BATCH_VIEW, (_event, request) =>
    rustHost.openBatchView(request),
  );
  handleTrusted(IPC_CHANNELS.SET_VIEWPORT_ANCHOR, (_event, request) =>
    rustHost.setViewportAnchor(request),
  );
  handleTrusted(IPC_CHANNELS.RELOAD_VIEW_DEFINITION, (_event, request) =>
    rustHost.reloadViewDefinition(request),
  );
  handleTrusted(IPC_CHANNELS.DISPATCH_VIEW_ROW_ACTION, (_event, request) =>
    rustHost.dispatchViewRowAction(request),
  );
  handleTrusted(IPC_CHANNELS.OPEN_MEDIA_FROM_VIEW, (_event, request) =>
    rustHost.openMediaFromView(request),
  );
  handleTrusted(IPC_CHANNELS.OPEN_MEDIA_SEQUENCE_FROM_VIEW, (_event, request) =>
    rustHost.openMediaSequenceFromView(request),
  );
  handleTrusted(IPC_CHANNELS.OPEN_VIEW_EDITOR, (_event, request) =>
    rustHost.openViewEditor(request),
  );
  handleTrusted(IPC_CHANNELS.CLOSE_VIEW_EDITOR, () => rustHost.closeViewEditor());
  handleTrusted(IPC_CHANNELS.RECONCILE_PENDING_SAVE_AS, () => rustHost.reconcilePendingSaveAs());
  handleTrusted(IPC_CHANNELS.LOOKUP_WORK_RATING_CONTEXT, (_event, request) =>
    rustHost.lookupWorkRatingContext(request),
  );
  handleTrusted(IPC_CHANNELS.RECONCILE_PANES, () => rustHost.reconcilePanes());
  handleTrusted(IPC_CHANNELS.REPORT_PANE_THUMBNAIL_RANGE, (_event, request) =>
    rustHost.reportPaneThumbnailRange(request),
  );
  handleTrusted(IPC_CHANNELS.LOAD_LIST_COLUMN_PREFERENCES, (_event, request) =>
    rustHost.loadListColumnPreferences(request),
  );
  handleTrusted(IPC_CHANNELS.SAVE_LIST_COLUMN_PREFERENCES, (_event, request) =>
    rustHost.saveListColumnPreferences(request),
  );
  handleTrusted(IPC_CHANNELS.REQUEST_THUMBNAIL, (_event, request) =>
    rustHost.requestThumbnail(request),
  );
  handleTrusted(IPC_CHANNELS.LIST_PENDING_SAVE_AS, () => rustHost.listPendingSaveAs());
  handleTrusted(IPC_CHANNELS.RECORD_PENDING_SAVE_AS, (_event, entry) =>
    rustHost.recordPendingSaveAs(entry),
  );
  handleTrusted(IPC_CHANNELS.CLEAR_PENDING_SAVE_AS, (_event, token) =>
    rustHost.clearPendingSaveAs(token),
  );

  ipcMain.on(IPC_CHANNELS.ACKNOWLEDGE_CLOSE, (event, error) => {
    if (!trusted(event)) return;
    const closing = closingWindows.get(event.sender.id);
    if (!closing) return;
    if (error) {
      console.error(`Renderer ${event.sender.id} close cleanup reported error: ${error}`);
    }
    observer?.onCloseAck(error);
    clearTimeout(closing.timer);
    if (!closing.window.isDestroyed()) {
      closing.window.destroy();
    }
  });
}

async function shutdownHost() {
  const errors = [];
  let report;
  if (rustHost) {
    try {
      report = await rustHost.close();
      if (!report.clean) {
        errors.push(...(report.errors || []));
      }
    } catch (error) {
      errors.push(error?.message || String(error));
    } finally {
      rustHost = null;
    }
  }
  if (mediaProtocol) {
    try {
      await mediaProtocol.close();
    } catch (error) {
      errors.push(error?.message || String(error));
    } finally {
      mediaProtocol = null;
    }
  }
  if (bindings) {
    try {
      await bindings.close();
    } catch (error) {
      errors.push(error?.message || String(error));
    } finally {
      bindings = null;
    }
  }
  observer?.onShutdown(report, errors);
  if (errors.length > 0) {
    console.error(`Main Rust host shutdown completed with errors:\n${errors.join("\n")}`);
  }
}

  const readyPromise = app
    .whenReady()
    .then(async () => {
      const [contractMod, loaderMod, mediaMod, hostMod] = await Promise.all([
        import("./ipc-contract.mjs"),
        import("./bindings-loader.mjs"),
        import("./media-protocol.mjs"),
        import("./rust-host.mjs"),
      ]);
      ipcContract = contractMod;

      bindings = await loaderMod.loadElectronBindings({
        repoRoot,
        env,
        isPackaged,
        resourcesPath,
      });

      mediaProtocol = mediaMod.createMediaProtocolController({
        releaseReference: bindings.releaseReference,
        isTrustedOrigin: (origin) => isTrustedRendererUrl(origin, rendererTarget),
      });

      protocol.handle(TROVE_MEDIA_SCHEME, (request) => mediaProtocol.handleRequest(request));

      if (!rendererTarget.isDevServer) {
        if (!fs.existsSync(path.join(rendererTarget.distDir, "index.html"))) {
          throw new Error(
            `Built Electron renderer not found at "${rendererTarget.distDir}". Run "bun run build:renderer" or set TROVE_RENDERER_URL.`,
          );
        }
        registerStaticAppProtocol(rendererTarget.distDir);
      }

      const cacheRoot =
        (!isPackaged && env.TROVE_ELECTRON_DATA_DIR) || app.getPath("userData");
      const hostPolicy = resolveMainHostPolicy(env);

      rustHost = hostMod.createElectronRustHost({
        bindings,
        mediaProtocol,
        cacheRoot,
        hostPolicy,
        observer,
        onSnapshotBatch: (batch) => {
          broadcastToTrustedWindows(ipcContract.IPC_CHANNELS.SNAPSHOT_BATCH, batch);
        },
        onHostError: (errorPayload) => {
          const safe = ipcContract.serializeHostError(errorPayload, {
            domain: errorPayload?.domain,
            phase: errorPayload?.phase,
            sensitive: Boolean(errorPayload?.sensitive),
          });
          broadcastToTrustedWindows(ipcContract.IPC_CHANNELS.HOST_ERROR, safe);
        },
      });

      registerIpcHandlers();

      Menu.setApplicationMenu(
        Menu.buildFromTemplate([
          {
            label: "Trove",
            submenu: [
              { label: "New Window", accelerator: "CmdOrCtrl+N", click: createWindow },
              { type: "separator" },
              { role: "quit" },
            ],
          },
          { role: "editMenu" },
          { role: "viewMenu" },
        ]),
      );

      createWindow();
      return { isPackaged, isHeadless, rendererTarget, cacheRoot, hostPolicy };
    })
    .catch(async (error) => {
      console.error(`Trove Electron startup failed: ${error?.message || String(error)}`);
      await shutdownHost();
      app.exit(1);
      if (overrides.rethrowStartupErrors) {
        throw error;
      }
      return null;
    });

  app.on("window-all-closed", () => {
    if (process.platform !== "darwin" || isHeadless) {
      app.quit();
    }
  });

  app.on("activate", () => {
    if (!quitting && BrowserWindow.getAllWindows().length === 0) {
      createWindow();
    }
  });

  app.on("before-quit", (event) => {
    if (quitReady) return;
    event.preventDefault();
    if (quitting) return;
    quitting = true;
    void (async () => {
      try {
        await Promise.all(BrowserWindow.getAllWindows().map(closeRenderer));
        await shutdownHost();
      } catch (error) {
        console.error(`Trove Electron shutdown error: ${error?.message || String(error)}`);
      } finally {
        quitReady = true;
        app.quit();
      }
    })();
  });

  return {
    readyPromise,
    shutdownHost,
    isPackaged,
    isHeadless,
    rendererTarget,
  };
}

module.exports = { startMain, resolveMainHostPolicy };
