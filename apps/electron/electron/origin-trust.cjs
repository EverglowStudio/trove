"use strict";

/**
 * Pure, unit-testable renderer URL / origin trust validation for Trove Electron.
 *
 * Node's WHATWG URL parser returns `"null"` for custom scheme origins like
 * `new URL("trove-app://app/index.html").origin`, so packaged mode MUST compare
 * exact scheme + authority components (`protocol`, `hostname`, `port`, empty
 * credentials) rather than relying on `.origin` equality.
 */

const path = require("node:path");

const TROVE_APP_SCHEME = "trove-app";
const TROVE_APP_HOST = "app";
const LOOPBACK_HOSTS = new Set(["127.0.0.1", "localhost", "::1", "[::1]"]);

function isLoopbackHost(hostname) {
  if (typeof hostname !== "string" || hostname.length === 0) return false;
  return LOOPBACK_HOSTS.has(hostname.toLowerCase());
}

/**
 * Resolve the trusted renderer entry target for dev server or packaged dist bundle.
 *
 * Security invariant (P0-1):
 * - When `isPackaged === true`, `env.TROVE_RENDERER_URL` is UNCONDITIONALLY ignored and
 *   trust is locked to `trove-app://app/index.html`.
 * - In unpackaged dev mode (`isPackaged === false`), `TROVE_RENDERER_URL` is restricted
 *   strictly to loopback hosts (`127.0.0.1`, `localhost`, `[::1]`) without credentials.
 */
function resolveRendererTarget(
  env = process.env,
  distDirOrOptions = path.resolve(__dirname, "../dist"),
  extraOptions = {},
) {
  let defaultDistDir = path.resolve(__dirname, "../dist");
  let isPackaged = false;

  if (typeof distDirOrOptions === "string") {
    defaultDistDir = distDirOrOptions;
    isPackaged = Boolean(extraOptions?.isPackaged);
  } else if (distDirOrOptions && typeof distDirOrOptions === "object") {
    if (typeof distDirOrOptions.distDir === "string" && distDirOrOptions.distDir.length > 0) {
      defaultDistDir = distDirOrOptions.distDir;
    }
    isPackaged = Boolean(distDirOrOptions.isPackaged);
  }

  const configured = isPackaged ? null : env?.TROVE_RENDERER_URL;
  if (typeof configured === "string" && configured.trim().length > 0) {
    const parsed = new URL(configured.trim());
    if (parsed.protocol !== "http:" && parsed.protocol !== "https:") {
      throw new Error(`Unsupported TROVE_RENDERER_URL protocol: ${parsed.protocol}`);
    }
    if (parsed.username !== "" || parsed.password !== "") {
      throw new Error("TROVE_RENDERER_URL must not contain embedded credentials");
    }
    if (!parsed.hostname || !isLoopbackHost(parsed.hostname)) {
      throw new Error(
        `TROVE_RENDERER_URL must target a loopback host (127.0.0.1, localhost, or [::1]), got: ${parsed.hostname || "(empty)"}`,
      );
    }
    return {
      isPackaged: false,
      isDevServer: true,
      scheme: parsed.protocol,
      hostname: parsed.hostname.toLowerCase(),
      port: parsed.port,
      entryUrl: parsed.href,
      expectedOrigin: parsed.origin,
      distDir: null,
    };
  }

  return {
    isPackaged,
    isDevServer: false,
    scheme: `${TROVE_APP_SCHEME}:`,
    hostname: TROVE_APP_HOST,
    port: "",
    entryUrl: `${TROVE_APP_SCHEME}://${TROVE_APP_HOST}/index.html`,
    expectedOrigin: `${TROVE_APP_SCHEME}://${TROVE_APP_HOST}`,
    distDir: path.resolve(defaultDistDir),
  };
}

/**
 * Verify that `candidateUrl` belongs strictly to the trusted `rendererTarget`.
 * Works identically for dev `http(s)://127.0.0.1:<port>/...` AND packaged
 * `trove-app://app/...` without falling into WHATWG `origin === "null"` pitfalls.
 */
function isTrustedRendererUrl(candidateUrl, rendererTarget) {
  if (typeof candidateUrl !== "string" || candidateUrl.length === 0 || !rendererTarget) {
    return false;
  }
  let parsed;
  try {
    parsed = new URL(candidateUrl);
  } catch {
    return false;
  }

  // Never accept embedded credentials in any renderer URL.
  if (parsed.username !== "" || parsed.password !== "") {
    return false;
  }

  if (rendererTarget.isDevServer) {
    if (parsed.protocol !== "http:" && parsed.protocol !== "https:") {
      return false;
    }
    if (parsed.origin === "null" || parsed.origin !== rendererTarget.expectedOrigin) {
      return false;
    }
    return (
      parsed.protocol === rendererTarget.scheme &&
      parsed.hostname.toLowerCase() === rendererTarget.hostname &&
      parsed.port === rendererTarget.port
    );
  }

  // Packaged custom scheme: strict exact scheme + authority match.
  return (
    parsed.protocol === `${TROVE_APP_SCHEME}:` &&
    parsed.hostname.toLowerCase() === TROVE_APP_HOST &&
    parsed.port === ""
  );
}

module.exports = {
  TROVE_APP_SCHEME,
  TROVE_APP_HOST,
  isLoopbackHost,
  resolveRendererTarget,
  isTrustedRendererUrl,
};
