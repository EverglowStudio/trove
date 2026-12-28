/**
 * Node N-API loader and feature-surface validator for Trove's generated
 * `weft-bindgen` Electron package (`target/bindings/trove-electron`).
 *
 * Matches the layout produced by `tools/electron-bindings.py build` with
 * required Rust features `native-file-bindings,owned-byte-bindings`.
 */

import fs from "node:fs";
import path from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";

const MODULE_DIR = path.dirname(fileURLToPath(import.meta.url));
const DEFAULT_REPO_ROOT = path.resolve(MODULE_DIR, "../../..");

export const DEFAULT_BINDINGS_RELATIVE_DIR = "target/bindings/trove-electron";
export const PACKAGED_BINDINGS_RELATIVE_DIR = "bindings/trove-electron";
export const PLATFORM_ENTRY_RELATIVE_PATH = "src/ffi/node/platform.js";
export const REQUIRED_CARGO_FEATURES = Object.freeze([
  "native-file-bindings",
  "owned-byte-bindings",
]);
export const REQUIRED_PLATFORM_EXPORTS = Object.freeze([
  "trove_ffi",
  "releaseReference",
  "close",
]);
export const REQUIRED_LIBRARY_CONSTRUCTORS = Object.freeze([
  "connectDaemon",
  "openExisting",
  "initializeLocal",
]);

function makeBindingsError(code, message, details = {}) {
  const error = new Error(message);
  error.code = code;
  Object.assign(error, details);
  return error;
}

/**
 * Resolve generated Electron Node N-API package paths.
 *
 * Security invariant (P0-1):
 * - When `isPackaged === true`, `env.TROVE_ELECTRON_BINDINGS_DIR` and external
 *   overrides are UNCONDITIONALLY ignored; bindings are locked strictly inside
 *   the packaged app's fixed resources directory.
 */
export function resolveBindingsPaths({
  bindingsDir,
  repoRoot = DEFAULT_REPO_ROOT,
  env = process.env,
  isPackaged = false,
  resourcesPath = process.resourcesPath,
} = {}) {
  let configured;
  if (isPackaged) {
    const baseResources =
      typeof resourcesPath === "string" && resourcesPath.trim().length > 0
        ? resourcesPath.trim()
        : path.resolve(repoRoot);
    configured = path.join(path.resolve(baseResources), PACKAGED_BINDINGS_RELATIVE_DIR);
  } else if (typeof bindingsDir === "string" && bindingsDir.trim().length > 0) {
    configured = bindingsDir.trim();
  } else if (
    typeof env?.TROVE_ELECTRON_BINDINGS_DIR === "string" &&
    env.TROVE_ELECTRON_BINDINGS_DIR.trim().length > 0
  ) {
    configured = env.TROVE_ELECTRON_BINDINGS_DIR.trim();
  } else {
    configured = path.join(path.resolve(repoRoot), DEFAULT_BINDINGS_RELATIVE_DIR);
  }

  const packageDir = path.resolve(configured);
  return {
    isPackaged: Boolean(isPackaged),
    packageDir,
    platformEntry: path.join(packageDir, PLATFORM_ENTRY_RELATIVE_PATH),
    indexEntry: path.join(packageDir, "src/ffi/node/index.js"),
    declarationPath: path.join(packageDir, "src/ffi/components/trove_ffi/index.d.ts"),
    addonDir: path.join(packageDir, "artifacts/node"),
  };
}

/**
 * Validate that a loaded Node bindings module exposes all required lifecycle
 * hooks and feature-gated Rust FFI symbols (`native-file-bindings` +
 * `owned-byte-bindings`).
 */
export function validateBindingsModule(mod, sourceLabel = "trove-electron bindings") {
  if (!mod || typeof mod !== "object") {
    throw makeBindingsError(
      "BINDINGS_INVALID_MODULE",
      `Loaded ${sourceLabel} did not export an object. Rebuild with "python3 tools/electron-bindings.py build".`,
    );
  }

  const missingTop = [];
  if (!mod.trove_ffi || typeof mod.trove_ffi !== "object") missingTop.push("trove_ffi");
  if (typeof mod.releaseReference !== "function") missingTop.push("releaseReference");
  if (typeof mod.close !== "function") missingTop.push("close");
  if (missingTop.length > 0) {
    throw makeBindingsError(
      "BINDINGS_MISSING_EXPORTS",
      `${sourceLabel} is missing required platform exports (${missingTop.join(", ")}). Rebuild with "python3 tools/electron-bindings.py build".`,
      { missingExports: missingTop },
    );
  }

  const api = mod.trove_ffi;
  const TroveLibrary = api.TroveLibrary;
  if (!TroveLibrary || (typeof TroveLibrary !== "function" && typeof TroveLibrary !== "object")) {
    throw makeBindingsError(
      "BINDINGS_MISSING_EXPORTS",
      `${sourceLabel} is missing trove_ffi.TroveLibrary. Rebuild with "python3 tools/electron-bindings.py build".`,
    );
  }

  const missingLibraryCtors = REQUIRED_LIBRARY_CONSTRUCTORS.filter(
    (name) => typeof TroveLibrary[name] !== "function",
  );
  if (missingLibraryCtors.length > 0) {
    throw makeBindingsError(
      "BINDINGS_MISSING_NATIVE_FILE_FEATURE",
      `${sourceLabel} is missing native-file-bindings constructors on TroveLibrary (${missingLibraryCtors.join(", ")}). Rebuild with "python3 tools/electron-bindings.py build" so features "${REQUIRED_CARGO_FEATURES.join(",")}" are enabled.`,
      { missingSymbols: missingLibraryCtors },
    );
  }
  if (
    typeof TroveLibrary === "function" &&
    (typeof TroveLibrary.prototype?.canonicalClientStateScope !== "function" ||
      typeof TroveLibrary.prototype?.defaultClientStateDbPath !== "function")
  ) {
    throw makeBindingsError(
      "BINDINGS_MISSING_EXPORTS",
      `${sourceLabel} is missing canonical scope helpers on TroveLibrary.prototype (canonicalClientStateScope, defaultClientStateDbPath). Rebuild with "python3 tools/electron-bindings.py build".`,
    );
  }

  const TroveUiApp = api.TroveUiApp;
  if (
    !TroveUiApp ||
    (typeof TroveUiApp !== "function" && typeof TroveUiApp !== "object") ||
    typeof TroveUiApp.fromLibrary !== "function"
  ) {
    throw makeBindingsError(
      "BINDINGS_MISSING_EXPORTS",
      `${sourceLabel} is missing trove_ffi.TroveUiApp.fromLibrary. Rebuild with "python3 tools/electron-bindings.py build".`,
    );
  }
  if (
    typeof TroveUiApp === "function" &&
    typeof TroveUiApp.prototype?.openCoordinator !== "function"
  ) {
    throw makeBindingsError(
      "BINDINGS_MISSING_EXPORTS",
      `${sourceLabel} is missing single-root trove_ffi.TroveUiApp.prototype.openCoordinator. Rebuild with "python3 tools/electron-bindings.py build".`,
    );
  }

  const TroveMediaBuffer = api.TroveMediaBuffer;
  const hasCopyBytes = Boolean(
    TroveMediaBuffer &&
      (typeof TroveMediaBuffer.prototype?.copyBytes === "function" ||
        typeof TroveMediaBuffer.copyBytes === "function"),
  );
  if (!hasCopyBytes) {
    throw makeBindingsError(
      "BINDINGS_MISSING_OWNED_BYTE_FEATURE",
      `${sourceLabel} is missing owned-byte-bindings method TroveMediaBuffer.prototype.copyBytes. Rebuild with "python3 tools/electron-bindings.py build" so features "${REQUIRED_CARGO_FEATURES.join(",")}" are enabled.`,
    );
  }

  return {
    trove_ffi: api,
    releaseReference: mod.releaseReference,
    close: mod.close,
    session: mod.session ?? null,
    UniffiError: mod.UniffiError ?? api.UniffiError ?? null,
  };
}

/**
 * Load and validate the generated Electron Node N-API bindings module.
 */
export async function loadElectronBindings(options = {}) {
  const {
    bindingsDir,
    repoRoot = DEFAULT_REPO_ROOT,
    env = process.env,
    isPackaged = false,
    resourcesPath = process.resourcesPath,
    existsSync = fs.existsSync,
    importer = (href) => import(href),
  } = options;

  const paths = resolveBindingsPaths({ bindingsDir, repoRoot, env, isPackaged, resourcesPath });
  if (!existsSync(paths.platformEntry)) {
    const missingMessage = isPackaged
      ? `Packaged Trove Electron Node N-API bindings were not found at "${paths.platformEntry}". Reinstall or rebuild the packaged application bundle.`
      : `Trove Electron Node N-API bindings were not found at "${paths.platformEntry}". Run "python3 tools/electron-bindings.py build" from the repository root (or set TROVE_ELECTRON_BINDINGS_DIR) before starting Electron.`;
    throw makeBindingsError("BINDINGS_NOT_BUILT", missingMessage, {
      expectedPath: paths.platformEntry,
      packageDir: paths.packageDir,
      isPackaged: Boolean(isPackaged),
    });
  }

  let rawModule;
  try {
    rawModule = await importer(pathToFileURL(paths.platformEntry).href);
  } catch (cause) {
    throw makeBindingsError(
      "BINDINGS_LOAD_FAILED",
      `Failed to import Trove Electron Node N-API bindings from "${paths.platformEntry}": ${cause?.message ?? String(cause)}. Rebuild with "python3 tools/electron-bindings.py build".`,
      { expectedPath: paths.platformEntry, cause },
    );
  }

  const validated = validateBindingsModule(rawModule, paths.platformEntry);
  return {
    ...validated,
    paths,
  };
}
