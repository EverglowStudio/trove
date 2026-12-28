/**
 * Per-role isolated media cache path resolution and trusted per-library SQLite
 * client-state path derivation for Trove Electron.
 *
 * Isolation invariants:
 * - `primary` -> `<root>/weft-file-cache/primary`
 * - `remote-sync` (`peerId`) -> `<root>/weft-file-cache/remote-sync/<safe-id>`
 * - `paired-management` (`nodeId`) -> `<root>/weft-file-cache/paired-management/<safe-id>`
 * - Per-library client state (`client-state.sqlite`) lives strictly under
 *   `<root>/library-state/<library-hash>/` and is derived solely in the trusted
 *   Main Process from verified library identity. Rust exclusively owns SQLite
 *   persistence for the command journal, Save-As CAS, column preferences, and
 *   workspace state.
 */

import crypto from "node:crypto";
import fs from "node:fs/promises";
import path from "node:path";

export const CACHE_ROOT_SUBDIR = "weft-file-cache";
export const LIBRARY_STATE_ROOT_SUBDIR = "library-state";
export const CLIENT_STATE_DB_FILENAME = "client-state.sqlite";

export const CACHE_ROLES = Object.freeze({
  PRIMARY: "primary",
  REMOTE_SYNC: "remote-sync",
  PAIRED_MANAGEMENT: "paired-management",
});

const VALID_ROLE_SET = new Set(Object.values(CACHE_ROLES));
const CONTROL_CHAR_RE = /[\u0000-\u001f\u007f]/;

function assertRootDir(rootDir) {
  if (typeof rootDir !== "string" || rootDir.trim().length === 0) {
    throw new RangeError("rootDir must be a non-empty directory path");
  }
  if (CONTROL_CHAR_RE.test(rootDir)) {
    throw new RangeError("rootDir contains forbidden control characters");
  }
  return path.resolve(rootDir);
}

/**
 * Verify `candidatePath` is strictly nested inside `baseDir` (never equal to
 * `baseDir` and never escaping via `..` or absolute segments).
 */
export function isStrictlyInside(baseDir, candidatePath) {
  const resolvedBase = path.resolve(baseDir);
  const resolvedCandidate = path.resolve(candidatePath);
  const rel = path.relative(resolvedBase, resolvedCandidate);
  return rel.length > 0 && !rel.startsWith("..") && !path.isAbsolute(rel);
}

/**
 * Validate and convert a dynamic peer/node identifier into a collision-free,
 * traversal-proof directory segment.
 */
export function sanitizeScopedId(rawId, label, roleSalt = "") {
  if (typeof rawId !== "string") {
    throw new RangeError(`${label} must be a non-empty string`);
  }
  if (CONTROL_CHAR_RE.test(rawId)) {
    throw new RangeError(`${label} contains forbidden control characters`);
  }
  const trimmed = rawId.trim();
  if (trimmed.length === 0 || trimmed.length > 256) {
    throw new RangeError(`${label} must be between 1 and 256 characters`);
  }
  if (trimmed !== rawId) {
    throw new RangeError(`${label} must not contain leading or trailing whitespace`);
  }
  // Explicitly reject path separators and traversal segments instead of silently rewriting.
  if (
    trimmed === "." ||
    trimmed === ".." ||
    trimmed.includes("/") ||
    trimmed.includes("\\") ||
    trimmed.includes("..")
  ) {
    throw new RangeError(`${label} contains forbidden path traversal characters`);
  }

  const safePrefix =
    trimmed
      .replace(/[^a-zA-Z0-9._-]/g, "_")
      .replace(/^\.+/, "_")
      .slice(0, 32) || "id";
  const digest = crypto
    .createHash("sha256")
    .update(`${roleSalt}\0${trimmed}`)
    .digest("hex")
    .slice(0, 16);
  return `${safePrefix}-${digest}`;
}

/**
 * Resolve the isolated `weft-file-cache` directory for a given host role.
 */
export function resolveIsolatedCacheDir({ rootDir, role, peerId, nodeId }) {
  const resolvedRoot = assertRootDir(rootDir);
  const cacheBase = path.resolve(resolvedRoot, CACHE_ROOT_SUBDIR);

  if (typeof role !== "string" || !VALID_ROLE_SET.has(role)) {
    throw new RangeError(
      `Invalid cache role "${String(role)}"; expected one of ${Object.values(CACHE_ROLES).join(", ")}`,
    );
  }

  let targetDir;
  if (role === CACHE_ROLES.PRIMARY) {
    if (peerId != null && String(peerId).length > 0) {
      throw new RangeError('Cache role "primary" does not accept a peerId');
    }
    if (nodeId != null && String(nodeId).length > 0) {
      throw new RangeError('Cache role "primary" does not accept a nodeId');
    }
    targetDir = path.resolve(cacheBase, "primary");
  } else if (role === CACHE_ROLES.REMOTE_SYNC) {
    const safePeer = sanitizeScopedId(peerId, "peerId", CACHE_ROLES.REMOTE_SYNC);
    targetDir = path.resolve(cacheBase, "remote-sync", safePeer);
  } else {
    const safeNode = sanitizeScopedId(nodeId, "nodeId", CACHE_ROLES.PAIRED_MANAGEMENT);
    targetDir = path.resolve(cacheBase, "paired-management", safeNode);
  }

  if (!isStrictlyInside(cacheBase, targetDir)) {
    throw new RangeError(`Resolved cache directory escaped "${cacheBase}"`);
  }
  return targetDir;
}

/**
 * Resolve and create the isolated cache directory with owner-only permissions.
 */
export async function ensureIsolatedCacheDir(options) {
  const dir = resolveIsolatedCacheDir(options);
  await fs.mkdir(dir, { recursive: true, mode: 0o700 });
  return dir;
}

/**
 * Compute a deterministic hash key for a library identity.
 */
export function hashLibraryKey(libraryKey) {
  if (typeof libraryKey !== "string" || libraryKey.trim().length === 0) {
    throw new RangeError("libraryKey must be a non-empty string");
  }
  return crypto.createHash("sha256").update(libraryKey).digest("hex").slice(0, 32);
}

/**
 * Derive the single trusted main-process SQLite client-state database path for a
 * library strictly under `<rootDir>/library-state/<library-hash>/client-state.sqlite`.
 * Renderer IPC NEVER controls any persistence file path.
 */
export function resolveLibraryPersistencePaths({ rootDir, libraryKey }) {
  const resolvedRoot = assertRootDir(rootDir);
  const libraryHash = hashLibraryKey(libraryKey);
  const stateBase = path.resolve(resolvedRoot, LIBRARY_STATE_ROOT_SUBDIR);
  const stateDir = path.resolve(stateBase, libraryHash);
  const clientStateDbPath = path.resolve(stateDir, CLIENT_STATE_DB_FILENAME);

  if (
    !isStrictlyInside(stateBase, stateDir) ||
    !isStrictlyInside(stateDir, clientStateDbPath)
  ) {
    throw new RangeError(`Resolved library persistence paths escaped "${stateBase}"`);
  }

  return {
    libraryHash,
    stateDir,
    clientStateDbPath,
  };
}
