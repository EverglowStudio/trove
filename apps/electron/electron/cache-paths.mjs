/**
 * Per-role isolated media cache path resolution, trusted per-library persistence
 * paths, and atomic per-library PendingSaveAsLedger persistence for Trove Electron.
 *
 * Isolation invariants:
 * - `primary` -> `<root>/weft-file-cache/primary`
 * - `remote-sync` (`peerId`) -> `<root>/weft-file-cache/remote-sync/<safe-id>`
 * - `paired-management` (`nodeId`) -> `<root>/weft-file-cache/paired-management/<safe-id>`
 * - Per-library persistence files (`workspace.json`, `command-store.json`) live
 *   strictly under `<root>/library-state/<library-hash>/` and are derived solely
 *   in the trusted Main Process from verified library identity.
 * - Per-library PendingSaveAsLedger lives under `<root>/pending-save-as/<library-hash>.json`
 *   and supports persisting Rust's canonical opaque wire format
 *   `{ version, library_identity, workspace_id, entries }` verbatim.
 */

import crypto from "node:crypto";
import fsSync from "node:fs";
import fs from "node:fs/promises";
import path from "node:path";

export const CACHE_ROOT_SUBDIR = "weft-file-cache";
export const LEDGER_ROOT_SUBDIR = "pending-save-as";
export const LIBRARY_STATE_ROOT_SUBDIR = "library-state";
export const LEDGER_SCHEMA_VERSION = 1;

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
 * Derive trusted main-process persistence paths for a library strictly under `rootDir`.
 * Renderer IPC NEVER controls any of these file paths.
 */
export function resolveLibraryPersistencePaths({ rootDir, libraryKey }) {
  const resolvedRoot = assertRootDir(rootDir);
  const libraryHash = hashLibraryKey(libraryKey);
  const stateBase = path.resolve(resolvedRoot, LIBRARY_STATE_ROOT_SUBDIR);
  const stateDir = path.resolve(stateBase, libraryHash);
  const workspaceStorePath = path.resolve(stateDir, "workspace.json");
  const commandStorePath = path.resolve(stateDir, "command-store.json");
  const journalDir = path.resolve(stateDir, "journal");
  const ledger = resolvePendingSaveAsLedgerPath({ rootDir: resolvedRoot, libraryKey });

  if (
    !isStrictlyInside(stateBase, stateDir) ||
    !isStrictlyInside(stateDir, workspaceStorePath) ||
    !isStrictlyInside(stateDir, commandStorePath) ||
    !isStrictlyInside(stateDir, journalDir)
  ) {
    throw new RangeError(`Resolved library persistence paths escaped "${stateBase}"`);
  }

  return {
    libraryHash,
    stateDir,
    workspaceStorePath,
    commandStorePath,
    journalDir,
    pendingSaveAsLedgerPath: ledger.filePath,
  };
}

/**
 * Resolve the per-library PendingSaveAsLedger file path under `<root>/pending-save-as/<hash>.json`.
 */
export function resolvePendingSaveAsLedgerPath({ rootDir, libraryKey }) {
  const resolvedRoot = assertRootDir(rootDir);
  const ledgerBase = path.resolve(resolvedRoot, LEDGER_ROOT_SUBDIR);
  const libraryHash = hashLibraryKey(libraryKey);
  const filePath = path.resolve(ledgerBase, `${libraryHash}.json`);
  if (!isStrictlyInside(ledgerBase, filePath)) {
    throw new RangeError(`Resolved ledger path escaped "${ledgerBase}"`);
  }
  return { ledgerBase, libraryHash, filePath };
}

async function bestEffortSyncDir(dirPath) {
  let handle = null;
  try {
    handle = await fs.open(dirPath, "r");
    await handle.sync();
  } catch {
    // Directory fsync is not supported on all filesystems/platforms; ignore cleanly.
  } finally {
    if (handle) {
      await handle.close().catch(() => {});
    }
  }
}

/**
 * Write UTF-8 text atomically using temp file creation + fsync + atomic rename.
 */
export async function atomicWriteFile(filePath, content) {
  const dirPath = path.dirname(filePath);
  await fs.mkdir(dirPath, { recursive: true, mode: 0o700 });
  const suffix = `${process.pid}-${crypto.randomBytes(6).toString("hex")}`;
  const tmpPath = `${filePath}.${suffix}.tmp`;

  let handle = null;
  try {
    handle = await fs.open(tmpPath, "wx", 0o600);
    await handle.writeFile(content, "utf8");
    await handle.sync();
    await handle.close();
    handle = null;
    await fs.rename(tmpPath, filePath);
    await bestEffortSyncDir(dirPath);
  } catch (error) {
    if (handle) {
      await handle.close().catch(() => {});
    }
    await fs.unlink(tmpPath).catch(() => {});
    throw error;
  }
}

function normalizeLedgerEntry(entry, nowMs) {
  if (!entry || typeof entry !== "object") {
    throw new TypeError("PendingSaveAsLedger entry must be an object");
  }
  const token =
    typeof entry.token === "string" && entry.token.trim().length > 0
      ? entry.token.trim()
      : typeof entry.commandId === "string" && entry.commandId.trim().length > 0
        ? entry.commandId.trim()
        : null;
  if (!token) {
    throw new TypeError("PendingSaveAsLedger entry requires a non-empty token or commandId");
  }
  return {
    token,
    commandId:
      typeof entry.commandId === "string" && entry.commandId.trim().length > 0
        ? entry.commandId.trim()
        : token,
    sourceViewId: typeof entry.sourceViewId === "string" ? entry.sourceViewId : null,
    targetName: typeof entry.targetName === "string" ? entry.targetName : null,
    payloadJson: typeof entry.payloadJson === "string" ? entry.payloadJson : null,
    recordedAtMs:
      typeof entry.recordedAtMs === "number" && Number.isFinite(entry.recordedAtMs)
        ? Math.trunc(entry.recordedAtMs)
        : nowMs,
  };
}

function validateParsedLedger(parsed, expectedLibraryHash) {
  if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) {
    throw new Error("Ledger root must be a JSON object");
  }
  if (parsed.schemaVersion !== LEDGER_SCHEMA_VERSION) {
    throw new Error(`Unsupported ledger schemaVersion: ${String(parsed.schemaVersion)}`);
  }
  if (
    typeof parsed.libraryHash === "string" &&
    parsed.libraryHash.length > 0 &&
    parsed.libraryHash !== expectedLibraryHash
  ) {
    throw new Error("Ledger libraryHash does not match target library");
  }
  if (!Array.isArray(parsed.entries)) {
    throw new Error("Ledger entries must be an array");
  }
  const entries = [];
  for (const item of parsed.entries) {
    entries.push(normalizeLedgerEntry(item, Date.now()));
  }
  return {
    schemaVersion: LEDGER_SCHEMA_VERSION,
    libraryHash: expectedLibraryHash,
    updatedAtMs: typeof parsed.updatedAtMs === "number" ? parsed.updatedAtMs : 0,
    entries,
  };
}

/**
 * Validate Rust's canonical `ExportedSaveAsLedgerWire` JSON shape without mutating it.
 * Exact Rust wire schema: `{ version: 1, library_identity: String, workspace_id: String, entries: Vec }`.
 */
export function parseCanonicalRustLedgerJson(rawJson) {
  if (typeof rawJson !== "string" || rawJson.trim().length === 0) {
    throw new Error("Canonical Rust Save-As ledger JSON must be a non-empty string");
  }
  const parsed = JSON.parse(rawJson);
  if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) {
    throw new Error("Canonical Rust Save-As ledger root must be a JSON object");
  }
  if (parsed.version !== 1) {
    throw new Error(`Unsupported canonical Rust Save-As ledger version: ${String(parsed.version)}`);
  }
  if (typeof parsed.library_identity !== "string" || parsed.library_identity.trim().length === 0) {
    throw new Error("Canonical Rust Save-As ledger missing library_identity");
  }
  if (typeof parsed.workspace_id !== "string" || parsed.workspace_id.trim().length === 0) {
    throw new Error("Canonical Rust Save-As ledger missing workspace_id");
  }
  if (!Array.isArray(parsed.entries)) {
    throw new Error("Canonical Rust Save-As ledger entries must be an array");
  }
  return parsed;
}

/**
 * Atomic per-library PendingSaveAsLedger store supporting BOTH:
 * - Canonical opaque Rust wire persistence (`readCanonical` / `writeCanonical` / `removeCanonical`)
 *   where Rust exclusively owns schema & library identity validation, and
 * - Local structured ledger entries (`read` / `recordPending` / `markCompleted` / `clear`)
 *   with safe corrupt-file quarantine recovery.
 */
export class PendingSaveAsLedger {
  #filePath;
  #libraryHash;
  #clock;
  #queue = Promise.resolve();

  constructor({ rootDir, libraryKey, clock = () => Date.now() }) {
    const resolved = resolvePendingSaveAsLedgerPath({ rootDir, libraryKey });
    this.#filePath = resolved.filePath;
    this.#libraryHash = resolved.libraryHash;
    this.#clock = clock;
  }

  get filePath() {
    return this.#filePath;
  }

  get libraryHash() {
    return this.#libraryHash;
  }

  #enqueue(operation) {
    const next = this.#queue.then(operation, operation);
    this.#queue = next.then(
      () => undefined,
      () => undefined,
    );
    return next;
  }

  async #quarantineCorruptFileUnlocked() {
    const quarantinedPath = `${this.#filePath}.corrupt-${this.#clock()}-${crypto
      .randomBytes(4)
      .toString("hex")}.bak`;
    try {
      await fs.rename(this.#filePath, quarantinedPath);
      return quarantinedPath;
    } catch {
      return null;
    }
  }

  async #readUnlocked() {
    let raw;
    try {
      raw = await fs.readFile(this.#filePath, "utf8");
    } catch (error) {
      if (error && error.code === "ENOENT") {
        return { ok: true, recovered: false, quarantinedPath: null, error: null, entries: [] };
      }
      throw error;
    }

    try {
      const parsed = JSON.parse(raw);
      const valid = validateParsedLedger(parsed, this.#libraryHash);
      return {
        ok: true,
        recovered: false,
        quarantinedPath: null,
        error: null,
        entries: valid.entries,
      };
    } catch (parseError) {
      const quarantinedPath = await this.#quarantineCorruptFileUnlocked();
      return {
        ok: false,
        recovered: true,
        quarantinedPath,
        error: parseError?.message ?? String(parseError),
        entries: [],
      };
    }
  }

  async #writeEntriesUnlocked(entries) {
    const payload = {
      schemaVersion: LEDGER_SCHEMA_VERSION,
      libraryHash: this.#libraryHash,
      updatedAtMs: this.#clock(),
      entries,
    };
    await atomicWriteFile(this.#filePath, `${JSON.stringify(payload, null, 2)}\n`);
    return entries;
  }

  /**
   * Read Rust's canonical verbatim `ExportedSaveAsLedgerWire` JSON from disk.
   * Does NOT mutate or strip Rust fields; quarantines corrupt JSON cleanly.
   */
  readCanonical({ quarantineOnCorrupt = true } = {}) {
    return this.#enqueue(async () => {
      let raw;
      try {
        raw = await fs.readFile(this.#filePath, "utf8");
      } catch (error) {
        if (error && error.code === "ENOENT") {
          return {
            ok: true,
            exists: false,
            recovered: false,
            quarantinedPath: null,
            error: null,
            rawJson: null,
            parsed: null,
          };
        }
        throw error;
      }

      try {
        const parsed = parseCanonicalRustLedgerJson(raw);
        return {
          ok: true,
          exists: true,
          recovered: false,
          quarantinedPath: null,
          error: null,
          rawJson: raw,
          parsed,
        };
      } catch (parseError) {
        const quarantinedPath = quarantineOnCorrupt
          ? await this.#quarantineCorruptFileUnlocked()
          : null;
        return {
          ok: false,
          exists: true,
          recovered: Boolean(quarantinedPath),
          quarantinedPath,
          error: parseError?.message ?? String(parseError),
          rawJson: null,
          parsed: null,
        };
      }
    });
  }

  /**
   * Atomically persist Rust's canonical `exportPendingSaveAsLedgerJson()` string verbatim.
   * When `entries.length === 0`, removes the file cleanly so no empty ledger lingers on disk.
   */
  writeCanonical(rawJson) {
    return this.#enqueue(async () => {
      const parsed = parseCanonicalRustLedgerJson(rawJson);
      if (parsed.entries.length === 0) {
        try {
          await fs.unlink(this.#filePath);
        } catch (error) {
          if (!error || error.code !== "ENOENT") throw error;
        }
        return { removed: true, entries: [] };
      }
      await atomicWriteFile(this.#filePath, rawJson.endsWith("\n") ? rawJson : `${rawJson}\n`);
      return { removed: false, entries: parsed.entries };
    });
  }

  removeCanonical() {
    return this.#enqueue(async () => {
      try {
        await fs.unlink(this.#filePath);
      } catch (error) {
        if (!error || error.code !== "ENOENT") throw error;
      }
      return { removed: true };
    });
  }

  read() {
    return this.#enqueue(() => this.#readUnlocked());
  }

  recordPending(entry) {
    return this.#enqueue(async () => {
      const normalized = normalizeLedgerEntry(entry, this.#clock());
      const state = await this.#readUnlocked();
      const filtered = state.entries.filter((item) => item.token !== normalized.token);
      filtered.push(normalized);
      await this.#writeEntriesUnlocked(filtered);
      return {
        entry: normalized,
        entries: filtered,
        recovered: state.recovered,
        quarantinedPath: state.quarantinedPath,
      };
    });
  }

  markCompleted(token) {
    if (typeof token !== "string" || token.trim().length === 0) {
      return Promise.reject(new TypeError("token must be a non-empty string"));
    }
    const trimmed = token.trim();
    return this.#enqueue(async () => {
      const state = await this.#readUnlocked();
      const nextEntries = state.entries.filter(
        (item) => item.token !== trimmed && item.commandId !== trimmed,
      );
      const removed = nextEntries.length !== state.entries.length;
      if (removed || state.recovered) {
        await this.#writeEntriesUnlocked(nextEntries);
      }
      return {
        removed,
        entries: nextEntries,
        recovered: state.recovered,
        quarantinedPath: state.quarantinedPath,
      };
    });
  }

  clear() {
    return this.#enqueue(async () => {
      await this.#writeEntriesUnlocked([]);
      return { entries: [] };
    });
  }
}

export function createPendingSaveAsLedger(options) {
  return new PendingSaveAsLedger(options);
}

/**
 * Synchronous atomic durable file-backed `UiStoragePort` for Rust `TroveUiCommandJournal`
 * and `TroveUiApp.attach_storage_port` (Sinks 9b & 10a).
 *
 * Uses temp-file creation (`wx`, 0600) + `fsyncSync` + atomic `renameSync`, storing
 * every `(namespace, key)` strictly inside `<rootDir>/library-state/<hash>/journal/`.
 */
export function createAtomicFileUiStoragePort({ rootDir, libraryKey }) {
  const { journalDir } = resolveLibraryPersistencePaths({ rootDir, libraryKey });
  fsSync.mkdirSync(journalDir, { recursive: true, mode: 0o700 });

  function slotFilePath(namespace, key) {
    if (typeof namespace !== "string" || namespace.trim().length === 0 || CONTROL_CHAR_RE.test(namespace)) {
      throw new RangeError("UiStoragePort namespace must be a non-empty valid string");
    }
    if (typeof key !== "string" || key.trim().length === 0 || CONTROL_CHAR_RE.test(key)) {
      throw new RangeError("UiStoragePort key must be a non-empty valid string");
    }
    const safeNs = namespace.replace(/[^a-zA-Z0-9_-]/g, "_").slice(0, 32) || "slot";
    const digest = crypto.createHash("sha256").update(`${namespace}\0${key}`).digest("hex");
    const candidate = path.resolve(journalDir, `${safeNs}-${digest}.json`);
    if (!isStrictlyInside(journalDir, candidate)) {
      throw new RangeError(`UiStoragePort path escaped "${journalDir}"`);
    }
    return candidate;
  }

  function readSlotSync(filePath) {
    try {
      const raw = fsSync.readFileSync(filePath, "utf8");
      return raw.length > 0 ? raw : null;
    } catch (error) {
      if (error && error.code === "ENOENT") return null;
      throw error;
    }
  }

  function writeSlotAtomicSync(filePath, payload) {
    const normalized = typeof payload === "string" && payload.length > 0 ? payload : null;
    if (normalized === null) {
      try {
        fsSync.unlinkSync(filePath);
      } catch (error) {
        if (!error || error.code !== "ENOENT") throw error;
      }
      return;
    }
    fsSync.mkdirSync(journalDir, { recursive: true, mode: 0o700 });
    const tmpPath = `${filePath}.${process.pid}-${crypto.randomBytes(6).toString("hex")}.tmp`;
    let fd = null;
    try {
      fd = fsSync.openSync(tmpPath, "wx", 0o600);
      fsSync.writeFileSync(fd, normalized, "utf8");
      fsSync.fsyncSync(fd);
      fsSync.closeSync(fd);
      fd = null;
      fsSync.renameSync(tmpPath, filePath);
    } catch (error) {
      if (fd !== null) {
        try {
          fsSync.closeSync(fd);
        } catch {
          // Ignore close error on rollback
        }
      }
      try {
        fsSync.unlinkSync(tmpPath);
      } catch {
        // Ignore temp cleanup failure
      }
      throw error;
    }
  }

  return Object.freeze({
    journalDir,
    load(namespace, key) {
      return readSlotSync(slotFilePath(namespace, key));
    },
    save(namespace, key, payload) {
      writeSlotAtomicSync(slotFilePath(namespace, key), payload ?? null);
    },
    compareAndSwap(namespace, key, expected, next) {
      const filePath = slotFilePath(namespace, key);
      const current = readSlotSync(filePath);
      const expectedNorm = typeof expected === "string" && expected.length > 0 ? expected : null;
      if (current !== expectedNorm) {
        return false;
      }
      writeSlotAtomicSync(filePath, next ?? null);
      return true;
    },
  });
}
