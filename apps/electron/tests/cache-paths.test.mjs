import { afterEach, beforeEach, describe, expect, test } from "bun:test";
import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";

import {
  CACHE_ROLES,
  PendingSaveAsLedger,
  createAtomicFileUiStoragePort,
  createPendingSaveAsLedger,
  ensureIsolatedCacheDir,
  isStrictlyInside,
  parseCanonicalRustLedgerJson,
  resolveIsolatedCacheDir,
  resolveLibraryPersistencePaths,
  resolvePendingSaveAsLedgerPath,
  sanitizeScopedId,
} from "../electron/cache-paths.mjs";

let tempRoot;

beforeEach(async () => {
  tempRoot = await fs.mkdtemp(path.join(os.tmpdir(), "trove-electron-cache-test-"));
});

afterEach(async () => {
  if (tempRoot) {
    await fs.rm(tempRoot, { recursive: true, force: true });
    tempRoot = null;
  }
});

describe("cache-paths isolated per-role directories & trusted persistence layout", () => {
  test("resolves disjoint per-role directories strictly inside weft-file-cache", async () => {
    const cacheBase = path.resolve(tempRoot, "weft-file-cache");

    const primary = resolveIsolatedCacheDir({
      rootDir: tempRoot,
      role: CACHE_ROLES.PRIMARY,
    });
    const syncPeerA = resolveIsolatedCacheDir({
      rootDir: tempRoot,
      role: CACHE_ROLES.REMOTE_SYNC,
      peerId: "peer-alpha",
    });
    const syncPeerB = resolveIsolatedCacheDir({
      rootDir: tempRoot,
      role: CACHE_ROLES.REMOTE_SYNC,
      peerId: "peer-beta",
    });
    const pairedNodeA = resolveIsolatedCacheDir({
      rootDir: tempRoot,
      role: CACHE_ROLES.PAIRED_MANAGEMENT,
      nodeId: "peer-alpha",
    });

    expect(primary).toBe(path.join(cacheBase, "primary"));
    expect(syncPeerA.startsWith(path.join(cacheBase, "remote-sync") + path.sep)).toBe(true);
    expect(pairedNodeA.startsWith(path.join(cacheBase, "paired-management") + path.sep)).toBe(true);

    for (const dir of [primary, syncPeerA, syncPeerB, pairedNodeA]) {
      expect(isStrictlyInside(cacheBase, dir)).toBe(true);
    }

    expect(new Set([primary, syncPeerA, syncPeerB, pairedNodeA]).size).toBe(4);

    const created = await ensureIsolatedCacheDir({
      rootDir: tempRoot,
      role: CACHE_ROLES.REMOTE_SYNC,
      peerId: "peer-alpha",
    });
    const stat = await fs.stat(created);
    expect(stat.isDirectory()).toBe(true);
  });

  test("derives trusted per-library persistence paths strictly under library-state and pending-save-as", () => {
    const pA = resolveLibraryPersistencePaths({
      rootDir: tempRoot,
      libraryKey: "openExisting:ws-1:node-a:/data/a",
    });
    const pB = resolveLibraryPersistencePaths({
      rootDir: tempRoot,
      libraryKey: "openExisting:ws-1:node-a:/data/b",
    });

    expect(isStrictlyInside(path.join(tempRoot, "library-state"), pA.workspaceStorePath)).toBe(true);
    expect(isStrictlyInside(path.join(tempRoot, "library-state"), pA.commandStorePath)).toBe(true);
    expect(isStrictlyInside(path.join(tempRoot, "pending-save-as"), pA.pendingSaveAsLedgerPath)).toBe(true);
    expect(pA.workspaceStorePath).not.toBe(pB.workspaceStorePath);
    expect(pA.commandStorePath).not.toBe(pB.commandStorePath);
  });

  test("prevents case-insensitive and character-normalization collisions via SHA-256 suffix", () => {
    const segLower = sanitizeScopedId("node:alpha", "nodeId", CACHE_ROLES.PAIRED_MANAGEMENT);
    const segUnderscore = sanitizeScopedId("node_alpha", "nodeId", CACHE_ROLES.PAIRED_MANAGEMENT);
    const segUpper = sanitizeScopedId("Node:Alpha", "nodeId", CACHE_ROLES.PAIRED_MANAGEMENT);

    expect(new Set([segLower, segUnderscore, segUpper]).size).toBe(3);
  });

  test("rejects path traversal, separators, empty IDs, control chars, and invalid roles", () => {
    const maliciousIds = [
      "",
      "   ",
      " leading",
      "trailing ",
      ".",
      "..",
      "../escape",
      "a/../b",
      "a/b",
      "a\\b",
      "/etc/passwd",
      "peer\0null",
      "peer\nnewline",
    ];

    for (const bad of maliciousIds) {
      expect(() =>
        resolveIsolatedCacheDir({
          rootDir: tempRoot,
          role: CACHE_ROLES.REMOTE_SYNC,
          peerId: bad,
        }),
      ).toThrow();
      expect(() =>
        resolveIsolatedCacheDir({
          rootDir: tempRoot,
          role: CACHE_ROLES.PAIRED_MANAGEMENT,
          nodeId: bad,
        }),
      ).toThrow();
    }

    expect(() =>
      resolveIsolatedCacheDir({ rootDir: tempRoot, role: "unknown-role" }),
    ).toThrow();

    expect(() =>
      resolveIsolatedCacheDir({
        rootDir: tempRoot,
        role: CACHE_ROLES.PRIMARY,
        peerId: "unexpected",
      }),
    ).toThrow();

    expect(() =>
      resolveIsolatedCacheDir({
        rootDir: "",
        role: CACHE_ROLES.PRIMARY,
      }),
    ).toThrow();
  });
});

describe("PendingSaveAsLedger atomic persistence, canonical Rust wire format, and recovery", () => {
  test("persists and reads Rust canonical ExportedSaveAsLedgerWire JSON verbatim and unlinks when empty", async () => {
    const ledger = createPendingSaveAsLedger({
      rootDir: tempRoot,
      libraryKey: "openExisting:ws-rust:node-1:/data/lib",
    });

    const canonicalPayload = JSON.stringify({
      version: 1,
      library_identity: "lib:v1:abc123",
      workspace_id: "ws-rust",
      entries: [
        {
          key: { workspace_id: "ws-rust", source_item_id: "view-1" },
          command: { command_id: "cmd-save-99", awaiting_reconcile: true },
          seq: 1,
        },
      ],
    });
    expect(parseCanonicalRustLedgerJson(canonicalPayload).library_identity).toBe("lib:v1:abc123");

    const written = await ledger.writeCanonical(canonicalPayload);
    expect(written.removed).toBe(false);
    expect(written.entries).toHaveLength(1);

    const readBack = await ledger.readCanonical();
    expect(readBack.ok).toBe(true);
    expect(readBack.exists).toBe(true);
    expect(JSON.parse(readBack.rawJson)).toEqual(JSON.parse(canonicalPayload));

    // Empty entries cleanly unlinks file on disk.
    const emptyPayload = JSON.stringify({
      version: 1,
      library_identity: "lib:v1:abc123",
      workspace_id: "ws-rust",
      entries: [],
    });
    const cleared = await ledger.writeCanonical(emptyPayload);
    expect(cleared.removed).toBe(true);

    const afterClear = await ledger.readCanonical();
    expect(afterClear.ok).toBe(true);
    expect(afterClear.exists).toBe(false);
  });

  test("atomically persists, updates, marks completed, and clears structured entries with zero leftover tmp files", async () => {
    const ledger = createPendingSaveAsLedger({
      rootDir: tempRoot,
      libraryKey: "daemon:ws-1:node-1:/tmp/platform.sock",
    });
    expect(ledger).toBeInstanceOf(PendingSaveAsLedger);

    const initial = await ledger.read();
    expect(initial.ok).toBe(true);
    expect(initial.recovered).toBe(false);
    expect(initial.entries).toEqual([]);

    const rec1 = await ledger.recordPending({
      token: "cmd-save-1",
      sourceViewId: "view-all",
      targetName: "Favorites 2026",
      payloadJson: JSON.stringify({ command_id: "cmd-save-1" }),
    });
    expect(rec1.entries).toHaveLength(1);
    expect(rec1.entries[0].token).toBe("cmd-save-1");

    await ledger.recordPending({
      token: "cmd-save-1",
      sourceViewId: "view-all",
      targetName: "Favorites Renamed",
    });
    await ledger.recordPending({
      token: "cmd-save-2",
      sourceViewId: "view-recent",
      targetName: "Recent Copy",
    });

    const reread = await ledger.read();
    expect(reread.ok).toBe(true);
    expect(reread.entries).toHaveLength(2);
    expect(reread.entries.find((e) => e.token === "cmd-save-1")?.targetName).toBe(
      "Favorites Renamed",
    );

    await Promise.all([
      ledger.recordPending({ token: "cmd-save-3", targetName: "Third" }),
      ledger.markCompleted("cmd-save-1"),
      ledger.recordPending({ token: "cmd-save-4", targetName: "Fourth" }),
    ]);

    const afterConcurrent = await ledger.read();
    expect(afterConcurrent.ok).toBe(true);
    expect(afterConcurrent.entries.map((e) => e.token).sort()).toEqual([
      "cmd-save-2",
      "cmd-save-3",
      "cmd-save-4",
    ]);

    const ledgerDir = path.dirname(ledger.filePath);
    const files = await fs.readdir(ledgerDir);
    expect(files.some((name) => name.endsWith(".tmp"))).toBe(false);

    await ledger.clear();
    const afterClear = await ledger.read();
    expect(afterClear.ok).toBe(true);
    expect(afterClear.entries).toEqual([]);
  });

  test("quarantines corrupt ledger JSON cleanly and recovers without losing evidence", async () => {
    const libraryKey = "openExisting:ws-corrupt:node-a:/data/lib";
    const { filePath } = resolvePendingSaveAsLedgerPath({ rootDir: tempRoot, libraryKey });
    await fs.mkdir(path.dirname(filePath), { recursive: true });
    await fs.writeFile(filePath, "{corrupt json not valid", "utf8");

    const ledger = createPendingSaveAsLedger({ rootDir: tempRoot, libraryKey });
    const result = await ledger.readCanonical();
    expect(result.ok).toBe(false);
    expect(result.recovered).toBe(true);
    expect(typeof result.quarantinedPath).toBe("string");

    const quarantinedContent = await fs.readFile(result.quarantinedPath, "utf8");
    expect(quarantinedContent).toBe("{corrupt json not valid");
  });

  test("isolates ledgers per library identity", async () => {
    const ledgerA = createPendingSaveAsLedger({ rootDir: tempRoot, libraryKey: "lib-A" });
    const ledgerB = createPendingSaveAsLedger({ rootDir: tempRoot, libraryKey: "lib-B" });
    expect(ledgerA.filePath).not.toBe(ledgerB.filePath);

    await ledgerA.recordPending({ token: "tok-A" });
    expect((await ledgerA.read()).entries).toHaveLength(1);
    expect((await ledgerB.read()).entries).toHaveLength(0);
  });
});

describe("createAtomicFileUiStoragePort durable atomic CAS storage for Rust UiStoragePort", () => {
  test("supports atomic load, save, compareAndSwap, delete, and restart persistence with zero tmp leftovers", async () => {
    const libraryKey = "openExisting:ws-journal:node-1:/data/lib";
    const port1 = createAtomicFileUiStoragePort({ rootDir: tempRoot, libraryKey });

    expect(port1.load("ordinary_commands", "ws-journal")).toBeNull();
    expect(port1.compareAndSwap("save_as", "lib-1", null, '{"v":1}')).toBe(true);
    expect(port1.load("save_as", "lib-1")).toBe('{"v":1}');

    // CAS mismatch MUST fail atomically without overwriting!
    expect(port1.compareAndSwap("save_as", "lib-1", '{"v":999}', '{"v":2}')).toBe(false);
    expect(port1.load("save_as", "lib-1")).toBe('{"v":1}');

    // Matching expected succeeds and survives a fresh port instance (restart durability)!
    expect(port1.compareAndSwap("save_as", "lib-1", '{"v":1}', '{"v":2}')).toBe(true);
    const prefsJson = JSON.stringify({
      columns: [
        {
          field_key: "work.title",
          label: "Title",
          width: 300,
          min_width: 160,
          sortable: true,
          compact_priority: 0,
        },
      ],
    });
    port1.save("list_column_preferences", "recent_imports", prefsJson);

    const port2 = createAtomicFileUiStoragePort({ rootDir: tempRoot, libraryKey });
    expect(port2.load("save_as", "lib-1")).toBe('{"v":2}');
    expect(port2.load("list_column_preferences", "recent_imports")).toBe(prefsJson);

    // Delete via save(ns, key, null) and CAS(..., null)
    expect(port2.compareAndSwap("save_as", "lib-1", '{"v":2}', null)).toBe(true);
    expect(port2.load("save_as", "lib-1")).toBeNull();
    port2.save("list_column_preferences", "recent_imports", null);
    expect(port2.load("list_column_preferences", "recent_imports")).toBeNull();

    // Verify path containment & zero leftover .tmp files
    const paths = resolveLibraryPersistencePaths({ rootDir: tempRoot, libraryKey });
    expect(isStrictlyInside(path.join(tempRoot, "library-state"), paths.journalDir)).toBe(true);
    const files = await fs.readdir(paths.journalDir);
    expect(files.some((f) => f.endsWith(".tmp"))).toBe(false);
    expect(() => port2.load("", "k")).toThrow();
    expect(() => port2.load("ns\0bad", "k")).toThrow();
  });
});
