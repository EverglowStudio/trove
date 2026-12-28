import { afterEach, beforeEach, describe, expect, test } from "bun:test";
import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";

import * as cachePaths from "../electron/cache-paths.mjs";
import {
  CACHE_ROLES,
  ensureIsolatedCacheDir,
  isStrictlyInside,
  resolveIsolatedCacheDir,
  resolveLibraryPersistencePaths,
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

describe("cache-paths isolated per-role directories & single SQLite persistence path", () => {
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

  test("derives a single trusted per-library SQLite client-state DB path strictly under library-state", () => {
    const pA = resolveLibraryPersistencePaths({
      rootDir: tempRoot,
      libraryKey: "openExisting:ws-1:node-a:/data/a",
    });
    const pB = resolveLibraryPersistencePaths({
      rootDir: tempRoot,
      libraryKey: "openExisting:ws-1:node-a:/data/b",
    });

    expect(isStrictlyInside(path.join(tempRoot, "library-state"), pA.stateDir)).toBe(true);
    expect(isStrictlyInside(pA.stateDir, pA.clientStateDbPath)).toBe(true);
    expect(path.basename(pA.clientStateDbPath)).toBe("client-state.sqlite");
    expect(pA.clientStateDbPath).not.toBe(pB.clientStateDbPath);
    expect(pA.libraryHash).not.toBe(pB.libraryHash);

    // Legacy JS JSON file ledgers and split workspace/command JSON files are permanently deleted.
    expect(pA.workspaceStorePath).toBeUndefined();
    expect(pA.commandStorePath).toBeUndefined();
    expect(pA.pendingSaveAsLedgerPath).toBeUndefined();
    expect(pA.journalDir).toBeUndefined();
    expect(cachePaths.PendingSaveAsLedger).toBeUndefined();
    expect(cachePaths.createPendingSaveAsLedger).toBeUndefined();
    expect(cachePaths.createAtomicFileUiStoragePort).toBeUndefined();
    expect(cachePaths.parseCanonicalRustLedgerJson).toBeUndefined();
    expect(cachePaths.resolvePendingSaveAsLedgerPath).toBeUndefined();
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
