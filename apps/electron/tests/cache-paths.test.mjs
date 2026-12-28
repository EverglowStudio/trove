import { afterEach, beforeEach, describe, expect, test } from "bun:test";
import crypto from "node:crypto";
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
  resolveLibraryStateBaseDir,
  sanitizeScopedId,
} from "../electron/cache-paths.mjs";

function makeMockScopedLibrary({ backingIdentity, workspaceId }) {
  const scopeDigest = crypto
    .createHash("sha256")
    .update(`${backingIdentity}\0${workspaceId}`)
    .digest("hex")
    .slice(0, 32);
  const canonicalScope = `scope:v1:${scopeDigest}`;
  return {
    canonicalClientStateScope: () => canonicalScope,
    defaultClientStateDbPath: (baseDir) => {
      const dbDigest = crypto.createHash("sha256").update(canonicalScope).digest("hex").slice(0, 32);
      return path.join(baseDir, `ui-state-${dbDigest}.sqlite`);
    },
  };
}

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

  test("P0-01: derives a single trusted per-library SQLite DB path from Rust canonical backing/pairing identity + workspace_id", () => {
    const libPairAlpha = makeMockScopedLibrary({
      backingIdentity: "daemon-pair:/tmp/platform.sock:pair-alpha:https://nas-a.example",
      workspaceId: "ws-shared",
    });
    const libPairBeta = makeMockScopedLibrary({
      backingIdentity: "daemon-pair:/tmp/platform.sock:pair-beta:https://nas-b.example",
      workspaceId: "ws-shared",
    });

    const pA = resolveLibraryPersistencePaths({
      rootDir: tempRoot,
      library: libPairAlpha,
    });
    const pB = resolveLibraryPersistencePaths({
      rootDir: tempRoot,
      library: libPairBeta,
    });

    const stateBase = resolveLibraryStateBaseDir(tempRoot);
    expect(stateBase).toBe(path.join(tempRoot, "library-state"));
    expect(isStrictlyInside(stateBase, pA.clientStateDbPath)).toBe(true);
    expect(isStrictlyInside(stateBase, pB.clientStateDbPath)).toBe(true);
    expect(path.basename(pA.clientStateDbPath)).toMatch(/^ui-state-[0-9a-f]{32}\.sqlite$/);
    expect(path.basename(pB.clientStateDbPath)).toMatch(/^ui-state-[0-9a-f]{32}\.sqlite$/);
    expect(pA.canonicalScope).not.toBe(pB.canonicalScope);
    expect(pA.clientStateDbPath).not.toBe(pB.clientStateDbPath);
    expect(pA.libraryHash).not.toBe(pB.libraryHash);

    // Rejects missing Rust scope helpers or path traversal escapes out of library-state.
    expect(() =>
      resolveLibraryPersistencePaths({
        rootDir: tempRoot,
        library: {},
      }),
    ).toThrow(/canonicalClientStateScope/);

    expect(() =>
      resolveLibraryPersistencePaths({
        rootDir: tempRoot,
        library: {
          canonicalClientStateScope: () => "scope:v1:escape",
          defaultClientStateDbPath: () => path.join(tempRoot, "../escaped.sqlite"),
        },
      }),
    ).toThrow(/escaped/i);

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
