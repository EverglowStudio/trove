import { afterEach, describe, expect, it } from "bun:test";
import { readdirSync, readFileSync, statSync } from "node:fs";
import { join, resolve } from "node:path";
import {
  closeMediaBindings,
  getMediaBindings,
  initMediaBindings,
  resetMediaBindings,
  setMediaBindings,
} from "../src/bindings.ts";
import type { MediaBindingsRuntime } from "../src/bindings.ts";

afterEach(() => {
  resetMediaBindings();
});

function walkSourceFiles(dir: string): string[] {
  const out: string[] = [];
  for (const entry of readdirSync(dir)) {
    if (entry === "node_modules" || entry.startsWith(".")) continue;
    const full = join(dir, entry);
    const stat = statSync(full);
    if (stat.isDirectory()) {
      out.push(...walkSourceFiles(full));
    } else if (/\.(ts|tsx|css|js|mjs|json)$/.test(entry)) {
      out.push(full);
    }
  }
  return out;
}

describe("@trove/media-ui host-invoked bindings & package boundaries", () => {
  it("never initializes WASM on module import and lazily memoizes explicit initMediaBindings()", async () => {
    expect(getMediaBindings()).toBeNull();

    let initCalls = 0;
    let closeCalls = 0;
    const fakeRuntime: MediaBindingsRuntime = {
      api: {
        fileThumbnailPage: (total, page) => ({ index: page, pageCount: 1, start: 0, end: total }),
      },
      trove_ffi: {
        fileThumbnailPage: (total, page) => ({ index: page, pageCount: 1, start: 0, end: total }),
      },
      UniffiError: Error as unknown as MediaBindingsRuntime["UniffiError"],
      closeRuntime: () => {
        closeCalls += 1;
      },
      releaseReference: () => {},
    };

    setMediaBindings(async () => {
      initCalls += 1;
      await Promise.resolve();
      return fakeRuntime;
    });

    // Injecting a loader must STILL not run initialization eagerly
    expect(initCalls).toBe(0);
    expect(getMediaBindings()).toBeNull();

    // Concurrent calls share one memoized initialization
    const [a, b] = await Promise.all([initMediaBindings(), initMediaBindings()]);
    expect(a).toBe(fakeRuntime);
    expect(b).toBe(fakeRuntime);
    expect(initCalls).toBe(1);
    expect(getMediaBindings()).toBe(fakeRuntime);

    // Subsequent call returns cached runtime without re-running loader
    const c = await initMediaBindings();
    expect(c).toBe(fakeRuntime);
    expect(initCalls).toBe(1);

    // Close cleans up runtime cleanly
    await closeMediaBindings();
    expect(closeCalls).toBe(1);
    expect(getMediaBindings()).toBeNull();
  });

  it("clears failed init promise so host can retry cleanly", async () => {
    let attempts = 0;
    const runtime: MediaBindingsRuntime = {
      api: {
        fileThumbnailPage: (total, page) => ({ index: page, pageCount: 1, start: 0, end: total }),
      },
      trove_ffi: {
        fileThumbnailPage: (total, page) => ({ index: page, pageCount: 1, start: 0, end: total }),
      },
      UniffiError: Error as unknown as MediaBindingsRuntime["UniffiError"],
      closeRuntime: () => {},
      releaseReference: () => {},
    };

    setMediaBindings(async () => {
      attempts += 1;
      if (attempts === 1) throw new Error("transient load error");
      return runtime;
    });

    await expect(initMediaBindings()).rejects.toThrow("transient load error");
    expect(getMediaBindings()).toBeNull();

    const recovered = await initMediaBindings();
    expect(recovered).toBe(runtime);
    expect(attempts).toBe(2);
  });

  it("enforces zero reverse @source app scans and zero WASM imports in @trove/components and @trove/panels", () => {
    const packagesRoot = resolve(import.meta.dir, "../..");

    for (const pkg of ["components", "panels", "media-ui"]) {
      const srcDir = join(packagesRoot, pkg, "src");
      for (const file of walkSourceFiles(srcDir)) {
        const content = readFileSync(file, "utf8");
        expect(content).not.toMatch(/@source\s+["'][^"']*apps\//);
        expect(content).not.toContain("export const ready = initialize()");
        if (pkg === "components" || pkg === "panels") {
          expect(content).not.toContain("target/bindings/wasm");
          expect(content).not.toContain("@trove/media-ui");
          expect(content).not.toMatch(/\bWebAssembly\b/);
        }
      }
    }
  });
});
