import { execFileSync } from "node:child_process";
import { existsSync, readFileSync, realpathSync } from "node:fs";
import { createRequire } from "node:module";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";

export const repository = fileURLToPath(new URL("../../../..", import.meta.url));

/** Resolve code and declarations from the same checked Cargo source as WASM. */
export function videoBuildSources(smoke = false) {
  const profile = process.env.TROVE_WEB_RELEASE === "1" ? ["--release"] : [];
  execFileSync("python3", ["tools/web-bindings.py", "--offline", "check", ...profile], {
    cwd: repository,
    stdio: "inherit",
    env: { ...process.env, TROVE_UI_SMOKE: smoke ? "1" : "0" },
  });
  const receiptPath = join(repository, ".artifacts", smoke ? "ui-smoke-wasm" : "web", "bindings.json");
  const receipt = JSON.parse(readFileSync(receiptPath, "utf8")) as {
    sources: { platform: { root: string } };
  };
  const root = realpathSync(receipt.sources.platform.root);
  const platform = realpathSync(join(root, "crates/weft-media/web/video"));
  if (!platform.startsWith(root + "/")) throw new Error("Video platform escapes the verified Weft source");
  const entry = join(platform, "index.ts");
  if (!existsSync(entry)) throw new Error("The pinned Weft source has no Web video backend; publish and pin Web video first");
  const require = createRequire(join(repository, "apps/web/package.json"));
  let dependency = dirname(require.resolve("mediabunny"));
  while (!existsSync(join(dependency, "package.json"))) {
    const parent = dirname(dependency);
    if (parent === dependency) throw new Error("Cannot locate the installed Mediabunny package");
    dependency = parent;
  }
  const pkg = JSON.parse(readFileSync(join(dependency, "package.json"), "utf8")) as {
    name: string; version: string; module: string; types: string;
  };
  if (pkg.name !== "mediabunny" || pkg.version !== "1.58.1") throw new Error("Mediabunny 1.58.1 is required");
  return { platform, entry, module: resolve(dependency, pkg.module), types: resolve(dependency, pkg.types) };
}
