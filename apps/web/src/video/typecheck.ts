import { execFileSync } from "node:child_process";
import { mkdirSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { repository, videoBuildSources } from "./build-source.ts";

// Run centrally after the fixed Weft source, bindings and dependencies exist.
const sources = videoBuildSources();
const application = join(repository, "apps/web");
// Automatic type directives resolve from the derived config's directory. Keep
// apps/web/node_modules on its ancestor chain for Bun's isolated workspace graph.
// Extends still resolves the inherited include paths at the original config.
const directory = join(application, ".artifacts");
mkdirSync(directory, { recursive: true });
writeFileSync(join(directory, ".gitignore"), "*\n");
const config = join(directory, "video-tsconfig.json");
writeFileSync(config, JSON.stringify({ extends: join(application, "tsconfig.json"), compilerOptions: {
  paths: { "@weft-media/video": [sources.entry], mediabunny: [sources.types] },
} }, null, 2) + "\n");
execFileSync("tsc", ["--noEmit", "--project", config], { cwd: application, stdio: "inherit" });
