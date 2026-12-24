#!/usr/bin/env node
// Offline reproducible bundler for Chrome MV3 Popup & SidePanel shared UI
// (`@trove/components` + `@trove/panels` -> browser ESM + CSS, zero external network).
// Supports both Bun (`Bun.build`) and Node (`rolldown` from workspace node_modules).
import { existsSync, readdirSync, readFileSync, writeFileSync } from "node:fs";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";

const EXT_DIR = dirname(fileURLToPath(import.meta.url));
const REPO_ROOT = resolve(EXT_DIR, "../..");
const WORKSPACE_ROOT = resolve(REPO_ROOT, "..");
const ALT_TROVE_ROOTS = [
  resolve(WORKSPACE_ROOT, "../trove"),
  resolve(WORKSPACE_ROOT, "../../trove"),
];
const ALT_WEFT_DEMO_ROOTS = [
  resolve(WORKSPACE_ROOT, "../weft-demo"),
  resolve(WORKSPACE_ROOT, "../../weft-demo"),
];

const ENTRY_PATH = join(EXT_DIR, "panel-app.tsx");
const OUT_BUNDLE_JS = join(EXT_DIR, "shared-panels-bundle.js");
const OUT_CSS = join(EXT_DIR, "shared-panels.css");
const POPUP_CSS = join(EXT_DIR, "popup.css");

const COMPONENTS_ENTRY = join(REPO_ROOT, "packages/components/src/index.ts");
const PANELS_ENTRY = join(REPO_ROOT, "packages/panels/src/index.ts");
const COMPONENTS_CSS = join(REPO_ROOT, "packages/components/src/style.css");
const PANELS_CSS = join(REPO_ROOT, "packages/panels/src/style.css");

const CSS_START_MARKER = "/* BEGIN SHARED TROVE PANELS CSS */";
const CSS_END_MARKER = "/* END SHARED TROVE PANELS CSS */";

function findPackageDir(pkgName) {
  const candidates = [
    join(REPO_ROOT, "apps/web/node_modules", pkgName),
    join(REPO_ROOT, "packages/panels/node_modules", pkgName),
    join(REPO_ROOT, "packages/components/node_modules", pkgName),
    join(REPO_ROOT, "node_modules", pkgName),
    ...ALT_TROVE_ROOTS.flatMap((root) => [
      join(root, "apps/web/node_modules", pkgName),
      join(root, "packages/media-ui/node_modules", pkgName),
      join(root, "node_modules", pkgName),
    ]),
    ...ALT_WEFT_DEMO_ROOTS.map((root) => join(root, "node_modules", pkgName)),
  ];
  for (const dir of candidates) {
    if (existsSync(join(dir, "package.json"))) return dir;
  }

  for (const root of [REPO_ROOT, ...ALT_TROVE_ROOTS, ...ALT_WEFT_DEMO_ROOTS]) {
    const bunStore = join(root, "node_modules/.bun");
    if (!existsSync(bunStore)) continue;
    const prefix = `${pkgName.replace("/", "+")}@`;
    for (const entry of readdirSync(bunStore).sort()) {
      if (!entry.startsWith(prefix)) continue;
      const pkgDir = join(bunStore, entry, "node_modules", pkgName);
      if (existsSync(join(pkgDir, "package.json"))) return pkgDir;
    }
  }

  throw new Error(`Unable to locate offline package "${pkgName}" in workspace node_modules.`);
}

const REACT_DIR = findPackageDir("react");
const REACT_DOM_DIR = findPackageDir("react-dom");
const SCHEDULER_DIR = findPackageDir("scheduler");

const STATIC_SPECIFIERS = new Map([
  ["@trove/components", COMPONENTS_ENTRY],
  ["@trove/panels", PANELS_ENTRY],
  ["react", join(REACT_DIR, "index.js")],
  ["react/jsx-runtime", join(REACT_DIR, "jsx-runtime.js")],
  ["react/jsx-dev-runtime", join(REACT_DIR, "jsx-runtime.js")],
  ["react-dom", join(REACT_DOM_DIR, "index.js")],
  ["react-dom/client", join(REACT_DOM_DIR, "client.js")],
  ["scheduler", join(SCHEDULER_DIR, "index.js")],
]);

if (typeof globalThis.Bun?.build === "function") {
  const offlineWorkspacePlugin = {
    name: "trove-offline-workspace-resolver",
    setup(build) {
      build.onResolve({ filter: /^(@trove\/(components|panels)|react(-dom)?(\/.*)?|scheduler)$/ }, (args) => {
        const target = STATIC_SPECIFIERS.get(args.path);
        if (target) {
          return { path: target };
        }
        return undefined;
      });
    },
  };

  const result = await globalThis.Bun.build({
    entrypoints: [ENTRY_PATH],
    outdir: EXT_DIR,
    naming: "shared-panels-bundle.js",
    target: "browser",
    format: "esm",
    minify: false,
    sourcemap: "none",
    external: ["./panel-bridge.js"],
    define: {
      "process.env.NODE_ENV": '"production"',
    },
    plugins: [offlineWorkspacePlugin],
  });

  if (!result.success) {
    for (const log of result.logs) {
      console.error(log);
    }
    throw new Error("Bundling shared-panels-bundle.js failed.");
  }
} else {
  const rolldownDir = findPackageDir("rolldown");
  const rolldownEntry = join(rolldownDir, "dist/index.mjs");
  const { rolldown } = await import(pathToFileURL(rolldownEntry).href);

  const rolldownOfflinePlugin = {
    name: "trove-offline-workspace-resolver",
    resolveId(source) {
      if (source === "./panel-bridge.js") {
        return { id: "./panel-bridge.js", external: true };
      }
      const target = STATIC_SPECIFIERS.get(source);
      if (target) {
        return target;
      }
      return null;
    },
  };

  const bundle = await rolldown({
    input: ENTRY_PATH,
    platform: "browser",
    external: ["./panel-bridge.js"],
    transform: {
      define: {
        "process.env.NODE_ENV": '"production"',
      },
      jsx: {
        runtime: "automatic",
      },
    },
    plugins: [rolldownOfflinePlugin],
  });

  try {
    await bundle.write({
      file: OUT_BUNDLE_JS,
      format: "esm",
      sourcemap: false,
    });
  } finally {
    await bundle.close();
  }
}

const bundleText = readFileSync(OUT_BUNDLE_JS, "utf8");
const forbiddenTokens = [
  ["Web", "Assembly"].join(""),
  [".wa", "sm"].join(""),
  ["trove_", "ffi"].join(""),
  ["initMedia", "Bindings"].join(""),
  ["from \"elec", "tron\""].join(""),
  ["from 'elec", "tron'"].join(""),
  ["require(\"elec", "tron\")"].join(""),
  ["require('elec", "tron')"].join(""),
  ["from \"no", "de:"].join(""),
  ["from 'no", "de:"].join(""),
  ["require(\"no", "de:"].join(""),
  ["require('no", "de:"].join(""),
  ["ev", "al("].join(""),
  ["new Func", "tion"].join(""),
];
for (const token of forbiddenTokens) {
  if (bundleText.includes(token)) {
    throw new Error(`Forbidden token "${token}" detected in ${OUT_BUNDLE_JS}`);
  }
}

async function compileSharedPanelsTailwindCss(extensionOverridesCss) {
  const tailwindDir = findPackageDir("tailwindcss");
  const tailwindNodeDir = findPackageDir("@tailwindcss/node");
  const tailwindOxideDir = findPackageDir("@tailwindcss/oxide");

  const { compile } = await import(pathToFileURL(join(tailwindDir, "dist/lib.mjs")).href);
  const { optimize } = await import(pathToFileURL(join(tailwindNodeDir, "dist/index.mjs")).href);
  const { Scanner } = await import(pathToFileURL(join(tailwindOxideDir, "index.js")).href);

  const entryCss = [
    '@import "tailwindcss";',
    '@source "../../packages/components/src";',
    '@source "../../packages/panels/src";',
    '@source "./panel-app.tsx";',
    '@import "../../packages/components/src/style.css";',
    '@import "../../packages/panels/src/style.css";',
    extensionOverridesCss,
  ].join("\n");

  let loadedTailwindEntry = false;
  const compiled = await compile(entryCss, {
    base: EXT_DIR,
    loadStylesheet: async (id, base) => {
      if (id === "tailwindcss") {
        const entryFile = join(tailwindDir, "index.css");
        if (loadedTailwindEntry) {
          return { path: entryFile, base: tailwindDir, content: "" };
        }
        loadedTailwindEntry = true;
        return { path: entryFile, base: tailwindDir, content: readFileSync(entryFile, "utf8") };
      }
      if (id.startsWith("tailwindcss/")) {
        const subFile = join(tailwindDir, id.slice("tailwindcss/".length));
        return { path: subFile, base: dirname(subFile), content: readFileSync(subFile, "utf8") };
      }
      const resolvedPath = resolve(base, id);
      return {
        path: resolvedPath,
        base: dirname(resolvedPath),
        content: readFileSync(resolvedPath, "utf8"),
      };
    },
  });

  const scanner = new Scanner({ sources: compiled.sources });
  const candidates = [...new Set(scanner.scan())].sort();
  const builtCss = compiled.build(candidates);
  const optimized = optimize(builtCss, { file: "shared-panels.css", minify: false });
  return optimized.code.trim();
}

const extensionOverridesCss = `
/* Chrome MV3 extension theme & narrow-viewport overrides (zero horizontal overflow) */
@media (prefers-color-scheme: dark) {
  :root {
    --trove-bg: #171c19;
    --trove-surface: #1e2421;
    --trove-surface-elevated: #252c28;
    --trove-surface-hover: #2a332e;
    --trove-surface-selected: #283b31;
    --trove-border: #323c36;
    --trove-border-strong: #46544c;
    --trove-text: #e6ece7;
    --trove-text-muted: #9fafa4;
    --trove-text-subtle: #7f9084;
    --trove-accent: #68a484;
    --trove-accent-strong: #81bc9c;
    --trove-accent-soft: #23382d;
    --trove-accent-contrast: #0f1713;
    --trove-success: #79c394;
    --trove-success-bg: #1e3326;
    --trove-warning: #e0b35e;
    --trove-warning-bg: #362c18;
    --trove-danger: #e4837e;
    --trove-danger-bg: #3b201f;
    --trove-star-filled: #e5b44e;
    --trove-star-empty: #55635a;
    --trove-focus-ring: #7cb998;
  }
}

.shared-connection-slot {
  display: inline-flex;
  align-items: center;
  min-width: 0;
  max-width: 34%;
  flex: none;
}

.trove-ext-conn-strip {
  display: inline-flex;
  align-items: center;
  gap: 4px;
  min-width: 0;
  max-width: 100%;
}

.trove-ext-conn-strip .trove-badge {
  padding: 1px 6px;
  font-size: 10px;
  max-width: 100%;
  overflow: hidden;
  text-overflow: ellipsis;
}

.shared-panel-root,
.trove-ext-shared-jobs,
.trove-ext-sidepanel-workspace {
  display: flex;
  flex-direction: column;
  gap: 8px;
  min-width: 0;
  max-width: 100%;
}

.trove-ext-shared-jobs .trove-panel,
.trove-ext-sidepanel-workspace .trove-panel,
.trove-ext-shared-jobs .trove-progress-row,
.trove-ext-sidepanel-workspace .trove-progress-row,
.trove-ext-shared-jobs .trove-batch-summary,
.trove-ext-sidepanel-workspace .trove-inspector,
.trove-ext-sidepanel-workspace .trove-batch-summary,
.trove-ext-sidepanel-workspace .trove-list-vlist,
.trove-ext-sidepanel-workspace .trove-gallery-vgrid {
  min-width: 0;
  max-width: 100%;
  overflow-wrap: anywhere;
}

/* Elevate active VirtualizedList row stacking context whenever a row popover/dropdown
   is open so subsequent rows never paint over or occlude non-last rows' star & Clear buttons. */
.trove-vlist-item:focus-within {
  z-index: 10;
}

.trove-vlist-item:has(.trove-dropdown-menu),
.trove-vlist-item:has([aria-expanded="true"]) {
  z-index: 50;
  contain: style;
  overflow: visible;
}

.trove-vlist-item .trove-dropdown-menu.trove-toolbar-group {
  flex-direction: row;
  flex-wrap: wrap;
  min-width: max-content;
  max-width: min(280px, calc(100cqi - 16px));
  gap: 4px;
}

.trove-vlist-item:last-child:not(:first-child) .trove-dropdown-menu {
  top: auto;
  bottom: calc(100% + 4px);
}

.trove-ext-shared-jobs .trove-panel-toolbar,
.trove-ext-sidepanel-workspace .trove-panel-toolbar {
  padding: 6px 8px;
}

.trove-ext-shared-jobs .trove-progress-row,
.trove-ext-sidepanel-workspace .trove-progress-row {
  padding: 8px 10px;
}

.trove-ext-shared-jobs .trove-batch-counts,
.trove-ext-sidepanel-workspace .trove-batch-counts {
  grid-template-columns: repeat(auto-fill, minmax(96px, 1fr));
}

body.is-sidepanel .tab-bar {
  grid-template-columns: repeat(4, 1fr);
}
`.trim();

const compiledTailwindCss = await compileSharedPanelsTailwindCss(extensionOverridesCss);

const sharedCss = [
  "/* Generated by build-shared-panels.mjs via Tailwind CSS v4 from @trove/components and @trove/panels */",
  compiledTailwindCss,
  "",
].join("\n\n");

if (/^@(?:import\s+"tailwindcss"|source\s+")/m.test(sharedCss)) {
  throw new Error(`Unprocessed Tailwind directive detected in ${OUT_CSS}`);
}
for (const requiredToken of [
  "tailwindcss v4.",
  "@layer theme",
  "@layer utilities",
  ".trove-batch-summary",
  ".trove-batch-counts",
  ".trove-vlist",
  ".trove-vgrid",
  ".trove-dropdown-menu",
  ":has(.trove-dropdown-menu)",
]) {
  if (!sharedCss.includes(requiredToken)) {
    throw new Error(`Missing required compiled CSS token "${requiredToken}" in ${OUT_CSS}`);
  }
}

writeFileSync(OUT_CSS, sharedCss, "utf8");

const popupCssOriginal = readFileSync(POPUP_CSS, "utf8");
const startIdx = popupCssOriginal.indexOf(CSS_START_MARKER);
const endIdx = popupCssOriginal.indexOf(CSS_END_MARKER);
const wrappedBlock = `${CSS_START_MARKER}\n${sharedCss}${CSS_END_MARKER}\n`;
let nextPopupCss;
if (startIdx >= 0 && endIdx > startIdx) {
  nextPopupCss =
    popupCssOriginal.slice(0, startIdx) +
    wrappedBlock +
    popupCssOriginal.slice(endIdx + CSS_END_MARKER.length).replace(/^\n*/, "");
} else {
  nextPopupCss = `${popupCssOriginal.trimEnd()}\n\n${wrappedBlock}`;
}
writeFileSync(POPUP_CSS, nextPopupCss, "utf8");

console.log(
  JSON.stringify(
    {
      ok: true,
      bundle: OUT_BUNDLE_JS,
      bundle_bytes: Buffer.byteLength(bundleText, "utf8"),
      css: OUT_CSS,
      css_bytes: Buffer.byteLength(sharedCss, "utf8"),
      popup_css_synced: true,
    },
    null,
    2,
  ),
);
