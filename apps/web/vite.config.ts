import { fileURLToPath } from "node:url";
import tailwindcss from "@tailwindcss/vite";
import react from "@vitejs/plugin-react";
import { defineConfig } from "vite";
import { videoBuildSources } from "./src/video/build-source.ts";

const root = fileURLToPath(new URL(".", import.meta.url));
const repository = fileURLToPath(new URL("../..", import.meta.url));
const headers = {
  "Cross-Origin-Opener-Policy": "same-origin",
  "Cross-Origin-Embedder-Policy": "require-corp",
  "Cross-Origin-Resource-Policy": "same-origin",
};

export default defineConfig(({ mode }) => {
  const smoke = mode === "ui-smoke";
  const video = videoBuildSources(smoke);
  return {
    root,
    base: "./",
    publicDir: false,
    plugins: [react(), tailwindcss()],
    resolve: {
      alias: {
        ...(smoke ? { "../../../target/bindings/wasm": repository + "/target/bindings/ui-smoke-wasm" } : {}),
        "@weft-media/video": video.entry,
        mediabunny: video.module,
      },
      dedupe: ["mediabunny"],
    },
    server: { headers, port: 5186, strictPort: true, fs: { allow: [repository, video.platform] } },
    preview: { headers, port: 4186, strictPort: true, proxy: mode === "contract" ? {
      "/__media-contract__/": { target: "http://127.0.0.1:4196" },
      "/__video-contract__/": { target: "http://127.0.0.1:4197", configure(proxy) {
        // pipe() does not close its destination when an upstream body fails.
        // Forward the fixture's real disconnect through this contract-only hop.
        proxy.on("proxyRes", (upstream, _request, downstream) => {
          upstream.once("error", () => downstream.destroy());
          upstream.once("close", () => { if (!upstream.complete) downstream.destroy(); });
        });
      } },
    } : {} },
    optimizeDeps: { exclude: ["@trove/media-ui", "@trove/components", "@trove/panels"] },
    worker: { format: "es" },
    build: { target: "es2022", assetsInlineLimit: 0, outDir: smoke ? "dist-ui-smoke" : "dist", emptyOutDir: true },
  };
});
