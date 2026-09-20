import { execFileSync } from "node:child_process";
import { fileURLToPath } from "node:url";
import tailwindcss from "@tailwindcss/vite";
import react from "@vitejs/plugin-react";
import { defineConfig } from "vite";

const root = fileURLToPath(new URL(".", import.meta.url));
const repository = fileURLToPath(new URL("../..", import.meta.url));
const headers = {
  "Cross-Origin-Opener-Policy": "same-origin",
  "Cross-Origin-Embedder-Policy": "require-corp",
  "Cross-Origin-Resource-Policy": "same-origin",
};

export default defineConfig(({ mode }) => ({
  root,
  base: "./",
  publicDir: false,
  plugins: [
    {
      name: "trove-verified-wasm",
      buildStart() {
        // Never generate, install, or silently substitute bindings during a UI build.
        execFileSync("python3", ["tools/web-bindings.py", "--offline", "check"], {
          cwd: repository, stdio: "inherit",
        });
      },
    },
    react(),
    tailwindcss(),
  ],
  server: { headers, port: 5186, strictPort: true, fs: { allow: [repository] } },
  preview: { headers, port: 4186, strictPort: true, proxy: mode === "contract" ? {
    "/__media-contract__/": { target: "http://127.0.0.1:4196" },
  } : {} },
  optimizeDeps: { exclude: ["@trove/media-ui"] },
  build: { target: "es2022", assetsInlineLimit: 0, outDir: "dist", emptyOutDir: true },
}));
