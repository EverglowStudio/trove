import { fileURLToPath } from "node:url";
import { defineConfig, devices } from "playwright/test";

const artifacts = fileURLToPath(new URL("../../.artifacts/web", import.meta.url));

export default defineConfig({
  testDir: "./e2e",
  outputDir: `${artifacts}/browser`,
  workers: 1,
  fullyParallel: false,
  retries: 0,
  timeout: 60_000,
  expect: { timeout: 10_000 },
  reporter: [["list"], ["json", { outputFile: `${artifacts}/browser-report.json` }]],
  use: {
    baseURL: "http://127.0.0.1:4186",
    screenshot: "only-on-failure",
    trace: "retain-on-failure",
  },
  projects: [{ name: "chrome", use: { ...devices["Desktop Chrome"], channel: "chrome", viewport: { width: 1280, height: 900 } } }],
  // The main agent prepares the real bindings, dependencies, corpus, and build first.
  webServer: { command: "bun run preview:contract", url: "http://127.0.0.1:4186", reuseExistingServer: false },
});
