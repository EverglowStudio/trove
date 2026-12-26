"use strict";

const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const { createInterface } = require("node:readline");
const { app } = require("electron");
const { startMain } = require("../electron/main.cjs");
const { createObserver } = require("./ui-smoke-observer.cjs");

const dir = process.env.TROVE_SMOKE_DIR;
const launch = Number(process.env.TROVE_SMOKE_LAUNCH);
assert(!app.isPackaged && path.isAbsolute(dir) && [1, 2].includes(launch));
const plan = JSON.parse(fs.readFileSync(path.join(dir, "plan.json"), "utf8"));
assert.equal(plan.platform, "electron");
assert.equal(plan.scenario, "search_and_rate");
assert.match(plan.workspace_id, /^ui-smoke-[\w-]+$/);
app.setPath("userData", path.join(dir, "electron", "profile"));
app.setPath("sessionData", app.getPath("userData"));
const observer = createObserver(dir, launch, plan);
const { readyPromise } = startMain({ observer, distDir: path.resolve(__dirname, "../dist-ui-smoke") });

// Only the external runner owns this pipe. No test channels enter the preload or renderer.
const input = createInterface({ input: process.stdin });
const reply = (message) => process.stdout.write(`TROVE ${JSON.stringify(message)}\n`);
readyPromise.then((ready) => {
  if (ready) reply({ pid: process.pid });
});
input.on("line", (line) => {
  if (line === "quit") return input.close();
  if (!/^\d+$/.test(line)) return;
  try {
    reply({ id: line, facts: observer.facts() });
  } catch (error) {
    reply({ id: line, error: error.message });
  }
});
input.once("close", () => readyPromise.then(() => app.quit()));
