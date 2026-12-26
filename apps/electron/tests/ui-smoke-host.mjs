import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import fs from "node:fs/promises";
import { createRequire } from "node:module";
import path from "node:path";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";
import { resolveBindingsPaths } from "../electron/bindings-loader.mjs";

const web = createRequire(new URL("../../web/package.json", import.meta.url));
const appDir = fileURLToPath(new URL("../", import.meta.url));
const bindingsDir = path.resolve(appDir, "../../target/bindings/ui-smoke-electron");

async function bounded(operation, label, ms = 10_000) {
  let timer;
  try {
    return await Promise.race([
      operation,
      new Promise((_, reject) => {
        timer = setTimeout(() => reject(new Error(`Timed out waiting for ${label}`)), ms);
      }),
    ]);
  } finally {
    clearTimeout(timer);
  }
}

export async function launchElectron(dir, launch) {
  assert(path.isAbsolute(dir) && [1, 2].includes(launch));
  const { ELECTRON_BIN } = process.env;
  assert(ELECTRON_BIN, "Set ELECTRON_BIN to the Electron executable");
  const { chromium } = web("playwright");
  const plan = JSON.parse(await fs.readFile(path.join(dir, "plan.json"), "utf8"));
  assert.equal(plan.platform, "electron");
  assert.equal(plan.scenario, "search_and_rate");
  assert.match(plan.workspace_id, /^ui-smoke-[\w-]+$/);
  assert(plan.run_id);
  await fs.access(resolveBindingsPaths({ bindingsDir }).platformEntry);
  await fs.access(path.join(appDir, "dist-ui-smoke/index.html"));
  await fs.access(path.join(dir, "fixture.json"));
  assert((await fs.lstat(path.join(dir, "library"))).isDirectory());

  const home = path.join(dir, "electron");
  const profile = path.join(home, "profile");
  const owner = path.join(home, "plan.json");
  if (launch === 1) {
    await fs.mkdir(home, { mode: 0o700 });
    await fs.writeFile(owner, JSON.stringify(plan), { flag: "wx", mode: 0o600 });
    for (const sub of ["profile", "cache", "tmp"]) {
      await fs.mkdir(path.join(home, sub), { mode: 0o700 });
    }
  } else {
    assert.deepEqual(JSON.parse(await fs.readFile(owner, "utf8")), plan);
    for (const sub of [home, profile, path.join(home, "cache"), path.join(home, "tmp")]) {
      assert((await fs.lstat(sub)).isDirectory());
    }
  }

  const env = {
    PATH: process.env.PATH, LANG: process.env.LANG, DISPLAY: process.env.DISPLAY,
    HOME: home, CFFIXED_USER_HOME: home, TMPDIR: path.join(home, "tmp"),
    XDG_CONFIG_HOME: home, XDG_CACHE_HOME: path.join(home, "cache"),
    TROVE_ELECTRON_BINDINGS_DIR: bindingsDir,
    TROVE_ELECTRON_DATA_DIR: path.join(home, "cache"),
    TROVE_SMOKE_DIR: dir, TROVE_SMOKE_LAUNCH: String(launch),
  };
  const child = spawn(ELECTRON_BIN, [
    "--remote-debugging-port=0", `--user-data-dir=${profile}`,
    path.join(appDir, "tests/ui-smoke-main.cjs"), "--real-ffi",
  ], { env, cwd: appDir, stdio: "pipe" });

  const endpoint = Promise.withResolvers();
  const main = Promise.withResolvers();
  const pending = new Map();
  let sequence = 0;
  let closing;
  let browser;
  let pid;
  const exited = new Promise((resolve) => {
    child.once("error", (error) => resolve({ error }));
    child.once("exit", (code, signal) => resolve({ code, signal }));
  });
  const interrupted = exited.then(({ error, code, signal }) => {
    throw error ?? new Error(`Electron exited early (code=${code}, signal=${signal})`);
  });
  child.stdin.on("error", (error) => {
    for (const request of pending.values()) request.reject(error);
  });
  createInterface({ input: child.stderr }).on("line", (line) => {
    const url = line.match(/DevTools listening on (ws:\/\/127\.0\.0\.1:\d+\/\S+)/)?.[1];
    if (url) endpoint.resolve(url);
    else if (/Trove Electron|shutdown|Coordinator export:|Renderer .*close|FATAL|Check failed|panic|assertion failed|uncaught/i.test(line)) {
      console.error(line);
    }
  });
  createInterface({ input: child.stdout }).on("line", (line) => {
    if (!line.startsWith("TROVE ")) return;
    const message = JSON.parse(line.slice(6));
    if (message.pid) main.resolve(message.pid);
    const request = pending.get(message.id);
    if (message.error) request?.reject(new Error(message.error));
    else request?.resolve(message.facts);
  });

  async function facts() {
    assert(!closing, "Electron is closing");
    const id = String(++sequence);
    const request = Promise.withResolvers();
    pending.set(id, request);
    try {
      child.stdin.write(id + "\n");
      return await bounded(Promise.race([request.promise, interrupted]), "Rust snapshots");
    } finally {
      pending.delete(id);
    }
  }

  async function shutdown() {
    // Disconnect the remote CDP client before the app drains its renderer.
    try {
      if (browser?.isConnected()) await bounded(browser.close(), "CDP disconnect");
    } finally {
      child.stdin.end("quit\n");
    }
    const { code, signal, error } = await bounded(exited, `Electron exit (pid ${child.pid})`, 20_000);
    if (error) throw error;
    const report = JSON.parse(await fs.readFile(path.join(dir, `close-${launch}.json`), "utf8"));
    // ELECTRON_BIN may be the package CLI that waits for the actual main process.
    let stopped = pid === child.pid;
    if (pid && !stopped) {
      try {
        process.kill(pid, 0);
      } catch (error) {
        if (error.code !== "ESRCH") throw error;
        stopped = true;
      }
    }
    return { ...report, exited: stopped && code === 0 && signal == null };
  }
  const close = () => (closing ??= shutdown());

  try {
    let url;
    [url, pid] = await bounded(Promise.race([
      Promise.all([endpoint.promise, main.promise]), interrupted,
    ]), "Electron main process and CDP");
    assert(Number.isSafeInteger(pid) && pid > 0);
    browser = await chromium.connectOverCDP(url, { timeout: 10_000, noDefaults: true });
    const [context] = browser.contexts();
    const page = context.pages()[0] ?? await context.waitForEvent("page", { timeout: 10_000 });
    await page.waitForURL("trove-app://app/index.html", { timeout: 10_000 });
    assert(await page.evaluate(() =>
      Boolean(window.troveDesktop) && typeof window.require === "undefined" &&
      typeof window.process === "undefined"
    ), "Expected a sandboxed renderer with the desktop bridge");
    return { page, pid, facts, close };
  } catch (error) {
    await close().catch((cleanup) => console.error("Electron cleanup failed", cleanup.message));
    throw error;
  }
}
