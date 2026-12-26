import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { lstat, mkdir, readFile, rename, writeFile } from "node:fs/promises";
import { isAbsolute, join } from "node:path";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";
import { chromium, expect } from "playwright/test";

const dir = process.argv[2];
assert(dir && isAbsolute(dir) && process.argv.length === 3, "Expected one absolute run directory");
const directory = await lstat(dir);
assert(directory.isDirectory() && directory.uid === process.getuid() && !(directory.mode & 0o077),
  "Expected an owned private smoke directory");
const readJson = async (name) => JSON.parse(await readFile(join(dir, name), "utf8"));
const plan = await readJson("plan.json");
const { scenario, run_id, platform, workspace_id, target, neighbor, stars, query, titles } = plan;
assert.equal(scenario, "search_and_rate");
assert(run_id && typeof run_id === "string");
assert(["web", "electron"].includes(platform));
assert.match(workspace_id, /^ui-smoke-[\w-]+$/);
assert.deepEqual(plan.steps.map(({ step, launch, action }) => [step, launch, action]),
  ["open", "search", "select", "rate", "quit", "reopen", "quit"].map((action, i) =>
    [i + 1, i < 5 ? 1 : 2, action]));

const report = { scenario, run_id, platform, workspace_id, steps: [] };
async function saveReport() {
  const tmp = join(dir, "report.json.tmp");
  await writeFile(tmp, JSON.stringify(report, null, 2), { mode: 0o600 });
  await rename(tmp, join(dir, "report.json"));
}

const timeout = 10_000;
let scenarioEnd;
async function bounded(promise, label) {
  let timer;
  try {
    return await Promise.race([promise, new Promise((_, reject) => {
      timer = setTimeout(() => reject(new Error(`Timed out waiting for ${label}`)), timeout);
    })]);
  } finally {
    clearTimeout(timer);
  }
}

const profile = join(dir, "chrome-profile");
async function launchWeb(server, launch) {
  const url = `http://127.0.0.1:${server.httpServer.address().port}/?smokeWorkspace=${encodeURIComponent(workspace_id)}#/workspace`;
  assert((await lstat(profile)).isDirectory());
  // Own the process so a shutdown timeout never triggers Playwright's forced termination.
  const chrome = process.platform === "darwin"
    ? "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome" : "google-chrome";
  const child = spawn(chrome, [
    "--headless=new", "--remote-debugging-port=0", `--user-data-dir=${profile}`,
    "--window-size=1440,960", "--no-first-run", "--no-default-browser-check", "--disable-sync",
    "--disable-background-networking", "--use-mock-keychain", "--password-store=basic", "about:blank",
  ], {
    stdio: ["ignore", "ignore", "pipe"],
    env: { PATH: process.env.PATH, LANG: process.env.LANG, HOME: dir, CFFIXED_USER_HOME: dir,
      XDG_CONFIG_HOME: dir, XDG_CACHE_HOME: dir, TMPDIR: dir },
  });
  const { pid } = child;
  const endpoint = Promise.withResolvers();
  createInterface({ input: child.stderr }).on("line", line => {
    const match = line.match(/DevTools listening on (ws:\/\/127\.0\.0\.1:\d+\/\S+)/);
    if (match) endpoint.resolve(match[1]);
  });
  const exit = new Promise(resolve => {
    child.once("error", endpoint.reject);
    child.once("exit", (code, signal) => {
      endpoint.reject(new Error(`Chrome exited before CDP startup (${code}, ${signal})`));
      resolve(code === 0 && signal === null);
    });
  });
  let browser, page;
  function leaveRunning() {
    console.error("Could not confirm Chrome exit, verify process", pid);
    child.stderr.unref();
    child.unref();
  }
  async function shutdown() {
    try {
      if (browser.isConnected()) {
        const cdp = await bounded(browser.newBrowserCDPSession(), "Chrome CDP session");
        await bounded(cdp.send("Browser.close"), "Chrome close request");
        // connectOverCDP does not own Chrome. Detach the debugger while the process drains.
        if (browser.isConnected()) await bounded(browser.close(), "Chrome CDP disconnect");
      }
      return await bounded(exit, `Chrome exit (pid ${pid})`);
    } catch (error) {
      // Disconnect this CDP client only. Leave a stuck process for manual inspection.
      leaveRunning();
      await browser.close().catch(console.error);
      throw error;
    }
  }
  try {
    browser = await chromium.connectOverCDP(await bounded(endpoint.promise, "Chrome CDP"), { timeout, noDefaults: true });
    const [context] = browser.contexts();
    page = context.pages()[0] ?? await context.waitForEvent("page", { timeout });
    if (launch === 1) {
      // Keep a blank tab alive while retiring the seed worker and its OPFS handles.
      const blank = page;
      page = await context.newPage();
      await page.goto(url, { timeout });
      await page.waitForFunction(() => !!window.troveSmoke, undefined, { timeout });
      const fixture = await bounded(page.evaluate(() => window.troveSmoke.seed()), "OPFS fixture");
      await page.close();
      page = blank;
      await writeFile(join(dir, "fixture.json"), JSON.stringify(fixture), { flag: "wx", mode: 0o600 });
    }
    await page.goto(url, { timeout });
    await page.waitForFunction(() => !!window.troveSmoke, undefined, { timeout });
    return {
      page, pid,
      facts: () => bounded(page.evaluate(() => window.troveSmoke.facts()), "Web facts"),
      async close() {
        let receipt;
        try {
          const { bundle, ...close } = await bounded(page.evaluate(() => window.troveSmoke.close()), "Web close");
          receipt = close;
          // Preserve the real Worker acknowledgement even if process exit times out.
          await writeFile(join(dir, `close-${launch}.json`), JSON.stringify({ pid, ...receipt }), {
            flag: "wx", mode: 0o600,
          });
          if (bundle?.length) {
            await writeFile(join(dir, `launch-${launch}.rsb1`), Buffer.from(bundle), { flag: "wx", mode: 0o600 });
          } else if (close.ui_clean && close.library_clean && close.ack) {
            throw new Error("Missing Web recording on clean close");
          }
        } catch (error) {
          await shutdown().catch(console.error);
          throw error;
        }
        return { ...receipt, exited: await shutdown() };
      },
    };
  } catch (error) {
    await page?.screenshot({ path: join(dir, "failure.png"), timeout: 2000 }).catch(() => {});
    if (browser) await shutdown().catch(console.error);
    else if (pid) leaveRunning();
    throw error;
  }
}

async function connect(page) {
  if (platform === "web") {
    await page.getByTestId("web-connect-opfs-button").click();
  } else {
    await page.getByTestId("electron-toggle-connect-picker").click();
    const form = page.getByTestId("electron-connect-form");
    await form.getByTestId("electron-connect-mode").selectOption("openExisting");
    await form.getByTestId("electron-connect-workspace-id").fill(workspace_id);
    await form.getByTestId("electron-connect-root").fill(join(dir, "library"));
    await form.getByTestId("electron-connect-submit").click();
  }
}

function workspace(host, works) {
  const { page } = host;
  const pane = page.locator('[data-testid="split-pane"][data-focused="true"]:visible');
  const input = pane.getByTestId("view-search-input");
  const trigger = pane.getByTestId("view-search-trigger");
  const rows = pane.getByTestId("view-browser-panel").locator(".trove-row-title:visible");
  const inspector = pane.getByTestId("inspector-panel");
  const rate = inspector.getByRole("button", { name: `Rate ${stars} stars`, exact: true });
  const error = page.getByTestId(platform === "web" ? "web-workspace-error" : "electron-host-error-banner");
  let last;
  let deadline;
  let rating = false;
  let commandId;
  let reconciled = false;
  let originalReason;
  const remaining = () => {
    const milliseconds = deadline - Date.now();
    assert(milliseconds > 0, "Smoke step deadline exceeded");
    return milliseconds;
  };
  async function wait(message, matches) {
    await expect.poll(async () => {
      if (await error.isVisible()) throw new Error(await error.innerText());
      last = await host.facts();
      if (!rating) {
        assert.equal(last.commands.length, 0, "Unexpected rating command");
      } else {
        if (!last.commands.length) return false;
        assert.equal(last.commands.length, 1, "Multiple rating commands");
        const [command] = last.commands;
        commandId ??= command.id;
        assert(commandId && command.id === commandId && command.work_id === works[target], "Rating command changed");
        if (command.status === "unknown_awaiting_reconcile") {
          originalReason ??= command.reason;
          const badge = page.getByTestId("action-uncertain-badge");
          const reconcile = badge.getByRole("button", { name: "Reconcile", exact: true });
          if (!reconciled && await reconcile.isVisible()) {
            assert.equal(await badge.locator(".trove-badge").innerText({ timeout: remaining() }),
              "1 awaiting verification", "Expected only the original rating to need reconciliation");
            reconciled = true;
            await reconcile.click({ timeout: remaining() });
          }
          return false;
        }
        if (["queued", "pending"].includes(command.status)) return false;
        assert.equal(command.status, "succeeded", `Rating ${command.id} failed: ${command.reason}`);
        assert(command.confirmed && command.rating100 === stars * 20, "Invalid rating receipt");
      }
      return last.ready && await matches(last);
    }, { message, timeout: remaining(), intervals: [50, 100, 200] }).toBe(true);
    return last;
  }

  async function open(reopened = false) {
    await connect(page);
    page.setDefaultTimeout(remaining());
    await trigger.or(input).waitFor();
    const rust = await wait("connected workspace", () => trigger.or(input).isEnabled());
    if (!reopened) {
      assert.equal(rust.query, "");
      assert(rust.rows.every(row => row.rating100 === null && works[row.title] === row.work_id),
        "Unexpected initial library");
    }
    if (await trigger.isVisible()) await trigger.click();
    await input.click();
    const opened = await input.isEditable();
    assert(opened, "Search field is not editable");
    return { rust, ui: { opened } };
  }

  function hits(facts, rated) {
    return facts.query === query && facts.rows.length === titles.length &&
      titles.every(title => facts.rows.some(row => row.title === title && row.work_id === works[title] &&
        row.rating100 === (rated && title === target ? stars * 20 : null)));
  }

  async function search(reopened) {
    if (last.query || await input.inputValue()) {
      await pane.getByTestId("view-search-exit").click();
      await wait("exit restored search", facts => facts.query === "" && trigger.isVisible());
      await trigger.click();
    }
    await input.fill(query);
    await input.press("Enter");
    let visible;
    const rust = await wait("search results", async facts => {
      visible = await rows.allInnerTexts();
      return hits(facts, reopened) && visible.length === titles.length && titles.every(title => visible.includes(title));
    });
    return { rust, ui: { titles: visible } };
  }

  async function select(title) {
    await rows.and(pane.getByText(title, { exact: true })).click();
    const toggle = pane.getByTestId(/^pane-inspector-toggle-/);
    if (await toggle.getAttribute("aria-expanded") === "false") {
      // The floating drag handle can cover the center of the visible Inspector button.
      await expect(toggle).toBeVisible({ timeout: remaining() });
      await toggle.press("Space", { timeout: remaining() });
      await expect(toggle).toHaveAttribute("aria-expanded", "true", { timeout: remaining() });
    }
  }

  async function detail(title, rated) {
    let ui;
    const expected = rated && title === target ? stars : null;
    const rust = await wait(`inspector ${title}`, async facts => {
      if (!hits(facts, rated) || facts.selected !== works[title] || facts.inspected !== works[title]) return false;
      if (!await rate.isVisible() || await inspector.getByTestId("rating-pending-badge").isVisible()) return false;
      const label = inspector.getByTestId("rating-label");
      if (!await label.isVisible()) return false;
      const heading = inspector.locator("header h3:visible");
      const pressed = await inspector.locator('[data-star][aria-pressed="true"]:visible')
        .evaluateAll(nodes => nodes.map(node => Number(node.dataset.star)));
      ui = { title: await heading.innerText(), stars: pressed[0] ?? null, enabled: await rate.isEnabled() };
      return ui.title === title && ui.enabled && ui.stars === expected && pressed.length === Number(expected !== null) &&
        await label.innerText() === (expected === null ? "Unrated" : `${expected} stars`);
    });
    return { rust, ui };
  }

  return {
    last: () => last,
    async act(action) {
      deadline = Math.min(scenarioEnd, Date.now() + timeout);
      page.setDefaultTimeout(remaining());
      switch (action) {
        case "open": return open();
        case "search": return search(false);
        case "select":
          await select(target);
          return detail(target, false);
        case "rate": {
          rating = true;
          await rate.click({ timeout: remaining() });
          try {
            const { rust, ui } = await detail(target, true);
            return { rust, ui: { title: ui.title, stars: ui.stars } };
          } catch (cause) {
            if (!originalReason) throw cause;
            throw new Error(`Rating ${commandId} initially unknown: ${originalReason}. ${cause.message}`, { cause });
          }
        }
        case "reopen": {
          await open(true);
          const results = await search(true);
          await select(target);
          const { rust, ui } = await detail(target, true);
          await select(neighbor);
          const other = await detail(neighbor, true);
          return { rust, ui: { ...results.ui, title: ui.title, stars: ui.stars,
            neighbor_title: other.ui.title, neighbor_stars: other.ui.stars } };
        }
        default: throw new Error(`Unexpected action ${action}`);
      }
    },
  };
}

async function exercise(host, launch) {
  const { page, pid } = host;
  page.setDefaultTimeout(timeout);
  const steps = plan.steps.filter(step => step.launch === launch);
  const quit = steps.pop();
  let driver;
  let failure;
  let current;
  let tracing = false;
  try {
    await page.context().tracing.start({ screenshots: true, snapshots: true });
    tracing = true;
    assert(Number.isSafeInteger(pid) && pid > 0 && !report.steps.some(s => s.pid === pid), "Expected a fresh process");
    const { works } = await readJson("fixture.json");
    const ids = [...titles, "Forest 01"].map(title => works[title]);
    assert(ids.every(id => typeof id === "string" && id) && new Set(ids).size === 4, "Invalid fixture identity");
    driver = workspace(host, works);
    for (current of steps) {
      const evidence = await driver.act(current.action);
      report.steps.push({ ...current, pid, ...evidence });
      await saveReport();
    }
  } catch (error) {
    failure = error;
    console.error("Failed step", current, "last facts", JSON.stringify(driver?.last()));
    await page.screenshot({ path: join(dir, "failure.png"), timeout: 2000 }).catch(console.error);
  }
  if (tracing) {
    try {
      await page.context().tracing.stop({ path: join(dir, `launch-${launch}.zip`) });
    } catch (error) {
      failure ??= error;
    }
  }
  try {
    const close = await host.close();
    report.steps.push({ ...quit, pid, close });
    await saveReport();
    assert.deepEqual(close, { ui_clean: true, library_clean: true, ack: true, exited: true });
  } catch (error) {
    if (!failure) throw error;
    console.error("Secondary close failure", error);
  }
  if (failure) throw failure;
}

let server;
try {
  if (platform === "web") {
    await mkdir(profile, { mode: 0o700 });
    const { preview } = await import("vite");
    server = await preview({
      root: fileURLToPath(new URL("../", import.meta.url)),
      mode: "ui-smoke",
      preview: { host: "127.0.0.1", port: 0, strictPort: true },
    });
    const { root, environments } = server.config;
    const { outDir } = environments.client.build;
    assert.equal(outDir, "dist-ui-smoke");
    assert((await lstat(join(root, outDir, "index.html"))).isFile());
  }
  await saveReport();
  scenarioEnd = Date.now() + 60_000;
  for (const launch of [1, 2]) {
    assert(Date.now() < scenarioEnd, "Smoke deadline exceeded");
    const host = server
      ? await launchWeb(server, launch)
      : await (await import("../../electron/tests/ui-smoke-host.mjs")).launchElectron(dir, launch);
    await exercise(host, launch);
    assert(Date.now() < scenarioEnd, "Smoke deadline exceeded");
  }
} finally {
  await server?.close();
}
