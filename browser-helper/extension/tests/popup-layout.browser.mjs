import assert from "node:assert/strict";
import { createRequire } from "node:module";
import { join } from "node:path";
import test from "node:test";
import { openCapturePopup } from "./popup-layout-fixture.mjs";

const { chromium } = createRequire(process.env.TROVE_BROWSER_TEST_PACKAGE)("playwright");
const title = "冬日影像 · " + "VeryLongTitle".repeat(18);
const sheet = "https://popup.invalid/sheet.svg";
const images = new Map([[sheet, `<svg xmlns="http://www.w3.org/2000/svg" width="200" height="240">
  <rect width="200" height="240" fill="#ed8164"/><rect x="100" y="120" width="100" height="120" fill="#007f65"/>
  <circle cx="50" cy="60" r="30" fill="#fff4db"/><path d="M110 218L150 138L190 218Z" fill="#d5fff4"/></svg>`]]);
const descriptor = {
  provider: "fixture", preferredViewMode: "grid", pageMetadata: { title, author: title },
  routeModeLabel: "作品详情", author: { display_name: title, handle: title, supports_tags: true,
    candidate_tags: ["海报", "插图", "图册", title], prefill_tags: [title] },
  relay: { provider: "trove.fixture", label: "视频中转",
    reusable_links: [{ id: "video", label: "视频 01", url: "https://capture.invalid/video.mp4" }] },
  items: Array.from({ length: 128 }, (_, i) => ({
    id: `image-${i}`, sourceKey: `image-${i}`, url: `https://capture.invalid/page/${i}`,
    displayName: `${i + 1} · ${title}`, kind: "image", sourceKind: "api_spec",
    thumbnailSprite: { url: sheet, x: i % 2 * 100, y: i % 2 * 120, width: 100, height: 120 },
    width: 1920, height: 2304, sizeBytes: 1_024_000
  }))
};
const state = {
  nodes: ["A", "B"].map((node_id) => ({ node_id, kind: "remote", label: node_id + title, online: true,
    has_scheduler: true, route_modes: ["direct"], plugins: [{ plugin_id: "trove.fixture", route_ready: true, supports_subscription: true }],
    ready_accounts: ["A", "B"].map((account_id) => ({
      account_id, label: title, remote_id: account_id, provider: "trove.fixture", ready: true, enabled: true
    })) })),
  jobs: [{ title, phase: "下载中", node_id: "A", state: "running", percent: 35 }]
};

async function screenshot(page, label) {
  if (process.env.TROVE_POPUP_FINDINGS) {
    await page.screenshot({ path: join(process.env.TROVE_POPUP_FINDINGS, `${label}.png`) });
  }
}

async function bottom(page, mode) {
  return page.evaluate((mode) => {
    const el = (s) => document.querySelector(s);
    const rect = (s) => el(s).getBoundingClientRect();
    const list = getComputedStyle(el(".capture-scroll")).display === "contents"
      ? el(".capture-content") : el(".capture-scroll");
    list.scrollTop = list.scrollHeight;
    const last = el('[data-item-index="127"]');
    const canClick = (button) => {
      const box = button.getBoundingClientRect();
      return document.elementFromPoint(box.x + box.width / 2, box.y + box.height / 2) === button;
    };
    return {
      header: rect(".top-bar").top, footer: rect("footer").top, end: rect("footer").bottom,
      last: last.getBoundingClientRect().bottom, visible: list.clientHeight,
      hit: [last.querySelector(mode === "grid" ? ".grid-check-badge" : "input"),
        last.querySelector(mode === "grid" ? ".grid-info-btn" : ".expand-btn"),
        el("#ui-import-selected"), el("#tab-btn-capture")].every(canClick),
      overflow: [document.body, el(".tab-panel"), list, el(".media-list"), el("footer"), last]
        .filter((e) => e.scrollWidth > e.clientWidth + 1).map((e) => e.className)
    };
  }, mode);
}

test("capture controls and final list/grid items stay reachable with long labels, relay, jobs and details", { timeout: 45_000 }, async (t) => {
  const browser = await chromium.launch({ channel: "chrome", headless: true, args: ["--host-resolver-rules=MAP * ~NOTFOUND"] });
  t.after(() => browser.close());
  for (const [width, height, sidePanel] of [[580, 600], [580, 498], [360, 480], [320, 400], [320, 360], [340, 800, true]]) {
    const name = `${sidePanel ? "panel" : "popup"}-${width}x${height}`;
    const page = await browser.newPage({
      offline: true, viewport: { width, height }, colorScheme: sidePanel ? "dark" : "light"
    });
    page.setDefaultTimeout(5000);
    const errors = [];
    page.on("pageerror", (error) => errors.push(error.message));
    const missing = await openCapturePopup(page, descriptor, { images, state, sidePanel });
    assert.equal(await page.locator("#ui-pin-sidepanel").isHidden(), Boolean(sidePanel));
    assert.equal(await page.locator("#capture-meta-title").getAttribute("title"), title);
    assert.equal(await page.locator("#ui-import-selected").textContent(), "导入选中图片 (127)");
    await page.locator("#author-sub-toggle").click();
    assert.equal(await page.locator("#author-sub-account-row").isVisible(), true);
    assert.equal(await page.locator("#author-sub-bar").evaluate((el) => el.scrollWidth <= el.clientWidth), true);
    if (width === 320 && height === 400) await screenshot(page, `${name}-author`);
    await page.locator("#author-sub-toggle").click();
    await screenshot(page, `${name}-top`);
    if (height <= 480) {
      await page.locator("#capture-feedback").evaluate((el) => {
        el.textContent = "请在任务中核对上次提交的状态。确认后再选择新的导入项目。";
      });
    }
    for (const mode of ["grid", "list"]) {
      if (mode === "list") await page.locator("#ui-view-list").click();
      const badge = page.locator('[data-item-index="0"] .imported-check');
      assert.equal(await badge.count(), 1);
      assert.equal(await page.locator('[data-item-index="1"] .imported-check').count(), 0);
      assert.ok(await badge.evaluate((el) => {
        const mark = el.getBoundingClientRect();
        const thumb = el.parentElement.getBoundingClientRect();
        return mark.width >= 18 && Math.abs(thumb.right - mark.right) <= 7
          && Math.abs(thumb.bottom - mark.bottom) <= 7 && getComputedStyle(el).pointerEvents === "none";
      }));
      const last = page.locator('[data-item-index="127"]').first();
      await last.locator("canvas").waitFor({ state: "attached" });
      await page.waitForFunction(() => document.querySelector('[data-item-index="127"] canvas').width === 100);
      const pixel = await last.locator("canvas").evaluate((canvas) => [...canvas.getContext("2d").getImageData(5, 5, 1, 1).data]);
      assert.deepEqual(pixel, [0, 127, 101, 255]);
      const layout = await bottom(page, mode);
      t.diagnostic(JSON.stringify({ name, mode, ...layout }));
      await screenshot(page, `${name}-${mode}`);
      assert.deepEqual(layout.overflow, []);
      assert.equal(layout.header, 0);
      assert.ok(layout.footer >= layout.last && layout.end <= height);
      assert.equal(layout.hit, true);
      const select = last.locator(mode === "grid" ? ".grid-check-badge" : "input");
      const thumbnail = await last.locator("canvas").elementHandle();
      await select.click();
      assert.equal(await thumbnail.evaluate((el) => el.isConnected), true);
      assert.equal(await page.locator("#ui-import-selected").textContent(), "导入选中图片 (126)");
      await select.press("Space");
      assert.equal(await page.locator("#ui-import-selected").textContent(), "导入选中图片 (127)");
      const expand = last.locator(mode === "grid" ? ".grid-info-btn" : ".expand-btn");
      await expand.click();
      await page.waitForFunction(() => document.querySelector("canvas.inline-preview")?.width === 100);
      const detail = page.locator("canvas.inline-preview");
      assert.ok(await page.locator(mode === "grid" ? ".grid-detail-head" : ".media-detail dt").first()
        .evaluate((el) => el.getBoundingClientRect().top < document.querySelector("footer").getBoundingClientRect().top));
      await detail.scrollIntoViewIfNeeded();
      assert.ok((await detail.boundingBox()).height > 0);
      await (mode === "grid" ? page.locator("#capture-grid-detail button").first() : expand).click();
      assert.equal(await detail.count(), 0);
      assert.equal(await expand.evaluate((el) => el === document.activeElement), true);
    }
    for (const tab of ["tasks", "nodes"]) {
      await page.locator(`#tab-btn-${tab}`).click();
      assert.equal(await page.locator(`#panel-${tab}`).evaluate((e) => e.scrollWidth <= e.clientWidth), true);
    }
    assert.deepEqual(missing, []);
    assert.deepEqual(errors, []);
    await page.close();
  }
});
