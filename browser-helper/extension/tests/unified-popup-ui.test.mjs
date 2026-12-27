import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import test from "node:test";
import { initUnifiedUi, evaluateClientSubscriptionEligibility, computeEstimatedSizeBytes, formatBytes } from "../popup-ui.js";
import { createImportTasks } from "../popup-tasks.js";
import { RelayReceipts } from "../capture-receipts.js";
import { uuidv7 } from "../uuidv7.js";
import { sessionArea } from "./background-fixture.mjs";
import { registerSiteAdapter, resetSiteAdapters } from "../adapters/registry.js";

class FakeElement {
  value = "";
  checked = false;
  disabled = false;
  hidden = false;
  textContent = "";
  className = "";
  src = "";
  alt = "";
  poster = "";
  videoWidth = 0;
  videoHeight = 0;
  duration = NaN;
  type = "";
  controls = false;
  muted = false;
  preload = "";
  selected = false;
  style = {};
  dataset = {};
  attrs = new Map();
  children = [];
  listeners = new Map();
  classList = {
    _set: new Set(),
    toggle(name, force) {
      if (force === undefined) {
        if (this._set.has(name)) this._set.delete(name);
        else this._set.add(name);
      } else if (force) this._set.add(name);
      else this._set.delete(name);
    },
    contains(name) { return this._set.has(name); }
  };
  constructor(tag = "div") { this.tagName = tag.toUpperCase(); }
  set innerHTML(_v) { assert.fail("Unified UI must never use innerHTML"); }
  setAttribute(k, v) { this.attrs.set(k, String(v)); }
  getAttribute(k) { return this.attrs.get(k) ?? null; }
  append(...nodes) { this.children.push(...nodes); }
  replaceChildren(...nodes) { this.children = nodes; }
  addEventListener(type, fn) {
    const list = this.listeners.get(type) ?? [];
    list.push(fn);
    this.listeners.set(type, list);
  }
  async emit(type, event = {}) {
    const handlers = this.listeners.get(type) ?? [];
    for (const fn of handlers) {
      await fn({ preventDefault() {}, ...event });
    }
  }
  findAll(predicate) {
    const out = [];
    for (const child of this.children) {
      if (child instanceof FakeElement) {
        if (predicate(child)) out.push(child);
        out.push(...child.findAll(predicate));
      }
    }
    return out;
  }
}

async function createDomFromPopupHtml() {
  const html = await readFile(new URL("../popup.html", import.meta.url), "utf8");
  const elements = new Map();
  for (const [markup, tag, id] of html.matchAll(/<([a-z][a-z0-9-]*)\b[^>]*\bid="([^"]+)"[^>]*>/gi)) {
    const el = new FakeElement(tag);
    el.hidden = /\bhidden\b/.test(markup);
    el.disabled = /\bdisabled\b/.test(markup);
    const valMatch = markup.match(/\bvalue="([^"]*)"/i);
    if (valMatch) el.value = valMatch[1];
    elements.set(id, el);
  }
  if (elements.has("author-sub-window")) elements.get("author-sub-window").value = "current_month";
  if (elements.has("author-sub-tag-mode")) elements.get("author-sub-tag-mode").value = "all";
  const body = new FakeElement("body");
  return {
    elements,
    doc: {
      body,
      getElementById(id) { return elements.get(id) ?? null; },
      createElement(tag) { return new FakeElement(tag); }
    }
  };
}

function sampleBridgeState() {
  return {
    host_connected: true,
    preferences: {
      capture_target_node_id: "mac-local",
      subscription_target_node_id: "nas-remote-1"
    },
    nodes: [
      {
        node_id: "mac-local",
        label: "This Mac",
        kind: "local",
        online: true,
        has_scheduler: false,
        route_modes: ["direct"],
        default_route_mode: "direct",
        plugins: [{ plugin_id: "trove.browser", supports_capture: true, supports_subscription: false }],
        ready_accounts: []
      },
      {
        node_id: "nas-remote-1",
        label: "Home NAS",
        kind: "remote",
        online: true,
        has_scheduler: true,
        route_modes: ["pool:default", "direct"],
        default_route_mode: "pool:default",
        plugins: [
          { plugin_id: "trove.browser", supports_capture: true, supports_subscription: false, route_ready: true },
          { plugin_id: "trove.site-alpha", supports_capture: true, supports_subscription: true, supports_tags: true, route_ready: true }
        ],
        ready_accounts: [
          { account_id: "acc-1", provider: "trove.site-alpha", label: "Primary", remote_id: "uid-1", ready: true, enabled: true }
        ]
      }
    ],
    jobs: [
      {
        command_id: "job-running-1",
        node_id: "nas-remote-1",
        provider: "trove.browser",
        title: "Demo gallery",
        state: "running",
        phase: "downloading",
        percent: 60,
        bytes_done: 600_000,
        bytes_total: 1_000_000,
        speed_bps: 200_000,
        items_done: 1,
        items_total: 2,
        can_retry: false,
        can_cancel: true,
        local_date_type_path: null,
        updated_at_ms: Date.now()
      },
      {
        command_id: "job-done-local",
        node_id: "mac-local",
        provider: "trove.browser",
        title: "Local image",
        state: "completed",
        phase: "ready",
        percent: 100,
        bytes_done: 120_000,
        bytes_total: 120_000,
        items_done: 1,
        items_total: 1,
        can_retry: false,
        can_cancel: false,
        local_date_type_path: "/Users/demo/Trove/date-type/2026-12-05/local.jpg",
        updated_at_ms: Date.now()
      }
    ]
  };
}

function importBatch({ node_id, command_id }, ordinal = 1) {
  return { target_node_id: node_id, clicked_at_ms: 1000, entries: [
    { commands: [{ command_id, ordinals: [ordinal], admission: "admitted" }] }
  ] };
}

test("a late exact lookup cannot undo a newer capture failure or expose another node's job", async () => {
  const { elements, doc } = await createDomFromPopupHtml();
  const state = sampleBridgeState();
  const job = state.jobs[0];
  const request = Promise.withResolvers();
  const api = { runtime: { sendMessage: () => request.promise } };
  const tasks = createImportTasks({ doc, api, formatBytes });
  const captures = [importBatch(job)];
  const update = () => tasks.update({ connected: true, state, captures, relays: [] });
  const list = elements.get("tasks-list");
  const text = () => list.findAll(() => true).map((node) => node.textContent).join(" ");
  update();
  const lookup = list.findAll((n) => n.textContent === "查询原命令")[0].emit("click");
  state.jobs[0] = { ...job, updated_at_ms: job.updated_at_ms + 1, state: "failed", can_cancel: false,
    phase: "failed", error_code: "Rejected", percent: null, speed_bps: null };
  update();
  request.resolve({ result: { type: "job_updated", job: { ...job, title: "Stale" } } });
  await lookup;
  assert.match(text(), /Demo gallery.*失败.*Rejected/);
  assert.doesNotMatch(text(), /Stale|60%|取消/);
  assert.equal(elements.get("tasks-badge").hidden, true);

  api.runtime.sendMessage = async () => ({ result: { type: "job_updated", job: {
    ...job, node_id: "mac-local", title: "Unrelated job"
  } } });
  await list.findAll((n) => n.textContent === "查询原命令")[0].emit("click");
  assert.match(text(), /Rejected.*查询未确认/);
  assert.doesNotMatch(text(), /Unrelated job/);
});

test("a selected relay only shows quoting while pending and restores retry guidance from a read-only reference", async () => {
  const state = sampleBridgeState();
  const ref = { target_node_id: state.nodes[0].node_id, provider: "relay", operation_id: uuidv7() };
  const action = { kind: "external_operation", target_node_id: ref.target_node_id, provider: ref.provider,
    operation: { op: "get", operation_id: ref.operation_id } };
  const selected = { type: "external_operation", result: { ...ref, target: "private-target", revision: 1, state: "selected" } };
  const stored = {};
  const open = () => new RelayReceipts(sessionArea(stored), () => {}, async ({ kind, previous, incoming }) => {
    assert.equal(kind, "compare_receipts");
    assert.deepEqual(previous, incoming);
    return { result: { type: "receipt_progress", progress: "unchanged" } };
  });
  let journal = open();
  const reads = [];
  const api = { runtime: { async sendMessage(message) {
    reads.push(message);
    const receipt_update = await journal.accept(message.action, selected, { version: message.receipt_version });
    return { result: selected, receipt_update };
  } } };
  async function popup() {
    const { elements, doc } = await createDomFromPopupHtml();
    const tasks = createImportTasks({ doc, api, formatBytes });
    const list = elements.get("tasks-list");
    const text = () => list.findAll(() => true).map((node) => node.textContent).join(" ");
    const update = () => tasks.update({ connected: true, state, captures: [], relays: journal.tasks });
    return { tasks, list, text, update, badge: elements.get("tasks-badge") };
  }

  const first = await popup();
  const observe = journal.observe(ref, ref.operation_id);
  await observe({ result: selected });
  first.update();
  assert.match(first.text(), /正在报价/);
  assert.equal(first.badge.hidden, false);
  assert.equal(first.list.findAll((n) => n.tagName === "BUTTON").length, 0);
  await observe({ result: { type: "error", code: "conflict" }, finished: true });
  first.update();
  assert.match(first.text(), /报价未完成 · 未派单.*原任务状态冲突.*回到原帖.*中转导入.*重试/);
  assert.equal(first.badge.hidden, true);
  assert.deepEqual(reads, []);
  first.tasks.close();
  await journal.drain();
  assert.deepEqual(stored.troveRelayImports, [{ ...ref, clicked_at_ms: journal.tasks[0].clicked_at_ms }]);

  journal = open();
  await journal.restore();
  const reopened = await popup();
  const rendered = Promise.withResolvers();
  const replace = reopened.list.replaceChildren.bind(reopened.list);
  reopened.list.replaceChildren = (...cards) => {
    replace(...cards);
    if (reads.length) rendered.resolve();
  };
  reopened.update();
  await rendered.promise;
  assert.match(reopened.text(), /报价未完成 · 未派单.*回到原帖.*中转导入.*重试/);
  assert.doesNotMatch(reopened.text(), /正在报价|原任务状态冲突|private-target/);
  assert.equal(reopened.badge.hidden, true);
  await reopened.list.findAll((n) => n.textContent === "刷新中转状态")[0].emit("click");
  assert.match(reopened.text(), /报价未完成 · 未派单/);
  assert.deepEqual(reads.map(({ type, task_read, action }) => [type, task_read, action]),
    [["bridge_rpc", true, action], ["bridge_rpc", true, action]]);
  assert.equal(reads[0].receipt_version, null);
  assert.equal(reads[1].receipt_version.revision, 1);

  const uncertain = journal.observe(ref, ref.operation_id);
  await uncertain({ result: selected });
  await uncertain({ result: { type: "external_operation_uncertain", code: "host_unavailable" }, finished: true });
  reopened.update();
  assert.match(reopened.text(), /结果待核对/);
  assert.doesNotMatch(reopened.text(), /未派单|重试/);
  reopened.tasks.close();
});

test("manifest declares sidePanel with popup.html, declarativeNetRequestWithHostAccess, and keeps a single UI", async () => {
  const manifest = JSON.parse(await readFile(new URL("../manifest.json", import.meta.url), "utf8"));
  assert.ok(manifest.permissions.includes("sidePanel"));
  assert.ok(manifest.permissions.includes("declarativeNetRequestWithHostAccess"));
  assert.deepEqual(manifest.side_panel, { default_path: "popup.html?view=sidepanel" });
  assert.equal(manifest.options_page, undefined);
  assert.equal(manifest.options_ui, undefined);
});

test("evaluateClientSubscriptionEligibility enforces remote-only, provider route_ready, enabled account, and ambiguity rules", () => {
  const state = sampleBridgeState();
  assert.equal(
    evaluateClientSubscriptionEligibility(state.nodes, "mac-local", "trove.site-alpha").block_reason,
    "local_only"
  );
  const ok = evaluateClientSubscriptionEligibility(state.nodes, "nas-remote-1", "trove.site-alpha");
  assert.equal(ok.eligible, true);
  assert.equal(ok.resolved_account_id, "acc-1");

  // Per-provider route_ready: false blocks with missing_route even when node has routes.
  const routeDown = structuredClone(state.nodes);
  routeDown[1].plugins[1].route_ready = false;
  assert.equal(
    evaluateClientSubscriptionEligibility(routeDown, "nas-remote-1", "trove.site-alpha").block_reason,
    "missing_route"
  );

  // Disabled account does not count as ready.
  const accDisabled = structuredClone(state.nodes);
  accDisabled[1].ready_accounts[0].enabled = false;
  assert.equal(
    evaluateClientSubscriptionEligibility(accDisabled, "nas-remote-1", "trove.site-alpha").block_reason,
    "no_ready_account"
  );

  // Explicit `can_schedule: false` authoritatively blocks scheduling.
  const cannotSched = structuredClone(state.nodes);
  cannotSched[1].plugins[1].can_schedule = false;
  assert.equal(
    evaluateClientSubscriptionEligibility(cannotSched, "nas-remote-1", "trove.site-alpha").block_reason,
    "provider_cannot_schedule"
  );

  // Explicit unknown node never silently falls back to another remote.
  assert.equal(
    evaluateClientSubscriptionEligibility(state.nodes, "ghost-node", "trove.site-alpha").block_reason,
    "unknown_node"
  );
});

test("a whole gallery shows its page count independently of the bounded picker", async (t) => {
  resetSiteAdapters();
  t.after(() => resetSiteAdapters());
  const url = "https://alpha.example/gallery";
  const full = { id: "book", kind: "image", sourceKind: "api_spec", url };
  const pages = Array.from({ length: 127 }, (_, i) => ({
    ...full, id: `page-${i + 1}`, url: `${url}/${i + 1}`
  }));
  registerSiteAdapter({
    id: "site-alpha", provider: "trove.site-alpha",
    matchesUrl: (url) => url.hostname === "alpha.example",
    extractCapture: () => ({
      provider: "site-alpha", viewKind: "gallery", preferredViewMode: "grid",
      workExternalId: full.id, fullGalleryItemId: full.id, totalPageCount: 1254,
      items: [full, ...pages],
      buildCapture: () => ({ capture_id: uuidv7(), provider: "site-alpha", media: [{ url }] })
    })
  });
  const { doc, elements } = await createDomFromPopupHtml();
  const state = sampleBridgeState();
  const calls = [];
  const api = {
    tabs: { query: async () => [{ id: 91, url }] },
    scripting: { executeScript: async () => [] },
    runtime: {
      onMessage: { addListener() {} },
      async sendMessage({ type, action }) {
        if (type === "bridge_snapshot") return { connected: true, state };
        if (action?.kind === "get_bridge_state") return { result: { type: "bridge_state", state } };
        if (action?.kind === "submit_capture") {
          calls.push(action.capture);
          return { result: { type: "capture_submitted" } };
        }
        return {};
      }
    }
  };
  const ui = initUnifiedUi({ doc, api, win: { location: { search: "" } } });
  await ui.ready;
  const summary = elements.get("capture-selection-summary");
  const submit = elements.get("ui-import-selected");
  const tiles = elements.get("capture-items-list").children;
  assert.equal(tiles.length, 128);
  assert.equal(summary.textContent, "已选整本（1254 页） · 列出 127 页");
  assert.equal(submit.textContent, "导入整本（1254 页）");
  await tiles[0].emit("click");
  assert.equal(summary.textContent, "已选 127 页 · 全书 1254 页");
  assert.equal(submit.textContent, "导入选中 (127)");
  await tiles[1].emit("click");
  assert.equal(summary.textContent, "已选 126 页 · 全书 1254 页");
  await tiles[0].emit("click");
  assert.equal(submit.textContent, "导入整本（1254 页）");
  await submit.emit("click");
  assert.equal(calls.length, 1);
  assert.deepEqual(calls[0].media, [{ url }]);
  assert.match(elements.get("capture-feedback").textContent, /^已提交整本（1254 页）到 /);
});

test("unified popup/SidePanel UI supports synchronous sidePanel.open, 3 tabs, partial import, inline preview, tasks, and author subscription bar", async (t) => {
  t.after(() => resetSiteAdapters());
  resetSiteAdapters();

  let lateReferences;
  let onUpdated;
  registerSiteAdapter({
    id: "site-alpha",
    refreshWorkOnSubmit: true,
    provider: "trove.site-alpha",
    matchesUrl: (url) => url.hostname === "alpha.example",
    resolveAuthor(url) {
      const m = url.pathname.match(/^\/creators\/(\d+)\/tags\/([^/]+)$/);
      if (!m) return null;
      return {
        provider: "trove.site-alpha",
        canonical_creator_id: `site-alpha:creator:${m[1]}`,
        display_name: `Creator ${m[1]}`,
        handle: `creator_${m[1]}`,
        prefill_tags: [decodeURIComponent(m[2])],
        supports_tags: true
      };
    },
    extractCapture() {
      return {
        provider: "site-alpha",
        viewKind: "work_detail",
        routeModeLabel: "站点观测",
        workExternalId: "alpha:work:100",
        pageMetadata: {
          title: "Observed Multi-Page Work",
          author: "Creator 42",
          tags: ["illustration"],
          canonical_url: "https://alpha.example/creators/42/tags/illustration"
        },
        observedSnapshot: {
          work_id: "alpha:work:100",
          references: lateReferences,
          title: "Observed Multi-Page Work",
          assets: [
            { asset_id: "p0", url: "https://cdn.alpha.example/p0.jpg", kind: "image", display_name: "page-0.jpg" },
            { asset_id: "p1", url: "https://cdn.alpha.example/p1.mp4", kind: "video", display_name: "clip-1.mp4" }
          ]
        },
        items: [
          {
            id: "p0",
            sourceKey: "p0",
            url: "https://cdn.alpha.example/p0.jpg?token=secret",
            previewUrl: "https://cdn.alpha.example/p0.jpg",
            displayName: "page-0.jpg",
            kind: "image",
            mimeType: "image/jpeg",
            width: 1920,
            height: 1080,
            sizeBytes: 300_000,
            sourceKind: "api_spec"
          },
          {
            id: "p1",
            sourceKey: "p1",
            url: "https://cdn.alpha.example/p1.mp4?sig=topsecret",
            previewUrl: "https://cdn.alpha.example/p1.mp4",
            displayName: "clip-1.mp4",
            kind: "video",
            mimeType: "video/mp4",
            width: 1280,
            height: 720,
            durationMs: 12_000,
            bitrateBps: 4_000_000,
            sizeBytes: 6_000_000,
            sourceKind: "direct_file"
          }
        ]
      };
    }
  });

  const { elements, doc } = await createDomFromPopupHtml();
  const rpcs = [];
  const sidePanelOpens = [];
  let copiedText = "";
  const state = sampleBridgeState();

  const fakeApi = {
    tabs: {
      onUpdated: { addListener(fn) { onUpdated = fn; } },
      async query() {
        return [{ id: 55, windowId: 9, url: "https://alpha.example/creators/42/tags/illustration", title: "Creator 42" }];
      }
    },
    sidePanel: {
      open(opts) {
        sidePanelOpens.push(opts);
        return Promise.resolve();
      }
    },
    scripting: {
      async executeScript() {
        return [{ result: { page_metadata: { summary: "prior work", canonical_url: "https://alpha.example/old" } } }];
      }
    },
    runtime: {
      async sendMessage(message) {
        if (message.type === "bridge_snapshot") {
          return { connected: true, state, capture_batches: state.jobs.map((job) => importBatch(job)),
            prefs: { minImageDimension: 200, autoCollapseOnSubmit: false } };
        }
        if (message.type === "ui_prefs_set") {
          return { minImageDimension: 200, autoCollapseOnSubmit: false, ...message.prefs };
        }
        if (message.type === "tab_sniff_state") {
          return { media: [], observations: [] };
        }
        if (message.type === "update_tab_badge") {
          return { ok: true };
        }
        if (message.type === "bridge_rpc") {
          rpcs.push(message.action);
          if (message.action.kind === "get_bridge_state") {
            return { result: { type: "bridge_state", state } };
          }
          if (message.action.kind === "query_subscription") {
            return {
              result: {
                type: "subscription_status",
                eligibility: evaluateClientSubscriptionEligibility(state.nodes, message.action.target_node_id, message.action.provider),
                subscription: { status: "not_subscribed", node_id: "nas-remote-1", include_tags: [] }
              }
            };
          }
          if (message.action.kind === "create_subscription") {
            return {
              result: {
                type: "subscription_updated",
                subscription: {
                  status: "active",
                  node_id: message.action.target_node_id,
                  subscription_id: "sub-42",
                  revision: "1",
                  account_id: message.action.account_id,
                  include_tags: message.action.include_tags,
                  include_tag_mode: message.action.include_tag_mode,
                  initial_window: message.action.initial_window
                }
              }
            };
          }
          if (message.action.kind === "update_subscription") {
            return {
              result: {
                type: "subscription_updated",
                subscription: {
                  status: "active",
                  node_id: message.action.target_node_id,
                  subscription_id: message.action.subscription_id,
                  revision: "2",
                  account_id: "acc-1",
                  include_tags: message.action.include_tags,
                  include_tag_mode: message.action.include_tag_mode
                }
              }
            };
          }
          if (message.action.kind === "check_catalog_dedup") {
            return {
              result: {
                type: "catalog_dedup",
                dedup: { target_node_id: message.action.target_node_id, provider: message.action.provider, existing_work_ids: [], existing_media_ids: ["p0"] }
              }
            };
          }
          if (message.action.kind === "submit_capture") {
            return {
              result: {
                type: "capture_submitted",
                target_node_id: message.action.target_node_id,
                command_id: "cmd-1",
                capture_id: message.action.capture.capture_id
              }
            };
          }
          if (message.action.kind === "locate_local_item") {
            return { result: { type: "located", path: message.action.path } };
          }
          if (message.action.kind === "job_action") {
            return { result: { type: "job_updated", job: { ...state.jobs[0], state: "cancelled", can_cancel: false, can_retry: true } } };
          }
          return { result: { type: "preferences", preferences: state.preferences } };
        }
        return {};
      }
    }
  };

  let closed = false;
  const controller = initUnifiedUi({
    doc,
    api: fakeApi,
    win: { location: { search: "" }, innerWidth: 380, close() { closed = true; } },
    clipboard: { async writeText(text) { copiedText = text; } }
  });
  await controller.ready;

  // 1) Synchronous chrome.sidePanel.open({ windowId }) pin button.
  await elements.get("ui-pin-sidepanel").emit("click");
  assert.deepEqual(sidePanelOpens, [{ windowId: 9 }]);
  assert.equal(closed, true);

  // 2) Default Capture tab auto-deselects p0 (already in catalog) while keeping p1 checked + renders dedup count summary!
  assert.deepEqual(controller.getState().selectedIds, ["p1"]);
  assert.equal(elements.get("ui-import-selected").textContent, "导入选中 (1)");
  assert.equal(elements.get("capture-selection-summary").textContent, "已选 1 / 总计 2 · 1 项已在库");
  assert.equal(elements.get("ui-route-badge").textContent, "站点观测");

  // 3) Click-to-expand item 1 reveals inline detail, desensitized URL copy, and <video> preview.
  const listEl = elements.get("capture-items-list");
  const expandBtns = listEl.findAll((el) => el.className === "expand-btn");
  assert.equal(expandBtns.length, 2);
  await expandBtns[1].emit("click");
  const videos = listEl.findAll((el) => el.tagName === "VIDEO");
  assert.equal(videos.length, 1);
  assert.equal(videos[0].src, "https://cdn.alpha.example/p1.mp4");
  const copyBtns = listEl.findAll((el) => el.textContent === "复制脱敏 URL");
  assert.equal(copyBtns.length, 1);
  await copyBtns[0].emit("click");
  assert.equal(copiedText.includes("topsecret"), false);

  // 4) User can still manually re-check in-catalog p0, then uncheck it -> partial import preserves page_metadata & selected_asset_ids: ["p1"].
  const checkboxes = listEl.findAll((el) => el.tagName === "INPUT" && el.type === "checkbox");
  assert.equal(checkboxes[0].checked, false);
  checkboxes[0].checked = true;
  await checkboxes[0].emit("change");
  assert.equal(elements.get("ui-import-selected").textContent, "导入选中 (2)");
  checkboxes[0].checked = false;
  await checkboxes[0].emit("change");
  assert.equal(elements.get("ui-import-selected").textContent, "导入选中 (1)");
  onUpdated(55, { status: "complete" });
  await new Promise((resolve) => setImmediate(resolve));
  assert.deepEqual(controller.getState().selectedIds, ["p1"]);
  lateReferences = { reply_to: "alpha:work:98", quotes: "alpha:work:99" };
  await elements.get("ui-import-selected").emit("click");
  const submitRpc = rpcs.find((r) => r.kind === "submit_capture");
  assert.ok(submitRpc);
  assert.equal(submitRpc.target_node_id, "mac-local");
  assert.deepEqual(submitRpc.capture.selected_asset_ids, ["p1"]);
  assert.deepEqual(submitRpc.capture.observed_snapshot.references, lateReferences);
  assert.equal(submitRpc.capture.page_metadata.summary, undefined);
  assert.equal(submitRpc.capture.page_metadata.title, "Observed Multi-Page Work");
  assert.equal(submitRpc.capture.media.length, 1);

  // 5) Author Subscription Bar: prefilled tag `illustration`, add `sketch`, create -> then update with expected_revision "1".
  assert.equal(elements.get("author-sub-bar").hidden, false);
  assert.deepEqual(controller.getState().authorTags, ["illustration"]);
  elements.get("author-sub-tag-input").value = "sketch";
  await elements.get("author-sub-tag-add").emit("click");
  assert.deepEqual(controller.getState().authorTags, ["illustration", "sketch"]);
  await elements.get("author-sub-submit").emit("click");
  const createRpc = rpcs.find((r) => r.kind === "create_subscription");
  assert.ok(createRpc);
  assert.equal(createRpc.canonical_creator_id, "trove.site-alpha:site-alpha:creator:42");
  assert.equal(rpcs.find((r) => r.kind === "query_subscription").canonical_creator_id, createRpc.canonical_creator_id);
  assert.equal(createRpc.target_node_id, "nas-remote-1");
  assert.equal(createRpc.initial_window, "current_month");
  assert.deepEqual(createRpc.include_tags, ["illustration", "sketch"]);

  // Second click updates with expected_revision = "1".
  await elements.get("author-sub-submit").emit("click");
  const updateRpc = rpcs.find((r) => r.kind === "update_subscription");
  assert.ok(updateRpc);
  assert.equal(updateRpc.subscription_id, "sub-42");
  assert.equal(updateRpc.expected_revision, "1");

  // 6) Mini job progress bar jumps straight to Tasks tab; Tasks tab shows active badge, Cancel & Finder locate!
  assert.equal(elements.get("tasks-badge").hidden, false);
  assert.equal(elements.get("tasks-badge").textContent, "1");
  await elements.get("mini-job-bar").emit("click");
  assert.equal(controller.getState().activeTabName, "tasks");
  assert.equal(elements.get("panel-tasks").hidden, false);

  const tasksList = elements.get("tasks-list");
  const locateBtn = tasksList.findAll((el) => el.textContent === "在 Finder 中定位")[0];
  assert.ok(locateBtn);
  await locateBtn.emit("click");
  assert.ok(rpcs.some((r) => r.kind === "locate_local_item" && r.path.endsWith("/local.jpg")));

  const cancelBtn = tasksList.findAll((el) => el.textContent === "取消")[0];
  assert.ok(cancelBtn);
  await cancelBtn.emit("click");
  assert.ok(rpcs.some((r) => r.kind === "job_action" && r.job_action === "cancel"));

  // 7) Nodes & Accounts tab renders paired nodes and remembers capture target independently.
  await elements.get("tab-btn-nodes").emit("click");
  assert.equal(controller.getState().activeTabName, "nodes");
  elements.get("ui-capture-node").value = "nas-remote-1";
  await elements.get("ui-capture-node").emit("change");
  assert.ok(rpcs.some((r) => r.kind === "set_target_preferences" && r.capture_target_node_id === "nas-remote-1"));
});

test("SidePanel re-verifies active tab/document before submit, handles unconfirmed timeout reconciliation, and applies live bridge_state_push", async (t) => {
  t.after(() => resetSiteAdapters());
  resetSiteAdapters();

  const { elements, doc } = await createDomFromPopupHtml();
  const state = sampleBridgeState();
  let activeTab = { id: 70, windowId: 5, url: "https://media.example/post/1", title: "Post 1" };
  let activeDocId = "doc-v1";
  let onMessageListener = null;
  let onActivatedListener = null;
  let submitAttempt = 0;
  let reconciled = false;

  const fakeApi = {
    tabs: {
      async query() { return [activeTab]; },
      onActivated: {
        addListener(fn) { onActivatedListener = fn; },
        removeListener() {}
      },
      onUpdated: { addListener() {}, removeListener() {} }
    },
    scripting: {
      async executeScript({ func }) {
        if (func.name === "extractGenericPageSnapshot") {
          return [{
            documentId: activeDocId,
            result: {
              url: activeTab.url,
              title: activeTab.title,
              user_agent: "TroveUA/1",
              page_metadata: { title: activeTab.title, canonical_url: activeTab.url },
              items: [{
                id: "dom-1",
                url: "https://media.example/img1.jpg",
                previewUrl: "https://media.example/img1.jpg",
                displayName: "img1.jpg",
                kind: "image",
                mimeType: "image/jpeg",
                width: 800,
                height: 600,
                sourceKind: "dom",
                sourceKey: null
              }]
            }
          }];
        }
        return [{ documentId: activeDocId, result: activeTab.url }];
      }
    },
    runtime: {
      onMessage: {
        addListener(fn) { onMessageListener = fn; },
        removeListener() {}
      },
      async sendMessage(message) {
        if (message.type === "bridge_snapshot") {
          return { connected: true, state, prefs: { minImageDimension: 200, autoCollapseOnSubmit: false }, unconfirmed: [] };
        }
        if (message.type === "tab_sniff_state") return { media: [], observations: [] };
        if (message.type === "tab_badge_update") return { ok: true };
        if (message.type === "bridge_reconcile_unconfirmed") {
          reconciled = true;
          return { ok: true, state, unconfirmed: [] };
        }
        if (message.type === "bridge_rpc") {
          if (message.action.kind === "get_bridge_state") return { result: { type: "bridge_state", state } };
          if (message.action.kind === "submit_capture") {
            submitAttempt += 1;
            return {
              result: {
                type: "unconfirmed",
                code: "unconfirmed",
                request_id: "req-unconfirmed-1",
                capture_id: message.action.capture.capture_id,
                action_kind: "submit_capture"
              }
            };
          }
        }
        return {};
      }
    }
  };

  const controller = initUnifiedUi({
    doc,
    api: fakeApi,
    win: { location: { search: "?view=sidepanel" }, innerWidth: 480, addEventListener() {} }
  });
  await controller.ready;

  // 1) Only this browser's imports appear in the list, footer and count.
  assert.ok(onMessageListener);
  assert.equal(elements.get("tasks-badge").hidden, true);
  assert.equal(elements.get("mini-job-bar").hidden, true);
  assert.equal(elements.get("tasks-list").children.length, 0);
  const imported = { ...state.jobs[0], command_id: "job-running-2", title: "My import" };
  const unrelated = { ...imported, node_id: "mac-local", title: "Other node" };
  onMessageListener({
    type: "bridge_state_push",
    connected: true,
    state: { ...state, jobs: [...state.jobs, unrelated, imported] },
    capture_batches: [importBatch(imported, 5)],
    unconfirmed: []
  });
  assert.equal(elements.get("tasks-badge").textContent, "1");
  assert.equal(elements.get("tasks-list").children.length, 1);
  assert.match(elements.get("mini-job-text").textContent, /My import.*60%/);
  assert.deepEqual(elements.get("tasks-list").findAll((e) => e.tagName === "STRONG").map((e) => e.textContent), ["My import"]);

  // 2) If active document changed before submit click, stale submission is ABORTED without calling submit_capture!
  activeDocId = "doc-v2-reloaded";
  await elements.get("ui-import-selected").emit("click");
  assert.equal(submitAttempt, 0);
  assert.equal(controller.getState().scannedContext.documentId, "doc-v2-reloaded");

  // 3) Submitting on matching document that times out surfaces `unconfirmed` & requires reconciliation (no fresh duplicate submit!).
  await elements.get("ui-import-selected").emit("click");
  assert.equal(submitAttempt, 1);
  assert.equal(elements.get("ui-import-selected").textContent, "核对未确认提交");
  assert.equal(controller.getState().unconfirmedOps.length, 1);

  // Clicking again reconciles instead of minting a fresh capture_id!
  await elements.get("ui-import-selected").emit("click");
  assert.equal(submitAttempt, 1);
  assert.equal(reconciled, true);
  assert.equal(controller.getState().unconfirmedOps.length, 0);

  // 4) Switching tabs via tabs.onActivated immediately clears stale items and rescans new tab.
  activeTab = { id: 71, windowId: 5, url: "https://other.example/post/2", title: "Post 2" };
  activeDocId = "doc-other";
  onActivatedListener({ tabId: 71, windowId: 5 });
  await new Promise((resolve) => setTimeout(resolve, 10));
  assert.equal(controller.getState().scannedContext.tabId, 71);
  assert.equal(controller.getState().scannedContext.url, "https://other.example/post/2");
});

test("Quality pills select default variant, update card metadata & capture payload on click", async (t) => {
  t.after(() => resetSiteAdapters());
  resetSiteAdapters();

  registerSiteAdapter({
    id: "video-site",
    provider: "trove.video-site",
    matchesUrl: (url) => url.hostname === "video-site.example",
    extractCapture() {
      return {
        provider: "video-site",
        viewKind: "work_detail",
        routeModeLabel: "视频站点",
        route_mode: "direct",
        work_external_id: "video-site:work:50",
        page_metadata: { title: "Multi-Quality Clip" },
        items: [
          {
            id: "clip-1",
            url: "https://cdn.video-site.example/720p.mp4",
            displayName: "demo-clip.mp4",
            kind: "video",
            sourceKind: "direct_file",
            media_external_id: "video-site:media:50",
            qualities: [
              { id: "720p", label: "720p", url: "https://cdn.video-site.example/720p.mp4", width: 1280, height: 720, bitrate_bps: 2_000_000, source_key: "sk-720" },
              { id: "1080p", label: "1080p", url: "https://cdn.video-site.example/1080p.mp4", width: 1920, height: 1080, bitrate_bps: 5_000_000, source_key: "sk-1080" },
              { id: "orig", label: "原画", url: "https://cdn.video-site.example/original.mp4", width: 1920, height: 1080, bitrate_bps: 9_000_000, is_original: true, source_key: "sk-orig" }
            ]
          }
        ]
      };
    }
  });

  const { elements, doc } = await createDomFromPopupHtml();
  const state = sampleBridgeState();
  state.preferences.capture_target_node_id = "nas-remote-1";
  const submitted = [];
  const fakeApi = {
    tabs: {
      async query() {
        return [{ id: 88, windowId: 3, url: "https://video-site.example/watch/50", title: "Multi-Quality Clip" }];
      }
    },
    scripting: {
      async executeScript() { return [{ documentId: "doc-q1", result: "https://video-site.example/watch/50" }]; }
    },
    runtime: {
      async sendMessage(message) {
        if (message.type === "bridge_snapshot") return { connected: true, state, prefs: { minImageDimension: 200, autoCollapseOnSubmit: false }, unconfirmed: [] };
        if (message.type === "tab_sniff_state") return { media: [], observations: [] };
        if (message.type === "tab_badge_update") return { ok: true };
        if (message.type === "bridge_rpc") {
          if (message.action.kind === "get_bridge_state") return { result: { type: "bridge_state", state } };
          if (message.action.kind === "check_catalog_dedup") {
            return { result: { type: "catalog_dedup", dedup: { target_node_id: message.action.target_node_id, provider: message.action.provider, existing_work_ids: [], existing_media_ids: [] } } };
          }
          if (message.action.kind === "submit_capture") {
            submitted.push(message.action);
            return { result: { type: "capture_submitted", target_node_id: message.action.target_node_id, command_id: "cmd-q1", capture_id: message.action.capture.capture_id } };
          }
        }
        return {};
      }
    }
  };

  const controller = initUnifiedUi({ doc, api: fakeApi, win: { location: { search: "" } } });
  await controller.ready;

  // Default priority selects `is_original: true` ("orig").
  assert.equal(controller.getState().currentItems[0].selected_quality_id, "orig");
  assert.equal(controller.getState().currentItems[0].url, "https://cdn.video-site.example/original.mp4");

  const listEl = elements.get("capture-items-list");
  const pills = listEl.findAll((el) => el.tagName === "BUTTON" && el.className.includes("quality-pill"));
  assert.equal(pills.length, 3);
  assert.equal(pills[2].getAttribute("aria-pressed"), "true");

  // Click the 720p pill -> updates url, sourceKey, resolution readout, does NOT expand accordion.
  await pills[0].emit("click", { stopPropagation() {} });
  assert.equal(controller.getState().expandedIds.length, 0);
  assert.equal(controller.getState().currentItems[0].selected_quality_id, "720p");
  assert.equal(controller.getState().currentItems[0].url, "https://cdn.video-site.example/720p.mp4");
  assert.equal(controller.getState().currentItems[0].sourceKey, "sk-720");
  assert.equal(controller.getState().currentItems[0].width, 1280);
  assert.equal(controller.getState().currentItems[0].height, 720);

  // Submitting capture uses the newly chosen 720p variant URL & source_key!
  await elements.get("ui-import-selected").emit("click");
  assert.equal(submitted.length, 1);
  assert.equal(submitted[0].target_node_id, "nas-remote-1");
  assert.equal(submitted[0].route_mode, "direct");
  assert.equal(submitted[0].capture.media[0].url, "https://cdn.video-site.example/720p.mp4");
  assert.equal(submitted[0].capture.media[0].source_key, "sk-720");
});

const relayFormats = {
  source_format_name: "relay.source.v1", source_format_version: 1,
  selection_format_name: "relay.selection.v2", selection_format_version: 2,
  selected_ref_format_name: "relay.ref.v3", selected_ref_format_version: 3
};

test("A single relay request only reconciles an operation listed for its own work", async (t) => {
  resetSiteAdapters();
  t.after(() => resetSiteAdapters());
  const target = "file:shared", provider = "trove.relay", target_node_id = "mac-local";
  const pending = { action_kind: "external_operation", provider, target_node_id, operation_id: "op-a" };
  let owner = "work:b";
  registerSiteAdapter({
    id: "article", provider: "trove.article",
    matchesUrl: (url) => url.hostname === "article.example",
    extractCapture: () => ({
      provider: "article", viewKind: "work_detail", work_external_id: owner, items: [],
      relay: { provider, label: "Relay", requests: [{
        id: target, label: target, target, action_kind: "relay_download", ...relayFormats,
        origin_provider: "trove.article", origin_source_target: owner, selection_json: "{}"
      }] }
    })
  });
  const state = sampleBridgeState();
  async function open(operations) {
    const { doc, elements } = await createDomFromPopupHtml();
    const calls = [];
    const api = {
      tabs: { query: async () => [{ id: 91, url: `https://article.example/${owner}` }] },
      scripting: { executeScript: async () => [] },
      runtime: {
        onMessage: { addListener() {} },
        async sendMessage(message) {
          if (message.type === "bridge_snapshot") return { connected: true, state, unconfirmed: [pending] };
          if (message.type === "tab_sniff_state") return { media: [], observations: [] };
          if (message.action?.kind === "get_bridge_state") return { result: { type: "bridge_state", state } };
          if (message.action?.kind === "external_operation") {
            calls.push(message.action.operation);
            return { result: { type: "external_operations", operations } };
          }
          return {};
        }
      }
    };
    const ui = initUnifiedUi({ doc, api, win: { location: { search: "" } } });
    await ui.ready;
    assert.deepEqual(calls, [{ op: "list", target, origin_provider: "trove.article", origin_source_target: owner, limit: 16 }]);
    assert.deepEqual(ui.getState().unconfirmedOps, [pending]);
    const buttons = elements.get("relay-requests-section").findAll((b) => b.dataset.relayReconcileReqId === target);
    return { request: ui.getState().relayRequestStates[target], buttons };
  }

  const empty = await open([]);
  assert.equal(empty.request, undefined);
  assert.deepEqual(empty.buttons, []);
  const receipt = { provider, target_node_id, target, revision: 1, state: "quoted" };
  const other = await open([{ ...receipt, operation_id: "op-b" }]);
  assert.equal(other.request.operationId, "op-b");
  assert.deepEqual(other.buttons, []);
  owner = "work:a";
  const original = await open([{ ...receipt, operation_id: "op-a" }]);
  assert.equal(original.request.phase, "unconfirmed");
  assert.deepEqual(original.buttons.map((b) => b.dataset.operationId), ["op-a"]);
});

test("An adapter can offer a single background import per owned target without submitting page media", async (t) => {
  t.after(() => resetSiteAdapters());
  resetSiteAdapters();
  const owner = "article:post:900";
  const request = (target) => ({
    id: target, label: target, target, selected_key: target, action_kind: "start_download",
    work_external_id: owner, origin_provider: "trove.article", origin_source_target: owner,
    selection_json: JSON.stringify({ owner, targets: ["file:a", "file:b"] }),
    ...relayFormats, selection_format_version: 1, selected_ref_format_version: 1
  });
  let optIn = true;
  registerSiteAdapter({
    id: "article", provider: "trove.article",
    matchesUrl: (url) => url.hostname === "article.example",
    extractCapture: () => ({
      provider: "article", viewKind: "work_detail", work_external_id: owner, items: [],
      relay: { provider: "trove.relay", label: "Relay", import_on_click: optIn,
        requests: [request("file:a"), request("file:b")] }
    })
  });
  const state = sampleBridgeState();
  state.preferences.capture_target_node_id = "nas-remote-1";
  const calls = [];
  const imports = [];
  let complete;
  let push;
  let restored;
  let lastResume;
  const api = {
    tabs: { query: async () => [{ id: 91, url: "https://article.example/item/900", title: "Test article" }] },
    scripting: { executeScript: async () => [] },
    runtime: {
      onMessage: { addListener(fn) { push = fn; } },
      async sendMessage(message) {
        if (message.type === "bridge_snapshot") return { connected: true, state, unconfirmed: [] };
        if (message.type === "tab_sniff_state") return { media: [], observations: [] };
        if (message.type === "relay_import") {
          imports.push(message.action);
          lastResume = message.resume;
          return new Promise((resolve) => { complete = resolve; });
        }
        if (message.type === "bridge_rpc") {
          const { kind, operation } = message.action;
          if (kind === "get_bridge_state") return { result: { type: "bridge_state", state } };
          if (kind === "check_catalog_dedup") return { result: { type: "catalog_dedup",
            dedup: { existing_work_ids: [], existing_media_ids: [] } } };
          calls.push(operation?.op ?? kind);
          const operations = restored && operation?.target === restored.target ? [restored] : [];
          return { result: { type: "external_operations", operations } };
        }
        return {};
      }
    }
  };
  const open = async () => {
    const { doc, elements } = await createDomFromPopupHtml();
    const ui = initUnifiedUi({ doc, api, win: { location: { search: "" } } });
    await ui.ready;
    return { ui, section: elements.get("relay-requests-section") };
  };
  const { ui, section } = await open();
  assert.deepEqual(calls, ["list", "list"]);
  assert.deepEqual(imports, []);
  assert.deepEqual(section.findAll((b) => b.dataset.relayQuoteReqId || b.dataset.relayConfirmReqId), []);
  const [btn] = section.findAll((b) => b.dataset.relayImportReqId === "file:b");
  assert.equal(btn.disabled, false);
  const importing = btn.emit("click");
  assert.equal(ui.getState().relayRequestStates["file:b"].phase, "importing");
  await btn.emit("click");
  assert.equal(imports.length, 1);
  const [{ target_node_id, provider, operation }] = imports;
  assert.equal(target_node_id, "nas-remote-1");
  assert.equal(provider, "trove.relay");
  assert.equal(operation.route_mode, "pool:default");
  assert.equal(operation.origin_source_target, owner);
  assert.equal(operation.target, "file:b");
  assert.equal(operation.selected_key, operation.target);
  assert.equal(operation.selection_json, request("file:b").selection_json);
  const receipt = { target_node_id, provider, operation_id: operation.operation_id, revision: 7,
    target: operation.target, state: "accepted", job_command_id: "job", published_file_id: "file" };
  complete({ result: { type: "external_operation", result: receipt } });
  await importing;
  assert.equal(ui.getState().relayRequestStates["file:b"].phase, "published");
  assert.equal(section.findAll((b) => b.dataset.relayImportReqId === "file:b").length, 0);
  const other = section.findAll((b) => b.dataset.relayImportReqId === "file:a")[0].emit("click");
  complete({ result: { type: "external_operation", result: receipt } });
  await other;
  assert.equal(ui.getState().relayRequestStates["file:a"].phase, "unconfirmed");
  assert.deepEqual(calls, ["list", "list"]);
  restored = { ...receipt, job_command_id: null, published_file_id: null };
  const resumed = await open();
  const continueBtn = resumed.section.findAll((b) => b.dataset.relayImportReqId === "file:b")[0];
  assert.equal(continueBtn.textContent, "继续入库");
  push({ type: "bridge_state_push", connected: true,
    state: { ...state, preferences: { capture_target_node_id: "mac-local" } } });
  assert.equal(resumed.section.findAll((b) => b.dataset.relayImportReqId === "file:b").length, 0);
  await continueBtn.emit("click");
  assert.equal(imports.length, 2);
  push({ type: "bridge_state_push", connected: true, state });
  const continuing = resumed.section.findAll((b) => b.dataset.relayImportReqId === "file:b")[0].emit("click");
  assert.deepEqual(lastResume, { target_node_id, operation_id: operation.operation_id });
  complete({ result: { type: "external_operation", result: receipt } });
  await continuing;
  assert.equal(resumed.ui.getState().relayRequestStates["file:b"].phase, "published");
  const imported = () => resumed.section.findAll((e) => e.className === "imported-check").length;
  assert.equal(imported(), 1);
  push({ type: "bridge_state_push", connected: true,
    state: { ...state, preferences: { capture_target_node_id: "mac-local" } } });
  assert.equal(imported(), 0);
  restored = undefined;
  optIn = "true";
  const ordinary = await open();
  assert.equal(ordinary.section.findAll((b) => b.dataset.relayImportReqId).length, 0);
  assert.equal(ordinary.section.findAll((b) => b.dataset.relayQuoteReqId).length, 2);
});

test("Inline Relay Card prioritizes reusable_links direct capture and enforces explicit two-step Quote -> Confirm & Dispatch -> Publish flow", async (t) => {
  t.after(() => resetSiteAdapters());
  resetSiteAdapters();

  const futureMs = Date.now() + 30 * 60_000;
  const pastMs = Date.now() - 60_000;
  registerSiteAdapter({
    id: "relay-site",
    provider: "trove.relay-provider",
    matchesUrl: (url) => url.hostname === "relay-site.example",
    extractCapture() {
      return {
        provider: "relay-provider",
        viewKind: "work_detail",
        routeModeLabel: "中转页面",
        work_external_id: "relay:work:900",
        page_metadata: { title: "Relay Archive Item" },
        items: [],
        relay: {
          provider: "trove.relay-provider",
          label: "外部中转导入",
          reusable_links: [
            { id: "expired-link", label: "Expired Link", url: "https://cdn.relay.example/old.zip", expires_at_ms: pastMs, size_bytes: 1000 },
            { id: "valid-link", label: "Fresh Direct Zip", url: "https://cdn.relay.example/fresh.zip?sig=secret", expires_at_ms: futureMs, size_bytes: 12_000_000, route_mode: "direct" }
          ],
          requests: [
            {
              id: "req-1",
              label: "Archive Bundle",
              target: "relay:archive:900",
              action_kind: "relay_download",
              ...relayFormats,
              input_json: '{"mode":"original"}',
              source_label: "Archive Bundle"
            }
          ]
        }
      };
    }
  });

  const { elements, doc } = await createDomFromPopupHtml();
  const state = sampleBridgeState();
  state.preferences.capture_target_node_id = "nas-remote-1";
  const rpcs = [];
  const quote = {
    quote_id: "q-1",
    quote_digest: "a".repeat(64),
    confirmation_digest: "b".repeat(64),
    display_name: "图📁".repeat(40) + ".zip",
    size_bytes: 52_428_800,
    cost: "50",
    rate: "1.0x",
    unit: "MB",
    expires_at_ms: futureMs,
    preview_complete: true
  };
  const fakeApi = {
    tabs: {
      async query() {
        return [{ id: 91, windowId: 2, url: "https://relay-site.example/item/900", title: "Relay Archive Item" }];
      }
    },
    scripting: {
      async executeScript() { return []; }
    },
    runtime: {
      async sendMessage(message) {
        if (message.type === "bridge_snapshot") return { connected: true, state, prefs: { minImageDimension: 200, autoCollapseOnSubmit: false }, unconfirmed: [] };
        if (message.type === "tab_sniff_state") return { media: [], observations: [] };
        if (message.type === "tab_badge_update") return { ok: true };
        if (message.type === "bridge_rpc") {
          rpcs.push(message.action);
          if (message.action.kind === "get_bridge_state") return { result: { type: "bridge_state", state } };
          if (message.action.kind === "check_catalog_dedup") {
            return { result: { type: "catalog_dedup", dedup: { target_node_id: message.action.target_node_id, provider: message.action.provider, existing_work_ids: ["relay:work:900"], existing_media_ids: [] } } };
          }
          if (message.action.kind === "submit_capture") {
            return { result: { type: "capture_submitted", target_node_id: message.action.target_node_id, command_id: "cmd-direct", capture_id: message.action.capture.capture_id } };
          }
          if (message.action.kind === "external_operation") {
            const op = message.action.operation;
            if (op.op === "list") {
              return { result: { type: "external_operations", operations: [] } };
            }
            if (op.op === "select") {
              return { result: { type: "external_operation", result: { target_node_id: message.action.target_node_id, provider: message.action.provider, operation_id: op.operation_id, command_id: op.command_id, revision: 1, state: "selected" } } };
            }
            if (op.op === "quote") {
              return {
                result: {
                  type: "external_operation",
                  result: {
                    target_node_id: message.action.target_node_id,
                    provider: message.action.provider,
                    operation_id: op.operation_id,
                    command_id: op.command_id,
                    revision: 2,
                    state: "quoted",
                    quote
                  }
                }
              };
            }
            if (op.op === "confirm") {
              assert.equal(op.accept_exact_request, true);
              return {
                result: {
                  type: "external_operation",
                  result: {
                    target_node_id: message.action.target_node_id,
                    provider: message.action.provider,
                    operation_id: op.operation_id,
                    command_id: op.command_id,
                    revision: 3,
                    state: "quoted",
                    quote,
                    confirmation_id: op.command_id
                  }
                }
              };
            }
            if (op.op === "dispatch") {
              return {
                result: {
                  type: "external_operation",
                  result: {
                    target_node_id: message.action.target_node_id,
                    provider: message.action.provider,
                    operation_id: op.operation_id,
                    command_id: op.command_id,
                    revision: 4,
                    state: "accepted",
                    quote
                  }
                }
              };
            }
            if (op.op === "inspect") {
              return { result: { type: "external_operation", result: {
                target_node_id: message.action.target_node_id, provider: message.action.provider,
                operation_id: op.operation_id, command_id: op.command_id, revision: 5,
                state: "accepted", quote, ready_digest: "c".repeat(64)
              } } };
            }
            if (op.op === "publish") {
              return {
                result: {
                  type: "external_operation",
                  result: {
                    target_node_id: message.action.target_node_id,
                    provider: message.action.provider,
                    operation_id: op.operation_id,
                    command_id: op.command_id,
                    revision: 6,
                    state: "accepted",
                    quote,
                    published_file_id: "file-900",
                    job_command_id: "job-pub-900"
                  }
                }
              };
            }
          }
        }
        return {};
      }
    }
  };

  const controller = initUnifiedUi({ doc, api: fakeApi, win: { location: { search: "" } } });
  await controller.ready;

  // Work-level `✓ 已在库` badge is visible on the work summary bar!
  assert.equal(elements.get("capture-work-dedup-badge").hidden, false);
  assert.equal(elements.get("capture-work-dedup-badge").textContent, "✓ 已在库");

  // Relay Card is visible and prioritizes unexpired reusable link FIRST!
  assert.equal(elements.get("relay-card").hidden, false);
  const reusableSection = elements.get("relay-reusable-section");
  const linkBtns = reusableSection.findAll((el) => el.tagName === "BUTTON");
  assert.equal(linkBtns.length, 2);
  assert.equal(linkBtns[0].dataset.relayLinkId, "valid-link");
  assert.equal(linkBtns[0].textContent, "复用未过期直链导入");
  assert.equal(linkBtns[1].disabled, true);

  // Clicking reusable link dispatches `submit_capture` directly with only read-only initial `list` rehydration!
  await linkBtns[0].emit("click");
  assert.equal(rpcs.filter((r) => r.kind === "submit_capture").length, 1);
  assert.equal(rpcs.find((r) => r.kind === "submit_capture").route_mode, "direct");
  assert.deepEqual(
    rpcs.filter((r) => r.kind === "external_operation").map((r) => r.operation.op),
    ["list"]
  );

  // Step 1: Click "获取报价 (Quote)" -> ONLY Select + Quote called; NEVER auto-confirms!
  const reqSection = elements.get("relay-requests-section");
  const quoteBtn = reqSection.findAll((el) => el.dataset.relayQuoteReqId === "req-1")[0];
  assert.ok(quoteBtn);
  await quoteBtn.emit("click");
  const extOpsAfterQuote = rpcs.filter((r) => r.kind === "external_operation").map((r) => r.operation.op);
  assert.deepEqual(extOpsAfterQuote, ["list", "select", "quote"]);
  const selected = rpcs.find((r) => r.operation?.op === "select").operation;
  assert.equal(selected.route_mode, "pool:default");
  for (const [key, value] of Object.entries(relayFormats)) assert.equal(selected[key], value);
  assert.equal("format_name" in selected, false);
  assert.equal("format_version" in selected, false);
  const quoteBoxes = reqSection.findAll((el) => el.className === "relay-quote-box");
  assert.equal(quoteBoxes.length, 1);
  assert.ok(new TextEncoder().encode(quote.display_name).length > 256);
  assert.ok(quoteBoxes[0].textContent.includes(quote.display_name));
  assert.ok(quoteBoxes[0].textContent.includes("50 MB"));
  assert.ok(quoteBoxes[0].textContent.includes("1.0x"));

  // Step 2: Explicit click on "确认并派发 (Confirm & Dispatch)" -> calls confirm -> dispatch -> inspect -> publish!
  const confirmBtn = reqSection.findAll((el) => el.dataset.relayConfirmReqId === "req-1")[0];
  assert.ok(confirmBtn);
  assert.equal(confirmBtn.disabled, false);
  assert.ok(confirmBtn.dataset.operationId);
  await confirmBtn.emit("click");
  const extOpsAfterConfirm = rpcs.filter((r) => r.kind === "external_operation").map((r) => r.operation.op);
  assert.deepEqual(extOpsAfterConfirm, ["list", "select", "quote", "confirm", "dispatch", "inspect", "publish"]);
  const publication = rpcs.find((r) => r.operation?.op === "publish").operation;
  assert.equal(publication.operation_id, confirmBtn.dataset.operationId);
  // The next four-byte character cannot fit in the two remaining bytes.
  assert.equal(publication.name, "图📁".repeat(33) + "图.zip");
  assert.equal(new TextEncoder().encode(publication.name).length, 238);
  assert.equal(publication.expected_revision, 5);
  assert.equal(publication.ready_digest, "c".repeat(64));
  assert.equal(controller.getState().relayRequestStates["req-1"].phase, "published");
  assert.equal(controller.getState().relayRequestStates["req-1"].publishedFileId, "file-900");
  assert.equal(elements.get("relay-feedback").textContent, "已发布文件（Item ID file-900）。");
  assert.ok(reqSection.findAll((el) => el.textContent === "已发布文件 Item ID: file-900").length);

  for (const code of ["node_offline", "host_unavailable", "channel_closed"]) {
    await t.test(`Quote ${code} recovers the committed revision via Get and waits for consent`, async () => {
      const popup = await createDomFromPopupHtml();
      const operations = [];
      let committed;
      let offline = code === "host_unavailable";
      const api = {
        ...fakeApi,
        runtime: {
          async sendMessage(message) {
            const op = message.action?.operation;
            if (op) operations.push(op);
            if (op?.op === "quote") {
              committed = await fakeApi.runtime.sendMessage(message);
              if (code === "channel_closed") throw new Error("Quote reply lost");
              return { result: { type: "error", code } };
            }
            if (op?.op === "get") {
              if (offline) return { result: { type: "error", code } };
              return committed;
            }
            return fakeApi.runtime.sendMessage(message);
          }
        }
      };
      const ui = initUnifiedUi({ doc: popup.doc, api, win: { location: { search: "" } } });
      await ui.ready;
      const requests = popup.elements.get("relay-requests-section");
      await requests.findAll((el) => el.dataset.relayQuoteReqId === "req-1")[0].emit("click");
      const id = operations.find((op) => op.op === "select").operation_id;
      assert.deepEqual(operations.map((op) => op.op), ["list", "select", "quote", "get"]);
      assert.deepEqual(operations.at(-1), { op: "get", operation_id: id });
      if (offline) {
        assert.equal(ui.getState().relayRequestStates["req-1"].phase, "unconfirmed");
        assert.equal(requests.findAll((el) => el.dataset.relayRequoteReqId || el.dataset.relayQuoteReqId
          || el.dataset.relayDispatchReqId || el.dataset.relayConfirmReqId).length, 0);
        offline = false;
        await requests.findAll((el) => el.dataset.relayReconcileReqId === "req-1")[0].emit("click");
        assert.deepEqual(operations.map((op) => op.op), ["list", "select", "quote", "get", "get"]);
        assert.deepEqual(operations.at(-1), { op: "get", operation_id: id });
      }
      const recovered = ui.getState().relayRequestStates["req-1"];
      assert.equal(recovered.phase, "quoted");
      assert.equal(recovered.operationId, id);
      assert.equal(recovered.revision, 2);
      assert.equal(recovered.quote.quote_digest, quote.quote_digest);
      assert.equal(requests.findAll((el) => el.dataset.relayConfirmReqId === "req-1")[0].disabled, false);
    });
  }
});

test("On-demand deepSearch never auto-runs, inline HLS probe populates variants/size, and dedup updates across node changes", async (t) => {
  t.after(() => resetSiteAdapters());
  resetSiteAdapters();

  const { elements, doc } = await createDomFromPopupHtml();
  const state = sampleBridgeState();
  let deepCollectCalls = 0;
  let hlsProbeCalls = 0;
  let dedupCalls = [];

  const fakeApi = {
    tabs: {
      async query() {
        return [{ id: 99, windowId: 4, url: "https://media.example/watch/1", title: "Stream Page" }];
      }
    },
    scripting: {
      async executeScript({ func }) {
        if (func.name === "extractGenericPageSnapshot") {
          return [{
            documentId: "doc-stream-1",
            result: {
              url: "https://media.example/watch/1",
              title: "Stream Page",
              user_agent: "TroveUA/1",
              page_metadata: { title: "Stream Page" },
              items: [{
                id: "dom-1",
                url: "https://cdn.media.example/cover.jpg",
                previewUrl: "https://cdn.media.example/cover.jpg",
                displayName: "cover.jpg",
                kind: "image",
                mimeType: "image/jpeg",
                width: 1200,
                height: 800,
                sourceKind: "dom",
                sourceKey: "media-cover"
              }]
            }
          }];
        }
        if (func.name === "collectDeepSearchSources") {
          deepCollectCalls += 1;
          return [{
            result: {
              pageUrl: "https://media.example/watch/1",
              sources: [
                '{"hls":"https://cdn.media.example/video/master.m3u8","mp4":"https://cdn.media.example/video/direct.mp4"}'
              ]
            }
          }];
        }
        return [];
      }
    },
    runtime: {
      async sendMessage(message) {
        if (message.type === "bridge_snapshot") return { connected: true, state, prefs: { minImageDimension: 200, autoCollapseOnSubmit: false }, unconfirmed: [] };
        if (message.type === "tab_sniff_state") return { media: [], observations: [] };
        if (message.type === "tab_badge_update") return { ok: true };
        if (message.type === "probe_hls_playlist") {
          hlsProbeCalls += 1;
          return {
            ok: true,
            playlist: {
              type: "master",
              variants: [
                { id: "hls-v1", label: "720p · 2.0Mbps", url: "https://cdn.media.example/video/720p.m3u8", width: 1280, height: 720, bitrate_bps: 2_000_000, kind: "video", format: "application/vnd.apple.mpegurl" },
                { id: "hls-v2", label: "1080p · 5.0Mbps", url: "https://cdn.media.example/video/1080p.m3u8", width: 1920, height: 1080, bitrate_bps: 5_000_000, kind: "video", format: "application/vnd.apple.mpegurl" }
              ],
              totalDurationSec: 40,
              durationMs: 40_000,
              segmentCount: 8,
              bandwidthBps: 5_000_000,
              estimatedSizeBytes: Math.round((40 * 5_000_000) / 8)
            }
          };
        }
        if (message.type === "bridge_rpc") {
          if (message.action.kind === "get_bridge_state") return { result: { type: "bridge_state", state } };
          if (message.action.kind === "check_catalog_dedup") {
            dedupCalls.push(message.action.target_node_id);
            const existingMedia = message.action.target_node_id === "mac-local" ? ["media-cover"] : [];
            return {
              result: {
                type: "catalog_dedup",
                dedup: { target_node_id: message.action.target_node_id, provider: message.action.provider, existing_work_ids: [], existing_media_ids: existingMedia }
              }
            };
          }
          if (message.action.kind === "set_target_preferences") {
            return { result: { type: "preferences", preferences: { ...state.preferences, capture_target_node_id: message.action.capture_target_node_id } } };
          }
        }
        return {};
      }
    }
  };

  const controller = initUnifiedUi({ doc, api: fakeApi, win: { location: { search: "" } } });
  await controller.ready;

  // 1) Deep search MUST NOT auto-run on initial scan!
  assert.equal(deepCollectCalls, 0);
  assert.equal(controller.getState().currentItems.length, 1);
  // Cover is in mac-local catalog -> auto-deselected!
  assert.deepEqual(controller.getState().selectedIds, []);
  assert.equal(elements.get("capture-selection-summary").textContent, "已选 0 / 总计 1 · 1 项已在库");

  // 2) Switching target node to nas-remote-1 re-runs dedup and restores non-duplicate item selection!
  elements.get("ui-capture-node").value = "nas-remote-1";
  await elements.get("ui-capture-node").emit("change");
  assert.deepEqual(dedupCalls, ["mac-local", "nas-remote-1"]);
  assert.deepEqual(controller.getState().selectedIds, ["dom-1"]);
  assert.equal(elements.get("capture-selection-summary").textContent, "已选 1 / 总计 1");

  // 3) Clicking explicit "深度搜索" runs collectDeepSearchSources, merges .m3u8 + .mp4, and refreshes dedup!
  await elements.get("ui-deep-search").emit("click");
  assert.equal(deepCollectCalls, 1);
  assert.equal(controller.getState().currentItems.length, 3);
  assert.equal(dedupCalls.length, 3);

  // 4) Expanding the .m3u8 item triggers inline HLS probe -> populates variants as quality pills & estimated size!
  const listEl = elements.get("capture-items-list");
  const hlsIdx = controller.getState().currentItems.findIndex((i) => i.sourceKind === "hls_manifest");
  assert.ok(hlsIdx >= 0);
  const expandBtns = listEl.findAll((el) => el.className === "expand-btn");
  await expandBtns[hlsIdx].emit("click");
  await new Promise((r) => setTimeout(r, 10));
  assert.equal(hlsProbeCalls, 1);
  const hlsItem = controller.getState().currentItems[hlsIdx];
  assert.equal(hlsItem.qualities.length, 3);
  assert.equal(hlsItem.selected_quality_id, "hls-master");
  assert.equal(hlsItem.url, "https://cdn.media.example/video/master.m3u8");
  assert.equal(hlsItem.segmentCount, 8);
  assert.equal(hlsItem.estimatedSizeBytes, Math.round((40 * 5_000_000) / 8));
  const hlsPills = listEl.findAll((el) => el.tagName === "BUTTON" && el.className.includes("quality-pill") && el.dataset.itemId === hlsItem.id);
  assert.equal(hlsPills.length, 3);
  assert.equal(hlsPills[0].textContent, "自动 (主清单)");
  // Clicking an explicit child variant pill opts into that child playlist URL.
  await hlsPills[2].emit("click", { stopPropagation() {} });
  assert.equal(hlsItem.selected_quality_id, "hls-v2");
  assert.equal(hlsItem.url, "https://cdn.media.example/video/1080p.m3u8");
});

test("Relay paid safety: incomplete preview disables Confirm (#6), uncertain dispatch reconciles and updates quote (#8,#9), confirmed quote resumes directly at Dispatch (#10), popup reopen recovers via list (#11), need_confirm requotes same operation_id (#12), accepted stays inspectable & requires publication proof (#13,#14)", async (t) => {
  t.after(() => resetSiteAdapters());
  resetSiteAdapters();

  const futureMs = Date.now() + 30 * 60_000;
  registerSiteAdapter({
    id: "relay-safe-site",
    provider: "trove.relay-provider",
    matchesUrl: (url) => url.hostname === "relay-safe.example",
    extractCapture() {
      return {
        provider: "relay-provider",
        viewKind: "work_detail",
        routeModeLabel: "中转页面",
        work_external_id: "relay:work:501",
        page_metadata: { title: "Relay Safety Test" },
        items: [],
        relay: {
          provider: "trove.relay-provider",
          label: "外部中转安全测试",
          requests: [
            {
              id: "req-safe",
              label: "Archive Safe",
              target: "relay:archive:501",
              origin_provider: "trove.publisher",
              origin_source_target: "publisher:post:501",
              action_kind: "relay_download",
              ...relayFormats,
              selection_json: '{"raw":true}'
            }
          ]
        }
      };
    }
  });

  const state = sampleBridgeState();
  const rpcs = [];
  let persistedOps = [];
  let quoteMode = "incomplete"; // "incomplete" | "complete_v1" | "complete_v2"
  let dispatchMode = "need_confirm"; // "need_confirm" | "uncertain" | "accepted_pending"
  let inspectReady = false;
  let inspectFailure = null;
  let getOverride = null;

  const makeApi = (initialUnconfirmed = []) => ({
    tabs: {
      async query() {
        return [{ id: 101, windowId: 5, url: "https://relay-safe.example/item/501", title: "Relay Safety Test" }];
      }
    },
    scripting: { async executeScript() { return []; } },
    runtime: {
      async sendMessage(message) {
        if (message.type === "bridge_snapshot") {
          return { connected: true, state, prefs: { minImageDimension: 200, autoCollapseOnSubmit: false }, unconfirmed: initialUnconfirmed };
        }
        if (message.type === "tab_sniff_state") return { media: [], observations: [] };
        if (message.type === "tab_badge_update") return { ok: true };
        if (message.type === "bridge_rpc") {
          rpcs.push(message.action);
          if (message.action.kind === "get_bridge_state") return { result: { type: "bridge_state", state } };
          if (message.action.kind === "check_catalog_dedup") {
            return { result: { type: "catalog_dedup", dedup: { target_node_id: message.action.target_node_id, provider: message.action.provider, existing_work_ids: [], existing_media_ids: [] } } };
          }
          if (message.action.kind === "external_operation") {
            const op = message.action.operation;
            if (op.op === "list") {
              assert.equal(op.origin_provider, "trove.publisher");
              assert.equal(op.origin_source_target, "publisher:post:501");
              return { result: { type: "external_operations", operations: persistedOps } };
            }
            if (op.op === "select") {
              const rec = {
                target_node_id: message.action.target_node_id,
                provider: message.action.provider,
                operation_id: op.operation_id,
                command_id: op.command_id,
                revision: 1,
                state: "selected",
                target: op.target
              };
              persistedOps = [rec];
              return { result: { type: "external_operation", result: rec } };
            }
            if (op.op === "quote") {
              const quote = quoteMode === "incomplete"
                ? { quote_id: "q-inc", preview_complete: false }
                : quoteMode === "complete_v1"
                  ? { quote_id: "q-v1", quote_digest: "1".repeat(64), confirmation_digest: "2".repeat(64), display_name: "safe.zip", size_label: "1", rate: "1", cost: "10", unit: "MB", expires_at_ms: futureMs, preview_complete: true }
                  : { quote_id: "q-v2", quote_digest: "3".repeat(64), confirmation_digest: "4".repeat(64), display_name: "safe.zip",
                    size_label: "10.00000000000000000001", rate: "1.00", cost: "0.123456789012345678900",
                    fields: [{ label: "additional_confirmation", value: "true" }], expires_at_ms: futureMs, preview_complete: true };
              const rec = {
                target_node_id: message.action.target_node_id,
                provider: message.action.provider,
                operation_id: op.operation_id,
                command_id: op.command_id,
                revision: op.expected_revision + 1,
                state: "quoted",
                target: "relay:archive:501",
                quote
              };
              persistedOps = [rec];
              return { result: { type: "external_operation", result: rec } };
            }
            if (op.op === "confirm") {
              const rec = {
                ...persistedOps[0],
                revision: op.expected_revision + 1,
                state: "quoted",
                confirmation_id: op.command_id
              };
              persistedOps = [rec];
              return { result: { type: "external_operation", result: rec } };
            }
            if (op.op === "dispatch") {
              if (dispatchMode === "uncertain") {
                return {
                  request_id: "req-uncertain-dispatch",
                  result: {
                    type: "external_operation_uncertain",
                    target_node_id: message.action.target_node_id,
                    provider: message.action.provider,
                    operation_id: op.operation_id,
                    command_id: op.command_id,
                    external_op: "dispatch",
                    code: "unconfirmed"
                  }
                };
              }
              if (dispatchMode === "need_confirm") {
                const rec = {
                  ...persistedOps[0],
                  revision: op.expected_revision + 1,
                  state: "need_confirm",
                  confirmation_id: null,
                  error_message: "price changed upstream"
                };
                persistedOps = [rec];
                return { result: { type: "external_operation", result: rec } };
              }
              const rec = {
                ...persistedOps[0],
                revision: op.expected_revision + 1,
                state: "accepted",
                ready_digest: null
              };
              persistedOps = [rec];
              return { result: { type: "external_operation", result: rec } };
            }
            if (op.op === "get") {
              const rec = getOverride ?? persistedOps[0];
              persistedOps = [rec];
              return { result: { type: "external_operation", result: rec } };
            }
            if (op.op === "inspect") {
              const rec = {
                ...persistedOps[0],
                revision: op.expected_revision + 1,
                state: "accepted",
                error_message: inspectFailure,
                ready_digest: inspectReady ? "d".repeat(64) : null
              };
              persistedOps = [rec];
              return { result: { type: "external_operation", result: rec } };
            }
            if (op.op === "publish") {
              const rec = {
                ...persistedOps[0],
                revision: op.expected_revision + 1,
                state: "accepted",
                published_file_id: null,
                job_command_id: op.command_id
              };
              persistedOps = [rec];
              return { request_id: "publish-timeout", result: {
                type: "external_operation_uncertain", code: "unconfirmed", external_op: "publish",
                target_node_id: rec.target_node_id, provider: rec.provider,
                operation_id: op.operation_id, command_id: op.command_id
              } };
            }
          }
        }
        return {};
      }
    }
  });

  // 1) #6: Incomplete preview disables Confirm & blocks confirm RPC!
  const dom1 = await createDomFromPopupHtml();
  const c1 = initUnifiedUi({ doc: dom1.doc, api: makeApi(), win: { location: { search: "" } } });
  await c1.ready;
  const reqSec1 = dom1.elements.get("relay-requests-section");
  await reqSec1.findAll((el) => el.dataset.relayQuoteReqId === "req-safe")[0].emit("click");
  const disabledConfirm = reqSec1.findAll((el) => el.dataset.relayConfirmReqId === "req-safe")[0];
  assert.equal(disabledConfirm.disabled, true);
  await disabledConfirm.emit("click");
  assert.equal(rpcs.filter((r) => r.operation?.op === "confirm").length, 0);
  const originalOpId = c1.getState().relayRequestStates["req-safe"].operationId;

  // 2) #9: Reconcile replaces quote & flags quoteChangedOnReconcile when quote changes!
  quoteMode = "complete_v1";
  // Simulate uncertain state followed by Get returning an updated quote v2 (digest changed, no confirmation_id).
  getOverride = {
    target_node_id: "mac-local",
    provider: "trove.relay-provider",
    operation_id: originalOpId,
    command_id: "cmd-q-v2",
    revision: 3,
    state: "quoted",
    confirmation_id: null,
    quote: {
      quote_id: "q-v2",
      quote_digest: "3".repeat(64),
      confirmation_digest: "4".repeat(64),
      display_name: "safe.zip",
      size_label: "1",
      rate: "1",
      cost: "20",
      unit: "MB",
      expires_at_ms: futureMs,
      preview_complete: true
    }
  };
  // Reopen popup (#11) while persistedOps has the active operation + unconfirmed op -> recovers in `unconfirmed`!
  const dom2 = await createDomFromPopupHtml();
  const c2 = initUnifiedUi({
    doc: dom2.doc,
    api: makeApi([{
      request_id: "unconf-1",
      action_kind: "external_operation",
      external_op: "confirm",
      provider: "trove.relay-provider",
      operation_id: originalOpId,
      target_node_id: "mac-local"
    }]),
    win: { location: { search: "" } }
  });
  await c2.ready;
  assert.equal(c2.getState().relayRequestStates["req-safe"].phase, "unconfirmed");
  const reqSec2 = dom2.elements.get("relay-requests-section");
  await reqSec2.findAll((el) => el.dataset.relayReconcileReqId === "req-safe")[0].emit("click");
  const afterRec = c2.getState().relayRequestStates["req-safe"];
  assert.equal(afterRec.phase, "quoted");
  assert.equal(afterRec.quote.cost, "20");
  assert.equal(afterRec.quoteChangedOnReconcile, true);
  assert.equal(afterRec.revision, 3);
  getOverride = null;

  // 3) #12: Confirm + Dispatch returns `need_confirm` -> enters `needs_requote`, Re-Quote invokes ONLY `quote` on ORIGINAL `operation_id`!
  dispatchMode = "need_confirm";
  await reqSec2.findAll((el) => el.dataset.relayConfirmReqId === "req-safe")[0].emit("click");
  assert.equal(c2.getState().relayRequestStates["req-safe"].phase, "needs_requote");
  assert.equal(c2.getState().relayRequestStates["req-safe"].operationId, originalOpId);

  const selectCountBefore = rpcs.filter((r) => r.operation?.op === "select").length;
  quoteMode = "complete_v2";
  await reqSec2.findAll((el) => el.dataset.relayRequoteReqId === "req-safe")[0].emit("click");
  assert.equal(rpcs.filter((r) => r.operation?.op === "select").length, selectCountBefore);
  assert.equal(c2.getState().relayRequestStates["req-safe"].operationId, originalOpId);
  assert.equal(c2.getState().relayRequestStates["req-safe"].phase, "quoted");

  const terms = reqSec2.findAll((el) => el.className === "relay-quote-box")[0].textContent.split("\n");
  assert.deepEqual(terms.slice(0, 5), ["上游要求追加确认，请重新核对费用", "文件: safe.zip", "大小: 10.00000000000000000001",
    "消耗: 0.123456789012345678900", "倍率: 1.00"]);

  // 4) #8 & #10: Uncertain Dispatch transitions to `unconfirmed`; Get returns `quoted` with existing `confirmation_id` -> UI enters `confirmed` and resumes directly at `dispatch` WITHOUT re-confirming!
  dispatchMode = "uncertain";
  const confirmCountBefore = rpcs.filter((r) => r.operation?.op === "confirm").length;
  await reqSec2.findAll((el) => el.dataset.relayConfirmReqId === "req-safe")[0].emit("click");
  assert.equal(c2.getState().relayRequestStates["req-safe"].phase, "unconfirmed");
  assert.equal(rpcs.filter((r) => r.operation?.op === "confirm").length, confirmCountBefore + 1);
  const existingConfId = persistedOps[0].confirmation_id;
  assert.ok(existingConfId);

  // Reconcile via Get -> sees `state: "quoted"` + `confirmation_id` -> transitions to `confirmed`!
  await reqSec2.findAll((el) => el.dataset.relayReconcileReqId === "req-safe")[0].emit("click");
  assert.equal(c2.getState().relayRequestStates["req-safe"].phase, "confirmed");
  const dispatchResumeBtn = reqSec2.findAll((el) => el.dataset.relayDispatchReqId === "req-safe")[0];
  assert.ok(dispatchResumeBtn);
  assert.equal(dispatchResumeBtn.dataset.confirmationId, existingConfId);

  // 5) #13 & #14: Resumed Dispatch returns `accepted` (not yet ready) -> NEVER calls Confirm again, stays `accepted` with Inspect button; Inspect ready -> Publish without `published_file_id` does NOT report `published`; Publish WITH `published_file_id` reports `published`!
  dispatchMode = "accepted_pending";
  inspectReady = false;
  await dispatchResumeBtn.emit("click");
  assert.equal(rpcs.filter((r) => r.operation?.op === "confirm").length, confirmCountBefore + 1);
  assert.equal(c2.getState().relayRequestStates["req-safe"].phase, "accepted");
  assert.equal(reqSec2.findAll((el) => el.dataset.relayInspectReqId === "req-safe").length, 1);
  assert.equal(reqSec2.findAll((el) => el.dataset.relayPublishReqId === "req-safe").length, 0);

  const pending = persistedOps[0];
  inspectFailure = "inspection_rejected";
  await reqSec2.findAll((el) => el.dataset.relayInspectReqId === "req-safe")[0].emit("click");
  assert.equal(c2.getState().relayRequestStates["req-safe"].phase, "failed");
  assert.match(dom2.elements.get("relay-feedback").textContent, /失败/);
  assert.equal(reqSec2.findAll((el) => el.dataset.relayQuoteReqId || el.dataset.relayPublishReqId).length, 0);
  inspectFailure = null;
  getOverride = { ...pending, revision: persistedOps[0].revision + 1 };
  await reqSec2.findAll((el) => el.dataset.relayReconcileReqId === "req-safe")[0].emit("click");
  getOverride = null;
  inspectReady = true;
  await reqSec2.findAll((el) => el.dataset.relayInspectReqId === "req-safe")[0].emit("click");
  assert.equal(c2.getState().relayRequestStates["req-safe"].phase, "accepted");
  const pubBtn = reqSec2.findAll((el) => el.dataset.relayPublishReqId === "req-safe")[0];
  assert.ok(pubBtn);

  // The publication was committed before the reply was lost. Get must be read-only.
  const start = rpcs.length;
  await pubBtn.emit("click");
  assert.equal(c2.getState().relayRequestStates["req-safe"].phase, "unconfirmed");
  assert.match(dom2.elements.get("relay-feedback").textContent, /节点可能仍在执行/);
  assert.equal(reqSec2.findAll((el) => el.dataset.relayPublishReqId || el.dataset.relayQuoteReqId).length, 0);
  await reqSec2.findAll((el) => el.dataset.relayReconcileReqId === "req-safe")[0].emit("click");
  const publishing = c2.getState().relayRequestStates["req-safe"];
  assert.equal(publishing.phase, "publishing");
  assert.equal(publishing.publishedFileId, null);
  assert.equal(publishing.jobCommandId, rpcs[start].operation.command_id);
  assert.equal(rpcs[start].operation.name, "safe.zip");
  assert.equal(reqSec2.findAll((el) => el.dataset.relayPublishReqId || el.dataset.relayInspectReqId).length, 0);
  await pubBtn.emit("click"); // stale button cannot submit another job
  getOverride = { ...persistedOps[0], revision: publishing.revision + 1, published_file_id: "file-501-ok" };
  await reqSec2.findAll((el) => el.dataset.relayReconcileReqId === "req-safe")[0].emit("click");
  assert.equal(c2.getState().relayRequestStates["req-safe"].phase, "published");
  assert.equal(c2.getState().relayRequestStates["req-safe"].publishedFileId, "file-501-ok");
  assert.deepEqual(rpcs.slice(start).filter((r) => r.operation).map((r) => [r.operation.op, r.operation.operation_id]),
    [["publish", originalOpId], ["get", originalOpId], ["get", originalOpId]]);
});

test("Reusable link guard (#15,#16), adapter HLS read-only probe (#17), registered-only dedup & stale node guard (#19,#20), stale deepSearch discard & observedSnapshot split (#21,#22)", async (t) => {
  t.after(() => resetSiteAdapters());
  resetSiteAdapters();

  const futureMs = Date.now() + 600_000;
  registerSiteAdapter({
    id: "guard-site",
    provider: "trove.guard-site",
    matchesUrl: (url) => url.hostname === "guard-site.example",
    extractCapture() {
      return {
        provider: "guard-site",
        viewKind: "work_detail",
        routeModeLabel: "站点观测",
        work_external_id: "guard:work:7",
        page_metadata: { title: "Guard Work 7" },
        observedSnapshot: {
          schema: "work_snapshot_v1",
          work_id: "guard:work:7",
          canonical_url: "https://guard-site.example/work/7",
          author: { id: "u7", display_name: "Author 7" },
          title: "Guard Work 7",
          assets: [
            { asset_id: "asset-hls-1", kind: "video", url: "https://cdn.guard-site.example/master.m3u8" },
            { asset_id: "asset-img-2", kind: "image", url: "https://cdn.guard-site.example/img2.jpg" }
          ]
        },
        items: [
          {
            id: "asset-hls-1",
            url: "https://cdn.guard-site.example/master.m3u8",
            displayName: "Adapter HLS",
            kind: "video",
            sourceKind: "hls_manifest",
            sourceKey: "asset-hls-1",
            media_external_id: "asset-hls-1",
            qualities: [
              { id: "adapter-orig", label: "Adapter Original", url: "https://cdn.guard-site.example/master.m3u8", is_original: true, source_key: "asset-hls-1" }
            ]
          },
          {
            id: "asset-img-2",
            url: "https://cdn.guard-site.example/img2.jpg",
            displayName: "Registered Only Image",
            kind: "image",
            sourceKind: "direct_file",
            sourceKey: "asset-img-2",
            media_external_id: "asset-img-2"
          }
        ],
        relay: {
          provider: "trove.relay-provider",
          label: "Relay",
          reusable_links: [
            { id: "link-1", label: "Direct Zip", url: "https://cdn.relay.example/direct.zip", expires_at_ms: futureMs }
          ]
        }
      };
    }
  });

  const state = sampleBridgeState();
  const submittedCaptures = [];
  let reconcileCalls = 0;
  let resolveSlowDedup = null;
  let resolveSlowDeep = null;
  let activeTab = { id: 201, windowId: 6, url: "https://guard-site.example/work/7", title: "Guard Work 7" };
  let tabUpdatedListener = null;

  const { elements, doc } = await createDomFromPopupHtml();
  const fakeApi = {
    tabs: {
      async query() { return [activeTab]; },
      onUpdated: { addListener: (fn) => { tabUpdatedListener = fn; }, removeListener: () => {} }
    },
    scripting: {
      async executeScript({ func }) {
        if (func.name === "collectDeepSearchSources") {
          return await new Promise((resolve) => { resolveSlowDeep = resolve; });
        }
        if (func.name === "extractGenericPageSnapshot") {
          return [{ documentId: "doc-guard-7", result: { url: activeTab.url, items: [], page_metadata: {} } }];
        }
        return [{ documentId: "doc-guard-7", result: activeTab.url }];
      }
    },
    runtime: {
      async sendMessage(message) {
        if (message.type === "bridge_snapshot") {
          return {
            connected: true,
            state,
            prefs: { minImageDimension: 200, autoCollapseOnSubmit: false },
            // #16: start with an unconfirmed submit_capture op!
            unconfirmed: [{ request_id: "unconf-cap-1", action_kind: "submit_capture", capture_id: "cap-old" }]
          };
        }
        if (message.type === "bridge_reconcile_unconfirmed") {
          reconcileCalls += 1;
          return { ok: true, state, unconfirmed: [] };
        }
        if (message.type === "tab_sniff_state") return { media: [], observations: [] };
        if (message.type === "tab_badge_update") return { ok: true };
        if (message.type === "probe_hls_playlist") {
          return {
            ok: true,
            playlist: {
              type: "master",
              variants: [
                { id: "probed-720", label: "720p", url: "https://cdn.guard-site.example/720.m3u8", height: 720, bitrate_bps: 2_000_000 }
              ],
              totalDurationSec: 30,
              durationMs: 30_000,
              segmentCount: 6,
              estimatedSizeBytes: 7_500_000
            }
          };
        }
        if (message.type === "bridge_rpc") {
          if (message.action.kind === "get_bridge_state") return { result: { type: "bridge_state", state } };
          if (message.action.kind === "set_target_preferences") {
            return { result: { type: "preferences", preferences: { ...state.preferences, capture_target_node_id: message.action.capture_target_node_id } } };
          }
          if (message.action.kind === "check_catalog_dedup") {
            if (message.action.target_node_id === "mac-local") {
              // #19: work is registered-only (NOT confirmed published!), asset-img-2 is registered-only!
              return {
                result: {
                  type: "catalog_dedup",
                  dedup: {
                    target_node_id: "mac-local",
                    provider: message.action.provider,
                    existing_work_ids: [],
                    existing_media_ids: [],
                    registered_work_ids: ["guard:work:7"],
                    registered_media_ids: ["asset-img-2"]
                  }
                }
              };
            }
            // #20: slow nas-remote-1 dedup reply that resolves AFTER user switches back to mac-local!
            return await new Promise((resolve) => { resolveSlowDedup = resolve; });
          }
          if (message.action.kind === "submit_capture") {
            submittedCaptures.push(message.action.capture);
            return { result: { type: "capture_submitted", target_node_id: message.action.target_node_id, command_id: "cmd-ok", capture_id: message.action.capture.capture_id } };
          }
        }
        return {};
      }
    }
  };

  const controller = initUnifiedUi({ doc, api: fakeApi, win: { location: { search: "" } } });
  await controller.ready;

  // #19: Registered-only work & asset show `"已登记"` and are NOT auto-deselected!
  assert.equal(elements.get("capture-work-dedup-badge").textContent, "已登记");
  assert.deepEqual(controller.getState().selectedIds.sort(), ["asset-hls-1", "asset-img-2"]);

  // #16: Reusable link button respects unconfirmed submit_capture guard and reconciles instead of double-submitting!
  const linkBtn = elements.get("relay-reusable-section").findAll((el) => el.dataset.relayLinkId === "link-1")[0];
  assert.equal(linkBtn.textContent, "核对未确认提交");
  await linkBtn.emit("click");
  assert.equal(reconcileCalls, 1);
  assert.equal(submittedCaptures.length, 0);

  // #15: Inject a tampered capture on the link object and verify importReusableRelayLink fails closed without submitting!
  controller.getState().currentDescriptor.relay.reusable_links[0].capture = {
    version: 1,
    provider: "browser",
    expires_at_ms: futureMs,
    page: { url: "https://guard-site.example/work/7" },
    media: [{ url: "https://evil.example/wrong.zip" }]
  };
  await elements.get("relay-reusable-section").findAll((el) => el.dataset.relayLinkId === "link-1")[0].emit("click");
  assert.equal(submittedCaptures.length, 0);
  assert.ok(elements.get("relay-feedback").textContent.includes("media_url_mismatch"));

  // #17: Expanding adapter-backed `.m3u8` probes read-only WITHOUT overwriting adapter `qualities`, `url`, `sourceKey`, or `selected_quality_id`!
  const expandBtns = elements.get("capture-items-list").findAll((el) => el.className === "expand-btn");
  await expandBtns[0].emit("click");
  await new Promise((r) => setTimeout(r, 10));
  const adapterHls = controller.getState().currentItems[0];
  assert.equal(adapterHls.qualities.length, 1);
  assert.equal(adapterHls.qualities[0].id, "adapter-orig");
  assert.equal(adapterHls.selected_quality_id, "adapter-orig");
  assert.equal(adapterHls.sourceKey, "asset-hls-1");
  assert.equal(controller.getState().hlsProbeStates["asset-hls-1"].readOnly, true);

  // #20: Superseded dedup reply for nas-remote-1 is discarded after switching back to mac-local!
  elements.get("ui-capture-node").value = "nas-remote-1";
  const switchToNas = elements.get("ui-capture-node").emit("change");
  await new Promise((r) => setTimeout(r, 5));
  elements.get("ui-capture-node").value = "mac-local";
  await elements.get("ui-capture-node").emit("change");
  // Now resolve the stale nas-remote-1 dedup reply claiming asset-img-2 is in catalog!
  resolveSlowDedup({
    result: {
      type: "catalog_dedup",
      dedup: {
        target_node_id: "nas-remote-1",
        provider: "trove.guard-site",
        existing_work_ids: ["guard:work:7"],
        existing_media_ids: ["asset-img-2"]
      }
    }
  });
  await switchToNas;
  assert.deepEqual(controller.getState().dedupExistingWorkIds, []);
  assert.deepEqual(controller.getState().dedupExistingMediaIds, []);

  // #22: Deep Search items on an observedSnapshot page are split into a separate generic `browser` capture
  //      and NEVER mixed into `selected_asset_ids` of the observedSnapshot capture!
  const deepRun = controller.runDeepSearch();
  await new Promise((r) => setTimeout(r, 5));
  resolveSlowDeep([{
    documentId: "doc-guard-7",
    result: {
      pageUrl: "https://guard-site.example/work/7",
      sources: ['{"extra":"https://cdn.guard-site.example/extra-deep.mp4"}']
    }
  }]);
  await deepRun;
  assert.equal(controller.getState().currentItems.length, 3);
  await elements.get("ui-import-selected").emit("click");
  assert.equal(submittedCaptures.length, 2);
  // Capture 1: structured observedSnapshot with ONLY adapter assets (no `deep-*` ID!).
  assert.equal(submittedCaptures[0].provider, "guard-site");
  assert.equal(submittedCaptures[0].observed_snapshot.schema, "work_snapshot_v1");
  assert.deepEqual(submittedCaptures[0].selected_asset_ids.sort(), ["asset-hls-1", "asset-img-2"]);
  assert.ok(submittedCaptures[0].selected_asset_ids.every((id) => !id.startsWith("deep-")));
  // Capture 2: separate generic `browser` capture for the Deep Search item!
  assert.equal(submittedCaptures[1].provider, "browser");
  assert.equal(submittedCaptures[1].observed_snapshot, undefined);
  assert.equal(submittedCaptures[1].media.length, 1);
  assert.equal(submittedCaptures[1].media[0].url, "https://cdn.guard-site.example/extra-deep.mp4");

  // #21: Stale runDeepSearch result after tab navigation is discarded!
  const staleDeep = controller.runDeepSearch();
  await new Promise((r) => setTimeout(r, 5));
  activeTab = { id: 201, windowId: 6, url: "https://other-site.example/page/2", title: "Other Page" };
  tabUpdatedListener(201, { status: "loading", url: activeTab.url });
  await new Promise((r) => setTimeout(r, 10));
  resolveSlowDeep([{
    documentId: "doc-guard-7",
    result: {
      pageUrl: "https://guard-site.example/work/7",
      sources: ['{"stale":"https://cdn.guard-site.example/stale-leak.mp4"}']
    }
  }]);
  await staleDeep;
  assert.ok(!controller.getState().currentItems.some((i) => i.url.includes("stale-leak.mp4")));
});

test("generic browser partial selection preserves original 1-based page ordinals in selected_asset_ids", async (t) => {
  t.after(() => resetSiteAdapters());
  resetSiteAdapters();

  const { elements, doc } = await createDomFromPopupHtml();
  const state = sampleBridgeState();
  const submitted = [];
  const activeTab = { id: 301, windowId: 7, url: "https://gallery.example/post/99", title: "Three Item Gallery" };
  const fakeApi = {
    tabs: {
      async query() { return [activeTab]; },
      onActivated: { addListener() {}, removeListener() {} },
      onUpdated: { addListener() {}, removeListener() {} }
    },
    scripting: {
      async executeScript({ func }) {
        if (func.name === "extractGenericPageSnapshot") {
          return [{
            documentId: "doc-ord-99",
            result: {
              url: activeTab.url,
              title: activeTab.title,
              user_agent: "TroveUA/1",
              page_metadata: { title: activeTab.title, canonical_url: activeTab.url },
              items: [
                {
                  id: "dom-a",
                  url: "https://cdn.gallery.example/a.jpg",
                  previewUrl: "https://cdn.gallery.example/a.jpg",
                  displayName: "a.jpg",
                  kind: "image",
                  mimeType: "image/jpeg",
                  width: 900,
                  height: 700,
                  sourceKind: "dom",
                  sourceKey: null
                },
                {
                  id: "dom-b",
                  url: "https://cdn.gallery.example/b.jpg",
                  previewUrl: "https://cdn.gallery.example/b.jpg",
                  displayName: "b.jpg",
                  kind: "image",
                  mimeType: "image/jpeg",
                  width: 900,
                  height: 700,
                  sourceKind: "dom",
                  sourceKey: null
                },
                {
                  id: "dom-c",
                  url: "https://cdn.gallery.example/c.jpg",
                  previewUrl: "https://cdn.gallery.example/c.jpg",
                  displayName: "c.jpg",
                  kind: "image",
                  mimeType: "image/jpeg",
                  width: 900,
                  height: 700,
                  sourceKind: "dom",
                  sourceKey: null
                }
              ]
            }
          }];
        }
        return [{ documentId: "doc-ord-99", result: activeTab.url }];
      }
    },
    runtime: {
      onMessage: { addListener() {}, removeListener() {} },
      async sendMessage(message) {
        if (message.type === "bridge_snapshot") {
          return { connected: true, state, prefs: { minImageDimension: 200, autoCollapseOnSubmit: false }, unconfirmed: [] };
        }
        if (message.type === "tab_sniff_state") return { media: [], observations: [] };
        if (message.type === "tab_badge_update") return { ok: true };
        if (message.type === "bridge_rpc") {
          if (message.action.kind === "get_bridge_state") return { result: { type: "bridge_state", state } };
          if (message.action.kind === "submit_capture") {
            submitted.push(message.action.capture);
            return {
              result: {
                type: "capture_submitted",
                target_node_id: message.action.target_node_id,
                command_id: `cmd-ord-${submitted.length}`,
                capture_id: message.action.capture.capture_id
              }
            };
          }
        }
        return {};
      }
    }
  };

  const controller = initUnifiedUi({ doc, api: fakeApi, win: { location: { search: "" } } });
  await controller.ready;

  const listEl = elements.get("capture-items-list");
  const checkboxes = listEl.findAll((el) => el.tagName === "INPUT" && el.type === "checkbox");
  assert.equal(checkboxes.length, 3);

  // Uncheck middle item B -> selecting [A, C] preserves original ordinals #1 and #3 (NOT #2!).
  checkboxes[1].checked = false;
  await checkboxes[1].emit("change");
  await elements.get("ui-import-selected").emit("click");
  assert.equal(submitted.length, 1);
  assert.equal(submitted[0].provider, "browser");
  assert.deepEqual(
    submitted[0].media.map((m) => m.url),
    ["https://cdn.gallery.example/a.jpg", "https://cdn.gallery.example/c.jpg"]
  );
  assert.deepEqual(submitted[0].selected_asset_ids, ["#ordinal=1", "#ordinal=3"]);

  // Uncheck A too -> selecting only [C] preserves original ordinal #3.
  checkboxes[0].checked = false;
  await checkboxes[0].emit("change");
  await elements.get("ui-import-selected").emit("click");
  assert.equal(submitted.length, 2);
  assert.deepEqual(submitted[1].media.map((m) => m.url), ["https://cdn.gallery.example/c.jpg"]);
  assert.deepEqual(submitted[1].selected_asset_ids, ["#ordinal=3"]);
});

test("bridge distinguishes an absent native port, a disconnected host and a failed node RPC", async (t) => {
  t.after(() => resetSiteAdapters());
  resetSiteAdapters();

  // Case 1: Disconnected -> shows "桥接未连接" and sends `bridge_reconnect`.
  {
    const { elements, doc } = await createDomFromPopupHtml();
    let reconnectCalls = 0;
    const fakeApi = {
      tabs: { async query() { return [{ id: 1, windowId: 1, url: "https://gallery.example/a", title: "A" }]; } },
      scripting: { async executeScript() { return []; } },
      runtime: {
        async sendMessage(msg) {
          if (msg.type === "bridge_snapshot") {
            return { connected: false, connecting: false, state: { host_connected: false, nodes: [], preferences: {}, jobs: [] }, prefs: {} };
          }
          if (msg.type === "bridge_reconnect") {
            reconnectCalls += 1;
            return { ok: true, connected: false, connecting: false };
          }
          if (msg.type === "tab_sniff_state") return { media: [], observations: [] };
          return {};
        }
      }
    };
    const controller = initUnifiedUi({ doc, api: fakeApi, win: { location: { search: "" } } });
    await controller.ready;
    assert.equal(reconnectCalls, 1);
    assert.equal(elements.get("ui-capture-node").children[0].textContent, "桥接未连接");
  }

  // A connected native port alone cannot confirm host availability.
  {
    const { elements, doc } = await createDomFromPopupHtml();
    const fakeApi = {
      tabs: { async query() { return [{ id: 2, windowId: 1, url: "https://gallery.example/b", title: "B" }]; } },
      scripting: { async executeScript() { return []; } },
      runtime: {
        async sendMessage(msg) {
          if (msg.type === "bridge_snapshot") {
            return { connected: true, connecting: false, state: { host_connected: false, nodes: [], preferences: {}, jobs: [] }, prefs: {} };
          }
          if (msg.type === "bridge_rpc" && msg.action.kind === "get_bridge_state") {
            return { result: { type: "bridge_state", state: { host_connected: false, nodes: [], preferences: {}, jobs: [] } } };
          }
          if (msg.type === "tab_sniff_state") return { media: [], observations: [] };
          return {};
        }
      }
    };
    const controller = initUnifiedUi({ doc, api: fakeApi, win: { location: { search: "" } } });
    await controller.ready;
    assert.equal(elements.get("ui-capture-node").children[0].textContent, "本机服务未连接");
    assert.match(elements.get("nodes-list").children[0].textContent, /原生助手/);
    let failed = true;
    const state = { host_connected: true, nodes: [{node_id:"node", kind:"local", label:"Desk", online:true}], preferences:{}, jobs:[] };
    fakeApi.runtime.sendMessage = async (msg) => {
      if (msg.type === "bridge_snapshot") return {connected:true, state};
      if (msg.type === "bridge_rpc") return {result:failed ? {type:"error",code:"host_unavailable"} : {type:"bridge_state", state}};
      return {};
    };
    await controller.refreshBridgeState();
    assert.match(elements.get("ui-capture-node").children[0].textContent, /连接失败/);
    assert.equal(elements.get("nodes-error-dot").hidden, false);
    failed = false;
    await controller.refreshBridgeState();
    assert.equal(elements.get("ui-capture-node").value, "node");
    assert.equal(elements.get("nodes-error-dot").hidden, true);
  }
});

test("work-page author bar runs extractCapture first, deduplicates remote node selector, defaults collapsed with clickable candidate_tags, and expands on author pages", async (t) => {
  t.after(() => resetSiteAdapters());
  resetSiteAdapters();

  const callOrder = [];
  registerSiteAdapter({
    id: "gallery-author",
    provider: "trove.site-alpha",
    matchesUrl: (u) => u.hostname === "gallery.example",
    extractCapture({ url }) {
      callOrder.push("extractCapture");
      if (url.pathname.startsWith("/creator/")) {
        return {
          provider: "site-alpha",
          viewKind: "author_profile",
          routeModeLabel: "作者页",
          items: []
        };
      }
      return {
        provider: "site-alpha",
        viewKind: "work_detail",
        routeModeLabel: "作品页",
        workExternalId: "gallery:work:88",
        items: []
      };
    },
    resolveAuthor(url, context) {
      callOrder.push("resolveAuthor");
      assert.ok(context.descriptor, "descriptor must be passed to resolveAuthor after extractCapture");
      if (url.pathname.startsWith("/creator/")) {
        return {
          canonical_creator_id: "creator:12",
          display_name: "Author Twelve",
          handle: "author_12",
          supports_tags: true,
          prefill_tags: []
        };
      }
      return {
        canonical_creator_id: "creator:12",
        display_name: "Author Twelve",
        handle: "author_12",
        supports_tags: true,
        compactByDefault: true,
        candidate_tags: ["landscape", "night"]
      };
    }
  });

  // Work page with 1 remote node -> collapsed single-line strip + hidden redundant node select + clickable candidate_tags!
  const stateOneRemote = sampleBridgeState();
  const { elements, doc } = await createDomFromPopupHtml();
  let activeUrl = "https://gallery.example/work/88";
  const fakeApi = {
    tabs: { async query() { return [{ id: 10, windowId: 1, url: activeUrl, title: "Work 88" }]; } },
    scripting: { async executeScript() { return []; } },
    runtime: {
      async sendMessage(msg) {
        if (msg.type === "bridge_snapshot") return { connected: true, state: stateOneRemote, prefs: { minImageDimension: 200 } };
        if (msg.type === "tab_sniff_state") return { media: [], observations: [] };
        if (msg.type === "bridge_rpc") {
          if (msg.action.kind === "get_bridge_state") return { result: { type: "bridge_state", state: stateOneRemote } };
          if (msg.action.kind === "query_subscription") {
            return {
              result: {
                type: "subscription_status",
                eligibility: evaluateClientSubscriptionEligibility(stateOneRemote.nodes, msg.action.target_node_id, msg.action.provider),
                subscription: { status: "not_subscribed", include_tags: [] }
              }
            };
          }
        }
        return {};
      }
    }
  };

  const controller = initUnifiedUi({ doc, api: fakeApi, win: { location: { search: "" } } });
  await controller.ready;
  assert.deepEqual(callOrder.slice(0, 2), ["extractCapture", "resolveAuthor"]);
  assert.equal(controller.getState().authorBarExpanded, false);
  assert.equal(elements.get("author-sub-bar").hidden, false);
  assert.equal(elements.get("author-sub-body").hidden, true);
  assert.equal(elements.get("author-sub-toggle").textContent, "+ 订阅 ▾");
  // Single remote node hides the redundant selector field while keeping <select> value synced!
  assert.equal(elements.get("author-sub-node-field").hidden, true);
  assert.equal(elements.get("author-sub-node").value, "nas-remote-1");
  assert.equal(elements.get("author-sub-node-hint").hidden, false);

  // Clicking toggle expands author controls & exposes clickable candidate_tags chips.
  await elements.get("author-sub-toggle").emit("click");
  assert.equal(controller.getState().authorBarExpanded, true);
  assert.equal(elements.get("author-sub-body").hidden, false);
  const candBtns = elements.get("author-sub-candidate-tags").findAll((el) => el.dataset.candidateTag);
  assert.equal(candBtns.length, 2);
  await candBtns[0].emit("click");
  assert.deepEqual(controller.getState().authorTags, ["landscape"]);
  await elements.get("author-sub-candidate-tags").findAll((el) => el.dataset.candidateTag === "landscape")[0].emit("click");
  assert.deepEqual(controller.getState().authorTags, []);

  // Author profile page defaults expanded, and with 2 remote nodes shows `#author-sub-node-field`!
  stateOneRemote.nodes.push({
    ...stateOneRemote.nodes[1],
    node_id: "nas-remote-2",
    label: "Studio NAS"
  });
  activeUrl = "https://gallery.example/creator/12";
  await controller.scanCurrentPage();
  assert.equal(controller.getState().authorBarExpanded, true);
  assert.equal(elements.get("author-sub-body").hidden, false);
  assert.equal(elements.get("author-sub-node-field").hidden, false);
  assert.equal(elements.get("author-sub-node-hint").hidden, true);
});

test("List/Grid dual view with per-site persistence, Shift/Cmd multi-select, inline grid detail, and quick footer actions", async (t) => {
  t.after(() => resetSiteAdapters());
  resetSiteAdapters();

  const { elements, doc } = await createDomFromPopupHtml();
  const state = sampleBridgeState();
  const savedPrefs = { minImageDimension: 200, autoCollapseOnSubmit: false, viewModeBySite: {} };
  const activeTab = { id: 60, windowId: 2, url: "https://gallery.example/album/5", title: "Five Images" };

  const makeImages = () => Array.from({ length: 5 }, (_, i) => ({
    id: `img-${i + 1}`,
    url: `https://cdn.gallery.example/p${i + 1}.jpg`,
    previewUrl: `https://cdn.gallery.example/p${i + 1}.jpg`,
    displayName: `p00${i + 1}.jpg`,
    kind: "image",
    mimeType: "image/jpeg",
    width: 1200,
    height: 1600,
    sourceKind: "dom",
    sourceKey: `sk-${i + 1}`
  }));

  const fakeApi = {
    tabs: { async query() { return [activeTab]; } },
    scripting: {
      async executeScript({ func }) {
        if (func.name === "extractGenericPageSnapshot") {
          return [{
            documentId: "doc-grid-5",
            result: {
              url: activeTab.url,
              title: activeTab.title,
              user_agent: "TroveUA/1",
              page_metadata: { title: activeTab.title },
              items: makeImages()
            }
          }];
        }
        return [{ documentId: "doc-grid-5", result: activeTab.url }];
      }
    },
    runtime: {
      async sendMessage(msg) {
        if (msg.type === "bridge_snapshot") return { connected: true, state, prefs: structuredClone(savedPrefs) };
        if (msg.type === "ui_prefs_set") {
          if (msg.prefs?.viewModeBySite) {
            savedPrefs.viewModeBySite = { ...savedPrefs.viewModeBySite, ...msg.prefs.viewModeBySite };
          }
          return structuredClone(savedPrefs);
        }
        if (msg.type === "tab_sniff_state") return { media: [], observations: [] };
        if (msg.type === "bridge_rpc") {
          if (msg.action.kind === "get_bridge_state") return { result: { type: "bridge_state", state } };
          if (msg.action.kind === "check_catalog_dedup") {
            return {
              result: {
                type: "catalog_dedup",
                dedup: { target_node_id: msg.action.target_node_id, provider: msg.action.provider, existing_work_ids: [], existing_media_ids: ["sk-1"] }
              }
            };
          }
        }
        return {};
      }
    }
  };

  const controller = initUnifiedUi({ doc, api: fakeApi, win: { location: { search: "" } } });
  await controller.ready;

  // 1) >= 4 images defaults automatically to Grid view!
  assert.equal(controller.getState().currentViewMode, "grid");
  const listEl = elements.get("capture-items-list");
  assert.ok(listEl.className.includes("is-grid"));
  const tiles = listEl.findAll((el) => el.className.includes("media-tile"));
  assert.equal(tiles.length, 5);
  assert.equal(listEl.findAll((el) => el.tagName === "INPUT" && el.type === "checkbox").length, 0, "grid tiles use check badges, not raw checkboxes");

  // Dedup auto-deselected sk-1 (img-1), so `仅选未入库` button is visible!
  assert.deepEqual(controller.getState().selectedIds, ["img-2", "img-3", "img-4", "img-5"]);
  assert.equal(elements.get("ui-select-unarchived").hidden, false);

  // 2) Footer quick actions: 反选 -> selects ONLY img-1; then 仅选未入库 -> selects img-2..img-5!
  await elements.get("ui-invert-selection").emit("click");
  assert.deepEqual(controller.getState().selectedIds, ["img-1"]);
  await elements.get("ui-select-unarchived").emit("click");
  assert.deepEqual(controller.getState().selectedIds, ["img-2", "img-3", "img-4", "img-5"]);

  // 3) Shift + click contiguous range selection in Grid view!
  await elements.get("ui-toggle-all").emit("click"); // select all 5
  await elements.get("ui-toggle-all").emit("click"); // clear all -> 0 selected
  assert.deepEqual(controller.getState().selectedIds, []);
  const gridTiles = () => elements.get("capture-items-list").findAll((el) => el.className.includes("media-tile"));
  await gridTiles()[1].emit("click"); // anchor = 1 -> selects img-2
  await gridTiles()[3].emit("click", { shiftKey: true }); // Shift+click 3 -> selects img-2, img-3, img-4!
  assert.deepEqual(controller.getState().selectedIds, ["img-2", "img-3", "img-4"]);
  // Cmd/Ctrl + click toggles a single tile without clearing others.
  await gridTiles()[2].emit("click", { metaKey: true });
  assert.deepEqual(controller.getState().selectedIds, ["img-2", "img-4"]);

  // 4) Grid info button opens inline detail panel right below grid without breaking grid!
  const infoBtns = elements.get("capture-items-list").findAll((el) => el.className === "grid-info-btn");
  await infoBtns[0].emit("click", { stopPropagation() {} });
  assert.equal(listEl.children[1].id, "capture-grid-detail");
  assert.equal(controller.getState().gridDetailItemId, "img-1");

  // 5) Toggle to List view -> persists in `viewModeBySite["gallery.example"] = "list"` and Shift+click works in List view too!
  await elements.get("ui-view-list").emit("click");
  assert.equal(controller.getState().currentViewMode, "list");
  assert.equal(savedPrefs.viewModeBySite["gallery.example"], "list");
  assert.equal(listEl.children.some((item) => item.id === "capture-grid-detail"), false);

  // List view Shift+click range deselect on checkboxes.
  await elements.get("ui-toggle-all").emit("click"); // select all 5
  const listCheckboxes = () => elements.get("capture-items-list").findAll((el) => el.tagName === "INPUT" && el.type === "checkbox");
  listCheckboxes()[0].checked = false;
  await listCheckboxes()[0].emit("change"); // anchor = 0, unselected img-1
  listCheckboxes()[2].checked = false;
  await listCheckboxes()[2].emit("change", { shiftKey: true }); // Shift+uncheck 2 -> deselects 0, 1, 2!
  assert.deepEqual(controller.getState().selectedIds, ["img-4", "img-5"]);

  // Re-scanning honors persisted per-site override `"list"` even though there are 5 images!
  await controller.scanCurrentPage();
  assert.equal(controller.getState().currentViewMode, "list");
});

test("Cat Catch media experience: generic HLS selection & auto-probe cap (<= 6), sprite thumbnails, video poster & loadedmetadata backfill, MSE activeVideos enrichment, and SPA query on open", async (t) => {
  t.after(() => resetSiteAdapters());
  resetSiteAdapters();

  assert.equal(computeEstimatedSizeBytes({ durationMs: 60_000, bitrateBps: 4_000_000 }), 30_000_000);
  assert.equal(computeEstimatedSizeBytes({ sizeBytes: 1234, durationMs: 60_000, bitrateBps: 4_000_000 }), null);

  // Part A: Generic page with 7 HLS streams + 1 direct video + 1 sprite video + MSE activeVideos!
  const { elements, doc } = await createDomFromPopupHtml();
  const state = sampleBridgeState();
  const probedUrls = [];
  const submitted = [];
  const activeTab = { id: 77, windowId: 3, url: "https://video.example/watch/1", title: "Video Hub" };

  const fakeApi = {
    tabs: { async query() { return [activeTab]; } },
    scripting: {
      async executeScript({ func }) {
        if (func.name === "extractGenericPageSnapshot") {
          return [{
            documentId: "doc-vid-1",
            result: {
              url: activeTab.url,
              title: activeTab.title,
              user_agent: "TroveUA/1",
              page_metadata: { title: activeTab.title },
              activeVideos: [
                { posterUrl: "https://cdn.video.example/mse-poster.jpg", width: 1920, height: 1080, durationMs: 90_000, playing: true }
              ],
              items: [
                {
                  id: "direct-v1",
                  url: "https://cdn.video.example/clip.mp4",
                  previewUrl: "https://cdn.video.example/clip.mp4",
                  posterUrl: "https://cdn.video.example/clip-poster.jpg",
                  displayName: "clip.mp4",
                  kind: "video",
                  mimeType: "video/mp4",
                  bitrateBps: 2_000_000,
                  sourceKind: "direct_file"
                },
                {
                  id: "sprite-v2",
                  url: "https://cdn.video.example/clip2.mp4",
                  previewUrl: "https://cdn.video.example/clip2.mp4",
                  thumbnailSprite: { url: "https://cdn.video.example/sheet.jpg", x: 320, y: 180, width: 160, height: 90 },
                  displayName: "clip2.mp4",
                  kind: "video",
                  mimeType: "video/mp4",
                  sourceKind: "direct_file"
                }
              ]
            }
          }];
        }
        return [{ documentId: "doc-vid-1", result: activeTab.url }];
      }
    },
    runtime: {
      async sendMessage(msg) {
        if (msg.type === "bridge_snapshot") return { connected: true, state, prefs: { minImageDimension: 200 } };
        if (msg.type === "tab_sniff_state") {
          return {
            media: Array.from({ length: 7 }, (_, i) => ({
              id: `hls-${i + 1}`,
              url: `https://cdn.video.example/stream-${i + 1}/master.m3u8`,
              displayName: `stream-${i + 1}.m3u8`,
              kind: "video",
              mimeType: "application/vnd.apple.mpegurl",
              sourceKind: "hls_manifest"
            })),
            observations: []
          };
        }
        if (msg.type === "probe_hls_playlist") {
          probedUrls.push(msg.url);
          return {
            ok: true,
            playlist: {
              type: "master",
              variants: [
                { id: "v1080", label: "1080p", url: msg.url.replace("master.m3u8", "1080p.m3u8"), width: 1920, height: 1080, bitrate_bps: 4_000_000 }
              ],
              totalDurationSec: 30,
              durationMs: 30_000,
              segmentCount: 5,
              bandwidthBps: 4_000_000,
              estimatedSizeBytes: 15_000_000
            }
          };
        }
        if (msg.type === "bridge_rpc") {
          if (msg.action.kind === "get_bridge_state") return { result: { type: "bridge_state", state } };
          if (msg.action.kind === "submit_capture") {
            submitted.push(msg.action.capture);
            return { result: { type: "capture_submitted", target_node_id: msg.action.target_node_id, command_id: "cmd-hls", capture_id: msg.action.capture.capture_id } };
          }
        }
        return {};
      }
    }
  };

  const controller = initUnifiedUi({ doc, api: fakeApi, win: { location: { search: "" } } });
  await controller.ready;
  await new Promise((r) => setTimeout(r, 15));

  // 1) Auto-probes at most 6 visible HLS streams automatically!
  assert.equal(probedUrls.length, 6);
  // 2) Generic HLS items ARE selectable & enabled!
  const listEl = elements.get("capture-items-list");
  const checkboxes = listEl.findAll((el) => el.tagName === "INPUT" && el.type === "checkbox");
  assert.equal(checkboxes.length, 9);
  assert.ok(checkboxes.every((cb) => cb.disabled === false));
  assert.equal(controller.getState().selectedIds.length, 9);
  // 3) Ambiguous multi-video page MUST NOT spray activeVideos[0] onto arbitrary HLS items,
  //    AND HLS auto-probe preserves master URL while recording playlist's true durationMs (30s)!
  const firstHls = controller.getState().currentItems.find((i) => i.id === "hls-1");
  assert.equal(firstHls.posterUrl, undefined);
  assert.equal(firstHls.url, "https://cdn.video.example/stream-1/master.m3u8");
  assert.equal(firstHls.selected_quality_id, "hls-master");
  assert.equal(firstHls.durationMs, 30_000);
  // The browser contract verifies the decoded pixels of the cropped canvas.
  const spriteFrame = listEl.findAll((el) => el.className === "media-sprite-frame")[0];
  assert.equal(spriteFrame.tagName, "CANVAS");
  assert.equal(spriteFrame.getAttribute("role"), "img");
  // 5) Direct video inline preview has `poster` attribute & `loadedmetadata` backfills width/height/durationMs IN-PLACE!
  const expandBtns = listEl.findAll((el) => el.className === "expand-btn");
  await expandBtns[0].emit("click");
  const videoEl = elements.get("capture-items-list").findAll((el) => el.tagName === "VIDEO")[0];
  assert.ok(videoEl);
  assert.equal(videoEl.poster, "https://cdn.video.example/clip-poster.jpg");
  videoEl.videoWidth = 1920;
  videoEl.videoHeight = 1080;
  videoEl.duration = 40;
  await videoEl.emit("loadedmetadata");
  const updatedDirect = controller.getState().currentItems[0];
  assert.equal(updatedDirect.width, 1920);
  assert.equal(updatedDirect.height, 1080);
  assert.equal(updatedDirect.durationMs, 40_000);
  // Video element stayed intact (not destroyed/recreated) and badges updated with resolution + estimated size!
  assert.equal(elements.get("capture-items-list").findAll((el) => el.tagName === "VIDEO")[0], videoEl);
  const directBadgesText = elements.get("capture-items-list").children[0].findAll((el) => el.className === "mini-tag").map((el) => el.textContent).join(" ");
  assert.ok(directBadgesText.includes("1920×1080"));
  assert.ok(directBadgesText.includes("~9.5 MB"));

  // 6) Unambiguous 1-to-1 MSE page attaches activeVideos poster & dimensions WITHOUT overriding HLS playlist duration!
  const domMse = await createDomFromPopupHtml();
  const mseApi = {
    tabs: { async query() { return [{ id: 78, windowId: 3, url: "https://video.example/watch/single", title: "Single MSE" }]; } },
    scripting: {
      async executeScript({ func }) {
        if (func.name === "extractGenericPageSnapshot") {
          return [{
            documentId: "doc-mse-single",
            result: {
              url: "https://video.example/watch/single",
              title: "Single MSE",
              user_agent: "TroveUA/1",
              page_metadata: { title: "Single MSE" },
              activeVideos: [
                { posterUrl: "https://cdn.video.example/mse-poster.jpg", width: 1920, height: 1080, durationMs: 90_000, playing: true }
              ],
              items: []
            }
          }];
        }
        return [{ documentId: "doc-mse-single", result: "https://video.example/watch/single" }];
      }
    },
    runtime: {
      async sendMessage(msg) {
        if (msg.type === "bridge_snapshot") return { connected: true, state, prefs: { minImageDimension: 200 } };
        if (msg.type === "tab_sniff_state") {
          return {
            media: [{
              id: "hls-single",
              url: "https://cdn.video.example/single/master.m3u8",
              displayName: "master.m3u8",
              kind: "video",
              mimeType: "application/vnd.apple.mpegurl",
              sourceKind: "hls_manifest"
            }],
            observations: []
          };
        }
        if (msg.type === "probe_hls_playlist") {
          return {
            ok: true,
            playlist: {
              type: "master",
              variants: [{ id: "v1080", label: "1080p", url: "https://cdn.video.example/single/1080p.m3u8", width: 1920, height: 1080, bitrate_bps: 4_000_000 }],
              totalDurationSec: 30,
              durationMs: 30_000,
              segmentCount: 5,
              bandwidthBps: 4_000_000,
              estimatedSizeBytes: 15_000_000
            }
          };
        }
        if (msg.type === "bridge_rpc" && msg.action.kind === "get_bridge_state") return { result: { type: "bridge_state", state } };
        return {};
      }
    }
  };
  const cMse = initUnifiedUi({ doc: domMse.doc, api: mseApi, win: { location: { search: "" } } });
  await cMse.ready;
  await new Promise((r) => setTimeout(r, 15));
  const singleHls = cMse.getState().currentItems[0];
  assert.equal(singleHls.posterUrl, "https://cdn.video.example/mse-poster.jpg");
  assert.equal(singleHls.width, 1920);
  assert.equal(singleHls.height, 1080);
  // Playlist's authoritative 30s duration wins over playing element's 90s!
  assert.equal(singleHls.durationMs, 30_000);
  // Expanding HLS video renders poster preview `<img>`!
  await domMse.elements.get("capture-items-list").findAll((el) => el.className === "expand-btn")[0].emit("click");
  const hlsPosterImg = domMse.elements.get("capture-items-list").children[0].findAll((el) => el.tagName === "IMG" && el.className === "inline-preview")[0];
  assert.ok(hlsPosterImg);
  assert.equal(hlsPosterImg.src, "https://cdn.video.example/mse-poster.jpg");

  // Part B: SPA passiveObserver adapter queries active tab BEFORE tab_sniff_state on popup open!
  resetSiteAdapters();
  const querySteps = [];
  registerSiteAdapter({
    id: "spa-video",
    provider: "trove.spa-video",
    matchesUrl: (u) => u.hostname === "video.example",
    passiveObserver: {
      id: "spa-video-obs",
      matches: ["https://video.example/*"],
      messageType: "spa_video_obs"
    },
    extractCapture({ observedSnapshots }) {
      return {
        provider: "spa-video",
        viewKind: "work_detail",
        routeModeLabel: "站点观测",
        items: (observedSnapshots[0]?.assets ?? []).map((a) => ({
          id: a.asset_id,
          url: a.url,
          posterUrl: a.poster_url,
          displayName: a.asset_id,
          kind: a.kind
        }))
      };
    }
  });
  const dom2 = await createDomFromPopupHtml();
  const spaApi = {
    tabs: {
      async query() { return [{ id: 80, windowId: 3, url: "https://video.example/spa/2", title: "SPA 2" }]; },
      async sendMessage(tabId, msg, opts) {
        querySteps.push(`tabs:${msg.type}:${opts?.frameId}`);
        return {
          ok: true,
          messageType: "spa_video_obs",
          observations: [{ work_id: "w-spa", assets: [{ asset_id: "spa-a1", kind: "video", url: "https://cdn.video.example/spa.mp4", poster_url: "https://cdn.video.example/spa-p.jpg" }] }]
        };
      }
    },
    scripting: { async executeScript() { return []; } },
    runtime: {
      async sendMessage(msg) {
        if (msg.type === "query_tab_observations") { querySteps.push("bg:query_tab_observations"); return {}; }
        if (msg.type === "tab_sniff_state") { querySteps.push("bg:tab_sniff_state"); return { media: [], observations: [] }; }
        if (msg.type === "bridge_snapshot") return { connected: true, state, prefs: {} };
        if (msg.type === "bridge_rpc" && msg.action.kind === "get_bridge_state") return { result: { type: "bridge_state", state } };
        return {};
      }
    }
  };
  const cSpa = initUnifiedUi({ doc: dom2.doc, api: spaApi, win: { location: { search: "" } } });
  await cSpa.ready;
  assert.deepEqual(querySteps, ["bg:query_tab_observations", "tabs:query_passive_observation:0", "bg:tab_sniff_state"]);
  assert.equal(cSpa.getState().currentItems.length, 1);
  assert.equal(cSpa.getState().currentItems[0].posterUrl, "https://cdn.video.example/spa-p.jpg");
});

test("hardening regressions: sprite takes precedence over uncropped image URL, display-name-only descriptor.author is never subscribable, and buildCapture honors selected quality", async (t) => {
  t.after(() => resetSiteAdapters());
  resetSiteAdapters();

  const state = sampleBridgeState();
  let mode = "display_only_author";
  const buildCaptureCalls = [];
  const submittedCaptures = [];

  registerSiteAdapter({
    id: "sprite-quality-site",
    provider: "trove.site-alpha",
    matchesUrl: (u) => u.hostname === "gallery.example",
    resolveAuthor: () => null,
    extractCapture() {
      const author = mode === "display_only_author"
        ? { provider: "trove.site-alpha", display_name: "Display Name Only" }
        : { provider: "trove.site-alpha", handle: "verified_creator", display_name: "Verified Display Name" };
      return {
        provider: "site-alpha",
        viewKind: "work_detail",
        routeModeLabel: "站点观测",
        workExternalId: "gallery:work:300",
        author,
        items: [
          {
            id: "sheet-img-1",
            url: "https://cdn.gallery.example/full-page-1.jpg",
            previewUrl: "https://cdn.gallery.example/full-page-1.jpg",
            thumbnailUrl: "https://cdn.gallery.example/uncropped-sheet.jpg",
            thumbnailSprite: { url: "https://cdn.gallery.example/uncropped-sheet.jpg", x: 200, y: 100, width: 100, height: 150 },
            displayName: "page-001.jpg",
            kind: "image",
            sourceKind: "direct_file",
            sourceKey: "sk-img-1"
          },
          {
            id: "vid-multi",
            url: "https://cdn.gallery.example/master.m3u8",
            posterUrl: "https://cdn.gallery.example/uncropped-video-sheet.jpg",
            thumbnailSprite: { url: "https://cdn.gallery.example/uncropped-video-sheet.jpg", x: 160, y: 0, width: 160, height: 90 },
            displayName: "clip.mp4",
            kind: "video",
            sourceKind: "hls_manifest",
            qualities: [
              { id: "hls-1080", label: "1080p HLS", url: "https://cdn.gallery.example/1080.m3u8", height: 1080, bitrate_bps: 6_000_000, is_original: true, source_key: "sk-hls-1080", format: "application/vnd.apple.mpegurl" },
              { id: "mp4-720", label: "720p MP4", url: "https://cdn.gallery.example/720.mp4", width: 1280, height: 720, bitrate_bps: 2_500_000, source_key: "sk-mp4-720", format: "video/mp4" }
            ]
          }
        ],
        buildCapture(chosenItems, ctx) {
          buildCaptureCalls.push({ chosenItems: chosenItems.map((i) => ({ ...i })), ctx });
          return {
            version: 1,
            capture_id: "01941234-5678-7abc-8def-555555555555",
            provider: "site-alpha",
            expires_at_ms: Date.now() + 300_000,
            page: { url: ctx.snapshot.url, headers: ctx.headers.page },
            page_metadata: { title: "Adapter title" },
            media: chosenItems.map((item, idx) => ({
              url: item.url,
              display_name: item.displayName,
              source_key: item.sourceKey,
              selected_quality_id: item.selected_quality_id ?? null,
              headers: ctx.headers.media[idx] ?? []
            }))
          };
        }
      };
    }
  });

  const { elements, doc } = await createDomFromPopupHtml();
  const rpcs = [];
  const fakeApi = {
    tabs: { async query() { return [{ id: 85, windowId: 4, url: "https://gallery.example/work/300", title: "Work 300" }]; } },
    scripting: { async executeScript({ func }) {
      const url = "https://gallery.example/work/300";
      const result = func.name === "extractGenericPageSnapshot"
        ? { url, page_metadata: { title: "Document title", summary: "Document summary" } }
        : url;
      return [{ documentId: "doc-300", result }];
    } },
    runtime: {
      async sendMessage(msg) {
        if (msg.type === "bridge_snapshot") return { connected: true, state, prefs: { minImageDimension: 200 } };
        if (msg.type === "tab_sniff_state") return { media: [], observations: [] };
        if (msg.type === "ui_prefs_set") return { minImageDimension: 200, ...msg.prefs };
        if (msg.type === "bridge_rpc") {
          rpcs.push(msg.action);
          if (msg.action.kind === "get_bridge_state") return { result: { type: "bridge_state", state } };
          if (msg.action.kind === "check_catalog_dedup") {
            return { result: { type: "catalog_dedup", dedup: { target_node_id: msg.action.target_node_id, provider: msg.action.provider, existing_work_ids: [], existing_media_ids: [] } } };
          }
          if (msg.action.kind === "submit_capture") {
            submittedCaptures.push(msg.action.capture);
            return { result: { type: "capture_submitted", target_node_id: msg.action.target_node_id, command_id: "cmd-bc-1", capture_id: msg.action.capture.capture_id } };
          }
          if (msg.action.kind === "create_subscription") {
            return { result: { type: "subscription_updated", subscription: { status: "active", subscription_id: "sub-verified", revision: "1" } } };
          }
        }
        return {};
      }
    }
  };

  const controller = initUnifiedUi({ doc, api: fakeApi, win: { location: { search: "" } } });
  await controller.ready;

  // 1) Display-name-only `descriptor.author` MUST NOT become subscribable!
  assert.equal(controller.getState().authorDescriptor, null);
  assert.equal(elements.get("author-sub-bar").hidden, true);

  // 2) Sprite thumbnail takes precedence over BOTH `thumbnailUrl`/`previewUrl` (image) AND `posterUrl` (video) in List AND Grid views!
  const listEl = elements.get("capture-items-list");
  const listSprites = listEl.findAll((el) => el.className === "media-sprite-frame");
  assert.equal(listSprites.length, 2);
  assert.ok(listSprites.every((frame) => frame.tagName === "CANVAS"));
  assert.equal(listEl.findAll((el) => el.tagName === "IMG").length, 0, "cropped sprites must not be shadowed by uncropped thumbnailUrl/posterUrl");

  await elements.get("ui-view-grid").emit("click");
  const gridSprites = elements.get("capture-items-list").findAll((el) => el.className === "media-sprite-frame");
  assert.equal(gridSprites.length, 2);
  assert.equal(elements.get("capture-items-list").findAll((el) => el.tagName === "IMG").length, 0);

  // 3) Switch back to List view, pick 720p MP4 quality pill, and submit -> `descriptor.buildCapture` receives updated rendition!
  await elements.get("ui-view-list").emit("click");
  const mp4Pill = elements.get("capture-items-list").findAll((el) => el.dataset.qualityId === "mp4-720")[0];
  assert.ok(mp4Pill);
  await mp4Pill.emit("click", { stopPropagation() {} });
  const updatedVid = controller.getState().currentItems[1];
  assert.equal(updatedVid.selected_quality_id, "mp4-720");
  assert.equal(updatedVid.url, "https://cdn.gallery.example/720.mp4");
  assert.equal(updatedVid.sourceKey, "sk-mp4-720");
  assert.equal(updatedVid.sourceKind, "direct_file");

  await elements.get("ui-import-selected").emit("click");
  assert.equal(buildCaptureCalls.length, 1);
  assert.equal(buildCaptureCalls[0].chosenItems[1].url, "https://cdn.gallery.example/720.mp4");
  assert.equal(buildCaptureCalls[0].chosenItems[1].selected_quality_id, "mp4-720");
  assert.equal(buildCaptureCalls[0].ctx.mediaPayload[1].url, "https://cdn.gallery.example/720.mp4");
  assert.equal(submittedCaptures.length, 1);
  assert.deepEqual(submittedCaptures[0].page_metadata, { title: "Adapter title", summary: "Document summary" });
  assert.equal(submittedCaptures[0].media[1].url, "https://cdn.gallery.example/720.mp4");
  assert.equal(submittedCaptures[0].media[1].source_key, "sk-mp4-720");

  // A handle is usable only if the adapter does not require a stable ID.
  mode = "valid_handle_author";
  await controller.scanCurrentPage();
  assert.equal(controller.getState().authorDescriptor.handle, "verified_creator");
  assert.equal(elements.get("author-sub-bar").hidden, false);
  await elements.get("author-sub-submit").emit("click");
  const subRpc = rpcs.find((r) => r.kind === "create_subscription");
  assert.ok(subRpc);
  assert.equal(subRpc.canonical_creator_id, "trove.site-alpha:verified_creator");
});

test("an unresolved author cannot submit a handle, then a rescan queries and creates the full numeric target", async (t) => {
  resetSiteAdapters();
  t.after(() => resetSiteAdapters());
  let observedId = null;
  registerSiteAdapter({
    id: "site-alpha",
    provider: "trove.site-alpha",
    matchesUrl: (url) => url.hostname === "alpha.example",
    resolveAuthor: () => ({
      handle: "artist",
      display_name: "Author",
      canonical_creator_id: observedId,
      needs_refresh_for_id: !observedId
    }),
    extractCapture: () => ({ viewKind: "gallery", items: [] })
  });
  const { elements, doc } = await createDomFromPopupHtml();
  const state = sampleBridgeState();
  const requests = [];
  const api = {
    tabs: { async query() { return [{ id: 30, url: "https://alpha.example/artist" }]; } },
    scripting: { async executeScript() { return []; } },
    runtime: {
      async sendMessage({ type, action }) {
        if (type === "bridge_snapshot") return { connected: true, state };
        if (action?.kind === "get_bridge_state") return { result: { type: "bridge_state", state } };
        if (action?.kind === "query_subscription" || action?.kind === "create_subscription") {
          requests.push(action);
          if (action.kind === "query_subscription") return { result: { type: "subscription_status" } };
          return { result: { type: "subscription_updated", subscription: { status: "active", subscription_id: "artist-id" } } };
        }
        return {};
      }
    }
  };
  const ui = initUnifiedUi({ doc, api, win: { location: { search: "" } } });
  await ui.ready;
  const submit = elements.get("author-sub-submit");
  assert.equal(submit.disabled, true);
  assert.match(elements.get("author-sub-block").textContent, /刷新/);
  await submit.emit("click");
  assert.deepEqual(requests, []);

  observedId = "site-alpha:user-id:1928374650123456789";
  await ui.scanCurrentPage();
  assert.equal(elements.get("author-sub-block").hidden, true);
  assert.equal(submit.disabled, false);
  await submit.emit("click");
  assert.deepEqual(requests.map(({ kind, canonical_creator_id }) => [kind, canonical_creator_id]), [
    ["query_subscription", "trove.site-alpha:site-alpha:user-id:1928374650123456789"],
    ["create_subscription", "trove.site-alpha:site-alpha:user-id:1928374650123456789"]
  ]);
  assert.equal(requests[1].account_id, "acc-1");
  assert.equal(elements.get("author-sub-status").textContent, "已启用");
});

test("a late conflicting observation blocks a subscription even when gallery media is complete", async (t) => {
  resetSiteAdapters();
  t.after(() => resetSiteAdapters());
  registerSiteAdapter({
    id: "site-alpha",
    provider: "trove.site-alpha",
    matchesUrl: (url) => url.hostname === "alpha.example",
    passiveObserver: { id: "alpha", matches: ["https://alpha.example/*"], messageType: "alpha_observation" },
    extractCapture({ observedSnapshots }) {
      const ids = new Set(observedSnapshots.map((s) => s.author.canonical_id));
      return {
        viewKind: "gallery",
        author: {
          handle: "artist",
          canonical_creator_id: ids.size === 1 ? [...ids][0] : null,
          needs_refresh_for_id: ids.size !== 1
        },
        items: [{ id: "one", kind: "image", url: "https://alpha.example/one.jpg", displayName: "one.jpg" }]
      };
    }
  });
  const { elements, doc } = await createDomFromPopupHtml();
  const state = sampleBridgeState();
  const observations = [{ snapshot: { author: { canonical_id: "site-alpha:user-id:901" } } }];
  const writes = [];
  let notify;
  const api = {
    tabs: { async query() { return [{ id: 55, url: "https://alpha.example/artist" }]; } },
    scripting: { async executeScript() { return [{ documentId: "profile" }]; } },
    runtime: {
      onMessage: { addListener(listener) { notify = listener; } },
      async sendMessage({ type, action }) {
        if (type === "bridge_snapshot") return { connected: true, state };
        if (type === "tab_sniff_state") return { observations };
        if (action?.kind === "get_bridge_state") return { result: { type: "bridge_state", state } };
        if (action?.kind === "query_subscription") return { result: { type: "subscription_status" } };
        if (action?.kind === "create_subscription") writes.push(action);
        return {};
      }
    }
  };
  const ui = initUnifiedUi({ doc, api, win: { location: { search: "" } } });
  await ui.ready;
  const submit = elements.get("author-sub-submit");
  assert.equal(submit.disabled, false);
  assert.equal(ui.getState().currentItems.length, 1);
  observations.push({ snapshot: { author: { canonical_id: "site-alpha:user-id:902" } } });
  notify({ type: "tab_observations_updated", tabId: 55 });
  await submit.emit("click");
  assert.equal(submit.disabled, true);
  assert.deepEqual(writes, []);

  observations.pop();
  await ui.scanCurrentPage();
  await submit.emit("click");
  assert.equal(writes[0].canonical_creator_id, "trove.site-alpha:site-alpha:user-id:901");
});

test("580px action popup is NOT misclassified as sidepanel, ?view=sidepanel is detected accurately, and HLS master auto-probe avoids child-playlist duplicate collisions", async (t) => {
  t.after(() => resetSiteAdapters());
  resetSiteAdapters();

  const state = sampleBridgeState();
  const submitted = [];

  const makeApi = () => ({
    tabs: { async query() { return [{ id: 90, windowId: 8, url: "https://video.example/dual-hls", title: "Dual HLS" }]; } },
    sidePanel: { open: () => Promise.resolve() },
    scripting: {
      async executeScript({ func }) {
        if (func.name === "extractGenericPageSnapshot") {
          return [{ documentId: "doc-dual", result: { url: "https://video.example/dual-hls", title: "Dual HLS", items: [], page_metadata: {} } }];
        }
        return [{ documentId: "doc-dual", result: "https://video.example/dual-hls" }];
      }
    },
    runtime: {
      async sendMessage(msg) {
        if (msg.type === "bridge_snapshot") {
          return { connected: true, state, prefs: { minImageDimension: 200, autoCollapseOnSubmit: true } };
        }
        if (msg.type === "tab_sniff_state") {
          return {
            media: [
              { id: "net-master", url: "https://cdn.video.example/master.m3u8", displayName: "master.m3u8", kind: "video", sourceKind: "hls_manifest" },
              { id: "net-1080", url: "https://cdn.video.example/1080p.m3u8", displayName: "1080p.m3u8", kind: "video", sourceKind: "hls_manifest" }
            ],
            observations: []
          };
        }
        if (msg.type === "probe_hls_playlist") {
          if (msg.url.endsWith("master.m3u8")) {
            return {
              ok: true,
              playlist: {
                type: "master",
                variants: [
                  { id: "v1080", label: "1080p", url: "https://cdn.video.example/1080p.m3u8", width: 1920, height: 1080, bitrate_bps: 5_000_000 }
                ],
                totalDurationSec: 20,
                durationMs: 20_000,
                segmentCount: 4,
                bandwidthBps: 5_000_000,
                estimatedSizeBytes: 12_500_000
              }
            };
          }
          return {
            ok: true,
            playlist: {
              type: "media",
              variants: [],
              totalDurationSec: 20,
              durationMs: 20_000,
              segmentCount: 4,
              bandwidthBps: 5_000_000,
              estimatedSizeBytes: 12_500_000
            }
          };
        }
        if (msg.type === "bridge_rpc") {
          if (msg.action.kind === "get_bridge_state") return { result: { type: "bridge_state", state } };
          if (msg.action.kind === "submit_capture") {
            submitted.push(msg.action.capture);
            return { result: { type: "capture_submitted", target_node_id: msg.action.target_node_id, command_id: "cmd-dual", capture_id: msg.action.capture.capture_id } };
          }
        }
        return {};
      }
    }
  });

  // 1) Action popup at width 580px (no ?view=sidepanel) -> closes on pin AND auto-collapse, AND submits both master + child without URL collision!
  let popupClosedCount = 0;
  const domPopup = await createDomFromPopupHtml();
  const cPopup = initUnifiedUi({
    doc: domPopup.doc,
    api: makeApi(),
    win: { location: { search: "" }, innerWidth: 580, close() { popupClosedCount += 1; } }
  });
  await cPopup.ready;
  await new Promise((r) => setTimeout(r, 15));
  assert.equal(domPopup.doc.body.classList.contains("is-sidepanel"), false);
  assert.equal(domPopup.elements.get("ui-pin-sidepanel").hidden, false);
  await domPopup.elements.get("ui-pin-sidepanel").emit("click");
  await new Promise((r) => setTimeout(r, 5));
  assert.equal(popupClosedCount, 1, "580px action popup must close after pinning to side panel");

  // Auto-probe kept master.m3u8 distinct from sniffed 1080p.m3u8 -> submit succeeds with 2 unique URLs & auto-collapses!
  await domPopup.elements.get("ui-import-selected").emit("click");
  assert.equal(submitted.length, 1);
  assert.deepEqual(
    submitted[0].media.map((m) => m.url),
    ["https://cdn.video.example/master.m3u8", "https://cdn.video.example/1080p.m3u8"]
  );
  assert.equal(popupClosedCount, 2, "580px action popup must honor autoCollapseOnSubmit");

  // 2) SidePanel (?view=sidepanel) -> sets body.is-sidepanel, hides pin button, and never closes on autoCollapseOnSubmit!
  let sidePanelClosed = false;
  const domSide = await createDomFromPopupHtml();
  const cSide = initUnifiedUi({
    doc: domSide.doc,
    api: makeApi(),
    win: { location: { search: "?view=sidepanel" }, innerWidth: 360, close() { sidePanelClosed = true; } }
  });
  await cSide.ready;
  await new Promise((r) => setTimeout(r, 15));
  assert.equal(domSide.doc.body.classList.contains("is-sidepanel"), true);
  assert.equal(domSide.elements.get("ui-pin-sidepanel").hidden, true);
  await domSide.elements.get("ui-import-selected").emit("click");
  assert.equal(sidePanelClosed, false, "SidePanel must never close itself on submit");
});

test("only a confirmed failed one-click publication offers a single scoped retry on the adapter route", async (t) => {
  resetSiteAdapters();
  t.after(() => resetSiteAdapters());
  const owner = "article:post:900", target = "file:b", provider = "trove.relay";
  let optIn = true;
  registerSiteAdapter({
    id: "article", provider: "trove.article",
    matchesUrl: (url) => url.hostname === "article.example",
    extractCapture: () => ({
      provider: "article", viewKind: "work_detail", work_external_id: owner, items: [],
      relay: { provider, label: "Relay", import_on_click: optIn, requests: [{
        id: target, label: target, target, selected_key: target, action_kind: "start_download",
        work_external_id: owner, origin_provider: "trove.article", origin_source_target: owner,
        selection_json: JSON.stringify({ owner, targets: [target] }), route_mode: "direct", ...relayFormats
      }] }
    })
  });
  const state = sampleBridgeState();
  state.preferences.capture_target_node_id = "nas-remote-1";
  const failed = { target_node_id: "nas-remote-1", provider, operation_id: "original", revision: 7,
    target, state: "accepted", job_command_id: "old-job", error_message: "publication_failed",
    ready_digest: "a".repeat(64), quote: { display_name: "file.zip" } };
  const imports = [];
  let reply = Promise.withResolvers();
  async function open(patch = {}, unconfirmed = []) {
    const { doc, elements } = await createDomFromPopupHtml();
    const api = {
      tabs: { query: async () => [{ id: 91, url: "https://article.example/item/900" }] },
      scripting: { executeScript: async () => [] },
      runtime: {
        onMessage: { addListener() {} },
        async sendMessage(message) {
          if (message.type === "bridge_snapshot") return { connected: true, state, unconfirmed };
          if (message.type === "tab_sniff_state") return { media: [], observations: [] };
          if (message.type === "relay_import") {
            imports.push(message);
            return reply.promise;
          }
          if (message.action?.kind === "get_bridge_state") return { result: { type: "bridge_state", state } };
          if (message.action?.operation?.op === "list") {
            return { result: { type: "external_operations", operations: [{ ...failed, ...patch }] } };
          }
          return {};
        }
      }
    };
    const ui = initUnifiedUi({ doc, api, win: { location: { search: "" } } });
    await ui.ready;
    const section = elements.get("relay-requests-section");
    const retry = () => section.findAll((b) => b.dataset.relayRetryReqId === target)[0];
    return { ui, section, retry };
  }
  for (const patch of [{ error_message: null }, { state: "quoted" }, { cancel_requested: true },
    { error_message: "publication_cancelled" }, { ready_digest: null }, { job_command_id: null },
    { published_file_id: "published" }, { target_node_id: "mac-local" }]) {
    assert.equal((await open(patch)).retry(), undefined);
  }
  assert.equal((await open({}, [{ action_kind: "external_operation", operation_id: "original" }])).retry(), undefined);
  optIn = false;
  assert.equal((await open()).retry(), undefined);
  optIn = true;
  const { section, retry, ui } = await open();
  const button = retry();
  assert.equal(button.textContent, "重试入库");
  assert.equal(button.disabled, false);
  assert.equal(section.findAll((b) => b.dataset.relayReconcileReqId === target).length, 1);
  const pending = button.emit("click");
  await button.emit("click");
  assert.equal(imports.length, 1);
  assert.deepEqual(imports[0].resume, { target_node_id: "nas-remote-1", operation_id: "original" });
  const { operation } = imports[0].action;
  assert.equal(operation.op, "retry_publication");
  assert.equal(operation.route_mode, "direct");
  assert.deepEqual(operation.failed, failed);
  reply.resolve({ result: { type: "external_operation_uncertain", operation_id: "original" } });
  await pending;
  assert.equal(ui.getState().relayRequestStates[target].phase, "unconfirmed");
  assert.equal(retry(), undefined);
  assert.equal(section.findAll((b) => b.dataset.relayImportReqId === target).length, 0);
  await button.emit("click");
  assert.equal(imports.length, 1);

  reply = Promise.withResolvers();
  const reopened = await open();
  const started = reopened.retry().emit("click");
  reply.resolve({ result: { type: "external_operation", result: {
    ...failed, revision: 8, job_command_id: "new-job", error_message: null
  } } });
  await started;
  const current = reopened.ui.getState().relayRequestStates[target];
  assert.equal(current.phase, "publishing");
  assert.equal(current.jobCommandId, "new-job");
  assert.equal(reopened.retry(), undefined);
  assert.equal(reopened.section.findAll((b) => b.dataset.relayReconcileReqId === target).length, 1);
});

test("unified popup auto-rescans when tab_observations_updated upgrades fallback state, and skips once complete", async (t) => {
  resetSiteAdapters();
  t.after(() => resetSiteAdapters());

  const pageUrl = "https://obs-upgrade.example/post/42";
  registerSiteAdapter({
    id: "obs-upgrade",
    provider: "trove.obs-upgrade",
    matchesUrl: (u) => u.hostname === "obs-upgrade.example",
    passiveObserver: { id: "obs-upgrade", matches: ["https://obs-upgrade.example/*"], messageType: "obs_upgrade_v1" },
    extractCapture({ observedSnapshots }) {
      const snap = observedSnapshots.find((s) => s?.work_id === "obs:post:42");
      if (snap) {
        return {
          provider: "obs-upgrade",
          viewKind: "work_detail",
          routeModeLabel: "API 零请求观测",
          refreshHint: null,
          workExternalId: "obs:post:42",
          pageMetadata: { title: snap.title },
          observedSnapshot: snap,
          items: snap.assets.map((a) => ({
            id: a.asset_id,
            sourceKey: a.asset_id,
            url: a.url,
            displayName: a.display_name,
            kind: a.kind,
            sourceKind: "api_spec"
          }))
        };
      }
      return {
        provider: "obs-upgrade",
        viewKind: "work_detail",
        routeModeLabel: "媒体嗅探",
        refreshHint: "刷新当前页可获取完整元数据",
        workExternalId: "obs:post:42",
        pageMetadata: { title: "Fallback" },
        observedSnapshot: null,
        items: [{
          id: "fallback-1",
          sourceKey: "fallback-1",
          url: "https://cdn.obs-upgrade.example/thumb.jpg",
          displayName: "thumb.jpg",
          kind: "image",
          sourceKind: "dom"
        }]
      };
    }
  });

  let observations = [];
  let sniffReads = 0;
  const runtimeListeners = [];
  const state = sampleBridgeState();
  const { doc, elements } = await createDomFromPopupHtml();
  const api = {
    tabs: { query: async () => [{ id: 77, windowId: 1, url: pageUrl }] },
    scripting: {
      executeScript: async () => [{ documentId: "doc-obs-77", result: { url: pageUrl, items: [], page_metadata: {} } }]
    },
    runtime: {
      onMessage: {
        addListener(fn) { runtimeListeners.push(fn); },
        removeListener(fn) {
          const idx = runtimeListeners.indexOf(fn);
          if (idx >= 0) runtimeListeners.splice(idx, 1);
        }
      },
      async sendMessage(message) {
        if (message.type === "bridge_snapshot") return { connected: true, state, unconfirmed: [] };
        if (message.type === "query_tab_observations") return { ok: true, recorded: observations.length };
        if (message.type === "tab_sniff_state") {
          sniffReads += 1;
          return { media: [], observations };
        }
        if (message.type === "tab_badge_update") return { ok: true };
        if (message.action?.kind === "get_bridge_state") return { result: { type: "bridge_state", state } };
        return {};
      }
    }
  };

  const ui = initUnifiedUi({ doc, api, win: { location: { search: "" } } });
  await ui.ready;
  assert.equal(sniffReads, 1);
  assert.equal(elements.get("ui-route-badge").textContent, "媒体嗅探");
  assert.equal(elements.get("capture-refresh-hint").hidden, false);

  // Push for another tab is ignored.
  runtimeListeners[0]({ type: "tab_observations_updated", tabId: 999 });
  await new Promise((r) => setImmediate(r));
  assert.equal(sniffReads, 1);

  await elements.get("ui-toggle-all").emit("click");
  assert.deepEqual(ui.getState().selectedIds, []);
  // Passive observation arrives for current tab -> popup upgrades live with zero manual refresh!
  observations = [{
    adapterId: "obs-upgrade",
    snapshot: {
      schema_version: 1,
      work_id: "obs:post:42",
      title: "Observed Original",
      assets: [{
        asset_id: "obs:post:42:img:1",
        url: "https://cdn.obs-upgrade.example/orig.jpg",
        kind: "image",
        display_name: "orig.jpg",
        order_index: 0
      }]
    }
  }];
  runtimeListeners[0]({ type: "tab_observations_updated", tabId: 77 });
  await new Promise((r) => setImmediate(r));
  await new Promise((r) => setImmediate(r));
  assert.equal(sniffReads, 2);
  assert.equal(elements.get("ui-route-badge").textContent, "API 零请求观测");
  assert.equal(elements.get("capture-refresh-hint").hidden, true);

  assert.deepEqual(ui.getState().selectedIds, [], "new evidence must not undo explicit deselection");
  // Once upgraded (refreshHint === null and items present), further pushes do NOT rescan or reset selection.
  runtimeListeners[0]({ type: "tab_observations_updated", tabId: 77 });
  await new Promise((r) => setImmediate(r));
  assert.equal(sniffReads, 2);
});

test("upgraded capture retry tracks replacement command live and across popup reopen without keeping failed card or retry button", async () => {
  const { doc, elements } = await createDomFromPopupHtml();
  const cmdA = "019a0000-0000-7000-8000-00000000000a";
  const cmdB = "019a0000-0000-7000-8000-00000000000b";
  const nodeId = "nas-remote-1";
  const persistedReplacements = {};
  const recordedMessages = [];

  const captureBatches = [{
    id: "batch-1",
    target_node_id: nodeId,
    clicked_at_ms: 1_700_000_000_000,
    entries: [{
      request_id: "req-1",
      capture_key: "key-1",
      submitting: false,
      commands: [{ command_id: cmdA, admission: "admitted", ordinals: [1] }]
    }]
  }];

  const jobAFailed = {
    command_id: cmdA,
    node_id: nodeId,
    provider: "trove.browser",
    title: "Capture Target A",
    state: "failed",
    phase: "failed",
    bytes_done: 0,
    items_done: 0,
    items_total: 1,
    can_retry: true,
    can_cancel: false,
    updated_at_ms: 100
  };
  const jobASuperseded = {
    ...jobAFailed,
    can_retry: false,
    replaced_by_command_id: cmdB,
    updated_at_ms: 200
  };
  const jobBRunning = {
    command_id: cmdB,
    node_id: nodeId,
    provider: "trove.browser",
    title: "Capture Target A",
    state: "running",
    phase: "transfer",
    percent: 40,
    bytes_done: 400,
    bytes_total: 1000,
    items_done: 0,
    items_total: 1,
    can_retry: false,
    can_cancel: true,
    replaces_command_id: cmdA,
    updated_at_ms: 200
  };
  const jobBCompleted = {
    ...jobBRunning,
    state: "completed",
    phase: "done",
    percent: 100,
    bytes_done: 1000,
    items_done: 1,
    can_retry: false,
    can_cancel: false,
    updated_at_ms: 300
  };

  let currentJobs = [jobAFailed];
  let liveTasks;
  const makeState = () => ({
    host_connected: true,
    nodes: [{ node_id: nodeId, label: "Home NAS", online: true }],
    jobs: currentJobs,
    job_replacements: { ...persistedReplacements }
  });

  const makeApi = (jobsById) => ({
    runtime: {
      async sendMessage(message) {
        recordedMessages.push(message);
        if (message.type === "record_job_replacement") {
          persistedReplacements[`${message.node_id}/${message.old_command_id}`] = message.new_command_id;
          return { ok: true };
        }
        if (message.type === "bridge_rpc" && message.action?.kind === "job_action" && message.action.job_action === "retry") {
          assert.equal(message.action.command_id, cmdA);
          currentJobs = [jobBRunning, jobASuperseded];
          return { result: { type: "job_updated", job: jobBRunning } };
        }
        if (message.type === "bridge_rpc" && message.action?.kind === "get_job") {
          const found = jobsById[message.action.command_id];
          return found ? { result: { type: "job_updated", job: found } } : { result: { type: "error", code: "not_found" } };
        }
        return {};
      }
    }
  });

  liveTasks = createImportTasks({
    doc,
    api: makeApi({ [cmdA]: jobAFailed, [cmdB]: jobBRunning }),
    formatBytes,
    async refreshBridgeState() {
      liveTasks.update({ connected: true, state: makeState(), captures: captureBatches, relays: [] });
    }
  });
  liveTasks.update({ connected: true, state: makeState(), captures: captureBatches, relays: [] });

  const list = elements.get("tasks-list");
  assert.equal(list.children.length, 1);
  let retryBtns = list.findAll((el) => el.tagName === "BUTTON" && el.textContent === "重试");
  assert.equal(retryBtns.length, 1, "failed capture initially offers Retry");

  // Click Retry -> upgraded retry returns replacement command B and tracks it on the original card.
  await retryBtns[0].emit("click");
  assert.equal(persistedReplacements[`${nodeId}/${cmdA}`], cmdB);
  assert.equal(list.children.length, 1, "original capture card is preserved without duplication");
  assert.equal(list.findAll((el) => el.className === "status-badge")[0].textContent, "传输中");
  assert.equal(list.findAll((el) => el.tagName === "BUTTON" && el.textContent === "重试").length, 0);

  // Replacement B completes -> live popup shows completed with zero Retry buttons.
  currentJobs = [jobBCompleted, jobASuperseded];
  liveTasks.update({ connected: true, state: makeState(), captures: captureBatches, relays: [] });
  assert.equal(list.findAll((el) => el.className === "status-badge")[0].textContent, "已完成");
  assert.equal(list.findAll((el) => el.tagName === "BUTTON" && el.textContent === "重试").length, 0);
  liveTasks.close();

  // Reopen popup #1 (warm session storage): shows B completed, zero Retry buttons.
  const reopenedWarm = await createDomFromPopupHtml();
  const warmTasks = createImportTasks({
    doc: reopenedWarm.doc,
    api: makeApi({ [cmdA]: jobASuperseded, [cmdB]: jobBCompleted }),
    formatBytes,
    async refreshBridgeState() {}
  });
  warmTasks.update({ connected: true, state: makeState(), captures: captureBatches, relays: [] });
  const warmList = reopenedWarm.elements.get("tasks-list");
  assert.equal(warmList.children.length, 1);
  assert.equal(warmList.findAll((el) => el.className === "status-badge")[0].textContent, "已完成");
  assert.equal(warmList.findAll((el) => el.tagName === "BUTTON" && el.textContent === "重试").length, 0);
  warmTasks.close();

  // Reopen popup #2 (cold reopen: empty job_replacements and empty snapshot) ->
  // get_job(A) discovers replaced_by_command_id = B, follows get_job(B), shows completed with zero Retry buttons!
  const reopenedCold = await createDomFromPopupHtml();
  const coldTasks = createImportTasks({
    doc: reopenedCold.doc,
    api: makeApi({ [cmdA]: jobASuperseded, [cmdB]: jobBCompleted }),
    formatBytes,
    async refreshBridgeState() {}
  });
  coldTasks.update({
    connected: true,
    state: {
      host_connected: true,
      nodes: [{ node_id: nodeId, label: "Home NAS", online: true }],
      jobs: [],
      job_replacements: {}
    },
    captures: captureBatches,
    relays: []
  });
  await new Promise((r) => setImmediate(r));
  await new Promise((r) => setImmediate(r));
  await new Promise((r) => setImmediate(r));
  const coldList = reopenedCold.elements.get("tasks-list");
  assert.equal(coldList.children.length, 1);
  assert.equal(coldList.findAll((el) => el.className === "status-badge")[0].textContent, "已完成");
  assert.equal(coldList.findAll((el) => el.tagName === "BUTTON" && el.textContent === "重试").length, 0);
  coldTasks.close();

  // Reconcile compensated/cancelled unstarted replacement: if B is withdrawn/cancelled
  // with replaces_command_id cleared and A becomes retryable again without replaced_by_command_id,
  // cached A -> B mapping MUST be pruned so A shows retryable rather than cancelled B!
  const reopenedCompensated = await createDomFromPopupHtml();
  const jobBCancelled = {
    node_id: nodeId,
    command_id: cmdB,
    provider_id: "trove.browser",
    state: "cancelled",
    can_retry: false,
    targets: 0,
    published_files: 0,
    bytes_done_total: 0
  };
  const compTasks = createImportTasks({
    doc: reopenedCompensated.doc,
    api: makeApi({ [cmdA]: jobAFailed, [cmdB]: jobBCancelled }),
    formatBytes,
    async refreshBridgeState() {}
  });
  compTasks.update({
    connected: true,
    state: {
      host_connected: true,
      nodes: [{ node_id: nodeId, label: "Home NAS", online: true }],
      jobs: [jobBCancelled, jobAFailed],
      job_replacements: { [`${nodeId}/${cmdA}`]: cmdB }
    },
    captures: captureBatches,
    relays: []
  });
  const compList = reopenedCompensated.elements.get("tasks-list");
  assert.equal(compList.children.length, 1);
  assert.equal(compList.findAll((el) => el.className === "status-badge")[0].textContent, "失败");
  assert.equal(compList.findAll((el) => el.tagName === "BUTTON" && el.textContent === "重试").length, 1);
  compTasks.close();
});
