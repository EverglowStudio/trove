import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import test from "node:test";
import { initUnifiedUi, evaluateClientSubscriptionEligibility } from "../popup-ui.js";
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
  type = "";
  controls = false;
  muted = false;
  preload = "";
  selected = false;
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
  return {
    elements,
    doc: {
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

test("manifest declares sidePanel with popup.html and keeps single-GUI constraints", async () => {
  const manifest = JSON.parse(await readFile(new URL("../manifest.json", import.meta.url), "utf8"));
  assert.ok(manifest.permissions.includes("sidePanel"));
  assert.deepEqual(manifest.side_panel, { default_path: "popup.html" });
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

test("unified popup/SidePanel UI supports synchronous sidePanel.open, 3 tabs, partial import, inline preview, tasks, and author subscription bar", async (t) => {
  t.after(() => resetSiteAdapters());
  resetSiteAdapters();

  registerSiteAdapter({
    id: "site-alpha",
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
      async executeScript() { return []; }
    },
    runtime: {
      async sendMessage(message) {
        if (message.type === "bridge_snapshot") {
          return { connected: true, state, prefs: { minImageDimension: 200, autoCollapseOnSubmit: false } };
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

  // 2) Default Capture tab shows both items checked by default + dedup badge on p0.
  assert.equal(controller.getState().selectedIds.length, 2);
  assert.equal(elements.get("ui-import-selected").textContent, "导入选中 (2)");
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

  // 4) Uncheck first item -> partial import preserves page_metadata & selected_asset_ids: ["p1"].
  const checkboxes = listEl.findAll((el) => el.tagName === "INPUT" && el.type === "checkbox");
  checkboxes[0].checked = false;
  await checkboxes[0].emit("change");
  assert.equal(elements.get("ui-import-selected").textContent, "导入选中 (1)");
  await elements.get("ui-import-selected").emit("click");
  const submitRpc = rpcs.find((r) => r.kind === "submit_capture");
  assert.ok(submitRpc);
  assert.equal(submitRpc.target_node_id, "mac-local");
  assert.deepEqual(submitRpc.capture.selected_asset_ids, ["p1"]);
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
    win: { location: { search: "?sidepanel=1" }, innerWidth: 480, addEventListener() {} }
  });
  await controller.ready;

  // 1) Live bridge_state_push from Service Worker updates Tasks badge immediately.
  assert.ok(onMessageListener);
  onMessageListener({
    type: "bridge_state_push",
    connected: true,
    state: { ...state, jobs: [...state.jobs, { ...state.jobs[0], command_id: "job-running-2" }] },
    unconfirmed: []
  });
  assert.equal(elements.get("tasks-badge").textContent, "2");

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
