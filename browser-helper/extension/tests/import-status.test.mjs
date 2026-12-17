import assert from "node:assert/strict";
import { test } from "node:test";
import { registerSiteAdapter, resetSiteAdapters } from "../adapters/registry.js";
import { captureTarget, createPageImports, lookupDescriptor, lookupImports } from "../import-status.js";
import { MediaSniffer } from "../sniffer.js";

const page = "https://works.example/view/12";
const provider = "trove.fixture";
const sender = {
  id: "extension", frameId: 0, documentId: "first", tab: { id: 5, url: page },
  url: page, origin: new URL(page).origin
};
const config = { matches: ["https://*.works.example/*"], script: "observers/works.js", identify(url) {
  const id = url.pathname.match(/^\/view\/(\d+)$/)?.[1];
  return id ? { workId: "work:" + id } : null;
} };
function fixture() {
  resetSiteAdapters();
  registerSiteAdapter({ id: "works", provider, matchesUrl: (url) => !!config.identify(url), importStatus: config });
  const scripts = [];
  const tabs = [];
  let permitted = true;
  const api = {
    runtime: { id: sender.id },
    permissions: {
      contains: async () => permitted, getAll: async () => ({ origins: [] })
    },
    scripting: {
      getRegisteredContentScripts: async () => [...scripts],
      registerContentScripts: async (entries) => scripts.push(...entries),
      unregisterContentScripts: async ({ ids }) => { for (const id of ids) scripts.splice(scripts.findIndex((s) => s.id === id), 1); },
      executeScript: async (request) => tabs.push(request)
    },
    tabs: {
      query: async () => [{ ...sender.tab, status: "complete" }, { id: 42, discarded: true }],
      get: async () => sender.tab, sendMessage: async () => {}
    }
  };
  return { scripts, tabs, api, revoke() { permitted = false; } };
}

test("only granted adapter origins get an isolated script, including already-open tabs", async () => {
  const { api, scripts, tabs, revoke } = fixture();
  const service = createPageImports(api);
  await service.sync();
  assert.deepEqual(scripts.map((s) => [s.world, s.matches, s.js, s.allFrames]),
    [["ISOLATED", config.matches, [config.script, "import-badges.js"], false]]);
  assert.deepEqual(tabs.map((r) => r.target), [{ tabId: 5, frameIds: [0] }]);
  revoke();
  await service.sync();
  assert.deepEqual(scripts, []);
});

test("derive identities from sender site, return only exact positions and ignore stale replies", async () => {
  const { api, revoke } = fixture();
  const marks = [];
  let target = "paired";
  const entries = [{ href: "https://other.example/view/12" }, { href: page + "?session=private", detail: true },
    { href: "https://works.example/view/13" }, { href: "https://works.example/account" }];
  const actions = [];
  const service = createPageImports(api, async (action) => {
    actions.push(action);
    return { result: { type: "import_status", matches: [{ imported: true, media: [] }, { imported: false, media: [] }] } };
  }, () => target, (...args) => marks.push(args));
  assert.deepEqual(await service.read(sender, entries), { imported: [1] });
  assert.deepEqual(actions.pop(), {
    kind: "check_imports", provider, target_node_id: "paired",
    probes: ["work:12", "work:13"].map((work_id) => ({ work_id, source_url: null, media_ids: [] }))
  });
  assert.deepEqual(marks, [[5, true]]);
  for (const override of [{ frameId: 1 }, { id: "other" }, { origin: "https://other.example" }, { documentId: "" }]) {
    assert.deepEqual(await service.read({ ...sender, ...override }, entries), { imported: [] });
  }
  const blocked = createPageImports(api, async () => {
    target = "local";
    return { result: { type: "import_status", matches: [{ imported: true, media: [] }] } };
  }, () => target, () => assert.fail("stale"));
  assert.deepEqual(await blocked.read(sender, [entries[1]]), { imported: [] });
  revoke();
  assert.deepEqual(await service.read(sender, entries), { imported: [] });
  assert.deepEqual(actions, []);
});

test("mixed media match only the confirmed page and relay, never a gallery option or sibling", async () => {
  fixture();
  const work = "work:12";
  const descriptor = { workExternalId: work, provider, relay: { requests: [{ selected_key: "relay:1" }] } };
  const items = [{ mediaExternalId: work }, ...Array.from({ length: 130 }, (_, i) => ({ mediaExternalId: work + ":page:" + i }))];
  const evidence = await lookupDescriptor(async (action) => {
    const [{ work_id, media_ids }] = action.probes;
    assert.equal(work_id, work);
    assert.ok(media_ids.length <= 128);
    const media = media_ids.flatMap((id, i) => ["work:12:page:129", "relay:1"].includes(id) ? [i] : []);
    return { result: { type: "import_status", matches: [{ imported: true, media }] } };
  }, "local", descriptor, items, page);
  assert.deepEqual(evidence, { imported: true, workId: work, media: new Set(["work:12:page:129", "relay:1"]) });
  assert.equal(await lookupImports(async () => ({ result: { type: "import_status", matches: [
    { imported: true, media: [1] }
  ] } }), "local", provider, [{ media_ids: ["single"] }]), null);
});

test("unavailable preference cannot switch a query to another library, navigation resets toolbar", () => {
  const state = { host_connected: true, preferences: { capture_target_node_id: "nas" },
    nodes: [{ node_id: "local", online: true }, { node_id: "nas", online: false }] };
  assert.equal(captureTarget(state), "");
  const rendered = [];
  const sniffer = new MediaSniffer({ action: { setBadgeText: (v) => rendered.push(v) } });
  sniffer.markImported(5, true);
  sniffer.badge(5, 12, "site");
  sniffer.clearTab(5);
  assert.deepEqual(rendered.map((r) => r.text), ["✓", "✓", ""]);
});

test("tab verification cannot resurrect a check after a permission or node change", async () => {
  const { api } = fixture();
  const marks = [];
  const service = createPageImports(api, async () => ({
    result: { type: "import_status", matches: [{ imported: true, media: [] }] }
  }), () => "same", (_, v) => marks.push(v));
  api.tabs.get = async () => { service.refresh(); return sender.tab; };
  assert.deepEqual(await service.read(sender, [{ href: page, detail: true }]), { imported: [] });
  assert.deepEqual(marks, [false]);
});

test("timeline uses the owner of each item and quality switches use variant identities", async () => {
  fixture();
  const { sanitizeCaptureDescriptor, matchSiteAdapter } = await import("../adapters/registry.js");
  const { applyQualitySelection } = await import("../popup-ui.js");
  const descriptor = sanitizeCaptureDescriptor({ provider, items: Array.from({ length: 35 }, (_, i) => ({
    id: `item-${i}`, workExternalId: `work:${i}`, kind: "video", selectedQualityId: "low",
    qualities: ["low", "high"].map((quality) => ({
      id: quality, label: quality, url: "https://cdn.example/" + quality,
      mediaExternalId: "video:" + quality, source_key: quality
    }))
  })) });
  const evidence = await lookupDescriptor(async ({ probes }) => {
    assert.ok(probes.length <= 32 && probes.flatMap((p) => p.media_ids).length <= 128);
    return { result: { type: "import_status", matches: probes.map((p) => ({
      imported: p.work_id === "work:34", media: p.work_id === "work:34" ? [p.media_ids.indexOf("video:high")] : []
    })) } };
  }, "local", descriptor, descriptor.items, "https://works.example/feed");
  assert.equal(evidence.imported, false);
  assert.equal(evidence.byWork.get("work:0").size, 0);
  const item = descriptor.items.at(-1);
  const found = evidence.byWork.get(item.workExternalId);
  for (const quality of ["low", "high", "low"]) {
    applyQualitySelection(item, quality);
    assert.equal(found.has(item.mediaExternalId), quality === "high");
  }
  registerSiteAdapter({ id: "fragment", provider, matchesUrl: (url) => url.hash === "#item/123" });
  assert.equal(matchSiteAdapter("https://works.example/feed#item/123")?.id, "fragment");
});
