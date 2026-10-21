import assert from "node:assert/strict";
import test from "node:test";
import { NativeSession, validateNativeCommand, MAX_REQUESTS } from "../native-session.js";
import { registerPageAdapter, resetPageAdapters } from "../page-capture.js";
import { prepareCapture } from "../protocol.js";

const now = 1_800_000_000_000;
const page = "http://127.0.0.1:19282/page";
const documentA = "ABCDEF0123456789ABCDEF0123456789";
const documentB = "FEDCBA9876543210FEDCBA9876543210";
const id = (n = 1) => `00000000-0000-4000-8000-${String(n).padStart(12, "0")}`;
const command = (extra = {}) => ({ version: 1, type: "capture", request_id: id(), page_url: page,
  tab_id: 7, include_session: false, expires_at_ms: now + 10_000, ...extra });
const probe = (n = 1) => ({ version: 1, type: "probe", request_id: id(n), page_url: page, expires_at_ms: now + 10_000 });
const deferred = () => { let resolve, reject; const promise = new Promise((yes, no) => { resolve = yes; reject = no; }); return { promise, resolve, reject }; };
function setup() {
  const calls = [];
  const frames = [];
  let clock = now;
  let broken = 0;
  const snapshot = { url: page, title: "Local fixture", user_agent: "Synthetic native contract", media: [
    { url: "http://127.0.0.1:19282/a.svg", display_name: "A" },
    { url: "https://fixture.invalid/b.svg", display_name: "B" }
  ] };
  const tab = { id: 7, windowId: 2, url: page, incognito: false };
  const document = { id: documentA };
  const api = {
    permissions: { async contains(request) { calls.push(["permission", request]); return true; } },
    tabs: { async get(value) { calls.push(["tab", value]); return { ...tab }; },
      async query(query) { calls.push(["query", query]); return [{ ...tab }]; } },
    scripting: { async executeScript(request) {
      const check = request.injectImmediately === true;
      calls.push([check ? "document" : "scan", request.target]);
      if (check) {
        assert.deepEqual(request.target, { tabId: 7, frameIds: [0] });
        assert.match(request.func.toString(), /href: location.href/);
      }
      return [{ frameId: 0, documentId: document.id, result: check ? { href: tab.url } : structuredClone(snapshot) }];
    } },
    cookies: { async getAllCookieStores() { calls.push(["stores"]); return [{ id: "store-7", tabIds: [7] }]; },
      async getAll(query) { calls.push(["cookies", query]); return [{ name: "synthetic", value: "fixture-only", path: "/" }]; } }
  };
  const session = new NativeSession(api, (frame) => frames.push(frame), { now: () => clock, protocolFailure() { broken++; } });
  return { api, session, calls, frames, snapshot, tab, document, tick(value) { clock = value; }, broken: () => broken };
}
const error = (frames, code) => assert.deepEqual(frames.at(-1).result, { type: "error", code });

test("native command strict shape and authorization expiry", () => {
  assert.deepEqual(validateNativeCommand(command(), now), command());
  assert.deepEqual(validateNativeCommand(probe(), now), probe());
  assert.deepEqual(validateNativeCommand({ version: 1, type: "cancel", request_id: id() }, now), { version: 1, type: "cancel", request_id: id() });
  for (const value of [null, [], {}, command({ unknown: true }), command({ version: 2 }), command({ include_session: null }),
    command({ tab_id: -1 }), command({ tab_id: 1.2 }), command({ expires_at_ms: now + 300_001 }),
    command({ page_url: "https://EXAMPLE.test/" }), command({ page_url: "http://user:password@localhost/" }),
    command({ page_url: "file:///tmp/test" }), command({ request_id: "not-a-uuid" }),
    command({ page_url: `https://fixture.invalid/${"a".repeat(17_000)}` })]) {
    assert.throws(() => validateNativeCommand(value, now), { message: "invalid_request" });
  }
  assert.throws(() => validateNativeCommand(command({ expires_at_ms: now }), now), { message: "expired" });
});

test("explicit selection has a strict bounded provider and canonical candidate URL, retained immutably", () => {
  const selected = { provider: "browser", url: "https://example.test/media.mp4" };
  const value = command({ media_selection: selected });
  const admitted = validateNativeCommand(value, now);
  value.page_url = `${page}2`;
  selected.url += "2";
  assert.equal(admitted.page_url, page);
  assert.equal(admitted.media_selection.url, "https://example.test/media.mp4");
  assert.ok(Object.isFrozen(admitted.media_selection));
  for (const media_selection of [[], "https://example.test/a", {}, { url: selected.url },
    { ...selected, provider: "" }, { ...selected, provider: "bad provider" }, { ...selected, index: 0 },
    { ...selected, url: `${selected.url}#fragment` }, { ...selected, url: "https://EXAMPLE.test/a" },
    { ...selected, url: "https://u:p@example.test/a" }, { ...selected, url: "file:///a" },
    { ...selected, url: `https://example.test/${"a".repeat(16 * 1024)}` }]) {
    assert.throws(() => validateNativeCommand(command({ media_selection }), now), { message: "invalid_request" });
  }
  const large = `https://example.test/${"a".repeat(16_350)}`;
  assert.throws(() => validateNativeCommand(command({ page_url: large,
    media_selection: { provider: "browser", url: large } }), now), { message: "resource_exhausted" });
});

test("full page fragments bind probe and capture; network cookie scopes stay fragment-free", async () => {
  const s = setup(), full = `${page}#show-related`;
  s.snapshot.url = full;
  s.tab.url = full;
  s.api.tabs.query = async () => [s.tab, { ...s.tab, id: 8, url: page }, { ...s.tab, id: 9, url: `${page}#other` }];
  await s.session.receive({ ...probe(), page_url: full });
  assert.deepEqual(s.frames[0].result, { type: "tabs", tabs: [{ id: 7, window_id: 2 }] });
  await s.session.receive(command({ request_id: id(2), page_url: full, include_session: true }));
  assert.equal(s.frames.at(-1).result.capture.page.url, full);
  assert.deepEqual(s.calls.filter(([kind]) => kind === "cookies").map(([, query]) => query.url),
    [page, s.snapshot.media[0].url]);
  for (const changed of [page, `${page}#other`]) {
    const other = setup();
    other.tab.url = full;
    other.snapshot.url = changed;
    await other.session.receive(command({ page_url: full }));
    error(other.frames, "page_changed");
    assert.ok(!other.calls.some(([kind]) => kind === "cookies"));
  }
});

function registerSyntheticAdapters() {
  resetPageAdapters();
  for (const [provider, host, singleOnly] of [
    ["site-single-a", "single-a.example", true],
    ["site-single-b", "single-b.example", true],
    ["site-variants", "variants.example", false],
    ["site-grouped", "grouped.example", false]
  ]) {
    registerPageAdapter({
      provider,
      matchesHost: (candidate) => candidate === host || candidate === `www.${host}`,
      capture: () => null,
      prepare(snapshot, selected, mediaHeaders, captureId, capturedAt, pageHeaders) {
        if (singleOnly && selected.length !== 1) throw new Error(`Choose one ${provider} item.`);
        const capture = prepareCapture(snapshot, selected, mediaHeaders, captureId, capturedAt, pageHeaders);
        return {
          ...capture,
          provider,
          page: { ...capture.page, source_key: snapshot.source_key ?? null },
          media: capture.media.map((item, idx) => ({
            ...item,
            source_key: singleOnly ? "video" : (selected[idx].source_key ?? null)
          }))
        };
      }
    });
  }
}

function siteSetup(provider) {
  registerSyntheticAdapters();
  const s = setup();
  const pages = {
    "site-single-a": "https://www.single-a.example/watch?key=AbC123#show-related",
    "site-single-b": "https://single-b.example/videos/example-AbC123#show-related",
    "site-variants": "https://www.variants.example/profiles/example#quickies/a/AbC123",
    "site-grouped": "https://grouped.example/?p=123#show-related"
  };
  s.tab.url = pages[provider];
  const origin = new URL(s.tab.url).origin;
  const candidates = {
    "site-single-a": [
      { url: `${origin}/preview.mp4`, display_name: "not selected" },
      { url: `${origin}/get_media?s=synthetic`, display_name: "Selected original endpoint" },
      { url: "https://cdn.invalid/master.m3u8", display_name: "HLS" }
    ],
    "site-single-b": [
      { url: `${origin}/preview.mp4`, display_name: "Preview" },
      { url: `${origin}/api/videos/123/original-video-config`, display_name: "Original" }
    ],
    "site-variants": ["low", "high", "hls"].map((kind) => ({ url: `${origin}/${kind}.${kind === "hls" ? "m3u8" : "mp4"}`,
      display_name: kind, source_key: `video:${kind}` })),
    "site-grouped": [
      { url: `${origin}/image.jpg`, display_name: "Image", source_key: "attachment:4" },
      { url: "https://share.example/abcd1234efgh", display_name: "Share", source_key: "share:abcd1234efgh" }
    ]
  };
  Object.assign(s.snapshot, { provider, url: s.tab.url, media: candidates[provider],
    source_key: provider === "site-variants" ? "site-variants:video:AbC123" : "site-grouped:post:123" });
  s.selected = s.snapshot.media[1];
  s.request = () => command({ page_url: s.tab.url, include_session: true,
    media_selection: { provider, url: s.selected.url } });
  return s;
}

test("Browser provider multi-candidate scans select one original fact before collecting headers and preparing Capture", async () => {
  for (const provider of ["site-single-a", "site-single-b", "site-variants", "site-grouped"]) {
    const variants = provider === "site-variants" ? ["low", "high", "hls"] : [null];
    for (const variant of variants) {
      const s = siteSetup(provider);
      if (variant) s.selected = s.snapshot.media.find((item) => item.source_key === `video:${variant}`);
      await s.session.receive(s.request());
      const { capture } = s.frames[0].result;
      assert.ok(capture, provider);
      assert.equal(capture.provider, provider);
      assert.equal(capture.page.url, s.tab.url);
      assert.equal(capture.capture_id, id());
      assert.equal(capture.captured_at_ms, now);
      assert.equal(capture.expires_at_ms, now + 10_000);
      assert.equal(capture.media.length, 1);
      assert.equal(capture.media[0].url, s.selected.url);
      assert.equal(capture.media[0].display_name, s.selected.display_name);
      assert.equal(capture.media[0].source_key, ["site-single-a", "site-single-b"].includes(provider) ? "video" : s.selected.source_key);
      assert.equal(s.calls.filter(([kind]) => kind === "scan").length, 1);
      const pageUrl = new URL(s.tab.url); pageUrl.hash = "";
      const cookieUrls = [pageUrl.href, ...(new URL(s.selected.url).origin === pageUrl.origin ? [s.selected.url] : [])];
      assert.deepEqual(s.calls.filter(([kind]) => kind === "cookies").map(([, query]) => query),
        cookieUrls.map((url) => ({ url, storeId: "store-7" })));
      assert.equal(s.session.active, undefined);
    }
  }
});

test("missing, duplicate, foreign-provider and stale signed selections fail before any header read", async () => {
  for (const mutation of ["missing", "duplicate", "provider", "signature"]) {
    const s = siteSetup("site-single-b"), request = s.request();
    if (mutation === "missing") s.snapshot.media = [s.snapshot.media[0]];
    if (mutation === "duplicate") s.snapshot.media.push({ ...s.selected, display_name: "duplicate", source_key: "other" });
    if (mutation === "provider") request.media_selection.provider = "site-single-a";
    if (mutation === "signature") request.media_selection.url += "?signature=expired";
    await s.session.receive(request);
    error(s.frames, "capture_failed");
    assert.ok(!s.calls.some(([kind]) => ["cookies", "stores"].includes(kind)), mutation);
    assert.equal(s.session.active, undefined);
  }
});

test("unselected multi-candidate site adapters keep their original explicit-selection requirements", async () => {
  for (const provider of ["site-single-a", "site-single-b", "site-variants", "site-grouped"]) {
    const s = siteSetup(provider), request = s.request();
    delete request.media_selection;
    await s.session.receive(request);
    if (["site-single-a", "site-single-b"].includes(provider)) error(s.frames, "capture_failed");
    else assert.equal(s.frames[0].result.capture.media.length, s.snapshot.media.length);
  }
});

test("selected DOM work is still joined before cancellation and cannot start header reads", async () => {
  const s = siteSetup("site-single-b"), started = deferred(), scan = deferred();
  s.api.scripting.executeScript = () => { started.resolve(); return scan.promise; };
  const done = s.session.receive(s.request());
  await started.promise;
  const cancel = s.session.receive({ version: 1, type: "cancel", request_id: id() });
  assert.ok(s.session.active);
  assert.deepEqual(s.frames, []);
  scan.resolve([{ frameId: 0, result: s.snapshot }]);
  await Promise.all([done, cancel]);
  error(s.frames, "cancelled");
  assert.ok(!s.calls.some(([kind]) => ["cookies", "stores"].includes(kind)));
  assert.equal(s.session.active, undefined);
});

test("an original-config failure does not choose a preview or perform another scan", async () => {
  const s = siteSetup("site-single-b");
  s.api.cookies.getAll = async (query) => {
    s.calls.push(["cookies", query]);
    if (query.url === s.selected.url) throw new Error("synthetic-private-data");
    return [];
  };
  await s.session.receive(s.request());
  error(s.frames, "capture_failed");
  assert.equal(s.calls.filter(([kind]) => kind === "scan").length, 1);
  assert.ok(s.calls.filter(([kind]) => kind === "cookies").every(([, query]) => query.url !== s.snapshot.media[0].url));
  assert.ok(!JSON.stringify(s.frames).includes("synthetic-private-data"));
});

test("selected capture defers cancel, expiry and close until the selected cookie promise actually settles", async () => {
  for (const mode of ["cancel", "expired", "close", "navigation", "permission", "store"]) {
    const s = siteSetup("site-single-b"), started = deferred(), pending = deferred();
    const request = s.request();
    let permitted = true, storeId = "store-7";
    s.api.permissions.contains = async () => permitted;
    s.api.cookies.getAllCookieStores = async () => [{ id: storeId, tabIds: [7] }];
    s.api.cookies.getAll = (query) => {
      s.calls.push(["cookies", query]);
      if (query.url !== s.selected.url) return Promise.resolve([]);
      started.resolve(); return pending.promise;
    };
    let finished = false;
    const done = s.session.receive(request).then(() => { finished = true; });
    await started.promise;
    const stopping = mode === "close" ? s.session.close()
      : mode === "cancel" ? s.session.receive({ version: 1, type: "cancel", request_id: id() }) : done;
    if (mode === "expired") s.tick(now + 10_000);
    if (mode === "navigation") s.tab.url = s.tab.url.replace("#show-related", "#changed");
    if (mode === "permission") permitted = false;
    if (mode === "store") storeId = "store-8";
    await Promise.resolve();
    assert.equal(finished, false, mode);
    assert.ok(s.session.active);
    assert.deepEqual(s.frames, []);
    if (mode === "cancel") {
      await s.session.receive(command({ request_id: id(2) }));
      error(s.frames, "busy");
    }
    pending.resolve([{ name: "fixture", value: "synthetic-only", path: "/" }]);
    await Promise.all([done, stopping]);
    assert.equal(finished, true);
    assert.equal(s.session.active, undefined);
    if (mode === "close") assert.deepEqual(s.frames, []);
    else error(s.frames, ({ cancel: "cancelled", expired: "expired", navigation: "page_changed",
      permission: "permission_required", store: "page_changed" })[mode]);
    assert.equal(s.calls.filter(([kind]) => kind === "cookies").length, 2);
  }
});

test("selected capture rejects an ambiguous tab store without collecting any cookies", async () => {
  const s = siteSetup("site-single-b");
  s.api.cookies.getAllCookieStores = async () => [{ id: "one", tabIds: [7] }, { id: "two", tabIds: [7] }];
  await s.session.receive(s.request());
  error(s.frames, "capture_failed");
  assert.equal(s.session.lastFailure, "cookie_store");
  assert.ok(!s.calls.some(([kind]) => kind === "cookies"));
});

test("R1: capture requires the scanner's actual valid top-frame Chrome documentId", async () => {
  for (const documentId of [undefined, null, "", "0".repeat(32), id(), documentA.toLowerCase(), "not-a-document"]) {
    const s = siteSetup("site-single-b"), execute = s.api.scripting.executeScript;
    s.api.scripting.executeScript = async (request) => {
      const results = await execute(request);
      if (!request.injectImmediately) results[0].documentId = documentId;
      return results;
    };
    await s.session.receive(s.request());
    error(s.frames, "capture_failed");
    assert.ok(!s.calls.some(([kind]) => ["cookies", "stores"].includes(kind)));
  }
});

test("R1: same-URL reload after the scan rejects before headers, including session-free capture", async () => {
  for (const include_session of [false, true]) {
    const s = siteSetup("site-single-b"), execute = s.api.scripting.executeScript;
    s.api.scripting.executeScript = async (request) => {
      const results = await execute(request);
      if (!request.injectImmediately) s.document.id = documentB;
      return results;
    };
    await s.session.receive({ ...s.request(), include_session });
    error(s.frames, "page_changed");
    assert.equal(s.calls.filter(([kind]) => kind === "scan").length, 1);
    assert.ok(!s.calls.some(([kind]) => ["cookies", "stores"].includes(kind)));
    assert.equal(s.tab.url, s.request().page_url);
  }
});

test("R1: href-only rechecks reject invalid frame/document results and the full fragment mismatch", async () => {
  for (const result of [[], [{ frameId: 1, documentId: documentA, result: { href: page } }],
    [{ frameId: 0, result: { href: page } }],
    [{ frameId: 0, documentId: documentA.toLowerCase(), result: { href: page } }],
    [{ frameId: 0, documentId: documentA, result: { href: `${page}#other` } }]]) {
    const s = setup(), execute = s.api.scripting.executeScript;
    s.api.scripting.executeScript = async (request) => request.injectImmediately ? result : execute(request);
    await s.session.receive(command({ include_session: true }));
    error(s.frames, result[0]?.result?.href === `${page}#other` ? "page_changed" : "capture_failed");
    assert.ok(!s.calls.some(([kind]) => ["cookies", "stores"].includes(kind)));
  }
});

test("R1: page/selected-cookie deferred document replacement joins the read then rejects without later material", async () => {
  for (const stage of ["page", "selected"]) {
    const s = siteSetup("site-single-b"), pending = deferred(), started = deferred();
    const selected = stage === "selected";
    s.api.cookies.getAll = (query) => {
      s.calls.push(["cookies", query]);
      if ((query.url === s.selected.url) !== selected) return Promise.resolve([]);
      started.resolve(); return pending.promise;
    };
    let finished = false;
    const done = s.session.receive(s.request()).then(() => { finished = true; });
    await started.promise;
    s.document.id = documentB;
    await Promise.resolve();
    assert.equal(finished, false);
    assert.ok(s.session.active);
    assert.deepEqual(s.frames, []);
    pending.resolve([]);
    await done;
    error(s.frames, "page_changed");
    assert.equal(s.calls.filter(([kind]) => kind === "cookies").length, selected ? 2 : 1);
    assert.equal(s.session.active, undefined);
  }
});

test("R1: observed store A→B or A→B→A after page cookies stops before the selected-cookie read", async () => {
  for (const restore of [false, true]) {
    const s = siteSetup("site-single-b"), pending = deferred(), started = deferred();
    let current = "store-7", observedChange = false;
    s.api.cookies.getAllCookieStores = async () => {
      const value = current;
      if (value === "store-8") {
        observedChange = true;
        if (restore) current = "store-7";
      }
      return [{ id: value, tabIds: [7] }];
    };
    s.api.cookies.getAll = (query) => {
      s.calls.push(["cookies", query]);
      if (query.url !== s.selected.url) { started.resolve(); return pending.promise; }
      // The old path could read this second material while B was current, then accept A again.
      if (restore) current = "store-7";
      return Promise.resolve([]);
    };
    const done = s.session.receive(s.request());
    await started.promise;
    current = "store-8";
    pending.resolve([]);
    await done;
    error(s.frames, "page_changed");
    assert.equal(observedChange, true);
    assert.equal(s.calls.filter(([kind]) => kind === "cookies").length, 1);
    assert.equal(current, restore ? "store-7" : "store-8");
    assert.equal(s.session.active, undefined);
  }
});

test("R1: each item's store/document/tab/permission precheck blocks a changed scope before cookies", async () => {
  for (const mode of ["store", "document", "tab", "permission"]) {
    const s = siteSetup("site-single-b");
    let stores = 0, permitted = true;
    s.api.permissions.contains = async () => permitted;
    s.api.cookies.getAllCookieStores = async () => {
      if (++stores > 1) {
        if (mode === "document") s.document.id = documentB;
        if (mode === "tab") s.tab.url += "-changed";
        if (mode === "permission") permitted = false;
      }
      return [{ id: mode === "store" && stores > 1 ? "store-8" : "store-7", tabIds: [7] }];
    };
    await s.session.receive(s.request());
    error(s.frames, mode === "permission" ? "permission_required" : "page_changed");
    assert.ok(!s.calls.some(([kind]) => kind === "cookies"), mode);
  }
});

test("R1: the final top-frame check still rejects a session-free capture after all item checks", async () => {
  const baseline = setup();
  await baseline.session.receive(command());
  assert.equal(baseline.frames[0].result.type, "capture");
  const checks = baseline.calls.filter(([kind]) => kind === "document").length;
  assert.ok(checks >= baseline.snapshot.media.length + 2);
  const s = setup(), execute = s.api.scripting.executeScript;
  let current = 0;
  s.api.scripting.executeScript = (request) => {
    if (request.injectImmediately && ++current === checks) s.document.id = documentB;
    return execute(request);
  };
  await s.session.receive(command());
  error(s.frames, "page_changed");
  assert.ok(!s.calls.some(([kind]) => ["cookies", "stores"].includes(kind)));
});

test("R1: deferred href-only rechecks retain actual join for cancel/deadline/close", { timeout: 5_000 }, async () => {
  for (const mode of ["cancel", "expired", "close"]) {
    const s = siteSetup("site-single-b"), execute = s.api.scripting.executeScript;
    const pending = deferred(), started = deferred();
    s.api.scripting.executeScript = (request) => {
      if (request.injectImmediately) { started.resolve(); return pending.promise; }
      return execute(request);
    };
    let finished = false;
    const done = s.session.receive(s.request()).then(() => { finished = true; });
    await started.promise;
    const stopping = mode === "close" ? s.session.close()
      : mode === "cancel" ? s.session.receive({ version: 1, type: "cancel", request_id: id() }) : done;
    if (mode === "expired") s.tick(now + 10_000);
    await Promise.resolve();
    assert.equal(finished, false);
    assert.ok(s.session.active);
    assert.deepEqual(s.frames, []);
    pending.resolve([{ frameId: 0, documentId: documentA, result: { href: s.tab.url } }]);
    await Promise.all([done, stopping]);
    if (mode === "close") assert.deepEqual(s.frames, []);
    else error(s.frames, mode === "cancel" ? "cancelled" : "expired");
    assert.equal(s.session.active, undefined);
    assert.ok(!s.calls.some(([kind]) => ["cookies", "stores"].includes(kind)));
  }
});

test("the explicit single-media ingress bound rejects oversize without reducing the generic Capture budget", async () => {
  for (const selected of [false, true]) {
    const s = setup();
    s.snapshot.media = [{ ...s.snapshot.media[0], url: `http://127.0.0.1:19282/${"a".repeat(8500)}` }];
    s.snapshot.user_agent = "a".repeat(4000);
    s.api.cookies.getAll = async () => [{ name: "fixture", value: "a".repeat(28_000), path: "/" }];
    await s.session.receive(command({ include_session: true,
      ...(selected ? { media_selection: { provider: "browser", url: s.snapshot.media[0].url } } : {}) }));
    if (selected) error(s.frames, "resource_exhausted");
    else assert.equal(s.frames[0].result.type, "capture");
  }
});

test("probe returns only exact tab identities, with no DOM or cookies", async () => {
  const s = setup();
  s.api.tabs.query = async () => [s.tab, { ...s.tab, id: 8, url: `${page}2` }, { ...s.tab, id: 9, incognito: true },
    { ...s.tab, id: 10, pendingUrl: `${page}2` }];
  await s.session.receive(probe());
  assert.deepEqual(s.frames, [{ version: 1, type: "result", request_id: id(), result: { type: "tabs", tabs: [{ id: 7, window_id: 2 }] } }]);
  assert.ok(s.calls.every(([kind]) => kind === "permission"));
});

test("capture uses exact tab and original Capture, clamps deadline and never reads cookies by default", async () => {
  const s = setup();
  await s.session.receive(command());
  const frame = s.frames[0];
  assert.equal(frame.result.type, "capture");
  assert.equal(frame.result.capture.capture_id, id());
  assert.equal(frame.result.capture.page.url, page);
  assert.equal(frame.result.capture.expires_at_ms, now + 10_000);
  assert.equal(frame.result.capture.media.length, 2);
  assert.deepEqual(frame, { version: 1, type: "result", request_id: id(), result: { type: "capture", capture: {
    version: 1, capture_id: id(), provider: "browser", captured_at_ms: now, expires_at_ms: now + 10_000,
    page: { url: page, title: "Local fixture", source_key: null,
      headers: { origin: "http://127.0.0.1:19282", values: [{ name: "user-agent", value: "Synthetic native contract" }] } },
    media: [{ url: "http://127.0.0.1:19282/a.svg", display_name: "A", source_key: null,
      headers: { origin: "http://127.0.0.1:19282", values: [{ name: "user-agent", value: "Synthetic native contract" }] } },
    { url: "https://fixture.invalid/b.svg", display_name: "B", source_key: null,
      headers: { origin: "https://fixture.invalid", values: [{ name: "user-agent", value: "Synthetic native contract" }] } }]
  } } });
  assert.equal(s.session.lastFailure, null);
  assert.equal(s.calls.filter(([kind]) => kind === "scan").length, 1);
  assert.ok(s.calls.filter(([kind]) => kind === "tab").every(([, tab]) => tab === 7));
  assert.ok(!s.calls.some(([kind]) => kind === "cookies" || kind === "stores"));
  assert.equal(s.session.active, undefined);
  await s.session.close();
});

test("granted session capture reads only same-origin URLs from the actual tab store", async () => {
  const s = setup();
  await s.session.receive(command({ include_session: true }));
  assert.deepEqual(s.calls.filter(([kind]) => kind === "cookies").map(([, request]) => request), [
    { url: page, storeId: "store-7" }, { url: "http://127.0.0.1:19282/a.svg", storeId: "store-7" }
  ]);
  const { capture } = s.frames[0].result;
  assert.ok(capture.page.headers.values.some((header) => header.name === "cookie"));
  assert.ok(capture.media[0].headers.values.some((header) => header.name === "cookie"));
  assert.ok(capture.media[1].headers.values.every((header) => header.name !== "cookie"));
});

test("missing permission is terminal before any page or cookie API", async () => {
  for (const value of [probe(), command(), command({ include_session: true })]) {
    const s = setup();
    s.api.permissions.contains = async () => false;
    await s.session.receive(value);
    error(s.frames, "permission_required");
    assert.deepEqual(s.calls, []);
  }
});

test("page navigation before or during collection never accepts another document", async () => {
  for (const during of [false, true]) {
    const s = setup();
    if (during) s.api.scripting.executeScript = async () => { s.tab.url += "2"; return [{ frameId: 0, documentId: documentA, result: s.snapshot }]; };
    else s.tab.pendingUrl = `${page}2`;
    await s.session.receive(command());
    error(s.frames, "page_changed");
    assert.ok(!s.calls.some(([kind]) => kind === "cookies"));
  }
});

test("wrong injected frame or snapshot URL and no media are rejected", async () => {
  for (const result of [{ frameId: 1, result: {} }, { frameId: 0, result: { url: `${page}2` } },
    { frameId: 0, result: { url: page, media: [] } }]) {
    const s = setup();
    const execute = s.api.scripting.executeScript;
    s.api.scripting.executeScript = async (request) => request.injectImmediately ? execute(request) : [{ documentId: documentA, ...result }];
    await s.session.receive(command());
    error(s.frames, result.frameId === 1 ? "capture_failed" : result.result.url !== page ? "page_changed" : "no_media");
  }
});

test("cancel waits for the actual in-flight script before terminal and preserves busy", async () => {
  const s = setup();
  const started = deferred();
  const script = deferred();
  s.api.scripting.executeScript = () => { started.resolve(); return script.promise; };
  const done = s.session.receive(command({ include_session: true }));
  await started.promise;
  const cancel = s.session.receive({ version: 1, type: "cancel", request_id: id() });
  await s.session.receive(command({ request_id: id(2) }));
  error(s.frames, "busy");
  assert.equal(s.frames.length, 1);
  assert.ok(s.session.active);
  script.resolve([{ frameId: 0, result: s.snapshot }]);
  await Promise.all([done, cancel]);
  error(s.frames, "cancelled");
  assert.equal(s.frames.length, 2);
  assert.ok(!s.calls.some(([kind]) => kind === "cookies" || kind === "stores"));
  assert.equal(s.session.active, undefined);
});

test("disconnect joins an active cookie read and cannot send or replay its capture", async () => {
  const s = setup();
  const started = deferred();
  const cookies = deferred();
  s.api.cookies.getAll = () => { started.resolve(); return cookies.promise; };
  const done = s.session.receive(command({ include_session: true }));
  await started.promise;
  let closed = false;
  const close = s.session.close().then(() => { closed = true; });
  await Promise.resolve();
  assert.equal(closed, false);
  assert.ok(s.session.active);
  cookies.resolve([{ name: "fixture", value: "synthetic", path: "/" }]);
  await Promise.all([close, done]);
  assert.equal(closed, true);
  assert.equal(s.session.active, undefined);
  assert.deepEqual(s.frames, []);
  await s.session.receive(command({ request_id: id(2) }));
  assert.deepEqual(s.frames, []);
});

test("deadline expiration during actual script completion prevents acceptance", async () => {
  const s = setup();
  s.api.scripting.executeScript = async () => { s.tick(now + 10_000); return [{ frameId: 0, result: s.snapshot }]; };
  await s.session.receive(command());
  error(s.frames, "expired");
});

test("duplicates never execute twice or impersonate the admitted terminal", async () => {
  const s = setup();
  await s.session.receive(command());
  await s.session.receive(command());
  assert.equal(s.calls.filter(([kind]) => kind === "scan").length, 1);
  assert.equal(s.frames.length, 1);
  assert.equal(s.broken(), 1);
  assert.equal(s.session.closed, true);
});

test("permission revocation after scan and partitioned cookies never accept", async () => {
  const s = setup();
  let permits = 0;
  s.api.permissions.contains = async () => ++permits === 1;
  await s.session.receive(command());
  error(s.frames, "permission_required");
  const other = setup();
  other.api.cookies.getAll = async () => [{ name: "fixture", value: "synthetic", path: "/", partitionKey: { topLevelSite: "https://fixture.invalid" } }];
  await other.session.receive(command({ include_session: true }));
  error(other.frames, "capture_failed");
});

test("bounded operation history and tab inventory reject excess without new reads", async () => {
  const s = setup();
  for (let n = 1; n <= MAX_REQUESTS; n++) await s.session.receive(probe(n));
  const count = s.calls.length;
  await s.session.receive(probe(MAX_REQUESTS + 1));
  error(s.frames, "busy");
  assert.equal(s.calls.length, count);
  const other = setup();
  other.api.tabs.query = async () => Array.from({ length: 129 }, (_, i) => ({ ...other.tab, id: i }));
  await other.session.receive(probe());
  error(other.frames, "capture_failed");
});

test("arbitrary API errors are redacted and malformed frames close the port", async () => {
  const s = setup();
  s.api.scripting.executeScript = async () => { throw new Error("private-cookie=secret"); };
  await s.session.receive(command());
  error(s.frames, "capture_failed");
  assert.ok(!JSON.stringify(s.frames).includes("secret"));
  await s.session.receive({ version: 1, type: "capture", request_id: "bad" });
  assert.equal(s.broken(), 1);
  assert.equal(s.session.closed, true);
});


test("a malformed frame with the active ID closes the port without an early terminal", async () => {
  const s = setup();
  const started = deferred();
  const script = deferred();
  s.api.scripting.executeScript = () => { started.resolve(); return script.promise; };
  const done = s.session.receive(command());
  await started.promise;
  let finished = false;
  const malformed = s.session.receive({ ...command(), surprise: true }).then(() => { finished = true; });
  await Promise.resolve();
  assert.equal(finished, false);
  assert.equal(s.broken(), 1);
  assert.equal(s.session.closed, true);
  assert.deepEqual(s.frames, []);
  script.resolve([{ frameId: 0, result: s.snapshot }]);
  await Promise.all([done, malformed]);
  assert.equal(finished, true);
  assert.equal(s.session.active, undefined);
  assert.deepEqual(s.frames, []);
});

test("completed failures retain one fixed status category without changing native error frames", async () => {
  for (const [stage, diagnostic, wireCode, request] of [
    ["permission", "permission_api", "capture_failed", command()],
    ["tab", "tab_lookup_api", "page_not_found", command()],
    ["query", "tab_query_api", "capture_failed", probe()],
    ["scan", "page_script_api", "capture_failed", command()]
  ]) {
    const s = setup();
    const unknown = { get code() { assert.fail("Do not inspect arbitrary error codes"); },
      get message() { assert.fail("Do not inspect arbitrary error messages"); },
      get stack() { assert.fail("Do not inspect arbitrary error stacks"); } };
    const fail = async () => { throw unknown; };
    if (stage === "permission") s.api.permissions.contains = fail;
    if (stage === "tab") s.api.tabs.get = fail;
    if (stage === "query") s.api.tabs.query = fail;
    if (stage === "scan") s.api.scripting.executeScript = fail;
    assert.equal(s.session.lastFailure, null);
    await s.session.receive(request);
    assert.deepEqual(s.frames, [{ version: 1, type: "result", request_id: id(), result: { type: "error", code: wireCode } }]);
    assert.equal(s.session.active, undefined);
    assert.equal(s.session.lastFailure, diagnostic);
    await Promise.resolve();
    assert.equal(s.session.lastFailure, diagnostic, "Completed failure remains available to a later popup");
    await s.session.close();
    assert.equal(s.session.lastFailure, null);
  }
});

test("a new admitted request clears the old category before the actual promise drains", async () => {
  const s = setup();
  s.api.permissions.contains = async () => false;
  await s.session.receive(command());
  assert.equal(s.session.lastFailure, "permission_required");
  const started = deferred(), permission = deferred();
  s.api.permissions.contains = () => { started.resolve(); return permission.promise; };
  const run = s.session.receive(command({ request_id: id(2) }));
  await started.promise;
  assert.equal(s.session.lastFailure, null);
  assert.ok(s.session.active);
  permission.resolve(true);
  await run;
  assert.equal(s.frames.at(-1).result.type, "capture");
  assert.equal(s.session.lastFailure, null);
  await s.session.close();
});

test("cancel, deadline and close dominate a late API rejection while preserving actual drain", async () => {
  for (const mode of ["cancel", "expired", "close"]) {
    const s = setup(), started = deferred(), script = deferred();
    s.api.scripting.executeScript = () => { started.resolve(); return script.promise; };
    const run = s.session.receive(command());
    await started.promise;
    let drained = false;
    const stopping = mode === "close" ? s.session.close()
      : mode === "cancel" ? s.session.receive({ version: 1, type: "cancel", request_id: id() }) : run;
    void stopping.then(() => { drained = true; });
    if (mode !== "close") s.tick(now + 10_000);
    await Promise.resolve();
    assert.equal(drained, false);
    assert.ok(s.session.active);
    assert.equal(s.session.lastFailure, null);
    assert.deepEqual(s.frames, []);
    script.reject(new Error("synthetic-private-cookie=must-not-escape"));
    await Promise.all([run, stopping]);
    assert.equal(drained, true);
    assert.equal(s.session.active, undefined);
    assert.equal(s.session.lastFailure, mode === "close" ? null : mode === "cancel" ? "cancelled" : "expired");
    assert.deepEqual(s.frames, mode === "close" ? [] : [{ version: 1, type: "result", request_id: id(),
      result: { type: "error", code: mode === "cancel" ? "cancelled" : "expired" } }]);
    await s.session.close();
    assert.equal(s.session.lastFailure, null);
  }
});

test("every protocol shutdown clears an earlier completed failure", async () => {
  for (const mode of ["malformed", "duplicate", "send"]) {
    const s = setup();
    s.api.permissions.contains = async () => false;
    await s.session.receive(command());
    assert.equal(s.session.lastFailure, "permission_required");
    if (mode === "malformed") await s.session.receive({ type: "invalid-frame" });
    if (mode === "duplicate") await s.session.receive(command());
    if (mode === "send") {
      s.session.send = () => { throw new Error("synthetic-private-transport-error"); };
      await s.session.receive(command({ request_id: id(2), unknown: true }));
    }
    assert.equal(s.session.closed, true);
    assert.equal(s.session.lastFailure, null);
    assert.equal(s.broken(), 1);
  }
});
