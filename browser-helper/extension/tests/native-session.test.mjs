import assert from "node:assert/strict";
import test from "node:test";
import { NativeSession, validateNativeCommand, MAX_REQUESTS } from "../native-session.js";

const now = 1_800_000_000_000;
const page = "http://127.0.0.1:19282/page";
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
  const api = {
    permissions: { async contains(request) { calls.push(["permission", request]); return true; } },
    tabs: { async get(value) { calls.push(["tab", value]); return { ...tab }; },
      async query(query) { calls.push(["query", query]); return [{ ...tab }]; } },
    scripting: { async executeScript(request) { calls.push(["scan", request.target]); return [{ frameId: 0, result: structuredClone(snapshot) }]; } },
    cookies: { async getAllCookieStores() { calls.push(["stores"]); return [{ id: "store-7", tabIds: [7] }]; },
      async getAll(query) { calls.push(["cookies", query]); return [{ name: "synthetic", value: "fixture-only", path: "/" }]; } }
  };
  const session = new NativeSession(api, (frame) => frames.push(frame), { now: () => clock, protocolFailure() { broken++; } });
  return { api, session, calls, frames, snapshot, tab, tick(value) { clock = value; }, broken: () => broken };
}
const error = (frames, code) => assert.deepEqual(frames.at(-1).result, { type: "error", code });

test("native command strict shape and authorization expiry", () => {
  assert.deepEqual(validateNativeCommand(command(), now), command());
  assert.deepEqual(validateNativeCommand(probe(), now), probe());
  assert.deepEqual(validateNativeCommand({ version: 1, type: "cancel", request_id: id() }, now), { version: 1, type: "cancel", request_id: id() });
  for (const value of [null, [], {}, command({ unknown: true }), command({ version: 2 }), command({ include_session: null }),
    command({ tab_id: -1 }), command({ tab_id: 1.2 }), command({ expires_at_ms: now + 300_001 }),
    command({ page_url: `${page}#fragment` }), command({ page_url: "http://user:password@localhost/" }),
    command({ page_url: "file:///tmp/test" }), command({ request_id: "not-a-uuid" }),
    command({ page_url: `https://fixture.invalid/${"a".repeat(17_000)}` })]) {
    assert.throws(() => validateNativeCommand(value, now), { message: "invalid_request" });
  }
  assert.throws(() => validateNativeCommand(command({ expires_at_ms: now }), now), { message: "expired" });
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
    if (during) s.api.scripting.executeScript = async () => { s.tab.url += "2"; return [{ frameId: 0, result: s.snapshot }]; };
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
    s.api.scripting.executeScript = async () => [result];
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
