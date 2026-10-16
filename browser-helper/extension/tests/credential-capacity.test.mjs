import assert from "node:assert/strict";
import { existsSync, readFileSync, readdirSync } from "node:fs";
import test from "node:test";
import { MAX_WATCH_BINDINGS } from "../protocol.js";
import { MAX_CONTROL_BYTES, MAX_NATIVE_BYTES, NativeSession, validateNativeCommand } from "../native-session.js";
import { validateWatchBindings } from "../credential-watch.js";
import { CredentialStatusView, validateCredentialStatus } from "../account-status.js";
import { renderAccountStatus } from "../account-status-view.js";
import { accountStatusDocument, descendants } from "./account-status-dom.mjs";
import { statusFrame, statusId as id } from "./account-status-fixtures.mjs";

const now = 1_800_000_000_000;
const bytes = (value) => Buffer.byteLength(JSON.stringify(value), "utf8");
const command = (bindings) => ({ version: 1, type: "watch_credentials", request_id: id(1), bindings, expires_at_ms: now + 60000 });

function bindingsFor(count) {
  // Read only public source declarations. Account/tab IDs and rule references are
  // synthetic; checking the registered artifact/digest remains the Rust host's job.
  const plugins = new URL("../../../plugins/", import.meta.url);
  const declarations = readdirSync(plugins, { withFileTypes: true }).filter((entry) => entry.isDirectory())
    .map((entry) => entry.name).sort().map((name) => new URL(`${name}/browser-credentials.v1.json`, plugins))
    .filter((path) => existsSync(path)).map((path) => JSON.parse(readFileSync(path, "utf8")));
  assert.equal(declarations.length, 11);
  assert.equal(new Set(declarations.map((declaration) => declaration.provider)).size, 11);
  return Array.from({ length: count }, (_, index) => {
    const declaration = declarations[index % declarations.length];
    assert.equal(declaration.version, 1);
    return { binding_id: id(100 + index), account_id: id(200 + index), tab_id: 10 + index,
      page_url: `${declaration.collection.page_scopes[0].origin}/`,
      rule_ref: { provider: declaration.provider, artifact: `synthetic-${declaration.provider}`, declaration_digest: "a".repeat(64) },
      collection: structuredClone(declaration.collection) };
  });
}

function status(bindings) {
  const frame = statusFrame(now), template = frame.bindings[0];
  frame.bindings = bindings.map((binding, index) => ({ ...structuredClone(template), binding_id: binding.binding_id,
    account_id: binding.account_id, provider: binding.rule_ref.provider, tab_id: binding.tab_id,
    label: `Synthetic ${binding.rule_ref.provider} ${index + 1}` }));
  return frame;
}

function fixture(bindings) {
  const frames = [], calls = [], events = [], timers = new Map();
  const event = () => {
    const listeners = new Set();
    const value = { listeners, addListener(fn) { listeners.add(fn); }, removeListener(fn) { listeners.delete(fn); },
      emit(...args) { for (const fn of [...listeners]) fn(...args); } };
    events.push(value);
    return value;
  };
  const stores = [{ id: "synthetic-store", tabIds: bindings.map((binding) => binding.tab_id) }];
  const api = {
    tabs: { onUpdated: event(), onRemoved: event(), onReplaced: event(), async get(tabId) {
      calls.push("tab"); return { id: tabId, url: bindings.find((binding) => binding.tab_id === tabId)?.page_url };
    } },
    permissions: { onAdded: event(), onRemoved: event(), async contains() { calls.push("permission"); return true; },
      request() { assert.fail("Watch admission must not request permission"); } },
    cookies: { onChanged: event(), async getAllCookieStores() { calls.push("store"); return stores; },
      getAll() { assert.fail("Watch admission must not collect cookies"); } },
    webRequest: { onBeforeRequest: event(), onBeforeSendHeaders: event(), onHeadersReceived: event(), onCompleted: event(), onErrorOccurred: event() },
    scripting: { executeScript() { assert.fail("Watch admission must not inject scripts"); } },
    storage: { local: { set() { assert.fail("Watch must not persist in Chrome"); } } }
  };
  const session = new NativeSession(api, (frame) => {
    if (frame.result?.code === "cancelled") for (const event of events) assert.equal(event.listeners.size, 0);
    frames.push(frame);
  }, { now: () => now, userAgent: () => "Synthetic UA" });
  session.watch.schedule = (fn, delay) => { timers.set(fn, delay); return fn; };
  session.watch.unschedule = (fn) => timers.delete(fn);
  return { api, session, frames, calls, events, timers,
    snapshot: () => frames.filter((frame) => frame.type === "credential_watch").at(-1) };
}

for (const count of [11, 16]) test(`${count} declared bindings retain complete watch and saved-status snapshots and render every account`, async (t) => {
  const bindings = bindingsFor(count), request = command(bindings), frame = status(bindings), f = fixture(bindings);
  t.after(() => f.session.close());
  assert.equal(MAX_WATCH_BINDINGS, 16);
  assert.equal(MAX_CONTROL_BYTES, 32768);
  assert.equal(MAX_NATIVE_BYTES, 557056);
  assert.deepEqual(validateWatchBindings(bindings), bindings);
  assert.deepEqual(validateNativeCommand(request, now).bindings, bindings);
  await f.session.receive(request);
  assert.deepEqual(f.frames[0].result, { type: "watching" });
  assert.equal(f.session.active, undefined);
  assert.deepEqual(f.session.watch.current.bindings.map((binding) => binding.binding_id), bindings.map((binding) => binding.binding_id));
  const expected = bindings.map((binding) => ({ binding_id: binding.binding_id, generation: 1, state: "dirty", reason: "subscribed" }));
  assert.deepEqual(f.snapshot().snapshot, { request_id: request.request_id, sequence: 1, bindings: expected });
  for (const value of [request, frame, f.snapshot()]) assert.ok(bytes(value) <= MAX_CONTROL_BYTES);
  t.diagnostic(`bindings=${count} request_bytes=${bytes(request)} status_bytes=${bytes(frame)} snapshot_bytes=${bytes(f.snapshot().snapshot)} snapshot_frame_bytes=${bytes(f.snapshot())} control_limit_bytes=${MAX_CONTROL_BYTES}`);

  assert.deepEqual(validateCredentialStatus(frame, id(1), now), frame);
  const cache = new CredentialStatusView(id(1));
  assert.equal(cache.accept(frame, now), true);
  cache.read(now).frame.bindings.splice(8);
  assert.deepEqual(cache.read(now), { availability: "live", frame }, "Readers cannot truncate the retained complete snapshot");
  const document = await accountStatusDocument();
  assert.equal(renderAccountStatus(document, cache.read(now), now), frame.expires_at_ms);
  const cards = document.getElementById("account-status-list");
  assert.equal(cards.children.length, count);
  assert.deepEqual(descendants(cards, "h3").map((heading) => heading.textContent), frame.bindings.map((binding) => binding.label));
  for (const [index, card] of cards.children.entries()) {
    assert.ok(card.textContent.includes(`${frame.bindings[index].provider} · ${frame.bindings[index].account_id}`));
    assert.match(card.textContent, /Saved · revision 9007199254740993/);
    assert.match(card.textContent, /Website sign-inUnverified/);
  }
  assert.equal(document.getElementById("account-status-message").textContent, `Trove reports ${count} accounts for this browser.`);

  const changedIndex = bindings.findLastIndex((binding) => binding.collection.collector.capability === "cookies_v1"
    && bindings.filter((other) => other.rule_ref.provider === binding.rule_ref.provider).length === 1);
  assert.ok(changedIndex >= 8);
  const changed = bindings[changedIndex], parameters = changed.collection.collector.parameters;
  const cookie = { name: parameters.names?.[0] ?? changed.collection.fields.find((field) => field.source.kind === "cookie_header").validation.required[0],
    domain: new URL(changed.page_url).hostname, path: "/", storeId: "synthetic-store", hostOnly: true,
    get value() { assert.fail("Watch must not read cookie values"); } };
  f.api.cookies.onChanged.emit({ cookie, removed: true, cause: "overwrite" });
  f.api.cookies.onChanged.emit({ cookie, removed: false, cause: "explicit" });
  assert.deepEqual([...f.timers.values()], [100]);
  f.session.watch.flush();
  expected[changedIndex] = { ...expected[changedIndex], generation: 2, reason: "cookie_changed" };
  assert.deepEqual(f.snapshot().snapshot, { request_id: request.request_id, sequence: 2, bindings: expected });
  const before = f.frames.length;
  f.session.watch.flush();
  assert.equal(f.frames.length, before, "An unchanged watch does not emit a duplicate snapshot");
  f.api.cookies.onChanged.emit({ cookie });
  await f.session.receive({ version: 1, type: "cancel", request_id: request.request_id });
  assert.deepEqual(f.frames.at(-1).result, { type: "error", code: "cancelled" });
  assert.equal(f.session.watch.requestId, undefined);
  assert.equal(f.timers.size, 0);
  for (const event of f.events) assert.equal(event.listeners.size, 0);
});

test("seventeen valid bindings fail watch admission and clear status instead of truncating to sixteen", async (t) => {
  const bindings = bindingsFor(17), request = command(bindings), frame = status(bindings), f = fixture(bindings);
  t.after(() => f.session.close());
  assert.ok(bytes(request) <= MAX_CONTROL_BYTES);
  assert.ok(bytes(frame) <= MAX_CONTROL_BYTES);
  assert.throws(() => validateWatchBindings(bindings));
  assert.throws(() => validateNativeCommand(request, now), { code: "invalid_request" });
  await f.session.receive(request);
  assert.deepEqual(f.frames, [{ version: 1, type: "result", request_id: request.request_id, result: { type: "error", code: "invalid_request" } }]);
  assert.deepEqual(f.calls, []);
  assert.equal(f.session.watch.requestId, undefined);
  for (const event of f.events) assert.equal(event.listeners.size, 0);
  assert.throws(() => validateCredentialStatus(frame, id(1), now));
  const cache = new CredentialStatusView(id(1)), document = await accountStatusDocument();
  assert.equal(cache.accept(status(bindings.slice(0, 16)), now), true);
  renderAccountStatus(document, cache.read(now), now);
  assert.equal(document.getElementById("account-status-list").children.length, 16);
  frame.sequence = 2;
  assert.equal(cache.accept(frame, now), false);
  assert.deepEqual(cache.read(now), { availability: "invalid", frame: null });
  assert.equal(renderAccountStatus(document, { availability: "live", frame }, now), null);
  assert.equal(document.getElementById("account-status-list").children.length, 0);
});
