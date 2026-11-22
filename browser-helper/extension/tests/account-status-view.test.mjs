import { uuidv7 } from "../uuidv7.js";
import assert from "node:assert/strict";
import test from "node:test";
import { observeAccountStatus, renderAccountStatus, renderAccountStatusUnavailable } from "../account-status-view.js";
import { accountStatusDocument, descendants } from "./account-status-dom.mjs";
import { liveStatus, statusFrame } from "./account-status-fixtures.mjs";

test("unavailable account status removes prior successful cards and never renders error input", async () => {
  for (const reason of ["unavailable", "disconnected", "stale", "closed", "invalid", "__proto__", "<img src=x>"]) {
    const document = await accountStatusDocument();
    const old = document.createElement("article");
    old.textContent = "Previously saved revision 1 / Confirmed";
    document.getElementById("account-status-list").append(old);
    document.getElementById("account-status-availability").dataset.tone = "positive";
    renderAccountStatusUnavailable(document, reason);
    assert.equal(document.getElementById("account-status-list").children.length, 0);
    assert.equal(document.getElementById("account-status-availability").textContent, "Unavailable");
    assert.equal(document.getElementById("account-status-availability").dataset.tone, "neutral");
    assert.doesNotMatch(document.getElementById("account-status-message").textContent, /<img|__proto__|Confirmed|revision/);
  }
});

test("real popup account cards separate local revision, each delivery and unverified website sign-in", async () => {
  const document = await accountStatusDocument(), frame = statusFrame();
  const binding = frame.bindings[0];
  binding.label = "<img src=x onerror=synthetic> Account";
  binding.members.push({ peer_id: "denied-device", delivery: "denied", current_phase: "ready", confirmed_revision: null });
  assert.equal(renderAccountStatus(document, liveStatus(frame), frame.issued_at_ms), frame.expires_at_ms);
  const cards = document.getElementById("account-status-list");
  assert.equal(cards.children.length, 1);
  assert.equal(descendants(cards, "h3")[0].textContent, binding.label);
  assert.match(cards.textContent, /Saved · revision 9007199254740993/);
  assert.match(cards.textContent, /nas-mainPending/);
  assert.match(cards.textContent, /desktop.2Confirmed/);
  assert.match(cards.textContent, /Confirmed current revision 9007199254740993/);
  assert.match(cards.textContent, /denied-deviceDenied/);
  assert.match(cards.textContent, /Website sign-inUnverified/);
  assert.equal(descendants(cards, "img").length, 0);
  assert.equal(descendants(cards, "button").length, 0, "display does not add collection/retry controls");
  const availability = document.getElementById("account-status-availability");
  assert.equal(availability.textContent, "Live");
  assert.equal(availability.dataset.tone, "neutral", "live transport is not a success light");
});

test("collection saved cannot manufacture local save or member confirmation", async () => {
  const document = await accountStatusDocument(), frame = statusFrame();
  const binding = frame.bindings[0];
  binding.phase = "missing"; binding.saved = false; binding.credential_revision = "0"; binding.sync = "local_only";
  binding.members = [];
  renderAccountStatus(document, liveStatus(frame), frame.issued_at_ms);
  const text = document.getElementById("account-status-list").textContent;
  assert.match(text, /CollectionSavedOn this deviceNot savedDevice syncLocal only/);
  assert.doesNotMatch(text, /Saved · revision|Confirmed/);
  assert.match(text, /Website sign-inUnverified/);
});

test("conflict/deletion are labeled as the delivered local version, separately from pending or confirmed", async () => {
  for (const [phase, description] of [["conflict", "Conflict version"], ["deleted", "Deletion"]]) {
    const document = await accountStatusDocument(), frame = statusFrame(), binding = frame.bindings[0];
    binding.phase = phase; binding.saved = false; binding.collection = phase;
    for (const member of binding.members) member.current_phase = phase;
    renderAccountStatus(document, liveStatus(frame), frame.issued_at_ms);
    const rows = descendants(document.getElementById("account-status-list"), "li");
    assert.match(rows[0].textContent, /nas-mainPending/);
    assert.match(rows[0].textContent, /awaiting confirmation/);
    assert.ok(rows[0].textContent.endsWith(description));
    assert.match(rows[1].textContent, /desktop.2Confirmed/);
    assert.ok(rows[1].textContent.endsWith(description));
  }
});

test("every admitted collection state renders and unavailable/closed/invalid/expired updates remove cards", async () => {
  const document = await accountStatusDocument(), frame = statusFrame();
  for (const collection of ["disabled", "starting", "observing", "collecting", "writing", "saved", "conflict", "deleted", "bootstrapping",
    "permission_required", "page_changed", "page_not_found", "unavailable", "retry_waiting", "rejected", "unconfirmed", "closed"]) {
    frame.bindings[0].collection = collection;
    assert.equal(renderAccountStatus(document, liveStatus(frame), frame.issued_at_ms), frame.expires_at_ms);
    assert.equal(document.getElementById("account-status-list").children.length, 1);
  }
  const invalid = structuredClone(frame); invalid.bindings[0].materials = "secret-must-not-appear";
  for (const view of [{ availability: "closed", frame: { ...frame, host_state: "closed", bindings: [] } },
    { availability: "unavailable", frame: { ...frame, host_state: "unavailable", failure: "resource_exhausted", bindings: [] } },
    liveStatus(invalid), { availability: "live", frame: null }, liveStatus({ ...frame, expires_at_ms: frame.issued_at_ms })]) {
    renderAccountStatus(document, liveStatus(frame), frame.issued_at_ms);
    assert.equal(renderAccountStatus(document, view, frame.issued_at_ms), null);
    assert.equal(document.getElementById("account-status-list").children.length, 0);
    assert.doesNotMatch(document.getElementById("account-status-message").textContent, /secret-must-not-appear/);
  }
  assert.equal(renderAccountStatus(document, liveStatus(frame), frame.expires_at_ms), null);
  assert.match(document.getElementById("account-status-message").textContent, /expired/);
  renderAccountStatus(document, liveStatus({ ...frame, bindings: [] }), frame.issued_at_ms);
  assert.match(document.getElementById("account-status-message").textContent, /No accounts are bound/);
});

function timers() {
  let handle = 0;
  const callbacks = new Map();
  return { callbacks, schedule(callback, ms) { callbacks.set(++handle, { callback, ms }); return handle; },
    unschedule(id) { callbacks.delete(id); },
    fire(ms) {
      const entry = [...callbacks].find(([, value]) => value.ms === ms);
      assert.ok(entry, `scheduled timer for ${ms}ms`);
      callbacks.delete(entry[0]); entry[1].callback();
    } };
}
const settle = async () => { await Promise.resolve(); await Promise.resolve(); await Promise.resolve(); };

test("popup reads only native_status and removes live success on disconnect, expiry or a stalled runtime reply", async () => {
  const document = await accountStatusDocument(), frame = statusFrame(), clock = timers();
  let time = frame.issued_at_ms, state = { connected: true, credential_status: liveStatus(frame) }, resolve;
  const requests = [];
  const runtime = { sendMessage(message) {
    requests.push(message); assert.deepEqual(message, { type: "native_status" });
    return state === undefined ? new Promise((yes) => { resolve = yes; }) : Promise.resolve(state);
  } };
  const stop = observeAccountStatus(document, runtime, { now: () => time, ...clock });
  await settle();
  assert.equal(document.getElementById("account-status-list").children.length, 1);
  state = { connected: false, credential_status: liveStatus(frame) };
  clock.fire(1000); await settle();
  assert.equal(document.getElementById("account-status-list").children.length, 0);
  state = { connected: true, credential_status: liveStatus(frame) };
  clock.fire(1000); await settle();
  state = undefined;
  clock.fire(1000); await settle();
  clock.fire(2000);
  assert.equal(document.getElementById("account-status-list").children.length, 0);
  resolve({ connected: true, credential_status: liveStatus(frame) }); await settle();
  assert.equal(document.getElementById("account-status-list").children.length, 1);
  time = frame.expires_at_ms;
  clock.fire(30000);
  assert.equal(document.getElementById("account-status-list").children.length, 0);
  assert.match(document.getElementById("account-status-message").textContent, /expired/);
  stop();
  assert.equal(clock.callbacks.size, 0);
  assert.equal(requests.length, 4);
});

test("closing the popup cancels its display timers and ignores a late status reply", async () => {
  const document = await accountStatusDocument(), clock = timers();
  let resolve;
  const stop = observeAccountStatus(document, { sendMessage() { return new Promise((yes) => { resolve = yes; }); } }, clock);
  stop();
  resolve({ connected: true, credential_status: liveStatus() }); await settle();
  assert.equal(clock.callbacks.size, 0);
  assert.equal(document.getElementById("account-status-list").children.length, 0);
});

test("the actual popup entry renders Rust facts using only native_status and stops at pagehide", async () => {
  const document = await accountStatusDocument(), clock = timers(), events = new Map(), previous = new Map();
  const globals = { document,
    chrome: new Proxy({ runtime: { async sendMessage(message) {
      assert.deepEqual(message, { type: "native_status" });
      return { connected: true, credential_status: liveStatus() };
    } } }, { get(target, key) { assert.equal(key, "runtime", "status UI must not access credentials, permissions or storage"); return target[key]; } }),
    fetch() { assert.fail("Status UI must not make network requests"); },
    addEventListener(name, callback, options) { assert.equal(name, "pagehide"); assert.deepEqual(options, { once: true }); events.set(name, callback); },
    setTimeout: clock.schedule, clearTimeout: clock.unschedule };
  try {
    for (const [key, value] of Object.entries(globals)) {
      previous.set(key, Object.getOwnPropertyDescriptor(globalThis, key));
      Object.defineProperty(globalThis, key, { configurable: true, writable: true, value });
    }
    await import(`../account-status-popup.js?fixture=${uuidv7()}`);
    await settle();
    assert.match(document.getElementById("account-status-list").textContent, /Saved · revision 9007199254740993/);
    assert.match(document.getElementById("account-status-list").textContent, /Website sign-inUnverified/);
    events.get("pagehide")();
    assert.equal(clock.callbacks.size, 0);
  } finally {
    events.get("pagehide")?.();
    for (const [key, value] of previous) {
      if (value) Object.defineProperty(globalThis, key, value);
      else delete globalThis[key];
    }
  }
});
