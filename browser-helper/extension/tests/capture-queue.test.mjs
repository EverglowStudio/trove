import assert from "node:assert/strict";
import test from "node:test";
import { ENDPOINT, prepareCapture } from "../protocol.js";
import { CAPTURE_TTL_MS, CaptureQueue, MAX_HANDOFFS, MAX_HANDOFF_BYTES, prepareHandoffs } from "../capture-queue.js";
import { registerPageAdapter, resetPageAdapters } from "../page-capture.js";

// Source-only HTTP controller contracts. Only fetch, time and browser-memory
// persistence are fixtures: production prepareHandoffs/CaptureQueue/submitCapture
// run unchanged. An HTTP receipt is never treated as a Rust job or download result.
const START = 1_000_000;
const pairing = { token: "synthetic-memory-only-capture-token", expires_at_ms: START + 3_600_000 };
const id = (number) => `00000000-0000-7000-8000-${String(number).padStart(12, "0")}`;
const signal = () => new AbortController().signal;
const deliveries = (http) => http.mock.calls.map(({ arguments: [, { method, body }] }) =>
  [method, body && JSON.parse(body).capture_id]);

function fixture(count, firstId = 1, now = START) {
  const snapshot = { url: "https://fixture.invalid/page", title: "Fixture", media:
    Array.from({ length: count }, (_, index) => ({ url: `https://fixture.invalid/file-${index}`, display_name: `File ${index}` })) };
  const headers = { page: [{ name: "user-agent", value: "fixture" }],
    media: snapshot.media.map((_, index) => [{ name: "cookie", value: `fixture-file=${index}` }]) };
  let next = firstId;
  return { snapshot, headers, entries: prepareHandoffs(snapshot, snapshot.media.map((_, index) => index),
    headers, true, now, () => id(next++)) };
}

function memory() {
  const state = { time: START, saved: undefined, fail: false };
  const open = () => new CaptureQueue({ journal: state.saved, now: () => state.time, persist: async (journal) => {
    if (state.fail) throw new Error("synthetic storage failure");
    state.saved = structuredClone(journal);
  } });
  return { state, open };
}

function receipt(options, state = "accepted") {
  const body = JSON.parse(options.body);
  return new Response(JSON.stringify({ version: 1, capture_id: body.capture_id, page_id: `page:${"a".repeat(64)}`, state,
    media_ids: body.media.map((_, index) => `media:${String(index).padStart(64, "0")}`), expires_at_ms: body.expires_at_ms }), { status: 202 });
}

function assertPost(url, options) {
  assert.equal(url, ENDPOINT);
  assert.equal(options.method, "POST");
  assert.equal(options.redirect, "error");
  assert.equal(options.credentials, "omit");
  assert.equal(options.cache, "no-store");
  assert.equal(options.headers.authorization, `Bearer ${pairing.token}`);
  assert.equal(options.headers["content-type"], "application/json");
  assert.ok(options.signal instanceof AbortSignal);
}

test("generic selection sends independent original envelopes with exactly its own media headers", async (t) => {
  const { entries, headers } = fixture(3);
  const { state, open } = memory();
  const queue = open();
  await queue.enqueue(entries);
  const sent = [];
  t.mock.method(globalThis, "fetch", async (url, options) => {
    assertPost(url, options);
    const capture = JSON.parse(options.body);
    assert.equal(capture.media.length, 1);
    const index = sent.length;
    assert.equal(capture.capture_id, id(index + 1));
    assert.deepEqual(capture.page.headers.values, headers.page);
    assert.deepEqual(capture.media[0].headers.values, headers.media[index]);
    assert.equal(capture.expires_at_ms, START + CAPTURE_TTL_MS);
    assert.equal(options.body, entries[index].body);
    assert.equal(state.saved.entries[index].body, options.body);
    assert.equal(state.saved.entries[index].state, "unknown", "checkpoint precedes HTTP dispatch");
    sent.push(options.body);
    return receipt(options);
  });
  await queue.send(pairing, signal());
  assert.equal(sent.length, 3);
  assert.deepEqual(queue.entries.map((entry) => entry.state), ["accepted", "accepted", "accepted"]);
  assert.ok(queue.entries.every((entry) => !Object.hasOwn(entry, "body")), "UI projection excludes envelopes and credentials");
  assert.ok(state.saved.entries.every((entry) => entry.body === null), "known receipts no longer need sensitive retry material");
});

test("a second POST transport failure keeps the first accepted, second unknown and third unsent across reopen", async (t) => {
  const { state, open } = memory();
  const queue = open();
  const { entries } = fixture(3);
  await queue.enqueue(entries);
  const calls = [];
  t.mock.method(globalThis, "fetch", async (url, options) => {
    assertPost(url, options);
    calls.push(options.body);
    if (calls.length === 2) throw new TypeError("synthetic lost HTTP response");
    return receipt(options);
  });
  await queue.send(pairing, signal());
  assert.equal(calls.length, 2);
  assert.deepEqual(queue.entries.map((entry) => entry.state), ["accepted", "unknown", "unsent"]);
  await assert.rejects(queue.enqueue(fixture(1, 8).entries), /original pending/);
  state.time += 10_000;
  const reopened = open();
  assert.equal(reopened.pending, true);
  await reopened.send(pairing, signal());
  assert.deepEqual(calls, [entries[0].body, entries[1].body, entries[1].body, entries[2].body]);
  assert.equal(JSON.parse(calls[2]).expires_at_ms, START + CAPTURE_TTL_MS, "retry never renews the five-minute window");
  assert.deepEqual(reopened.entries.map((entry) => entry.state), ["accepted", "accepted", "accepted"]);
});

test("abort during HTTP stops at the current unknown item and keeps the saved original replay", async (t) => {
  const { state, open } = memory();
  const queue = open();
  const { entries } = fixture(3);
  await queue.enqueue(entries);
  const stop = new AbortController();
  let calls = 0;
  t.mock.method(globalThis, "fetch", async (url, options) => {
    assertPost(url, options);
    calls++;
    if (calls === 1) return receipt(options);
    return new Promise((resolve, reject) => {
      options.signal.addEventListener("abort", () => reject(options.signal.reason), { once: true });
      stop.abort();
    });
  });
  await queue.send(pairing, stop.signal);
  assert.equal(calls, 2);
  assert.deepEqual(queue.entries.map((entry) => entry.state), ["accepted", "unknown", "unsent"]);
  assert.equal(state.saved.entries[1].body, entries[1].body);
  assert.equal(queue.entries[1].issue, "stopped");
  assert.equal(open().pending, true);
});

test("a pre-aborted send and a failed pre-HTTP checkpoint never dispatch", async (t) => {
  const { state, open } = memory();
  const queue = open();
  await queue.enqueue(fixture(2).entries);
  const http = t.mock.method(globalThis, "fetch", () => { assert.fail("unexpected HTTP"); });
  const stop = new AbortController();
  stop.abort();
  await queue.send(pairing, stop.signal);
  assert.deepEqual(queue.entries.map((entry) => entry.state), ["unsent", "unsent"]);
  state.fail = true;
  await assert.rejects(queue.send(pairing, signal()), /save the original handoffs/);
  assert.equal(queue.storageFailed, true);
  assert.deepEqual(deliveries(http), []);
});

test("429 stops the sequence and same-ID retry preserves all previous outcomes", async (t) => {
  const { open } = memory();
  const queue = open();
  const { entries } = fixture(3);
  await queue.enqueue(entries);
  const bodies = [];
  t.mock.method(globalThis, "fetch", async (url, options) => {
    assertPost(url, options);
    bodies.push(options.body);
    return bodies.length === 2 ? new Response(null, { status: 429 }) : receipt(options);
  });
  await queue.send(pairing, signal());
  assert.deepEqual(queue.entries.map((entry) => entry.state), ["accepted", "unknown", "unsent"]);
  assert.equal(queue.entries[1].issue, "capacity");
  await queue.send(pairing, signal());
  assert.deepEqual(bodies, [entries[0].body, entries[1].body, entries[1].body, entries[2].body]);
});

test("expiry clears sensitive originals, retains unknown status and never retries an expired ID", async (t) => {
  const { state, open } = memory();
  const queue = open();
  await queue.enqueue(fixture(2).entries);
  const http = t.mock.method(globalThis, "fetch", async () => { throw new TypeError("synthetic disconnect"); });
  await queue.send(pairing, signal());
  state.time = START + CAPTURE_TTL_MS;
  const reopened = open();
  await reopened.expire();
  assert.deepEqual(reopened.entries.map((entry) => entry.state), ["unknown", "unsent"]);
  assert.ok(reopened.entries.every((entry) => entry.expired));
  assert.ok(state.saved.entries.every((entry) => entry.body === null));
  assert.equal(reopened.pending, false);
  await reopened.send(pairing, signal());
  assert.deepEqual(deliveries(http), [["POST", id(1)]]);
  await reopened.clearExpired();
  assert.deepEqual(reopened.entries, []);
});

test("serial accepted and revoked handoffs still consume the 32-entry budget until expiry", async (t) => {
  const { state, open } = memory();
  const queue = open();
  await queue.enqueue(fixture(MAX_HANDOFFS).entries);
  let posts = 0;
  t.mock.method(globalThis, "fetch", async (url, options) => {
    if (options.method === "DELETE") {
      assert.equal(url, `${ENDPOINT}/${id(1)}`);
      assert.equal(options.credentials, "omit");
      assert.equal(options.redirect, "error");
      assert.equal(options.cache, "no-store");
      assert.equal(options.headers.authorization, `Bearer ${pairing.token}`);
      assert.equal(state.saved.entries[0].removePending, true);
      return new Response(null, { status: 204 });
    }
    assertPost(url, options);
    posts++;
    return receipt(options);
  });
  await queue.send(pairing, signal());
  assert.equal(posts, MAX_HANDOFFS);
  await queue.remove(id(1), pairing, signal());
  assert.equal(queue.entries[0].state, "revoked");
  assert.deepEqual(Object.keys(state.saved.entries[0].receipt).sort(), ["media_ids", "page_id"]);
  assert.deepEqual(open().entries[0].receipt, { ...queue.entries[0].receipt, state: "revoked" });
  await assert.rejects(queue.enqueue(fixture(1, 40).entries), /at most 32/);
  await queue.clearExpired();
  assert.equal(queue.entries.length, 32);
  state.time += CAPTURE_TTL_MS;
  await queue.expire();
  await queue.clearExpired();
  await queue.enqueue(fixture(1, 40, state.time).entries);
  assert.equal(queue.entries.length, 1);
});

test("expiry during a serial send leaves remaining items unsent without refreshing their deadlines", async (t) => {
  const { state, open } = memory();
  const queue = open();
  await queue.enqueue(fixture(3).entries);
  const http = t.mock.method(globalThis, "fetch", async (url, options) => {
    state.time = START + CAPTURE_TTL_MS;
    return receipt(options);
  });
  await queue.send(pairing, signal());
  assert.deepEqual(deliveries(http), [["POST", id(1)]]);
  assert.deepEqual(queue.entries.map((entry) => entry.state), ["accepted", "unsent", "unsent"]);
  assert.ok(queue.entries.every((entry) => entry.expired && entry.expiresAt === START + CAPTURE_TTL_MS));
  assert.ok(state.saved.entries.every((entry) => entry.body === null));
});

test("Remove of an unsent item is local; unknown removal cannot be turned back into POST", async (t) => {
  const { open } = memory();
  const queue = open();
  await queue.enqueue(fixture(3).entries);
  const calls = [];
  let deleteStatus = 404;
  t.mock.method(globalThis, "fetch", async (url, options) => {
    calls.push(options.method);
    if (options.method === "POST") throw new TypeError("synthetic response loss");
    assert.equal(url, `${ENDPOINT}/${id(2)}`);
    return new Response(null, { status: deleteStatus });
  });
  await queue.remove(id(1), pairing, signal());
  assert.deepEqual(calls, []);
  assert.equal(queue.entries[0].state, "removed");
  await queue.send(pairing, signal());
  await queue.remove(id(2), pairing, signal());
  const reopened = open();
  assert.equal(reopened.entries[1].removePending, true);
  assert.equal(reopened.entries[1].state, "unknown");
  assert.equal(reopened.entries[1].issue, "absent");
  await reopened.send(pairing, signal());
  assert.deepEqual(calls, ["POST", "DELETE"]);
  deleteStatus = 204;
  await reopened.remove(id(2), pairing, signal());
  assert.equal(reopened.entries[1].state, "revoked");
  assert.equal(reopened.entries[2].state, "unsent");
});

test("same-ID claimed replay is a handoff state and never exposes task cancellation through Remove", async (t) => {
  const { open } = memory();
  const queue = open();
  await queue.enqueue(fixture(1).entries);
  const bodies = [];
  const http = t.mock.method(globalThis, "fetch", async (url, options) => {
    bodies.push(options.body);
    if (bodies.length === 1) throw new TypeError("synthetic response loss before claimed replay");
    return receipt(options, "claimed");
  });
  await queue.send(pairing, signal());
  const reopened = open();
  await reopened.send(pairing, signal());
  assert.deepEqual(bodies, [bodies[0], bodies[0]]);
  assert.equal(reopened.entries[0].state, "claimed");
  await reopened.remove(id(1), pairing, signal());
  assert.deepEqual(deliveries(http), [["POST", id(1)], ["POST", id(1)]]);
});

test("bad receipts remain unknown and their fixed bytes survive the next popup", async (t) => {
  const { state, open } = memory();
  const queue = open();
  const { entries } = fixture(2);
  await queue.enqueue(entries);
  let corrupt;
  const bodies = [];
  t.mock.method(globalThis, "fetch", async (url, options) => {
    bodies.push(options.body);
    const invalid = await receipt(options).json();
    corrupt(invalid);
    return Response.json(invalid, { status: 202 });
  });
  for (corrupt of [
    (value) => { value.capture_id = id(90); },
    (value) => { value.page_id = 17; },
    (value) => { delete value.page_id; },
    (value) => { value.media_ids = [17]; },
    (value) => { value.extra = "synthetic-unexpected-field"; },
  ]) {
    await open().send(pairing, signal());
    assert.deepEqual(open().entries.map((entry) => entry.state), ["unknown", "unsent"]);
    assert.equal(state.saved.entries[0].body, entries[0].body);
    assert.equal(state.saved.entries[0].receipt, null);
  }
  assert.equal(bodies.length, 5);
  assert.ok(bodies.every((body) => body === entries[0].body));
});

test("per-item input and journal budgets reject instead of truncating or silently losing originals", async () => {
  const { snapshot, headers } = fixture(1);
  headers.page = [{ name: "cookie", value: "x".repeat(MAX_HANDOFF_BYTES) }];
  assert.throws(() => prepareHandoffs(snapshot, [0], headers, true, START, () => id(1)), /64 KiB/);
  assert.throws(() => fixture(MAX_HANDOFFS + 1), /at most 32/);
  const { state, open } = memory();
  state.saved = { version: 1, entries: [...fixture(32).entries, ...fixture(1, 33).entries] };
  assert.throws(open, /cannot be restored/);
  state.saved = { version: 1, entries: fixture(1).entries };
  state.saved.entries[0].body = null;
  assert.throws(open, /original handoff is missing/);
});

test("site adapters retain real selection constraints and grouped shares never become generic files", (t) => {
  t.after(() => resetPageAdapters());
  registerPageAdapter({
    provider: "site-single-a",
    matchesHost: (host) => host === "single-a.example",
    capture: () => null,
    prepare(snapshot, selected, mediaHeaders, id, now, pageHeaders) {
      if (selected.length !== 1) throw new Error("Choose one single-a video.");
      return { ...prepareCapture(snapshot, selected, mediaHeaders, id, now, pageHeaders), provider: "site-single-a" };
    }
  });
  registerPageAdapter({
    provider: "site-single-b",
    matchesHost: (host) => host === "single-b.example",
    capture: () => null,
    prepare(snapshot, selected, mediaHeaders, id, now, pageHeaders) {
      if (selected.length !== 1) throw new Error("Choose one single-b video.");
      return { ...prepareCapture(snapshot, selected, mediaHeaders, id, now, pageHeaders), provider: "site-single-b" };
    }
  });
  registerPageAdapter({
    provider: "site-grouped",
    matchesHost: (host) => host === "grouped.example",
    capture: () => null,
    prepare(snapshot, selected, mediaHeaders, id, now, pageHeaders) {
      const capture = prepareCapture(snapshot, selected, mediaHeaders, id, now, pageHeaders);
      return {
        ...capture,
        provider: "site-grouped",
        page: { ...capture.page, source_key: snapshot.source_key ?? null },
        media: capture.media.map((item, idx) => ({ ...item, source_key: selected[idx].source_key ?? null }))
      };
    }
  });
  const { snapshot, headers } = fixture(2);
  assert.throws(() => prepareHandoffs({ ...snapshot, provider: "site-single-a", url: "https://single-a.example/watch?v=fixture" },
    [0, 1], headers, true, START, () => id(1)), /Choose one single-a/);
  assert.throws(() => prepareHandoffs({ ...snapshot, provider: "site-single-b" }, [0, 1], headers, true, START, () => id(1)), /Choose one single-b/);
  assert.throws(() => prepareHandoffs({ ...snapshot, provider: "unsupported-site" }, [0, 1], headers, true, START, () => id(1)), /supported site adapter/);
  const site = { ...snapshot, provider: "site-grouped", source_key: "site-grouped:post:123", url: "https://grouped.example/post/", media: [
    { url: "https://share.example/aaaaaaaaaaaa", source_key: "share:aaaaaaaaaaaa", display_name: "Share A" },
    { url: "https://share.example/bbbbbbbbbbbb", source_key: "share:bbbbbbbbbbbb", display_name: "Share B" },
  ] };
  const entries = prepareHandoffs(site, [0, 1], { page: [], media: [[], []] }, false, START, () => id(1));
  assert.equal(entries.length, 1);
  const capture = JSON.parse(entries[0].body);
  assert.equal(capture.provider, "site-grouped");
  assert.deepEqual(capture.media.map((item) => item.source_key), site.media.map((item) => item.source_key));
  assert.equal(capture.media.length, 2);
  assert.equal(capture.payment, undefined);
});
