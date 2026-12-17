import assert from "node:assert/strict";
import test from "node:test";
import { bootBackground, sessionArea } from "./background-fixture.mjs";
import { createRelayImport, hasPaidPreview, relayPublicationName } from "../relay-import.js";

const select = {
  op: "select", command_id: "select-id", operation_id: "new", action_kind: "download",
  target: "asset", selected_key: "asset", origin_provider: "source",
  origin_source_target: "work", work_external_id: "work", route_mode: "direct",
  selection_json: '{"bytes":  1}', source_label: "Title",
  source_format_name: "state", source_format_version: 1,
  selection_format_name: "selection", selection_format_version: 1,
  selected_ref_format_name: "identity", selected_ref_format_version: 1
};
const action = { kind: "external_operation", target_node_id: "node", provider: "relay", operation: select };
const message = { type: "relay_import", action, route_mode: "direct" };
const quote = {
  quote_digest: "a".repeat(64), confirmation_digest: "b".repeat(64), display_name: "item.zip",
  preview_complete: true, cost: "0.10", rate: "1", size_bytes: 1024, expires_at_ms: 60_000
};
const prior = {
  target_node_id: "node", provider: "relay", target: "asset", operation_id: "original",
  command_id: "original", state: "quoted", revision: 5, quote
};
const ready = "d".repeat(64);
const external = (result) => ({ type: "external_operation", result });
const list = (...operations) => ({ type: "external_operations", operations });
const click = (changes) => ({ ...message, action: { ...action, operation: { ...select, ...changes } } });

function fixture({ existing, override, sleep, isUnconfirmed } = {}) {
  const calls = [], delays = [];
  let current = existing;
  let time = 100, sequence = 0;
  const sendBridgeRpc = async (request) => {
    const op = request.operation;
    calls.push(request);
    const result = () => {
      if (op.op === "list") return current ? list(current) : list();
      if (op.op === "get") return external(current);
      const patch = {
        select: { state: "selected", target: op.target, provider: request.provider, target_node_id: request.target_node_id },
        quote: { state: "quoted", confirmation_id: null, quote },
        confirm: { confirmation_id: op.command_id },
        dispatch: { state: "accepted" },
        inspect: { ready_digest: ready },
        publish: { job_command_id: op.command_id, published_file_id: "file" }
      }[op.op];
      current = { ...current, ...patch, command_id: op.command_id, operation_id: op.operation_id,
        revision: (op.expected_revision ?? 0) + 1 };
      return external(current);
    };
    const response = override?.(op, result, current) ?? result();
    return { type: "bridge_response", version: 1, request_id: String(calls.length), result: response };
  };
  const run = createRelayImport({
    sendBridgeRpc, commandId: () => "cmd-" + ++sequence, isUnconfirmed,
    now: () => time, sleep: async (ms) => { delays.push(ms); time += ms; await sleep?.(); }
  });
  return { run, calls, delays, ops: () => calls.map((c) => c.operation.op), sendBridgeRpc };
}

test("one click forwards the exact selection, binds consent to the quote and publishes once", async () => {
  const f = fixture();
  const reply = await f.run(message);
  assert.equal(reply.result.result.published_file_id, "file");
  assert.deepEqual(f.ops(), ["list", "list", "select", "quote", "confirm", "dispatch", "inspect", "publish"]);
  const [scoped, all, selection, pricing, confirm, dispatch, inspect, publish] = f.calls.map((c) => c.operation);
  assert.deepEqual(all, { op: "list", target: "asset", limit: 128 });
  assert.deepEqual(scoped, { ...all, origin_provider: "source", origin_source_target: "work" });
  assert.deepEqual(selection, select);
  for (const { kind, provider, target_node_id } of f.calls) {
    assert.deepEqual([kind, provider, target_node_id], ["external_operation", "relay", "node"]);
  }
  assert.deepEqual(confirm, { op: "confirm", operation_id: "new", command_id: "cmd-2",
    expected_revision: 2, accept_exact_request: true });
  assert.equal(dispatch.confirmation_id, confirm.command_id);
  assert.deepEqual([pricing, dispatch, inspect, publish].map((op) => op.route_mode), Array(4).fill("direct"));
  assert.deepEqual([pricing, dispatch, inspect, publish].map((op) => op.expected_revision), [1, 3, 4, 5]);
  assert.deepEqual([publish.name, publish.ready_digest], ["item.zip", ready]);
  await f.run(click({ operation_id: "later" }));
  assert.equal(f.ops().filter((op) => op === "publish").length, 1);
  assert.equal(f.ops().at(-1), "list");
});

test("ambiguous source, missing list and malformed receipts never authorize a selection", async () => {
  for (const change of [{ op: "dispatch" }, { target: "" }, { origin_provider: "" },
    { work_external_id: "another" }, { selected_key: "another" }, { route_mode: "other" }]) {
    const f = fixture();
    assert.equal((await f.run(click(change))).result.code, "invalid_request");
    assert.deepEqual(f.ops(), []);
  }
  for (const bad of [{ type: "error", code: "host_unavailable" }, list(null), list({ ...prior, target: "other" }),
    { type: "external_operations" }, list({ ...prior, provider: "other" }), list({ ...prior, revision: 0 })]) {
    const f = fixture({ override: () => bad });
    assert.equal((await f.run(message)).result.type, "error");
    assert.deepEqual(f.ops(), ["list"]);
  }
  for (const second of [list(prior), { type: "error", code: "node_offline" }]) {
    const f = fixture({ override: (op) => op.origin_provider ? list() : second });
    assert.equal((await f.run(message)).result.type, "error");
    assert.deepEqual(f.ops(), ["list", "list"]);
  }
});

test("resume only the persisted operation, including confirmed, uncertain, failed and published states", async () => {
  for (const [patch, expected] of [
    [{ state: "selected" }, ["quote", "confirm", "dispatch", "inspect", "publish"]],
    [{}, ["get", "confirm", "dispatch", "inspect", "publish"]],
    [{ confirmation_id: "consent" }, ["get", "dispatch", "inspect", "publish"]],
    [{ quote: { ...quote, expires_at_ms: 100 }, confirmation_id: "old" },
      ["get", "quote", "confirm", "dispatch", "inspect", "publish"]],
    [{ state: "accepted" }, ["inspect", "publish"]],
    [{ state: "accepted", ready_digest: ready }, ["get", "publish"]],
    [{ state: "unknown" }, ["get"]], [{ state: "dispatch_fenced" }, ["get"]],
    [{ state: "rejected" }, []], [{ state: "not_sent" }, ["quote", "confirm", "dispatch", "inspect", "publish"]],
    [{ cancel_requested: true }, []],
    [{ state: "accepted", error_message: "inspection_rejected" }, []],
    [{ state: "accepted", error_message: "inspection_unknown" }, ["inspect"]],
    [{ state: "accepted", job_command_id: "job" }, []],
    [{ state: "accepted", published_file_id: "item" }, []]
  ]) {
    const f = fixture({ existing: { ...prior, ...patch } });
    const reply = await f.run(message);
    assert.deepEqual(f.ops(), ["list", ...expected]);
    assert.equal(reply.result.result.operation_id, prior.operation_id);
    assert.ok(f.calls.slice(1).every((c) => c.operation.operation_id === prior.operation_id));
  }
  const f = fixture({ existing: prior, isUnconfirmed: (id) => id === prior.operation_id });
  await f.run(message);
  assert.deepEqual(f.ops(), ["list", "get"]);
});

test("re-quote only an explicit need_confirm and at most once", async () => {
  for (const repeat of [false, true]) {
    let dispatched = 0;
    const f = fixture({ existing: prior, override(op, result) {
      if (op.op === "dispatch" && (++dispatched === 1 || repeat)) {
        const response = result();
        response.result.state = "need_confirm";
        return response;
      }
    } });
    const { result } = await f.run(message);
    assert.equal(result.result.state, repeat ? "need_confirm" : "accepted");
    assert.deepEqual(f.ops(), ["list", "get", "confirm", "dispatch", "quote", "confirm", "dispatch",
      ...(repeat ? [] : ["inspect", "publish"])]);
    assert.ok(f.calls.slice(1).every((c) => c.operation.operation_id === prior.operation_id));
    assert.notEqual(f.calls[3].operation.confirmation_id, f.calls[6].operation.confirmation_id);
  }
});

test("resume requires the original target node and active operation; a missing receipt cannot create another order", async () => {
  const resume = { target_node_id: "node", operation_id: "original" };
  const f = fixture();
  assert.equal((await f.run({ ...message, resume: { ...resume, target_node_id: "other" } })).result.code, "conflict");
  assert.deepEqual(f.ops(), []);
  assert.equal((await f.run({ ...message, resume })).result.code, "conflict");
  assert.deepEqual(f.ops(), ["list"]);
  const g = fixture({ existing: { ...prior, operation_id: "unrelated" } });
  assert.equal((await g.run({ ...message, resume })).result.code, "conflict");
  assert.deepEqual(g.ops(), ["list"]);
});

test("not_sent waits for another explicit click before requoting the same operation", async () => {
  let first = true;
  const f = fixture({ override(op, result) {
    if (first && op.op === "dispatch") {
      first = false;
      const reply = result();
      reply.result.state = "not_sent";
      return reply;
    }
  } });
  const initial = (await f.run(message)).result.result;
  assert.equal(initial.state, "not_sent");
  assert.equal(f.ops().at(-1), "dispatch");
  const resume = { target_node_id: initial.target_node_id, operation_id: initial.operation_id };
  const again = await f.run({ ...click({ operation_id: "unused" }), resume });
  assert.equal(again.result.result.published_file_id, "file");
  assert.equal(again.result.result.operation_id, initial.operation_id);
  assert.deepEqual(f.ops().slice(6), ["list", "quote", "confirm", "dispatch", "inspect", "publish"]);
});

test("refuse stale, incomplete and mismatched paid terms and stop after a bad confirmation", async () => {
  for (const patch of [{ cost: "" }, { preview_complete: false }, { rate: 1 }, { size_bytes: null },
    { expires_at_ms: "100" }, { confirmation_digest: " " }]) {
    const f = fixture({ existing: { ...prior, quote: { ...quote, ...patch } } });
    await f.run(message);
    assert.deepEqual(f.ops(), ["list", "get"]);
  }
  for (const patch of [{ target: "wrong" }, { operation_id: "wrong" }, { provider: "wrong" },
    { target_node_id: "wrong" }, { confirmation_id: "wrong" }, { command_id: "wrong" },
    { revision: prior.revision }, { quote: { ...quote, quote_digest: "wrong" } },
    { quote: { ...quote, confirmation_digest: "wrong" } }, { quote: { ...quote, expires_at_ms: 1 } }]) {
    const f = fixture({ existing: prior, override(op, result) {
      if (op.op === "confirm") return external({ ...result().result, ...patch });
    } });
    const reply = await f.run(message);
    assert.equal(reply.result.operation_id, prior.operation_id);
    assert.deepEqual(f.ops(), ["list", "get", "confirm"]);
  }
  assert.ok(hasPaidPreview(quote));
  const name = relayPublicationName("🔖".repeat(100) + ".zip");
  assert.equal(name, "🔖".repeat(59) + ".zip");
});

test("an unchanged selection preserves the quote conflict until the user clicks import again", async () => {
  let blocked = true;
  const f = fixture({ override(op) {
    if (blocked && op.op === "quote") return { type: "error", code: "conflict" };
  } });
  const first = await f.run(message);
  assert.deepEqual(first.result, { type: "error", code: "conflict", operation_id: "new" });
  assert.deepEqual(f.ops(), ["list", "list", "select", "quote", "get"]);
  assert.deepEqual(f.calls.at(-1).operation, { op: "get", operation_id: "new" });

  blocked = false;
  const retry = await f.run(click({ operation_id: "unused" }));
  assert.equal(retry.result.result.published_file_id, "file");
  assert.deepEqual(f.ops().slice(5), ["list", "quote", "confirm", "dispatch", "inspect", "publish"]);
  assert.equal(f.calls[6].operation.expected_revision, 1);
  assert.ok(f.calls.slice(6).every(({ operation }) => operation.operation_id === "new"));
});

test("a quote conflict with a newer receipt reports that receipt without confirming or dispatching", async () => {
  const f = fixture({ override(op, result) {
    if (op.op !== "quote") return;
    result();
    return { type: "error", code: "conflict" };
  } });
  const reply = await f.run(message);
  assert.deepEqual(f.ops(), ["list", "list", "select", "quote", "get"]);
  assert.equal(reply.result.result.state, "quoted");
  assert.equal(reply.result.result.revision, 2);
  assert.equal(reply.result.result.quote.quote_digest, quote.quote_digest);
});

test("reading the pre-write revision cannot turn a rejection or an uncertain write into success", async () => {
  for (const failed of ["quote", "confirm", "dispatch", "inspect", "publish"]) {
    for (const type of ["error", "unconfirmed", "external_operation_uncertain"]) {
      const code = type === "error" ? "conflict" : "unconfirmed";
      const f = fixture({ override(op) {
        if (op.op === failed) return { type, code };
      } });
      const { result } = await f.run(message);
      assert.deepEqual(f.ops().slice(-2), [failed, "get"]);
      assert.deepEqual(f.calls.at(-1).operation, { op: "get", operation_id: "new" });
      assert.deepEqual(result, { type, code, operation_id: "new", ...(type !== "error" && {
        provider: "relay", target_node_id: "node", external_op: failed,
        command_id: f.calls.at(-2).operation.command_id
      }) });
    }
  }
});

test("uncertain writes only Get the original operation, with or without a lost job receipt", async () => {
  for (const failed of ["select", "quote", "confirm", "dispatch", "inspect", "publish"]) {
    const f = fixture({ override(op, result) {
      if (op.op !== failed) return;
      result();
      return { type: "external_operation_uncertain", code: "unconfirmed", operation_id: "new" };
    } });
    const reply = await f.run(message);
    assert.deepEqual(f.ops().slice(-2), [failed, "get"]);
    assert.equal(f.ops().filter((op) => op === failed).length, 1);
    assert.equal(reply.result.result.operation_id, "new");
    if (failed === "publish") assert.equal(reply.result.result.published_file_id, "file");
  }
  const f = fixture({ existing: prior, override(op) {
    if (op.op === "dispatch") return { type: "unconfirmed", code: "unconfirmed" };
    if (op.op === "get" && f.ops().includes("dispatch")) throw new Error("offline");
  } });
  const reply = await f.run(message);
  assert.equal(reply.result.operation_id, "original");
  assert.equal(reply.result.type, "unconfirmed");
  assert.deepEqual(f.ops(), ["list", "get", "confirm", "dispatch", "get"]);
});

test("the worker keeps an uncertain dispatch fenced after an automatic Get returns the same quote", async (t) => {
  const operation_id = "01941234-5678-7abc-8def-777777777777";
  const existing = { ...prior, operation_id, confirmation_id: "confirmed", quote: { ...quote, expires_at_ms: null } };
  const f = fixture({ existing, override(op) {
    if (op.op === "dispatch") return { type: "external_operation_uncertain", code: "unconfirmed",
      provider: action.provider, target_node_id: action.target_node_id, operation_id,
      command_id: op.command_id, external_op: "dispatch" };
  } });
  const { listeners, extId } = await bootBackground(t, {
    onBridgeRequest: async (request) => (await f.sendBridgeRpc(request)).result,
    receiptStep: async ({ previous, incoming }, request_id) => {
      assert.deepEqual(previous, incoming);
      return { type: "bridge_response", version: 1, request_id,
        result: { type: "receipt_progress", progress: "unchanged" } };
    }
  });
  const sender = { id: extId, url: "chrome-extension://" + extId + "/popup.html" };
  const send = (input) => new Promise((resolve) => listeners.onMessage[0](input, sender, resolve));
  const reply = await send({ ...message, resume: { operation_id, target_node_id: action.target_node_id } });
  assert.equal(reply.result.type, "external_operation_uncertain");
  const snapshot = await send({ type: "bridge_snapshot" });
  assert.equal(snapshot.relay_imports[0].error, "unconfirmed");
  assert.equal(snapshot.unconfirmed[0].command_id, reply.result.command_id);
  assert.deepEqual(f.ops(), ["list", "get", "dispatch", "get"]);
  await send({ type: "bridge_rpc", action: { ...action, operation: { op: "get", operation_id } } });
  assert.deepEqual((await send({ type: "bridge_snapshot" })).unconfirmed, []);
  assert.deepEqual(f.ops(), ["list", "get", "dispatch", "get", "get"]);
});

test("inspection errors survive reconciliation until the accepted receipt advances", async () => {
  const existing = { ...prior, state: "accepted" };
  for (const patch of [{}, { revision: 6 }, { ready_digest: ready }, { error_message: "inspection_rejected" }]) {
    const f = fixture({ existing, override(op) {
      if (op.op === "inspect") return { type: "error", code: "conflict" };
      if (op.op === "get") return external({ ...existing, ...patch });
    } });
    const { result } = await f.run(message);
    assert.deepEqual(f.ops(), ["list", "inspect", "get"]);
    assert.deepEqual(result, Object.keys(patch).length ? external({ ...existing, ...patch })
      : { type: "error", code: "conflict", operation_id: existing.operation_id });
  }
});

test("space upstream calls, coalesce duplicate clicks and allow other items to progress while polling", async () => {
  const pause = Promise.withResolvers(), sleeping = Promise.withResolvers();
  let inspections = 0;
  const f = fixture({
    override(op, result) {
      if (op.op === "inspect" && ++inspections < 3) {
        const response = result();
        delete response.result.ready_digest;
        return response;
      }
      if (op.op === "list" && op.target === "second") return list({ ...prior, target: "second", state: "rejected" });
    },
    sleep() { sleeping.resolve(); return pause.promise; }
  });
  const first = f.run(message);
  await sleeping.promise;
  const second = f.run(click({ command_id: "other", operation_id: "duplicate" }));
  assert.equal(first, second);
  await f.run(click({ target: "second", selected_key: "second" }));
  pause.resolve();
  assert.equal((await first).result.result.published_file_id, "file");
  assert.deepEqual(f.delays, [2000, 2000, 2000, 30_000, 30_000, 2000]);
  for (const step of ["select", "confirm", "dispatch", "publish"]) assert.equal(f.ops().filter((s) => s === step).length, 1);
});

test("stop pending inspections within 15 minutes, retaining the last real receipt", async () => {
  const f = fixture({ existing: { ...prior, state: "accepted" }, override(op, result) {
    if (op.op !== "inspect") return;
    const response = result();
    delete response.result.ready_digest;
    return response;
  } });
  const reply = await f.run(message);
  const wait = f.delays.reduce((total, ms) => total + ms, 0);
  assert.equal(wait, 870_000);
  assert.equal(reply.result.result.state, "accepted");
  assert.ok(f.ops().slice(1).every((op) => op === "inspect"));
});

test("worker accepts only an explicit extension page request and finishes without a popup consumer", async (t) => {
  let now = Date.now();
  t.mock.method(Date, "now", () => now += 2_000);
  const saved = globalThis.chrome;
  t.after(() => { globalThis.chrome = saved; });
  const id = "a".repeat(32);
  const url = "chrome-extension://" + id + "/popup.html";
  const hello = Promise.withResolvers(), finished = Promise.withResolvers();
  const noop = { addListener() {} };
  const f = fixture({ override(op, result) {
    if (op.op === "quote") {
      const response = result();
      response.result.quote = { ...quote, expires_at_ms: Date.now() + 60_000 };
      return response;
    }
  } });
  let receive, listener;
  const port = {
    onMessage: { addListener(fn) { receive = fn; } }, onDisconnect: noop,
    async postMessage(frame) {
      if (frame.type === "hello") return hello.resolve();
      const response = await f.sendBridgeRpc(frame.action);
      receive({ ...response, request_id: frame.request_id });
      if (frame.action.operation.op === "publish") finished.resolve();
    }
  };
  globalThis.chrome = {
    runtime: {
      id, onInstalled: noop, onStartup: noop, connectNative: () => port,
      onMessage: { addListener(fn) { listener = fn; } }
    },
    storage: { session: sessionArea(), local: { async setAccessLevel() {}, async get() { return {}; }, async set() {} } },
    alarms: { onAlarm: noop }
  };
  await import("../background.js?relay");
  await hello.promise;
  const ignore = () => {};
  for (const sender of [{ id, url, tab: { id: 8 } }, { id }, { id, url: "https://example.invalid/" },
    { id: "foreign", url }]) {
    assert.equal(listener(message, sender, ignore), false);
  }
  assert.deepEqual(f.calls, []);
  const active = click({ operation_id: "active" });
  assert.equal(listener(active, { id, url }, ignore), true);
  await finished.promise;
  assert.deepEqual(f.ops(), ["list", "list", "select", "quote", "confirm", "dispatch", "inspect", "publish"]);
});

test("a foreign selected key, changed revision or expired new quote never reaches dispatch", async () => {
  for (const patch of [{ target: "other" }, { revision: 6 }, { confirmation_id: "foreign" },
    { quote: { ...quote, quote_digest: "another" } }]) {
    const f = fixture({ existing: prior, override(op) {
      if (op.op === "get") return external({ ...prior, ...patch });
    } });
    await f.run(message);
    assert.deepEqual(f.ops(), ["list", "get"]);
  }
  const f = fixture({ override(op, result) {
    if (op.op === "quote") return external({ ...result().result, quote: { ...quote, expires_at_ms: 100 } });
  } });
  await f.run(message);
  assert.deepEqual(f.ops(), ["list", "list", "select", "quote"]);
});

test("earlier dispatched operations outweigh a newer selection and foreign publication receipts are rejected", async () => {
  const f = fixture({ override(op) {
    if (op.op === "list") return list({ ...prior, operation_id: "z" }, { ...prior, state: "accepted", job_command_id: "job" });
  } });
  assert.equal((await f.run(message)).result.result.job_command_id, "job");
  assert.deepEqual(f.ops(), ["list"]);
  const g = fixture({ override(op, result) {
    if (op.op === "publish") return external({ ...result().result, job_command_id: "other" });
  } });
  const response = await g.run(message);
  assert.equal(response.result.code, "conflict");
  assert.equal(response.result.operation_id, "new");
  assert.equal(g.ops().filter((op) => op === "publish").length, 1);
});

const failed = { ...prior, state: "accepted", job_command_id: "old-job",
  error_message: "publication_failed", ready_digest: ready };
const retry = (receipt = failed) => ({
  ...message, resume: { target_node_id: "node", operation_id: "original" },
  action: { ...action, operation: { op: "retry_publication", failed: receipt,
    target: "asset", selected_key: "asset", origin_provider: "source", origin_source_target: "work",
    work_external_id: "work", route_mode: "direct" } }
});

test("only an explicit retry republishes the original ready file after scoped List and Get", async () => {
  const f = fixture({ existing: failed });
  assert.equal((await f.run(message)).result.result.job_command_id, "old-job");
  assert.deepEqual(f.ops(), ["list"]);
  const first = f.run(retry());
  assert.equal(f.run(retry()), first);
  assert.equal((await f.run(message)).result.code, "conflict");
  assert.equal((await f.run(retry({ ...failed, job_command_id: "another" }))).result.code, "conflict");
  assert.equal((await first).result.result.published_file_id, "file");
  assert.deepEqual(f.calls.slice(1).map((c) => c.operation), [
    { op: "list", target: "asset", limit: 128, origin_provider: "source", origin_source_target: "work" },
    { op: "get", operation_id: "original" },
    { op: "publish", operation_id: "original", command_id: "cmd-1", expected_revision: 5,
      ready_digest: ready, name: "item.zip", route_mode: "direct" }
  ]);
  assert.equal((await f.run(retry())).result.code, "conflict");
  assert.deepEqual(f.ops(), ["list", "list", "get", "publish", "list"]);
});

test("a retry never enters the order flow when the original receipt, List or Get is ineligible", async () => {
  for (const patch of [{ state: "quoted" }, { state: "selected" }, { state: "unknown" },
    { state: "withdrawn" }, { state: "need_confirm" }, { error_message: undefined },
    { error_message: "publication_cancelled" }, { job_command_id: null }, { ready_digest: "" },
    { published_file_id: "file" }, { cancel_requested: true }, { quote: null }, { target_node_id: "other" },
    { provider: "other" }, { target: "other" }, { revision: 0 }]) {
    const f = fixture({ existing: failed });
    assert.equal((await f.run(retry({ ...failed, ...patch }))).result.code, "invalid_request");
    assert.deepEqual(f.ops(), []);
  }
  const stale = fixture({ existing: failed });
  for (const resume of [undefined, { operation_id: "other", target_node_id: "node" }]) {
    assert.equal((await stale.run({ ...retry(), resume })).result.code, "conflict");
  }
  assert.deepEqual(stale.ops(), []);
  for (const existing of [undefined, { ...failed, job_command_id: "new" }, prior]) {
    const f = fixture({ existing });
    assert.equal((await f.run(retry())).result.code, "conflict");
    assert.deepEqual(f.ops(), ["list"]);
  }
  const multiple = fixture({ override: () => list(failed, { ...failed, operation_id: "other" }) });
  assert.equal((await multiple.run(retry())).result.code, "conflict");
  assert.deepEqual(multiple.ops(), ["list"]);
  for (const patch of [{ state: "quoted" }, { state: "withdrawn" }, { error_message: null },
    { job_command_id: "new" }, { published_file_id: "file" }, { cancel_requested: true },
    { target_node_id: "other" }, { provider: "other" }, { operation_id: "other" }, { target: "other" },
    { revision: 6 }, { ready_digest: "different" }, { quote: { ...quote, display_name: "other.zip" } }]) {
    const f = fixture({ existing: failed, override(op) {
      if (op.op === "get") return external({ ...failed, ...patch });
    } });
    assert.equal((await f.run(retry())).result.code, "conflict");
    assert.deepEqual(f.ops(), ["list", "get"]);
  }
});

test("an uncertain publication retry reconciles only the original operation", async () => {
  const pending = fixture({ existing: failed, isUnconfirmed: (id) => id === "original" });
  assert.equal((await pending.run(retry())).result.result.job_command_id, "old-job");
  assert.deepEqual(pending.ops(), ["list", "get"]);
  const f = fixture({ existing: failed, override(op, result) {
    if (op.op === "publish") {
      result();
      return { type: "external_operation_uncertain", code: "unconfirmed" };
    }
  } });
  assert.equal((await f.run(retry())).result.result.job_command_id, "cmd-1");
  assert.deepEqual(f.ops(), ["list", "get", "publish", "get"]);
  assert.ok(f.calls.slice(1).every((c) => c.operation.operation_id === "original"));
});
