import assert from "node:assert/strict";
import { afterEach, test } from "node:test";
import { closeNative, step } from "./native-receipt-fixture.mjs";
import { bootBackground } from "./background-fixture.mjs";
import { captureBatch, CaptureReceipts, RelayReceipts } from "../capture-receipts.js";
import { initUnifiedUi } from "../popup-ui.js";
import { uuidv7 } from "../uuidv7.js";

afterEach(closeNative);

function fixture() {
  let data = {};
  const storage = {
    async get() { return structuredClone(data); },
    async set(value) { data = structuredClone(value); }
  };
  const open = () => new CaptureReceipts(storage, () => {}, step);
  const capture = { capture_id: uuidv7(), captured_at_ms: 1000, expires_at_ms: 301000,
    page: { title: "private-content" }, media: [{ url: "private-locator" }, { url: "private-locator" }] };
  const other = { capture_id: uuidv7(), media: [{}] };
  const selectable = [{ id: "one" }, { id: "two" }, { id: "three" }, { id: "four" }];
  const batch = captureBatch([{ capture, chosen: [selectable[0], selectable[2]] },
    { capture: other, chosen: [selectable[1], selectable[3]] }], selectable,
    { at: 2000, start: performance.now(), selection: 1 });
  const action = { kind: "submit_capture", target_node_id: "node", capture };
  const message = { action, batch, index: 0 };
  return { storage, open, message, other };
}

function report(action, request_id) {
  return { request_id, result: { type: "capture_report", target_node_id: action.target_node_id,
    capture_id: action.capture.capture_id, received_at_ms: 2010, plan_ms: 3, elapsed_ms: 9,
    commands: action.command_ids.map((command_id) => ({ command_id, admission: "admitted",
      source_ms: 1, submit_ms: 1, start_ms: 1 })) } };
}

test("only explicit extension UI actions enable and take local capture diagnostics", async (t) => {
  const worker = await bootBackground(t, {
    receiptStep: step,
    async onBridgeRequest(action) {
      if (action.kind === "submit_capture") return report(action).result;
      return (await step(action)).result;
    }
  });
  const sender = { id: worker.extId, url: `chrome-extension://${worker.extId}/popup.html` };
  const sendMessage = (message) => new Promise((resolve) => {
    assert.equal(worker.listeners.onMessage[0](message, sender, resolve), true);
  });
  const status = { textContent: "" };
  const elements = { "capture-metrics-status": status };
  for (const key of ["enable", "drain", "disable"]) {
    elements[`capture-metrics-${key}`] = { addEventListener(type, fn) { this[type] = fn; } };
  }
  const ui = initUnifiedUi({
    doc: { getElementById: (id) => elements[id] },
    api: { runtime: { sendMessage }, tabs: { query: async () => [] } }
  });
  await ui.ready;
  const page = { id: worker.extId, tab: { id: 7 }, url: "https://example.invalid/" };
  for (const action of [{ kind: "set_capture_metrics", enabled: true }, { kind: "drain_capture_metrics" }]) {
    assert.equal(worker.listeners.onMessage[0]({ type: "bridge_rpc", action }, page, assert.fail), false);
  }
  const submit = async () => {
    const reply = await sendMessage({ type: "bridge_rpc", ...fixture().message });
    assert.equal(reply.result.type, "capture_submitted");
  };
  await submit();
  await elements["capture-metrics-drain"].click();
  assert.match(status.textContent, /准备 0 · 已确认 0/);
  await elements["capture-metrics-enable"].click();
  assert.match(status.textContent, /已开启/);
  await submit();
  await elements["capture-metrics-drain"].click();
  assert.equal(status.textContent, "准备 1 · 已确认 1 · 未完成 0 · 未确认 0 · 已核对 0 · 已知悉 0 · 丢弃 0");
  await submit();
  await elements["capture-metrics-disable"].click();
  assert.match(status.textContent, /已停用并清空/);
  await elements["capture-metrics-drain"].click();
  assert.match(status.textContent, /准备 0 · 已确认 0/);
  assert.doesNotMatch(JSON.stringify([worker.pushedToUi, worker.sessionStorage]), /capture_metrics|private-content|private-locator/);
});

test("batch checkpoints before side effects, records partial failure and compensation, never stores the capture", async () => {
  const { storage, open, message } = fixture();
  const journal = open();
  const reply = await journal.submit(message, async (action, id) => {
    const restarted = open();
    await restarted.restore();
    const [first, second] = restarted.batches[0].entries;
    assert.deepEqual(first.commands.map((c) => c.command_id), action.command_ids);
    assert.deepEqual(first.commands.map((c) => c.ordinals), [[1], [3]]);
    assert.deepEqual(second.commands[0].ordinals, [2, 4]);
    assert.equal(first.commands[0].admission, "unknown");
    assert.equal(second.commands[0].admission, "unsent");
    const reply = report(action, id);
    Object.assign(reply.result.commands[0], { cancellation: "cancelled", cancel_ms: 3 });
    Object.assign(reply.result.commands[1], { admission: "submitted", error: "failed", cancellation: "failed", cancel_ms: 1 });
    return reply;
  });
  assert.equal(reply.result.type, "capture_incomplete");
  const reopened = open();
  await reopened.restore();
  const [first, second] = reopened.batches[0].entries;
  assert.equal(first.commands[0].cancellation, "cancelled");
  assert.equal(first.commands[1].error, "failed");
  assert.equal(second.commands[0].admission, "unsent");
  assert.equal(first.plan_ms, 3);
  assert.doesNotMatch(JSON.stringify(await storage.get()), /private|title|url/);
});

test("lost replies survive popup and worker restart, read-only reconciliation requires the original node and command", async () => {
  const { open, message } = fixture();
  const first = open();
  const response = await first.submit(message, async (_, request_id) => ({ request_id, result: { type: "unconfirmed" } }));
  assert.equal(response.result.type, "unconfirmed");
  await closeNative();
  const restarted = open();
  await restarted.restore();
  const id = restarted.uncertain[0].request_id;
  const lookup = (node) => async (action) => {
    assert.equal(action.kind, "get_job");
    return { result: { type: "job_updated", job: { ...action, state: "running", node_id: node } } };
  };
  await restarted.reconcile(id, lookup("another"));
  assert.equal(restarted.uncertain.length, 1);
  await restarted.reconcile(id, lookup("node"));
  assert.equal(restarted.uncertain.length, 0);
  assert.ok(restarted.batches[0].entries[0].commands.every((c) => c.reconciled));
});

test("incomplete, mismatched or forged reports never count as a successful admission", async () => {
  for (const mutate of [
    (reply) => reply.commands.pop(),
    (reply) => { reply.commands[0].extra = "private-raw-response"; },
    (reply) => reply.commands.reverse(),
    (reply) => { reply.target_node_id = "other"; },
    (reply) => { reply.commands[0].start_ms = null; },
    (reply) => { reply.commands[1].error = "private-text"; },
    (reply) => { reply.capture_id = uuidv7(); }
  ]) {
    const { open, message } = fixture();
    const journal = open();
    const result = await journal.submit(message, async (action, request_id) => {
      const reply = report(action, request_id);
      mutate(reply.result);
      return reply;
    });
    assert.equal(result.result.type, "unconfirmed");
    assert.doesNotMatch(JSON.stringify(journal.batches), /private/);
  }
});

test("a complete receipt authorizes the second capture, never a duplicate dispatch", async () => {
  const { open, message, other } = fixture();
  const journal = open();
  const send = async (action, request_id) => report(action, request_id);
  assert.equal((await journal.submit(message, send)).result.type, "capture_submitted");
  assert.equal((await journal.submit(message, () => assert.fail())).result.code, "conflict");
  const second = { ...message, index: 1, action: { ...message.action, capture: other } };
  assert.equal((await journal.submit(second, send)).result.type, "capture_submitted");
  assert.equal(journal.batches.length, 1);
  assert.equal(journal.batches[0].entries[1].commands[0].admission, "admitted");
});

test("a full adapter media list produces one command per selected item in host dispatch order", async () => {
  const { open, storage } = fixture();
  const selectable = ["a", "b", "c", "d"].map((key) => ({ id: key, sourceKey: "private-" + key }));
  const chosen = [selectable[1], selectable[3]];
  const capture = {
    capture_id: crypto.randomUUID(), provider: "example",
    media: ["c", "d", "a", "b"].map((key) => ({ source_key: "private-" + key })),
    selected_asset_ids: chosen.map((item) => item.sourceKey)
  };
  const batch = captureBatch([{ capture, chosen }], selectable,
    { at: Date.now(), start: performance.now(), selection: 1 });
  const journal = open();
  const action = { kind: "submit_capture", target_node_id: "node", capture };
  const result = await journal.submit({ batch, action, index: 0 }, async (wire, id) => {
    assert.equal(wire.capture.capture_id, capture.capture_id);
    assert.equal(wire.command_ids.length, 2);
    assert.ok(wire.command_ids.every((cmd) => cmd[14] === "7"));
    const reply = report(wire, id);
    Object.assign(reply.result.commands[1], { admission: "rejected", error: "failed", start_ms: null });
    return reply;
  });
  assert.equal(result.result.type, "capture_incomplete");
  const restored = open();
  await restored.restore();
  const [{ commands, capture_key }] = restored.batches[0].entries;
  assert.deepEqual(commands.map((c) => [c.ordinals, c.admission]), [[[4], "admitted"], [[2], "rejected"]]);
  assert.match(capture_key, /^[0-9a-f]{64}$/);
  assert.equal(result.result.capture_key, capture_key);
  assert.equal(JSON.stringify(await storage.get()).includes(capture.capture_id), false);
  assert.doesNotMatch(JSON.stringify(restored.batches), /private-/);
});

test("prebuilt capture IDs follow the capture grammar while batch and command IDs stay UUIDv7", async () => {
  for (const id of [crypto.randomUUID(), "adapter-v1.private_reference"]) {
    const { open, message, storage } = fixture();
    message.batch.entries[0].capture_id = id;
    message.action.capture.capture_id = id;
    const journal = open();
    const result = await journal.submit(message, async (action, requestId) => {
      assert.equal(action.capture.capture_id, id);
      assert.equal(requestId[14], "7");
      return report(action, requestId);
    });
    assert.equal(result.result.type, "capture_submitted");
    assert.equal(JSON.stringify(await storage.get()).includes(id), false);
  }
  const other = fixture();
  other.message.batch.id = crypto.randomUUID();
  assert.equal((await other.open().submit(other.message, () => assert.fail())).result.code, "invalid_request");
  const { open, message } = fixture();
  const reply = await open().submit(message, async (action, requestId) => {
    const response = report(action, requestId);
    response.result.commands[0].command_id = crypto.randomUUID();
    return response;
  });
  assert.equal(reply.result.type, "unconfirmed");
});

test("unconfirmed capture correlation rejects a mismatched late reply even after restoration", async () => {
  const { open, message } = fixture();
  const originalId = crypto.randomUUID();
  message.batch.entries[0].capture_id = originalId;
  message.action.capture.capture_id = originalId;
  const journal = open();
  let response;
  const result = await journal.submit(message, async (wire, request_id) => {
    response = report(wire, request_id);
    return { request_id, result: { type: "unconfirmed" } };
  });
  assert.equal(result.result.type, "unconfirmed");
  assert.equal(JSON.stringify(result).includes(originalId), false);
  await closeNative();
  const restored = open();
  await restored.restore();
  assert.equal(restored.uncertain[0].capture_key, result.result.capture_key);
  await restored.accept({ ...response, result: { ...response.result, capture_id: crypto.randomUUID() } });
  assert.equal(restored.uncertain.length, 1);
  await restored.accept(response);
  assert.equal(restored.uncertain.length, 0);
});

test("invalid capture identifiers never dispatch and never enter the session journal", async () => {
  for (const id of ["", "a".repeat(129), "private/value", 42, null]) {
    const { open, message, storage } = fixture();
    message.batch.entries[0].capture_id = id;
    message.action.capture.capture_id = id;
    const reply = await open().submit(message, () => assert.fail());
    assert.equal(reply.result.code, "invalid_request");
    assert.deepEqual(await storage.get(), {});
  }
});

test("a disconnected capture keeps an anonymous receipt bound to the native request", async (t) => {
  const { listeners, bridgeRequest, pushedToUi, extId } = await bootBackground(t, { receiptStep: step });
  const popupSender = { id: extId, url: `chrome-extension://${extId}/popup.html` };

  const captureId = crypto.randomUUID();
  const pendingReply = new Promise((resolve) => {
    const isAsync = listeners.onMessage[0]({
      type: "bridge_rpc",
      batch: { id: uuidv7(), clicked_at_ms: Date.now(), entries: [{ capture_id: captureId, groups: [[1]] }] },
      index: 0,
      action: {
        kind: "submit_capture",
        target_node_id: "mac-local",
        capture: { capture_id: captureId }
      }
    }, popupSender, resolve);
    assert.equal(isAsync, true);
  });

  const sentFrame = await bridgeRequest;
  assert.equal(sentFrame.action.capture.capture_id, captureId);
  listeners.portDisconnect[0]();
  const reply = await pendingReply;
  assert.equal(reply.result.type, "unconfirmed");
  assert.match(reply.result.capture_key, /^[0-9a-f]{64}$/);
  assert.equal(reply.result.capture_id, undefined);
  assert.equal(reply.result.request_id, sentFrame.request_id);
  assert.ok(pushedToUi.some((m) => m.type === "bridge_state_push" && m.unconfirmed.some((u) => u.capture_key === reply.result.capture_key)));
});

test("native multi-command receipt survives a worker restart without replaying the capture", async (t) => {
  const storage = {};
  const worker = await bootBackground(t, { sessionStorage: storage, receiptStep: step });
  const sender = { id: worker.extId, url: `chrome-extension://${worker.extId}/popup.html` };
  const send = (w, msg) => new Promise((resolve) => w.listeners.onMessage[0](msg, sender, resolve));
  const capture_id = uuidv7();
  const batch = { id: uuidv7(), clicked_at_ms: Date.now(), entries: [{ capture_id, groups: [[2], [4], [5]] }] };
  const pending = send(worker, { type: "bridge_rpc", batch, index: 0, action: {
    kind: "submit_capture", target_node_id: "node", capture: { capture_id, page: { title: "private title" } }
  } });
  const frame = await worker.bridgeRequest;
  assert.equal(frame.action.command_ids.length, 3);
  assert.doesNotMatch(JSON.stringify(storage), /private title/);
  worker.listeners.portMessage[0]({
    type: "bridge_response", version: 1, request_id: frame.request_id, result: {
      type: "capture_report", target_node_id: "node", capture_id, received_at_ms: 20, plan_ms: 1, elapsed_ms: 4, commands: [
        { command_id: frame.action.command_ids[0], admission: "admitted", source_ms: 1, submit_ms: 2, start_ms: 3 },
        { command_id: frame.action.command_ids[1], admission: "unknown", error: "unconfirmed", source_ms: 5, submit_ms: 6 },
        { command_id: frame.action.command_ids[2], admission: "unsent" }
      ]
    }
  });
  assert.equal((await pending).result.type, "unconfirmed");
  await closeNative();
  const rebooted = await bootBackground(t, { sessionStorage: storage, receiptStep: step });
  const snapshot = await send(rebooted, { type: "bridge_snapshot" });
  const receipt = snapshot.capture_batches[0].entries[0];
  assert.equal(receipt.request_id, frame.request_id);
  assert.deepEqual(receipt.commands.map((c) => c.admission), ["admitted", "unknown", "unsent"]);
  assert.deepEqual(receipt.commands.map((c) => c.command_id), frame.action.command_ids);
  assert.match(receipt.capture_key, /^[0-9a-f]{64}$/);
  assert.equal(snapshot.unconfirmed[0].capture_key, receipt.capture_key);
  assert.equal(JSON.stringify(storage).includes(capture_id), false);
  assert.equal(rebooted.postedToNative.some((m) => m.type === "bridge_request"), false);
});

test("scoped relay adoption follows only the matched receipt and projects no selection or raw diagnostics", async () => {
  const { storage } = fixture();
  const journal = new RelayReceipts(storage, () => {}, step);
  await journal.restore();
  const ref = { target_node_id: "node", provider: "trove.relay", operation_id: uuidv7() };
  const action = { ...ref, operation: { op: "get", operation_id: ref.operation_id } };
  const result = (fields) => ({ type: "external_operation", result: {
    ...ref, state: "accepted", revision: 5, target: "private-target", selection_json: "private-selection",
    quote: { display_name: "https://fixture.example/?key=private", quote_digest: "private-digest" },
    ...fields
  } });
  await journal.accept(action, result());
  assert.deepEqual(journal.tasks, []);
  const observe = journal.observe(ref, uuidv7());
  await observe({ adopted: true, result: result() });
  assert.equal(journal.tasks.length, 1);
  assert.equal(journal.tasks[0].operation_id, ref.operation_id);
  await observe({ result: result({ error_message: "private-diagnostic" }), finished: true });
  assert.equal(journal.tasks[0].receipt.error, "failed");
  assert.doesNotMatch(JSON.stringify(journal.tasks), /private|https:/);
  for (const fields of [{ revision: 4 }, { provider: "other" }, { target_node_id: "other" }, { operation_id: uuidv7() }]) {
    await journal.accept(action, result({ ...fields, published_file_id: uuidv7() }));
    assert.equal(journal.tasks[0].receipt.published, false);
  }
  await journal.accept(action, result({ revision: 6, error_message: "inspection_rejected" }));
  assert.equal(journal.tasks[0].receipt.error, "inspection_rejected");
});

test("a concurrent duplicate sees the original unresolved request and drain waits for the final checkpoint", async () => {
  const { open, message } = fixture();
  const journal = open();
  const sent = Promise.withResolvers();
  const release = Promise.withResolvers();
  const original = journal.submit(message, async (action, request_id) => {
    const frame = report(action, request_id);
    sent.resolve(frame);
    await release.promise;
    return frame;
  });
  const frame = await sent.promise;
  const duplicate = await journal.submit(message, report);
  assert.equal(duplicate.result.type, "unconfirmed");
  assert.equal(duplicate.result.request_id, frame.request_id);
  assert.deepEqual(duplicate.result.commands.map((c) => c.command_id), frame.result.commands.map((c) => c.command_id));
  const drained = journal.drain().then(async () => {
    const restored = open();
    await restored.restore();
    return restored.batches;
  });
  release.resolve();
  assert.equal((await original).result.type, "capture_submitted");
  const [batch] = await drained;
  assert.deepEqual(batch.entries[0].commands.map((c) => c.admission), ["admitted", "admitted"]);
  const reordered = structuredClone(message);
  reordered.index = 1;
  reordered.action.capture.capture_id = reordered.batch.entries[1].capture_id;
  reordered.batch.entries[1].groups[0].reverse();
  assert.equal((await journal.submit(reordered, report)).result.code, "conflict");
});

test("checkpoint failures preserve the last durable decision before and after dispatch", async () => {
  const { storage, open, message } = fixture();
  const write = storage.set;
  const fail = async () => { throw new Error("synthetic storage failure"); };
  storage.set = fail;
  const journal = open();
  const rejected = await journal.submit(message, report);
  assert.equal(rejected.result.type, "error");
  assert.deepEqual(journal.batches, []);
  assert.deepEqual(await storage.get(), {});
  storage.set = write;
  let frame;
  const unknown = await journal.submit(message, (action, request_id) => {
    storage.set = fail;
    frame = report(action, request_id);
    return frame;
  });
  assert.equal(unknown.result.type, "unconfirmed");
  assert.equal(journal.uncertain[0].request_id, frame.request_id);
  await closeNative();
  storage.set = write;
  const restored = open();
  await restored.restore();
  assert.deepEqual(restored.uncertain, journal.uncertain);
  await restored.accept(frame);
  assert.deepEqual(restored.uncertain, []);
  assert.equal((await restored.submit(message, report)).result.code, "conflict");
});

test("a late duplicate cannot reverse a partial host report or its checked cancellation", async () => {
  const { open, message } = fixture();
  const journal = open();
  let duplicate;
  const reply = await journal.submit(message, (action, id) => {
    duplicate = report(action, id);
    const frame = structuredClone(duplicate);
    Object.assign(frame.result.commands[0], { cancellation: "unknown", cancel_ms: 1 });
    Object.assign(frame.result.commands[1], { admission: "rejected", error: "failed", start_ms: null });
    return frame;
  });
  assert.equal(reply.result.type, "unconfirmed");
  await journal.accept(duplicate);
  const [first, second] = duplicate.result.commands;
  const lookup = (id) => async (action) => ({ result: { type: "job_updated",
    job: { node_id: action.node_id, command_id: id, state: "cancelled" } } });
  await journal.reconcile(duplicate.request_id, lookup(second.command_id));
  assert.equal(journal.uncertain.length, 1);
  await journal.reconcile(duplicate.request_id, lookup(first.command_id));
  await journal.accept(duplicate);
  assert.deepEqual(journal.uncertain, []);
  const [cancelled, rejected] = journal.batches[0].entries[0].commands;
  assert.equal(cancelled.cancellation, "cancelled");
  assert.equal(rejected.admission, "rejected");
  assert.equal(rejected.error, "failed");
});

test("only a checked unknown can be acknowledged and it never authorizes resending the original", async () => {
  const { open, message } = fixture();
  const journal = open();
  const receipt = await journal.submit(message, async (_, request_id) => ({ request_id, result: { type: "unconfirmed" } }));
  const id = receipt.result.request_id;
  await journal.acknowledge(id);
  assert.equal(journal.uncertain.length, 1);
  await journal.reconcile(id, async () => ({ result: { type: "error", code: "not_found" } }));
  await journal.acknowledge(id);
  const restored = open();
  await restored.restore();
  assert.deepEqual(restored.uncertain, []);
  assert.equal(restored.batches[0].entries[0].acknowledged, true);
  assert.equal((await restored.submit(message, report)).result.code, "conflict");
  assert.equal((await restored.submit(fixture().message, report)).result.type, "capture_submitted");
});

test("passive reads cannot regress a same-revision error or a published receipt", async () => {
  const { storage } = fixture();
  const journal = new RelayReceipts(storage, () => {}, step);
  const ref = { target_node_id: "node", provider: "relay", operation_id: uuidv7() };
  const action = { ...ref, operation: { op: "get", operation_id: ref.operation_id } };
  const result = (fields) => ({ type: "external_operation", result: {
    ...ref, state: "accepted", revision: 5, ...fields
  } });
  const observe = journal.observe(ref, ref.operation_id);
  await observe({ result: result({ error_message: "inspection_rejected" }), finished: true });
  const passive = { version: journal.tasks[0].receipt };
  assert.equal((await journal.accept(action, result(), passive)).progress, "stale");
  assert.equal(journal.tasks[0].receipt.error, "inspection_rejected");
  const published = result({ published_file_id: uuidv7() });
  assert.equal((await journal.accept(action, published, passive)).progress, "advanced");
  assert.equal((await journal.accept(action, published, passive)).progress, "unchanged");
  assert.equal((await journal.accept(action, result({ revision: 4 }), passive)).progress, "stale");
  assert.equal(journal.tasks[0].receipt.published, true);
  const replacement = new RelayReceipts(storage, () => {}, step);
  await replacement.restore();
  assert.equal(replacement.tasks[0].receipt, undefined);
  assert.equal(replacement.tasks[0].operation_id, ref.operation_id);
});

test("a disconnect before the checkpoint ignores the retired port's decision and does not dispatch", async (t) => {
  const ready = Promise.withResolvers();
  const release = Promise.withResolvers();
  const finished = Promise.withResolvers();
  const storage = {};
  const worker = await bootBackground(t, { sessionStorage: storage, receiptStep: async (action, id) => {
    const decision = await step(action, id);
    ready.resolve();
    await release.promise;
    finished.resolve();
    return decision;
  } });
  const sender = { id: worker.extId, url: `chrome-extension://${worker.extId}/popup.html` };
  const submit = new Promise((resolve) => worker.listeners.onMessage[0]({
    type: "bridge_rpc", ...fixture().message
  }, sender, resolve));
  await ready.promise;
  worker.listeners.portDisconnect[0]();
  const reply = await submit;
  assert.equal(reply.result.code, "host_unavailable");
  release.resolve();
  await finished.promise;
  const snapshot = await new Promise((resolve) =>
    worker.listeners.onMessage[0]({ type: "bridge_snapshot" }, sender, resolve));
  assert.deepEqual(snapshot.capture_batches, []);
  assert.deepEqual(snapshot.unconfirmed, []);
  assert.equal(worker.postedToNative.some((m) => m.action?.kind === "submit_capture"), false);
});

test("both full-size groups round-trip through the frame budget and excess input is rejected", async () => {
  const { message, open, other } = fixture();
  const groups = (offset) => Array.from({ length: 128 }, (_, i) => [offset + i + 1]);
  message.batch.entries[0].groups = groups(0);
  message.batch.entries[1].groups = groups(128);
  const journal = open();
  assert.equal((await journal.submit(message, report)).result.type, "capture_submitted");
  const second = { ...message, index: 1, action: { ...message.action, capture: other } };
  assert.equal((await journal.submit(second, report)).result.type, "capture_submitted");
  const restarted = open();
  await restarted.restore();
  assert.deepEqual(restarted.batches[0].entries.map((e) => e.commands.length), [128, 128]);
  const next = fixture().message;
  next.batch.entries[0].groups = [...groups(0), [129]];
  assert.equal((await restarted.submit(next, report)).result.code, "invalid_request");
  assert.equal(restarted.batches.length, 1);
});

test("a readback for the original command clears transport uncertainty without redispatch", async () => {
  const { open, message } = fixture();
  const journal = open();
  const initial = await journal.submit(message, (action, id) => {
    const receipt = report(action, id);
    Object.assign(receipt.result.commands[0], { admission: "unknown", error: "unconfirmed", start_ms: null });
    return receipt;
  });
  const [first] = initial.result.commands;
  const observed = [];
  await journal.reconcile(initial.result.request_id, async (action) => {
    observed.push(action);
    return { result: { type: "job_updated", job: { ...action, state: "running" } } };
  });
  assert.deepEqual(observed, [{ kind: "get_job", node_id: "node", command_id: first.command_id }]);
  const command = journal.batches[0].entries[0].commands[0];
  assert.equal(command.admission, "admitted");
  assert.equal(command.error, null);
  assert.equal(command.reconciled, true);
  assert.deepEqual(journal.uncertain, []);
});
