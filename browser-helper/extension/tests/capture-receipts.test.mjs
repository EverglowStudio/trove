import assert from "node:assert/strict";
import test from "node:test";
import { articlePublication, captureBatch, CaptureReceipts, RelayReceipts } from "../capture-receipts.js";
import { uuidv7 } from "../uuidv7.js";

test("a scoped list can only project a matching publication, never unrelated or merely quoted operations", () => {
  const request = { origin_provider: "article", origin_source_target: "private-post", selected_key: "private-file" };
  const receipt = { target_node_id: "node", provider: "relay", operation_id: uuidv7(), revision: 7,
    target: request.selected_key, state: "accepted", quote: { display_name: "Clip.mp4", quote_digest: "private-quote" } };
  const card = (extra, req = request) => articlePublication("node", "relay", req, { ...receipt, ...extra });
  assert.equal(card({}), null);
  const published = { published_file_id: uuidv7() };
  assert.equal(card(published).receipt.published, true);
  assert.doesNotMatch(JSON.stringify(card(published)), /private-/);
  assert.equal(card({ job_command_id: uuidv7(), error_message: "publication_failed" }).receipt.error, "publication_failed");
  for (const mismatch of [{ target_node_id: "elsewhere" }, { provider: "other" }, { target: "other" },
    { operation_id: "broken" }, { revision: 0 }, { published_file_id: "broken" }]) {
    assert.equal(card({ ...published, ...mismatch }), null);
  }
  assert.equal(card(published, { ...request, origin_source_target: "" }), null);
});

test("scoped relay adoption follows only the matched receipt and projects no selection or raw diagnostics", async () => {
  const { storage } = fixture();
  const journal = new RelayReceipts(storage, () => {});
  await journal.restore();
  const ref = { target_node_id: "node", provider: "trove.relay", operation_id: uuidv7() };
  const action = { ...ref, operation: { op: "get", operation_id: ref.operation_id } };
  const result = (fields) => ({ type: "external_operation", result: {
    ...ref, state: "accepted", revision: 5, target: "private-target", selection_json: "private-selection",
    quote: { display_name: "https://fixture.example/?key=private", quote_digest: "private-digest" },
    ...fields
  } });
  journal.accept(action, result());
  assert.deepEqual(journal.tasks, []);
  const observe = journal.observe(ref, uuidv7());
  observe({ adopted: true, result: result() });
  assert.equal(journal.tasks.length, 1);
  assert.equal(journal.tasks[0].operation_id, ref.operation_id);
  observe({ result: result({ error_message: "private-diagnostic" }), finished: true });
  assert.equal(journal.tasks[0].receipt.error, "failed");
  assert.doesNotMatch(JSON.stringify(journal.tasks), /private|https:/);
  for (const fields of [{ revision: 4 }, { provider: "other" }, { target_node_id: "other" }, { operation_id: uuidv7() }]) {
    journal.accept(action, result({ ...fields, published_file_id: uuidv7() }));
    assert.equal(journal.tasks[0].receipt.published, false);
  }
  journal.accept(action, result({ revision: 6, error_message: "inspection_rejected" }));
  assert.equal(journal.tasks[0].receipt.error, "inspection_rejected");
});

function fixture() {
  let data = {};
  const storage = {
    async get() { return structuredClone(data); },
    async set(value) { data = structuredClone(value); }
  };
  const open = () => new CaptureReceipts(storage, () => {});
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
      source_ms: 1, submit_ms: 1, start_ms: 1, extra: "private-raw-response" })) } };
}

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

test("snapshot order and selected ordinals stay associated even when the display is reordered", () => {
  const selectable = [{ id: "a" }, { id: "b" }, { id: "c" }];
  const capture = { capture_id: uuidv7(), media: [], selected_asset_ids: ["a", "c"], observed_snapshot: {
    assets: [{ asset_id: "c" }, { asset_id: "b" }, { asset_id: "a" }]
  } };
  const batch = captureBatch([{ capture, chosen: [selectable[0], selectable[2]] }], selectable,
    { at: Date.now(), start: performance.now(), selection: 1 });
  assert.deepEqual(batch.entries[0].groups, [[3], [1]]);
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

test("selected children of a work stay grouped, and generic ordinals keep the popup positions", () => {
  const selectable = ["a", "b", "c", "d"].map((id) => ({ id }));
  const click = { at: Date.now(), start: performance.now(), selection: 1 };
  const work = { capture_id: uuidv7(), provider: "example", media: [{ source_key: "work" }],
    selected_asset_ids: ["a", "c"] };
  const generic = { capture_id: uuidv7(), provider: "browser", media: [{}, {}],
    selected_asset_ids: ["#ordinal=1", "#ordinal=2"] };
  const batch = captureBatch([
    { capture: work, chosen: [selectable[0], selectable[2]] },
    { capture: generic, chosen: [selectable[1], selectable[3]] },
  ], selectable, click);
  assert.deepEqual(batch.entries.map((e) => e.groups), [[[1, 3]], [[2], [4]]]);
});
