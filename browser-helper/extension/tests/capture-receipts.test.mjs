import assert from "node:assert/strict";
import test from "node:test";
import { captureBatch, CaptureReceipts } from "../capture-receipts.js";
import { uuidv7 } from "../uuidv7.js";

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
  const capture = { capture_id: uuidv7(), media: [], observed_snapshot: {
    assets: [{ asset_id: "c" }, { asset_id: "b" }, { asset_id: "a" }]
  } };
  const batch = captureBatch([{ capture, chosen: [selectable[0], selectable[2]] }], selectable,
    { at: Date.now(), start: performance.now(), selection: 1 });
  assert.deepEqual(batch.entries[0].groups, [[3], [1]]);
});
