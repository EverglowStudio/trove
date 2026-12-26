import { test } from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { createObserver } from "./ui-smoke-observer.cjs";

const plan = { workspace_id: "ui-smoke-observer" };

function directory(t) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "trove-ui-observer-"));
  t.after(() => fs.rmSync(dir, { recursive: true }));
  fs.mkdirSync(path.join(dir, "library"));
  return dir;
}

test("smoke accepts only a single open of the prebuilt local workspace", (t) => {
  const dir = directory(t);
  const config = {
    root: path.join(dir, "library"), mode: "openExisting",
    workspaceId: plan.workspace_id, location: { tag: "Local" },
  };
  for (const bad of [
    { mode: "initializeLocal" }, { location: { tag: "Pair" } },
    { root: dir }, { workspaceId: "default" },
  ]) {
    assert.throws(() => createObserver(dir, 1, plan).beforeConnect({ ...config, ...bad }));
  }
  const observer = createObserver(dir, 1, plan);
  observer.beforeConnect(config);
  assert.throws(() => observer.beforeConnect(config));
});

test("observations use the focused coordinator pane and stop before export", async (t) => {
  const dir = directory(t);
  const observer = createObserver(dir, 2, plan);
  const calls = [];
  const coordinator = {
    async startUiSmokeRecording() { calls.push("start"); },
    async finishUiSmokeRecording() { calls.push("finish"); return Uint8Array.of(1, 2); },
    workspaceSnapshotJson: () => '{"focused_pane_id":"b"}',
    snapshotJson: () => '{"active_view_pane_ids":["a","b"],"active_inspector_pane_ids":["a"]}',
    viewSnapshotJson: (id) => JSON.stringify(id),
    actionCenterSnapshotJson: () => '{"commands":[]}',
  };
  const library = { uiSmokeObserveJson: (...args) => JSON.stringify(args) };
  await observer.onCoordinatorOpen(library, coordinator, {
    workspace_id: plan.workspace_id, library_is_remote: false, remote_sync_configured: false,
    read_only_ceiling: false, can_write_views: true,
  });
  assert.deepEqual(observer.facts(), ['"b"', "null", '{"commands":[]}']);
  await observer.beforeCoordinatorClose();
  assert.throws(() => observer.facts());
  assert.deepEqual(calls, ["start", "finish"]);
  assert.deepEqual(fs.readFileSync(path.join(dir, "launch-2.rsb1")), Buffer.from([1, 2]));
});

test("shutdown requires both UI reports, renderer ACK and the owned library drain", (t) => {
  const dir = directory(t);
  const report = { clean: true, libraryReports: { primaryLibrary: {
    mediaDrained: true, clientCleanupAcknowledged: true, clientLocalDrained: true,
    cacheClosed: true, hostClosed: true, firstError: null, cleanupErrors: [],
  } } };
  const read = (launch) => JSON.parse(fs.readFileSync(path.join(dir, `close-${launch}.json`)));
  const ui = { clean: true, errors: [] };
  const first = createObserver(dir, 1, plan);
  first.onUiClose("app", ui);
  first.onUiClose("coordinator", ui);
  first.onCloseAck(null);
  first.onShutdown(report, []);
  assert.deepEqual(read(1), { ui_clean: true, library_clean: true, ack: true });
  const second = createObserver(dir, 2, plan);
  second.onUiClose("app", ui);
  report.libraryReports.primaryLibrary.hostClosed = null;
  second.onShutdown(report, []);
  assert.deepEqual(read(2), { ui_clean: false, library_clean: false, ack: false });
});
