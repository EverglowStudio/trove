"use strict";

const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");

function createObserver(dir, launch, plan) {
  const root = path.join(dir, "library");
  const ui = {};
  let session;
  let ack = false;
  let attempted = false;

  return {
    beforeConnect(config) {
      assert.equal(attempted, false, "Only one connection per launch is allowed");
      attempted = true;
      assert.equal(config.mode, "openExisting");
      assert.equal(config.location.tag, "Local");
      assert.equal(config.workspaceId, plan.workspace_id);
      assert.equal(config.root, root);
      assert(fs.lstatSync(root).isDirectory());
    },

    async onCoordinatorOpen(library, coordinator, status) {
      assert.equal(status.workspace_id, plan.workspace_id);
      assert.equal(status.library_is_remote, false);
      assert.equal(status.remote_sync_configured, false);
      assert.equal(status.read_only_ceiling, false);
      assert.equal(status.can_write_views, true);
      assert.equal(typeof library.uiSmokeObserveJson, "function");
      await coordinator.startUiSmokeRecording();
      session = { library, coordinator };
    },

    facts() {
      assert(session, "No active smoke session");
      const { library, coordinator } = session;
      const workspace = JSON.parse(coordinator.workspaceSnapshotJson());
      const pane = workspace.focused_pane_id;
      const { active_view_pane_ids: views, active_inspector_pane_ids: inspectors } =
        JSON.parse(coordinator.snapshotJson());
      assert(!workspace.active_fixed_entry && views.includes(pane), "No focused view");
      return JSON.parse(library.uiSmokeObserveJson(
        coordinator.viewSnapshotJson(pane),
        inspectors.includes(pane) ? coordinator.inspectorSnapshotJson(pane) : "null",
        coordinator.actionCenterSnapshotJson(),
      ));
    },

    async beforeCoordinatorClose() {
      if (!session) return;
      const { coordinator } = session;
      session = null;
      const bytes = await coordinator.finishUiSmokeRecording();
      assert(bytes instanceof Uint8Array && bytes.length > 0, "Missing coordinator recording");
      await fs.promises.writeFile(path.join(dir, `launch-${launch}.rsb1`), bytes, {
        mode: 0o600, flag: "wx",
      });
    },

    onCloseAck(error) {
      ack = error == null;
    },

    onUiClose(key, report) {
      ui[key] = report?.clean === true && report.errors?.length === 0;
    },

    onShutdown(report, errors) {
      const lib = report?.libraryReports?.primaryLibrary;
      const result = {
        ui_clean: ui.coordinator === true && ui.app === true &&
          report?.clean === true && errors.length === 0,
        library_clean: lib?.mediaDrained === true && lib.cacheClosed === true &&
          lib.clientLocalDrained === true && lib.clientCleanupAcknowledged === true &&
          lib.hostClosed === true && lib.firstError == null && lib.cleanupErrors?.length === 0,
        ack,
      };
      fs.writeFileSync(path.join(dir, `close-${launch}.json`), JSON.stringify(result), {
        mode: 0o600, flag: "wx",
      });
    },
  };
}

module.exports = { createObserver };
