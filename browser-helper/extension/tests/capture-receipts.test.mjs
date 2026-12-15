import assert from "node:assert/strict";
import test from "node:test";
import { articlePublication, captureBatch } from "../capture-receipts.js";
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

test("snapshot order and selected ordinals stay associated even when the display is reordered", () => {
  const selectable = [{ id: "a" }, { id: "b" }, { id: "c" }];
  const capture = { capture_id: uuidv7(), media: [], selected_asset_ids: ["a", "c"], observed_snapshot: {
    assets: [{ asset_id: "c" }, { asset_id: "b" }, { asset_id: "a" }]
  } };
  const batch = captureBatch([{ capture, chosen: [selectable[0], selectable[2]] }], selectable,
    { at: Date.now(), start: performance.now(), selection: 1 });
  assert.deepEqual(batch.entries[0].groups, [[3], [1]]);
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
