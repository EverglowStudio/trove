import assert from "node:assert/strict";
import test from "node:test";
import { prepareCapture, networkUrl, MAX_CAPTURE_BYTES } from "../protocol.js";

test("the extension passes facts without inventing durable site identity or a route", () => {
  const snapshot = { url: "https://fixture.invalid/watch?id=7#player", title: "Fixture" };
  const capture = prepareCapture(snapshot, [{ url: "https://cdn.invalid/media?signature=synthetic", display_name: "Media" }],
    [[{ name: "cookie", value: "session=synthetic-only" }]], "fixture-id", 1000);
  assert.equal(capture.page.url, snapshot.url);
  assert.equal(networkUrl(snapshot.url).href, "https://fixture.invalid/watch?id=7");
  assert.equal(capture.media[0].source_key, null);
  assert.equal(capture.page.source_key, null);
  assert.equal(capture.media[0].headers.origin, "https://cdn.invalid");
  assert.equal(capture.expires_at_ms, 301000);
  assert.equal(capture.route, undefined);
  assert.equal(capture.command, undefined);
});

test("non-network sources, empty selections and oversized captures cannot be submitted", () => {
  for (const url of ["file:///tmp/a", "blob:https://fixture.invalid/a", "https://u:p@fixture.invalid/a"]) {
    assert.throws(() => networkUrl(url));
  }
  const page = { url: "https://fixture.invalid/page", title: "Fixture" };
  assert.throws(() => prepareCapture(page, [], []));
  assert.throws(() => prepareCapture(page, Array.from({ length: 129 }, (_, i) => ({ url: `https://fixture.invalid/${i}`, display_name: "Media" })), []));
  assert.throws(() => prepareCapture(page, [{ url: "https://fixture.invalid/file", display_name: "x".repeat(MAX_CAPTURE_BYTES) }], []));
});
