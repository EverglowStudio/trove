import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { once } from "node:events";
import test from "node:test";
import { prepareCapture, submitCapture } from "../protocol.js";

// This requires the centrally compiled helper. It never opens or automates a browser.
test("actual extension envelope reaches the Rust receiver and its consumer claim API", { timeout: 15000 }, async () => {
  const binary = process.env.TROVE_BROWSER_HELPER_BIN;
  assert.ok(binary, "set TROVE_BROWSER_HELPER_BIN to the centrally compiled helper; no mock fallback");
  const captureToken = "fixture-capture-token-no-private-data";
  const consumerToken = "fixture-consumer-token-no-private-data";
  const child = spawn(binary, [], { env: {
    PATH: process.env.PATH,
    TROVE_BROWSER_CAPTURE_TOKEN: captureToken,
    TROVE_BROWSER_CONSUMER_TOKEN: consumerToken,
    TROVE_BROWSER_EXTENSION_ORIGIN: "chrome-extension://aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
    TROVE_BROWSER_AUTHORIZED_UNTIL_MS: String(Date.now() + 60000)
  }, stdio: ["ignore", "ignore", "pipe"] });
  // Discard bounded fixture diagnostics; no credentials are printed by the helper.
  child.stderr.resume();
  const closed = once(child, "exit");
  try {
    const endpoint = "http://127.0.0.1:19281/v1/browser/captures";
    const capture = prepareCapture({ url: "http://127.0.0.1:19281/fixture", title: "Loopback fixture" },
      [{ url: "http://127.0.0.1:19281/media", display_name: "Synthetic media" }], [[]], "extension-fixture");
    let receipt;
    for (let attempt = 0; attempt < 50; attempt++) {
      if (child.exitCode !== null) throw new Error("Helper exited before accepting the fixture");
      try { receipt = await submitCapture(capture, captureToken, AbortSignal.timeout(1000), endpoint); break; }
      catch (error) {
        if (!(error instanceof TypeError)) throw error;
        await new Promise((resolve) => setTimeout(resolve, 50));
      }
    }
    assert.equal(receipt?.state, "accepted");
    assert.match(receipt.media_ids[0], /^media:[0-9a-f]{64}$/);
    const claimed = await fetch(`${endpoint}/${capture.capture_id}/claim`, { method: "POST", redirect: "error",
      headers: { authorization: `Bearer ${consumerToken}` }, signal: AbortSignal.timeout(1000) });
    assert.equal(claimed.status, 200);
    assert.deepEqual(await claimed.json(), capture);
  } finally {
    child.kill("SIGTERM");
    const timer = setTimeout(() => child.kill("SIGKILL"), 3000);
    const [code, signal] = await closed;
    clearTimeout(timer);
    assert.equal(signal, null);
    assert.equal(code, 0);
  }
});
