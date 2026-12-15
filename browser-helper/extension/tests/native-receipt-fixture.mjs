import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { mkdtemp, rm } from "node:fs/promises";
import { uuidv7 } from "../uuidv7.js";

// Use a fresh native executable. Nothing uses a real profile,
// the installed host, or a running controller. Only the extension's metadata
// RPC uses the pipe. Submit and lookup replies are deterministic fixtures.
let port;
async function openNative() {
  assert.ok(process.env.TROVE_BROWSER_NATIVE_BIN, "set TROVE_BROWSER_NATIVE_BIN to the compiled native host");
  const directory = await mkdtemp("/tmp/trove-capture-");
  const child = spawn(process.env.TROVE_BROWSER_NATIVE_BIN, ["chrome-extension://" + "a".repeat(32)], {
    env: { TROVE_BROWSER_NATIVE_DIR: directory }, timeout: 45000
  });
  const closed = once(child, "close");
  const pending = new Map();
  const send = (frame) => {
    const payload = Buffer.from(JSON.stringify(frame));
    const size = Buffer.alloc(4);
    size.writeUInt32LE(payload.length);
    child.stdin.write(Buffer.concat([size, payload]));
  };
  let bytes = Buffer.alloc(0);
  child.stdout.on("data", (chunk) => {
    bytes = Buffer.concat([bytes, chunk]);
    while (bytes.length >= 4 && bytes.length >= bytes.readUInt32LE() + 4) {
      const end = 4 + bytes.readUInt32LE();
      const frame = JSON.parse(bytes.subarray(4, end));
      bytes = bytes.subarray(end);
      if (frame.type === "bridge_response") {
        pending.get(frame.request_id)?.resolve(frame);
        pending.delete(frame.request_id);
      }
    }
  });
  child.on("close", () => {
    for (const call of pending.values()) call.reject(new Error("native port closed"));
    pending.clear();
  });
  send({ version: 1, type: "hello", browser_id: uuidv7() });
  return {
    async step(action, request_id = uuidv7()) {
      const call = Promise.withResolvers();
      pending.set(request_id, call);
      send({ version: 1, type: "bridge_request", request_id, action });
      return call.promise;
    },
    async close() {
      try {
        child.stdin.end();
        const [code] = await closed;
        assert.equal(code, 0);
        assert.equal(bytes.length, 0, "native output ended on a complete frame");
      } finally {
        await rm(directory, { recursive: true });
      }
    }
  };
}

export async function step(action, id) {
  port ??= openNative();
  return (await port).step(action, id);
}

export async function closeNative() {
  const current = port;
  port = null;
  if (current) await (await current).close();
}
