import { trove_ffi } from "../../target/bindings/library-wasm/src/ffi/browser/index.js";
import * as platform from "../../target/bindings/library-wasm/src/ffi/browser/platform.js";
import { consume } from "./consume.mjs";

self.onmessage = async ({ data: canvas }) => {
  try {
    await platform.initialize();
    const result = await consume(trove_ffi, platform, {
      root: "palette", native: false, canvas,
      show: line => postMessage({ line }),
    });
    postMessage({ result });
  } catch (error) {
    postMessage({ error: error.variant ?? error.message });
  }
};
