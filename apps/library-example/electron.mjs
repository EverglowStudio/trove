import { trove_ffi } from "../../target/bindings/library-electron/src/ffi/electron/index.js";
import * as platform from "../../target/bindings/library-electron/src/ffi/electron/platform.js";
import { consume } from "./consume.mjs";

export async function run(root) {
  if (typeof require !== "undefined" || !window.__uniffiBackend) throw new Error("Expected an isolated preload");
  return consume(trove_ffi, platform, {
    root, native: true, canvas: document.querySelector("canvas"),
    show(text) {
      const line = document.createElement("li");
      line.textContent = text;
      document.querySelector("ol").append(line);
    },
  });
}
