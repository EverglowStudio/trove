import { trove_ffi } from "../../../target/bindings/wasm/src/ffi/browser/index.js";
import { initialize } from "../../../target/bindings/wasm/src/ffi/browser/platform.js";

export type * from "../../../target/bindings/wasm/src/ffi/browser/index.js";
export { trove_ffi, UniffiError } from "../../../target/bindings/wasm/src/ffi/browser/index.js";
export { close as closeRuntime, releaseReference } from "../../../target/bindings/wasm/src/ffi/browser/platform.js";

export type Api = typeof trove_ffi;
export const ready = initialize().then(() => trove_ffi);
