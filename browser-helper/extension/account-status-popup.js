import { observeAccountStatus } from "./account-status-view.js";

const stop = observeAccountStatus(document, chrome.runtime);
globalThis.addEventListener("pagehide", stop, { once: true });
