import { MAX_CAPTURE_BYTES, networkUrl } from "./protocol.js";
import { captureHeaders, preparePageCapture, scannerFor } from "./page-capture.js";

export const NATIVE_HOST = "com.everglow.trove.browser";
export const MAX_CONTROL_BYTES = 32 * 1024;
export const MAX_NATIVE_BYTES = 557_056;
export const MAX_REQUESTS = 128;
export const MAX_TABS = 128;
const uuid = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;
const bytes = (value) => new TextEncoder().encode(JSON.stringify(value)).length;
const exact = (value, fields) => value !== null && typeof value === "object" && !Array.isArray(value)
  && Object.keys(value).length === fields.length && fields.every((field) => Object.hasOwn(value, field));

export function validBrowserId(value) { return typeof value === "string" && uuid.test(value); }

class CaptureError extends Error {
  constructor(code) { super(code); this.code = code; }
}

export function validateNativeCommand(value, now) {
  const common = ["version", "type", "request_id"];
  const fields = value?.type === "cancel" ? common
    : value?.type === "probe" ? [...common, "page_url", "expires_at_ms"]
    : value?.type === "capture" ? [...common, "page_url", "tab_id", "include_session", "expires_at_ms"] : [];
  if (!fields.length || !exact(value, fields) || bytes(value) > MAX_CONTROL_BYTES
      || value.version !== 1 || !validBrowserId(value.request_id)) throw new CaptureError("invalid_request");
  if (value.type === "cancel") return value;
  if (!Number.isSafeInteger(value.expires_at_ms) || value.expires_at_ms > now + 300_000) throw new CaptureError("invalid_request");
  if (value.expires_at_ms <= now) throw new CaptureError("expired");
  try {
    if (typeof value.page_url !== "string" || new TextEncoder().encode(value.page_url).length > 16 * 1024
        || networkUrl(value.page_url).href !== value.page_url) throw new Error();
  } catch { throw new CaptureError("invalid_request"); }
  if (value.type === "capture" && (!Number.isSafeInteger(value.tab_id) || value.tab_id < 0
      || typeof value.include_session !== "boolean")) throw new CaptureError("invalid_request");
  return value;
}

// A connected native port owns at most one Chrome API chain. Closing or cancelling
// never races a promise: its actual completion releases the slot.
export class NativeSession {
  constructor(api, send, { now = Date.now, protocolFailure = () => {} } = {}) {
    this.api = api;
    this.send = send;
    this.now = now;
    this.protocolFailure = protocolFailure;
    this.active = undefined;
    this.closed = false;
    this.seen = new Map();
  }

  reply(requestId, result) {
    if (this.closed) return;
    const frame = { version: 1, type: "result", request_id: requestId, result };
    try {
      if (bytes(frame) > MAX_NATIVE_BYTES) throw new Error();
      this.send(frame);
    } catch {
      this.closed = true;
      if (this.active) this.active.cancelled = true;
      this.protocolFailure();
    }
  }

  receive(value) {
    if (this.closed) return Promise.resolve();
    let command;
    try { command = validateNativeCommand(value, this.now()); }
    catch (error) {
      if (validBrowserId(value?.request_id) && value.request_id !== this.active?.command.request_id) {
        this.reply(value.request_id, { type: "error", code: error.code ?? "invalid_request" });
      }
      else {
        this.closed = true;
        if (this.active) this.active.cancelled = true;
        this.protocolFailure();
      }
      return this.closed ? this.active?.done ?? Promise.resolve() : Promise.resolve();
    }
    if (command.type === "cancel") {
      if (this.active?.command.request_id === command.request_id) this.active.cancelled = true;
      return this.active?.command.request_id === command.request_id ? this.active.done : Promise.resolve();
    }
    for (const [id, expiry] of this.seen) if (expiry <= this.now()) this.seen.delete(id);
    if (this.seen.has(command.request_id)) {
      // A duplicate active ID must not masquerade as its terminal result.
      this.closed = true;
      if (this.active) this.active.cancelled = true;
      this.protocolFailure();
      return this.active?.done ?? Promise.resolve();
    }
    if (this.active || this.seen.size >= MAX_REQUESTS) {
      this.reply(command.request_id, { type: "error", code: "busy" });
      return Promise.resolve();
    }
    this.seen.set(command.request_id, command.expires_at_ms);
    const task = { command, cancelled: false, done: undefined };
    this.active = task;
    task.done = this.run(task).then(
      (result) => this.finish(task, result),
      (error) => this.finish(task, { type: "error", code: this.terminalCode(task, error) })
    );
    return task.done;
  }

  terminalCode(task, error) {
    if (task.cancelled || this.closed) return "cancelled";
    if (this.now() >= task.command.expires_at_ms) return "expired";
    return error instanceof CaptureError ? error.code : "capture_failed";
  }

  finish(task, result) {
    if (task.cancelled || this.closed || this.now() >= task.command.expires_at_ms) {
      result = { type: "error", code: this.terminalCode(task) };
    }
    if (this.active === task) this.active = undefined;
    this.reply(task.command.request_id, result);
  }

  guard(task) {
    if (task.cancelled || this.closed) throw new CaptureError("cancelled");
    if (this.now() >= task.command.expires_at_ms) throw new CaptureError("expired");
  }

  async checked(task, operation) {
    this.guard(task);
    const value = await operation();
    this.guard(task);
    return value;
  }

  async permission(task) {
    const command = task.command;
    const request = { origins: [`${new URL(command.page_url).origin}/*`] };
    if (command.include_session) request.permissions = ["cookies"];
    if (!await this.checked(task, () => this.api.permissions.contains(request))) throw new CaptureError("permission_required");
  }

  async tab(task) {
    let tab;
    try { tab = await this.checked(task, () => this.api.tabs.get(task.command.tab_id)); }
    catch (error) {
      if (error instanceof CaptureError) throw error;
      throw new CaptureError("page_not_found");
    }
    if (!tab || tab.incognito || tab.id !== task.command.tab_id) throw new CaptureError("page_not_found");
    if (tab.url !== task.command.page_url || tab.pendingUrl) throw new CaptureError("page_changed");
    return tab;
  }

  async run(task) {
    await this.permission(task);
    const command = task.command;
    if (command.type === "probe") {
      const tabs = await this.checked(task, () => this.api.tabs.query({ url: `${new URL(command.page_url).origin}/*` }));
      const matches = tabs.filter((tab) => tab.url === command.page_url && !tab.incognito && !tab.pendingUrl);
      if (matches.length > MAX_TABS || matches.some((tab) => !Number.isSafeInteger(tab.id) || tab.id < 0
          || !Number.isSafeInteger(tab.windowId) || tab.windowId < 0)) throw new CaptureError("capture_failed");
      await this.permission(task);
      return { type: "tabs", tabs: matches.map((tab) => ({ id: tab.id, window_id: tab.windowId })) };
    }
    await this.tab(task);
    const results = await this.checked(task, () => this.api.scripting.executeScript({
      target: { tabId: command.tab_id }, func: scannerFor(command.page_url)
    }));
    if (results.length !== 1 || results[0].frameId !== 0 || !results[0].result) throw new CaptureError("capture_failed");
    const snapshot = results[0].result;
    if (snapshot.url !== command.page_url) throw new CaptureError("page_changed");
    await this.tab(task);
    await this.permission(task);
    if (!Array.isArray(snapshot.media) || snapshot.media.length > 128) throw new CaptureError("capture_failed");
    if (!snapshot.media.length) throw new CaptureError("no_media");
    const headers = await captureHeaders(this.api, snapshot, snapshot.media, command.tab_id, command.include_session,
      (operation) => this.checked(task, operation));
    await this.tab(task);
    await this.permission(task);
    const capture = preparePageCapture(snapshot, snapshot.media, headers, command.request_id, this.now());
    capture.expires_at_ms = Math.min(capture.expires_at_ms, command.expires_at_ms);
    if (capture.page.url !== command.page_url || bytes(capture) > MAX_CAPTURE_BYTES) throw new CaptureError("capture_failed");
    this.guard(task);
    return { type: "capture", capture };
  }

  async close() {
    this.closed = true;
    if (this.active) {
      this.active.cancelled = true;
      await this.active.done;
    }
  }
}
