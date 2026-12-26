import assert from "node:assert/strict";
import { readdir, readFile } from "node:fs/promises";
import test from "node:test";
import {
  MAX_PENDING_UI_RECEIPTS,
  PENDING_UI_RECEIPTS_STORAGE_KEY,
  PANEL_SYNC_PORT_NAME,
  PendingReceiptJournal,
  createExtensionPanelBridge,
  formatJobTargetKey,
  markBridgeStateJobsStale,
  normalizeVersionFrontier,
  projectBatchSummaryToViewThisBatch,
  projectBridgeJobToJobRowState,
  projectBridgeStateToActivitySnapshot,
} from "../panel-bridge.js";
import { sessionArea } from "./background-fixture.mjs";
import { resetSiteAdapters } from "../adapters/registry.js";
import { createImportTasks } from "../popup-tasks.js";

let cachedBundle = null;
async function loadSharedPanelsBundle() {
  if (!cachedBundle) {
    cachedBundle = await import("../shared-panels-bundle.js");
  }
  return cachedBundle;
}

// ---------------------------------------------------------------------------
// Minimal zero-dependency DOM harness for real React 18 interactive tests
// running directly under `node --test` (offline, zero extra dependencies).
// ---------------------------------------------------------------------------

class MockEvent {
  constructor(type, init = {}) {
    this.type = type;
    this.bubbles = init.bubbles !== undefined ? Boolean(init.bubbles) : true;
    this.cancelable = init.cancelable !== undefined ? Boolean(init.cancelable) : true;
    this.defaultPrevented = false;
    this.cancelBubble = false;
    this.target = null;
    this.currentTarget = null;
    this.eventPhase = 0;
    this.timeStamp = Date.now();
    this.isTrusted = true;
    this.key = "";
    this.metaKey = false;
    this.ctrlKey = false;
    this.altKey = false;
    this.shiftKey = false;
    this.isComposing = false;
    Object.assign(this, init);
  }
  preventDefault() {
    if (this.cancelable) this.defaultPrevented = true;
  }
  stopPropagation() {
    this.cancelBubble = true;
  }
  stopImmediatePropagation() {
    this.cancelBubble = true;
  }
}

class MockNode {
  constructor(nodeType, nodeName, doc) {
    this.nodeType = nodeType;
    this.nodeName = nodeName;
    this.ownerDocument = doc;
    this.parentNode = null;
    this.childNodes = [];
    this._listeners = new Map();
  }
  get parentElement() {
    return this.parentNode instanceof MockElement ? this.parentNode : null;
  }
  get firstChild() {
    return this.childNodes[0] ?? null;
  }
  get lastChild() {
    return this.childNodes[this.childNodes.length - 1] ?? null;
  }
  get nextSibling() {
    if (!this.parentNode) return null;
    const idx = this.parentNode.childNodes.indexOf(this);
    return idx >= 0 ? (this.parentNode.childNodes[idx + 1] ?? null) : null;
  }
  get previousSibling() {
    if (!this.parentNode) return null;
    const idx = this.parentNode.childNodes.indexOf(this);
    return idx > 0 ? (this.parentNode.childNodes[idx - 1] ?? null) : null;
  }
  get children() {
    return this.childNodes.filter((n) => n instanceof MockElement);
  }
  appendChild(child) {
    if (child.nodeType === 11) {
      for (const grand of [...child.childNodes]) this.appendChild(grand);
      return child;
    }
    if (child.parentNode) child.parentNode.removeChild(child);
    child.parentNode = this;
    child.ownerDocument = this.nodeType === 9 ? this : this.ownerDocument;
    this.childNodes.push(child);
    return child;
  }
  insertBefore(child, ref) {
    if (ref === null) return this.appendChild(child);
    if (child.nodeType === 11) {
      for (const grand of [...child.childNodes]) this.insertBefore(grand, ref);
      return child;
    }
    if (child.parentNode) child.parentNode.removeChild(child);
    const idx = this.childNodes.indexOf(ref);
    if (idx < 0) return this.appendChild(child);
    child.parentNode = this;
    child.ownerDocument = this.nodeType === 9 ? this : this.ownerDocument;
    this.childNodes.splice(idx, 0, child);
    return child;
  }
  removeChild(child) {
    const idx = this.childNodes.indexOf(child);
    if (idx >= 0) {
      this.childNodes.splice(idx, 1);
      child.parentNode = null;
    }
    return child;
  }
  append(...nodes) {
    for (const node of nodes) {
      if (typeof node === "string") {
        this.appendChild(this.ownerDocument.createTextNode(node));
      } else if (node) {
        this.appendChild(node);
      }
    }
  }
  replaceChildren(...nodes) {
    for (const c of [...this.childNodes]) this.removeChild(c);
    this.append(...nodes);
  }
  contains(other) {
    let cursor = other;
    while (cursor) {
      if (cursor === this) return true;
      cursor = cursor.parentNode;
    }
    return false;
  }
  get textContent() {
    if (this.nodeType === 3 || this.nodeType === 8) return this._data;
    return this.childNodes.filter((c) => c.nodeType !== 8).map((c) => c.textContent).join("");
  }
  set textContent(value) {
    if (this.nodeType === 3 || this.nodeType === 8) {
      this._data = String(value);
      return;
    }
    for (const c of [...this.childNodes]) c.parentNode = null;
    this.childNodes.length = 0;
    const str = String(value ?? "");
    if (str.length > 0 && this.ownerDocument) {
      this.appendChild(this.ownerDocument.createTextNode(str));
    }
  }
  addEventListener(type, listener, options) {
    const capture = typeof options === "boolean" ? options : Boolean(options?.capture);
    let list = this._listeners.get(type);
    if (!list) {
      list = [];
      this._listeners.set(type, list);
    }
    if (!list.some((e) => e.listener === listener && e.capture === capture)) {
      list.push({ listener, capture });
    }
  }
  removeEventListener(type, listener, options) {
    const capture = typeof options === "boolean" ? options : Boolean(options?.capture);
    const list = this._listeners.get(type);
    if (!list) return;
    const idx = list.findIndex((e) => e.listener === listener && e.capture === capture);
    if (idx >= 0) list.splice(idx, 1);
  }
  dispatchEvent(event) {
    event.target = this;
    const path = [];
    let cursor = this;
    while (cursor) {
      path.push(cursor);
      cursor = cursor.parentNode;
    }
    const ancestors = path.slice(1).reverse();
    for (const node of ancestors) {
      if (event.cancelBubble) break;
      event.eventPhase = 1;
      event.currentTarget = node;
      for (const entry of [...(node._listeners.get(event.type) ?? [])]) {
        if (entry.capture) entry.listener.call(node, event);
      }
    }
    if (!event.cancelBubble) {
      event.eventPhase = 2;
      event.currentTarget = this;
      for (const entry of [...(this._listeners.get(event.type) ?? [])]) {
        entry.listener.call(this, event);
      }
    }
    if (event.bubbles) {
      for (const node of path.slice(1)) {
        if (event.cancelBubble) break;
        event.eventPhase = 3;
        event.currentTarget = node;
        for (const entry of [...(node._listeners.get(event.type) ?? [])]) {
          if (!entry.capture) entry.listener.call(node, event);
        }
      }
    }
    event.eventPhase = 0;
    event.currentTarget = null;
    return !event.defaultPrevented;
  }
}

class MockText extends MockNode {
  constructor(data, doc) {
    super(3, "#text", doc);
    this._data = String(data);
  }
  get nodeValue() {
    return this._data;
  }
  set nodeValue(val) {
    this._data = String(val ?? "");
  }
  get data() {
    return this._data;
  }
  set data(val) {
    this._data = String(val ?? "");
  }
}

class MockComment extends MockNode {
  constructor(data, doc) {
    super(8, "#comment", doc);
    this._data = String(data);
  }
}

class MockElement extends MockNode {
  constructor(tagName, doc) {
    super(1, tagName.toUpperCase(), doc);
    this.tagName = tagName.toUpperCase();
    this.namespaceURI = "http://www.w3.org/1999/xhtml";
    this._attrs = new Map();
    this._value = "";
    this._checked = false;
    this.style = {
      setProperty() {},
      removeProperty() {},
    };
    const self = this;
    this.dataset = new Proxy(
      {},
      {
        get(_t, prop) {
          if (typeof prop !== "string") return undefined;
          const attr = "data-" + prop.replace(/[A-Z]/g, (m) => `-${m.toLowerCase()}`);
          return self._attrs.get(attr);
        },
        set(_t, prop, val) {
          if (typeof prop !== "string") return false;
          const attr = "data-" + prop.replace(/[A-Z]/g, (m) => `-${m.toLowerCase()}`);
          self._attrs.set(attr, String(val));
          return true;
        },
      },
    );
  }
  get id() {
    return this._attrs.get("id") ?? "";
  }
  set id(v) {
    this.setAttribute("id", String(v));
  }
  get className() {
    return this._attrs.get("class") ?? "";
  }
  set className(v) {
    this.setAttribute("class", String(v));
  }
  get type() {
    return this._attrs.get("type") ?? "";
  }
  set type(v) {
    this.setAttribute("type", String(v));
  }
  get value() {
    return this._value;
  }
  set value(v) {
    this._value = String(v ?? "");
  }
  get checked() {
    return this._checked;
  }
  set checked(v) {
    this._checked = Boolean(v);
  }
  get disabled() {
    return this._attrs.has("disabled");
  }
  set disabled(v) {
    if (v) this._attrs.set("disabled", "");
    else this._attrs.delete("disabled");
  }
  get hidden() {
    return this._attrs.has("hidden");
  }
  set hidden(v) {
    if (v) this._attrs.set("hidden", "");
    else this._attrs.delete("hidden");
  }
  get tabIndex() {
    const raw = this._attrs.get("tabindex");
    return raw !== undefined ? Number(raw) : -1;
  }
  set tabIndex(v) {
    this.setAttribute("tabindex", String(v));
  }
  getAttribute(name) {
    const val = this._attrs.get(name.toLowerCase());
    return val === undefined ? null : val;
  }
  setAttribute(name, value) {
    const lower = name.toLowerCase();
    this._attrs.set(lower, String(value));
    if (lower === "value") this._value = String(value);
  }
  removeAttribute(name) {
    this._attrs.delete(name.toLowerCase());
  }
  hasAttribute(name) {
    return this._attrs.has(name.toLowerCase());
  }
  focus() {
    if (this.ownerDocument) this.ownerDocument.activeElement = this;
  }
  blur() {
    if (this.ownerDocument?.activeElement === this) this.ownerDocument.activeElement = null;
  }
  click() {
    if (this.disabled) return;
    this.dispatchEvent(new MockEvent("click", { bubbles: true, cancelable: true }));
  }
  querySelectorAll(selector) {
    const parts = selector.trim().split(/\s+/).filter(Boolean);
    const matchSingle = (el, token) => {
      if (token.startsWith("#")) return el.id === token.slice(1);
      const attrMatch = token.match(/^\[([^\]=]+)(?:="([^"]*)")?\]$/);
      if (attrMatch) {
        const [, attr, expected] = attrMatch;
        if (!el.hasAttribute(attr)) return false;
        return expected === undefined ? true : el.getAttribute(attr) === expected;
      }
      if (token.startsWith(".")) {
        const cls = token.slice(1);
        return el.className.split(/\s+/).includes(cls);
      }
      return el.tagName.toLowerCase() === token.toLowerCase();
    };
    const findDirect = (root, token) => {
      const found = [];
      const walk = (node) => {
        for (const child of node.childNodes) {
          if (child instanceof MockElement) {
            if (matchSingle(child, token)) found.push(child);
            walk(child);
          }
        }
      };
      walk(root);
      return found;
    };
    let current = [this];
    for (const part of parts) {
      const next = [];
      const seen = new Set();
      for (const root of current) {
        for (const hit of findDirect(root, part)) {
          if (!seen.has(hit)) {
            seen.add(hit);
            next.push(hit);
          }
        }
      }
      current = next;
    }
    return current;
  }
  querySelector(selector) {
    return this.querySelectorAll(selector)[0] ?? null;
  }
}

class MockDocument extends MockNode {
  constructor() {
    super(9, "#document", null);
    this.ownerDocument = this;
    this.defaultView = null;
    this.activeElement = null;
    this.oninput = null;
    this.onchange = null;
    this.oncompositionstart = null;
    this.oncompositionend = null;
    this.documentElement = new MockElement("html", this);
    this.head = new MockElement("head", this);
    this.body = new MockElement("body", this);
    this.documentElement.appendChild(this.head);
    this.documentElement.appendChild(this.body);
    this.appendChild(this.documentElement);
    this.activeElement = this.body;
  }
  createDocumentFragment() {
    return new MockNode(11, "#document-fragment", this);
  }
  createElement(tag) {
    return new MockElement(tag, this);
  }
  createElementNS(_ns, tag) {
    return new MockElement(tag, this);
  }
  createTextNode(text) {
    return new MockText(text, this);
  }
  createComment(text) {
    return new MockComment(text, this);
  }
  getElementById(id) {
    return this.documentElement.querySelector(`#${id}`);
  }
  querySelector(selector) {
    return this.documentElement.querySelector(selector);
  }
  querySelectorAll(selector) {
    return this.documentElement.querySelectorAll(selector);
  }
}

class MockHTMLIFrameElement extends MockElement {}
class MockSVGElement extends MockElement {}

function installDomEnv(t, { search = "" } = {}) {
  const prev = {
    window: globalThis.window,
    document: globalThis.document,
    Node: globalThis.Node,
    Element: globalThis.Element,
    HTMLElement: globalThis.HTMLElement,
    HTMLIFrameElement: globalThis.HTMLIFrameElement,
    SVGElement: globalThis.SVGElement,
    HTMLInputElement: globalThis.HTMLInputElement,
    HTMLTextAreaElement: globalThis.HTMLTextAreaElement,
    HTMLSelectElement: globalThis.HTMLSelectElement,
    HTMLButtonElement: globalThis.HTMLButtonElement,
    Event: globalThis.Event,
    navigator: Object.getOwnPropertyDescriptor(globalThis, "navigator"),
  };

  const doc = new MockDocument();
  const winListeners = new Map();
  const win = {
    document: doc,
    location: { search, href: `chrome-extension://ext/popup.html${search}` },
    Node: MockNode,
    Element: MockElement,
    HTMLElement: MockElement,
    HTMLIFrameElement: MockHTMLIFrameElement,
    SVGElement: MockSVGElement,
    Event: MockEvent,
    HTMLInputElement: MockElement,
    HTMLTextAreaElement: MockElement,
    HTMLSelectElement: MockElement,
    HTMLButtonElement: MockElement,
    navigator: { userAgent: "TroveNodeDomHarness/1.0" },
    addEventListener(type, fn) {
      const list = winListeners.get(type) ?? [];
      list.push(fn);
      winListeners.set(type, list);
    },
    removeEventListener(type, fn) {
      const list = winListeners.get(type) ?? [];
      const idx = list.indexOf(fn);
      if (idx >= 0) list.splice(idx, 1);
    },
    emit(type, ev = {}) {
      for (const fn of [...(winListeners.get(type) ?? [])]) fn(ev);
    },
  };
  win.window = win;
  doc.defaultView = win;

  globalThis.window = win;
  globalThis.document = doc;
  globalThis.Node = MockNode;
  globalThis.Element = MockElement;
  globalThis.HTMLElement = MockElement;
  globalThis.HTMLIFrameElement = MockHTMLIFrameElement;
  globalThis.SVGElement = MockSVGElement;
  globalThis.HTMLInputElement = MockElement;
  globalThis.HTMLTextAreaElement = MockElement;
  globalThis.HTMLSelectElement = MockElement;
  globalThis.HTMLButtonElement = MockElement;
  globalThis.Event = MockEvent;

  t.after(() => {
    globalThis.window = prev.window;
    globalThis.document = prev.document;
    globalThis.Node = prev.Node;
    globalThis.Element = prev.Element;
    globalThis.HTMLElement = prev.HTMLElement;
    globalThis.HTMLIFrameElement = prev.HTMLIFrameElement;
    globalThis.SVGElement = prev.SVGElement;
    globalThis.HTMLInputElement = prev.HTMLInputElement;
    globalThis.HTMLTextAreaElement = prev.HTMLTextAreaElement;
    globalThis.HTMLSelectElement = prev.HTMLSelectElement;
    globalThis.HTMLButtonElement = prev.HTMLButtonElement;
    globalThis.Event = prev.Event;
    if (prev.navigator) Object.defineProperty(globalThis, "navigator", prev.navigator);
  });

  return { doc, win };
}

function clickElement(flushSync, el) {
  assert.ok(el, "expected element to click");
  flushSync(() => {
    el.click();
  });
}

function setInputValue(flushSync, input, nextValue) {
  assert.ok(input, "expected input element");
  flushSync(() => {
    const desc = Object.getOwnPropertyDescriptor(MockElement.prototype, "value");
    if (desc?.set) desc.set.call(input, nextValue);
    else input.value = nextValue;
    input.dispatchEvent(new MockEvent("input", { bubbles: true, cancelable: true }));
  });
}

function pressKey(flushSync, el, key, init = {}) {
  assert.ok(el, "expected element for keydown");
  flushSync(() => {
    el.dispatchEvent(new MockEvent("keydown", { bubbles: true, cancelable: true, key, ...init }));
  });
}

function flushMicrotasks() {
  return new Promise((resolve) => setTimeout(resolve, 15));
}

// ---------------------------------------------------------------------------
// Realistic Service Worker + Native Messaging test harness supporting full SW
// restart while preserving ONLY `chrome.storage.local`.
// ---------------------------------------------------------------------------

let swSeq = 0;

function createEventBus() {
  const listeners = [];
  return {
    addListener(fn) {
      listeners.push(fn);
    },
    removeListener(fn) {
      const idx = listeners.indexOf(fn);
      if (idx >= 0) listeners.splice(idx, 1);
    },
    emit(...args) {
      for (const fn of [...listeners]) fn(...args);
    },
    get count() {
      return listeners.length;
    },
  };
}

async function bootServiceWorkerInstance(t, { localStore, sessionStore, onNativeFrame, onStorageSet = null }) {
  const prevChrome = globalThis.chrome;
  const extId = "b".repeat(32);
  const onInstalled = createEventBus();
  const onStartup = createEventBus();
  const onAlarm = createEventBus();
  const onMessage = createEventBus();
  const onConnect = createEventBus();
  const uiBroadcastListeners = createEventBus();
  const connectedSwPorts = new Set();

  const nativePorts = [];
  const postedToNative = [];
  let helloResolvers = Promise.withResolvers();

  function createNativePort() {
    const portOnMessage = createEventBus();
    const portOnDisconnect = createEventBus();
    const port = {
      onMessage: portOnMessage,
      onDisconnect: portOnDisconnect,
      disconnected: false,
      postMessage(frame) {
        postedToNative.push(structuredClone(frame));
        if (frame.type === "hello") {
          helloResolvers.resolve(port);
        }
        if (onNativeFrame) {
          onNativeFrame(frame, port);
        }
      },
      disconnect() {
        this.disconnected = true;
      },
    };
    nativePorts.push(port);
    return port;
  }

  const chromeMock = {
    runtime: {
      id: extId,
      getManifest: () => ({ manifest_version: 3, name: "Trove", version: "0.6.22" }),
      getURL: (p) => `chrome-extension://${extId}/${p}`,
      reload: () => {},
      connectNative: () => createNativePort(),
      onInstalled,
      onStartup,
      onMessage,
      onConnect,
      onMessageExternal: createEventBus(),
      sendMessage: (msg) => {
        uiBroadcastListeners.emit(msg);
        return Promise.resolve();
      },
    },
    management: {
      getSelf: async () => ({ id: extId, installType: "development" }),
    },
    storage: {
      local: {
        setAccessLevel: async () => {},
        get: async (key) => {
          if (key == null) return structuredClone(localStore);
          return Object.hasOwn(localStore, key) ? { [key]: structuredClone(localStore[key]) } : {};
        },
        set: async (obj) => {
          if (onStorageSet) {
            await onStorageSet(obj);
          }
          Object.assign(localStore, structuredClone(obj));
        },
      },
      session: sessionArea(sessionStore),
    },
    alarms: {
      create: async () => {},
      onAlarm,
    },
    action: {
      setBadgeText: async () => {},
      setBadgeBackgroundColor: async () => {},
    },
  };

  globalThis.chrome = chromeMock;
  t.after(() => {
    globalThis.chrome = prevChrome;
    resetSiteAdapters();
  });

  await import(`../background.js?sw-resync=${++swSeq}`);
  const initialPort = await helloResolvers.promise;

  // Build the UI-side chrome API wired directly into this Service Worker instance.
  function createUiApi({ senderUrl = `chrome-extension://${extId}/popup.html?view=sidepanel` } = {}) {
    const uiMessageBus = createEventBus();
    uiBroadcastListeners.addListener((msg) => uiMessageBus.emit(msg));

    return {
      storage: chromeMock.storage,
      runtime: {
        id: extId,
        onMessage: uiMessageBus,
        sendMessage(message) {
          return new Promise((resolve) => {
            let responded = false;
            const sender = { id: extId, url: senderUrl };
            const isAsync = onMessage.emit
              ? (() => {
                let anyAsync = false;
                // Dispatch synchronously to SW onMessage listeners.
                const rawListeners = [];
                // Call directly through captured listener bus
                return anyAsync;
              })()
              : false;
            void isAsync;
            onMessage.emit(message, sender, (reply) => {
              if (!responded) {
                responded = true;
                resolve(reply);
              }
            });
            setTimeout(() => {
              if (!responded) resolve(undefined);
            }, 500);
          });
        },
        connect({ name }) {
          const uiOnMessage = createEventBus();
          const uiOnDisconnect = createEventBus();
          const swOnMessage = createEventBus();
          const swOnDisconnect = createEventBus();
          const swPort = {
            name,
            sender: { id: extId, url: senderUrl },
            onMessage: swOnMessage,
            onDisconnect: swOnDisconnect,
            postMessage(frame) {
              uiOnMessage.emit(structuredClone(frame));
            },
            disconnect() {
              connectedSwPorts.delete(swPort);
              uiOnDisconnect.emit();
            },
          };
          const uiPort = {
            name,
            onMessage: uiOnMessage,
            onDisconnect: uiOnDisconnect,
            postMessage(frame) {
              swOnMessage.emit(structuredClone(frame));
            },
            disconnect() {
              connectedSwPorts.delete(swPort);
              swOnDisconnect.emit();
            },
          };
          connectedSwPorts.add(swPort);
          onConnect.emit(swPort);
          return uiPort;
        },
      },
    };
  }

  return {
    extId,
    chromeMock,
    nativePorts,
    postedToNative,
    onMessage,
    onConnect,
    onAlarm,
    initialPort,
    createUiApi,
    disconnectAllUiPorts() {
      for (const swPort of [...connectedSwPorts]) {
        swPort.disconnect();
      }
    },
    async triggerReconnectAlarm() {
      helloResolvers = Promise.withResolvers();
      onAlarm.emit({ name: "trove-native-reconnect" });
      return helloResolvers.promise;
    },
  };
}

const WIRE_JOB_STATES = new Set([
  "unknown",
  "pending",
  "running",
  "completed",
  "failed",
  "cancelled",
  "paused",
]);
const WIRE_TOTAL_KINDS = new Set(["unknown", "exact", "estimated"]);
const WIRE_ETA_KINDS = new Set([
  "exact",
  "estimated",
  "unknown",
  "estimating",
  "stalled",
  "paused",
  "queued",
  "backoff",
  "disconnected",
  "reused",
  "done",
]);
const WIRE_WATERMARK_KEYS = new Set([
  "attempt",
  "generation",
  "sequence",
  "stage_instance",
  "observation_id",
]);
const WIRE_STAGE_METER_KEYS = new Set([
  "phase",
  "unit",
  "stage_instance",
  "completed",
  "total",
  "total_kind",
  "percent",
  "rate_per_sec",
  "eta_seconds",
  "eta_kind",
  "eta_basis",
  "waiting_reason",
  "bytes_retried",
]);
const WIRE_TARGET_KEYS = new Set([
  "target_key",
  "name",
  "media_kind",
  "directory",
  "phase",
  "stage_instance",
  "unit",
  "completed",
  "total",
  "total_kind",
  "percent",
  "rate_per_sec",
  "eta_seconds",
  "eta_kind",
  "eta_basis",
  "status",
  "waiting_reason",
  "bytes_retried",
  "sealed",
  "projected",
  "excluded",
  "observation_stale",
  "failure_label",
  "watermark",
  "stage_meters",
]);
const WIRE_PROGRESS_KEYS = new Set([
  "attempt",
  "sequence",
  "targets_final",
  "estimated",
  "source_bytes",
  "source_total",
  "source_estimated",
  "error_id",
  "generation",
  "stage_instance",
  "observation_id",
  "watermark",
  "total_kind",
  "exact_percent",
  "display_percent",
  "rate_per_sec",
  "eta_seconds",
  "eta_kind",
  "eta_basis",
  "waiting_reason",
  "bytes_retried",
  "observation_stale",
  "targets_known",
  "targets_done",
  "last_sample_at_ms",
  "stage_meters",
]);
const WIRE_JOB_STATUS_KEYS = new Set([
  "command_id",
  "node_id",
  "provider",
  "title",
  "origin",
  "state",
  "phase",
  "percent",
  "bytes_done",
  "bytes_total",
  "speed_bps",
  "eta_seconds",
  "eta_kind",
  "items_done",
  "items_total",
  "error_code",
  "can_retry",
  "can_cancel",
  "can_pause",
  "can_resume",
  "replaced_by_command_id",
  "replaces_command_id",
  "local_date_type_path",
  "updated_at_ms",
  "progress",
  "targets",
  "has_more_targets",
  "next_target_cursor",
]);
const WIRE_STATE_SNAPSHOT_KEYS = new Set([
  "host_connected",
  "nodes",
  "preferences",
  "jobs",
]);

function assertOnlyAllowedKeys(obj, allowedKeys, label) {
  assert.ok(obj && typeof obj === "object" && !Array.isArray(obj), `${label} must be an object`);
  for (const key of Object.keys(obj)) {
    assert.ok(
      allowedKeys.has(key),
      `${label} contains unknown wire field "${key}" rejected by Rust #[serde(deny_unknown_fields)]`,
    );
  }
}

/**
 * Strictly validate a serialized `BridgeJobStatus` object against
 * `browser-helper/receiver/src/native/bridge.rs` (`#[serde(deny_unknown_fields)]`).
 */
function assertExactBridgeJobStatusWire(job) {
  assertOnlyAllowedKeys(job, WIRE_JOB_STATUS_KEYS, "BridgeJobStatus");
  assert.equal(typeof job.command_id, "string");
  assert.equal(typeof job.node_id, "string");
  assert.equal(typeof job.provider, "string");
  assert.equal(typeof job.title, "string");
  assert.ok(WIRE_JOB_STATES.has(job.state), `Invalid BridgeJobState: ${job.state}`);
  assert.equal(typeof job.phase, "string");
  assert.equal(typeof job.bytes_done, "number");
  assert.equal(typeof job.items_done, "number");
  assert.equal(typeof job.items_total, "number");
  assert.equal(typeof job.can_retry, "boolean");
  assert.equal(typeof job.can_cancel, "boolean");
  assert.equal(typeof job.can_pause, "boolean");
  assert.equal(typeof job.can_resume, "boolean");
  assert.equal(typeof job.updated_at_ms, "number");
  if (job.eta_kind !== undefined) {
    assert.ok(WIRE_ETA_KINDS.has(job.eta_kind), `Invalid BridgeJobStatus.eta_kind: ${job.eta_kind}`);
  }

  const p = job.progress;
  assertOnlyAllowedKeys(p, WIRE_PROGRESS_KEYS, "BridgeProgress");
  assert.equal(typeof p.targets_final, "boolean");
  assert.equal(typeof p.estimated, "boolean");
  assert.equal(typeof p.source_estimated, "boolean");
  if (p.total_kind !== undefined) {
    assert.ok(WIRE_TOTAL_KINDS.has(p.total_kind), `Invalid BridgeProgress.total_kind: ${p.total_kind}`);
  }
  if (p.eta_kind !== undefined) {
    assert.ok(WIRE_ETA_KINDS.has(p.eta_kind), `Invalid BridgeProgress.eta_kind: ${p.eta_kind}`);
  }
  if (p.watermark !== undefined) {
    assertOnlyAllowedKeys(p.watermark, WIRE_WATERMARK_KEYS, "BridgeProgress.watermark");
  }
  if (p.stage_meters !== undefined) {
    assert.ok(Array.isArray(p.stage_meters));
    for (const meter of p.stage_meters) {
      assertOnlyAllowedKeys(meter, WIRE_STAGE_METER_KEYS, "BridgeStageMeter");
      assert.ok(WIRE_TOTAL_KINDS.has(meter.total_kind), `Invalid BridgeStageMeter.total_kind: ${meter.total_kind}`);
      if (meter.eta_kind !== undefined) {
        assert.ok(WIRE_ETA_KINDS.has(meter.eta_kind), `Invalid BridgeStageMeter.eta_kind: ${meter.eta_kind}`);
      }
    }
  }
  if (job.targets !== undefined) {
    assert.ok(Array.isArray(job.targets));
    const seen = new Set();
    for (const target of job.targets) {
      assertOnlyAllowedKeys(target, WIRE_TARGET_KEYS, "BridgeJobTarget");
      assert.equal(seen.has(target.target_key), false, `Duplicate target_key: ${target.target_key}`);
      seen.add(target.target_key);
      assert.ok(WIRE_TOTAL_KINDS.has(target.total_kind), `Invalid BridgeJobTarget.total_kind: ${target.total_kind}`);
      assert.ok(WIRE_JOB_STATES.has(target.status), `Invalid BridgeJobTarget.status: ${target.status}`);
      if (target.eta_kind !== undefined) {
        assert.ok(WIRE_ETA_KINDS.has(target.eta_kind), `Invalid BridgeJobTarget.eta_kind: ${target.eta_kind}`);
      }
      if (target.watermark !== undefined) {
        assertOnlyAllowedKeys(target.watermark, WIRE_WATERMARK_KEYS, "BridgeJobTarget.watermark");
      }
      if (target.stage_meters !== undefined) {
        for (const meter of target.stage_meters) {
          assertOnlyAllowedKeys(meter, WIRE_STAGE_METER_KEYS, "BridgeJobTarget.stage_meters[]");
        }
      }
    }
  }
}

function assertExactBridgeStateSnapshotWire(snapshot) {
  assertOnlyAllowedKeys(snapshot, WIRE_STATE_SNAPSHOT_KEYS, "BridgeStateSnapshot");
  assert.equal(typeof snapshot.host_connected, "boolean");
  assert.ok(Array.isArray(snapshot.nodes));
  assert.ok(snapshot.preferences && typeof snapshot.preferences === "object");
  assert.ok(Array.isArray(snapshot.jobs));
  for (const job of snapshot.jobs) {
    assertExactBridgeJobStatusWire(job);
  }
}

/**
 * Construct an EXACT serialized `BridgeJobStatus` matching `bridge.rs` (ZERO synthetic fields)
 * for D01: A 40%/4 MiB/s/15s, B 27%/8 MiB/s/20s, C queued 0/80 -> overall 25%, 12 MiB/s, 25s.
 */
function makeExactD01BridgeJob() {
  const MiB = 1024 * 1024;
  const job = {
    command_id: "job-d01",
    node_id: "nas-remote-1",
    provider: "trove.browser",
    title: "Album batch D01",
    state: "running",
    phase: "transfer",
    percent: 25,
    bytes_done: 100 * MiB,
    bytes_total: 400 * MiB,
    speed_bps: 12 * MiB,
    eta_seconds: 25,
    eta_kind: "exact",
    items_done: 0,
    items_total: 3,
    error_code: null,
    can_retry: false,
    can_cancel: true,
    can_pause: true,
    can_resume: false,
    local_date_type_path: null,
    updated_at_ms: 1_700_000_005_000,
    progress: {
      attempt: 1,
      sequence: 5,
      targets_final: true,
      estimated: false,
      source_bytes: 140 * MiB,
      source_total: 400 * MiB,
      source_estimated: false,
      error_id: null,
      generation: 1,
      stage_instance: 1,
      observation_id: "obs-d01-1",
      watermark: {
        attempt: 1,
        generation: 1,
        sequence: 5,
        stage_instance: 1,
        observation_id: "obs-d01-1",
      },
      total_kind: "exact",
      exact_percent: 25.0,
      display_percent: 25,
      rate_per_sec: 12 * MiB,
      eta_seconds: 25,
      eta_kind: "exact",
      eta_basis: "overall",
      waiting_reason: "none",
      bytes_retried: 10 * MiB,
      targets_known: 3,
      targets_done: 0,
      last_sample_at_ms: 1_700_000_005_000,
      stage_meters: [
        {
          phase: "source_download",
          unit: "bytes",
          stage_instance: 0,
          completed: 140 * MiB,
          total: 400 * MiB,
          total_kind: "exact",
          percent: 35.0,
          rate_per_sec: 15 * MiB,
          eta_seconds: 18,
          eta_kind: "exact",
          eta_basis: "source_download",
          waiting_reason: "none",
          bytes_retried: 0,
        },
        {
          phase: "transfer",
          unit: "bytes",
          stage_instance: 1,
          completed: 100 * MiB,
          total: 400 * MiB,
          total_kind: "exact",
          percent: 25.0,
          rate_per_sec: 12 * MiB,
          eta_seconds: 25,
          eta_kind: "exact",
          eta_basis: "transfer",
          waiting_reason: "none",
          bytes_retried: 10 * MiB,
        },
      ],
    },
    targets: [
      {
        target_key: "target-a",
        name: "File A.jpg",
        media_kind: "image",
        phase: "transfer",
        stage_instance: 10,
        unit: "bytes",
        completed: 40 * MiB,
        total: 100 * MiB,
        total_kind: "exact",
        percent: 40.0,
        rate_per_sec: 4 * MiB,
        eta_seconds: 15,
        eta_kind: "exact",
        eta_basis: "target",
        status: "running",
        waiting_reason: "none",
        bytes_retried: 10 * MiB,
        watermark: {
          attempt: 1,
          generation: 1,
          sequence: 5,
          stage_instance: 10,
          observation_id: "obs-d01-1",
        },
      },
      {
        target_key: "target-b",
        name: "Video B.mp4",
        media_kind: "video",
        phase: "transfer",
        stage_instance: 20,
        unit: "bytes",
        completed: 60 * MiB,
        total: 220 * MiB,
        total_kind: "estimated",
        percent: 27.0,
        rate_per_sec: 8 * MiB,
        eta_seconds: 20,
        eta_kind: "estimated",
        eta_basis: "target",
        status: "running",
        waiting_reason: "none",
        bytes_retried: 0,
        watermark: {
          attempt: 1,
          generation: 1,
          sequence: 5,
          stage_instance: 20,
          observation_id: "obs-d01-1",
        },
      },
      {
        target_key: "target-c",
        name: "File C.png",
        media_kind: "image",
        phase: "queued",
        stage_instance: 0,
        unit: "bytes",
        completed: 0,
        total: 80 * MiB,
        total_kind: "exact",
        percent: 0.0,
        eta_kind: "queued",
        eta_basis: "queued",
        status: "pending",
        waiting_reason: "queued",
        bytes_retried: 0,
      },
    ],
  };
  assertExactBridgeJobStatusWire(job);
  return job;
}

/**
 * Pure serialized `BridgeStateSnapshot` strictly complying with `bridge.rs`
 * (NO synthetic `connection`, `library`, or `batch_summary` injections).
 */
function makeExactNativeD01BridgeSnapshot({ disconnected = false, jobs = [makeExactD01BridgeJob()] } = {}) {
  const snapshot = {
    host_connected: !disconnected,
    nodes: [
      {
        node_id: "nas-remote-1",
        label: "Home NAS",
        kind: "remote",
        online: !disconnected,
        has_scheduler: true,
        route_modes: ["direct"],
        default_route_mode: "direct",
        plugins: [],
        ready_accounts: [],
      },
    ],
    preferences: { capture_target_node_id: "nas-remote-1", subscription_target_node_id: null },
    jobs,
  };
  assertExactBridgeStateSnapshotWire(snapshot);
  return snapshot;
}

function makeD01BridgeState({ disconnected = false, extendedCapabilities = true } = {}) {
  const exactSnapshot = makeExactNativeD01BridgeSnapshot({ disconnected });
  return {
    ...exactSnapshot,
    workspace_id: "ws-main",
    connection: {
      node_id: "nas-remote-1",
      workspace_id: "ws-main",
      phase: disconnected ? "offline" : "connected",
      capabilities: {
        local_library: true,
        local_management: true,
        remote_media: true,
        remote_management: true,
        search_ready: true,
        ...(extendedCapabilities
          ? {
            library_panel: true,
            command_receipts: true,
            job_results: true,
          }
          : {}),
      },
    },
    jobs: [
      {
        ...exactSnapshot.jobs[0],
        batch_summary: {
          run_command_id: "job-d01",
          coverage: "complete",
          status: "ready",
          processed_count: 4,
          added_projected_files: 4,
          updated_projected_files: 0,
          unchanged_count: 0,
          confirmed_skip_count: 0,
          skipped_count: 0,
          failed_count: 0,
          quarantined_count: 0,
          directory_count: 0,
          total_targets: 4,
          imported_file_total: 4,
          imported_work_total: 2,
          has_authoritative_summary: true,
          imported_file_ids: ["file-1", "file-2", "file-3", "file-4"],
          imported_work_ids: ["work-1", "work-2"],
          missing_mapping_targets: [],
          unowned_file_ids: [],
          sync_lag_file_ids: [],
          has_more: false,
        },
      },
    ],
    library: {
      read_only: false,
      search_readiness: "ready",
      works: [
        {
          row_id: "row-work-1",
          work_id: "work-1",
          title: "Alpine Sunrise",
          source_provider: "trove.browser",
          media_count: 3,
          rating100: null,
          expected_version: [{ peer_id: "18446744073709551615", counter: 1 }],
        },
        {
          row_id: "row-work-2",
          work_id: "work-2",
          title: "Harbor Mist",
          source_provider: "trove.browser",
          media_count: 2,
          rating100: 79,
          expected_version: [{ peer_id: "18446744073709551615", counter: 4 }],
        },
        {
          row_id: "row-work-zero",
          work_id: "work-zero",
          title: "Historical Zero Work",
          source_provider: "trove.browser",
          media_count: 1,
          rating100: 0,
          expected_version: [{ peer_id: "42", counter: 2 }],
        },
        {
          row_id: "row-work-four",
          work_id: "work-four",
          title: "Four Star Cinema",
          source_provider: "trove.browser",
          media_count: 1,
          rating100: 80,
          expected_version: [{ peer_id: "42", counter: 5 }],
        },
        {
          row_id: "row-multi",
          file_id: "file-shared-9",
          title: "Shared Artwork File",
          source_provider: "trove.browser",
          media_count: 1,
          candidates: [
            {
              work_id: "work-cand-a",
              work_title: "Work Candidate A",
              artifact_id: "art-a",
              binding_id: "bind-a",
              rating100: 60,
              expected_version: [{ peer_id: "99", counter: 3 }],
            },
            {
              work_id: "work-cand-b",
              work_title: "Work Candidate B",
              artifact_id: "art-b",
              binding_id: "bind-b",
              rating100: null,
              expected_version: [{ peer_id: "99", counter: 7 }],
            },
          ],
        },
        {
          row_id: "row-orphan",
          file_id: "file-orphan-1",
          title: "Orphan Preview File",
          source_provider: "trove.browser",
          media_count: 1,
          orphan_file: true,
        },
        {
          row_id: "row-locked",
          work_id: "work-locked",
          title: "Locked Rating Work",
          source_provider: "trove.browser",
          media_count: 1,
          rating100: 100,
          locked_fields: ["rating100"],
        },
      ],
    },
  };
}

test("version frontier rejects mixed peer formats without dropping a peer", () => {
  const valid = [{ peer_id: "18446744073709551615", counter: 1 }, { peer_id: "0", counter: 2 }];
  assert.deepEqual(normalizeVersionFrontier(valid), valid);
  for (const peer_id of [42, 42n, null, "", "+1", "-1", "01", "1.0", "18446744073709551616"]) {
    assert.throws(() => normalizeVersionFrontier([...valid, { peer_id, counter: 3 }]), RangeError);
  }
});

// ===========================================================================
// 1. ZERO WASM & MV3 CSP Static Verification
// ===========================================================================

test("extension runtime & shared bundle contain ZERO WASM/WebAssembly/eval references and preserve popup.html contracts", async () => {
  const extRoot = new URL("../", import.meta.url);
  const entries = await readdir(extRoot, { withFileTypes: true });
  const forbidden = [
    ["Web", "Assembly"].join(""),
    [".wa", "sm"].join(""),
    ["trove_", "ffi"].join(""),
    ["initMedia", "Bindings"].join(""),
    ["@trove/media-", "ui"].join(""),
  ];
  const cspAndHostForbidden = [
    ["ev", "al("].join(""),
    ["new Func", "tion"].join(""),
    ["from \"elec", "tron\""].join(""),
    ["from 'elec", "tron'"].join(""),
    ["require(\"elec", "tron\")"].join(""),
    ["require('elec", "tron')"].join(""),
    ["from \"no", "de:"].join(""),
    ["from 'no", "de:"].join(""),
    ["require(\"no", "de:"].join(""),
    ["require('no", "de:"].join(""),
  ];

  let checkedFiles = 0;
  for (const entry of entries) {
    if (!entry.isFile()) continue;
    if (!/\.(?:js|tsx|html|css|json)$/i.test(entry.name)) continue;
    const content = await readFile(new URL(entry.name, extRoot), "utf8");
    checkedFiles += 1;
    for (const token of forbidden) {
      assert.equal(
        content.includes(token),
        false,
        `Runtime file ${entry.name} MUST NOT contain "${token}"`,
      );
    }
    if (entry.name === "shared-panels-bundle.js" || entry.name === "panel-bridge.js" || entry.name === "panel-app.tsx") {
      for (const token of cspAndHostForbidden) {
        assert.equal(
          content.includes(token),
          false,
          `MV3 CSP & host hygiene: ${entry.name} MUST NOT contain "${token}"`,
        );
      }
      if (entry.name === "shared-panels-bundle.js") {
        assert.doesNotMatch(
          content,
          /\bwasm\b/i,
          `MV3 zero-WASM hygiene: ${entry.name} MUST NOT contain word-boundary wasm references`,
        );
      }
    }
  }
  assert.ok(checkedFiles >= 10);

  for (const cssFile of ["shared-panels.css", "popup.css"]) {
    const css = await readFile(new URL(cssFile, extRoot), "utf8");
    assert.doesNotMatch(
      css,
      /^@(?:import\s+"tailwindcss"|source\s+")/m,
      `${cssFile} must not contain unprocessed Tailwind directives`,
    );
    for (const token of [
      "tailwindcss v4.",
      "@layer theme",
      "@layer utilities",
      ".trove-batch-summary",
      ".trove-batch-counts",
      ".trove-vlist",
      ".trove-vgrid",
      ".trove-dropdown-menu",
      ":has(.trove-dropdown-menu)",
      ":last-child:not(:first-child)",
    ]) {
      assert.ok(css.includes(token), `${cssFile} must include compiled Tailwind/panel token ${token}`);
    }
    assert.match(
      css,
      /\.trove-vlist-item:has\(\.trove-dropdown-menu\)[\s\S]*?z-index:\s*50[\s\S]*?contain:\s*style[\s\S]*?overflow:\s*visible/,
      `${cssFile} must elevate active VirtualizedList row stacking context above subsequent rows`,
    );
  }

  const popupHtml = await readFile(new URL("../popup.html", import.meta.url), "utf8");
  assert.doesNotMatch(popupHtml, /<script(?![^>]*\bsrc=)[^>]*>/i, "popup.html must have zero inline scripts");
  for (const requiredId of [
    "ui-route-badge",
    "ui-capture-node",
    "ui-pin-sidepanel",
    "shared-popup-connection-root",
    "tab-btn-capture",
    "tab-btn-tasks",
    "tab-btn-library",
    "tab-btn-nodes",
    "panel-capture",
    "panel-tasks",
    "panel-library",
    "panel-nodes",
    "shared-jobs-activity-root",
    "shared-rating-workspace-root",
    "tasks-list",
    "tasks-badge",
    "mini-job-bar",
  ]) {
    assert.ok(popupHtml.includes(`id="${requiredId}"`), `popup.html must preserve #${requiredId}`);
  }
  assert.ok(popupHtml.includes('src="shared-panels-bundle.js"'));
});

// ===========================================================================
// 2. Pure Projection Invariants: D01, D03, D04, D05, D06 & ZERO JS Rate/ETA
// ===========================================================================

test("panel-bridge faithfully relays Rust rates/ETAs (never computes in JS), enforces D01/D03/D05/D06, and separates File vs Work counts", () => {
  const MiB = 1024 * 1024;
  // 1) ZERO JS ETA computation when Rust omits eta_seconds even if completed/total/rate are present.
  const noEtaJob = projectBridgeJobToJobRowState({
    command_id: "job-no-eta",
    node_id: "local",
    title: "No ETA supplied",
    state: "running",
    phase: "transfer",
    bytes_done: 50 * MiB,
    bytes_total: 100 * MiB,
    speed_bps: 10 * MiB,
    percent: 100, // Non-terminal 100% must clamp to 99%!
    progress: { attempt: 1, sequence: 1, total_kind: "exact", eta_seconds: null },
  });
  assert.equal(noEtaJob.progress.eta_seconds, null, "JS must NEVER compute ETA when Rust omits it");
  assert.equal(noEtaJob.progress.rate_per_sec, 10 * MiB, "Rust-supplied rate is relayed faithfully");
  assert.equal(noEtaJob.progress.display_percent, 99, "Non-terminal whole job never displays 100%");

  // 2) Unknown total leaves percent null while still relaying rate.
  const unknownTotalJob = projectBridgeJobToJobRowState({
    command_id: "job-unknown-total",
    node_id: "local",
    title: "Streaming ingest",
    state: "running",
    phase: "source_download",
    bytes_done: 12 * MiB,
    bytes_total: null,
    speed_bps: 2 * MiB,
    progress: { attempt: 1, sequence: 2, total_kind: "unknown" },
  });
  assert.equal(unknownTotalJob.progress.total_kind, "unknown");
  assert.equal(unknownTotalJob.progress.display_percent, null);
  assert.equal(unknownTotalJob.progress.rate_per_sec, 2 * MiB);

  // 3) D05 watermark anti-regression: stale older sequence MUST NOT overwrite newer progress.
  const newer = projectBridgeJobToJobRowState({
    command_id: "job-wm",
    node_id: "local",
    title: "Ordered job",
    state: "running",
    phase: "transfer",
    bytes_done: 50 * MiB,
    bytes_total: 100 * MiB,
    percent: 50,
    progress: { attempt: 2, sequence: 10, bytes_retried: 10 * MiB },
  });
  const olderLate = projectBridgeJobToJobRowState(
    {
      command_id: "job-wm",
      node_id: "local",
      title: "Ordered job",
      state: "running",
      phase: "transfer",
      bytes_done: 30 * MiB,
      bytes_total: 100 * MiB,
      percent: 30,
      progress: { attempt: 2, sequence: 4 },
    },
    { previousRow: newer },
  );
  assert.equal(olderLate, newer, "Older sequence frame must be discarded");
  assert.equal(olderLate.progress.completed, 50 * MiB);
  assert.equal(olderLate.progress.bytes_retried, 10 * MiB);

  // 4) D06: 124 processed, 119 skipped, 5 failed => 0 imported Files, 0 imported Works, status "empty".
  const d06Zero = projectBatchSummaryToViewThisBatch({
    run_command_id: "cmd-d06-zero",
    coverage: "complete",
    processed_count: 124,
    added_projected_files: 0,
    updated_projected_files: 0,
    skipped_count: 119,
    failed_count: 5,
    imported_file_ids: [],
    imported_work_ids: [],
  });
  assert.equal(d06Zero.status, "empty");
  assert.equal(d06Zero.imported_file_total, 0);
  assert.equal(d06Zero.imported_work_total, 0);

  // 5) D06: 4 distinct files across 2 distinct works remain strictly separate counts.
  const d06Multi = projectBatchSummaryToViewThisBatch({
    run_command_id: "cmd-d06-multi",
    coverage: "complete",
    processed_count: 5,
    added_projected_files: 4,
    unchanged_count: 1,
    imported_file_ids: ["f1", "f2", "f3", "f4", "f1"],
    imported_work_ids: ["w1", "w2", "w1"],
  });
  assert.equal(d06Multi.status, "ready");
  assert.equal(d06Multi.imported_file_total, 4);
  assert.equal(d06Multi.imported_work_total, 2);

  // 6) markBridgeStateJobsStale immediately clears ETA & rate on active jobs while preserving terminal jobs.
  const staleState = markBridgeStateJobsStale({
    host_connected: true,
    jobs: [
      ...makeD01BridgeState().jobs,
      { command_id: "job-done", node_id: "nas-remote-1", state: "completed", phase: "done", percent: 100, bytes_done: 1000 },
    ],
  });
  assert.equal(staleState.host_connected, false);
  assert.equal(staleState.jobs[0].observation_stale, true);
  assert.equal(staleState.jobs[0].waiting_reason, "disconnected");
  assert.equal(staleState.jobs[0].eta_seconds, null);
  assert.equal(staleState.jobs[0].progress.eta_seconds, null);
  assert.equal(staleState.jobs[0].targets[0].observation_stale, true);
  assert.equal(staleState.jobs[0].targets[0].eta_seconds, null);
  assert.equal(staleState.jobs[1].state, "completed");
  assert.equal(staleState.jobs[1].observation_stale, undefined);
});

// ===========================================================================
// 3. Popup & SidePanel Shared React UI + Native Disconnect Stale & Resync
// ===========================================================================

test("Popup renders shared ProgressRow/JobsActivityPanel/StatusBadge via StoreAdapter, marks stale immediately on disconnect, and recovers on reconnect resync", async (t) => {
  const { doc, win } = installDomEnv(t, { search: "" });
  const { flushSync, mountExtensionSharedPanels } = await loadSharedPanelsBundle();
  const connRoot = doc.createElement("div");
  connRoot.id = "shared-popup-connection-root";
  const jobsRoot = doc.createElement("div");
  jobsRoot.id = "shared-jobs-activity-root";
  doc.body.appendChild(connRoot);
  doc.body.appendChild(jobsRoot);

  const localStore = { nativeBrowserId: "01941234-5678-7abc-8def-0123456789aa" };
  const sessionStore = {};
  let currentBridgeState = makeD01BridgeState();
  let getBridgeStateCalls = 0;

  const sw = await bootServiceWorkerInstance(t, {
    localStore,
    sessionStore,
    onNativeFrame(frame, port) {
      if (frame.type === "bridge_request" && frame.action?.kind === "get_bridge_state") {
        getBridgeStateCalls += 1;
        port.onMessage.emit({
          version: 1,
          type: "bridge_response",
          request_id: frame.request_id,
          result: { type: "bridge_state", state: structuredClone(currentBridgeState) },
        });
      }
    },
  });

  // Push initial authoritative state from native host.
  sw.initialPort.onMessage.emit({
    version: 1,
    type: "bridge_state",
    state: structuredClone(currentBridgeState),
  });

  const uiApi = sw.createUiApi({ senderUrl: `chrome-extension://${sw.extId}/popup.html` });
  let mounted;
  flushSync(() => {
    mounted = mountExtensionSharedPanels({ doc, win, api: uiApi, isSidePanel: false, syncInitial: false });
  });
  try {
    await mounted.bridge.resync({ reconnect: false });
    await flushMicrotasks();

  // StoreAdapter referential stability check.
  const snap1 = mounted.bridge.stores.activity.getSnapshot();
  const snap2 = mounted.bridge.stores.activity.getSnapshot();
  assert.equal(Object.is(snap1, snap2), true, "StoreAdapter.getSnapshot must keep identical reference when unchanged");

  // Verify StatusBadge + D01 two-level ProgressRow rendering!
  const connBadge = connRoot.querySelector('[role="status"]');
  assert.ok(connBadge, "Popup renders shared StatusBadge");
  assert.equal(connBadge.getAttribute("data-status"), "Connected");

  const progressRow = jobsRoot.querySelector('[data-testid="progress-row"]');
  assert.ok(progressRow, "Popup renders shared ProgressRow via JobsActivityPanel");
  assert.equal(progressRow.getAttribute("data-stale"), "false");
  assert.equal(progressRow.querySelector('[data-testid="progress-percent"]').textContent, "25%");
  assert.equal(progressRow.querySelector('[data-testid="progress-rate"]').textContent, "12.0 MiB/s");
  assert.equal(progressRow.querySelector('[data-testid="progress-eta"]').textContent, "ETA ~25s");
  assert.equal(progressRow.querySelector('[data-testid="progress-retried"]').textContent, "Retried 10.0 MiB");

  // Expand two-level JobTarget rows (D01 / D02).
  clickElement(flushSync, progressRow.querySelector('[data-testid="progress-expand-toggle"]'));
  const targetRows = jobsRoot.querySelectorAll('[data-testid="progress-target-row"]');
  assert.equal(targetRows.length, 3, "Expanding job reveals all 3 JobTarget rows");
  assert.match(targetRows[0].textContent, /File A\.jpg.*40%.*4\.0 MiB\/s.*~15s/);
  assert.match(targetRows[1].textContent, /Video B\.mp4.*~27%.*8\.0 MiB\/s.*~20s/);
  assert.match(targetRows[2].textContent, /File C\.png.*queued/);

  // Open View This Batch and assert distinct File (4) vs Work (2) counts (D06).
  clickElement(flushSync, progressRow.querySelector('[data-testid="progress-action-view-batch"]'));
  assert.equal(jobsRoot.querySelector('[data-testid="batch-files-count"]').textContent, "Imported Files (distinct)4");
  assert.equal(jobsRoot.querySelector('[data-testid="batch-works-count"]').textContent, "Imported Works (distinct)2");

  // Simulate Native Messaging port disconnect -> MUST immediately mark stale & stop ETA countdown!
  const disconnectStart = performance.now();
  sw.initialPort.onDisconnect.emit();
  await flushMicrotasks();
  const disconnectElapsedMs = performance.now() - disconnectStart;
  assert.ok(disconnectElapsedMs < 1000, `Stale detection must complete within <= 1s (took ${disconnectElapsedMs}ms)`);

  const staleRow = jobsRoot.querySelector('[data-testid="progress-row"]');
  assert.equal(staleRow.getAttribute("data-stale"), "true");
  assert.equal(staleRow.querySelector('[data-testid="progress-status-badge"]').textContent, "Observation stale");
  assert.equal(staleRow.querySelector('[data-testid="progress-eta"]'), null, "ETA countdown MUST stop on disconnect");
  assert.equal(staleRow.querySelector('[data-testid="progress-rate"]'), null, "Rate MUST stop on disconnect");
  assert.ok(jobsRoot.querySelector('[data-testid="activity-disconnect-banner"]'));
  assert.ok(connRoot.querySelector('[data-testid="ext-stale-indicator"]'));

  // Target rows also become stale with ETA stopped.
  const staleTargets = jobsRoot.querySelectorAll('[data-testid="progress-target-row"]');
  assert.equal(staleTargets[0].getAttribute("data-stale"), "true");
  assert.equal(staleTargets[0].querySelector('[data-testid="target-eta"]'), null);

  // Reconnect native port & push fresh authoritative snapshot -> full resync clears stale state!
  const callsBeforeReconnect = getBridgeStateCalls;
  const reconnectedPort = await sw.triggerReconnectAlarm();
  currentBridgeState = makeD01BridgeState();
  currentBridgeState.jobs[0].eta_seconds = 20;
  currentBridgeState.jobs[0].progress.sequence = 6;
  currentBridgeState.jobs[0].progress.watermark.sequence = 6;
  currentBridgeState.jobs[0].progress.eta_seconds = 20;
  reconnectedPort.onMessage.emit({
    version: 1,
    type: "bridge_state",
    state: structuredClone(currentBridgeState),
  });
  await mounted.resync();
  await flushMicrotasks();

  assert.ok(getBridgeStateCalls > callsBeforeReconnect, "Reconnect resync must fetch full authoritative snapshot");
  const recoveredRow = jobsRoot.querySelector('[data-testid="progress-row"]');
  assert.equal(recoveredRow.getAttribute("data-stale"), "false");
  assert.equal(recoveredRow.querySelector('[data-testid="progress-eta"]').textContent, "ETA ~20s");
  assert.equal(connRoot.querySelector('[role="status"]').getAttribute("data-status"), "Connected");

  // Unmounting popup cleans all store listeners without cancelling any Rust job!
  const cancelCallsBeforeUnmount = sw.postedToNative.filter((m) => m.action?.job_action === "cancel").length;
  flushSync(() => {
    mounted.unmount();
  });
  assert.equal(mounted.bridge.stores.activity.listenerCount(), 0);
  assert.equal(mounted.bridge.stores.connection.listenerCount(), 0);
  const cancelCallsAfterUnmount = sw.postedToNative.filter((m) => m.action?.job_action === "cancel").length;
  assert.equal(cancelCallsAfterUnmount, cancelCallsBeforeUnmount, "Closing Popup MUST NEVER cancel host jobs");
  } finally {
    flushSync(() => {
      mounted?.unmount();
    });
  }
});

// ===========================================================================
// 4. Service Worker Restart + Persisted Pending Receipt Reconcile (F03 / P5)
// ===========================================================================

test("Service Worker restart reconciles persisted chrome.storage.local pending receipts by original command_id without duplicate writes", async (t) => {
  const localStore = { nativeBrowserId: "01941234-5678-7abc-8def-0123456789bb" };
  const sessionStore = {};
  const baseState = makeD01BridgeState();
  const dispatchedWrites = [];

  // Phase 1: Boot Service Worker #1 where native host drops connection mid-write (no response!).
  const sw1 = await bootServiceWorkerInstance(t, {
    localStore,
    sessionStore,
    onNativeFrame(frame, port) {
      if (frame.type === "bridge_request" && frame.action?.kind === "get_bridge_state") {
        port.onMessage.emit({
          version: 1,
          type: "bridge_response",
          request_id: frame.request_id,
          result: { type: "bridge_state", state: structuredClone(baseState) },
        });
      } else if (frame.type === "bridge_request" && frame.action?.kind === "set_work_rating") {
        dispatchedWrites.push(structuredClone(frame));
        // Deliberately do NOT reply — simulate native port crash / SW restart!
      }
    },
  });
  sw1.initialPort.onMessage.emit({ version: 1, type: "bridge_state", state: structuredClone(baseState) });

  const uiApi1 = sw1.createUiApi();
  const bridge1 = createExtensionPanelBridge({ api: uiApi1, isSidePanel: true });
  await bridge1.resync({ reconnect: false });

  // Dispatch TWO commands that lose their reply on disconnect:
  // - cmd-confirm-1 (for work-1) will be confirmed by host after SW restart.
  // - cmd-unconfirmed-2 (for work-2) will remain unconfirmed (UnknownAwaitingReconcile).
  const p1 = bridge1.rateWork("work-1", 4, null, { commandId: "cmd-confirm-1" });
  const p2 = bridge1.rateWork("work-2", 5, null, { commandId: "cmd-unconfirmed-2" });
  await flushMicrotasks();

  // Verify BOTH pending receipts were durably persisted to chrome.storage.local BEFORE reply!
  const persistedBeforeCrash = localStore[PENDING_UI_RECEIPTS_STORAGE_KEY];
  assert.ok(Array.isArray(persistedBeforeCrash), "Pending receipts must persist in chrome.storage.local");
  assert.deepEqual(
    persistedBeforeCrash.map((r) => r.command_id).sort(),
    ["cmd-confirm-1", "cmd-unconfirmed-2"],
  );
  assert.equal(dispatchedWrites.length, 2);

  // Disconnect native port on SW #1 -> commands transition to unknown_awaiting_reconcile.
  sw1.initialPort.onDisconnect.emit();
  const [res1, res2] = await Promise.all([p1, p2]);
  assert.equal(res1.uncertain, true);
  assert.equal(res2.uncertain, true);
  bridge1.destroy();

  // Phase 2: Simulate FULL Service Worker restart (fresh module instance, empty volatile memory,
  // sharing ONLY persisted `localStore`).
  const receiptQueries = [];
  const postRestartWrites = [];
  const sw2 = await bootServiceWorkerInstance(t, {
    localStore,
    sessionStore: {}, // Session storage wiped too — proving persistence is in chrome.storage.local!
    onNativeFrame(frame, port) {
      if (frame.type !== "bridge_request") return;
      if (frame.action?.kind === "set_work_rating" || frame.action?.kind === "clear_work_rating") {
        postRestartWrites.push(structuredClone(frame));
        return;
      }
      if (frame.action?.kind === "get_bridge_state") {
        port.onMessage.emit({
          version: 1,
          type: "bridge_response",
          request_id: frame.request_id,
          result: { type: "bridge_state", state: structuredClone(baseState) },
        });
        return;
      }
      if (frame.action?.kind === "get_command_receipt") {
        receiptQueries.push(structuredClone(frame.action));
        if (frame.action.command_id === "cmd-confirm-1") {
          port.onMessage.emit({
            version: 1,
            type: "bridge_response",
            request_id: frame.request_id,
            result: {
              type: "command_receipt",
              command_id: "cmd-confirm-1",
              status: "succeeded",
              receipt: {
                command_id: "cmd-confirm-1",
                confirmed_version: [{ peer_id: "18446744073709551615", counter: 2 }],
                new_rating100: 80,
                rating_cleared: false,
                undo_token: {
                  work_id: "work-1",
                  restore_rating100: null,
                  confirmed_version: [{ peer_id: "18446744073709551615", counter: 2 }],
                  original_command_id: "cmd-confirm-1",
                  retain_playback: true,
                },
              },
            },
          });
        } else {
          // Host has no confirmation for cmd-unconfirmed-2.
          port.onMessage.emit({
            version: 1,
            type: "bridge_response",
            request_id: frame.request_id,
            result: { type: "error", code: "not_found" },
          });
        }
      }
    },
  });

  // SidePanel reconnects to the restarted Service Worker and requests full resync!
  const uiApi2 = sw2.createUiApi();
  const bridge2 = createExtensionPanelBridge({ api: uiApi2, isSidePanel: true });
  await bridge2.resync({ reconnect: false });
  await flushMicrotasks();

  // CRITICAL F03 INVARIANTS:
  // 1) ZERO duplicate mutating commands dispatched on restart/resync!
  assert.equal(postRestartWrites.length, 0, "Restart resync MUST NEVER duplicate non-idempotent commands");
  // 2) Both original command_ids were queried read-only via get_command_receipt!
  assert.deepEqual(
    receiptQueries.map((q) => q.command_id).sort(),
    ["cmd-confirm-1", "cmd-unconfirmed-2"],
  );
  // 3) Confirmed receipt (cmd-confirm-1) was cleared from chrome.storage.local, while unconfirmed
  //    receipt (cmd-unconfirmed-2) remains durably marked `unknown_awaiting_reconcile`!
  const persistedAfterReconcile = localStore[PENDING_UI_RECEIPTS_STORAGE_KEY];
  assert.equal(persistedAfterReconcile.length, 1);
  assert.equal(persistedAfterReconcile[0].command_id, "cmd-unconfirmed-2");
  assert.equal(persistedAfterReconcile[0].status.status, "unknown_awaiting_reconcile");

  // 4) ActionCenterSnapshot reflects confirmed cmd-confirm-1 (with UndoToken & lossless u64 peer_id)
  //    and unconfirmed cmd-unconfirmed-2 awaiting verification!
  const actionSnap = bridge2.stores.actions.getSnapshot();
  assert.equal(actionSnap.commands["cmd-confirm-1"].status.status, "succeeded");
  assert.equal(actionSnap.commands["cmd-confirm-1"].status.receipt.new_rating100, 80);
  assert.equal(
    actionSnap.latest_undo.confirmed_version[0].peer_id,
    "18446744073709551615",
    "u64 peer_id must survive lossless persistence & reconcile",
  );
  assert.equal(actionSnap.commands["cmd-unconfirmed-2"].status.status, "unknown_awaiting_reconcile");
  assert.equal(actionSnap.unresolved_count, 1);

  // 5) Attempting to re-submit the exact same command_id is deduplicated with ZERO wire writes!
  const dup = await bridge2.rateWork("work-2", 5, null, { commandId: "cmd-unconfirmed-2" });
  assert.equal(dup.deduplicated, true);
  assert.equal(postRestartWrites.length, 0);

  bridge2.destroy();
});

// ===========================================================================
// 5. SidePanel Rating 1..=5, Clear (0), Undo, Multi-Work Disambiguation,
//    A06 Filters, Search, View This Batch, & Capability Gating
// ===========================================================================

test("SidePanel RatingWorkspacePanel supports 1..=5 stars, Clear (0), Undo, A06 filters, multi-work disambiguation, batch view, and capability gating", async (t) => {
  const { doc, win } = installDomEnv(t, { search: "?view=sidepanel" });
  const { flushSync, mountExtensionSharedPanels } = await loadSharedPanelsBundle();
  const connRoot = doc.createElement("div");
  connRoot.id = "shared-popup-connection-root";
  const jobsRoot = doc.createElement("div");
  jobsRoot.id = "shared-jobs-activity-root";
  const sideRoot = doc.createElement("div");
  sideRoot.id = "shared-rating-workspace-root";
  doc.body.appendChild(connRoot);
  doc.body.appendChild(jobsRoot);
  doc.body.appendChild(sideRoot);

  const localStore = { nativeBrowserId: "01941234-5678-7abc-8def-0123456789cc" };
  const sessionStore = {};
  let serverState = makeD01BridgeState();
  const ratingCommands = [];
  let versionCounter = 10;

  const sw = await bootServiceWorkerInstance(t, {
    localStore,
    sessionStore,
    onNativeFrame(frame, port) {
      if (frame.type !== "bridge_request") return;
      if (frame.action?.kind === "get_bridge_state") {
        port.onMessage.emit({
          version: 1,
          type: "bridge_response",
          request_id: frame.request_id,
          result: { type: "bridge_state", state: structuredClone(serverState) },
        });
        return;
      }
      if (frame.action?.kind === "set_work_rating") {
        ratingCommands.push({ ...frame.action, request_id: frame.request_id });
        versionCounter += 1;
        const confirmedVersion = [{ peer_id: "18446744073709551615", counter: versionCounter }];
        port.onMessage.emit({
          version: 1,
          type: "bridge_response",
          request_id: frame.request_id,
          result: {
            type: "work_rating_updated",
            confirmed_version: confirmedVersion,
            new_rating100: frame.action.rating100,
            rating_cleared: false,
          },
        });
        return;
      }
      if (frame.action?.kind === "clear_work_rating") {
        ratingCommands.push({ ...frame.action, request_id: frame.request_id });
        versionCounter += 1;
        const confirmedVersion = [{ peer_id: "18446744073709551615", counter: versionCounter }];
        port.onMessage.emit({
          version: 1,
          type: "bridge_response",
          request_id: frame.request_id,
          result: {
            type: "work_rating_updated",
            confirmed_version: confirmedVersion,
            new_rating100: null,
            rating_cleared: true,
          },
        });
      }
    },
  });

  sw.initialPort.onMessage.emit({ version: 1, type: "bridge_state", state: structuredClone(serverState) });
  const uiApi = sw.createUiApi({ senderUrl: `chrome-extension://${sw.extId}/popup.html?view=sidepanel` });

  let mounted;
  flushSync(() => {
    mounted = mountExtensionSharedPanels({ doc, win, api: uiApi, isSidePanel: true, syncInitial: false });
  });
  try {
    await mounted.bridge.resync({ reconnect: false });
    await flushMicrotasks();

  // SidePanel renders compact RatingWorkspacePanel!
  const workspace = sideRoot.querySelector('[data-testid="rating-workspace-panel"]');
  assert.ok(workspace, "SidePanel renders shared RatingWorkspacePanel");
  assert.equal(workspace.getAttribute("data-compact"), "true");

  // 1) A06 Rating filters:
  //    - `unrated` excludes historical 0 (`work-zero`) and includes `work-1`
  //    - `min_4_stars` excludes 79 (`work-2`) and includes 80 (`work-four`)
  clickElement(flushSync, sideRoot.querySelector('[data-rating-filter="unrated"]'));
  let visibleRowIds = sideRoot.querySelectorAll('[data-row-id]').map((el) => el.getAttribute("data-row-id"));
  assert.ok(visibleRowIds.includes("row-work-1"));
  assert.equal(visibleRowIds.includes("row-work-zero"), false, "Historical 0 is rated, NEVER unrated (A06)");

  clickElement(flushSync, sideRoot.querySelector('[data-rating-filter="min_4_stars"]'));
  visibleRowIds = sideRoot.querySelectorAll('[data-row-id]').map((el) => el.getAttribute("data-row-id"));
  assert.ok(visibleRowIds.includes("row-work-four"), "80 enters 4★+");
  assert.equal(visibleRowIds.includes("row-work-2"), false, "79 MUST NOT enter 4★+ (A06)");

  clickElement(flushSync, sideRoot.querySelector('[data-rating-filter="all"]'));

  // 2) Rate work-1 across 1..=5 stars (20, 40, 60, 80, 100), verify Undo toast restores previous rating
  //    with NEW command_id & lossless confirmed_version!
  clickElement(flushSync, sideRoot.querySelector('[data-row-id="row-work-1"]'));
  for (const [star, expectedScore] of [[1, 20], [2, 40], [3, 60], [4, 80]]) {
    const starBtn = sideRoot.querySelector(`[data-testid="inspector-panel"] [data-star="${star}"]`);
    clickElement(flushSync, starBtn);
    await flushMicrotasks();
    const lastCmd = ratingCommands.at(-1);
    assert.equal(lastCmd.kind, "set_work_rating");
    assert.equal(lastCmd.work_id, "work-1");
    assert.equal(lastCmd.rating100, expectedScore);
  }
  assert.equal(
    sideRoot.querySelector('[data-testid="inspector-panel"] [data-testid="rating-label"]').textContent,
    "4 stars",
  );

  // Click Undo button in ActionBarPanel (restores previous 3 stars = 60)!
  const undoBtn = sideRoot.querySelector('[data-testid="rating-undo-button"]');
  assert.ok(undoBtn, "Undo toast appears after rating");
  const prevCommandId = ratingCommands.at(-1).command_id;
  clickElement(flushSync, undoBtn);
  await flushMicrotasks();

  const undoCmd = ratingCommands.at(-1);
  assert.equal(undoCmd.kind, "set_work_rating", "Undoing 4★ after 3★ restores exact previous 60");
  assert.equal(undoCmd.rating100, 60);
  assert.notEqual(undoCmd.command_id, prevCommandId, "Undo uses a NEW command_id");
  assert.equal(undoCmd.expected_version[0].peer_id, "18446744073709551615");
  assert.equal(
    sideRoot.querySelector('[data-testid="inspector-panel"] [data-testid="rating-label"]').textContent,
    "3 stars",
  );

  // Clear work-1 explicitly -> rating deleted (Unrated), then Undo restores 3 stars (60).
  clickElement(flushSync, sideRoot.querySelector('[data-testid="inspector-panel"] [data-rating-clear="true"]'));
  await flushMicrotasks();
  assert.equal(ratingCommands.at(-1).kind, "clear_work_rating");
  assert.equal(
    sideRoot.querySelector('[data-testid="inspector-panel"] [data-testid="rating-label"]').textContent,
    "Unrated",
  );

  // 3) Rate work-2 (historical 79) -> Clear (0) -> Undo restores exact 79!
  clickElement(flushSync, sideRoot.querySelector('[data-row-id="row-work-2"]'));
  assert.equal(
    sideRoot.querySelector('[data-testid="inspector-panel"] [data-testid="rating-label"]').textContent,
    "79/100 (historical)",
  );
  clickElement(flushSync, sideRoot.querySelector('[data-testid="inspector-panel"] [data-rating-clear="true"]'));
  await flushMicrotasks();
  assert.equal(ratingCommands.at(-1).kind, "clear_work_rating");
  assert.equal(ratingCommands.at(-1).work_id, "work-2");
  assert.equal(
    sideRoot.querySelector('[data-testid="inspector-panel"] [data-testid="rating-label"]').textContent,
    "Unrated",
  );

  clickElement(flushSync, sideRoot.querySelector('[data-testid="rating-undo-button"]'));
  await flushMicrotasks();
  assert.equal(ratingCommands.at(-1).kind, "set_work_rating");
  assert.equal(ratingCommands.at(-1).rating100, 79, "Undo restores exact historical 79");
  assert.equal(
    sideRoot.querySelector('[data-testid="inspector-panel"] [data-testid="rating-label"]').textContent,
    "79/100 (historical)",
  );

  // 4) Multi-work disambiguation (`row-multi`): disabled until candidate Work is chosen!
  clickElement(flushSync, sideRoot.querySelector('[data-row-id="row-multi"]'));
  assert.ok(sideRoot.querySelector('[data-testid="inspector-disambiguation-picker"]'));
  assert.equal(
    sideRoot.querySelector('[data-testid="inspector-panel"] [data-star="5"]').disabled,
    true,
    "Ambiguous multi-work file disables rating until disambiguated",
  );
  assert.match(
    sideRoot.querySelector('[data-testid="inspector-panel"] [data-testid="rating-disabled-reason"]').textContent,
    /Select a specific Work/,
  );

  // Pick Work Candidate B -> rating becomes enabled and targets ONLY work-cand-b!
  clickElement(flushSync, sideRoot.querySelector('[data-candidate-work="work-cand-b"]'));
  const candStar5 = sideRoot.querySelector('[data-testid="inspector-panel"] [data-star="5"]');
  assert.equal(candStar5.disabled, false);
  clickElement(flushSync, candStar5);
  await flushMicrotasks();
  assert.equal(ratingCommands.at(-1).work_id, "work-cand-b");
  assert.equal(ratingCommands.at(-1).rating100, 100);

  // 5) Orphan file & Locked field disabled semantics!
  clickElement(flushSync, sideRoot.querySelector('[data-row-id="row-orphan"]'));
  assert.ok(sideRoot.querySelector('[data-testid="inspector-orphan-indicator"]'));
  assert.equal(sideRoot.querySelector('[data-testid="inspector-panel"] [data-star="1"]').disabled, true);

  clickElement(flushSync, sideRoot.querySelector('[data-row-id="row-locked"]'));
  assert.ok(sideRoot.querySelector('[data-testid="rating-locked-badge"]'));
  assert.equal(sideRoot.querySelector('[data-testid="inspector-panel"] [data-star="3"]').disabled, true);

  // 6) Search & Esc restore!
  clickElement(flushSync, sideRoot.querySelector('[data-testid="view-search-trigger"]'));
  const searchInput = sideRoot.querySelector('[data-testid="view-search-input"]');
  assert.ok(searchInput);
  setInputValue(flushSync, searchInput, "Alpine");
  pressKey(flushSync, searchInput, "Enter");
  await flushMicrotasks();
  assert.deepEqual(
    sideRoot.querySelectorAll('[data-row-id]').map((el) => el.getAttribute("data-row-id")),
    ["row-work-1"],
  );
  pressKey(flushSync, searchInput, "Escape");
  assert.ok(sideRoot.querySelectorAll('[data-row-id]').length >= 5, "Esc exits search and restores all rows");

  // 7) View This Batch -> Open 2 imported Works narrows SidePanel strictly to work-1 & work-2!
  clickElement(flushSync, sideRoot.querySelector('[data-testid="progress-action-view-batch"]'));
  clickElement(flushSync, sideRoot.querySelector('[data-testid="batch-open-works-button"]'));
  assert.ok(sideRoot.querySelector('[data-testid="ext-batch-filter-banner"]'));
  assert.deepEqual(
    sideRoot.querySelectorAll('[data-row-id]').map((el) => el.getAttribute("data-row-id")),
    ["row-work-1", "row-work-2"],
  );
  clickElement(flushSync, sideRoot.querySelector('[data-testid="ext-batch-filter-clear"]'));

  // 8) Capability gating: unauthorized & read-only & disconnected disable writes with explicit reasons!
  serverState = makeD01BridgeState();
  serverState.library.read_only = true;
  sw.initialPort.onMessage.emit({ version: 1, type: "bridge_state", state: structuredClone(serverState) });
  await flushMicrotasks();
  clickElement(flushSync, sideRoot.querySelector('[data-row-id="row-work-1"]'));
  assert.equal(sideRoot.querySelector('[data-testid="inspector-panel"] [data-star="3"]').disabled, true);
  assert.match(
    sideRoot.querySelector('[data-testid="workspace-readonly-reason"]').textContent,
    /Read-only/i,
  );
  const blockedReadOnly = await mounted.bridge.rateWork("work-1", 3);
  assert.equal(blockedReadOnly.ok, false);
  assert.equal(blockedReadOnly.error, "capability_disabled");

  // Unauthorized host state -> permission_denied empty state + write blocked.
  serverState = makeD01BridgeState();
  serverState.connection.phase = "unauthorized";
  sw.initialPort.onMessage.emit({ version: 1, type: "bridge_state", state: structuredClone(serverState) });
  await flushMicrotasks();
  const blockedUnauth = await mounted.bridge.rateWork("work-1", 2);
  assert.equal(blockedUnauth.ok, false);
  assert.match(blockedUnauth.reason, /Unauthorized/i);

  // Disconnected -> disabled reason mentions disconnected & job controls disabled!
  sw.initialPort.onDisconnect.emit();
  await flushMicrotasks();
  assert.ok(sideRoot.querySelector('[data-testid="ext-sidepanel-reconnect-banner"]'));
  const pauseBtn = sideRoot.querySelector('[data-testid="progress-action-pause"]');
  assert.equal(pauseBtn.disabled, true);
  assert.match(pauseBtn.getAttribute("data-disabled-reason"), /Disconnected/i);
  } finally {
    flushSync(() => {
      mounted?.unmount();
    });
  }
});

// ===========================================================================
// 6. Security Gate on `trove-panel-sync` Port and `panel_*` Messages
// ===========================================================================

test("background rejects content scripts and foreign origins on trove-panel-sync ports and panel_* messages", async (t) => {
  const localStore = { nativeBrowserId: "01941234-5678-7abc-8def-0123456789dd" };
  const sw = await bootServiceWorkerInstance(t, { localStore, sessionStore: {} });

  // 1) Content script cannot connect trove-panel-sync port.
  let contentDisconnected = false;
  sw.onConnect.emit({
    name: PANEL_SYNC_PORT_NAME,
    sender: { id: sw.extId, tab: { id: 12, url: "https://untrusted.example/page" }, frameId: 0 },
    onMessage: createEventBus(),
    onDisconnect: createEventBus(),
    postMessage() {
      assert.fail("Untrusted port must never receive panel snapshots");
    },
    disconnect() {
      contentDisconnected = true;
    },
  });
  assert.equal(contentDisconnected, true, "Content script port MUST be disconnected immediately");

  // 2) Content script cannot send panel_resync or panel_command.
  for (const msg of [
    { type: "panel_resync" },
    {
      type: "panel_command",
      command_id: "cmd-evil",
      action_key: "work.rate",
      target_entity_id: "work-1",
      native_action: { kind: "set_work_rating", work_id: "work-1", rating100: 100 },
    },
  ]) {
    let answered = false;
    sw.onMessage.emit(
      msg,
      { id: sw.extId, tab: { id: 12, url: "https://untrusted.example/page" }, frameId: 0 },
      () => {
        answered = true;
      },
    );
    assert.equal(answered, false, `Content script MUST be blocked from ${msg.type}`);
  }
});

// ===========================================================================
// 7. D06 SyncLag / ResultsExpired Batch Notices & Job Control Reconcile
// ===========================================================================

test("JobsActivityPanel renders D06 SyncLag and ResultsExpired notices and reconciles job control receipts without duplicating job_action", async (t) => {
  const { doc, win } = installDomEnv(t, { search: "" });
  const { flushSync, mountExtensionSharedPanels } = await loadSharedPanelsBundle();

  const jobsRoot = doc.createElement("div");
  jobsRoot.id = "shared-jobs-activity-root";
  doc.body.appendChild(jobsRoot);

  const localStore = { nativeBrowserId: "01941234-5678-7abc-8def-0123456789ee" };
  const sessionStore = {};
  const state = makeD01BridgeState();
  state.jobs[0].batch_summary = {
    run_command_id: "job-d01",
    coverage: "complete",
    status: "sync_lag",
    processed_count: 3,
    added_projected_files: 3,
    imported_file_total: 3,
    imported_work_total: 1,
    has_authoritative_summary: true,
    imported_file_ids: ["f-a", "f-b", "f-c"],
    imported_work_ids: ["work-1"],
    sync_lag_file_ids: ["f-c"],
  };

  let jobActionsSent = 0;
  let getJobLookups = 0;
  const sw1 = await bootServiceWorkerInstance(t, {
    localStore,
    sessionStore,
    onNativeFrame(frame, port) {
      if (frame.type !== "bridge_request") return;
      if (frame.action?.kind === "get_bridge_state") {
        port.onMessage.emit({
          version: 1,
          type: "bridge_response",
          request_id: frame.request_id,
          result: { type: "bridge_state", state: structuredClone(state) },
        });
      } else if (frame.action?.kind === "job_action") {
        jobActionsSent += 1;
        // Drop reply to simulate disconnect mid-job-pause.
      }
    },
  });
  sw1.initialPort.onMessage.emit({ version: 1, type: "bridge_state", state: structuredClone(state) });

  let mounted;
  flushSync(() => {
    mounted = mountExtensionSharedPanels({
      doc,
      win,
      api: sw1.createUiApi({ senderUrl: `chrome-extension://${sw1.extId}/popup.html` }),
      isSidePanel: false,
      syncInitial: false,
    });
  });

  try {
    await mounted.bridge.resync({ reconnect: false });
    await flushMicrotasks();

    // Open View This Batch -> SyncLag banner renders with distinct File (3) vs Work (1) counts!
    clickElement(flushSync, jobsRoot.querySelector('[data-testid="progress-action-view-batch"]'));
    assert.ok(jobsRoot.querySelector('[data-testid="batch-sync-lag-notice"]'));
    assert.ok(jobsRoot.querySelector('[data-testid="batch-recheck-sync-button"]'));
    assert.equal(jobsRoot.querySelector('[data-testid="batch-files-count"]').textContent, "Imported Files (distinct)3");
    assert.equal(jobsRoot.querySelector('[data-testid="batch-works-count"]').textContent, "Imported Works (distinct)1");

    // Push ResultsExpired batch -> renders explicit ResultsExpired notice without guessing dates!
    const expiredState = structuredClone(state);
    expiredState.view_this_batch = {
      run_command_id: "job-old",
      coverage: "expired",
      status: "results_expired",
      processed_count: 0,
      imported_file_total: 0,
      imported_work_total: 0,
      imported_file_ids: [],
      imported_work_ids: [],
    };
    sw1.initialPort.onMessage.emit({ version: 1, type: "bridge_state", state: expiredState });
    await flushMicrotasks();
    assert.ok(jobsRoot.querySelector('[data-testid="batch-results-expired-notice"]'));

    // Trigger job pause -> disconnect before reply -> persisted in chrome.storage.local!
    clickElement(flushSync, jobsRoot.querySelector('[data-testid="progress-action-pause"]'));
    await flushMicrotasks();
    assert.equal(jobActionsSent, 1);
    assert.equal(localStore[PENDING_UI_RECEIPTS_STORAGE_KEY].length, 1);
    assert.equal(localStore[PENDING_UI_RECEIPTS_STORAGE_KEY][0].action_key, "job.pause");

    sw1.initialPort.onDisconnect.emit();
    await flushMicrotasks();
  } finally {
    flushSync(() => {
      mounted?.unmount();
    });
  }

  // Restart Service Worker -> read-only get_job confirms job is paused & clears receipt WITHOUT repeating job_action!
  const pausedState = makeD01BridgeState();
  pausedState.jobs[0].state = "paused";
  pausedState.jobs[0].phase = "paused";
  const sw2 = await bootServiceWorkerInstance(t, {
    localStore,
    sessionStore: {},
    onNativeFrame(frame, port) {
      if (frame.type !== "bridge_request") return;
      if (frame.action?.kind === "job_action") {
        jobActionsSent += 1;
      } else if (frame.action?.kind === "get_bridge_state") {
        port.onMessage.emit({
          version: 1,
          type: "bridge_response",
          request_id: frame.request_id,
          result: { type: "bridge_state", state: structuredClone(pausedState) },
        });
      } else if (frame.action?.kind === "get_job") {
        getJobLookups += 1;
        port.onMessage.emit({
          version: 1,
          type: "bridge_response",
          request_id: frame.request_id,
          result: { type: "job_updated", job: structuredClone(pausedState.jobs[0]) },
        });
      }
    },
  });

  const bridge2 = createExtensionPanelBridge({ api: sw2.createUiApi(), isSidePanel: false });
  await bridge2.resync({ reconnect: false });
  await flushMicrotasks();
  assert.equal(jobActionsSent, 1, "Reconcile MUST NEVER duplicate job_action");
  assert.equal(getJobLookups, 1, "Reconcile verifies job control via read-only get_job");
  assert.equal(localStore[PENDING_UI_RECEIPTS_STORAGE_KEY].length, 0, "Confirmed job pause cleared from chrome.storage.local");
  bridge2.destroy();
});

// ===========================================================================
// 8. Finding #1 (P0): Authoritative SW-only Journal, Prepared vs Dispatched,
//    No Silent Eviction at 64, and Fail-Closed Storage Persistence Errors
// ===========================================================================

test("P0 #1: panel never overwrites storage directly, cold worker distinguishes prepared vs dispatched, journal rejects #65 without evicting #1, and storage failure aborts native dispatch", async (t) => {
  // (a) Panel NEVER writes directly to chrome.storage.local; background.js is the sole writer.
  const localStore = { nativeBrowserId: "01941234-5678-7abc-8def-0123456789f1" };
  const baseState = makeD01BridgeState({ extendedCapabilities: true });
  let failStorageWrite = false;
  const swWriteLog = [];
  const nativeRatingFrames = [];

  const sw1 = await bootServiceWorkerInstance(t, {
    localStore,
    sessionStore: {},
    onStorageSet(obj) {
      swWriteLog.push(structuredClone(obj));
      if (failStorageWrite && Object.hasOwn(obj, PENDING_UI_RECEIPTS_STORAGE_KEY)) {
        throw new Error("QUOTA_BYTES quota exceeded");
      }
    },
    onNativeFrame(frame, port) {
      if (frame.type !== "bridge_request") return;
      if (frame.action?.kind === "get_bridge_state") {
        port.onMessage.emit({
          version: 1,
          type: "bridge_response",
          request_id: frame.request_id,
          result: { type: "bridge_state", state: structuredClone(baseState) },
        });
      } else if (frame.action?.kind === "set_work_rating") {
        nativeRatingFrames.push(structuredClone(frame));
        port.onMessage.emit({
          version: 1,
          type: "bridge_response",
          request_id: frame.request_id,
          result: {
            type: "work_rating_updated",
            confirmed_version: [{ peer_id: "18446744073709551615", counter: 12 }],
            new_rating100: frame.action.rating100,
            rating_cleared: false,
          },
        });
      }
    },
  });
  sw1.initialPort.onMessage.emit({ version: 1, type: "bridge_state", state: structuredClone(baseState) });

  let panelDirectStorageWrites = 0;
  const rawUiApi = sw1.createUiApi();
  const guardedUiApi = {
    ...rawUiApi,
    storage: {
      ...rawUiApi.storage,
      local: {
        ...rawUiApi.storage.local,
        set: async () => {
          panelDirectStorageWrites += 1;
          throw new Error("Panel must NEVER write directly to chrome.storage.local");
        },
      },
    },
  };

  const bridge1 = createExtensionPanelBridge({ api: guardedUiApi, isSidePanel: true });
  await bridge1.resync({ reconnect: false });

  const okRate = await bridge1.rateWork("work-1", 5, null, { commandId: "cmd-p01-ok" });
  assert.equal(okRate.ok, true);
  assert.equal(panelDirectStorageWrites, 0, "Panel MUST NEVER call chrome.storage.local.set directly");
  assert.equal(nativeRatingFrames.length, 1);

  // Verify background.js wrote "prepared" -> "dispatched" -> cleared in sequence!
  const journalWrites = swWriteLog.filter((w) => Object.hasOwn(w, PENDING_UI_RECEIPTS_STORAGE_KEY));
  assert.ok(
    journalWrites.some((w) => w[PENDING_UI_RECEIPTS_STORAGE_KEY].some((r) => r.command_id === "cmd-p01-ok" && r.status.status === "prepared")),
    "SW persists status: prepared BEFORE native dispatch",
  );
  assert.ok(
    journalWrites.some((w) => w[PENDING_UI_RECEIPTS_STORAGE_KEY].some((r) => r.command_id === "cmd-p01-ok" && r.status.status === "dispatched")),
    "SW transitions status: prepared -> dispatched after posting to Native Messaging",
  );

  // (d) Storage write failure MUST abort native dispatch and surface explicit error to panel!
  failStorageWrite = true;
  const nativeCountBeforeFail = nativeRatingFrames.length;
  const failedPersist = await bridge1.rateWork("work-2", 4, null, { commandId: "cmd-p01-storage-fail" });
  assert.equal(failedPersist.ok, false);
  assert.equal(failedPersist.error.code, "storage_write_failed");
  assert.equal(nativeRatingFrames.length, nativeCountBeforeFail, "Storage write failure MUST abort native dispatch");
  assert.equal(
    bridge1.stores.actions.getSnapshot().commands["cmd-p01-storage-fail"].status.status,
    "failed",
    "Panel surfaces storage persistence error in ActionCenterSnapshot",
  );
  failStorageWrite = false;
  bridge1.destroy();

  // (b) Cold worker start distinguishes "prepared" (never sent) from "dispatched" (sent, awaiting reconcile)!
  const coldLocalStore = {
    nativeBrowserId: "01941234-5678-7abc-8def-0123456789f2",
    [PENDING_UI_RECEIPTS_STORAGE_KEY]: [
      {
        command_id: "cmd-cold-prepared",
        category: "work_write",
        action_key: "work.rate",
        target_entity_id: "work-1",
        node_id: "nas-remote-1",
        frozen: { target_entity_id: "work-1", params: { kind: "stars", stars: 4, rating100: 80 } },
        idempotent_reconcilable: true,
        status: { status: "prepared" },
        submitted_at_ms: 1_700_000_001_000,
        updated_at_ms: 1_700_000_001_000,
      },
      {
        command_id: "cmd-cold-dispatched",
        category: "work_write",
        action_key: "work.rate",
        target_entity_id: "work-2",
        node_id: "nas-remote-1",
        frozen: { target_entity_id: "work-2", params: { kind: "stars", stars: 5, rating100: 100 } },
        idempotent_reconcilable: true,
        status: { status: "dispatched" },
        submitted_at_ms: 1_700_000_002_000,
        updated_at_ms: 1_700_000_002_000,
      },
    ],
  };
  const coldReceiptQueries = [];
  const coldWrites = [];

  const swCold = await bootServiceWorkerInstance(t, {
    localStore: coldLocalStore,
    sessionStore: {},
    onNativeFrame(frame, port) {
      if (frame.type !== "bridge_request") return;
      if (frame.action?.kind === "get_bridge_state") {
        port.onMessage.emit({
          version: 1,
          type: "bridge_response",
          request_id: frame.request_id,
          result: { type: "bridge_state", state: structuredClone(baseState) },
        });
      } else if (frame.action?.kind === "get_command_receipt") {
        coldReceiptQueries.push(frame.action.command_id);
        port.onMessage.emit({
          version: 1,
          type: "bridge_response",
          request_id: frame.request_id,
          result: { type: "error", code: "not_found" },
        });
      } else if (frame.action?.kind === "set_work_rating") {
        coldWrites.push(structuredClone(frame.action));
        port.onMessage.emit({
          version: 1,
          type: "bridge_response",
          request_id: frame.request_id,
          result: {
            type: "work_rating_updated",
            confirmed_version: [{ peer_id: "42", counter: 9 }],
            new_rating100: frame.action.rating100,
            rating_cleared: false,
          },
        });
      }
    },
  });
  const coldBridge = createExtensionPanelBridge({ api: swCold.createUiApi(), isSidePanel: true });
  await coldBridge.resync({ reconnect: false });
  await flushMicrotasks();

  // Only "dispatched" was queried via get_command_receipt; "prepared" was NEVER queried as sent!
  assert.deepEqual(coldReceiptQueries, ["cmd-cold-dispatched"]);
  const coldById = Object.fromEntries(
    coldLocalStore[PENDING_UI_RECEIPTS_STORAGE_KEY].map((r) => [r.command_id, r]),
  );
  assert.equal(coldById["cmd-cold-prepared"].status.status, "prepared", "Cold worker preserves prepared status (never sent)");
  assert.equal(
    coldById["cmd-cold-dispatched"].status.status,
    "unknown_awaiting_reconcile",
    "Cold worker promotes dispatched to unknown_awaiting_reconcile",
  );

  // Re-submitting the "dispatched" command MUST be deduplicated (0 native writes);
  // submitting the unsent "prepared" command MUST NOT be falsely deduplicated and MUST dispatch!
  const dupDispatched = await coldBridge.rateWork("work-2", 5, null, { commandId: "cmd-cold-dispatched" });
  assert.equal(dupDispatched.deduplicated, true);
  assert.equal(coldWrites.length, 0);

  const retryPrepared = await coldBridge.rateWork("work-1", 4, null, { commandId: "cmd-cold-prepared" });
  assert.equal(retryPrepared.ok, true, "Unsent prepared command MUST dispatch instead of false deduplication");
  assert.equal(retryPrepared.deduplicated, undefined);
  assert.equal(coldWrites.length, 1);
  assert.equal(coldWrites[0].command_id, "cmd-cold-prepared");
  coldBridge.destroy();

  // (c) Journal rejects entry #65 with `journal_full` instead of silently evicting unresolved entry #1!
  const fullEntries = Array.from({ length: MAX_PENDING_UI_RECEIPTS }, (_, i) => ({
    command_id: `cmd-unresolved-${i + 1}`,
    category: "work_write",
    action_key: "work.rate",
    target_entity_id: `work-pending-${i + 1}`,
    node_id: "nas-remote-1",
    frozen: { target_entity_id: `work-pending-${i + 1}`, params: {} },
    idempotent_reconcilable: true,
    status: { status: "unknown_awaiting_reconcile", reason: "transport_disconnected" },
    submitted_at_ms: 1_700_000_000_000 + i,
    updated_at_ms: 1_700_000_000_000 + i,
  }));
  const fullLocalStore = {
    nativeBrowserId: "01941234-5678-7abc-8def-0123456789f3",
    [PENDING_UI_RECEIPTS_STORAGE_KEY]: structuredClone(fullEntries),
  };

  // Direct unit check on PendingReceiptJournal too:
  const directJournal = new PendingReceiptJournal({
    async get(k) {
      return { [k]: structuredClone(fullLocalStore[k]) };
    },
    async set(obj) {
      Object.assign(fullLocalStore, structuredClone(obj));
    },
  });
  await directJournal.hydrate();
  assert.equal(directJournal.size, MAX_PENDING_UI_RECEIPTS);
  await assert.rejects(
    () =>
      directJournal.upsert({
        command_id: "cmd-65-direct",
        category: "work_write",
        action_key: "work.rate",
        target_entity_id: "work-65",
        status: { status: "prepared" },
      }),
    (err) => err.code === "journal_full",
  );
  assert.equal(directJournal.has("cmd-unresolved-1"), true, "Entry #1 MUST NEVER be evicted");
  assert.equal(directJournal.size, MAX_PENDING_UI_RECEIPTS);

  // End-to-end check through background.js + panel-bridge.js:
  let fullNativeWrites = 0;
  const swFull = await bootServiceWorkerInstance(t, {
    localStore: fullLocalStore,
    sessionStore: {},
    onNativeFrame(frame, port) {
      if (frame.type !== "bridge_request") return;
      if (frame.action?.kind === "get_bridge_state") {
        port.onMessage.emit({
          version: 1,
          type: "bridge_response",
          request_id: frame.request_id,
          result: { type: "bridge_state", state: structuredClone(baseState) },
        });
      } else if (frame.action?.kind === "get_command_receipt") {
        port.onMessage.emit({
          version: 1,
          type: "bridge_response",
          request_id: frame.request_id,
          result: { type: "error", code: "not_found" },
        });
      } else if (frame.action?.kind === "set_work_rating") {
        fullNativeWrites += 1;
      }
    },
  });
  const fullBridge = createExtensionPanelBridge({ api: swFull.createUiApi(), isSidePanel: true });
  await fullBridge.resync({ reconnect: false });

  const rejected65 = await fullBridge.rateWork("work-1", 3, null, { commandId: "cmd-entry-65" });
  assert.equal(rejected65.ok, false);
  assert.equal(rejected65.error.code, "journal_full");
  assert.equal(fullNativeWrites, 0, "Rejected entry #65 MUST NEVER reach Native Messaging");
  assert.equal(fullLocalStore[PENDING_UI_RECEIPTS_STORAGE_KEY].length, MAX_PENDING_UI_RECEIPTS);
  assert.equal(
    fullLocalStore[PENDING_UI_RECEIPTS_STORAGE_KEY].some((r) => r.command_id === "cmd-unresolved-1"),
    true,
    "Unresolved entry #1 remains intact in chrome.storage.local",
  );
  fullBridge.destroy();
});

// ===========================================================================
// 9. Finding #2 (P0): Complete Job Identity & Ambiguous Cancel Rejection
// ===========================================================================

test("P0 #2: cancel carries complete job identity (node_id, workspace_id, namespace, run_command_id), targets ONLY node-b, and rejects untargeted ambiguous cancel", async (t) => {
  const { doc, win } = installDomEnv(t, { search: "" });
  const { flushSync, mountExtensionSharedPanels } = await loadSharedPanelsBundle();
  const jobsRoot = doc.createElement("div");
  jobsRoot.id = "shared-jobs-activity-root";
  doc.body.appendChild(jobsRoot);

  const localStore = { nativeBrowserId: "01941234-5678-7abc-8def-0123456789f4" };
  const sharedRunId = "cmd-shared-42";
  const multiNodeState = {
    host_connected: true,
    workspace_id: "ws-multi",
    connection: {
      node_id: "node-a",
      workspace_id: "ws-multi",
      phase: "connected",
      capabilities: {
        local_library: true,
        local_management: true,
        remote_media: true,
        remote_management: true,
        search_ready: false,
      },
    },
    nodes: [
      { node_id: "node-a", label: "Node A", kind: "local", online: true, has_scheduler: false, route_modes: ["direct"], plugins: [], ready_accounts: [] },
      { node_id: "node-b", label: "Node B", kind: "remote", online: true, has_scheduler: true, route_modes: ["direct"], plugins: [], ready_accounts: [] },
    ],
    preferences: { capture_target_node_id: "node-a" },
    jobs: [
      {
        command_id: sharedRunId,
        node_id: "node-a",
        workspace_id: "ws-multi",
        namespace: "import",
        provider: "trove.browser",
        title: "Job on Node A",
        state: "running",
        phase: "transfer",
        percent: 30,
        bytes_done: 300,
        bytes_total: 1000,
        can_cancel: true,
        can_pause: false,
        can_resume: false,
        can_retry: false,
        progress: { attempt: 1, sequence: 3 },
      },
      {
        command_id: sharedRunId,
        node_id: "node-b",
        workspace_id: "ws-multi",
        namespace: "subscription",
        provider: "trove.browser",
        title: "Job on Node B",
        state: "running",
        phase: "transfer",
        percent: 60,
        bytes_done: 600,
        bytes_total: 1000,
        can_cancel: true,
        can_pause: false,
        can_resume: false,
        can_retry: false,
        progress: { attempt: 1, sequence: 6 },
      },
    ],
  };

  const cancelDispatches = [];
  const sw = await bootServiceWorkerInstance(t, {
    localStore,
    sessionStore: {},
    onNativeFrame(frame, port) {
      if (frame.type !== "bridge_request") return;
      if (frame.action?.kind === "get_bridge_state") {
        port.onMessage.emit({
          version: 1,
          type: "bridge_response",
          request_id: frame.request_id,
          result: { type: "bridge_state", state: structuredClone(multiNodeState) },
        });
      } else if (frame.action?.kind === "job_action") {
        cancelDispatches.push(structuredClone(frame));
        // Hold without reply first so we can inspect the persisted journal key too!
      }
    },
  });
  sw.initialPort.onMessage.emit({ version: 1, type: "bridge_state", state: structuredClone(multiNodeState) });

  const uiApi = sw.createUiApi({ senderUrl: `chrome-extension://${sw.extId}/popup.html` });
  let mounted;
  flushSync(() => {
    mounted = mountExtensionSharedPanels({ doc, win, api: uiApi, isSidePanel: false, syncInitial: false });
  });

  try {
    await mounted.bridge.resync({ reconnect: false });
    await flushMicrotasks();

    // Both nodes' rows render independently despite sharing run_command_id!
    const jobWrappers = jobsRoot.querySelectorAll('[data-testid="ext-job-item"]');
    assert.equal(jobWrappers.length, 2);
    const nodeBWrapper = jobWrappers.find((el) => el.getAttribute("data-node-id") === "node-b");
    assert.ok(nodeBWrapper, "node-b row must be rendered with explicit data-node-id");
    assert.equal(nodeBWrapper.getAttribute("data-namespace"), "subscription");

    // 1) Untargeted ambiguous cancel (omitting node_id) at bridge level MUST be rejected!
    const ambiguousPanelRes = await mounted.bridge.handleActivityIntent({
      kind: "cancel_job",
      run_command_id: sharedRunId,
    });
    assert.equal(ambiguousPanelRes.ok, false);
    assert.equal(ambiguousPanelRes.error.code, "ambiguous_job_target");
    assert.equal(cancelDispatches.length, 0, "Ambiguous untargeted cancel MUST NOT hit Native Messaging");

    // 2) Untargeted ambiguous cancel sent directly to background.js MUST ALSO be rejected!
    const ambiguousSwRes = await uiApi.runtime.sendMessage({
      type: "panel_command",
      command_id: "cmd-cancel-ambiguous-sw",
      category: "task_control",
      action_key: "job.cancel",
      target_entity_id: sharedRunId,
      native_action: {
        kind: "job_action",
        command_id: sharedRunId,
        job_action: "cancel",
      },
    });
    assert.equal(ambiguousSwRes.ok, false);
    assert.equal(ambiguousSwRes.error.code, "ambiguous_job_target");
    assert.equal(cancelDispatches.length, 0, "SW MUST reject untargeted ambiguous cancel");

    // 3) Click Cancel on node-b's UI row -> ONLY node-b receives cancel, and journal carries full identity!
    clickElement(flushSync, nodeBWrapper.querySelector('[data-testid="progress-action-cancel"]'));
    await flushMicrotasks();

    assert.equal(cancelDispatches.length, 1, "Exactly one cancel dispatched");
    assert.equal(cancelDispatches[0].action.node_id, "node-b", "ONLY node-b receives cancel");
    assert.equal(cancelDispatches[0].action.command_id, sharedRunId);
    assert.equal(cancelDispatches[0].action.job_action, "cancel");
    assert.deepEqual(
      Object.keys(cancelDispatches[0].action).sort(),
      ["command_id", "job_action", "kind", "node_id"],
      "Wire BridgeAction::JobAction stays strictly compliant with Rust deny_unknown_fields",
    );

    const persisted = localStore[PENDING_UI_RECEIPTS_STORAGE_KEY];
    assert.equal(persisted.length, 1);
    assert.equal(persisted[0].node_id, "node-b");
    assert.equal(persisted[0].workspace_id, "ws-multi");
    assert.equal(persisted[0].namespace, "subscription");
    assert.equal(persisted[0].run_command_id, sharedRunId);
    assert.equal(persisted[0].target_key, formatJobTargetKey("node-b", sharedRunId));

    // Confirm node-b cancel reply so node-b becomes cancelled while node-a remains running (and RPC timer clears).
    sw.initialPort.onMessage.emit({
      version: 1,
      type: "bridge_response",
      request_id: cancelDispatches[0].request_id,
      result: {
        type: "job_updated",
        job: {
          ...multiNodeState.jobs[1],
          state: "cancelled",
          phase: "cancelled",
          cancelled_by_command_id: cancelDispatches[0].request_id,
        },
      },
    });
    await flushMicrotasks();
    const afterJobs = mounted.bridge.stores.activity.getSnapshot().jobs;
    const nodeAJob = afterJobs.find((j) => j.node_id === "node-a" && j.run_command_id === sharedRunId);
    const nodeBJob = afterJobs.find((j) => j.node_id === "node-b" && j.run_command_id === sharedRunId);
    assert.equal(nodeAJob.progress.state, "running", "node-a job MUST stay running");
    assert.equal(nodeBJob.progress.state, "cancelled", "node-b job is cancelled");
  } finally {
    flushSync(() => {
      mounted?.unmount();
    });
  }
});

// ===========================================================================
// 10. Finding #3 (P1): Strict Native Capability Gating for Extended RPCs
// ===========================================================================

test("P1 #3: standard native bridge lacking library_panel/command_receipts/job_results disables controls and NEVER sends unsupported frames; advertising capabilities enables full flows", async (t) => {
  const { doc, win } = installDomEnv(t, { search: "?view=sidepanel" });
  const { flushSync, mountExtensionSharedPanels } = await loadSharedPanelsBundle();
  const connRoot = doc.createElement("div");
  connRoot.id = "shared-popup-connection-root";
  const jobsRoot = doc.createElement("div");
  jobsRoot.id = "shared-jobs-activity-root";
  const sideRoot = doc.createElement("div");
  sideRoot.id = "shared-rating-workspace-root";
  doc.body.appendChild(connRoot);
  doc.body.appendChild(jobsRoot);
  doc.body.appendChild(sideRoot);

  const UNSUPPORTED_KINDS = new Set([
    "query_library_works",
    "set_work_rating",
    "clear_work_rating",
    "get_command_receipt",
    "get_job_results",
    "recheck_batch_visibility",
  ]);

  // (a) Standard capture/live-jobs native bridge snapshot (NO extended capabilities advertised!)
  const standardState = makeD01BridgeState({ extendedCapabilities: false });
  // Seed a pre-existing pending work_write receipt to prove reconnect reconciliation ALSO
  // never emits `get_command_receipt` when `command_receipts` is not advertised!
  const localStore = {
    nativeBrowserId: "01941234-5678-7abc-8def-0123456789f5",
    [PENDING_UI_RECEIPTS_STORAGE_KEY]: [
      {
        command_id: "cmd-legacy-unreconciled",
        category: "work_write",
        action_key: "work.rate",
        target_entity_id: "work-1",
        node_id: "nas-remote-1",
        frozen: { target_entity_id: "work-1", params: {} },
        idempotent_reconcilable: true,
        status: { status: "dispatched" },
        submitted_at_ms: 1_700_000_000_000,
        updated_at_ms: 1_700_000_000_000,
      },
    ],
  };
  const unsupportedSent = [];

  const swStandard = await bootServiceWorkerInstance(t, {
    localStore,
    sessionStore: {},
    onNativeFrame(frame, port) {
      if (frame.type !== "bridge_request") return;
      if (UNSUPPORTED_KINDS.has(frame.action?.kind)) {
        unsupportedSent.push(frame.action.kind);
        return;
      }
      if (frame.action?.kind === "get_bridge_state") {
        port.onMessage.emit({
          version: 1,
          type: "bridge_response",
          request_id: frame.request_id,
          result: { type: "bridge_state", state: structuredClone(standardState) },
        });
      }
    },
  });
  swStandard.initialPort.onMessage.emit({ version: 1, type: "bridge_state", state: structuredClone(standardState) });

  const uiApi = swStandard.createUiApi({ senderUrl: `chrome-extension://${swStandard.extId}/popup.html?view=sidepanel` });
  let mounted;
  flushSync(() => {
    mounted = mountExtensionSharedPanels({ doc, win, api: uiApi, isSidePanel: true, syncInitial: false });
  });

  try {
    await mounted.bridge.resync({ reconnect: false });
    await flushMicrotasks();

    // SidePanel capability banner + disabled rating/filter/search/batch-results controls!
    const capBanner = sideRoot.querySelector('[data-testid="ext-library-capability-banner"]');
    assert.ok(capBanner, "SidePanel displays explicit library_panel capability banner");
    assert.match(capBanner.textContent, /library_panel/);

    const filterTab = sideRoot.querySelector('[data-rating-filter="unrated"]');
    assert.equal(filterTab.disabled, true, "Rating filter tabs disabled without library_panel");
    assert.equal(sideRoot.querySelector('[data-testid="view-search-trigger"]'), null, "Search trigger hidden without library_panel");

    clickElement(flushSync, sideRoot.querySelector('[data-row-id="row-work-1"]'));
    const starBtn = sideRoot.querySelector('[data-testid="inspector-panel"] [data-star="4"]');
    assert.equal(starBtn.disabled, true, "Rating stars disabled without library_panel");
    assert.match(
      sideRoot.querySelector('[data-testid="workspace-readonly-reason"]').textContent,
      /library_panel/,
    );

    const viewBatchBtn = sideRoot.querySelector('[data-testid="progress-action-view-batch"]');
    assert.equal(viewBatchBtn.disabled, true, "View batch button disabled without job_results");
    assert.match(viewBatchBtn.getAttribute("data-disabled-reason"), /job_results/);

    // Programmatic bridge attempts & direct SW IPC attempts MUST all fail closed BEFORE touching native port!
    const rateBlocked = await mounted.bridge.rateWork("work-1", 4);
    assert.equal(rateBlocked.ok, false);
    assert.equal(rateBlocked.error, "capability_disabled");

    const clearBlocked = await mounted.bridge.clearWorkRating("work-1");
    assert.equal(clearBlocked.ok, false);
    assert.equal(clearBlocked.error, "capability_disabled");

    const queryBlocked = await mounted.bridge.handleViewIntent({ kind: "submit_search" });
    assert.equal(queryBlocked.ok, false);
    assert.equal(queryBlocked.error, "capability_disabled");

    const batchBlocked = await mounted.bridge.handleActivityIntent({
      kind: "open_view_this_batch",
      node_id: "nas-remote-1",
      run_command_id: "job-d01",
    });
    assert.equal(batchBlocked.ok, false);
    assert.equal(batchBlocked.error, "capability_disabled");

    const directViewQuery = await uiApi.runtime.sendMessage({ type: "panel_view_query", query_text: "test" });
    assert.equal(directViewQuery.ok, false);
    assert.equal(directViewQuery.error.code, "unsupported");

    const directRateCmd = await uiApi.runtime.sendMessage({
      type: "panel_command",
      command_id: "cmd-blocked-direct",
      action_key: "work.rate",
      target_entity_id: "work-1",
      native_action: { kind: "set_work_rating", work_id: "work-1", rating100: 80 },
    });
    assert.equal(directRateCmd.ok, false);
    assert.equal(directRateCmd.error.code, "unsupported");

    for (const kind of ["get_job_results", "recheck_batch_visibility", "get_command_receipt"]) {
      const rpcRes = await uiApi.runtime.sendMessage({
        type: "bridge_rpc",
        action: { kind, node_id: "nas-remote-1", command_id: "job-d01", run_command_id: "job-d01" },
      });
      assert.equal(rpcRes.result.type, "error");
      assert.equal(rpcRes.result.code, "unsupported");
    }

    assert.deepEqual(
      unsupportedSent,
      [],
      "ZERO unsupported Native Messaging frames may ever be sent to standard native port",
    );

    // (b) When host advertises capabilities via hello_ack/snapshot, full flows work end-to-end!
    const extendedExecuted = [];
    swStandard.initialPort.onMessage.emit({
      version: 1,
      type: "hello_ack",
      capabilities: {
        library_panel: true,
        command_receipts: true,
        job_results: true,
      },
    });
    await flushMicrotasks();

    assert.equal(sideRoot.querySelector('[data-testid="ext-library-capability-banner"]'), null);
    assert.equal(sideRoot.querySelector('[data-rating-filter="unrated"]').disabled, false);
    assert.equal(sideRoot.querySelector('[data-testid="progress-action-view-batch"]').disabled, false);
    assert.equal(sideRoot.querySelector('[data-testid="inspector-panel"] [data-star="4"]').disabled, false);

    // Boot a dedicated full-capability SW proving get_job_results + recheck_batch_visibility + query_library_works execute end-to-end.
    const capState = makeD01BridgeState({ extendedCapabilities: true });
    delete capState.jobs[0].batch_summary; // Force RPC path for get_job_results!
    const swFullCap = await bootServiceWorkerInstance(t, {
      localStore: { nativeBrowserId: "01941234-5678-7abc-8def-0123456789f6" },
      sessionStore: {},
      onNativeFrame(frame, port) {
        if (frame.type !== "bridge_request") return;
        extendedExecuted.push(frame.action.kind);
        if (frame.action.kind === "get_bridge_state") {
          port.onMessage.emit({
            version: 1,
            type: "bridge_response",
            request_id: frame.request_id,
            result: { type: "bridge_state", state: structuredClone(capState) },
          });
        } else if (frame.action.kind === "query_library_works") {
          port.onMessage.emit({
            version: 1,
            type: "bridge_response",
            request_id: frame.request_id,
            result: { type: "library_works", library: structuredClone(capState.library) },
          });
        } else if (frame.action.kind === "get_job_results") {
          port.onMessage.emit({
            version: 1,
            type: "bridge_response",
            request_id: frame.request_id,
            result: {
              type: "job_results",
              batch_summary: {
                run_command_id: "job-d01",
                coverage: "complete",
                status: "sync_lag",
                processed_count: 2,
                added_projected_files: 2,
                imported_file_total: 2,
                imported_work_total: 1,
                imported_file_ids: ["f1", "f2"],
                imported_work_ids: ["work-1"],
                sync_lag_file_ids: ["f2"],
              },
            },
          });
        } else if (frame.action.kind === "recheck_batch_visibility") {
          port.onMessage.emit({
            version: 1,
            type: "bridge_response",
            request_id: frame.request_id,
            result: {
              type: "job_results",
              batch_summary: {
                run_command_id: "job-d01",
                coverage: "complete",
                status: "ready",
                processed_count: 2,
                added_projected_files: 2,
                imported_file_total: 2,
                imported_work_total: 1,
                imported_file_ids: ["f1", "f2"],
                imported_work_ids: ["work-1"],
                sync_lag_file_ids: [],
              },
            },
          });
        }
      },
    });
    const fullBridge = createExtensionPanelBridge({ api: swFullCap.createUiApi(), isSidePanel: true });
    await fullBridge.resync({ reconnect: false });
    await fullBridge.handleViewIntent({ kind: "enter_search" });
    await fullBridge.handleViewIntent({ kind: "update_search_text", text: "Alpine" });
    await fullBridge.handleViewIntent({ kind: "submit_search" });
    await fullBridge.handleActivityIntent({
      kind: "open_view_this_batch",
      node_id: "nas-remote-1",
      run_command_id: "job-d01",
    });
    assert.equal(fullBridge.stores.activity.getSnapshot().view_this_batch.status, "sync_lag");
    await fullBridge.handleActivityIntent({ kind: "recheck_batch_local_visibility" });
    assert.equal(fullBridge.stores.activity.getSnapshot().view_this_batch.status, "ready");
    assert.ok(extendedExecuted.includes("query_library_works"));
    assert.ok(extendedExecuted.includes("get_job_results"));
    assert.ok(extendedExecuted.includes("recheck_batch_visibility"));
    fullBridge.destroy();
  } finally {
    flushSync(() => {
      mounted?.unmount();
    });
  }
});

// ===========================================================================
// 11. Finding #4 (P1): SW Restart Automatic Port Reconnect + Handshake Adoption
// ===========================================================================

test("P1 #4: surviving panel at route_generation 4 automatically reconnects port and adopts restarted worker (new worker_incarnation_id, route_generation 2) via panel_handshake", async (t) => {
  const localStore = { nativeBrowserId: "01941234-5678-7abc-8def-0123456789f7" };
  const state1 = makeD01BridgeState({ extendedCapabilities: true });
  const sw1 = await bootServiceWorkerInstance(t, {
    localStore,
    sessionStore: {},
    onNativeFrame(frame, port) {
      if (frame.type === "bridge_request" && frame.action?.kind === "get_bridge_state") {
        port.onMessage.emit({
          version: 1,
          type: "bridge_response",
          request_id: frame.request_id,
          result: { type: "bridge_state", state: structuredClone(state1) },
        });
      }
    },
  });
  sw1.initialPort.onMessage.emit({ version: 1, type: "bridge_state", state: structuredClone(state1) });

  // Switchable Chrome UI proxy simulating a surviving SidePanel across SW #1 -> SW #2 restart!
  let activeSw = sw1;
  const uiMessageBus = createEventBus();
  const proxyUiApi = {
    storage: sw1.chromeMock.storage,
    runtime: {
      id: sw1.extId,
      onMessage: uiMessageBus,
      sendMessage(message) {
        return activeSw.createUiApi().runtime.sendMessage(message);
      },
      connect(info) {
        return activeSw.createUiApi().runtime.connect(info);
      },
    },
  };

  const bridge = createExtensionPanelBridge({
    api: proxyUiApi,
    isSidePanel: true,
    reconnectBaseDelayMs: 20,
    reconnectMaxDelayMs: 80,
    maxReconnectAttempts: 5,
  });

  try {
    await flushMicrotasks();
    // Trigger one native disconnect + reconnect on SW #1 so panel advances to route_generation === 4!
    // (Initial open = gen 2; disconnect = gen 3; reconnect open = gen 4.)
    sw1.initialPort.onDisconnect.emit();
    await flushMicrotasks();
    const reconnectedPort = await sw1.triggerReconnectAlarm();
    const gen4State = makeD01BridgeState({ extendedCapabilities: true });
    gen4State.jobs[0].progress.sequence = 7;
    gen4State.jobs[0].progress.watermark.sequence = 7;
    reconnectedPort.onMessage.emit({ version: 1, type: "bridge_state", state: gen4State });
    await flushMicrotasks();

    const syncBeforeRestart = bridge.getSyncState();
    assert.ok(syncBeforeRestart.worker_incarnation_id, "SW #1 incarnation id recorded");
    assert.equal(syncBeforeRestart.route_generation, 4, "Surviving panel is at route_generation 4");
    assert.equal(bridge.stores.connection.getSnapshot().phase, "connected");

    // Verify a non-handshake frame carrying a DIFFERENT worker_incarnation_id CANNOT reset the baseline!
    const rejectedStray = await bridge.applyFullSnapshot({
      type: "panel_snapshot",
      worker_incarnation_id: "fake-unhandshaked-incarnation",
      route_generation: 2,
      revision: 1,
      connected: true,
      state: makeD01BridgeState(),
    });
    assert.equal(rejectedStray, false, "Non-handshake frame from different incarnation MUST be dropped");
    assert.equal(bridge.getSyncState().worker_incarnation_id, syncBeforeRestart.worker_incarnation_id);
    assert.equal(bridge.getSyncState().route_generation, 4);

    // Boot fresh Service Worker #2 (new worker_incarnation_id, starting at route_generation = 2)!
    const state2 = makeD01BridgeState({ extendedCapabilities: true });
    state2.jobs[0].title = "Recovered from restarted SW #2";
    state2.jobs[0].eta_seconds = 14;
    state2.jobs[0].progress.sequence = 2;
    state2.jobs[0].progress.watermark.sequence = 2;
    state2.jobs[0].progress.eta_seconds = 14;
    const sw2 = await bootServiceWorkerInstance(t, {
      localStore,
      sessionStore: {},
      onNativeFrame(frame, port) {
        if (frame.type === "bridge_request" && frame.action?.kind === "get_bridge_state") {
          port.onMessage.emit({
            version: 1,
            type: "bridge_response",
            request_id: frame.request_id,
            result: { type: "bridge_state", state: structuredClone(state2) },
          });
        }
      },
    });
    sw2.initialPort.onMessage.emit({ version: 1, type: "bridge_state", state: structuredClone(state2) });

    // Switch Chrome routing to SW #2 and simulate SW #1 termination disconnecting the old port!
    activeSw = sw2;
    sw1.disconnectAllUiPorts();
    await flushMicrotasks();

    // Immediately marked stale on port disconnect; then automatic bounded reconnect fires!
    assert.equal(bridge.stores.connection.getSnapshot().phase, "offline");
    await new Promise((r) => setTimeout(r, 80));

    const syncAfterRestart = bridge.getSyncState();
    assert.notEqual(
      syncAfterRestart.worker_incarnation_id,
      syncBeforeRestart.worker_incarnation_id,
      "Panel MUST adopt new worker_incarnation_id from panel_handshake",
    );
    assert.equal(syncAfterRestart.route_generation, 2, "Panel cleanly adopts lower route_generation 2 of restarted SW");
    assert.equal(syncAfterRestart.port_connected, true, "Port automatically reconnected");
    assert.equal(bridge.stores.connection.getSnapshot().phase, "connected");
    assert.equal(bridge.stores.activity.getSnapshot().jobs[0].name, "Recovered from restarted SW #2");
    assert.equal(bridge.stores.activity.getSnapshot().jobs[0].progress.observation_stale, false);
    assert.equal(bridge.stores.activity.getSnapshot().jobs[0].progress.eta_seconds, 14);
  } finally {
    bridge.destroy();
  }
});

// ===========================================================================
// 12. Finding #5 (P1): Strict Revision/Generation & Per-Job Watermark Guards
// ===========================================================================

test("P1 #5: drops stale revision/route_generation frames and preserves monotonic per-job sequence (seq 9 never regresses to seq 8)", async () => {
  const bridge = createExtensionPanelBridge({ api: {}, isSidePanel: false });
  const incId = "inc-monotonic-1";
  const makeJobState = (seq, bytesDone, percent, gen = 1) => {
    const st = makeExactNativeD01BridgeSnapshot();
    st.jobs[0].bytes_done = bytesDone;
    st.jobs[0].percent = percent;
    st.jobs[0].progress.sequence = seq;
    st.jobs[0].progress.generation = gen;
    st.jobs[0].progress.watermark = {
      attempt: 1,
      generation: gen,
      sequence: seq,
      stage_instance: 1,
      observation_id: "obs-d01-1",
    };
    st.jobs[0].progress.display_percent = percent;
    st.jobs[0].progress.exact_percent = percent;
    assertExactBridgeStateSnapshotWire(st);
    return st;
  };

  try {
    // Initial explicit handshake establishes incarnation + generation 2 + revision 5 at seq 9.
    const adopted = await bridge.applyFullSnapshot({
      type: "panel_handshake",
      worker_incarnation_id: incId,
      route_generation: 2,
      revision: 5,
      connected: true,
      state: makeJobState(9, 900, 90),
    });
    assert.equal(adopted, true);
    assert.equal(bridge.stores.activity.getSnapshot().jobs[0].progress.watermark.sequence, 9);
    assert.equal(bridge.stores.activity.getSnapshot().jobs[0].progress.completed, 900);

    // 1) Stale revision <= lastAppliedRevision (rev 5 or rev 4) MUST be dropped!
    const droppedSameRev = await bridge.applyFullSnapshot({
      type: "panel_snapshot",
      worker_incarnation_id: incId,
      route_generation: 2,
      revision: 5,
      connected: true,
      state: makeJobState(8, 800, 80),
    });
    assert.equal(droppedSameRev, false);

    const droppedOldRev = await bridge.applyFullSnapshot({
      type: "panel_full_snapshot",
      worker_incarnation_id: incId,
      route_generation: 2,
      revision: 4,
      connected: true,
      state: makeJobState(8, 800, 80),
    });
    assert.equal(droppedOldRev, false);

    // 2) Stale lower route_generation within same incarnation MUST be dropped!
    const droppedOldGen = await bridge.applyFullSnapshot({
      type: "panel_snapshot",
      worker_incarnation_id: incId,
      route_generation: 1,
      revision: 99,
      connected: true,
      state: makeJobState(8, 800, 80),
    });
    assert.equal(droppedOldGen, false);

    // 3) Same-generation HIGHER revision broadcast carrying older per-job sequence 8
    //    MUST preserve sequence 9 (authoritativeReset is NEVER true on incremental broadcasts)!
    const acceptedNewRev = await bridge.applyFullSnapshot({
      type: "panel_full_snapshot",
      worker_incarnation_id: incId,
      route_generation: 2,
      revision: 6,
      connected: true,
      state: makeJobState(8, 800, 80),
    });
    assert.equal(acceptedNewRev, true);
    assert.equal(
      bridge.stores.activity.getSnapshot().jobs[0].progress.watermark.sequence,
      9,
      "Sequence 9 MUST NEVER regress to sequence 8 on incremental broadcast",
    );
    assert.equal(bridge.stores.activity.getSnapshot().jobs[0].progress.completed, 900);

    // 4) Even a same-incarnation panel_handshake with higher revision and older seq 8 MUST NOT regress seq 9!
    await bridge.applyFullSnapshot({
      type: "panel_handshake",
      worker_incarnation_id: incId,
      route_generation: 2,
      revision: 7,
      connected: true,
      state: makeJobState(8, 800, 80),
    });
    assert.equal(bridge.stores.activity.getSnapshot().jobs[0].progress.watermark.sequence, 9);

    // 5) Newer sequence 10 advances normally!
    await bridge.applyFullSnapshot({
      type: "panel_snapshot",
      worker_incarnation_id: incId,
      route_generation: 2,
      revision: 8,
      connected: true,
      state: makeJobState(10, 950, 95),
    });
    assert.equal(bridge.stores.activity.getSnapshot().jobs[0].progress.watermark.sequence, 10);
    assert.equal(bridge.stores.activity.getSnapshot().jobs[0].progress.completed, 950);
  } finally {
    bridge.destroy();
  }
});

// ===========================================================================
// 13. Finding #6 (P1): Completed Captures Never Revert to Queued/Pending
// ===========================================================================

test("P1 #6: completed capture job stays succeeded when omitted from subsequent 32-job native window while capture admission still lists it", async () => {
  const bridge = createExtensionPanelBridge({ api: {}, isSidePanel: false });
  const incId = "inc-terminal-cache-1";
  const captureBatches = [
    {
      id: "batch-1",
      target_node_id: "nas-remote-1",
      clicked_at_ms: 1_700_000_000_000,
      entries: [
        {
          request_id: "req-cap-1",
          commands: [
            { command_id: "cap-completed-1", admission: "admitted", ordinals: [1] },
            { command_id: "cap-still-queued-2", admission: "admitted", ordinals: [2] },
          ],
        },
      ],
    },
  ];

  try {
    // Snapshot 1: observe cap-completed-1 as terminal `completed` (-> `succeeded`).
    await bridge.applyFullSnapshot({
      type: "panel_handshake",
      worker_incarnation_id: incId,
      route_generation: 2,
      revision: 1,
      connected: true,
      capture_batches: captureBatches,
      state: {
        host_connected: true,
        workspace_id: "ws-main",
        nodes: [{ node_id: "nas-remote-1", kind: "remote", online: true }],
        jobs: [
          {
            command_id: "cap-completed-1",
            node_id: "nas-remote-1",
            workspace_id: "ws-main",
            namespace: "import",
            provider: "trove.browser",
            title: "Completed Browser Capture",
            state: "completed",
            phase: "done",
            percent: 100,
            bytes_done: 1024,
            bytes_total: 1024,
            progress: { attempt: 1, sequence: 5, display_percent: 100 },
          },
        ],
      },
    });

    const job1AfterSnap1 = bridge.stores.activity.getSnapshot().jobs.find((j) => j.run_command_id === "cap-completed-1");
    assert.equal(job1AfterSnap1.progress.state, "succeeded");

    // Snapshot 2: 32 newer jobs fill the bounded native window, omitting cap-completed-1,
    // while capture_batches STILL lists cap-completed-1 as admitted!
    const thirtyTwoNewerJobs = Array.from({ length: 32 }, (_, i) => ({
      command_id: `newer-job-${i + 1}`,
      node_id: "nas-remote-1",
      workspace_id: "ws-main",
      namespace: "import",
      provider: "trove.browser",
      title: `Newer Job ${i + 1}`,
      state: "running",
      phase: "transfer",
      percent: 10,
      bytes_done: 100,
      bytes_total: 1000,
      progress: { attempt: 1, sequence: 1 },
    }));

    await bridge.applyFullSnapshot({
      type: "panel_snapshot",
      worker_incarnation_id: incId,
      route_generation: 2,
      revision: 2,
      connected: true,
      capture_batches: captureBatches,
      state: {
        host_connected: true,
        workspace_id: "ws-main",
        nodes: [{ node_id: "nas-remote-1", kind: "remote", online: true }],
        jobs: thirtyTwoNewerJobs,
      },
    });

    const jobsAfterRollOff = bridge.stores.activity.getSnapshot().jobs;
    const cap1 = jobsAfterRollOff.find((j) => j.run_command_id === "cap-completed-1");
    const cap2 = jobsAfterRollOff.find((j) => j.run_command_id === "cap-still-queued-2");
    assert.ok(cap1, "Completed capture remains visible");
    assert.equal(cap1.progress.state, "succeeded", "Completed capture MUST stay succeeded and NEVER revert to pending");
    assert.equal(cap1.progress.waiting_reason, "none");
    assert.equal(cap2.progress.state, "pending", "Never-completed capture still synthesizes pending");

    // Even after a restarted worker handshake (authoritativeReset: true), terminal cache MUST prevent regression!
    await bridge.applyFullSnapshot({
      type: "panel_handshake",
      worker_incarnation_id: "inc-terminal-cache-2",
      route_generation: 2,
      revision: 1,
      connected: true,
      capture_batches: captureBatches,
      state: {
        host_connected: true,
        workspace_id: "ws-main",
        nodes: [{ node_id: "nas-remote-1", kind: "remote", online: true }],
        jobs: thirtyTwoNewerJobs,
      },
    });
    const cap1AfterRestart = bridge.stores.activity.getSnapshot().jobs.find((j) => j.run_command_id === "cap-completed-1");
    assert.equal(cap1AfterRestart.progress.state, "succeeded", "Terminal cache survives handshake and never reverts to pending");
  } finally {
    bridge.destroy();
  }
});

// ===========================================================================
// 14. Finding #7 (P1): Unconfirmed Cancel Never Falsely Reconciled as Succeeded
// ===========================================================================

test("P1 #7: unconfirmed cancel is NOT marked Succeeded when job reaches completed/failed/unattributed-cancelled without explicit cancel receipt", async (t) => {
  const localStore = { nativeBrowserId: "01941234-5678-7abc-8def-0123456789f8" };
  const initialJobsState = {
    host_connected: true,
    workspace_id: "ws-cancel",
    connection: {
      node_id: "node-a",
      workspace_id: "ws-cancel",
      phase: "connected",
      capabilities: {
        local_library: true,
        local_management: true,
        remote_media: true,
        remote_management: true,
        search_ready: false,
        command_receipts: true,
      },
    },
    nodes: [{ node_id: "node-a", label: "Node A", kind: "local", online: true, has_scheduler: false, route_modes: ["direct"], plugins: [], ready_accounts: [] }],
    preferences: { capture_target_node_id: "node-a" },
    jobs: [
      { command_id: "job-will-complete", node_id: "node-a", workspace_id: "ws-cancel", namespace: "import", title: "Completes on own", state: "running", phase: "transfer", can_cancel: true },
      { command_id: "job-will-fail", node_id: "node-a", workspace_id: "ws-cancel", namespace: "import", title: "Fails on own", state: "running", phase: "transfer", can_cancel: true },
      { command_id: "job-unattributed-cancel", node_id: "node-a", workspace_id: "ws-cancel", namespace: "import", title: "Cancelled without attribution", state: "running", phase: "transfer", can_cancel: true },
      { command_id: "job-attributed-cancel", node_id: "node-a", workspace_id: "ws-cancel", namespace: "import", title: "Cancelled by this command", state: "running", phase: "transfer", can_cancel: true },
      { command_id: "job-receipt-cancel", node_id: "node-a", workspace_id: "ws-cancel", namespace: "import", title: "Confirmed via control receipt", state: "running", phase: "transfer", can_cancel: true },
    ],
  };

  // Phase 1: submit 5 cancels, drop native connection before ANY reply!
  const sw1 = await bootServiceWorkerInstance(t, {
    localStore,
    sessionStore: {},
    onNativeFrame(frame, port) {
      if (frame.type === "bridge_request" && frame.action?.kind === "get_bridge_state") {
        port.onMessage.emit({
          version: 1,
          type: "bridge_response",
          request_id: frame.request_id,
          result: { type: "bridge_state", state: structuredClone(initialJobsState) },
        });
      }
      // Deliberately drop all `job_action` replies to simulate mid-cancel disconnect!
    },
  });
  sw1.initialPort.onMessage.emit({ version: 1, type: "bridge_state", state: structuredClone(initialJobsState) });

  const bridge1 = createExtensionPanelBridge({ api: sw1.createUiApi(), isSidePanel: false });
  await bridge1.resync({ reconnect: false });

  const p1 = bridge1.controlJob("cancel", { node_id: "node-a", workspace_id: "ws-cancel", namespace: "import", run_command_id: "job-will-complete" }, { commandId: "cancel-cmd-complete" });
  const p2 = bridge1.controlJob("cancel", { node_id: "node-a", workspace_id: "ws-cancel", namespace: "import", run_command_id: "job-will-fail" }, { commandId: "cancel-cmd-fail" });
  const p3 = bridge1.controlJob("cancel", { node_id: "node-a", workspace_id: "ws-cancel", namespace: "import", run_command_id: "job-unattributed-cancel" }, { commandId: "cancel-cmd-unattributed" });
  const p4 = bridge1.controlJob("cancel", { node_id: "node-a", workspace_id: "ws-cancel", namespace: "import", run_command_id: "job-attributed-cancel" }, { commandId: "cancel-cmd-attributed" });
  const p5 = bridge1.controlJob("cancel", { node_id: "node-a", workspace_id: "ws-cancel", namespace: "import", run_command_id: "job-receipt-cancel" }, { commandId: "cancel-cmd-receipt" });
  await flushMicrotasks();

  sw1.initialPort.onDisconnect.emit();
  await Promise.all([p1, p2, p3, p4, p5]);
  bridge1.destroy();

  // Phase 2: restart/reconnect and observe terminal job outcomes!
  const postReconnectJobs = {
    "job-will-complete": { command_id: "job-will-complete", node_id: "node-a", workspace_id: "ws-cancel", namespace: "import", title: "Completes on own", state: "completed", phase: "done" },
    "job-will-fail": { command_id: "job-will-fail", node_id: "node-a", workspace_id: "ws-cancel", namespace: "import", title: "Fails on own", state: "failed", phase: "failed", error_id: "err-io-9" },
    "job-unattributed-cancel": { command_id: "job-unattributed-cancel", node_id: "node-a", workspace_id: "ws-cancel", namespace: "import", title: "Cancelled without attribution", state: "cancelled", phase: "cancelled" },
    "job-attributed-cancel": { command_id: "job-attributed-cancel", node_id: "node-a", workspace_id: "ws-cancel", namespace: "import", title: "Cancelled by this command", state: "cancelled", phase: "cancelled", cancelled_by_command_id: "cancel-cmd-attributed" },
    "job-receipt-cancel": { command_id: "job-receipt-cancel", node_id: "node-a", workspace_id: "ws-cancel", namespace: "import", title: "Confirmed via control receipt", state: "cancelled", phase: "cancelled" },
  };
  const reconnectState = {
    ...structuredClone(initialJobsState),
    jobs: Object.values(postReconnectJobs),
  };

  const sw2 = await bootServiceWorkerInstance(t, {
    localStore,
    sessionStore: {},
    onNativeFrame(frame, port) {
      if (frame.type !== "bridge_request") return;
      if (frame.action?.kind === "get_bridge_state") {
        port.onMessage.emit({
          version: 1,
          type: "bridge_response",
          request_id: frame.request_id,
          result: { type: "bridge_state", state: structuredClone(reconnectState) },
        });
      } else if (frame.action?.kind === "get_job") {
        const job = postReconnectJobs[frame.action.command_id];
        port.onMessage.emit({
          version: 1,
          type: "bridge_response",
          request_id: frame.request_id,
          result: { type: "job_updated", job: structuredClone(job) },
        });
      } else if (frame.action?.kind === "get_command_receipt") {
        if (frame.action.command_id === "cancel-cmd-receipt") {
          port.onMessage.emit({
            version: 1,
            type: "bridge_response",
            request_id: frame.request_id,
            result: {
              type: "command_receipt",
              command_id: "cancel-cmd-receipt",
              status: "succeeded",
              receipt: { command_id: "cancel-cmd-receipt", detail: { state: "cancelled" } },
            },
          });
        } else {
          port.onMessage.emit({
            version: 1,
            type: "bridge_response",
            request_id: frame.request_id,
            result: { type: "error", code: "not_found" },
          });
        }
      }
    },
  });

  const bridge2 = createExtensionPanelBridge({ api: sw2.createUiApi(), isSidePanel: false });
  await bridge2.resync({ reconnect: false });
  await flushMicrotasks();

  const actions = bridge2.stores.actions.getSnapshot();
  // 1) Completed job without cancel receipt -> cancel MUST NOT be marked Succeeded!
  assert.equal(actions.commands["cancel-cmd-complete"].status.status, "unknown_awaiting_reconcile");
  assert.equal(actions.commands["cancel-cmd-complete"].status.reason, "superseded_by_terminal_job");
  assert.equal(actions.commands["cancel-cmd-complete"].status.observed_job_state, "completed");

  // 2) Failed job without cancel receipt -> cancel MUST NOT be marked Succeeded!
  assert.equal(actions.commands["cancel-cmd-fail"].status.status, "unknown_awaiting_reconcile");
  assert.equal(actions.commands["cancel-cmd-fail"].status.reason, "superseded_by_terminal_job");
  assert.equal(actions.commands["cancel-cmd-fail"].status.observed_job_state, "failed");

  // 3) Cancelled job WITHOUT cancelled_by_command_id or control receipt -> MUST NOT be falsely Succeeded!
  assert.equal(actions.commands["cancel-cmd-unattributed"].status.status, "unknown_awaiting_reconcile");
  assert.equal(actions.commands["cancel-cmd-unattributed"].status.reason, "cancel_receipt_unconfirmed");

  // 4) Explicitly attributed cancelled_by_command_id AND explicit control receipt -> reconciled Succeeded!
  assert.equal(actions.commands["cancel-cmd-attributed"].status.status, "succeeded");
  assert.equal(actions.commands["cancel-cmd-receipt"].status.status, "succeeded");

  // Unconfirmed cancels stay durably in chrome.storage.local; confirmed ones are cleared!
  assert.deepEqual(
    localStore[PENDING_UI_RECEIPTS_STORAGE_KEY].map((r) => r.command_id).sort(),
    ["cancel-cmd-complete", "cancel-cmd-fail", "cancel-cmd-unattributed"],
  );

  // Independently observed job states are STILL accurately displayed in ActivitySnapshot!
  const jobsById = Object.fromEntries(
    bridge2.stores.activity.getSnapshot().jobs.map((j) => [j.run_command_id, j]),
  );
  assert.equal(jobsById["job-will-complete"].progress.state, "succeeded");
  assert.equal(jobsById["job-will-fail"].progress.state, "failed");
  assert.equal(jobsById["job-attributed-cancel"].progress.state, "cancelled");
  bridge2.destroy();
});

// ===========================================================================
// 15. Exact Native Wire Protocol Contract (`bridge.rs` deny_unknown_fields)
// ===========================================================================

test("exact serialized BridgeJobStatus wire payload with 3 targets (D01) projects full progress, ETA, eta_kind, stage_meters, and 3 child rows without synthetic fields", async (t) => {
  const MiB = 1024 * 1024;
  const { doc, win } = installDomEnv(t, { search: "" });
  const { flushSync, mountExtensionSharedPanels } = await loadSharedPanelsBundle();
  const connRoot = doc.createElement("div");
  connRoot.id = "shared-popup-connection-root";
  const jobsRoot = doc.createElement("div");
  jobsRoot.id = "shared-jobs-activity-root";
  doc.body.appendChild(connRoot);
  doc.body.appendChild(jobsRoot);

  // Pure BridgeStateSnapshot strictly matching browser-helper/receiver/src/native/bridge.rs:
  // NO synthetic `connection`, `library`, or `batch_summary` injected!
  const exactSnapshot = makeExactNativeD01BridgeSnapshot();
  const wireJsonSnapshot = JSON.parse(JSON.stringify(exactSnapshot));
  assertExactBridgeStateSnapshotWire(wireJsonSnapshot);

  const localStore = { nativeBrowserId: "01941234-5678-7abc-8def-0123456789a1" };
  const sw = await bootServiceWorkerInstance(t, {
    localStore,
    sessionStore: {},
    onNativeFrame(frame, port) {
      if (frame.type === "bridge_request" && frame.action?.kind === "get_bridge_state") {
        port.onMessage.emit({
          version: 1,
          type: "bridge_response",
          request_id: frame.request_id,
          result: { type: "bridge_state", state: structuredClone(wireJsonSnapshot) },
        });
      }
    },
  });

  // Push exact native BridgeStateFrame payload from receiver.
  sw.initialPort.onMessage.emit({
    version: 1,
    type: "bridge_state",
    browser_id: localStore.nativeBrowserId,
    host_instance_id: "01941234-5678-7abc-8def-0123456789ff",
    sequence: 1,
    issued_at_ms: 1_700_000_005_000,
    expires_at_ms: 1_700_000_035_000,
    state: structuredClone(wireJsonSnapshot),
  });

  const uiApi = sw.createUiApi({ senderUrl: `chrome-extension://${sw.extId}/popup.html` });
  let mounted;
  flushSync(() => {
    mounted = mountExtensionSharedPanels({ doc, win, api: uiApi, isSidePanel: false, syncInitial: false });
  });
  try {
    await mounted.bridge.resync({ reconnect: false });
    await flushMicrotasks();

    // 1) Verify exact JobRowState projection directly from real native wire fields.
    const activity = mounted.bridge.stores.activity.getSnapshot();
    assert.equal(activity.jobs.length, 1);
    const job = activity.jobs[0];
    assert.equal(job.run_command_id, "job-d01");
    assert.equal(job.progress.state, "running");
    assert.equal(job.progress.phase, "transfer");
    assert.equal(job.progress.display_percent, 25);
    assert.equal(job.progress.exact_percent, 25);
    assert.equal(job.progress.total_kind, "exact");
    assert.equal(job.progress.rate_per_sec, 12 * MiB);
    assert.equal(job.progress.eta_seconds, 25);
    assert.equal(job.progress.eta_kind, "exact");
    assert.equal(job.progress.eta_basis, "overall");
    assert.equal(job.progress.waiting_reason, "none");
    assert.equal(job.progress.stage_instance, 1);
    assert.equal(job.progress.watermark.generation, 1);
    assert.equal(job.progress.watermark.sequence, 5);
    assert.equal(job.progress.watermark.stage_instance, 1);
    assert.equal(job.progress.watermark.observation_id, "obs-d01-1");
    assert.equal(job.progress.bytes_retried, 10 * MiB);
    assert.equal(job.progress.observation_stale, false);
    assert.equal(job.progress.targets_known, 3);
    assert.equal(job.progress.targets_done, 0);
    assert.equal(job.progress.targets_final, true);
    assert.equal(job.progress.stage_meters.length, 2);
    assert.equal(job.progress.stage_meters[0].phase, "source_download");
    assert.equal(job.progress.stage_meters[0].eta_kind, "exact");
    assert.equal(job.progress.stage_meters[1].phase, "transfer");
    assert.equal(job.progress.stage_meters[1].stage_instance, 1);
    assert.equal(job.progress.stage_meters[1].eta_seconds, 25);
    assert.equal(job.progress.stage_meters[1].eta_kind, "exact");
    assert.equal(job.supports_pause, true);
    assert.equal(job.supports_resume, false);
    assert.equal(job.supports_cancel, true);
    assert.equal(job.has_more_targets, false);
    assert.equal(job.next_target_cursor, null);

    // Verify all 3 child targets preserved with exact wire fields.
    assert.deepEqual(Object.keys(job.targets), ["target-a", "target-b", "target-c"]);
    assert.equal(job.targets["target-a"].status, "running");
    assert.equal(job.targets["target-a"].stage_instance, 10);
    assert.equal(job.targets["target-a"].percent, 40);
    assert.equal(job.targets["target-a"].rate_per_sec, 4 * MiB);
    assert.equal(job.targets["target-a"].eta_seconds, 15);
    assert.equal(job.targets["target-a"].eta_kind, "exact");
    assert.equal(job.targets["target-a"].bytes_retried, 10 * MiB);
    assert.equal(job.targets["target-b"].status, "running");
    assert.equal(job.targets["target-b"].stage_instance, 20);
    assert.equal(job.targets["target-b"].total_kind, "estimated");
    assert.equal(job.targets["target-b"].percent, 27);
    assert.equal(job.targets["target-b"].rate_per_sec, 8 * MiB);
    assert.equal(job.targets["target-b"].eta_seconds, 20);
    assert.equal(job.targets["target-b"].eta_kind, "estimated");
    assert.equal(job.targets["target-c"].status, "pending");
    assert.equal(job.targets["target-c"].percent, 0);
    assert.equal(job.targets["target-c"].rate_per_sec, null);
    assert.equal(job.targets["target-c"].eta_seconds, null);
    assert.equal(job.targets["target-c"].eta_kind, "queued");
    assert.equal(job.targets["target-c"].waiting_reason, "queued");

    // 2) Verify exact rendered UI state in ProgressRow without any synthetic fields.
    const progressRow = jobsRoot.querySelector('[data-testid="progress-row"]');
    assert.ok(progressRow);
    assert.equal(progressRow.getAttribute("data-stale"), "false");
    assert.equal(progressRow.querySelector('[data-testid="progress-percent"]').textContent, "25%");
    assert.equal(progressRow.querySelector('[data-testid="progress-rate"]').textContent, "12.0 MiB/s");
    assert.equal(progressRow.querySelector('[data-testid="progress-eta"]').textContent, "ETA ~25s");
    assert.equal(progressRow.querySelector('[data-testid="progress-retried"]').textContent, "Retried 10.0 MiB");

    // Verify compact stage meters render BOTH download (`source_download`) & write (`transfer`) stages with rate & ETA!
    const stageMetersContainer = progressRow.querySelector('[data-testid="progress-stage-meters"]');
    assert.ok(stageMetersContainer, "Compact Popup ProgressRow MUST render progress-stage-meters");
    assert.equal(stageMetersContainer.getAttribute("data-compact"), "true");
    const stageMeterNodes = progressRow.querySelectorAll('[data-testid="progress-stage-meter"]');
    assert.equal(stageMeterNodes.length, 2, "Must render 2 stage sections (NOT 0!) in compact Popup mode");
    assert.equal(stageMeterNodes[0].getAttribute("data-stage-phase"), "source_download");
    assert.match(stageMeterNodes[0].textContent, /source_download:.*15\.0 MiB\/s.*~18s/);
    assert.equal(stageMeterNodes[1].getAttribute("data-stage-phase"), "transfer");
    assert.match(stageMeterNodes[1].textContent, /transfer:.*12\.0 MiB\/s.*~25s/);

    clickElement(flushSync, progressRow.querySelector('[data-testid="progress-expand-toggle"]'));
    const targetRows = jobsRoot.querySelectorAll('[data-testid="progress-target-row"]');
    assert.equal(targetRows.length, 3, "Pure native wire payload must render all 3 child target rows");
    assert.match(targetRows[0].textContent, /File A\.jpg.*40%.*4\.0 MiB\/s.*~15s/);
    assert.match(targetRows[1].textContent, /Video B\.mp4.*~27%.*8\.0 MiB\/s.*~20s/);
    assert.match(targetRows[2].textContent, /File C\.png.*0%.*queued/);
    assert.equal(targetRows[2].querySelector('[data-testid="target-rate"]'), null);
    assert.equal(targetRows[2].querySelector('[data-testid="target-eta"]'), null);

    // 3) Verify top-level BridgeJobStatus wire fields (when progress omits nested watermark/eta/rate)
    //    and target pagination cursor (`has_more_targets` + `next_target_cursor`).
    const topLevelOnlyWireJob = {
      command_id: "job-top-wire",
      node_id: "nas-remote-1",
      provider: "trove.browser",
      title: "Top-level wire projection",
      state: "running",
      phase: "source_download",
      percent: 45,
      bytes_done: 90 * MiB,
      bytes_total: 200 * MiB,
      speed_bps: 6 * MiB,
      eta_seconds: 19,
      eta_kind: "estimated",
      items_done: 1,
      items_total: 10,
      error_code: null,
      can_retry: false,
      can_cancel: true,
      can_pause: true,
      can_resume: false,
      local_date_type_path: null,
      updated_at_ms: 1_700_000_009_000,
      progress: {
        attempt: 1,
        sequence: 9,
        targets_final: false,
        estimated: true,
        source_bytes: 90 * MiB,
        source_total: 200 * MiB,
        source_estimated: true,
        error_id: null,
        generation: 2,
        stage_instance: 7,
        observation_id: "obs-top-9",
      },
      has_more_targets: true,
      next_target_cursor: "cursor-target-65",
    };
    assertExactBridgeJobStatusWire(topLevelOnlyWireJob);
    const projectedTop = projectBridgeJobToJobRowState(topLevelOnlyWireJob);
    assert.equal(projectedTop.progress.eta_seconds, 19);
    assert.equal(projectedTop.progress.eta_kind, "estimated");
    assert.equal(projectedTop.progress.rate_per_sec, 6 * MiB);
    assert.equal(projectedTop.progress.total_kind, "estimated");
    assert.equal(projectedTop.progress.stage_instance, 7);
    assert.equal(projectedTop.progress.watermark.generation, 2);
    assert.equal(projectedTop.progress.watermark.stage_instance, 7);
    assert.equal(projectedTop.progress.watermark.observation_id, "obs-top-9");
    assert.equal(projectedTop.has_more_targets, true);
    assert.equal(projectedTop.next_target_cursor, "cursor-target-65");
  } finally {
    flushSync(() => {
      mounted?.unmount();
    });
  }
});

// ===========================================================================
// 16. D02 Target Completion & Leaving Active Set Reconciliation
// ===========================================================================

test("D02: target leaving active set clears stale speed/ETA without fabricating permanent succeeded, then reconciles on terminal target status or job completion", async (t) => {
  const MiB = 1024 * 1024;
  const { doc, win } = installDomEnv(t, { search: "" });
  const { flushSync, mountExtensionSharedPanels } = await loadSharedPanelsBundle();
  const jobsRoot = doc.createElement("div");
  jobsRoot.id = "shared-jobs-activity-root";
  doc.body.appendChild(jobsRoot);

  let currentSnapshot = makeExactNativeD01BridgeSnapshot();
  const localStore = { nativeBrowserId: "01941234-5678-7abc-8def-0123456789a2" };
  const sw = await bootServiceWorkerInstance(t, {
    localStore,
    sessionStore: {},
    onNativeFrame(frame, port) {
      if (frame.type === "bridge_request" && frame.action?.kind === "get_bridge_state") {
        port.onMessage.emit({
          version: 1,
          type: "bridge_response",
          request_id: frame.request_id,
          result: { type: "bridge_state", state: structuredClone(currentSnapshot) },
        });
      }
    },
  });
  sw.initialPort.onMessage.emit({ version: 1, type: "bridge_state", state: structuredClone(currentSnapshot) });

  const uiApi = sw.createUiApi({ senderUrl: `chrome-extension://${sw.extId}/popup.html` });
  let mounted;
  flushSync(() => {
    mounted = mountExtensionSharedPanels({ doc, win, api: uiApi, isSidePanel: false, syncInitial: false });
  });
  try {
    await mounted.bridge.resync({ reconnect: false });
    await flushMicrotasks();

    // Expand targets initially: A (40%, 4 MiB/s, 15s), B (27%, 8 MiB/s, 20s), C (queued).
    clickElement(flushSync, jobsRoot.querySelector('[data-testid="progress-expand-toggle"]'));
    assert.equal(jobsRoot.querySelectorAll('[data-testid="progress-target-row"]').length, 3);

    // Frame 2 (D02): Target A departs from active `targets` while Target B continues
    // (active-targets-only wire delta omitting A and still-queued C).
    // A MUST clear stale speed/ETA without fabricating permanent `succeeded` / 100%!
    const frame2Job = makeExactD01BridgeJob();
    frame2Job.percent = 63;
    frame2Job.bytes_done = 250 * MiB;
    frame2Job.speed_bps = 8 * MiB;
    frame2Job.eta_seconds = 19;
    frame2Job.eta_kind = "estimated";
    frame2Job.items_done = 1;
    frame2Job.updated_at_ms = 1_700_000_020_000;
    frame2Job.progress.sequence = 20;
    frame2Job.progress.watermark.sequence = 20;
    frame2Job.progress.display_percent = 63;
    frame2Job.progress.exact_percent = 62.5;
    frame2Job.progress.rate_per_sec = 8 * MiB;
    frame2Job.progress.eta_seconds = 19;
    frame2Job.progress.eta_kind = "estimated";
    frame2Job.progress.targets_done = 1;
    frame2Job.progress.last_sample_at_ms = 1_700_000_020_000;
    frame2Job.targets = [
      {
        target_key: "target-b",
        name: "Video B.mp4",
        media_kind: "video",
        phase: "transfer",
        stage_instance: 20,
        unit: "bytes",
        completed: 150 * MiB,
        total: 220 * MiB,
        total_kind: "estimated",
        percent: 68.0,
        rate_per_sec: 8 * MiB,
        eta_seconds: 9,
        eta_kind: "estimated",
        eta_basis: "target",
        status: "running",
        waiting_reason: "none",
        bytes_retried: 0,
        watermark: {
          attempt: 1,
          generation: 1,
          sequence: 20,
          stage_instance: 20,
          observation_id: "obs-d01-1",
        },
      },
    ];
    currentSnapshot = makeExactNativeD01BridgeSnapshot({ jobs: [frame2Job] });
    sw.initialPort.onMessage.emit({ version: 1, type: "bridge_state", state: structuredClone(currentSnapshot) });
    await flushMicrotasks();

    const jobAfterADeparted = mounted.bridge.stores.activity.getSnapshot().jobs[0];
    const targetADeparted = jobAfterADeparted.targets["target-a"];
    const targetB = jobAfterADeparted.targets["target-b"];
    const targetC = jobAfterADeparted.targets["target-c"];

    // Departed Target A clears stale live speed/ETA and stays unconfirmed (NOT fake succeeded/100%).
    assert.equal(targetADeparted.status, "unobserved");
    assert.equal(targetADeparted.phase, "transfer");
    assert.equal(targetADeparted.sealed, false);
    assert.equal(targetADeparted.completed, 40 * MiB);
    assert.equal(targetADeparted.percent, 40);
    assert.equal(targetADeparted.rate_per_sec, null, "Departed target A MUST NOT retain stale speed");
    assert.equal(targetADeparted.eta_seconds, null, "Departed target A MUST NOT retain stale ETA");
    assert.equal(targetADeparted.eta_kind, "unknown");
    assert.equal(targetADeparted.waiting_reason, "none");
    assert.equal(targetADeparted.observation_stale, false);

    // Target B continues live!
    assert.equal(targetB.status, "running");
    assert.equal(targetB.percent, 68);
    assert.equal(targetB.rate_per_sec, 8 * MiB);
    assert.equal(targetB.eta_seconds, 9);
    assert.equal(targetB.eta_kind, "estimated");

    // Target C (previously queued, omitted from active-targets delta) stays queued, NOT completed!
    assert.equal(targetC.status, "pending");
    assert.equal(targetC.phase, "queued");
    assert.equal(targetC.waiting_reason, "queued");
    assert.equal(targetC.eta_kind, "queued");
    assert.equal(targetC.rate_per_sec, null);
    assert.equal(targetC.eta_seconds, null);

    // Verify rendered DOM target rows: A has NO stale rate/ETA; B continues live; C stays queued!
    const rowsAfterADeparted = jobsRoot.querySelectorAll('[data-testid="progress-target-row"]');
    assert.equal(rowsAfterADeparted.length, 3);
    assert.equal(rowsAfterADeparted[0].getAttribute("data-target-key"), "target-a");
    assert.equal(rowsAfterADeparted[0].querySelector('[data-testid="target-rate"]'), null);
    assert.equal(rowsAfterADeparted[0].querySelector('[data-testid="target-eta"]'), null);
    assert.equal(rowsAfterADeparted[1].getAttribute("data-target-key"), "target-b");
    assert.match(rowsAfterADeparted[1].textContent, /Video B\.mp4.*~68%.*8\.0 MiB\/s.*~9s/);
    assert.equal(rowsAfterADeparted[2].getAttribute("data-target-key"), "target-c");
    assert.match(rowsAfterADeparted[2].textContent, /File C\.png.*queued/);

    // Frame 3: Authoritative durable terminal row for Target A arrives while Target B continues!
    const frame3Job = structuredClone(frame2Job);
    frame3Job.updated_at_ms = 1_700_000_025_000;
    frame3Job.progress.sequence = 25;
    frame3Job.progress.watermark.sequence = 25;
    frame3Job.progress.last_sample_at_ms = 1_700_000_025_000;
    frame3Job.targets = [
      {
        target_key: "target-a",
        name: "File A.jpg",
        media_kind: "image",
        phase: "done",
        stage_instance: 10,
        unit: "bytes",
        completed: 100 * MiB,
        total: 100 * MiB,
        total_kind: "exact",
        percent: 100.0,
        eta_kind: "done",
        status: "completed",
        bytes_retried: 10 * MiB,
        sealed: true,
        projected: true,
      },
      {
        ...frame2Job.targets[0],
        completed: 180 * MiB,
        percent: 82.0,
        eta_seconds: 5,
        watermark: {
          attempt: 1,
          generation: 1,
          sequence: 25,
          stage_instance: 20,
          observation_id: "obs-d01-1",
        },
      },
    ];
    currentSnapshot = makeExactNativeD01BridgeSnapshot({ jobs: [frame3Job] });
    sw.initialPort.onMessage.emit({ version: 1, type: "bridge_state", state: structuredClone(currentSnapshot) });
    await flushMicrotasks();

    const jobAfterAConfirmed = mounted.bridge.stores.activity.getSnapshot().jobs[0];
    const targetA = jobAfterAConfirmed.targets["target-a"];
    assert.equal(targetA.status, "succeeded");
    assert.equal(targetA.phase, "done");
    assert.equal(targetA.sealed, true);
    assert.equal(targetA.projected, true);
    assert.equal(targetA.completed, 100 * MiB);
    assert.equal(targetA.percent, 100);
    assert.equal(targetA.rate_per_sec, null);
    assert.equal(targetA.eta_seconds, null);
    assert.equal(targetA.eta_kind, "done");
    const rowsAfterAConfirmed = jobsRoot.querySelectorAll('[data-testid="progress-target-row"]');
    assert.match(rowsAfterAConfirmed[0].textContent, /File A\.jpg.*done.*100%/);
    assert.equal(rowsAfterAConfirmed[0].querySelector('[data-testid="target-rate"]'), null);
    assert.equal(rowsAfterAConfirmed[0].querySelector('[data-testid="target-eta"]'), null);
    assert.match(rowsAfterAConfirmed[1].textContent, /Video B\.mp4.*~82%.*8\.0 MiB\/s.*~5s/);

    // Frame 4: Whole job completes (`state: "completed"`, `progress.sequence: null`, `generation` omitted, `targets` omitted).
    // Must NOT be discarded by watermark anti-regression, and B + C must reconcile to terminal!
    const completedJob = {
      command_id: "job-d01",
      node_id: "nas-remote-1",
      provider: "trove.browser",
      title: "Album batch D01",
      state: "completed",
      phase: "done",
      percent: 100,
      bytes_done: 400 * MiB,
      bytes_total: 400 * MiB,
      speed_bps: null,
      eta_kind: "done",
      items_done: 3,
      items_total: 3,
      error_code: null,
      can_retry: false,
      can_cancel: false,
      can_pause: false,
      can_resume: false,
      local_date_type_path: null,
      updated_at_ms: 1_700_000_040_000,
      progress: {
        attempt: 1,
        sequence: null,
        targets_final: true,
        estimated: false,
        source_bytes: null,
        source_total: null,
        source_estimated: false,
        error_id: null,
        total_kind: "exact",
        display_percent: 100,
        exact_percent: 100,
        eta_kind: "done",
        targets_known: 3,
        targets_done: 3,
      },
    };
    currentSnapshot = makeExactNativeD01BridgeSnapshot({ jobs: [completedJob] });
    sw.initialPort.onMessage.emit({ version: 1, type: "bridge_state", state: structuredClone(currentSnapshot) });
    await flushMicrotasks();

    const doneJob = mounted.bridge.stores.activity.getSnapshot().jobs[0];
    assert.equal(doneJob.progress.state, "succeeded");
    assert.equal(doneJob.progress.display_percent, 100);
    assert.equal(doneJob.progress.eta_kind, "done");
    assert.equal(doneJob.progress.rate_per_sec, null);
    assert.equal(doneJob.progress.eta_seconds, null);
    for (const key of ["target-a", "target-b", "target-c"]) {
      assert.equal(doneJob.targets[key].status, "succeeded", `${key} reconciled to succeeded`);
      assert.equal(doneJob.targets[key].phase, "done");
      assert.equal(doneJob.targets[key].rate_per_sec, null);
      assert.equal(doneJob.targets[key].eta_seconds, null);
      assert.equal(doneJob.targets[key].eta_kind, "done");
    }
  } finally {
    flushSync(() => {
      mounted?.unmount();
    });
  }
});

// ===========================================================================
// 17. Live Zero-Speed Heartbeat (`stalled`) vs Genuine Disconnect (`disconnected`)
// ===========================================================================

test("distinguishes live zero-speed heartbeat (observation_stale: false, eta_kind: stalled) from genuine disconnect (observation_stale: true, eta_kind: disconnected)", async (t) => {
  const MiB = 1024 * 1024;
  const { doc, win } = installDomEnv(t, { search: "" });
  const { flushSync, mountExtensionSharedPanels } = await loadSharedPanelsBundle();
  const connRoot = doc.createElement("div");
  connRoot.id = "shared-popup-connection-root";
  const jobsRoot = doc.createElement("div");
  jobsRoot.id = "shared-jobs-activity-root";
  doc.body.appendChild(connRoot);
  doc.body.appendChild(jobsRoot);

  // Start with target A already completed and target B stalled at live 0 B/s heartbeat.
  const stalledJob = makeExactD01BridgeJob();
  stalledJob.speed_bps = 0;
  delete stalledJob.eta_seconds;
  stalledJob.eta_kind = "stalled";
  stalledJob.items_done = 1;
  stalledJob.progress.sequence = 11;
  stalledJob.progress.watermark.sequence = 11;
  stalledJob.progress.rate_per_sec = 0;
  delete stalledJob.progress.eta_seconds;
  stalledJob.progress.eta_kind = "stalled";
  delete stalledJob.progress.waiting_reason; // Prove eta_kind="stalled" drives waiting_reason="stalled"!
  stalledJob.progress.targets_done = 1;
  stalledJob.progress.stage_meters = [
    {
      phase: "transfer",
      unit: "bytes",
      stage_instance: 1,
      completed: 100 * MiB,
      total: 400 * MiB,
      total_kind: "exact",
      percent: 25.0,
      rate_per_sec: 0,
      eta_kind: "stalled",
      eta_basis: "transfer",
      bytes_retried: 10 * MiB,
    },
  ];
  stalledJob.targets = [
    {
      target_key: "target-a",
      name: "File A.jpg",
      media_kind: "image",
      phase: "done",
      stage_instance: 10,
      unit: "bytes",
      completed: 100 * MiB,
      total: 100 * MiB,
      total_kind: "exact",
      percent: 100.0,
      eta_kind: "done",
      status: "completed",
      bytes_retried: 0,
      sealed: true,
    },
    {
      target_key: "target-b",
      name: "Video B.mp4",
      media_kind: "video",
      phase: "transfer",
      stage_instance: 20,
      unit: "bytes",
      completed: 60 * MiB,
      total: 220 * MiB,
      total_kind: "estimated",
      percent: 27.0,
      rate_per_sec: 0,
      eta_kind: "stalled",
      eta_basis: "target",
      status: "running",
      bytes_retried: 0,
    },
  ];

  let currentSnapshot = makeExactNativeD01BridgeSnapshot({ jobs: [stalledJob] });
  const localStore = { nativeBrowserId: "01941234-5678-7abc-8def-0123456789a3" };
  const sw = await bootServiceWorkerInstance(t, {
    localStore,
    sessionStore: {},
    onNativeFrame(frame, port) {
      if (frame.type === "bridge_request" && frame.action?.kind === "get_bridge_state") {
        port.onMessage.emit({
          version: 1,
          type: "bridge_response",
          request_id: frame.request_id,
          result: { type: "bridge_state", state: structuredClone(currentSnapshot) },
        });
      }
    },
  });
  sw.initialPort.onMessage.emit({ version: 1, type: "bridge_state", state: structuredClone(currentSnapshot) });

  const uiApi = sw.createUiApi({ senderUrl: `chrome-extension://${sw.extId}/popup.html` });
  let mounted;
  flushSync(() => {
    mounted = mountExtensionSharedPanels({ doc, win, api: uiApi, isSidePanel: false, syncInitial: false });
  });
  try {
    await mounted.bridge.resync({ reconnect: false });
    await flushMicrotasks();

    // 1) Live zero-speed heartbeat: LIVE (`observation_stale: false`), `eta_kind: "stalled"`,
    //    `waiting_reason: "stalled"`, `rate_per_sec: 0`, `eta_seconds: null`, NO disconnect banner!
    const liveStallJob = mounted.bridge.stores.activity.getSnapshot().jobs[0];
    assert.equal(liveStallJob.progress.observation_stale, false, "Live zero-speed heartbeat is NOT stale");
    assert.equal(liveStallJob.progress.observation_status, "live");
    assert.equal(liveStallJob.progress.eta_kind, "stalled");
    assert.equal(liveStallJob.progress.waiting_reason, "stalled");
    assert.equal(liveStallJob.progress.rate_per_sec, 0);
    assert.equal(liveStallJob.progress.eta_seconds, null);
    assert.equal(liveStallJob.progress.stage_meters[0].eta_kind, "stalled");
    assert.equal(liveStallJob.progress.stage_meters[0].waiting_reason, "stalled");
    assert.equal(liveStallJob.targets["target-b"].observation_stale, false);
    assert.equal(liveStallJob.targets["target-b"].eta_kind, "stalled");
    assert.equal(liveStallJob.targets["target-b"].waiting_reason, "stalled");
    assert.equal(liveStallJob.targets["target-b"].rate_per_sec, 0);
    assert.equal(liveStallJob.targets["target-b"].eta_seconds, null);

    const rowStall = jobsRoot.querySelector('[data-testid="progress-row"]');
    assert.equal(rowStall.getAttribute("data-stale"), "false");
    assert.equal(rowStall.getAttribute("data-waiting-reason"), "stalled");
    assert.equal(rowStall.querySelector('[data-testid="progress-status-badge"]').textContent, "Stalled");
    assert.equal(rowStall.querySelector('[data-testid="progress-rate"]').textContent, "0 B/s");
    assert.equal(rowStall.querySelector('[data-testid="progress-eta"]'), null);
    assert.equal(jobsRoot.querySelector('[data-testid="activity-disconnect-banner"]'), null);
    assert.equal(connRoot.querySelector('[data-testid="ext-stale-indicator"]'), null);

    // 2) Genuine disconnect on the wire (`observation_stale: true`, `eta_kind: "disconnected"`):
    //    MUST mark observation stale, drop rate & ETA to null, show disconnect banner & stale badge,
    //    while keeping already-completed target A non-stale!
    const disconnectedWireJob = structuredClone(stalledJob);
    disconnectedWireJob.speed_bps = null;
    disconnectedWireJob.eta_kind = "disconnected";
    disconnectedWireJob.progress.sequence = 12;
    disconnectedWireJob.progress.watermark.sequence = 12;
    disconnectedWireJob.progress.observation_stale = true;
    disconnectedWireJob.progress.eta_kind = "disconnected";
    disconnectedWireJob.progress.waiting_reason = "disconnected";
    delete disconnectedWireJob.progress.rate_per_sec;
    disconnectedWireJob.progress.stage_meters[0].eta_kind = "disconnected";
    disconnectedWireJob.progress.stage_meters[0].waiting_reason = "disconnected";
    delete disconnectedWireJob.progress.stage_meters[0].rate_per_sec;
    disconnectedWireJob.targets[1].observation_stale = true;
    disconnectedWireJob.targets[1].eta_kind = "disconnected";
    disconnectedWireJob.targets[1].waiting_reason = "disconnected";
    delete disconnectedWireJob.targets[1].rate_per_sec;

    currentSnapshot = makeExactNativeD01BridgeSnapshot({ jobs: [disconnectedWireJob] });
    sw.initialPort.onMessage.emit({ version: 1, type: "bridge_state", state: structuredClone(currentSnapshot) });
    await flushMicrotasks();

    const discJob = mounted.bridge.stores.activity.getSnapshot().jobs[0];
    assert.equal(discJob.progress.observation_stale, true);
    assert.equal(discJob.progress.observation_status, "inactive_unobserved");
    assert.equal(discJob.progress.eta_kind, "disconnected");
    assert.equal(discJob.progress.waiting_reason, "disconnected");
    assert.equal(discJob.progress.rate_per_sec, null);
    assert.equal(discJob.progress.eta_seconds, null);
    assert.equal(discJob.targets["target-a"].observation_stale, false, "Completed target A stays non-stale on disconnect");
    assert.equal(discJob.targets["target-a"].eta_kind, "done");
    assert.equal(discJob.targets["target-b"].observation_stale, true);
    assert.equal(discJob.targets["target-b"].eta_kind, "disconnected");
    assert.equal(discJob.targets["target-b"].waiting_reason, "disconnected");
    assert.equal(discJob.targets["target-b"].rate_per_sec, null);
    assert.equal(discJob.targets["target-b"].eta_seconds, null);

    const rowDisc = jobsRoot.querySelector('[data-testid="progress-row"]');
    assert.equal(rowDisc.getAttribute("data-stale"), "true");
    assert.equal(rowDisc.getAttribute("data-waiting-reason"), "disconnected");
    assert.equal(rowDisc.querySelector('[data-testid="progress-status-badge"]').textContent, "Observation stale");
    assert.equal(rowDisc.querySelector('[data-testid="progress-rate"]'), null);
    assert.equal(rowDisc.querySelector('[data-testid="progress-eta"]'), null);
    assert.ok(jobsRoot.querySelector('[data-testid="activity-disconnect-banner"]'));
    assert.ok(connRoot.querySelector('[data-testid="ext-stale-indicator"]'));
  } finally {
    flushSync(() => {
      mounted?.unmount();
    });
  }
});

// ===========================================================================
// 18. Pause & Resume Native Action Dispatch & Capability Gating
// ===========================================================================

test("Pause and Resume native actions respect can_pause/can_resume gating, dispatch exact BridgeJobAction frames, and update UI state across durable transitions", async (t) => {
  const MiB = 1024 * 1024;
  const { doc, win } = installDomEnv(t, { search: "" });
  const { flushSync, mountExtensionSharedPanels } = await loadSharedPanelsBundle();
  const jobsRoot = doc.createElement("div");
  jobsRoot.id = "shared-jobs-activity-root";
  doc.body.appendChild(jobsRoot);

  const runningJob = makeExactD01BridgeJob();
  let currentSnapshot = makeExactNativeD01BridgeSnapshot({ jobs: [runningJob] });
  const dispatchedJobActions = [];

  const localStore = { nativeBrowserId: "01941234-5678-7abc-8def-0123456789a4" };
  const sw = await bootServiceWorkerInstance(t, {
    localStore,
    sessionStore: {},
    onNativeFrame(frame, port) {
      if (frame.type !== "bridge_request") return;
      if (frame.action?.kind === "get_bridge_state") {
        port.onMessage.emit({
          version: 1,
          type: "bridge_response",
          request_id: frame.request_id,
          result: { type: "bridge_state", state: structuredClone(currentSnapshot) },
        });
        return;
      }
      if (frame.action?.kind === "job_action") {
        dispatchedJobActions.push(structuredClone(frame.action));
        if (frame.action.job_action === "pause") {
          // Real durable BridgeJobStatus on pause: progress.sequence is null & targets omitted!
          const pausedWireJob = {
            command_id: "job-d01",
            node_id: "nas-remote-1",
            provider: "trove.browser",
            title: "Album batch D01",
            state: "paused",
            phase: "paused",
            percent: 25,
            bytes_done: 100 * MiB,
            bytes_total: 400 * MiB,
            speed_bps: null,
            eta_kind: "paused",
            items_done: 0,
            items_total: 3,
            error_code: null,
            can_retry: false,
            can_cancel: true,
            can_pause: false,
            can_resume: true,
            local_date_type_path: null,
            updated_at_ms: 1_700_000_010_000,
            progress: {
              attempt: 1,
              sequence: null,
              targets_final: true,
              estimated: false,
              source_bytes: null,
              source_total: null,
              source_estimated: false,
              error_id: null,
              total_kind: "exact",
              display_percent: 25,
              exact_percent: 25,
              eta_kind: "paused",
              waiting_reason: "paused",
              targets_known: 3,
              targets_done: 0,
            },
          };
          assertExactBridgeJobStatusWire(pausedWireJob);
          currentSnapshot = makeExactNativeD01BridgeSnapshot({ jobs: [pausedWireJob] });
          port.onMessage.emit({
            version: 1,
            type: "bridge_response",
            request_id: frame.request_id,
            result: { type: "job_updated", job: structuredClone(pausedWireJob) },
          });
          return;
        }
        if (frame.action.job_action === "resume") {
          const resumedWireJob = makeExactD01BridgeJob();
          resumedWireJob.eta_seconds = 18;
          resumedWireJob.speed_bps = 10 * MiB;
          resumedWireJob.updated_at_ms = 1_700_000_015_000;
          resumedWireJob.progress.generation = 2;
          resumedWireJob.progress.sequence = 1;
          resumedWireJob.progress.watermark = {
            attempt: 1,
            generation: 2,
            sequence: 1,
            stage_instance: 1,
            observation_id: "obs-d01-resumed-2",
          };
          resumedWireJob.progress.rate_per_sec = 10 * MiB;
          resumedWireJob.progress.eta_seconds = 18;
          resumedWireJob.progress.eta_kind = "exact";
          assertExactBridgeJobStatusWire(resumedWireJob);
          currentSnapshot = makeExactNativeD01BridgeSnapshot({ jobs: [resumedWireJob] });
          port.onMessage.emit({
            version: 1,
            type: "bridge_response",
            request_id: frame.request_id,
            result: { type: "job_updated", job: structuredClone(resumedWireJob) },
          });
        }
      }
    },
  });
  sw.initialPort.onMessage.emit({ version: 1, type: "bridge_state", state: structuredClone(currentSnapshot) });

  const uiApi = sw.createUiApi({ senderUrl: `chrome-extension://${sw.extId}/popup.html` });
  let mounted;
  flushSync(() => {
    mounted = mountExtensionSharedPanels({ doc, win, api: uiApi, isSidePanel: false, syncInitial: false });
  });
  try {
    await mounted.bridge.resync({ reconnect: false });
    await flushMicrotasks();

    // 1) While running (can_pause: true, can_resume: false): Resume is absent in UI and rejected fail-closed!
    assert.ok(jobsRoot.querySelector('[data-testid="progress-action-pause"]'));
    assert.equal(jobsRoot.querySelector('[data-testid="progress-action-resume"]'), null);
    const blockedResume = await mounted.bridge.controlJob("resume", {
      node_id: "nas-remote-1",
      run_command_id: "job-d01",
    });
    assert.equal(blockedResume.ok, false);
    assert.equal(blockedResume.error, "capability_disabled");
    assert.equal(dispatchedJobActions.length, 0);

    // Direct SW panel_command for unsupported resume also fails closed!
    const blockedSwResume = await uiApi.runtime.sendMessage({
      type: "panel_command",
      command_id: "cmd-resume-blocked",
      category: "task_control",
      action_key: "job.resume",
      target_entity_id: "job-d01",
      node_id: "nas-remote-1",
      native_action: { kind: "job_action", node_id: "nas-remote-1", command_id: "job-d01", job_action: "resume" },
    });
    assert.equal(blockedSwResume.ok, false);
    assert.equal(blockedSwResume.error.code, "capability_disabled");
    assert.equal(dispatchedJobActions.length, 0);

    // 2) Click Pause -> exact 4-key BridgeAction::JobAction dispatched -> durable paused transition adopted!
    clickElement(flushSync, jobsRoot.querySelector('[data-testid="progress-action-pause"]'));
    await flushMicrotasks();

    assert.equal(dispatchedJobActions.length, 1);
    assert.deepEqual(dispatchedJobActions[0], {
      kind: "job_action",
      node_id: "nas-remote-1",
      command_id: "job-d01",
      job_action: "pause",
    });

    const pausedJob = mounted.bridge.stores.activity.getSnapshot().jobs[0];
    assert.equal(pausedJob.progress.state, "paused");
    assert.equal(pausedJob.progress.eta_kind, "paused");
    assert.equal(pausedJob.progress.waiting_reason, "paused");
    assert.equal(pausedJob.progress.rate_per_sec, null);
    assert.equal(pausedJob.progress.eta_seconds, null);
    assert.equal(pausedJob.supports_pause, false);
    assert.equal(pausedJob.supports_resume, true);
    assert.equal(pausedJob.targets["target-a"].status, "paused");
    assert.equal(pausedJob.targets["target-a"].rate_per_sec, null);
    assert.equal(pausedJob.targets["target-a"].eta_seconds, null);
    assert.equal(jobsRoot.querySelector('[data-testid="progress-action-pause"]'), null);
    const resumeBtn = jobsRoot.querySelector('[data-testid="progress-action-resume"]');
    assert.ok(resumeBtn);
    assert.equal(resumeBtn.disabled, false);

    // Attempting Pause while already paused (can_pause: false) fails closed without hitting native!
    const blockedPause = await mounted.bridge.controlJob("pause", {
      node_id: "nas-remote-1",
      run_command_id: "job-d01",
    });
    assert.equal(blockedPause.ok, false);
    assert.equal(blockedPause.error, "capability_disabled");
    assert.equal(dispatchedJobActions.length, 1);

    // 3) Click Resume -> exact 4-key BridgeAction::JobAction dispatched -> live running restored!
    clickElement(flushSync, resumeBtn);
    await flushMicrotasks();

    assert.equal(dispatchedJobActions.length, 2);
    assert.deepEqual(dispatchedJobActions[1], {
      kind: "job_action",
      node_id: "nas-remote-1",
      command_id: "job-d01",
      job_action: "resume",
    });

    const resumedJob = mounted.bridge.stores.activity.getSnapshot().jobs[0];
    assert.equal(resumedJob.progress.state, "running");
    assert.equal(resumedJob.progress.watermark.generation, 2);
    assert.equal(resumedJob.progress.rate_per_sec, 10 * MiB);
    assert.equal(resumedJob.progress.eta_seconds, 18);
    assert.equal(resumedJob.progress.eta_kind, "exact");
    assert.equal(resumedJob.supports_pause, true);
    assert.equal(resumedJob.supports_resume, false);
    assert.ok(jobsRoot.querySelector('[data-testid="progress-action-pause"]'));
    assert.equal(jobsRoot.querySelector('[data-testid="progress-action-resume"]'), null);
    assert.equal(jobsRoot.querySelector('[data-testid="progress-eta"]').textContent, "ETA ~18s");

    // 4) Click Pause a SECOND time after generation advanced to 2 (durable pause omits generation!):
    //    MUST transition cleanly from gen-2 running -> paused without getting stuck in running!
    clickElement(flushSync, jobsRoot.querySelector('[data-testid="progress-action-pause"]'));
    await flushMicrotasks();
    assert.equal(dispatchedJobActions.length, 3);
    const pausedGen2Job = mounted.bridge.stores.activity.getSnapshot().jobs[0];
    assert.equal(pausedGen2Job.progress.state, "paused");
    assert.equal(pausedGen2Job.progress.watermark.generation, 2);
    assert.equal(pausedGen2Job.progress.rate_per_sec, null);
    assert.equal(pausedGen2Job.progress.eta_seconds, null);
    assert.ok(jobsRoot.querySelector('[data-testid="progress-action-resume"]'));
  } finally {
    flushSync(() => {
      mounted?.unmount();
    });
  }

  // 4) Legacy popup-tasks.js also surfaces Pause / Resume buttons when can_pause / can_resume allow!
  const tasksList = doc.createElement("ul");
  tasksList.id = "tasks-list";
  doc.body.appendChild(tasksList);
  const popupActions = [];
  const popupApi = {
    runtime: {
      async sendMessage(msg) {
        if (msg.type === "bridge_rpc") popupActions.push(msg.action);
        return { ok: true };
      },
    },
  };
  const tasks = createImportTasks({
    doc,
    api: popupApi,
    formatBytes: (n) => `${Math.round(n / MiB)} MiB`,
    refreshBridgeState: async () => {},
  });
  const captureBatch = {
    target_node_id: "nas-remote-1",
    clicked_at_ms: 1_700_000_000_000,
    entries: [{ commands: [{ command_id: "job-d01", ordinals: [1], admission: "admitted" }] }],
  };
  tasks.update({
    connected: true,
    state: makeExactNativeD01BridgeSnapshot({ jobs: [makeExactD01BridgeJob()] }),
    captures: [captureBatch],
    relays: [],
  });
  const pauseTaskBtn = tasksList.querySelectorAll("button").find((b) => b.textContent === "暂停");
  assert.ok(pauseTaskBtn, "popup-tasks renders Pause button when can_pause is true");
  pauseTaskBtn.click();
  await flushMicrotasks();
  assert.deepEqual(popupActions[0], {
    kind: "job_action",
    node_id: "nas-remote-1",
    command_id: "job-d01",
    job_action: "pause",
  });

  const pausedJobForPopup = makeExactD01BridgeJob();
  pausedJobForPopup.state = "paused";
  pausedJobForPopup.phase = "paused";
  pausedJobForPopup.can_pause = false;
  pausedJobForPopup.can_resume = true;
  pausedJobForPopup.updated_at_ms += 1000;
  tasks.update({
    connected: true,
    state: makeExactNativeD01BridgeSnapshot({ jobs: [pausedJobForPopup] }),
    captures: [captureBatch],
    relays: [],
  });
  const resumeTaskBtn = tasksList.querySelectorAll("button").find((b) => b.textContent === "继续");
  assert.ok(resumeTaskBtn, "popup-tasks renders Resume button when can_resume is true");
  resumeTaskBtn.click();
  await flushMicrotasks();
  assert.deepEqual(popupActions[1], {
    kind: "job_action",
    node_id: "nas-remote-1",
    command_id: "job-d01",
    job_action: "resume",
  });
  tasks.close();
});

// ===========================================================================
// 19. Durable Lifecycle Transitions After Generation Advancement (>= 2)
// ===========================================================================

test("durable lifecycle transitions (paused, completed, cancelled, failed) omitting generation succeed after generation >= 2", () => {
  const MiB = 1024 * 1024;
  const makeGen2RunningRow = () => {
    const gen1 = makeExactD01BridgeJob();
    const row1 = projectBridgeJobToJobRowState(gen1);
    assert.equal(row1.progress.watermark.generation, 1);

    const gen2 = makeExactD01BridgeJob();
    gen2.updated_at_ms = 1_700_000_020_000;
    gen2.progress.generation = 2;
    gen2.progress.sequence = 14;
    gen2.progress.observation_id = "obs-gen2";
    gen2.progress.watermark = {
      attempt: 1,
      generation: 2,
      sequence: 14,
      stage_instance: 1,
      observation_id: "obs-gen2",
    };
    assertExactBridgeJobStatusWire(gen2);
    const row2 = projectBridgeJobToJobRowState(gen2, { previousRow: row1 });
    assert.equal(row2.progress.state, "running");
    assert.equal(row2.progress.watermark.generation, 2);
    assert.equal(row2.progress.watermark.sequence, 14);
    assert.equal(row2.progress.watermark.observation_id, "obs-gen2");
    return row2;
  };

  const makeDurableFrame = (state, overrides = {}) => {
    const frame = {
      command_id: "job-d01",
      node_id: "nas-remote-1",
      provider: "trove.browser",
      title: "Album batch D01",
      state,
      phase: state === "completed" ? "done" : state,
      percent: state === "completed" ? 100 : 25,
      bytes_done: state === "completed" ? 400 * MiB : 100 * MiB,
      bytes_total: 400 * MiB,
      speed_bps: null,
      items_done: state === "completed" ? 3 : 0,
      items_total: 3,
      error_code: state === "failed" ? "upstream_502" : null,
      can_retry: state === "failed" || state === "cancelled",
      can_cancel: state === "paused",
      can_pause: false,
      can_resume: state === "paused",
      local_date_type_path: null,
      updated_at_ms: 1_700_000_030_000,
      // Real native durable BridgeProgress: omits `generation`, `watermark`, `observation_id`, `sequence: null`!
      progress: {
        attempt: null,
        sequence: null,
        targets_final: true,
        estimated: false,
        source_bytes: null,
        source_total: null,
        source_estimated: false,
        error_id: state === "failed" ? "err-502" : null,
        ...(overrides.progress ?? {}),
      },
      ...(overrides.job ?? {}),
    };
    assertExactBridgeJobStatusWire(frame);
    return frame;
  };

  // 1) gen-2 running -> durable paused (omitted generation)
  const gen2ForPause = makeGen2RunningRow();
  const pausedRow = projectBridgeJobToJobRowState(
    makeDurableFrame("paused", {
      job: { eta_kind: "paused" },
      progress: { eta_kind: "paused", waiting_reason: "paused", display_percent: 25, total_kind: "exact" },
    }),
    { previousRow: gen2ForPause },
  );
  assert.equal(pausedRow.progress.state, "paused", "gen-2 running -> durable paused MUST NOT stay stuck in running");
  assert.equal(pausedRow.progress.eta_kind, "paused");
  assert.equal(pausedRow.progress.waiting_reason, "paused");
  assert.equal(pausedRow.progress.rate_per_sec, null);
  assert.equal(pausedRow.progress.eta_seconds, null);
  assert.equal(pausedRow.supports_pause, false);
  assert.equal(pausedRow.supports_resume, true);
  assert.equal(pausedRow.progress.watermark.generation, 2, "must preserve gen-2 watermark across durable pause");
  assert.equal(pausedRow.progress.watermark.sequence, 14);
  assert.equal(pausedRow.progress.watermark.observation_id, "obs-gen2");

  // Delayed gen-1 and older gen-2 live frames MUST still be rejected after durable pause!
  const staleGen1 = makeExactD01BridgeJob();
  staleGen1.progress.generation = 1;
  staleGen1.progress.sequence = 99;
  staleGen1.progress.watermark = { attempt: 1, generation: 1, sequence: 99, stage_instance: 1, observation_id: "obs-d01-1" };
  assert.equal(projectBridgeJobToJobRowState(staleGen1, { previousRow: pausedRow }), pausedRow);

  const staleGen2 = makeExactD01BridgeJob();
  staleGen2.progress.generation = 2;
  staleGen2.progress.sequence = 13;
  staleGen2.progress.observation_id = "obs-gen2";
  staleGen2.progress.watermark = { attempt: 1, generation: 2, sequence: 13, stage_instance: 1, observation_id: "obs-gen2" };
  assert.equal(projectBridgeJobToJobRowState(staleGen2, { previousRow: pausedRow }), pausedRow);

  // Explicit older generation: 1 paused frame while running at generation: 2 MUST be rejected!
  const explicitOlderGenPause = makeDurableFrame("paused", {
    job: { eta_kind: "paused" },
    progress: { generation: 1, eta_kind: "paused", waiting_reason: "paused" },
  });
  assert.equal(projectBridgeJobToJobRowState(explicitOlderGenPause, { previousRow: gen2ForPause }), gen2ForPause);

  // Durable paused -> durable cancelled (omitted generation) also applies cleanly!
  const cancelledFromPaused = projectBridgeJobToJobRowState(makeDurableFrame("cancelled"), { previousRow: pausedRow });
  assert.equal(cancelledFromPaused.progress.state, "cancelled");
  assert.equal(cancelledFromPaused.progress.watermark.generation, 2);

  // 2) gen-2 running -> durable completed (omitted generation)
  const gen2ForCompleted = makeGen2RunningRow();
  const completedRow = projectBridgeJobToJobRowState(
    makeDurableFrame("completed", {
      job: { eta_kind: "done" },
      progress: { total_kind: "exact", display_percent: 100, exact_percent: 100, eta_kind: "done", targets_known: 3, targets_done: 3 },
    }),
    { previousRow: gen2ForCompleted },
  );
  assert.equal(completedRow.progress.state, "succeeded");
  assert.equal(completedRow.progress.display_percent, 100);
  assert.equal(completedRow.progress.eta_kind, "done");
  assert.equal(completedRow.progress.rate_per_sec, null);
  assert.equal(completedRow.progress.eta_seconds, null);
  assert.equal(completedRow.progress.watermark.generation, 2);
  assert.equal(completedRow.targets["target-a"].status, "succeeded");
  assert.equal(completedRow.targets["target-a"].rate_per_sec, null);
  assert.equal(completedRow.targets["target-a"].eta_seconds, null);

  // 3) gen-2 running -> durable cancelled (omitted generation)
  const gen2ForCancelled = makeGen2RunningRow();
  const cancelledRow = projectBridgeJobToJobRowState(
    makeDurableFrame("cancelled", { progress: { total_kind: "exact", display_percent: 25 } }),
    { previousRow: gen2ForCancelled },
  );
  assert.equal(cancelledRow.progress.state, "cancelled");
  assert.equal(cancelledRow.progress.eta_kind, "unknown");
  assert.equal(cancelledRow.progress.rate_per_sec, null);
  assert.equal(cancelledRow.progress.eta_seconds, null);
  assert.equal(cancelledRow.progress.watermark.generation, 2);
  assert.equal(cancelledRow.targets["target-a"].status, "cancelled");
  assert.equal(cancelledRow.targets["target-a"].percent, 40, "cancelled target must keep observed percent, not invent 100%");

  // 4) gen-2 running -> durable failed (omitted generation)
  const gen2ForFailed = makeGen2RunningRow();
  const failedRow = projectBridgeJobToJobRowState(
    makeDurableFrame("failed", { progress: { total_kind: "exact", display_percent: 25 } }),
    { previousRow: gen2ForFailed },
  );
  assert.equal(failedRow.progress.state, "failed");
  assert.equal(failedRow.error_code, "upstream_502");
  assert.equal(failedRow.error_id, "err-502");
  assert.equal(failedRow.progress.rate_per_sec, null);
  assert.equal(failedRow.progress.eta_seconds, null);
  assert.equal(failedRow.progress.watermark.generation, 2);
  assert.equal(failedRow.targets["target-a"].status, "failed");
  assert.equal(failedRow.targets["target-a"].percent, 40, "failed target must keep observed percent, not invent 100%");
});

// ===========================================================================
// 20. Retired Observation Identities (A:20 -> B:1 -> delayed A:19)
// ===========================================================================

test("retiring superseded observation_id rejects delayed A:19 after A:20 -> B:1 at both job and target levels", () => {
  const MiB = 1024 * 1024;
  const makeJobObsFrame = ({ obsId, seq, percent, rateMiB, generation = 1, attempt = 1 }) => {
    const job = makeExactD01BridgeJob();
    job.percent = percent;
    job.speed_bps = rateMiB * MiB;
    job.progress.attempt = attempt;
    job.progress.generation = generation;
    job.progress.sequence = seq;
    job.progress.observation_id = obsId;
    job.progress.watermark = { attempt, generation, sequence: seq, stage_instance: 1, observation_id: obsId };
    job.progress.display_percent = percent;
    job.progress.exact_percent = percent;
    job.progress.rate_per_sec = rateMiB * MiB;
    assertExactBridgeJobStatusWire(job);
    return job;
  };

  // --- Job level: A:20 -> B:1 -> delayed A:19 ---
  const rowA20 = projectBridgeJobToJobRowState(makeJobObsFrame({ obsId: "obs-A", seq: 20, percent: 60, rateMiB: 4 }));
  assert.equal(rowA20.progress.watermark.observation_id, "obs-A");
  assert.equal(rowA20.progress.watermark.sequence, 20);
  assert.equal(rowA20.progress.display_percent, 60);

  const rowB1 = projectBridgeJobToJobRowState(
    makeJobObsFrame({ obsId: "obs-B", seq: 1, percent: 65, rateMiB: 6 }),
    { previousRow: rowA20 },
  );
  assert.equal(rowB1.progress.watermark.observation_id, "obs-B");
  assert.equal(rowB1.progress.watermark.sequence, 1);
  assert.equal(rowB1.progress.display_percent, 65);
  assert.equal(rowB1.progress.rate_per_sec, 6 * MiB);

  // Delayed A:19 within same (generation: 1, attempt: 1) MUST be rejected!
  const afterDelayedA19 = projectBridgeJobToJobRowState(
    makeJobObsFrame({ obsId: "obs-A", seq: 19, percent: 55, rateMiB: 2 }),
    { previousRow: rowB1 },
  );
  assert.equal(afterDelayedA19, rowB1, "Delayed retired obs-A:19 must NOT replace obs-B:1");
  assert.equal(afterDelayedA19.progress.watermark.observation_id, "obs-B");
  assert.equal(afterDelayedA19.progress.display_percent, 65);

  // Even higher sequence or generation carrying retired obs-A MUST be rejected!
  assert.equal(
    projectBridgeJobToJobRowState(makeJobObsFrame({ obsId: "obs-A", seq: 25, percent: 90, rateMiB: 9 }), { previousRow: rowB1 }),
    rowB1,
  );
  assert.equal(
    projectBridgeJobToJobRowState(makeJobObsFrame({ obsId: "obs-A", seq: 1, percent: 90, rateMiB: 9, generation: 2 }), { previousRow: rowB1 }),
    rowB1,
  );

  // Active obs-B CANNOT migrate across generations either!
  assert.equal(
    projectBridgeJobToJobRowState(makeJobObsFrame({ obsId: "obs-B", seq: 1, percent: 70, rateMiB: 7, generation: 2 }), { previousRow: rowB1 }),
    rowB1,
  );

  // Next valid frame on obs-B advances cleanly!
  const rowB2 = projectBridgeJobToJobRowState(
    makeJobObsFrame({ obsId: "obs-B", seq: 2, percent: 70, rateMiB: 7 }),
    { previousRow: rowB1 },
  );
  assert.equal(rowB2.progress.watermark.observation_id, "obs-B");
  assert.equal(rowB2.progress.watermark.sequence, 2);
  assert.equal(rowB2.progress.display_percent, 70);

  // --- Target level: A:20 -> B:1 -> delayed A:19 while parent job watermark advances normally ---
  const makeTargetObsFrame = ({ jobSeq, targetObsId, targetSeq, targetPercent, targetRateMiB, omitTargetA = false }) => {
    const job = makeJobObsFrame({ obsId: "job-main", seq: jobSeq, percent: 50, rateMiB: 10 });
    job.targets = [
      ...(omitTargetA
        ? []
        : [
          {
            ...job.targets[0],
            completed: targetPercent * MiB,
            percent: targetPercent,
            rate_per_sec: targetRateMiB * MiB,
            watermark: {
              attempt: 1,
              generation: 1,
              sequence: targetSeq,
              stage_instance: 10,
              observation_id: targetObsId,
            },
          },
        ]),
      {
        ...job.targets[1],
        completed: (60 + jobSeq) * MiB,
        percent: Math.min(95, 27 + jobSeq),
        watermark: {
          attempt: 1,
          generation: 1,
          sequence: jobSeq,
          stage_instance: 20,
          observation_id: "job-main",
        },
      },
    ];
    assertExactBridgeJobStatusWire(job);
    return job;
  };

  const tRow1 = projectBridgeJobToJobRowState(
    makeTargetObsFrame({ jobSeq: 20, targetObsId: "target-obs-A", targetSeq: 20, targetPercent: 40, targetRateMiB: 4 }),
  );
  assert.equal(tRow1.targets["target-a"].watermark.observation_id, "target-obs-A");
  assert.equal(tRow1.targets["target-a"].percent, 40);

  const tRow2 = projectBridgeJobToJobRowState(
    makeTargetObsFrame({ jobSeq: 21, targetObsId: "target-obs-B", targetSeq: 1, targetPercent: 55, targetRateMiB: 7 }),
    { previousRow: tRow1 },
  );
  assert.equal(tRow2.targets["target-a"].watermark.observation_id, "target-obs-B");
  assert.equal(tRow2.targets["target-a"].watermark.sequence, 1);
  assert.equal(tRow2.targets["target-a"].percent, 55);
  assert.equal(tRow2.targets["target-a"].rate_per_sec, 7 * MiB);

  // Delayed target-obs-A:19 MUST be rejected while sibling target-b advances cleanly!
  const tRow3 = projectBridgeJobToJobRowState(
    makeTargetObsFrame({ jobSeq: 22, targetObsId: "target-obs-A", targetSeq: 19, targetPercent: 35, targetRateMiB: 1 }),
    { previousRow: tRow2 },
  );
  assert.equal(tRow3.targets["target-a"].watermark.observation_id, "target-obs-B", "Delayed retired target-obs-A:19 must NOT replace target-obs-B:1");
  assert.equal(tRow3.targets["target-a"].watermark.sequence, 1);
  assert.equal(tRow3.targets["target-a"].percent, 55);
  assert.equal(tRow3.targets["target-a"].rate_per_sec, 7 * MiB);
  assert.equal(tRow3.targets["target-b"].watermark.sequence, 22, "Sibling target-b still advances normally");

  // Retired target observation_id stays remembered even across a partial update omitting target-a!
  const tRow4 = projectBridgeJobToJobRowState(
    makeTargetObsFrame({ jobSeq: 23, omitTargetA: true }),
    { previousRow: tRow3 },
  );
  assert.equal(tRow4.targets["target-a"].status, "unobserved");
  assert.equal(tRow4.targets["target-a"].rate_per_sec, null);

  const tRow5 = projectBridgeJobToJobRowState(
    makeTargetObsFrame({ jobSeq: 24, targetObsId: "target-obs-A", targetSeq: 19, targetPercent: 35, targetRateMiB: 1 }),
    { previousRow: tRow4 },
  );
  assert.equal(tRow5.targets["target-a"].watermark.observation_id, "target-obs-B", "Retired target-obs-A stays rejected after departure");
  assert.equal(tRow5.targets["target-a"].percent, 55);

  // Valid target-obs-B:2 updates target-a cleanly!
  const tRow6 = projectBridgeJobToJobRowState(
    makeTargetObsFrame({ jobSeq: 25, targetObsId: "target-obs-B", targetSeq: 2, targetPercent: 72, targetRateMiB: 9 }),
    { previousRow: tRow5 },
  );
  assert.equal(tRow6.targets["target-a"].status, "running");
  assert.equal(tRow6.targets["target-a"].watermark.observation_id, "target-obs-B");
  assert.equal(tRow6.targets["target-a"].watermark.sequence, 2);
  assert.equal(tRow6.targets["target-a"].percent, 72);
  assert.equal(tRow6.targets["target-a"].rate_per_sec, 9 * MiB);

  // Verify bounded retirement set (> 64 distinct IDs) keeps rejecting recent retired IDs without unbounded growth.
  let boundedRow = rowB2;
  for (let i = 1; i <= 70; i += 1) {
    boundedRow = projectBridgeJobToJobRowState(
      makeJobObsFrame({ obsId: `obs-rot-${i}`, seq: 1, percent: 70 + (i % 20), rateMiB: 5 }),
      { previousRow: boundedRow },
    );
  }
  assert.equal(boundedRow.progress.watermark.observation_id, "obs-rot-70");
  assert.equal(
    projectBridgeJobToJobRowState(
      makeJobObsFrame({ obsId: "obs-rot-69", seq: 99, percent: 10, rateMiB: 1 }),
      { previousRow: boundedRow },
    ),
    boundedRow,
    "Recently retired obs-rot-69 must stay rejected within the bounded 64-entry window",
  );
});

// ===========================================================================
// 21. Target Reconciliation: Sealed Publishing & Partial Departing Targets
// ===========================================================================

test("sealed publishing targets stay non-terminal and two departing targets with has_more_targets + 1 completion never invent permanent succeeded", () => {
  const MiB = 1024 * 1024;

  // --- Part A: `sealed: true` during active `publish` phase is NOT terminal `succeeded` ---
  const sealedPublishingJob = makeExactD01BridgeJob();
  sealedPublishingJob.progress.sequence = 10;
  sealedPublishingJob.progress.watermark.sequence = 10;
  sealedPublishingJob.targets = [
    {
      target_key: "target-a",
      name: "File A.jpg",
      media_kind: "image",
      phase: "publish",
      stage_instance: 11,
      unit: "bytes",
      completed: 100 * MiB,
      total: 100 * MiB,
      total_kind: "exact",
      percent: 99.0,
      rate_per_sec: 0,
      eta_kind: "estimating",
      eta_basis: "target",
      status: "running",
      waiting_reason: "estimating",
      bytes_retried: 0,
      sealed: true,
      projected: false,
      watermark: { attempt: 1, generation: 1, sequence: 10, stage_instance: 11, observation_id: "obs-d01-1" },
    },
  ];
  assertExactBridgeJobStatusWire(sealedPublishingJob);

  const sealedRow = projectBridgeJobToJobRowState(sealedPublishingJob);
  assert.equal(sealedRow.targets["target-a"].status, "running", "sealed publishing target MUST stay running, not succeeded");
  assert.equal(sealedRow.targets["target-a"].phase, "publish");
  assert.equal(sealedRow.targets["target-a"].sealed, true);
  assert.equal(sealedRow.targets["target-a"].projected, false);
  assert.equal(sealedRow.targets["target-a"].percent, 99);

  // Subsequent live publish frame updates cleanly!
  const sealedLiveUpdate = structuredClone(sealedPublishingJob);
  sealedLiveUpdate.progress.sequence = 11;
  sealedLiveUpdate.progress.watermark.sequence = 11;
  sealedLiveUpdate.targets[0].projected = true;
  sealedLiveUpdate.targets[0].watermark.sequence = 11;
  assertExactBridgeJobStatusWire(sealedLiveUpdate);
  const sealedProjectedRow = projectBridgeJobToJobRowState(sealedLiveUpdate, { previousRow: sealedRow });
  assert.equal(sealedProjectedRow.targets["target-a"].status, "running");
  assert.equal(sealedProjectedRow.targets["target-a"].projected, true);

  // Sealed publishing target CAN still fail during publish!
  const sealedFailedUpdate = structuredClone(sealedPublishingJob);
  sealedFailedUpdate.progress.sequence = 12;
  sealedFailedUpdate.progress.watermark.sequence = 12;
  sealedFailedUpdate.targets[0].status = "failed";
  sealedFailedUpdate.targets[0].phase = "failed";
  sealedFailedUpdate.targets[0].failure_label = "projection_conflict";
  delete sealedFailedUpdate.targets[0].rate_per_sec;
  delete sealedFailedUpdate.targets[0].eta_kind;
  delete sealedFailedUpdate.targets[0].waiting_reason;
  sealedFailedUpdate.targets[0].watermark.sequence = 12;
  assertExactBridgeJobStatusWire(sealedFailedUpdate);
  const sealedFailedRow = projectBridgeJobToJobRowState(sealedFailedUpdate, { previousRow: sealedRow });
  assert.equal(sealedFailedRow.targets["target-a"].status, "failed");
  assert.equal(sealedFailedRow.targets["target-a"].phase, "failed");
  assert.equal(sealedFailedRow.targets["target-a"].failure_label, "projection_conflict");
  assert.equal(sealedFailedRow.targets["target-a"].sealed, true);

  // Sealed publishing target is also marked stale on disconnect (not skipped as terminal!).
  const staleSealedState = markBridgeStateJobsStale(
    makeExactNativeD01BridgeSnapshot({ jobs: [sealedPublishingJob] }),
    "disconnected",
    1_700_000_099_000,
  );
  assert.equal(staleSealedState.jobs[0].targets[0].observation_stale, true);
  assert.equal(staleSealedState.jobs[0].targets[0].rate_per_sec, null);

  // --- Part B: Two departing active targets with `has_more_targets: true` and 1 completion ---
  const frame1 = makeExactD01BridgeJob();
  frame1.items_done = 0;
  frame1.items_total = 4;
  frame1.has_more_targets = true;
  frame1.next_target_cursor = "cursor-page-2";
  frame1.progress.targets_known = 4;
  frame1.progress.targets_done = 0;
  frame1.progress.sequence = 10;
  frame1.progress.watermark.sequence = 10;
  frame1.targets = [
    {
      ...frame1.targets[0],
      watermark: { attempt: 1, generation: 1, sequence: 10, stage_instance: 10, observation_id: "obs-d01-1" },
      stage_meters: [
        {
          phase: "transfer",
          unit: "bytes",
          stage_instance: 10,
          completed: 40 * MiB,
          total: 100 * MiB,
          total_kind: "exact",
          percent: 40.0,
          rate_per_sec: 4 * MiB,
          eta_seconds: 15,
          eta_kind: "exact",
          eta_basis: "target",
          waiting_reason: "none",
          bytes_retried: 0,
        },
      ],
    },
    {
      ...frame1.targets[1],
      watermark: { attempt: 1, generation: 1, sequence: 10, stage_instance: 20, observation_id: "obs-d01-1" },
      stage_meters: [
        {
          phase: "transfer",
          unit: "bytes",
          stage_instance: 20,
          completed: 60 * MiB,
          total: 220 * MiB,
          total_kind: "estimated",
          percent: 27.0,
          rate_per_sec: 8 * MiB,
          eta_seconds: 20,
          eta_kind: "estimated",
          eta_basis: "target",
          waiting_reason: "none",
          bytes_retried: 0,
        },
      ],
    },
  ];
  assertExactBridgeJobStatusWire(frame1);
  const row1 = projectBridgeJobToJobRowState(frame1);
  assert.equal(row1.targets["target-a"].status, "running");
  assert.equal(row1.targets["target-b"].status, "running");

  // Frame 2: BOTH target-a and target-b depart from `targets` with `has_more_targets: true`
  // and only 1 additional completion (`targets_done: 0 -> 1`).
  const frame2 = structuredClone(frame1);
  frame2.items_done = 1;
  frame2.has_more_targets = true;
  frame2.next_target_cursor = "cursor-page-3";
  frame2.progress.targets_done = 1;
  frame2.progress.sequence = 15;
  frame2.progress.watermark.sequence = 15;
  frame2.targets = [
    {
      target_key: "target-c",
      name: "File C.png",
      media_kind: "image",
      phase: "transfer",
      stage_instance: 30,
      unit: "bytes",
      completed: 12 * MiB,
      total: 80 * MiB,
      total_kind: "exact",
      percent: 15.0,
      rate_per_sec: 5 * MiB,
      eta_seconds: 14,
      eta_kind: "exact",
      eta_basis: "target",
      status: "running",
      waiting_reason: "none",
      bytes_retried: 0,
      watermark: { attempt: 1, generation: 1, sequence: 15, stage_instance: 30, observation_id: "obs-d01-1" },
    },
  ];
  assertExactBridgeJobStatusWire(frame2);
  const row2 = projectBridgeJobToJobRowState(frame2, { previousRow: row1 });

  // NEITHER target-a NOR target-b may be fabricated as permanent `succeeded` / 100%!
  for (const [key, expectedPct, expectedCompleted] of [
    ["target-a", 40, 40 * MiB],
    ["target-b", 27, 60 * MiB],
  ]) {
    const t = row2.targets[key];
    assert.notEqual(t.status, "succeeded", `${key} MUST NOT be fabricated as succeeded`);
    assert.equal(t.status, "unobserved", `${key} should be marked unconfirmed pending reconciliation`);
    assert.equal(t.phase, "transfer", `${key} MUST NOT invent phase=done`);
    assert.equal(t.sealed, false, `${key} MUST NOT fabricate sealed=true`);
    assert.equal(t.completed, expectedCompleted, `${key} keeps last observed completed bytes`);
    assert.equal(t.percent, expectedPct, `${key} MUST NOT fabricate 100%`);
    assert.equal(t.rate_per_sec, null, `${key} clears stale live speed`);
    assert.equal(t.eta_seconds, null, `${key} clears stale live ETA`);
    assert.equal(t.eta_kind, "unknown");
    assert.equal(t.stage_meters[0].rate_per_sec, null, `${key} stage meter clears stale speed`);
    assert.equal(t.stage_meters[0].eta_seconds, null, `${key} stage meter clears stale ETA`);
  }
  assert.equal(row2.targets["target-c"].status, "running");
  assert.equal(row2.targets["target-c"].percent, 15);

  // Frame 3: Subsequent live frame arrives for still-running target-b AND authoritative terminal
  // completion arrives for target-a — BOTH MUST be accepted cleanly!
  const frame3 = structuredClone(frame2);
  frame3.progress.sequence = 20;
  frame3.progress.watermark.sequence = 20;
  frame3.targets = [
    {
      target_key: "target-a",
      name: "File A.jpg",
      media_kind: "image",
      phase: "done",
      stage_instance: 10,
      unit: "bytes",
      completed: 100 * MiB,
      total: 100 * MiB,
      total_kind: "exact",
      percent: 100.0,
      eta_kind: "done",
      status: "completed",
      bytes_retried: 10 * MiB,
      sealed: true,
      projected: true,
    },
    {
      target_key: "target-b",
      name: "Video B.mp4",
      media_kind: "video",
      phase: "transfer",
      stage_instance: 20,
      unit: "bytes",
      completed: 150 * MiB,
      total: 220 * MiB,
      total_kind: "estimated",
      percent: 68.0,
      rate_per_sec: 8 * MiB,
      eta_seconds: 9,
      eta_kind: "estimated",
      eta_basis: "target",
      status: "running",
      waiting_reason: "none",
      bytes_retried: 0,
      watermark: { attempt: 1, generation: 1, sequence: 20, stage_instance: 20, observation_id: "obs-d01-1" },
    },
  ];
  assertExactBridgeJobStatusWire(frame3);
  const row3 = projectBridgeJobToJobRowState(frame3, { previousRow: row2 });

  assert.equal(row3.targets["target-b"].status, "running", "Unfinished target-b MUST accept subsequent live frame!");
  assert.equal(row3.targets["target-b"].completed, 150 * MiB);
  assert.equal(row3.targets["target-b"].percent, 68);
  assert.equal(row3.targets["target-b"].rate_per_sec, 8 * MiB);
  assert.equal(row3.targets["target-b"].eta_seconds, 9);
  assert.equal(row3.targets["target-b"].eta_kind, "estimated");

  assert.equal(row3.targets["target-a"].status, "succeeded");
  assert.equal(row3.targets["target-a"].phase, "done");
  assert.equal(row3.targets["target-a"].completed, 100 * MiB);
  assert.equal(row3.targets["target-a"].percent, 100);
  assert.equal(row3.targets["target-a"].rate_per_sec, null);
  assert.equal(row3.targets["target-a"].eta_seconds, null);
  assert.equal(row3.targets["target-a"].eta_kind, "done");
  assert.equal(row3.targets["target-a"].sealed, true);
});

// ===========================================================================
// 22. Multi-Stage Compact & Expanded Rendering (Popup + SidePanel Bundle DOM)
// ===========================================================================

test("rebuilt shared-panels-bundle.js renders 2 stage sections (download & write rate/ETA) and 3 target rows in BOTH Popup (compact) and SidePanel", async (t) => {
  const MiB = 1024 * 1024;
  const { flushSync, mountExtensionSharedPanels, PopupSharedJobsPanel, React, createRoot } =
    await loadSharedPanelsBundle();

  const wireJob = makeExactD01BridgeJob();
  wireJob.progress.stage_meters = [
    {
      phase: "download",
      unit: "bytes",
      stage_instance: 1,
      completed: 160 * MiB,
      total: 400 * MiB,
      total_kind: "exact",
      percent: 40.0,
      rate_per_sec: 16 * MiB,
      eta_seconds: 15,
      eta_kind: "exact",
      eta_basis: "download",
      waiting_reason: "none",
      bytes_retried: 0,
    },
    {
      phase: "write",
      unit: "bytes",
      stage_instance: 2,
      completed: 100 * MiB,
      total: 400 * MiB,
      total_kind: "exact",
      percent: 25.0,
      rate_per_sec: 10 * MiB,
      eta_seconds: 30,
      eta_kind: "exact",
      eta_basis: "write",
      waiting_reason: "none",
      bytes_retried: 4 * MiB,
    },
  ];
  const exactSnapshot = makeExactNativeD01BridgeSnapshot({ jobs: [wireJob] });
  assertExactBridgeStateSnapshotWire(exactSnapshot);

  const localStore = { nativeBrowserId: "01941234-5678-7abc-8def-0123456789c1" };
  const sw = await bootServiceWorkerInstance(t, {
    localStore,
    sessionStore: {},
    onNativeFrame(frame, port) {
      if (frame.type === "bridge_request" && frame.action?.kind === "get_bridge_state") {
        port.onMessage.emit({
          version: 1,
          type: "bridge_response",
          request_id: frame.request_id,
          result: { type: "bridge_state", state: structuredClone(exactSnapshot) },
        });
      }
    },
  });

  sw.initialPort.onMessage.emit({
    version: 1,
    type: "bridge_state",
    browser_id: localStore.nativeBrowserId,
    host_instance_id: "01941234-5678-7abc-8def-0123456789ff",
    sequence: 1,
    issued_at_ms: 1_700_000_005_000,
    expires_at_ms: 1_700_000_035_000,
    state: structuredClone(exactSnapshot),
  });

  for (const mode of ["popup", "sidepanel", "expanded"]) {
    const { doc, win } = installDomEnv(t, {
      search: mode === "sidepanel" ? "?view=sidepanel" : "",
    });
    const container = doc.createElement("div");
    container.id = mode === "sidepanel" ? "shared-rating-workspace-root" : "shared-jobs-activity-root";
    doc.body.appendChild(container);

    const uiApi = sw.createUiApi({
      senderUrl: `chrome-extension://${sw.extId}/popup.html${mode === "sidepanel" ? "?view=sidepanel" : ""}`,
    });

    let cleanup;
    let bridge;
    if (mode === "expanded") {
      bridge = createExtensionPanelBridge({ api: uiApi, isSidePanel: false });
      const root = createRoot(container);
      flushSync(() => {
        root.render(React.createElement(PopupSharedJobsPanel, { bridge, compact: false }));
      });
      cleanup = () => {
        flushSync(() => root.unmount());
        bridge.destroy();
      };
    } else {
      let mounted;
      flushSync(() => {
        mounted = mountExtensionSharedPanels({
          doc,
          win,
          api: uiApi,
          isSidePanel: mode === "sidepanel",
          syncInitial: false,
        });
      });
      bridge = mounted.bridge;
      cleanup = () => {
        flushSync(() => mounted.unmount());
      };
    }

    try {
      await bridge.resync({ reconnect: false });
      await flushMicrotasks();

      const progressRow = container.querySelector('[data-testid="progress-row"]');
      assert.ok(progressRow, `${mode}: renders ProgressRow`);

      const stageWrap = progressRow.querySelector('[data-testid="progress-stage-meters"]');
      assert.ok(stageWrap, `${mode}: renders stage meters container`);
      assert.equal(
        stageWrap.getAttribute("data-compact"),
        mode === "expanded" ? "false" : "true",
        `${mode}: preserves data-compact attribute`,
      );

      const stageNodes = progressRow.querySelectorAll('[data-testid="progress-stage-meter"]');
      assert.equal(stageNodes.length, 2, `${mode}: MUST render 2 stage sections (download & write), NOT 0`);
      assert.equal(stageNodes[0].getAttribute("data-stage-phase"), "download");
      assert.match(stageNodes[0].textContent, /download:.*16\.0 MiB\/s.*~15s/);
      assert.equal(stageNodes[1].getAttribute("data-stage-phase"), "write");
      assert.match(stageNodes[1].textContent, /write:.*10\.0 MiB\/s.*~30s/);
      assert.match(stageNodes[1].textContent, /Retried 4\.0 MiB/);

      clickElement(flushSync, progressRow.querySelector('[data-testid="progress-expand-toggle"]'));
      const targetRows = progressRow.querySelectorAll('[data-testid="progress-target-row"]');
      assert.equal(targetRows.length, 3, `${mode}: MUST render all 3 child target rows`);
      assert.match(targetRows[0].textContent, /File A\.jpg/);
      assert.match(targetRows[1].textContent, /Video B\.mp4/);
      assert.match(targetRows[2].textContent, /File C\.png/);
    } finally {
      cleanup();
    }
  }
});

// ===========================================================================
// 23. Paginated Target Loading (`load_more_targets`) — 2 Jobs × 256 Targets
// ===========================================================================

function makeHexTargetKey(jobTag, index) {
  const prefix = String(jobTag).padStart(8, "0");
  const suffix = index.toString(16).padStart(56, "0");
  return `${prefix}${suffix}`;
}

test("load_more_targets paginates 2 jobs x 256 targets across Popup & SidePanel with dedup, live tick preservation, reconnect reset/re-pagination, error isolation, and authoritative pause/resume", async (t) => {
  const MiB = 1024 * 1024;
  const { flushSync, mountExtensionSharedPanels } = await loadSharedPanelsBundle();

  const JOB1_ID = "01941234-5678-7abc-8def-111111111111"; // restartable subscription on local-node
  const JOB2_ID = "01941234-5678-7abc-8def-222222222222"; // one-shot UUID browser capture on nas-remote-1
  const ACTIVE_J1_INDEX = 200;
  const ACTIVE_J1_KEY = makeHexTargetKey("00000001", ACTIVE_J1_INDEX);

  const buildTargetList = (jobTag, count) =>
    Array.from({ length: count }, (_, idx) => {
      const targetKey = makeHexTargetKey(jobTag, idx);
      const isDone = idx < 10;
      return {
        target_key: targetKey,
        name: `job-${jobTag}-item-${String(idx).padStart(3, "0")}.jpg`,
        media_kind: "image",
        phase: isDone ? "done" : "queued",
        stage_instance: 0,
        unit: "bytes",
        completed: isDone ? 10 * MiB : 0,
        total: 10 * MiB,
        total_kind: "exact",
        percent: isDone ? 100.0 : 0.0,
        eta_kind: isDone ? "done" : "queued",
        eta_basis: "target",
        status: isDone ? "completed" : "pending",
        waiting_reason: isDone ? "none" : "queued",
        bytes_retried: 0,
        sealed: isDone,
        projected: isDone,
      };
    });

  const job1DurableTargets = buildTargetList("00000001", 256);
  const job2DurableTargets = buildTargetList("00000002", 256);

  const makeLiveActiveTarget200 = (seq, rateMiB) => ({
    target_key: ACTIVE_J1_KEY,
    name: ACTIVE_J1_KEY,
    media_kind: "other",
    phase: "transfer",
    stage_instance: 7,
    unit: "bytes",
    completed: 4 * MiB,
    total: 10 * MiB,
    total_kind: "exact",
    percent: 40.0,
    rate_per_sec: rateMiB * MiB,
    eta_seconds: 12,
    eta_kind: "exact",
    eta_basis: "target",
    status: "running",
    waiting_reason: "none",
    bytes_retried: 0,
    watermark: {
      attempt: 1,
      generation: 1,
      sequence: seq,
      stage_instance: 7,
      observation_id: "obs-pag-1",
    },
    stage_meters: [
      {
        phase: "transfer",
        unit: "bytes",
        stage_instance: 7,
        completed: 4 * MiB,
        total: 10 * MiB,
        total_kind: "exact",
        percent: 40.0,
        rate_per_sec: rateMiB * MiB,
        eta_seconds: 12,
        eta_kind: "exact",
        eta_basis: "target",
        waiting_reason: "none",
        bytes_retried: 0,
      },
    ],
  });

  // Initial truncated bridge snapshot:
  // - Job 1 (local-node): promoted live active target #200 + durable prefix 0..15, next_target_cursor = key(15)
  // - Job 2 (nas-remote-1): 32 KiB frame budget left 0 targets inline (`targets: []`), has_more_targets: true, next_target_cursor: null!
  const makeTruncatedSnapshot = (seq, activeRateMiB = 7.5) => {
    const snap = {
      host_connected: true,
      nodes: [
        {
          node_id: "local-node",
          label: "Local Mac",
          kind: "local",
          online: true,
          has_scheduler: false,
          route_modes: ["direct"],
          default_route_mode: "direct",
          plugins: [],
          ready_accounts: [],
        },
        {
          node_id: "nas-remote-1",
          label: "Studio NAS",
          kind: "remote",
          online: true,
          has_scheduler: true,
          route_modes: ["direct"],
          default_route_mode: "direct",
          plugins: [],
          ready_accounts: [],
        },
      ],
      preferences: { capture_target_node_id: "local-node", subscription_target_node_id: "nas-remote-1" },
      jobs: [
        {
          command_id: JOB1_ID,
          node_id: "local-node",
          provider: "media-sync",
          title: "Subscription 256-target run",
          state: "running",
          phase: "transfer",
          percent: 15,
          bytes_done: 384 * MiB,
          bytes_total: 2560 * MiB,
          speed_bps: Math.round(activeRateMiB * MiB),
          eta_seconds: 180,
          eta_kind: "exact",
          items_done: 10,
          items_total: 256,
          error_code: null,
          can_retry: false,
          can_cancel: true,
          can_pause: true,
          can_resume: false,
          local_date_type_path: null,
          updated_at_ms: 1_700_000_000_000 + seq * 1000,
          progress: {
            attempt: 1,
            sequence: seq,
            targets_final: true,
            estimated: false,
            source_bytes: null,
            source_total: null,
            source_estimated: false,
            error_id: null,
            generation: 1,
            stage_instance: 7,
            observation_id: "obs-pag-1",
            watermark: {
              attempt: 1,
              generation: 1,
              sequence: seq,
              stage_instance: 7,
              observation_id: "obs-pag-1",
            },
            total_kind: "exact",
            exact_percent: 15.0,
            display_percent: 15,
            rate_per_sec: activeRateMiB * MiB,
            eta_seconds: 180,
            eta_kind: "exact",
            eta_basis: "overall",
            waiting_reason: "none",
            targets_known: 256,
            targets_done: 10,
            last_sample_at_ms: 1_700_000_000_000 + seq * 1000,
          },
          targets: [makeLiveActiveTarget200(seq, activeRateMiB), ...job1DurableTargets.slice(0, 16)],
          has_more_targets: true,
          next_target_cursor: job1DurableTargets[15].target_key,
        },
        {
          command_id: JOB2_ID,
          node_id: "nas-remote-1",
          provider: "media-sync",
          title: "UUID one-shot capture 256-target run",
          state: "running",
          phase: "source_download",
          percent: 4,
          bytes_done: 100 * MiB,
          bytes_total: 2560 * MiB,
          speed_bps: 4 * MiB,
          eta_seconds: 600,
          eta_kind: "exact",
          items_done: 10,
          items_total: 256,
          error_code: null,
          can_retry: false,
          can_cancel: true,
          can_pause: false,
          can_resume: false,
          local_date_type_path: null,
          updated_at_ms: 1_700_000_000_000 + seq * 1000,
          progress: {
            attempt: 1,
            sequence: seq,
            targets_final: true,
            estimated: false,
            source_bytes: null,
            source_total: null,
            source_estimated: false,
            error_id: null,
            generation: 1,
            stage_instance: 3,
            observation_id: "obs-pag-2",
            watermark: {
              attempt: 1,
              generation: 1,
              sequence: seq,
              stage_instance: 3,
              observation_id: "obs-pag-2",
            },
            total_kind: "exact",
            exact_percent: 4.0,
            display_percent: 4,
            rate_per_sec: 4 * MiB,
            eta_seconds: 600,
            eta_kind: "exact",
            eta_basis: "overall",
            waiting_reason: "none",
            targets_known: 256,
            targets_done: 10,
            last_sample_at_ms: 1_700_000_000_000 + seq * 1000,
          },
          targets: [],
          has_more_targets: true,
        },
      ],
    };
    assertExactBridgeStateSnapshotWire(snap);
    return snap;
  };

  let currentSeq = 1;
  let currentBridgeState = makeTruncatedSnapshot(currentSeq);
  const loadTargetRequests = [];
  let holdNextLoadTargets = null;
  let failNextLoadTargetsCode = null;

  const localStore = { nativeBrowserId: "01941234-5678-7abc-8def-0123456789c2" };
  const sw = await bootServiceWorkerInstance(t, {
    localStore,
    sessionStore: {},
    onNativeFrame(frame, port) {
      if (frame.type !== "bridge_request") return;
      if (frame.action?.kind === "get_bridge_state") {
        port.onMessage.emit({
          version: 1,
          type: "bridge_response",
          request_id: frame.request_id,
          result: { type: "bridge_state", state: structuredClone(currentBridgeState) },
        });
        return;
      }
      if (frame.action?.kind === "load_job_targets") {
        // Enforce strict wire schema matching `BridgeAction::LoadJobTargets` (`deny_unknown_fields`)!
        assertOnlyAllowedKeys(
          frame.action,
          new Set(["kind", "node_id", "command_id", "cursor", "limit"]),
          "BridgeAction::LoadJobTargets",
        );
        loadTargetRequests.push(structuredClone(frame.action));

        const respondNow = () => {
          if (failNextLoadTargetsCode) {
            const code = failNextLoadTargetsCode;
            failNextLoadTargetsCode = null;
            port.onMessage.emit({
              version: 1,
              type: "bridge_response",
              request_id: frame.request_id,
              result: { type: "error", code },
            });
            return;
          }

          const { node_id, command_id, cursor, limit } = frame.action;
          const allTargets =
            node_id === "local-node" && command_id === JOB1_ID
              ? job1DurableTargets
              : node_id === "nas-remote-1" && command_id === JOB2_ID
                ? job2DurableTargets
                : null;
          if (!allTargets) {
            port.onMessage.emit({
              version: 1,
              type: "bridge_response",
              request_id: frame.request_id,
              result: { type: "error", code: "not_found" },
            });
            return;
          }

          // Simulate 32 KiB native frame truncation (max 29 targets per page, below limit 32/64!)
          const pageBudgetCount = Math.min(limit ?? 32, 29);
          const filtered = cursor
            ? allTargets.filter((item) => item.target_key > cursor)
            : allTargets;
          const page = filtered.slice(0, pageBudgetCount);
          const hasMore = filtered.length > page.length;
          const nextCursor = hasMore ? page[page.length - 1].target_key : undefined;

          port.onMessage.emit({
            version: 1,
            type: "bridge_response",
            request_id: frame.request_id,
            result: {
              type: "job_targets_page",
              node_id,
              command_id,
              targets: structuredClone(page),
              has_more_targets: hasMore,
              ...(nextCursor ? { next_target_cursor: nextCursor } : {}),
            },
          });
        };

        if (holdNextLoadTargets) {
          const resolver = holdNextLoadTargets;
          holdNextLoadTargets = null;
          resolver.then(respondNow);
        } else {
          respondNow();
        }
      }
    },
  });

  const pushStateToPort = (port, snap) => {
    currentBridgeState = snap;
    port.onMessage.emit({
      version: 1,
      type: "bridge_state",
      browser_id: localStore.nativeBrowserId,
      host_instance_id: "01941234-5678-7abc-8def-0123456789ff",
      sequence: currentSeq,
      issued_at_ms: 1_700_000_000_000 + currentSeq * 1000,
      expires_at_ms: 1_700_000_030_000 + currentSeq * 1000,
      state: structuredClone(snap),
    });
  };
  pushStateToPort(sw.initialPort, currentBridgeState);

  // Mount BOTH Popup AND SidePanel simultaneously against the same Service Worker!
  const popupDom = installDomEnv(t, { search: "" });
  const popupRoot = popupDom.doc.createElement("div");
  popupRoot.id = "shared-jobs-activity-root";
  popupDom.doc.body.appendChild(popupRoot);

  const sideDom = installDomEnv(t, { search: "?view=sidepanel" });
  const sideRoot = sideDom.doc.createElement("div");
  sideRoot.id = "shared-rating-workspace-root";
  sideDom.doc.body.appendChild(sideRoot);

  let popupMounted;
  let sideMounted;
  flushSync(() => {
    popupMounted = mountExtensionSharedPanels({
      doc: popupDom.doc,
      win: popupDom.win,
      api: sw.createUiApi({ senderUrl: `chrome-extension://${sw.extId}/popup.html` }),
      isSidePanel: false,
      syncInitial: false,
    });
    sideMounted = mountExtensionSharedPanels({
      doc: sideDom.doc,
      win: sideDom.win,
      api: sw.createUiApi({ senderUrl: `chrome-extension://${sw.extId}/popup.html?view=sidepanel` }),
      isSidePanel: true,
      syncInitial: false,
    });
  });

  try {
    await Promise.all([
      popupMounted.bridge.resync({ reconnect: false }),
      sideMounted.bridge.resync({ reconnect: false }),
    ]);
    await flushMicrotasks();

    // Verify authoritative pause/resume capabilities in BOTH Popup and SidePanel!
    for (const [label, root, mounted] of [
      ["Popup", popupRoot, popupMounted],
      ["SidePanel", sideRoot, sideMounted],
    ]) {
      const snap = mounted.bridge.stores.activity.getSnapshot();
      assert.equal(snap.jobs.length, 2, `${label}: sees both jobs`);
      assert.equal(snap.jobs[0].can_pause, true, `${label}: restartable Job 1 allows pause`);
      assert.equal(snap.jobs[0].can_resume, false);
      assert.equal(snap.jobs[1].can_pause, false, `${label}: one-shot UUID Job 2 suppresses pause`);
      assert.equal(snap.jobs[1].can_resume, false, `${label}: one-shot UUID Job 2 suppresses resume`);

      const rows = root.querySelectorAll('[data-testid="progress-row"]');
      assert.equal(rows.length, 2);
      assert.ok(rows[0].querySelector('[data-testid="progress-action-pause"]'), `${label}: Job 1 renders Pause`);
      assert.equal(rows[1].querySelector('[data-testid="progress-action-pause"]'), null, `${label}: Job 2 hides Pause`);
      assert.equal(rows[1].querySelector('[data-testid="progress-action-resume"]'), null, `${label}: Job 2 hides Resume`);

      // Expand BOTH jobs so DOM "Load more targets" buttons are rendered!
      clickElement(flushSync, rows[0].querySelector('[data-testid="progress-expand-toggle"]'));
      clickElement(flushSync, rows[1].querySelector('[data-testid="progress-expand-toggle"]'));
      assert.ok(rows[0].querySelector('[data-testid="progress-load-more-targets"]'), `${label}: Job 1 shows Load more button`);
      assert.ok(rows[1].querySelector('[data-testid="progress-load-more-targets"]'), `${label}: Job 2 shows Load more button`);
    }

    // 1) Duplicate concurrent fetch prevention for the same (node_id, run_command_id, cursor)!
    const gate = Promise.withResolvers();
    holdNextLoadTargets = gate.promise;
    const reqCountBeforeDedup = loadTargetRequests.length;
    const dupP1 = popupMounted.bridge.handleActivityIntent({
      kind: "load_more_targets",
      node_id: "local-node",
      workspace_id: "default",
      namespace: "import",
      run_command_id: JOB1_ID,
    });
    const dupP2 = popupMounted.bridge.handleActivityIntent({
      kind: "load_more_targets",
      node_id: "local-node",
      workspace_id: "default",
      namespace: "import",
      run_command_id: JOB1_ID,
    });
    await flushMicrotasks();
    assert.equal(
      loadTargetRequests.length - reqCountBeforeDedup,
      1,
      "Concurrent duplicate load_more_targets for same (node_id, command_id, cursor) MUST send only 1 native RPC",
    );
    gate.resolve();
    const [dupRes1, dupRes2] = await Promise.all([dupP1, dupP2]);
    assert.equal(dupRes1.ok, true);
    assert.equal(dupRes2.ok, true);
    assert.equal(dupRes2.deduplicated, true);
    assert.notEqual(dupRes1.error, "unknown_intent");

    // 2) Fail-closed invalid cursor validation NEVER hits native port!
    const reqCountBeforeInvalid = loadTargetRequests.length;
    const invalidCursorRes = await popupMounted.bridge.handleActivityIntent({
      kind: "load_more_targets",
      node_id: "local-node",
      run_command_id: JOB1_ID,
      cursor: "not-a-valid-64-hex-cursor",
    });
    assert.equal(invalidCursorRes.ok, false);
    assert.equal(invalidCursorRes.error.code, "invalid_argument");
    assert.equal(loadTargetRequests.length, reqCountBeforeInvalid, "Invalid cursor MUST NOT hit native port");

    // 3) Native host error response surfaces cleanly WITHOUT breaking native messaging port!
    failNextLoadTargetsCode = "node_offline";
    const transientErr = await popupMounted.bridge.handleActivityIntent({
      kind: "load_more_targets",
      node_id: "nas-remote-1",
      run_command_id: JOB2_ID,
    });
    assert.equal(transientErr.ok, false);
    assert.equal(transientErr.error.code, "node_offline");
    assert.equal(popupMounted.bridge.stores.connection.getSnapshot().phase, "connected", "Error must NOT break native port");

    // Helper to exhaust pagination for BOTH jobs in a given surface (Popup or SidePanel)
    // using real DOM button clicks interleaved with periodic live `bridge_state` ticks!
    const paginateBothJobsToCompletion = async (label, root, mounted, activePort) => {
      let guard = 0;
      while (guard < 40) {
        guard += 1;
        const rows = root.querySelectorAll('[data-testid="progress-row"]');
        const btn0 = rows[0].querySelector('[data-testid="progress-load-more-targets"]');
        const btn1 = rows[1].querySelector('[data-testid="progress-load-more-targets"]');
        if (!btn0 && !btn1) break;
        if (btn0) clickElement(flushSync, btn0);
        if (btn1) clickElement(flushSync, btn1);
        await flushMicrotasks();

        // Interleave a live periodic `bridge_state` tick mid-pagination carrying ONLY truncated page 1!
        if (guard === 3 || guard === 6) {
          currentSeq += 1;
          pushStateToPort(activePort, makeTruncatedSnapshot(currentSeq, 9.5));
          await flushMicrotasks();
        }
      }
      assert.ok(guard < 40, `${label}: pagination terminated cleanly within bounded pages`);

      // Push one MORE periodic truncated `bridge_state` tick AFTER full pagination to prove
      // `has_more_targets: false` and all 256 targets stay preserved!
      currentSeq += 1;
      pushStateToPort(activePort, makeTruncatedSnapshot(currentSeq, 11.0));
      await flushMicrotasks();

      const snap = mounted.bridge.stores.activity.getSnapshot();
      const j1 = snap.jobs.find((j) => j.run_command_id === JOB1_ID);
      const j2 = snap.jobs.find((j) => j.run_command_id === JOB2_ID);

      assert.equal(j1.has_more_targets, false, `${label}: Job 1 pagination exhausted`);
      assert.equal(j1.next_target_cursor, null);
      assert.equal(j2.has_more_targets, false, `${label}: Job 2 pagination exhausted`);
      assert.equal(j2.next_target_cursor, null);

      const expectedKeys1 = job1DurableTargets.map((item) => item.target_key);
      const expectedKeys2 = job2DurableTargets.map((item) => item.target_key);
      assert.deepEqual(
        Object.keys(j1.targets),
        expectedKeys1,
        `${label}: Job 1 MUST contain all 256 targets in exact order with zero skips & zero duplicates`,
      );
      assert.deepEqual(
        Object.keys(j2.targets),
        expectedKeys2,
        `${label}: Job 2 MUST contain all 256 targets in exact order with zero skips & zero duplicates`,
      );

      // Verify promoted live active target #200 preserved its live active rate/stage meters
      // AND gained its real durable display name from the durable page!
      const t200 = j1.targets[ACTIVE_J1_KEY];
      assert.equal(t200.name, `job-00000001-item-200.jpg`, `${label}: durable name merged onto active target #200`);
      assert.equal(t200.status, "running", `${label}: active target #200 stays running`);
      assert.equal(t200.rate_per_sec, 11.0 * MiB, `${label}: live active rate preserved across pagination & ticks`);
      assert.equal(t200.stage_meters.length, 1);

      // Verify DOM rendered all 256 target rows for each job and hid Load more buttons!
      const rows = root.querySelectorAll('[data-testid="progress-row"]');
      assert.equal(rows[0].querySelectorAll('[data-testid="progress-target-row"]').length, 256);
      assert.equal(rows[1].querySelectorAll('[data-testid="progress-target-row"]').length, 256);
      assert.equal(rows[0].querySelector('[data-testid="progress-load-more-targets"]'), null);
      assert.equal(rows[1].querySelector('[data-testid="progress-load-more-targets"]'), null);

      // Calling `load_more_targets` again when exhausted returns clean no-op (NEVER `unknown_intent`!).
      const noopRes = await mounted.bridge.handleActivityIntent({
        kind: "load_more_targets",
        node_id: "local-node",
        run_command_id: JOB1_ID,
      });
      assert.equal(noopRes.ok, true);
      assert.equal(noopRes.has_more_targets, false);
      assert.equal(noopRes.total_loaded, 256);
    };

    await paginateBothJobsToCompletion("Popup (initial)", popupRoot, popupMounted, sw.initialPort);
    await paginateBothJobsToCompletion("SidePanel (initial)", sideRoot, sideMounted, sw.initialPort);

    // 4) Disconnect -> Reconnect -> Clean pagination reset & full re-pagination of all 2 x 256 targets!
    sw.initialPort.onDisconnect.emit();
    await flushMicrotasks();
    assert.equal(popupMounted.bridge.stores.connection.getSnapshot().phase, "offline");
    assert.equal(sideMounted.bridge.stores.connection.getSnapshot().phase, "offline");

    // Reconnect native port & push fresh truncated snapshot -> pagination MUST reset cleanly!
    const reconnectedPort = await sw.triggerReconnectAlarm();
    currentSeq += 1;
    pushStateToPort(reconnectedPort, makeTruncatedSnapshot(currentSeq, 8.0));
    await flushMicrotasks();

    for (const [label, root, mounted] of [
      ["Popup (post-reconnect)", popupRoot, popupMounted],
      ["SidePanel (post-reconnect)", sideRoot, sideMounted],
    ]) {
      const snap = mounted.bridge.stores.activity.getSnapshot();
      const j1 = snap.jobs.find((j) => j.run_command_id === JOB1_ID);
      const j2 = snap.jobs.find((j) => j.run_command_id === JOB2_ID);
      assert.equal(j1.has_more_targets, true, `${label}: Job 1 pagination reset cleanly on reconnect`);
      assert.equal(j1.next_target_cursor, job1DurableTargets[15].target_key);
      assert.equal(Object.keys(j1.targets).length, 17, `${label}: Job 1 reset to fresh 16 durable + 1 active prefix`);
      assert.equal(j2.has_more_targets, true, `${label}: Job 2 pagination reset cleanly on reconnect`);
      assert.equal(j2.next_target_cursor, null);
      assert.equal(Object.keys(j2.targets).length, 0, `${label}: Job 2 reset to fresh 0-target truncated prefix`);

      // Re-paginate ALL 2 x 256 targets cleanly after reconnect!
      await paginateBothJobsToCompletion(label, root, mounted, reconnectedPort);
    }
  } finally {
    flushSync(() => {
      popupMounted?.unmount();
      sideMounted?.unmount();
    });
  }
});

// ============================================================================
// 24. Hash-ordered target growth (after exhaustion, mid-pagination, and mid-flight)
//     NEVER skips newly discovered targets sorting before `cursor` / `lastTargetKey`
// ============================================================================
test("extension pagination rescans cleanly when hash-ordered targets grow after exhaustion, mid-pagination, or mid-flight", async (t) => {
  const { flushSync, mountExtensionSharedPanels } = await import("../shared-panels-bundle.js");
  const MiB = 1024 * 1024;
  const makeHexKey = (prefix, index) => `${prefix}${String(index).padStart(8, "0")}${"0".repeat(48)}`;
  const makeDurableRow = (prefix, idx, labelPrefix) => ({
    target_key: makeHexKey(prefix, idx),
    name: `${labelPrefix}-${String(idx).padStart(3, "0")}.jpg`,
    media_kind: "image",
    phase: "queued",
    unit: "bytes",
    completed: 0,
    total: 512 * 1024,
    total_kind: "exact",
    percent: 0,
    status: "pending",
    waiting_reason: "queued",
    bytes_retried: 0,
  });

  // Job A tests post-exhaustion growth: starts with 255 targets (0..255 skipping #120),
  // then inserts #120 (which sorts between page 1 and `lastTargetKey` #255).
  const JOB_A = "job-growth-after-exhaust";
  const allTargetsA = Array.from({ length: 256 }, (_, idx) => makeDurableRow("aaaa0001", idx, "file-a"));
  let currentTargetsA = allTargetsA.filter((_, idx) => idx !== 120);
  const missingTargetA = allTargetsA[120];
  assert.equal(currentTargetsA.length, 255);

  // Job B tests mid-pagination growth: starts with 255 targets (0..255 skipping #80),
  // then inserts #80 while cursor sits at #128.
  const JOB_B = "job-growth-mid-pagination";
  const allTargetsB = Array.from({ length: 256 }, (_, idx) => makeDurableRow("bbbb0002", idx, "file-b"));
  let currentTargetsB = allTargetsB.filter((_, idx) => idx !== 80);
  const missingTargetB = allTargetsB[80];
  assert.equal(currentTargetsB.length, 255);

  // Job C tests mid-flight growth: starts with 255 targets (0..255 skipping #70),
  // inserts #70 while a `load_more_targets` RPC is in flight.
  const JOB_C = "job-growth-mid-flight";
  const allTargetsC = Array.from({ length: 256 }, (_, idx) => makeDurableRow("cccc0003", idx, "file-c"));
  let currentTargetsC = allTargetsC.filter((_, idx) => idx !== 70);
  const missingTargetC = allTargetsC[70];
  assert.equal(currentTargetsC.length, 255);

  const targetsByJob = () => ({
    [JOB_A]: currentTargetsA,
    [JOB_B]: currentTargetsB,
    [JOB_C]: currentTargetsC,
  });

  const makeJobSnapshot = (commandId, targetsList, seq) => {
    const page1 = targetsList.slice(0, 64);
    const hasMore = targetsList.length > 64;
    return {
      command_id: commandId,
      node_id: "local-node",
      provider: "media-sync",
      title: `Growth ${commandId}`,
      state: "running",
      phase: "transfer",
      percent: 45,
      bytes_done: 10 * MiB,
      bytes_total: 100 * MiB,
      speed_bps: 4 * MiB,
      eta_seconds: 22,
      eta_kind: "exact",
      items_done: 10,
      items_total: targetsList.length,
      error_code: null,
      can_retry: false,
      can_cancel: true,
      can_pause: true,
      can_resume: false,
      local_date_type_path: null,
      updated_at_ms: 1_700_000_010_000 + seq * 1000,
      progress: {
        attempt: 1,
        sequence: seq,
        targets_final: false,
        estimated: false,
        source_bytes: null,
        source_total: null,
        source_estimated: false,
        error_id: null,
        generation: 1,
        stage_instance: 1,
        observation_id: `obs-${commandId}`,
        watermark: { attempt: 1, generation: 1, sequence: seq, stage_instance: 1, observation_id: `obs-${commandId}` },
        total_kind: "exact",
        exact_percent: 45.0,
        display_percent: 45,
        rate_per_sec: 4 * MiB,
        eta_seconds: 22,
        eta_kind: "exact",
        eta_basis: "overall",
        waiting_reason: "none",
        targets_known: targetsList.length,
        targets_done: 10,
        last_sample_at_ms: 1_700_000_010_000 + seq * 1000,
      },
      targets: structuredClone(page1),
      has_more_targets: hasMore,
      ...(hasMore ? { next_target_cursor: page1[page1.length - 1].target_key } : {}),
    };
  };

  let seq = 1;
  const makeFullSnapshot = (s) => {
    const snap = {
      ...makeExactNativeD01BridgeSnapshot({
        jobs: [
          makeJobSnapshot(JOB_A, currentTargetsA, s),
          makeJobSnapshot(JOB_B, currentTargetsB, s),
          makeJobSnapshot(JOB_C, currentTargetsC, s),
        ],
      }),
      nodes: [
        {
          node_id: "local-node",
          display_name: "Local Node",
          online: true,
          is_local: true,
          can_capture: true,
          can_subscribe: true,
        },
      ],
    };
    assertExactBridgeStateSnapshotWire(snap);
    return snap;
  };

  let currentBridgeState = makeFullSnapshot(seq);
  let holdJobCPageFetch = false;
  let releaseJobCPageFetch = null;

  const localStore = { nativeBrowserId: "01941234-5678-7abc-8def-0123456789c3" };
  const sw = await bootServiceWorkerInstance(t, {
    localStore,
    sessionStore: {},
    onNativeFrame(frame, port) {
      if (frame.type !== "bridge_request") return;
      const action = frame.action;
      if (action?.kind === "get_bridge_state") {
        port.onMessage.emit({
          version: 1,
          type: "bridge_response",
          request_id: frame.request_id,
          result: { type: "bridge_state", state: structuredClone(currentBridgeState) },
        });
        return;
      }
      if (action?.kind === "load_job_targets") {
        const list = targetsByJob()[action.command_id];
        const limit = action.limit ?? 64;
        const cursor = action.cursor ?? null;
        const filtered = cursor ? list.filter((item) => item.target_key > cursor) : list;
        const page = filtered.slice(0, limit);
        const hasMore = filtered.length > limit;
        const emitResponse = () => {
          port.onMessage.emit({
            version: 1,
            type: "bridge_response",
            request_id: frame.request_id,
            result: {
              type: "job_targets_page",
              node_id: action.node_id,
              command_id: action.command_id,
              targets: structuredClone(page),
              has_more_targets: hasMore,
              ...(hasMore ? { next_target_cursor: page[page.length - 1].target_key } : {}),
            },
          });
        };
        if (action.command_id === JOB_C && holdJobCPageFetch) {
          holdJobCPageFetch = false;
          releaseJobCPageFetch = emitResponse;
          return;
        }
        emitResponse();
      }
    },
  });

  const pushTick = () => {
    seq += 1;
    currentBridgeState = makeFullSnapshot(seq);
    sw.initialPort.onMessage.emit({
      version: 1,
      type: "bridge_state",
      browser_id: localStore.nativeBrowserId,
      host_instance_id: "01941234-5678-7abc-8def-0123456789fe",
      sequence: seq,
      issued_at_ms: 1_700_000_010_000 + seq * 1000,
      expires_at_ms: 1_700_000_040_000 + seq * 1000,
      state: structuredClone(currentBridgeState),
    });
  };
  sw.initialPort.onMessage.emit({
    version: 1,
    type: "bridge_state",
    browser_id: localStore.nativeBrowserId,
    host_instance_id: "01941234-5678-7abc-8def-0123456789fe",
    sequence: seq,
    issued_at_ms: 1_700_000_010_000 + seq * 1000,
    expires_at_ms: 1_700_000_040_000 + seq * 1000,
    state: structuredClone(currentBridgeState),
  });

  const popupDom = installDomEnv(t, { search: "" });
  const popupRoot = popupDom.doc.createElement("div");
  popupRoot.id = "shared-jobs-activity-root";
  popupDom.doc.body.appendChild(popupRoot);

  let mounted;
  flushSync(() => {
    mounted = mountExtensionSharedPanels({
      doc: popupDom.doc,
      win: popupDom.win,
      api: sw.createUiApi({ senderUrl: `chrome-extension://${sw.extId}/popup.html` }),
      isSidePanel: false,
      syncInitial: false,
    });
  });

  try {
    await mounted.bridge.resync({ reconnect: false });
    await flushMicrotasks();

    const getJob = (id) => mounted.bridge.stores.activity.getSnapshot().jobs.find((j) => j.run_command_id === id);

    // --- Case 1: Post-exhaustion growth (255 -> 256 with File #120 inserted before lastTargetKey) ---
    let guard = 0;
    while (getJob(JOB_A).has_more_targets) {
      guard += 1;
      assert.ok(guard <= 10);
      const r = await mounted.bridge.handleActivityIntent({
        kind: "load_more_targets",
        node_id: "local-node",
        run_command_id: JOB_A,
      });
      assert.equal(r.ok, true);
      await flushMicrotasks();
    }
    assert.equal(Object.keys(getJob(JOB_A).targets).length, 255);
    assert.equal(getJob(JOB_A).has_more_targets, false);
    assert.equal(getJob(JOB_A).targets[missingTargetA.target_key], undefined);

    // Insert File #120 (sorts between page 1 tail #63 and old lastTargetKey #255) and push tick!
    currentTargetsA = [...allTargetsA];
    pushTick();
    await flushMicrotasks();

    // Growth MUST reset continuation cursor cleanly and reopen pagination without dropping already-loaded targets!
    assert.equal(getJob(JOB_A).has_more_targets, true, "post-exhaustion growth MUST reopen pagination");
    assert.equal(getJob(JOB_A).next_target_cursor, null, "growth MUST reset cursor to null for full hash-order rescan");
    assert.equal(Object.keys(getJob(JOB_A).targets).length, 255, "already-loaded 255 targets stay merged");

    guard = 0;
    while (getJob(JOB_A).has_more_targets) {
      guard += 1;
      assert.ok(guard <= 10);
      const r = await mounted.bridge.handleActivityIntent({
        kind: "load_more_targets",
        node_id: "local-node",
        run_command_id: JOB_A,
      });
      assert.equal(r.ok, true);
      await flushMicrotasks();
    }
    const keysA = Object.keys(getJob(JOB_A).targets);
    const missingA = allTargetsA.map((x) => x.target_key).filter((k) => !(k in getJob(JOB_A).targets));
    assert.deepEqual(missingA, [], "Job A MUST have zero missing targets after growth rescan (including File #120)");
    assert.deepEqual(keysA, allTargetsA.map((x) => x.target_key));
    assert.equal(getJob(JOB_A).targets[missingTargetA.target_key].name, "file-a-120.jpg");

    // --- Case 2: Mid-pagination growth (cursor at #128 -> insert File #80 sorting BEFORE cursor!) ---
    const page2B = await mounted.bridge.handleActivityIntent({
      kind: "load_more_targets",
      node_id: "local-node",
      run_command_id: JOB_B,
    });
    assert.equal(page2B.ok, true);
    assert.equal(Object.keys(getJob(JOB_B).targets).length, 128);
    assert.equal(getJob(JOB_B).has_more_targets, true);
    assert.equal(getJob(JOB_B).targets[missingTargetB.target_key], undefined);
    assert.ok(
      missingTargetB.target_key < getJob(JOB_B).next_target_cursor,
      "File #80 sorts strictly before current mid-pagination cursor",
    );

    // Insert File #80 mid-pagination and push live tick!
    currentTargetsB = [...allTargetsB];
    pushTick();
    await flushMicrotasks();

    assert.equal(getJob(JOB_B).has_more_targets, true);
    assert.equal(getJob(JOB_B).next_target_cursor, null, "mid-pagination growth MUST reset cursor to null");
    assert.equal(Object.keys(getJob(JOB_B).targets).length, 128, "already-loaded 128 targets stay merged");

    // Even a subsequent tick with unchanged count (256) MUST NOT advance cursor past null before rescan!
    pushTick();
    await flushMicrotasks();
    assert.equal(getJob(JOB_B).next_target_cursor, null, "subsequent unchanged tick must not skip rescan from page 1");

    guard = 0;
    while (getJob(JOB_B).has_more_targets) {
      guard += 1;
      assert.ok(guard <= 10);
      const r = await mounted.bridge.handleActivityIntent({
        kind: "load_more_targets",
        node_id: "local-node",
        run_command_id: JOB_B,
      });
      assert.equal(r.ok, true);
      await flushMicrotasks();
    }
    const missingB = allTargetsB.map((x) => x.target_key).filter((k) => !(k in getJob(JOB_B).targets));
    assert.deepEqual(missingB, [], "Job B MUST have zero missing targets after mid-pagination growth (including File #80)");
    assert.deepEqual(Object.keys(getJob(JOB_B).targets), allTargetsB.map((x) => x.target_key));
    assert.equal(getJob(JOB_B).targets[missingTargetB.target_key].name, "file-b-080.jpg");

    // --- Case 3: Growth arriving WHILE a load_more_targets RPC is in flight ---
    // Advance Job C to page 2 (cursor at #128), then start page 3 (held in flight).
    const page2C = await mounted.bridge.handleActivityIntent({
      kind: "load_more_targets",
      node_id: "local-node",
      run_command_id: JOB_C,
    });
    assert.equal(page2C.ok, true);
    assert.equal(Object.keys(getJob(JOB_C).targets).length, 128);

    holdJobCPageFetch = true;
    const inFlightPage3Promise = mounted.bridge.handleActivityIntent({
      kind: "load_more_targets",
      node_id: "local-node",
      run_command_id: JOB_C,
    });
    await flushMicrotasks();
    assert.equal(typeof releaseJobCPageFetch, "function", "page 3 fetch for Job C is held in flight");

    // While page 3 is in flight, insert File #70 (before page 3's start cursor) and push tick!
    currentTargetsC = [...allTargetsC];
    pushTick();
    await flushMicrotasks();

    // Now release the in-flight page 3 response!
    releaseJobCPageFetch();
    const page3Res = await inFlightPage3Promise;
    await flushMicrotasks();
    assert.equal(page3Res.ok, true);
    assert.equal(getJob(JOB_C).has_more_targets, true, "in-flight reply MUST preserve pending growth rescan");
    assert.equal(getJob(JOB_C).next_target_cursor, null, "in-flight reply MUST NOT clobber reset rescan cursor");

    guard = 0;
    while (getJob(JOB_C).has_more_targets) {
      guard += 1;
      assert.ok(guard <= 10);
      const r = await mounted.bridge.handleActivityIntent({
        kind: "load_more_targets",
        node_id: "local-node",
        run_command_id: JOB_C,
      });
      assert.equal(r.ok, true);
      await flushMicrotasks();
    }
    const missingC = allTargetsC.map((x) => x.target_key).filter((k) => !(k in getJob(JOB_C).targets));
    assert.deepEqual(missingC, [], "Job C MUST have zero missing targets after mid-flight growth (including File #70)");
    assert.deepEqual(Object.keys(getJob(JOB_C).targets), allTargetsC.map((x) => x.target_key));
    assert.equal(getJob(JOB_C).targets[missingTargetC.target_key].name, "file-c-070.jpg");
  } finally {
    flushSync(() => {
      mounted?.unmount();
    });
  }
});

// ===========================================================================
// 25. Shared @trove/panels Reuse, BatchSummaryCard Matrix, & Intent Hygiene
// ===========================================================================

test("panel-app.tsx imports & re-exports shared BatchSummaryCard from @trove/panels with zero duplicated card or removed intents", async () => {
  const panelAppSource = await readFile(new URL("../panel-app.tsx", import.meta.url), "utf8");
  const panelBridgeSource = await readFile(new URL("../panel-bridge.js", import.meta.url), "utf8");
  const bundleSource = await readFile(new URL("../shared-panels-bundle.js", import.meta.url), "utf8");
  const bundle = await loadSharedPanelsBundle();

  assert.match(
    panelAppSource,
    /import\s*\{[\s\S]*\bBatchSummaryCard\b[\s\S]*\}\s*from\s*"@trove\/panels"/,
    "panel-app.tsx must import shared BatchSummaryCard directly from @trove/panels",
  );
  assert.equal(
    panelAppSource.includes("ExtensionBatchSummaryCard"),
    false,
    "panel-app.tsx must not retain duplicated ExtensionBatchSummaryCard",
  );
  assert.equal(
    panelAppSource.includes("function resolveDistinctFileCount"),
    false,
    "panel-app.tsx must not duplicate resolveDistinctFileCount",
  );
  assert.equal(
    panelAppSource.includes("function resolveDistinctWorkCount"),
    false,
    "panel-app.tsx must not duplicate resolveDistinctWorkCount",
  );
  assert.equal(
    bundleSource.includes("ExtensionBatchSummaryCard"),
    false,
    "Rebuilt shared-panels-bundle.js must not contain ExtensionBatchSummaryCard",
  );
  assert.equal(typeof bundle.BatchSummaryCard, "function", "shared-panels-bundle.js must re-export BatchSummaryCard");
  assert.equal(
    typeof bundle.resolveDistinctBatchFileCount,
    "function",
    "shared-panels-bundle.js must re-export resolveDistinctBatchFileCount",
  );
  assert.equal(
    typeof bundle.resolveDistinctBatchWorkCount,
    "function",
    "shared-panels-bundle.js must re-export resolveDistinctBatchWorkCount",
  );

  // Verify removed unsupported intents are absent from panel-app.tsx, panel-bridge.js, and bundle.
  for (const [label, src] of [
    ["panel-app.tsx", panelAppSource],
    ["panel-bridge.js", panelBridgeSource],
    ["shared-panels-bundle.js", bundleSource],
  ]) {
    assert.equal(src.includes('"retry_job"'), false, `${label} must not reference removed retry_job intent`);
    assert.equal(src.includes('"delete_subscription"'), false, `${label} must not reference removed delete_subscription intent`);
    assert.doesNotMatch(src, /case\s+"refresh"\s*:/, `${label} must use apply_refresh instead of removed refresh intent`);
  }
});

test("shared BatchSummaryCard in Extension renders distinct Files vs Works, all statuses (ready, sync_lag, results_expired, missing_mapping, unowned), close button, and capability-gated Recheck & Open actions", async (t) => {
  const { doc, win } = installDomEnv(t, { search: "?view=sidepanel" });
  const { flushSync, mountExtensionSharedPanels } = await loadSharedPanelsBundle();

  const sideRoot = doc.createElement("div");
  sideRoot.id = "shared-rating-workspace-root";
  doc.body.appendChild(sideRoot);

  const localStore = { nativeBrowserId: "01941234-5678-7abc-8def-0123456790a1" };
  let recheckCalls = 0;
  let currentState = makeD01BridgeState({ extendedCapabilities: true });
  currentState.view_this_batch = {
    run_command_id: "job-matrix",
    coverage: "complete",
    status: "ready",
    processed_count: 7,
    added_projected_files: 5,
    updated_projected_files: 0,
    unchanged_count: 1,
    confirmed_skip_count: 1,
    skipped_count: 0,
    failed_count: 0,
    quarantined_count: 0,
    directory_count: 0,
    total_targets: 7,
    imported_file_total: 5,
    imported_work_total: 2,
    has_authoritative_summary: true,
    imported_file_ids: ["f1", "f2", "f3", "f4", "f5"],
    imported_work_ids: ["work-1", "work-2"],
    missing_mapping_targets: [],
    unowned_file_ids: [],
    sync_lag_file_ids: [],
    has_more: false,
  };

  const sw = await bootServiceWorkerInstance(t, {
    localStore,
    sessionStore: {},
    onNativeFrame(frame, port) {
      if (frame.type !== "bridge_request") return;
      if (frame.action?.kind === "get_bridge_state") {
        port.onMessage.emit({
          version: 1,
          type: "bridge_response",
          request_id: frame.request_id,
          result: { type: "bridge_state", state: structuredClone(currentState) },
        });
      } else if (frame.action?.kind === "recheck_batch_visibility") {
        recheckCalls += 1;
        port.onMessage.emit({
          version: 1,
          type: "bridge_response",
          request_id: frame.request_id,
          result: {
            type: "job_results",
            batch_summary: {
              ...currentState.view_this_batch,
              status: "ready",
              sync_lag_file_ids: [],
              unowned_file_ids: [],
            },
          },
        });
      }
    },
  });
  sw.initialPort.onMessage.emit({ version: 1, type: "bridge_state", state: structuredClone(currentState) });

  let mounted;
  flushSync(() => {
    mounted = mountExtensionSharedPanels({
      doc,
      win,
      api: sw.createUiApi({ senderUrl: `chrome-extension://${sw.extId}/popup.html?view=sidepanel` }),
      isSidePanel: true,
      syncInitial: false,
    });
  });

  try {
    await mounted.bridge.resync({ reconnect: false });
    await flushMicrotasks();

    // 1) Ready: distinct Files (5) vs Works (2), success badge, enabled Open button.
    const batchPanel = sideRoot.querySelector('[data-testid="view-this-batch-panel"]');
    assert.ok(batchPanel);
    assert.equal(batchPanel.getAttribute("data-batch-status"), "ready");
    assert.equal(sideRoot.querySelector('[data-testid="batch-status-badge"]').textContent, "ready");
    assert.equal(sideRoot.querySelector('[data-testid="batch-status-badge"]').getAttribute("data-tone"), "success");
    assert.equal(sideRoot.querySelector('[data-testid="batch-files-count"]').textContent, "Imported Files (distinct)5");
    assert.equal(sideRoot.querySelector('[data-testid="batch-works-count"]').textContent, "Imported Works (distinct)2");
    const openBtn = sideRoot.querySelector('[data-testid="batch-open-works-button"]');
    assert.ok(openBtn);
    assert.equal(openBtn.disabled, false);

    // 2) Capability gate on Open button: when library_panel is false while job_results is true,
    //    Open button renders disabled with explicit library_panel disabled reason!
    currentState = structuredClone(currentState);
    currentState.connection.capabilities.library_panel = false;
    sw.initialPort.onMessage.emit({ version: 1, type: "bridge_state", state: structuredClone(currentState) });
    await flushMicrotasks();
    const gatedOpenBtn = sideRoot.querySelector('[data-testid="batch-open-works-button"]');
    assert.ok(gatedOpenBtn);
    assert.equal(gatedOpenBtn.disabled, true);
    assert.match(gatedOpenBtn.getAttribute("data-disabled-reason"), /library_panel/);

    // Restore library_panel for subsequent statuses.
    currentState.connection.capabilities.library_panel = true;

    // 3) SyncLag: warning tone, recheck button enabled -> triggers recheck_batch_visibility RPC.
    currentState.view_this_batch = {
      ...currentState.view_this_batch,
      status: "sync_lag",
      sync_lag_file_ids: ["f4", "f5"],
    };
    sw.initialPort.onMessage.emit({ version: 1, type: "bridge_state", state: structuredClone(currentState) });
    await flushMicrotasks();
    assert.equal(sideRoot.querySelector('[data-testid="batch-status-badge"]').getAttribute("data-tone"), "warning");
    assert.ok(sideRoot.querySelector('[data-testid="batch-sync-lag-notice"]'));
    const recheckSyncBtn = sideRoot.querySelector('[data-testid="batch-recheck-sync-button"]');
    assert.ok(recheckSyncBtn);
    assert.equal(recheckSyncBtn.disabled, false);
    clickElement(flushSync, recheckSyncBtn);
    await flushMicrotasks();
    assert.equal(recheckCalls, 1, "Clicking Recheck local sync must dispatch recheck_batch_visibility RPC");

    // 4) Unowned: warning tone, batch-recheck-unowned-button capability-gated by job_results.
    currentState.view_this_batch = {
      ...currentState.view_this_batch,
      status: "unowned",
      imported_work_total: 0,
      imported_work_ids: [],
      unowned_file_ids: ["f1", "f2"],
    };
    currentState.connection.capabilities.job_results = false;
    sw.initialPort.onMessage.emit({ version: 1, type: "bridge_state", state: structuredClone(currentState) });
    await flushMicrotasks();
    assert.ok(sideRoot.querySelector('[data-testid="batch-unowned-notice"]'));
    const gatedUnownedBtn = sideRoot.querySelector('[data-testid="batch-recheck-unowned-button"]');
    assert.ok(gatedUnownedBtn);
    assert.equal(gatedUnownedBtn.disabled, true);
    assert.match(gatedUnownedBtn.getAttribute("data-disabled-reason"), /job_results/);

    currentState.connection.capabilities.job_results = true;
    sw.initialPort.onMessage.emit({ version: 1, type: "bridge_state", state: structuredClone(currentState) });
    await flushMicrotasks();
    const enabledUnownedBtn = sideRoot.querySelector('[data-testid="batch-recheck-unowned-button"]');
    assert.equal(enabledUnownedBtn.disabled, false);
    clickElement(flushSync, enabledUnownedBtn);
    await flushMicrotasks();
    assert.equal(recheckCalls, 2, "Clicking Recheck Works on unowned batch dispatches recheck_batch_visibility RPC");

    // 5) MissingMapping: error tone + alert notice.
    currentState.view_this_batch = {
      ...currentState.view_this_batch,
      status: "missing_mapping",
      missing_mapping_targets: ["target-missing-1"],
    };
    sw.initialPort.onMessage.emit({ version: 1, type: "bridge_state", state: structuredClone(currentState) });
    await flushMicrotasks();
    assert.equal(sideRoot.querySelector('[data-testid="batch-status-badge"]').getAttribute("data-tone"), "error");
    assert.ok(sideRoot.querySelector('[data-testid="batch-missing-mapping-notice"]'));

    // 6) ResultsExpired: error tone + alert notice.
    currentState.view_this_batch = {
      ...currentState.view_this_batch,
      coverage: "expired",
      status: "results_expired",
      imported_file_total: 0,
      imported_work_total: 0,
      imported_file_ids: [],
      imported_work_ids: [],
    };
    sw.initialPort.onMessage.emit({ version: 1, type: "bridge_state", state: structuredClone(currentState) });
    await flushMicrotasks();
    assert.equal(sideRoot.querySelector('[data-testid="batch-status-badge"]').getAttribute("data-tone"), "error");
    assert.ok(sideRoot.querySelector('[data-testid="batch-results-expired-notice"]'));

    // 7) Close button removes the batch summary panel cleanly.
    const closeBtn = sideRoot.querySelector('[data-testid="batch-close-button"]');
    assert.ok(closeBtn);
    clickElement(flushSync, closeBtn);
    await flushMicrotasks();
    assert.equal(sideRoot.querySelector('[data-testid="view-this-batch-panel"]'), null);
  } finally {
    flushSync(() => {
      mounted?.unmount();
    });
  }
});

test("upgraded ViewBrowserPanel row star picker, apply_refresh intent, ActionBarPanel read_only_ceiling, and retry via controlJob work end-to-end", async (t) => {
  const { doc, win } = installDomEnv(t, { search: "?view=sidepanel" });
  const { flushSync, mountExtensionSharedPanels } = await loadSharedPanelsBundle();

  const sideRoot = doc.createElement("div");
  sideRoot.id = "shared-rating-workspace-root";
  doc.body.appendChild(sideRoot);

  const localStore = { nativeBrowserId: "01941234-5678-7abc-8def-0123456790a2" };
  let bridgeState = makeD01BridgeState({ extendedCapabilities: true });
  bridgeState.jobs[0] = {
    ...bridgeState.jobs[0],
    state: "failed",
    phase: "failed",
    can_pause: false,
    can_resume: false,
    can_cancel: false,
    can_retry: true,
    error_id: "err-retry-1",
  };

  let resyncCount = 0;
  const ratingDispatches = [];
  const jobActionDispatches = [];

  const sw = await bootServiceWorkerInstance(t, {
    localStore,
    sessionStore: {},
    onNativeFrame(frame, port) {
      if (frame.type !== "bridge_request") return;
      if (frame.action?.kind === "get_bridge_state") {
        resyncCount += 1;
        port.onMessage.emit({
          version: 1,
          type: "bridge_response",
          request_id: frame.request_id,
          result: { type: "bridge_state", state: structuredClone(bridgeState) },
        });
      } else if (frame.action?.kind === "set_work_rating") {
        ratingDispatches.push(structuredClone(frame.action));
        const work = bridgeState.library.works.find((w) => w.work_id === frame.action.work_id);
        if (work) work.rating100 = frame.action.rating100;
        const confirmedVersion = [{ peer_id: "18446744073709551615", counter: 2 }];
        if (work) work.expected_version = confirmedVersion;
        port.onMessage.emit({
          version: 1,
          type: "bridge_response",
          request_id: frame.request_id,
          result: {
            type: "work_rating_updated",
            confirmed_version: confirmedVersion,
            new_rating100: frame.action.rating100,
            rating_cleared: false,
          },
        });
      } else if (frame.action?.kind === "clear_work_rating") {
        ratingDispatches.push(structuredClone(frame.action));
        const work = bridgeState.library.works.find((w) => w.work_id === frame.action.work_id);
        if (work) work.rating100 = null;
        const confirmedVersion = [{ peer_id: "18446744073709551615", counter: 3 }];
        if (work) work.expected_version = confirmedVersion;
        port.onMessage.emit({
          version: 1,
          type: "bridge_response",
          request_id: frame.request_id,
          result: {
            type: "work_rating_updated",
            confirmed_version: confirmedVersion,
            new_rating100: null,
            rating_cleared: true,
          },
        });
      } else if (frame.action?.kind === "job_action") {
        jobActionDispatches.push(structuredClone(frame.action));
        port.onMessage.emit({
          version: 1,
          type: "bridge_response",
          request_id: frame.request_id,
          result: {
            type: "job_updated",
            job: {
              ...bridgeState.jobs[0],
              command_id: "job-d01-retry-2",
              state: "running",
              phase: "transfer",
              can_retry: false,
              can_cancel: true,
            },
          },
        });
      }
    },
  });
  sw.initialPort.onMessage.emit({ version: 1, type: "bridge_state", state: structuredClone(bridgeState) });

  let mounted;
  flushSync(() => {
    mounted = mountExtensionSharedPanels({
      doc,
      win,
      api: sw.createUiApi({ senderUrl: `chrome-extension://${sw.extId}/popup.html?view=sidepanel` }),
      isSidePanel: true,
      syncInitial: false,
    });
  });

  try {
    await mounted.bridge.resync({ reconnect: false });
    await flushMicrotasks();

    // 1) Row-level work.rate star picker opens and dispatches OCC-protected set_work_rating & clear_work_rating.
    const rowRateBtn = sideRoot.querySelector('[data-testid="row-action-row-work-1-work.rate"]');
    assert.ok(rowRateBtn);
    clickElement(flushSync, rowRateBtn);
    assert.ok(sideRoot.querySelector('[data-testid="row-action-stars-row-work-1-work.rate"]'));
    clickElement(flushSync, sideRoot.querySelector('[data-testid="row-action-star-row-work-1-4"]'));
    await flushMicrotasks();
    assert.equal(ratingDispatches.length, 1);
    assert.equal(ratingDispatches[0].kind, "set_work_rating");
    assert.equal(ratingDispatches[0].work_id, "work-1");
    assert.equal(ratingDispatches[0].rating100, 80);
    assert.deepEqual(ratingDispatches[0].expected_version, [{ peer_id: "18446744073709551615", counter: 1 }]);

    // Undo button is enabled while writable; switching to read_only_ceiling disables Undo cleanly!
    const undoBtn = sideRoot.querySelector('[data-testid="rating-undo-button"]');
    assert.ok(undoBtn);
    assert.equal(undoBtn.disabled, false);

    bridgeState = structuredClone(bridgeState);
    bridgeState.library.read_only = true;
    sw.initialPort.onMessage.emit({ version: 1, type: "bridge_state", state: structuredClone(bridgeState) });
    await flushMicrotasks();
    assert.equal(mounted.bridge.stores.view.getSnapshot().read_only_ceiling, true);
    assert.equal(mounted.bridge.stores.actions.getSnapshot().read_only_ceiling, true);
    assert.equal(sideRoot.querySelector('[data-testid="rating-undo-button"]').disabled, true);
    assert.match(
      sideRoot.querySelector('[data-testid="rating-undo-button"]').getAttribute("data-disabled-reason"),
      /Read-only ceiling/i,
    );

    // Restore writable state and verify row picker Clear action.
    bridgeState.library.read_only = false;
    sw.initialPort.onMessage.emit({ version: 1, type: "bridge_state", state: structuredClone(bridgeState) });
    await flushMicrotasks();
    clickElement(flushSync, sideRoot.querySelector('[data-testid="row-action-row-work-1-work.rate"]'));
    clickElement(flushSync, sideRoot.querySelector('[data-testid="row-action-star-row-work-1-clear"]'));
    await flushMicrotasks();
    assert.equal(ratingDispatches.length, 2);
    assert.equal(ratingDispatches[1].kind, "clear_work_rating");
    assert.equal(ratingDispatches[1].work_id, "work-1");

    // 2) ViewIntent `apply_refresh` triggers resync while removed `refresh` is ignored.
    const beforeRefresh = resyncCount;
    await mounted.bridge.handleViewIntent({ kind: "refresh" });
    assert.equal(resyncCount, beforeRefresh, "Removed refresh intent must not trigger resync");
    await mounted.bridge.handleViewIntent({ kind: "apply_refresh" });
    assert.equal(resyncCount, beforeRefresh + 1, "apply_refresh intent must trigger resync");

    // 3) Removed `retry_job` ActivityIntent is rejected cleanly, while UI Retry button uses controlJob('retry').
    const removedRetryRes = await mounted.bridge.handleActivityIntent({
      kind: "retry_job",
      node_id: "nas-remote-1",
      run_command_id: "job-d01",
    });
    assert.equal(removedRetryRes.ok, false);
    assert.equal(removedRetryRes.error, "unknown_intent");
    assert.equal(jobActionDispatches.length, 0);

    const retryBtn = sideRoot.querySelector('[data-testid="progress-action-retry"]');
    assert.ok(retryBtn);
    assert.equal(retryBtn.disabled, false);
    clickElement(flushSync, retryBtn);
    await flushMicrotasks();
    assert.equal(jobActionDispatches.length, 1);
    assert.deepEqual(jobActionDispatches[0], {
      kind: "job_action",
      node_id: "nas-remote-1",
      command_id: "job-d01",
      job_action: "retry",
    });
  } finally {
    flushSync(() => {
      mounted?.unmount();
    });
  }
});

// ===========================================================================
// 26. Review Regressions: P1-1 OCC Conflict Reload, P1-2 Atomic Row Snapshot,
//     P1-4 Popup Batch Open Capability Gate
// ===========================================================================

test("P1-1: OCC conflict Reload in ActionBar & Inspector restores authoritative Host rating/version (40/v3) without historical settled_receipts clobbering it back to stale 80/v2", async (t) => {
  const { doc, win } = installDomEnv(t, { search: "?view=sidepanel" });
  const { flushSync, mountExtensionSharedPanels } = await loadSharedPanelsBundle();

  const sideRoot = doc.createElement("div");
  sideRoot.id = "shared-rating-workspace-root";
  doc.body.appendChild(sideRoot);

  const PEER = "18446744073709551615";
  const localStore = { nativeBrowserId: "01941234-5678-7abc-8def-0123456790b1" };
  const hostState = makeD01BridgeState({ extendedCapabilities: true });
  hostState.library.works = [
    {
      row_id: "row-work-1",
      work_id: "work-1",
      title: "Alpine Sunrise",
      source_provider: "trove.browser",
      media_count: 3,
      rating100: null,
      expected_version: [{ peer_id: PEER, counter: 1 }],
    },
  ];

  const ratingCalls = [];
  const sw = await bootServiceWorkerInstance(t, {
    localStore,
    sessionStore: {},
    onNativeFrame(frame, port) {
      if (frame.type !== "bridge_request") return;
      if (frame.action?.kind === "get_bridge_state") {
        port.onMessage.emit({
          version: 1,
          type: "bridge_response",
          request_id: frame.request_id,
          result: { type: "bridge_state", state: structuredClone(hostState) },
        });
        return;
      }
      if (frame.action?.kind === "set_work_rating") {
        ratingCalls.push(structuredClone(frame.action));
        const work = hostState.library.works[0];
        const expectedCounter = frame.action.expected_version?.[0]?.counter ?? null;
        const currentCounter = work.expected_version[0].counter;
        if (expectedCounter !== currentCounter) {
          port.onMessage.emit({
            version: 1,
            type: "bridge_response",
            request_id: frame.request_id,
            result: {
              type: "error",
              code: "conflict",
              message: `Expected v${expectedCounter}, server is at v${currentCounter}`,
            },
          });
          return;
        }
        const nextCounter = currentCounter + 1;
        work.rating100 = frame.action.rating100;
        work.expected_version = [{ peer_id: PEER, counter: nextCounter }];
        port.onMessage.emit({
          version: 1,
          type: "bridge_response",
          request_id: frame.request_id,
          result: {
            type: "work_rating_updated",
            confirmed_version: structuredClone(work.expected_version),
            new_rating100: work.rating100,
            rating_cleared: false,
          },
        });
      }
    },
  });
  sw.initialPort.onMessage.emit({ version: 1, type: "bridge_state", state: structuredClone(hostState) });

  const uiApi = sw.createUiApi({ senderUrl: `chrome-extension://${sw.extId}/popup.html?view=sidepanel` });
  let mounted;
  flushSync(() => {
    mounted = mountExtensionSharedPanels({
      doc,
      win,
      api: uiApi,
      isSidePanel: true,
      syncInitial: false,
    });
  });

  try {
    await mounted.bridge.resync({ reconnect: false });
    await flushMicrotasks();

    // 1) Local write succeeds: null/v1 -> 80/v2 (recorded in background.js settled_receipts!).
    clickElement(flushSync, sideRoot.querySelector('[data-testid="inspector-panel"] [data-star="4"]'));
    await flushMicrotasks();
    assert.equal(mounted.bridge.stores.inspector.getSnapshot().detail.rating100, 80);
    assert.deepEqual(
      mounted.bridge.stores.inspector.getSnapshot().detail.expected_version,
      [{ peer_id: PEER, counter: 2 }],
    );

    // 2) External writer updates Host to 40/v3 without pushing yet.
    hostState.library.works[0].rating100 = 40;
    hostState.library.works[0].expected_version = [{ peer_id: PEER, counter: 3 }];

    // 3) Local write with stale v2 hits OCC conflict!
    clickElement(flushSync, sideRoot.querySelector('[data-testid="inspector-panel"] [data-star="5"]'));
    await flushMicrotasks();
    assert.ok(sideRoot.querySelector('[data-testid="action-conflict-banner"]'));
    assert.ok(sideRoot.querySelector('[data-testid="action-conflict-reload"]'));
    assert.ok(sideRoot.querySelector('[data-testid="inspector-conflict-banner"]'));
    assert.ok(sideRoot.querySelector('[data-testid="inspector-conflict-reload-button"]'));

    // 4) Click ActionBar Reload -> MUST load authoritative 40/v3 and NOT be overwritten by historical 80/v2 settled_receipt!
    clickElement(flushSync, sideRoot.querySelector('[data-testid="action-conflict-reload"]'));
    await flushMicrotasks();

    assert.equal(mounted.bridge.stores.inspector.getSnapshot().detail.rating100, 40, "ActionBar Reload must restore live rating=40");
    assert.deepEqual(
      mounted.bridge.stores.inspector.getSnapshot().detail.expected_version,
      [{ peer_id: PEER, counter: 3 }],
      "ActionBar Reload must restore live expected_version=v3",
    );
    assert.equal(mounted.bridge.stores.view.getSnapshot().rows[0].current_rating100, 40);
    assert.deepEqual(mounted.bridge.stores.view.getSnapshot().rows[0].work_version, [{ peer_id: PEER, counter: 3 }]);
    assert.equal(
      sideRoot.querySelector('[data-testid="inspector-panel"] [data-testid="rating-label"]').textContent,
      "2 stars",
    );
    assert.equal(sideRoot.querySelector('[data-testid="action-conflict-banner"]'), null, "Reload dismisses resolved conflict banner");
    assert.equal(mounted.bridge.stores.actions.getSnapshot().latest_undo, null, "Stale v2 undo must not survive after authoritative v3 reload");

    // 5) Next write MUST send expected_version=v3 AND freeze previous_rating100=40 (so Undo restores 40)!
    clickElement(flushSync, sideRoot.querySelector('[data-testid="inspector-panel"] [data-star="5"]'));
    await flushMicrotasks();
    assert.deepEqual(ratingCalls.at(-1).expected_version, [{ peer_id: PEER, counter: 3 }]);
    assert.equal(ratingCalls.at(-1).rating100, 100);
    assert.equal(mounted.bridge.stores.actions.getSnapshot().latest_undo.restore_rating100, 40);
    assert.deepEqual(mounted.bridge.stores.inspector.getSnapshot().detail.expected_version, [{ peer_id: PEER, counter: 4 }]);

    // 6) Trigger a SECOND external conflict (Host moves to 60/v5) and click Inspector Reload!
    hostState.library.works[0].rating100 = 60;
    hostState.library.works[0].expected_version = [{ peer_id: PEER, counter: 5 }];
    clickElement(flushSync, sideRoot.querySelector('[data-testid="inspector-panel"] [data-star="1"]'));
    await flushMicrotasks();
    assert.ok(sideRoot.querySelector('[data-testid="inspector-conflict-reload-button"]'));

    clickElement(flushSync, sideRoot.querySelector('[data-testid="inspector-conflict-reload-button"]'));
    await flushMicrotasks();

    assert.equal(mounted.bridge.stores.inspector.getSnapshot().detail.rating100, 60, "Inspector Reload must restore live rating=60");
    assert.deepEqual(
      mounted.bridge.stores.inspector.getSnapshot().detail.expected_version,
      [{ peer_id: PEER, counter: 5 }],
      "Inspector Reload must restore live expected_version=v5",
    );
    assert.equal(sideRoot.querySelector('[data-testid="inspector-conflict-banner"]'), null);

    // Verify next write after Inspector Reload sends expected_version=v5 & previous_rating100=60!
    clickElement(flushSync, sideRoot.querySelector('[data-testid="inspector-panel"] [data-star="4"]'));
    await flushMicrotasks();
    assert.deepEqual(ratingCalls.at(-1).expected_version, [{ peer_id: PEER, counter: 5 }]);
    assert.equal(mounted.bridge.stores.actions.getSnapshot().latest_undo.restore_rating100, 60);

    // 7) Fresh reopened panel bridge receiving historical settled_receipts (80/v2, 100/v4) alongside
    //    authoritative Host snapshot (60/v5 or 80/v6) MUST NEVER regress to older receipt!
    hostState.library.works[0].rating100 = 20;
    hostState.library.works[0].expected_version = [{ peer_id: PEER, counter: 7 }];
    const freshBridge = createExtensionPanelBridge({ api: sw.createUiApi(), isSidePanel: true });
    try {
      await freshBridge.resync({ reconnect: false });
      assert.equal(freshBridge.stores.view.getSnapshot().rows[0].current_rating100, 20);
      assert.deepEqual(freshBridge.stores.view.getSnapshot().rows[0].work_version, [{ peer_id: PEER, counter: 7 }]);
    } finally {
      freshBridge.destroy();
    }
  } finally {
    flushSync(() => {
      mounted?.unmount();
    });
  }
});

test("P1-2: row-level work.rate atomically binds clicked row's expected_version AND previous_rating100 (79, null, 0) without mixing from an earlier candidate record", async (t) => {
  const { doc, win } = installDomEnv(t, { search: "?view=sidepanel" });
  const { flushSync, mountExtensionSharedPanels } = await loadSharedPanelsBundle();

  const sideRoot = doc.createElement("div");
  sideRoot.id = "shared-rating-workspace-root";
  doc.body.appendChild(sideRoot);

  const PEER = "18446744073709551615";
  const localStore = { nativeBrowserId: "01941234-5678-7abc-8def-0123456790b2" };
  const state = makeD01BridgeState({ extendedCapabilities: true });
  state.library.works = [
    // Row 0: multi-work file whose candidate records carry STALE ratings/versions for ALL three duplicate works!
    {
      row_id: "row-multi-stale",
      work_id: null,
      file_id: "file-shared",
      title: "Shared Multi-Work File",
      source_provider: "trove.browser",
      media_count: 1,
      rating100: null,
      candidates: [
        {
          work_id: "work-dup-79",
          work_title: "Duplicate 79 (stale candidate)",
          artifact_id: "art-1",
          binding_id: "bind-1",
          rating100: 20,
          expected_version: [{ peer_id: PEER, counter: 1 }],
        },
        {
          work_id: "work-dup-null",
          work_title: "Duplicate null (stale candidate)",
          artifact_id: "art-2",
          binding_id: "bind-2",
          rating100: 80,
          expected_version: [{ peer_id: PEER, counter: 1 }],
        },
        {
          work_id: "work-dup-zero",
          work_title: "Duplicate zero (stale candidate)",
          artifact_id: "art-3",
          binding_id: "bind-3",
          rating100: 60,
          expected_version: [{ peer_id: PEER, counter: 1 }],
        },
      ],
    },
    // Row 1: clicked row with historical rating100 = 79 at v4
    {
      row_id: "row-dup-79",
      work_id: "work-dup-79",
      title: "Duplicate Work 79",
      source_provider: "trove.browser",
      media_count: 2,
      rating100: 79,
      expected_version: [{ peer_id: PEER, counter: 4 }],
    },
    // Row 2: clicked row with explicit null (Unrated) at v2 (earlier candidate had 80/v1!)
    {
      row_id: "row-dup-null",
      work_id: "work-dup-null",
      title: "Duplicate Work Null",
      source_provider: "trove.browser",
      media_count: 2,
      rating100: null,
      expected_version: [{ peer_id: PEER, counter: 2 }],
    },
    // Row 3: clicked row with explicit historical 0 at v3 (earlier candidate had 60/v1!)
    {
      row_id: "row-dup-zero",
      work_id: "work-dup-zero",
      title: "Duplicate Work Zero",
      source_provider: "trove.browser",
      media_count: 2,
      rating100: 0,
      expected_version: [{ peer_id: PEER, counter: 3 }],
    },
  ];

  const ratingCalls = [];
  let versionSeq = 10;
  const sw = await bootServiceWorkerInstance(t, {
    localStore,
    sessionStore: {},
    onNativeFrame(frame, port) {
      if (frame.type !== "bridge_request") return;
      if (frame.action?.kind === "get_bridge_state") {
        port.onMessage.emit({
          version: 1,
          type: "bridge_response",
          request_id: frame.request_id,
          result: { type: "bridge_state", state: structuredClone(state) },
        });
        return;
      }
      if (frame.action?.kind === "set_work_rating" || frame.action?.kind === "clear_work_rating") {
        ratingCalls.push(structuredClone(frame.action));
        versionSeq += 1;
        const confirmedVersion = [{ peer_id: PEER, counter: versionSeq }];
        const isClear = frame.action.kind === "clear_work_rating";
        port.onMessage.emit({
          version: 1,
          type: "bridge_response",
          request_id: frame.request_id,
          result: {
            type: "work_rating_updated",
            confirmed_version: confirmedVersion,
            new_rating100: isClear ? null : frame.action.rating100,
            rating_cleared: isClear,
          },
        });
      }
    },
  });
  sw.initialPort.onMessage.emit({ version: 1, type: "bridge_state", state: structuredClone(state) });

  let mounted;
  flushSync(() => {
    mounted = mountExtensionSharedPanels({
      doc,
      win,
      api: sw.createUiApi({ senderUrl: `chrome-extension://${sw.extId}/popup.html?view=sidepanel` }),
      isSidePanel: true,
      syncInitial: false,
    });
  });

  try {
    await mounted.bridge.resync({ reconnect: false });
    await flushMicrotasks();

    // 1) Row-level Set on row-dup-79 (79/v4 vs stale candidate 20/v1):
    clickElement(flushSync, sideRoot.querySelector('[data-testid="row-action-row-dup-79-work.rate"]'));
    clickElement(flushSync, sideRoot.querySelector('[data-testid="row-action-star-row-dup-79-5"]'));
    await flushMicrotasks();

    assert.deepEqual(ratingCalls.at(-1).expected_version, [{ peer_id: PEER, counter: 4 }]);
    assert.equal(ratingCalls.at(-1).rating100, 100);
    const undo79 = mounted.bridge.stores.actions.getSnapshot().latest_undo;
    assert.equal(undo79.work_id, "work-dup-79");
    assert.equal(undo79.restore_rating100, 79, "Set must freeze clicked row's previous_rating100=79, NOT candidate's 20");

    // Undo restores exact 79!
    clickElement(flushSync, sideRoot.querySelector('[data-testid="rating-undo-button"]'));
    await flushMicrotasks();
    assert.equal(ratingCalls.at(-1).kind, "set_work_rating");
    assert.equal(ratingCalls.at(-1).work_id, "work-dup-79");
    assert.equal(ratingCalls.at(-1).rating100, 79);

    // 2) Row-level Clear on row-dup-79 after resetting row-multi-stale candidate to 20/v1 and row-dup-79 to 79/v4:
    await mounted.bridge.resync({ reconnect: false });
    await flushMicrotasks();
    clickElement(flushSync, sideRoot.querySelector('[data-testid="row-action-row-dup-79-work.rate"]'));
    clickElement(flushSync, sideRoot.querySelector('[data-testid="row-action-star-row-dup-79-clear"]'));
    await flushMicrotasks();
    assert.equal(ratingCalls.at(-1).kind, "clear_work_rating");
    assert.deepEqual(ratingCalls.at(-1).expected_version, [{ peer_id: PEER, counter: 4 }]);
    assert.equal(
      mounted.bridge.stores.actions.getSnapshot().latest_undo.restore_rating100,
      79,
      "Clear must freeze clicked row's previous_rating100=79, NOT candidate's 20",
    );

    // 3) Row-level Set on row-dup-null (null/v2 vs stale candidate 80/v1):
    clickElement(flushSync, sideRoot.querySelector('[data-testid="row-action-row-dup-null-work.rate"]'));
    clickElement(flushSync, sideRoot.querySelector('[data-testid="row-action-star-row-dup-null-3"]'));
    await flushMicrotasks();
    assert.deepEqual(ratingCalls.at(-1).expected_version, [{ peer_id: PEER, counter: 2 }]);
    assert.equal(
      mounted.bridge.stores.actions.getSnapshot().latest_undo.restore_rating100,
      null,
      "Explicit null rating100 must NOT fall back to candidate's 80",
    );
    clickElement(flushSync, sideRoot.querySelector('[data-testid="rating-undo-button"]'));
    await flushMicrotasks();
    assert.equal(ratingCalls.at(-1).kind, "clear_work_rating", "Undo of null rating dispatches clear_work_rating");

    // 4) Row-level Set on row-dup-zero (0/v3 vs stale candidate 60/v1):
    clickElement(flushSync, sideRoot.querySelector('[data-testid="row-action-row-dup-zero-work.rate"]'));
    clickElement(flushSync, sideRoot.querySelector('[data-testid="row-action-star-row-dup-zero-4"]'));
    await flushMicrotasks();
    assert.deepEqual(ratingCalls.at(-1).expected_version, [{ peer_id: PEER, counter: 3 }]);
    assert.equal(
      mounted.bridge.stores.actions.getSnapshot().latest_undo.restore_rating100,
      0,
      "Explicit historical 0 rating100 must NOT be treated as null or fall back to candidate's 60",
    );
    clickElement(flushSync, sideRoot.querySelector('[data-testid="rating-undo-button"]'));
    await flushMicrotasks();
    assert.equal(ratingCalls.at(-1).kind, "set_work_rating");
    assert.equal(ratingCalls.at(-1).rating100, 0, "Undo restores exact historical 0");
  } finally {
    flushSync(() => {
      mounted?.unmount();
    });
  }
});

test("P1-4: Popup BatchSummaryCard disables Open-in-library when Library tab is hidden (no silent no-op) while preserving all batch statuses & capability-gated Recheck", async (t) => {
  const { doc, win } = installDomEnv(t, { search: "" });
  const { flushSync, mountExtensionSharedPanels } = await loadSharedPanelsBundle();

  // Mirror real Popup DOM: hidden #tab-btn-library, mounted #shared-jobs-activity-root, NO SidePanelWorkspace.
  const libraryTabBtn = doc.createElement("button");
  libraryTabBtn.id = "tab-btn-library";
  libraryTabBtn.hidden = true;
  doc.body.appendChild(libraryTabBtn);

  const jobsRoot = doc.createElement("div");
  jobsRoot.id = "shared-jobs-activity-root";
  doc.body.appendChild(jobsRoot);

  const localStore = { nativeBrowserId: "01941234-5678-7abc-8def-0123456790b4" };
  let recheckCalls = 0;
  let currentState = makeD01BridgeState({ extendedCapabilities: true });
  currentState.view_this_batch = {
    run_command_id: "job-popup-batch",
    coverage: "complete",
    status: "ready",
    processed_count: 5,
    added_projected_files: 5,
    updated_projected_files: 0,
    unchanged_count: 0,
    confirmed_skip_count: 0,
    skipped_count: 0,
    failed_count: 0,
    quarantined_count: 0,
    directory_count: 0,
    total_targets: 5,
    imported_file_total: 5,
    imported_work_total: 2,
    has_authoritative_summary: true,
    imported_file_ids: ["pf1", "pf2", "pf3", "pf4", "pf5"],
    imported_work_ids: ["work-1", "work-2"],
    missing_mapping_targets: [],
    unowned_file_ids: [],
    sync_lag_file_ids: [],
    has_more: false,
  };

  const sw = await bootServiceWorkerInstance(t, {
    localStore,
    sessionStore: {},
    onNativeFrame(frame, port) {
      if (frame.type !== "bridge_request") return;
      if (frame.action?.kind === "get_bridge_state") {
        port.onMessage.emit({
          version: 1,
          type: "bridge_response",
          request_id: frame.request_id,
          result: { type: "bridge_state", state: structuredClone(currentState) },
        });
      } else if (frame.action?.kind === "recheck_batch_visibility") {
        recheckCalls += 1;
        port.onMessage.emit({
          version: 1,
          type: "bridge_response",
          request_id: frame.request_id,
          result: {
            type: "job_results",
            batch_summary: { ...currentState.view_this_batch, status: "ready", sync_lag_file_ids: [], unowned_file_ids: [] },
          },
        });
      }
    },
  });
  sw.initialPort.onMessage.emit({ version: 1, type: "bridge_state", state: structuredClone(currentState) });

  let mounted;
  flushSync(() => {
    mounted = mountExtensionSharedPanels({
      doc,
      win,
      api: sw.createUiApi({ senderUrl: `chrome-extension://${sw.extId}/popup.html` }),
      isSidePanel: false,
      syncInitial: false,
    });
  });

  try {
    await mounted.bridge.resync({ reconnect: false });
    await flushMicrotasks();

    // 1) Popup `ready` batch: distinct Files (5) vs Works (2), Open-in-library MUST be disabled with Side Panel guidance!
    assert.equal(jobsRoot.querySelector('[data-testid="batch-files-count"]').textContent, "Imported Files (distinct)5");
    assert.equal(jobsRoot.querySelector('[data-testid="batch-works-count"]').textContent, "Imported Works (distinct)2");
    const popupOpenBtn = jobsRoot.querySelector('[data-testid="batch-open-works-button"]');
    assert.ok(popupOpenBtn);
    assert.equal(popupOpenBtn.disabled, true, "Popup Open-in-library must be disabled when Library tab is hidden");
    assert.equal(popupOpenBtn.getAttribute("data-capability-allowed"), "false");
    assert.match(popupOpenBtn.getAttribute("data-disabled-reason"), /Side Panel/i);
    clickElement(flushSync, popupOpenBtn);
    assert.equal(mounted.bridge.stores.meta.getSnapshot().batchFilterWorkIds, null, "Clicking disabled Popup Open button must not mutate batch filter");

    // 2) Popup `library_panel: false` surfaces missing library_panel reason on Open button.
    currentState = structuredClone(currentState);
    currentState.connection.capabilities.library_panel = false;
    sw.initialPort.onMessage.emit({ version: 1, type: "bridge_state", state: structuredClone(currentState) });
    await flushMicrotasks();
    assert.equal(jobsRoot.querySelector('[data-testid="batch-open-works-button"]').disabled, true);
    assert.match(jobsRoot.querySelector('[data-testid="batch-open-works-button"]').getAttribute("data-disabled-reason"), /library_panel/);

    // 3) Popup `sync_lag` & `unowned` Recheck buttons stay enabled when job_results=true and gate when job_results=false!
    currentState.connection.capabilities.library_panel = true;
    currentState.view_this_batch = {
      ...currentState.view_this_batch,
      status: "sync_lag",
      sync_lag_file_ids: ["pf5"],
    };
    sw.initialPort.onMessage.emit({ version: 1, type: "bridge_state", state: structuredClone(currentState) });
    await flushMicrotasks();
    const syncRecheck = jobsRoot.querySelector('[data-testid="batch-recheck-sync-button"]');
    assert.equal(syncRecheck.disabled, false);
    clickElement(flushSync, syncRecheck);
    await flushMicrotasks();
    assert.equal(recheckCalls, 1);

    currentState.view_this_batch = {
      ...currentState.view_this_batch,
      status: "unowned",
      imported_work_total: 0,
      imported_work_ids: [],
      unowned_file_ids: ["pf1"],
    };
    currentState.connection.capabilities.job_results = false;
    sw.initialPort.onMessage.emit({ version: 1, type: "bridge_state", state: structuredClone(currentState) });
    await flushMicrotasks();
    assert.equal(jobsRoot.querySelector('[data-testid="batch-recheck-unowned-button"]').disabled, true);

    // 4) Popup `missing_mapping`, `results_expired`, and Close button all work cleanly.
    currentState.view_this_batch = {
      ...currentState.view_this_batch,
      status: "missing_mapping",
      missing_mapping_targets: ["t-1"],
    };
    sw.initialPort.onMessage.emit({ version: 1, type: "bridge_state", state: structuredClone(currentState) });
    await flushMicrotasks();
    assert.ok(jobsRoot.querySelector('[data-testid="batch-missing-mapping-notice"]'));

    currentState.view_this_batch = {
      ...currentState.view_this_batch,
      coverage: "expired",
      status: "results_expired",
    };
    sw.initialPort.onMessage.emit({ version: 1, type: "bridge_state", state: structuredClone(currentState) });
    await flushMicrotasks();
    assert.ok(jobsRoot.querySelector('[data-testid="batch-results-expired-notice"]'));

    clickElement(flushSync, jobsRoot.querySelector('[data-testid="batch-close-button"]'));
    await flushMicrotasks();
    assert.equal(jobsRoot.querySelector('[data-testid="view-this-batch-panel"]'), null);
  } finally {
    flushSync(() => {
      mounted?.unmount();
    });
  }
});

test("PopupSharedJobsPanel renders readable titles, origin/provider badges, and instant All/Active/Captures/Subscriptions/Failed filters", async (t) => {
  const { flushSync, mountExtensionSharedPanels } = await loadSharedPanelsBundle();
  const JOB_ACTIVE_SUB = "01a29999-0000-7000-8000-000000000004";
  const JOB_DONE_CAP = "01a29999-0000-7000-8000-000000000003";
  const JOB_FAILED_CAP = "01a29999-0000-7000-8000-000000000002";
  const JOB_DONE_SUB = "01a29999-0000-7000-8000-000000000001";

  const makeWireJob = ({ command_id, provider, title, origin, state, phase, bytes_done }) => {
    const job = {
      command_id,
      node_id: "nas-remote-1",
      provider,
      title,
      origin,
      state,
      phase,
      percent: state === "completed" ? 100 : state === "running" ? 50 : null,
      bytes_done,
      bytes_total: state === "running" ? bytes_done * 2 : null,
      speed_bps: state === "running" ? 1024 * 1024 : null,
      ...(state === "running" ? { eta_seconds: 10, eta_kind: "exact" } : {}),
      items_done: state === "completed" ? 5 : 1,
      items_total: 5,
      error_code: state === "failed" ? "Provider" : null,
      can_retry: state === "failed",
      can_cancel: state === "running",
      can_pause: state === "running",
      can_resume: false,
      local_date_type_path: null,
      updated_at_ms: 1_760_000_000_000,
      progress: {
        attempt: 1,
        sequence: 1,
        targets_final: state !== "running",
        estimated: false,
        source_bytes: null,
        source_total: null,
        source_estimated: false,
        error_id: null,
        generation: state === "running" ? 1 : null,
        stage_instance: null,
        observation_id: state === "running" ? `obs-${command_id}` : null,
        ...(state === "running"
          ? {
            watermark: { attempt: 1, generation: 1, sequence: 1, stage_instance: 0, observation_id: `obs-${command_id}` },
          }
          : {}),
        total_kind: state === "failed" ? "unknown" : "exact",
        exact_percent: state === "completed" ? 100 : state === "running" ? 50 : null,
        display_percent: state === "completed" ? 100 : state === "running" ? 50 : null,
        rate_per_sec: state === "running" ? 1024 * 1024 : null,
        ...(state === "running" ? { eta_seconds: 10, eta_kind: "exact" } : {}),
        eta_basis: null,
        waiting_reason: "none",
        bytes_retried: 0,
        observation_stale: false,
        targets_known: 5,
        targets_done: state === "completed" ? 5 : 1,
        last_sample_at_ms: 1_760_000_000_000,
        stage_meters: [],
      },
      targets: [],
      has_more_targets: false,
      next_target_cursor: null,
    };
    assertExactBridgeJobStatusWire(job);
    return job;
  };

  const bridgeJobs = [
    makeWireJob({
      command_id: JOB_ACTIVE_SUB,
      provider: "trove.alpha",
      title: "Creator Alpha Studio",
      origin: "subscription",
      state: "running",
      phase: "source_download",
      bytes_done: 2_000_000,
    }),
    makeWireJob({
      command_id: JOB_DONE_CAP,
      provider: "trove.browser",
      title: "Captured Gallery Vol. 1",
      origin: "capture",
      state: "completed",
      phase: "done",
      bytes_done: 5_000_000,
    }),
    makeWireJob({
      command_id: JOB_FAILED_CAP,
      provider: "trove.browser",
      title: "Broken Media Page",
      origin: "capture",
      state: "failed",
      phase: "failed",
      bytes_done: 0,
    }),
    makeWireJob({
      command_id: JOB_DONE_SUB,
      provider: "trove.beta",
      title: "Creator Beta Feed",
      origin: "subscription",
      state: "completed",
      phase: "done",
      bytes_done: 8_000_000,
    }),
  ];

  const exactSnapshot = makeExactNativeD01BridgeSnapshot({ jobs: bridgeJobs });
  assertExactBridgeStateSnapshotWire(exactSnapshot);

  const localStore = { nativeBrowserId: "01941234-5678-7abc-8def-0123456789c2" };
  const sw = await bootServiceWorkerInstance(t, {
    localStore,
    sessionStore: {},
    onNativeFrame(frame, port) {
      if (frame.type === "bridge_request" && frame.action?.kind === "get_bridge_state") {
        port.onMessage.emit({
          version: 1,
          type: "bridge_response",
          request_id: frame.request_id,
          result: { type: "bridge_state", state: structuredClone(exactSnapshot) },
        });
      }
    },
  });

  sw.initialPort.onMessage.emit({
    version: 1,
    type: "bridge_state",
    browser_id: localStore.nativeBrowserId,
    host_instance_id: "01941234-5678-7abc-8def-0123456789f2",
    sequence: 1,
    issued_at_ms: 1_760_000_005_000,
    expires_at_ms: 1_760_000_035_000,
    state: structuredClone(exactSnapshot),
  });

  const { doc, win } = installDomEnv(t, { search: "" });
  const container = doc.createElement("div");
  container.id = "shared-jobs-activity-root";
  doc.body.appendChild(container);
  const uiApi = sw.createUiApi({
    senderUrl: `chrome-extension://${sw.extId}/popup.html`,
  });

  let mounted;
  flushSync(() => {
    mounted = mountExtensionSharedPanels({
      doc,
      win,
      api: uiApi,
      isSidePanel: false,
      syncInitial: false,
    });
  });

  try {
    await mounted.bridge.resync({ reconnect: false });
    await flushMicrotasks();

    const visibleJobIds = () =>
      Array.from(doc.querySelectorAll('[data-testid="ext-job-item"]')).map((el) =>
        el.getAttribute("data-run-command-id"),
      );

    // Default "All" shows all 4 jobs in exact host newest-first order with readable titles & origin badges.
    assert.deepEqual(visibleJobIds(), [JOB_ACTIVE_SUB, JOB_DONE_CAP, JOB_FAILED_CAP, JOB_DONE_SUB]);
    assert.ok(doc.body.textContent.includes("Creator Alpha Studio"));
    assert.ok(doc.body.textContent.includes("Captured Gallery Vol. 1"));
    const originBadges = Array.from(doc.querySelectorAll('[data-testid="progress-origin-badge"]')).map((el) =>
      el.textContent.trim(),
    );
    assert.deepEqual(originBadges, ["Subscription", "Capture", "Capture", "Subscription"]);
    const providerBadges = Array.from(doc.querySelectorAll('[data-testid="progress-provider-badge"]')).map((el) =>
      el.textContent.trim(),
    );
    assert.deepEqual(providerBadges, ["alpha", "browser", "browser", "beta"]);

    // Click "Captures" filter -> shows only the 2 browser capture jobs.
    flushSync(() => {
      doc.querySelector('[data-testid="ext-activity-filter-capture"]').click();
    });
    assert.deepEqual(visibleJobIds(), [JOB_DONE_CAP, JOB_FAILED_CAP]);

    // Click "Subscriptions" filter -> shows only the 2 subscription jobs.
    flushSync(() => {
      doc.querySelector('[data-testid="ext-activity-filter-subscription"]').click();
    });
    assert.deepEqual(visibleJobIds(), [JOB_ACTIVE_SUB, JOB_DONE_SUB]);

    // Click "Active" filter -> shows only the 1 running job.
    flushSync(() => {
      doc.querySelector('[data-testid="ext-activity-filter-active"]').click();
    });
    assert.deepEqual(visibleJobIds(), [JOB_ACTIVE_SUB]);

    // Click "Failed" filter -> shows only the 1 failed capture job.
    flushSync(() => {
      doc.querySelector('[data-testid="ext-activity-filter-failed"]').click();
    });
    assert.deepEqual(visibleJobIds(), [JOB_FAILED_CAP]);

    // Click "All" filter -> restores all 4 jobs.
    flushSync(() => {
      doc.querySelector('[data-testid="ext-activity-filter-all"]').click();
    });
    assert.deepEqual(visibleJobIds(), [JOB_ACTIVE_SUB, JOB_DONE_CAP, JOB_FAILED_CAP, JOB_DONE_SUB]);
  } finally {
    flushSync(() => {
      mounted?.unmount();
    });
  }
});

test("synthesized capture_batches rows carry origin='capture' and appear under Captures filter", async (t) => {
  const JOB_HOST_SUB = "019f0000-0000-7000-8000-000000000020";
  const JOB_PENDING_BATCH = "019f0000-0000-7000-8000-000000000021";
  const JOB_REJECTED_BATCH = "019f0000-0000-7000-8000-000000000022";

  const snapshot = {
    host_connected: true,
    nodes: [
      {
        node_id: "local-node",
        label: "This device",
        kind: "local",
        online: true,
        plugins: [
          {
            id: "trove.browser",
            name: "Browser",
            version: "1.0.0",
            ready: true,
            can_capture: true,
            can_subscribe: false,
            requires_account: false,
          },
        ],
        ready_accounts: [],
      },
    ],
    jobs: [
      {
        command_id: JOB_HOST_SUB,
        node_id: "local-node",
        provider: "trove.alpha",
        title: "Creator Alpha Studio",
        origin: "subscription",
        state: "completed",
        phase: "done",
        percent: 100,
        bytes_done: 100,
        items_done: 1,
        items_total: 1,
        updated_at_ms: 1_760_000_001_000,
      },
    ],
  };

  const payload = {
    connected: true,
    connection_phase: "connected",
    state: snapshot,
    capture_batches: [
      {
        batch_id: "batch-synth-1",
        target_node_id: "local-node",
        workspace_id: "default",
        namespace: "import",
        clicked_at_ms: 1_760_000_002_000,
        entries: [
          {
            ordinals: [1],
            commands: [
              {
                command_id: JOB_PENDING_BATCH,
                ordinals: [1],
                admission: "pending",
              },
              {
                command_id: JOB_REJECTED_BATCH,
                ordinals: [2],
                admission: "rejected",
                error_id: "err-capture-rejected",
              },
            ],
          },
        ],
      },
    ],
  };

  const projected = projectBridgeStateToActivitySnapshot(payload);
  const byId = new Map(projected.jobs.map((j) => [j.run_command_id, j]));
  assert.equal(byId.get(JOB_PENDING_BATCH)?.origin, "capture");
  assert.equal(byId.get(JOB_REJECTED_BATCH)?.origin, "capture");
  assert.equal(byId.get(JOB_HOST_SUB)?.origin, "subscription");

  const { flushSync, mountExtensionSharedPanels } = await loadSharedPanelsBundle();
  const sw = await bootServiceWorkerInstance(t, {
    localStore: { nativeBrowserId: "01941234-5678-7abc-8def-0123456789ee" },
    sessionStore: {},
    onNativeFrame(frame, port) {
      if (frame.type !== "bridge_request") return;
      if (frame.action?.kind === "get_bridge_state") {
        port.onMessage.emit({
          version: 1,
          type: "bridge_response",
          request_id: frame.request_id,
          result: { type: "bridge_state", state: structuredClone(snapshot) },
        });
      }
    },
  });
  sw.initialPort.onMessage.emit({
    version: 1,
    type: "bridge_state",
    browser_id: "01941234-5678-7abc-8def-0123456789ee",
    host_instance_id: "01941234-5678-7abc-8def-0123456789ef",
    sequence: 1,
    issued_at_ms: 1_760_000_005_000,
    expires_at_ms: 1_760_000_035_000,
    state: structuredClone(snapshot),
  });

  const { doc, win } = installDomEnv(t, { search: "" });
  const container = doc.createElement("div");
  container.id = "shared-jobs-activity-root";
  doc.body.appendChild(container);
  const uiApi = sw.createUiApi({
    senderUrl: `chrome-extension://${sw.extId}/popup.html`,
  });

  let mounted;
  flushSync(() => {
    mounted = mountExtensionSharedPanels({
      doc,
      win,
      api: uiApi,
      isSidePanel: false,
      syncInitial: false,
    });
  });

  try {
    await mounted.bridge.resync({ reconnect: false });
    await mounted.bridge.applyFullSnapshot({
      type: "panel_handshake",
      worker_incarnation_id: "inc-synth-capture",
      route_generation: 99,
      revision: 1,
      connected: true,
      connection_phase: "connected",
      state: structuredClone(snapshot),
      capture_batches: structuredClone(payload.capture_batches),
    });
    await flushMicrotasks();

    const visibleJobIds = () =>
      Array.from(doc.querySelectorAll('[data-testid="ext-job-item"]')).map((el) =>
        el.getAttribute("data-run-command-id"),
      );

    flushSync(() => {
      doc.querySelector('[data-testid="ext-activity-filter-capture"]').click();
    });
    assert.deepEqual(visibleJobIds(), [JOB_PENDING_BATCH, JOB_REJECTED_BATCH]);
    const captureBtn = doc.querySelector('[data-testid="ext-activity-filter-capture"]');
    assert.ok(captureBtn.textContent.includes("2"), "Captures filter count must include synthesized rows");

    flushSync(() => {
      doc.querySelector('[data-testid="ext-activity-filter-subscription"]').click();
    });
    assert.deepEqual(visibleJobIds(), [JOB_HOST_SUB]);
  } finally {
    flushSync(() => {
      mounted?.unmount();
    });
  }
});
