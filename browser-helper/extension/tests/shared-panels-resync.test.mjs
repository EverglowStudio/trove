import assert from "node:assert/strict";
import { readdir, readFile } from "node:fs/promises";
import test from "node:test";
import {
  PENDING_UI_RECEIPTS_STORAGE_KEY,
  PANEL_SYNC_PORT_NAME,
  createExtensionPanelBridge,
  markBridgeStateJobsStale,
  projectBatchSummaryToViewThisBatch,
  projectBridgeJobToJobRowState,
} from "../panel-bridge.js";
import { sessionArea } from "./background-fixture.mjs";
import { resetSiteAdapters } from "../adapters/registry.js";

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

async function bootServiceWorkerInstance(t, { localStore, sessionStore, onNativeFrame }) {
  const prevChrome = globalThis.chrome;
  const extId = "b".repeat(32);
  const onInstalled = createEventBus();
  const onStartup = createEventBus();
  const onAlarm = createEventBus();
  const onMessage = createEventBus();
  const onConnect = createEventBus();
  const uiBroadcastListeners = createEventBus();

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
      getManifest: () => ({ manifest_version: 3, name: "Trove", version: "0.6.21" }),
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
              swOnDisconnect.emit();
            },
          };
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
    async triggerReconnectAlarm() {
      helloResolvers = Promise.withResolvers();
      onAlarm.emit({ name: "trove-native-reconnect" });
      return helloResolvers.promise;
    },
  };
}

function makeD01BridgeState({ disconnected = false } = {}) {
  const MiB = 1024 * 1024;
  return {
    host_connected: !disconnected,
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
      },
    },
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
    preferences: { capture_target_node_id: "nas-remote-1" },
    jobs: [
      {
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
        items_done: 0,
        items_total: 3,
        can_cancel: true,
        can_pause: true,
        can_resume: false,
        can_retry: false,
        updated_at_ms: 1_700_000_005_000,
        progress: {
          attempt: 1,
          sequence: 5,
          total_kind: "exact",
          display_percent: 25,
          exact_percent: 25,
          rate_per_sec: 12 * MiB,
          eta_seconds: 25,
          eta_basis: "overall",
          waiting_reason: "none",
          bytes_retried: 10 * MiB,
          targets_known: 3,
          targets_done: 0,
          targets_final: true,
          stage_meters: [
            {
              phase: "source_download",
              unit: "bytes",
              stage_instance: 0,
              completed: 140 * MiB,
              total: 400 * MiB,
              total_kind: "exact",
              rate_per_sec: 15 * MiB,
              eta_seconds: 18,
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
              rate_per_sec: 12 * MiB,
              eta_seconds: 25,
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
            unit: "bytes",
            completed: 40 * MiB,
            total: 100 * MiB,
            total_kind: "exact",
            percent: 40,
            rate_per_sec: 4 * MiB,
            eta_seconds: 15,
            eta_basis: "target",
            waiting_reason: "none",
            bytes_retried: 10 * MiB,
          },
          {
            target_key: "target-b",
            name: "Video B.mp4",
            media_kind: "video",
            phase: "transfer",
            unit: "bytes",
            completed: 60 * MiB,
            total: 220 * MiB,
            total_kind: "estimated",
            percent: 27,
            rate_per_sec: 8 * MiB,
            eta_seconds: 20,
            eta_basis: "target",
            waiting_reason: "none",
          },
          {
            target_key: "target-c",
            name: "File C.png",
            media_kind: "image",
            phase: "queued",
            unit: "bytes",
            completed: 0,
            total: 80 * MiB,
            total_kind: "exact",
            percent: 0,
            rate_per_sec: null,
            eta_seconds: null,
            waiting_reason: "queued",
          },
        ],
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

// ===========================================================================
// 1. ZERO WASM & MV3 CSP Static Verification
// ===========================================================================

test("extension runtime & shared bundle contain ZERO WASM/WebAssembly/eval references and preserve popup.html contracts", async () => {
  const extRoot = new URL("../", import.meta.url);
  const entries = await readdir(extRoot, { withFileTypes: true });
  const forbidden = [
    ["Web", "Assembly"].join(""),
    [".wa", "sm"].join(""),
    ["initMedia", "Bindings"].join(""),
    ["@trove/media-", "ui"].join(""),
  ];
  const cspForbidden = [
    ["ev", "al("].join(""),
    ["new Func", "tion"].join(""),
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
      for (const token of cspForbidden) {
        assert.equal(
          content.includes(token),
          false,
          `MV3 CSP: ${entry.name} MUST NOT contain "${token}"`,
        );
      }
    }
  }
  assert.ok(checkedFiles >= 10);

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
  currentBridgeState.jobs[0].progress.sequence = 6;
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
