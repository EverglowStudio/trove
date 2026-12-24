/**
 * Minimal zero-dependency DOM harness enabling real React 18 (`react-dom/client`
 * `createRoot` + `act`) interactive tests offline inside `bun test`.
 */
import { act } from "react";
import type { ReactElement } from "react";
import { createRequire } from "node:module";
import type { Root } from "react-dom/client";

const requireFromHere = createRequire(import.meta.url);
let cachedCreateRoot: ((container: Element) => Root) | null = null;

function getCreateRoot(): (container: Element) => Root {
  if (!cachedCreateRoot) {
    const mod = requireFromHere("react-dom/client") as {
      createRoot: (container: Element) => Root;
    };
    cachedCreateRoot = mod.createRoot;
  }
  return cachedCreateRoot;
}

type ListenerEntry = {
  listener: (event: MockEvent) => void;
  capture: boolean;
};

export class MockEvent {
  readonly type: string;
  readonly bubbles: boolean;
  readonly cancelable: boolean;
  defaultPrevented = false;
  cancelBubble = false;
  target: MockNode | null = null;
  currentTarget: MockNode | null = null;
  eventPhase = 0;
  timeStamp = Date.now();
  readonly isTrusted = true;

  // Keyboard / Mouse / Pointer / Composition / Input optional fields
  key = "";
  code = "";
  metaKey = false;
  ctrlKey = false;
  altKey = false;
  shiftKey = false;
  repeat = false;
  clientX = 0;
  clientY = 0;
  button = 0;
  buttons = 0;
  pointerId = 1;
  pointerType = "mouse";
  isComposing = false;
  data: string | null = null;
  relatedTarget: MockNode | null = null;
  dataTransfer: {
    store: Map<string, string>;
    setData: (type: string, val: string) => void;
    getData: (type: string) => string;
  } | null = null;

  constructor(type: string, init: Record<string, unknown> = {}) {
    this.type = type;
    this.bubbles = init.bubbles !== undefined ? Boolean(init.bubbles) : true;
    this.cancelable = init.cancelable !== undefined ? Boolean(init.cancelable) : true;
    Object.assign(this, init);
  }

  preventDefault(): void {
    if (this.cancelable) {
      this.defaultPrevented = true;
    }
  }

  stopPropagation(): void {
    this.cancelBubble = true;
  }

  stopImmediatePropagation(): void {
    this.cancelBubble = true;
  }
}

export class MockNode {
  readonly nodeType: number;
  readonly nodeName: string;
  ownerDocument: MockDocument | null = null;
  parentNode: MockNode | null = null;
  readonly childNodes: MockNode[] = [];
  private _listeners = new Map<string, ListenerEntry[]>();

  constructor(nodeType: number, nodeName: string, doc: MockDocument | null) {
    this.nodeType = nodeType;
    this.nodeName = nodeName;
    this.ownerDocument = doc;
  }

  get parentElement(): MockElement | null {
    return this.parentNode instanceof MockElement ? this.parentNode : null;
  }

  get firstChild(): MockNode | null {
    return this.childNodes[0] ?? null;
  }

  get lastChild(): MockNode | null {
    return this.childNodes[this.childNodes.length - 1] ?? null;
  }

  get nextSibling(): MockNode | null {
    if (!this.parentNode) return null;
    const idx = this.parentNode.childNodes.indexOf(this);
    return idx >= 0 ? (this.parentNode.childNodes[idx + 1] ?? null) : null;
  }

  get previousSibling(): MockNode | null {
    if (!this.parentNode) return null;
    const idx = this.parentNode.childNodes.indexOf(this);
    return idx > 0 ? (this.parentNode.childNodes[idx - 1] ?? null) : null;
  }

  get children(): MockElement[] {
    return this.childNodes.filter((n): n is MockElement => n instanceof MockElement);
  }

  appendChild<T extends MockNode>(child: T): T {
    if (child.nodeType === 11) {
      for (const grand of [...child.childNodes]) {
        this.appendChild(grand);
      }
      return child;
    }
    if (child.parentNode) {
      child.parentNode.removeChild(child);
    }
    child.parentNode = this;
    child.ownerDocument = this.nodeType === 9 ? (this as unknown as MockDocument) : this.ownerDocument;
    this.childNodes.push(child);
    return child;
  }

  insertBefore<T extends MockNode>(child: T, ref: MockNode | null): T {
    if (ref === null) return this.appendChild(child);
    if (child.nodeType === 11) {
      for (const grand of [...child.childNodes]) {
        this.insertBefore(grand, ref);
      }
      return child;
    }
    if (child.parentNode) {
      child.parentNode.removeChild(child);
    }
    const idx = this.childNodes.indexOf(ref);
    if (idx < 0) {
      return this.appendChild(child);
    }
    child.parentNode = this;
    child.ownerDocument = this.nodeType === 9 ? (this as unknown as MockDocument) : this.ownerDocument;
    this.childNodes.splice(idx, 0, child);
    return child;
  }

  removeChild<T extends MockNode>(child: T): T {
    const idx = this.childNodes.indexOf(child);
    if (idx >= 0) {
      this.childNodes.splice(idx, 1);
      child.parentNode = null;
    }
    return child;
  }

  contains(other: MockNode | null): boolean {
    let cursor = other;
    while (cursor) {
      if (cursor === this) return true;
      cursor = cursor.parentNode;
    }
    return false;
  }

  get textContent(): string {
    if (this.nodeType === 3 || this.nodeType === 8) {
      return (this as unknown as { _data: string })._data;
    }
    return this.childNodes
      .filter((c) => c.nodeType !== 8)
      .map((c) => c.textContent)
      .join("");
  }

  set textContent(value: string) {
    if (this.nodeType === 3 || this.nodeType === 8) {
      (this as unknown as { _data: string })._data = String(value);
      return;
    }
    for (const child of [...this.childNodes]) {
      child.parentNode = null;
    }
    this.childNodes.length = 0;
    const str = String(value ?? "");
    if (str.length > 0 && this.ownerDocument) {
      this.appendChild(this.ownerDocument.createTextNode(str));
    }
  }

  addEventListener(
    type: string,
    listener: ((event: MockEvent) => void) | { handleEvent: (e: MockEvent) => void } | null,
    options?: boolean | { capture?: boolean },
  ): void {
    if (!listener) return;
    const fn =
      typeof listener === "function"
        ? listener
        : (event: MockEvent) => listener.handleEvent(event);
    const capture = typeof options === "boolean" ? options : Boolean(options?.capture);
    const list = this._listeners.get(type) ?? [];
    if (!list.some((item) => item.listener === fn && item.capture === capture)) {
      list.push({ listener: fn, capture });
      this._listeners.set(type, list);
    }
  }

  removeEventListener(
    type: string,
    listener: ((event: MockEvent) => void) | null,
    options?: boolean | { capture?: boolean },
  ): void {
    if (!listener) return;
    const capture = typeof options === "boolean" ? options : Boolean(options?.capture);
    const list = this._listeners.get(type);
    if (!list) return;
    const next = list.filter((item) => !(item.listener === listener && item.capture === capture));
    this._listeners.set(type, next);
  }

  dispatchEvent(event: MockEvent): boolean {
    event.target = this;
    const path: MockNode[] = [];
    let cursor: MockNode | null = this;
    while (cursor) {
      path.push(cursor);
      cursor = cursor.parentNode;
    }
    if (this.ownerDocument && path[path.length - 1] !== this.ownerDocument) {
      path.push(this.ownerDocument);
    }

    // Capture phase (outermost -> target)
    for (let i = path.length - 1; i >= 0; i -= 1) {
      const node = path[i]!;
      event.eventPhase = i === 0 ? 2 : 1;
      event.currentTarget = node;
      const entries = [...(node._listeners.get(event.type) ?? [])];
      for (const entry of entries) {
        if (entry.capture) {
          entry.listener.call(node, event);
        }
      }
      if (event.cancelBubble) return !event.defaultPrevented;
    }

    // Target + Bubble phase (target -> outermost)
    const maxBubble = event.bubbles ? path.length : 1;
    for (let i = 0; i < maxBubble; i += 1) {
      const node = path[i]!;
      event.eventPhase = i === 0 ? 2 : 3;
      event.currentTarget = node;
      const entries = [...(node._listeners.get(event.type) ?? [])];
      for (const entry of entries) {
        if (!entry.capture) {
          entry.listener.call(node, event);
        }
      }
      if (event.cancelBubble) break;
    }
    return !event.defaultPrevented;
  }
}

export class MockText extends MockNode {
  _data: string;
  constructor(data: string, doc: MockDocument) {
    super(3, "#text", doc);
    this._data = String(data);
  }
  get nodeValue(): string {
    return this._data;
  }
  set nodeValue(val: string) {
    this._data = String(val);
  }
  get data(): string {
    return this._data;
  }
  set data(val: string) {
    this._data = String(val);
  }
}

export class MockComment extends MockNode {
  _data: string;
  constructor(data: string, doc: MockDocument) {
    super(8, "#comment", doc);
    this._data = String(data);
  }
  get nodeValue(): string {
    return this._data;
  }
  set nodeValue(val: string) {
    this._data = String(val);
  }
}

function matchesSimpleSelector(el: MockElement, selector: string): boolean {
  const trimmed = selector.trim();
  if (!trimmed) return false;
  if (trimmed === "*") return true;

  // Support compound selectors like `button[data-testid="x"]` or `[data-foo="bar"]` or `.cls`
  let rest = trimmed;
  const tagMatch = /^[a-zA-Z][a-zA-Z0-9-]*/.exec(rest);
  if (tagMatch) {
    if (el.tagName.toLowerCase() !== tagMatch[0].toLowerCase()) return false;
    rest = rest.slice(tagMatch[0].length);
  }

  while (rest.length > 0) {
    if (rest.startsWith(".")) {
      const clsMatch = /^\.([a-zA-Z0-9_-]+)/.exec(rest);
      if (!clsMatch) return false;
      const classes = (el.getAttribute("class") ?? "").split(/\s+/).filter(Boolean);
      if (!classes.includes(clsMatch[1]!)) return false;
      rest = rest.slice(clsMatch[0].length);
    } else if (rest.startsWith("#")) {
      const idMatch = /^#([a-zA-Z0-9_-]+)/.exec(rest);
      if (!idMatch) return false;
      if (el.getAttribute("id") !== idMatch[1]) return false;
      rest = rest.slice(idMatch[0].length);
    } else if (rest.startsWith("[")) {
      const attrMatch = /^\[([a-zA-Z0-9_-]+)(?:=(?:"([^"]*)"|'([^']*)'|([^\]]*)))?\]/.exec(rest);
      if (!attrMatch) return false;
      const attrName = attrMatch[1]!;
      const expected = attrMatch[2] ?? attrMatch[3] ?? attrMatch[4];
      if (expected === undefined) {
        if (!el.hasAttribute(attrName)) return false;
      } else if (el.getAttribute(attrName) !== expected) {
        return false;
      }
      rest = rest.slice(attrMatch[0].length);
    } else {
      return false;
    }
  }
  return true;
}

function matchesSelector(el: MockElement, selector: string): boolean {
  const parts = selector.trim().split(/\s+/);
  if (parts.length === 1) return matchesSimpleSelector(el, parts[0]!);
  if (!matchesSimpleSelector(el, parts[parts.length - 1]!)) return false;
  let parent = el.parentElement;
  let idx = parts.length - 2;
  while (parent && idx >= 0) {
    if (matchesSimpleSelector(parent, parts[idx]!)) {
      idx -= 1;
    }
    parent = parent.parentElement;
  }
  return idx < 0;
}

export class MockElement extends MockNode {
  readonly tagName: string;
  readonly namespaceURI = "http://www.w3.org/1999/xhtml";
  private _attrs = new Map<string, string>();
  readonly style: Record<string, string> = {};
  isContentEditable = false;
  private _scrollTop = 0;
  scrollLeft = 0;
  clientWidth = 0;
  clientHeight = 0;
  scrollWidth = 0;
  scrollHeight = 0;
  _boundingRect: { left: number; top: number; width: number; height: number } | null = null;
  oninput: unknown = null;

  get scrollTop(): number {
    return this._scrollTop;
  }
  set scrollTop(val: number) {
    const num = Number.isFinite(val) ? Math.max(0, val) : 0;
    if (this.scrollHeight > 0 && this.clientHeight > 0) {
      this._scrollTop = Math.min(num, Math.max(0, this.scrollHeight - this.clientHeight));
    } else {
      this._scrollTop = num;
    }
  }

  get offsetWidth(): number {
    return this._boundingRect?.width ?? this.clientWidth;
  }
  get offsetHeight(): number {
    return this._boundingRect?.height ?? this.clientHeight;
  }
  onchange: unknown = null;
  oncompositionstart: unknown = null;
  oncompositionend: unknown = null;

  constructor(tagName: string, doc: MockDocument) {
    const upper = tagName.toUpperCase();
    super(1, upper, doc);
    this.tagName = upper;
  }

  get id(): string {
    return this.getAttribute("id") ?? "";
  }
  set id(val: string) {
    this.setAttribute("id", val);
  }

  get className(): string {
    return this.getAttribute("class") ?? "";
  }
  set className(val: string) {
    this.setAttribute("class", val);
  }

  get title(): string {
    return this.getAttribute("title") ?? "";
  }
  set title(val: string) {
    this.setAttribute("title", val);
  }

  get disabled(): boolean {
    return this.hasAttribute("disabled");
  }
  set disabled(val: boolean) {
    if (val) this.setAttribute("disabled", "");
    else this.removeAttribute("disabled");
  }

  get tabIndex(): number {
    const raw = this.getAttribute("tabindex");
    return raw === null ? -1 : Number(raw);
  }
  set tabIndex(val: number) {
    this.setAttribute("tabindex", String(val));
  }

  get innerHTML(): string {
    return this.textContent;
  }
  set innerHTML(val: string) {
    this.textContent = val;
  }

  setAttribute(name: string, value: string): void {
    this._attrs.set(name.toLowerCase(), String(value));
  }

  getAttribute(name: string): string | null {
    return this._attrs.get(name.toLowerCase()) ?? null;
  }

  removeAttribute(name: string): void {
    this._attrs.delete(name.toLowerCase());
  }

  hasAttribute(name: string): boolean {
    return this._attrs.has(name.toLowerCase());
  }

  focus(): void {
    if (this.ownerDocument) {
      this.ownerDocument.activeElement = this;
    }
    this.dispatchEvent(new MockEvent("focus", { bubbles: false }));
    this.dispatchEvent(new MockEvent("focusin", { bubbles: true }));
  }

  blur(): void {
    if (this.ownerDocument && this.ownerDocument.activeElement === this) {
      this.ownerDocument.activeElement = this.ownerDocument.body;
    }
    this.dispatchEvent(new MockEvent("blur", { bubbles: false }));
    this.dispatchEvent(new MockEvent("focusout", { bubbles: true }));
  }

  click(): void {
    if (this.disabled) return;
    this.dispatchEvent(new MockEvent("click", { bubbles: true, cancelable: true }));
  }

  setPointerCapture(_pointerId: number): void {}
  releasePointerCapture(_pointerId: number): void {}

  getBoundingClientRect(): {
    x: number;
    y: number;
    left: number;
    top: number;
    width: number;
    height: number;
    right: number;
    bottom: number;
  } {
    const left = this._boundingRect?.left ?? 0;
    const top = this._boundingRect?.top ?? 0;
    const width = this._boundingRect?.width ?? this.clientWidth;
    const height = this._boundingRect?.height ?? this.clientHeight;
    return {
      x: left,
      y: top,
      left,
      top,
      width,
      height,
      right: left + width,
      bottom: top + height,
    };
  }

  querySelectorAll(selector: string): MockElement[] {
    const out: MockElement[] = [];
    const visit = (node: MockNode) => {
      for (const child of node.childNodes) {
        if (child instanceof MockElement) {
          if (matchesSelector(child, selector)) {
            out.push(child);
          }
          visit(child);
        }
      }
    };
    visit(this);
    return out;
  }

  querySelector(selector: string): MockElement | null {
    return this.querySelectorAll(selector)[0] ?? null;
  }
}

export class MockHTMLInputElement extends MockElement {
  private _value = "";
  private _checked = false;
  defaultValue = "";
  defaultChecked = false;
  selectionStart: number | null = null;
  selectionEnd: number | null = null;

  constructor(tagName: string, doc: MockDocument) {
    super(tagName, doc);
  }

  get type(): string {
    return this.getAttribute("type") ?? "text";
  }
  set type(val: string) {
    this.setAttribute("type", val);
  }

  get value(): string {
    return this._value;
  }
  set value(val: string) {
    this._value = String(val ?? "");
  }

  get checked(): boolean {
    return this._checked;
  }
  set checked(val: boolean) {
    this._checked = Boolean(val);
  }
}

export class MockHTMLOptionElement extends MockElement {
  selected = false;
  defaultSelected = false;
  constructor(doc: MockDocument) {
    super("option", doc);
  }
  get value(): string {
    return this.getAttribute("value") ?? this.textContent;
  }
  set value(val: string) {
    this.setAttribute("value", String(val ?? ""));
  }
}

export class MockHTMLSelectElement extends MockElement {
  private _value = "";
  multiple = false;
  constructor(doc: MockDocument) {
    super("select", doc);
  }
  get options(): MockHTMLOptionElement[] {
    return this.querySelectorAll("option") as MockHTMLOptionElement[];
  }
  get value(): string {
    return this._value;
  }
  set value(val: string) {
    this._value = String(val ?? "");
  }
}

export class MockHTMLIFrameElement extends MockElement {}
export class MockSVGElement extends MockElement {}

export class MockDocument extends MockNode {
  readonly documentElement: MockElement;
  readonly head: MockElement;
  readonly body: MockElement;
  readonly defaultView: Record<string, unknown>;
  activeElement: MockElement | null = null;
  oninput: unknown = null;
  onchange: unknown = null;
  oncompositionstart: unknown = null;
  oncompositionend: unknown = null;

  constructor(defaultView: Record<string, unknown>) {
    super(9, "#document", null);
    this.ownerDocument = this;
    this.defaultView = defaultView;
    this.documentElement = new MockElement("html", this);
    this.head = new MockElement("head", this);
    this.body = new MockElement("body", this);
    this.documentElement.appendChild(this.head);
    this.documentElement.appendChild(this.body);
    this.appendChild(this.documentElement);
    this.activeElement = this.body;
  }

  createElement(tagName: string): MockElement {
    const lower = tagName.toLowerCase();
    if (lower === "input" || lower === "textarea") {
      return new MockHTMLInputElement(lower, this);
    }
    if (lower === "select") {
      return new MockHTMLSelectElement(this);
    }
    if (lower === "option") {
      return new MockHTMLOptionElement(this);
    }
    return new MockElement(lower, this);
  }

  createElementNS(_ns: string, tagName: string): MockElement {
    return this.createElement(tagName);
  }

  createTextNode(text: string): MockText {
    return new MockText(text, this);
  }

  createComment(text: string): MockComment {
    return new MockComment(text, this);
  }

  createDocumentFragment(): MockNode {
    return new MockNode(11, "#document-fragment", this);
  }

  querySelector(selector: string): MockElement | null {
    return this.documentElement.querySelector(selector);
  }

  querySelectorAll(selector: string): MockElement[] {
    return this.documentElement.querySelectorAll(selector);
  }
}

export interface MockDataTransfer {
  readonly store: Map<string, string>;
  readonly setData: (type: string, val: string) => void;
  readonly getData: (type: string) => string;
}

export function createMockDataTransfer(initial?: Record<string, string>): MockDataTransfer {
  const store = new Map<string, string>(Object.entries(initial ?? {}));
  return {
    store,
    setData: (type: string, val: string) => {
      store.set(type, val);
    },
    getData: (type: string) => store.get(type) ?? "",
  };
}

export interface MountedRender {
  readonly container: MockElement;
  readonly document: MockDocument;
  readonly rerender: (element: ReactElement) => void;
  readonly unmount: () => void;
  readonly cleanup: () => void;
  readonly flushAnimationFrames: () => number;
  readonly triggerResize: (el: MockElement, width: number, height: number) => void;
}

const g = globalThis as Record<string, unknown>;

export function installMockDom(): {
  document: MockDocument;
  flushAnimationFrames: () => number;
  triggerResize: (el: MockElement, width: number, height: number) => void;
  restore: () => void;
} {
  const prevEntries: Array<[string, unknown]> = [
    "window",
    "document",
    "navigator",
    "HTMLElement",
    "HTMLInputElement",
    "HTMLTextAreaElement",
    "HTMLSelectElement",
    "HTMLOptionElement",
    "HTMLIFrameElement",
    "SVGElement",
    "Element",
    "Node",
    "Event",
    "CompositionEvent",
    "requestAnimationFrame",
    "cancelAnimationFrame",
    "ResizeObserver",
    "IS_REACT_ACT_ENVIRONMENT",
  ].map((key) => [key, g[key]]);

  let nextRafId = 1;
  const rafQueue = new Map<number, (time: number) => void>();
  const requestAnimationFrameMock = (cb: (time: number) => void): number => {
    const id = nextRafId;
    nextRafId += 1;
    rafQueue.set(id, cb);
    return id;
  };
  const cancelAnimationFrameMock = (id: number): void => {
    rafQueue.delete(id);
  };
  const flushAnimationFrames = (): number => {
    const callbacks = Array.from(rafQueue.values());
    rafQueue.clear();
    act(() => {
      for (const cb of callbacks) {
        cb(Date.now());
      }
    });
    return callbacks.length;
  };

  type ResizeCallback = (
    entries: Array<{ target: MockElement; contentRect: { width: number; height: number } }>,
  ) => void;
  const resizeObservers = new Set<{
    callback: ResizeCallback;
    targets: Set<MockElement>;
  }>();

  class MockResizeObserver {
    private readonly record: { callback: ResizeCallback; targets: Set<MockElement> };
    constructor(callback: ResizeCallback) {
      this.record = { callback, targets: new Set() };
      resizeObservers.add(this.record);
    }
    observe(target: MockElement): void {
      this.record.targets.add(target);
    }
    unobserve(target: MockElement): void {
      this.record.targets.delete(target);
    }
    disconnect(): void {
      this.record.targets.clear();
      resizeObservers.delete(this.record);
    }
  }

  const triggerResize = (el: MockElement, width: number, height: number): void => {
    el.clientWidth = width;
    el.clientHeight = height;
    act(() => {
      for (const rec of resizeObservers) {
        if (rec.targets.has(el)) {
          rec.callback([{ target: el, contentRect: { width, height } }]);
        }
      }
    });
  };

  const win: Record<string, unknown> = {
    HTMLElement: MockElement,
    HTMLInputElement: MockHTMLInputElement,
    HTMLTextAreaElement: MockHTMLInputElement,
    HTMLSelectElement: MockHTMLSelectElement,
    HTMLOptionElement: MockHTMLOptionElement,
    HTMLIFrameElement: MockHTMLIFrameElement,
    SVGElement: MockSVGElement,
    Element: MockElement,
    Node: MockNode,
    Event: MockEvent,
    CompositionEvent: MockEvent,
    requestAnimationFrame: requestAnimationFrameMock,
    cancelAnimationFrame: cancelAnimationFrameMock,
    ResizeObserver: MockResizeObserver,
    navigator: { userAgent: "bun-test-dom" },
    addEventListener: () => {},
    removeEventListener: () => {},
  };
  const doc = new MockDocument(win);
  win.document = doc;
  win.window = win;

  g.window = win;
  g.document = doc;
  g.navigator = win.navigator;
  g.HTMLElement = MockElement;
  g.HTMLInputElement = MockHTMLInputElement;
  g.HTMLTextAreaElement = MockHTMLInputElement;
  g.HTMLSelectElement = MockHTMLSelectElement;
  g.HTMLOptionElement = MockHTMLOptionElement;
  g.HTMLIFrameElement = MockHTMLIFrameElement;
  g.SVGElement = MockSVGElement;
  g.Element = MockElement;
  g.Node = MockNode;
  g.Event = MockEvent;
  g.CompositionEvent = MockEvent;
  g.requestAnimationFrame = requestAnimationFrameMock;
  g.cancelAnimationFrame = cancelAnimationFrameMock;
  g.ResizeObserver = MockResizeObserver;
  g.IS_REACT_ACT_ENVIRONMENT = true;

  return {
    document: doc,
    flushAnimationFrames,
    triggerResize,
    restore: () => {
      rafQueue.clear();
      resizeObservers.clear();
      for (const [key, val] of prevEntries) {
        if (val === undefined) {
          delete g[key];
        } else {
          g[key] = val;
        }
      }
    },
  };
}

/**
 * Mount a React 18 element into an isolated in-memory DOM root wrapped in `act`.
 */
export function mountReact(element: ReactElement): MountedRender {
  const env = installMockDom();
  const container = env.document.createElement("div");
  env.document.body.appendChild(container);
  let root: Root | null = null;

  act(() => {
    const createRootFn = getCreateRoot();
    root = createRootFn(container as unknown as Element);
    root.render(element);
  });

  return {
    container,
    document: env.document,
    flushAnimationFrames: env.flushAnimationFrames,
    triggerResize: env.triggerResize,
    rerender: (next: ReactElement) => {
      act(() => {
        root?.render(next);
      });
    },
    unmount: () => {
      act(() => {
        root?.unmount();
        root = null;
      });
    },
    cleanup: () => {
      if (root) {
        act(() => {
          root?.unmount();
          root = null;
        });
      }
      env.restore();
    },
  };
}

export function fireEvent(
  node: MockNode,
  type: string,
  init: Record<string, unknown> = {},
): MockEvent {
  const event = new MockEvent(type, init);
  act(() => {
    node.dispatchEvent(event);
  });
  return event;
}

/**
 * Update a controlled `<input>` or `<select>` value and dispatch an input/change event
 * through React 18's value tracker cleanly.
 */
export function setControlValue(
  el: MockElement,
  nextValue: string,
  options: { isComposing?: boolean } = {},
): void {
  act(() => {
    const proto = Object.getPrototypeOf(el);
    const descriptor = Object.getOwnPropertyDescriptor(proto, "value");
    if (descriptor?.set) {
      descriptor.set.call(el, nextValue);
    } else {
      (el as unknown as { value: string }).value = nextValue;
    }
    const eventType = el.tagName === "SELECT" ? "change" : "input";
    el.dispatchEvent(
      new MockEvent(eventType, {
        bubbles: true,
        cancelable: true,
        isComposing: Boolean(options.isComposing),
      }),
    );
  });
}

export { act };
