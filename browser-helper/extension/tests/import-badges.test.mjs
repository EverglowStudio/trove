import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import { setImmediate } from "node:timers/promises";
import test from "node:test";
import { createContext, Script } from "node:vm";

const script = new Script(await readFile(new URL("../import-badges.js", import.meta.url), "utf8"));
const href = (id) => `https://example.test/items/${id}`;
const card = (id, element) => ({ element, href: href(id) });

class Element {
  children = [];
  style = {};
  attributes = {};
  visible = true;

  constructor(tag, left = 0, top = 0) {
    Object.assign(this, { tag, left, top });
  }
  get isConnected() { return !!this.parent?.isConnected; }
  append(child) {
    child.parent = this;
    this.children.push(child);
  }
  remove() {
    if (!this.parent) return;
    this.parent.children.splice(this.parent.children.indexOf(this), 1);
    this.parent = null;
  }
  attachShadow({ mode }) {
    assert.equal(mode, "closed");
    this.root = new Element("shadow");
    return this.root;
  }
  setAttribute(name, value) { this.attributes[name] = value; }
  checkVisibility() { return this.visible; }
  getBoundingClientRect() {
    const { left, top } = this;
    return { left, top, width: 120, height: 100, right: left + 120, bottom: top + 100 };
  }
}

function fixture({ hidden = false, top = true } = {}) {
  const html = new Element("html");
  html.parent = { isConnected: true };
  html.clientWidth = 1024;
  html.clientHeight = 768;
  const body = new Element("body");
  html.append(body);
  const window = new EventTarget();
  window.navigation = new EventTarget();
  window.top = top ? window : {};
  const document = Object.assign(new EventTarget(), {
    hidden, documentElement: html, createElement: (tag) => new Element(tag),
  });
  const frames = new Set();
  const messages = new Set();
  const requests = [];
  const cards = [];
  const observers = {};
  const timers = new Map();
  const location = { href: href(0) };
  const runtime = {
    id: "extension",
    onMessage: {
      addListener: (fn) => messages.add(fn),
      removeListener: (fn) => messages.delete(fn),
    },
    sendMessage(message) {
      const pending = Promise.withResolvers();
      requests.push({ ...pending, message: structuredClone(message) });
      return pending.promise;
    },
  };

  function observer(name) {
    return class {
      targets = new Set();
      constructor(callback) {
        observers[name] = this;
        this.notify = callback;
      }
      observe(target) { this.targets.add(target); }
      unobserve(target) { this.targets.delete(target); }
      disconnect() { this.targets.clear(); }
    };
  }

  let scans = 0;
  const world = createContext({
    window, document, location, URL, AbortController, chrome: { runtime },
    CSSStyleSheet: class { replaceSync(css) { this.css = css; } },
    IntersectionObserver: observer("intersection"),
    ResizeObserver: observer("size"),
    MutationObserver: observer("mutation"),
    requestAnimationFrame(fn) { frames.add(fn); return fn; },
    cancelAnimationFrame(fn) { frames.delete(fn); },
    setInterval(fn, ms) { timers.set(fn, ms); return fn; },
    clearInterval(fn) { timers.delete(fn); },
    *troveImportedCards() { scans++; yield* cards; },
  });
  const inject = () => script.runInContext(world);
  inject();

  return {
    cards, requests, observers, window, html, timers, runtime, inject,
    get host() { return html.children.find((node) => node.root); },
    get marks() { return this.host?.root.children ?? []; },
    get scans() { return scans; },
    image(left, top) {
      const image = new Element("img", left, top);
      body.append(image);
      return image;
    },
    async frame() {
      // Let the content script consume any settled runtime message before painting.
      await setImmediate();
      for (const fn of [...frames]) {
        frames.delete(fn);
        fn();
      }
    },
    intersect(...elements) {
      const io = observers.intersection;
      io.notify(elements.map((target) => {
        assert.ok(io.targets.has(target));
        return { target, isIntersecting: true };
      }));
    },
    hide(value) {
      document.hidden = value;
      document.dispatchEvent(new Event("visibilitychange"));
    },
    navigate(id) {
      location.href = href(id);
      window.navigation.dispatchEvent(new Event("currententrychange"));
    },
    refresh() {
      for (const fn of messages) fn({ type: "refresh_import_badges" });
    },
  };
}

test("an isolated, click-through badge follows imported covers without modifying them", async () => {
  const f = fixture();
  const a = f.image(10, 30);
  const b = f.image(230, 30);
  const c = f.image(450, 30);
  f.cards.push(card(1, a), card(2, b), card(1, c));
  f.inject();
  await f.frame();
  f.intersect(a, b, c);
  await f.frame();
  assert.deepEqual(f.requests.map((r) => r.message), [
    { type: "import_badges", entries: [{ href: href(1) }, { href: href(2) }] },
  ]);
  const beforeReply = [...f.html.children];
  assert.equal(f.html.children.length, 2);
  f.requests[0].resolve({ imported: [0] });
  await f.frame();
  assert.deepEqual(f.html.children, beforeReply);
  assert.match(f.host.style.cssText, /position: fixed !important/);
  assert.match(f.host.style.cssText, /pointer-events: none !important/);
  assert.deepEqual(a.style, {});
  assert.deepEqual(a.children, []);
  assert.deepEqual(f.marks.map((mark) => mark.style.translate), ["101px 101px", "541px 101px"]);
  assert.deepEqual(f.marks[0].attributes, { role: "img", "aria-label": "已导入" });

  const first = f.marks[0];
  const scans = f.scans;
  a.top = 15;
  c.visible = false;
  f.window.dispatchEvent(new Event("scroll"));
  f.window.dispatchEvent(new Event("scroll"));
  await f.frame();
  assert.equal(f.scans, scans);
  assert.deepEqual(f.marks, [first]);
  assert.equal(first.style.translate, "101px 86px");
  a.left = 0;
  f.observers.size.notify();
  await f.frame();
  assert.equal(first.style.translate, "91px 86px");
  f.observers.intersection.notify([{ target: a, isIntersecting: false }]);
  await f.frame();
  assert.equal(f.marks.length, 0);
  assert.equal(f.requests.length, 1);
});

test("current detail and visible cards precede prefetch in bounded, serial batches", async () => {
  const f = fixture();
  const margin = f.image(0, 820);
  const covers = Array.from({ length: 35 }, (_, i) => f.image(i * 20, 0));
  const maxUrl = href(4).padEnd(2048, "x");
  f.cards.push(card("margin", margin), ...covers.map((image, i) => card(i, image)),
    card("distant", f.image(0, 4800)), { href: maxUrl + "y", element: f.image() },
    { href: "/relative", element: f.image() }, card("missing", null));
  await f.frame();
  assert.equal(f.observers.intersection.targets.size, 37);
  f.intersect(margin, ...covers);
  f.cards.push({ href: maxUrl, postId: "abc", detail: true, element: null });
  f.observers.mutation.notify();
  await f.frame();
  const first = f.requests[0];
  assert.deepEqual(first.message.entries, [
    { href: maxUrl, postId: "abc", detail: true },
    ...covers.slice(0, 31).map((_, i) => ({ href: href(i) })),
  ]);
  f.window.dispatchEvent(new Event("resize"));
  await f.frame();
  assert.equal(f.requests.length, 1);
  first.resolve({ imported: [0, 31] });
  await f.frame();
  assert.deepEqual(f.requests[1].message.entries, [31, 32, 33, 34, "margin"].map((id) => ({ href: href(id) })));
  f.requests[1].resolve({ imported: [0, 4] });
  await f.frame();
  assert.deepEqual(f.marks.map((mark) => mark.style.translate), ["986px 730px", "691px 71px", "711px 71px"]);
  f.html.clientWidth = 900;
  margin.top = 600;
  f.window.dispatchEvent(new Event("resize"));
  await f.frame();
  assert.equal(f.marks[0].style.translate, "862px 730px");
  assert.equal(f.marks.at(-1).style.translate, "91px 671px");
  assert.equal(f.requests.length, 2);
});

test("recycling or removing an element cannot reuse its old positive result", async () => {
  const f = fixture();
  const image = f.image();
  f.cards.push({ ...card(1, image), postId: "a" });
  await f.frame();
  f.intersect(image);
  await f.frame();
  f.cards[0].postId = "b";
  f.observers.mutation.notify();
  f.requests[0].resolve({ imported: [0] });
  await f.frame();
  assert.equal(f.marks.length, 0);
  assert.deepEqual(f.requests[1].message.entries, [{ href: href(1), postId: "b" }]);
  f.requests[1].resolve({ imported: [0] });
  await f.frame();
  assert.equal(f.marks.length, 1);
  f.cards[0] = card(2, image);
  f.observers.mutation.notify();
  await f.frame();
  assert.equal(f.marks.length, 0);
  image.remove();
  f.observers.mutation.notify();
  f.requests[2].resolve({ imported: [0] });
  await f.frame();
  assert.equal(f.marks.length, 0);
  assert.equal(f.observers.size.targets.has(image), false);
  assert.equal(f.observers.intersection.targets.has(image), false);
});

test("refresh, route changes, errors and context invalidation discard obsolete hits", async () => {
  const f = fixture();
  f.cards.push({ ...card(1, null), detail: true });
  await f.frame();
  f.refresh();
  await f.frame();
  f.requests[1].resolve({ imported: [] });
  f.requests[0].resolve({ imported: [0] });
  await f.frame();
  assert.equal(f.marks.length, 0);

  f.cards[0].href = href(2);
  f.navigate(2);
  await f.frame();
  assert.deepEqual(f.requests[2].message.entries, [{ href: href(2), detail: true }]);
  f.requests[2].resolve({ imported: [0] });
  await f.frame();
  assert.equal(f.marks.length, 1);
  const [[refresh, ms]] = f.timers;
  assert.ok(ms >= 20_000 && ms <= 30_000);
  refresh();
  await f.frame();
  f.requests[3].reject(new Error("unavailable"));
  await f.frame();
  assert.equal(f.marks.length, 0);
  f.refresh();
  await f.frame();
  f.requests[4].resolve({ imported: [0, -1] });
  await f.frame();
  assert.equal(f.marks.length, 0);
  f.refresh();
  await f.frame();
  f.requests[5].reject(new Error("Extension context invalidated."));
  await f.frame();
  assert.equal(f.host, undefined);
  assert.equal(f.timers.size, 0);
  assert.ok(Object.values(f.observers).every((observer) => !observer.targets.size));
});

test("only the visible top frame queries, including a detail player outside the viewport", async () => {
  const iframe = fixture({ top: false });
  iframe.cards.push({ ...card(1, null), detail: true });
  await iframe.frame();
  assert.equal(iframe.scans, 0);
  assert.equal(iframe.requests.length, 0);

  const f = fixture({ hidden: true });
  const player = f.image(0, 2100);
  f.cards.push({ ...card(1, player), detail: true });
  f.refresh();
  await f.frame();
  assert.equal(f.requests.length, 0);
  f.hide(false);
  await f.frame();
  assert.deepEqual(f.requests[0].message.entries, [{ href: href(1), detail: true }]);
  f.hide(true);
  f.requests[0].resolve({ imported: [0] });
  await f.frame();
  assert.equal(f.marks.length, 0);
  f.hide(false);
  await f.frame();
  f.requests[1].resolve({ imported: [0] });
  await f.frame();
  assert.equal(f.marks.length, 0);
  player.top = 100;
  f.intersect(player);
  await f.frame();
  assert.equal(f.marks[0].style.translate, "91px 171px");
  f.runtime.id = undefined;
  f.window.dispatchEvent(new Event("scroll"));
  await f.frame();
  assert.equal(f.host, undefined);
  assert.equal(f.timers.size, 0);
});
