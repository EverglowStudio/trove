import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";

// The actual popup's nodes with a small DOM adapter. This verifies text and
// structure; it is not a substitute for a browser's rendered pixels.
class Element {
  children = [];
  dataset = Object.create(null);
  attributes = new Map();
  listeners = new Map();
  ownText = "";
  constructor(tagName) { this.tagName = tagName; }
  set innerHTML(_value) { assert.fail("Account status must never interpolate HTML"); }
  set textContent(value) { this.ownText = String(value); this.children = []; }
  get textContent() { return this.ownText + this.children.map((child) => child.textContent).join(""); }
  append(...children) { this.children.push(...children); }
  replaceChildren(...children) { this.ownText = ""; this.children = children; }
  setAttribute(name, value) { this.attributes.set(name, String(value)); }
  addEventListener(name, listener) { this.listeners.set(name, listener); }
  removeEventListener(name, listener) { if (this.listeners.get(name) === listener) this.listeners.delete(name); }
}

export async function accountStatusDocument() {
  const html = await readFile(new URL("../popup.html", import.meta.url), "utf8");
  const elements = new Map([...html.matchAll(/<([a-z][a-z0-9-]*)\b[^>]*\bid="([^"]+)"[^>]*>/gi)]
    .map(([, tag, id]) => [id, new Element(tag)]));
  return { elements, getElementById(id) { assert.ok(elements.has(id), `actual popup contains #${id}`); return elements.get(id); },
    createElement: (tag) => new Element(tag) };
}

export function descendants(element, tag) {
  return element.children.flatMap((child) => [...(child.tagName === tag ? [child] : []), ...descendants(child, tag)]);
}
