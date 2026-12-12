import { expect, test } from "playwright/test";
import type { LibraryEntry, TroveLibrary, TroveLibraryMedia } from "@trove/media-ui/bindings";
import { entryKey, LibrarySelections } from "../src/library/selection.ts";

const row = (entryId: string | null): LibraryEntry => ({
  itemId: "item", entryId, displayName: entryId ?? "root", kind: "File",
  file: { hash: "a".repeat(64), size: 10n, mediaType: "image/png" },
});
const mount = { isConnected: true } as HTMLElement;

function signal() {
  let release!: () => void;
  const wait = new Promise<void>(resolve => { release = resolve; });
  return { wait, release };
}

// Only the browser handoff is exercised. No media state or Ready result is synthesized.
function source() {
  const opened = signal();
  const deliver = signal();
  const view = { closing: false, closed: false };
  const events: string[] = [];
  const handle = {
    async close() { events.push("closed"); },
    dispose() { events.push("disposed"); },
  } as TroveLibraryMedia;
  const library = {
    snapshot: () => view,
    async openEntry(entry: LibraryEntry) {
      events.push(entryKey(entry));
      opened.release();
      await deliver.wait;
      return handle;
    },
  } as TroveLibrary;
  return { library, view, handle, events, opened, deliver };
}

test("the selected alias reaches the opener and late results cannot replace a different Library", async () => {
  const slot = new LibrarySelections();
  const first = source(), next = source();
  const aliases = [row("one"), row("two"), row(null)];
  expect(new Set(aliases.map(entryKey)).size).toBe(3);
  const selected = aliases[1]!;
  const old = slot.select(first.library, selected, mount);
  const attached: TroveLibraryMedia[] = [];
  const opening = slot.open(old, null, async () => true, media => attached.push(media));
  await first.opened.wait;
  const current = slot.select(next.library, selected, mount);
  slot.clear(first.library);
  next.deliver.release();
  await slot.open(current, null, async () => true, media => attached.push(media));
  first.deliver.release();
  await opening;
  expect(slot.forLibrary(first.library)).toBeNull();
  expect(slot.forLibrary(next.library)).toBe(current);
  expect(first.events).toEqual([entryKey(selected), "closed", "disposed"]);
  expect(next.events).toEqual([entryKey(selected)]);
  expect(attached).toEqual([next.handle]);
});

for (const reason of ["media close", "Library shutdown", "same row selected again", "mount removed"]) {
  test(`a pending original drains without attachment after ${reason}`, async () => {
    const slot = new LibrarySelections();
    const owner = source();
    const node = { isConnected: true };
    const selection = slot.select(owner.library, row(null), node as HTMLElement);
    const opening = slot.open(selection, null, async () => true, () => { throw new Error("stale attachment"); });
    await owner.opened.wait;
    if (reason === "media close") slot.clear();
    if (reason === "Library shutdown") owner.view.closing = true;
    if (reason === "same row selected again") slot.select(owner.library, selection.entry, mount);
    if (reason === "mount removed") node.isConnected = false;
    owner.deliver.release();
    await opening;
    expect(owner.events).toEqual([entryKey(selection.entry), "closed", "disposed"]);
  });
}

test("retirement hides the old preview immediately and waits for unused output cleanup", async () => {
  const slot = new LibrarySelections();
  const owner = source();
  const selection = slot.select(owner.library, row("alias"), mount);
  const drain = signal();
  selection.onRetire = () => owner.events.push("hidden");
  const opening = slot.open(selection, owner.handle, async () => {
    await drain.wait;
    return true;
  }, () => { throw new Error("stale attachment"); });
  slot.clear(owner.library);
  expect(owner.events).toEqual(["hidden"]);
  drain.release();
  await opening;
  expect(owner.events).toEqual(["hidden", "closed", "disposed"]);
});

test("a queued output is disposed even when its close fails after replacement", async () => {
  const slot = new LibrarySelections();
  const owner = source();
  const selection = slot.select(owner.library, row("one"), mount);
  const next = slot.select(owner.library, row("two"), mount);
  const error = new Error("cleanup failed");
  owner.handle.close = async () => { throw error; };
  await expect(slot.open(selection, owner.handle, async () => true, () => { throw new Error("stale attachment"); }))
    .rejects.toBe(error);
  expect(owner.events).toEqual(["disposed"]);
  expect(slot.forLibrary(owner.library)).toBe(next);
});
