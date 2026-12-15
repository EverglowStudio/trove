import { expect, test } from "playwright/test";
import type { LibraryEntry } from "@trove/media-ui/bindings";
import { visibleThumbnailEntries } from "../src/library/entry.ts";

type Candidate = Pick<LibraryEntry, "kind" | "file" | "displayName">;
const entry = (displayName: string, mediaType = "application/octet-stream"): Candidate => ({
  kind: "File", displayName, file: { hash: "a".repeat(64), size: 1_234n, mediaType },
});

// Rust tests cover which names and MIME types select the image reader.
test("scroll and reorder preserve visible aliases within the supplied row limit", () => {
  const image = (id: string) => ({ ...entry(id + ".png"), itemId: "image", entryId: id });
  const first = image("a");
  const second = image("b");
  const last = image("c");
  const other = { ...entry("other.bin"), itemId: "other", entryId: null };
  const folder = { ...other, kind: "Folder" as const };
  const page = [first, other, folder, { ...other, file: null }, second, last];
  const visible = (row: LibraryEntry) => row !== other;
  expect(visibleThumbnailEntries(page, 0, visible)).toEqual([]);
  const rows = visibleThumbnailEntries(page, 2, visible);
  expect(rows).toEqual([first, second]);
  expect(rows[0]).toBe(first);
  expect(rows[0]?.file).toBe(first.file);
  expect(visibleThumbnailEntries(page, 2, row => visible(row) && row !== first)).toEqual([second, last]);
  expect(visibleThumbnailEntries([last, first, second], 1, () => true)).toEqual([last]);
});
