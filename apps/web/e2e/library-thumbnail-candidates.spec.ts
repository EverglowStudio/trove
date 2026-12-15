import { expect, test } from "playwright/test";
import { isImageExtension, isImageFileName } from "../src/images/selection.ts";
import { isLibraryThumbnailImage, visibleThumbnailEntries } from "../src/library/entry.ts";

type Candidate = Parameters<typeof isLibraryThumbnailImage>[0];
const entry = (displayName: string, mediaType = "application/octet-stream"): Candidate => ({
  kind: "File", displayName, file: { hash: "a".repeat(64), size: 1_234n, mediaType },
});

// Pure admission contracts: no browser, fixture, media owner or fabricated Ready.
test("generic local-import image names remain thumbnail candidates with their exact ItemFile", () => {
  const names = ["rgb.png", "orientation-6.jpg", "alpha.png", "srgb-icc.png", "animation.gif", "large-strip.tif", "large-tile.tif"];
  const entries = names.map(name => {
    const value = entry(name);
    Object.freeze(value.file);
    return Object.freeze(value);
  });
  const candidates = entries.filter(isLibraryThumbnailImage);
  expect(candidates).toHaveLength(names.length);
  candidates.forEach((candidate, index) => {
    expect(candidate).toBe(entries[index]);
    expect(candidate.file).toBe(entries[index]!.file);
    expect(candidate.file).toEqual({ hash: "a".repeat(64), size: 1_234n, mediaType: "application/octet-stream" });
  });
});

test("known image extensions are case insensitive and require a filename suffix", () => {
  for (const extension of ["PNG", "JPG", "JpEg", "GIF", "TIF", "TiFf"]) {
    expect(isImageExtension(extension)).toBe(true);
    expect(isImageFileName(`source.${extension}`)).toBe(true);
    expect(isLibraryThumbnailImage(entry(`source.${extension}`))).toBe(true);
  }
  expect(isImageFileName("png")).toBe(false);
  expect(isImageFileName("source.png.txt")).toBe(false);
});

test("unknown generic files and non-file rows are not thumbnail candidates", () => {
  for (const name of ["unknown", "png", "source.bin", "long-gop.mp4", "archive.cbz", "source.webp", "source.png.txt"]) {
    expect(isLibraryThumbnailImage(entry(name)), name).toBe(false);
  }
  expect(isLibraryThumbnailImage({ ...entry("source.png", "image/png"), kind: "Folder" })).toBe(false);
  expect(isLibraryThumbnailImage({ ...entry("source.png"), file: null })).toBe(false);
});

test("explicit image MIME remains a thumbnail hint without a known extension", () => {
  expect(isLibraryThumbnailImage(entry("source.bin", "image/png"))).toBe(true);
  expect(isLibraryThumbnailImage(entry("source", "image/tiff"))).toBe(true);
});

test("scroll and reorder preserve visible aliases within the supplied row limit", () => {
  const image = (id: string) => ({ ...entry(id + ".png"), itemId: "image", entryId: id });
  const first = image("a");
  const second = image("b");
  const last = image("c");
  const other = { ...entry("other.bin"), itemId: "other", entryId: null };
  const page = [first, other, second, last];
  expect(visibleThumbnailEntries(page, 0, () => true)).toEqual([]);
  expect(visibleThumbnailEntries(page, 2, () => true)).toEqual([first, second]);
  expect(visibleThumbnailEntries(page, 2, row => row !== first)).toEqual([second, last]);
  expect(visibleThumbnailEntries([last, first, second], 1, () => true)).toEqual([last]);
});
