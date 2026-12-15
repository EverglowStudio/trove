import type { LibraryEntry } from "@trove/media-ui/bindings";
import { isImageFileName } from "../images/selection.ts";

export const entryKey = (entry: Pick<LibraryEntry, "itemId" | "entryId">): string => JSON.stringify([entry.itemId, entry.entryId]);

export function isLibraryThumbnailImage(entry: Pick<LibraryEntry, "kind" | "file" | "displayName">): boolean {
  return entry.kind === "File" && entry.file !== null
    && (entry.file.mediaType.startsWith("image/") || isImageFileName(entry.displayName));
}

/** Visit only image candidates, in the current Rust page order. */
export function visibleThumbnailEntries(entries: readonly LibraryEntry[], maxRows: number,
  isVisible: (entry: LibraryEntry) => boolean): LibraryEntry[] {
  const rows: LibraryEntry[] = [];
  for (const entry of entries) {
    if (rows.length >= maxRows) break;
    if (isLibraryThumbnailImage(entry) && isVisible(entry)) rows.push(entry);
  }
  return rows;
}
