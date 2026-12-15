import type { LibraryEntry } from "@trove/media-ui/bindings";

export const entryKey = (entry: Pick<LibraryEntry, "itemId" | "entryId">): string => JSON.stringify([entry.itemId, entry.entryId]);

/** Preserve page order and aliases while measuring the Rust row limit. */
export function visibleThumbnailEntries(entries: readonly LibraryEntry[], maxRows: number,
  isCandidate: (entry: LibraryEntry) => boolean): LibraryEntry[] {
  const rows: LibraryEntry[] = [];
  for (const entry of entries) {
    if (rows.length >= maxRows) break;
    if (entry.kind === "File" && entry.file !== null && isCandidate(entry)) rows.push(entry);
  }
  return rows;
}
