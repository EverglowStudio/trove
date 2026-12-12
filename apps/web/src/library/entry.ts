import type { LibraryEntry } from "@trove/media-ui/bindings";
import { isImageFileName } from "../images/selection.ts";

export const entryKey = (entry: Pick<LibraryEntry, "itemId" | "entryId">): string => JSON.stringify([entry.itemId, entry.entryId]);

export function isLibraryThumbnailImage(entry: Pick<LibraryEntry, "kind" | "file" | "displayName">): boolean {
  return entry.kind === "File" && entry.file !== null
    && (entry.file.mediaType.startsWith("image/") || isImageFileName(entry.displayName));
}
