import type { LibraryEntry, TroveLibrary, TroveLibraryMedia } from "@trove/media-ui/bindings";

export const entryKey = (entry: Pick<LibraryEntry, "itemId" | "entryId">): string => JSON.stringify([entry.itemId, entry.entryId]);

export interface LibrarySelection {
  library: TroveLibrary;
  entry: LibraryEntry;
  mount: HTMLElement;
  onRetire?: () => void;
}

/** One renderer slot shared by all Library connections. Rust owns the media and its version. */
export class LibrarySelections {
  private current: LibrarySelection | null = null;

  select(library: TroveLibrary, entry: LibraryEntry, mount: HTMLElement): LibrarySelection {
    this.clear();
    this.current = { library, entry, mount };
    return this.current;
  }

  clear(library?: TroveLibrary): void {
    if (this.current && (!library || this.current.library === library)) this.cancel(this.current);
  }

  cancel(selection: LibrarySelection): void {
    if (this.current !== selection) return;
    this.current = null;
    selection.onRetire?.();
  }

  forLibrary(library: TroveLibrary): LibrarySelection | null {
    const selection = this.current;
    return selection && selection.library === library && this.isCurrent(selection) ? selection : null;
  }

  isCurrent(selection: LibrarySelection): boolean {
    if (this.current !== selection || !selection.mount.isConnected) return false;
    const view = selection.library.snapshot();
    return !view.closing && !view.closed;
  }

  async open(selection: LibrarySelection, output: TroveLibraryMedia | null,
    prepare: () => Promise<boolean>, attach: (media: TroveLibraryMedia) => void): Promise<void> {
    let media = output;
    try {
      if (!this.isCurrent(selection) || !(await prepare()) || !this.isCurrent(selection)) return;
      media ??= await selection.library.openEntry(selection.entry);
      if (!this.isCurrent(selection)) return;
      attach(media);
      media = null;
    } finally {
      if (media) {
        try { await media.close(); } finally { media.dispose(); }
      }
    }
  }
}
