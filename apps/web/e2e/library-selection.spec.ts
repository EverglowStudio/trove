import { expect, test } from "playwright/test";
import { entryKey } from "../src/library/entry.ts";
import { bootLibrary, closeLibrary, libraryOpened } from "./library-support/browser.ts";
import { libraryInput } from "./library-support/input.ts";

test.use({ trace: "off", screenshot: "off", video: "off" });

test("aliases and the root of one item have distinct selection keys", () => {
  expect(new Set(["one", "two", null].map(entryId => entryKey({ itemId: "item", entryId }))).size).toBe(3);
});

for (const reason of ["media close", "Library shutdown", "same row selected again", "mount removed", "backend failure"]) {
  test(`a pending selection releases the real Rust output after ${reason}`, async ({ page }) => {
    const input = libraryInput();
    await bootLibrary(page, input);
    await libraryOpened(page);
    await page.evaluate(parent => window.__troveLibrary.library()!.showDirectory(parent), input.media.parentItemId);
    await expect(page.getByTestId(`library-item-${input.media.itemId}`)).toBeVisible();
    const result = await page.evaluate(async ({ itemId, reason }) => {
      const { ready, LibrarySelections, releaseReference, UniffiError, mediaError } = window.__troveMedia;
      const api = await ready;
      const slot = new LibrarySelections();
      const library = window.__troveLibrary.library()!;
      const entry = library.snapshot().entries.find(value => value.itemId === itemId)!;
      const mount = document.body.appendChild(document.createElement("div"));
      const selection = slot.select(library, entry, mount);
      const output = await library.openEntry(entry);
      const info = output.info();
      const session = output.media();
      const events: string[] = [];
      selection.onRetire = () => events.push("hidden");
      try {
        if (reason === "backend failure") {
          const backend = session.attachBackend();
          try {
            // The browser binding attaches the Rust backend on the first pull.
            if ((await backend.next()).done) throw new Error("The backend stream ended before opening");
            const request = session.command({ tag: "Close" });
            const closing = await backend.next();
            if (closing.done || closing.value.target.intent !== "Closed" || closing.value.sequence !== request.sequence
                || closing.value.generation !== request.generation) throw new Error("Missing terminal backend Close");
            session.reportBackend({ sequence: request.sequence, generation: request.generation,
              event: { tag: "Closed", result: { firstError: mediaError("Backend cleanup failed", "Backend"),
                cleanupErrors: [], omittedCleanupErrors: 0 } } });
          } finally { await backend.cancel(); }
        }
        let resume!: () => void;
        const gate = new Promise<boolean>(resolve => { resume = () => resolve(true); });
        const opening = slot.open(selection, output, () => gate, () => { throw new Error("stale attachment"); });
        if (reason === "media close") slot.clear(library);
        else if (reason === "Library shutdown") library.beginClose();
        else if (reason === "mount removed") mount.remove();
        else slot.select(library, entry, mount);
        const before = [...events];
        resume();
        const failure = await opening.then(() => null, error => {
          if (!(error instanceof api.LibraryError)) throw error;
          return error.variant;
        });
        const state = session.snapshot();
        let released = false;
        try { output.info(); }
        catch (error) { released = error instanceof UniffiError && error.errorName === "UniffiUseAfterDispose"; }
        return { before, released, failure, phase: state.phase, resources: state.budget.resources,
          selected: info.itemId === entry.itemId && info.entryId === entry.entryId };
      } finally { mount.remove(); releaseReference(session); }
    }, { itemId: input.media.itemId, reason });
    expect(result).toEqual({ before: ["mount removed", "Library shutdown"].includes(reason) ? [] : ["hidden"],
      released: true, failure: reason === "backend failure" ? "Media" : null, phase: "Closed", resources: 0, selected: true });
    await closeLibrary(page, reason !== "backend failure");
  });
}
