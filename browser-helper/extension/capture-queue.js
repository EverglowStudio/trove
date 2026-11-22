import { uuidv7 } from "./uuidv7.js";
import { ENDPOINT, MAX_CAPTURE_BYTES, submitCapture } from "./protocol.js";
import { hasPageAdapter, preparePageCapture } from "./page-capture.js";

export const MAX_HANDOFFS = 32;
export const MAX_HANDOFF_BYTES = 64 * 1024;
export const CAPTURE_TTL_MS = 300_000;
// At most 32 original 64 KiB envelopes, including JSON string escaping and metadata.
const MAX_JOURNAL_BYTES = 4 * 1024 * 1024 + 64 * 1024;
const encoder = new TextEncoder();
const providerPattern = /^[A-Za-z0-9._-]{1,64}$/;
const states = new Set(["unsent", "unknown", "accepted", "claimed", "revoked", "removed"]);
const uuidPattern = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;

export class CaptureQueueError extends Error {}

export const ISSUES = Object.freeze({
  stopped: "Sending stopped. The current handoff may have been received.",
  network: "The helper could not be reached. Retry uses the original handoff.",
  authorization: "Authorization or the capture expired. Check Trove before reconnecting.",
  capacity: "The helper's 32-entry inbox is full, including claimed and removed entries until expiry.",
  budget: "The helper rejected this handoff's size.",
  format: "The helper rejected this capture format.",
  scope: "The helper rejected this extension or credential origin.",
  conflict: "The helper could not confirm this original handoff. Check Trove.",
  receipt: "The helper response could not confirm acceptance. Retry uses the original handoff.",
  receiver: "The helper could not confirm this request.",
  removal: "Removal is unconfirmed. Retry Remove or check Trove; claimed tasks must be cancelled there.",
  absent: "Removal was not confirmed. A previous send may still arrive; check Trove or retry Remove.",
});

function sendIssue(error) {
  if (["AbortError", "TimeoutError"].includes(error?.name)) return "stopped";
  if (error instanceof TypeError) return "network";
  // protocol.js deliberately exposes fixed messages rather than response bodies.
  const codes = new Map([
    ["The capture format is not supported.", "format"],
    ["Authorization or capture expired. Reconnect and capture again.", "authorization"],
    ["The helper rejected this extension or credential origin.", "scope"],
    ["This capture was already used. Check the existing handoff.", "conflict"],
    ["The selection exceeds the capture budget.", "budget"],
    ["The helper inbox is full. Try after earlier captures expire.", "capacity"],
    ["The helper could not receive this capture.", "receiver"],
  ]);
  return codes.get(error?.message) ?? "receipt";
}

function validateBody(entry) {
  if (typeof entry.body !== "string" || encoder.encode(entry.body).length > MAX_HANDOFF_BYTES
      || encoder.encode(entry.body).length > MAX_CAPTURE_BYTES) {
    throw new CaptureQueueError("Each handoff must fit the 64 KiB Trove input budget. Reduce the selection or sign-in material.");
  }
  const capture = JSON.parse(entry.body);
  if (JSON.stringify(capture) !== entry.body || capture.version !== 1 || capture.capture_id !== entry.id
      || capture.provider !== entry.provider || capture.captured_at_ms !== entry.capturedAt
      || capture.expires_at_ms !== entry.expiresAt || !Array.isArray(capture.media)
      || capture.media.length !== entry.selection.length
      || (entry.provider === "browser" && capture.media.length !== 1)) {
    throw new CaptureQueueError("The saved original handoff is invalid. Check Trove before continuing.");
  }
}

function validateReceipt(value, entry) {
  const fields = ["version", "capture_id", "page_id", "media_ids", "expires_at_ms", "state"];
  if (!value || typeof value !== "object" || Array.isArray(value)
      || Object.keys(value).length !== fields.length || !fields.every((field) => Object.hasOwn(value, field))
      || value.version !== 1 || value.capture_id !== entry.id
      || typeof value.page_id !== "string" || !/^page:[0-9a-f]{64}$/.test(value.page_id)
      || !Array.isArray(value.media_ids) || value.media_ids.length !== entry.selection.length
      || !value.media_ids.every((id) => typeof id === "string" && /^media:[0-9a-f]{64}$/.test(id))
      || value.expires_at_ms !== entry.expiresAt
      || !["accepted", "claimed", "revoked"].includes(value.state)) {
    throw new CaptureQueueError("Invalid helper receipt. The handoff result is unconfirmed.");
  }
  return value;
}

// Only generic files are independent targets. Site adapters keep their original
// selection contract, including grouped share selections.
export function prepareHandoffs(snapshot, selection, headers, includeSession,
  now = Date.now(), makeId = uuidv7) {
  if (!selection.length || selection.length > 128 || new Set(selection).size !== selection.length
      || selection.some((index) => !Number.isInteger(index) || index < 0 || !snapshot.media[index])) {
    throw new CaptureQueueError("Choose files from the current scan.");
  }
  const provider = snapshot.provider ?? "browser";
  if (typeof provider !== "string" || !providerPattern.test(provider)
      || (provider !== "browser" && !hasPageAdapter(provider))) {
    throw new CaptureQueueError("This page requires a supported site adapter.");
  }
  if (provider === "browser" && selection.length > MAX_HANDOFFS) {
    throw new CaptureQueueError("Choose at most 32 files. Serial sending does not increase the helper's inbox capacity.");
  }
  if (headers.media.length !== selection.length) throw new CaptureQueueError("The selected file headers changed. Scan again.");
  const groups = provider === "browser" ? selection.map((_, offset) => [offset]) : [selection.map((_, offset) => offset)];
  return groups.map((offsets) => {
    const selected = offsets.map((offset) => selection[offset]);
    const capture = preparePageCapture(snapshot, selected.map((index) => snapshot.media[index]),
      { page: headers.page, media: offsets.map((offset) => headers.media[offset]) }, makeId(), now);
    const entry = { id: capture.capture_id, provider, capturedAt: capture.captured_at_ms,
      expiresAt: capture.expires_at_ms, selection: selected, includeSession,
      state: "unsent", removePending: false, issue: null, receipt: null, body: JSON.stringify(capture) };
    validateBody(entry);
    return entry;
  });
}

function readJournal(journal) {
  if (journal === undefined) return [];
  if (journal?.version !== 1 || !Array.isArray(journal.entries) || journal.entries.length > MAX_HANDOFFS
      || encoder.encode(JSON.stringify(journal)).length > MAX_JOURNAL_BYTES) {
    throw new CaptureQueueError("The saved handoff queue cannot be restored. Check Trove before continuing.");
  }
  const ids = new Set();
  return journal.entries.map((source) => {
    const entry = structuredClone(source);
    if (!uuidPattern.test(entry.id) || ids.has(entry.id) || !states.has(entry.state)
        || typeof entry.provider !== "string" || !providerPattern.test(entry.provider)
        || !Number.isSafeInteger(entry.capturedAt) || entry.capturedAt < 0
        || entry.expiresAt !== entry.capturedAt + CAPTURE_TTL_MS
        || typeof entry.includeSession !== "boolean" || typeof entry.removePending !== "boolean"
        || !(entry.issue === null || Object.hasOwn(ISSUES, entry.issue))
        || !Array.isArray(entry.selection) || !entry.selection.length || entry.selection.length > 128
        || entry.selection.some((index) => !Number.isInteger(index) || index < 0 || index >= 128)
        || new Set(entry.selection).size !== entry.selection.length
        || !(entry.body === null || typeof entry.body === "string")) {
      throw new CaptureQueueError("The saved handoff queue is invalid. Check Trove before continuing.");
    }
    ids.add(entry.id);
    if (entry.body !== null) validateBody(entry);
    if (entry.receipt !== null) {
      validateReceipt(entry.receipt, entry);
      if (entry.receipt.state !== entry.state) throw new CaptureQueueError("The saved handoff receipt is inconsistent. Check Trove before continuing.");
    }
    return entry;
  });
}

// This controller owns only the bounded browser handoff journal. Rust owns jobs,
// download state and task cancellation. Persist must finish before any HTTP side effect.
export class CaptureQueue {
  #entries;
  #persist;
  #now;
  #changed;
  #busy = false;
  #storageFailed = false;

  constructor({ journal, persist, now = Date.now, changed = () => {} }) {
    this.#entries = readJournal(journal);
    this.#persist = persist;
    this.#now = now;
    this.#changed = changed;
    for (const entry of this.#entries) {
      if (entry.expiresAt > now() && ["unsent", "unknown"].includes(entry.state) && entry.body === null) {
        throw new CaptureQueueError("An original handoff is missing. Check Trove before continuing.");
      }
    }
  }

  get busy() { return this.#busy; }
  get storageFailed() { return this.#storageFailed; }
  get nextExpiry() {
    const now = this.#now();
    return Math.min(...this.#entries.filter((entry) => entry.body !== null || entry.expiresAt > now)
      .map((entry) => entry.expiresAt));
  }
  get entries() {
    return this.#entries.map(({ body, ...entry }) => ({ ...structuredClone(entry),
      names: body === null ? [] : JSON.parse(body).media.map((media) => media.display_name),
      expired: entry.expiresAt <= this.#now() }));
  }
  get pending() {
    return this.entries.some((entry) => !entry.expired && (["unsent", "unknown"].includes(entry.state) || entry.removePending));
  }

  async #operate(action) {
    if (this.#busy || this.#storageFailed) throw new CaptureQueueError("Reopen the popup to restore its saved handoffs before continuing.");
    this.#busy = true;
    this.#changed();
    try { return await action(); }
    finally { this.#busy = false; this.#changed(); }
  }

  #expireBodies() {
    for (const entry of this.#entries) if (entry.expiresAt <= this.#now()) entry.body = null;
  }

  async #save() {
    this.#expireBodies();
    const journal = structuredClone({ version: 1, entries: this.#entries });
    if (encoder.encode(JSON.stringify(journal)).length > MAX_JOURNAL_BYTES) {
      this.#storageFailed = true;
      throw new CaptureQueueError("The in-memory handoff journal exceeds its budget. Reopen the popup before continuing.");
    }
    try { await this.#persist(journal); }
    catch {
      this.#storageFailed = true;
      throw new CaptureQueueError("Could not save the original handoffs in browser memory. Sending stopped; reopen the popup before continuing.");
    }
    this.#changed();
  }

  async expire() { return this.#operate(() => this.#save()); }

  async enqueue(entries) {
    return this.#operate(async () => {
      if (this.pending) throw new CaptureQueueError("Resolve the original pending handoffs before changing the selection.");
      if (!entries.length || this.#entries.length + entries.length > MAX_HANDOFFS) {
        throw new CaptureQueueError("The queue holds at most 32 entries. Clear expired records first; live claimed and removed entries still count.");
      }
      const next = readJournal({ version: 1, entries: [...this.#entries, ...entries] });
      if (entries.some((entry) => entry.state !== "unsent" || entry.removePending
          || entry.capturedAt > this.#now() || entry.expiresAt <= this.#now() || entry.body === null)) {
        throw new CaptureQueueError("The prepared handoffs expired or changed. Scan again.");
      }
      this.#entries = next;
      await this.#save();
    });
  }

  async send(pairing, signal) {
    return this.#operate(async () => {
      await this.#save();
      // An uncertain DELETE must never turn back into a POST that could accept a
      // previously unsent capture. Resolve removal or let its original TTL elapse.
      if (this.#entries.some((entry) => entry.removePending && entry.expiresAt > this.#now())) return;
      for (const entry of this.#entries) {
        if (signal.aborted) break;
        if (entry.expiresAt <= this.#now() || !["unsent", "unknown"].includes(entry.state)) continue;
        if (!pairing || pairing.expires_at_ms <= this.#now()) {
          entry.issue = "authorization";
          await this.#save();
          break;
        }
        const previous = entry.state;
        entry.state = "unknown";
        entry.issue = null;
        await this.#save();
        if (signal.aborted || entry.expiresAt <= this.#now()) {
          // This live controller knows dispatch never began. A destroyed popup
          // instead leaves the earlier conservative unknown checkpoint intact.
          entry.state = previous;
          await this.#save();
          break;
        }
        try {
          // Our canonical JSON body is reserialized unchanged by submitCapture.
          // No recapture, cookie reread, new ID or extended expiry on retry.
          const receipt = validateReceipt(await submitCapture(JSON.parse(entry.body), pairing.token,
            AbortSignal.any([signal, AbortSignal.timeout(15_000)])), entry);
          entry.state = receipt.state;
          entry.receipt = receipt;
          entry.body = null;
        } catch (error) {
          entry.issue = sendIssue(error);
          await this.#save();
          break;
        }
        await this.#save();
      }
      await this.#save();
    });
  }

  async remove(id, pairing, signal) {
    return this.#operate(async () => {
      const entry = this.#entries.find((entry) => entry.id === id);
      if (!entry || entry.expiresAt <= this.#now() || !["unsent", "unknown", "accepted"].includes(entry.state)) return;
      if (entry.state === "unsent") {
        entry.state = "removed";
        entry.issue = null;
        entry.body = null;
        await this.#save();
        return;
      }
      if (!pairing || pairing.expires_at_ms <= this.#now()) {
        entry.issue = "authorization";
        await this.#save();
        return;
      }
      entry.removePending = true;
      entry.issue = "removal";
      await this.#save();
      if (signal.aborted || entry.expiresAt <= this.#now()) return;
      try {
        const response = await fetch(`${ENDPOINT}/${entry.id}`, {
          method: "DELETE", redirect: "error", credentials: "omit", cache: "no-store",
          signal: AbortSignal.any([signal, AbortSignal.timeout(15_000)]),
          headers: { authorization: `Bearer ${pairing.token}` },
        });
        await response.body?.cancel();
        if (response.status === 204) {
          entry.state = "revoked";
          if (entry.receipt) entry.receipt = { ...entry.receipt, state: "revoked" };
          entry.removePending = false;
          entry.issue = null;
          entry.body = null;
        } else entry.issue = response.status === 401 ? "authorization" : response.status === 404 ? "absent" : "removal";
      } catch { entry.issue = "removal"; }
      await this.#save();
    });
  }

  async clearExpired() {
    return this.#operate(async () => {
      this.#entries = this.#entries.filter((entry) => entry.expiresAt > this.#now());
      await this.#save();
    });
  }
}
