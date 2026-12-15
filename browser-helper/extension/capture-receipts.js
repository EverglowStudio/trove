import { uuidv7 } from "./uuidv7.js";
import { MAX_MEDIA } from "./protocol.js";

const SESSION_KEY = "troveCaptureReceipts";
const MAX_BATCHES = 16;
const UUID_V7 = /^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/;
const validV7 = (value) => typeof value === "string" && UUID_V7.test(value);

// Capture IDs originate in adapters and follow Capture::validate_structure.
// Bind them to this request without keeping adapter text in the journal or UI.
async function captureKey(requestId, captureId) {
  if (typeof captureId !== "string" || !/^[A-Za-z0-9_.-]{1,128}$/.test(captureId)) throw new Error("capture");
  const bytes = new TextEncoder().encode(`trove-capture-v1:${requestId}:${captureId}`);
  const digest = new Uint8Array(await crypto.subtle.digest("SHA-256", bytes));
  return Array.from(digest, (b) => b.toString(16).padStart(2, "0")).join("");
}

const time = (value) => Number.isSafeInteger(value) && value >= 0 ? value : null;
const errors = new Set(["expired", "invalid_request", "host_unavailable", "node_offline",
  "local_only", "missing_scheduler", "missing_plugin", "missing_route", "no_ready_account",
  "ambiguous_account", "conflict", "not_found", "unconfirmed", "failed"]);
const admissions = new Set(["unsent", "rejected", "submitted", "admitted", "unknown"]);
const cancellations = new Set(["cancelled", "already_settled", "unknown", "failed"]);
const duration = (start) => Math.round(performance.now() - start);

// Follow the dispatch order, including a single work command owning several
// selected children and a media-less snapshot materialized in snapshot order.
function commandGroups({ capture, chosen }, selectable) {
  const ordinal = (item) => selectable.indexOf(item) + 1;
  const media = capture.media ?? [];
  const selected = new Set(capture.selected_asset_ids ?? []);
  const byKey = new Map(chosen.map((item) => [item.id, item]));
  for (const item of chosen) if (item.sourceKey) byKey.set(item.sourceKey, item);

  // A work-level media entry carries the child selection to the provider.
  if (media.length === 1 && capture.provider !== "browser") {
    return [chosen.map(ordinal)];
  }
  if (!media.length && capture.observed_snapshot) {
    return capture.observed_snapshot.assets
      .filter((asset) => !selected.size || selected.has(asset.asset_id))
      .map((asset) => [ordinal(byKey.get(asset.asset_id))]);
  }

  // Browser ordinal tokens describe already filtered media. Their positions
  // may be relative to Deep Search, unlike the ordinals in the whole popup.
  const ordinals = capture.provider === "browser" && [...selected].some((id) => id.startsWith("#ordinal="));
  if (ordinals && (selected.size !== media.length || [...selected].some((id) => !/^#ordinal=[1-9][0-9]*$/.test(id)))) {
    throw new Error("selection");
  }
  const byUrl = new Map(chosen.filter((item) => item.url).map((item) => [item.url, item]));
  const groups = [];
  for (const [index, item] of media.entries()) {
    const choice = byKey.get(item.source_key) ?? byUrl.get(item.url);
    if (selected.size && !ordinals && !selected.has(item.source_key)) {
      // Computed media IDs come from Rust. Only match one already supplied
      // by the adapter for this candidate, never derive one from a locator.
      const mediaId = choice?.mediaExternalId ?? choice?.media_external_id ?? choice?.id;
      if (!mediaId?.startsWith("media:") || !selected.has(mediaId)) continue;
    }
    // Positional matching is only safe for an already narrowed, unkeyed list.
    const match = choice ?? (media.length === chosen.length && !item.source_key ? chosen[index] : null);
    groups.push([ordinal(match)]);
  }
  return groups;
}

export function captureBatch(submissions, selectable, click) {
  const prepared = performance.now();
  const entries = submissions.map(({ capture, chosen }) => {
    const groups = commandGroups({ capture, chosen }, selectable);
    const ordinals = groups.flat();
    if (!chosen.length || ordinals.length !== chosen.length || ordinals.includes(0)
        || new Set(ordinals).size !== chosen.length) throw new Error("selection");
    return { capture_id: capture.capture_id, groups };
  });
  // Measure encoding separately from Chrome's transport, which is not timed by its API.
  const encoding = performance.now();
  for (const { capture } of submissions) JSON.stringify(capture);
  return { id: uuidv7(), clicked_at_ms: click.at, selection_ms: click.selection,
    prepare_ms: Math.round(prepared - click.start), encode_ms: duration(encoding), entries };
}

async function newBatch(raw, node) {
  if (!validV7(raw?.id) || !Array.isArray(raw.entries) || !raw.entries.length || raw.entries.length > 2
      || typeof node !== "string" || !/^[\w.:-]{1,128}$/.test(node)) throw new Error("batch");
  const ordinals = new Set();
  const captures = new Set();
  const entries = await Promise.all(raw.entries.map(async ({ capture_id, groups }) => {
    if (captures.has(capture_id) || !Array.isArray(groups)
        || !groups.length || groups.length > MAX_MEDIA) throw new Error("capture");
    captures.add(capture_id);
    const commands = groups.map((group) => {
      if (!Array.isArray(group) || !group.length || group.length > MAX_MEDIA) throw new Error("group");
      for (const ordinal of group) {
        if (!Number.isSafeInteger(ordinal) || ordinal < 1 || ordinals.has(ordinal)) throw new Error("ordinal");
        ordinals.add(ordinal);
      }
      return { command_id: uuidv7(), ordinals: [...group], admission: "unsent" };
    });
    const request_id = uuidv7();
    return { capture_key: await captureKey(request_id, capture_id), request_id, commands };
  }));
  return { id: raw.id, clicked_at_ms: time(raw.clicked_at_ms), selection_ms: time(raw.selection_ms),
    prepare_ms: time(raw.prepare_ms), encode_ms: time(raw.encode_ms), target_node_id: node, entries };
}

function receiptCommand(command, reply) {
  if (!validV7(reply?.command_id) || reply.command_id !== command.command_id || !admissions.has(reply.admission)
      || (reply.error != null && !errors.has(reply.error))
      || (reply.cancellation != null && !cancellations.has(reply.cancellation))
      || (reply.admission === "admitted" && (reply.error || time(reply.start_ms) == null
        || time(reply.submit_ms) == null || time(reply.source_ms) == null))) return null;
  return { command_id: command.command_id, ordinals: command.ordinals, admission: reply.admission,
    error: reply.error ?? null, error_id: validV7(reply.error_id) ? reply.error_id : null,
    source_ms: time(reply.source_ms), submit_ms: time(reply.submit_ms), start_ms: time(reply.start_ms),
    cancellation: reply.cancellation ?? null, cancel_ms: time(reply.cancel_ms) };
}

function unresolved(entry) {
  return entry.commands.some((c) => c.admission === "unknown" || c.cancellation === "unknown");
}

export class CaptureReceipts {
  #storage;
  #ready;
  #batches = [];
  #writes = Promise.resolve();
  #changed;
  #busy = false;
  #submitting;

  constructor(storage, changed) {
    this.#storage = storage;
    this.#changed = changed;
  }

  async restore() {
    this.#ready ??= this.#storage.get(SESSION_KEY).then((stored) => {
      const values = stored[SESSION_KEY];
      if (Array.isArray(values)) this.#batches = values.slice(-MAX_BATCHES);
    });
    return this.#ready;
  }

  get batches() {
    const batches = structuredClone(this.#batches);
    if (this.#submitting) {
      for (const batch of batches) {
        const entry = batch.entries.find((e) => e.request_id === this.#submitting);
        if (entry) entry.submitting = true;
      }
    }
    return batches;
  }

  get uncertain() {
    return this.#batches.flatMap((batch) => batch.entries.filter((e) => !e.acknowledged && unresolved(e)).map((entry) => ({
      action_kind: "submit_capture", request_id: entry.request_id, capture_key: entry.capture_key,
      target_node_id: batch.target_node_id
    })));
  }

  #save() {
    const snapshot = structuredClone(this.#batches);
    const write = this.#writes.then(() => this.#storage.set({ [SESSION_KEY]: snapshot }));
    this.#writes = write.catch(() => {});
    return write;
  }

  async submit(message, send) {
    const start = performance.now();
    const { action, batch, index } = message;
    const reject = (code) => ({ result: { type: "error", code } });
    if (this.#busy) return reject("conflict");
    this.#busy = true;
    let posted = false;
    let entry;
    try {
      await this.restore();
      if (this.uncertain.length) return { result: { type: "unconfirmed", ...this.uncertain[0] } };
      let record = this.#batches.find((b) => b.id === batch.id);
      if (!record && index === 0) {
        record = await newBatch(batch, action.target_node_id);
        this.#batches = [...this.#batches.slice(1 - MAX_BATCHES), record];
      }
      const candidate = record?.entries[index];
      if (!candidate || record.target_node_id !== action.target_node_id || candidate.dispatched_at_ms != null
          || candidate.capture_key !== await captureKey(candidate.request_id, action.capture.capture_id)
          || record.entries.slice(0, index).some((e) =>
            e.commands.some((c) => c.admission !== "admitted" || c.cancellation))) return reject("conflict");
      entry = candidate;
      entry.captured_at_ms = time(action.capture.captured_at_ms);
      entry.expires_at_ms = time(action.capture.expires_at_ms);
      entry.dispatched_at_ms = Date.now();
      for (const command of entry.commands) command.admission = "unknown";
      // Never dispatch until a worker restart can recover the original command IDs.
      await this.#save();
      this.#submitting = entry.request_id;
      this.#changed();
      entry.worker_ms = duration(start);
      const sent = performance.now();
      posted = true;
      const response = await send({ ...action, command_ids: entry.commands.map((c) => c.command_id) }, entry.request_id);
      entry.roundtrip_ms = duration(sent);
      await this.accept(response);
      if (unresolved(entry)) return { result: { type: "unconfirmed", request_id: entry.request_id,
        capture_key: entry.capture_key, commands: entry.commands } };
      const success = entry.commands.every((c) => c.admission === "admitted" && !c.cancellation);
      return { result: { type: success ? "capture_submitted" : "capture_incomplete",
        request_id: entry.request_id, capture_key: entry.capture_key,
        code: entry.commands.find((c) => c.error)?.error, commands: entry.commands } };
    } catch {
      if (posted) return { result: { type: "unconfirmed", request_id: entry.request_id, capture_key: entry.capture_key } };
      for (const c of entry?.commands ?? []) c.admission = "unsent";
      return reject("invalid_request");
    } finally {
      this.#submitting = null;
      this.#busy = false;
      this.#changed();
    }
  }

  async accept({ request_id, result }) {
    const batch = this.#batches.find((b) => b.entries.some((e) => e.request_id === request_id));
    const entry = batch?.entries.find((e) => e.request_id === request_id);
    if (!entry || !unresolved(entry)) return;
    if (result?.type === "capture_report" && result.target_node_id === batch.target_node_id
        && Array.isArray(result.commands) && entry.capture_key === await captureKey(request_id, result.capture_id)
        && result.commands.length === entry.commands.length) {
      const commands = entry.commands.map((c, i) => receiptCommand(c, result.commands[i]));
      if (commands.every(Boolean)) {
        entry.commands = commands;
        entry.received_at_ms = time(result.received_at_ms);
        entry.plan_ms = time(result.plan_ms);
        entry.elapsed_ms = time(result.elapsed_ms);
        entry.artifact_digest = typeof result.artifact_digest === "string" && /^[a-f0-9]{64}$/.test(result.artifact_digest)
          ? result.artifact_digest : null;
      }
    } else if (result?.type === "error" && errors.has(result.code) && result.code !== "unconfirmed") {
      for (const command of entry.commands) {
        command.admission = "unsent";
        command.error = result.code;
      }
    }
    entry.response_at_ms = Date.now();
    await this.#save();
    this.#changed();
  }

  async acknowledge(requestId) {
    await this.restore();
    const entry = this.#batches.flatMap((b) => b.entries).find((e) => e.request_id === requestId);
    if (!entry?.checked || this.#busy || !unresolved(entry)) return;
    entry.acknowledged = true;
    await this.#save();
    this.#changed();
  }

  async reconcile(requestId, send) {
    const batch = this.#batches.find((b) => b.entries.some((e) => e.request_id === requestId));
    const entry = batch?.entries.find((e) => e.request_id === requestId);
    if (!entry || this.#busy) return;
    for (const command of entry.commands.filter((c) => c.admission === "unknown" || c.cancellation === "unknown")) {
      const { result } = await send({ kind: "get_job", node_id: batch.target_node_id, command_id: command.command_id });
      const job = result?.job;
      if (result?.type !== "job_updated" || job?.command_id !== command.command_id || job.node_id !== batch.target_node_id) continue;
      if (command.admission === "unknown" && ["running", "completed", "failed", "paused", "cancelled"].includes(job.state)) {
        command.admission = ["running", "completed"].includes(job.state) ? "admitted" : "submitted";
        command.reconciled = true;
      }
      if (command.cancellation === "unknown" && job.state === "cancelled") command.cancellation = "cancelled";
    }
    entry.checked = true;
    await this.#save();
    this.#changed();
  }
}

const RELAY_KEY = "troveRelayImports";
const MAX_RELAYS = 64;
const UUID = /^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$/;
const relayStates = new Set(["selected", "quoted", "dispatch_fenced", "accepted", "need_confirm",
  "rejected", "not_sent", "unknown", "withdrawn"]);
const relayErrors = new Set(["publication_failed", "publication_cancelled", "inspection_rejected",
  "inspection_unknown", "need_confirm", "rejected", "cancelled", "transport_error", "invalid_input",
  "ambiguous_dispatch_state", "dispatch_failed"]);

function relayReference({ target_node_id, provider, operation_id, clicked_at_ms }) {
  if (typeof target_node_id !== "string" || !/^[\w.:-]{1,128}$/.test(target_node_id)
      || typeof provider !== "string" || !/^[\w.-]{1,128}$/.test(provider)
      || typeof operation_id !== "string" || !UUID.test(operation_id) || time(clicked_at_ms) == null) return null;
  return { target_node_id, provider, operation_id, clicked_at_ms };
}

function sameRelay(a, b) {
  return a.target_node_id === b.target_node_id && a.provider === b.provider && a.operation_id === b.operation_id;
}

// Display-only fields from a matched Rust receipt. Never copy the target,
// selection, quote terms, digests or arbitrary diagnostics to a task view.
export function relayView(ref, receipt) {
  if (!receipt || !sameRelay(ref, receipt) || !relayStates.has(receipt.state)
      || !Number.isSafeInteger(receipt.revision) || receipt.revision < 1) return null;
  const name = receipt.quote?.display_name;
  const error = receipt.error_message?.replace?.(/ \(HTTP \d{3}\)$/, "");
  return {
    revision: receipt.revision, state: receipt.state,
    confirmed: Boolean(receipt.confirmation_id), ready: Boolean(receipt.ready_digest),
    published: Boolean(receipt.published_file_id), cancel_requested: Boolean(receipt.cancel_requested),
    job_command_id: typeof receipt.job_command_id === "string" && UUID.test(receipt.job_command_id) ? receipt.job_command_id : null,
    display_name: typeof name === "string" && !/[\\/:?#=\x00-\x1f]/.test(name) ? name.slice(0, 256) : null,
    size_bytes: Number.isSafeInteger(receipt.quote?.size_bytes) && receipt.quote.size_bytes >= 0
      ? receipt.quote.size_bytes : null,
    error: error ? (relayErrors.has(error) ? error : "failed") : null
  };
}

// An extension reload can discard session references. A scoped list may
// supply a read-only card on this article, never a new session import.
export function articlePublication(node, provider, request, receipt) {
  if (!request.origin_provider || !request.origin_source_target || !request.selected_key
      || request.selected_key !== receipt?.target || !UUID.test(receipt.operation_id)) return null;
  const ref = relayReference({ target_node_id: node, provider, operation_id: receipt.operation_id, clicked_at_ms: 0 });
  const view = ref && relayView(ref, receipt);
  if (!view || !(view.job_command_id || (view.published && UUID.test(receipt.published_file_id)))) return null;
  return { ...ref, receipt: view };
}

// Only references survive a worker restart. A task read can never resume an
// operation, supply a confirmation or authorize another publication.
export class RelayReceipts {
  #tasks = [];
  #storage;
  #changed;
  #writes = Promise.resolve();
  #ready;

  constructor(storage, changed) {
    this.#storage = storage;
    this.#changed = changed;
  }

  restore() {
    return this.#ready ??= (async () => {
      const stored = await this.#storage?.get(RELAY_KEY);
      const refs = stored?.[RELAY_KEY];
      if (Array.isArray(refs)) {
        const restored = refs.slice(-MAX_RELAYS).filter(Boolean).map(relayReference).filter(Boolean);
        this.#tasks = [...restored.filter((r) => !this.#tasks.some((t) => sameRelay(r, t))), ...this.#tasks].slice(-MAX_RELAYS);
      }
    })().catch(() => {});
  }

  get tasks() { return structuredClone(this.#tasks); }

  #remember(task) {
    this.#tasks = [...this.#tasks.filter((t) => t !== task && !sameRelay(t, task)).slice(1 - MAX_RELAYS), task];
    const refs = this.#tasks.map(relayReference);
    this.#writes = this.#writes.then(() => this.#storage?.set({ [RELAY_KEY]: refs })).catch(() => {});
  }

  // Manual inspection, reconciliation and withdrawal can update an import.
  // Merely browsing an operation must never create a task.
  accept(action, result) {
    if (result?.type !== "external_operation") return;
    const { target_node_id, provider, operation: { operation_id } } = action;
    const ref = { target_node_id, provider, operation_id };
    const task = this.#tasks.find((t) => sameRelay(t, ref));
    if (!task || task.pending) return;
    const view = relayView(task, result.result);
    if (!view || view.revision < (task.receipt?.revision ?? 0)) return;
    task.receipt = view;
    delete task.error;
    this.#changed();
  }

  observe({ target_node_id, provider }, operation_id) {
    const task = relayReference({ target_node_id, provider, operation_id, clicked_at_ms: Date.now() });
    if (!task) return;
    task.pending = true;
    this.#remember(task);
    this.#changed();
    return ({ result, adopted, publishing, finished }) => {
      if (!this.#tasks.includes(task)) return;
      if (adopted && result.result.operation_id !== task.operation_id) {
        // Only the importer's validated, origin-scoped list can change the ID.
        if (!UUID.test(result.result.operation_id)) return;
        task.operation_id = result.result.operation_id;
        this.#remember(task);
      }
      if (result?.type === "external_operation") {
        const view = relayView(task, result.result);
        if (view && view.revision >= (task.receipt?.revision ?? 0)) task.receipt = view;
        else task.error = "unconfirmed";
      } else if (result) {
        task.error = errors.has(result.code) ? result.code : "unconfirmed";
      }
      task.pending = !finished;
      task.publishing = Boolean(publishing);
      this.#changed();
    };
  }
}
