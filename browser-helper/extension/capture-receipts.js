import { uuidv7 } from "./uuidv7.js";
import { MAX_MEDIA } from "./protocol.js";

const SESSION_KEY = "troveCaptureReceipts";
const MAX_BATCHES = 16;
const time = (value) => Number.isSafeInteger(value) && value >= 0 ? value : null;
const errors = new Set(["expired", "invalid_request", "host_unavailable", "node_offline",
  "local_only", "missing_scheduler", "missing_plugin", "missing_route", "no_ready_account",
  "ambiguous_account", "conflict", "not_found", "unconfirmed", "failed"]);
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

// Chrome owns the session checkpoint and the port. The local native bridge
// decides which command may be sent and what a reply establishes. Serialize
// short checkpoint transactions, never hold the writer across a job RPC.
export class CaptureReceipts {
  #storage;
  #step;
  #ready;
  #records = [];
  #writes = Promise.resolve();
  #changed;
  #active = new Set();
  #submitting;

  constructor(storage, changed, step) {
    this.#storage = storage;
    this.#changed = changed;
    this.#step = step;
  }

  restore() {
    return this.#ready ??= this.#storage.get(SESSION_KEY).then((stored) => {
      const records = stored[SESSION_KEY];
      if (Array.isArray(records)) this.#records = records.slice(-MAX_BATCHES);
    });
  }

  get batches() {
    const batches = structuredClone(this.#records.map((r) => r.checkpoint));
    if (this.#submitting) {
      for (const batch of batches) {
        const entry = batch.entries.find((e) => e.request_id === this.#submitting);
        if (entry) entry.submitting = true;
      }
    }
    return batches;
  }

  get uncertain() {
    return this.#records.filter((r) => r.pending).map(({ checkpoint, pending }) => {
      const entry = checkpoint.entries[pending.index];
      return { action_kind: "submit_capture", request_id: entry.request_id,
        capture_key: entry.capture_key, target_node_id: checkpoint.target_node_id };
    });
  }

  #advance(event) {
    const write = this.#writes.then(async () => {
      await this.restore();
      const record = event.op === "prepare"
        ? this.#records.find((r) => r.pending) ?? this.#records.find((r) => r.checkpoint.id === event.draft.id)
        : this.#records.find((r) => r.checkpoint.entries.some((e) => e.request_id === event.request_id));
      if (!record && event.op !== "prepare") return;
      const { result } = await this.#step({ kind: "capture_step", input: { checkpoint: record?.checkpoint, event } });
      if (result?.type !== "capture_decision") return { result };
      const { checkpoint, pending, index, outcome, code } = result.decision;
      const entry = checkpoint.entries[index];
      const reply = { result: { type: outcome, request_id: entry.request_id, capture_key: entry.capture_key,
        target_node_id: checkpoint.target_node_id, commands: structuredClone(entry.commands), code } };
      if (event.op === "prepare" && outcome !== "dispatch") return reply;
      const next = { checkpoint, pending };
      const records = record ? this.#records.map((r) => r === record ? next : r)
        : [...this.#records.slice(1 - MAX_BATCHES), next];
      // A torn write must expose the prior checkpoint, including its original
      // command IDs, to both this worker and a newly started one.
      await this.#storage.set({ [SESSION_KEY]: records });
      this.#records = records;
      if (outcome === "dispatch") this.#submitting = entry.request_id;
      this.#changed();
      return reply;
    });
    this.#writes = write.catch(() => {});
    return write;
  }

  #track(work) {
    this.#active.add(work);
    return work.finally(() => this.#active.delete(work));
  }

  submit(message, send) {
    return this.#track(this.#submit(message, send));
  }

  async #submit({ action, batch, index }, send) {
    const start = performance.now();
    let prepared;
    try {
      const { capture_id, captured_at_ms, expires_at_ms } = action.capture;
      const reply = await this.#advance({ op: "prepare", draft: batch, index,
        target_node_id: action.target_node_id, capture_id, captured_at_ms, expires_at_ms });
      if (reply.result.type !== "dispatch") return reply;
      prepared = reply.result;
      const worker_ms = duration(start);
      const sent = performance.now();
      const response = await send({ ...action, command_ids: prepared.commands.map((c) => c.command_id) }, prepared.request_id);
      if (response?.request_id === prepared.request_id) {
        const accepted = await this.accept(response, worker_ms, duration(sent));
        if (accepted?.result?.request_id === prepared.request_id) return accepted;
      }
    } catch {
      if (!prepared) return { result: { type: "error", code: "invalid_request" } };
    } finally {
      if (prepared && this.#submitting === prepared.request_id) {
        this.#submitting = null;
        this.#changed();
      }
    }
    return { result: { ...prepared, type: "unconfirmed" } };
  }

  accept({ request_id, result }, worker_ms, roundtrip_ms) {
    if (result?.type !== "capture_report" && result?.type !== "error") return;
    return this.#advance({ op: "report", request_id, result, worker_ms, roundtrip_ms });
  }

  async acknowledge(request_id) {
    if (this.#submitting) return false;
    const reply = await this.#advance({ op: "acknowledge", request_id });
    return Boolean(reply?.result?.request_id && reply.result.request_id === request_id);
  }

  reconcile(request_id, send) {
    return this.#track(this.#reconcile(request_id, send));
  }

  async #reconcile(request_id, send) {
    await this.restore();
    const record = this.#records.find((r) => r.pending && r.checkpoint.entries[r.pending.index].request_id === request_id);
    if (!record || this.#submitting) return;
    const jobs = [];
    for (const command_id of record.pending.command_ids) {
      const { result } = await send({ kind: "get_job", node_id: record.checkpoint.target_node_id, command_id });
      if (result?.type === "job_updated" && result.job) {
        const { node_id, state } = result.job;
        jobs.push({ requested_id: command_id, node_id, command_id: result.job.command_id, state });
      }
    }
    await this.#advance({ op: "reconcile", request_id, jobs });
  }

  async drain() {
    await Promise.allSettled(this.#active);
    await this.#writes;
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
function relayView(ref, receipt) {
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

export function receiptVersion(view) {
  if (!view) return null;
  const { revision, state, confirmed, ready, published, cancel_requested, job_command_id, error } = view;
  return { revision, state, confirmed, ready, published, cancel_requested, job_command_id, error };
}

// Only references survive a worker restart. A task read can never resume an
// operation, supply a confirmation or authorize another publication.
export class RelayReceipts {
  #tasks = [];
  #storage;
  #changed;
  #writes = Promise.resolve();
  #ready;

  #updates = Promise.resolve();
  #step;

  constructor(storage, changed, step) {
    this.#step = step;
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

  #order(action) {
    const update = this.#updates.then(action);
    this.#updates = update.catch(() => {});
    return update;
  }

  async #project(task, view, previous = task?.receipt) {
    if (!view) return;
    let progress = "advanced";
    if (previous) {
      const { result } = await this.#step({ kind: "compare_receipts",
        previous: receiptVersion(previous), incoming: receiptVersion(view) });
      if (result?.type !== "receipt_progress") return;
      progress = result.progress;
      if (progress === "stale") return { progress };
      // An exact read can supply a missing label without superseding a
      // previous inspection failure.
      if (progress === "unchanged") {
        view.display_name ??= previous.display_name ?? null;
        view.size_bytes ??= previous.size_bytes ?? null;
      }
    }
    if (task) {
      if (!this.#tasks.includes(task)) return;
      task.receipt = view;
      if (progress === "advanced") delete task.error;
    }
    return { progress, view };
  }

  // Passive reads may update a matched card but cannot create a session
  // import, acknowledge a write or trigger a refresh loop.
  accept(action, result, passive) {
    if (result?.type !== "external_operation") return;
    const { target_node_id, provider, operation: { operation_id } } = action;
    const ref = { target_node_id, provider, operation_id };
    const task = this.#tasks.find((t) => sameRelay(t, ref));
    if ((!task && !passive) || task?.pending) return;
    const view = relayView(ref, result.result);
    return this.#order(async () => {
      const update = await this.#project(task, view, task?.receipt ?? passive?.version);
      if (update?.view && !passive) this.#changed();
      return update;
    });
  }

  observe({ target_node_id, provider }, operation_id) {
    const task = relayReference({ target_node_id, provider, operation_id, clicked_at_ms: Date.now() });
    if (!task) return;
    task.pending = true;
    this.#remember(task);
    this.#changed();
    return ({ result, adopted, publishing, finished }) => this.#order(async () => {
      if (!this.#tasks.includes(task)) return;
      if (adopted && result.result.operation_id !== task.operation_id) {
        // Only the importer's validated, origin-scoped list can change the ID.
        const id = result.result.operation_id;
        if (!UUID.test(id) || !relayView({ ...task, operation_id: id }, result.result)) return;
        task.operation_id = id;
        this.#remember(task);
      }
      if (result?.type === "external_operation") {
        const update = await this.#project(task, relayView(task, result.result));
        if (!update) task.error = "unconfirmed";
      } else if (result) {
        task.error = result.type === "error" && errors.has(result.code) ? result.code : "unconfirmed";
      }
      task.pending = !finished;
      task.publishing = Boolean(publishing);
      this.#changed();
    });
  }

  async drain() {
    await this.#updates;
    await this.#writes;
  }
}
