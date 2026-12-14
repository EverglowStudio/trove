import { uuidv7 } from "./uuidv7.js";
import { MAX_MEDIA } from "./protocol.js";

const SESSION_KEY = "troveCaptureReceipts";
const MAX_BATCHES = 16;
const ID = /^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/;
const validId = (value) => typeof value === "string" && ID.test(value);
const time = (value) => Number.isSafeInteger(value) && value >= 0 ? value : null;
const errors = new Set(["expired", "invalid_request", "host_unavailable", "node_offline",
  "missing_plugin", "conflict", "not_found", "unconfirmed", "failed"]);
const admissions = new Set(["unsent", "rejected", "submitted", "admitted", "unknown"]);
const cancellations = new Set(["cancelled", "already_settled", "unknown", "failed"]);
const duration = (start) => Math.round(performance.now() - start);

// Follow the dispatch order, including a single work command owning several
// selected children and a media-less snapshot materialized in snapshot order.
function commandGroups({ capture, chosen }, selectable) {
  const ordinal = (item) => selectable.indexOf(item) + 1;
  if (capture.media?.length === 1) return [chosen.map(ordinal)];
  const byKey = new Map(chosen.map((item) => [item.sourceKey || item.id, item]));
  if (!capture.media?.length && capture.observed_snapshot) {
    return capture.observed_snapshot.assets.filter((asset) => byKey.has(asset.asset_id))
      .map((asset) => [ordinal(byKey.get(asset.asset_id))]);
  }
  return capture.media.map((media, i) => [ordinal(byKey.get(media.source_key) ?? chosen[i])]);
}

export function captureBatch(submissions, selectable, click) {
  const prepared = performance.now();
  const entries = submissions.map(({ capture, chosen }) => {
    const groups = commandGroups({ capture, chosen }, selectable);
    if (groups.flat().length !== chosen.length || groups.flat().includes(0)) throw new Error("selection");
    return { capture_id: capture.capture_id, groups };
  });
  // Measure encoding separately from Chrome's transport, which is not timed by its API.
  const encoding = performance.now();
  for (const { capture } of submissions) JSON.stringify(capture);
  return { id: uuidv7(), clicked_at_ms: click.at, selection_ms: click.selection,
    prepare_ms: Math.round(prepared - click.start), encode_ms: duration(encoding), entries };
}

function newBatch(raw, node) {
  if (!validId(raw?.id) || !Array.isArray(raw.entries) || !raw.entries.length || raw.entries.length > 2
      || typeof node !== "string" || !/^[\w.:-]{1,128}$/.test(node)) throw new Error("batch");
  const ordinals = new Set();
  const captures = new Set();
  const entries = raw.entries.map(({ capture_id, groups }) => {
    if (!validId(capture_id) || captures.has(capture_id) || !Array.isArray(groups)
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
    return { capture_id, request_id: uuidv7(), commands };
  });
  return { id: raw.id, clicked_at_ms: time(raw.clicked_at_ms), selection_ms: time(raw.selection_ms),
    prepare_ms: time(raw.prepare_ms), encode_ms: time(raw.encode_ms), target_node_id: node, entries };
}

function receiptCommand(command, reply) {
  if (reply?.command_id !== command.command_id || !admissions.has(reply.admission)
      || (reply.error != null && !errors.has(reply.error))
      || (reply.cancellation != null && !cancellations.has(reply.cancellation))
      || (reply.admission === "admitted" && (reply.error || time(reply.start_ms) == null
        || time(reply.submit_ms) == null || time(reply.source_ms) == null))) return null;
  return { command_id: command.command_id, ordinals: command.ordinals, admission: reply.admission,
    error: reply.error ?? null, error_id: validId(reply.error_id) ? reply.error_id : null,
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

  get batches() { return structuredClone(this.#batches); }

  get uncertain() {
    return this.#batches.flatMap((batch) => batch.entries.filter((e) => !e.acknowledged && unresolved(e)).map((entry) => ({
      action_kind: "submit_capture", request_id: entry.request_id, capture_id: entry.capture_id,
      target_node_id: batch.target_node_id
    })));
  }

  #save() {
    const snapshot = this.batches;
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
        record = newBatch(batch, action.target_node_id);
        this.#batches = [...this.#batches.slice(1 - MAX_BATCHES), record];
      }
      entry = record?.entries[index];
      if (!entry || record.target_node_id !== action.target_node_id || entry.capture_id !== action.capture.capture_id
          || entry.dispatched_at_ms != null || record.entries.slice(0, index).some((e) =>
            e.commands.some((c) => c.admission !== "admitted" || c.cancellation))) return reject("conflict");
      entry.captured_at_ms = time(action.capture.captured_at_ms);
      entry.expires_at_ms = time(action.capture.expires_at_ms);
      entry.dispatched_at_ms = Date.now();
      for (const command of entry.commands) command.admission = "unknown";
      // Never dispatch until a worker restart can recover the original command IDs.
      await this.#save();
      entry.worker_ms = duration(start);
      const sent = performance.now();
      posted = true;
      const response = await send({ ...action, command_ids: entry.commands.map((c) => c.command_id) }, entry.request_id);
      entry.roundtrip_ms = duration(sent);
      await this.accept(response);
      if (unresolved(entry)) return { result: { type: "unconfirmed", request_id: entry.request_id,
        capture_id: entry.capture_id, commands: entry.commands } };
      const success = entry.commands.every((c) => c.admission === "admitted" && !c.cancellation);
      return { result: { type: success ? "capture_submitted" : "capture_incomplete",
        code: entry.commands.find((c) => c.error)?.error, commands: entry.commands } };
    } catch {
      if (posted) return { result: { type: "unconfirmed", request_id: entry.request_id, capture_id: entry.capture_id } };
      for (const c of entry?.commands ?? []) c.admission = "unsent";
      return reject("invalid_request");
    } finally {
      this.#busy = false;
      this.#changed();
    }
  }

  async accept({ request_id, result }) {
    const batch = this.#batches.find((b) => b.entries.some((e) => e.request_id === request_id));
    const entry = batch?.entries.find((e) => e.request_id === request_id);
    if (!entry || !unresolved(entry)) return;
    if (result?.type === "capture_report" && result.target_node_id === batch.target_node_id
        && result.capture_id === entry.capture_id && Array.isArray(result.commands)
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
