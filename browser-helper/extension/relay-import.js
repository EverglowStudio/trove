import { uuidv7 } from "./uuidv7.js";

const LIST_LIMIT = 128;
const INSPECT_WINDOW_MS = 15 * 60_000;
const POLL_INTERVAL_MS = 30_000;
const REQUEST_INTERVAL_MS = 2_000;

function nonempty(value) {
  return typeof value === "string" && value.trim().length > 0;
}

export function hasPaidPreview(quote) {
  return quote?.preview_complete === true
    && [quote.quote_digest, quote.confirmation_digest, quote.display_name, quote.cost, quote.rate].every(nonempty)
    && (nonempty(quote.size_label) || (Number.isSafeInteger(quote.size_bytes) && quote.size_bytes >= 0));
}

export function relayPublicationName(name) {
  // Fit the host's 240-byte entry name within the bridge's 256-byte limit.
  // encodeInto stops at a complete Unicode scalar and reports UTF-16 units read.
  const encoder = new TextEncoder();
  const limit = 240;
  if (encoder.encode(name).length <= limit) return name;
  const dot = name.lastIndexOf(".");
  const extension = dot > 0 ? name.slice(dot) : "";
  const available = limit - encoder.encode(extension).length;
  if (available <= 0) return undefined;
  const { read } = encoder.encodeInto(name, new Uint8Array(available));
  return read ? name.slice(0, read) + extension : undefined;
}

function errorReply(code, operationId, frame) {
  return {
    version: 1, type: "bridge_response", request_id: frame?.request_id ?? uuidv7(),
    result: { type: "error", code, ...(operationId && { operation_id: operationId }) }
  };
}

export function canRetryPublication(receipt) {
  return receipt?.state === "accepted" && receipt.error_message === "publication_failed"
    && !receipt.cancel_requested && !receipt.published_file_id
    && Number.isSafeInteger(receipt.revision) && receipt.revision > 0
    && [receipt.operation_id, receipt.target_node_id, receipt.job_command_id, receipt.ready_digest,
      receipt.quote?.display_name].every(nonempty);
}

function validRequest(action, routeMode) {
  const select = action?.operation;
  // List projects the executor source target and filters by the origin source.
  // Get and command receipts project the selected key. Both must identify this item.
  return action?.kind === "external_operation" && select
    && [action.target_node_id, action.provider, select.target, select.origin_provider,
      select.origin_source_target].every(nonempty)
    && (select.op === "retry_publication"
      ? canRetryPublication(select.failed) && select.failed.target_node_id === action.target_node_id
        && select.failed.provider === action.provider && select.failed.target === select.target
      : select.op === "select" && [select.operation_id, select.command_id, select.action_kind,
        select.selection_json].every(nonempty))
    && select.selected_key === select.target && select.work_external_id === select.origin_source_target
    && (routeMode === undefined || (nonempty(routeMode) && routeMode === select.route_mode));
}

function currentQuote(quote, now) {
  return hasPaidPreview(quote) && (quote.expires_at_ms == null
    || (Number.isSafeInteger(quote.expires_at_ms) && quote.expires_at_ms > now()));
}

function stopped(receipt, manualInspection = false) {
  return receipt.cancel_requested || receipt.job_command_id || receipt.published_file_id
    || (receipt.error_message && !["need_confirm", "not_sent"].includes(receipt.state)
      && !(manualInspection && receipt.error_message === "inspection_unknown" && !receipt.ready_digest));
}

// Share only the in-flight promise. Every later click consults the host again.
export function createRelayImport({
  sendBridgeRpc,
  observeImport,
  isUnconfirmed = () => false,
  now = Date.now,
  sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms)),
  commandId = uuidv7
}) {
  const pending = new Map();
  const nextRequest = new Map();
  // Space upstream calls from all open popups. Local receipt checks and
  // downloads already running on the node are independent of this queue.
  async function admit(key) {
    for (;;) {
      const start = now();
      const wait = (nextRequest.get(key) ?? 0) - start;
      if (wait <= 0) {
        for (const [k, until] of nextRequest) if (until <= start) nextRequest.delete(k);
        nextRequest.set(key, start + REQUEST_INTERVAL_MS);
        return;
      }
      await sleep(wait);
    }
  }
  return ({ action, route_mode, resume }) => {
    if (!validRequest(action, route_mode)) return Promise.resolve(errorReply("invalid_request"));
    if (resume !== undefined && (!nonempty(resume?.operation_id) || resume.target_node_id !== action.target_node_id)) {
      return Promise.resolve(errorReply("conflict"));
    }
    const select = action.operation;
    const key = JSON.stringify([action.target_node_id, action.provider, select.target,
      select.origin_provider, select.origin_source_target]);
    const failed = select.op === "retry_publication" ? select.failed : null;
    if (failed && resume?.operation_id !== failed.operation_id) {
      return Promise.resolve(errorReply("conflict", failed.operation_id));
    }
    const retryKey = failed && JSON.stringify([failed.operation_id, failed.job_command_id,
      failed.revision, failed.ready_digest, failed.quote.display_name, select.route_mode]);
    if (!pending.has(key)) {
      const observe = observeImport?.(action, resume?.operation_id ?? select.operation_id);
      const promise = run(action, resume?.operation_id, failed, observe).then((frame) => {
        observe?.({ result: frame.result, finished: true });
        return frame;
      }).finally(() => pending.delete(key));
      pending.set(key, { retryKey, promise });
    }
    const current = pending.get(key);
    return current.retryKey === retryKey ? current.promise : Promise.resolve(errorReply("conflict"));
  };

  async function run({ target_node_id, provider, operation: select }, resumeId, failed, observe) {
    const accountKey = JSON.stringify([target_node_id, provider, select.account_id ?? null]);
    const route = select.route_mode ? { route_mode: select.route_mode } : {};
    const rpc = async (operation, taskRead = false) => {
      try {
        return await sendBridgeRpc({ kind: "external_operation", target_node_id, provider, operation },
          undefined, undefined, taskRead);
      } catch {
        return errorReply("host_unavailable", operation.operation_id);
      }
    };
    const matches = (r) => r?.target_node_id === target_node_id && r.provider === provider
      && r.target === select.selected_key && nonempty(r.operation_id) && nonempty(r.state)
      && Number.isSafeInteger(r.revision) && r.revision > 0;

    const list = { op: "list", target: select.target, limit: LIST_LIMIT };
    const scoped = await rpc({ ...list, origin_provider: select.origin_provider,
      origin_source_target: select.origin_source_target });
    const listed = (frame) => frame?.result?.type === "external_operations"
      && Array.isArray(frame.result.operations) && frame.result.operations.every(matches);
    if (!listed(scoped)) return errorReply(scoped?.result?.code ?? "conflict", null, scoped);

    // A prior charge, publication or uncertain outcome takes precedence over a newer selection.
    const canQuoteOrDispatch = (r) => ["selected", "quoted", "need_confirm", "not_sent"].includes(r.state);
    const active = scoped.result.operations.filter((r) => r.state !== "withdrawn");
    active.sort((a, b) => Number(canQuoteOrDispatch(a)) - Number(canQuoteOrDispatch(b))
      || b.operation_id.localeCompare(a.operation_id) || b.revision - a.revision);
    let receipt = active[0];
    if (resumeId && receipt?.operation_id !== resumeId) return errorReply("conflict", resumeId, scoped);
    let frame = { ...scoped, result: { type: "external_operation", result: receipt } };
    const operation_id = receipt?.operation_id ?? select.operation_id;
    // The scoped list may have resolved the click to an existing operation.
    if (receipt) observe?.({ result: frame.result, adopted: true });
    const conflict = () => errorReply("conflict", operation_id, frame);

    async function get(taskRead = false) {
      const answer = await rpc({ op: "get", operation_id }, taskRead);
      const found = answer?.result?.type === "external_operation" && answer.result.result;
      if (matches(found) && found.operation_id === operation_id && found.revision >= (receipt?.revision ?? 0)) {
        return answer;
      }
      return errorReply(answer?.result?.code ?? "conflict", operation_id, answer);
    }

    // Never replay a write on a missing reply. Reconcile by original id, then stop.
    async function advance(operation) {
      if (operation.op !== "confirm") await admit(accountKey);
      if (failed && isUnconfirmed(operation_id)) {
        frame = await get();
        return false;
      }
      if (operation.op === "dispatch" && !currentQuote(receipt.quote, now)) return false;
      if (operation.op === "publish") observe?.({ publishing: true });
      frame = await rpc(operation);
      const result = frame?.result;
      const next = result?.type === "external_operation" && result.result;
      if (!matches(next) || next.operation_id !== operation_id || next.command_id !== operation.command_id
          || next.revision <= (receipt?.revision ?? 0)) {
        const uncertain = ["unconfirmed", "external_operation_uncertain"].includes(result?.type);
        if (!result || uncertain
            || ["unconfirmed", "host_unavailable", "node_offline", "conflict"].includes(result.code)) {
          // A normal Get acknowledges the command before we can check its
          // revision. Keep uncertain writes fenced until an explicit check.
          const checked = await get(uncertain);
          const found = checked.result.type === "external_operation" && checked.result.result;
          // Reading the pre-write revision cannot resolve a failed command.
          // Inspection can also expose readiness or a terminal outcome in place.
          if (found && (found.revision > (receipt?.revision ?? 0)
              || (operation.op === "inspect" && (found.ready_digest || stopped(found))))) frame = checked;
          else if (uncertain) {
            frame = { ...frame, result: { ...result, operation_id, target_node_id, provider,
              external_op: operation.op, command_id: operation.command_id } };
          } else frame = errorReply(result?.code ?? "unconfirmed", operation_id, frame);
        } else frame = errorReply(result.code ?? "conflict", operation_id, frame);
        return false;
      }
      receipt = next;
      // Publish additionally verifies its job ID below before the final view.
      if (operation.op !== "publish") observe?.({ result });
      return true;
    }

    const command = (op, fields) => ({
      op, command_id: commandId(), operation_id, expected_revision: receipt.revision,
      ...(op !== "confirm" && route), ...fields
    });

    async function publish() {
      const name = relayPublicationName(receipt.quote.display_name);
      if (failed && !name) return conflict();
      const request = command("publish", { ready_digest: receipt.ready_digest, name });
      if (failed && request.command_id === failed.job_command_id) return conflict();
      if (!await advance(request)) return frame;
      if (receipt.job_command_id && receipt.job_command_id !== request.command_id) return conflict();
      if (!receipt.published_file_id && !receipt.job_command_id) return get();
      return frame;
    }

    // A retry is bound to the failed job shown in the popup. Never enter the order flow.
    if (failed) {
      const sameFailure = (r) => canRetryPublication(r) && r.operation_id === failed.operation_id
        && r.job_command_id === failed.job_command_id && r.revision === failed.revision
        && r.ready_digest === failed.ready_digest && r.quote.display_name === failed.quote.display_name;
      if (active.length !== 1 || !sameFailure(receipt)) return conflict();
      const uncertain = isUnconfirmed(operation_id);
      const checked = await get();
      if (uncertain || checked.result.type !== "external_operation") return checked;
      if (!sameFailure(checked.result.result)) return conflict();
      return publish();
    }

    if (!receipt) {
      // Origin lookup failure can also yield an empty filtered list. Check the target
      // without that filter before admitting a new selection, never adopting another origin.
      const all = await rpc(list);
      if (!listed(all)) return errorReply(all?.result?.code ?? "conflict", null, all);
      if (all.result.operations.length >= LIST_LIMIT || all.result.operations.some((r) => r.state !== "withdrawn")) {
        return errorReply("conflict", null, all);
      }
      if (!await advance(select)) return frame;
      if (receipt.state !== "selected") return conflict();
    } else if (isUnconfirmed(operation_id) || ["unknown", "dispatch_fenced"].includes(receipt.state)) {
      return get();
    } else if (!stopped(receipt) && (receipt.state === "quoted"
        || (receipt.state === "accepted" && receipt.ready_digest))) {
      // List hides the selected key. Check it before acting directly on old consent or readiness.
      const checked = await get();
      if (checked.result.type !== "external_operation" || checked.result.result.revision !== receipt.revision
          || checked.result.result.state !== receipt.state) return checked;
      // Get can attach the previous dispatch diagnostic to a newer quote. Use the
      // matching List revision, which contains only the current operation's fields.
      const found = checked.result.result;
      if (found.job_command_id || found.published_file_id || found.cancel_requested) return checked;
      if (found.confirmation_id !== receipt.confirmation_id || found.ready_digest !== receipt.ready_digest
          || found.quote?.quote_digest !== receipt.quote?.quote_digest
          || found.quote?.confirmation_digest !== receipt.quote?.confirmation_digest) return conflict();
    }

    let requoted = false;
    while (!stopped(receipt) && canQuoteOrDispatch(receipt)) {
      const expiry = receipt.quote?.expires_at_ms;
      if (receipt.state !== "quoted" || (Number.isSafeInteger(expiry) && expiry <= now())) {
        if (receipt.state === "need_confirm") {
          if (requoted) return frame;
          requoted = true;
        }
        if (!await advance(command("quote"))) return frame;
        if (receipt.state !== "quoted" || receipt.confirmation_id) return conflict();
      }
      if (stopped(receipt) || !currentQuote(receipt.quote, now)) return frame;
      if (!receipt.confirmation_id) {
        const { quote } = receipt;
        const confirm = command("confirm", { accept_exact_request: true });
        if (!await advance(confirm)) return frame;
        if (receipt.state !== "quoted" || receipt.confirmation_id !== confirm.command_id
            || !currentQuote(receipt.quote, now) || receipt.quote.quote_digest !== quote.quote_digest
            || receipt.quote.confirmation_digest !== quote.confirmation_digest) return conflict();
      }
      if (stopped(receipt) || !nonempty(receipt.confirmation_id)) return frame;
      if (!await advance(command("dispatch", { confirmation_id: receipt.confirmation_id }))) return frame;
      if (receipt.state !== "need_confirm") break;
    }

    const deadline = now() + INSPECT_WINDOW_MS;
    let delay = 0;
    while (receipt.state === "accepted" && !stopped(receipt, receipt === active[0])) {
      if (nonempty(receipt.ready_digest)) {
        if (!nonempty(receipt.quote?.display_name)) return frame;
        return publish();
      }
      if (delay) {
        if (now() + delay >= deadline) break;
        await sleep(delay);
        if (now() >= deadline) break;
      }
      if (!await advance(command("inspect"))) return frame;
      delay = POLL_INTERVAL_MS;
    }
    return frame;
  }
}
