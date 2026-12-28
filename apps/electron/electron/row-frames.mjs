/**
 * Shared Stage 2 `UiRowFrame` immutable patch applicator and subscription reader
 * for Electron Main Process (`rust-host.mjs`).
 *
 * Rust resolves keys and validates every edit plan. JS executes ONLY ordered copies
 * and inserts against the previous immutable array, tracks full `UiSnapshotEnvelope`
 * identity (`instanceId` + lossless `BigInt` counters), and never publishes a partial
 * prefix on gap, instance mismatch, or malformed input.
 */

import { formatU64String, toU64BigInt } from "./ipc-contract.mjs";

function validCount(n) {
  return Number.isSafeInteger(n) && n >= 0 && n <= 0xffff_ffff;
}

function normalizeEnvelope(raw) {
  if (!raw || typeof raw !== "object" || typeof raw.json !== "string") {
    throw new TypeError("Invalid UiSnapshotEnvelope");
  }
  const instanceId = raw.instanceId ?? raw.instance_id ?? "";
  if (typeof instanceId !== "string" || instanceId.length === 0) {
    throw new TypeError("UiSnapshotEnvelope missing instanceId");
  }
  return {
    instanceId,
    sequence: toU64BigInt(raw.sequence ?? 0n),
    revision: toU64BigInt(raw.revision ?? 0n),
    viewRevision: toU64BigInt(raw.viewRevision ?? raw.view_revision ?? 0n),
    pendingRevision: toU64BigInt(raw.pendingRevision ?? raw.pending_revision ?? 0n),
    eventCursor: toU64BigInt(raw.eventCursor ?? raw.event_cursor ?? 0n),
    generation: toU64BigInt(raw.generation ?? 0n),
    json: raw.json,
  };
}

function getLists(domain, snapshot) {
  if (!snapshot || typeof snapshot !== "object") return null;
  if (domain === "management") {
    const jobs = snapshot.activity?.jobs;
    return Array.isArray(jobs) ? [jobs] : null;
  }
  if (domain === "activity") {
    return Array.isArray(snapshot.jobs) ? [snapshot.jobs] : null;
  }
  if (!Array.isArray(snapshot.rows)) return null;
  const cols = snapshot.column_navigator?.columns ?? [];
  if (!Array.isArray(cols)) return null;
  const out = [snapshot.rows];
  for (const col of cols) {
    if (!Array.isArray(col?.rows)) return null;
    out.push(col.rows);
  }
  return out;
}

function withLists(domain, snapshot, rows) {
  if (domain === "management") {
    return {
      ...snapshot,
      activity: {
        ...snapshot.activity,
        jobs: rows[0],
      },
    };
  }
  if (domain === "activity") {
    return { ...snapshot, jobs: rows[0] };
  }
  const root = { ...snapshot, rows: rows[0] };
  const navigator = snapshot.column_navigator;
  if (!navigator) return root;
  return {
    ...root,
    column_navigator: {
      ...navigator,
      columns: navigator.columns.map((col, index) => ({
        ...col,
        rows: rows[index + 1],
      })),
    },
  };
}

function sameScope(domain, a, b) {
  if (!a || !b || typeof a !== "object" || typeof b !== "object") return false;
  if (domain === "management") {
    return (
      Boolean(a.activity && b.activity) &&
      a.activity.node_id === b.activity.node_id &&
      a.activity.workspace_id === b.activity.workspace_id
    );
  }
  if (domain === "activity") {
    return a.node_id === b.node_id && a.workspace_id === b.workspace_id;
  }
  if (a.session_id !== b.session_id || a.view_id !== b.view_id || a.generation !== b.generation) {
    return false;
  }
  const oldCols = a.column_navigator?.columns ?? [];
  const nextCols = b.column_navigator?.columns ?? [];
  return (
    oldCols.length === nextCols.length &&
    oldCols.every((col, index) => {
      const other = nextCols[index];
      return (
        other &&
        col.column_index === other.column_index &&
        col.generation === other.generation &&
        col.path.length === other.path.length &&
        col.path.every((part, i) => part === other.path[i]) &&
        JSON.stringify(col.directory_key) === JSON.stringify(other.directory_key)
      );
    })
  );
}

/**
 * Apply an immutable `rowPatch` (`{ baseRevision, lists }`) against `previous`
 * and a stripped `header` snapshot. Returns `null` on ANY scope mismatch,
 * bounds violation, or malformed run without mutating `previous`.
 */
export function applyRowPatch(domain, previous, header, patch) {
  if (!patch || !Array.isArray(patch.lists)) return null;
  if (!sameScope(domain, previous, header)) return null;
  const oldLists = getLists(domain, previous);
  const headerLists = getLists(domain, header);
  if (!oldLists || !headerLists) return null;
  if (patch.lists.length !== headerLists.length || headerLists.length !== oldLists.length) {
    return null;
  }

  const built = [];
  for (let i = 0; i < patch.lists.length; i += 1) {
    const batch = patch.lists[i];
    const source = oldLists[i];
    const expectedColumn = i === 0 ? null : i - 1;
    if (
      !batch ||
      !source ||
      headerLists[i].length !== 0 ||
      batch.column !== expectedColumn ||
      batch.beforeCount !== source.length ||
      !validCount(batch.afterCount) ||
      !Array.isArray(batch.runs)
    ) {
      return null;
    }

    const only = batch.runs[0];
    if (
      batch.runs.length === 1 &&
      only &&
      only.start === 0 &&
      only.values === null &&
      only.count > 0 &&
      only.count === source.length &&
      only.count === batch.afterCount
    ) {
      built.push(source);
      continue;
    }

    const output = [];
    for (const run of batch.runs) {
      if (
        !run ||
        !validCount(run.count) ||
        run.count === 0 ||
        output.length + run.count > batch.afterCount
      ) {
        return null;
      }
      if (run.start === null || run.start === undefined) {
        if (!Array.isArray(run.values) || run.values.length !== run.count) return null;
        for (const value of run.values) output.push(value);
      } else {
        if (
          run.values !== null ||
          !validCount(run.start) ||
          run.start + run.count > source.length
        ) {
          return null;
        }
        for (let j = 0; j < run.count; j += 1) {
          output.push(source[run.start + j]);
        }
      }
    }
    if (output.length !== batch.afterCount) return null;
    built.push(output);
  }

  return withLists(domain, header, built);
}

/**
 * Strip row lists from a materialized snapshot to construct a patch header.
 */
export function stripRowLists(domain, snapshot) {
  const existing = getLists(domain, snapshot);
  if (!existing) return null;
  return withLists(
    domain,
    snapshot,
    existing.map(() => []),
  );
}

/**
 * One stateful cursor per Rust `observeViewRows(paneId)` subscription.
 * Applies valid contiguous `UiRowFrame` patches atomically using lossless `BigInt`
 * counters and `instanceId` verification, falling back to `reset(expectedInstanceId)`
 * on any gap or malformed frame.
 */
export class RowFrameReader {
  #domain;
  #reset;
  #expectedInstanceId;
  #sessionId = null;
  #current = null;

  constructor(domain, reset, expectedInstanceId = null) {
    this.#domain = domain;
    this.#reset = reset;
    this.#expectedInstanceId = expectedInstanceId;
  }

  #decode(envelope) {
    const value = JSON.parse(envelope.json);
    if (!getLists(this.#domain, value)) {
      throw new Error(`Invalid ${this.#domain} row snapshot`);
    }
    return value;
  }

  #isOutdated(envelope) {
    if (!this.#current) return false;
    return envelope.revision <= this.#current.envelope.revision;
  }

  seed(rawEnvelope, sessionId = null) {
    if (!rawEnvelope || typeof rawEnvelope.json !== "string") return null;
    const envelope = normalizeEnvelope(rawEnvelope);
    if (this.#expectedInstanceId && envelope.instanceId !== this.#expectedInstanceId) {
      return null;
    }
    if (!this.#expectedInstanceId) {
      this.#expectedInstanceId = envelope.instanceId;
    }
    if (this.#sessionId === null && sessionId) {
      this.#sessionId = sessionId;
    }
    if (this.#isOutdated(envelope)) return null;
    const value = this.#decode(envelope);
    this.#current = { value, envelope };
    return { value, envelope, headerJson: null, patch: null };
  }

  read(frame) {
    if (!frame || !frame.snapshot) return null;
    const envelope = normalizeEnvelope(frame.snapshot);
    if (this.#expectedInstanceId && envelope.instanceId !== this.#expectedInstanceId) {
      return null;
    }
    if (!this.#expectedInstanceId) {
      this.#expectedInstanceId = envelope.instanceId;
    }
    const frameSessionId = frame.sessionId ?? frame.session_id ?? "";
    const prev = this.#current;
    const same = this.#sessionId !== null && frameSessionId === this.#sessionId;

    if (same && this.#isOutdated(envelope)) return null;
    if (this.#sessionId === null && frameSessionId) {
      this.#sessionId = frameSessionId;
    }

    if (frameSessionId === this.#sessionId) {
      try {
        const base = frame.base ?? null;
        const lists = Array.isArray(frame.lists) ? frame.lists : [];
        if (base === null && lists.length === 0) {
          const value = this.#decode(envelope);
          this.#current = { value, envelope };
          return { value, envelope, headerJson: null, patch: null };
        }
        if (
          same &&
          prev &&
          base !== null &&
          envelope.instanceId === prev.envelope.instanceId &&
          envelope.generation === prev.envelope.generation &&
          prev.envelope.revision === toU64BigInt(base) &&
          envelope.revision === toU64BigInt(base) + 1n
        ) {
          const patch = {
            baseRevision: formatU64String(toU64BigInt(base)),
            lists: lists.map((list) => ({
              column: list.column ?? null,
              beforeCount: list.beforeCount ?? list.before_count,
              afterCount: list.afterCount ?? list.after_count,
              runs: (list.runs ?? []).map((run) => ({
                start: run.start ?? null,
                count: run.count,
                values: run.json === null || run.json === undefined ? null : JSON.parse(run.json),
              })),
            })),
          };
          const header = this.#decode(envelope);
          const value = applyRowPatch(this.#domain, prev.value, header, patch);
          if (value) {
            const fullEnvelope = {
              ...envelope,
              json: JSON.stringify(value),
            };
            this.#current = { value, envelope: fullEnvelope };
            return { value, envelope: fullEnvelope, headerJson: envelope.json, patch };
          }
        }
      } catch {
        // Never publish a partial prefix of a malformed batch.
      }
    }

    const freshRaw = this.#reset(this.#expectedInstanceId);
    if (!freshRaw) return null;
    const fresh = normalizeEnvelope(freshRaw);
    if (this.#expectedInstanceId && fresh.instanceId !== this.#expectedInstanceId) {
      return null;
    }
    if (this.#isOutdated(fresh)) return null;
    const value = this.#decode(fresh);
    this.#current = { value, envelope: fresh };
    return { value, envelope: fresh, headerJson: null, patch: null };
  }
}
