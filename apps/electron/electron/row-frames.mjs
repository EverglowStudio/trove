/**
 * Shared Stage 2 `UiRowFrame` immutable patch applicator and subscription reader
 * for Electron Main Process (`rust-host.mjs`) and Renderer (`host-client.ts`).
 *
 * Rust resolves keys and validates every edit plan. Both JS realms execute ONLY
 * ordered copies and inserts against the previous immutable array, never editing
 * in place and never publishing a partial prefix on gap or malformed input.
 */

function toBigInt(value) {
  if (typeof value === "bigint") return value;
  if (typeof value === "number" && Number.isSafeInteger(value) && value >= 0) {
    return BigInt(value);
  }
  if (typeof value === "string" && /^\d+$/.test(value)) {
    return BigInt(value);
  }
  throw new RangeError(`Invalid u64 value: ${String(value)}`);
}

function validCount(n) {
  return Number.isSafeInteger(n) && n >= 0 && n <= 0xffff_ffff;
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
 * One stateful cursor per Rust `rowUpdates()` subscription.
 * Applies valid contiguous `UiRowFrame` patches atomically and falls back to
 * `reset()` (`handle.snapshot()`) on any gap, scope switch, or malformed frame.
 */
export class RowFrameReader {
  #domain;
  #reset;
  #sessionId = null;
  #current = null;

  constructor(domain, reset) {
    this.#domain = domain;
    this.#reset = reset;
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
    const prevGen = toBigInt(this.#current.envelope.generation ?? 0);
    const prevRev = toBigInt(this.#current.envelope.revision ?? 0);
    const nextGen = toBigInt(envelope.generation ?? 0);
    const nextRev = toBigInt(envelope.revision ?? 0);
    return nextGen < prevGen || (nextGen === prevGen && nextRev <= prevRev);
  }

  seed(envelope) {
    if (!envelope || typeof envelope.json !== "string") return null;
    if (this.#isOutdated(envelope)) return null;
    const value = this.#decode(envelope);
    this.#current = { value, envelope };
    return { value, envelope, headerJson: null, patch: null };
  }

  read(frame) {
    if (!frame || !frame.snapshot) return null;
    const envelope = frame.snapshot;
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
          const fullEnvelope = {
            revision: envelope.revision,
            generation: envelope.generation ?? 0,
            json: envelope.json,
          };
          this.#current = { value, envelope: fullEnvelope };
          return { value, envelope: fullEnvelope, headerJson: null, patch: null };
        }
        if (
          same &&
          prev &&
          base !== null &&
          toBigInt(envelope.generation ?? 0) === toBigInt(prev.envelope.generation ?? 0) &&
          toBigInt(prev.envelope.revision ?? 0) === toBigInt(base) &&
          toBigInt(envelope.revision ?? 0) === toBigInt(base) + 1n
        ) {
          const patch = {
            baseRevision: Number(toBigInt(base)),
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
              revision: envelope.revision,
              generation: envelope.generation ?? 0,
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

    const fresh = this.#reset();
    if (!fresh || this.#isOutdated(fresh)) return null;
    const value = this.#decode(fresh);
    const fullEnvelope = {
      revision: fresh.revision,
      generation: fresh.generation ?? 0,
      json: fresh.json,
    };
    this.#current = { value, envelope: fullEnvelope };
    return { value, envelope: fullEnvelope, headerJson: null, patch: null };
  }
}
