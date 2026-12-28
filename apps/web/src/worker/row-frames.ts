// Rust resolves keys and validates the batch. Both JS realms execute only
// ordered copies and inserts against the previous immutable array.
import type { WorkerSnapshotEnvelope, WorkerAsyncStream, WorkerSessionHandle } from "./runtime.ts";
import type { WorkerSnapshotMap } from "./protocol.ts";

export type RowDomain = "view" | "activity";
type Snapshot = WorkerSnapshotMap[RowDomain];
type Item = WorkerSnapshotMap["view"]["rows"][number] | WorkerSnapshotMap["activity"]["jobs"][number];

interface Edit {
  readonly start: number | null;
  readonly count: number;
  readonly json: string | null;
}
interface Batch {
  readonly column: number | null;
  readonly beforeCount: number;
  readonly afterCount: number;
  readonly runs: readonly Edit[];
}
export interface RowFrame {
  readonly sessionId: string;
  readonly base: bigint | null;
  readonly snapshot: WorkerSnapshotEnvelope;
  readonly lists: readonly Batch[];
}
export interface RowSessionHandle extends WorkerSessionHandle {
  readonly rowUpdates: () => WorkerAsyncStream<RowFrame>;
}

interface Run {
  readonly start: number | null;
  readonly count: number;
  readonly values: readonly Item[] | null;
}
interface Plan extends Omit<Batch, "runs"> {
  readonly runs: readonly Run[];
}
export interface DisplayPatch {
  readonly base: bigint;
  readonly lists: readonly Plan[];
}

function lists(snapshot: Snapshot): readonly (readonly Item[])[] {
  if ("jobs" in snapshot) return [snapshot.jobs];
  return [snapshot.rows, ...(snapshot.column_navigator?.columns ?? []).map((col) => col.rows)];
}

function withLists(snapshot: Snapshot, rows: readonly (readonly Item[])[]): Snapshot {
  if ("jobs" in snapshot) {
    return { ...snapshot, jobs: rows[0] as WorkerSnapshotMap["activity"]["jobs"] };
  }
  const root = { ...snapshot, rows: rows[0] as WorkerSnapshotMap["view"]["rows"] };
  const navigator = snapshot.column_navigator;
  if (!navigator) return root;
  return {
    ...root,
    column_navigator: {
      ...navigator,
      columns: navigator.columns.map((col, index) => ({
        ...col,
        rows: rows[index + 1] as WorkerSnapshotMap["view"]["rows"],
      })),
    },
  };
}

function validCount(n: number): boolean {
  return Number.isSafeInteger(n) && n >= 0 && n <= 0xffff_ffff;
}

function sameScope(a: Snapshot, b: Snapshot): boolean {
  if ("jobs" in a) return "jobs" in b && a.node_id === b.node_id && a.workspace_id === b.workspace_id;
  if ("jobs" in b || a.session_id !== b.session_id || a.view_id !== b.view_id ||
      a.generation !== b.generation) return false;
  const old = a.column_navigator?.columns ?? [];
  const next = b.column_navigator?.columns ?? [];
  return old.length === next.length && old.every((col, index) => {
    const other = next[index]!;
    return col.column_index === other.column_index && col.generation === other.generation &&
      col.path.length === other.path.length && col.path.every((part, i) => part === other.path[i]) &&
      JSON.stringify(col.directory_key) === JSON.stringify(other.directory_key);
  });
}

/** Build every list before publishing any of them. No in-place edits. */
export function applyDisplayPatch(previous: Snapshot, header: Snapshot, patch: DisplayPatch): Snapshot | null {
  if (!sameScope(previous, header)) return null;
  const old = lists(previous);
  const columns = lists(header);
  if (patch.lists.length !== columns.length || columns.length !== old.length) return null;
  const built: (readonly Item[])[] = [];
  for (const [i, batch] of patch.lists.entries()) {
    const source = old[i];
    if (
      !source || columns[i]?.length !== 0 ||
      batch.column !== (i === 0 ? null : i - 1) ||
      batch.beforeCount !== source.length || !validCount(batch.afterCount)
    ) return null;
    const only = batch.runs[0];
    if (batch.runs.length === 1 && only?.start === 0 && only.values === null &&
        only.count > 0 && only.count === source.length && only.count === batch.afterCount) {
      built.push(source);
      continue;
    }
    const output: Item[] = [];
    for (const run of batch.runs) {
      if (!validCount(run.count) || !run.count || output.length + run.count > batch.afterCount) return null;
      if (run.start === null) {
        if (!Array.isArray(run.values) || run.values.length !== run.count) return null;
        for (const value of run.values) output.push(value);
      } else {
        if (run.values !== null || !validCount(run.start) || run.start + run.count > source.length) return null;
        for (let j = 0; j < run.count; j++) output.push(source[run.start + j]!);
      }
    }
    if (output.length !== batch.afterCount) return null;
    built.push(output);
  }
  return withLists(header, built);
}

interface DecodedFrame {
  readonly value: Snapshot;
  readonly envelope: WorkerSnapshotEnvelope;
  readonly patch: DisplayPatch | null;
}

/** One cursor per actual Rust subscription. Dispatch replies cannot advance it. */
export class RowReader {
  private instanceId: string | null = null;
  private session: string | null = null;
  private current: DecodedFrame | null = null;

  constructor(
    private readonly domain: RowDomain,
    private readonly reset: () => WorkerSnapshotEnvelope,
    expectedInstanceId?: string | null,
  ) {
    if (expectedInstanceId && expectedInstanceId.length > 0) {
      this.instanceId = expectedInstanceId;
    }
  }

  private decode(snapshot: WorkerSnapshotEnvelope): Snapshot {
    const value = JSON.parse(snapshot.json) as Snapshot;
    if ((this.domain === "activity") !== ("jobs" in value) || !lists(value).every(Array.isArray)) {
      throw new Error("invalid row snapshot");
    }
    return value;
  }

  read(frame: RowFrame): DecodedFrame | null {
    const envelope = frame.snapshot;
    if (!envelope.instanceId) return null;
    if (this.instanceId !== null && envelope.instanceId !== this.instanceId) {
      return null;
    }
    const prev = this.current;
    const same = frame.sessionId === this.session;
    const outdated = (next: WorkerSnapshotEnvelope) => prev !== null && (
      next.instanceId !== prev.envelope.instanceId ||
      next.generation < prev.envelope.generation ||
      next.sequence < prev.envelope.sequence ||
      (next.generation === prev.envelope.generation && next.revision <= prev.envelope.revision)
    );
    if (same && outdated(envelope)) return null;
    if (this.instanceId === null) this.instanceId = envelope.instanceId;
    if (this.session === null && frame.sessionId) this.session = frame.sessionId;
    if (frame.sessionId === this.session && envelope.instanceId === this.instanceId) {
      try {
        if (frame.base === null && frame.lists.length === 0) {
          return this.current = { value: this.decode(envelope), envelope, patch: null };
        }
        if (same && prev && frame.base !== null &&
            envelope.instanceId === prev.envelope.instanceId &&
            envelope.generation === prev.envelope.generation &&
            prev.envelope.revision === frame.base &&
            envelope.revision === frame.base + 1n) {
          const patch: DisplayPatch = {
            base: frame.base,
            lists: frame.lists.map((list) => ({
              ...list, runs: list.runs.map((run) => ({
                start: run.start, count: run.count,
                values: run.json === null ? null : JSON.parse(run.json) as Item[],
              })),
            })),
          };
          const value = applyDisplayPatch(prev.value, this.decode(envelope), patch);
          if (value) return this.current = { value, envelope, patch };
        }
      } catch {
        // Never apply a valid prefix of a malformed batch.
      }
    }
    const fresh = this.reset();
    if (!fresh.instanceId || (this.instanceId !== null && fresh.instanceId !== this.instanceId)) {
      return null;
    }
    if (outdated(fresh)) return null;
    return this.current = { value: this.decode(fresh), envelope: fresh, patch: null };
  }
}

/** Keep the Rust copy ranges across postMessage. Changed rows contain their
 * display projection. Authorization changes may also invalidate reused rows. */
export function displayFrame(previous: Snapshot, next: Snapshot, patch: DisplayPatch): {
  snapshot: Snapshot;
  edits: DisplayPatch;
} | null {
  if (!sameScope(previous, next)) return null;
  const old = lists(previous);
  const current = lists(next);
  if (old.length !== current.length || current.length !== patch.lists.length) return null;
  const projected: Plan[] = [];
  for (const [i, batch] of patch.lists.entries()) {
    const before = old[i]!;
    const after = current[i]!;
    if (before.length !== batch.beforeCount || after.length !== batch.afterCount) return null;
    let at = 0;
    const runs: Run[] = [];
    for (const run of batch.runs) {
      if (run.start === null) {
        runs.push({ ...run, values: after.slice(at, at + run.count) });
      } else {
        if ("jobs" in next) {
          let copied = 0;
          for (let j = 0; j < run.count; j++) {
            const left = before[run.start + j]!;
            const right = after[at + j]!;
            if (!("run_command_id" in left) || !("run_command_id" in right) ||
                left.node_id !== right.node_id || left.workspace_id !== right.workspace_id ||
                left.namespace !== right.namespace || left.run_command_id !== right.run_command_id) return null;
            if (left.supports_pause !== right.supports_pause ||
                left.supports_resume !== right.supports_resume ||
                left.supports_cancel !== right.supports_cancel) {
              if (copied < j) runs.push({ start: run.start + copied, count: j - copied, values: null });
              runs.push({ start: null, count: 1, values: [right] });
              copied = j + 1;
            }
          }
          if (copied < run.count) {
            runs.push({ start: run.start + copied, count: run.count - copied, values: null });
          }
        } else {
          runs.push(run);
        }
      }
      at += run.count;
    }
    projected.push({ ...batch, runs });
  }
  return { snapshot: withLists(next, current.map(() => [])), edits: { base: patch.base, lists: projected } };
}
