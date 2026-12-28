import { describe, expect, it } from "bun:test";
import type { ColumnState, JobRowState, ViewRow, ViewSessionSnapshot } from "@trove/panels";
import { createInitialActivitySnapshot, createInitialViewSnapshot } from "../src/worker/protocol.ts";
import { applyDisplayPatch, displayFrame, RowReader, type RowFrame } from "../src/worker/row-frames.ts";

const a = { row_id: "a", title: "One" };
const b = { row_id: "b", title: "Two" };
const c = { row_id: "c", title: "Three" };
const d = { row_id: "d", title: "Four" };
const changed = { ...b, title: "Two, changed" };
const stream = crypto.randomUUID();

const instanceId = crypto.randomUUID();

function column(index: number, rows: readonly ViewRow[]): ColumnState {
  return {
    column_index: index, title: String(index), path: [String(index)], directory_key: { index },
    generation: "2", rows, has_more: false, loading: false,
  };
}

function model(rows: readonly ViewRow[], columns: readonly ColumnState[] = []): ViewSessionSnapshot {
  return {
    ...createInitialViewSnapshot("same", "same-view"),
    rows,
    column_navigator: { columns, breadcrumb_collapsed_ancestors: [], visible_column_indices: [] },
  };
}

function frame(
  value: ViewSessionSnapshot, revision: bigint, base: bigint | null = null, lists: RowFrame["lists"] = [],
  generation = 1n, sessionId = stream, envInstanceId = instanceId,
): RowFrame {
  return {
    sessionId,
    base,
    snapshot: {
      instanceId: envInstanceId,
      sequence: revision,
      revision,
      viewRevision: revision,
      pendingRevision: 0n,
      eventCursor: revision,
      generation,
      json: JSON.stringify(value),
    },
    lists,
  };
}

const copy = (start: number, count: number) => ({ start, count, json: null });
const insert = (...rows: ViewRow[]) => ({ start: null, count: rows.length, json: JSON.stringify(rows) });
const root = { column: null, beforeCount: 1, afterCount: 1, runs: [copy(0, 1)] };

describe("Rust row frame subscription", () => {
  it("materializes moves, replacements, insertions, deletions and empty columns atomically in both realms", () => {
    const first = model([a, b, c], [column(8, [b, c]), column(13, [])]);
    const header = model([], [column(8, []), column(13, [])]);
    const expected = model([c, changed, a, d], [column(8, [b]), column(13, [c])]);
    const revision = 9007199254740993n;
    const reader = new RowReader("view", () => { throw new Error("unexpected reset"); });
    reader.read(frame(first, revision));
    const next = frame(header, revision + 1n, revision, [
      { column: null, beforeCount: 3, afterCount: 4, runs: [copy(2, 1), insert(changed), copy(0, 1), insert(d)] },
      { column: 0, beforeCount: 2, afterCount: 1, runs: [copy(0, 1)] },
      { column: 1, beforeCount: 0, afterCount: 1, runs: [insert(c)] },
    ]);
    const wire = reader.read(next)!;
    expect(wire.value).toEqual(expected);
    const display = structuredClone(displayFrame(first, wire.value, wire.patch!)!);
    expect(display.snapshot).toEqual(header);
    expect(display.edits.lists[0]!.runs[0]!.values).toBeNull();
    expect(applyDisplayPatch(first, display.snapshot, display.edits)).toEqual(expected);
    expect(first.rows).toEqual([a, b, c]);
    expect(reader.read(next)).toBeNull();
    expect(reader.read(frame(first, revision))).toBeNull();
    expect(reader.read(frame(model([d]), revision + 2n, null, [], 2n))?.value).toEqual(model([d]));
    expect(reader.read(frame(model([a]), revision + 9n, null, [], 3n, stream, crypto.randomUUID()))).toBeNull();
    expect(reader.read(frame(first, revision + 5n))).toBeNull();
  });

  it("never publishes a valid prefix on malformed ranges, wrong identity, wrong generation or skipped versions", () => {
    const initial = frame(model([a], [column(8, [])]), 1n);
    const header = model([], [column(8, [])]);
    const empty = { column: 0, beforeCount: 0, afterCount: 0, runs: [] };
    const invalid: RowFrame[] = [
      frame(header, 2n, 1n, [root]), frame(header, 2n, 1n, [root, root]),
      frame(header, 2n, 1n, [root, { ...empty, column: 1 }]),
      frame(header, 2n, 1n, [root, { ...empty, beforeCount: 1 }]),
      frame(header, 2n, 1n, [root, { ...empty, afterCount: 1 }]),
      frame(header, 2n, 1n, [root, { ...empty, runs: [copy(0, 0)] }]),
      frame(header, 2n, 1n, [{ ...root, runs: [copy(-1, 1)] }, empty]),
      frame(header, 2n, 1n, [{ ...root, runs: [copy(0xffff_ffff, 1)] }, empty]),
      frame(header, 2n, 1n, [{ ...root, runs: [copy(0, 1.5)] }, empty]),
      frame(header, 2n, 1n, [{ ...root, runs: [{ ...insert(a), json: "[]" }] }, empty]),
      frame(header, 2n, 1n, [{ ...root, runs: [{ ...insert(a), start: 0 }] }, empty]),
      frame(header, 2n, 1n, [{ ...root, runs: [{ ...insert(a), json: "[" }] }, empty]),
      frame(model([], [column(9, [])]), 2n, 1n, [root, empty]),
      frame(model([], [{ ...column(8, []), generation: "3" }]), 2n, 1n, [root, empty]),
      frame(model([], [{ ...column(8, []), directory_key: "different" }]), 2n, 1n, [root, empty]),
      frame(model([], [{ ...column(8, []), path: ["other"] }]), 2n, 1n, [root, empty]),
      frame(model([]), 2n, 1n, [root]),
      frame(header, 2n, 1n, [root, empty], 2n),
      frame(header, 2n, 1n, [root, empty], 1n, crypto.randomUUID()),
      frame(header, 2n, 0n, [root, empty]), frame(header, 3n, 1n, [root, empty]),
    ];
    let reloads = 0;
    const reader = new RowReader("view", () => { reloads++; return initial.snapshot; });
    reader.read(initial);
    for (const bad of invalid) expect(reader.read(bad)).toBeNull();
    expect(reloads).toBe(invalid.length);
    expect(reader.read(frame(header, 2n, 1n, [root, empty]))?.value).toEqual(model([a], [column(8, [])]));
  });

  it("recovers a late subscriber independently and preserves its base if a reload fails", () => {
    const fresh = frame(model([d]), 6n);
    const reader = new RowReader("view", () => fresh.snapshot);
    const gap = frame(model([]), 5n, 4n, [root]);
    expect(reader.read(gap)?.value).toEqual(model([d]));
    expect(reader.read(gap)).toBeNull();
    const other = new RowReader("view", () => { throw new Error("unavailable"); });
    other.read(frame(model([a]), 1n));
    expect(() => other.read(gap)).toThrow("unavailable");
    expect(other.read(frame(model([]), 2n, 1n, [root]))?.value).toEqual(model([a]));
    expect(reader.read(frame(model([]), 7n, 6n, [root]))?.value).toEqual(model([d]));
  });

  it("sends only the changed control projection when authorization invalidates one copied job", () => {
    const base = createInitialActivitySnapshot("node", "ws");
    const job = (id: string) => ({
      node_id: "node", workspace_id: "ws", namespace: "trove", run_command_id: id, supports_cancel: true,
    }) as JobRowState;
    const before = { ...base, jobs: [job("a"), job("b"), job("c")] };
    const next = { ...base, jobs: [job("a"), { ...job("b"), supports_cancel: false }, job("c")] };
    const plan = { base: 3n, lists: [{ column: null, beforeCount: 3, afterCount: 3,
      runs: [{ start: 0, count: 3, values: null }] }] };
    const display = displayFrame(before, next, plan)!;
    expect(display.snapshot).toEqual(base);
    expect(display.edits.lists[0]!.runs.map((run) => run.values)).toEqual([null, [next.jobs[1]], null]);
    expect(applyDisplayPatch(before, display.snapshot, display.edits)).toEqual(next);
    expect(applyDisplayPatch(before, { ...base, workspace_id: "other" }, display.edits)).toBeNull();
  });
});
