/**
 * Renderer-side immutable Stage 2 `UiRowFrame` patch applicator for Electron.
 *
 * Mirrors `apps/electron/electron/row-frames.mjs` and `apps/web/src/worker/row-frames.ts`:
 * executes only validated copy/insert runs against the previous immutable array,
 * returning `null` on any scope mismatch or bounds error so the host client
 * immediately pulls an authoritative full snapshot via `bridge.getSnapshot(...)`.
 */

import type { ActivitySnapshot, ViewSessionSnapshot } from "@trove/panels";
import type { DesktopRowPatch } from "./desktop-bridge.ts";

export type RowPatchDomain = "view" | "activity";
type RowSnapshot = ViewSessionSnapshot | ActivitySnapshot;
type RowItem = ViewSessionSnapshot["rows"][number] | ActivitySnapshot["jobs"][number];

function validCount(n: number): boolean {
  return Number.isSafeInteger(n) && n >= 0 && n <= 0xffff_ffff;
}

function getLists(domain: RowPatchDomain, snapshot: RowSnapshot): readonly (readonly RowItem[])[] | null {
  if (domain === "activity") {
    return "jobs" in snapshot && Array.isArray(snapshot.jobs) ? [snapshot.jobs] : null;
  }
  if ("jobs" in snapshot || !Array.isArray(snapshot.rows)) return null;
  const cols = snapshot.column_navigator?.columns ?? [];
  return [snapshot.rows, ...cols.map((col) => col.rows)];
}

function withLists(
  domain: RowPatchDomain,
  snapshot: RowSnapshot,
  rows: readonly (readonly RowItem[])[],
): RowSnapshot {
  if (domain === "activity") {
    return {
      ...(snapshot as ActivitySnapshot),
      jobs: rows[0] as ActivitySnapshot["jobs"],
    };
  }
  const view = snapshot as ViewSessionSnapshot;
  const root: ViewSessionSnapshot = {
    ...view,
    rows: rows[0] as ViewSessionSnapshot["rows"],
  };
  const navigator = view.column_navigator;
  if (!navigator) return root;
  return {
    ...root,
    column_navigator: {
      ...navigator,
      columns: navigator.columns.map((col, index) => ({
        ...col,
        rows: rows[index + 1] as ViewSessionSnapshot["rows"],
      })),
    },
  };
}

function sameScope(domain: RowPatchDomain, a: RowSnapshot, b: RowSnapshot): boolean {
  if (domain === "activity") {
    return (
      "jobs" in a &&
      "jobs" in b &&
      a.node_id === b.node_id &&
      a.workspace_id === b.workspace_id
    );
  }
  if ("jobs" in a || "jobs" in b) return false;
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
        other !== undefined &&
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
 * Apply an immutable `DesktopRowPatch` against `previous` and `header`.
 * Returns `null` on any scope mismatch, length violation, or invalid run.
 */
export function applyDesktopRowPatch<T extends RowSnapshot>(
  domain: RowPatchDomain,
  previous: T,
  header: T,
  patch: DesktopRowPatch,
): T | null {
  if (!sameScope(domain, previous, header)) return null;
  const oldLists = getLists(domain, previous);
  const headerLists = getLists(domain, header);
  if (!oldLists || !headerLists) return null;
  if (patch.lists.length !== headerLists.length || headerLists.length !== oldLists.length) {
    return null;
  }

  const built: (readonly RowItem[])[] = [];
  for (let i = 0; i < patch.lists.length; i += 1) {
    const batch = patch.lists[i];
    const source = oldLists[i];
    const headerList = headerLists[i];
    const expectedColumn = i === 0 ? null : i - 1;
    if (
      !batch ||
      !source ||
      !headerList ||
      headerList.length !== 0 ||
      batch.column !== expectedColumn ||
      batch.beforeCount !== source.length ||
      !validCount(batch.afterCount)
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

    const output: RowItem[] = [];
    for (const run of batch.runs) {
      if (!validCount(run.count) || run.count === 0 || output.length + run.count > batch.afterCount) {
        return null;
      }
      if (run.start === null) {
        if (!Array.isArray(run.values) || run.values.length !== run.count) return null;
        for (const value of run.values) output.push(value as RowItem);
      } else {
        if (run.values !== null || !validCount(run.start) || run.start + run.count > source.length) {
          return null;
        }
        for (let j = 0; j < run.count; j += 1) {
          output.push(source[run.start + j]!);
        }
      }
    }
    if (output.length !== batch.afterCount) return null;
    built.push(output);
  }

  return withLists(domain, header, built) as T;
}
