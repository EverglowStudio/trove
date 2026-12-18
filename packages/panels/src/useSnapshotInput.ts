import { useMemo } from "react";
import { useSnapshotStore } from "@trove/components";
import type { StoreAdapter } from "@trove/components";

const NOOP_UNSUBSCRIBE = () => {};
const NOOP_SUBSCRIBE = () => NOOP_UNSUBSCRIBE;

export type SnapshotInputProps<T> =
  | { readonly snapshot: T; readonly store?: never }
  | { readonly store: StoreAdapter<T>; readonly snapshot?: never };

/**
 * Resolve either a direct immutable snapshot prop or a reactive `StoreAdapter<T>`
 * via `useSnapshotStore` without conditional hooks.
 */
export function useSnapshotInput<T>(input: SnapshotInputProps<T>): T {
  const store = input.store;
  const snapshot = input.snapshot;
  const adapter = useMemo<StoreAdapter<T>>(
    () =>
      store ?? {
        getSnapshot: () => snapshot as T,
        getServerSnapshot: () => snapshot as T,
        subscribe: NOOP_SUBSCRIBE,
      },
    [store, snapshot],
  );
  return useSnapshotStore(adapter);
}
