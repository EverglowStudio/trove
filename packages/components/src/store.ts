import { useCallback, useRef, useSyncExternalStore } from "react";

/**
 * Host-provided store adapter over immutable Rust/host state snapshots.
 *
 * Contract:
 * - `getSnapshot()` MUST return the exact same object reference across calls
 *   when the underlying state revision has not changed.
 * - `subscribe(listener)` MUST return an idempotent cleanup function that
 *   removes ONLY this listener without cancelling host/Rust operations.
 */
export interface StoreAdapter<T> {
  readonly getSnapshot: () => T;
  readonly subscribe: (listener: () => void) => () => void;
  readonly getServerSnapshot?: () => T;
}

/**
 * Subscribe a React component to an immutable Rust/host snapshot stream via
 * `useSyncExternalStore`, guaranteeing clean unsubscribe on unmount and zero
 * stale closures when `adapter` changes.
 */
export function useSnapshotStore<T>(adapter: StoreAdapter<T>): T {
  const subscribe = useCallback(
    (onStoreChange: () => void) => adapter.subscribe(onStoreChange),
    [adapter],
  );
  const getSnapshot = useCallback(() => adapter.getSnapshot(), [adapter]);
  const getServerSnapshot = useCallback(
    () => (adapter.getServerSnapshot ? adapter.getServerSnapshot() : adapter.getSnapshot()),
    [adapter],
  );

  return useSyncExternalStore(subscribe, getSnapshot, getServerSnapshot);
}

/**
 * Subscribe to a derived slice of an immutable snapshot while preserving
 * referential stability when `isEqual(prev, next)` holds.
 */
export function useSnapshotSelector<T, S>(
  adapter: StoreAdapter<T>,
  selector: (snapshot: T) => S,
  isEqual: (prev: S, next: S) => boolean = Object.is,
): S {
  const selectorRef = useRef(selector);
  selectorRef.current = selector;
  const isEqualRef = useRef(isEqual);
  isEqualRef.current = isEqual;

  const cachedRef = useRef<{ hasValue: boolean; snapshot: T | undefined; selected: S | undefined }>({
    hasValue: false,
    snapshot: undefined,
    selected: undefined,
  });

  const subscribe = useCallback(
    (onStoreChange: () => void) => adapter.subscribe(onStoreChange),
    [adapter],
  );

  const getSelectedSnapshot = useCallback((): S => {
    const snapshot = adapter.getSnapshot();
    const cache = cachedRef.current;
    if (cache.hasValue && Object.is(cache.snapshot, snapshot)) {
      return cache.selected as S;
    }
    const nextSelected = selectorRef.current(snapshot);
    if (cache.hasValue && isEqualRef.current(cache.selected as S, nextSelected)) {
      cache.snapshot = snapshot;
      return cache.selected as S;
    }
    cache.hasValue = true;
    cache.snapshot = snapshot;
    cache.selected = nextSelected;
    return nextSelected;
  }, [adapter]);

  return useSyncExternalStore(subscribe, getSelectedSnapshot, getSelectedSnapshot);
}

/**
 * Immutable in-memory `StoreAdapter<T>` helper for host bridges and tests.
 * Never mutates snapshots in place; emits to subscribers only when the snapshot
 * reference changes (or `replace` is called with a new object).
 */
export interface WritableStoreAdapter<T> extends StoreAdapter<T> {
  readonly setSnapshot: (next: T) => void;
  readonly updateSnapshot: (updater: (current: T) => T) => void;
  readonly listenerCount: () => number;
}

export function createMemoryStoreAdapter<T>(initial: T): WritableStoreAdapter<T> {
  let current = initial;
  const listeners = new Set<() => void>();

  const emit = () => {
    // Copy listener list so unsubscribes during notification never skip siblings.
    for (const listener of Array.from(listeners)) {
      listener();
    }
  };

  return {
    getSnapshot: () => current,
    getServerSnapshot: () => current,
    subscribe: (listener) => {
      listeners.add(listener);
      let active = true;
      return () => {
        if (!active) return;
        active = false;
        listeners.delete(listener);
      };
    },
    setSnapshot: (next) => {
      if (Object.is(current, next)) return;
      current = next;
      emit();
    },
    updateSnapshot: (updater) => {
      const next = updater(current);
      if (Object.is(current, next)) return;
      current = next;
      emit();
    },
    listenerCount: () => listeners.size,
  };
}
