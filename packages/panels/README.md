# @trove/panels

Higher-level cross-platform UI panels driven purely by typed Rust `trove-ui` JSON snapshots and intent dispatchers.

## Host Boundaries

- Depends strictly on `@trove/components` and React 18 — **zero WASM, Chrome API, or Node runtime imports**.
- Safe to import inside Chrome MV3 Popup, Chrome Extension SidePanel, Web (`apps/web`), and Electron Renderer.
- Panels accept either an immutable snapshot (`snapshot`) or a `StoreAdapter<Snapshot>` (`store`, subscribed via `useSnapshotStore`).
- Hosts inject intent dispatchers, media openers, and capabilities; panels never mutate snapshots in place or re-implement Rust query/sort/filter/progress/rating rules.
