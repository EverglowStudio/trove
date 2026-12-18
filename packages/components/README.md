# @trove/components

Shared, host-agnostic React 18 UI primitives and CSS design tokens for Trove Web, Chrome Extension (Popup & SidePanel), and Electron surfaces.

## Design Rules

- **Zero WASM, Chrome API, or Node runtime imports**: safe to import directly inside Chrome MV3 Popups.
- **Strictly one-way styling**: `src/style.css` declares `@source "./";` only and uses static class names with CSS custom properties for light/dark themes and compact/comfortable density.
- **Immutable Rust/host snapshots**: subscribe via `useSnapshotStore<T>(adapter)` (`useSyncExternalStore`); components never compute business sort/filter/rate/ETA/rating rules in JS.
