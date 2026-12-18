# @trove/media-ui

Shared media presentation primitives and host-invoked browser WASM binding registry for Trove.

## Host Boundaries

- Importing `@trove/media-ui` or `@trove/media-ui/bindings` **never** loads or instantiates WASM automatically.
- Hosts invoke `await initMediaBindings()` explicitly (or inject a custom worker/runtime provider via `setMediaBindings(...)`).
- `src/style.css` is self-contained (`@source "./";` only) and never scans application directories.
