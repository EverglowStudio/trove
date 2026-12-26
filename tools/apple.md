# Apple builds

Run from the Trove checkout on an Apple Silicon Mac with Xcode selected,
Tuist, the pinned Rust toolchain, the requested Rust targets, Homebrew FFmpeg
and pkg-config. The host build uses macOS and Homebrew FFmpeg. Each mobile
slice uses its own SDK and the native libraries verified by the resolved
Weft checkout's `apple/Liberika/native.py`.

By default `bindings` generates the iOS simulator and Catalyst slices. Pass
one or more Rust triples to select the entire package. Repeating `--target`
also works. Each successful invocation replaces the checkout's bindings.

```sh
python3 tools/apple.py sources
python3 tools/apple.py bindings
python3 tools/apple.py build --platform catalyst

python3 tools/apple.py bindings --target aarch64-apple-ios aarch64-apple-tvos aarch64-apple-tvos-sim
python3 tools/apple.py build --target aarch64-apple-ios aarch64-apple-tvos aarch64-apple-tvos-sim
```

| Build platform | Rust target |
| --- | --- |
| device | aarch64-apple-ios |
| simulator | aarch64-apple-ios-sim |
| catalyst | aarch64-apple-ios-macabi |
| tvos | aarch64-apple-tvos |
| tvos-simulator | aarch64-apple-tvos-sim |

Set `WEFT_LIBERIKA_NATIVE_DIR` to an absolute directory to override
`.artifacts/apple/native`. Use the same root for both commands. Bindings
prepare and verify the native inputs under `<root>/<target>/lgpl`, including
on cache hits. To check them separately, run
`python3 tools/apple.py --offline dependencies verify --target aarch64-apple-ios`.
Place `--offline` before the subcommand to use cached dependencies.

Build checks the full package's native hashes against the bindings receipt.
Rebuild bindings if those inputs change. A build produces unsigned Release
apps under `apps/apple/.build` and logs under `.artifacts/apple/evidence`
with one subdirectory per platform for multi-target builds. It does not sign, install or run the apps.
