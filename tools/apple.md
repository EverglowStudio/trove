# Apple builds

Run from the Trove checkout on an Apple Silicon Mac with Xcode selected,
Tuist, the pinned Rust toolchain, the requested Rust targets, Homebrew FFmpeg
and pkg-config. The host build uses macOS and Homebrew FFmpeg. Each mobile
slice uses its own SDK and the native libraries verified by the resolved
Weft checkout's `apple/Liberika/native.py`.

`bindings` and `build` default to Debug for everyday development and worktree
validation. The default package covers the iOS simulator and Catalyst. Pass
one or more Rust triples to select the entire package. Repeating `--target`
also works. Each successful `bindings` invocation replaces the checkout's package.

```sh
python3 tools/apple.py sources
python3 tools/apple.py bindings
python3 tools/apple.py build --platform catalyst

python3 tools/apple.py bindings --target aarch64-apple-ios aarch64-apple-tvos aarch64-apple-tvos-sim
python3 tools/apple.py build --target aarch64-apple-ios aarch64-apple-tvos aarch64-apple-tvos-sim
```

For a fresh Debug Catalyst checkout, try
`python3 tools/apple.py --offline build --platform catalyst --compilation-cache`
after restoring the bindings. Xcode keeps DerivedData local to each checkout.
It shares a local CAS under `$XDG_CACHE_HOME/trove/xcode-cas` (by default
`~/.cache/trove/xcode-cas`) with a 1 GiB limit and no remote service.
Check `CompilationCacheMetrics` in `xcodebuild.log` for actual hits.

This option uses prefix mapping. The first edit after a cache hit can
recompile the app module. For command-line debugging, omit the flag or
map the source prefix in the current LLDB session with
`settings set target.source-map /^src "/absolute/path/to/trove/apps/apple"`.
Xcode writes the per-target mappings in `compilation-prefix-map.json`
under DerivedData. Tests, smoke builds and other platforms keep their usual settings.

For a Release build, request the same profile on both commands. For example,
to build only Catalyst with dependencies already cached, run

```sh
python3 tools/apple.py --offline bindings --release --target aarch64-apple-ios-macabi
python3 tools/apple.py --offline build --release --platform catalyst
```

`build` checks the requested profile and slice against
`.artifacts/apple/bindings.json` before starting Tuist. Run `bindings` again
when switching profiles. UI smoke (`TROVE_UI_SMOKE=1`) uses Debug only,
with a separate Catalyst package under `.artifacts/ui-smoke-apple`.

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

## Reuse and outputs

`bindings` can restore a verified package across worktrees. The cache key
includes the requested slices, profile, features, toolchain, Cargo configuration,
source files and native inputs. A hit still verifies the package inventory,
independent provenance and native hashes. Use `bindings --no-cache` to skip
both reading and writing the shared cache. Regenerate bindings if `build`
reports changed inputs.

In a managed workspace, set `TASK` to your registered task name. Run each
command directly from the workspace root and leave Cargo output paths unset
so the task can select its assigned build root.

```sh
just wf run "$TASK" applebindings --repo trove -- python3 -B tools/apple.py --offline bindings
just wf run "$TASK" appleapp --repo trove -- python3 -B tools/apple.py --offline build --platform catalyst
```

The package and receipt stay in the checkout. Registered task builds write
logs to `$WEFT_TASK_OUTPUT/apple/evidence/<timestamp>-<command>/` or
`$WEFT_TASK_OUTPUT/ui-smoke-apple/evidence/<timestamp>-<command>/`.
Standalone and isolated release runs keep evidence under the corresponding
`.artifacts/<name>/evidence/` directory. Multi-platform builds create one
subdirectory per platform.

`build` prints the unsigned app path under
`apps/apple/.build/DerivedData-<platform>/Build/Products/`. The configuration
selects the directory prefix, for example `Debug-maccatalyst` or
`Release-maccatalyst`. Signing, installation and launch are separate steps.
