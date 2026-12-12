#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."
export CARGO_INCREMENTAL=0
export RUST_MIN_STACK="${RUST_MIN_STACK:-8388608}"
standalone=(crates/trove-browser-contract/Cargo.toml tools/trove-bench/Cargo.toml)

format() {
    cargo fmt --all -- --check
    for manifest in "${standalone[@]}"; do
        cargo fmt --manifest-path "$manifest" -- --check
    done
}

lint() {
    cargo clippy --workspace --all-targets --locked -- -D warnings -D clippy::dbg_macro
    for manifest in "${standalone[@]}"; do
        cargo clippy --manifest-path "$manifest" --all-targets --locked -- -D warnings -D clippy::dbg_macro
    done
}

prepare_fixture() {
    local exports
    exports=$(python3 - <<'PY'
import json
import os
from pathlib import Path
import subprocess
import shlex
import tomllib

revision = tomllib.loads(Path("Cargo.toml").read_text())["workspace"]["dependencies"]["weft-plugin-sdk"]["rev"]
packages = json.loads(subprocess.check_output(["cargo", "metadata", "--format-version", "1", "--locked"]))["packages"]
source = f"git+https://github.com/EverglowStudio/weft.git?rev={revision}#{revision}"
def locked_manifest(name):
    [package] = [p for p in packages if p["name"] == name]
    linked = "# BEGIN Managed by tools/workspace.py dev-link;" in Path("Cargo.toml").read_text()
    if linked:
        platform = Path.cwd().parent / "weft"
        if package["source"] is not None or not Path(package["manifest_path"]).resolve().is_relative_to(platform):
            raise SystemExit(f"{name} must resolve from the linked Weft checkout")
    elif package["source"] != source:
        raise SystemExit(f"{name} must resolve from the locked Weft source")
    return Path(package["manifest_path"])

locked_manifest("weft-core")
locked_manifest("generic-btree")
manifest = locked_manifest("weft-plugin-sdk").parents[2] / "plugins/local-import/Cargo.toml"
target = Path(json.loads(subprocess.check_output(
    ["cargo", "metadata", "--no-deps", "--format-version", "1"]))["target_directory"])
output = ["--target-dir", str(target / "local-import" / revision)] if manifest.is_relative_to(Path(os.environ.get("CARGO_HOME", Path.home() / ".cargo"))) else []
build = subprocess.run(
    ["cargo", "build", "--manifest-path", str(manifest), *output, "--locked", "--bin", "weft-local-import",
     "--message-format=json-render-diagnostics"], check=True, stdout=subprocess.PIPE, text=True,
    env=dict(os.environ, WEFT_CARGO_CONSUMER_ROOT=str(Path.cwd())),
)
messages = [json.loads(line) for line in build.stdout.splitlines()]
[binary] = [m for m in messages if m["reason"] == "compiler-artifact"
            and m["target"]["name"] == "weft-local-import" and m["executable"]]
[artifact] = [value for m in messages if m["reason"] == "build-script-executed"
              and m["package_id"] == binary["package_id"]
              for key, value in m["env"] if key == "WEFT_LOCAL_IMPORT_ARTIFACT"]
print("export WEFT_LOCAL_IMPORT_EXECUTABLE=" + shlex.quote(binary["executable"]))
print("export WEFT_LOCAL_IMPORT_ARTIFACT=" + shlex.quote(artifact))
PY
    )
    eval "$exports"
}

native() {
    prepare_fixture
    cargo test --workspace --locked --no-fail-fast
    cargo test --locked -p trove-management --test local_import_contract -- --ignored --test-threads=1
    cargo test --manifest-path crates/trove-browser-contract/Cargo.toml --locked
}

wasm() {
    # Match the Web bindings and catalog browser, without native-only features.
    local package selected=()
    for package in trove-core trove-ffi; do
        if [[ $# -eq 0 || " $* " == *" $package "* ]]; then
            selected+=(-p "$package")
        fi
    done
    if (( ${#selected[@]} )); then
        cargo check "${selected[@]}" --target wasm32-unknown-unknown --locked
    fi
}

check_tools() {
    for manifest in "${standalone[@]}"; do
        cargo check --manifest-path "$manifest" --locked
    done
}

if [[ "${1:-}" == check && $# -gt 1 ]]; then
    [[ "$2" == --packages && $# -gt 2 ]] || { echo 'Usage: tools/ci.sh check --packages <name>...' >&2; exit 2; }
    shift 2
    packages=(--manifest-path "${WEFT_CHECK_MANIFEST:-Cargo.toml}")
    for package in "$@"; do packages+=(-p "$package"); done
    cargo fmt "${packages[@]}" -- --check
    if [[ -n "${WEFT_CHECK_FEATURES:-}" ]]; then packages+=(--features "$WEFT_CHECK_FEATURES"); fi
    if [[ -n "${WEFT_CHECK_CONFIG:-}" ]]; then
        cargo() { command cargo "$1" --config "$WEFT_CHECK_CONFIG" "${@:2}"; }
    fi
    cargo clippy "${packages[@]}" --all-targets --locked -- -D warnings -D clippy::dbg_macro
    case " $* " in
        *" trove-host "*|*" trove-management "*|*" trove-bench "*)
            if [[ -z "${WEFT_CHECK_CONFIG:-}" ]]; then prepare_fixture; fi ;;
    esac
    cargo test "${packages[@]}" --locked --no-fail-fast
    if [[ "${WEFT_CHECK_MANIFEST:-Cargo.toml}" -ef Cargo.toml ]]; then
        wasm "$@"
        if [[ " $* " == *" trove-management "* ]]; then
            cargo test --locked -p trove-management --test local_import_contract -- --ignored --test-threads=1
        fi
    fi
    exit 0
fi

case "${1:-all}" in
    fmt) format ;;
    clippy) lint ;;
    native) native ;;
    wasm) wasm ;;
    tools) check_tools ;;
    # lint already runs cargo clippy --all-targets --locked on every standalone manifest.
    all|check) format; lint; native; wasm ;;
    *) echo 'Usage: tools/ci.sh [all|check|fmt|clippy|native|wasm|tools]' >&2; exit 2 ;;
esac
