#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."
export CARGO_INCREMENTAL=0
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

native() {
    python3 - <<'PY'
import json
import os
from pathlib import Path
import subprocess
import tomllib

revision = tomllib.loads(Path("Cargo.toml").read_text())["workspace"]["dependencies"]["weft-plugin-sdk"]["rev"]
packages = json.loads(subprocess.check_output(["cargo", "metadata", "--format-version", "1", "--locked"]))["packages"]
source = f"git+https://github.com/EverglowStudio/weft.git?rev={revision}#{revision}"
def locked_manifest(name):
    [package] = [p for p in packages if p["name"] == name]
    if package["source"] != source:
        raise SystemExit(f"{name} must resolve from the locked Weft source")
    return Path(package["manifest_path"])

locked_manifest("weft-core")
locked_manifest("generic-btree")
manifest = locked_manifest("weft-plugin-sdk").parents[2] / "plugins/local-import/Cargo.toml"
target = Path(json.loads(subprocess.check_output(
    ["cargo", "metadata", "--no-deps", "--format-version", "1"]))["target_directory"])
build = subprocess.run(
    ["cargo", "build", "--manifest-path", str(manifest), "--target-dir", str(target / "local-import" / revision), "--locked", "--bin", "weft-local-import",
     "--message-format=json-render-diagnostics"], check=True, stdout=subprocess.PIPE, text=True,
    env=dict(os.environ, WEFT_CARGO_CONSUMER_ROOT=str(Path.cwd())),
)
messages = [json.loads(line) for line in build.stdout.splitlines()]
[binary] = [m for m in messages if m["reason"] == "compiler-artifact"
            and m["target"]["name"] == "weft-local-import" and m["executable"]]
[artifact] = [value for m in messages if m["reason"] == "build-script-executed"
              and m["package_id"] == binary["package_id"]
              for key, value in m["env"] if key == "WEFT_LOCAL_IMPORT_ARTIFACT"]
os.environ["WEFT_LOCAL_IMPORT_EXECUTABLE"] = binary["executable"]
os.environ["WEFT_LOCAL_IMPORT_ARTIFACT"] = artifact
subprocess.run(["cargo", "test", "--workspace", "--locked", "--no-fail-fast"], check=True)
subprocess.run(
    ["cargo", "test", "--locked", "-p", "trove-management", "--test", "local_import_contract",
     "--", "--ignored", "--test-threads=1"], check=True,
)
PY
    cargo test --manifest-path crates/trove-browser-contract/Cargo.toml --locked
}

wasm() {
    cargo check --workspace --target wasm32-unknown-unknown --locked
}

check_tools() {
    for manifest in "${standalone[@]}"; do
        cargo check --manifest-path "$manifest" --locked
    done
}

case "${1:-all}" in
    fmt) format ;;
    clippy) lint ;;
    native) native ;;
    wasm) wasm ;;
    tools) check_tools ;;
    all|check) format; lint; native; wasm; check_tools ;;
    *) echo 'Usage: tools/ci.sh [all|check|fmt|clippy|native|wasm|tools]' >&2; exit 2 ;;
esac
