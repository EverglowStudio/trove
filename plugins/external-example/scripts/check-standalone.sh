#!/bin/sh
set -eu

# Run only in the integration owner's exclusive build slot.
: "${CARGO_TARGET_DIR:?set the centrally assigned existing absolute Cargo target directory}"
: "${WEFT_EXTERNAL_EXAMPLE_ARTIFACT:?set the immutable example build identity}"
case "$CARGO_TARGET_DIR" in
    /*) ;;
    *) echo 'CARGO_TARGET_DIR must be absolute' >&2; exit 1 ;;
esac
test -d "$CARGO_TARGET_DIR" || { echo 'The assigned target directory must already exist' >&2; exit 1; }
source_dir=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd -P)
test -f "$source_dir/Cargo.lock" || { echo 'Generate the standalone Cargo.lock in the central build slot first' >&2; exit 1; }
copy_root=$(mktemp -d "${TMPDIR:-/tmp}/weft-v17-external.XXXXXX")
trap 'rm -rf "$copy_root"' EXIT HUP INT TERM
for entry in Cargo.toml Cargo.lock rust-toolchain.toml README.md src tests examples; do
    cp -R "$source_dir/$entry" "$copy_root/$entry"
done
export CARGO_TARGET_DIR WEFT_EXTERNAL_EXAMPLE_ARTIFACT
export CARGO_BUILD_JOBS=2 CARGO_INCREMENTAL=0 CARGO_NET_GIT_FETCH_WITH_CLI=true
cd "$copy_root"
# There is no Trove parent, local path patch, dependency checkout or copied target.
cargo test --locked --manifest-path Cargo.toml --all-targets -- --test-threads=1
