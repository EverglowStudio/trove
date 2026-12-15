#!/usr/bin/env python3
"""Build the generated Trove Library example and run it in the selected host."""
import argparse
import os
import subprocess
import sys
import tempfile
from pathlib import Path

sys.dont_write_bytecode = True
from apple_sources import ROOT, build_generator, metadata, owned_target, sources, unique  # noqa: E402

APP = ROOT / "apps/library-example"
FEATURES = ("library-example", "owned-byte-bindings")


def build(host: str, cached_generator: bool) -> None:
    offline = os.getenv("CARGO_NET_OFFLINE") == "true"
    origin = sources(offline)
    target = owned_target(ROOT / "target")
    env = dict(os.environ, CARGO_TARGET_DIR=str(target), CARGO_PROFILE_DEV_DEBUG="0",
               CARGO_INCREMENTAL="0", WEFT_CARGO_CONSUMER_ROOT=str(ROOT),
               WEFT_CARGO_CONSUMER_TARGET=str(target))
    if cached_generator:
        revision = origin["platform"]["revision"]
        generator = target / "binding-cache/generator" / revision / "debug/weft-bindgen"
    else:
        generator = build_generator(origin, env)
    engine = "napi" if host == "electron" else "wasm"
    package = target / "bindings" / f"library-{host}"
    command = [generator, "artifacts", "build", "--manifest-path", ROOT / "crates/trove-ffi/Cargo.toml",
               "--target", host, "--managed-layout", "--package-dir", package, "--no-format",
               "--crate", "trove_ffi", "--cargo-feature", ",".join(FEATURES),
               f"--{engine}-target-dir", target / "binding-cache" / f"library-{host}"]
    subprocess.run(command, cwd=ROOT, env=env, check=True)
    flags = ["--features", ",".join(f"trove_ffi/{feature}" for feature in FEATURES)]
    if host == "wasm":
        flags.extend(["--filter-platform", "wasm32-unknown-unknown"])
    graph = metadata(package / "native/hosts" / engine / "Cargo.toml", offline, *flags)
    if Path(unique(graph, "trove-ffi")["manifest_path"]).resolve() != ROOT / "crates/trove-ffi/Cargo.toml":
        raise RuntimeError("Generated host used a different Trove SDK")
    for name in ("uniffi", "uniffi_core", "uniffi_macros", "weft-core", "weft-media"):
        if unique(graph, name)["source"] != origin["platform_source"]:
            raise RuntimeError(f"Generated host used a different {name}")
    for name, package_id in origin["runtime"].items():
        if unique(graph, name)["id"] != package_id:
            raise RuntimeError(f"Generated host used a different {name}")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("host", choices=("electron", "web"))
    parser.add_argument("--cached-generator", action="store_true",
                        help="Use an already built debug generator in the pinned revision's cache")
    args = parser.parse_args()
    if args.host == "electron":
        build("electron", args.cached_generator)
        with tempfile.TemporaryDirectory(dir=ROOT / "target") as profile:
            subprocess.run([os.getenv("ELECTRON", "electron"), APP / "main.cjs", profile],
                           cwd=ROOT, check=True, timeout=90)
    else:
        build("wasm", args.cached_generator)
        subprocess.run(["node", APP / "browser.cjs"], cwd=ROOT, check=True, timeout=90)


if __name__ == "__main__":
    main()
