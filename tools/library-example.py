#!/usr/bin/env python3
"""Build the generated Trove Library example and run it in the selected host."""
import argparse
import os
import subprocess
import sys
import tempfile
from pathlib import Path

sys.dont_write_bytecode = True
import apple  # noqa: E402
from apple_sources import ROOT, build_generator, metadata, owned_target, sources, unique  # noqa: E402

APP = ROOT / "apps/library-example"
MANIFEST = ROOT / "crates/trove-ffi/Cargo.toml"
FEATURES = ("library-example", "owned-byte-bindings")
MOBILE_EXAMPLES = {"ios": "Example.swift", "android": "Example.kt", "harmony": "Example.ets"}


def check_host(package: Path, engine: str, offline: bool, origin: dict) -> None:
    flags = ["--features", ",".join(f"trove_ffi/{feature}" for feature in FEATURES)]
    if engine == "wasm":
        flags.extend(["--filter-platform", "wasm32-unknown-unknown"])
    elif engine == "ohos":
        flags.extend(["--filter-platform", "aarch64-unknown-linux-ohos"])
    graph = metadata(package / "native/hosts" / engine / "Cargo.toml", offline, *flags)
    if Path(unique(graph, "trove-ffi")["manifest_path"]).resolve() != MANIFEST:
        raise RuntimeError("Generated host used a different Trove SDK")
    for name in ("uniffi", "uniffi_core", "uniffi_macros", "weft-core", "weft-media"):
        if unique(graph, name)["source"] != origin["platform_source"]:
            raise RuntimeError(f"Generated host used a different {name}")
    for name, package_id in origin["runtime"].items():
        if unique(graph, name)["id"] != package_id:
            raise RuntimeError(f"Generated host used a different {name}")


def generate(host: str, generator: Path, target: Path, env: dict) -> tuple[Path, str]:
    engine = {"electron": "napi", "wasm": "wasm", "harmony": "ohos"}[host]
    # Keep the managed package separate from any unmarked build-ohos output.
    package = target / "bindings" / ("library-ohos" if host == "harmony" else f"library-{host}")
    command = [generator, "artifacts", "build", "--manifest-path", MANIFEST, "--no-format",
               "--crate", "trove_ffi", "--cargo-feature", ",".join(FEATURES), "--target", host,
               "--managed-layout", "--package-dir", package,
               f"--{engine}-target-dir", target / "binding-cache" / f"library-{host}"]
    if host == "harmony":
        command.extend(["--metadata-no-deps", "--ohos-arch", "aarch", "--ohos-package-name", "trove-sdk",
                        "--ohos-package-version", "0.1.0", "--ohos-compatible-sdk-type", "HarmonyOS",
                        "--ohos-compatible-sdk-version", "6.0.0(20)"])
    subprocess.run(command, cwd=ROOT, env=env, check=True)
    return package, engine


def build(host: str, cached_generator: bool, device: str | None) -> None:
    offline = os.getenv("CARGO_NET_OFFLINE") == "true"
    origin = sources(offline)
    target = owned_target(ROOT / "target")
    env = apple.native_environment() if host == "ios" else os.environ.copy()
    env.update(CARGO_TARGET_DIR=str(target), CARGO_PROFILE_DEV_DEBUG="0", CARGO_INCREMENTAL="0",
               WEFT_CARGO_CONSUMER_ROOT=str(ROOT), WEFT_CARGO_CONSUMER_TARGET=str(target))
    if host == "ios":
        targets = [apple.SLICES["ios", "simulator"]]
        apple.bindgen_environment(targets, env)
        native = apple.native_dependencies(origin, targets, env, offline, "prepare")
    if cached_generator:
        revision = origin["platform"]["revision"]
        generator = target / "binding-cache/generator" / revision / "debug/weft-bindgen"
    else:
        generator = build_generator(origin, env, ohos=host == "harmony")
    mobile = Path(origin["uniffi"]["root"]) / "tools/mobile"
    if host in ("ios", "android"):
        command = [mobile / "build.py", host, "--manifest-path", MANIFEST,
                   "--generator", generator, "--features", ",".join(FEATURES)]
    else:
        package, engine = generate(host, generator, target, env)
        check_host(package, engine, offline, origin)
        if host != "harmony":
            return
        command = [mobile / "run.py", host, "--library", package / "artifacts/harmony/trove-sdk.har"]
    subprocess.run([sys.executable, "-B", *command, "--device", device, "--example", APP / MOBILE_EXAMPLES[host]],
                   cwd=ROOT, env=env, check=True)
    if host == "ios" and apple.native_dependencies(origin, targets, env, offline) != native:
        raise RuntimeError("iOS native dependencies changed during the SDK example run")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("host", choices=("electron", "web", *MOBILE_EXAMPLES))
    parser.add_argument("--device", help="Booted iOS simulator UDID, Android serial or HarmonyOS loopback address")
    parser.add_argument("--cached-generator", action="store_true",
                        help="Use an already built debug generator in the pinned revision's cache")
    args = parser.parse_args()
    if (args.host in MOBILE_EXAMPLES) != bool(args.device):
        parser.error("--device is required for iOS, Android and HarmonyOS only")
    build("wasm" if args.host == "web" else args.host, args.cached_generator, args.device)
    if args.host == "electron":
        with tempfile.TemporaryDirectory(dir=ROOT / "target") as profile:
            subprocess.run([os.getenv("ELECTRON", "electron"), APP / "main.cjs", profile],
                           cwd=ROOT, check=True, timeout=90)
    elif args.host == "web":
        subprocess.run(["node", APP / "browser.cjs"], cwd=ROOT, check=True, timeout=90)


if __name__ == "__main__":
    main()
