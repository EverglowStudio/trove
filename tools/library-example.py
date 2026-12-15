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
MANIFEST = ROOT / "crates/trove-ffi/Cargo.toml"
FEATURES = ("library-example", "owned-byte-bindings")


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
    package = target / "bindings" / f"library-{host}"
    common = ["--manifest-path", MANIFEST, "--no-format", "--crate", "trove_ffi",
              "--cargo-feature", ",".join(FEATURES)]
    if host == "harmony":
        har = package / "trove-sdk.har"
        subprocess.run([generator, "javascript", "build-ohos", *common, "--metadata-no-deps",
                        "--out-dir", package, "--dist-dir", package / "dist", "--target-dir", target,
                        "--arch", "aarch", "--compatible-sdk-version", "6.0.0(20)",
                        "--compatible-sdk-type", "HarmonyOS", "--har-out", har,
                        "--package-name", "trove-sdk", "--package-version", "0.1.0"],
                       cwd=ROOT, env=env, check=True)
        return package, "ohos"

    engine = "napi" if host == "electron" else "wasm"
    subprocess.run([generator, "artifacts", "build", *common, "--target", host,
                    "--managed-layout", "--package-dir", package,
                    f"--{engine}-target-dir", target / "binding-cache" / f"library-{host}"],
                   cwd=ROOT, env=env, check=True)
    return package, engine


def build(host: str, cached_generator: bool, device: str | None) -> None:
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
        generator = build_generator(origin, env, ohos=host == "harmony")
    mobile = Path(origin["uniffi"]["root"]) / "tools/mobile"
    if host == "android":
        subprocess.run([sys.executable, "-B", mobile / "build.py", host, "--device", device,
                        "--example", APP / "Example.kt", "--manifest-path", MANIFEST,
                        "--generator", generator, "--features", ",".join(FEATURES)],
                       cwd=ROOT, env=env, check=True)
        return

    package, engine = generate(host, generator, target, env)
    check_host(package, engine, offline, origin)
    if host == "harmony":
        subprocess.run([sys.executable, "-B", mobile / "run.py", host, "--device", device,
                        "--library", package / "trove-sdk.har", "--example", APP / "Example.ets"],
                       cwd=ROOT, env=env, check=True)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("host", choices=("electron", "web", "android", "harmony"))
    parser.add_argument("--device", help="Serial of a running Android emulator or local HarmonyOS emulator address")
    parser.add_argument("--cached-generator", action="store_true",
                        help="Use an already built debug generator in the pinned revision's cache")
    args = parser.parse_args()
    if (args.host in ("android", "harmony")) != bool(args.device):
        parser.error("--device is required for android and harmony only")
    build("wasm" if args.host == "web" else args.host, args.cached_generator, args.device)
    if args.host == "electron":
        with tempfile.TemporaryDirectory(dir=ROOT / "target") as profile:
            subprocess.run([os.getenv("ELECTRON", "electron"), APP / "main.cjs", profile],
                           cwd=ROOT, check=True, timeout=90)
    elif args.host == "web":
        subprocess.run(["node", APP / "browser.cjs"], cwd=ROOT, check=True, timeout=90)


if __name__ == "__main__":
    main()
