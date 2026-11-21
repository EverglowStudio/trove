#!/usr/bin/env python3
"""Build trove-ffi Node N-API bindings from the resolved Weft source and run the Trove Node smoke."""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile

sys.dont_write_bytecode = True
from apple_sources import ROOT, sources  # noqa: E402


def run(argv: list[str], *, cwd: Path = ROOT, env: dict[str, str]) -> str:
    result = subprocess.run(argv, cwd=cwd, env=env, text=True, capture_output=True)
    if result.returncode != 0:
        sys.stderr.write(result.stdout)
        sys.stderr.write(result.stderr)
        raise RuntimeError(f"command failed ({result.returncode}): {' '.join(argv)}")
    return result.stdout


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--target-dir", type=Path, default=None, help="Cargo target directory")
    parser.add_argument("--offline", action="store_true", help="Use offline Cargo metadata and builds")
    parser.add_argument("--skip-build", action="store_true", help="Reuse already built bindings and daemon")
    args = parser.parse_args()

    origin = sources(args.offline)
    target = (
        args.target_dir.resolve()
        if args.target_dir
        else Path(os.environ.get("CARGO_TARGET_DIR") or (ROOT / "target")).resolve()
    )
    package_dir = target / "bindings/trove-node"
    napi_cache = target / "binding-cache/trove-node"
    jobs = (os.environ.get("CARGO_BUILD_JOBS") or "").strip() or str(os.cpu_count() or 4)
    env = {
        **os.environ,
        "CARGO_TARGET_DIR": str(target),
        "CARGO_BUILD_JOBS": jobs,
        "CARGO_INCREMENTAL": "0",
    }
    if args.offline:
        env["CARGO_NET_OFFLINE"] = "true"

    if not args.skip_build:
        run(["cargo", "build", "--locked", "--manifest-path", origin["generator_manifest"]], env=env)
        run(
            [
                str(target / "debug/weft-bindgen"),
                "artifacts",
                "build",
                "--manifest-path",
                str(ROOT / "crates/trove-ffi/Cargo.toml"),
                "--target",
                "node",
                "--cargo-feature",
                "native-file-bindings",
                "--managed-layout",
                "--package-dir",
                str(package_dir),
                "--no-format",
                "--crate",
                "trove_ffi",
                "--napi-target-dir",
                str(napi_cache),
            ],
            env=env,
        )
        run(["cargo", "build", "--locked", "-p", "trove-host", "--bin", "trove-daemon"], env=env)

    entry = package_dir / "src/index.node.js"
    daemon = target / "debug/trove-daemon"
    if not entry.is_file():
        raise RuntimeError(f"missing generated Node binding entry: {entry}")
    if not daemon.is_file():
        raise RuntimeError(f"missing trove-daemon binary: {daemon}")

    with tempfile.TemporaryDirectory(prefix="trove-node-smoke-") as tmp:
        data_root = Path(tmp) / "data"
        run([str(daemon), "--data-root", str(data_root), "init"], env=env)
        stdout = run(["node", str(ROOT / "tools/node-smoke.mjs"), str(data_root), str(entry)], env=env)
        payload = json.loads(stdout.strip())
        payload["platform_revision"] = origin["platform"]["revision"]
        print(json.dumps(payload, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (OSError, RuntimeError, json.JSONDecodeError) as error:
        print(f"error: {error}", file=sys.stderr)
        raise SystemExit(1)
