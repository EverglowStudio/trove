#!/usr/bin/env python3
"""Check package identities in each independent provider's locked Cargo graph."""
from __future__ import annotations

import argparse
import json
from pathlib import Path
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]

# These libraries exchange SDK/Connect types inside one process. Independent
# executables may use different pins. Pure helpers such as independent-helper do not
# exchange these types and are intentionally outside this source group.
SHARED_TYPES = (
    "weft-plugin-sdk",
    "weft-plugin-host",
    "weft-route-client",
    "connectrpc",
    "connectrpc-build",
    "connectrpc-codegen",
)
LOCAL_TYPES = (
    "trove-integration-protocol",
    "trove-integration-sdk",
    "trove-browser-contract",
    "trove-plugin-browser",
)


def metadata(manifest: Path, offline: bool) -> dict:
    command = [
        "cargo", "metadata", "--manifest-path", str(manifest),
        "--format-version", "1", "--locked", "--all-features",
    ]
    if offline:
        command.append("--offline")
    result = subprocess.run(command, cwd=ROOT, text=True, capture_output=True)
    if result.returncode:
        raise RuntimeError(f"locked metadata 失败：{result.stderr.strip()}")
    return json.loads(result.stdout)


def check_metadata(data: dict) -> str:
    # --no-deps omits the resolved graph and cannot establish type identity.
    resolve = data.get("resolve")
    if not resolve or not resolve.get("nodes"):
        raise RuntimeError("缺少完整 Cargo resolve 图；不能使用 --no-deps")
    resolved = {node["id"] for node in resolve["nodes"]}
    packages: dict[str, list[dict]] = {}
    for package in data["packages"]:
        if package["id"] in resolved:
            packages.setdefault(package["name"], []).append(package)

    for name in (*SHARED_TYPES, *LOCAL_TYPES):
        matches = packages.get(name, [])
        if len(matches) > 1:
            identities = "; ".join(package["id"] for package in matches)
            raise RuntimeError(f"{name} 存在多个 package identity：{identities}")
    sdk = packages.get("weft-plugin-sdk", [])
    if not sdk:
        raise RuntimeError("缺少 weft-plugin-sdk")
    source = sdk[0]["source"]
    if not source:
        raise RuntimeError("weft-plugin-sdk 缺少可核对的外部来源")
    # Cargo IDs and sources are opaque: compare the actual resolved values,
    # rather than extracting revisions from their current string format.
    for name in SHARED_TYPES:
        for package in packages.get(name, []):
            if package["source"] != source:
                raise RuntimeError(
                    f"{name} 与 weft-plugin-sdk 来源不同："
                    f"{package['source']} != {source}"
                )
    return source


def main(argv: list[str] | None = None) -> int:
    manifests = {path.parent.name: path for path in sorted(ROOT.glob("plugins/*/Cargo.toml"))}
    parser = argparse.ArgumentParser(
        description="用完整 locked metadata 核对独立插件的 SDK/Host/Connect 同源关系；不编译。",
    )
    parser.add_argument("--plugins", nargs="+", choices=sorted(manifests), help="仅核对指定插件；默认全部")
    parser.add_argument("--offline", action="store_true", help="禁止 Cargo 联网；缺少本地依赖时失败")
    args = parser.parse_args(argv)
    failed = False
    for name in dict.fromkeys(args.plugins or manifests):
        try:
            check_metadata(metadata(manifests[name], args.offline))
        except (RuntimeError, OSError, ValueError, KeyError) as error:
            print(f"失败：{name}: {error}", file=sys.stderr)
            failed = True
        else:
            print(f"通过：{name} locked metadata，进程内共享类型来源唯一")
    return int(failed)


if __name__ == "__main__":
    raise SystemExit(main())
