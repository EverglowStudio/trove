#!/usr/bin/env python3
"""Generate Trove's real browser bindings from its resolved Weft toolchain."""
from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import time

sys.dont_write_bytecode = True
from apple_sources import ROOT, build_generator, hashes, metadata, owned_target, sources  # noqa: E402

PACKAGE = ROOT / "target/bindings/wasm"
RECEIPT = ROOT / ".artifacts/web/bindings.json"


def write(path: Path, value: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, indent=2, ensure_ascii=False) + "\n")


def unique(graph: dict, name: str) -> dict:
    matches = [package for package in graph["packages"] if package["name"] == name]
    if len(matches) != 1:
        raise RuntimeError(f"生成宿主必须包含唯一 {name}，实际为 {len(matches)}")
    return matches[0]


def artifacts(origin: dict, offline: bool) -> dict:
    for relative in ("src/ffi/browser/index.js", "src/ffi/browser/index.d.ts",
                     "src/ffi/components/trove_ffi/index.d.ts", "native/hosts/wasm/Cargo.toml"):
        if not (PACKAGE / relative).is_file():
            raise RuntimeError(f"缺少正式生成文件：{relative}")
    wasm = list((PACKAGE / "artifacts/browser").rglob("*.wasm"))
    if len(wasm) != 1:
        raise RuntimeError("需要唯一实际 WASM 模块，不能使用占位制品")
    with wasm[0].open("rb") as stream:
        if stream.read(8) != b"\0asm\x01\0\0\0":
            raise RuntimeError("WASM 制品头无效")
    graph = metadata(PACKAGE / "native/hosts/wasm/Cargo.toml", offline)
    ffi = unique(graph, "trove-ffi")
    if Path(ffi["manifest_path"]).resolve() != ROOT / "crates/trove-ffi/Cargo.toml":
        raise RuntimeError("生成宿主未链接本仓 trove-ffi")
    fork = Path(origin["uniffi"]["root"])
    for name in ("uniffi", "uniffi_core", "uniffi_macros", "uniffi_pipeline"):
        package = unique(graph, name)
        if (Path(package["manifest_path"]).resolve() != fork / name / "Cargo.toml"
                or package["source"] != origin["platform_source"]):
            raise RuntimeError(f"生成宿主 {name} 与实际 Weft runtime/宏/生成器不同源")
    media = unique(graph, "weft-media")
    if (Path(media["manifest_path"]).resolve() != Path(origin["platform"]["root"]) / "crates/weft-media/Cargo.toml"
            or media["source"] != origin["platform_source"]):
        raise RuntimeError("生成宿主未使用实际固定 Weft media 来源")
    return {"files": {f"{directory}/{name}": value
                      for directory in ("src", "native", "artifacts")
                      for name, value in hashes(PACKAGE / directory).items()},
            "wasm": str(wasm[0].relative_to(PACKAGE)),
            "host_packages": sorted(({"name": p["name"], "source": p["source"], "version": p["version"]}
                                     for p in graph["packages"]), key=lambda p: (p["name"], p["version"]))}


def run(argv: list[str], evidence: Path, name: str, env: dict[str, str]) -> None:
    print(f"执行 {name}；日志：{evidence / (name + '.log')}", file=sys.stderr, flush=True)
    with (evidence / f"{name}.log").open("w") as log:
        result = subprocess.run(argv, cwd=ROOT, env=env, stdout=log, stderr=subprocess.STDOUT)
    write(evidence / f"{name}.json", {"argv": argv, "exit_code": result.returncode})
    if result.returncode:
        raise RuntimeError(f"{name} 失败，查看 {evidence / (name + '.log')}")


def build(args: argparse.Namespace) -> None:
    RECEIPT.unlink(missing_ok=True)
    origin = sources(args.offline)
    evidence = ROOT / ".artifacts/web" / f"bindings-{time.time_ns()}"
    evidence.mkdir(parents=True)
    write(evidence / "sources.json", origin)
    target = owned_target(args.target_dir or origin["cargo_target_directory"])
    env = {**os.environ, "CARGO_TARGET_DIR": str(target), "CARGO_BUILD_JOBS": "2", "CARGO_INCREMENTAL": "0"}
    env.update(WEFT_CARGO_CONSUMER_ROOT=str(ROOT), WEFT_CARGO_CONSUMER_TARGET=str(target))
    if args.offline:
        env["CARGO_NET_OFFLINE"] = "true"
    generator = build_generator(origin, env)
    write(evidence / "generator.json", {"manifest": origin["generator_manifest"], "executable": str(generator)})
    run([str(generator), "artifacts", "build", "--release",
         "--manifest-path", str(ROOT / "crates/trove-ffi/Cargo.toml"), "--target", "wasm",
         "--managed-layout", "--package-dir", str(PACKAGE), "--no-format", "--crate", "trove_ffi",
         "--wasm-target-dir", str(target / "binding-cache/trove-wasm")], evidence, "bindings", env)
    generated = artifacts(origin, args.offline)
    if sources(args.offline) != origin:
        raise RuntimeError("生成期间来源发生变化；制品不能记为通过")
    write(RECEIPT, {"schema": 1, "sources": origin, "artifacts": generated,
                    "evidence": str(evidence), "build": "passed", "browser": "not run"})
    print(PACKAGE)


def check(offline: bool) -> None:
    if not RECEIPT.is_file():
        raise RuntimeError("缺少 bindings 来源凭据；先由主 agent 运行 build 子命令")
    receipt = json.loads(RECEIPT.read_text())
    origin = sources(offline)
    if (receipt.get("schema") != 1 or receipt["sources"] != origin
            or receipt["artifacts"] != artifacts(origin, offline)):
        raise RuntimeError("实际源码或生成制品已变化；请重新生成 bindings")
    fingerprint = hashlib.sha256(RECEIPT.read_bytes()).hexdigest()
    print(f"Trove WASM 来源与制品一致，receipt sha256={fingerprint}")


def main() -> None:
    parser = argparse.ArgumentParser(description="Trove Web 正式 WASM 来源与生成（不安装依赖）")
    parser.add_argument("--offline", action="store_true", help="只使用已有 Cargo 缓存")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("sources", help="解析实际 Cargo 平台与生成器来源")
    commands.add_parser("check", help="只读核验来源及生成制品 hash")
    command = commands.add_parser("build", help="生成真实 WASM/JS")
    command.add_argument("--target-dir", type=Path, help="本 checkout 的 Cargo 缓存目录，默认使用 Cargo 配置")
    args = parser.parse_args()
    if args.command == "sources":
        print(json.dumps(sources(args.offline), ensure_ascii=False, indent=2))
    elif args.command == "check":
        check(args.offline)
    else:
        build(args)


if __name__ == "__main__":
    try:
        main()
    except (OSError, RuntimeError, ValueError, KeyError) as error:
        print(f"失败：{error}", file=sys.stderr)
        raise SystemExit(1)
