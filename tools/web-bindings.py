#!/usr/bin/env python3
"""Generate Trove's real browser bindings from its resolved Weft toolchain."""
from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import time

sys.dont_write_bytecode = True
from apple_sources import (  # noqa: E402
    APPLE_MEDIA_DTS_SYMBOLS, ROOT, build_generator, check_smoke_exports, digest, hashes, metadata, output,
    owned_target, sources,
)

SMOKE = os.environ.get("TROVE_UI_SMOKE") == "1"
PACKAGE = ROOT / "target/bindings" / ("ui-smoke-wasm" if SMOKE else "wasm")
RECEIPT = ROOT / ".artifacts" / ("ui-smoke-wasm" if SMOKE else "web") / "bindings.json"
HOST_FEATURES = ["--features", "trove_ffi/ui-smoke"] if SMOKE else []
HOST = Path("native/hosts/wasm/Cargo.toml")
TARGET = "wasm32-unknown-unknown"


def write(path: Path, value: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, indent=2, ensure_ascii=False) + "\n")


def unique(graph: dict, name: str) -> dict:
    matches = [package for package in graph["packages"] if package["name"] == name]
    if len(matches) != 1:
        raise RuntimeError(f"生成宿主必须包含唯一 {name}，实际为 {len(matches)}")
    return matches[0]


def validate_host(origin: dict, graph: dict) -> None:
    ffi = unique(graph, "trove-ffi")
    if Path(ffi["manifest_path"]).resolve() != ROOT / "crates/trove-ffi/Cargo.toml":
        raise RuntimeError("生成宿主未链接本仓 trove-ffi")
    fork = Path(origin["uniffi"]["root"])
    for name in ("uniffi", "uniffi_core", "uniffi_macros", "uniffi_pipeline"):
        package = unique(graph, name)
        if (Path(package["manifest_path"]).resolve() != fork / name / "Cargo.toml"
                or package["source"] != origin["platform_source"]):
            raise RuntimeError(f"生成宿主 {name} 与实际 Weft runtime/宏/生成器不同源")
    for name, package_id in origin["runtime"].items():
        if unique(graph, name)["id"] != package_id:
            raise RuntimeError(f"Generated Web host uses a different {name}")
    media = unique(graph, "weft-media")
    if (Path(media["manifest_path"]).resolve() != Path(origin["platform"]["root"]) / "crates/weft-media/Cargo.toml"
            or media["source"] != origin["platform_source"]):
        raise RuntimeError("生成宿主未使用实际固定 Weft media 来源")


def check_plan(plan: dict, origin: dict) -> None:
    expected = {"schema_version": 1, "target": "wasm", "rust_target": TARGET,
                "profile": "release", "crate": "trove_ffi", "package_dir": str(PACKAGE),
                "manifest_path": str(ROOT / "crates/trove-ffi/Cargo.toml"), "config": None,
                "metadata_no_deps": False, "javascript_support_dir": None, "wasm_platform_exports": [],
                "host_manifest_path": str(HOST), "cargo_features": ["ui-smoke"] if SMOKE else [], "host_feature_args": HOST_FEATURES,
                "wasm_bindgen_target": "web"}
    for field, value in expected.items():
        if field not in plan or plan[field] != value:
            raise RuntimeError(f"WASM 生成计划不匹配：{field}")
    if not (ROOT / "crates/trove-ffi/uniffi.toml").is_file():
        raise RuntimeError("缺少 trove-ffi 生命周期配置")
    validate_host(origin, plan["host_metadata"])


def host_graph(offline: bool) -> dict:
    # Match the generator's format-1 plan. Only the temporary host changes path.
    graph = metadata(PACKAGE / HOST, offline, "--filter-platform", TARGET, *HOST_FEATURES)
    root = graph["resolve"]["root"]
    packages = [{key: p[key] for key in ("id", "name", "version", "manifest_path", "source")}
                for p in graph["packages"]]
    nodes = graph["resolve"]["nodes"]
    for package in packages:
        if package["id"] == root:
            package.update(id="<generated-host>", manifest_path=str(HOST))
    for node in nodes:
        if node["id"] == root:
            node["id"] = "<generated-host>"
        for dep in node["deps"]:
            kinds = {json.dumps(kind, sort_keys=True): kind for kind in dep["dep_kinds"]}
            dep["dep_kinds"] = [kinds[key] for key in sorted(kinds)]
    return {"packages": sorted(packages, key=lambda p: p["id"]),
            "resolve": {"root": "<generated-host>", "nodes": sorted(nodes, key=lambda n: n["id"])}}


def check_web_exports(source: str) -> None:
    check_smoke_exports(source, SMOKE)
    for symbol in ("TroveLibrary", "TroveUiApp"):
        if not re.search(rf"\b{symbol}\b", source):
            raise RuntimeError(f"Missing browser binding: {symbol}")
    for symbol in APPLE_MEDIA_DTS_SYMBOLS:
        if symbol in source:
            raise RuntimeError(f"Unexpected native media export in browser bindings: {symbol}")


def artifacts(origin: dict, offline: bool, plan: dict) -> dict:
    check_plan(plan, origin)
    for relative in ("src/ffi/browser/index.js", "src/ffi/browser/index.d.ts",
                     "src/ffi/browser/platform.js", "src/ffi/browser/platform.d.ts",
                     "src/ffi/components/trove_ffi/index.d.ts", HOST):
        if not (PACKAGE / relative).is_file():
            raise RuntimeError(f"缺少正式生成文件：{relative}")
    check_web_exports((PACKAGE / "src/ffi/components/trove_ffi/index.d.ts").read_text())
    wasm = list((PACKAGE / "artifacts/browser").rglob("*.wasm"))
    if wasm != [PACKAGE / plan["artifact"]]:
        raise RuntimeError("需要与计划一致的唯一实际 WASM 模块")
    with wasm[0].open("rb") as stream:
        if stream.read(8) != b"\0asm\x01\0\0\0":
            raise RuntimeError("WASM 制品头无效")
    if ((PACKAGE / HOST).read_text() != plan["host_manifest"]
            or (PACKAGE / HOST).with_name("Cargo.lock").read_text() != plan["host_lock"]
            or host_graph(offline) != plan["host_metadata"]):
        raise RuntimeError("发布的 WASM 宿主清单、锁或依赖图与计划不匹配")
    return {"files": {f"{directory}/{name}": value
                      for directory in ("src", "native", "artifacts")
                      for name, value in hashes(PACKAGE / directory).items()},
            "wasm": plan["artifact"]}


def run(argv: list[str], evidence: Path, env: dict[str, str], origin: dict) -> dict:
    log_path = evidence / "bindings.log"
    print(f"执行 bindings；日志：{log_path}", file=sys.stderr, flush=True)
    with log_path.open("w") as log, subprocess.Popen(
            argv, cwd=ROOT, env=env, text=True, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=log,
    ) as process:
        line = process.stdout.readline()
        if not line:
            raise RuntimeError(f"生成器未返回 WASM 计划，查看 {log_path}")
        plan = json.loads(line)
        check_plan(plan, origin)
        stdout, _ = process.communicate("build\n")
        log.write(stdout)
    write(evidence / "bindings.json", {"argv": argv, "exit_code": process.returncode})
    if process.returncode:
        raise RuntimeError(f"bindings 失败，查看 {log_path}")
    return plan


def smoke_library(manifest: Path, target: Path, env: dict[str, str]) -> Path:
    directory = target / "binding-cache/ui-smoke"
    debug = directory / "debug"
    if owned_target(debug) != debug:
        raise RuntimeError("UI smoke Debug 目录越界")
    # Match the scenario CLI’s dev dependencies or Cargo rebuilds the native graph.
    command = ["cargo", "build", "--locked", "--manifest-path", str(manifest), "--lib",
               "--example", "ui_smoke", "--features", "ui-smoke", "--message-format=json-render-diagnostics"]
    cargo_env = dict(env, CARGO_TARGET_DIR=str(directory), CARGO_BUILD_BUILD_DIR=str(directory))
    messages = output(command, cwd=ROOT, env=cargo_env)
    matches = [m for line in messages.splitlines()
               if (m := json.loads(line))["reason"] == "compiler-artifact"
               and m["target"]["name"] == "trove_ffi"]
    if (len(matches) != 1 or Path(matches[0]["manifest_path"]).resolve() != manifest
            or matches[0]["features"] != ["ui-smoke"] or "cdylib" not in matches[0]["target"]["crate_types"]):
        raise RuntimeError("Cargo 未返回唯一的本仓 trove_ffi ui-smoke 制品")
    libraries = [p for name in matches[0]["filenames"] if (p := Path(name)).suffix in (".dylib", ".so", ".dll")]
    if len(libraries) != 1 or libraries[0].resolve().parent != debug or not libraries[0].is_file():
        raise RuntimeError("Cargo 未返回唯一的 UI smoke Debug 动态库")
    return libraries[0]


def web_sources(offline: bool) -> dict:
    origin = sources(offline)
    for name in ("tools/web-bindings.py", "tools/apple_sources.py"):
        path = ROOT / name
        if path.is_symlink() or not path.is_file():
            raise RuntimeError(f"缺少正式生成脚本或使用了符号链接：{name}")
        origin["trove_inputs"][name] = digest(path)
    return origin


def check_inputs(origin: dict) -> dict:
    # Keep the build commit in evidence, but compare the actual inputs across UI commits.
    trove = origin["trove"].copy()
    revision = trove.pop("revision", None)
    if not isinstance(revision, str) or not re.fullmatch(r"[0-9a-f]{40}", revision):
        raise RuntimeError("Trove revision 必须是完整的 Git SHA")
    return origin | {"trove": trove}


def build(args: argparse.Namespace) -> None:
    RECEIPT.unlink(missing_ok=True)
    origin = web_sources(args.offline)
    evidence = RECEIPT.parent / f"bindings-{time.time_ns()}"
    evidence.mkdir(parents=True)
    write(evidence / "sources.json", origin)
    target = owned_target(args.target_dir or origin["cargo_target_directory"])
    # UniFFI resolves every feature before inspecting the browser host.
    manifest = ROOT / "crates/trove-ffi/Cargo.toml"
    metadata(manifest, args.offline, "--all-features")
    env = {**os.environ, "CARGO_TARGET_DIR": str(target), "CARGO_BUILD_JOBS": os.environ.get("CARGO_BUILD_JOBS", "2"), "CARGO_INCREMENTAL": "0"}
    env.update(WEFT_CARGO_CONSUMER_ROOT=str(ROOT), WEFT_CARGO_CONSUMER_TARGET=str(PACKAGE.parent))
    if args.offline:
        env["CARGO_NET_OFFLINE"] = "true"
    generator = build_generator(origin, env)
    write(evidence / "generator.json", {"manifest": origin["generator_manifest"], "executable": str(generator)})
    command = [str(generator), "artifacts", "build", "--plan-json", "--release",
               "--manifest-path", str(manifest), "--target", "wasm",
               "--managed-layout", "--package-dir", str(PACKAGE), "--no-format", "--crate", "trove_ffi",
               "--wasm-target-dir", str(target / "binding-cache/trove-wasm")]
    if SMOKE:
        library = smoke_library(manifest, target, env)
        command.extend(["--cargo-feature", "ui-smoke", "--library-path", str(library)])
    plan = run(command, evidence, env, origin)
    generated = artifacts(origin, args.offline, plan)
    if web_sources(args.offline) != origin:
        raise RuntimeError("生成期间来源发生变化；制品不能记为通过")
    write(RECEIPT, {"schema": 2, "plan": plan, "sources": origin, "artifacts": generated,
                    "evidence": str(evidence), "build": "passed", "browser": "not run"})
    print(PACKAGE)


def check(offline: bool) -> None:
    if not RECEIPT.is_file():
        raise RuntimeError("缺少 bindings 来源凭据；先由主 agent 运行 build 子命令")
    receipt = json.loads(RECEIPT.read_text())
    origin = web_sources(offline)
    if (receipt.get("schema") != 2 or receipt.get("build") != "passed"
            or check_inputs(receipt["sources"]) != check_inputs(origin)
            or receipt["artifacts"] != artifacts(origin, offline, receipt["plan"])):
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
        print(json.dumps(web_sources(args.offline), ensure_ascii=False, indent=2))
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
