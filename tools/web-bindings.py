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
import apple_sources  # noqa: E402
from apple_sources import (  # noqa: E402
    APPLE_MEDIA_DTS_SYMBOLS, ROOT, binding_check_inputs, binding_sources, build_generator,
    check_smoke_exports, digest, metadata, output, owned_target,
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
    if ffi["manifest_path"] != str(ROOT / "crates/trove-ffi/Cargo.toml"):
        raise RuntimeError("生成宿主未链接本仓 trove-ffi")
    fork = Path(origin["uniffi"]["root"])
    for name in ("uniffi", "uniffi_core", "uniffi_macros", "uniffi_pipeline"):
        package = unique(graph, name)
        if (package["manifest_path"] != str(fork / name / "Cargo.toml")
                or package["source"] != origin["platform_source"]):
            raise RuntimeError(f"生成宿主 {name} 与实际 Weft runtime/宏/生成器不同源")
    for name, package_id in origin["runtime"].items():
        if unique(graph, name)["id"] != package_id:
            raise RuntimeError(f"Generated Web host uses a different {name}")
    media = unique(graph, "weft-media")
    if (media["manifest_path"] != str(Path(origin["platform"]["root"]) / "crates/weft-media/Cargo.toml")
            or media["source"] != origin["platform_source"]):
        raise RuntimeError("生成宿主未使用实际固定 Weft media 来源")


def check_plan(plan: dict, origin: dict, release: bool) -> None:
    expected = {"schema_version": 1, "target": "wasm", "rust_target": TARGET,
                "profile": "release" if release else "debug", "crate": "trove_ffi", "package_dir": str(PACKAGE),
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


def host_graph(package: Path, offline: bool) -> dict:
    # Match the generator's format-1 plan. Only the temporary host changes path.
    graph = metadata(package / HOST, offline, "--filter-platform", TARGET, *HOST_FEATURES)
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


def artifacts(origin: dict, offline: bool, plan: dict, release: bool, *, package=None, graph=None) -> dict:
    package = package or PACKAGE
    check_plan(plan, origin, release)
    files, links, dirs = apple_sources._bundle_inventory(package, require_single_link=True)
    if links:
        raise RuntimeError("Unexpected symlink in Web bindings")
    for relative in ("src/ffi/browser/index.js", "src/ffi/browser/index.d.ts",
                     "src/ffi/browser/platform.js", "src/ffi/browser/platform.d.ts",
                     "src/ffi/components/trove_ffi/index.d.ts", HOST):
        if not (package / relative).is_file():
            raise RuntimeError(f"缺少正式生成文件：{relative}")
    check_web_exports((package / "src/ffi/components/trove_ffi/index.d.ts").read_text())
    wasm = list((package / "artifacts/browser").rglob("*.wasm"))
    if len(wasm) != 1 or plan["artifact"] != str(wasm[0].relative_to(package)):
        raise RuntimeError("需要与计划一致的唯一实际 WASM 模块")
    with wasm[0].open("rb") as stream:
        if stream.read(8) != b"\0asm\x01\0\0\0":
            raise RuntimeError("WASM 制品头无效")
    if ((package / HOST).read_text() != plan["host_manifest"]
            or (package / HOST).with_name("Cargo.lock").read_text() != plan["host_lock"]
            or (graph or host_graph(package, offline)) != plan["host_metadata"]):
        raise RuntimeError("发布的 WASM 宿主清单、锁或依赖图与计划不匹配")
    return {"files": {name: row["sha256"] for name, row in files.items()},
            "dirs": dirs, "wasm": plan["artifact"]}


def portable_graph(graph: dict, origin: dict) -> str:
    """Compare the resolved graph across checkouts without losing edges, features or source IDs."""
    roots = [(ROOT, "<trove>"), (Path(origin["platform"]["root"]), "<weft>")]

    def local(value):
        for root, token in roots:
            for prefix in (str(root), "path+" + root.as_uri()):
                if value.startswith(prefix + "/"):
                    return token + value[len(prefix):]
        return value

    packages = [p | {"id": local(p["id"]), "manifest_path": local(p["manifest_path"])}
                for p in graph["packages"]]
    nodes = [n | {"id": local(n["id"]), "dependencies": sorted(map(local, n["dependencies"])),
                  "deps": [dep | {"pkg": local(dep["pkg"])} for dep in n["deps"]]}
             for n in graph["resolve"]["nodes"]]
    return apple_sources.shareable_cache_key({
        "packages": sorted(packages, key=lambda p: p["id"]),
        "resolve": graph["resolve"] | {"nodes": sorted(nodes, key=lambda n: n["id"])},
    })


def cache_artifacts(plan, generated, origin):
    # Never copy a producer's absolute paths into another checkout's local receipt.
    shared = {k: v for k, v in plan.items() if k not in ("manifest_path", "package_dir", "host_metadata")}
    return {"sha256": {"plan": shared, "graph": portable_graph(plan["host_metadata"], origin),
                       "artifacts": generated}, "libraries": []}


def cache_identity(origin, release):
    return apple_sources.shareable_cache_identity(
        origin, [TARGET], dict(os.environ, CARGO_INCREMENTAL="0"),
        profile="release" if release else "debug", cargo_features=("ui-smoke",) if SMOKE else ())


def cache_dirs():
    cache = Path(os.environ.get("XDG_CACHE_HOME") or Path.home() / ".cache")
    state = Path(os.environ.get("XDG_STATE_HOME") or Path.home() / ".local/state")
    return (Path(os.environ.get("TROVE_WEB_BINDINGS_CACHE_DIR") or cache / "trove/web-bindings"),
            Path(os.environ.get("TROVE_WEB_BINDINGS_PROVENANCE_DIR") or state / "trove/web-bindings-provenance"))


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
        check_plan(plan, origin, "--release" in argv)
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


def build(args: argparse.Namespace) -> None:
    RECEIPT.unlink(missing_ok=True)
    origin = binding_sources(__file__, args.offline)
    evidence_root = RECEIPT.parent
    task_output = os.environ.get("WEFT_TASK_OUTPUT")
    if task_output and apple_sources._task_assigned_build_root(ROOT) is not None:
        evidence_root = Path(task_output) / RECEIPT.parent.name
    evidence = evidence_root / f"bindings-{time.time_ns()}"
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
    identity = cache_identity(origin, args.release)
    key = apple_sources.shareable_cache_key(identity)
    cache, provenance = cache_dirs()

    def verify_copy(package, sealed):
        graph = host_graph(package, args.offline)
        plan = sealed["plan"] | {"manifest_path": str(manifest), "package_dir": str(PACKAGE), "host_metadata": graph}
        generated = artifacts(origin, args.offline, plan, args.release, package=package, graph=graph)
        return cache_artifacts(plan, generated, origin) | {"plan": plan, "generated": generated}

    # An existing output belongs to the managed generator. Never replace an unrelated directory.
    restored, status = None, "existing"
    if PACKAGE.resolve() != PACKAGE:
        raise RuntimeError("Redirected Web bindings output")
    if not PACKAGE.exists():
        restored, status = apple_sources.restore_bindings_cache(
            cache, key, [TARGET], PACKAGE, verify_copy, provenance_dir=provenance)
    write(evidence / "cache.json", {"cache_key": key, "status": status})
    if restored:
        plan, generated = restored["plan"], restored["generated"]
        print(f"Reused cached Web bindings ({key[:12]})", file=sys.stderr)
    else:
        generator = build_generator(origin, env)
        write(evidence / "generator.json", {"manifest": origin["generator_manifest"], "executable": str(generator)})
        command = [str(generator), "artifacts", "build", "--plan-json", *(["--release"] if args.release else []),
                   "--manifest-path", str(manifest), "--target", "wasm",
                   "--managed-layout", "--package-dir", str(PACKAGE), "--no-format", "--crate", "trove_ffi",
                   "--wasm-target-dir", str(target / "binding-cache/trove-wasm")]
        if SMOKE:
            command.extend(["--cargo-feature", "ui-smoke"])
            if not args.release:
                command.extend(["--library-path", str(smoke_library(manifest, target, env))])
        plan = run(command, evidence, env, origin)
        generated = artifacts(origin, args.offline, plan, args.release)
    if binding_sources(__file__, args.offline) != origin or cache_identity(origin, args.release) != identity:
        raise RuntimeError("生成期间来源发生变化；制品不能记为通过")
    if not restored:
        apple_sources.store_bindings_cache(cache, key, identity, [TARGET], PACKAGE,
                                          cache_artifacts(plan, generated, origin), digest(generator),
                                          provenance_dir=provenance)
    write(RECEIPT, {"schema": 2, "plan": plan, "sources": origin, "artifacts": generated,
                    "cache_key": key, "cache_hit": bool(restored),
                    "evidence": str(evidence), "build": "passed", "browser": "not run"})
    print(PACKAGE)


def check(offline: bool, release: bool = False) -> None:
    if RECEIPT.is_symlink() or PACKAGE.resolve() != PACKAGE or not RECEIPT.is_file():
        raise RuntimeError("缺少 bindings 来源凭据；先由主 agent 运行 build 子命令")
    receipt = json.loads(RECEIPT.read_text())
    origin = binding_sources(__file__, offline)
    if (receipt.get("schema") != 2 or receipt.get("build") != "passed"
            or binding_check_inputs(receipt.get("sources")) != binding_check_inputs(origin)
            or receipt["artifacts"] != artifacts(origin, offline, receipt["plan"], release)
            or receipt["cache_key"] != apple_sources.shareable_cache_key(cache_identity(origin, release))):
        raise RuntimeError("实际源码或生成制品已变化；请重新生成 bindings")
    fingerprint = hashlib.sha256(RECEIPT.read_bytes()).hexdigest()
    print(f"Trove WASM 来源与制品一致，receipt sha256={fingerprint}")


def main() -> None:
    parser = argparse.ArgumentParser(description="Trove Web 正式 WASM 来源与生成（不安装依赖）")
    parser.add_argument("--offline", action="store_true", help="只使用已有 Cargo 缓存")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("sources", help="解析实际 Cargo 平台与生成器来源")
    verify = commands.add_parser("check", help="只读核验来源及生成制品 hash")
    command = commands.add_parser("build", help="生成真实 WASM/JS")
    for action in (verify, command):
        action.add_argument("--release", action="store_true", help="使用 Release 档，默认 Debug")
    command.add_argument("--target-dir", type=Path, help="本 checkout 的 Cargo 缓存目录，默认使用 Cargo 配置")
    args = parser.parse_args()
    if args.command == "sources":
        print(json.dumps(binding_sources(__file__, args.offline), ensure_ascii=False, indent=2))
    elif args.command == "check":
        check(args.offline, args.release)
    else:
        build(args)


if __name__ == "__main__":
    try:
        main()
    except (OSError, RuntimeError, ValueError, KeyError) as error:
        print(f"失败：{error}", file=sys.stderr)
        raise SystemExit(1)
