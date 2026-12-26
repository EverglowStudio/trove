#!/usr/bin/env python3
"""Build Trove Apple artifacts using the generator resolved from its Cargo platform source."""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import plistlib
import re
import shlex
import shutil
import subprocess
import sys
import tempfile
import time

from apple_sources import (
    ROOT,
    TARGET_SDKS,
    atomic_replace_dir,
    build_generator,
    checkout_bindings_lock,
    check_smoke_exports,
    default_apple_cache_dir,
    default_apple_provenance_dir,
    digest,
    hashes,
    output,
    owned_target,
    restore_apple_bindings_cache,
    shareable_cache_identity,
    shareable_cache_key,
    sources,
    store_apple_bindings_cache,
)

APP = ROOT / "apps/apple"
SMOKE = os.environ.get("TROVE_UI_SMOKE") == "1"
OUT = ROOT / (".artifacts/ui-smoke-apple" if SMOKE else ".artifacts/apple")
PACKAGE = OUT / "bindings/artifacts/apple"
REPORT = OUT / "bindings.json"
TARGETS = ("aarch64-apple-ios-sim", "aarch64-apple-ios-macabi")
TV_TARGETS = ("aarch64-apple-tvos", "aarch64-apple-tvos-sim")
SLICES = {
    ("ios", "simulator"): TARGETS[0],
    ("ios", "maccatalyst"): TARGETS[1],
    ("ios", "device"): "aarch64-apple-ios",
    ("tvos", "device"): TV_TARGETS[0],
    ("tvos", "simulator"): TV_TARGETS[1],
}
PLATFORMS = {
    TARGETS[0]: "IOSSIMULATOR",
    TARGETS[1]: "MACCATALYST",
    "aarch64-apple-ios": "IOS",
    TV_TARGETS[0]: "TVOS",
    TV_TARGETS[1]: "TVOSSIMULATOR",
}
DESTINATIONS = {
    "simulator": (TARGETS[0], "iOS Simulator"),
    "catalyst": (TARGETS[1], "macOS,variant=Mac Catalyst"),
    "tvos": (TV_TARGETS[0], "tvOS"),
    "tvos-simulator": (TV_TARGETS[1], "tvOS Simulator"),
}


def binding_targets(args) -> list[str]:
    if SMOKE:
        if args.device_slice or getattr(args, "tvos", False):
            raise ValueError("UI smoke bindings support only Mac Catalyst")
        return [TARGETS[1]]
    targets = list(TARGETS)
    if args.device_slice:
        targets.append("aarch64-apple-ios")
    if getattr(args, "tvos", False):
        targets.extend(TV_TARGETS)
    return targets


def bindgen_environment(targets: list[str], env: dict) -> None:
    # A single artifacts invocation runs Cargo for multiple SDKs. Keep clang
    # flags target-specific so host tools never inherit a mobile sysroot.
    clang = Path(output(["xcrun", "--find", "clang"], env=env))
    env["LIBCLANG_PATH"] = str(clang.parent.parent / "lib")
    for target in targets:
        sdk = TARGET_SDKS[target]
        xcrun = ["xcrun", "--sdk", sdk]
        sysroot = output([*xcrun, "--show-sdk-path"], env=env)
        resource = output([*xcrun, "clang", "-print-resource-dir"], env=env)
        env[f"BINDGEN_EXTRA_CLANG_ARGS_{target}"] = shlex.join(
            ["-isysroot", sysroot, "-resource-dir", resource]
        )


def write(path: Path, data: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, indent=2, ensure_ascii=False) + "\n")


def write_atomic(path: Path, data: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=f".{path.name}.", dir=path.parent)
    tmp_path = Path(tmp_name)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            handle.write(json.dumps(data, indent=2, ensure_ascii=False) + "\n")
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp_path, path)
    except Exception:
        tmp_path.unlink(missing_ok=True)
        raise


def rust_inputs(facts: dict) -> dict:
    # The product checkout is audit context, not a Rust input: it also contains
    # Swift, documentation and generated Tuist files. Exact Rust files are
    # already covered by trove_inputs. Preserve all dependency source guards.
    return {key: value for key, value in facts.items() if key != "trove"}


def changes(before: dict, after: dict, prefix: str = "") -> list[str]:
    changed = []
    for key in sorted(before.keys() | after.keys()):
        path = f"{prefix}/{key}" if prefix else key
        if key not in before or key not in after:
            changed.append(path)
        elif isinstance(before[key], dict) and isinstance(after[key], dict):
            changed.extend(changes(before[key], after[key], path))
        elif before[key] != after[key]:
            changed.append(path)
    return changed


def require_unchanged(before: dict, after: dict, evidence: Path) -> None:
    changed = changes(before, after)
    write(evidence / "inputs-after.json", after)
    write(evidence / "input-changes.json", {"changed": changed})
    if changed:
        raise RuntimeError("执行期间输入变化；不能记录本次通过：" + ", ".join(changed))


def orchestration_inputs() -> dict:
    return {name: digest(ROOT / "tools" / name) for name in ("apple.py", "apple_sources.py")}


def native_dependencies(facts: dict, action: str = "verify", bundle: Path | None = None) -> dict:
    shared = Path(facts["platform"]["root"]) / "apple/WeftMedia"
    tool = shared / "tools/dependencies.py"
    if not tool.is_file():
        raise RuntimeError("实际 Cargo Weft 来源缺少固定 MPV 依赖入口；请先发布并固定 libmpv 依赖来源")
    command = [sys.executable, "-B", str(tool), action]
    if bundle is not None:
        command += ["--bundle", str(bundle.absolute())]
    return json.loads(output(command))


def apple_inputs(facts: dict, artifacts: dict) -> dict:
    shared = Path(facts["platform"]["root"]) / "apple/WeftMedia"
    if not (shared / "Package.swift").is_file():
        raise RuntimeError("实际 Cargo Weft 来源缺少 apple/WeftMedia；请先发布并固定 Apple media 组件来源")
    return {"rust": rust_inputs(facts), "package": artifacts["sha256"],
            "platform_apple": {"root": str(shared), "manifest": digest(shared / "Package.swift"),
                               "sources": hashes(shared / "Sources"),
                               "native_dependencies": native_dependencies(facts)},
            "consumer": hashes(APP / "Sources"),
            "consumer_tests": hashes(APP / "Tests"),
            "manifests": {name: digest(APP / name) for name in ("Project.swift", "Tuist.swift")},
            "orchestration": orchestration_inputs()}


def run(argv: list, evidence: Path, name: str, *, env: dict, cwd: Path = ROOT) -> str:
    command = list(map(str, argv))
    print(f"执行 {name}；日志：{evidence / (name + '.log')}", file=sys.stderr, flush=True)
    with (evidence / (name + ".log")).open("w") as log:
        result = subprocess.run(command, cwd=cwd, env=env, text=True, stdout=log, stderr=subprocess.STDOUT)
    write(evidence / (name + ".json"), {"argv": command, "cwd": str(cwd), "exit_code": result.returncode})
    if result.returncode:
        raise RuntimeError(f"{name} 失败：{evidence / (name + '.log')}")
    return (evidence / (name + ".log")).read_text()


def check_binary(binary: Path, target: str) -> None:
    if not binary.is_file():
        raise RuntimeError(f"缺少原生制品：{binary}")
    actual = output(["xcrun", "vtool", "-show-build", str(binary)])
    if not re.search(r"\bplatform\s+" + PLATFORMS[target] + r"\b", actual):
        raise RuntimeError(f"制品平台错误（需要 {target}）：{binary}\n{actual}")


def check_package(package: Path, targets: list[str] | None = None) -> dict:
    manifest = package / "Package.swift"
    text = manifest.read_text() if manifest.is_file() else ""
    if "TroveFfiApple" not in text:
        raise RuntimeError("需要 trove-ffi 真实生成的 TroveFfiApple Swift package")
    if ".macCatalyst(" not in text:
        raise RuntimeError("生成的 Swift package 缺少 macCatalyst 平台声明")
    check_smoke_exports("\n".join(file.read_text() for file in package.rglob("*.swift")), SMOKE)
    frameworks = list(package.glob("*.xcframework"))
    if len(frameworks) != 1:
        raise RuntimeError("Swift package 必须包含唯一 XCFramework")
    with (frameworks[0] / "Info.plist").open("rb") as stream:
        libraries = plistlib.load(stream)["AvailableLibraries"]
    found = set()
    for library in libraries:
        variant = library.get("SupportedPlatformVariant", "device")
        target = SLICES.get((library["SupportedPlatform"], variant))
        if target is None or target in found:
            raise RuntimeError(f"未知或重复的 Apple slice：{library['LibraryIdentifier']}")
        if "arm64" not in library["SupportedArchitectures"]:
            raise RuntimeError(f"{target} slice 缺少 arm64")
        framework = frameworks[0] / library["LibraryIdentifier"] / library["LibraryPath"]
        check_binary(framework / framework.stem, target)
        found.add(target)
    if SMOKE and found != {TARGETS[1]}:
        raise RuntimeError("UI smoke bindings require only the Catalyst slice")
    if not SMOKE and not found.issuperset(TARGETS):
        raise RuntimeError("需要真实 simulator 与 macabi 两种 slice")
    if found.intersection(TV_TARGETS) and (not found.issuperset(TV_TARGETS) or ".tvOS(" not in text):
        raise RuntimeError("需要 tvOS 平台声明、真机及模拟器 slice")
    if targets is not None and found != set(targets):
        raise RuntimeError(f"生成包与请求的目标不一致：{sorted(found ^ set(targets))}")
    return {"libraries": libraries, "sha256": hashes(package)}


def bindings(args, evidence: Path, env: dict) -> None:
    with checkout_bindings_lock(OUT, exclusive=True):
        stage_root = Path(tempfile.mkdtemp(prefix=".stage-bindings-", dir=OUT))
        staged_bindings = stage_root / "bindings"
        staged_package = staged_bindings / "artifacts/apple"
        try:
            before = sources(args.offline)
            write(evidence / "sources.json", before)
            inputs = {"rust": rust_inputs(before), "orchestration": orchestration_inputs()}
            write(evidence / "inputs-before.json", inputs)
            target = str(owned_target(before["cargo_target_directory"]))
            env.update(CARGO_TARGET_DIR=target, WEFT_CARGO_CONSUMER_ROOT=str(ROOT), WEFT_CARGO_CONSUMER_TARGET=target)
            targets = binding_targets(args)
            features = ("native-file-bindings", "ui-smoke") if SMOKE else ("native-file-bindings",)
            profile = "debug" if SMOKE else "release"
            cache_identity = shareable_cache_identity(before, targets, env, profile=profile, cargo_features=features)
            cache_key = shareable_cache_key(cache_identity)
            cache_dir = default_apple_cache_dir(env)
            provenance_dir = default_apple_provenance_dir(env)
            write(evidence / "cache-identity.json", {"cache_key": cache_key, "identity": cache_identity})

            artifacts = None
            cache_status = "disabled"
            if not getattr(args, "no_cache", False):
                artifacts, cache_status = restore_apple_bindings_cache(
                    cache_dir, cache_key, targets, staged_bindings,
                    lambda path: check_package(path, targets), provenance_dir=provenance_dir
                )
                if cache_status.startswith("tampered:"):
                    print(
                        f"Shared Apple bindings cache rejected ({cache_status}); rebuilding locally",
                        file=sys.stderr,
                        flush=True,
                    )

            if artifacts is not None:
                after = sources(args.offline)
                write(evidence / "sources-after.json", after)
                require_unchanged(inputs, {"rust": rust_inputs(after), "orchestration": orchestration_inputs()}, evidence)
                write(evidence / "cache.json", {"cache_key": cache_key, "status": "hit", "stored": False})
                print(f"Reused cached Apple bindings ({cache_key[:12]})", file=sys.stderr, flush=True)
            else:
                installed = output(["rustup", "target", "list", "--installed"]).splitlines()
                missing = set(targets) - set(installed)
                if missing:
                    raise RuntimeError("未安装 Rust target；请由主 agent 协调：" + ", ".join(sorted(missing)))
                generator = build_generator(before, env)
                write(evidence / "generator.json", {"manifest": before["generator_manifest"], "executable": str(generator)})
                command = [generator, "artifacts", "build", *([] if SMOKE else ["--release"]),
                           "--manifest-path", ROOT / "crates/trove-ffi/Cargo.toml", "--target", "apple",
                           "--cargo-feature", ",".join(features),
                           "--managed-layout", "--package-dir", staged_bindings, "--no-format", "--crate", "trove_ffi"]
                for apple_target in targets:
                    command += ["--apple-target", apple_target]
                run(command, evidence, "bindings", env=env)
                artifacts = check_package(staged_package, targets)
                after = sources(args.offline)
                write(evidence / "sources-after.json", after)
                require_unchanged(inputs, {"rust": rust_inputs(after), "orchestration": orchestration_inputs()}, evidence)
                stored = False
                if not getattr(args, "no_cache", False):
                    store_apple_bindings_cache(
                        cache_dir, cache_key, cache_identity, targets, staged_bindings, artifacts, digest(generator),
                        provenance_dir=provenance_dir,
                    )
                    stored = True
                write(evidence / "cache.json", {"cache_key": cache_key, "status": cache_status, "stored": stored})

            # Atomically publish the verified package and receipt while holding the checkout lock.
            atomic_replace_dir(staged_bindings, OUT / "bindings")
            write_atomic(REPORT, {"package": str(PACKAGE), "sources": before, "artifacts": artifacts,
                                  "evidence": str(evidence), "cache_key": cache_key,
                                  "cache_hit": cache_status == "hit", "build": "passed", "runtime": "not run"})
            print(PACKAGE)
        except Exception:
            # An interrupted or failed rebuild must not leave a previous receipt usable.
            REPORT.unlink(missing_ok=True)
            raise
        finally:
            if stage_root.exists():
                shutil.rmtree(stage_root, ignore_errors=True)


def build(args, evidence: Path, env: dict) -> None:
    env["TUIST_TROVE_LIBERIKA"] = "1" if not SMOKE and env.get("TROVE_LIBERIKA") == "1" else "0"
    target, platform = DESTINATIONS[args.platform]
    tv = target in TV_TARGETS
    if tv and env["TUIST_TROVE_LIBERIKA"] != "1":
        raise RuntimeError("The tvOS target TroveTV is unavailable. Set TROVE_LIBERIKA=1 to enable it.")
    scheme = "TroveTV" if tv else "Trove"
    with checkout_bindings_lock(OUT, exclusive=False):
        if not REPORT.is_file():
            raise RuntimeError("请先用 bindings 子命令生成并核验正式来源制品")
        receipt = json.loads(REPORT.read_text())
        before = sources(args.offline)
        artifacts = check_package(PACKAGE)
        if tv and not any(lib["SupportedPlatform"] == "tvos" for lib in artifacts["libraries"]):
            raise RuntimeError("请先用 bindings --tvos 生成 tvOS 切片")
    write(evidence / "sources.json", before)
    stale = changes({"rust": rust_inputs(receipt["sources"]), "artifacts": receipt["artifacts"]},
                    {"rust": rust_inputs(before), "artifacts": artifacts})
    if stale:
        write(evidence / "stale-bindings.json", {"changed": stale})
        raise RuntimeError("Rust 来源或生成包已变化；需重新生成 bindings：" + ", ".join(stale))
    inputs = apple_inputs(before, artifacts)
    write(evidence / "inputs-before.json", inputs)
    staged = APP / (".build/SmokeRustPackage" if SMOKE else ".build/RustPackage")
    staged.parent.mkdir(parents=True, exist_ok=True)
    if staged.is_symlink():
        staged.unlink()
    elif staged.exists():
        raise RuntimeError(f"不覆盖已有目录：{staged}")
    staged.symlink_to(PACKAGE, target_is_directory=True)
    shared = APP / ".build/WeftMedia"
    if shared.is_symlink():
        shared.unlink()
    elif shared.exists():
        raise RuntimeError(f"不覆盖已有目录：{shared}")
    shared.symlink_to(Path(inputs["platform_apple"]["root"]), target_is_directory=True)
    run(["tuist", "version"], evidence, "tuist-version", env=env)
    run(["xcodebuild", "-version"], evidence, "xcode-version", env=env)
    env["TUIST_TROVE_UI_SMOKE"] = "1" if SMOKE else "0"
    run(["tuist", "generate", "--path", APP, "--no-open"], evidence, "tuist-generate", env=env, cwd=APP)
    if args.command == "smoke-project":
        return
    catalyst = args.platform == "catalyst"
    destination = f"generic/platform={platform}"
    derived = APP / f".build/DerivedData-{args.platform}"
    # Let the Catalyst destination specialize SwiftPM's SDKROOT/SDK_VARIANT=auto.
    # A global -sdk macosx override made the Aster host link Release/*.o while
    # SwiftPM emitted Release-maccatalyst/*.o with this same invocation.
    sdk_args = [] if catalyst else ["-sdk", TARGET_SDKS[target]]
    run(["xcodebuild", "-workspace", APP / "Trove.xcworkspace", "-scheme", scheme,
         "-configuration", "Release", *sdk_args,
         "-destination", destination, "-derivedDataPath", derived, "-jobs", "2",
         "ARCHS=arm64", "ONLY_ACTIVE_ARCH=YES", "CODE_SIGNING_ALLOWED=NO",
         "CODE_SIGNING_REQUIRED=NO", "build"], evidence, "xcodebuild", env=env, cwd=APP)
    suffix = "maccatalyst" if catalyst else TARGET_SDKS[target]
    product = derived / f"Build/Products/Release-{suffix}/{scheme}.app"
    binary = product / (f"Contents/MacOS/{scheme}" if catalyst else scheme)
    check_binary(binary, target)
    frameworks = product / ("Contents/Frameworks" if catalyst else "Frameworks")
    check_binary(frameworks / "trove_ffiFFI.framework/trove_ffiFFI", target)
    linked = run(["xcrun", "otool", "-L", binary], evidence, "linked-libraries", env=env)
    if "trove_ffiFFI.framework/" not in linked:
        raise RuntimeError("App 未链接实际生成的 Trove framework")
    after = sources(args.offline)
    write(evidence / "sources-after.json", after)
    require_unchanged(inputs, apple_inputs(after, {"sha256": hashes(PACKAGE)}), evidence)
    write(evidence / "result.json", {"build": "passed", "runtime": "not run", "app": str(product),
        "sources": before, "artifacts": artifacts, "consumer_sha256": inputs["consumer"],
        "app_sha256": hashes(product), "platform": args.platform})
    print(product)


def main() -> None:
    parser = argparse.ArgumentParser(description="Trove Apple 正式来源生成与构建（不安装、不启动 App）")
    parser.add_argument("--offline", action="store_true", help="仅使用已缓存依赖")
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("sources", help="核验并输出实际 Cargo/UniFFI/生成器来源")
    dependency = sub.add_parser("dependencies", help="调用实际 Cargo Weft 来源的固定原生依赖入口")
    dependency.add_argument("action", choices=("prepare", "verify"))
    dependency.add_argument("--bundle", type=Path, help="prepare 必填：完整封存依赖目录；不下载或构建")
    binding = sub.add_parser("bindings", help="生成 simulator 和 macabi Swift package")
    binding.add_argument("--device-slice", action="store_true", help="同时生成 iOS 真机 slice")
    binding.add_argument("--tvos", action="store_true", help="同时生成 Apple TV 真机和模拟器 slice")
    binding.add_argument("--no-cache", action="store_true", help="Disable shared cross-worktree cache and cold-build")
    if SMOKE:
        sub.add_parser("smoke-project", help="Validate bindings and generate the isolated UI test project").set_defaults(platform="catalyst")
    else:
        app = sub.add_parser("build", help="Tuist 生成工程并编译所选平台；运行必须另行验证")
        app.add_argument("--platform", choices=DESTINATIONS, required=True)
    args = parser.parse_args()
    if args.command == "sources":
        print(json.dumps(sources(args.offline), indent=2, ensure_ascii=False))
        return
    if args.command == "dependencies":
        if (args.action == "prepare") != (args.bundle is not None):
            parser.error("仅 dependencies prepare 必须提供 --bundle；verify 核验实际 Weft 安装目录")
        facts = sources(args.offline)
        print(json.dumps(native_dependencies(facts, args.action, args.bundle), indent=2, ensure_ascii=False))
        return
    evidence = OUT / "evidence" / f"{time.time_ns()}-{args.command}"
    evidence.mkdir(parents=True)
    env = {**os.environ, "CARGO_BUILD_JOBS": os.environ.get("CARGO_BUILD_JOBS", "2"), "CARGO_INCREMENTAL": "0",
           "IPHONEOS_DEPLOYMENT_TARGET": "16.0", "IPHONESIMULATOR_DEPLOYMENT_TARGET": "16.0"}
    if args.offline:
        env["CARGO_NET_OFFLINE"] = "true"
    try:
        if args.command == "bindings":
            if args.tvos:
                env["TVOS_DEPLOYMENT_TARGET"] = "16.0"
            bindgen_environment(binding_targets(args), env)
            bindings(args, evidence, env)
        else:
            build(args, evidence, env)
    except Exception as error:
        write(evidence / "failure.json", {"error": str(error), "build": "failed", "runtime": "not run"})
        raise


if __name__ == "__main__":
    try:
        main()
    except (OSError, RuntimeError, ValueError, KeyError) as error:
        print(f"失败：{error}", file=sys.stderr)
        raise SystemExit(1)
