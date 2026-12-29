#!/usr/bin/env python3
"""Build Trove Apple artifacts using the generator resolved from its Cargo platform source."""
from __future__ import annotations

import argparse
from collections.abc import Callable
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
    APPLE_BINDING_FEATURE,
    ROOT,
    TARGET_SDKS,
    _task_assigned_build_root,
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
    "device": ("aarch64-apple-ios", "iOS"),
    "simulator": (TARGETS[0], "iOS Simulator"),
    "catalyst": (TARGETS[1], "macOS,variant=Mac Catalyst"),
    "tvos": (TV_TARGETS[0], "tvOS"),
    "tvos-simulator": (TV_TARGETS[1], "tvOS Simulator"),
}
CLANG_TARGETS = {
    "aarch64-apple-darwin": "arm64-apple-macos",
    TARGETS[0]: "arm64-apple-ios16.0-simulator",
    TARGETS[1]: "arm64-apple-ios16.0-macabi",
    "aarch64-apple-ios": "arm64-apple-ios16.0",
    TV_TARGETS[0]: "arm64-apple-tvos16.0",
    TV_TARGETS[1]: "arm64-apple-tvos16.0-simulator",
}


def compile_cap(env: dict) -> int:
    cpus = os.cpu_count() or 1
    value = env.get("WEFT_MAX_COMPILE_JOBS", "").strip()
    if not value:
        return cpus
    if not value.isdecimal() or int(value) < 1:
        raise ValueError("invalid WEFT_MAX_COMPILE_JOBS")
    return min(cpus, int(value))


def xcode_jobs(env: dict) -> str:
    cap = compile_cap(env)
    cargo = env.get("CARGO_BUILD_JOBS", "").strip()
    requested = env.get("WEFT_XCODE_JOBS", "").strip()
    if requested and (not requested.isdecimal() or int(requested) < 1):
        raise ValueError("invalid WEFT_XCODE_JOBS")
    if (not requested or env.get("WEFT_RELEASE_ISOLATED") == "1") and cargo.isdecimal() and int(cargo):
        cap = min(cap, int(cargo))
    return str(min(cap, int(requested or 2)))


def native_environment() -> dict:
    env = {k: v for k, v in os.environ.items()
           if not k.startswith(("ERIKA_", "BINDGEN_EXTRA_CLANG_ARGS")) and k != "SDKROOT"}
    root = Path(env.get("WEFT_LIBERIKA_NATIVE_DIR", OUT / "native"))
    if not root.is_absolute():
        raise RuntimeError("WEFT_LIBERIKA_NATIVE_DIR 必须为绝对路径")
    env["WEFT_LIBERIKA_NATIVE_DIR"] = str(root.resolve())
    return env


def bindgen_environment(targets: list[str], env: dict) -> None:
    clang = Path(output(["xcrun", "--find", "clang"], env=env))
    env.update(CC=str(clang), CXX=str(clang.parent / "clang++"), LIBCLANG_PATH=str(clang.parent.parent / "lib"))
    ffmpeg = Path(output(["brew", "--prefix", "ffmpeg"], env=env)).resolve(strict=True)
    env["PKG_CONFIG_PATH_aarch64-apple-darwin"] = str(ffmpeg / "lib/pkgconfig")
    # The generator builds the macOS host library before the requested mobile slices.
    for target in ["aarch64-apple-darwin", *targets]:
        sdk = "macosx" if target == "aarch64-apple-darwin" else TARGET_SDKS[target]
        triple = CLANG_TARGETS[target]
        xcrun = ["xcrun", "--sdk", sdk]
        sysroot = output([*xcrun, "--show-sdk-path"], env=env)
        resource = output([*xcrun, "clang", "-print-resource-dir"], env=env)
        env[f"BINDGEN_EXTRA_CLANG_ARGS_{target}"] = shlex.join(
            ["-target", triple, "-isysroot", sysroot, "-resource-dir", resource,
             "-isystem", sysroot + "/usr/include/c++/v1"]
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


def native_dependencies(facts: dict, targets: list[str], env: dict, offline: bool, action: str = "verify") -> dict:
    tool = Path(facts["platform"]["root"]) / "apple/Liberika/native.py"
    if not tool.is_file():
        raise RuntimeError(f"实际 Cargo Weft 来源缺少原生依赖工具：{tool}")
    command = [sys.executable, "-B", str(tool), action, "--root", env["WEFT_LIBERIKA_NATIVE_DIR"]]
    for target in sorted(targets):
        command += ["--target", target]
    if offline:
        command.append("--offline")
    return json.loads(output(command, env=env))


def apple_inputs(facts: dict, artifacts: dict, *, env: dict | None = None, offline: bool = True) -> dict:
    if env is None:
        env = native_environment()
    targets = [SLICES[lib["SupportedPlatform"], lib.get("SupportedPlatformVariant", "device")]
               for lib in artifacts["libraries"]]
    return {"rust": rust_inputs(facts), "package": artifacts["sha256"],
            "native_dependencies": native_dependencies(facts, targets, env, offline),
            "consumer": {name: hashes(APP / name) for name in ("Sources", "TV")},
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
    if not found:
        raise RuntimeError("生成包缺少 Apple slice")
    for target in found:
        platform = "tvOS" if target in TV_TARGETS else "macCatalyst" if target == TARGETS[1] else "iOS"
        if f".{platform}(" not in text:
            raise RuntimeError(f"生成的 Swift package 缺少 {platform} 平台声明")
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
            targets = args.target
            native = native_dependencies(before, targets, env, args.offline, "prepare")
            inputs = {"rust": rust_inputs(before), "orchestration": orchestration_inputs(),
                      "native_dependencies": native}
            write(evidence / "inputs-before.json", inputs)
            target = str(owned_target(before["cargo_target_directory"]))
            env.update(CARGO_TARGET_DIR=target, WEFT_CARGO_CONSUMER_ROOT=str(ROOT), WEFT_CARGO_CONSUMER_TARGET=target)
            features = (APPLE_BINDING_FEATURE, "ui-smoke") if SMOKE else (APPLE_BINDING_FEATURE,)
            profile = args.profile
            cache_identity = shareable_cache_identity(before, targets, env, profile=profile, cargo_features=features)
            cache_identity["native_dependencies"] = native
            cache_key = shareable_cache_key(cache_identity)
            cache_dir = default_apple_cache_dir(env)
            provenance_dir = default_apple_provenance_dir(env)
            write(evidence / "cache-identity.json", {"cache_key": cache_key, "identity": cache_identity})

            artifacts = None
            cache_status = "disabled"
            if not args.no_cache:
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

            if artifacts is None:
                installed = output(["rustup", "target", "list", "--installed"]).splitlines()
                missing = set(targets) - set(installed)
                if missing:
                    raise RuntimeError("未安装 Rust target；请由主 agent 协调：" + ", ".join(sorted(missing)))
                generator = build_generator(before, env)
                write(evidence / "generator.json", {"manifest": before["generator_manifest"], "executable": str(generator)})
                command = [generator, "artifacts", "build", *(["--release"] if profile == "release" else []),
                           "--manifest-path", ROOT / "crates/trove-ffi/Cargo.toml", "--target", "apple",
                           "--cargo-feature", ",".join(features),
                           "--managed-layout", "--package-dir", staged_bindings, "--no-format", "--crate", "trove_ffi"]
                for apple_target in targets:
                    command += ["--apple-target", apple_target]
                build_env = env
                if SMOKE:
                    host = Path(target) / "binding-cache/ui-smoke"
                    if owned_target(host / "debug") != host / "debug":
                        raise RuntimeError("Redirected UI smoke host directory")
                    build_env = dict(env, CARGO_TARGET_DIR=str(host), CARGO_BUILD_BUILD_DIR=str(host))
                run(command, evidence, "bindings", env=build_env)
                artifacts = check_package(staged_package, targets)
            after = sources(args.offline)
            write(evidence / "sources-after.json", after)
            require_unchanged(inputs, {"rust": rust_inputs(after), "orchestration": orchestration_inputs(),
                                       "native_dependencies": native_dependencies(after, targets, env, args.offline)}, evidence)
            stored = False
            if cache_status == "hit":
                print(f"Reused cached Apple bindings ({cache_key[:12]})", file=sys.stderr, flush=True)
            elif not args.no_cache:
                stored = store_apple_bindings_cache(
                    cache_dir, cache_key, cache_identity, targets, staged_bindings, artifacts, digest(generator),
                    provenance_dir=provenance_dir,
                ) is not None
            write(evidence / "cache.json", {"cache_key": cache_key, "status": cache_status, "stored": stored})
            # Atomically publish the verified package and receipt while holding the checkout lock.
            atomic_replace_dir(staged_bindings, OUT / "bindings")
            write_atomic(REPORT, {"package": str(PACKAGE), "profile": profile, "sources": before, "artifacts": artifacts,
                                  "evidence": str(evidence), "cache_key": cache_key,
                                  "targets": targets, "native_dependencies": native,
                                  "cache_hit": cache_status == "hit", "build": "passed", "runtime": "not run"})
            print(PACKAGE)
        except Exception:
            # An interrupted or failed rebuild must not leave a previous receipt usable.
            REPORT.unlink(missing_ok=True)
            raise
        finally:
            if stage_root.exists():
                shutil.rmtree(stage_root, ignore_errors=True)


def check_ffi_linkage(binary: Path, frameworks: Path, target: str, *, debug: bool,
                      inspect: Callable[[Path, str], str]) -> None:
    """Follow the executable's actual load commands, including Xcode's Debug host and SwiftPM product."""
    def dependencies(path: Path, name: str) -> set[str]:
        return {line.strip().split(" (")[0] for line in inspect(path, name).splitlines()}

    def linked(name: str) -> bool:
        return any(f"@rpath/{name}.framework/{prefix}{name}" in libraries for prefix in ("", "Versions/A/"))

    libraries = dependencies(binary, "linked-libraries")
    if debug:
        host = binary.with_name(f"{binary.name}.debug.dylib")
        if f"@rpath/{host.name}" in libraries:
            check_binary(host, target)
            libraries = dependencies(host, "linked-debug-host")
        for package in frameworks.glob("TroveFfiApple_*_PackageProduct.framework"):
            if linked(package.stem):
                product = package / package.stem
                check_binary(product, target)
                libraries = dependencies(product, "linked-swift-package")
                break
    if not linked("trove_ffiFFI"):
        raise RuntimeError("App 未链接实际生成的 Trove framework")


def build(args, evidence: Path, env: dict) -> None:
    # Keep the checked profile and package active until Xcode and the link checks finish.
    with checkout_bindings_lock(OUT, exclusive=False):
        if not REPORT.is_file():
            raise RuntimeError("请先用 bindings 子命令生成并核验正式来源制品")
        receipt = json.loads(REPORT.read_text())
        if receipt.get("build") != "passed" or receipt.get("package") != str(PACKAGE):
            raise RuntimeError("当前 Swift 包回执无效；需重新生成 bindings")
        if receipt.get("profile") != args.profile:
            option = " --release" if args.profile == "release" else ""
            raise RuntimeError(f"Swift 包 profile 不匹配（需要 {args.profile}）；需重新生成 bindings{option}")
        build_app(args, evidence, env, receipt)


def compilation_cache_settings(derived: Path, env: dict) -> list[str]:
    cache = Path(env.get("XDG_CACHE_HOME") or Path.home() / ".cache") / "trove/xcode-cas"
    if not cache.is_absolute() or cache.resolve().is_relative_to(ROOT):
        raise RuntimeError("Xcode CAS 需要检出目录之外的绝对缓存路径")
    mappings = shlex.join([f"{derived}/Build/Intermediates.noindex=/^obj",
                           f"{derived}/Build/Products=/^products", f"{derived}=/^data", f"{ROOT}=/^trove"])
    settings = ["COMPILATION_CACHE_ENABLE_CACHING=YES", f"COMPILATION_CACHE_CAS_PATH={cache}",
                "COMPILATION_CACHE_KEEP_CAS_DIRECTORY=YES", "COMPILATION_CACHE_LIMIT_SIZE=1G",
                "COMPILATION_CACHE_REMOTE_SERVICE_PATH=", "COMPILATION_CACHE_ENABLE_DIAGNOSTIC_REMARKS=YES",
                "CLANG_MODULES_BUILD_SESSION_FILE="]
    for language in ("CLANG", "SWIFT"):
        settings.extend([f"{language}_ENABLE_PREFIX_MAPPING=YES", f"{language}_ENABLE_PROJECT_PREFIX_MAPPING=YES",
                         f"{language}_OTHER_PREFIX_MAPPINGS={mappings}"])
    return settings


def build_app(args, evidence: Path, env: dict, receipt: dict) -> None:
    target, platform = DESTINATIONS[args.platform]
    scheme = "TroveTV" if target in TV_TARGETS else "Trove"
    configuration = args.profile.capitalize()
    before = sources(args.offline)
    if target not in receipt["targets"]:
        raise RuntimeError(f"请先用 bindings --target {target} 生成对应切片")
    artifacts = check_package(PACKAGE, receipt["targets"])
    inputs = apple_inputs(before, artifacts, env=env, offline=args.offline)
    write(evidence / "sources.json", before)
    stale = changes({"rust": rust_inputs(receipt["sources"]), "artifacts": receipt["artifacts"],
                     "native_dependencies": receipt["native_dependencies"]},
                    {"rust": rust_inputs(before), "artifacts": artifacts,
                     "native_dependencies": inputs["native_dependencies"]})
    if stale:
        write(evidence / "stale-bindings.json", {"changed": stale})
        raise RuntimeError("Rust 来源、原生依赖或生成包已变化；需重新生成 bindings：" + ", ".join(stale))
    write(evidence / "inputs-before.json", inputs)
    staged = APP / (".build/SmokeRustPackage" if SMOKE else ".build/RustPackage")
    staged.parent.mkdir(parents=True, exist_ok=True)
    if staged.is_symlink():
        staged.unlink()
    elif staged.exists():
        raise RuntimeError(f"不覆盖已有目录：{staged}")
    staged.symlink_to(PACKAGE, target_is_directory=True)
    run(["tuist", "version"], evidence, "tuist-version", env=env)
    run(["xcodebuild", "-version"], evidence, "xcode-version", env=env)
    env["TUIST_TROVE_UI_SMOKE"] = "1" if SMOKE else "0"
    run(["tuist", "generate", "--path", APP, "--no-open"], evidence, "tuist-generate", env=env, cwd=APP)
    if SMOKE:
        return
    catalyst = args.platform == "catalyst"
    destination = f"generic/platform={platform}"
    derived = APP / f".build/DerivedData-{args.platform}"
    # Let the Catalyst destination specialize SwiftPM's SDKROOT/SDK_VARIANT=auto.
    # A global -sdk macosx override made the Aster host link Release/*.o while
    # SwiftPM emitted Release-maccatalyst/*.o with this same invocation.
    sdk_args = [] if catalyst else ["-sdk", TARGET_SDKS[target]]
    cache_args = compilation_cache_settings(derived, env) if args.compilation_cache else []
    run(["xcodebuild", "-workspace", APP / "Trove.xcworkspace", "-scheme", scheme,
         "-configuration", configuration, *sdk_args,
         "-destination", destination, "-derivedDataPath", derived, "-jobs", xcode_jobs(env),
         "ARCHS=arm64", "ONLY_ACTIVE_ARCH=YES", "CODE_SIGNING_ALLOWED=NO",
         "CODE_SIGNING_REQUIRED=NO", *cache_args, "build"], evidence, "xcodebuild", env=env, cwd=APP)
    suffix = "maccatalyst" if catalyst else TARGET_SDKS[target]
    product = derived / f"Build/Products/{configuration}-{suffix}/{scheme}.app"
    binary = product / (f"Contents/MacOS/{scheme}" if catalyst else scheme)
    check_binary(binary, target)
    frameworks = product / ("Contents/Frameworks" if catalyst else "Frameworks")
    check_binary(frameworks / "trove_ffiFFI.framework/trove_ffiFFI", target)
    check_ffi_linkage(binary, frameworks, target, debug=args.profile == "debug",
                      inspect=lambda path, name: run(["xcrun", "otool", "-L", path], evidence, name, env=env))
    after = sources(args.offline)
    write(evidence / "sources-after.json", after)
    final = apple_inputs(after, {**artifacts, "sha256": hashes(PACKAGE)}, env=env, offline=args.offline)
    require_unchanged(inputs, final, evidence)
    write(evidence / "result.json", {"build": "passed", "runtime": "not run", "app": str(product),
        "sources": before, "artifacts": artifacts, "consumer_sha256": inputs["consumer"],
        "app_sha256": hashes(product), "platform": args.platform, "profile": args.profile})
    print(product)


def evidence_root(env: dict) -> Path:
    output = Path(env.get("WEFT_TASK_OUTPUT", ""))
    if (OUT.parent == ROOT / ".artifacts" and output.is_absolute() and env.get("WEFT_TASK_ID", "").strip()
            and env.get("WEFT_RELEASE_ISOLATED") != "1" and env.get("WEFT_RUN_ENTRY") != "release"
            and _task_assigned_build_root(ROOT, env) is not None):
        return output / OUT.name / "evidence"
    return OUT / "evidence"


def main() -> None:
    parser = argparse.ArgumentParser(description="Trove Apple 正式来源生成与构建（不安装、不启动 App）")
    parser.add_argument("--offline", action="store_true", help="仅使用已缓存依赖")
    parser.set_defaults(profile="debug")
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("sources", help="核验并输出实际 Cargo/UniFFI/生成器来源")
    dependency = sub.add_parser("dependencies", help="调用实际 Cargo Weft 来源的固定原生依赖入口")
    dependency.add_argument("action", choices=("prepare", "verify"))
    defaults = [TARGETS[1]] if SMOKE else TARGETS
    binding = sub.add_parser("bindings", help="生成 Swift package，默认 " + ", ".join(defaults))
    for command in (dependency, binding):
        command.add_argument("--target", choices=defaults if SMOKE else TARGET_SDKS, action="extend", nargs="+", help="可重复指定 Rust 目标")
    binding.add_argument("--no-cache", action="store_true", help="Disable shared cross-worktree cache and cold-build")
    if SMOKE:
        sub.add_parser("smoke-project", help="Validate bindings and generate the isolated UI test project").set_defaults(platform="catalyst")
    else:
        app = sub.add_parser("build", help="Tuist 生成工程并编译所选平台；运行必须另行验证")
        app.add_argument("--compilation-cache", action="store_true",
                         help="Debug Catalyst 跨工作树复用本机 Xcode CAS，命令行 LLDB 需加载源码映射")
        for command in (binding, app):
            command.add_argument("--release", dest="profile", action="store_const", const="release",
                                 default="debug", help="使用 Release 构建（默认 Debug）")
        selection = app.add_mutually_exclusive_group(required=True)
        selection.add_argument("--platform", choices=DESTINATIONS)
        selection.add_argument("--target", choices=TARGET_SDKS, action="extend", nargs="+", help="依次无签名编译，可重复")
    args = parser.parse_args()
    if args.command == "sources":
        print(json.dumps(sources(args.offline), indent=2, ensure_ascii=False))
        return
    if args.command != "smoke-project":
        args.target = list(dict.fromkeys(args.target or defaults))
    if args.command == "build" and args.compilation_cache:
        targets = [DESTINATIONS[args.platform][0]] if args.platform else args.target
        if args.profile != "debug" or targets != [TARGETS[1]]:
            parser.error("--compilation-cache 仅支持单独构建 Debug Catalyst")
    env = native_environment()
    if args.command == "dependencies":
        facts = sources(args.offline)
        print(json.dumps(native_dependencies(facts, args.target, env, args.offline, args.action), indent=2, ensure_ascii=False))
        return
    evidence = evidence_root(env) / f"{time.time_ns()}-{args.command}"
    evidence.mkdir(parents=True)
    env.update(CARGO_BUILD_JOBS=env.get("CARGO_BUILD_JOBS", "").strip() or str(compile_cap(env)), CARGO_INCREMENTAL="0",
               IPHONEOS_DEPLOYMENT_TARGET="16.0", IPHONESIMULATOR_DEPLOYMENT_TARGET="16.0",
               TVOS_DEPLOYMENT_TARGET="16.0")
    if args.offline:
        env["CARGO_NET_OFFLINE"] = "true"
    try:
        if args.command == "bindings":
            bindgen_environment(args.target, env)
            bindings(args, evidence, env)
        else:
            names = {target: name for name, (target, _) in DESTINATIONS.items()}
            platforms = [args.platform] if args.platform else [names[target] for target in args.target]
            for platform in platforms:
                directory = evidence if len(platforms) == 1 else evidence / platform
                directory.mkdir(exist_ok=True)
                args.platform = platform
                build(args, directory, env)
    except Exception as error:
        write(evidence / "failure.json", {"error": str(error), "build": "failed", "runtime": "not run"})
        raise


if __name__ == "__main__":
    try:
        main()
    except (OSError, RuntimeError, ValueError, KeyError) as error:
        print(f"失败：{error}", file=sys.stderr)
        raise SystemExit(1)
