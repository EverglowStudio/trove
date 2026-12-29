"""Resolve Trove's actual Cargo platform and the generator shipped with that source."""
from __future__ import annotations

from contextlib import ExitStack, contextmanager
import ctypes
import errno
import fcntl
import hashlib
import json
import os
from pathlib import Path
import platform
import re
import shutil
import stat
import subprocess
import sys
import tempfile
import tomllib

ROOT = Path(__file__).resolve().parents[1]

_CACHE_ENV_EXACT = frozenset({
    "IPHONEOS_DEPLOYMENT_TARGET",
    "IPHONESIMULATOR_DEPLOYMENT_TARGET",
    "MACOSX_DEPLOYMENT_TARGET",
    "TVOS_DEPLOYMENT_TARGET",
    "LIBCLANG_PATH",
    "PKG_CONFIG_PATH_aarch64-apple-darwin",
    "BINDGEN_EXTRA_CLANG_ARGS",
    "RUSTFLAGS",
    "CARGO_ENCODED_RUSTFLAGS",
    "RUSTC",
    "RUSTC_WRAPPER",
    "RUSTC_WORKSPACE_WRAPPER",
    "CARGO_INCREMENTAL",
    "CC",
    "CXX",
    "AR",
    "CFLAGS",
    "CXXFLAGS",
    "LDFLAGS",
    "DEVELOPER_DIR",
    "SDKROOT",
})
_CACHE_ENV_PREFIXES = (
    "CARGO_BUILD_",
    "CARGO_PROFILE_RELEASE_",
    "CARGO_TARGET_",
    "CARGO_UNSTABLE_",
    "BINDGEN_EXTRA_CLANG_ARGS_",
    "CC_",
    "CXX_",
    "AR_",
    "CFLAGS_",
    "CXXFLAGS_",
    "LDFLAGS_",
)
_CACHE_ENV_EXCLUDE = frozenset({
    "CARGO_BUILD_JOBS",
    "CARGO_TARGET_DIR",
    "CARGO_BUILD_TARGET_DIR",
    "CARGO_BUILD_BUILD_DIR",
})
TARGET_SDKS = {
    "aarch64-apple-ios-sim": "iphonesimulator",
    "aarch64-apple-ios-macabi": "macosx",
    "aarch64-apple-ios": "iphoneos",
    "aarch64-apple-tvos": "appletvos",
    "aarch64-apple-tvos-sim": "appletvsimulator",
}
_CACHE_KEY_RE = re.compile(r"[0-9a-f]{64}")
_RENAME_SWAP = 0x00000002


def output(argv: list[str], cwd: Path = ROOT, *, env=None) -> str:
    result = subprocess.run(argv, cwd=cwd, env=env, text=True, capture_output=True)
    if result.returncode:
        raise RuntimeError(f"{' '.join(argv)}\n{result.stderr.strip()}")
    return result.stdout.strip()


def _task_assigned_build_root(workspace_root: Path, env=None) -> Path | None:
    source = os.environ if env is None else env
    raw_map = (source.get("WEFT_TASK_BUILD_ROOTS") or "").strip()
    if not raw_map:
        return None
    try:
        mapping = json.loads(raw_map)
    except ValueError as exc:
        raise RuntimeError("WEFT_TASK_BUILD_ROOTS is not valid JSON") from exc
    if not isinstance(mapping, dict):
        raise RuntimeError("WEFT_TASK_BUILD_ROOTS must be a JSON object")
    ws_key = str(workspace_root.resolve())
    if ws_key not in mapping:
        return None
    assigned = mapping[ws_key]
    if not isinstance(assigned, str) or _verified_build_root(Path(assigned), workspace_root, env=source) is None:
        raise RuntimeError(f"Task build root failed verification: {assigned}")
    return Path(assigned).resolve()


def metadata(manifest: Path, offline: bool, *args: str) -> dict:
    argv = ["cargo", "metadata", "--format-version", "1", "--locked", "--manifest-path", str(manifest), *args]
    if offline:
        argv.append("--offline")
    env = None
    ws_root = manifest.resolve().parent
    if (not os.environ.get("CARGO_TARGET_DIR") and not os.environ.get("CARGO_BUILD_TARGET_DIR")
            and not os.environ.get("CARGO_BUILD_BUILD_DIR")):
        assigned = _task_assigned_build_root(ws_root)
        if assigned is not None:
            env = dict(os.environ, CARGO_TARGET_DIR=str(assigned), CARGO_BUILD_BUILD_DIR=str(assigned))
    return json.loads(output(argv, env=env))


_BUILD_ROOT_ENV = "WEFT_BUILD_ROOT_BASE"
_BUILD_ROOT_SCHEMA = "weft-build-root-v1"
_CACHEDIR_SIG = b"Signature: 8a477f597d28d172789f06886806bc55"


def _verified_build_root(raw_path: Path, workspace_root: Path, *, env=None) -> Path | None:
    source = os.environ if env is None else env
    raw_base = (source.get(_BUILD_ROOT_ENV) or "").strip()
    base_raw = Path(raw_base).expanduser() if raw_base else (Path.home() / "Developer/.weft-build")
    try:
        base_st = base_raw.lstat()
        ws_resolved = workspace_root.resolve()
        ws_st = ws_resolved.stat()
    except OSError:
        return None
    if (not stat.S_ISDIR(base_st.st_mode) or stat.S_ISLNK(base_st.st_mode)
            or base_st.st_uid != os.getuid() or (base_st.st_mode & 0o022)
            or base_st.st_dev != ws_st.st_dev):
        return None
    base = base_raw.resolve()
    if base == ws_resolved or base.is_relative_to(ws_resolved) or ws_resolved.is_relative_to(base):
        return None
    if not raw_path.is_absolute():
        return None
    rel_raw = None
    for anchor in (base, base_raw):
        try:
            rel_raw = raw_path.relative_to(anchor)
            break
        except ValueError:
            pass
    if (rel_raw is None or len(rel_raw.parts) < 2 or rel_raw.parts[0] == ".discarded"
            or any(part in ("", ".", "..") for part in rel_raw.parts)):
        return None
    cur = base
    for part in rel_raw.parts:
        cur = cur / part
        if os.path.lexists(cur):
            info = cur.lstat()
            if (stat.S_ISLNK(info.st_mode) or info.st_dev != base_st.st_dev
                    or info.st_uid != os.getuid() or (info.st_mode & 0o022)
                    or (cur / ".git").exists()):
                return None
    candidate = base / rel_raw
    if candidate.resolve() != candidate:
        return None
    owner_dir = base / rel_raw.parts[0] / rel_raw.parts[1]
    try:
        owner_st = owner_dir.lstat()
        if (not stat.S_ISDIR(owner_st.st_mode) or stat.S_ISLNK(owner_st.st_mode)
                or owner_st.st_uid != os.getuid() or (owner_st.st_mode & 0o022)
                or owner_st.st_dev != base_st.st_dev):
            return None
        for name in ("CACHEDIR.TAG", "owner.json", ".build-root.lock"):
            st = (owner_dir / name).lstat()
            if (not stat.S_ISREG(st.st_mode) or stat.S_ISLNK(st.st_mode) or st.st_nlink != 1
                    or st.st_uid != os.getuid() or (st.st_mode & 0o022) or st.st_dev != base_st.st_dev):
                return None
        if not (owner_dir / "CACHEDIR.TAG").read_bytes().startswith(_CACHEDIR_SIG):
            return None
        data = json.loads((owner_dir / "owner.json").read_text(encoding="utf-8"))
    except (OSError, ValueError, UnicodeDecodeError):
        return None
    task_id = (source.get("WEFT_TASK_ID") or "").strip() or None
    if (not isinstance(data, dict) or data.get("schema") != _BUILD_ROOT_SCHEMA
            or data.get("task_dir", data.get("task")) != rel_raw.parts[0]
            or (task_id is not None and data.get("task") != task_id)
            or data.get("workspace_root") != str(ws_resolved)):
        return None
    return owner_dir


def owned_target(value: str | Path) -> Path:
    raw = Path(value).expanduser()
    if raw.is_absolute():
        owner_dir = _verified_build_root(raw, ROOT)
        if owner_dir is not None:
            path = raw.resolve()
            for parent in (path, *path.parents):
                if parent == owner_dir:
                    break
                if (parent / "Cargo.toml").is_file():
                    raise RuntimeError(f"Cargo output belongs to another workspace: {path}")
            return path
    path = Path(value).resolve()
    if path == ROOT or not path.is_relative_to(ROOT) or any(
        (parent / ".git").exists() for parent in (path, *path.parents) if ROOT in parent.parents
    ):
        raise RuntimeError(f"Cargo output is outside this checkout: {path}")
    for parent in (path, *path.parents):
        if parent == ROOT:
            break
        manifest = parent / "Cargo.toml"
        if manifest.is_file():
            workspace = output(["cargo", "locate-project", "--workspace", "--manifest-path", str(manifest),
                                "--message-format", "plain"], cwd=parent)
            if Path(workspace).resolve().parent != ROOT:
                raise RuntimeError(f"Cargo output belongs to another workspace: {path} ({workspace})")
            break
    return path


def binary_artifact(manifest: Path, name: str, environment: dict, *args: str) -> Path:
    command = ["cargo", "build", "--locked", "--manifest-path", str(manifest),
               "--bin", name, "--message-format=json-render-diagnostics", *args]
    messages = output(command, cwd=manifest.parent, env=environment)
    binaries = [Path(m["executable"]) for line in messages.splitlines()
                if (m := json.loads(line))["reason"] == "compiler-artifact"
                and m["executable"] and m["target"]["name"] == name
                and Path(m["manifest_path"]).resolve() == manifest]
    if len(binaries) != 1 or not binaries[0].is_file():
        raise RuntimeError(f"Cargo did not report the expected executable: {name}")
    return binaries[0]


def build_generator(origin: dict, environment: dict, *, ohos: bool = False) -> Path:
    env = dict(environment)
    target = owned_target(env["CARGO_TARGET_DIR"])
    for key in ("CARGO_TARGET_DIR", "CARGO_BUILD_TARGET_DIR", "CARGO_BUILD_BUILD_DIR"):
        env.pop(key, None)
    manifest = Path(origin["generator_manifest"])
    args = []
    if origin["platform_source"]:
        # Keep builds from immutable Cargo Git sources in the consumer checkout.
        directory = owned_target(target / "binding-cache/generator" / origin["platform"]["revision"])
        args = ["--target-dir", str(directory)]
        env["CARGO_BUILD_BUILD_DIR"] = str(directory)
    if ohos:
        args.extend(["--features", "ohos"])
    return binary_artifact(manifest, "weft-bindgen", env, *args)


def unique(data: dict, name: str) -> dict:
    matches = [package for package in data["packages"] if package["name"] == name]
    if len(matches) != 1:
        raise RuntimeError(f"{name} 必须有且仅有一份依赖，实际为 {len(matches)}")
    return matches[0]


APPLE_BINDING_FEATURE = "apple-bindings"
APPLE_MEDIA_TYPES = (
    "TroveMetalPresenter", "TroveDisplayCriteria", "MediaRenderReport",
    "TroveMediaBrowser", "TroveMediaPairing", "TroveNasImports", "NasImportPage",
    "TroveMediaPreview", "TroveMediaIndex", "TroveOnlinePlayback", "TroveSubscriptions",
    "TroveOfflineDownload", "TroveMediaCandidate", "TroveCommentMatch",
)
APPLE_MEDIA_DTS_SYMBOLS = (*APPLE_MEDIA_TYPES, "onlineMedia", "revokeOnlineMedia", "pairedImports")
NODE_FEATURES = ("native-file-bindings", "owned-byte-bindings")
REQUIRED_NATIVE_FILE_DTS_SYMBOLS = (
    "connectDaemon",
    "openExisting",
    "initializeLocal",
    "openPortableManagementUnix",
    "openFile",
)
REQUIRED_OWNED_BYTE_DTS_SYMBOLS = ("copyBytes",)
FORBIDDEN_DTS_SYMBOLS = ("copyInto", *APPLE_MEDIA_DTS_SYMBOLS)
REQUIRED_NATIVE_NODE_RS_SYMBOLS = ("connect_daemon", "copy_bytes")
FORBIDDEN_NATIVE_NODE_RS_SYMBOLS = (
    "copy_into", *APPLE_MEDIA_TYPES, "online_media", "revoke_online_media", "paired_imports",
)


def check_smoke_exports(source: str, smoke: bool) -> None:
    """A feature plan alone does not prove the generated API surface."""
    for symbol in ("uiSmokeObserveJson", "seedUiSmokeOpfs", "startUiSmokeRecording", "finishUiSmokeRecording"):
        if (symbol in source) != smoke:
            raise RuntimeError(f"Unexpected UI smoke feature surface: {symbol} (ui-smoke={smoke})")


def verify_node_exports(package: Path, *, smoke: bool) -> None:
    """Prove `native-file-bindings` and `owned-byte-bindings` were actually compiled into outputs."""
    dts_path = package / "src/ffi/components/trove_ffi/index.d.ts"
    dts = dts_path.read_text()
    check_smoke_exports(dts, smoke)
    missing_native = [sym for sym in REQUIRED_NATIVE_FILE_DTS_SYMBOLS if sym not in dts]
    if missing_native:
        raise RuntimeError(
            "Generated trove_ffi TypeScript declarations lack native-file-bindings exports: "
            + ", ".join(missing_native)
        )
    missing_owned = [sym for sym in REQUIRED_OWNED_BYTE_DTS_SYMBOLS if sym not in dts]
    if missing_owned:
        raise RuntimeError(
            "Generated trove_ffi TypeScript declarations lack owned-byte-bindings exports: "
            + ", ".join(missing_owned)
        )
    forbidden_dts = [sym for sym in FORBIDDEN_DTS_SYMBOLS if sym in dts]
    if forbidden_dts:
        raise RuntimeError(
            "Generated trove_ffi TypeScript declarations unexpectedly contain unsupported exports: "
            + ", ".join(forbidden_dts)
        )

    node_rs = (package / "native/node.rs").read_text()
    missing_rs = [sym for sym in REQUIRED_NATIVE_NODE_RS_SYMBOLS if sym not in node_rs]
    if missing_rs:
        raise RuntimeError(
            "Generated native/node.rs adapter lacks required feature-gated N-API symbols: "
            + ", ".join(missing_rs)
        )
    forbidden_rs = [sym for sym in FORBIDDEN_NATIVE_NODE_RS_SYMBOLS if sym in node_rs]
    if forbidden_rs:
        raise RuntimeError(
            "Generated native/node.rs adapter unexpectedly contains unsupported symbols: "
            + ", ".join(forbidden_rs)
        )


def digest(path: Path) -> str:
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def hashes(root: Path) -> dict[str, str]:
    return {str(path.relative_to(root)): digest(path)
            for path in sorted(root.rglob("*")) if path.is_file()}


def hashes_excluding_target(root: Path) -> dict[str, str]:
    """Hash regular files under root while skipping Cargo target/VCS dirs and rejecting symlinks."""
    if root.is_symlink():
        raise RuntimeError(f"Symlinked source input is not supported: {root}")
    base = root.resolve(strict=True)
    result: dict[str, str] = {}
    for current, dirs, names in os.walk(base, followlinks=False):
        current_path = Path(current)
        kept_dirs: list[str] = []
        for dname in sorted(dirs):
            candidate = current_path / dname
            rel = candidate.relative_to(base).as_posix()
            if candidate.is_symlink():
                raise RuntimeError(f"Symlinked source input is not supported: {rel}")
            if dname in ("target", ".artifacts", ".git"):
                continue
            kept_dirs.append(dname)
        dirs[:] = kept_dirs
        for name in sorted(names):
            candidate = current_path / name
            rel = candidate.relative_to(base).as_posix()
            info = candidate.lstat()
            if stat.S_ISLNK(info.st_mode):
                raise RuntimeError(f"Symlinked source input is not supported: {rel}")
            if not stat.S_ISREG(info.st_mode):
                raise RuntimeError(f"Unsupported source input type: {rel}")
            if name == ".DS_Store":
                continue
            result[rel] = digest(candidate)
    return dict(sorted(result.items()))


def checkout(root: Path) -> dict:
    diff = output(["git", "diff", "--binary", "HEAD", "--"], root)
    untracked = output(["git", "ls-files", "--others", "--exclude-standard", "-z"], root)
    return {"root": str(root), "revision": output(["git", "rev-parse", "HEAD"], root),
            "status": output(["git", "status", "--porcelain"], root),
            "diff_sha256": hashlib.sha256(diff.encode()).hexdigest(),
            "untracked_sha256": {name: digest(root / name) for name in untracked.split("\0")
                                  if name and (root / name).is_file()}}


def runtime_sources(data: dict, platform: Path) -> dict[str, str]:
    deps = tomllib.loads((platform / "Cargo.toml").read_text())["workspace"]["dependencies"]
    linked = unique(data, "weft-core")["source"] is None
    if linked:
        manifest = (ROOT / "Cargo.toml").read_text()
        _, begin, block = manifest.partition("# BEGIN Managed by tools/workspace.py dev-link; do not commit.")
        block, end, _ = block.partition("# END Managed by tools/workspace.py dev-link; do not commit.")
        if not begin or not end or platform != ROOT.parent / "weft":
            raise RuntimeError("Local Weft sources require the workspace dev-link command")
        patches = tomllib.loads(block).get("patch", {})
    selected = {}
    for name in ("rust-runtime", "rust-state"):
        url = f"https://github.com/EverglowStudio/{name}.git"
        pin = deps[name]
        rev = pin.get("rev", "")
        package = unique(data, name)
        if pin.get("git") != url or not re.fullmatch("[0-9a-f]{40}", rev):
            raise RuntimeError(f"Weft must pin a public Git revision for {name}")
        if linked:
            entry = patches.get(url, {}).get(name)
            if (entry != {"path": f"../weft/{name}"} or package["source"] is not None
                    or Path(package["manifest_path"]).resolve() != platform / name / "Cargo.toml"):
                raise RuntimeError(f"{name} must use the local Weft submodule during dev-link")
        elif package["source"] != f"git+{url}?rev={rev}#{rev}":
            raise RuntimeError(f"{name} must match the public Git revision pinned by Weft")
        selected[name] = package["id"]
    return selected


def sources(offline: bool = False) -> dict:
    data = metadata(ROOT / "Cargo.toml", offline)
    for key in ("target_directory", "build_directory"):
        owned_target(data[key])
    platform = unique(data, "weft-core")
    root = Path(platform["manifest_path"]).resolve().parents[2]
    source = platform["source"]
    for name in ("weft-core", "weft-storage", "weft-ui", "weft-media", "weft-archive"):
        package = unique(data, name)
        if (Path(package["manifest_path"]).resolve() != root / "crates" / name / "Cargo.toml"
                or package["source"] != source):
            raise RuntimeError("Weft crates 必须使用同一实际源码")
    for name in ("weft-liberika", "erika"):
        package = unique(data, name)
        path = Path(package["manifest_path"]).resolve()
        if package["source"] != source or not path.is_relative_to(root):
            raise RuntimeError(f"{name} 必须来自实际 Weft 源码")
    runtime = runtime_sources(data, root)
    platform_git = checkout(root)
    if source is None:
        # A dirty gitlink does not distinguish successive edits inside a submodule.
        platform_git["libraries"] = {name: checkout(root / name) for name in runtime}
    else:
        match = re.fullmatch(r"git\+https://github.com/EverglowStudio/weft\.git\?rev=([0-9a-f]{40})#\1", source)
        if not match or platform_git["revision"] != match[1]:
            raise RuntimeError("Weft Git 来源必须固定完整实际 revision")

    fork = (root / "uniffi-rs").resolve()
    fork_git = checkout(fork)
    gitlink = output(["git", "ls-tree", "HEAD", "--", "uniffi-rs"], root).split()
    if len(gitlink) != 4 or gitlink[:2] != ["160000", "commit"]:
        raise RuntimeError("实际 Weft 来源缺少 UniFFI gitlink")
    if source is not None and fork_git["revision"] != gitlink[2]:
        raise RuntimeError("固定 Weft 的 UniFFI checkout 与 gitlink 不符")
    runtime_names = ("uniffi", "uniffi_core", "uniffi_macros", "uniffi_pipeline")
    for name in runtime_names:
        package = unique(data, name)
        if (Path(package["manifest_path"]).resolve() != fork / name / "Cargo.toml"
                or package["source"] != source):
            raise RuntimeError(f"{name} 未使用实际 Weft 的 UniFFI 源码")

    manifest = root / "tools/weft-bindgen/Cargo.toml"
    generator = metadata(manifest, offline)
    tool = unique(generator, "weft-bindgen")
    if (Path(tool["manifest_path"]).resolve() != manifest or tool["source"] is not None
            or generator["workspace_members"] != [tool["id"]]):
        raise RuntimeError("生成器必须来自实际 Weft 的独立工具 workspace")
    for name in (*runtime_names, "uniffi_bindgen", "uniffi_bindgen_javascript"):
        package = unique(generator, name)
        if (Path(package["manifest_path"]).resolve() != fork / name / "Cargo.toml"
                or package["source"] is not None):
            raise RuntimeError(f"生成器 {name} 与运行时源码不一致")
    inputs: dict[str, str] = {}
    for name in ("Cargo.toml", "Cargo.lock", "rust-toolchain.toml", ".cargo/config.toml", ".cargo/config"):
        candidate = ROOT / name
        if candidate.is_symlink():
            raise RuntimeError(f"Symlinked source input is not supported: {name}")
        if candidate.is_file():
            inputs[name] = digest(candidate)
    crates_dir = ROOT / "crates"
    if crates_dir.is_symlink():
        raise RuntimeError("Symlinked source input is not supported: crates")
    if crates_dir.is_dir():
        for crate in sorted(crates_dir.iterdir()):
            if crate.is_symlink():
                raise RuntimeError(f"Symlinked source input is not supported: crates/{crate.name}")
            if crate.is_dir():
                inputs.update({f"crates/{crate.name}/{path}": value
                               for path, value in hashes_excluding_target(crate).items()})
    for extra in ("browser-helper/receiver", "proto"):
        directory = ROOT / extra
        if directory.is_symlink():
            raise RuntimeError(f"Symlinked source input is not supported: {extra}")
        if directory.is_dir():
            inputs.update({f"{extra}/{path}": value
                           for path, value in hashes_excluding_target(directory).items()})
    return {"trove": {"root": str(ROOT), "revision": output(["git", "rev-parse", "HEAD"])}, "platform": platform_git, "platform_source": source,
            "uniffi": fork_git, "uniffi_gitlink": gitlink[2], "runtime": runtime,
            "generator_manifest": str(manifest), "generator_lock": digest(manifest.with_name("Cargo.lock")),
            "cargo_target_directory": data["target_directory"], "trove_inputs": inputs}


def binding_sources(entrypoint: str, offline: bool) -> dict:
    origin = sources(offline)
    for name in (f"tools/{Path(entrypoint).name}", "tools/apple_sources.py"):
        path = ROOT / name
        if path.is_symlink() or not path.is_file():
            raise RuntimeError(f"缺少正式生成脚本或使用了符号链接：{name}")
        origin["trove_inputs"][name] = digest(path)
    return origin


def binding_check_inputs(origin: dict) -> dict:
    # Keep the build commit in evidence, but compare the actual inputs across UI commits.
    if not isinstance(origin, dict) or not isinstance(origin.get("trove"), dict):
        raise RuntimeError("Missing Trove binding sources")
    trove = origin["trove"].copy()
    revision = trove.pop("revision", None)
    if not isinstance(revision, str) or not re.fullmatch(r"[0-9a-f]{40}", revision):
        raise RuntimeError("Trove revision 必须是完整的 Git SHA")
    return origin | {"trove": trove}


def _strip_checkout_root(info: dict) -> dict:
    cleaned = {k: v for k, v in info.items() if k != "root"}
    if isinstance(cleaned.get("libraries"), dict):
        cleaned["libraries"] = {
            name: _strip_checkout_root(lib) if isinstance(lib, dict) else lib
            for name, lib in sorted(cleaned["libraries"].items())
        }
    return cleaned


def _normalize_runtime(facts: dict) -> dict[str, str]:
    runtime = facts.get("runtime") or {}
    if facts.get("platform_source") is not None:
        return dict(runtime)
    platform_root = str(Path(facts["platform"]["root"]).resolve())
    checkout_root = str(ROOT.resolve())
    normalized = {}
    for name, package_id in runtime.items():
        value = str(package_id).replace(platform_root, "<platform>").replace(checkout_root, "<root>")
        normalized[name] = value
    return normalized


def toolchain_identity(targets: list[str] | tuple[str, ...], env: dict[str, str]) -> dict:
    """Capture path-independent compiler and Apple SDK versions affecting binding output."""
    info: dict[str, object] = {
        "host_arch": platform.machine(),
        "rustc": output(["rustc", "-vV"], env=env),
        "cargo": output(["cargo", "-Vv"], env=env),
    }
    if sys.platform == "darwin" and "wasm32-unknown-unknown" not in targets:
        info["swiftc"] = output(["xcrun", "swiftc", "--version"], env=env)
        host = dict(env)
        if "PKG_CONFIG_PATH_aarch64-apple-darwin" in env:
            host["PKG_CONFIG_PATH"] = env["PKG_CONFIG_PATH_aarch64-apple-darwin"]
        info["host_ffmpeg"] = output(["pkg-config", "--modversion", "libavcodec", "libavutil", "libavformat",
                                      "libavdevice", "libavfilter", "libswresample", "libswscale"], env=host)
        sdks = sorted({"macosx", *(TARGET_SDKS[target] for target in targets)})
        info["sdks"] = {sdk: output(["xcrun", "--sdk", sdk, "--show-sdk-version"], env=env) for sdk in sdks}
    return info


def _cargo_config_digests(start: Path, cargo_home: Path) -> list[str]:
    """Hash effective Cargo config files in precedence order without recording absolute paths."""
    resolved_start = start.resolve()
    candidates: list[Path] = []
    for directory in (resolved_start, *resolved_start.parents):
        candidates.append(directory / ".cargo/config.toml")
        candidates.append(directory / ".cargo/config")
    candidates.append(cargo_home / "config.toml")
    candidates.append(cargo_home / "config")
    seen: set[Path] = set()
    digests: list[str] = []
    for cfg in candidates:
        if not cfg.exists() and not cfg.is_symlink():
            continue
        if cfg.is_symlink() and not cfg.exists():
            raise RuntimeError(f"Broken Cargo config symlink: {cfg}")
        real = cfg.resolve()
        if real in seen or not real.is_file():
            continue
        seen.add(real)
        digests.append(digest(real))
    return digests


def effective_cargo_configs(generator_dir: Path, env: dict[str, str]) -> dict[str, list[str]]:
    raw_home = env.get("CARGO_HOME")
    if raw_home:
        cargo_home = (ROOT / raw_home).expanduser().resolve() if not Path(raw_home).expanduser().is_absolute() else Path(raw_home).expanduser().resolve()
    else:
        cargo_home = (Path(env.get("HOME") or Path.home()) / ".cargo").expanduser().resolve()
    consumer_start = ROOT / "crates/trove-ffi" if (ROOT / "crates/trove-ffi").is_dir() else ROOT
    return {
        "consumer": _cargo_config_digests(consumer_start, cargo_home),
        "generator": _cargo_config_digests(generator_dir, cargo_home),
    }


def shareable_cache_identity(
    facts: dict,
    targets: list[str] | tuple[str, ...],
    env: dict[str, str],
    *,
    profile: str = "release",
    cargo_features: tuple[str, ...] = (APPLE_BINDING_FEATURE,),
) -> dict:
    """Build a path-independent cache identity decoupled from checkout and target paths."""
    generator_dir = Path(facts["generator_manifest"]).resolve().parent
    build_env = {
        key: value for key, value in sorted(env.items())
        if key not in _CACHE_ENV_EXCLUDE and (
            key in _CACHE_ENV_EXACT or key.startswith(_CACHE_ENV_PREFIXES)
            or (profile == "debug" and key.startswith("CARGO_PROFILE_DEV_"))
        )
    }
    return {
        "schema": 1,
        "platform": _strip_checkout_root(facts["platform"]),
        "platform_source": facts["platform_source"],
        "uniffi": _strip_checkout_root(facts["uniffi"]),
        "uniffi_gitlink": facts["uniffi_gitlink"],
        "runtime": _normalize_runtime(facts),
        "generator_lock": facts["generator_lock"],
        "generator_inputs": hashes_excluding_target(generator_dir),
        "trove_inputs": facts["trove_inputs"],
        "cargo_configs": effective_cargo_configs(generator_dir, env),
        "targets": sorted(targets),
        "profile": profile,
        "crate": "trove_ffi",
        "cargo_features": list(cargo_features),
        "toolchain": toolchain_identity(targets, env),
        "build_env": build_env,
    }


def _json_sha256(value: object) -> str:
    payload = json.dumps(value, sort_keys=True, separators=(",", ":")).encode()
    return hashlib.sha256(payload).hexdigest()


def shareable_cache_key(identity: dict) -> str:
    return _json_sha256(identity)


def default_apple_cache_dir(env: dict[str, str] | None = None) -> Path:
    source = os.environ if env is None else env
    if override := source.get("TROVE_APPLE_BINDINGS_CACHE_DIR"):
        return Path(override).expanduser().resolve()
    if xdg := source.get("XDG_CACHE_HOME"):
        return Path(xdg).expanduser().resolve() / "trove/apple-bindings"
    home = Path(source.get("HOME") or Path.home()).expanduser().resolve()
    return home / ".cache/trove/apple-bindings"


def default_apple_provenance_dir(env: dict[str, str] | None = None) -> Path:
    """Independent private state directory sealing verified cold-built binding digests."""
    source = os.environ if env is None else env
    if override := source.get("TROVE_APPLE_BINDINGS_PROVENANCE_DIR"):
        return Path(override).expanduser().resolve()
    if xdg_state := source.get("XDG_STATE_HOME"):
        return Path(xdg_state).expanduser().resolve() / "trove/apple-bindings-provenance"
    home = Path(source.get("HOME") or Path.home()).expanduser().resolve()
    return home / ".local/state/trove/apple-bindings-provenance"


def default_web_cache_dirs() -> tuple[Path, Path]:
    cache = Path(os.environ.get("XDG_CACHE_HOME") or Path.home() / ".cache")
    state = Path(os.environ.get("XDG_STATE_HOME") or Path.home() / ".local/state")
    return (Path(os.environ.get("TROVE_WEB_BINDINGS_CACHE_DIR") or cache / "trove/web-bindings").expanduser(),
            Path(os.environ.get("TROVE_WEB_BINDINGS_PROVENANCE_DIR") or state / "trove/web-bindings-provenance").expanduser())


def _ensure_private_dir(path: Path, *, strict_mode: bool = False, create: bool = True) -> Path:
    created = False
    if create and not path.exists() and not path.is_symlink():
        path.mkdir(parents=True, mode=0o700, exist_ok=True)
        created = True
    if path.is_symlink():
        raise RuntimeError(f"Refusing symlink directory: {path}")
    if created:
        os.chmod(path, 0o700)
    info = path.lstat()
    forbidden = 0o077 if strict_mode else 0o022
    if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.geteuid() or info.st_mode & forbidden:
        raise RuntimeError(f"Unsafe directory permissions or owner: {path}")
    return path


def _require_separate_provenance(cache_dir: Path, provenance_dir: Path) -> None:
    cache_real = cache_dir.expanduser().resolve()
    prov_real = provenance_dir.expanduser().resolve()
    if prov_real == cache_real or prov_real.is_relative_to(cache_real) or cache_real.is_relative_to(prov_real):
        raise RuntimeError("Provenance directory must be separate from cache directory")


def _strip_group_other_write(root: Path) -> None:
    for current, dirs, names in os.walk(root, followlinks=False):
        current_path = Path(current)
        os.chmod(current_path, stat.S_IMODE(current_path.lstat().st_mode) & ~0o022)
        for name in (*dirs, *names):
            candidate = current_path / name
            info = candidate.lstat()
            if not stat.S_ISLNK(info.st_mode) and info.st_mode & 0o022:
                os.chmod(candidate, stat.S_IMODE(info.st_mode) & ~0o022)


def _bundle_inventory(root: Path, *, require_single_link: bool = False) -> tuple[dict[str, dict], dict[str, str], list[str]]:
    """Inventory every regular file, directory, and contained relative symlink with zero exclusions."""
    base = root.resolve(strict=True)
    if root.is_symlink() or not root.is_dir():
        raise RuntimeError(f"Invalid binding bundle directory: {root}")
    if require_single_link:
        _ensure_private_dir(root, create=False)

    def unreadable(error):
        raise error

    files: dict[str, dict] = {}
    symlinks: dict[str, str] = {}
    directories: list[str] = []
    for current, dirs, names in os.walk(base, followlinks=False, onerror=unreadable):
        current_path = Path(current)
        real_dirs: list[str] = []
        for dname in sorted(dirs):
            candidate = current_path / dname
            if candidate.is_symlink():
                names.append(dname)
            else:
                if require_single_link:
                    dinfo = candidate.lstat()
                    if dinfo.st_uid != os.geteuid() or dinfo.st_mode & 0o022:
                        raise RuntimeError(f"Unsafe cached binding directory: {candidate.relative_to(base).as_posix()}")
                directories.append(candidate.relative_to(base).as_posix())
                real_dirs.append(dname)
        dirs[:] = real_dirs
        for name in sorted(names):
            candidate = current_path / name
            rel = candidate.relative_to(base).as_posix()
            info = candidate.lstat()
            if stat.S_ISLNK(info.st_mode):
                target = os.readlink(candidate)
                if Path(target).is_absolute():
                    raise RuntimeError(f"Absolute symlink in binding bundle: {rel}")
                resolved = (candidate.parent / target).resolve(strict=True)
                if not resolved.is_relative_to(base):
                    raise RuntimeError(f"Escaping symlink in binding bundle: {rel}")
                symlinks[rel] = target
            elif stat.S_ISREG(info.st_mode):
                if require_single_link and (
                    info.st_nlink != 1 or info.st_uid != os.geteuid() or info.st_mode & 0o022
                ):
                    raise RuntimeError(f"Unsafe cached binding file: {rel}")
                files[rel] = {"sha256": digest(candidate), "mode": stat.S_IMODE(info.st_mode)}
            else:
                raise RuntimeError(f"Unsupported file type in binding bundle: {rel}")
    return dict(sorted(files.items())), dict(sorted(symlinks.items())), sorted(directories)


def _open_lock_fd(locks_dir: Path, name: str, *, strict_mode: bool = False, create: bool = True) -> int:
    lock_path = locks_dir / name
    flags = os.O_RDWR | os.O_NOFOLLOW | (os.O_CREAT if create else 0)
    fd = os.open(lock_path, flags, 0o600)
    try:
        info = os.fstat(fd)
        forbidden = 0o077 if strict_mode else 0o022
        if not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid() or info.st_mode & forbidden:
            raise RuntimeError(f"Unsafe lock file: {lock_path}")
        return fd
    except Exception:
        os.close(fd)
        raise


@contextmanager
def checkout_bindings_lock(out_dir: Path, *, exclusive: bool = True):
    """Serialize checkout-local OUT/bindings and bindings.json mutations."""
    out_dir.mkdir(parents=True, exist_ok=True)
    if out_dir.is_symlink():
        raise RuntimeError(f"Refusing symlink bindings output directory: {out_dir}")
    fd = _open_lock_fd(out_dir, ".bindings.lock")
    try:
        fcntl.flock(fd, fcntl.LOCK_EX if exclusive else fcntl.LOCK_SH)
        yield
    finally:
        os.close(fd)


def atomic_replace_dir(staged: Path, dest: Path) -> None:
    """Atomically publish staged into dest with zero active-directory gap on macOS."""
    if dest.is_symlink():
        raise RuntimeError(f"Refusing symlink bindings destination: {dest}")
    if not dest.exists():
        staged.rename(dest)
        return
    if sys.platform == "darwin":
        libc = ctypes.CDLL(None, use_errno=True)
        rc = libc.renamex_np(os.fsencode(staged), os.fsencode(dest), ctypes.c_uint(_RENAME_SWAP))
        if rc == 0:
            shutil.rmtree(staged, ignore_errors=True)
            return
        err = ctypes.get_errno()
        if err not in (errno.ENOTSUP, errno.EINVAL, errno.EXDEV):
            raise OSError(err, os.strerror(err), str(staged), None, str(dest))
    backup = dest.parent / f".old-{dest.name}-{os.getpid()}-{os.urandom(4).hex()}"
    dest.rename(backup)
    try:
        staged.rename(dest)
    except OSError:
        if backup.exists() and not dest.exists():
            backup.rename(dest)
        raise
    shutil.rmtree(backup, ignore_errors=True)


def _ignore_real_swiftpm_dir(directory: str, names: list[str]) -> set[str]:
    ignored: set[str] = set()
    if ".swiftpm" in names:
        candidate = Path(directory) / ".swiftpm"
        if not candidate.is_symlink() and candidate.is_dir():
            ignored.add(".swiftpm")
    return ignored


def _provenance_digest(files: dict, symlinks: dict, directories: list[str]) -> str:
    return _json_sha256({"files": files, "symlinks": symlinks, "dirs": directories})


@contextmanager
def _cache_write_locks(cache_dir: Path, prov_dir: Path, key: str, *, pruning: bool = False):
    """Lock the package and its independent record in the same order for publication and eviction."""
    with ExitStack() as stack:
        for root, strict in ((cache_dir, False), (prov_dir, True)):
            _ensure_private_dir(root, strict_mode=strict, create=not pruning)
            locks = _ensure_private_dir(root / "locks", strict_mode=strict, create=not pruning)
            fd = _open_lock_fd(locks, f"{key}.lock", strict_mode=strict, create=not pruning)
            stack.callback(os.close, fd)
            fcntl.flock(fd, fcntl.LOCK_EX | (fcntl.LOCK_NB if pruning else 0))
        yield


def _write_provenance(provenance_dir: Path, cache_key: str, record: dict) -> None:
    tmp_fd, tmp_name = tempfile.mkstemp(prefix=f".prov-{cache_key[:12]}-", dir=provenance_dir)
    try:
        with os.fdopen(tmp_fd, "w", encoding="utf-8") as handle:
            os.fchmod(handle.fileno(), 0o600)
            handle.write(json.dumps(record, indent=2, sort_keys=True) + "\n")
            handle.flush()
            os.fsync(handle.fileno())
        os.link(tmp_name, provenance_dir / f"{cache_key}.json")
    finally:
        Path(tmp_name).unlink(missing_ok=True)


def _read_provenance(provenance_dir: Path, cache_key: str, targets: list[str] | tuple[str, ...] | None) -> dict:
    _ensure_private_dir(provenance_dir, strict_mode=True, create=False)
    path = provenance_dir / f"{cache_key}.json"
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    except FileNotFoundError as exc:
        raise RuntimeError("missing_provenance") from exc
    try:
        info = os.fstat(fd)
        if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid()
                or info.st_nlink != 1 or info.st_mode & 0o077):
            raise RuntimeError("unsafe_provenance")
        stream = os.fdopen(fd, "rb")
        fd = -1
        with stream:
            raw = stream.read()
    finally:
        if fd >= 0:
            os.close(fd)
    record = json.loads(raw.decode("utf-8"))
    if (not isinstance(record, dict) or record.get("schema") != 1
            or set(record) != {"schema", "cache_key", "targets", "inventory_sha256",
                               "artifacts_sha256", "libraries_sha256", "generator_sha256"}
            or record.get("cache_key") != cache_key
            or not isinstance(record["targets"], list) or not record["targets"]
            or not all(isinstance(target, str) for target in record["targets"])
            or (targets is not None and record["targets"] != sorted(targets))
            or not isinstance(record.get("inventory_sha256"), str)
            or not _CACHE_KEY_RE.fullmatch(record["inventory_sha256"])
            or not isinstance(record.get("artifacts_sha256"), str)
            or not _CACHE_KEY_RE.fullmatch(record["artifacts_sha256"])
            or not isinstance(record.get("libraries_sha256"), str)
            or not _CACHE_KEY_RE.fullmatch(record["libraries_sha256"])
            or not isinstance(record.get("generator_sha256"), str)
            or not _CACHE_KEY_RE.fullmatch(record["generator_sha256"])):
        raise RuntimeError("invalid_provenance")
    return record


def verify_apple_bindings_cache_entry(
    entry_dir: Path,
    cache_key: str,
    targets: list[str] | tuple[str, ...],
    *,
    provenance: dict | None = None,
) -> dict:
    if not _CACHE_KEY_RE.fullmatch(cache_key):
        raise RuntimeError("Invalid cache key")
    if entry_dir.is_symlink() or not entry_dir.is_dir():
        raise RuntimeError("Invalid cache entry directory")
    if {child.name for child in entry_dir.iterdir()} != {"entry.json", "bindings"}:
        raise RuntimeError("Unexpected cache entry contents")
    dir_info = entry_dir.lstat()
    if dir_info.st_uid != os.geteuid() or dir_info.st_mode & 0o022:
        raise RuntimeError("Unsafe cache entry ownership or permissions")
    meta_path = entry_dir / "entry.json"
    meta_info = meta_path.lstat()
    if (meta_path.is_symlink() or not stat.S_ISREG(meta_info.st_mode)
            or meta_info.st_nlink != 1 or meta_info.st_uid != os.geteuid() or meta_info.st_mode & 0o022):
        raise RuntimeError("Unsafe cache entry metadata")
    entry = json.loads(meta_path.read_text(encoding="utf-8"))
    if (not isinstance(entry, dict) or entry.get("schema") != 1
            or set(entry) != {"schema", "cache_key", "cache_identity", "targets", "artifacts_sha256", "libraries",
                              "files", "symlinks", "dirs", "generator_sha256"}
            or entry.get("cache_key") != cache_key
            or not isinstance(entry["cache_identity"], dict) or shareable_cache_key(entry["cache_identity"]) != cache_key
            or entry.get("targets") != sorted(targets)
            or not isinstance(entry.get("files"), dict)
            or not isinstance(entry.get("symlinks"), dict)
            or not isinstance(entry.get("dirs"), list)
            or not isinstance(entry.get("artifacts_sha256"), dict)
            or not isinstance(entry.get("libraries"), list)
            or not isinstance(entry.get("generator_sha256"), str)):
        raise RuntimeError("Cache entry metadata mismatch")
    files, symlinks, directories = _bundle_inventory(entry_dir / "bindings", require_single_link=True)
    if files != entry["files"] or symlinks != entry["symlinks"] or directories != entry["dirs"]:
        raise RuntimeError("Cached binding files, directories, or symlinks mismatch")
    if provenance is not None:
        if (_provenance_digest(files, symlinks, directories) != provenance["inventory_sha256"]
                or _json_sha256(entry["artifacts_sha256"]) != provenance["artifacts_sha256"]
                or _json_sha256(entry["libraries"]) != provenance["libraries_sha256"]
                or entry["generator_sha256"] != provenance["generator_sha256"]):
            raise RuntimeError("provenance_mismatch")
    return entry


def store_apple_bindings_cache(
    cache_dir: Path,
    cache_key: str,
    identity: dict,
    targets: list[str] | tuple[str, ...],
    bindings_dir: Path,
    artifacts: dict,
    generator_sha256: str,
    *,
    provenance_dir: Path | None = None,
) -> Path | None:
    return store_bindings_cache(cache_dir, cache_key, identity, targets, bindings_dir, artifacts, generator_sha256,
                                provenance_dir=provenance_dir, ignore=_ignore_real_swiftpm_dir)


def store_bindings_cache(cache_dir: Path, cache_key: str, identity: dict, targets, bindings_dir: Path,
                         artifacts: dict, generator_sha256: str, *, provenance_dir: Path, ignore=None) -> Path | None:
    """Publish a new entry only. Maintenance owns eviction and checks protected references."""
    if not _CACHE_KEY_RE.fullmatch(cache_key):
        raise RuntimeError("Invalid cache key")
    prov_dir = default_apple_provenance_dir() if provenance_dir is None else provenance_dir
    _require_separate_provenance(cache_dir, prov_dir)
    _ensure_private_dir(cache_dir)
    entries_dir = _ensure_private_dir(cache_dir / "entries")
    locks_dir = _ensure_private_dir(cache_dir / "locks")
    os.chmod(cache_dir, 0o700)
    os.chmod(entries_dir, 0o700)
    os.chmod(locks_dir, 0o700)

    stage = Path(tempfile.mkdtemp(prefix=f".stage-{cache_key[:12]}-", dir=entries_dir))
    os.chmod(stage, 0o700)
    try:
        shutil.copytree(
            bindings_dir,
            stage / "bindings",
            symlinks=True,
            ignore=ignore,
        )
        _strip_group_other_write(stage / "bindings")
        files, symlinks, directories = _bundle_inventory(stage / "bindings", require_single_link=True)
        entry = {
            "schema": 1,
            "cache_key": cache_key,
            "cache_identity": identity,
            "targets": sorted(targets),
            "artifacts_sha256": artifacts["sha256"],
            "libraries": artifacts["libraries"],
            "files": files,
            "symlinks": symlinks,
            "dirs": directories,
            "generator_sha256": generator_sha256,
        }
        provenance = {
            "schema": 1,
            "cache_key": cache_key,
            "targets": sorted(targets),
            "inventory_sha256": _provenance_digest(files, symlinks, directories),
            "artifacts_sha256": _json_sha256(artifacts["sha256"]),
            "libraries_sha256": _json_sha256(artifacts["libraries"]),
            "generator_sha256": generator_sha256,
        }
        meta_path = stage / "entry.json"
        meta_path.write_text(json.dumps(entry, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        os.chmod(meta_path, 0o600)
        verify_apple_bindings_cache_entry(stage, cache_key, targets, provenance=provenance)

        with _cache_write_locks(cache_dir, prov_dir, cache_key):
            target = entries_dir / cache_key
            if os.path.lexists(target) or os.path.lexists(prov_dir / f"{cache_key}.json"):
                return None
            stage.rename(target)
            stage = None
            _write_provenance(prov_dir, cache_key, provenance)
            return target
    finally:
        if stage is not None and stage.exists():
            shutil.rmtree(stage, ignore_errors=True)


def _dir_allocated_bytes(root: Path) -> int:
    total = 0
    pending = [root]
    while pending:
        node = pending.pop()
        try:
            info = node.lstat()
        except OSError:
            continue
        if stat.S_ISDIR(info.st_mode):
            try:
                pending.extend(node.iterdir())
            except OSError:
                pass
        else:
            total += info.st_blocks * 512
    return total


def prune_apple_bindings_cache(
    cache_dir: Path,
    *,
    keep_entries: int = 3,
    max_bytes: int = 2 * 1024 ** 3,
    provenance_dir: Path | None = None,
    apply: bool = False,
    is_protected=None,
) -> dict:
    """Evict only independently verified packages through the maintenance caller's pin checks."""
    entries_dir = cache_dir / "entries"
    prov_dir = default_apple_provenance_dir() if provenance_dir is None else provenance_dir

    def protected(path):
        return is_protected is not None and (is_protected(path) or is_protected(prov_dir / f"{path.name}.json"))

    result = {
        "cache_dir": str(cache_dir),
        "dry_run": not apply,
        "kept": [],
        "removable": [],
        "removed": [],
        "busy": [],
        "skipped": [],
    }
    if not entries_dir.is_dir() or entries_dir.is_symlink():
        return result
    candidates: list[tuple[int, str, Path, int, int, int, int]] = []
    for child in sorted(entries_dir.iterdir()):
        name = child.name
        if name.startswith((".stage-", ".stale-")) or child.is_symlink() or not child.is_dir():
            result["skipped"].append({"name": name, "reason": "staging_or_non_entry"})
            continue
        if not _CACHE_KEY_RE.fullmatch(name):
            result["skipped"].append({"name": name, "reason": "invalid_key"})
            continue
        try:
            dir_st = child.lstat()
            meta = child / "entry.json"
            meta_st = meta.lstat()
            if stat.S_ISLNK(meta_st.st_mode) or not stat.S_ISREG(meta_st.st_mode):
                result["skipped"].append({"name": name, "reason": "missing_or_invalid_entry_json"})
                continue
            meta_doc = json.loads(meta.read_text(encoding="utf-8"))
            if not isinstance(meta_doc, dict) or meta_doc.get("schema") != 1 or meta_doc.get("cache_key") != name:
                result["skipped"].append({"name": name, "reason": "missing_or_invalid_entry_json"})
                continue
            rank_ns = max(dir_st.st_mtime_ns, meta_st.st_mtime_ns)
            alloc = _dir_allocated_bytes(child)
        except (OSError, ValueError):
            result["skipped"].append({"name": name, "reason": "missing_or_invalid_entry_json"})
            continue
        candidates.append((rank_ns, name, child, alloc, dir_st.st_dev, dir_st.st_ino, meta_st.st_mtime_ns))
    candidates.sort(key=lambda row: (row[0], row[1]), reverse=True)
    kept_bytes = 0
    evict: list[tuple[str, Path, int, int, int, int]] = []
    for _, key, path, alloc, d_dev, d_ino, m_mtime in candidates:
        if protected(path):
            result["kept"].append({"key": key, "allocated_bytes": alloc, "reason": "protected_pin"})
            kept_bytes += alloc
            continue
        if len(result["kept"]) < keep_entries and (not result["kept"] or kept_bytes + alloc <= max_bytes):
            result["kept"].append({"key": key, "allocated_bytes": alloc})
            kept_bytes += alloc
        else:
            evict.append((key, path, alloc, d_dev, d_ino, m_mtime))
    for key, path, alloc, d_dev, d_ino, m_mtime in evict:
        if is_protected is None:
            result["skipped"].append({"name": key, "reason": "missing_protection_check"})
            continue
        try:
            _require_separate_provenance(cache_dir, prov_dir)
            _ensure_private_dir(entries_dir, create=False)
            with _cache_write_locks(cache_dir, prov_dir, key, pruning=True):
                if apply and protected(path):
                    result["kept"].append({"key": key, "allocated_bytes": alloc, "reason": "protected_pin"})
                    continue
                cur_dir = path.lstat()
                cur_meta = (path / "entry.json").lstat()
                if (cur_dir.st_dev != d_dev or cur_dir.st_ino != d_ino or cur_meta.st_mtime_ns != m_mtime):
                    result["skipped"].append({"name": key, "reason": "changed_or_touched"})
                    continue
                proof = _read_provenance(prov_dir, key, None)
                verify_apple_bindings_cache_entry(path, key, proof["targets"], provenance=proof)
                item = {"key": key, "path": str(path), "allocated_bytes": alloc}
                if not apply:
                    result["removable"].append(item)
                    continue
                stale = entries_dir / f".stale-{key[:12]}-{os.getpid()}-{os.urandom(4).hex()}"
                path.rename(stale)
                shutil.rmtree(stale)
                (prov_dir / f"{key}.json").unlink()
                result["removed"].append(item)
        except BlockingIOError:
            result["busy"].append({"key": key, "path": str(path)})
        except (OSError, RuntimeError, ValueError, KeyError, TypeError):
            result["skipped"].append({"name": key, "reason": "unverified_entry"})
    return result


def restore_apple_bindings_cache(
    cache_dir: Path,
    cache_key: str,
    targets: list[str] | tuple[str, ...],
    dest_bindings: Path,
    check_package_fn,
    *,
    provenance_dir: Path | None = None,
) -> tuple[dict | None, str]:
    return restore_bindings_cache(cache_dir, cache_key, targets, dest_bindings,
                                  lambda root, _: check_package_fn(root / "artifacts/apple"),
                                  provenance_dir=provenance_dir)


def restore_bindings_cache(cache_dir: Path, cache_key: str, targets, dest_bindings: Path,
                           check_bundle, *, provenance_dir: Path) -> tuple[dict | None, str]:
    """Restore bindings verified against both cache payload inventory and independent private provenance."""
    if not _CACHE_KEY_RE.fullmatch(cache_key):
        return None, "tampered:invalid_key"
    prov_dir = default_apple_provenance_dir() if provenance_dir is None else provenance_dir
    entries_dir = cache_dir / "entries"
    entry_dir = entries_dir / cache_key
    if not entry_dir.exists() and not entry_dir.is_symlink():
        return None, "miss"
    try:
        _require_separate_provenance(cache_dir, prov_dir)
        _ensure_private_dir(cache_dir)
        _ensure_private_dir(entries_dir)
        locks_dir = _ensure_private_dir(cache_dir / "locks")
        lock_fd = _open_lock_fd(locks_dir, f"{cache_key}.lock")
        try:
            fcntl.flock(lock_fd, fcntl.LOCK_SH)
            if not entry_dir.exists() and not entry_dir.is_symlink():
                return None, "miss"
            provenance = _read_provenance(prov_dir, cache_key, targets)
            entry = verify_apple_bindings_cache_entry(entry_dir, cache_key, targets, provenance=provenance)
            if dest_bindings.is_symlink():
                raise RuntimeError("Refusing symlink bindings destination")
            dest_bindings.parent.mkdir(parents=True, exist_ok=True)
            stage = Path(tempfile.mkdtemp(prefix=".restore-bindings-", dir=dest_bindings.parent))
            try:
                # Stage beside the final package so relative Cargo dependencies resolve identically.
                shutil.copytree(entry_dir / "bindings", stage, symlinks=True, dirs_exist_ok=True)
                files, symlinks, directories = _bundle_inventory(stage, require_single_link=True)
                if (files != entry["files"] or symlinks != entry["symlinks"] or directories != entry["dirs"]
                        or _provenance_digest(files, symlinks, directories) != provenance["inventory_sha256"]):
                    raise RuntimeError("Restored copy inventory mismatch")
                restored_artifacts = check_bundle(stage, entry["artifacts_sha256"])
                if (restored_artifacts.get("sha256") != entry["artifacts_sha256"]
                        or restored_artifacts.get("libraries") != entry["libraries"]
                        or _json_sha256(restored_artifacts["sha256"]) != provenance["artifacts_sha256"]
                        or _json_sha256(restored_artifacts["libraries"]) != provenance["libraries_sha256"]):
                    raise RuntimeError("Restored package SHA-256 or libraries mismatch")
                atomic_replace_dir(stage, dest_bindings)
                try:
                    os.utime(entry_dir / "entry.json", None)
                except OSError:
                    pass
                return restored_artifacts, "hit"
            finally:
                if stage.exists():
                    shutil.rmtree(stage, ignore_errors=True)
        finally:
            os.close(lock_fd)
    except (OSError, RuntimeError, ValueError, KeyError, TypeError, json.JSONDecodeError) as exc:
        return None, f"tampered:{exc}"
