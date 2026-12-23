"""Resolve Trove's actual Cargo platform and the generator shipped with that source."""
from __future__ import annotations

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
    "RUSTFLAGS",
    "CARGO_ENCODED_RUSTFLAGS",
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
    "CARGO_PROFILE_RELEASE_",
    "CARGO_TARGET_",
    "CC_",
    "CXX_",
    "AR_",
    "CFLAGS_",
    "CXXFLAGS_",
    "LDFLAGS_",
)
_CACHE_ENV_EXCLUDE = frozenset({"CARGO_TARGET_DIR"})
_TARGET_SDKS = {
    "aarch64-apple-ios-sim": "iphonesimulator",
    "aarch64-apple-ios-macabi": "macosx",
    "aarch64-apple-ios": "iphoneos",
}
_CACHE_KEY_RE = re.compile(r"[0-9a-f]{64}")


def output(argv: list[str], cwd: Path = ROOT, *, env=None) -> str:
    result = subprocess.run(argv, cwd=cwd, env=env, text=True, capture_output=True)
    if result.returncode:
        raise RuntimeError(f"{' '.join(argv)}\n{result.stderr.strip()}")
    return result.stdout.strip()


def metadata(manifest: Path, offline: bool, *args: str) -> dict:
    argv = ["cargo", "metadata", "--format-version", "1", "--locked", "--manifest-path", str(manifest), *args]
    if offline:
        argv.append("--offline")
    return json.loads(output(argv))


def owned_target(value: str | Path) -> Path:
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


def digest(path: Path) -> str:
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def hashes(root: Path) -> dict[str, str]:
    return {str(path.relative_to(root)): digest(path)
            for path in sorted(root.rglob("*")) if path.is_file()}


def hashes_excluding_target(root: Path) -> dict[str, str]:
    """Hash regular files under root while skipping Cargo target and VCS directories."""
    result: dict[str, str] = {}
    for path in sorted(root.rglob("*")):
        if not path.is_file() or path.is_symlink():
            continue
        rel = path.relative_to(root)
        if any(part in ("target", ".artifacts", ".git") for part in rel.parts):
            continue
        result[rel.as_posix()] = digest(path)
    return result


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
    inputs = {
        name: digest(ROOT / name)
        for name in ("Cargo.toml", "Cargo.lock", "rust-toolchain.toml", ".cargo/config.toml")
        if (ROOT / name).is_file()
    }
    crates_dir = ROOT / "crates"
    if crates_dir.is_dir():
        for crate in sorted(p for p in crates_dir.iterdir() if p.is_dir()):
            inputs.update({f"crates/{crate.name}/{path}": value
                           for path, value in hashes_excluding_target(crate).items()})
    for extra in ("browser-helper/receiver", "proto"):
        directory = ROOT / extra
        if directory.is_dir():
            inputs.update({f"{extra}/{path}": value
                           for path, value in hashes_excluding_target(directory).items()})
    return {"trove": {"root": str(ROOT), "revision": output(["git", "rev-parse", "HEAD"])}, "platform": platform_git, "platform_source": source,
            "uniffi": fork_git, "uniffi_gitlink": gitlink[2], "runtime": runtime,
            "generator_manifest": str(manifest), "generator_lock": digest(manifest.with_name("Cargo.lock")),
            "cargo_target_directory": data["target_directory"], "trove_inputs": inputs}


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
    if sys.platform == "darwin":
        info["swiftc"] = output(["xcrun", "swiftc", "--version"], env=env)
        sdks = sorted({_TARGET_SDKS[target] for target in targets if target in _TARGET_SDKS})
        info["sdks"] = {sdk: output(["xcrun", "--sdk", sdk, "--show-sdk-version"], env=env) for sdk in sdks}
    return info


def shareable_cache_identity(
    facts: dict,
    targets: list[str] | tuple[str, ...],
    env: dict[str, str],
    *,
    profile: str = "release",
    cargo_features: tuple[str, ...] = ("native-file-bindings",),
) -> dict:
    """Build a path-independent cache identity decoupled from checkout and target paths."""
    generator_dir = Path(facts["generator_manifest"]).resolve().parent
    build_env = {
        key: value for key, value in sorted(env.items())
        if key not in _CACHE_ENV_EXCLUDE and (key in _CACHE_ENV_EXACT or key.startswith(_CACHE_ENV_PREFIXES))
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
        "targets": sorted(targets),
        "profile": profile,
        "crate": "trove_ffi",
        "cargo_features": list(cargo_features),
        "toolchain": toolchain_identity(targets, env),
        "build_env": build_env,
    }


def shareable_cache_key(identity: dict) -> str:
    payload = json.dumps(identity, sort_keys=True, separators=(",", ":")).encode()
    return hashlib.sha256(payload).hexdigest()


def default_apple_cache_dir(env: dict[str, str] | None = None) -> Path:
    source = os.environ if env is None else env
    if override := source.get("TROVE_APPLE_BINDINGS_CACHE_DIR"):
        return Path(override).expanduser().resolve()
    if xdg := source.get("XDG_CACHE_HOME"):
        return Path(xdg).expanduser().resolve() / "trove/apple-bindings"
    return Path.home().resolve() / ".cache/trove/apple-bindings"


def _ensure_private_dir(path: Path) -> Path:
    created = False
    if not path.exists() and not path.is_symlink():
        path.mkdir(parents=True, mode=0o700, exist_ok=True)
        created = True
    if path.is_symlink():
        raise RuntimeError(f"Refusing symlink cache directory: {path}")
    if created:
        os.chmod(path, 0o700)
    info = path.lstat()
    if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.geteuid() or info.st_mode & 0o022:
        raise RuntimeError(f"Unsafe cache directory permissions or owner: {path}")
    return path


def _strip_group_other_write(root: Path) -> None:
    for current, dirs, names in os.walk(root, followlinks=False):
        current_path = Path(current)
        os.chmod(current_path, stat.S_IMODE(current_path.lstat().st_mode) & ~0o022)
        for name in (*dirs, *names):
            candidate = current_path / name
            info = candidate.lstat()
            if not stat.S_ISLNK(info.st_mode) and info.st_mode & 0o022:
                os.chmod(candidate, stat.S_IMODE(info.st_mode) & ~0o022)


def _bundle_inventory(root: Path, *, require_single_link: bool = False) -> tuple[dict[str, dict], dict[str, str]]:
    """Inventory regular files and contained relative symlinks in a binding bundle."""
    base = root.resolve(strict=True)
    if root.is_symlink() or not root.is_dir():
        raise RuntimeError(f"Invalid binding bundle directory: {root}")
    files: dict[str, dict] = {}
    symlinks: dict[str, str] = {}
    for current, dirs, names in os.walk(base, followlinks=False):
        current_path = Path(current)
        # Keep SwiftPM metadata generated later by Xcode out of the binding inventory.
        dirs[:] = sorted(d for d in dirs if d != ".swiftpm")
        for dname in list(dirs):
            candidate = current_path / dname
            if candidate.is_symlink():
                dirs.remove(dname)
                names.append(dname)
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
    return dict(sorted(files.items())), dict(sorted(symlinks.items()))


def _open_lock_fd(locks_dir: Path, name: str) -> int:
    lock_path = locks_dir / name
    flags = os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW
    fd = os.open(lock_path, flags, 0o600)
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid() or info.st_mode & 0o022:
            raise RuntimeError(f"Unsafe cache lock file: {lock_path}")
        return fd
    except Exception:
        os.close(fd)
        raise


def verify_apple_bindings_cache_entry(entry_dir: Path, cache_key: str, targets: list[str] | tuple[str, ...]) -> dict:
    if not _CACHE_KEY_RE.fullmatch(cache_key):
        raise RuntimeError("Invalid cache key")
    if entry_dir.is_symlink() or not entry_dir.is_dir():
        raise RuntimeError("Invalid cache entry directory")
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
            or entry.get("cache_key") != cache_key
            or entry.get("targets") != sorted(targets)
            or not isinstance(entry.get("files"), dict)
            or not isinstance(entry.get("symlinks"), dict)
            or not isinstance(entry.get("artifacts_sha256"), dict)
            or not isinstance(entry.get("libraries"), list)):
        raise RuntimeError("Cache entry metadata mismatch")
    files, symlinks = _bundle_inventory(entry_dir / "bindings", require_single_link=True)
    if files != entry["files"] or symlinks != entry["symlinks"]:
        raise RuntimeError("Cached binding files SHA-256 or symlink inventory mismatch")
    return entry


def store_apple_bindings_cache(
    cache_dir: Path,
    cache_key: str,
    identity: dict,
    targets: list[str] | tuple[str, ...],
    bindings_dir: Path,
    artifacts: dict,
    generator_sha256: str,
) -> Path:
    """Atomically store and SHA-256-seal verified Apple bindings under a per-key lock."""
    if not _CACHE_KEY_RE.fullmatch(cache_key):
        raise RuntimeError("Invalid cache key")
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
            ignore=shutil.ignore_patterns(".swiftpm"),
        )
        _strip_group_other_write(stage / "bindings")
        files, symlinks = _bundle_inventory(stage / "bindings", require_single_link=True)
        entry = {
            "schema": 1,
            "cache_key": cache_key,
            "cache_identity": identity,
            "targets": sorted(targets),
            "artifacts_sha256": artifacts["sha256"],
            "libraries": artifacts["libraries"],
            "files": files,
            "symlinks": symlinks,
            "generator_sha256": generator_sha256,
        }
        meta_path = stage / "entry.json"
        meta_path.write_text(json.dumps(entry, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        os.chmod(meta_path, 0o600)
        verify_apple_bindings_cache_entry(stage, cache_key, targets)

        lock_fd = _open_lock_fd(locks_dir, f"{cache_key}.lock")
        try:
            fcntl.flock(lock_fd, fcntl.LOCK_EX)
            target = entries_dir / cache_key
            if target.exists() or target.is_symlink():
                try:
                    verify_apple_bindings_cache_entry(target, cache_key, targets)
                    return target
                except (OSError, RuntimeError, ValueError, KeyError, TypeError, json.JSONDecodeError):
                    stale = entries_dir / f".stale-{cache_key[:12]}-{os.getpid()}"
                    if target.is_symlink() or target.is_file():
                        target.unlink()
                    else:
                        target.rename(stale)
                        shutil.rmtree(stale, ignore_errors=True)
            stage.rename(target)
            stage = None
            return target
        finally:
            os.close(lock_fd)
    finally:
        if stage is not None and stage.exists():
            shutil.rmtree(stage, ignore_errors=True)


def restore_apple_bindings_cache(
    cache_dir: Path,
    cache_key: str,
    targets: list[str] | tuple[str, ...],
    dest_bindings: Path,
    check_package_fn,
) -> tuple[dict | None, str]:
    """Restore verified Apple bindings from the shared cache or report miss/tamper."""
    if not _CACHE_KEY_RE.fullmatch(cache_key):
        return None, "tampered:invalid_key"
    entries_dir = cache_dir / "entries"
    entry_dir = entries_dir / cache_key
    if not entry_dir.exists() and not entry_dir.is_symlink():
        return None, "miss"
    try:
        _ensure_private_dir(cache_dir)
        _ensure_private_dir(entries_dir)
        locks_dir = _ensure_private_dir(cache_dir / "locks")
        lock_fd = _open_lock_fd(locks_dir, f"{cache_key}.lock")
        try:
            fcntl.flock(lock_fd, fcntl.LOCK_SH)
            if not entry_dir.exists() and not entry_dir.is_symlink():
                return None, "miss"
            entry = verify_apple_bindings_cache_entry(entry_dir, cache_key, targets)
            if dest_bindings.is_symlink():
                raise RuntimeError("Refusing symlink bindings destination")
            dest_bindings.parent.mkdir(parents=True, exist_ok=True)
            stage = Path(tempfile.mkdtemp(prefix=".restore-bindings-", dir=dest_bindings.parent))
            try:
                staged_bindings = stage / "bindings"
                shutil.copytree(entry_dir / "bindings", staged_bindings, symlinks=True)
                files, symlinks = _bundle_inventory(staged_bindings, require_single_link=True)
                if files != entry["files"] or symlinks != entry["symlinks"]:
                    raise RuntimeError("Restored copy inventory mismatch")
                restored_artifacts = check_package_fn(staged_bindings / "artifacts/apple")
                if (restored_artifacts.get("sha256") != entry["artifacts_sha256"]
                        or restored_artifacts.get("libraries") != entry["libraries"]):
                    raise RuntimeError("Restored package SHA-256 or libraries mismatch")
                backup = None
                if dest_bindings.exists():
                    backup = dest_bindings.parent / f".old-bindings-{os.getpid()}"
                    if backup.exists():
                        shutil.rmtree(backup)
                    dest_bindings.rename(backup)
                try:
                    staged_bindings.rename(dest_bindings)
                except OSError:
                    if backup is not None and backup.exists() and not dest_bindings.exists():
                        backup.rename(dest_bindings)
                    raise
                if backup is not None and backup.exists():
                    shutil.rmtree(backup, ignore_errors=True)
                return restored_artifacts, "hit"
            finally:
                if stage.exists():
                    shutil.rmtree(stage, ignore_errors=True)
        finally:
            os.close(lock_fd)
    except (OSError, RuntimeError, ValueError, KeyError, TypeError, json.JSONDecodeError) as exc:
        return None, f"tampered:{exc}"
