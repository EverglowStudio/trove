"""Resolve Trove's actual Cargo platform and the generator shipped with that source."""
from __future__ import annotations

import hashlib
import json
from pathlib import Path
import re
import subprocess

ROOT = Path(__file__).resolve().parents[1]


def output(argv: list[str], cwd: Path = ROOT) -> str:
    result = subprocess.run(argv, cwd=cwd, text=True, capture_output=True)
    if result.returncode:
        raise RuntimeError(f"{' '.join(argv)}\n{result.stderr.strip()}")
    return result.stdout.strip()


def metadata(manifest: Path, offline: bool) -> dict:
    argv = ["cargo", "metadata", "--format-version", "1", "--locked", "--manifest-path", str(manifest)]
    if offline:
        argv.append("--offline")
    return json.loads(output(argv))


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


def checkout(root: Path) -> dict:
    diff = output(["git", "diff", "--binary", "HEAD", "--"], root)
    untracked = output(["git", "ls-files", "--others", "--exclude-standard", "-z"], root)
    return {"root": str(root), "revision": output(["git", "rev-parse", "HEAD"], root),
            "status": output(["git", "status", "--porcelain"], root),
            "diff_sha256": hashlib.sha256(diff.encode()).hexdigest(),
            "untracked_sha256": {name: digest(root / name) for name in untracked.split("\0")
                                  if name and (root / name).is_file()}}


def sources(offline: bool = False) -> dict:
    data = metadata(ROOT / "Cargo.toml", offline)
    platform = unique(data, "weft-core")
    root = Path(platform["manifest_path"]).resolve().parents[2]
    source = platform["source"]
    for name in ("weft-core", "weft-storage", "weft-ui", "weft-media", "weft-archive"):
        package = unique(data, name)
        if (Path(package["manifest_path"]).resolve() != root / "crates" / name / "Cargo.toml"
                or package["source"] != source):
            raise RuntimeError("Weft crates 必须使用同一实际源码")
    platform_git = checkout(root)
    if source is not None:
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
    for name in ("trove-core", "trove-ffi"):
        inputs.update({f"crates/{name}/{path}": value
                       for path, value in hashes(ROOT / "crates" / name).items()})
    return {"trove": {"root": str(ROOT), "revision": output(["git", "rev-parse", "HEAD"])}, "platform": platform_git, "platform_source": source,
            "uniffi": fork_git, "uniffi_gitlink": gitlink[2],
            "generator_manifest": str(manifest), "generator_lock": digest(manifest.with_name("Cargo.lock")),
            "cargo_target_directory": data["target_directory"], "trove_inputs": inputs}
