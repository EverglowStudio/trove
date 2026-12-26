#!/usr/bin/env python3
"""Generate and verify Trove's Electron Node N-API bindings from its resolved Weft toolchain."""
from __future__ import annotations

import argparse
from collections import deque
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import tomllib

sys.dont_write_bytecode = True
from apple_sources import (  # noqa: E402
    APPLE_MEDIA_TYPES,
    ROOT,
    build_generator,
    checkout_bindings_lock,
    check_smoke_exports,
    digest,
    hashes,
    metadata,
    owned_target,
    sources,
    unique,
)

SMOKE = os.environ.get("TROVE_UI_SMOKE") == "1"
PACKAGE = ROOT / "target/bindings" / ("ui-smoke-electron" if SMOKE else "trove-electron")
RECEIPT = ROOT / ".artifacts" / ("ui-smoke-electron" if SMOKE else "electron") / "bindings.json"
HOST = Path("native/hosts/napi/Cargo.toml")
MANIFEST = ROOT / "crates/trove-ffi/Cargo.toml"
CRATE = "trove_ffi"
FEATURES = ("native-file-bindings", "owned-byte-bindings") + (("ui-smoke",) if SMOKE else ())
HOST_FEATURE_ARGS = ("--features", ",".join(f"{CRATE}/{feature}" for feature in FEATURES))
REQUIRED_FILES = (
    Path("src/index.node.js"),
    Path("src/ffi/node/index.js"),
    Path("src/ffi/node/index.d.ts"),
    Path("src/ffi/node/platform.js"),
    Path("src/ffi/node/platform.d.ts"),
    Path("src/ffi/components/trove_ffi/index.d.ts"),
    Path("native/node.rs"),
    HOST,
    HOST.with_name("Cargo.lock"),
)
UNIFFI_HOST_PACKAGES = ("uniffi", "uniffi_core", "uniffi_macros", "uniffi_pipeline")
REQUIRED_WEFT_PACKAGES = ("weft-core", "weft-media", "weft-archive")
REQUIRED_RUNTIME_PACKAGES = ("rust-runtime", "rust-state")
REQUIRED_NATIVE_FILE_DTS_SYMBOLS = (
    "connectDaemon",
    "openExisting",
    "initializeLocal",
    "openPortableManagementUnix",
    "openFile",
)
REQUIRED_OWNED_BYTE_DTS_SYMBOLS = ("copyBytes",)
FORBIDDEN_DTS_SYMBOLS = ("copyInto", *APPLE_MEDIA_TYPES)
REQUIRED_NATIVE_NODE_RS_SYMBOLS = ("connect_daemon", "copy_bytes")
FORBIDDEN_NATIVE_NODE_RS_SYMBOLS = ("copy_into", *APPLE_MEDIA_TYPES)
RECEIPT_SCHEMA = 2


def write(path: Path, value: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, indent=2, ensure_ascii=False) + "\n")


def write_atomic(path: Path, value: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=f".{path.name}.", dir=path.parent)
    tmp_path = Path(tmp_name)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            handle.write(json.dumps(value, indent=2, ensure_ascii=False) + "\n")
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp_path, path)
    except Exception:
        tmp_path.unlink(missing_ok=True)
        raise


def dir_hashes_excluding_target(root: Path) -> dict[str, str]:
    result: dict[str, str] = {}
    for path in sorted(root.rglob("*")):
        if not path.is_file():
            continue
        rel = path.relative_to(root)
        if "target" in rel.parts:
            continue
        result[str(rel)] = digest(path)
    return result


def parse_host_manifest(host_manifest_path: Path) -> tuple[Path, list[str]]:
    data = tomllib.loads(host_manifest_path.read_text())
    deps = data.get("dependencies")
    if not isinstance(deps, dict) or CRATE not in deps:
        raise RuntimeError(f"Generated N-API host manifest is missing [dependencies.{CRATE}]")
    dep = deps[CRATE]
    if not isinstance(dep, dict):
        raise RuntimeError(f"Generated N-API host [dependencies.{CRATE}] must be an inline table")
    pkg_name = dep.get("package", CRATE)
    if pkg_name != "trove-ffi":
        raise RuntimeError(f"Generated N-API host {CRATE} points to unexpected package: {pkg_name!r}")
    raw_path = dep.get("path")
    if not isinstance(raw_path, str) or not raw_path.strip():
        raise RuntimeError(f"Generated N-API host {CRATE} must use a local workspace path dependency")
    resolved_crate_dir = (host_manifest_path.parent / raw_path).resolve()
    if resolved_crate_dir != MANIFEST.parent.resolve():
        raise RuntimeError(
            f"Generated N-API host {CRATE} path {resolved_crate_dir} does not match {MANIFEST.parent.resolve()}"
        )
    declared_features = dep.get("features", [])
    if not isinstance(declared_features, list) or not all(isinstance(f, str) for f in declared_features):
        raise RuntimeError(f"Generated N-API host {CRATE} has invalid features list")
    return resolved_crate_dir, sorted(set(declared_features))


def parse_cli_cargo_features(argv: list[str]) -> list[str]:
    if not isinstance(argv, list) or not all(isinstance(arg, str) for arg in argv):
        raise RuntimeError("Build invocation argv must be a list of strings")
    features: list[str] = []
    idx = 0
    while idx < len(argv):
        arg = argv[idx]
        if arg == "--cargo-feature":
            if idx + 1 >= len(argv):
                raise RuntimeError("Missing value for --cargo-feature in build argv")
            features.extend(part.strip() for part in argv[idx + 1].split(",") if part.strip())
            idx += 2
        elif arg.startswith("--cargo-feature="):
            raw = arg.split("=", 1)[1]
            features.extend(part.strip() for part in raw.split(",") if part.strip())
            idx += 1
        else:
            idx += 1
    return features


def derive_host_feature_args(host_manifest_path: Path, build_argv: list[str]) -> tuple[list[str], list[str]]:
    """Derive actual compiled features and Cargo metadata feature args from host manifest + build argv."""
    _, manifest_features = parse_host_manifest(host_manifest_path)
    cli_features = parse_cli_cargo_features(build_argv)
    # Preserve order while deduplicating across manifest + CLI.
    combined: list[str] = []
    for feat in (*manifest_features, *cli_features):
        if feat not in combined:
            combined.append(feat)
    # Only inject --features to `cargo metadata` for features passed via CLI (not already in Cargo.toml).
    extra_cli = [feat for feat in cli_features if feat not in manifest_features]
    feature_args = (
        ["--features", ",".join(f"{CRATE}/{feat}" for feat in extra_cli)] if extra_cli else []
    )
    return combined, feature_args


def verify_compiled_feature_surface() -> None:
    """Prove `native-file-bindings` and `owned-byte-bindings` were actually compiled into outputs."""
    dts_path = PACKAGE / "src/ffi/components/trove_ffi/index.d.ts"
    dts = dts_path.read_text()
    check_smoke_exports(dts, SMOKE)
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

    node_rs = (PACKAGE / "native/node.rs").read_text()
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


def build_command(generator: Path, target: Path, *, profile: str = "debug") -> list[str]:
    if profile not in ("debug", "release"):
        raise ValueError(f"Unsupported Electron bindings build profile: {profile}")
    command = [
        str(generator),
        "artifacts",
        "build",
        "--manifest-path",
        str(MANIFEST),
        "--target",
        "node",
        "--cargo-feature",
        ",".join(FEATURES),
        "--managed-layout",
        "--package-dir",
        str(PACKAGE),
        "--no-format",
        "--crate",
        CRATE,
        "--napi-target-dir",
        str(target / "binding-cache/trove-electron"),
    ]
    if profile == "release":
        command.append("--release")
    return command


def reachable_resolve_graph(graph: dict) -> tuple[dict[str, dict], dict[str, dict], set[str]]:
    resolve = graph.get("resolve")
    if not isinstance(resolve, dict) or not isinstance(resolve.get("nodes"), list):
        raise RuntimeError("Generated N-API host Cargo metadata is missing resolve.nodes")
    root_id = resolve.get("root")
    if not isinstance(root_id, str) or not root_id:
        raise RuntimeError("Generated N-API host Cargo metadata is missing resolve.root")

    packages_by_id: dict[str, dict] = {}
    for pkg in graph.get("packages", []):
        pkg_id = pkg.get("id")
        if pkg_id in packages_by_id:
            raise RuntimeError(f"Duplicate package id in Cargo graph: {pkg_id}")
        packages_by_id[pkg_id] = pkg

    nodes_by_id: dict[str, dict] = {}
    for node in resolve["nodes"]:
        node_id = node.get("id")
        if node_id in nodes_by_id:
            raise RuntimeError(f"Duplicate resolve node id in Cargo graph: {node_id}")
        nodes_by_id[node_id] = node

    if root_id not in nodes_by_id:
        raise RuntimeError(f"Generated N-API host root node {root_id!r} missing from resolve.nodes")

    reachable: set[str] = set()
    queue: deque[str] = deque([root_id])
    while queue:
        current = queue.popleft()
        if current in reachable:
            continue
        reachable.add(current)
        node = nodes_by_id.get(current)
        if not node:
            continue
        for dep in node.get("deps", []):
            dep_id = dep.get("pkg")
            if isinstance(dep_id, str) and dep_id not in reachable:
                queue.append(dep_id)
    return packages_by_id, nodes_by_id, reachable


def validate_host(origin: dict, graph: dict) -> None:
    packages_by_id, nodes_by_id, reachable_ids = reachable_resolve_graph(graph)
    root_id = graph["resolve"]["root"]

    ffi = unique(graph, "trove-ffi")
    ffi_id = ffi["id"]
    if Path(ffi["manifest_path"]).resolve() != MANIFEST.resolve() or ffi.get("source") is not None:
        raise RuntimeError("Generated N-API host does not link this workspace's trove-ffi crate")

    # Prove a real direct host -> trove-ffi edge and graph reachability.
    root_deps = {dep.get("pkg") for dep in nodes_by_id[root_id].get("deps", [])}
    if ffi_id not in root_deps or ffi_id not in reachable_ids:
        raise RuntimeError("Generated N-API host root lacks a resolved dependency edge to trove-ffi")

    # Prove both required features are actually enabled on the reachable trove-ffi node.
    ffi_features = set(nodes_by_id[ffi_id].get("features", []))
    missing_features = [feature for feature in FEATURES if feature not in ffi_features]
    if missing_features:
        raise RuntimeError(
            f"Generated N-API host Cargo graph is missing required trove-ffi features: {', '.join(missing_features)}"
        )

    fork = Path(origin["uniffi"]["root"]).resolve()
    for name in UNIFFI_HOST_PACKAGES:
        package = unique(graph, name)
        if package["id"] not in reachable_ids:
            raise RuntimeError(f"Required UniFFI package {name} is not reachable from N-API host")
        if (
            Path(package["manifest_path"]).resolve() != fork / name / "Cargo.toml"
            or package.get("source") != origin["platform_source"]
        ):
            raise RuntimeError(
                f"Generated N-API host {name} does not match the pinned Weft UniFFI source"
            )

    platform_root = Path(origin["platform"]["root"]).resolve()
    platform_source = origin["platform_source"]

    for name in REQUIRED_WEFT_PACKAGES:
        package = unique(graph, name)
        if package["id"] not in reachable_ids:
            raise RuntimeError(f"Required Weft crate {name} is not reachable from N-API host")
        if (
            Path(package["manifest_path"]).resolve() != platform_root / "crates" / name / "Cargo.toml"
            or package.get("source") != platform_source
        ):
            raise RuntimeError(
                f"Generated N-API host {name} does not match the pinned Weft platform source"
            )

    # Prove `native-file-bindings` actually activated `weft-archive/native-libarchive`.
    weft_archive = unique(graph, "weft-archive")
    archive_features = set(nodes_by_id[weft_archive["id"]].get("features", []))
    if "native-libarchive" not in archive_features:
        raise RuntimeError(
            "Generated N-API host Cargo graph did not activate weft-archive/native-libarchive"
        )

    # Validate EVERY reachable `weft-*` crate AND every reachable package from the Weft repo/checkout!
    for pkg_id in sorted(reachable_ids):
        pkg = packages_by_id.get(pkg_id)
        if not pkg or pkg_id == root_id:
            continue
        name = pkg.get("name", "")
        src = pkg.get("source")
        manifest_path = Path(pkg["manifest_path"]).resolve()
        if name.startswith("weft-"):
            expected_manifest = platform_root / "crates" / name / "Cargo.toml"
            if manifest_path != expected_manifest or src != platform_source:
                raise RuntimeError(
                    f"Reachable Weft crate {name} does not match the pinned Weft platform source"
                )
        elif isinstance(src, str) and "github.com/EverglowStudio/weft.git" in src:
            if src != platform_source or not manifest_path.is_relative_to(platform_root):
                raise RuntimeError(
                    f"Reachable Weft workspace crate {name} comes from a mismatched Weft revision"
                )

    runtime = origin.get("runtime")
    if not isinstance(runtime, dict):
        raise RuntimeError("Resolved origin is missing pinned runtime package IDs")
    for name in REQUIRED_RUNTIME_PACKAGES:
        if name not in runtime:
            raise RuntimeError(f"Resolved origin is missing pinned runtime package: {name}")
    for name, package_id in runtime.items():
        package = unique(graph, name)
        if package["id"] not in reachable_ids or package["id"] != package_id:
            raise RuntimeError(f"Generated N-API host uses a mismatched or unreachable {name} package")


def workspace_inputs(graph: dict) -> dict:
    """Hash all reachable local workspace member crates plus shared proto & root Cargo files."""
    packages_by_id, _, reachable_ids = reachable_resolve_graph(graph)
    root_resolved = ROOT.resolve()
    package_resolved = PACKAGE.resolve()
    target_resolved = (ROOT / "target").resolve()

    covered_crates: list[dict[str, str]] = []
    files: dict[str, str] = {}

    for name in ("Cargo.toml", "Cargo.lock", "rust-toolchain.toml", ".cargo/config.toml"):
        candidate = ROOT / name
        if candidate.is_file():
            files[name] = digest(candidate)

    seen_dirs: set[Path] = set()
    for pkg_id in sorted(reachable_ids):
        pkg = packages_by_id.get(pkg_id)
        if not pkg or pkg_id == graph["resolve"]["root"] or pkg.get("source") is not None:
            continue
        manifest_path = Path(pkg["manifest_path"]).resolve()
        if not manifest_path.is_relative_to(root_resolved):
            continue
        if manifest_path.is_relative_to(package_resolved) or manifest_path.is_relative_to(target_resolved):
            continue
        crate_dir = manifest_path.parent
        if crate_dir in seen_dirs:
            continue
        seen_dirs.add(crate_dir)
        rel_dir = str(crate_dir.relative_to(root_resolved))
        covered_crates.append({"name": pkg["name"], "path": rel_dir})
        for rel_file, sha in dir_hashes_excluding_target(crate_dir).items():
            files[f"{rel_dir}/{rel_file}"] = sha

    proto_roots: list[str] = []
    proto_dir = ROOT / "proto"
    if proto_dir.is_dir():
        proto_roots.append("proto")
        for rel_file, sha in hashes(proto_dir).items():
            files[f"proto/{rel_file}"] = sha

    covered_crates.sort(key=lambda item: (item["path"], item["name"]))
    return {
        "covered_crates": covered_crates,
        "proto_roots": proto_roots,
        "files": dict(sorted(files.items())),
    }


def host_graph(offline: bool, feature_args: list[str] | tuple[str, ...]) -> dict:
    graph = metadata(PACKAGE / HOST, offline, *feature_args)
    root = graph["resolve"]["root"]
    packages = [
        {key: p[key] for key in ("id", "name", "version", "manifest_path", "source")}
        for p in graph["packages"]
    ]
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
    return {
        "packages": sorted(packages, key=lambda p: p["id"]),
        "resolve": {"root": "<generated-host>", "nodes": sorted(nodes, key=lambda n: n["id"])},
    }


def check_plan(plan: dict, origin: dict) -> None:
    expected = {
        "schema_version": 1,
        "target": "node",
        "crate": CRATE,
        "package_dir": str(PACKAGE),
        "manifest_path": str(MANIFEST),
        "host_manifest_path": str(HOST),
        "cargo_features": list(FEATURES),
    }
    for field, value in expected.items():
        if field not in plan or plan[field] != value:
            raise RuntimeError(f"Electron bindings plan mismatch for field: {field}")
    if plan.get("profile") not in ("debug", "release"):
        raise RuntimeError(f"Electron bindings plan has invalid profile: {plan.get('profile')!r}")
    build_argv = plan.get("build_argv")
    if not isinstance(build_argv, list) or "--target" not in build_argv:
        raise RuntimeError("Electron bindings plan is missing valid build_argv evidence")
    if build_argv[build_argv.index("--target") + 1] != "node":
        raise RuntimeError("Electron bindings build_argv did not target node")
    if (plan["profile"] == "release") != ("--release" in build_argv):
        raise RuntimeError("Electron bindings build_argv profile does not match plan profile")
    derived_features, derived_feature_args = derive_host_feature_args(PACKAGE / HOST, build_argv)
    if set(derived_features) != set(FEATURES):
        raise RuntimeError(
            f"Electron bindings actual features {derived_features!r} do not match required {list(FEATURES)!r}"
        )
    if plan.get("host_feature_args") != derived_feature_args:
        raise RuntimeError("Electron bindings plan host_feature_args does not match derived host/CLI features")
    artifact = plan.get("artifact")
    if (
        not isinstance(artifact, str)
        or not artifact.startswith("artifacts/node/")
        or not artifact.endswith(".node")
    ):
        raise RuntimeError(f"Electron bindings plan has invalid N-API artifact path: {artifact!r}")
    if not (MANIFEST.parent / "uniffi.toml").is_file():
        raise RuntimeError("Missing crates/trove-ffi/uniffi.toml lifecycle configuration")
    validate_host(origin, plan["host_metadata"])


def build_plan(profile: str, offline: bool, build_argv: list[str]) -> dict:
    addon_dir = PACKAGE / "artifacts/node"
    addons = sorted(addon_dir.rglob("*.node")) if addon_dir.is_dir() else []
    if len(addons) != 1:
        raise RuntimeError(
            f"Expected exactly one generated N-API .node artifact under {addon_dir}, found {len(addons)}"
        )
    host_manifest_file = PACKAGE / HOST
    host_lock_file = host_manifest_file.with_name("Cargo.lock")
    if not host_manifest_file.is_file() or not host_lock_file.is_file():
        raise RuntimeError("Missing generated N-API host Cargo.toml or Cargo.lock")
    derived_features, derived_feature_args = derive_host_feature_args(host_manifest_file, build_argv)
    return {
        "schema_version": 1,
        "target": "node",
        "profile": profile,
        "crate": CRATE,
        "package_dir": str(PACKAGE),
        "manifest_path": str(MANIFEST),
        "host_manifest_path": str(HOST),
        "build_argv": list(build_argv),
        "cargo_features": derived_features,
        "host_feature_args": derived_feature_args,
        "host_manifest": host_manifest_file.read_text(),
        "host_lock": host_lock_file.read_text(),
        "host_metadata": host_graph(offline, derived_feature_args),
        "artifact": str(addons[0].relative_to(PACKAGE)),
    }


def artifacts(origin: dict, offline: bool, plan: dict) -> dict:
    check_plan(plan, origin)
    for relative in REQUIRED_FILES:
        file_path = PACKAGE / relative
        if not file_path.is_file():
            raise RuntimeError(f"Missing generated Electron binding file: {relative}")
        if file_path.stat().st_size == 0:
            raise RuntimeError(f"Generated Electron binding file is empty: {relative}")
    entry_text = (PACKAGE / "src/index.node.js").read_text()
    if "./ffi/node/index.js" not in entry_text:
        raise RuntimeError("Generated src/index.node.js does not export ./ffi/node/index.js")
    verify_compiled_feature_surface()
    addon_dir = PACKAGE / "artifacts/node"
    addons = sorted(addon_dir.rglob("*.node")) if addon_dir.is_dir() else []
    expected_addon = PACKAGE / plan["artifact"]
    if addons != [expected_addon]:
        raise RuntimeError("Expected a unique N-API .node binary matching the build plan")
    if expected_addon.stat().st_size == 0:
        raise RuntimeError("Generated N-API .node binary is empty")
    current_graph = host_graph(offline, plan["host_feature_args"])
    if (
        (PACKAGE / HOST).read_text() != plan["host_manifest"]
        or (PACKAGE / HOST).with_name("Cargo.lock").read_text() != plan["host_lock"]
        or current_graph != plan["host_metadata"]
    ):
        raise RuntimeError(
            "Published N-API host manifest, lockfile, or dependency graph does not match plan"
        )
    return {
        "files": {
            f"{directory}/{name}": value
            for directory in ("src", "native", "artifacts")
            for name, value in hashes(PACKAGE / directory).items()
        },
        "entry": "src/index.node.js",
        "types": "src/ffi/node/index.d.ts",
        "component_types": "src/ffi/components/trove_ffi/index.d.ts",
        "node_addon": plan["artifact"],
    }


def run_build(argv: list[str], evidence: Path, env: dict[str, str]) -> None:
    log_path = evidence / "bindings.log"
    print(f"Building Electron N-API bindings; log: {log_path}", file=sys.stderr, flush=True)
    with log_path.open("w") as log:
        result = subprocess.run(argv, cwd=ROOT, env=env, text=True, stdout=log, stderr=subprocess.STDOUT)
    write(evidence / "bindings.json", {"argv": argv, "exit_code": result.returncode})
    if result.returncode:
        raise RuntimeError(f"Electron bindings build failed (exit {result.returncode}); inspect {log_path}")


def resolve_profile(args: argparse.Namespace) -> str:
    explicit_profile = getattr(args, "profile", None)
    release_flag = bool(getattr(args, "release", False))
    if release_flag and explicit_profile == "debug":
        raise ValueError("Cannot pass both --release and --profile debug")
    if release_flag:
        return "release"
    return explicit_profile or "debug"


def build(args: argparse.Namespace) -> None:
    profile = resolve_profile(args)
    if not (MANIFEST.parent / "uniffi.toml").is_file():
        raise RuntimeError("Missing crates/trove-ffi/uniffi.toml lifecycle configuration")
    with checkout_bindings_lock(RECEIPT.parent, exclusive=True):
        RECEIPT.unlink(missing_ok=True)
        try:
            origin = sources(args.offline)
            evidence = RECEIPT.parent / f"bindings-{time.time_ns()}"
            evidence.mkdir(parents=True)
            write(evidence / "sources.json", origin)
            target = owned_target(args.target_dir or origin["cargo_target_directory"])
            env = {
                **os.environ,
                "CARGO_TARGET_DIR": str(target),
                "CARGO_BUILD_JOBS": os.environ.get("CARGO_BUILD_JOBS", "2"),
                "CARGO_INCREMENTAL": "0",
                "WEFT_CARGO_CONSUMER_ROOT": str(ROOT),
                # The generated workspace is staged next to PACKAGE, even with a custom cache.
                "WEFT_CARGO_CONSUMER_TARGET": str(PACKAGE.parent),
            }
            if args.offline:
                env["CARGO_NET_OFFLINE"] = "true"
            generator = build_generator(origin, env)
            write(
                evidence / "generator.json",
                {"manifest": origin["generator_manifest"], "executable": str(generator)},
            )
            command = build_command(generator, target, profile=profile)
            pre_build_files: dict[str, str] = {}
            for top in ("crates", "proto", "browser-helper"):
                directory = ROOT / top
                if directory.is_dir():
                    for rel, sha in dir_hashes_excluding_target(directory).items():
                        pre_build_files[f"{top}/{rel}"] = sha
            run_build(command, evidence, env)
            plan = build_plan(profile, args.offline, command)
            generated = artifacts(origin, args.offline, plan)
            ws_inputs = workspace_inputs(plan["host_metadata"])
            if sources(args.offline) != origin:
                raise RuntimeError("Workspace or platform sources changed during build; refusing to issue receipt")
            for rel_path, sha in ws_inputs["files"].items():
                if rel_path in pre_build_files and pre_build_files[rel_path] != sha:
                    raise RuntimeError(
                        f"Workspace source file changed during build ({rel_path}); refusing to issue receipt"
                    )
            write_atomic(
                RECEIPT,
                {
                    "schema": RECEIPT_SCHEMA,
                    "plan": plan,
                    "sources": origin,
                    "workspace_inputs": ws_inputs,
                    "artifacts": generated,
                    "evidence": str(evidence),
                    "build": "passed",
                },
            )
            print(PACKAGE)
        except Exception:
            RECEIPT.unlink(missing_ok=True)
            raise


def check(offline: bool) -> None:
    with checkout_bindings_lock(RECEIPT.parent, exclusive=False):
        if not RECEIPT.is_file():
            raise RuntimeError(
                "Missing Electron bindings receipt at .artifacts/electron/bindings.json; run the build subcommand first"
            )
        receipt = json.loads(RECEIPT.read_text())
        origin = sources(offline)
        if receipt.get("schema") != RECEIPT_SCHEMA or receipt.get("build") != "passed":
            raise RuntimeError("Electron bindings receipt schema or status is invalid; rebuild bindings")
        generated = artifacts(origin, offline, receipt["plan"])
        ws_inputs = workspace_inputs(receipt["plan"]["host_metadata"])
        if (
            receipt.get("sources") != origin
            or receipt.get("workspace_inputs") != ws_inputs
            or receipt.get("artifacts") != generated
        ):
            raise RuntimeError("Electron binding inputs or generated artifacts drifted; rebuild bindings")
        fingerprint = hashlib.sha256(RECEIPT.read_bytes()).hexdigest()
        print(f"Trove Electron N-API sources and artifacts verified, receipt sha256={fingerprint}")


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    offline_parent = argparse.ArgumentParser(add_help=False)
    offline_parent.add_argument(
        "--offline",
        action="store_true",
        default=argparse.SUPPRESS,
        help="Use only existing local Cargo caches",
    )

    parser = argparse.ArgumentParser(
        description="Build and verify Trove Electron Node N-API bindings from pinned Weft sources"
    )
    parser.add_argument(
        "--offline",
        action="store_true",
        default=False,
        help="Use only existing local Cargo caches",
    )
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("sources", parents=[offline_parent], help="Resolve pinned Cargo platform and generator sources")
    commands.add_parser("check", parents=[offline_parent], help="Verify receipt, inputs, host Cargo graph, and artifact hashes")
    build_cmd = commands.add_parser("build", parents=[offline_parent], help="Build Node N-API bindings for Electron")
    build_cmd.add_argument(
        "--target-dir",
        type=Path,
        default=None,
        help="Cargo cache directory inside this checkout (defaults to Cargo target directory)",
    )
    build_cmd.add_argument(
        "--release",
        action="store_true",
        default=False,
        help="Build the generated N-API host crate in release profile",
    )
    build_cmd.add_argument(
        "--profile",
        choices=("debug", "release"),
        default=None,
        help="Build profile for the generated N-API host crate (default: debug)",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> None:
    args = parse_args(argv)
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
        print(f"error: {error}", file=sys.stderr)
        raise SystemExit(1)
