"""Unit tests for tools/electron-bindings.py (offline, mocked, zero Cargo builds)."""
from __future__ import annotations

import copy
import importlib.util
import io
import json
import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.dont_write_bytecode = True
with patch.object(sys, "path", [str(Path(__file__).parent), *sys.path]):
    import apple_sources
    node_smoke = importlib.import_module("node-smoke")


def load_electron_bindings(*, smoke: bool):
    # Mode and paths are fixed at import time. Keep both instances out of sys.modules.
    spec = importlib.util.spec_from_file_location("electron-bindings", Path(__file__).with_name("electron-bindings.py"))
    module = importlib.util.module_from_spec(spec)
    with patch.dict(os.environ, TROVE_UI_SMOKE="1" if smoke else "0"):
        spec.loader.exec_module(module)
    return module


electron_bindings = load_electron_bindings(smoke=False)
SMOKE_EXPORTS = ("uiSmokeObserveJson", "seedUiSmokeOpfs", "startUiSmokeRecording", "finishUiSmokeRecording")

PLATFORM_REV = "a" * 40
PLATFORM_SOURCE = f"git+https://github.com/EverglowStudio/weft.git?rev={PLATFORM_REV}#{PLATFORM_REV}"


def make_origin(root: Path, platform_root: Path, target_dir: Path) -> dict:
    uniffi_root = platform_root / "uniffi-rs"
    return {
        "trove": {"root": str(root), "revision": "b" * 40},
        "platform": {"root": str(platform_root), "revision": PLATFORM_REV},
        "platform_source": PLATFORM_SOURCE,
        "uniffi": {"root": str(uniffi_root), "revision": "c" * 40},
        "uniffi_gitlink": "c" * 40,
        "runtime": {
            "rust-runtime": "git+https://github.com/EverglowStudio/rust-runtime.git#0.1.0",
            "rust-state": "git+https://github.com/EverglowStudio/rust-state.git#0.1.0",
        },
        "generator_manifest": str(platform_root / "tools/weft-bindgen/Cargo.toml"),
        "generator_lock": "d" * 64,
        "cargo_target_directory": str(target_dir),
        "trove_inputs": {"Cargo.toml": "e" * 64},
    }


def make_raw_host_metadata(root: Path, platform_root: Path, origin: dict, *, smoke: bool = False) -> dict:
    package = root / "target/bindings" / ("ui-smoke-electron" if smoke else "trove-electron")
    uniffi_root = Path(origin["uniffi"]["root"])
    host_id = "path+file:///tmp/stage/native/hosts/napi#trove-ffi-napi-host@0.0.0"
    ffi_id = f"path+file://{root}/crates/trove-ffi#trove-ffi@0.1.0"
    ui_id = f"path+file://{root}/crates/trove-ui#trove-ui@0.1.0"
    core_id = f"path+file://{root}/crates/trove-core#trove-core@0.1.0"
    mgmt_id = f"path+file://{root}/crates/trove-management#trove-management@0.1.0"
    host_crate_id = f"path+file://{root}/crates/trove-host#trove-host@0.1.0"

    packages = [
        {
            "id": host_id,
            "name": "trove-ffi-napi-host",
            "version": "0.0.0",
            "manifest_path": str(package / "native/hosts/napi/Cargo.toml"),
            "source": None,
        },
        {
            "id": ffi_id,
            "name": "trove-ffi",
            "version": "0.1.0",
            "manifest_path": str(root / "crates/trove-ffi/Cargo.toml"),
            "source": None,
        },
        {
            "id": ui_id,
            "name": "trove-ui",
            "version": "0.1.0",
            "manifest_path": str(root / "crates/trove-ui/Cargo.toml"),
            "source": None,
        },
        {
            "id": core_id,
            "name": "trove-core",
            "version": "0.1.0",
            "manifest_path": str(root / "crates/trove-core/Cargo.toml"),
            "source": None,
        },
        {
            "id": mgmt_id,
            "name": "trove-management",
            "version": "0.1.0",
            "manifest_path": str(root / "crates/trove-management/Cargo.toml"),
            "source": None,
        },
        {
            "id": host_crate_id,
            "name": "trove-host",
            "version": "0.1.0",
            "manifest_path": str(root / "crates/trove-host/Cargo.toml"),
            "source": None,
        },
    ]

    uniffi_ids: dict[str, str] = {}
    for name in ("uniffi", "uniffi_core", "uniffi_macros", "uniffi_pipeline"):
        pkg_id = f"{PLATFORM_SOURCE}#{name}@0.32.1"
        uniffi_ids[name] = pkg_id
        packages.append(
            {
                "id": pkg_id,
                "name": name,
                "version": "0.32.1",
                "manifest_path": str(uniffi_root / name / "Cargo.toml"),
                "source": PLATFORM_SOURCE,
            }
        )

    weft_ids: dict[str, str] = {}
    for name in ("weft-core", "weft-media", "weft-archive", "weft-file-host", "weft-ingest"):
        pkg_id = f"{PLATFORM_SOURCE}#{name}@0.1.0"
        weft_ids[name] = pkg_id
        packages.append(
            {
                "id": pkg_id,
                "name": name,
                "version": "0.1.0",
                "manifest_path": str(platform_root / "crates" / name / "Cargo.toml"),
                "source": PLATFORM_SOURCE,
            }
        )

    connectrpc_id = f"{PLATFORM_SOURCE}#connectrpc@0.9.0"
    packages.append(
        {
            "id": connectrpc_id,
            "name": "connectrpc",
            "version": "0.9.0",
            "manifest_path": str(platform_root / "connect-rust/connectrpc/Cargo.toml"),
            "source": PLATFORM_SOURCE,
        }
    )

    runtime_ids: dict[str, str] = {}
    for name, pkg_id in origin["runtime"].items():
        runtime_ids[name] = pkg_id
        packages.append(
            {
                "id": pkg_id,
                "name": name,
                "version": "0.1.0",
                "manifest_path": str(platform_root / name / "Cargo.toml"),
                "source": f"git+https://github.com/EverglowStudio/{name}.git?rev={PLATFORM_REV}#{PLATFORM_REV}",
            }
        )

    def dep(name: str, pkg_id: str) -> dict:
        return {"name": name.replace("-", "_"), "pkg": pkg_id, "dep_kinds": [{"kind": None, "target": None}]}

    nodes = [
        {
            "id": host_id,
            "features": [],
            "deps": [dep("trove_ffi", ffi_id), dep("uniffi", uniffi_ids["uniffi"])],
        },
        {
            "id": ffi_id,
            "features": ["native-file-bindings", "owned-byte-bindings"] + (["ui-smoke"] if smoke else []),
            "deps": [
                dep("trove_ui", ui_id),
                dep("trove_core", core_id),
                dep("trove_management", mgmt_id),
                dep("trove_host", host_crate_id),
                dep("uniffi", uniffi_ids["uniffi"]),
                dep("weft_core", weft_ids["weft-core"]),
                dep("weft_media", weft_ids["weft-media"]),
                dep("weft_archive", weft_ids["weft-archive"]),
                dep("rust_runtime", runtime_ids["rust-runtime"]),
                dep("rust_state", runtime_ids["rust-state"]),
            ],
        },
        {"id": ui_id, "features": [], "deps": [dep("trove_core", core_id), dep("rust_state", runtime_ids["rust-state"])]},
        {"id": core_id, "features": [], "deps": [dep("weft_core", weft_ids["weft-core"]), dep("connectrpc", connectrpc_id)]},
        {"id": mgmt_id, "features": [], "deps": [dep("trove_core", core_id), dep("connectrpc", connectrpc_id)]},
        {
            "id": host_crate_id,
            "features": [],
            "deps": [
                dep("trove_management", mgmt_id),
                dep("weft_file_host", weft_ids["weft-file-host"]),
                dep("weft_ingest", weft_ids["weft-ingest"]),
            ],
        },
        {
            "id": uniffi_ids["uniffi"],
            "features": [],
            "deps": [
                dep("uniffi_core", uniffi_ids["uniffi_core"]),
                dep("uniffi_macros", uniffi_ids["uniffi_macros"]),
                dep("uniffi_pipeline", uniffi_ids["uniffi_pipeline"]),
            ],
        },
        {"id": uniffi_ids["uniffi_core"], "features": [], "deps": []},
        {"id": uniffi_ids["uniffi_macros"], "features": [], "deps": []},
        {"id": uniffi_ids["uniffi_pipeline"], "features": [], "deps": []},
        {"id": weft_ids["weft-core"], "features": [], "deps": []},
        {"id": weft_ids["weft-media"], "features": [], "deps": []},
        {"id": weft_ids["weft-archive"], "features": ["native-libarchive"], "deps": []},
        {"id": weft_ids["weft-file-host"], "features": [], "deps": []},
        {"id": weft_ids["weft-ingest"], "features": [], "deps": []},
        {"id": connectrpc_id, "features": [], "deps": []},
        {"id": runtime_ids["rust-runtime"], "features": [], "deps": []},
        {"id": runtime_ids["rust-state"], "features": [], "deps": []},
    ]
    return {"packages": packages, "resolve": {"root": host_id, "nodes": nodes}}


def populate_generated_package(package: Path, *, manifest_features: list[str] | None = None) -> None:
    rel_ffi = "../../../../../../crates/trove-ffi"
    if manifest_features is not None:
        features_toml = ", ".join(json.dumps(f) for f in manifest_features)
        ffi_dep = f'trove_ffi = {{ package = "trove-ffi", path = "{rel_ffi}", features = [{features_toml}] }}\n'
    else:
        ffi_dep = f'trove_ffi = {{ package = "trove-ffi", path = "{rel_ffi}" }}\n'
    files = {
        "src/index.node.js": 'export * from "./ffi/node/index.js";\n',
        "src/ffi/node/index.js": "export const TroveUiApp = {};\n",
        "src/ffi/node/index.d.ts": "export class TroveUiApp {}\n",
        "src/ffi/node/platform.js": "export function loadNative() {}\n",
        "src/ffi/node/platform.d.ts": "export function loadNative(): unknown;\n",
        "src/ffi/components/trove_ffi/index.d.ts": (
            "export class TroveLibrary {\n"
            "  static connectDaemon(): Promise<TroveLibrary>;\n"
            "  static openExisting(): Promise<TroveLibrary>;\n"
            "  static initializeLocal(): Promise<TroveLibrary>;\n"
            "}\n"
            "export class TroveMediaSession {\n"
            "  static openFile(path: string): Promise<TroveMediaSession>;\n"
            "}\n"
            "export class TroveMediaBuffer {\n"
            "  copyBytes(): Uint8Array;\n"
            "}\n"
            "export class TroveUiApp {\n"
            "  openPortableManagementUnix(): unknown;\n"
            "  openSubscriptions(): unknown;\n"
            "  openRoutes(): unknown;\n"
            "}\n"
        ),
        "native/node.rs": (
            "// generated N-API glue\n"
            "fn uniffi_trove_ffi_fn_constructor_trovelibrary_connect_daemon() {}\n"
            "fn uniffi_trove_ffi_fn_method_trovemediabuffer_copy_bytes() {}\n"
        ),
        "native/hosts/napi/Cargo.toml": (
            '[package]\nname = "trove-ffi-napi-host"\nversion = "0.0.0"\n\n'
            f"[dependencies]\n{ffi_dep}"
        ),
        "native/hosts/napi/Cargo.lock": "version = 4\n",
    }
    for rel, content in files.items():
        path = package / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content)
    addon = package / "artifacts/node/trove_ffi_napi_host.node"
    addon.parent.mkdir(parents=True, exist_ok=True)
    addon.write_bytes(b"\xcf\xfa\xed\xfeFAKE_NODE_BINARY")


class ElectronBindingsTests(unittest.TestCase):
    def setUp(self):
        base = Path(self.enterContext(tempfile.TemporaryDirectory())).resolve()
        self.root = base / "trove"
        self.platform = base / "weft"
        self.target = self.root / "target"
        self.package = self.target / "bindings/trove-electron"
        self.receipt = self.root / ".artifacts/electron/bindings.json"
        self.manifest = self.root / "crates/trove-ffi/Cargo.toml"

        self.root.mkdir(parents=True, exist_ok=True)
        (self.root / "Cargo.toml").write_text("[workspace]\n")
        (self.root / "Cargo.lock").write_text("version = 4\n")
        for crate_name in ("trove-ffi", "trove-ui", "trove-core", "trove-management", "trove-host"):
            cdir = self.root / "crates" / crate_name
            (cdir / "src").mkdir(parents=True, exist_ok=True)
            (cdir / "Cargo.toml").write_text(f'[package]\nname = "{crate_name}"\n')
            (cdir / "src/lib.rs").write_text(f"// {crate_name}\n")
        (self.manifest.parent / "uniffi.toml").write_text("[bindings.lifecycle]\n")
        proto = self.root / "proto/trove/management/v1/management.proto"
        proto.parent.mkdir(parents=True, exist_ok=True)
        proto.write_text('syntax = "proto3";\npackage trove.management.v1;\n')
        self.platform.mkdir(parents=True)

        self.origin = make_origin(self.root, self.platform, self.target)
        (self.root / "tools").mkdir()
        for name in ("electron-bindings.py", "apple_sources.py"):
            (self.root / "tools" / name).write_text(name)
        self.enterContext(patch.object(apple_sources, "ROOT", self.root))
        self.enterContext(patch.object(apple_sources, "sources", side_effect=lambda offline: copy.deepcopy(self.origin)))
        self.raw_metadata = make_raw_host_metadata(self.root, self.platform, self.origin)

        self.enterContext(patch.object(electron_bindings, "ROOT", self.root))
        self.enterContext(patch.object(electron_bindings, "PACKAGE", self.package))
        self.enterContext(patch.object(electron_bindings, "RECEIPT", self.receipt))
        self.enterContext(patch.object(electron_bindings, "MANIFEST", self.manifest))

    def test_standalone_node_smoke_checks_the_same_generated_api_before_loading(self):
        package = self.target / "bindings/trove-node"
        populate_generated_package(package)
        daemon = self.target / "trove-daemon"
        daemon.touch()
        self.enterContext(patch.object(sys, "argv", ["node-smoke.py", "--offline"]))
        self.enterContext(patch.object(sys, "stdout", io.StringIO()))
        self.enterContext(patch.object(node_smoke, "owned_target", return_value=self.target))
        self.enterContext(patch.object(node_smoke, "sources", return_value=self.origin))
        self.enterContext(patch.object(node_smoke, "build_generator", return_value=Path("weft-bindgen")))
        self.enterContext(patch.object(node_smoke, "binary_artifact", return_value=daemon))
        run = self.enterContext(patch.object(node_smoke, "run", return_value="{}"))
        self.assertEqual(node_smoke.main(), 0)
        args = run.call_args_list[0].args[0]
        with self.subTest("features"):
            self.assertEqual(args[args.index("--cargo-feature") + 1], "native-file-bindings,owned-byte-bindings")
        for rel, symbol in (("src/ffi/components/trove_ffi/index.d.ts", "TroveDisplayCriteria"),
                            ("native/node.rs", "TroveMetalPresenter")):
            with self.subTest(rel):
                source = package / rel
                original = source.read_text()
                source.write_text(original + symbol)
                run.reset_mock()
                try:
                    with self.assertRaisesRegex(RuntimeError, symbol):
                        node_smoke.main()
                    self.assertEqual(run.call_count, 1)
                finally:
                    source.write_text(original)

    def test_build_command_uses_exact_node_target_features_and_disjoint_cache(self):
        generator = self.target / "binding-cache/generator/weft-bindgen"
        debug_cmd = electron_bindings.build_command(generator, self.target, profile="debug")
        self.assertEqual(debug_cmd[:3], [str(generator), "artifacts", "build"])
        self.assertEqual(debug_cmd[debug_cmd.index("--target") + 1], "node")
        self.assertEqual(
            debug_cmd[debug_cmd.index("--cargo-feature") + 1],
            "native-file-bindings,owned-byte-bindings",
        )
        self.assertIn("--managed-layout", debug_cmd)
        self.assertIn("--no-format", debug_cmd)
        self.assertEqual(debug_cmd[debug_cmd.index("--crate") + 1], "trove_ffi")
        self.assertEqual(Path(debug_cmd[debug_cmd.index("--manifest-path") + 1]), self.manifest)
        package_dir = Path(debug_cmd[debug_cmd.index("--package-dir") + 1])
        napi_cache = Path(debug_cmd[debug_cmd.index("--napi-target-dir") + 1])
        self.assertEqual(package_dir, self.package)
        self.assertEqual(napi_cache, self.target / "binding-cache/trove-electron")
        self.assertFalse(napi_cache.is_relative_to(package_dir) or package_dir.is_relative_to(napi_cache))
        self.assertNotIn("--release", debug_cmd)

        release_cmd = electron_bindings.build_command(generator, self.target, profile="release")
        self.assertIn("--release", release_cmd)

        with self.assertRaises(ValueError):
            electron_bindings.build_command(generator, self.target, profile="custom")

    def smoke_build(self, target):
        smoke = load_electron_bindings(smoke=True)
        package = self.target / "bindings/ui-smoke-electron"
        with (
            patch.multiple(smoke, ROOT=self.root, MANIFEST=self.manifest, PACKAGE=package,
                           RECEIPT=self.root / ".artifacts/ui-smoke-electron/bindings.json"),
            patch.dict(os.environ, CARGO_BUILD_BUILD_DIR=str(self.target)),
            patch.object(apple_sources, "binary_artifact", return_value=self.root / "weft-bindgen") as generator,
            patch.object(smoke, "run_build") as run,
            patch.object(smoke, "build_plan", return_value={"host_metadata": self.raw_metadata}),
            patch.object(smoke, "artifacts", return_value={}),
            patch.object(sys, "stdout", io.StringIO()),
        ):
            override = [] if target == self.target else ["--target-dir", str(target)]
            smoke.build(smoke.parse_args(["build", "--offline", *override]))
        directory = target / "binding-cache/generator" / PLATFORM_REV
        self.assertEqual(generator.call_args.args[3:], ("--target-dir", str(directory)))
        self.assertEqual(generator.call_args.args[2]["CARGO_BUILD_BUILD_DIR"], str(directory))
        return run.call_args.args

    def test_smoke_host_and_napi_follow_separate_targets(self):
        for target in (self.target, self.root / "custom"):
            with self.subTest(target=target):
                if target != self.target:
                    (target / "binding-cache/ui-smoke/debug/examples").mkdir(parents=True)
                argv, _, env = self.smoke_build(target)
                self.assertEqual(env["WEFT_CARGO_CONSUMER_TARGET"], str(self.target / "bindings"))
                self.assertEqual(env["CARGO_TARGET_DIR"], str(target / "binding-cache/ui-smoke"))
                self.assertEqual(argv[argv.index("--napi-target-dir") + 1], str(target / "binding-cache/trove-electron"))
                # Pinned UniFFI overrides only CARGO_TARGET_DIR when spawning the N-API build.
                self.assertNotIn("CARGO_BUILD_BUILD_DIR", env)

    def test_smoke_rejects_redirected_host(self):
        host = self.target / "binding-cache/ui-smoke"
        host.parent.mkdir(parents=True)
        host.symlink_to(self.platform)
        with self.assertRaisesRegex(RuntimeError, "outside"):
            self.smoke_build(self.target)

    def test_parse_args_and_profile_resolution(self):
        args_before = electron_bindings.parse_args(["--offline", "build", "--release"])
        self.assertTrue(args_before.offline)
        self.assertEqual(electron_bindings.resolve_profile(args_before), "release")

        args_after = electron_bindings.parse_args(["build", "--offline", "--profile", "release"])
        self.assertTrue(args_after.offline)
        self.assertEqual(electron_bindings.resolve_profile(args_after), "release")

        args_default = electron_bindings.parse_args(["build"])
        self.assertFalse(args_default.offline)
        self.assertEqual(electron_bindings.resolve_profile(args_default), "debug")

        args_check = electron_bindings.parse_args(["check", "--offline"])
        self.assertEqual(args_check.command, "check")
        self.assertTrue(args_check.offline)

        args_conflict = electron_bindings.parse_args(["build", "--release", "--profile", "debug"])
        with self.assertRaises(ValueError):
            electron_bindings.resolve_profile(args_conflict)

    def test_derive_host_feature_args_from_manifest_or_build_argv(self):
        # Case 1: features passed via CLI argv, not in Cargo.toml -> derived into --features args.
        populate_generated_package(self.package)
        argv = electron_bindings.build_command(Path("weft-bindgen"), self.target, profile="release")
        feats, args = electron_bindings.derive_host_feature_args(self.package / electron_bindings.HOST, argv)
        self.assertEqual(feats, ["native-file-bindings", "owned-byte-bindings"])
        self.assertEqual(args, ["--features", "trove_ffi/native-file-bindings,trove_ffi/owned-byte-bindings"])

        # Case 2: features declared directly in host Cargo.toml -> zero redundant CLI --features injected!
        populate_generated_package(
            self.package, manifest_features=["native-file-bindings", "owned-byte-bindings"]
        )
        feats2, args2 = electron_bindings.derive_host_feature_args(
            self.package / electron_bindings.HOST, ["weft-bindgen", "artifacts", "build", "--target", "node"]
        )
        self.assertEqual(set(feats2), {"native-file-bindings", "owned-byte-bindings"})
        self.assertEqual(args2, [])

        # Case 3: host Cargo.toml pointing at wrong path fails immediately.
        host_toml = self.package / electron_bindings.HOST
        host_toml.write_text(
            '[package]\nname = "trove-ffi-napi-host"\n[dependencies]\n'
            'trove_ffi = { package = "trove-ffi", path = "/tmp/other-trove-ffi" }\n'
        )
        with self.assertRaises(RuntimeError):
            electron_bindings.parse_host_manifest(host_toml)

    def test_reachable_liberika_requires_the_pinned_apple_manifest(self):
        with patch.object(electron_bindings, "metadata", return_value=copy.deepcopy(self.raw_metadata)):
            graph = electron_bindings.host_graph(offline=True, feature_args=())
        media = next(pkg for pkg in graph["packages"] if pkg["name"] == "weft-media")
        player = {
            "id": f"{PLATFORM_SOURCE}#weft-liberika@0.1.0",
            "name": "weft-liberika",
            "version": "0.1.0",
            "manifest_path": str(self.platform / "apple/Liberika/Cargo.toml"),
            "source": PLATFORM_SOURCE,
        }
        graph["packages"].append(player)
        nodes = graph["resolve"]["nodes"]
        next(node for node in nodes if node["id"] == media["id"])["deps"].append(
            {"name": "weft_liberika", "pkg": player["id"]}
        )
        nodes.append({"id": player["id"], "deps": [], "features": []})
        electron_bindings.validate_host(self.origin, graph)
        for change in (
            {"manifest_path": str(self.platform / "crates/weft-liberika/Cargo.toml")},
            {"source": None},
        ):
            with self.subTest(change=change), self.assertRaisesRegex(RuntimeError, "weft-liberika"):
                graph["packages"][-1] = player | change
                electron_bindings.validate_host(self.origin, graph)

    def test_validate_host_enforces_edge_features_and_all_reachable_weft_crates(self):
        with patch.object(electron_bindings, "metadata", return_value=copy.deepcopy(self.raw_metadata)):
            graph = electron_bindings.host_graph(offline=True, feature_args=())
        electron_bindings.validate_host(self.origin, graph)

        # P1-4 #1: Missing direct `host -> trove-ffi` dependency edge MUST be rejected!
        no_edge = copy.deepcopy(graph)
        for node in no_edge["resolve"]["nodes"]:
            if node["id"] == "<generated-host>":
                node["deps"] = [d for d in node["deps"] if "trove-ffi" not in d["pkg"]]
        with self.assertRaises(RuntimeError):
            electron_bindings.validate_host(self.origin, no_edge)

        # P1-4 #2: Missing `native-file-bindings` or `owned-byte-bindings` on resolved `trove-ffi` node MUST be rejected!
        for missing_feature in ("native-file-bindings", "owned-byte-bindings"):
            bad = copy.deepcopy(graph)
            for node in bad["resolve"]["nodes"]:
                if "trove-ffi" in node["id"]:
                    node["features"] = [f for f in node["features"] if f != missing_feature]
            with self.subTest(missing_feature=missing_feature), self.assertRaises(RuntimeError):
                electron_bindings.validate_host(self.origin, bad)

        # P1-4 #3: Missing `weft-archive/native-libarchive` activation MUST be rejected!
        no_libarchive = copy.deepcopy(graph)
        for node in no_libarchive["resolve"]["nodes"]:
            if "weft-archive" in node["id"]:
                node["features"] = []
        with self.assertRaises(RuntimeError):
            electron_bindings.validate_host(self.origin, no_libarchive)

        # P1-4 #4: Mismatched source on ANY reachable Weft crate (`weft-archive`, `weft-file-host`,
        #          `weft-ingest`, `connectrpc`, `weft-core`, `weft-media`, `uniffi*`) MUST be rejected!
        stale_source = "git+https://github.com/EverglowStudio/weft.git?rev=" + ("f" * 40) + "#" + ("f" * 40)
        for crate_name in (
            "uniffi",
            "uniffi_core",
            "uniffi_macros",
            "uniffi_pipeline",
            "weft-core",
            "weft-media",
            "weft-archive",
            "weft-file-host",
            "weft-ingest",
            "connectrpc",
        ):
            bad = copy.deepcopy(graph)
            for pkg in bad["packages"]:
                if pkg["name"] == crate_name:
                    pkg["source"] = stale_source
            with self.subTest(crate=crate_name), self.assertRaises(RuntimeError):
                electron_bindings.validate_host(self.origin, bad)

        # Reject mismatched trove-ffi manifest or external source.
        bad_ffi_path = copy.deepcopy(graph)
        for pkg in bad_ffi_path["packages"]:
            if pkg["name"] == "trove-ffi":
                pkg["manifest_path"] = str(self.root / "other/trove-ffi/Cargo.toml")
        with self.assertRaises(RuntimeError):
            electron_bindings.validate_host(self.origin, bad_ffi_path)

        # Reject mismatched pinned rust-runtime / rust-state IDs.
        for rt_name in ("rust-runtime", "rust-state"):
            bad = copy.deepcopy(graph)
            for pkg in bad["packages"]:
                if pkg["name"] == rt_name:
                    pkg["id"] = f"registry+crates-io#{rt_name}@0.1.0"
            with self.subTest(runtime=rt_name), self.assertRaises(RuntimeError):
                electron_bindings.validate_host(self.origin, bad)

        # Reject duplicate package entry.
        dup = copy.deepcopy(graph)
        dup["packages"].append(copy.deepcopy(dup["packages"][-1]))
        with self.assertRaises(RuntimeError):
            electron_bindings.validate_host(self.origin, dup)

    def test_verify_compiled_feature_surface_rejects_missing_or_wrong_feature_exports(self):
        populate_generated_package(self.package)
        electron_bindings.verify_node_exports(self.package, smoke=False)

        dts_path = self.package / "src/ffi/components/trove_ffi/index.d.ts"
        original_dts = dts_path.read_text()

        # Missing `native-file-bindings` symbol (`connectDaemon`) -> fails!
        dts_path.write_text(original_dts.replace("connectDaemon", "removedSymbol"))
        with self.assertRaises(RuntimeError):
            electron_bindings.verify_node_exports(self.package, smoke=False)

        # Missing `owned-byte-bindings` symbol (`copyBytes`) -> fails!
        dts_path.write_text(original_dts.replace("copyBytes", "removedCopy"))
        with self.assertRaises(RuntimeError):
            electron_bindings.verify_node_exports(self.package, smoke=False)

        for symbol in ("copyInto", "onlineMedia", "revokeOnlineMedia", "TroveMediaBrowser", "TroveMediaPairing",
                       "pairedImports", "TroveNasImports", "NasImportPage",
                       "TroveMetalPresenter", "TroveDisplayCriteria", "MediaRenderReport"):
            dts_path.write_text(original_dts + f"\nexport function {symbol}(): void;\n")
            with self.subTest(symbol=symbol), self.assertRaisesRegex(RuntimeError, symbol):
                electron_bindings.verify_node_exports(self.package, smoke=False)
        dts_path.write_text(original_dts)

        # Missing feature symbol in generated `native/node.rs` -> fails!
        node_rs = self.package / "native/node.rs"
        original_rs = node_rs.read_text()
        for symbol in ("TroveMetalPresenter", "TroveMediaBrowser", "TroveMediaPairing", "TroveNasImports", "online_media", "paired_imports"):
            node_rs.write_text(original_rs + f"\nuse trove_ffi::{symbol};\n")
            with self.subTest(symbol=symbol), self.assertRaisesRegex(RuntimeError, symbol):
                electron_bindings.verify_node_exports(self.package, smoke=False)
        node_rs.write_text(original_rs.replace("copy_bytes", "copy_into"))
        with self.assertRaises(RuntimeError):
            electron_bindings.verify_node_exports(self.package, smoke=False)

    def test_ui_smoke_requires_its_host_feature_and_exclusive_exports(self):
        smoke = load_electron_bindings(smoke=True)
        self.assertEqual(smoke.PACKAGE, self.target / "bindings/ui-smoke-electron")
        self.assertEqual(smoke.RECEIPT, self.root / ".artifacts/ui-smoke-electron/bindings.json")
        populate_generated_package(smoke.PACKAGE)
        argv = smoke.build_command(Path("weft-bindgen"), self.target, profile="release")
        features = ["native-file-bindings", "owned-byte-bindings", "ui-smoke"]
        self.assertEqual(argv[argv.index("--cargo-feature") + 1], ",".join(features))
        metadata = make_raw_host_metadata(self.root, self.platform, self.origin, smoke=True)
        with patch.object(smoke, "metadata", side_effect=lambda *args: copy.deepcopy(metadata)):
            plan = smoke.build_plan("release", offline=True, build_argv=argv)
            self.assertEqual(plan["cargo_features"], features)
            self.assertEqual(plan["host_feature_args"], ["--features", ",".join(f"trove_ffi/{f}" for f in features)])
            with self.assertRaisesRegex(RuntimeError, "missing required trove-ffi features: ui-smoke"):
                smoke.validate_host(self.origin, self.raw_metadata)

            dts = smoke.PACKAGE / "src/ffi/components/trove_ffi/index.d.ts"
            regular = dts.read_text()
            complete = regular + "".join(f"export function {name}(): void;\n" for name in SMOKE_EXPORTS)
            dts.write_text(complete)
            smoke.artifacts(self.origin, offline=True, plan=plan)
            for symbol in SMOKE_EXPORTS:
                with self.subTest(symbol=symbol):
                    dts.write_text(complete.replace(symbol, "removedSymbol"))
                    with self.assertRaisesRegex(RuntimeError, symbol):
                        smoke.artifacts(self.origin, offline=True, plan=plan)
                    dts.write_text(regular + f"export function {symbol}(): void;\n")
                    with self.assertRaisesRegex(RuntimeError, symbol):
                        electron_bindings.verify_node_exports(smoke.PACKAGE, smoke=False)

    def test_check_plan_rejects_feature_target_profile_or_uniffi_toml_drift(self):
        populate_generated_package(self.package)
        argv = electron_bindings.build_command(Path("weft-bindgen"), self.target, profile="release")
        with patch.object(electron_bindings, "metadata", return_value=copy.deepcopy(self.raw_metadata)):
            plan = electron_bindings.build_plan("release", offline=True, build_argv=argv)
        electron_bindings.check_plan(plan, self.origin)

        for field, bad_value in (
            ("target", "wasm"),
            ("profile", "bench"),
            ("cargo_features", ["native-file-bindings"]),
            ("host_feature_args", ["--features", "trove_ffi/native-file-bindings"]),
            ("artifact", "artifacts/browser/trove.wasm"),
            ("build_argv", ["weft-bindgen", "artifacts", "build", "--target", "node", "--release"]),
        ):
            bad_plan = copy.deepcopy(plan)
            bad_plan[field] = bad_value
            with self.subTest(field=field), self.assertRaises(RuntimeError):
                electron_bindings.check_plan(bad_plan, self.origin)

        (self.manifest.parent / "uniffi.toml").unlink()
        with self.assertRaises(RuntimeError):
            electron_bindings.check_plan(plan, self.origin)

    def test_build_writes_receipt_and_check_detects_transitive_crate_proto_and_artifact_drift(self):
        fake_generator = self.target / "binding-cache/generator/weft-bindgen"
        fake_generator.parent.mkdir(parents=True, exist_ok=True)
        fake_generator.write_text("#!/bin/sh\nexit 0\n")
        fake_generator.chmod(0o700)

        captured_argv: list[str] = []

        def fake_run_build(argv: list[str], evidence: Path, env: dict[str, str]) -> None:
            captured_argv.extend(argv)
            self.assertEqual(env["CARGO_TARGET_DIR"], str(self.target))
            self.assertEqual(env["CARGO_NET_OFFLINE"], "true")
            self.assertEqual(env["WEFT_CARGO_CONSUMER_TARGET"], str(self.package.parent))
            populate_generated_package(self.package)
            electron_bindings.write(evidence / "bindings.json", {"argv": argv, "exit_code": 0})

        with (
            patch.object(electron_bindings, "owned_target", return_value=self.target),
            patch.object(electron_bindings, "build_generator", return_value=fake_generator),
            patch.object(electron_bindings, "run_build", side_effect=fake_run_build),
            patch.object(electron_bindings, "metadata", side_effect=lambda *a, **kw: copy.deepcopy(self.raw_metadata)),
            patch.object(sys, "stdout", io.StringIO()) as stdout,
        ):
            args = electron_bindings.parse_args(["--offline", "build", "--release"])
            electron_bindings.build(args)
            self.assertEqual(stdout.getvalue().strip(), str(self.package))

        self.assertIn("--release", captured_argv)
        self.assertEqual(
            captured_argv[captured_argv.index("--cargo-feature") + 1],
            "native-file-bindings,owned-byte-bindings",
        )
        self.assertTrue(self.receipt.is_file())
        receipt = json.loads(self.receipt.read_text())
        self.assertEqual(receipt["schema"], electron_bindings.RECEIPT_SCHEMA)
        self.assertEqual(receipt["build"], "passed")
        self.assertEqual(receipt["plan"]["profile"], "release")
        self.assertEqual(receipt["artifacts"]["entry"], "src/index.node.js")
        self.assertEqual(receipt["artifacts"]["types"], "src/ffi/node/index.d.ts")
        self.assertEqual(receipt["artifacts"]["node_addon"], "artifacts/node/trove_ffi_napi_host.node")

        # Verify P1-5: ALL reachable local workspace crates & shared proto files are covered in receipt!
        covered_names = {entry["name"] for entry in receipt["workspace_inputs"]["covered_crates"]}
        self.assertEqual(
            covered_names,
            {"trove-core", "trove-ffi", "trove-host", "trove-management", "trove-ui"},
        )
        self.assertEqual(receipt["workspace_inputs"]["proto_roots"], ["proto"])
        self.assertIn("proto/trove/management/v1/management.proto", receipt["workspace_inputs"]["files"])
        self.assertIn("crates/trove-management/src/lib.rs", receipt["workspace_inputs"]["files"])
        self.assertIn("crates/trove-host/src/lib.rs", receipt["workspace_inputs"]["files"])

        # Clean check passes.
        before = self.receipt.read_bytes()
        self.assertEqual(receipt["sources"]["trove"]["revision"], "b" * 40)
        self.origin["trove"]["revision"] = "f" * 40
        (self.root / "tools/web-bindings.py").write_text("unrelated Web edit")
        with (
            patch.object(electron_bindings, "metadata", side_effect=lambda *a, **kw: copy.deepcopy(self.raw_metadata)),
            patch.object(sys, "stdout", io.StringIO()) as stdout,
        ):
            electron_bindings.check(offline=True)
            self.assertIn("receipt sha256=", stdout.getvalue())

        self.assertEqual(self.receipt.read_bytes(), before)

        # P1-5 Drift A: Mutating a transitive local workspace crate (`crates/trove-management/src/lib.rs`) fails check!
        mgmt_src = self.root / "crates/trove-management/src/lib.rs"
        original_mgmt = mgmt_src.read_text()
        mgmt_src.write_text(original_mgmt + "// uncommitted edit\n")
        with (
            patch.object(electron_bindings, "metadata", side_effect=lambda *a, **kw: copy.deepcopy(self.raw_metadata)),
            self.assertRaises(RuntimeError),
        ):
            electron_bindings.check(offline=True)
        mgmt_src.write_text(original_mgmt)

        # P1-5 Drift B: Mutating a shared `proto/**/*.proto` file fails check!
        proto_file = self.root / "proto/trove/management/v1/management.proto"
        original_proto = proto_file.read_text()
        proto_file.write_text(original_proto + "// proto schema edit\n")
        with (
            patch.object(electron_bindings, "metadata", side_effect=lambda *a, **kw: copy.deepcopy(self.raw_metadata)),
            self.assertRaises(RuntimeError),
        ):
            electron_bindings.check(offline=True)
        proto_file.write_text(original_proto)

        # Drift C: Mutating the generated `.node` binary fails check.
        addon_path = self.package / "artifacts/node/trove_ffi_napi_host.node"
        original_addon = addon_path.read_bytes()
        addon_path.write_bytes(original_addon + b"tampered")
        with (
            patch.object(electron_bindings, "metadata", side_effect=lambda *a, **kw: copy.deepcopy(self.raw_metadata)),
            self.assertRaises(RuntimeError),
        ):
            electron_bindings.check(offline=True)
        addon_path.write_bytes(original_addon)

        # Drift D: Changed platform/crate sources fail check.
        drifted_origin = copy.deepcopy(self.origin)
        drifted_origin["trove_inputs"]["Cargo.toml"] = "0" * 64
        with (
            patch.object(self, "origin", drifted_origin),
            patch.object(electron_bindings, "metadata", side_effect=lambda *a, **kw: copy.deepcopy(self.raw_metadata)),
            self.assertRaises(RuntimeError),
        ):
            electron_bindings.check(offline=True)

        # Drift E: Duplicate `.node` binary fails check.
        extra_addon = self.package / "artifacts/node/extra.node"
        extra_addon.write_bytes(b"extra")
        with (
            patch.object(electron_bindings, "metadata", side_effect=lambda *a, **kw: copy.deepcopy(self.raw_metadata)),
            self.assertRaises(RuntimeError),
        ):
            electron_bindings.check(offline=True)
        extra_addon.unlink()

        # Drift F: Missing receipt fails check.
        self.receipt.unlink()
        with self.assertRaises(RuntimeError):
            electron_bindings.check(offline=True)

    def mock_generation(self):
        self.enterContext(patch.multiple(
            electron_bindings,
            owned_target=lambda target: self.target,
            build_generator=lambda origin, env: self.target / "weft-bindgen",
            metadata=lambda *args: copy.deepcopy(self.raw_metadata),
            run_build=lambda *args: populate_generated_package(self.package),
        ))
        self.enterContext(patch.object(sys, "stdout", io.StringIO()))

    def test_check_requires_script_evidence_and_current_scripts(self):
        self.mock_generation()
        electron_bindings.main(["--offline", "build"])
        before = self.receipt.read_bytes()
        for name in ("tools/electron-bindings.py", "tools/apple_sources.py"):
            with self.subTest(name=name):
                old = json.loads(before)
                del old["sources"]["trove_inputs"][name]
                electron_bindings.write(self.receipt, old)
                with self.assertRaises(RuntimeError):
                    electron_bindings.check(True)
                self.receipt.write_bytes(before)
                script = self.root / name
                script.write_text("changed")
                with self.assertRaises(RuntimeError):
                    electron_bindings.check(True)
                script.unlink()
                with self.assertRaises(RuntimeError):
                    electron_bindings.check(True)
                script.write_text(script.name)
                self.assertEqual(self.receipt.read_bytes(), before)

    def test_check_rejects_invalid_revision_on_either_side_and_other_source_drift(self):
        self.mock_generation()
        electron_bindings.main(["--offline", "build"])
        before = self.receipt.read_bytes()
        for revision in (None, 123, "A" * 40, "a" * 39, "a" * 40 + "\n"):
            with self.subTest(revision=revision):
                old = json.loads(before)
                old["sources"]["trove"]["revision"] = revision
                electron_bindings.write(self.receipt, old)
                with self.assertRaisesRegex(RuntimeError, "Trove revision"):
                    electron_bindings.check(True)
                self.receipt.write_bytes(before)
                with patch.dict(self.origin["trove"], revision=revision):
                    with self.assertRaisesRegex(RuntimeError, "Trove revision"):
                        electron_bindings.check(True)
        self.origin["trove"]["revision"] = "f" * 40
        for section, change in (("trove", {"root": "/other"}), ("platform", {"revision": "d" * 40}),
                                ("trove_inputs", {"Cargo.lock": "changed"})):
            with self.subTest(section=section), patch.dict(self.origin[section], change), self.assertRaises(RuntimeError):
                electron_bindings.check(True)
        self.assertEqual(self.receipt.read_bytes(), before)

    def test_build_rejects_revision_and_script_changes_during_generation(self):
        self.mock_generation()

        def generate(*args):
            populate_generated_package(self.package)
            if change == "revision":
                self.origin["trove"]["revision"] = "f" * 40
            else:
                (self.root / "tools" / change).write_text("changed")

        for change in ("revision", "electron-bindings.py", "apple_sources.py"):
            with self.subTest(change=change), patch.object(electron_bindings, "run_build", generate):
                with self.assertRaisesRegex(RuntimeError, "sources changed during build"):
                    electron_bindings.main(["--offline", "build"])
                self.assertFalse(self.receipt.exists())

    def test_build_refuses_receipt_when_sources_or_proto_change_during_build(self):
        fake_generator = self.target / "binding-cache/generator/weft-bindgen"
        fake_generator.parent.mkdir(parents=True, exist_ok=True)
        fake_generator.write_text("#!/bin/sh\nexit 0\n")
        fake_generator.chmod(0o700)

        proto_file = self.root / "proto/trove/management/v1/management.proto"

        def mutate_proto_during_build(argv: list[str], evidence: Path, env: dict[str, str]) -> None:
            populate_generated_package(self.package)
            proto_file.write_text(proto_file.read_text() + "// mutated mid-build\n")

        with (
            patch.object(electron_bindings, "owned_target", return_value=self.target),
            patch.object(electron_bindings, "build_generator", return_value=fake_generator),
            patch.object(electron_bindings, "run_build", side_effect=mutate_proto_during_build),
            patch.object(electron_bindings, "metadata", side_effect=lambda *a, **kw: copy.deepcopy(self.raw_metadata)),
            self.assertRaises(RuntimeError),
        ):
            args = electron_bindings.parse_args(["--offline", "build"])
            electron_bindings.build(args)
        self.assertFalse(self.receipt.exists())

    def test_build_and_check_serialize_via_checkout_bindings_lock_and_atomic_receipt(self):
        import fcntl
        import threading

        fake_generator = self.target / "binding-cache/generator/weft-bindgen"
        fake_generator.parent.mkdir(parents=True, exist_ok=True)
        fake_generator.write_text("#!/bin/sh\nexit 0\n")
        fake_generator.chmod(0o700)

        events: list[str] = []
        build_entered = threading.Event()
        check_attempting_lock = threading.Event()
        release_build = threading.Event()
        check_error: list[BaseException] = []

        def blocked_run_build(argv: list[str], evidence: Path, env: dict[str, str]) -> None:
            events.append("build:start")
            # Prove exclusive checkout lock is genuinely held during build.
            lock_path = self.receipt.parent / ".bindings.lock"
            self.assertTrue(lock_path.is_file())
            with lock_path.open("rb") as probe:
                with self.assertRaises(BlockingIOError):
                    fcntl.flock(probe.fileno(), fcntl.LOCK_SH | fcntl.LOCK_NB)
            build_entered.set()
            assert check_attempting_lock.wait(timeout=5.0), "check thread never started"
            assert release_build.wait(timeout=5.0), "timed out waiting to release build"
            populate_generated_package(self.package)
            events.append("build:populated")

        def run_concurrent_check() -> None:
            try:
                assert build_entered.wait(timeout=5.0)
                check_attempting_lock.set()
                release_build.set()
                electron_bindings.check(offline=True)
                events.append("check:done")
            except BaseException as exc:  # pragma: no cover
                check_error.append(exc)

        worker = threading.Thread(target=run_concurrent_check)
        with (
            patch.object(electron_bindings, "owned_target", return_value=self.target),
            patch.object(electron_bindings, "build_generator", return_value=fake_generator),
            patch.object(electron_bindings, "run_build", side_effect=blocked_run_build),
            patch.object(
                electron_bindings,
                "metadata",
                side_effect=lambda *a, **kw: copy.deepcopy(self.raw_metadata),
            ),
            patch.object(sys, "stdout", io.StringIO()),
        ):
            worker.start()
            args = electron_bindings.parse_args(["--offline", "build"])
            electron_bindings.build(args)
            worker.join(timeout=5.0)
        self.assertEqual(check_error, [])
        self.assertEqual(events, ["build:start", "build:populated", "check:done"])
        # Verify no leftover temp receipt files exist alongside atomic receipt.
        leftovers = list(self.receipt.parent.glob(f".{self.receipt.name}.*"))
        self.assertEqual(leftovers, [])


if __name__ == "__main__":
    unittest.main()
