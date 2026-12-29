"""Regression tests for cross-worktree Apple binding cache, tamper checks, and consumer contracts."""
from __future__ import annotations

import argparse
import importlib
import io
import json
import os
from pathlib import Path
import plistlib
import shutil
import subprocess
import sys
import tempfile
import threading
import time
import tomllib
import unittest
from unittest.mock import Mock, patch

TOOLS_DIR = Path(__file__).resolve().parent
with patch.object(sys, "path", [str(TOOLS_DIR), *sys.path]):
    apple_sources = importlib.import_module("apple_sources")
    apple = importlib.import_module("apple")


def _write_fake_apple_bundle(bindings_dir: Path, *, payload: bytes = b"fake-macho") -> None:
    """Create a realistic managed Apple bindings tree including Catalyst versioned symlinks."""
    bindings_dir.mkdir(parents=True, exist_ok=True)
    (bindings_dir / ".uniffi-managed-owner").write_text("uniffi-managed-package\n")
    (bindings_dir / ".gitignore").write_text("*\n")
    src = bindings_dir / "src/ffi/swift"
    src.mkdir(parents=True, exist_ok=True)
    (src / "trove_ffi.swift").write_text("// generated swift\n")

    package = bindings_dir / "artifacts/apple"
    swift_sources = package / "Sources/TroveFfiApple"
    swift_sources.mkdir(parents=True, exist_ok=True)
    (package / "Package.swift").write_text(
        '// swift-tools-version: 6.0\n'
        'import PackageDescription\n'
        'let package = Package(\n'
        '    name: "TroveFfiApple",\n'
        '    platforms: [.iOS("16.0"), .macCatalyst("16.0")],\n'
        '    products: [.library(name: "TroveFfiApple", targets: ["TroveFfiApple"])],\n'
        '    targets: [\n'
        '        .binaryTarget(name: "trove_ffiFFI", path: "trove_ffi.xcframework"),\n'
        '        .target(name: "TroveFfiApple", dependencies: ["trove_ffiFFI"], path: "Sources/TroveFfiApple"),\n'
        '    ]\n'
        ')\n'
    )
    (swift_sources / "TroveFfiApple.swift").write_text("@_exported import trove_ffiFFI\n")

    xcfw = package / "trove_ffi.xcframework"
    xcfw.mkdir(parents=True, exist_ok=True)
    info = {
        "AvailableLibraries": [
            {
                "LibraryIdentifier": "ios-arm64-simulator",
                "LibraryPath": "trove_ffiFFI.framework",
                "SupportedArchitectures": ["arm64"],
                "SupportedPlatform": "ios",
                "SupportedPlatformVariant": "simulator",
            },
            {
                "LibraryIdentifier": "ios-arm64-maccatalyst",
                "LibraryPath": "trove_ffiFFI.framework",
                "SupportedArchitectures": ["arm64"],
                "SupportedPlatform": "ios",
                "SupportedPlatformVariant": "maccatalyst",
            },
        ]
    }
    (xcfw / "Info.plist").write_bytes(plistlib.dumps(info))

    sim_fw = xcfw / "ios-arm64-simulator/trove_ffiFFI.framework"
    (sim_fw / "Headers").mkdir(parents=True, exist_ok=True)
    (sim_fw / "Headers/trove_ffiFFI.h").write_text("// header\n")
    (sim_fw / "trove_ffiFFI").write_bytes(b"SIM:" + payload)

    cat_fw = xcfw / "ios-arm64-maccatalyst/trove_ffiFFI.framework"
    ver_a = cat_fw / "Versions/A"
    (ver_a / "Headers").mkdir(parents=True, exist_ok=True)
    (ver_a / "Modules").mkdir(parents=True, exist_ok=True)
    (ver_a / "Resources").mkdir(parents=True, exist_ok=True)
    (ver_a / "Headers/trove_ffiFFI.h").write_text("// header\n")
    (ver_a / "Modules/module.modulemap").write_text("framework module trove_ffiFFI {}\n")
    (ver_a / "Resources/Info.plist").write_text("{}\n")
    (ver_a / "trove_ffiFFI").write_bytes(b"CAT:" + payload)
    (cat_fw / "Versions/Current").symlink_to("A")
    (cat_fw / "Headers").symlink_to("Versions/Current/Headers")
    (cat_fw / "Modules").symlink_to("Versions/Current/Modules")
    (cat_fw / "Resources").symlink_to("Versions/Current/Resources")
    (cat_fw / "trove_ffiFFI").symlink_to("Versions/Current/trove_ffiFFI")


def _fake_vtool(argv: list[str], cwd: Path = apple_sources.ROOT, *, env=None) -> str:
    if argv[:2] == ["pkg-config", "--modversion"]:
        return "63.1.102"
    if argv[:2] == ["xcrun", "vtool"]:
        path = argv[-1]
        if "maccatalyst" in path:
            return "platform MACCATALYST\n"
        if "simulator" in path:
            return "platform IOSSIMULATOR\n"
        return "platform IOS\n"
    if argv[:2] == ["rustc", "-vV"]:
        return "rustc 1.88.0 (fixture)\nhost: aarch64-apple-darwin\n"
    if argv[:2] == ["cargo", "-Vv"]:
        return "cargo 1.88.0 (fixture)\n"
    if argv[:2] == ["xcrun", "swiftc"]:
        return "Apple Swift version 6.1 (fixture)\n"
    if argv[:2] == ["xcrun", "--sdk"]:
        return f"sdk-{argv[2]}-18.2\n"
    if argv[:3] == ["rustup", "target", "list"]:
        return "aarch64-apple-ios-sim\naarch64-apple-ios-macabi\naarch64-apple-ios\n"
    raise AssertionError(f"Unexpected command in fixture: {argv}")


class AppleBindingsCacheTests(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(self.enterContext(tempfile.TemporaryDirectory())).resolve()
        self.cache_dir = self.tmp / "shared-cache"
        self.prov_dir = self.tmp / "shared-provenance"
        self.cargo_home = self.tmp / "cargo-home"
        self.cargo_home.mkdir()
        self.gen_dir = self.tmp / "weft-source/tools/weft-bindgen"
        (self.gen_dir / "src").mkdir(parents=True)
        (self.gen_dir / "Cargo.toml").write_text('[package]\nname = "weft-bindgen"\n')
        (self.gen_dir / "Cargo.lock").write_text("version = 4\n")
        (self.gen_dir / "src/main.rs").write_text("fn main() {}\n")
        self.gen_bin = self.tmp / "weft-bindgen-bin"
        self.gen_bin.write_text("#!/bin/sh\nexit 0\n")
        self.gen_bin.chmod(0o700)

    def _make_worktree(self, name: str, *, revision: str, swift_text: str = "struct View {}", rust_text: str = "pub fn api() {}"):
        root = self.tmp / name / "trove"
        (root / "crates/trove-ffi/src").mkdir(parents=True)
        (root / "crates/trove-ffi/Cargo.toml").write_text('[package]\nname = "trove-ffi"\n')
        (root / "crates/trove-ffi/src/lib.rs").write_text(rust_text)
        (root / "apps/apple/Sources").mkdir(parents=True)
        (root / "apps/apple/Sources/App.swift").write_text(swift_text)
        (root / "tools").mkdir(parents=True)
        shutil.copy2(TOOLS_DIR / "apple.py", root / "tools/apple.py")
        shutil.copy2(TOOLS_DIR / "apple_sources.py", root / "tools/apple_sources.py")
        (root / "Cargo.toml").write_text("[workspace]\n")
        (root / "Cargo.lock").write_text("version = 4\n")
        (root / "rust-toolchain.toml").write_text('[toolchain]\nchannel = "1.88.0"\n')
        target = root / "target"
        target.mkdir()
        trove_inputs = {
            "Cargo.toml": apple_sources.digest(root / "Cargo.toml"),
            "Cargo.lock": apple_sources.digest(root / "Cargo.lock"),
            "rust-toolchain.toml": apple_sources.digest(root / "rust-toolchain.toml"),
            **{f"crates/trove-ffi/{k}": v for k, v in apple_sources.hashes_excluding_target(root / "crates/trove-ffi").items()},
        }
        facts = {
            "trove": {"root": str(root), "revision": revision},
            "platform": {
                "root": str(self.tmp / name / "weft-checkout"),
                "revision": "1" * 40,
                "status": "",
                "diff_sha256": "2" * 64,
                "untracked_sha256": {},
            },
            "platform_source": f"git+https://github.com/EverglowStudio/weft.git?rev={'1' * 40}#{'1' * 40}",
            "uniffi": {
                "root": str(self.tmp / name / "weft-checkout/uniffi-rs"),
                "revision": "3" * 40,
                "status": "",
                "diff_sha256": "4" * 64,
                "untracked_sha256": {},
            },
            "uniffi_gitlink": "3" * 40,
            "runtime": {
                "rust-runtime": "git+https://github.com/EverglowStudio/rust-runtime.git?rev=aaaa#aaaa",
                "rust-state": "git+https://github.com/EverglowStudio/rust-state.git?rev=bbbb#bbbb",
            },
            "generator_manifest": str(self.gen_dir / "Cargo.toml"),
            "generator_lock": apple_sources.digest(self.gen_dir / "Cargo.lock"),
            "cargo_target_directory": str(target),
            "trove_inputs": trove_inputs,
        }
        return root, facts

    def _run_bindings(self, root: Path, facts: dict, *, no_cache: bool = False, extra_env: dict | None = None,
                      build_counter: list[int] | None = None, payload: bytes = b"macho-v1",
                      native_sha: str = "native", verified_sha: str | None = None, profile: str = "debug"):
        out = root / ".artifacts/apple"
        package = out / "bindings/artifacts/apple"
        report = out / "bindings.json"
        evidence = out / f"evidence/run-{len(build_counter or [])}-{id(facts)}"
        evidence.mkdir(parents=True, exist_ok=True)
        env = {
            "HOME": str(self.tmp),
            "CARGO_HOME": str(self.cargo_home),
            "TROVE_APPLE_BINDINGS_CACHE_DIR": str(self.cache_dir),
            "TROVE_APPLE_BINDINGS_PROVENANCE_DIR": str(self.prov_dir),
            "CARGO_BUILD_JOBS": "2",
            "CARGO_INCREMENTAL": "0",
            "IPHONEOS_DEPLOYMENT_TARGET": "16.0",
            "IPHONESIMULATOR_DEPLOYMENT_TARGET": "16.0",
            **(extra_env or {}),
        }
        args = argparse.Namespace(offline=True, target=[apple.TARGETS[1]] if apple.SMOKE else list(apple.TARGETS),
                                  no_cache=no_cache, profile=profile)

        def fake_run(argv, ev, name, *, env, cwd=root):
            self.assertEqual(name, "bindings")
            target = Path(facts["cargo_target_directory"])
            if apple.SMOKE:
                target /= "binding-cache/ui-smoke"
                self.assertEqual(env.get("CARGO_BUILD_BUILD_DIR"), str(target))
            self.assertEqual(env["CARGO_TARGET_DIR"], str(target))
            self.assertEqual(env["WEFT_CARGO_CONSUMER_ROOT"], str(root))
            self.assertEqual(env["WEFT_CARGO_CONSUMER_TARGET"], facts["cargo_target_directory"])
            if build_counter is not None:
                build_counter.append(1)
            pkg_dir = Path(argv[argv.index("--package-dir") + 1])
            _write_fake_apple_bundle(pkg_dir, payload=payload)
            self.assertEqual("--release" in argv, profile == "release")
            self.assertEqual(argv[argv.index("--cargo-feature") + 1],
                             "apple-bindings,ui-smoke" if apple.SMOKE else "apple-bindings")
            if apple.SMOKE:
                package = pkg_dir / "artifacts/apple"
                symbols = "uiSmokeObserveJson seedUiSmokeOpfs startUiSmokeRecording finishUiSmokeRecording"
                (package / "Sources/TroveFfiApple/Test.swift").write_text("// " + symbols)
                plist = package / "trove_ffi.xcframework/Info.plist"
                metadata = plistlib.loads(plist.read_bytes())
                metadata["AvailableLibraries"] = metadata["AvailableLibraries"][1:]
                plist.write_bytes(plistlib.dumps(metadata))
            return "ok"

        with (
            patch.object(apple_sources, "ROOT", root),
            patch.object(apple, "ROOT", root),
            patch.object(apple, "OUT", out),
            patch.object(apple, "PACKAGE", package),
            patch.object(apple, "REPORT", report),
            patch.object(apple, "sources", return_value=facts),
            patch.object(apple, "native_dependencies", side_effect=[{"sha256": native_sha},
                                                                  {"sha256": verified_sha or native_sha}]) as native,
            patch.object(apple_sources, "binary_artifact", return_value=self.gen_bin) as mock_gen,
            patch.object(apple, "run", side_effect=fake_run),
            patch.object(apple_sources, "output", side_effect=_fake_vtool),
            patch.object(apple, "output", side_effect=_fake_vtool),
            patch.object(sys, "stdout", io.StringIO()),
            patch.object(sys, "stderr", io.StringIO()) as stderr,
        ):
            apple.bindings(args, evidence, env)
            self.assertEqual(native.call_args.args[2]["CARGO_TARGET_DIR"], facts["cargo_target_directory"])
            if mock_gen.called:
                directory = (Path(facts["cargo_target_directory"]) / "binding-cache/generator"
                             / facts["platform"]["revision"])
                self.assertEqual(mock_gen.call_args.args[3:], ("--target-dir", str(directory)))
                self.assertEqual(mock_gen.call_args.args[2]["CARGO_BUILD_BUILD_DIR"], str(directory))
            self.assertEqual([c.args[4] if len(c.args) > 4 else "verify" for c in native.call_args_list],
                             ["prepare", "verify"])
        return json.loads(report.read_text()), evidence, mock_gen.call_count, stderr.getvalue()

    def test_smoke_host_before_and_after_cli(self):
        for cli_first in (False, True):
            with self.subTest(cli_first=cli_first), patch.object(apple, "SMOKE", True):
                root, facts = self._make_worktree(str(cli_first), revision="a" * 40)
                if cli_first:
                    (root / "target/binding-cache/ui-smoke/debug/examples").mkdir(parents=True)
                self._run_bindings(root, facts, no_cache=True,
                                   extra_env={"CARGO_BUILD_BUILD_DIR": str(root / "target")})

    def test_smoke_rejects_redirected_host(self):
        root, facts = self._make_worktree("redirect", revision="a" * 40)
        host = root / "target/binding-cache/ui-smoke"
        host.mkdir(parents=True)
        (host / "debug").symlink_to(self.tmp)
        with patch.object(apple, "SMOKE", True), self.assertRaisesRegex(RuntimeError, "outside"):
            self._run_bindings(root, facts, no_cache=True)

    def test_regular_debug_and_release_bindings_never_share_an_entry(self):
        root, facts = self._make_worktree("profiles", revision="a" * 40)
        keys = {}
        for profile in ("debug", "release", "debug", "release"):
            with self.subTest(profile=profile):
                receipt, evidence, calls, _ = self._run_bindings(root, facts, profile=profile)
                self.assertEqual(receipt["profile"], profile)
                self.assertEqual(receipt["cache_hit"], profile in keys)
                self.assertEqual(calls, int(profile not in keys))
                self.assertEqual(json.loads((evidence / "cache-identity.json").read_text())["identity"]["profile"], profile)
                self.assertEqual(keys.setdefault(profile, receipt["cache_key"]), receipt["cache_key"])
        self.assertNotEqual(keys["debug"], keys["release"])

    def test_smoke_uses_debug_and_checks_profile_inputs_separately(self):
        root, facts = self._make_worktree("smoke", revision="a" * 40)
        prod, _, _, _ = self._run_bindings(root, facts)
        with patch.object(apple, "SMOKE", True):
            args = {"extra_env": {"CARGO_PROFILE_DEV_DEBUG": "0"}}
            first, evidence, calls, _ = self._run_bindings(root, facts, **args)
            self.assertEqual(calls, 1)
            record = json.loads((evidence / "cache-identity.json").read_text())["identity"]
            self.assertEqual(record["profile"], "debug")
            self.assertEqual(record["cargo_features"], ["apple-bindings", "ui-smoke"])
            self.assertNotEqual(prod["cache_key"], first["cache_key"])
            hot, _, calls, _ = self._run_bindings(root, facts, **args)
            self.assertEqual(calls, 0)
            self.assertTrue(hot["cache_hit"])
            changed, _, calls, _ = self._run_bindings(root, facts, extra_env={"CARGO_PROFILE_DEV_DEBUG": "1"})
            self.assertEqual(calls, 1)
            self.assertNotEqual(changed["cache_key"], first["cache_key"])
        regular, _, calls, _ = self._run_bindings(root, facts)
        self.assertEqual(calls, 0)
        self.assertEqual(regular["cache_key"], prod["cache_key"])

    def test_native_changes_invalidate_cache_and_reject_drift_on_restore(self):
        root, facts = self._make_worktree("wt-native", revision="a" * 40, swift_text="struct A {}")
        builds = []
        first, *_ = self._run_bindings(root, facts, build_counter=builds)
        second, *_ = self._run_bindings(root, facts, build_counter=builds, native_sha="new")
        self.assertNotEqual(first["cache_key"], second["cache_key"])
        self.assertEqual(second["native_dependencies"], {"sha256": "new"})
        with self.assertRaisesRegex(RuntimeError, "native_dependencies/sha256"):
            self._run_bindings(root, facts, build_counter=builds, native_sha="new", verified_sha="changed")
        self.assertEqual(builds, [1, 1])
        self.assertFalse((root / ".artifacts/apple/bindings.json").exists())

    def test_cross_worktree_cache_hit_preserves_target_contract_and_skips_rust_build(self):
        root_a, facts_a = self._make_worktree("wt-a", revision="a" * 40, swift_text="struct A {}")
        root_b, facts_b = self._make_worktree("wt-b", revision="b" * 40, swift_text="struct B { let changed = true }")

        builds: list[int] = []
        receipt_a, ev_a, gen_a, _ = self._run_bindings(root_a, facts_a, build_counter=builds)
        self.assertEqual(builds, [1])
        self.assertEqual(gen_a, 1)
        self.assertFalse(receipt_a["cache_hit"])
        self.assertTrue(json.loads((ev_a / "cache.json").read_text())["stored"])
        self.assertEqual(receipt_a["sources"]["cargo_target_directory"], str(root_a / "target"))

        # Verify cache identity contains ZERO local checkout or target absolute paths.
        identity_json = (ev_a / "cache-identity.json").read_text()
        self.assertEqual(json.loads(identity_json)["identity"]["cargo_features"], ["apple-bindings"])
        manifest = tomllib.loads((TOOLS_DIR.parent / "crates/trove-ffi/Cargo.toml").read_text())
        self.assertIn("native-file-bindings", manifest["features"]["apple-bindings"])
        for forbidden in (str(root_a), facts_a["cargo_target_directory"], facts_a["platform"]["root"],
                          facts_a["uniffi"]["root"], facts_a["generator_manifest"], facts_a["trove"]["revision"]):
            self.assertNotIn(forbidden, identity_json)

        # Second worktree with different path, different Trove commit, different Swift, different CARGO_BUILD_JOBS -> HIT!
        receipt_b, ev_b, gen_b, stderr_b = self._run_bindings(
            root_b, facts_b, build_counter=builds, extra_env={"CARGO_BUILD_JOBS": "8"}
        )
        self.assertEqual(builds, [1])
        self.assertEqual(gen_b, 0)
        self.assertTrue(receipt_b["cache_hit"])
        self.assertIn("Reused cached Apple bindings", stderr_b)
        self.assertEqual(receipt_b["cache_key"], receipt_a["cache_key"])
        self.assertEqual(receipt_b["artifacts"], receipt_a["artifacts"])
        # Worktree B receipt keeps its own checkout's cargo_target_directory and sources.
        self.assertEqual(receipt_b["sources"]["cargo_target_directory"], str(root_b / "target"))
        self.assertEqual(receipt_b["sources"]["trove"]["revision"], "b" * 40)
        # apple.py build staleness check passes directly on Worktree B's restored receipt.
        with patch.object(apple, "output", side_effect=_fake_vtool):
            restored_artifacts = apple.check_package(root_b / ".artifacts/apple/bindings/artifacts/apple")
        stale = apple.changes(
            {"rust": apple.rust_inputs(receipt_b["sources"]), "artifacts": receipt_b["artifacts"]},
            {"rust": apple.rust_inputs(facts_b), "artifacts": restored_artifacts},
        )
        self.assertEqual(stale, [])
        # Catalyst framework relative symlinks must remain symlinks after restore.
        cat_fw = root_b / ".artifacts/apple/bindings/artifacts/apple/trove_ffi.xcframework/ios-arm64-maccatalyst/trove_ffiFFI.framework"
        self.assertTrue((cat_fw / "Versions/Current").is_symlink())
        self.assertEqual(os.readlink(cat_fw / "Versions/Current"), "A")
        self.assertTrue((cat_fw / "trove_ffiFFI").is_symlink())
        self.assertEqual(os.readlink(cat_fw / "trove_ffiFFI"), "Versions/Current/trove_ffiFFI")
        self.assertEqual(json.loads((ev_b / "cache.json").read_text())["status"], "hit")

    def test_tampered_cache_entry_is_rejected_and_falls_back_to_cold_build(self):
        root_a, facts_a = self._make_worktree("wt-tamper-a", revision="a" * 40)
        root_b, facts_b = self._make_worktree("wt-tamper-b", revision="b" * 40)
        builds: list[int] = []
        receipt_a, _, _, _ = self._run_bindings(root_a, facts_a, build_counter=builds, payload=b"v1")
        entry_dir = self.cache_dir / "entries" / receipt_a["cache_key"]
        self.assertTrue(entry_dir.is_dir())

        # Case 1: Tamper with cached binary bytes -> SHA-256 mismatch rejects cache & rebuilds.
        cached_bin = (
            entry_dir
            / "bindings/artifacts/apple/trove_ffi.xcframework/ios-arm64-simulator/trove_ffiFFI.framework/trove_ffiFFI"
        )
        cached_bin.write_bytes(b"TAMPERED")
        receipt_b, ev_b, gen_b, stderr_b = self._run_bindings(root_b, facts_b, build_counter=builds, payload=b"v2")
        self.assertEqual(builds, [1, 1])
        self.assertEqual(gen_b, 1)
        self.assertFalse(receipt_b["cache_hit"])
        self.assertIn("tampered:", stderr_b)
        self.assertTrue(json.loads((ev_b / "cache.json").read_text())["status"].startswith("tampered:"))
        self.assertFalse(json.loads((ev_b / "cache.json").read_text())["stored"])
        self.assertEqual(cached_bin.read_bytes(), b"TAMPERED")

        # Case 2: Escaping symlink added to cache entry -> rejected cleanly.
        escape = entry_dir / "bindings/escape"
        outside = self.tmp / "outside.txt"
        outside.write_text("secret")
        escape.symlink_to(os.path.relpath(outside, escape.parent))
        artifacts, status = apple_sources.restore_apple_bindings_cache(
            self.cache_dir, receipt_b["cache_key"], list(apple.TARGETS),
            root_b / ".artifacts/apple/restored", apple.check_package, provenance_dir=self.prov_dir,
        )
        self.assertIsNone(artifacts)
        self.assertTrue(status.startswith("tampered:"), status)
        self.assertFalse((root_b / ".artifacts/apple/restored").exists())
        escape.unlink()

        # Case 2b: Escaping .swiftpm directory symlink injected into cache entry -> rejected cleanly (Finding 4).
        outside_dir = self.tmp / "outside-swiftpm"
        outside_dir.mkdir()
        (outside_dir / "leak.txt").write_text("secret")
        swiftpm_link = entry_dir / "bindings/artifacts/apple/.swiftpm"
        swiftpm_link.symlink_to(os.path.relpath(outside_dir, swiftpm_link.parent))
        artifacts, status = apple_sources.restore_apple_bindings_cache(
            self.cache_dir, receipt_b["cache_key"], list(apple.TARGETS),
            root_b / ".artifacts/apple/restored", apple.check_package, provenance_dir=self.prov_dir,
        )
        self.assertIsNone(artifacts)
        self.assertTrue(status.startswith("tampered:"), status)
        self.assertFalse((root_b / ".artifacts/apple/restored").exists())
        swiftpm_link.unlink()

        # Case 2c: Even an unexpected real .swiftpm directory in cache entry -> rejected cleanly.
        swiftpm_link.mkdir()
        artifacts, status = apple_sources.restore_apple_bindings_cache(
            self.cache_dir, receipt_b["cache_key"], list(apple.TARGETS),
            root_b / ".artifacts/apple/restored", apple.check_package, provenance_dir=self.prov_dir,
        )
        self.assertIsNone(artifacts)
        self.assertTrue(status.startswith("tampered:"), status)
        swiftpm_link.rmdir()

        # Case 3: Extra unexpected file in cache entry -> rejected cleanly.
        extra = entry_dir / "bindings/unexpected.txt"
        extra.write_text("injected")
        artifacts, status = apple_sources.restore_apple_bindings_cache(
            self.cache_dir, receipt_b["cache_key"], list(apple.TARGETS),
            root_b / ".artifacts/apple/restored", apple.check_package, provenance_dir=self.prov_dir,
        )
        self.assertIsNone(artifacts)
        self.assertTrue(status.startswith("tampered:"), status)
        extra.unlink()

        # Case 4: Hardlinked file (st_nlink > 1) -> rejected cleanly.
        alias = self.tmp / "hardlink-alias"
        os.link(cached_bin, alias)
        try:
            artifacts, status = apple_sources.restore_apple_bindings_cache(
                self.cache_dir, receipt_b["cache_key"], list(apple.TARGETS),
                root_b / ".artifacts/apple/restored", apple.check_package, provenance_dir=self.prov_dir,
            )
            self.assertIsNone(artifacts)
            self.assertTrue(status.startswith("tampered:"), status)
        finally:
            alias.unlink()

    def test_rewritten_cache_and_colocated_entry_json_rejected_by_independent_provenance(self):
        root_a, facts_a = self._make_worktree("wt-prov-a", revision="a" * 40)
        root_b, facts_b = self._make_worktree("wt-prov-b", revision="b" * 40)
        builds: list[int] = []
        receipt_a, _, _, _ = self._run_bindings(root_a, facts_a, build_counter=builds, payload=b"authentic")
        key = receipt_a["cache_key"]
        entry_dir = self.cache_dir / "entries" / key

        # Rewrite BOTH cached payload AND colocated entry.json consistently with the same cache_key.
        shutil.rmtree(entry_dir / "bindings")
        _write_fake_apple_bundle(entry_dir / "bindings", payload=b"forged-binary")
        apple_sources._strip_group_other_write(entry_dir / "bindings")
        files, symlinks, dirs = apple_sources._bundle_inventory(entry_dir / "bindings", require_single_link=True)
        with patch.object(apple, "output", side_effect=_fake_vtool):
            forged_artifacts = apple.check_package(entry_dir / "bindings/artifacts/apple")
        colocated = json.loads((entry_dir / "entry.json").read_text(encoding="utf-8"))
        colocated.update(
            files=files,
            symlinks=symlinks,
            dirs=dirs,
            artifacts_sha256=forged_artifacts["sha256"],
            libraries=forged_artifacts["libraries"],
        )
        (entry_dir / "entry.json").write_text(json.dumps(colocated, indent=2, sort_keys=True) + "\n", encoding="utf-8")

        # Colocated verification alone would match, but independent provenance MUST reject it!
        artifacts, status = apple_sources.restore_apple_bindings_cache(
            self.cache_dir, key, list(apple.TARGETS),
            root_b / ".artifacts/apple/restored", apple.check_package, provenance_dir=self.prov_dir,
        )
        self.assertIsNone(artifacts)
        self.assertEqual(status, "tampered:provenance_mismatch")
        self.assertFalse((root_b / ".artifacts/apple/restored").exists())

        # Full apple.bindings rejects forged cache and falls back to cold rebuild.
        receipt_b, ev_b, gen_b, stderr_b = self._run_bindings(root_b, facts_b, build_counter=builds, payload=b"rebuilt")
        self.assertEqual(builds, [1, 1])
        self.assertEqual(gen_b, 1)
        self.assertFalse(receipt_b["cache_hit"])
        self.assertIn("provenance_mismatch", stderr_b)

        # Missing provenance or permissive provenance mode or colocated provenance dir are also rejected.
        prov_file = self.prov_dir / f"{key}.json"
        saved = prov_file.read_bytes()
        prov_file.chmod(0o644)
        _, bad_mode = apple_sources.restore_apple_bindings_cache(
            self.cache_dir, key, list(apple.TARGETS),
            root_b / ".artifacts/apple/restored", apple.check_package, provenance_dir=self.prov_dir,
        )
        self.assertEqual(bad_mode, "tampered:unsafe_provenance")
        prov_file.unlink()
        _, missing = apple_sources.restore_apple_bindings_cache(
            self.cache_dir, key, list(apple.TARGETS),
            root_b / ".artifacts/apple/restored", apple.check_package, provenance_dir=self.prov_dir,
        )
        self.assertEqual(missing, "tampered:missing_provenance")
        prov_file.write_bytes(saved)
        prov_file.chmod(0o600)
        _, colocated_err = apple_sources.restore_apple_bindings_cache(
            self.cache_dir, key, list(apple.TARGETS),
            root_b / ".artifacts/apple/restored", apple.check_package, provenance_dir=self.cache_dir / "prov",
        )
        self.assertIn("separate", colocated_err)

    def test_checkout_lock_serializes_concurrent_bindings_and_publishes_atomically(self):
        root, facts = self._make_worktree("wt-concurrent", revision="c" * 40)
        out = root / ".artifacts/apple"
        package = out / "bindings/artifacts/apple"
        report = out / "bindings.json"
        out.mkdir(parents=True, exist_ok=True)
        # Seed an existing active package to exercise atomic_replace_dir swap too.
        _write_fake_apple_bundle(out / "bindings", payload=b"old-active")
        env = {
            "HOME": str(self.tmp),
            "CARGO_HOME": str(self.cargo_home),
            "TROVE_APPLE_BINDINGS_CACHE_DIR": str(self.cache_dir),
            "TROVE_APPLE_BINDINGS_PROVENANCE_DIR": str(self.prov_dir),
            "CARGO_BUILD_JOBS": "2",
            "CARGO_INCREMENTAL": "0",
            "IPHONEOS_DEPLOYMENT_TARGET": "16.0",
            "IPHONESIMULATOR_DEPLOYMENT_TARGET": "16.0",
        }
        events: list[str] = []
        entered_first = threading.Event()
        active_builds = 0
        max_concurrent = 0
        state_lock = threading.Lock()

        def slow_run(argv, ev, name, *, env, cwd=root):
            nonlocal active_builds, max_concurrent
            with state_lock:
                active_builds += 1
                max_concurrent = max(max_concurrent, active_builds)
                events.append("build-start")
            entered_first.set()
            time.sleep(0.15)
            pkg_dir = Path(argv[argv.index("--package-dir") + 1])
            _write_fake_apple_bundle(pkg_dir, payload=b"concurrent-v2")
            with state_lock:
                active_builds -= 1
                events.append("build-end")
            return "ok"

        results: list[dict] = []
        errors: list[BaseException] = []

        def worker(idx: int):
            ev = out / f"evidence/conc-{idx}"
            ev.mkdir(parents=True, exist_ok=True)
            args = argparse.Namespace(offline=True, target=list(apple.TARGETS), no_cache=False, profile="debug")
            try:
                apple.bindings(args, ev, dict(env))
                results.append(json.loads(report.read_text()))
            except BaseException as exc:
                errors.append(exc)

        with (
            patch.object(apple_sources, "ROOT", root),
            patch.object(apple, "ROOT", root),
            patch.object(apple, "OUT", out),
            patch.object(apple, "PACKAGE", package),
            patch.object(apple, "REPORT", report),
            patch.object(apple, "sources", return_value=facts),
            patch.object(apple, "native_dependencies", return_value={"sha256": "native"}),
            patch.object(apple, "owned_target", side_effect=lambda v: Path(v).resolve()),
            patch.object(apple, "build_generator", return_value=self.gen_bin),
            patch.object(apple, "run", side_effect=slow_run),
            patch.object(apple_sources, "output", side_effect=_fake_vtool),
            patch.object(apple, "output", side_effect=_fake_vtool),
            patch.object(sys, "stdout", io.StringIO()),
            patch.object(sys, "stderr", io.StringIO()),
        ):
            t1 = threading.Thread(target=worker, args=(1,))
            t2 = threading.Thread(target=worker, args=(2,))
            t1.start()
            self.assertTrue(entered_first.wait(timeout=5))
            t2.start()
            t1.join(timeout=10)
            t2.join(timeout=10)
            self.assertEqual(errors, [])
            self.assertEqual(len(results), 2)
            # Only ONE cold build ran; the second waiter serialized on OUT/.bindings.lock and hit cache!
            self.assertEqual(max_concurrent, 1)
            self.assertEqual(events, ["build-start", "build-end"])
            self.assertEqual(sorted(r["cache_hit"] for r in results), [False, True])
            live_artifacts = apple.check_package(package)
            live_receipt = json.loads(report.read_text())
            self.assertEqual(live_receipt["artifacts"], live_artifacts)
            self.assertEqual(
                (package / "trove_ffi.xcframework/ios-arm64-simulator/trove_ffiFFI.framework/trove_ffiFFI").read_bytes(),
                b"SIM:concurrent-v2",
            )

    def test_default_target_cold_build_and_no_cache_flag(self):
        root_a, facts_a = self._make_worktree("wt-cold-a", revision="a" * 40)
        root_b, facts_b = self._make_worktree("wt-cold-b", revision="b" * 40)
        builds: list[int] = []
        # Cold build when cache is empty populates cache.
        receipt_a, ev_a, gen_a, _ = self._run_bindings(root_a, facts_a, build_counter=builds)
        self.assertEqual(builds, [1])
        self.assertEqual(gen_a, 1)
        self.assertEqual(json.loads((ev_a / "cache.json").read_text())["status"], "miss")
        # --no-cache forces a cold build even when a valid cache entry exists.
        receipt_b, ev_b, gen_b, _ = self._run_bindings(root_b, facts_b, no_cache=True, build_counter=builds)
        self.assertEqual(builds, [1, 1])
        self.assertEqual(gen_b, 1)
        self.assertFalse(receipt_b["cache_hit"])
        self.assertEqual(json.loads((ev_b / "cache.json").read_text()), {"cache_key": receipt_b["cache_key"], "status": "disabled", "stored": False})

    def test_rust_or_generator_or_flags_change_invalidates_cache_key(self):
        root_a, facts_a = self._make_worktree("wt-key-a", revision="a" * 40, rust_text="pub fn v1() {}")
        root_b, facts_b = self._make_worktree("wt-key-b", revision="b" * 40, rust_text="pub fn v2() {}")
        base_env = {
            "HOME": str(self.tmp),
            "CARGO_HOME": str(self.cargo_home),
            "IPHONEOS_DEPLOYMENT_TARGET": "16.0",
            "IPHONESIMULATOR_DEPLOYMENT_TARGET": "16.0",
        }
        with patch.object(apple_sources, "output", side_effect=_fake_vtool), patch.object(apple_sources, "ROOT", root_a):
            key_a = apple_sources.shareable_cache_key(
                apple_sources.shareable_cache_identity(facts_a, apple.TARGETS, base_env)
            )
            key_b = apple_sources.shareable_cache_key(
                apple_sources.shareable_cache_identity(facts_b, apple.TARGETS, base_env)
            )
            key_device = apple_sources.shareable_cache_key(
                apple_sources.shareable_cache_identity(facts_a, (*apple.TARGETS, "aarch64-apple-ios"), base_env)
            )
            key_flags = apple_sources.shareable_cache_key(
                apple_sources.shareable_cache_identity(facts_a, apple.TARGETS, {**base_env, "RUSTFLAGS": "-C opt-level=s"})
            )
            key_build_rustflags = apple_sources.shareable_cache_key(
                apple_sources.shareable_cache_identity(
                    facts_a, apple.TARGETS, {**base_env, "CARGO_BUILD_RUSTFLAGS": "-C debuginfo=2"}
                )
            )
            # CARGO_TARGET_DIR and CARGO_BUILD_JOBS must NOT change the shareable key.
            key_same = apple_sources.shareable_cache_key(
                apple_sources.shareable_cache_identity(
                    facts_a,
                    apple.TARGETS,
                    {**base_env, "CARGO_TARGET_DIR": "/other/target", "CARGO_BUILD_JOBS": "9",
                     "CARGO_BUILD_TARGET_DIR": "/other/t", "CARGO_BUILD_BUILD_DIR": "/other/b"},
                )
            )
            # Ancestor .cargo/config.toml and CARGO_HOME/config.toml MUST change the shareable key.
            ancestor_cfg = root_a.parent / ".cargo/config.toml"
            ancestor_cfg.parent.mkdir(parents=True, exist_ok=True)
            ancestor_cfg.write_text('[build]\nrustflags = ["-C", "target-cpu=native"]\n')
            key_ancestor_cfg = apple_sources.shareable_cache_key(
                apple_sources.shareable_cache_identity(facts_a, apple.TARGETS, base_env)
            )
            ancestor_cfg.unlink()
            home_cfg = self.cargo_home / "config.toml"
            home_cfg.write_text('[target.aarch64-apple-ios-macabi]\nrustflags = ["-C", "opt-level=z"]\n')
            key_home_cfg = apple_sources.shareable_cache_key(
                apple_sources.shareable_cache_identity(facts_a, apple.TARGETS, base_env)
            )
            home_cfg.unlink()
            (self.gen_dir / "src/main.rs").write_text("fn main() { /* changed */ }\n")
            key_gen = apple_sources.shareable_cache_key(
                apple_sources.shareable_cache_identity(facts_a, apple.TARGETS, base_env)
            )
        self.assertEqual(key_a, key_same)
        self.assertNotEqual(key_a, key_b)
        self.assertNotEqual(key_a, key_device)
        self.assertNotEqual(key_a, key_flags)
        self.assertNotEqual(key_a, key_build_rustflags)
        self.assertNotEqual(key_a, key_ancestor_cfg)
        self.assertNotEqual(key_a, key_home_cfg)
        self.assertNotEqual(key_a, key_gen)

    def test_symlinked_rust_source_file_is_rejected(self):
        root, _ = self._make_worktree("wt-symlink-src", revision="d" * 40)
        external = self.tmp / "external.rs"
        external.write_text("pub fn sneaky() {}\n")
        link = root / "crates/trove-ffi/src/linked.rs"
        link.symlink_to(external)
        with self.assertRaisesRegex(RuntimeError, "Symlinked source input"):
            apple_sources.hashes_excluding_target(root / "crates/trove-ffi")
        link.unlink()
        # Symlinked directory inside crate is also rejected.
        ext_dir = self.tmp / "external-mod"
        ext_dir.mkdir()
        (ext_dir / "mod.rs").write_text("pub fn sneaky() {}\n")
        dir_link = root / "crates/trove-ffi/src/extmod"
        dir_link.symlink_to(ext_dir)
        with self.assertRaisesRegex(RuntimeError, "Symlinked source input"):
            apple_sources.hashes_excluding_target(root / "crates/trove-ffi")

    def test_dev_link_cache_identity_strips_all_local_checkout_paths(self):
        root_a, facts_a = self._make_worktree("wt-dev-a", revision="a" * 40)
        root_b, facts_b = self._make_worktree("wt-dev-b", revision="b" * 40)
        for root, facts in ((root_a, facts_a), (root_b, facts_b)):
            platform_root = facts["platform"]["root"]
            facts["platform_source"] = None
            facts["platform"]["libraries"] = {
                "rust-runtime": {"root": f"{platform_root}/rust-runtime", "revision": "5" * 40, "status": "", "diff_sha256": "6" * 64, "untracked_sha256": {}},
                "rust-state": {"root": f"{platform_root}/rust-state", "revision": "7" * 40, "status": "", "diff_sha256": "8" * 64, "untracked_sha256": {}},
            }
            facts["runtime"] = {
                "rust-runtime": f"path+file://{platform_root}/rust-runtime#0.1.0",
                "rust-state": f"path+file://{platform_root}/rust-state#0.1.0",
            }
        env = {"IPHONEOS_DEPLOYMENT_TARGET": "16.0", "IPHONESIMULATOR_DEPLOYMENT_TARGET": "16.0"}
        with patch.object(apple_sources, "output", side_effect=_fake_vtool):
            with patch.object(apple_sources, "ROOT", root_a):
                ident_a = apple_sources.shareable_cache_identity(facts_a, apple.TARGETS, env)
            with patch.object(apple_sources, "ROOT", root_b):
                ident_b = apple_sources.shareable_cache_identity(facts_b, apple.TARGETS, env)
        self.assertEqual(ident_a, ident_b)
        self.assertEqual(apple_sources.shareable_cache_key(ident_a), apple_sources.shareable_cache_key(ident_b))
        blob = json.dumps(ident_a)
        for forbidden in (str(root_a), facts_a["platform"]["root"], facts_a["uniffi"]["root"]):
            self.assertNotIn(forbidden, blob)

    def test_sources_preserves_cargo_target_directory_contract_for_all_consumers(self):
        """Verify sources() preserves cargo_target_directory and owned_target() for all 4 consumers."""
        root = self.tmp / "consumer-check/trove"
        weft = self.tmp / "consumer-check/weft"
        uniffi = weft / "uniffi-rs"
        gen = weft / "tools/weft-bindgen"
        target = root / "target"
        for directory in (
            root / "crates/trove-ffi/src",
            root / "crates/trove-browser-contract/src",
            root / "crates/trove-browser-contract/target/debug",
            root / "proto",
            target,
            uniffi,
            gen / "src",
        ):
            directory.mkdir(parents=True, exist_ok=True)
        (root / "Cargo.toml").write_text("[workspace]\n")
        (root / "Cargo.lock").write_text("version = 4\n")
        (root / "crates/trove-ffi/src/lib.rs").write_text("pub fn ok() {}\n")
        (root / "crates/trove-browser-contract/src/lib.rs").write_text("pub fn contract() {}\n")
        (root / "crates/trove-browser-contract/target/debug/ignored").write_text("build output")
        (root / "proto/api.proto").write_text("syntax = \"proto3\";\n")
        (gen / "Cargo.toml").write_text('[package]\nname = "weft-bindgen"\n')
        (gen / "Cargo.lock").write_text("version = 4\n")
        weft_rev = "a" * 40
        uniffi_rev = "b" * 40
        src = f"git+https://github.com/EverglowStudio/weft.git?rev={weft_rev}#{weft_rev}"
        (weft / "Cargo.toml").write_text(
            '[workspace.dependencies]\n'
            f'rust-runtime = {{ git = "https://github.com/EverglowStudio/rust-runtime.git", rev = "{weft_rev}" }}\n'
            f'rust-state = {{ git = "https://github.com/EverglowStudio/rust-state.git", rev = "{weft_rev}" }}\n'
        )
        root_meta = {
            "target_directory": str(target),
            "build_directory": str(target),
            "packages": [
                {"name": name, "source": src, "id": f"{name}-id", "manifest_path": str(weft / "crates" / name / "Cargo.toml")}
                for name in ("weft-core", "weft-storage", "weft-ui", "weft-media", "weft-archive", "weft-liberika", "erika")
            ]
            + [
                {"name": name, "source": src, "id": f"{name}-id", "manifest_path": str(uniffi / name / "Cargo.toml")}
                for name in ("uniffi", "uniffi_core", "uniffi_macros", "uniffi_pipeline")
            ]
            + [
                {
                    "name": name,
                    "source": f"git+https://github.com/EverglowStudio/{name}.git?rev={weft_rev}#{weft_rev}",
                    "id": f"{name}-id",
                    "manifest_path": str(weft / name / "Cargo.toml"),
                }
                for name in ("rust-runtime", "rust-state")
            ],
        }
        gen_meta = {
            "workspace_members": ["weft-bindgen-id"],
            "packages": [
                {"name": "weft-bindgen", "source": None, "id": "weft-bindgen-id", "manifest_path": str(gen / "Cargo.toml")},
                *[
                    {"name": name, "source": None, "id": f"gen-{name}", "manifest_path": str(uniffi / name / "Cargo.toml")}
                    for name in ("uniffi", "uniffi_core", "uniffi_macros", "uniffi_pipeline", "uniffi_bindgen", "uniffi_bindgen_javascript")
                ],
            ],
        }

        def fake_meta(manifest: Path, offline: bool, *args: str) -> dict:
            return root_meta if manifest == root / "Cargo.toml" else gen_meta

        def fake_output(argv: list[str], cwd: Path = root, *, env=None) -> str:
            if argv[:2] == ["git", "rev-parse"]:
                return weft_rev if cwd == weft else uniffi_rev if cwd == uniffi else "c" * 40
            if argv[:2] == ["git", "ls-tree"]:
                return f"160000 commit {uniffi_rev}\tuniffi-rs"
            if argv[:2] == ["git", "diff"] or argv[:2] == ["git", "status"] or argv[:2] == ["git", "ls-files"]:
                return ""
            if argv[:2] == ["cargo", "locate-project"]:
                return str(root / "Cargo.toml")
            raise AssertionError(f"Unexpected output call: {argv} in {cwd}")

        with (
            patch.object(apple_sources, "ROOT", root),
            patch.object(apple_sources, "metadata", side_effect=fake_meta),
            patch.object(apple_sources, "output", side_effect=fake_output),
        ):
            erika = next(pkg for pkg in root_meta["packages"] if pkg["name"] == "erika")
            with patch.dict(erika, source=None), self.assertRaisesRegex(RuntimeError, "erika"):
                apple_sources.sources(offline=True)
            origin = apple_sources.sources(offline=True)
            # Contract required by apple.py, node-smoke.py, web-bindings.py, electron-bindings.py:
            for key in (
                "trove", "platform", "platform_source", "uniffi", "uniffi_gitlink",
                "runtime", "generator_manifest", "generator_lock", "cargo_target_directory", "trove_inputs",
            ):
                self.assertIn(key, origin)
            self.assertEqual(origin["cargo_target_directory"], str(target))
            self.assertEqual(apple_sources.owned_target(origin["cargo_target_directory"]), target)
            # Verify crates/trove-browser-contract/src and proto/ are hashed, while target/ is excluded.
            self.assertIn("crates/trove-browser-contract/src/lib.rs", origin["trove_inputs"])
            self.assertIn("proto/api.proto", origin["trove_inputs"])
            self.assertNotIn("crates/trove-browser-contract/target/debug/ignored", origin["trove_inputs"])
            # Verify all local consumer scripts still index cargo_target_directory cleanly.
            for script in ("apple.py", "node-smoke.py", "web-bindings.py"):
                text = (TOOLS_DIR / script).read_text(encoding="utf-8")
                self.assertIn('["cargo_target_directory"]', text)
                self.assertIn("owned_target(", text)
            node_smoke_py = (TOOLS_DIR / "node-smoke.py").read_text(encoding="utf-8")
            self.assertIn("src/ffi/node/platform.js", node_smoke_py)
            node_smoke_mjs = (TOOLS_DIR / "node-smoke.mjs").read_text(encoding="utf-8")
            self.assertIn("releaseReference", node_smoke_mjs)
            self.assertNotIn("library.dispose()", node_smoke_mjs)

    def test_hashes_excluding_target_ignores_regular_ds_store_but_rejects_symlink_ds_store(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "src").mkdir()
            (root / "src/lib.rs").write_text("pub fn ok() {}\n")
            baseline = apple_sources.hashes_excluding_target(root)
            (root / ".DS_Store").write_bytes(b"\x00\x00\x00\x01Bud1")
            (root / "src/.DS_Store").write_bytes(b"\x00\x00\x00\x01Bud1")
            self.assertEqual(apple_sources.hashes_excluding_target(root), baseline)
            (root / ".DS_Store").unlink()

    def test_owned_target_accepts_verified_external_build_root_and_rejects_unverified(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp).resolve()
            root = base / "trove"
            root.mkdir()
            build_base = base / "weft-build"
            build_base.mkdir(mode=0o700)
            owner_dir = build_base / "task-b" / "trove"
            owner_dir.mkdir(parents=True, mode=0o700)
            (owner_dir / "CACHEDIR.TAG").write_text("Signature: 8a477f597d28d172789f06886806bc55\n")
            (owner_dir / ".build-root.lock").touch(mode=0o600)
            (owner_dir / "owner.json").write_text(json.dumps({
                "schema": "weft-build-root-v1",
                "task": "task-b",
                "task_dir": "task-b",
                "workspace_root": str(root),
            }))
            with patch.object(apple_sources, "ROOT", root), \
                 patch.dict(os.environ, {"WEFT_BUILD_ROOT_BASE": str(build_base), "WEFT_TASK_ID": "task-b"}):
                self.assertEqual(apple_sources.owned_target(owner_dir), owner_dir)
                nested = owner_dir / "binding-cache/generator/abc"
                self.assertEqual(apple_sources.owned_target(nested), nested)
                # Symlink inside build root is rejected.
                escape = base / "outside"
                escape.mkdir()
                (owner_dir / "escape").symlink_to(escape)
                with self.assertRaisesRegex(RuntimeError, "outside this checkout"):
                    apple_sources.owned_target(owner_dir / "escape/sub")
                # Wrong workspace_root is rejected.
                (owner_dir / "owner.json").write_text(json.dumps({
                    "schema": "weft-build-root-v1",
                    "task": "task-b",
                    "workspace_root": str(base / "other"),
                }))
                with self.assertRaisesRegex(RuntimeError, "outside this checkout"):
                    apple_sources.owned_target(owner_dir)
            (root / ".DS_Store").symlink_to(root / "src/lib.rs")
            with self.assertRaisesRegex(RuntimeError, "Symlinked source input"):
                apple_sources.hashes_excluding_target(root)




class AppleSmokeTargetsTests(unittest.TestCase):
    def test_smoke_cli_accepts_only_catalyst_bindings(self):
        with tempfile.TemporaryDirectory() as folder, patch.multiple(
            apple, OUT=Path(folder), SMOKE=True, bindgen_environment=Mock(), bindings=Mock()
        ):
            with patch.object(sys, "argv", ["apple.py", "bindings"]):
                apple.main()
            self.assertEqual(apple.bindings.call_args.args[0].target, [apple.TARGETS[1]])
            self.assertEqual(apple.bindings.call_args.args[0].profile, "debug")
            with patch.object(sys, "argv", ["apple.py", "bindings", "--release"]), \
                    patch.object(sys, "stderr"), self.assertRaises(SystemExit):
                apple.main()
            for target in (apple.TARGETS[0], *apple.TV_TARGETS, "aarch64-apple-ios"):
                with self.subTest(target=target), patch.object(sys, "stderr"), patch.object(
                    sys, "argv", ["apple.py", "bindings", "--target", target]
                ), self.assertRaises(SystemExit) as error:
                    apple.main()
                self.assertEqual(error.exception.code, 2)
            apple.bindings.assert_called_once()

    def test_smoke_project_has_a_catalyst_destination(self):
        with tempfile.TemporaryDirectory() as folder, patch.object(apple, "OUT", Path(folder)), \
                patch.object(apple, "SMOKE", True), patch.object(apple, "build") as build, \
                patch.object(sys, "argv", ["apple.py", "--offline", "smoke-project"]):
            apple.main()
            self.assertEqual(build.call_args.args[0].platform, "catalyst")

    def test_smoke_project_does_not_offer_a_shipping_scheme(self):
        with patch.object(apple, "SMOKE", True), patch.object(apple, "build") as build, \
                patch.object(sys, "argv", ["apple.py", "build", "--platform", "catalyst"]), \
                patch.object(sys, "stderr"), self.assertRaises(SystemExit) as error:
            apple.main()
        self.assertEqual(error.exception.code, 2)
        build.assert_not_called()

    def test_smoke_package_cannot_be_substituted_for_a_shipping_build(self):
        with tempfile.TemporaryDirectory() as folder, patch.object(apple, "output", _fake_vtool):
            root = Path(folder) / "bindings"
            _write_fake_apple_bundle(root)
            package = root / "artifacts/apple"
            plist = package / "trove_ffi.xcframework/Info.plist"
            metadata = plistlib.loads(plist.read_bytes())
            with patch.object(apple, "SMOKE", True):
                with self.assertRaises(RuntimeError):
                    apple.check_package(package)
                symbols = "uiSmokeObserveJson seedUiSmokeOpfs startUiSmokeRecording finishUiSmokeRecording"
                (package / "Sources/TroveFfiApple/Test.swift").write_text("// " + symbols)
                with self.assertRaises(RuntimeError):
                    apple.check_package(package)
                metadata["AvailableLibraries"] = metadata["AvailableLibraries"][1:]
                plist.write_bytes(plistlib.dumps(metadata))
                apple.check_package(package, [apple.TARGETS[1]])
            with patch.object(apple, "SMOKE", False), self.assertRaises(RuntimeError):
                apple.check_package(package)

    def test_apple_bindings_cache_lru_utime_hit_and_concurrent_per_key_lock(self):
        import fcntl
        tmp = Path(self.enterContext(tempfile.TemporaryDirectory())).resolve()
        cache_dir = tmp / "shared-cache"
        prov_dir = tmp / "shared-provenance"
        targets = ["aarch64-apple-ios-sim", "aarch64-apple-ios-macabi"]
        gen_sha = "a" * 64
        keys = [apple_sources.shareable_cache_key({"idx": idx}) for idx in range(5)]

        def make_src(idx: int) -> tuple[Path, dict]:
            src = tmp / f"src-{idx}"
            _write_fake_apple_bundle(src, payload=f"payload-{idx}".encode())
            with patch.object(apple, "output", _fake_vtool):
                arts = apple.check_package(src / "artifacts/apple")
            return src, arts

        base_t = time.time() - 300
        for idx in range(3):
            src, arts = make_src(idx)
            apple_sources.store_apple_bindings_cache(
                cache_dir, keys[idx], {"idx": idx}, targets, src, arts, gen_sha,
                provenance_dir=prov_dir,
            )
            entry_dir = cache_dir / "entries" / keys[idx]
            ts = base_t + idx * 10
            os.utime(entry_dir, (ts, ts))
            os.utime(entry_dir / "entry.json", (ts, ts))

        dest = tmp / "restored-k1"
        with patch.object(apple, "output", _fake_vtool):
            restored, status = apple_sources.restore_apple_bindings_cache(
                cache_dir, keys[0], targets, dest, apple.check_package, provenance_dir=prov_dir,
            )
        self.assertEqual(status, "hit")
        self.assertIsNotNone(restored)

        stage_dir = cache_dir / "entries/.stage-active-123"
        stale_dir = cache_dir / "entries/.stale-old-456"
        stage_dir.mkdir(parents=True)
        stale_dir.mkdir(parents=True)

        k2_lock = cache_dir / "locks" / f"{keys[1]}.lock"
        fd = os.open(k2_lock, os.O_RDWR | os.O_CREAT, 0o600)
        try:
            fcntl.flock(fd, fcntl.LOCK_SH)
            src4, arts4 = make_src(3)
            apple_sources.store_apple_bindings_cache(
                cache_dir, keys[3], {"idx": 3}, targets, src4, arts4, gen_sha,
                provenance_dir=prov_dir,
            )
            self.assertTrue((cache_dir / "entries" / keys[1]).is_dir())
            pruned_busy = apple_sources.prune_apple_bindings_cache(
                cache_dir, keep_entries=3, provenance_dir=prov_dir, apply=True, is_protected=lambda _: False,
            )
            self.assertEqual([b["key"] for b in pruned_busy["busy"]], [keys[1]])
            self.assertTrue(stage_dir.is_dir() and stale_dir.is_dir())
        finally:
            os.close(fd)

        pruned = apple_sources.prune_apple_bindings_cache(
            cache_dir, keep_entries=3, provenance_dir=prov_dir, apply=True, is_protected=lambda _: False,
        )
        self.assertEqual([r["key"] for r in pruned["removed"]], [keys[1]])
        self.assertFalse((cache_dir / "entries" / keys[1]).exists())
        self.assertFalse((prov_dir / f"{keys[1]}.json").exists())
        for k in (keys[0], keys[2], keys[3]):
            self.assertTrue((cache_dir / "entries" / k).is_dir())

        # Invalid entry without entry.json is skipped; protected entry is kept; mtime bump skips eviction.
        bad_key = f"{99:064x}"
        (cache_dir / "entries" / bad_key).mkdir(parents=True)
        src5, arts5 = make_src(4)
        apple_sources.store_apple_bindings_cache(
            cache_dir, keys[4], {"idx": 4}, targets, src5, arts5, gen_sha,
            provenance_dir=prov_dir,
        )
        # Protect oldest valid key via is_protected callback -> kept instead of evicted!
        remaining_keys = [k for k in keys if (cache_dir / "entries" / k).is_dir()]
        oldest_key = min(remaining_keys, key=lambda k: (cache_dir / "entries" / k / "entry.json").lstat().st_mtime_ns)
        pruned_pin = apple_sources.prune_apple_bindings_cache(
            cache_dir, keep_entries=1, provenance_dir=prov_dir, apply=False,
            is_protected=lambda p: p.name == oldest_key,
        )
        self.assertIn(oldest_key, [k["key"] for k in pruned_pin["kept"]])
        self.assertIn(bad_key, [s["name"] for s in pruned_pin["skipped"] if s["reason"] == "missing_or_invalid_entry_json"])

        # Concurrent entry.json touch after scan but before delete skips removal cleanly.
        orig_flock = apple_sources.fcntl.flock
        touched = [False]

        def bump_on_lock(fd, op):
            res = orig_flock(fd, op)
            if not touched[0] and (op & fcntl.LOCK_EX):
                touched[0] = True
                for k in remaining_keys:
                    m = cache_dir / "entries" / k / "entry.json"
                    if m.exists():
                        now_ts = time.time() + 100.0
                        os.utime(m, (now_ts, now_ts))
            return res

        with patch.object(apple_sources.fcntl, "flock", side_effect=bump_on_lock):
            pruned_raced = apple_sources.prune_apple_bindings_cache(
                cache_dir, keep_entries=1, provenance_dir=prov_dir, apply=True, is_protected=lambda _: False,
            )
        self.assertEqual(pruned_raced["removed"], [])
        self.assertTrue(any(s["reason"] == "changed_or_touched" for s in pruned_raced["skipped"]))


if __name__ == "__main__":
    unittest.main()
