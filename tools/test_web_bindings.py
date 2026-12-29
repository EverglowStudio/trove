"""Exercise Web generation with Cargo and weft-bindgen stubbed out."""
import argparse
from contextlib import contextmanager
from copy import deepcopy
import fcntl
import importlib
import json
import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

with patch.object(sys, "path", [str(Path(__file__).parent), *sys.path]):
    web = importlib.import_module("web-bindings")
    import apple_sources


class WebBindings(unittest.TestCase):
    def setUp(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory())).resolve()
        self.target = root / "target/binding-cache/ui-smoke"
        self.library = self.target / "debug/from-cargo.dylib"
        self.library.parent.mkdir(parents=True)
        self.library.touch()
        self.manifest = root / "crates/trove-ffi/Cargo.toml"
        self.message = dict(reason="compiler-artifact", manifest_path=str(self.manifest),
                            target=dict(name="trove_ffi", crate_types=["lib", "cdylib", "staticlib"]),
                            features=["ui-smoke"], filenames=["other.rlib", str(self.library)])
        self.enterContext(patch.object(apple_sources, "ROOT", root))
        self.enterContext(patch.multiple(web, ROOT=root, RECEIPT=root / "receipt.json", SMOKE=True,
                                         PACKAGE=root / "target/bindings/ui-smoke-wasm"))
        (root / "tools").mkdir()
        for name in ("web-bindings.py", "apple_sources.py"):
            (root / "tools" / name).write_text(name)
        self.origin = {"trove": {"root": str(root), "revision": "a" * 40},
                       "trove_inputs": {"Cargo.lock": "lock"}, "platform": {"revision": "c" * 40},
                       "cargo_target_directory": str(root / "target"), "generator_manifest": "manifest"}
        self.enterContext(patch.object(apple_sources, "sources", side_effect=lambda offline: deepcopy(self.origin)))
        self.metadata = self.enterContext(patch.object(web, "metadata"))
        self.build_generator = self.enterContext(patch.object(web, "build_generator", return_value="weft-bindgen"))
        self.real_artifacts = web.artifacts
        self.enterContext(patch.object(web, "artifacts", return_value={}))
        self.generator = self.enterContext(patch.object(web, "run", return_value={}))
        self.enterContext(patch.object(web, "cache_identity", return_value={}))
        self.enterContext(patch.object(web, "cache_artifacts", return_value={}))
        self.enterContext(patch.object(web, "digest", return_value="f" * 64))
        self.enterContext(patch.object(apple_sources, "restore_bindings_cache", return_value=(None, "miss")))
        self.enterContext(patch.object(apple_sources, "store_bindings_cache"))
        self.cargo = self.enterContext(patch.object(web, "output", return_value=json.dumps(self.message)))

    def build(self, release=False):
        web.build(argparse.Namespace(target_dir=None, offline=True, release=release))
        return self.generator.call_args.args[0]

    def test_task_keeps_generation_evidence_outside_checkout_and_receipt_local(self):
        output = web.ROOT / "output"
        for smoke, name in ((False, "web"), (True, "ui-smoke-wasm")):
            receipt = web.ROOT / ".artifacts" / name / "bindings.json"
            for assigned in (None, web.ROOT / "target"):
                with (self.subTest(smoke=smoke, assigned=assigned),
                      patch.multiple(web, SMOKE=smoke, RECEIPT=receipt),
                      patch.dict(os.environ, WEFT_TASK_OUTPUT=str(output)),
                      patch.object(apple_sources, "_task_assigned_build_root", return_value=assigned)):
                    self.build()
                    original = receipt.read_bytes()
                    evidence = Path(json.loads(original)["evidence"])
                    self.assertEqual(evidence.parent, output / name if assigned else receipt.parent)
                    self.assertTrue((evidence / "sources.json").is_file())
                    self.assertEqual(self.generator.call_args.args[1], evidence)
                    web.check(True)
                    self.assertEqual(receipt.read_bytes(), original)

    def test_check_reuses_only_revision_change_without_rewriting_receipt(self):
        for smoke in (True, False):
            with self.subTest(smoke=smoke), patch.object(web, "SMOKE", smoke):
                self.origin["trove"]["revision"] = "a" * 40
                self.build()
                before = web.RECEIPT.read_bytes()
                self.assertEqual(json.loads(before)["sources"]["trove"]["revision"], "a" * 40)
                self.origin["trove"]["revision"] = "b" * 40
                with patch.object(sys, "argv", ["web-bindings.py", "--offline", "check"]):
                    web.main()
                self.assertEqual(web.RECEIPT.read_bytes(), before)
        self.assertEqual(self.generator.call_count, 2)

    def test_check_rejects_other_source_changes_and_invalid_revisions(self):
        self.build()
        before = web.RECEIPT.read_bytes()
        for change in ({"trove": {"root": "/other", "revision": "b" * 40}},
                       {"platform": {"revision": "d" * 40}}, {"trove_inputs": {"Cargo.lock": "changed"}},
                       {"cargo_target_directory": "/other"}, {"extra": True}):
            with self.subTest(change=change), patch.dict(self.origin, change), self.assertRaises(RuntimeError):
                web.check(True)
        for revision in (None, "abcd", "z" * 40, "a" * 41):
            with self.subTest(revision=revision):
                receipt = json.loads(before)
                receipt["sources"]["trove"]["revision"] = revision
                web.write(web.RECEIPT, receipt)
                with self.assertRaises(RuntimeError):
                    web.check(True)
        web.RECEIPT.write_bytes(before)
        self.origin["trove"]["revision"] = "bad"
        with self.assertRaises(RuntimeError):
            web.check(True)

    def test_script_inputs_required_and_checked(self):
        self.build()
        before = web.RECEIPT.read_bytes()
        (web.ROOT / "tools/electron-bindings.py").write_text("unrelated Electron edit")
        web.check(True)
        for name in ("tools/web-bindings.py", "tools/apple_sources.py"):
            with self.subTest(name=name):
                receipt = json.loads(before)
                del receipt["sources"]["trove_inputs"][name]
                web.write(web.RECEIPT, receipt)
                with self.assertRaises(RuntimeError):
                    web.check(True)
                web.RECEIPT.write_bytes(before)
                script = web.ROOT / name
                script.write_text("changed")
                with self.assertRaises(RuntimeError):
                    web.check(True)
                script.unlink()
                with self.assertRaises(RuntimeError):
                    web.check(True)
                script.write_text(script.name)
                self.assertEqual(web.RECEIPT.read_bytes(), before)

    def test_check_still_validates_artifacts_after_revision_change(self):
        self.build()
        self.origin["trove"]["revision"] = "b" * 40
        web.artifacts.return_value = {"files": {"index.js": "changed"}}
        with self.assertRaises(RuntimeError):
            web.check(True)
        self.assertEqual(web.artifacts.call_count, 2)

    def test_check_rejects_other_mode_after_revision_change(self):
        self.generator.return_value = {
            "schema_version": 1, "target": "wasm", "rust_target": web.TARGET, "profile": "debug",
            "crate": "trove_ffi", "package_dir": str(web.PACKAGE), "manifest_path": str(self.manifest),
            "config": None, "metadata_no_deps": False, "javascript_support_dir": None,
            "wasm_platform_exports": [], "host_manifest_path": str(web.HOST), "cargo_features": ["ui-smoke"],
        }
        self.build()
        self.origin["trove"]["revision"] = "b" * 40
        with patch.multiple(web, SMOKE=False, HOST_FEATURES=[], artifacts=self.real_artifacts):
            with self.assertRaisesRegex(RuntimeError, "cargo_features"):
                web.check(True)

    def test_build_rejects_revision_change_during_generation(self):
        def advance_head(*args):
            self.origin["trove"]["revision"] = "b" * 40
            return {}

        self.generator.side_effect = advance_head
        with self.assertRaisesRegex(RuntimeError, "生成期间"):
            self.build()
        self.assertFalse(web.RECEIPT.exists())

    def test_missing_optional_dependency_stops_before_generator_build(self):
        self.metadata.side_effect = RuntimeError("optional dependency missing")
        for smoke in (True, False):
            with self.subTest(smoke=smoke), patch.object(web, "SMOKE", smoke):
                with self.assertRaisesRegex(RuntimeError, "optional dependency missing"):
                    self.build()
                self.metadata.assert_called_once_with(self.manifest, True, "--all-features")
                self.metadata.reset_mock()
                self.build_generator.assert_not_called()
                self.cargo.assert_not_called()

    def test_smoke(self):
        self.cargo.return_value = "\n".join(map(json.dumps, [
            self.message | {"target": {"name": "dependency"}}, self.message, {"reason": "build-finished"},
        ]))
        command = self.build()
        self.assertIn("--library-path", command)
        self.assertEqual(command[command.index("--library-path") + 1], str(self.library))
        self.assertEqual(command[1:4], ["artifacts", "build", "--plan-json"])
        self.assertNotIn("--release", command)
        self.assertEqual(command[command.index("--cargo-feature") + 1], "ui-smoke")
        argv = self.cargo.call_args.args[0]
        self.assertEqual(argv, ["cargo", "build", "--locked", "--manifest-path", str(self.manifest),
                                "--lib", "--example", "ui_smoke", "--features", "ui-smoke",
                                "--message-format=json-render-diagnostics"])
        env = self.cargo.call_args.kwargs["env"]
        for key in ("CARGO_TARGET_DIR", "CARGO_BUILD_BUILD_DIR"):
            self.assertEqual(env[key], str(self.target))
        self.assertEqual(env["CARGO_NET_OFFLINE"], "true")

    def test_reject_invalid_artifacts(self):
        other = self.library.with_name("another.dylib")
        other.touch()
        outside = self.target / "outside.dylib"
        outside.touch()
        link = self.library.with_name("link.dylib")
        link.symlink_to(outside)
        for change in [
            dict(manifest_path="/other/Cargo.toml"), dict(reason="build-script-executed"),
            dict(target=dict(name="other")), dict(target=dict(name="trove_ffi", crate_types=["lib"])),
            dict(features=[]), dict(features=["native-file-bindings", "ui-smoke"]),
            dict(features=["owned-byte-bindings", "ui-smoke"]), dict(filenames=["other.rlib"]),
            dict(filenames=[str(self.library), str(other)]), dict(filenames=[str(outside)]),
            dict(filenames=[str(link)]), dict(filenames=[str(self.library.with_name("missing.so"))]),
        ]:
            with self.subTest(change=change), self.assertRaises(RuntimeError):
                self.cargo.return_value = json.dumps(self.message | change)
                self.build()
        self.cargo.return_value = "\n".join([json.dumps(self.message)] * 2)
        with self.assertRaises(RuntimeError):
            self.build()
        self.generator.assert_not_called()

    def test_reject_redirected_target_before_cargo(self):
        self.target.rename(self.target.with_name("other"))
        self.target.symlink_to("other")
        with self.assertRaises(RuntimeError):
            self.build()
        self.cargo.assert_not_called()

    def test_release_uses_matching_native_and_browser_profiles(self):
        for smoke in (False, True):
            with self.subTest(smoke=smoke), patch.object(web, "SMOKE", smoke):
                command = self.build(release=True)
                self.assertIn("--release", command)
                self.assertEqual("--cargo-feature" in command, smoke)
                self.assertNotIn("--library-path", command)
                self.cargo.assert_not_called()

    def test_regular_web(self):
        with patch.object(web, "SMOKE", False):
            command = self.build()
        self.assertEqual(self.generator.call_args.args[2]["WEFT_CARGO_CONSUMER_TARGET"], str(web.PACKAGE.parent))
        self.cargo.assert_not_called()
        self.assertEqual(command[1:4], ["artifacts", "build", "--plan-json"])
        self.assertNotIn("--release", command)
        self.assertNotIn("--library-path", command)
        self.assertNotIn("--cargo-feature", command)

    def test_browser_excludes_native_media_in_both_profiles(self):
        smoke_api = "uiSmokeObserveJson seedUiSmokeOpfs startUiSmokeRecording finishUiSmokeRecording"
        for smoke, api in [(False, ""), (True, smoke_api)]:
            with patch.object(web, "SMOKE", smoke):
                api += "\nexport declare class TroveLibrary {}\nexport declare class TroveUiApp {}"
                web.check_web_exports(api)
                for name in ("TroveLibrary", "TroveUiApp"):
                    with self.subTest(smoke=smoke, missing=name), self.assertRaisesRegex(RuntimeError, name):
                        web.check_web_exports(api.replace(name, name + "Image"))
                for symbol in ("TroveMediaBrowser", "TroveMediaPairing", "onlineMedia", "revokeOnlineMedia",
                               "TroveNasImports", "pairedImports", "NasImportPage",
                               "TroveMetalPresenter", "TroveDisplayCriteria", "MediaRenderReport"):
                    with self.subTest(smoke=smoke, symbol=symbol), self.assertRaisesRegex(RuntimeError, symbol):
                        web.check_web_exports(f"{api} {symbol}")


class WebPackageCache(unittest.TestCase):
    def setUp(self):
        self.base = Path(self.enterContext(tempfile.TemporaryDirectory())).resolve()
        self.cache, self.provenance = self.base / "cache", self.base / "provenance"
        self.enterContext(patch.dict(os.environ, TROVE_WEB_BINDINGS_CACHE_DIR=str(self.cache),
                                     TROVE_WEB_BINDINGS_PROVENANCE_DIR=str(self.provenance)))
        self.enterContext(patch.multiple(web, SMOKE=False, HOST_FEATURES=[]))
        self.enterContext(patch.object(web, "metadata"))
        self.enterContext(patch.object(web, "host_graph", side_effect=self.graph))
        self.enterContext(patch.object(apple_sources, "sources", side_effect=self.origin))
        self.tools = self.enterContext(patch.object(apple_sources, "toolchain_identity", return_value={"cargo": "A"}))
        self.compiler = self.enterContext(patch.object(web, "build_generator", return_value=Path(__file__)))
        self.generator = self.enterContext(patch.object(web, "run", side_effect=self.generate))
        self.features = []
        self.args = argparse.Namespace(offline=True, target_dir=None, release=False)

    @contextmanager
    def tree(self, name):
        root = self.base / name / "trove"
        for file in ("tools/apple_sources.py", "tools/web-bindings.py", "crates/trove-ffi/uniffi.toml",
                     "../weft/tools/weft-bindgen/Cargo.toml"):
            (root / file).parent.mkdir(parents=True, exist_ok=True)
            (root / file).write_text(file)
        with (patch.object(apple_sources, "ROOT", root),
              patch.multiple(web, ROOT=root, RECEIPT=root / ".artifacts/web/bindings.json",
                             PACKAGE=root / "target/bindings/wasm")):
            yield root

    def origin(self, offline):
        platform = web.ROOT.parent / "weft"
        return {"trove": {"root": str(web.ROOT), "revision": "a" * 40},
                "platform": {"root": str(platform), "revision": "b" * 40}, "platform_source": None,
                "runtime": {}, "uniffi_gitlink": "c" * 40, "uniffi": {"root": str(platform / "uniffi-rs")},
                "generator_manifest": str(platform / "tools/weft-bindgen/Cargo.toml"), "generator_lock": "lock",
                "trove_inputs": {}, "cargo_target_directory": str(web.ROOT / "target")}

    def graph(self, package, offline):
        platform = web.ROOT.parent / "weft"
        paths = {"trove-ffi": web.ROOT / "crates/trove-ffi", "weft-media": platform / "crates/weft-media"}
        for name in ("uniffi", "uniffi_core", "uniffi_macros", "uniffi_pipeline"):
            paths[name] = platform / "uniffi-rs" / name
        packages = [dict(name=n, id="path+" + p.as_uri() + "#1.0.0", source=None,
                         manifest_path=str(p / "Cargo.toml")) for n, p in paths.items()]
        dep = packages[0]["id"]
        return {"packages": packages, "resolve": {"root": "<generated-host>", "nodes": [
            {"id": "<generated-host>", "dependencies": [dep], "deps": [{"pkg": dep, "name": "ffi"}],
             "features": list(self.features)}]}}

    def generate(self, argv, evidence, env, origin):
        package = web.PACKAGE
        wasm = "artifacts/browser/pkg/trove_ffi_uniffi_js_host_bg.wasm"
        for name in ("index.js", "index.d.ts", "platform.js", "platform.d.ts"):
            file = package / "src/ffi/browser" / name
            file.parent.mkdir(parents=True, exist_ok=True)
            file.write_text("binding")
        declarations = package / "src/ffi/components/trove_ffi/index.d.ts"
        declarations.parent.mkdir(parents=True, exist_ok=True)
        declarations.write_text("TroveLibrary TroveUiApp")
        (package / wasm).parent.mkdir(parents=True, exist_ok=True)
        (package / wasm).write_bytes(b"\0asm\x01\0\0\0")
        manifest = package / web.HOST
        manifest.parent.mkdir(parents=True, exist_ok=True)
        manifest.write_text('[dependencies]\ntrove_ffi = { path = "../../../../../../crates/trove-ffi" }')
        manifest.with_name("Cargo.lock").write_text("lock")
        return dict(schema_version=1, target="wasm", rust_target=web.TARGET, crate="trove_ffi",
                    profile="release" if "--release" in argv else "debug", package_dir=str(package),
                    manifest_path=str(web.ROOT / "crates/trove-ffi/Cargo.toml"), config=None,
                    metadata_no_deps=False, javascript_support_dir=None, wasm_platform_exports=[],
                    host_manifest_path=str(web.HOST), cargo_features=[], host_feature_args=[],
                    wasm_bindgen_target="web", artifact=wasm, host_manifest=manifest.read_text(),
                    host_lock="lock", host_metadata=self.graph(package, True))

    def test_cross_checkout_hit_localizes_verified_graph_and_never_builds(self):
        with self.tree("first tree") as first:
            web.build(self.args)
            original = web.RECEIPT.read_bytes()
            files = apple_sources.hashes(web.PACKAGE)
        with self.tree("second") as second:
            web.build(self.args)
            receipt = json.loads(web.RECEIPT.read_text())
            self.assertTrue(receipt["cache_hit"])
            self.compiler.assert_called_once()
            self.generator.assert_called_once()
            self.assertNotIn(str(first), str(receipt))
            self.assertIn(str(second), receipt["plan"]["manifest_path"])
            self.assertEqual(receipt["plan"]["host_metadata"], self.graph(web.PACKAGE, True))
            self.assertEqual(apple_sources.hashes(web.PACKAGE), files)
            web.check(True)
            with self.assertRaisesRegex(RuntimeError, "profile"):
                web.check(True, True)
            (web.PACKAGE / "unknown").touch()
            with self.assertRaises(RuntimeError):
                web.check(True)
        self.assertEqual((first / ".artifacts/web/bindings.json").read_bytes(), original)
        self.assertEqual(apple_sources.hashes(first / "target/bindings/wasm"), files)

    def test_identity_separates_profiles_features_toolchain_and_configs(self):
        with self.tree("identity") as root:
            origin = self.origin(True)
            debug = web.cache_identity(origin, False)
            self.assertNotEqual(debug, web.cache_identity(origin, True))
            with patch.object(web, "SMOKE", True):
                self.assertNotEqual(debug, web.cache_identity(origin, False))
            with patch.dict(os.environ, CARGO_PROFILE_DEV_DEBUG="2"):
                self.assertNotEqual(debug, web.cache_identity(origin, False))
            self.tools.return_value = {"cargo": "B"}
            self.assertNotEqual(debug, web.cache_identity(origin, False))
            self.tools.return_value = {"cargo": "A"}
            (root / ".cargo").mkdir()
            (root / ".cargo/config.toml").write_text("[build]")
            self.assertNotEqual(debug, web.cache_identity(origin, False))

    def seed_cache(self, name):
        self.tools.return_value = {"cargo": name}
        with self.tree("source-" + name):
            web.build(self.args)
            key = json.loads(web.RECEIPT.read_text())["cache_key"]
        return self.cache / "entries" / key, self.provenance / f"{key}.json"

    def test_default_web_cache_dirs_use_the_same_overrides_as_maintenance(self):
        self.assertEqual(apple_sources.default_web_cache_dirs(), (self.cache, self.provenance))
        with patch.dict(os.environ, clear=True, XDG_CACHE_HOME=str(self.cache), XDG_STATE_HOME=str(self.provenance)):
            self.assertEqual(apple_sources.default_web_cache_dirs(),
                             (self.cache / "trove/web-bindings", self.provenance / "trove/web-bindings-provenance"))

    def test_rejected_entry_survives_cold_rebuild(self):
        for problem in ("provenance", "extra", "sibling", "tampered", "graph", "plan"):
            with self.subTest(problem=problem):
                entry, proof = self.seed_cache(problem)
                if problem == "provenance":
                    proof.unlink()
                elif problem in ("extra", "sibling"):
                    parent = entry / "bindings" if problem == "extra" else entry
                    (parent / "unsaved-notes.txt").write_text("keep me")
                elif problem == "tampered":
                    (entry / "bindings/src/ffi/browser/index.js").write_text("modified")
                elif problem == "graph":
                    self.features.append("other")
                else:
                    meta = json.loads((entry / "entry.json").read_text())
                    meta["artifacts_sha256"]["plan"]["manifest_path"] = "/fake/Cargo.toml"
                    web.write(entry / "entry.json", meta)
                original = apple_sources.hashes(entry)
                inode = entry.stat().st_ino
                provenance = proof.read_bytes() if proof.exists() else None
                with self.tree(problem):
                    web.build(self.args)
                    receipt = json.loads(web.RECEIPT.read_text())
                    self.assertEqual(receipt["cache_key"], entry.name)
                    self.assertFalse(receipt["cache_hit"])
                    web.check(True)
                if problem != "graph":
                    report = apple_sources.prune_apple_bindings_cache(
                        self.cache, keep_entries=0, apply=True, provenance_dir=self.provenance,
                        is_protected=lambda path: path != entry and path != proof)
                    self.assertEqual(report["removed"], [])
                    self.assertIn(entry.name, [row["name"] for row in report["skipped"]])
                self.assertEqual(entry.stat().st_ino, inode)
                self.assertEqual(apple_sources.hashes(entry), original)
                self.assertEqual(proof.read_bytes() if proof.exists() else None, provenance)
            self.features.clear()
        self.assertEqual(self.compiler.call_count, 12)

    def test_publishing_another_key_never_evicts_unverified_or_pinned_entries(self):
        mixed, proof = self.seed_cache("mixed")
        notes = mixed / "bindings/unsaved-notes.txt"
        notes.write_text("not a cache file")
        pinned, pinned_proof = self.seed_cache("pinned")
        missing, missing_proof = self.seed_cache("missing")
        missing_proof.unlink()
        for index in range(3):
            self.seed_cache(str(index))
        self.assertEqual(notes.read_text(), "not a cache file")
        self.assertTrue(proof.exists() and pinned.exists() and pinned_proof.exists() and missing.exists())
        for apply in (False, True):
            report = apple_sources.prune_apple_bindings_cache(
                self.cache, keep_entries=0, apply=apply, provenance_dir=self.provenance,
                is_protected=lambda path: path == pinned_proof)
            self.assertEqual({row["key"] for row in report["kept"]}, {pinned.name})
            self.assertEqual({row["name"] for row in report["skipped"]}, {mixed.name, missing.name})
            self.assertEqual(len(report["removed" if apply else "removable"]), 3)
        self.assertEqual(notes.read_text(), "not a cache file")
        self.assertTrue(proof.exists() and pinned.exists() and pinned_proof.exists() and missing.exists())
        self.assertFalse(missing_proof.exists())

    def test_maintenance_rechecks_proof_lock_and_late_pin(self):
        entry, proof = self.seed_cache("late-pin")
        unguarded = apple_sources.prune_apple_bindings_cache(
            self.cache, keep_entries=0, apply=True, provenance_dir=self.provenance)
        self.assertEqual(unguarded["removed"], [])
        self.assertTrue(entry.exists() and proof.exists())
        checks = []

        def protected(path):
            checks.append(path)
            return path == proof and checks.count(proof) > 1

        def prune():
            return apple_sources.prune_apple_bindings_cache(
                self.cache, keep_entries=0, apply=True, provenance_dir=self.provenance, is_protected=protected)

        with (self.provenance / "locks" / f"{entry.name}.lock").open("rb") as lock:
            fcntl.flock(lock, fcntl.LOCK_SH)
            self.assertEqual([row["key"] for row in prune()["busy"]], [entry.name])
        checks.clear()
        self.assertEqual([row["key"] for row in prune()["kept"]], [entry.name])
        self.assertEqual(checks, [entry, proof, entry, proof])
        self.assertTrue(entry.exists() and proof.exists())

    def test_forged_inventory_is_preserved_by_maintenance(self):
        entry, proof = self.seed_cache("forged")
        notes = entry / "bindings/unsaved-notes.txt"
        notes.write_text("keep me")
        doc = json.loads((entry / "entry.json").read_text())
        doc["files"], _, _ = apple_sources._bundle_inventory(entry / "bindings")
        web.write(entry / "entry.json", doc)
        for apply in (False, True):
            report = apple_sources.prune_apple_bindings_cache(
                self.cache, keep_entries=0, apply=apply, provenance_dir=self.provenance,
                is_protected=lambda _: False)
            self.assertEqual([row["name"] for row in report["skipped"]], [entry.name])
        self.assertEqual(notes.read_text(), "keep me")
        self.assertTrue(proof.exists())
