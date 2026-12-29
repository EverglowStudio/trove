"""Exercise Web generation with Cargo and weft-bindgen stubbed out."""
import argparse
from copy import deepcopy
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
        self.cargo = self.enterContext(patch.object(web, "output", return_value=json.dumps(self.message)))

    def build(self):
        web.build(argparse.Namespace(target_dir=None, offline=True))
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
            "schema_version": 1, "target": "wasm", "rust_target": web.TARGET, "profile": "release",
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
        self.assertEqual(command[1:5], ["artifacts", "build", "--plan-json", "--release"])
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

    def test_regular_web(self):
        with patch.object(web, "SMOKE", False):
            command = self.build()
        self.assertEqual(self.generator.call_args.args[2]["WEFT_CARGO_CONSUMER_TARGET"], str(web.PACKAGE.parent))
        self.cargo.assert_not_called()
        self.assertEqual(command[1:5], ["artifacts", "build", "--plan-json", "--release"])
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
