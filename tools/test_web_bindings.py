"""Exercise Web generation with Cargo and weft-bindgen stubbed out."""
import argparse
from copy import deepcopy
import importlib
import json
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
        self.enterContext(patch.object(web, "sources", side_effect=lambda offline: deepcopy(self.origin)))
        self.metadata = self.enterContext(patch.object(web, "metadata"))
        self.build_generator = self.enterContext(patch.object(web, "build_generator", return_value="weft-bindgen"))
        self.enterContext(patch.object(web, "artifacts", return_value={}))
        self.generator = self.enterContext(patch.object(web, "run", return_value={}))
        self.cargo = self.enterContext(patch.object(web, "output"))

    def build(self):
        web.build(argparse.Namespace(target_dir=None, offline=True))
        return self.generator.call_args.args[0]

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
