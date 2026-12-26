"""Exercise the Apple build command and product checks without invoking Xcode."""
import argparse
import importlib
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import Mock, patch

with patch.object(sys, "path", [str(Path(__file__).resolve().parent), *sys.path]):
    apple = importlib.import_module("apple")


class AppleBuildTests(unittest.TestCase):
    def test_platform_products(self):
        for platform, suffix, name, executable in (
            ("tvos", "appletvos", "TroveTV", "TroveTV"),
            ("tvos-simulator", "appletvsimulator", "TroveTV", "TroveTV"),
            ("simulator", "iphonesimulator", "Trove", "Trove"),
            ("catalyst", "maccatalyst", "Trove", "Contents/MacOS/Trove"),
        ):
            with self.subTest(platform=platform), tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                artifacts = {"libraries": [{"SupportedPlatform": "tvos"}]}
                report = root / "bindings.json"
                apple.write(report, {"sources": {}, "artifacts": artifacts})
                inputs = {"platform_apple": {"root": tmp}, "consumer": {}}
                run = Mock(return_value="trove_ffiFFI.framework/trove_ffiFFI")
                check = Mock()
                env = {"TROVE_LIBERIKA": "1", "TUIST_TROVE_LIBERIKA": "0"}
                with patch.multiple(
                    apple, APP=root, OUT=root, PACKAGE=root / "package", REPORT=report,
                    sources=Mock(return_value={}), check_package=Mock(return_value=artifacts),
                    apple_inputs=Mock(return_value=inputs), hashes=Mock(return_value={}),
                    run=run, check_binary=check,
                ):
                    apple.build(argparse.Namespace(command="build", platform=platform, offline=True), root, env)
                self.assertEqual(env["TUIST_TROVE_LIBERIKA"], "1")
                commands = {call.args[2]: call.args[0] for call in run.call_args_list}
                command = commands["xcodebuild"]
                self.assertEqual(command[command.index("-scheme") + 1], name)
                derived = root / f".build/DerivedData-{platform}"
                product = derived / f"Build/Products/Release-{suffix}/{name}.app"
                check.assert_any_call(product / executable, apple.DESTINATIONS[platform][0])
                self.assertEqual(commands["linked-libraries"][-1], product / executable)

    def test_tv_requires_enabled_target_before_bindings(self):
        for platform in ("tvos", "tvos-simulator"):
            with self.subTest(platform=platform), tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                env = {"TUIST_TROVE_LIBERIKA": "1"}
                with patch.multiple(apple, OUT=root, REPORT=root / "missing.json"):
                    with self.assertRaisesRegex(RuntimeError, "TroveTV.*TROVE_LIBERIKA=1"):
                        apple.build(argparse.Namespace(command="build", platform=platform, offline=True), root, env)
                self.assertEqual(env["TUIST_TROVE_LIBERIKA"], "0")
