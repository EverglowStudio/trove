"""Check the example's tool boundaries without building Rust or starting a device."""
import importlib
import io
import json
import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

with patch.object(sys, "path", [str(Path(__file__).parent), *sys.path]):
    import apple
    example = importlib.import_module("library-example")

RECORDER = """import json, os, sys
from pathlib import Path
target = Path(os.environ["CARGO_TARGET_DIR"])
if sys.argv[1] == "ios":
    (target / "ios-env").write_text(json.dumps([os.getenv("WEFT_LIBERIKA_NATIVE_DIR"), os.getenv("CC")]))
(target / Path(sys.argv[0]).stem).write_text(json.dumps(sys.argv[1:]))
"""


class LibraryExample(unittest.TestCase):
    def setUp(self):
        self.target = Path(self.enterContext(tempfile.TemporaryDirectory())).resolve()
        mobile = self.target / "tools/mobile"
        mobile.mkdir(parents=True)
        for script in ("build.py", "run.py"):
            (mobile / script).write_text(RECORDER)
        self.generator = self.target / "binding-cache/generator/pin/debug/weft-bindgen"
        self.generator.parent.mkdir(parents=True)
        self.generator.write_text(f"#!{sys.executable}\n" + RECORDER)
        self.generator.chmod(0o700)
        platform = self.target / "platform"
        native = platform / "apple/Liberika/native.py"
        native.parent.mkdir(parents=True)
        native.write_text("""import json, sys
from pathlib import Path
root = Path(sys.argv[3])
if root.name == "missing":
    sys.exit("missing native slice")
with (root.parent / "calls").open("a") as log:
    print(json.dumps(sys.argv[1:]), file=log)
print("{}")
""")
        self.enterContext(patch.object(apple, "OUT", self.target))
        self.enterContext(patch.dict(os.environ, CARGO_NET_OFFLINE="true"))
        os.environ.pop("WEFT_LIBERIKA_NATIVE_DIR", None)
        self.bindgen = self.enterContext(patch.object(
            apple, "bindgen_environment", side_effect=lambda targets, env: env.update(CC="test-clang")))
        origin = {"uniffi": {"root": str(self.target)}, "platform": {"revision": "pin", "root": str(platform)}}
        self.enterContext(patch.object(example, "sources", return_value=origin))
        self.enterContext(patch.object(example, "owned_target", return_value=self.target))

    def test_only_mobile_hosts_require_explicit_devices(self):
        for host in ("ios", "android", "harmony", "web", "electron"):
            args = [host] if host in ("ios", "android", "harmony") else [host, "--device", "unused"]
            with self.subTest(host=host), patch.object(sys, "argv", ["example", *args]):
                with patch.object(sys, "stderr", io.StringIO()) as stderr, self.assertRaises(SystemExit) as error:
                    example.main()
                self.assertEqual(error.exception.code, 2)
                self.assertIn("--device is required", stderr.getvalue())

    def test_mobile_builder_uses_the_example_sdk_and_selected_device(self):
        for host, source in (("ios", "Example.swift"), ("android", "Example.kt")):
            argv = ["example", host, "--device", "selected", "--cached-generator"]
            with self.subTest(host=host), patch.object(sys, "argv", argv):
                example.main()
                args = json.loads((self.target / "build").read_text())
                self.assertEqual(args[0], host)
                options = dict(zip(args[1::2], args[2::2], strict=True))
                self.assertEqual(options["--device"], "selected")
                self.assertEqual(Path(options["--example"]), example.APP / source)
                self.assertTrue(Path(options["--example"]).is_file())
                self.assertEqual(Path(options["--manifest-path"]), example.MANIFEST)
                self.assertEqual(Path(options["--generator"]), self.generator)
                self.assertEqual(options["--features"], "library-example,owned-byte-bindings")

        self.assertEqual(json.loads((self.target / "ios-env").read_text()),
                         [str(self.target / "native"), "test-clang"])
        self.assertEqual(self.bindgen.call_count, 1)
        self.assertEqual(self.bindgen.call_args.args[0], ["aarch64-apple-ios-sim"])
        self.assertEqual([json.loads(line) for line in (self.target / "calls").read_text().splitlines()],
                         [[action, "--root", str(self.target / "native"), "--target", "aarch64-apple-ios-sim",
                           "--offline"] for action in ("prepare", "verify")])

    def test_missing_offline_ios_slice_stops_before_generator_and_mobile_build(self):
        os.environ["WEFT_LIBERIKA_NATIVE_DIR"] = str(self.target / "missing")
        with patch.object(sys, "argv", ["library-example.py", "ios", "--device", "selected"]), \
                patch.object(example, "build_generator", return_value=self.generator) as generator:
            with self.assertRaisesRegex(RuntimeError, "missing native slice"):
                example.main()
            generator.assert_not_called()
        self.assertFalse((self.target / "build").exists())

    def test_repeated_outputs_are_managed_and_leave_unmarked_packages_alone(self):
        old = self.target / "bindings/library-harmony/package"
        old.mkdir(parents=True)
        (old / "keep").write_text("unmanaged")
        for host, engine, name in (("wasm", "wasm", "library-wasm"), ("electron", "napi", "library-electron"),
                                   ("harmony", "ohos", "library-ohos")):
            package = self.target / "bindings" / name
            for _ in range(2):
                with self.subTest(host=host), patch.object(example, "check_host"):
                    example.build(host, True, "selected" if host == "harmony" else None)
                    args = json.loads((self.target / "weft-bindgen").read_text())
                    self.assertEqual(args[:2], ["artifacts", "build"])
                    self.assertIn("--managed-layout", args)
                    self.assertEqual(args[args.index("--target") + 1], host)
                    self.assertEqual(Path(args[args.index("--package-dir") + 1]), package)
                    cache = Path(args[args.index(f"--{engine}-target-dir") + 1])
                    self.assertFalse(cache.is_relative_to(package) or package.is_relative_to(cache))
                    package.mkdir(parents=True, exist_ok=True)
                    if host == "harmony":
                        self.assertEqual(args[args.index("--ohos-package-name") + 1], "trove-sdk")
                        self.assertEqual(args[args.index("--ohos-arch") + 1], "aarch")
        self.assertEqual((old / "keep").read_text(), "unmanaged")
        args = json.loads((self.target / "run").read_text())
        self.assertEqual(args[0], "harmony")
        self.assertEqual(args[args.index("--device") + 1], "selected")
        self.assertEqual(Path(args[args.index("--example") + 1]), example.APP / "Example.ets")
        self.assertEqual(Path(args[args.index("--library") + 1]),
                         self.target / "bindings/library-ohos/artifacts/harmony/trove-sdk.har")
