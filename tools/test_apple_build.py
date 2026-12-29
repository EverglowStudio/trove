"""Exercise the Apple build command and product checks without invoking Xcode."""
import argparse
import importlib
import json
import os
import plistlib
import shlex
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import Mock, patch

with patch.object(sys, "path", [str(Path(__file__).resolve().parent), *sys.path]):
    apple = importlib.import_module("apple")


class AppleBuildTests(unittest.TestCase):
    def test_tv_source_change_invalidates_consumer(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            for subdir in ("Sources", "Tests", "TV"):
                (root / subdir).mkdir()
            for manifest in ("Project.swift", "Tuist.swift"):
                (root / manifest).touch()
            app = root / "TV/Main.swift"
            app.write_text("let start = 1")
            artifacts = {"libraries": [{"SupportedPlatform": "tvos"}], "sha256": {}}
            with patch.multiple(apple, APP=root, native_dependencies=Mock(return_value={})):
                before = apple.apple_inputs({}, artifacts, env={})
                app.write_text("let start = 2")
                after = apple.apple_inputs({}, artifacts, env={})
            self.assertEqual(apple.changes(before, after), ["consumer/TV/Main.swift"])

    def test_binding_jobs_use_host_and_budget_without_replacing_explicit_cargo_jobs(self):
        with tempfile.TemporaryDirectory() as tmp, patch.multiple(
            apple, OUT=Path(tmp), bindgen_environment=Mock(), bindings=Mock()
        ), patch.object(sys, "argv", ["apple.py", "bindings"]), patch.object(os, "cpu_count", return_value=12):
            for env, expected in [
                ({}, "12"),
                ({"WEFT_MAX_COMPILE_JOBS": "5"}, "5"),
                ({"CARGO_BUILD_JOBS": "7", "WEFT_XCODE_JOBS": "4", "WEFT_MAX_COMPILE_JOBS": "3"}, "7"),
            ]:
                with self.subTest(env=env), patch.dict(os.environ, env, clear=True):
                    apple.main()
                    self.assertEqual(apple.bindings.call_args.args[2]["CARGO_BUILD_JOBS"], expected)

    def test_xcode_quota(self):
        with patch.object(os, "cpu_count", return_value=12):
            self.assertEqual(apple.xcode_jobs({}), "2")
            self.assertEqual(apple.xcode_jobs({"CARGO_BUILD_JOBS": "1"}), "1")
            env = {"CARGO_BUILD_JOBS": "3", "WEFT_XCODE_JOBS": "8", "WEFT_MAX_COMPILE_JOBS": "6"}
            self.assertEqual(apple.xcode_jobs(env), "6")
            self.assertEqual(apple.xcode_jobs(dict(env, WEFT_RELEASE_ISOLATED="1")), "3")
            for key in ("WEFT_XCODE_JOBS", "WEFT_MAX_COMPILE_JOBS"):
                with self.assertRaisesRegex(ValueError, key):
                    apple.xcode_jobs({key: "0"})

    def test_platform_products(self):
        for profile in ("debug", "release"):
            self.check_platform_products(profile)

    def test_compilation_cache_is_opt_in_for_debug_catalyst_only(self):
        for cache in ("relative", str(apple.ROOT / "target")):
            with self.assertRaisesRegex(RuntimeError, "CAS"):
                apple.compilation_cache_settings(apple.APP / ".build", {"XDG_CACHE_HOME": cache})
        self.check_platform_products("debug", compilation_cache=True)
        with tempfile.TemporaryDirectory() as tmp, patch.multiple(apple, OUT=Path(tmp), build=Mock()):
            command = ["apple.py", "build", "--compilation-cache"]
            for selection in (["--platform", "catalyst"], ["--target", apple.TARGETS[1]]):
                with patch.object(sys, "argv", command + selection):
                    apple.main()
                    self.assertTrue(apple.build.call_args.args[0].compilation_cache)
            apple.build.reset_mock()
            for selection in (["--platform", "catalyst", "--release"], ["--platform", "simulator"],
                              ["--target", *apple.TARGETS]):
                with patch.object(sys, "argv", command + selection), self.assertRaises(SystemExit):
                    apple.main()
            apple.build.assert_not_called()

    def check_platform_products(self, profile, *, compilation_cache=False):
        for platform, suffix, name, executable in (
            ("tvos", "appletvos", "TroveTV", "TroveTV"),
            ("tvos-simulator", "appletvsimulator", "TroveTV", "TroveTV"),
            ("device", "iphoneos", "Trove", "Trove"),
            ("simulator", "iphonesimulator", "Trove", "Trove"),
            ("catalyst", "maccatalyst", "Trove", "Contents/MacOS/Trove"),
        ):
            if compilation_cache and platform != "catalyst":
                continue
            with self.subTest(platform=platform), tempfile.TemporaryDirectory(prefix="apple test ") as tmp:
                root = Path(tmp)
                artifacts = {"libraries": [{"SupportedPlatform": "tvos"}]}
                report = root / "bindings.json"
                apple.write(report, {"build": "passed", "package": str(root / "package"), "profile": profile,
                                     "sources": {}, "artifacts": artifacts, "targets": [apple.DESTINATIONS[platform][0]],
                                     "native_dependencies": {"sha": "123"}})
                inputs = {"native_dependencies": {"sha": "123"}, "consumer": {}}
                run = Mock(return_value="@rpath/trove_ffiFFI.framework/trove_ffiFFI (version)")
                check = Mock()
                env = {"WEFT_XCODE_JOBS": "4", "XDG_CACHE_HOME": str(root / "cache")}
                with patch.multiple(
                    apple, APP=root, OUT=root, PACKAGE=root / "package", REPORT=report,
                    sources=Mock(return_value={}), check_package=Mock(return_value=artifacts),
                    apple_inputs=Mock(return_value=inputs), hashes=Mock(return_value={}),
                    run=run, check_binary=check,
                ):
                    apple.build(argparse.Namespace(platform=platform, offline=True, profile=profile,
                                                   compilation_cache=compilation_cache), root, env)
                commands = {call.args[2]: call.args[0] for call in run.call_args_list}
                command = commands["xcodebuild"]
                self.assertEqual(command[command.index("-scheme") + 1], name)
                self.assertEqual(command[command.index("-jobs") + 1], str(min(os.cpu_count() or 1, 4)))
                self.assertIn("CODE_SIGNING_ALLOWED=NO", command)
                self.assertIn("CODE_SIGNING_REQUIRED=NO", command)
                if platform != "catalyst":
                    self.assertEqual(command[command.index("-sdk") + 1], suffix)
                derived = root / f".build/DerivedData-{platform}"
                if compilation_cache:
                    self.assertIn("COMPILATION_CACHE_ENABLE_CACHING=YES", command)
                    self.assertIn(f"COMPILATION_CACHE_CAS_PATH={root / 'cache/trove/xcode-cas'}", command)
                    self.assertIn("COMPILATION_CACHE_REMOTE_SERVICE_PATH=", command)
                    for language in ("CLANG", "SWIFT"):
                        self.assertIn(f"{language}_ENABLE_PROJECT_PREFIX_MAPPING=YES", command)
                        prefix = f"{language}_OTHER_PREFIX_MAPPINGS="
                        maps, = (shlex.split(arg[len(prefix):]) for arg in command if str(arg).startswith(prefix))
                        self.assertIn(f"{derived}=/^data", maps)
                        self.assertIn(f"{apple.ROOT}=/^trove", maps)
                else:
                    self.assertFalse(any("COMPILATION_CACHE" in str(arg) or "PREFIX_MAPPING" in str(arg)
                                         for arg in command))
                self.assertEqual(command[command.index("-configuration") + 1], profile.capitalize())
                product = derived / f"Build/Products/{profile.capitalize()}-{suffix}/{name}.app"
                result = json.loads((root / "result.json").read_text())
                self.assertEqual((result["profile"], result["app"]), (profile, str(product)))
                check.assert_any_call(product / executable, apple.DESTINATIONS[platform][0])
                self.assertEqual(commands["linked-libraries"][-1], product / executable)

    def test_wrong_or_missing_profile_rejected_before_build(self):
        with tempfile.TemporaryDirectory() as tmp, patch.multiple(
            apple, OUT=Path(tmp), REPORT=Path(tmp) / "bindings.json", sources=Mock(), run=Mock()
        ):
            for profile, requested in (("release", "debug"), ("debug", "release"), (None, "debug")):
                receipt = {"build": "passed", "package": str(apple.PACKAGE)}
                if profile:
                    receipt["profile"] = profile
                apple.write(apple.REPORT, receipt)
                args = argparse.Namespace(platform="catalyst", offline=True, profile=requested)
                with self.subTest(profile=profile, requested=requested), self.assertRaisesRegex(RuntimeError, "profile"):
                    apple.build(args, Path(tmp), {})
            apple.sources.assert_not_called()
            apple.run.assert_not_called()

    def test_debug_ffi_requires_an_unbroken_chain(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(apple, "check_binary") as check:
            frameworks = Path(tmp) / "Frameworks"
            binary = Path(tmp) / "MacOS/Trove"
            host = binary.with_name("Trove.debug.dylib")
            package = frameworks / "TroveFfiApple_123_PackageProduct.framework"
            swift = package / package.stem
            target = apple.TARGETS[1]
            edges = {binary: "@rpath/Trove.debug.dylib (version)",
                     host: f"@rpath/{package.name}/Versions/A/{package.stem} (version)",
                     swift: "@rpath/trove_ffiFFI.framework/Versions/A/trove_ffiFFI (version)"}
            package.mkdir(parents=True)
            inspect = lambda path, name: edges[path]
            apple.check_ffi_linkage(binary, frameworks, target, debug=True, inspect=inspect)
            check.assert_any_call(host, target)
            check.assert_any_call(swift, target)
            with self.assertRaises(RuntimeError):
                apple.check_ffi_linkage(binary, frameworks, target, debug=False, inspect=inspect)
            for broken in edges:
                with self.subTest(broken=broken), patch.dict(edges, {broken: ""}), self.assertRaises(RuntimeError):
                    apple.check_ffi_linkage(binary, frameworks, target, debug=True, inspect=inspect)
            with patch.dict(edges, {host: edges[swift]}):
                apple.check_ffi_linkage(binary, frameworks, target, debug=True, inspect=inspect)

    def test_stale_native_dependency_stops_before_tuist(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            report = root / "bindings.json"
            artifacts = {"libraries": [{"SupportedPlatform": "tvos"}, {"SupportedPlatform": "ios"}], "sha256": {}}
            targets = ["aarch64-apple-tvos", "aarch64-apple-ios"]
            apple.write(report, {"build": "passed", "package": str(apple.PACKAGE), "profile": "debug",
                                 "sources": {}, "artifacts": artifacts, "targets": targets,
                                 "native_dependencies": {"sha": "old"}})
            with patch.multiple(
                apple, OUT=root, REPORT=report, sources=Mock(return_value={}),
                check_package=Mock(return_value=artifacts), native_dependencies=Mock(return_value={"sha": "new"}),
                run=Mock(),
            ):
                with self.assertRaisesRegex(RuntimeError, "native_dependencies"):
                    apple.build(argparse.Namespace(platform="tvos", offline=True, profile="debug"), root, {})
                apple.run.assert_not_called()
                apple.native_dependencies.assert_called_once()
                self.assertEqual(apple.native_dependencies.call_args.args[1], targets)

    def test_native_inputs_use_resolved_source_and_exact_binding_set(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            script = root / "apple/Liberika/native.py"
            script.parent.mkdir(parents=True)
            script.touch()
            facts = {"platform": {"root": tmp}}
            env = {"WEFT_LIBERIKA_NATIVE_DIR": tmp}
            with patch.object(apple, "output", return_value='{"sha": "abc"}') as out:
                for action in ("prepare", "verify"):
                    result = apple.native_dependencies(facts, list(apple.TV_TARGETS), env, True, action)
                    self.assertEqual(result, {"sha": "abc"})
                    out.assert_called_with([sys.executable, "-B", str(script), action, "--root", tmp,
                                            "--target", apple.TV_TARGETS[0], "--target", apple.TV_TARGETS[1],
                                            "--offline"], env=env)

    def test_target_environment(self):
        with patch.dict(os.environ, {"ERIKA_NATIVE_TARGET": "bad", "BINDGEN_EXTRA_CLANG_ARGS": "bad",
                                     "SDKROOT": "bad"}, clear=True):
            env = apple.native_environment()
        self.assertEqual(env, {"WEFT_LIBERIKA_NATIVE_DIR": str((apple.OUT / "native").resolve())})

        def xcrun(cmd, **kwargs):
            if cmd == ["brew", "--prefix", "ffmpeg"]:
                return str(apple.ROOT)
            if "--find" in cmd:
                return "/toolchain/bin/clang"
            return "/SDK Path/" + cmd[2] if "--show-sdk-path" in cmd else "/clang-resources"
        with patch.object(apple, "output", side_effect=xcrun):
            apple.bindgen_environment(list(apple.TARGET_SDKS), env)
        self.assertEqual(env["PKG_CONFIG_PATH_aarch64-apple-darwin"], str(apple.ROOT / "lib/pkgconfig"))
        for target, sdk in {**apple.TARGET_SDKS, "aarch64-apple-darwin": "macosx"}.items():
            flags = shlex.split(env["BINDGEN_EXTRA_CLANG_ARGS_" + target])
            sysroot = "/SDK Path/" + sdk
            self.assertEqual(flags, ["-target", apple.CLANG_TARGETS.get(target, "arm64-apple-macos"),
                                     "-isysroot", sysroot, "-resource-dir", "/clang-resources",
                                     "-isystem", sysroot + "/usr/include/c++/v1"])

    def test_evidence_uses_task_output_only_for_assigned_workspace(self):
        env = {"WEFT_TASK_OUTPUT": "/task/output", "WEFT_TASK_ID": "apple"}
        with patch.object(apple, "_task_assigned_build_root", return_value=Path("/build")) as assigned:
            for name in ("apple", "ui-smoke-apple"):
                with patch.object(apple, "OUT", apple.ROOT / ".artifacts" / name):
                    self.assertEqual(apple.evidence_root(env), Path("/task/output") / name / "evidence")
                    assigned.assert_called_with(apple.ROOT, env)
            for overrides in ({"WEFT_TASK_ID": ""}, {"WEFT_TASK_OUTPUT": "relative"},
                              {"WEFT_RELEASE_ISOLATED": "1"}, {"WEFT_RUN_ENTRY": "release"}):
                self.assertEqual(apple.evidence_root(env | overrides), apple.OUT / "evidence")
        self.assertEqual(apple.evidence_root(env), apple.OUT / "evidence")

    def test_target_selection(self):
        with tempfile.TemporaryDirectory() as tmp, patch.multiple(
            apple, OUT=Path(tmp), bindgen_environment=Mock(), bindings=Mock(), build=Mock()
        ):
            with patch.object(sys, "argv", ["apple.py", "bindings"]):
                apple.main()
                self.assertEqual(apple.bindings.call_args.args[0].target, list(apple.TARGETS))
                self.assertEqual(apple.bindings.call_args.args[0].profile, "debug")
            with patch.object(sys, "argv", ["apple.py", "build", "--platform", "catalyst"]):
                apple.main()
                self.assertEqual(apple.build.call_args.args[0].profile, "debug")
                self.assertFalse(apple.build.call_args.args[0].compilation_cache)
                apple.build.reset_mock()
            selected = ["aarch64-apple-ios", *apple.TV_TARGETS]
            for action in ("bindings", "build"):
                with patch.object(sys, "argv", ["apple.py", action, "--release", "--target", selected[0],
                                                "--target", *selected[1:]]):
                    apple.main()
            self.assertEqual(apple.bindings.call_args.args[0].profile, "release")
            self.assertEqual(apple.build.call_args.args[0].profile, "release")
            self.assertEqual(apple.bindings.call_args.args[0].target, selected)
            self.assertEqual([c.args[1].name for c in apple.build.call_args_list],
                             ["device", "tvos", "tvos-simulator"])

    def test_single_slice_packages(self):
        for (system, variant), target in apple.SLICES.items():
            with self.subTest(target=target), tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                framework = root / "ffi.xcframework"
                framework.mkdir()
                library = {"LibraryIdentifier": "slice", "LibraryPath": "ffi.framework",
                           "SupportedArchitectures": ["arm64"], "SupportedPlatform": system}
                if variant != "device":
                    library["SupportedPlatformVariant"] = variant
                (framework / "Info.plist").write_bytes(plistlib.dumps({"AvailableLibraries": [library]}))
                platform = "macCatalyst" if variant == "maccatalyst" else {"ios": "iOS", "tvos": "tvOS"}[system]
                (root / "Package.swift").write_text(f'TroveFfiApple .{platform}("16.0")')
                with patch.object(apple, "check_binary"):
                    apple.check_package(root, [target])
                    with self.assertRaisesRegex(RuntimeError, "目标不一致"):
                        apple.check_package(root, list(apple.TARGETS))
