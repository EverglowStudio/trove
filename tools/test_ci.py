"""Exercise the CI package selection without starting a Rust build."""
from pathlib import Path
import subprocess
import tempfile
import unittest


class WebChecks(unittest.TestCase):
    def commands(self, *args):
        with tempfile.TemporaryDirectory() as directory:
            cargo = Path(directory) / "cargo"
            cargo.write_text('#!/bin/sh\necho "$@"\n')
            cargo.chmod(0o700)
            env = dict(PATH=f"{directory}:/usr/bin:/bin", WEFT_CHECK_CONFIG="candidate.toml",
                       WEFT_CHECK_FEATURES="trove-host/nas")
            output = subprocess.check_output(["bash", Path(__file__).with_name("ci.sh"), *args],
                                             text=True, env=env)
            return [line.split() for line in output.splitlines()]

    def test_web_entry_points(self):
        [check] = self.commands("wasm")
        self.assertEqual(check, ["check", "-p", "trove-core", "-p", "trove-ffi",
                                 "--target", "wasm32-unknown-unknown", "--locked"])

    def test_mixed_packages_keep_native_tests_and_isolate_web_features(self):
        commands = self.commands("check", "--packages", "trove-host", "trove-media-analysis", "trove-ffi")
        [native] = [cmd for cmd in commands if cmd[0] == "test"]
        self.assertIn("trove-media-analysis", native)
        self.assertIn("trove-host/nas", native)
        [web] = [cmd for cmd in commands if cmd[0] == "check"]
        self.assertEqual(web, ["check", "--config", "candidate.toml", "-p", "trove-ffi",
                               "--target", "wasm32-unknown-unknown", "--locked"])

    def test_native_only_selection(self):
        commands = self.commands("check", "--packages", "trove-media-analysis")
        self.assertIn("test", [cmd[0] for cmd in commands])
        self.assertFalse(any("--target" in cmd for cmd in commands))
