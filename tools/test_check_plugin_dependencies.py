"""Dependency source regressions without compiling or accessing the network."""

import contextlib
import importlib.util
import io
import json
from pathlib import Path
import subprocess
import unittest
from unittest.mock import patch

SPEC = importlib.util.spec_from_file_location(
    "check_plugin_dependencies", Path(__file__).with_name("check_plugin_dependencies.py")
)
checker = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(checker)


def package(name, source="fixed-source", identity=None):
    return {
        "name": name,
        "id": identity or f"{source}:{name}",
        "version": "0.1.0",
        "source": source,
    }


def graph(*packages):
    return {
        "packages": list(packages),
        "resolve": {"nodes": [{"id": package["id"]} for package in packages]},
    }


class DependencySourceContracts(unittest.TestCase):
    def test_same_source_shared_types_and_local_integration_pass(self):
        data = graph(
            *(package(name) for name in checker.SHARED_TYPES),
            *(package(name, None) for name in checker.LOCAL_TYPES),
        )
        self.assertEqual(checker.check_metadata(data), "fixed-source")

    def test_same_version_sdk_from_two_revisions_is_rejected(self):
        data = graph(package("weft-plugin-sdk", "old-pin"), package("weft-plugin-sdk", "new-pin"))
        with self.assertRaisesRegex(RuntimeError, "weft-plugin-sdk 存在多个 package identity"):
            checker.check_metadata(data)

    def test_host_connect_and_media_cannot_use_another_source(self):
        for name in checker.SHARED_TYPES[1:]:
            with self.subTest(name=name):
                data = graph(package("weft-plugin-sdk"), package(name, "other-pin"))
                with self.assertRaisesRegex(RuntimeError, f"{name} 与 weft-plugin-sdk 来源不同"):
                    checker.check_metadata(data)

    def test_transitive_connect_duplicate_is_rejected(self):
        data = graph(
            package("weft-plugin-sdk"), package("connectrpc"), package("connectrpc", "other-pin")
        )
        with self.assertRaisesRegex(RuntimeError, "connectrpc 存在多个 package identity"):
            checker.check_metadata(data)

    def test_alternate_local_integration_manifests_cannot_coexist(self):
        data = graph(
            package("weft-plugin-sdk"),
            package("trove-integration-protocol", None, "root-protocol"),
            package("trove-integration-protocol", None, "plugin-protocol"),
        )
        with self.assertRaisesRegex(RuntimeError, "trove-integration-protocol 存在多个 package identity"):
            checker.check_metadata(data)

    def test_independent_helper_may_use_another_source(self):
        data = graph(package("weft-plugin-sdk"), package("independent-helper", "helper-pin"))
        self.assertEqual(checker.check_metadata(data), "fixed-source")

    def test_independent_executables_may_keep_different_fixed_sources(self):
        for source in ("older-fixed-source", "current-fixed-source"):
            with self.subTest(source=source):
                self.assertEqual(checker.check_metadata(graph(package("weft-plugin-sdk", source))), source)

    def test_no_deps_metadata_cannot_pass(self):
        data = graph(package("weft-plugin-sdk"))
        data["resolve"] = None
        with self.assertRaisesRegex(RuntimeError, "不能使用 --no-deps"):
            checker.check_metadata(data)

    def test_sdk_must_be_in_the_resolved_graph(self):
        data = graph(package("weft-plugin-sdk"), package("provider", None))
        data["resolve"]["nodes"] = data["resolve"]["nodes"][1:]
        with self.assertRaisesRegex(RuntimeError, "缺少 weft-plugin-sdk"):
            checker.check_metadata(data)

    def test_metadata_keeps_lock_dev_and_optional_dependency_checks(self):
        manifest = checker.ROOT / "plugins/browser/Cargo.toml"
        data = graph(package("weft-plugin-sdk"))
        result = subprocess.CompletedProcess([], 0, json.dumps(data), "")
        with patch.object(checker.subprocess, "run", return_value=result) as run:
            self.assertEqual(checker.metadata(manifest, True), data)
        command = run.call_args.args[0]
        self.assertIn("--locked", command)
        self.assertIn("--all-features", command)
        self.assertIn("--offline", command)
        self.assertNotIn("--no-deps", command)
        self.assertNotIn("--filter-platform", command)
        self.assertEqual(run.call_args.kwargs["cwd"], checker.ROOT)

    def test_stale_lock_failure_preserves_cargo_diagnostic(self):
        result = subprocess.CompletedProcess([], 101, "", "lock file needs to be updated")
        with patch.object(checker.subprocess, "run", return_value=result):
            with self.assertRaisesRegex(RuntimeError, "lock file needs to be updated"):
                checker.metadata(Path("Cargo.toml"), True)

    def test_command_reports_failure_and_returns_nonzero(self):
        output, errors = io.StringIO(), io.StringIO()
        data = graph(package("weft-plugin-sdk"), package("weft-plugin-sdk", "other-pin"))
        with patch.object(checker, "metadata", return_value=data):
            with contextlib.redirect_stdout(output), contextlib.redirect_stderr(errors):
                status = checker.main(["--plugins", "browser", "--offline"])
        self.assertEqual(status, 1)
        self.assertEqual(output.getvalue(), "")
        self.assertIn("失败：browser", errors.getvalue())


if __name__ == "__main__":
    unittest.main()
