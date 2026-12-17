"""Real temporary-directory registration contracts; never run a browser or binary."""

import contextlib
import hashlib
import importlib.util
import io
import json
import os
from pathlib import Path
import plistlib
import stat
import tempfile
import unittest
from unittest.mock import patch

SPEC = importlib.util.spec_from_file_location("install_browser_native", Path(__file__).with_name("install_browser_native.py"))
installer = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(installer)


class RegistrationContracts(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name).resolve()
        self.enterContext(patch.dict(os.environ, HOME=str(self.root)))
        os.environ.pop("TROVE_BROWSER_NATIVE_DIR", None)
        self.binary = self.root / "trove-browser-native"
        self.binary.write_bytes(b"#!/bin/sh\nexit 0\n")
        self.binary.chmod(0o700)
        self.directory = self.root / "Chrome" / "NativeMessagingHosts"
        self.manifest = self.directory / installer.MANIFEST_NAME
        self.extension = "abcdefghijklmnop" * 2

    def install(self, **changes):
        arguments = dict(binary=self.binary, extension_id=self.extension, registration_directory=self.directory)
        arguments.update(changes)
        return installer.install(**arguments)

    def assert_receipt(self, row):
        data = Path(row["path"]).read_bytes()
        self.assertEqual(set(row), {"path", "bytes", "sha256"})
        self.assertEqual(row["bytes"], len(data))
        self.assertEqual(row["sha256"], hashlib.sha256(data).hexdigest())

    def test_first_registration_has_exact_manifest_and_owner_only_output(self):
        report = self.install()
        self.assertEqual(json.loads(self.manifest.read_bytes()), dict(
            name=installer.HOST, description=installer.DESCRIPTION, path=str(self.binary), type="stdio",
            allowed_origins=["chrome-extension://" + self.extension + "/"]))
        self.assertEqual(stat.S_IMODE(self.manifest.stat().st_mode), 0o600)
        self.assertEqual(stat.S_IMODE(self.directory.stat().st_mode), 0o700)
        self.assertEqual(self.manifest.stat().st_uid, os.getuid())
        self.assertEqual(sorted(p.name for p in self.directory.iterdir()), [installer.MANIFEST_NAME])
        self.assertEqual(set(report), {"binary", "manifest", "preimage", "same", "updated"})
        self.assertIsNone(report["preimage"])
        self.assertFalse(report["same"])
        self.assertTrue(report["updated"])
        self.assert_receipt(report["binary"])
        self.assert_receipt(report["manifest"])

    def test_idempotent_registration_preserves_bytes_inode_and_no_preimage(self):
        first = self.install()
        before = installer.stamp(self.manifest.stat())
        second = self.install()
        self.assertEqual(installer.stamp(self.manifest.stat()), before)
        self.assertEqual(second["manifest"], first["manifest"])
        self.assertTrue(second["same"])
        self.assertFalse(second["updated"])
        self.assertIsNone(second["preimage"])
        self.assertEqual(len(list(self.directory.iterdir())), 1)

    def test_update_preserves_exact_preimage_and_changes_only_own_manifest(self):
        first = self.install()
        old = self.manifest.read_bytes()
        unrelated = self.directory / "com.example.other.json"
        unrelated.write_bytes(b"unrelated host")
        next_binary = self.root / "next-native"
        next_binary.write_bytes(b"#!/bin/sh\nexit 1\n")
        next_binary.chmod(0o700)
        report = self.install(binary=next_binary, extension_id="p" * 32)
        self.assertFalse(report["same"])
        self.assertTrue(report["updated"])
        self.assertEqual(Path(report["preimage"]["path"]).read_bytes(), old)
        self.assertEqual(report["preimage"]["sha256"], first["manifest"]["sha256"])
        self.assertEqual(stat.S_IMODE(Path(report["preimage"]["path"]).stat().st_mode), 0o600)
        self.assertEqual(stat.S_IMODE(self.manifest.stat().st_mode), 0o600)
        self.assertEqual(json.loads(self.manifest.read_bytes())["path"], str(next_binary))
        self.assertEqual(json.loads(self.manifest.read_bytes())["allowed_origins"], ["chrome-extension://" + "p" * 32 + "/"])
        self.assertEqual(unrelated.read_bytes(), b"unrelated host")
        self.assert_receipt(report["preimage"])
        self.assert_receipt(report["manifest"])
        self.assert_receipt(report["binary"])

    def test_invalid_extension_ids_fail_before_creating_registration_directory(self):
        for value in ("a" * 31, "a" * 33, "q" * 32, "A" * 32, "a" * 32 + "\n", "*"):
            with self.subTest(value=value), self.assertRaises(installer.RegistrationError):
                self.install(extension_id=value)
            self.assertFalse(self.directory.exists())

    def test_relative_binary_and_registration_paths_are_rejected(self):
        for changes in (dict(binary="native"), dict(registration_directory="relative")):
            with self.subTest(changes=changes), self.assertRaises(installer.RegistrationError):
                self.install(**changes)
            self.assertFalse(self.directory.exists())

    def test_nonexecutables_set_id_and_binary_symlinks_are_rejected(self):
        # macOS drops setgid on files inheriting a temporary directory's foreign group.
        os.chown(self.binary, -1, os.getgid())
        for mode in (0o600, 0o4700, 0o2700):
            self.binary.chmod(mode)
            with self.subTest(mode=mode), self.assertRaises(installer.RegistrationError):
                self.install()
            self.assertFalse(self.directory.exists())
        self.binary.chmod(0o700)
        link = self.root / "native-link"
        link.symlink_to(self.binary)
        with self.assertRaises((installer.RegistrationError, OSError)):
            self.install(binary=link)
        self.assertFalse(self.directory.exists())

    def test_symlinked_parent_directory_is_rejected(self):
        link = self.root / "linked-directory"
        link.symlink_to(self.root, target_is_directory=True)
        with self.assertRaises(installer.RegistrationError):
            self.install(binary=link / self.binary.name)
        with self.assertRaises(installer.RegistrationError):
            self.install(registration_directory=link / "NativeMessagingHosts")
        self.assertFalse(self.directory.exists())

    def test_target_path_is_rejected_without_opening_it(self):
        with patch.object(installer.os, "open", side_effect=AssertionError("must reject lexically")):
            with self.assertRaises(installer.RegistrationError):
                self.install(binary=self.root / "target" / "release" / "trove-browser-native")

    def test_existing_invalid_or_other_host_files_are_preserved(self):
        self.install()
        original = json.loads(self.manifest.read_bytes())
        cases = [b"{", b"[]", b"x" * (installer.MAX_MANIFEST_BYTES + 1)]
        for changes in (dict(name="com.example.other"), dict(description="Other application"), dict(type="tcp"),
                        dict(allowed_origins=["chrome-extension://*/"]), dict(path="relative"), dict(extra=True)):
            cases.append(json.dumps(dict(original, **changes)).encode())
        cases.append(self.manifest.read_bytes().replace(b'{', b'{"name":"duplicate",', 1))
        for raw in cases:
            self.manifest.write_bytes(raw)
            with self.subTest(raw_size=len(raw)), self.assertRaises(installer.RegistrationError):
                self.install()
            self.assertEqual(self.manifest.read_bytes(), raw)
            self.assertEqual(len(list(self.directory.iterdir())), 1)

    def test_existing_symlink_and_hardlink_are_preserved(self):
        self.install()
        foreign = self.root / "foreign"
        foreign.write_bytes(b"do not modify")
        self.manifest.unlink()
        self.manifest.symlink_to(foreign)
        with self.assertRaises((installer.RegistrationError, OSError)):
            self.install()
        self.assertTrue(self.manifest.is_symlink())
        self.assertEqual(foreign.read_bytes(), b"do not modify")
        self.manifest.unlink()
        os.link(foreign, self.manifest)
        with self.assertRaises(installer.RegistrationError):
            self.install()
        self.assertEqual(foreign.read_bytes(), b"do not modify")

    def test_access_modes_do_not_replace_content_or_identity_checks(self):
        self.root.chmod(0o777)
        self.binary.chmod(0o777)
        first = self.install()
        self.directory.chmod(0o777)
        self.manifest.chmod(0o666)
        before = installer.stamp(self.manifest.stat())
        second = self.install()
        self.assertTrue(second["same"])
        self.assertFalse(second["updated"])
        self.assertEqual(second["manifest"], first["manifest"])
        self.assertEqual(installer.stamp(self.manifest.stat()), before)
        self.assertEqual(stat.S_IMODE(self.root.stat().st_mode), 0o777)
        self.assertEqual(stat.S_IMODE(self.binary.stat().st_mode), 0o777)
        self.assertEqual(stat.S_IMODE(self.directory.stat().st_mode), 0o777)
        self.assert_receipt(second["binary"])
        self.manifest.write_bytes(b"not a manifest")
        with self.assertRaises(installer.RegistrationError):
            self.install()
        self.assertEqual(self.manifest.read_bytes(), b"not a manifest")

    def test_cli_only_reports_file_receipts_and_fixed_errors(self):
        stdout, stderr = io.StringIO(), io.StringIO()
        arguments = ["--binary", str(self.binary), "--extension-id", self.extension,
                     "--registration-directory", str(self.directory)]
        with contextlib.redirect_stdout(stdout), contextlib.redirect_stderr(stderr):
            self.assertEqual(installer.main(arguments), 0)
        self.assertEqual(stderr.getvalue(), "")
        self.assert_receipt(json.loads(stdout.getvalue())["manifest"])
        stdout, stderr = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(stdout), contextlib.redirect_stderr(stderr):
            self.assertEqual(installer.main(["--binary", "relative", "--extension-id", self.extension]), 1)
        self.assertEqual(stdout.getvalue(), "")
        self.assertIn("注册失败", stderr.getvalue())

    def test_default_directory_selection_never_mutates_home_or_environment(self):
        with patch.object(installer.Path, "home", return_value=self.root):
            with patch.object(installer.sys, "platform", "darwin"):
                self.assertEqual(installer.default_registration_directory(),
                                 self.root / "Library/Application Support/Google/Chrome/NativeMessagingHosts")
            with patch.object(installer.sys, "platform", "unsupported"):
                with self.assertRaises(installer.RegistrationError):
                    installer.default_registration_directory()
        self.assertFalse(self.directory.exists())

    def mount(self):
        self.origin = "chrome-extension://" + self.extension
        self.catalog = self.root / ".trove/browser-native.catalog.json"
        self.agent = self.root / "Library/LaunchAgents/com.everglowstudio.trove.filestore-mount.plist"
        self.agent.parent.mkdir(parents=True)
        self.data = self.root / "data"
        self.data.mkdir(mode=0o700)
        self.owner = self.data / "mount-dirty/owner.json"
        self.owner.parent.mkdir(mode=0o700)
        self.owner.write_text(json.dumps(dict(node="mac-local", format=2, root_id=str(installer.uuidv7()))))
        self.bridge = self.root / "bridge.json"
        self.mapping = self.root / "mapping.json"
        self.peer = dict(node_id="nas-1", workspace_id="ws-main", label="hidden-peer-label",
                         pair_file=str(self.root / "private-pair"), management_token_file=str(self.root / "private-key"))
        self.config = dict(extension_origin=self.origin, local_workspace_id="ws-main",
                           remotes=[self.peer, dict(self.peer, node_id="nas-2"),
                                    dict(self.peer, node_id="nas-3", workspace_id="other")])
        self.sync = dict(local_workspace_id="ws-main", remote_workspace_id="ws-main",
                         expected_node_id="nas-1", pair_file=self.peer["pair_file"])
        for path, value in ((self.bridge, self.config), (self.mapping, self.sync)):
            path.write_text(json.dumps(value))
            path.chmod(0o600)
        self.argv = [str(self.root / "trove-daemon"), "--data-root", str(self.data), "mount",
                     "--workspace-id=ws-main", "--view", "1=a", "--view", "2=b",
                     f"--browser-bridge={self.bridge}", "--remote-read-config", str(self.mapping), "--sync-metadata"]
        self.write_agent(self.argv)

    def write_agent(self, argv, **changes):
        agent = dict(Label=installer.MOUNT_LABEL, ProgramArguments=argv)
        agent.update(changes)
        self.agent.write_bytes(plistlib.dumps(agent))

    def test_default_mac_upgrade_adds_only_the_synced_catalog_and_is_idempotent(self):
        with patch.object(installer.sys, "platform", "darwin"):
            old = self.install(registration_directory=None)
            self.assertNotIn("catalog", old)
            manifest = Path(old["manifest"]["path"])
            before = installer.stamp(manifest.stat())
            self.mount()
            result = self.install(registration_directory=None)
            self.assertTrue(result["updated"])
            self.assertFalse(result["same"])
            self.assertIsNone(result["preimage"])
            self.assertEqual(installer.stamp(manifest.stat()), before)
            self.assert_receipt(result["catalog"])
            self.assertEqual(json.loads(self.catalog.read_bytes()), dict(
                extension_origin=self.origin, socket=str(self.data / "platform.sock"), workspace_id="ws-main",
                local_node_id="mac-local", remote_node_ids=["nas-1"]))
            self.assertEqual(stat.S_IMODE(self.catalog.stat().st_mode), 0o600)
            self.assertEqual(self.catalog.stat().st_nlink, 1)
            before = installer.stamp(self.catalog.stat())
            self.assertTrue(self.install(registration_directory=None)["same"])
            self.assertEqual(installer.stamp(self.catalog.stat()), before)

    def test_explicit_agent_cli_keeps_secrets_out_and_read_only_peer_unbound(self):
        self.mount()
        self.write_agent(self.argv[:-1])
        self.mapping.unlink()
        args = ["--binary", str(self.binary), "--extension-id", self.extension,
                "--registration-directory", str(self.directory), "--launch-agent", str(self.agent)]
        for valid in (True, False):
            if not valid:
                self.bridge.write_text('{"extension_origin":"private-key","extension_origin":"hidden-peer-label"}')
            stdout, stderr = io.StringIO(), io.StringIO()
            with contextlib.redirect_stdout(stdout), contextlib.redirect_stderr(stderr):
                self.assertEqual(installer.main(args), 0 if valid else 1)
            if valid:
                self.assert_receipt(json.loads(stdout.getvalue())["catalog"])
            self.assertEqual(json.loads(self.catalog.read_bytes())["remote_node_ids"], [])
            for private in ("private-key", "private-pair", "hidden-peer-label"):
                self.assertNotIn(private, stdout.getvalue() + stderr.getvalue() + self.catalog.read_text())

    def test_conflicts_rejected_before_changing_existing_manifest_or_binding(self):
        self.mount()
        self.install(launch_agent=self.agent)
        manifest = installer.stamp(self.manifest.stat())
        catalog = installer.stamp(self.catalog.stat())
        alternate = self.binary.with_name("updated")
        alternate.write_bytes(b"new")
        alternate.chmod(0o700)
        for path, value in (
                (self.bridge, dict(self.config, extension_origin=self.origin + "/")),
                (self.bridge, dict(self.config, native_dir=str(self.root / "other"))),
                (self.bridge, dict(self.config, local_workspace_id="other")),
                (self.bridge, dict(self.config, remotes=[self.peer, self.peer])),
                (self.bridge, dict(self.config, remotes=[dict(self.peer, node_id="mac-local")])),
                (self.bridge, dict(self.config, remotes=[dict(self.peer, workspace_id="other")])),
                (self.mapping, dict(self.sync, remote_workspace_id="other")),
                (self.mapping, dict(self.sync, expected_node_id="nas-2")),
                (self.owner, dict(json.loads(self.owner.read_bytes()), node="different-local"))):
            previous = path.read_bytes()
            path.write_text(json.dumps(value))
            with self.subTest(path=path), self.assertRaises(installer.RegistrationError):
                self.install(binary=alternate, launch_agent=self.agent)
            path.write_bytes(previous)
            self.assertEqual(installer.stamp(self.manifest.stat()), manifest)
            self.assertEqual(installer.stamp(self.catalog.stat()), catalog)

    def test_launch_agent_authority_and_sync_flags_must_be_unambiguous(self):
        self.mount()
        duplicated = self.agent.read_bytes().replace(b"<key>Label</key>",
                                                     b"<key>Label</key><string>other</string><key>Label</key>")
        self.agent.write_bytes(duplicated)
        with self.assertRaises(installer.RegistrationError):
            self.install(launch_agent=self.agent)
        for argv, changes in ((self.argv, dict(Label="other")), (self.argv, dict(Program="/other")),
                              (self.argv + ["--sync-metadata"], {}),
                              (self.argv + ["--data-root", str(self.data)], {}),
                              (self.argv[:-3] + ["--sync-metadata"], {})):
            self.write_agent(argv, **changes)
            with self.assertRaises(installer.RegistrationError):
                self.install(launch_agent=self.agent)
            self.assertFalse(self.catalog.exists())
            self.assertFalse(self.manifest.exists())

    def test_rejects_foreign_socket_and_unverified_catalog(self):
        self.mount()
        socket = self.data / "platform.sock"
        socket.symlink_to(self.root / "other")
        with self.assertRaises(installer.RegistrationError):
            self.install(launch_agent=self.agent)
        self.assertFalse(self.catalog.exists())
        socket.unlink()
        self.install(launch_agent=self.agent)
        self.catalog.chmod(0o644)
        with self.assertRaises(installer.RegistrationError):
            self.install(launch_agent=self.agent)
        self.catalog.chmod(0o600)
        self.agent.unlink()
        with patch.object(installer.sys, "platform", "darwin"), self.assertRaises(installer.RegistrationError):
            self.install(registration_directory=None)

    def test_unsafe_inputs_and_catalog_are_preserved(self):
        self.mount()
        self.catalog.parent.mkdir(mode=0o700)
        for path in (self.agent, self.bridge, self.mapping, self.owner, self.owner.parent):
            moved = path.with_suffix(".saved")
            path.rename(moved)
            path.symlink_to(moved)
            with self.subTest(path=path), self.assertRaises((installer.RegistrationError, OSError)):
                self.install(launch_agent=self.agent)
            self.assertTrue(path.is_symlink())
            path.unlink()
            moved.rename(path)
        self.catalog.symlink_to(self.root / "absent")
        with self.assertRaises((installer.RegistrationError, OSError)):
            self.install(launch_agent=self.agent)
        self.assertTrue(self.catalog.is_symlink())
        self.catalog.unlink()
        self.catalog.write_bytes(b"unrelated")
        self.catalog.chmod(0o600)
        with self.assertRaises(installer.RegistrationError):
            self.install(launch_agent=self.agent)
        self.assertEqual(self.catalog.read_bytes(), b"unrelated")
        self.catalog.unlink()
        for path in (self.bridge, self.mapping):
            path.chmod(0o644)
            with self.assertRaises(installer.RegistrationError):
                self.install(launch_agent=self.agent)
            path.chmod(0o600)
        self.assertFalse(self.catalog.exists())
        self.assertFalse(self.manifest.exists())


if __name__ == "__main__":
    unittest.main()
