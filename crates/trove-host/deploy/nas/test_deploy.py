"""Exercise release staging and ownership transitions on temporary files."""
import hashlib
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch


def deploy_namespace():
    script = Path(__file__).with_name("deploy")
    body = script.read_text().split("<<'PY'\n", 1)[1].rsplit("\ntry:\n    main()", 1)[0]
    namespace = {}
    with patch.object(sys, "argv", ["deploy", str(script)]), patch.object(os, "fdopen", return_value=io.BytesIO()):
        exec(compile(body, str(script), "exec"), namespace)
    return namespace


class PluginStaging(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name).resolve()
        self.versions = self.root / "plugins/versions"
        self.versions.mkdir(mode=0o700, parents=True)
        self.versions.parent.chmod(0o700)
        self.ns = deploy_namespace()
        self.ns["root"] = self.root
        self.refused = self.ns["Refused"]

    def stage(self, release="candidate", count=1, **changes):
        with tempfile.TemporaryDirectory(dir=self.root) as tmp:
            bundle = Path(tmp)
            entry = dict(plugin_id="synthetic.a", artifact="demo:1", env={})
            for n, field in enumerate(("executable", "browser_credentials")):
                asset = bundle / f"asset{n}"
                asset.write_bytes(field.encode())
                entry[field] = asset.name
                entry[field + "_sha256"] = hashlib.sha256(asset.read_bytes()).hexdigest()
            entry.update(changes)
            (bundle / "request.json").write_text(json.dumps(dict(kind="plugin", plugins=[entry] * count)))
            self.ns["stage_plugin"](release, bundle, (None, None))

    def test_bad_uploads_never_publish_a_release(self):
        for changes in ({"executable_sha256": "0" * 64}, {"browser_credentials_sha256": "1" * 64},
                        {"plugin_id": "x" * 97}, {"plugin_id": "bad/id"}, {"env": {"WEFT_MEDIA_REMUX_WORKER": "x"}},
                        {"executable": "../asset0"}, {"count": 0}, {"count": 2},
                        {"release": "../escape"}, {"release": "_invalid"}, {"release": "x" * 97}):
            with self.subTest(keys=changes.keys()), self.assertRaises(self.refused):
                self.stage(**changes)
            self.assertEqual(list(self.versions.iterdir()), [])
        self.stage(release="x" * 96)
        self.assertTrue((self.versions / ("x" * 96) / "plugins.json").is_file())

    def test_version_must_remain_a_closed_tree_of_private_immutable_assets(self):
        for name, field in enumerate(("executable", "browser_credentials")):
            release = str(name)
            self.stage(release=release)
            directory = self.versions / release
            verify = self.ns["verify_plugins_tree"]
            asset, = directory.glob(field + "-*")
            self.assertEqual(directory.stat().st_mode & 0o777, 0o500)
            mode = asset.stat().st_mode & 0o777
            asset.chmod(0o600)
            with self.assertRaisesRegex(self.refused, "invalid_plugin_asset"):
                verify(directory, release)
            asset.write_bytes(b"mutated")
            asset.chmod(mode)
            with self.assertRaisesRegex(self.refused, "plugin_sha256_mismatch"):
                verify(directory, release)
            directory.chmod(0o700)
            asset.unlink()
            other = self.root / field
            other.write_bytes(field.encode())
            other.chmod(mode)
            asset.symlink_to(other)
            directory.chmod(0o500)
            with self.assertRaisesRegex(self.refused, "invalid_plugin_asset"):
                verify(directory, release)
            directory.chmod(0o700)
            asset.unlink()
            os.link(other, asset)
            directory.chmod(0o500)
            with self.assertRaisesRegex(self.refused, "invalid_plugin_asset"):
                verify(directory, release)
            other.unlink()
            directory.chmod(0o700)
            (directory / "unrelated").touch()
            directory.chmod(0o500)
            with self.assertRaisesRegex(self.refused, "unexpected_plugin_assets"):
                verify(directory, release)

    def action(self, command, before, after=(), retired=""):
        args = SimpleNamespace(host_release="host", plugin_id="synthetic.a", artifact="demo:1")
        (self.root / "current").write_text("host")
        (self.root / "releases").mkdir(exist_ok=True)
        (self.root / "releases/host.env").write_text(f"PLUGIN_ROOT={self.versions.parent}\n")

        def compose(host, *argv):
            if argv[-1] == "plugin-status":
                return json.dumps(dict(versions=before, retired=""))
            self.assertEqual(argv[-3:], (command, args.plugin_id, args.artifact))
            return json.dumps(dict(versions=after, retired=retired))

        def findmnt(argv, **kwargs):
            self.assertEqual(argv[0], "findmnt")
            return b"447628b8-6109-4d1c-b3d1-a93e8d808b4c" if "UUID" in argv else b"/\n"

        self.ns.update(registry=self.root, read_mounts=lambda: [], compose=compose, facts={},
                       running_plugin_host=lambda host, values: None)
        with patch.object(subprocess, "check_output", findmnt):
            self.ns["rollout_action"](command, args)
        return self.ns["facts"]

    @staticmethod
    def version(release, artifact="demo:1", current=False):
        return dict(plugin_id="synthetic.a", artifact=artifact, release=release, current=current,
                    active=0, pending=0, blockers=[])

    def test_retirement_replays_after_interruption_and_completed_removal(self):
        self.stage()
        self.stage("active", artifact="demo:2")
        active = self.version("active", "demo:2", True)
        candidate = self.versions / "candidate"

        def interrupt(*args, **kwargs):
            raise InterruptedError

        with patch.dict(self.ns, rmtree_same_dev=interrupt), self.assertRaises(InterruptedError):
            self.action("plugin-retire", [self.version("candidate"), active], [active], "candidate")
        self.assertTrue((candidate / "plugins.json").is_file())
        retry = self.action("plugin-retire", [active], [active], "candidate")
        self.assertEqual(retry["removed_release"], "candidate")
        self.assertFalse(candidate.exists())
        done = self.action("plugin-retire", [active], [active], "candidate")
        self.assertEqual(done["retired"], "candidate")
        self.assertNotIn("removed_release", done)
        self.assertTrue((self.versions / "active/plugins.json").is_file())

    def test_replayed_retirement_refuses_foreign_referenced_or_changed_assets(self):
        self.stage()
        self.stage("foreign", plugin_id="synthetic.b")
        self.stage("other", artifact="demo:2")
        for name in ("foreign", "other"):
            with self.assertRaisesRegex(self.refused, "plugin_manifest_changed"):
                self.action("plugin-retire", [], retired=name)
            self.assertTrue((self.versions / name / "plugins.json").is_file())
        active = self.version("candidate", "demo:2", True)
        for before, after in (([], [active]), ([active], [])):
            with self.assertRaisesRegex(self.refused, "plugin_retirement_unconfirmed"):
                self.action("plugin-retire", before, after, "candidate")
        candidate = self.versions / "candidate"
        other = self.root / "neighbor"
        (other / "releases").mkdir(parents=True)
        marker = self.root / "trove-nas-project.neighbor.json"
        marker.write_text(json.dumps({"root": str(other)}))
        image = "sha256:" + "a" * 64
        (other / "releases/shared.env").write_text(
            f"NAS_IMAGE={image}\nPG_IMAGE={image}\nPLUGIN_ROOT={candidate}\nPG_ROOT={other}/pg\n"
            f"CONFIG_ROOT={other}/config\nINPUT_ROOT={other}/input\nVOLUME_ROOT={other}/volume\n")
        with self.assertRaisesRegex(self.refused, "external_release_bind"):
            self.action("plugin-retire", [], retired="candidate")
        marker.unlink()
        asset, = candidate.glob("executable-*")
        asset.chmod(0o700)
        with self.assertRaisesRegex(self.refused, "invalid_plugin_asset"):
            self.action("plugin-retire", [], retired="candidate")
        asset.write_bytes(b"changed")
        asset.chmod(0o500)
        with self.assertRaisesRegex(self.refused, "plugin_sha256_mismatch"):
            self.action("plugin-retire", [], retired="candidate")
        self.assertEqual(asset.read_bytes(), b"changed")

    def test_replayed_retirement_refuses_replaced_directory(self):
        self.stage()
        original = self.versions / "original"
        remove = self.ns["rmtree_same_dev"]

        def replace(directory, **kwargs):
            directory.rename(original)
            directory.mkdir(mode=0o700)
            (directory / "foreign").touch()
            remove(directory, **kwargs)

        with patch.dict(self.ns, rmtree_same_dev=replace), self.assertRaisesRegex(self.refused, "directory_identity_mismatch"):
            self.action("plugin-retire", [], retired="candidate")
        self.assertTrue((original / "plugins.json").is_file())
        self.assertTrue((self.versions / "candidate/foreign").is_file())

    def test_select_verifies_target_files_and_shared_manifest(self):
        plugins = self.versions.parent
        with tempfile.TemporaryDirectory(dir=self.root) as temp:
            bundle = Path(temp)
            entries = []
            for i, name in enumerate(("synthetic.a", "synthetic.b")):
                binary, worker = bundle / f"asset{2*i}", bundle / f"asset{2*i+1}"
                binary.write_bytes(b"shared")
                worker.write_bytes(name.encode())
                companion = dict(asset=worker.name, sha256=hashlib.sha256(worker.read_bytes()).hexdigest())
                entries.append(dict(plugin_id=name, artifact="demo:1", executable=binary.name,
                                    executable_sha256=hashlib.sha256(binary.read_bytes()).hexdigest(),
                                    companions=dict(remux_worker=companion)))
            self.ns["install_plugins"](bundle, entries, plugins, "", (None, None))
        manifest = plugins / "plugins.json"
        data = json.loads(manifest.read_text())
        a, b = data["plugins"]
        first, second = (plugins / Path(row["companions"]["remux_worker"]["path"]).name for row in (a, b))
        second.chmod(0o700)
        second.write_bytes(b"changed")
        second.chmod(0o500)
        b2 = dict(self.version("b2", "demo:2", True), plugin_id="synthetic.b")
        before = [self.version(""), self.version("a2", "demo:2", True), b2]
        after = [self.version("", current=True), self.version("a2", "demo:2"), b2]
        with self.assertRaisesRegex(self.refused, "unknown_plugin_artifact"):
            self.action("plugin-select", before[1:], after)
        with self.assertRaisesRegex(self.refused, "companion_sha256_mismatch"):
            self.ns["verify_plugins_tree"](plugins, "")
        self.assertEqual(self.action("plugin-select", before, after)["versions"], after)
        self.assertNotIn("removed_release", self.action("plugin-retire", before[1:], before[1:], ""))
        self.assertTrue(manifest.exists())
        second.unlink()
        self.assertEqual(self.action("plugin-select", before, after)["versions"], after)
        shared = plugins / Path(a["executable"]).name
        shared.chmod(0o700)
        with self.assertRaisesRegex(self.refused, "invalid_plugin_asset"):
            self.action("plugin-select", before, after)
        shared.chmod(0o500)
        first.unlink()
        with self.assertRaisesRegex(self.refused, "missing_companion_asset"):
            self.action("plugin-select", before, after)
        a["artifact"] = "wrong"
        manifest.chmod(0o600)
        manifest.write_text(json.dumps(data))
        manifest.chmod(0o400)
        with self.assertRaisesRegex(self.refused, "plugin_manifest_changed"):
            self.action("plugin-select", before, after)
        b["plugin_id"] = a["plugin_id"]
        manifest.chmod(0o600)
        manifest.write_text(json.dumps(data))
        manifest.chmod(0o400)
        with self.assertRaisesRegex(self.refused, "plugin_registry_invalid"):
            self.action("plugin-select", before, after)


class ExecutorStaging(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.plugins = Path(tmp.name).resolve() / "plugins"
        self.plugins.mkdir(mode=0o700)
        manifest = self.plugins / "plugins.json"
        manifest.write_text('{"plugins":[]}')
        manifest.chmod(0o400)
        self.ns = deploy_namespace()
        self.ns["root"] = self.plugins.parent
        self.refused = self.ns["Refused"]
        self.payload = b"synthetic executor"
        self.digest = hashlib.sha256(self.payload).hexdigest()
        self.executors = self.plugins / "executors"
        self.version = self.executors / self.digest
        self.binary = self.version / "trove-nas"

    def stage(self, data=None, digest=None):
        self.ns["SOURCE"] = io.BytesIO(self.payload if data is None else data)
        self.ns["stage_executor"](self.plugins, self.digest if digest is None else digest)

    def verify(self):
        return self.ns["verify_plugins_tree"](self.plugins, "")

    def test_retries_preserve_immutable_executable_and_reject_corruption(self):
        for digest in ("../escape", "builtin", "", self.digest.upper(), self.digest[:-1], self.digest + "0"):
            with self.subTest(digest=digest), self.assertRaisesRegex(self.refused, "invalid_executor_digest"):
                self.stage(digest=digest)
        for data in (b"", b"truncated"):
            with self.assertRaises(self.refused):
                self.stage(data)
        self.assertEqual(os.listdir(self.executors), [])
        self.stage()
        original = self.binary.stat()
        self.stage()
        self.assertTrue(os.path.samestat(original, self.binary.stat()))
        self.assertEqual(self.binary.read_bytes(), self.payload)
        self.assertEqual(self.verify(), ([], {}))
        for path, mode in ((self.executors, 0o700), (self.version, 0o500), (self.binary, 0o500)):
            self.assertEqual(path.lstat().st_mode & 0o7777, mode)
            self.assertEqual(path.lstat().st_uid, self.plugins.stat().st_uid)
            path.chmod(mode | 0o020)
            with self.assertRaises(self.refused):
                self.verify()
            path.chmod(mode)
        self.binary.chmod(0o700)
        self.binary.write_bytes(b"mutated")
        self.binary.chmod(0o500)
        with self.assertRaisesRegex(self.refused, "executor_sha256_mismatch"):
            self.stage()
        self.assertEqual(self.binary.read_bytes(), b"mutated")

    def test_refuse_links_foreign_owners_and_unexpected_entries(self):
        self.stage()
        for path in (self.executors, self.version, self.binary):
            real_lstat = Path.lstat

            def foreign(node):
                info = real_lstat(node)
                return os.stat_result((*info[:4], info.st_uid + 1, *info[5:])) if node == path else info

            with patch.object(Path, "lstat", foreign), self.assertRaises(self.refused):
                self.verify()
            if path == self.binary:
                self.version.chmod(0o700)
            other = path.parent / "other"
            path.rename(other)
            path.symlink_to(other)
            if path == self.binary:
                self.version.chmod(0o500)
            with self.assertRaises(self.refused):
                self.stage()
            self.assertTrue(path.is_symlink())
            if path == self.binary:
                self.version.chmod(0o700)
            path.unlink()
            other.rename(path)
        extra = self.version / "extra"
        extra.touch()
        self.version.chmod(0o500)
        with self.assertRaisesRegex(self.refused, "invalid_executor_tree"):
            self.verify()
        self.version.chmod(0o700)
        extra.unlink()
        self.version.chmod(0o500)
        os.link(self.binary, self.plugins.parent / "hardlink")
        with self.assertRaisesRegex(self.refused, "invalid_plugin_asset"):
            self.verify()

    def test_executor_status_requires_unique_versions_and_typed_lease_facts(self):
        builtin = dict(version="builtin", current=False, healthy=True, active=1, pending=2,
                       oldest_ms=0, blockers=["active"])
        current = dict(builtin, version=self.digest, current=True, active=0, pending=0, oldest_ms=None, blockers=[])
        response = self.ns["executor_response"]
        valid = dict(versions=[builtin, current], retired="")
        self.assertEqual(response(valid, "executor-status"), valid)
        for change in (dict(current=False), dict(version="builtin"), dict(version="../a"), dict(healthy=0),
                       dict(active=True), dict(pending=-1), dict(oldest_ms="1"), dict(blockers=[1])):
            with self.subTest(change=change), self.assertRaises(self.refused):
                response(dict(versions=[builtin, dict(current, **change)], retired=""), "executor-status")
        with self.assertRaises(self.refused):
            response(dict(valid, retired="builtin"), "executor-retire")


class Ownership(unittest.TestCase):
    def setUp(self):
        self.ns = deploy_namespace()
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name).resolve()
        self.volume = self.root / "volume"
        self.scratch = self.root / "remux-scratch"
        self.plugin = self.root / "plugins"
        for path in (self.volume, self.scratch, self.root / "input", self.root / "config", self.root / "releases",
                     self.plugin, self.plugin / "versions"):
            path.mkdir(mode=0o700, parents=True)
        (self.plugin / "plugins.json").write_text('{"plugins":[]}')
        (self.plugin / "plugins.json").chmod(0o400)
        (self.root / "config/nas.json").write_text('{"plugins_file":"/plugins/plugins.json"}')
        (self.plugin / "asset").write_text("executable")
        (self.volume / "object").write_text("data")
        (self.root / "config/pg-password").touch()
        (self.root / "compose.yaml").touch()
        (self.root / "current").write_text("r1")
        self.image = "sha256:" + "a" * 64
        self.target = "sha256:" + "b" * 64
        (self.root / "releases/r1.env").write_text(
            f"NAS_IMAGE={self.image}\nPG_IMAGE={self.image}\nPLUGIN_ROOT={self.plugin}\nLAN_IP=127.0.0.1\nLAN_PORT=8787\n")
        self.active = "r1"
        self.failure = None
        self.busy = False
        self.free = self.ns["SCRATCH_MIN_FREE_BYTES"]
        self.owners = {}
        self.host = (os.geteuid(), os.getegid())
        self.next = (self.host[0] + 10000, self.host[1] + 10000)
        self.ns.update(root=self.root, volume_root=self.volume, scratch_root=self.scratch, project="test",
                       session=dict(session="test", created_dirs={"scratch": self.scratch.stat().st_ino}),
                       object_identity=lambda path: path.stat().st_ino, read_mounts=lambda: [],
                       guard_tree=lambda path: self.assertIn(self.root, path.parents),
                       available_bytes=lambda path: self.free, resolve_db_volume_shared_path=lambda *args: None,
                       valid_images=lambda release: None, resolve_nas_ugid=lambda image, *args: self.next
                       if image == self.target else (None, None), compose=self.compose,
                       docker=lambda *args: b"true image", list_cli=self.cli,
                       rollout=lambda *args: {"versions": [], "retired": ""},
                       resources=lambda: ([{"Id": "test", "State": {"Running": bool(self.active)}}], []),
                       scoped=lambda container: True, assert_ownership=lambda *args: None)
        self.refused = self.ns["Refused"]
        real_stat = os.stat
        shared = {path.stat().st_ino for path in (self.volume, self.scratch, self.root / "config", self.root / "input",
                                                  self.plugin / "asset", self.volume / "object")}

        def stat(*args, **kwargs):
            st = real_stat(*args, **kwargs)
            if kwargs.get("follow_symlinks") is False and st.st_ino in self.owners:
                return os.stat_result((*st[:4], *self.owners[st.st_ino], *st[6:]))
            return st

        def chown(path, uid, gid, **kwargs):
            inode = real_stat(path, **kwargs).st_ino
            if inode in shared:
                self.assertIsNone(self.active, "ownership changed with a running service")
            self.owners[inode] = (uid, gid)
            if self.failure == "partial" and path == "object":
                self.failure = None
                raise OSError("partial")

        for name, fn in (("stat", stat), ("chown", chown), ("lchown", chown)):
            mock = patch.object(os, name, fn)
            mock.start()
            self.addCleanup(mock.stop)

    def cli(self, release, *args):
        self.assertEqual(self.active, release)
        return {"workload": {"activeJobs": int(self.busy)}, "routes": {}, "plugins": []}

    def compose(self, release, command, *args):
        if command == "stop" and self.failure != "stop":
            self.active = None
        elif command == "up":
            self.active = release
            if self.failure == release:
                raise OSError(release)
        elif command == "config":
            return b'{"services":{"pg":{"image":"image"},"nas":{"image":"image"}}}'
        return b"service"

    def stage(self, release="r2"):
        request = dict(kind="host", base=self.active, nas_image=self.target, plugins=[])
        (self.root / "request.json").write_text(json.dumps(request))
        self.ns["stage"](release, self.root)

    def assert_release(self, release, owner):
        self.assertEqual(self.active, release)
        self.assertEqual(self.ns["pointer"]("current"), release)
        for path in (self.volume, self.volume / "object", self.scratch, self.root / "config", self.root / "input",
                     self.plugin, self.plugin / "asset"):
            st = path.lstat()
            self.assertEqual((st.st_uid, st.st_gid), owner, path)
        self.assertNotIn((self.root / "config/pg-password").stat().st_ino, self.owners)

    def test_preflight_and_busy_refusals_preserve_live_binds(self):
        self.free = 0
        with self.assertRaisesRegex(self.refused, "insufficient_scratch_space"):
            self.stage()
        self.assertFalse((self.root / "releases/r2").exists())
        self.free = self.ns["SCRATCH_MIN_FREE_BYTES"]
        self.stage()
        self.assertFalse((self.root / "releases/r2/plugins").exists())
        self.busy = True
        with self.assertRaisesRegex(self.refused, "jobs_or_routes_active"):
            self.ns["activate"]("r2")
        self.assert_release("r1", self.host)

    def test_late_invalid_tree_leaves_all_binds_untouched(self):
        self.stage()
        (self.root / "input/link").symlink_to(self.volume / "object")
        with self.assertRaisesRegex(self.refused, "invalid_owned_path"):
            self.ns["activate"]("r2")
        self.assertNotIn(self.volume.stat().st_ino, self.owners)
        self.assert_release("r1", self.host)

    def test_owner_transfer_refuses_external_plugin_hardlinks(self):
        self.stage()
        other = self.root / "unmanaged"
        other.write_bytes(b"external")
        os.link(other, self.plugin / "unmanaged")
        with self.assertRaisesRegex(self.refused, "invalid_plugin_tree"):
            self.ns["activate"]("r2")
        self.assertNotIn(other.stat().st_ino, self.owners)
        self.assert_release("r1", self.host)

    def test_only_verified_stops_permit_transfer(self):
        self.stage()
        self.failure = "stop"
        with self.assertRaisesRegex(self.refused, "containers_still_running"):
            self.ns["activate"]("r2")
        self.assert_release("r1", self.host)
        self.active = self.failure = None
        with self.assertRaisesRegex(self.refused, "unverified_stopped_drain"):
            self.ns["activate"]("r2")
        self.active = "r1"
        self.ns["drain_stop"]()
        self.ns["activate"]("r2")
        self.assert_release("r2", self.next)
        self.assertNotIn("drained_stop", self.ns["session"])

    def test_partial_chown_and_failed_start_restore_previous_release(self):
        self.stage()
        for self.failure in ("partial", "r2"):
            with self.assertRaisesRegex(OSError, self.failure):
                self.ns["activate"]("r2")
            self.assertTrue(self.ns["facts"]["rolled_back"])
            self.assert_release("r1", self.host)

    def test_rollback_and_same_owner_update(self):
        self.stage()
        self.ns["activate"]("r2")
        self.assert_release("r2", self.next)
        self.ns["activate"]("r1", rollback=True)
        self.assert_release("r1", self.host)
        self.ns["activate"]("r2")
        listdir = os.listdir

        def check_scan(path):
            if isinstance(path, int):
                self.assertNotEqual(os.fstat(path).st_ino, self.volume.stat().st_ino)
            return listdir(path)

        with patch.object(os, "listdir", check_scan):
            self.stage("r3")
            self.assertEqual(self.ns["read_env"](self.root / "releases/r3.env")["PLUGIN_ROOT"], str(self.plugin))
            self.ns["activate"]("r3")
        self.assert_release("r3", self.next)
