"""Exercise release staging and ownership transitions on temporary files."""
import hashlib
import io
import json
import os
from pathlib import Path
import sys
import tempfile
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
            mode = asset.stat().st_mode & 0o777
            asset.chmod(0o600)
            with self.assertRaisesRegex(self.refused, "invalid_plugin_asset"):
                verify(directory, release)
            asset.write_bytes(b"mutated")
            asset.chmod(mode)
            with self.assertRaisesRegex(self.refused, "plugin_sha256_mismatch"):
                verify(directory, release)
            asset.unlink()
            other = self.root / field
            other.write_bytes(field.encode())
            other.chmod(mode)
            asset.symlink_to(other)
            with self.assertRaisesRegex(self.refused, "invalid_plugin_asset"):
                verify(directory, release)
            asset.unlink()
            os.link(other, asset)
            with self.assertRaisesRegex(self.refused, "invalid_plugin_asset"):
                verify(directory, release)
            other.unlink()
            (directory / "unrelated").touch()
            with self.assertRaisesRegex(self.refused, "unexpected_plugin_assets"):
                verify(directory, release)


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
